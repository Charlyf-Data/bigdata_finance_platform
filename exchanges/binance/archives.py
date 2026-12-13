"""aggTrades des archives publiques data.binance.vision, par plage d'identifiants.

Deuxième source du complément des trous, après l'API REST : l'API futures ne remonte qu'à 2 jours,
les archives journalières couvrent tout l'historique (fichier du jour J publié à J+1).

Chaque zip est vérifié avec son `.CHECKSUM` (sha256) avant d'être lu. Les lignes sont lues en flux,
sans extraire le fichier : un jour de krach pèse des centaines de Mo de CSV. Les fichiers téléchargés
restent dans le dossier de transit le temps de l'exécution (plusieurs trous du même jour = un seul
téléchargement), puis `fermer()` les supprime.
"""

import hashlib
import io
import json
import logging
import shutil
import zipfile
from collections.abc import Callable
from datetime import date, timedelta
from pathlib import Path

import requests

from common.errors import HistoriqueIndisponible, TransientError

logger = logging.getLogger(__name__)

RACINE = "https://data.binance.vision/data"
CHEMINS = {"futures": "futures/um", "spot": "spot"}
KIND = "trade-archive"


class ArchiveInvalide(Exception):
    """Le zip ne correspond pas à sa somme de contrôle, ou ne contient pas un CSV unique."""


def url_jour(marche: str, symbol: str, jour: date) -> str:
    nom = f"{symbol}-aggTrades-{jour.isoformat()}.zip"
    return f"{RACINE}/{CHEMINS[marche]}/daily/aggTrades/{symbol}/{nom}"


def url_mois(marche: str, symbol: str, mois: str) -> str:
    """Archive mensuelle (`mois` = AAAA-MM), publiée en début de mois suivant."""
    nom = f"{symbol}-aggTrades-{mois}.zip"
    return f"{RACINE}/{CHEMINS[marche]}/monthly/aggTrades/{symbol}/{nom}"


def cle_archive(url: str) -> str:
    """Chemin de l'archive sous `data/`, repris tel quel dans S3 et dans les manifestes Silver."""
    return "archive/" + url.removeprefix(RACINE + "/")


def telecharger_http(url: str, destination: Path) -> bool:
    """Télécharge `url` dans `destination`. False si le fichier n'existe pas (pas encore publié)."""
    try:
        with requests.get(url, stream=True, timeout=(10, 300)) as reponse:
            if reponse.status_code == 404:
                return False
            if reponse.status_code != 200:
                raise TransientError(f"{url} : HTTP {reponse.status_code}")
            partiel = destination.with_name(destination.name + ".partiel")
            with partiel.open("wb") as f:
                for bloc in reponse.iter_content(1 << 20):
                    f.write(bloc)
            partiel.replace(destination)
            return True
    except (requests.Timeout, requests.ConnectionError) as e:
        raise TransientError(f"{url} : {e}") from e


def sha256(fichier: Path) -> str:
    h = hashlib.sha256()
    with fichier.open("rb") as f:
        for bloc in iter(lambda: f.read(1 << 20), b""):
            h.update(bloc)
    return h.hexdigest()


def telecharger_verifie(url: str, transit: Path,
                        telecharger: Callable[[str, Path], bool] = telecharger_http) -> Path | None:
    """Télécharge un zip et son `.CHECKSUM` dans `transit`, puis compare le sha256. None : pas publié."""
    zip_ = transit / url.rsplit("/", 1)[1]
    controle = zip_.with_name(zip_.name + ".CHECKSUM")
    if not telecharger(url, zip_) or not telecharger(url + ".CHECKSUM", controle):
        return None
    verifier(zip_)
    logger.info("%s : téléchargé, somme de contrôle vérifiée", zip_.name)
    return zip_


def verifier(zip_: Path) -> str:
    """Compare le zip à son `.CHECKSUM` (posé à côté) et renvoie le sha256. Lève ArchiveInvalide."""
    controle = zip_.with_name(zip_.name + ".CHECKSUM")
    attendu = controle.read_text(encoding="utf-8").split()[0].lower()
    obtenu = sha256(zip_)
    if obtenu != attendu:
        raise ArchiveInvalide(f"{zip_.name} : somme de contrôle différente de {controle.name}")
    return obtenu


def membre_csv(z: zipfile.ZipFile, nom_zip: str) -> str:
    membres = [n for n in z.namelist() if n.endswith(".csv")]
    if len(membres) != 1:
        raise ArchiveInvalide(f"{nom_zip} : {len(membres)} fichier(s) CSV")
    return membres[0]


def extraire_csv(zip_: Path, cible: Path) -> tuple[bool, int]:
    """Copie le CSV du zip dans `cible`. Renvoie (en-tête présent, nombre de colonnes)."""
    with zipfile.ZipFile(zip_) as z, z.open(membre_csv(z, zip_.name)) as brut, cible.open("wb") as sortie:
        shutil.copyfileobj(brut, sortie, 1 << 20)
    with cible.open(encoding="utf-8") as f:
        premiere = f.readline().strip()
        if premiere and not premiere[0].isdigit():
            entete, premiere = True, f.readline().strip()
        else:
            entete = False
    if not premiere:
        raise ArchiveInvalide(f"{zip_.name} : CSV vide")
    return entete, len(premiere.split(","))


def requete_aggtrades(csv: Path, entete: bool, nb_colonnes: int, marche: str, symbol: str) -> str:
    """Le CSV d'aggTrades converti en SQL, ligne pour ligne comme `normalize_trade_archive` + la plage f…l
    (NORMALIZERS_SILVER["trade-archive"]). Un test vérifie l'équivalence des deux chemins.

    Colonnes : a, p, q, f, l, T, m (+ « best match » pour le spot). T en µs pour le spot depuis 2025."""
    if nb_colonnes not in (7, 8):
        raise ArchiveInvalide(f"{csv.name} : {nb_colonnes} colonnes, 7 ou 8 attendues")
    noms = ["a", "p", "q", "f", "l", "t", "m", "best"][:nb_colonnes]
    colonnes = "{" + ", ".join(f"'{n}': 'VARCHAR'" for n in noms) + "}"
    chemin = "'" + str(csv).replace("'", "''") + "'"
    for valeur in (marche, symbol):
        if not valeur.replace("_", "").isalnum():
            raise ValueError(f"valeur inattendue : {valeur!r}")
    return f"""
        WITH brut AS (
            SELECT * FROM read_csv({chemin}, header = {str(entete).lower()}, delim = ',', quote = '',
                                   columns = {colonnes}, auto_detect = false)
        ),
        heures AS (SELECT *, CAST(t AS BIGINT) AS heure FROM brut)
        SELECT 'binance' AS exchange, '{marche}' AS market, '{symbol}' AS symbol,
               CAST(CAST(a AS BIGINT) AS VARCHAR) AS trade_id,
               p AS price, q AS quantity,
               CASE WHEN lower(trim(m)) = 'true' THEN 'sell' ELSE 'buy' END AS aggressor_side,
               CASE WHEN heure > 100000000000000 THEN heure // 1000 ELSE heure END AS trade_time,
               CAST(NULL AS BIGINT) AS event_time,
               CAST(f AS BIGINT) AS premier_trade, CAST(l AS BIGINT) AS dernier_trade
        FROM heures
    """


def natif(ligne: str) -> dict:
    """Une ligne CSV d'aggTrade -> le même dictionnaire que l'API REST, plus la ligne d'origine."""
    a, p, q, premier, dernier, t, m = ligne.split(",")[:7]
    heure = int(t)
    return {"a": int(a), "p": p, "q": q, "f": int(premier), "l": int(dernier),
            "T": heure // 1000 if heure > 10**14 else heure,  # spot depuis 2025 : microsecondes
            "m": m.strip().lower() == "true", "_ligne": ligne}


class ArchiveBinance:
    """Source de trades par identifiant, lue dans les archives journalières."""

    kind = KIND

    def __init__(self, transit: Path, telecharger: Callable[[str, Path], bool] = telecharger_http) -> None:
        self.transit = transit
        self.telecharger = telecharger
        self._verifies: dict[tuple[str, str, date], Path | None] = {}

    def fichier(self, marche: str, symbol: str, jour: date) -> Path | None:
        """Le zip vérifié du jour, téléchargé une seule fois par exécution. None s'il n'est pas publié."""
        cle = (marche, symbol, jour)
        if cle not in self._verifies:
            self._verifies[cle] = telecharger_verifie(url_jour(marche, symbol, jour), self.transit, self.telecharger)
        return self._verifies[cle]

    def lignes(self, zip_: Path):
        """Les lignes CSV du zip, en flux (en-tête éventuel ignoré)."""
        with zipfile.ZipFile(zip_) as z:
            with z.open(membre_csv(z, zip_.name)) as brut:
                for ligne in io.TextIOWrapper(brut, encoding="utf-8"):
                    ligne = ligne.strip()
                    if ligne and ligne[0].isdigit():
                        yield ligne

    def trades(self, marche: str, symbol: str, premier: int, dernier: int, jour: date | None = None) -> list[dict]:
        """aggTrades d'identifiant `premier` à `dernier` inclus. Le trou a été vu dans Silver(jour) : ses
        trades sont dans l'archive du jour, ou de la veille quand il commence avant minuit."""
        if jour is None:
            raise ValueError("les archives sont rangées par jour : `jour` est obligatoire")
        trouves: dict[int, dict] = {}
        publies = 0
        for j in (jour - timedelta(days=1), jour):
            zip_ = self.fichier(marche, symbol, j)
            if zip_ is None:
                continue
            publies += 1
            for ligne in self.lignes(zip_):
                identifiant = int(ligne.split(",", 1)[0])
                if identifiant > dernier:
                    break  # les identifiants sont croissants dans un fichier
                if identifiant >= premier:
                    trouves[identifiant] = natif(ligne)
        if not publies:
            raise HistoriqueIndisponible(f"{marche} : archives du {jour - timedelta(days=1)} et du {jour} "
                                         "pas (encore) publiées")
        return [trouves[i] for i in sorted(trouves)]

    def charge_utile(self, natif_: dict) -> str:
        """Payload Bronze : la ligne CSV d'origine, sans modification (dans une chaîne JSON)."""
        return json.dumps(natif_["_ligne"])

    def fermer(self) -> None:
        """Supprime les fichiers téléchargés pendant l'exécution."""
        for zip_ in [z for z in self._verifies.values() if z is not None]:
            for f in (zip_, zip_.with_name(zip_.name + ".CHECKSUM")):
                f.unlink(missing_ok=True)
        self._verifies.clear()
