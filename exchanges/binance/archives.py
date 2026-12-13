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
            url = url_jour(marche, symbol, jour)
            zip_ = self.transit / url.rsplit("/", 1)[1]
            controle = zip_.with_name(zip_.name + ".CHECKSUM")
            if not self.telecharger(url, zip_) or not self.telecharger(url + ".CHECKSUM", controle):
                self._verifies[cle] = None
            else:
                attendu = controle.read_text(encoding="utf-8").split()[0].lower()
                if sha256(zip_) != attendu:
                    raise ArchiveInvalide(f"{zip_.name} : somme de contrôle différente de {controle.name}")
                logger.info("%s : téléchargé, somme de contrôle vérifiée", zip_.name)
                self._verifies[cle] = zip_
        return self._verifies[cle]

    def lignes(self, zip_: Path):
        """Les lignes CSV du zip, en flux (en-tête éventuel ignoré)."""
        with zipfile.ZipFile(zip_) as z:
            membres = [n for n in z.namelist() if n.endswith(".csv")]
            if len(membres) != 1:
                raise ArchiveInvalide(f"{zip_.name} : {len(membres)} fichier(s) CSV")
            with z.open(membres[0]) as brut:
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
