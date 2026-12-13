"""Complément des trous de trades : relire par l'API REST les aggTrades que le flux a perdus.

Chemin : Silver(D) -> trous d'identifiants -> sources (API REST, puis archives publiques) ->
vérification des voisins -> Bronze raw.
Ensuite, `run_couches` reconstruit Silver et Gold par filiation : les entrées raw de D ont changé.

Règles :
- le complément va dans le Bronze, comme une source raw (`kind = trade-rest` ou `trade-archive`, le
  message tel que la source l'a fourni), jamais dans Silver :
  Silver reste une fonction du Bronze, et S3 comme la reprise après sinistre le voient ;
- un fichier de plus dans le dossier du jour qui a détecté le trou (`compacte-D.N.parquet`), jamais une
  réécriture : le fichier principal est peut-être déjà verrouillé dans S3. Silver(D) lit D et D+1,
  Silver(D-1) lit D-1 et D : un trou à cheval sur minuit est lu par les deux ;
- `received_at` = l'heure réelle de récupération : rien ne fait croire que le trade est arrivé en direct ;
- voisins vérifiés : on demande aussi le trade juste avant et juste après le trou, déjà reçus par le flux.
  Ils doivent être identiques champ pour champ, sinon rien n'est écrit pour ce trou ;
- continuité vérifiée : l'API doit rendre chaque identifiant du trou, une fois ;
- idempotent : un trou déjà complété dans le Bronze (en attente de reconstruction) n'est pas redemandé ;
- borné : au plus `max_trades` trades demandés par exécution ;
- sources essayées dans l'ordre : une source qui ne couvre pas le trou (`HistoriqueIndisponible` : API
  futures au-delà de 2 jours, archive pas encore publiée) passe la main à la suivante. Un trou qu'aucune
  source ne couvre n'est pas un échec : il est compté à part (`hors_sources`) et retenté la nuit suivante.
"""

import json
import logging
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Protocol

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from common.errors import HistoriqueIndisponible
from layers.publication import lire_manifeste
from layers.silver.moteur import dossier_silver
from storage.atomique import ecrire_atomique
from storage.compaction import SCHEMA_RAW, fichiers_compactes, nom_compacte

logger = logging.getLogger(__name__)

KINDS = ("trade-rest", "trade-archive")  # types d'enveloppe écrits par le complément


class SourceTrades(Protocol):
    kind: str  # type d'enveloppe Bronze de ses trades

    def trades(self, marche: str, symbol: str, premier: int, dernier: int, jour: date | None = None) -> list[dict]:
        """aggTrades (`a`, `p`, `q`, `T` en ms, `m` booléen) d'identifiant `premier` à `dernier` inclus."""
        ...

    def charge_utile(self, natif: dict) -> str:
        """Le payload Bronze d'un trade : le message tel que la source l'a fourni."""
        ...


class Incoherent(Exception):
    """L'API ne rend pas ce qu'on attend : trou incomplet, ou voisin différent du flux."""


@dataclass(frozen=True)
class Trou:
    marche: str
    symbol: str
    jour: date  # jour Silver qui l'a détecté : le complément ira dans son dossier raw
    premier: int
    dernier: int

    @property
    def taille(self) -> int:
        return self.dernier - self.premier + 1

    def __str__(self) -> str:
        return f"{self.marche} {self.jour} : {self.taille} trade(s), identifiants {self.premier} à {self.dernier}"


@dataclass
class Rapport:
    trous: int = 0
    deja_completes: int = 0
    trades_ecrits: int = 0
    fichiers: list[Path] = field(default_factory=list)
    erreurs: list[str] = field(default_factory=list)
    hors_sources: list[str] = field(default_factory=list)  # aucune source ne le couvre (encore) : retenté


MEMOIRE_DUCKDB = "400MB"  # sous la limite du conteneur (1 Go), le reste pour Python et pyarrow
THREADS_DUCKDB = 2


def connexion(travail: Path) -> duckdb.DuckDBPyConnection:
    """La seule connexion DuckDB du complément : mémoire bornée, débordement sur le disque de `travail`.

    Un jour chargé (11,8 millions de trades futures le 04/12) ne tient pas en mémoire pour trier les
    identifiants : DuckDB déborde sur le disque. Sans `temp_directory`, il écrit dans `.tmp` du dossier
    courant, en lecture seule dans le conteneur, et la détection plante."""
    temp = travail / "duckdb"
    temp.mkdir(parents=True, exist_ok=True)
    return duckdb.connect(config={"memory_limit": MEMOIRE_DUCKDB, "threads": THREADS_DUCKDB,
                                  "temp_directory": str(temp)})


def _sql(chemin: Path) -> str:
    return "'" + str(chemin).replace("'", "''") + "'"


def silver_publie(silver_dir: Path, marche: str, jour: date) -> Path | None:
    dossier = dossier_silver(silver_dir, "trade", marche, jour)
    fichier = dossier / f"silver-{jour.isoformat()}.parquet"
    return fichier if lire_manifeste(dossier) is not None and fichier.exists() else None


def detecter(con: duckdb.DuckDBPyConnection, silver_dir: Path, marche: str, jour: date) -> list[Trou]:
    """Trous d'identifiants de Silver(D), y compris celui qui suit le dernier trade de la veille."""
    du_jour = silver_publie(silver_dir, marche, jour)
    if du_jour is None:
        return []
    veille = silver_publie(silver_dir, marche, jour - timedelta(days=1))
    avant = (f"UNION ALL SELECT symbol, max(trade_id) FROM read_parquet({_sql(veille)}) GROUP BY symbol"
             if veille else "")
    lignes = con.execute(
        f"""
        WITH ids AS (SELECT symbol, trade_id FROM read_parquet({_sql(du_jour)}) {avant}),
        v AS (SELECT symbol, trade_id, lag(trade_id) OVER (PARTITION BY symbol ORDER BY trade_id) AS prec FROM ids)
        SELECT symbol, prec + 1, trade_id - 1 FROM v WHERE trade_id - prec > 1 ORDER BY symbol, prec
        """
    ).fetchall()
    return [Trou(marche, symbol, jour, int(premier), int(dernier)) for symbol, premier, dernier in lignes]


def _dossier_raw(data_dir: Path, exchange: str, marche: str, jour: date) -> Path:
    return data_dir / f"{exchange}.{marche}.trade.raw" / f"date={jour.isoformat()}"


def _identifiant(payload: str) -> int:
    natif = json.loads(payload)
    return int(natif["a"]) if isinstance(natif, dict) else int(natif.split(",", 1)[0])  # REST ou ligne CSV


def deja_completes(con: duckdb.DuckDBPyConnection, dossier: Path) -> set[int]:
    """Identifiants déjà récupérés (API ou archives) et écrits dans le Bronze du jour.

    Seuls les fichiers complémentaires sont lus : le fichier principal vient de la compaction du flux,
    il ne contient jamais de complément, et il pèse des millions de lignes."""
    complements = [f for f in fichiers_compactes(dossier) if len(f.name.split(".")) == 3]
    if not complements:
        return set()
    liste = ", ".join(_sql(f) for f in complements)
    kinds = ", ".join(f"'{k}'" for k in KINDS)
    lignes = con.execute(f"SELECT payload FROM read_parquet([{liste}]) WHERE kind IN ({kinds})").fetchall()
    return {_identifiant(payload) for (payload,) in lignes}


def voisins(con: duckdb.DuckDBPyConnection, silver_dir: Path, trou: Trou) -> dict[int, dict]:
    """Le trade juste avant et juste après le trou, tels que Silver les a reçus du flux."""
    fichiers = [f for f in (silver_publie(silver_dir, trou.marche, trou.jour - timedelta(days=1)),
                            silver_publie(silver_dir, trou.marche, trou.jour)) if f]
    liste = ", ".join(_sql(f) for f in fichiers)
    lignes = con.execute(
        f"""
        SELECT trade_id, price, quantity, aggressor_side, trade_time
        FROM read_parquet([{liste}], union_by_name = true)
        WHERE symbol = ? AND trade_id IN (?, ?)
        """,
        [trou.symbol, trou.premier - 1, trou.dernier + 1],
    ).fetchall()
    return {int(i): {"price": p, "quantity": q, "aggressor_side": c, "trade_time": t} for i, p, q, c, t in lignes}


def verifier(trou: Trou, natifs: list[dict], connus: dict[int, dict]) -> list[dict]:
    """Contrôle la réponse de l'API et renvoie les seuls trades du trou (sans les voisins)."""
    attendus = list(range(trou.premier - 1, trou.dernier + 2))
    recus = [int(n["a"]) for n in natifs]
    if recus != attendus:
        manquants = sorted(set(attendus) - set(recus))
        raise Incoherent(f"{trou} : l'API ne rend pas la suite complète "
                         f"({len(recus)} reçus sur {len(attendus)}, premiers manquants {manquants[:5]})")
    for natif in (natifs[0], natifs[-1]):
        connu = connus.get(int(natif["a"]))
        if connu is None:
            raise Incoherent(f"{trou} : voisin {natif['a']} absent du Silver")
        vu = (Decimal(natif["p"]), Decimal(natif["q"]), "sell" if natif["m"] else "buy", int(natif["T"]))
        attendu = (connu["price"], connu["quantity"], connu["aggressor_side"], connu["trade_time"])
        if vu != attendu:
            raise Incoherent(f"{trou} : voisin {natif['a']} différent du flux ({vu} contre {attendu})")
    return natifs[1:-1]


def _prochain_rang(dossier: Path) -> int:
    rangs = []
    for fichier in fichiers_compactes(dossier):
        morceaux = fichier.name.split(".")  # compacte-D.parquet ou compacte-D.N.parquet
        rangs.append(int(morceaux[1]) if len(morceaux) == 3 else 1)
    return max(rangs, default=0) + 1


def ecrire(dossier: Path, exchange: str, marche: str, symbol: str, kind: str, payloads: list[str],
           recu_a: int) -> Path:
    """Un fichier complémentaire de plus dans le dossier raw du jour. Ne remplace jamais un fichier."""
    final = dossier / nom_compacte(dossier, _prochain_rang(dossier))
    if final.exists():
        raise FileExistsError(final)
    lignes = [{"exchange": exchange, "market": marche, "kind": kind, "symbol": symbol, "received_at": recu_a,
               "payload": payload} for payload in payloads]
    table = pa.Table.from_pylist(lignes, schema=SCHEMA_RAW)
    ecrire_atomique(final, lambda chemin: pq.write_table(table, chemin, compression="zstd"))
    return final


def completer(
    data_dir: Path,
    silver_dir: Path,
    jours: Iterable[date],
    marches: Iterable[str],
    sources: SourceTrades | Sequence[SourceTrades],
    horloge_ms: Callable[[], int],
    *,
    travail: Path,
    max_trades: int = 50_000,
    exchange: str = "binance",
) -> Rapport:
    """`travail` : dossier sur le disque où l'on peut écrire (le transit), pour le débordement de DuckDB."""
    sources = [sources] if hasattr(sources, "trades") else list(sources)
    rapport = Rapport()
    budget = max_trades
    with connexion(travail) as con:
        for jour in jours:
            for marche in marches:
                trous = detecter(con, silver_dir, marche, jour)
                if not trous:
                    continue
                dossier = _dossier_raw(data_dir, exchange, marche, jour)
                if not (dossier / f"compacte-{jour.isoformat()}.parquet").exists():
                    rapport.erreurs.append(f"{marche} {jour} : {len(trous)} trou(s), mais Bronze absent du disque")
                    continue
                connus_rest = deja_completes(con, dossier)
                recuperes: dict[tuple[str, int], list[dict]] = {}  # (symbole, rang de la source) -> trades
                for trou in trous:
                    rapport.trous += 1
                    if any(i in connus_rest for i in range(trou.premier, trou.dernier + 1)):
                        rapport.deja_completes += 1
                        logger.info("%s : déjà complété, en attente de reconstruction", trou)
                        continue
                    if trou.taille > budget:
                        rapport.erreurs.append(f"{trou} : budget de {max_trades} trades dépassé, reporté")
                        continue
                    budget -= trou.taille
                    for rang, source in enumerate(sources):
                        try:
                            natifs = source.trades(marche, trou.symbol, trou.premier - 1, trou.dernier + 1, jour=jour)
                            trades = verifier(trou, natifs, voisins(con, silver_dir, trou))
                        except HistoriqueIndisponible as e:
                            logger.info("%s : %s, source suivante", trou, e)
                            continue
                        except Exception as e:  # noqa: BLE001 - un trou en échec ne doit pas empêcher les autres
                            rapport.erreurs.append(f"{type(e).__name__} : {e}")
                            logger.error("%s : non complété (%s)", trou, e)
                            break
                        recuperes.setdefault((trou.symbol, rang), []).extend(trades)
                        logger.info("%s : récupéré (%s), voisins identiques au flux", trou, source.kind)
                        break
                    else:
                        rapport.hors_sources.append(str(trou))
                        logger.warning("%s : aucune source ne le couvre encore, retenté la nuit suivante", trou)
                for (symbol, rang), trades in recuperes.items():
                    source = sources[rang]
                    fichier = ecrire(dossier, exchange, marche, symbol, source.kind,
                                     [source.charge_utile(t) for t in trades], horloge_ms())
                    rapport.fichiers.append(fichier)
                    rapport.trades_ecrits += len(trades)
                    logger.info("%s %s : %d trade(s) (%s) écrits dans %s", marche, jour, len(trades), source.kind,
                                fichier.name)
    return rapport
