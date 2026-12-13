"""Import d'une archive mensuelle dans Silver : zip -> une partition par jour, sans passer par le Bronze.

Chemin : zip vérifié -> CSV extrait dans le transit -> conversion SQL (une passe, rangée par jour)
-> pour chaque jour, les mêmes règles et la même publication que le flux (`publier_partition`).

Pourquoi pas le Bronze : 5 ans d'aggTrades futures pèsent environ 43 Go en zip ; en enveloppes JSON,
cinq fois plus, sans rien apporter. Le zip lui-même est conservé dans S3 (verrouillé) : c'est lui, la
source de vérité de ces partitions, et son sha256 est écrit dans leur manifeste.

Garde-fou : une partition déjà construite depuis le flux (manifeste sans `origine`) n'est jamais
remplacée par l'archive. Le flux garde `received_at` ; l'archive ne sert qu'à le compléter.
"""

import logging
import shutil
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import duckdb

from layers.publication import lire_manifeste
from layers.silver.moteur import Bilan, Statut, dossier_silver, publier_partition
from layers.silver.tables import DefinitionTable

logger = logging.getLogger(__name__)

ORIGINE = "archive"
DEBORDEMENT = {"memory_limit": "400MB", "threads": 2}


@dataclass(frozen=True)
class Jour:
    jour: date
    statut: Statut | None  # None : partition du flux, laissée telle quelle
    bilan: Bilan | None


def _q(chemin: Path) -> str:
    return "'" + str(chemin).replace("'", "''") + "'"


def ranger_par_jour(requete: str, transit: Path) -> Path:
    """Exécute la conversion une seule fois et range le résultat par jour UTC de `trade_time`."""
    cible = transit / "rejeu"
    shutil.rmtree(cible, ignore_errors=True)
    (transit / "duckdb").mkdir(parents=True, exist_ok=True)
    with duckdb.connect(config={**DEBORDEMENT, "temp_directory": str(transit / "duckdb")}) as con:
        con.execute(
            f"""
            COPY (
                SELECT *, DATE '1970-01-01' + CAST(trade_time // 86400000 AS INTEGER) AS jour
                FROM ({requete})
            ) TO {_q(cible)} (FORMAT parquet, PARTITION_BY (jour), COMPRESSION zstd)
            """
        )
    return cible


def importer(
    table: DefinitionTable,
    silver_dir: Path,
    marche: str,
    rejeu: Path,
    entree: dict,
    commit: str = "inconnu",
    jours: Callable[[date], bool] = lambda _jour: True,
) -> list[Jour]:
    """Publie Silver pour chaque jour rangé dans `rejeu`. `entree` = {nom, octets, sha256} de l'archive."""
    resultats = []
    for dossier_jour in sorted(rejeu.glob("jour=*")):
        jour = date.fromisoformat(dossier_jour.name.removeprefix("jour="))
        if not jours(jour):
            continue
        dossier = dossier_silver(silver_dir, table.kind, marche, jour)
        ancien = lire_manifeste(dossier)
        final = dossier / f"silver-{jour.isoformat()}.parquet"
        if ancien is not None and ancien.get("origine") != ORIGINE:
            logger.info("%s.%s %s : construit depuis le flux, laissé tel quel", marche, table.kind, jour)
            resultats.append(Jour(jour, None, None))
            continue
        if (ancien and ancien.get("version") == table.version and ancien.get("entrees") == [entree]
                and final.exists()):
            resultats.append(Jour(jour, Statut.A_JOUR, Bilan(**ancien["bilan"])))
            continue

        def rejouer(cible: Path, source: Path = dossier_jour) -> tuple[int, int]:
            colonnes = ", ".join(f'"{c}"' for c in table.colonnes)
            with duckdb.connect(config=DEBORDEMENT) as con:
                con.execute(
                    f"COPY (SELECT {colonnes}, CAST(NULL AS BIGINT) AS received_at, '{ORIGINE}' AS source "
                    f"FROM read_parquet({_q(source / '*.parquet')})) TO {_q(cible)} (FORMAT parquet)"
                )
                (lus,) = con.execute(f"SELECT count(*) FROM read_parquet({_q(cible)})").fetchall()[0]
            return int(lus), 0  # une ligne illisible fait échouer la conversion entière : jamais en silence

        dossier.mkdir(parents=True, exist_ok=True)
        bilan = publier_partition(table, dossier, jour, rejouer,
                                  {"origine": ORIGINE, "entrees": [entree], "commit": commit})
        resultats.append(Jour(jour, Statut.CONSTRUIT, bilan))
    return resultats
