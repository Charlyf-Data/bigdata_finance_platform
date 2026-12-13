"""Construit les partitions Silver constructibles, pour toutes les tables connues.

Usage :
    python -m layers.silver.run_silver --data-dir /data --silver-dir /data/silver [--jour 2026-12-06]

Les partitions se déduisent de topics.txt : chaque topic `<exchange>.<marché>.<type>.raw`
dont le type a une définition Silver donne une table `<marché>.<type>`.

Jour cible par défaut : avant-hier (UTC), le dernier jour dont le lendemain est fermé.
Rattrapage : les `--jours` jours précédents sont revérifiés. Une partition est reconstruite
si elle manque, si ses fichiers d'entrée ont changé ou si la version de sa table a changé.

Code de sortie :
    0   le jour cible est construit ou déjà à jour pour toutes les tables ;
    75  le jour cible n'est pas prêt pour au moins une table : réessayer plus tard ;
    1   une construction a échoué.
"""

import argparse
import logging
import os
import sys
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from common.kafka_config import load_topics
from exchanges.binance.normalize import NORMALIZERS_SILVER
from layers.silver.moteur import Normaliser, construire
from layers.silver.pret import PasPret
from layers.silver.tables import TABLES, DefinitionTable

logger = logging.getLogger(__name__)

OK, ERREUR, PAS_PRET = 0, 1, 75  # 75 = EX_TEMPFAIL


@dataclass(frozen=True)
class Partition:
    exchange: str
    marche: str
    table: DefinitionTable
    normaliser: Normaliser | Mapping[str, Normaliser]

    @property
    def nom(self) -> str:
        return f"{self.marche}.{self.table.kind}"


def partitions(
    topics: Iterable[str],
    tables: Mapping[str, DefinitionTable],
    normalizers: Mapping[str, Callable[[dict, str, str], dict]],
) -> list[Partition]:
    """`binance.spot.kline.raw` -> Partition(binance, spot, KLINE). Les types sans définition sont ignorés."""
    resultat = []
    for topic in sorted(topics):
        morceaux = topic.split(".")
        if len(morceaux) != 4 or morceaux[3] != "raw" or morceaux[2] not in tables:
            continue
        exchange, marche, kind, _ = morceaux
        table = tables[kind]
        resultat.append(Partition(exchange, marche, table, {k: normalizers[k] for k in table.kinds}))
    return resultat


def executer(
    data_dir: Path,
    silver_dir: Path,
    cible: date,
    aujourd_hui: date,
    jours: int,
    a_construire: Iterable[Partition],
    commit: str = "inconnu",
) -> int:
    a_construire = list(a_construire)
    erreurs = cible_pas_prete = 0
    for recul in range(jours + 1):
        jour = cible - timedelta(days=recul)
        for p in a_construire:
            libelle = f"{p.nom} {jour}"
            try:
                r = construire(p.table, data_dir, silver_dir, p.marche, jour, aujourd_hui, p.normaliser,
                               exchange=p.exchange, commit=commit)
            except PasPret as raison:
                if jour == cible:
                    cible_pas_prete += 1
                    logger.warning("%s : pas prêt (%s)", libelle, raison)
                else:
                    logger.info("%s : ignoré (%s)", libelle, raison)  # purgé ou antérieur à la collecte
                continue
            except Exception:  # noqa: BLE001 - une table en échec ne doit pas empêcher les autres
                erreurs += 1
                logger.exception("%s : échec", libelle)
                continue
            b = r.bilan
            logger.info(
                "%s : %s (lus %d, écrits %d, provisoires %d, doublons %d, hors fenêtre %d, invalides %d, illisibles %d)",
                libelle, r.statut.value, b.lus, b.ecrits, b.provisoires, b.doublons, b.hors_fenetre,
                b.invalides, b.illisibles,
            )
            if b.divergences or b.incompletes:
                logger.warning("%s : %d divergence(s), %d ligne(s) sans version finale", libelle,
                               b.divergences, b.incompletes)
            if b.invalides or b.illisibles:
                logger.warning("%s : %d invalide(s), %d illisible(s)", libelle, b.invalides, b.illisibles)
    if erreurs:
        return ERREUR
    return PAS_PRET if cible_pas_prete else OK


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--silver-dir", type=Path, required=True)
    parser.add_argument("--jour", type=date.fromisoformat)
    parser.add_argument("--jours", type=int, default=4, help="jours de rattrapage avant le jour cible")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    aujourd_hui = datetime.now(UTC).date()
    cible = args.jour or aujourd_hui - timedelta(days=2)
    a_construire = partitions(load_topics(), TABLES, NORMALIZERS_SILVER)
    return executer(args.data_dir, args.silver_dir, cible, aujourd_hui, args.jours, a_construire,
                    os.environ.get("GIT_COMMIT", "inconnu"))


if __name__ == "__main__":
    sys.exit(main())
