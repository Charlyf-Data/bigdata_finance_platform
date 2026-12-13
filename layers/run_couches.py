"""Tâche de nuit des couches : Silver, puis Gold, dans le même conteneur.

Usage :
    python -m layers.run_couches --data-dir /data --silver-dir /silver --gold-dir /gold [--jour 2026-12-06]

Gold lit ce que Silver vient de publier. Un échec de Silver n'empêche pas Gold de traiter les
jours déjà publiés : chaque couche vérifie elle-même que ses entrées sont prêtes.

Code de sortie : le pire des deux (1 échec > 75 pas prêt > 0 succès).
"""

import argparse
import logging
import os
import sys
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from common.kafka_config import load_topics
from exchanges.binance.normalize import NORMALIZERS_SILVER
from layers.gold import run_gold
from layers.silver import run_silver
from layers.silver.tables import TABLES

OK, ERREUR, PAS_PRET = 0, 1, 75


def combiner(*codes: int) -> int:
    if ERREUR in codes or any(code not in (OK, PAS_PRET) for code in codes):
        return ERREUR
    return PAS_PRET if PAS_PRET in codes else OK


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--silver-dir", type=Path, required=True)
    parser.add_argument("--gold-dir", type=Path, required=True)
    parser.add_argument("--jour", type=date.fromisoformat)
    parser.add_argument("--jours", type=int, default=4, help="jours de rattrapage avant le jour cible")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    aujourd_hui = datetime.now(UTC).date()
    cible = args.jour or aujourd_hui - timedelta(days=2)
    commit = os.environ.get("GIT_COMMIT", "inconnu")
    a_construire = run_silver.partitions(load_topics(), TABLES, NORMALIZERS_SILVER)
    code_silver = run_silver.executer(args.data_dir, args.silver_dir, cible, aujourd_hui, args.jours,
                                      a_construire, commit)
    code_gold = run_gold.executer(args.silver_dir, args.gold_dir, cible, args.jours, commit)
    return combiner(code_silver, code_gold)


if __name__ == "__main__":
    sys.exit(main())
