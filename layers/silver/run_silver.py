"""Construit les partitions Silver constructibles (trades spot et futures).

Usage :
    python -m layers.silver.run_silver --data-dir /data --silver-dir /data/silver [--jour 2026-12-06]

Jour cible par défaut : avant-hier (UTC), le dernier jour dont le lendemain est fermé.
Rattrapage : les `--jours` jours précédents sont revérifiés. Une partition est reconstruite
si elle manque ou si ses fichiers d'entrée ont changé (complément arrivé après coup).

Code de sortie :
    0   le jour cible est construit ou déjà à jour ;
    75  le jour cible n'est pas prêt (raw pas encore compacté) : réessayer plus tard ;
    1   une construction a échoué.
"""

import argparse
import logging
import os
import sys
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from exchanges.binance.normalize import NORMALIZERS
from layers.silver.pret import PasPret
from layers.silver.trades import KIND, construire_trades

logger = logging.getLogger(__name__)

MARCHES = ("spot", "futures")
OK, ERREUR, PAS_PRET = 0, 1, 75  # 75 = EX_TEMPFAIL


def executer(
    data_dir: Path, silver_dir: Path, cible: date, aujourd_hui: date, jours: int, commit: str = "inconnu"
) -> int:
    erreurs = cible_pas_prete = 0
    for recul in range(jours + 1):
        jour = cible - timedelta(days=recul)
        for marche in MARCHES:
            table = f"{marche}.{KIND} {jour}"
            try:
                r = construire_trades(data_dir, silver_dir, marche, jour, aujourd_hui, NORMALIZERS[KIND], commit=commit)
            except PasPret as raison:
                if jour == cible:
                    cible_pas_prete += 1
                    logger.warning("%s : pas prêt (%s)", table, raison)
                else:
                    logger.info("%s : ignoré (%s)", table, raison)  # purgé ou antérieur à la collecte
                continue
            except Exception:  # noqa: BLE001 - une table en échec ne doit pas empêcher les autres
                erreurs += 1
                logger.exception("%s : échec", table)
                continue
            b = r.bilan
            logger.info(
                "%s : %s (lus %d, écrits %d, doublons %d, hors fenêtre %d, invalides %d, illisibles %d)",
                table, r.statut.value, b.lus, b.ecrits, b.doublons, b.hors_fenetre, b.invalides, b.illisibles,
            )
            if b.divergences:
                logger.warning("%s : %d identifiant(s) avec des contenus différents", table, b.divergences)
            if b.invalides or b.illisibles:
                logger.warning("%s : %d invalide(s), %d illisible(s)", table, b.invalides, b.illisibles)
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
    return executer(args.data_dir, args.silver_dir, cible, aujourd_hui, args.jours, os.environ.get("GIT_COMMIT", "inconnu"))


if __name__ == "__main__":
    sys.exit(main())
