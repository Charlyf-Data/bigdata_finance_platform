"""Complète les trous de trades des derniers jours par l'API REST.

Usage :
    python -m ingestion.run_complement --data-dir /data --silver-dir /silver [--jour 2026-12-09] [--jours 4]

Jour cible par défaut : avant-hier (UTC), comme Silver. Les `--jours` jours précédents sont revus.
Une fois le complément écrit, relancer `layers.run_couches` : Silver et Gold se reconstruisent seuls.

Code de sortie : 0 aucun échec (rien à faire, complément écrit, ou trous hors de l'historique de l'API,
à combler par les archives) ; 1 au moins un trou non complété pour une autre raison.
"""

import argparse
import logging
import sys
import time
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from exchanges.binance.aggtrades import BinanceAggTrades
from ingestion.complement import completer

OK, ERREUR = 0, 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--silver-dir", type=Path, required=True)
    parser.add_argument("--jour", type=date.fromisoformat)
    parser.add_argument("--jours", type=int, default=4, help="jours revus avant le jour cible")
    parser.add_argument("--marches", nargs="+", default=["spot", "futures"])
    parser.add_argument("--max-trades", type=int, default=50_000)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    cible = args.jour or datetime.now(UTC).date() - timedelta(days=2)
    jours = [cible - timedelta(days=r) for r in range(args.jours, -1, -1)]
    rapport = completer(args.data_dir, args.silver_dir, jours, args.marches, BinanceAggTrades(),
                        horloge_ms=lambda: time.time_ns() // 1_000_000, max_trades=args.max_trades)
    logging.info("complément : %d trou(s) vus, %d déjà complétés, %d trade(s) écrits dans %d fichier(s), "
                 "%d hors de l'historique de l'API, %d échec(s)", rapport.trous, rapport.deja_completes,
                 rapport.trades_ecrits, len(rapport.fichiers), len(rapport.hors_api), len(rapport.erreurs))
    for trou in rapport.hors_api:
        logging.warning("hors de l'historique de l'API (archives) : %s", trou)
    for erreur in rapport.erreurs:
        logging.warning("ÉCHEC : %s", erreur)
    return ERREUR if rapport.erreurs else OK


if __name__ == "__main__":
    sys.exit(main())
