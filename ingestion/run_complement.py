"""Complète les trous de trades des derniers jours par l'API REST, puis par les archives publiques.

Usage :
    python -m ingestion.run_complement --data-dir /data --silver-dir /silver --transit /transit
                                       [--jour 2026-12-09] [--jours 4]

Sources, dans l'ordre : l'API REST, puis les archives journalières data.binance.vision (téléchargées dans
`--transit`, vérifiées, supprimées en fin d'exécution). `--transit` sert aussi au débordement de DuckDB :
il doit être sur le disque et accessible en écriture, le reste du conteneur étant en lecture seule.

Jour cible par défaut : avant-hier (UTC), comme Silver. Les `--jours` jours précédents sont revus.
Une fois le complément écrit, relancer `layers.run_couches` : Silver et Gold se reconstruisent seuls.

Code de sortie : 0 aucun échec (rien à faire, complément écrit, ou trous qu'aucune source ne couvre
encore) ; 1 au moins un trou non complété pour une autre raison (réponse incohérente, archive invalide…).
"""

import argparse
import logging
import sys
import time
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from exchanges.binance.aggtrades import BinanceAggTrades
from exchanges.binance.archives import ArchiveBinance
from ingestion.complement import completer

OK, ERREUR = 0, 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--silver-dir", type=Path, required=True)
    parser.add_argument("--transit", type=Path, required=True,
                        help="dossier de travail sur le disque : archives téléchargées et débordement de DuckDB")
    parser.add_argument("--jour", type=date.fromisoformat)
    parser.add_argument("--jours", type=int, default=4, help="jours revus avant le jour cible")
    parser.add_argument("--marches", nargs="+", default=["spot", "futures"])
    parser.add_argument("--max-trades", type=int, default=50_000)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    cible = args.jour or datetime.now(UTC).date() - timedelta(days=2)
    jours = [cible - timedelta(days=r) for r in range(args.jours, -1, -1)]
    if not args.transit.is_dir():
        parser.error(f"--transit {args.transit} : dossier absent (il doit être monté et accessible en écriture)")
    sources = [BinanceAggTrades(), ArchiveBinance(args.transit)]
    try:
        rapport = completer(args.data_dir, args.silver_dir, jours, args.marches, sources,
                            horloge_ms=lambda: time.time_ns() // 1_000_000, travail=args.transit,
                            max_trades=args.max_trades)
    finally:
        for source in sources:
            source.fermer()
    logging.info("complément : %d trou(s) vus, %d déjà complétés, %d trade(s) écrits dans %d fichier(s), "
                 "%d couvert(s) par aucune source, %d échec(s)", rapport.trous, rapport.deja_completes,
                 rapport.trades_ecrits, len(rapport.fichiers), len(rapport.hors_sources), len(rapport.erreurs))
    for trou in rapport.hors_sources:
        logging.warning("couvert par aucune source pour l'instant : %s", trou)
    for erreur in rapport.erreurs:
        logging.warning("ÉCHEC : %s", erreur)
    return ERREUR if rapport.erreurs else OK


if __name__ == "__main__":
    sys.exit(main())
