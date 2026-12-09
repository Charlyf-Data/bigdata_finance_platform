"""Compacte les topics bruts de tous les jours fermés qui ont encore des fichiers minute.

Usage :
    python -m storage.run_compaction --data-dir /data [--jour 2026-11-02]

Sans --jour, tous les jours fermés (avant aujourd'hui, en UTC) qui ont encore des
fichiers minute sont traités : une nuit manquée est rattrapée la nuit suivante.
Pour chaque jour compacté, la couverture des 24 heures est contrôlée (non bloquant).

Code de sortie : 0 si tout est compacté (alertes éventuelles comprises), 1 si un topic
est bloqué, 2 si le jour demandé n'est pas fermé.
"""

import argparse
import logging
import sys
from datetime import date, datetime, timezone
from functools import partial
from pathlib import Path

from exchanges.binance.controles import CONTROLES, SEUILS_SILENCE_MS
from quality.couverture import mesurer_couverture
from quality.porte import controler_jour
from storage.compaction import (
    Statut,
    compacter_jour,
    connexion_duckdb,
    fichiers_compactes,
    source,
)

logger = logging.getLogger(__name__)

STATUTS_ECRITS = {Statut.COMPACTE, Statut.COMPLEMENT, Statut.REPRISE}


def kind_du_topic(topic: str) -> str:
    """`binance.futures.depth-snapshot.raw` -> `depth-snapshot`."""
    return topic.split(".")[-2]


def jour_du_dossier(dossier_jour: Path) -> date | None:
    """`date=2026-11-02` -> 2026-11-02 ; None si le nom n'est pas une date."""
    try:
        return date.fromisoformat(dossier_jour.name.removeprefix("date="))
    except ValueError:
        return None


def jours_a_traiter(dossier_topic: Path, aujourdhui: date) -> list[Path]:
    """Jours fermés qui ont encore des fichiers minute, du plus ancien au plus récent."""
    jours = []
    for dossier_jour in sorted(dossier_topic.glob("date=*")):
        jour = jour_du_dossier(dossier_jour)
        if jour is not None and jour < aujourdhui and any(dossier_jour.glob("part-*.parquet")):
            jours.append(dossier_jour)
    return jours


def alertes_couverture(dossier_jour: Path, seuil_ms: int) -> tuple[str, ...]:
    """Couverture des 24 heures, mesurée sur tous les fichiers compactés du jour."""
    compactes = fichiers_compactes(dossier_jour)
    if not compactes:
        return ()
    con = connexion_duckdb(dossier_jour)
    try:
        couverture = mesurer_couverture(con, source(compactes))
    finally:
        con.close()
    return couverture.alertes(seuil_ms) if couverture is not None else ("aucune ligne",)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--jour", type=date.fromisoformat)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    aujourdhui = datetime.now(timezone.utc).date()
    if args.jour is not None and args.jour >= aujourdhui:
        logger.error("Jour %s non fermé (aujourd'hui UTC : %s) : refus", args.jour, aujourdhui)
        return 2

    verifier = partial(controler_jour, controles=CONTROLES)
    bloques = traites = 0
    for dossier_topic in sorted(args.data_dir.glob("*.raw")):
        kind = kind_du_topic(dossier_topic.name)
        if args.jour is not None:
            demande = dossier_topic / f"date={args.jour.isoformat()}"
            jours = [demande] if demande.is_dir() else []
        else:
            jours = jours_a_traiter(dossier_topic, aujourdhui)
        for dossier_jour in jours:
            nom = f"{dossier_topic.name} {dossier_jour.name.removeprefix('date=')}"
            r = compacter_jour(dossier_jour, kind, verifier)
            ratio = f", ratio {r.ratio:.2f}" if r.ratio is not None else ""
            logger.info("%s : %s (%d fichiers%s)", nom, r.statut.value, r.fichiers_source, ratio)
            alertes = list(r.alertes)
            if r.statut in STATUTS_ECRITS and kind in SEUILS_SILENCE_MS:
                alertes += alertes_couverture(dossier_jour, SEUILS_SILENCE_MS[kind])
            for alerte in alertes:
                logger.warning("%s : %s", nom, alerte)
            bloques += r.statut is Statut.BLOQUE
            traites += 1
    if traites == 0:
        logger.info("Aucun jour fermé à compacter")
    return 1 if bloques else 0


if __name__ == "__main__":
    sys.exit(main())
