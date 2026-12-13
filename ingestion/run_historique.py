"""Import de l'historique : une archive mensuelle d'aggTrades data.binance.vision, en deux temps.

Usage :
    python -m ingestion.run_historique telecharger --mois 2026-10 --transit /transit
    python -m ingestion.run_historique silver --mois 2026-10 --transit /transit --silver-dir /silver

`telecharger` (seule étape avec du réseau) : zip + `.CHECKSUM` dans le transit, sha256 vérifié.
Entre les deux, le script de déploiement envoie le zip dans S3 (copie immuable, vérifiée).
`silver` (sans réseau) : revérifie le sha256, extrait le CSV, le convertit en SQL et publie une
partition Silver par jour. Les jours déjà construits depuis le flux ne sont jamais remplacés.

Codes de sortie : 0 succès ; 1 échec ; 3 archive pas encore publiée (télécharger), ou absente du
transit (silver).
"""

import argparse
import logging
import os
import shutil
import sys
from pathlib import Path

from exchanges.binance.archives import (
    ArchiveInvalide,
    cle_archive,
    extraire_csv,
    requete_aggtrades,
    telecharger_verifie,
    url_mois,
    verifier,
)
from layers.silver.archive import importer, ranger_par_jour
from layers.silver.tables import TRADE

OK, ERREUR, ABSENTE = 0, 1, 3

logger = logging.getLogger(__name__)


def _mois(valeur: str) -> str:
    annee, mois = valeur.split("-")
    if len(annee) != 4 or len(mois) != 2 or not (annee + mois).isdigit() or not 1 <= int(mois) <= 12:
        raise argparse.ArgumentTypeError(f"mois attendu au format AAAA-MM : {valeur!r}")
    return valeur


def telecharger(args: argparse.Namespace) -> int:
    url = url_mois(args.marche, args.symbol, args.mois)
    zip_ = telecharger_verifie(url, args.transit)
    if zip_ is None:
        logger.warning("%s : pas (encore) publiée", url.rsplit("/", 1)[1])
        return ABSENTE
    print(cle_archive(url))  # le script de déploiement s'en sert comme chemin S3
    return OK


def silver(args: argparse.Namespace) -> int:
    url = url_mois(args.marche, args.symbol, args.mois)
    zip_ = args.transit / url.rsplit("/", 1)[1]
    if not zip_.exists():
        logger.error("%s absent du transit : lancer d'abord `telecharger`", zip_.name)
        return ABSENTE
    empreinte = verifier(zip_)
    entree = {"nom": cle_archive(url), "octets": zip_.stat().st_size, "sha256": empreinte}
    csv = args.transit / zip_.name.replace(".zip", ".csv")
    try:
        entete, nb_colonnes = extraire_csv(zip_, csv)
        rejeu = ranger_par_jour(requete_aggtrades(csv, entete, nb_colonnes, args.marche, args.symbol), args.transit)
        csv.unlink()  # plusieurs Go : libérés avant la publication
        resultats = importer(TRADE, args.silver_dir, args.marche, rejeu, entree,
                             commit=os.environ.get("GIT_COMMIT", "inconnu"))
    finally:
        csv.unlink(missing_ok=True)
        shutil.rmtree(args.transit / "rejeu", ignore_errors=True)
    for r in resultats:
        if r.statut is None:
            logger.info("%s.trade %s : construit depuis le flux, laissé tel quel", args.marche, r.jour)
            continue
        b = r.bilan
        logger.info("%s.trade %s : %s (lus %d, écrits %d, doublons %d, invalides %d, divergences %d)",
                    args.marche, r.jour, r.statut.value, b.lus, b.ecrits, b.doublons, b.invalides, b.divergences)
        if b.invalides or b.divergences:
            logger.warning("%s.trade %s : %d invalide(s), %d divergence(s)", args.marche, r.jour, b.invalides,
                           b.divergences)
    importes = [r for r in resultats if r.statut is not None]
    logger.info("historique %s : %d jour(s) publiés ou à jour, %d laissé(s) au flux, %d trade(s) écrits",
                args.mois, len(importes), len(resultats) - len(importes), sum(r.bilan.ecrits for r in importes))
    return OK


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    etapes = parser.add_subparsers(dest="etape", required=True)
    for nom in ("telecharger", "silver"):
        p = etapes.add_parser(nom)
        p.add_argument("--mois", type=_mois, required=True)
        p.add_argument("--transit", type=Path, required=True)
        p.add_argument("--marche", default="futures", choices=["futures", "spot"])
        p.add_argument("--symbol", default="BTCUSDT")
        if nom == "silver":
            p.add_argument("--silver-dir", type=Path, required=True)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", stream=sys.stderr)
    if not args.transit.is_dir():
        parser.error(f"--transit {args.transit} : dossier absent")
    try:
        return telecharger(args) if args.etape == "telecharger" else silver(args)
    except ArchiveInvalide as e:
        logger.error("archive refusée : %s", e)
        return ERREUR


if __name__ == "__main__":
    sys.exit(main())
