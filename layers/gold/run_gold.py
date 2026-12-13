"""Construit les tables Gold des jours dont le Silver est publié.

Deux passes : `barres_1m` pour tous les jours d'abord (elle lit Silver), puis les tables dérivées
(`barres_5m`, `jours`) du plus ancien au plus récent. Ainsi une table dérivée lit toujours des
entrées déjà à jour, y compris le bord de la veille.

Usage seul (sans Silver depuis le Bronze, par exemple après l'import d'une archive mensuelle) :
    python -m layers.gold.run_gold --silver-dir /silver --gold-dir /gold --jour 2026-11-01 --jours 31

Code de sortie : 0 jour cible construit ou à jour ; 75 jour cible pas prêt ; 1 échec.
"""

import argparse
import logging
import os
import sys
from datetime import date, timedelta
from pathlib import Path

from layers.gold import moteur
from layers.gold.barres import construire_barres
from layers.gold.derivees import DERIVEES
from layers.gold.moteur import DefinitionGold
from layers.silver.pret import PasPret

logger = logging.getLogger(__name__)

OK, ERREUR, PAS_PRET = 0, 1, 75


def executer(silver_dir: Path, gold_dir: Path, cible: date, jours: int, commit: str = "inconnu",
             derivees: tuple[DefinitionGold, ...] = DERIVEES) -> int:
    erreurs = cible_pas_prete = 0
    for recul in range(jours + 1):
        jour = cible - timedelta(days=recul)
        libelle = f"gold.barres_1m {jour}"
        try:
            r = construire_barres(silver_dir, gold_dir, jour, commit=commit)
        except PasPret as raison:
            if jour == cible:
                cible_pas_prete += 1
                logger.warning("%s : pas prêt (%s)", libelle, raison)
            else:
                logger.info("%s : ignoré (%s)", libelle, raison)
            continue
        except Exception:  # noqa: BLE001 - un jour en échec ne doit pas empêcher les autres
            erreurs += 1
            logger.exception("%s : échec", libelle)
            continue
        b = r.bilan
        logger.info(
            "%s : %s (minutes complètes fut %d/%d, spot %d/%d, trades manquants fut %d spot %d, "
            "bougies concordantes %d/%d, minutes sans mark price %d, trades complétés fut %d spot %d)",
            libelle, r.statut.value, b.minutes_completes_fut, b.lignes, b.minutes_completes_spot, b.lignes,
            b.trades_manquants_fut, b.trades_manquants_spot, b.minutes_kline_concordantes,
            b.minutes_kline_comparables, b.minutes_sans_mark, b.trades_completes_fut, b.trades_completes_spot,
        )
        if b.minutes_kline_concordantes < b.minutes_kline_comparables:
            logger.warning("%s : %d bougie(s) dont le volume ne correspond pas aux trades spot", libelle,
                           b.minutes_kline_comparables - b.minutes_kline_concordantes)
    for recul in range(jours, -1, -1):   # du plus ancien au plus récent
        jour = cible - timedelta(days=recul)
        for definition in derivees:
            libelle = f"gold.{definition.table} {jour}"
            try:
                r = moteur.construire(definition, gold_dir, jour, commit=commit)
            except PasPret as raison:
                if jour == cible:
                    cible_pas_prete += 1
                    logger.warning("%s : pas prêt (%s)", libelle, raison)
                else:
                    logger.info("%s : ignoré (%s)", libelle, raison)
                break   # les tables suivantes lisent celle-ci : inutile d'essayer
            except Exception:  # noqa: BLE001 - un jour en échec ne doit pas empêcher les autres
                erreurs += 1
                logger.exception("%s : échec", libelle)
                break
            chiffres = ", ".join(f"{cle} {valeur}" for cle, valeur in r.bilan.items())
            logger.info("%s : %s (%s)", libelle, r.statut.value, chiffres)
    if erreurs:
        return ERREUR
    return PAS_PRET if cible_pas_prete else OK


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--silver-dir", type=Path, required=True)
    parser.add_argument("--gold-dir", type=Path, required=True)
    parser.add_argument("--jour", type=date.fromisoformat, required=True)
    parser.add_argument("--jours", type=int, default=0, help="jours revus avant le jour cible")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    return executer(args.silver_dir, args.gold_dir, args.jour, args.jours, os.environ.get("GIT_COMMIT", "inconnu"))


if __name__ == "__main__":
    sys.exit(main())
