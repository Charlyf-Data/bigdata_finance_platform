"""Conventions des scripts de déploiement, vérifiées sur leur texte.

Incident du 14/12 : un complément recopié avec `install` sans `-p` avait une date plus récente que son objet
S3 ; l'upload de nuit (`--immutable`, comparaison par date) l'a pris pour un fichier modifié. Deux règles :
- toute copie `--immutable` vers S3 compare par empreinte (`--checksum`), jamais par date ;
- toute copie de fichier par `install` garde la date (`-p`).
"""

import re
from pathlib import Path

import pytest

SCRIPTS = sorted((Path(__file__).resolve().parent.parent / "deploy").rglob("*.sh"))


def commandes(script: Path) -> list[str]:
    """Les lignes du script, les suites de ligne (`\\` en fin de ligne) réunies, sans les commentaires."""
    texte = re.sub(r"\\\n\s*", " ", script.read_text())
    return [ligne.split(" #")[0].strip() for ligne in texte.splitlines() if not ligne.lstrip().startswith("#")]


@pytest.mark.parametrize("script", SCRIPTS, ids=lambda s: s.name)
def test_copie_immuable_compare_par_empreinte(script):
    fautives = [c for c in commandes(script) if "rclone copy" in c and "--immutable" in c and "--checksum" not in c]
    assert not fautives, fautives


def options_install(commande: str) -> str | None:
    """Les lettres des options de `install` dans la commande (`-o`, `-g`, `-m` prennent un argument), ou None."""
    mots = commande.replace("(", " ").replace(";", " ").split()
    if "install" not in mots:
        return None
    lettres, suite = "", iter(mots[mots.index("install") + 1:])
    for mot in suite:
        if mot in ("-o", "-g", "-m"):
            next(suite, None)
        elif mot.startswith("-"):
            lettres += mot[1:]
        else:
            break
    return lettres


@pytest.mark.parametrize("script", SCRIPTS, ids=lambda s: s.name)
def test_install_de_fichier_garde_la_date(script):
    fautives = [c for c in commandes(script)
                if (o := options_install(c)) is not None and "d" not in o and "p" not in o]
    assert not fautives, fautives


def test_la_regle_install_voit_une_faute():
    assert options_install('install -o "$U" -g "$U" -m 644 a b') == ""
    assert options_install('install -p -o "$U" -m 644 a b') == "p"
    assert options_install('install -d -m 755 "$T"') == "d"


def test_les_regles_voient_les_scripts():
    noms = {s.name for s in SCRIPTS}
    assert {"upload.sh", "rattrapage.sh", "historique.sh"} <= noms
