"""Publication d'une partition : fichiers atomiques et manifeste.

Le manifeste est écrit en dernier et supprimé en premier : une partition sans manifeste
valide est considérée comme absente et sera reconstruite.
"""

import json
import os
from pathlib import Path

MANIFESTE = "_manifeste.json"


def _fsync(chemin: Path) -> None:
    fd = os.open(chemin, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def publier(temporaire: Path, final: Path) -> None:
    """Remplace `final` par `temporaire`, de façon atomique et durable (même système de fichiers)."""
    _fsync(temporaire)
    os.replace(temporaire, final)
    _fsync(final.parent)


def lire_manifeste(dossier: Path) -> dict | None:
    try:
        return json.loads((dossier / MANIFESTE).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def invalider(dossier: Path) -> None:
    (dossier / MANIFESTE).unlink(missing_ok=True)


def ecrire_manifeste(dossier: Path, travail: Path, contenu: dict) -> None:
    temporaire = travail / MANIFESTE
    temporaire.write_text(json.dumps(contenu, indent=2, ensure_ascii=False), encoding="utf-8")
    publier(temporaire, dossier / MANIFESTE)
