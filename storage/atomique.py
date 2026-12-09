"""Écriture atomique d'un fichier : il existe en entier ou pas du tout.

Même méthode que la compaction : un fichier caché .<nom>.tmp, fsync, puis
renommage. Un arrêt brutal laisse au pire un .tmp, que les lectures en
part-* et *.parquet ignorent, et que nettoyer_temporaires() supprime.
"""

import os
from collections.abc import Callable
from pathlib import Path


def ecrire_atomique(final: Path, ecrire: Callable[[Path], None]) -> None:
    """Appelle ecrire(chemin_temporaire), puis met le fichier à sa place finale."""
    final.parent.mkdir(parents=True, exist_ok=True)
    temporaire = final.with_name(f".{final.name}.tmp")
    try:
        ecrire(temporaire)
        _fsync(temporaire, os.O_RDONLY)
        os.replace(temporaire, final)
    except BaseException:
        temporaire.unlink(missing_ok=True)
        raise
    _fsync(final.parent, os.O_RDONLY)  # le renommage lui-même survit à une coupure


def nettoyer_temporaires(base_dir: Path) -> int:
    """Supprime les .part-*.tmp laissés par un arrêt brutal du sink.

    Leurs messages n'ont jamais été commités : Kafka les redonnera.
    Les temporaires de la compaction (.compacte-*.tmp) ne sont pas touchés.
    """
    orphelins = [f for f in base_dir.rglob(".part-*.tmp") if f.is_file()]
    for f in orphelins:
        f.unlink(missing_ok=True)
    return len(orphelins)


def _fsync(chemin: Path, mode: int) -> None:
    fd = os.open(chemin, mode)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
