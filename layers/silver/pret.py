"""Un jour de Silver est-il constructible ? Règle unique, partagée par toutes les tables.

Silver(D) lit le Bronze raw de D et de D+1 : raw est rangé par heure de réception,
donc un événement de 23:59:59.9 reçu à 00:00:00.1 se trouve dans le dossier de D+1.
Les deux jours doivent être fermés et compactés, sans fichier minute restant :
c'est la même règle que l'envoi vers S3, et elle garantit que deux exécutions
lisent exactement les mêmes fichiers.
"""

from datetime import date, timedelta
from pathlib import Path


class PasPret(Exception):
    """Les entrées ne sont pas encore stables : réessayer plus tard, ce n'est pas une erreur."""


def entrees_raw(data_dir: Path, topic_raw: str, jour: date, aujourd_hui: date) -> list[Path]:
    """Fichiers compactés de `jour` et du lendemain, dans un ordre stable.

    `aujourd_hui` (UTC) est fourni par l'appelant : la fonction ne lit aucune horloge.
    """
    lendemain = jour + timedelta(days=1)
    if lendemain >= aujourd_hui:
        raise PasPret(f"{topic_raw} : le {lendemain} n'est pas encore fermé")

    fichiers: list[Path] = []
    for j in (jour, lendemain):
        dossier = data_dir / topic_raw / f"date={j.isoformat()}"
        if not dossier.is_dir():
            # Purgé (à recharger depuis S3) ou jamais collecté : dans le doute, on ne
            # fabrique pas un Silver incomplet en silence.
            raise PasPret(f"{topic_raw} : dossier du {j} absent")
        if any(dossier.glob("part-*.parquet")):
            raise PasPret(f"{topic_raw} : le {j} n'est pas encore compacté")
        compactes = sorted(dossier.glob("compacte-*.parquet"))
        if not compactes:
            raise PasPret(f"{topic_raw} : aucun fichier compacté le {j}")
        fichiers.extend(compactes)
    return fichiers
