"""Quarantaine : ce que le sink ne peut pas archiver, gardé au lieu de tout bloquer.

Arborescence : <base_dir>/_quarantaine/<topic>/date=YYYY-MM-DD/part-<id>.jsonl
Une ligne JSON par message : topic, raison, heure de mise en quarantaine, et le
message tel que reçu. Du texte et non du Parquet : un message cassé ne rentre
pas forcément dans un schéma, une ligne de texte passe toujours.
Le jour est celui de la mise en quarantaine : l'horodatage du message n'est pas fiable.
"""

import json
import logging
import time
import uuid
from collections import Counter, defaultdict
from collections.abc import Callable
from datetime import datetime, timezone
from functools import partial
from pathlib import Path

from storage.atomique import ecrire_atomique

logger = logging.getLogger(__name__)

DOSSIER = "_quarantaine"


class Quarantaine:
    """Accumule les messages refusés, puis les écrit de façon atomique à chaque flush."""

    def __init__(self, base_dir: Path, horloge: Callable[[], float] = time.time) -> None:
        self.dossier = base_dir / DOSSIER
        self.horloge = horloge
        self._lignes: dict[tuple[str, str], list[str]] = defaultdict(list)
        self._raisons: Counter[str] = Counter()

    def __len__(self) -> int:
        return sum(len(lignes) for lignes in self._lignes.values())

    def ajouter(self, topic: str, message: object, raison: str) -> None:
        moment = datetime.fromtimestamp(self.horloge(), tz=timezone.utc)
        ligne = json.dumps(
            {
                "topic": topic,
                "raison": raison,
                "mis_en_quarantaine_a": moment.isoformat(timespec="milliseconds"),
                "message": message,
            },
            ensure_ascii=False,
            default=str,
        )
        self._lignes[(topic, moment.strftime("%Y-%m-%d"))].append(ligne)
        self._raisons[f"{topic} : {raison.split(' : ')[0]}"] += 1

    def flush(self) -> int:
        """Écrit les messages en attente et renvoie leur nombre."""
        total = len(self)
        for (topic, jour), lignes in self._lignes.items():
            final = self.dossier / topic / f"date={jour}" / f"part-{uuid.uuid4().hex}.jsonl"
            contenu = "\n".join(lignes) + "\n"
            ecrire_atomique(final, partial(_ecrire_texte, contenu))
        if total:
            detail = ", ".join(f"{cle} ({n})" for cle, n in self._raisons.most_common(5))
            logger.warning("%d messages mis en quarantaine : %s", total, detail)
        self._lignes.clear()
        self._raisons.clear()
        return total


def _ecrire_texte(contenu: str, chemin: Path) -> None:
    chemin.write_text(contenu, encoding="utf-8")
