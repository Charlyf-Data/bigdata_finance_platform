"""Écriture en Parquet, un dossier par topic et par jour (UTC)."""

import json
import logging
import time
import uuid
from collections import defaultdict
from collections.abc import Callable
from datetime import datetime, timezone
from functools import partial
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from storage.atomique import ecrire_atomique

logger = logging.getLogger(__name__)

# (topic, ligne refusée, raison) : la quarantaine du sink a cette forme
Rejeter = Callable[[str, object, str], None]


class ParquetWriter:
    """Accumule les records en mémoire, puis les écrit par paquets.

    Arborescence : <base_dir>/<topic>/date=YYYY-MM-DD/part-<id>.parquet
    Le payload natif des topics bruts est stocké en texte JSON : son
    format varie selon le type de message, une colonne texte ne casse jamais.

    Chaque fichier est écrit de façon atomique : un arrêt brutal ne laisse
    jamais de part-* tronqué. Un paquet impossible à convertir en Parquet
    (types mélangés dans une colonne) est confié à `rejeter` s'il est fourni ;
    les autres paquets s'écrivent normalement.
    """

    def __init__(
        self,
        base_dir: Path,
        max_rows: int = 50_000,
        max_age_s: float = 60.0,
        clock: Callable[[], float] = time.monotonic,
        rejeter: Rejeter | None = None,
    ) -> None:
        self.base_dir = base_dir
        self.max_rows = max_rows
        self.max_age_s = max_age_s
        self.clock = clock
        self.rejeter = rejeter
        self._buffers: dict[tuple[str, str], list[dict]] = defaultdict(list)
        self._rows = 0
        self._since = clock()

    def write(self, topic: str, record: dict) -> None:
        self._buffers[(topic, _day(record))].append(_flatten(record))
        self._rows += 1

    def should_flush(self) -> bool:
        too_big = self._rows >= self.max_rows
        too_old = self._rows > 0 and self.clock() - self._since >= self.max_age_s
        return too_big or too_old

    def flush(self) -> int:
        """Écrit tous les tampons sur disque et renvoie le nombre de lignes écrites."""
        written = 0
        fichiers = 0
        for (topic, day), rows in self._buffers.items():
            try:
                table = _table(rows)
            except (pa.ArrowInvalid, pa.ArrowTypeError, TypeError, ValueError, OverflowError) as e:
                if self.rejeter is None:
                    raise
                for row in rows:
                    self.rejeter(topic, row, f"conversion Parquet impossible : {e}")
                continue
            final = self.base_dir / topic / f"date={day}" / f"part-{uuid.uuid4().hex}.parquet"
            ecrire_atomique(final, partial(pq.write_table, table))
            written += len(rows)
            fichiers += 1
        if written:
            logger.info("%d lignes écrites dans %d fichiers", written, fichiers)
        self._buffers.clear()
        self._rows = 0
        self._since = self.clock()
        return written


def _table(rows: list[dict]) -> pa.Table:
    """Convertit en table en gardant toutes les colonnes vues dans le paquet.

    pyarrow déduit les colonnes de la première ligne seulement : un champ absent
    de la première ligne mais présent plus loin serait perdu sans ce passage.
    """
    colonnes = list(dict.fromkeys(cle for row in rows for cle in row))
    return pa.Table.from_pylist([{c: row.get(c) for c in colonnes} for row in rows])


def _day(record: dict) -> str:
    """Jour UTC du record : réception pour le brut, événement pour le v1."""
    ts = record.get("received_at") or record.get("event_time")
    moment = datetime.fromtimestamp(ts / 1000, tz=timezone.utc) if ts else datetime.now(timezone.utc)
    return moment.strftime("%Y-%m-%d")


def _flatten(record: dict) -> dict:
    if isinstance(record.get("payload"), (dict, list)):
        return {**record, "payload": json.dumps(record["payload"])}
    return record
