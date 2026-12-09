"""Point d'entrée du stockage : tous les topics -> fichiers Parquet.

Depuis la racine du projet :
    python3 -m storage.sink

Règle : écrire sur disque (archive et quarantaine), puis valider l'offset.
Un crash entre les deux peut dupliquer quelques messages, jamais en perdre.
Un message que le sink ne peut pas archiver part en quarantaine au lieu de
bloquer tout le Bronze.
"""

import logging
import os
from collections.abc import Callable
from pathlib import Path
from typing import Protocol

from common.kafka_config import KafkaConfig
from common.kafka_reader import KafkaReader
from common.logging_setup import setup_logging
from common.shutdown import ShutdownHandler
from storage.atomique import nettoyer_temporaires
from storage.parquet_writer import ParquetWriter
from storage.quarantaine import Quarantaine
from storage.validation import valider

logger = logging.getLogger(__name__)

# Au-delà, la quarantaine force une écriture même si le writer n'a rien à écrire
MAX_EN_QUARANTAINE = 10_000


class Lecteur(Protocol):
    def poll_batch(self) -> list[tuple[str, dict]]: ...
    def commit(self) -> None: ...


def archiver_en_continu(
    reader: Lecteur,
    writer: ParquetWriter,
    quarantaine: Quarantaine,
    doit_arreter: Callable[[], bool],
) -> None:
    """Trie chaque message vers l'archive ou la quarantaine, écrit, puis commite."""
    while not doit_arreter():
        for topic, record in reader.poll_batch():
            raison = valider(topic, record)
            if raison:
                quarantaine.ajouter(topic, record, raison)
            else:
                writer.write(topic, record)
        if writer.should_flush() or len(quarantaine) >= MAX_EN_QUARANTAINE:
            _ecrire_puis_valider(reader, writer, quarantaine)
    _ecrire_puis_valider(reader, writer, quarantaine)


def _ecrire_puis_valider(reader: Lecteur, writer: ParquetWriter, quarantaine: Quarantaine) -> None:
    writer.flush()       # peut confier des paquets refusés à la quarantaine...
    quarantaine.flush()  # ...donc elle s'écrit après lui
    reader.commit()      # et la lecture n'est validée qu'une fois tout sur disque


def run_sink() -> None:
    kafka = KafkaConfig()
    base_dir = Path(os.getenv("DATA_DIR", "data"))
    orphelins = nettoyer_temporaires(base_dir)
    if orphelins:
        logger.warning("%d fichiers temporaires d'un arrêt brutal supprimés", orphelins)

    quarantaine = Quarantaine(base_dir)
    reader = KafkaReader(kafka.bootstrap_servers, "storage-sink", kafka.topics,
                         on_illisible=quarantaine.ajouter)
    writer = ParquetWriter(base_dir, rejeter=quarantaine.ajouter)
    shutdown = ShutdownHandler()

    logger.info("Stockage de %d topics vers %s", len(kafka.topics), base_dir)
    try:
        archiver_en_continu(reader, writer, quarantaine, lambda: shutdown.should_stop)
    finally:
        reader.close()  # sans commit : ce qui n'est pas écrit sera relu au redémarrage
    logger.info("Arrêt propre du stockage")


def main() -> None:
    setup_logging()
    run_sink()


if __name__ == "__main__":
    main()
