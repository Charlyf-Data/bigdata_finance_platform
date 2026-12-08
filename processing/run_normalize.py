"""Point d'entrée du normaliseur : topics bruts -> topics v1.

Depuis la racine du projet :
    python3 -m processing.run_normalize

Changer d'exchange : remplacer l'import exchanges.binance et le préfixe EXCHANGE.
"""

import logging
from collections.abc import Callable
from typing import Protocol

from confluent_kafka import Producer

from common.kafka_config import KafkaConfig
from common.kafka_publisher import KafkaPublisher
from common.kafka_reader import KafkaReader
from common.logging_setup import setup_logging
from common.shutdown import ShutdownHandler
from exchanges.binance.normalize import NORMALIZERS
from processing.normalizer import Normalizer

logger = logging.getLogger(__name__)

EXCHANGE = "binance"


class Lecteur(Protocol):
    def poll_batch(self) -> list[tuple[str, dict]]: ...
    def commit(self) -> None: ...


class Publieur(Protocol):
    def flush_ou_echec(self) -> None: ...


def normaliser_en_continu(
    reader: Lecteur,
    normalizer: Normalizer,
    publisher: Publieur,
    doit_arreter: Callable[[], bool],
) -> None:
    """Normalise lot par lot ; valide la lecture seulement après livraison des v1.

    Une LivraisonEchouee remonte sans commit : au redémarrage, Kafka redonne
    le lot depuis le dernier commit. Au pire des doublons, jamais une perte.
    """
    while not doit_arreter():
        batch = reader.poll_batch()
        for _topic, raw in batch:
            normalizer.handle(raw)
        if batch:
            publisher.flush_ou_echec()  # lève si un seul v1 n'est pas confirmé...
            reader.commit()             # ...donc ce commit n'a lieu qu'après livraison
    publisher.flush_ou_echec()
    reader.commit()


def run_normalize() -> None:
    kafka = KafkaConfig()
    raw_topics = sorted(
        t for t in kafka.topics if t.startswith(f"{EXCHANGE}.") and t.endswith(".raw")
    )
    reader = KafkaReader(kafka.bootstrap_servers, f"normalizer-{EXCHANGE}", raw_topics)
    publisher = KafkaPublisher(Producer({"bootstrap.servers": kafka.bootstrap_servers}))
    normalizer = Normalizer(NORMALIZERS, kafka.topics, publisher.publish)
    shutdown = ShutdownHandler()

    logger.info("Normalisation de %d topics bruts", len(raw_topics))
    try:
        normaliser_en_continu(reader, normalizer, publisher, lambda: shutdown.should_stop)
    finally:
        reader.close()  # sans commit : quitte le groupe tout de suite, le redémarrage est rapide
    logger.info("Arrêt propre du normaliseur")


def main() -> None:
    setup_logging()
    run_normalize()


if __name__ == "__main__":
    main()
