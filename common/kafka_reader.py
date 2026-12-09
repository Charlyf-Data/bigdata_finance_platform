"""Lecture générique de Kafka par lots, avec validation manuelle des offsets.

Partagé par processing (normaliseur) et storage (sink) : les deux lisent Kafka.
"""

import json
import logging
from collections.abc import Callable, Iterable

from confluent_kafka import Consumer, KafkaError

logger = logging.getLogger(__name__)

# (topic, message tel que reçu, raison) : la quarantaine du sink a cette forme
SurIllisible = Callable[[str, object, str], None]


class KafkaReader:
    """Lit des messages JSON par lots ; les offsets n'avancent que sur commit().

    Un message qui n'est pas un objet JSON n'entre jamais dans un lot. Il est
    confié à on_illisible s'il est fourni (le sink le met en quarantaine),
    sinon il est seulement journalisé.
    """

    def __init__(
        self,
        bootstrap_servers: str,
        group_id: str,
        topics: Iterable[str],
        on_illisible: SurIllisible | None = None,
    ) -> None:
        self.consumer = Consumer({
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        })
        self.consumer.subscribe(sorted(topics))
        self.on_illisible = on_illisible
        self._uncommitted = False

    def poll_batch(self, max_messages: int = 500, timeout: float = 1.0) -> list[tuple[str, dict]]:
        """Renvoie jusqu'à max_messages couples (topic, objet JSON décodé)."""
        batch: list[tuple[str, dict]] = []
        for msg in self.consumer.consume(num_messages=max_messages, timeout=timeout):
            erreur = msg.error()
            if erreur is not None:
                if erreur.code() != KafkaError._PARTITION_EOF:
                    logger.error("Erreur de lecture : %s", erreur)
                continue
            self._uncommitted = True
            topic, brut = msg.topic() or "?", msg.value()
            if brut is None:
                self._illisible(topic, None, "message vide")
                continue
            try:
                valeur = json.loads(brut)
            except (TypeError, ValueError) as e:
                self._illisible(topic, brut, f"JSON illisible : {e}")
                continue
            if not isinstance(valeur, dict):
                self._illisible(topic, brut, f"pas un objet JSON ({type(valeur).__name__})")
                continue
            batch.append((topic, valeur))
        return batch

    def commit(self) -> None:
        """Valide les offsets de tout ce qui a été lu jusqu'ici."""
        if self._uncommitted:
            self.consumer.commit(asynchronous=False)
            self._uncommitted = False

    def close(self) -> None:
        self.consumer.close()

    def _illisible(self, topic: str, brut: bytes | None, raison: str) -> None:
        if self.on_illisible is None:
            logger.warning("Message ignoré sur %s : %s", topic, raison)
            return
        texte = brut.decode("utf-8", errors="replace") if brut is not None else ""
        self.on_illisible(topic, texte, raison)
