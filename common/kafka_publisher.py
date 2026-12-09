"""Publication générique dans Kafka : un topic, une clé, une valeur JSON.

Garantie : un échec de livraison n'est jamais silencieux. Il est compté, et
publish() comme flush_ou_echec() lèvent LivraisonEchouee dès qu'il y en a un.
"""

import json
import logging

from confluent_kafka import Producer

from common.errors import LivraisonEchouee

logger = logging.getLogger(__name__)


class KafkaPublisher:
    """Envoie des messages JSON dans Kafka.

    Le Producer est injecté : un seul par processus, remplaçable par un faux en test.
    """

    def __init__(
        self,
        producer: Producer,
        essais_file_pleine: int = 3,
        attente_file_pleine_s: float = 1.0,
    ) -> None:
        self.producer = producer
        self.essais_file_pleine = essais_file_pleine
        self.attente_file_pleine_s = attente_file_pleine_s
        self.echecs = 0

    def publish(self, topic: str, key: str, value: dict) -> None:
        """Dépose le message dans le tampon, puis traite les accusés en attente.

        Raises:
            LivraisonEchouee: la file locale reste pleine, ou Kafka a refusé
                un message (celui-ci ou un précédent).
        """
        donnees = json.dumps(value)
        for _ in range(self.essais_file_pleine):
            try:
                self.producer.produce(topic, key=key, value=donnees, on_delivery=self._on_delivery)
                break
            except BufferError:
                # File locale pleine : Kafka ne suit plus. Traiter des accusés libère de la place.
                self.producer.poll(self.attente_file_pleine_s)
        else:
            raise LivraisonEchouee(
                f"file d'envoi pleine après {self.essais_file_pleine} essais (topic {topic})"
            )
        self.producer.poll(0)
        self._verifier()

    def flush(self, timeout: float = 10.0) -> int:
        """Attend la livraison des messages en tampon, au plus `timeout` secondes.

        Returns:
            Le nombre de messages restés non livrés (0 si tout est parti).
        """
        remaining = self.producer.flush(timeout)
        if remaining:
            logger.error("%d messages non livrés : Kafka injoignable ?", remaining)
        return remaining

    def flush_ou_echec(self, timeout: float = 10.0) -> None:
        """Attend que Kafka ait confirmé chaque message envoyé, sinon lève une erreur.

        À appeler avant de valider une lecture : sans exception, tout est livré.

        Raises:
            LivraisonEchouee: un message attend encore, ou Kafka en a refusé un.
        """
        restants = self.flush(timeout)
        if restants:
            raise LivraisonEchouee(f"{restants} messages toujours en attente après {timeout}s")
        self._verifier()

    def _verifier(self) -> None:
        if self.echecs:
            raise LivraisonEchouee(f"{self.echecs} messages refusés par Kafka")

    def _on_delivery(self, err, msg) -> None:
        """Appelé par poll() et flush() pour chaque accusé de réception."""
        if err is not None:
            self.echecs += 1
            logger.error("Échec de livraison vers %s : %s", msg.topic(), err)
