"""Contrôle minimal d'un message avant archivage : ce sans quoi le sink ne peut pas l'écrire.

Ce n'est pas la porte qualité : on vérifie seulement que le message a un
horodatage utilisable pour le ranger, et un contenu pour le brut.
"""

# Bornes d'un horodatage plausible, en millisecondes : 2017-07-14 à 2100-01-01.
# Hors de ces bornes, le jour de rangement serait absurde (1970) ou incalculable.
_MIN_MS = 1_500_000_000_000
_MAX_MS = 4_102_444_800_000


def valider(topic: str, record: dict) -> str | None:
    """Renvoie None si le message peut être archivé, sinon la raison du refus."""
    if topic.endswith(".raw"):
        if not _horodatage(record.get("received_at")):
            return "received_at absent, non entier ou hors bornes"
        if record.get("payload") is None:
            return "payload absent"
        return None
    event_time = record.get("event_time")
    if event_time is not None and not _horodatage(event_time):
        return "event_time non entier ou hors bornes"
    return None


def _horodatage(valeur: object) -> bool:
    # bool est un int en Python : True passerait pour 1 sans ce test
    return isinstance(valeur, int) and not isinstance(valeur, bool) and _MIN_MS <= valeur < _MAX_MS
