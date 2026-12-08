"""Couverture temporelle d'un jour : les messages couvrent-ils bien les 24 heures ?

Les contrôles de continuité (trous de trade_id, ruptures du carnet) travaillent jour par
jour : une coupure de 23:50 à 00:10 ne crée de trou interne dans aucun des deux jours.
Ce contrôle mesure le premier et le dernier message du jour, et le plus long silence.
Il ne connaît aucun exchange : le seuil de silence normal lui est fourni.
"""

from dataclasses import dataclass
from datetime import UTC, datetime

import duckdb

JOUR_MS = 86_400_000


@dataclass(frozen=True)
class Couverture:
    premier_ms: int
    dernier_ms: int
    plus_long_silence_ms: int
    silence_depuis_ms: int  # dernier message reçu avant le plus long silence

    @property
    def debut_jour_ms(self) -> int:
        return self.premier_ms - self.premier_ms % JOUR_MS

    def alertes(self, seuil_ms: int) -> tuple[str, ...]:
        """Anomalies au-delà du silence jugé normal pour ce flux (non bloquant)."""
        messages = []
        retard = self.premier_ms - self.debut_jour_ms
        if retard > seuil_ms:
            messages.append(f"aucun message pendant les {_minutes(retard)} premières minutes du jour")
        avance = self.debut_jour_ms + JOUR_MS - self.dernier_ms
        if avance > seuil_ms:
            messages.append(f"aucun message pendant les {_minutes(avance)} dernières minutes du jour")
        if self.plus_long_silence_ms > seuil_ms:
            depuis = datetime.fromtimestamp(self.silence_depuis_ms / 1000, tz=UTC)
            messages.append(
                f"silence de {_minutes(self.plus_long_silence_ms)} min à partir de {depuis:%H:%M} UTC"
            )
        return tuple(messages)


def mesurer_couverture(
    con: duckdb.DuckDBPyConnection, source: str, colonne_temps: str = "received_at"
) -> Couverture | None:
    """Premier et dernier message, plus long silence entre deux messages. None si vide."""
    ligne = con.execute(
        f"""
        WITH t AS (SELECT CAST({colonne_temps} AS BIGINT) AS t FROM {source}),
        suite AS (SELECT t, t - lag(t) OVER (ORDER BY t) AS ecart FROM t)
        SELECT min(t), max(t), coalesce(max(ecart), 0), arg_max(t - ecart, ecart)
        FROM suite
        """
    ).fetchall()[0]
    if ligne[0] is None:
        return None
    premier, dernier, silence, depuis = ligne
    return Couverture(premier, dernier, silence, depuis if depuis is not None else premier)


def _minutes(ms: int) -> int:
    return round(ms / 60_000)
