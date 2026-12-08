"""Calendrier Gold : pour chaque minute UTC, qui est au travail sur les marchés traditionnels.

Le BTC s'échange sans interruption, mais l'activité suit les horaires des places financières.
Ces colonnes sont des interprétations de l'heure, pas des faits de marché : elles vivent dans
Gold, et changer une plage ne demande que de recalculer ce calendrier, jamais Silver.

Règles :
- les plages sont définies en heure LOCALE, puis converties : l'heure d'été est gérée par les
  règles officielles des fuseaux, jamais par des heures UTC écrites en dur ;
- les règles viennent du paquet `tzdata`, de version fixée : le même calendrier sur le PC et
  sur le serveur, quel que soit le système ;
- une plage est ouverte si ouverture <= heure locale < fermeture, un jour ouvré LOCAL :
  vendredi 23:00 à New York est déjà samedi en UTC ;
- jours fériés non gérés : la bourse de New York est vue ouverte le jour de Noël.
"""

from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from functools import cache
from importlib.resources import files
from zoneinfo import ZoneInfo

import pyarrow as pa
import tzdata

MINUTE_MS = 60_000


@dataclass(frozen=True)
class Plage:
    colonne: str
    fuseau: str  # nom IANA, ex. "America/New_York"
    ouverture: time  # heure locale, incluse
    fermeture: time  # heure locale, exclue


# Sessions au sens du marché des changes : une convention, pas une règle officielle.
PLAGES: tuple[Plage, ...] = (
    Plage("session_asie", "Asia/Tokyo", time(9), time(18)),
    Plage("session_europe", "Europe/London", time(8), time(17)),
    Plage("session_usa", "America/New_York", time(8), time(17)),
    Plage("bourse_usa_ouverte", "America/New_York", time(9, 30), time(16)),  # NYSE, séance régulière
)

VERSION_TZDATA = tzdata.IANA_VERSION


@cache
def zone(nom: str) -> ZoneInfo:
    """Fuseau lu dans le paquet `tzdata`, jamais dans le système (dont la version varie)."""
    chemin = files("tzdata.zoneinfo").joinpath(*nom.split("/"))
    with chemin.open("rb") as fichier:
        return ZoneInfo.from_file(fichier, key=nom)


def _ouverte(plage: Plage, instant: datetime) -> bool:
    local = instant.astimezone(zone(plage.fuseau))
    return local.weekday() < 5 and plage.ouverture <= local.time() < plage.fermeture


def schema(plages: tuple[Plage, ...] = PLAGES) -> pa.Schema:
    return pa.schema(
        [("minute", pa.int64()), ("weekend", pa.bool_())] + [(p.colonne, pa.bool_()) for p in plages]
    )


def calendrier_jour(jour: date, plages: tuple[Plage, ...] = PLAGES) -> pa.Table:
    """1 440 lignes : une par minute UTC du jour. `minute` = début de la minute, en ms (comme `open_time`)."""
    debut = datetime(jour.year, jour.month, jour.day, tzinfo=UTC)
    instants = [debut + timedelta(minutes=i) for i in range(24 * 60)]
    colonnes = {
        "minute": [int(t.timestamp()) * 1000 for t in instants],
        "weekend": [t.weekday() >= 5 for t in instants],
    }
    for plage in plages:
        colonnes[plage.colonne] = [_ouverte(plage, t) for t in instants]
    return pa.Table.from_pydict(colonnes, schema=schema(plages))
