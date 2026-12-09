"""Tests du calendrier Gold : le piège principal est l'heure d'été.

En 2027, les États-Unis passent à l'heure d'été le 14 mars, le Royaume-Uni le 28 mars :
pendant deux semaines, l'écart New York - Londres est de 4 h au lieu de 5 h.
"""

from datetime import UTC, date, datetime

import pytest

from layers.gold.calendrier import PLAGES, VERSION_TZDATA, Plage, calendrier_jour, schema


def premiere_minute_ouverte(jour: date, colonne: str) -> str:
    """Heure UTC de la première minute ouverte, au format HH:MM."""
    table = calendrier_jour(jour).to_pydict()
    for minute, ouverte in zip(table["minute"], table[colonne], strict=True):
        if ouverte:
            return datetime.fromtimestamp(minute / 1000, UTC).strftime("%H:%M")
    return "fermée"


def test_forme_une_ligne_par_minute_alignee_sur_les_bougies():
    table = calendrier_jour(date(2027, 3, 15))
    assert table.num_rows == 1440
    assert table.schema == schema()
    minutes = table.column("minute").to_pylist()
    assert minutes[0] == int(datetime(2027, 3, 15, tzinfo=UTC).timestamp() * 1000)
    assert all(b - a == 60_000 for a, b in zip(minutes, minutes[1:], strict=False))


@pytest.mark.parametrize(
    ("jour", "attendu"),
    [
        (date(2027, 3, 8), "14:30"),  # heure d'hiver à New York : UTC-5
        (date(2027, 3, 15), "13:30"),  # heure d'été depuis le 14 mars : UTC-4
        (date(2027, 11, 8), "14:30"),  # retour à l'heure d'hiver le 7 novembre
    ],
)
def test_ouverture_de_new_york_suit_l_heure_d_ete(jour, attendu):
    assert premiere_minute_ouverte(jour, "bourse_usa_ouverte") == attendu


@pytest.mark.parametrize(
    ("jour", "attendu"),
    [
        (date(2027, 3, 15), "08:00"),  # Londres encore à l'heure d'hiver : UTC+0
        (date(2027, 3, 29), "07:00"),  # heure d'été depuis le 28 mars : UTC+1
    ],
)
def test_ouverture_de_londres_suit_sa_propre_date(jour, attendu):
    assert premiere_minute_ouverte(jour, "session_europe") == attendu


def test_tokyo_ne_change_jamais_d_heure():
    for jour in (date(2027, 1, 11), date(2027, 7, 12)):
        assert premiere_minute_ouverte(jour, "session_asie") == "00:00"  # 09:00 à Tokyo, UTC+9


def test_vendredi_soir_a_new_york_n_ouvre_rien_le_samedi_utc():
    # Samedi 13 mars 2027 en UTC : vendredi soir à New York jusqu'à 05:00 UTC, mais rien n'y est ouvert
    table = calendrier_jour(date(2027, 3, 13)).to_pydict()
    assert all(table["weekend"])
    assert not any(table["session_usa"]) and not any(table["bourse_usa_ouverte"])


def test_lundi_matin_a_tokyo_est_encore_dimanche_en_utc():
    # Dimanche 14 mars 2027 UTC, 23:00 = lundi 08:00 à Tokyo : fermé. Lundi 00:00 UTC = 09:00 : ouvert.
    dimanche = calendrier_jour(date(2027, 3, 14)).to_pydict()
    assert not any(dimanche["session_asie"])
    assert premiere_minute_ouverte(date(2027, 3, 15), "session_asie") == "00:00"


def test_fermeture_exclue_et_chevauchement_londres_new_york():
    table = calendrier_jour(date(2027, 1, 11)).to_pydict()  # hiver : Londres 08-17 UTC, New York 13-22 UTC
    minute = {datetime.fromtimestamp(m / 1000, UTC).strftime("%H:%M"): i for i, m in enumerate(table["minute"])}
    assert table["session_europe"][minute["16:59"]] and not table["session_europe"][minute["17:00"]]
    assert table["session_europe"][minute["14:00"]] and table["session_usa"][minute["14:00"]]


def test_une_nouvelle_plage_est_une_ligne_de_configuration():
    chine = Plage("session_chine", "Asia/Shanghai", PLAGES[0].ouverture, PLAGES[0].fermeture)
    table = calendrier_jour(date(2027, 1, 11), (*PLAGES, chine))
    ouverte = table.column("session_chine").to_pylist()
    assert ouverte.index(True) == 60  # 09:00 à Shanghai = 01:00 UTC


def test_version_des_regles_connue():
    assert VERSION_TZDATA  # à noter dans les manifestes Gold
