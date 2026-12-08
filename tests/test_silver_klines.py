"""Tests de la couche Silver des bougies (klines) : même moteur que les trades, autre définition."""

import json
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from exchanges.binance.normalize import NORMALIZERS
from layers.silver.moteur import construire, dossier_silver
from layers.silver.tables import KLINE
from storage.compaction import SCHEMA_RAW

JOUR = date(2026, 12, 6)
LENDEMAIN = date(2026, 12, 7)
AUJOURD_HUI = date(2026, 12, 8)
TOPIC = "binance.spot.kline.raw"
MINUTE = 60_000


def ms(jour: date, heure: str) -> int:
    return int(datetime.fromisoformat(f"{jour.isoformat()}T{heure}").replace(tzinfo=UTC).timestamp() * 1000)


def bougie(ouverture: int, *, close: str = "100.5", high: str = "101", low: str = "99", cloturee: bool = True,
           event_time: int | None = None, received_at: int | None = None, x: object = None) -> dict:
    fin = ouverture + MINUTE - 1
    evenement = event_time or (fin + 1 if cloturee else ouverture + 30_000)
    natif = {"e": "kline", "E": evenement, "s": "BTCUSDT", "k": {
        "t": ouverture, "T": fin, "s": "BTCUSDT", "i": "1m", "o": "100", "c": close, "h": high, "l": low,
        "v": "2.5", "n": 42, "x": cloturee if x is None else x, "q": "250", "V": "1.0", "Q": "100"}}
    return {"exchange": "binance", "market": "spot", "kind": "kline", "symbol": "BTCUSDT",
            "received_at": received_at or evenement + 80, "payload": json.dumps(natif)}


def deposer(data_dir: Path, jour: date, lignes: list[dict], rang: int = 1) -> None:
    dossier = data_dir / TOPIC / f"date={jour.isoformat()}"
    dossier.mkdir(parents=True, exist_ok=True)
    nom = f"compacte-{jour.isoformat()}.parquet" if rang == 1 else f"compacte-{jour.isoformat()}.{rang}.parquet"
    pq.write_table(pa.Table.from_pylist(lignes, schema=SCHEMA_RAW), dossier / nom, compression="zstd")


def construire_spot(tmp_path: Path):
    return construire(KLINE, tmp_path / "data", tmp_path / "silver", "spot", JOUR, AUJOURD_HUI, NORMALIZERS["kline"])


def lire(tmp_path: Path, prefixe: str = "silver") -> list[dict]:
    dossier = dossier_silver(tmp_path / "silver", "kline", "spot", JOUR)
    return pq.read_table(dossier / f"{prefixe}-{JOUR.isoformat()}.parquet").to_pylist()


@pytest.fixture
def data(tmp_path: Path) -> Path:
    """Une minute à 12:00 : deux versions provisoires puis la version clôturée."""
    d = tmp_path / "data"
    t = ms(JOUR, "12:00:00")
    deposer(d, JOUR, [bougie(t, cloturee=False, close="100.1", event_time=t + 2_000),
                      bougie(t, cloturee=False, close="100.3", event_time=t + 4_000),
                      bougie(t)])
    deposer(d, LENDEMAIN, [])
    return d


def test_seule_la_version_cloturee_est_gardee(tmp_path, data):
    r = construire_spot(tmp_path)
    (ligne,) = lire(tmp_path)
    assert ligne["is_closed"] is True and ligne["close"] == Decimal("100.5")
    assert ligne["interval"] == "1m" and ligne["nb_trades"] == 42
    assert (r.bilan.lus, r.bilan.provisoires, r.bilan.ecrits, r.bilan.incompletes) == (3, 2, 1, 0)
    assert r.bilan.equilibre


def test_version_cloturee_gagne_meme_si_une_provisoire_est_plus_recente(tmp_path, data):
    t = ms(JOUR, "12:00:00")
    deposer(data, JOUR, [bougie(t, cloturee=False, close="100.9", event_time=t + 2 * MINUTE)], rang=2)
    assert construire_spot(tmp_path).bilan.provisoires == 3
    assert lire(tmp_path)[0]["close"] == Decimal("100.5")


def test_minute_jamais_cloturee_ecrite_et_signalee(tmp_path, data):
    deposer(data, JOUR, [bougie(ms(JOUR, "13:00:00"), cloturee=False)], rang=2)
    r = construire_spot(tmp_path)
    assert [ligne["is_closed"] for ligne in lire(tmp_path)] == [True, False]
    assert (r.bilan.ecrits, r.bilan.incompletes) == (2, 1)


def test_minuit_bougie_de_23h59_cloturee_apres_minuit(tmp_path, data):
    derniere = ms(JOUR, "23:59:00")
    deposer(data, LENDEMAIN, [bougie(derniere), bougie(ms(LENDEMAIN, "00:00:00"))])
    r = construire_spot(tmp_path)
    assert [ligne["open_time"] for ligne in lire(tmp_path)] == [ms(JOUR, "12:00:00"), derniere]
    assert r.bilan.hors_fenetre == 1


def test_ohlc_incoherent_mis_de_cote_avec_son_texte(tmp_path, data):
    t = ms(JOUR, "14:00:00")
    deposer(data, JOUR, [bougie(t, high="100.2"), bougie(t + MINUTE, low="abc")], rang=2)
    r = construire_spot(tmp_path)
    rejets = lire(tmp_path, "rejets")
    assert r.bilan.invalides == 2 and r.bilan.equilibre
    assert sorted(ligne["high"] for ligne in rejets) == ["100.2", "101"]
    assert "abc" in [ligne["low"] for ligne in rejets]


def test_deux_versions_cloturees_differentes_comptees_en_divergence(tmp_path, data):
    t = ms(JOUR, "12:00:00")
    deposer(data, JOUR, [bougie(t, close="100.6", event_time=t + MINUTE + 5)], rang=2)
    r = construire_spot(tmp_path)
    assert lire(tmp_path)[0]["close"] == Decimal("100.6")
    assert (r.bilan.doublons, r.bilan.divergences) == (1, 1)


def test_type_inattendu_compte_comme_illisible(tmp_path, data):
    deposer(data, JOUR, [bougie(ms(JOUR, "15:00:00"), x="true")], rang=2)  # texte au lieu d'un booléen
    r = construire_spot(tmp_path)
    assert r.bilan.illisibles == 1 and r.bilan.equilibre
