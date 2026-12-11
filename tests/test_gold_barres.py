"""Tests de Gold barres_1m : alignement des sources, couverture exacte, bords du jour, filiation."""

import json
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from layers.gold.barres import Statut, construire_barres, dossier_gold
from layers.silver.pret import PasPret
from layers.silver.tables import TABLES

JOUR = date(2026, 12, 6)
VEILLE, LENDEMAIN = JOUR - timedelta(days=1), JOUR + timedelta(days=1)
AUJOURD_HUI = date(2026, 12, 8)
_TYPES = {str: pa.string(), int: pa.int64(), bool: pa.bool_()}


def ms(jour: date, heure: str) -> int:
    return int(datetime.fromisoformat(f"{jour.isoformat()}T{heure}").replace(tzinfo=UTC).timestamp() * 1000)


def schema(kind: str) -> pa.Schema:
    """Le schéma d'une table Silver, tiré de sa définition : les tests suivent le vrai contrat."""
    definition = TABLES[kind]
    champs = []
    for colonne, type_python in definition.contrat.items():
        sql = definition.types.get(colonne)
        if sql == "BIGINT":
            champs.append((colonne, pa.int64()))
        elif sql:
            champs.append((colonne, pa.decimal128(38, 18)))
        else:
            champs.append((colonne, _TYPES[type_python]))
    return pa.schema(champs + [("received_at", pa.int64())])


def publier_silver(silver: Path, table: str, jour: date, lignes: list[dict], empreinte: str = "e1") -> None:
    kind = table.split(".")[1]
    dossier = silver / table / f"date={jour.isoformat()}"
    dossier.mkdir(parents=True, exist_ok=True)
    s = schema(kind)
    completes = [{c: ligne.get(c) for c in s.names} for ligne in lignes]
    for ligne in completes:
        for champ in s:
            if pa.types.is_decimal(champ.type) and ligne[champ.name] is not None:
                ligne[champ.name] = Decimal(ligne[champ.name])
    pq.write_table(pa.Table.from_pylist(completes, schema=s), dossier / f"silver-{jour.isoformat()}.parquet")
    (dossier / "_manifeste.json").write_text(json.dumps({"version": 1, "empreinte": empreinte}))


def trade(i: int, t: int, prix: str = "97000.1", qte: str = "1", cote: str = "buy", marche: str = "futures",
          recu: int | None = None) -> dict:
    return {"exchange": "binance", "market": marche, "symbol": "BTCUSDT", "trade_id": i, "price": prix,
            "quantity": qte, "aggressor_side": cote, "trade_time": t, "event_time": t + 1,
            "received_at": recu or t + 50}


def mark(t: int, prix: str = "97010", index: str = "97000", recu: int | None = None) -> dict:
    return {"exchange": "binance", "market": "futures", "symbol": "BTCUSDT", "mark_price": prix,
            "index_price": index, "estimated_settle_price": "97005", "funding_rate": "0.0001",
            "next_funding_time": ms(JOUR, "16:00:00"), "event_time": t, "received_at": recu or t + 40}


def liquidation(t: int, cote: str = "sell") -> dict:
    return {"exchange": "binance", "market": "futures", "symbol": "BTCUSDT", "order_side": cote, "price": "96000",
            "average_price": "96010", "quantity": "0.5", "filled_quantity": "0.5", "status": "FILLED",
            "trade_time": t, "event_time": t + 5, "received_at": t + 60}


def bougie(debut: int, volume: str) -> dict:
    return {"exchange": "binance", "market": "spot", "symbol": "BTCUSDT", "interval": "1m", "open_time": debut,
            "close_time": debut + 59_999, "open": "97000", "high": "97001", "low": "96999", "close": "97000",
            "volume": volume, "quote_volume": "1", "taker_buy_volume": "0", "taker_buy_quote_volume": "0",
            "nb_trades": 1, "is_closed": True, "event_time": debut + 60_000, "received_at": debut + 60_100}


MIDI = ms(JOUR, "12:00:00")


@pytest.fixture
def silver(tmp_path: Path) -> Path:
    s = tmp_path / "silver"
    publier_silver(s, "futures.trade", VEILLE, [trade(99, ms(VEILLE, "23:59:59.900"))])
    publier_silver(s, "futures.trade", JOUR, [
        trade(100, ms(JOUR, "00:00:01")),
        trade(101, MIDI + 100, "97000.1", "1", "buy"),
        trade(102, MIDI + 200, "97000.3", "0.5", "sell"),
        trade(103, MIDI + 300, "96999.9", "0.25", "buy", recu=MIDI + 900),
        trade(104, ms(JOUR, "12:02:10")),
        trade(110, ms(JOUR, "12:05:10")),  # 105 à 109 manquent
        trade(111, ms(JOUR, "23:59:59")),
    ])
    publier_silver(s, "futures.trade", LENDEMAIN, [trade(112, ms(LENDEMAIN, "00:00:00.500"))])
    publier_silver(s, "spot.trade", VEILLE, [trade(9, ms(VEILLE, "23:59:59"), marche="spot")])
    publier_silver(s, "spot.trade", JOUR, [
        trade(10, MIDI + 10, "97000", "0.1", marche="spot"),
        trade(11, MIDI + 20, "97000", "0.2", marche="spot"),
        trade(12, MIDI + 60_010, "97000", "0.3", marche="spot"),
    ])
    publier_silver(s, "spot.trade", LENDEMAIN, [trade(13, ms(LENDEMAIN, "00:00:01"), marche="spot")])
    publier_silver(s, "spot.kline", JOUR, [bougie(MIDI, "0.3"), bougie(MIDI + 60_000, "0.31")])
    publier_silver(s, "futures.markprice", JOUR, [mark(MIDI + 1_000, "97010"), mark(MIDI + 2_000, "97012")])
    publier_silver(s, "futures.open-interest", JOUR, [
        {"exchange": "binance", "market": "futures", "symbol": "BTCUSDT", "open_interest": oi,
         "event_time": MIDI + d, "received_at": MIDI + d + 200} for oi, d in (("81000", 0), ("81010.5", 10_000))
    ])
    publier_silver(s, "futures.liquidation", JOUR, [
        liquidation(MIDI + 5_100), liquidation(MIDI + 5_400), liquidation(MIDI + 9_000), liquidation(MIDI + 9_500, "buy"),
    ])
    return s


def construire(tmp_path: Path, silver: Path):
    return construire_barres(silver, tmp_path / "gold", JOUR)


def barres(tmp_path: Path) -> dict[int, dict]:
    table = pq.read_table(dossier_gold(tmp_path / "gold", JOUR) / f"barres-{JOUR.isoformat()}.parquet")
    return {ligne["minute"]: ligne for ligne in table.to_pylist()}


def minute(heure: str) -> int:
    return ms(JOUR, heure)


def test_grille_complete_avec_calendrier(tmp_path, silver):
    r = construire(tmp_path, silver)
    b = barres(tmp_path)
    assert r.statut is Statut.CONSTRUIT and r.bilan.lignes == 1440 == len(b)
    assert all(ligne["weekend"] for ligne in b.values())  # le 6 décembre 2026 est un samedi
    assert "session_usa" in b[MIDI] and "bourse_usa_ouverte" in b[MIDI]


def test_ohlc_volumes_delta_et_vwap_exacts(tmp_path, silver):
    construire(tmp_path, silver)
    b = barres(tmp_path)[MIDI]
    assert (b["fut_open"], b["fut_high"], b["fut_low"], b["fut_close"]) == (97000.1, 97000.3, 96999.9, 96999.9)
    assert (b["fut_volume"], b["fut_volume_achat"], b["fut_volume_vente"], b["fut_delta"]) == (1.75, 1.25, 0.5, 0.75)
    vwap = (Decimal("97000.1") * 1 + Decimal("97000.3") * Decimal("0.5") + Decimal("96999.9") * Decimal("0.25")) / Decimal("1.75")
    assert b["fut_vwap"] == pytest.approx(float(vwap), abs=1e-9)
    assert b["fut_notionnel"] == 169750.225  # Σ prix × quantité, exact avant la conversion
    assert b["fut_nb_trades"] == 3 and b["fut_complet"] is True


def test_minute_calme_prouvee_vaut_zero(tmp_path, silver):
    construire(tmp_path, silver)
    b = barres(tmp_path)[minute("12:01:00")]
    assert b["fut_complet"] is True
    assert (b["fut_nb_trades"], b["fut_volume"], b["fut_notionnel"]) == (0, 0.0, 0.0)
    assert b["fut_open"] is None  # pas de trade, pas de prix : on n'invente pas


def test_trou_d_identifiants_rend_les_minutes_inconnues(tmp_path, silver):
    r = construire(tmp_path, silver)
    b = barres(tmp_path)
    assert [b[minute(f"12:0{i}:00")]["fut_complet"] for i in range(2, 6)] == [False] * 4
    assert b[minute("12:05:00")]["fut_trades_manquants"] == 5
    assert type(b[minute("12:05:00")]["fut_trades_manquants"]) is int  # entier, pas un DOUBLE
    assert b[minute("12:03:00")]["fut_volume"] is None  # sans trade et dans le trou : inconnu, pas zéro
    assert b[minute("12:03:00")]["fut_notionnel"] is None
    assert b[minute("12:02:00")]["fut_volume"] == 1.0  # observé, mais minute signalée incomplète
    assert b[minute("12:06:00")]["fut_complet"] is True
    assert r.bilan.trades_manquants_fut == 5


def test_bords_inconnus_sans_veille_ni_lendemain(tmp_path, silver):
    for jour in (VEILLE, LENDEMAIN):
        for f in (silver / "futures.trade" / f"date={jour.isoformat()}").iterdir():
            f.unlink()
    construire(tmp_path, silver)
    b = barres(tmp_path)
    assert b[minute("00:00:00")]["fut_complet"] is False  # on ne sait pas ce qui précède le premier trade
    assert b[minute("23:59:00")]["fut_complet"] is False  # ni ce qui suit le dernier
    assert b[minute("08:00:00")]["fut_complet"] is True
    assert b[minute("23:59:00")]["fut_volume"] == 1.0


def test_bougie_binance_controle_le_volume_spot(tmp_path, silver):
    r = construire(tmp_path, silver)
    b = barres(tmp_path)
    assert b[MIDI]["spot_kline_concorde"] is True  # 0,1 + 0,2 = 0,3 exactement, sans flottant
    assert b[MIDI + 60_000]["spot_kline_concorde"] is False  # 0,3 contre 0,31
    assert b[minute("08:00:00")]["spot_kline_concorde"] is None  # pas de bougie : pas de comparaison
    assert (r.bilan.minutes_kline_comparables, r.bilan.minutes_kline_concordantes) == (2, 1)


def test_mark_price_open_interest_et_funding(tmp_path, silver):
    construire(tmp_path, silver)
    b = barres(tmp_path)[MIDI]
    assert (b["mark_price"], b["index_price"], b["base"]) == (97012.0, 97000.0, 12.0)  # la dernière mesure
    assert b["mark_nb_mesures"] == 2
    assert b["minutes_avant_funding"] == 239  # de 12:01 (fin de minute) à 16:00
    assert (b["open_interest"], b["oi_nb_mesures"]) == (81010.5, 2)


def test_liquidations_en_secondes_et_connexion_vivante(tmp_path, silver):
    r = construire(tmp_path, silver)
    b = barres(tmp_path)
    assert (b[MIDI]["liq_secondes_vente"], b[MIDI]["liq_secondes_achat"]) == (2, 1)  # 3 ventes sur 2 secondes
    assert b[MIDI]["liq_quantite_vue_vente"] == 1.5
    assert b[minute("08:00:00")]["liq_secondes_vente"] is None  # pas de mark price : connexion non prouvée
    assert r.bilan.minutes_sans_mark == 1439


def test_disponible_a_est_la_derniere_reception(tmp_path, silver):
    construire(tmp_path, silver)
    b = barres(tmp_path)
    assert b[MIDI]["disponible_a"] == MIDI + 10_200  # l'open interest de 12:00:10, reçu en dernier
    assert b[minute("08:00:00")]["disponible_a"] is None


def test_gros_montants_sans_depassement(tmp_path, silver):
    publier_silver(silver, "futures.trade", JOUR, [trade(100, ms(JOUR, "00:00:01"), "97000.12", "950.5"),
                                                   trade(101, ms(JOUR, "23:59:59"), "123456.78", "12345.678")])
    publier_silver(silver, "futures.trade", LENDEMAIN, [trade(102, ms(LENDEMAIN, "00:00:01"))])
    construire(tmp_path, silver)
    b = barres(tmp_path)
    assert b[minute("00:00:00")]["fut_vwap"] == pytest.approx(97000.12)
    assert b[minute("23:59:00")]["fut_volume"] == pytest.approx(12345.678)


def test_pas_pret_si_une_partition_silver_manque(tmp_path, silver):
    (silver / "futures.markprice" / f"date={JOUR.isoformat()}" / "_manifeste.json").unlink()
    with pytest.raises(PasPret):
        construire(tmp_path, silver)


def test_idempotent_puis_reconstruit_quand_silver_change(tmp_path, silver):
    assert construire(tmp_path, silver).statut is Statut.CONSTRUIT
    assert construire(tmp_path, silver).statut is Statut.A_JOUR
    publier_silver(silver, "futures.markprice", JOUR, [mark(MIDI + 1_000)], empreinte="e2")  # Silver reconstruit
    assert construire(tmp_path, silver).statut is Statut.CONSTRUIT


def test_reconstruit_quand_le_lendemain_arrive(tmp_path, silver):
    for f in (silver / "futures.trade" / f"date={LENDEMAIN.isoformat()}").iterdir():
        f.unlink()
    construire(tmp_path, silver)
    assert barres(tmp_path)[minute("23:59:00")]["fut_complet"] is False
    publier_silver(silver, "futures.trade", LENDEMAIN, [trade(112, ms(LENDEMAIN, "00:00:00.500"))])
    assert construire(tmp_path, silver).statut is Statut.CONSTRUIT
    assert barres(tmp_path)[minute("23:59:00")]["fut_complet"] is True


def test_codes_de_sortie_gold_et_combinaison(tmp_path, silver, monkeypatch):
    from layers.gold import run_gold
    from layers.run_couches import combiner

    gold = tmp_path / "gold"
    assert run_gold.executer(silver, gold, JOUR, 1) == run_gold.OK  # la veille, incomplète, est ignorée
    assert run_gold.executer(silver, gold, LENDEMAIN, 0) == run_gold.PAS_PRET

    def panne(*args, **kwargs):
        raise OSError("disque plein")

    monkeypatch.setattr("layers.gold.run_gold.construire_barres", panne)
    assert run_gold.executer(silver, gold, JOUR, 0) == run_gold.ERREUR
    assert (combiner(0, 0), combiner(0, 75), combiner(75, 1), combiner(0, 2)) == (0, 75, 1, 1)


def test_complement_rest_ferme_le_trou_sans_avancer_disponible_a(tmp_path, silver):
    """Silver trade v2 : les trades 105 à 109, récupérés par l'API REST deux jours plus tard, comblent le trou."""
    dossier = silver / "futures.trade" / f"date={JOUR.isoformat()}"
    existants = pq.read_table(dossier / f"silver-{JOUR.isoformat()}.parquet").to_pylist()
    recuperes = [trade(i, ms(JOUR, "12:04:00") + i, recu=ms(JOUR, "12:00:00") + 2 * 86_400_000) for i in range(105, 110)]
    lignes = [ligne | {"source": "direct"} for ligne in existants]
    lignes += [{**r, "event_time": None, "price": Decimal(r["price"]), "quantity": Decimal(r["quantity"]),
                "source": "rest"} for r in recuperes]
    s = schema("trade").append(pa.field("source", pa.string()))
    pq.write_table(pa.Table.from_pylist(lignes, schema=s), dossier / f"silver-{JOUR.isoformat()}.parquet")
    (dossier / "_manifeste.json").write_text(json.dumps({"version": 2, "empreinte": "avec-complement"}))

    r = construire(tmp_path, silver)
    b = barres(tmp_path)
    quatre = b[ms(JOUR, "12:04:00")]
    assert r.bilan.trades_manquants_fut == 0 and r.bilan.trades_completes_fut == 5
    assert quatre["fut_complet"] and quatre["fut_trades_completes"] == 5 and quatre["fut_nb_trades"] == 5
    assert quatre["disponible_a"] is None  # rien reçu en direct dans cette minute : le REST ne compte pas
    assert b[ms(JOUR, "12:05:00")]["fut_complet"] and b[ms(JOUR, "12:05:00")]["fut_trades_completes"] == 0
