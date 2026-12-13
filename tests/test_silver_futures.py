"""Tests Silver des flux futures sans identifiant : mark price, liquidations, open interest.

Ces types n'ont pas d'identifiant fourni par Binance : on vérifie surtout que la clé
choisie dédoublonne sans fusionner deux mesures différentes.
"""

import json
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from exchanges.binance.normalize import NORMALIZERS, NORMALIZERS_SILVER
from layers.silver.moteur import construire, dossier_silver
from layers.silver.run_silver import partitions
from layers.silver.tables import LIQUIDATION, MARKPRICE, OPEN_INTEREST, TABLES, DefinitionTable
from storage.compaction import SCHEMA_RAW

JOUR = date(2026, 12, 6)
LENDEMAIN = date(2026, 12, 7)
AUJOURD_HUI = date(2026, 12, 8)
MIDI = int(datetime(2026, 12, 6, 12, tzinfo=UTC).timestamp() * 1000)


def enveloppe(kind: str, payload: dict, received_at: int) -> dict:
    return {"exchange": "binance", "market": "futures", "kind": kind, "symbol": "BTCUSDT",
            "received_at": received_at, "payload": json.dumps(payload)}


def mark(t: int, prix: str = "97000.1", taux: str = "0.0001") -> dict:
    natif = {"e": "markPriceUpdate", "E": t, "s": "BTCUSDT", "p": prix, "i": "96990.5", "P": "96995.0",
             "r": taux, "T": t + 3_600_000}
    return enveloppe("markprice", natif, t + 40)


def liquidation(t: int, cote: str = "SELL", quantite: str = "0.5", rempli: str = "0.5",
                statut: str = "FILLED", evenement: int | None = None) -> dict:
    natif = {"e": "forceOrder", "E": evenement or t + 5, "o": {
        "s": "BTCUSDT", "S": cote, "o": "LIMIT", "f": "IOC", "q": quantite, "p": "96000", "ap": "96010",
        "X": statut, "l": rempli, "z": rempli, "T": t}}
    return enveloppe("liquidation", natif, t + 60)


def open_interest(t: int, valeur: str = "81234.567", recu: int | None = None) -> dict:
    return enveloppe("open-interest", {"openInterest": valeur, "symbol": "BTCUSDT", "time": t}, recu or t + 200)


def preparer(tmp_path: Path, kind: str, lignes: list[dict]) -> None:
    for jour, contenu in ((JOUR, lignes), (LENDEMAIN, [])):
        dossier = tmp_path / "data" / f"binance.futures.{kind}.raw" / f"date={jour.isoformat()}"
        dossier.mkdir(parents=True)
        pq.write_table(pa.Table.from_pylist(contenu, schema=SCHEMA_RAW), dossier / f"compacte-{jour}.parquet")


def construire_table(tmp_path: Path, table: DefinitionTable, lignes: list[dict]):
    preparer(tmp_path, table.kind, lignes)
    r = construire(table, tmp_path / "data", tmp_path / "silver", "futures", JOUR, AUJOURD_HUI,
                   NORMALIZERS[table.kind])
    fichier = dossier_silver(tmp_path / "silver", table.kind, "futures", JOUR) / f"silver-{JOUR}.parquet"
    assert r.bilan.equilibre
    return r.bilan, pq.read_table(fichier).to_pylist()


def test_mark_price_une_ligne_par_seconde_et_taux_aberrant_rejete(tmp_path):
    lignes = [mark(MIDI), mark(MIDI), mark(MIDI + 1_000), mark(MIDI + 2_000, taux="1.5"), mark(MIDI + 3_000, prix="0")]
    bilan, ecrites = construire_table(tmp_path, MARKPRICE, lignes)
    assert [ligne["event_time"] for ligne in ecrites] == [MIDI, MIDI + 1_000]
    assert ecrites[0]["funding_rate"] == Decimal("0.0001")
    assert (bilan.doublons, bilan.invalides, bilan.divergences) == (1, 2, 0)


def test_liquidations_distinctes_a_la_meme_milliseconde_gardees(tmp_path):
    # Deux ordres différents au même instant : la clé ne doit pas les fusionner
    lignes = [liquidation(MIDI), liquidation(MIDI, cote="BUY"), liquidation(MIDI, quantite="0.7", rempli="0.7")]
    bilan, ecrites = construire_table(tmp_path, LIQUIDATION, lignes)
    assert len(ecrites) == 3 and bilan.doublons == 0
    assert {ligne["order_side"] for ligne in ecrites} == {"buy", "sell"}


def test_liquidation_revue_avec_un_autre_statut_garde_la_plus_recente(tmp_path):
    lignes = [liquidation(MIDI, rempli="0.2", statut="PARTIALLY_FILLED", evenement=MIDI + 5),
              liquidation(MIDI, rempli="0.5", statut="FILLED", evenement=MIDI + 900)]
    bilan, ecrites = construire_table(tmp_path, LIQUIDATION, lignes)
    assert [ligne["status"] for ligne in ecrites] == ["FILLED"]
    assert (bilan.doublons, bilan.divergences) == (1, 1)


def test_liquidation_remplie_au_dela_de_sa_quantite_rejetee(tmp_path):
    bilan, ecrites = construire_table(tmp_path, LIQUIDATION, [liquidation(MIDI, quantite="0.5", rempli="0.6")])
    assert ecrites == [] and bilan.invalides == 1


def test_open_interest_meme_mesure_lue_deux_fois(tmp_path):
    lignes = [open_interest(MIDI, recu=MIDI + 300), open_interest(MIDI, recu=MIDI + 10_300),
              open_interest(MIDI + 10_000, valeur="81240.000"), open_interest(MIDI + 20_000, valeur="-1")]
    bilan, ecrites = construire_table(tmp_path, OPEN_INTEREST, lignes)
    assert [ligne["open_interest"] for ligne in ecrites] == [Decimal("81234.567"), Decimal("81240.000")]
    assert ecrites[0]["received_at"] == MIDI + 300  # la première réception fait foi
    assert (bilan.doublons, bilan.invalides) == (1, 1)


def test_tous_les_topics_raw_du_depot_ont_une_table_sauf_le_carnet():
    from common.kafka_config import load_topics

    couverts = {p.nom for p in partitions(load_topics(), TABLES, NORMALIZERS_SILVER)}
    assert couverts == {"spot.kline", "spot.trade", "futures.trade", "futures.markprice",
                        "futures.liquidation", "futures.open-interest"}
