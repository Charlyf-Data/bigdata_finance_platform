"""Tests de l'import de l'historique : archive mensuelle -> Silver, sans passer par le Bronze.

Le point délicat : deux chemins pour les mêmes données. Le complément des trous passe par le Bronze et
le normaliseur Python ; l'import mensuel passe par SQL. Les deux doivent donner les mêmes lignes Silver.
"""

import hashlib
import io
import json
import zipfile
from datetime import UTC, date, datetime

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from exchanges.binance.archives import (
    ArchiveInvalide,
    cle_archive,
    extraire_csv,
    requete_aggtrades,
    url_mois,
)
from exchanges.binance.normalize import NORMALIZERS_SILVER
from ingestion import run_historique
from layers.publication import lire_manifeste
from layers.silver.moteur import construire, dossier_silver
from layers.silver.tables import TRADE
from storage.compaction import SCHEMA_RAW
from test_gold_barres import silver  # noqa: F401 - fixture

ENTETE = "agg_trade_id,price,quantity,first_trade_id,last_trade_id,transact_time,is_buyer_maker"
MOIS = "2026-10"


def ms(jour: date, heure: str = "00:00:00") -> int:
    h, m, s = (int(x) for x in heure.split(":"))
    return int(datetime(jour.year, jour.month, jour.day, h, m, s, tzinfo=UTC).timestamp() * 1000)


# Des lignes variées : prix sans zéro final, quantité longue, « True » en majuscule, bords de minuit
LIGNES = [
    f"100,77159.2,0.006,1000,1001,{ms(date(2026, 10, 30), '23:59:59') + 999},true",
    f"101,77159.20,0.003,1002,1002,{ms(date(2026, 10, 31))},false",
    f"102,64167.3,0.177000001,1003,1010,{ms(date(2026, 10, 31), '12:00:00')},True",
    f"103,59195.9,1,1011,1011,{ms(date(2026, 10, 31), '23:59:59') + 999},FALSE",
]


def ecrire_zip(dossier, nom: str, lignes: list[str], entete: bool = True) -> bytes:
    contenu = io.BytesIO()
    with zipfile.ZipFile(contenu, "w") as z:
        z.writestr(nom.replace(".zip", ".csv"), "\n".join(([ENTETE] if entete else []) + lignes) + "\n")
    octets = contenu.getvalue()
    (dossier / nom).write_bytes(octets)
    (dossier / (nom + ".CHECKSUM")).write_text(f"{hashlib.sha256(octets).hexdigest()}  {nom}\n")
    return octets


def lignes_sql(tmp_path, lignes, entete=True, marche="futures"):
    nom = "BTCUSDT-aggTrades-test.zip"
    ecrire_zip(tmp_path, nom, lignes, entete)
    csv = tmp_path / "test.csv"
    a_entete, nb = extraire_csv(tmp_path / nom, csv)
    assert a_entete is entete
    return duckdb.sql(requete_aggtrades(csv, a_entete, nb, marche, "BTCUSDT")).to_arrow_table().to_pylist()


# ---------------------------------------------------------------- équivalence SQL / Python


@pytest.mark.parametrize("entete", [True, False])
def test_sql_identique_au_normaliseur_python_ligne_pour_ligne(tmp_path, entete):
    attendu = [NORMALIZERS_SILVER["trade-archive"](json.loads(json.dumps(x)), "futures", "BTCUSDT") for x in LIGNES]
    assert lignes_sql(tmp_path, LIGNES, entete) == attendu


def test_sql_identique_pour_le_spot_en_microsecondes(tmp_path):
    spot = [f"7,97000.10,0.5,70,72,{ms(date(2026, 10, 31)) * 1000 + 123},false,true"]
    attendu = [NORMALIZERS_SILVER["trade-archive"](json.loads(json.dumps(x)), "spot", "BTCUSDT") for x in spot]
    obtenu = lignes_sql(tmp_path, spot, entete=False, marche="spot")
    assert obtenu == attendu and obtenu[0]["trade_time"] == ms(date(2026, 10, 31))


def test_ligne_illisible_fait_echouer_la_conversion(tmp_path):
    with pytest.raises(duckdb.ConversionException):
        lignes_sql(tmp_path, LIGNES[:1] + ["104,1,1,x,1,1,false"])


def test_nombre_de_colonnes_inattendu_refuse(tmp_path):
    ecrire_zip(tmp_path, "a.zip", ["1,2,3"], entete=False)
    _entete, nb = extraire_csv(tmp_path / "a.zip", tmp_path / "a.csv")
    with pytest.raises(ArchiveInvalide):
        requete_aggtrades(tmp_path / "a.csv", False, nb, "futures", "BTCUSDT")


# ---------------------------------------------------------------- import d'un mois


def preparer_mois(tmp_path, lignes=LIGNES):
    transit = tmp_path / "transit"
    transit.mkdir(exist_ok=True)
    nom = url_mois("futures", "BTCUSDT", MOIS).rsplit("/", 1)[1]
    ecrire_zip(transit, nom, lignes)
    return transit


def lancer(tmp_path):
    return run_historique.main(["silver", "--mois", MOIS, "--transit", str(tmp_path / "transit"),
                                "--silver-dir", str(tmp_path / "silver")])


def silver_du(tmp_path, jour):
    return pq.read_table(dossier_silver(tmp_path / "silver", "trade", "futures", jour)
                         / f"silver-{jour}.parquet").to_pylist()


def test_import_publie_une_partition_par_jour(tmp_path):
    preparer_mois(tmp_path)
    assert lancer(tmp_path) == run_historique.OK
    assert [x["trade_id"] for x in silver_du(tmp_path, date(2026, 10, 30))] == [100]
    lignes = silver_du(tmp_path, date(2026, 10, 31))
    assert [x["trade_id"] for x in lignes] == [101, 102, 103]
    assert {(x["source"], x["received_at"], x["event_time"]) for x in lignes} == {("archive", None, None)}
    assert [(x["premier_trade"], x["dernier_trade"]) for x in lignes] == [(1002, 1002), (1003, 1010), (1011, 1011)]
    m = lire_manifeste(dossier_silver(tmp_path / "silver", "trade", "futures", date(2026, 10, 31)))
    zip_ = tmp_path / "transit" / f"BTCUSDT-aggTrades-{MOIS}.zip"
    assert m["origine"] == "archive" and m["version"] == TRADE.version
    assert m["entrees"] == [{"nom": cle_archive(url_mois("futures", "BTCUSDT", MOIS)), "octets": zip_.stat().st_size,
                             "sha256": hashlib.sha256(zip_.read_bytes()).hexdigest()}]
    assert m["bilan"]["lus"] == 3 and m["bilan"]["ecrits"] == 3 and m["bilan"]["hors_fenetre"] == 0
    assert not list((tmp_path / "transit").glob("*.csv")) and not (tmp_path / "transit" / "rejeu").exists()


def test_import_idempotent(tmp_path, caplog):
    preparer_mois(tmp_path)
    lancer(tmp_path)
    caplog.clear()
    with caplog.at_level("INFO"):
        assert lancer(tmp_path) == run_historique.OK
    assert "déjà à jour" in caplog.text and "construit (" not in caplog.text


def test_un_jour_du_flux_n_est_jamais_remplace(tmp_path):
    from test_silver_trades import deposer, enveloppe
    jour = date(2026, 10, 31)
    deposer(tmp_path / "data", jour, [enveloppe(101, ms(jour) + 5)])
    deposer(tmp_path / "data", date(2026, 11, 1), [])
    construire(TRADE, tmp_path / "data", tmp_path / "silver", "futures", jour, date(2026, 12, 1),
               NORMALIZERS_SILVER["trade"])
    avant = silver_du(tmp_path, jour)
    preparer_mois(tmp_path)
    assert lancer(tmp_path) == run_historique.OK
    assert silver_du(tmp_path, jour) == avant  # le flux garde received_at : l'archive ne le remplace pas
    assert [x["trade_id"] for x in silver_du(tmp_path, date(2026, 10, 30))] == [100]


def test_somme_de_controle_fausse_rien_publie(tmp_path):
    transit = preparer_mois(tmp_path)
    (transit / f"BTCUSDT-aggTrades-{MOIS}.zip.CHECKSUM").write_text("0" * 64)
    assert lancer(tmp_path) == run_historique.ERREUR
    assert not (tmp_path / "silver").exists()


def test_archive_absente_du_transit(tmp_path):
    (tmp_path / "transit").mkdir()
    assert lancer(tmp_path) == run_historique.ABSENTE


def test_telecharger_donne_le_chemin_s3(tmp_path, monkeypatch, capsys):
    (tmp_path / "transit").mkdir()
    monkeypatch.setattr(run_historique, "telecharger_verifie", lambda url, transit: transit / "x.zip")
    assert run_historique.main(["telecharger", "--mois", MOIS, "--transit", str(tmp_path / "transit")]) == 0
    assert capsys.readouterr().out.strip() == (
        f"archive/futures/um/monthly/aggTrades/BTCUSDT/BTCUSDT-aggTrades-{MOIS}.zip")
    monkeypatch.setattr(run_historique, "telecharger_verifie", lambda url, transit: None)
    assert run_historique.main(["telecharger", "--mois", MOIS, "--transit", str(tmp_path / "transit")]) == 3


def test_mois_mal_ecrit_refuse(tmp_path):
    (tmp_path / "transit").mkdir()
    with pytest.raises(SystemExit):
        run_historique.main(["telecharger", "--mois", "2026-13", "--transit", str(tmp_path / "transit")])


# ---------------------------------------------------------------- la jonction : les deux chemins, même Silver


def test_meme_silver_par_l_import_et_par_le_bronze(tmp_path):
    """Les mêmes lignes d'archive, par l'import SQL et par le Bronze (`trade-archive`, normaliseur Python) :
    les partitions Silver ne diffèrent que par `received_at` (heure de récupération du complément)."""
    jour = date(2026, 10, 31)
    preparer_mois(tmp_path)
    lancer(tmp_path)
    par_import = silver_du(tmp_path, jour)

    bronze = tmp_path / "bronze"
    for j, lignes in ((jour, LIGNES), (date(2026, 11, 1), [])):
        dossier = bronze / "binance.futures.trade.raw" / f"date={j}"
        dossier.mkdir(parents=True)
        enveloppes = [{"exchange": "binance", "market": "futures", "kind": "trade-archive", "symbol": "BTCUSDT",
                       "received_at": 1, "payload": json.dumps(x)} for x in lignes]
        pq.write_table(pa.Table.from_pylist(enveloppes, schema=SCHEMA_RAW), dossier / f"compacte-{j}.parquet")
    construire(TRADE, bronze, tmp_path / "silver2", "futures", jour, date(2026, 12, 1),
               {k: NORMALIZERS_SILVER[k] for k in TRADE.kinds})
    par_bronze = pq.read_table(dossier_silver(tmp_path / "silver2", "trade", "futures", jour)
                               / f"silver-{jour}.parquet").to_pylist()
    assert [{**x, "received_at": None} for x in par_bronze] == par_import


# ---------------------------------------------------------------- Gold sur un jour d'historique


def test_gold_d_un_jour_d_historique_futures_seules(tmp_path, silver):  # noqa: F811 - fixture Gold
    from layers.gold import run_gold
    from layers.gold.barres import construire_barres, dossier_gold
    from test_gold_barres import JOUR as JOUR_NORMAL

    preparer_mois(tmp_path)
    lancer(tmp_path)
    jour = date(2026, 10, 31)
    assert run_gold.executer(tmp_path / "silver", tmp_path / "gold", jour, 1) == run_gold.OK
    lignes = pq.read_table(dossier_gold(tmp_path / "gold", jour) / f"barres-{jour}.parquet")
    barres = {x["minute"]: x for x in lignes.to_pylist()}
    midi = barres[ms(jour, "12:00:00")]
    assert midi["fut_nb_trades"] == 1 and midi["fut_complet"] and midi["fut_volume"] == pytest.approx(0.177000001)
    assert {(x["spot_complet"], x["spot_nb_trades"], x["mark_nb_mesures"], x["liq_secondes_vente"], x["disponible_a"])
            for x in barres.values()} == {(False, None, 0, None, None)}
    # une propriété du jour : importé, jamais collecté ; « récupérés après un trou » n'a pas de sens ici
    assert {(x["origine"], x["fut_trades_completes"], x["spot_trades_completes"]) for x in barres.values()} == {
        ("historique", None, None)}
    for table in ("barres_5m", "jours"):
        lignes_derivees = pq.read_table(next((tmp_path / "gold" / table / f"date={jour}").glob("*.parquet"))).to_pylist()
        assert {(x["origine"], x["fut_trades_completes"]) for x in lignes_derivees} == {("historique", None)}
    manifeste = lire_manifeste(dossier_gold(tmp_path / "gold", jour))
    assert {"table": "spot.trade", "jour": str(jour), "absente": True} in manifeste["entrees"]
    assert manifeste["bilan"]["minutes_completes_spot"] == 0 and manifeste["bilan"]["minutes_sans_mark"] == 1440
    assert manifeste["bilan"]["trades_completes_fut"] == 0

    # mêmes colonnes et mêmes types qu'un jour collecté (seule la nullabilité déclarée par DuckDB varie)
    construire_barres(silver, tmp_path / "gold_normal", JOUR_NORMAL)
    normal = pq.read_schema(dossier_gold(tmp_path / "gold_normal", JOUR_NORMAL) / f"barres-{JOUR_NORMAL}.parquet")
    assert {x["origine"] for x in pq.read_table(dossier_gold(tmp_path / "gold_normal", JOUR_NORMAL)
                                                / f"barres-{JOUR_NORMAL}.parquet").to_pylist()} == {"collecte"}
    ecarts = [(a, b) for a, b in zip(lignes.schema, normal) if (a.name, a.type) != (b.name, b.type)]
    assert ecarts == [] and lignes.schema.names == normal.names


def test_un_jour_collecte_sans_spot_reste_pas_pret(tmp_path, silver):  # noqa: F811
    from layers.gold.barres import construire_barres
    from layers.silver.pret import PasPret
    from test_gold_barres import JOUR as JOUR_NORMAL
    for f in (silver / "spot.trade" / f"date={JOUR_NORMAL}").iterdir():
        f.unlink()
    with pytest.raises(PasPret):
        construire_barres(silver, tmp_path / "gold", JOUR_NORMAL)
