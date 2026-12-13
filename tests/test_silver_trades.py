"""Tests de la couche Silver des trades."""

import json
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from exchanges.binance.normalize import NORMALIZERS_SILVER
from layers.silver.moteur import Statut, construire, dossier_silver
from layers.silver.pret import PasPret, entrees_raw
from layers.silver.run_silver import ERREUR, OK, PAS_PRET, Partition, executer, partitions
from layers.silver.tables import KLINE, TABLES, TRADE
from storage.compaction import SCHEMA_RAW

JOUR = date(2026, 12, 6)
LENDEMAIN = date(2026, 12, 7)
AUJOURD_HUI = date(2026, 12, 8)
TOPIC = "binance.futures.trade.raw"


def ms(jour: date, heure: str = "12:00:00.000") -> int:
    return int(datetime.fromisoformat(f"{jour.isoformat()}T{heure}").replace(tzinfo=UTC).timestamp() * 1000)


def enveloppe(trade_id: int, trade_time: int, *, prix: str = "97000.10", quantite: str = "0.5",
              event_time: int | None = None, received_at: int | None = None, payload: str | None = None) -> dict:
    natif = {"e": "aggTrade", "E": event_time or trade_time + 1, "a": trade_id, "p": prix, "q": quantite,
             "f": trade_id * 10, "l": trade_id * 10, "T": trade_time, "m": False}
    return {"exchange": "binance", "market": "futures", "kind": "trade", "symbol": "BTCUSDT",
            "received_at": received_at or trade_time + 100, "payload": payload or json.dumps(natif)}


def deposer(data_dir: Path, jour: date, lignes: list[dict], nom: str | None = None, topic: str = TOPIC) -> Path:
    dossier = data_dir / topic / f"date={jour.isoformat()}"
    dossier.mkdir(parents=True, exist_ok=True)
    fichier = dossier / (nom or f"compacte-{jour.isoformat()}.parquet")
    pq.write_table(pa.Table.from_pylist(lignes, schema=SCHEMA_RAW), fichier, compression="zstd")
    return fichier


def construire_futures(tmp_path: Path, jour: date = JOUR):
    return construire(TRADE, tmp_path / "data", tmp_path / "silver", "futures", jour, AUJOURD_HUI, NORMALIZERS_SILVER["trade"])


def lire(tmp_path: Path, jour: date = JOUR) -> list[dict]:
    dossier = dossier_silver(tmp_path / "silver", "trade", "futures", jour)
    return pq.read_table(dossier / f"silver-{jour.isoformat()}.parquet").to_pylist()


def manifeste(tmp_path: Path) -> dict:
    return json.loads((dossier_silver(tmp_path / "silver", "trade", "futures", JOUR) / "_manifeste.json").read_text())


@pytest.fixture
def data(tmp_path: Path) -> Path:
    """Deux jours compactés : 3 trades le jour J, aucun le lendemain."""
    d = tmp_path / "data"
    deposer(d, JOUR, [enveloppe(i, ms(JOUR) + i) for i in (1, 2, 3)])
    deposer(d, LENDEMAIN, [])
    return d


def test_cas_nominal_types_et_received_at(tmp_path, data):
    r = construire_futures(tmp_path)
    lignes = lire(tmp_path)
    assert r.statut is Statut.CONSTRUIT
    assert [ligne["trade_id"] for ligne in lignes] == [1, 2, 3]
    assert lignes[0]["price"] == Decimal("97000.10")  # aucun arrondi : pas de flottant
    assert lignes[0]["received_at"] == ms(JOUR) + 1 + 100
    assert (r.bilan.lus, r.bilan.ecrits, r.bilan.equilibre) == (3, 3, True)


def test_doublon_exact_ecrit_une_fois(tmp_path, data):
    deposer(data, JOUR, [enveloppe(1, ms(JOUR) + 1)], nom=f"compacte-{JOUR}.2.parquet")
    r = construire_futures(tmp_path)
    assert len(lire(tmp_path)) == 3
    assert (r.bilan.doublons, r.bilan.divergences) == (1, 0)


def test_minuit_trade_recu_le_lendemain_va_dans_son_jour(tmp_path, data):
    tard = ms(JOUR, "23:59:59.900")
    deposer(data, LENDEMAIN, [enveloppe(4, tard, received_at=ms(LENDEMAIN, "00:00:00.100"))])
    construire_futures(tmp_path)
    assert [ligne["trade_id"] for ligne in lire(tmp_path)] == [1, 2, 3, 4]


def test_trade_du_lendemain_et_de_la_veille_exclus(tmp_path, data):
    deposer(data, LENDEMAIN, [enveloppe(5, ms(LENDEMAIN, "00:00:00.000"))])
    deposer(data, JOUR, [enveloppe(0, ms(JOUR, "00:00:00.000") - 1)], nom=f"compacte-{JOUR}.2.parquet")
    r = construire_futures(tmp_path)
    assert [ligne["trade_id"] for ligne in lire(tmp_path)] == [1, 2, 3]
    assert r.bilan.hors_fenetre == 2 and r.bilan.equilibre


def test_divergence_garde_l_event_time_le_plus_recent_et_la_compte(tmp_path, data):
    t = ms(JOUR) + 1
    deposer(data, JOUR, [enveloppe(1, t, prix="97000.20", event_time=t + 50)], nom=f"compacte-{JOUR}.2.parquet")
    r = construire_futures(tmp_path)
    assert lire(tmp_path)[0]["price"] == Decimal("97000.20")
    assert (r.bilan.doublons, r.bilan.divergences) == (1, 1)


def test_doublon_identique_garde_la_premiere_reception(tmp_path, data):
    t = ms(JOUR) + 1
    deposer(data, JOUR, [enveloppe(1, t, received_at=t + 5)], nom=f"compacte-{JOUR}.2.parquet")
    construire_futures(tmp_path)
    assert lire(tmp_path)[0]["received_at"] == t + 5


def test_egalite_departagee_de_facon_stable_quel_que_soit_l_ordre(tmp_path):
    t = ms(JOUR)
    a, b = enveloppe(1, t, prix="1.0", event_time=t + 1, received_at=t + 9), enveloppe(1, t, prix="2.0", event_time=t + 1, received_at=t + 9)
    resultats = []
    for i, ordre in enumerate(([a, b], [b, a])):
        racine = tmp_path / str(i)
        deposer(racine / "data", JOUR, ordre)
        deposer(racine / "data", LENDEMAIN, [])
        construire_futures(racine)
        resultats.append((lire(racine), manifeste(racine)["empreinte"]))
    assert resultats[0] == resultats[1]


def test_invalides_mis_de_cote_et_illisibles_comptes(tmp_path, data):
    t = ms(JOUR) + 10
    deposer(data, JOUR, [
        enveloppe(10, t, prix="0"),
        enveloppe(11, t, quantite="-1"),
        enveloppe(12, t, prix="abc"),
        enveloppe(13, t, payload="{pas du json"),
        enveloppe(14, t, payload=json.dumps({"e": "aggTrade"})),
        enveloppe(15, t, payload=json.dumps({"E": 1, "a": 15, "p": "1", "q": "1", "T": "hier", "m": False})),
    ], nom=f"compacte-{JOUR}.2.parquet")
    r = construire_futures(tmp_path)
    dossier = dossier_silver(tmp_path / "silver", "trade", "futures", JOUR)
    rejets = pq.read_table(dossier / f"rejets-{JOUR}.parquet").to_pylist()
    assert (r.bilan.invalides, r.bilan.illisibles, r.bilan.ecrits) == (3, 3, 3)
    assert sorted(ligne["trade_id"] for ligne in rejets) == ["10", "11", "12"]
    assert r.bilan.equilibre


def test_autres_types_ignores(tmp_path, data):
    autre = {**enveloppe(99, ms(JOUR)), "kind": "kline"}
    deposer(data, JOUR, [autre], nom=f"compacte-{JOUR}.2.parquet")
    assert construire_futures(tmp_path).bilan.lus == 3


def test_idempotent_puis_reconstruit_si_un_complement_arrive(tmp_path, data):
    premier = construire_futures(tmp_path)
    empreinte = manifeste(tmp_path)["empreinte"]
    assert construire_futures(tmp_path).statut is Statut.A_JOUR
    assert construire_futures(tmp_path).bilan == premier.bilan

    deposer(data, JOUR, [enveloppe(4, ms(JOUR) + 4)], nom=f"compacte-{JOUR}.2.parquet")
    r = construire_futures(tmp_path)
    assert r.statut is Statut.CONSTRUIT and r.bilan.ecrits == 4
    assert manifeste(tmp_path)["empreinte"] != empreinte


def test_reconstruit_si_le_manifeste_manque_et_ne_laisse_rien_trainer(tmp_path, data):
    construire_futures(tmp_path)
    dossier = dossier_silver(tmp_path / "silver", "trade", "futures", JOUR)
    (dossier / "_manifeste.json").unlink()  # crash entre la donnée et le manifeste
    assert construire_futures(tmp_path).statut is Statut.CONSTRUIT
    assert sorted(f.name for f in dossier.iterdir()) == ["_manifeste.json", f"silver-{JOUR}.parquet"]


def test_rejets_perimes_supprimes(tmp_path, data):
    complement = deposer(data, JOUR, [enveloppe(10, ms(JOUR), prix="0")], nom=f"compacte-{JOUR}.2.parquet")
    construire_futures(tmp_path)
    complement.unlink()
    construire_futures(tmp_path)
    assert not (dossier_silver(tmp_path / "silver", "trade", "futures", JOUR) / f"rejets-{JOUR}.parquet").exists()


def test_jour_vide_produit_un_fichier_vide(tmp_path):
    deposer(tmp_path / "data", JOUR, [])
    deposer(tmp_path / "data", LENDEMAIN, [])
    assert construire_futures(tmp_path).bilan.ecrits == 0
    assert lire(tmp_path) == []


@pytest.mark.parametrize("cas", ["lendemain_ouvert", "dossier_absent", "minutes_restantes", "sans_compacte"])
def test_pas_pret(tmp_path, data, cas):
    aujourd_hui = AUJOURD_HUI
    if cas == "lendemain_ouvert":
        aujourd_hui = LENDEMAIN
    elif cas == "dossier_absent":
        (data / TOPIC / f"date={LENDEMAIN}" / f"compacte-{LENDEMAIN}.parquet").unlink()
        (data / TOPIC / f"date={LENDEMAIN}").rmdir()
    elif cas == "minutes_restantes":
        deposer(data, LENDEMAIN, [], nom="part-0001.parquet")
    else:
        (data / TOPIC / f"date={LENDEMAIN}" / f"compacte-{LENDEMAIN}.parquet").unlink()
    with pytest.raises(PasPret):
        entrees_raw(data, TOPIC, JOUR, aujourd_hui)


def test_partitions_deduites_des_topics():
    topics = {"binance.spot.trade.raw", "binance.futures.trade.raw", "binance.spot.kline.raw",
              "binance.futures.depth.raw", "spot.trade.v1"}
    trouvees = [(p.exchange, p.marche, p.table.kind) for p in partitions(topics, TABLES, NORMALIZERS_SILVER)]
    assert trouvees == [("binance", "futures", "trade"), ("binance", "spot", "kline"), ("binance", "spot", "trade")]
    assert KLINE in [p.table for p in partitions(topics, TABLES, NORMALIZERS_SILVER)]


def test_codes_de_sortie(tmp_path, data, monkeypatch):
    silver = tmp_path / "silver"
    a_construire = [Partition("binance", m, TRADE, NORMALIZERS_SILVER["trade"]) for m in ("futures", "spot")]
    # Le spot n'a aucun dossier : le jour cible n'est pas prêt pour lui
    assert executer(data, silver, JOUR, AUJOURD_HUI, 1, a_construire) == PAS_PRET
    assert (dossier_silver(silver, "trade", "futures", JOUR) / "_manifeste.json").exists()  # le futures est fait

    for jour in (JOUR, LENDEMAIN):
        deposer(data, jour, [], topic="binance.spot.trade.raw")
    assert executer(data, silver, JOUR, AUJOURD_HUI, 1, a_construire) == OK  # la veille absente est ignorée

    def panne(*args, **kwargs):
        raise OSError("disque plein")

    monkeypatch.setattr("layers.silver.run_silver.construire", panne)
    assert executer(data, silver, JOUR, AUJOURD_HUI, 0, a_construire) == ERREUR


# ---------------------------------------------------------------- complément REST des trous


def enveloppe_rest(trade_id: int, trade_time: int, *, prix: str = "97000.10", received_at: int | None = None) -> dict:
    """aggTrade tel que l'API REST le renvoie : pas de `e`, pas de `E`."""
    natif = {"a": trade_id, "p": prix, "q": "0.5", "f": trade_id * 10, "l": trade_id * 10, "T": trade_time, "m": True}
    return {"exchange": "binance", "market": "futures", "kind": "trade-rest", "symbol": "BTCUSDT",
            "received_at": received_at or trade_time + 86_400_000, "payload": json.dumps(natif)}


def construire_avec_rest(tmp_path: Path):
    normalisers = {k: NORMALIZERS_SILVER[k] for k in TRADE.kinds}
    return construire(TRADE, tmp_path / "data", tmp_path / "silver", "futures", JOUR, AUJOURD_HUI, normalisers)


def test_complement_rest_comble_le_trou_avec_sa_source(tmp_path):
    d = tmp_path / "data"
    deposer(d, JOUR, [enveloppe(i, ms(JOUR) + i) for i in (1, 2, 4)])
    deposer(d, JOUR, [enveloppe_rest(3, ms(JOUR) + 3)], nom=f"compacte-{JOUR}.2.parquet")
    deposer(d, LENDEMAIN, [])
    r = construire_avec_rest(tmp_path)
    lignes = {ligne["trade_id"]: ligne for ligne in lire(tmp_path)}
    assert sorted(lignes) == [1, 2, 3, 4] and r.bilan.equilibre
    assert (lignes[3]["source"], lignes[3]["event_time"], lignes[3]["aggressor_side"]) == ("rest", None, "sell")
    assert lignes[3]["received_at"] == ms(JOUR) + 3 + 86_400_000  # l'heure réelle de récupération
    assert {lignes[i]["source"] for i in (1, 2, 4)} == {"direct"}


def test_meme_trade_au_contenu_different_est_une_divergence(tmp_path):
    d = tmp_path / "data"
    deposer(d, JOUR, [enveloppe(i, ms(JOUR) + i) for i in (1, 2)])
    deposer(d, JOUR, [enveloppe_rest(2, ms(JOUR) + 2)], nom=f"compacte-{JOUR}.2.parquet")
    deposer(d, LENDEMAIN, [])
    # le flux dit m = false (acheteur agresseur), l'API m = true : même identifiant, contenu différent
    r = construire_avec_rest(tmp_path)
    assert r.bilan.doublons == 1 and r.bilan.divergences == 1  # contenu différent (le sens) : signalé


def test_meme_contenu_par_les_deux_sources_est_un_doublon_et_le_flux_gagne(tmp_path):
    d = tmp_path / "data"
    deposer(d, JOUR, [enveloppe(i, ms(JOUR) + i) for i in (1, 2)])
    rest = enveloppe_rest(2, ms(JOUR) + 2, received_at=ms(JOUR) + 1)  # reçu même AVANT le flux
    natif = json.loads(rest["payload"]) | {"m": False}                # même contenu que le flux
    deposer(d, JOUR, [rest | {"payload": json.dumps(natif)}], nom=f"compacte-{JOUR}.2.parquet")
    deposer(d, LENDEMAIN, [])
    r = construire_avec_rest(tmp_path)
    (deux,) = [ligne for ligne in lire(tmp_path) if ligne["trade_id"] == 2]
    assert (r.bilan.doublons, r.bilan.divergences) == (1, 0)
    assert deux["source"] == "direct" and deux["event_time"] is not None  # event_time renseigné passe devant


def test_sans_normaliseur_rest_la_ligne_est_illisible_et_non_perdue(tmp_path):
    d = tmp_path / "data"
    deposer(d, JOUR, [enveloppe(1, ms(JOUR) + 1), enveloppe_rest(2, ms(JOUR) + 2)])
    deposer(d, LENDEMAIN, [])
    r = construire_futures(tmp_path)  # un seul normaliseur : celui du flux
    assert (r.bilan.lus, r.bilan.illisibles, r.bilan.ecrits) == (2, 1, 1)


def test_partitions_donnent_un_normaliseur_par_source():
    (p,) = [p for p in partitions(["binance.spot.trade.raw"], TABLES, NORMALIZERS_SILVER)]
    assert set(p.normaliser) == {"trade", "trade-rest", "trade-archive"}


# ---------------------------------------------------------------- v3 : plage des trades élémentaires


def test_v3_garde_la_plage_f_l_de_chaque_source(tmp_path):
    from layers.silver.moteur import construire as construire_silver
    archive = {"exchange": "binance", "market": "futures", "kind": "trade-archive", "symbol": "BTCUSDT",
               "received_at": ms(LENDEMAIN), "payload": json.dumps(f"7,97000.10,0.5,70,72,{ms(JOUR) + 7},false")}
    deposer(tmp_path / "data", JOUR, [enveloppe(6, ms(JOUR) + 6), enveloppe_rest(8, ms(JOUR) + 8), archive])
    deposer(tmp_path / "data", LENDEMAIN, [])
    r = construire_silver(TRADE, tmp_path / "data", tmp_path / "silver", "futures", JOUR, AUJOURD_HUI,
                          {k: NORMALIZERS_SILVER[k] for k in TRADE.kinds})
    lignes = pq.read_table(dossier_silver(tmp_path / "silver", "trade", "futures", JOUR)
                           / f"silver-{JOUR}.parquet").to_pylist()
    assert r.bilan.illisibles == 0
    assert [(x["trade_id"], x["premier_trade"], x["dernier_trade"], x["source"]) for x in lignes] == [
        (6, 60, 60, "direct"), (7, 70, 72, "archive"), (8, 80, 80, "rest")]


def test_v3_un_payload_sans_plage_est_illisible_pas_perdu(tmp_path):
    sans = {"e": "aggTrade", "E": ms(JOUR) + 2, "a": 1, "p": "1", "q": "1", "T": ms(JOUR) + 1, "m": False}
    deposer(tmp_path / "data", JOUR, [enveloppe(1, ms(JOUR) + 1, payload=json.dumps(sans))])
    deposer(tmp_path / "data", LENDEMAIN, [])
    assert construire_futures(tmp_path).bilan.illisibles == 1
