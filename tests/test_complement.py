"""Tests du complément des trous de trades : détection, API, vérification, écriture Bronze, reconstruction."""

import json
from datetime import timedelta

import pyarrow.parquet as pq
import pytest

from common.errors import RateLimited, TransientError
from exchanges.binance.aggtrades import BinanceAggTrades
from exchanges.binance.normalize import NORMALIZERS
from ingestion import run_complement
from ingestion.complement import Incoherent, Trou, completer, detecter, verifier
from layers.silver.moteur import construire, dossier_silver
from layers.silver.tables import TRADE
from test_silver_trades import AUJOURD_HUI, JOUR, LENDEMAIN, TOPIC, deposer, enveloppe, ms

VEILLE = JOUR - timedelta(days=1)
RECU = ms(LENDEMAIN, "05:40:00")  # l'heure de la récupération, deux nuits plus tard


def natif(i: int) -> dict:
    """aggTrade REST identique à celui que le flux a reçu (voir `enveloppe` et la fixture `donnees`)."""
    t = ms(VEILLE, "23:59:59.000") + i if i <= 3 else ms(JOUR) + i
    return {"a": i, "p": "97000.10", "q": "0.5", "f": i * 10, "l": i * 10, "T": t, "m": False}


class FausseApi:
    kind = "trade-rest"

    def __init__(self, modifier=None) -> None:
        self.appels: list[tuple] = []
        self.modifier = modifier or (lambda trades: trades)

    def trades(self, marche, symbol, premier, dernier, jour=None):
        self.appels.append((marche, symbol, premier, dernier))
        return self.modifier([natif(i) for i in range(premier, dernier + 1)])

    def charge_utile(self, natif_):
        return json.dumps(natif_, separators=(",", ":"))

    def fermer(self):
        pass


def silver(tmp_path, jour):
    normalisers = {k: NORMALIZERS[k] for k in TRADE.kinds}
    return construire(TRADE, tmp_path / "data", tmp_path / "silver", "futures", jour, AUJOURD_HUI, normalisers)


@pytest.fixture
def donnees(tmp_path):
    """Flux reçu : 1-3 la veille, 5-6 et 10-12 le jour J. Trous : 4 (à cheval sur minuit) et 7-9."""
    d = tmp_path / "data"
    deposer(d, VEILLE, [enveloppe(i, ms(VEILLE, "23:59:59.000") + i) for i in (1, 2, 3)])
    deposer(d, JOUR, [enveloppe(i, ms(JOUR) + i) for i in (5, 6, 10, 11, 12)])
    deposer(d, LENDEMAIN, [])
    silver(tmp_path, VEILLE)
    silver(tmp_path, JOUR)
    return tmp_path


def lancer(tmp, api, **options):
    return completer(tmp / "data", tmp / "silver", [JOUR], ["futures"], api, lambda: RECU, **options)


def test_detecte_les_trous_y_compris_depuis_la_veille(donnees):
    trous = detecter(donnees / "silver", "futures", JOUR)
    assert [(t.premier, t.dernier) for t in trous] == [(4, 4), (7, 9)]


def test_sans_veille_pas_de_trou_inventé_en_debut_de_jour(donnees):
    for f in dossier_silver(donnees / "silver", "trade", "futures", VEILLE).iterdir():
        f.unlink()
    assert [(t.premier, t.dernier) for t in detecter(donnees / "silver", "futures", JOUR)] == [(7, 9)]


def test_complete_ecrit_un_fichier_raw_de_plus(donnees):
    api = FausseApi()
    r = lancer(donnees, api)
    assert api.appels == [("futures", "BTCUSDT", 3, 5), ("futures", "BTCUSDT", 6, 10)]  # voisins compris
    assert (r.trous, r.trades_ecrits, r.erreurs) == (2, 4, [])
    (fichier,) = r.fichiers
    assert fichier.name == f"compacte-{JOUR}.2.parquet"  # le principal n'est jamais touché
    lignes = pq.read_table(fichier).to_pylist()
    assert [json.loads(ligne["payload"])["a"] for ligne in lignes] == [4, 7, 8, 9]
    assert {(ligne["kind"], ligne["received_at"]) for ligne in lignes} == {("trade-rest", RECU)}


def test_idempotent_tant_que_silver_n_est_pas_reconstruit(donnees):
    lancer(donnees, FausseApi())
    api = FausseApi()
    r = lancer(donnees, api)
    assert (api.appels, r.deja_completes, r.fichiers) == ([], 2, [])


def test_reconstruction_silver_puis_plus_aucun_trou(donnees):
    lancer(donnees, FausseApi())
    b = silver(donnees, JOUR)
    lignes = pq.read_table(dossier_silver(donnees / "silver", "trade", "futures", JOUR)
                           / f"silver-{JOUR}.parquet").to_pylist()
    assert [ligne["trade_id"] for ligne in lignes] == [4, 5, 6, 7, 8, 9, 10, 11, 12]
    assert {ligne["trade_id"] for ligne in lignes if ligne["source"] == "rest"} == {4, 7, 8, 9}
    assert b.bilan.equilibre and b.bilan.divergences == 0
    assert detecter(donnees / "silver", "futures", JOUR) == []


def test_voisin_different_du_flux_rien_ecrit(donnees):
    def falsifier(trades):
        trades[-1] = trades[-1] | {"p": "1.00"}  # l'API ne décrit pas le même trade que le flux
        return trades
    r = lancer(donnees, FausseApi(falsifier))
    assert r.fichiers == [] and len(r.erreurs) == 2 and "différent du flux" in r.erreurs[0]


def test_reponse_incomplete_rien_ecrit(donnees):
    r = lancer(donnees, FausseApi(lambda trades: [t for t in trades if t["a"] != 8]))
    assert r.trades_ecrits == 1 and any("suite complète" in e for e in r.erreurs)  # le trou 4 passe, pas 7-9


def test_budget_reporte_les_trous_trop_gros(donnees):
    r = lancer(donnees, FausseApi(), max_trades=2)
    assert r.trades_ecrits == 1 and any("budget" in e for e in r.erreurs)


def test_bronze_absent_signale_sans_planter(donnees):
    for f in (donnees / "data" / TOPIC / f"date={JOUR}").iterdir():
        f.unlink()
    r = lancer(donnees, FausseApi())
    assert r.fichiers == [] and "Bronze absent" in r.erreurs[0]


def test_verifier_exige_les_deux_voisins():
    trou = Trou("futures", "BTCUSDT", JOUR, 7, 9)
    with pytest.raises(Incoherent, match="absent du Silver"):
        verifier(trou, [natif(i) for i in range(6, 11)], {})


def test_cli_code_de_sortie(donnees, monkeypatch):
    monkeypatch.setattr(run_complement, "BinanceAggTrades", lambda: FausseApi())
    argv = ["--data-dir", str(donnees / "data"), "--silver-dir", str(donnees / "silver"), "--jour", str(JOUR),
            "--jours", "0", "--marches", "futures"]
    assert run_complement.main(argv) == run_complement.OK
    monkeypatch.setattr(run_complement, "BinanceAggTrades", lambda: FausseApi(lambda t: t[:-1]))
    for f in (donnees / "data" / TOPIC / f"date={JOUR}").glob("compacte-*.2.parquet"):
        f.unlink()
    assert run_complement.main(argv) == run_complement.ERREUR


# ---------------------------------------------------------------- source Binance


class FauxClient:
    def __init__(self, reponses) -> None:
        self.reponses = list(reponses)
        self.params: list[dict] = []

    def get(self, url, params):
        self.params.append(dict(params))
        reponse = self.reponses.pop(0)
        if isinstance(reponse, Exception):
            raise reponse
        return reponse


def page(debut: int, fin: int) -> list[dict]:
    return [{"a": i} for i in range(debut, fin + 1)]


def test_pagination_par_identifiant_et_arret_au_dernier():
    client = FauxClient([page(100, 1099), page(1100, 2099)])
    pauses: list[float] = []
    trades = BinanceAggTrades(client, dormir=pauses.append).trades("futures", "BTCUSDT", 100, 1500)
    assert [t["a"] for t in trades] == list(range(100, 1501))
    assert [p["fromId"] for p in client.params] == [100, 1100] and pauses == [0.25]


def test_reessaie_une_panne_puis_respecte_la_pause_du_quota():
    client = FauxClient([TransientError("503"), RateLimited(30.0), page(1, 3)])
    pauses: list[float] = []
    assert len(BinanceAggTrades(client, dormir=pauses.append).trades("spot", "BTCUSDT", 1, 3)) == 3
    assert pauses[1] == 30.0


def test_abandonne_apres_le_dernier_essai():
    client = FauxClient([TransientError("503")] * 3)
    with pytest.raises(TransientError):
        BinanceAggTrades(client, essais=3, dormir=lambda s: None).trades("spot", "BTCUSDT", 1, 3)


# ---------------------------------------------------------------- historique limité de l'API (constaté le 13/12)


def test_fenetre_futures_depassee_devient_historique_indisponible():
    from common.errors import HistoriqueIndisponible, PermanentError
    refus = PermanentError('HTTP 400 : {"code":-4166,"msg":"Search window is restricted to recent 2 days only."}')
    with pytest.raises(HistoriqueIndisponible):
        BinanceAggTrades(FauxClient([refus]), dormir=lambda s: None).trades("futures", "BTCUSDT", 1, 3)
    autre = PermanentError('HTTP 400 : {"code":-1100,"msg":"Illegal characters found in parameter."}')
    with pytest.raises(PermanentError) as e:
        BinanceAggTrades(FauxClient([autre]), dormir=lambda s: None).trades("futures", "BTCUSDT", 1, 3)
    assert not isinstance(e.value, HistoriqueIndisponible)


class ApiSansHistorique(FausseApi):
    def trades(self, marche, symbol, premier, dernier, jour=None):
        from common.errors import HistoriqueIndisponible
        if premier < 6:  # le trou 4 est « trop ancien »
            raise HistoriqueIndisponible("futures : trades trop anciens pour l'API")
        return super().trades(marche, symbol, premier, dernier)


def test_trou_hors_historique_compte_a_part_sans_echec(donnees, monkeypatch):
    r = lancer(donnees, ApiSansHistorique())
    assert (r.erreurs, len(r.hors_sources), r.trades_ecrits) == ([], 1, 3)  # 7-9 écrits, 4 laissé pour plus tard
    monkeypatch.setattr(run_complement, "BinanceAggTrades", lambda: ApiSansHistorique())
    for f in (donnees / "data" / TOPIC / f"date={JOUR}").glob("compacte-*.2.parquet"):
        f.unlink()
    argv = ["--data-dir", str(donnees / "data"), "--silver-dir", str(donnees / "silver"), "--jour", str(JOUR),
            "--jours", "0", "--marches", "futures"]
    assert run_complement.main(argv) == run_complement.OK  # la nuit ne passe pas au rouge
