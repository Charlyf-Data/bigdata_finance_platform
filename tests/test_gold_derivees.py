"""Tests de Gold barres_5m et jours : rendements, bords, couverture, estimateurs de variance, filiation."""

import math
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from layers.gold import run_gold
from layers.gold.derivees import BARRES_5M, JOURS
from layers.gold.moteur import Statut, construire, dossier_partition
from layers.silver.pret import PasPret
from test_gold_barres import silver  # noqa: F401 - fixture Silver réelle, pour le test de bout en bout

JOUR = date(2026, 12, 6)
VEILLE = JOUR - timedelta(days=1)
R = math.log(101 / 100)  # le saut de prix des tests


def debut(jour: date) -> int:
    return int(datetime(jour.year, jour.month, jour.day, tzinfo=UTC).timestamp() * 1000)


def publier_1m(gold: Path, jour: date, prix: dict[int, float] | None = None, incompletes: frozenset = frozenset(),
               version: str = "a", sans_mark: frozenset = frozenset(), completees: frozenset = frozenset()) -> None:
    """Un jour de barres_1m synthétique : prix 100 partout sauf `prix` (index de minute -> clôture).

    Funding : 0,0001 de 00:00 à 08:00, 0,0002 jusqu'à 16:00, 0,0003 ensuite ; règlements à 08:00, 16:00, 24:00.
    """
    prix = prix or {}
    lignes = []
    for i in range(1440):
        p = prix.get(i, 100.0)
        minute = debut(jour) + i * 60_000
        mark = i not in sans_mark
        ligne = {"symbol": "BTCUSDT", "minute": minute, "origine": "collecte", "disponible_a": minute + 60_100,
                 "weekend": False,
                 "spot_kline_concorde": True, "mark_price": p + 10 if mark else None, "index_price": p if mark else None,
                 "base": 10.0 if mark else None, "funding_rate": 0.0001 * (1 + i // 480) if mark else None,
                 "minutes_avant_funding": float((i // 480 + 1) * 480 - (i + 1)) if mark else None,
                 "open_interest": 80_000.0 + i, "mark_nb_mesures": 60 if mark else 0,
                 "liq_secondes_vente": 0, "liq_secondes_achat": 0, "liq_quantite_vue_vente": 0.0,
                 "liq_quantite_vue_achat": 0.0}
        for m in ("fut", "spot"):
            ligne |= {f"{m}_open": p, f"{m}_high": p, f"{m}_low": p, f"{m}_close": p, f"{m}_vwap": p + 0.02,
                      f"{m}_volume": 1.0,
                      f"{m}_notionnel": p,  # 1 BTC échangé au prix p
                      f"{m}_volume_achat": 0.7, f"{m}_volume_vente": 0.3, f"{m}_delta": 0.4, f"{m}_nb_trades": 2,
                      f"{m}_trades_manquants": 0, f"{m}_trades_completes": 1 if i in completees else 0,
                      f"{m}_complet": i not in incompletes}
        lignes.append(ligne)
    dossier = dossier_partition(gold, "barres_1m", jour)
    dossier.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(lignes), dossier / f"barres-{jour.isoformat()}.parquet")
    (dossier / "_manifeste.json").write_text(f'{{"version": 2, "test": "{version}"}}')


def lire(gold: Path, table: str, jour: date = JOUR) -> list[dict]:
    return pq.read_table(dossier_partition(gold, table, jour) / f"{table}-{jour.isoformat()}.parquet").to_pylist()


@pytest.fixture
def gold(tmp_path: Path) -> Path:
    g = tmp_path / "gold"
    publier_1m(g, VEILLE)
    # bloc de 00:05 à 101, retour à 100 au bloc de 00:10 : deux rendements, +R puis -R
    publier_1m(g, JOUR, {i: 101.0 for i in range(5, 10)})
    return g


def test_288_blocs_et_288_rendements_avec_la_veille(gold):
    r = construire(BARRES_5M, gold, JOUR)
    blocs = lire(gold, "barres_5m")
    assert r.statut is Statut.CONSTRUIT and len(blocs) == 288
    assert r.bilan == {"blocs": 288, "blocs_complets_fut": 288, "blocs_complets_spot": 288,
                       "rendements_fut": 288, "rendements_spot": 288}
    assert blocs[0]["fut_rendement"] == 0.0  # 00:00-00:05 contre le dernier bloc de la veille
    assert blocs[1]["fut_rendement"] == pytest.approx(R) and blocs[2]["fut_rendement"] == pytest.approx(-R)
    assert (blocs[1]["fut_open"], blocs[1]["fut_close"], blocs[1]["fut_volume"]) == (101.0, 101.0, 5.0)


def test_vwap_pondere_par_le_volume_et_non_moyenne_des_vwap(tmp_path):
    gold = tmp_path / "gold"
    publier_1m(gold, JOUR)
    # minute 0 : 4 BTC à 100 ; minute 1 : 1 BTC à 110 ; minutes 2 à 4 : 1 BTC à 100.
    # Moyenne des 5 vwap = 102 (faux) ; vwap du bloc = (400 + 110 + 300) / 8 = 101,25 (juste)
    lignes = pq.read_table(dossier_partition(gold, "barres_1m", JOUR) / f"barres-{JOUR.isoformat()}.parquet").to_pylist()
    lignes[0] |= {"fut_volume": 4.0, "fut_notionnel": 400.0}
    lignes[1] |= {"fut_volume": 1.0, "fut_notionnel": 110.0}
    pq.write_table(pa.Table.from_pylist(lignes), dossier_partition(gold, "barres_1m", JOUR) / f"barres-{JOUR.isoformat()}.parquet")
    construire(BARRES_5M, gold, JOUR)
    b = lire(gold, "barres_5m")[0]
    assert (b["fut_volume"], b["fut_notionnel"], b["fut_vwap"]) == (8.0, 810.0, 101.25)


def test_sans_veille_le_premier_rendement_est_inconnu_puis_reconstruit(gold):
    for f in dossier_partition(gold, "barres_1m", VEILLE).iterdir():
        f.unlink()
    r = construire(BARRES_5M, gold, JOUR)
    assert r.bilan["rendements_fut"] == 287 and lire(gold, "barres_5m")[0]["fut_rendement"] is None
    publier_1m(gold, VEILLE)  # le bord arrive : la filiation déclenche la reconstruction
    r = construire(BARRES_5M, gold, JOUR)
    assert r.statut is Statut.CONSTRUIT and r.bilan["rendements_fut"] == 288


def test_minute_incomplete_annule_son_bloc_et_le_rendement_suivant(gold):
    publier_1m(gold, JOUR, incompletes=frozenset({62}))  # 01:02, dans le bloc 01:00-01:05 (index 12)
    construire(BARRES_5M, gold, JOUR)
    blocs = lire(gold, "barres_5m")
    assert blocs[12]["fut_complet"] is False
    assert blocs[12]["fut_rendement"] is None and blocs[13]["fut_rendement"] is None
    assert blocs[11]["fut_rendement"] == 0.0 and blocs[14]["fut_rendement"] == 0.0


def test_a_jour_puis_reconstruit_si_l_entree_change(gold):
    construire(BARRES_5M, gold, JOUR)
    assert construire(BARRES_5M, gold, JOUR).statut is Statut.A_JOUR
    publier_1m(gold, JOUR, {i: 102.0 for i in range(5, 10)}, version="b")
    assert construire(BARRES_5M, gold, JOUR).statut is Statut.CONSTRUIT


def test_pas_pret_sans_barres_1m_du_jour(tmp_path):
    with pytest.raises(PasPret):
        construire(BARRES_5M, tmp_path / "gold", JOUR)


def test_jours_estimateurs_de_variance(gold):
    construire(BARRES_5M, gold, JOUR)
    r = construire(JOURS, gold, JOUR)
    (j,) = lire(gold, "jours")
    assert j["jour"] == JOUR and j["fut_nb_rendements"] == 288
    assert j["fut_rv"] == pytest.approx(2 * R * R)
    assert (j["fut_rs_pos"], j["fut_rs_neg"]) == (pytest.approx(R * R), pytest.approx(R * R))
    assert j["fut_bv"] == pytest.approx(math.pi / 2 * R * R)  # une seule paire non nulle : (+R, -R)
    assert j["fut_nb_paires"] == 287  # le premier rendement du jour n'a pas de précédent dans le jour
    assert j["fut_rq"] == pytest.approx(288 / 3 * 2 * R**4)
    assert r.bilan["vol_jour_fut_pct"] == round(100 * math.sqrt(2 * R * R), 3)


def test_jours_volumes_exacts_et_contexte(gold):
    construire(BARRES_5M, gold, JOUR)
    construire(JOURS, gold, JOUR)
    (j,) = lire(gold, "jours")
    # 1 440 × 0,7 additionnés en DOUBLE donnent 1007.9999999999999 : l'addition passe par DECIMAL
    assert (j["fut_volume"], j["fut_volume_achat"], j["fut_volume_vente"]) == (1440.0, 1008.0, 432.0)
    assert j["fut_delta"] == 576.0 and j["fut_nb_trades"] == 2880 and type(j["fut_nb_trades"]) is int
    assert (j["fut_open"], j["fut_high"], j["fut_close"]) == (100.0, 101.0, 100.0)
    assert j["fut_notionnel"] == 144_005.0 and j["fut_vwap"] == pytest.approx(144_005 / 1440)
    assert (j["oi_ouverture"], j["oi_cloture"]) == (80_000.0, 81_439.0)
    assert j["fut_minutes_completes"] == 1440 and j["minutes_sans_mark"] == 0


def test_jours_base_en_points_de_base_sur_les_trades(gold):
    construire(BARRES_5M, gold, JOUR)
    construire(JOURS, gold, JOUR)
    (j,) = lire(gold, "jours")
    # vwap futures 0,02 au-dessus de l'index : 2 points de base à 100, 1,98 pendant les 5 minutes à 101.
    # Le mark price (index + 10, soit 1 000 points de base) n'intervient pas
    attendu = (1435 * 2 + 5 * 0.02 / 101 * 10_000) / 1440
    assert j["base_bps"] == pytest.approx(attendu) and j["base_nb_minutes"] == 1440
    assert "base_moyenne" not in j


def test_jours_funding_moyen_et_trois_reglements(gold):
    construire(BARRES_5M, gold, JOUR)
    construire(JOURS, gold, JOUR)
    (j,) = lire(gold, "jours")
    assert j["funding_moyen"] == pytest.approx(0.0002)
    assert j["funding_regle"] == pytest.approx(0.0001 + 0.0002 + 0.0003)  # 07:59, 15:59, 23:59
    assert j["nb_reglements"] == 3


def test_jours_reglement_sans_mark_price_compte_et_non_invente(gold):
    publier_1m(gold, JOUR, sans_mark=frozenset({959}))  # 15:59 : connexion coupée juste avant 16:00
    construire(BARRES_5M, gold, JOUR)
    construire(JOURS, gold, JOUR)
    (j,) = lire(gold, "jours")
    assert j["nb_reglements"] == 2 and j["funding_regle"] == pytest.approx(0.0001 + 0.0003)


def test_trades_completes_additionnes_par_bloc_et_par_jour(gold):
    publier_1m(gold, JOUR, completees=frozenset({61, 62, 900}))  # deux minutes du bloc 01:00, une à 15:00
    construire(BARRES_5M, gold, JOUR)
    construire(JOURS, gold, JOUR)
    blocs = lire(gold, "barres_5m")
    (j,) = lire(gold, "jours")
    assert blocs[12]["fut_trades_completes"] == 2 and blocs[180]["fut_trades_completes"] == 1
    assert j["fut_trades_completes"] == 3 and type(j["fut_trades_completes"]) is int


def test_jours_semi_variance_nulle_et_non_inconnue(gold):
    publier_1m(gold, JOUR)  # prix plat : aucun rendement négatif, mais des rendements valides
    construire(BARRES_5M, gold, JOUR)
    construire(JOURS, gold, JOUR)
    (j,) = lire(gold, "jours")
    assert (j["fut_rv"], j["fut_rs_neg"], j["fut_rs_pos"]) == (0.0, 0.0, 0.0)


def test_bout_en_bout_depuis_silver(tmp_path, silver):  # noqa: F811
    gold = tmp_path / "gold"
    assert run_gold.executer(silver, gold, JOUR, jours=0) == run_gold.OK
    blocs = lire(gold, "barres_5m")
    (j,) = lire(gold, "jours")
    # le Silver de test est clairsemé : ce test vérifie le schéma réel et l'orchestration, pas les rendements
    assert len(blocs) == 288 and j["fut_nb_rendements"] == sum(b["fut_rendement"] is not None for b in blocs)
    assert j["fut_trades_manquants"] == 5 and j["fut_minutes_completes"] == 1436
    assert j["weekend"] is True  # le 6 décembre 2026 est un samedi
    assert run_gold.executer(silver, gold, JOUR, jours=0) == run_gold.OK  # tout à jour : rien ne change


def test_derivees_pas_pretes_si_le_jour_cible_manque(tmp_path):
    assert run_gold.executer(tmp_path / "silver", tmp_path / "gold", JOUR, jours=0) == run_gold.PAS_PRET


def test_origine_du_jour_propagee(gold):
    construire(BARRES_5M, gold, JOUR)
    construire(JOURS, gold, JOUR)
    assert {x["origine"] for x in lire(gold, "barres_5m")} == {"collecte"}
    assert [x["origine"] for x in lire(gold, "jours")] == ["collecte"]
