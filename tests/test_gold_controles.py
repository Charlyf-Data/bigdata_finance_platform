"""Tests des contrôles d'hypothèses de Gold : chaque contrôle doit pouvoir confirmer ET infirmer."""

import json
import math
import random
from collections.abc import Callable
from datetime import date, timedelta

import duckdb
import pyarrow as pa
import pytest

from layers.gold import controles, run_gold
from layers.gold.controles import CONTROLES, Verdict
from test_gold_barres import silver  # noqa: F401 - fixture Silver réelle, pour le test de bout en bout

PREMIER = date(2026, 11, 1)
JOUR_MS = 86_400_000
NB_JOURS = 25


def mesurer(nom: str, **vues: list[dict]) -> tuple[Verdict, int, dict]:
    con = duckdb.connect()
    for vue, lignes in vues.items():
        con.register(f"{vue}_arrow", pa.Table.from_pylist(lignes))
        con.execute(f"CREATE VIEW {vue} AS SELECT * FROM {vue}_arrow")
    controle = next(c for c in CONTROLES if c.nom == nom)
    return controle.mesurer(con)


def jour_ligne(i: int, **valeurs) -> dict:
    return {"symbol": "BTCUSDT", "jour": PREMIER + timedelta(days=i), "fut_rv": 1e-3, "fut_bv": 1e-3,
            "fut_nb_rendements": 288, "fut_nb_paires": 287, "nb_reglements": 3, "base_bps": 1.0,
            "funding_moyen": 1e-4} | valeurs


# ---------------------------------------------------------------- rv_bv_echelle

def sans_saut(i: int, n: int, paires: int) -> dict:
    """Jour sans saut : chaque terme vaut la même variance, rv a n termes et bv en a `paires`."""
    return jour_ligne(i, fut_rv=1e-3 * n / 288, fut_bv=1e-3 * paires / 288, fut_nb_rendements=n, fut_nb_paires=paires)


def test_rv_bv_la_part_des_sauts_brute_est_surestimee_et_plus_les_jours_a_trous():
    jours = [sans_saut(i, 288, 287) for i in range(20)] + [sans_saut(20 + i, 280, 272) for i in range(5)]
    verdict, n, m = mesurer("rv_bv_echelle", jours=jours)
    assert verdict is Verdict.CONFIRMEE and n == 25
    assert m["part_saut_corrigee"] == pytest.approx(0)  # aucun saut : la correction le retrouve
    assert m["ecart_moyen_jours_complets"] == pytest.approx(1 / 288)
    assert m["ecart_moyen_jours_a_trous"] > m["ecart_moyen_jours_complets"]


def test_rv_bv_pas_de_conclusion_sous_20_jours():
    verdict, n, _ = mesurer("rv_bv_echelle", jours=[sans_saut(i, 288, 287) for i in range(19)])
    assert verdict is Verdict.INSUFFISANT and n == 19


# ---------------------------------------------------------------- liquidations_troncature

def minutes_liquidations(ratios: dict[int, float]) -> list[dict]:
    """40 minutes par niveau de saturation ; l'OI baisse de 10 chaque minute, la quantité vue = ratio × 10."""
    lignes, oi, t = [], 100_000.0, 0
    for sat, ratio in ratios.items():
        for _ in range(40):
            oi -= 10
            lignes.append({"symbol": "BTCUSDT", "minute": t, "open_interest": oi, "liq_secondes_vente": sat,
                           "liq_secondes_achat": 0, "liq_quantite_vue_vente": ratio * 10, "liq_quantite_vue_achat": 0.0})
            t += 60_000
    return lignes


def test_liquidations_troncature_confirmee_si_le_ratio_baisse_avec_la_saturation():
    verdict, n, m = mesurer("liquidations_troncature", minutes=minutes_liquidations({1: 0.9, 5: 0.5, 20: 0.2, 45: 0.1}))
    assert verdict is Verdict.CONFIRMEE and n == 159  # la première minute n'a pas de précédente
    assert m["31-60 s"]["ratio_vu_sur_baisse_oi"] == pytest.approx(0.1)


def test_liquidations_troncature_infirmee_si_le_ratio_ne_baisse_pas():
    verdict, _, _ = mesurer("liquidations_troncature", minutes=minutes_liquidations({1: 0.5, 5: 0.5, 20: 0.6, 45: 0.5}))
    assert verdict is Verdict.INFIRMEE


# ---------------------------------------------------------------- base_mark_contre_trades

def minutes_base(ecart_trades: Callable[[int], float]) -> list[dict]:
    lignes = []
    for j in range(NB_JOURS):
        for i in range(0, 1440, 60):
            index = 100_000.0
            lignes.append({"symbol": "BTCUSDT", "minute": j * JOUR_MS + i * 60_000, "fut_complet": True,
                           "index_price": index, "base": index * 0.001 * (1 + i / 1440),  # 10 à 20 points de base
                           "fut_vwap": index * (1 + ecart_trades(i)), "funding_rate": 1e-4})
    return lignes


def test_base_le_choix_compte_quand_les_deux_bases_divergent():
    verdict, n, m = mesurer("base_mark_contre_trades", minutes=minutes_base(lambda i: 0.0002 * math.sin(i)))
    assert verdict is Verdict.CONFIRMEE and n == NB_JOURS and m["ecart_moyen_bps"] > 5


def test_base_equivalentes_quand_elles_se_suivent():
    verdict, _, m = mesurer("base_mark_contre_trades", minutes=minutes_base(lambda i: 0.001 * (1 + i / 1440)))
    assert verdict is Verdict.INFIRMEE and m["correlation"] == pytest.approx(1)


# ---------------------------------------------------------------- funding_reglements et redondance

def test_funding_reglements_liste_les_jours_anormaux():
    jours = [jour_ligne(i) for i in range(NB_JOURS)]
    assert mesurer("funding_reglements", jours=jours)[0] is Verdict.CONFIRMEE
    jours[3]["nb_reglements"] = 2
    verdict, _, m = mesurer("funding_reglements", jours=jours)
    assert verdict is Verdict.INFIRMEE and m["jours_anormaux"] == ["2026-11-04 : 2"]


def test_redondance_base_funding():
    hasard = random.Random(7)
    funding = [hasard.uniform(-1e-4, 3e-4) for _ in range(NB_JOURS)]
    lies = [jour_ligne(i, funding_moyen=f, base_bps=f * 1e4 + hasard.gauss(0, 0.05)) for i, f in enumerate(funding)]
    assert mesurer("redondance_base_funding", jours=lies)[0] is Verdict.CONFIRMEE
    independants = [jour_ligne(i, funding_moyen=f, base_bps=hasard.gauss(0, 1)) for i, f in enumerate(funding)]
    assert mesurer("redondance_base_funding", jours=independants)[0] is Verdict.INFIRMEE


# ---------------------------------------------------------------- signature_rv

def minutes_marche(bruit: float) -> list[dict]:
    """Marche aléatoire (vol 0,1 % par minute) ; le prix observé ajoute un bruit de microstructure."""
    hasard, lignes, efficient = random.Random(42), [], 0.0
    for j in range(NB_JOURS):
        for i in range(1440):
            efficient += hasard.gauss(0, 1e-3)
            prix = 100_000 * math.exp(efficient + hasard.gauss(0, bruit))
            lignes.append({"symbol": "BTCUSDT", "minute": j * JOUR_MS + i * 60_000, "fut_complet": True,
                           "fut_close": prix})
    return lignes


def test_signature_plateau_sans_bruit():
    verdict, n, m = mesurer("signature_rv", minutes=minutes_marche(bruit=0))
    assert verdict is Verdict.CONFIRMEE and n == NB_JOURS
    assert m["1 min"]["vol_jour_pct"] == pytest.approx(100 * math.sqrt(1439e-6), rel=0.05)


def test_signature_infirmee_quand_le_bruit_gonfle_la_rv_a_5_minutes():
    verdict, _, m = mesurer("signature_rv", minutes=minutes_marche(bruit=1e-3))
    assert verdict is Verdict.INFIRMEE
    assert m["1 min"]["rapport_au_plateau"] > m["5 min"]["rapport_au_plateau"] > 1  # la courbe de signature


# ---------------------------------------------------------------- de bout en bout, sur le vrai schéma

def test_bout_en_bout_sur_le_schema_reel(tmp_path, silver, capsys):  # noqa: F811
    gold = tmp_path / "gold"
    assert run_gold.executer(silver, gold, date(2026, 12, 6), jours=0) == run_gold.OK
    constats = controles.executer(gold)
    assert [c.nom for c in constats] == [c.nom for c in CONTROLES]
    assert {c.verdict for c in constats if c.nom != "funding_reglements"} == {Verdict.INSUFFISANT}
    sortie = tmp_path / "rapport.json"
    assert controles.main(["--gold-dir", str(gold), "--sortie", str(sortie)]) == 0
    rapport = json.loads(sortie.read_text())
    assert rapport["seuils"]["jours_min"] == 20 and len(rapport["constats"]) == len(CONTROLES)
    assert "[pas assez de données] signature_rv" in capsys.readouterr().out


def test_periode_vide_aucune_erreur(tmp_path):
    constats = controles.executer(tmp_path / "gold", depuis=date(2021, 1, 1), jusqu=date(2021, 12, 31))
    assert all(c.verdict is Verdict.INSUFFISANT and c.n == 0 for c in constats)
