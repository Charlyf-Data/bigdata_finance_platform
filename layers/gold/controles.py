"""Contrôles des hypothèses de Gold : chaque choix de conception est confronté aux données.

Pourquoi : une décision prise sur une intuition (« la quantité de liquidations vue est fiable quand
la saturation est faible », « 5 minutes suffisent ») doit pouvoir être infirmée par les données.
Chaque contrôle énonce son hypothèse, sa mesure et son seuil de décision. Les seuils sont écrits ici,
versionnés dans Git, AVANT de regarder les résultats : on ne les ajuste jamais après coup.

Les contrôles lisent tout le Gold publié, ou une période (`--depuis`, `--jusqu`). Plus l'historique
grandit, plus les conclusions sont solides ; lancés période par période (une année, un régime de
marché), ils montrent si une hypothèse tient partout ou seulement par endroits.

Verdicts : confirmée, infirmée, pas assez de données. Un rapport est un constat, pas une alerte :
le code de sortie est toujours 0.

Usage :
    python -m layers.gold.controles --gold-dir /gold [--depuis 2026-11-01] [--jusqu 2026-12-31] [--sortie rapport.json]
"""

import argparse
import json
import math
import sys
from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime
from enum import Enum
from pathlib import Path

import duckdb

from layers.gold.moteur import fichier_publie

# Seuils de décision, fixés avant de regarder les données
SEUILS = {
    "jours_min": 20,  # en dessous, aucune conclusion
    "minutes_min_par_classe": 30,  # liquidations : effectif minimal d'une classe de saturation
    "base_correlation_equivalente": 0.95,  # au-dessus (et écart faible), les deux bases se valent
    "base_ecart_equivalent_bps": 1.0,
    "redondance_correlation": 0.8,  # au-dessus, base et funding sont redondants
    "signature_ecart_plateau": 0.10,  # écart maximal entre la RV à 5 min et le plateau 10-30 min
}
FREQUENCES_SIGNATURE = (1, 2, 3, 5, 10, 15, 30)  # minutes
PLATEAU = (10, 15, 30)
CLASSES_SATURATION = ((1, 2), (3, 10), (11, 30), (31, 60))  # secondes avec liquidation, sur 60


class Verdict(Enum):
    CONFIRMEE = "confirmée"
    INFIRMEE = "infirmée"
    INSUFFISANT = "pas assez de données"


@dataclass(frozen=True)
class Constat:
    nom: str
    hypothese: str
    verdict: Verdict
    n: int  # jours ou minutes utilisés
    mesures: dict


@dataclass(frozen=True)
class Controle:
    nom: str
    hypothese: str
    tables: tuple[str, ...]  # vues lues : `minutes` (barres_1m), `jours`
    mesurer: Callable[[duckdb.DuckDBPyConnection], tuple[Verdict, int, dict]]


def _ligne(con: duckdb.DuckDBPyConnection, sql: str) -> dict:
    curseur = con.execute(sql)
    noms = [c[0] for c in curseur.description]
    return dict(zip(noms, curseur.fetchall()[0], strict=True))


def _arrondi(v):
    if isinstance(v, float):
        return None if math.isnan(v) else float(f"{v:.6g}")
    return v


# ---------------------------------------------------------------- 1. rv et bv à la même échelle

def _rv_bv_echelle(con: duckdb.DuckDBPyConnection) -> tuple[Verdict, int, dict]:
    m = _ligne(con, """
        WITH parts AS (
            SELECT fut_nb_rendements < 288 AS a_trous,
                   greatest(fut_rv - fut_bv, 0) / fut_rv AS brute,
                   greatest(fut_rv * 288 / fut_nb_rendements - fut_bv * 288 / fut_nb_paires, 0)
                       / (fut_rv * 288 / fut_nb_rendements) AS corrigee
            FROM jours WHERE fut_rv > 0 AND fut_nb_paires > 0
        )
        SELECT count(*) AS jours, count(*) FILTER (a_trous) AS jours_a_trous,
               median(brute) AS part_saut_brute, median(corrigee) AS part_saut_corrigee,
               avg(brute - corrigee) FILTER (NOT a_trous) AS ecart_moyen_jours_complets,
               avg(brute - corrigee) FILTER (a_trous) AS ecart_moyen_jours_a_trous,
               max(brute - corrigee) AS ecart_max,
               avg(CASE WHEN brute > corrigee THEN 1.0 ELSE 0.0 END) AS part_jours_surestimes
        FROM parts
    """)
    n = m["jours"]
    if n < SEUILS["jours_min"]:
        return Verdict.INSUFFISANT, n, m
    return (Verdict.CONFIRMEE if m["part_saut_brute"] > m["part_saut_corrigee"] else Verdict.INFIRMEE), n, m


# ---------------------------------------------------------------- 2. troncature des liquidations

def _liquidations_troncature(con: duckdb.DuckDBPyConnection) -> tuple[Verdict, int, dict]:
    classes = " ".join(f"WHEN sat BETWEEN {a} AND {b} THEN '{a}-{b} s'" for a, b in CLASSES_SATURATION)
    lignes = con.execute(f"""
        WITH m AS (
            SELECT liq_secondes_vente + liq_secondes_achat AS sat,
                   liq_quantite_vue_vente + liq_quantite_vue_achat AS q,
                   open_interest - lag(open_interest) OVER w AS d_oi,
                   minute - lag(minute) OVER w AS pas
            FROM minutes WINDOW w AS (PARTITION BY symbol ORDER BY minute)
        )
        SELECT CASE {classes} END AS classe, min(sat) AS ordre, count(*) AS minutes, median(q / -d_oi) AS ratio
        FROM m WHERE sat > 0 AND d_oi < 0 AND pas = 60000
        GROUP BY classe ORDER BY ordre
    """).fetchall()
    mesures = {classe: {"minutes": nb, "ratio_vu_sur_baisse_oi": ratio} for classe, _, nb, ratio in lignes}
    n = sum(nb for _, _, nb, _ in lignes)
    ratios = [ratio for _, _, nb, ratio in lignes if nb >= SEUILS["minutes_min_par_classe"]]
    if len(ratios) < 2:
        return Verdict.INSUFFISANT, n, mesures
    decroissant = all(a > b for a, b in zip(ratios, ratios[1:]))
    return (Verdict.CONFIRMEE if decroissant else Verdict.INFIRMEE), n, mesures


# ---------------------------------------------------------------- 3. base du mark price contre base des trades

def _base_mark_contre_trades(con: duckdb.DuckDBPyConnection) -> tuple[Verdict, int, dict]:
    m = _ligne(con, """
        WITH b AS (
            SELECT minute // 86400000 AS jour, funding_rate,
                   base / index_price * 10000 AS b_mark,
                   (fut_vwap - index_price) / index_price * 10000 AS b_trades
            FROM minutes
            WHERE fut_complet AND index_price > 0 AND base IS NOT NULL AND fut_vwap IS NOT NULL
        )
        SELECT count(DISTINCT jour) AS jours, count(*) AS minutes,
               corr(b_mark, b_trades) AS correlation, avg(abs(b_mark - b_trades)) AS ecart_moyen_bps,
               corr(b_mark, funding_rate) AS correlation_mark_funding,
               corr(b_trades, funding_rate) AS correlation_trades_funding
        FROM b
    """)
    n = m["jours"]
    if n < SEUILS["jours_min"]:
        return Verdict.INSUFFISANT, n, m
    equivalentes = ((m["correlation"] or 0) >= SEUILS["base_correlation_equivalente"]
                    and m["ecart_moyen_bps"] <= SEUILS["base_ecart_equivalent_bps"])
    return (Verdict.INFIRMEE if equivalentes else Verdict.CONFIRMEE), n, m


# ---------------------------------------------------------------- 4. trois règlements de funding par jour

def _funding_reglements(con: duckdb.DuckDBPyConnection) -> tuple[Verdict, int, dict]:
    m = _ligne(con, """
        SELECT count(*) AS jours, count(*) FILTER (nb_reglements = 3) AS jours_a_trois,
               list(CAST(jour AS VARCHAR) || ' : ' || nb_reglements ORDER BY jour)
                   FILTER (nb_reglements <> 3)[1:20] AS jours_anormaux
        FROM jours
    """)
    n = m["jours"]
    if n == 0:
        return Verdict.INSUFFISANT, n, m
    return (Verdict.CONFIRMEE if m["jours_a_trois"] == n else Verdict.INFIRMEE), n, m


# ---------------------------------------------------------------- 5. redondance base / funding

def _redondance_base_funding(con: duckdb.DuckDBPyConnection) -> tuple[Verdict, int, dict]:
    m = _ligne(con, """
        SELECT count(*) AS jours, corr(base_bps, funding_moyen) AS correlation
        FROM jours WHERE base_bps IS NOT NULL AND funding_moyen IS NOT NULL
    """)
    n = m["jours"]
    if n < SEUILS["jours_min"] or m["correlation"] is None:
        return Verdict.INSUFFISANT, n, m
    redondants = abs(m["correlation"]) > SEUILS["redondance_correlation"]
    return (Verdict.CONFIRMEE if redondants else Verdict.INFIRMEE), n, m


# ---------------------------------------------------------------- 6. courbe de signature de la variance réalisée

def _signature_rv(con: duckdb.DuckDBPyConnection) -> tuple[Verdict, int, dict]:
    frequences = ", ".join(str(k) for k in FREQUENCES_SIGNATURE)
    lignes = con.execute(f"""
        WITH k AS (SELECT unnest([{frequences}]) AS k),
        p AS (
            SELECT symbol, minute // 86400000 AS jour, (minute % 86400000) // 60000 AS i, fut_close
            FROM minutes WHERE fut_complet AND fut_close IS NOT NULL
        ),
        g AS (
            SELECT k.k, p.symbol, p.jour, p.i,
                   ln(p.fut_close / lag(p.fut_close) OVER w) AS r, lag(p.i) OVER w AS i_prec
            FROM p JOIN k ON p.i % k.k = 0
            WINDOW w AS (PARTITION BY k.k, p.symbol, p.jour ORDER BY p.i)
        ),
        d AS (   -- un jour compte s'il a au moins 90 % de ses rendements ; ramené à un jour plein
            SELECT k, symbol, jour, sum(r * r) * (1440 // k - 1) / count(*) AS rv_jour
            FROM g WHERE i_prec = i - k GROUP BY k, symbol, jour
            HAVING count(*) >= 0.9 * (1440 // k - 1)
        )
        SELECT k, count(*) AS jours, avg(rv_jour) AS rv_moyenne FROM d GROUP BY k ORDER BY k
    """).fetchall()
    rv = {k: moyenne for k, _, moyenne in lignes}
    jours = {k: nb for k, nb, _ in lignes}
    n = jours.get(5, 0)
    mesures: dict = {f"{k} min": {"jours": jours[k], "vol_jour_pct": 100 * math.sqrt(rv[k])} for k in rv}
    if n < SEUILS["jours_min"] or any(k not in rv for k in PLATEAU):
        return Verdict.INSUFFISANT, n, mesures
    plateau = sum(rv[k] for k in PLATEAU) / len(PLATEAU)
    for k in rv:
        mesures[f"{k} min"]["rapport_au_plateau"] = rv[k] / plateau
    ecart = abs(rv[5] / plateau - 1)
    return (Verdict.CONFIRMEE if ecart < SEUILS["signature_ecart_plateau"] else Verdict.INFIRMEE), n, mesures


CONTROLES = (
    Controle("rv_bv_echelle",
             "Sans mise à l'échelle, rv - bv surestime la part des sauts ; l'écart grandit les jours à trous.",
             ("jours",), _rv_bv_echelle),
    Controle("liquidations_troncature",
             "La quantité de liquidations vue sous-estime d'autant plus que la saturation est forte "
             "(une liquidation par seconde). Indice indirect : la baisse de l'OI compte aussi les fermetures "
             "volontaires.",
             ("minutes",), _liquidations_troncature),
    Controle("base_mark_contre_trades",
             "La base tirée du mark price diffère de la base calculée sur les trades : le choix de base_bps compte.",
             ("minutes",), _base_mark_contre_trades),
    Controle("funding_reglements",
             "Chaque jour montre ses trois règlements de funding (08:00, 16:00, 24:00).",
             ("jours",), _funding_reglements),
    Controle("redondance_base_funding",
             "base_bps et funding_moyen sont redondants : une seule des deux peut entrer dans le HAR.",
             ("jours",), _redondance_base_funding),
    Controle("signature_rv",
             "À 5 minutes, la variance réalisée est sur le plateau de la courbe de signature : le bruit de "
             "microstructure y est négligeable.",
             ("minutes",), _signature_rv),
)

TABLES = {"minutes": "barres_1m", "jours": "jours"}


def _partitions(gold_dir: Path, table: str, depuis: date | None, jusqu: date | None) -> list[Path]:
    fichiers = []
    for dossier in sorted((gold_dir / table).glob("date=*")):
        jour = date.fromisoformat(dossier.name.removeprefix("date="))
        if (depuis and jour < depuis) or (jusqu and jour > jusqu):
            continue
        fichier = fichier_publie(gold_dir, table, jour)
        if fichier is not None:
            fichiers.append(fichier)
    return fichiers


def executer(gold_dir: Path, depuis: date | None = None, jusqu: date | None = None,
             controles: tuple[Controle, ...] = CONTROLES) -> list[Constat]:
    con = duckdb.connect(config={"memory_limit": "1GB", "threads": 2})
    disponibles = set()
    for vue, table in TABLES.items():
        fichiers = _partitions(gold_dir, table, depuis, jusqu)
        if fichiers:
            liste = ", ".join("'" + str(f).replace("'", "''") + "'" for f in fichiers)
            con.execute(f"CREATE VIEW {vue} AS SELECT * FROM read_parquet([{liste}], union_by_name = true)")
            disponibles.add(vue)
    constats = []
    for c in controles:
        if not set(c.tables) <= disponibles:
            constats.append(Constat(c.nom, c.hypothese, Verdict.INSUFFISANT, 0, {}))
            continue
        verdict, n, mesures = c.mesurer(con)
        constats.append(Constat(c.nom, c.hypothese, verdict, n, mesures))
    con.close()
    return constats


def _propre(valeur):
    if isinstance(valeur, dict):
        return {k: _propre(v) for k, v in valeur.items()}
    if isinstance(valeur, list):
        return [_propre(v) for v in valeur]
    return _arrondi(valeur)


def rapport(constats: list[Constat], depuis: date | None, jusqu: date | None) -> dict:
    return {
        "genere_le": datetime.now(UTC).isoformat(timespec="seconds"),
        "periode": {"depuis": depuis and depuis.isoformat(), "jusqu": jusqu and jusqu.isoformat()},
        "seuils": SEUILS,
        "constats": [_propre(asdict(c) | {"verdict": c.verdict.value}) for c in constats],
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--gold-dir", type=Path, required=True)
    parser.add_argument("--depuis", type=date.fromisoformat)
    parser.add_argument("--jusqu", type=date.fromisoformat)
    parser.add_argument("--sortie", type=Path, help="fichier JSON du rapport")
    args = parser.parse_args(argv)

    r = rapport(executer(args.gold_dir, args.depuis, args.jusqu), args.depuis, args.jusqu)
    for c in r["constats"]:
        print(f"[{c['verdict']}] {c['nom']} (n = {c['n']})\n    {c['hypothese']}")
        for cle, valeur in c["mesures"].items():
            print(f"    {cle} : {valeur}")
    if args.sortie:
        args.sortie.write_text(json.dumps(r, indent=2, ensure_ascii=False), encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
