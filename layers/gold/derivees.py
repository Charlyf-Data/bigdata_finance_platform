"""Tables Gold dérivées de `barres_1m` : `barres_5m` (rendements) puis `jours` (variance réalisée).

Faits neutres seulement : aucune moyenne glissante, aucun paramètre de recherche. Les termes HAR
(moyennes sur 7 et 30 jours), le seuil de validité d'un jour et l'extrapolation des rendements
manquants se décident à l'étage `variables`, après le pré-enregistrement.

Règles communes :
- une seule source de couverture : `barres_1m`. Un bloc de 5 minutes est complet si ses 5 minutes le sont ;
- rendement = ln(close / close précédent), NULL si l'un des deux blocs est incomplet ou sans trade ;
- le premier rendement du jour (00:00-00:05) se calcule avec le dernier bloc de la veille (bord) ;
- volumes additionnés en DECIMAL puis stockés en DOUBLE, comme `barres_1m` ;
- vwap = Σ notionnel / Σ volume : on additionne les composantes, jamais des moyennes ;
- chaque hypothèse derrière ces choix est vérifiée sur les données par `layers.gold.controles`.
"""

from datetime import UTC, date, datetime

from layers.gold.moteur import DefinitionGold, Entree

BLOC_MS = 5 * 60_000
MARCHES = ("fut", "spot")


def _debut_ms(jour: date) -> int:
    return int(datetime(jour.year, jour.month, jour.day, tzinfo=UTC).timestamp() * 1000)


def _somme(colonne: str) -> str:
    """Somme exacte de volumes stockés en DOUBLE : retour en DECIMAL, addition, une seule conversion."""
    return f"CAST(sum(CAST({colonne} AS DECIMAL(38,10))) AS DOUBLE)"


def _prix(m: str, temps: str) -> str:
    """Ouverture, plus haut, plus bas, clôture d'un marché : premières et dernières minutes avec des trades."""
    return (f"arg_min({m}_open, {temps}) FILTER ({m}_open IS NOT NULL) AS {m}_open, "
            f"max({m}_high) AS {m}_high, min({m}_low) AS {m}_low, "
            f"arg_max({m}_close, {temps}) FILTER ({m}_close IS NOT NULL) AS {m}_close")


def _flux(m: str) -> str:
    """Volumes, delta et compteurs de trades d'un marché."""
    return (f"{_somme(f'{m}_volume')} AS {m}_volume, {_somme(f'{m}_notionnel')} AS {m}_notionnel, "
            f"CAST(sum(CAST({m}_notionnel AS DECIMAL(38,10))) / nullif(sum(CAST({m}_volume AS DECIMAL(38,10))), 0) "
            f"AS DOUBLE) AS {m}_vwap, "
            f"{_somme(f'{m}_volume_achat')} AS {m}_volume_achat, "
            f"{_somme(f'{m}_volume_vente')} AS {m}_volume_vente, {_somme(f'{m}_delta')} AS {m}_delta, "
            f"CAST(sum({m}_nb_trades) AS BIGINT) AS {m}_nb_trades, "
            f"CAST(sum({m}_trades_manquants) AS BIGINT) AS {m}_trades_manquants, "
            f"CAST(sum({m}_trades_completes) AS BIGINT) AS {m}_trades_completes")


# ---------------------------------------------------------------- barres_5m

def _requete_barres_5m(jour: date) -> str:
    debut = _debut_ms(jour)
    blocs = ", ".join(
        f"{_prix(m, 'minute')}, {_flux(m)}, bool_and({m}_complet) AND count(*) = 5 AS {m}_complet" for m in MARCHES
    )
    rendements = ", ".join(
        f"""CASE WHEN {m}_complet AND lag({m}_complet) OVER w AND lag(bloc) OVER w = bloc - {BLOC_MS}
                 THEN ln({m}_close / lag({m}_close) OVER w) END AS {m}_rendement"""
        for m in MARCHES
    )
    return f"""
        WITH minutes AS (
            SELECT * FROM jour
            UNION ALL BY NAME
            SELECT * FROM veille WHERE minute >= {debut - BLOC_MS}   -- le dernier bloc de la veille, pour le bord
        ),
        blocs AS (
            SELECT symbol, minute - minute % {BLOC_MS} AS bloc, {blocs},
                   arg_max(mark_price, minute) FILTER (mark_price IS NOT NULL) AS mark_price,
                   arg_max(open_interest, minute) FILTER (open_interest IS NOT NULL) AS open_interest,
                   CAST(sum(liq_secondes_vente) AS BIGINT) AS liq_secondes_vente,
                   CAST(sum(liq_secondes_achat) AS BIGINT) AS liq_secondes_achat,
                   max(disponible_a) AS disponible_a,
                   any_value(origine) AS origine   -- un bloc tient dans un jour : une seule origine
            FROM minutes GROUP BY ALL
        ),
        avec_rendements AS (
            SELECT *, {rendements}
            FROM blocs WINDOW w AS (PARTITION BY symbol ORDER BY bloc)
        )
        SELECT * FROM avec_rendements WHERE bloc >= {debut}
    """


BARRES_5M = DefinitionGold(
    table="barres_5m",
    version=3,  # 2 : trades_completes ; 3 : origine (collecte ou historique)
    entrees=(Entree("jour", "barres_1m"), Entree("veille", "barres_1m", decalage=-1, obligatoire=False)),
    requete=_requete_barres_5m,
    bilan="""
        SELECT count(*) AS blocs,
               count(*) FILTER (fut_complet) AS blocs_complets_fut,
               count(*) FILTER (spot_complet) AS blocs_complets_spot,
               count(fut_rendement) AS rendements_fut,
               count(spot_rendement) AS rendements_spot
        FROM sortie
    """,
    ordre="symbol, bloc",
)


# ---------------------------------------------------------------- jours

def _variance(m: str) -> str:
    """Estimateurs du jour sur les rendements 5 min valides. n = nombre de rendements, gardé pour extrapoler plus tard.

    rv = Σ r² ; rs_neg / rs_pos = Σ r² des rendements négatifs / positifs (semi-variances) ;
    bv = π/2 · Σ |r_t|·|r_t-1| sur les paires consécutives valides (variation bipuissance : ignore les sauts) ;
    rq = n/3 · Σ r⁴ (quarticité réalisée : précision de la mesure de rv).

    Sommes brutes : rv et bv ne se comparent pas directement. rv a n termes, bv en a nb_paires (287 un
    jour plein), et un rendement manquant retire 1 terme à rv mais 2 à bv. Avant tout calcul de saut
    (rv - bv), ramener les deux au même nombre de termes : rv · 288 / n et bv · 288 / nb_paires
    (c'est la correction n / (n - 1) habituelle de la bipuissance ; contrôle `rv_bv_echelle`).
    """
    r, p = f"{m}_r", f"{m}_r_prec"
    avec_rendement = f"count({r}) > 0"
    return (f"count({r}) AS {m}_nb_rendements, "
            f"sum({r} * {r}) AS {m}_rv, "
            f"CASE WHEN {avec_rendement} THEN coalesce(sum({r} * {r}) FILTER ({r} < 0), 0) END AS {m}_rs_neg, "
            f"CASE WHEN {avec_rendement} THEN coalesce(sum({r} * {r}) FILTER ({r} > 0), 0) END AS {m}_rs_pos, "
            f"pi() / 2 * sum(abs({r} * {p})) AS {m}_bv, "
            f"count({r} * {p}) AS {m}_nb_paires, "
            f"count({r}) / 3 * sum({r} * {r} * {r} * {r}) AS {m}_rq")


def _requete_jours(jour: date) -> str:
    contexte = ", ".join(
        f"{_prix(m, 'minute')}, {_flux(m)}, count(*) FILTER ({m}_complet) AS {m}_minutes_completes" for m in MARCHES
    )
    rendements = ", ".join(f"{m}_rendement AS {m}_r, lag({m}_rendement) OVER w AS {m}_r_prec" for m in MARCHES)
    variances = ", ".join(_variance(m) for m in MARCHES)
    return f"""
        WITH contexte AS (
            SELECT symbol, {contexte},
                   count(spot_kline_concorde) AS minutes_kline_comparables,
                   count(*) FILTER (spot_kline_concorde) AS minutes_kline_concordantes,
                   arg_max(mark_price, minute) FILTER (mark_price IS NOT NULL) AS mark_cloture,
                   arg_max(index_price, minute) FILTER (index_price IS NOT NULL) AS index_cloture,
                   -- base calculée sur nos trades, en points de base : indépendante de la formule du mark price
                   avg((minutes.fut_vwap - minutes.index_price) / minutes.index_price * 10000)
                       FILTER (minutes.fut_complet AND minutes.index_price > 0) AS base_bps,
                   count(minutes.fut_vwap) FILTER (minutes.fut_complet AND minutes.index_price > 0) AS base_nb_minutes,
                   -- funding : moyenne du taux estimé (jauge du levier) et taux des règlements de 08:00, 16:00, 24:00
                   avg(funding_rate) AS funding_moyen,
                   sum(funding_rate) FILTER (minutes_avant_funding = 0) AS funding_regle,
                   count(funding_rate) FILTER (minutes_avant_funding = 0) AS nb_reglements,
                   arg_min(open_interest, minute) FILTER (open_interest IS NOT NULL) AS oi_ouverture,
                   arg_max(open_interest, minute) FILTER (open_interest IS NOT NULL) AS oi_cloture,
                   CAST(sum(liq_secondes_vente) AS BIGINT) AS liq_secondes_vente,
                   CAST(sum(liq_secondes_achat) AS BIGINT) AS liq_secondes_achat,
                   {_somme('liq_quantite_vue_vente')} AS liq_quantite_vue_vente,
                   {_somme('liq_quantite_vue_achat')} AS liq_quantite_vue_achat,
                   count(*) FILTER (mark_nb_mesures = 0) AS minutes_sans_mark,
                   bool_or(weekend) AS weekend,
                   max(disponible_a) AS disponible_a,
                   any_value(origine) AS origine
            FROM minutes GROUP BY symbol
        ),
        rendements AS (
            SELECT symbol, {rendements} FROM blocs WINDOW w AS (PARTITION BY symbol ORDER BY bloc)
        ),
        variances AS (SELECT symbol, {variances} FROM rendements GROUP BY symbol)
        SELECT DATE '{jour.isoformat()}' AS jour, c.*, v.* EXCLUDE (symbol)
        FROM contexte c LEFT JOIN variances v USING (symbol)
    """


JOURS = DefinitionGold(
    table="jours",
    version=3,  # 2 : trades_completes ; 3 : origine (collecte ou historique)
    entrees=(Entree("minutes", "barres_1m"), Entree("blocs", "barres_5m")),
    requete=_requete_jours,
    bilan="""
        SELECT count(*) AS symboles,
               CAST(sum(fut_nb_rendements) AS BIGINT) AS rendements_fut,
               CAST(sum(spot_nb_rendements) AS BIGINT) AS rendements_spot,
               round(100 * sqrt(max(fut_rv)), 3) AS vol_jour_fut_pct,
               round(100 * sqrt(max(spot_rv)), 3) AS vol_jour_spot_pct
        FROM sortie
    """,
    ordre="symbol",
)

# Ordre de construction : chaque table lit les précédentes
DERIVEES = (BARRES_5M, JOURS)
