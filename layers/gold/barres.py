"""Gold `barres_1m` : une ligne par symbole et par minute UTC, toutes sources Silver alignées.

Socle de faits neutres : aucune idée de trading ici, seulement des agrégats et leur couverture.
Les variables de recherche (normalisées, décalées) viendront à un étage au-dessus.

Règles :
- grille complète : 1 440 minutes par symbole, même vides. Un trou reste visible ;
- couverture exacte des trades : les identifiants d'aggTrade se suivent sans trou. Une minute
  est complète si aucun trou d'identifiant ne la chevauche. Complète et sans trade = 0 trade
  (le marché était calme) ; incomplète et sans trade = NULL (on ne sait pas) ;
- bords du jour : la continuité avec la veille et le lendemain est vérifiée avec leurs Silver.
  Absents, les bords sont « inconnus », et la barre sera reconstruite quand ils arriveront ;
- calcul exact en DECIMAL, stockage en DOUBLE, une seule conversion, à la fin ;
- `disponible_a` : la plus tardive des réceptions en direct de la minute. Une barre n'est utilisable
  dans un backtest qu'à partir de greatest(minute + 60 s, disponible_a). Les trades récupérés après
  coup (API REST ou archives publiques) n'y comptent pas : `*_trades_completes` dit combien il y en a ;
- filiation : le manifeste garde l'empreinte de chaque partition Silver lue. Si l'une change
  (complément, nouvelle règle, bord arrivé), la barre est reconstruite ;
- liquidations : Binance n'envoie que la dernière liquidation de chaque seconde. `liq_secondes_*`
  (saturation) est exact ; `liq_quantite_vue_*` est la quantité vue, presque exacte quand la
  saturation est faible et seulement une borne basse pendant une cascade ;
- `base` = mark price - index : la formule du mark price contient le funding et a changé dans le
  temps (Binance). Pour la recherche, préférer la base calculée sur les trades (`jours.base_bps`) ;
- `origine` : `collecte` (jour reçu en direct, trous éventuellement comblés) ou `historique` (jour jamais
  collecté, importé d'une archive mensuelle : manifeste Silver `origine` = archive). Une propriété du jour,
  pas du trade : l'import ne touche jamais un jour collecté ;
- jours d'historique : seules les trades futures existent. Les autres tables absentes donnent des colonnes
  NULL, jamais des zéros : marché spot « incomplet », 0 mesure de mark price, liquidations inconnues.
  `*_trades_completes` (trades récupérés après un trou d'un jour collecté) y vaut NULL : la question ne se
  pose pas. `disponible_a` est NULL (aucune réception directe) : la barre vaut à la fin de sa minute, comme
  toute barre sans réception directe (`greatest(minute + 60 s, disponible_a)`).
"""

import shutil
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime, timedelta
from enum import Enum
from pathlib import Path

import duckdb

from layers.gold.calendrier import PLAGES, VERSION_TZDATA, calendrier_jour
from layers.publication import ecrire_manifeste, invalider, lire_manifeste, publier
from layers.silver.archive import ORIGINE
from layers.silver.pret import PasPret
from layers.silver.tables import TABLES

# À incrémenter quand une règle de ce module change : toutes les barres seront reconstruites.
VERSION_BARRES = 5  # 2 : trades_manquants en entier ; 3 : notionnel additif, liq_quantite_vue_* ;
#                    4 : trades_completes (complément REST), disponible_a sur les seules réceptions directes ;
#                    5 : `origine`, jours d'historique (futures seules, tables absentes = NULL)

TABLE = "barres_1m"
MINUTE_MS = 60_000
TABLES_DU_JOUR = (
    "futures.trade", "spot.trade", "futures.markprice", "futures.open-interest", "futures.liquidation", "spot.kline",
)
TABLES_DE_BORD = ("futures.trade", "spot.trade")  # continuité des identifiants avec la veille et le lendemain
MARCHES_TRADES = {"fut": "futures.trade", "spot": "spot.trade"}


class Statut(Enum):
    CONSTRUIT = "construit"
    A_JOUR = "déjà à jour"


@dataclass(frozen=True)
class Bilan:
    lignes: int
    minutes_completes_fut: int
    minutes_completes_spot: int
    trades_manquants_fut: int  # trous mesurés à l'intérieur du jour ; les bords inconnus n'y sont pas
    trades_manquants_spot: int
    minutes_sans_mark: int
    minutes_kline_comparables: int
    minutes_kline_concordantes: int  # volume spot recalculé = volume de la bougie Binance, au décimal près
    trades_completes_fut: int = 0  # récupérés par l'API REST : présents, mais pas reçus en direct
    trades_completes_spot: int = 0


@dataclass(frozen=True)
class Resultat:
    dossier: Path
    statut: Statut
    bilan: Bilan


def dossier_gold(gold_dir: Path, jour: date) -> Path:
    return gold_dir / TABLE / f"date={jour.isoformat()}"


def _partition(silver_dir: Path, table: str, jour: date) -> tuple[Path, dict] | None:
    """Fichier Silver et son manifeste, seulement si la partition est publiée (manifeste écrit en dernier)."""
    dossier = silver_dir / table / f"date={jour.isoformat()}"
    manifeste = lire_manifeste(dossier)
    fichier = dossier / f"silver-{jour.isoformat()}.parquet"
    if manifeste is None or not fichier.exists():
        return None
    return fichier, manifeste


def _entrees(silver_dir: Path, jour: date) -> tuple[dict[str, Path | None], dict[str, Path | None], list[dict], bool]:
    """Partitions lues : celles du jour (obligatoires, sauf les jours d'historique) et les bords (facultatifs)."""
    du_jour: dict[str, Path | None] = {}
    bords: dict[str, Path | None] = {}
    trace: list[dict] = []
    futures = _partition(silver_dir, "futures.trade", jour)
    historique = futures is not None and futures[1].get("origine") == ORIGINE
    for table in TABLES_DU_JOUR:
        trouve = _partition(silver_dir, table, jour)
        if trouve is None:
            if not historique:
                raise PasPret(f"Silver {table} du {jour} pas encore publié")
            du_jour[table] = None  # jamais collectée ce jour-là : colonnes NULL
            trace.append({"table": table, "jour": jour.isoformat(), "absente": True})
            continue
        du_jour[table] = trouve[0]
        trace.append({"table": table, "jour": jour.isoformat(), "version": trouve[1].get("version"),
                      "empreinte": trouve[1].get("empreinte")})
    for table in TABLES_DE_BORD:
        for nom, j in (("veille", jour - timedelta(days=1)), ("lendemain", jour + timedelta(days=1))):
            trouve = _partition(silver_dir, table, j)
            bords[f"{table}:{nom}"] = trouve[0] if trouve else None
            if trouve:
                trace.append({"table": table, "jour": j.isoformat(), "version": trouve[1].get("version"),
                              "empreinte": trouve[1].get("empreinte")})
    return du_jour, bords, trace, historique


def _sql(chemin: Path) -> str:
    return "'" + str(chemin).replace("'", "''") + "'"


_TYPES = {str: "VARCHAR", int: "BIGINT", bool: "BOOLEAN"}


def _lire(fichier: Path | None, table: str) -> str:
    """`read_parquet` du fichier, ou une table vide du même schéma Silver (jour d'historique)."""
    if fichier is not None:
        return f"read_parquet({_sql(fichier)})"
    definition = TABLES[table.split(".", 1)[1]]
    types = {c: _TYPES[t] for c, t in definition.colonnes.items()} | dict(definition.types)
    types["received_at"] = "BIGINT"
    if definition.sources is not None:
        types["source"] = "VARCHAR"
    colonnes = ", ".join(f'CAST(NULL AS {t}) AS "{c}"' for c, t in types.items())
    return f"(SELECT {colonnes} WHERE false)"


def _bornes(jour: date) -> tuple[int, int]:
    debut = int(datetime(jour.year, jour.month, jour.day, tzinfo=UTC).timestamp() * 1000)
    return debut, debut + 24 * 60 * MINUTE_MS


def _trades(con: duckdb.DuckDBPyConnection, p: str, table: str, fichier: Path | None, veille: Path | None,
            lendemain: Path | None, debut: int, fin: int) -> None:
    """Agrégats par minute et couverture d'un marché. Crée la table `{p}_barres`."""
    lecture = _lire(fichier, table)
    colonnes = {c[0] for c in con.execute(f"DESCRIBE SELECT * FROM {lecture}").fetchall()}
    source = "source" if "source" in colonnes else "'direct'"  # Silver trade v1 : tout venait du flux
    con.execute(
        f"""
        CREATE TABLE {p}_t AS
        SELECT symbol, trade_id, trade_time, aggressor_side, received_at, quantity, {source} AS source,
               CAST(price AS DECIMAL(38,8)) AS px,
               CAST(quantity AS DECIMAL(38,10)) AS q10   -- pour le produit prix × quantité, sans dépassement
        FROM {lecture}
        """
    )
    # Bords : dernier trade de la veille, premier du lendemain. Absent = bord inconnu, à -∞ ou +∞.
    vide = "SELECT NULL::VARCHAR AS symbol, NULL::BIGINT AS trade_id, NULL::BIGINT AS trade_time WHERE false"
    avant = (f"SELECT symbol, max(trade_id) AS trade_id, arg_max(trade_time, trade_id) AS trade_time "
             f"FROM read_parquet({_sql(veille)}) GROUP BY symbol") if veille else vide
    apres = (f"SELECT symbol, min(trade_id) AS trade_id, arg_min(trade_time, trade_id) AS trade_time "
             f"FROM read_parquet({_sql(lendemain)}) GROUP BY symbol") if lendemain else vide
    con.execute(
        f"""
        CREATE TABLE {p}_trous AS
        WITH suite AS (
            SELECT symbol, trade_id, trade_time FROM {p}_t
            UNION ALL SELECT * FROM ({avant})
            UNION ALL SELECT * FROM ({apres})
        ),
        voisins AS (
            SELECT symbol, trade_id, trade_time,
                   lag(trade_id) OVER w AS id_prec, lag(trade_time) OVER w AS t_prec
            FROM suite WINDOW w AS (PARTITION BY symbol ORDER BY trade_id)
        ),
        symboles AS (SELECT DISTINCT symbol FROM {p}_t)
        SELECT symbol, t_prec, trade_time AS t_suiv, trade_id - id_prec - 1 AS manquants
        FROM voisins WHERE id_prec IS NOT NULL AND trade_id - id_prec > 1
        UNION ALL   -- veille inconnue : on ne sait pas ce qui précède le premier trade du jour
        SELECT symbol, {debut - 1}, (SELECT min(trade_time) FROM {p}_t t WHERE t.symbol = s.symbol), NULL
        FROM symboles s WHERE symbol NOT IN (SELECT symbol FROM ({avant}))
        UNION ALL   -- lendemain inconnu : on ne sait pas ce qui suit le dernier trade du jour
        SELECT symbol, (SELECT max(trade_time) FROM {p}_t t WHERE t.symbol = s.symbol), {fin}, NULL
        FROM symboles s WHERE symbol NOT IN (SELECT symbol FROM ({apres}))
        """
    )
    con.execute(
        f"""
        CREATE TABLE {p}_barres AS
        WITH agg AS (
            SELECT symbol, trade_time - trade_time % {MINUTE_MS} AS minute,
                   arg_min(px, trade_id) AS open, max(px) AS high, min(px) AS low, arg_max(px, trade_id) AS close,
                   sum(quantity) AS volume,
                   coalesce(sum(quantity) FILTER (aggressor_side = 'buy'), 0) AS volume_achat,
                   coalesce(sum(quantity) FILTER (aggressor_side = 'sell'), 0) AS volume_vente,
                   count(*) AS nb_trades,
                   sum(px * q10) AS notionnel,   -- additif : le vwap d'un bloc = Σ notionnel / Σ volume
                   sum(px * q10) / sum(q10) AS vwap,
                   count(*) FILTER (source <> 'direct') AS nb_completes,   -- API REST ou archives
                   max(received_at) FILTER (source = 'direct') AS recu_max   -- le complément arrive après coup
            FROM {p}_t GROUP BY ALL
        ),
        couverture AS (
            SELECT g.symbol, g.minute,
                   count(tr.symbol) AS nb_trous,
                   sum(tr.manquants) FILTER (tr.t_suiv - tr.t_suiv % {MINUTE_MS} = g.minute) AS manquants
            FROM grille g
            LEFT JOIN {p}_trous tr
              ON tr.symbol = g.symbol AND g.minute <= tr.t_suiv AND g.minute + {MINUTE_MS} > tr.t_prec
            GROUP BY ALL
        )
        SELECT c.symbol, c.minute, c.nb_trous = 0 AS complet,
               CAST(coalesce(c.manquants, 0) AS BIGINT) AS trades_manquants,  -- sum() donne un HUGEINT
               a.open, a.high, a.low, a.close, a.vwap, a.recu_max,
               -- complète et sans trade : un vrai zéro ; incomplète et sans trade : inconnu
               CASE WHEN a.symbol IS NOT NULL THEN a.volume WHEN c.nb_trous = 0 THEN 0 END AS volume,
               CASE WHEN a.symbol IS NOT NULL THEN a.volume_achat WHEN c.nb_trous = 0 THEN 0 END AS volume_achat,
               CASE WHEN a.symbol IS NOT NULL THEN a.volume_vente WHEN c.nb_trous = 0 THEN 0 END AS volume_vente,
               CASE WHEN a.symbol IS NOT NULL THEN a.nb_trades WHEN c.nb_trous = 0 THEN 0 END AS nb_trades,
               CASE WHEN a.symbol IS NOT NULL THEN a.notionnel WHEN c.nb_trous = 0 THEN 0 END AS notionnel,
               CASE WHEN a.symbol IS NOT NULL THEN a.nb_completes WHEN c.nb_trous = 0 THEN 0 END AS trades_completes
        FROM couverture c LEFT JOIN agg a USING (symbol, minute)
        """
    )
    if fichier is None:  # marché jamais collecté ce jour-là : inconnu, pas « complet et sans trade »
        con.execute(
            f"UPDATE {p}_barres SET complet = false, trades_manquants = NULL, volume = NULL, volume_achat = NULL, "
            f"volume_vente = NULL, nb_trades = NULL, notionnel = NULL, trades_completes = NULL"
        )


def _assembler(con: duckdb.DuckDBPyConnection, du_jour: dict[str, Path | None], bords: dict[str, Path | None],
               jour: date, historique: bool = False) -> None:
    debut, fin = _bornes(jour)
    con.register("calendrier_arrow", calendrier_jour(jour))
    con.execute("CREATE TABLE calendrier AS SELECT * FROM calendrier_arrow")
    con.execute(
        f"""
        CREATE TABLE grille AS
        SELECT s.symbol, c.minute FROM calendrier c,
        (SELECT DISTINCT symbol FROM read_parquet([{', '.join(_sql(f) for f in du_jour.values() if f)}],
                                                   union_by_name = true)) s
        """
    )
    for p, table in MARCHES_TRADES.items():
        _trades(con, p, table, du_jour[table], bords[f"{table}:veille"], bords[f"{table}:lendemain"], debut, fin)

    def par_minute(colonne_temps: str) -> str:
        return f"{colonne_temps} - {colonne_temps} % {MINUTE_MS}"

    con.execute(
        f"""
        CREATE TABLE mark AS
        SELECT symbol, {par_minute('event_time')} AS minute,
               arg_max(mark_price, event_time) AS mark_price, arg_max(index_price, event_time) AS index_price,
               arg_max(funding_rate, event_time) AS funding_rate,
               arg_max(next_funding_time, event_time) AS next_funding_time,
               count(*) AS nb_mesures, max(received_at) AS recu_max
        FROM {_lire(du_jour['futures.markprice'], 'futures.markprice')} GROUP BY ALL
        """
    )
    con.execute(
        f"""
        CREATE TABLE oi AS
        SELECT symbol, {par_minute('event_time')} AS minute,
               arg_max(open_interest, event_time) AS open_interest, count(*) AS nb_mesures,
               max(received_at) AS recu_max
        FROM {_lire(du_jour['futures.open-interest'], 'futures.open-interest')} GROUP BY ALL
        """
    )
    con.execute(
        f"""
        CREATE TABLE liq AS
        SELECT symbol, {par_minute('trade_time')} AS minute,
               count(DISTINCT trade_time // 1000) FILTER (order_side = 'sell') AS secondes_vente,
               count(DISTINCT trade_time // 1000) FILTER (order_side = 'buy') AS secondes_achat,
               coalesce(sum(quantity) FILTER (order_side = 'sell'), 0) AS quantite_vente,
               coalesce(sum(quantity) FILTER (order_side = 'buy'), 0) AS quantite_achat,
               max(received_at) AS recu_max
        FROM {_lire(du_jour['futures.liquidation'], 'futures.liquidation')} GROUP BY ALL
        """
    )
    con.execute(
        f"""
        CREATE TABLE kline AS
        SELECT symbol, open_time AS minute, volume, is_closed
        FROM {_lire(du_jour['spot.kline'], 'spot.kline')} WHERE interval = '1m'
        """
    )
    sessions = ", ".join(f"cal.{p.colonne}" for p in PLAGES)

    origine = "historique" if historique else "collecte"

    def completes(alias: str) -> str:  # récupérés après un trou : sans objet un jour jamais collecté
        return "CAST(NULL AS BIGINT)" if historique else f"{alias}.trades_completes"
    con.execute(
        f"""
        CREATE TABLE barres AS
        SELECT g.symbol, g.minute, '{origine}' AS origine,
            CAST(f.open AS DOUBLE) AS fut_open, CAST(f.high AS DOUBLE) AS fut_high,
            CAST(f.low AS DOUBLE) AS fut_low, CAST(f.close AS DOUBLE) AS fut_close,
            CAST(f.vwap AS DOUBLE) AS fut_vwap, CAST(f.notionnel AS DOUBLE) AS fut_notionnel,
            CAST(f.volume AS DOUBLE) AS fut_volume, CAST(f.volume_achat AS DOUBLE) AS fut_volume_achat,
            CAST(f.volume_vente AS DOUBLE) AS fut_volume_vente,
            CAST(f.volume_achat - f.volume_vente AS DOUBLE) AS fut_delta,
            f.nb_trades AS fut_nb_trades, f.trades_manquants AS fut_trades_manquants, f.complet AS fut_complet,
            {completes("f")} AS fut_trades_completes,
            CAST(s.open AS DOUBLE) AS spot_open, CAST(s.high AS DOUBLE) AS spot_high,
            CAST(s.low AS DOUBLE) AS spot_low, CAST(s.close AS DOUBLE) AS spot_close,
            CAST(s.vwap AS DOUBLE) AS spot_vwap, CAST(s.notionnel AS DOUBLE) AS spot_notionnel,
            CAST(s.volume AS DOUBLE) AS spot_volume, CAST(s.volume_achat AS DOUBLE) AS spot_volume_achat,
            CAST(s.volume_vente AS DOUBLE) AS spot_volume_vente,
            CAST(s.volume_achat - s.volume_vente AS DOUBLE) AS spot_delta,
            s.nb_trades AS spot_nb_trades, s.trades_manquants AS spot_trades_manquants, s.complet AS spot_complet,
            {completes("s")} AS spot_trades_completes,
            CAST(k.volume AS DOUBLE) AS spot_volume_kline,
            -- comparaison exacte, en DECIMAL, avant toute conversion
            CASE WHEN s.complet AND k.is_closed THEN s.volume = k.volume END AS spot_kline_concorde,
            CAST(m.mark_price AS DOUBLE) AS mark_price, CAST(m.index_price AS DOUBLE) AS index_price,
            CAST(m.mark_price - m.index_price AS DOUBLE) AS base,
            CAST(m.funding_rate AS DOUBLE) AS funding_rate,
            (m.next_funding_time - (g.minute + {MINUTE_MS})) / {MINUTE_MS} AS minutes_avant_funding,
            coalesce(m.nb_mesures, 0) AS mark_nb_mesures,
            CAST(o.open_interest AS DOUBLE) AS open_interest, coalesce(o.nb_mesures, 0) AS oi_nb_mesures,
            -- liquidations : 0 seulement si la connexion était vivante (le mark price arrive par la même)
            CASE WHEN l.symbol IS NOT NULL THEN l.secondes_vente WHEN m.nb_mesures > 0 THEN 0 END AS liq_secondes_vente,
            CASE WHEN l.symbol IS NOT NULL THEN l.secondes_achat WHEN m.nb_mesures > 0 THEN 0 END AS liq_secondes_achat,
            CAST(CASE WHEN l.symbol IS NOT NULL THEN l.quantite_vente WHEN m.nb_mesures > 0 THEN 0 END AS DOUBLE)
                AS liq_quantite_vue_vente,
            CAST(CASE WHEN l.symbol IS NOT NULL THEN l.quantite_achat WHEN m.nb_mesures > 0 THEN 0 END AS DOUBLE)
                AS liq_quantite_vue_achat,
            cal.weekend, {sessions},
            greatest(f.recu_max, s.recu_max, m.recu_max, o.recu_max, l.recu_max) AS disponible_a
        FROM grille g
        JOIN calendrier cal ON cal.minute = g.minute
        LEFT JOIN fut_barres f ON f.symbol = g.symbol AND f.minute = g.minute
        LEFT JOIN spot_barres s ON s.symbol = g.symbol AND s.minute = g.minute
        LEFT JOIN kline k ON k.symbol = g.symbol AND k.minute = g.minute
        LEFT JOIN mark m ON m.symbol = g.symbol AND m.minute = g.minute
        LEFT JOIN oi o ON o.symbol = g.symbol AND o.minute = g.minute
        LEFT JOIN liq l ON l.symbol = g.symbol AND l.minute = g.minute
        """
    )


def _bilan(con: duckdb.DuckDBPyConnection) -> Bilan:
    (lignes, fut, spot, manq_fut, manq_spot, sans_mark, comparables, concordantes, comp_fut, comp_spot) = con.execute(
        """
        SELECT count(*), count(*) FILTER (fut_complet), count(*) FILTER (spot_complet),
               coalesce(sum(fut_trades_manquants), 0), coalesce(sum(spot_trades_manquants), 0),
               count(*) FILTER (mark_nb_mesures = 0),
               count(spot_kline_concorde), count(*) FILTER (spot_kline_concorde),
               coalesce(sum(fut_trades_completes), 0), coalesce(sum(spot_trades_completes), 0)
        FROM barres
        """
    ).fetchone()
    return Bilan(lignes, fut, spot, int(manq_fut), int(manq_spot), sans_mark, comparables, concordantes,
                 int(comp_fut), int(comp_spot))


def construire_barres(
    silver_dir: Path,
    gold_dir: Path,
    jour: date,
    commit: str = "inconnu",
    memoire_duckdb: str = "500MB",
    threads_duckdb: int = 2,
) -> Resultat:
    """Construit ou vérifie Gold barres_1m du jour. Lève `PasPret` si une partition Silver du jour manque."""
    du_jour, bords, trace, historique = _entrees(silver_dir, jour)
    dossier = dossier_gold(gold_dir, jour)
    final = dossier / f"barres-{jour.isoformat()}.parquet"
    cle = {"version": VERSION_BARRES, "tzdata": VERSION_TZDATA, "entrees": trace}

    ancien = lire_manifeste(dossier)
    if ancien and {k: ancien.get(k) for k in cle} == cle and final.exists():
        return Resultat(dossier, Statut.A_JOUR, Bilan(**ancien["bilan"]))

    travail = dossier / ".travail"
    shutil.rmtree(travail, ignore_errors=True)
    travail.mkdir(parents=True)
    try:
        con = duckdb.connect(
            str(travail / "travail.duckdb"),
            config={"memory_limit": memoire_duckdb, "threads": threads_duckdb, "temp_directory": str(travail / "tmp")},
        )
        try:
            _assembler(con, du_jour, bords, jour, historique)
            bilan = _bilan(con)
            con.execute(
                f"COPY (SELECT * FROM barres ORDER BY symbol, minute) "
                f"TO {_sql(travail / 'barres.parquet')} (FORMAT parquet, COMPRESSION zstd)"
            )
        finally:
            con.close()
        invalider(dossier)
        publier(travail / "barres.parquet", final)
        ecrire_manifeste(dossier, travail, {"table": TABLE, "jour": jour.isoformat(), **cle,
                                            "commit": commit, "bilan": asdict(bilan)})
    finally:
        shutil.rmtree(travail, ignore_errors=True)
    return Resultat(dossier, Statut.CONSTRUIT, bilan)
