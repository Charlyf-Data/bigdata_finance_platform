"""Contrôles qualité spécifiques à Binance, branchés sur la porte générique.

Seul ce module connaît le format du payload Binance stocké dans le Bronze.
"""

from collections.abc import Sequence

import duckdb

from quality.continuite import trouver_ruptures_carnet, trouver_trous
from quality.porte import Controle


def trades_manquants(con: duckdb.DuckDBPyConnection, source: str) -> dict[str, int]:
    """aggTrade : l'identifiant `a` augmente de 1 en 1 par symbole."""
    vue = (
        "(SELECT symbol, CAST(payload ->> '$.a' AS BIGINT) AS trade_id, "
        "CAST(payload ->> '$.T' AS BIGINT) AS trade_time "
        f"FROM {source} WHERE kind = 'trade')"
    )
    return {"trade(s) manquant(s)": sum(t.manquants for t in trouver_trous(con, vue))}


def ruptures_carnet_futures(con: duckdb.DuckDBPyConnection, source: str) -> dict[str, int]:
    """Diff depth futures : chaque `pu` doit égaler le `u` précédent (le spot n'a pas de `pu`)."""
    vue = (
        "(SELECT symbol, CAST(payload ->> '$.u' AS BIGINT) AS u, "
        "CAST(payload ->> '$.pu' AS BIGINT) AS pu, "
        "CAST(payload ->> '$.E' AS BIGINT) AS event_time "
        f"FROM {source} WHERE kind = 'depth' AND market = 'futures')"
    )
    return {"rupture(s) de carnet": len(trouver_ruptures_carnet(con, vue))}


# Type neutre -> contrôles. La porte ne connaît que ce dictionnaire.
CONTROLES: dict[str, Sequence[Controle]] = {
    "trade": (trades_manquants,),
    "depth": (ruptures_carnet_futures,),
}

# Silence normal maximal par type, en millisecondes : au-delà, la couverture du jour est signalée.
# Cadences Binance pour BTCUSDT : trades et carnet en continu, mark price chaque seconde,
# klines mises à jour toutes les 2 s, open interest interrogé toutes les 10 s, snapshot du
# carnet toutes les 5 min. Liquidations absentes : des heures sans liquidation sont normales.
SEUILS_SILENCE_MS: dict[str, int] = {
    "trade": 2 * 60_000,
    "booktop": 2 * 60_000,
    "depth": 2 * 60_000,
    "markprice": 2 * 60_000,
    "kline": 2 * 60_000,
    "open-interest": 5 * 60_000,
    "depth-snapshot": 15 * 60_000,
}
