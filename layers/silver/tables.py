"""Définitions des tables Silver : ce qui distingue une table d'une autre, et rien d'autre.

Une définition est une donnée, pas du code : le moteur la lit comme le Normalizer lit
NORMALIZERS. Ajouter une table = ajouter une définition, sans toucher au moteur.

Les expressions SQL (`validite`, `version_finale`) portent sur les colonnes déjà typées.
Elles sont écrites ici, dans le dépôt : jamais construites à partir d'une donnée reçue.
"""

from collections.abc import Mapping
from dataclasses import dataclass, field

DECIMAL = "DECIMAL(38,18)"  # prix et quantités : exacts, aucun arrondi en Silver


@dataclass(frozen=True)
class DefinitionTable:
    kind: str  # type neutre, comme dans les topics : "trade", "kline"
    version: int  # à incrémenter quand une règle ou la normalisation de ce type change
    contrat: Mapping[str, type]  # colonnes du contrat v1, dans l'ordre, avec leur type Python
    types: Mapping[str, str]  # colonnes converties en Silver -> type DuckDB
    temps_metier: str  # colonne qui décide de la partition du jour
    cle: tuple[str, ...]  # identité d'une ligne, en plus de exchange, market et symbol
    validite: str  # condition SQL d'une ligne exploitable
    version_finale: str = "true"  # condition SQL d'une version définitive (bougie clôturée)
    nullables: frozenset[str] = field(default_factory=frozenset)
    # Types d'enveloppe lus et leur source. None : le seul type `kind`, sans colonne `source`.
    sources: Mapping[str, str] | None = None
    # Colonnes du contrat qui décrivent la livraison, pas la donnée : hors de l'empreinte de contenu
    hors_contenu: frozenset[str] = field(default_factory=frozenset)
    # Colonnes que Silver garde en plus du contrat v1 (Kafka). Le contrat ne change pas : c'est le
    # normaliseur Silver (NORMALIZERS_SILVER) qui les ajoute, depuis le même payload.
    en_plus: Mapping[str, type] = field(default_factory=dict)

    @property
    def kinds(self) -> Mapping[str, str | None]:
        return self.sources if self.sources is not None else {self.kind: None}

    @property
    def colonnes(self) -> Mapping[str, type]:
        """Colonnes normalisées d'une ligne Silver : le contrat, puis les colonnes en plus."""
        return {**self.contrat, **self.en_plus}


TRADE = DefinitionTable(
    kind="trade",
    # 2 : colonne `source` (direct = flux WebSocket, rest = complément des trous par l'API REST)
    # 3 : `premier_trade` et `dernier_trade`, la plage des trades élémentaires de l'agrégat (f…l). Le flux
    #     peut omettre un trade élémentaire que l'archive contient (concordance du 13/12) : la plage le prouve.
    version=3,
    contrat={
        "exchange": str,
        "market": str,
        "symbol": str,
        "trade_id": str,
        "price": str,
        "quantity": str,
        "aggressor_side": str,
        "trade_time": int,
        "event_time": int,
    },
    types={"trade_id": "BIGINT", "price": DECIMAL, "quantity": DECIMAL},
    temps_metier="trade_time",
    cle=("trade_id",),
    validite="price > 0 AND quantity > 0 AND aggressor_side IN ('buy', 'sell')",
    # Un trade lu par l'API REST n'a pas d'heure d'événement : seul le flux en donne une
    nullables=frozenset({"event_time"}),
    # Ajouter une source ne change pas les partitions existantes (mêmes entrées, même sortie) : pas de
    # nouvelle version. Une partition qui reçoit un complément est reconstruite par ses entrées.
    sources={"trade": "direct", "trade-rest": "rest", "trade-archive": "archive"},
    # Le même trade reçu par le flux et par l'API ne diffère que par event_time : ce n'est pas une divergence.
    # À égalité, le classement garde le flux (event_time renseigné) puis la première réception.
    hors_contenu=frozenset({"event_time"}),
    en_plus={"premier_trade": int, "dernier_trade": int},
)

_MONTANTS_KLINE = (
    "open", "high", "low", "close", "volume", "quote_volume", "taker_buy_volume", "taker_buy_quote_volume",
)

KLINE = DefinitionTable(
    kind="kline",
    version=1,
    contrat={
        "exchange": str,
        "market": str,
        "symbol": str,
        "interval": str,
        "open_time": int,
        "close_time": int,
        **{montant: str for montant in _MONTANTS_KLINE},
        "nb_trades": int,
        "is_closed": bool,
        "event_time": int,
    },
    types={montant: DECIMAL for montant in _MONTANTS_KLINE},
    temps_metier="open_time",
    cle=("interval", "open_time"),
    validite=(
        "low > 0 AND low <= least(open, close) AND high >= greatest(open, close)"
        " AND volume >= 0 AND quote_volume >= 0"
        " AND taker_buy_volume >= 0 AND taker_buy_volume <= volume"
        " AND taker_buy_quote_volume >= 0 AND taker_buy_quote_volume <= quote_volume"
        " AND nb_trades >= 0 AND close_time > open_time"
    ),
    # Binance renvoie la bougie en cours toutes les 2 s environ : seule la clôturée fait foi
    version_finale="is_closed",
)

MARKPRICE = DefinitionTable(
    kind="markprice",
    version=1,
    contrat={
        "exchange": str,
        "market": str,
        "symbol": str,
        "mark_price": str,
        "index_price": str,
        "estimated_settle_price": str,
        "funding_rate": str,
        "next_funding_time": int,
        "event_time": int,
    },
    types={c: DECIMAL for c in ("mark_price", "index_price", "estimated_settle_price", "funding_rate")},
    temps_metier="event_time",
    cle=("event_time",),  # aucun identifiant : un message par seconde, daté par Binance
    # Contrôle de bon sens, pas une règle métier : un taux de financement de 100 % est une donnée corrompue
    validite="mark_price > 0 AND index_price > 0 AND estimated_settle_price >= 0 AND abs(funding_rate) < 1",
)

LIQUIDATION = DefinitionTable(
    kind="liquidation",
    version=1,
    contrat={
        "exchange": str,
        "market": str,
        "symbol": str,
        "order_side": str,
        "price": str,
        "average_price": str,
        "quantity": str,
        "filled_quantity": str,
        "status": str,
        "trade_time": int,
        "event_time": int,
    },
    types={c: DECIMAL for c in ("price", "average_price", "quantity", "filled_quantity")},
    temps_metier="trade_time",
    # Aucun identifiant d'ordre dans le flux public : l'ordre est reconnu à son sens, son heure,
    # son prix et sa quantité. Un même ordre revu avec un autre statut est une divergence.
    cle=("order_side", "trade_time", "price", "quantity"),
    validite=(
        "order_side IN ('buy', 'sell') AND price > 0 AND quantity > 0 AND average_price >= 0"
        " AND filled_quantity >= 0 AND filled_quantity <= quantity"
    ),
)

OPEN_INTEREST = DefinitionTable(
    kind="open-interest",
    version=1,
    contrat={"exchange": str, "market": str, "symbol": str, "open_interest": str, "event_time": int},
    types={"open_interest": DECIMAL},
    temps_metier="event_time",
    # Interrogé toutes les 10 s : deux appels peuvent renvoyer la même mesure, même `time`
    cle=("event_time",),
    validite="open_interest >= 0",
)

TABLES: dict[str, DefinitionTable] = {t.kind: t for t in (TRADE, KLINE, MARKPRICE, LIQUIDATION, OPEN_INTEREST)}
