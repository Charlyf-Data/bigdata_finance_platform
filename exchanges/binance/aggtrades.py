"""aggTrades Binance par plage d'identifiants, pour combler les trous du flux.

Spot : domaine « données de marché uniquement » (aucune clé, aucun compte possible), comme le
flux spot. Futures : l'API publique des perpétuels USDⓈ-M.
`fromId` est inclusif et une page fait au plus 1 000 trades : on avance de page en page.

Limite constatée le 13/12/2026 : l'API futures refuse `fromId` au-delà des 2 derniers jours
(HTTP 400, code -4166, « Search window is restricted to recent 2 days only »). L'API spot remonte
plus loin (trou du 01/11 relu le 13/12). Un trou futures plus ancien relève des archives.
"""

import json
import logging
import time
from collections.abc import Callable
from datetime import date

from common.backoff import ExponentialBackoff
from common.errors import HistoriqueIndisponible, PermanentError, RateLimited, TransientError
from exchanges.binance.rest_client import BinanceRestClient

logger = logging.getLogger(__name__)

URLS = {
    "spot": "https://data-api.binance.vision/api/v3/aggTrades",
    "futures": "https://fapi.binance.com/fapi/v1/aggTrades",
}
PAGE = 1000
FENETRE_DEPASSEE = '"code":-4166'  # futures : fromId limité aux 2 derniers jours


class BinanceAggTrades:
    """Source de trades par identifiant. Ne garde rien : chaque appel relit l'API."""

    kind = "trade-rest"

    def __init__(
        self,
        client: BinanceRestClient | None = None,
        pause: float = 0.25,
        essais: int = 5,
        dormir: Callable[[float], None] = time.sleep,
    ) -> None:
        self.client = client or BinanceRestClient()
        self.pause = pause  # entre deux pages : une page futures pèse 20 dans le quota de l'IP
        self.essais = essais
        self.dormir = dormir

    def trades(self, marche: str, symbol: str, premier: int, dernier: int, jour: date | None = None) -> list[dict]:
        """aggTrades natifs d'identifiant `premier` à `dernier` inclus, dans l'ordre. Peut en manquer :
        l'appelant vérifie la continuité."""
        resultat: list[dict] = []
        prochain = premier
        while prochain <= dernier:
            page = self._page(marche, {"symbol": symbol, "fromId": prochain, "limit": PAGE})
            if not page:
                break  # rien au-delà : l'historique de l'API ne remonte pas jusque-là
            resultat.extend(t for t in page if prochain <= t["a"] <= dernier)
            if page[-1]["a"] >= dernier or len(page) < PAGE:
                break
            prochain = page[-1]["a"] + 1
            self.dormir(self.pause)
        return resultat

    def charge_utile(self, natif: dict) -> str:
        """Payload Bronze : l'objet JSON renvoyé par l'API."""
        return json.dumps(natif, separators=(",", ":"))

    def fermer(self) -> None:
        """Rien à libérer : aucune donnée gardée entre deux appels."""

    def _page(self, marche: str, params: dict) -> list[dict]:
        backoff = ExponentialBackoff(cap=60.0)
        for essai in range(1, self.essais + 1):
            try:
                return self.client.get(URLS[marche], params)
            except PermanentError as e:
                if FENETRE_DEPASSEE in str(e).replace(" ", ""):
                    raise HistoriqueIndisponible(f"{marche} : trades trop anciens pour l'API ({e})") from e
                raise
            except RateLimited as e:
                if essai == self.essais:
                    raise
                attente = e.retry_after  # 429 ou 418 : on respecte la pause demandée par Binance
                logger.warning("quota de l'API atteint : pause de %.0f s", attente)
            except TransientError as e:
                if essai == self.essais:
                    raise
                attente = backoff.next_delay()
                logger.warning("API indisponible (%s) : nouvel essai dans %.1f s", e, attente)
            self.dormir(attente)
        raise TransientError(f"API toujours indisponible après {self.essais} essais")  # essais < 1
