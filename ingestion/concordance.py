"""Concordance du direct et des archives : chaque trade de Silver comparé à l'archive publique du même jour.

Hypothèse vérifiée : le flux WebSocket et les archives data.binance.vision décrivent les mêmes trades.
Sans elle, mélanger un historique d'archives (2021-2026) et la collecte en direct dans un même modèle
n'a pas de sens.

Par jour : trades de l'archive, de Silver, communs, divergents (prix, quantité, sens ou heure différents),
présents seulement dans l'archive (trous du direct, ou heures d'avant le début de la collecte), et
seulement dans Silver (ne devrait jamais arriver).

Seuils, fixés avant de regarder : divergents = 0 et seulement Silver = 0. Sinon, code de sortie 1.

Version 2 (13/12) : la première hypothèse (« flux = archive ») est infirmée. 3 trades sur 118 millions
avaient une quantité plus petite dans le flux, parce que l'archive agrège un trade élémentaire de plus
(plage f…l plus large) que le flux n'a jamais envoyé. Hypothèse déclarée avant de la tester, sur les jours
à partir du 12/12 : le flux est un sous-ensemble de l'archive. Un écart est « inclus » si prix, heure et
sens sont identiques, la quantité de l'archive au moins égale, et sa plage f…l contient celle du flux.
Seuil : écarts non inclus = 0 et seulement Silver = 0. Il faut Silver `trade` v3 (plage f…l).

Usage :
    python -m ingestion.concordance --silver-dir /silver --transit /transit --depuis 2026-11-01 --jusqu 2026-12-11
"""

import argparse
import logging
import sys
from dataclasses import asdict, dataclass
from datetime import date, timedelta
from pathlib import Path


from exchanges.binance.archives import ArchiveBinance
from ingestion.complement import connexion, silver_publie

logger = logging.getLogger(__name__)

OK, ECART = 0, 1


@dataclass(frozen=True)
class Concordance:
    jour: date
    archive: int
    silver: int
    communs: int
    divergents: int
    seulement_archive: int
    seulement_silver: int
    communs_completes: int  # communs que Silver tient d'un complément (REST ou archive), pas du flux
    divergents_inclus: int = 0  # trade élémentaire en plus dans l'archive : le flux en est un sous-ensemble

    @property
    def divergents_autres(self) -> int:
        return self.divergents - self.divergents_inclus

    @property
    def conforme(self) -> bool:
        return self.divergents_autres == 0 and self.seulement_silver == 0


def _sql(chemin: Path) -> str:
    return "'" + str(chemin).replace("'", "''") + "'"


def comparer(silver_dir: Path, archive: ArchiveBinance, marche: str, symbol: str, jour: date) -> Concordance | None:
    """Compare Silver(jour) à l'archive du jour. None si l'un des deux manque."""
    fichier_silver = silver_publie(silver_dir, marche, jour)
    zip_ = archive.fichier(marche, symbol, jour) if fichier_silver else None
    if zip_ is None:
        return None
    csv = archive.transit / f"concordance-{marche}-{jour.isoformat()}.csv"
    try:
        with csv.open("w", encoding="utf-8") as f:
            for ligne in archive.lignes(zip_):
                f.write(",".join(ligne.split(",")[:7]) + "\n")  # le spot a une 8e colonne, inutile ici
        con = connexion(archive.transit)  # mêmes bornes que le complément : 400 Mo, débordement sur le disque
        try:
            colonnes = {c[0] for c in con.execute(
                f"DESCRIBE SELECT * FROM read_parquet({_sql(fichier_silver)})").fetchall()}
            source = "source" if "source" in colonnes else "'direct'"
            if "premier_trade" not in colonnes:
                logger.warning("%s : Silver sans plage f…l (avant la v3), aucun écart ne peut être prouvé inclus", jour)
            avec_plage = "premier_trade" in colonnes
            plage = ("premier_trade, dernier_trade" if avec_plage
                     else "CAST(NULL AS BIGINT) AS premier_trade, CAST(NULL AS BIGINT) AS dernier_trade")
            ecart_plage = ("OR a.f IS DISTINCT FROM s.premier_trade OR a.l IS DISTINCT FROM s.dernier_trade"
                           if avec_plage else "")
            ligne = con.execute(
                f"""
                WITH a AS (
                    SELECT a AS id, CAST(p AS DECIMAL(38,18)) AS p, CAST(q AS DECIMAL(38,18)) AS q, f, l,
                           CASE WHEN t > 100000000000000 THEN t // 1000 ELSE t END AS t, lower(m) = 'true' AS vendeur
                    FROM read_csv({_sql(csv)}, header = false,
                                  columns = {{'a': 'BIGINT', 'p': 'VARCHAR', 'q': 'VARCHAR', 'f': 'BIGINT',
                                             'l': 'BIGINT', 't': 'BIGINT', 'm': 'VARCHAR'}})
                ),
                s AS (
                    SELECT trade_id AS id, price AS p, quantity AS q, trade_time AS t, {plage},
                           aggressor_side = 'sell' AS vendeur, {source} AS source
                    FROM read_parquet({_sql(fichier_silver)}) WHERE symbol = ?
                )
                SELECT count(a.id), count(s.id),
                       count(*) FILTER (a.id IS NOT NULL AND s.id IS NOT NULL),
                       count(*) FILTER (commun AND ecart),
                       count(*) FILTER (s.id IS NULL), count(*) FILTER (a.id IS NULL),
                       count(*) FILTER (commun AND s.source <> 'direct'),
                       count(*) FILTER (commun AND ecart AND a.p = s.p AND a.t = s.t AND a.vendeur = s.vendeur
                                        AND a.q >= s.q AND a.f <= s.premier_trade AND a.l >= s.dernier_trade)
                FROM a FULL OUTER JOIN s USING (id),
                LATERAL (SELECT a.id IS NOT NULL AND s.id IS NOT NULL AS commun,
                                a.p <> s.p OR a.q <> s.q OR a.t <> s.t OR a.vendeur <> s.vendeur {ecart_plage}
                                AS ecart)
                """,
                [symbol],
            ).fetchall()[0]
        finally:
            con.close()
    finally:
        csv.unlink(missing_ok=True)
    return Concordance(jour, *(int(x) for x in ligne))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--silver-dir", type=Path, required=True)
    parser.add_argument("--transit", type=Path, required=True)
    parser.add_argument("--depuis", type=date.fromisoformat, required=True)
    parser.add_argument("--jusqu", type=date.fromisoformat, required=True)
    parser.add_argument("--marche", default="futures")
    parser.add_argument("--symbol", default="BTCUSDT")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    archive = ArchiveBinance(args.transit)
    resultats: list[Concordance] = []
    try:
        jour = args.depuis
        while jour <= args.jusqu:
            c = comparer(args.silver_dir, archive, args.marche, args.symbol, jour)
            if c is None:
                logging.info("%s : Silver ou archive absent, ignoré", jour)
            else:
                resultats.append(c)
                logging.info("%s %s : %s", "conforme" if c.conforme else "ÉCART", jour,
                             ", ".join(f"{k} {v}" for k, v in asdict(c).items() if k != "jour")
                             + f", divergents_autres {c.divergents_autres}")
            archive.fermer()  # un jour à la fois sur le disque
            jour += timedelta(days=1)
    finally:
        archive.fermer()
    ecarts = [c for c in resultats if not c.conforme]
    logging.info("concordance : %d jour(s) comparés, %d trade(s) communs, %d divergent(s) dont %d inclus et %d "
                 "autres, %d seulement dans Silver, %d seulement dans l'archive ; %d jour(s) en écart", len(resultats),
                 sum(c.communs for c in resultats), sum(c.divergents for c in resultats),
                 sum(c.divergents_inclus for c in resultats), sum(c.divergents_autres for c in resultats),
                 sum(c.seulement_silver for c in resultats), sum(c.seulement_archive for c in resultats), len(ecarts))
    return ECART if ecarts else OK


if __name__ == "__main__":
    sys.exit(main())
