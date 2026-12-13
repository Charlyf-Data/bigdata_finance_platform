"""Concordance du direct et des archives : chaque trade de Silver comparé à l'archive publique du même jour.

Hypothèse vérifiée : le flux WebSocket et les archives data.binance.vision décrivent les mêmes trades.
Sans elle, mélanger un historique d'archives (2021-2026) et la collecte en direct dans un même modèle
n'a pas de sens.

Par jour : trades de l'archive, de Silver, communs, divergents (prix, quantité, sens ou heure différents),
présents seulement dans l'archive (trous du direct, ou heures d'avant le début de la collecte), et
seulement dans Silver (ne devrait jamais arriver).

Seuils, fixés avant de regarder : divergents = 0 et seulement Silver = 0. Sinon, code de sortie 1.

Usage :
    python -m ingestion.concordance --silver-dir /silver --transit /transit --depuis 2026-11-01 --jusqu 2026-12-11
"""

import argparse
import logging
import sys
from dataclasses import asdict, dataclass
from datetime import date, timedelta
from pathlib import Path

import duckdb

from exchanges.binance.archives import ArchiveBinance
from ingestion.complement import silver_publie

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

    @property
    def conforme(self) -> bool:
        return self.divergents == 0 and self.seulement_silver == 0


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
        con = duckdb.connect(config={"memory_limit": "1GB", "threads": 2,
                                     "temp_directory": str(archive.transit / "duckdb")})
        try:
            colonnes = {c[0] for c in con.execute(
                f"DESCRIBE SELECT * FROM read_parquet({_sql(fichier_silver)})").fetchall()}
            source = "source" if "source" in colonnes else "'direct'"
            ligne = con.execute(
                f"""
                WITH a AS (
                    SELECT a AS id, CAST(p AS DECIMAL(38,18)) AS p, CAST(q AS DECIMAL(38,18)) AS q,
                           CASE WHEN t > 100000000000000 THEN t // 1000 ELSE t END AS t, lower(m) = 'true' AS vendeur
                    FROM read_csv({_sql(csv)}, header = false,
                                  columns = {{'a': 'BIGINT', 'p': 'VARCHAR', 'q': 'VARCHAR', 'f': 'BIGINT',
                                             'l': 'BIGINT', 't': 'BIGINT', 'm': 'VARCHAR'}})
                ),
                s AS (
                    SELECT trade_id AS id, price AS p, quantity AS q, trade_time AS t,
                           aggressor_side = 'sell' AS vendeur, {source} AS source
                    FROM read_parquet({_sql(fichier_silver)}) WHERE symbol = ?
                )
                SELECT count(a.id), count(s.id),
                       count(*) FILTER (a.id IS NOT NULL AND s.id IS NOT NULL),
                       count(*) FILTER (a.id IS NOT NULL AND s.id IS NOT NULL
                                        AND (a.p <> s.p OR a.q <> s.q OR a.t <> s.t OR a.vendeur <> s.vendeur)),
                       count(*) FILTER (s.id IS NULL), count(*) FILTER (a.id IS NULL),
                       count(*) FILTER (a.id IS NOT NULL AND s.id IS NOT NULL AND s.source <> 'direct')
                FROM a FULL OUTER JOIN s USING (id)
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
                             ", ".join(f"{k} {v}" for k, v in asdict(c).items() if k != "jour"))
            archive.fermer()  # un jour à la fois sur le disque
            jour += timedelta(days=1)
    finally:
        archive.fermer()
    ecarts = [c for c in resultats if not c.conforme]
    logging.info("concordance : %d jour(s) comparés, %d trade(s) communs, %d divergent(s), %d seulement dans "
                 "Silver, %d seulement dans l'archive ; %d jour(s) en écart", len(resultats),
                 sum(c.communs for c in resultats), sum(c.divergents for c in resultats),
                 sum(c.seulement_silver for c in resultats), sum(c.seulement_archive for c in resultats), len(ecarts))
    return ECART if ecarts else OK


if __name__ == "__main__":
    sys.exit(main())
