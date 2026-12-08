"""Silver des trades : chaque trade une seule fois, typé, rangé par son heure d'échange.

Chemin : Bronze raw (D et D+1) -> même normalisation qu'en direct -> règles Silver.

Garanties :
- source de vérité : on relit le raw archivé, jamais le cache v1 (local, purgé à 7 jours) ;
- streaming : le rejeu tient au plus `taille_lot` lignes en mémoire, le tri se fait sur disque ;
- temps métier : la partition est le jour de `trade_time`, pas celui de la réception ;
- déterministe : entre doublons on garde l'`event_time` le plus récent, puis la première
  réception, puis le plus petit hash de contenu. Deux exécutions donnent le même fichier ;
- comptable : lus = illisibles + hors fenêtre + invalides + doublons + écrits, sinon on
  ne publie rien ;
- atomique : fichier temporaire caché, fsync, renommage. Le manifeste est écrit en
  dernier : une partition sans manifeste valide sera reconstruite ;
- idempotent : mêmes entrées et même version des règles = rien à faire.
"""

import json
import os
import shutil
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime, timedelta
from enum import Enum
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from common.errors import InvalidMessage
from layers.silver.pret import entrees_raw

# À incrémenter quand une règle de ce module ou la normalisation des trades change :
# toutes les partitions encore reconstructibles le seront à la prochaine exécution.
VERSION_SILVER = 1

KIND = "trade"
COLONNES_RAW = ["kind", "market", "symbol", "received_at", "payload"]
_TEXTE = ("exchange", "market", "symbol", "trade_id", "price", "quantity", "aggressor_side")
_ENTIERS = ("trade_time", "event_time")

# Sortie du rejeu : le contrat v1 d'un trade, plus l'heure de réception de l'enveloppe.
SCHEMA_REJEU = pa.schema(
    [(c, pa.string()) for c in _TEXTE] + [(c, pa.int64()) for c in (*_ENTIERS, "received_at")]
)

Normaliser = Callable[[dict, str, str], dict]


@dataclass(frozen=True)
class Bilan:
    """Où est passée chaque ligne lue. `divergences` est une alerte, pas une catégorie."""

    lus: int
    illisibles: int  # normalisation impossible (JSON, champ manquant, mauvais type)
    hors_fenetre: int  # trade d'un autre jour : il appartient à une autre partition
    invalides: int  # prix ou quantité <= 0, identifiant ou sens inexploitable
    doublons: int
    ecrits: int
    divergences: int  # même identifiant, contenu différent : attendu 0

    @property
    def equilibre(self) -> bool:
        return self.lus == self.illisibles + self.hors_fenetre + self.invalides + self.doublons + self.ecrits


class Statut(Enum):
    CONSTRUIT = "construit"
    A_JOUR = "déjà à jour"


@dataclass(frozen=True)
class Resultat:
    dossier: Path
    statut: Statut
    bilan: Bilan


def dossier_silver(silver_dir: Path, marche: str, jour: date) -> Path:
    return silver_dir / f"{marche}.{KIND}" / f"date={jour.isoformat()}"


def _description(fichiers: Sequence[Path]) -> list[dict]:
    return [{"nom": f"{f.parent.parent.name}/{f.parent.name}/{f.name}", "octets": f.stat().st_size} for f in fichiers]


def _lire_manifeste(dossier: Path) -> dict | None:
    try:
        return json.loads((dossier / "_manifeste.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def _fsync(chemin: Path) -> None:
    fd = os.open(chemin, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _publier(temporaire: Path, final: Path) -> None:
    _fsync(temporaire)
    os.replace(temporaire, final)  # atomique sur un même système de fichiers
    _fsync(final.parent)


def _conforme(record: dict) -> bool:
    return all(isinstance(record[c], str) for c in _TEXTE) and all(type(record[c]) is int for c in _ENTIERS)


def _rejouer(fichiers: Sequence[Path], normaliser: Normaliser, cible: Path, taille_lot: int) -> tuple[int, int]:
    """Normalise les enveloppes par lots vers un Parquet de travail. Renvoie (lus, illisibles)."""
    lus = illisibles = 0
    with pq.ParquetWriter(cible, SCHEMA_REJEU, compression="zstd") as writer:
        for fichier in fichiers:
            for lot in pq.ParquetFile(fichier).iter_batches(batch_size=taille_lot, columns=COLONNES_RAW):
                lignes = []
                for enveloppe in lot.to_pylist():
                    if enveloppe["kind"] != KIND:
                        continue
                    lus += 1
                    try:
                        record = normaliser(json.loads(enveloppe["payload"]), enveloppe["market"], enveloppe["symbol"])
                        if not _conforme(record):
                            raise InvalidMessage("type de champ inattendu")
                    except (InvalidMessage, ValueError, TypeError, KeyError):
                        illisibles += 1  # la ligne reste dans le raw : rien n'est perdu
                        continue
                    lignes.append({**record, "received_at": enveloppe["received_at"]})
                if lignes:
                    writer.write_table(pa.Table.from_pylist(lignes, schema=SCHEMA_REJEU))
    return lus, illisibles


def _sql(chemin: Path) -> str:
    return "'" + str(chemin).replace("'", "''") + "'"


def _appliquer_regles(
    con: duckdb.DuckDBPyConnection, rejeu: Path, jour: date, sortie: Path, rejets: Path
) -> tuple[int, int, int, int, int, int]:
    """Fenêtre, validité, dédoublonnage. Renvoie (hors fenêtre, invalides, doublons, écrits, divergences, empreinte)."""
    debut = int(datetime(jour.year, jour.month, jour.day, tzinfo=UTC).timestamp() * 1000)
    fin = debut + int(timedelta(days=1).total_seconds() * 1000)
    con.execute(
        f"""
        CREATE TABLE etapes AS
        SELECT *,
            TRY_CAST(trade_id AS BIGINT) AS id,
            TRY_CAST(price AS DECIMAL(38,18)) AS prix,
            TRY_CAST(quantity AS DECIMAL(38,18)) AS quantite,
            trade_time >= {debut} AND trade_time < {fin} AS dans_fenetre,
            md5(concat_ws('|', exchange, market, symbol, trade_id, price, quantity,
                          aggressor_side, trade_time, event_time)) AS contenu
        FROM read_parquet({_sql(rejeu)})
        """
    )
    con.execute(
        """
        CREATE TABLE classes AS
        SELECT *,
            coalesce(id IS NOT NULL AND prix > 0 AND quantite > 0
                     AND aggressor_side IN ('buy', 'sell'), false) AS valide
        FROM etapes
        """
    )
    con.execute(
        """
        CREATE TABLE ranges AS
        SELECT *,
            row_number() OVER (
                PARTITION BY exchange, market, symbol, id
                ORDER BY event_time DESC, received_at ASC NULLS LAST, contenu
            ) AS rang
        FROM classes WHERE dans_fenetre AND valide
        """
    )
    hors_fenetre, invalides = con.execute(
        "SELECT count(*) FILTER (NOT dans_fenetre), count(*) FILTER (dans_fenetre AND NOT valide) FROM classes"
    ).fetchone()
    doublons, ecrits = con.execute("SELECT count(*) FILTER (rang > 1), count(*) FILTER (rang = 1) FROM ranges").fetchone()
    (divergences,) = con.execute(
        """
        SELECT count(*) FROM (
            SELECT 1 FROM ranges GROUP BY exchange, market, symbol, id HAVING count(DISTINCT contenu) > 1
        )
        """
    ).fetchone()
    # Empreinte du contenu écrit : indépendante de l'ordre des lignes et de la version de DuckDB
    (empreinte,) = con.execute(
        "SELECT coalesce(sum(CAST(md5_number_lower(contenu || '|' || coalesce(received_at::VARCHAR, '')) AS HUGEINT)), 0) "
        "FROM ranges WHERE rang = 1"
    ).fetchone()
    con.execute(
        f"""
        COPY (
            SELECT exchange, market, symbol, id AS trade_id, prix AS price, quantite AS quantity,
                   aggressor_side, trade_time, event_time, received_at
            FROM ranges WHERE rang = 1
            ORDER BY symbol, trade_time, trade_id
        ) TO {_sql(sortie)} (FORMAT parquet, COMPRESSION zstd)
        """
    )
    if invalides:
        con.execute(
            f"""
            COPY (
                SELECT exchange, market, symbol, trade_id, price, quantity, aggressor_side,
                       trade_time, event_time, received_at
                FROM classes WHERE dans_fenetre AND NOT valide
                ORDER BY trade_time, trade_id, contenu
            ) TO {_sql(rejets)} (FORMAT parquet, COMPRESSION zstd)
            """
        )
    return hors_fenetre, invalides, doublons, ecrits, divergences, int(empreinte)


def construire_trades(
    data_dir: Path,
    silver_dir: Path,
    marche: str,
    jour: date,
    aujourd_hui: date,
    normaliser: Normaliser,
    exchange: str = "binance",
    commit: str = "inconnu",
    taille_lot: int = 50_000,
    memoire_duckdb: str = "300MB",
    threads_duckdb: int = 2,
) -> Resultat:
    """Construit ou vérifie Silver(`marche`, `jour`). Lève `PasPret` si le raw n'est pas stable."""
    fichiers = entrees_raw(data_dir, f"{exchange}.{marche}.{KIND}.raw", jour, aujourd_hui)
    entrees = _description(fichiers)
    dossier = dossier_silver(silver_dir, marche, jour)
    nom = jour.isoformat()
    final, rejets, manifeste = dossier / f"silver-{nom}.parquet", dossier / f"rejets-{nom}.parquet", dossier / "_manifeste.json"

    ancien = _lire_manifeste(dossier)
    if ancien and ancien.get("version") == VERSION_SILVER and ancien.get("entrees") == entrees and final.exists():
        return Resultat(dossier, Statut.A_JOUR, Bilan(**ancien["bilan"]))

    travail = dossier / ".travail"  # caché : ignoré par les lectures *.parquet
    shutil.rmtree(travail, ignore_errors=True)  # reste d'une exécution interrompue
    travail.mkdir(parents=True)
    try:
        lus, illisibles = _rejouer(fichiers, normaliser, travail / "rejeu.parquet", taille_lot)
        con = duckdb.connect(
            str(travail / "travail.duckdb"),
            config={"memory_limit": memoire_duckdb, "threads": threads_duckdb, "temp_directory": str(travail / "tmp")},
        )
        try:
            hors_fenetre, invalides, doublons, ecrits, divergences, empreinte = _appliquer_regles(
                con, travail / "rejeu.parquet", jour, travail / "silver.parquet", travail / "rejets.parquet"
            )
        finally:
            con.close()
        bilan = Bilan(lus, illisibles, hors_fenetre, invalides, doublons, ecrits, divergences)
        if not bilan.equilibre:
            raise RuntimeError(f"bilan déséquilibré, rien publié : {bilan}")

        manifeste.unlink(missing_ok=True)  # la partition est invalide tant que le nouveau n'est pas écrit
        _publier(travail / "silver.parquet", final)
        if invalides:
            _publier(travail / "rejets.parquet", rejets)
        else:
            rejets.unlink(missing_ok=True)
        contenu = {
            "table": f"{marche}.{KIND}",
            "jour": nom,
            "version": VERSION_SILVER,
            "commit": commit,
            "entrees": entrees,
            "bilan": asdict(bilan),
            "empreinte": str(empreinte),
        }
        (travail / "manifeste.json").write_text(json.dumps(contenu, indent=2, ensure_ascii=False), encoding="utf-8")
        _publier(travail / "manifeste.json", manifeste)
    finally:
        shutil.rmtree(travail, ignore_errors=True)
    return Resultat(dossier, Statut.CONSTRUIT, bilan)
