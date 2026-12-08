"""Compaction d'un jour de Bronze : des milliers de fichiers minute -> un fichier ZSTD.

Garanties :
- streaming : au plus `taille_lot` lignes en mémoire, quel que soit le volume du jour ;
- schéma explicite : les types ne sont plus devinés fichier par fichier ;
- atomique : écriture dans un fichier caché temporaire, renommage seulement après contrôle ;
- sans perte : les fichiers minute ne sont supprimés que si la porte qualité juge la
  compaction fidèle (mêmes lignes, doublons compris) ;
- idempotent : relancer sur un jour déjà compacté ne change rien ;
- reprise : si des fichiers minute restent à côté d'un fichier compacté, on vérifie
  qu'ils y sont déjà (crash pendant la suppression) avant de les supprimer ;
- données en retard : si ces fichiers minute contiennent des lignes nouvelles, elles
  vont dans un fichier complémentaire. Le premier n'est jamais réécrit : il est peut-être
  déjà verrouillé dans S3.
"""

import os
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from enum import Enum
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from quality.porte import Verdict

# Schéma des enveloppes brutes (Bronze). Le payload Binance reste en texte JSON.
SCHEMA_RAW = pa.schema(
    [
        ("exchange", pa.string()),
        ("market", pa.string()),
        ("kind", pa.string()),
        ("symbol", pa.string()),
        ("received_at", pa.int64()),
        ("payload", pa.string()),
    ]
)

# (connexion, source avant, source après, kind) -> Verdict
Verificateur = Callable[[duckdb.DuckDBPyConnection, str, str, str], Verdict]


class Statut(Enum):
    COMPACTE = "compacté"
    DEJA_FAIT = "déjà compacté"
    REPRISE = "reprise après interruption"
    COMPLEMENT = "complément ajouté (données arrivées après la compaction)"
    VIDE = "aucun fichier"
    BLOQUE = "bloqué : rien supprimé"


@dataclass(frozen=True)
class Resultat:
    dossier: Path
    statut: Statut
    fichiers_source: int = 0
    octets_avant: int = 0
    octets_apres: int = 0
    alertes: tuple[str, ...] = ()

    @property
    def ratio(self) -> float | None:
        return self.octets_apres / self.octets_avant if self.octets_avant else None


def nom_compacte(dossier_jour: Path, rang: int = 1) -> str:
    """`date=2026-11-02` -> `compacte-2026-11-02.parquet`, puis `compacte-2026-11-02.2.parquet`..."""
    jour = dossier_jour.name.removeprefix("date=")
    return f"compacte-{jour}.parquet" if rang == 1 else f"compacte-{jour}.{rang}.parquet"


def fichiers_compactes(dossier_jour: Path) -> list[Path]:
    """Le fichier compacté du jour et ses éventuels compléments, dans l'ordre."""
    jour = dossier_jour.name.removeprefix("date=")
    principal = dossier_jour / f"compacte-{jour}.parquet"
    complements = sorted(
        dossier_jour.glob(f"compacte-{jour}.*.parquet"),
        key=lambda f: int(f.name.split(".")[1]) if f.name.split(".")[1].isdigit() else 0,
    )
    return ([principal] if principal.exists() else []) + [f for f in complements if f != principal]


def connexion_duckdb(dossier_jour: Path, memoire: str = "300MB", threads: int = 2) -> duckdb.DuckDBPyConnection:
    # La mémoire de DuckDB est partagée entre ses threads : on fixe leur nombre pour que
    # la consommation ne dépende pas de la machine (16 threads sur le PC, 8 sur le serveur).
    return duckdb.connect(
        config={
            "memory_limit": memoire,
            "threads": threads,
            "preserve_insertion_order": False,
            "temp_directory": str(dossier_jour.parent / ".duckdb_tmp"),
        }
    )


def source(fichiers: Sequence[Path]) -> str:
    liste = ", ".join("'" + str(f).replace("'", "''") + "'" for f in fichiers)
    # hive_partitioning=false : sinon DuckDB ajoute une colonne `date` tirée du nom du dossier
    return f"read_parquet([{liste}], union_by_name=true, hive_partitioning=false)"


_TYPES_DUCKDB = {pa.string(): "VARCHAR", pa.int64(): "BIGINT"}


def _hash_ligne(con: duckdb.DuckDBPyConnection, src: str, schema: pa.Schema) -> str:
    """Hash d'une ligne, colonnes converties au schéma : les fichiers minute (types devinés)
    et le fichier compacté (schéma imposé) donnent le même hash pour la même ligne."""
    presentes = {ligne[0] for ligne in con.execute(f"DESCRIBE SELECT * FROM {src}").fetchall()}
    valeurs = []
    for champ in schema:
        type_ = _TYPES_DUCKDB[champ.type]
        colonne = f'"{champ.name}"' if champ.name in presentes else "NULL"
        valeurs.append(f"CAST({colonne} AS {type_})")
    return f"hash({', '.join(valeurs)})"


def _lignes_absentes(
    con: duckdb.DuckDBPyConnection, minutes: Sequence[Path], compactes: Sequence[Path], schema: pa.Schema
) -> int:
    """Nombre de lignes des fichiers minute absentes de tous les fichiers compactés du jour."""
    src_minutes, src_compactes = source(minutes), source(compactes)
    return con.execute(
        f"""
        SELECT count(*) FROM (SELECT {_hash_ligne(con, src_minutes, schema)} AS h FROM {src_minutes}) m
        ANTI JOIN (SELECT DISTINCT {_hash_ligne(con, src_compactes, schema)} AS h FROM {src_compactes}) c
        ON m.h = c.h
        """
    ).fetchall()[0][0]


def _conformer(table: pa.Table, schema: pa.Schema) -> pa.Table:
    """Impose le schéma : colonnes dans l'ordre, types forcés, colonne absente = nulls."""
    colonnes = [
        table[champ.name].cast(champ.type)
        if champ.name in table.column_names
        else pa.nulls(table.num_rows, champ.type)
        for champ in schema
    ]
    return pa.Table.from_arrays(colonnes, schema=schema)


def _fsync(chemin: Path) -> None:
    fd = os.open(chemin, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _ecrire(fichiers: Sequence[Path], cible: Path, schema: pa.Schema, taille_lot: int) -> None:
    with pq.ParquetWriter(cible, schema, compression="zstd") as writer:
        for fichier in fichiers:
            for lot in pq.ParquetFile(fichier).iter_batches(batch_size=taille_lot):
                writer.write_table(_conformer(pa.Table.from_batches([lot]), schema))
    _fsync(cible)


def _supprimer(fichiers: Sequence[Path], dossier: Path) -> None:
    for fichier in fichiers:
        fichier.unlink()
    _fsync(dossier)


def compacter_jour(
    dossier_jour: Path,
    kind: str,
    verifier: Verificateur,
    schema: pa.Schema = SCHEMA_RAW,
    taille_lot: int = 50_000,
    memoire_duckdb: str = "300MB",
    threads_duckdb: int = 2,
) -> Resultat:
    """Compacte un dossier `<topic>/date=YYYY-MM-DD` fermé (le sink n'y écrit plus)."""
    for reste in dossier_jour.glob(".compacte-*.parquet.tmp"):
        reste.unlink(missing_ok=True)  # reste d'une exécution interrompue
    minutes = sorted(dossier_jour.glob("part-*.parquet"))
    compactes = fichiers_compactes(dossier_jour)

    if not minutes:
        return Resultat(dossier_jour, Statut.DEJA_FAIT if compactes else Statut.VIDE)

    octets_avant = sum(f.stat().st_size for f in minutes)
    final = dossier_jour / nom_compacte(dossier_jour, rang=len(compactes) + 1)
    temporaire = dossier_jour / f".{final.name}.tmp"  # caché : ignoré par les lectures *.parquet
    con = connexion_duckdb(dossier_jour, memoire_duckdb, threads_duckdb)
    try:
        if compactes and _lignes_absentes(con, minutes, compactes, schema) == 0:
            # Crash entre le renommage et la fin de la suppression : tout est déjà archivé
            statut = Statut.REPRISE
            verdict = None
        else:
            statut = Statut.COMPLEMENT if compactes else Statut.COMPACTE
            _ecrire(minutes, temporaire, schema, taille_lot)
            verdict = verifier(con, source(minutes), source([temporaire]), kind)
    except Exception as erreur:  # noqa: BLE001 - tout échec doit bloquer, jamais supprimer
        temporaire.unlink(missing_ok=True)
        return Resultat(dossier_jour, Statut.BLOQUE, len(minutes), octets_avant, 0,
                        (f"erreur : {type(erreur).__name__}: {erreur}",))
    finally:
        con.close()

    if verdict is not None and not verdict.suppression_autorisee:
        temporaire.unlink(missing_ok=True)
        return Resultat(dossier_jour, Statut.BLOQUE, len(minutes), octets_avant, 0, verdict.alertes)

    if verdict is not None:
        os.replace(temporaire, final)  # atomique sur un même système de fichiers
        _fsync(dossier_jour)
    _supprimer(minutes, dossier_jour)
    # Ratio du fichier écrit ; en reprise, rien n'a été écrit : on mesure l'existant
    octets_apres = final.stat().st_size if verdict is not None else sum(f.stat().st_size for f in compactes)
    alertes = verdict.alertes if verdict is not None else ()
    return Resultat(dossier_jour, statut, len(minutes), octets_avant, octets_apres, alertes)
