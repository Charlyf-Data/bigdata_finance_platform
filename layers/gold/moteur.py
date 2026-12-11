"""Moteur des tables Gold dérivées : une partition Gold (table, jour) calculée depuis d'autres partitions Gold.

Chaque table dérivée est une `DefinitionGold` déclarative : ses entrées et sa requête SQL.
Le moteur fait le reste, pareil pour toutes : vérifier que les entrées sont publiées, décider
s'il faut reconstruire (filiation), calculer, publier de façon atomique, écrire le manifeste.

Filiation : le manifeste garde l'empreinte (sha256) de chaque fichier d'entrée lu. Si une entrée
change, ou si la version de la définition change, la partition est reconstruite.

Entrée facultative absente (un bord) : le moteur la remplace par une vue vide du même schéma.
La requête n'a donc jamais de cas particulier ; la partition sera reconstruite quand le bord arrivera.
"""

import hashlib
import shutil
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, timedelta
from enum import Enum
from pathlib import Path

import duckdb

from layers.publication import ecrire_manifeste, invalider, lire_manifeste, publier
from layers.silver.pret import PasPret


class Statut(Enum):
    CONSTRUIT = "construit"
    A_JOUR = "déjà à jour"


@dataclass(frozen=True)
class Entree:
    vue: str  # nom de la vue SQL dans la requête
    table: str  # table Gold lue
    decalage: int = 0  # 0 = le jour construit, -1 = la veille
    obligatoire: bool = True


@dataclass(frozen=True)
class DefinitionGold:
    table: str
    version: int  # à incrémenter quand la requête change : toutes les partitions seront reconstruites
    entrees: tuple[Entree, ...]
    requete: Callable[[date], str]  # SELECT des lignes de la partition, à partir des vues d'entrée
    bilan: str  # SELECT d'une seule ligne sur la vue `sortie` : chiffres de contrôle du jour
    ordre: str  # ORDER BY du fichier publié : même contenu = même fichier


@dataclass(frozen=True)
class Resultat:
    dossier: Path
    statut: Statut
    bilan: dict


def dossier_partition(gold_dir: Path, table: str, jour: date) -> Path:
    return gold_dir / table / f"date={jour.isoformat()}"


def fichier_publie(gold_dir: Path, table: str, jour: date) -> Path | None:
    """Le fichier d'une partition Gold, seulement si elle est publiée (manifeste écrit en dernier)."""
    dossier = dossier_partition(gold_dir, table, jour)
    if lire_manifeste(dossier) is None:
        return None
    fichiers = sorted(dossier.glob("*.parquet"))
    return fichiers[0] if len(fichiers) == 1 else None


def empreinte(fichier: Path) -> str:
    h = hashlib.sha256()
    with fichier.open("rb") as f:
        for bloc in iter(lambda: f.read(1 << 20), b""):
            h.update(bloc)
    return h.hexdigest()


def _sql(chemin: Path) -> str:
    return "'" + str(chemin).replace("'", "''") + "'"


def _entrees(definition: DefinitionGold, gold_dir: Path, jour: date) -> tuple[dict[str, Path | None], list[dict]]:
    fichiers: dict[str, Path | None] = {}
    trace: list[dict] = []
    for e in definition.entrees:
        j = jour + timedelta(days=e.decalage)
        fichier = fichier_publie(gold_dir, e.table, j)
        if fichier is None and e.obligatoire:
            raise PasPret(f"Gold {e.table} du {j} pas encore publié")
        fichiers[e.vue] = fichier
        if fichier is not None:
            trace.append({"vue": e.vue, "table": e.table, "jour": j.isoformat(), "empreinte": empreinte(fichier)})
    return fichiers, trace


def _vues(con: duckdb.DuckDBPyConnection, definition: DefinitionGold, fichiers: dict[str, Path | None]) -> None:
    for e in definition.entrees:
        fichier = fichiers[e.vue]
        if fichier is not None:
            con.execute(f"CREATE VIEW {e.vue} AS SELECT * FROM read_parquet({_sql(fichier)})")
            continue
        # Bord absent : vue vide, avec le schéma de la même table lue pour le jour même
        modele = next(fichiers[x.vue] for x in definition.entrees
                      if x.table == e.table and x.obligatoire and fichiers[x.vue] is not None)
        con.execute(f"CREATE VIEW {e.vue} AS SELECT * FROM read_parquet({_sql(modele)}) WHERE false")


def construire(
    definition: DefinitionGold,
    gold_dir: Path,
    jour: date,
    commit: str = "inconnu",
    memoire_duckdb: str = "500MB",
    threads_duckdb: int = 2,
) -> Resultat:
    """Construit ou vérifie une partition Gold dérivée. Lève `PasPret` si une entrée obligatoire manque."""
    fichiers, trace = _entrees(definition, gold_dir, jour)
    dossier = dossier_partition(gold_dir, definition.table, jour)
    final = dossier / f"{definition.table}-{jour.isoformat()}.parquet"
    cle = {"version": definition.version, "entrees": trace}

    ancien = lire_manifeste(dossier)
    if ancien and {k: ancien.get(k) for k in cle} == cle and final.exists():
        return Resultat(dossier, Statut.A_JOUR, ancien["bilan"])

    travail = dossier / ".travail"
    shutil.rmtree(travail, ignore_errors=True)
    travail.mkdir(parents=True)
    try:
        con = duckdb.connect(
            str(travail / "travail.duckdb"),
            config={"memory_limit": memoire_duckdb, "threads": threads_duckdb, "temp_directory": str(travail / "tmp")},
        )
        try:
            _vues(con, definition, fichiers)
            con.execute(f"CREATE TABLE sortie AS {definition.requete(jour)}")
            curseur = con.execute(definition.bilan)
            noms = [c[0] for c in curseur.description]
            bilan = dict(zip(noms, curseur.fetchall()[0], strict=True))
            con.execute(
                f"COPY (SELECT * FROM sortie ORDER BY {definition.ordre}) "
                f"TO {_sql(travail / 'sortie.parquet')} (FORMAT parquet, COMPRESSION zstd)"
            )
        finally:
            con.close()
        invalider(dossier)
        publier(travail / "sortie.parquet", final)
        ecrire_manifeste(dossier, travail, {"table": definition.table, "jour": jour.isoformat(), **cle,
                                            "commit": commit, "empreinte": empreinte(final), "bilan": bilan})
    finally:
        shutil.rmtree(travail, ignore_errors=True)
    return Resultat(dossier, Statut.CONSTRUIT, bilan)
