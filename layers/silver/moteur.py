"""Moteur Silver : reconstruit une partition (table, marché, jour) depuis le Bronze raw.

Le moteur ne connaît aucun type de donnée : il reçoit une `DefinitionTable` et le
normaliseur du type, comme le Normalizer reçoit NORMALIZERS.

Chemin : raw (D et D+1) -> même normalisation qu'en direct -> règles Silver -> publication.

Garanties :
- source de vérité : on relit le raw archivé, jamais le cache v1 (local, purgé à 7 jours) ;
- streaming : le rejeu tient au plus `taille_lot` lignes en mémoire, le tri se fait sur disque ;
- temps métier : la partition est le jour de la colonne `temps_metier`, pas celui de la réception ;
- déterministe : entre versions d'une même clé, on garde une version finale, puis l'`event_time`
  le plus récent, puis la première réception, puis le plus petit hash de contenu ;
- comptable : lus = illisibles + hors fenêtre + invalides + provisoires + doublons + écrits,
  sinon on ne publie rien ;
- atomique et idempotent : voir `publication`. Mêmes entrées et même version = rien à faire.
"""

import json
import shutil
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime, timedelta
from enum import Enum
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from common.errors import InvalidMessage
from layers.silver.pret import entrees_raw
from layers.publication import ecrire_manifeste, invalider, lire_manifeste, publier
from layers.silver.tables import DefinitionTable

COLONNES_RAW = ["kind", "market", "symbol", "received_at", "payload"]
_ARROW = {str: pa.string(), int: pa.int64(), bool: pa.bool_()}

Normaliser = Callable[[dict, str, str], dict]


@dataclass(frozen=True)
class Bilan:
    """Où est passée chaque ligne lue. Les deux derniers champs sont des alertes, attendues à 0."""

    lus: int
    illisibles: int  # normalisation impossible (JSON, champ manquant, mauvais type)
    hors_fenetre: int  # ligne d'un autre jour : elle appartient à une autre partition
    invalides: int  # conversion impossible ou règle de validité violée
    provisoires: int  # versions intermédiaires remplacées (bougie en cours)
    doublons: int  # versions finales en trop (même message reçu deux fois)
    ecrits: int
    divergences: int = 0  # même clé, versions finales au contenu différent
    incompletes: int = 0  # lignes écrites sans version finale (bougie jamais clôturée)

    @property
    def equilibre(self) -> bool:
        return self.lus == (
            self.illisibles + self.hors_fenetre + self.invalides + self.provisoires + self.doublons + self.ecrits
        )


class Statut(Enum):
    CONSTRUIT = "construit"
    A_JOUR = "déjà à jour"


@dataclass(frozen=True)
class Resultat:
    dossier: Path
    statut: Statut
    bilan: Bilan


def dossier_silver(silver_dir: Path, kind: str, marche: str, jour: date) -> Path:
    return silver_dir / f"{marche}.{kind}" / f"date={jour.isoformat()}"


# --- Rejeu : Python, parce que la normalisation est celle du direct ---


def schema_rejeu(table: DefinitionTable) -> pa.Schema:
    source = [("source", pa.string())] if table.sources is not None else []
    return pa.schema([(c, _ARROW[t]) for c, t in table.colonnes.items()] + [("received_at", pa.int64())] + source)


def _colonnes_sortie(table: DefinitionTable) -> tuple[str, ...]:
    return (*table.colonnes, "received_at", *(("source",) if table.sources is not None else ()))


def _normalisers(table: DefinitionTable, normaliser: "Normaliser | Mapping[str, Normaliser]") -> Mapping[str, Normaliser]:
    """Un normaliseur seul vaut pour le type de la table ; un dictionnaire donne un normaliseur par type lu."""
    return normaliser if isinstance(normaliser, Mapping) else {table.kind: normaliser}


def _conforme(table: DefinitionTable, record: dict) -> bool:
    for colonne, attendu in table.colonnes.items():
        valeur = record[colonne]
        if valeur is None:
            if colonne not in table.nullables:
                return False
        elif type(valeur) is not attendu:  # `is` : un booléen n'est pas un entier
            return False
    return True


def _rejouer(
    table: DefinitionTable, fichiers: Sequence[Path], normalisers: Mapping[str, Normaliser], cible: Path,
    taille_lot: int,
) -> tuple[int, int]:
    """Normalise les enveloppes par lots vers un Parquet de travail. Renvoie (lus, illisibles)."""
    schema = schema_rejeu(table)
    sources = table.kinds
    lus = illisibles = 0
    with pq.ParquetWriter(cible, schema, compression="zstd") as writer:
        for fichier in fichiers:
            for lot in pq.ParquetFile(fichier).iter_batches(batch_size=taille_lot, columns=COLONNES_RAW):
                lignes = []
                for enveloppe in lot.to_pylist():
                    kind = enveloppe["kind"]
                    if kind not in sources:
                        continue
                    lus += 1
                    try:
                        normaliser = normalisers[kind]
                        record = normaliser(json.loads(enveloppe["payload"]), enveloppe["market"], enveloppe["symbol"])
                        if not _conforme(table, record):
                            raise InvalidMessage("type de champ inattendu")
                    except (InvalidMessage, ValueError, TypeError, KeyError):
                        illisibles += 1  # la ligne reste dans le raw : rien n'est perdu
                        continue
                    ligne = {**record, "received_at": enveloppe["received_at"]}
                    if table.sources is not None:
                        ligne["source"] = sources[kind]
                    lignes.append(ligne)
                if lignes:
                    writer.write_table(pa.Table.from_pylist(lignes, schema=schema))
    return lus, illisibles


# --- Règles : SQL, parce que le tri et le dédoublonnage doivent pouvoir passer sur disque ---


def _q(nom: str) -> str:
    """Identifiant SQL entre guillemets : `interval` ou `open` sont des mots du langage."""
    return '"' + nom.replace('"', '""') + '"'


def _chemin(chemin: Path) -> str:
    return "'" + str(chemin).replace("'", "''") + "'"


def _fenetre_ms(jour: date) -> tuple[int, int]:
    debut = int(datetime(jour.year, jour.month, jour.day, tzinfo=UTC).timestamp() * 1000)
    return debut, debut + int(timedelta(days=1).total_seconds() * 1000)


def _preparer(con: duckdb.DuckDBPyConnection, table: DefinitionTable, rejeu: Path, jour: date) -> None:
    """Crée la table `classes` : chaque ligne typée, avec sa fenêtre, sa validité et son rang."""
    debut, fin = _fenetre_ms(jour)
    temps = _q(table.temps_metier)
    contenu = ", ".join(f"coalesce(CAST({_q(c)} AS VARCHAR), '∅')" for c in table.colonnes if c not in table.hors_contenu)
    bruts = "".join(f", {_q(c)} AS {_q('_brut_' + c)}" for c in table.types)
    con.execute(
        f"""
        CREATE TABLE brut AS
        SELECT *{bruts},
            {temps} >= {debut} AND {temps} < {fin} AS _dans_fenetre,
            md5(concat_ws('|', {contenu})) AS _contenu
        FROM read_parquet({_chemin(rejeu)})
        """
    )
    conversions = ", ".join(f"TRY_CAST({_q(c)} AS {t}) AS {_q(c)}" for c, t in table.types.items())
    typees = f"SELECT * REPLACE ({conversions}) FROM brut" if conversions else "SELECT * FROM brut"
    # Une conversion ratée donne NULL : la ligne est invalide, pas silencieusement vide
    reussies = " AND ".join(f"(({_q('_brut_' + c)} IS NULL) = ({_q(c)} IS NULL))" for c in table.types) or "true"
    cle = ", ".join(_q(c) for c in ("exchange", "market", "symbol", *table.cle))
    con.execute(
        f"""
        CREATE TABLE classes AS
        WITH typees AS ({typees}),
        jugees AS (
            SELECT *,
                coalesce({reussies} AND ({table.validite}), false) AS _valide,
                coalesce({table.version_finale}, false) AS _finale
            FROM typees
        )
        SELECT *,
            CASE WHEN _dans_fenetre AND _valide THEN row_number() OVER (
                PARTITION BY _dans_fenetre AND _valide, {cle}
                ORDER BY _finale DESC, event_time DESC NULLS LAST, received_at ASC NULLS LAST, _contenu
            ) END AS _rang
        FROM jugees
        """
    )


def _compter(con: duckdb.DuckDBPyConnection, table: DefinitionTable) -> dict[str, int]:
    (hors_fenetre, invalides, provisoires, doublons, ecrits, incompletes) = con.execute(
        """
        SELECT count(*) FILTER (NOT _dans_fenetre),
               count(*) FILTER (_dans_fenetre AND NOT _valide),
               count(*) FILTER (_rang > 1 AND NOT _finale),
               count(*) FILTER (_rang > 1 AND _finale),
               count(*) FILTER (_rang = 1),
               count(*) FILTER (_rang = 1 AND NOT _finale)
        FROM classes
        """
    ).fetchone()
    cle = ", ".join(_q(c) for c in ("exchange", "market", "symbol", *table.cle))
    (divergences,) = con.execute(
        f"""
        SELECT count(*) FROM (
            SELECT 1 FROM classes WHERE _rang IS NOT NULL AND _finale
            GROUP BY {cle} HAVING count(DISTINCT _contenu) > 1
        )
        """
    ).fetchone()
    return {
        "hors_fenetre": hors_fenetre, "invalides": invalides, "provisoires": provisoires,
        "doublons": doublons, "ecrits": ecrits, "divergences": divergences, "incompletes": incompletes,
    }


def _empreinte(con: duckdb.DuckDBPyConnection) -> int:
    """Empreinte du contenu écrit : indépendante de l'ordre des lignes et du format du fichier."""
    (valeur,) = con.execute(
        "SELECT coalesce(sum(CAST(md5_number_lower(_contenu || '|' || coalesce(received_at::VARCHAR, '')) AS HUGEINT)), 0) "
        "FROM classes WHERE _rang = 1"
    ).fetchone()
    return int(valeur)


def _exporter(con: duckdb.DuckDBPyConnection, table: DefinitionTable, sortie: Path, rejets: Path, invalides: int) -> None:
    colonnes = ", ".join(_q(c) for c in _colonnes_sortie(table))
    tri = ", ".join(_q(c) for c in dict.fromkeys(("exchange", "market", "symbol", table.temps_metier, *table.cle)))
    con.execute(
        f"COPY (SELECT {colonnes} FROM classes WHERE _rang = 1 ORDER BY {tri}) "
        f"TO {_chemin(sortie)} (FORMAT parquet, COMPRESSION zstd)"
    )
    if invalides:
        # Rejets : le texte d'origine, tel que normalisé, pour pouvoir comprendre le refus
        originales = ", ".join(
            f"{_q('_brut_' + c)} AS {_q(c)}" if c in table.types else _q(c) for c in _colonnes_sortie(table)
        )
        con.execute(
            f"COPY (SELECT {originales} FROM classes WHERE _dans_fenetre AND NOT _valide "
            f"ORDER BY {_q(table.temps_metier)}, _contenu) TO {_chemin(rejets)} (FORMAT parquet, COMPRESSION zstd)"
        )


# --- Orchestration d'une partition ---


def construire(
    table: DefinitionTable,
    data_dir: Path,
    silver_dir: Path,
    marche: str,
    jour: date,
    aujourd_hui: date,
    normaliser: Normaliser | Mapping[str, Normaliser],
    exchange: str = "binance",
    commit: str = "inconnu",
    taille_lot: int = 50_000,
    memoire_duckdb: str = "300MB",
    threads_duckdb: int = 2,
) -> Resultat:
    """Construit ou vérifie Silver(table, marché, jour). Lève `PasPret` si le raw n'est pas stable."""
    fichiers = entrees_raw(data_dir, f"{exchange}.{marche}.{table.kind}.raw", jour, aujourd_hui)
    entrees = [{"nom": f"{f.parent.parent.name}/{f.parent.name}/{f.name}", "octets": f.stat().st_size} for f in fichiers]
    dossier = dossier_silver(silver_dir, table.kind, marche, jour)
    final, rejets = dossier / f"silver-{jour.isoformat()}.parquet", dossier / f"rejets-{jour.isoformat()}.parquet"

    ancien = lire_manifeste(dossier)
    if ancien and ancien.get("version") == table.version and ancien.get("entrees") == entrees and final.exists():
        return Resultat(dossier, Statut.A_JOUR, Bilan(**ancien["bilan"]))

    def rejouer(cible: Path) -> tuple[int, int]:
        return _rejouer(table, fichiers, _normalisers(table, normaliser), cible, taille_lot)

    bilan = publier_partition(table, dossier, jour, rejouer, {"entrees": entrees, "commit": commit},
                              memoire_duckdb, threads_duckdb)
    return Resultat(dossier, Statut.CONSTRUIT, bilan)


def publier_partition(
    table: DefinitionTable,
    dossier: Path,
    jour: date,
    rejouer: Callable[[Path], tuple[int, int]],
    manifeste: dict,
    memoire_duckdb: str = "300MB",
    threads_duckdb: int = 2,
) -> Bilan:
    """Règles Silver et publication d'une partition, quel que soit le chemin du rejeu.

    `rejouer(cible)` écrit les lignes normalisées (schéma `schema_rejeu(table)`) dans `cible` et renvoie
    (lus, illisibles). Le flux passe par le normaliseur Python ; l'import d'une archive mensuelle, par SQL.
    Les règles, le bilan, l'empreinte et la publication sont les mêmes pour les deux.
    """
    marche = dossier.parent.name.split(".", 1)[0]
    final, rejets = dossier / f"silver-{jour.isoformat()}.parquet", dossier / f"rejets-{jour.isoformat()}.parquet"
    travail = dossier / ".travail"  # caché : ignoré par les lectures *.parquet
    shutil.rmtree(travail, ignore_errors=True)  # reste d'une exécution interrompue
    travail.mkdir(parents=True)
    try:
        lus, illisibles = rejouer(travail / "rejeu.parquet")
        con = duckdb.connect(
            str(travail / "travail.duckdb"),
            config={"memory_limit": memoire_duckdb, "threads": threads_duckdb, "temp_directory": str(travail / "tmp")},
        )
        try:
            _preparer(con, table, travail / "rejeu.parquet", jour)
            comptes = _compter(con, table)
            bilan = Bilan(lus=lus, illisibles=illisibles, **comptes)
            if not bilan.equilibre:
                raise RuntimeError(f"bilan déséquilibré, rien publié : {bilan}")
            empreinte = _empreinte(con)
            _exporter(con, table, travail / "silver.parquet", travail / "rejets.parquet", bilan.invalides)
        finally:
            con.close()

        invalider(dossier)
        publier(travail / "silver.parquet", final)
        if bilan.invalides:
            publier(travail / "rejets.parquet", rejets)
        else:
            rejets.unlink(missing_ok=True)
        ecrire_manifeste(dossier, travail, {
            "table": f"{marche}.{table.kind}",
            "jour": jour.isoformat(),
            "version": table.version,
            **manifeste,
            "bilan": asdict(bilan),
            "empreinte": str(empreinte),
        })
    finally:
        shutil.rmtree(travail, ignore_errors=True)
    return bilan
