"""Compaction : reprise, données arrivées en retard, rattrapage des nuits manquées, couverture."""

import json
import logging
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from exchanges.binance.controles import CONTROLES
from quality.couverture import mesurer_couverture
from quality.porte import FideliteCompaction, RapportQualite, Verdict, controler_jour
from storage.compaction import (
    SCHEMA_RAW,
    Statut,
    compacter_jour,
    fichiers_compactes,
    nom_compacte,
)
from storage.run_compaction import main

VERIFIER = partial(controler_jour, controles=CONTROLES)
MINUIT = 1_793_577_600_000  # 2026-11-02 00:00:00 UTC
MINUTE = 60_000


def enveloppe(trade_id: int, recu: int | None = None) -> dict:
    payload = {"e": "aggTrade", "E": trade_id, "a": trade_id, "p": "1", "q": "1", "T": trade_id, "m": False}
    return {"exchange": "binance", "market": "futures", "kind": "trade", "symbol": "BTCUSDT",
            "received_at": MINUIT + trade_id if recu is None else recu, "payload": json.dumps(payload)}


def ecrire_minutes(dossier: Path, paquets: list[list[dict]], prefixe: str = "part") -> None:
    dossier.mkdir(parents=True, exist_ok=True)
    for i, lignes in enumerate(paquets):
        pq.write_table(pa.Table.from_pylist(lignes), dossier / f"{prefixe}-{i:04d}.parquet")


def jour_compacte(tmp_path: Path, ids: range) -> Path:
    dossier = tmp_path / "binance.futures.trade.raw" / "date=2026-11-02"
    ecrire_minutes(dossier, [[enveloppe(i) for i in ids]])
    assert compacter_jour(dossier, "trade", VERIFIER).statut is Statut.COMPACTE
    return dossier


def noms(dossier: Path) -> list[str]:
    return sorted(f.name for f in dossier.iterdir())


# --- reprise et données en retard ---------------------------------------------

def test_reprise_par_inclusion_apres_crash_pendant_la_suppression(tmp_path):
    dossier = jour_compacte(tmp_path, range(1, 11))
    # Crash simulé : deux fichiers minute n'avaient pas encore été supprimés
    ecrire_minutes(dossier, [[enveloppe(3), enveloppe(4)], [enveloppe(9)]])

    r = compacter_jour(dossier, "trade", VERIFIER)

    assert r.statut is Statut.REPRISE
    assert noms(dossier) == ["compacte-2026-11-02.parquet"]


def test_reprise_malgre_des_types_devines_differemment(tmp_path):
    # Fichier minute où symbol est toujours nul : pyarrow le type `null`, pas `string`
    dossier = tmp_path / "binance.futures.trade.raw" / "date=2026-11-02"
    lignes = [{**enveloppe(i), "symbol": None} for i in range(1, 4)]
    ecrire_minutes(dossier, [lignes])
    compacter_jour(dossier, "trade", VERIFIER)
    ecrire_minutes(dossier, [lignes[:1]])

    assert compacter_jour(dossier, "trade", VERIFIER).statut is Statut.REPRISE


def test_donnees_en_retard_vont_dans_un_complement(tmp_path):
    dossier = jour_compacte(tmp_path, range(1, 11))
    principal = (dossier / nom_compacte(dossier)).read_bytes()
    ecrire_minutes(dossier, [[enveloppe(i) for i in range(11, 16)]])

    r = compacter_jour(dossier, "trade", VERIFIER)

    assert r.statut is Statut.COMPLEMENT
    assert noms(dossier) == ["compacte-2026-11-02.2.parquet", "compacte-2026-11-02.parquet"]
    assert (dossier / nom_compacte(dossier)).read_bytes() == principal  # jamais réécrit
    complement = pq.read_table(dossier / "compacte-2026-11-02.2.parquet")
    assert complement.num_rows == 5 and complement.schema.equals(SCHEMA_RAW)


def test_complements_successifs_et_ordre_numerique(tmp_path):
    dossier = jour_compacte(tmp_path, range(1, 3))
    for debut in (10, 20):
        ecrire_minutes(dossier, [[enveloppe(debut)]])
        compacter_jour(dossier, "trade", VERIFIER)
    for rang in range(4, 11):
        (dossier / f"compacte-2026-11-02.{rang}.parquet").write_bytes(b"")
    assert [f.name for f in fichiers_compactes(dossier)][:4] == [
        "compacte-2026-11-02.parquet", "compacte-2026-11-02.2.parquet",
        "compacte-2026-11-02.3.parquet", "compacte-2026-11-02.4.parquet",
    ]
    assert fichiers_compactes(dossier)[-1].name == "compacte-2026-11-02.10.parquet"


def test_complement_infidele_ne_supprime_rien(tmp_path):
    dossier = jour_compacte(tmp_path, range(1, 11))
    ecrire_minutes(dossier, [[enveloppe(50)]])
    avant = noms(dossier)

    def infidele(con, avant_, apres, kind):
        return Verdict(FideliteCompaction(True, 1, 0, 1, 2), RapportQualite(kind, 0, 0))

    assert compacter_jour(dossier, "trade", infidele).statut is Statut.BLOQUE
    assert noms(dossier) == avant  # ni complément, ni .tmp, minutes intactes


# --- rattrapage des nuits manquées ----------------------------------------------

def test_rattrape_tous_les_jours_fermes_sans_toucher_au_jour_en_cours(tmp_path):
    aujourdhui = datetime.now(UTC).date()
    topic = tmp_path / "binance.futures.trade.raw"
    for decalage in (0, 1, 3):
        jour = aujourdhui - timedelta(days=decalage)
        minuit = int(datetime(jour.year, jour.month, jour.day, tzinfo=UTC).timestamp() * 1000)
        ecrire_minutes(topic / f"date={jour}", [[enveloppe(i, minuit + i * MINUTE) for i in range(1, 4)]])

    assert main(["--data-dir", str(tmp_path)]) == 0

    for decalage, compacte in ((0, False), (1, True), (3, True)):
        dossier = topic / f"date={aujourdhui - timedelta(days=decalage)}"
        assert bool(fichiers_compactes(dossier)) is compacte
        assert bool(list(dossier.glob("part-*.parquet"))) is not compacte


def test_rien_a_faire_code_zero(tmp_path, caplog):
    caplog.set_level(logging.INFO)
    assert main(["--data-dir", str(tmp_path)]) == 0
    assert "Aucun jour fermé à compacter" in caplog.text


# --- couverture des 24 heures -----------------------------------------------------

def couverture(instants: list[int]):
    table = pa.table({"received_at": pa.array(instants, pa.int64())})
    con = duckdb.connect()
    con.register("t", table)
    return mesurer_couverture(con, "t")


def test_couverture_complete_aucune_alerte():
    instants = list(range(MINUIT + 30_000, MINUIT + 86_400_000, MINUTE))
    assert couverture(instants).alertes(2 * MINUTE) == ()


def test_couverture_signale_debut_fin_et_silence():
    matin = list(range(MINUIT + 20 * MINUTE, MINUIT + 12 * 60 * MINUTE, MINUTE))
    apres_midi = list(range(MINUIT + 13 * 60 * MINUTE, MINUIT + 23 * 60 * MINUTE, MINUTE))
    alertes = couverture(matin + apres_midi).alertes(2 * MINUTE)
    assert alertes == (
        "aucun message pendant les 20 premières minutes du jour",
        "aucun message pendant les 61 dernières minutes du jour",
        "silence de 61 min à partir de 11:59 UTC",
    )


def test_couverture_vide():
    assert couverture([]) is None


def test_la_compaction_signale_un_trou_a_minuit(tmp_path, caplog):
    hier = datetime.now(UTC).date() - timedelta(days=1)
    minuit = int(datetime(hier.year, hier.month, hier.day, tzinfo=UTC).timestamp() * 1000)
    # Données de 00:15 à 23:59 seulement : coupure à cheval sur minuit
    instants = range(minuit + 15 * MINUTE, minuit + 86_400_000, MINUTE)
    ecrire_minutes(tmp_path / "binance.futures.trade.raw" / f"date={hier}",
                   [[enveloppe(i, t) for i, t in enumerate(instants, start=1)]])

    assert main(["--data-dir", str(tmp_path)]) == 0  # non bloquant
    assert "aucun message pendant les 15 premières minutes du jour" in caplog.text
