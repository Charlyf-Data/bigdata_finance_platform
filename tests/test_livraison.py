"""Garantie « au moins une fois » : un message n'est jamais validé sans être écrit.

Aucun test ne demande Kafka : producteur, consommateur et WebSocket sont des faux.
"""

import json

import pyarrow.parquet as pq
import pytest

from common.errors import LivraisonEchouee
from common.kafka_publisher import KafkaPublisher
from common.kafka_reader import KafkaReader
from exchanges.binance.adapter import BinanceAdapter
from ingestion.stream_callbacks import StreamCallbacks
from processing.run_normalize import normaliser_en_continu
from storage.atomique import ecrire_atomique, nettoyer_temporaires
from storage.parquet_writer import ParquetWriter
from storage.quarantaine import Quarantaine
from storage.sink import archiver_en_continu
from storage.validation import valider

RECU = 1_794_268_800_000  # 2026-11-10 00:00:00 UTC


def brut(i=0, **champs):
    return {"exchange": "binance", "market": "futures", "kind": "trade", "symbol": "BTCUSDT",
            "received_at": RECU + i, "payload": {"a": i}, **champs}


# --- faux objets ------------------------------------------------------------

class FauxMessageKafka:
    def __init__(self, topic, valeur=None):
        self._topic, self._valeur = topic, valeur

    def topic(self):
        return self._topic

    def value(self):
        return self._valeur

    def error(self):
        return None


class FauxProducer:
    """Garde les accusés, et les rend comme le vrai : dans poll() et flush()."""

    def __init__(self, refuser=False, file_pleine=0, restants=0):
        self.refuser, self.file_pleine, self.restants = refuser, file_pleine, restants
        self.envoyes, self._accuses = [], []

    def produce(self, topic, key, value, on_delivery):
        if self.file_pleine:
            self.file_pleine -= 1
            raise BufferError("file pleine")
        self.envoyes.append(topic)
        self._accuses.append((on_delivery, topic))

    def poll(self, timeout):
        return self._accuser()

    def flush(self, timeout):
        self._accuser()
        return self.restants

    def _accuser(self):
        n = len(self._accuses)
        for on_delivery, topic in self._accuses:
            on_delivery("refusé" if self.refuser else None, FauxMessageKafka(topic))
        self._accuses.clear()
        return n


class FauxLecteur:
    def __init__(self, lots):
        self.lots, self.commits = list(lots), 0

    def poll_batch(self):
        return self.lots.pop(0) if self.lots else []

    def commit(self):
        self.commits += 1


def arret_apres(n):
    tours = iter(range(n + 1))
    return lambda: next(tours) >= n


# --- publisher ---------------------------------------------------------------

def test_un_refus_de_kafka_n_est_plus_silencieux():
    publisher = KafkaPublisher(FauxProducer(refuser=True))
    with pytest.raises(LivraisonEchouee, match="1 messages refusés"):
        publisher.publish("t", "k", {"a": 1})  # l'accusé arrive dans le poll(0) qui suit


def test_flush_ou_echec_leve_si_des_messages_attendent_encore():
    publisher = KafkaPublisher(FauxProducer(restants=2))
    publisher.publish("t", "k", {"a": 1})
    with pytest.raises(LivraisonEchouee, match="2 messages toujours en attente"):
        publisher.flush_ou_echec(timeout=0.1)


def test_file_pleine_passagere_on_attend_puis_on_envoie():
    producer = FauxProducer(file_pleine=2)
    KafkaPublisher(producer, attente_file_pleine_s=0).publish("t", "k", {"a": 1})
    assert producer.envoyes == ["t"]


def test_file_pleine_qui_dure_on_abandonne_bruyamment():
    producer = FauxProducer(file_pleine=99)
    with pytest.raises(LivraisonEchouee, match="file d'envoi pleine"):
        KafkaPublisher(producer, attente_file_pleine_s=0).publish("t", "k", {"a": 1})
    assert producer.envoyes == []


# --- normaliseur -------------------------------------------------------------

class FauxNormaliseur:
    def __init__(self, publisher):
        self.publisher = publisher

    def handle(self, raw):
        self.publisher.publish("futures.trade.v1", "BTCUSDT", raw)


def test_normaliseur_ne_commite_jamais_un_lot_refuse():
    publisher = KafkaPublisher(FauxProducer(refuser=True))
    lecteur = FauxLecteur([[("binance.futures.trade.raw", brut())]])
    with pytest.raises(LivraisonEchouee):
        normaliser_en_continu(lecteur, FauxNormaliseur(publisher), publisher, arret_apres(1))
    assert lecteur.commits == 0


def test_normaliseur_commite_apres_livraison_confirmee():
    publisher = KafkaPublisher(FauxProducer())
    lecteur = FauxLecteur([[("binance.futures.trade.raw", brut())]])
    normaliser_en_continu(lecteur, FauxNormaliseur(publisher), publisher, arret_apres(1))
    assert lecteur.commits == 2  # le lot, puis l'arrêt propre


# --- WebSocket ---------------------------------------------------------------

class FauxWs:
    def __init__(self):
        self.ferme = False

    def close(self):
        self.ferme = True


MESSAGE_KLINE = json.dumps({"stream": "btcusdt@kline_1m", "data": {"k": {}}})


def test_websocket_kafka_tombe_arret_bruyant():
    def publier(_event):
        raise LivraisonEchouee("Kafka tombé")
    cb = StreamCallbacks(BinanceAdapter(), [], publier, lambda: None)
    ws = FauxWs()
    cb.on_message(ws, MESSAGE_KLINE)
    assert cb.erreur_fatale and ws.ferme


def test_websocket_bug_ponctuel_journalise_sans_arreter(caplog):
    def publier(_event):
        raise KeyError("champ")
    cb = StreamCallbacks(BinanceAdapter(), [], publier, lambda: None)
    ws = FauxWs()
    cb.on_message(ws, MESSAGE_KLINE)
    assert not cb.erreur_fatale and not ws.ferme
    assert "Événement perdu" in caplog.text


# --- écriture atomique -------------------------------------------------------

def test_ecriture_atomique_rien_de_visible_si_l_ecriture_plante(tmp_path):
    final = tmp_path / "date=2026-11-10" / "part-x.parquet"

    def ecrire_a_moitie(chemin):
        chemin.write_bytes(b"PAR1 a moitie")
        raise OSError("disque plein")

    with pytest.raises(OSError):
        ecrire_atomique(final, ecrire_a_moitie)
    assert list(final.parent.iterdir()) == []  # ni fichier final, ni temporaire


def test_nettoyage_des_temporaires_du_sink_seulement(tmp_path):
    dossier = tmp_path / "binance.futures.trade.raw" / "date=2026-11-10"
    dossier.mkdir(parents=True)
    (dossier / ".part-a.parquet.tmp").write_bytes(b"x")
    (dossier / ".compacte-2026-11-10.parquet.tmp").write_bytes(b"x")  # appartient à la compaction
    (dossier / "part-b.parquet").write_bytes(b"x")
    assert nettoyer_temporaires(tmp_path) == 1
    assert sorted(f.name for f in dossier.iterdir()) == [".compacte-2026-11-10.parquet.tmp", "part-b.parquet"]


# --- writer ------------------------------------------------------------------

def test_writer_garde_les_colonnes_absentes_de_la_premiere_ligne(tmp_path):
    writer = ParquetWriter(tmp_path)
    writer.write("futures.booktop.v1", {"event_time": RECU, "bid_price": "1"})
    writer.write("futures.booktop.v1", {"event_time": RECU, "bid_price": "2", "transaction_time": RECU})
    writer.flush()
    (fichier,) = tmp_path.rglob("part-*.parquet")
    assert pq.read_table(fichier).column_names == ["event_time", "bid_price", "transaction_time"]


def test_writer_un_paquet_illisible_part_en_quarantaine_les_autres_s_ecrivent(tmp_path):
    rejets = []
    writer = ParquetWriter(tmp_path, rejeter=lambda t, ligne, raison: rejets.append((t, raison)))
    writer.write("futures.trade.v1", {"event_time": RECU, "price": "1"})
    writer.write("futures.trade.v1", {"event_time": RECU, "price": 2.5})  # types mélangés
    writer.write("binance.futures.trade.raw", brut())
    assert writer.flush() == 1
    assert [t for t, _ in rejets] == ["futures.trade.v1", "futures.trade.v1"]
    assert "conversion Parquet impossible" in rejets[0][1]
    (fichier,) = tmp_path.rglob("part-*.parquet")
    assert "binance.futures.trade.raw" in str(fichier)
    assert not list(tmp_path.rglob(".*.tmp"))


# --- validation --------------------------------------------------------------

@pytest.mark.parametrize("topic, record, attendu", [
    ("binance.futures.trade.raw", brut(), None),
    ("binance.futures.trade.raw", brut(received_at="abc"), "received_at"),
    ("binance.futures.trade.raw", brut(received_at=True), "received_at"),
    ("binance.futures.trade.raw", brut(received_at=10**20), "received_at"),
    ("binance.futures.trade.raw", brut(payload=None), "payload absent"),
    ("futures.booktop.v1", {"event_time": None, "bid_price": "1"}, None),
    ("futures.trade.v1", {"event_time": RECU, "price": "1"}, None),
    ("futures.trade.v1", {"event_time": "hier"}, "event_time"),
])
def test_valider(topic, record, attendu):
    raison = valider(topic, record)
    assert raison is None if attendu is None else attendu in raison


# --- quarantaine -------------------------------------------------------------

def test_quarantaine_ecrit_un_jsonl_relisible(tmp_path):
    quarantaine = Quarantaine(tmp_path, horloge=lambda: RECU / 1000)
    quarantaine.ajouter("binance.futures.trade.raw", "{pas du json", "JSON illisible : x")
    quarantaine.ajouter("futures.trade.v1", {"event_time": "hier"}, "event_time non entier")
    assert quarantaine.flush() == 2
    lignes = [json.loads(ligne) for f in sorted(tmp_path.rglob("*.jsonl")) for ligne in f.read_text().splitlines()]
    assert {ligne["topic"] for ligne in lignes} == {"binance.futures.trade.raw", "futures.trade.v1"}
    assert all("_quarantaine" in str(f) and "date=2026-11-10" in str(f) for f in tmp_path.rglob("*.jsonl"))
    assert len(quarantaine) == 0


# --- lecteur Kafka -----------------------------------------------------------

class FauxConsumer:
    def __init__(self, messages):
        self.messages = messages

    def consume(self, num_messages, timeout):
        messages, self.messages = self.messages, []
        return messages


def test_lecteur_confie_les_illisibles_au_lieu_de_les_jeter():
    illisibles = []
    lecteur = KafkaReader("localhost:1", "test", ["t"], on_illisible=lambda *a: illisibles.append(a))
    lecteur.consumer.close()
    lecteur.consumer = FauxConsumer([
        FauxMessageKafka("t", b'{"a": 1}'),
        FauxMessageKafka("t", b"{pas du json"),
        FauxMessageKafka("t", b"[1, 2]"),
        FauxMessageKafka("t", None),
    ])
    assert lecteur.poll_batch() == [("t", {"a": 1})]
    assert [(t, brut_) for t, brut_, _ in illisibles] == [("t", "{pas du json"), ("t", "[1, 2]"), ("t", "")]
    assert "pas un objet JSON" in illisibles[1][2]


# --- boucle du sink ----------------------------------------------------------

def test_sink_trie_ecrit_puis_commite(tmp_path):
    quarantaine = Quarantaine(tmp_path)
    writer = ParquetWriter(tmp_path, max_rows=1, rejeter=quarantaine.ajouter)
    lecteur = FauxLecteur([[
        ("binance.futures.trade.raw", brut()),
        ("binance.futures.trade.raw", brut(received_at="abc")),
    ]])
    archiver_en_continu(lecteur, writer, quarantaine, arret_apres(1))
    assert len(list(tmp_path.rglob("part-*.parquet"))) == 1
    (fichier_q,) = tmp_path.rglob("*.jsonl")
    assert "received_at" in fichier_q.read_text()
    assert lecteur.commits == 2


def test_sink_ne_commite_pas_si_l_ecriture_plante(tmp_path, monkeypatch):
    def disque_plein(table, chemin):
        raise OSError("disque plein")
    monkeypatch.setattr(pq, "write_table", disque_plein)
    writer = ParquetWriter(tmp_path, max_rows=1)
    lecteur = FauxLecteur([[("binance.futures.trade.raw", brut())]])
    with pytest.raises(OSError):
        archiver_en_continu(lecteur, writer, Quarantaine(tmp_path), arret_apres(1))
    assert lecteur.commits == 0
