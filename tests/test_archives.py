"""Tests de la source archives (data.binance.vision) et du complément qui l'utilise après l'API."""

import hashlib
import io
import json
import zipfile
from datetime import timedelta

import pyarrow.parquet as pq
import pytest

from common.errors import HistoriqueIndisponible
from exchanges.binance.archives import ArchiveBinance, ArchiveInvalide, url_jour
from exchanges.binance.normalize import normalize_trade_archive
from ingestion.complement import completer, connexion, deja_completes, detecter
from layers.silver.moteur import dossier_silver
from test_complement import RECU, VEILLE, FausseApi, donnees, natif, silver  # noqa: F401 - fixture
from test_silver_trades import JOUR, TOPIC

ENTETE = "agg_trade_id,price,quantity,first_trade_id,last_trade_id,transact_time,is_buyer_maker"


def ligne(i: int) -> str:
    """La ligne d'archive du trade i, identique au flux (voir `natif` dans test_complement)."""
    n = natif(i)
    return f"{i},{n['p']},{n['q']},{i * 10},{i * 10},{n['T']},false"


def zip_csv(nom: str, lignes: list[str], entete: bool = True) -> bytes:
    contenu = io.BytesIO()
    with zipfile.ZipFile(contenu, "w") as z:
        z.writestr(nom.replace(".zip", ".csv"), "\n".join(([ENTETE] if entete else []) + lignes) + "\n")
    return contenu.getvalue()


class FauxSite:
    """data.binance.vision en mémoire : url -> octets. Une url absente = fichier pas encore publié."""

    def __init__(self) -> None:
        self.fichiers: dict[str, bytes] = {}
        self.appels: list[str] = []

    def publier(self, jour, ids, *, entete=True, falsifier=False) -> None:
        url = url_jour("futures", "BTCUSDT", jour)
        contenu = zip_csv(url.rsplit("/", 1)[1], [ligne(i) for i in ids], entete)
        somme = hashlib.sha256(b"autre chose" if falsifier else contenu).hexdigest()
        self.fichiers[url] = contenu
        self.fichiers[url + ".CHECKSUM"] = f"{somme}  {url.rsplit('/', 1)[1]}\n".encode()

    def telecharger(self, url, destination) -> bool:
        self.appels.append(url)
        if url not in self.fichiers:
            return False
        destination.write_bytes(self.fichiers[url])
        return True


class ApiTropAncienne(FausseApi):
    def trades(self, marche, symbol, premier, dernier, jour=None):
        raise HistoriqueIndisponible("futures : trades trop anciens pour l'API")


@pytest.fixture
def site():
    s = FauxSite()
    s.publier(VEILLE, [1, 2, 3])
    s.publier(JOUR, range(4, 13))  # l'archive a tout, y compris ce que le flux a perdu
    return s


# ---------------------------------------------------------------- normaliseur


def test_normaliseur_archive_futures_et_spot_en_microsecondes():
    t = normalize_trade_archive("26129,0.01633102,4.70443515,27781,27781,1498793709153,True", "futures", "BTCUSDT")
    assert (t["trade_id"], t["aggressor_side"], t["trade_time"], t["event_time"]) == ("26129", "sell", 1498793709153, None)
    s = normalize_trade_archive("51175358,17.80,5.69,1,1,1735689600010866,False,True", "spot", "BNBUSDT")
    assert (s["trade_time"], s["aggressor_side"]) == (1735689600010, "buy")  # µs -> ms


# ---------------------------------------------------------------- source archives


def test_lit_la_plage_sur_la_veille_et_le_jour_en_un_telechargement_par_fichier(tmp_path, site):
    archive = ArchiveBinance(tmp_path, site.telecharger)
    trades = archive.trades("futures", "BTCUSDT", 3, 5, jour=JOUR)
    assert [t["a"] for t in trades] == [3, 4, 5] and trades[0]["T"] == natif(3)["T"] and trades[1]["m"] is False
    archive.trades("futures", "BTCUSDT", 6, 10, jour=JOUR)
    assert len(site.appels) == 4  # 2 zips + 2 sommes de contrôle, une seule fois
    assert json.loads(archive.charge_utile(trades[1])) == ligne(4)  # la ligne d'origine, intacte
    archive.fermer()
    assert list(tmp_path.iterdir()) == []


def test_sans_en_tete(tmp_path):
    s = FauxSite()
    s.publier(JOUR, range(4, 13), entete=False)
    assert [t["a"] for t in ArchiveBinance(tmp_path, s.telecharger).trades("futures", "BTCUSDT", 7, 9, jour=JOUR)] == [7, 8, 9]


def test_somme_de_controle_fausse_refuse_l_archive(tmp_path):
    s = FauxSite()
    s.publier(JOUR, range(4, 13), falsifier=True)
    with pytest.raises(ArchiveInvalide):
        ArchiveBinance(tmp_path, s.telecharger).trades("futures", "BTCUSDT", 7, 9, jour=JOUR)


def test_archives_pas_publiees_passent_la_main(tmp_path):
    with pytest.raises(HistoriqueIndisponible):
        ArchiveBinance(tmp_path, FauxSite().telecharger).trades("futures", "BTCUSDT", 7, 9, jour=JOUR)


# ---------------------------------------------------------------- complément : API puis archives


def lancer(tmp, sources):
    return completer(tmp / "data", tmp / "silver", [JOUR], ["futures"], sources, lambda: RECU,
                     travail=tmp / "transit")


def test_api_trop_ancienne_puis_archive_comble_le_trou(donnees, site, tmp_path):  # noqa: F811
    archive = ArchiveBinance(tmp_path / "transit", site.telecharger)
    (tmp_path / "transit").mkdir()
    r = lancer(donnees, [ApiTropAncienne(), archive])
    assert (r.trades_ecrits, r.erreurs, r.hors_sources) == (4, [], [])
    (fichier,) = r.fichiers
    lignes = pq.read_table(fichier).to_pylist()
    assert {x["kind"] for x in lignes} == {"trade-archive"}
    assert [json.loads(x["payload"]) for x in lignes] == [ligne(i) for i in (4, 7, 8, 9)]
    with connexion(donnees / "transit") as con:
        assert deja_completes(con, fichier.parent) == {4, 7, 8, 9}

    silver(donnees, JOUR)  # reconstruction : le trou est fermé, la source est tracée
    s = pq.read_table(dossier_silver(donnees / "silver", "trade", "futures", JOUR) / f"silver-{JOUR}.parquet").to_pylist()
    assert {x["trade_id"] for x in s if x["source"] == "archive"} == {4, 7, 8, 9}
    with connexion(donnees / "transit") as con:
        assert detecter(con, donnees / "silver", "futures", JOUR) == []


def test_api_d_abord_quand_elle_couvre(donnees, site, tmp_path):  # noqa: F811
    (tmp_path / "transit").mkdir()
    r = lancer(donnees, [FausseApi(), ArchiveBinance(tmp_path / "transit", site.telecharger)])
    assert r.trades_ecrits == 4 and site.appels == []  # les archives ne sont même pas téléchargées


def test_aucune_source_ne_couvre_pas_un_echec(donnees, tmp_path):  # noqa: F811
    (tmp_path / "transit").mkdir()
    r = lancer(donnees, [ApiTropAncienne(), ArchiveBinance(tmp_path / "transit", FauxSite().telecharger)])
    assert (r.erreurs, len(r.hors_sources), r.fichiers) == ([], 2, [])


def test_archive_invalide_est_un_echec(donnees, tmp_path):  # noqa: F811
    s = FauxSite()
    s.publier(VEILLE, [1, 2, 3])
    s.publier(JOUR, range(4, 13), falsifier=True)
    (tmp_path / "transit").mkdir()
    r = lancer(donnees, [ApiTropAncienne(), ArchiveBinance(tmp_path / "transit", s.telecharger)])
    assert r.fichiers == [] and r.erreurs and "ArchiveInvalide" in r.erreurs[0]


def test_bronze_du_jour_garde_son_principal(donnees, site, tmp_path):  # noqa: F811
    (tmp_path / "transit").mkdir()
    principal = donnees / "data" / TOPIC / f"date={JOUR}" / f"compacte-{JOUR}.parquet"
    avant = principal.read_bytes()
    lancer(donnees, [ApiTropAncienne(), ArchiveBinance(tmp_path / "transit", site.telecharger)])
    assert principal.read_bytes() == avant and VEILLE == JOUR - timedelta(days=1)


# ---------------------------------------------------------------- concordance du direct et des archives


def test_concordance_detecte_les_trous_et_les_divergences(donnees, site, tmp_path):  # noqa: F811
    from ingestion.concordance import comparer
    (tmp_path / "transit").mkdir()
    archive = ArchiveBinance(tmp_path / "transit", site.telecharger)
    c = comparer(donnees / "silver", archive, "futures", "BTCUSDT", JOUR)
    # archive 4-12, flux 5, 6, 10, 11, 12 : 4, 7, 8, 9 sont les trous du direct
    assert (c.archive, c.silver, c.communs, c.divergents, c.seulement_archive, c.seulement_silver) == (9, 5, 5, 0, 4, 0)
    assert c.conforme and not list((tmp_path / "transit").glob("*.csv"))

    s = FauxSite()
    s.publier(JOUR, range(4, 13))
    url = url_jour("futures", "BTCUSDT", JOUR)
    lignes = [ligne(i) if i != 10 else ligne(i).replace("97000.10", "97000.20") for i in range(4, 13)]
    contenu = zip_csv(url.rsplit("/", 1)[1], lignes)
    s.fichiers[url], s.fichiers[url + ".CHECKSUM"] = contenu, hashlib.sha256(contenu).hexdigest().encode()
    c = comparer(donnees / "silver", ArchiveBinance(tmp_path / "transit", s.telecharger), "futures", "BTCUSDT", JOUR)
    assert c.divergents == 1 and not c.conforme


def archive_modifiee(jour, modifier):
    """Site dont l'archive du jour reprend les trades 4 à 12, la ligne du trade 10 passée par `modifier`."""
    s = FauxSite()
    url = url_jour("futures", "BTCUSDT", jour)
    lignes = [modifier(ligne(i)) if i == 10 else ligne(i) for i in range(4, 13)]
    contenu = zip_csv(url.rsplit("/", 1)[1], lignes)
    s.fichiers[url], s.fichiers[url + ".CHECKSUM"] = contenu, hashlib.sha256(contenu).hexdigest().encode()
    return s


def test_concordance_v2_trade_elementaire_en_plus_dans_l_archive_est_inclus(donnees, tmp_path):  # noqa: F811
    """Le cas du 03/11 : même prix, heure et sens ; l'archive agrège un trade élémentaire de plus (f…l plus
    large) et sa quantité est plus grande. Le flux en est un sous-ensemble : écart inclus, jour conforme."""
    from ingestion.concordance import comparer
    (tmp_path / "transit").mkdir()

    def plus_large(x):
        a, p, q, f, l, t, m = x.split(",")
        return ",".join([a, p, "0.6", f, str(int(l) + 1), t, m])

    c = comparer(donnees / "silver", ArchiveBinance(tmp_path / "transit", archive_modifiee(JOUR, plus_large).telecharger),
                 "futures", "BTCUSDT", JOUR)
    assert (c.divergents, c.divergents_inclus, c.divergents_autres) == (1, 1, 0) and c.conforme


@pytest.mark.parametrize("modifier", [
    lambda x: x.replace(",0.5,", ",0.4,"),  # quantité plus petite dans l'archive : pas un sous-ensemble
    lambda x: x.replace(",false", ",true"),  # sens différent
    lambda x: x.replace("97000.10", "97000.20"),  # prix différent
    lambda x: ",".join(x.split(",")[:3] + [str(int(x.split(",")[3]) + 1)] + x.split(",")[4:]),  # plage plus étroite
], ids=["quantite_plus_petite", "sens", "prix", "plage_plus_etroite"])
def test_concordance_v2_autres_ecarts_restent_en_echec(donnees, tmp_path, modifier):  # noqa: F811
    from ingestion.concordance import comparer
    (tmp_path / "transit").mkdir()
    c = comparer(donnees / "silver", ArchiveBinance(tmp_path / "transit", archive_modifiee(JOUR, modifier).telecharger),
                 "futures", "BTCUSDT", JOUR)
    assert (c.divergents_inclus, c.divergents_autres, c.conforme) == (0, 1, False)


def test_concordance_ignore_un_jour_sans_archive(donnees, tmp_path):  # noqa: F811
    from ingestion.concordance import comparer
    (tmp_path / "transit").mkdir()
    assert comparer(donnees / "silver", ArchiveBinance(tmp_path / "transit", FauxSite().telecharger),
                    "futures", "BTCUSDT", JOUR) is None


def test_concordance_cli(donnees, site, tmp_path, monkeypatch):  # noqa: F811
    from ingestion import concordance
    (tmp_path / "transit").mkdir()
    monkeypatch.setattr(concordance, "ArchiveBinance", lambda transit: ArchiveBinance(transit, site.telecharger))
    argv = ["--silver-dir", str(donnees / "silver"), "--transit", str(tmp_path / "transit"),
            "--depuis", str(VEILLE), "--jusqu", str(JOUR)]
    assert concordance.main(argv) == concordance.OK
