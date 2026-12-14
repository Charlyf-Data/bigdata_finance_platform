"""Le script d'import mensuel, de bout en bout, avec un faux `docker` et un faux `rclone`.

Le faux docker exécute le vrai code Python (chemins des volumes traduits vers le disque du test) ;
seul le téléchargement est simulé : le test pose le zip du mois dans le transit, comme le ferait Binance.
Le faux rclone copie dans un dossier qui joue S3.
"""

import os
import shutil
import subprocess
import sys
from datetime import date
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from layers.gold.barres import dossier_gold
from layers.silver.moteur import dossier_silver
from test_historique import LIGNES, ecrire_zip

SCRIPT = Path(__file__).resolve().parent.parent / "deploy" / "historique" / "historique.sh"
pytestmark = pytest.mark.skipif(shutil.which("bash") is None, reason="bash absent")

FAUX_DOCKER = r"""#!/usr/bin/env bash
# Traduit les volumes -v hôte:conteneur[:ro], puis lance le vrai module Python.
echo "docker $*" >> "$JOURNAL"
args=("$@"); montages=(); cmd=(); i=0; module=0
while (( i < ${#args[@]} )); do
  a="${args[$i]}"
  if [[ "$a" == -v ]]; then montages+=("${args[$((i+1))]}"); i=$((i+2)); continue; fi
  if [[ "$a" == -m ]]; then module=1; fi
  (( module )) && cmd+=("$a")
  i=$((i+1))
done
traduits=()
for a in "${cmd[@]}"; do
  for m in "${montages[@]}"; do
    hote="${m%%:*}"; reste="${m#*:}"; dedans="${reste%%:*}"
    [[ "$a" == "$dedans" || "$a" == "$dedans"/* ]] && a="${hote}${a#"$dedans"}"
  done
  traduits+=("$a")
done
if [[ " ${traduits[*]} " == *" telecharger "* ]]; then
  [[ -n "${PAS_PUBLIE:-}" ]] && exit 3
  for m in "${montages[@]}"; do [[ "$m" == *:/transit ]] && cp "$ARCHIVES"/* "${m%%:*}/"; done
  mois=$(sed -n 's/.*--mois \([0-9-]*\).*/\1/p' <<<"${traduits[*]}")
  echo "archive/futures/um/monthly/aggTrades/BTCUSDT/BTCUSDT-aggTrades-${mois}.zip"
  exit 0
fi
cd "$DEPOT" && exec "$PYTHON" "${traduits[@]}"
"""

FAUX_RCLONE = r"""#!/usr/bin/env bash
echo "rclone $*" >> "$JOURNAL"
cmd=$1; shift
carte() { [[ $1 == bronze:* ]] && echo "$S3/${1#bronze:}" || echo "$1"; }
src=$(carte "$1"); dst=$(carte "$2"); shift 2
inclus=(); checksum=0
while (( $# )); do [[ $1 == --include ]] && inclus+=("$2"); [[ $1 == --checksum ]] && checksum=1; shift; done
# Comme le vrai rclone : la copie garde la date ; --immutable refuse un objet existant différent, et sans
# --checksum « différent » veut dire taille OU date (« Timestamp mismatch between immutable objects »)
case $cmd in
  copy) mkdir -p "$dst"; for f in "${inclus[@]}"; do
          if [[ -e "$dst/$f" ]]; then
            cmp -s "$src/$f" "$dst/$f" || { echo "immuable : $f"; exit 1; }
            (( checksum )) || ! [[ "$src/$f" -nt "$dst/$f" || "$src/$f" -ot "$dst/$f" ]] \
              || { echo "immuable (date) : $f"; exit 1; }
            continue
          fi
          cp -p "$src/$f" "$dst/$f"; done ;;
  check) [[ -n "${ECHEC_CHECK:-}" ]] && exit 1
         for f in "${inclus[@]}"; do cmp -s "$src/$f" "$dst/$f" || exit 1; done ;;
esac
"""


@pytest.fixture
def banc(tmp_path: Path) -> dict:
    bin_ = tmp_path / "bin"
    bin_.mkdir()
    for nom, contenu in (("docker", FAUX_DOCKER), ("rclone", FAUX_RCLONE)):
        (bin_ / nom).write_text(contenu)
        (bin_ / nom).chmod(0o755)
    etc = tmp_path / "etc"
    etc.mkdir()
    (etc / "s3.env").write_text("S3_BUCKET=seau\n")
    (etc / "silver.env").write_text("SILVER_IMAGE=image@sha256:abc\n")
    archives = tmp_path / "archives"
    archives.mkdir()
    ecrire_zip(archives, "BTCUSDT-aggTrades-2026-10.zip", LIGNES)
    env = {
        **os.environ, "PATH": f"{bin_}:{os.environ['PATH']}", "JOURNAL": str(tmp_path / "journal"),
        "DEPOT": str(SCRIPT.parent.parent.parent), "PYTHON": sys.executable, "ARCHIVES": str(archives),
        "S3": str(tmp_path / "s3"), "TRANSIT": str(tmp_path / "transit"), "SILVER_DIR": str(tmp_path / "silver"),
        "GOLD_DIR": str(tmp_path / "gold"), "S3_ENV": str(etc / "s3.env"), "SILVER_ENV": str(etc / "silver.env"),
        "LIBRE_MIN_GO": "0", "ARRET_UTC": "06:30", "UID_APP": str(os.getuid()),
        "PYTHONPATH": str(SCRIPT.parent.parent.parent),
    }
    return {"env": env, "racine": tmp_path}


def lancer(banc, *args, **env):
    return subprocess.run(["bash", str(SCRIPT), *args], env={**banc["env"], **env}, capture_output=True, text=True,
                          timeout=120)


def test_un_mois_jusqu_a_gold_et_s3(banc):
    r = lancer(banc, "2026-10", "2026-10")
    racine = banc["racine"]
    assert r.returncode == 0, r.stdout + r.stderr
    assert "terminé : 0 mois en échec" in r.stdout
    s3 = racine / "s3" / "seau" / "archive/futures/um/monthly/aggTrades/BTCUSDT"
    assert (s3 / "BTCUSDT-aggTrades-2026-10.zip").read_bytes() == (racine / "archives" / "BTCUSDT-aggTrades-2026-10.zip").read_bytes()
    assert (s3 / "BTCUSDT-aggTrades-2026-10.zip.CHECKSUM").exists()
    lignes = pq.read_table(dossier_silver(racine / "silver", "trade", "futures", date(2026, 10, 31))
                           / "silver-2026-10-31.parquet").to_pylist()
    assert [x["trade_id"] for x in lignes] == [101, 102, 103]
    assert (dossier_gold(racine / "gold", date(2026, 10, 31)) / "barres-2026-10-31.parquet").exists()
    assert not (racine / "transit").exists()  # tout est nettoyé
    journal = (racine / "journal").read_text()
    # moindre privilège : seul le téléchargement a du réseau, et il ne voit que le transit
    dl = [x for x in journal.splitlines() if "telecharger" in x]
    assert dl and "--network" not in dl[0] and "/silver" not in dl[0] and "/gold" not in dl[0]
    autres = [x for x in journal.splitlines() if x.startswith("docker") and "telecharger" not in x]
    assert len(autres) == 2 and all("--network none" in x for x in autres)
    assert all(":/silver:ro" in x for x in autres if "run_gold" in x)


def test_mois_relance_apres_envoi_dans_s3(banc):
    """Un mois relancé (coupure après l'envoi S3, panne de Silver…) retélécharge son zip : nouvelle date,
    même contenu. L'envoi doit le reconnaître comme déjà là, sinon le mois reste bloqué pour toujours."""
    assert lancer(banc, "2026-10", "2026-10").returncode == 0
    r = lancer(banc, "2026-10", "2026-10")
    assert r.returncode == 0, r.stdout + r.stderr
    assert "terminé : 0 mois en échec" in r.stdout


def test_mois_pas_publie_compte_en_echec(banc):
    r = lancer(banc, "2026-10", "2026-10", PAS_PUBLIE="1")
    assert r.returncode == 1 and "ÉCHEC : 2026-10 pas (encore) publié" in r.stdout
    assert not (banc["racine"] / "silver").exists()


def test_s3_en_echec_rien_dans_silver(banc):
    r = lancer(banc, "2026-10", "2026-10", ECHEC_CHECK="1")
    assert r.returncode == 1 and "ÉCHEC : envoi de BTCUSDT-aggTrades-2026-10.zip dans S3" in r.stdout
    assert not (banc["racine"] / "silver").exists()


def test_arguments_controles(banc):
    assert lancer(banc, "2026-13", "2026-10").returncode == 2
    assert lancer(banc, "2026-10", "2026-09").returncode == 2


def test_fenetre_des_taches_de_nuit_arrete_avant_de_commencer(banc):
    r = lancer(banc, "2026-10", "2026-10", ARRET_UTC="00:00")  # toute heure avant 06:30 est dans la fenêtre
    from datetime import UTC, datetime
    if datetime.now(UTC).strftime("%H:%M") < "06:30":
        assert r.returncode == 75 and "reprendre à 2026-10" in r.stdout
    else:
        assert r.returncode == 0
