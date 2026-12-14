#!/usr/bin/env bash
# Importe l'historique des aggTrades futures depuis les archives mensuelles publiques de Binance.
#
# Usage (root, lancé par systemd-run : plusieurs heures) :
#   bigdata-historique.sh 2021-01 2026-10      du plus récent au plus ancien : 2026-10, 2026-09, … 2021-01
#
# Pour chaque mois M :
#   1. téléchargement du zip et de son .CHECKSUM (seul conteneur avec du réseau), sha256 vérifié ;
#   2. envoi dans S3 sous archive/… (copie immuable, vérifiée) : le zip est la source de vérité de ces jours ;
#   3. Silver de chaque jour du mois (sans réseau) ; un jour déjà construit depuis le flux n'est jamais remplacé ;
#   4. Gold du mois et du 1er jour du mois suivant (son bord de la veille vient d'arriver) ;
#   5. suppression du zip et du CSV : un seul mois sur le disque à la fois.
# Ne pas chevaucher la compaction (01:30 UTC) ni la tâche de nuit (05:30 UTC) : le script s'arrête avant 01:15.
#
# Après le mois 2026-10 : le 01/11 avant le début de la collecte (55 525 trades) se comble par le complément,
# avec un budget relevé une seule fois (voir bigdata-rattrapage.sh, MAX_TRADES).
set -euo pipefail

TRANSIT="${TRANSIT:-/srv/bigdata/historique}"
SILVER_DIR="${SILVER_DIR:-/srv/bigdata/silver}"
GOLD_DIR="${GOLD_DIR:-/srv/bigdata/gold}"
LIBRE_MIN_GO="${LIBRE_MIN_GO:-40}"   # un mois de 2021 : plusieurs Go de zip, environ 4 fois plus en CSV
S3_ENV="${S3_ENV:-/etc/bigdata/s3.env}"
SILVER_ENV="${SILVER_ENV:-/etc/bigdata/silver.env}"
ARRET_UTC="${ARRET_UTC:-01:15}"       # heure UTC après laquelle aucun nouveau mois ne commence
MARCHE=futures
SYMBOL=BTCUSDT
UID_APP="${UID_APP:-10001}"   # utilisateur des conteneurs de l'image : il écrit dans le transit

set -a
# shellcheck disable=SC1090,SC1091
. "$S3_ENV"
set +a
: "${S3_BUCKET:?S3_BUCKET manquant}"
SILVER_IMAGE=$(grep '^SILVER_IMAGE=' "$SILVER_ENV" | cut -d= -f2-)
: "${SILVER_IMAGE:?SILVER_IMAGE manquant}"
DISTANT="bronze:${S3_BUCKET}"

DEBUT="${1:?premier mois AAAA-MM}"
FIN="${2:?dernier mois AAAA-MM, inclus}"
for m in "$DEBUT" "$FIN"; do
  [[ "$m" =~ ^[0-9]{4}-(0[1-9]|1[0-2])$ ]] || { echo "mois attendu au format AAAA-MM : $m"; exit 2; }
done
[[ ! "$DEBUT" > "$FIN" ]] || { echo "début après la fin"; exit 2; }

libre_go() { df -BG --output=avail "$TRANSIT" | tail -n1 | tr -dc '0-9'; }

sans_reseau() {  # $1 = nom, $2 = montages (silver-rw ou gold), puis les arguments de python
  local nom="$1" montages=()
  case "$2" in
    silver-rw) montages=(-v "${TRANSIT}:/transit" -v "${SILVER_DIR}:/silver") ;;
    gold) montages=(-v "${SILVER_DIR}:/silver:ro" -v "${GOLD_DIR}:/gold") ;;
  esac
  shift 2
  docker run --rm --name "$nom" \
    --network none --memory 1g --cpus 2 --pids-limit 64 \
    --cap-drop ALL --security-opt no-new-privileges \
    --read-only --tmpfs /tmp \
    "${montages[@]}" \
    -e GIT_COMMIT=historique \
    --entrypoint python "$SILVER_IMAGE" "$@"
}

importer_mois() {  # 0 succès, 1 échec
  local mois="$1" cle nom dossier code=0 lendemain jours
  nom="${SYMBOL}-aggTrades-${mois}.zip"
  # 1. téléchargement : le seul conteneur avec du réseau, et il ne voit que le transit
  cle=$(docker run --rm --name "historique-dl-${mois}" \
    --memory 512m --cpus 1 --pids-limit 64 \
    --cap-drop ALL --security-opt no-new-privileges \
    --read-only --tmpfs /tmp \
    -v "${TRANSIT}:/transit" \
    --entrypoint python "$SILVER_IMAGE" \
    -m ingestion.run_historique telecharger --mois "$mois" --transit /transit \
    --marche "$MARCHE" --symbol "$SYMBOL") || code=$?
  if (( code == 3 )); then echo "ÉCHEC : $mois pas (encore) publié"; return 1; fi
  if (( code != 0 )) || [[ "$cle" != archive/*"/${nom}" ]]; then echo "ÉCHEC : téléchargement de $mois"; return 1; fi
  dossier="${cle%/*}"

  # 2. S3 : jamais par-dessus un objet différent (--immutable), puis comparaison. --checksum : un mois relancé
  #    retélécharge son zip (même contenu, nouvelle date) ; il doit être reconnu comme déjà envoyé
  if ! rclone copy "$TRANSIT" "${DISTANT}/${dossier}" --include "$nom" --include "${nom}.CHECKSUM" --immutable --checksum \
    || ! rclone check "$TRANSIT" "${DISTANT}/${dossier}" --include "$nom" --include "${nom}.CHECKSUM" --one-way; then
    echo "ÉCHEC : envoi de $nom dans S3"
    return 1
  fi
  echo "archive envoyée dans S3 : ${cle}"

  # 3. Silver, sans réseau ; 4. Gold du mois et du lendemain de sa fin
  sans_reseau "historique-silver-${mois}" silver-rw -m ingestion.run_historique silver --mois "$mois" \
    --transit /transit --silver-dir /silver --marche "$MARCHE" --symbol "$SYMBOL" || code=$?
  rm -f "${TRANSIT:?}/${nom}" "${TRANSIT:?}/${nom}.CHECKSUM"
  if (( code != 0 )); then echo "ÉCHEC : Silver de $mois, code $code"; return 1; fi
  lendemain=$(date -u -d "${mois}-01 + 1 month" +%F)
  jours=$(( ( $(date -u -d "$lendemain" +%s) - $(date -u -d "${mois}-01" +%s) ) / 86400 ))
  sans_reseau "historique-gold-${mois}" gold -m layers.gold.run_gold --silver-dir /silver --gold-dir /gold \
    --jour "$lendemain" --jours "$jours" || code=$?
  case "$code" in
    0) ;;
    75) echo "AVERTISSEMENT : Gold du $lendemain pas prêt (mois suivant pas encore importé ?)" ;;
    *) echo "ÉCHEC : Gold de $mois, code $code"; return 1 ;;
  esac
  return 0
}

install -d -o "$UID_APP" -g "$UID_APP" -m 750 "$TRANSIT"
trap 'rm -rf "$TRANSIT"' EXIT
echo "historique $MARCHE $SYMBOL de $FIN à $DEBUT, transit $TRANSIT, image $SILVER_IMAGE"

mois="$FIN"
echecs=0
interrompu=0
while [[ ! "$mois" < "$DEBUT" ]]; do
  maintenant=$(date -u +%H:%M)
  if [[ ! "$maintenant" < "$ARRET_UTC" && "$maintenant" < "06:30" ]]; then
    echo "ARRÊT : $maintenant UTC, fenêtre des tâches de nuit ; reprendre à $mois"
    interrompu=1
    break
  fi
  if (( $(libre_go) < LIBRE_MIN_GO )); then
    echo "ARRÊT : moins de ${LIBRE_MIN_GO} Go libres ; reprendre à $mois"
    exit 1
  fi
  echo "== $mois"
  importer_mois "$mois" || echecs=$((echecs + 1))
  mois=$(date -u -d "${mois}-01 - 1 month" +%Y-%m)
done

echo "terminé : $echecs mois en échec"
(( echecs == 0 )) || exit 1
(( interrompu == 0 )) || exit 75
