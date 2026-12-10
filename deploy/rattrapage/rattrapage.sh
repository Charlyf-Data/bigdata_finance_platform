#!/usr/bin/env bash
# Reconstruit Silver et Gold d'une période à partir du Bronze archivé dans S3.
# C'est aussi la procédure de reprise après sinistre : le serveur peut tout reconstruire depuis S3.
#
# Usage (root) :
#   bigdata-rattrapage.sh --inventaire                      ce que S3 contient, sans rien copier
#   bigdata-rattrapage.sh 2026-11-01 2026-12-03             reconstruit du 1er novembre au 3 décembre
#
# Principe : pour chaque jour J, on supprime J-1, on rapatrie J+1 (J est déjà là), puis on construit
# Silver(J) et Gold(J-1, J). Au plus deux jours de Bronze sont sur le disque à la fois, et seulement les
# topics que Silver lit (pas le carnet d'ordres, le flux le plus lourd).
# Le Bronze rapatrié est monté en lecture seule ; S3 n'est jamais modifié (rclone copy depuis S3).
set -euo pipefail

TRANSIT="${TRANSIT:-/srv/bigdata/rattrapage}"
SILVER_DIR="${SILVER_DIR:-/srv/bigdata/silver}"
GOLD_DIR="${GOLD_DIR:-/srv/bigdata/gold}"
LIBRE_MIN_GO="${LIBRE_MIN_GO:-20}"
S3_ENV="${S3_ENV:-/etc/bigdata/s3.env}"
SILVER_ENV="${SILVER_ENV:-/etc/bigdata/silver.env}"
TOPICS=(
  binance.spot.trade.raw binance.futures.trade.raw binance.spot.kline.raw
  binance.futures.markprice.raw binance.futures.liquidation.raw binance.futures.open-interest.raw
)

# Clés S3 (variables RCLONE_CONFIG_BRONZE_*) et image : fichiers root 600, jamais dans Git
set -a
# shellcheck disable=SC1091
. "$S3_ENV"
set +a
: "${S3_BUCKET:?S3_BUCKET manquant}"
SILVER_IMAGE=$(grep '^SILVER_IMAGE=' "$SILVER_ENV" | cut -d= -f2-)
: "${SILVER_IMAGE:?SILVER_IMAGE manquant}"
DISTANT="bronze:${S3_BUCKET}"

filtres() {  # filtres rclone : les topics de Silver, pour un jour
  local jour="$1" t
  for t in "${TOPICS[@]}"; do printf -- '--include\n%s/date=%s/**\n' "$t" "$jour"; done
}

if [[ "${1:-}" == "--inventaire" ]]; then
  for t in "${TOPICS[@]}"; do
    jours=$(rclone lsf --dirs-only "${DISTANT}/${t}/" | sed -n 's|^date=\(.*\)/$|\1|p' | sort)
    printf '%-38s %3d jours, du %s au %s\n' "$t" "$(grep -c . <<<"$jours")" \
      "$(head -n1 <<<"$jours")" "$(tail -n1 <<<"$jours")"
  done
  rclone size "$DISTANT" $(for t in "${TOPICS[@]}"; do printf -- '--include %s/** ' "$t"; done)
  exit 0
fi

DEBUT="${1:?date de début AAAA-MM-JJ}"
FIN="${2:?date de fin AAAA-MM-JJ, incluse}"
date -u -d "$DEBUT" >/dev/null && date -u -d "$FIN" >/dev/null
[[ ! "$DEBUT" > "$FIN" ]] || { echo "début après la fin"; exit 2; }

rapatrier() {
  local jour="$1"
  mapfile -t f < <(filtres "$jour")
  rclone copy "$DISTANT" "$TRANSIT" "${f[@]}" --transfers 4
  rclone check "$DISTANT" "$TRANSIT" "${f[@]}" --one-way   # échoue si un fichier diffère
}

libre_go() { df -BG --output=avail "$TRANSIT" | tail -n1 | tr -dc '0-9'; }

install -d -m 755 "$TRANSIT"
trap 'rm -rf "$TRANSIT"' EXIT
echo "rattrapage du $DEBUT au $FIN, transit $TRANSIT, image $SILVER_IMAGE"
rapatrier "$DEBUT"

jour="$DEBUT"
echecs=0
while [[ ! "$jour" > "$FIN" ]]; do
  suivant=$(date -u -d "$jour + 1 day" +%F)
  veille=$(date -u -d "$jour - 1 day" +%F)
  if (( $(libre_go) < LIBRE_MIN_GO )); then
    echo "ARRÊT : moins de ${LIBRE_MIN_GO} Go libres"
    exit 1
  fi
  # J-1 n'est plus utile : Silver(J-1) est déjà construit, Gold ne lit que Silver
  for t in "${TOPICS[@]}"; do rm -rf "${TRANSIT:?}/${t}/date=${veille}"; done
  rapatrier "$suivant"
  echo "== $jour"
  code=0
  docker run --rm --name "rattrapage-${jour}" \
    --network none --memory 1g --cpus 2 --pids-limit 64 \
    --cap-drop ALL --security-opt no-new-privileges \
    --read-only --tmpfs /tmp \
    -v "${TRANSIT}:/data:ro" \
    -v "${SILVER_DIR}:/silver" \
    -v "${GOLD_DIR}:/gold" \
    -e GIT_COMMIT=rattrapage \
    --entrypoint python "$SILVER_IMAGE" \
    -m layers.run_couches --data-dir /data --silver-dir /silver --gold-dir /gold \
    --jour "$jour" --jours 1 || code=$?
  case "$code" in
    0) ;;
    75) echo "AVERTISSEMENT : $jour pas prêt (jour absent de S3 ?)" ;;
    *) echo "ÉCHEC : $jour, code $code"; echecs=$((echecs + 1)) ;;
  esac
  jour="$suivant"
done

echo "terminé : $echecs jour(s) en échec"
(( echecs == 0 ))
