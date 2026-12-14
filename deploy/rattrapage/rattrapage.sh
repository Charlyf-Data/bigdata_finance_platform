#!/usr/bin/env bash
# Reconstruit Silver et Gold d'une période à partir du Bronze archivé dans S3.
# C'est aussi la procédure de reprise après sinistre : le serveur peut tout reconstruire depuis S3.
#
# Usage (root) :
#   bigdata-rattrapage.sh --inventaire                      ce que S3 contient, sans rien copier
#   bigdata-rattrapage.sh 2026-11-01 2026-12-03             reconstruit du 1er novembre au 3 décembre
#   bigdata-rattrapage.sh --complement 2026-11-01 2026-12-03
#       idem, et comble aussi les trous de trades (API REST de Binance, puis archives publiques) : écrit dans
#       le Bronze du jour, envoyé dans S3 (copie immuable, vérifiée), puis Silver et Gold sont reconstruits.
#       Sans cette option, S3 n'est jamais modifié et aucun conteneur n'a de réseau.
#       Les jours encore dans le Bronze local reçoivent le même fichier. Ne pas lancer --complement sur
#       un jour que la tâche de nuit vient de compléter sans l'avoir encore envoyé dans S3 (conflit signalé).
#       MAX_TRADES (50000 par défaut) : budget de trades du complément par jour. À relever une seule fois
#       pour un trou exceptionnel, par exemple le 01/11/2026 avant le début de la collecte (55 525 trades) :
#       systemd-run --setenv MAX_TRADES=60000 … bigdata-rattrapage.sh --complement 2026-11-01 2026-11-01
#
# Principe : pour chaque jour J, on supprime J-1, on rapatrie J+1 (J est déjà là), puis on construit
# Silver(J) et Gold(J-1, J). Au plus deux jours de Bronze sont sur le disque à la fois, et seulement les
# topics que Silver lit (pas le carnet d'ordres, le flux le plus lourd).
# Le Bronze rapatrié est monté en lecture seule pour Silver ; sans --complement, S3 n'est jamais modifié.
set -euo pipefail

TRANSIT="${TRANSIT:-/srv/bigdata/rattrapage}"
DATA_DIR="${DATA_DIR:-/srv/bigdata/data}"   # Bronze local : le complément d'un jour encore sur le disque y est recopié
SILVER_DIR="${SILVER_DIR:-/srv/bigdata/silver}"
GOLD_DIR="${GOLD_DIR:-/srv/bigdata/gold}"
LIBRE_MIN_GO="${LIBRE_MIN_GO:-20}"
MAX_TRADES="${MAX_TRADES:-50000}"
[[ "$MAX_TRADES" =~ ^[0-9]+$ ]] || { echo "MAX_TRADES doit être un entier"; exit 2; }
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

COMPLEMENT=0
if [[ "${1:-}" == "--complement" ]]; then COMPLEMENT=1; shift; fi
TOPICS_TRADES=(binance.spot.trade.raw binance.futures.trade.raw)
UID_APP=10001   # utilisateur des conteneurs de l'image : il doit pouvoir écrire le complément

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

couches() {  # Silver(J) et Gold(J-1, J), sans réseau, Bronze en lecture seule
  docker run --rm --name "rattrapage-${1}" \
    --network none --memory 1g --cpus 2 --pids-limit 64 \
    --cap-drop ALL --security-opt no-new-privileges \
    --read-only --tmpfs /tmp \
    -v "${TRANSIT}:/data:ro" \
    -v "${SILVER_DIR}:/silver" \
    -v "${GOLD_DIR}:/gold" \
    -e GIT_COMMIT=rattrapage \
    --entrypoint python "$SILVER_IMAGE" \
    -m layers.run_couches --data-dir /data --silver-dir /silver --gold-dir /gold \
    --jour "$1" --jours 1
}

completer() {  # trous de trades de J -> API REST -> Bronze du transit -> S3 ; renvoie 0, ou 1 si un trou résiste
  local jour="$1" marqueur liste code=0 t
  marqueur=$(mktemp); liste=$(mktemp)
  for t in "${TOPICS_TRADES[@]}"; do
    [[ -d "${TRANSIT}/${t}" ]] && chown -R "${UID_APP}:${UID_APP}" "${TRANSIT}/${t}"
  done
  install -d -o "$UID_APP" -g "$UID_APP" -m 750 "${TRANSIT}/archives"
  docker run --rm --name "complement-${jour}" \
    --memory 1g --cpus 1 --pids-limit 64 \
    --cap-drop ALL --security-opt no-new-privileges \
    --read-only --tmpfs /tmp \
    -v "${TRANSIT}/binance.spot.trade.raw:/data/binance.spot.trade.raw" \
    -v "${TRANSIT}/binance.futures.trade.raw:/data/binance.futures.trade.raw" \
    -v "${SILVER_DIR}:/silver:ro" \
    -v "${TRANSIT}/archives:/transit" \
    --entrypoint python "$SILVER_IMAGE" \
    -m ingestion.run_complement --data-dir /data --silver-dir /silver --transit /transit \
    --jour "$jour" --jours 0 --max-trades "$MAX_TRADES" || code=$?
  # Les fichiers écrits par le complément : envoyés dans S3 tels quels, jamais par-dessus un fichier existant
  # (appelée derrière ||, la fonction ne s'arrête pas d'elle-même sur une erreur : chaque échec est noté)
  (cd "$TRANSIT" && find "${TOPICS_TRADES[@]}" -path "*/date=${jour}/compacte-*.parquet" -newer "$marqueur" \
    2>/dev/null) >"$liste" || true
  if [[ -s "$liste" ]]; then
    if rclone copy --files-from "$liste" --immutable --checksum "$TRANSIT" "$DISTANT" \
      && rclone check --files-from "$liste" --one-way "$TRANSIT" "$DISTANT"; then
      echo "complément envoyé dans S3 : $(paste -sd' ' "$liste")"
      # Jour encore présent dans le Bronze local : même fichier, sinon Silver local et S3 divergeraient
      while IFS= read -r f; do
        [[ -d "${DATA_DIR}/${f%/*}" ]] || continue
        if [[ ! -e "${DATA_DIR}/${f}" ]]; then
          # -p : même date que l'objet S3, sinon l'upload de nuit (--immutable) le croit modifié (incident du 14/12)
          install -p -o "$UID_APP" -g "$UID_APP" -m 644 "${TRANSIT}/${f}" "${DATA_DIR}/${f}"
          echo "complément recopié dans le Bronze local : ${f}"
        elif ! cmp -s "${TRANSIT}/${f}" "${DATA_DIR}/${f}"; then
          echo "ÉCHEC : ${f} existe déjà dans le Bronze local avec un autre contenu"
          code=1
        fi
      done <"$liste"
    else
      echo "ÉCHEC : envoi du complément dans S3 : $(paste -sd' ' "$liste")"
      # Silver ne doit lire que ce que S3 détient : sinon la reprise depuis S3 ne le reconstruirait pas
      while IFS= read -r f; do rm -f "${TRANSIT:?}/${f}"; done <"$liste"
      code=1
    fi
  fi
  rm -f "$marqueur" "$liste"
  return "$code"
}

install -d -m 755 "$TRANSIT"
trap 'rm -rf "$TRANSIT"' EXIT
echo "rattrapage du $DEBUT au $FIN, transit $TRANSIT, image $SILVER_IMAGE, complément $COMPLEMENT"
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
  couches "$jour" || code=$?
  if (( COMPLEMENT && code == 0 )); then
    completer "$jour" || { echo "ÉCHEC : complément du $jour incomplet"; echecs=$((echecs + 1)); }
    couches "$jour" || code=$?   # Silver et Gold du jour, avec le complément
  fi
  case "$code" in
    0) ;;
    75) echo "AVERTISSEMENT : $jour pas prêt (jour absent de S3 ?)" ;;
    *) echo "ÉCHEC : $jour, code $code"; echecs=$((echecs + 1)) ;;
  esac
  jour="$suivant"
done

echo "terminé : $echecs jour(s) en échec"
(( echecs == 0 ))
