#!/usr/bin/env bash
# Couches Silver puis Gold, complément des trous de trades, puis reconstruction des jours complétés.
# Lancé par silver.timer après la compaction, l'envoi et la purge.
# Configuration dans silver.env (EnvironmentFile du service, root 600) : jamais dans Git.
set -uo pipefail   # pas de -e : on doit récupérer le code de sortie pour Healthchecks

: "${SILVER_IMAGE:?SILVER_IMAGE manquant}"
: "${HC_URL_SILVER:?HC_URL_SILVER manquant}"
DATA_DIR="${DATA_DIR:-/srv/bigdata/data}"
SILVER_DIR="${SILVER_DIR:-/srv/bigdata/silver}"
GOLD_DIR="${GOLD_DIR:-/srv/bigdata/gold}"

ping_hc() { curl -fsS -m 10 --retry 3 "$@" >/dev/null || true; }   # un ping raté ne doit pas faire échouer Silver

for dossier in "${SILVER_DIR}" "${GOLD_DIR}"; do
  if [[ ! -d "${dossier}" ]]; then
    ping_hc --data-raw "dossier introuvable : ${dossier}" "${HC_URL_SILVER}/1"
    exit 1
  fi
done

# Commit du code (label posé par la CI) : écrit dans chaque manifeste, on sait quel code a produit quoi
commit=$(docker image inspect --format '{{ index .Config.Labels "org.opencontainers.image.revision" }}' \
  "${SILVER_IMAGE}" 2>/dev/null || true)
[[ -z "${commit}" || "${commit}" == "<no value>" ]] && commit="inconnu"

couches() {
  # Bronze monté en lecture seule : Silver ne peut ni modifier ni supprimer la source de vérité
  docker run --rm --name silver-nuit \
    --network none --memory 1g --cpus 2 --pids-limit 64 \
    --cap-drop ALL --security-opt no-new-privileges \
    --read-only --tmpfs /tmp \
    -v "${DATA_DIR}:/data:ro" \
    -v "${SILVER_DIR}:/silver" \
    -v "${GOLD_DIR}:/gold" \
    -e GIT_COMMIT="${commit}" \
    --entrypoint python "${SILVER_IMAGE}" \
    -m layers.run_couches --data-dir /data --silver-dir /silver --gold-dir /gold 2>&1
}

TRANSIT_ARCHIVES="${TRANSIT_ARCHIVES:-/srv/bigdata/transit-archives}"

complement() {
  # Seul conteneur de nuit avec du réseau (API publique de Binance, puis archives data.binance.vision).
  # Il lit Silver et n'écrit que dans les deux dossiers raw des trades et dans son dossier de transit
  # (archives téléchargées, vidé en fin d'exécution) : jamais le reste du Bronze, ni Silver, ni Gold.
  install -d -o 10001 -g 10001 -m 750 "${TRANSIT_ARCHIVES}"
  docker run --rm --name complement-nuit \
    --memory 1g --cpus 1 --pids-limit 64 \
    --cap-drop ALL --security-opt no-new-privileges \
    --read-only --tmpfs /tmp \
    -v "${DATA_DIR}/binance.spot.trade.raw:/data/binance.spot.trade.raw" \
    -v "${DATA_DIR}/binance.futures.trade.raw:/data/binance.futures.trade.raw" \
    -v "${SILVER_DIR}:/silver:ro" \
    -v "${TRANSIT_ARCHIVES}:/transit" \
    --entrypoint python "${SILVER_IMAGE}" \
    -m ingestion.run_complement --data-dir /data --silver-dir /silver --transit /transit 2>&1
}

# 1. Silver puis Gold ; 2. complément des trous de trades ; 3. Silver et Gold à nouveau : seuls les jours
# complétés sont reconstruits (filiation), les autres sont « déjà à jour » en quelques secondes.
journal=$(couches); code=$?
journal_complement=$(complement); code_complement=$?
journal_final=$(couches); code=$?
# Un trou non complété (API injoignable, réponse incohérente) fait échouer la nuit : il faut le voir
if (( code_complement != 0 && (code == 0 || code == 75) )); then
  code=1
fi

journal="$(printf '%s\n== complément (code %s)\n%s\n== reconstruction\n%s\n' \
  "${journal}" "${code_complement}" "${journal_complement}" "${journal_final}")"
echo "${journal}"
corps="$(printf '%s\n' "${journal}" | tail -c 10000)"
case "${code}" in
  0)  ping_hc --data-raw "${corps}" "${HC_URL_SILVER}" ;;
  # Pas prêt : journalisé sans changer l'état du check. Deux nuits sans succès = alerte (délai de grâce).
  75) ping_hc --data-raw "${corps}" "${HC_URL_SILVER}/log" ;;
  *)  ping_hc --data-raw "${corps}" "${HC_URL_SILVER}/${code}" ;;
esac
exit "${code}"
