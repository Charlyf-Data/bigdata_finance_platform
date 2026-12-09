#!/usr/bin/env bash
# Couches Silver puis Gold, lancées par silver.timer après la compaction, l'envoi et la purge.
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

# Bronze monté en lecture seule : Silver ne peut ni modifier ni supprimer la source de vérité
journal=$(docker run --rm --name silver-nuit \
  --network none --memory 1g --cpus 2 --pids-limit 64 \
  --cap-drop ALL --security-opt no-new-privileges \
  --read-only --tmpfs /tmp \
  -v "${DATA_DIR}:/data:ro" \
  -v "${SILVER_DIR}:/silver" \
  -v "${GOLD_DIR}:/gold" \
  -e GIT_COMMIT="${commit}" \
  --entrypoint python "${SILVER_IMAGE}" \
  -m layers.run_couches --data-dir /data --silver-dir /silver --gold-dir /gold 2>&1)
code=$?

echo "${journal}"
corps="$(printf '%s\n' "${journal}" | tail -c 10000)"
case "${code}" in
  0)  ping_hc --data-raw "${corps}" "${HC_URL_SILVER}" ;;
  # Pas prêt : journalisé sans changer l'état du check. Deux nuits sans succès = alerte (délai de grâce).
  75) ping_hc --data-raw "${corps}" "${HC_URL_SILVER}/log" ;;
  *)  ping_hc --data-raw "${corps}" "${HC_URL_SILVER}/${code}" ;;
esac
exit "${code}"
