#!/usr/bin/env bash
export MSYS_NO_PATHCONV=1   # Git Bash (Windows) : ne pas convertir les chemins /opt/... en C:/...
# Capture obligatoire : mc ls --recursive local/lake/  (couches Bronze, Silver, Gold)
cd "$(dirname "$0")/.."
docker compose run --rm --no-deps mc "mc ls --recursive local/lake/ ${1:-}"
