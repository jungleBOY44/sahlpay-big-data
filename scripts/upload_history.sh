#!/usr/bin/env bash
export MSYS_NO_PATHCONV=1   # Git Bash (Windows) : ne pas convertir les chemins /opt/... en C:/...
# Copie data/transactions_history.jsonl dans lake/bronze/history/ (Partie 2)
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose run --rm --no-deps mc "mc cp /data/transactions_history.jsonl local/lake/bronze/history/transactions_history.jsonl && mc ls local/lake/bronze/history/"
