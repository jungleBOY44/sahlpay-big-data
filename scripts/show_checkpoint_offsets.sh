#!/usr/bin/env bash
export MSYS_NO_PATHCONV=1   # Git Bash (Windows) : ne pas convertir les chemins /opt/... en C:/...
# Partie 5 : contenu du dossier checkpoints/.../offsets de la requête Silver (dernier micro-batch)
cd "$(dirname "$0")/.."
CK=local/lake/checkpoints/${1:-silver_transactions_clean}
docker compose run --rm --no-deps mc "
  echo '== offsets/ =='; mc ls $CK/offsets/ | tail -5
  echo '== commits/ =='; mc ls $CK/commits/ | tail -5
  LAST=\$(mc ls $CK/commits/ | awk '{print \$NF}' | grep -E '^[0-9]+$' | sort -n | tail -1)
  echo \"== offsets/\$LAST ==\"; mc cat $CK/offsets/\$LAST; echo"
