#!/usr/bin/env bash
export MSYS_NO_PATHCONV=1   # Git Bash (Windows) : ne pas convertir les chemins /opt/... en C:/...
# Partie 6 : lance le code GraphX (Scala) dans spark-shell, sur le master du cluster.
# Le fichier source est chargé tel quel (-i), puis SahlPayGraphX.main est appelé.
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose exec -T spark-master bash -c '
  { cat /opt/graphx/src/main/scala/SahlPayGraphX.scala
    printf "\nSahlPayGraphX.main(Array())\nSystem.exit(0)\n"; } > /tmp/graphx_run.scala
  /opt/spark/bin/spark-shell --master spark://spark-master:7077 --name SahlPay-P6-GraphX \
    --conf spark.cores.max=2 --conf spark.ui.showConsoleProgress=false -i /tmp/graphx_run.scala' 2>&1 | tee results/part6_graphx_output.txt
