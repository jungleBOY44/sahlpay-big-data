#!/usr/bin/env bash
export MSYS_NO_PATHCONV=1   # Git Bash (Windows) : ne pas convertir les chemins /opt/... en C:/...
# Partie 5 : kafka-consumer-groups.sh --describe
#  - sahlpay-silver-monitor : offsets validés par le pipeline (recopiés depuis le checkpoint par un listener)
#  - --all-groups           : groupes créés par la source Kafka de Spark (aucun offset commité côté Kafka)
cd "$(dirname "$0")/.."
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --list
echo
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 \
  --describe --group "${1:-sahlpay-silver-monitor}"
echo
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic transactions
