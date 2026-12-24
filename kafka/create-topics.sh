#!/bin/bash
# config/topics.yaml icindeki her topic'i olusturur (varsa dokunmaz).
# Beklenen bicim:
#   topics:
#     raw: trafik-ham
set -euo pipefail

CONFIG=${TOPICS_FILE:-/config/topics.yaml}
BOOTSTRAP=${KAFKA_BOOTSTRAP:-kafka:19092}
PARTITIONS=${TOPIC_PARTITIONS:-3}
KT=/opt/kafka/bin/kafka-topics.sh

topics=$(grep -E '^[[:space:]]+[A-Za-z_]+:[[:space:]]*[^[:space:]#]+' "$CONFIG" \
  | sed -E 's/^[^:]+:[[:space:]]*//; s/[[:space:]]*#.*$//; s/^["'\'']//; s/["'\'']$//')

if [ -z "$topics" ]; then
  echo "[kafka-init] HATA: $CONFIG icinde topic bulunamadi" >&2
  exit 1
fi

for t in $topics; do
  $KT --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
      --topic "$t" --partitions "$PARTITIONS" --replication-factor 1
done

echo "[kafka-init] mevcut topic'ler:"
$KT --bootstrap-server "$BOOTSTRAP" --list
