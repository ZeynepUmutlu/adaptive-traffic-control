#!/bin/bash
# Veri hattini SUMO olmadan test etmek icin ornek mesajlari Kafka'ya gonderir.
# Her topic icin /data/<topic adi>.jsonl dosyasi varsa, satirlari "anahtar<TAB>json" bicimindedir.
# Kullanim: docker compose --profile test run --rm test-data
set -euo pipefail

CONFIG=${TOPICS_FILE:-/config/topics.yaml}
BOOTSTRAP=${KAFKA_BOOTSTRAP:-kafka:19092}
DATA=${DATA_DIR:-/data}

topics=$(grep -E '^[[:space:]]+[A-Za-z_]+:[[:space:]]*[^[:space:]#]+' "$CONFIG" \
  | sed -E 's/^[^:]+:[[:space:]]*//; s/[[:space:]]*#.*$//; s/^["'\'']//; s/["'\'']$//')

for t in $topics; do
  f="$DATA/$t.jsonl"
  if [ ! -f "$f" ]; then
    echo "[test-data] $t: ornek dosya yok, atlandi"
    continue
  fi
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server "$BOOTSTRAP" --topic "$t" \
    --property parse.key=true --property key.separator=$'\t' < "$f"
  echo "[test-data] $t: $(wc -l < "$f") mesaj gonderildi"
done

echo "[test-data] bitti. ClickHouse birkac saniye icinde tablolara yazar."
