#!/bin/bash
# Veri hattini SUMO olmadan test etmek icin ornek mesajlari Kafka'ya gonderir.
# Her topic icin /data/<topic adi>.jsonl dosyasi varsa, satirlari "anahtar<TAB>json" bicimindedir.
#
# Kullanim:
#   docker compose --profile test run --rm test-data                                   # dort topic
#   docker compose --profile test run --rm -e ONLY=raw -e RUN_ID=SPARK_TEST_1 test-data # yalnizca trafik-ham
#
# ONLY   : config/topics.yaml'daki anahtar(lar), virgulle (raw, metrics, commands, applied). Bos = hepsi.
# RUN_ID : mesajlardaki run_id bu degerle degistirilir (ayni veriyi farkli kosu adiyla tekrar gondermek icin).
set -euo pipefail

CONFIG=${TOPICS_FILE:-/config/topics.yaml}
BOOTSTRAP=${KAFKA_BOOTSTRAP:-kafka:19092}
DATA=${DATA_DIR:-/data}
ONLY=${ONLY:-}
RUN_ID=${RUN_ID:-TEST_S2_fixed_s11}
SRC_RUN_ID=TEST_S2_fixed_s11   # ornek dosyalardaki run_id

pairs=$(grep -E '^[[:space:]]+[A-Za-z_]+:[[:space:]]*[^[:space:]#]+' "$CONFIG" \
  | sed -E 's/^[[:space:]]+([A-Za-z_]+):[[:space:]]*/\1 /; s/[[:space:]]*#.*$//; s/["'\'']//g')

while read -r key t; do
  if [ -n "$ONLY" ] && [[ ",$ONLY," != *",$key,"* ]]; then
    continue
  fi
  f="$DATA/$t.jsonl"
  if [ ! -f "$f" ]; then
    echo "[test-data] $t: ornek dosya yok, atlandi"
    continue
  fi
  sed "s/\"$SRC_RUN_ID\"/\"$RUN_ID\"/g" "$f" \
    | /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server "$BOOTSTRAP" --topic "$t" \
        --property parse.key=true --property key.separator=$'\t'
  echo "[test-data] $t: $(wc -l < "$f") mesaj gonderildi (run_id=$RUN_ID)"
done <<< "$pairs"

echo "[test-data] bitti. ClickHouse birkac saniye icinde tablolara yazar."
