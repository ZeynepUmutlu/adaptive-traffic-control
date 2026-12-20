#!/bin/bash
# Kafka topic'lerini ClickHouse tablolarina baglar: her topic icin bir Kafka
# motoru tablosu (ham JSON) + onu kalici tabloya yazan bir materialized view.
# Topic adlari config/topics.yaml'dan okunur, broker adresi KAFKA_BOOTSTRAP'ten.
# Calistirma izni olmadan (git/zip ile kaybolabilir) ClickHouse bu dosyayi
# 'source' eder; ayarlar entrypoint'e sizmasin diye govde alt kabukta calisir.
(
set -euo pipefail

DB=${CLICKHOUSE_DB:-trafik}
BROKER=${KAFKA_BOOTSTRAP:-kafka:19092}
TOPICS_FILE=${TOPICS_FILE:-/config/topics.yaml}
CH=${CH:-clickhouse client --user "${CLICKHOUSE_USER:-default}" --password "${CLICKHOUSE_PASSWORD:-}" --multiquery}

topic() {  # topic <anahtar>  -> topics.yaml'daki degeri
  local v
  v=$(grep -E "^[[:space:]]+$1:" "$TOPICS_FILE" | head -1 \
      | sed -E 's/^[^:]+:[[:space:]]*//; s/[[:space:]]*#.*$//; s/^["'\'']//; s/["'\'']$//')
  if [ -z "$v" ]; then echo "[clickhouse-init] HATA: $TOPICS_FILE icinde '$1' yok" >&2; exit 1; fi
  echo "$v"
}

T_RAW=$(topic raw)
T_METRICS=$(topic metrics)
T_COMMANDS=$(topic commands)
T_APPLIED=$(topic applied)

kafka_table() {  # kafka_table <tablo> <topic> <tuketici grubu>
  cat <<SQL
CREATE TABLE IF NOT EXISTS ${DB}.$1 (raw String)
ENGINE = Kafka
SETTINGS kafka_broker_list = '${BROKER}',
         kafka_topic_list = '$2',
         kafka_group_name = '$3',
         kafka_format = 'JSONAsString',
         kafka_num_consumers = 1,
         kafka_skip_broken_messages = 100,
         kafka_flush_interval_ms = 1000;
SQL
}

$CH <<SQL
$(kafka_table kafka_ham "$T_RAW" clickhouse-ham)
$(kafka_table kafka_metrikler "$T_METRICS" clickhouse-metrikler)
$(kafka_table kafka_kararlar "$T_COMMANDS" clickhouse-kararlar)
$(kafka_table kafka_uygulanan "$T_APPLIED" clickhouse-uygulanan)

CREATE MATERIALIZED VIEW IF NOT EXISTS ${DB}.mv_ham TO ${DB}.ham_olcumler AS
SELECT
    JSONExtractString(raw, 'run_id')                    AS run_id,
    JSONExtractString(raw, 'mod')                       AS mod,
    JSONExtractString(raw, 'senaryo')                   AS senaryo,
    JSONExtractUInt(raw, 'seed')                        AS seed,
    JSONExtractString(raw, 'kavsak_id')                 AS kavsak_id,
    JSONExtractFloat(raw, 'sim_zamani')                 AS sim_zamani,
    JSONExtractUInt(raw, 'seq')                         AS seq,
    JSONExtractUInt(raw, 't0')                          AS t0,
    JSONExtractUInt(raw, 'arac_sayisi')                 AS arac_sayisi,
    JSONExtractUInt(raw, 'kuyruk_arac')                 AS kuyruk_arac,
    JSONExtractUInt(raw, 'kuyruk_ana')                  AS kuyruk_ana,
    JSONExtractUInt(raw, 'kuyruk_yan')                  AS kuyruk_yan,
    JSONExtractFloat(raw, 'kuyruk_m')                   AS kuyruk_m,
    JSONExtractFloat(raw, 'ort_bekleme_s')              AS ort_bekleme_s,
    JSONExtract(raw, 'ort_hiz', 'Nullable(Float32)')    AS ort_hiz,
    JSONExtractFloat(raw, 'doluluk')                    AS doluluk,
    JSONExtractString(raw, 'aktif_plan')                AS aktif_plan
FROM ${DB}.kafka_ham;

CREATE MATERIALIZED VIEW IF NOT EXISTS ${DB}.mv_metrikler TO ${DB}.metrikler AS
SELECT
    JSONExtractString(raw, 'run_id')                    AS run_id,
    JSONExtractString(raw, 'mod')                       AS mod,
    JSONExtractString(raw, 'kavsak_id')                 AS kavsak_id,
    JSONExtractFloat(raw, 'pencere_bitis')              AS pencere_bitis,
    JSONExtractFloat(raw, 'kuyruk_arac')                AS kuyruk_arac,
    JSONExtractFloat(raw, 'kuyruk_m')                   AS kuyruk_m,
    JSONExtractFloat(raw, 'ort_bekleme_s')              AS ort_bekleme_s,
    JSONExtract(raw, 'ort_hiz', 'Nullable(Float32)')    AS ort_hiz,
    JSONExtractFloat(raw, 'doluluk')                    AS doluluk,
    JSONExtractString(raw, 'yogunluk_duzeyi')           AS yogunluk_duzeyi,
    JSONExtractString(raw, 'en_yogun_yon')              AS en_yogun_yon,
    JSONExtractUInt(raw, 't0_max')                      AS t0_max,
    JSONExtractUInt(raw, 't1')                          AS t1
FROM ${DB}.kafka_metrikler;

CREATE MATERIALIZED VIEW IF NOT EXISTS ${DB}.mv_kararlar TO ${DB}.kararlar AS
SELECT
    JSONExtractString(raw, 'run_id')                    AS run_id,
    JSONExtractString(raw, 'kavsak_id')                 AS kavsak_id,
    JSONExtractString(raw, 'eski_plan')                 AS eski_plan,
    JSONExtractString(raw, 'yeni_plan')                 AS yeni_plan,
    JSONExtractRaw(raw, 'gerekce')                      AS gerekce,
    JSONExtractUInt(raw, 't0')                          AS t0,
    JSONExtractUInt(raw, 't1')                          AS t1,
    JSONExtractUInt(raw, 't2')                          AS t2
FROM ${DB}.kafka_kararlar;

CREATE MATERIALIZED VIEW IF NOT EXISTS ${DB}.mv_uygulanan TO ${DB}.gecikme AS
SELECT
    JSONExtractString(raw, 'run_id')                    AS run_id,
    JSONExtractString(raw, 'kavsak_id')                 AS kavsak_id,
    JSONExtractFloat(raw, 'sim_zamani')                 AS sim_zamani,
    JSONExtractString(raw, 'eski_plan')                 AS eski_plan,
    JSONExtractString(raw, 'yeni_plan')                 AS yeni_plan,
    JSONExtractUInt(raw, 't0')                          AS t0,
    JSONExtractUInt(raw, 't1')                          AS t1,
    JSONExtractUInt(raw, 't2')                          AS t2,
    JSONExtractUInt(raw, 't3')                          AS t3
FROM ${DB}.kafka_uygulanan;
SQL

echo "[clickhouse-init] Kafka baglantilari hazir: ${BROKER} (${T_RAW}, ${T_METRICS}, ${T_COMMANDS}, ${T_APPLIED})"
)
