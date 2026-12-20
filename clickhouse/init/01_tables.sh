#!/bin/bash
# Kalici tablolar. ClickHouse konteyneri ilk acilista calistirir
# (/docker-entrypoint-initdb.d). Zamanlar epoch ms; ts sutunlari Grafana icindir.
# Calistirma izni olmadan (git/zip ile kaybolabilir) ClickHouse bu dosyayi
# 'source' eder; ayarlar entrypoint'e sizmasin diye govde alt kabukta calisir.
(
set -euo pipefail

DB=${CLICKHOUSE_DB:-trafik}
CH=${CH:-clickhouse client --user "${CLICKHOUSE_USER:-default}" --password "${CLICKHOUSE_PASSWORD:-}" --multiquery}

$CH <<SQL
CREATE DATABASE IF NOT EXISTS ${DB};

-- trafik-ham: kavsak basina her simulasyon saniyesinde bir olcum
CREATE TABLE IF NOT EXISTS ${DB}.ham_olcumler
(
    run_id        String,
    mod           LowCardinality(String),
    senaryo       LowCardinality(String),
    seed          UInt32,
    kavsak_id     LowCardinality(String),
    sim_zamani    Float64,
    seq           UInt64,
    t0            UInt64,
    arac_sayisi   UInt32,
    kuyruk_arac   UInt32,
    kuyruk_ana    UInt32,
    kuyruk_yan    UInt32,
    kuyruk_m      Float32,
    ort_bekleme_s Float32,
    ort_hiz       Nullable(Float32),
    doluluk       Float32,
    aktif_plan    LowCardinality(String),
    ts            DateTime64(3) MATERIALIZED fromUnixTimestamp64Milli(toInt64(t0)),
    alinma        DateTime64(3) DEFAULT now64(3)
)
ENGINE = MergeTree
ORDER BY (run_id, kavsak_id, sim_zamani);

-- trafik-metrikleri: Spark'in kavsak basina pencere ciktisi.
-- Ayni pencere tekrar gelirse (Spark yeniden baslatma) en son t1 kalir.
CREATE TABLE IF NOT EXISTS ${DB}.metrikler
(
    run_id          String,
    mod             LowCardinality(String),
    kavsak_id       LowCardinality(String),
    pencere_bitis   Float64,
    kuyruk_arac     Float32,
    kuyruk_m        Float32,
    ort_bekleme_s   Float32,
    ort_hiz         Nullable(Float32),
    doluluk         Float32,
    yogunluk_duzeyi LowCardinality(String),
    en_yogun_yon    LowCardinality(String),
    t0_max          UInt64,
    t1              UInt64,
    ts              DateTime64(3) MATERIALIZED fromUnixTimestamp64Milli(toInt64(t1))
)
ENGINE = ReplacingMergeTree(t1)
ORDER BY (run_id, kavsak_id, pencere_bitis);

-- sinyal-komutlari: karar servisinin plan degisikligi kararlari
CREATE TABLE IF NOT EXISTS ${DB}.kararlar
(
    run_id    String,
    kavsak_id LowCardinality(String),
    eski_plan LowCardinality(String),
    yeni_plan LowCardinality(String),
    gerekce   String,
    t0        UInt64,
    t1        UInt64,
    t2        UInt64,
    ts        DateTime64(3) MATERIALIZED fromUnixTimestamp64Milli(toInt64(t2))
)
ENGINE = MergeTree
ORDER BY (run_id, kavsak_id, t2);

-- uygulanan-komutlar: actuator'un SUMO'da uyguladigi komutlar ve uctan uca gecikme
CREATE TABLE IF NOT EXISTS ${DB}.gecikme
(
    run_id      String,
    kavsak_id   LowCardinality(String),
    sim_zamani  Float64,
    eski_plan   LowCardinality(String),
    yeni_plan   LowCardinality(String),
    t0          UInt64,
    t1          UInt64,
    t2          UInt64,
    t3          UInt64,
    gecikme_ms  Int64 MATERIALIZED toInt64(t3) - toInt64(t0),  -- uctan uca
    spark_ms    Int64 MATERIALIZED toInt64(t1) - toInt64(t0),  -- uretim -> pencere ciktisi
    karar_ms    Int64 MATERIALIZED toInt64(t2) - toInt64(t1),  -- pencere -> karar
    uygulama_ms Int64 MATERIALIZED toInt64(t3) - toInt64(t2),  -- karar -> SUMO
    ts          DateTime64(3) MATERIALIZED fromUnixTimestamp64Milli(toInt64(t3))
)
ENGINE = MergeTree
ORDER BY (run_id, kavsak_id, t3);

-- Kosu listesi (Grafana run_id degiskeni ve sistem metrikleri icin)
CREATE VIEW IF NOT EXISTS ${DB}.kosular AS
SELECT
    run_id,
    any(mod)                                   AS mod,
    any(senaryo)                               AS senaryo,
    any(seed)                                  AS seed,
    fromUnixTimestamp64Milli(toInt64(min(t0))) AS baslangic,
    fromUnixTimestamp64Milli(toInt64(max(t0))) AS bitis,
    max(sim_zamani)                            AS sim_sure_s,
    count()                                    AS kayit,
    (max(t0) - min(t0)) / 1000.0               AS gercek_sure_s,
    count() / greatest((max(t0) - min(t0)) / 1000.0, 1) AS kayit_per_sn
FROM ${DB}.ham_olcumler
GROUP BY run_id;
SQL

echo "[clickhouse-init] tablolar hazir: ${DB}"
)
