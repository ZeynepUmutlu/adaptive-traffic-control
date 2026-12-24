"""Spark Structured Streaming: trafik-ham -> kavsak basina 15 sn pencere metrikleri -> trafik-metrikleri.

Pencereler SIMULASYON zamani (sim_zamani) uzerinden kurulur: pencere bitisi = ceil(sim_zamani / W) * W,
yani (0, 15], (15, 30], ... Her (run_id, kavsak_id) icin bir pencere, bir sonraki pencereye ait ilk olcum
geldiginde kapanir ve tek satir olarak yazilir (karar servisi ardisik pencereleri mesaj sayisiyla sayar).

Neden window() + watermark degil: sim_zamani her kosuda 0'dan baslar. Spark'in watermark'i tum akis icin
tek bir degerdir; bir kosu 3600 sn'ye ulastiktan sonra baslayan yeni kosunun tum olcumleri "gec" sayilip
atilirdi. Bu yuzden pencere durumu kosu+kavsak anahtari basina applyInPandasWithState ile tutulur.

Analiz katmanidir: sinyal karari VERMEZ, yalnizca metrik ve yogunluk duzeyi uretir.
Yapilandirma: config/topics.yaml, config/thresholds.yaml, ortam degiskenleri (asagida).
"""
import math
import os
import time

import pandas as pd
import yaml
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.streaming.state import GroupStateTimeout

CONFIG_DIR = os.environ.get("CONFIG_DIR", "config")

RAW_SCHEMA = T.StructType([
    T.StructField("run_id", T.StringType()),
    T.StructField("mod", T.StringType()),
    T.StructField("senaryo", T.StringType()),
    T.StructField("seed", T.LongType()),
    T.StructField("kavsak_id", T.StringType()),
    T.StructField("sim_zamani", T.DoubleType()),
    T.StructField("seq", T.LongType()),
    T.StructField("t0", T.LongType()),
    T.StructField("arac_sayisi", T.LongType()),
    T.StructField("kuyruk_arac", T.DoubleType()),
    T.StructField("kuyruk_ana", T.DoubleType()),
    T.StructField("kuyruk_yan", T.DoubleType()),
    T.StructField("kuyruk_m", T.DoubleType()),
    T.StructField("ort_bekleme_s", T.DoubleType()),
    T.StructField("ort_hiz", T.DoubleType()),
    T.StructField("doluluk", T.DoubleType()),
    T.StructField("aktif_plan", T.StringType()),
])

# trafik-metrikleri mesaji (docs/contracts.md, bolum 4)
OUT_SCHEMA = T.StructType([
    T.StructField("run_id", T.StringType()),
    T.StructField("mod", T.StringType()),
    T.StructField("kavsak_id", T.StringType()),
    T.StructField("pencere_bitis", T.LongType()),
    T.StructField("kuyruk_arac", T.DoubleType()),
    T.StructField("kuyruk_m", T.DoubleType()),
    T.StructField("ort_bekleme_s", T.DoubleType()),
    T.StructField("ort_hiz", T.DoubleType()),
    T.StructField("doluluk", T.DoubleType()),
    T.StructField("yogunluk_duzeyi", T.StringType()),
    T.StructField("en_yogun_yon", T.StringType()),
    T.StructField("t0_max", T.LongType()),
    T.StructField("t1", T.LongType()),
])
OUT_COLS = [f.name for f in OUT_SCHEMA.fields]

# Acik pencerenin birikimli durumu (anahtar basina)
STATE_SCHEMA = T.StructType([
    T.StructField("mod", T.StringType()),
    T.StructField("end", T.LongType()),
    T.StructField("n", T.LongType()),
    T.StructField("kuyruk_arac", T.DoubleType()),
    T.StructField("kuyruk_m", T.DoubleType()),
    T.StructField("ort_bekleme_s", T.DoubleType()),
    T.StructField("doluluk", T.DoubleType()),
    T.StructField("kuyruk_ana", T.DoubleType()),
    T.StructField("kuyruk_yan", T.DoubleType()),
    T.StructField("hiz_toplam", T.DoubleType()),
    T.StructField("hiz_n", T.LongType()),
    T.StructField("t0_max", T.LongType()),
])
SUMS = ["kuyruk_arac", "kuyruk_m", "ort_bekleme_s", "doluluk", "kuyruk_ana", "kuyruk_yan"]


def load_yaml(name):
    with open(os.path.join(CONFIG_DIR, name), encoding="utf-8") as f:
        return yaml.safe_load(f)


def make_level_fn(levels):
    """Yogunluk duzeyi: doluluk VEYA kuyruk esigi asilirsa o duzey (config/thresholds.yaml)."""
    occ, q = levels["doluluk"], levels["kuyruk_arac"]

    def level(m_occ, m_q):
        if m_occ >= occ["yuksek"] or m_q >= q["yuksek"]:
            return "yuksek"
        if m_occ >= occ["orta"] or m_q >= q["orta"]:
            return "orta"
        return "dusuk"
    return level


def make_window_fn(window_s, levels):
    level = make_level_fn(levels)

    def new_state(mod, end):
        return {"mod": mod, "end": end, "n": 0, **{k: 0.0 for k in SUMS},
                "hiz_toplam": 0.0, "hiz_n": 0, "t0_max": 0}

    def close(run_id, kavsak_id, st):
        n = st["n"]
        mean = {k: st[k] / n for k in SUMS}
        return {
            "run_id": run_id, "mod": st["mod"], "kavsak_id": kavsak_id,
            "pencere_bitis": int(st["end"]),
            "kuyruk_arac": round(mean["kuyruk_arac"], 2),
            "kuyruk_m": round(mean["kuyruk_m"], 1),
            "ort_bekleme_s": round(mean["ort_bekleme_s"], 2),
            "ort_hiz": round(st["hiz_toplam"] / st["hiz_n"], 2) if st["hiz_n"] else None,
            "doluluk": round(mean["doluluk"], 3),
            "yogunluk_duzeyi": level(mean["doluluk"], mean["kuyruk_arac"]),
            "en_yogun_yon": "yan" if mean["kuyruk_yan"] > mean["kuyruk_ana"] else "ana",
            "t0_max": int(st["t0_max"]),
            "t1": int(time.time() * 1000),
        }

    def fn(key, pdfs, state):
        run_id, kavsak_id = key
        out = []
        if state.hasTimedOut:
            # Kosu bitti ya da durdu: acik kalan son pencereyi kapat
            st = dict(zip(STATE_SCHEMA.names, state.get))
            state.remove()
            if st["n"]:
                out.append(close(run_id, kavsak_id, st))
        else:
            st = dict(zip(STATE_SCHEMA.names, state.get)) if state.exists else None
            for pdf in pdfs:
                for r in pdf.sort_values(["sim_zamani", "seq"]).itertuples(index=False):
                    end = int(math.ceil(r.sim_zamani / window_s) * window_s)
                    if st is not None and end < st["end"]:
                        continue  # kapanmis pencereye gec gelen olcum
                    if st is not None and end > st["end"]:
                        out.append(close(run_id, kavsak_id, st))
                        st = None
                    if st is None:
                        st = new_state(r.mod, end)
                    st["n"] += 1
                    for k in SUMS:
                        st[k] += float(getattr(r, k))
                    if not pd.isna(r.ort_hiz):
                        st["hiz_toplam"] += float(r.ort_hiz)
                        st["hiz_n"] += 1
                    st["t0_max"] = max(st["t0_max"], int(r.t0))
            if st is not None:
                state.update(tuple(st[k] for k in STATE_SCHEMA.names))
                state.setTimeoutDuration(int(os.environ.get("STATE_IDLE_TIMEOUT_S", "30")) * 1000)
        if out:
            yield pd.DataFrame(out, columns=OUT_COLS)

    return fn


def parse_raw(df_json):
    """value (JSON string) -> RAW_SCHEMA sutunlari; bozuk mesajlar atilir."""
    return (df_json
            .select(F.from_json(F.col("json"), RAW_SCHEMA).alias("m"))
            .select("m.*")
            .where(F.col("run_id").isNotNull() & F.col("kavsak_id").isNotNull()
                   & F.col("sim_zamani").isNotNull()))


def build_metrics(raw, thresholds):
    return (raw
            .groupBy("run_id", "kavsak_id")
            .applyInPandasWithState(
                make_window_fn(thresholds["window_s"], thresholds["levels"]),
                outputStructType=OUT_SCHEMA,
                stateStructType=STATE_SCHEMA,
                outputMode="append",
                timeoutConf=GroupStateTimeout.ProcessingTimeTimeout))


class ProgressLogger(StreamingQueryListener):
    """Islenen kayit/sn'yi loglar (sistem metrigi)."""

    def __init__(self, every_s=10):
        self.every_s, self.last = every_s, 0.0

    def onQueryStarted(self, event):
        print(f"[spark] sorgu basladi: {event.id}", flush=True)

    def onQueryProgress(self, event):
        p = event.progress
        if p.numInputRows and time.time() - self.last >= self.every_s:
            self.last = time.time()
            print(f"[spark] girdi={p.numInputRows} kayit, "
                  f"girdi_hizi={p.inputRowsPerSecond:.1f}/sn, islenen={p.processedRowsPerSecond:.1f}/sn, "
                  f"batch_ms={p.batchDuration}", flush=True)

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        print(f"[spark] sorgu bitti: {event.id} {event.exception or ''}", flush=True)


READY_FILE = os.environ.get("READY_FILE", "/tmp/spark-ready")


def main():
    if os.path.exists(READY_FILE):
        os.remove(READY_FILE)
    topics = load_yaml("topics.yaml")["topics"]
    thresholds = load_yaml("thresholds.yaml")["thresholds"]
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

    spark = (SparkSession.builder.appName("trafik-metrikleri")
             .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "4"))
             .getOrCreate())
    spark.sparkContext.setLogLevel(os.environ.get("SPARK_LOG_LEVEL", "WARN"))
    spark.streams.addListener(ProgressLogger())

    raw = parse_raw(spark.readStream.format("kafka")
                    .option("kafka.bootstrap.servers", bootstrap)
                    .option("subscribe", topics["raw"])
                    .option("startingOffsets", os.environ.get("STARTING_OFFSETS", "latest"))
                    .option("failOnDataLoss", "false")
                    .load()
                    .selectExpr("CAST(value AS STRING) AS json"))

    metrics = build_metrics(raw, thresholds)
    out = metrics.select(
        F.col("kavsak_id").alias("key"),
        F.to_json(F.struct(*OUT_COLS), {"ignoreNullFields": "false"}).alias("value"))

    query = (out.writeStream.format("kafka")
             .option("kafka.bootstrap.servers", bootstrap)
             .option("topic", topics["metrics"])
             .option("checkpointLocation", os.environ.get("CHECKPOINT_DIR", "/tmp/checkpoints/metrics"))
             .outputMode("append")
             .trigger(processingTime=os.environ.get("SPARK_TRIGGER", "1 second"))
             .start())
    print(f"[spark] {topics['raw']} -> {topics['metrics']} | pencere={thresholds['window_s']} sn | "
          f"kafka={bootstrap}", flush=True)
    with open(READY_FILE, "w") as f:  # compose healthcheck: sim runner ancak bundan sonra baslar
        f.write(query.id)
    query.awaitTermination()


if __name__ == "__main__":
    main()
