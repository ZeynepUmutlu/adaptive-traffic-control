"""GECICI GELISTIRME ARACI (Spark degildir): trafik-ham -> 15 sn pencere -> trafik-metrikleri."""
import json
import math
import os
import time

import yaml
from kafka import KafkaConsumer, KafkaProducer


def load_yaml(p):
    with open(p, encoding="utf-8") as f:
        return yaml.safe_load(f)


cfg = load_yaml("config/thresholds.yaml")["thresholds"]
topics = load_yaml("config/topics.yaml")["topics"]
bs = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
W, LV = cfg["window_s"], cfg["levels"]


def level(occ, q):
    if occ >= LV["doluluk"]["yuksek"] or q >= LV["kuyruk_arac"]["yuksek"]:
        return "yuksek"
    if occ >= LV["doluluk"]["orta"] or q >= LV["kuyruk_arac"]["orta"]:
        return "orta"
    return "dusuk"


cons = KafkaConsumer(topics["raw"], bootstrap_servers=bs, group_id="stand-in-spark",
                     auto_offset_reset="latest",
                     value_deserializer=lambda b: json.loads(b.decode("utf-8")))
prod = KafkaProducer(bootstrap_servers=bs,
                     key_serializer=lambda k: k.encode("utf-8"),
                     value_serializer=lambda v: json.dumps(v).encode("utf-8"))
state = {}


def flush(key, st):
    rows = st["rows"]
    mean = lambda k: sum(r[k] for r in rows) / len(rows)
    sp = [r["ort_hiz"] for r in rows if r.get("ort_hiz") is not None]
    out = {"run_id": key[0], "mod": rows[0]["mod"], "kavsak_id": key[1],
           "pencere_bitis": st["end"], "kuyruk_arac": round(mean("kuyruk_arac"), 2),
           "kuyruk_m": round(mean("kuyruk_m"), 1), "ort_bekleme_s": round(mean("ort_bekleme_s"), 2),
           "ort_hiz": round(sum(sp) / len(sp), 2) if sp else None,
           "doluluk": round(mean("doluluk"), 3),
           "yogunluk_duzeyi": level(mean("doluluk"), mean("kuyruk_arac")),
           "en_yogun_yon": "yan" if mean("kuyruk_yan") > mean("kuyruk_ana") else "ana",
           "t0_max": max(r["t0"] for r in rows), "t1": int(time.time() * 1000)}
    prod.send(topics["metrics"], key=key[1], value=out)


print("[stand-in] dinliyor:", topics["raw"])
for rec in cons:
    m = rec.value
    key = (m["run_id"], m["kavsak_id"])
    end = math.ceil(m["sim_zamani"] / W) * W
    st = state.get(key)
    if st and end > st["end"]:
        flush(key, st)
        st = None
    if st is None:
        st = state[key] = {"end": end, "rows": []}
    st["rows"].append(m)
