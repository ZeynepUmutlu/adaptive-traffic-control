"""trafik-metrikleri -> esik karari -> sinyal-komutlari (Kafka servisi)."""
import json
import os
import time

import yaml
from decision import IntersectionController


def load_yaml(path):
    with open(path, encoding="utf-8") as f:
        return yaml.safe_load(f)


def main():
    from kafka import KafkaConsumer, KafkaProducer

    cfg = load_yaml("config/thresholds.yaml")["thresholds"]
    topics = load_yaml("config/topics.yaml")["topics"]
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

    consumer = KafkaConsumer(
        topics["metrics"], bootstrap_servers=bootstrap, group_id="controller",
        auto_offset_reset="latest",
        value_deserializer=lambda b: json.loads(b.decode("utf-8")))
    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"))

    controllers = {}
    print("[controller] basladi, dinliyor:", topics["metrics"])
    for rec in consumer:
        m = rec.value
        if m.get("mod") != "adaptive":
            continue  # sabit zamanli kosularda komut uretilmez
        ctrl = controllers.setdefault((m["run_id"], m["kavsak_id"]), IntersectionController(cfg))
        change = ctrl.update(m)
        if change:
            out = {"run_id": m["run_id"], "kavsak_id": m["kavsak_id"], **change,
                   "t0": m.get("t0_max"), "t1": m.get("t1"), "t2": int(time.time() * 1000)}
            producer.send(topics["commands"], key=m["kavsak_id"], value=out)
            print("[controller] komut:", out["kavsak_id"][-12:], out["eski_plan"], "->", out["yeni_plan"])


if __name__ == "__main__":
    main()
