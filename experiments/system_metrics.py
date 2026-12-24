"""Veri hattindan gecen kosularin sistem metriklerini ClickHouse'tan toplar.

Cikti (experiments/results/):
  sistem.csv             kosu basina: kayit/sn, kayip mesaj, eksik pencere, uctan uca gecikme (ort, p50, p95, maks)
                         ve paylari (Spark, karar, uygulama)
  sistem_ozet.csv        mod (ve adaptifte senaryo) basina ozet; gecikme tum komutlar uzerinden
  gecikme_kayitlari.csv  her uygulanan komutun gecikmesi (grafikler icin)

Kullanim (konteynerde, kosular bittikten sonra):
  docker compose run --rm sim-runner python experiments/system_metrics.py
Baglanti: CLICKHOUSE_HOST, CLICKHOUSE_HTTP_PORT, CLICKHOUSE_USER, CLICKHOUSE_PASSWORD, CLICKHOUSE_DB
"""
import csv
import glob
import json
import os
import statistics
import urllib.request

import yaml

OUT_DIR = "experiments/results"
DB = os.environ.get("CLICKHOUSE_DB", "trafik")


def load_yaml(path):
    with open(path, encoding="utf-8") as f:
        return yaml.safe_load(f)


def query(sql):
    """SQL -> satir listesi (dict). Test icin SYSTEM_METRICS_CHDB ile gomulu ClickHouse kullanilabilir."""
    local = os.environ.get("SYSTEM_METRICS_CHDB")
    if local:
        from chdb import session
        global _sess
        if "_sess" not in globals():
            _sess = session.Session(local)
        data = _sess.query(sql.replace("{db}.", DB + "."), "JSONEachRow").data()
    else:
        url = "http://{}:{}/".format(os.environ.get("CLICKHOUSE_HOST", "clickhouse"),
                                     os.environ.get("CLICKHOUSE_HTTP_PORT", "8123"))
        req = urllib.request.Request(url, data=(sql.replace("{db}.", DB + ".") + " FORMAT JSONEachRow").encode(),
                                     headers={"X-ClickHouse-User": os.environ.get("CLICKHOUSE_USER", "trafik"),
                                              "X-ClickHouse-Key": os.environ.get("CLICKHOUSE_PASSWORD", "trafik")})
        with urllib.request.urlopen(req, timeout=60) as r:
            data = r.read().decode("utf-8")
    return [json.loads(line) for line in data.splitlines() if line.strip()]


def pipeline_runs():
    """out/ altindaki tamamlanmis, veri hattindan gecmis kosular; (senaryo, mod, tohum) basina en yenisi."""
    latest = {}
    for mp in glob.glob("out/*/meta.json"):
        with open(mp, encoding="utf-8") as f:
            m = json.load(f)
        if not m.get("tamamlandi") or not m.get("veri_hatti", m.get("mod") == "adaptive"):
            continue
        m["mtime"] = os.path.getmtime(mp)
        k = (m["senaryo"], m["mod"], m["seed"])
        if k not in latest or m["mtime"] > latest[k]["mtime"]:
            latest[k] = m
    return sorted(latest.values(), key=lambda m: (m["mod"], m["senaryo"], m["seed"]))


def run_metrics(run_id, window_s):
    r = {"run_id": run_id}
    h = query(f"""
        SELECT count() AS mesaj,
               (max(t0) - min(t0)) / 1000 AS gercek_sure_s,
               max(sim_zamani) AS sim_sure_s
        FROM {{db}}.ham_olcumler WHERE run_id = '{run_id}'""")[0]
    k = query(f"""
        SELECT sum(greatest(toInt64(mx) - toInt64(u), 0)) AS kayip_mesaj
        FROM (SELECT max(seq) AS mx, uniqExact(seq) AS u FROM {{db}}.ham_olcumler
              WHERE run_id = '{run_id}' GROUP BY kavsak_id)""")[0]
    w = query(f"""
        SELECT sum(n) AS pencere, sum(greatest(toInt64(beklenen) - toInt64(n), 0)) AS eksik_pencere
        FROM (
            SELECT h.kavsak_id, toUInt64(floor(h.ms / {window_s})) AS beklenen, ifNull(m.n, 0) AS n
            FROM (SELECT kavsak_id, max(sim_zamani) AS ms FROM {{db}}.ham_olcumler
                  WHERE run_id = '{run_id}' GROUP BY kavsak_id) AS h
            LEFT JOIN (SELECT kavsak_id, count() AS n FROM {{db}}.metrikler FINAL
                       WHERE run_id = '{run_id}' GROUP BY kavsak_id) AS m USING (kavsak_id)
        )""")[0]
    g = query(f"""
        SELECT count() AS komut,
               avg(gecikme_ms) AS gecikme_ort_ms,
               quantile(0.5)(gecikme_ms) AS gecikme_p50_ms,
               quantile(0.95)(gecikme_ms) AS gecikme_p95_ms,
               max(gecikme_ms) AS gecikme_max_ms,
               avg(spark_ms) AS spark_ms, avg(karar_ms) AS karar_ms, avg(uygulama_ms) AS uygulama_ms
        FROM {{db}}.gecikme WHERE run_id = '{run_id}'""")[0]
    mesaj, sure = int(h["mesaj"]), float(h["gercek_sure_s"] or 0)
    r.update({
        "mesaj": mesaj,
        "gercek_sure_s": round(sure, 1),
        "kayit_sn": round(mesaj / sure, 2) if sure else None,
        "kayip_mesaj": int(k["kayip_mesaj"] or 0),
        "pencere": int(w["pencere"] or 0),
        "eksik_pencere": int(w["eksik_pencere"] or 0),
        "komut": int(g["komut"]),
    })
    for c in ["gecikme_ort_ms", "gecikme_p50_ms", "gecikme_p95_ms", "gecikme_max_ms", "spark_ms", "karar_ms",
              "uygulama_ms"]:
        v = g[c]
        r[c] = round(float(v), 1) if r["komut"] and v is not None and str(v) != "nan" else None
    return r


def main():
    window_s = load_yaml("config/thresholds.yaml")["thresholds"]["window_s"]
    runs = pipeline_runs()
    if not runs:
        raise SystemExit("Veri hattindan gecmis tamamlanmis kosu bulunamadi (out/*/meta.json)")
    os.makedirs(OUT_DIR, exist_ok=True)

    rows = []
    for m in runs:
        r = run_metrics(m["run_id"], window_s)
        if not r["mesaj"]:
            print(f"[sistem] UYARI: {m['run_id']} ClickHouse'ta yok, atlandi")
            continue
        rows.append({"senaryo": m["senaryo"], "mod": m["mod"], "seed": m["seed"], "hiz": m.get("hiz"), **r})
    cols = list(rows[0].keys())
    with open(os.path.join(OUT_DIR, "sistem.csv"), "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        w.writerows(rows)

    ids = "', '".join(r["run_id"] for r in rows)
    lat = query(f"""
        SELECT run_id, kavsak_id, sim_zamani, eski_plan, yeni_plan, gecikme_ms, spark_ms, karar_ms, uygulama_ms
        FROM {{db}}.gecikme WHERE run_id IN ('{ids}') ORDER BY run_id, sim_zamani""")
    meta = {r["run_id"]: r for r in rows}
    with open(os.path.join(OUT_DIR, "gecikme_kayitlari.csv"), "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["senaryo", "seed", "run_id", "kavsak_id", "sim_zamani", "eski_plan", "yeni_plan",
                    "gecikme_ms", "spark_ms", "karar_ms", "uygulama_ms"])
        for x in lat:
            m = meta[x["run_id"]]
            w.writerow([m["senaryo"], m["seed"], x["run_id"], x["kavsak_id"], x["sim_zamani"], x["eski_plan"],
                        x["yeni_plan"], x["gecikme_ms"], x["spark_ms"], x["karar_ms"], x["uygulama_ms"]])

    def summarize(label, rs, ls):
        g = [float(x["gecikme_ms"]) for x in ls]
        q = statistics.quantiles(g, n=20, method="inclusive") if len(g) >= 2 else g
        return {"grup": label, "kosu": len(rs),
                "kayit_sn_ort": round(statistics.mean(r["kayit_sn"] for r in rs), 2),
                "kayip_mesaj_toplam": sum(r["kayip_mesaj"] for r in rs),
                "eksik_pencere_toplam": sum(r["eksik_pencere"] for r in rs),
                "komut_toplam": len(g),
                "gecikme_ort_ms": round(statistics.mean(g), 1) if g else None,
                "gecikme_p95_ms": round(q[-1], 1) if g else None,
                "gecikme_max_ms": round(max(g), 1) if g else None,
                "spark_ms_ort": round(statistics.mean(float(x["spark_ms"]) for x in ls), 1) if g else None,
                "karar_ms_ort": round(statistics.mean(float(x["karar_ms"]) for x in ls), 1) if g else None,
                "uygulama_ms_ort": round(statistics.mean(float(x["uygulama_ms"]) for x in ls), 1) if g else None}

    summ = []
    for mod in sorted({r["mod"] for r in rows}):
        rs = [r for r in rows if r["mod"] == mod]
        summ.append(summarize(mod, rs, [x for x in lat if meta[x["run_id"]]["mod"] == mod]))
        if mod == "adaptive":
            for sc in sorted({r["senaryo"] for r in rs}):
                rss = [r for r in rs if r["senaryo"] == sc]
                ids_sc = {r["run_id"] for r in rss}
                summ.append(summarize(f"adaptive {sc}", rss, [x for x in lat if x["run_id"] in ids_sc]))
    with open(os.path.join(OUT_DIR, "sistem_ozet.csv"), "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(summ[0].keys()))
        w.writeheader()
        w.writerows(summ)

    print(f"{'grup':12}{'kosu':>5}{'kayit/sn':>10}{'kayip':>7}{'eksik':>7}{'komut':>7}"
          f"{'ort ms':>9}{'p95 ms':>9}{'spark':>8}{'karar':>7}{'uygul.':>8}")
    for s in summ:
        f = lambda v: "-" if v is None else f"{v:g}"
        print(f"{s['grup']:12}{s['kosu']:>5}{f(s['kayit_sn_ort']):>10}{s['kayip_mesaj_toplam']:>7}"
              f"{s['eksik_pencere_toplam']:>7}{s['komut_toplam']:>7}{f(s['gecikme_ort_ms']):>9}"
              f"{f(s['gecikme_p95_ms']):>9}{f(s['spark_ms_ort']):>8}{f(s['karar_ms_ort']):>7}"
              f"{f(s['uygulama_ms_ort']):>8}")
    print(f"[sistem] yazildi: {OUT_DIR}/sistem.csv, sistem_ozet.csv, gecikme_kayitlari.csv ({len(rows)} kosu)")


if __name__ == "__main__":
    main()
