"""out/ altindaki tamamlanmis (3600 sn) kosulari ozetler; sabit/adaptif yuzde degisimi hesaplar."""
import csv
import glob
import json
import os
import statistics
import xml.etree.ElementTree as ET

LOWER = ["bekleme_s", "kayip_s", "seyahat_s", "durus", "kuyruk_ort", "kuyruk_max"]
HIGHER = ["throughput", "ort_hiz"]


def load_run(d):
    mp = os.path.join(d, "meta.json")
    if not os.path.exists(mp):
        return None
    with open(mp, encoding="utf-8") as f:
        meta = json.load(f)
    if not meta.get("tamamlandi") or meta.get("duration") != 3600:
        return None
    n = 0
    wait = loss = dur = dist = stops = 0.0
    for _, el in ET.iterparse(os.path.join(d, "tripinfo.xml"), events=("end",)):
        if el.tag == "tripinfo":
            n += 1
            wait += float(el.get("waitingTime"))
            loss += float(el.get("timeLoss"))
            dur += float(el.get("duration"))
            dist += float(el.get("routeLength"))
            stops += int(el.get("waitingCount", 0))
            el.clear()
    with open(os.path.join(d, "queue.csv"), encoding="utf-8") as f:
        qs = [float(r["kuyruk_arac"]) for r in csv.DictReader(f)]
    return {"senaryo": meta["senaryo"], "mod": meta["mod"], "seed": meta["seed"],
            "mtime": os.path.getmtime(d), "throughput": n,
            "bekleme_s": wait / n, "kayip_s": loss / n, "seyahat_s": dur / n,
            "durus": stops / n, "ort_hiz": dist / dur if dur else 0.0,
            "kuyruk_ort": statistics.mean(qs), "kuyruk_max": max(qs)}


latest = {}
for d in glob.glob("out/*/"):
    r = load_run(d)
    if r:
        k = (r["senaryo"], r["mod"], r["seed"])
        if k not in latest or r["mtime"] > latest[k]["mtime"]:
            latest[k] = r
runs = sorted(latest.values(), key=lambda r: (r["senaryo"], r["mod"], r["seed"]))
if not runs:
    raise SystemExit("Tamamlanmis 3600 sn'lik kosu bulunamadi")

metrics = LOWER + HIGHER
os.makedirs("experiments/results", exist_ok=True)
with open("experiments/results/runs.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["senaryo", "mod", "seed"] + metrics)
    for r in runs:
        w.writerow([r["senaryo"], r["mod"], r["seed"]] + [round(r[m], 3) for m in metrics])

summ = {}
for (sc, mod) in sorted({(r["senaryo"], r["mod"]) for r in runs}):
    rs = [r for r in runs if r["senaryo"] == sc and r["mod"] == mod]
    for m in metrics:
        v = [r[m] for r in rs]
        summ[(sc, mod, m)] = (statistics.mean(v), statistics.stdev(v) if len(v) > 1 else 0.0, len(v))

with open("experiments/results/summary.csv", "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["senaryo", "mod", "metrik", "ortalama", "std", "n"])
    for (sc, mod, m), (mu, sd, n) in summ.items():
        w.writerow([sc, mod, m, round(mu, 3), round(sd, 3), n])

print(f"{'senaryo':8}{'mod':10}" + "".join(f"{m:>12}" for m in metrics))
for sc, mod in sorted({(k[0], k[1]) for k in summ}):
    print(f"{sc:8}{mod:10}" + "".join(f"{summ[(sc, mod, m)][0]:12.2f}" for m in metrics))

rows = []
for sc in sorted({k[0] for k in summ}):
    for m in metrics:
        fx, ad = summ.get((sc, "fixed", m)), summ.get((sc, "adaptive", m))
        if fx and ad and fx[0]:
            pct = (fx[0] - ad[0]) / fx[0] * 100 if m in LOWER else (ad[0] - fx[0]) / fx[0] * 100
            rows.append([sc, m, round(fx[0], 3), round(ad[0], 3), round(pct, 1)])
if rows:
    with open("experiments/results/degisim.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["senaryo", "metrik", "sabit", "adaptif", "iyilesme_yuzde"])
        w.writerows(rows)
    print("\nIyilesme (%, pozitif = adaptif daha iyi):")
    for r in rows:
        print(f"  {r[0]} {r[1]:12} sabit={r[2]:9.2f} adaptif={r[3]:9.2f} {r[4]:+7.1f}%")
