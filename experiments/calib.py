"""Sabit zamanli kosulardan esik onerisi: python experiments/calib.py"""
import csv
import glob
import json
import os
import statistics
from collections import defaultdict

W = 15


def latest(sc, seed=11):
    best = None
    for d in glob.glob("out/*/"):
        mp = os.path.join(d, "meta.json")
        if not os.path.exists(mp):
            continue
        with open(mp, encoding="utf-8") as f:
            m = json.load(f)
        if (m["senaryo"], m["mod"], m["seed"], m["duration"]) == (sc, "fixed", seed, 3600):
            if best is None or os.path.getmtime(d) > os.path.getmtime(best):
                best = d
    return best


def windows(d, t_from, t_to):
    acc = defaultdict(lambda: [[], []])
    with open(os.path.join(d, "queue.csv"), encoding="utf-8") as f:
        for r in csv.DictReader(f):
            t = float(r["sim_t"])
            if t_from <= t < t_to:
                k = (r["kavsak_id"], int((t - 1) // W))
                acc[k][0].append(float(r["doluluk"]))
                acc[k][1].append(float(r["kuyruk_arac"]))
    occ = [sum(v[0]) / len(v[0]) for v in acc.values()]
    que = [sum(v[1]) / len(v[1]) for v in acc.values()]
    return occ, que


def pct(v, p):
    return statistics.quantiles(v, n=100)[p - 1]


for label, sc, a, b in (("S1 tum sure", "S1", 0, 3600),
                        ("S2 talep artisi 900-1800 sn", "S2", 900, 1800),
                        ("S3 yan yol 900-1800 sn", "S3", 900, 1800)):
    d = latest(sc)
    if not d:
        print(label, ": kosu bulunamadi")
        continue
    occ, que = windows(d, a, b)
    print(f"\n{label}  [{os.path.basename(os.path.normpath(d))}]  pencere sayisi={len(occ)}")
    print("  doluluk     p50=%.2f  p90=%.2f  p99=%.2f" % (pct(occ, 50), pct(occ, 90), pct(occ, 99)))
    print("  kuyruk_arac p50=%.1f  p90=%.1f  p99=%.1f" % (pct(que, 50), pct(que, 90), pct(que, 99)))
