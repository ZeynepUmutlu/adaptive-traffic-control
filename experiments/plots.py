"""Rapor grafikleri (PNG) -> experiments/results/figures/

  trafik_karsilastirma.png  senaryo basina sabit / adaptif (tohum ortalamasi +- std), adaptifin yuzde degisimi
  kuyruk_zaman_<senaryo>.png  plan degisen kavsakta kuyruk-zaman (sabit / adaptif, plan degisim anlari isaretli)
  gecikme.png                uctan uca gecikme: komut basina dagilim ve ortalama paylar (Spark, karar, uygulama)

Once experiments/analyze.py ve experiments/system_metrics.py calistirilmis olmali.
Kullanim: docker compose run --rm sim-runner python experiments/plots.py
"""
import csv
import glob
import json
import os
import statistics
from collections import defaultdict

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import yaml  # noqa: E402

RES = "experiments/results"
FIG = os.path.join(RES, "figures")
# Dogrulanmis varsayilan palet (dataviz referans paleti, acik zemin): slot 1-3
SABIT, ADAPTIF, UCUNCU = "#257de0", "#f47230", "#00b894"
INK, INK2, GRID = "#191919", "#666666", "#e6e6e6"
plt.rcParams.update({
    "font.family": "DejaVu Sans", "font.size": 9, "text.color": INK, "axes.labelcolor": INK2,
    "axes.edgecolor": "#bdbdbd", "xtick.color": INK2, "ytick.color": INK2, "axes.titlesize": 10,
    "axes.titleweight": "bold", "axes.titlelocation": "left", "axes.spines.top": False,
    "axes.spines.right": False, "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.6,
    "axes.axisbelow": True, "legend.frameon": False, "figure.dpi": 150, "savefig.bbox": "tight",
})

METRICS = [  # (anahtar, baslik, birim, dusuk daha iyi mi)
    ("bekleme_s", "Ortalama bekleme", "s", True),
    ("seyahat_s", "Ortalama seyahat süresi", "s", True),
    ("kuyruk_ort", "Ortalama kuyruk", "araç", True),
    ("durus", "Araç başına duruş", "duruş", True),
    ("throughput", "Throughput (tamamlanan yolculuk)", "araç / saat", False),
    ("ort_hiz", "Ortalama hız", "m/s", False),
]


def read_csv(name):
    p = os.path.join(RES, name)
    if not os.path.exists(p):
        return []
    with open(p, encoding="utf-8") as f:
        return list(csv.DictReader(f))


def load_yaml(path):
    with open(path, encoding="utf-8") as f:
        return yaml.safe_load(f)


def traffic_figure():
    summ = read_csv("summary.csv")
    if not summ:
        print("[grafik] summary.csv yok; once experiments/analyze.py calistirin")
        return
    val = {(r["senaryo"], r["mod"], r["metrik"]): (float(r["ortalama"]), float(r["std"])) for r in summ}
    n_seed = max(int(float(r.get("n", 0) or 0)) for r in summ) if "n" in summ[0] else None
    pct = {(r["senaryo"], r["metrik"]): float(r["iyilesme_yuzde"]) for r in read_csv("degisim.csv")}
    scen = sorted({r["senaryo"] for r in summ})
    fig, axes = plt.subplots(2, 3, figsize=(11, 6.2))
    w = 0.36
    for ax, (key, title, unit, _) in zip(axes.flat, METRICS):
        for j, (mod, col, lab) in enumerate([("fixed", SABIT, "Sabit zamanlı"), ("adaptive", ADAPTIF, "Adaptif")]):
            xs = [i + (j - 0.5) * (w + 0.02) for i in range(len(scen))]
            m = [val.get((s, mod, key), (0, 0))[0] for s in scen]
            e = [val.get((s, mod, key), (0, 0))[1] for s in scen]
            ax.bar(xs, m, w, color=col, label=lab, yerr=e, capsize=2.5,
                   error_kw={"elinewidth": 0.9, "ecolor": INK2, "capthick": 0.9})
            if mod == "adaptive":
                for x, s, mv, ev in zip(xs, scen, m, e):
                    p = pct.get((s, key))
                    if p is not None and abs(p) >= 0.05:
                        ax.annotate(f"{p:+.1f}%", (x, mv + ev), xytext=(0, 3), textcoords="offset points",
                                    ha="center", va="bottom", fontsize=7.5, color=INK)
        ax.set_xticks(range(len(scen)), scen)
        ax.set_title(title)
        ax.set_ylabel(unit)
        ax.grid(axis="x", visible=False)
        ax.margins(y=0.15)
    seed_txt = f"{n_seed} tohum ortalaması ± std" if n_seed else "tohum ortalaması ± std"
    fig.suptitle(f"Sabit zamanlı ve adaptif kontrol ({seed_txt}; etiket: adaptifin iyileşmesi)",
                 x=0.01, ha="left", fontsize=11, fontweight="bold")
    h, lab = axes.flat[0].get_legend_handles_labels()
    fig.legend(h, lab, loc="upper right", ncol=2, fontsize=8.5, bbox_to_anchor=(0.995, 1.0))
    fig.tight_layout(rect=(0, 0, 1, 0.96))
    out = os.path.join(FIG, "trafik_karsilastirma.png")
    fig.savefig(out)
    plt.close(fig)
    print("[grafik]", out)


def latest_run(senaryo, mod, seed):
    best = None
    for mp in glob.glob("out/*/meta.json"):
        with open(mp, encoding="utf-8") as f:
            m = json.load(f)
        if (m.get("senaryo"), m.get("mod"), m.get("seed")) == (senaryo, mod, seed) and m.get("tamamlandi"):
            t = os.path.getmtime(mp)
            if best is None or t > best[0]:
                best = (t, os.path.dirname(mp))
    return best[1] if best else None


def rolling(xs, ys, win):
    out, acc, q = [], 0.0, []
    for y in ys:
        q.append(y)
        acc += y
        if len(q) > win:
            acc -= q.pop(0)
        out.append(acc / len(q))
    return out


def queue_figures():
    net = load_yaml("config/network.yaml")["network"]
    tls = net["controlled_tls"]
    names = {t: f"K{i + 1}" for i, t in enumerate(tls)}
    exp = load_yaml("config/experiment.yaml")["experiment"]
    seed = exp["seeds"][0]
    for sc in exp.get("scenarios", ["S1", "S2", "S3"]):
        d_ad, d_fx = latest_run(sc, "adaptive", seed), latest_run(sc, "fixed", seed)
        if not d_ad or not d_fx:
            continue
        with open(os.path.join(d_ad, "commands.csv"), encoding="utf-8") as f:
            cmds = list(csv.DictReader(f))
        if not cmds:
            continue  # plan hic degismediyse (or. S1) grafik yok
        k = max(set(c["kavsak_id"] for c in cmds), key=lambda t: sum(c["kavsak_id"] == t for c in cmds))
        fig, ax = plt.subplots(figsize=(10, 3.6))
        for d, col, lab in [(d_fx, SABIT, "Sabit zamanlı"), (d_ad, ADAPTIF, "Adaptif")]:
            t, q = [], []
            with open(os.path.join(d, "queue.csv"), encoding="utf-8") as f:
                for r in csv.DictReader(f):
                    if r["kavsak_id"] == k:
                        t.append(float(r["sim_t"]) / 60)
                        q.append(float(r["kuyruk_arac"]))
            ax.plot(t, rolling(t, q, 60), color=col, lw=2, label=lab)
        # Oncelikli planin calistigi donemler arka planda bant olarak (etiketler cakismasin diye)
        band = {"ana_oncelikli": ("#6a4ce2", "ana öncelikli plan"), "yan_oncelikli": (UCUNCU, "yan öncelikli plan")}
        plan, start, seen = "normal", 0.0, set()
        changes = sorted((float(c["sim_t"]) / 60, c["yeni_plan"]) for c in cmds if c["kavsak_id"] == k)
        end_t = ax.get_xlim()[1]
        for x, new_plan in changes + [(end_t, None)]:
            if plan in band:
                col, lab = band[plan]
                ax.axvspan(start, x, color=col, alpha=0.12, lw=0, label=None if plan in seen else lab, zorder=0)
                seen.add(plan)
            plan, start = new_plan, x
        ax.set_xlabel("simülasyon zamanı (dk)")
        ax.set_ylabel("duran araç (60 sn ort.)")
        n_cmd = sum(1 for c in cmds if c["kavsak_id"] == k)
        ax.set_title(f"{sc}, tohum {seed}: {names.get(k, k)} kavşağında kuyruk ({n_cmd} plan değişikliği)")
        ax.legend(loc="upper left", fontsize=8, ncol=3)
        ax.set_xlim(0, max(1, end_t))
        ax.margins(y=0.12)
        ax.set_ylim(bottom=0)
        out = os.path.join(FIG, f"kuyruk_zaman_{sc}.png")
        fig.savefig(out)
        plt.close(fig)
        print("[grafik]", out)


def latency_figure():
    rows = read_csv("gecikme_kayitlari.csv")
    rows = [r for r in rows if r.get("gecikme_ms")]
    if not rows:
        print("[grafik] gecikme_kayitlari.csv bos; once experiments/system_metrics.py calistirin")
        return
    by = defaultdict(list)
    for r in rows:
        by[r["senaryo"]].append(r)
    scen = sorted(by)
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(10, 3.4), gridspec_kw={"width_ratios": [1.3, 1]})
    for i, sc in enumerate(scen):
        g = [float(r["gecikme_ms"]) / 1000 for r in by[sc]]
        n = len(g)
        xs = [i + (j - (n - 1) / 2) * min(0.5 / max(n, 1), 0.06) for j in range(n)]
        a1.scatter(xs, g, s=22, color=ADAPTIF, edgecolors="white", linewidths=0.8, zorder=3)
        mu = statistics.mean(g)
        a1.plot([i - 0.28, i + 0.28], [mu, mu], color=INK, lw=1.5, zorder=4)
        a1.annotate(f"ort. {mu:.2f} s (n={n})", (i + 0.3, mu), va="center", fontsize=7.5, color=INK)
    a1.set_xticks(range(len(scen)), scen)
    a1.set_xlim(-0.6, len(scen) - 0.1)
    a1.set_ylim(0, max(float(r["gecikme_ms"]) for r in rows) / 1000 * 1.25)
    a1.set_ylabel("t3 − t0 (s)")
    a1.set_title("Uçtan uca gecikme (her nokta bir plan değişikliği)")
    a1.grid(axis="x", visible=False)

    parts = [("spark_ms", "Spark penceresi (t1−t0)", SABIT), ("karar_ms", "Karar (t2−t1)", ADAPTIF),
             ("uygulama_ms", "Uygulama (t3−t2)", UCUNCU)]
    left = 0.0
    for key, lab, col in parts:
        v = statistics.mean(float(r[key]) for r in rows) / 1000
        # Deger aciklama kutusunda: kucuk paylarin (or. 18 ms) etiketleri cubukta cakismasin
        a2.barh([0], [v], left=left, color=col, height=0.5, label=f"{lab}: {v * 1000:.0f} ms",
                edgecolor="white", linewidth=2)
        left += v
    a2.set_yticks([])
    a2.set_xlabel("ortalama süre (s)")
    a2.set_title(f"Gecikmenin bileşenleri (tüm komutlar, ort. {left:.2f} s)")
    a2.legend(loc="upper center", bbox_to_anchor=(0.5, -0.3), ncol=1, fontsize=8)
    a2.set_ylim(-0.5, 0.5)
    a2.grid(axis="y", visible=False)
    fig.tight_layout()
    out = os.path.join(FIG, "gecikme.png")
    fig.savefig(out)
    plt.close(fig)
    print("[grafik]", out)


def main():
    os.makedirs(FIG, exist_ok=True)
    traffic_figure()
    queue_figures()
    latency_figure()


if __name__ == "__main__":
    main()
