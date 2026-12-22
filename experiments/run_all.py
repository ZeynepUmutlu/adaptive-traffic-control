"""Deney matrisi: senaryo x mod x tohum.

Varsayilan plan (raporun deney tasarimi):
  - Sabit zamanli 9 kosu hizli modda (--dry-run, Kafka'siz). Sabit kontrolde geri besleme olmadigi icin
    trafik sonuclari veri hattindan bagimsizdir.
  - Adaptif 9 kosu gercek veri hattindan (Kafka -> Spark -> karar servisi -> SUMO), SIM_SPEED hiziyla.
  - Ek olarak bir sabit kosu (S2, tohum 11) gercek veri hattindan: Grafana'da sabit/adaptif karsilastirmasi
    ve iki modda da hattin ayni calistiginin gosterimi icin.

Kullanim (konteynerde):
  docker compose run --rm sim-runner python experiments/run_all.py
  docker compose run --rm sim-runner python experiments/run_all.py --modes adaptive --scenarios S2 --seeds 11
Eski kullanim da gecerli:  python experiments/run_all.py fixed   (ya da fixed,adaptive)
"""
import argparse
import os
import subprocess
import sys
import time

import yaml


def load_yaml(path):
    with open(path, encoding="utf-8") as f:
        return yaml.safe_load(f)


def main():
    exp = load_yaml("config/experiment.yaml")["experiment"]
    ap = argparse.ArgumentParser()
    ap.add_argument("modes_pos", nargs="?", help="eski kullanim: fixed | adaptive | fixed,adaptive")
    ap.add_argument("--modes", default="fixed,adaptive")
    ap.add_argument("--scenarios", default=",".join(exp.get("scenarios", ["S1", "S2", "S3"])))
    ap.add_argument("--seeds", default=",".join(str(s) for s in exp["seeds"]))
    ap.add_argument("--speed", type=float, default=float(os.environ.get("SIM_SPEED", "5")),
                    help="veri hattindan gecen kosularin hizi (sim sn / gercek sn)")
    ap.add_argument("--pipeline-fixed", default=exp.get("pipeline_fixed", "S2:11"),
                    help="veri hattindan da kosulacak sabit kosular, or. S2:11,S3:22; 'none' = yok")
    args = ap.parse_args()

    modes = (args.modes_pos or args.modes).split(",")
    scenarios = args.scenarios.split(",")
    seeds = [int(s) for s in args.seeds.split(",")]
    plan = []
    for mode in modes:
        for sc in scenarios:
            for seed in seeds:
                plan.append((sc, mode, seed, mode == "adaptive"))
    if "fixed" in modes and args.pipeline_fixed.lower() != "none":
        for item in args.pipeline_fixed.split(","):
            sc, seed = item.split(":")
            plan.append((sc, "fixed", int(seed), True))

    est = sum(exp["duration_s"] / args.speed if pipe and args.speed > 0 else 30 for *_, pipe in plan)
    print(f"[deney] {len(plan)} kosu, tahmini sure ~{est / 60:.0f} dk (veri hatti hizi {args.speed:g}x)", flush=True)
    failed = []
    t_all = time.time()
    for i, (sc, mode, seed, pipe) in enumerate(plan, 1):
        cmd = [sys.executable, "producer/sim_runner.py", "--scenario", sc, "--seed", str(seed), "--mode", mode]
        cmd += ["--speed", f"{args.speed:g}"] if pipe else ["--dry-run", "--speed", "0"]
        label = f"[{i}/{len(plan)}] {sc} {mode} tohum={seed} {'veri hatti' if pipe else 'hizli'}"
        print(f"[deney] {label} basliyor", flush=True)
        t0 = time.time()
        r = subprocess.run(cmd, capture_output=True, text=True)
        cmds = sum(1 for l in r.stdout.splitlines() if "komut uygulandi" in l)
        last = [l for l in r.stdout.splitlines() if l.startswith("[sim] bitti")]
        if r.returncode != 0 or not last:
            failed.append(label)
            print(f"[deney] {label} HATA\n{r.stderr[-1500:]}", flush=True)
            continue
        print(f"[deney] {label} bitti ({time.time() - t0:.0f} sn, {cmds} plan degisikligi) {last[-1]}", flush=True)
        if pipe and i < len(plan):
            time.sleep(5)  # ClickHouse/Spark son mesajlari islesin
    print(f"[deney] tamamlandi: {len(plan) - len(failed)}/{len(plan)} kosu, {(time.time() - t_all) / 60:.0f} dk",
          flush=True)
    if failed:
        print("[deney] basarisiz kosular:\n  " + "\n  ".join(failed), flush=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
