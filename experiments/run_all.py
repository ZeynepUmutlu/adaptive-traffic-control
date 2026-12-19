"""Deney matrisi: python experiments/run_all.py fixed   (ya da: fixed,adaptive)"""
import subprocess
import sys

SCENARIOS = ["S1", "S2", "S3"]
SEEDS = [11, 22, 33]
modes = sys.argv[1].split(",") if len(sys.argv) > 1 else ["fixed"]

for mode in modes:
    for sc in SCENARIOS:
        for seed in SEEDS:
            cmd = [sys.executable, "producer/sim_runner.py", "--scenario", sc,
                   "--seed", str(seed), "--mode", mode]
            if mode == "fixed":
                cmd.append("--dry-run")
            r = subprocess.run(cmd, capture_output=True, text=True)
            last = [l for l in r.stdout.splitlines() if l.startswith("[sim] bitti")]
            print(sc, mode, seed, "->", last[-1] if last else "HATA")
            if r.returncode != 0:
                print(r.stderr[-1500:])
                sys.exit(1)
