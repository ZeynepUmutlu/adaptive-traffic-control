"""SUMO + TraCI -> Kafka (trafik-ham). Kullanim:
python producer/sim_runner.py --scenario S1 --seed 11 --mode fixed --dry-run --duration 600
"""
import argparse
import json
import os
import sys
import time
from datetime import datetime

import yaml

sys.path.append(os.path.join(os.environ["SUMO_HOME"], "tools"))
import traci  # noqa: E402


def load_yaml(path):
    with open(path, encoding="utf-8") as f:
        return yaml.safe_load(f)


def measure(tls, lane_ids, base, sim_t, seq):
    n_tot = halt_tot = veh_lane = 0
    jam_max = occ_sum = wait_sum = spd_w = 0.0
    lanes_out = []
    for lane in lane_ids:
        det = "e2_" + lane
        n = traci.lanearea.getLastStepVehicleNumber(det)
        halt = traci.lanearea.getLastStepHaltingNumber(det)
        occ = traci.lanearea.getLastStepOccupancy(det)
        spd = traci.lanearea.getLastStepMeanSpeed(det)
        jam = traci.lanearea.getJamLengthMeters(det)
        wait = traci.lane.getWaitingTime(lane)
        vl = traci.lane.getLastStepVehicleNumber(lane)
        n_tot += n
        halt_tot += halt
        veh_lane += vl
        jam_max = max(jam_max, jam)
        occ_sum += occ
        wait_sum += wait
        if n > 0 and spd >= 0:
            spd_w += spd * n
        lanes_out.append({"serit": lane, "arac": n, "durus": halt, "doluluk": round(occ, 2),
                          "hiz": round(spd, 2) if n > 0 else None})
    msg = dict(base)
    msg.update({
        "kavsak_id": tls,
        "sim_zamani": sim_t,
        "seq": seq,
        "t0": int(time.time() * 1000),
        "arac_sayisi": n_tot,
        "kuyruk_arac": halt_tot,
        "kuyruk_m": round(jam_max, 1),
        "ort_bekleme_s": round(wait_sum / veh_lane, 2) if veh_lane else 0.0,
        "ort_hiz": round(spd_w / n_tot, 2) if n_tot else None,
        "doluluk": round(occ_sum / len(lane_ids), 2) if lane_ids else 0.0,
        "aktif_plan": traci.trafficlight.getProgram(tls),
        "seritler": lanes_out,
    })
    return msg


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--scenario", default="S1")
    ap.add_argument("--seed", type=int, default=11)
    ap.add_argument("--mode", choices=["fixed", "adaptive"], default="fixed")
    ap.add_argument("--speed", type=float, default=0, help="sim sn / gercek sn (0 = sinirsiz)")
    ap.add_argument("--duration", type=int, default=None)
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    net_cfg = load_yaml("config/network.yaml")["network"]
    topic = load_yaml("config/topics.yaml")["topics"]["raw"]
    exp = load_yaml("config/experiment.yaml")["experiment"]

    duration = args.duration or exp["duration_s"]
    route = exp["route_pattern"].format(scenario=args.scenario, seed=args.seed)
    run_id = f"{args.scenario}_{args.mode}_s{args.seed}_{datetime.now():%H%M%S}"
    out_dir = os.path.join("out", run_id)
    os.makedirs(out_dir, exist_ok=True)

    producer = None
    if not args.dry_run:
        from kafka import KafkaProducer
        producer = KafkaProducer(
            bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            key_serializer=lambda k: k.encode("utf-8"),
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            linger_ms=20)

    traci.start(["sumo", "-n", net_cfg["net_file"], "-r", route,
                 "-a", f'{exp["detectors_file"]},{exp["tls_programs_file"]}',
                 "--seed", str(args.seed), "--no-step-log",
                 "--tripinfo-output", os.path.join(out_dir, "tripinfo.xml"),
                 "--summary-output", os.path.join(out_dir, "summary.xml")])

    tls_ids = net_cfg["controlled_tls"]
    detectors = set(traci.lanearea.getIDList())
    lanes = {t: [l for l in sorted(set(traci.trafficlight.getControlledLanes(t)))
                 if "e2_" + l in detectors] for t in tls_ids}
    for t in tls_ids:
        traci.trafficlight.setProgram(t, exp["tls_programs"]["normal"])

    base = {"run_id": run_id, "mod": args.mode, "senaryo": args.scenario, "seed": args.seed}
    seq = {t: 0 for t in tls_ids}
    sent = 0
    wall0 = time.time()
    print(f"[sim] run_id={run_id} basladi, dedektor/kavsak: "
          + ", ".join(f"{len(v)}" for v in lanes.values()))

    while traci.simulation.getTime() < duration:
        traci.simulationStep()
        sim_t = traci.simulation.getTime()
        for t in tls_ids:
            seq[t] += 1
            msg = measure(t, lanes[t], base, sim_t, seq[t])
            if producer:
                producer.send(topic, key=t, value=msg)
            elif sent == 0:
                print("[sim] ornek mesaj:", json.dumps(msg)[:700])
            sent += 1
        if int(sim_t) % 300 == 0:
            print(f"[sim] t={int(sim_t)} mesaj={sent}")
        if args.speed > 0:
            delay = wall0 + sim_t / args.speed - time.time()
            if delay > 0:
                time.sleep(delay)

    if producer:
        producer.flush()
    traci.close()
    print(f"[sim] bitti: {sent} mesaj, {time.time() - wall0:.1f} sn gercek sure, cikti: {out_dir}")


if __name__ == "__main__":
    main()
