"""SUMO + TraCI -> Kafka (trafik-ham). Adaptive modda ayrica Kafka (sinyal-komutlari) -> setProgram.
Ornek: python producer/sim_runner.py --scenario S1 --seed 11 --mode fixed --dry-run
"""
import argparse
import csv
import json
import math
import os
import sys
import time
from datetime import datetime

import yaml

sys.path.append(os.path.join(os.environ["SUMO_HOME"], "tools"))
import traci  # noqa: E402

ANA_TOL_DEG = 35


def load_yaml(path):
    with open(path, encoding="utf-8") as f:
        return yaml.safe_load(f)


def lane_role(lane_id, axis):
    p0, p1 = traci.lane.getShape(lane_id)[-2:]
    ang = math.degrees(math.atan2(p1[1] - p0[1], p1[0] - p0[0])) % 180
    d = abs(ang - axis) % 180
    return "ana" if min(d, 180 - d) < ANA_TOL_DEG else "yan"


def measure(tls, lane_ids, roles, base, sim_t, seq):
    n_tot = halt_tot = veh_lane = 0
    jam_max = occ_sum = wait_sum = spd_w = 0.0
    q = {"ana": 0, "yan": 0}
    lanes_out = []
    for lane in lane_ids:
        det = "e2_" + lane
        n = traci.lanearea.getLastStepVehicleNumber(det)
        halt = traci.lanearea.getLastStepHaltingNumber(det)
        occ = traci.lanearea.getLastStepOccupancy(det) / 100.0  # SUMO yuzde verir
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
        q[roles[lane]] += halt
        if n > 0 and spd >= 0:
            spd_w += spd * n
        lanes_out.append({"serit": lane, "yon": roles[lane], "arac": n, "durus": halt,
                          "doluluk": round(occ, 3), "hiz": round(spd, 2) if n > 0 else None})
    msg = dict(base)
    msg.update({
        "kavsak_id": tls,
        "sim_zamani": sim_t,
        "seq": seq,
        "t0": int(time.time() * 1000),
        "arac_sayisi": n_tot,
        "kuyruk_arac": halt_tot,
        "kuyruk_ana": q["ana"],
        "kuyruk_yan": q["yan"],
        "kuyruk_m": round(jam_max, 1),
        "ort_bekleme_s": round(wait_sum / veh_lane, 2) if veh_lane else 0.0,
        "ort_hiz": round(spd_w / n_tot, 2) if n_tot else None,
        "doluluk": round(occ_sum / len(lane_ids), 3) if lane_ids else 0.0,
        "aktif_plan": traci.trafficlight.getProgram(tls),
        "seritler": lanes_out,
    })
    return msg


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--scenario", default="S1")
    ap.add_argument("--seed", type=int, default=11)
    ap.add_argument("--mode", choices=["fixed", "adaptive"], default="fixed")
    ap.add_argument("--speed", type=float, default=None, help="sim sn / gercek sn (0 = sinirsiz)")
    ap.add_argument("--duration", type=int, default=None)
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    cfg_dir = os.environ.get("CONFIG_DIR", "config")
    net_cfg = load_yaml(os.path.join(cfg_dir, "network.yaml"))["network"]
    topics = load_yaml(os.path.join(cfg_dir, "topics.yaml"))["topics"]
    exp = load_yaml(os.path.join(cfg_dir, "experiment.yaml"))["experiment"]
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

    duration = args.duration or exp["duration_s"]
    speed = args.speed if args.speed is not None else (
        5.0 if args.mode == "adaptive" and not args.dry_run else 0.0)
    route = exp["route_pattern"].format(scenario=args.scenario, seed=args.seed)
    run_id = f"{args.scenario}_{args.mode}_s{args.seed}_{datetime.now():%H%M%S}"
    out_dir = os.path.join("out", run_id)
    os.makedirs(out_dir, exist_ok=True)
    if args.mode == "adaptive" and args.dry_run:
        print("[sim] UYARI: dry-run'da komut uygulanmaz, sabit zamanli gibi kosar")

    producer = consumer = None
    if not args.dry_run:
        from kafka import KafkaProducer
        producer = KafkaProducer(
            bootstrap_servers=bootstrap,
            key_serializer=lambda k: k.encode("utf-8"),
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            linger_ms=20)
        if args.mode == "adaptive":
            from kafka import KafkaConsumer
            consumer = KafkaConsumer(
                topics["commands"], bootstrap_servers=bootstrap,
                group_id="actuator-" + run_id, auto_offset_reset="latest",
                enable_auto_commit=False,
                value_deserializer=lambda b: json.loads(b.decode("utf-8")))
            consumer.poll(timeout_ms=3000)  # grup uyeligi ve partition atamasi icin

    traci.start(["sumo", "-n", net_cfg["net_file"], "-r", route,
                 "-a", f'{exp["detectors_file"]},{exp["tls_programs_file"]}',
                 "--seed", str(args.seed), "--no-step-log",
                 "--tripinfo-output", os.path.join(out_dir, "tripinfo.xml"),
                 "--summary-output", os.path.join(out_dir, "summary.xml")])

    tls_ids = net_cfg["controlled_tls"]
    axis = net_cfg.get("axis_deg", 40)
    detectors = set(traci.lanearea.getIDList())
    lanes = {t: [l for l in sorted(set(traci.trafficlight.getControlledLanes(t)))
                 if "e2_" + l in detectors] for t in tls_ids}
    roles = {l: lane_role(l, axis) for t in tls_ids for l in lanes[t]}
    for t in tls_ids:
        traci.trafficlight.setProgram(t, exp["tls_programs"]["normal"])
    print("[sim] run_id=%s mod=%s hiz=%s" % (run_id, args.mode, speed))
    for t in tls_ids:
        rs = [roles[l] for l in lanes[t]]
        print(f"[sim]   {t[-14:]}: {len(rs)} dedektor, ana={rs.count('ana')} yan={rs.count('yan')}")

    qf = open(os.path.join(out_dir, "queue.csv"), "w", newline="", encoding="utf-8")
    qw = csv.writer(qf)
    qw.writerow(["sim_t", "kavsak_id", "kuyruk_arac", "kuyruk_m", "doluluk",
                 "aktif_plan", "kuyruk_ana", "kuyruk_yan"])
    cf = open(os.path.join(out_dir, "commands.csv"), "w", newline="", encoding="utf-8")
    cw = csv.writer(cf)
    cw.writerow(["sim_t", "kavsak_id", "eski_plan", "yeni_plan", "t0", "t1", "t2", "t3", "gecikme_ms"])

    base = {"run_id": run_id, "mod": args.mode, "senaryo": args.scenario, "seed": args.seed}
    seq = {t: 0 for t in tls_ids}
    sent = 0
    wall0 = time.time()
    try:
        while traci.simulation.getTime() < duration:
            traci.simulationStep()
            sim_t = traci.simulation.getTime()
            if consumer:
                for batch in consumer.poll(timeout_ms=0).values():
                    for rec in batch:
                        cmd = rec.value
                        if cmd.get("run_id") != run_id or cmd.get("kavsak_id") not in tls_ids:
                            continue
                        traci.trafficlight.setProgram(cmd["kavsak_id"], cmd["yeni_plan"])
                        t3 = int(time.time() * 1000)
                        t0 = cmd.get("t0")
                        cw.writerow([sim_t, cmd["kavsak_id"], cmd.get("eski_plan"), cmd["yeni_plan"],
                                     t0, cmd.get("t1"), cmd.get("t2"), t3, (t3 - t0) if t0 else ""])
                        cf.flush()
                        if topics.get("applied"):
                            # Uctan uca gecikme (t3 - t0) ClickHouse 'gecikme' tablosuna bu mesajla gider
                            producer.send(topics["applied"], key=cmd["kavsak_id"], value={
                                "run_id": run_id, "kavsak_id": cmd["kavsak_id"], "sim_zamani": sim_t,
                                "eski_plan": cmd.get("eski_plan"), "yeni_plan": cmd["yeni_plan"],
                                "t0": t0, "t1": cmd.get("t1"), "t2": cmd.get("t2"), "t3": t3})
                        print(f"[sim] t={int(sim_t)} komut uygulandi: {cmd['kavsak_id'][-12:]} -> {cmd['yeni_plan']}")
            for t in tls_ids:
                seq[t] += 1
                msg = measure(t, lanes[t], roles, base, sim_t, seq[t])
                qw.writerow([sim_t, t, msg["kuyruk_arac"], msg["kuyruk_m"], msg["doluluk"],
                             msg["aktif_plan"], msg["kuyruk_ana"], msg["kuyruk_yan"]])
                if producer:
                    producer.send(topics["raw"], key=t, value=msg)
                elif sent == 0:
                    print("[sim] ornek mesaj:", json.dumps(msg)[:500])
                sent += 1
            if int(sim_t) % 300 == 0:
                print(f"[sim] t={int(sim_t)} mesaj={sent}")
            if speed > 0:
                delay = wall0 + sim_t / speed - time.time()
                if delay > 0:
                    time.sleep(delay)
    finally:
        qf.close()
        cf.close()
        if producer:
            producer.flush()
        if consumer:
            consumer.close()
        traci.close()

    real = time.time() - wall0
    with open(os.path.join(out_dir, "meta.json"), "w", encoding="utf-8") as f:
        json.dump({"run_id": run_id, "senaryo": args.scenario, "mod": args.mode, "seed": args.seed,
                   "duration": duration, "mesaj": sent, "gercek_sure_s": round(real, 1),
                   "hiz": speed, "veri_hatti": not args.dry_run, "tamamlandi": True}, f)
    print(f"[sim] bitti: {sent} mesaj, {real:.1f} sn gercek sure, cikti: {out_dir}")


if __name__ == "__main__":
    main()
