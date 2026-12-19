"""Bir deney kosusu: SUMO'yu TraCI ile calistirir ve olcum mesajlarini uretir.

Ornek: python run_sim.py --scenario normal --repeat 1 --sink file
Mesaj bicimi: contracts/messages.md, Mesaj 1.
"""
import argparse
import time

import sumolib
import traci

from sinks import FileSink, KafkaSink
from sumo_env import BASE_DIR, load_config, sumo_binary

SCHEMA_VERSION = 1


def approach_lanes(net, tls_id, min_length, signal_nodes):
    """Kontrol edilen her gelen serit icin, yukari yonde min_length metreye uzanan serit listesi.

    Birlestirilmis kavsaklarda gelen seritlerin bazilari 1-2 metredir; yalnizca onlari olcmek
    kuyrugu gormez. Baska bir isikli kavsaga gelince durulur. Bir serit tek gruba yazilir.
    """
    controlled = sorted({conn[0] for conn in net.getTLS(tls_id).getConnections()}, key=lambda l: l.getID())
    used = {lane.getID() for lane in controlled}
    groups = {}
    for lane in controlled:
        group = [lane.getID()]
        frontier = [(lane, lane.getLength())]
        while frontier:
            current, length = frontier.pop()
            if length >= min_length or current.getEdge().getFromNode().getID() in signal_nodes:
                continue
            for previous in current.getIncoming():
                if previous.getEdge().getFunction() == "internal" or previous.getID() in used:
                    continue
                used.add(previous.getID())
                group.append(previous.getID())
                frontier.append((previous, length + previous.getLength()))
        groups[lane.getID()] = group
    return groups


def measure(group, lengths):
    """Bir serit grubunun olcumlerini birlestirir."""
    vehicles = queue = 0
    waiting = speed_sum = occupied = total_length = 0.0
    for lane_id in group:
        count = traci.lane.getLastStepVehicleNumber(lane_id)
        vehicles += count
        queue += traci.lane.getLastStepHaltingNumber(lane_id)
        waiting += traci.lane.getWaitingTime(lane_id)
        speed_sum += traci.lane.getLastStepMeanSpeed(lane_id) * count
        occupied += traci.lane.getLastStepOccupancy(lane_id) * lengths[lane_id]
        total_length += lengths[lane_id]
    return {
        "vehicle_count": vehicles,
        "queue_length": queue,
        "waiting_time_s": round(waiting, 2),
        "mean_speed_mps": round(speed_sum / vehicles, 2) if vehicles else 0.0,
        # TraCI serit dolulugunu 0-1 arasi verir
        "occupancy": round(min(occupied / total_length, 1.0), 4),
    }


def parse_args(config):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--scenario", required=True, choices=list(config["scenarios"]))
    parser.add_argument("--mode", default="fixed", choices=["fixed"], help="adaptive: karar servisiyle eklenecek")
    parser.add_argument("--repeat", type=int, default=1, help="tekrar numarasi, ayni zamanda SUMO tohumu")
    parser.add_argument("--sink", default="kafka", choices=["kafka", "file"])
    parser.add_argument("--duration", type=int, default=config["simulation"]["duration_s"])
    parser.add_argument("--gui", action="store_true")
    return parser.parse_args()


def main():
    config = load_config()
    args = parse_args(config)
    sim = config["simulation"]
    run_id = f"{args.scenario}_{args.mode}_r{args.repeat}"
    out_dir = BASE_DIR / "output" / run_id
    out_dir.mkdir(parents=True, exist_ok=True)

    net_path = str(BASE_DIR / sim["network"])
    net = sumolib.net.readNet(net_path, withInternal=True)
    signal_nodes = set(config["intersections"].values())
    groups = {name: approach_lanes(net, tls_id, sim["approach_length_m"], signal_nodes)
              for name, tls_id in config["intersections"].items()}
    lengths = {lane_id: net.getLane(lane_id).getLength()
               for lanes in groups.values() for group in lanes.values() for lane_id in group}

    sink = KafkaSink(config) if args.sink == "kafka" else FileSink(out_dir / "measurements.jsonl")
    traci.start([
        sumo_binary("sumo-gui" if args.gui else "sumo"),
        "-n", net_path,
        "-r", str(BASE_DIR / "scenarios" / f"{args.scenario}.rou.xml"),
        "-a", str(BASE_DIR / sim["fixed_plan"]),
        "--seed", str(args.repeat),
        "--time-to-teleport", str(sim["time_to_teleport_s"]),
        "--tripinfo-output", str(out_dir / "tripinfo.xml"),
        "--statistic-output", str(out_dir / "statistics.xml"),
        "--no-step-log", "true",
    ])
    sent = 0
    try:
        next_sample = sim["sample_interval_s"]
        while traci.simulation.getTime() < args.duration:
            traci.simulationStep()
            now = traci.simulation.getTime()
            if now < next_sample:
                continue
            next_sample += sim["sample_interval_s"]
            for name, tls_id in config["intersections"].items():
                program = traci.trafficlight.getProgram(tls_id)
                for lane_id, group in groups[name].items():
                    message = {
                        "schema_version": SCHEMA_VERSION,
                        "run_id": run_id,
                        "scenario": args.scenario,
                        "control_mode": args.mode,
                        "intersection_id": name,
                        "lane_id": lane_id,
                        "sim_time_s": float(now),
                        **measure(group, lengths),
                        "current_plan_id": config["plans"].get(program, program),
                        "event_ts_ms": int(time.time() * 1000),
                    }
                    sink.send(name, message)
                    sent += 1
    finally:
        traci.close()
        sink.close()
    print(f"{run_id}: {sent} olcum mesaji, ciktilar {out_dir}")


if __name__ == "__main__":
    main()
