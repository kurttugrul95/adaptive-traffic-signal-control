"""Bir deney kosusu: SUMO'yu TraCI ile calistirir ve olcum mesajlarini uretir.

Ornek: python run_sim.py --scenario normal --repeat 1 --sink file
Mesaj bicimi: contracts/messages.md, Mesaj 1.
"""
import argparse
import time
from pathlib import Path

import sumolib
import traci

from decision_service import DecisionService
from indicators import IndicatorFeed, KafkaIndicators, LocalWindows
from sinks import FileSink, KafkaSink, MultiSink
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
    parser.add_argument("--config", help="baska bir ayar dosyasi (varsayilan config.toml)")
    parser.add_argument("--scenario", required=True, choices=list(config["scenarios"]))
    parser.add_argument("--mode", default="fixed", choices=["fixed", "adaptive"])
    parser.add_argument("--out", help="cikti klasoru (varsayilan output/<run_id>)")
    parser.add_argument("--repeat", type=int, default=1, help="tekrar numarasi, ayni zamanda SUMO tohumu")
    parser.add_argument("--sink", default="kafka", choices=["kafka", "file"])
    parser.add_argument("--duration", type=int, default=config["simulation"]["duration_s"])
    parser.add_argument("--gui", action="store_true")
    return parser.parse_args()


def main():
    args = parse_args(load_config())
    config = load_config(args.config)
    sim = config["simulation"]
    run_id = f"{args.scenario}_{args.mode}_r{args.repeat}"
    out_dir = Path(args.out) if args.out else BASE_DIR / "output" / run_id
    out_dir.mkdir(parents=True, exist_ok=True)

    net_path = str(BASE_DIR / sim["network"])
    net = sumolib.net.readNet(net_path, withInternal=True)
    signal_nodes = set(config["intersections"].values())
    groups = {name: approach_lanes(net, tls_id, sim["approach_length_m"], signal_nodes)
              for name, tls_id in config["intersections"].items()}
    lengths = {lane_id: net.getLane(lane_id).getLength()
               for lanes in groups.values() for group in lanes.values() for lane_id in group}

    local_copy = FileSink(out_dir / "measurements.jsonl")  # Kafka modunda da analiz icin yerel kopya
    sink = MultiSink(KafkaSink(config), local_copy) if args.sink == "kafka" else local_copy
    traci.start([
        sumo_binary("sumo-gui" if args.gui else "sumo"),
        "-n", net_path,
        "-r", str(BASE_DIR / "scenarios" / f"{args.scenario}.rou.xml"),
        "-a", ",".join(str(BASE_DIR / sim[key]) for key in
                       (["fixed_plan", "high_plan"] if args.mode == "adaptive" else ["fixed_plan"])),
        "--seed", str(args.repeat),
        "--time-to-teleport", str(sim["time_to_teleport_s"]),
        "--tripinfo-output", str(out_dir / "tripinfo.xml"),
        "--tripinfo-output.write-unfinished", "true",
        "--statistic-output", str(out_dir / "statistics.xml"),
        "--no-step-log", "true",
    ])
    # Sonradan yuklenen program etkin olur; her kosu varsayilan planla baslar
    for tls_id in (t for t in traci.trafficlight.getIDList()):
        traci.trafficlight.setProgram(tls_id, "fixed")

    service = windows = source = None
    if args.mode == "adaptive":
        publisher = KafkaSink(config, "topic_decisions") if args.sink == "kafka" else None
        service = DecisionService(config, out_dir / "decisions.jsonl", publisher)
        if args.sink == "kafka":
            # gostergeleri Spark uretir
            source = IndicatorFeed(KafkaIndicators(config, run_id), config["intersections"],
                                   config["control"]["window_s"], config["control"]["indicator_wait_s"])
        else:
            windows = LocalWindows(config["control"]["window_s"])

    latency = LatencyLog(out_dir / "latency.csv", enabled=source is not None)
    sent = 0
    try:
        next_sample = sim["sample_interval_s"]
        while traci.simulation.getTime() < args.duration:
            traci.simulationStep()
            now = traci.simulation.getTime()
            if service:
                service.apply_pending()
            if now < next_sample:
                continue
            next_sample += sim["sample_interval_s"]
            batch = []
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
                    batch.append(message)
                    sent += 1
            if windows:
                for indicator in windows.add(now, batch):
                    service.handle(indicator)
            elif source:
                for indicator in source.collect(now):
                    service.handle(indicator)
                    latency.append(indicator, source.received_ts_ms, int(time.time() * 1000))
    finally:
        traci.close()
        sink.close()
        if source:
            source._source.close()
        if service:
            service.close()
        latency.close()
    switches = f", {service.switches} plan degisikligi" if service else ""
    print(f"{run_id}: {sent} olcum mesaji{switches}, ciktilar {out_dir}")


class LatencyLog:
    """Kafka modunda her gosterge icin zincirin parcalarini kaydeder (contracts/messages.md bolum 7).

    spark_ms = produced_ts_ms - max_event_ts_ms, decision_ms = karar zamani - produced_ts_ms.
    received_ts_ms: gostergenin bu surece ilk ulastigi zaman (Kafka dahil).
    """

    def __init__(self, path, enabled):
        self._handle = open(path, "w", encoding="utf-8", newline="\n") if enabled else None
        if self._handle:
            self._handle.write("run_id,intersection_id,window_end_sim_s,max_event_ts_ms,produced_ts_ms,"
                               "received_ts_ms,decided_ts_ms\n")

    def append(self, indicator, received, decided_ts_ms):
        if self._handle:
            key = (indicator["intersection_id"], indicator["window_end_sim_s"])
            self._handle.write(",".join(str(v) for v in (
                indicator["run_id"], indicator["intersection_id"], indicator["window_end_sim_s"],
                indicator["max_event_ts_ms"], indicator["produced_ts_ms"], received[key], decided_ts_ms)) + "\n")

    def close(self):
        if self._handle:
            self._handle.close()


if __name__ == "__main__":
    main()
