"""Karar servisi: gostergeleri alir, karar uretir, plan degisikligini TraCI ile uygular, Mesaj 3 yayinlar.

TraCI baglantisi tek oldugu icin servis, kosucunun (run_sim.py) surecinde calisir; karar mantigi
(controller.py) simulasyondan ayridir ve yalnizca gosterge mesajlarini gorur.
"""
import json
import time

import traci

from controller import JunctionController
from sinks import encode

PROGRAM_OF = {"plan_default": "fixed", "plan_high": "high"}


class DecisionService:
    def __init__(self, config, log_path, publisher=None):
        control = config["control"]
        self.tls = config["intersections"]
        self.controllers = {
            name: JunctionController(control["thresholds"][name], control["consecutive_windows"],
                                     control["min_interval_s"])
            for name in self.tls
        }
        self._publisher = publisher
        self._log = open(log_path, "wb")
        self._pending = {}
        self.switches = 0

    def handle(self, indicator):
        name = indicator["intersection_id"]
        result = self.controllers[name].decide(indicator)
        message = {
            "schema_version": 1,
            "run_id": indicator["run_id"],
            "scenario": indicator["scenario"],
            "control_mode": indicator["control_mode"],
            "intersection_id": name,
            "sim_time_s": float(traci.simulation.getTime()),
            **result,
            "source_max_event_ts_ms": indicator["max_event_ts_ms"],
            "applied_ts_ms": None,
        }
        if result["decision"] == "switch":
            # sinyal dongunun ortasinda atlamasin diye dongu basinda uygulanir
            self._pending[name] = message
        else:
            self._publish(message)

    def apply_pending(self):
        """Her simulasyon adiminda cagrilir."""
        for name in list(self._pending):
            tls_id = self.tls[name]
            if traci.trafficlight.getPhase(tls_id) != 0:
                continue
            message = self._pending.pop(name)
            traci.trafficlight.setProgram(tls_id, PROGRAM_OF[message["to_plan_id"]])
            traci.trafficlight.setPhase(tls_id, 0)
            message["sim_time_s"] = float(traci.simulation.getTime())
            message["applied_ts_ms"] = int(time.time() * 1000)
            self.switches += 1
            self._publish(message)

    def _publish(self, message):
        self._log.write(encode(message) + b"\n")
        if self._publisher:
            self._publisher.send(message["intersection_id"], json.loads(encode(message)))

    def close(self):
        self._log.close()
        if self._publisher:
            self._publisher.close()
