"""Gosterge (Mesaj 2) kaynaklari.

LocalWindows: Spark olmadan test ve deney icin pencere hesabini contracts/messages.md'deki tanimla yapar.
KafkaIndicators: gercek sistemde Spark'in traffic.indicators topic'ine yazdigi mesajlari okur.
"""
import json
import os
import time


class LocalWindows:
    def __init__(self, window_s):
        self.window_s = window_s
        self._samples = {}

    def add(self, sim_time_s, messages):
        """Bir olcum anindaki tum mesajlari alir; kapanan pencerelerin gostergelerini dondurur."""
        window = int(sim_time_s // self.window_s)
        closed = [self._build(key) for key in list(self._samples) if key[0] < window]
        by_junction = {}
        for message in messages:
            by_junction.setdefault(message["intersection_id"], []).append(message)
        for name, rows in by_junction.items():
            self._samples.setdefault((window, name), []).append(rows)
        return closed

    def _build(self, key):
        window, name = key
        samples = self._samples.pop(key)
        rows = [row for sample in samples for row in sample]
        vehicles = sum(row["vehicle_count"] for row in rows)
        count = len(samples)
        first = rows[0]
        return {
            "schema_version": first["schema_version"],
            "run_id": first["run_id"],
            "scenario": first["scenario"],
            "control_mode": first["control_mode"],
            "intersection_id": name,
            "window_start_sim_s": float(window * self.window_s),
            "window_end_sim_s": float((window + 1) * self.window_s),
            "avg_queue_length": round(sum(row["queue_length"] for row in rows) / count, 3),
            "avg_waiting_time_s": round(sum(row["waiting_time_s"] for row in rows) / count, 3),
            "avg_speed_mps": round(sum(row["mean_speed_mps"] * row["vehicle_count"] for row in rows) / vehicles, 3)
            if vehicles else 0.0,
            "avg_occupancy": round(sum(row["occupancy"] for row in rows) / len(rows), 4),
            "vehicle_count": round(vehicles / count, 3),
            "max_event_ts_ms": max(row["event_ts_ms"] for row in rows),
            "produced_ts_ms": int(time.time() * 1000),
        }


class KafkaIndicators:
    def __init__(self, config, run_id):
        from kafka import KafkaConsumer

        servers = os.environ.get("KAFKA_BOOTSTRAP", config["kafka"]["bootstrap_servers"])
        self._run_id = run_id
        self._consumer = KafkaConsumer(config["kafka"]["topic_indicators"], bootstrap_servers=servers,
                                       group_id=None, auto_offset_reset="latest")
        self._consumer.poll(timeout_ms=1000)  # bolum atamasi olsun, ilk mesajlar kacmasin

    def poll(self, timeout_ms=0):
        found = []
        for records in self._consumer.poll(timeout_ms=timeout_ms).values():
            for record in records:
                message = json.loads(record.value)
                if message.get("run_id") == self._run_id:
                    found.append(message)
        return found

    def close(self):
        self._consumer.close()
