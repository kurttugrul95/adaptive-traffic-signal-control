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
        from kafka import KafkaConsumer, TopicPartition

        servers = os.environ.get("KAFKA_BOOTSTRAP", config["kafka"]["bootstrap_servers"])
        topic = config["kafka"]["topic_indicators"]
        self._run_id = run_id
        # group_id=None ile subscribe() bolum atamaz; bolumleri elle atayip sona gidiyoruz.
        self._consumer = KafkaConsumer(bootstrap_servers=servers, group_id=None)
        partitions = self._consumer.partitions_for_topic(topic)
        if not partitions:
            raise SystemExit(f"Kafka topic bulunamadi: {topic}")
        assigned = [TopicPartition(topic, p) for p in sorted(partitions)]
        self._consumer.assign(assigned)
        self._consumer.seek_to_end(*assigned)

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


class IndicatorFeed:
    """Kafka gostergelerini tamponlar; pencere sinirlarinda eksiksiz gelmesini bekler.

    Spark bir pencereyi ancak simulasyon saati watermark kadar ilerleyince kapatir ve bu gercek zamanda
    gecikmeyle gelir. Simulasyon cok daha hizli kosar; bu yuzden her pencere sinirinda, bir onceki
    pencerenin butun kavsak gostergeleri gelene kadar (en fazla wait_s) beklenir. Boylece kararlar
    gostergelerin varis zamanina degil simulasyon saatine baglidir ve kosular tekrarlanabilir.
    """

    def __init__(self, source, junctions, window_s, wait_s):
        self._source = source
        self._junctions = set(junctions)
        self._window_s = window_s
        self._wait_s = wait_s
        self._buffer = []
        self.received_ts_ms = {}

    def _read(self, timeout_ms=0):
        for message in self._source.poll(timeout_ms):
            key = (message["intersection_id"], message["window_end_sim_s"])
            if key not in self.received_ts_ms:
                self.received_ts_ms[key] = int(time.time() * 1000)
                self._buffer.append(message)

    def _complete(self, window_end):
        return self._junctions <= {m["intersection_id"] for m in self._buffer
                                   if m["window_end_sim_s"] == window_end}

    def collect(self, now):
        """Her olcum aninda cagrilir; yalnizca pencere sinirlarinda gosterge dondurur."""
        self._read()
        if now % self._window_s or now <= self._window_s:
            return []
        target = now - self._window_s
        deadline = time.time() + self._wait_s
        while time.time() < deadline and not self._complete(target):
            self._read(200)
        ready = sorted((m for m in self._buffer if m["window_end_sim_s"] <= target),
                       key=lambda m: (m["window_end_sim_s"], m["intersection_id"]))
        self._buffer = [m for m in self._buffer if m["window_end_sim_s"] > target]
        return ready
