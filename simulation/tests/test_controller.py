"""Calistirma: python -m unittest discover -s simulation/tests"""
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from controller import JunctionController  # noqa: E402
from indicators import LocalWindows  # noqa: E402

THRESHOLDS = {"high_on": 20, "high_off": 10, "low_below": 5}


def feed(controller, queues, start=30, step=30):
    return [controller.decide({"avg_queue_length": q, "window_end_sim_s": start + i * step})
            for i, q in enumerate(queues)]


class ControllerTest(unittest.TestCase):
    def test_switches_only_after_consecutive_high_windows(self):
        results = feed(JunctionController(THRESHOLDS, 3, 0), [25, 25, 5, 25, 25, 25])
        self.assertEqual([r["decision"] for r in results], ["keep"] * 5 + ["switch"])
        self.assertEqual(results[-1]["to_plan_id"], "plan_high")

    def test_hysteresis_keeps_high_plan_between_thresholds(self):
        controller = JunctionController(THRESHOLDS, 2, 0)
        results = feed(controller, [25, 25, 15, 15, 15, 15])
        self.assertEqual(controller.plan, "plan_high")
        self.assertEqual(sum(r["decision"] == "switch" for r in results), 1)

    def test_minimum_interval_delays_return(self):
        controller = JunctionController(THRESHOLDS, 1, 120)
        results = feed(controller, [25, 1, 1, 1, 1])
        self.assertEqual([r["decision"] for r in results], ["switch", "keep", "keep", "keep", "switch"])

    def test_rejects_thresholds_without_hysteresis(self):
        with self.assertRaises(ValueError):
            JunctionController({"high_on": 10, "high_off": 10, "low_below": 1}, 3, 0)


class LocalWindowsTest(unittest.TestCase):
    def test_window_follows_contract_definitions(self):
        def row(lane, queue, vehicles, speed, event):
            return {"schema_version": 1, "run_id": "r", "scenario": "s", "control_mode": "adaptive",
                    "intersection_id": "junction_1", "lane_id": lane, "queue_length": queue,
                    "waiting_time_s": 1.0, "vehicle_count": vehicles, "mean_speed_mps": speed,
                    "occupancy": 0.5, "event_ts_ms": event}

        windows = LocalWindows(30)
        self.assertEqual(windows.add(5.0, [row("a", 2, 1, 2.0, 1), row("b", 4, 3, 6.0, 2)]), [])
        self.assertEqual(windows.add(10.0, [row("a", 0, 0, 0.0, 3), row("b", 2, 0, 0.0, 4)]), [])
        closed = windows.add(30.0, [row("a", 9, 9, 9.0, 5)])
        self.assertEqual(len(closed), 1)
        indicator = closed[0]
        self.assertEqual(indicator["avg_queue_length"], 4.0)
        self.assertEqual(indicator["avg_speed_mps"], 5.0)
        self.assertEqual(indicator["vehicle_count"], 2.0)
        self.assertEqual(indicator["max_event_ts_ms"], 4)
        self.assertEqual(indicator["window_end_sim_s"], 30.0)


class FakeSource:
    """Her poll'da siradaki grubu verir (Spark'in gecikmeli teslimini taklit eder)."""

    def __init__(self, batches):
        self.batches = list(batches)

    def poll(self, timeout_ms=0):
        return self.batches.pop(0) if self.batches else []


def indicator(junction, window_end):
    return {"intersection_id": junction, "window_end_sim_s": float(window_end), "run_id": "r"}


class IndicatorFeedTest(unittest.TestCase):
    def test_releases_only_at_boundary_and_waits_for_all_junctions(self):
        from indicators import IndicatorFeed

        source = FakeSource([[indicator("j1", 30)], [], [], [indicator("j2", 30)], []])
        feed = IndicatorFeed(source, ["j1", "j2"], 30, wait_s=2)
        self.assertEqual(feed.collect(35.0), [])       # sinir degil: tamponla
        released = feed.collect(60.0)                   # sinir: j2 gelene kadar bekler
        self.assertEqual([(m["intersection_id"], m["window_end_sim_s"]) for m in released],
                         [("j1", 30.0), ("j2", 30.0)])
        self.assertEqual(feed.collect(65.0), [])

    def test_gives_up_after_timeout(self):
        from indicators import IndicatorFeed

        feed = IndicatorFeed(FakeSource([[indicator("j1", 30)]]), ["j1", "j2"], 30, wait_s=0.3)
        self.assertEqual(len(feed.collect(60.0)), 1)


if __name__ == "__main__":
    unittest.main()
