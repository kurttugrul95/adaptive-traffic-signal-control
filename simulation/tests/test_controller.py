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


if __name__ == "__main__":
    unittest.main()
