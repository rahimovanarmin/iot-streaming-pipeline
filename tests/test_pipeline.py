import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from src.generate_events import generate_events, write_replay
from src.validation import validate_event
from src.windowing import get_window_bounds, get_watermark, is_window_closed

BASE = datetime(2026, 1, 1, tzinfo=timezone.utc)


def sample(**overrides):
    event = {"event_id": "e1", "sensor_id": "sensor-01",
             "event_timestamp": BASE.isoformat(), "temperature": 23.5}
    event.update(overrides)
    return json.dumps(event)


class GeneratorTests(unittest.TestCase):
    def test_reproducibility_and_id(self):
        a, _, _ = generate_events()
        self.assertEqual(a, generate_events()[0])
        self.assertEqual(len(a), 1200)
        self.assertEqual(len({e["replay_id"] for e in a}), 1200)
        self.assertEqual(a, sorted(a, key=lambda x: (x["arrival_seconds"], x["sequence"])))

    def test_default_faults(self):
        events, late, malformed = generate_events()
        self.assertEqual((late, malformed), (60, 12))
        delays = [e["arrival_seconds"] - (e["sequence"] // 5) * 5 for e in events]
        self.assertEqual(delays.count(6), 30)
        self.assertEqual(delays.count(240), 30)
        invalid = 0
        for e in events:
            try:
                validate_event(e["value"], e["key"])
            except ValueError:
                invalid += 1
        self.assertEqual(invalid, 12)

    def test_configurable_faults(self):
        _, late, malformed = generate_events(13, .10, .02)
        self.assertEqual((late, malformed), (120, 24))
        with self.assertRaises(ValueError):
            generate_events(13, -0.1, 0.02)

    def test_replay_file_is_stable(self):
        with tempfile.TemporaryDirectory() as path:
            a = Path(path) / "a.jsonl"
            b = Path(path) / "b.jsonl"
            write_replay(a)
            write_replay(b)
            self.assertEqual(a.read_bytes(), b.read_bytes())


class ValidationTests(unittest.TestCase):
    def test_valid(self):
        self.assertEqual(str(validate_event(sample(), "sensor-01").temperature), "23.5")

    def test_invalid_json_and_burst(self):
        for _ in range(50):
            with self.assertRaises(ValueError):
                validate_event("{broken", "sensor-01")
        self.assertEqual(validate_event(sample(), "sensor-01").event_id, "e1")

    def test_invalid_field_values(self):
        for overrides in (
            {"temperature": True}, {"temperature": "23"}, {"temperature": float("nan")},
            {"temperature": 999}, {"event_timestamp": "bad"},
            {"event_timestamp": "2026-01-01T00:00:00"},
            {"event_id": ""}, {"sensor_id": "different"},
        ):
            with self.subTest(overrides=overrides), self.assertRaises(ValueError):
                validate_event(sample(**overrides), "sensor-01")

    def test_missing_field(self):
        data = json.loads(sample())
        del data["temperature"]
        with self.assertRaises(ValueError):
            validate_event(json.dumps(data), "sensor-01")


class WindowTests(unittest.TestCase):
    def test_boundaries(self):
        self.assertEqual(get_window_bounds(BASE + timedelta(seconds=59)), (BASE, BASE + timedelta(seconds=60)))
        self.assertEqual(get_window_bounds(BASE + timedelta(seconds=60))[0], BASE + timedelta(seconds=60))

    def test_late_boundary(self):
        end = BASE + timedelta(seconds=60)
        self.assertFalse(is_window_closed(end, None))
        self.assertFalse(is_window_closed(end, BASE + timedelta(seconds=89)))
        self.assertTrue(is_window_closed(end, BASE + timedelta(seconds=90)))
        self.assertEqual(get_watermark(BASE + timedelta(seconds=90)), end)

    def test_out_of_order(self):
        end = get_window_bounds(BASE + timedelta(seconds=4))[1]
        self.assertFalse(is_window_closed(end, BASE + timedelta(seconds=50)))
        self.assertTrue(is_window_closed(end, BASE + timedelta(seconds=240)))


class ReferenceTests(unittest.TestCase):
    def test_default_reference(self):
        from src.verify import expected_results
        with tempfile.TemporaryDirectory() as path:
            replay = Path(path) / "replay.jsonl"
            write_replay(replay)
            windows, late, dead, processed = expected_results(replay)
            self.assertEqual((int(windows.event_count.sum()), len(late), len(dead), len(processed)),
                             (1158, 30, 12, 1200))
            self.assertEqual(len(windows), 100)


if __name__ == "__main__":
    unittest.main()
