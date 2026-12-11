import json
import tempfile
import unittest
from pathlib import Path

from redis_sentinel_quorum_validator.bounded import BoundedMap, BoundedQueue, TraceRecorder
from redis_sentinel_quorum_validator.errors import CapacityExceeded
from redis_sentinel_quorum_validator.metrics import percentile
from redis_sentinel_quorum_validator.pressure import EXPECTED_PRESSURE_RESOURCES, run_memory_pressure


class BoundedContainerTests(unittest.TestCase):
    def test_map_enforces_entry_cap(self) -> None:
        registry = BoundedMap("test:sentinel", max_entries=2, max_bytes=10_000)
        registry.put("s1", {"state": "SDOWN"})
        registry.put("s2", {"state": "ODOWN"})
        with self.assertRaises(CapacityExceeded):
            registry.put("s3", {"state": "SDOWN"})
        self.assertEqual(len(registry), 2)
        self.assertEqual(registry.rejections, 1)
        snapshot = registry.snapshot()
        self.assertLessEqual(snapshot.peak_entries, snapshot.max_entries)

    def test_map_enforces_byte_cap(self) -> None:
        registry = BoundedMap("test:bytes", max_entries=10, max_bytes=96)
        with self.assertRaises(CapacityExceeded):
            registry.put("oversized", {"payload": "x" * 220})
        self.assertEqual(registry.rejections, 1)

    def test_map_replacement_keeps_single_entry_and_updates_bytes(self) -> None:
        registry = BoundedMap("test:replace", max_entries=10, max_bytes=10_000)
        registry.put("key", "a" * 10)
        first_bytes = registry.snapshot().bytes_used
        registry.put("key", "b" * 100)
        self.assertEqual(len(registry), 1)
        self.assertGreater(registry.snapshot().bytes_used, first_bytes)

    def test_queue_enforces_depth_and_bytes(self) -> None:
        queue = BoundedQueue("test:queue", max_depth=2, max_bytes=10_000)
        queue.push({"offset": 1})
        queue.push({"offset": 2})
        with self.assertRaises(CapacityExceeded):
            queue.push({"offset": 3})
        byte_queue = BoundedQueue("test:queue-bytes", max_depth=10, max_bytes=64)
        with self.assertRaises(CapacityExceeded):
            byte_queue.push({"payload": "y" * 200})

    def test_trace_recorder_writes_jsonl(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "trace.jsonl"
            recorder = TraceRecorder(str(path))
            recorder.record("test_event", 12, value="ok")
            recorder.close()
            lines = path.read_text(encoding="utf-8").splitlines()
            event = json.loads(lines[0])
            self.assertEqual(event["type"], "test_event")
            self.assertEqual(event["at_ms"], 12)
            self.assertEqual(event["value"], "ok")

    def test_percentile(self) -> None:
        self.assertEqual(percentile([1, 2, 3, 4], 0.5), 2.5)
        self.assertEqual(percentile([7], 0.99), 7)


class MemoryPressureTests(unittest.TestCase):
    def test_all_required_state_classes_really_overflow(self) -> None:
        pressure = run_memory_pressure()
        self.assertTrue(pressure["cap_reproduction_ok"])
        for resource in EXPECTED_PRESSURE_RESOURCES:
            self.assertIn(resource, pressure["rejection_resources"])
        for case in pressure["cases"]:
            if case["name"] in EXPECTED_PRESSURE_RESOURCES:
                self.assertEqual(case["raised"], "CapacityExceeded", case)
                self.assertGreaterEqual(case["rejections"], 1)


if __name__ == "__main__":
    unittest.main()
