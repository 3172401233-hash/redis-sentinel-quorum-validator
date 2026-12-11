import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class AcceptanceCliTests(unittest.TestCase):
    def test_acceptance_cli_writes_passing_report_and_summary(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            command = [
                sys.executable,
                str(ROOT / "run_validator.py"),
                "acceptance",
                "--output",
                str(output / "report.json"),
                "--summary",
                str(output / "summary.json"),
                "--trace",
                str(output / "trace.jsonl"),
            ]
            process = subprocess.run(
                command, cwd=ROOT, capture_output=True, text=True, timeout=60
            )
            self.assertEqual(process.returncode, 0, process.stdout + process.stderr)
            summary = json.loads((output / "summary.json").read_text(encoding="utf-8"))
            report = json.loads((output / "report.json").read_text(encoding="utf-8"))
            self.assertTrue(summary["ok"])
            self.assertEqual(summary["verdict"], "PASS")
            self.assertEqual(summary["gate_failed"], 0)
            self.assertGreaterEqual(summary["gate_total"], 60)
            self.assertEqual(summary["failover_time_ms"], 1600)
            self.assertEqual(summary["client_rebind_max_ms"], 4800)
            self.assertEqual(summary["confirmed_write_loss_count"], 0)
            self.assertTrue(summary["memory_pressure_ok"])
            self.assertEqual(report["verdict"], "PASS")
            self.assertTrue((output / "trace.jsonl").read_text(encoding="utf-8").strip())

    def test_run_cli_emits_machine_readable_result(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            command = [
                sys.executable,
                str(ROOT / "run_validator.py"),
                "run",
                "--report",
                str(output / "run.json"),
                "--trace",
                str(output / "run-trace.jsonl"),
            ]
            process = subprocess.run(
                command, cwd=ROOT, capture_output=True, text=True, timeout=60
            )
            self.assertEqual(process.returncode, 0, process.stdout + process.stderr)
            payload = json.loads((output / "run.json").read_text(encoding="utf-8"))
            self.assertTrue(payload["ok"])
            self.assertEqual(payload["violations"], [])
            self.assertEqual(payload["confirmed_write_loss_count"], 0)
            self.assertEqual(payload["naive_control"]["pathology_count"], 12)

    def test_pressure_cli_reports_all_caps(self) -> None:
        process = subprocess.run(
            [sys.executable, str(ROOT / "run_validator.py"), "pressure"],
            cwd=ROOT,
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(process.returncode, 0, process.stdout + process.stderr)
        payload = json.loads(process.stdout)
        self.assertTrue(payload["cap_reproduction_ok"])
        self.assertEqual(len(payload["rejection_resources"]), 8)


if __name__ == "__main__":
    unittest.main()
