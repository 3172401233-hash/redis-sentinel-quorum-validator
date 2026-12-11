import unittest

from redis_sentinel_quorum_validator.engine import run_canonical
from redis_sentinel_quorum_validator.naive import REQUIRED_PATHOLOGY_CODES, run_naive_control
from redis_sentinel_quorum_validator.verifier import InvariantMonitor


class CanonicalScenarioTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.result = run_canonical()
        cls.system = cls.result["system"]
        cls.violations = InvariantMonitor(cls.system).verify()

    def test_canonical_run_and_independent_audit_pass(self) -> None:
        self.assertTrue(self.result["ok"])
        self.assertEqual(self.result["violations"], [])
        self.assertEqual(self.violations, [])

    def test_slo_deadlines_are_met(self) -> None:
        self.assertIsNotNone(self.result["recovery_time_ms"])
        self.assertLessEqual(self.result["recovery_time_ms"], 3_000)
        self.assertIsNotNone(self.result["client_rebind_max_ms"])
        self.assertLessEqual(self.result["client_rebind_max_ms"], 5_000)
        self.assertEqual(self.result["recovery_time_ms"], 1_600)
        self.assertEqual(self.result["client_rebind_max_ms"], 4_800)

    def test_single_epoch_and_unique_sentinel_conclusion(self) -> None:
        decision = self.system.critical["decision"]
        self.assertEqual(decision["epoch"], 6)
        self.assertEqual(decision["voter_ids"], ["sentinel-1", "sentinel-2"])
        self.assertEqual(len(self.system.authority.decisions), 1)
        signatures = {
            (s.last_config["epoch"], s.last_config["master_id"], s.last_config["master_address"])
            for s in self.system.sentinels.values()
        }
        self.assertEqual(signatures, {(6, "replica-new-b", "10.0.0.2:6379")})
        answers = self.system.critical["sentinel_answers_after_publish"]
        self.assertEqual(
            {(v["epoch"], v["master_id"], v["address"]) for v in answers.values()},
            {(6, "replica-new-b", "10.0.0.2:6379")},
        )

    def test_expired_sdown_and_duplicate_promotion_are_contained(self) -> None:
        expired = self.system.critical["expired_sdown_restore"]
        self.assertFalse(expired["restored"])
        self.assertGreaterEqual(expired["rejected_count"], 1)
        duplicate = self.system.critical["duplicate_promotion"]
        self.assertTrue(duplicate["duplicate"])
        self.assertEqual(
            self.system.nodes[self.system.new_master_id].promotion_count, 1
        )

    def test_confirmed_write_zero_loss_and_retry_idempotent(self) -> None:
        original = self.system.critical["original_write"]
        self.assertEqual(original["offset"], 1_001)
        reconciliation = self.system.critical["reconciliation"]
        self.assertEqual(reconciliation["imported"], ["req-redis-81978"])
        self.assertEqual(
            self.system.critical["reconciliation_second_pass"]["imported"], []
        )
        old_retry = self.system.critical["old_master_retry"]
        self.assertFalse(old_retry["ok"])
        self.assertEqual(old_retry["status"], "OLD_MASTER_FENCED")
        new_retry = self.system.critical["new_master_retry"]
        self.assertEqual(new_retry["status"], "DEDUPED")
        self.assertEqual(new_retry["offset"], 1_001)
        new_master = self.system.nodes[self.system.new_master_id]
        self.assertIsNotNone(new_master.idempotency.get("req-redis-81978"))
        self.assertEqual(self.system.kv["order:81978"], original["value"])

    def test_exactly_one_writer_and_offsets_converge(self) -> None:
        writable = [
            node.node_id for node in self.system.nodes.values()
            if node.role == "master" and node.writable
        ]
        self.assertEqual(writable, ["replica-new-b"])
        new_offset = self.system.nodes[self.system.new_master_id].offset
        for node_id in ("old-master-a", "replica-lag-c"):
            self.assertEqual(self.system.nodes[node_id].offset, new_offset)
            self.assertEqual(self.system.nodes[node_id].epoch, 6)
        self.assertEqual(self.system.nodes["old-master-a"].offset_resets, 0)

    def test_all_clients_and_tracking_converge(self) -> None:
        self.assertEqual(len(self.system.clients), 32)
        new_id = self.system.new_master_id
        new_offset = self.system.nodes[new_id].offset
        for client_id, client in self.system.clients.items():
            self.assertEqual(client.current_master_id, new_id)
            self.assertEqual(client.epoch, 6)
            session = self.system.tracking.sessions.get(client_id)
            self.assertEqual(session["epoch"], 6)
            self.assertEqual(session["master_id"], new_id)
            self.assertEqual(session["offset"], new_offset)
        self.assertEqual(len(self.system.pending.table), 0)

    def test_all_memory_peak_snapshots_respect_hard_caps(self) -> None:
        for snapshot in self.system.memory_snapshot().values():
            if snapshot["max_entries"] is not None:
                self.assertLessEqual(snapshot["peak_entries"], snapshot["max_entries"], snapshot)
            if snapshot["max_bytes"] is not None:
                self.assertLessEqual(snapshot["peak_bytes"], snapshot["max_bytes"], snapshot)
            self.assertEqual(snapshot["rejections"], 0, snapshot)

    def test_unaffected_billing_cluster_remains_normal(self) -> None:
        billing = self.system.billing_result
        self.assertEqual(billing["requests"], 180)
        self.assertEqual(billing["writes"], 45)
        self.assertEqual(billing["reads"], 135)
        self.assertEqual(billing["failures"], 0)
        self.assertEqual(billing["epoch"], 1)
        self.assertEqual(billing["master_offset"], 545)
        self.assertEqual(billing["replica_offset"], 545)
        self.assertEqual(self.system.billing.master.epoch, 1)


class NaiveControlTests(unittest.TestCase):
    def test_naive_control_reproduces_all_target_pathologies(self) -> None:
        control = run_naive_control()
        self.assertTrue(control["control_reproduction_ok"])
        self.assertGreaterEqual(control["pathology_count"], len(REQUIRED_PATHOLOGY_CODES))
        for code in REQUIRED_PATHOLOGY_CODES:
            self.assertIn(code, control["codes"])
        final_state = control["final_state"]
        self.assertTrue(final_state["split_brain"])
        self.assertEqual(final_state["writable_masters"], ["old-master-a", "replica-new-b"])
        self.assertFalse(final_state["confirmed_write_present_on_new"])
        answers = final_state["sentinel_answers"]
        self.assertEqual(answers["sentinel-1"]["master_id"], "replica-new-b")
        self.assertEqual(answers["sentinel-2"]["master_id"], "old-master-a")


if __name__ == "__main__":
    unittest.main()
