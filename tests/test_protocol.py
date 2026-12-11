import unittest

from redis_sentinel_quorum_validator.model import (
    ClientSession,
    EpochAuthority,
    FailoverDecision,
    RedisNode,
    SentinelNode,
    TrackingRegistry,
)
from redis_sentinel_quorum_validator.errors import OffsetGuardError


class EpochAuthorityTests(unittest.TestCase):
    def test_divergent_local_epochs_normalize_to_one_monotonic_epoch(self) -> None:
        authority = EpochAuthority("order")
        epoch = authority.allocate_epoch([3, 4, 5], 1700)
        self.assertEqual(epoch, 6)
        decision = FailoverDecision(
            decision_id="FO-test-E6",
            cluster_id="order",
            epoch=epoch,
            old_master_id="old",
            new_master_id="new",
            leader_sentinel_id="s1",
            voter_ids=["s1", "s2"],
            quorum=2,
            created_at_ms=1700,
            odown_at_ms=1600,
        )
        authority.commit(decision)
        self.assertTrue(authority.is_current(6))
        self.assertFalse(authority.is_current(5))
        stale = authority.reject_stale_epoch(7, source="late", now_ms=1800)
        self.assertEqual(stale["current_epoch"], 6)

    def test_duplicate_promotion_is_idempotent(self) -> None:
        authority = EpochAuthority("order")
        decision = FailoverDecision(
            "FO-test", "order", 6, "old", "new", "s1", ["s1", "s2"], 2, 1700, 1600
        )
        authority.commit(decision)
        duplicate = authority.duplicate_promotion(requested_epoch=7, source="stale", now_ms=2800)
        self.assertTrue(duplicate["duplicate"])
        self.assertEqual(authority.duplicate_promotions, 1)
        self.assertEqual(authority.committed_epoch, 6)


class SentinelStateTests(unittest.TestCase):
    def test_expired_sdown_record_is_not_restored(self) -> None:
        sentinel = SentinelNode("sentinel-2", "addr", "order", config_epoch=4)
        stale = {"node_id": "old", "expires_at_ms": 800}
        self.assertIsNone(sentinel.restore_sdown(stale, 1520))
        self.assertEqual(sentinel.expired_restores_rejected, 1)
        self.assertEqual(len(sentinel.sdown), 0)

    def test_fresh_sdown_record_is_accepted(self) -> None:
        sentinel = SentinelNode("sentinel-1", "addr", "order", config_epoch=3)
        fresh = {"node_id": "old", "expires_at_ms": 2600}
        self.assertIsNotNone(sentinel.restore_sdown(fresh, 1520))
        self.assertEqual(len(sentinel.sdown), 1)
        self.assertEqual(sentinel.expired_restores_rejected, 0)

    def test_config_publication_is_monotonic(self) -> None:
        sentinel = SentinelNode("sentinel-1", "addr", "order", config_epoch=3)
        sentinel.publish_config({"epoch": 6, "master_id": "new", "master_address": "new:6379"})
        with self.assertRaises(Exception):
            sentinel.publish_config({"epoch": 5, "master_id": "old", "master_address": "old:6379"})


class RedisNodeFencingTests(unittest.TestCase):
    def test_offset_is_monotonic_and_reset_is_rejected(self) -> None:
        node = RedisNode("old", "old:6379", cluster_id="order", offset=1000)
        node.advance_offset(1001)
        with self.assertRaises(OffsetGuardError):
            node.advance_offset(999)

    def test_fence_blocks_writes_and_preserves_offset(self) -> None:
        node = RedisNode("old", "old:6379", cluster_id="order", role="master", epoch=1, offset=1001)
        fence = node.fence(6, 1920)
        self.assertFalse(node.writable)
        self.assertEqual(fence["offset"], 1001)
        allowed, code = node.can_accept_write(6)
        self.assertFalse(allowed)
        self.assertEqual(code, "OLD_MASTER_FENCED")

    def test_promotion_counts_duplicate_once(self) -> None:
        node = RedisNode("new", "new:6379", cluster_id="order", role="replica", epoch=1, offset=1001)
        first = node.promote(6, 2600)
        second = node.promote(6, 2800)
        self.assertFalse(first["duplicate"])
        self.assertTrue(second["duplicate"])
        self.assertEqual(node.promotion_count, 1)
        self.assertTrue(node.can_accept_write(6)[0])


class TrackingRegistryTests(unittest.TestCase):
    def test_epoch_reset_clears_stale_key_versions(self) -> None:
        registry = TrackingRegistry("order")
        client = ClientSession("client-1", "addr", "old", "old:6379", 1, 0)
        registry.register(client, tracking_client_id="track-client-1", offset=1000, now_ms=0)
        registry.invalidate_key("order:81978", 1001, 1001, 1, 900)
        self.assertEqual(len(registry.key_versions), 1)
        new_master = RedisNode("new", "new:6379", cluster_id="order", role="master", epoch=6, offset=1001)
        session = registry.reset_epoch(client, new_master, 6, 1001, 3400)
        self.assertEqual(len(registry.key_versions), 0)
        self.assertEqual(session["epoch"], 6)
        self.assertEqual(session["master_id"], "new")


if __name__ == "__main__":
    unittest.main()
