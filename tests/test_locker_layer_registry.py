"""Unit tests for M1 locker_layer_registry (TRAP-23, TRAP-26)."""

from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from parcel_locker_ab.locker_layer_registry import (
    DomainConfig,
    ExperimentLayer,
    LayerMutationRequest,
    LayerStatus,
    LayerValidationError,
    LockerLayerRegistryService,
    StaleVersionConflictError,
    TrafficBucket,
)
from parcel_locker_ab.storage import SqliteWalStore


def _make_layer(
    layer_id: str = "layer_qr_shortcut",
    start_utc: str = "2026-12-01T00:00:00Z",
    end_utc: str = "2026-12-10T00:00:00Z",
    salt: str = "salt_v1",
) -> ExperimentLayer:
    return ExperimentLayer(
        layer_id=layer_id,
        domain_id="dom_pickup_entry",
        layer_name="扫码开柜入口实验",
        hash_salt=salt,
        effective_start_utc=start_utc,
        effective_end_utc=end_utc,
        status=LayerStatus.ACTIVE,
        version=1,
        control_variant_id="control_code_entry",
        buckets=(
            TrafficBucket("control_code_entry", 0, 5000, 0.5, 0.0),
            TrafficBucket("treat_scan_one_tap", 5000, 10000, 0.5, 0.0),
        ),
        bucket_modulus=10000,
    )


class TestLockerLayerRegistry(unittest.TestCase):
    """Verify SQLite WAL persistence, half-open intervals, and optimistic locking."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.store = SqliteWalStore(Path(self._tmp.name) / "registry.sqlite3")
        self.registry = LockerLayerRegistryService(self.store)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_wal_mode_and_domain_layer_roundtrip(self) -> None:
        self.assertEqual(self.store.journal_mode(), "wal")
        domain = DomainConfig("dom_pickup_entry", "入口互斥域", "mutex", None, ("layer_qr_shortcut",))
        self.registry.upsert_domain(domain)
        saved = self.registry.register_layer(_make_layer())
        loaded = self.registry.get_layer("layer_qr_shortcut")
        self.assertIsNotNone(loaded)
        assert loaded is not None
        self.assertEqual(loaded.config_digest(), saved.config_digest())
        self.assertEqual(len(self.registry.list_domains()), 1)

    def test_trap23_half_open_window_and_bucket_boundaries(self) -> None:
        """TRAP-23: Adjacent half-open windows [start, end) and buckets neither overlap nor drop."""
        layer_a = _make_layer("layer_phase_a", "2026-12-01T00:00:00Z", "2026-12-05T00:00:00Z")
        layer_b = _make_layer("layer_phase_b", "2026-12-05T00:00:00Z", "2026-12-10T00:00:00Z")
        self.registry.register_layer(layer_a)
        self.registry.register_layer(layer_b)

        at_boundary = [item.layer_id for item in self.registry.list_active_layers_at("2026-12-05T00:00:00Z")]
        self.assertEqual(at_boundary, ["layer_phase_b"])

        before_end = [item.layer_id for item in self.registry.list_active_layers_at("2026-12-04T23:59:59Z")]
        self.assertEqual(before_end, ["layer_phase_a"])

        at_final_end = self.registry.list_active_layers_at("2026-12-10T00:00:00Z")
        self.assertEqual(at_final_end, [])

        partition = self.registry.partition_timestamps_into_windows(
            timestamps=(
                "2026-12-01T00:00:00Z",
                "2026-12-05T00:00:00Z",
                "2026-12-09T23:59:59Z",
                "2026-12-10T00:00:00Z",
            ),
            windows=(
                ("phase_a", "2026-12-01T00:00:00Z", "2026-12-05T00:00:00Z"),
                ("phase_b", "2026-12-05T00:00:00Z", "2026-12-10T00:00:00Z"),
            ),
        )
        self.assertEqual(len(partition["phase_a"]), 1)
        self.assertEqual(len(partition["phase_b"]), 2)

        ctrl_bucket, treat_bucket = layer_a.buckets
        self.assertTrue(ctrl_bucket.contains_slot(0))
        self.assertTrue(ctrl_bucket.contains_slot(4999))
        self.assertFalse(ctrl_bucket.contains_slot(5000))
        self.assertTrue(treat_bucket.contains_slot(5000))
        self.assertFalse(treat_bucket.contains_slot(10000))

    def test_trap26_optimistic_lock_rejects_stale_update(self) -> None:
        """TRAP-26: Stale version update is rejected and cannot overwrite newer state."""
        self.registry.register_layer(_make_layer())
        updated = self.registry.update_layer(
            LayerMutationRequest(
                layer_id="layer_qr_shortcut",
                expected_version=1,
                hash_salt="salt_v2",
            )
        )
        self.assertEqual(updated.version, 2)
        self.assertEqual(updated.hash_salt, "salt_v2")

        with self.assertRaises(StaleVersionConflictError) as ctx:
            self.registry.update_layer(
                LayerMutationRequest(
                    layer_id="layer_qr_shortcut",
                    expected_version=1,
                    hash_salt="stale_salt_overwrite",
                )
            )
        self.assertEqual(ctx.exception.expected_version, 1)
        self.assertEqual(ctx.exception.actual_version, 2)
        latest = self.registry.get_layer("layer_qr_shortcut")
        assert latest is not None
        self.assertEqual(latest.hash_salt, "salt_v2")

    def test_rejects_overlapping_buckets(self) -> None:
        bad = ExperimentLayer(
            layer_id="layer_overlap",
            domain_id="dom_pickup_entry",
            layer_name="重叠桶测试",
            hash_salt="salt_bad",
            effective_start_utc="2026-12-01T00:00:00Z",
            effective_end_utc="2026-12-02T00:00:00Z",
            status=LayerStatus.ACTIVE,
            version=1,
            control_variant_id="ctrl",
            buckets=(
                TrafficBucket("ctrl", 0, 5001, 0.5),
                TrafficBucket("treat", 5000, 10000, 0.5),
            ),
        )
        with self.assertRaises(LayerValidationError):
            self.registry.register_layer(bad)

    def test_rejects_inverted_window_and_missing_control(self) -> None:
        bad_window = _make_layer("layer_bad_win", "2026-12-05T00:00:00Z", "2026-12-05T00:00:00Z")
        with self.assertRaises(LayerValidationError):
            self.registry.register_layer(bad_window)

        bad_ctrl = ExperimentLayer(
            layer_id="layer_no_ctrl",
            domain_id="dom_pickup_entry",
            layer_name="缺控制组测试",
            hash_salt="salt_x",
            effective_start_utc="2026-12-01T00:00:00Z",
            effective_end_utc="2026-12-03T00:00:00Z",
            status=LayerStatus.ACTIVE,
            version=1,
            control_variant_id="nonexistent_ctrl",
            buckets=(
                TrafficBucket("control_code_entry", 0, 5000, 0.5),
                TrafficBucket("treat_scan_one_tap", 5000, 10000, 0.5),
            ),
        )
        with self.assertRaises(LayerValidationError):
            self.registry.register_layer(bad_ctrl)

    def test_bootstrap_policy_is_idempotent(self) -> None:
        policy = {
            "bucket_modulus": 10000,
            "domains": [
                {
                    "domain_id": "dom_pickup_entry",
                    "domain_name": "入口域",
                    "allocation_mode": "mutex",
                    "parent_domain_id": None,
                    "layer_ids": ["layer_qr_shortcut"],
                }
            ],
            "layers": [
                {
                    "layer_id": "layer_qr_shortcut",
                    "domain_id": "dom_pickup_entry",
                    "layer_name": "扫码入口",
                    "hash_salt": "salt_1",
                    "effective_start_utc": "2026-12-01T00:00:00Z",
                    "effective_end_utc": "2026-12-31T00:00:00Z",
                    "status": "ACTIVE",
                    "version": 1,
                    "control_variant_id": "ctrl",
                    "buckets": [
                        {"variant_id": "ctrl", "bucket_start": 0, "bucket_end": 5000, "expected_ratio": 0.5},
                        {"variant_id": "treat", "bucket_start": 5000, "bucket_end": 10000, "expected_ratio": 0.5},
                    ],
                }
            ],
        }
        first = self.registry.bootstrap_from_policy(policy)
        second = self.registry.bootstrap_from_policy(policy)
        self.assertEqual(first["layers_loaded"], 1)
        self.assertEqual(second["layers_loaded"], 0)

    def test_config_digest_changes_on_salt_or_status_mutation(self) -> None:
        initial = self.registry.register_layer(_make_layer())
        updated = self.registry.update_layer(
            LayerMutationRequest(
                layer_id="layer_qr_shortcut",
                expected_version=1,
                status=LayerStatus.ROLLED_BACK,
                forced_variant_id="control_code_entry",
                rollback_reason="guardrail breach",
            )
        )
        self.assertNotEqual(initial.config_digest(), updated.config_digest())
        self.assertEqual(updated.forced_variant_id, "control_code_entry")


if __name__ == "__main__":
    unittest.main()
