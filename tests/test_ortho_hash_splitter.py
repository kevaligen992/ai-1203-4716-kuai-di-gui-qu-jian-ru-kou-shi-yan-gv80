"""Unit tests for M2 ortho_hash_splitter (TRAP-11)."""

from __future__ import annotations

import unittest

from parcel_locker_ab.locker_layer_registry import (
    ExperimentLayer,
    LayerStatus,
    TrafficBucket,
)
from parcel_locker_ab.ortho_hash_splitter import (
    AssignmentReason,
    AssignmentRequest,
    OrthoHashSplitterService,
    TimeBucketGranularity,
)


def _layer(layer_id: str, salt: str, status: LayerStatus = LayerStatus.ACTIVE) -> ExperimentLayer:
    return ExperimentLayer(
        layer_id=layer_id,
        domain_id="dom_pickup_entry",
        layer_name=layer_id,
        hash_salt=salt,
        effective_start_utc="2026-12-01T00:00:00Z",
        effective_end_utc="2026-12-31T00:00:00Z",
        status=status,
        version=1,
        control_variant_id="ctrl",
        buckets=(
            TrafficBucket("ctrl", 0, 5000, 0.5),
            TrafficBucket("treat", 5000, 10000, 0.5),
        ),
        forced_variant_id="ctrl" if status == LayerStatus.ROLLED_BACK else None,
    )


class TestOrthoHashSplitter(unittest.TestCase):
    """Verify salted SHA-256 splitting, UTC normalization, and layer orthogonality."""

    def setUp(self) -> None:
        self.splitter = OrthoHashSplitterService()

    def test_trap11_mixed_timezone_normalizes_to_same_utc_bucket(self) -> None:
        """TRAP-11: Equivalent Z and +08:00 timestamps must map to identical UTC bucket and slot."""
        layer = _layer("layer_qr_shortcut", "salt_tz_test")
        req_utc = AssignmentRequest(
            request_id="req_z",
            recipient_id="rcpt_901",
            locker_cabinet_id="CAB-01",
            station_code="STN_01",
            event_timestamp="2026-12-03T00:15:00Z",
            granularity=TimeBucketGranularity.HOUR,
        )
        req_beijing = AssignmentRequest(
            request_id="req_cst",
            recipient_id="rcpt_901",
            locker_cabinet_id="CAB-01",
            station_code="STN_01",
            event_timestamp="2026-12-03T08:15:00+08:00",
            granularity=TimeBucketGranularity.HOUR,
        )
        res_utc = self.splitter.assign_single_layer(req_utc, layer)
        res_cst = self.splitter.assign_single_layer(req_beijing, layer)

        self.assertEqual(res_utc.utc_timestamp, "2026-12-03T00:15:00Z")
        self.assertEqual(res_cst.utc_timestamp, res_utc.utc_timestamp)
        self.assertEqual(res_cst.utc_time_bucket, res_utc.utc_time_bucket)
        self.assertEqual(res_cst.hash_slot, res_utc.hash_slot)
        self.assertEqual(res_cst.variant_id, res_utc.variant_id)

    def test_deterministic_hash_stability_across_calls(self) -> None:
        layer = _layer("layer_qr_shortcut", "salt_det")
        req = AssignmentRequest("r1", "u1", "C1", "S1", "2026-12-03T10:00:00Z")
        first = self.splitter.assign_single_layer(req, layer)
        second = self.splitter.assign_single_layer(req, layer)
        self.assertEqual(first, second)

    def test_different_salts_yield_orthogonal_independent_layers(self) -> None:
        layer_a = _layer("layer_a", "salt_alpha_91")
        layer_b = _layer("layer_b", "salt_beta_37")
        requests = [
            AssignmentRequest(f"req_{idx}", f"user_{idx}", "C1", "S1", "2026-12-03T04:00:00Z")
            for idx in range(400)
        ]
        metrics = self.splitter.measure_layer_orthogonality(requests, layer_a, layer_b)
        self.assertEqual(metrics["sample_size"], 400.0)
        self.assertLess(metrics["max_independence_gap"], 0.06)

    def test_rolled_back_layer_forces_control_variant(self) -> None:
        layer = _layer("layer_rb", "salt_rb", status=LayerStatus.ROLLED_BACK)
        req = AssignmentRequest("r2", "u2", "C1", "S1", "2026-12-03T10:00:00Z")
        res = self.splitter.assign_single_layer(req, layer)
        self.assertEqual(res.variant_id, "ctrl")
        self.assertTrue(res.is_control)
        self.assertEqual(res.reason, AssignmentReason.ROLLED_BACK_CONTROL)

    def test_out_of_window_falls_back_to_control(self) -> None:
        layer = _layer("layer_win", "salt_win")
        req = AssignmentRequest("r3", "u3", "C1", "S1", "2026-12-31T00:00:00Z")
        res = self.splitter.assign_single_layer(req, layer)
        self.assertEqual(res.variant_id, "ctrl")
        self.assertEqual(res.reason, AssignmentReason.OUT_OF_ACTIVE_WINDOW)

    def test_naive_timestamp_without_timezone_raises(self) -> None:
        layer = _layer("layer_naive", "salt_n")
        req = AssignmentRequest("r4", "u4", "C1", "S1", "2026-12-03T08:00:00")
        with self.assertRaises(ValueError):
            self.splitter.assign_single_layer(req, layer)

    def test_group_assignments_by_utc_bucket(self) -> None:
        layer = _layer("layer_grp", "salt_grp")
        reqs = [
            AssignmentRequest("r1", "u1", "C1", "S1", "2026-12-03T01:00:00Z"),
            AssignmentRequest("r2", "u2", "C1", "S1", "2026-12-03T09:00:00+08:00"),
        ]
        assignments = [self.splitter.assign_single_layer(req, layer) for req in reqs]
        grouped = self.splitter.group_assignments_by_utc_bucket(assignments)
        self.assertEqual(list(grouped.keys()), ["2026-12-03Z"])
        self.assertEqual(sum(grouped["2026-12-03Z"].values()), 2)


if __name__ == "__main__":
    unittest.main()
