"""Unit tests for M3 mutex_domain_guard (TRAP-54)."""

from __future__ import annotations

import unittest

from parcel_locker_ab.locker_layer_registry import (
    DomainConfig,
    ExperimentLayer,
    LayerStatus,
    TrafficBucket,
)
from parcel_locker_ab.mutex_domain_guard import (
    DomainTopologyCycleError,
    MutexDomainGuardService,
)
from parcel_locker_ab.ortho_hash_splitter import (
    AssignmentReason,
    BucketAssignment,
    OrthogonalSplitPlan,
)


def _sample_domains() -> tuple[DomainConfig, ...]:
    return (
        DomainConfig("dom_pickup_entry", "入口互斥域", "mutex", None, ("layer_qr", "layer_face")),
        DomainConfig("dom_notify", "提醒正交域", "shared_orthogonal", "dom_pickup_entry", ("layer_nudge",)),
    )


def _sample_layers(salt_qr: str = "salt_qr_v1", version_qr: int = 1) -> tuple[ExperimentLayer, ...]:
    return (
        ExperimentLayer(
            "layer_qr",
            "dom_pickup_entry",
            "扫码",
            salt_qr,
            "2026-12-01T00:00:00Z",
            "2026-12-31T00:00:00Z",
            LayerStatus.ACTIVE,
            version_qr,
            "ctrl_qr",
            (TrafficBucket("ctrl_qr", 0, 5000, 0.5), TrafficBucket("treat_qr", 5000, 10000, 0.5)),
        ),
        ExperimentLayer(
            "layer_face",
            "dom_pickup_entry",
            "刷脸",
            "salt_face_v1",
            "2026-12-01T00:00:00Z",
            "2026-12-31T00:00:00Z",
            LayerStatus.ACTIVE,
            1,
            "ctrl_face",
            (TrafficBucket("ctrl_face", 0, 5000, 0.5), TrafficBucket("treat_face", 5000, 10000, 0.5)),
        ),
        ExperimentLayer(
            "layer_nudge",
            "dom_notify",
            "提醒",
            "salt_nudge_v1",
            "2026-12-01T00:00:00Z",
            "2026-12-31T00:00:00Z",
            LayerStatus.ACTIVE,
            1,
            "ctrl_nudge",
            (TrafficBucket("ctrl_nudge", 0, 5000, 0.5), TrafficBucket("treat_nudge", 5000, 10000, 0.5)),
        ),
    )


def _make_plan(unit_key: str, qr_treat: bool, face_treat: bool, nudge_treat: bool) -> OrthogonalSplitPlan:
    return OrthogonalSplitPlan(
        request_id=f"req_{unit_key}",
        unit_key=unit_key,
        utc_timestamp="2026-12-03T01:00:00Z",
        utc_time_bucket="2026-12-03Z",
        assignments=(
            BucketAssignment(
                f"req_{unit_key}",
                unit_key,
                "layer_qr",
                "dom_pickup_entry",
                1,
                "2026-12-03T01:00:00Z",
                "2026-12-03Z",
                6000 if qr_treat else 1000,
                "treat_qr" if qr_treat else "ctrl_qr",
                not qr_treat,
                AssignmentReason.HASH_BUCKET_MATCH,
                "d1",
            ),
            BucketAssignment(
                f"req_{unit_key}",
                unit_key,
                "layer_face",
                "dom_pickup_entry",
                1,
                "2026-12-03T01:00:00Z",
                "2026-12-03Z",
                7200 if face_treat else 1200,
                "treat_face" if face_treat else "ctrl_face",
                not face_treat,
                AssignmentReason.HASH_BUCKET_MATCH,
                "d2",
            ),
            BucketAssignment(
                f"req_{unit_key}",
                unit_key,
                "layer_nudge",
                "dom_notify",
                1,
                "2026-12-03T01:00:00Z",
                "2026-12-03Z",
                8100 if nudge_treat else 500,
                "treat_nudge" if nudge_treat else "ctrl_nudge",
                not nudge_treat,
                AssignmentReason.HASH_BUCKET_MATCH,
                "d3",
            ),
        ),
    )


class TestMutexDomainGuard(unittest.TestCase):
    """Verify DAG cycle rejection, mutex cross-talk suppression, and keyed cache invalidation."""

    def setUp(self) -> None:
        self.guard = MutexDomainGuardService()

    def test_trap54_cycle_detection_and_config_change_cache_invalidation(self) -> None:
        """TRAP-54: Detect domain DAG cycle and automatically invalidate cache when layer config changes."""
        cyclic = (
            DomainConfig("dom_a", "A", "mutex", "dom_b", ("l_a",)),
            DomainConfig("dom_b", "B", "mutex", "dom_a", ("l_b",)),
        )
        with self.assertRaises(DomainTopologyCycleError):
            self.guard.validate_domain_dag(cyclic)

        domains = _sample_domains()
        layers_v1 = _sample_layers(salt_qr="salt_qr_v1", version_qr=1)
        plans = [_make_plan("u1@S1", qr_treat=True, face_treat=False, nudge_treat=True)]

        first = self.guard.audit_split_plans(plans, domains, layers_v1)
        second = self.guard.audit_split_plans(plans, domains, layers_v1)
        self.assertFalse(first.cache_state.cache_hit)
        self.assertTrue(second.cache_state.cache_hit)
        self.assertEqual(second.cache_state.invalidation_count, 0)

        layers_v2 = _sample_layers(salt_qr="salt_qr_v2_rotated", version_qr=2)
        third = self.guard.audit_split_plans(plans, domains, layers_v2)
        self.assertFalse(third.cache_state.cache_hit)
        self.assertNotEqual(third.cache_state.cache_key, first.cache_state.cache_key)
        self.assertEqual(third.cache_state.invalidation_count, 1)
        self.assertEqual(self.guard.cache_entry_count(), 1)

    def test_self_loop_domain_raises_cycle_error(self) -> None:
        self_loop = (DomainConfig("dom_self", "Self", "mutex", "dom_self", ("l1",)),)
        with self.assertRaises(DomainTopologyCycleError):
            self.guard.validate_domain_dag(self_loop)

    def test_unknown_parent_domain_raises_value_error(self) -> None:
        broken = (DomainConfig("dom_child", "Child", "shared_orthogonal", "dom_missing", ("l1",)),)
        with self.assertRaises(ValueError):
            self.guard.validate_domain_dag(broken)

    def test_mutex_cross_talk_detected_and_suppressed_to_control(self) -> None:
        domains = _sample_domains()
        layers = _sample_layers()
        plans = [_make_plan("u_clash@S1", qr_treat=True, face_treat=True, nudge_treat=True)]
        report = self.guard.audit_split_plans(plans, domains, layers)
        self.assertTrue(report.has_conflict)
        self.assertEqual(report.conflict_count, 1)
        conflict = report.conflicts[0]
        self.assertEqual(conflict.retained_layer_id, "layer_qr")
        self.assertEqual(conflict.suppressed_layer_ids, ("layer_face",))
        resolved = report.resolved_exposures[0]
        self.assertEqual(resolved.effective_variants["layer_qr"], "treat_qr")
        self.assertEqual(resolved.effective_variants["layer_face"], "ctrl_face")
        self.assertEqual(resolved.effective_variants["layer_nudge"], "treat_nudge")

    def test_shared_orthogonal_domain_allows_simultaneous_treatments(self) -> None:
        domains = _sample_domains()
        layers = _sample_layers()
        plans = [_make_plan("u_ok@S1", qr_treat=True, face_treat=False, nudge_treat=True)]
        report = self.guard.audit_split_plans(plans, domains, layers)
        self.assertFalse(report.has_conflict)
        self.assertEqual(report.conflict_count, 0)

    def test_topological_order_places_parent_before_child(self) -> None:
        order = self.guard.validate_domain_dag(tuple(reversed(_sample_domains())))
        self.assertEqual(order, ("dom_pickup_entry", "dom_notify"))

    def test_empty_plans_batch_returns_clean_report(self) -> None:
        report = self.guard.audit_split_plans((), _sample_domains(), _sample_layers())
        self.assertEqual(report.total_units_checked, 0)
        self.assertFalse(report.has_conflict)


if __name__ == "__main__":
    unittest.main()
