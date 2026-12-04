"""Unit tests for M6 breaker_rollback_ctl (TRAP-26)."""

from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from parcel_locker_ab.breaker_rollback_ctl import (
    BreakerAction,
    BreakerPolicy,
    BreakerRollbackController,
    BreakerTriggerCode,
)
from parcel_locker_ab.locker_layer_registry import (
    ExperimentLayer,
    LayerMutationRequest,
    LayerStatus,
    LockerLayerRegistryService,
    StaleVersionConflictError,
    TrafficBucket,
)
from parcel_locker_ab.mutex_domain_guard import (
    MutexAuditReport,
    MutexCacheState,
    MutexConflictRecord,
)
from parcel_locker_ab.pickup_guardrail_eval import (
    CalibrationSummary,
    GuardrailEvalReport,
    GuardrailStatus,
    HistoricalBaselineStats,
)
from parcel_locker_ab.srm_chi_detector import SrmAuditResult, SrmStatus
from parcel_locker_ab.storage import SqliteWalStore


def _make_layer(layer_id: str = "layer_qr_shortcut") -> ExperimentLayer:
    return ExperimentLayer(
        layer_id=layer_id,
        domain_id="dom_pickup_entry",
        layer_name="扫码开柜入口",
        hash_salt="salt_b1",
        effective_start_utc="2026-12-01T00:00:00Z",
        effective_end_utc="2026-12-31T00:00:00Z",
        status=LayerStatus.ACTIVE,
        version=1,
        control_variant_id="control_code_entry",
        buckets=(
            TrafficBucket("control_code_entry", 0, 5000, 0.5),
            TrafficBucket("treat_scan_one_tap", 5000, 10000, 0.5),
        ),
    )


def _srm(status: SrmStatus) -> SrmAuditResult:
    return SrmAuditResult(
        layer_id="layer_qr_shortcut",
        layer_version=1,
        status=status,
        total_exposures=100,
        degrees_of_freedom=1,
        chi_square_stat=25.0 if status == SrmStatus.SEVERE_SRM else 0.4,
        g_test_stat=26.0 if status == SrmStatus.SEVERE_SRM else 0.4,
        p_value=1e-6 if status == SrmStatus.SEVERE_SRM else 0.52,
        max_ratio_drift_abs=0.25 if status == SrmStatus.SEVERE_SRM else 0.01,
        empty_bucket_count=1 if status == SrmStatus.ZERO_BUCKET_ANOMALY else 0,
        prior_logsumexp=0.693,
        trigger_breaker=(status in {SrmStatus.SEVERE_SRM, SrmStatus.ZERO_BUCKET_ANOMALY}),
        summary=f"srm={status.value}",
    )


def _guardrail(status: GuardrailStatus) -> GuardrailEvalReport:
    baseline = HistoricalBaselineStats("2026-12-03T00:00:00Z", 20, 0, 6.0, 1.0, 1.5, 0.5, 0.5, 0.5, 0.05, 0.01, 1.2, 0.2, 0.05)
    cal = CalibrationSummary(1.2, 0.2, 0.05, 0, 0.0, 0.85)
    return GuardrailEvalReport(
        layer_id="layer_qr_shortcut",
        control_variant_id="control_code_entry",
        cutoff_utc="2026-12-03T00:00:00Z",
        status=status,
        trigger_breaker=(status in {GuardrailStatus.BREACHED, GuardrailStatus.OOD_REJECTED}),
        breach_reasons=("timeout_rate_lift exceeded",) if status == GuardrailStatus.BREACHED else (),
        zero_positive_buckets=0,
        baseline_stats=baseline,
        calibration=cal,
    )


class TestBreakerRollbackCtl(unittest.TestCase):
    """Verify automatic rollback on SRM/guardrail/mutex anomalies and stale version defense."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.store = SqliteWalStore(Path(self._tmp.name) / "breaker.sqlite3")
        self.registry = LockerLayerRegistryService(self.store)
        self.layer = self.registry.register_layer(_make_layer())
        self.controller = BreakerRollbackController(self.registry, BreakerPolicy())

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_srm_severe_trips_rollback_and_increments_version(self) -> None:
        result = self.controller.evaluate_and_apply(
            layer=self.layer,
            srm_result=_srm(SrmStatus.SEVERE_SRM),
        )
        self.assertEqual(result.action, BreakerAction.ROLLED_BACK)
        self.assertEqual(result.previous_version, 1)
        self.assertEqual(result.new_version, 2)
        self.assertEqual(result.active_variant_override, "control_code_entry")
        self.assertIn(BreakerTriggerCode.SRM_SEVERE, result.triggers)
        persisted = self.registry.get_layer("layer_qr_shortcut")
        assert persisted is not None
        self.assertEqual(persisted.status, LayerStatus.ROLLED_BACK)
        self.assertEqual(persisted.version, 2)

    def test_guardrail_breach_trips_rollback(self) -> None:
        result = self.controller.evaluate_and_apply(
            layer=self.layer,
            guardrail_report=_guardrail(GuardrailStatus.BREACHED),
        )
        self.assertEqual(result.action, BreakerAction.ROLLED_BACK)
        self.assertIn(BreakerTriggerCode.GUARDRAIL_BREACH, result.triggers)

    def test_mutex_cross_talk_trips_rollback(self) -> None:
        mutex_rep = MutexAuditReport(
            topological_domains=("dom_pickup_entry",),
            total_units_checked=10,
            conflict_count=1,
            has_conflict=True,
            conflicts=(
                MutexConflictRecord(
                    "u1@S1",
                    "dom_pickup_entry",
                    ("layer_qr_shortcut", "layer_face_wakeup"),
                    ("treat_scan_one_tap", "treat_face"),
                    "layer_qr_shortcut",
                    ("layer_face_wakeup",),
                    "cross talk",
                ),
            ),
            resolved_exposures=(),
            cache_state=MutexCacheState("k1", "v1", "d1", "u1", False, 0),
        )
        result = self.controller.evaluate_and_apply(layer=self.layer, mutex_report=mutex_rep)
        self.assertEqual(result.action, BreakerAction.ROLLED_BACK)
        self.assertIn(BreakerTriggerCode.MUTEX_CROSS_TALK, result.triggers)

    def test_trap26_stale_breaker_writeback_rejected(self) -> None:
        """TRAP-26: Breaker writeback with outdated expected_version must be rejected safely."""
        # Simulate concurrent config update bumping version from 1 -> 2
        self.registry.update_layer(
            LayerMutationRequest(
                layer_id="layer_qr_shortcut",
                expected_version=1,
                hash_salt="salt_concurrent_v2",
            )
        )
        result = self.controller.evaluate_and_apply(
            layer=self.layer,
            expected_version=1,
            srm_result=_srm(SrmStatus.SEVERE_SRM),
            raise_on_stale=False,
        )
        self.assertEqual(result.action, BreakerAction.REJECTED_STALE_VERSION)
        self.assertEqual(result.new_version, 2)
        self.assertIsNotNone(result.stale_conflict_message)

        latest = self.registry.get_layer("layer_qr_shortcut")
        assert latest is not None
        self.assertEqual(latest.status, LayerStatus.ACTIVE)
        self.assertEqual(latest.hash_salt, "salt_concurrent_v2")

        with self.assertRaises(StaleVersionConflictError):
            self.controller.evaluate_and_apply(
                layer=self.layer,
                expected_version=1,
                srm_result=_srm(SrmStatus.SEVERE_SRM),
                raise_on_stale=True,
            )

    def test_healthy_signals_keep_layer_active(self) -> None:
        result = self.controller.evaluate_and_apply(
            layer=self.layer,
            srm_result=_srm(SrmStatus.HEALTHY),
            guardrail_report=_guardrail(GuardrailStatus.PASS),
        )
        self.assertEqual(result.action, BreakerAction.KEEP_ACTIVE)
        self.assertEqual(result.new_version, 1)

    def test_already_rolled_back_layer_is_idempotent(self) -> None:
        first = self.controller.evaluate_and_apply(
            layer=self.layer,
            srm_result=_srm(SrmStatus.SEVERE_SRM),
        )
        self.assertEqual(first.action, BreakerAction.ROLLED_BACK)
        updated = self.registry.get_layer("layer_qr_shortcut")
        assert updated is not None
        second = self.controller.evaluate_and_apply(
            layer=updated,
            srm_result=_srm(SrmStatus.SEVERE_SRM),
        )
        self.assertEqual(second.action, BreakerAction.ALREADY_ROLLED_BACK)
        self.assertEqual(second.new_version, 2)

    def test_manual_rollback_and_restore_cycle(self) -> None:
        rolled = self.controller.manual_rollback("layer_qr_shortcut", 1, "operator check")
        self.assertEqual(rolled.action, BreakerAction.ROLLED_BACK)
        self.assertEqual(rolled.new_version, 2)
        restored = self.controller.restore_layer("layer_qr_shortcut", 2, new_hash_salt="salt_v3")
        self.assertEqual(restored.action, BreakerAction.RESTORED_ACTIVE)
        self.assertEqual(restored.new_version, 3)
        latest = self.registry.get_layer("layer_qr_shortcut")
        assert latest is not None
        self.assertEqual(latest.status, LayerStatus.ACTIVE)
        self.assertIsNone(latest.forced_variant_id)
        self.assertEqual(latest.hash_salt, "salt_v3")


if __name__ == "__main__":
    unittest.main()
