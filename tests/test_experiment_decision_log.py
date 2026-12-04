"""Unit tests for M7 experiment_decision_log."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from parcel_locker_ab.breaker_rollback_ctl import (
    BreakerAction,
    BreakerRollbackResult,
    BreakerTriggerCode,
)
from parcel_locker_ab.experiment_decision_log import (
    DecisionVerdict,
    ExperimentDecisionLogService,
)
from parcel_locker_ab.locker_layer_registry import (
    ExperimentLayer,
    LayerStatus,
    TrafficBucket,
)
from parcel_locker_ab.mutex_domain_guard import MutexAuditReport, MutexCacheState
from parcel_locker_ab.pickup_guardrail_eval import (
    CalibrationSummary,
    GuardrailEvalReport,
    GuardrailStatus,
    HistoricalBaselineStats,
)
from parcel_locker_ab.srm_chi_detector import SrmAuditResult, SrmStatus
from parcel_locker_ab.storage import SqliteWalStore


def _layer(version: int = 2, status: LayerStatus = LayerStatus.ROLLED_BACK) -> ExperimentLayer:
    return ExperimentLayer(
        layer_id="layer_qr_shortcut",
        domain_id="dom_pickup_entry",
        layer_name="扫码入口",
        hash_salt="salt_log",
        effective_start_utc="2026-12-01T00:00:00Z",
        effective_end_utc="2026-12-31T00:00:00Z",
        status=status,
        version=version,
        control_variant_id="ctrl",
        buckets=(
            TrafficBucket("ctrl", 0, 5000, 0.5),
            TrafficBucket("treat", 5000, 10000, 0.5),
        ),
        forced_variant_id="ctrl" if status == LayerStatus.ROLLED_BACK else None,
    )


def _fixtures(
    srm_status: SrmStatus = SrmStatus.HEALTHY,
    guard_status: GuardrailStatus = GuardrailStatus.PASS,
    breaker_action: BreakerAction = BreakerAction.KEEP_ACTIVE,
) -> tuple[SrmAuditResult, GuardrailEvalReport, MutexAuditReport, BreakerRollbackResult]:
    srm = SrmAuditResult(
        "layer_qr_shortcut",
        1,
        srm_status,
        100,
        1,
        0.2,
        0.2,
        0.65,
        0.01,
        0,
        0.693,
        False,
        "ok",
    )
    baseline = HistoricalBaselineStats("2026-12-03T00:00:00Z", 20, 0, 6.0, 1.0, 1.5, 0.4, 0.5, 0.4, 0.05, 0.01, 1.1, 0.12, 0.04)
    cal = CalibrationSummary(1.1, 0.12, 0.04, 1, 0.05, 0.88)
    guard = GuardrailEvalReport(
        "layer_qr_shortcut",
        "ctrl",
        "2026-12-03T00:00:00Z",
        guard_status,
        False,
        (),
        0,
        baseline,
        cal,
    )
    mutex = MutexAuditReport(
        ("dom_pickup_entry",),
        10,
        0,
        False,
        (),
        (),
        MutexCacheState("cache_key_1", "v1", "d1", "u1", False, 0),
    )
    breaker = BreakerRollbackResult(
        "layer_qr_shortcut",
        breaker_action,
        1,
        2 if breaker_action == BreakerAction.ROLLED_BACK else 1,
        "ACTIVE",
        "ROLLED_BACK" if breaker_action == BreakerAction.ROLLED_BACK else "ACTIVE",
        "ctrl" if breaker_action == BreakerAction.ROLLED_BACK else None,
        (BreakerTriggerCode.SRM_SEVERE,) if breaker_action == BreakerAction.ROLLED_BACK else (),
        ("srm",) if breaker_action == BreakerAction.ROLLED_BACK else (),
        "2026-12-03T01:00:00Z",
    )
    return srm, guard, mutex, breaker


class TestExperimentDecisionLog(unittest.TestCase):
    """Verify SQLite WAL ledger persistence, verdict derivation, and atomic JSON exports."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)
        self.store = SqliteWalStore(self.tmp_dir / "ledger.sqlite3")
        self.ledger = ExperimentDecisionLogService(self.store)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_record_and_fetch_decision_bound_to_layer_version(self) -> None:
        layer = _layer(version=2, status=LayerStatus.ROLLED_BACK)
        srm, guard, mutex, breaker = _fixtures(
            srm_status=SrmStatus.SEVERE_SRM,
            breaker_action=BreakerAction.ROLLED_BACK,
        )
        saved = self.ledger.record_decision("batch_01", layer, srm, guard, mutex, breaker)
        fetched = self.ledger.get_decision(saved.decision_id)
        self.assertIsNotNone(fetched)
        assert fetched is not None
        self.assertEqual(fetched.verdict, DecisionVerdict.HOLD_AND_ROLLBACK)
        self.assertEqual(fetched.layer_version_after, 2)
        self.assertEqual(fetched.config_digest, layer.config_digest())

    def test_derive_verdict_continue_experiment(self) -> None:
        srm, guard, _, breaker = _fixtures()
        verdict = self.ledger.derive_verdict(srm, guard, breaker)
        self.assertEqual(verdict, DecisionVerdict.CONTINUE_EXPERIMENT)

    def test_derive_verdict_defer_on_insufficient_data(self) -> None:
        srm, guard, _, breaker = _fixtures(srm_status=SrmStatus.INSUFFICIENT_SAMPLE)
        verdict = self.ledger.derive_verdict(srm, guard, breaker)
        self.assertEqual(verdict, DecisionVerdict.DEFER_INSUFFICIENT_DATA)

    def test_derive_verdict_conflict_retry_on_stale_version(self) -> None:
        srm, guard, _, breaker = _fixtures(breaker_action=BreakerAction.REJECTED_STALE_VERSION)
        verdict = self.ledger.derive_verdict(srm, guard, breaker)
        self.assertEqual(verdict, DecisionVerdict.CONFLICT_RETRY_REQUIRED)

    def test_list_decisions_filters_by_layer_and_batch(self) -> None:
        layer = _layer(version=1, status=LayerStatus.ACTIVE)
        srm, guard, mutex, breaker = _fixtures()
        self.ledger.record_decision("batch_a", layer, srm, guard, mutex, breaker, decision_id="dec_1")
        self.ledger.record_decision("batch_b", layer, srm, guard, mutex, breaker, decision_id="dec_2")
        only_a = self.ledger.list_decisions(batch_id="batch_a")
        self.assertEqual([item.decision_id for item in only_a], ["dec_1"])
        all_layer = self.ledger.list_decisions(layer_id="layer_qr_shortcut")
        self.assertEqual(len(all_layer), 2)

    def test_summarize_verdicts_counts_accurately(self) -> None:
        layer = _layer(version=1, status=LayerStatus.ACTIVE)
        srm1, guard1, mutex1, breaker1 = _fixtures()
        self.ledger.record_decision("b1", layer, srm1, guard1, mutex1, breaker1)
        srm2, guard2, mutex2, breaker2 = _fixtures(breaker_action=BreakerAction.ROLLED_BACK)
        self.ledger.record_decision("b2", _layer(version=2), srm2, guard2, mutex2, breaker2)
        summary = self.ledger.summarize_verdicts()
        self.assertEqual(summary["CONTINUE_EXPERIMENT"], 1)
        self.assertEqual(summary["HOLD_AND_ROLLBACK"], 1)

    def test_atomic_json_export_integrity_and_checksum(self) -> None:
        layer = _layer(version=1, status=LayerStatus.ACTIVE)
        srm, guard, mutex, breaker = _fixtures()
        self.ledger.record_decision("batch_exp", layer, srm, guard, mutex, breaker, decision_id="dec_exp_1")
        export_file = self.tmp_dir / "exports" / "decision_snapshot.json"
        envelope = self.ledger.export_decisions_atomic(export_file, batch_id="batch_exp")
        self.assertTrue(export_file.is_file())
        self.assertEqual(envelope.record_count, 1)
        doc = json.loads(export_file.read_text(encoding="utf-8"))
        canonical = json.dumps(doc["records"], sort_keys=True, separators=(",", ":")).encode("utf-8")
        expected_sha = hashlib.sha256(canonical).hexdigest()
        self.assertEqual(doc["sha256_checksum"], expected_sha)
        self.assertEqual(envelope.sha256_checksum, expected_sha)
        leftover_tmps = list(export_file.parent.glob("*.tmp"))
        self.assertEqual(leftover_tmps, [])


if __name__ == "__main__":
    unittest.main()
