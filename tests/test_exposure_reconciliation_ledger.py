"""Unit tests for M8 exposure_reconciliation_ledger (TRAP-61, TRAP-62, TRAP-63)."""

from __future__ import annotations

import unittest

from parcel_locker_ab.exposure_reconciliation_ledger import (
    CONCLUSION_EXPOSURE_TOTAL_MISMATCH,
    CONCLUSION_EXPOSURE_TOTALS_RECONCILED,
    CONCLUSION_SRM_HEALTHY,
    CONCLUSION_SRM_MISMATCH,
    CONCLUSION_SRM_WITHHELD_PENDING_YIELD,
    ExposureReconciliationLedgerService,
    ReconciliationVerdict,
    YieldCredentialStatus,
    build_idempotency_key,
)
from parcel_locker_ab.locker_layer_registry import (
    ExperimentLayer,
    LayerStatus,
    TrafficBucket,
)
from parcel_locker_ab.srm_chi_detector import SrmChiDetectorService, SrmStatus, SrmThresholds
from parcel_locker_ab.storage import SqliteWalStore

import tempfile
from pathlib import Path


def _two_bucket_layer(version: int = 1, salt: str = "salt_m8_v1") -> ExperimentLayer:
    return ExperimentLayer(
        layer_id="layer_face_wakeup",
        domain_id="dom_pickup_entry",
        layer_name="刷脸唤醒",
        hash_salt=salt,
        effective_start_utc="2026-12-01T00:00:00Z",
        effective_end_utc="2026-12-31T00:00:00Z",
        status=LayerStatus.ACTIVE,
        version=version,
        control_variant_id="ctrl_face",
        buckets=(
            TrafficBucket("ctrl_face", 0, 5000, 0.5),
            TrafficBucket("treat_face", 5000, 10000, 0.5),
        ),
    )


class TestExposureReconciliationLedger(unittest.TestCase):
    """Verify late yield gating, version-pinned receipts, and retry idempotency."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.store = SqliteWalStore(Path(self._tmp.name) / "m8.sqlite3")
        self.ledger = ExposureReconciliationLedgerService(
            store=self.store,
            srm_detector=SrmChiDetectorService(SrmThresholds()),
        )
        self.layer = _two_bucket_layer()

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _book_pool(self, control_n: int, treat_n: int) -> None:
        for idx in range(control_n):
            self.ledger.record_exposure_receipt(
                request_id=f"req_ctrl_{idx}",
                unit_key=f"u_ctrl_{idx}@S1",
                layer=self.layer,
                assigned_variant_id="ctrl_face",
                effective_variant_id="ctrl_face",
                is_control=True,
                exposure_reason="HASH_BUCKET_MATCH",
                utc_time_bucket="2026-12-03Z",
            )
        for idx in range(treat_n):
            self.ledger.record_exposure_receipt(
                request_id=f"req_treat_{idx}",
                unit_key=f"u_treat_{idx}@S1",
                layer=self.layer,
                assigned_variant_id="treat_face",
                effective_variant_id="treat_face",
                is_control=False,
                exposure_reason="HASH_BUCKET_MATCH",
                utc_time_bucket="2026-12-03Z",
            )

    def _book_yield(self, request_id: str, unit_key: str) -> None:
        self.ledger.record_exposure_receipt(
            request_id=request_id,
            unit_key=unit_key,
            layer=self.layer,
            assigned_variant_id="treat_face",
            effective_variant_id="ctrl_face",
            is_control=True,
            exposure_reason="MUTEX_YIELD_CONTROL",
            utc_time_bucket="2026-12-03Z",
        )
        self.ledger.register_yield_credential(
            unit_key=unit_key,
            domain_id="dom_pickup_entry",
            request_id=request_id,
            retained_layer_id="layer_qr_shortcut",
            yielded_layer=self.layer,
            yielded_to_variant="ctrl_face",
        )

    # --------------------------------------------------------------- TRAP-63
    def test_trap63_retried_request_with_lost_receipt_is_not_double_counted(self) -> None:
        """A retry carrying the same request_id under unchanged rules records one exposure."""
        first, inserted_first = self.ledger.record_exposure_receipt(
            request_id="req_retry_1",
            unit_key="u_retry@S1",
            layer=self.layer,
            assigned_variant_id="treat_face",
            effective_variant_id="treat_face",
            is_control=False,
            exposure_reason="HASH_BUCKET_MATCH",
            utc_time_bucket="2026-12-03Z",
        )
        self.assertTrue(inserted_first)

        second, inserted_second = self.ledger.record_exposure_receipt(
            request_id="req_retry_1",
            unit_key="u_retry@S1",
            layer=self.layer,
            assigned_variant_id="treat_face",
            effective_variant_id="treat_face",
            is_control=False,
            exposure_reason="HASH_BUCKET_MATCH",
            utc_time_bucket="2026-12-03Z",
        )
        self.assertFalse(inserted_second)
        self.assertEqual(second.idempotency_key, first.idempotency_key)

        receipts = self.ledger.list_receipts(self.layer.layer_id, self.layer.version)
        self.assertEqual(len(receipts), 1)
        recon = self.ledger.reconcile_layer(self.layer, expected_total_exposures=1)
        self.assertEqual(recon.total_unique_exposures, 1)
        self.assertTrue(recon.totals_balanced)

    def test_idempotency_key_is_stable_and_version_bound(self) -> None:
        key_v1 = build_idempotency_key("req_x", self.layer.layer_id, 1, self.layer.config_digest())
        key_v1_again = build_idempotency_key("req_x", self.layer.layer_id, 1, self.layer.config_digest())
        self.assertEqual(key_v1, key_v1_again)
        layer_v2 = _two_bucket_layer(version=2, salt="salt_m8_v2_rotated")
        key_v2 = build_idempotency_key("req_x", layer_v2.layer_id, 2, layer_v2.config_digest())
        self.assertNotEqual(key_v1, key_v2)

    # --------------------------------------------------------------- TRAP-62
    def test_trap62_concurrent_config_swap_never_mixes_rule_generations(self) -> None:
        """One request retried across a swap produces separate, generation-pinned rows."""
        layer_v2 = _two_bucket_layer(version=2, salt="salt_m8_v2_rotated")
        self.ledger.record_exposure_receipt(
            request_id="req_swap_1",
            unit_key="u_swap@S1",
            layer=self.layer,
            assigned_variant_id="treat_face",
            effective_variant_id="treat_face",
            is_control=False,
            exposure_reason="HASH_BUCKET_MATCH",
            utc_time_bucket="2026-12-03Z",
        )
        self.ledger.record_exposure_receipt(
            request_id="req_swap_1",
            unit_key="u_swap@S1",
            layer=layer_v2,
            assigned_variant_id="ctrl_face",
            effective_variant_id="ctrl_face",
            is_control=True,
            exposure_reason="HASH_BUCKET_MATCH",
            utc_time_bucket="2026-12-03Z",
        )
        v1_rows = self.ledger.list_receipts(self.layer.layer_id, 1)
        v2_rows = self.ledger.list_receipts(layer_v2.layer_id, 2)
        self.assertEqual(len(v1_rows), 1)
        self.assertEqual(len(v2_rows), 1)
        self.assertEqual(v1_rows[0].config_digest, self.layer.config_digest())
        self.assertEqual(v2_rows[0].config_digest, layer_v2.config_digest())
        self.assertNotEqual(v1_rows[0].idempotency_key, v2_rows[0].idempotency_key)

        # Each generation reconciles independently; no receipt crosses versions.
        recon_v1 = self.ledger.reconcile_layer(self.layer, expected_total_exposures=1)
        recon_v2 = self.ledger.reconcile_layer(layer_v2, expected_total_exposures=1)
        self.assertEqual(recon_v1.total_unique_exposures, 1)
        self.assertEqual(recon_v2.total_unique_exposures, 1)
        self.assertEqual(recon_v1.config_digest, self.layer.config_digest())
        self.assertEqual(recon_v2.config_digest, layer_v2.config_digest())

    # --------------------------------------------------------------- TRAP-61
    def test_trap61_pending_yield_withholds_srm_but_balances_cabinet_totals(self) -> None:
        """Naive baseline math flags severe SRM while yield evidence is pending, so it is withheld."""
        # Randomized pool 120/120, plus 120 mutex yields forced onto control.
        self._book_pool(control_n=120, treat_n=120)
        for idx in range(120):
            self._book_yield(request_id=f"req_yield_{idx}", unit_key=f"u_yield_{idx}@S1")

        # Cabinet total still reconciles: every request produced exactly one receipt.
        recon = self.ledger.reconcile_layer(self.layer, expected_total_exposures=360)
        self.assertTrue(recon.totals_balanced)
        self.assertEqual(recon.total_unique_exposures, 360)
        self.assertEqual(recon.pending_yield_count, 120)
        self.assertEqual(recon.verdict, ReconciliationVerdict.PENDING_YIELD_DEFER)

        # Ordinary baseline math over all 360 effective exposures would false-alarm.
        self.assertEqual(recon.provisional_naive_srm.status, SrmStatus.SEVERE_SRM)
        # But the system withholds that conclusion; no adjusted SRM is published yet.
        self.assertIsNone(recon.adjusted_srm)
        self.assertIn(
            CONCLUSION_SRM_WITHHELD_PENDING_YIELD,
            recon.publishable_conclusions,
        )
        self.assertIn(
            CONCLUSION_EXPOSURE_TOTALS_RECONCILED,
            recon.publishable_conclusions,
        )
        self.assertTrue(recon.blocking_reasons)

    def test_trap61_late_credential_confirmation_releases_adjusted_srm(self) -> None:
        """Once the late credential arrives, the randomized-pool audit becomes publishable."""
        self._book_pool(control_n=120, treat_n=120)
        for idx in range(120):
            self._book_yield(request_id=f"req_yield_{idx}", unit_key=f"u_yield_{idx}@S1")

        pending = self.ledger.list_yield_credentials(
            self.layer.layer_id, self.layer.version, YieldCredentialStatus.PENDING
        )
        self.assertEqual(len(pending), 120)
        for credential in pending:
            self.ledger.confirm_yield_credential(
                credential.credential_id,
                evidence={"downstream_suppression_log": "confirmed"},
            )

        recon = self.ledger.reconcile_layer(self.layer, expected_total_exposures=360)
        self.assertEqual(recon.verdict, ReconciliationVerdict.HEALTHY_PUBLISHABLE)
        self.assertEqual(recon.confirmed_yield_count, 120)
        self.assertEqual(recon.pending_yield_count, 0)
        self.assertEqual(recon.randomized_pool_size, 240)
        self.assertIsNotNone(recon.adjusted_srm)
        self.assertEqual(recon.adjusted_srm.status, SrmStatus.HEALTHY)
        self.assertEqual(recon.adjusted_srm.total_exposures, 240)
        self.assertIn(CONCLUSION_SRM_HEALTHY, recon.publishable_conclusions)

    def test_trap61_real_mismatch_after_confirmation_still_publishes_severe(self) -> None:
        """Withholding only protects pending evidence; a genuine pool mismatch still trips."""
        # Pool is genuinely skewed 180/60 plus 40 confirmed yields -> real SRM.
        self._book_pool(control_n=180, treat_n=60)
        for idx in range(40):
            self._book_yield(request_id=f"req_yield_{idx}", unit_key=f"u_yield_{idx}@S1")
        for credential in self.ledger.list_yield_credentials(
            self.layer.layer_id, self.layer.version, YieldCredentialStatus.PENDING
        ):
            self.ledger.confirm_yield_credential(credential.credential_id)

        recon = self.ledger.reconcile_layer(self.layer, expected_total_exposures=280)
        self.assertEqual(recon.verdict, ReconciliationVerdict.SRM_MISMATCH_PUBLISHABLE)
        self.assertEqual(recon.adjusted_srm.status, SrmStatus.SEVERE_SRM)
        self.assertIn(CONCLUSION_SRM_MISMATCH, recon.publishable_conclusions)

    def test_cabinet_total_mismatch_defers_srm_and_publishes_total_anomaly(self) -> None:
        """Lost receipts break the cabinet total; SRM is withheld until totals reconcile."""
        self._book_pool(control_n=20, treat_n=20)
        recon = self.ledger.reconcile_layer(self.layer, expected_total_exposures=45)
        self.assertFalse(recon.totals_balanced)
        self.assertEqual(recon.verdict, ReconciliationVerdict.TOTAL_MISMATCH_DEFER)
        self.assertIn(
            CONCLUSION_EXPOSURE_TOTAL_MISMATCH,
            recon.publishable_conclusions,
        )
        self.assertIsNone(recon.adjusted_srm)
        self.assertIsNotNone(recon.deferred_srm_result)

    def test_empty_ledger_defers_every_statistical_claim(self) -> None:
        recon = self.ledger.reconcile_layer(self.layer, expected_total_exposures=10)
        self.assertEqual(recon.verdict, ReconciliationVerdict.EMPTY_LEDGER_DEFER)
        self.assertEqual(recon.total_unique_exposures, 0)

    def test_credential_re_registration_is_idempotent(self) -> None:
        self._book_yield(request_id="req_dup_cred", unit_key="u_dup@S1")
        _, inserted_again = self.ledger.register_yield_credential(
            unit_key="u_dup@S1",
            domain_id="dom_pickup_entry",
            request_id="req_dup_cred",
            retained_layer_id="layer_qr_shortcut",
            yielded_layer=self.layer,
            yielded_to_variant="ctrl_face",
        )
        self.assertFalse(inserted_again)
        creds = self.ledger.list_yield_credentials(self.layer.layer_id, self.layer.version)
        self.assertEqual(len(creds), 1)

    def test_audit_report_is_persisted_in_wal_ledger(self) -> None:
        self._book_pool(control_n=15, treat_n=15)
        report = self.ledger.run_reconciliation_audit(
            batch_id="batch_m8_unit",
            layers=(self.layer,),
            expected_total_by_layer={self.layer.layer_id: 30},
        )
        self.assertEqual(len(report.layers), 1)
        stored = self.ledger.list_audits(batch_id="batch_m8_unit")
        self.assertEqual(len(stored), 1)
        self.assertEqual(stored[0]["audit_id"], report.audit_id)


if __name__ == "__main__":
    unittest.main()
