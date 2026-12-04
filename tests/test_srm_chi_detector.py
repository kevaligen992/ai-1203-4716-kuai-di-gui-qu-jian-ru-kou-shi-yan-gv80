"""Unit tests for M4 srm_chi_detector (TRAP-31, TRAP-43)."""

from __future__ import annotations

from decimal import Decimal, getcontext
import math
import unittest

from parcel_locker_ab.locker_layer_registry import (
    ExperimentLayer,
    LayerStatus,
    TrafficBucket,
)
from parcel_locker_ab.srm_chi_detector import (
    SrmChiDetectorService,
    SrmStatus,
    SrmThresholds,
    chi_square_survival_p_value,
    stable_logsumexp,
    stable_softmax,
)


def _two_bucket_layer(prior_logits: tuple[float, float] = (0.0, 0.0)) -> ExperimentLayer:
    return ExperimentLayer(
        layer_id="layer_qr_shortcut",
        domain_id="dom_pickup_entry",
        layer_name="扫码实验",
        hash_salt="salt_srm",
        effective_start_utc="2026-12-01T00:00:00Z",
        effective_end_utc="2026-12-31T00:00:00Z",
        status=LayerStatus.ACTIVE,
        version=1,
        control_variant_id="ctrl",
        buckets=(
            TrafficBucket("ctrl", 0, 5000, 0.5, prior_logits[0]),
            TrafficBucket("treat", 5000, 10000, 0.5, prior_logits[1]),
        ),
    )


class TestSrmChiDetector(unittest.TestCase):
    """Verify chi-square SRM detection, extreme logit stability, and zero-exposure safety."""

    def setUp(self) -> None:
        self.detector = SrmChiDetectorService(SrmThresholds())

    def test_trap31_extreme_logits_logsumexp_and_softmax_stability(self) -> None:
        """TRAP-31: LogSumExp/Softmax handles ±500 extreme logits without NaN/Inf (<1e-6 error)."""
        extreme_pos = [500.0, 502.5, 498.0]
        extreme_neg = [-500.0, -501.2, -499.5]
        mixed = [-500.0, 0.0, 500.0]

        getcontext().prec = 60
        for vec in (extreme_pos, extreme_neg, mixed):
            lse = stable_logsumexp(vec)
            probs = stable_softmax(vec)
            self.assertTrue(math.isfinite(lse))
            self.assertTrue(all(math.isfinite(p) for p in probs))
            self.assertAlmostEqual(sum(probs), 1.0, places=9)

            peak = Decimal(str(max(vec)))
            shifted_exps = [(Decimal(str(val)) - peak).exp() for val in vec]
            denom = sum(shifted_exps)
            ref_lse = float(peak + denom.ln())
            ref_probs = [float(val / denom) for val in shifted_exps]
            self.assertLess(abs(lse - ref_lse), 1e-6)
            for got, ref in zip(probs, ref_probs):
                self.assertLess(abs(got - ref), 1e-6)

        layer = _two_bucket_layer(prior_logits=(500.0, 499.0))
        audit = self.detector.audit_counts(layer, {"ctrl": 50, "treat": 50})
        self.assertTrue(math.isfinite(audit.prior_logsumexp))
        self.assertEqual(audit.status, SrmStatus.HEALTHY)

    def test_trap43_zero_exposure_and_empty_bucket_safe_semantics(self) -> None:
        """TRAP-43: Zero total exposure and single zero bucket return safe codes without 0/0."""
        layer = _two_bucket_layer()
        empty_res = self.detector.audit_counts(layer, {})
        self.assertEqual(empty_res.status, SrmStatus.EMPTY_EXPOSURE)
        self.assertEqual(empty_res.empty_bucket_count, 2)
        self.assertFalse(empty_res.trigger_breaker)
        self.assertEqual(empty_res.chi_square_stat, 0.0)

        zero_bucket_res = self.detector.audit_counts(layer, {"ctrl": 60, "treat": 0})
        self.assertEqual(zero_bucket_res.status, SrmStatus.ZERO_BUCKET_ANOMALY)
        self.assertEqual(zero_bucket_res.empty_bucket_count, 1)
        self.assertTrue(zero_bucket_res.trigger_breaker)

    def test_healthy_balanced_counts_pass(self) -> None:
        layer = _two_bucket_layer()
        res = self.detector.audit_counts(layer, {"ctrl": 495, "treat": 505})
        self.assertEqual(res.status, SrmStatus.HEALTHY)
        self.assertFalse(res.trigger_breaker)
        self.assertGreater(res.p_value, 0.5)

    def test_severe_skew_triggers_srm_breaker(self) -> None:
        layer = _two_bucket_layer()
        res = self.detector.audit_counts(layer, {"ctrl": 150, "treat": 850})
        self.assertEqual(res.status, SrmStatus.SEVERE_SRM)
        self.assertTrue(res.trigger_breaker)
        self.assertLess(res.p_value, 1e-6)
        self.assertGreater(res.g_test_stat, 100.0)

    def test_insufficient_sample_defers_decision(self) -> None:
        layer = _two_bucket_layer()
        res = self.detector.audit_counts(layer, {"ctrl": 2, "treat": 10})
        self.assertEqual(res.status, SrmStatus.INSUFFICIENT_SAMPLE)
        self.assertFalse(res.trigger_breaker)

    def test_chi_square_survival_known_critical_values(self) -> None:
        p_df1_384 = chi_square_survival_p_value(3.8415, 1)
        self.assertAlmostEqual(p_df1_384, 0.05, delta=0.002)
        p_df2_599 = chi_square_survival_p_value(5.9915, 2)
        self.assertAlmostEqual(p_df2_599, 0.05, delta=0.002)

    def test_non_finite_logit_rejected(self) -> None:
        with self.assertRaises(ValueError):
            stable_logsumexp([1.0, float("nan")])


if __name__ == "__main__":
    unittest.main()
