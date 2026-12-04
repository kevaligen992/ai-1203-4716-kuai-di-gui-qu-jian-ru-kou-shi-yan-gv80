"""Unit tests for M5 pickup_guardrail_eval (TRAP-42, TRAP-43, TRAP-44)."""

from __future__ import annotations

import unittest

from parcel_locker_ab.locker_layer_registry import (
    ExperimentLayer,
    LayerStatus,
    TrafficBucket,
)
from parcel_locker_ab.pickup_guardrail_eval import (
    GuardrailStatus,
    GuardrailThresholds,
    PickupGuardrailEvalService,
    PickupMetricEvent,
    compute_pr_auc_safe,
)


def _layer() -> ExperimentLayer:
    return ExperimentLayer(
        layer_id="layer_qr_shortcut",
        domain_id="dom_pickup_entry",
        layer_name="扫码开柜入口",
        hash_salt="salt_g",
        effective_start_utc="2026-12-01T00:00:00Z",
        effective_end_utc="2026-12-31T00:00:00Z",
        status=LayerStatus.ACTIVE,
        version=1,
        control_variant_id="ctrl",
        buckets=(
            TrafficBucket("ctrl", 0, 5000, 0.5),
            TrafficBucket("treat", 5000, 10000, 0.5),
        ),
    )


def _history_events() -> list[PickupMetricEvent]:
    events: list[PickupMetricEvent] = []
    for idx in range(40):
        is_pos = idx % 4 == 0
        # Overconfident raw logits so temperature T > 1 clearly decreases ECE
        raw_logit = 5.5 if is_pos else (-5.5 if idx % 2 == 0 else 4.2)
        events.append(
            PickupMetricEvent(
                event_id=f"h_{idx}",
                layer_id="layer_qr_shortcut",
                variant_id="ctrl",
                event_timestamp=f"2026-12-02T{10 + (idx % 10):02d}:{idx:02d}:00Z",
                dwell_hours=6.0 + (idx % 5) * 0.8,
                parcel_weight_kg=1.4 + (idx % 3) * 0.3,
                retry_attempts=1 if is_pos else 0,
                risk_logit=raw_logit,
                is_timeout=is_pos,
                is_complaint=(idx % 8 == 0),
            )
        )
    return events


class TestPickupGuardrailEval(unittest.TestCase):
    """Verify anti-leakage fitting, zero-positive metrics, temperature scaling, and OOD rejection."""

    def setUp(self) -> None:
        self.evaluator = PickupGuardrailEvalService(GuardrailThresholds())

    def test_trap42_no_future_leakage_in_baseline_stats(self) -> None:
        """TRAP-42: Mutating or appending post-cutoff future events must not alter baseline stats."""
        cutoff = "2026-12-03T00:00:00Z"
        base_hist = _history_events()
        clean_stats = self.evaluator.fit_historical_baseline(base_hist, cutoff)

        polluted_hist = list(base_hist) + [
            PickupMetricEvent(
                event_id="future_extreme_1",
                layer_id="layer_qr_shortcut",
                variant_id="ctrl",
                event_timestamp="2026-12-03T00:00:00Z",
                dwell_hours=999.0,
                parcel_weight_kg=80.0,
                retry_attempts=50,
                risk_logit=12.0,
                is_timeout=True,
                is_complaint=True,
            ),
            PickupMetricEvent(
                event_id="future_extreme_2",
                layer_id="layer_qr_shortcut",
                variant_id="ctrl",
                event_timestamp="2026-12-04T09:00:00+08:00",
                dwell_hours=500.0,
                parcel_weight_kg=60.0,
                retry_attempts=30,
                risk_logit=-12.0,
                is_timeout=False,
                is_complaint=False,
            ),
        ]
        leaked_check = self.evaluator.fit_historical_baseline(polluted_hist, cutoff)

        self.assertEqual(clean_stats.sample_count, 40)
        self.assertEqual(leaked_check.sample_count, 40)
        self.assertEqual(leaked_check.excluded_future_count, 2)
        self.assertAlmostEqual(clean_stats.dwell_mean, leaked_check.dwell_mean, places=9)
        self.assertAlmostEqual(clean_stats.dwell_std, leaked_check.dwell_std, places=9)
        self.assertAlmostEqual(clean_stats.weight_mean, leaked_check.weight_mean, places=9)
        self.assertAlmostEqual(clean_stats.fitted_temperature, leaked_check.fitted_temperature, places=9)

    def test_trap43_imbalanced_zero_positive_metrics_safe(self) -> None:
        """TRAP-43: All-negative zero-timeout/complaint buckets return safe status without 0/0."""
        pr_auc, code = compute_pr_auc_safe([0.1, 0.2, 0.3], [0, 0, 0])
        self.assertIsNone(pr_auc)
        self.assertEqual(code, "ZERO_POSITIVE_SAMPLES")

        eval_events = [
            PickupMetricEvent(
                event_id=f"neg_{idx}",
                layer_id="layer_qr_shortcut",
                variant_id="ctrl" if idx < 10 else "treat",
                event_timestamp=f"2026-12-03T02:{idx:02d}:00Z",
                dwell_hours=6.5,
                parcel_weight_kg=1.5,
                retry_attempts=0,
                risk_logit=-2.5,
                is_timeout=False,
                is_complaint=False,
            )
            for idx in range(20)
        ]
        report = self.evaluator.evaluate_layer_guardrail(
            layer=_layer(),
            eval_events=eval_events,
            history_events=_history_events(),
            cutoff_timestamp="2026-12-03T00:00:00Z",
        )
        self.assertEqual(report.status, GuardrailStatus.ZERO_POSITIVE_SAFE)
        self.assertFalse(report.trigger_breaker)
        self.assertEqual(report.zero_positive_buckets, 2)
        self.assertTrue(all(metric.pr_auc is None for metric in report.variant_metrics))

    def test_trap44_temperature_calibration_and_ood_rejection(self) -> None:
        """TRAP-44: Temperature scaling reduces ECE and synthetic OOD traffic triggers explicit rejection."""
        hist = _history_events()
        baseline = self.evaluator.fit_historical_baseline(hist, "2026-12-03T00:00:00Z")
        self.assertGreater(baseline.fitted_temperature, 1.1)
        self.assertLess(baseline.calibrated_ece, baseline.raw_ece)

        eval_events = []
        for idx in range(16):
            eval_events.append(
                PickupMetricEvent(
                    event_id=f"id_{idx}",
                    layer_id="layer_qr_shortcut",
                    variant_id="ctrl" if idx < 8 else "treat",
                    event_timestamp=f"2026-12-03T03:{idx:02d}:00Z",
                    dwell_hours=6.8,
                    parcel_weight_kg=1.5,
                    retry_attempts=0,
                    risk_logit=-2.0,
                    is_timeout=False,
                    is_complaint=False,
                )
            )
        # Inject 4 synthetic OOD events with extreme dwell/weight/retries & overconfident logits
        for idx in range(4):
            eval_events.append(
                PickupMetricEvent(
                    event_id=f"ood_{idx}",
                    layer_id="layer_qr_shortcut",
                    variant_id="treat",
                    event_timestamp=f"2026-12-03T04:{idx:02d}:00Z",
                    dwell_hours=120.0,
                    parcel_weight_kg=25.0,
                    retry_attempts=10,
                    risk_logit=9.5,
                    is_timeout=False,
                    is_complaint=False,
                )
            )

        report = self.evaluator.evaluate_layer_guardrail(
            layer=_layer(),
            eval_events=eval_events,
            history_events=hist,
            cutoff_timestamp="2026-12-03T00:00:00Z",
        )
        self.assertEqual(report.calibration.ood_rejected_count, 4)
        self.assertGreater(report.calibration.ood_share, 0.15)
        self.assertEqual(report.status, GuardrailStatus.OOD_REJECTED)
        self.assertTrue(report.trigger_breaker)
        self.assertEqual(len(report.ood_rejections), 4)

    def test_timeout_and_complaint_surge_breaches_guardrail(self) -> None:
        eval_events = []
        for idx in range(20):
            is_ctrl = idx < 10
            eval_events.append(
                PickupMetricEvent(
                    event_id=f"ev_{idx}",
                    layer_id="layer_qr_shortcut",
                    variant_id="ctrl" if is_ctrl else "treat",
                    event_timestamp=f"2026-12-03T05:{idx:02d}:00Z",
                    dwell_hours=7.0,
                    parcel_weight_kg=1.5,
                    retry_attempts=1,
                    risk_logit=-1.0 if is_ctrl else 1.5,
                    is_timeout=False if is_ctrl else (idx % 2 == 0),
                    is_complaint=False if is_ctrl else (idx % 5 == 0),
                )
            )
        report = self.evaluator.evaluate_layer_guardrail(
            layer=_layer(),
            eval_events=eval_events,
            history_events=_history_events(),
            cutoff_timestamp="2026-12-03T00:00:00Z",
        )
        self.assertEqual(report.status, GuardrailStatus.BREACHED)
        self.assertTrue(report.trigger_breaker)
        self.assertGreaterEqual(len(report.breach_reasons), 2)

    def test_healthy_treatment_passes_guardrail(self) -> None:
        eval_events = [
            PickupMetricEvent(
                event_id=f"ok_{idx}",
                layer_id="layer_qr_shortcut",
                variant_id="ctrl" if idx < 10 else "treat",
                event_timestamp=f"2026-12-03T06:{idx:02d}:00Z",
                dwell_hours=6.5,
                parcel_weight_kg=1.5,
                retry_attempts=0,
                risk_logit=1.5 if idx in (0, 10) else -2.2,
                is_timeout=(idx in (0, 10)),
                is_complaint=False,
            )
            for idx in range(20)
        ]
        report = self.evaluator.evaluate_layer_guardrail(
            layer=_layer(),
            eval_events=eval_events,
            history_events=_history_events(),
            cutoff_timestamp="2026-12-03T00:00:00Z",
        )
        self.assertEqual(report.status, GuardrailStatus.PASS)
        self.assertFalse(report.trigger_breaker)

    def test_empty_eval_window_returns_empty_window_status(self) -> None:
        report = self.evaluator.evaluate_layer_guardrail(
            layer=_layer(),
            eval_events=[],
            history_events=_history_events(),
            cutoff_timestamp="2026-12-03T00:00:00Z",
        )
        self.assertEqual(report.status, GuardrailStatus.EMPTY_WINDOW)
        self.assertFalse(report.trigger_breaker)

    def test_pr_auc_perfect_separation_equals_one(self) -> None:
        auc, code = compute_pr_auc_safe([0.95, 0.85, 0.2, 0.1], [1, 1, 0, 0])
        self.assertEqual(code, "OK")
        self.assertAlmostEqual(auc or 0.0, 1.0, places=6)


if __name__ == "__main__":
    unittest.main()
