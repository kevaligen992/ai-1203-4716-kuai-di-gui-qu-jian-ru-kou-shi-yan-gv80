"""Pickup guardrail evaluation: anti-leakage baseline, temperature scaling, OOD rejection."""

from __future__ import annotations

import math
from typing import Sequence

from parcel_locker_ab.locker_layer_registry.contracts import (
    ExperimentLayer,
    format_utc_timestamp,
    parse_utc_timestamp,
)
from parcel_locker_ab.pickup_guardrail_eval.contracts import (
    CalibrationSummary,
    GuardrailEvalReport,
    GuardrailStatus,
    GuardrailThresholds,
    HistoricalBaselineStats,
    OodRejectionItem,
    PickupMetricEvent,
    VariantGuardrailMetrics,
)


def stable_sigmoid(logit: float) -> float:
    """Overflow-safe logistic sigmoid."""
    if logit >= 0.0:
        exp_neg = math.exp(-min(logit, 700.0))
        return 1.0 / (1.0 + exp_neg)
    exp_pos = math.exp(max(logit, -700.0))
    return exp_pos / (1.0 + exp_pos)


def _binary_energy(logit: float) -> float:
    """Negative log partition function -log(1 + exp(logit)) in a numerically stable form."""
    if logit > 0.0:
        return -(logit + math.log1p(math.exp(-min(logit, 700.0))))
    return -math.log1p(math.exp(max(logit, -700.0)))


def compute_ece(probabilities: Sequence[float], labels: Sequence[int], num_bins: int = 10) -> float:
    """Compute Expected Calibration Error across uniform [0, 1] confidence bins."""
    total = len(probabilities)
    if total == 0 or total != len(labels):
        return 0.0
    bins = max(1, num_bins)
    bin_probs: list[list[float]] = [[] for _ in range(bins)]
    bin_labels: list[list[int]] = [[] for _ in range(bins)]
    for prob, label in zip(probabilities, labels):
        clamped = max(0.0, min(1.0, prob))
        idx = min(bins - 1, int(clamped * bins))
        bin_probs[idx].append(clamped)
        bin_labels[idx].append(1 if label else 0)

    ece = 0.0
    for idx in range(bins):
        count = len(bin_probs[idx])
        if count == 0:
            continue
        avg_conf = math.fsum(bin_probs[idx]) / count
        avg_acc = math.fsum(bin_labels[idx]) / count
        ece += (count / total) * abs(avg_acc - avg_conf)
    return ece


def compute_pr_auc_safe(scores: Sequence[float], labels: Sequence[int]) -> tuple[float | None, str]:
    """Compute PR-AUC with explicit empty/zero-positive safe semantics (TRAP-43)."""
    if not scores or len(scores) != len(labels):
        return None, "EMPTY_SAMPLES"
    positives = sum(1 for item in labels if item > 0)
    if positives == 0:
        return None, "ZERO_POSITIVE_SAMPLES"
    if positives == len(labels):
        return 1.0, "ALL_POSITIVE_SAMPLES"

    paired = sorted(zip(scores, labels), key=lambda row: row[0], reverse=True)
    tp = 0
    fp = 0
    prev_recall = 0.0
    auc = 0.0
    for _, label in paired:
        if label > 0:
            tp += 1
        else:
            fp += 1
        precision = tp / (tp + fp)
        recall = tp / positives
        auc += precision * (recall - prev_recall)
        prev_recall = recall
    return max(0.0, min(1.0, auc)), "OK"


def _mean_and_std(values: Sequence[float], floor_std: float = 1e-3) -> tuple[float, float]:
    if not values:
        return 0.0, 1.0
    mean_val = math.fsum(values) / len(values)
    variance = math.fsum((item - mean_val) ** 2 for item in values) / len(values)
    std_val = max(math.sqrt(variance), floor_std)
    return mean_val, std_val


def _binary_nll(logits: Sequence[float], labels: Sequence[int], temperature: float) -> float:
    if not logits:
        return 0.0
    inv_t = 1.0 / max(temperature, 1e-3)
    loss_sum = 0.0
    for logit, label in zip(logits, labels):
        scaled = logit * inv_t
        if scaled >= 0.0:
            softplus = scaled + math.log1p(math.exp(-min(scaled, 700.0)))
        else:
            softplus = math.log1p(math.exp(max(scaled, -700.0)))
        loss_sum += softplus - (1.0 if label else 0.0) * scaled
    return loss_sum / len(logits)


def _fit_temperature_scaling(
    logits: Sequence[float],
    labels: Sequence[int],
    low: float = 0.25,
    high: float = 8.0,
) -> float:
    """Minimize binary NLL over temperature T via deterministic golden-section search (TRAP-44)."""
    if not logits or len(set(labels)) < 2:
        return 1.0
    phi = (math.sqrt(5.0) - 1.0) / 2.0
    left = low
    right = high
    c_pt = right - phi * (right - left)
    d_pt = left + phi * (right - left)
    fc = _binary_nll(logits, labels, c_pt)
    fd = _binary_nll(logits, labels, d_pt)
    for _ in range(48):
        if fc < fd:
            right = d_pt
            d_pt = c_pt
            fd = fc
            c_pt = right - phi * (right - left)
            fc = _binary_nll(logits, labels, c_pt)
        else:
            left = c_pt
            c_pt = d_pt
            fc = fd
            d_pt = left + phi * (right - left)
            fd = _binary_nll(logits, labels, d_pt)
    best_t = 0.5 * (left + right)
    return best_t


class PickupGuardrailEvalService:
    """Evaluates timeout/complaint guardrails with anti-leakage fitting and OOD detection."""

    def __init__(self, thresholds: GuardrailThresholds | None = None) -> None:
        self.thresholds = thresholds or GuardrailThresholds()

    def fit_historical_baseline(
        self,
        history_events: Sequence[PickupMetricEvent],
        cutoff_timestamp: str,
    ) -> HistoricalBaselineStats:
        """Fit baseline stats strictly on events before cutoff_timestamp (TRAP-42)."""
        cutoff_dt = parse_utc_timestamp(cutoff_timestamp)
        canonical_cutoff = format_utc_timestamp(cutoff_dt)
        strict_history: list[PickupMetricEvent] = []
        excluded_future = 0
        for event in history_events:
            event_dt = parse_utc_timestamp(event.event_timestamp)
            if event_dt < cutoff_dt:
                strict_history.append(event)
            else:
                excluded_future += 1

        if not strict_history:
            return HistoricalBaselineStats(
                cutoff_utc=canonical_cutoff,
                sample_count=0,
                excluded_future_count=excluded_future,
                dwell_mean=8.0,
                dwell_std=4.0,
                weight_mean=1.5,
                weight_std=1.0,
                retry_mean=1.0,
                retry_std=0.8,
                baseline_timeout_rate=0.05,
                baseline_complaint_rate=0.01,
                fitted_temperature=1.0,
                raw_ece=0.0,
                calibrated_ece=0.0,
            )

        dwell_mean, dwell_std = _mean_and_std([item.dwell_hours for item in strict_history], floor_std=0.5)
        weight_mean, weight_std = _mean_and_std([item.parcel_weight_kg for item in strict_history], floor_std=0.2)
        retry_mean, retry_std = _mean_and_std([float(item.retry_attempts) for item in strict_history], floor_std=0.25)

        count = len(strict_history)
        timeout_rate = sum(1 for item in strict_history if item.is_timeout) / count
        complaint_rate = sum(1 for item in strict_history if item.is_complaint) / count

        logits = [item.risk_logit for item in strict_history]
        labels = [1 if (item.is_timeout or item.is_complaint) else 0 for item in strict_history]
        temperature = _fit_temperature_scaling(logits, labels)
        raw_probs = [stable_sigmoid(val) for val in logits]
        cal_probs = [stable_sigmoid(val / temperature) for val in logits]
        raw_ece = compute_ece(raw_probs, labels, num_bins=self.thresholds.ece_bins)
        cal_ece = compute_ece(cal_probs, labels, num_bins=self.thresholds.ece_bins)

        return HistoricalBaselineStats(
            cutoff_utc=canonical_cutoff,
            sample_count=count,
            excluded_future_count=excluded_future,
            dwell_mean=dwell_mean,
            dwell_std=dwell_std,
            weight_mean=weight_mean,
            weight_std=weight_std,
            retry_mean=retry_mean,
            retry_std=retry_std,
            baseline_timeout_rate=timeout_rate,
            baseline_complaint_rate=complaint_rate,
            fitted_temperature=temperature,
            raw_ece=raw_ece,
            calibrated_ece=cal_ece,
        )

    def compute_feature_z_distance(
        self,
        event: PickupMetricEvent,
        baseline: HistoricalBaselineStats,
    ) -> float:
        """Compute standardized L2 feature distance against historical baseline."""
        z_dwell = (event.dwell_hours - baseline.dwell_mean) / baseline.dwell_std
        z_weight = (event.parcel_weight_kg - baseline.weight_mean) / baseline.weight_std
        z_retry = (float(event.retry_attempts) - baseline.retry_mean) / baseline.retry_std
        return math.sqrt(z_dwell * z_dwell + z_weight * z_weight + z_retry * z_retry)

    def evaluate_layer_guardrail(
        self,
        layer: ExperimentLayer,
        eval_events: Sequence[PickupMetricEvent],
        history_events: Sequence[PickupMetricEvent],
        cutoff_timestamp: str,
    ) -> GuardrailEvalReport:
        """Evaluate timeout/complaint lift, calibration, and OOD rejection on post-cutoff window."""
        baseline = self.fit_historical_baseline(history_events, cutoff_timestamp)
        cutoff_dt = parse_utc_timestamp(cutoff_timestamp)
        scoped_events = [
            item
            for item in eval_events
            if item.layer_id == layer.layer_id and parse_utc_timestamp(item.event_timestamp) >= cutoff_dt
        ]
        if not scoped_events:
            return GuardrailEvalReport(
                layer_id=layer.layer_id,
                control_variant_id=layer.control_variant_id,
                cutoff_utc=baseline.cutoff_utc,
                status=GuardrailStatus.EMPTY_WINDOW,
                trigger_breaker=False,
                breach_reasons=(),
                zero_positive_buckets=0,
                baseline_stats=baseline,
                calibration=CalibrationSummary(
                    temperature=baseline.fitted_temperature,
                    raw_ece=baseline.raw_ece,
                    calibrated_ece=baseline.calibrated_ece,
                    ood_rejected_count=0,
                    ood_share=0.0,
                    avg_calibrated_confidence=0.0,
                ),
                variant_metrics=(),
                ood_rejections=(),
            )

        in_dist_events: list[PickupMetricEvent] = []
        ood_items: list[OodRejectionItem] = []
        raw_probs_all: list[float] = []
        cal_probs_all: list[float] = []
        labels_all: list[int] = []
        cal_confidences: list[float] = []

        for event in scoped_events:
            z_dist = self.compute_feature_z_distance(event, baseline)
            scaled_logit = event.risk_logit / baseline.fitted_temperature
            raw_prob = stable_sigmoid(event.risk_logit)
            cal_prob = stable_sigmoid(scaled_logit)
            energy = _binary_energy(scaled_logit)

            is_ood_dist = z_dist > self.thresholds.ood_zscore_limit
            is_ood_energy = energy > self.thresholds.ood_energy_threshold and abs(event.risk_logit) > 6.0
            if is_ood_dist or is_ood_energy:
                reason_parts: list[str] = []
                if is_ood_dist:
                    reason_parts.append(f"z_distance={z_dist:.2f}>{self.thresholds.ood_zscore_limit}")
                if is_ood_energy:
                    reason_parts.append(f"energy={energy:.3f}>{self.thresholds.ood_energy_threshold}")
                ood_items.append(
                    OodRejectionItem(
                        event_id=event.event_id,
                        variant_id=event.variant_id,
                        z_distance=z_dist,
                        energy_score=energy,
                        raw_probability=raw_prob,
                        calibrated_probability=cal_prob,
                        reason="; ".join(reason_parts),
                    )
                )
            else:
                in_dist_events.append(event)

            raw_probs_all.append(raw_prob)
            cal_probs_all.append(cal_prob)
            labels_all.append(1 if (event.is_timeout or event.is_complaint) else 0)
            cal_confidences.append(max(cal_prob, 1.0 - cal_prob))

        eval_raw_ece = compute_ece(raw_probs_all, labels_all, num_bins=self.thresholds.ece_bins)
        eval_cal_ece = compute_ece(cal_probs_all, labels_all, num_bins=self.thresholds.ece_bins)
        ood_share = len(ood_items) / len(scoped_events)
        avg_conf = math.fsum(cal_confidences) / len(cal_confidences)

        by_variant: dict[str, list[PickupMetricEvent]] = {}
        for event in (in_dist_events or scoped_events):
            by_variant.setdefault(event.variant_id, []).append(event)

        control_group = by_variant.get(layer.control_variant_id, [])
        control_timeout_rate = (
            sum(1 for item in control_group if item.is_timeout) / len(control_group)
            if control_group
            else baseline.baseline_timeout_rate
        )
        control_complaint_rate = (
            sum(1 for item in control_group if item.is_complaint) / len(control_group)
            if control_group
            else baseline.baseline_complaint_rate
        )

        metrics_list: list[VariantGuardrailMetrics] = []
        breach_reasons: list[str] = []
        zero_positive_buckets = 0

        for variant_id in sorted(by_variant):
            group = by_variant[variant_id]
            total_n = len(group)
            timeout_n = sum(1 for item in group if item.is_timeout)
            complaint_n = sum(1 for item in group if item.is_complaint)
            timeout_rate = timeout_n / total_n
            complaint_rate = complaint_n / total_n
            timeout_lift = timeout_rate - control_timeout_rate
            complaint_lift = complaint_rate - control_complaint_rate

            scores = [stable_sigmoid(item.risk_logit / baseline.fitted_temperature) for item in group]
            y_true = [1 if (item.is_timeout or item.is_complaint) else 0 for item in group]
            pr_auc, pos_status = compute_pr_auc_safe(scores, y_true)
            if pos_status == "ZERO_POSITIVE_SAMPLES":
                zero_positive_buckets += 1

            metrics_list.append(
                VariantGuardrailMetrics(
                    variant_id=variant_id,
                    sample_count=total_n,
                    timeout_count=timeout_n,
                    complaint_count=complaint_n,
                    timeout_rate=timeout_rate,
                    complaint_rate=complaint_rate,
                    timeout_rate_lift=timeout_lift,
                    complaint_rate_lift=complaint_lift,
                    pr_auc=pr_auc,
                    positive_status=pos_status,
                )
            )

            if variant_id != layer.control_variant_id:
                if timeout_lift > self.thresholds.max_timeout_rate_lift:
                    breach_reasons.append(
                        f"{variant_id} timeout_rate_lift={timeout_lift:.4f} > {self.thresholds.max_timeout_rate_lift:.4f}"
                    )
                if timeout_rate > self.thresholds.max_timeout_rate_abs:
                    breach_reasons.append(
                        f"{variant_id} timeout_rate={timeout_rate:.4f} > {self.thresholds.max_timeout_rate_abs:.4f}"
                    )
                if complaint_lift > self.thresholds.max_complaint_rate_lift:
                    breach_reasons.append(
                        f"{variant_id} complaint_rate_lift={complaint_lift:.4f} > {self.thresholds.max_complaint_rate_lift:.4f}"
                    )
                if complaint_rate > self.thresholds.max_complaint_rate_abs:
                    breach_reasons.append(
                        f"{variant_id} complaint_rate={complaint_rate:.4f} > {self.thresholds.max_complaint_rate_abs:.4f}"
                    )

        if ood_share > self.thresholds.max_ood_share:
            breach_reasons.append(
                f"OOD traffic share {ood_share:.4f} exceeded limit {self.thresholds.max_ood_share:.4f}"
            )

        if breach_reasons:
            status = (
                GuardrailStatus.OOD_REJECTED
                if len(breach_reasons) == 1 and ood_share > self.thresholds.max_ood_share
                else GuardrailStatus.BREACHED
            )
            trigger = True
        elif zero_positive_buckets == len(metrics_list) and metrics_list:
            status = GuardrailStatus.ZERO_POSITIVE_SAFE
            trigger = False
        else:
            status = GuardrailStatus.PASS
            trigger = False

        calibration = CalibrationSummary(
            temperature=baseline.fitted_temperature,
            raw_ece=eval_raw_ece,
            calibrated_ece=eval_cal_ece,
            ood_rejected_count=len(ood_items),
            ood_share=ood_share,
            avg_calibrated_confidence=avg_conf,
        )
        return GuardrailEvalReport(
            layer_id=layer.layer_id,
            control_variant_id=layer.control_variant_id,
            cutoff_utc=baseline.cutoff_utc,
            status=status,
            trigger_breaker=trigger,
            breach_reasons=tuple(breach_reasons),
            zero_positive_buckets=zero_positive_buckets,
            baseline_stats=baseline,
            calibration=calibration,
            variant_metrics=tuple(metrics_list),
            ood_rejections=tuple(ood_items),
        )
