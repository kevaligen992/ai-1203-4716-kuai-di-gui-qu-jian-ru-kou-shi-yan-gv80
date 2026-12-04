"""Numerical SRM chi-square detector with overflow-safe LogSumExp/Softmax."""

from __future__ import annotations

import math
from typing import Mapping, Sequence

from parcel_locker_ab.locker_layer_registry.contracts import ExperimentLayer
from parcel_locker_ab.ortho_hash_splitter.contracts import BucketAssignment
from parcel_locker_ab.srm_chi_detector.contracts import (
    BucketSrmDiagnostic,
    SrmAuditResult,
    SrmStatus,
    SrmThresholds,
)


def stable_logsumexp(logits: Sequence[float]) -> float:
    """Compute log(sum(exp(x_i))) without overflow/underflow for extreme logits (TRAP-31)."""
    if not logits:
        return float("-inf")
    for value in logits:
        if math.isnan(value) or math.isinf(value):
            raise ValueError(f"Non-finite logit encountered: {value}")
    peak = max(logits)
    shifted_sum = math.fsum(math.exp(value - peak) for value in logits)
    return peak + math.log(shifted_sum)


def stable_softmax(logits: Sequence[float]) -> list[float]:
    """Compute numerically stable softmax probabilities for extreme logits (TRAP-31)."""
    if not logits:
        return []
    lse = stable_logsumexp(logits)
    probs = [math.exp(value - lse) for value in logits]
    total = math.fsum(probs)
    if total <= 0.0 or not math.isfinite(total):
        uniform = 1.0 / len(logits)
        return [uniform for _ in logits]
    return [prob / total for prob in probs]


def _gamma_series_p(shape: float, x_val: float) -> float:
    """Regularized lower incomplete gamma P(shape, x_val) via series expansion."""
    if x_val <= 0.0:
        return 0.0
    ap = shape
    term = 1.0 / shape
    summation = term
    for _ in range(300):
        ap += 1.0
        term *= x_val / ap
        summation += term
        if abs(term) <= abs(summation) * 1e-13:
            break
    log_prefactor = -x_val + shape * math.log(x_val) - math.lgamma(shape)
    if log_prefactor < -700.0:
        return 0.0
    result = summation * math.exp(log_prefactor)
    return max(0.0, min(1.0, result))


def _gamma_cf_q(shape: float, x_val: float) -> float:
    """Regularized upper incomplete gamma Q(shape, x_val) via Lentz continued fraction."""
    tiny = 1e-30
    b_term = x_val + 1.0 - shape
    c_term = 1.0 / tiny
    d_term = 1.0 / b_term if abs(b_term) > tiny else 1.0 / tiny
    h_val = d_term
    for step in range(1, 300):
        a_num = -step * (step - shape)
        b_term += 2.0
        d_term = a_num * d_term + b_term
        if abs(d_term) < tiny:
            d_term = tiny
        c_term = b_term + a_num / c_term
        if abs(c_term) < tiny:
            c_term = tiny
        d_term = 1.0 / d_term
        delta = d_term * c_term
        h_val *= delta
        if abs(delta - 1.0) < 1e-13:
            break
    log_prefactor = -x_val + shape * math.log(x_val) - math.lgamma(shape)
    if log_prefactor < -700.0:
        return 0.0
    result = math.exp(log_prefactor) * h_val
    return max(0.0, min(1.0, result))


def chi_square_survival_p_value(chi_square: float, degrees_of_freedom: int) -> float:
    """Upper-tail survival probability P(Chi2_df >= chi_square) using stdlib math."""
    if degrees_of_freedom <= 0:
        return 1.0
    if chi_square <= 0.0:
        return 1.0
    shape = 0.5 * degrees_of_freedom
    half_x = 0.5 * chi_square
    if half_x < shape + 1.0:
        return max(0.0, min(1.0, 1.0 - _gamma_series_p(shape, half_x)))
    return max(0.0, min(1.0, _gamma_cf_q(shape, half_x)))


class SrmChiDetectorService:
    """Audits exposure counts per experiment layer for Sample Ratio Mismatch."""

    def __init__(self, thresholds: SrmThresholds | None = None) -> None:
        self.thresholds = thresholds or SrmThresholds()

    def audit_counts(
        self,
        layer: ExperimentLayer,
        observed_counts: Mapping[str, int],
        expected_ratio_override: Mapping[str, float] | None = None,
    ) -> SrmAuditResult:
        """Compute Pearson chi-square, G-test, and safe zero-exposure semantics (TRAP-43).

        ``expected_ratio_override`` lets callers (M8) re-base the expected mix
        after confirmed mutex yields are removed from the randomized pool; the
        override must cover every bucket variant and normalize to 1.0.
        """
        buckets = layer.buckets
        logits = [bucket.prior_logit for bucket in buckets]
        prior_lse = stable_logsumexp(logits) if logits else 0.0
        prior_probs = stable_softmax(logits) if logits else []

        if expected_ratio_override is not None:
            missing = {bucket.variant_id for bucket in buckets} - set(expected_ratio_override)
            if missing:
                raise ValueError(
                    f"expected_ratio_override missing variants: {sorted(missing)}"
                )
            override_sum = math.fsum(float(expected_ratio_override[bucket.variant_id]) for bucket in buckets)
            if abs(override_sum - 1.0) > 1e-6:
                raise ValueError(
                    f"expected_ratio_override must sum to 1.0, got {override_sum:.6f}"
                )

        if not buckets:
            return SrmAuditResult(
                layer_id=layer.layer_id,
                layer_version=layer.version,
                status=SrmStatus.EMPTY_EXPOSURE,
                total_exposures=0,
                degrees_of_freedom=0,
                chi_square_stat=0.0,
                g_test_stat=0.0,
                p_value=1.0,
                max_ratio_drift_abs=0.0,
                empty_bucket_count=0,
                prior_logsumexp=prior_lse,
                trigger_breaker=False,
                summary="No traffic buckets configured on layer.",
                bucket_diagnostics=(),
            )

        counts = [max(0, int(observed_counts.get(bucket.variant_id, 0))) for bucket in buckets]
        total_exposures = sum(counts)
        df = max(len(buckets) - 1, 0)

        if total_exposures == 0:
            empty_diags = tuple(
                BucketSrmDiagnostic(
                    variant_id=bucket.variant_id,
                    observed_count=0,
                    expected_count=0.0,
                    observed_ratio=0.0,
                    expected_ratio=bucket.expected_ratio,
                    prior_probability=prior_probs[idx],
                    ratio_drift_abs=0.0,
                    chi_square_contribution=0.0,
                    is_zero_exposure=True,
                )
                for idx, bucket in enumerate(buckets)
            )
            return SrmAuditResult(
                layer_id=layer.layer_id,
                layer_version=layer.version,
                status=SrmStatus.EMPTY_EXPOSURE,
                total_exposures=0,
                degrees_of_freedom=df,
                chi_square_stat=0.0,
                g_test_stat=0.0,
                p_value=1.0,
                max_ratio_drift_abs=0.0,
                empty_bucket_count=len(buckets),
                prior_logsumexp=prior_lse,
                trigger_breaker=False,
                summary="Zero total exposures recorded; returned EMPTY_EXPOSURE without division.",
                bucket_diagnostics=empty_diags,
            )

        ratio_sum = math.fsum(bucket.expected_ratio for bucket in buckets)
        if expected_ratio_override is not None:
            norm_ratios = [
                float(expected_ratio_override[bucket.variant_id]) / override_sum
                for bucket in buckets
            ]
        else:
            norm_ratios = [
                (bucket.expected_ratio / ratio_sum) if ratio_sum > 0.0 else prior_probs[idx]
                for idx, bucket in enumerate(buckets)
            ]

        chi_sq = 0.0
        g_stat = 0.0
        max_drift = 0.0
        empty_buckets = 0
        diagnostics: list[BucketSrmDiagnostic] = []

        for idx, bucket in enumerate(buckets):
            obs = counts[idx]
            exp_ratio = norm_ratios[idx]
            exp_count = total_exposures * exp_ratio
            obs_ratio = obs / total_exposures
            drift = abs(obs_ratio - exp_ratio)
            if drift > max_drift:
                max_drift = drift
            is_zero = obs == 0
            if is_zero:
                empty_buckets += 1
            if exp_count > 0.0:
                contrib = ((obs - exp_count) ** 2) / exp_count
                chi_sq += contrib
                if obs > 0:
                    g_stat += 2.0 * obs * math.log(obs / exp_count)
            else:
                contrib = 0.0
            diagnostics.append(
                BucketSrmDiagnostic(
                    variant_id=bucket.variant_id,
                    observed_count=obs,
                    expected_count=exp_count,
                    observed_ratio=obs_ratio,
                    expected_ratio=exp_ratio,
                    prior_probability=prior_probs[idx],
                    ratio_drift_abs=drift,
                    chi_square_contribution=contrib,
                    is_zero_exposure=is_zero,
                )
            )

        p_value = chi_square_survival_p_value(chi_sq, df)
        has_expected_zero_bucket = any(
            diag.is_zero_exposure and diag.expected_ratio > 0.0 for diag in diagnostics
        )

        if total_exposures < self.thresholds.min_total_exposures:
            status = SrmStatus.INSUFFICIENT_SAMPLE
            trigger = False
            summary = (
                f"Exposure volume {total_exposures} below min_total_exposures "
                f"{self.thresholds.min_total_exposures}; deferred SRM decision."
            )
        elif has_expected_zero_bucket:
            status = SrmStatus.ZERO_BUCKET_ANOMALY
            trigger = True
            summary = (
                f"{empty_buckets} active bucket(s) received zero exposures "
                f"out of {total_exposures} total requests."
            )
        elif (
            chi_sq >= self.thresholds.severe_chi_square
            or p_value < self.thresholds.alpha
            or (max_drift >= self.thresholds.max_ratio_drift_abs and p_value < 0.05)
        ):
            status = SrmStatus.SEVERE_SRM
            trigger = True
            summary = (
                f"Severe SRM detected: chi2={chi_sq:.4f}, p={p_value:.6g}, "
                f"max_drift={max_drift:.4f}."
            )
        elif chi_sq >= self.thresholds.warning_chi_square:
            status = SrmStatus.WARNING
            trigger = False
            summary = f"SRM warning zone: chi2={chi_sq:.4f}, p={p_value:.6g}."
        else:
            status = SrmStatus.HEALTHY
            trigger = False
            summary = f"Traffic split matches expected ratios: chi2={chi_sq:.4f}, p={p_value:.4f}."

        return SrmAuditResult(
            layer_id=layer.layer_id,
            layer_version=layer.version,
            status=status,
            total_exposures=total_exposures,
            degrees_of_freedom=df,
            chi_square_stat=chi_sq,
            g_test_stat=g_stat,
            p_value=p_value,
            max_ratio_drift_abs=max_drift,
            empty_bucket_count=empty_buckets,
            prior_logsumexp=prior_lse,
            trigger_breaker=trigger,
            summary=summary,
            bucket_diagnostics=tuple(diagnostics),
        )

    def audit_assignments(
        self,
        layer: ExperimentLayer,
        assignments: Sequence[BucketAssignment],
    ) -> SrmAuditResult:
        """Count exposures for a layer from BucketAssignment records and run SRM audit."""
        counts: dict[str, int] = {}
        for item in assignments:
            if item.layer_id != layer.layer_id:
                continue
            counts[item.variant_id] = counts.get(item.variant_id, 0) + 1
        return self.audit_counts(layer=layer, observed_counts=counts)
