"""Public contracts for M5 pickup_guardrail_eval."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class GuardrailStatus(str, Enum):
    """Guardrail evaluation verdict codes."""

    PASS = "PASS"
    BREACHED = "BREACHED"
    OOD_REJECTED = "OOD_REJECTED"
    ZERO_POSITIVE_SAFE = "ZERO_POSITIVE_SAFE"
    EMPTY_WINDOW = "EMPTY_WINDOW"


@dataclass(frozen=True)
class GuardrailThresholds:
    """Configurable thresholds for timeout, complaint, calibration, and OOD checks."""

    max_timeout_rate_lift: float = 0.03
    max_timeout_rate_abs: float = 0.14
    max_complaint_rate_lift: float = 0.015
    max_complaint_rate_abs: float = 0.06
    ece_bins: int = 10
    ood_zscore_limit: float = 4.2
    ood_energy_threshold: float = -0.18
    max_ood_share: float = 0.12
    min_calibrated_confidence: float = 0.55

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> "GuardrailThresholds":
        return cls(
            max_timeout_rate_lift=float(payload.get("max_timeout_rate_lift", 0.03)),
            max_timeout_rate_abs=float(payload.get("max_timeout_rate_abs", 0.14)),
            max_complaint_rate_lift=float(payload.get("max_complaint_rate_lift", 0.015)),
            max_complaint_rate_abs=float(payload.get("max_complaint_rate_abs", 0.06)),
            ece_bins=int(payload.get("ece_bins", 10)),
            ood_zscore_limit=float(payload.get("ood_zscore_limit", 4.2)),
            ood_energy_threshold=float(payload.get("ood_energy_threshold", -0.18)),
            max_ood_share=float(payload.get("max_ood_share", 0.12)),
            min_calibrated_confidence=float(payload.get("min_calibrated_confidence", 0.55)),
        )


@dataclass(frozen=True)
class PickupMetricEvent:
    """Parcel locker pickup outcome and risk-model logit event."""

    event_id: str
    layer_id: str
    variant_id: str
    event_timestamp: str
    dwell_hours: float
    parcel_weight_kg: float
    retry_attempts: int
    risk_logit: float
    is_timeout: bool
    is_complaint: bool

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> "PickupMetricEvent":
        return cls(
            event_id=str(payload["event_id"]),
            layer_id=str(payload["layer_id"]),
            variant_id=str(payload["variant_id"]),
            event_timestamp=str(payload["event_timestamp"]),
            dwell_hours=float(payload["dwell_hours"]),
            parcel_weight_kg=float(payload["parcel_weight_kg"]),
            retry_attempts=int(payload["retry_attempts"]),
            risk_logit=float(payload["risk_logit"]),
            is_timeout=bool(payload["is_timeout"]),
            is_complaint=bool(payload["is_complaint"]),
        )


@dataclass(frozen=True)
class HistoricalBaselineStats:
    """Feature distribution & calibration temperature fit strictly on pre-cutoff history (TRAP-42)."""

    cutoff_utc: str
    sample_count: int
    excluded_future_count: int
    dwell_mean: float
    dwell_std: float
    weight_mean: float
    weight_std: float
    retry_mean: float
    retry_std: float
    baseline_timeout_rate: float
    baseline_complaint_rate: float
    fitted_temperature: float
    raw_ece: float
    calibrated_ece: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "cutoff_utc": self.cutoff_utc,
            "sample_count": self.sample_count,
            "excluded_future_count": self.excluded_future_count,
            "dwell_mean": round(self.dwell_mean, 6),
            "dwell_std": round(self.dwell_std, 6),
            "weight_mean": round(self.weight_mean, 6),
            "weight_std": round(self.weight_std, 6),
            "retry_mean": round(self.retry_mean, 6),
            "retry_std": round(self.retry_std, 6),
            "baseline_timeout_rate": round(self.baseline_timeout_rate, 6),
            "baseline_complaint_rate": round(self.baseline_complaint_rate, 6),
            "fitted_temperature": round(self.fitted_temperature, 6),
            "raw_ece": round(self.raw_ece, 6),
            "calibrated_ece": round(self.calibrated_ece, 6),
        }


@dataclass(frozen=True)
class OodRejectionItem:
    """Record describing why a traffic event was rejected as out-of-distribution (TRAP-44)."""

    event_id: str
    variant_id: str
    z_distance: float
    energy_score: float
    raw_probability: float
    calibrated_probability: float
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "variant_id": self.variant_id,
            "z_distance": round(self.z_distance, 6),
            "energy_score": round(self.energy_score, 6),
            "raw_probability": round(self.raw_probability, 6),
            "calibrated_probability": round(self.calibrated_probability, 6),
            "reason": self.reason,
        }


@dataclass(frozen=True)
class CalibrationSummary:
    """Calibration and OOD diagnostics for an evaluation batch."""

    temperature: float
    raw_ece: float
    calibrated_ece: float
    ood_rejected_count: int
    ood_share: float
    avg_calibrated_confidence: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "temperature": round(self.temperature, 6),
            "raw_ece": round(self.raw_ece, 6),
            "calibrated_ece": round(self.calibrated_ece, 6),
            "ood_rejected_count": self.ood_rejected_count,
            "ood_share": round(self.ood_share, 6),
            "avg_calibrated_confidence": round(self.avg_calibrated_confidence, 6),
        }


@dataclass(frozen=True)
class VariantGuardrailMetrics:
    """Per-variant timeout, complaint, and imbalance-safe ranking metrics (TRAP-43)."""

    variant_id: str
    sample_count: int
    timeout_count: int
    complaint_count: int
    timeout_rate: float
    complaint_rate: float
    timeout_rate_lift: float
    complaint_rate_lift: float
    pr_auc: float | None
    positive_status: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "variant_id": self.variant_id,
            "sample_count": self.sample_count,
            "timeout_count": self.timeout_count,
            "complaint_count": self.complaint_count,
            "timeout_rate": round(self.timeout_rate, 6),
            "complaint_rate": round(self.complaint_rate, 6),
            "timeout_rate_lift": round(self.timeout_rate_lift, 6),
            "complaint_rate_lift": round(self.complaint_rate_lift, 6),
            "pr_auc": None if self.pr_auc is None else round(self.pr_auc, 6),
            "positive_status": self.positive_status,
        }


@dataclass(frozen=True)
class GuardrailEvalReport:
    """Complete guardrail assessment for one experiment layer."""

    layer_id: str
    control_variant_id: str
    cutoff_utc: str
    status: GuardrailStatus
    trigger_breaker: bool
    breach_reasons: tuple[str, ...]
    zero_positive_buckets: int
    baseline_stats: HistoricalBaselineStats
    calibration: CalibrationSummary
    variant_metrics: tuple[VariantGuardrailMetrics, ...] = field(default_factory=tuple)
    ood_rejections: tuple[OodRejectionItem, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "layer_id": self.layer_id,
            "control_variant_id": self.control_variant_id,
            "cutoff_utc": self.cutoff_utc,
            "status": self.status.value,
            "trigger_breaker": self.trigger_breaker,
            "breach_reasons": list(self.breach_reasons),
            "zero_positive_buckets": self.zero_positive_buckets,
            "baseline_stats": self.baseline_stats.to_dict(),
            "calibration": self.calibration.to_dict(),
            "variant_metrics": [item.to_dict() for item in self.variant_metrics],
            "ood_rejections": [item.to_dict() for item in self.ood_rejections],
        }
