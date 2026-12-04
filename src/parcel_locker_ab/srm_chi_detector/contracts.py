"""Public contracts for M4 srm_chi_detector."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class SrmStatus(str, Enum):
    """Explicit outcome codes including empty-bucket safe states (TRAP-43)."""

    HEALTHY = "HEALTHY"
    WARNING = "WARNING"
    SEVERE_SRM = "SEVERE_SRM"
    EMPTY_EXPOSURE = "EMPTY_EXPOSURE"
    ZERO_BUCKET_ANOMALY = "ZERO_BUCKET_ANOMALY"
    INSUFFICIENT_SAMPLE = "INSUFFICIENT_SAMPLE"


@dataclass(frozen=True)
class SrmThresholds:
    """Threshold parameters controlling chi-square SRM detection."""

    alpha: float = 0.001
    min_total_exposures: int = 20
    severe_chi_square: float = 10.8276
    warning_chi_square: float = 6.6349
    max_ratio_drift_abs: float = 0.08

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> "SrmThresholds":
        return cls(
            alpha=float(payload.get("alpha", 0.001)),
            min_total_exposures=int(payload.get("min_total_exposures", 20)),
            severe_chi_square=float(payload.get("severe_chi_square", 10.8276)),
            warning_chi_square=float(payload.get("warning_chi_square", 6.6349)),
            max_ratio_drift_abs=float(payload.get("max_ratio_drift_abs", 0.08)),
        )


@dataclass(frozen=True)
class BucketSrmDiagnostic:
    """Per-variant exposure comparison against expected traffic ratio."""

    variant_id: str
    observed_count: int
    expected_count: float
    observed_ratio: float
    expected_ratio: float
    prior_probability: float
    ratio_drift_abs: float
    chi_square_contribution: float
    is_zero_exposure: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "variant_id": self.variant_id,
            "observed_count": self.observed_count,
            "expected_count": round(self.expected_count, 4),
            "observed_ratio": round(self.observed_ratio, 6),
            "expected_ratio": round(self.expected_ratio, 6),
            "prior_probability": round(self.prior_probability, 6),
            "ratio_drift_abs": round(self.ratio_drift_abs, 6),
            "chi_square_contribution": round(self.chi_square_contribution, 6),
            "is_zero_exposure": self.is_zero_exposure,
        }


@dataclass(frozen=True)
class SrmAuditResult:
    """Layer-level SRM statistical audit output."""

    layer_id: str
    layer_version: int
    status: SrmStatus
    total_exposures: int
    degrees_of_freedom: int
    chi_square_stat: float
    g_test_stat: float
    p_value: float
    max_ratio_drift_abs: float
    empty_bucket_count: int
    prior_logsumexp: float
    trigger_breaker: bool
    summary: str
    bucket_diagnostics: tuple[BucketSrmDiagnostic, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "layer_id": self.layer_id,
            "layer_version": self.layer_version,
            "status": self.status.value,
            "total_exposures": self.total_exposures,
            "degrees_of_freedom": self.degrees_of_freedom,
            "chi_square_stat": round(self.chi_square_stat, 6),
            "g_test_stat": round(self.g_test_stat, 6),
            "p_value": round(self.p_value, 8),
            "max_ratio_drift_abs": round(self.max_ratio_drift_abs, 6),
            "empty_bucket_count": self.empty_bucket_count,
            "prior_logsumexp": round(self.prior_logsumexp, 6),
            "trigger_breaker": self.trigger_breaker,
            "summary": self.summary,
            "bucket_diagnostics": [item.to_dict() for item in self.bucket_diagnostics],
        }
