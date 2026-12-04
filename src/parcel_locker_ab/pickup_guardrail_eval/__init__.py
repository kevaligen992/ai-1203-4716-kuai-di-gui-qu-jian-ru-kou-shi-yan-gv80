"""M5: Pickup timeout & complaint guardrail evaluator with calibration and OOD rejection."""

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
from parcel_locker_ab.pickup_guardrail_eval.service import (
    PickupGuardrailEvalService,
    compute_ece,
    compute_pr_auc_safe,
    stable_sigmoid,
)

__all__ = [
    "CalibrationSummary",
    "GuardrailEvalReport",
    "GuardrailStatus",
    "GuardrailThresholds",
    "HistoricalBaselineStats",
    "OodRejectionItem",
    "PickupGuardrailEvalService",
    "PickupMetricEvent",
    "VariantGuardrailMetrics",
    "compute_ece",
    "compute_pr_auc_safe",
    "stable_sigmoid",
]
