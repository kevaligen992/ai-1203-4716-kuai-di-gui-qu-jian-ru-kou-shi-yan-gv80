"""Public contracts for M8 exposure_reconciliation_ledger.

M8 binds the online mutex arbitration (M3) to the SRM audit (M4):

* every real exposure is recorded exactly once behind a version-bound
  idempotency key, so a retried request whose receipt was lost can never be
  double counted (TRAP-63);
* mutex yields are represented by *yield credentials* that may arrive late;
  while a credential is still pending the SRM conclusion is withheld instead
  of falsely flagging the baseline-heavy traffic as a mismatch (TRAP-61);
* receipts and credentials are pinned to a single ``layer_version`` plus
  config digest, so one exposure can never mix rules from concurrent config
  generations (TRAP-62).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any

from parcel_locker_ab.srm_chi_detector.contracts import SrmAuditResult


class YieldCredentialStatus(str, Enum):
    """Lifecycle of a mutex-yield credential (suppression evidence)."""

    PENDING = "PENDING"
    CONFIRMED = "CONFIRMED"


class ReconciliationVerdict(str, Enum):
    """Adjudication that decides which conclusions are publishable on duty."""

    HEALTHY_PUBLISHABLE = "HEALTHY_PUBLISHABLE"
    SRM_MISMATCH_PUBLISHABLE = "SRM_MISMATCH_PUBLISHABLE"
    PENDING_YIELD_DEFER = "PENDING_YIELD_DEFER"
    TOTAL_MISMATCH_DEFER = "TOTAL_MISMATCH_DEFER"
    EMPTY_LEDGER_DEFER = "EMPTY_LEDGER_DEFER"


# Publishable conclusion labels attached to a reconciliation result.
CONCLUSION_EXPOSURE_TOTALS_RECONCILED = "EXPOSURE_TOTALS_RECONCILED"
CONCLUSION_EXPOSURE_TOTAL_MISMATCH = "EXPOSURE_TOTAL_MISMATCH"
CONCLUSION_SRM_HEALTHY = "SRM_HEALTHY_PUBLISHABLE"
CONCLUSION_SRM_MISMATCH = "SRM_MISMATCH_PUBLISHABLE"
CONCLUSION_SRM_INCONCLUSIVE_LOW_VOLUME = "SRM_INCONCLUSIVE_LOW_VOLUME_PUBLISHABLE"
CONCLUSION_SRM_WITHHELD_PENDING_YIELD = "SRM_WITHHELD_PENDING_YIELD_CREDENTIAL"
CONCLUSION_SRM_WITHHELD_TOTAL_MISMATCH = "SRM_WITHHELD_EXPOSURE_TOTAL_MISMATCH"
CONCLUSION_SRM_WITHHELD_EMPTY_LEDGER = "SRM_WITHHELD_EMPTY_LEDGER"

# Exposure reason taxonomy (strings, stable across JSON exports).
REASON_HASH_BUCKET = "HASH_BUCKET_MATCH"
REASON_MUTEX_YIELD_CONTROL = "MUTEX_YIELD_CONTROL"
REASON_ROLLED_BACK_CONTROL = "ROLLED_BACK_CONTROL"
REASON_FALLBACK_CONTROL = "FALLBACK_CONTROL"


@dataclass(frozen=True)
class ExposureReceipt:
    """Exactly-one exposure record, pinned to one rule generation.

    The idempotency key binds ``request_id`` together with the layer version
    and config digest: retries under the same rules collapse onto this row,
    while a retry that crosses a config swap becomes a separate row under the
    new generation — a single receipt can never carry mixed rule versions.
    """

    idempotency_key: str
    request_id: str
    unit_key: str
    layer_id: str
    domain_id: str
    layer_version: int
    config_digest: str
    assigned_variant_id: str
    effective_variant_id: str
    is_control: bool
    exposure_reason: str
    utc_time_bucket: str
    created_at_utc: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "idempotency_key": self.idempotency_key,
            "request_id": self.request_id,
            "unit_key": self.unit_key,
            "layer_id": self.layer_id,
            "domain_id": self.domain_id,
            "layer_version": self.layer_version,
            "config_digest": self.config_digest,
            "assigned_variant_id": self.assigned_variant_id,
            "effective_variant_id": self.effective_variant_id,
            "is_control": self.is_control,
            "exposure_reason": self.exposure_reason,
            "utc_time_bucket": self.utc_time_bucket,
            "created_at_utc": self.created_at_utc,
        }


@dataclass(frozen=True)
class YieldCredential:
    """Evidence that a mutex conflict forced one layer's treatment to baseline.

    Credentials are created ``PENDING`` when the conflict is arbitrated online
    and flip to ``CONFIRMED`` once the downstream suppression evidence lands;
    a late credential therefore never invalidates already-published totals.
    """

    credential_id: str
    unit_key: str
    domain_id: str
    request_id: str
    retained_layer_id: str
    yielded_layer_id: str
    yielded_layer_version: int
    yielded_config_digest: str
    yielded_to_variant: str
    conflict_fingerprint: str
    status: YieldCredentialStatus
    created_at_utc: str
    confirmed_at_utc: str | None = None
    evidence: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "credential_id": self.credential_id,
            "unit_key": self.unit_key,
            "domain_id": self.domain_id,
            "request_id": self.request_id,
            "retained_layer_id": self.retained_layer_id,
            "yielded_layer_id": self.yielded_layer_id,
            "yielded_layer_version": self.yielded_layer_version,
            "yielded_config_digest": self.yielded_config_digest,
            "yielded_to_variant": self.yielded_to_variant,
            "conflict_fingerprint": self.conflict_fingerprint,
            "status": self.status.value,
            "created_at_utc": self.created_at_utc,
            "confirmed_at_utc": self.confirmed_at_utc,
            "evidence": self.evidence,
        }


@dataclass(frozen=True)
class LayerExposureReconciliation:
    """Per-layer reconciliation outcome with explicitly publishable conclusions."""

    layer_id: str
    layer_version: int
    config_digest: str
    verdict: ReconciliationVerdict
    expected_total_exposures: int | None
    total_unique_exposures: int
    totals_balanced: bool
    effective_variant_counts: dict[str, int]
    confirmed_yield_count: int
    pending_yield_count: int
    randomized_pool_size: int
    publishable_conclusions: tuple[str, ...]
    blocking_reasons: tuple[str, ...]
    adjusted_srm: SrmAuditResult | None
    provisional_naive_srm: SrmAuditResult | None
    deferred_srm_result: SrmAuditResult | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "layer_id": self.layer_id,
            "layer_version": self.layer_version,
            "config_digest": self.config_digest,
            "verdict": self.verdict.value,
            "expected_total_exposures": self.expected_total_exposures,
            "total_unique_exposures": self.total_unique_exposures,
            "totals_balanced": self.totals_balanced,
            "effective_variant_counts": dict(self.effective_variant_counts),
            "confirmed_yield_count": self.confirmed_yield_count,
            "pending_yield_count": self.pending_yield_count,
            "randomized_pool_size": self.randomized_pool_size,
            "publishable_conclusions": list(self.publishable_conclusions),
            "blocking_reasons": list(self.blocking_reasons),
            "adjusted_srm": None if self.adjusted_srm is None else self.adjusted_srm.to_dict(),
            "provisional_naive_srm": (
                None if self.provisional_naive_srm is None else self.provisional_naive_srm.to_dict()
            ),
            "deferred_srm_result": (
                None if self.deferred_srm_result is None else self.deferred_srm_result.to_dict()
            ),
        }


@dataclass(frozen=True)
class ExposureReconciliationReport:
    """Batch-level bundle of per-layer reconciliations persisted in the WAL ledger."""

    audit_id: str
    batch_id: str
    created_at_utc: str
    layers: tuple[LayerExposureReconciliation, ...]
    receipt_inserted_count: int = 0
    receipt_duplicate_count: int = 0
    credential_registered_count: int = 0
    credential_confirmed_count: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "audit_id": self.audit_id,
            "batch_id": self.batch_id,
            "created_at_utc": self.created_at_utc,
            "receipt_inserted_count": self.receipt_inserted_count,
            "receipt_duplicate_count": self.receipt_duplicate_count,
            "credential_registered_count": self.credential_registered_count,
            "credential_confirmed_count": self.credential_confirmed_count,
            "layers": [item.to_dict() for item in self.layers],
        }
