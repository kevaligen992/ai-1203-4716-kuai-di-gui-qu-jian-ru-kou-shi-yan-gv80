"""Public contracts for M7 experiment_decision_log."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class DecisionVerdict(str, Enum):
    """Final analyst-facing adjudication verdict bound to layer version and breaker state."""

    CONTINUE_EXPERIMENT = "CONTINUE_EXPERIMENT"
    HOLD_AND_ROLLBACK = "HOLD_AND_ROLLBACK"
    DEFER_INSUFFICIENT_DATA = "DEFER_INSUFFICIENT_DATA"
    CONFLICT_RETRY_REQUIRED = "CONFLICT_RETRY_REQUIRED"
    DEFER_PENDING_EVIDENCE = "DEFER_PENDING_EVIDENCE"


@dataclass(frozen=True)
class DecisionRecord:
    """Immutable decision ledger entry stored in SQLite WAL."""

    decision_id: str
    batch_id: str
    layer_id: str
    layer_version_before: int
    layer_version_after: int
    config_digest: str
    verdict: DecisionVerdict
    breaker_action: str
    srm_status: str
    guardrail_status: str
    mutex_conflict_count: int
    ood_rejected_count: int
    created_at_utc: str
    summary: str
    evidence: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "decision_id": self.decision_id,
            "batch_id": self.batch_id,
            "layer_id": self.layer_id,
            "layer_version_before": self.layer_version_before,
            "layer_version_after": self.layer_version_after,
            "config_digest": self.config_digest,
            "verdict": self.verdict.value,
            "breaker_action": self.breaker_action,
            "srm_status": self.srm_status,
            "guardrail_status": self.guardrail_status,
            "mutex_conflict_count": self.mutex_conflict_count,
            "ood_rejected_count": self.ood_rejected_count,
            "created_at_utc": self.created_at_utc,
            "summary": self.summary,
            "evidence": self.evidence,
        }


@dataclass(frozen=True)
class DecisionExportEnvelope:
    """Atomic JSON export bundle containing checksummed decision records."""

    export_path: str
    exported_at_utc: str
    record_count: int
    sha256_checksum: str
    records: tuple[DecisionRecord, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "export_path": self.export_path,
            "exported_at_utc": self.exported_at_utc,
            "record_count": self.record_count,
            "sha256_checksum": self.sha256_checksum,
            "records": [item.to_dict() for item in self.records],
        }
