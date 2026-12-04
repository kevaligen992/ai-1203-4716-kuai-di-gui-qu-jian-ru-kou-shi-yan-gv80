"""Public contracts for M1 locker_layer_registry."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
import hashlib
import json
from typing import Any


class LayerStatus(str, Enum):
    """Lifecycle state of an experiment layer."""

    ACTIVE = "ACTIVE"
    PAUSED = "PAUSED"
    ROLLED_BACK = "ROLLED_BACK"
    ARCHIVED = "ARCHIVED"


class LayerValidationError(ValueError):
    """Raised when layer windows, buckets, or domain bindings are invalid."""


class StaleVersionConflictError(RuntimeError):
    """Raised when optimistic lock rejects a stale version write (TRAP-26)."""

    def __init__(self, layer_id: str, expected_version: int, actual_version: int) -> None:
        self.layer_id = layer_id
        self.expected_version = expected_version
        self.actual_version = actual_version
        super().__init__(
            f"Stale version conflict for layer '{layer_id}': "
            f"expected={expected_version}, actual={actual_version}"
        )


def parse_utc_timestamp(raw_timestamp: str) -> datetime:
    """Parse an ISO-8601 timestamp with explicit timezone into UTC."""
    text = raw_timestamp.strip()
    if not text:
        raise LayerValidationError("Timestamp string cannot be empty")
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        raise LayerValidationError(f"Timezone offset is required in timestamp: {raw_timestamp}")
    return parsed.astimezone(timezone.utc)


def format_utc_timestamp(value: datetime) -> str:
    """Format a timezone-aware datetime as canonical UTC ISO-8601 Z string."""
    utc_value = value.astimezone(timezone.utc)
    return utc_value.strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass(frozen=True)
class TrafficBucket:
    """Half-open traffic slot [bucket_start, bucket_end) for a variant."""

    variant_id: str
    bucket_start: int
    bucket_end: int
    expected_ratio: float
    prior_logit: float = 0.0

    def contains_slot(self, slot: int) -> bool:
        """Return True iff slot is in half-open interval [bucket_start, bucket_end)."""
        return self.bucket_start <= slot < self.bucket_end

    def to_dict(self) -> dict[str, Any]:
        return {
            "variant_id": self.variant_id,
            "bucket_start": self.bucket_start,
            "bucket_end": self.bucket_end,
            "expected_ratio": self.expected_ratio,
            "prior_logit": self.prior_logit,
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> "TrafficBucket":
        return cls(
            variant_id=str(payload["variant_id"]),
            bucket_start=int(payload["bucket_start"]),
            bucket_end=int(payload["bucket_end"]),
            expected_ratio=float(payload["expected_ratio"]),
            prior_logit=float(payload.get("prior_logit", 0.0)),
        )


@dataclass(frozen=True)
class DomainConfig:
    """Experiment domain definition declaring mutex or shared-orthogonal behavior."""

    domain_id: str
    domain_name: str
    allocation_mode: str
    parent_domain_id: str | None = None
    layer_ids: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "domain_id": self.domain_id,
            "domain_name": self.domain_name,
            "allocation_mode": self.allocation_mode,
            "parent_domain_id": self.parent_domain_id,
            "layer_ids": list(self.layer_ids),
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> "DomainConfig":
        return cls(
            domain_id=str(payload["domain_id"]),
            domain_name=str(payload["domain_name"]),
            allocation_mode=str(payload["allocation_mode"]),
            parent_domain_id=payload.get("parent_domain_id"),
            layer_ids=tuple(str(item) for item in payload.get("layer_ids", ())),
        )


@dataclass(frozen=True)
class ExperimentLayer:
    """Versioned orthogonal experiment layer bound to a domain and time window."""

    layer_id: str
    domain_id: str
    layer_name: str
    hash_salt: str
    effective_start_utc: str
    effective_end_utc: str
    status: LayerStatus
    version: int
    control_variant_id: str
    buckets: tuple[TrafficBucket, ...]
    bucket_modulus: int = 10000
    forced_variant_id: str | None = None
    rollback_reason: str | None = None
    updated_at_utc: str = ""

    def contains_utc_time(self, timestamp_utc: datetime) -> bool:
        """Evaluate half-open active window [effective_start_utc, effective_end_utc)."""
        start_dt = parse_utc_timestamp(self.effective_start_utc)
        end_dt = parse_utc_timestamp(self.effective_end_utc)
        normalized = timestamp_utc.astimezone(timezone.utc)
        return start_dt <= normalized < end_dt

    def config_digest(self) -> str:
        """Return deterministic SHA-256 digest of routing-relevant fields."""
        canonical = {
            "layer_id": self.layer_id,
            "domain_id": self.domain_id,
            "hash_salt": self.hash_salt,
            "effective_start_utc": self.effective_start_utc,
            "effective_end_utc": self.effective_end_utc,
            "status": self.status.value,
            "version": self.version,
            "control_variant_id": self.control_variant_id,
            "forced_variant_id": self.forced_variant_id,
            "bucket_modulus": self.bucket_modulus,
            "buckets": [bucket.to_dict() for bucket in self.buckets],
        }
        encoded = json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()

    def to_dict(self) -> dict[str, Any]:
        return {
            "layer_id": self.layer_id,
            "domain_id": self.domain_id,
            "layer_name": self.layer_name,
            "hash_salt": self.hash_salt,
            "effective_start_utc": self.effective_start_utc,
            "effective_end_utc": self.effective_end_utc,
            "status": self.status.value,
            "version": self.version,
            "control_variant_id": self.control_variant_id,
            "buckets": [bucket.to_dict() for bucket in self.buckets],
            "bucket_modulus": self.bucket_modulus,
            "forced_variant_id": self.forced_variant_id,
            "rollback_reason": self.rollback_reason,
            "updated_at_utc": self.updated_at_utc,
            "config_digest": self.config_digest(),
        }


@dataclass(frozen=True)
class LayerMutationRequest:
    """Optimistic-locked mutation payload for an existing experiment layer."""

    layer_id: str
    expected_version: int
    hash_salt: str | None = None
    effective_start_utc: str | None = None
    effective_end_utc: str | None = None
    status: LayerStatus | None = None
    buckets: tuple[TrafficBucket, ...] | None = None
    forced_variant_id: str | None = None
    rollback_reason: str | None = None
    clear_forced_variant: bool = False
