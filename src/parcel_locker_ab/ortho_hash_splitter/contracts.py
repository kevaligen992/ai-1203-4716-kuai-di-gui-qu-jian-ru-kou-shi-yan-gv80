"""Public contracts for M2 ortho_hash_splitter."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class TimeBucketGranularity(str, Enum):
    """Granularity for UTC time-bucket alignment."""

    HOUR = "hour"
    DAY = "day"


class AssignmentReason(str, Enum):
    """Explanation of how a variant assignment was chosen."""

    HASH_BUCKET_MATCH = "HASH_BUCKET_MATCH"
    ROLLED_BACK_CONTROL = "ROLLED_BACK_CONTROL"
    OUT_OF_ACTIVE_WINDOW = "OUT_OF_ACTIVE_WINDOW"
    LAYER_INACTIVE_CONTROL = "LAYER_INACTIVE_CONTROL"
    UNCOVERED_SLOT_CONTROL = "UNCOVERED_SLOT_CONTROL"


@dataclass(frozen=True)
class AssignmentRequest:
    """Single parcel pickup request entering the locker experiment splitter."""

    request_id: str
    recipient_id: str
    locker_cabinet_id: str
    station_code: str
    event_timestamp: str
    granularity: TimeBucketGranularity = TimeBucketGranularity.DAY

    def unit_key(self) -> str:
        return f"{self.recipient_id}@{self.station_code}"

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "recipient_id": self.recipient_id,
            "locker_cabinet_id": self.locker_cabinet_id,
            "station_code": self.station_code,
            "event_timestamp": self.event_timestamp,
            "granularity": self.granularity.value,
        }


@dataclass(frozen=True)
class BucketAssignment:
    """Deterministic assignment result for one request in one experiment layer."""

    request_id: str
    unit_key: str
    layer_id: str
    domain_id: str
    layer_version: int
    utc_timestamp: str
    utc_time_bucket: str
    hash_slot: int
    variant_id: str
    is_control: bool
    reason: AssignmentReason
    config_digest: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "unit_key": self.unit_key,
            "layer_id": self.layer_id,
            "domain_id": self.domain_id,
            "layer_version": self.layer_version,
            "utc_timestamp": self.utc_timestamp,
            "utc_time_bucket": self.utc_time_bucket,
            "hash_slot": self.hash_slot,
            "variant_id": self.variant_id,
            "is_control": self.is_control,
            "reason": self.reason.value,
            "config_digest": self.config_digest,
        }


@dataclass(frozen=True)
class OrthogonalSplitPlan:
    """Multi-layer assignment result for a single pickup request."""

    request_id: str
    unit_key: str
    utc_timestamp: str
    utc_time_bucket: str
    assignments: tuple[BucketAssignment, ...] = field(default_factory=tuple)

    def variant_map(self) -> dict[str, str]:
        return {item.layer_id: item.variant_id for item in self.assignments}

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "unit_key": self.unit_key,
            "utc_timestamp": self.utc_timestamp,
            "utc_time_bucket": self.utc_time_bucket,
            "assignments": [item.to_dict() for item in self.assignments],
        }
