"""Public contracts for M6 breaker_rollback_ctl."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class BreakerAction(str, Enum):
    """State transition result produced by the circuit-breaker controller."""

    KEEP_ACTIVE = "KEEP_ACTIVE"
    ROLLED_BACK = "ROLLED_BACK"
    ALREADY_ROLLED_BACK = "ALREADY_ROLLED_BACK"
    REJECTED_STALE_VERSION = "REJECTED_STALE_VERSION"
    RESTORED_ACTIVE = "RESTORED_ACTIVE"


class BreakerTriggerCode(str, Enum):
    """Reasons capable of triggering automatic rollback to control variant."""

    SRM_SEVERE = "SRM_SEVERE"
    SRM_ZERO_BUCKET = "SRM_ZERO_BUCKET"
    GUARDRAIL_BREACH = "GUARDRAIL_BREACH"
    GUARDRAIL_OOD_SPIKE = "GUARDRAIL_OOD_SPIKE"
    MUTEX_CROSS_TALK = "MUTEX_CROSS_TALK"
    MANUAL_OVERRIDE = "MANUAL_OVERRIDE"


@dataclass(frozen=True)
class BreakerPolicy:
    """Policy flags controlling which anomalies trip automatic rollback."""

    auto_rollback_on_srm_severe: bool = True
    auto_rollback_on_guardrail_breach: bool = True
    auto_rollback_on_mutex_conflict: bool = True
    cooldown_minutes: int = 30

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> "BreakerPolicy":
        return cls(
            auto_rollback_on_srm_severe=bool(payload.get("auto_rollback_on_srm_severe", True)),
            auto_rollback_on_guardrail_breach=bool(
                payload.get("auto_rollback_on_guardrail_breach", True)
            ),
            auto_rollback_on_mutex_conflict=bool(payload.get("auto_rollback_on_mutex_conflict", True)),
            cooldown_minutes=int(payload.get("cooldown_minutes", 30)),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "auto_rollback_on_srm_severe": self.auto_rollback_on_srm_severe,
            "auto_rollback_on_guardrail_breach": self.auto_rollback_on_guardrail_breach,
            "auto_rollback_on_mutex_conflict": self.auto_rollback_on_mutex_conflict,
            "cooldown_minutes": self.cooldown_minutes,
        }


@dataclass(frozen=True)
class BreakerRollbackResult:
    """Structured execution record of a breaker evaluation or rollback."""

    layer_id: str
    action: BreakerAction
    previous_version: int
    new_version: int
    previous_status: str
    new_status: str
    active_variant_override: str | None
    triggers: tuple[BreakerTriggerCode, ...] = field(default_factory=tuple)
    trigger_details: tuple[str, ...] = field(default_factory=tuple)
    evaluated_at_utc: str = ""
    stale_conflict_message: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "layer_id": self.layer_id,
            "action": self.action.value,
            "previous_version": self.previous_version,
            "new_version": self.new_version,
            "previous_status": self.previous_status,
            "new_status": self.new_status,
            "active_variant_override": self.active_variant_override,
            "triggers": [item.value for item in self.triggers],
            "trigger_details": list(self.trigger_details),
            "evaluated_at_utc": self.evaluated_at_utc,
            "stale_conflict_message": self.stale_conflict_message,
        }
