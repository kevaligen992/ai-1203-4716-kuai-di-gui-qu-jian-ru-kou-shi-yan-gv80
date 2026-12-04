"""Public contracts for M3 mutex_domain_guard."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


class DomainTopologyCycleError(ValueError):
    """Raised when experiment domain inheritance graph contains a cycle (TRAP-54)."""

    def __init__(self, cycle_nodes: tuple[str, ...]) -> None:
        self.cycle_nodes = cycle_nodes
        joined = " -> ".join(cycle_nodes)
        super().__init__(f"Cyclic domain dependency detected: {joined}")


@dataclass(frozen=True)
class MutexConflictRecord:
    """Single cross-talk conflict detected inside a mutex domain."""

    unit_key: str
    domain_id: str
    conflicting_layers: tuple[str, ...]
    conflicting_variants: tuple[str, ...]
    retained_layer_id: str
    suppressed_layer_ids: tuple[str, ...]
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "unit_key": self.unit_key,
            "domain_id": self.domain_id,
            "conflicting_layers": list(self.conflicting_layers),
            "conflicting_variants": list(self.conflicting_variants),
            "retained_layer_id": self.retained_layer_id,
            "suppressed_layer_ids": list(self.suppressed_layer_ids),
            "reason": self.reason,
        }


@dataclass(frozen=True)
class ResolvedUnitExposure:
    """Sanitized layer-to-variant allocation after enforcing mutex isolation."""

    unit_key: str
    effective_variants: dict[str, str]
    suppressed_layers: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "unit_key": self.unit_key,
            "effective_variants": dict(self.effective_variants),
            "suppressed_layers": list(self.suppressed_layers),
        }


@dataclass(frozen=True)
class MutexCacheState:
    """Cache metadata proving automatic invalidation on upstream changes (TRAP-54)."""

    cache_key: str
    code_version: str
    domains_digest: str
    upstream_layers_digest: str
    cache_hit: bool
    invalidation_count: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "cache_key": self.cache_key,
            "code_version": self.code_version,
            "domains_digest": self.domains_digest,
            "upstream_layers_digest": self.upstream_layers_digest,
            "cache_hit": self.cache_hit,
            "invalidation_count": self.invalidation_count,
        }


@dataclass(frozen=True)
class MutexAuditReport:
    """Batch mutex verification result bound to topological order and cache lineage."""

    topological_domains: tuple[str, ...]
    total_units_checked: int
    conflict_count: int
    has_conflict: bool
    conflicts: tuple[MutexConflictRecord, ...]
    resolved_exposures: tuple[ResolvedUnitExposure, ...]
    cache_state: MutexCacheState

    def to_dict(self) -> dict[str, Any]:
        return {
            "topological_domains": list(self.topological_domains),
            "total_units_checked": self.total_units_checked,
            "conflict_count": self.conflict_count,
            "has_conflict": self.has_conflict,
            "conflicts": [item.to_dict() for item in self.conflicts],
            "resolved_exposures": [item.to_dict() for item in self.resolved_exposures],
            "cache_state": self.cache_state.to_dict(),
        }
