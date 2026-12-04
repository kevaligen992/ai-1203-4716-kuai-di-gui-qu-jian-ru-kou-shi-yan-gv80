"""Mutex domain cross-talk detector with DAG cycle checks and auto-invalidating cache."""

from __future__ import annotations

from collections import deque
import hashlib
import json
from typing import Sequence

from parcel_locker_ab.locker_layer_registry.contracts import DomainConfig, ExperimentLayer
from parcel_locker_ab.mutex_domain_guard.contracts import (
    DomainTopologyCycleError,
    MutexAuditReport,
    MutexCacheState,
    MutexConflictRecord,
    ResolvedUnitExposure,
)
from parcel_locker_ab.ortho_hash_splitter.contracts import OrthogonalSplitPlan

GUARD_CODE_VERSION = "mutex_guard_v1.2"


class MutexDomainGuardService:
    """Validates domain DAG topology, prevents mutex cross-talk, and manages keyed cache."""

    def __init__(self, code_version: str = GUARD_CODE_VERSION) -> None:
        self.code_version = code_version
        self._cache: dict[str, tuple[tuple[str, ...], dict[str, set[str]], dict[str, str]]] = {}
        self._last_upstream_signature: str | None = None
        self._invalidation_count: int = 0

    def validate_domain_dag(self, domains: Sequence[DomainConfig]) -> tuple[str, ...]:
        """Validate domain parent-child DAG via Kahn topological sort (TRAP-54)."""
        domain_map = {item.domain_id: item for item in domains}
        indegree: dict[str, int] = {item.domain_id: 0 for item in domains}
        children: dict[str, list[str]] = {item.domain_id: [] for item in domains}

        for dom in domains:
            parent = dom.parent_domain_id
            if parent is None:
                continue
            if parent == dom.domain_id:
                raise DomainTopologyCycleError((dom.domain_id, dom.domain_id))
            if parent not in domain_map:
                raise ValueError(
                    f"Domain '{dom.domain_id}' references unknown parent_domain_id '{parent}'"
                )
            children[parent].append(dom.domain_id)
            indegree[dom.domain_id] += 1

        queue = deque(sorted(dom_id for dom_id, deg in indegree.items() if deg == 0))
        order: list[str] = []
        while queue:
            current = queue.popleft()
            order.append(current)
            for child_id in sorted(children[current]):
                indegree[child_id] -= 1
                if indegree[child_id] == 0:
                    queue.append(child_id)

        if len(order) != len(domains):
            remaining = tuple(sorted(dom_id for dom_id, deg in indegree.items() if deg > 0))
            raise DomainTopologyCycleError(remaining)
        return tuple(order)

    def build_cache_key(
        self,
        domains: Sequence[DomainConfig],
        layers: Sequence[ExperimentLayer],
    ) -> tuple[str, str, str]:
        """Compute deterministic cache key combining code version, domain topology, and layer digests."""
        domain_payload = [
            dom.to_dict() for dom in sorted(domains, key=lambda item: item.domain_id)
        ]
        domains_digest = hashlib.sha256(
            json.dumps(domain_payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()

        layer_digests = [
            {"layer_id": layer.layer_id, "version": layer.version, "digest": layer.config_digest()}
            for layer in sorted(layers, key=lambda item: item.layer_id)
        ]
        upstream_layers_digest = hashlib.sha256(
            json.dumps(layer_digests, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()

        composite = f"{self.code_version}|{domains_digest}|{upstream_layers_digest}".encode("utf-8")
        cache_key = hashlib.sha256(composite).hexdigest()
        return cache_key, domains_digest, upstream_layers_digest

    def _get_or_compile_matrix(
        self,
        domains: Sequence[DomainConfig],
        layers: Sequence[ExperimentLayer],
    ) -> tuple[tuple[str, ...], dict[str, set[str]], dict[str, str], MutexCacheState]:
        """Retrieve compiled mutex lookup table or invalidate stale cache on upstream changes."""
        cache_key, domains_digest, upstream_digest = self.build_cache_key(domains, layers)
        if cache_key in self._cache:
            topo_order, mutex_groups, control_map = self._cache[cache_key]
            state = MutexCacheState(
                cache_key=cache_key,
                code_version=self.code_version,
                domains_digest=domains_digest,
                upstream_layers_digest=upstream_digest,
                cache_hit=True,
                invalidation_count=self._invalidation_count,
            )
            return topo_order, mutex_groups, control_map, state

        if self._last_upstream_signature is not None and self._last_upstream_signature != cache_key:
            self._cache.clear()
            self._invalidation_count += 1

        topo_order = self.validate_domain_dag(domains)
        domain_map = {dom.domain_id: dom for dom in domains}
        mutex_groups: dict[str, set[str]] = {}
        control_map: dict[str, str] = {}
        for layer in layers:
            control_map[layer.layer_id] = layer.control_variant_id
            dom = domain_map.get(layer.domain_id)
            if dom is not None and dom.allocation_mode == "mutex":
                mutex_groups.setdefault(dom.domain_id, set()).add(layer.layer_id)

        for dom in domains:
            if dom.allocation_mode == "mutex":
                bucket_set = mutex_groups.setdefault(dom.domain_id, set())
                for declared_layer in dom.layer_ids:
                    bucket_set.add(declared_layer)

        self._cache[cache_key] = (topo_order, mutex_groups, control_map)
        self._last_upstream_signature = cache_key
        state = MutexCacheState(
            cache_key=cache_key,
            code_version=self.code_version,
            domains_digest=domains_digest,
            upstream_layers_digest=upstream_digest,
            cache_hit=False,
            invalidation_count=self._invalidation_count,
        )
        return topo_order, mutex_groups, control_map, state

    def audit_split_plans(
        self,
        plans: Sequence[OrthogonalSplitPlan],
        domains: Sequence[DomainConfig],
        layers: Sequence[ExperimentLayer],
    ) -> MutexAuditReport:
        """Detect mutex domain treatment overlaps and produce sanitized per-unit exposures."""
        topo_order, mutex_groups, control_map, cache_state = self._get_or_compile_matrix(
            domains, layers
        )
        conflicts: list[MutexConflictRecord] = []
        resolved_exposures: list[ResolvedUnitExposure] = []

        for plan in plans:
            effective = {item.layer_id: item.variant_id for item in plan.assignments}
            suppressed_for_unit: list[str] = []

            for dom_id in topo_order:
                dom_layers = mutex_groups.get(dom_id)
                if not dom_layers:
                    continue
                active_treatments = [
                    item
                    for item in plan.assignments
                    if item.layer_id in dom_layers and not item.is_control
                ]
                if len(active_treatments) <= 1:
                    continue

                ordered = sorted(active_treatments, key=lambda item: (item.hash_slot, item.layer_id))
                retained = ordered[0]
                suppressed = ordered[1:]
                suppressed_ids = tuple(item.layer_id for item in suppressed)
                for loser in suppressed:
                    effective[loser.layer_id] = control_map.get(loser.layer_id, "control")
                    suppressed_for_unit.append(loser.layer_id)

                conflicts.append(
                    MutexConflictRecord(
                        unit_key=plan.unit_key,
                        domain_id=dom_id,
                        conflicting_layers=tuple(item.layer_id for item in ordered),
                        conflicting_variants=tuple(item.variant_id for item in ordered),
                        retained_layer_id=retained.layer_id,
                        suppressed_layer_ids=suppressed_ids,
                        reason=(
                            f"Unit '{plan.unit_key}' hit {len(ordered)} treatment variants "
                            f"in mutex domain '{dom_id}'; suppressed {', '.join(suppressed_ids)}"
                        ),
                    )
                )

            resolved_exposures.append(
                ResolvedUnitExposure(
                    unit_key=plan.unit_key,
                    effective_variants=effective,
                    suppressed_layers=tuple(sorted(set(suppressed_for_unit))),
                )
            )

        return MutexAuditReport(
            topological_domains=topo_order,
            total_units_checked=len(plans),
            conflict_count=len(conflicts),
            has_conflict=bool(conflicts),
            conflicts=tuple(conflicts),
            resolved_exposures=tuple(resolved_exposures),
            cache_state=cache_state,
        )

    def cache_entry_count(self) -> int:
        return len(self._cache)
