"""End-to-end orchestration connecting M1..M7 for parcel locker A/B adjudication."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any, Sequence
import uuid

from parcel_locker_ab.breaker_rollback_ctl import (
    BreakerPolicy,
    BreakerRollbackController,
)
from parcel_locker_ab.experiment_decision_log import (
    DecisionExportEnvelope,
    DecisionRecord,
    ExperimentDecisionLogService,
)
from parcel_locker_ab.locker_layer_registry import (
    ExperimentLayer,
    LockerLayerRegistryService,
)
from parcel_locker_ab.mutex_domain_guard import MutexDomainGuardService
from parcel_locker_ab.ortho_hash_splitter import (
    AssignmentRequest,
    OrthoHashSplitterService,
    TimeBucketGranularity,
)
from parcel_locker_ab.pickup_guardrail_eval import (
    GuardrailThresholds,
    PickupGuardrailEvalService,
    PickupMetricEvent,
)
from parcel_locker_ab.settings import RuntimeSettings, load_settings
from parcel_locker_ab.srm_chi_detector import SrmChiDetectorService, SrmThresholds
from parcel_locker_ab.storage import SqliteWalStore, read_json_file


@dataclass(frozen=True)
class BatchAdjudicationOutput:
    """Aggregated result of executing M1..M7 over a pickup experiment batch."""

    batch_id: str
    cutoff_utc: str
    total_requests: int
    mutex_conflict_count: int
    mutex_cache_key: str
    decisions: tuple[DecisionRecord, ...]
    export_envelope: DecisionExportEnvelope | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "cutoff_utc": self.cutoff_utc,
            "total_requests": self.total_requests,
            "mutex_conflict_count": self.mutex_conflict_count,
            "mutex_cache_key": self.mutex_cache_key,
            "decisions": [item.to_dict() for item in self.decisions],
            "export_envelope": None if self.export_envelope is None else self.export_envelope.to_dict(),
        }


class LockerExperimentPipeline:
    """Facade composing M1..M7 services over a shared SQLite WAL database."""

    def __init__(self, settings: RuntimeSettings | None = None) -> None:
        self.settings = settings or load_settings()
        self.settings.ensure_directories()
        self.store = SqliteWalStore(self.settings.db_path)

        thresholds_cfg = self.settings.load_guardrail_thresholds()
        self.registry = LockerLayerRegistryService(self.store)
        self.splitter = OrthoHashSplitterService()
        self.mutex_guard = MutexDomainGuardService()
        self.srm_detector = SrmChiDetectorService(
            SrmThresholds.from_dict(thresholds_cfg.get("srm", {}))
        )
        self.guardrail_eval = PickupGuardrailEvalService(
            GuardrailThresholds.from_dict(thresholds_cfg.get("guardrail", {}))
        )
        self.breaker = BreakerRollbackController(
            registry=self.registry,
            policy=BreakerPolicy.from_dict(thresholds_cfg.get("breaker", {})),
        )
        self.decision_log = ExperimentDecisionLogService(self.store)

    def bootstrap_defaults(self) -> dict[str, int]:
        """Load default domains and experiment layers from configs/layers_policy.json."""
        policy = self.settings.load_layers_policy()
        return self.registry.bootstrap_from_policy(policy)

    def run_batch_payload(
        self,
        payload: dict[str, Any],
        history_payload: dict[str, Any] | None = None,
        export_path: str | Path | None = None,
    ) -> BatchAdjudicationOutput:
        """Execute full split -> mutex -> SRM -> guardrail -> breaker -> ledger workflow."""
        if not self.registry.list_layers():
            self.bootstrap_defaults()

        batch_id = str(payload.get("batch_id") or f"batch_{uuid.uuid4().hex[:8]}")
        cutoff_timestamp = str(payload.get("cutoff_timestamp", "2026-12-03T00:00:00Z"))
        granularity_raw = str(payload.get("granularity", "day"))
        granularity = TimeBucketGranularity(granularity_raw)

        domains = self.registry.list_domains()
        layers = self.registry.list_layers()
        target_layer_ids = set(payload.get("target_layer_ids") or [item.layer_id for item in layers])
        scoped_layers = [item for item in layers if item.layer_id in target_layer_ids]

        requests = [
            AssignmentRequest(
                request_id=str(item["request_id"]),
                recipient_id=str(item["recipient_id"]),
                locker_cabinet_id=str(item["locker_cabinet_id"]),
                station_code=str(item["station_code"]),
                event_timestamp=str(item["event_timestamp"]),
                granularity=granularity,
            )
            for item in payload.get("requests", ())
        ]
        plans = [self.splitter.assign_orthogonal_layers(req, scoped_layers) for req in requests]
        mutex_report = self.mutex_guard.audit_split_plans(plans, domains, scoped_layers)

        raw_history_events: list[dict[str, Any]] = []
        if history_payload is not None:
            raw_history_events.extend(history_payload.get("history_events", ()))
        raw_history_events.extend(payload.get("history_events", ()))
        history_events = [PickupMetricEvent.from_dict(item) for item in raw_history_events]
        eval_events = [
            PickupMetricEvent.from_dict(item) for item in payload.get("pickup_events", ())
        ]
        observed_override = payload.get("observed_exposure_overrides", {})
        stale_versions = payload.get("expected_version_overrides", {})

        decisions: list[DecisionRecord] = []
        for layer in scoped_layers:
            layer_assignments = [
                assignment
                for plan in plans
                for assignment in plan.assignments
                if assignment.layer_id == layer.layer_id
            ]
            if layer.layer_id in observed_override:
                srm_result = self.srm_detector.audit_counts(
                    layer=layer,
                    observed_counts=observed_override[layer.layer_id],
                )
            else:
                srm_result = self.srm_detector.audit_assignments(
                    layer=layer,
                    assignments=layer_assignments,
                )

            guardrail_report = self.guardrail_eval.evaluate_layer_guardrail(
                layer=layer,
                eval_events=eval_events,
                history_events=history_events,
                cutoff_timestamp=cutoff_timestamp,
            )
            expected_ver = stale_versions.get(layer.layer_id, layer.version)
            breaker_result = self.breaker.evaluate_and_apply(
                layer=layer,
                expected_version=int(expected_ver),
                srm_result=srm_result,
                guardrail_report=guardrail_report,
                mutex_report=mutex_report,
                raise_on_stale=False,
            )
            latest_layer: ExperimentLayer = self.registry.get_layer(layer.layer_id) or layer
            decision = self.decision_log.record_decision(
                batch_id=batch_id,
                layer_after=latest_layer,
                srm_result=srm_result,
                guardrail_report=guardrail_report,
                mutex_report=mutex_report,
                breaker_result=breaker_result,
            )
            decisions.append(decision)

        envelope: DecisionExportEnvelope | None = None
        if export_path is not None:
            envelope = self.decision_log.export_decisions_atomic(
                target_path=export_path,
                batch_id=batch_id,
            )

        return BatchAdjudicationOutput(
            batch_id=batch_id,
            cutoff_utc=cutoff_timestamp,
            total_requests=len(requests),
            mutex_conflict_count=mutex_report.conflict_count,
            mutex_cache_key=mutex_report.cache_state.cache_key,
            decisions=tuple(decisions),
            export_envelope=envelope,
        )

    def run_batch_file(
        self,
        batch_file: str | Path,
        history_file: str | Path | None = None,
        export_path: str | Path | None = None,
    ) -> BatchAdjudicationOutput:
        """Load JSON files from disk and execute batch adjudication."""
        payload = read_json_file(batch_file)
        history_payload = read_json_file(history_file) if history_file is not None else None
        return self.run_batch_payload(
            payload=payload,
            history_payload=history_payload,
            export_path=export_path,
        )

    def assign_requests_dicts(
        self,
        raw_requests: Sequence[dict[str, Any]],
        layer_ids: Sequence[str] | None = None,
    ) -> list[dict[str, Any]]:
        """Assign a list of request dictionaries against active or selected layers."""
        if not self.registry.list_layers():
            self.bootstrap_defaults()
        all_layers = self.registry.list_layers()
        if layer_ids:
            wanted = set(layer_ids)
            selected = [item for item in all_layers if item.layer_id in wanted]
        else:
            selected = all_layers

        output: list[dict[str, Any]] = []
        for raw in raw_requests:
            req = AssignmentRequest(
                request_id=str(raw["request_id"]),
                recipient_id=str(raw["recipient_id"]),
                locker_cabinet_id=str(raw["locker_cabinet_id"]),
                station_code=str(raw["station_code"]),
                event_timestamp=str(raw["event_timestamp"]),
                granularity=TimeBucketGranularity(str(raw.get("granularity", "day"))),
            )
            plan = self.splitter.assign_orthogonal_layers(req, selected)
            output.append(plan.to_dict())
        return output
