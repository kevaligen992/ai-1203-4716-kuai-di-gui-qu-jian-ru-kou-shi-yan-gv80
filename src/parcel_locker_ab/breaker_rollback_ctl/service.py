"""Automatic breaker rollback controller enforcing optimistic version checks."""

from __future__ import annotations

from datetime import datetime, timezone

from parcel_locker_ab.breaker_rollback_ctl.contracts import (
    BreakerAction,
    BreakerPolicy,
    BreakerRollbackResult,
    BreakerTriggerCode,
)
from parcel_locker_ab.locker_layer_registry.contracts import (
    ExperimentLayer,
    LayerMutationRequest,
    LayerStatus,
    StaleVersionConflictError,
    format_utc_timestamp,
)
from parcel_locker_ab.locker_layer_registry.service import LockerLayerRegistryService
from parcel_locker_ab.mutex_domain_guard.contracts import MutexAuditReport
from parcel_locker_ab.pickup_guardrail_eval.contracts import (
    GuardrailEvalReport,
    GuardrailStatus,
)
from parcel_locker_ab.srm_chi_detector.contracts import SrmAuditResult, SrmStatus


class BreakerRollbackController:
    """Evaluates SRM, guardrail, and mutex signals to trigger version-safe rollbacks."""

    def __init__(
        self,
        registry: LockerLayerRegistryService,
        policy: BreakerPolicy | None = None,
    ) -> None:
        self.registry = registry
        self.policy = policy or BreakerPolicy()

    def collect_triggers(
        self,
        layer_id: str,
        srm_result: SrmAuditResult | None = None,
        guardrail_report: GuardrailEvalReport | None = None,
        mutex_report: MutexAuditReport | None = None,
    ) -> tuple[tuple[BreakerTriggerCode, ...], tuple[str, ...]]:
        """Aggregate breaker triggers across M3, M4, and M5 reports for a target layer."""
        codes: list[BreakerTriggerCode] = []
        details: list[str] = []

        if srm_result is not None and self.policy.auto_rollback_on_srm_severe:
            if srm_result.status == SrmStatus.SEVERE_SRM:
                codes.append(BreakerTriggerCode.SRM_SEVERE)
                details.append(f"SRM severe mismatch: {srm_result.summary}")
            elif srm_result.status == SrmStatus.ZERO_BUCKET_ANOMALY:
                codes.append(BreakerTriggerCode.SRM_ZERO_BUCKET)
                details.append(f"SRM zero-exposure bucket anomaly: {srm_result.summary}")

        if guardrail_report is not None and self.policy.auto_rollback_on_guardrail_breach:
            if guardrail_report.status == GuardrailStatus.BREACHED:
                codes.append(BreakerTriggerCode.GUARDRAIL_BREACH)
                details.extend(guardrail_report.breach_reasons)
            elif guardrail_report.status == GuardrailStatus.OOD_REJECTED:
                codes.append(BreakerTriggerCode.GUARDRAIL_OOD_SPIKE)
                details.extend(guardrail_report.breach_reasons)

        if mutex_report is not None and self.policy.auto_rollback_on_mutex_conflict:
            layer_conflicts = [
                item for item in mutex_report.conflicts if layer_id in item.conflicting_layers
            ]
            if layer_conflicts:
                codes.append(BreakerTriggerCode.MUTEX_CROSS_TALK)
                details.append(
                    f"Detected {len(layer_conflicts)} mutex domain cross-talk conflict(s) involving {layer_id}"
                )

        return tuple(codes), tuple(details)

    def evaluate_and_apply(
        self,
        layer: ExperimentLayer,
        expected_version: int | None = None,
        srm_result: SrmAuditResult | None = None,
        guardrail_report: GuardrailEvalReport | None = None,
        mutex_report: MutexAuditReport | None = None,
        raise_on_stale: bool = False,
    ) -> BreakerRollbackResult:
        """Inspect upstream diagnostics and rollback layer to control with optimistic lock (TRAP-26)."""
        now_utc = format_utc_timestamp(datetime.now(timezone.utc))
        target_expected_version = layer.version if expected_version is None else expected_version
        triggers, details = self.collect_triggers(
            layer_id=layer.layer_id,
            srm_result=srm_result,
            guardrail_report=guardrail_report,
            mutex_report=mutex_report,
        )

        if not triggers:
            latest = self.registry.get_layer(layer.layer_id) or layer
            return BreakerRollbackResult(
                layer_id=latest.layer_id,
                action=BreakerAction.KEEP_ACTIVE,
                previous_version=latest.version,
                new_version=latest.version,
                previous_status=latest.status.value,
                new_status=latest.status.value,
                active_variant_override=latest.forced_variant_id,
                triggers=(),
                trigger_details=(),
                evaluated_at_utc=now_utc,
            )

        latest_before = self.registry.get_layer(layer.layer_id)
        if latest_before is None:
            raise KeyError(f"Layer not registered in store: {layer.layer_id}")

        if latest_before.version != target_expected_version:
            conflict_err = StaleVersionConflictError(
                layer_id=layer.layer_id,
                expected_version=target_expected_version,
                actual_version=latest_before.version,
            )
            if raise_on_stale:
                raise conflict_err
            return BreakerRollbackResult(
                layer_id=layer.layer_id,
                action=BreakerAction.REJECTED_STALE_VERSION,
                previous_version=target_expected_version,
                new_version=latest_before.version,
                previous_status=latest_before.status.value,
                new_status=latest_before.status.value,
                active_variant_override=latest_before.forced_variant_id,
                triggers=triggers,
                trigger_details=details,
                evaluated_at_utc=now_utc,
                stale_conflict_message=str(conflict_err),
            )

        if latest_before.status == LayerStatus.ROLLED_BACK:
            return BreakerRollbackResult(
                layer_id=latest_before.layer_id,
                action=BreakerAction.ALREADY_ROLLED_BACK,
                previous_version=latest_before.version,
                new_version=latest_before.version,
                previous_status=latest_before.status.value,
                new_status=latest_before.status.value,
                active_variant_override=latest_before.forced_variant_id or latest_before.control_variant_id,
                triggers=triggers,
                trigger_details=details,
                evaluated_at_utc=now_utc,
            )

        reason_text = "; ".join(details) if details else "Automatic circuit breaker rollback"
        mutation = LayerMutationRequest(
            layer_id=latest_before.layer_id,
            expected_version=target_expected_version,
            status=LayerStatus.ROLLED_BACK,
            forced_variant_id=latest_before.control_variant_id,
            rollback_reason=reason_text,
        )
        try:
            updated = self.registry.update_layer(mutation)
        except StaleVersionConflictError as exc:
            if raise_on_stale:
                raise
            current = self.registry.get_layer(layer.layer_id) or latest_before
            return BreakerRollbackResult(
                layer_id=layer.layer_id,
                action=BreakerAction.REJECTED_STALE_VERSION,
                previous_version=target_expected_version,
                new_version=current.version,
                previous_status=current.status.value,
                new_status=current.status.value,
                active_variant_override=current.forced_variant_id,
                triggers=triggers,
                trigger_details=details,
                evaluated_at_utc=now_utc,
                stale_conflict_message=str(exc),
            )

        return BreakerRollbackResult(
            layer_id=updated.layer_id,
            action=BreakerAction.ROLLED_BACK,
            previous_version=latest_before.version,
            new_version=updated.version,
            previous_status=latest_before.status.value,
            new_status=updated.status.value,
            active_variant_override=updated.forced_variant_id,
            triggers=triggers,
            trigger_details=details,
            evaluated_at_utc=now_utc,
        )

    def manual_rollback(
        self,
        layer_id: str,
        expected_version: int,
        reason: str,
    ) -> BreakerRollbackResult:
        """Trigger an explicit operator rollback guarded by optimistic locking."""
        now_utc = format_utc_timestamp(datetime.now(timezone.utc))
        current = self.registry.get_layer(layer_id)
        if current is None:
            raise KeyError(f"Layer not found: {layer_id}")
        mutation = LayerMutationRequest(
            layer_id=layer_id,
            expected_version=expected_version,
            status=LayerStatus.ROLLED_BACK,
            forced_variant_id=current.control_variant_id,
            rollback_reason=reason,
        )
        updated = self.registry.update_layer(mutation)
        return BreakerRollbackResult(
            layer_id=updated.layer_id,
            action=BreakerAction.ROLLED_BACK,
            previous_version=current.version,
            new_version=updated.version,
            previous_status=current.status.value,
            new_status=updated.status.value,
            active_variant_override=updated.forced_variant_id,
            triggers=(BreakerTriggerCode.MANUAL_OVERRIDE,),
            trigger_details=(reason,),
            evaluated_at_utc=now_utc,
        )

    def restore_layer(
        self,
        layer_id: str,
        expected_version: int,
        new_hash_salt: str | None = None,
    ) -> BreakerRollbackResult:
        """Restore a rolled-back layer to ACTIVE status with version increment."""
        now_utc = format_utc_timestamp(datetime.now(timezone.utc))
        current = self.registry.get_layer(layer_id)
        if current is None:
            raise KeyError(f"Layer not found: {layer_id}")
        mutation = LayerMutationRequest(
            layer_id=layer_id,
            expected_version=expected_version,
            hash_salt=new_hash_salt,
            status=LayerStatus.ACTIVE,
            clear_forced_variant=True,
            rollback_reason="",
        )
        updated = self.registry.update_layer(mutation)
        return BreakerRollbackResult(
            layer_id=updated.layer_id,
            action=BreakerAction.RESTORED_ACTIVE,
            previous_version=current.version,
            new_version=updated.version,
            previous_status=current.status.value,
            new_status=updated.status.value,
            active_variant_override=None,
            triggers=(),
            trigger_details=("Restored layer to ACTIVE",),
            evaluated_at_utc=now_utc,
        )
