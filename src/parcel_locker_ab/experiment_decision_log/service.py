"""SQLite WAL experiment decision ledger and atomic JSON exporter."""

from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
from typing import Any
import uuid

from parcel_locker_ab.breaker_rollback_ctl.contracts import (
    BreakerAction,
    BreakerRollbackResult,
)
from parcel_locker_ab.experiment_decision_log.contracts import (
    DecisionExportEnvelope,
    DecisionRecord,
    DecisionVerdict,
)
from parcel_locker_ab.exposure_reconciliation_ledger.contracts import (
    LayerExposureReconciliation,
    ReconciliationVerdict,
)
from parcel_locker_ab.locker_layer_registry.contracts import (
    ExperimentLayer,
    format_utc_timestamp,
)
from parcel_locker_ab.mutex_domain_guard.contracts import MutexAuditReport
from parcel_locker_ab.pickup_guardrail_eval.contracts import (
    GuardrailEvalReport,
    GuardrailStatus,
)
from parcel_locker_ab.srm_chi_detector.contracts import SrmAuditResult, SrmStatus
from parcel_locker_ab.storage import SqliteWalStore, atomic_write_json


class ExperimentDecisionLogService:
    """Records version-bound experiment verdicts in SQLite WAL and exports atomic JSON."""

    def __init__(self, store: SqliteWalStore) -> None:
        self.store = store
        self._init_schema()

    def _init_schema(self) -> None:
        with self.store.transaction() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS experiment_decisions (
                    decision_id TEXT PRIMARY KEY,
                    batch_id TEXT NOT NULL,
                    layer_id TEXT NOT NULL,
                    layer_version_before INTEGER NOT NULL,
                    layer_version_after INTEGER NOT NULL,
                    config_digest TEXT NOT NULL,
                    verdict TEXT NOT NULL,
                    breaker_action TEXT NOT NULL,
                    srm_status TEXT NOT NULL,
                    guardrail_status TEXT NOT NULL,
                    mutex_conflict_count INTEGER NOT NULL,
                    ood_rejected_count INTEGER NOT NULL,
                    created_at_utc TEXT NOT NULL,
                    summary TEXT NOT NULL,
                    evidence_json TEXT NOT NULL
                );
                """
            )
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_decisions_layer_created
                ON experiment_decisions (layer_id, created_at_utc DESC);
                """
            )

    @staticmethod
    def derive_verdict(
        srm_result: SrmAuditResult,
        guardrail_report: GuardrailEvalReport,
        breaker_result: BreakerRollbackResult,
        reconciliation: LayerExposureReconciliation | None = None,
    ) -> DecisionVerdict:
        """Map breaker, SRM, guardrail, and M8 reconciliation states into a verdict."""
        if breaker_result.action == BreakerAction.REJECTED_STALE_VERSION:
            return DecisionVerdict.CONFLICT_RETRY_REQUIRED
        if breaker_result.action in {
            BreakerAction.ROLLED_BACK,
            BreakerAction.ALREADY_ROLLED_BACK,
        }:
            return DecisionVerdict.HOLD_AND_ROLLBACK
        if reconciliation is not None and reconciliation.verdict in {
            ReconciliationVerdict.PENDING_YIELD_DEFER,
            ReconciliationVerdict.TOTAL_MISMATCH_DEFER,
            ReconciliationVerdict.EMPTY_LEDGER_DEFER,
        }:
            # Evidence is incomplete (late yield credential / missing receipts):
            # no SRM claim is publishable yet, so the duty officer gets a defer.
            return DecisionVerdict.DEFER_PENDING_EVIDENCE
        if srm_result.status in {SrmStatus.EMPTY_EXPOSURE, SrmStatus.INSUFFICIENT_SAMPLE}:
            return DecisionVerdict.DEFER_INSUFFICIENT_DATA
        if guardrail_report.status == GuardrailStatus.EMPTY_WINDOW:
            return DecisionVerdict.DEFER_INSUFFICIENT_DATA
        return DecisionVerdict.CONTINUE_EXPERIMENT

    def record_decision(
        self,
        batch_id: str,
        layer_after: ExperimentLayer,
        srm_result: SrmAuditResult,
        guardrail_report: GuardrailEvalReport,
        mutex_report: MutexAuditReport,
        breaker_result: BreakerRollbackResult,
        decision_id: str | None = None,
        reconciliation: LayerExposureReconciliation | None = None,
    ) -> DecisionRecord:
        """Persist a decision bound to layer version, config digest, and breaker outcome."""
        verdict = self.derive_verdict(
            srm_result=srm_result,
            guardrail_report=guardrail_report,
            breaker_result=breaker_result,
            reconciliation=reconciliation,
        )
        created_utc = format_utc_timestamp(datetime.now(timezone.utc))
        assigned_id = decision_id or f"dec_{uuid.uuid4().hex[:12]}"

        layer_conflicts = [
            item for item in mutex_report.conflicts if layer_after.layer_id in item.conflicting_layers
        ]
        summary = (
            f"Layer {layer_after.layer_id} v{breaker_result.previous_version}->v{breaker_result.new_version} "
            f"verdict={verdict.value} breaker={breaker_result.action.value} "
            f"srm={srm_result.status.value} guardrail={guardrail_report.status.value}"
        )
        evidence: dict[str, Any] = {
            "srm": srm_result.to_dict(),
            "guardrail": guardrail_report.to_dict(),
            "mutex_cache": mutex_report.cache_state.to_dict(),
            "mutex_conflicts_for_layer": [item.to_dict() for item in layer_conflicts],
            "breaker": breaker_result.to_dict(),
        }
        if reconciliation is not None:
            evidence["exposure_reconciliation"] = reconciliation.to_dict()
        record = DecisionRecord(
            decision_id=assigned_id,
            batch_id=batch_id,
            layer_id=layer_after.layer_id,
            layer_version_before=breaker_result.previous_version,
            layer_version_after=breaker_result.new_version,
            config_digest=layer_after.config_digest(),
            verdict=verdict,
            breaker_action=breaker_result.action.value,
            srm_status=srm_result.status.value,
            guardrail_status=guardrail_report.status.value,
            mutex_conflict_count=len(layer_conflicts),
            ood_rejected_count=guardrail_report.calibration.ood_rejected_count,
            created_at_utc=created_utc,
            summary=summary,
            evidence=evidence,
        )

        with self.store.transaction() as conn:
            conn.execute(
                """
                INSERT INTO experiment_decisions (
                    decision_id, batch_id, layer_id,
                    layer_version_before, layer_version_after, config_digest,
                    verdict, breaker_action, srm_status, guardrail_status,
                    mutex_conflict_count, ood_rejected_count,
                    created_at_utc, summary, evidence_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    record.decision_id,
                    record.batch_id,
                    record.layer_id,
                    record.layer_version_before,
                    record.layer_version_after,
                    record.config_digest,
                    record.verdict.value,
                    record.breaker_action,
                    record.srm_status,
                    record.guardrail_status,
                    record.mutex_conflict_count,
                    record.ood_rejected_count,
                    record.created_at_utc,
                    record.summary,
                    json.dumps(record.evidence, ensure_ascii=False, sort_keys=True),
                ),
            )
        return record

    def get_decision(self, decision_id: str) -> DecisionRecord | None:
        with self.store.connect() as conn:
            row = conn.execute(
                "SELECT * FROM experiment_decisions WHERE decision_id = ?;",
                (decision_id,),
            ).fetchone()
        return self._row_to_record(row) if row is not None else None

    def list_decisions(
        self,
        layer_id: str | None = None,
        batch_id: str | None = None,
        limit: int = 50,
    ) -> list[DecisionRecord]:
        clauses: list[str] = []
        params: list[Any] = []
        if layer_id:
            clauses.append("layer_id = ?")
            params.append(layer_id)
        if batch_id:
            clauses.append("batch_id = ?")
            params.append(batch_id)
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(max(1, min(limit, 500)))
        with self.store.connect() as conn:
            rows = conn.execute(
                f"""
                SELECT * FROM experiment_decisions
                {where_sql}
                ORDER BY created_at_utc DESC, decision_id DESC
                LIMIT ?;
                """,
                tuple(params),
            ).fetchall()
        return [self._row_to_record(row) for row in rows]

    def summarize_verdicts(self) -> dict[str, int]:
        """Return counts grouped by DecisionVerdict."""
        with self.store.connect() as conn:
            rows = conn.execute(
                "SELECT verdict, COUNT(*) AS cnt FROM experiment_decisions GROUP BY verdict;"
            ).fetchall()
        return {str(row["verdict"]): int(row["cnt"]) for row in rows}

    def export_decisions_atomic(
        self,
        target_path: str | Path,
        layer_id: str | None = None,
        batch_id: str | None = None,
        limit: int = 200,
    ) -> DecisionExportEnvelope:
        """Atomically write selected decision ledger records to a checksummed JSON file."""
        records = tuple(self.list_decisions(layer_id=layer_id, batch_id=batch_id, limit=limit))
        exported_at = format_utc_timestamp(datetime.now(timezone.utc))
        serialized_records = [item.to_dict() for item in records]
        canonical = json.dumps(serialized_records, sort_keys=True, separators=(",", ":")).encode("utf-8")
        checksum = hashlib.sha256(canonical).hexdigest()

        resolved = Path(target_path).resolve()
        document = {
            "schema": "parcel_locker_ab.decision_export.v1",
            "exported_at_utc": exported_at,
            "record_count": len(records),
            "sha256_checksum": checksum,
            "records": serialized_records,
        }
        atomic_write_json(resolved, document)
        return DecisionExportEnvelope(
            export_path=str(resolved),
            exported_at_utc=exported_at,
            record_count=len(records),
            sha256_checksum=checksum,
            records=records,
        )

    @staticmethod
    def _row_to_record(row: Any) -> DecisionRecord:
        return DecisionRecord(
            decision_id=str(row["decision_id"]),
            batch_id=str(row["batch_id"]),
            layer_id=str(row["layer_id"]),
            layer_version_before=int(row["layer_version_before"]),
            layer_version_after=int(row["layer_version_after"]),
            config_digest=str(row["config_digest"]),
            verdict=DecisionVerdict(str(row["verdict"])),
            breaker_action=str(row["breaker_action"]),
            srm_status=str(row["srm_status"]),
            guardrail_status=str(row["guardrail_status"]),
            mutex_conflict_count=int(row["mutex_conflict_count"]),
            ood_rejected_count=int(row["ood_rejected_count"]),
            created_at_utc=str(row["created_at_utc"]),
            summary=str(row["summary"]),
            evidence=json.loads(str(row["evidence_json"])),
        )
