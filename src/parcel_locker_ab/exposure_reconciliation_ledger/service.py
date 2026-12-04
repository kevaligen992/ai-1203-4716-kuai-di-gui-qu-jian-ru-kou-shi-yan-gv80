"""M8 service: version-pinned exposure receipts, late yield credentials, SRM reconciliation.

The ledger is the durable bridge between the online mutex arbitration (M3)
and the offline SRM audit (M4). It guarantees three invariants:

TRAP-63 — receipt idempotency: ``(request_id, layer_id, layer_version,
config_digest)`` hashes into the primary key, so a retried request whose
receipt was lost collapses onto the original row and can never be counted
twice, while a retry that crosses a config swap lands in a new generation.

TRAP-62 — single-generation rule binding: every receipt and yield credential
carries its own ``layer_version`` + ``config_digest``; reconciliation groups
by that generation, so one exposure can never mix old and new rules.

TRAP-61 — late yield credentials: mutex yields are booked as PENDING
credentials. Until they are confirmed, the cabinet total is still balanced
(the forced baseline exposure is already on the receipt), but the SRM
conclusion is withheld because ordinary baseline-ratio math would read the
yield-driven baseline inflation as a false mismatch.
"""

from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
from typing import Any, Mapping, Sequence
import uuid

from parcel_locker_ab.exposure_reconciliation_ledger.contracts import (
    CONCLUSION_EXPOSURE_TOTAL_MISMATCH,
    CONCLUSION_EXPOSURE_TOTALS_RECONCILED,
    CONCLUSION_SRM_HEALTHY,
    CONCLUSION_SRM_INCONCLUSIVE_LOW_VOLUME,
    CONCLUSION_SRM_MISMATCH,
    CONCLUSION_SRM_WITHHELD_EMPTY_LEDGER,
    CONCLUSION_SRM_WITHHELD_PENDING_YIELD,
    CONCLUSION_SRM_WITHHELD_TOTAL_MISMATCH,
    ExposureReceipt,
    ExposureReconciliationReport,
    LayerExposureReconciliation,
    ReconciliationVerdict,
    YieldCredential,
    YieldCredentialStatus,
)
from parcel_locker_ab.locker_layer_registry.contracts import (
    ExperimentLayer,
    format_utc_timestamp,
)
from parcel_locker_ab.srm_chi_detector.contracts import SrmAuditResult, SrmStatus
from parcel_locker_ab.srm_chi_detector.service import SrmChiDetectorService
from parcel_locker_ab.storage import SqliteWalStore


def build_idempotency_key(
    request_id: str,
    layer_id: str,
    layer_version: int,
    config_digest: str,
) -> str:
    """Deterministic primary key pinning one exposure to one rule generation (TRAP-62/63)."""
    material = "|".join(
        (
            "exposure_receipt",
            str(request_id),
            str(layer_id),
            str(int(layer_version)),
            str(config_digest),
        )
    ).encode("utf-8")
    return hashlib.sha256(material).hexdigest()


def build_conflict_fingerprint(
    unit_key: str,
    domain_id: str,
    request_id: str,
    yielded_layer_id: str,
    retained_layer_id: str,
) -> str:
    """Deterministic fingerprint so one mutex conflict yields exactly one credential."""
    material = "|".join(
        (
            "yield_credential",
            str(unit_key),
            str(domain_id),
            str(request_id),
            str(yielded_layer_id),
            str(retained_layer_id),
        )
    ).encode("utf-8")
    return hashlib.sha256(material).hexdigest()


class ExposureReconciliationLedgerService:
    """SQLite WAL ledger enforcing exactly-once exposure accounting and SRM gating."""

    def __init__(self, store: SqliteWalStore, srm_detector: SrmChiDetectorService) -> None:
        self.store = store
        self.srm_detector = srm_detector
        self._init_schema()

    def _init_schema(self) -> None:
        with self.store.transaction() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS exposure_receipts (
                    idempotency_key TEXT PRIMARY KEY,
                    request_id TEXT NOT NULL,
                    unit_key TEXT NOT NULL,
                    layer_id TEXT NOT NULL,
                    domain_id TEXT NOT NULL,
                    layer_version INTEGER NOT NULL,
                    config_digest TEXT NOT NULL,
                    assigned_variant_id TEXT NOT NULL,
                    effective_variant_id TEXT NOT NULL,
                    is_control INTEGER NOT NULL,
                    exposure_reason TEXT NOT NULL,
                    utc_time_bucket TEXT NOT NULL,
                    created_at_utc TEXT NOT NULL
                );
                """
            )
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_receipts_layer_version
                ON exposure_receipts (layer_id, layer_version);
                """
            )
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_receipts_request
                ON exposure_receipts (request_id);
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS yield_credentials (
                    credential_id TEXT PRIMARY KEY,
                    unit_key TEXT NOT NULL,
                    domain_id TEXT NOT NULL,
                    request_id TEXT NOT NULL,
                    retained_layer_id TEXT NOT NULL,
                    yielded_layer_id TEXT NOT NULL,
                    yielded_layer_version INTEGER NOT NULL,
                    yielded_config_digest TEXT NOT NULL,
                    yielded_to_variant TEXT NOT NULL,
                    conflict_fingerprint TEXT NOT NULL,
                    status TEXT NOT NULL,
                    created_at_utc TEXT NOT NULL,
                    confirmed_at_utc TEXT,
                    evidence_json TEXT NOT NULL
                );
                """
            )
            conn.execute(
                """
                CREATE UNIQUE INDEX IF NOT EXISTS uq_cred_layer_request
                ON yield_credentials (yielded_layer_id, yielded_layer_version, request_id);
                """
            )
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_cred_yielded_layer
                ON yield_credentials (yielded_layer_id, yielded_layer_version);
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS reconciliation_audits (
                    audit_id TEXT PRIMARY KEY,
                    batch_id TEXT NOT NULL,
                    created_at_utc TEXT NOT NULL,
                    report_json TEXT NOT NULL
                );
                """
            )

    # ------------------------------------------------------------------ receipts
    def record_exposure_receipt(
        self,
        request_id: str,
        unit_key: str,
        layer: ExperimentLayer,
        assigned_variant_id: str,
        effective_variant_id: str,
        is_control: bool,
        exposure_reason: str,
        utc_time_bucket: str,
    ) -> tuple[ExposureReceipt, bool]:
        """Insert an exposure receipt idempotently (TRAP-63).

        Returns ``(receipt, inserted)``; a repeated request under the same
        layer generation returns the stored receipt with ``inserted=False``
        and never increments exposure counts.
        """
        key = build_idempotency_key(request_id, layer.layer_id, layer.version, layer.config_digest())
        created_utc = format_utc_timestamp(datetime.now(timezone.utc))
        receipt = ExposureReceipt(
            idempotency_key=key,
            request_id=request_id,
            unit_key=unit_key,
            layer_id=layer.layer_id,
            domain_id=layer.domain_id,
            layer_version=layer.version,
            config_digest=layer.config_digest(),
            assigned_variant_id=assigned_variant_id,
            effective_variant_id=effective_variant_id,
            is_control=is_control,
            exposure_reason=exposure_reason,
            utc_time_bucket=utc_time_bucket,
            created_at_utc=created_utc,
        )
        with self.store.transaction() as conn:
            existing = conn.execute(
                "SELECT idempotency_key FROM exposure_receipts WHERE idempotency_key = ?;",
                (key,),
            ).fetchone()
            if existing is not None:
                stored = conn.execute(
                    "SELECT * FROM exposure_receipts WHERE idempotency_key = ?;",
                    (key,),
                ).fetchone()
                return self._row_to_receipt(stored), False
            conn.execute(
                """
                INSERT INTO exposure_receipts (
                    idempotency_key, request_id, unit_key, layer_id, domain_id,
                    layer_version, config_digest, assigned_variant_id,
                    effective_variant_id, is_control, exposure_reason,
                    utc_time_bucket, created_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    receipt.idempotency_key,
                    receipt.request_id,
                    receipt.unit_key,
                    receipt.layer_id,
                    receipt.domain_id,
                    receipt.layer_version,
                    receipt.config_digest,
                    receipt.assigned_variant_id,
                    receipt.effective_variant_id,
                    1 if receipt.is_control else 0,
                    receipt.exposure_reason,
                    receipt.utc_time_bucket,
                    receipt.created_at_utc,
                ),
            )
        return receipt, True

    def list_receipts(
        self,
        layer_id: str,
        layer_version: int | None = None,
    ) -> list[ExposureReceipt]:
        with self.store.connect() as conn:
            if layer_version is None:
                rows = conn.execute(
                    "SELECT * FROM exposure_receipts WHERE layer_id = ? ORDER BY created_at_utc ASC;",
                    (layer_id,),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT * FROM exposure_receipts
                    WHERE layer_id = ? AND layer_version = ?
                    ORDER BY created_at_utc ASC;
                    """,
                    (layer_id, layer_version),
                ).fetchall()
        return [self._row_to_receipt(row) for row in rows]

    # ------------------------------------------------------------- yield credits
    def register_yield_credential(
        self,
        unit_key: str,
        domain_id: str,
        request_id: str,
        retained_layer_id: str,
        yielded_layer: ExperimentLayer,
        yielded_to_variant: str,
        evidence: Mapping[str, Any] | None = None,
    ) -> tuple[YieldCredential, bool]:
        """Book a PENDING mutex-yield credential; re-registering a conflict is a no-op."""
        fingerprint = build_conflict_fingerprint(
            unit_key=unit_key,
            domain_id=domain_id,
            request_id=request_id,
            yielded_layer_id=yielded_layer.layer_id,
            retained_layer_id=retained_layer_id,
        )
        created_utc = format_utc_timestamp(datetime.now(timezone.utc))
        credential = YieldCredential(
            credential_id=fingerprint,
            unit_key=unit_key,
            domain_id=domain_id,
            request_id=request_id,
            retained_layer_id=retained_layer_id,
            yielded_layer_id=yielded_layer.layer_id,
            yielded_layer_version=yielded_layer.version,
            yielded_config_digest=yielded_layer.config_digest(),
            yielded_to_variant=yielded_to_variant,
            conflict_fingerprint=fingerprint,
            status=YieldCredentialStatus.PENDING,
            created_at_utc=created_utc,
            confirmed_at_utc=None,
            evidence=dict(evidence or {}),
        )
        with self.store.transaction() as conn:
            existing = conn.execute(
                "SELECT credential_id FROM yield_credentials WHERE credential_id = ?;",
                (fingerprint,),
            ).fetchone()
            if existing is not None:
                row = conn.execute(
                    "SELECT * FROM yield_credentials WHERE credential_id = ?;",
                    (fingerprint,),
                ).fetchone()
                return self._row_to_credential(row), False
            conn.execute(
                """
                INSERT INTO yield_credentials (
                    credential_id, unit_key, domain_id, request_id,
                    retained_layer_id, yielded_layer_id, yielded_layer_version,
                    yielded_config_digest, yielded_to_variant, conflict_fingerprint,
                    status, created_at_utc, confirmed_at_utc, evidence_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    credential.credential_id,
                    credential.unit_key,
                    credential.domain_id,
                    credential.request_id,
                    credential.retained_layer_id,
                    credential.yielded_layer_id,
                    credential.yielded_layer_version,
                    credential.yielded_config_digest,
                    credential.yielded_to_variant,
                    credential.conflict_fingerprint,
                    credential.status.value,
                    credential.created_at_utc,
                    None,
                    json.dumps(credential.evidence, ensure_ascii=False, sort_keys=True),
                ),
            )
        return credential, True

    def confirm_yield_credential(
        self,
        credential_id: str,
        evidence: Mapping[str, Any] | None = None,
    ) -> YieldCredential:
        """Flip a late-arriving credential to CONFIRMED (idempotent)."""
        confirmed_utc = format_utc_timestamp(datetime.now(timezone.utc))
        with self.store.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM yield_credentials WHERE credential_id = ?;",
                (credential_id,),
            ).fetchone()
            if row is None:
                raise KeyError(f"Yield credential not found: {credential_id}")
            current = self._row_to_credential(row)
            if current.status == YieldCredentialStatus.CONFIRMED:
                return current
            merged_evidence = dict(current.evidence)
            if evidence:
                merged_evidence.update(dict(evidence))
            conn.execute(
                """
                UPDATE yield_credentials
                SET status = ?, confirmed_at_utc = ?, evidence_json = ?
                WHERE credential_id = ?;
                """,
                (
                    YieldCredentialStatus.CONFIRMED.value,
                    confirmed_utc,
                    json.dumps(merged_evidence, ensure_ascii=False, sort_keys=True),
                    credential_id,
                ),
            )
            updated = conn.execute(
                "SELECT * FROM yield_credentials WHERE credential_id = ?;",
                (credential_id,),
            ).fetchone()
        return self._row_to_credential(updated)

    def list_yield_credentials(
        self,
        layer_id: str | None = None,
        layer_version: int | None = None,
        status: YieldCredentialStatus | None = None,
    ) -> list[YieldCredential]:
        clauses: list[str] = []
        params: list[Any] = []
        if layer_id is not None:
            clauses.append("yielded_layer_id = ?")
            params.append(layer_id)
        if layer_version is not None:
            clauses.append("yielded_layer_version = ?")
            params.append(layer_version)
        if status is not None:
            clauses.append("status = ?")
            params.append(status.value)
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self.store.connect() as conn:
            rows = conn.execute(
                f"SELECT * FROM yield_credentials {where_sql} ORDER BY created_at_utc ASC;",
                tuple(params),
            ).fetchall()
        return [self._row_to_credential(row) for row in rows]

    def get_yield_credential(self, credential_id: str) -> YieldCredential | None:
        with self.store.connect() as conn:
            row = conn.execute(
                "SELECT * FROM yield_credentials WHERE credential_id = ?;",
                (credential_id,),
            ).fetchone()
        return self._row_to_credential(row) if row is not None else None

    # ------------------------------------------------------------- reconciliation
    def reconcile_layer(
        self,
        layer: ExperimentLayer,
        expected_total_exposures: int | None = None,
    ) -> LayerExposureReconciliation:
        """Adjudicate one layer generation and state which conclusions are publishable."""
        receipts = self.list_receipts(layer.layer_id, layer.version)
        credentials = self.list_yield_credentials(layer.layer_id, layer.version)
        pending = [item for item in credentials if item.status == YieldCredentialStatus.PENDING]
        confirmed = [item for item in credentials if item.status == YieldCredentialStatus.CONFIRMED]

        effective_counts: dict[str, int] = {}
        for receipt in receipts:
            effective_counts[receipt.effective_variant_id] = (
                effective_counts.get(receipt.effective_variant_id, 0) + 1
            )
        total_unique = len(receipts)

        # Provisional audit: ordinary baseline math over every effective exposure.
        # This is exactly the "照普通基线计算" view that can false-positive while
        # yield evidence is still missing (TRAP-61).
        naive_srm = self.srm_detector.audit_counts(
            layer=layer,
            observed_counts=effective_counts,
        )

        conclusions: list[str] = []
        blocking: list[str] = []
        adjusted_srm: SrmAuditResult | None = None
        deferred_srm: SrmAuditResult | None = None

        if total_unique == 0:
            verdict = ReconciliationVerdict.EMPTY_LEDGER_DEFER
            blocking.append("No exposure receipts recorded for this layer generation.")
            conclusions.append(CONCLUSION_SRM_WITHHELD_EMPTY_LEDGER)
            deferred_srm = naive_srm
        elif expected_total_exposures is not None and total_unique != expected_total_exposures:
            verdict = ReconciliationVerdict.TOTAL_MISMATCH_DEFER
            blocking.append(
                f"Cabinet exposure total mismatch: ledger={total_unique} "
                f"expected={expected_total_exposures}; SRM withheld until reconciled."
            )
            conclusions.extend(
                [
                    CONCLUSION_EXPOSURE_TOTAL_MISMATCH,
                    CONCLUSION_SRM_WITHHELD_TOTAL_MISMATCH,
                ]
            )
            deferred_srm = naive_srm
        elif pending:
            verdict = ReconciliationVerdict.PENDING_YIELD_DEFER
            blocking.append(
                f"{len(pending)} mutex-yield credential(s) still PENDING; "
                "baseline inflation is not yet evidenced, SRM conclusion withheld."
            )
            conclusions.extend(
                [
                    CONCLUSION_EXPOSURE_TOTALS_RECONCILED,
                    CONCLUSION_SRM_WITHHELD_PENDING_YIELD,
                ]
            )
            deferred_srm = naive_srm
        else:
            # All yields evidenced (or none): audit the genuinely randomized pool.
            pool_counts: dict[str, int] = {}
            for receipt in receipts:
                if receipt.exposure_reason == "MUTEX_YIELD_CONTROL":
                    continue
                pool_counts[receipt.effective_variant_id] = (
                    pool_counts.get(receipt.effective_variant_id, 0) + 1
                )
            adjusted_srm = self.srm_detector.audit_counts(
                layer=layer,
                observed_counts=pool_counts,
            )
            conclusions.append(CONCLUSION_EXPOSURE_TOTALS_RECONCILED)
            if adjusted_srm.status in {SrmStatus.SEVERE_SRM, SrmStatus.ZERO_BUCKET_ANOMALY}:
                verdict = ReconciliationVerdict.SRM_MISMATCH_PUBLISHABLE
                conclusions.append(CONCLUSION_SRM_MISMATCH)
            elif adjusted_srm.status in {SrmStatus.EMPTY_EXPOSURE, SrmStatus.INSUFFICIENT_SAMPLE}:
                verdict = ReconciliationVerdict.HEALTHY_PUBLISHABLE
                conclusions.append(CONCLUSION_SRM_INCONCLUSIVE_LOW_VOLUME)
            else:
                verdict = ReconciliationVerdict.HEALTHY_PUBLISHABLE
                conclusions.append(CONCLUSION_SRM_HEALTHY)

        return LayerExposureReconciliation(
            layer_id=layer.layer_id,
            layer_version=layer.version,
            config_digest=layer.config_digest(),
            verdict=verdict,
            expected_total_exposures=expected_total_exposures,
            total_unique_exposures=total_unique,
            totals_balanced=(
                expected_total_exposures is None or total_unique == expected_total_exposures
            ),
            effective_variant_counts=effective_counts,
            confirmed_yield_count=len(confirmed),
            pending_yield_count=len(pending),
            randomized_pool_size=total_unique - len(confirmed) - len(pending),
            publishable_conclusions=tuple(conclusions),
            blocking_reasons=tuple(blocking),
            adjusted_srm=adjusted_srm,
            provisional_naive_srm=naive_srm,
            deferred_srm_result=deferred_srm,
        )

    def persist_audit_report(self, report: ExposureReconciliationReport) -> None:
        """Persist a fully assembled reconciliation audit into the WAL ledger."""
        with self.store.transaction() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO reconciliation_audits
                    (audit_id, batch_id, created_at_utc, report_json)
                VALUES (?, ?, ?, ?);
                """,
                (
                    report.audit_id,
                    report.batch_id,
                    report.created_at_utc,
                    json.dumps(report.to_dict(), ensure_ascii=False, sort_keys=True),
                ),
            )

    def run_reconciliation_audit(
        self,
        batch_id: str,
        layers: Sequence[ExperimentLayer],
        expected_total_by_layer: Mapping[str, int] | None = None,
    ) -> ExposureReconciliationReport:
        """Reconcile every layer generation and persist the audit in the WAL ledger."""
        expected_total_by_layer = expected_total_by_layer or {}
        layer_results = tuple(
            self.reconcile_layer(
                layer=layer,
                expected_total_exposures=expected_total_by_layer.get(layer.layer_id),
            )
            for layer in layers
        )
        created_utc = format_utc_timestamp(datetime.now(timezone.utc))
        report = ExposureReconciliationReport(
            audit_id=f"audit_{uuid.uuid4().hex[:12]}",
            batch_id=batch_id,
            created_at_utc=created_utc,
            layers=layer_results,
        )
        self.persist_audit_report(report)
        return report

    def list_audits(self, batch_id: str | None = None) -> list[dict[str, Any]]:
        with self.store.connect() as conn:
            if batch_id is None:
                rows = conn.execute(
                    "SELECT audit_id, batch_id, created_at_utc FROM reconciliation_audits "
                    "ORDER BY created_at_utc DESC;"
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT audit_id, batch_id, created_at_utc FROM reconciliation_audits "
                    "WHERE batch_id = ? ORDER BY created_at_utc DESC;",
                    (batch_id,),
                ).fetchall()
        return [
            {
                "audit_id": str(row["audit_id"]),
                "batch_id": str(row["batch_id"]),
                "created_at_utc": str(row["created_at_utc"]),
            }
            for row in rows
        ]

    @staticmethod
    def _row_to_receipt(row: Any) -> ExposureReceipt:
        return ExposureReceipt(
            idempotency_key=str(row["idempotency_key"]),
            request_id=str(row["request_id"]),
            unit_key=str(row["unit_key"]),
            layer_id=str(row["layer_id"]),
            domain_id=str(row["domain_id"]),
            layer_version=int(row["layer_version"]),
            config_digest=str(row["config_digest"]),
            assigned_variant_id=str(row["assigned_variant_id"]),
            effective_variant_id=str(row["effective_variant_id"]),
            is_control=bool(row["is_control"]),
            exposure_reason=str(row["exposure_reason"]),
            utc_time_bucket=str(row["utc_time_bucket"]),
            created_at_utc=str(row["created_at_utc"]),
        )

    @staticmethod
    def _row_to_credential(row: Any) -> YieldCredential:
        return YieldCredential(
            credential_id=str(row["credential_id"]),
            unit_key=str(row["unit_key"]),
            domain_id=str(row["domain_id"]),
            request_id=str(row["request_id"]),
            retained_layer_id=str(row["retained_layer_id"]),
            yielded_layer_id=str(row["yielded_layer_id"]),
            yielded_layer_version=int(row["yielded_layer_version"]),
            yielded_config_digest=str(row["yielded_config_digest"]),
            yielded_to_variant=str(row["yielded_to_variant"]),
            conflict_fingerprint=str(row["conflict_fingerprint"]),
            status=YieldCredentialStatus(str(row["status"])),
            created_at_utc=str(row["created_at_utc"]),
            confirmed_at_utc=(None if row["confirmed_at_utc"] is None else str(row["confirmed_at_utc"])),
            evidence=json.loads(str(row["evidence_json"])),
        )
