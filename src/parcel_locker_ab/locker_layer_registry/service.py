"""SQLite WAL registry for orthogonal layers, half-open windows, and optimistic locks."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from typing import Any, Iterable

from parcel_locker_ab.locker_layer_registry.contracts import (
    DomainConfig,
    ExperimentLayer,
    LayerMutationRequest,
    LayerStatus,
    LayerValidationError,
    StaleVersionConflictError,
    TrafficBucket,
    format_utc_timestamp,
    parse_utc_timestamp,
)
from parcel_locker_ab.storage import SqliteWalStore

VALID_ALLOCATION_MODES = {"mutex", "shared_orthogonal"}


class LockerLayerRegistryService:
    """Persists and validates locker pickup experiment domains and orthogonal layers."""

    def __init__(self, store: SqliteWalStore) -> None:
        self.store = store
        self._init_schema()

    def _init_schema(self) -> None:
        with self.store.transaction() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS experiment_domains (
                    domain_id TEXT PRIMARY KEY,
                    domain_name TEXT NOT NULL,
                    allocation_mode TEXT NOT NULL,
                    parent_domain_id TEXT,
                    layer_ids_json TEXT NOT NULL
                );
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS experiment_layers (
                    layer_id TEXT PRIMARY KEY,
                    domain_id TEXT NOT NULL,
                    layer_name TEXT NOT NULL,
                    hash_salt TEXT NOT NULL,
                    effective_start_utc TEXT NOT NULL,
                    effective_end_utc TEXT NOT NULL,
                    status TEXT NOT NULL,
                    version INTEGER NOT NULL,
                    control_variant_id TEXT NOT NULL,
                    buckets_json TEXT NOT NULL,
                    bucket_modulus INTEGER NOT NULL,
                    forced_variant_id TEXT,
                    rollback_reason TEXT,
                    updated_at_utc TEXT NOT NULL
                );
                """
            )
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_layers_domain_status
                ON experiment_layers (domain_id, status);
                """
            )

    def validate_layer(self, layer: ExperimentLayer) -> ExperimentLayer:
        """Validate half-open time window, non-overlapping buckets, and control variant."""
        if not layer.layer_id.strip():
            raise LayerValidationError("layer_id must be non-empty")
        if not layer.domain_id.strip():
            raise LayerValidationError("domain_id must be non-empty")
        if not layer.hash_salt.strip():
            raise LayerValidationError("hash_salt must be non-empty")
        if layer.bucket_modulus <= 0:
            raise LayerValidationError("bucket_modulus must be positive")
        if layer.version < 1:
            raise LayerValidationError("version must be >= 1")

        start_dt = parse_utc_timestamp(layer.effective_start_utc)
        end_dt = parse_utc_timestamp(layer.effective_end_utc)
        if not (start_dt < end_dt):
            raise LayerValidationError(
                f"Half-open window requires start < end: [{layer.effective_start_utc}, {layer.effective_end_utc})"
            )

        if not layer.buckets:
            raise LayerValidationError("At least one traffic bucket is required")

        sorted_buckets = sorted(layer.buckets, key=lambda item: (item.bucket_start, item.bucket_end))
        seen_variants: set[str] = set()
        prev_end = -1
        total_ratio = 0.0

        for bucket in sorted_buckets:
            if not bucket.variant_id.strip():
                raise LayerValidationError("Bucket variant_id must be non-empty")
            if bucket.variant_id in seen_variants:
                raise LayerValidationError(f"Duplicate variant_id '{bucket.variant_id}' in layer '{layer.layer_id}'")
            seen_variants.add(bucket.variant_id)
            if bucket.bucket_start < 0 or bucket.bucket_end > layer.bucket_modulus:
                raise LayerValidationError(
                    f"Bucket [{bucket.bucket_start}, {bucket.bucket_end}) exceeds [0, {layer.bucket_modulus})"
                )
            if not (bucket.bucket_start < bucket.bucket_end):
                raise LayerValidationError(
                    f"Bucket interval must satisfy start < end: [{bucket.bucket_start}, {bucket.bucket_end})"
                )
            if prev_end > bucket.bucket_start:
                raise LayerValidationError(
                    f"Overlapping half-open buckets near slot {bucket.bucket_start} in layer '{layer.layer_id}'"
                )
            if bucket.expected_ratio < 0.0 or bucket.expected_ratio > 1.0:
                raise LayerValidationError(f"expected_ratio out of [0, 1]: {bucket.expected_ratio}")
            total_ratio += bucket.expected_ratio
            prev_end = bucket.bucket_end

        if layer.control_variant_id not in seen_variants:
            raise LayerValidationError(
                f"control_variant_id '{layer.control_variant_id}' missing from buckets"
            )
        if abs(total_ratio - 1.0) > 1e-4:
            raise LayerValidationError(
                f"Bucket expected_ratio sum must equal 1.0, got {total_ratio:.6f}"
            )

        canonical_start = format_utc_timestamp(start_dt)
        canonical_end = format_utc_timestamp(end_dt)
        updated_at = layer.updated_at_utc or format_utc_timestamp(datetime.now(timezone.utc))
        return ExperimentLayer(
            layer_id=layer.layer_id,
            domain_id=layer.domain_id,
            layer_name=layer.layer_name,
            hash_salt=layer.hash_salt,
            effective_start_utc=canonical_start,
            effective_end_utc=canonical_end,
            status=layer.status,
            version=layer.version,
            control_variant_id=layer.control_variant_id,
            buckets=tuple(sorted_buckets),
            bucket_modulus=layer.bucket_modulus,
            forced_variant_id=layer.forced_variant_id,
            rollback_reason=layer.rollback_reason,
            updated_at_utc=updated_at,
        )

    def upsert_domain(self, domain: DomainConfig) -> DomainConfig:
        """Insert or update an experiment domain definition."""
        if domain.allocation_mode not in VALID_ALLOCATION_MODES:
            raise LayerValidationError(f"Unsupported allocation_mode: {domain.allocation_mode}")
        if not domain.domain_id.strip():
            raise LayerValidationError("domain_id must be non-empty")
        with self.store.transaction() as conn:
            conn.execute(
                """
                INSERT INTO experiment_domains (
                    domain_id, domain_name, allocation_mode, parent_domain_id, layer_ids_json
                ) VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(domain_id) DO UPDATE SET
                    domain_name = excluded.domain_name,
                    allocation_mode = excluded.allocation_mode,
                    parent_domain_id = excluded.parent_domain_id,
                    layer_ids_json = excluded.layer_ids_json;
                """,
                (
                    domain.domain_id,
                    domain.domain_name,
                    domain.allocation_mode,
                    domain.parent_domain_id,
                    json.dumps(list(domain.layer_ids), ensure_ascii=False),
                ),
            )
        return domain

    def list_domains(self) -> list[DomainConfig]:
        with self.store.connect() as conn:
            rows = conn.execute(
                "SELECT * FROM experiment_domains ORDER BY domain_id ASC;"
            ).fetchall()
        return [
            DomainConfig(
                domain_id=str(row["domain_id"]),
                domain_name=str(row["domain_name"]),
                allocation_mode=str(row["allocation_mode"]),
                parent_domain_id=row["parent_domain_id"],
                layer_ids=tuple(json.loads(str(row["layer_ids_json"]))),
            )
            for row in rows
        ]

    def register_layer(self, layer: ExperimentLayer) -> ExperimentLayer:
        """Create a new experiment layer record in SQLite WAL."""
        validated = self.validate_layer(layer)
        with self.store.transaction() as conn:
            existing = conn.execute(
                "SELECT version FROM experiment_layers WHERE layer_id = ?;",
                (validated.layer_id,),
            ).fetchone()
            if existing is not None:
                raise LayerValidationError(
                    f"Layer '{validated.layer_id}' already exists at version {existing['version']}"
                )
            conn.execute(
                """
                INSERT INTO experiment_layers (
                    layer_id, domain_id, layer_name, hash_salt,
                    effective_start_utc, effective_end_utc, status, version,
                    control_variant_id, buckets_json, bucket_modulus,
                    forced_variant_id, rollback_reason, updated_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    validated.layer_id,
                    validated.domain_id,
                    validated.layer_name,
                    validated.hash_salt,
                    validated.effective_start_utc,
                    validated.effective_end_utc,
                    validated.status.value,
                    validated.version,
                    validated.control_variant_id,
                    json.dumps([item.to_dict() for item in validated.buckets], ensure_ascii=False),
                    validated.bucket_modulus,
                    validated.forced_variant_id,
                    validated.rollback_reason,
                    validated.updated_at_utc,
                ),
            )
        return validated

    def update_layer(self, mutation: LayerMutationRequest) -> ExperimentLayer:
        """Update an existing layer using optimistic locking on expected_version (TRAP-26)."""
        now_utc = format_utc_timestamp(datetime.now(timezone.utc))
        with self.store.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM experiment_layers WHERE layer_id = ?;",
                (mutation.layer_id,),
            ).fetchone()
            if row is None:
                raise KeyError(f"Experiment layer not found: {mutation.layer_id}")
            current = self._row_to_layer(row)
            if current.version != mutation.expected_version:
                raise StaleVersionConflictError(
                    layer_id=mutation.layer_id,
                    expected_version=mutation.expected_version,
                    actual_version=current.version,
                )

            forced_variant = (
                None
                if mutation.clear_forced_variant
                else (
                    mutation.forced_variant_id
                    if mutation.forced_variant_id is not None
                    else current.forced_variant_id
                )
            )
            candidate = ExperimentLayer(
                layer_id=current.layer_id,
                domain_id=current.domain_id,
                layer_name=current.layer_name,
                hash_salt=mutation.hash_salt if mutation.hash_salt is not None else current.hash_salt,
                effective_start_utc=(
                    mutation.effective_start_utc
                    if mutation.effective_start_utc is not None
                    else current.effective_start_utc
                ),
                effective_end_utc=(
                    mutation.effective_end_utc
                    if mutation.effective_end_utc is not None
                    else current.effective_end_utc
                ),
                status=mutation.status if mutation.status is not None else current.status,
                version=current.version + 1,
                control_variant_id=current.control_variant_id,
                buckets=mutation.buckets if mutation.buckets is not None else current.buckets,
                bucket_modulus=current.bucket_modulus,
                forced_variant_id=forced_variant,
                rollback_reason=(
                    mutation.rollback_reason
                    if mutation.rollback_reason is not None
                    else current.rollback_reason
                ),
                updated_at_utc=now_utc,
            )
            validated = self.validate_layer(candidate)
            cursor = conn.execute(
                """
                UPDATE experiment_layers
                SET hash_salt = ?,
                    effective_start_utc = ?,
                    effective_end_utc = ?,
                    status = ?,
                    version = ?,
                    buckets_json = ?,
                    forced_variant_id = ?,
                    rollback_reason = ?,
                    updated_at_utc = ?
                WHERE layer_id = ? AND version = ?;
                """,
                (
                    validated.hash_salt,
                    validated.effective_start_utc,
                    validated.effective_end_utc,
                    validated.status.value,
                    validated.version,
                    json.dumps([item.to_dict() for item in validated.buckets], ensure_ascii=False),
                    validated.forced_variant_id,
                    validated.rollback_reason,
                    validated.updated_at_utc,
                    validated.layer_id,
                    mutation.expected_version,
                ),
            )
            if cursor.rowcount != 1:
                latest_row = conn.execute(
                    "SELECT version FROM experiment_layers WHERE layer_id = ?;",
                    (mutation.layer_id,),
                ).fetchone()
                latest_ver = int(latest_row["version"]) if latest_row else -1
                raise StaleVersionConflictError(
                    layer_id=mutation.layer_id,
                    expected_version=mutation.expected_version,
                    actual_version=latest_ver,
                )
        return validated

    def get_layer(self, layer_id: str) -> ExperimentLayer | None:
        with self.store.connect() as conn:
            row = conn.execute(
                "SELECT * FROM experiment_layers WHERE layer_id = ?;",
                (layer_id,),
            ).fetchone()
        return self._row_to_layer(row) if row is not None else None

    def list_layers(self, status: LayerStatus | None = None) -> list[ExperimentLayer]:
        with self.store.connect() as conn:
            if status is None:
                rows = conn.execute(
                    "SELECT * FROM experiment_layers ORDER BY layer_id ASC;"
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM experiment_layers WHERE status = ? ORDER BY layer_id ASC;",
                    (status.value,),
                ).fetchall()
        return [self._row_to_layer(row) for row in rows]

    def list_active_layers_at(self, raw_timestamp: str) -> list[ExperimentLayer]:
        """Return layers active at raw_timestamp using half-open window [start, end)."""
        target_utc = parse_utc_timestamp(raw_timestamp)
        active_layers = self.list_layers(status=LayerStatus.ACTIVE)
        return [layer for layer in active_layers if layer.contains_utc_time(target_utc)]

    def bootstrap_from_policy(self, policy_payload: dict[str, Any]) -> dict[str, int]:
        """Idempotently load domains and layers from policy dictionary."""
        modulus = int(policy_payload.get("bucket_modulus", 10000))
        domains_loaded = 0
        layers_loaded = 0
        for raw_domain in policy_payload.get("domains", ()):
            self.upsert_domain(DomainConfig.from_dict(raw_domain))
            domains_loaded += 1

        for raw_layer in policy_payload.get("layers", ()):
            layer_id = str(raw_layer["layer_id"])
            if self.get_layer(layer_id) is not None:
                continue
            buckets = tuple(TrafficBucket.from_dict(item) for item in raw_layer["buckets"])
            layer = ExperimentLayer(
                layer_id=layer_id,
                domain_id=str(raw_layer["domain_id"]),
                layer_name=str(raw_layer["layer_name"]),
                hash_salt=str(raw_layer["hash_salt"]),
                effective_start_utc=str(raw_layer["effective_start_utc"]),
                effective_end_utc=str(raw_layer["effective_end_utc"]),
                status=LayerStatus(str(raw_layer.get("status", "ACTIVE"))),
                version=int(raw_layer.get("version", 1)),
                control_variant_id=str(raw_layer["control_variant_id"]),
                buckets=buckets,
                bucket_modulus=int(raw_layer.get("bucket_modulus", modulus)),
                forced_variant_id=raw_layer.get("forced_variant_id"),
                rollback_reason=raw_layer.get("rollback_reason"),
                updated_at_utc=str(raw_layer.get("updated_at_utc", "")),
            )
            self.register_layer(layer)
            layers_loaded += 1
        return {"domains_loaded": domains_loaded, "layers_loaded": layers_loaded}

    def partition_timestamps_into_windows(
        self,
        timestamps: Iterable[str],
        windows: Iterable[tuple[str, str, str]],
    ) -> dict[str, list[str]]:
        """Assign timestamps into half-open [start, end) labeled windows without double counting."""
        parsed_windows = [
            (label, parse_utc_timestamp(start_raw), parse_utc_timestamp(end_raw))
            for label, start_raw, end_raw in windows
        ]
        buckets: dict[str, list[str]] = {label: [] for label, _, _ in parsed_windows}
        for raw_ts in timestamps:
            ts_utc = parse_utc_timestamp(raw_ts)
            for label, start_dt, end_dt in parsed_windows:
                if start_dt <= ts_utc < end_dt:
                    buckets[label].append(format_utc_timestamp(ts_utc))
                    break
        return buckets

    @staticmethod
    def _row_to_layer(row: Any) -> ExperimentLayer:
        raw_buckets = json.loads(str(row["buckets_json"]))
        return ExperimentLayer(
            layer_id=str(row["layer_id"]),
            domain_id=str(row["domain_id"]),
            layer_name=str(row["layer_name"]),
            hash_salt=str(row["hash_salt"]),
            effective_start_utc=str(row["effective_start_utc"]),
            effective_end_utc=str(row["effective_end_utc"]),
            status=LayerStatus(str(row["status"])),
            version=int(row["version"]),
            control_variant_id=str(row["control_variant_id"]),
            buckets=tuple(TrafficBucket.from_dict(item) for item in raw_buckets),
            bucket_modulus=int(row["bucket_modulus"]),
            forced_variant_id=row["forced_variant_id"],
            rollback_reason=row["rollback_reason"],
            updated_at_utc=str(row["updated_at_utc"]),
        )
