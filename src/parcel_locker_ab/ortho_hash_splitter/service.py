"""Deterministic SHA-256 salted orthogonal splitter with UTC timezone normalization."""

from __future__ import annotations

from datetime import datetime, timezone
import hashlib
from typing import Iterable, Sequence

from parcel_locker_ab.locker_layer_registry.contracts import (
    ExperimentLayer,
    LayerStatus,
    LayerValidationError,
    format_utc_timestamp,
    parse_utc_timestamp,
)
from parcel_locker_ab.ortho_hash_splitter.contracts import (
    AssignmentReason,
    AssignmentRequest,
    BucketAssignment,
    OrthogonalSplitPlan,
    TimeBucketGranularity,
)


class OrthoHashSplitterService:
    """Computes salted SHA-256 traffic slots and UTC-normalized time buckets."""

    def normalize_utc_datetime(self, raw_timestamp: str) -> datetime:
        """Normalize mixed-offset timestamps (e.g. 'Z' and '+08:00') to UTC (TRAP-11)."""
        try:
            return parse_utc_timestamp(raw_timestamp)
        except (ValueError, LayerValidationError) as exc:
            raise ValueError(f"Invalid timezone-aware timestamp '{raw_timestamp}': {exc}") from exc

    def compute_utc_time_bucket(
        self,
        raw_timestamp: str,
        granularity: TimeBucketGranularity = TimeBucketGranularity.DAY,
    ) -> tuple[str, str]:
        """Return (canonical_utc_iso, utc_bucket_key) aligned strictly in UTC (TRAP-11)."""
        dt_utc = self.normalize_utc_datetime(raw_timestamp)
        canonical_iso = format_utc_timestamp(dt_utc)
        if granularity == TimeBucketGranularity.HOUR:
            bucket_key = dt_utc.strftime("%Y-%m-%dT%H:00Z")
        elif granularity == TimeBucketGranularity.DAY:
            bucket_key = dt_utc.strftime("%Y-%m-%dZ")
        else:
            raise ValueError(f"Unsupported granularity: {granularity}")
        return canonical_iso, bucket_key

    def compute_hash_slot(
        self,
        unit_key: str,
        layer_id: str,
        hash_salt: str,
        utc_time_bucket: str,
        bucket_modulus: int = 10000,
    ) -> int:
        """Compute deterministic slot in [0, bucket_modulus) using SHA-256."""
        if bucket_modulus <= 0:
            raise ValueError("bucket_modulus must be positive")
        if not unit_key or not layer_id or not hash_salt:
            raise ValueError("unit_key, layer_id, and hash_salt must be non-empty")
        material = f"{layer_id}|{hash_salt}|{unit_key}|{utc_time_bucket}".encode("utf-8")
        digest = hashlib.sha256(material).digest()
        integer_val = int.from_bytes(digest[:8], byteorder="big", signed=False)
        return integer_val % bucket_modulus

    def assign_single_layer(
        self,
        request: AssignmentRequest,
        layer: ExperimentLayer,
    ) -> BucketAssignment:
        """Assign a request to a single layer honoring status, window, and half-open buckets."""
        utc_dt = self.normalize_utc_datetime(request.event_timestamp)
        canonical_utc, utc_bucket = self.compute_utc_time_bucket(
            request.event_timestamp,
            granularity=request.granularity,
        )
        unit_key = request.unit_key()
        slot = self.compute_hash_slot(
            unit_key=unit_key,
            layer_id=layer.layer_id,
            hash_salt=layer.hash_salt,
            utc_time_bucket=utc_bucket,
            bucket_modulus=layer.bucket_modulus,
        )
        digest = layer.config_digest()

        if layer.status == LayerStatus.ROLLED_BACK:
            forced = layer.forced_variant_id or layer.control_variant_id
            return BucketAssignment(
                request_id=request.request_id,
                unit_key=unit_key,
                layer_id=layer.layer_id,
                domain_id=layer.domain_id,
                layer_version=layer.version,
                utc_timestamp=canonical_utc,
                utc_time_bucket=utc_bucket,
                hash_slot=slot,
                variant_id=forced,
                is_control=(forced == layer.control_variant_id),
                reason=AssignmentReason.ROLLED_BACK_CONTROL,
                config_digest=digest,
            )

        if layer.status != LayerStatus.ACTIVE:
            return BucketAssignment(
                request_id=request.request_id,
                unit_key=unit_key,
                layer_id=layer.layer_id,
                domain_id=layer.domain_id,
                layer_version=layer.version,
                utc_timestamp=canonical_utc,
                utc_time_bucket=utc_bucket,
                hash_slot=slot,
                variant_id=layer.control_variant_id,
                is_control=True,
                reason=AssignmentReason.LAYER_INACTIVE_CONTROL,
                config_digest=digest,
            )

        if not layer.contains_utc_time(utc_dt):
            return BucketAssignment(
                request_id=request.request_id,
                unit_key=unit_key,
                layer_id=layer.layer_id,
                domain_id=layer.domain_id,
                layer_version=layer.version,
                utc_timestamp=canonical_utc,
                utc_time_bucket=utc_bucket,
                hash_slot=slot,
                variant_id=layer.control_variant_id,
                is_control=True,
                reason=AssignmentReason.OUT_OF_ACTIVE_WINDOW,
                config_digest=digest,
            )

        matched_variant: str | None = None
        for bucket in layer.buckets:
            if bucket.contains_slot(slot):
                matched_variant = bucket.variant_id
                break

        if matched_variant is None:
            return BucketAssignment(
                request_id=request.request_id,
                unit_key=unit_key,
                layer_id=layer.layer_id,
                domain_id=layer.domain_id,
                layer_version=layer.version,
                utc_timestamp=canonical_utc,
                utc_time_bucket=utc_bucket,
                hash_slot=slot,
                variant_id=layer.control_variant_id,
                is_control=True,
                reason=AssignmentReason.UNCOVERED_SLOT_CONTROL,
                config_digest=digest,
            )

        return BucketAssignment(
            request_id=request.request_id,
            unit_key=unit_key,
            layer_id=layer.layer_id,
            domain_id=layer.domain_id,
            layer_version=layer.version,
            utc_timestamp=canonical_utc,
            utc_time_bucket=utc_bucket,
            hash_slot=slot,
            variant_id=matched_variant,
            is_control=(matched_variant == layer.control_variant_id),
            reason=AssignmentReason.HASH_BUCKET_MATCH,
            config_digest=digest,
        )

    def assign_orthogonal_layers(
        self,
        request: AssignmentRequest,
        layers: Sequence[ExperimentLayer],
    ) -> OrthogonalSplitPlan:
        """Assign one request independently across multiple orthogonal layers."""
        canonical_utc, utc_bucket = self.compute_utc_time_bucket(
            request.event_timestamp,
            granularity=request.granularity,
        )
        ordered_layers = sorted(layers, key=lambda item: item.layer_id)
        results = tuple(self.assign_single_layer(request, layer) for layer in ordered_layers)
        return OrthogonalSplitPlan(
            request_id=request.request_id,
            unit_key=request.unit_key(),
            utc_timestamp=canonical_utc,
            utc_time_bucket=utc_bucket,
            assignments=results,
        )

    def measure_layer_orthogonality(
        self,
        requests: Iterable[AssignmentRequest],
        layer_a: ExperimentLayer,
        layer_b: ExperimentLayer,
    ) -> dict[str, float]:
        """Compute empirical contingency table max deviation from independence."""
        joint_counts: dict[tuple[str, str], int] = {}
        marginal_a: dict[str, int] = {}
        marginal_b: dict[str, int] = {}
        total = 0
        for req in requests:
            assign_a = self.assign_single_layer(req, layer_a)
            assign_b = self.assign_single_layer(req, layer_b)
            key = (assign_a.variant_id, assign_b.variant_id)
            joint_counts[key] = joint_counts.get(key, 0) + 1
            marginal_a[assign_a.variant_id] = marginal_a.get(assign_a.variant_id, 0) + 1
            marginal_b[assign_b.variant_id] = marginal_b.get(assign_b.variant_id, 0) + 1
            total += 1

        if total == 0:
            return {"sample_size": 0.0, "max_independence_gap": 0.0}

        max_gap = 0.0
        for var_a, cnt_a in marginal_a.items():
            for var_b, cnt_b in marginal_b.items():
                observed_p = joint_counts.get((var_a, var_b), 0) / total
                expected_p = (cnt_a / total) * (cnt_b / total)
                gap = abs(observed_p - expected_p)
                if gap > max_gap:
                    max_gap = gap
        return {
            "sample_size": float(total),
            "max_independence_gap": round(max_gap, 6),
        }

    def group_assignments_by_utc_bucket(
        self,
        assignments: Iterable[BucketAssignment],
    ) -> dict[str, dict[str, int]]:
        """Aggregate variant exposure counts per UTC time bucket."""
        grouped: dict[str, dict[str, int]] = {}
        for item in assignments:
            bucket_map = grouped.setdefault(item.utc_time_bucket, {})
            bucket_map[item.variant_id] = bucket_map.get(item.variant_id, 0) + 1
        return grouped
