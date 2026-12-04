"""Standard-library ThreadingHTTPServer API for parcel_locker_ab."""

from __future__ import annotations

from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

from parcel_locker_ab.locker_layer_registry import (
    LayerMutationRequest,
    LayerStatus,
    LayerValidationError,
    StaleVersionConflictError,
    TrafficBucket,
)
from parcel_locker_ab.exposure_reconciliation_ledger import YieldCredentialStatus
from parcel_locker_ab.mutex_domain_guard import DomainTopologyCycleError
from parcel_locker_ab.pickup_guardrail_eval import PickupMetricEvent
from parcel_locker_ab.pipeline import LockerExperimentPipeline
from parcel_locker_ab.settings import RuntimeSettings

ROUTE_CATALOG: tuple[dict[str, str], ...] = (
    {"method": "GET", "path": "/healthz", "summary": "Liveness and SQLite WAL journal status"},
    {"method": "GET", "path": "/routes", "summary": "Discover available HTTP routes"},
    {"method": "GET", "path": "/v1/layers", "summary": "List experiment domains and layers"},
    {"method": "POST", "path": "/v1/layers/update", "summary": "Optimistic-locked layer mutation"},
    {"method": "POST", "path": "/v1/assign", "summary": "Deterministic salted orthogonal bucket assignment"},
    {"method": "POST", "path": "/v1/srm/audit", "summary": "Run SRM chi-square audit for a layer"},
    {"method": "POST", "path": "/v1/guardrail/evaluate", "summary": "Run pickup timeout/complaint guardrail check"},
    {"method": "POST", "path": "/v1/pipeline/evaluate", "summary": "Execute full M1..M8 adjudication and breaker"},
    {"method": "GET", "path": "/v1/decisions", "summary": "List persisted decision ledger records"},
    {"method": "POST", "path": "/v1/decisions/export", "summary": "Atomically export ledger snapshot JSON"},
    {"method": "GET", "path": "/v1/exposure/receipts", "summary": "List version-pinned, deduplicated exposure receipts"},
    {"method": "GET", "path": "/v1/exposure/yields", "summary": "List mutex-yield credentials (pending/confirmed)"},
    {"method": "POST", "path": "/v1/exposure/yields/confirm", "summary": "Confirm a late-arriving mutex-yield credential"},
    {"method": "POST", "path": "/v1/exposure/reconcile", "summary": "Reconcile cabinet totals and gate publishable SRM conclusions"},
    {"method": "GET", "path": "/v1/exposure/audits", "summary": "List persisted exposure reconciliation audits"},
)


class LockerApiServer(ThreadingHTTPServer):
    """ThreadingHTTPServer holding a reference to LockerExperimentPipeline."""

    allow_reuse_address = True
    daemon_threads = True

    def __init__(
        self,
        server_address: tuple[str, int],
        pipeline: LockerExperimentPipeline,
    ) -> None:
        self.pipeline = pipeline
        super().__init__(server_address, LockerApiRequestHandler)


class LockerApiRequestHandler(BaseHTTPRequestHandler):
    """JSON request handler routing GET and POST endpoints."""

    server: LockerApiServer

    def log_message(self, format: str, *args: Any) -> None:
        return

    def _send_json(self, status_code: int, payload: Any) -> None:
        body = json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json_body(self) -> dict[str, Any]:
        raw_len = self.headers.get("Content-Length", "0")
        content_length = int(raw_len)
        if content_length <= 0:
            return {}
        raw_bytes = self.rfile.read(content_length)
        decoded = json.loads(raw_bytes.decode("utf-8"))
        if not isinstance(decoded, dict):
            raise ValueError("JSON request body must be an object")
        return decoded

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path
        query = parse_qs(parsed.query)
        pipeline = self.server.pipeline

        if path == "/healthz":
            self._send_json(
                HTTPStatus.OK,
                {
                    "status": "ok",
                    "service": "parcel_locker_ab",
                    "journal_mode": pipeline.store.journal_mode(),
                    "layers_registered": len(pipeline.registry.list_layers()),
                },
            )
            return

        if path == "/routes":
            self._send_json(HTTPStatus.OK, {"routes": list(ROUTE_CATALOG)})
            return

        if path == "/v1/layers":
            self._send_json(
                HTTPStatus.OK,
                {
                    "domains": [item.to_dict() for item in pipeline.registry.list_domains()],
                    "layers": [item.to_dict() for item in pipeline.registry.list_layers()],
                },
            )
            return

        if path == "/v1/decisions":
            layer_id = query.get("layer_id", [None])[0]
            batch_id = query.get("batch_id", [None])[0]
            limit = int(query.get("limit", ["50"])[0])
            records = pipeline.decision_log.list_decisions(
                layer_id=layer_id,
                batch_id=batch_id,
                limit=limit,
            )
            self._send_json(
                HTTPStatus.OK,
                {
                    "count": len(records),
                    "verdict_summary": pipeline.decision_log.summarize_verdicts(),
                    "decisions": [item.to_dict() for item in records],
                },
            )
            return

        if path == "/v1/exposure/receipts":
            layer_id = query.get("layer_id", [None])[0]
            if layer_id is None:
                raise ValueError("'layer_id' query parameter is required")
            version_raw = query.get("layer_version", [None])[0]
            layer_version = None if version_raw is None else int(version_raw)
            receipts = pipeline.exposure_ledger.list_receipts(layer_id, layer_version)
            self._send_json(
                HTTPStatus.OK,
                {
                    "count": len(receipts),
                    "receipts": [item.to_dict() for item in receipts],
                },
            )
            return

        if path == "/v1/exposure/yields":
            layer_id = query.get("layer_id", [None])[0]
            version_raw = query.get("layer_version", [None])[0]
            status_raw = query.get("status", [None])[0]
            layer_version = None if version_raw is None else int(version_raw)
            status = None if status_raw is None else YieldCredentialStatus(str(status_raw))
            credentials = pipeline.exposure_ledger.list_yield_credentials(
                layer_id=layer_id,
                layer_version=layer_version,
                status=status,
            )
            self._send_json(
                HTTPStatus.OK,
                {
                    "count": len(credentials),
                    "credentials": [item.to_dict() for item in credentials],
                },
            )
            return

        if path == "/v1/exposure/audits":
            batch_id = query.get("batch_id", [None])[0]
            self._send_json(
                HTTPStatus.OK,
                {"audits": pipeline.exposure_ledger.list_audits(batch_id=batch_id)},
            )
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Unknown route: {path}"})

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path
        pipeline = self.server.pipeline
        try:
            body = self._read_json_body()
            if path == "/v1/layers/update":
                self._handle_layer_update(pipeline, body)
                return
            if path == "/v1/assign":
                requests_list = body.get("requests")
                if not isinstance(requests_list, list):
                    raise ValueError("'requests' must be a list of assignment payloads")
                layer_ids = body.get("layer_ids")
                plans = pipeline.assign_requests_dicts(requests_list, layer_ids=layer_ids)
                self._send_json(HTTPStatus.OK, {"count": len(plans), "plans": plans})
                return
            if path == "/v1/srm/audit":
                self._handle_srm_audit(pipeline, body)
                return
            if path == "/v1/guardrail/evaluate":
                self._handle_guardrail_eval(pipeline, body)
                return
            if path == "/v1/pipeline/evaluate":
                result = pipeline.run_batch_payload(body)
                self._send_json(HTTPStatus.OK, result.to_dict())
                return
            if path == "/v1/decisions/export":
                self._handle_export(pipeline, body)
                return
            if path == "/v1/exposure/yields/confirm":
                self._handle_yield_confirm(pipeline, body)
                return
            if path == "/v1/exposure/reconcile":
                self._handle_exposure_reconcile(pipeline, body)
                return
            self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Unknown route: {path}"})
        except StaleVersionConflictError as exc:
            self._send_json(
                HTTPStatus.CONFLICT,
                {
                    "error": "stale_version_conflict",
                    "detail": str(exc),
                    "layer_id": exc.layer_id,
                    "expected_version": exc.expected_version,
                    "actual_version": exc.actual_version,
                },
            )
        except (DomainTopologyCycleError, LayerValidationError) as exc:
            self._send_json(HTTPStatus.UNPROCESSABLE_ENTITY, {"error": "validation_error", "detail": str(exc)})
        except KeyError as exc:
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "not_found", "detail": str(exc)})
        except (ValueError, json.JSONDecodeError) as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "bad_request", "detail": str(exc)})

    def _handle_layer_update(self, pipeline: LockerExperimentPipeline, body: dict[str, Any]) -> None:
        raw_buckets = body.get("buckets")
        buckets = (
            tuple(TrafficBucket.from_dict(item) for item in raw_buckets)
            if raw_buckets is not None
            else None
        )
        status_val = LayerStatus(str(body["status"])) if "status" in body and body["status"] else None
        mutation = LayerMutationRequest(
            layer_id=str(body["layer_id"]),
            expected_version=int(body["expected_version"]),
            hash_salt=body.get("hash_salt"),
            effective_start_utc=body.get("effective_start_utc"),
            effective_end_utc=body.get("effective_end_utc"),
            status=status_val,
            buckets=buckets,
            forced_variant_id=body.get("forced_variant_id"),
            rollback_reason=body.get("rollback_reason"),
            clear_forced_variant=bool(body.get("clear_forced_variant", False)),
        )
        updated = pipeline.registry.update_layer(mutation)
        self._send_json(HTTPStatus.OK, {"layer": updated.to_dict()})

    def _handle_srm_audit(self, pipeline: LockerExperimentPipeline, body: dict[str, Any]) -> None:
        layer_id = str(body["layer_id"])
        layer = pipeline.registry.get_layer(layer_id)
        if layer is None:
            raise KeyError(f"Layer not found: {layer_id}")
        counts = body.get("observed_counts")
        if not isinstance(counts, dict):
            raise ValueError("'observed_counts' must be a variant-to-count map")
        result = pipeline.srm_detector.audit_counts(layer=layer, observed_counts=counts)
        self._send_json(HTTPStatus.OK, result.to_dict())

    def _handle_guardrail_eval(self, pipeline: LockerExperimentPipeline, body: dict[str, Any]) -> None:
        layer_id = str(body["layer_id"])
        layer = pipeline.registry.get_layer(layer_id)
        if layer is None:
            raise KeyError(f"Layer not found: {layer_id}")
        cutoff = str(body["cutoff_timestamp"])
        history_events = [PickupMetricEvent.from_dict(item) for item in body.get("history_events", ())]
        eval_events = [PickupMetricEvent.from_dict(item) for item in body.get("pickup_events", ())]
        report = pipeline.guardrail_eval.evaluate_layer_guardrail(
            layer=layer,
            eval_events=eval_events,
            history_events=history_events,
            cutoff_timestamp=cutoff,
        )
        self._send_json(HTTPStatus.OK, report.to_dict())

    def _handle_export(self, pipeline: LockerExperimentPipeline, body: dict[str, Any]) -> None:
        filename = str(body.get("filename") or "decision_snapshot.json")
        safe_name = Path(filename).name
        export_path = pipeline.settings.data_dir / safe_name
        envelope = pipeline.decision_log.export_decisions_atomic(
            target_path=export_path,
            layer_id=body.get("layer_id"),
            batch_id=body.get("batch_id"),
            limit=int(body.get("limit", 200)),
        )
        self._send_json(HTTPStatus.OK, envelope.to_dict())

    def _handle_yield_confirm(self, pipeline: LockerExperimentPipeline, body: dict[str, Any]) -> None:
        credential_id = str(body["credential_id"])
        credential = pipeline.exposure_ledger.confirm_yield_credential(
            credential_id=credential_id,
            evidence=body.get("evidence"),
        )
        self._send_json(HTTPStatus.OK, {"credential": credential.to_dict()})

    def _handle_exposure_reconcile(
        self, pipeline: LockerExperimentPipeline, body: dict[str, Any]
    ) -> None:
        layer_ids = body.get("layer_ids")
        all_layers = pipeline.registry.list_layers()
        if layer_ids:
            wanted = {str(item) for item in layer_ids}
            selected = [item for item in all_layers if item.layer_id in wanted]
        else:
            selected = all_layers
        expected = body.get("expected_total_by_layer") or {}
        report = pipeline.exposure_ledger.run_reconciliation_audit(
            batch_id=str(body.get("batch_id") or "ad_hoc_reconciliation"),
            layers=selected,
            expected_total_by_layer={str(k): int(v) for k, v in expected.items()},
        )
        self._send_json(HTTPStatus.OK, report.to_dict())


def create_http_server(
    settings: RuntimeSettings,
    host: str | None = None,
    port: int | None = None,
) -> LockerApiServer:
    """Instantiate and bootstrap a ThreadingHTTPServer bound to the given host/port."""
    pipeline = LockerExperimentPipeline(settings=settings)
    pipeline.bootstrap_defaults()
    bind_host = host if host is not None else settings.host
    bind_port = port if port is not None else settings.port
    return LockerApiServer((bind_host, bind_port), pipeline=pipeline)
