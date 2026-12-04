"""End-to-end integration tests covering pipeline, CLI, and ThreadingHTTPServer API."""

from __future__ import annotations

from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import tempfile
import threading
import unittest
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from parcel_locker_ab.cli import main as cli_main
from parcel_locker_ab.exposure_reconciliation_ledger import (
    ReconciliationVerdict,
    YieldCredentialStatus,
)
from parcel_locker_ab.http_api import create_http_server
from parcel_locker_ab.pipeline import LockerExperimentPipeline
from parcel_locker_ab.settings import discover_project_root, load_settings


class TestEndToEndWorkflow(unittest.TestCase):
    """Verify full normal/dirty batches, CLI subcommands, and HTTP API endpoints."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)
        self.project_root = discover_project_root()
        self.sample_dir = self.project_root / "sample_data"
        self.settings = load_settings(
            data_dir=self.tmp_dir,
            config_dir=self.project_root / "configs",
            db_filename="e2e_locker.sqlite3",
            host="127.0.0.1",
            port=0,
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_e2e_normal_sample_batch_continues_experiment(self) -> None:
        pipeline = LockerExperimentPipeline(self.settings)
        pipeline.bootstrap_defaults()
        export_path = self.tmp_dir / "normal_export.json"
        result = pipeline.run_batch_file(
            batch_file=self.sample_dir / "normal_experiment_batch.json",
            history_file=self.sample_dir / "calibration_history.json",
            export_path=export_path,
        )
        self.assertEqual(result.mutex_conflict_count, 0)
        self.assertEqual(len(result.decisions), 2)
        for decision in result.decisions:
            self.assertEqual(decision.verdict.value, "CONTINUE_EXPERIMENT")
            self.assertEqual(decision.layer_version_after, 1)
        self.assertTrue(export_path.is_file())

    def test_e2e_dirty_sample_batch_triggers_rollbacks_and_conflict_guard(self) -> None:
        pipeline = LockerExperimentPipeline(self.settings)
        pipeline.bootstrap_defaults()
        result = pipeline.run_batch_file(
            batch_file=self.sample_dir / "dirty_srm_guardrail_batch.json",
            history_file=self.sample_dir / "calibration_history.json",
            export_path=self.tmp_dir / "dirty_export.json",
        )
        by_layer = {item.layer_id: item for item in result.decisions}
        self.assertEqual(by_layer["layer_qr_shortcut"].verdict.value, "HOLD_AND_ROLLBACK")
        self.assertEqual(by_layer["layer_qr_shortcut"].layer_version_after, 2)
        self.assertEqual(by_layer["layer_face_wakeup"].verdict.value, "CONFLICT_RETRY_REQUIRED")
        self.assertEqual(by_layer["layer_overdue_nudge"].verdict.value, "HOLD_AND_ROLLBACK")
        self.assertGreater(by_layer["layer_overdue_nudge"].ood_rejected_count, 0)

    def test_cli_run_batch_inspect_and_export(self) -> None:
        export_out = self.tmp_dir / "cli_export.json"
        buf_run = io.StringIO()
        with redirect_stdout(buf_run):
            rc = cli_main(
                [
                    "--data-dir",
                    str(self.tmp_dir),
                    "--config-dir",
                    str(self.project_root / "configs"),
                    "run-batch",
                    "--input",
                    str(self.sample_dir / "normal_experiment_batch.json"),
                    "--history",
                    str(self.sample_dir / "calibration_history.json"),
                    "--reset-db",
                ]
            )
        self.assertEqual(rc, 0)
        run_payload = json.loads(buf_run.getvalue())
        self.assertEqual(run_payload["batch_id"], "batch_normal_20261203")

        buf_export = io.StringIO()
        with redirect_stdout(buf_export):
            rc_export = cli_main(
                [
                    "--data-dir",
                    str(self.tmp_dir),
                    "--config-dir",
                    str(self.project_root / "configs"),
                    "export-decision",
                    "--output",
                    str(export_out),
                ]
            )
        self.assertEqual(rc_export, 0)
        exported = json.loads(export_out.read_text(encoding="utf-8"))
        self.assertEqual(exported["record_count"], 2)

    def test_http_api_healthz_routes_assign_and_conflict(self) -> None:
        server = create_http_server(self.settings, host="127.0.0.1", port=0)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            base_url = f"http://127.0.0.1:{port}"
            with urlopen(f"{base_url}/healthz", timeout=5) as resp:
                health = json.loads(resp.read().decode("utf-8"))
            self.assertEqual(health["status"], "ok")
            self.assertEqual(health["journal_mode"], "wal")
            self.assertEqual(health["layers_registered"], 3)

            with urlopen(f"{base_url}/routes", timeout=5) as resp:
                routes = json.loads(resp.read().decode("utf-8"))
            paths = {item["path"] for item in routes["routes"]}
            self.assertIn("/v1/assign", paths)
            self.assertIn("/v1/decisions/export", paths)

            assign_body = json.dumps(
                {
                    "requests": [
                        {
                            "request_id": "api_1",
                            "recipient_id": "u_api_1",
                            "locker_cabinet_id": "CAB-1",
                            "station_code": "STN_1",
                            "event_timestamp": "2026-12-03T00:30:00Z",
                        },
                        {
                            "request_id": "api_2",
                            "recipient_id": "u_api_1",
                            "locker_cabinet_id": "CAB-1",
                            "station_code": "STN_1",
                            "event_timestamp": "2026-12-03T08:30:00+08:00",
                        },
                    ],
                    "layer_ids": ["layer_qr_shortcut"],
                }
            ).encode("utf-8")
            req = Request(
                f"{base_url}/v1/assign",
                data=assign_body,
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urlopen(req, timeout=5) as resp:
                assigned = json.loads(resp.read().decode("utf-8"))
            self.assertEqual(assigned["count"], 2)
            self.assertEqual(
                assigned["plans"][0]["assignments"][0]["hash_slot"],
                assigned["plans"][1]["assignments"][0]["hash_slot"],
            )

            stale_body = json.dumps(
                {
                    "layer_id": "layer_qr_shortcut",
                    "expected_version": 99,
                    "hash_salt": "salt_stale",
                }
            ).encode("utf-8")
            stale_req = Request(
                f"{base_url}/v1/layers/update",
                data=stale_body,
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with self.assertRaises(HTTPError) as err_ctx:
                urlopen(stale_req, timeout=5)
            self.assertEqual(err_ctx.exception.code, 409)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)

    def test_http_api_pipeline_and_export(self) -> None:
        server = create_http_server(self.settings, host="127.0.0.1", port=0)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            base_url = f"http://127.0.0.1:{port}"
            batch_payload = json.loads(
                (self.sample_dir / "normal_experiment_batch.json").read_text(encoding="utf-8")
            )
            history_payload = json.loads(
                (self.sample_dir / "calibration_history.json").read_text(encoding="utf-8")
            )
            batch_payload["history_events"] = history_payload["history_events"]
            eval_req = Request(
                f"{base_url}/v1/pipeline/evaluate",
                data=json.dumps(batch_payload).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urlopen(eval_req, timeout=5) as resp:
                eval_res = json.loads(resp.read().decode("utf-8"))
            self.assertEqual(len(eval_res["decisions"]), 2)

            exp_req = Request(
                f"{base_url}/v1/decisions/export",
                data=json.dumps({"filename": "api_snapshot.json"}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urlopen(exp_req, timeout=5) as resp:
                exp_res = json.loads(resp.read().decode("utf-8"))
            self.assertEqual(exp_res["record_count"], 2)
            self.assertTrue(Path(exp_res["export_path"]).is_file())
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)


    def test_m8_online_mutex_batch_withholds_srm_until_late_yields_confirmed(self) -> None:
        """TRAP-61/63 end-to-end: retries dedupe, totals reconcile, SRM waits on yield evidence."""
        pipeline = LockerExperimentPipeline(self.settings)
        pipeline.bootstrap_defaults()
        batch_file = self.sample_dir / "online_mutex_reconciliation_batch.json"
        result = pipeline.run_batch_file(batch_file=batch_file)

        exposure = result.exposure_report
        self.assertIsNotNone(exposure)
        # 21 request rows on 2 layers but only 20 distinct requests: the retry
        # duplicates one receipt on each of the two layers.
        self.assertEqual(exposure.receipt_duplicate_count, 2)
        self.assertEqual(exposure.receipt_inserted_count, 20 * 2)

        by_layer = {item.layer_id: item for item in exposure.layers}
        face = by_layer["layer_face_wakeup"]
        qr = by_layer["layer_qr_shortcut"]
        # Cabinet totals reconcile against distinct request count on both layers.
        self.assertTrue(face.totals_balanced)
        self.assertTrue(qr.totals_balanced)
        self.assertEqual(face.total_unique_exposures, 20)
        self.assertEqual(qr.total_unique_exposures, 20)
        # Four mutex yields exist; the yielded layer holds the PENDING credentials.
        self.assertGreaterEqual(face.pending_yield_count + qr.pending_yield_count, 4)
        # SRM is withheld while evidence is pending, even if naive math looks alarming.
        defer_verdicts = {ReconciliationVerdict.PENDING_YIELD_DEFER, ReconciliationVerdict.HEALTHY_PUBLISHABLE}
        self.assertIn(face.verdict, defer_verdicts)
        for decision in result.decisions:
            # The mutex cross-talk itself trips the breaker; regardless, the
            # withheld SRM reasoning must be preserved in the ledger evidence.
            self.assertIn("exposure_reconciliation", decision.evidence)
            evidence_verdict = decision.evidence["exposure_reconciliation"]["verdict"]
            self.assertIn(
                evidence_verdict,
                {item.value for item in defer_verdicts},
            )

        # Now confirm every pending credential and re-run the same batch (idempotent).
        pending = pipeline.exposure_ledger.list_yield_credentials(
            status=YieldCredentialStatus.PENDING
        )
        confirmations = [
            {"credential_id": item.credential_id, "evidence": {"suppression_log": "arrived"}}
            for item in pending
        ]
        payload = json.loads(batch_file.read_text(encoding="utf-8"))
        payload["yield_credential_confirmations"] = confirmations
        second = pipeline.run_batch_payload(payload)
        second_face = next(
            item for item in second.exposure_report.layers if item.layer_id == "layer_face_wakeup"
        )
        second_qr = next(
            item for item in second.exposure_report.layers if item.layer_id == "layer_qr_shortcut"
        )
        # Re-running never double counts: still 20 unique exposures per layer.
        # The first run rolled layers to v2, so all v2 rows are new inserts and
        # only the in-batch retry (one per layer) is a duplicate.
        self.assertEqual(second_face.total_unique_exposures, 20)
        self.assertEqual(second_qr.total_unique_exposures, 20)
        self.assertEqual(second.exposure_report.receipt_duplicate_count, 2)
        for layer_recon in second.exposure_report.layers:
            self.assertEqual(layer_recon.pending_yield_count, 0)
            # With all evidence in, either a healthy read or a genuine pool
            # mismatch is publishable — never a PENDING/TOTAL deferral.
            self.assertIn(
                layer_recon.verdict,
                {
                    ReconciliationVerdict.HEALTHY_PUBLISHABLE,
                    ReconciliationVerdict.SRM_MISMATCH_PUBLISHABLE,
                },
            )
            self.assertIsNotNone(layer_recon.adjusted_srm)

    def test_m8_audit_reconciles_exposure_evidence_in_wal_ledger(self) -> None:
        """Reconciliation audits are persisted and retrievable from the SQLite WAL ledger."""
        pipeline = LockerExperimentPipeline(self.settings)
        pipeline.bootstrap_defaults()
        pipeline.run_batch_file(
            batch_file=self.sample_dir / "online_mutex_reconciliation_batch.json",
        )
        audits = pipeline.exposure_ledger.list_audits()
        self.assertTrue(audits)
        receipts = pipeline.exposure_ledger.list_receipts("layer_face_wakeup", 1)
        self.assertEqual(len(receipts), 20)
        self.assertTrue(all(item.layer_version == 1 for item in receipts))

    def test_m8_version_swap_segregates_receipts_across_rule_generations(self) -> None:
        """TRAP-62 end-to-end: a config swap pins new receipts to the new generation."""
        swap_settings = load_settings(
            data_dir=self.tmp_dir,
            config_dir=self.project_root / "configs",
            db_filename="e2e_swap.sqlite3",
            host="127.0.0.1",
            port=0,
        )
        pipeline = LockerExperimentPipeline(swap_settings)
        pipeline.bootstrap_defaults()
        target_layer_id = "layer_face_wakeup"

        # First batch runs entirely under the v1 rules (the mutex breaker may
        # roll the layer afterwards, but every first-batch receipt is v1).
        pipeline.run_batch_file(
            batch_file=self.sample_dir / "online_mutex_reconciliation_batch.json",
        )
        layer_after_first = pipeline.registry.get_layer(target_layer_id)
        pre_swap_version = layer_after_first.version
        v1 = pipeline.exposure_ledger.list_receipts(target_layer_id, 1)
        self.assertTrue(v1)
        self.assertTrue(all(item.layer_version == 1 for item in v1))
        # The receipt digest is the authoritative pre-swap generation digest;
        # the registry row may already have advanced via the mutex breaker.
        pre_swap_digest = v1[0].config_digest
        self.assertTrue(all(item.config_digest == pre_swap_digest for item in v1))

        # Concurrent config swap (salt rotation) via the optimistic lock.
        from parcel_locker_ab.locker_layer_registry import LayerMutationRequest
        updated = pipeline.registry.update_layer(
            LayerMutationRequest(
                layer_id=target_layer_id,
                expected_version=pre_swap_version,
                hash_salt="salt_face_wakeup_v3_rotated",
            )
        )
        self.assertEqual(updated.version, pre_swap_version + 1)
        self.assertNotEqual(updated.config_digest(), pre_swap_digest)

        # Second batch must book receipts under the new generation without
        # touching or double-writing any v1 row.
        pipeline.run_batch_file(
            batch_file=self.sample_dir / "online_mutex_reconciliation_batch.json",
        )
        v1_after = pipeline.exposure_ledger.list_receipts(target_layer_id, 1)
        v2 = pipeline.exposure_ledger.list_receipts(target_layer_id, updated.version)
        # No mixed-generation receipt: every row carries its own version+digest.
        self.assertEqual(len(v1_after), len(v1))
        self.assertTrue(v2)
        self.assertEqual({item.layer_version for item in v1_after}, {1})
        self.assertEqual({item.layer_version for item in v2}, {updated.version})
        self.assertTrue(all(item.config_digest == pre_swap_digest for item in v1_after))
        self.assertTrue(all(item.config_digest == updated.config_digest() for item in v2))
        keys_v1 = {item.idempotency_key for item in v1_after}
        keys_v2 = {item.idempotency_key for item in v2}
        self.assertTrue(keys_v1.isdisjoint(keys_v2))


    def test_m8_http_exposure_endpoints_support_online_reconciliation(self) -> None:
        """New exposure endpoints expose receipts, yields, confirmation, and reconciliation."""
        server = create_http_server(self.settings, host="127.0.0.1", port=0)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            base_url = f"http://127.0.0.1:{port}"
            batch_payload = json.loads(
                (self.sample_dir / "online_mutex_reconciliation_batch.json").read_text(encoding="utf-8")
            )
            eval_req = Request(
                f"{base_url}/v1/pipeline/evaluate",
                data=json.dumps(batch_payload).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urlopen(eval_req, timeout=5) as resp:
                eval_res = json.loads(resp.read().decode("utf-8"))
            self.assertIn("exposure_reconciliation", eval_res)

            with urlopen(
                f"{base_url}/v1/exposure/receipts?layer_id=layer_face_wakeup&layer_version=1",
                timeout=5,
            ) as resp:
                receipts_res = json.loads(resp.read().decode("utf-8"))
            self.assertEqual(receipts_res["count"], 20)

            with urlopen(
                f"{base_url}/v1/exposure/yields?status=PENDING", timeout=5
            ) as resp:
                yields_res = json.loads(resp.read().decode("utf-8"))
            self.assertGreaterEqual(yields_res["count"], 4)
            credential_id = yields_res["credentials"][0]["credential_id"]

            confirm_req = Request(
                f"{base_url}/v1/exposure/yields/confirm",
                data=json.dumps(
                    {"credential_id": credential_id, "evidence": {"source": "http_test"}}
                ).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urlopen(confirm_req, timeout=5) as resp:
                confirm_res = json.loads(resp.read().decode("utf-8"))
            self.assertEqual(confirm_res["credential"]["status"], "CONFIRMED")

            reconcile_req = Request(
                f"{base_url}/v1/exposure/reconcile",
                data=json.dumps(
                    {
                        "batch_id": "batch_http_reconcile",
                        "layer_ids": ["layer_face_wakeup"],
                        "expected_total_by_layer": {"layer_face_wakeup": 20},
                    }
                ).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urlopen(reconcile_req, timeout=5) as resp:
                reconcile_res = json.loads(resp.read().decode("utf-8"))

            with urlopen(f"{base_url}/v1/exposure/audits", timeout=5) as resp:
                audits_res = json.loads(resp.read().decode("utf-8"))
            audit_ids = {item["audit_id"] for item in audits_res["audits"]}
            self.assertIn(reconcile_res["audit_id"], audit_ids)
            # The registry layer is now the post-breaker generation with no
            # receipts yet, so reconciliation correctly withholds on empty ledger.
            self.assertEqual(reconcile_res["layers"][0]["verdict"], "EMPTY_LEDGER_DEFER")
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)


if __name__ == "__main__":
    unittest.main()
