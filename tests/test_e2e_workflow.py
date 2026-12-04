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


if __name__ == "__main__":
    unittest.main()
