"""Command-line interface for parcel_locker_ab."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
from typing import Sequence

from parcel_locker_ab.http_api import create_http_server
from parcel_locker_ab.pipeline import LockerExperimentPipeline
from parcel_locker_ab.settings import load_settings


def build_parser() -> argparse.ArgumentParser:
    """Construct argparse CLI with subcommands for server, batch run, ledger, and export."""
    parser = argparse.ArgumentParser(
        prog="parcel-locker-ab",
        description="Parcel locker pickup-entry orthogonal A/B splitter, SRM auditor, and breaker CLI.",
    )
    parser.add_argument("--data-dir", help="Override SQLite and snapshot storage directory")
    parser.add_argument("--config-dir", help="Override configs/ directory path")
    parser.add_argument("--db-filename", help="Override SQLite database filename")

    subparsers = parser.add_subparsers(dest="command", required=True)

    serve_cmd = subparsers.add_parser("serve", help="Start stdlib ThreadingHTTPServer API")
    serve_cmd.add_argument("--host", default=None, help="Bind host address")
    serve_cmd.add_argument("--port", type=int, default=None, help="Bind TCP port")

    batch_cmd = subparsers.add_parser(
        "run-batch",
        help="Run end-to-end split, mutex, SRM, guardrail, breaker, and decision ledger",
    )
    batch_cmd.add_argument("--input", required=True, help="Path to batch JSON file")
    batch_cmd.add_argument("--history", default=None, help="Optional historical calibration JSON file")
    batch_cmd.add_argument("--export", default=None, help="Optional atomic JSON export file path")
    batch_cmd.add_argument("--reset-db", action="store_true", help="Remove existing SQLite file before run")

    inspect_cmd = subparsers.add_parser("inspect-ledger", help="Display persisted decision records")
    inspect_cmd.add_argument("--layer-id", default=None, help="Filter by layer_id")
    inspect_cmd.add_argument("--batch-id", default=None, help="Filter by batch_id")
    inspect_cmd.add_argument("--limit", type=int, default=20, help="Maximum records to display")

    export_cmd = subparsers.add_parser(
        "export-decision",
        help="Atomically export decision ledger records to a checksummed JSON file",
    )
    export_cmd.add_argument("--output", required=True, help="Destination JSON file path")
    export_cmd.add_argument("--layer-id", default=None, help="Optional layer filter")
    export_cmd.add_argument("--batch-id", default=None, help="Optional batch filter")

    return parser


def _maybe_reset_db(db_path: Path) -> None:
    for suffix in ("", "-wal", "-shm"):
        candidate = Path(f"{db_path}{suffix}")
        if candidate.exists():
            candidate.unlink()


def main(argv: Sequence[str] | None = None) -> int:
    """Parse CLI arguments and dispatch requested operation."""
    parser = build_parser()
    args = parser.parse_args(argv)
    settings = load_settings(
        data_dir=args.data_dir,
        config_dir=args.config_dir,
        db_filename=args.db_filename,
    )

    if args.command == "serve":
        server = create_http_server(settings=settings, host=args.host, port=args.port)
        actual_host, actual_port = server.server_address[:2]
        sys.stdout.write(
            json.dumps(
                {
                    "event": "server_started",
                    "host": actual_host,
                    "port": actual_port,
                    "db_path": str(settings.db_path),
                },
                ensure_ascii=False,
            )
            + "\n"
        )
        sys.stdout.flush()
        try:
            server.serve_forever()
        finally:
            server.server_close()
        return 0

    if args.command == "run-batch":
        if args.reset_db:
            _maybe_reset_db(settings.db_path)
        pipeline = LockerExperimentPipeline(settings=settings)
        pipeline.bootstrap_defaults()
        output = pipeline.run_batch_file(
            batch_file=args.input,
            history_file=args.history,
            export_path=args.export,
        )
        sys.stdout.write(json.dumps(output.to_dict(), ensure_ascii=False, indent=2) + "\n")
        return 0

    if args.command == "inspect-ledger":
        pipeline = LockerExperimentPipeline(settings=settings)
        records = pipeline.decision_log.list_decisions(
            layer_id=args.layer_id,
            batch_id=args.batch_id,
            limit=args.limit,
        )
        payload = {
            "count": len(records),
            "verdict_summary": pipeline.decision_log.summarize_verdicts(),
            "decisions": [item.to_dict() for item in records],
        }
        sys.stdout.write(json.dumps(payload, ensure_ascii=False, indent=2) + "\n")
        return 0

    if args.command == "export-decision":
        pipeline = LockerExperimentPipeline(settings=settings)
        envelope = pipeline.decision_log.export_decisions_atomic(
            target_path=args.output,
            layer_id=args.layer_id,
            batch_id=args.batch_id,
        )
        sys.stdout.write(json.dumps(envelope.to_dict(), ensure_ascii=False, indent=2) + "\n")
        return 0

    parser.error(f"Unsupported command: {args.command}")
    return 2
