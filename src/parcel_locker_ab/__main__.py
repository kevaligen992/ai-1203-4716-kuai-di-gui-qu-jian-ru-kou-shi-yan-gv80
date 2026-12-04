"""Executable entry point for `python3 -m parcel_locker_ab`."""

from __future__ import annotations

import os
import sys
from typing import Sequence

from parcel_locker_ab import __version__
from parcel_locker_ab.cli import main as cli_main

MIN_PYTHON = (3, 11)


def validate_runtime_environment() -> tuple[bool, str]:
    """Verify Python interpreter version and writable execution prerequisites."""
    if sys.version_info < MIN_PYTHON:
        current = f"{sys.version_info.major}.{sys.version_info.minor}"
        return False, f"parcel_locker_ab {__version__} requires Python >= 3.11 (found {current})."
    data_dir = os.environ.get("LOCKER_AB_DATA_DIR", "").strip()
    if data_dir and os.path.isfile(data_dir):
        return False, f"LOCKER_AB_DATA_DIR points to a regular file instead of directory: {data_dir}"
    return True, "ok"


def run_entrypoint(argv: Sequence[str] | None = None) -> int:
    """Invoke CLI parser and translate unhandled runtime errors into exit codes."""
    effective_args = list(argv) if argv is not None else sys.argv[1:]
    ok, message = validate_runtime_environment()
    if not ok:
        sys.stderr.write(f"{message}\n")
        return 2
    try:
        return cli_main(effective_args)
    except KeyboardInterrupt:
        sys.stderr.write("Interrupted by user signal.\n")
        return 130
    except FileNotFoundError as exc:
        sys.stderr.write(f"Missing input or config file: {exc}\n")
        return 3
    except Exception as exc:
        sys.stderr.write(f"Fatal execution error: {exc}\n")
        return 1


if __name__ == "__main__":
    raise SystemExit(run_entrypoint())
