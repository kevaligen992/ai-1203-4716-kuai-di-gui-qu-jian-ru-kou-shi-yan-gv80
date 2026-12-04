"""Runtime settings and policy JSON loader for parcel_locker_ab."""

from __future__ import annotations

from dataclasses import dataclass
import json
import os
from pathlib import Path
from typing import Any


@dataclass(frozen=True)
class RuntimeSettings:
    """Resolved filesystem, HTTP, and threshold settings."""

    host: str
    port: int
    data_dir: Path
    config_dir: Path
    db_path: Path
    log_level: str
    layers_policy_path: Path
    guardrail_thresholds_path: Path

    def ensure_directories(self) -> None:
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)

    def load_layers_policy(self) -> dict[str, Any]:
        return load_json_object(self.layers_policy_path)

    def load_guardrail_thresholds(self) -> dict[str, Any]:
        return load_json_object(self.guardrail_thresholds_path)


def discover_project_root() -> Path:
    """Locate the project root containing configs/ from package location."""
    here = Path(__file__).resolve()
    for candidate in (here.parent.parent.parent, Path.cwd()):
        if (candidate / "configs").is_dir():
            return candidate
    return here.parent.parent.parent


def load_json_object(path: Path) -> dict[str, Any]:
    """Read a UTF-8 JSON file and validate that its root is an object."""
    if not path.is_file():
        raise FileNotFoundError(f"Configuration file not found: {path}")
    with path.open("r", encoding="utf-8") as handle:
        payload = json.load(handle)
    if not isinstance(payload, dict):
        raise ValueError(f"Expected JSON object in {path}, got {type(payload).__name__}")
    return payload


def load_settings(
    data_dir: str | Path | None = None,
    config_dir: str | Path | None = None,
    db_filename: str | None = None,
    host: str | None = None,
    port: int | None = None,
) -> RuntimeSettings:
    """Build RuntimeSettings from explicit arguments or environment variables."""
    root = discover_project_root()
    resolved_host = host or os.environ.get("LOCKER_AB_HOST", "127.0.0.1")
    port_raw = str(port) if port is not None else os.environ.get("LOCKER_AB_PORT", "18335")
    resolved_port = int(port_raw)
    if resolved_port < 0 or resolved_port > 65535:
        raise ValueError(f"Invalid TCP port: {resolved_port}")

    resolved_data = Path(
        data_dir if data_dir is not None else os.environ.get("LOCKER_AB_DATA_DIR", str(root / "data"))
    ).resolve()
    resolved_cfg = Path(
        config_dir if config_dir is not None else os.environ.get("LOCKER_AB_CONFIG_DIR", str(root / "configs"))
    ).resolve()
    resolved_db_name = db_filename or os.environ.get("LOCKER_AB_DB_FILENAME", "parcel_locker_ab.sqlite3")
    resolved_db = resolved_data / resolved_db_name
    log_level = os.environ.get("LOCKER_AB_LOG_LEVEL", "INFO").upper()

    return RuntimeSettings(
        host=resolved_host,
        port=resolved_port,
        data_dir=resolved_data,
        config_dir=resolved_cfg,
        db_path=resolved_db,
        log_level=log_level,
        layers_policy_path=resolved_cfg / "layers_policy.json",
        guardrail_thresholds_path=resolved_cfg / "guardrail_thresholds.json",
    )
