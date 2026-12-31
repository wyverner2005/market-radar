"""Market Radar P0-P2 — Active Contract Loader & SHA-256 Audit Registry.

Loads the active `scan_trigger_rules_v1_20261227.json` and `scoring_rules_v2_1.json`
contracts at runtime from `MARKET_RADAR_CONTRACTS_DIR` (if configured) or the
repository's bundled `config/contracts/` directory, validates required fields, and
exposes exact version + SHA-256 audit metadata for every P1 and P2 output.
"""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
from typing import Any

DEFAULT_CONTRACTS_DIR = Path(__file__).resolve().parent.parent / "config" / "contracts"
TRIGGER_RULES_FILENAME = "scan_trigger_rules_v1_20261227.json"
SCORING_RULES_FILENAME = "scoring_rules_v2_1.json"
SUPPORTED_SCORING_SHA256 = "8eb9f25327da2d47d002d682687a199b93375aa41abd81edd32935b012b38f8c"
SUPPORTED_TRIGGER_SHA256 = "f4d6e08ec04fafffe2cf15173920d5ddb73a0094ea91b3195ec8677c9e37d45b"


def _sha256_bytes(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def resolve_contracts_dir(contracts_dir: Path | None = None) -> Path:
    if contracts_dir is not None:
        return Path(contracts_dir)
    env_dir = os.environ.get("MARKET_RADAR_CONTRACTS_DIR", "").strip()
    if env_dir:
        return Path(env_dir)
    return DEFAULT_CONTRACTS_DIR


def load_trigger_rules_contract(contracts_dir: Path | None = None) -> tuple[dict[str, Any], dict[str, Any]]:
    """Load and validate scan_trigger_rules contract; fail-closed if missing or corrupt."""
    base = resolve_contracts_dir(contracts_dir)
    path = base / TRIGGER_RULES_FILENAME
    if not path.exists():
        raise FileNotFoundError(f"Required trigger contract missing: {path}")
    raw = path.read_bytes()
    if _sha256_bytes(raw) != SUPPORTED_TRIGGER_SHA256:
        raise ValueError("UNSUPPORTED_TRIGGER_CONTRACT: review implementation before activation")
    data = json.loads(raw.decode("utf-8"))
    if not isinstance(data, dict) or not isinstance(data.get("markets"), dict) or not isinstance(data.get("rules"), dict):
        raise ValueError(f"Invalid trigger contract schema in {path}")
    audit = {
        "file": path.name,
        "contract_version": str(data.get("contract_version") or "unknown"),
        "effective_date_tst": str(data.get("effective_date_tst") or ""),
        "sha256": _sha256_bytes(raw),
    }
    return data, audit


def load_scoring_rules_contract(contracts_dir: Path | None = None) -> tuple[dict[str, Any], dict[str, Any]]:
    """Load and validate scoring_rules_v2_1 contract; fail-closed if missing or corrupt."""
    base = resolve_contracts_dir(contracts_dir)
    path = base / SCORING_RULES_FILENAME
    if not path.exists():
        raise FileNotFoundError(f"Required scoring contract missing: {path}")
    raw = path.read_bytes()
    if _sha256_bytes(raw) != SUPPORTED_SCORING_SHA256:
        raise ValueError("UNSUPPORTED_SCORING_CONTRACT: review implementation before activation")
    data = json.loads(raw.decode("utf-8"))
    if not isinstance(data, dict) or not isinstance(data.get("s_grade_7_mandatory_conditions"), list):
        raise ValueError(f"Invalid scoring contract schema in {path}")
    audit = {
        "file": path.name,
        "schema_version": str(data.get("schema_version") or "1.0.0"),
        "rules_version": str(data.get("rules_version") or "unknown"),
        "effective_date_utc": str(data.get("effective_date_utc") or ""),
        "sha256": _sha256_bytes(raw),
    }
    return data, audit


def load_active_contracts(contracts_dir: Path | None = None) -> dict[str, Any]:
    """Load both active trigger & scoring contracts together with combined SHA-256 audit."""
    trigger_data, trigger_audit = load_trigger_rules_contract(contracts_dir)
    scoring_data, scoring_audit = load_scoring_rules_contract(contracts_dir)
    return {
        "trigger_rules": trigger_data,
        "scoring_rules": scoring_data,
        "contract_audit": {
            "trigger_rules": trigger_audit,
            "scoring_rules": scoring_audit,
        },
    }
