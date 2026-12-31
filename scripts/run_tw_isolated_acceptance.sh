#!/usr/bin/env bash
# Isolated Taiwan Equities No-Publish Acceptance Runner (P0-4, V2.3.2.1)
#
# Runs the Taiwan pipeline + strict pre-publish gate (`--publish-gate`) + full isolated
# Git/HTTP chain verifier + SHA-256 evidence manifest in an isolated local workspace
# WITHOUT pushing to `data-live`, WITHOUT triggering GitHub Pages deployment, and
# WITHOUT modifying production state.
#
# Usage:
#   bash scripts/run_tw_isolated_acceptance.sh [output_acceptance_json] [output_publish_gate_json] [output_evidence_json]
#
# Notes:
#   - Does NOT require US or Crypto/Binance data or DBs.
#   - Do NOT spam rate-limited endpoints if upstream Yahoo/TWSE/TPEx are returning 429/stale.
#   - Set MARKET_RADAR_ALLOW_FRESH_DB_INIT=1 only when explicitly bootstrapping a brand-new empty DB.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
OUT_REPORT="${1:-tw_acceptance_report.json}"
OUT_GATE="${2:-tw_publish_gate_report.json}"
OUT_EVIDENCE="${3:-tw_evidence_manifest.json}"

cd "${REPO_DIR}"
echo "[TW-ISOLATED-ACCEPTANCE] $(date -u +%Y-%m-%dT%H:%M:%SZ) Running isolated TW pipeline (NO PUBLISH)..."

python3 -u -m etl.run_pipeline --market tw --backfill-days 60 --max-1h-seconds 120 --run-p1

echo "[TW-ISOLATED-ACCEPTANCE] Running strict pre-publish gate (--publish-gate) -> ${OUT_GATE}..."
python3 -m etl.verify_update_chain --market tw --publish-gate --output "${OUT_GATE}"

echo "[TW-ISOLATED-ACCEPTANCE] Running full isolated Git/HTTP chain verifier -> ${OUT_REPORT}..."
python3 -m etl.verify_update_chain --market tw --output "${OUT_REPORT}"

echo "[TW-ISOLATED-ACCEPTANCE] Recording SHA-256 evidence manifest -> ${OUT_EVIDENCE}..."
python3 - "${OUT_GATE}" "${OUT_REPORT}" "${OUT_EVIDENCE}" <<'PY'
import hashlib, json, sys
from datetime import datetime, timezone
from pathlib import Path

gate_p, acc_p, out_p = Path(sys.argv[1]), Path(sys.argv[2]), Path(sys.argv[3])
targets = [
    gate_p,
    acc_p,
    Path("data/market_radar.sqlite3"),
    Path("site/data/manifest.json"),
    Path("site/data/latest_tw.json"),
    Path("site/data/charts/tw/top.json"),
] + [Path(f"site/data/charts/tw/s{i}.json") for i in range(32)]

files = {}
for p in targets:
    if p.exists():
        h = hashlib.sha256()
        with p.open("rb") as fh:
            for chunk in iter(lambda: fh.read(1024 * 1024), b""):
                h.update(chunk)
        files[str(p)] = {"exists": True, "bytes": p.stat().st_size, "sha256": h.hexdigest()}
    else:
        files[str(p)] = {"exists": False, "bytes": 0, "sha256": None}

manifest = {
    "schema_version": "1.0.0",
    "mode": "TW_ISOLATED_ACCEPTANCE_NO_PUBLISH",
    "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    "files": files,
}
out_p.parent.mkdir(parents=True, exist_ok=True)
out_p.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
PY

echo "[TW-ISOLATED-ACCEPTANCE] PASS (NO-PUBLISH mode: zero git push / zero data-live changes)."
