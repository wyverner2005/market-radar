#!/usr/bin/env bash
# Independent Legal Non-US Push-Only Crypto Worker (P0 + P1, V2.3.2 Hardened)
#
# SECURITY PRINCIPLE:
#   NEVER register a personal computer as a GitHub Actions Self-Hosted Runner on a
#   PUBLIC repository (wyverner2005/market-radar), because untrusted fork PRs could
#   execute arbitrary code on the host.
#
#   Instead, run this standalone push-only script inside a private non-US/Taiwan
#   environment (e.g., private GCP Cloud Run Job in asia-east1, private VPS, or
#   private cron container) using a single-repo fine-grained GitHub PAT scoped ONLY to
#   `contents: write` on `wyverner2005/market-radar` (`data-live` branch snapshots),
#   stored in Secret Manager with `main` branch protection enabled.
#
#   For GCS durable SQLite + generation-fenced lock (preventing dual writers), see:
#   `delivery_v232/BINANCE_INDEPENDENT_WORKER_SPEC_V2_3_2.md`.
#
# Required env:
#   MARKET_RADAR_REPO_DIR   Path to local clone of wyverner2005/market-radar (default: script parent)
#   GITHUB_PUSH_TOKEN       Optional fine-grained PAT for pushing to origin/data-live (if SSH key not used)

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="${MARKET_RADAR_REPO_DIR:-$(cd "${SCRIPT_DIR}/.." && pwd)}"
cd "${REPO_DIR}"

echo "[NON-US-WORKER] $(date -u +%Y-%m-%dT%H:%M:%SZ) Starting legal Binance USDT-M Perpetuals P0+P1 sync..."

# 1. Restore latest durable data-live snapshots & P1 durable state checkpoints
bash scripts/publish_data_live.sh restore

# 2. Run P0 Binance USDT-M Perpetuals ETL + P1 Zero-LLM CHoCH/BOS Structure Scan
python3 -u -m etl.run_pipeline --market crypto --allow-stale-manifest --run-p1

# 3. Verify unified fail-closed manifest validator + full 1D/4H/30M snapshot consistency BEFORE any publish!
AS_OF="$(python3 -c 'import json; m=json.load(open("site/data/manifest.json", encoding="utf-8")).get("markets", {}).get("crypto", {}); print(m.get("market_data_as_of_utc") or m.get("as_of_4h_utc") or "unknown")')"
STATUS="$(python3 -c 'import json; m=json.load(open("site/data/manifest.json", encoding="utf-8")).get("markets", {}).get("crypto", {}); print(m.get("freshness_status", "UNKNOWN"))')"

if python3 -m etl.verify_update_chain --market crypto --publish-gate --output crypto_worker_gate_report.json; then
  echo "[NON-US-WORKER] Unified publish gate PASS (status=${STATUS}, as_of_4h=${AS_OF}). Publishing snapshot..."
  bash scripts/publish_data_live.sh publish "data(crypto): non-us worker snapshot ${AS_OF} (${STATUS})" crypto
  exit 0
fi

echo "[NON-US-WORKER] Unified publish gate FAILED (status=${STATUS}, as_of_4h=${AS_OF})." >&2
case "${STATUS}" in
  SOURCE_ERROR|STALE|PARTIAL_COVERAGE)
    echo "[NON-US-WORKER] Executing restricted health-only publish (proves all market/chart content hashes unchanged)..." >&2
    bash scripts/publish_data_live.sh publish-health "data(crypto): non-us worker mark ${STATUS} (preserved ${AS_OF})" crypto
    exit 1
    ;;
  *)
    echo "[NON-US-WORKER] ERROR: Refusing publish for unexpected/inconsistent status=${STATUS}; last valid data preserved." >&2
    exit 1
    ;;
esac
