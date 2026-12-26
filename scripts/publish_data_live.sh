#!/usr/bin/env bash
# Market Radar V2.0 — Helper for Decision A (Single-commit orphan `data-live` branch)
# Keeps `main` clean (code + taxonomy/ only) while persisting latest site/data/ across runs.
#
# Usage:
#   scripts/publish_data_live.sh restore   # Pull existing site/data/ from origin/data-live before ETL
#   scripts/publish_data_live.sh publish "data(tw): autonomous snapshot 2026-12-23"

set -euo pipefail

CMD="${1:-}"
MSG="${2:-data: autonomous snapshot}"
BRANCH="data-live"

case "$CMD" in
  restore)
    if git ls-remote --exit-code --heads origin "$BRANCH" >/dev/null 2>&1; then
      echo "[data-live] Restoring existing site/data/ from origin/$BRANCH..."
      git fetch --depth=1 origin "$BRANCH"
      rm -rf site/data
      mkdir -p site/data
      git archive "origin/$BRANCH" | tar -x -C site/data
      echo "[data-live] Restored $(du -sh site/data | cut -f1)."
    else
      echo "[data-live] Branch origin/$BRANCH does not exist yet; keeping workspace site/data/ if present."
      mkdir -p site/data
    fi
    python3 -m etl.repair_stock_dex
    ;;

  publish)
    if [ ! -d site/data ] || [ -z "$(ls -A site/data)" ]; then
      echo "[data-live] ERROR: site/data is empty; refusing to publish." >&2
      exit 1
    fi
    python3 -m etl.repair_stock_dex
    TMP_DIR="$(mktemp -d)"
    trap 'rm -rf "$TMP_DIR"' EXIT
    cp -R site/data/. "$TMP_DIR/"
    REMOTE_URL="$(git remote get-url origin)"
    EXTRA_HDR="$(git config --get http.https://github.com/.extraheader || true)"
    (
      cd "$TMP_DIR"
      git init -b "$BRANCH" >/dev/null
      git config user.name "market-radar-bot"
      git config user.email "market-radar-bot@users.noreply.github.com"
      if [ -n "$EXTRA_HDR" ]; then
        git config http.https://github.com/.extraheader "$EXTRA_HDR"
      fi
      git add -A
      git commit -q -m "$MSG"
      git remote add origin "$REMOTE_URL"
      git push --force origin "$BRANCH:$BRANCH"
    )
    echo "[data-live] Published single-commit snapshot ($(du -sh site/data | cut -f1)) to origin/$BRANCH."
    ;;

  *)
    echo "Usage: $0 {restore|publish [commit_message]}" >&2
    exit 2
    ;;
esac
