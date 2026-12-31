#!/usr/bin/env bash
# Market-scoped three-way snapshot publication. No blind force push.
# Supports `publish-health` for restricted SOURCE_ERROR/STALE manifest updates
# that prove all market quote/chart content hashes are 100% unchanged.
set -euo pipefail
CMD="${1:-}"
MSG="${2:-data: autonomous snapshot}"
MARKETS="${3:-}"
BRANCH=data-live
GIT_DIR="$(git rev-parse --absolute-git-dir)"
BASE_REF_FILE="$GIT_DIR/market-radar-restore-ref"
BASE_REF="refs/market-radar/restore"
REMOTE_REF="refs/market-radar/publish-remote"
case "$CMD" in
  restore)
    if git ls-remote --exit-code --heads origin "$BRANCH" >/dev/null 2>&1; then
      git fetch --depth=1 origin "+refs/heads/$BRANCH:$BASE_REF"
      git rev-parse "$BASE_REF" > "$BASE_REF_FILE"
      mkdir -p site/data
      # Extract to a temporary directory before replacing previously valid local data.
      TMP="$(mktemp -d)"
      trap 'rm -rf "$TMP"' EXIT
      git archive "$BASE_REF" | tar -x -C "$TMP"
      rm -rf site/data
      mkdir -p site/data
      cp -a "$TMP/." site/data/
    else
      # Only explicit NO branch (exit 2) permits bootstrap, network failures must fail.
      set +e
      git ls-remote --exit-code --heads origin "$BRANCH" >/dev/null 2>&1
      rc=$?
      set -e
      [ "$rc" = 2 ] || exit "$rc"
      printf 'EMPTY\n' > "$BASE_REF_FILE"
      mkdir -p site/data
    fi
    python3 -m etl.repair_stock_dex
    ;;
  publish|publish-health)
    [[ -n "$MARKETS" && -s "$BASE_REF_FILE" && -d site/data ]] || {
      echo "Explicit market scope and successful restore required" >&2; exit 1; }
    MERGE_FLAGS=()
    if [[ "$CMD" = "publish-health" ]]; then
      MERGE_FLAGS+=(--health-only)
    fi
    ROOT="$(pwd)"
    BASE="$(cat "$BASE_REF_FILE")"
    TMP="$(mktemp -d)"
    trap 'rm -rf "$TMP"' EXIT
    mkdir "$TMP/base"
    if [[ "$BASE" != EMPTY ]]; then git archive "$BASE" | tar -x -C "$TMP/base"; fi
    REMOTE_URL="$(git remote get-url origin)"
    EXTRA_HDR="$(git config --get http.https://github.com/.extraheader || true)"
    for attempt in 1 2 3; do
      rm -rf "$TMP/remote"; mkdir "$TMP/remote"
      if git ls-remote --exit-code --heads origin "$BRANCH" >/dev/null 2>&1; then
        git fetch --depth=1 origin "+refs/heads/$BRANCH:$REMOTE_REF"
        OBSERVED="$(git rev-parse "$REMOTE_REF")"
        git archive "$OBSERVED" | tar -x -C "$TMP/remote"
      else
        set +e
        git ls-remote --exit-code --heads origin "$BRANCH" >/dev/null 2>&1
        rc=$?
        set -e
        [ "$rc" = 2 ] || exit "$rc"
        [ "$BASE" = EMPTY ] || { echo "Remote snapshot disappeared" >&2; exit 1; }
        OBSERVED=""
      fi
      python3 -m etl.merge_data_snapshot "${MERGE_FLAGS[@]}" "$TMP/base" "$ROOT/site/data" "$TMP/remote" "$MARKETS"
      # Orphan snapshot retained to avoid indefinitely growing binary data history.
      if (
        cd "$TMP/remote"
        git init -q -b "$BRANCH"
        git config user.name market-radar-bot
        git config user.email market-radar-bot@users.noreply.github.com
        [[ -z "$EXTRA_HDR" ]] || git config http.https://github.com/.extraheader "$EXTRA_HDR"
        git add -A
        git commit -qm "$MSG"
        git remote add origin "$REMOTE_URL"
        git push "--force-with-lease=refs/heads/$BRANCH:$OBSERVED" origin "$BRANCH:$BRANCH"
      ); then
        echo "[data-live] Published (${CMD}) scoped snapshot: $MARKETS"
        exit 0
      fi
      sleep "$attempt"
    done
    echo "Snapshot publish CAS failed; kept local data for retry" >&2
    exit 1
    ;;
  *) echo "Usage: $0 restore | publish|publish-health message tw|us,global|crypto" >&2; exit 2 ;;
esac
