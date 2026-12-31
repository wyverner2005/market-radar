"""Three-way market-scoped merge for the public data-live snapshot.
Reject same-market concurrent edits; preserve other markets. No private state is accepted.
Supports `--health-only` mode for restricted SOURCE_ERROR/STALE manifest updates that
cryptographically prove all market quote/chart content hashes are 100% unchanged.
"""
import argparse
import hashlib
import json
from pathlib import Path

SHARED = {"manifest.json", "structure_scan_status.json"}
HEALTH_ONLY_ALLOWED_STATUSES = {"SOURCE_ERROR", "STALE", "PARTIAL_COVERAGE"}


def read_json(path: Path) -> dict:
    if not path.exists():
        return {}
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict):
        raise ValueError(f"Invalid JSON: {path.name}")
    return value


def belongs(path: Path, markets: set[str]) -> bool:
    name = path.name
    if any(
        name
        in {
            f"latest_{m}.json",
            f"concepts_{m}.json",
            f"charts_{m}.json",
            f"replay_{m}.json",
            f"structure_events_{m}.json",
            f"structure_state_{m}.json",
        }
        for m in markets
    ):
        return True
    if path.parts[0] == "charts" and len(path.parts) > 2 and path.parts[1] in markets:
        return True
    if path.parts[0] == "snapshots" and len(path.parts) > 2 and path.stem in markets:
        return True
    if path.parts[0] == "stock-dex" and len(path.parts) > 2 and markets & {"tw", "us"}:
        if path.parts[1] in ("profiles", "events") and path.parts[2] in markets:
            return True
        if path.parts[1] == "index" and path.stem in markets:
            return True
        if path.parts[1] == "themes":
            return True
    if path.as_posix() == "stock-dex/manifest.json" and markets & {"tw", "us"}:
        return True
    if "crypto" in markets and name in {"crypto_chart_index.json", "crypto_rs_history.json"}:
        return True
    if "global" in markets and name == "global.json":
        return True
    return bool(markets & {"tw", "us"} and name == "alpha_radar_concepts.json")


def files(path: Path) -> set[Path]:
    if not path.exists():
        return set()
    return {p.relative_to(path) for p in path.rglob("*") if p.is_file() and ".git" not in p.relative_to(path).parts}


def content(path: Path) -> bytes | None:
    return path.read_bytes() if path.is_file() else None


def _sha256_or_none(data: bytes | None) -> str | None:
    return hashlib.sha256(data).hexdigest() if data is not None else None


def verify_health_only_content_unchanged(base: Path, local: Path, remote: Path, markets: set[str]) -> dict[str, str]:
    """Prove every non-manifest market quote/chart file hash is identical across base, local, and remote."""
    checked_hashes: dict[str, str] = {}
    all_paths = sorted(files(base) | files(local) | files(remote))
    for path in all_paths:
        if path.as_posix() in SHARED or not belongs(path, markets):
            continue
        h_base = _sha256_or_none(content(base / path))
        h_local = _sha256_or_none(content(local / path))
        h_remote = _sha256_or_none(content(remote / path))
        if h_base != h_local:
            raise RuntimeError(
                f"HEALTH_ONLY_CONTENT_HASH_CHANGED:{path.as_posix()}:base={h_base}!=local={h_local}"
            )
        if h_remote != h_base:
            raise RuntimeError(
                f"HEALTH_ONLY_REMOTE_CONTENT_DIVERGED:{path.as_posix()}:base={h_base}!=remote={h_remote}"
            )
        if h_base is not None:
            checked_hashes[path.as_posix()] = h_base
    return checked_hashes


def reject_watermark_regression(base_entry: dict | None, local_entry: dict | None, market: str) -> None:
    """A fresh lease isn't permission to publish an older market generation."""
    if not isinstance(base_entry, dict) or not isinstance(local_entry, dict):
        return
    def stamps(entry):
        keys = ("as_of_date", "market_data_as_of_utc", "latest_closed_candle_utc", "as_of_4h_utc")
        vals = {k: entry.get(k) for k in keys}
        by_tf = entry.get("latest_closed_bar_utc")
        if isinstance(by_tf, dict):
            vals.update({f"tf:{k}": v for k, v in by_tf.items()})
        return vals
    old, new = stamps(base_entry), stamps(local_entry)
    for key, val in old.items():
        if not isinstance(val, str) or not val:
            continue
        nxt = new.get(key)
        if not isinstance(nxt, str) or not nxt or nxt < val:
            raise RuntimeError(f"WATERMARK_REGRESSION:{market}:{key}:{val}->{nxt}")


def merge_snapshot(base: Path, local: Path, remote: Path, markets: set[str], *, health_only: bool = False) -> dict | None:
    if health_only:
        # 1. Cryptographically prove zero market quote/chart files changed!
        verified_hashes = verify_health_only_content_unchanged(base, local, remote, markets)
        # 2. Only update manifest.json for scoped markets, and ONLY for degraded health states.
        a, b, c = [read_json(p / "manifest.json") for p in (base, local, remote)]
        if not b:
            raise RuntimeError("HEALTH_ONLY_MISSING_LOCAL_MANIFEST")
        for market in sorted(markets):
            base_val = (a.get("markets") or {}).get(market)
            local_val = (b.get("markets") or {}).get(market)
            remote_val = (c.get("markets") or {}).get(market)
            if local_val is None:
                raise RuntimeError(f"REFUSE_MARKET_DELETE:manifest.json:{market}")
            fs = str(local_val.get("freshness_status") or "").strip().upper()
            if fs not in HEALTH_ONLY_ALLOWED_STATUSES:
                raise RuntimeError(
                    f"HEALTH_ONLY_INVALID_STATUS:{market}:freshness_status={fs} not in {sorted(HEALTH_ONLY_ALLOWED_STATUSES)}"
                )
            if remote_val != base_val and remote_val != local_val:
                raise RuntimeError(f"CONCURRENT_SAME_MARKET:manifest.json:{market}")
            c.setdefault("markets", {})[market] = local_val
        if not c:
            c = dict(b)
        for key, value in b.items():
            if key != "markets" and (key not in c or key in {"generated_at_utc", "data_generated_at_utc", "updated_at_utc"}):
                c[key] = max(str(c[key]), str(value)) if key in c else value
        (remote / "manifest.json").write_text(json.dumps(c, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
        return {
            "mode": "health_only",
            "markets": sorted(markets),
            "verified_unchanged_files_count": len(verified_hashes),
            "verified_unchanged_sha256_digest": hashlib.sha256(
                json.dumps(verified_hashes, sort_keys=True, separators=(",", ":")).encode("utf-8")
            ).hexdigest(),
        }

    for name in SHARED:
        a, b, c = [read_json(p / name) for p in (base, local, remote)]
        if not b:
            continue
        for market in markets:
            base_val = (a.get("markets") or {}).get(market)
            local_val = (b.get("markets") or {}).get(market)
            remote_val = (c.get("markets") or {}).get(market)
            if local_val == base_val:
                continue
            if remote_val != base_val and remote_val != local_val:
                raise RuntimeError(f"CONCURRENT_SAME_MARKET:{name}:{market}")
            if local_val is None:
                raise RuntimeError(f"REFUSE_MARKET_DELETE:{name}:{market}")
            if name == "manifest.json":
                reject_watermark_regression(base_val, local_val, market)
            c.setdefault("markets", {})[market] = local_val
        if not c:
            c = dict(b)
        for key, value in b.items():
            if key != "markets" and (key not in c or key in {"generated_at_utc", "data_generated_at_utc", "updated_at_utc"}):
                c[key] = max(str(c[key]), str(value)) if key in c else value
        (remote / name).write_text(json.dumps(c, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    for path in sorted(files(base) | files(local)):
        if path.as_posix() in SHARED or not belongs(path, markets):
            continue
        a, b, c = [content(p / path) for p in (base, local, remote)]
        if a == b:
            continue
        if c != a and c != b:
            raise RuntimeError(f"CONCURRENT_SNAPSHOT_FILE:{path}")
        target = remote / path
        if b is None:
            target.unlink(missing_ok=True)
            continue
        # State has only public, program-derived information; never export private alias IDs.
        if path.name.startswith("structure_state_"):
            state = json.loads(b)
            if state.get("compat_map") or state.get("compat_count"):
                raise RuntimeError("PRIVATE_COMPAT_STATE_NOT_PUBLIC")
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(b)
    return None


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--health-only", action="store_true", help="Restricted health-only manifest update proving all market content hashes unchanged")
    for name in ("base", "local", "remote"):
        p.add_argument(name, type=Path)
    p.add_argument("markets")
    args = p.parse_args()
    markets = set(args.markets.split(","))
    if not markets or not markets <= {"tw", "us", "crypto", "global"}:
        raise ValueError("Explicit valid market scope required")
    proof = merge_snapshot(args.base, args.local, args.remote, markets, health_only=args.health_only)
    if proof is not None:
        print(json.dumps(proof, ensure_ascii=False))
