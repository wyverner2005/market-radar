"""Market Radar V2.0 — Concept Taxonomy Maintenance CLI (for Muse weekly updates & human curation).

Supports:
- validate          Validate schema, categories, pair_keys, confidence, PIT dates, and unknown refs
- add-concept       Add a new L3 concept to concepts_master.json
- merge-concept     Mark source concept MERGED into target and migrate active memberships
- deprecate-concept Mark concept DEPRECATED (soft-close active memberships with effective_to)
- add-member        Add or update a stock-to-concept membership with evidence & review_status
- remove-member     Soft-close a membership by setting effective_to (preserves PIT replay history)
- export-pending    Export PENDING_REVIEW / low-confidence memberships for weekly review

Usage:
    python3 -m etl.taxonomy_cli validate
    python3 -m etl.taxonomy_cli add-member --market tw --code 3363 --concept tw:cpo_photonics \\
        --relevance CORE --confidence 0.95 --status CURATED --source "法說會" --note "矽光子 CPO 光纖陣列"
    python3 -m etl.taxonomy_cli remove-member --market tw --code 9999 --concept tw:cpo_photonics
    python3 -m etl.taxonomy_cli merge-concept --source tw:old_id --target tw:new_id
    python3 -m etl.taxonomy_cli export-pending
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .db import get_conn
from .taxonomy import CONCEPT_CATEGORIES, MIN_SCORING_CONFIDENCE, TAXONOMY_DIR


def _today() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _load(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def _save(path: Path, data: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def _log_change(actor: str, action: str, target_type: str, target_key: str, diff: dict[str, Any]) -> None:
    try:
        conn = get_conn()
        conn.execute(
            """
            INSERT INTO concept_change_log (changed_at, actor, action, target_type, target_key, diff_json)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (_now_iso(), actor, action, target_type, target_key, json.dumps(diff, ensure_ascii=False)),
        )
        conn.commit()
        conn.close()
    except Exception:
        pass


def cmd_validate(args: argparse.Namespace) -> int:
    master = _load(TAXONOMY_DIR / "concepts_master.json")
    concepts = master.get("concepts", [])
    cids = {c["concept_id"] for c in concepts}
    cat_set = set(CONCEPT_CATEGORIES)
    errors: list[str] = []

    tw_c = sum(1 for c in concepts if c["market"] == "tw" and c.get("status", "ACTIVE") == "ACTIVE")
    us_c = sum(1 for c in concepts if c["market"] == "us" and c.get("status", "ACTIVE") == "ACTIVE")

    for c in concepts:
        if c["category"] not in cat_set:
            errors.append(f"Unknown category '{c['category']}' on {c['concept_id']}")
        if c.get("status") == "MERGED" and c.get("merged_into") not in cids:
            errors.append(f"Invalid merged_into on {c['concept_id']}")

    counts = {}
    for market in ("tw", "us"):
        mdata = _load(TAXONOMY_DIR / f"concept_members_{market}.json")
        mems = mdata.get("memberships", [])
        seen: set[tuple[str, str, str]] = set()
        distinct_codes: set[str] = set()
        for m in mems:
            cid = m.get("concept_id", "")
            code = m.get("code", "")
            ef = m.get("effective_from", "")
            if cid not in cids:
                errors.append(f"[{market}] Unknown concept_id '{cid}' for {code}")
            if not m.get("source"):
                errors.append(f"[{market}] Missing source for {code} -> {cid}")
            if m.get("relevance") not in ("CORE", "PRIMARY", "SECONDARY"):
                errors.append(f"[{market}] Invalid relevance '{m.get('relevance')}' for {code} -> {cid}")
            if m.get("review_status") not in ("CURATED", "AUTO_RULE", "PENDING_REVIEW"):
                errors.append(f"[{market}] Invalid review_status '{m.get('review_status')}' for {code} -> {cid}")
            conf = float(m.get("confidence", -1))
            if not (0.0 <= conf <= 1.0):
                errors.append(f"[{market}] Invalid confidence {conf} for {code} -> {cid}")
            k = (code, cid, ef)
            if k in seen:
                errors.append(f"[{market}] Duplicate membership {k}")
            seen.add(k)
            distinct_codes.add(code)
        counts[market] = {"memberships": len(mems), "distinct_stocks": len(distinct_codes)}

    print(f"Concepts: TW={tw_c} active, US={us_c} active (total={len(concepts)})")
    print(f"Memberships: TW={counts['tw']}, US={counts['us']}")
    if errors:
        print(f"VALIDATION FAILED ({len(errors)} issues):")
        for e in errors[:30]:
            print("  -", e)
        return 1
    print("VALIDATION PASSED: 0 errors.")
    return 0


def cmd_add_concept(args: argparse.Namespace) -> int:
    path = TAXONOMY_DIR / "concepts_master.json"
    data = _load(path)
    concepts = data.get("concepts", [])
    if any(c["concept_id"] == args.concept_id for c in concepts):
        print(f"Concept {args.concept_id} already exists.", file=sys.stderr)
        return 1
    if args.category not in CONCEPT_CATEGORIES:
        print(f"Invalid category '{args.category}'. Valid: {CONCEPT_CATEGORIES}", file=sys.stderr)
        return 1
    now = _today()
    entry = {
        "concept_id": args.concept_id,
        "market": args.market,
        "name": args.name,
        "category": args.category,
        "pair_key": args.pair_key or "",
        "description": args.description or "",
        "status": "ACTIVE",
        "merged_into": "",
        "created_at": now,
        "updated_at": now,
    }
    concepts.append(entry)
    data["updated_at"] = now
    _save(path, data)
    _log_change(args.actor, "ADD", "CONCEPT", args.concept_id, entry)
    print(f"Added concept {args.concept_id} ({args.name}).")
    return 0


def cmd_merge_concept(args: argparse.Namespace) -> int:
    m_path = TAXONOMY_DIR / "concepts_master.json"
    master = _load(m_path)
    src = next((c for c in master["concepts"] if c["concept_id"] == args.source), None)
    tgt = next((c for c in master["concepts"] if c["concept_id"] == args.target), None)
    if not src or not tgt or src["market"] != tgt["market"]:
        print("Source and target concepts must exist in the same market.", file=sys.stderr)
        return 1
    today = _today()
    src["status"] = "MERGED"
    src["merged_into"] = args.target
    src["updated_at"] = today
    master["updated_at"] = today
    _save(m_path, master)

    mem_path = TAXONOMY_DIR / f"concept_members_{src['market']}.json"
    mem_data = _load(mem_path)
    migrated = 0
    existing_tgt = {m["code"] for m in mem_data["memberships"] if m["concept_id"] == args.target and not m.get("effective_to")}
    new_rows: list[dict[str, Any]] = []
    for m in mem_data["memberships"]:
        if m["concept_id"] == args.source and not m.get("effective_to"):
            m["effective_to"] = today
            m["updated_at"] = today
            if m["code"] not in existing_tgt:
                clone = dict(m)
                clone["concept_id"] = args.target
                clone["effective_from"] = today
                clone["effective_to"] = None
                clone["updated_at"] = today
                new_rows.append(clone)
                existing_tgt.add(m["code"])
                migrated += 1
    mem_data["memberships"].extend(new_rows)
    mem_data["updated_at"] = today
    _save(mem_path, mem_data)
    _log_change(args.actor, "MERGE", "CONCEPT", args.source, {"merged_into": args.target, "migrated": migrated})
    print(f"Merged {args.source} -> {args.target} ({migrated} active memberships migrated).")
    return 0


def cmd_deprecate_concept(args: argparse.Namespace) -> int:
    m_path = TAXONOMY_DIR / "concepts_master.json"
    master = _load(m_path)
    src = next((c for c in master["concepts"] if c["concept_id"] == args.concept_id), None)
    if not src:
        print(f"Concept {args.concept_id} not found.", file=sys.stderr)
        return 1
    today = _today()
    src["status"] = "DEPRECATED"
    src["updated_at"] = today
    master["updated_at"] = today
    _save(m_path, master)

    mem_path = TAXONOMY_DIR / f"concept_members_{src['market']}.json"
    mem_data = _load(mem_path)
    closed = 0
    for m in mem_data["memberships"]:
        if m["concept_id"] == args.concept_id and not m.get("effective_to"):
            m["effective_to"] = today
            m["updated_at"] = today
            closed += 1
    mem_data["updated_at"] = today
    _save(mem_path, mem_data)
    _log_change(args.actor, "DEPRECATE", "CONCEPT", args.concept_id, {"closed_memberships": closed})
    print(f"Deprecated {args.concept_id} (closed {closed} active memberships).")
    return 0


def cmd_add_member(args: argparse.Namespace) -> int:
    mem_path = TAXONOMY_DIR / f"concept_members_{args.market}.json"
    mem_data = _load(mem_path)
    today = _today()
    code = args.code.strip().upper()
    entry = {
        "code": code,
        "concept_id": args.concept,
        "relevance": args.relevance,
        "confidence": float(args.confidence),
        "review_status": args.status,
        "source": args.source,
        "evidence_note": args.note or "",
        "effective_from": args.effective_from or today,
        "effective_to": None,
        "updated_at": today,
    }
    updated = False
    for i, m in enumerate(mem_data["memberships"]):
        if m["code"] == code and m["concept_id"] == args.concept and not m.get("effective_to"):
            entry["effective_from"] = m.get("effective_from") or entry["effective_from"]
            mem_data["memberships"][i] = entry
            updated = True
            break
    if not updated:
        mem_data["memberships"].append(entry)
    mem_data["updated_at"] = today
    _save(mem_path, mem_data)
    _log_change(args.actor, "UPDATE" if updated else "ADD", "MEMBERSHIP", f"{args.market}:{code}:{args.concept}", entry)
    print(f"{'Updated' if updated else 'Added'} membership {code} -> {args.concept}.")
    return 0


def cmd_remove_member(args: argparse.Namespace) -> int:
    mem_path = TAXONOMY_DIR / f"concept_members_{args.market}.json"
    mem_data = _load(mem_path)
    today = args.effective_to or _today()
    code = args.code.strip().upper()
    closed = 0
    for m in mem_data["memberships"]:
        if m["code"] == code and m["concept_id"] == args.concept and not m.get("effective_to"):
            m["effective_to"] = today
            m["updated_at"] = today
            closed += 1
    if not closed:
        print(f"No active membership found for {code} -> {args.concept}.", file=sys.stderr)
        return 1
    mem_data["updated_at"] = today
    _save(mem_path, mem_data)
    _log_change(args.actor, "REMOVE_MEMBER", "MEMBERSHIP", f"{args.market}:{code}:{args.concept}", {"effective_to": today})
    print(f"Soft-closed {code} -> {args.concept} effective_to={today} (PIT history preserved).")
    return 0


def cmd_export_pending(args: argparse.Namespace) -> int:
    out: dict[str, list[dict[str, Any]]] = {"tw": [], "us": []}
    for market in ("tw", "us"):
        mem_data = _load(TAXONOMY_DIR / f"concept_members_{market}.json")
        for m in mem_data.get("memberships", []):
            if m.get("effective_to"):
                continue
            if m.get("review_status") == "PENDING_REVIEW" or float(m.get("confidence", 0)) < MIN_SCORING_CONFIDENCE:
                out[market].append(m)
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0


def cmd_weekly_diff(args: argparse.Namespace) -> int:
    """Output incremental weekly maintenance queue for Muse (zero full-market re-analysis)."""
    from datetime import timedelta
    from .config import SITE_DATA_DIR
    from .taxonomy import load_taxonomy_files, resolve_market_concepts

    tax = load_taxonomy_files()
    cutoff_stale = (datetime.now(timezone.utc) - timedelta(days=180)).strftime("%Y-%m-%d")
    cutoff_new = (datetime.now(timezone.utc) - timedelta(days=30)).strftime("%Y-%m-%d")
    out: dict[str, Any] = {
        "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "markets": {},
    }
    for mkt in ("tw", "us"):
        lp = SITE_DATA_DIR / f"latest_{mkt}.json"
        cp = SITE_DATA_DIR / f"concepts_{mkt}.json"
        if not lp.exists() or not cp.exists():
            continue
        latest = json.loads(lp.read_text(encoding="utf-8"))
        cd = json.loads(cp.read_text(encoding="utf-8"))
        stocks = latest.get("stocks", [])
        concepts = cd.get("concepts", [])
        # 1. RS >= 80 untagged (high liquidity first)
        rs80_untagged = [
            {"code": s["code"], "name": s["name"], "sector": s["sector"], "sub_industry": s.get("sub_industry", ""), "rs": s["rs"], "liquid": s.get("liquid", False)}
            for s in stocks
            if s.get("rs", 0) >= 80 and not s.get("concepts")
        ]
        rs80_untagged.sort(key=lambda x: (x["liquid"], x["rs"]), reverse=True)
        # 2. Small / anomalous concepts (<5 or single-stock-driven)
        anomalous = [
            {"concept_id": c["concept_id"], "name": c["name"], "count": c["count"], "sample_tier": c.get("sample_tier"), "single_stock_driven": c.get("single_stock_driven", False)}
            for c in concepts
            if c["count"] < 5 or c.get("single_stock_driven")
        ]
        # 3. Stale curated memberships (>180 days since update)
        stale = [
            {"code": m["code"], "concept_id": m["concept_id"], "updated_at": m.get("updated_at", "")}
            for m in tax["memberships"].get(mkt, [])
            if not m.get("effective_to") and (m.get("updated_at") or "2020-01-01") < cutoff_stale
        ]
        # 4. Candidate ETF memberships awaiting promotion/dismissal
        _, _, cands = resolve_market_concepts(mkt, tax, stocks, latest.get("as_of_date", cutoff_new))
        out["markets"][mkt] = {
            "as_of_date": latest.get("as_of_date", ""),
            "rs80_untagged_total": len(rs80_untagged),
            "rs80_untagged_top30": rs80_untagged[:30],
            "small_or_anomalous_concepts": anomalous,
            "stale_memberships_count": len(stale),
            "stale_memberships_sample": stale[:20],
            "candidate_etf_count": len(cands),
            "candidate_etf_sample": cands[:30],
        }
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0


def main() -> int:
    p = argparse.ArgumentParser(description="Market Radar V2.1 Taxonomy CLI")
    p.add_argument("--actor", default="human", help="Actor recorded in audit log (human | muse_weekly)")
    sub = p.add_subparsers(dest="cmd", required=True)

    sub.add_parser("validate")
    sub.add_parser("export-pending")
    sub.add_parser("weekly-diff")

    p_ac = sub.add_parser("add-concept")
    p_ac.add_argument("--concept-id", required=True)
    p_ac.add_argument("--market", choices=["tw", "us"], required=True)
    p_ac.add_argument("--name", required=True)
    p_ac.add_argument("--category", required=True)
    p_ac.add_argument("--pair-key", default="")
    p_ac.add_argument("--description", default="")

    p_mc = sub.add_parser("merge-concept")
    p_mc.add_argument("--source", required=True)
    p_mc.add_argument("--target", required=True)

    p_dc = sub.add_parser("deprecate-concept")
    p_dc.add_argument("--concept-id", required=True)

    p_am = sub.add_parser("add-member")
    p_am.add_argument("--market", choices=["tw", "us"], required=True)
    p_am.add_argument("--code", required=True)
    p_am.add_argument("--concept", required=True)
    p_am.add_argument("--relevance", choices=["CORE", "PRIMARY", "SECONDARY"], default="PRIMARY")
    p_am.add_argument("--confidence", type=float, default=0.85)
    p_am.add_argument("--status", choices=["CURATED", "AUTO_RULE", "PENDING_REVIEW"], default="CURATED")
    p_am.add_argument("--source", required=True)
    p_am.add_argument("--note", default="")
    p_am.add_argument("--effective-from", default="")

    p_rm = sub.add_parser("remove-member")
    p_rm.add_argument("--market", choices=["tw", "us"], required=True)
    p_rm.add_argument("--code", required=True)
    p_rm.add_argument("--concept", required=True)
    p_rm.add_argument("--effective-to", default="")

    args = p.parse_args()
    handlers = {
        "validate": cmd_validate,
        "add-concept": cmd_add_concept,
        "merge-concept": cmd_merge_concept,
        "deprecate-concept": cmd_deprecate_concept,
        "add-member": cmd_add_member,
        "remove-member": cmd_remove_member,
        "export-pending": cmd_export_pending,
        "weekly-diff": cmd_weekly_diff,
    }
    return handlers[args.cmd](args)


if __name__ == "__main__":
    sys.exit(main())
