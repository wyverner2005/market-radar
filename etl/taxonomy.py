"""Market Radar V2.0 — Independent Taxonomy & Concept Knowledge Base Loader.

Single Source of Truth lives in versioned JSON files under `taxonomy/`:
- taxonomy/concepts_master.json       (L3 concept definitions across 14 categories)
- taxonomy/concept_members_tw.json    (TW stock-to-concept memberships with provenance & PIT dates)
- taxonomy/concept_members_us.json    (US stock-to-concept memberships with provenance & PIT dates)
- taxonomy/subindustry_map_tw.json    (TW L2 sub-industry classification)
- taxonomy/cross_market_pairs.json    (TW <-> US cross-market concept pairs)
- taxonomy/watchlist_priority.json    (P1 priority tickers for dynamic 1H fetching)

Syncs into SQLite (`dim_concepts`, `concept_memberships`) on each ETL run and
provides strict Point-in-Time membership resolution (`effective_from <= d` and
`effective_to IS NULL OR effective_to >= d`) to prevent lookahead bias in Market Replay.
"""

from __future__ import annotations

import json
import sqlite3
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .config import BASE_DIR

TAXONOMY_DIR = BASE_DIR / "taxonomy"
MIN_SCORING_CONFIDENCE = 0.70

CONCEPT_CATEGORIES: list[str] = [
    "AI 運算與終端",
    "半導體先進製程",
    "PCB 與高階材料",
    "記憶體與儲存",
    "光通訊與高速網通",
    "資料中心基礎設施",
    "能源轉型與電力",
    "機器人與自動化",
    "航太、軍工與低空",
    "軟體、資安與金融科技",
    "智慧移動與車電",
    "精準醫療與生技",
    "貴金屬與戰略原物料",
    "前瞻科技與傳統景氣",
]

# Deterministic, high-precision GICS/Industry -> Concept auto-rule map (confidence 0.78, AUTO_RULE)
US_SUBINDUSTRY_AUTO_CONCEPTS: dict[str, list[str]] = {
    "Gold": ["us:gold_mining"],
    "Precious Metals": ["us:gold_mining"],
    "Silver": ["us:silver_mining"],
    "Copper": ["us:copper_mining"],
    "Steel": ["us:steel_aluminum"],
    "Steel/Iron Ore": ["us:steel_aluminum"],
    "Aluminum": ["us:steel_aluminum"],
    "Semiconductor Materials & Equipment": ["us:semi_equipment"],
    "Homebuilding": ["us:homebuilders"],
    "Homebuilding (NAICS)": ["us:homebuilders"],
    "Passenger Airlines": ["us:airlines"],
    "Air Freight/Delivery Services": ["us:airlines"],
    "Marine Transportation": ["us:shipping_maritime"],
    "Marine Freight & Logistics": ["us:shipping_maritime"],
    "Aerospace & Defense": ["us:defense_primes"],
    "Oil & Gas Exploration & Production": ["us:oil_gas_ep"],
    "Oil & Gas Production": ["us:oil_gas_ep"],
    "Oil & Gas Storage & Transportation": ["us:lng_midstream"],
    "Oil & Gas Refining & Marketing": ["us:oil_gas_ep"],
    "Electric Utilities": ["us:power_grid"],
    "Property & Casualty Insurance": ["us:insurance_leaders"],
    "Life & Health Insurance": ["us:insurance_leaders"],
    "Reinsurance": ["us:insurance_leaders"],
    "Asset Management & Custody Banks": ["us:alt_asset_managers"],
    "Health Care Equipment": ["us:medtech_surgical"],
    "Medical/Dental Instruments": ["us:medtech_surgical"],
    "Systems Software": ["us:vertical_saas"],
    "Application Software": ["us:vertical_saas"],
    "Industrial Machinery & Supplies & Components": ["us:industrial_auto"],
    "Electrical Components & Equipment": ["us:power_grid"],
}


def _read_json(path: Path, default: Any) -> Any:
    if not path.exists():
        return default
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return default


def load_taxonomy_files(taxonomy_dir: Path = TAXONOMY_DIR) -> dict[str, Any]:
    """Read all taxonomy JSON files from disk."""
    master = _read_json(taxonomy_dir / "concepts_master.json", {"concepts": []})
    members_tw = _read_json(taxonomy_dir / "concept_members_tw.json", {"memberships": []})
    members_us = _read_json(taxonomy_dir / "concept_members_us.json", {"memberships": []})
    sub_tw = _read_json(taxonomy_dir / "subindustry_map_tw.json", {"mapping": {}, "sector_defaults": {}})
    pairs = _read_json(taxonomy_dir / "cross_market_pairs.json", {"pairs": []})
    watchlist = _read_json(taxonomy_dir / "watchlist_priority.json", {"tw": [], "us": []})

    concepts = master.get("concepts", []) if isinstance(master, dict) else master
    return {
        "concepts": concepts,
        "memberships": {
            "tw": members_tw.get("memberships", []) if isinstance(members_tw, dict) else members_tw,
            "us": members_us.get("memberships", []) if isinstance(members_us, dict) else members_us,
        },
        "subindustry_tw": sub_tw.get("mapping", {}) if isinstance(sub_tw, dict) else {},
        "subindustry_tw_defaults": sub_tw.get("sector_defaults", {}) if isinstance(sub_tw, dict) else {},
        "cross_market_pairs": pairs.get("pairs", []) if isinstance(pairs, dict) else pairs,
        "watchlist_priority": {
            "tw": list(watchlist.get("tw", [])) if isinstance(watchlist, dict) else [],
            "us": list(watchlist.get("us", [])) if isinstance(watchlist, dict) else [],
        },
    }


def apply_tw_subindustry(stock_meta: list[dict[str, Any]], tax: dict[str, Any]) -> None:
    """Populate L2 sub_industry for Taiwan full-market stocks (curated map + L1 fallback)."""
    mapping: dict[str, str] = tax.get("subindustry_tw", {})
    defaults: dict[str, str] = tax.get("subindustry_tw_defaults", {})
    for m in stock_meta:
        code = m["code"]
        if code in mapping and mapping[code]:
            m["sub_industry"] = mapping[code]
        elif not m.get("sub_industry"):
            sec = m.get("sector", "其他")
            m["sub_industry"] = defaults.get(sec, f"{sec}（一般）")


def generate_auto_rule_memberships(
    market: str,
    stock_meta: list[dict[str, Any]],
    curated_memberships: list[dict[str, Any]],
    active_concept_ids: set[str],
    as_of_date: str,
) -> list[dict[str, Any]]:
    """Expand high-precision deterministic AUTO_RULE memberships without overriding curated ones."""
    curated_keys = {(m["code"], m["concept_id"]) for m in curated_memberships}
    extra: list[dict[str, Any]] = []

    if market == "us":
        for st in stock_meta:
            code = st["code"]
            sub = (st.get("sub_industry") or "").strip()
            cids = US_SUBINDUSTRY_AUTO_CONCEPTS.get(sub, [])
            for cid in cids:
                if cid not in active_concept_ids or (code, cid) in curated_keys:
                    continue
                extra.append(
                    {
                        "market": "us",
                        "code": code,
                        "concept_id": cid,
                        "relevance": "PRIMARY",
                        "confidence": 0.78,
                        "review_status": "AUTO_RULE",
                        "source": f"GICS/Industry規則:{sub}",
                        "evidence_note": f"主營次產業屬於 {sub}",
                        "effective_from": "2024-01-01",
                        "effective_to": None,
                        "updated_at": as_of_date,
                    }
                )
    elif market == "tw":
        tw_sub_auto: dict[str, list[str]] = {
            "晶圓代工": ["tw:foundry"],
            "矽智財": ["tw:silicon_ip"],
            "測試介面": ["tw:probe_testing"],
            "半導體設備": ["tw:semi_equipment"],
            "先進封裝": ["tw:cowos_packaging"],
            "銅箔基板 CCL": ["tw:ccl"],
            "ABF 載板": ["tw:abf_substrate"],
            "BT 載板": ["tw:bt_substrate"],
            "HDI 板": ["tw:hdi_pcb"],
            "高階 PCB": ["tw:pcb_rigid"],
            "散熱模組": ["tw:liquid_cooling"],
            "貨櫃航運": ["tw:container_shipping"],
            "散裝航運": ["tw:bulk_shipping"],
            "航空客貨運": ["tw:airlines_travel"],
            "大型金控": ["tw:financial_holdings"],
            "公股金控": ["tw:financial_holdings"],
            "銀行金控": ["tw:financial_holdings"],
            "證券金控": ["tw:financial_holdings"],
            "住宅建設": ["tw:construction_assets"],
            "重電變壓器": ["tw:heavy_electric"],
            "重電設備": ["tw:heavy_electric"],
            "新藥研發": ["tw:biotech_new_drugs"],
            "CDMO 代工": ["tw:cdmo_pharma"],
            "高階醫材": ["tw:medtech_devices"],
            "石化原料": ["tw:petrochem_plastics"],
            "工具機": ["tw:machine_tools"],
        }
        for st in stock_meta:
            code = st["code"]
            sub = (st.get("sub_industry") or "").strip()
            sec = (st.get("sector") or "").strip()
            cids = list(tw_sub_auto.get(sub, []))
            if sec == "建材營造" and "tw:construction_assets" not in cids:
                cids.append("tw:construction_assets")
            elif sec == "鋼鐵" and "tw:steel_metals" not in cids:
                cids.append("tw:steel_metals")
            elif sec == "塑膠" and "tw:petrochem_plastics" not in cids:
                cids.append("tw:petrochem_plastics")
            for cid in cids:
                if cid not in active_concept_ids or (code, cid) in curated_keys:
                    continue
                extra.append(
                    {
                        "market": "tw",
                        "code": code,
                        "concept_id": cid,
                        "relevance": "PRIMARY",
                        "confidence": 0.78,
                        "review_status": "AUTO_RULE",
                        "source": f"TW官方產業/次產業規則:{sub or sec}",
                        "evidence_note": f"所屬次產業/板塊：{sub or sec}",
                        "effective_from": "2024-01-01",
                        "effective_to": None,
                        "updated_at": as_of_date,
                    }
                )
    return extra


def sync_taxonomy_to_db(
    conn: sqlite3.Connection,
    tax: dict[str, Any],
    market: str | None = None,
    auto_memberships: list[dict[str, Any]] | None = None,
) -> dict[str, int]:
    """Upsert taxonomy concepts and memberships from versioned JSON into SQLite."""
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    concepts = [c for c in tax["concepts"] if market is None or c["market"] == market]

    conn.executemany(
        """
        INSERT INTO dim_concepts
            (concept_id, market, name, category, pair_key, description, status, merged_into, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(concept_id) DO UPDATE SET
            name=excluded.name,
            category=excluded.category,
            pair_key=excluded.pair_key,
            description=excluded.description,
            status=excluded.status,
            merged_into=excluded.merged_into,
            updated_at=excluded.updated_at
        """,
        [
            (
                c["concept_id"],
                c["market"],
                c["name"],
                c["category"],
                c.get("pair_key", ""),
                c.get("description", ""),
                c.get("status", "ACTIVE"),
                c.get("merged_into", ""),
                c.get("created_at") or now,
                c.get("updated_at") or now,
            )
            for c in concepts
        ],
    )

    markets_to_sync = [market] if market else ["tw", "us"]
    total_mem = 0
    for m in markets_to_sync:
        mems = list(tax["memberships"].get(m, []))
        if auto_memberships and (market is None or market == m):
            mems.extend(auto_memberships)
        rows = [
            (
                m,
                str(r["code"]).strip().upper(),
                r["concept_id"],
                r.get("relevance", "PRIMARY"),
                float(r.get("confidence", 0.85)),
                r.get("review_status", "CURATED"),
                r.get("source", "curated"),
                r.get("evidence_note", ""),
                r.get("effective_from", "2024-01-01"),
                r.get("effective_to"),
                r.get("updated_at") or now[:10],
            )
            for r in mems
        ]
        conn.executemany(
            """
            INSERT INTO concept_memberships
                (market, code, concept_id, relevance, confidence, review_status, source, evidence_note, effective_from, effective_to, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(market, code, concept_id, effective_from) DO UPDATE SET
                relevance=excluded.relevance,
                confidence=excluded.confidence,
                review_status=excluded.review_status,
                source=excluded.source,
                evidence_note=excluded.evidence_note,
                effective_to=excluded.effective_to,
                updated_at=excluded.updated_at
            """,
            rows,
        )
        total_mem += len(rows)

    conn.commit()
    return {"concepts": len(concepts), "memberships": total_mem}


def resolve_market_concepts(
    market: str,
    tax: dict[str, Any],
    stock_meta: list[dict[str, Any]],
    as_of_date: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Return active concept definitions + full eligible memberships (CURATED + AUTO_RULE).

    Excludes DEPRECATED concepts, redirects MERGED concepts to merged_into,
    and excludes PENDING_REVIEW or confidence < 0.70 from formal scoring.
    """
    all_concepts = [c for c in tax["concepts"] if c["market"] == market]
    merge_redirect = {
        c["concept_id"]: c["merged_into"]
        for c in all_concepts
        if c.get("status") == "MERGED" and c.get("merged_into")
    }
    active_concepts = [c for c in all_concepts if c.get("status", "ACTIVE") == "ACTIVE"]
    active_ids = {c["concept_id"] for c in active_concepts}

    curated_raw = tax["memberships"].get(market, [])
    normalized_curated: list[dict[str, Any]] = []
    for r in curated_raw:
        cid = merge_redirect.get(r["concept_id"], r["concept_id"])
        if cid not in active_ids:
            continue
        item = dict(r)
        item["concept_id"] = cid
        item["code"] = str(r["code"]).strip().upper()
        normalized_curated.append(item)

    auto_mems = generate_auto_rule_memberships(market, stock_meta, normalized_curated, active_ids, as_of_date)
    all_mems = normalized_curated + auto_mems

    # Keep only scoring-eligible memberships (no rumors / no pending)
    eligible = [
        m for m in all_mems
        if m.get("review_status") != "PENDING_REVIEW"
        and float(m.get("confidence", 0.0)) >= MIN_SCORING_CONFIDENCE
    ]
    return active_concepts, eligible


def memberships_as_of(
    memberships: list[dict[str, Any]],
    trade_date: str,
) -> tuple[dict[str, list[dict[str, Any]]], dict[str, list[str]]]:
    """Strict Point-in-Time filter: effective_from <= d AND (effective_to IS NULL OR effective_to >= d)."""
    by_concept: dict[str, list[dict[str, Any]]] = defaultdict(list)
    by_code: dict[str, list[str]] = defaultdict(list)
    seen_pair: set[tuple[str, str]] = set()

    for m in memberships:
        eff_from = m.get("effective_from") or "2020-01-01"
        eff_to = m.get("effective_to")
        if eff_from > trade_date:
            continue
        if eff_to is not None and eff_to != "" and eff_to < trade_date:
            continue
        key = (m["code"], m["concept_id"])
        if key in seen_pair:
            continue
        seen_pair.add(key)
        by_concept[m["concept_id"]].append(m)
        by_code[m["code"]].append(m["concept_id"])

    return by_concept, by_code
