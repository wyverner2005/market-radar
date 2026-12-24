"""Market Radar V2.1 — Unified Theme Database & Multi-Source Taxonomy Engine.

Single Source of Truth lives in versioned JSON files under `taxonomy/`:
- taxonomy/concepts_master.json       (L3/L4 unified concept definitions, aliases, DAG parents, supply chain)
- taxonomy/concept_members_tw.json    (TW curated CORE memberships with provenance & PIT dates)
- taxonomy/concept_members_us.json    (US curated CORE memberships with provenance & PIT dates)
- taxonomy/subindustry_map_tw.json    (TW curated L2 sub-industry overrides)
- taxonomy/cross_market_pairs.json    (TW <-> US 38 cross-market supply-chain pairs)
- taxonomy/watchlist_priority.json    (P1 priority tickers for dynamic 1H fetching)
- taxonomy/cache/tpex_industry_chains.json (Official TPEx ic.tpex.org.tw 47 industry value chains)
- taxonomy/cache/us_etf_holdings.json      (Official 18 US thematic ETF daily public disclosures)

Membership tiers:
- CORE      : Curated high-conviction core concept stocks (confidence >= 0.90)
- RELATED   : Corroborated official TPEx value-chain / GICS-industry / verified pure-play ETF (0.75-0.88)
- CANDIDATE : Uncorroborated single-source ETF holdings held for weekly Muse triage (0.55-0.69, excluded from scoring)
"""

from __future__ import annotations

import json
import sqlite3
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .config import BASE_DIR
from .external_taxonomy import (
    TPEX_CACHE_PATH,
    US_ETF_CACHE_PATH,
    US_THEMATIC_ETFS,
    fetch_tpex_industry_chains,
    fetch_us_etf_holdings,
)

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
    "金融與不動產",
    "消費、內需與傳產",
    "航運、工業與前瞻科技",
]

# Official TPEx (ic.tpex.org.tw) Chain/Node -> TW Concept mapping (high-precision, non-rumor)
# Checked against actual chain `ic` and `node_title` keywords.
TPEX_CHAIN_TO_CONCEPT: dict[str, list[tuple[str | None, str]]] = {
    # (node_keyword_or_None_for_whole_chain, concept_id)
    "D000": [
        ("IP設計", "tw:silicon_ip"),
        ("IC設計", "tw:semiconductor_ic_design"),
        ("晶圓製造", "tw:foundry"),
        ("晶圓代工", "tw:foundry"),
        ("封裝", "tw:semiconductor_osat"),
        ("測試", "tw:semiconductor_osat"),
        ("探針", "tw:probe_testing"),
        ("設備", "tw:semi_equipment"),
        ("光罩", "tw:semi_equipment"),
        ("導線架", "tw:semiconductor_osat"),
        ("化學品", "tw:specialty_materials"),
        ("矽晶圓", "tw:specialty_materials"),
    ],
    "L000": [
        ("玻纖", "tw:fiberglass_cloth"),
        ("銅箔基板", "tw:ccl"),
        ("銅箔", "tw:copper_foil"),
        ("IC載板", "tw:abf_substrate"),
        ("硬板", "tw:pcb_rigid"),
        ("軟硬結合", "tw:hdi_pcb"),
        ("高密度", "tw:hdi_pcb"),
        (None, "tw:pcb_rigid"),
    ],
    "J000": [(None, "tw:passive_components")],
    "K000": [(None, "tw:high_speed_io")],
    "I000": [
        ("光通訊", "tw:cpo_photonics"),
        ("光纖", "tw:cpo_photonics"),
        ("交換器", "tw:ai_switch_network"),
        ("衛星", "tw:leo_satellite"),
        (None, "tw:telecom_networking"),
    ],
    "G000": [(None, "tw:panel_display")],
    "H000": [(None, "tw:panel_display")],
    "4100": [(None, "tw:leo_satellite")],
    "5200": [(None, "tw:fintech_payments")],
    "5300": [(None, "tw:ai_agent_software")],
    "5400": [
        ("冷卻", "tw:liquid_cooling"),
        ("電力", "tw:ai_power_supply"),
        (None, "tw:cloud_it_services"),
    ],
    "5500": [(None, "tw:cybersecurity")],
    "5600": [(None, "tw:cloud_it_services")],
    "6000": [(None, "tw:industrial_auto")],
    "A100": [(None, "tw:renewable_energy")],
    "AB10": [(None, "tw:smart_grid_power")],
    "AB20": [(None, "tw:renewable_energy")],
    "AD10": [
        ("變壓器", "tw:heavy_electric"),
        (None, "tw:smart_grid_power"),
    ],
    "A300": [
        ("鋰電池", "tw:ev_battery_materials"),
        (None, "tw:ev_supply_chain"),
    ],
    "E000": [(None, "tw:ev_battery_materials")],
    "3000": [(None, "tw:auto_parts")],
    "C100": [(None, "tw:biotech_new_drugs")],
    "C200": [(None, "tw:medtech_devices")],
    "C400": [(None, "tw:biotech_new_drugs")],
    "P000": [
        ("傳動", "tw:precision_motion"),
        ("自動化", "tw:industrial_auto"),
        (None, "tw:machine_tools"),
    ],
    "Q000": [(None, "tw:steel_metals")],
    "N000": [(None, "tw:petrochem_plastics")],
    "M000": [(None, "tw:food_beverage")],
    "O000": [(None, "tw:textile_apparel")],
    "R000": [(None, "tw:system_integration")],
    "R300": [(None, "tw:retail_ecommerce")],
    "V000": [(None, "tw:retail_ecommerce")],
    "B000": [(None, "tw:tourism_gaming")],
    "Y000": [(None, "tw:tourism_gaming")],
    "S000": [(None, "tw:construction_assets")],
    "U000": [(None, "tw:financial_holdings")],
    "T000": [
        ("貨櫃", "tw:container_shipping"),
        ("散裝", "tw:bulk_shipping"),
        ("航空", "tw:airlines_travel"),
    ],
    "X000": [
        ("環保潔能", "tw:green_recycling"),
    ],
}

# Deterministic, high-precision US L2 Industry -> Concept auto-rule map (confidence 0.78, tier RELATED)
US_SUBINDUSTRY_AUTO_CONCEPTS: dict[str, list[str]] = {
    # Precious & Industrial Metals / Materials
    "Gold": ["us:gold_mining"],
    "Precious Metals": ["us:gold_mining"],
    "Silver": ["us:silver_mining"],
    "Copper": ["us:copper_mining"],
    "Metal Mining": ["us:copper_mining"],
    "Steel": ["us:steel_aluminum"],
    "Steel/Iron Ore": ["us:steel_aluminum"],
    "Aluminum": ["us:steel_aluminum"],
    # Tech / Semi / Software / Telecom
    "Semiconductor Materials & Equipment": ["us:semi_equipment"],
    "Systems Software": ["us:vertical_saas"],
    "Application Software": ["us:vertical_saas"],
    "Computer Software: Prepackaged Software": ["us:vertical_saas"],
    "Computer Software: Programming Data Processing": ["us:vertical_saas"],
    "Telecommunications Equipment": ["us:telecom_media"],
    "Telecommunications Services": ["us:telecom_media"],
    "Cable & Satellite": ["us:telecom_media"],
    # Energy & Utilities
    "Oil & Gas Exploration & Production": ["us:oil_gas_ep"],
    "Oil & Gas Production": ["us:oil_gas_ep"],
    "Integrated Oil Companies": ["us:oil_gas_ep"],
    "Oil & Gas Refining & Marketing": ["us:oil_gas_ep"],
    "Oil & Gas Storage & Transportation": ["us:lng_midstream"],
    "Oil/Gas Transmission": ["us:lng_midstream"],
    "Natural Gas Distribution": ["us:lng_midstream"],
    "Electric Utilities": ["us:power_grid"],
    "Electric Utilities: Central": ["us:power_grid"],
    "Power Generation": ["us:power_grid"],
    "Electrical Components & Equipment": ["us:power_grid"],
    # Industrials / Defense / Transport / Machinery
    "Aerospace & Defense": ["us:defense_primes"],
    "Aerospace": ["us:defense_primes"],
    "Military/Government/Technical": ["us:defense_primes"],
    "Passenger Airlines": ["us:airlines"],
    "Air Freight/Delivery Services": ["us:railroads_logistics"],
    "Railroads": ["us:railroads_logistics"],
    "Trucking Freight/Courier Services": ["us:railroads_logistics"],
    "Integrated Freight & Logistics": ["us:railroads_logistics"],
    "Marine Transportation": ["us:shipping_maritime"],
    "Marine Freight & Logistics": ["us:shipping_maritime"],
    "Industrial Machinery & Supplies & Components": ["us:industrial_machinery"],
    "Industrial Machinery/Components": ["us:industrial_machinery"],
    "Construction/Ag Equipment/Trucks": ["us:industrial_machinery"],
    # Financials & Real Estate
    "Major Banks": ["us:money_center_banks"],
    "Regional Banks": ["us:money_center_banks"],
    "Commercial Banks": ["us:money_center_banks"],
    "Savings Institutions": ["us:money_center_banks"],
    "Banks": ["us:money_center_banks"],
    "Property & Casualty Insurance": ["us:insurance_leaders"],
    "Property-Casualty Insurers": ["us:insurance_leaders"],
    "Specialty Insurers": ["us:insurance_leaders"],
    "Life & Health Insurance": ["us:insurance_leaders"],
    "Life Insurance": ["us:insurance_leaders"],
    "Reinsurance": ["us:insurance_leaders"],
    "Asset Management & Custody Banks": ["us:alt_asset_managers"],
    "Investment Managers": ["us:alt_asset_managers"],
    "Investment Bankers/Brokers/Service": ["us:digital_brokers"],
    "Homebuilding": ["us:homebuilders"],
    "Homebuilding (NAICS)": ["us:homebuilders"],
    "Real Estate Investment Trusts": ["us:reits_real_estate"],
    "Real Estate": ["us:reits_real_estate"],
    # Healthcare / Pharma / MedTech
    "Health Care Equipment": ["us:medtech_surgical"],
    "Medical/Dental Instruments": ["us:medtech_surgical"],
    "Medical Electronics": ["us:medtech_surgical"],
    "Biotechnology: Pharmaceutical Preparations": ["us:pharma_biotech"],
    "Biotechnology: Biological Products (No Diagnostic Substances)": ["us:pharma_biotech"],
    "Biotechnology": ["us:pharma_biotech"],
    "Major Pharmaceuticals": ["us:pharma_biotech"],
    "Other Pharmaceuticals": ["us:pharma_biotech"],
    "Managed Health Care": ["us:healthcare_services"],
    "Hospital/Nursing Management": ["us:healthcare_services"],
    "Medical Specialities": ["us:healthcare_services"],
    "Health Care Services": ["us:healthcare_services"],
    # Consumer / Retail / Food / Leisure
    "Other Specialty Stores": ["us:consumer_retail"],
    "Department/Specialty Retail Stores": ["us:consumer_retail"],
    "Clothing/Shoe/Accessory Stores": ["us:consumer_retail"],
    "Catalog/Specialty Distribution": ["us:consumer_retail"],
    "Retail: Computer Software & Peripheral Equipment": ["us:consumer_retail"],
    "Packaged Foods": ["us:food_staples"],
    "Beverages (Production/Distribution)": ["us:food_staples"],
    "Food Chains": ["us:food_staples"],
    "Food Distributors": ["us:food_staples"],
    "Specialty Foods": ["us:food_staples"],
    "Restaurants": ["us:restaurants_leisure"],
    "Hotels/Resorts": ["us:restaurants_leisure"],
    "Services-Misc. Amusement & Recreation": ["us:restaurants_leisure"],
    "Casinos & Gaming": ["us:restaurants_leisure"],
}


def _read_json(path: Path, default: Any) -> Any:
    if not path.exists():
        return default
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return default


def load_taxonomy_files(
    taxonomy_dir: Path = TAXONOMY_DIR,
    refresh_external: bool = False,
) -> dict[str, Any]:
    """Read all taxonomy JSON files + official external caches from disk."""
    master = _read_json(taxonomy_dir / "concepts_master.json", {"concepts": []})
    members_tw = _read_json(taxonomy_dir / "concept_members_tw.json", {"memberships": []})
    members_us = _read_json(taxonomy_dir / "concept_members_us.json", {"memberships": []})
    sub_tw = _read_json(taxonomy_dir / "subindustry_map_tw.json", {"mapping": {}, "sector_defaults": {}})
    pairs = _read_json(taxonomy_dir / "cross_market_pairs.json", {"pairs": []})
    watchlist = _read_json(taxonomy_dir / "watchlist_priority.json", {"tw": [], "us": []})

    # External caches (use cached file if present; fetch if missing or explicitly refreshed)
    tpex_cache = _read_json(TPEX_CACHE_PATH, None)
    if refresh_external or tpex_cache is None:
        try:
            tpex_cache = fetch_tpex_industry_chains(force=refresh_external)
        except Exception:
            tpex_cache = tpex_cache or {"by_code": {}, "chains": [], "fetched_at_utc": ""}

    us_etf_cache = _read_json(US_ETF_CACHE_PATH, None)
    if refresh_external or us_etf_cache is None:
        try:
            us_etf_cache = fetch_us_etf_holdings(force=refresh_external)
        except Exception:
            us_etf_cache = us_etf_cache or {"etfs": {}, "fetched_at_utc": ""}

    concepts = master.get("concepts", []) if isinstance(master, dict) else master
    return {
        "schema_version": master.get("schema_version", "2.1") if isinstance(master, dict) else "2.1",
        "updated_at": master.get("updated_at", "") if isinstance(master, dict) else "",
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
        "tpex_chains": tpex_cache,
        "us_etf_holdings": us_etf_cache,
    }


def get_external_source_freshness(tax: dict[str, Any]) -> dict[str, Any]:
    """Return freshness metadata for all taxonomy & external classification sources."""
    tpex = tax.get("tpex_chains") or {}
    etfs = tax.get("us_etf_holdings") or {}
    return {
        "unified_taxonomy_version": tax.get("schema_version", "2.1"),
        "unified_taxonomy_updated_at": tax.get("updated_at", ""),
        "tpex_industry_chain": {
            "name": "櫃買中心產業價值鏈 (ic.tpex.org.tw)",
            "updated_at_utc": tpex.get("fetched_at_utc", ""),
            "chains": tpex.get("chain_count", len(tpex.get("chains", []))),
            "unique_codes": tpex.get("unique_codes", len(tpex.get("by_code", {}))),
        },
        "us_thematic_etfs": {
            "name": "美股 18 檔主題 ETF 公開持股",
            "updated_at_utc": etfs.get("fetched_at_utc", ""),
            "etfs_ok": etfs.get("etfs_ok", 0),
            "etfs_total": etfs.get("etfs_total", len(US_THEMATIC_ETFS)),
            "unique_tickers": etfs.get("unique_us_tickers", 0),
        },
    }


def apply_tw_subindustry(stock_meta: list[dict[str, Any]], tax: dict[str, Any]) -> None:
    """Populate L2 sub_industry for Taiwan full-market stocks:
    Priority: 1) Curated subindustry_map_tw.json -> 2) Official TPEx Industry Value Chain -> 3) L1 fallback.
    """
    mapping: dict[str, str] = tax.get("subindustry_tw", {})
    defaults: dict[str, str] = tax.get("subindustry_tw_defaults", {})
    tpex_by_code: dict[str, list[dict[str, str]]] = (tax.get("tpex_chains") or {}).get("by_code", {})

    for m in stock_meta:
        code = m["code"]
        if code in mapping and mapping[code]:
            m["sub_industry"] = mapping[code]
            m["l2_source"] = "CURATED"
        elif code in tpex_by_code and tpex_by_code[code]:
            # Prefer a specific non-generic chain node (avoid X000 其他 if better chain exists)
            entries = tpex_by_code[code]
            best = next((e for e in entries if e.get("ic") != "X000" and e.get("node") != "其他"), entries[0])
            chain_name = best.get("chain", "").replace("產業", "").strip()
            node_name = best.get("node", "").strip()
            # Keep concise clean L2 label
            if node_name and len(node_name) <= 18 and node_name != "其他":
                m["sub_industry"] = f"{chain_name}・{node_name}" if chain_name and chain_name not in node_name else node_name
            else:
                m["sub_industry"] = chain_name or defaults.get(m.get("sector", "其他"), "其他（一般）")
            m["l2_source"] = "TPEX_CHAIN"
            m["tpex_nodes"] = [f"{e['chain']}:{e['node']}" for e in entries[:4]]
        elif not m.get("sub_industry"):
            sec = m.get("sector", "其他")
            m["sub_industry"] = defaults.get(sec, f"{sec}（一般）")
            m["l2_source"] = "L1_FALLBACK"


def _generate_tw_tpex_memberships(
    stock_meta: list[dict[str, Any]],
    tax: dict[str, Any],
    curated_keys: set[tuple[str, str]],
    active_concept_ids: set[str],
    as_of_date: str,
) -> list[dict[str, Any]]:
    """Map official TPEx Industry Value Chain nodes into corroborated TW concept memberships."""
    tpex_by_code: dict[str, list[dict[str, str]]] = (tax.get("tpex_chains") or {}).get("by_code", {})
    if not tpex_by_code:
        return []
    stock_codes = {s["code"] for s in stock_meta}
    seen: set[tuple[str, str]] = set(curated_keys)
    out: list[dict[str, Any]] = []

    for code, entries in tpex_by_code.items():
        if code not in stock_codes:
            continue
        for ent in entries:
            ic = ent.get("ic", "")
            node_title = ent.get("node", "")
            chain_title = ent.get("chain", "")
            rules = TPEX_CHAIN_TO_CONCEPT.get(ic, [])
            matched_cids: list[str] = []
            specific_matched = False
            for kw, cid in rules:
                if kw is not None and kw in node_title:
                    matched_cids.append(cid)
                    specific_matched = True
            if not specific_matched:
                for kw, cid in rules:
                    if kw is None:
                        matched_cids.append(cid)
            for cid in matched_cids:
                if cid not in active_concept_ids or (code, cid) in seen:
                    continue
                seen.add((code, cid))
                out.append({
                    "market": "tw",
                    "code": code,
                    "concept_id": cid,
                    "tier": "RELATED",
                    "relevance": "PRIMARY" if specific_matched else "SECONDARY",
                    "confidence": 0.84 if specific_matched else 0.80,
                    "review_status": "AUTO_TPEX",
                    "source": f"TPEx產業價值鏈:{chain_title}",
                    "evidence_note": f"官方節點 {chain_title} / {node_title}" + (f" ({ent['stream']})" if ent.get("stream") else ""),
                    "effective_from": "2024-01-01",
                    "effective_to": None,
                    "updated_at": as_of_date,
                })
    return out


def _generate_us_etf_memberships(
    stock_meta: list[dict[str, Any]],
    tax: dict[str, Any],
    curated_keys: set[tuple[str, str]],
    active_concept_ids: set[str],
    as_of_date: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Convert 18 official US thematic ETF holdings into:
    - verified RELATED memberships (sector-corroborated + weight threshold OR >=2 aligned ETFs)
    - CANDIDATE memberships (logged for weekly Muse review, excluded from formal scoring)
    """
    etf_data = (tax.get("us_etf_holdings") or {}).get("etfs", {})
    if not etf_data:
        return [], []
    meta_by_code = {s["code"]: s for s in stock_meta}

    # Aggregate ETF evidence per (code, concept_id)
    evidence: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for etf_tk, cfg in US_THEMATIC_ETFS.items():
        info = etf_data.get(etf_tk)
        if not info or not info.get("holdings"):
            continue
        for h in info["holdings"]:
            code = h["code"]
            if code not in meta_by_code:
                continue
            for cid in cfg["concepts"]:
                if cid in active_concept_ids and (code, cid) not in curated_keys:
                    evidence[(code, cid)].append({
                        "etf": etf_tk,
                        "weight": float(h.get("weight", 0.0)),
                        "pure_play": cfg["pure_play"],
                        "min_w": cfg["min_weight_verified"],
                        "allowed_sectors": cfg["allowed_sectors"],
                    })

    verified: list[dict[str, Any]] = []
    candidates: list[dict[str, Any]] = []

    for (code, cid), evs in evidence.items():
        st = meta_by_code[code]
        sec = st.get("sector", "")
        etf_names = sorted({e["etf"] for e in evs})
        max_w = max(e["weight"] for e in evs)
        sector_ok = any(sec in e["allowed_sectors"] for e in evs)
        multi_etf = len(etf_names) >= 2
        meets_weight = any(e["weight"] >= e["min_w"] and sec in e["allowed_sectors"] for e in evs)
        pure_match = any(e["pure_play"] and sec in e["allowed_sectors"] and e["weight"] >= 0.6 for e in evs)

        if (sector_ok and (meets_weight or multi_etf or pure_match)):
            conf = 0.80 if multi_etf else 0.76
            verified.append({
                "market": "us",
                "code": code,
                "concept_id": cid,
                "tier": "RELATED",
                "relevance": "PRIMARY" if (multi_etf or max_w >= 2.0) else "SECONDARY",
                "confidence": conf,
                "review_status": "AUTO_ETF_VERIFIED",
                "source": f"主題ETF驗證:{'+'.join(etf_names)}",
                "evidence_note": f"ETF 持股驗證 ({', '.join(etf_names)} 最高權重 {max_w:.2f}%) + 所屬板塊 {sec}",
                "effective_from": "2024-01-01",
                "effective_to": None,
                "updated_at": as_of_date,
            })
        else:
            candidates.append({
                "market": "us",
                "code": code,
                "concept_id": cid,
                "tier": "CANDIDATE",
                "relevance": "SECONDARY",
                "confidence": 0.58,
                "review_status": "CANDIDATE_ETF",
                "source": f"主題ETF候選:{'+'.join(etf_names)}",
                "evidence_note": f"僅單一ETF持股/低權重 ({', '.join(etf_names)} {max_w:.2f}%，板塊 {sec})，待週審確認",
                "effective_from": as_of_date,
                "effective_to": None,
                "updated_at": as_of_date,
            })

    return verified, candidates


def generate_auto_rule_memberships(
    market: str,
    stock_meta: list[dict[str, Any]],
    curated_memberships: list[dict[str, Any]],
    active_concept_ids: set[str],
    as_of_date: str,
    tax: dict[str, Any] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Expand high-precision deterministic & official-source memberships without overriding curated ones.

    Returns (scoring_eligible_auto, candidate_for_review).
    """
    curated_keys = {(m["code"], m["concept_id"]) for m in curated_memberships}
    extra: list[dict[str, Any]] = []
    candidates: list[dict[str, Any]] = []

    if market == "us":
        # 1) Verified US Thematic ETF holdings (+ candidates held separately)
        if tax:
            etf_verified, etf_cands = _generate_us_etf_memberships(
                stock_meta, tax, curated_keys, active_concept_ids, as_of_date
            )
            extra.extend(etf_verified)
            candidates.extend(etf_cands)
            curated_keys |= {(m["code"], m["concept_id"]) for m in etf_verified}

        # 2) Official GICS / Exchange Industry deterministic rules
        for st in stock_meta:
            code = st["code"]
            sub = (st.get("sub_industry") or "").strip()
            cids = US_SUBINDUSTRY_AUTO_CONCEPTS.get(sub, [])
            for cid in cids:
                if cid not in active_concept_ids or (code, cid) in curated_keys:
                    continue
                curated_keys.add((code, cid))
                extra.append(
                    {
                        "market": "us",
                        "code": code,
                        "concept_id": cid,
                        "tier": "RELATED",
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
        # 1) Official TPEx Industry Value Chain (ic.tpex.org.tw)
        if tax:
            tpex_mems = _generate_tw_tpex_memberships(
                stock_meta, tax, curated_keys, active_concept_ids, as_of_date
            )
            extra.extend(tpex_mems)
            curated_keys |= {(m["code"], m["concept_id"]) for m in tpex_mems}

        # 2) Curated L2 / Official L1 rules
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
        sector_fallback_map: dict[str, str] = {
            "建材營造": "tw:construction_assets",
            "鋼鐵": "tw:steel_metals",
            "塑膠": "tw:petrochem_plastics",
            "食品": "tw:food_beverage",
            "紡織纖維": "tw:textile_apparel",
            "貿易百貨": "tw:retail_ecommerce",
            "觀光餐旅": "tw:tourism_gaming",
            "金融保險": "tw:financial_holdings",
            "資訊服務": "tw:system_integration",
            "數位雲端": "tw:cloud_it_services",
            "綠能環保": "tw:green_recycling",
        }
        for st in stock_meta:
            code = st["code"]
            sub = (st.get("sub_industry") or "").strip()
            sec = (st.get("sector") or "").strip()
            cids = list(tw_sub_auto.get(sub, []))
            if sec in sector_fallback_map and sector_fallback_map[sec] not in cids:
                cids.append(sector_fallback_map[sec])
            for cid in cids:
                if cid not in active_concept_ids or (code, cid) in curated_keys:
                    continue
                curated_keys.add((code, cid))
                extra.append(
                    {
                        "market": "tw",
                        "code": code,
                        "concept_id": cid,
                        "tier": "RELATED",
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
    return extra, candidates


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
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """Return (active_concepts, scoring_eligible_memberships, candidate_memberships).

    - Excludes DEPRECATED concepts, redirects MERGED concepts to merged_into.
    - Excludes PENDING_REVIEW, CANDIDATE_ETF, or confidence < 0.70 from formal scoring.
    - Preserves CANDIDATE items separately for weekly Muse review queue.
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
        item.setdefault("tier", "CORE" if float(item.get("confidence", 0.9)) >= 0.88 else "RELATED")
        normalized_curated.append(item)

    auto_mems, candidates = generate_auto_rule_memberships(
        market, stock_meta, normalized_curated, active_ids, as_of_date, tax=tax
    )
    all_mems = normalized_curated + auto_mems

    eligible = [
        m for m in all_mems
        if m.get("review_status") not in ("PENDING_REVIEW", "CANDIDATE_ETF")
        and float(m.get("confidence", 0.0)) >= MIN_SCORING_CONFIDENCE
    ]
    return active_concepts, eligible, candidates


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
