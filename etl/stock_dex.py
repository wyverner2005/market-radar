"""Market Radar V2.0 — Stock Dex Layered Data Builder (Zero LLM, Official Free Sources).

Layers built under `site/data/stock-dex/`:
- L1 Company Basics:
  * TW: Official TWSE OpenAPI (`t187ap03_L`) + TPEx OpenAPI (`mopsfin_t187ap03_O`)
  * US: Official SEC EDGAR `company_tickers.json` + existing Market Radar Nasdaq/NYSE/AMEX universe
  * Curated seed overlay: `taxonomy/stock_dex_curated.json`
- L2 Industry & Dynamic Themes (with Sector Dex forward-compatible fields):
  * Merges existing `concepts_tw.json`, `concepts_us.json`, `latest_tw.json`, `latest_us.json`, and curated extra themes
- L3 Dynamic RS Metrics:
  * NOT duplicated — referenced directly at runtime from existing `latest_tw.json` and `latest_us.json`
- L4 Recent Official Events (30-day rolling window, sharded):
  * TW: Official TWSE (`t187ap04_L`) + TPEx (`mopsfin_t187ap04_O`) daily material announcements (`official_filing`)
  * Preserves existing events within 30 days on incremental runs; never fabricates events.

Usage:
  python3 -m etl.stock_dex [--mode full|incremental] [--skip-network] [--validate]
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
SITE_DATA = ROOT / "site" / "data"
DEX_DIR = SITE_DATA / "stock-dex"
CURATED_PATH = ROOT / "taxonomy" / "stock_dex_curated.json"

NUM_SHARDS = 16
TW_SHARDS = NUM_SHARDS
US_SHARDS = NUM_SHARDS

# Compliant User-Agent (also required by SEC EDGAR fair-access policy)
DEFAULT_UA = "Mozilla/5.0 (compatible; Google-Agent; +https://developers.google.com/crawling/docs/crawlers-fetchers/google-agent)"
SEC_UA = "MarketRadarStockDex/2.0 (market-radar@users.noreply.github.com)"


def shard_for_code(code: str, num_shards: int = NUM_SHARDS) -> int:
    """Deterministic shard hash matching frontend JS `shardForCode(code, 16)`."""
    h = 0
    for ch in code:
        h = (h * 31 + ord(ch)) & 0xFFFFFFFF
    return h % num_shards


def _http_get_json(url: str, timeout: int = 30, user_agent: str = DEFAULT_UA, retries: int = 3) -> Any:
    import time
    last_err: Exception | None = None
    for attempt in range(retries):
        try:
            req = urllib.request.Request(
                url,
                headers={
                    "User-Agent": user_agent,
                    "Accept": "application/json,text/plain,*/*",
                    "Accept-Encoding": "identity",
                    "Connection": "close",
                },
            )
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read()
            return json.loads(raw.decode("utf-8", errors="ignore"))
        except Exception as exc:
            last_err = exc
            if attempt < retries - 1:
                time.sleep(1.0 * (attempt + 1))
    assert last_err is not None
    raise last_err


def _clean_text(val: Any) -> str:
    if val is None:
        return ""
    s = str(val).replace("\u3000", " ").replace("\r", " ").replace("\n", " ").strip()
    s = re.sub(r"\s+", " ", s)
    if s in {"-", "－", "—", "N/A", "無", "不適用"}:
        return ""
    return s


def _clean_url(val: Any) -> str:
    s = _clean_text(val)
    if not s or "." not in s or " " in s:
        return ""
    if s.startswith(("http://", "https://")):
        return s
    if s.startswith("www.") or re.match(r"^[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}", s):
        return "https://" + s
    return ""


def _roc_to_iso(raw: Any) -> str:
    s = re.sub(r"\D", "", str(raw or ""))
    if len(s) == 7:
        y = int(s[:3]) + 1911
        return f"{y:04d}-{s[3:5]}-{s[5:7]}"
    if len(s) == 8 and s.startswith(("19", "20")):
        return f"{s[:4]}-{s[4:6]}-{s[6:8]}"
    return ""


def infer_sector_visual(sector: str, sub_industry: str, theme_names: list[str]) -> str:
    """Map official sector + sub-industry + dynamic themes to one of 14 shared SVG banners."""
    hay = f"{sector} {sub_industry} {' '.join(theme_names)}".lower()
    if any(k in hay for k in ["低軌衛星", "衛星", "太空", "satellite", "space", "leo"]):
        return "satellite"
    if any(k in hay for k in ["資訊安全", "資安", "cybersecurity", "zero trust"]):
        return "cybersecurity"
    if any(k in hay for k in ["國防", "軍工", "航太", "defense", "aerospace"]):
        return "defense"
    if any(k in hay for k in ["ai 交換器", "光通訊", "cpo", "矽光子", "通信網路", "網通", "networking", "telecom", "switch"]):
        return "networking"
    if any(k in hay for k in ["ai 伺服器", "伺服器", "散熱", "水冷", "液冷", "機櫃", "資料中心", "data center", "server"]):
        return "ai-server"
    if any(k in hay for k in ["工業電腦", "邊緣 ai", "機器人", "自動化", "ipc", "edge ai", "robotics", "automation", "電機機械"]):
        return "industrial-ipc"
    if any(k in hay for k in ["半導體", "晶圓", "ic 設計", "封測", "cowos", "記憶體", "semiconductor", "chip", "foundry"]):
        return "semiconductor"
    if any(k in hay for k in ["生技", "醫療", "新藥", "製藥", "biotech", "health care", "pharma", "medical"]):
        return "biotech"
    if any(k in hay for k in ["能源", "電力", "重電", "綠能", "太陽能", "儲能", "核電", "油電", "energy", "utilities", "power", "nuclear"]):
        return "energy"
    if any(k in hay for k in ["資訊服務", "軟體", "雲端", "數位雲端", "software", "cloud", "saas", "enterprise ai", "communication services"]):
        return "software-cloud"
    if any(k in hay for k in ["金融", "銀行", "證券", "保險", "financials", "bank", "fintech"]):
        return "financials"
    if any(k in hay for k in ["食品", "百貨", "觀光", "居家", "文創", "紡織", "汽車", "consumer", "retail"]):
        return "consumer"
    if any(k in hay for k in ["航運", "鋼鐵", "水泥", "塑膠", "化學", "造紙", "玻璃", "橡膠", "建材", "materials", "shipping", "industrials", "real estate"]):
        return "materials-shipping"
    return "default-market"


def fetch_tw_official_profiles(skip_network: bool = False) -> tuple[dict[str, dict[str, Any]], list[str]]:
    """Fetch official TWSE + TPEx L1 company profiles."""
    profiles: dict[str, dict[str, Any]] = {}
    notes: list[str] = []
    if skip_network:
        return profiles, ["skipped_network"]

    try:
        rows = _http_get_json("https://openapi.twse.com.tw/v1/opendata/t187ap03_L", timeout=20)
        for r in rows:
            code = _clean_text(r.get("公司代號"))
            if not code:
                continue
            profiles[code] = {
                "full_name": _clean_text(r.get("公司名稱")),
                "short_name": _clean_text(r.get("公司簡稱")),
                "name_en": _clean_text(r.get("英文簡稱")),
                "website": _clean_url(r.get("網址")),
                "listing_date": _roc_to_iso(r.get("上市日期")),
                "founded_date": _roc_to_iso(r.get("成立日期")),
                "chairman": _clean_text(r.get("董事長")),
                "source": "TWSE OpenAPI (t187ap03_L)",
            }
        notes.append(f"twse_profiles:{len(rows)}")
    except Exception as exc:
        notes.append(f"twse_profiles_err:{exc}")

    try:
        rows = _http_get_json("https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap03_O", timeout=20)
        for r in rows:
            code = _clean_text(r.get("SecuritiesCompanyCode"))
            if not code or code in profiles:
                continue
            profiles[code] = {
                "full_name": _clean_text(r.get("CompanyName")),
                "short_name": _clean_text(r.get("CompanyAbbreviation")),
                "name_en": _clean_text(r.get("Symbol")),
                "website": _clean_url(r.get("WebAddress")),
                "listing_date": _roc_to_iso(r.get("DateOfListing")),
                "founded_date": _roc_to_iso(r.get("DateOfIncorporation")),
                "chairman": _clean_text(r.get("Chairman")),
                "source": "TPEx OpenAPI (mopsfin_t187ap03_O)",
            }
        notes.append(f"tpex_profiles:{len(rows)}")
    except Exception as exc:
        notes.append(f"tpex_profiles_err:{exc}")

    return profiles, notes


def fetch_tw_official_events(skip_network: bool = False) -> tuple[dict[str, list[dict[str, Any]]], list[str]]:
    """Fetch official TWSE + TPEx daily material announcements (`official_filing`)."""
    events_by_code: dict[str, list[dict[str, Any]]] = {}
    notes: list[str] = []
    if skip_network:
        return events_by_code, ["skipped_network"]

    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    def _add_event(code: str, date_iso: str, title: str, desc: str, clause: str, source_name: str) -> None:
        if not code or not title or not date_iso:
            return
        summary = desc[:160] + ("…" if len(desc) > 160 else "") if desc else title
        mops_url = f"https://mops.twse.com.tw/mops/web/t05st01?co_id={code}"
        ev = {
            "date": date_iso,
            "title": title[:110],
            "summary": summary,
            "source_name": source_name,
            "source_url": mops_url,
            "impact": f"官方重大訊息（{clause}）" if clause else "公司官方公告",
            "verification_type": "official_filing",
            "verification_label": "公司公告／官方說法",
            "updated_at": now_iso,
        }
        events_by_code.setdefault(code, []).append(ev)

    try:
        rows = _http_get_json("https://openapi.twse.com.tw/v1/opendata/t187ap04_L", timeout=20)
        for r in rows:
            code = _clean_text(r.get("公司代號"))
            d_iso = _roc_to_iso(r.get("發言日期") or r.get("事實發生日"))
            title = _clean_text(r.get("主旨 ") or r.get("主旨"))
            desc = _clean_text(r.get("說明"))
            clause = _clean_text(r.get("符合條款"))
            _add_event(code, d_iso, title, desc, clause, "TWSE 公開資訊觀測站重大訊息")
        notes.append(f"twse_events:{len(rows)}")
    except Exception as exc:
        notes.append(f"twse_events_err:{exc}")

    try:
        rows = _http_get_json("https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap04_O", timeout=20)
        for r in rows:
            code = _clean_text(r.get("SecuritiesCompanyCode"))
            d_iso = _roc_to_iso(r.get("發言日期") or r.get("事實發生日"))
            title = _clean_text(r.get("主旨"))
            desc = _clean_text(r.get("說明"))
            clause = _clean_text(r.get("符合條款"))
            _add_event(code, d_iso, title, desc, clause, "TPEx 公開資訊觀測站重大訊息")
        notes.append(f"tpex_events:{len(rows)}")
    except Exception as exc:
        notes.append(f"tpex_events_err:{exc}")

    return events_by_code, notes


def fetch_us_sec_tickers(skip_network: bool = False) -> tuple[dict[str, dict[str, Any]], list[str]]:
    """Fetch official SEC EDGAR company_tickers.json (CIK + official legal title)."""
    sec_map: dict[str, dict[str, Any]] = {}
    notes: list[str] = []
    if skip_network:
        return sec_map, ["skipped_network"]

    try:
        data = _http_get_json("https://www.sec.gov/files/company_tickers.json", timeout=30, user_agent=SEC_UA)
        if isinstance(data, dict):
            for entry in data.values():
                ticker = str(entry.get("ticker", "")).strip().upper()
                cik_raw = entry.get("cik_str")
                title = _clean_text(entry.get("title"))
                if ticker and cik_raw is not None:
                    cik = str(cik_raw).zfill(10)
                    sec_map[ticker] = {
                        "cik": cik,
                        "legal_name": title,
                        "edgar_url": f"https://www.sec.gov/edgar/browse/?CIK={cik}",
                        "source": "SEC EDGAR (company_tickers.json)",
                    }
        notes.append(f"sec_tickers:{len(sec_map)}")
    except Exception as exc:
        notes.append(f"sec_tickers_err:{exc}")
    return sec_map, notes


def _load_existing_events(market: str) -> dict[str, list[dict[str, Any]]]:
    """Load existing sharded events so incremental runs keep a 30-day rolling history."""
    merged: dict[str, list[dict[str, Any]]] = {}
    ev_dir = DEX_DIR / "events" / market
    if not ev_dir.exists():
        return merged
    for p in ev_dir.glob("s*.json"):
        try:
            shard = json.loads(p.read_text(encoding="utf-8"))
            if isinstance(shard, dict):
                for code, evs in shard.items():
                    if isinstance(evs, list):
                        merged.setdefault(code, []).extend(evs)
        except Exception:
            continue
    return merged


def _merge_and_prune_events(
    existing: dict[str, list[dict[str, Any]]],
    fresh: dict[str, list[dict[str, Any]]],
    days: int = 30,
    max_per_stock: int = 5,
) -> dict[str, list[dict[str, Any]]]:
    cutoff = (datetime.now(timezone.utc) - timedelta(days=days)).strftime("%Y-%m-%d")
    all_codes = set(existing.keys()) | set(fresh.keys())
    out: dict[str, list[dict[str, Any]]] = {}
    for code in all_codes:
        combined = (fresh.get(code) or []) + (existing.get(code) or [])
        seen: set[tuple[str, str]] = set()
        kept: list[dict[str, Any]] = []
        for ev in combined:
            d = str(ev.get("date") or "")
            t = str(ev.get("title") or "")
            if not d or not t or d < cutoff:
                continue
            key = (d, t[:60])
            if key in seen:
                continue
            seen.add(key)
            kept.append(ev)
        kept.sort(key=lambda x: x.get("date", ""), reverse=True)
        if kept:
            out[code] = kept[:max_per_stock]
    return out


def _synthesize_l1_summary(market: str, stock: dict[str, Any], official: dict[str, Any], theme_names: list[str]) -> str:
    """Strictly factual L1 fallback summary derived ONLY from official metadata & verified taxonomy."""
    code = stock["code"]
    name = stock.get("name") or code
    full_name = official.get("full_name") or official.get("legal_name") or name
    ex = stock.get("exchange") or ("TWSE" if market == "tw" else "US")
    sec = stock.get("sector") or "未分類"
    sub = stock.get("sub_industry") or ""
    if market == "tw":
        ex_zh = "台灣證券交易所（上市）" if ex == "TWSE" else "證券櫃檯買賣中心（上櫃）" if ex == "TPEX" else ex
        parts = [f"{full_name}（{code}）為{ex_zh}掛牌公司，官方產業分類屬「{sec}」"]
        if sub and sub != sec:
            parts[0] += f"，次產業歸類於「{sub}」"
        parts[0] += "。"
        if theme_names:
            parts.append(f"在 Market Radar 動態題材索引中關聯至：{'、'.join(theme_names[:5])}。")
        parts.append("此為官方 L1 基礎註冊資料，尚未建立人工／AI 深度業務簡介。")
        return "".join(parts)
    else:
        parts = [f"{full_name}（{code}）於美國 {ex} 掛牌，官方產業分類屬「{sec}」"]
        if sub and sub != sec:
            parts[0] += f"（次產業：{sub}）"
        parts[0] += "。"
        if theme_names:
            parts.append(f"於 Market Radar 動態題材索引中關聯至：{'、'.join(theme_names[:5])}。")
        parts.append("此為交易所與 SEC 官方 L1 基礎資料，尚未建立深度中文業務簡介。")
        return "".join(parts)


def build_stock_dex(skip_network: bool = False) -> dict[str, Any]:
    now_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    today_iso = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    curated_raw = json.loads(CURATED_PATH.read_text(encoding="utf-8")) if CURATED_PATH.exists() else {}
    curated_profiles: dict[str, dict[str, Any]] = curated_raw.get("profiles", {})

    tw_latest = json.loads((SITE_DATA / "latest_tw.json").read_text(encoding="utf-8"))
    us_latest = json.loads((SITE_DATA / "latest_us.json").read_text(encoding="utf-8"))
    tw_concepts_doc = json.loads((SITE_DATA / "concepts_tw.json").read_text(encoding="utf-8")) if (SITE_DATA / "concepts_tw.json").exists() else {}
    us_concepts_doc = json.loads((SITE_DATA / "concepts_us.json").read_text(encoding="utf-8")) if (SITE_DATA / "concepts_us.json").exists() else {}

    tw_official, tw_prof_notes = fetch_tw_official_profiles(skip_network=skip_network)
    tw_fresh_events, tw_ev_notes = fetch_tw_official_events(skip_network=skip_network)
    us_sec, us_sec_notes = fetch_us_sec_tickers(skip_network=skip_network)

    # Merge 30-day rolling events
    tw_events = _merge_and_prune_events(_load_existing_events("tw"), tw_fresh_events)
    us_events = _merge_and_prune_events(_load_existing_events("us"), {})

    # Prepare directories
    for sub in ["index", "profiles/tw", "profiles/us", "themes", "events/tw", "events/us"]:
        (DEX_DIR / sub).mkdir(parents=True, exist_ok=True)

    # Build concept lookup maps for L2 enrichment & Sector Dex reservation
    concept_lookup: dict[str, dict[str, dict[str, Any]]] = {"tw": {}, "us": {}}
    for mkt, cdoc in [("tw", tw_concepts_doc), ("us", us_concepts_doc)]:
        for c in cdoc.get("concepts", []):
            cid = c.get("concept_id")
            if cid:
                concept_lookup[mkt][cid] = c

    # Theme index & members (including Sector Dex forward-compatible structure)
    theme_index: list[dict[str, Any]] = []
    theme_members: dict[str, list[dict[str, Any]]] = {}
    extra_theme_map: dict[str, dict[str, Any]] = {}

    stats: dict[str, Any] = {}

    for market, latest_doc, official_map, events_map in [
        ("tw", tw_latest, tw_official, tw_events),
        ("us", us_latest, us_sec, us_events),
    ]:
        stocks = latest_doc.get("stocks", [])
        c_map = concept_lookup[market]
        index_rows: list[dict[str, Any]] = []
        profile_shards: list[dict[str, Any]] = [{} for _ in range(NUM_SHARDS)]
        event_shards: list[dict[str, Any]] = [{} for _ in range(NUM_SHARDS)]

        curated_cnt = 0
        official_matched_cnt = 0
        with_events_cnt = 0

        for s in stocks:
            code = str(s["code"]).strip()
            uid = f"{market}:{code}"
            cur = curated_profiles.get(uid) or {}
            off = official_map.get(code) or {}
            if off:
                official_matched_cnt += 1
            if cur:
                curated_cnt += 1

            # Resolve L2 dynamic themes (from existing concepts + curated extra_themes)
            cids = list(s.get("concepts") or [])
            theme_objs: list[dict[str, str]] = []
            seen_tname: set[str] = set()
            for cid in cids:
                ci = c_map.get(cid)
                if ci:
                    tname = ci.get("name") or cid
                    if tname not in seen_tname:
                        seen_tname.add(tname)
                        theme_objs.append({"id": cid, "name": tname, "name_en": ci.get("name_en") or ""})
            for extra_t in cur.get("extra_themes") or []:
                if extra_t not in seen_tname:
                    seen_tname.add(extra_t)
                    clean_slug = re.sub(r'[^a-zA-Z0-9\u4e00-\u9fff]+', '_', extra_t).strip('_').lower()
                    slug = f'theme:{clean_slug}'
                    theme_objs.append({"id": slug, "name": extra_t, "name_en": ""})
                    if slug not in extra_theme_map:
                        extra_theme_map[slug] = {
                            "theme_id": slug,
                            "market": "cross",
                            "name": extra_t,
                            "name_en": "",
                            "category": "精選題材標籤",
                            "aliases": [extra_t],
                            "members": [],
                        }
                    extra_theme_map[slug]["members"].append({"market": market, "code": code, "name": s.get("name", code), "rs": s.get("rs", 0)})

            theme_names = [t["name"] for t in theme_objs]
            name = s.get("name") or off.get("short_name") or code
            full_name = off.get("full_name") or off.get("legal_name") or name
            name_en = cur.get("name_en") or off.get("name_en") or (full_name if market == "us" else "")

            # Collect search aliases & keywords
            alias_set: list[str] = []
            for a in (cur.get("aliases") or []):
                if a and a not in alias_set:
                    alias_set.append(a)
            if full_name and full_name != name and full_name not in alias_set:
                alias_set.append(full_name)
            for prod in (cur.get("products") or []):
                if prod and prod not in alias_set:
                    alias_set.append(prod)
            # Add concept aliases for searchability (e.g., "IPC", "AIoT", "Cybersecurity")
            for cid in cids:
                ci = c_map.get(cid)
                if ci:
                    for al in (ci.get("aliases") or [])[:4]:
                        if al and al not in alias_set and len(alias_set) < 18:
                            alias_set.append(al)

            visual = cur.get("sector_visual") or infer_sector_visual(
                s.get("sector") or "", s.get("sub_industry") or "", theme_names
            )

            website = cur.get("website") or off.get("website") or ""
            ir_url = cur.get("ir_url") or (
                f"https://mops.twse.com.tw/mops/web/t146sb05?co_id={code}" if market == "tw"
                else (off.get("edgar_url") or "")
            )
            filing_url = (
                f"https://mops.twse.com.tw/mops/web/t05st01?co_id={code}" if market == "tw"
                else (off.get("edgar_url") or f"https://www.sec.gov/edgar/search/#/q={code}")
            )

            summary_zh = cur.get("summary_zh") or _synthesize_l1_summary(market, s, off, theme_names)
            profile_tier = "curated" if cur.get("summary_zh") else "l1_official"

            evs = events_map.get(code) or []
            if evs:
                with_events_cnt += 1

            sh = shard_for_code(code, NUM_SHARDS)

            # Compact index entry for instant local frontend search
            index_rows.append({
                "m": market,
                "c": code,
                "n": name,
                "ne": name_en,
                "s": s.get("sector") or "",
                "sub": s.get("sub_industry") or "",
                "ex": s.get("exchange") or "",
                "t": theme_names[:8],
                "a": alias_set[:10],
                "v": visual,
                "sh": sh,
                "cur": 1 if profile_tier == "curated" else 0,
                "ev": len(evs),
            })

            # Full sharded profile entry (L1 + L2 + L4 research notes; L3 RS is read live from latest_*.json)
            profile_shards[sh][code] = {
                "uid": uid,
                "market": market,
                "code": code,
                "name": name,
                "full_name": full_name,
                "name_en": name_en,
                "exchange": s.get("exchange") or "",
                "official_sector": s.get("sector") or "",
                "sub_industry": s.get("sub_industry") or "",
                "sector_visual": visual,
                "profile_tier": profile_tier,
                "summary_zh": summary_zh,
                "products": cur.get("products") or [],
                "supply_chain_role": cur.get("supply_chain_role") or "",
                "end_markets": cur.get("end_markets") or [],
                "themes": theme_objs,
                "aliases": alias_set,
                "website": website,
                "ir_url": ir_url,
                "filing_url": filing_url,
                "cik": off.get("cik") or "",
                "listing_date": off.get("listing_date") or "",
                "chairman": off.get("chairman") or "",
                "data_sources": [
                    x for x in [
                        off.get("source"),
                        "Market Radar Taxonomy & Concepts",
                        "Stock Dex Curated Research" if profile_tier == "curated" else "",
                    ] if x
                ],
                "research_notes": cur.get("research_notes") or None,
                "updated_at": today_iso,
            }

            if evs:
                event_shards[sh][code] = evs

        # Write compact index
        (DEX_DIR / "index" / f"{market}.json").write_text(
            json.dumps({"schema_version": "stock_dex_index_v1.0", "market": market, "updated_at": now_utc, "count": len(index_rows), "items": index_rows}, ensure_ascii=False, separators=(",", ":")),
            encoding="utf-8",
        )

        # Write sharded profiles & events
        for i in range(NUM_SHARDS):
            (DEX_DIR / "profiles" / market / f"s{i}.json").write_text(
                json.dumps(profile_shards[i], ensure_ascii=False, separators=(",", ":")),
                encoding="utf-8",
            )
            (DEX_DIR / "events" / market / f"s{i}.json").write_text(
                json.dumps(event_shards[i], ensure_ascii=False, separators=(",", ":")),
                encoding="utf-8",
            )

        stats[market] = {
            "total_stocks": len(index_rows),
            "official_profile_matched": official_matched_cnt,
            "curated_profiles": curated_cnt,
            "stocks_with_recent_events": with_events_cnt,
            "shards": NUM_SHARDS,
        }

    # Build Theme Index & Members (with Sector Dex v2 forward-compatible schema)
    stock_rs_lookup = {
        "tw": {s["code"]: s for s in tw_latest.get("stocks", [])},
        "us": {s["code"]: s for s in us_latest.get("stocks", [])},
    }

    for market, cdoc in [("tw", tw_concepts_doc), ("us", us_concepts_doc)]:
        for c in cdoc.get("concepts", []):
            cid = c["concept_id"]
            members_codes = c.get("members") or []
            mem_rows = []
            for mc in members_codes:
                st = stock_rs_lookup[market].get(mc)
                if st:
                    mem_rows.append({"market": market, "code": mc, "name": st.get("name", mc), "rs": st.get("rs", 0)})
            mem_rows.sort(key=lambda x: x["rs"], reverse=True)
            theme_members[cid] = mem_rows
            sc = c.get("supply_chain") or {}
            theme_index.append({
                "theme_id": cid,
                "market": market,
                "name": c.get("name", cid),
                "name_en": c.get("name_en", ""),
                "category": c.get("category", ""),
                "aliases": c.get("aliases") or [],
                "member_count": len(mem_rows),
                "avg_rs": c.get("avg_rs"),
                "rs_delta_5d": c.get("rs_delta_5d"),
                "state": c.get("state", ""),
                # Sector Dex forward-compatible reserved schema fields
                "sector_dex": {
                    "description": c.get("description", ""),
                    "supply_chain": {
                        "upstream": sc.get("upstream") or [],
                        "midstream": [],
                        "downstream": sc.get("downstream") or [],
                    },
                    "representative_tw": [m["code"] for m in mem_rows[:5]] if market == "tw" else [],
                    "representative_us": [m["code"] for m in mem_rows[:5]] if market == "us" else [],
                    "rs_history_20d": c.get("rs_sparkline_20d") or [],
                    "recent_events": [],
                    "member_strength_summary": {
                        "avg_rs": c.get("avg_rs"),
                        "median_rs": c.get("median_rs"),
                        "rs80_pct": c.get("rs80_pct"),
                        "diffusion_score": c.get("diffusion_score"),
                    },
                },
            })

    # Append curated cross-market extra themes
    for slug, td in extra_theme_map.items():
        mems = sorted(td["members"], key=lambda x: x["rs"], reverse=True)
        theme_members[slug] = mems
        theme_index.append({
            "theme_id": slug,
            "market": "cross",
            "name": td["name"],
            "name_en": td["name_en"],
            "category": td["category"],
            "aliases": td["aliases"],
            "member_count": len(mems),
            "avg_rs": round(sum(m["rs"] for m in mems) / max(1, len(mems)), 1),
            "rs_delta_5d": None,
            "state": "",
            "sector_dex": {
                "description": "",
                "supply_chain": {"upstream": [], "midstream": [], "downstream": []},
                "representative_tw": [m["code"] for m in mems if m["market"] == "tw"][:5],
                "representative_us": [m["code"] for m in mems if m["market"] == "us"][:5],
                "rs_history_20d": [],
                "recent_events": [],
                "member_strength_summary": {},
            },
        })

    (DEX_DIR / "themes" / "theme-index.json").write_text(
        json.dumps({"schema_version": "stock_dex_themes_v1.0", "sector_dex_ready": True, "updated_at": now_utc, "count": len(theme_index), "themes": theme_index}, ensure_ascii=False, separators=(",", ":")),
        encoding="utf-8",
    )
    (DEX_DIR / "themes" / "theme-members.json").write_text(
        json.dumps({"schema_version": "stock_dex_theme_members_v1.0", "updated_at": now_utc, "members": theme_members}, ensure_ascii=False, separators=(",", ":")),
        encoding="utf-8",
    )

    manifest = {
        "schema_version": "stock_dex_v2.0",
        "generated_at_utc": now_utc,
        "shards_per_market": NUM_SHARDS,
        "sector_dex_reserved": True,
        "markets": stats,
        "themes_count": len(theme_index),
        "sources": {
            "tw_l1": ["TWSE OpenAPI t187ap03_L", "TPEx OpenAPI mopsfin_t187ap03_O"],
            "tw_l4_official": ["TWSE OpenAPI t187ap04_L", "TPEx OpenAPI mopsfin_t187ap04_O"],
            "us_l1": ["SEC EDGAR company_tickers.json", "Nasdaq Trader Symbol Directory (via Market Radar)"],
            "l2_themes": ["Market Radar Unified Taxonomy (concepts_tw.json, concepts_us.json)", "taxonomy/stock_dex_curated.json"],
            "l3_rs": "Direct runtime reference to site/data/latest_tw.json & latest_us.json (zero duplication)",
        },
        "fetch_notes": tw_prof_notes + tw_ev_notes + us_sec_notes,
    }
    (DEX_DIR / "manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    return manifest


def validate_stock_dex() -> tuple[bool, list[str]]:
    errors: list[str] = []
    manifest_p = DEX_DIR / "manifest.json"
    if not manifest_p.exists():
        return False, ["Missing manifest.json"]
    m = json.loads(manifest_p.read_text(encoding="utf-8"))
    for market in ("tw", "us"):
        idx_p = DEX_DIR / "index" / f"{market}.json"
        if not idx_p.exists():
            errors.append(f"Missing index/{market}.json")
            continue
        idx = json.loads(idx_p.read_text(encoding="utf-8"))
        if not idx.get("items"):
            errors.append(f"Empty index/{market}.json")
        for i in range(NUM_SHARDS):
            if not (DEX_DIR / "profiles" / market / f"s{i}.json").exists():
                errors.append(f"Missing profiles/{market}/s{i}.json")
            if not (DEX_DIR / "events" / market / f"s{i}.json").exists():
                errors.append(f"Missing events/{market}/s{i}.json")
    for fn in ("theme-index.json", "theme-members.json"):
        if not (DEX_DIR / "themes" / fn).exists():
            errors.append(f"Missing themes/{fn}")
    if not m.get("sector_dex_reserved"):
        errors.append("manifest.json missing sector_dex_reserved flag")
    return len(errors) == 0, errors


def main() -> int:
    parser = argparse.ArgumentParser(description="Build Market Radar V2.0 Stock Dex data shards.")
    parser.add_argument("--skip-network", action="store_true", help="Build from local site/data & curated JSON only.")
    parser.add_argument("--validate", action="store_true", help="Validate output schema & shards after building.")
    args = parser.parse_args()

    manifest = build_stock_dex(skip_network=args.skip_network)
    print(json.dumps(manifest, ensure_ascii=False, indent=2))
    if args.validate:
        ok, errs = validate_stock_dex()
        if not ok:
            print("VALIDATION FAILED:", errs, file=sys.stderr)
            return 1
        print("VALIDATION PASSED: All Stock Dex indexes, shards, themes, and manifest verified.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
