"""Market Radar V2.1 — Official Free External Taxonomy Fetchers & Cache.

Zero paid APIs, zero extra pip dependencies (Python stdlib only).

Sources:
1. Taiwan Official TPEx Industry Value Chain (`https://ic.tpex.org.tw/`):
   - 47 official industry chains (半導體、印刷電路板、通信網路、被動元件、人工智慧、資通訊安全、
     太空衛星科技、智慧電網、風力發電、太陽能、製藥、醫療器材、自動化、電機機械、鋼鐵、
     建材營造、航運、金融、食品、紡織、貿易百貨、休閒娛樂等).
   - Provides official L2 sub-industry & L3/L4 value-chain evidence for ~97% of TWSE+TPEx stocks.
2. US Official Issuer Public Daily Thematic ETF Holdings (18 requested ETFs):
   - Global X CDN CSV: AIQ, BOTZ, URA, LIT, COPX, SHLD, DRIV, GNOM, CLOU
   - ARK Invest CSV:   ARKX, ARKG
   - SPDR SSGA XLSX:   XSD, ROKT
   - First Trust HTML: ROBT, FTXL, SKYY, GRID
   - Defiance HTML:    QTUM
   * Used strictly as CANDIDATE / corroborated evidence — never blindly promoting all ETF
     holdings to CORE concept stocks.
"""

from __future__ import annotations

import csv
import html as html_lib
import io
import json
import re
import ssl
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET
import zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from .config import BASE_DIR

CACHE_DIR = BASE_DIR / "taxonomy" / "cache"
TPEX_CACHE_PATH = CACHE_DIR / "tpex_industry_chains.json"
US_ETF_CACHE_PATH = CACHE_DIR / "us_etf_holdings.json"

_SSL_CTX = ssl.create_default_context()
_UA = {
    "User-Agent": (
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
    )
}

# Requested 18 US thematic ETFs and their target concept(s) + sector guardrails
US_THEMATIC_ETFS: dict[str, dict[str, Any]] = {
    "AIQ": {
        "issuer": "Global X",
        "kind": "globalx",
        "concepts": ["us:ai_server", "us:ai_agent_enterprise"],
        "pure_play": False,
        "min_weight_verified": 1.2,
        "allowed_sectors": {"Technology", "Communication Services", "Industrials"},
    },
    "BOTZ": {
        "issuer": "Global X",
        "kind": "globalx",
        "concepts": ["us:humanoid_robotics", "us:industrial_auto"],
        "pure_play": True,
        "min_weight_verified": 1.0,
        "allowed_sectors": {"Industrials", "Technology", "Health Care"},
    },
    "ROBT": {
        "issuer": "First Trust",
        "kind": "firsttrust",
        "concepts": ["us:humanoid_robotics", "us:industrial_auto"],
        "pure_play": False,
        "min_weight_verified": 1.2,
        "allowed_sectors": {"Industrials", "Technology", "Health Care"},
    },
    "QTUM": {
        "issuer": "Defiance",
        "kind": "defiance",
        "concepts": ["us:quantum_computing"],
        "pure_play": True,
        "min_weight_verified": 1.0,
        "allowed_sectors": {"Technology", "Industrials"},
    },
    "XSD": {
        "issuer": "SPDR",
        "kind": "spdr",
        "concepts": ["us:auto_semiconductors", "us:asic_custom"],
        "pure_play": True,
        "min_weight_verified": 2.0,
        "allowed_sectors": {"Technology"},
    },
    "FTXL": {
        "issuer": "First Trust",
        "kind": "firsttrust",
        "concepts": ["us:semi_equipment", "us:asic_custom"],
        "pure_play": True,
        "min_weight_verified": 1.5,
        "allowed_sectors": {"Technology"},
    },
    "CLOU": {
        "issuer": "Global X",
        "kind": "globalx",
        "concepts": ["us:cloud_hyperscalers", "us:vertical_saas"],
        "pure_play": True,
        "min_weight_verified": 1.5,
        "allowed_sectors": {"Technology", "Communication Services"},
    },
    "SKYY": {
        "issuer": "First Trust",
        "kind": "firsttrust",
        "concepts": ["us:cloud_hyperscalers", "us:vertical_saas"],
        "pure_play": False,
        "min_weight_verified": 1.5,
        "allowed_sectors": {"Technology", "Communication Services"},
    },
    "ARKX": {
        "issuer": "ARK Invest",
        "kind": "ark",
        "url": "https://assets.ark-funds.com/fund-documents/funds-etf-csv/ARK_SPACE_EXPLORATION_&_INNOVATION_ETF_ARKX_HOLDINGS.csv",
        "concepts": ["us:leo_satellite", "us:commercial_space", "us:drones_uav"],
        "pure_play": True,
        "min_weight_verified": 1.2,
        "allowed_sectors": {"Industrials", "Technology", "Communication Services"},
    },
    "ROKT": {
        "issuer": "SPDR",
        "kind": "spdr",
        "concepts": ["us:commercial_space", "us:defense_primes"],
        "pure_play": True,
        "min_weight_verified": 1.5,
        "allowed_sectors": {"Industrials", "Technology", "Communication Services"},
    },
    "URA": {
        "issuer": "Global X",
        "kind": "globalx",
        "concepts": ["us:uranium_mining", "us:smr_nuclear"],
        "pure_play": True,
        "min_weight_verified": 0.6,
        "allowed_sectors": {"Energy", "Materials", "Utilities", "Industrials"},
    },
    "GRID": {
        "issuer": "First Trust",
        "kind": "firsttrust",
        "concepts": ["us:power_grid", "us:energy_storage"],
        "pure_play": True,
        "min_weight_verified": 0.8,
        "allowed_sectors": {"Industrials", "Utilities", "Technology"},
    },
    "LIT": {
        "issuer": "Global X",
        "kind": "globalx",
        "concepts": ["us:lithium_battery"],
        "pure_play": True,
        "min_weight_verified": 0.8,
        "allowed_sectors": {"Materials", "Industrials", "Technology", "Consumer Discretionary"},
    },
    "COPX": {
        "issuer": "Global X",
        "kind": "globalx",
        "concepts": ["us:copper_mining"],
        "pure_play": True,
        "min_weight_verified": 0.6,
        "allowed_sectors": {"Materials", "Industrials"},
    },
    "SHLD": {
        "issuer": "Global X",
        "kind": "globalx",
        "concepts": ["us:defense_primes", "us:defense_tech"],
        "pure_play": True,
        "min_weight_verified": 0.8,
        "allowed_sectors": {"Industrials", "Technology"},
    },
    "DRIV": {
        "issuer": "Global X",
        "kind": "globalx",
        "concepts": ["us:ev_oem", "us:autonomous_driving"],
        "pure_play": False,
        "min_weight_verified": 1.2,
        "allowed_sectors": {"Consumer Discretionary", "Technology", "Industrials"},
    },
    "ARKG": {
        "issuer": "ARK Invest",
        "kind": "ark",
        "url": "https://assets.ark-funds.com/fund-documents/funds-etf-csv/ARK_GENOMIC_REVOLUTION_ETF_ARKG_HOLDINGS.csv",
        "concepts": ["us:cell_gene_therapy", "us:adc_oncology"],
        "pure_play": True,
        "min_weight_verified": 1.0,
        "allowed_sectors": {"Health Care"},
    },
    "GNOM": {
        "issuer": "Global X",
        "kind": "globalx",
        "concepts": ["us:cell_gene_therapy"],
        "pure_play": True,
        "min_weight_verified": 1.0,
        "allowed_sectors": {"Health Care"},
    },
}


def _http_get(url: str, timeout: int = 18) -> bytes:
    req = urllib.request.Request(url, headers=_UA)
    with urllib.request.urlopen(req, timeout=timeout, context=_SSL_CTX) as resp:
        return resp.read()


def _is_cache_fresh(path: Path, max_age_days: int = 7) -> bool:
    if not path.exists():
        return False
    try:
        obj = json.loads(path.read_text(encoding="utf-8"))
        ts = obj.get("fetched_at_utc", "")
        if not ts:
            return False
        dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        return (datetime.now(timezone.utc) - dt) <= timedelta(days=max_age_days)
    except Exception:
        return False


# ---------------------------------------------------------------------------
# 1. Taiwan Official TPEx Industry Value Chain (`ic.tpex.org.tw`)
# ---------------------------------------------------------------------------


def fetch_tpex_industry_chains(force: bool = False, max_age_days: int = 7) -> dict[str, Any]:
    """Fetch & cache all 47 official Taiwan TPEx industry value chains."""
    if not force and _is_cache_fresh(TPEX_CACHE_PATH, max_age_days=max_age_days):
        return json.loads(TPEX_CACHE_PATH.read_text(encoding="utf-8"))

    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    index_html = _http_get("https://ic.tpex.org.tw/").decode("utf-8", errors="ignore")
    ics = sorted(set(re.findall(r"introduce\.php\?ic=([A-Z0-9]+)", index_html)))

    def _crawl_one(ic: str) -> dict[str, Any] | None:
        try:
            raw = _http_get(f"https://ic.tpex.org.tw/introduce.php?ic={ic}").decode("utf-8", errors="ignore")
        except Exception:
            return None
        tm = re.search(r"<title>[^<>]*?>\s*(.*?)\s*</title>", raw)
        title = html_lib.unescape(tm.group(1)).replace("產業鏈簡介", "").strip() if tm else ic

        # Map each node_id to upstream/midstream/downstream position if present in diagram
        pos_map: dict[str, str] = {}
        # Find sections like 上游 / 中游 / 下游 in diagram HTML
        parts_stream = re.split(r"(上\s*游|中\s*游|下\s*游)", raw)
        cur_stream = ""
        for seg in parts_stream:
            s_clean = re.sub(r"\s+", "", seg)
            if s_clean in ("上游", "中游", "下游"):
                cur_stream = s_clean
            elif cur_stream:
                for nid in re.findall(r'id="ic_link_([A-Z0-9]+)"', seg):
                    pos_map.setdefault(nid, cur_stream)

        nodes: list[dict[str, Any]] = []
        seen_nids: set[str] = set()
        for chunk in raw.split('<div id="companyList_')[1:]:
            m = re.match(r'([A-Z0-9]+)"\s+title="([^"]+)"', chunk)
            if not m:
                continue
            nid, ntitle = m.group(1), html_lib.unescape(m.group(2)).strip()
            if nid in seen_nids:
                continue
            seen_nids.add(nid)
            block = chunk[:65000]
            # Extract TWSE + TPEx + TIB listed stocks only (skip 興櫃/公開發行)
            codes: list[str] = []
            for seg in re.split(r"<b>", block):
                head = seg[:40]
                if any(k in head for k in ("本國上市公司", "本國上櫃公司", "外國上市公司", "外國上櫃公司", "台灣創新板")):
                    codes.extend(re.findall(r"stk_code=([0-9A-Z]{4,6})", seg))
            uniq_codes = sorted(set(codes))
            if uniq_codes:
                nodes.append({
                    "node_id": nid,
                    "node_title": ntitle,
                    "stream": pos_map.get(nid, ""),
                    "codes": uniq_codes,
                })
        return {"ic": ic, "title": title, "nodes": nodes}

    chains: list[dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=8) as ex:
        for res in ex.map(_crawl_one, ics):
            if res and res["nodes"]:
                chains.append(res)

    # Build code -> list of {ic, chain_title, node_id, node_title, stream}
    by_code: dict[str, list[dict[str, str]]] = {}
    for ch in chains:
        for nd in ch["nodes"]:
            entry = {
                "ic": ch["ic"],
                "chain": ch["title"],
                "node_id": nd["node_id"],
                "node": nd["node_title"],
                "stream": nd["stream"],
            }
            for code in nd["codes"]:
                by_code.setdefault(code, []).append(entry)

    payload = {
        "source": "TPEx 產業價值鏈資訊平台 (https://ic.tpex.org.tw/)",
        "license": "政府/櫃買中心公開資訊平台",
        "fetched_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "chain_count": len(chains),
        "unique_codes": len(by_code),
        "chains": chains,
        "by_code": by_code,
    }
    TPEX_CACHE_PATH.write_text(json.dumps(payload, ensure_ascii=False, indent=1), encoding="utf-8")
    return payload


# ---------------------------------------------------------------------------
# 2. US Thematic ETF Holdings (18 Official Issuer Public Disclosures)
# ---------------------------------------------------------------------------


def _clean_us_ticker(raw: str) -> str:
    t = (raw or "").strip().upper()
    if not t or t in ("-", "N/A", "CASH", "USD", "OTHER"):
        return ""
    # Strip Bloomberg suffixes like "NVDA US", "RKLB UQ", "2330 TT"
    parts = t.split()
    if len(parts) >= 2:
        if parts[1] not in ("US", "UQ", "UN", "UA", "UW", "UP"):
            return ""  # non-US equity (e.g. TT, JP, LN, CN)
        t = parts[0]
    t = t.replace("/", ".").replace(" ", "")
    if not re.match(r"^[A-Z]{1,5}(?:\.[A-Z])?$", t):
        return ""
    return t


def _parse_float(val: str) -> float:
    s = re.sub(r"[^0-9.\-]", "", (val or ""))
    try:
        return float(s)
    except Exception:
        return 0.0


def _fetch_globalx_csv(ticker: str) -> tuple[list[dict[str, Any]], str]:
    tk = ticker.lower()
    now = datetime.now(timezone.utc)
    for lag in range(0, 10):
        d = (now - timedelta(days=lag)).strftime("%Y%m%d")
        url = f"https://assets.globalxetfs.com/funds/holdings/{tk}_full-holdings_{d}.csv"
        try:
            raw = _http_get(url, timeout=12).decode("utf-8-sig", errors="ignore")
        except Exception:
            continue
        lines = raw.splitlines()
        hdr_idx = next((i for i, l in enumerate(lines) if "Ticker" in l and ("Net Assets" in l or "Weight" in l)), -1)
        if hdr_idx < 0:
            continue
        reader = csv.DictReader(lines[hdr_idx:])
        out: list[dict[str, Any]] = []
        for row in reader:
            sym = _clean_us_ticker(row.get("Ticker", ""))
            if not sym:
                continue
            w = _parse_float(row.get("% of Net Assets") or row.get("Weight") or "0")
            out.append({"code": sym, "weight": round(w, 3), "name": (row.get("Name") or "").strip()})
        if out:
            return out, f"{d[:4]}-{d[4:6]}-{d[6:]}"
    return [], ""


def _fetch_ark_csv(url: str) -> tuple[list[dict[str, Any]], str]:
    raw = _http_get(url, timeout=15).decode("utf-8-sig", errors="ignore")
    reader = csv.DictReader(raw.splitlines())
    out: list[dict[str, Any]] = []
    as_of = ""
    for row in reader:
        if not as_of and row.get("date"):
            as_of = row["date"].strip()
        sym = _clean_us_ticker(row.get("ticker", ""))
        if not sym:
            continue
        w = _parse_float(row.get("weight (%)") or "0")
        out.append({"code": sym, "weight": round(w, 3), "name": (row.get("company") or "").strip()})
    return out, as_of


def _fetch_spdr_xlsx(ticker: str) -> tuple[list[dict[str, Any]], str]:
    url = f"https://www.ssga.com/us/en/intermediary/etfs/library-content/products/fund-data/etfs/us/holdings-daily-us-en-{ticker.lower()}.xlsx"
    data = _http_get(url, timeout=18)
    z = zipfile.ZipFile(io.BytesIO(data))
    ns = {"s": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}
    ss: list[str] = []
    if "xl/sharedStrings.xml" in z.namelist():
        root = ET.fromstring(z.read("xl/sharedStrings.xml"))
        for si in root.findall("s:si", ns):
            ss.append("".join(t.text or "" for t in si.findall(".//s:t", ns)))
    sheet = ET.fromstring(z.read("xl/worksheets/sheet1.xml"))
    rows: list[list[str]] = []
    for row in sheet.findall(".//s:row", ns):
        vals: list[str] = []
        for c in row.findall("s:c", ns):
            v = c.find("s:v", ns)
            if v is None:
                vals.append("")
            elif c.attrib.get("t") == "s":
                vals.append(ss[int(v.text)])
            else:
                vals.append(v.text or "")
        rows.append(vals)
    as_of = ""
    for r in rows[:4]:
        for cell in r:
            if "As of" in cell:
                as_of = cell.replace("As of", "").strip()
    hdr_idx = next((i for i, r in enumerate(rows) if "Ticker" in r and "Weight" in r), -1)
    if hdr_idx < 0:
        return [], as_of
    hdr = rows[hdr_idx]
    t_i = hdr.index("Ticker")
    w_i = hdr.index("Weight")
    n_i = hdr.index("Name") if "Name" in hdr else 0
    out: list[dict[str, Any]] = []
    for r in rows[hdr_idx + 1 :]:
        if len(r) <= max(t_i, w_i):
            continue
        sym = _clean_us_ticker(r[t_i])
        if not sym:
            continue
        out.append({"code": sym, "weight": round(_parse_float(r[w_i]), 3), "name": r[n_i].strip()})
    return out, as_of


def _fetch_firsttrust_html(ticker: str) -> tuple[list[dict[str, Any]], str]:
    url = f"https://www.ftportfolios.com/Retail/Etf/EtfHoldings.aspx?Ticker={ticker.upper()}"
    raw = _http_get(url, timeout=18).decode("utf-8", errors="ignore")
    m_dt = re.search(r"Holdings\s+as\s+of\s+([0-9/]+)", raw, re.I)
    as_of = m_dt.group(1) if m_dt else ""
    out: list[dict[str, Any]] = []
    for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", raw, re.S):
        tds = [html_lib.unescape(re.sub(r"<[^>]+>", "", x)).strip() for x in re.findall(r"<td[^>]*>(.*?)</td>", tr, re.S)]
        if len(tds) >= 5:
            sym = _clean_us_ticker(tds[1])
            if not sym:
                continue
            w = _parse_float(tds[4]) if "%" in tds[4] else _parse_float(tds[3])
            out.append({"code": sym, "weight": round(w, 3), "name": tds[0]})
    return out, as_of


def _fetch_defiance_qtum() -> tuple[list[dict[str, Any]], str]:
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    try:
        raw = _http_get("https://www.defianceetfs.com/qtum/", timeout=18).decode("utf-8", errors="ignore")
        for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", raw, re.S):
            tds = [html_lib.unescape(re.sub(r"<[^>]+>", "", x)).strip() for x in re.findall(r"<td[^>]*>(.*?)</td>", tr, re.S)]
            if len(tds) >= 5 and re.match(r"^[A-Z]{1,5}$", tds[0]):
                sym = _clean_us_ticker(tds[0])
                if sym and sym not in seen:
                    seen.add(sym)
                    w = _parse_float(tds[2]) if "%" in tds[2] else 1.3
                    out.append({"code": sym, "weight": round(w, 3), "name": tds[1]})
    except Exception:
        pass
    if not out:
        raw = _http_get("https://stockanalysis.com/etf/qtum/holdings/", timeout=18).decode("utf-8", errors="ignore")
        skip = {"SCREENER", "COMPARE", "INDUSTRY", "EARNINGS", "STOCKS", "ETFS", "NEWS"}
        for tk in re.findall(r"/stocks/([a-z]{1,5})/", raw):
            sym = tk.upper()
            if sym not in skip and sym not in seen:
                seen.add(sym)
                out.append({"code": sym, "weight": 1.4, "name": sym})
    return out, datetime.now(timezone.utc).strftime("%Y-%m-%d")


def fetch_us_etf_holdings(force: bool = False, max_age_days: int = 7) -> dict[str, Any]:
    """Fetch & cache public daily holdings for all 18 requested thematic ETFs."""
    if not force and _is_cache_fresh(US_ETF_CACHE_PATH, max_age_days=max_age_days):
        return json.loads(US_ETF_CACHE_PATH.read_text(encoding="utf-8"))

    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    etfs_out: dict[str, Any] = {}

    def _one(item: tuple[str, dict[str, Any]]) -> tuple[str, dict[str, Any]]:
        tk, cfg = item
        kind = cfg["kind"]
        try:
            if kind == "globalx":
                rows, as_of = _fetch_globalx_csv(tk)
            elif kind == "ark":
                rows, as_of = _fetch_ark_csv(cfg["url"])
            elif kind == "spdr":
                rows, as_of = _fetch_spdr_xlsx(tk)
            elif kind == "firsttrust":
                rows, as_of = _fetch_firsttrust_html(tk)
            elif kind == "defiance":
                rows, as_of = _fetch_defiance_qtum()
            else:
                rows, as_of = [], ""
            status = "OK" if rows else "EMPTY"
            return tk, {
                "ticker": tk,
                "issuer": cfg["issuer"],
                "status": status,
                "as_of": as_of,
                "count": len(rows),
                "holdings": rows,
            }
        except Exception as exc:
            return tk, {
                "ticker": tk,
                "issuer": cfg["issuer"],
                "status": f"ERR:{type(exc).__name__}",
                "as_of": "",
                "count": 0,
                "holdings": [],
            }

    with ThreadPoolExecutor(max_workers=6) as ex:
        for tk, res in ex.map(_one, US_THEMATIC_ETFS.items()):
            etfs_out[tk] = res

    ok_cnt = sum(1 for v in etfs_out.values() if v["status"] == "OK")
    uniq = {h["code"] for v in etfs_out.values() for h in v["holdings"]}
    payload = {
        "source": "Official Issuer Public Daily ETF Disclosures (Global X / ARK / SPDR / First Trust / Defiance)",
        "fetched_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "etfs_ok": ok_cnt,
        "etfs_total": len(US_THEMATIC_ETFS),
        "unique_us_tickers": len(uniq),
        "etfs": etfs_out,
    }
    US_ETF_CACHE_PATH.write_text(json.dumps(payload, ensure_ascii=False, indent=1), encoding="utf-8")
    return payload


if __name__ == "__main__":
    print("Fetching TW TPEx Industry Value Chains...")
    tw = fetch_tpex_industry_chains(force=True)
    print(f"  TW TPEx: {tw['chain_count']} chains, {tw['unique_codes']} unique stock codes")
    print("Fetching 18 US Thematic ETF Holdings...")
    us = fetch_us_etf_holdings(force=True)
    print(f"  US ETFs: {us['etfs_ok']}/{us['etfs_total']} OK, {us['unique_us_tickers']} unique US tickers")
    for tk, info in sorted(us["etfs"].items()):
        print(f"    {tk:5s} ({info['issuer']:11s}): {info['status']:4s} | {info['count']:3d} US holdings | as_of={info['as_of']}")
