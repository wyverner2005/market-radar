"""Market Radar V3 — Stage A Quantitative Prescreen for Gemini & AI Hub (`02_Gemini_Scan`).

Strict Scope Rules:
- Reads ONLY Market Radar exported JSONs & chart shards (ZERO duplicate market scraping).
- Scans strictly:
  1. Binance USDT-M Perpetual Futures full market (4H + 30M, closed candles only)
  2. Market Radar TW full market (1D + 1H)
  3. Market Radar US full market (1D + 1H)
- Does NOT scan existing watchlists (00 / strong / 7d / 4w) and does NOT alter Muse's 3x/day tasks.
- Stage A is 100% deterministic Python (0 LLM tokens), filtering thousands of instruments down to
  high-quality structural candidates for downstream Gemini / GPT Sol review.
- Explicitly retains early RS improvers (RS 45-79 with sharp RS acceleration) and hard-excludes
  vertical spikes or severe overextension away from SMA30/45/60.
- Emits standardized Schema v1.0.0 JSON with `review_status: "PENDING_GPT_REVIEW"`.
  (NEVER writes directly to `04_AI_Selection` or RS Scanner AI Selection.)
"""

from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .config import SITE_DATA_DIR

SCHEMA_VERSION = "1.0.0"

HUB_FOLDERS = {
    "00_Config": "1fA0FM68754NV8VeEVYRrmzOQVmTxz_Ff",
    "01_TV_Alerts": "1-Y4uiNtzbEtgcvWIeSl1P6fkdCH1dluv",
    "02_Gemini_Scan": "1A4njMhNEdhCIqJSLOeaXwyXRj5eJH4bW",
    "03_GPT_Review": "1UO1AnTnaPKbBeFk0QgOq2uLKIzeyv0rP",
    "04_AI_Selection": "1yiIauW_cw736MsugIETpSh9AjjSBLac0",
    "05_Feedback": "16u4bbM4xfbfDubIkZqGE7CmBH-DxIr-E",
    "06_Logs": "1_3Uzfq49RxbQratKgayUTJFMtu9B6SZU",
}

FORBIDDEN_SECRET_KEYS = {
    "sessionid", "cookie", "api_secret", "private_key",
    "password", "position_size", "account_balance", "pnl",
}

RS_SCANNER_BASE = "https://wyverner2005.github.io/knowledge-planet/trading-in-the-zone/rs_30m_4h_1d.html"


def _sma(vals: list[float], period: int) -> float | None:
    if len(vals) < period:
        return None
    return sum(vals[-period:]) / period


def _assert_no_secrets(obj: Any, path: str = "") -> None:
    if isinstance(obj, dict):
        for k, v in obj.items():
            kl = str(k).lower()
            if kl in FORBIDDEN_SECRET_KEYS:
                raise ValueError(f"Security guardrail blocked forbidden key '{path}.{k}'")
            _assert_no_secrets(v, f"{path}.{k}")
    elif isinstance(obj, list):
        for i, it in enumerate(obj):
            _assert_no_secrets(it, f"{path}[{i}]")


def _make_event_id(idempotency_key: str) -> str:
    digest = hashlib.sha256(idempotency_key.encode("utf-8")).hexdigest()[:12]
    return f"ai_evt_{digest}"


def _evaluate_dual_tf_structure(
    htf_bars: list[list[Any]],
    ltf_bars: list[list[Any]],
    rs_main: float,
    rs_delta: float,
    is_crypto: bool,
) -> dict[str, Any] | None:
    """Evaluate dual-timeframe SMA 30/45/60 structure (0 LLM tokens).

    Returns candidate dict if structural criteria pass, else None.
    """
    if len(htf_bars) < 65:
        return None

    hc = [float(b[4]) for b in htf_bars]
    hh = [float(b[2]) for b in htf_bars]
    hl = [float(b[3]) for b in htf_bars]
    hv = [float(b[5]) for b in htf_bars]
    last_c = hc[-1]
    if last_c <= 0:
        return None

    # 1. Hard-exclude vertical spikes & severe overextension
    ret_3bar = (hc[-1] / hc[-4] - 1.0) * 100.0 if hc[-4] > 0 else 0.0
    if ret_3bar > (24.0 if is_crypto else 18.0):
        return None

    sma30 = _sma(hc, 30)
    sma45 = _sma(hc, 45)
    sma60 = _sma(hc, 60)
    prev_sma30 = _sma(hc[:-3], 30)
    prev_sma45 = _sma(hc[:-3], 45)
    prev_sma60 = _sma(hc[:-3], 60)
    if not (sma30 and sma45 and sma60 and prev_sma30 and prev_sma45 and prev_sma60):
        return None

    dist_sma30_pct = (last_c / sma30 - 1.0) * 100.0
    # Exclude overextended chases (> 12% above SMA30) or deep downtrends (< -4% below SMA30)
    if dist_sma30_pct > 12.0 or dist_sma30_pct < -3.5:
        return None

    # 2. High-timeframe bullish SMA30/45/60 alignment or tight coil launch
    bull_aligned = (last_c > sma30 >= sma45 * 0.995 >= sma60 * 0.99) and (sma30 > prev_sma30) and (sma45 >= prev_sma45 * 0.999)
    ma_spread_pct = ((max(sma30, sma45, sma60) - min(sma30, sma45, sma60)) / last_c) * 100.0
    coiled_break = (ma_spread_pct <= 3.5) and (last_c > max(sma30, sma45, sma60)) and (sma30 >= prev_sma30)

    if not (bull_aligned or coiled_break):
        return None

    # Exclude massively stretched MA fan (too late in trend)
    if ma_spread_pct > 13.0:
        return None

    # 3. RS qualification: do NOT force RS>=80; explicitly allow early RS improvers!
    early_improver = (45 <= rs_main < 80) and (rs_delta >= 8)
    strong_rs = rs_main >= 72
    if not (strong_rs or early_improver):
        return None

    # HTF volume & structural pivot check
    avg_hv = _sma(hv[:-1], 20) or 1.0
    rvol_htf = hv[-1] / avg_hv if avg_hv > 0 else 1.0
    prior_20_hi = max(hh[-21:-1])
    near_breakout = last_c >= prior_20_hi * 0.975
    broke_out = last_c > prior_20_hi
    pullback_reclaim = (hl[-1] <= sma30 * 1.02 or min(hl[-3:]) <= sma30 * 1.015) and (last_c > sma30) and (last_c >= float(htf_bars[-1][1]))

    # 4. Low-timeframe confirmation (30M for Crypto, 1H for TW/US)
    ltf_ok = False
    ltf_pullback_pin = False
    ltf_sudden_vol = False
    ltf_steady_climb = False
    rvol_ltf = None
    if len(ltf_bars) >= 62:
        lc = [float(b[4]) for b in ltf_bars]
        ll = [float(b[3]) for b in ltf_bars]
        lo = [float(b[1]) for b in ltf_bars]
        lh = [float(b[2]) for b in ltf_bars]
        lv = [float(b[5]) for b in ltf_bars]
        l30 = _sma(lc, 30)
        l45 = _sma(lc, 45)
        l60 = _sma(lc, 60)
        pl30 = _sma(lc[:-4], 30)
        avg_lv = _sma(lv[:-1], 20) or 1.0
        rvol_ltf = round(lv[-1] / avg_lv, 2) if avg_lv > 0 else 1.0
        ltf_sudden_vol = any((lv[-k] / avg_lv) >= 2.5 for k in (1, 2, 3)) if avg_lv > 0 else False

        if l30 and l45 and l60 and pl30:
            l_dist = (lc[-1] / l30 - 1.0) * 100.0
            l_spread = ((max(l30, l45, l60) - min(l30, l45, l60)) / lc[-1]) * 100.0
            ltf_steady_climb = (lc[-1] > l30 > l45 > l60) and (l30 > pl30) and (0.0 <= l_dist <= 5.5) and (l_spread <= 6.0)
            # Pin bar / pullback reclaim on LTF near SMA30/45
            rng = max(1e-9, lh[-1] - ll[-1])
            lower_wick = (min(lo[-1], lc[-1]) - ll[-1]) / rng
            ltf_pullback_pin = (min(ll[-3:]) <= l30 * 1.012) and (lc[-1] > l30) and (lower_wick >= 0.35 or lc[-1] > lo[-1])
            ltf_ok = ltf_steady_climb or ltf_pullback_pin

    # Determine pattern type & score
    score = 0.0
    reasons: list[str] = []
    pattern_type = "TREND_CONTINUATION"

    if coiled_break and (rvol_htf >= 1.5 or ltf_sudden_vol):
        pattern_type = "MA_COIL_LAUNCH"
        score += 32
        reasons.append(f"高週期 SMA30/45/60 糾結起漲（均線帶寬 {ma_spread_pct:.1f}%）")
    elif broke_out and (rvol_htf >= 1.4 or ltf_sudden_vol):
        pattern_type = "BASE_BREAKOUT"
        score += 30
        reasons.append(f"高週期帶量突破近 20 根前高（RVOL {rvol_htf:.2f}x）")
    elif pullback_reclaim or ltf_pullback_pin:
        pattern_type = "PULLBACK_RECLAIM"
        score += 28
        reasons.append(f"回踩 SMA30 附近收穩再轉強（距 SMA30 {dist_sma30_pct:+.1f}%）")
    elif early_improver and (ltf_ok or near_breakout):
        pattern_type = "EARLY_RS_IMPROVER"
        score += 26
        reasons.append(f"早期 RS 動能快速轉強（RS {rs_main:.0f}, 變化 {rs_delta:+.0f}）")
    elif bull_aligned and ltf_steady_climb:
        pattern_type = "TREND_CONTINUATION"
        score += 24
        reasons.append(f"高週期 SMA30/45/60 多頭排列且低週期緩步等距上行")
    else:
        return None

    if bull_aligned:
        score += 18
    if ltf_steady_climb:
        score += 16
        reasons.append("低週期均線等距多頭擴張")
    if ltf_pullback_pin:
        score += 12
        reasons.append("低週期回踩收針轉強")
    if ltf_sudden_vol or rvol_htf >= 2.5:
        score += 14
        reasons.append(f"關鍵結構位置出現突兀量（高週期 {rvol_htf:.1f}x" + (f" / 低週期 {rvol_ltf:.1f}x" if rvol_ltf else "") + "）")
    if early_improver:
        score += 10
    elif rs_main >= 85:
        score += 10
    elif rs_main >= 75:
        score += 6

    if score < 50:
        return None

    return {
        "pattern_type": pattern_type,
        "score": round(score, 1),
        "candidate_reason": "；".join(reasons),
        "rvol_htf": round(rvol_htf, 2),
        "rvol_ltf": rvol_ltf,
        "dist_sma30_pct": round(dist_sma30_pct, 2),
        "ma_spread_pct": round(ma_spread_pct, 2),
        "bars_htf": len(htf_bars),
        "bars_ltf": len(ltf_bars),
    }


def _load_shard_cache(market: str) -> dict[int, dict[str, Any]]:
    cache: dict[int, dict[str, Any]] = {}
    chart_dir = SITE_DATA_DIR / "charts" / market
    if not chart_dir.exists():
        return cache
    for p in sorted(chart_dir.glob("s*.json")):
        stem = p.stem[1:]
        if stem.isdigit():
            try:
                cache[int(stem)] = json.loads(p.read_text(encoding="utf-8"))
            except Exception:
                pass
    return cache


def _check_market_freshness_gate(market: str, data: dict[str, Any], now_dt: datetime) -> dict[str, Any]:
    """Prevent STALE or integrity-failed markets from entering Gemini new candidate screening."""
    m = market.lower()
    reasons: list[str] = []
    lag_hours: float | None = None

    # 1. Check manifest.json status if present
    manifest_path = SITE_DATA_DIR / "manifest.json"
    if manifest_path.exists():
        try:
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            entry = (manifest.get("markets") or {}).get(m) or {}
            if entry.get("freshness_status") == "STALE":
                reasons.append(f"manifest.freshness_status=STALE ({entry.get('stale_reason') or entry.get('api_status') or 'stale'})")
            if entry.get("status") in ("STALE", "FAILED", "FAILED_INTEGRITY_GATE"):
                reasons.append(f"manifest.status={entry.get('status')}")
            if entry.get("integrity_status") in ("FAIL", "STALE"):
                reasons.append(f"manifest.integrity_status={entry.get('integrity_status')}")
            if entry.get("data_lag_hours") is not None:
                lag_hours = float(entry["data_lag_hours"])
        except Exception:
            pass

    # 2. Independent watermark lag check for 24/7 Crypto (>6.0h = STALE even if manifest not updated)
    if m == "crypto":
        as_of = data.get("as_of_4h_utc")
        if as_of:
            try:
                dt = datetime.fromisoformat(str(as_of).replace("Z", "+00:00"))
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                lag_hours = round(max(0.0, (now_dt - dt.astimezone(timezone.utc)).total_seconds() / 3600.0), 2)
                if lag_hours > 6.0:
                    reasons.append(f"crypto_4h_watermark_lag={lag_hours}h (>6.0h)")
            except Exception:
                reasons.append("invalid_crypto_as_of_4h_utc")
        else:
            reasons.append("missing_crypto_as_of_4h_utc")

    # 3. Independent Taiwan dual-board completeness check (prevent partial-board scans)
    if m == "tw":
        stocks = data.get("stocks") or []
        twse_cnt = sum(1 for s in stocks if (s.get("exchange") or "").upper() == "TWSE")
        tpex_cnt = sum(1 for s in stocks if (s.get("exchange") or "").upper() == "TPEX")
        if len(stocks) < 1500 or twse_cnt < 800 or tpex_cnt < 700:
            reasons.append(f"tw_incomplete_universe(total={len(stocks)},twse={twse_cnt},tpex={tpex_cnt})")

    return {
        "allowed": len(reasons) == 0,
        "freshness_status": "STALE" if reasons else "FRESH",
        "data_lag_hours": lag_hours,
        "reasons": reasons,
    }


def scan_market(market: str, max_candidates: int = 25) -> dict[str, Any]:
    """Run Stage A pure-Python prescreen strictly from Market Radar JSONs."""
    market = market.lower()
    now_dt = datetime.now(timezone.utc)
    now_iso = now_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    latest_path = SITE_DATA_DIR / f"latest_{market}.json"
    if not latest_path.exists():
        raise FileNotFoundError(f"Market Radar JSON not found: {latest_path}")

    data = json.loads(latest_path.read_text(encoding="utf-8"))
    stocks = data.get("stocks", [])
    is_crypto = market == "crypto"
    data_as_of = data.get("as_of_4h_utc") if is_crypto else f"{data.get('as_of_date')}T00:00:00Z"
    mkt_code = market.upper()

    gate = _check_market_freshness_gate(market, data, now_dt)
    if not gate["allowed"]:
        run_id = f"{now_dt.strftime('%Y%m%dT%H%M%SZ')}_{market}_gemini"
        envelope = {
            "schema_version": SCHEMA_VERSION,
            "run_id": run_id,
            "market": mkt_code,
            "generated_at_utc": now_iso,
            "watermark_as_of_utc": data_as_of,
            "idempotency_key": f"gemini_scan:{mkt_code}:{data_as_of}",
            "has_new_events": False,
            "skipped_reason": "MARKET_DATA_STALE",
            "freshness_status": "STALE",
            "data_lag_hours": gate["data_lag_hours"],
            "stale_details": gate["reasons"],
            "stats": {
                "universe_total": len(stocks),
                "stage_a_scanned": 0,
                "stage_a_passed": 0,
                "emitted_count": 0,
                "llm_tokens_used": 0,
            },
            "items": [],
        }
        _assert_no_secrets(envelope)
        return envelope

    shards = _load_shard_cache(market)
    tf_pair = ["4H", "30M"] if is_crypto else ["1D", "1H"]
    tf_key = "4H_30M" if is_crypto else "1D_1H"

    scored_items: list[tuple[float, dict[str, Any]]] = []
    scanned_count = 0

    for st in stocks:
        # Liquidity floor (avoid dead illiquid noise while keeping full market visibility)
        if is_crypto:
            if (st.get("quote_vol_24h") or 0) < 5_000_000:
                continue
        else:
            if not st.get("liquid", True):
                continue

        code = st["code"]
        sh = st.get("sh")
        chart_obj = shards.get(sh, {}).get(code) if sh is not None else None
        if not chart_obj:
            continue

        scanned_count += 1
        htf = chart_obj.get("h4" if is_crypto else "d1") or []
        ltf = chart_obj.get("m30" if is_crypto else "h1") or []
        rs_main = float(st.get("rs_4h") if is_crypto else st.get("rs") or 0)
        rs_delta = float(st.get("rs_4h_d6") if is_crypto else st.get("rs_d5") or 0)

        res = _evaluate_dual_tf_structure(htf, ltf, rs_main=rs_main, rs_delta=rs_delta, is_crypto=is_crypto)
        if not res:
            continue

        inst_id = st.get("instrument_id") or st.get("tv_symbol") or code
        exchange = st.get("exchange") or (inst_id.split(":")[0] if ":" in inst_id else ("TWSE" if market == "tw" else "NASDAQ"))
        contract_type = "USDT_PERPETUAL" if is_crypto else "COMMON_STOCK"
        idem_key = f"{inst_id}|{tf_key}|{res['pattern_type']}|{data_as_of}"
        ev_id = _make_event_id(idem_key)

        item = {
            "schema_version": SCHEMA_VERSION,
            "market": mkt_code,
            "instrument_id": inst_id,
            "display_symbol": code,
            "name": st.get("name", code),
            "exchange": exchange,
            "contract_type": contract_type,
            "scan_time": now_iso,
            "data_as_of": data_as_of,
            "source": "gemini_prescreen_v1",
            "event_id": ev_id,
            "idempotency_key": idem_key,
            "prescreen_score": res["score"],
            "candidate_reason": res["candidate_reason"],
            "pattern_type": res["pattern_type"],
            "chart_reference": {
                "timeframes": tf_pair,
                "market_radar_shard": f"charts/{market}/s{sh}.json",
                "rs_scanner_link": f"{RS_SCANNER_BASE}?tab=ai_selection&symbol={inst_id}",
                "tradingview_url": f"https://www.tradingview.com/chart/?symbol={inst_id}",
            },
            "metrics_snapshot": {
                "rs_1d": st.get("rs"),
                "rs_4h": st.get("rs_4h") if is_crypto else None,
                "rs_delta": rs_delta,
                "rvol_htf": res["rvol_htf"],
                "rvol_ltf": res["rvol_ltf"],
                "dist_sma30_pct": res["dist_sma30_pct"],
                "ma_spread_pct": res["ma_spread_pct"],
                "quote_vol_24h": st.get("quote_vol_24h") if is_crypto else st.get("turnover"),
                "oi_chg_24h_pct": st.get("oi_chg_24h_pct") if is_crypto else None,
                "funding_rate_pct": st.get("funding_rate_pct") if is_crypto else None,
            },
            "data_quality": {
                "status": "OK" if res["bars_ltf"] >= 60 else "HTF_ONLY",
                "closed_candles_only": True,
                "bars_htf": res["bars_htf"],
                "bars_ltf": res["bars_ltf"],
            },
            # Strictly PENDING until GPT Sol independently reviews and approves
            "review_status": "PENDING_GPT_REVIEW",
        }
        scored_items.append((res["score"], item))

    scored_items.sort(key=lambda x: (-x[0], -(x[1]["metrics_snapshot"].get("rs_1d") or 0)))
    top_items = [it for _, it in scored_items[:max_candidates]]

    run_id = f"{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}_{market}_gemini"
    envelope = {
        "schema_version": SCHEMA_VERSION,
        "run_id": run_id,
        "market": mkt_code,
        "generated_at_utc": now_iso,
        "watermark_as_of_utc": data_as_of,
        "idempotency_key": f"gemini_scan:{mkt_code}:{data_as_of}",
        "has_new_events": len(top_items) > 0,
        "stats": {
            "universe_total": len(stocks),
            "stage_a_scanned": scanned_count,
            "stage_a_passed": len(scored_items),
            "emitted_count": len(top_items),
            "llm_tokens_used": 0,
        },
        "items": top_items,
    }
    _assert_no_secrets(envelope)
    return envelope


def _gdrive_list(folder_id: str) -> list[dict[str, Any]]:
    out = subprocess.check_output(["gdrive", "--json", "readonly", "ls", folder_id], text=True)
    data = json.loads(out)
    return data if isinstance(data, list) else data.get("files", [])


def _gdrive_upsert_json(folder_id: str, filename: str, payload: dict[str, Any]) -> str:
    _assert_no_secrets(payload)
    files = {f["name"]: f["id"] for f in _gdrive_list(folder_id)}
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / filename
        path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        if filename in files:
            fid = files[filename]
            subprocess.check_call(
                ["gdrive", "mutate", "update", fid, str(path), "--mime-type", "application/json"],
                stdout=subprocess.DEVNULL,
            )
            return fid
        out = subprocess.check_output(
            ["gdrive", "--json", "mutate", "upload", str(path), "--parent", folder_id, "--mime-type", "application/json"],
            text=True,
        )
        obj = json.loads(out)
        return obj.get("id") or obj.get("file", {}).get("id") or ""


def upload_prescreen_to_drive(envelope: dict[str, Any]) -> dict[str, Any]:
    """Atomic Drive publish to 02_Gemini_Scan with watermark dedup & health update."""
    folder_id = HUB_FOLDERS["02_Gemini_Scan"]
    logs_id = HUB_FOLDERS["06_Logs"]
    mkt = envelope["market"]
    watermark = envelope["watermark_as_of_utc"]

    # Read existing latest_manifest.json to enforce watermark idempotency
    files = {f["name"]: f["id"] for f in _gdrive_list(folder_id)}
    manifest: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "stage": "02_Gemini_Scan",
        "updated_at_utc": envelope["generated_at_utc"],
        "markets": {"CRYPTO": None, "TW": None, "US": None},
    }
    if "latest_manifest.json" in files:
        with tempfile.TemporaryDirectory() as tmp:
            mpath = Path(tmp) / "m.json"
            subprocess.check_call(["gdrive", "readonly", "download", files["latest_manifest.json"], "--out", str(mpath)], stdout=subprocess.DEVNULL)
            manifest = json.loads(mpath.read_text(encoding="utf-8"))

    prev_mkt = (manifest.get("markets") or {}).get(mkt) or {}
    if envelope.get("skipped_reason") == "MARKET_DATA_STALE":
        action = "skipped_market_stale"
        uploaded_file = prev_mkt.get("latest_file")
    elif prev_mkt.get("watermark_as_of_utc") == watermark and not envelope["has_new_events"]:
        action = "skipped_no_new_events"
        uploaded_file = prev_mkt.get("latest_file")
    else:
        ts_slug = datetime.now(timezone.utc).strftime("%Y%m%dT%H%MZ")
        uploaded_file = f"gemini_{mkt.lower()}_{ts_slug}.json"
        file_id = _gdrive_upsert_json(folder_id, uploaded_file, envelope)
        manifest["updated_at_utc"] = envelope["generated_at_utc"]
        manifest["latest_file"] = uploaded_file
        manifest["latest_run_id"] = envelope["run_id"]
        manifest["watermark_as_of_utc"] = watermark
        manifest["item_count"] = len(envelope["items"])
        manifest.setdefault("markets", {})[mkt] = {
            "latest_file": uploaded_file,
            "file_id": file_id,
            "run_id": envelope["run_id"],
            "watermark_as_of_utc": watermark,
            "item_count": len(envelope["items"]),
            "updated_at_utc": envelope["generated_at_utc"],
        }
        _gdrive_upsert_json(folder_id, "latest_manifest.json", manifest)
        action = "uploaded_and_manifest_updated"

    # Update 06_Logs/health_latest.json
    log_files = {f["name"]: f["id"] for f in _gdrive_list(logs_id)}
    health: dict[str, Any] = {"schema_version": SCHEMA_VERSION, "stages": {}}
    if "health_latest.json" in log_files:
        with tempfile.TemporaryDirectory() as tmp:
            hpath = Path(tmp) / "h.json"
            subprocess.check_call(["gdrive", "readonly", "download", log_files["health_latest.json"], "--out", str(hpath)], stdout=subprocess.DEVNULL)
            health = json.loads(hpath.read_text(encoding="utf-8"))
    health["updated_at_utc"] = envelope["generated_at_utc"]
    is_stale_skip = envelope.get("skipped_reason") == "MARKET_DATA_STALE"
    health["status"] = "DEGRADED_STALE" if is_stale_skip else "HEALTHY"
    health.setdefault("stages", {})["02_Gemini_Scan"] = {
        "status": "SKIPPED_STALE" if is_stale_skip else "OK",
        "last_sync_utc": envelope["generated_at_utc"],
        "last_market": mkt,
        "watermark_utc": watermark,
        "last_action": action,
        "emitted_candidates": len(envelope["items"]),
    }
    _gdrive_upsert_json(logs_id, "health_latest.json", health)
    return {"action": action, "market": mkt, "file": uploaded_file, "items": len(envelope["items"])}


def main() -> int:
    parser = argparse.ArgumentParser(description="Market Radar V3 Stage A Gemini Quantitative Prescreen")
    parser.add_argument("--market", choices=["crypto", "tw", "us", "all"], default="crypto")
    parser.add_argument("--max-candidates", type=int, default=20)
    parser.add_argument("--out-dir", type=str, default="", help="Optional local directory to write JSON outputs")
    parser.add_argument("--upload-drive", action="store_true", help="Atomically upload to Google Drive 02_Gemini_Scan")
    args = parser.parse_args()

    markets = ["crypto", "tw", "us"] if args.market == "all" else [args.market]
    summary = []
    for m in markets:
        env = scan_market(m, max_candidates=args.max_candidates)
        if args.out_dir:
            out_dir = Path(args.out_dir)
            out_dir.mkdir(parents=True, exist_ok=True)
            out_path = out_dir / f"gemini_{m}_latest.json"
            out_path.write_text(json.dumps(env, ensure_ascii=False, indent=2), encoding="utf-8")
        drive_res = upload_prescreen_to_drive(env) if args.upload_drive else None
        summary.append(
            {
                "market": env["market"],
                "as_of": env["watermark_as_of_utc"],
                "stats": env["stats"],
                "top5": [
                    {
                        "symbol": it["display_symbol"],
                        "pattern": it["pattern_type"],
                        "score": it["prescreen_score"],
                        "rs_1d": it["metrics_snapshot"]["rs_1d"],
                        "rs_4h": it["metrics_snapshot"]["rs_4h"],
                    }
                    for it in env["items"][:5]
                ],
                "drive": drive_res,
            }
        )
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
