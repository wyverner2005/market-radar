/**
 * Market Radar V1.1 — Verbatim RS Scanner V2 K-Line Canvas Engine + Timezone + Aggregation
 * + Improved Rank Migration (Top 5 + Fastest 3 focus), Custom RRG & Breadth SVG Charts.
 *
 * K-line visual palettes, spacing, padding, MA30/45/60 styling, crosshair,
 * watermark, last price dashed line & right price pill are ported directly
 * from RS Scanner V2 (rs_scanner_v2_preview.html).
 */

window.MRCharts = (function () {
  "use strict";

  const PALETTE = [
    "#60A5FA", "#34D399", "#FBBF24", "#F87171", "#2DD4BF",
    "#A78BFA", "#FB923C", "#38BDF8", "#A3E635", "#F472B6",
    "#818CF8", "#94A3B8", "#FACC15", "#4ADE80", "#E879F9",
  ];

  // =========================================================================
  // 1. Timezone & Session Utilities (True IANA TZ — DST-Aware!)
  // =========================================================================
  function resolveTimeZone(tzPref, market) {
    if (tzPref === "Asia/Taipei") return "Asia/Taipei";
    if (tzPref === "America/New_York") return "America/New_York";
    if (tzPref === "UTC") return "UTC";
    if (tzPref === "EXCHANGE") return market === "tw" ? "Asia/Taipei" : market === "crypto" ? "UTC" : "America/New_York";
    try {
      return Intl.DateTimeFormat().resolvedOptions().timeZone || "Asia/Taipei";
    } catch (_) {
      return "Asia/Taipei";
    }
  }

  function tzShortLabel(tzPref, market) {
    const resolved = resolveTimeZone(tzPref, market);
    if (resolved === "Asia/Taipei") return "台北 TST";
    if (resolved === "America/New_York") return "美東 ET";
    if (resolved === "UTC") return "UTC";
    return resolved;
  }

  function formatDateTimeInTZ(input, tzPref, market, includeDate = true) {
    if (!input) return "--";
    const d = input instanceof Date ? input : new Date(input);
    if (Number.isNaN(d.getTime())) return String(input);
    const tz = resolveTimeZone(tzPref, market);
    try {
      const parts = new Intl.DateTimeFormat("en-CA", {
        timeZone: tz,
        year: "numeric",
        month: "2-digit",
        day: "2-digit",
        hour: "2-digit",
        minute: "2-digit",
        hour12: false,
      }).formatToParts(d);
      const m = {};
      parts.forEach((p) => { m[p.type] = p.value; });
      const hh = m.hour === "24" ? "00" : m.hour;
      return includeDate ? `${m.year}-${m.month}-${m.day} ${hh}:${m.minute}` : `${m.month}/${m.day} ${hh}:${m.minute}`;
    } catch (_) {
      return d.toISOString().slice(0, 16).replace("T", " ");
    }
  }

  /**
   * Determine exchange session (盤前 / 盤中 / 盤後) strictly in exchange IANA timezone.
   * Ensures US DST (EDT/EST) and cross-midnight Taiwan viewing are always accurate.
   * Crypto perpetuals trade 24/7 so always return regular session.
   */
  function detectSessionTag(epochSec, market) {
    if (market === "crypto") return "盤中";
    const exTz = market === "tw" ? "Asia/Taipei" : "America/New_York";
    try {
      const parts = new Intl.DateTimeFormat("en-US", {
        timeZone: exTz,
        hour: "2-digit",
        minute: "2-digit",
        hour12: false,
      }).formatToParts(new Date(epochSec * 1000));
      const m = {};
      parts.forEach((p) => { m[p.type] = Number(p.value); });
      const mins = (m.hour === 24 ? 0 : m.hour) * 60 + m.minute;
      if (market === "tw") {
        if (mins < 540) return "盤前";
        if (mins <= 810) return "盤中";
        return "盤後";
      }
      // US NYSE / NASDAQ regular hours: 09:30 (570) - 16:00 (960) America/New_York
      if (mins < 570) return "盤前";
      if (mins < 960) return "盤中";
      return "盤後";
    } catch (_) {
      return "盤中";
    }
  }

  /**
   * Format candle X-axis / crosshair timestamp.
   * Daily (1D) & Weekly (1W) ALWAYS preserve the exchange trade date string (YYYY-MM-DD).
   * Intraday (1H / 4H) converts epoch seconds cleanly into the user's selected IANA timezone.
   */
  function formatCandleTime(candle, tf, tzPref, market, full = false) {
    if (tf === "1d" || tf === "1w") {
      const ds = String(candle.dateStr || "");
      return full ? ds : ds.slice(5).replace("-", "/");
    }
    const tz = resolveTimeZone(tzPref, market);
    const d = new Date(candle.time);
    try {
      const parts = new Intl.DateTimeFormat("en-US", {
        timeZone: tz,
        month: "2-digit",
        day: "2-digit",
        hour: "2-digit",
        minute: "2-digit",
        hour12: false,
      }).formatToParts(d);
      const m = {};
      parts.forEach((p) => { m[p.type] = p.value; });
      const hh = m.hour === "24" ? "00" : m.hour;
      const base = `${m.month}/${m.day} ${hh}:${m.minute}`;
      if (!full) return base;
      const sess = detectSessionTag(Math.floor(candle.time / 1000), market);
      return sess !== "盤中" ? `${base} (${sess})` : base;
    } catch (_) {
      return d.toISOString().slice(5, 16).replace("T", " ");
    }
  }

  // =========================================================================
  // 2. Candle Normalization & Exchange-Aligned Aggregation (1D -> 1W, 1H -> 4H)
  // =========================================================================
  function normalizeDaily(rawD1) {
    if (!rawD1 || !rawD1.length) return [];
    return rawD1.map((b) => ({
      dateStr: String(b[0]),
      time: Date.parse(b[0] + "T00:00:00Z"),
      open: Number(b[1]),
      high: Number(b[2]),
      low: Number(b[3]),
      close: Number(b[4]),
      volume: Number(b[5] || 0),
      quoteVolume: b.length>6 && Number.isFinite(Number(b[6])) ? Number(b[6]) : Number(b[4]) * Number(b[5] || 0),
    }));
  }

  function normalizeHourly(rawH1) {
    if (!rawH1 || !rawH1.length) return [];
    return rawH1.map((b) => ({
      time: Number(b[0]) * 1000,
      open: Number(b[1]),
      high: Number(b[2]),
      low: Number(b[3]),
      close: Number(b[4]),
      volume: Number(b[5] || 0),
      quoteVolume: b.length>6 && Number.isFinite(Number(b[6])) ? Number(b[6]) : Number(b[4]) * Number(b[5] || 0),
    }));
  }

  function aggregateWeekly(d1Candles) {
    if (!d1Candles.length) return [];
    const buckets = [];
    let curKey = null;
    let cur = null;
    for (const c of d1Candles) {
      const dt = new Date(c.dateStr + "T00:00:00Z");
      const day = dt.getUTCDay(); // 0=Sun..6=Sat
      const diffToMon = (day + 6) % 7;
      const mon = new Date(dt.getTime() - diffToMon * 86400000);
      const key = mon.toISOString().slice(0, 10);
      if (key !== curKey) {
        if (cur) buckets.push(cur);
        curKey = key;
        cur = {
          dateStr: c.dateStr,
          time: c.time,
          open: c.open,
          high: c.high,
          low: c.low,
          close: c.close,
          volume: c.volume,
          quoteVolume: c.quoteVolume,
        };
      } else {
        cur.dateStr = c.dateStr;
        cur.high = Math.max(cur.high, c.high);
        cur.low = Math.min(cur.low, c.low);
        cur.close = c.close;
        cur.volume += c.volume;
        cur.quoteVolume += c.quoteVolume;
      }
    }
    if (cur) buckets.push(cur);
    return buckets;
  }

  /**
   * Exchange-session aligned 4H aggregation:
   * - Taiwan (Asia/Taipei, open 09:00): [09:00..12:59] bucket 0, [13:00..13:30] bucket 1
   * - US (America/New_York, open 09:30): [09:30..13:29] bucket 0, [13:30..16:00] bucket 1
   * Extended hours (pre/post) are placed in their own session bucket so regular candles are never distorted.
   */
  function aggregate4H(h1Candles, market) {
    if (!h1Candles.length) return [];
    const exTz = market === "tw" ? "Asia/Taipei" : "America/New_York";
    const fmt = new Intl.DateTimeFormat("en-CA", {
      timeZone: exTz,
      year: "numeric",
      month: "2-digit",
      day: "2-digit",
      hour: "2-digit",
      minute: "2-digit",
      hour12: false,
    });
    const buckets = [];
    let curKey = null;
    let cur = null;

    for (const c of h1Candles) {
      const parts = {};
      fmt.formatToParts(new Date(c.time)).forEach((p) => { parts[p.type] = p.value; });
      const hh = parts.hour === "24" ? 0 : Number(parts.hour);
      const mm = Number(parts.minute);
      const mins = hh * 60 + mm;
      let slot = 0;
      if (market === "tw") {
        slot = mins < 540 ? -1 : mins < 780 ? 0 : mins <= 820 ? 1 : 2;
      } else {
        slot = mins < 570 ? -1 : mins < 810 ? 0 : mins <= 965 ? 1 : 2;
      }
      const key = `${parts.year}-${parts.month}-${parts.day}_s${slot}`;
      if (key !== curKey) {
        if (cur) buckets.push(cur);
        curKey = key;
        cur = { ...c };
      } else {
        cur.high = Math.max(cur.high, c.high);
        cur.low = Math.min(cur.low, c.low);
        cur.close = c.close;
        cur.volume += c.volume;
        cur.quoteVolume += c.quoteVolume;
      }
    }
    if (cur) buckets.push(cur);
    return buckets;
  }

  function aggregate1HFrom30M(m30Candles) {
    if (!m30Candles.length) return [];
    const buckets = [];
    let curKey = null;
    let cur = null;
    for (const c of m30Candles) {
      const key = Math.floor(c.time / 3600000);
      if (key !== curKey) {
        if (cur) buckets.push(cur);
        curKey = key;
        cur = { ...c };
      } else {
        cur.high = Math.max(cur.high, c.high);
        cur.low = Math.min(cur.low, c.low);
        cur.close = c.close;
        cur.volume += c.volume;
        cur.quoteVolume += c.quoteVolume;
      }
    }
    if (cur) buckets.push(cur);
    return buckets;
  }

  function getCandlesForTF(rawChartObj, tf, market) {
    if (!rawChartObj) return { candles: [], supported: true };
    if (tf === "15m") {
      return { candles: [], supported: false, reason: "15M 資料未收錄於快照" };
    }
    if (tf === "30m" && !rawChartObj.m30) {
      return { candles: [], supported: false, reason: "30M 資料僅收錄於加密永續合約市場" };
    }
    if (!rawChartObj._cache) rawChartObj._cache = {};
    if (rawChartObj._cache[tf]) return { candles: rawChartObj._cache[tf], supported: true };

    let res = [];
    if (tf === "1d") {
      res = normalizeDaily(rawChartObj.d1);
    } else if (tf === "1w") {
      const d1 = rawChartObj._cache["1d"] || (rawChartObj._cache["1d"] = normalizeDaily(rawChartObj.d1));
      res = aggregateWeekly(d1);
    } else if (tf === "30m") {
      res = normalizeHourly(rawChartObj.m30);
    } else if (tf === "1h") {
      if (rawChartObj.h1) {
        res = normalizeHourly(rawChartObj.h1);
      } else if (rawChartObj.m30) {
        const m30 = rawChartObj._cache["30m"] || (rawChartObj._cache["30m"] = normalizeHourly(rawChartObj.m30));
        res = aggregate1HFrom30M(m30);
      }
    } else if (tf === "4h") {
      if (rawChartObj.h4) {
        res = normalizeHourly(rawChartObj.h4);
      } else {
        const h1 = rawChartObj._cache["1h"] || (rawChartObj._cache["1h"] = normalizeHourly(rawChartObj.h1));
        res = aggregate4H(h1, market);
      }
    }
    rawChartObj._cache[tf] = res;
    return { candles: res, supported: true };
  }

  // =========================================================================
  // 3. Technical Moving Averages (SMA / EMA — Verbatim RS Scanner V2)
  // =========================================================================
  function computeMA(values, period, type = "SMA") {
    const out = new Array(values.length).fill(null);
    if (!period || period <= 0 || values.length < period) return out;
    if (type === "EMA") {
      const k = 2 / (period + 1);
      let sum = 0;
      for (let i = 0; i < period; i++) sum += values[i];
      let ema = sum / period;
      out[period - 1] = ema;
      for (let i = period; i < values.length; i++) {
        ema = values[i] * k + ema * (1 - k);
        out[i] = ema;
      }
    } else {
      let sum = 0;
      for (let i = 0; i < values.length; i++) {
        sum += values[i];
        if (i >= period) sum -= values[i - period];
        if (i >= period - 1) out[i] = sum / period;
      }
    }
    return out;
  }

  function getVolMAPeriod(tf, market) {
    if (market === "crypto") return 20;
    if (market === "tw") return tf === "1h" ? 5 : tf === "4h" ? 10 : 20;
    return tf === "1h" ? 7 : tf === "4h" ? 10 : 20;
  }

  function formatPrice(p) {
    if (!Number.isFinite(p)) return "--";
    const abs = Math.abs(p);
    if (abs >= 1000) return p.toFixed(1);
    if (abs >= 10) return p.toFixed(2);
    if (abs >= 1) return p.toFixed(3);
    if (abs >= 0.01) return p.toFixed(4);
    if (abs >= 0.0001) return p.toFixed(6);
    return p.toFixed(8);
  }

  function formatVolume(v, market) {
    if (!Number.isFinite(v) || v <= 0) return "--";
    if (market === "tw") {
      if (v >= 1e8) return `${(v / 1e8).toFixed(2)}億`;
      if (v >= 1e4) return `${(v / 1e4).toFixed(0)}萬`;
      return `${Math.round(v)}`;
    }
    if (v >= 1e9) return `$${(v / 1e9).toFixed(2)}B`;
    if (v >= 1e6) return `$${(v / 1e6).toFixed(1)}M`;
    if (v >= 1e3) return `$${(v / 1e3).toFixed(0)}K`;
    return `$${Math.round(v)}`;
  }

  function resolveMALines(prefs, tf) {
    const preset = prefs.maPreset || "system";
    const type = prefs.maType || "SMA";
    let periods;
    let enabled;
    if (preset === "mr_classic") {
      if (tf === "1h" || tf === "4h") {
        periods = [20, 60, null];
        enabled = [true, true, false];
      } else {
        periods = [20, 50, 200];
        enabled = [true, true, true];
      }
    } else if (preset === "custom") {
      periods = prefs.maPeriods || [30, 45, 60];
      enabled = prefs.maVisible || [true, true, true];
    } else {
      // Default: RS Scanner V2 trading system MA30 / MA45 / MA60
      periods = [30, 45, 60];
      enabled = prefs.maVisible || [true, true, true];
    }
    return { type, periods, enabled };
  }

  // Match RS Scanner: current raw volume divided by the immediately preceding candle.
  function computeSuddenVolumeFlags(candles, mult1 = 2.5, mult2 = 5.0) {
    return candles.map((c, i) => {
      if (i === 0 || !(candles[i - 1].volume > 0)) return { level: 0, ratio: 0 };
      const ratio = c.volume / candles[i - 1].volume;
      if (ratio >= mult2) return { level: 2, ratio };
      if (ratio >= mult1) return { level: 1, ratio };
      return { level: 0, ratio };
    });
  }

  // =========================================================================
  // 4. High-DPI RS Scanner V2 K-Line Canvas Renderer (with Zoom, Pan & Crosshair)
  // =========================================================================
  const activeCanvases = new Set();

  function drawKlineChart(canvas, rawChartObj, stock, tf, market, prefs, hoverIdx = -1) {
    if (!canvas) return;
    const viewState = canvas._viewState || { visibleBars: prefs.visibleBars || 96, panOffset: 0 };
    canvas._viewState = viewState;
    canvas._chartCtx = { rawChartObj, stock, tf, market, prefs };
    activeCanvases.add(canvas);

    const isCream = prefs.chartTheme === "cream";
    const parentBox = canvas.parentElement;
    if (parentBox) {
      parentBox.classList.toggle("cream-chart", isCream);
      const skel = parentBox.querySelector(".chart-skeleton");
      if (skel) skel.remove();
    }

    const rect = canvas.getBoundingClientRect();
    const width = Math.max(140, Math.floor(rect.width));
    const height = Math.max(140, Math.floor(rect.height));
    const dpr = Math.min(window.devicePixelRatio || 1, 2);

    if (canvas.width !== Math.floor(width * dpr) || canvas.height !== Math.floor(height * dpr)) {
      canvas.width = Math.floor(width * dpr);
      canvas.height = Math.floor(height * dpr);
    }

    const ctx = canvas.getContext("2d");
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);

    // Exact RS Scanner V2 Dark (#292c35) & Cream (#FAF0E1) palettes
    const palette = isCream
      ? {
          bg: "#FAF0E1",
          grid: "rgba(0, 0, 0, 0.06)",
          text: "#4a453e",
          watermark: "rgba(0, 0, 0, 0.06)",
          upFill: "#FAF0E1",
          upStroke: "#1a1a1a",
          downFill: "#1a1a1a",
          downStroke: "#1a1a1a",
          spike1: "#ff9800",
          spike2: "#c62828",
          volUp: "rgba(38, 166, 154, 0.55)",
          volDown: "rgba(239, 83, 80, 0.55)",
          volMA: "rgba(74, 69, 62, 0.75)",
          maColors: ["#5E1D8E", "#4A90E2", "#43A047"],
          crosshair: "rgba(0, 0, 0, 0.35)",
          priceTagBg: "#222222",
          priceTagText: "#ffffff",
          lastDash: "rgba(185, 28, 28, 0.5)",
          legendText: "#1f2937",
        }
      : {
          bg: "#292c35",
          grid: "rgba(255, 255, 255, 0.05)",
          text: "#9aa3b2",
          watermark: "rgba(255, 255, 255, 0.055)",
          upFill: "#5d6d9e",
          upStroke: "#5d6d9e",
          downFill: "#beb287",
          downStroke: "#beb287",
          spike1: "#4ade80",
          spike2: "#dda0dd",
          volUp: "rgba(93, 109, 158, 0.55)",
          volDown: "rgba(190, 178, 135, 0.55)",
          volMA: "rgba(215, 222, 232, 0.65)",
          maColors: ["#aeb7c4", "#8b95a5", "#6e788a"],
          crosshair: "rgba(255, 255, 255, 0.32)",
          priceTagBg: "#3c4352",
          priceTagText: "#e6edf3",
          lastDash: "rgba(147, 197, 253, 0.45)",
          legendText: "#e6edf3",
        };

    ctx.fillStyle = palette.bg;
    ctx.fillRect(0, 0, width, height);

    const { candles: allCandles, supported, reason } = getCandlesForTF(rawChartObj, tf, market);
    if (!supported) {
      ctx.fillStyle = palette.text;
      ctx.font = '600 13px "Noto Sans TC", Inter, sans-serif';
      ctx.textAlign = "center";
      ctx.fillText(reason || "此週期未提供資料", width / 2, height / 2);
      return;
    }
    if (!allCandles || allCandles.length < 2) {
      ctx.fillStyle = palette.text;
      ctx.font = '600 13px "Noto Sans TC", Inter, sans-serif';
      ctx.textAlign = "center";
      if (tf === "1h" || tf === "4h") {
        ctx.fillText(`1H / 4H 僅預先收錄前 220 強領袖股`, width / 2, height / 2 - 10);
        ctx.font = '12px "Noto Sans TC", Inter, sans-serif';
        ctx.fillText(`可檢視 1D / 1W 或點擊右上方 TradingView`, width / 2, height / 2 + 12);
      } else {
        ctx.fillText(`無 ${tf.toUpperCase()} K 線資料`, width / 2, height / 2);
      }
      return;
    }

    const closes = allCandles.map((c) => c.close);
    const qVols = allCandles.map((c) => c.quoteVolume || 0);
    const maCfg = resolveMALines(prefs, tf);
    const maAll = maCfg.periods.map((p, i) => (p && maCfg.enabled[i] ? computeMA(closes, p, maCfg.type) : null));
    const volMAPeriod = getVolMAPeriod(tf, market);
    const volMAAll = computeMA(qVols, volMAPeriod, "SMA");
    const spikeFlagsAll = computeSuddenVolumeFlags(allCandles, prefs.mult1 ?? 2.5, prefs.mult2 ?? 5.0);

    // Pan & Zoom window
    const visCount = Math.max(24, Math.min(allCandles.length, viewState.visibleBars || prefs.visibleBars || 96));
    const maxPan = Math.max(0, allCandles.length - visCount);
    const pan = Math.max(0, Math.min(maxPan, Math.round(viewState.panOffset || 0)));
    viewState.panOffset = pan;
    const endIdx = allCandles.length - pan;
    const startIdx = Math.max(0, endIdx - visCount);

    const candles = allCandles.slice(startIdx, endIdx);
    const maVis = maAll.map((arr) => (arr ? arr.slice(startIdx, endIdx) : null));
    const volMA = volMAAll.slice(startIdx, endIdx);
    const spikeFlags = spikeFlagsAll.slice(startIdx, endIdx);

    const padTop = width < 760 ? 46 : 26;
    const padBottom = 22;
    const padLeft = 8;
    const padRight = 62;
    const rightSpaceBars = 2.5; // Right breathing room matching TradingView / RS Scanner
    const plotW = Math.max(40, width - padLeft - padRight);
    const plotH = Math.max(50, height - padTop - padBottom);
    const volH = prefs.showVolume !== false ? Math.floor(plotH * 0.22) : 0;
    const priceH = plotH - volH;

    // Price range (including visible MAs + 8% vertical padding)
    let minP = Infinity;
    let maxP = -Infinity;
    for (let i = 0; i < candles.length; i++) {
      if (candles[i].low < minP) minP = candles[i].low;
      if (candles[i].high > maxP) maxP = candles[i].high;
      for (let m = 0; m < maVis.length; m++) {
        const v = maVis[m] ? maVis[m][i] : null;
        if (v != null) {
          if (v < minP) minP = v;
          if (v > maxP) maxP = v;
        }
      }
    }
    if (!Number.isFinite(minP) || !Number.isFinite(maxP) || minP === maxP) {
      minP = (candles[0]?.close || 1) * 0.99;
      maxP = (candles[0]?.close || 1) * 1.01;
    }
    const pPad = (maxP - minP) * 0.08;
    minP -= pPad;
    maxP += pPad;

    const yOfPrice = (p) => padTop + ((maxP - p) / (maxP - minP)) * priceH;
    const stepX = plotW / Math.max(candles.length + rightSpaceBars, 1);
    const xOfIdx = (i) => padLeft + (i + 0.5) * stepX;

    canvas._chartGeo = { padLeft, padRight, padTop, padBottom, plotW, plotH, stepX, count: candles.length, maxPan };

    // Watermark (RS Scanner V2 centered watermark)
    ctx.save();
    ctx.fillStyle = palette.watermark;
    ctx.font = `700 ${Math.min(34, Math.max(16, Math.floor(width / 12)))}px Inter, sans-serif`;
    ctx.textAlign = "center";
    ctx.textBaseline = "middle";
    ctx.fillText(`${stock.code}, ${tf.toUpperCase()}`, padLeft + plotW / 2, padTop + priceH / 2);
    ctx.restore();

    // Horizontal Grid & Right Price Axis
    const gridLines = 4;
    ctx.font = '10.5px "JetBrains Mono", monospace';
    ctx.textAlign = "left";
    ctx.textBaseline = "middle";
    for (let g = 0; g <= gridLines; g++) {
      const y = padTop + (priceH * g) / gridLines;
      const val = maxP - ((maxP - minP) * g) / gridLines;
      ctx.strokeStyle = palette.grid;
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(padLeft, y);
      ctx.lineTo(width - padRight, y);
      ctx.stroke();

      ctx.fillStyle = palette.text;
      ctx.fillText(formatPrice(val), width - padRight + 5, y);
    }

    // Volume Bars & Vol MA
    if (prefs.showVolume !== false && volH > 8) {
      let maxQVol = 0;
      for (let i = 0; i < candles.length; i++) {
        if (candles[i].quoteVolume > maxQVol) maxQVol = candles[i].quoteVolume;
        if (prefs.showVolMA !== false && volMA[i] != null && volMA[i] > maxQVol) maxQVol = volMA[i];
      }
      maxQVol = maxQVol || 1;
      const volBaseY = padTop + plotH;
      const barW = Math.max(1.2, Math.min(8, stepX * 0.68));
      for (let i = 0; i < candles.length; i++) {
        const c = candles[i];
        const x = xOfIdx(i);
        const h = (c.quoteVolume / maxQVol) * (volH - 4);
        ctx.fillStyle = c.close >= c.open ? palette.volUp : palette.volDown;
        ctx.fillRect(x - barW / 2, volBaseY - h, barW, h);
      }
      if (prefs.showVolMA !== false) {
        ctx.strokeStyle = palette.volMA;
        ctx.lineWidth = 1.1;
        ctx.beginPath();
        let started = false;
        for (let i = 0; i < candles.length; i++) {
          if (volMA[i] == null) continue;
          const x = xOfIdx(i);
          const y = volBaseY - (volMA[i] / maxQVol) * (volH - 4);
          if (!started) { ctx.moveTo(x, y); started = true; } else ctx.lineTo(x, y);
        }
        ctx.stroke();
      }
    }

    // Candlesticks (Exact RS Scanner V2 geometry & hollow cream up candles)
    const candleW = Math.max(1.5, Math.min(9, stepX * 0.68));
    for (let i = 0; i < candles.length; i++) {
      const c = candles[i];
      const x = xOfIdx(i);
      const yO = yOfPrice(c.open);
      const yC = yOfPrice(c.close);
      const yH = yOfPrice(c.high);
      const yL = yOfPrice(c.low);
      const isUp = c.close >= c.open;
      const spike = prefs.showSuddenVol !== false ? spikeFlags[i].level : 0;
      const spikeColor = spike === 2 ? palette.spike2 : spike === 1 ? palette.spike1 : null;
      const strokeCol = spikeColor || (isUp ? palette.upStroke : palette.downStroke);
      const fillCol = spikeColor ? (isCream && isUp ? palette.bg : spikeColor) : (isUp ? palette.upFill : palette.downFill);

      ctx.strokeStyle = strokeCol;
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(x, yH);
      ctx.lineTo(x, yL);
      ctx.stroke();

      const top = Math.min(yO, yC);
      const bodyH = Math.max(1.1, Math.abs(yC - yO));
      ctx.fillStyle = fillCol;
      ctx.fillRect(x - candleW / 2, top, candleW, bodyH);
      if (isCream && isUp) {
        ctx.strokeStyle = strokeCol;
        ctx.lineWidth = 1;
        ctx.strokeRect(x - candleW / 2, top, candleW, bodyH);
      }
    }

    // Moving Averages (lineWidth 1.25 — verbatim RS Scanner V2)
    maVis.forEach((arr, mIdx) => {
      if (!arr) return;
      ctx.strokeStyle = palette.maColors[mIdx % palette.maColors.length];
      ctx.lineWidth = 1.25;
      ctx.beginPath();
      let started = false;
      for (let i = 0; i < arr.length; i++) {
        if (arr[i] == null) continue;
        const x = xOfIdx(i);
        const y = yOfPrice(arr[i]);
        if (!started) { ctx.moveTo(x, y); started = true; } else ctx.lineTo(x, y);
      }
      ctx.stroke();
    });

    // Last Price Dashed Line & Right Price Pill
    const lastC = candles[candles.length - 1];
    const yLast = yOfPrice(lastC.close);
    ctx.save();
    ctx.setLineDash([2, 2]);
    ctx.strokeStyle = palette.lastDash;
    ctx.beginPath();
    ctx.moveTo(padLeft, yLast);
    ctx.lineTo(width - padRight, yLast);
    ctx.stroke();
    ctx.restore();

    ctx.fillStyle = palette.priceTagBg;
    ctx.fillRect(width - padRight + 1, yLast - 9, padRight - 2, 18);
    ctx.fillStyle = palette.priceTagText;
    ctx.font = '600 10.5px "JetBrains Mono", monospace';
    ctx.textAlign = "left";
    ctx.textBaseline = "middle";
    ctx.fillText(formatPrice(lastC.close), width - padRight + 5, yLast);

    // X-Axis Time Labels (Timezone-aware, pixel-width adaptive so labels never touch)
    ctx.fillStyle = palette.text;
    ctx.font = '10px "JetBrains Mono", monospace';
    ctx.textAlign = "center";
    ctx.textBaseline = "top";
    const minTickPx = (tf === "1d" || tf === "1w") ? 72 : 108;
    const maxTicks = Math.max(2, Math.min(5, Math.floor(plotW / minTickPx)));
    const labelStep = Math.max(1, Math.floor(candles.length / maxTicks));
    for (let i = Math.floor(labelStep * 0.75); i < candles.length - 3; i += labelStep) {
      ctx.fillText(formatCandleTime(candles[i], tf, prefs.timezone, market, false), xOfIdx(i), height - padBottom + 5);
    }

    // Crosshair on Hover
    const activeIdx = hoverIdx >= 0 && hoverIdx < candles.length ? hoverIdx : candles.length - 1;
    if (hoverIdx >= 0 && hoverIdx < candles.length) {
      const hx = xOfIdx(hoverIdx);
      const hy = yOfPrice(candles[hoverIdx].close);
      ctx.save();
      ctx.setLineDash([3, 3]);
      ctx.strokeStyle = palette.crosshair;
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(hx, padTop);
      ctx.lineTo(hx, padTop + plotH);
      ctx.moveTo(padLeft, hy);
      ctx.lineTo(width - padRight, hy);
      ctx.stroke();
      ctx.restore();

      // Time pill on X-axis under crosshair
      const tLbl = formatCandleTime(candles[hoverIdx], tf, prefs.timezone, market, false);
      const tw = ctx.measureText(tLbl).width + 10;
      const tx = Math.max(padLeft, Math.min(width - padRight - tw, hx - tw / 2));
      ctx.fillStyle = palette.priceTagBg;
      ctx.fillRect(tx, height - padBottom + 2, tw, 17);
      ctx.fillStyle = palette.priceTagText;
      ctx.textAlign = "center";
      ctx.textBaseline = "top";
      ctx.fillText(tLbl, tx + tw / 2, height - padBottom + 5);
    }

    // Top-left Live OHLCV + MA + Timezone Legend
    const ac = candles[activeIdx];
    ctx.save();
    ctx.beginPath();
    ctx.rect(padLeft, 0, plotW, padTop);
    ctx.clip();
    ctx.font = '600 11px "JetBrains Mono", monospace';
    ctx.textAlign = "left";
    ctx.textBaseline = "middle";
    ctx.fillStyle = palette.legendText;
    const timeStr = formatCandleTime(ac, tf, prefs.timezone, market, true);
    const maSummary = maCfg.periods
      .map((p, i) => (p && maVis[i] && maVis[i][activeIdx] != null ? `${maCfg.type}${p}:${formatPrice(maVis[i][activeIdx])}` : ""))
      .filter(Boolean)
      .join(" ");
    // Match RS Scanner's gold turnover capsule; leave a separate row on narrow charts.
    const activeSpike = spikeFlags[activeIdx];
    const isSpike = prefs.showSuddenVol !== false && activeSpike.level > 0;
    const volText = `額 ${formatVolume(ac.quoteVolume, market)}`;
    const volMaVal = volMA[activeIdx];
    const volMaText = prefs.showVolMA !== false && volMaVal != null
      ? ` MA${volMAPeriod}:${formatVolume(volMaVal, market)}` : "";
    const spikeText = isSpike ? ` ⚡${activeSpike.ratio.toFixed(1)}x` : "";
    const prefix = `${tf.toUpperCase()} ${timeStr}  O:${formatPrice(ac.open)} H:${formatPrice(ac.high)} L:${formatPrice(ac.low)} C:${formatPrice(ac.close)}  ${maSummary}`;
    const twoRows = padTop > 26;
    const prefixW = ctx.measureText(prefix).width;
    ctx.font = '700 11px "JetBrains Mono", monospace';
    let volLabel = volText + volMaText + spikeText;
    if (ctx.measureText(volLabel).width + 10 > plotW) volLabel = volText + spikeText;
    const volW = Math.min(plotW, ctx.measureText(volLabel).width + 10);
    const volX = twoRows ? padLeft + 2 : Math.max(padLeft, Math.min(padLeft + 2 + prefixW + 4, width - padRight - volW - 2));
    const volY = twoRows ? 25 : 4;
    ctx.save();
    ctx.beginPath();
    ctx.rect(padLeft, 0, twoRows ? plotW : Math.max(0, volX - padLeft - 3), 24);
    ctx.clip();
    ctx.font = '600 11px "JetBrains Mono", monospace';
    ctx.fillStyle = palette.legendText;
    ctx.fillText(prefix, padLeft + 2, 13);
    ctx.restore();
    ctx.font = '700 11px "JetBrains Mono", monospace';
    ctx.fillStyle = isCream ? 'rgba(217, 173, 88, 0.32)' : 'rgba(217, 173, 88, 0.24)';
    ctx.strokeStyle = isCream ? '#b45309' : '#D9AD58';
    ctx.lineWidth = 1;
    ctx.beginPath();
    if (ctx.roundRect) ctx.roundRect(volX, volY, volW, 18, 4);
    else ctx.rect(volX, volY, volW, 18);
    ctx.fill(); ctx.stroke();
    ctx.fillStyle = isSpike ? (isCream ? '#b91c1c' : '#fca5a5') : (isCream ? '#7c2d12' : '#fde68a');
    ctx.fillText(volLabel, volX + 5, volY + 9);
    ctx.restore();
  }

  function bindCanvasInteractions(canvas) {
    if (!canvas || canvas.dataset.interBound === "1") return;
    canvas.dataset.interBound = "1";
    let dragging = false;
    let dragStartX = 0;
    let dragStartPan = 0;

    canvas.addEventListener("mousemove", (e) => {
      const st = canvas._chartCtx;
      const geo = canvas._chartGeo;
      if (!st || !geo) return;
      const rect = canvas.getBoundingClientRect();
      const x = e.clientX - rect.left;
      if (dragging) {
        const dxBars = Math.round((x - dragStartX) / Math.max(2, geo.stepX));
        canvas._viewState.panOffset = Math.max(0, Math.min(geo.maxPan, dragStartPan + dxBars));
        drawKlineChart(canvas, st.rawChartObj, st.stock, st.tf, st.market, st.prefs, -1);
        return;
      }
      const idx = Math.floor((x - geo.padLeft) / geo.stepX);
      if (idx >= 0 && idx < geo.count) {
        drawKlineChart(canvas, st.rawChartObj, st.stock, st.tf, st.market, st.prefs, idx);
      }
    });

    canvas.addEventListener("mousedown", (e) => {
      if (e.button !== 0 || !canvas._viewState) return;
      dragging = true;
      dragStartX = e.clientX - canvas.getBoundingClientRect().left;
      dragStartPan = canvas._viewState.panOffset || 0;
      canvas.style.cursor = "grabbing";
    });

    const endDrag = () => {
      if (!dragging) return;
      dragging = false;
      canvas.style.cursor = "crosshair";
    };
    window.addEventListener("mouseup", endDrag);

    canvas.addEventListener("mouseleave", () => {
      endDrag();
      const st = canvas._chartCtx;
      if (!st) return;
      drawKlineChart(canvas, st.rawChartObj, st.stock, st.tf, st.market, st.prefs, -1);
    });

    // Mouse wheel zoom (adjusts visible bar count smoothly, Shift or Ctrl optional; only captures when hovered inside lightbox or Ctrl+wheel on wall so page scrolling stays natural!)
    canvas.addEventListener(
      "wheel",
      (e) => {
        const inLightbox = !!canvas.closest(".lightbox-chart-box");
        if (!inLightbox && !e.ctrlKey && !e.metaKey) return;
        e.preventDefault();
        const st = canvas._chartCtx;
        if (!st || !canvas._viewState) return;
        const delta = e.deltaY > 0 ? 12 : -12;
        canvas._viewState.visibleBars = Math.max(28, Math.min(200, (canvas._viewState.visibleBars || 96) + delta));
        drawKlineChart(canvas, st.rawChartObj, st.stock, st.tf, st.market, st.prefs, -1);
      },
      { passive: false }
    );

    // Touch tap/scrub crosshair on mobile
    canvas.addEventListener("touchmove", (e) => {
      const st = canvas._chartCtx;
      const geo = canvas._chartGeo;
      if (!st || !geo || !e.touches.length) return;
      const rect = canvas.getBoundingClientRect();
      const x = e.touches[0].clientX - rect.left;
      const idx = Math.floor((x - geo.padLeft) / geo.stepX);
      if (idx >= 0 && idx < geo.count) {
        drawKlineChart(canvas, st.rawChartObj, st.stock, st.tf, st.market, st.prefs, idx);
      }
    }, { passive: true });
  }

  function cleanupDetachedCanvases() {
    activeCanvases.forEach((c) => {
      if (!document.body.contains(c)) activeCanvases.delete(c);
    });
  }

  function redrawAllCanvases(newPrefs) {
    cleanupDetachedCanvases();
    const list = [...activeCanvases];
    let idx = 0;
    function step() {
      const end = Math.min(list.length, idx + 4);
      for (; idx < end; idx++) {
        const c = list[idx];
        if (!document.body.contains(c)) continue;
        const st = c._chartCtx;
        if (st) {
          if (newPrefs) {
            st.prefs = newPrefs;
            if (c._viewState) c._viewState.visibleBars = newPrefs.visibleBars || 96;
          }
          drawKlineChart(c, st.rawChartObj, st.stock, st.tf, st.market, st.prefs, -1);
        }
      }
      if (idx < list.length) requestAnimationFrame(step);
    }
    requestAnimationFrame(step);
  }

  // =========================================================================
  // 5. Sector Rank Migration SVG (Top 5 + Fastest 3 Highlighted, Others Faded,
  //    Non-Overlapping End Labels, Hover & Click-Lock Support)
  // =========================================================================
  function renderRankMigrationSVG(container, matrix, opts = {}) {
    const dates = matrix.dates || [];
    const days = opts.days || 20;
    const sliceStart = Math.max(0, dates.length - days);
    const subDates = dates.slice(sliceStart);
    const allSectors = matrix.sectors || [];
    const activeSet = opts.selectedSectors || new Set();
    const hoverSec = opts.hoverSector || null;
    const nSec = Math.max(1, allSectors.length);

    const w = Math.max(680, container.clientWidth || 960);
    const h = Math.max(340, Math.min(520, nSec * 15 + 40));
    const padL = 42;
    const padR = 166;
    const padT = 18;
    const padB = 28;
    const plotW = w - padL - padR;
    const plotH = h - padT - padB;

    const xFor = (i) => padL + (subDates.length <= 1 ? 0 : (i / (subDates.length - 1)) * plotW);
    const yFor = (rank) => padT + ((rank - 1) / Math.max(1, nSec - 1)) * plotH;

    let svg = `<svg viewBox="0 0 ${w} ${h}" width="100%" height="${h}" style="display:block;overflow:visible">`;

    // Rank gridlines
    const rStep = nSec > 20 ? 5 : nSec > 12 ? 2 : 1;
    for (let r = 1; r <= nSec; r++) {
      if (r !== 1 && r !== nSec && r % rStep !== 0) continue;
      const y = yFor(r);
      svg += `<line x1="${padL}" y1="${y}" x2="${padL + plotW}" y2="${y}" stroke="var(--chart-grid)" stroke-width="1"/>`;
      svg += `<text x="${padL - 8}" y="${y + 4}" text-anchor="end" fill="var(--chart-axis)" font-size="11.5" font-family="var(--font-mono)">#${r}</text>`;
    }

    // X-axis date ticks
    const tickCount = Math.min(8, subDates.length);
    for (let t = 0; t < tickCount; t++) {
      const idx = Math.round((t / Math.max(1, tickCount - 1)) * (subDates.length - 1));
      const x = xFor(idx);
      svg += `<text x="${x}" y="${h - 6}" text-anchor="middle" fill="var(--chart-axis)" font-size="11.5" font-family="var(--font-mono)">${subDates[idx].slice(5)}</text>`;
    }

    // Prepare label positions for collision avoidance
    const endLabels = [];

    // Draw inactive (faded) lines first, then active lines on top
    const ordered = [
      ...allSectors.map((sec, idx) => ({ sec, idx, isAct: activeSet.has(sec) })).filter((o) => !o.isAct),
      ...allSectors.map((sec, idx) => ({ sec, idx, isAct: activeSet.has(sec) })).filter((o) => o.isAct),
    ];

    ordered.forEach(({ sec, idx, isAct }) => {
      const ranks = (matrix.rank[sec] || []).slice(sliceStart);
      if (!ranks.length) return;
      const col = PALETTE[idx % PALETTE.length];
      const isHover = hoverSec === sec;
      const opacity = hoverSec ? (isHover ? 1 : 0.12) : isAct ? 0.94 : 0.17;
      const sw = isHover ? 3.2 : isAct ? 2.4 : 1.3;
      const pts = ranks.map((r, i) => `${xFor(i).toFixed(1)},${yFor(r).toFixed(1)}`).join(" ");
      svg += `<polyline data-migline="${sec}" fill="none" stroke="${col}" stroke-width="${sw}" stroke-opacity="${opacity}" points="${pts}" style="cursor:pointer;transition:stroke-opacity .12s"/>`;
      const lastX = xFor(ranks.length - 1);
      const lastY = yFor(ranks[ranks.length - 1]);
      if (isAct || isHover) {
        svg += `<circle cx="${lastX}" cy="${lastY}" r="${isHover ? 4.5 : 3.2}" fill="${col}" fill-opacity="${opacity}"/>`;
        endLabels.push({ sec, rank: ranks[ranks.length - 1], col, x: lastX + 8, y: lastY + 4, opacity });
      }
    });

    // Repel overlapping end-of-line labels cleanly
    endLabels.sort((a, b) => a.y - b.y);
    for (let pass = 0; pass < 5; pass++) {
      for (let i = 1; i < endLabels.length; i++) {
        const prev = endLabels[i - 1];
        const cur = endLabels[i];
        if (cur.y - prev.y < 15) {
          const push = (15 - (cur.y - prev.y)) / 2 + 0.5;
          prev.y = Math.max(padT + 8, prev.y - push);
          cur.y = Math.min(padT + plotH + 4, cur.y + push);
        }
      }
    }

    endLabels.forEach((lb) => {
      svg += `<text data-migline="${lb.sec}" x="${lb.x.toFixed(1)}" y="${lb.y.toFixed(1)}" fill="${lb.col}" fill-opacity="${lb.opacity}" font-size="12.5" font-weight="600" style="cursor:pointer">#${lb.rank} ${lb.sec}</text>`;
    });

    svg += `</svg>`;
    container.innerHTML = svg;

    container.querySelectorAll("[data-migline]").forEach((el) => {
      const sec = el.getAttribute("data-migline");
      el.addEventListener("mouseenter", () => {
        if (opts.onHoverSector) opts.onHoverSector(sec);
      });
      el.addEventListener("mouseleave", () => {
        if (opts.onHoverSector) opts.onHoverSector(null);
      });
      el.addEventListener("click", () => {
        if (opts.onToggleSector) opts.onToggleSector(sec);
      });
    });
  }

  // =========================================================================
  // 6. Custom RRG 4-Quadrant, Breadth Line Series & Mini Sparkline SVGs
  // =========================================================================
  function renderRRGSVG(container, sectors, opts = {}) {
    const w = Math.max(640, container.clientWidth || 880);
    const h = 380;
    const padL = 50;
    const padR = 26;
    const padT = 24;
    const padB = 36;
    const plotW = w - padL - padR;
    const plotH = h - padT - padB;
    const trailLen = opts.trailLen || 10;
    const useEq = opts.weighting === "eq";

    let maxDevX = 12;
    let maxDevY = 12;
    sectors.forEach((s) => {
      const tr = (useEq ? s.rrg_eq_trail : s.rrg_trail) || [];
      tr.slice(-trailLen).forEach((p) => {
        maxDevX = Math.max(maxDevX, Math.abs(p.ratio - 100) + 3);
        maxDevY = Math.max(maxDevY, Math.abs(p.momentum - 100) + 3);
      });
    });
    maxDevX = Math.min(35, Math.ceil(maxDevX / 5) * 5);
    maxDevY = Math.min(35, Math.ceil(maxDevY / 5) * 5);

    const xFor = (v) => padL + ((v - (100 - maxDevX)) / (2 * maxDevX)) * plotW;
    const yFor = (v) => padT + (1 - (v - (100 - maxDevY)) / (2 * maxDevY)) * plotH;
    const cx = xFor(100);
    const cy = yFor(100);

    let svg = `<svg viewBox="0 0 ${w} ${h}" width="100%" height="${h}" style="display:block">`;
    svg += `<rect x="${cx}" y="${padT}" width="${padL + plotW - cx}" height="${cy - padT}" fill="var(--quad-lead)"/>`;
    svg += `<rect x="${padL}" y="${padT}" width="${cx - padL}" height="${cy - padT}" fill="var(--quad-imp)"/>`;
    svg += `<rect x="${cx}" y="${cy}" width="${padL + plotW - cx}" height="${padT + plotH - cy}" fill="var(--quad-weak)"/>`;
    svg += `<rect x="${padL}" y="${cy}" width="${cx - padL}" height="${padT + plotH - cy}" fill="var(--quad-lag)"/>`;

    svg += `<rect x="${padL}" y="${padT}" width="${plotW}" height="${plotH}" fill="none" stroke="var(--border-strong)"/>`;
    svg += `<line x1="${cx}" y1="${padT}" x2="${cx}" y2="${padT + plotH}" stroke="var(--border-strong)" stroke-dasharray="4 3"/>`;
    svg += `<line x1="${padL}" y1="${cy}" x2="${padL + plotW}" y2="${cy}" stroke="var(--border-strong)" stroke-dasharray="4 3"/>`;

    svg += `<text x="${padL + plotW - 12}" y="${padT + 18}" text-anchor="end" fill="var(--pos)" font-size="12.5" font-weight="700">LEADING 領先</text>`;
    svg += `<text x="${padL + 12}" y="${padT + 18}" text-anchor="start" fill="var(--accent)" font-size="12.5" font-weight="700">IMPROVING 轉強</text>`;
    svg += `<text x="${padL + plotW - 12}" y="${padT + plotH - 10}" text-anchor="end" fill="var(--warn)" font-size="12.5" font-weight="700">WEAKENING 轉弱</text>`;
    svg += `<text x="${padL + 12}" y="${padT + plotH - 10}" text-anchor="start" fill="var(--neg)" font-size="12.5" font-weight="700">LAGGING 落後</text>`;

    svg += `<text x="${padL + plotW / 2}" y="${h - 8}" text-anchor="middle" fill="var(--chart-axis)" font-size="12">相對強度 RS-Ratio (中心 = 100)</text>`;
    svg += `<text x="16" y="${padT + plotH / 2}" text-anchor="middle" transform="rotate(-90 16 ${padT + plotH / 2})" fill="var(--chart-axis)" font-size="12">相對動能 RS-Momentum</text>`;

    const labels = [];
    sectors.forEach((s, idx) => {
      const tr = ((useEq ? s.rrg_eq_trail : s.rrg_trail) || []).slice(-trailLen);
      if (!tr.length) return;
      const col = PALETTE[idx % PALETTE.length];
      const pts = tr.map((p) => `${xFor(p.ratio).toFixed(1)},${yFor(p.momentum).toFixed(1)}`).join(" ");
      svg += `<polyline fill="none" stroke="${col}" stroke-width="2" stroke-opacity="0.72" points="${pts}"/>`;
      tr.slice(0, -1).forEach((p, ti) => {
        const op = 0.25 + (ti / Math.max(1, tr.length)) * 0.48;
        svg += `<circle cx="${xFor(p.ratio)}" cy="${yFor(p.momentum)}" r="2.2" fill="${col}" fill-opacity="${op.toFixed(2)}"/>`;
      });
      const head = tr[tr.length - 1];
      labels.push({ name: s.name, col, hx: xFor(head.ratio), hy: yFor(head.momentum), lx: xFor(head.ratio) + 9, ly: yFor(head.momentum) + 4 });
    });

    labels.sort((a, b) => a.ly - b.ly);
    for (let pass = 0; pass < 5; pass++) {
      for (let i = 0; i < labels.length; i++) {
        for (let j = i + 1; j < labels.length; j++) {
          const a = labels[i];
          const b = labels[j];
          if (Math.abs(a.lx - b.lx) < 88 && Math.abs(a.ly - b.ly) < 15) {
            const push = (15 - Math.abs(a.ly - b.ly)) / 2 + 0.5;
            a.ly = Math.max(padT + 16, a.ly - push);
            b.ly = Math.min(padT + plotH - 8, b.ly + push);
          }
        }
      }
    }

    labels.forEach((lb) => {
      const moved = Math.abs(lb.ly - (lb.hy + 4)) > 5;
      const flipLeft = lb.lx + 84 > padL + plotW;
      const tx = flipLeft ? lb.hx - 9 : lb.lx;
      const anchor = flipLeft ? "end" : "start";
      svg += `<g data-sector="${lb.name}" style="cursor:pointer">`;
      if (moved) {
        svg += `<line x1="${lb.hx.toFixed(1)}" y1="${lb.hy.toFixed(1)}" x2="${tx.toFixed(1)}" y2="${(lb.ly - 3).toFixed(1)}" stroke="${lb.col}" stroke-opacity="0.45" stroke-width="1"/>`;
      }
      svg += `<circle cx="${lb.hx.toFixed(1)}" cy="${lb.hy.toFixed(1)}" r="5.5" fill="${lb.col}" stroke="var(--surface)" stroke-width="1.5"/>`;
      svg += `<text x="${tx.toFixed(1)}" y="${lb.ly.toFixed(1)}" text-anchor="${anchor}" fill="var(--text)" font-size="12" font-weight="600">${lb.name}</text></g>`;
    });

    svg += `</svg>`;
    container.innerHTML = svg;
    container.querySelectorAll("[data-sector]").forEach((el) => {
      el.addEventListener("click", () => {
        if (opts.onSelectSector) opts.onSelectSector(el.getAttribute("data-sector"));
      });
    });
  }

  function renderLineSeriesSVG(container, dates, seriesList, opts = {}) {
    const w = Math.max(460, container.clientWidth || 640);
    const h = opts.height || 215;
    const padL = 46;
    const padR = 16;
    const padT = 16;
    const padB = 26;
    const plotW = w - padL - padR;
    const plotH = h - padT - padB;

    let minV = opts.minY != null ? opts.minY : Infinity;
    let maxV = opts.maxY != null ? opts.maxY : -Infinity;
    if (opts.minY == null || opts.maxY == null) {
      seriesList.forEach((s) => {
        s.values.forEach((v) => {
          if (v != null) {
            if (v < minV) minV = v;
            if (v > maxV) maxV = v;
          }
        });
      });
      const span = maxV - minV || 1;
      minV -= span * 0.08;
      maxV += span * 0.08;
    }

    const xFor = (i) => padL + (dates.length <= 1 ? 0 : (i / (dates.length - 1)) * plotW);
    const yFor = (v) => padT + (1 - (v - minV) / Math.max(1e-6, maxV - minV)) * plotH;

    let svg = `<svg viewBox="0 0 ${w} ${h}" width="100%" height="${h}" style="display:block">`;
    const ticks = opts.yTicks || [minV, (minV + maxV) / 2, maxV];
    ticks.forEach((tv) => {
      const y = yFor(tv);
      svg += `<line x1="${padL}" y1="${y}" x2="${padL + plotW}" y2="${y}" stroke="var(--chart-grid)" stroke-width="1"/>`;
      svg += `<text x="${padL - 8}" y="${y + 4}" text-anchor="end" fill="var(--chart-axis)" font-size="11" font-family="var(--font-mono)">${opts.yFmt ? opts.yFmt(tv) : tv.toFixed(0)}</text>`;
    });

    const xTicks = Math.min(6, dates.length);
    for (let t = 0; t < xTicks; t++) {
      const idx = Math.round((t / Math.max(1, xTicks - 1)) * (dates.length - 1));
      svg += `<text x="${xFor(idx)}" y="${h - 5}" text-anchor="middle" fill="var(--chart-axis)" font-size="11" font-family="var(--font-mono)">${(dates[idx] || "").slice(5)}</text>`;
    }

    seriesList.forEach((s) => {
      const pts = [];
      s.values.forEach((v, i) => {
        if (v != null) pts.push(`${xFor(i).toFixed(1)},${yFor(v).toFixed(1)}`);
      });
      if (pts.length >= 2) {
        svg += `<polyline fill="none" stroke="${s.color}" stroke-width="${s.width || 2}" points="${pts.join(" ")}"/>`;
      }
    });

    svg += `</svg>`;
    container.innerHTML = svg;
  }

  function sparklineSVG(vals, color, w = 96, h = 28) {
    if (!vals || vals.length < 2) return "";
    const min = Math.min(...vals);
    const max = Math.max(...vals);
    const span = max - min || 1;
    const pts = vals
      .map((v, i) => {
        const x = (i / (vals.length - 1)) * (w - 4) + 2;
        const y = h - 3 - ((v - min) / span) * (h - 6);
        return `${x.toFixed(1)},${y.toFixed(1)}`;
      })
      .join(" ");
    return `<svg width="${w}" height="${h}" viewBox="0 0 ${w} ${h}" style="vertical-align:middle;flex-shrink:0"><polyline fill="none" stroke="${color}" stroke-width="1.8" points="${pts}"/></svg>`;
  }

  return {
    PALETTE,
    resolveTimeZone,
    tzShortLabel,
    formatDateTimeInTZ,
    formatPrice,
    drawKlineChart,
    bindCanvasInteractions,
    cleanupDetachedCanvases,
    redrawAllCanvases,
    renderRankMigrationSVG,
    renderRRGSVG,
    renderLineSeriesSVG,
    sparklineSVG,
  };
})();
