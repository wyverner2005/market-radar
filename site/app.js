/**
 * Market Radar V1.1 — Redesigned Traditional Finance Observation Terminal
 * - Verbatim RS Scanner V2 Chart Wall UX (1-4 cols, sm/md/lg height, dark/cream K-lines,
 *   MA30/45/60 default + MA20/50/200 preset, dual/single TF, IANA timezone, lightbox arrows)
 * - 4-Zone Homepage (Market Overview -> Sector Spotlight -> Turnover Activity -> Rotation)
 * - Batched RAF + IntersectionObserver lazy canvas rendering with Skeleton loading
 * - Completely independent preferences namespace (`market_radar_prefs_v11`)
 */

(function () {
  "use strict";

  const PREFS_KEY = "market_radar_prefs_v11";
  const WATCHLIST_KEY = "mr_watchlist_v1";
  const STARRED_CONCEPTS_KEY = "mr_starred_concepts_v1";
  const CUSTOM_GROUPS_KEY = "mr_custom_groups_v1";

  const DEFAULT_PREFS = {
    cardsPerRow: 1,         // RS Scanner V2 default: 1 wide dual-chart card per row
    chartHeight: "md",      // sm | md | lg
    chartArrange: "side",   // side | stack | single
    chartTheme: "dark",     // dark (#292c35) | cream (#FAF0E1)
    leftTf: "1d",           // 1d | 1w | 4h | 1h (15m/30m disabled for TW/US)
    rightTf: "1h",          // 1h | 4h | 1d | 1w
    cryptoLeftTf: "4h",     // Crypto default: 4H + 30M dual charts
    cryptoRightTf: "30m",
    timezone: "Asia/Taipei",// Asia/Taipei | America/New_York | EXCHANGE | UTC | LOCAL
    maPreset: "system",     // system (30/45/60) | mr_classic (20/50/200 & 20/60) | custom
    maType: "SMA",          // SMA | EMA
    maPeriods: [30, 45, 60],
    maVisible: [true, true, true],
    showVolume: true,
    showVolMA: true,
    showSuddenVol: true,
    mult1: 2.5,
    mult2: 5.0,
    visibleBars: 96,        // Verbatim RS Scanner V2 VISIBLE_CANDLES = 96
    pageTheme: "dark",      // dark | light
    lastMarket: "tw",       // tw | us | crypto
    highlightsCollapsed: false, // V2.1 daily rotation highlights collapse memory
    conceptMode: "compact",     // compact (default) | detail
  };

  function loadPrefs() {
    try {
      const saved = JSON.parse(localStorage.getItem(PREFS_KEY) || "{}");
      const validMults = Number.isFinite(saved.mult1) && Number.isFinite(saved.mult2)
        && saved.mult1 >= 1.1 && saved.mult1 <= 20 && saved.mult2 >= 1.5 && saved.mult2 <= 50 && saved.mult2 > saved.mult1;
      return {
        ...DEFAULT_PREFS,
        ...saved,
        showSuddenVol: saved.showSuddenVol !== false,
        highlightsCollapsed: Boolean(saved.highlightsCollapsed),
        conceptMode: saved.conceptMode === "detail" ? "detail" : "compact",
        mult1: validMults ? saved.mult1 : DEFAULT_PREFS.mult1,
        mult2: validMults ? saved.mult2 : DEFAULT_PREFS.mult2,
        maPeriods: Array.isArray(saved.maPeriods) && saved.maPeriods.length === 3 ? saved.maPeriods : [...DEFAULT_PREFS.maPeriods],
        maVisible: Array.isArray(saved.maVisible) && saved.maVisible.length === 3 ? saved.maVisible : [...DEFAULT_PREFS.maVisible],
      };
    } catch (_) {
      return { ...DEFAULT_PREFS };
    }
  }

  const PREFS = loadPrefs();
  function savePrefs() {
    try { localStorage.setItem(PREFS_KEY, JSON.stringify(PREFS)); } catch (_) {}
  }

  const STATE = {
    view: "rotation", // rotation | concepts | rs | industry | breadth | overview | replay
    market: PREFS.lastMarket === "us" ? "us" : PREFS.lastMarket === "crypto" ? "crypto" : "tw",
    manifest: null,
    data: { tw: null, us: null, crypto: null, global: null },
    cryptoHistory: null,
    cryptoPromise: null,
    concepts: { tw: null, us: null },
    conceptsPromise: { tw: null, us: null },
    alphaRadar: null,
    alphaRadarPromise: null,
    chartCache: { tw: {}, us: {}, crypto: {} },
    topChartLoaded: { tw: false, us: false, crypto: false },
    topChartPromise: { tw: null, us: null, crypto: null },
    shardPromises: { tw: {}, us: {}, crypto: {} },
    replay: { tw: null, us: null },
    replayPromise: { tw: null, us: null },

    // Sector Rotation controls
    rotViz: "race",
    rotWeight: "vw",
    rotSort: { key: "rank", asc: true },
    migDays: 20,
    migSelected: new Set(),
    migInitializedFor: null,
    migHover: null,
    matrixMetric: "ret_1d",
    matrixDays: 20,
    rrgTrail: 10,
    expandedSector: null,
    rsMobileFiltersOpen: false,
    rsMobileChartOpen: false,
    expandedSubFilter: "ALL",

    // V2.1 Concept Rotation controls (4 sub-tabs)
    conceptTab: "rank",        // rank | heatmap | pairs | favorites
    conceptStateFilter: "ALL",
    conceptCategory: "ALL",
    conceptSearch: "",
    conceptSort: { key: "sort_rank", asc: true },
    conceptShowSmall: false,   // <5 members hidden from main rank by default
    conceptExpanded: new Set(),
    conceptMobileFiltersOpen: false,
    conceptHmMetric: "avg_rs",
    conceptHmDays: 20,
    pairCatFilter: "ALL",
    pairHintFilter: "ALL",

    // RS Ranking controls
    rsMode: "wall",
    sectorWallOrigin: null,
    rsUniverse: "liquid",      // liquid (default) | all | large | midsmall
    rsSector: "ALL",
    rsSub: "ALL",
    rsConcepts: [],            // multi-select concept_ids
    rsConceptMode: "OR",       // OR | AND
    rsUncategorized: false,
    rsUncatRs80: false,        // V2.1 quick RS>=80 uncategorized filter
    conceptPickerOpen: false,
    conceptPickerSearch: "",
    conceptPickerCollapsed: new Set(),
    rsFloor: 0,
    rsSort: "rs",
    rsSearch: "",
    rsWatchlistOnly: false,
    rsOnly1h: false,
    rsWallLimit: 16,
    rsTablePage: 1,
    rsTablePerPage: 100,

    // V3 Crypto controls (Binance USDT Perpetuals)
    crMode: "wall",            // wall | table
    crRsFilter: "ALL",         // ALL | rs70 | rs80 | rs90 | rs4h80 | watch
    crPattern: "ALL",          // ALL | ma_launch | breakout | ma_coil | base | rs_high | sudden_vol
    crMinVol: 5000000,         // 0 | 5000000 | 20000000 | 100000000
    crSort: "rs",              // rs | rs_4h | rs_d5 | rs_4h_d6 | quote_vol_24h | ret_24h | rel_btc_5d | oi_chg_24h_pct | rvol_4h
    crSearch: "",
    crWallLimit: 16,
    crTablePage: 1,
    crMobileFiltersOpen: false,

    // Industry Explorer controls
    indTab: "sub",
    selectedGroup: null,

    // Replay controls
    replayIdx: -1,
    replayTimer: null,
    replaySpeed: 900,

    // Lightbox state (RS Scanner V2 arrow navigation)
    lbItems: [],
    lbIndex: -1,
    lbSingleTf: null,

    // User lists
    watchlist: new Set(JSON.parse(localStorage.getItem(WATCHLIST_KEY) || "[]")),
    starredConcepts: new Set(JSON.parse(localStorage.getItem(STARRED_CONCEPTS_KEY) || "[]")),
    customGroups: JSON.parse(localStorage.getItem(CUSTOM_GROUPS_KEY) || "[]"),
  };

  // Lazy chart rendering queue (batched RAF, max 4 canvases/frame for zero-jank UX)
  let chartObserver = null;
  let drawQueue = [];
  let drawRafId = null;

  function enqueueCanvasDraw(fn) {
    drawQueue.push(fn);
    if (drawRafId) return;
    const pump = () => {
      let count = 0;
      while (drawQueue.length && count < 4) {
        const job = drawQueue.shift();
        try { job(); } catch (err) { console.error(err); }
        count++;
      }
      if (drawQueue.length) drawRafId = requestAnimationFrame(pump);
      else drawRafId = null;
    };
    drawRafId = requestAnimationFrame(pump);
  }

  function clearChartQueues() {
    if (chartObserver) { chartObserver.disconnect(); chartObserver = null; }
    drawQueue = [];
    if (drawRafId) { cancelAnimationFrame(drawRafId); drawRafId = null; }
    window.MRCharts.cleanupDetachedCanvases();
  }

  // =========================================================================
  // Formatting Helpers
  // =========================================================================
  function esc(str) {
    return String(str ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function fmtPct(v, showPlus = true) {
    if (v == null || Number.isNaN(v)) return `<span class="muted">—</span>`;
    const cls = v > 0 ? "pos" : v < 0 ? "neg" : "muted";
    const sign = showPlus && v > 0 ? "+" : "";
    return `<span class="num ${cls}">${sign}${v.toFixed(2)}%</span>`;
  }

  function fmtNum(v, dec = 1, showPlus = false) {
    if (v == null || Number.isNaN(v)) return `<span class="muted">—</span>`;
    const cls = showPlus ? (v > 0 ? "pos" : v < 0 ? "neg" : "muted") : "";
    const sign = showPlus && v > 0 ? "+" : "";
    return `<span class="num ${cls}">${sign}${Number(v).toFixed(dec)}</span>`;
  }

  function fmtTurnover(v, market) {
    if (!v || v <= 0) return "—";
    if (market === "tw") {
      if (v >= 1e8) return (v / 1e8).toFixed(1) + "億";
      return (v / 1e4).toFixed(0) + "萬";
    }
    if (v >= 1e9) return "$" + (v / 1e9).toFixed(2) + "B";
    if (v >= 1e6) return "$" + (v / 1e6).toFixed(1) + "M";
    return "$" + (v / 1e3).toFixed(0) + "K";
  }

  function dailyTurnoverBadge(stock, market) {
    if (!(stock.turnover > 0)) return "";
    const currency = market === "tw" ? "TWD" : "USD";
    return `<span class="tag mono" title="最新交易日日成交額（依市場資料來源）" style="font-weight:700;background:rgba(217,173,88,.24);border:1px solid #D9AD58;color:var(--text);white-space:nowrap">📊 日成交額 ${fmtTurnover(stock.turnover, market)} ${currency}</span>`;
  }

  function rsBadge(rs, lg = false) {
    const cls = rs >= 90 ? "rs-90" : rs >= 80 ? "rs-80" : rs >= 70 ? "rs-70" : rs >= 50 ? "rs-mid" : "rs-low";
    return `<span class="rs-badge ${cls} ${lg ? "lg" : ""}">${rs}</span>`;
  }

  function stateTag(st) {
    const map = {
      "族群萌芽": "early",
      "持續領先": "lead",
      "新興強勢": "emerge",
      "加速轉強": "emerge",
      "動能加速": "gold",
      "強勢轉弱": "weak",
      "持續落後": "weak",
      "樣本不足": "insuff",
    };
    return `<span class="tag ${map[st] || ""}">${esc(st || "區間整理")}</span>`;
  }

  function toggleStarConcept(conceptId) {
    if (STATE.starredConcepts.has(conceptId)) STATE.starredConcepts.delete(conceptId);
    else STATE.starredConcepts.add(conceptId);
    try { localStorage.setItem(STARRED_CONCEPTS_KEY, JSON.stringify([...STATE.starredConcepts])); } catch (_) {}
  }

  function renderSpark20SVG(vals, width = 76, height = 22) {
    if (!Array.isArray(vals) || vals.length < 2) return `<span class="muted">—</span>`;
    const min = Math.min(...vals, 30);
    const max = Math.max(...vals, 70);
    const span = Math.max(8, max - min);
    const pts = vals.map((v, i) => {
      const x = ((i / (vals.length - 1)) * (width - 4) + 2).toFixed(1);
      const y = (height - 3 - ((v - min) / span) * (height - 6)).toFixed(1);
      return `${x},${y}`;
    });
    const delta = vals[vals.length - 1] - vals[0];
    const stroke = delta >= 3 ? "#34d399" : delta <= -3 ? "#f87171" : "#94a3b8";
    const lastPt = pts[pts.length - 1].split(",");
    return `<svg class="spark20-svg" width="${width}" height="${height}" viewBox="0 0 ${width} ${height}" aria-label="近20日RS趨勢">
      <polyline fill="none" stroke="${stroke}" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round" points="${pts.join(" ")}"/>
      <circle cx="${lastPt[0]}" cy="${lastPt[1]}" r="2.2" fill="${stroke}"/>
    </svg>`;
  }

  function heatBg(val, maxAbs = 3.5) {
    if (val == null || Number.isNaN(val)) return "";
    const ratio = Math.min(1, Math.abs(val) / maxAbs);
    const alpha = (0.08 + ratio * 0.36).toFixed(2);
    if (val > 0) return `background:rgba(52,211,153,${alpha})`;
    if (val < 0) return `background:rgba(248,113,113,${alpha})`;
    return "";
  }

  function tvUrl(tvSym) {
    return `https://www.tradingview.com/chart/?symbol=${encodeURIComponent(tvSym)}`;
  }

  function watchKey(market, code) { return `${market}:${code}`; }

  function toggleWatch(market, code) {
    const k = watchKey(market, code);
    if (STATE.watchlist.has(k)) STATE.watchlist.delete(k);
    else STATE.watchlist.add(k);
    localStorage.setItem(WATCHLIST_KEY, JSON.stringify([...STATE.watchlist]));
  }

  function saveCustomGroups() {
    localStorage.setItem(CUSTOM_GROUPS_KEY, JSON.stringify(STATE.customGroups));
  }

  function maShortSummary() {
    if (PREFS.maPreset === "mr_classic") return "MA 20/50/200";
    const active = PREFS.maPeriods.filter((_, i) => PREFS.maVisible[i]);
    return `${PREFS.maType} ${active.length ? active.join("/") : "關閉"}`;
  }

  // =========================================================================
  // Sharded Chart Data Loader (Fast Core Paint + Top 150 Warm-up + 32 Shards)
  // =========================================================================
  function shardForCode(code, numShards = 32) {
    let h = 0;
    for (let i = 0; i < code.length; i++) {
      h = (Math.imul(h, 31) + code.charCodeAt(i)) >>> 0;
    }
    return h % numShards;
  }

  async function loadJSON(path) {
    const resp = await fetch(path, { cache: "no-cache" });
    if (!resp.ok) throw new Error(`HTTP ${resp.status} for ${path}`);
    return resp.json();
  }

  function ensureTopCharts(market) {
    if (STATE.topChartLoaded[market]) return Promise.resolve(STATE.chartCache[market]);
    if (!STATE.topChartPromise[market]) {
      STATE.topChartPromise[market] = loadJSON(`./data/charts/${market}/top.json`)
        .then((bundle) => {
          Object.assign(STATE.chartCache[market], bundle);
          STATE.topChartLoaded[market] = true;
          return STATE.chartCache[market];
        })
        .catch(() => STATE.chartCache[market]);
    }
    return STATE.topChartPromise[market];
  }

  async function getChartForStock(market, stock) {
    const code = stock.code;
    if (STATE.chartCache[market][code]) return STATE.chartCache[market][code];
    if ((stock.rank || 999) <= 155) {
      await ensureTopCharts(market);
      if (STATE.chartCache[market][code]) return STATE.chartCache[market][code];
    }
    const nShards = STATE.data[market]?.chart_shards || 32;
    const sh = stock.sh != null ? stock.sh : shardForCode(code, nShards);
    if (!STATE.shardPromises[market][sh]) {
      STATE.shardPromises[market][sh] = loadJSON(`./data/charts/${market}/s${sh}.json`)
        .then((shardData) => {
          Object.assign(STATE.chartCache[market], shardData);
          return shardData;
        })
        .catch((err) => {
          delete STATE.shardPromises[market][sh];
          throw err;
        });
    }
    await STATE.shardPromises[market][sh];
    return STATE.chartCache[market][code] || null;
  }

  // Browser-only live chart overlay. Never mutate the published snapshot or its cross-sectional RS.
  function cryptoSnapshotStale() {
    const m = STATE.manifest?.markets?.crypto;
    const ms = Date.parse(m?.latest_closed_candle_utc || m?.as_of_4h_utc || STATE.data.crypto?.as_of_4h_utc || "");
    return m?.freshness_status === "STALE" || !Number.isFinite(ms) || Date.now() - ms > 6*3600000;
  }
  const CR_LIVE_FIELDS = {"1d":"d1","1w":"d1","4h":"h4","30m":"m30","1h":"h1"};
  async function liveCryptoChart(stock, tf) {
    const reqTf = tf === "1w" ? "1d" : tf;
    const field = CR_LIVE_FIELDS[tf];
    if(!field || !window.BinanceMarketData || stock.tv_symbol !== "BINANCE:"+stock.code+".P")
      throw new Error("未能驗證 Binance 永續合約");
    const result = await window.BinanceMarketData.getCandles({symbol:stock.code,tf:reqTf,market:"BN-FUT",limit:400,maxAgeMs:86400000});
    if(result.closedBars.length<61) throw new Error("歷史閉合 K 線不足");
    // Exact trade OHLCV, including optional real quote volume (existing six-column snapshot is unchanged).
    const compact=result.closedBars.map(c=>[reqTf==="1d"?new Date(c.time).toISOString().slice(0,10):c.time/1000,c.open,c.high,c.low,c.close,c.volume,c.quoteVolume]);
    return {chart:{[field]:compact},asOf:result.lastClosedCandleTime,tf:reqTf};
  }
  function setCryptoPaneStatus(canvas, live, error) {
    const box=canvas.parentElement;
    if(!box) return;
    let tag=box.querySelector(".cr-pane-source");
    if(!tag){tag=document.createElement("span");tag.className="cr-pane-source";box.appendChild(tag);}
    tag.dataset.live=live?"yes":"no";
    if(live){
      const stamp=window.MRCharts.formatDateTimeInTZ(new Date(live.asOf).toISOString(),PREFS.timezone,"crypto");
      tag.textContent="Binance 即時擷取 · "+(live.tf==="1d"&& (canvas.dataset.tf||canvas.dataset.lbTf)==="1w"?"日線聚合至 ":"已收盤 ")+stamp;
      tag.title="僅此圖即時閉合行情；全市場 RS、價格與量能標籤仍為正式快照";
    } else {
      tag.textContent=error?"舊快照 · 即時行情未確認":"正式快照 · 讀取即時行情…";
      tag.title=error?String(error.message||error):"全市場快照未被修改";
    }
  }
  async function drawCryptoPane(canvas, stock, tf, snapshot) {
    if(!document.body.contains(canvas))return;
    setCryptoPaneStatus(canvas,null,null);
    window.MRCharts.bindCanvasInteractions(canvas);
    if(snapshot) window.MRCharts.drawKlineChart(canvas,snapshot,stock,tf,"crypto",PREFS,-1);
    try{
      const live=await liveCryptoChart(stock,tf);
      if(!document.body.contains(canvas))return;
      window.MRCharts.drawKlineChart(canvas,live.chart,stock,tf,"crypto",PREFS,-1);
      setCryptoPaneStatus(canvas,live,null);
    }catch(e){
      if(!document.body.contains(canvas))return;
      if(!snapshot) window.MRCharts.drawKlineChart(canvas,null,stock,tf,"crypto",PREFS,-1);
      setCryptoPaneStatus(canvas,null,e);
    }
  }

  function ensureReplay(market) {
    if (STATE.replay[market]) return Promise.resolve(STATE.replay[market]);
    if (!STATE.replayPromise[market]) {
      STATE.replayPromise[market] = loadJSON(`./data/replay_${market}.json`).then((d) => {
        STATE.replay[market] = d;
        return d;
      });
    }
    return STATE.replayPromise[market];
  }

  function ensureConcepts(market) {
    if (STATE.concepts[market]) return Promise.resolve(STATE.concepts[market]);
    if (!STATE.conceptsPromise[market]) {
      STATE.conceptsPromise[market] = loadJSON(`./data/concepts_${market}.json`)
        .then((d) => {
          STATE.concepts[market] = d;
          return d;
        })
        .catch(() => ({ concepts: [], matrix: { dates: [], concept_ids: [], avg_rs: {}, rank: {}, ret_1d: {} } }));
    }
    return STATE.conceptsPromise[market];
  }

  function ensureCryptoData() {
    if (STATE.data.crypto) return Promise.resolve(STATE.data.crypto);
    if (!STATE.cryptoPromise) {
      STATE.cryptoPromise = Promise.all([
        loadJSON("./data/latest_crypto.json"),
        loadJSON("./data/crypto_rs_history.json").catch(() => null),
      ])
        .then(([cr, hist]) => {
          STATE.data.crypto = cr;
          STATE.cryptoHistory = hist;
          return cr;
        })
        .catch((err) => {
          STATE.cryptoPromise = null;
          throw err;
        });
    }
    return STATE.cryptoPromise;
  }

  function ensureAlphaRadar() {
    if (STATE.alphaRadar) return Promise.resolve(STATE.alphaRadar);
    if (!STATE.alphaRadarPromise) {
      STATE.alphaRadarPromise = loadJSON("./data/alpha_radar_concepts.json")
        .then((d) => {
          STATE.alphaRadar = d;
          return d;
        })
        .catch(() => null);
    }
    return STATE.alphaRadarPromise;
  }

  async function initData() {
    const [manifest, tw, us, globalData] = await Promise.all([
      loadJSON("./data/manifest.json"),
      loadJSON("./data/latest_tw.json"),
      loadJSON("./data/latest_us.json"),
      loadJSON("./data/global.json"),
    ]);
    STATE.manifest = manifest;
    STATE.data.tw = tw;
    STATE.data.us = us;
    STATE.data.global = globalData;

    if (STATE.market === "crypto") {
      await ensureCryptoData().catch(() => {});
    }

    // Non-blocking background warm-up of Top charts, concepts & replay
    setTimeout(() => {
      ensureTopCharts(STATE.market).catch(() => {});
      if (STATE.market !== "crypto") {
        ensureConcepts(STATE.market).catch(() => {});
        ensureReplay(STATE.market).catch(() => {});
      }
    }, 80);
  }

  function currentMarketData() { return STATE.data[STATE.market]; }

  function conceptMapFor(market) {
    const md = STATE.data[market];
    const map = new Map();
    (md?.concept_index || []).forEach((c) => map.set(c.concept_id, c));
    return map;
  }

  function defaultMigrationSectors(md) {
    const secs = md.sectors || [];
    const top5 = secs.slice(0, 5).map((s) => s.name);
    const fastest3 = [...secs]
      .sort((a, b) => (b.rank_delta_5d || 0) - (a.rank_delta_5d || 0) || (b.rs_delta_5d || 0) - (a.rs_delta_5d || 0))
      .filter((s) => (s.rank_delta_5d || 0) > 0)
      .slice(0, 3)
      .map((s) => s.name);
    return new Set(top5);
  }

  // URL Hash Deep-Link Routing (e.g. #market=tw&view=rs&concept=tw:cpo_photonics)
  function applyHashRoute() {
    const raw = (window.location.hash || "").replace(/^#/, "").trim();
    if (!raw) return false;
    const params = new URLSearchParams(raw);
    const mkt = params.get("market");
    const view = params.get("view");
    const concept = params.get("concept");
    const sector = params.get("sector");
    const validViews = new Set(["rotation", "concepts", "rs", "industry", "breadth", "overview", "replay"]);
    let applied = false;

    if (mkt === "tw" || mkt === "us" || mkt === "crypto") {
      STATE.market = mkt;
      PREFS.lastMarket = mkt;
      applied = true;
    } else if (mkt === "global") {
      STATE.view = "overview";
      applied = true;
    }
    if (view && validViews.has(view)) {
      STATE.view = view;
      applied = true;
    }
    if (concept) {
      const cids = concept.split(",").map((s) => s.trim()).filter(Boolean);
      if (cids.length) {
        STATE.rsConcepts = cids;
        STATE.rsUncategorized = false;
        STATE.rsSector = "ALL";
        STATE.rsSub = "ALL";
        STATE.rsUniverse = "all"; // show all members of the linked concept
        STATE.rsMode = "wall";
        STATE.rsWallLimit = 16;
        if (!view) STATE.view = "rs";
        applied = true;
      }
    } else if (sector) {
      STATE.rsSector = sector;
      STATE.rsSub = "ALL";
      STATE.rsConcepts = [];
      if (!view) STATE.view = "rs";
      applied = true;
    }
    return applied;
  }

  function syncHashRoute() {
    const params = new URLSearchParams();
    params.set("market", STATE.view === "overview" ? "global" : STATE.market);
    params.set("view", STATE.view);
    if (STATE.view === "rs" && STATE.rsConcepts.length) {
      params.set("concept", STATE.rsConcepts.join(","));
    } else if (STATE.view === "rs" && STATE.rsSector !== "ALL") {
      params.set("sector", STATE.rsSector);
    }
    const nextHash = "#" + params.toString();
    if (window.location.hash !== nextHash) {
      try { history.replaceState(null, "", nextHash); } catch (_) {}
    }
  }

  function saveWallOrigin() {
    if (STATE.view !== "rs") {
      STATE.sectorWallOrigin = {
        view: STATE.view,
        market: STATE.market,
        conceptTab: STATE.conceptTab,
        scrollY: window.scrollY,
        filters: {
          rsSector: STATE.rsSector,
          rsSub: STATE.rsSub,
          rsConcepts: [...STATE.rsConcepts],
          rsUncategorized: STATE.rsUncategorized,
          rsUncatRs80: STATE.rsUncatRs80,
          rsUniverse: STATE.rsUniverse,
          rsMode: STATE.rsMode,
          rsWallLimit: STATE.rsWallLimit,
          rsTablePage: STATE.rsTablePage,
        },
      };
    }
  }

  function jumpToSectorWall(sectorName) {
    saveWallOrigin();
    STATE.rsSector = sectorName;
    STATE.rsSub = "ALL";
    STATE.rsConcepts = [];
    STATE.rsUncategorized = false;
    STATE.rsUncatRs80 = false;
    STATE.rsMode = "wall";
    STATE.rsWallLimit = 16;
    STATE.view = "rs";
    render();
    window.scrollTo({ top: 0, behavior: "smooth" });
  }

  function jumpToConceptWall(conceptId, targetMarket = null) {
    saveWallOrigin();
    if (targetMarket && targetMarket !== STATE.market && (targetMarket === "tw" || targetMarket === "us")) {
      STATE.market = targetMarket;
      PREFS.lastMarket = targetMarket;
      savePrefs();
      ensureTopCharts(targetMarket).catch(() => {});
    }
    STATE.rsSector = "ALL";
    STATE.rsSub = "ALL";
    STATE.rsConcepts = [conceptId];
    STATE.rsUncategorized = false;
    STATE.rsUncatRs80 = false;
    STATE.rsUniverse = "all"; // ensure all concept members are visible
    STATE.rsMode = "wall";
    STATE.rsWallLimit = 16;
    STATE.rsTablePage = 1;
    STATE.conceptPickerOpen = false;
    STATE.view = "rs";
    render();
    window.scrollTo({ top: 0, behavior: "smooth" });
  }

  async function returnFromSectorWall() {
    const origin = STATE.sectorWallOrigin;
    STATE.sectorWallOrigin = null;
    if (origin) {
      if (origin.market && origin.market !== STATE.market && (origin.market === "tw" || origin.market === "us")) {
        STATE.market = origin.market;
        PREFS.lastMarket = origin.market;
        savePrefs();
      }
      if (origin.conceptTab) STATE.conceptTab = origin.conceptTab;
      Object.assign(STATE, origin.filters);
      STATE.view = origin.view;
      await render();
      window.scrollTo({ top: origin.scrollY, behavior: "instant" });
    } else {
      STATE.rsSector = "ALL";
      STATE.rsSub = "ALL";
      STATE.rsConcepts = [];
      STATE.rsUncategorized = false;
      STATE.rsUncatRs80 = false;
      STATE.rsWallLimit = 16;
      STATE.rsTablePage = 1;
      await render();
      window.scrollTo({ top: 0, behavior: "instant" });
    }
  }

  // =========================================================================
  // Top Bar & System Info / Chart Settings Modals
  // =========================================================================
  function updateHeaderUI() {
    document.querySelectorAll("#navTabs .nav-btn").forEach((b) => {
      const activeView = STATE.market === "crypto" && STATE.view !== "overview" ? "rs" : STATE.view;
      b.classList.toggle("active", b.dataset.view === activeView);
    });
    document.querySelectorAll("#marketSwitch .seg-btn").forEach((b) => {
      const activeM = STATE.view === "overview" ? "global" : STATE.market;
      b.classList.toggle("active", b.dataset.market === activeM);
    });

    const m = STATE.manifest;
    const dot = document.getElementById("healthDot");
    const txt = document.getElementById("healthText");
    if (m && m.markets) {
      const key = STATE.view === "overview" ? "global" : STATE.market;
      const cur = m.markets[key] || m.markets.tw;
      const st = (cur?.integrity_status || "PASS").toLowerCase();
      dot.className = `dot ${st}`;
      const mLbl = key === "global" ? "全球" : key === "tw" ? "台股" : key === "crypto" ? "加密" : "美股";
      const stamp = key === "crypto"
        ? (cur?.as_of_4h_utc ? cur.as_of_4h_utc.slice(5, 16).replace("T", " ") + "Z" : (cur?.as_of_date || "—"))
        : (cur?.as_of_date || "—");
      txt.textContent = `${mLbl} ${stamp}${key==="crypto"&&cryptoSnapshotStale()?" · RS 已過期":""}`;
    }

    document.documentElement.classList.toggle("light", PREFS.pageTheme === "light");
    document.getElementById("themeBtn").textContent = PREFS.pageTheme === "light" ? "深色" : "淺色";
  }

  function openChartSettingsModal() {
    const isCrypto = STATE.market === "crypto";
    const tfOpts = isCrypto
      ? [
          { v: "15m", l: "15M（未收錄）", dis: true },
          { v: "30m", l: "30M（加密右圖預設）" },
          { v: "1h", l: "1H（30M 聚合）" },
          { v: "4h", l: "4H（加密左圖預設）" },
          { v: "1d", l: "1D 日線" },
          { v: "1w", l: "1W 週線" },
        ]
      : [
          { v: "15m", l: "15M（每日快照未收錄）", dis: true },
          { v: "30m", l: "30M（僅加密合約收錄）", dis: true },
          { v: "1h", l: "1H 小時線" },
          { v: "4h", l: "4H（依交易所時段聚合）" },
          { v: "1d", l: "1D 日線" },
          { v: "1w", l: "1W 週線" },
        ];
    const curLeft = isCrypto ? (PREFS.cryptoLeftTf || "4h") : PREFS.leftTf;
    const curRight = isCrypto ? (PREFS.cryptoRightTf || "30m") : PREFS.rightTf;
    const renderTfSel = (id, cur) =>
      `<select id="${id}" style="width:100%">${tfOpts.map((o) => `<option value="${o.v}" ${cur === o.v ? "selected" : ""} ${o.dis ? "disabled" : ""}>${o.l}</option>`).join("")}</select>`;

    const body = `
      <div class="settings-grid">
        <div class="setting-section">
          <div class="setting-label">K 線配色風格（比照 RS 掃圖網 V2）</div>
          <div class="segmented" style="width:100%">
            <button class="seg-btn ${PREFS.chartTheme === "dark" ? "active" : ""}" style="flex:1" data-set-ctheme="dark">🌙 深色 (#292c35)</button>
            <button class="seg-btn ${PREFS.chartTheme === "cream" ? "active" : ""}" style="flex:1" data-set-ctheme="cream">☀️ 米黃 (#FAF0E1)</button>
          </div>
          <div class="setting-label" style="margin-top:4px">圖牆版面密度與高度</div>
          <div class="ctrl-row">
            <span class="subtext">每排張數：</span>
            <div class="segmented">
              ${[1, 2, 3, 4].map((n) => `<button class="seg-btn ${PREFS.cardsPerRow === n ? "active" : ""}" data-set-cols="${n}">${n}</button>`).join("")}
            </div>
          </div>
          <div class="ctrl-row">
            <span class="subtext">圖表高度：</span>
            <div class="segmented">
              <button class="seg-btn ${PREFS.chartHeight === "sm" ? "active" : ""}" data-set-ch="sm">小 (205px)</button>
              <button class="seg-btn ${PREFS.chartHeight === "md" ? "active" : ""}" data-set-ch="md">中 (330px)</button>
              <button class="seg-btn ${PREFS.chartHeight === "lg" ? "active" : ""}" data-set-ch="lg">大 (400px)</button>
            </div>
          </div>
          <div class="ctrl-row">
            <span class="subtext">雙圖排列：</span>
            <div class="segmented">
              <button class="seg-btn ${PREFS.chartArrange === "side" ? "active" : ""}" data-set-arr="side">左右並排</button>
              <button class="seg-btn ${PREFS.chartArrange === "stack" ? "active" : ""}" data-set-arr="stack">上下排列</button>
              <button class="seg-btn ${PREFS.chartArrange === "single" ? "active" : ""}" data-set-arr="single">僅左圖</button>
            </div>
          </div>
          <div class="ctrl-row">
            <span class="subtext">預設 K 棒數：</span>
            <div class="segmented">
              ${[48, 72, 96, 120, 160].map((b) => `<button class="seg-btn ${PREFS.visibleBars === b ? "active" : ""}" data-set-bars="${b}">${b}</button>`).join("")}
            </div>
          </div>
        </div>

        <div class="setting-section">
          <div class="setting-label">時間週期（${isCrypto ? "加密合約獨立設定" : "台美股全域設定"}）</div>
          <div class="ctrl-row" style="gap:10px">
            <div style="flex:1"><div class="subtext" style="margin-bottom:4px">左圖週期</div>${renderTfSel("setLeftTf", curLeft)}</div>
            <div style="flex:1"><div class="subtext" style="margin-bottom:4px">右圖週期</div>${renderTfSel("setRightTf", curRight)}</div>
          </div>
          <div class="setting-label" style="margin-top:4px">顯示時區（自動處理美股夏令／冬令時間）</div>
          <select id="setTimezone" style="width:100%">
            <option value="Asia/Taipei" ${PREFS.timezone === "Asia/Taipei" ? "selected" : ""}>台灣時間 (Asia/Taipei，預設)</option>
            <option value="America/New_York" ${PREFS.timezone === "America/New_York" ? "selected" : ""}>美國東部時間 (America/New_York，自動 EDT/EST)</option>
            <option value="EXCHANGE" ${PREFS.timezone === "EXCHANGE" ? "selected" : ""}>交易所當地時間 (台股 TST / 美股 ET)</option>
            <option value="UTC" ${PREFS.timezone === "UTC" ? "selected" : ""}>世界協調時間 (UTC)</option>
            <option value="LOCAL" ${PREFS.timezone === "LOCAL" ? "selected" : ""}>瀏覽器本地時間</option>
          </select>
          <div class="footnote" style="margin-top:2px">
            日線 (1D) 與週線 (1W) 永遠保留交易所交易日期；切換時區僅調整小時線／4H 與更新時間顯示，絕不改變 K 棒內容或技術指標。
          </div>
        </div>

        <div class="setting-section">
          <div class="setting-label">均線設定（不影響底層 RS 排名計算）</div>
          <div class="segmented" style="width:100%">
            <button class="seg-btn ${PREFS.maPreset === "system" ? "active" : ""}" style="flex:1" data-set-mapreset="system">30/45/60</button>
            <button class="seg-btn ${PREFS.maPreset === "mr_classic" ? "active" : ""}" style="flex:1" data-set-mapreset="mr_classic">20/50/200</button>
            <button class="seg-btn ${PREFS.maPreset === "custom" ? "active" : ""}" style="flex:1" data-set-mapreset="custom">自訂</button>
          </div>
          <div class="ctrl-row">
            <span class="subtext">計算方式：</span>
            <div class="segmented">
              <button class="seg-btn ${PREFS.maType === "SMA" ? "active" : ""}" data-set-matype="SMA">SMA</button>
              <button class="seg-btn ${PREFS.maType === "EMA" ? "active" : ""}" data-set-matype="EMA">EMA</button>
            </div>
          </div>
          ${PREFS.maPreset !== "mr_classic" ? `
            <div class="ctrl-row" style="gap:12px">
              ${[0, 1, 2].map((idx) => `
                <label class="ctrl-row" style="gap:5px;cursor:pointer">
                  <input type="checkbox" data-set-mavis="${idx}" ${PREFS.maVisible[idx] ? "checked" : ""}/>
                  ${PREFS.maPreset === "custom"
                    ? `<input type="number" min="2" max="300" value="${PREFS.maPeriods[idx]}" data-set-maper="${idx}" style="width:62px;padding:4px 6px"/>`
                    : `<span class="mono">MA${[30, 45, 60][idx]}</span>`}
                </label>`).join("")}
            </div>` : `<div class="subtext">日線／週線顯示 MA20 / MA50 / MA200；小時線／4H 顯示 MA20 / MA60。</div>`}
        </div>

        <div class="setting-section">
          <div class="setting-label">成交量與操作說明</div>
          <label class="setting-check"><span>顯示底部成交量柱狀圖</span><input type="checkbox" id="setShowVol" ${PREFS.showVolume ? "checked" : ""}/></label>
          <label class="setting-check"><span>顯示成交量均線 (Vol MA)</span><input type="checkbox" id="setShowVolMA" ${PREFS.showVolMA ? "checked" : ""}/></label>
          <label class="setting-check"><span>啟用突兀量 K 棒標記</span><input type="checkbox" id="setShowSuddenVol" ${PREFS.showSuddenVol ? "checked" : ""}/></label>
          <div class="ctrl-row" style="gap:12px">
            <label style="flex:1"><div class="subtext">突兀量 1 倍數</div><input type="number" id="setMult1" min="1.1" max="20" step="0.1" value="${PREFS.mult1}" style="width:100%"/></label>
            <label style="flex:1"><div class="subtext">突兀量 2 倍數</div><input type="number" id="setMult2" min="1.5" max="50" step="0.5" value="${PREFS.mult2}" style="width:100%"/></label>
          </div>
          <div class="footnote">比照 RS 掃圖網，以本根成交量 ÷ 前一根成交量計算。第二級優先，深色為綠／淡紫，米黃為橘／紅。K 線金色標籤顯示以收盤價 × 成交量估算的單根成交額及其均線；圖卡顯示資料庫最新日成交額。</div>
          <div class="footnote">
            • 雙擊任一張 K 線或點 <strong>🔍</strong> 可放大至燈箱（支援鍵盤 <code>←</code> / <code>→</code> 切股與滾輪縮放）。<br>
            • 按住滑鼠左鍵可左右拖曳歷史 K 棒；圖牆上按住 <code>Ctrl + 滾輪</code> 可調整縮放密度。<br>
            • 所有設定自動儲存於瀏覽器（與原 RS 掃圖網完全獨立）。
          </div>
        </div>
      </div>`;

    openModal("圖表、週期、時區與版面設定", body);

    const bindRefresh = () => {
      savePrefs();
      openChartSettingsModal();
      if (STATE.view === "rs" || STATE.market === "crypto" || STATE.expandedSector || STATE.view === "industry") render();
      else updateHeaderUI();
    };

    const mb = document.getElementById("modalBody");
    mb.querySelectorAll("[data-set-ctheme]").forEach((b) => b.addEventListener("click", () => { PREFS.chartTheme = b.dataset.setCtheme; bindRefresh(); }));
    mb.querySelectorAll("[data-set-cols]").forEach((b) => b.addEventListener("click", () => { PREFS.cardsPerRow = Number(b.dataset.setCols); bindRefresh(); }));
    mb.querySelectorAll("[data-set-ch]").forEach((b) => b.addEventListener("click", () => { PREFS.chartHeight = b.dataset.setCh; bindRefresh(); }));
    mb.querySelectorAll("[data-set-arr]").forEach((b) => b.addEventListener("click", () => { PREFS.chartArrange = b.dataset.setArr; bindRefresh(); }));
    mb.querySelectorAll("[data-set-bars]").forEach((b) => b.addEventListener("click", () => { PREFS.visibleBars = Number(b.dataset.setBars); bindRefresh(); }));
    mb.querySelectorAll("[data-set-mapreset]").forEach((b) => b.addEventListener("click", () => { PREFS.maPreset = b.dataset.setMapreset; bindRefresh(); }));
    mb.querySelectorAll("[data-set-matype]").forEach((b) => b.addEventListener("click", () => { PREFS.maType = b.dataset.setMatype; bindRefresh(); }));
    mb.querySelector("#setLeftTf")?.addEventListener("change", (e) => {
      if (isCrypto) PREFS.cryptoLeftTf = e.target.value; else PREFS.leftTf = e.target.value;
      bindRefresh();
    });
    mb.querySelector("#setRightTf")?.addEventListener("change", (e) => {
      if (isCrypto) PREFS.cryptoRightTf = e.target.value; else PREFS.rightTf = e.target.value;
      bindRefresh();
    });
    mb.querySelector("#setTimezone")?.addEventListener("change", (e) => { PREFS.timezone = e.target.value; bindRefresh(); });
    mb.querySelector("#setShowVol")?.addEventListener("change", (e) => { PREFS.showVolume = e.target.checked; bindRefresh(); });
    mb.querySelector("#setShowVolMA")?.addEventListener("change", (e) => { PREFS.showVolMA = e.target.checked; bindRefresh(); });
    mb.querySelector("#setShowSuddenVol")?.addEventListener("change", (e) => { PREFS.showSuddenVol = e.target.checked; bindRefresh(); });
    for (const id of ["setMult1", "setMult2"]) {
      mb.querySelector("#" + id)?.addEventListener("change", (e) => {
        const mult1 = Number(mb.querySelector("#setMult1").value);
        const mult2 = Number(mb.querySelector("#setMult2").value);
        if (mult1 >= 1.1 && mult1 <= 20 && mult2 >= 1.5 && mult2 <= 50 && mult2 > mult1) {
          PREFS.mult1 = mult1;
          PREFS.mult2 = mult2;
          bindRefresh();
        } else {
          e.target.value = id === "setMult1" ? PREFS.mult1 : PREFS.mult2;
          e.target.setCustomValidity("倍數須在允許範圍，且第二級大於第一級");
          e.target.reportValidity();
          e.target.setCustomValidity("");
        }
      });
    }
    mb.querySelectorAll("[data-set-mavis]").forEach((el) => el.addEventListener("change", () => {
      PREFS.maVisible[Number(el.dataset.setMavis)] = el.checked;
      bindRefresh();
    }));
    mb.querySelectorAll("[data-set-maper]").forEach((el) => el.addEventListener("change", () => {
      const v = Math.max(2, Math.min(300, Number(el.value) || 30));
      PREFS.maPeriods[Number(el.dataset.setMaper)] = v;
      savePrefs();
      window.MRCharts.redrawAllCanvases(PREFS);
    }));
  }

  function openIntegrityModal() {
    const m = STATE.manifest;
    if (!m) return;

    const freshLabels = {
      twse_tpex_daily: "上市櫃日行情",
      t86_institutional: "三大法人",
      yahoo_daily_1d: "日線行情",
      tpex_industry_chain: "櫃買產業價值鏈",
      nasdaq_nyse_directory: "美股交易所母表",
      us_thematic_etfs: "18 檔主題 ETF 持股",
      unified_taxonomy: "共用概念資料庫",
    };

    const rows = ["tw", "us", "crypto", "global"]
      .map((k) => {
        const info = m.markets[k];
        if (!info) return "";
        const label = k === "tw"
          ? "台股全市場（上市＋上櫃普通股）"
          : k === "us"
          ? "美股全市場（NYSE / NASDAQ / AMEX 普通股）"
          : k === "crypto"
          ? "加密全市場（Binance USDT 永續合約 · crypto_rs_v3.0）"
          : "全球跨資產";
        const tzFmt = window.MRCharts.formatDateTimeInTZ(info.updated_at_utc, PREFS.timezone, k === "global" ? "us" : k);
        const dh = info.data_health || info.integrity?.data_health || null;
        const c3d = info.coverage_3d || info.integrity?.coverage_3d || null;

        let healthGridHtml = "";
        if (dh && k !== "global") {
          const sf = dh.source_freshness || {};
          const freshBadges = Object.entries(sf)
            .filter(([, v]) => v)
            .map(([sk, sv]) => `<span><strong>${esc(freshLabels[sk] || sk)}：</strong><span class="mono">${esc(sv)}</span></span>`)
            .join("");
          healthGridHtml = `
            <div class="health-kpi-grid">
              <div class="health-kpi-box">
                <div class="health-kpi-lbl">官方母體 / 普通股</div>
                <div class="health-kpi-val num">${(dh.official_eligible_count || 0).toLocaleString()}</div>
                <div class="health-kpi-sub num">原始掛牌 ${(dh.official_raw_count || dh.official_eligible_count || 0).toLocaleString()}</div>
              </div>
              <div class="health-kpi-box">
                <div class="health-kpi-lbl">日線 RS 有效 / 完整率</div>
                <div class="health-kpi-val num pos">${dh.price_completeness_pct}%</div>
                <div class="health-kpi-sub num">${(dh.rs_valid_count || 0).toLocaleString()} 檔（新上市 ${dh.new_listing_count || 0}｜停牌 ${dh.suspended_or_stale_count || 0}｜失敗 ${dh.download_failed_count || 0}）</div>
              </div>
              <div class="health-kpi-box">
                <div class="health-kpi-lbl">1H K 線涵蓋率</div>
                <div class="health-kpi-val num gold">RS≥80: ${dh.h1_rs80_pct}%</div>
                <div class="health-kpi-sub num">全體 ${dh.h1_coverage_pct}%（${(dh.h1_count || 0).toLocaleString()} 檔）</div>
              </div>
              <div class="health-kpi-box">
                <div class="health-kpi-lbl">次產業 / 概念涵蓋率</div>
                <div class="health-kpi-val num">${dh.l2_real_coverage_pct}% / ${dh.l3_concept_coverage_pct}%</div>
                <div class="health-kpi-sub num">L2 ${(dh.l2_real_count || 0).toLocaleString()}｜L3 ${(dh.l3_tagged_count || 0).toLocaleString()} 檔</div>
              </div>
              <div class="health-kpi-box">
                <div class="health-kpi-lbl">RS≥80 未分類個股</div>
                <div class="health-kpi-val num ${(dh.rs80_untagged_count || 0) > 0 ? "gold" : "pos"}">${dh.rs80_untagged_count || 0}</div>
                <div class="health-kpi-sub num">RS≥80 共 ${dh.rs80_total || 0} 檔 · ${dh.concepts_total || 0} 概念</div>
              </div>
            </div>
            ${freshBadges ? `<div class="freshness-strip">${freshBadges}</div>` : ""}`;
        } else if (c3d && c3d.universe_coverage) {
          healthGridHtml = `
            <div class="cov3d-grid" style="padding:12px 14px 2px">
              <div class="cov3d-box"><div class="cov3d-lbl">市場涵蓋率</div><div class="cov3d-val num pos">${c3d.universe_coverage.pct}%</div><div class="cov3d-sub num">${c3d.universe_coverage.count} / ${c3d.universe_coverage.official_eligible}</div></div>
              <div class="cov3d-box"><div class="cov3d-lbl">日線完整率</div><div class="cov3d-val num">${c3d.price_completeness.pct}%</div><div class="cov3d-sub num">${c3d.price_completeness.succeeded} 檔有效</div></div>
              <div class="cov3d-box"><div class="cov3d-lbl">1H 涵蓋率</div><div class="cov3d-val num gold">RS≥80: ${c3d.h1_coverage.rs80_pct}%</div><div class="cov3d-sub num">全體 ${c3d.h1_coverage.pct}%</div></div>
            </div>`;
        }

        const checks = (info.integrity?.checks || [])
          .map(
            (c) => `<tr>
              <td class="left">${esc(c.label)}</td>
              <td class="mono">${esc(c.value)}</td>
              <td class="center"><span class="tag ${c.status === "PASS" ? "lead" : "weak"}">${c.status}</span></td>
            </tr>`
          )
          .join("");
        return `
          <div class="panel">
            <div class="panel-head">
              <div class="panel-title">
                <span class="dot ${(info.integrity_status || "PASS").toLowerCase()}"></span>
                ${label}
                <span class="tag">收盤基準 ${esc(info.as_of_date)}</span>
              </div>
              <span class="subtext mono">更新：${esc(tzFmt)} (${window.MRCharts.tzShortLabel(PREFS.timezone, k === "global" ? "us" : k)})</span>
            </div>
            ${healthGridHtml}
            <div class="table-wrap">
              <table class="fin-table">
                <thead><tr><th class="left">檢查項目</th><th>實測值</th><th class="center">狀態</th></tr></thead>
                <tbody>${checks}</tbody>
              </table>
            </div>
          </div>`;
      })
      .join("");

    // Favorites -> Backend 1H P1 priority sync helper
    const twFavs = [...STATE.watchlist].filter((x) => x.startsWith("tw:")).map((x) => x.slice(3)).sort();
    const usFavs = [...STATE.watchlist].filter((x) => x.startsWith("us:")).map((x) => x.slice(3)).sort();
    const favSyncHtml = `
      <div class="panel" style="margin-top:10px">
        <div class="panel-head">
          <div class="panel-title">收藏個股 1H 優先抓取同步</div>
          <div class="ctrl-row">
            <button class="btn sm primary" id="copyWatchlistPriorityBtn">複製收藏清單</button>
            <a class="btn sm" href="https://github.com/wyverner2005/market-radar/edit/main/taxonomy/watchlist_priority.json" target="_blank" rel="noopener">開啟 GitHub 同步 ↗</a>
          </div>
        </div>
        <div class="panel-body" style="font-size:13px;color:var(--text-2);line-height:1.6">
          目前瀏覽器已收藏台股 <strong>${twFavs.length}</strong> 檔、美股 <strong>${usFavs.length}</strong> 檔。由於收藏存於本機瀏覽器，若希望每日盤後排程優先補齊收藏股的 1H 分時 K 線，可點「複製收藏清單」後貼至優先清單即可生效。
        </div>
      </div>`;

    openModal(
      "資料健康度與更新狀態",
      `${rows}${favSyncHtml}
       <div class="footnote">
         <strong>口徑與品質說明：</strong><br>
         • 全市場日線 RS 皆以完整上市櫃／美股普通股母體計算，流動性與市值僅作為前端檢視篩選，不影響底層相對強度排名。<br>
         • 概念族群允許多重歸屬，成交額占比皆為該族群獨立占全市場比例，不可跨族群加總，亦不可直接解讀為資金淨流入；變化量單位為百分點（pp）。<br>
         • 成分股低於 5 檔之族群標記為「樣本不足」，預設不列入主要排行榜排名，避免小樣本雜訊干擾。
       </div>`
    );

    document.getElementById("copyWatchlistPriorityBtn")?.addEventListener("click", async () => {
      const payload = JSON.stringify({
        updated_at: new Date().toISOString().slice(0, 10),
        note: "Synced from browser favorites for P1 dynamic 1H priority queue",
        tw: twFavs,
        us: usFavs,
      }, null, 2);
      try {
        await navigator.clipboard.writeText(payload);
        const btn = document.getElementById("copyWatchlistPriorityBtn");
        if (btn) btn.textContent = "✓ 已複製收藏 JSON";
      } catch (_) {
        prompt("請複製以下收藏清單內容：", payload);
      }
    });
  }

  // =========================================================================
  // View 1: Redesigned Homepage (4 Clear Zones — Market Overview -> Spotlight -> Activity -> Rotation)
  // =========================================================================
  async function renderHomepage(root) {
    const md = currentMarketData();
    if (!md) return;

    const bh = md.breadth_history || [];
    const lastB = bh[bh.length - 1] || {};
    const prevB = bh[bh.length - 2] || lastB;
    const bh20 = bh.slice(-20);
    const off = md.official_market || {};
    const isTW = STATE.market === "tw";

    // Zone 1 stats
    const advPctCore = Number(((100 * (lastB.adv || 0)) / Math.max(1, lastB.total || 1)).toFixed(1));
    const prevAdvPctCore = Number(((100 * (prevB.adv || 0)) / Math.max(1, prevB.total || 1)).toFixed(1));
    const advPctDisplay = isTW && off.adv_pct != null ? off.adv_pct : advPctCore;
    const advDelta = Number((advPctCore - prevAdvPctCore).toFixed(1));
    const gt20Delta = Number(((lastB.gt20_pct || 0) - (prevB.gt20_pct || 0)).toFixed(1));
    const gt50Delta = Number(((lastB.gt50_pct || 0) - (prevB.gt50_pct || 0)).toFixed(1));
    const advCnt = isTW && off.advancing != null ? off.advancing : (lastB.adv || 0);
    const decCnt = isTW && off.declining != null ? off.declining : (lastB.dec || 0);

    const advSpark = bh20.map((x) => (100 * (x.adv || 0)) / Math.max(1, x.total || 1));
    const ma20Spark = bh20.map((x) => x.gt20_pct || 0);
    const ma50Spark = bh20.map((x) => x.gt50_pct || 0);
    const adSpark = bh20.map((x) => x.ad_line || 0);

    // Zone 2 Spotlight buckets (Top 3 each, deterministic)
    const emergingList = [...md.sectors]
      .sort((a, b) => (b.rank_delta_5d || 0) - (a.rank_delta_5d || 0) || (b.rs_delta_5d || 0) - (a.rs_delta_5d || 0))
      .slice(0, 3);
    const leadingList = [...md.sectors].slice(0, 3);
    const weakeningList = [...md.sectors]
      .sort((a, b) => (a.rank_delta_5d || 0) - (b.rank_delta_5d || 0) || (a.rs_delta_5d || 0) - (b.rs_delta_5d || 0))
      .slice(0, 3);

    const sectorTopLeaders = (secName) =>
      (md.stocks || [])
        .filter((st) => st.sector === secName && st.liquid !== false)
        .sort((a, b) => b.rs - a.rs)
        .slice(0, 2);

    const renderSpotItems = (arr) =>
      arr
        .map((s, idx) => {
          const leads = sectorTopLeaders(s.name);
          const leadHtml = leads.length
            ? `<div class="spot-leaders-row">${leads
                .map(
                  (ld) =>
                    `<button type="button" class="spot-leader-pill" data-dex-stock="${STATE.market}:${esc(ld.code)}" title="開啟 ${esc(ld.code)} ${esc(ld.name)} 個股圖鑑"><span class="mono">${esc(ld.code)}</span><span>${esc(ld.name.slice(0, 6))}</span><span class="num gold">${ld.rs}</span></button>`
                )
                .join("")}</div>`
            : "";
          return `
          <div class="spot-item ${idx === 0 ? "is-first" : ""}" data-jump-sector="${esc(s.name)}">
            <div class="spot-item-top">
              <div class="spot-name-wrap">
                <span class="spot-rank-num mono">#${s.rank}</span>
                <span class="spot-name">${esc(s.name)}</span>
                ${s.etf ? `<span class="subtext mono">${esc(s.etf)}</span>` : ""}
              </div>
              ${rsBadge(Math.round(s.avg_rs), idx === 0)}
            </div>
            <div class="spot-metrics">
              <span>RS 5D: ${fmtNum(s.rs_delta_5d, 1, true)}</span>
              <span>排名 5D: ${fmtNum(s.rank_delta_5d, 0, true)}</span>
              <span>20D: ${fmtPct(s.ret_20d)}</span>
              <span>>50MA: <strong class="num">${s.gt50_pct.toFixed(0)}%</strong></span>
            </div>
            ${leadHtml}
            <div class="spot-item-top">
              <span class="subtext">上漲率 ${s.adv_pct.toFixed(0)}% · 成分 ${s.count} 檔</span>
              <span class="spot-cta">查看個股圖牆 →</span>
            </div>
          </div>`;
        })
        .join("");

    // Zone 3 Turnover Share Activity (right table prioritizes sync-up + 5D delta; left bars sorted by turnover share)
    const activitySectors = [...md.sectors].sort((a, b) => {
      const aSync = a.turnover_delta_5d > 0 && a.rs_delta_5d > 0 ? 1 : 0;
      const bSync = b.turnover_delta_5d > 0 && b.rs_delta_5d > 0 ? 1 : 0;
      return bSync - aSync || b.turnover_delta_5d - a.turnover_delta_5d;
    });
    const topShareBars = [...md.sectors].sort((a, b) => b.turnover_share - a.turnover_share).slice(0, 10);
    const maxShare = Math.max(...md.sectors.map((s) => s.turnover_share), 1);

    const hbarHtml = topShareBars
      .map((s) => {
        const syncUp = s.turnover_delta_5d > 0 && s.rs_delta_5d > 0;
        const pctW = Math.max(4, Math.round((s.turnover_share / maxShare) * 100));
        return `<div class="hbar-row" data-jump-sector="${esc(s.name)}" title="點擊查看 ${esc(s.name)} 個股圖牆">
          <span class="hbar-name">${esc(s.name)}</span>
          <div class="hbar-track"><div class="hbar-fill ${syncUp ? "sync-up" : ""}" style="width:${pctW}%"></div></div>
          <span class="num" style="text-align:right;font-weight:600">${s.turnover_share.toFixed(1)}%</span>
        </div>`;
      })
      .join("");

    const activityRows = activitySectors
      .map((s) => {
        const syncUp = s.turnover_delta_5d > 0 && s.rs_delta_5d > 0;
        return `<tr class="clickable ${syncUp ? "sync-highlight" : ""}" data-jump-sector="${esc(s.name)}">
          <td class="left"><strong>${esc(s.name)}</strong> ${syncUp ? `<span class="tag lead">量強同步</span>` : ""}</td>
          <td class="num"><strong>${s.turnover_share.toFixed(1)}%</strong></td>
          <td class="num">${fmtNum(s.turnover_delta_1d, 2, true)}%</td>
          <td class="num">${fmtNum(s.turnover_delta_5d, 2, true)}%</td>
          <td class="num">${fmtNum(s.turnover_delta_20d, 2, true)}%</td>
          <td class="num">${fmtNum(s.rs_delta_5d, 1, true)}</td>
          <td class="num">${s.gt50_pct.toFixed(0)}%</td>
        </tr>`;
      })
      .join("");

    // Zone 4 Full Sector Detail Table
    const isEq = STATE.rotWeight === "eq";
    const sortedSectors = [...md.sectors];
    const sk = STATE.rotSort.key;
    const asc = STATE.rotSort.asc;
    sortedSectors.sort((a, b) => {
      let va = a[sk], vb = b[sk];
      if (sk === "ret_1d" && isEq) { va = a.ret_1d_eq; vb = b.ret_1d_eq; }
      if (sk === "ret_5d" && isEq) { va = a.ret_5d_eq; vb = b.ret_5d_eq; }
      if (sk === "ret_20d" && isEq) { va = a.ret_20d_eq; vb = b.ret_20d_eq; }
      if (sk === "ret_60d" && isEq) { va = a.ret_60d_eq; vb = b.ret_60d_eq; }
      if (sk === "inst_total_b") { va = a.official?.inst_total_b ?? -9999; vb = b.official?.inst_total_b ?? -9999; }
      if (typeof va === "string") return asc ? va.localeCompare(vb) : vb.localeCompare(va);
      return asc ? (va ?? 0) - (vb ?? 0) : (vb ?? 0) - (va ?? 0);
    });

    const th = (key, label, align = "") =>
      `<th class="${align} ${sk === key ? "sorted" : ""}" data-rotsort="${key}">${label}${sk === key ? (asc ? " ▲" : " ▼") : ""}</th>`;

    const secTableRows = sortedSectors
      .map((s) => {
        const r1 = isEq ? s.ret_1d_eq : s.ret_1d;
        const r5 = isEq ? s.ret_5d_eq : s.ret_5d;
        const r20 = isEq ? s.ret_20d_eq : s.ret_20d;
        const r60 = isEq ? s.ret_60d_eq : s.ret_60d;
        const isOpen = STATE.expandedSector === s.name;
        return `
          <tr class="clickable ${isOpen ? "selected-row" : ""}" data-expand-sector="${esc(s.name)}">
            <td class="num center">${s.rank}</td>
            <td class="left"><strong>${esc(s.name)}</strong> <span class="subtext">(${s.count})</span></td>
            <td class="center">${stateTag(s.migration_state)}</td>
            <td><span class="heat-cell" style="${heatBg(r1, 2.5)}">${fmtPct(r1)}</span></td>
            <td><span class="heat-cell" style="${heatBg(r5, 5)}">${fmtPct(r5)}</span></td>
            <td><span class="heat-cell" style="${heatBg(r20, 10)}">${fmtPct(r20)}</span></td>
            <td><span class="heat-cell" style="${heatBg(r60, 18)}">${fmtPct(r60)}</span></td>
            <td class="num">${rsBadge(Math.round(s.avg_rs))} <span class="subtext">${fmtNum(s.rs_delta_5d, 1, true)}</span></td>
            <td class="num">${s.turnover_share.toFixed(1)}% <span class="subtext">${fmtNum(s.turnover_delta_5d, 1, true)}</span></td>
            <td class="num">${s.rvol.toFixed(2)}x</td>
            <td class="num">${s.adv_pct.toFixed(0)}%</td>
            <td class="num">${s.gt50_pct.toFixed(0)}%</td>
            ${isTW ? `<td class="num">${s.official ? fmtNum(s.official.inst_total_b, 1, true) + "億" : "—"}</td>` : ""}
          </tr>
          ${isOpen ? `<tr><td colspan="${isTW ? 13 : 12}" style="padding:0"><div class="drilldown-box" id="sectorDrilldown"></div></td></tr>` : ""}`;
      })
      .join("");

    const vizControls =
      STATE.rotViz === "race" ? "" : STATE.rotViz === "migration"
        ? `<div class="ctrl-row">
             <div class="segmented">
               ${[5, 10, 20, 60].map((d) => `<button class="seg-btn ${STATE.migDays === d ? "active" : ""}" data-migdays="${d}">${d}D</button>`).join("")}
             </div>
             <button class="btn sm" id="migResetBtn">恢復預設</button>
             <button class="btn sm" id="migAllBtn">全部顯示</button>
             <button class="btn sm" id="migClearBtn">全部清除</button>
           </div>`
        : STATE.rotViz === "matrix"
        ? `<div class="ctrl-row">
             <select id="matrixMetricSel">
               <option value="ret_1d" ${STATE.matrixMetric === "ret_1d" ? "selected" : ""}>每日漲跌幅 (%)</option>
               <option value="rank" ${STATE.matrixMetric === "rank" ? "selected" : ""}>板塊排名 (#1最強)</option>
               <option value="avg_rs" ${STATE.matrixMetric === "avg_rs" ? "selected" : ""}>板塊相對強度 (RS)</option>
               <option value="turnover_delta_5d" ${STATE.matrixMetric === "turnover_delta_5d" ? "selected" : ""}>成交額占比 5D 變化</option>
             </select>
             <div class="segmented">
               ${[15, 25, 40].map((d) => `<button class="seg-btn ${STATE.matrixDays === d ? "active" : ""}" data-matdays="${d}">${d}日</button>`).join("")}
             </div>
           </div>`
        : `<div class="ctrl-row">
             <div class="segmented">
               ${[5, 10, 15].map((d) => `<button class="seg-btn ${STATE.rrgTrail === d ? "active" : ""}" data-rrgtrail="${d}">軌跡 ${d}D</button>`).join("")}
             </div>
             <div class="segmented">
               <button class="seg-btn ${STATE.rotWeight === "vw" ? "active" : ""}" data-rotweight="vw">市值/ETF</button>
               <button class="seg-btn ${STATE.rotWeight === "eq" ? "active" : ""}" data-rotweight="eq">等權重</button>
             </div>
           </div>`;

    // Today's Strong Stocks (Top 8 liquid RS leaders for current market)
    const strongStocks = [...(md.stocks || [])]
      .filter((s) => s.liquid !== false)
      .sort((a, b) => b.rs - a.rs || (b.rs_d5 || 0) - (a.rs_d5 || 0))
      .slice(0, 8);
    const strongStocksHtml = strongStocks
      .map(
        (s) => `
        <button type="button" class="strong-stock-card" data-dex-stock="${STATE.market}:${esc(s.code)}" title="開啟 ${esc(s.code)} ${esc(s.name)} Stock Dex 個股圖鑑">
          <div class="strong-stock-top">
            <div class="strong-stock-id">
              <span class="mono" style="font-weight:700;color:var(--accent)">${esc(s.code)}</span>
              <span class="strong-stock-name">${esc(s.name)}</span>
            </div>
            ${rsBadge(s.rs)}
          </div>
          <div class="strong-stock-meta">
            <span>${esc(s.sector)}${s.sub_industry ? ` · ${esc(s.sub_industry.slice(0, 8))}` : ""}</span>
            <span class="num">5DΔ ${fmtNum(s.rs_d5, 0, true)}</span>
          </div>
          <div class="strong-stock-meta">
            <span class="num">${s.price.toFixed(2)} ${fmtPct(s.ret_1d)}</span>
            <span class="subtext">20D ${fmtPct(s.ret_20d)}</span>
          </div>
        </button>`
      )
      .join("");

    root.innerHTML = `
      <!-- Zone 0: Stock Dex Global Search Entry -->
      <section class="section-block sdx-home-section">
        <div id="sdxHomeSearchRoot"></div>
      </section>

      <!-- Zone 1: Today's Sector Spotlight (Hero Area) -->
      <section class="section-block">
        <div class="section-head">
          <h1 class="section-title">今日板塊焦點 <span class="section-desc">${isTW ? "台灣市場" : "美國市場"} · 收盤基準 ${esc(md.as_of_date)} · 點板塊進圖牆、點個股開圖鑑</span></h1>
        </div>
        <div class="spotlight-grid">
          <div class="spot-card spot-accent-emerge">
            <div class="spot-card-head">
              <div class="spot-card-title"><span>加速轉強</span><span class="spot-card-en">Emerging</span></div>
              <span class="tag emerge">近 5 日排名推進最快</span>
            </div>
            <div class="spot-list">${renderSpotItems(emergingList)}</div>
          </div>

          <div class="spot-card spot-accent-lead">
            <div class="spot-card-head">
              <div class="spot-card-title"><span>持續領先</span><span class="spot-card-en">Leading</span></div>
              <span class="tag lead">板塊 RS 前三名</span>
            </div>
            <div class="spot-list">${renderSpotItems(leadingList)}</div>
          </div>

          <div class="spot-card spot-accent-weak">
            <div class="spot-card-head">
              <div class="spot-card-title"><span>明顯轉弱</span><span class="spot-card-en">Weakening</span></div>
              <span class="tag weak">近 5 日排名退步最多</span>
            </div>
            <div class="spot-list">${renderSpotItems(weakeningList)}</div>
          </div>
        </div>
      </section>

      <!-- Zone 2: Sector Rotation (Moved directly below Today's Sector Spotlight) -->
      <section class="section-block">
        <div class="section-head">
          <h2 class="section-title">板塊輪動 <span class="section-desc">拖曳時間軸，探索板塊相對強弱</span></h2>
        </div>
        <div class="panel">
          <div class="panel-head">
            <div class="segmented">
              <button class="seg-btn ${STATE.rotViz === "race" ? "active" : ""}" data-rotviz="race">動態排名</button>
              <button class="seg-btn ${STATE.rotViz === "migration" ? "active" : ""}" data-rotviz="migration">排名遷移</button>
              <button class="seg-btn ${STATE.rotViz === "matrix" ? "active" : ""}" data-rotviz="matrix">歷史熱力</button>
              <button class="seg-btn ${STATE.rotViz === "rrg" ? "active" : ""}" data-rotviz="rrg">四象限</button>
            </div>
            ${vizControls}
          </div>
          <div class="panel-body">
            ${STATE.rotViz === "migration" ? `<div class="legend-pills" id="migLegend"></div>` : ""}
            <div class="viz-box" id="rotVizBox"></div>
          </div>
        </div>

        <div class="panel">
          <div class="panel-head">
            <div class="panel-title">板塊強弱明細表 <span class="panel-sub">點擊任一列原地展開個股圖牆</span></div>
            <div class="segmented">
              <button class="seg-btn ${!isEq ? "active" : ""}" data-rotweight="vw">${isTW ? "成交加權" : "ETF 加權"}</button>
              <button class="seg-btn ${isEq ? "active" : ""}" data-rotweight="eq">等權重</button>
            </div>
          </div>
          <div class="table-wrap sector-table-wrap">
            <table class="fin-table">
              <thead>
                <tr>
                  ${th("rank", "#", "center")}
                  ${th("name", "板塊", "left")}
                  <th class="center">輪動狀態</th>
                  ${th("ret_1d", "1D")}
                  ${th("ret_5d", "5D")}
                  ${th("ret_20d", "20D")}
                  ${th("ret_60d", "60D")}
                  ${th("avg_rs", "板塊RS / 5DΔ")}
                  ${th("turnover_share", "成交占比 / 5DΔ")}
                  ${th("rvol", "RVOL")}
                  ${th("adv_pct", "上漲%")}
                  ${th("gt50_pct", ">50MA")}
                  ${isTW ? th("inst_total_b", "三大法人") : ""}
                </tr>
              </thead>
              <tbody>${secTableRows}</tbody>
            </table>
          </div>
        </div>
      </section>

      <!-- Zone 3: Today's Strong Stocks -->
      <section class="section-block">
        <div class="section-head">
          <h2 class="section-title">今日強勢個股 <span class="section-desc">流動性母體 RS 領先標的 · 點擊開啟 Stock Dex 個股圖鑑</span></h2>
          <button type="button" class="btn sm primary" id="homeGoRsWallBtn">全市場 RS 排名與圖牆 →</button>
        </div>
        <div class="strong-stocks-grid">${strongStocksHtml}</div>
      </section>

      <!-- Zone 4: Market Overview -->
      <section class="section-block">
        <div class="section-head">
          <h2 class="section-title">市場環境 <span class="section-desc">${isTW
            ? `上市櫃全市場普通股 ${md.universe_count} 檔（流動性 ${md.liquid_count || "—"} 檔 · ${md.sectors.length} 板塊 · ${(md.concept_index || []).length} 概念族群）`
            : `美股全市場普通股 ${md.universe_count} 檔（流動性 ${md.liquid_count || "—"} 檔 · GICS 11 板塊 · ${(md.concept_index || []).length} 概念族群）`}</span></h2>
        </div>
        <div class="overview-4grid">
          <div class="stat-card">
            <div class="stat-label-row">
              <span>市場上漲比例</span>
              ${isTW && off.adv_pct != null
                ? `<span class="stat-delta subtext num">全體 ${advPctCore}%</span>`
                : `<span class="stat-delta ${advDelta >= 0 ? "pos" : "neg"} num">${advDelta >= 0 ? "+" : ""}${advDelta}%</span>`}
            </div>
            <div class="stat-main-row">
              <span class="stat-hero-num num">${advPctDisplay.toFixed(1)}%</span>
              ${window.MRCharts.sparklineSVG(advSpark, advDelta >= 0 ? "var(--pos)" : "var(--neg)")}
            </div>
            <div class="stat-foot">
              <span>${isTW ? "TWSE+TPEx 全市場" : `NYSE/NASDAQ/AMEX (${md.universe_count} 檔)`}</span>
              <span>近 20 日趨勢</span>
            </div>
          </div>

          <div class="stat-card">
            <div class="stat-label-row">
              <span>站上 MA20 比例</span>
              <span class="stat-delta ${gt20Delta >= 0 ? "pos" : "neg"} num">${gt20Delta >= 0 ? "+" : ""}${gt20Delta}%</span>
            </div>
            <div class="stat-main-row">
              <span class="stat-hero-num num">${(lastB.gt20_pct || 0).toFixed(1)}%</span>
              ${window.MRCharts.sparklineSVG(ma20Spark, gt20Delta >= 0 ? "var(--pos)" : "var(--neg)")}
            </div>
            <div class="stat-foot">
              <span>短線動能參與度</span>
              <span>全市場 ${md.universe_count} 檔</span>
            </div>
          </div>

          <div class="stat-card">
            <div class="stat-label-row">
              <span>站上 MA50 比例</span>
              <span class="stat-delta ${gt50Delta >= 0 ? "pos" : "neg"} num">${gt50Delta >= 0 ? "+" : ""}${gt50Delta}%</span>
            </div>
            <div class="stat-main-row">
              <span class="stat-hero-num num">${(lastB.gt50_pct || 0).toFixed(1)}%</span>
              ${window.MRCharts.sparklineSVG(ma50Spark, gt50Delta >= 0 ? "var(--pos)" : "var(--neg)")}
            </div>
            <div class="stat-foot">
              <span>中期趨勢健康度</span>
              <span>站上 200MA ${(lastB.gt200_pct || 0).toFixed(0)}%</span>
            </div>
          </div>

          <div class="stat-card">
            <div class="stat-label-row">
              <span>上漲 ／ 下跌家數</span>
              <span class="stat-delta num">RS≥90: <strong class="gold">${lastB.rs90_count || 0}</strong></span>
            </div>
            <div class="stat-main-row">
              <span class="stat-hero-num num"><span class="pos">${advCnt}</span> <span class="muted" style="font-size:22px">/</span> <span class="neg">${decCnt}</span></span>
              ${window.MRCharts.sparklineSVG(adSpark, "var(--accent)")}
            </div>
            <div class="stat-foot">
              <span>${isTW && off.total_stocks ? `全市場 ${off.total_stocks} 檔` : `全市場 ${md.universe_count} 檔`}</span>
              <span>52W 新高 ${lastB.nh52 || 0}</span>
            </div>
          </div>
        </div>
      </section>

      <!-- Zone 5: Turnover Share Activity -->
      <section class="section-block">
        <div class="section-head">
          <h2 class="section-title">成交額占比變化 <span class="section-desc">觀察市場交易活動轉移；綠標代表成交占比擴大且 RS 同步轉強（非淨流入）</span></h2>
        </div>
        <div class="panel">
          <div class="panel-body activity-split">
            <div>
              <div class="subtext" style="margin-bottom:10px;font-weight:600">成交額占比分布（Top 10）</div>
              <div class="hbar-list">${hbarHtml}</div>
            </div>
            <div class="table-wrap">
              <table class="fin-table">
                <thead>
                  <tr>
                    <th class="left">板塊</th>
                    <th>成交占比</th>
                    <th>1D 變化</th>
                    <th>5D 變化</th>
                    <th>20D 變化</th>
                    <th>RS 5DΔ</th>
                    <th>>50MA</th>
                  </tr>
                </thead>
                <tbody>${activityRows}</tbody>
              </table>
            </div>
          </div>
        </div>
      </section>`;

    window.StockDex?.renderHomeSearch(document.getElementById("sdxHomeSearchRoot"));
    document.getElementById("homeGoRsWallBtn")?.addEventListener("click", () => {
      STATE.view = "rs";
      render();
      window.scrollTo({ top: 0, behavior: "smooth" });
    });

    // Bind Zone 2 & Zone 3 click -> jump straight to filtered RS Chart Wall
    root.querySelectorAll("[data-jump-sector]").forEach((el) =>
      el.addEventListener("click", () => jumpToSectorWall(el.dataset.jumpSector))
    );

    // Bind Zone 4 controls
    root.querySelectorAll("[data-rotviz]").forEach((b) => b.addEventListener("click", () => { STATE.rotViz = b.dataset.rotviz; render(); }));
    root.querySelectorAll("[data-rotweight]").forEach((b) => b.addEventListener("click", () => { STATE.rotWeight = b.dataset.rotweight; render(); }));
    root.querySelectorAll("[data-migdays]").forEach((b) => b.addEventListener("click", () => { STATE.migDays = Number(b.dataset.migdays); render(); }));
    root.querySelectorAll("[data-matdays]").forEach((b) => b.addEventListener("click", () => { STATE.matrixDays = Number(b.dataset.matdays); render(); }));
    root.querySelectorAll("[data-rrgtrail]").forEach((b) => b.addEventListener("click", () => { STATE.rrgTrail = Number(b.dataset.rrgtrail); render(); }));
    document.getElementById("matrixMetricSel")?.addEventListener("change", (e) => { STATE.matrixMetric = e.target.value; render(); });

    document.getElementById("migResetBtn")?.addEventListener("click", () => {
      STATE.migSelected = defaultMigrationSectors(md);
      renderMigrationWidget(document.getElementById("rotVizBox"), md);
    });
    document.getElementById("migAllBtn")?.addEventListener("click", () => {
      STATE.migSelected = new Set(md.matrix.sectors || []);
      renderMigrationWidget(document.getElementById("rotVizBox"), md);
    });
    document.getElementById("migClearBtn")?.addEventListener("click", () => {
      STATE.migSelected = new Set();
      renderMigrationWidget(document.getElementById("rotVizBox"), md);
    });

    root.querySelectorAll("[data-rotsort]").forEach((h) =>
      h.addEventListener("click", () => {
        const k = h.dataset.rotsort;
        if (STATE.rotSort.key === k) STATE.rotSort.asc = !STATE.rotSort.asc;
        else { STATE.rotSort.key = k; STATE.rotSort.asc = k === "rank" || k === "name"; }
        render();
      })
    );

    root.querySelectorAll("[data-expand-sector]").forEach((tr) =>
      tr.addEventListener("click", () => {
        const sec = tr.dataset.expandSector;
        STATE.expandedSector = STATE.expandedSector === sec ? null : sec;
        STATE.expandedSubFilter = "ALL";
        render();
      })
    );

    // Draw Zone 4 top visualization
    const vizBox = document.getElementById("rotVizBox");
    if (STATE.rotViz === "race") {
      window.MarketRadarV3.mount(vizBox, md, jumpToSectorWall);
    } else if (STATE.rotViz === "migration") {
      if (STATE.migInitializedFor !== STATE.market) {
        STATE.migSelected = defaultMigrationSectors(md);
        STATE.migInitializedFor = STATE.market;
      }
      renderMigrationWidget(vizBox, md);
    } else if (STATE.rotViz === "matrix") {
      renderHeatmapMatrix(vizBox, md);
    } else {
      window.MRCharts.renderRRGSVG(vizBox, md.sectors, {
        trailLen: STATE.rrgTrail,
        weighting: STATE.rotWeight,
        onSelectSector: (sec) => jumpToSectorWall(sec),
      });
    }

    if (STATE.expandedSector) {
      await renderSectorDrilldown(document.getElementById("sectorDrilldown"), md, STATE.expandedSector);
    }
  }

  function renderMigrationWidget(vizBox, md) {
    const allSecs = md.matrix.sectors || [];
    const legEl = document.getElementById("migLegend");
    if (legEl) {
      const wasOpen = legEl.querySelector("details")?.open;
      const compact = allSecs.filter(n=>STATE.migSelected.has(n)).map(n=>`<span><i class="legend-swatch" style="background:${window.MRCharts.PALETTE[allSecs.indexOf(n)%window.MRCharts.PALETTE.length]}"></i>${esc(n)}</span>`).join("");
      legEl.innerHTML = `<div class="mr3-selected">${compact}</div><details class="mr3-mig-filter" ${wasOpen?"open":""}><summary>篩選板塊（已選 ${STATE.migSelected.size}）</summary><div class="legend-pills">` + allSecs
        .map((sec, i) => {
          const on = STATE.migSelected.has(sec);
          const col = window.MRCharts.PALETTE[i % window.MRCharts.PALETTE.length];
          return `<button class="legend-pill ${on ? "active" : ""}" data-migsec="${esc(sec)}">
            <span class="legend-swatch" style="background:${on ? col : "var(--border-strong)"}"></span>
            ${esc(sec)}
          </button>`;
        })
        .join("") + "</div></details>";
      legEl.querySelectorAll("[data-migsec]").forEach((btn) => {
        const s = btn.dataset.migsec;
        btn.addEventListener("mouseenter", () => {
          STATE.migHover = s;
          drawMigSvgOnly(vizBox, md);
        });
        btn.addEventListener("mouseleave", () => {
          STATE.migHover = null;
          drawMigSvgOnly(vizBox, md);
        });
        btn.addEventListener("click", () => {
          if (STATE.migSelected.has(s)) STATE.migSelected.delete(s);
          else STATE.migSelected.add(s);
          renderMigrationWidget(vizBox, md);
        });
      });
    }
    drawMigSvgOnly(vizBox, md);
  }

  function drawMigSvgOnly(vizBox, md) {
    window.MRCharts.renderRankMigrationSVG(vizBox, md.matrix, {
      days: STATE.migDays,
      selectedSectors: STATE.migSelected,
      hoverSector: STATE.migHover,
      onHoverSector: (s) => {
        if (STATE.migHover !== s) {
          STATE.migHover = s;
          drawMigSvgOnly(vizBox, md);
        }
      },
      onToggleSector: (s) => {
        if (STATE.migSelected.has(s)) STATE.migSelected.delete(s);
        else STATE.migSelected.add(s);
        renderMigrationWidget(vizBox, md);
      },
    });
  }

  function renderHeatmapMatrix(vizBox, md) {
    const mat = md.matrix;
    const allDates = mat.dates || [];
    const sliceStart = Math.max(0, allDates.length - STATE.matrixDays);
    const dates = allDates.slice(sliceStart);
    const secs = mat.sectors || [];
    const metric = STATE.matrixMetric;
    const nSec = Math.max(1, secs.length);

    const headCols = dates.map((d) => `<th class="mono" style="font-size:12px">${d.slice(5)}</th>`).join("");
    const bodyRows = secs
      .map((sec) => {
        const arr = (mat[metric][sec] || []).slice(sliceStart);
        const cells = arr
          .map((v, i) => {
            let bg = "", text = "";
            if (metric === "ret_1d") { bg = heatBg(v, 3.0); text = v == null ? "—" : (v > 0 ? "+" : "") + v.toFixed(1); }
            else if (metric === "rank") {
              const pct = 1 - (v - 1) / Math.max(1, nSec - 1);
              bg = pct >= 0.65 ? `background:rgba(52,211,153,${(0.14 + (pct - 0.65) * 0.9).toFixed(2)})`
                : pct <= 0.35 ? `background:rgba(248,113,113,${(0.14 + (0.35 - pct) * 0.9).toFixed(2)})` : "background:var(--surface-2)";
              text = "#" + v;
            } else if (metric === "avg_rs") {
              bg = v >= 60 ? `background:rgba(96,165,250,${Math.min(0.45, (v - 50) / 85).toFixed(2)})`
                : v <= 45 ? `background:rgba(248,113,113,${Math.min(0.4, (50 - v) / 70).toFixed(2)})` : "";
              text = v.toFixed(0);
            } else { bg = heatBg(v, 2.5); text = (v > 0 ? "+" : "") + v.toFixed(1); }
            return `<td class="mono" style="${bg};font-size:12px" title="${sec} (${dates[i]}): ${text}">${text}</td>`;
          })
          .join("");
        return `<tr><td class="sec-col clickable" data-matsec="${esc(sec)}">${esc(sec)}</td>${cells}</tr>`;
      })
      .join("");

    vizBox.innerHTML = `<table class="matrix-table"><thead><tr><th class="sec-col">板塊 \\ 日期</th>${headCols}</tr></thead><tbody>${bodyRows}</tbody></table>`;
    vizBox.querySelectorAll("[data-matsec]").forEach((td) =>
      td.addEventListener("click", () => jumpToSectorWall(td.dataset.matsec))
    );
  }

  async function renderSectorDrilldown(container, md, sectorName) {
    if (!container) return;
    const secStocks = md.stocks.filter((s) => s.sector === sectorName);
    const subGroups = md.sub_industries.filter((g) => g.parent_sector === sectorName);
    const filtered = STATE.expandedSubFilter === "ALL" ? secStocks : secStocks.filter((s) => s.sub_industry === STATE.expandedSubFilter);

    const subChips = subGroups.length
      ? `<div class="sub-chip-row">
           <button class="sub-chip ${STATE.expandedSubFilter === "ALL" ? "active" : ""}" data-ddsub="ALL">全部 (${secStocks.length})</button>
           ${subGroups.map((g) => `<button class="sub-chip ${STATE.expandedSubFilter === g.name ? "active" : ""}" data-ddsub="${esc(g.name)}"><span>${esc(g.name)}</span><span class="num">RS ${g.avg_rs}</span>${fmtPct(g.ret_20d)}</button>`).join("")}
         </div>` : "";

    container.innerHTML = `
      <div class="wall-toolbar-row" style="margin-bottom:12px">
        <div class="panel-title">${esc(sectorName)}｜個股 K 線預覽 <span class="tag">${filtered.length} 檔</span></div>
        <div class="ctrl-row">
          <button class="btn primary" id="ddGoRs">前往完整 RS 圖牆 →</button>
          <button class="btn" id="ddExportTv">匯出 TradingView 清單</button>
          <button class="btn" id="ddClose">收合 ↑</button>
        </div>
      </div>
      ${subChips}
      <div id="ddWall"></div>`;

    container.querySelectorAll("[data-ddsub]").forEach((b) =>
      b.addEventListener("click", (e) => {
        e.stopPropagation();
        STATE.expandedSubFilter = b.dataset.ddsub;
        renderSectorDrilldown(container, md, sectorName);
      })
    );
    container.querySelector("#ddClose")?.addEventListener("click", (e) => {
      e.stopPropagation();
      const selected = document.querySelector("[data-expand-sector].selected-row");
      const top = selected?.getBoundingClientRect().top;
      STATE.expandedSector = null;
      STATE.expandedSubFilter = "ALL";
      render().then(() => { if (top < 0) document.querySelector(".sector-table-wrap")?.scrollIntoView({block:"start"}); });
    });
    container.querySelector("#ddGoRs")?.addEventListener("click", (e) => { e.stopPropagation(); jumpToSectorWall(sectorName); });
    container.querySelector("#ddExportTv")?.addEventListener("click", (e) => { e.stopPropagation(); exportTradingViewWatchlist(filtered, `${STATE.market}_${sectorName}`); });

    mountChartWall(container.querySelector("#ddWall"), filtered.slice(0, 8), STATE.market);
  }

  // =========================================================================
  // View 1b: Concept Rotation (V2.0 — Emerging Themes, Diffusion & Cross-Market Pairs)
  // =========================================================================
  async function renderConceptRotation(root) {
    const md = currentMarketData();
    if (!md) return;
    root.innerHTML = `<div class="panel"><div class="panel-body muted">正在載入概念輪動資料...</div></div>`;

    const [cd, alphaData] = await Promise.all([
      ensureConcepts(STATE.market),
      ensureAlphaRadar(),
    ]);
    const allConcepts = cd?.concepts || [];
    if (!allConcepts.length) {
      root.innerHTML = `<div class="panel"><div class="panel-body muted">尚未產生此市場之概念輪動資料。</div></div>`;
      return;
    }

    const stockByCode = new Map(md.stocks.map((s) => [s.code, s]));
    const conceptById = new Map(allConcepts.map((c) => [c.concept_id, c]));
    const mainConcepts = allConcepts.filter((c) => c.main_rank_eligible !== false && (c.count || 0) >= 5);
    const smallCount = allConcepts.length - mainConcepts.length;
    const starredInMarket = allConcepts.filter((c) => STATE.starredConcepts.has(c.concept_id));
    const pairs = alphaData?.cross_market_pairs || [];

    // Full-member reverse stock search index (Fixes V2.0 leaders-only search bug!)
    const q = STATE.conceptSearch.trim().toLowerCase();
    const matchedStocksByQuery = [];
    const matchedConceptIdsByStock = new Set();
    if (q) {
      for (const s of md.stocks) {
        if (s.code.toLowerCase().includes(q) || s.name.toLowerCase().includes(q)) {
          if (s.concepts && s.concepts.length) {
            matchedStocksByQuery.push(s);
            s.concepts.forEach((cid) => matchedConceptIdsByStock.add(cid));
          }
        }
      }
      // Also check concept.members directly in case stock.concepts omitted small/edge entries
      for (const c of allConcepts) {
        for (const code of (c.members || [])) {
          const st = stockByCode.get(code);
          if (code.toLowerCase().includes(q) || (st && st.name.toLowerCase().includes(q))) {
            matchedConceptIdsByStock.add(c.concept_id);
          }
        }
      }
    }

    const matchesSearch = (c) => {
      if (!q) return true;
      const aliasesStr = (c.aliases || []).join(" ");
      const hay = `${c.name} ${c.name_en || ""} ${aliasesStr} ${c.category} ${c.concept_id}`.toLowerCase();
      if (hay.includes(q)) return true;
      return matchedConceptIdsByStock.has(c.concept_id);
    };

    const categories = [...new Set(allConcepts.map((c) => c.category))];
    const stateDefs = [
      { key: "族群萌芽", label: "族群萌芽", cls: "st-early", tip: "尚未進榜首但內部多檔同步轉強（RS、排名、>20MA、擴散度同步改善）" },
      { key: "持續領先", label: "持續領先", cls: "st-lead", tip: "持續維持前段排名且高 RS 共識" },
      { key: "新興強勢", label: "新興強勢", cls: "st-emerge", tip: "近 20 日由中後段推進至前段強勢區" },
      { key: "動能加速", label: "動能加速", cls: "st-accel", tip: "近 5 日 RS 或排名顯著加速上升" },
      { key: "強勢轉弱", label: "強勢轉弱", cls: "st-weak", tip: "原處強勢區但近 5 日動能明顯回落" },
    ];

    const poolBase = STATE.conceptTab === "favorites"
      ? starredInMarket
      : (STATE.conceptShowSmall || Boolean(q))
      ? allConcepts
      : mainConcepts;

    const filtered = poolBase.filter((c) => {
      if (STATE.conceptTab === "rank") {
        if (STATE.conceptStateFilter !== "ALL" && c.state !== STATE.conceptStateFilter) return false;
        if (STATE.conceptCategory !== "ALL" && c.category !== STATE.conceptCategory) return false;
      } else if (STATE.conceptTab === "heatmap") {
        if (STATE.conceptCategory !== "ALL" && c.category !== STATE.conceptCategory) return false;
      }
      return matchesSearch(c);
    });

    const sk = STATE.conceptSort.key;
    const asc = STATE.conceptSort.asc;
    filtered.sort((a, b) => {
      // Keep insufficient samples below ranked items when sorting by default rank
      if (sk === "sort_rank" || sk === "rank") {
        const ea = a.main_rank_eligible !== false ? 0 : 1;
        const eb = b.main_rank_eligible !== false ? 0 : 1;
        if (ea !== eb) return ea - eb;
        const ra = a.sort_rank ?? a.rank ?? 999;
        const rb = b.sort_rank ?? b.rank ?? 999;
        return asc ? ra - rb : rb - ra;
      }
      const va = a[sk];
      const vb = b[sk];
      if (typeof va === "string") return asc ? va.localeCompare(vb) : vb.localeCompare(va);
      return asc ? (va ?? -999) - (vb ?? -999) : (vb ?? -999) - (va ?? -999);
    });

    // Helper: open K-line lightbox directly for a clicked leader stock inside a concept
    const openLeaderLightbox = (conceptId, stockCode) => {
      const c = conceptById.get(conceptId);
      const memCodes = c ? (c.members || []) : [stockCode];
      const items = memCodes.map((code) => stockByCode.get(code)).filter(Boolean).sort((a, b) => b.rs - a.rs);
      const idx = Math.max(0, items.findIndex((s) => s.code === stockCode));
      if (items.length) openLightbox(items, idx, null, STATE.market);
    };

    const tooltipDisclaimer = cd.disclaimer || "概念族群允許多重歸屬，成交額占比皆為獨立占全市場比例，不可跨族群加總，亦非資金淨流入；變化量單位為百分點（pp）。成分股少於 5 檔標記為樣本不足，預設不列入主榜排名。";

    // Sub-tabs Bar (4 Sub-Tabs: 概念排行榜 | 輪動熱力圖 | 台美股連動 | 收藏族群)
    const subtabsHtml = `
      <div class="subtabs-bar">
        <div class="subtabs-list" role="tablist">
          <button class="subtab-btn ${STATE.conceptTab === "rank" ? "active" : ""}" data-ctab="rank">概念排行榜 <span class="subtab-cnt">${mainConcepts.length}</span></button>
          <button class="subtab-btn ${STATE.conceptTab === "heatmap" ? "active" : ""}" data-ctab="heatmap">輪動熱力圖</button>
          <button class="subtab-btn ${STATE.conceptTab === "pairs" ? "active" : ""}" data-ctab="pairs">台美股連動 <span class="subtab-cnt">${pairs.length}</span></button>
          <button class="subtab-btn ${STATE.conceptTab === "favorites" ? "active" : ""}" data-ctab="favorites">★ 收藏族群 <span class="subtab-cnt">${starredInMarket.length}</span></button>
        </div>
        <div class="ctrl-row" style="padding-bottom:6px">
          <span class="subtext mono">${STATE.market === "tw" ? "台股" : "美股"} · ${esc(cd.as_of_date || md.as_of_date)}</span>
          <span class="info-tip" title="${esc(tooltipDisclaimer)}">?</span>
        </div>
      </div>`;

    // Collapsible Daily Rotation Highlights Strip (3-5 rule-based bullets, shown on Leaderboard tab)
    const highlights = cd.highlights || [];
    const highlightsHtml = (STATE.conceptTab === "rank" && highlights.length) ? `
      <section class="highlights-box">
        <div class="highlights-head" id="toggleHighlightsBtn">
          <span class="highlights-title">
            <span>今日輪動重點</span>
            <span class="tag">${highlights.length} 則</span>
            <span class="subtext" style="font-weight:400">點擊直達族群圖牆</span>
          </span>
          <span class="subtext">${PREFS.highlightsCollapsed ? "展開 ▾" : "收合 ▴"}</span>
        </div>
        ${PREFS.highlightsCollapsed ? "" : `
        <div class="highlights-list">
          ${highlights.map((h) => `
            <div class="hl-row" data-open-concept="${esc(h.concept_id)}" title="點擊開啟「${esc(h.name)}」雙週期圖牆">
              <span class="hl-dir ${h.direction === "down" ? "down" : "up"}">${h.direction === "down" ? "↓" : "↑"}</span>
              <span class="hl-name">${esc(h.name)}</span>
              <span class="hl-sep">｜</span>
              <span class="hl-text">${esc(h.summary)}</span>
            </div>`).join("")}
        </div>`}
      </section>` : "";

    // Reverse stock match banner (when user searches a stock code or stock name!)
    const reverseBannerHtml = (q && matchedStocksByQuery.length > 0 && (STATE.conceptTab === "rank" || STATE.conceptTab === "favorites")) ? `
      <div class="reverse-match-bar">
        <span>個股反查命中：</span>
        ${matchedStocksByQuery.slice(0, 4).map((s) => `
          <span class="leader-chip clickable-stock" data-dex-stock="${STATE.market}:${esc(s.code)}" title="點擊開啟 ${esc(s.code)} ${esc(s.name)} Stock Dex 個股圖鑑">
            <strong class="mono">${esc(s.code)}</strong> ${esc(s.name)}
            <span class="subtext">(${(s.concepts || []).length} 概念)</span>
          </span>`).join("")}
        ${matchedStocksByQuery.length > 4 ? `<span class="subtext">等共 ${matchedStocksByQuery.length} 檔</span>` : ""}
      </div>` : "";

    // Build shared Leaderboard table + Mobile cards (used by both `rank` and `favorites` tabs)
    const buildLeaderboardContent = () => {
      const isDetail = PREFS.conceptMode === "detail";
      const th = (key, label, align = "", title = "") =>
        `<th class="${align} ${sk === key ? "sorted" : ""}" data-csort="${key}" ${title ? `title="${esc(title)}"` : ""}>${label}${sk === key ? (asc ? " ▲" : " ▼") : ""}</th>`;

      const statePillsHtml = STATE.conceptTab === "rank" ? `
        <div class="state-pill-bar">
          <button class="state-pill ${STATE.conceptStateFilter === "ALL" ? "active" : ""}" data-cstate="ALL">全部 <span class="cnt">${mainConcepts.length}</span></button>
          ${stateDefs.map((sd) => {
            const cnt = mainConcepts.filter((c) => c.state === sd.key).length;
            return `<button class="state-pill ${sd.cls} ${STATE.conceptStateFilter === sd.key ? "active" : ""}" data-cstate="${sd.key}" title="${esc(sd.tip)}">${sd.label} <span class="cnt">${cnt}</span></button>`;
          }).join("")}
        </div>` : "";

      const toolbarHtml = STATE.conceptTab === "rank" ? `
        <div class="concept-toolbar">
          <div class="concept-toolbar-left">
            <input type="search" id="conceptSearchInput" placeholder="搜尋概念／別名／個股代號反查..." value="${esc(STATE.conceptSearch)}" style="width:240px"/>
            <button class="btn sm mobile-filter-toggle" id="toggleMobileFiltersBtn">${STATE.conceptMobileFiltersOpen ? "收合篩選 ▴" : "篩選與排序 ▾"}</button>
            <div class="concept-mobile-filters ${STATE.conceptMobileFiltersOpen ? "open" : ""}">
              <select id="conceptCatSel" style="max-width:170px">
                <option value="ALL">全部大類 (${categories.length})</option>
                ${categories.map((cat) => `<option value="${esc(cat)}" ${STATE.conceptCategory === cat ? "selected" : ""}>${esc(cat)} (${allConcepts.filter((c) => c.category === cat).length})</option>`).join("")}
              </select>
              <select id="conceptSortSel" title="快速排序">
                <option value="sort_rank:asc" ${sk === "sort_rank" && asc ? "selected" : ""}>排序：綜合排名</option>
                <option value="avg_rs:desc" ${sk === "avg_rs" && !asc ? "selected" : ""}>排序：平均 RS 高→低</option>
                <option value="rs_delta_5d:desc" ${sk === "rs_delta_5d" && !asc ? "selected" : ""}>排序：5D RS 變化</option>
                <option value="rank_delta_5d:desc" ${sk === "rank_delta_5d" && !asc ? "selected" : ""}>排序：5D 排名進步</option>
                <option value="early_rotation_score:desc" ${sk === "early_rotation_score" && !asc ? "selected" : ""}>排序：族群萌芽評分</option>
                <option value="diffusion_score:desc" ${sk === "diffusion_score" && !asc ? "selected" : ""}>排序：動能擴散度</option>
                <option value="turnover_delta_5d:desc" ${sk === "turnover_delta_5d" && !asc ? "selected" : ""}>排序：成交額占比變化</option>
                <option value="breakout_count:desc" ${sk === "breakout_count" && !asc ? "selected" : ""}>排序：突破家數</option>
              </select>
              ${smallCount > 0 ? `<button class="btn sm ${STATE.conceptShowSmall ? "primary" : ""}" id="toggleSmallConceptsBtn" title="顯示成分股少於 5 檔之小型觀測概念">${STATE.conceptShowSmall ? "隱藏" : "含"}樣本不足 (${smallCount})</button>` : ""}
              ${(STATE.conceptStateFilter !== "ALL" || STATE.conceptCategory !== "ALL" || STATE.conceptSearch) ? `<button class="btn sm" id="conceptResetBtn">✕ 清除</button>` : ""}
            </div>
          </div>
          <div class="concept-toolbar-right">
            <div class="segmented">
              <button class="seg-btn ${!isDetail ? "active" : ""}" data-cmode="compact">精簡</button>
              <button class="seg-btn ${isDetail ? "active" : ""}" data-cmode="detail">詳細</button>
            </div>
          </div>
        </div>` : `
        <div class="concept-toolbar">
          <div class="concept-toolbar-left">
            <input type="search" id="conceptSearchInput" placeholder="搜尋已收藏概念或個股..." value="${esc(STATE.conceptSearch)}" style="width:230px"/>
            <span class="subtext">已收藏 ${starredInMarket.length} 個${STATE.market === "tw" ? "台股" : "美股"}概念</span>
          </div>
          <div class="concept-toolbar-right">
            <div class="segmented">
              <button class="seg-btn ${!isDetail ? "active" : ""}" data-cmode="compact">精簡</button>
              <button class="seg-btn ${isDetail ? "active" : ""}" data-cmode="detail">詳細</button>
            </div>
          </div>
        </div>`;

      const colCount = isDetail ? 14 : 11;
      const rowsHtml = filtered.map((c) => {
        const isStarred = STATE.starredConcepts.has(c.concept_id);
        const isExp = STATE.conceptExpanded.has(c.concept_id);
        const diffCls = c.diffusion_score >= 65 ? "high" : c.diffusion_score < 35 ? "low" : "";
        const sampleBadge = c.sample_tier === "insufficient"
          ? `<span class="tag insuff" title="成分股少於 5 檔，不納入主榜排名">樣本不足</span>`
          : c.sample_tier === "small"
          ? `<span class="tag small-sample" title="小型族群（5–7 檔），解讀時留意集中度">小型</span>`
          : "";
        const rankCell = c.rank != null
          ? `<strong>#${c.rank}</strong> <span class="subtext">${fmtNum(c.rank_delta_5d, 0, true)}</span>`
          : `<span class="muted">—</span>`;
        const leaderChips = (c.leaders || []).slice(0, 3).map((ld) => `
          <span class="leader-chip clickable-stock ${ld.breakout ? "bo" : ""}" data-dex-stock="${STATE.market}:${esc(ld.code)}" title="點擊開啟 ${esc(ld.code)} ${esc(ld.name)} Stock Dex 個股圖鑑（RS ${ld.rs} · 5D ${ld.ret_5d >= 0 ? "+" : ""}${ld.ret_5d}%）">
            <span class="mono" style="font-weight:700">${esc(ld.code)}</span>
            <span>${esc(ld.name.slice(0, 5))}</span>
            <span class="num gold">${ld.rs}</span>
          </span>`).join("");

        const td5 = c.turnover_delta_5d_pp ?? c.turnover_delta_5d ?? 0;
        const mainRow = `<tr class="clickable" data-open-concept="${esc(c.concept_id)}">
          <td class="center num" style="white-space:nowrap">
            <button class="expand-btn" data-expand-concept="${esc(c.concept_id)}" title="展開詳細指標與上下游關聯">${isExp ? "▾" : "▸"}</button>
            ${rankCell}
          </td>
          <td class="left">
            <div style="display:flex;align-items:center;gap:5px;flex-wrap:wrap">
              <strong>${esc(c.name)}</strong>
              <span class="subtext num">${c.count}檔</span>
              ${sampleBadge}
            </div>
            <div class="subtext">${esc(c.category)}</div>
          </td>
          <td class="center">${stateTag(c.state)}</td>
          <td class="num">${rsBadge(Math.round(c.avg_rs))} <span class="subtext" title="中位數 RS">中${c.median_rs.toFixed(0)}</span></td>
          <td class="num">${fmtNum(c.rs_delta_5d, 1, true)}</td>
          ${isDetail ? `<td class="num">${fmtNum(c.rs_delta_1d, 1, true)} / ${fmtNum(c.rs_delta_20d, 1, true)}</td>` : ""}
          <td class="center" title="近 20 交易日平均 RS 走勢">${renderSpark20SVG(c.rs_sparkline_20d)}</td>
          <td>
            <div class="diff-bar-wrap" title="內部動能擴散度（0–100，中位數強度加權並扣除單股獨強偏態）">
              <div class="diff-bar-track"><div class="diff-bar-fill ${diffCls}" style="width:${Math.min(100, Math.max(4, c.diffusion_score))}%"></div></div>
              <span class="num" style="font-weight:600">${c.diffusion_score.toFixed(0)}</span>
              ${c.single_stock_driven ? `<span class="skew-warn" title="平均RS明顯高於中位數且多數成分股偏弱">獨強</span>` : ""}
            </div>
          </td>
          <td class="num" title="成交額占比近 5 日變化（百分點 pp；獨立計算不可加總，非資金淨流入）">${fmtNum(td5, 2, true)}<span class="subtext">pp</span></td>
          ${isDetail ? `<td class="num">${c.rs80_pct.toFixed(0)}% <span class="subtext">/ ${c.rs90_pct.toFixed(0)}%</span></td>` : ""}
          ${isDetail ? `<td class="num">${c.gt20_pct.toFixed(0)}% <span class="subtext">/ ${c.gt50_pct.toFixed(0)}%</span></td>` : ""}
          <td class="center num">${c.breakout_count > 0 ? `<span class="tag gold">${c.breakout_count}</span>` : `<span class="muted">0</span>`}</td>
          <td class="left"><div class="leader-chips">${leaderChips}</div></td>
          <td class="center" style="white-space:nowrap">
            <button class="star-btn ${isStarred ? "starred" : ""}" data-star-concept="${esc(c.concept_id)}" title="${isStarred ? "取消收藏族群" : "收藏此族群"}">${isStarred ? "★" : "☆"}</button>
            <button class="btn sm" data-tv-concept="${esc(c.concept_id)}" title="匯出 TradingView 清單">TV</button>
          </td>
        </tr>`;

        if (!isExp) return mainRow;
        const sc = c.supply_chain || {};
        const upLinks = (sc.upstream || []).map((id) => conceptById.get(id)).filter(Boolean);
        const downLinks = (sc.downstream || []).map((id) => conceptById.get(id)).filter(Boolean);
        const detailRow = `<tr class="concept-detail-row">
          <td colspan="${colCount}">
            <div class="concept-detail-grid">
              <span><strong>1D / 20D RSΔ：</strong>${fmtNum(c.rs_delta_1d, 1, true)} / ${fmtNum(c.rs_delta_20d, 1, true)}</span>
              <span><strong>RS≥80 / ≥90：</strong><span class="num">${c.rs80_pct.toFixed(0)}% / ${c.rs90_pct.toFixed(0)}%</span></span>
              <span><strong>站上 20MA / 50MA：</strong><span class="num">${c.gt20_pct.toFixed(0)}% / ${c.gt50_pct.toFixed(0)}%</span></span>
              <span><strong>獨立成交額占比：</strong><span class="num">${c.turnover_share.toFixed(2)}%</span>（20D ${fmtNum(c.turnover_delta_20d_pp ?? c.turnover_delta_20d, 2, true)}pp）</span>
              <span><strong>成員結構：</strong>核心 ${c.core_count ?? c.curated_count ?? 0} · 關聯 ${c.related_count ?? c.auto_count ?? 0}${c.candidate_count ? ` · 候選 ${c.candidate_count}` : ""}</span>
              ${(c.early_rotation_reasons && c.early_rotation_reasons.length) ? `<span><strong>萌芽因子（${c.early_rotation_score}分）：</strong>${esc(c.early_rotation_reasons.join(" · "))}</span>` : ""}
              ${upLinks.length ? `<span><strong>上游：</strong>${upLinks.map((u) => `<span class="sc-link-chip" data-open-concept="${esc(u.concept_id)}">${esc(u.name)} (${Math.round(u.avg_rs)})</span>`).join("")}</span>` : ""}
              ${downLinks.length ? `<span><strong>下游：</strong>${downLinks.map((d) => `<span class="sc-link-chip" data-open-concept="${esc(d.concept_id)}">${esc(d.name)} (${Math.round(d.avg_rs)})</span>`).join("")}</span>` : ""}
            </div>
          </td>
        </tr>`;
        return mainRow + detailRow;
      }).join("");

      // Dedicated Mobile Concept Cards (Zero horizontal table scrolling on 390px)
      const mobileCardsHtml = filtered.map((c) => {
        const isStarred = STATE.starredConcepts.has(c.concept_id);
        const td5 = c.turnover_delta_5d_pp ?? c.turnover_delta_5d ?? 0;
        const leaderChips = (c.leaders || []).slice(0, 3).map((ld) => `
          <span class="leader-chip clickable-stock ${ld.breakout ? "bo" : ""}" data-dex-stock="${STATE.market}:${esc(ld.code)}">
            <strong class="mono">${esc(ld.code)}</strong> ${esc(ld.name.slice(0, 4))} <span class="num gold">${ld.rs}</span>
          </span>`).join("");
        return `<div class="m-concept-card" data-open-concept="${esc(c.concept_id)}">
          <div class="m-cc-top">
            <div class="m-cc-title-wrap">
              <div class="m-cc-name">
                ${c.rank != null ? `<span class="mono subtext">#${c.rank}</span>` : ""}
                <span>${esc(c.name)}</span>
                ${stateTag(c.state)}
              </div>
              <div class="m-cc-sub">${esc(c.category)} · ${c.count} 檔${c.rank != null ? ` · 5D排名 ${c.rank_delta_5d > 0 ? "+" : ""}${c.rank_delta_5d}` : ""}${c.single_stock_driven ? " · ⚠個股獨強" : ""}</div>
            </div>
            <div class="ctrl-row" style="gap:4px">
              <button class="star-btn ${isStarred ? "starred" : ""}" data-star-concept="${esc(c.concept_id)}">${isStarred ? "★" : "☆"}</button>
              <button class="btn sm" data-tv-concept="${esc(c.concept_id)}">TV</button>
            </div>
          </div>
          <div class="m-cc-metrics">
            <div><div class="m-cc-m-lbl">平均/中位</div><div class="m-cc-m-val num">${Math.round(c.avg_rs)}<span class="subtext">/${Math.round(c.median_rs)}</span></div></div>
            <div><div class="m-cc-m-lbl">5D RSΔ</div><div class="m-cc-m-val num">${fmtNum(c.rs_delta_5d, 1, true)}</div></div>
            <div><div class="m-cc-m-lbl">擴散度</div><div class="m-cc-m-val num">${c.diffusion_score.toFixed(0)}</div></div>
            <div><div class="m-cc-m-lbl">占比5DΔ</div><div class="m-cc-m-val num">${fmtNum(td5, 2, true)}pp</div></div>
          </div>
          <div class="m-cc-foot">
            <div class="leader-chips">${leaderChips}</div>
            <div>${renderSpark20SVG(c.rs_sparkline_20d, 64, 18)}</div>
          </div>
        </div>`;
      }).join("");

      const emptyMsg = STATE.conceptTab === "favorites"
        ? `<div class="panel"><div class="panel-body center muted" style="padding:28px">尚未收藏任何${STATE.market === "tw" ? "台股" : "美股"}概念族群。請在「概念排行榜」點擊右側 ☆ 加入收藏。</div></div>`
        : `<div class="panel"><div class="panel-body center muted" style="padding:24px">無符合篩選條件的概念族群</div></div>`;

      return `
        ${statePillsHtml}
        ${toolbarHtml}
        ${reverseBannerHtml}
        ${filtered.length ? `
        <section class="panel concept-desktop-table">
          <div class="table-wrap">
            <table class="fin-table">
              <thead>
                <tr>
                  ${th("sort_rank", "# / 5DΔ", "center", "主榜排名與 5 日排名進步")}
                  ${th("name", "概念族群", "left")}
                  <th class="center">輪動狀態</th>
                  ${th("avg_rs", "平均 / 中位RS", "", "族群平均 RS 與中位數 RS")}
                  ${th("rs_delta_5d", "5D RSΔ")}
                  ${isDetail ? `<th title="1日與20日平均RS變化">1D / 20DΔ</th>` : ""}
                  <th class="center">近20日走勢</th>
                  ${th("diffusion_score", "動能擴散度", "", "衡量族群內部同步強度，高分代表多檔同步轉強而非單股獨強")}
                  ${th("turnover_delta_5d", "成交占比5DΔ", "", "獨立占全市場成交額比例之 5 日百分點變化（pp），非資金淨流入")}
                  ${isDetail ? th("rs80_pct", "RS≥80/90") : ""}
                  ${isDetail ? th("gt20_pct", ">20/>50MA") : ""}
                  ${th("breakout_count", "突破", "center", "近 52 週高點放量或 RS 線創高家數")}
                  <th class="left">領漲代表股（點股看K線）</th>
                  <th class="center">操作</th>
                </tr>
              </thead>
              <tbody>${rowsHtml}</tbody>
            </table>
          </div>
        </section>
        <div class="concept-cards-mobile">${mobileCardsHtml}</div>` : emptyMsg}`;
    };

    // Sub-tab 2: Heatmap Content (only built when selected!)
    const buildHeatmapContent = () => `
      <div class="concept-toolbar">
        <div class="concept-toolbar-left">
          <input type="search" id="conceptSearchInput" placeholder="篩選概念或輸入個股反查..." value="${esc(STATE.conceptSearch)}" style="width:220px"/>
          <select id="conceptCatSel">
            <option value="ALL">全部大類</option>
            ${categories.map((cat) => `<option value="${esc(cat)}" ${STATE.conceptCategory === cat ? "selected" : ""}>${esc(cat)}</option>`).join("")}
          </select>
        </div>
        <div class="concept-toolbar-right">
          <select id="conceptHmMetricSel">
            <option value="avg_rs" ${STATE.conceptHmMetric === "avg_rs" ? "selected" : ""}>平均 RS 強弱</option>
            <option value="rank" ${STATE.conceptHmMetric === "rank" ? "selected" : ""}>主榜排名 (#1最強)</option>
            <option value="ret_1d" ${STATE.conceptHmMetric === "ret_1d" ? "selected" : ""}>每日漲跌幅 (%)</option>
          </select>
          <div class="segmented">
            ${[15, 20, 40].map((d) => `<button class="seg-btn ${STATE.conceptHmDays === d ? "active" : ""}" data-chmdays="${d}">${d}日</button>`).join("")}
          </div>
        </div>
      </div>
      <section class="panel">
        <div class="panel-head">
          <div class="panel-title">概念輪動歷史熱力矩陣 <span class="tag">前 ${Math.min(30, filtered.length)} 強</span></div>
          <span class="subtext">點擊左側概念名稱直達 RS 雙週期圖牆</span>
        </div>
        <div class="panel-body">
          <div class="viz-box" id="conceptHmBox" style="max-height:620px;overflow:auto"></div>
        </div>
      </section>`;

    // Sub-tab 3: Enhanced TW-US Cross-Market Linkage Content
    const buildPairsContent = () => {
      const hintLabels = {
        US_TW_SYNC_STRONG: { txt: "美台同步強勢", cls: "sync" },
        US_LEADING_TW_LAG: { txt: "美股領先・台股落後", cls: "uslead" },
        TW_LEADING_US_LAG: { txt: "台股領先・美股落後", cls: "twlead" },
        SYNC_ACCELERATING: { txt: "雙市同步加速", cls: "sync" },
        BOTH_LAGGING: { txt: "雙市同步偏弱", cls: "lag" },
        DIVERGENT_NEUTRAL: { txt: "分歧整理", cls: "neutral" },
      };
      const pairCats = [...new Set(pairs.map((p) => p.category))];
      const filteredPairs = pairs.filter((p) => {
        if (STATE.pairCatFilter !== "ALL" && p.category !== STATE.pairCatFilter) return false;
        if (STATE.pairHintFilter !== "ALL" && p.lead_lag_hint !== STATE.pairHintFilter) return false;
        if (q) {
          const h = `${p.label} ${p.category} ${p.us.name} ${p.tw.name} ${(p.us.top3 || []).join(" ")} ${(p.tw.top3 || []).join(" ")}`.toLowerCase();
          if (!h.includes(q)) return false;
        }
        return true;
      });
      const pairRows = filteredPairs.map((p) => {
        const hl = hintLabels[p.lead_lag_hint] || hintLabels.DIVERGENT_NEUTRAL;
        const sp = Number(p.rs_spread_us_minus_tw || 0);
        const pctW = Math.min(50, Math.abs(sp) / 40 * 50);
        const fillStyle = sp >= 0
          ? `left:50%;width:${pctW.toFixed(1)}%;background:var(--accent)`
          : `right:50%;width:${pctW.toFixed(1)}%;background:var(--gold)`;
        return `<tr>
          <td class="left"><strong>${esc(p.label)}</strong><div class="subtext">${esc(p.category)}</div></td>
          <td class="left clickable" data-pair-jump="us:${esc(p.us.concept_id)}">
            <div>${rsBadge(Math.round(p.us.avg_rs))} <strong>${esc(p.us.name)}</strong> <span class="subtext">5D ${fmtNum(p.us.rs_delta_5d, 1, true)}</span></div>
            <div class="subtext mono">擴散 ${p.us.diffusion_score.toFixed(0)} · ${(p.us.top3 || []).join(", ")}</div>
          </td>
          <td class="left clickable" data-pair-jump="tw:${esc(p.tw.concept_id)}">
            <div>${rsBadge(Math.round(p.tw.avg_rs))} <strong>${esc(p.tw.name)}</strong> <span class="subtext">5D ${fmtNum(p.tw.rs_delta_5d, 1, true)}</span></div>
            <div class="subtext mono">擴散 ${p.tw.diffusion_score.toFixed(0)} · ${(p.tw.top3 || []).join(", ")}</div>
          </td>
          <td class="center">
            <div class="spread-bar-wrap" title="美股平均RS − 台股平均RS（藍右=美強，金左=台強）">
              <div class="spread-bar-track"><div class="spread-bar-mid"></div><div class="spread-bar-fill" style="${fillStyle}"></div></div>
              <span class="num" style="min-width:42px;text-align:right">${fmtNum(sp, 1, true)}</span>
            </div>
          </td>
          <td class="center"><span class="pair-hint ${hl.cls}">${hl.txt}</span></td>
        </tr>`;
      }).join("");

      const pairMobileCards = filteredPairs.map((p) => {
        const hl = hintLabels[p.lead_lag_hint] || hintLabels.DIVERGENT_NEUTRAL;
        return `<div class="m-concept-card">
          <div class="m-cc-top">
            <div><strong>${esc(p.label)}</strong><div class="m-cc-sub">${esc(p.category)}</div></div>
            <span class="pair-hint ${hl.cls}">${hl.txt}</span>
          </div>
          <div style="display:grid;grid-template-columns:1fr 1fr;gap:8px">
            <div class="health-kpi-box clickable" data-pair-jump="us:${esc(p.us.concept_id)}">
              <div class="health-kpi-lbl">美股 US ↗</div>
              <div>${rsBadge(Math.round(p.us.avg_rs))} <span class="num">${fmtNum(p.us.rs_delta_5d, 1, true)}</span></div>
              <div class="m-cc-sub mono">${(p.us.top3 || []).join(", ")}</div>
            </div>
            <div class="health-kpi-box clickable" data-pair-jump="tw:${esc(p.tw.concept_id)}">
              <div class="health-kpi-lbl">台股 TW ↗</div>
              <div>${rsBadge(Math.round(p.tw.avg_rs))} <span class="num">${fmtNum(p.tw.rs_delta_5d, 1, true)}</span></div>
              <div class="m-cc-sub mono">${(p.tw.top3 || []).join(", ")}</div>
            </div>
          </div>
        </div>`;
      }).join("");

      return `
        <div class="concept-toolbar">
          <div class="concept-toolbar-left">
            <input type="search" id="conceptSearchInput" placeholder="搜尋供應鏈主題或領漲代號..." value="${esc(STATE.conceptSearch)}" style="width:220px"/>
            <select id="pairCatSel">
              <option value="ALL">全部大類 (${pairCats.length})</option>
              ${pairCats.map((cat) => `<option value="${esc(cat)}" ${STATE.pairCatFilter === cat ? "selected" : ""}>${esc(cat)}</option>`).join("")}
            </select>
            <select id="pairHintSel">
              <option value="ALL">全部傳導狀態</option>
              ${Object.entries(hintLabels).map(([k, v]) => `<option value="${k}" ${STATE.pairHintFilter === k ? "selected" : ""}>${v.txt}</option>`).join("")}
            </select>
          </div>
          <span class="subtext">點擊美股或台股欄直接切換市場並進入 RS 圖牆</span>
        </div>
        <section class="panel concept-desktop-table">
          <div class="table-wrap">
            <table class="fin-table">
              <thead>
                <tr>
                  <th class="left">跨市場供應鏈主題</th>
                  <th class="left">美股 US（RS / 5DΔ / 領漲）</th>
                  <th class="left">台股 TW（RS / 5DΔ / 領漲）</th>
                  <th class="center">美 − 台 RS 差</th>
                  <th class="center">傳導狀態</th>
                </tr>
              </thead>
              <tbody>${pairRows || `<tr><td colspan="5" class="center muted" style="padding:24px">無符合條件的跨市場配對</td></tr>`}</tbody>
            </table>
          </div>
        </section>
        <div class="concept-cards-mobile">${pairMobileCards}</div>`;
    };

    const bodyContent = STATE.conceptTab === "heatmap"
      ? buildHeatmapContent()
      : STATE.conceptTab === "pairs"
      ? buildPairsContent()
      : buildLeaderboardContent();

    root.innerHTML = `${subtabsHtml}${highlightsHtml}${bodyContent}`;

    // Render heatmap matrix when on Heatmap sub-tab
    if (STATE.conceptTab === "heatmap") {
      const hmBox = document.getElementById("conceptHmBox");
      const mat = cd.matrix || {};
      const allDates = mat.dates || [];
      const sliceStart = Math.max(0, allDates.length - STATE.conceptHmDays);
      const dates = allDates.slice(sliceStart);
      const metric = STATE.conceptHmMetric;
      const hmConcepts = filtered.filter((c) => c.main_rank_eligible !== false).slice(0, 30);
      const nAll = Math.max(1, mainConcepts.length);

      const headCols = dates.map((d) => `<th class="mono" style="font-size:11.5px">${d.slice(5)}</th>`).join("");
      const bodyRows = hmConcepts
        .map((c) => {
          const arr = ((mat[metric] && mat[metric][c.concept_id]) || []).slice(sliceStart);
          const cells = arr
            .map((v, i) => {
              let bg = "", text = "";
              if (metric === "avg_rs") {
                bg = v >= 62 ? `background:rgba(52,211,153,${Math.min(0.46, (v - 52) / 70).toFixed(2)})`
                  : v <= 46 ? `background:rgba(248,113,113,${Math.min(0.42, (52 - v) / 65).toFixed(2)})` : "";
                text = v != null ? v.toFixed(0) : "—";
              } else if (metric === "rank") {
                const pct = 1 - (v - 1) / Math.max(1, nAll - 1);
                bg = pct >= 0.7 ? `background:rgba(52,211,153,${(0.14 + (pct - 0.7) * 0.95).toFixed(2)})`
                  : pct <= 0.3 ? `background:rgba(248,113,113,${(0.14 + (0.3 - pct) * 0.95).toFixed(2)})` : "background:var(--surface-2)";
                text = "#" + v;
              } else {
                bg = heatBg(v, 3.0);
                text = v == null ? "—" : (v > 0 ? "+" : "") + v.toFixed(1);
              }
              return `<td class="mono" style="${bg};font-size:11.5px" title="${esc(c.name)} (${dates[i]}): ${text}">${text}</td>`;
            })
            .join("");
          return `<tr><td class="sec-col clickable" data-open-concept="${esc(c.concept_id)}">${esc(c.name)}</td>${cells}</tr>`;
        })
        .join("");

      if (hmBox) {
        hmBox.innerHTML = `<table class="matrix-table"><thead><tr><th class="sec-col">概念族群 \\ 日期</th>${headCols}</tr></thead><tbody>${bodyRows}</tbody></table>`;
      }
    }

    // Bind events
    root.querySelectorAll("[data-ctab]").forEach((b) =>
      b.addEventListener("click", () => {
        STATE.conceptTab = b.dataset.ctab;
        render();
      })
    );
    document.getElementById("toggleHighlightsBtn")?.addEventListener("click", () => {
      PREFS.highlightsCollapsed = !PREFS.highlightsCollapsed;
      savePrefs();
      render();
    });
    root.querySelectorAll("[data-cstate]").forEach((el) =>
      el.addEventListener("click", () => {
        const k = el.dataset.cstate;
        STATE.conceptStateFilter = (k === "ALL" || STATE.conceptStateFilter === k) ? "ALL" : k;
        render();
      })
    );
    document.getElementById("conceptCatSel")?.addEventListener("change", (e) => {
      STATE.conceptCategory = e.target.value;
      render();
    });
    document.getElementById("conceptSortSel")?.addEventListener("change", (e) => {
      const [k, dir] = e.target.value.split(":");
      STATE.conceptSort = { key: k, asc: dir === "asc" };
      render();
    });
    document.getElementById("conceptSearchInput")?.addEventListener("input", (e) => {
      STATE.conceptSearch = e.target.value;
      render();
    });
    document.getElementById("toggleSmallConceptsBtn")?.addEventListener("click", () => {
      STATE.conceptShowSmall = !STATE.conceptShowSmall;
      render();
    });
    document.getElementById("toggleMobileFiltersBtn")?.addEventListener("click", () => {
      STATE.conceptMobileFiltersOpen = !STATE.conceptMobileFiltersOpen;
      render();
    });
    document.getElementById("conceptResetBtn")?.addEventListener("click", () => {
      STATE.conceptStateFilter = "ALL";
      STATE.conceptCategory = "ALL";
      STATE.conceptSearch = "";
      render();
    });
    root.querySelectorAll("[data-cmode]").forEach((b) =>
      b.addEventListener("click", () => {
        PREFS.conceptMode = b.dataset.cmode;
        savePrefs();
        render();
      })
    );
    document.getElementById("conceptHmMetricSel")?.addEventListener("change", (e) => {
      STATE.conceptHmMetric = e.target.value;
      render();
    });
    root.querySelectorAll("[data-chmdays]").forEach((b) =>
      b.addEventListener("click", () => {
        STATE.conceptHmDays = Number(b.dataset.chmdays);
        render();
      })
    );
    document.getElementById("pairCatSel")?.addEventListener("change", (e) => {
      STATE.pairCatFilter = e.target.value;
      render();
    });
    document.getElementById("pairHintSel")?.addEventListener("change", (e) => {
      STATE.pairHintFilter = e.target.value;
      render();
    });
    root.querySelectorAll("[data-csort]").forEach((h) =>
      h.addEventListener("click", () => {
        const k = h.dataset.csort;
        if (STATE.conceptSort.key === k) STATE.conceptSort.asc = !STATE.conceptSort.asc;
        else { STATE.conceptSort = { key: k, asc: k === "sort_rank" || k === "name" }; }
        render();
      })
    );
    root.querySelectorAll("[data-expand-concept]").forEach((btn) =>
      btn.addEventListener("click", (e) => {
        e.stopPropagation();
        const cid = btn.dataset.expandConcept;
        if (STATE.conceptExpanded.has(cid)) STATE.conceptExpanded.delete(cid);
        else STATE.conceptExpanded.add(cid);
        render();
      })
    );
    root.querySelectorAll("[data-star-concept]").forEach((btn) =>
      btn.addEventListener("click", (e) => {
        e.stopPropagation();
        toggleStarConcept(btn.dataset.starConcept);
        render();
      })
    );
    root.querySelectorAll("[data-open-stock]").forEach((el) =>
      el.addEventListener("click", (e) => {
        e.stopPropagation();
        const [cid, code] = el.dataset.openStock.split("|");
        openLeaderLightbox(cid, code);
      })
    );
    root.querySelectorAll("[data-direct-stock]").forEach((el) =>
      el.addEventListener("click", (e) => {
        e.stopPropagation();
        const st = stockByCode.get(el.dataset.directStock);
        if (st) openLightbox([st], 0, null, STATE.market);
      })
    );
    root.querySelectorAll("[data-open-concept]").forEach((el) =>
      el.addEventListener("click", () => jumpToConceptWall(el.dataset.openConcept))
    );
    root.querySelectorAll("[data-tv-concept]").forEach((btn) =>
      btn.addEventListener("click", (e) => {
        e.stopPropagation();
        const cid = btn.dataset.tvConcept;
        const c = allConcepts.find((x) => x.concept_id === cid);
        if (!c) return;
        const memSet = new Set(c.members || []);
        const memStocks = md.stocks.filter((s) => memSet.has(s.code)).sort((a, b) => b.rs - a.rs);
        exportTradingViewWatchlist(memStocks, `${STATE.market}_${c.name}`);
      })
    );
    root.querySelectorAll("[data-pair-jump]").forEach((el) =>
      el.addEventListener("click", () => {
        const idx = el.dataset.pairJump.indexOf(":");
        const mkt = el.dataset.pairJump.slice(0, idx);
        const cid = el.dataset.pairJump.slice(idx + 1);
        jumpToConceptWall(cid, mkt);
      })
    );
  }

  // =========================================================================
  // View 2: RS Ranking & Verbatim RS Scanner V2 Chart Wall (with V2 Universe + Multi-Concept Picker)
  // =========================================================================
  function buildConceptPickerBodyHTML(md, cIndex) {
    const pq = STATE.conceptPickerSearch.trim().toLowerCase();
    // Reverse search concepts by stock code or stock name across ALL stocks + bilingual concept aliases
    let matchedConceptIdsByStock = null;
    const matchedStocks = [];
    if (pq) {
      matchedConceptIdsByStock = new Set();
      for (const s of md.stocks) {
        if (s.code.toLowerCase().includes(pq) || s.name.toLowerCase().includes(pq)) {
          if (s.concepts && s.concepts.length) {
            matchedStocks.push(s);
            s.concepts.forEach((cid) => matchedConceptIdsByStock.add(cid));
          }
        }
      }
    }

    const matches = (c) => {
      if (!pq) return true;
      const aliasStr = (c.aliases || []).join(" ");
      const selfMatch = `${c.name} ${c.name_en || ""} ${aliasStr} ${c.category} ${c.concept_id}`.toLowerCase().includes(pq);
      const stockMatch = matchedConceptIdsByStock && matchedConceptIdsByStock.has(c.concept_id);
      return selfMatch || stockMatch;
    };

    const byCat = new Map();
    const starredItems = [];
    for (const c of cIndex) {
      if (!matches(c)) continue;
      if (STATE.starredConcepts.has(c.concept_id)) starredItems.push(c);
      if (!byCat.has(c.category)) byCat.set(c.category, []);
      byCat.get(c.category).push(c);
    }

    if (!byCat.size) {
      return `<div class="muted center" style="padding:18px">找不到符合「${esc(STATE.conceptPickerSearch)}」的概念族群</div>`;
    }

    const selectedSet = new Set(STATE.rsConcepts);
    const renderGroup = (cat, items, isStarGroup = false) => {
      const collapsed = !pq && !isStarGroup && STATE.conceptPickerCollapsed.has(cat);
      const selInCat = items.filter((c) => selectedSet.has(c.concept_id)).length;
      const itemsHtml = collapsed
        ? ""
        : `<div class="cp-cat-items">${items
            .map((c) => {
              const isSel = selectedSet.has(c.concept_id);
              const isStar = STATE.starredConcepts.has(c.concept_id);
              return `<div class="cp-item ${isSel ? "selected" : ""}" data-cp-toggle="${esc(c.concept_id)}">
                <span class="cp-item-name">
                  <input type="checkbox" ${isSel ? "checked" : ""} tabindex="-1" style="pointer-events:none;margin:0"/>
                  <span title="${esc(c.name)}${c.name_en ? " / " + esc(c.name_en) : ""}">${esc(c.name)}</span>
                </span>
                <span class="cp-item-meta num">
                  <button class="star-btn ${isStar ? "starred" : ""}" data-cp-star="${esc(c.concept_id)}" style="font-size:13px;padding:0 2px" title="收藏概念">${isStar ? "★" : "☆"}</button>
                  <span class="muted">${c.count}</span>
                  <span class="${c.avg_rs >= 70 ? "pos" : c.avg_rs < 45 ? "neg" : "subtext"}" style="font-weight:700">${Math.round(c.avg_rs)}</span>
                </span>
              </div>`;
            })
            .join("")}</div>`;
      return `<div class="cp-cat-group">
        <button class="cp-cat-head" data-cp-cat="${esc(cat)}">
          <span>${collapsed ? "▸" : "▾"} ${esc(cat)} ${selInCat ? `<span class="tag lead">已選 ${selInCat}</span>` : ""}</span>
          <span class="subtext num">${items.length} 族群</span>
        </button>
        ${itemsHtml}
      </div>`;
    };

    const stockHintHtml = (pq && matchedStocks.length)
      ? `<div class="subtext" style="padding:2px 4px 4px">個股反查：${matchedStocks.slice(0, 3).map((s) => `<strong>${esc(s.code)} ${esc(s.name)}</strong> (${s.concepts.length})`).join(" · ")}${matchedStocks.length > 3 ? ` 等 ${matchedStocks.length} 檔` : ""}</div>`
      : "";

    const parts = [stockHintHtml];
    if (starredItems.length) parts.push(renderGroup("★ 已收藏概念", starredItems, true));
    for (const [cat, items] of byCat.entries()) parts.push(renderGroup(cat, items, false));
    return parts.join("");
  }

  function renderRSRanking(root) {
    const md = currentMarketData();
    if (!md) return;

    const cIndex = md.concept_index || [];
    const cMap = conceptMapFor(STATE.market);
    const sectors = [...new Set(md.stocks.map((s) => s.sector))].sort();
    const subs = [...new Set(md.stocks.filter((s) => STATE.rsSector === "ALL" || s.sector === STATE.rsSector).map((s) => s.sub_industry).filter(Boolean))].sort();

    // Universe tier counts
    const cntAll = md.stocks.length;
    const cntLiquid = md.stocks.filter((s) => s.liquid !== false).length;
    const cntLarge = md.stocks.filter((s) => s.cap_tier === "large").length;
    const cntMidSmall = md.stocks.filter((s) => s.cap_tier !== "large").length;
    const cntUncat = md.stocks.filter((s) => !(s.concepts && s.concepts.length)).length;
    const cntUncatRs80 = md.stocks.filter((s) => s.rs >= 80 && !(s.concepts && s.concepts.length)).length;

    const q = STATE.rsSearch.trim().toLowerCase();
    const selConcepts = STATE.rsConcepts;
    let list = md.stocks.filter((s) => {
      if (STATE.rsUniverse === "liquid" && s.liquid === false) return false;
      if (STATE.rsUniverse === "large" && s.cap_tier !== "large") return false;
      if (STATE.rsUniverse === "midsmall" && s.cap_tier === "large") return false;
      if (STATE.rsSector !== "ALL" && s.sector !== STATE.rsSector) return false;
      if (STATE.rsSub !== "ALL" && s.sub_industry !== STATE.rsSub) return false;
      if (STATE.rsUncatRs80) {
        if (s.rs < 80 || (s.concepts && s.concepts.length > 0)) return false;
      } else if (STATE.rsUncategorized) {
        if (s.concepts && s.concepts.length > 0) return false;
      } else if (selConcepts.length > 0) {
        const sc = s.concepts || [];
        if (STATE.rsConceptMode === "AND") {
          if (!selConcepts.every((cid) => sc.includes(cid))) return false;
        } else {
          if (!selConcepts.some((cid) => sc.includes(cid))) return false;
        }
      }
      if (s.rs < STATE.rsFloor) return false;
      if (STATE.rsOnly1h && !s.has_1h) return false;
      if (STATE.rsWatchlistOnly && !STATE.watchlist.has(watchKey(STATE.market, s.code))) return false;
      if (q) {
        const cNames = (s.concepts || []).map((cid) => {
          const ci = cMap.get(cid);
          return ci ? `${ci.name} ${ci.name_en || ""} ${(ci.aliases || []).join(" ")}` : "";
        }).join(" ").toLowerCase();
        if (!s.code.toLowerCase().includes(q) && !s.name.toLowerCase().includes(q) && !(s.sub_industry || "").toLowerCase().includes(q) && !cNames.includes(q)) return false;
      }
      return true;
    });

    const sortMap = {
      rs: (a, b) => b.rs - a.rs || b.rs_raw - a.rs_raw,
      rs_d5: (a, b) => b.rs_d5 - a.rs_d5 || b.rs - a.rs,
      rs_d20: (a, b) => b.rs_d20 - a.rs_d20 || b.rs - a.rs,
      rank_d5: (a, b) => b.rank_d5 - a.rank_d5,
      turnover: (a, b) => b.turnover - a.turnover,
      rvol: (a, b) => b.rvol - a.rvol,
      dist_52w: (a, b) => b.dist_52w - a.dist_52w,
      ret_1d: (a, b) => (b.ret_1d || 0) - (a.ret_1d || 0),
    };
    list.sort(sortMap[STATE.rsSort] || sortMap.rs);

    const tfSelectHtml = (id, cur) => `
      <select id="${id}" style="padding:4px 7px">
        <option value="15m" disabled>15M (未收錄)</option>
        <option value="30m" disabled>30M (未收錄)</option>
        <option value="1h" ${cur === "1h" ? "selected" : ""}>1H</option>
        <option value="4h" ${cur === "4h" ? "selected" : ""}>4H</option>
        <option value="1d" ${cur === "1d" ? "selected" : ""}>1D</option>
        <option value="1w" ${cur === "1w" ? "selected" : ""}>1W</option>
      </select>`;

    const hasAnyFilter = STATE.rsSector !== "ALL" || STATE.rsSub !== "ALL" || selConcepts.length > 0 || STATE.rsUncategorized || STATE.rsUncatRs80 || STATE.rsFloor > 0 || STATE.rsOnly1h || STATE.rsWatchlistOnly || STATE.rsSearch.trim() !== "";
    const activeHeadingPrefix = selConcepts.length === 1
      ? `${esc(cMap.get(selConcepts[0])?.name || selConcepts[0])}｜`
      : STATE.rsUncatRs80
      ? "RS≥80 未分類｜"
      : STATE.rsUncategorized
      ? "未分類個股｜"
      : STATE.rsSector !== "ALL"
      ? `${esc(STATE.rsSector)}｜`
      : "";

    const originBackLabel = STATE.sectorWallOrigin?.view === "concepts"
      ? "返回概念輪動"
      : STATE.sectorWallOrigin?.view === "breadth"
      ? "返回市場廣度"
      : STATE.sectorWallOrigin
      ? "返回市場與板塊"
      : "返回全部個股";

    const activeChipsHtml = hasAnyFilter ? `
      <div class="active-filter-chips">
        ${STATE.rsSector !== "ALL" ? `<span class="filter-chip">板塊：${esc(STATE.rsSector)} <button data-rm-sector title="移除">×</button></span>` : ""}
        ${STATE.rsSub !== "ALL" ? `<span class="filter-chip">次產業：${esc(STATE.rsSub)} <button data-rm-sub title="移除">×</button></span>` : ""}
        ${STATE.rsUncatRs80 ? `<span class="filter-chip">RS≥80 未分類 (${cntUncatRs80}) <button id="rmUncatRs80Chip" title="移除">×</button></span>` : ""}
        ${STATE.rsUncategorized && !STATE.rsUncatRs80 ? `<span class="filter-chip">未分類股票 (${cntUncat}) <button id="rmUncatChip" title="移除">×</button></span>` : ""}
        ${selConcepts.map((cid) => `<span class="filter-chip">${esc(cMap.get(cid)?.name || cid)} <button data-rm-concept="${esc(cid)}" title="移除">×</button></span>`).join("")}
        ${selConcepts.length > 1 ? `<span class="tag">${STATE.rsConceptMode === "AND" ? "交集 AND" : "聯集 OR"}</span>` : ""}
        ${selConcepts.length === 1 ? `<button class="btn sm" id="goConceptPageBtn" title="前往概念輪動頁檢視此族群指標">前往概念輪動 ↗</button>` : ""}
        ${STATE.rsWatchlistOnly ? `<button class="btn sm" id="syncFav1hBtn" title="複製收藏清單以同步至每日 1H 優先排程">同步收藏 1H ↗</button>` : ""}
        <button class="btn sm" id="clearAllFiltersBtn">✕ 清除全部篩選</button>
      </div>` : "";

    const pickerBtnLabel = STATE.rsUncatRs80
      ? `RS≥80 未分類 (${cntUncatRs80})`
      : STATE.rsUncategorized
      ? "概念：未分類"
      : selConcepts.length
      ? `概念族群 (${selConcepts.length}) ▾`
      : `概念族群 (${cIndex.length}) ▾`;

    root.innerHTML = `
      <div class="section-head">
        <div class="ctrl-row">
          ${STATE.sectorWallOrigin || STATE.rsSector !== "ALL" || selConcepts.length > 0 ? `<button class="btn primary" id="returnSectorBtn">← ${originBackLabel}</button>` : ""}
          <h1 class="section-title">${activeHeadingPrefix}RS 相對強度圖牆 <span class="tag">${list.length} / ${cntAll} 檔</span></h1>
        </div>
        <div class="ctrl-row">
          <div class="segmented">
            <button class="seg-btn ${STATE.rsMode === "wall" ? "active" : ""}" data-rsmode="wall">圖牆模式</button>
            <button class="seg-btn ${STATE.rsMode === "table" ? "active" : ""}" data-rsmode="table">排行表格</button>
          </div>
          <button class="btn primary" id="exportTvBtn">匯出 TradingView 清單</button>
        </div>
      </div>

      <section class="wall-toolbar rs-wall-toolbar">
        <!-- Row 0: V2.1 Universe Tier & Searchable Multi-Concept Picker -->
        <div class="wall-toolbar-row rs-primary-row">
          <div class="ctrl-row rs-scope-row">
            <div class="segmented" title="底層 RS 分數永遠以全市場母體計算，此處僅切換前端顯示範圍">
              <button class="seg-btn ${STATE.rsUniverse === "liquid" ? "active" : ""}" data-rsuniv="liquid">流動性 (${cntLiquid})</button>
              <button class="seg-btn ${STATE.rsUniverse === "all" ? "active" : ""}" data-rsuniv="all">全市場 (${cntAll})</button>
              <button class="seg-btn ${STATE.rsUniverse === "large" ? "active" : ""}" data-rsuniv="large">大型股 (${cntLarge})</button>
              <button class="seg-btn ${STATE.rsUniverse === "midsmall" ? "active" : ""}" data-rsuniv="midsmall">中小型 (${cntMidSmall})</button>
            </div>

            <div class="concept-picker-wrap" id="conceptPickerWrap">
              <button class="btn ${selConcepts.length || STATE.rsUncategorized || STATE.rsUncatRs80 ? "primary" : ""}" id="conceptPickerBtn">${pickerBtnLabel}</button>
              <div class="concept-picker-panel ${STATE.conceptPickerOpen ? "open" : ""}" id="conceptPickerPanel">
                <div class="cp-header">
                  <div class="cp-search-row">
                    <input type="search" id="cpSearchInput" placeholder="搜尋概念／中英文縮寫／個股代號反查..." value="${esc(STATE.conceptPickerSearch)}" autocomplete="off"/>
                    <button class="btn sm" id="cpCloseBtn">✕</button>
                  </div>
                  <div class="cp-tools-row">
                    <div class="ctrl-row">
                      <span class="subtext">多選：</span>
                      <div class="segmented">
                        <button class="seg-btn ${STATE.rsConceptMode === "OR" ? "active" : ""}" data-cpmode="OR">聯集 OR</button>
                        <button class="seg-btn ${STATE.rsConceptMode === "AND" ? "active" : ""}" data-cpmode="AND">交集 AND</button>
                      </div>
                    </div>
                    <div class="ctrl-row">
                      <button class="btn sm ${STATE.rsUncategorized && !STATE.rsUncatRs80 ? "primary" : ""}" id="cpUncatBtn">未分類 (${cntUncat})</button>
                      <button class="btn sm ${STATE.rsUncatRs80 ? "primary" : ""}" id="cpUncatRs80Btn" title="找出 RS≥80 但尚未歸類概念之強勢股">RS≥80 未分類 (${cntUncatRs80})</button>
                      <button class="btn sm" id="cpClearBtn">清除</button>
                    </div>
                  </div>
                </div>
                <div class="cp-body" id="cpBody">${buildConceptPickerBodyHTML(md, cIndex)}</div>
              </div>
            </div>
          </div>

          <div class="ctrl-row rs-search-row">
            <select id="rsSortSel">
              <option value="rs" ${STATE.rsSort === "rs" ? "selected" : ""}>排序：RS 分數</option>
              <option value="rs_d5" ${STATE.rsSort === "rs_d5" ? "selected" : ""}>排序：RS 5D 變化</option>
              <option value="rs_d20" ${STATE.rsSort === "rs_d20" ? "selected" : ""}>排序：RS 20D 變化</option>
              <option value="rank_d5" ${STATE.rsSort === "rank_d5" ? "selected" : ""}>排序：排名進步</option>
              <option value="turnover" ${STATE.rsSort === "turnover" ? "selected" : ""}>排序：成交額</option>
              <option value="rvol" ${STATE.rsSort === "rvol" ? "selected" : ""}>排序：RVOL</option>
              <option value="dist_52w" ${STATE.rsSort === "dist_52w" ? "selected" : ""}>排序：距52W高</option>
              <option value="ret_1d" ${STATE.rsSort === "ret_1d" ? "selected" : ""}>排序：1D漲跌幅</option>
            </select>
            <input type="search" id="rsSearchInput" placeholder="搜尋代號／名稱／概念..." value="${esc(STATE.rsSearch)}" style="width:180px"/>
            <button class="btn ${STATE.rsWatchlistOnly ? "primary" : ""}" id="rsWatchBtn">★ 收藏 (${[...STATE.watchlist].filter((k) => k.startsWith(STATE.market + ":")).length})</button>
          </div>
        </div>

        <!-- Row 1: Sector, Sub-Industry, RS Floor & 1H Toggle -->
        <button class="btn rs-fold-toggle" type="button" data-rs-fold="filters" aria-controls="rsAdvancedFilters" aria-expanded="${STATE.rsMobileFiltersOpen}">進階篩選 <span class="rs-fold-summary">${STATE.rsFloor ? `RS≥${STATE.rsFloor}` : "全部RS"}${STATE.rsOnly1h ? " · 僅1H" : ""}${STATE.rsSector !== "ALL" || STATE.rsSub !== "ALL" ? " · 已選板塊" : ""}</span><span class="rs-fold-arrow" aria-hidden="true">⌄</span></button>
        <div id="rsAdvancedFilters" class="wall-toolbar-row rs-fold-body ${STATE.rsMobileFiltersOpen ? "is-open" : ""}" style="border-top:1px solid var(--border);padding-top:10px">
          <div class="ctrl-row">
            <select id="rsSectorSel">
              <option value="ALL">全部 L1 板塊 (${sectors.length})</option>
              ${sectors.map((s) => `<option value="${esc(s)}" ${STATE.rsSector === s ? "selected" : ""}>${esc(s)}</option>`).join("")}
            </select>
            <select id="rsSubSel">
              <option value="ALL">全部 L2 次產業 (${subs.length})</option>
              ${subs.map((s) => `<option value="${esc(s)}" ${STATE.rsSub === s ? "selected" : ""}>${esc(s)}</option>`).join("")}
            </select>
            <div class="segmented">
              ${[0, 70, 80, 90].map((v) => `<button class="seg-btn ${STATE.rsFloor === v ? "active" : ""}" data-rsfloor="${v}">${v === 0 ? "全部RS" : "RS≥" + v}</button>`).join("")}
            </div>
            <button class="btn sm ${STATE.rsOnly1h ? "primary" : ""}" id="rsOnly1hBtn" title="僅顯示具備 1H 分時 K 線之個股">僅含 1H (${md.stocks.filter((s) => s.has_1h).length})</button>
          </div>
        </div>

        ${activeChipsHtml}

        <!-- Row 2: RS Scanner V2 Layout, Timeframe, Timezone & MA Quick Bar -->
        ${STATE.rsMode === "wall" ? `
        <button class="btn rs-fold-toggle" type="button" data-rs-fold="chart" aria-controls="rsChartLayout" aria-expanded="${STATE.rsMobileChartOpen}">圖牆設定 <span class="rs-fold-summary">${PREFS.leftTf.toUpperCase()}${PREFS.chartArrange === "single" ? "" : " / " + PREFS.rightTf.toUpperCase()} · ${PREFS.chartTheme === "cream" ? "米黃" : "深色"}</span><span class="rs-fold-arrow" aria-hidden="true">⌄</span></button>
        <div id="rsChartLayout" class="wall-toolbar-row rs-fold-body ${STATE.rsMobileChartOpen ? "is-open" : ""}" style="border-top:1px solid var(--border);padding-top:10px">
          <div class="ctrl-row">
            <div class="control-group">
              <span>每排:</span>
              ${[1, 2, 3, 4].map((n) => `<button class="seg-btn ${PREFS.cardsPerRow === n ? "active" : ""}" data-qcols="${n}">${n}</button>`).join("")}
            </div>
            <div class="control-group">
              <span>圖高:</span>
              <button class="seg-btn ${PREFS.chartHeight === "sm" ? "active" : ""}" data-qch="sm">小</button>
              <button class="seg-btn ${PREFS.chartHeight === "md" ? "active" : ""}" data-qch="md">中</button>
              <button class="seg-btn ${PREFS.chartHeight === "lg" ? "active" : ""}" data-qch="lg">大</button>
            </div>
            <div class="control-group">
              <span>排列:</span>
              <button class="seg-btn ${PREFS.chartArrange === "side" ? "active" : ""}" data-qarr="side">並排</button>
              <button class="seg-btn ${PREFS.chartArrange === "stack" ? "active" : ""}" data-qarr="stack">上下</button>
              <button class="seg-btn ${PREFS.chartArrange === "single" ? "active" : ""}" data-qarr="single">單圖</button>
            </div>
            <div class="control-group">
              <span>左</span>${tfSelectHtml("quickLeftTf", PREFS.leftTf)}
              ${PREFS.chartArrange !== "single" ? `<span>右</span>${tfSelectHtml("quickRightTf", PREFS.rightTf)}` : ""}
            </div>
          </div>
          <div class="ctrl-row">
            <select id="quickTzSel" title="顯示時區">
              <option value="Asia/Taipei" ${PREFS.timezone === "Asia/Taipei" ? "selected" : ""}>時區：台北 TST</option>
              <option value="America/New_York" ${PREFS.timezone === "America/New_York" ? "selected" : ""}>時區：美東 ET</option>
              <option value="EXCHANGE" ${PREFS.timezone === "EXCHANGE" ? "selected" : ""}>時區：交易所時間</option>
              <option value="UTC" ${PREFS.timezone === "UTC" ? "selected" : ""}>時區：UTC</option>
              <option value="LOCAL" ${PREFS.timezone === "LOCAL" ? "selected" : ""}>時區：本機</option>
            </select>
            <button class="btn" id="quickChartThemeBtn">${PREFS.chartTheme === "cream" ? "☀️ 米黃 K線" : "🌙 深色 K線"}</button>
            <button class="btn" id="quickMaBtn">${esc(maShortSummary())} ⚙</button>
            <button class="btn" id="quickSpikeBtn" title="設定突兀量 K 棒標記及倍數">${PREFS.showSuddenVol ? `⚡ 突兀量 ${PREFS.mult1}x/${PREFS.mult2}x` : "突兀量 關閉"} ⚙</button>
          </div>
        </div>` : ""}
      </section>

      <div id="rsContent"></div>`;

    root.querySelectorAll("[data-rs-fold]").forEach((btn) => btn.addEventListener("click", (e) => {
      e.stopPropagation();
      const key = btn.dataset.rsFold === "filters" ? "rsMobileFiltersOpen" : "rsMobileChartOpen";
      STATE[key] = !STATE[key];
      btn.setAttribute("aria-expanded", String(STATE[key]));
      document.getElementById(btn.getAttribute("aria-controls"))?.classList.toggle("is-open", STATE[key]);
    }));

    // Bind Concept Picker events (in-place search redraw for 60fps typing!)
    const bindPickerItems = () => {
      const body = document.getElementById("cpBody");
      if (!body) return;
      body.querySelectorAll("[data-cp-cat]").forEach((btn) =>
        btn.addEventListener("click", (e) => {
          e.stopPropagation();
          const cat = btn.dataset.cpCat;
          if (STATE.conceptPickerCollapsed.has(cat)) STATE.conceptPickerCollapsed.delete(cat);
          else STATE.conceptPickerCollapsed.add(cat);
          body.innerHTML = buildConceptPickerBodyHTML(md, cIndex);
          bindPickerItems();
        })
      );
      body.querySelectorAll("[data-cp-star]").forEach((btn) =>
        btn.addEventListener("click", (e) => {
          e.stopPropagation();
          toggleStarConcept(btn.dataset.cpStar);
          body.innerHTML = buildConceptPickerBodyHTML(md, cIndex);
          bindPickerItems();
        })
      );
      body.querySelectorAll("[data-cp-toggle]").forEach((el) =>
        el.addEventListener("click", (e) => {
          e.stopPropagation();
          const cid = el.dataset.cpToggle;
          STATE.rsUncategorized = false;
          STATE.rsUncatRs80 = false;
          if (STATE.rsConcepts.includes(cid)) {
            STATE.rsConcepts = STATE.rsConcepts.filter((x) => x !== cid);
          } else {
            STATE.rsConcepts = [...STATE.rsConcepts, cid];
          }
          STATE.rsWallLimit = 16;
          STATE.rsTablePage = 1;
          render();
        })
      );
    };
    bindPickerItems();

    document.getElementById("conceptPickerBtn")?.addEventListener("click", (e) => {
      e.stopPropagation();
      STATE.conceptPickerOpen = !STATE.conceptPickerOpen;
      const panel = document.getElementById("conceptPickerPanel");
      panel?.classList.toggle("open", STATE.conceptPickerOpen);
      if (STATE.conceptPickerOpen) document.getElementById("cpSearchInput")?.focus();
    });
    document.getElementById("conceptPickerPanel")?.addEventListener("click", (e) => e.stopPropagation());
    document.getElementById("cpCloseBtn")?.addEventListener("click", () => {
      STATE.conceptPickerOpen = false;
      document.getElementById("conceptPickerPanel")?.classList.remove("open");
    });
    document.getElementById("cpSearchInput")?.addEventListener("input", (e) => {
      STATE.conceptPickerSearch = e.target.value;
      const body = document.getElementById("cpBody");
      if (body) {
        body.innerHTML = buildConceptPickerBodyHTML(md, cIndex);
        bindPickerItems();
      }
    });
    root.querySelectorAll("[data-cpmode]").forEach((b) =>
      b.addEventListener("click", () => {
        STATE.rsConceptMode = b.dataset.cpmode;
        STATE.rsWallLimit = 16;
        STATE.rsTablePage = 1;
        render();
      })
    );
    document.getElementById("cpUncatBtn")?.addEventListener("click", () => {
      STATE.rsUncategorized = !(STATE.rsUncategorized && !STATE.rsUncatRs80);
      STATE.rsUncatRs80 = false;
      if (STATE.rsUncategorized) STATE.rsConcepts = [];
      STATE.conceptPickerOpen = false;
      STATE.rsWallLimit = 16;
      STATE.rsTablePage = 1;
      render();
    });
    document.getElementById("cpUncatRs80Btn")?.addEventListener("click", () => {
      STATE.rsUncatRs80 = !STATE.rsUncatRs80;
      STATE.rsUncategorized = STATE.rsUncatRs80;
      if (STATE.rsUncatRs80) {
        STATE.rsConcepts = [];
        STATE.rsUniverse = "all";
      }
      STATE.conceptPickerOpen = false;
      STATE.rsWallLimit = 16;
      STATE.rsTablePage = 1;
      render();
    });
    document.getElementById("cpClearBtn")?.addEventListener("click", () => {
      STATE.rsConcepts = [];
      STATE.rsUncategorized = false;
      STATE.rsUncatRs80 = false;
      STATE.conceptPickerSearch = "";
      STATE.rsWallLimit = 16;
      STATE.rsTablePage = 1;
      render();
    });

    // Active filter chip removals & clear all
    root.querySelector("[data-rm-sector]")?.addEventListener("click", () => { STATE.rsSector = "ALL"; STATE.rsSub = "ALL"; render(); });
    root.querySelector("[data-rm-sub]")?.addEventListener("click", () => { STATE.rsSub = "ALL"; render(); });
    document.getElementById("rmUncatChip")?.addEventListener("click", () => { STATE.rsUncategorized = false; STATE.rsUncatRs80 = false; render(); });
    document.getElementById("rmUncatRs80Chip")?.addEventListener("click", () => { STATE.rsUncatRs80 = false; STATE.rsUncategorized = false; render(); });
    document.getElementById("syncFav1hBtn")?.addEventListener("click", openIntegrityModal);
    root.querySelectorAll("[data-rm-concept]").forEach((btn) =>
      btn.addEventListener("click", () => {
        STATE.rsConcepts = STATE.rsConcepts.filter((x) => x !== btn.dataset.rmConcept);
        STATE.rsWallLimit = 16;
        STATE.rsTablePage = 1;
        render();
      })
    );
    document.getElementById("goConceptPageBtn")?.addEventListener("click", () => {
      const c = cMap.get(STATE.rsConcepts[0]);
      STATE.conceptTab = "rank";
      STATE.conceptCategory = c?.category || "ALL";
      STATE.conceptStateFilter = "ALL";
      STATE.conceptSearch = c?.name || "";
      STATE.view = "concepts";
      render();
    });
    document.getElementById("clearAllFiltersBtn")?.addEventListener("click", () => {
      STATE.rsSector = "ALL";
      STATE.rsSub = "ALL";
      STATE.rsConcepts = [];
      STATE.rsUncategorized = false;
      STATE.rsUncatRs80 = false;
      STATE.rsFloor = 0;
      STATE.rsOnly1h = false;
      STATE.rsWatchlistOnly = false;
      STATE.rsSearch = "";
      STATE.conceptPickerSearch = "";
      STATE.conceptPickerOpen = false;
      STATE.rsWallLimit = 16;
      STATE.rsTablePage = 1;
      render();
    });

    // Bind standard filter events
    document.getElementById("returnSectorBtn")?.addEventListener("click", returnFromSectorWall);
    root.querySelectorAll("[data-rsmode]").forEach((b) => b.addEventListener("click", () => { STATE.rsMode = b.dataset.rsmode; STATE.rsTablePage = 1; render(); }));
    root.querySelectorAll("[data-rsuniv]").forEach((b) => b.addEventListener("click", () => { STATE.rsUniverse = b.dataset.rsuniv; STATE.rsWallLimit = 16; STATE.rsTablePage = 1; render(); }));
    root.querySelectorAll("[data-rsfloor]").forEach((b) => b.addEventListener("click", () => { STATE.rsFloor = Number(b.dataset.rsfloor); STATE.rsWallLimit = 16; STATE.rsTablePage = 1; render(); }));
    document.getElementById("rsOnly1hBtn").addEventListener("click", () => { STATE.rsOnly1h = !STATE.rsOnly1h; STATE.rsWallLimit = 16; STATE.rsTablePage = 1; render(); });
    document.getElementById("rsSectorSel").addEventListener("change", (e) => { STATE.rsSector = e.target.value; STATE.rsSub = "ALL"; STATE.rsWallLimit = 16; STATE.rsTablePage = 1; render(); });
    document.getElementById("rsSubSel").addEventListener("change", (e) => { STATE.rsSub = e.target.value; STATE.rsWallLimit = 16; STATE.rsTablePage = 1; render(); });
    document.getElementById("rsSortSel").addEventListener("change", (e) => { STATE.rsSort = e.target.value; STATE.rsTablePage = 1; render(); });
    document.getElementById("rsSearchInput").addEventListener("input", (e) => { STATE.rsSearch = e.target.value; STATE.rsTablePage = 1; render(); });
    document.getElementById("rsWatchBtn").addEventListener("click", () => { STATE.rsWatchlistOnly = !STATE.rsWatchlistOnly; STATE.rsTablePage = 1; render(); });
    document.getElementById("exportTvBtn").addEventListener("click", () => {
      const suffix = selConcepts.length === 1 ? (cMap.get(selConcepts[0])?.name || selConcepts[0]) : `rs${STATE.rsFloor}`;
      exportTradingViewWatchlist(list, `${STATE.market}_${suffix}`);
    });

    // Quick Chart Wall Controls (RS Scanner V2 parity, auto-persisted)
    root.querySelectorAll("[data-qcols]").forEach((b) => b.addEventListener("click", () => {
      PREFS.cardsPerRow = Number(b.dataset.qcols);
      savePrefs();
      applyWallContainerClasses();
      window.MRCharts.redrawAllCanvases(PREFS);
      render();
    }));
    root.querySelectorAll("[data-qch]").forEach((b) => b.addEventListener("click", () => {
      PREFS.chartHeight = b.dataset.qch;
      savePrefs();
      applyWallContainerClasses();
      window.MRCharts.redrawAllCanvases(PREFS);
      render();
    }));
    root.querySelectorAll("[data-qarr]").forEach((b) => b.addEventListener("click", () => {
      PREFS.chartArrange = b.dataset.qarr;
      savePrefs();
      render();
    }));
    document.getElementById("quickLeftTf")?.addEventListener("change", (e) => { PREFS.leftTf = e.target.value; savePrefs(); render(); });
    document.getElementById("quickRightTf")?.addEventListener("change", (e) => { PREFS.rightTf = e.target.value; savePrefs(); render(); });
    document.getElementById("quickTzSel")?.addEventListener("change", (e) => {
      PREFS.timezone = e.target.value;
      savePrefs();
      window.MRCharts.redrawAllCanvases(PREFS);
    });
    document.getElementById("quickChartThemeBtn")?.addEventListener("click", () => {
      PREFS.chartTheme = PREFS.chartTheme === "dark" ? "cream" : "dark";
      savePrefs();
      document.getElementById("quickChartThemeBtn").textContent = PREFS.chartTheme === "cream" ? "☀️ 米黃 K線" : "🌙 深色 K線";
      const summary = root.querySelector("[data-rs-fold=chart] .rs-fold-summary");
      if (summary) summary.textContent = `${PREFS.leftTf.toUpperCase()}${PREFS.chartArrange === "single" ? "" : " / " + PREFS.rightTf.toUpperCase()} · ${PREFS.chartTheme === "cream" ? "米黃" : "深色"}`;
      window.MRCharts.redrawAllCanvases(PREFS);
    });
    document.getElementById("quickMaBtn")?.addEventListener("click", openChartSettingsModal);
    document.getElementById("quickSpikeBtn")?.addEventListener("click", openChartSettingsModal);

    const content = document.getElementById("rsContent");
    if (STATE.rsMode === "wall") {
      const slice = list.slice(0, STATE.rsWallLimit);
      content.innerHTML = `<div id="mainChartWall"></div>
        ${list.length > STATE.rsWallLimit ? `<div style="text-align:center;margin-top:18px"><button class="btn primary" id="loadMoreWall">載入更多圖卡（已顯示 ${slice.length} / ${list.length}）</button></div>` : ""}`;
      mountChartWall(document.getElementById("mainChartWall"), slice, STATE.market, list);
      document.getElementById("loadMoreWall")?.addEventListener("click", () => {
        STATE.rsWallLimit += 16;
        render();
      });
    } else {
      const totalPages = Math.max(1, Math.ceil(list.length / STATE.rsTablePerPage));
      STATE.rsTablePage = Math.max(1, Math.min(totalPages, STATE.rsTablePage));
      const pStart = (STATE.rsTablePage - 1) * STATE.rsTablePerPage;
      const pageSlice = list.slice(pStart, pStart + STATE.rsTablePerPage);

      content.innerHTML = renderRSTableHTML(pageSlice, STATE.market, STATE.rsTablePage, totalPages, list.length);
      content.querySelectorAll("[data-star]").forEach((btn) =>
        btn.addEventListener("click", (e) => { e.stopPropagation(); toggleWatch(STATE.market, btn.dataset.star); render(); })
      );
      content.querySelectorAll("[data-open-stock]").forEach((tr) =>
        tr.addEventListener("click", () => {
          const idx = list.findIndex((x) => x.code === tr.dataset.openStock);
          if (idx >= 0) openLightbox(list, idx, null, STATE.market);
        })
      );
      content.querySelector("#tbPrevBtn")?.addEventListener("click", () => { STATE.rsTablePage = Math.max(1, STATE.rsTablePage - 1); render(); window.scrollTo({ top: 0, behavior: "smooth" }); });
      content.querySelector("#tbNextBtn")?.addEventListener("click", () => { STATE.rsTablePage = Math.min(totalPages, STATE.rsTablePage + 1); render(); window.scrollTo({ top: 0, behavior: "smooth" }); });
    }
  }

  function applyWallContainerClasses() {
    document.querySelectorAll("[data-wall-grid]").forEach((el) => {
      el.className = `cards-cols-${PREFS.cardsPerRow} chart-h-${PREFS.chartHeight}`;
    });
  }

  function mountChartWall(container, stocks, market, fullListForLightbox = null) {
    if (!container) return;
    if (!stocks.length) {
      container.innerHTML = `<div class="panel"><div class="panel-body muted">無符合篩選條件的標的。</div></div>`;
      return;
    }

    const isCrypto = market === "crypto";
    const leftTf = isCrypto ? (PREFS.cryptoLeftTf || "4h") : PREFS.leftTf;
    const rightTf = isCrypto ? (PREFS.cryptoRightTf || "30m") : PREFS.rightTf;
    const tfs = PREFS.chartArrange === "single" ? [leftTf] : [leftTf, rightTf];
    const innerGridCls = PREFS.chartArrange === "side" && tfs.length === 2 ? "chart-grid-2" : "chart-grid-1";
    const creamCls = PREFS.chartTheme === "cream" ? "cream-chart" : "";
    const lbSource = fullListForLightbox || stocks;
    const cMap = isCrypto ? new Map() : conceptMapFor(market);

    container.setAttribute("data-wall-grid", "1");
    container.className = `cards-cols-${PREFS.cardsPerRow} chart-h-${PREFS.chartHeight}`;

    container.innerHTML = stocks
      .map((s) => {
        const starred = STATE.watchlist.has(watchKey(market, s.code));
        const panesHtml = tfs
          .map(
            (tf) => `
            <div class="chart-box ${creamCls}" data-pane-tf="${tf}" data-pane-code="${esc(s.code)}" title="雙擊放大檢視 ${tf.toUpperCase()}；按住拖曳可平移">
              <div class="chart-skeleton">載入 ${esc(s.code)} ${tf.toUpperCase()}...</div>
              <canvas class="kline-canvas" data-tf="${tf}" data-code="${esc(s.code)}"></canvas>
            </div>`
          )
          .join("");

        if (isCrypto) {
          const patTags = (s.patterns || [])
            .map((p) => `<span class="tag ${p === "均線起漲" || p === "突破" ? "lead" : "emerge"}">${esc(p)}</span>`)
            .join("");
          const rsHighTag = s.rs_line_btc_high ? `<span class="tag gold" title="對 BTC 相對強弱線創近 90 日新高">RS線新高</span>` : "";
          const svTag = s.sudden_vol_4h ? `<span class="tag early" title="已收盤 4H 出現突兀量">4H突兀量</span>` : "";
          const oiTxt = s.oi_usdt ? `OI ${fmtTurnover(s.oi_usdt, "us")}${s.oi_chg_24h_pct != null ? ` (${s.oi_chg_24h_pct >= 0 ? "+" : ""}${s.oi_chg_24h_pct.toFixed(1)}%)` : ""}` : "";
          const fundTxt = s.funding_rate_pct != null ? `費率 ${s.funding_rate_pct >= 0 ? "+" : ""}${s.funding_rate_pct.toFixed(4)}%` : "";
          const pxStr = window.MRCharts.formatPrice(s.close);
          return `
            <article class="rs-card" data-card-code="${esc(s.code)}">
              <div class="rs-card-row1">
                <div class="rs-card-id">
                  <button class="star-btn ${starred ? "on" : ""}" data-star="${esc(s.code)}" title="收藏至自訂清單">${starred ? "★" : "☆"}</button>
                  <span class="rs-code mono">${esc(s.code)}</span>
                  <span class="subtext mono" title="日線 RS 排名 #${s.rs_rank}">1D</span>${rsBadge(s.rs, true)}
                  <span class="num" style="font-size:13px;font-weight:600" title="近 5 日日線 RS 變化">${fmtNum(s.rs_d5, 0, true)}</span>
                  <span class="subtext mono" title="獨立 4H RS 排名 #${s.rs_4h_rank}">4H</span>${rsBadge(s.rs_4h)}
                  ${patTags}${rsHighTag}${svTag}
                </div>
                <div class="rs-card-actions">
                  <button class="btn sm" data-zoom-code="${esc(s.code)}" title="放大檢視雙週期">🔍 放大</button>
                  <a class="tv-link" href="${tvUrl(s.tv_symbol)}" target="_blank" rel="noopener">TradingView ↗</a>
                </div>
              </div>
              <div class="rs-card-row2">
                <div class="rs-card-meta-left">
                  <span class="tag mono" style="font-weight:700;background:rgba(217,173,88,.24);border:1px solid #D9AD58;color:var(--text)">24H量 ${fmtTurnover(s.quote_vol_24h, "us")}</span>
                  <span class="muted">相對BTC 5D ${fmtPct(s.rel_btc_5d)}</span>
                  ${s.rvol_4h != null ? `<span class="muted">RVOL 4H <strong class="num" style="color:var(--text-2)">${s.rvol_4h.toFixed(2)}x</strong></span>` : ""}
                  ${oiTxt ? `<span class="muted mono">${oiTxt}</span>` : ""}
                  ${fundTxt ? `<span class="muted mono">${fundTxt}</span>` : ""}
                </div>
                <div class="rs-price-wrap num">
                  <span>${pxStr}</span>
                  <span>${fmtPct(s.ret_24h)}</span>
                </div>
              </div>
              <div class="${innerGridCls}">${panesHtml}</div>
            </article>`;
        }

        const cids = (s.concepts || []).filter((cid) => cMap.has(cid));
        const shownCids = cids.slice(0, 3);
        const extraCids = cids.slice(3);
        const conceptsHtml = cids.length ? `
          <div class="concept-tag-row">
            ${shownCids.map((cid) => `<button class="concept-tag-pill" data-pick-concept="${esc(cid)}" title="點擊反向進入「${esc(cMap.get(cid).name)}」概念族群圖牆"># ${esc(cMap.get(cid).name)}</button>`).join("")}
            ${extraCids.length ? `<button class="concept-tag-pill" data-expand-concepts="${esc(s.code)}" title="${esc(extraCids.map((id) => cMap.get(id).name).join("、"))}">+${extraCids.length}</button>` : ""}
          </div>` : "";

        const h1Badge = s.has_1h
          ? `<span class="h1-status-tag live mono" title="1H 分時已就緒${s.h1_updated_at ? " · 更新 " + s.h1_updated_at : ""}">1H ${esc(s.h1_tier || "OK")}</span>`
          : `<span class="h1-status-tag" title="尚未收錄 1H 分時（僅顯示 1D 日線，可點 TradingView 查看分時）">僅 1D</span>`;

        return `
          <article class="rs-card" data-card-code="${esc(s.code)}">
            <div class="rs-card-row1">
              <div class="rs-card-id">
                <button class="star-btn ${starred ? "on" : ""}" data-star="${esc(s.code)}" title="收藏至自訂清單">${starred ? "★" : "☆"}</button>
                <span class="rs-code mono dex-trigger" data-dex-stock="${market}:${esc(s.code)}" title="開啟 Stock Dex 個股圖鑑">${esc(s.code)}</span>
                <span class="rs-name dex-trigger" data-dex-stock="${market}:${esc(s.code)}" title="開啟 Stock Dex 個股圖鑑">${esc(s.name)}</span>
                ${rsBadge(s.rs, true)}
                <span class="num" style="font-size:14px;font-weight:600" title="近 5 日 RS 變化">${fmtNum(s.rs_d5, 0, true)}</span>
                ${h1Badge}
              </div>
              <div class="rs-card-actions">
                <button class="btn sm" data-dex-stock="${market}:${esc(s.code)}" title="開啟 Stock Dex 個股圖鑑">📇 圖鑑</button>
                <button class="btn sm" data-zoom-code="${esc(s.code)}" title="放大檢視雙週期">🔍 放大</button>
                <a class="tv-link" href="${tvUrl(s.tv_symbol)}" target="_blank" rel="noopener">TradingView ↗</a>
              </div>
            </div>
            <div class="rs-card-row2">
              <div class="rs-card-meta-left">
                <span class="tag">${esc(s.sector)}</span>
                ${s.sub_industry ? `<span>${esc(s.sub_industry)}</span>` : ""}
                <span class="muted">板塊 RS <strong class="num" style="color:var(--text-2)">${s.sector_rs}</strong></span>
                ${dailyTurnoverBadge(s, market)}
              </div>
              <div class="rs-price-wrap num">
                <span>${s.price.toFixed(2)}</span>
                <span>${fmtPct(s.ret_1d)}</span>
              </div>
            </div>
            ${conceptsHtml}
            <div class="${innerGridCls}">${panesHtml}</div>
          </article>`;
      })
      .join("");

    // Bind card interactions
    container.querySelectorAll("[data-star]").forEach((btn) =>
      btn.addEventListener("click", (e) => {
        e.stopPropagation();
        toggleWatch(market, btn.dataset.star);
        const on = STATE.watchlist.has(watchKey(market, btn.dataset.star));
        btn.classList.toggle("on", on);
        btn.textContent = on ? "★" : "☆";
      })
    );
    container.querySelectorAll("[data-pick-concept]").forEach((btn) =>
      btn.addEventListener("click", (e) => {
        e.stopPropagation();
        jumpToConceptWall(btn.dataset.pickConcept, market);
      })
    );
    container.querySelectorAll("[data-expand-concepts]").forEach((btn) =>
      btn.addEventListener("click", (e) => {
        e.stopPropagation();
        const st = stocks.find((x) => x.code === btn.dataset.expandConcepts);
        if (!st) return;
        const row = btn.closest(".concept-tag-row");
        if (!row) return;
        const allCids = (st.concepts || []).filter((cid) => cMap.has(cid));
        row.innerHTML = allCids
          .map((cid) => `<button class="concept-tag-pill" data-pick-concept="${esc(cid)}"># ${esc(cMap.get(cid).name)}</button>`)
          .join("");
        row.querySelectorAll("[data-pick-concept]").forEach((b) =>
          b.addEventListener("click", (ev) => { ev.stopPropagation(); jumpToConceptWall(b.dataset.pickConcept, market); })
        );
      })
    );
    container.querySelectorAll("[data-zoom-code]").forEach((btn) =>
      btn.addEventListener("click", () => {
        const idx = lbSource.findIndex((x) => x.code === btn.dataset.zoomCode);
        if (idx >= 0) openLightbox(lbSource, idx, null, market);
      })
    );
    container.querySelectorAll("[data-pane-tf]").forEach((box) =>
      box.addEventListener("dblclick", () => {
        const idx = lbSource.findIndex((x) => x.code === box.dataset.paneCode);
        if (idx >= 0) openLightbox(lbSource, idx, box.dataset.paneTf, market);
      })
    );

    // Lazy observe cards & load ONLY the needed chart shard (top.json or s{0..N-1}.json)
    const drawCard = (card) => {
      if (card.dataset.drawn === "1") return;
      card.dataset.drawn = "1";
      const code = card.dataset.cardCode;
      const stock = stocks.find((x) => x.code === code);
      if (!stock) return;
      if (isCrypto) {
        getChartForStock(market, stock).catch(() => null).then(rawChart => {
          if (!document.body.contains(card)) return;
          card.querySelectorAll("canvas.kline-canvas").forEach(canvas => drawCryptoPane(canvas, stock, canvas.dataset.tf, rawChart));
        });
        return;
      }
      getChartForStock(market, stock)
        .then((rawChart) => {
          if (!document.body.contains(card)) return;
          card.querySelectorAll("canvas.kline-canvas").forEach((canvas) => {
            enqueueCanvasDraw(() => {
              if (!document.body.contains(canvas)) return;
              window.MRCharts.bindCanvasInteractions(canvas);
              window.MRCharts.drawKlineChart(canvas, rawChart, stock, canvas.dataset.tf, market, PREFS, -1);
            });
          });
        })
        .catch(() => {});
    };

    chartObserver = new IntersectionObserver(
      (entries) => {
        entries.forEach((en) => {
          if (en.isIntersecting) {
            drawCard(en.target);
            chartObserver.unobserve(en.target);
          }
        });
      },
      { rootMargin: "260px" }
    );
    container.querySelectorAll(".rs-card").forEach((card) => chartObserver.observe(card));
  }

  function renderRSTableHTML(list, market, page = 1, totalPages = 1, totalCount = list.length) {
    const rows = list
      .map((s) => {
        const starred = STATE.watchlist.has(watchKey(market, s.code));
        return `<tr class="clickable" data-open-stock="${esc(s.code)}">
          <td class="center"><button class="star-btn ${starred ? "on" : ""}" data-star="${esc(s.code)}">${starred ? "★" : "☆"}</button></td>
          <td class="num center">${s.rank}</td>
          <td class="left mono"><strong class="dex-trigger" data-dex-stock="${market}:${esc(s.code)}" title="開啟 Stock Dex 個股圖鑑">${esc(s.code)}</strong></td>
          <td class="left"><strong class="dex-trigger" data-dex-stock="${market}:${esc(s.code)}" title="開啟 Stock Dex 個股圖鑑">${esc(s.name)}</strong></td>
          <td class="center">${rsBadge(s.rs)}</td>
          <td class="num">${fmtNum(s.rs_d5, 0, true)}</td>
          <td class="num">${fmtNum(s.rs_d20, 0, true)}</td>
          <td class="left"><span class="tag">${esc(s.sector)}</span> <span class="subtext">${esc(s.sub_industry)}</span></td>
          <td class="num"><strong>${s.price.toFixed(2)}</strong></td>
          <td>${fmtPct(s.ret_1d)}</td>
          <td>${fmtPct(s.ret_5d)}</td>
          <td>${fmtPct(s.ret_20d)}</td>
          <td class="num">${fmtTurnover(s.turnover, market)}</td>
          <td class="num">${s.rvol.toFixed(2)}x</td>
          <td class="num">${fmtPct(s.dist_52w)}</td>
          <td class="center"><a class="tv-link" href="${tvUrl(s.tv_symbol)}" target="_blank" rel="noopener" onclick="event.stopPropagation()">TV ↗</a></td>
        </tr>`;
      })
      .join("");

    const pager = totalPages > 1
      ? `<div class="panel-head" style="border-top:1px solid var(--border);border-bottom:none">
           <span class="subtext">共 ${totalCount} 檔｜第 ${page} / ${totalPages} 頁（每頁 ${STATE.rsTablePerPage} 檔）</span>
           <div class="ctrl-row">
             <button class="btn sm" id="tbPrevBtn" ${page <= 1 ? "disabled" : ""}>◀ 上一頁</button>
             <button class="btn sm" id="tbNextBtn" ${page >= totalPages ? "disabled" : ""}>下一頁 ▶</button>
           </div>
         </div>` : "";

    return `<div class="panel"><div class="table-wrap"><table class="fin-table">
      <thead><tr>
        <th class="center">★</th><th class="center">#</th><th class="left">代號</th><th class="left">名稱</th>
        <th class="center">RS</th><th>RS 5DΔ</th><th>RS 20DΔ</th><th class="left">板塊 / 次產業</th>
        <th>收盤價</th><th>1D</th><th>5D</th><th>20D</th><th>成交額</th><th>RVOL</th><th>距52W高</th><th class="center">TradingView</th>
      </tr></thead>
      <tbody>${rows || `<tr><td colspan="16" class="center muted" style="padding:24px">無符合條件的標的</td></tr>`}</tbody>
    </table></div>${pager}</div>`;
  }

  // =========================================================================
  // Lightbox (RS Scanner V2 Style: Dual or Single View + Arrow Keys + Wheel Zoom)
  // =========================================================================
  async function openLightbox(items, index, singleTf, market) {
    STATE.lbItems = items;
    STATE.lbIndex = index;
    STATE.lbSingleTf = singleTf;
    const st = items[index];
    if (!st) return;

    const isCrypto = market === "crypto";
    const backdrop = document.getElementById("lightboxBackdrop");
    backdrop.classList.add("open");
    document.getElementById("lbPrevBtn").disabled = index <= 0;
    document.getElementById("lbNextBtn").disabled = index >= items.length - 1;

    if (isCrypto) {
      document.getElementById("lightboxTitle").innerHTML = `
        <span class="mono" style="font-size:20px">${esc(st.code)}</span>
        <span class="subtext mono">1D</span>${rsBadge(st.rs, true)}
        <span class="subtext mono">4H</span>${rsBadge(st.rs_4h)}
        <span class="tag">Binance USDT 永續 · RS／價格為快照</span>
        <span class="num">${window.MRCharts.formatPrice(st.close)} (${fmtPct(st.ret_24h)})</span>
        <a class="tv-link" href="${tvUrl(st.tv_symbol)}" target="_blank" rel="noopener">TradingView ↗</a>`;
    } else {
      document.getElementById("lightboxTitle").innerHTML = `
        <span class="mono" style="font-size:20px">${esc(st.code)}</span>
        <span>${esc(st.name)}</span>
        ${rsBadge(st.rs, true)}
        <span class="tag">${esc(st.sector)}${st.sub_industry ? " · " + esc(st.sub_industry) : ""}</span>
        <span class="num">${st.price.toFixed(2)} (${fmtPct(st.ret_1d)})</span>
        ${dailyTurnoverBadge(st, market)}
        <a class="tv-link" href="${tvUrl(st.tv_symbol)}" target="_blank" rel="noopener">TradingView ↗</a>`;
    }

    const leftTf = isCrypto ? (PREFS.cryptoLeftTf || "4h") : PREFS.leftTf;
    const rightTf = isCrypto ? (PREFS.cryptoRightTf || "30m") : PREFS.rightTf;
    const tfs = singleTf ? [singleTf] : PREFS.chartArrange === "single" ? [leftTf] : [leftTf, rightTf];
    const isSingle = tfs.length === 1;
    const creamCls = PREFS.chartTheme === "cream" ? "cream-chart" : "";

    const footHtml = isCrypto
      ? `日線 RS ${st.rs} (#${st.rs_rank}, 5D ${st.rs_d5 >= 0 ? "+" : ""}${st.rs_d5}) ｜ 4H RS ${st.rs_4h} (#${st.rs_4h_rank}, 24H ${st.rs_4h_d6 >= 0 ? "+" : ""}${st.rs_4h_d6}) ｜ 24H成交額 ${fmtTurnover(st.quote_vol_24h, "us")} ｜ RVOL 4H ${st.rvol_4h != null ? st.rvol_4h.toFixed(2) + "x" : "—"} ｜ OI ${st.oi_usdt ? fmtTurnover(st.oi_usdt, "us") : "—"} ｜ Funding ${st.funding_rate_pct != null ? st.funding_rate_pct.toFixed(4) + "%" : "—"} ｜ 時區：${window.MRCharts.tzShortLabel(PREFS.timezone, market)}`
      : `四季報酬率：Q1 ${st.q1 ?? "—"}% ｜ Q2 ${st.q2 ?? "—"}% ｜ Q3 ${st.q3 ?? "—"}% ｜ Q4 ${st.q4 ?? "—"}% ｜ RVOL ${st.rvol.toFixed(2)}x ｜ 距 52W 高 ${st.dist_52w.toFixed(1)}% ｜ 時區：${window.MRCharts.tzShortLabel(PREFS.timezone, market)}（滾輪縮放、拖曳平移、鍵盤 ← / → 換股）`;

    document.getElementById("lightboxBody").innerHTML = `
      <div class="${isSingle ? "chart-grid-1" : "chart-grid-2"}">
        ${tfs.map((tf) => `
          <div class="lightbox-chart-box ${isSingle ? "single-view" : ""} ${creamCls}">
            <div class="chart-skeleton">載入 ${esc(st.code)} ${tf.toUpperCase()}...</div>
            <canvas class="kline-canvas" data-lb-tf="${tf}"></canvas>
          </div>`).join("")}
      </div>
      <div class="footnote">${footHtml}</div>`;

    const panes = Array.from(document.querySelectorAll("#lightboxBody canvas.kline-canvas"));
    const rawChart = await getChartForStock(market, st).catch(err => { if (!isCrypto) throw err; return null; });
    requestAnimationFrame(() => {
      panes.forEach((c) => {
        if (!document.body.contains(c) || STATE.lbIndex !== index || STATE.lbItems !== items) return;
        if (isCrypto) { drawCryptoPane(c, st, c.dataset.lbTf, rawChart); return; }
        window.MRCharts.bindCanvasInteractions(c);
        window.MRCharts.drawKlineChart(c, rawChart, st, c.dataset.lbTf, market, PREFS, -1);
      });
    });
  }

  function closeLightbox() {
    document.getElementById("lightboxBackdrop").classList.remove("open");
    STATE.lbIndex = -1;
  }

  function exportTradingViewWatchlist(stocks, prefix) {
    const grouped = new Map();
    stocks.forEach((s) => {
      if (!grouped.has(s.sector)) grouped.set(s.sector, []);
      grouped.get(s.sector).push(s.tv_symbol);
    });
    const lines = [];
    grouped.forEach((syms, sec) => {
      lines.push(`###${sec}`);
      lines.push(...syms);
    });
    const blob = new Blob([lines.join("\n")], { type: "text/plain;charset=utf-8" });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = `market_radar_${prefix}_${currentMarketData()?.as_of_date || "latest"}.txt`;
    a.click();
    URL.revokeObjectURL(url);
  }

  // =========================================================================
  // View 3: Industry Explorer
  // =========================================================================
  function renderIndustryExplorer(root) {
    const md = currentMarketData();
    if (!md) return;

    const customList = STATE.customGroups
      .filter((g) => g.market === STATE.market)
      .map((g) => {
        const mems = md.stocks.filter((s) => g.members.includes(s.code));
        const cnt = mems.length;
        const totT = md.stocks.reduce((a, b) => a + b.turnover, 0) || 1;
        const gT = mems.reduce((a, b) => a + b.turnover, 0);
        return {
          id: g.id, name: g.name, kind: "custom", parent_sector: "自訂族群", count: cnt,
          avg_rs: cnt ? Number((mems.reduce((a, b) => a + b.rs, 0) / cnt).toFixed(1)) : 0,
          rs_d5: cnt ? Number((mems.reduce((a, b) => a + b.rs_d5, 0) / cnt).toFixed(1)) : 0,
          ret_1d: cnt ? Number((mems.reduce((a, b) => a + (b.ret_1d || 0), 0) / cnt).toFixed(2)) : 0,
          ret_5d: cnt ? Number((mems.reduce((a, b) => a + (b.ret_5d || 0), 0) / cnt).toFixed(2)) : 0,
          ret_20d: cnt ? Number((mems.reduce((a, b) => a + (b.ret_20d || 0), 0) / cnt).toFixed(2)) : 0,
          turnover_share_standalone: Number(((100 * gT) / totT).toFixed(2)),
          rvol: cnt ? Number((mems.reduce((a, b) => a + b.rvol, 0) / cnt).toFixed(2)) : 1,
          adv_pct: cnt ? Number(((100 * mems.filter((m) => (m.ret_1d || 0) > 0).length) / cnt).toFixed(1)) : 0,
          gt50_pct: cnt ? Number(((100 * mems.filter((m) => m.above_50ma).length) / cnt).toFixed(1)) : 0,
          leaders: mems.sort((a, b) => b.rs - a.rs).slice(0, 5).map((m) => m.code),
          members: mems.map((m) => m.code),
        };
      });

    const list = STATE.indTab === "sub" ? md.sub_industries : STATE.indTab === "theme" ? md.themes : customList;
    if (!STATE.selectedGroup || !list.some((g) => g.name === STATE.selectedGroup)) {
      STATE.selectedGroup = list[0]?.name || null;
    }
    const activeGroup = list.find((g) => g.name === STATE.selectedGroup);

    const rows = list
      .map(
        (g) => `<tr class="clickable ${g.name === STATE.selectedGroup ? "selected-row" : ""}" data-indgroup="${esc(g.name)}">
          <td class="left"><strong>${esc(g.name)}</strong> ${g.etf ? `<span class="tag">${esc(g.etf)}</span>` : ""}</td>
          <td class="left muted">${esc(g.parent_sector)}</td>
          <td class="num center">${g.count}</td>
          <td class="center">${rsBadge(Math.round(g.avg_rs))}</td>
          <td class="num">${fmtNum(g.rs_d5, 1, true)}</td>
          <td>${fmtPct(g.ret_1d)}</td>
          <td>${fmtPct(g.ret_5d)}</td>
          <td>${fmtPct(g.ret_20d)}</td>
          <td class="num">${g.turnover_share_standalone.toFixed(1)}%</td>
          <td class="num">${g.adv_pct.toFixed(0)}%</td>
          <td class="num">${g.gt50_pct.toFixed(0)}%</td>
          <td class="left mono subtext">${(g.leaders || []).map((c) => `<span class="dex-trigger" data-dex-stock="${STATE.market}:${esc(c)}" title="開啟 ${esc(c)} 個股圖鑑">${esc(c)}</span>`).join(", ")}</td>
        </tr>`
      )
      .join("");

    root.innerHTML = `
      <div class="section-head">
        <h1 class="section-title">次產業與概念族群 <span class="section-desc">${STATE.indTab === "sub" ? "正式次產業（單一歸屬、互斥無重複計算）" : STATE.indTab === "theme" ? "概念族群（獨立計算占大盤比，不跨族群加總）" : "使用者自訂研究族群"}</span></h1>
        <div class="ctrl-row">
          <div class="segmented">
            <button class="seg-btn ${STATE.indTab === "sub" ? "active" : ""}" data-indtab="sub">正式次產業 (${md.sub_industries.length})</button>
            <button class="seg-btn ${STATE.indTab === "theme" ? "active" : ""}" data-indtab="theme">概念族群 (${md.themes.length})</button>
            <button class="seg-btn ${STATE.indTab === "custom" ? "active" : ""}" data-indtab="custom">自訂 (${customList.length})</button>
          </div>
          <button class="btn primary" id="newCustomGroupBtn">+ 新增自訂族群</button>
        </div>
      </div>

      <section class="panel">
        <div class="table-wrap">
          <table class="fin-table">
            <thead><tr>
              <th class="left">次產業 / 族群</th><th class="left">母板塊</th><th class="center">家數</th>
              <th class="center">平均RS</th><th>RS 5DΔ</th><th>1D</th><th>5D</th><th>20D</th>
              <th>獨立占比</th><th>上漲%</th><th>>50MA</th><th class="left">代表強勢股</th>
            </tr></thead>
            <tbody>${rows || `<tr><td colspan="12" class="center muted" style="padding:20px">尚無自訂族群</td></tr>`}</tbody>
          </table>
        </div>
      </section>

      ${activeGroup ? `
        <div class="section-head">
          <h2 class="section-title">${esc(activeGroup.name)}｜個股圖牆 <span class="tag">${activeGroup.members.length} 檔</span></h2>
          <div class="ctrl-row">
            ${activeGroup.kind === "custom" ? `<button class="btn" id="deleteCustomBtn">刪除此族群</button>` : ""}
            <button class="btn primary" id="exportGroupTv">匯出 TradingView 清單</button>
          </div>
        </div>
        <div id="indChartWall"></div>` : ""}`;

    root.querySelectorAll("[data-indtab]").forEach((b) => b.addEventListener("click", () => { STATE.indTab = b.dataset.indtab; STATE.selectedGroup = null; render(); }));
    root.querySelectorAll("[data-indgroup]").forEach((tr) => tr.addEventListener("click", () => { STATE.selectedGroup = tr.dataset.indgroup; render(); }));
    document.getElementById("newCustomGroupBtn")?.addEventListener("click", () => openCustomGroupModal(md));

    if (activeGroup) {
      const memStocks = md.stocks.filter((s) => activeGroup.members.includes(s.code)).sort((a, b) => b.rs - a.rs);
      mountChartWall(document.getElementById("indChartWall"), memStocks, STATE.market);
      document.getElementById("exportGroupTv")?.addEventListener("click", () => exportTradingViewWatchlist(memStocks, activeGroup.name));
      document.getElementById("deleteCustomBtn")?.addEventListener("click", () => {
        STATE.customGroups = STATE.customGroups.filter((g) => g.id !== activeGroup.id);
        saveCustomGroups();
        STATE.selectedGroup = null;
        render();
      });
    }
  }

  function openCustomGroupModal(md) {
    const sample = STATE.market === "tw" ? "2330, 3131, 3583, 6187, 3711" : "NVDA, AVGO, VRT, CEG, ETN";
    openModal(
      "新增自訂概念族群",
      `<div style="display:flex;flex-direction:column;gap:12px">
         <label class="setting-label">族群名稱<br><input type="text" id="cgName" placeholder="例如：CoWoS 設備、AI 電力基建" style="width:100%;margin-top:6px;padding:8px"/></label>
         <label class="setting-label">成分股代號（逗號分隔）<br><input type="text" id="cgCodes" placeholder="${sample}" style="width:100%;margin-top:6px;padding:8px"/></label>
         <div style="display:flex;justify-content:flex-end"><button class="btn primary" id="cgSaveBtn">儲存族群</button></div>
       </div>`
    );
    document.getElementById("cgSaveBtn").addEventListener("click", () => {
      const name = document.getElementById("cgName").value.trim();
      const codes = document.getElementById("cgCodes").value.split(/[\s,，]+/).map((s) => s.trim().toUpperCase()).filter(Boolean);
      if (!name || !codes.length) return;
      STATE.customGroups.push({ id: "cg_" + Date.now(), market: STATE.market, name, members: codes });
      saveCustomGroups();
      STATE.indTab = "custom";
      STATE.selectedGroup = name;
      closeModal();
      render();
    });
  }

  // =========================================================================
  // View 4: Market Breadth
  // =========================================================================
  function renderMarketBreadth(root) {
    const md = currentMarketData();
    if (!md) return;
    const bh = md.breadth_history || [];
    const last = bh[bh.length - 1] || {};
    const dates = bh.map((x) => x.date);
    const off = md.official_market || {};

    root.innerHTML = `
      <div class="section-head">
        <h1 class="section-title">市場廣度 <span class="section-desc">${STATE.market === "tw" ? `全市場上市櫃 ${off.total_stocks || "—"} 檔｜均線廣度追蹤核心 ${md.universe_count} 檔` : `核心追蹤 ${md.universe_count} 檔`}</span></h1>
      </div>

      <section class="kpi-strip">
        <div class="stat-card"><div class="stat-label-row"><span>漲跌家數</span></div><div class="stat-hero-num num" style="font-size:24px"><span class="pos">${off.advancing ?? last.adv ?? 0}</span> / <span class="neg">${off.declining ?? last.dec ?? 0}</span></div><div class="stat-foot"><span>上漲率 ${off.adv_pct ?? ((100 * (last.adv || 0)) / Math.max(1, last.total || 1)).toFixed(1)}%</span></div></div>
        <div class="stat-card"><div class="stat-label-row"><span>>20MA 比例</span></div><div class="stat-hero-num num" style="font-size:26px">${(last.gt20_pct ?? 0).toFixed(1)}%</div><div class="stat-foot"><span>短期動能</span></div></div>
        <div class="stat-card"><div class="stat-label-row"><span>>50MA 比例</span></div><div class="stat-hero-num num" style="font-size:26px">${(last.gt50_pct ?? 0).toFixed(1)}%</div><div class="stat-foot"><span>中期趨勢</span></div></div>
        <div class="stat-card"><div class="stat-label-row"><span>>200MA 比例</span></div><div class="stat-hero-num num" style="font-size:26px">${(last.gt200_pct ?? 0).toFixed(1)}%</div><div class="stat-foot"><span>長線結構</span></div></div>
        <div class="stat-card"><div class="stat-label-row"><span>52W 新高/低</span></div><div class="stat-hero-num num" style="font-size:24px"><span class="pos">${last.nh52 ?? 0}</span> / <span class="neg">${last.nl52 ?? 0}</span></div><div class="stat-foot"><span>RS≥90: ${last.rs90_count ?? 0} 檔</span></div></div>
        <div class="stat-card"><div class="stat-label-row"><span>等權/加權比</span></div><div class="stat-hero-num num" style="font-size:26px">${(last.eq_vs_cap ?? 100).toFixed(1)}</div><div class="stat-foot"><span>${(last.eq_vs_cap ?? 100) >= 100 ? "中小擴散" : "權值集中"}</span></div></div>
      </section>

      <section class="two-col-grid" style="margin-bottom:18px">
        <div class="panel" style="margin:0"><div class="panel-head"><div class="panel-title">均線廣度（>20MA / >50MA / >200MA）</div><span class="subtext mono"><span style="color:#60A5FA">■20</span> <span style="color:#FBBF24">■50</span> <span style="color:#CBD5E1">■200</span></span></div><div class="panel-body" id="bChartMA"></div></div>
        <div class="panel" style="margin:0"><div class="panel-head"><div class="panel-title">累積騰落線 (Advance–Decline Line)</div></div><div class="panel-body" id="bChartAD"></div></div>
        <div class="panel" style="margin:0"><div class="panel-head"><div class="panel-title">52 週新高家數 vs RS ≥ 90 領袖</div></div><div class="panel-body" id="bChartNH"></div></div>
        <div class="panel" style="margin:0"><div class="panel-head"><div class="panel-title">等權重 vs 市值/成交加權走勢</div></div><div class="panel-body" id="bChartEqCap"></div></div>
      </section>

      <section class="panel">
        <div class="panel-head"><div class="panel-title">各板塊廣度明細</div></div>
        <div class="table-wrap"><table class="fin-table">
          <thead><tr><th class="left">板塊</th><th class="center">家數</th><th>上漲%</th><th>>20MA%</th><th>>50MA%</th><th>>200MA%</th><th>52W新高%</th><th>RS≥80%</th><th>RS≥90%</th></tr></thead>
          <tbody>${md.sectors.map((s) => `<tr class="clickable" data-bsec="${esc(s.name)}">
            <td class="left"><strong>${esc(s.name)}</strong></td><td class="center num">${s.count}</td>
            <td class="num">${s.adv_pct.toFixed(0)}%</td>
            <td class="num"><span class="heat-cell" style="${heatBg(s.gt20_pct - 50, 50)}">${s.gt20_pct.toFixed(0)}%</span></td>
            <td class="num"><span class="heat-cell" style="${heatBg(s.gt50_pct - 50, 50)}">${s.gt50_pct.toFixed(0)}%</span></td>
            <td class="num"><span class="heat-cell" style="${heatBg(s.gt200_pct - 50, 50)}">${s.gt200_pct.toFixed(0)}%</span></td>
            <td class="num">${s.nh52_pct.toFixed(0)}%</td><td class="num">${s.rs80_pct.toFixed(0)}%</td><td class="num">${s.rs90_pct.toFixed(0)}%</td>
          </tr>`).join("")}</tbody>
        </table></div>
      </section>`;

    root.querySelectorAll("[data-bsec]").forEach((tr) => tr.addEventListener("click", () => jumpToSectorWall(tr.dataset.bsec)));

    window.MRCharts.renderLineSeriesSVG(document.getElementById("bChartMA"), dates, [
      { values: bh.map((x) => x.gt20_pct), color: "#60A5FA" },
      { values: bh.map((x) => x.gt50_pct), color: "#FBBF24" },
      { values: bh.map((x) => x.gt200_pct), color: "#CBD5E1" },
    ], { minY: 0, maxY: 100, yTicks: [0, 20, 50, 80, 100], yFmt: (v) => v + "%" });
    window.MRCharts.renderLineSeriesSVG(document.getElementById("bChartAD"), dates, [{ values: bh.map((x) => x.ad_line), color: "var(--pos)" }], {});
    window.MRCharts.renderLineSeriesSVG(document.getElementById("bChartNH"), dates, [
      { values: bh.map((x) => x.nh52), color: "var(--pos)" },
      { values: bh.map((x) => x.rs90_count), color: "var(--gold)" },
    ], { minY: 0 });
    window.MRCharts.renderLineSeriesSVG(document.getElementById("bChartEqCap"), dates, [{ values: bh.map((x) => x.eq_vs_cap), color: "var(--accent)" }], {});
  }

  // =========================================================================
  // View 5: Market Overview (Global Cross-Asset)
  // =========================================================================
  function renderMarketOverview(root) {
    const g = STATE.data.global;
    if (!g) return;
    const groups = [
      { key: "equities", title: "股票市場｜全球主要指數" },
      { key: "risk", title: "風險偏好｜跨資產相對表現" },
      { key: "rates", title: "債券與利率｜美債殖利率與利差" },
      { key: "fx", title: "匯率｜美元與亞洲主要貨幣" },
      { key: "commodities", title: "商品｜貴金屬、工業金屬與原油" },
    ];
    const fmtChg = (a, v) => {
      if (v == null) return `<span class="muted">—</span>`;
      const cls = v > 0 ? "pos" : v < 0 ? "neg" : "muted";
      const suf = a.unit === "bps" ? "bp" : "%";
      return `<span class="num ${cls}">${v > 0 ? "+" : ""}${v.toFixed(a.unit === "bps" ? 0 : 2)}${suf}</span>`;
    };
    const cards = groups
      .map((grp) => {
        const rows = (g.assets || [])
          .filter((a) => a.group === grp.key)
          .map((a) => {
            const col = (a.chg_20d || 0) >= 0 ? "var(--pos)" : "var(--neg)";
            const valFmt = a.unit === "%" ? a.value.toFixed(2) + "%" : a.unit === "bps" ? a.value.toFixed(0) + " bps" : a.value.toLocaleString("en-US", { maximumFractionDigits: a.unit === "ratio" ? 3 : 2 });
            return `<tr>
              <td class="left"><strong>${esc(a.name)}</strong> <span class="subtext mono">${esc(a.as_of.slice(5))}</span></td>
              <td class="num"><strong>${valFmt}</strong></td>
              <td>${fmtChg(a, a.chg_1d)}</td><td>${fmtChg(a, a.chg_5d)}</td><td>${fmtChg(a, a.chg_20d)}</td><td>${fmtChg(a, a.chg_60d)}</td>
              <td class="center">${window.MRCharts.sparklineSVG(a.spark, col, 86, 24)}</td>
            </tr>`;
          })
          .join("");
        return `<section class="panel" style="margin:0">
          <div class="panel-head"><div class="panel-title">${grp.title}</div></div>
          <div class="table-wrap"><table class="fin-table">
            <thead><tr><th class="left">項目</th><th>最新</th><th>1D</th><th>5D</th><th>20D</th><th>60D</th><th class="center">40D 走勢</th></tr></thead>
            <tbody>${rows}</tbody>
          </table></div>
        </section>`;
      })
      .join("");

    root.innerHTML = `
      <div class="section-head">
        <h1 class="section-title">全球跨資產總覽 <span class="section-desc">最新交易日 ${esc(g.as_of_date)}（呈現原始相對表現，不強制歸納單一多空標籤）</span></h1>
      </div>
      <div class="two-col-grid">${cards}</div>`;
  }

  // =========================================================================
  // View 6: Market Replay (Point-in-Time)
  // =========================================================================
  async function renderMarketReplay(root) {
    root.innerHTML = `<div class="panel"><div class="panel-body muted">正在載入歷史市場快照...</div></div>`;
    const rp = await ensureReplay(STATE.market);
    if (!rp || !rp.dates || !rp.dates.length) return;
    const dates = rp.dates;
    if (STATE.replayIdx < 0 || STATE.replayIdx >= dates.length) STATE.replayIdx = dates.length - 1;
    const selDate = dates[STATE.replayIdx];
    const snap = rp.snapshots[selDate];
    if (!snap) return;

    const b = snap.breadth || {};
    root.innerHTML = `
      <div class="section-head">
        <h1 class="section-title">歷史市場回放 <span class="tag gold mono">${esc(selDate)}</span></h1>
        <span class="section-desc">嚴格 Point-in-Time 快照，不使用選定日期之後的資訊</span>
      </div>

      <section class="replay-bar">
        <button class="btn" id="rpPrev">◀ 前一日</button>
        <button class="btn primary" id="rpPlay">${STATE.replayTimer ? "❚❚ 暫停" : "▶ 連續播放"}</button>
        <button class="btn" id="rpNext">下一日 ▶</button>
        <input type="range" class="replay-slider" id="rpSlider" min="0" max="${dates.length - 1}" value="${STATE.replayIdx}"/>
        <select id="rpDateSel">${dates.map((d, i) => `<option value="${i}" ${i === STATE.replayIdx ? "selected" : ""}>${d}</option>`).join("")}</select>
      </section>

      <section class="overview-4grid" style="margin-bottom:18px">
        <div class="stat-card"><div class="stat-label-row"><span>回放交易日</span></div><div class="stat-hero-num mono" style="font-size:26px">${esc(selDate)}</div><div class="stat-foot"><span>第 ${STATE.replayIdx + 1} / ${dates.length} 交易日</span></div></div>
        <div class="stat-card"><div class="stat-label-row"><span>上漲 / 下跌</span></div><div class="stat-hero-num num" style="font-size:26px"><span class="pos">${b.adv ?? 0}</span> / <span class="neg">${b.dec ?? 0}</span></div><div class="stat-foot"><span>RS ≥ 90：${b.rs90_count ?? 0} 檔</span></div></div>
        <div class="stat-card"><div class="stat-label-row"><span>>20MA 比例</span></div><div class="stat-hero-num num" style="font-size:26px">${(b.gt20_pct ?? 0).toFixed(1)}%</div><div class="stat-foot"><span>當日短期廣度</span></div></div>
        <div class="stat-card"><div class="stat-label-row"><span>>50MA 比例</span></div><div class="stat-hero-num num" style="font-size:26px">${(b.gt50_pct ?? 0).toFixed(1)}%</div><div class="stat-foot"><span>等權/加權 ${(b.eq_vs_cap ?? 100).toFixed(1)}</span></div></div>
      </section>

      <div class="two-col-grid">
        <section class="panel" style="margin:0">
          <div class="panel-head"><div class="panel-title">當日板塊排名 (${esc(selDate)})</div></div>
          <div class="table-wrap"><table class="fin-table">
            <thead><tr><th class="center">#</th><th class="center">5DΔ</th><th class="left">板塊</th><th class="center">RS</th><th>1D</th><th>20D</th><th>成交占比</th><th>>50MA</th></tr></thead>
            <tbody>${(snap.sectors || []).map((s) => `<tr>
              <td class="center num">${s.rank}</td><td class="center num">${fmtNum(s.rank_delta_5d, 0, true)}</td>
              <td class="left"><strong>${esc(s.name)}</strong></td><td class="center">${rsBadge(Math.round(s.avg_rs))}</td>
              <td>${fmtPct(s.ret_1d)}</td><td>${fmtPct(s.ret_20d)}</td><td class="num">${s.turnover_share.toFixed(1)}%</td><td class="num">${s.gt50_pct.toFixed(0)}%</td>
            </tr>`).join("")}</tbody>
          </table></div>
        </section>

        <section class="panel" style="margin:0">
          <div class="panel-head"><div class="panel-title">當日個股 RS Top 15 (${esc(selDate)})</div></div>
          <div class="table-wrap"><table class="fin-table">
            <thead><tr><th class="center">#</th><th class="left">代號</th><th class="left">名稱</th><th class="left">板塊</th><th class="center">RS</th><th>收盤</th><th>20D</th></tr></thead>
            <tbody>${(snap.top_stocks || []).map((st) => `<tr>
              <td class="center num">${st.rank}</td><td class="left mono"><strong class="dex-trigger" data-dex-stock="${STATE.market}:${esc(st.code)}">${esc(st.code)}</strong></td>
              <td class="left"><span class="dex-trigger" data-dex-stock="${STATE.market}:${esc(st.code)}">${esc(st.name)}</span></td><td class="left"><span class="tag">${esc(st.sector)}</span></td>
              <td class="center">${rsBadge(st.rs)}</td><td class="num">${st.price.toFixed(2)}</td><td>${fmtPct(st.ret_20d)}</td>
            </tr>`).join("")}</tbody>
          </table></div>
        </section>
      </div>

      ${(snap.top_concepts && snap.top_concepts.length) ? `
      <section class="panel" style="margin-top:18px">
        <div class="panel-head">
          <div class="panel-title">當日強勢概念族群 Top 10 (${esc(selDate)})</div>
          <span class="subtext">嚴格依 effective_from / effective_to 過濾當日有效成分，防未來資訊偏誤</span>
        </div>
        <div class="table-wrap"><table class="fin-table">
          <thead><tr><th class="center">#</th><th class="left">概念族群</th><th class="left">大類</th><th class="center">家數</th><th class="center">平均RS</th><th class="center">中位RS</th><th>動能擴散度</th><th>1D</th><th>20D</th></tr></thead>
          <tbody>${snap.top_concepts.map((c) => `<tr>
            <td class="center num">${c.rank}</td>
            <td class="left"><strong>${esc(c.name)}</strong></td>
            <td class="left subtext">${esc(c.category)}</td>
            <td class="center num">${c.count}</td>
            <td class="center">${rsBadge(Math.round(c.avg_rs))}</td>
            <td class="center num">${c.median_rs.toFixed(0)}</td>
            <td class="num">${c.diffusion_score.toFixed(1)}</td>
            <td>${fmtPct(c.ret_1d)}</td>
            <td>${fmtPct(c.ret_20d)}</td>
          </tr>`).join("")}</tbody>
        </table></div>
      </section>` : ""}`;

    document.getElementById("rpPrev").addEventListener("click", () => { stopReplay(); STATE.replayIdx = Math.max(0, STATE.replayIdx - 1); render(); });
    document.getElementById("rpNext").addEventListener("click", () => { stopReplay(); STATE.replayIdx = Math.min(dates.length - 1, STATE.replayIdx + 1); render(); });
    document.getElementById("rpSlider").addEventListener("input", (e) => { stopReplay(); STATE.replayIdx = Number(e.target.value); render(); });
    document.getElementById("rpDateSel").addEventListener("change", (e) => { stopReplay(); STATE.replayIdx = Number(e.target.value); render(); });
    document.getElementById("rpPlay").addEventListener("click", () => {
      if (STATE.replayTimer) { stopReplay(); render(); }
      else {
        if (STATE.replayIdx >= dates.length - 1) STATE.replayIdx = 0;
        STATE.replayTimer = setInterval(() => {
          if (STATE.replayIdx >= dates.length - 1) { stopReplay(); render(); return; }
          STATE.replayIdx += 1; render();
        }, STATE.replaySpeed);
        render();
      }
    });
  }

  function stopReplay() { if (STATE.replayTimer) { clearInterval(STATE.replayTimer); STATE.replayTimer = null; } }

  // =========================================================================
  // Market Radar V3 — Crypto Full Market (Binance USDT-M Perpetuals Only)
  // =========================================================================
  function exportCryptoTradingViewWatchlist(list) {
    const lines = [
      `###BINANCE_USDT_PERPETUAL_${new Date().toISOString().slice(0, 10)}`,
      ...list.map((s) => s.tv_symbol || `BINANCE:${s.code}.P`),
    ];
    const blob = new Blob([lines.join("\n")], { type: "text/plain;charset=utf-8" });
    const a = document.createElement("a");
    a.href = URL.createObjectURL(blob);
    a.download = `market-radar-crypto-perp-${new Date().toISOString().slice(0, 10)}.txt`;
    a.click();
    setTimeout(() => URL.revokeObjectURL(a.href), 2000);
  }

  function renderCryptoTableHTML(list, page = 1, totalPages = 1, totalCount = list.length) {
    const histSeries = STATE.cryptoHistory?.series || {};
    const rows = list
      .map((s) => {
        const starred = STATE.watchlist.has(watchKey("crypto", s.code));
        const patHtml = (s.patterns || [])
          .map((p) => `<span class="tag ${p === "均線起漲" || p === "突破" ? "lead" : "emerge"}">${esc(p)}</span>`)
          .join(" ");
        const rs20 = (histSeries[s.code] || []).filter((v) => v != null);
        const oiTxt = s.oi_usdt ? fmtTurnover(s.oi_usdt, "us") : "—";
        const oiChg = s.oi_chg_24h_pct != null ? fmtPct(s.oi_chg_24h_pct) : `<span class="muted">—</span>`;
        const fundCls = (s.funding_rate_pct || 0) > 0.03 ? "gold" : (s.funding_rate_pct || 0) < -0.01 ? "pos" : "muted";
        return `<tr class="clickable" data-open-stock="${esc(s.code)}">
          <td class="center"><button class="star-btn ${starred ? "on" : ""}" data-star="${esc(s.code)}">${starred ? "★" : "☆"}</button></td>
          <td class="num center">${s.rs_rank}</td>
          <td class="left mono"><strong>${esc(s.code)}</strong>${s.rs_line_btc_high ? ` <span class="tag gold" title="對 BTC RS Line 90D 新高">RS高</span>` : ""}</td>
          <td class="center">${rsBadge(s.rs)}</td>
          <td class="num">${fmtNum(s.rs_d5, 0, true)}</td>
          <td class="center">${rsBadge(s.rs_4h)}</td>
          <td class="num">${fmtNum(s.rs_4h_d6, 0, true)}</td>
          <td class="center">${renderSpark20SVG(rs20.length >= 2 ? rs20 : (s.rs_line_btc || []), 68, 20)}</td>
          <td class="num"><strong>${window.MRCharts.formatPrice(s.close)}</strong></td>
          <td>${fmtPct(s.ret_24h)}</td>
          <td>${fmtPct(s.ret_1d)}</td>
          <td>${fmtPct(s.ret_5d)}</td>
          <td>${fmtPct(s.ret_20d)}</td>
          <td>${fmtPct(s.rel_btc_5d)}</td>
          <td class="num">${fmtTurnover(s.quote_vol_24h, "us")}</td>
          <td class="num">${s.rvol_4h != null ? s.rvol_4h.toFixed(2) + "x" : "—"}</td>
          <td class="num">${oiTxt} <span class="subtext">${oiChg}</span></td>
          <td class="num ${fundCls}">${s.funding_rate_pct != null ? (s.funding_rate_pct >= 0 ? "+" : "") + s.funding_rate_pct.toFixed(4) + "%" : "—"}</td>
          <td class="left">${patHtml || `<span class="muted">—</span>`}</td>
          <td class="center"><a class="tv-link" href="${tvUrl(s.tv_symbol)}" target="_blank" rel="noopener" onclick="event.stopPropagation()">TV ↗</a></td>
        </tr>`;
      })
      .join("");

    const pager = totalPages > 1
      ? `<div class="panel-head" style="border-top:1px solid var(--border);border-bottom:none">
           <span class="subtext">共 ${totalCount} 檔永續合約｜第 ${page} / ${totalPages} 頁（每頁 ${STATE.rsTablePerPage} 檔）</span>
           <div class="ctrl-row">
             <button class="btn sm" id="crTbPrevBtn" ${page <= 1 ? "disabled" : ""}>◀ 上一頁</button>
             <button class="btn sm" id="crTbNextBtn" ${page >= totalPages ? "disabled" : ""}>下一頁 ▶</button>
           </div>
         </div>` : "";

    return `<div class="panel"><div class="table-wrap"><table class="fin-table">
      <thead><tr>
        <th class="center">★</th><th class="center">#</th><th class="left">合約代號</th>
        <th class="center">1D RS</th><th>1D 5DΔ</th><th class="center">4H RS</th><th>4H 24HΔ</th>
        <th class="center">RS 走勢</th><th>最新價</th><th>24H</th><th>1D</th><th>5D</th><th>20D</th>
        <th>相對BTC 5D</th><th>24H 成交額</th><th>RVOL 4H</th><th>OI / 24HΔ</th><th>Funding</th>
        <th class="left">型態結構</th><th class="center">TV</th>
      </tr></thead>
      <tbody>${rows || `<tr><td colspan="20" class="center muted" style="padding:24px">無符合條件的永續合約</td></tr>`}</tbody>
    </table></div>${pager}</div>`;
  }

  async function renderCryptoView(root) {
    if (!STATE.data.crypto) {
      root.innerHTML = `<div class="panel"><div class="panel-body muted">正在載入 Binance USDT 永續合約全市場資料...</div></div>`;
      await ensureCryptoData();
      if (STATE.market !== "crypto") return;
    }
    const cd = STATE.data.crypto;
    if (!cd || !Array.isArray(cd.stocks)) {
      root.innerHTML = `<div class="panel"><div class="panel-body neg">尚未取得加密永續合約資料，請稍後重試。</div></div>`;
      return;
    }
    ensureTopCharts("crypto").catch(() => {});

    const b = cd.breadth || {};
    const q = STATE.crSearch.trim().toLowerCase();
    let list = cd.stocks.filter((s) => {
      if (STATE.crMinVol > 0 && (s.quote_vol_24h || 0) < STATE.crMinVol) return false;
      if (STATE.crRsFilter === "rs70" && s.rs < 70) return false;
      if (STATE.crRsFilter === "rs80" && s.rs < 80) return false;
      if (STATE.crRsFilter === "rs90" && s.rs < 90) return false;
      if (STATE.crRsFilter === "rs4h80" && s.rs_4h < 80) return false;
      if (STATE.crRsFilter === "watch" && !STATE.watchlist.has(watchKey("crypto", s.code))) return false;
      if (STATE.crPattern === "rs_high" && !s.rs_line_btc_high) return false;
      else if (STATE.crPattern === "sudden_vol" && !s.sudden_vol_4h) return false;
      else if (STATE.crPattern !== "ALL" && !(s.pattern_codes || []).includes(STATE.crPattern)) return false;
      if (q && !s.code.toLowerCase().includes(q) && !(s.base || "").toLowerCase().includes(q)) return false;
      return true;
    });

    const sortKey = STATE.crSort;
    list.sort((a, bItem) => {
      const va = a[sortKey] ?? -999999;
      const vb = bItem[sortKey] ?? -999999;
      if (vb !== va) return vb - va;
      return (bItem.quote_vol_24h || 0) - (a.quote_vol_24h || 0);
    });

    const asOfLocal = window.MRCharts.formatDateTimeInTZ(cd.as_of_4h_utc, PREFS.timezone, "crypto");
    const tzLbl = window.MRCharts.tzShortLabel(PREFS.timezone, "crypto");
    const isWall = STATE.crMode === "wall";
    const leftTfLbl = (PREFS.cryptoLeftTf || "4h").toUpperCase();
    const rightTfLbl = (PREFS.cryptoRightTf || "30m").toUpperCase();

    root.innerHTML = `
      <section class="section-block">
        <div class="section-head">
          <h1 class="section-title">加密永續合約 RS 觀測 <span class="section-desc">Binance USDT-M 永續全市場 · ${cd.stocks.length} 檔</span></h1>
          <span class="section-desc mono" title="${esc(cd.formula_note || "")}">
            RS 快照基準 ${esc(asOfLocal)} (${tzLbl}) · <span class="tag">${esc(cd.formula_version || "crypto_rs_v3.0")}</span>
          </span>
        </div>

        <div class="freshness-strip" role="status"><span class="tag ${cryptoSnapshotStale()?"early":"lead"}">${cryptoSnapshotStale()?"RS 快照已過期":"RS／市場統計快照"}</span> <span class="subtext">圖牆與放大圖按需直接讀取 Binance 已收盤 K 線；排名、篩選、價格及統計仍以此快照為準。即時圖未確認時保留舊圖。</span></div>
        <div class="overview-4grid">
          <div class="stat-card">
            <div class="stat-label-row">
              <span>24H 上漲比例</span>
              <span class="stat-delta num subtext">${b.up_24h || 0} 漲 / ${b.down_24h || 0} 跌</span>
            </div>
            <div class="stat-main-row">
              <span class="stat-hero-num num">${(b.up_pct || 0).toFixed(1)}%</span>
              <span class="subtext mono">USDT 永續</span>
            </div>
            <div class="stat-foot"><span>僅收錄 Binance USDT 永續</span><span>不含 Spot / USDC</span></div>
          </div>

          <div class="stat-card">
            <div class="stat-label-row">
              <span>站上日線 MA20 / MA50</span>
              <span class="stat-delta num subtext">MA50 ${(b.above_ma50_pct || 0).toFixed(1)}%</span>
            </div>
            <div class="stat-main-row">
              <span class="stat-hero-num num">${(b.above_ma20_pct || 0).toFixed(1)}%</span>
              <span class="subtext mono">1D 已收盤</span>
            </div>
            <div class="stat-foot"><span>市場廣度參與度</span><span>全市場 ${b.total || cd.stocks.length} 檔</span></div>
          </div>

          <div class="stat-card">
            <div class="stat-label-row">
              <span>強勢合約家數（1D / 4H）</span>
              <span class="stat-delta gold num">RS≥90: ${b.rs90_count || 0}</span>
            </div>
            <div class="stat-main-row">
              <span class="stat-hero-num num">${b.rs80_count || 0}</span>
              <span class="subtext mono">4H RS≥80: ${b.rs4h_80_count || 0}</span>
            </div>
            <div class="stat-foot"><span>日線 RS 與 4H RS 獨立計算</span><span>0–99 百分位</span></div>
          </div>

          <div class="stat-card">
            <div class="stat-label-row">
              <span>BTCUSDT 基準</span>
              <span class="stat-delta num">${fmtPct(b.btc_ret_24h)}</span>
            </div>
            <div class="stat-main-row">
              <span class="stat-hero-num num">${b.btc_close ? window.MRCharts.formatPrice(b.btc_close) : "—"}</span>
              <span class="subtext mono">24H量 ${fmtTurnover(b.total_vol_24h_usdt, "us")}</span>
            </div>
            <div class="stat-foot"><span>相對強弱與 RS Line 基準</span><span>4H + 30M 雙週期</span></div>
          </div>
        </div>
      </section>

      <div class="wall-toolbar">
        <div class="wall-toolbar-row">
          <div class="ctrl-row">
            <div class="segmented">
              <button class="seg-btn ${isWall ? "active" : ""}" data-crmode="wall">圖牆 (${leftTfLbl}+${rightTfLbl})</button>
              <button class="seg-btn ${!isWall ? "active" : ""}" data-crmode="table">排行列表</button>
            </div>
            <div class="segmented">
              <button class="seg-btn ${STATE.crRsFilter === "ALL" ? "active" : ""}" data-crrs="ALL">全部</button>
              <button class="seg-btn ${STATE.crRsFilter === "rs70" ? "active" : ""}" data-crrs="rs70">RS≥70</button>
              <button class="seg-btn ${STATE.crRsFilter === "rs80" ? "active" : ""}" data-crrs="rs80">RS≥80</button>
              <button class="seg-btn ${STATE.crRsFilter === "rs90" ? "active" : ""}" data-crrs="rs90">RS≥90</button>
              <button class="seg-btn ${STATE.crRsFilter === "rs4h80" ? "active" : ""}" data-crrs="rs4h80">4H≥80</button>
              <button class="seg-btn ${STATE.crRsFilter === "watch" ? "active" : ""}" data-crrs="watch">★ 收藏</button>
            </div>
            <input type="search" id="crSearchInput" placeholder="搜尋合約（如 SOL、BTC）" value="${esc(STATE.crSearch)}" style="width:170px"/>
          </div>
          <div class="ctrl-row">
            <button class="btn sm" id="crRefreshLiveBtn" title="依最新已收盤時間刷新當前圖牆，不重算排名">更新即時圖</button>
            <button class="btn sm primary" id="crExportTvBtn" title="匯出 BINANCE:XXXUSDT.P 清單至 TradingView">匯出 TV 清單 (${list.length})</button>
          </div>
        </div>

        <button class="btn rs-fold-toggle" type="button" id="crToggleMobileFilters" aria-expanded="${STATE.crMobileFiltersOpen}">篩選與排序 <span class="rs-fold-summary">${STATE.crPattern === "ALL" ? "全部型態" : STATE.crPattern} · ${STATE.crMinVol ? `≥$${STATE.crMinVol / 1e6}M` : "全部合約"}</span><span class="rs-fold-arrow" aria-hidden="true">⌄</span></button>
        <div class="wall-toolbar-row rs-fold-body ${STATE.crMobileFiltersOpen ? "is-open" : ""}">
          <div class="ctrl-row">
            <select id="crPatternSel" title="型態與動能結構">
              <option value="ALL" ${STATE.crPattern === "ALL" ? "selected" : ""}>全部型態</option>
              <option value="ma_launch" ${STATE.crPattern === "ma_launch" ? "selected" : ""}>均線起漲</option>
              <option value="breakout" ${STATE.crPattern === "breakout" ? "selected" : ""}>突破</option>
              <option value="ma_coil" ${STATE.crPattern === "ma_coil" ? "selected" : ""}>均線糾結</option>
              <option value="base" ${STATE.crPattern === "base" ? "selected" : ""}>盤整</option>
              <option value="rs_high" ${STATE.crPattern === "rs_high" ? "selected" : ""}>對 BTC RS Line 新高</option>
              <option value="sudden_vol" ${STATE.crPattern === "sudden_vol" ? "selected" : ""}>4H 突兀量 (≥2.5x)</option>
            </select>
            <select id="crVolSel" title="24H 成交額流動性篩選">
              <option value="0" ${STATE.crMinVol === 0 ? "selected" : ""}>全部合約 (${cd.stocks.length})</option>
              <option value="5000000" ${STATE.crMinVol === 5000000 ? "selected" : ""}>24H 量 ≥ $5M</option>
              <option value="20000000" ${STATE.crMinVol === 20000000 ? "selected" : ""}>24H 量 ≥ $20M</option>
              <option value="100000000" ${STATE.crMinVol === 100000000 ? "selected" : ""}>24H 量 ≥ $100M</option>
            </select>
            <select id="crSortSel" title="排序條件">
              <option value="rs" ${STATE.crSort === "rs" ? "selected" : ""}>排序：日線 RS</option>
              <option value="rs_4h" ${STATE.crSort === "rs_4h" ? "selected" : ""}>排序：4H RS</option>
              <option value="rs_d5" ${STATE.crSort === "rs_d5" ? "selected" : ""}>排序：日線 RS 5D 升幅</option>
              <option value="rs_4h_d6" ${STATE.crSort === "rs_4h_d6" ? "selected" : ""}>排序：4H RS 24H 升幅</option>
              <option value="quote_vol_24h" ${STATE.crSort === "quote_vol_24h" ? "selected" : ""}>排序：24H 成交額</option>
              <option value="ret_24h" ${STATE.crSort === "ret_24h" ? "selected" : ""}>排序：24H 漲跌幅</option>
              <option value="rel_btc_5d" ${STATE.crSort === "rel_btc_5d" ? "selected" : ""}>排序：相對 BTC 5D</option>
              <option value="oi_chg_24h_pct" ${STATE.crSort === "oi_chg_24h_pct" ? "selected" : ""}>排序：OI 24H 變化</option>
              <option value="rvol_4h" ${STATE.crSort === "rvol_4h" ? "selected" : ""}>排序：RVOL 4H</option>
            </select>
          </div>
          <div class="ctrl-row">
            <span class="subtext">符合 <strong class="num" style="color:var(--text)">${list.length}</strong> / ${cd.stocks.length} 檔 · ${maShortSummary()}</span>
            ${isWall ? `
              <div class="control-group">
                <span>排數</span>
                ${[1, 2, 3].map((n) => `<button class="seg-btn ${PREFS.cardsPerRow === n ? "active" : ""}" data-crcols="${n}">${n}</button>`).join("")}
              </div>
              <div class="control-group">
                <button class="seg-btn ${PREFS.chartTheme === "dark" ? "active" : ""}" data-crtheme="dark">深</button>
                <button class="seg-btn ${PREFS.chartTheme === "cream" ? "active" : ""}" data-crtheme="cream">米</button>
              </div>` : ""}
          </div>
        </div>
      </div>

      <div id="cryptoContent"></div>`;

    const content = document.getElementById("cryptoContent");
    if (isWall) {
      const shown = list.slice(0, STATE.crWallLimit);
      content.innerHTML = `<div id="cryptoWallGrid"></div>${
        list.length > shown.length
          ? `<div style="text-align:center;margin-top:16px"><button class="btn primary" id="crLoadMoreBtn">載入更多合約（已顯示 ${shown.length} / ${list.length}）</button></div>`
          : ""
      }`;
      mountChartWall(document.getElementById("cryptoWallGrid"), shown, "crypto", list);
      document.getElementById("crLoadMoreBtn")?.addEventListener("click", () => {
        STATE.crWallLimit += 16;
        render();
      });
    } else {
      const totalPages = Math.max(1, Math.ceil(list.length / STATE.rsTablePerPage));
      STATE.crTablePage = Math.min(STATE.crTablePage, totalPages);
      const start = (STATE.crTablePage - 1) * STATE.rsTablePerPage;
      const pageSlice = list.slice(start, start + STATE.rsTablePerPage);
      content.innerHTML = renderCryptoTableHTML(pageSlice, STATE.crTablePage, totalPages, list.length);
      content.querySelectorAll("[data-star]").forEach((btn) =>
        btn.addEventListener("click", (e) => { e.stopPropagation(); toggleWatch("crypto", btn.dataset.star); render(); })
      );
      content.querySelectorAll("[data-open-stock]").forEach((tr) =>
        tr.addEventListener("click", () => {
          const idx = list.findIndex((x) => x.code === tr.dataset.openStock);
          if (idx >= 0) openLightbox(list, idx, null, "crypto");
        })
      );
      content.querySelector("#crTbPrevBtn")?.addEventListener("click", () => { STATE.crTablePage = Math.max(1, STATE.crTablePage - 1); render(); window.scrollTo({ top: 0, behavior: "smooth" }); });
      content.querySelector("#crTbNextBtn")?.addEventListener("click", () => { STATE.crTablePage = Math.min(totalPages, STATE.crTablePage + 1); render(); window.scrollTo({ top: 0, behavior: "smooth" }); });
    }

    // Bind Crypto toolbar controls
    root.querySelectorAll("[data-crmode]").forEach((btn) =>
      btn.addEventListener("click", () => { STATE.crMode = btn.dataset.crmode; render(); })
    );
    root.querySelectorAll("[data-crrs]").forEach((btn) =>
      btn.addEventListener("click", () => { STATE.crRsFilter = btn.dataset.crrs; STATE.crWallLimit = 16; STATE.crTablePage = 1; render(); })
    );
    root.querySelector("#crPatternSel")?.addEventListener("change", (e) => { STATE.crPattern = e.target.value; STATE.crWallLimit = 16; STATE.crTablePage = 1; render(); });
    root.querySelector("#crVolSel")?.addEventListener("change", (e) => { STATE.crMinVol = Number(e.target.value); STATE.crWallLimit = 16; STATE.crTablePage = 1; render(); });
    root.querySelector("#crSortSel")?.addEventListener("change", (e) => { STATE.crSort = e.target.value; STATE.crWallLimit = 16; STATE.crTablePage = 1; render(); });
    let searchTimer = null;
    root.querySelector("#crSearchInput")?.addEventListener("input", (e) => {
      STATE.crSearch = e.target.value;
      clearTimeout(searchTimer);
      searchTimer = setTimeout(() => { STATE.crWallLimit = 16; STATE.crTablePage = 1; render(); }, 180);
    });
    root.querySelector("#crRefreshLiveBtn")?.addEventListener("click", () => render());
    root.querySelector("#crExportTvBtn")?.addEventListener("click", () => exportCryptoTradingViewWatchlist(list));
    root.querySelector("#crToggleMobileFilters")?.addEventListener("click", () => { STATE.crMobileFiltersOpen = !STATE.crMobileFiltersOpen; render(); });
    root.querySelectorAll("[data-crcols]").forEach((btn) =>
      btn.addEventListener("click", () => { PREFS.cardsPerRow = Number(btn.dataset.crcols); savePrefs(); applyWallContainerClasses(); window.MRCharts.redrawAllCanvases(PREFS); render(); })
    );
    root.querySelectorAll("[data-crtheme]").forEach((btn) =>
      btn.addEventListener("click", () => { PREFS.chartTheme = btn.dataset.crtheme; savePrefs(); render(); })
    );
  }

  // =========================================================================
  // Modal & Master Render
  // =========================================================================
  function openModal(title, bodyHtml) {
    document.getElementById("modalTitle").textContent = title;
    document.getElementById("modalBody").innerHTML = bodyHtml;
    document.getElementById("modalBackdrop").classList.add("open");
  }
  function closeModal() { document.getElementById("modalBackdrop").classList.remove("open"); }

  async function render() {
    window.MarketRadarV3?.stop();
    clearChartQueues();
    updateHeaderUI();
    syncHashRoute();
    const root = document.getElementById("appRoot");
    try {
      if (STATE.view === "overview") renderMarketOverview(root);
      else if (STATE.market === "crypto") await renderCryptoView(root);
      else if (STATE.view === "rotation") await renderHomepage(root);
      else if (STATE.view === "concepts") await renderConceptRotation(root);
      else if (STATE.view === "rs") renderRSRanking(root);
      else if (STATE.view === "industry") renderIndustryExplorer(root);
      else if (STATE.view === "breadth") renderMarketBreadth(root);
      else if (STATE.view === "replay") await renderMarketReplay(root);
    } catch (err) {
      console.error(err);
      root.innerHTML = `<div class="panel"><div class="panel-body neg">載入檢視失敗：${esc(err.message)}</div></div>`;
    }
  }

  // =========================================================================
  // Bootstrap & Keyboard Shortcuts
  // =========================================================================
  document.addEventListener("DOMContentLoaded", async () => {
    const backToTop = document.getElementById("backToTop");
    if (backToTop) {
      const syncTopButton = () => { backToTop.hidden = window.scrollY < 420; };
      window.addEventListener("scroll", syncTopButton, { passive: true });
      backToTop.addEventListener("click", () => window.scrollTo({ top: 0, behavior: window.matchMedia("(prefers-reduced-motion: reduce)").matches ? "auto" : "smooth" }));
      syncTopButton();
    }
    document.querySelectorAll("#navTabs .nav-btn").forEach((btn) =>
      btn.addEventListener("click", () => {
        stopReplay();
        STATE.conceptPickerOpen = false;
        if (btn.dataset.view !== "rs") STATE.sectorWallOrigin = null;
        if (STATE.market === "crypto" && btn.dataset.view !== "overview" && btn.dataset.view !== "rs") {
          STATE.market = "tw";
          PREFS.lastMarket = "tw";
          savePrefs();
        }
        STATE.view = btn.dataset.view;
        render();
      })
    );
    document.querySelectorAll("#marketSwitch .seg-btn").forEach((btn) =>
      btn.addEventListener("click", () => {
        stopReplay();
        STATE.sectorWallOrigin = null;
        STATE.conceptPickerOpen = false;
        const m = btn.dataset.market;
        if (m === "global") { STATE.view = "overview"; }
        else {
          STATE.market = m;
          PREFS.lastMarket = m;
          savePrefs();
          STATE.expandedSector = null;
          STATE.conceptStateFilter = "ALL";
          STATE.conceptCategory = "ALL";
          STATE.conceptSearch = "";
          STATE.rsSector = "ALL";
          STATE.rsSub = "ALL";
          STATE.rsConcepts = [];
          STATE.rsUncategorized = false;
          STATE.conceptPickerSearch = "";
          STATE.rsTablePage = 1;
          STATE.migInitializedFor = null;
          STATE.replayIdx = -1;
          if (m === "crypto") {
            STATE.view = "rs";
            ensureCryptoData().catch(() => {});
            ensureTopCharts("crypto").catch(() => {});
          } else {
            if (STATE.view === "overview") STATE.view = "rotation";
            ensureTopCharts(m).catch(() => {});
            ensureConcepts(m).catch(() => {});
          }
        }
        render();
      })
    );
    document.getElementById("stockDexSearchBtn")?.addEventListener("click", () => window.StockDex?.openSearch());
    document.addEventListener("click", (e) => {
      const trg = e.target.closest("[data-dex-stock]");
      if (!trg) return;
      e.stopPropagation();
      const raw = trg.dataset.dexStock || "";
      const sep = raw.indexOf(":");
      if (sep > 0) {
        window.StockDex?.open(raw.slice(0, sep), raw.slice(sep + 1));
      }
    });
    window.StockDex?.init({
      getMarketData: (m) => STATE.data[m] || null,
      isWatched: (m, c) => STATE.watchlist.has(watchKey(m, c)),
      toggleWatch: (m, c) => toggleWatch(m, c),
      openKlineLightbox: (m, st) => openLightbox([st], 0, null, m),
    });
    document.getElementById("chartSettingsBtn").addEventListener("click", openChartSettingsModal);
    document.getElementById("healthBtn").addEventListener("click", openIntegrityModal);
    document.getElementById("themeBtn").addEventListener("click", () => {
      PREFS.pageTheme = PREFS.pageTheme === "dark" ? "light" : "dark";
      savePrefs();
      render();
    });

    document.getElementById("modalClose").addEventListener("click", closeModal);
    document.getElementById("modalBackdrop").addEventListener("click", (e) => { if (e.target.id === "modalBackdrop") closeModal(); });

    document.getElementById("lbCloseBtn").addEventListener("click", closeLightbox);
    document.getElementById("lightboxBackdrop").addEventListener("click", (e) => { if (e.target.id === "lightboxBackdrop") closeLightbox(); });
    document.getElementById("lbPrevBtn").addEventListener("click", () => {
      if (STATE.lbIndex > 0) openLightbox(STATE.lbItems, STATE.lbIndex - 1, STATE.lbSingleTf, STATE.market);
    });
    document.getElementById("lbNextBtn").addEventListener("click", () => {
      if (STATE.lbIndex < STATE.lbItems.length - 1) openLightbox(STATE.lbItems, STATE.lbIndex + 1, STATE.lbSingleTf, STATE.market);
    });

    // Click outside to close searchable concept picker popover
    document.addEventListener("click", () => {
      if (STATE.conceptPickerOpen) {
        STATE.conceptPickerOpen = false;
        document.getElementById("conceptPickerPanel")?.classList.remove("open");
      }
    });

    document.addEventListener("keydown", (e) => {
      if (STATE.lbIndex >= 0) {
        if (e.key === "Escape") closeLightbox();
        else if (e.key === "ArrowLeft" && STATE.lbIndex > 0) openLightbox(STATE.lbItems, STATE.lbIndex - 1, STATE.lbSingleTf, STATE.market);
        else if (e.key === "ArrowRight" && STATE.lbIndex < STATE.lbItems.length - 1) openLightbox(STATE.lbItems, STATE.lbIndex + 1, STATE.lbSingleTf, STATE.market);
      } else if (e.key === "Escape") {
        if (STATE.conceptPickerOpen) {
          STATE.conceptPickerOpen = false;
          document.getElementById("conceptPickerPanel")?.classList.remove("open");
        } else {
          closeModal();
        }
      }
    });

    window.addEventListener("hashchange", () => {
      if (applyHashRoute()) render();
    });

    let resizeTimer = null;
    window.addEventListener("resize", () => {
      clearTimeout(resizeTimer);
      resizeTimer = setTimeout(() => window.MRCharts.redrawAllCanvases(PREFS), 150);
    });

    try {
      applyHashRoute();
      await initData();
      render();
    } catch (err) {
      document.getElementById("appRoot").innerHTML = `<div class="panel"><div class="panel-body neg">初始化市場資料失敗：${esc(err.message)}</div></div>`;
    }
  });
})();
