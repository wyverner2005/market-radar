/**
 * Market Radar V1.0 — Traditional Finance Sector Rotation & RS Terminal App
 * Zero LLM runtime dependencies. Supports both static JSON fetch (GitHub Pages)
 * and embedded standalone preview mode (window.__MARKET_RADAR_DATA__).
 */

(function () {
  "use strict";

  const STATE = {
    view: "rotation", // rotation | rs | industry | breadth | overview | replay
    market: "tw",     // tw | us
    manifest: null,
    data: { tw: null, us: null, global: null },
    charts: { tw: null, us: null },
    replay: { tw: null, us: null },

    // Sector Rotation controls
    briefCollapsed: false,
    rotViz: "migration", // migration | matrix | rrg
    rotWeight: "vw",     // vw (cap/turnover-weighted) | eq (equal-weighted)
    rotSort: { key: "rank", asc: true },
    migDays: 20,
    migSelected: new Set(),
    matrixMetric: "ret_1d", // ret_1d | rank | avg_rs | turnover_delta_5d
    matrixDays: 20,
    rrgTrail: 10,
    expandedSector: null,
    expandedSubFilter: "ALL",

    // RS Ranking controls (defaults to Chart Wall Mode)
    rsMode: "wall", // wall | table
    rsSector: "ALL",
    rsSub: "ALL",
    rsTheme: "ALL",
    rsFloor: 0,
    rsSort: "rs",
    rsMinTurnover: 0,
    rsSearch: "",
    rsWatchlistOnly: false,
    rsWallLimit: 24,

    // Industry Explorer controls
    indTab: "sub", // sub | theme | custom
    selectedGroup: null,

    // Replay controls
    replayIdx: -1,
    replayTimer: null,
    replaySpeed: 900,

    // Persistent user preferences (localStorage)
    watchlist: new Set(JSON.parse(localStorage.getItem("mr_watchlist_v1") || "[]")),
    customGroups: JSON.parse(localStorage.getItem("mr_custom_groups_v1") || "[]"),
    theme: localStorage.getItem("mr_theme_v1") || "dark",
  };

  let chartObserver = null;

  // =========================================================================
  // Formatting & Helpers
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

  function rsBadge(rs) {
    const cls = rs >= 90 ? "rs-90" : rs >= 80 ? "rs-80" : rs >= 70 ? "rs-70" : rs >= 50 ? "rs-mid" : "rs-low";
    return `<span class="rs-badge ${cls}">${rs}</span>`;
  }

  function stateTag(st) {
    const map = {
      "持續領先": "lead",
      "新興強勢": "emerge",
      "加速轉強": "emerge",
      "強勢轉弱": "weak",
      "持續落後": "lag",
      "區間整理": "",
    };
    return `<span class="tag ${map[st] || ""}">${esc(st || "—")}</span>`;
  }

  function heatBg(val, maxAbs = 3.5) {
    if (val == null || Number.isNaN(val)) return "";
    const ratio = Math.min(1, Math.abs(val) / maxAbs);
    const alpha = (0.08 + ratio * 0.42).toFixed(2);
    if (val > 0) return `background:rgba(34,197,94,${alpha})`;
    if (val < 0) return `background:rgba(239,68,68,${alpha})`;
    return "";
  }

  function tvUrl(tvSym) {
    return `https://www.tradingview.com/chart/?symbol=${encodeURIComponent(tvSym)}`;
  }

  function watchKey(market, code) {
    return `${market}:${code}`;
  }

  function toggleWatch(market, code) {
    const k = watchKey(market, code);
    if (STATE.watchlist.has(k)) STATE.watchlist.delete(k);
    else STATE.watchlist.add(k);
    localStorage.setItem("mr_watchlist_v1", JSON.stringify([...STATE.watchlist]));
  }

  function saveCustomGroups() {
    localStorage.setItem("mr_custom_groups_v1", JSON.stringify(STATE.customGroups));
  }

  // =========================================================================
  // Data Loader (Embedded Preview OR Sharded Static JSON)
  // =========================================================================
  async function loadJSON(path) {
    const resp = await fetch(path, { cache: "no-cache" });
    if (!resp.ok) throw new Error(`HTTP ${resp.status} for ${path}`);
    return resp.json();
  }

  async function initData() {
    if (window.__MARKET_RADAR_DATA__) {
      const emb = window.__MARKET_RADAR_DATA__;
      STATE.manifest = emb.manifest;
      STATE.data.tw = emb.tw;
      STATE.data.us = emb.us;
      STATE.data.global = emb.global;
      STATE.charts.tw = emb.charts_tw;
      STATE.charts.us = emb.charts_us;
      STATE.replay.tw = emb.replay_tw;
      STATE.replay.us = emb.replay_us;
      return;
    }
    const [manifest, tw, us, globalData, chartsTw, chartsUs, replayTw, replayUs] = await Promise.all([
      loadJSON("./data/manifest.json"),
      loadJSON("./data/latest_tw.json"),
      loadJSON("./data/latest_us.json"),
      loadJSON("./data/global.json"),
      loadJSON("./data/charts_tw.json"),
      loadJSON("./data/charts_us.json"),
      loadJSON("./data/replay_tw.json"),
      loadJSON("./data/replay_us.json"),
    ]);
    STATE.manifest = manifest;
    STATE.data.tw = tw;
    STATE.data.us = us;
    STATE.data.global = globalData;
    STATE.charts.tw = chartsTw;
    STATE.charts.us = chartsUs;
    STATE.replay.tw = replayTw;
    STATE.replay.us = replayUs;
  }

  async function ensureCharts(market) {
    if (STATE.charts[market]) return STATE.charts[market];
    STATE.charts[market] = await loadJSON(`./data/charts_${market}.json`);
    return STATE.charts[market];
  }

  async function ensureReplay(market) {
    if (STATE.replay[market]) return STATE.replay[market];
    STATE.replay[market] = await loadJSON(`./data/replay_${market}.json`);
    return STATE.replay[market];
  }

  function currentMarketData() {
    return STATE.data[STATE.market];
  }

  // =========================================================================
  // Top Bar & Health Indicator
  // =========================================================================
  function updateHeaderUI() {
    document.querySelectorAll("#navTabs .nav-btn").forEach((b) => {
      b.classList.toggle("active", b.dataset.view === STATE.view);
    });
    document.querySelectorAll("#marketSwitch .seg-btn").forEach((b) => {
      const activeM = STATE.view === "overview" ? "global" : STATE.market;
      b.classList.toggle("active", b.dataset.market === activeM);
    });

    const m = STATE.manifest;
    const dot = document.getElementById("healthDot");
    const txt = document.getElementById("healthText");
    if (m && m.markets) {
      const tw = m.markets.tw || {};
      const us = m.markets.us || {};
      const statuses = [tw.integrity_status, us.integrity_status];
      const overall = statuses.includes("FAIL") ? "fail" : statuses.includes("WARN") ? "warn" : "pass";
      dot.className = `dot ${overall}`;
      txt.textContent = `TW ${tw.as_of_date || "—"} · US ${us.as_of_date || "—"}`;
    }

    document.documentElement.classList.toggle("light", STATE.theme === "light");
    document.getElementById("themeBtn").textContent = STATE.theme === "light" ? "深色" : "淺色";
  }

  function openIntegrityModal() {
    const m = STATE.manifest;
    if (!m) return;
    const rows = ["tw", "us", "global"]
      .map((k) => {
        const info = m.markets[k];
        if (!info) return "";
        const label = k === "tw" ? "Taiwan 台股" : k === "us" ? "United States 美股" : "Global 全球跨資產";
        const checks = (info.integrity?.checks || [])
          .map(
            (c) => `<tr>
              <td class="left">${esc(c.label)}</td>
              <td class="num">${esc(c.value)}</td>
              <td class="center"><span class="tag ${c.status === "PASS" ? "lead" : c.status === "WARN" ? "weak" : "lag"}">${c.status}</span></td>
            </tr>`
          )
          .join("");
        const errs = (info.recent_errors || []).length
          ? `<div class="footnote warn">最近錯誤紀錄 (${info.recent_errors.length})：${esc(info.recent_errors.slice(0, 4).join(" | "))}</div>`
          : `<div class="footnote pos">最近一次排程執行零錯誤。</div>`;
        return `
          <div class="panel">
            <div class="panel-head">
              <div class="panel-title">
                <span class="dot ${(info.integrity_status || "PASS").toLowerCase()}"></span>
                ${label}
                <span class="tag">交易日 ${esc(info.as_of_date)}</span>
              </div>
              <div class="mono muted" style="font-size:11px">更新時間: ${esc((info.updated_at_utc || "").slice(0, 16).replace("T", " "))} UTC · 覆蓋率 ${info.coverage_pct}%</div>
            </div>
            <div class="panel-body">
              <table class="fin-table">
                <thead><tr><th class="left">檢查項目</th><th>實測數值</th><th class="center">狀態</th></tr></thead>
                <tbody>${checks}</tbody>
              </table>
              ${errs}
            </div>
          </div>`;
      })
      .join("");

    openModal(
      "資料完整性與自主更新狀態（零 LLM 排程）",
      `<div style="margin-bottom:10px;font-size:12px;color:var(--text-2)">
         運作架構：<strong class="mono">${esc(m.autonomous_mode)}</strong>｜
         最後產出：<strong class="mono">${esc(m.generated_at_utc)}</strong>
       </div>${rows}
       <div class="footnote">
         • 台股與美股分開排程更新，自動處理美國夏令時間（EDT/EST）與各自交易日。<br>
         • 採用 SQLite 增量快取與分割／除權息因子跳動偵測，僅在偵測到除權息或分割時自動補抓完整還原序列。<br>
         • 每日快照以 Point-in-Time 封裝，歷史回放（Market Replay）嚴格不引用選定日期之後的資訊。
       </div>`
    );
  }

  // =========================================================================
  // View 1: Sector Rotation (Default Homepage)
  // =========================================================================
  function renderBriefStrip(md) {
    const b = md.brief;
    if (!b) return "";
    if (STATE.briefCollapsed) {
      return `
        <div class="brief-strip">
          <div class="brief-header">
            <div class="brief-title">
              <span>DAILY MARKET BRIEF</span>
              <span class="tag">${esc(b.as_of_date)}</span>
              <span class="tag">確定性程式摘要 · 0 Token</span>
            </div>
            <button class="btn" id="toggleBriefBtn">展開摘要 ▾</button>
          </div>
        </div>`;
    }

    const leadHtml = (b.leading_sectors || [])
      .map((s) => `<div class="brief-item-row"><span>${esc(s.name)}</span><span class="mono">RS ${s.avg_rs} · ${fmtPct(s.ret_20d)}</span></div>`)
      .join("");
    const emHtml = (b.emerging_sectors || [])
      .map((s) => `<div class="brief-item-row"><span>${esc(s.name)}</span><span class="mono pos">排名 ${s.rank_delta_5d >= 0 ? "+" : ""}${s.rank_delta_5d} · RS ${s.rs_delta_5d >= 0 ? "+" : ""}${s.rs_delta_5d}</span></div>`)
      .join("");
    const wkHtml = (b.weakening_sectors || [])
      .map((s) => `<div class="brief-item-row"><span>${esc(s.name)}</span><span class="mono neg">排名 ${s.rank_delta_5d} · RS ${s.rs_delta_5d >= 0 ? "+" : ""}${s.rs_delta_5d}</span></div>`)
      .join("");
    const subHtml = (b.emerging_subindustries || [])
      .map((s) => `<div class="brief-item-row"><span>${esc(s.name)}</span><span class="mono">RS ${s.avg_rs} (${s.rs_d5 >= 0 ? "+" : ""}${s.rs_d5})</span></div>`)
      .join("");
    const tsHtml = (b.turnover_shift || [])
      .map((s) => `<div class="brief-item-row"><span>${esc(s.name)}</span><span class="mono">${s.share.toFixed(1)}% (${s.delta_5d >= 0 ? "+" : ""}${s.delta_5d.toFixed(1)}%) · P${s.crowding_pct}</span></div>`)
      .join("");
    const evHtml = (b.notable_events || [])
      .map((e) => `<span>• ${esc(e)}</span>`)
      .join("");

    return `
      <section class="brief-strip">
        <div class="brief-header">
          <div class="brief-title">
            <span>DAILY MARKET BRIEF</span>
            <span class="tag">${STATE.market === "tw" ? "台灣市場" : "美國市場"} · ${esc(b.as_of_date)}</span>
            <span class="tag">確定性程式摘要 · 0 LLM</span>
          </div>
          <button class="btn" id="toggleBriefBtn">收合 ▴</button>
        </div>
        <div class="brief-grid">
          <div class="brief-cell"><div class="brief-cell-label">今日領先板塊</div><div class="brief-items">${leadHtml}</div></div>
          <div class="brief-cell"><div class="brief-cell-label">新興／加速轉強</div><div class="brief-items">${emHtml}</div></div>
          <div class="brief-cell"><div class="brief-cell-label">明顯轉弱板塊</div><div class="brief-items">${wkHtml}</div></div>
          <div class="brief-cell"><div class="brief-cell-label">新興次產業動能</div><div class="brief-items">${subHtml}</div></div>
          <div class="brief-cell"><div class="brief-cell-label">成交額占比變化 (擁擠度)</div><div class="brief-items">${tsHtml}</div></div>
        </div>
        <div class="brief-events">${evHtml}</div>
      </section>`;
  }

  async function renderSectorRotation(root) {
    const md = currentMarketData();
    if (!md) return;
    await ensureCharts(STATE.market);

    const isEq = STATE.rotWeight === "eq";
    const isTW = STATE.market === "tw";
    const sectors = [...md.sectors];
    const sk = STATE.rotSort.key;
    const asc = STATE.rotSort.asc;

    sectors.sort((a, b) => {
      let va = a[sk];
      let vb = b[sk];
      if (sk === "ret_1d" && isEq) { va = a.ret_1d_eq; vb = b.ret_1d_eq; }
      if (sk === "ret_5d" && isEq) { va = a.ret_5d_eq; vb = b.ret_5d_eq; }
      if (sk === "ret_20d" && isEq) { va = a.ret_20d_eq; vb = b.ret_20d_eq; }
      if (sk === "ret_60d" && isEq) { va = a.ret_60d_eq; vb = b.ret_60d_eq; }
      if (sk === "inst_total_b") { va = a.official?.inst_total_b ?? -9999; vb = b.official?.inst_total_b ?? -9999; }
      if (sk === "official_turnover_share") { va = a.official?.official_turnover_share ?? 0; vb = b.official?.official_turnover_share ?? 0; }
      if (typeof va === "string") return asc ? va.localeCompare(vb) : vb.localeCompare(va);
      return asc ? (va ?? 0) - (vb ?? 0) : (vb ?? 0) - (va ?? 0);
    });

    const vizControls =
      STATE.rotViz === "migration"
        ? `<div class="segmented">
             ${[5, 10, 20, 60].map((d) => `<button class="seg-btn ${STATE.migDays === d ? "active" : ""}" data-migdays="${d}">${d}D</button>`).join("")}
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
               <button class="seg-btn ${STATE.rotWeight === "vw" ? "active" : ""}" data-rotweight="vw">市值/ETF基準</button>
               <button class="seg-btn ${STATE.rotWeight === "eq" ? "active" : ""}" data-rotweight="eq">等權重基準</button>
             </div>
           </div>`;

    const th = (key, label, align = "") =>
      `<th class="${align} ${sk === key ? "sorted" : ""}" data-rotsort="${key}">${label}${sk === key ? (asc ? " ▲" : " ▼") : ""}</th>`;

    const tableRows = sectors
      .map((s) => {
        const r1 = isEq ? s.ret_1d_eq : s.ret_1d;
        const r5 = isEq ? s.ret_5d_eq : s.ret_5d;
        const r20 = isEq ? s.ret_20d_eq : s.ret_20d;
        const r60 = isEq ? s.ret_60d_eq : s.ret_60d;
        const isOpen = STATE.expandedSector === s.name;
        const offCols = isTW
          ? `<td class="num">${s.official ? s.official.official_turnover_share.toFixed(1) + "%" : "—"}</td>
             <td class="num">${s.official ? fmtNum(s.official.inst_total_b, 1, true) + "億" : "—"}</td>`
          : "";
        return `
          <tr class="clickable ${isOpen ? "selected-row" : ""}" data-expand-sector="${esc(s.name)}">
            <td class="num center">${s.rank}</td>
            <td class="left">
              <strong>${esc(s.name)}</strong>
              ${s.etf ? `<span class="muted mono" style="font-size:10.5px;margin-left:4px">${esc(s.etf)}</span>` : ""}
              <span class="muted" style="font-size:10.5px;margin-left:4px">(${s.count})</span>
            </td>
            <td class="center">${stateTag(s.migration_state)}</td>
            <td><span class="heat-cell" style="${heatBg(r1, 2.5)}">${fmtPct(r1)}</span></td>
            <td><span class="heat-cell" style="${heatBg(r5, 5)}">${fmtPct(r5)}</span></td>
            <td><span class="heat-cell" style="${heatBg(r20, 10)}">${fmtPct(r20)}</span></td>
            <td><span class="heat-cell" style="${heatBg(r60, 18)}">${fmtPct(r60)}</span></td>
            <td class="num" title="20D 市值加權減等權重報酬：正值代表權值集中、負值代表中小擴散">${fmtPct(s.cap_eq_spread_20d)}</td>
            <td class="num">${rsBadge(Math.round(s.avg_rs))} <span style="font-size:10.5px">${fmtNum(s.rs_delta_5d, 1, true)}</span></td>
            <td class="num">${s.turnover_share.toFixed(1)}% <span style="font-size:10.5px">${fmtNum(s.turnover_delta_5d, 1, true)}</span></td>
            <td class="num"><span class="bar-wrap"><span class="mini-bar"><span style="width:${s.crowding_pct}%;background:${s.crowding_pct >= 85 ? "var(--warn)" : "var(--accent)"}"></span></span>P${s.crowding_pct}</span></td>
            <td class="num ${s.rvol >= 1.3 ? "warn" : ""}">${s.rvol.toFixed(2)}x</td>
            <td class="num">${s.adv_pct.toFixed(0)}%</td>
            <td class="num">${s.gt50_pct.toFixed(0)}%</td>
            <td class="num">${s.rs80_pct.toFixed(0)}%</td>
            ${offCols}
          </tr>
          ${isOpen ? `<tr><td colspan="${isTW ? 17 : 15}" style="padding:0"><div class="drilldown-box" id="sectorDrilldown"></div></td></tr>` : ""}`;
      })
      .join("");

    root.innerHTML = `
      ${renderBriefStrip(md)}

      <section class="panel">
        <div class="panel-head">
          <div class="ctrl-row">
            <div class="segmented">
              <button class="seg-btn ${STATE.rotViz === "migration" ? "active" : ""}" data-rotviz="migration">板塊排名遷移圖</button>
              <button class="seg-btn ${STATE.rotViz === "matrix" ? "active" : ""}" data-rotviz="matrix">歷史熱力矩陣 (日期×板塊)</button>
              <button class="seg-btn ${STATE.rotViz === "rrg" ? "active" : ""}" data-rotviz="rrg">板塊輪動四象限</button>
            </div>
          </div>
          ${vizControls}
        </div>
        <div class="panel-body">
          ${STATE.rotViz === "migration" ? `<div class="legend-pills" id="migLegend"></div>` : ""}
          <div class="viz-box" id="rotVizBox"></div>
          ${STATE.rotViz === "rrg" ? `<div class="footnote">自訂板塊輪動模型（非官方 JdK RRG）：以板塊相對市場基準（${esc(md.benchmark)}）之對數相對價格計算 60 日滾動 Z-Score 標準化 <code>RS-Ratio</code>（橫軸）與 10 日變化標準化 <code>RS-Momentum</code>（縱軸），中心為 (100, 100)。點擊圓點可直接展開該板塊次產業與個股圖牆。</div>` : ""}
        </div>
      </section>

      <section class="panel">
        <div class="panel-head">
          <div class="panel-title">
            <span>板塊熱力圖與資金動能指標</span>
            <span class="panel-sub">點擊任一板塊列，原地展開其下次產業與 1D + 1H 個股圖牆</span>
          </div>
          <div class="ctrl-row">
            <div class="segmented">
              <button class="seg-btn ${!isEq ? "active" : ""}" data-rotweight="vw">${isTW ? "成交加權報酬" : "ETF / 市值加權"}</button>
              <button class="seg-btn ${isEq ? "active" : ""}" data-rotweight="eq">等權重報酬</button>
            </div>
          </div>
        </div>
        <div class="table-wrap">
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
                ${th("cap_eq_spread_20d", "加權−等權 20D")}
                ${th("avg_rs", "板塊RS / 5DΔ")}
                ${th("turnover_share", "成交占比 / 5DΔ")}
                ${th("crowding_pct", "252D擁擠度")}
                ${th("rvol", "RVOL")}
                ${th("adv_pct", "上漲%")}
                ${th("gt50_pct", ">50MA%")}
                ${th("rs80_pct", "RS≥80%")}
                ${isTW ? th("official_turnover_share", "全市場占比") + th("inst_total_b", "三大法人(T86)") : ""}
              </tr>
            </thead>
            <tbody>${tableRows}</tbody>
          </table>
        </div>
        <div class="panel-body footnote" style="border-top:1px solid var(--border)">
          指標區隔原則：<strong>板塊 RS</strong> 衡量價格相對強度；<strong>成交額占比 / RVOL / 252D 擁擠度</strong> 為成交活動代理指標（不可直接等同資金淨流入）；${isTW ? "<strong>三大法人 (TWSE T86)</strong> 獨立呈現外資＋投信＋自營商實測買賣超億元。" : "美股板塊報酬採 SPDR GICS 11 大板塊 ETF 基準，並以「加權−等權 20D」辨識權值股集中或中小擴散。"}
        </div>
      </section>`;

    // Bind events
    document.getElementById("toggleBriefBtn")?.addEventListener("click", () => {
      STATE.briefCollapsed = !STATE.briefCollapsed;
      render();
    });
    root.querySelectorAll("[data-rotviz]").forEach((b) =>
      b.addEventListener("click", () => {
        STATE.rotViz = b.dataset.rotviz;
        render();
      })
    );
    root.querySelectorAll("[data-rotweight]").forEach((b) =>
      b.addEventListener("click", () => {
        STATE.rotWeight = b.dataset.rotweight;
        render();
      })
    );
    root.querySelectorAll("[data-migdays]").forEach((b) =>
      b.addEventListener("click", () => {
        STATE.migDays = Number(b.dataset.migdays);
        render();
      })
    );
    root.querySelectorAll("[data-matdays]").forEach((b) =>
      b.addEventListener("click", () => {
        STATE.matrixDays = Number(b.dataset.matdays);
        render();
      })
    );
    root.querySelectorAll("[data-rrgtrail]").forEach((b) =>
      b.addEventListener("click", () => {
        STATE.rrgTrail = Number(b.dataset.rrgtrail);
        render();
      })
    );
    document.getElementById("matrixMetricSel")?.addEventListener("change", (e) => {
      STATE.matrixMetric = e.target.value;
      render();
    });
    root.querySelectorAll("[data-rotsort]").forEach((h) =>
      h.addEventListener("click", () => {
        const k = h.dataset.rotsort;
        if (STATE.rotSort.key === k) STATE.rotSort.asc = !STATE.rotSort.asc;
        else {
          STATE.rotSort.key = k;
          STATE.rotSort.asc = k === "rank" || k === "name";
        }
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

    // Render top visualization
    const vizBox = document.getElementById("rotVizBox");
    if (STATE.rotViz === "migration") {
      renderMigrationWidget(vizBox, md);
    } else if (STATE.rotViz === "matrix") {
      renderHeatmapMatrix(vizBox, md);
    } else {
      window.MRCharts.renderRRGSVG(vizBox, md.sectors, {
        trailLen: STATE.rrgTrail,
        weighting: STATE.rotWeight,
        onSelectSector: (sec) => {
          STATE.expandedSector = sec;
          STATE.expandedSubFilter = "ALL";
          render();
        },
      });
    }

    // Render in-place sector drill-down drawer
    if (STATE.expandedSector) {
      renderSectorDrilldown(document.getElementById("sectorDrilldown"), md, STATE.expandedSector);
    }
  }

  function renderMigrationWidget(vizBox, md) {
    const allSecs = md.matrix.sectors || [];
    if (STATE.migSelected.size === 0 || ![...STATE.migSelected].some((s) => allSecs.includes(s))) {
      STATE.migSelected = new Set(allSecs.slice(0, Math.min(8, allSecs.length)));
    }
    const legEl = document.getElementById("migLegend");
    if (legEl) {
      legEl.innerHTML = allSecs
        .map((sec, i) => {
          const on = STATE.migSelected.has(sec);
          const col = window.MRCharts.PALETTE[i % window.MRCharts.PALETTE.length];
          return `<button class="legend-pill ${on ? "active" : ""}" data-migsec="${esc(sec)}">
            <span class="legend-swatch" style="background:${on ? col : "var(--border-strong)"}"></span>
            ${esc(sec)}
          </button>`;
        })
        .join("");
      legEl.querySelectorAll("[data-migsec]").forEach((btn) =>
        btn.addEventListener("click", () => {
          const s = btn.dataset.migsec;
          if (STATE.migSelected.has(s) && STATE.migSelected.size > 1) STATE.migSelected.delete(s);
          else STATE.migSelected.add(s);
          renderMigrationWidget(vizBox, md);
        })
      );
    }
    window.MRCharts.renderRankMigrationSVG(vizBox, md.matrix, {
      days: STATE.migDays,
      selectedSectors: STATE.migSelected,
      onSelectSector: (sec) => {
        STATE.expandedSector = sec;
        STATE.expandedSubFilter = "ALL";
        render();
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

    const headCols = dates.map((d) => `<th class="mono" style="font-size:10px">${d.slice(5)}</th>`).join("");
    const bodyRows = secs
      .map((sec) => {
        const arr = (mat[metric][sec] || []).slice(sliceStart);
        const cells = arr
          .map((v, i) => {
            let bg = "";
            let text = "";
            if (metric === "ret_1d") {
              bg = heatBg(v, 3.0);
              text = v == null ? "—" : (v > 0 ? "+" : "") + v.toFixed(1);
            } else if (metric === "rank") {
              const pct = 1 - (v - 1) / Math.max(1, nSec - 1);
              bg = pct >= 0.65
                ? `background:rgba(34,197,94,${(0.15 + (pct - 0.65) * 1.1).toFixed(2)})`
                : pct <= 0.35
                ? `background:rgba(239,68,68,${(0.15 + (0.35 - pct) * 1.1).toFixed(2)})`
                : `background:var(--surface-2)`;
              text = "#" + v;
            } else if (metric === "avg_rs") {
              bg = v >= 60
                ? `background:rgba(56,189,248,${Math.min(0.55, (v - 50) / 80).toFixed(2)})`
                : v <= 45
                ? `background:rgba(239,68,68,${Math.min(0.45, (50 - v) / 70).toFixed(2)})`
                : "";
              text = v.toFixed(0);
            } else {
              bg = heatBg(v, 2.5);
              text = (v > 0 ? "+" : "") + v.toFixed(1);
            }
            return `<td class="mono" style="${bg};font-size:10.5px" title="${sec} (${dates[i]}): ${text}">${text}</td>`;
          })
          .join("");
        return `<tr><td class="sec-col clickable" data-matsec="${esc(sec)}">${esc(sec)}</td>${cells}</tr>`;
      })
      .join("");

    vizBox.innerHTML = `<table class="matrix-table"><thead><tr><th class="sec-col">板塊 \\ 日期</th>${headCols}</tr></thead><tbody>${bodyRows}</tbody></table>`;
    vizBox.querySelectorAll("[data-matsec]").forEach((td) =>
      td.addEventListener("click", () => {
        STATE.expandedSector = td.dataset.matsec;
        STATE.expandedSubFilter = "ALL";
        render();
      })
    );
  }

  function renderSectorDrilldown(container, md, sectorName) {
    if (!container) return;
    const secStocks = md.stocks.filter((s) => s.sector === sectorName);
    const subGroups = md.sub_industries.filter((g) => g.parent_sector === sectorName);
    const filtered = STATE.expandedSubFilter === "ALL"
      ? secStocks
      : secStocks.filter((s) => s.sub_industry === STATE.expandedSubFilter);

    const subChips = subGroups.length
      ? `<div class="sub-chip-row">
           <button class="sub-chip ${STATE.expandedSubFilter === "ALL" ? "active" : ""}" data-ddsub="ALL">全部 (${secStocks.length})</button>
           ${subGroups
             .map(
               (g) => `<button class="sub-chip ${STATE.expandedSubFilter === g.name ? "active" : ""}" data-ddsub="${esc(g.name)}">
                 <span>${esc(g.name)}</span>
                 <span class="mono">RS ${g.avg_rs}</span>
                 ${fmtPct(g.ret_20d)}
               </button>`
             )
             .join("")}
         </div>`
      : "";

    container.innerHTML = `
      <div style="display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap;gap:8px;margin-bottom:8px">
        <div class="panel-title">
          <span>${esc(sectorName)}｜次產業與 1D + 1H 個股圖牆</span>
          <span class="tag">${filtered.length} 檔個股</span>
        </div>
        <div class="ctrl-row">
          <button class="btn primary" id="ddExportTv">匯出此板塊 TradingView 清單</button>
          <button class="btn" id="ddGoRs">在 RS 排名頁開啟 ↗</button>
        </div>
      </div>
      ${subChips}
      <div class="chart-wall" id="ddWall"></div>`;

    container.querySelectorAll("[data-ddsub]").forEach((b) =>
      b.addEventListener("click", (e) => {
        e.stopPropagation();
        STATE.expandedSubFilter = b.dataset.ddsub;
        renderSectorDrilldown(container, md, sectorName);
      })
    );
    container.querySelector("#ddExportTv")?.addEventListener("click", (e) => {
      e.stopPropagation();
      exportTradingViewWatchlist(filtered, `${STATE.market}_${sectorName}`);
    });
    container.querySelector("#ddGoRs")?.addEventListener("click", (e) => {
      e.stopPropagation();
      STATE.rsSector = sectorName;
      STATE.rsSub = STATE.expandedSubFilter;
      STATE.view = "rs";
      render();
    });

    mountChartWall(container.querySelector("#ddWall"), filtered.slice(0, 12), STATE.market);
  }

  // =========================================================================
  // View 2: RS Ranking (Chart Wall Default + Ranking Table Mode)
  // =========================================================================
  async function renderRSRanking(root) {
    const md = currentMarketData();
    if (!md) return;
    await ensureCharts(STATE.market);

    const sectors = [...new Set(md.stocks.map((s) => s.sector))].sort();
    const subs = [...new Set(md.stocks.filter((s) => STATE.rsSector === "ALL" || s.sector === STATE.rsSector).map((s) => s.sub_industry).filter(Boolean))].sort();
    const themes = [...new Set(md.themes.map((t) => t.name))];

    const q = STATE.rsSearch.trim().toLowerCase();
    let list = md.stocks.filter((s) => {
      if (STATE.rsSector !== "ALL" && s.sector !== STATE.rsSector) return false;
      if (STATE.rsSub !== "ALL" && s.sub_industry !== STATE.rsSub) return false;
      if (STATE.rsTheme !== "ALL" && !(s.themes || []).includes(STATE.rsTheme)) return false;
      if (s.rs < STATE.rsFloor) return false;
      if (STATE.rsMinTurnover > 0 && s.turnover < STATE.rsMinTurnover) return false;
      if (STATE.rsWatchlistOnly && !STATE.watchlist.has(watchKey(STATE.market, s.code))) return false;
      if (q && !s.code.toLowerCase().includes(q) && !s.name.toLowerCase().includes(q) && !s.sub_industry.toLowerCase().includes(q)) return false;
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

    root.innerHTML = `
      <section class="panel">
        <div class="panel-head">
          <div class="panel-title">
            <span>個股相對強度排名 (RS Ranking)</span>
            <span class="tag">${list.length} / ${md.stocks.length} 檔</span>
            <span class="panel-sub">四季加權公式：Q1×50% + Q2×25% + Q3×15% + Q4×10%（同市場 1–99 百分位）</span>
          </div>
          <div class="ctrl-row">
            <div class="segmented">
              <button class="seg-btn ${STATE.rsMode === "wall" ? "active" : ""}" data-rsmode="wall">圖牆模式 (1D+1H)</button>
              <button class="seg-btn ${STATE.rsMode === "table" ? "active" : ""}" data-rsmode="table">排行表格</button>
            </div>
            <button class="btn primary" id="exportTvBtn">匯出 TradingView Watchlist</button>
          </div>
        </div>
        <div class="panel-body">
          <div class="ctrl-row" style="margin-bottom:10px">
            <select id="rsSectorSel">
              <option value="ALL">全部板塊</option>
              ${sectors.map((s) => `<option value="${esc(s)}" ${STATE.rsSector === s ? "selected" : ""}>${esc(s)}</option>`).join("")}
            </select>
            <select id="rsSubSel">
              <option value="ALL">全部次產業</option>
              ${subs.map((s) => `<option value="${esc(s)}" ${STATE.rsSub === s ? "selected" : ""}>${esc(s)}</option>`).join("")}
            </select>
            <select id="rsThemeSel">
              <option value="ALL">全部概念族群</option>
              ${themes.map((t) => `<option value="${esc(t)}" ${STATE.rsTheme === t ? "selected" : ""}>${esc(t)}</option>`).join("")}
            </select>
            <div class="segmented">
              ${[0, 70, 80, 90].map((v) => `<button class="seg-btn ${STATE.rsFloor === v ? "active" : ""}" data-rsfloor="${v}">${v === 0 ? "全部RS" : "RS≥" + v}</button>`).join("")}
            </div>
            <select id="rsSortSel">
              <option value="rs" ${STATE.rsSort === "rs" ? "selected" : ""}>排序：RS 分數</option>
              <option value="rs_d5" ${STATE.rsSort === "rs_d5" ? "selected" : ""}>排序：RS 5D 變化</option>
              <option value="rs_d20" ${STATE.rsSort === "rs_d20" ? "selected" : ""}>排序：RS 20D 變化</option>
              <option value="rank_d5" ${STATE.rsSort === "rank_d5" ? "selected" : ""}>排序：排名進步</option>
              <option value="turnover" ${STATE.rsSort === "turnover" ? "selected" : ""}>排序：成交額</option>
              <option value="rvol" ${STATE.rsSort === "rvol" ? "selected" : ""}>排序：相對成交量</option>
              <option value="dist_52w" ${STATE.rsSort === "dist_52w" ? "selected" : ""}>排序：距 52W 高點</option>
              <option value="ret_1d" ${STATE.rsSort === "ret_1d" ? "selected" : ""}>排序：單日漲幅</option>
            </select>
            <input type="search" id="rsSearchInput" placeholder="搜尋代號／名稱／次產業..." value="${esc(STATE.rsSearch)}" style="width:170px"/>
            <button class="btn ${STATE.rsWatchlistOnly ? "primary" : ""}" id="rsWatchBtn">★ 自訂清單 (${[...STATE.watchlist].filter((k) => k.startsWith(STATE.market + ":")).length})</button>
          </div>
          <div id="rsContent"></div>
        </div>
      </section>`;

    // Bind filter events
    root.querySelectorAll("[data-rsmode]").forEach((b) =>
      b.addEventListener("click", () => {
        STATE.rsMode = b.dataset.rsmode;
        render();
      })
    );
    root.querySelectorAll("[data-rsfloor]").forEach((b) =>
      b.addEventListener("click", () => {
        STATE.rsFloor = Number(b.dataset.rsfloor);
        render();
      })
    );
    document.getElementById("rsSectorSel").addEventListener("change", (e) => {
      STATE.rsSector = e.target.value;
      STATE.rsSub = "ALL";
      render();
    });
    document.getElementById("rsSubSel").addEventListener("change", (e) => {
      STATE.rsSub = e.target.value;
      render();
    });
    document.getElementById("rsThemeSel").addEventListener("change", (e) => {
      STATE.rsTheme = e.target.value;
      render();
    });
    document.getElementById("rsSortSel").addEventListener("change", (e) => {
      STATE.rsSort = e.target.value;
      render();
    });
    document.getElementById("rsSearchInput").addEventListener("input", (e) => {
      STATE.rsSearch = e.target.value;
      render();
    });
    document.getElementById("rsWatchBtn").addEventListener("click", () => {
      STATE.rsWatchlistOnly = !STATE.rsWatchlistOnly;
      render();
    });
    document.getElementById("exportTvBtn").addEventListener("click", () => {
      exportTradingViewWatchlist(list, `${STATE.market}_rs${STATE.rsFloor}`);
    });

    const content = document.getElementById("rsContent");
    if (STATE.rsMode === "wall") {
      const slice = list.slice(0, STATE.rsWallLimit);
      content.innerHTML = `<div class="chart-wall" id="mainChartWall"></div>
        ${list.length > STATE.rsWallLimit ? `<div style="text-align:center;margin-top:12px"><button class="btn primary" id="loadMoreWall">載入更多圖卡（已顯示 ${slice.length} / ${list.length}）</button></div>` : ""}`;
      mountChartWall(document.getElementById("mainChartWall"), slice, STATE.market);
      document.getElementById("loadMoreWall")?.addEventListener("click", () => {
        STATE.rsWallLimit += 24;
        render();
      });
    } else {
      content.innerHTML = renderRSTableHTML(list, STATE.market);
      content.querySelectorAll("[data-star]").forEach((btn) =>
        btn.addEventListener("click", (e) => {
          e.stopPropagation();
          toggleWatch(STATE.market, btn.dataset.star);
          render();
        })
      );
      content.querySelectorAll("[data-open-stock]").forEach((tr) =>
        tr.addEventListener("click", () => {
          const st = md.stocks.find((x) => x.code === tr.dataset.openStock);
          if (st) openStockLightbox(st, STATE.market);
        })
      );
    }
  }

  function renderRSTableHTML(list, market) {
    const rows = list
      .map((s) => {
        const starred = STATE.watchlist.has(watchKey(market, s.code));
        return `<tr class="clickable" data-open-stock="${esc(s.code)}">
          <td class="center"><button class="star-btn ${starred ? "on" : ""}" data-star="${esc(s.code)}">${starred ? "★" : "☆"}</button></td>
          <td class="num center">${s.rank}</td>
          <td class="num center">${fmtNum(s.rank_d5, 0, true)}</td>
          <td class="left mono"><strong>${esc(s.code)}</strong></td>
          <td class="left">${esc(s.name)}</td>
          <td class="center">${rsBadge(s.rs)}</td>
          <td class="num">${fmtNum(s.rs_d5, 0, true)}</td>
          <td class="num">${fmtNum(s.rs_d20, 0, true)}</td>
          <td class="center">${s.rs_line_high ? `<span class="tag gold">52W新高</span>` : `<span class="muted">—</span>`}</td>
          <td class="left"><span class="tag">${esc(s.sector)}</span> <span class="muted" style="font-size:11px">${esc(s.sub_industry)}</span></td>
          <td class="num">${s.price.toFixed(2)}</td>
          <td>${fmtPct(s.ret_1d)}</td>
          <td>${fmtPct(s.ret_5d)}</td>
          <td>${fmtPct(s.ret_20d)}</td>
          <td class="num">${fmtTurnover(s.turnover, market)}</td>
          <td class="num ${s.rvol >= 1.5 ? "warn" : ""}">${s.rvol.toFixed(2)}x</td>
          <td class="num">${fmtPct(s.dist_52w)}</td>
          <td class="center"><a class="tv-link" href="${tvUrl(s.tv_symbol)}" target="_blank" rel="noopener" onclick="event.stopPropagation()">TV ↗</a></td>
        </tr>`;
      })
      .join("");

    return `<div class="table-wrap"><table class="fin-table">
      <thead><tr>
        <th class="center">★</th><th class="center">#</th><th class="center">5D排名Δ</th>
        <th class="left">代號</th><th class="left">名稱</th>
        <th class="center">RS</th><th>RS 5DΔ</th><th>RS 20DΔ</th><th class="center">RS Line</th>
        <th class="left">板塊 / 次產業</th><th>收盤價</th><th>1D</th><th>5D</th><th>20D</th>
        <th>成交額</th><th>RVOL</th><th>距52W高</th><th class="center">TradingView</th>
      </tr></thead>
      <tbody>${rows || `<tr><td colspan="18" class="center muted" style="padding:20px">無符合篩選條件的標的</td></tr>`}</tbody>
    </table></div>`;
  }

  function mountChartWall(container, stocks, market) {
    if (!container) return;
    if (!stocks.length) {
      container.innerHTML = `<div class="muted" style="padding:16px">無符合條件的個股圖卡。</div>`;
      return;
    }
    const chartsData = STATE.charts[market] || {};
    container.innerHTML = stocks
      .map((s) => {
        const starred = STATE.watchlist.has(watchKey(market, s.code));
        return `<article class="chart-card" data-card-code="${esc(s.code)}">
          <div class="cc-head">
            <div class="cc-id">
              <button class="star-btn ${starred ? "on" : ""}" data-star="${esc(s.code)}" title="加入自訂清單">${starred ? "★" : "☆"}</button>
              <span class="cc-code mono">${esc(s.code)}</span>
              <span class="cc-name">${esc(s.name)}</span>
            </div>
            <div style="display:flex;align-items:center;gap:5px;flex-shrink:0">
              ${rsBadge(s.rs)}
              <span class="mono" style="font-size:10.5px" title="RS 5D 變化">${fmtNum(s.rs_d5, 0, true)}</span>
              <a class="tv-link" href="${tvUrl(s.tv_symbol)}" target="_blank" rel="noopener">TV ↗</a>
            </div>
          </div>
          <div class="cc-meta">
            <span>${esc(s.sector)} · <span class="muted">板塊RS ${s.sector_rs}</span></span>
            <span class="mono">${s.price.toFixed(2)} (${fmtPct(s.ret_1d)})</span>
          </div>
          <div class="cc-charts" data-zoom="${esc(s.code)}" title="點擊放大檢視 1D + 1H 雙週期圖表">
            <div class="cc-pane">
              <span class="cc-tf-label mono">1D · MA20/50/200</span>
              <canvas data-tf="1D" data-sym="${esc(s.code)}"></canvas>
            </div>
            <div class="cc-pane">
              <span class="cc-tf-label mono">1H · MA20/60</span>
              <canvas data-tf="1H" data-sym="${esc(s.code)}"></canvas>
            </div>
          </div>
        </article>`;
      })
      .join("");

    container.querySelectorAll("[data-star]").forEach((btn) =>
      btn.addEventListener("click", (e) => {
        e.stopPropagation();
        toggleWatch(market, btn.dataset.star);
        const on = STATE.watchlist.has(watchKey(market, btn.dataset.star));
        btn.classList.toggle("on", on);
        btn.textContent = on ? "★" : "☆";
      })
    );

    container.querySelectorAll("[data-zoom]").forEach((box) =>
      box.addEventListener("click", () => {
        const st = stocks.find((x) => x.code === box.dataset.zoom);
        if (st) openStockLightbox(st, market);
      })
    );

    if (chartObserver) chartObserver.disconnect();
    const drawCard = (card) => {
      if (card.dataset.drawn === "1") return;
      card.dataset.drawn = "1";
      const code = card.dataset.cardCode;
      const cdata = chartsData[code] || {};
      const c1d = card.querySelector('canvas[data-tf="1D"]');
      const c1h = card.querySelector('canvas[data-tf="1H"]');
      window.MRCharts.drawCandles(c1d, cdata.d1 || [], { tf: "1D" });
      window.MRCharts.drawCandles(c1h, cdata.h1 || [], { tf: "1H" });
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
      { rootMargin: "200px" }
    );
    container.querySelectorAll(".chart-card").forEach((card) => chartObserver.observe(card));
  }

  function openStockLightbox(st, market) {
    const cdata = (STATE.charts[market] || {})[st.code] || {};
    const html = `
      <div style="display:flex;flex-wrap:wrap;gap:10px;align-items:center;justify-content:space-between;margin-bottom:10px">
        <div style="display:flex;flex-wrap:wrap;gap:6px;align-items:center">
          ${rsBadge(st.rs)}
          <span class="tag">RS 5DΔ ${st.rs_d5 >= 0 ? "+" : ""}${st.rs_d5}</span>
          <span class="tag">RS 20DΔ ${st.rs_d20 >= 0 ? "+" : ""}${st.rs_d20}</span>
          <span class="tag">${esc(st.sector)} / ${esc(st.sub_industry)}</span>
          <span class="tag">RVOL ${st.rvol.toFixed(2)}x</span>
          <span class="tag">距52W高 ${st.dist_52w.toFixed(1)}%</span>
          ${st.rs_line_high ? `<span class="tag gold">RS Line 52W 新高</span>` : ""}
        </div>
        <a class="btn primary" href="${tvUrl(st.tv_symbol)}" target="_blank" rel="noopener">在 TradingView 開啟 ${esc(st.tv_symbol)} ↗</a>
      </div>
      <div style="display:grid;grid-template-columns:1fr 1fr;gap:10px">
        <div class="panel" style="margin:0"><div class="panel-head"><span class="panel-title mono">1D 日線 (MA20 / MA50 / MA200)</span></div><div style="height:320px"><canvas id="lb1d" style="width:100%;height:100%"></canvas></div></div>
        <div class="panel" style="margin:0"><div class="panel-head"><span class="panel-title mono">1H 小時線 (MA20 / MA60)</span></div><div style="height:320px"><canvas id="lb1h" style="width:100%;height:100%"></canvas></div></div>
      </div>
      <div class="footnote">
        四季區間報酬率：Q1 ${st.q1 ?? "—"}% ｜ Q2 ${st.q2 ?? "—"}% ｜ Q3 ${st.q3 ?? "—"}% ｜ Q4 ${st.q4 ?? "—"}% ｜
        均線位置：20MA ${st.above_20ma ? "上方" : "下方"} · 50MA ${st.above_50ma ? "上方" : "下方"} · 200MA ${st.above_200ma ? "上方" : "下方"}
      </div>`;
    openModal(`${st.code} ${st.name}｜雙週期走勢觀測`, html);
    requestAnimationFrame(() => {
      window.MRCharts.drawCandles(document.getElementById("lb1d"), cdata.d1 || [], { tf: "1D", large: true });
      window.MRCharts.drawCandles(document.getElementById("lb1h"), cdata.h1 || [], { tf: "1H", large: true });
    });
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
  // View 3: Industry Explorer (Canonical Sub-Industries vs Overlapping Themes + Custom)
  // =========================================================================
  async function renderIndustryExplorer(root) {
    const md = currentMarketData();
    if (!md) return;
    await ensureCharts(STATE.market);

    // Compute dynamic metrics for user's custom groups
    const customList = STATE.customGroups
      .filter((g) => g.market === STATE.market)
      .map((g) => {
        const mems = md.stocks.filter((s) => g.members.includes(s.code));
        const cnt = mems.length;
        const totT = md.stocks.reduce((a, b) => a + b.turnover, 0) || 1;
        const gT = mems.reduce((a, b) => a + b.turnover, 0);
        return {
          id: g.id,
          name: g.name,
          kind: "custom",
          parent_sector: "自訂族群",
          count: cnt,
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
          <td class="left"><span class="muted">${esc(g.parent_sector)}</span></td>
          <td class="num center">${g.count}</td>
          <td class="center">${rsBadge(Math.round(g.avg_rs))}</td>
          <td class="num">${fmtNum(g.rs_d5, 1, true)}</td>
          <td>${fmtPct(g.ret_1d)}</td>
          <td>${fmtPct(g.ret_5d)}</td>
          <td>${fmtPct(g.ret_20d)}</td>
          <td class="num">${g.turnover_share_standalone.toFixed(1)}%</td>
          <td class="num">${g.rvol.toFixed(2)}x</td>
          <td class="num">${g.adv_pct.toFixed(0)}%</td>
          <td class="num">${g.gt50_pct.toFixed(0)}%</td>
          <td class="left mono" style="font-size:11px">${esc((g.leaders || []).join(", "))}</td>
        </tr>`
      )
      .join("");

    root.innerHTML = `
      <section class="panel">
        <div class="panel-head">
          <div class="panel-title">
            <span>次產業與概念族群觀測 (Industry Explorer)</span>
            <span class="panel-sub">${STATE.indTab === "sub" ? "正式次產業分類（單一歸屬、互斥無重複計算）" : STATE.indTab === "theme" ? "概念族群（允許個股跨族群，市場占比各自獨立計算不加總）" : "使用者自訂研究族群（儲存於瀏覽器 localStorage）"}</span>
          </div>
          <div class="ctrl-row">
            <div class="segmented">
              <button class="seg-btn ${STATE.indTab === "sub" ? "active" : ""}" data-indtab="sub">正式次產業 (${md.sub_industries.length})</button>
              <button class="seg-btn ${STATE.indTab === "theme" ? "active" : ""}" data-indtab="theme">概念族群 (${md.themes.length})</button>
              <button class="seg-btn ${STATE.indTab === "custom" ? "active" : ""}" data-indtab="custom">自訂族群 (${customList.length})</button>
            </div>
            <button class="btn primary" id="newCustomGroupBtn">+ 新增自訂族群</button>
          </div>
        </div>
        <div class="table-wrap">
          <table class="fin-table">
            <thead><tr>
              <th class="left">次產業 / 族群</th><th class="left">所屬母板塊</th><th class="center">家數</th>
              <th class="center">平均RS</th><th>RS 5DΔ</th><th>1D</th><th>5D</th><th>20D</th>
              <th>獨立成交占比</th><th>RVOL</th><th>上漲%</th><th>>50MA%</th><th class="left">代表強勢股</th>
            </tr></thead>
            <tbody>${rows || `<tr><td colspan="13" class="center muted" style="padding:18px">尚無自訂族群，請點擊右上角「+ 新增自訂族群」建立。</td></tr>`}</tbody>
          </table>
        </div>
      </section>

      ${activeGroup ? `
        <section class="panel">
          <div class="panel-head">
            <div class="panel-title">
              <span>${esc(activeGroup.name)}｜完整個股雙週期圖牆</span>
              <span class="tag">${activeGroup.members.length} 檔</span>
            </div>
            <div class="ctrl-row">
              ${activeGroup.kind === "custom" ? `<button class="btn" id="deleteCustomBtn">刪除此族群</button>` : ""}
              <button class="btn primary" id="exportGroupTv">匯出此族群 TradingView 清單</button>
            </div>
          </div>
          <div class="panel-body">
            <div class="chart-wall" id="indChartWall"></div>
          </div>
        </section>` : ""}`;

    root.querySelectorAll("[data-indtab]").forEach((b) =>
      b.addEventListener("click", () => {
        STATE.indTab = b.dataset.indtab;
        STATE.selectedGroup = null;
        render();
      })
    );
    root.querySelectorAll("[data-indgroup]").forEach((tr) =>
      tr.addEventListener("click", () => {
        STATE.selectedGroup = tr.dataset.indgroup;
        render();
      })
    );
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
      `<div style="display:flex;flex-direction:column;gap:10px">
         <label>族群名稱<br><input type="text" id="cgName" placeholder="例如：CoWoS 設備觀察、AI 電力基建" style="width:100%;margin-top:4px;padding:7px"/></label>
         <label>成分股代號（逗號分隔）<br><input type="text" id="cgCodes" placeholder="${sample}" style="width:100%;margin-top:4px;padding:7px"/></label>
         <div class="footnote">可用於目前市場（${STATE.market.toUpperCase()}）的 ${md.stocks.length} 檔已收錄標的，儲存於瀏覽器 localStorage。</div>
         <div style="display:flex;justify-content:flex-end;gap:8px">
           <button class="btn primary" id="cgSaveBtn">儲存族群</button>
         </div>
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
      <section class="kpi-strip">
        <div class="kpi-box">
          <div class="kpi-label">漲跌家數 ${off.total_stocks ? "(上市櫃全市場)" : "(核心母體)"}</div>
          <div class="kpi-val mono"><span class="pos">${off.advancing ?? last.adv ?? 0}</span> / <span class="neg">${off.declining ?? last.dec ?? 0}</span></div>
          <div class="kpi-sub">上漲家數比 ${off.adv_pct ?? ((100 * (last.adv || 0)) / Math.max(1, last.total || 1)).toFixed(1)}%</div>
        </div>
        <div class="kpi-box">
          <div class="kpi-label">站上 20MA 比例</div>
          <div class="kpi-val mono">${(last.gt20_pct ?? 0).toFixed(1)}%</div>
          <div class="kpi-sub">短線動能參與度</div>
        </div>
        <div class="kpi-box">
          <div class="kpi-label">站上 50MA 比例</div>
          <div class="kpi-val mono">${(last.gt50_pct ?? 0).toFixed(1)}%</div>
          <div class="kpi-sub">中期趨勢健康度</div>
        </div>
        <div class="kpi-box">
          <div class="kpi-label">站上 200MA 比例</div>
          <div class="kpi-val mono">${(last.gt200_pct ?? 0).toFixed(1)}%</div>
          <div class="kpi-sub">長線多頭結構</div>
        </div>
        <div class="kpi-box">
          <div class="kpi-label">52W 新高 / 新低</div>
          <div class="kpi-val mono"><span class="pos">${last.nh52 ?? 0}</span> / <span class="neg">${last.nl52 ?? 0}</span></div>
          <div class="kpi-sub">RS ≥ 90 領袖家數：${last.rs90_count ?? 0}</div>
        </div>
        <div class="kpi-box">
          <div class="kpi-label">等權重 / 加權比值</div>
          <div class="kpi-val mono">${(last.eq_vs_cap ?? 100).toFixed(1)}</div>
          <div class="kpi-sub">${(last.eq_vs_cap ?? 100) >= 100 ? "中小股廣泛擴散" : "權值龍頭相對集中"}</div>
        </div>
      </section>

      <section class="breadth-grid">
        <div class="panel">
          <div class="panel-head"><div class="panel-title">均線廣度曲線（>20MA / >50MA / >200MA）</div><div class="mono" style="font-size:11px"><span style="color:var(--ma20)">■ 20MA</span> <span style="color:var(--ma50)">■ 50MA</span> <span style="color:var(--ma200)">■ 200MA</span></div></div>
          <div class="panel-body" id="bChartMA"></div>
        </div>
        <div class="panel">
          <div class="panel-head"><div class="panel-title">累積騰落線 (Advance–Decline Line)</div><div class="panel-sub">60 交易日</div></div>
          <div class="panel-body" id="bChartAD"></div>
        </div>
        <div class="panel">
          <div class="panel-head"><div class="panel-title">52 週新高家數 vs RS ≥ 90 強勢股家數</div><div class="mono" style="font-size:11px"><span class="pos">■ 52W新高</span> <span style="color:var(--gold)">■ RS≥90</span></div></div>
          <div class="panel-body" id="bChartNH"></div>
        </div>
        <div class="panel">
          <div class="panel-head"><div class="panel-title">等權重 vs 成交/市值加權相對走勢</div><div class="panel-sub">上升 = 強勢擴散；下降 = 集中少數權值</div></div>
          <div class="panel-body" id="bChartEqCap"></div>
        </div>
      </section>

      <section class="panel">
        <div class="panel-head"><div class="panel-title">各板塊市場廣度明細</div></div>
        <div class="table-wrap">
          <table class="fin-table">
            <thead><tr>
              <th class="left">板塊</th><th class="center">家數</th><th>上漲%</th><th>>20MA%</th><th>>50MA%</th><th>>200MA%</th><th>52W新高%</th><th>RS≥80%</th><th>RS≥90%</th><th>加權−等權 20D</th>
            </tr></thead>
            <tbody>
              ${md.sectors
                .map(
                  (s) => `<tr>
                    <td class="left"><strong>${esc(s.name)}</strong></td>
                    <td class="center num">${s.count}</td>
                    <td class="num">${s.adv_pct.toFixed(0)}%</td>
                    <td class="num"><span class="heat-cell" style="${heatBg(s.gt20_pct - 50, 50)}">${s.gt20_pct.toFixed(0)}%</span></td>
                    <td class="num"><span class="heat-cell" style="${heatBg(s.gt50_pct - 50, 50)}">${s.gt50_pct.toFixed(0)}%</span></td>
                    <td class="num"><span class="heat-cell" style="${heatBg(s.gt200_pct - 50, 50)}">${s.gt200_pct.toFixed(0)}%</span></td>
                    <td class="num">${s.nh52_pct.toFixed(0)}%</td>
                    <td class="num">${s.rs80_pct.toFixed(0)}%</td>
                    <td class="num">${s.rs90_pct.toFixed(0)}%</td>
                    <td class="num">${fmtPct(s.cap_eq_spread_20d)}</td>
                  </tr>`
                )
                .join("")}
            </tbody>
          </table>
        </div>
      </section>`;

    window.MRCharts.renderLineSeriesSVG(
      document.getElementById("bChartMA"),
      dates,
      [
        { values: bh.map((x) => x.gt20_pct), color: "var(--ma20)" },
        { values: bh.map((x) => x.gt50_pct), color: "var(--ma50)" },
        { values: bh.map((x) => x.gt200_pct), color: "var(--ma200)" },
      ],
      { minY: 0, maxY: 100, yTicks: [0, 20, 50, 80, 100], yFmt: (v) => v + "%" }
    );
    window.MRCharts.renderLineSeriesSVG(
      document.getElementById("bChartAD"),
      dates,
      [{ values: bh.map((x) => x.ad_line), color: "var(--pos)", width: 2 }],
      {}
    );
    window.MRCharts.renderLineSeriesSVG(
      document.getElementById("bChartNH"),
      dates,
      [
        { values: bh.map((x) => x.nh52), color: "var(--pos)" },
        { values: bh.map((x) => x.rs90_count), color: "var(--gold)" },
      ],
      { minY: 0 }
    );
    window.MRCharts.renderLineSeriesSVG(
      document.getElementById("bChartEqCap"),
      dates,
      [{ values: bh.map((x) => x.eq_vs_cap), color: "var(--accent)", width: 2 }],
      {}
    );
  }

  // =========================================================================
  // View 5: Market Overview (Global Cross-Asset Panel — Traditional Finance Only)
  // =========================================================================
  function renderMarketOverview(root) {
    const g = STATE.data.global;
    if (!g) return;
    const groups = [
      { key: "equities", title: "股票市場｜全球主要指數" },
      { key: "risk", title: "風險偏好｜跨資產相對強度比值" },
      { key: "rates", title: "債券與利率｜美國公債殖利率與利差" },
      { key: "fx", title: "外匯市場｜美元與亞洲主要匯率" },
      { key: "commodities", title: "大宗商品｜貴金屬、工業金屬與原油" },
    ];

    const fmtAssetChg = (a, v) => {
      if (v == null) return `<span class="muted">—</span>`;
      const cls = v > 0 ? "pos" : v < 0 ? "neg" : "muted";
      const sign = v > 0 ? "+" : "";
      const suf = a.unit === "%" ? "%" : a.unit === "bps" ? "bp" : "%";
      return `<span class="num ${cls}">${sign}${v.toFixed(a.unit === "bps" ? 0 : 2)}${suf}</span>`;
    };

    const cards = groups
      .map((grp) => {
        const rows = (g.assets || [])
          .filter((a) => a.group === grp.key)
          .map((a) => {
            const col = (a.chg_20d || 0) >= 0 ? "var(--pos)" : "var(--neg)";
            const valFmt = a.unit === "%" ? a.value.toFixed(2) + "%" : a.unit === "bps" ? a.value.toFixed(0) + " bps" : a.value.toLocaleString("en-US", { maximumFractionDigits: a.unit === "ratio" ? 3 : 2 });
            return `<tr class="asset-table-row">
              <td class="left"><strong>${esc(a.name)}</strong> <span class="muted mono" style="font-size:10px">${esc(a.as_of.slice(5))}</span></td>
              <td class="num"><strong>${valFmt}</strong></td>
              <td>${fmtAssetChg(a, a.chg_1d)}</td>
              <td>${fmtAssetChg(a, a.chg_5d)}</td>
              <td>${fmtAssetChg(a, a.chg_20d)}</td>
              <td>${fmtAssetChg(a, a.chg_60d)}</td>
              <td class="center">${window.MRCharts.sparklineSVG(a.spark, col)}</td>
            </tr>`;
          })
          .join("");
        return `<section class="panel" style="margin:0">
          <div class="panel-head"><div class="panel-title">${grp.title}</div></div>
          <div class="table-wrap"><table class="fin-table">
            <thead><tr><th class="left">資產項目</th><th>最新值</th><th>1D</th><th>5D</th><th>20D</th><th>60D</th><th class="center">40D 走勢</th></tr></thead>
            <tbody>${rows}</tbody>
          </table></div>
        </section>`;
      })
      .join("");

    root.innerHTML = `
      <div class="panel">
        <div class="panel-head">
          <div class="panel-title">全球跨資產觀測面板（傳統金融專用，不含加密貨幣）</div>
          <div class="mono muted" style="font-size:11px">最新資料日：${esc(g.as_of_date)}</div>
        </div>
        <div class="panel-body muted" style="padding:7px 12px;font-size:12px">${esc(g.note)}</div>
      </div>
      <div class="overview-grid">${cards}</div>`;
  }

  // =========================================================================
  // View 6: Market Replay (Point-in-Time Historical Playback — Zero Lookahead)
  // =========================================================================
  async function renderMarketReplay(root) {
    const rp = await ensureReplay(STATE.market);
    if (!rp || !rp.dates || !rp.dates.length) return;
    const dates = rp.dates;
    if (STATE.replayIdx < 0 || STATE.replayIdx >= dates.length) {
      STATE.replayIdx = dates.length - 1;
    }
    const selDate = dates[STATE.replayIdx];
    const snap = rp.snapshots[selDate];
    if (!snap) return;

    const secRows = (snap.sectors || [])
      .map(
        (s) => `<tr>
          <td class="center num">${s.rank}</td>
          <td class="center num">${fmtNum(s.rank_delta_5d, 0, true)}</td>
          <td class="left"><strong>${esc(s.name)}</strong></td>
          <td class="center">${rsBadge(Math.round(s.avg_rs))}</td>
          <td>${fmtPct(s.ret_1d)}</td>
          <td>${fmtPct(s.ret_5d)}</td>
          <td>${fmtPct(s.ret_20d)}</td>
          <td class="num">${s.turnover_share.toFixed(1)}% (${fmtNum(s.turnover_delta_5d, 1, true)})</td>
          <td class="num">${s.adv_pct.toFixed(0)}%</td>
          <td class="num">${s.gt50_pct.toFixed(0)}%</td>
          <td class="num">${s.rs80_pct.toFixed(0)}%</td>
        </tr>`
      )
      .join("");

    const stockRows = (snap.top_stocks || [])
      .map(
        (st) => `<tr>
          <td class="center num">${st.rank}</td>
          <td class="left mono"><strong>${esc(st.code)}</strong></td>
          <td class="left">${esc(st.name)}</td>
          <td class="left"><span class="tag">${esc(st.sector)}</span> <span class="muted" style="font-size:11px">${esc(st.sub_industry)}</span></td>
          <td class="center">${rsBadge(st.rs)}</td>
          <td class="num">${st.price.toFixed(2)}</td>
          <td>${fmtPct(st.ret_1d)}</td>
          <td>${fmtPct(st.ret_20d)}</td>
        </tr>`
      )
      .join("");

    const b = snap.breadth || {};
    root.innerHTML = `
      <section class="replay-bar">
        <button class="btn" id="rpPrev">◀ 前一日</button>
        <button class="btn primary" id="rpPlay">${STATE.replayTimer ? "❚❚ 暫停" : "▶ 連續播放"}</button>
        <button class="btn" id="rpNext">下一日 ▶</button>
        <input type="range" class="replay-slider" id="rpSlider" min="0" max="${dates.length - 1}" value="${STATE.replayIdx}"/>
        <select id="rpDateSel">
          ${dates.map((d, i) => `<option value="${i}" ${i === STATE.replayIdx ? "selected" : ""}>${d}</option>`).join("")}
        </select>
        <span class="tag gold mono">POINT-IN-TIME: ${esc(selDate)}（嚴格零未來資訊洩漏）</span>
      </section>

      <section class="kpi-strip">
        <div class="kpi-box"><div class="kpi-label">回放日期</div><div class="kpi-val mono">${esc(selDate)}</div><div class="kpi-sub">第 ${STATE.replayIdx + 1} / ${dates.length} 交易日</div></div>
        <div class="kpi-box"><div class="kpi-label">上漲 / 下跌家數</div><div class="kpi-val mono"><span class="pos">${b.adv ?? 0}</span> / <span class="neg">${b.dec ?? 0}</span></div><div class="kpi-sub">當日廣度狀態</div></div>
        <div class="kpi-box"><div class="kpi-label">站上 20MA%</div><div class="kpi-val mono">${(b.gt20_pct ?? 0).toFixed(1)}%</div><div class="kpi-sub">短期廣度</div></div>
        <div class="kpi-box"><div class="kpi-label">站上 50MA%</div><div class="kpi-val mono">${(b.gt50_pct ?? 0).toFixed(1)}%</div><div class="kpi-sub">中期廣度</div></div>
        <div class="kpi-box"><div class="kpi-label">RS ≥ 90 家數</div><div class="kpi-val mono">${b.rs90_count ?? 0}</div><div class="kpi-sub">52W新高：${b.nh52 ?? 0}</div></div>
        <div class="kpi-box"><div class="kpi-label">等權 / 加權比</div><div class="kpi-val mono">${(b.eq_vs_cap ?? 100).toFixed(1)}</div><div class="kpi-sub">當日強勢集中度</div></div>
      </section>

      <div class="overview-grid">
        <section class="panel" style="margin:0">
          <div class="panel-head"><div class="panel-title">當日板塊排名與資金活動 (${esc(selDate)})</div></div>
          <div class="table-wrap"><table class="fin-table">
            <thead><tr><th class="center">#</th><th class="center">5DΔ</th><th class="left">板塊</th><th class="center">RS</th><th>1D</th><th>5D</th><th>20D</th><th>成交占比(5DΔ)</th><th>上漲%</th><th>>50MA%</th><th>RS≥80%</th></tr></thead>
            <tbody>${secRows}</tbody>
          </table></div>
        </section>

        <section class="panel" style="margin:0">
          <div class="panel-head"><div class="panel-title">當日個股 RS Top 15 (${esc(selDate)})</div></div>
          <div class="table-wrap"><table class="fin-table">
            <thead><tr><th class="center">#</th><th class="left">代號</th><th class="left">名稱</th><th class="left">板塊 / 次產業</th><th class="center">RS</th><th>當日收盤</th><th>1D</th><th>20D</th></tr></thead>
            <tbody>${stockRows}</tbody>
          </table></div>
        </section>
      </div>`;

    document.getElementById("rpPrev").addEventListener("click", () => {
      stopReplay();
      STATE.replayIdx = Math.max(0, STATE.replayIdx - 1);
      render();
    });
    document.getElementById("rpNext").addEventListener("click", () => {
      stopReplay();
      STATE.replayIdx = Math.min(dates.length - 1, STATE.replayIdx + 1);
      render();
    });
    document.getElementById("rpSlider").addEventListener("input", (e) => {
      stopReplay();
      STATE.replayIdx = Number(e.target.value);
      render();
    });
    document.getElementById("rpDateSel").addEventListener("change", (e) => {
      stopReplay();
      STATE.replayIdx = Number(e.target.value);
      render();
    });
    document.getElementById("rpPlay").addEventListener("click", () => {
      if (STATE.replayTimer) {
        stopReplay();
        render();
      } else {
        if (STATE.replayIdx >= dates.length - 1) STATE.replayIdx = 0;
        STATE.replayTimer = setInterval(() => {
          if (STATE.replayIdx >= dates.length - 1) {
            stopReplay();
            render();
            return;
          }
          STATE.replayIdx += 1;
          render();
        }, STATE.replaySpeed);
        render();
      }
    });
  }

  function stopReplay() {
    if (STATE.replayTimer) {
      clearInterval(STATE.replayTimer);
      STATE.replayTimer = null;
    }
  }

  // =========================================================================
  // Modal & Master Render Loop
  // =========================================================================
  function openModal(title, bodyHtml) {
    document.getElementById("modalTitle").textContent = title;
    document.getElementById("modalBody").innerHTML = bodyHtml;
    document.getElementById("modalBackdrop").classList.add("open");
  }

  function closeModal() {
    document.getElementById("modalBackdrop").classList.remove("open");
  }

  async function render() {
    updateHeaderUI();
    const root = document.getElementById("appRoot");
    try {
      if (STATE.view === "rotation") await renderSectorRotation(root);
      else if (STATE.view === "rs") await renderRSRanking(root);
      else if (STATE.view === "industry") await renderIndustryExplorer(root);
      else if (STATE.view === "breadth") renderMarketBreadth(root);
      else if (STATE.view === "overview") renderMarketOverview(root);
      else if (STATE.view === "replay") await renderMarketReplay(root);
    } catch (err) {
      console.error(err);
      root.innerHTML = `<div class="panel"><div class="panel-body neg">載入檢視失敗：${esc(err.message)}</div></div>`;
    }
  }

  // =========================================================================
  // Bootstrap
  // =========================================================================
  document.addEventListener("DOMContentLoaded", async () => {
    document.querySelectorAll("#navTabs .nav-btn").forEach((btn) =>
      btn.addEventListener("click", () => {
        stopReplay();
        STATE.view = btn.dataset.view;
        render();
      })
    );
    document.querySelectorAll("#marketSwitch .seg-btn").forEach((btn) =>
      btn.addEventListener("click", () => {
        stopReplay();
        const m = btn.dataset.market;
        if (m === "global") {
          STATE.view = "overview";
        } else {
          STATE.market = m;
          STATE.expandedSector = null;
          STATE.rsSector = "ALL";
          STATE.rsSub = "ALL";
          STATE.rsTheme = "ALL";
          STATE.migSelected = new Set();
          STATE.replayIdx = -1;
          if (STATE.view === "overview") STATE.view = "rotation";
        }
        render();
      })
    );
    document.getElementById("healthBtn").addEventListener("click", openIntegrityModal);
    document.getElementById("themeBtn").addEventListener("click", () => {
      STATE.theme = STATE.theme === "dark" ? "light" : "dark";
      localStorage.setItem("mr_theme_v1", STATE.theme);
      render();
    });
    document.getElementById("modalClose").addEventListener("click", closeModal);
    document.getElementById("modalBackdrop").addEventListener("click", (e) => {
      if (e.target.id === "modalBackdrop") closeModal();
    });

    try {
      await initData();
      render();
    } catch (err) {
      document.getElementById("appRoot").innerHTML = `<div class="panel"><div class="panel-body neg">初始化市場資料失敗：${esc(err.message)}</div></div>`;
    }
  });
})();
