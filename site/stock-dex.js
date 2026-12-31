/**
 * Market Radar V2.0 — Stock Dex (個股圖鑑與全市場本地搜尋模組)
 *
 * Design Principles:
 * - Zero card rarity, zero S/A/B/C grades, zero gacha/collection reward mechanics.
 * - Directly reads live RS data from Market Radar (never duplicates or alters RS formulas).
 * - 100% local frontend search index across TW + US full market (zero AI / external API per search).
 * - On-demand sharded loading for L1/L2/L4 profiles & 30-day events.
 * - Preserves underlying page filters and scroll position when opening/closing the drawer.
 */

(function () {
  "use strict";

  const RS_SCANNER_URL = "https://wyverner2005.github.io/knowledge-planet/trading-in-the-zone/rs_30m_4h_1d.html";
  const DEX_SHARDS = 16;

  const DEX = {
    indexLoaded: false,
    indexPromise: null,
    indexItems: [],        // merged TW + US compact index items
    themeIndex: null,
    themePromise: null,
    profileCache: { tw: {}, us: {} },
    profileShardPromises: { tw: {}, us: {} },
    eventCache: { tw: {}, us: {} },
    eventShardPromises: { tw: {}, us: {} },
    isOpen: false,
    currentUid: null,
    compare: new Set(),
    searchModalOpen: false,
    // Shared search state
    searchState: {
      query: "",
      market: "all",       // all | tw | us
      sort: "rs",          // rs | rs_d5 | code | name
      sector: "ALL",
      theme: "ALL",
      limit: 30,
    },
    // Host bridge callbacks injected by app.js
    host: null,
  };

  function esc(str) {
    return String(str ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function shardForCode(code, numShards = DEX_SHARDS) {
    let h = 0;
    const s = String(code || "");
    for (let i = 0; i < s.length; i++) {
      h = (Math.imul(h, 31) + s.charCodeAt(i)) >>> 0;
    }
    return h % numShards;
  }

  async function fetchJSON(url) {
    const r = await fetch(url, { cache: "no-cache" });
    if (!r.ok) throw new Error(`HTTP ${r.status}`);
    return r.json();
  }

  function getHostData(market) {
    return DEX.host?.getMarketData?.(market) || null;
  }

  function findLiveStock(market, code) {
    const md = getHostData(market);
    if (!md || !Array.isArray(md.stocks)) return null;
    return md.stocks.find((s) => s.code === code) || null;
  }

  function fmtSigned(v, dec = 0, suffix = "") {
    if (v == null || Number.isNaN(Number(v))) return `<span class="muted">未提供</span>`;
    const n = Number(v);
    const cls = n > 0 ? "pos" : n < 0 ? "neg" : "muted";
    return `<span class="num ${cls}">${n > 0 ? "+" : ""}${n.toFixed(dec)}${suffix}</span>`;
  }

  function fmtTurnover(v, market) {
    if (!v || v <= 0) return "未提供";
    if (market === "tw") {
      return v >= 1e8 ? `${(v / 1e8).toFixed(1)}億` : `${(v / 1e4).toFixed(0)}萬`;
    }
    if (v >= 1e9) return `$${(v / 1e9).toFixed(2)}B`;
    if (v >= 1e6) return `$${(v / 1e6).toFixed(1)}M`;
    return `$${(v / 1e3).toFixed(0)}K`;
  }

  function rsBadgeHtml(rs, lg = false) {
    if (rs == null || Number.isNaN(Number(rs))) return `<span class="rs-badge rs-low">未提供</span>`;
    const n = Math.round(Number(rs));
    const cls = n >= 90 ? "rs-90" : n >= 80 ? "rs-80" : n >= 70 ? "rs-70" : n >= 50 ? "rs-mid" : "rs-low";
    return `<span class="rs-badge ${cls} ${lg ? "lg" : ""}">${n}</span>`;
  }

  function inferVisualFallback(sector, sub, themes) {
    const hay = `${sector || ""} ${sub || ""} ${(themes || []).join(" ")}`.toLowerCase();
    if (/低軌衛星|衛星|太空|satellite|space/.test(hay)) return "satellite";
    if (/資訊安全|資安|cybersecurity/.test(hay)) return "cybersecurity";
    if (/國防|軍工|航太|defense|aerospace/.test(hay)) return "defense";
    if (/交換器|光通訊|cpo|通信網路|網通|networking/.test(hay)) return "networking";
    if (/伺服器|散熱|水冷|資料中心|server|data center/.test(hay)) return "ai-server";
    if (/工業電腦|邊緣 ai|機器人|自動化|ipc|edge ai/.test(hay)) return "industrial-ipc";
    if (/半導體|晶圓|ic 設計|封測|cowos|semiconductor/.test(hay)) return "semiconductor";
    if (/生技|醫療|新藥|biotech|health care/.test(hay)) return "biotech";
    if (/能源|電力|重電|綠能|energy|utilities/.test(hay)) return "energy";
    if (/軟體|雲端|資訊服務|software|cloud/.test(hay)) return "software-cloud";
    if (/金融|銀行|financials/.test(hay)) return "financials";
    if (/消費|食品|百貨|汽車|consumer/.test(hay)) return "consumer";
    if (/航運|鋼鐵|水泥|塑膠|化學|materials|industrials/.test(hay)) return "materials-shipping";
    return "default-market";
  }

  // =========================================================================
  // Local Search Index Loader (with seamless fallback to latest_tw / latest_us)
  // =========================================================================
  function buildFallbackIndexFromLive() {
    const items = [];
    for (const m of ["tw", "us"]) {
      const md = getHostData(m);
      if (!md || !Array.isArray(md.stocks)) continue;
      const cMap = new Map((md.concept_index || []).map((c) => [c.concept_id, c]));
      for (const s of md.stocks) {
        const themes = (s.concepts || []).map((cid) => cMap.get(cid)?.name).filter(Boolean);
        const aliases = [];
        (s.concepts || []).forEach((cid) => {
          const ci = cMap.get(cid);
          if (ci?.aliases) ci.aliases.slice(0, 3).forEach((a) => aliases.push(a));
        });
        items.push({
          m,
          c: s.code,
          n: s.name || s.code,
          ne: m === "us" ? (s.name || "") : "",
          s: s.sector || "",
          sub: s.sub_industry || "",
          ex: s.exchange || "",
          t: themes,
          a: aliases,
          v: inferVisualFallback(s.sector, s.sub_industry, themes),
          sh: shardForCode(s.code),
          cur: 0,
          ev: 0,
        });
      }
    }
    return items;
  }

  function ensureIndexLoaded() {
    if (DEX.indexLoaded) return Promise.resolve(DEX.indexItems);
    if (!DEX.indexPromise) {
      DEX.indexPromise = Promise.all([
        fetchJSON("./data/stock-dex/index/tw.json").catch(() => null),
        fetchJSON("./data/stock-dex/index/us.json").catch(() => null),
      ]).then(([twIdx, usIdx]) => {
        const merged = [];
        if (twIdx && Array.isArray(twIdx.items)) merged.push(...twIdx.items);
        if (usIdx && Array.isArray(usIdx.items)) merged.push(...usIdx.items);
        const fallback = buildFallbackIndexFromLive().filter(it => (it.m === "tw" && !twIdx?.items?.length) || (it.m === "us" && !usIdx?.items?.length));
        DEX.indexItems = [...merged, ...fallback];
        // Precompute lowercase search haystack for 60fps local filtering
        for (const it of DEX.indexItems) {
          it._hay = `${it.c} ${it.n} ${it.ne || ""} ${it.s} ${it.sub} ${(it.t || []).join(" ")} ${(it.a || []).join(" ")}`.toLowerCase();
          it._codeLow = String(it.c || "").toLowerCase();
          it._nameLow = String(it.n || "").toLowerCase();
        }
        DEX.indexLoaded = true;
        return DEX.indexItems;
      });
    }
    return DEX.indexPromise;
  }

  async function loadProfile(market, code) {
    if (DEX.profileCache[market][code]) return DEX.profileCache[market][code];
    const sh = shardForCode(code, DEX_SHARDS);
    if (!DEX.profileShardPromises[market][sh]) {
      DEX.profileShardPromises[market][sh] = fetchJSON(`./data/stock-dex/profiles/${market}/s${sh}.json`)
        .then((shard) => {
          if (shard && typeof shard === "object") Object.assign(DEX.profileCache[market], shard);
          return shard;
        })
        .catch(() => { delete DEX.profileShardPromises[market][sh]; return null; });
    }
    await DEX.profileShardPromises[market][sh];
    return DEX.profileCache[market][code] || null;
  }

  async function loadEvents(market, code) {
    if (DEX.eventCache[market][code] !== undefined) return DEX.eventCache[market][code];
    const sh = shardForCode(code, DEX_SHARDS);
    if (!DEX.eventShardPromises[market][sh]) {
      DEX.eventShardPromises[market][sh] = fetchJSON(`./data/stock-dex/events/${market}/s${sh}.json`)
        .then((shard) => {
          if (shard && typeof shard === "object") {
            for (const [k, v] of Object.entries(shard)) {
              DEX.eventCache[market][k] = Array.isArray(v) ? v : [];
            }
          }
          return shard;
        })
        .catch(() => { delete DEX.eventShardPromises[market][sh]; return null; });
    }
    const loaded = await DEX.eventShardPromises[market][sh];
    if (loaded === null) return null;
    if (DEX.eventCache[market][code] === undefined) DEX.eventCache[market][code] = [];
    return DEX.eventCache[market][code];
  }

  // =========================================================================
  // Local Multi-Field Search Engine
  // =========================================================================
  function runSearch(state = DEX.searchState) {
    const items = DEX.indexItems.length ? DEX.indexItems : buildFallbackIndexFromLive();
    const q = (state.query || "").trim().toLowerCase();
    const tokens = q ? q.split(/\s+/).filter(Boolean) : [];
    const mkt = state.market || "all";
    const sec = state.sector || "ALL";
    const thm = state.theme || "ALL";

    const liveMaps = {
      tw: new Map((getHostData("tw")?.stocks || []).map((s) => [s.code, s])),
      us: new Map((getHostData("us")?.stocks || []).map((s) => [s.code, s])),
    };

    const matches = [];
    for (const it of items) {
      if (mkt !== "all" && it.m !== mkt) continue;
      if (sec !== "ALL" && it.s !== sec) continue;
      if (thm !== "ALL") {
        const thmLow = thm.toLowerCase();
        const hasTheme = (it.t || []).some((t) => t.toLowerCase().includes(thmLow)) ||
          (it.a || []).some((a) => a.toLowerCase().includes(thmLow));
        if (!hasTheme) continue;
      }

      let score = 0;
      if (tokens.length) {
        const hay = it._hay || `${it.c} ${it.n} ${it.ne || ""} ${it.s} ${it.sub} ${(it.t || []).join(" ")} ${(it.a || []).join(" ")}`.toLowerCase();
        let allMatch = true;
        for (const tk of tokens) {
          if (!hay.includes(tk)) { allMatch = false; break; }
        }
        if (!allMatch) continue;
        // Relevance boost for exact code/name prefix
        const codeLow = it._codeLow || String(it.c).toLowerCase();
        const nameLow = it._nameLow || String(it.n).toLowerCase();
        if (codeLow === q) score += 1000;
        else if (codeLow.startsWith(q)) score += 400;
        else if (nameLow === q) score += 800;
        else if (nameLow.startsWith(q)) score += 300;
        if (it.cur) score += 25;
      }

      const live = liveMaps[it.m]?.get(it.c) || null;
      matches.push({
        item: it,
        live,
        rs: live?.rs ?? -1,
        rs_d5: live?.rs_d5 ?? -999,
        score,
      });
    }

    const sortKey = state.sort || "rs";
    matches.sort((a, b) => {
      if (tokens.length && sortKey === "rs") {
        // Exact code/name match always floats to top
        const aExact = a.score >= 800 ? 1 : 0;
        const bExact = b.score >= 800 ? 1 : 0;
        if (aExact !== bExact) return bExact - aExact;
      }
      if (sortKey === "rs") return (b.rs - a.rs) || (b.score - a.score) || a.item.c.localeCompare(b.item.c);
      if (sortKey === "rs_d5") return (b.rs_d5 - a.rs_d5) || (b.rs - a.rs);
      if (sortKey === "code") return a.item.c.localeCompare(b.item.c);
      if (sortKey === "name") return a.item.n.localeCompare(b.item.n, "zh-Hant");
      return b.rs - a.rs;
    });

    return matches;
  }

  function getDistinctFilterOptions(marketFilter) {
    const items = DEX.indexItems.length ? DEX.indexItems : buildFallbackIndexFromLive();
    const sectors = new Set();
    const themes = new Set();
    for (const it of items) {
      if (marketFilter !== "all" && it.m !== marketFilter) continue;
      if (it.s) sectors.add(it.s);
      (it.t || []).forEach((t) => themes.add(t));
    }
    return {
      sectors: [...sectors].sort((a, b) => a.localeCompare(b, "zh-Hant")),
      themes: [...themes].sort((a, b) => a.localeCompare(b, "zh-Hant")),
    };
  }

  // =========================================================================
  // Shared Search UI Renderer (used by both Homepage Entry & Global Modal)
  // =========================================================================
  const QUICK_THEMES = ["AI 交換器", "資訊安全", "低軌衛星", "工業電腦", "國防科技", "水冷散熱", "先進封裝"];

  function renderSearchResultsHTML(matches, limit) {
    if (!matches.length) {
      return `<div class="sdx-empty">找不到符合條件的個股，請嘗試其他代號、中文／英文名稱、產品關鍵字或題材標籤。</div>`;
    }
    const shown = matches.slice(0, limit);
    const rows = shown.map(({ item, live }) => {
      const mLabel = item.m === "tw" ? "台股" : "美股";
      const mCls = item.m === "tw" ? "tw" : "us";
      const themesHtml = (item.t || []).slice(0, 1).map((t) => `<span class="sdx-mini-tag">${esc(t)}</span>`).join("");
      const priceHtml = live && live.price != null ? `<span class="num">${live.price.toFixed(2)}</span>` : `<span class="muted">—</span>`;
      const ret1d = live && live.ret_1d != null ? fmtSigned(live.ret_1d, 2, "%") : "";
      return `
        <button type="button" class="sdx-result-row" data-sdx-open="${esc(item.m)}:${esc(item.c)}">
          <div class="sdx-res-left">
            <div class="sdx-res-id">
              <span class="sdx-mkt-pill ${mCls}">${mLabel}</span>
              <span class="mono sdx-res-code">${esc(item.c)}</span>
              <span class="sdx-res-name">${esc(item.n)}</span>
              ${item.ne && item.ne !== item.n ? `<span class="sdx-res-en">${esc(item.ne.slice(0, 28))}</span>` : ""}
              ${item.cur ? `<span class="sdx-cur-dot" title="含深度簡介與研究觀察">●</span>` : ""}
            </div>
            <div class="sdx-res-meta">
              <span class="sdx-res-sec">${esc(item.s)}${item.sub ? ` · ${esc(item.sub)}` : ""}</span>
              ${themesHtml}
            </div>
          </div>
          <div class="sdx-res-right">
            <div class="sdx-res-px">${priceHtml} ${ret1d}</div>
            <div class="sdx-res-rs">
              ${rsBadgeHtml(live?.rs)}
              <span class="subtext mono" title="5D RS 變化">${live?.rs_d5 != null ? (live.rs_d5 > 0 ? "+" : "") + live.rs_d5 : "—"}</span>
            </div>
          </div>
        </button>`;
    }).join("");

    const moreBtn = matches.length > limit
      ? `<div class="sdx-more-wrap"><button type="button" class="btn sm" data-sdx-more>顯示更多結果（已顯示 ${shown.length} / ${matches.length} 檔）</button></div>`
      : "";
    return `<div class="sdx-result-list">${rows}</div>${moreBtn}`;
  }

  function renderHomeSearchWidget(container) {
    if (!container) return;
    const st = DEX.searchState;
    const hasActive = Boolean(st.query.trim()) || st.sector !== "ALL" || st.theme !== "ALL";
    const opts = getDistinctFilterOptions(st.market);
    const matches = hasActive ? runSearch(st) : [];

    container.innerHTML = `
      <div class="sdx-home-bar">
        <div class="sdx-home-input-row">
          <div class="sdx-input-wrap">
            <span class="sdx-search-icon" aria-hidden="true">🔍</span>
            <input type="search" id="sdxHomeInput" class="sdx-search-input"
              placeholder="搜尋台美股全市場：代號 (2330 / NVDA)、公司名、產品或題材 (AI 交換器、資訊安全、低軌衛星、工業電腦、國防科技)..."
              value="${esc(st.query)}" autocomplete="off"/>
            ${hasActive ? `<button type="button" class="sdx-clear-btn" id="sdxHomeClear" title="清除搜尋">✕</button>` : ""}
          </div>
          <div class="segmented sdx-mkt-seg" role="group" aria-label="搜尋市場範圍">
            <button type="button" class="seg-btn ${st.market === "all" ? "active" : ""}" data-sdx-mkt="all">全部</button>
            <button type="button" class="seg-btn ${st.market === "tw" ? "active" : ""}" data-sdx-mkt="tw">台股</button>
            <button type="button" class="seg-btn ${st.market === "us" ? "active" : ""}" data-sdx-mkt="us">美股</button>
          </div>
          <button type="button" class="btn sm sdx-full-search-btn" id="sdxOpenFullSearch" title="開啟完整進階篩選搜尋視窗 (快捷鍵 /)">進階篩選 ↗</button>
        </div>
        <div class="sdx-quick-row">
          <span class="subtext sdx-quick-lbl">熱門題材：</span>
          <div class="sdx-quick-chips">
            ${QUICK_THEMES.map((t) => `<button type="button" class="sdx-chip ${st.query === t || st.theme === t ? "active" : ""}" data-sdx-quick="${esc(t)}">${esc(t)}</button>`).join("")}
          </div>
        </div>
        ${hasActive ? `
          <div class="sdx-home-results-panel">
            <div class="sdx-res-toolbar">
              <span class="subtext">命中 <strong class="num" style="color:var(--text)">${matches.length}</strong> 檔台美股（點擊開啟 Stock Dex 個股圖鑑）</span>
              <div class="ctrl-row">
                <select id="sdxHomeSecSel" class="sdx-mini-sel" aria-label="篩選官方產業">
                  <option value="ALL">全部產業</option>
                  ${opts.sectors.map((s) => `<option value="${esc(s)}" ${st.sector === s ? "selected" : ""}>${esc(s)}</option>`).join("")}
                </select>
                <select id="sdxHomeSortSel" class="sdx-mini-sel" aria-label="排序方式">
                  <option value="rs" ${st.sort === "rs" ? "selected" : ""}>依 RS 分數</option>
                  <option value="rs_d5" ${st.sort === "rs_d5" ? "selected" : ""}>依 5D RS 變化</option>
                  <option value="code" ${st.sort === "code" ? "selected" : ""}>依代號</option>
                  <option value="name" ${st.sort === "name" ? "selected" : ""}>依名稱</option>
                </select>
              </div>
            </div>
            ${renderSearchResultsHTML(matches, st.limit)}
          </div>` : ""}
      </div>`;

    const input = container.querySelector("#sdxHomeInput");
    let debounce = null;
    input?.addEventListener("focus", () => { ensureIndexLoaded(); });
    input?.addEventListener("input", (e) => {
      DEX.searchState.query = e.target.value;
      DEX.searchState.limit = 30;
      clearTimeout(debounce);
      debounce = setTimeout(async () => {
        await ensureIndexLoaded();
        const pos = input.selectionStart;
        renderHomeSearchWidget(container);
        const nextInput = container.querySelector("#sdxHomeInput");
        if (nextInput) {
          nextInput.focus();
          try { nextInput.setSelectionRange(pos, pos); } catch (_) {}
        }
      }, 120);
    });
    container.querySelector("#sdxHomeClear")?.addEventListener("click", () => {
      DEX.searchState.query = "";
      DEX.searchState.sector = "ALL";
      DEX.searchState.theme = "ALL";
      DEX.searchState.limit = 30;
      renderHomeSearchWidget(container);
    });
    container.querySelectorAll("[data-sdx-mkt]").forEach((b) =>
      b.addEventListener("click", async () => {
        await ensureIndexLoaded();
        DEX.searchState.market = b.dataset.sdxMkt;
        DEX.searchState.sector = "ALL";
        DEX.searchState.limit = 30;
        renderHomeSearchWidget(container);
      })
    );
    container.querySelectorAll("[data-sdx-quick]").forEach((b) =>
      b.addEventListener("click", async () => {
        await ensureIndexLoaded();
        const t = b.dataset.sdxQuick;
        DEX.searchState.query = DEX.searchState.query === t ? "" : t;
        DEX.searchState.theme = "ALL";
        DEX.searchState.sector = "ALL";
        DEX.searchState.limit = 30;
        renderHomeSearchWidget(container);
      })
    );
    container.querySelector("#sdxHomeSecSel")?.addEventListener("change", (e) => {
      DEX.searchState.sector = e.target.value;
      DEX.searchState.limit = 30;
      renderHomeSearchWidget(container);
    });
    container.querySelector("#sdxHomeSortSel")?.addEventListener("change", (e) => {
      DEX.searchState.sort = e.target.value;
      renderHomeSearchWidget(container);
    });
    container.querySelector("#sdxOpenFullSearch")?.addEventListener("click", () => openSearchModal());
    container.querySelectorAll("[data-sdx-open]").forEach((btn) =>
      btn.addEventListener("click", () => {
        const [m, c] = btn.dataset.sdxOpen.split(":");
        openDrawer(m, c);
      })
    );
    container.querySelector("[data-sdx-more]")?.addEventListener("click", () => {
      DEX.searchState.limit += 40;
      renderHomeSearchWidget(container);
    });
  }

  // =========================================================================
  // Global Search Modal (Accessible from any view via Topbar button or `/`)
  // =========================================================================
  function ensureDomContainers() {
    if (!document.getElementById("sdxDrawerBackdrop")) {
      const wrap = document.createElement("div");
      wrap.innerHTML = `
        <div class="sdx-backdrop" id="sdxDrawerBackdrop" aria-hidden="true">
          <aside class="sdx-drawer" id="sdxDrawer" role="dialog" aria-modal="true" aria-label="Stock Dex 個股圖鑑"></aside>
        </div>
        <div class="sdx-search-backdrop" id="sdxSearchBackdrop" aria-hidden="true">
          <div class="sdx-search-modal" id="sdxSearchModal" role="dialog" aria-modal="true" aria-label="Stock Dex 全市場個股搜尋"></div>
        </div>`;
      document.body.appendChild(wrap);

      document.getElementById("sdxDrawerBackdrop").addEventListener("click", (e) => {
        if (e.target.id === "sdxDrawerBackdrop") closeDrawer();
      });
      document.getElementById("sdxSearchBackdrop").addEventListener("click", (e) => {
        if (e.target.id === "sdxSearchBackdrop") closeSearchModal();
      });
    }
  }

  async function openSearchModal(preset = null) {
    ensureDomContainers();
    if (preset) {
      DEX.searchState.query = preset.query ?? "";
      DEX.searchState.market = preset.market ?? "all";
      DEX.searchState.sector = preset.sector ?? "ALL";
      DEX.searchState.theme = preset.theme ?? "ALL";
      DEX.searchState.sort = preset.sort ?? "rs";
      DEX.searchState.limit = 40;
    }
    DEX.searchModalOpen = true;
    const bd = document.getElementById("sdxSearchBackdrop");
    bd.classList.add("open");
    bd.setAttribute("aria-hidden", "false");
    document.body.classList.add("sdx-lock");
    await ensureIndexLoaded();
    renderSearchModalBody();
    setTimeout(() => document.getElementById("sdxModalInput")?.focus(), 40);
  }

  function closeSearchModal() {
    DEX.searchModalOpen = false;
    const bd = document.getElementById("sdxSearchBackdrop");
    if (bd) {
      bd.classList.remove("open");
      bd.setAttribute("aria-hidden", "true");
    }
    if (!DEX.isOpen) document.body.classList.remove("sdx-lock");
  }

  function renderSearchModalBody() {
    const modal = document.getElementById("sdxSearchModal");
    if (!modal) return;
    const st = DEX.searchState;
    const opts = getDistinctFilterOptions(st.market);
    const matches = runSearch(st);

    modal.innerHTML = `
      <div class="sdx-modal-head">
        <div class="sdx-modal-title">
          <span>📇 Stock Dex 全市場個股搜尋</span>
          <span class="tag mono">${DEX.indexItems.length.toLocaleString()} 檔台美股本地索引</span>
        </div>
        <button type="button" class="btn sm" id="sdxModalClose">✕ 關閉</button>
      </div>
      <div class="sdx-modal-controls">
        <div class="sdx-input-wrap" style="flex:1">
          <span class="sdx-search-icon" aria-hidden="true">🔍</span>
          <input type="search" id="sdxModalInput" class="sdx-search-input"
            placeholder="輸入代號、公司名、英文名、產品或題材（如 2330、NVDA、AI 交換器、資訊安全、低軌衛星）..."
            value="${esc(st.query)}" autocomplete="off"/>
        </div>
        <div class="sdx-modal-filter-row">
          <div class="segmented">
            <button type="button" class="seg-btn ${st.market === "all" ? "active" : ""}" data-sm-mkt="all">全部</button>
            <button type="button" class="seg-btn ${st.market === "tw" ? "active" : ""}" data-sm-mkt="tw">台股 TW</button>
            <button type="button" class="seg-btn ${st.market === "us" ? "active" : ""}" data-sm-mkt="us">美股 US</button>
          </div>
          <select id="sdxModalSecSel">
            <option value="ALL">全部官方產業 (${opts.sectors.length})</option>
            ${opts.sectors.map((s) => `<option value="${esc(s)}" ${st.sector === s ? "selected" : ""}>${esc(s)}</option>`).join("")}
          </select>
          <select id="sdxModalThemeSel">
            <option value="ALL">全部動態題材 (${opts.themes.length})</option>
            ${opts.themes.map((t) => `<option value="${esc(t)}" ${st.theme === t ? "selected" : ""}>${esc(t)}</option>`).join("")}
          </select>
          <select id="sdxModalSortSel">
            <option value="rs" ${st.sort === "rs" ? "selected" : ""}>排序：RS 分數</option>
            <option value="rs_d5" ${st.sort === "rs_d5" ? "selected" : ""}>排序：5D RS 變化</option>
            <option value="code" ${st.sort === "code" ? "selected" : ""}>排序：代號</option>
            <option value="name" ${st.sort === "name" ? "selected" : ""}>排序：名稱</option>
          </select>
          ${(st.query || st.sector !== "ALL" || st.theme !== "ALL" || st.market !== "all") ? `<button type="button" class="btn sm" id="sdxModalReset">重設</button>` : ""}
        </div>
        <div class="sdx-quick-chips" style="margin-top:6px">
          ${QUICK_THEMES.map((t) => `<button type="button" class="sdx-chip ${st.query === t || st.theme === t ? "active" : ""}" data-sm-quick="${esc(t)}">${esc(t)}</button>`).join("")}
        </div>
      </div>
      <div class="sdx-modal-meta">
        <span class="subtext">符合 <strong class="num" style="color:var(--text)">${matches.length.toLocaleString()}</strong> 檔（前端本地即時索引，零外部 API 呼叫）</span>
      </div>
      <div class="sdx-modal-body">
        ${renderSearchResultsHTML(matches, st.limit)}
      </div>`;

    modal.querySelector("#sdxModalClose")?.addEventListener("click", closeSearchModal);
    const inp = modal.querySelector("#sdxModalInput");
    let tmr = null;
    inp?.addEventListener("input", (e) => {
      DEX.searchState.query = e.target.value;
      DEX.searchState.limit = 40;
      clearTimeout(tmr);
      tmr = setTimeout(() => {
        const pos = inp.selectionStart;
        renderSearchModalBody();
        const ni = document.getElementById("sdxModalInput");
        if (ni) { ni.focus(); try { ni.setSelectionRange(pos, pos); } catch (_) {} }
      }, 100);
    });
    modal.querySelectorAll("[data-sm-mkt]").forEach((b) =>
      b.addEventListener("click", () => {
        DEX.searchState.market = b.dataset.smMkt;
        DEX.searchState.sector = "ALL";
        DEX.searchState.theme = "ALL";
        DEX.searchState.limit = 40;
        renderSearchModalBody();
      })
    );
    modal.querySelector("#sdxModalSecSel")?.addEventListener("change", (e) => { DEX.searchState.sector = e.target.value; DEX.searchState.limit = 40; renderSearchModalBody(); });
    modal.querySelector("#sdxModalThemeSel")?.addEventListener("change", (e) => { DEX.searchState.theme = e.target.value; DEX.searchState.limit = 40; renderSearchModalBody(); });
    modal.querySelector("#sdxModalSortSel")?.addEventListener("change", (e) => { DEX.searchState.sort = e.target.value; renderSearchModalBody(); });
    modal.querySelector("#sdxModalReset")?.addEventListener("click", () => {
      DEX.searchState = { query: "", market: "all", sort: "rs", sector: "ALL", theme: "ALL", limit: 40 };
      renderSearchModalBody();
    });
    modal.querySelectorAll("[data-sm-quick]").forEach((b) =>
      b.addEventListener("click", () => {
        const t = b.dataset.smQuick;
        DEX.searchState.query = DEX.searchState.query === t ? "" : t;
        DEX.searchState.theme = "ALL";
        DEX.searchState.limit = 40;
        renderSearchModalBody();
      })
    );
    modal.querySelectorAll("[data-sdx-open]").forEach((btn) =>
      btn.addEventListener("click", () => {
        const [m, c] = btn.dataset.sdxOpen.split(":");
        openDrawer(m, c);
      })
    );
    modal.querySelector("[data-sdx-more]")?.addEventListener("click", () => {
      DEX.searchState.limit += 50;
      renderSearchModalBody();
    });
  }

  // =========================================================================
  // Shared Stock Dex Card Drawer (Desktop Side Drawer / Mobile Fullscreen)
  // =========================================================================
  async function openDrawer(market, code) {
    if (!market || !code) return;
    const mkt = market === "us" ? "us" : "tw";
    ensureDomContainers();
    DEX.isOpen = true;
    DEX.currentUid = `${mkt}:${code}`;

    const bd = document.getElementById("sdxDrawerBackdrop");
    const drawer = document.getElementById("sdxDrawer");
    bd.classList.add("open");
    bd.setAttribute("aria-hidden", "false");
    document.body.classList.add("sdx-lock");

    // Instant skeleton using live Market Radar data while sharded profile/events load
    const live = findLiveStock(mkt, code);
    drawer.innerHTML = renderDrawerHTML(mkt, code, live, null, null, true);
    bindDrawerEvents(drawer, mkt, code, live, null);

    const [profile, events] = await Promise.all([
      loadProfile(mkt, code),
      loadEvents(mkt, code),
      ensureIndexLoaded(),
    ]);
    if (DEX.currentUid !== `${mkt}:${code}` || !DEX.isOpen) return;

    drawer.innerHTML = renderDrawerHTML(mkt, code, live, profile, events, false);
    bindDrawerEvents(drawer, mkt, code, live, profile);
  }

  function closeDrawer() {
    DEX.isOpen = false;
    DEX.currentUid = null;
    const bd = document.getElementById("sdxDrawerBackdrop");
    if (bd) {
      bd.classList.remove("open");
      bd.setAttribute("aria-hidden", "true");
    }
    if (!DEX.searchModalOpen) document.body.classList.remove("sdx-lock");
  }

  function verificationBadge(type, label) {
    const map = {
      official_filing: { cls: "sdx-v-official", txt: label || "公司公告／官方說法" },
      confirmed_fact: { cls: "sdx-v-fact", txt: label || "已確認事實" },
      market_rumor: { cls: "sdx-v-rumor", txt: label || "市場傳聞" },
      ai_inference: { cls: "sdx-v-ai", txt: label || "AI 分析與推論" },
    };
    const info = map[type] || map.official_filing;
    return `<span class="sdx-v-badge ${info.cls}">${esc(info.txt)}</span>`;
  }

  function relationCandidates(market,code,sector,subIndustry,themes) {
    const names=new Set(themes.map(t=>t.name));
    const own=getHostData(market);
    const ownStock=findLiveStock(market,code);
    const ownIds=new Set(ownStock?.concepts||[]);
    const ownKeys=new Set((own?.concept_index||[]).filter(c=>ownIds.has(c.concept_id)||names.has(c.name)).map(c=>c.pair_key).filter(Boolean));
    const other=market==="tw"?"us":"tw", otherData=getHostData(other);
    const mapped=(otherData?.concept_index||[]).filter(c=>c.pair_key&&ownKeys.has(c.pair_key));
    const mappedIds=new Map(mapped.map(c=>[c.concept_id,c.name]));
    const mappedNames=new Set(mapped.map(c=>c.name));
    const liveMaps=Object.fromEntries(["tw","us"].map(m=>[m,new Map((getHostData(m)?.stocks||[]).map(s=>[s.code,s]))]));
    return DEX.indexItems.filter(it=>it.m!==market||it.c!==code).map(it=>{
      const live=liveMaps[it.m].get(it.c)||null;
      const direct=(it.t||[]).filter(t=>names.has(t));
      const paired=it.m===other?[...(it.t||[]).filter(t=>mappedNames.has(t)),...(live?.concepts||[]).filter(id=>mappedIds.has(id)).map(id=>mappedIds.get(id))]:[];
      const shared=[...new Set([...direct,...paired])];
      const sub=!!subIndustry&&it.sub===subIndustry, sec=it.m===market&&it.s===sector;
      const weight=shared.length*10+(sub?3:0)+(sec?1:0);
      return {it,shared,sub,sec,live,weight,paired:paired.length>0};
    }).filter(x=>x.weight>0).sort((a,b)=>b.weight-a.weight||((b.live?.rs??-1)-(a.live?.rs??-1)));
  }
  function renderRelations(market,code,sector,subIndustry,themes){
    const matches=relationCandidates(market,code,sector,subIndustry,themes);
    const shared=matches.filter(x=>x.shared.length&&x.it.m===market).slice(0,6);
    const peers=matches.filter(x=>!x.shared.length&&(x.sub||x.sec)).slice(0,4);
    const cross=matches.filter(x=>x.it.m!==market&&x.shared.length).slice(0,4);
    const group=(label,items)=>items.length?`<h4 class="mr3-rel-label">${label}</h4><div class="mr3-rel-grid">${items.map(x=>`<button type="button" class="mr3-rel-card" data-sdx-related="${esc(x.it.m)}:${esc(x.it.c)}"><div><strong>${esc(x.it.c)}</strong> <small>${x.it.m==="tw"?"台股":"美股"}</small><span>${esc(x.it.n)}</span><small>${esc(x.shared[0]||x.it.sub||x.it.s)}</small></div><b>${x.live?.rs??"—"}<small>RS</small></b></button>`).join("")}</div>`:"";
    return `<section class="sdx-section mr3-relations"><div class="sdx-sec-head"><h3>產業關係探索</h3></div><div class="mr3-rel-root"><strong>${esc(code)}</strong><span>${esc(subIndustry||sector)}</span></div>${group("共同題材",shared)}${group("跨市場相關公司",cross)}${group("同產業公司",peers)}${!matches.length?'<p class="subtext">目前沒有可比對的產業或題材。</p>':""}<p class="sdx-disclaimer">依已發布產業分類、共同題材及跨市場題材對照推導關聯，不代表供應、客戶或投資關係。點擊公司繼續探索。</p></section>`;
  }
  function compareHtml(){
    if(!DEX.compare.size)return "";
    const stocks=[...DEX.compare].map(uid=>{let [m,c]=uid.split(":");return {m,c,s:findLiveStock(m,c)}});
    return `<section class="sdx-section mr3-compare"><div class="sdx-sec-head"><h3>個股比較（${stocks.length}/4）</h3><button class="btn sm" id="sdxClearCompare">清除</button></div><div class="mr3-compare-scroll"><table><thead><tr><th>指標</th>${stocks.map(x=>`<th>${esc(x.c)}<small>${x.m==="tw"?"台股":"美股"}</small></th>`).join("")}</tr></thead><tbody>${[["RS","rs"],["5日","ret_5d"],["20日","ret_20d"],["60日","ret_60d"],["RS 5日變化","rs_d5"]].map(([l,k])=>`<tr><th>${l}</th>${stocks.map(x=>`<td>${x.s?.[k]==null?"—":k.startsWith("ret")?fmtSigned(x.s[k],1,"%"):esc(x.s[k])}</td>`).join("")}</tr>`).join("")}</tbody></table></div></section>`;
  }
  function bindCompare(section,drawer){section.querySelector("#sdxClearCompare")?.addEventListener("click",()=>{DEX.compare.clear();section.innerHTML="";let b=drawer.querySelector("#sdxCompareBtn");if(b)b.textContent="＋ 比較";});}

  function renderDrawerHTML(market, code, live, profile, events, isLoading) {
    const md = getHostData(market);
    const totalUniverse = md?.universe_count || md?.stocks?.length || null;
    const asOfDate = md?.as_of_date || "未提供";
    const cMap = new Map((md?.concept_index || []).map((c) => [c.concept_id, c]));

    const indexed = DEX.indexItems.find(it=>it.m===market&&it.c===code);
    const name = profile?.name || live?.name || indexed?.n || code;
    const fullName = profile?.full_name && profile.full_name !== name ? profile.full_name : "";
    const nameEn = profile?.name_en || (market === "us" ? name : "");
    const exchange = profile?.exchange || live?.exchange || indexed?.ex || (market === "tw" ? "TWSE" : "US");
    const sector = profile?.official_sector || live?.sector || indexed?.s || "未提供";
    const subIndustry = profile?.sub_industry || live?.sub_industry || indexed?.sub || "";

    // Merge themes from profile + live Market Radar concepts
    const themes = [];
    const seenT = new Set();
    if (profile?.themes?.length) {
      profile.themes.forEach((t) => {
        if (t?.name && !seenT.has(t.name)) { seenT.add(t.name); themes.push(t); }
      });
    }
    if (live?.concepts?.length) {
      live.concepts.forEach((cid) => {
        const ci = cMap.get(cid);
        if (ci && !seenT.has(ci.name)) {
          seenT.add(ci.name);
          themes.push({ id: cid, name: ci.name, name_en: ci.name_en || "" });
        }
      });
    }

    for(const n of indexed?.t || []) if(!seenT.has(n)){seenT.add(n);themes.push({name:n});}
    const visualSlug = profile?.sector_visual || inferVisualFallback(sector, subIndustry, themes.map((t) => t.name));
    const starred = DEX.host?.isWatched?.(market, code) || false;
    const tvSym = live?.tv_symbol || (market === "tw" ? `${exchange === "TPEX" ? "TPEX" : "TWSE"}:${code}` : code);
    const tvLink = `https://www.tradingview.com/chart/?symbol=${encodeURIComponent(tvSym)}&interval=60`;
    const website = profile?.website || "";
    const irUrl = profile?.ir_url || (market === "tw" ? `https://mops.twse.com.tw/mops/web/t146sb05?co_id=${code}` : `https://www.sec.gov/edgar/search/#/q=${code}`);
    const irLabel = profile?.ir_url ? "投資人關係 ↗" : (market === "tw" ? "公開資訊觀測站 ↗" : "SEC EDGAR ↗");

    // Monogram mark (no unauthorized third-party images)
    const monoTxt = market === "tw" ? code.slice(0, 4) : code.slice(0, 4);

    // Section C: Live RS Metrics (strictly from existing Market Radar data; never fabricated)
    const rsVal = live?.rs ?? null;
    const rankStr = live?.rank != null ? `#${live.rank}${totalUniverse ? ` / ${totalUniverse}` : ""}` : "未提供";
    const secRankStr = live?.sector_rank != null ? `#${live.sector_rank}（${esc(sector)}）` : "未提供";
    const priceStr = live?.price != null ? live.price.toFixed(2) : "未提供";
    const turnoverStr = live?.turnover ? fmtTurnover(live.turnover, market) : "未提供";

    // Section D: Company Summary
    const summaryText = profile?.summary_zh
      || (isLoading ? "正在載入公司基本資料..." : `${name}（${code}）屬 ${exchange} 市場「${sector}」產業。公司資料分片暫時未能載入，可重新整理或查閱官方來源。`);
    const tierBadge = profile?.profile_tier === "curated"
      ? `<span class="tag lead">已整理深度簡介</span>`
       : `<span class="tag">${!profile ? "索引備援" : profile.profile_tier==="index_recovered" ? "市場索引基本資料" : "官方 L1 基礎資料"}</span>`;

    // Section F: Recent 30-day Events
    let eventsHtml = "";
    if (isLoading) {
      eventsHtml = `<div class="subtext">正在載入近期事件與公告...</div>`;
    } else if (events === null) {
      eventsHtml = `<div class="subtext">近期事件資料暫時無法載入，請稍後重試。</div>`;
    } else if (!events.length) {
      eventsHtml = `<div class="sdx-empty-box">尚無近期研究紀錄<div class="subtext" style="margin-top:4px">僅呈現近 30 日具日期與來源之官方公告或已驗證事件，不虛構推論。</div></div>`;
    } else {
      eventsHtml = `<div class="sdx-event-list">${events.slice(0, 5).map((ev) => `
        <article class="sdx-event-item">
          <div class="sdx-event-top">
            <span class="mono sdx-event-date">${esc(ev.date || "未提供")}</span>
            ${verificationBadge(ev.verification_type, ev.verification_label)}
          </div>
          <div class="sdx-event-title">${esc(ev.title)}</div>
          ${ev.summary ? `<p class="sdx-event-summary">${esc(ev.summary)}</p>` : ""}
          <div class="sdx-event-foot">
            ${ev.impact ? `<span class="subtext">影響：${esc(ev.impact)}</span>` : ""}
            <span class="sdx-event-links">
              ${ev.source_url ? `<a href="${esc(ev.source_url)}" target="_blank" rel="noopener">${esc(ev.source_name || "原始來源")} ↗</a>` : ""}
              ${ev.updated_at ? `<span class="muted mono">更新 ${esc(ev.updated_at.slice(0, 10))}</span>` : ""}
            </span>
          </div>
        </article>`).join("")}</div>`;
    }

    // Section G: Research Observations & Risks
    const rn = profile?.research_notes;
    const researchHtml = rn ? `
      <div class="sdx-research-grid">
        ${rn.market_focus?.length ? `<div class="sdx-r-box"><div class="sdx-r-lbl">目前市場關注原因</div><ul>${rn.market_focus.map((x) => `<li>${esc(x)}</li>`).join("")}</ul></div>` : ""}
        ${rn.catalysts?.length ? `<div class="sdx-r-box"><div class="sdx-r-lbl">潛在催化因子</div><ul>${rn.catalysts.map((x) => `<li>${esc(x)}</li>`).join("")}</ul></div>` : ""}
        ${rn.risks?.length ? `<div class="sdx-r-box sdx-r-risk"><div class="sdx-r-lbl">主要風險</div><ul>${rn.risks.map((x) => `<li>${esc(x)}</li>`).join("")}</ul></div>` : ""}
        ${rn.watch_questions?.length ? `<div class="sdx-r-box"><div class="sdx-r-lbl">持續追蹤問題</div><ul>${rn.watch_questions.map((x) => `<li>${esc(x)}</li>`).join("")}</ul></div>` : ""}
      </div>
      <div class="sdx-disclaimer">以上為結構化研究觀點與觀察重點（更新 ${esc(rn.updated_at || asOfDate)}），不構成任何買賣或投資建議。</div>`
      : `<div class="sdx-empty-box">尚無近期研究觀察與風險紀錄<div class="subtext" style="margin-top:4px">此區僅於增量研究完成後呈現，屬研究觀點、非投資建議。</div></div>`;

    return `
      <div class="sdx-drawer-sticky">
        <div class="sdx-drawer-bar">
          <div class="sdx-drawer-bar-id">
            <span class="sdx-mkt-pill ${market}">${market === "tw" ? "台股 TW" : "美股 US"}</span>
            <span class="mono" style="font-weight:700;font-size:18px">${esc(code)}</span>
            <span style="font-weight:600;overflow:hidden;text-overflow:ellipsis;white-space:nowrap">${esc(name)}</span>
          </div>
          <div class="ctrl-row" style="gap:6px">
            <button type="button" class="star-btn ${starred ? "on" : ""}" id="sdxStarBtn" title="加入／取消收藏">${starred ? "★" : "☆"}</button>
            <button type="button" class="btn sm" id="sdxCompareBtn" title="加入比較">${DEX.compare.has(market+":"+code)?"✓ 比較":"＋ 比較"}</button>
            <button type="button" class="btn sm" id="sdxCloseBtn" aria-label="關閉個股圖鑑">✕ 關閉</button>
          </div>
        </div>
      </div>

      <div class="sdx-drawer-scroll">
        <!-- B. Sector Visual Hero Banner -->
        <div class="sdx-hero-banner">
          <img src="./assets/sectors/${esc(visualSlug)}.svg" alt="${esc(sector)} 產業主視覺" loading="lazy" class="sdx-hero-img"/>
          <div class="sdx-hero-overlay">
            <div class="sdx-monogram mono">${esc(monoTxt)}</div>
            <div class="sdx-hero-ident">
              <div class="sdx-hero-title">
                <span class="mono">${esc(code)}</span>
                <span>${esc(name)}</span>
              </div>
              ${nameEn && nameEn !== name ? `<div class="sdx-hero-en">${esc(nameEn)}</div>` : ""}
              ${fullName ? `<div class="sdx-hero-sub">${esc(fullName)}</div>` : ""}
            </div>
          </div>
        </div>

        <!-- A. Company Identification Metadata Strip -->
        <div class="sdx-ident-strip">
          <span class="tag">${esc(exchange)}</span>
          <span class="tag">${esc(sector)}</span>
          ${subIndustry ? `<span class="tag">${esc(subIndustry)}</span>` : ""}
          ${profile?.listing_date ? `<span class="subtext mono">掛牌 ${esc(profile.listing_date)}</span>` : ""}
        </div>

        <!-- C. Dynamic Market Data (Existing Market Radar RS) -->
        <section class="sdx-section">
          <div class="sdx-sec-head">
            <h3>動態市場數據</h3>
            <span class="subtext mono">基準日 ${esc(asOfDate)}</span>
          </div>
          <div class="sdx-metrics-grid">
            <div class="sdx-m-card sdx-m-primary">
              <div class="sdx-m-lbl">Market Radar RS</div>
              <div class="sdx-m-val">${rsBadgeHtml(rsVal, true)}</div>
              <div class="sdx-m-sub">全市場排名 <strong class="num">${rankStr}</strong></div>
            </div>
            <div class="sdx-m-card">
              <div class="sdx-m-lbl">RS 5D / 20D 變化</div>
              <div class="sdx-m-val">${fmtSigned(live?.rs_d5, 0)} <span class="muted">/</span> ${fmtSigned(live?.rs_d20, 0)}</div>
              <div class="sdx-m-sub">5D 排名變化 ${fmtSigned(live?.rank_d5, 0)}</div>
            </div>
            <div class="sdx-m-card">
              <div class="sdx-m-lbl">所屬族群排名</div>
              <div class="sdx-m-val" style="font-size:16px">${secRankStr}</div>
              <div class="sdx-m-sub">板塊平均 RS <strong class="num">${live?.sector_rs ?? "未提供"}</strong></div>
            </div>
            <div class="sdx-m-card">
              <div class="sdx-m-lbl">收盤價 / 日成交額</div>
              <div class="sdx-m-val num">${priceStr} <span style="font-size:14.5px">${live?.ret_1d != null ? fmtSigned(live.ret_1d, 2, "%") : ""}</span></div>
              <div class="sdx-m-sub">20D ${live?.ret_20d != null ? fmtSigned(live.ret_20d, 1, "%") : "未提供"} · 量 ${turnoverStr}</div>
            </div>
          </div>
          <div class="sdx-disclaimer">直接沿用 Market Radar 既有 RS 數值（0–99 相對價格強弱百分位），非公司品質或買進評級，亦獨立於 RS Scanner 技術結構評分。</div>
        </section>

        <div id="sdxComparePanel">${compareHtml()}</div>
        <!-- D. Company Profile -->
        <section class="sdx-section">
          <div class="sdx-sec-head">
            <h3>公司簡介</h3>
            ${tierBadge}
          </div>
          <p class="sdx-summary-p">${esc(summaryText)}</p>
          ${(profile?.products?.length || profile?.supply_chain_role || profile?.end_markets?.length) ? `
            <div class="sdx-fact-rows">
              ${profile.supply_chain_role ? `<div><strong>產業鏈定位：</strong><span>${esc(profile.supply_chain_role)}</span></div>` : ""}
              ${profile.products?.length ? `<div><strong>主要產品：</strong><span>${esc(profile.products.join("、"))}</span></div>` : ""}
              ${profile.end_markets?.length ? `<div><strong>終端市場：</strong><span>${esc(profile.end_markets.join("、"))}</span></div>` : ""}
            </div>` : ""}
        </section>

        <!-- E. Two-Tier Industry & Dynamic Theme Tags -->
        <section class="sdx-section">
          <div class="sdx-sec-head">
            <h3>產業與題材標籤</h3>
            <span class="subtext">點擊標籤搜尋同題材公司（依 RS 排序）</span>
          </div>
          <div class="sdx-tag-group">
            <div class="sdx-tag-lbl">官方產業分類</div>
            <div class="sdx-tag-list">
              <button type="button" class="sdx-theme-btn official" data-sdx-filter-sec="${esc(sector)}">${esc(sector)}</button>
              ${subIndustry && subIndustry !== sector ? `<button type="button" class="sdx-theme-btn official" data-sdx-filter-q="${esc(subIndustry)}">${esc(subIndustry)}</button>` : ""}
            </div>
          </div>
          <div class="sdx-tag-group" style="margin-top:10px">
            <div class="sdx-tag-lbl">動態市場題材</div>
            <div class="sdx-tag-list">
              ${themes.length
                ? themes.slice(0,4).map((t) => `<button type="button" class="sdx-theme-btn dynamic" data-sdx-filter-theme="${esc(t.name)}" title="搜尋「${esc(t.name)}」同題材公司"># ${esc(t.name)}</button>`).join("")
                : `<span class="subtext">尚無動態題材標籤</span>`}
            </div>
          </div>
        </section>

        ${renderRelations(market,code,sector,subIndustry,themes)}
        <!-- F. Recent Important Events (30-Day) -->
        <section class="sdx-section">
          <div class="sdx-sec-head">
            <h3>近期重要事件（近 30 日）</h3>
            <span class="subtext">${events?.length ? `${events.length} 則紀錄` : "官方公告與研究"}</span>
          </div>
          ${eventsHtml}
        </section>

        <!-- G. Research Observations & Risks -->
        <section class="sdx-section">
          <div class="sdx-sec-head">
            <h3>研究觀察與風險</h3>
            <span class="tag">非投資建議</span>
          </div>
          ${researchHtml}
        </section>

        <!-- H. Quick Links -->
        <section class="sdx-section">
          <div class="sdx-sec-head">
            <h3>快速連結</h3>
          </div>
          <div class="sdx-links-grid">
            <a class="btn sm primary" href="${tvLink}" target="_blank" rel="noopener">TradingView 1H ↗</a>
            ${live ? `<button type="button" class="btn sm" id="sdxOpenKlineBtn">🔍 雙週期 K 線</button>` : ""}
            ${website ? `<a class="btn sm" href="${esc(website)}" target="_blank" rel="noopener">公司官網 ↗</a>` : ""}
            <a class="btn sm" href="${esc(irUrl)}" target="_blank" rel="noopener">${irLabel}</a>
            <button type="button" class="btn sm" data-sdx-filter-sec="${esc(sector)}">同產業公司</button>
            ${themes.length ? `<button type="button" class="btn sm" data-sdx-filter-theme="${esc(themes[0].name)}">同題材公司</button>` : ""}
            <a class="btn sm" href="${RS_SCANNER_URL}" target="_blank" rel="noopener">RS Scanner ↗</a>
          </div>
          ${profile?.data_sources?.length ? `<div class="sdx-sources-foot">資料來源：${esc(profile.data_sources.join(" · "))}</div>` : ""}
        </section>
      </div>`;
  }

  function bindDrawerEvents(drawer, market, code, live, profile) {
    drawer.querySelector("#sdxCloseBtn")?.addEventListener("click", closeDrawer);
    drawer.querySelectorAll("[data-sdx-related]").forEach(btn=>btn.addEventListener("click",()=>{const [m,c]=btn.dataset.sdxRelated.split(":");openDrawer(m,c);}));
    drawer.querySelector("#sdxCompareBtn")?.addEventListener("click",e=>{
      const uid=market+":"+code;
      if(DEX.compare.has(uid))DEX.compare.delete(uid);
      else if(DEX.compare.size<4)DEX.compare.add(uid);
      else {alert("最多比較四檔個股");return;}
      e.currentTarget.textContent=DEX.compare.has(uid)?"✓ 比較":"＋ 比較";
      const section=drawer.querySelector("#sdxComparePanel");if(section){section.innerHTML=compareHtml();bindCompare(section,drawer);}
    });
    const comparePanel=drawer.querySelector("#sdxComparePanel");if(comparePanel)bindCompare(comparePanel,drawer);
    drawer.querySelector("#sdxStarBtn")?.addEventListener("click", (e) => {
      DEX.host?.toggleWatch?.(market, code);
      const on = DEX.host?.isWatched?.(market, code);
      e.currentTarget.classList.toggle("on", on);
      e.currentTarget.textContent = on ? "★" : "☆";
    });
    drawer.querySelector("#sdxOpenKlineBtn")?.addEventListener("click", () => {
      if (live) {
        closeDrawer();
        DEX.host?.openKlineLightbox?.(market, live);
      }
    });
    drawer.querySelectorAll("[data-sdx-filter-sec]").forEach((btn) =>
      btn.addEventListener("click", () => {
        const sec = btn.dataset.sdxFilterSec;
        closeDrawer();
        openSearchModal({ query: "", market, sector: sec, theme: "ALL", sort: "rs" });
      })
    );
    drawer.querySelectorAll("[data-sdx-filter-theme]").forEach((btn) =>
      btn.addEventListener("click", () => {
        const thm = btn.dataset.sdxFilterTheme;
        closeDrawer();
        openSearchModal({ query: thm, market: "all", sector: "ALL", theme: "ALL", sort: "rs" });
      })
    );
    drawer.querySelectorAll("[data-sdx-filter-q]").forEach((btn) =>
      btn.addEventListener("click", () => {
        const q = btn.dataset.sdxFilterQ;
        closeDrawer();
        openSearchModal({ query: q, market, sector: "ALL", theme: "ALL", sort: "rs" });
      })
    );
  }

  // Global keyboard shortcuts: Esc closes drawer/search; `/` opens search when not typing
  document.addEventListener("keydown", (e) => {
    if (e.key === "Escape") {
      if (DEX.isOpen) { closeDrawer(); e.stopImmediatePropagation(); }
      else if (DEX.searchModalOpen) { closeSearchModal(); e.stopImmediatePropagation(); }
    } else if (e.key === "/" && !e.ctrlKey && !e.metaKey && !e.altKey) {
      const tag = (document.activeElement?.tagName || "").toLowerCase();
      if (tag !== "input" && tag !== "textarea" && tag !== "select") {
        e.preventDefault();
        openSearchModal();
      }
    }
  });

  window.StockDex = {
    init(hostBridge) {
      DEX.host = hostBridge;
      // Non-blocking background warm-up after main paint
      setTimeout(() => ensureIndexLoaded().catch(() => {}), 350);
    },
    renderHomeSearch: renderHomeSearchWidget,
    open: openDrawer,
    close: closeDrawer,
    openSearch: openSearchModal,
    closeSearch: closeSearchModal,
    ensureIndexLoaded,
  };
})();
