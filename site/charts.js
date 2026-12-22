/**
 * Market Radar V1.0 — Zero-Dependency Financial Chart Engine (Canvas + SVG)
 * Renders crisp HiDPI candlesticks (1D + 1H with MA20/50/200 & volume),
 * Sector Rank Migration lines, Custom Relative Rotation 4-Quadrant trails,
 * Market Breadth curves, and Cross-Asset sparklines.
 */

window.MRCharts = (function () {
  const PALETTE = [
    "#38bdf8", "#22c55e", "#f59e0b", "#f43f5e", "#14b8a6",
    "#eab308", "#fb7185", "#60a5fa", "#a3e635", "#fb923c",
    "#2dd4bf", "#94a3b8", "#facc15", "#4ade80", "#f87171",
  ];

  function cssVar(name) {
    return getComputedStyle(document.documentElement).getPropertyValue(name).trim();
  }

  function sma(values, period) {
    const out = new Array(values.length).fill(null);
    let sum = 0;
    for (let i = 0; i < values.length; i++) {
      sum += values[i];
      if (i >= period) sum -= values[i - period];
      if (i >= period - 1) out[i] = sum / period;
    }
    return out;
  }

  function setupCanvas(canvas) {
    const rect = canvas.getBoundingClientRect();
    const dpr = Math.min(window.devicePixelRatio || 1, 2);
    const w = Math.max(120, Math.floor(rect.width));
    const h = Math.max(80, Math.floor(rect.height));
    if (canvas.width !== Math.floor(w * dpr) || canvas.height !== Math.floor(h * dpr)) {
      canvas.width = Math.floor(w * dpr);
      canvas.height = Math.floor(h * dpr);
    }
    const ctx = canvas.getContext("2d");
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    return { ctx, w, h };
  }

  /**
   * Draw OHLCV Candlestick + Moving Averages + Volume Histogram
   * bars: array of [dateOrTs, open, high, low, close, volume]
   */
  function drawCandles(canvas, bars, opts = {}) {
    if (!canvas) return;
    const { ctx, w, h } = setupCanvas(canvas);
    const bg = cssVar("--surface");
    const grid = cssVar("--chart-grid");
    const axis = cssVar("--chart-axis");
    const upCol = cssVar("--pos");
    const dnCol = cssVar("--neg");
    const ma20Col = cssVar("--ma20");
    const ma50Col = cssVar("--ma50");
    const ma200Col = cssVar("--ma200");

    ctx.fillStyle = bg;
    ctx.fillRect(0, 0, w, h);

    if (!bars || bars.length < 3) {
      ctx.fillStyle = axis;
      ctx.font = "11px monospace";
      ctx.fillText("無足夠 K 線資料", 10, h / 2);
      return;
    }

    const padTop = opts.large ? 18 : 12;
    const padRight = opts.large ? 48 : 34;
    const padLeft = 4;
    const volH = Math.round(h * 0.22);
    const padBot = opts.large ? 18 : 6;
    const priceH = h - padTop - volH - padBot - 4;
    const plotW = w - padLeft - padRight;

    const closes = bars.map((b) => b[4]);
    const maPeriods = opts.tf === "1H" ? [20, 60] : [20, 50, 200];
    const mas = maPeriods.map((p) => sma(closes, p));

    let minP = Infinity;
    let maxP = -Infinity;
    let maxV = 0;
    for (let i = 0; i < bars.length; i++) {
      if (bars[i][3] < minP) minP = bars[i][3];
      if (bars[i][2] > maxP) maxP = bars[i][2];
      if (bars[i][5] > maxV) maxV = bars[i][5];
    }
    if (maxP <= minP) maxP = minP * 1.02 + 0.01;
    const rangeP = maxP - minP;
    minP -= rangeP * 0.05;
    maxP += rangeP * 0.06;

    const xFor = (i) => padLeft + ((i + 0.5) / bars.length) * plotW;
    const yFor = (p) => padTop + (1 - (p - minP) / (maxP - minP)) * priceH;

    // Horizontal grid lines
    ctx.strokeStyle = grid;
    ctx.lineWidth = 1;
    const gridSteps = opts.large ? 4 : 2;
    ctx.font = "9.5px JetBrains Mono, monospace";
    ctx.fillStyle = axis;
    ctx.textAlign = "left";
    for (let g = 0; g <= gridSteps; g++) {
      const ratio = g / gridSteps;
      const y = Math.round(padTop + ratio * priceH) + 0.5;
      ctx.beginPath();
      ctx.moveTo(padLeft, y);
      ctx.lineTo(padLeft + plotW, y);
      ctx.stroke();
      const val = maxP - ratio * (maxP - minP);
      const txt = val >= 1000 ? val.toFixed(0) : val >= 100 ? val.toFixed(1) : val.toFixed(2);
      ctx.fillText(txt, padLeft + plotW + 3, y + 3);
    }

    // Volume histogram
    const volBaseY = h - padBot;
    const barW = Math.max(1.2, (plotW / bars.length) * 0.66);
    for (let i = 0; i < bars.length; i++) {
      const b = bars[i];
      const isUp = b[4] >= b[1];
      const vh = maxV > 0 ? (b[5] / maxV) * volH : 0;
      ctx.fillStyle = isUp ? upCol : dnCol;
      ctx.globalAlpha = 0.34;
      ctx.fillRect(xFor(i) - barW / 2, volBaseY - vh, barW, vh);
    }
    ctx.globalAlpha = 1;

    // Candlesticks
    for (let i = 0; i < bars.length; i++) {
      const [, o, hi, lo, c] = bars[i];
      const x = xFor(i);
      const isUp = c >= o;
      ctx.strokeStyle = isUp ? upCol : dnCol;
      ctx.fillStyle = isUp ? upCol : dnCol;
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(x, yFor(hi));
      ctx.lineTo(x, yFor(lo));
      ctx.stroke();

      const yO = yFor(o);
      const yC = yFor(c);
      const bodyTop = Math.min(yO, yC);
      const bodyH = Math.max(1.2, Math.abs(yC - yO));
      ctx.fillRect(x - barW / 2, bodyTop, barW, bodyH);
    }

    // Moving average lines
    const maColors = [ma20Col, ma50Col, ma200Col];
    mas.forEach((arr, idx) => {
      ctx.strokeStyle = maColors[idx];
      ctx.lineWidth = opts.large ? 1.4 : 1.1;
      ctx.beginPath();
      let started = false;
      for (let i = 0; i < arr.length; i++) {
        if (arr[i] == null) continue;
        const x = xFor(i);
        const y = yFor(arr[i]);
        if (!started) {
          ctx.moveTo(x, y);
          started = true;
        } else {
          ctx.lineTo(x, y);
        }
      }
      ctx.stroke();
    });

    // Latest price dashed line
    const lastC = closes[closes.length - 1];
    const lastY = yFor(lastC);
    ctx.strokeStyle = axis;
    ctx.setLineDash([2, 3]);
    ctx.lineWidth = 0.8;
    ctx.beginPath();
    ctx.moveTo(padLeft, lastY);
    ctx.lineTo(padLeft + plotW, lastY);
    ctx.stroke();
    ctx.setLineDash([]);

    if (opts.large) {
      // MA Legend at top left
      ctx.font = "10.5px JetBrains Mono, monospace";
      let lx = padLeft + 44;
      maPeriods.forEach((p, idx) => {
        ctx.fillStyle = maColors[idx];
        const lastMa = mas[idx][mas[idx].length - 1];
        const lbl = lastMa != null ? `MA${p} ${lastMa.toFixed(1)}` : `MA${p}`;
        ctx.fillText(lbl, lx, 12);
        lx += 82;
      });
    }
  }

  /**
   * Draw Sector Rank Migration Multi-Line SVG Chart
   */
  function renderRankMigrationSVG(container, matrix, opts = {}) {
    const dates = matrix.dates || [];
    const days = opts.days || 20;
    const sliceStart = Math.max(0, dates.length - days);
    const subDates = dates.slice(sliceStart);
    const allSectors = matrix.sectors || [];
    const activeSet = opts.selectedSectors && opts.selectedSectors.size > 0
      ? opts.selectedSectors
      : new Set(allSectors.slice(0, 8));
    const nSec = Math.max(1, allSectors.length);

    const w = Math.max(680, container.clientWidth || 900);
    const h = 300;
    const padL = 36;
    const padR = 132;
    const padT = 16;
    const padB = 26;
    const plotW = w - padL - padR;
    const plotH = h - padT - padB;

    const xFor = (i) => padL + (subDates.length <= 1 ? 0 : (i / (subDates.length - 1)) * plotW);
    const yFor = (rank) => padT + ((rank - 1) / Math.max(1, nSec - 1)) * plotH;

    let svg = `<svg viewBox="0 0 ${w} ${h}" width="100%" height="${h}" style="display:block;overflow:visible">`;

    // Horizontal rank guide lines
    for (let r = 1; r <= nSec; r++) {
      if (nSec > 12 && r !== 1 && r !== nSec && r % 2 !== 0) continue;
      const y = yFor(r);
      svg += `<line x1="${padL}" y1="${y}" x2="${padL + plotW}" y2="${y}" stroke="var(--chart-grid)" stroke-width="1"/>`;
      svg += `<text x="${padL - 8}" y="${y + 3.5}" text-anchor="end" fill="var(--chart-axis)" font-size="10.5" font-family="var(--font-mono)">#${r}</text>`;
    }

    // X-axis date ticks
    const tickCount = Math.min(8, subDates.length);
    for (let t = 0; t < tickCount; t++) {
      const idx = Math.round((t / Math.max(1, tickCount - 1)) * (subDates.length - 1));
      const x = xFor(idx);
      svg += `<text x="${x}" y="${h - 6}" text-anchor="middle" fill="var(--chart-axis)" font-size="10.5" font-family="var(--font-mono)">${subDates[idx].slice(5)}</text>`;
    }

    // Lines
    allSectors.forEach((sec, sIdx) => {
      if (!activeSet.has(sec)) return;
      const ranks = (matrix.rank[sec] || []).slice(sliceStart);
      if (!ranks.length) return;
      const col = PALETTE[sIdx % PALETTE.length];
      const isHover = opts.highlightSector && opts.highlightSector === sec;
      const opacity = opts.highlightSector ? (isHover ? 1 : 0.2) : 0.9;
      const sw = isHover ? 3 : 2;
      const pts = ranks.map((r, i) => `${xFor(i).toFixed(1)},${yFor(r).toFixed(1)}`).join(" ");
      svg += `<polyline data-sector="${sec}" fill="none" stroke="${col}" stroke-width="${sw}" stroke-opacity="${opacity}" points="${pts}" style="cursor:pointer"/>`;
      const lastX = xFor(ranks.length - 1);
      const lastY = yFor(ranks[ranks.length - 1]);
      svg += `<circle cx="${lastX}" cy="${lastY}" r="${isHover ? 4.5 : 3}" fill="${col}" fill-opacity="${opacity}"/>`;
      svg += `<text data-sector="${sec}" x="${lastX + 8}" y="${lastY + 3.5}" fill="${col}" fill-opacity="${opacity}" font-size="11" font-weight="600" style="cursor:pointer">#${ranks[ranks.length - 1]} ${sec}</text>`;
    });

    svg += `</svg>`;
    container.innerHTML = svg;

    container.querySelectorAll("[data-sector]").forEach((el) => {
      el.addEventListener("click", () => {
        if (opts.onSelectSector) opts.onSelectSector(el.getAttribute("data-sector"));
      });
    });
  }

  /**
   * Draw Custom Relative Rotation 4-Quadrant Chart (SVG with Trails)
   */
  function renderRRGSVG(container, sectors, opts = {}) {
    const w = Math.max(640, container.clientWidth || 860);
    const h = 360;
    const padL = 46;
    const padR = 24;
    const padT = 22;
    const padB = 34;
    const plotW = w - padL - padR;
    const plotH = h - padT - padB;
    const trailLen = opts.trailLen || 10;
    const useEq = opts.weighting === "eq";

    // Determine dynamic symmetric domain around (100, 100)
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
    // 4 Quadrant subtle fills
    svg += `<rect x="${cx}" y="${padT}" width="${padL + plotW - cx}" height="${cy - padT}" fill="var(--quad-lead)"/>`;
    svg += `<rect x="${padL}" y="${padT}" width="${cx - padL}" height="${cy - padT}" fill="var(--quad-imp)"/>`;
    svg += `<rect x="${cx}" y="${cy}" width="${padL + plotW - cx}" height="${padT + plotH - cy}" fill="var(--quad-weak)"/>`;
    svg += `<rect x="${padL}" y="${cy}" width="${cx - padL}" height="${padT + plotH - cy}" fill="var(--quad-lag)"/>`;

    // Axes & Center crosshair
    svg += `<rect x="${padL}" y="${padT}" width="${plotW}" height="${plotH}" fill="none" stroke="var(--border-strong)"/>`;
    svg += `<line x1="${cx}" y1="${padT}" x2="${cx}" y2="${padT + plotH}" stroke="var(--border-strong)" stroke-dasharray="4 3"/>`;
    svg += `<line x1="${padL}" y1="${cy}" x2="${padL + plotW}" y2="${cy}" stroke="var(--border-strong)" stroke-dasharray="4 3"/>`;

    // Quadrant labels
    svg += `<text x="${padL + plotW - 10}" y="${padT + 16}" text-anchor="end" fill="var(--pos)" font-size="11.5" font-weight="700">LEADING 領先</text>`;
    svg += `<text x="${padL + 10}" y="${padT + 16}" text-anchor="start" fill="var(--accent)" font-size="11.5" font-weight="700">IMPROVING 轉強</text>`;
    svg += `<text x="${padL + plotW - 10}" y="${padT + plotH - 8}" text-anchor="end" fill="var(--warn)" font-size="11.5" font-weight="700">WEAKENING 轉弱</text>`;
    svg += `<text x="${padL + 10}" y="${padT + plotH - 8}" text-anchor="start" fill="var(--neg)" font-size="11.5" font-weight="700">LAGGING 落後</text>`;

    // Axis titles
    svg += `<text x="${padL + plotW / 2}" y="${h - 6}" text-anchor="middle" fill="var(--chart-axis)" font-size="11">相對強度 RS-Ratio (中心 = 100)</text>`;
    svg += `<text x="14" y="${padT + plotH / 2}" text-anchor="middle" transform="rotate(-90 14 ${padT + plotH / 2})" fill="var(--chart-axis)" font-size="11">相對動能 RS-Momentum</text>`;

    // Trails & Head dots + deterministic label collision avoidance
    const labels = [];
    sectors.forEach((s, idx) => {
      const tr = ((useEq ? s.rrg_eq_trail : s.rrg_trail) || []).slice(-trailLen);
      if (!tr.length) return;
      const col = PALETTE[idx % PALETTE.length];
      const pts = tr.map((p) => `${xFor(p.ratio).toFixed(1)},${yFor(p.momentum).toFixed(1)}`).join(" ");
      svg += `<polyline fill="none" stroke="${col}" stroke-width="1.8" stroke-opacity="0.72" points="${pts}"/>`;
      tr.slice(0, -1).forEach((p, ti) => {
        const op = 0.22 + (ti / Math.max(1, tr.length)) * 0.48;
        svg += `<circle cx="${xFor(p.ratio)}" cy="${yFor(p.momentum)}" r="2" fill="${col}" fill-opacity="${op.toFixed(2)}"/>`;
      });
      const head = tr[tr.length - 1];
      const hx = xFor(head.ratio);
      const hy = yFor(head.momentum);
      labels.push({ name: s.name, col, hx, hy, lx: hx + 8, ly: hy + 3.5 });
    });

    // Simple vertical repulsion for nearby labels so dense clusters never overlap
    labels.sort((a, b) => a.ly - b.ly);
    for (let pass = 0; pass < 4; pass++) {
      for (let i = 0; i < labels.length; i++) {
        for (let j = i + 1; j < labels.length; j++) {
          const a = labels[i];
          const b = labels[j];
          if (Math.abs(a.lx - b.lx) < 76 && Math.abs(a.ly - b.ly) < 13) {
            const push = (13 - Math.abs(a.ly - b.ly)) / 2 + 0.5;
            a.ly = Math.max(padT + 14, a.ly - push);
            b.ly = Math.min(padT + plotH - 6, b.ly + push);
          }
        }
      }
    }

    labels.forEach((lb) => {
      const moved = Math.abs(lb.ly - (lb.hy + 3.5)) > 4;
      const flipLeft = lb.lx + 72 > padL + plotW;
      const tx = flipLeft ? lb.hx - 8 : lb.lx;
      const anchor = flipLeft ? "end" : "start";
      svg += `<g data-sector="${lb.name}" style="cursor:pointer">`;
      if (moved) {
        svg += `<line x1="${lb.hx.toFixed(1)}" y1="${lb.hy.toFixed(1)}" x2="${tx.toFixed(1)}" y2="${(lb.ly - 3).toFixed(1)}" stroke="${lb.col}" stroke-opacity="0.45" stroke-width="0.9"/>`;
      }
      svg += `<circle cx="${lb.hx.toFixed(1)}" cy="${lb.hy.toFixed(1)}" r="5" fill="${lb.col}" stroke="var(--surface)" stroke-width="1.5"/>`;
      svg += `<text x="${tx.toFixed(1)}" y="${lb.ly.toFixed(1)}" text-anchor="${anchor}" fill="var(--text)" font-size="11" font-weight="600">${lb.name}</text></g>`;
    });

    svg += `</svg>`;
    container.innerHTML = svg;
    container.querySelectorAll("[data-sector]").forEach((el) => {
      el.addEventListener("click", () => {
        if (opts.onSelectSector) opts.onSelectSector(el.getAttribute("data-sector"));
      });
    });
  }

  /**
   * Draw Multi-Line SVG Time Series (used in Market Breadth)
   */
  function renderLineSeriesSVG(container, dates, seriesList, opts = {}) {
    const w = Math.max(460, container.clientWidth || 620);
    const h = opts.height || 200;
    const padL = 42;
    const padR = 14;
    const padT = 14;
    const padB = 22;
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
      svg += `<text x="${padL - 6}" y="${y + 3.5}" text-anchor="end" fill="var(--chart-axis)" font-size="10" font-family="var(--font-mono)">${opts.yFmt ? opts.yFmt(tv) : tv.toFixed(0)}</text>`;
    });

    const xTicks = Math.min(6, dates.length);
    for (let t = 0; t < xTicks; t++) {
      const idx = Math.round((t / Math.max(1, xTicks - 1)) * (dates.length - 1));
      svg += `<text x="${xFor(idx)}" y="${h - 4}" text-anchor="middle" fill="var(--chart-axis)" font-size="10" font-family="var(--font-mono)">${(dates[idx] || "").slice(5)}</text>`;
    }

    seriesList.forEach((s) => {
      const pts = [];
      s.values.forEach((v, i) => {
        if (v != null) pts.push(`${xFor(i).toFixed(1)},${yFor(v).toFixed(1)}`);
      });
      if (pts.length >= 2) {
        svg += `<polyline fill="none" stroke="${s.color}" stroke-width="${s.width || 1.8}" points="${pts.join(" ")}"/>`;
      }
    });

    svg += `</svg>`;
    container.innerHTML = svg;
  }

  function sparklineSVG(vals, color) {
    if (!vals || vals.length < 2) return "";
    const w = 88;
    const h = 24;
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
    return `<svg width="${w}" height="${h}" viewBox="0 0 ${w} ${h}" style="vertical-align:middle"><polyline fill="none" stroke="${color}" stroke-width="1.5" points="${pts}"/></svg>`;
  }

  return {
    PALETTE,
    drawCandles,
    renderRankMigrationSVG,
    renderRRGSVG,
    renderLineSeriesSVG,
    sparklineSVG,
  };
})();
