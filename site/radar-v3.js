/* Market Radar V3: interactive ranking replay over existing price-derived matrix. */
(function(){
  "use strict";
  const esc=v=>String(v??"").replace(/[&<>"']/g,s=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[s]));
  const zh={"Communication Services":"通訊服務","Utilities":"公用事業","Energy":"能源","Real Estate":"房地產","Consumer Staples":"民生消費","Industrials":"工業","Financials":"金融","Consumer Discretionary":"非必需消費","Technology":"科技","Health Care":"醫療保健","Materials":"原物料"};
  const title=v=>zh[v]||v;
  let cleanup=()=>{};
  const prefs={days:20,filter:"top",custom:new Map()};
  function stop(){cleanup();cleanup=()=>{}}
  function rowsAt(matrix,frame){
    return (matrix.sectors||[]).map(n=>{
      const rank=matrix.rank?.[n]?.[frame],score=matrix.avg_rs?.[n]?.[frame],prior=matrix.rank?.[n]?.[frame-5];
      return {n,rank,score,d:prior==null||rank==null?null:prior-rank};
    }).filter(x=>Number.isFinite(x.rank)&&Number.isFinite(x.score)).sort((a,b)=>a.rank-b.rank);
  }
  function mount(el,md,onSelect){
    stop();
    const mat=md.matrix||{},dates=mat.dates||[],last=dates.length-1;
    if(last<0){el.textContent="尚無板塊歷史資料";return}
    let frame=last,timer=null, market=md.market||"market";
    const first=()=>Math.max(0,last-prefs.days+1);
    const pick=()=>prefs.custom.get(market)||[];
    el.innerHTML='<div class="mr3-rotation"><div class="mr3-rotcontrols"><div class="segmented" aria-label="板塊範圍"><button class="seg-btn" data-filter="top">前五強</button><button class="seg-btn" data-filter="rising">快速上升</button><button class="seg-btn" data-filter="custom">自選</button></div><div class="segmented" aria-label="時間範圍">'+[5,20,60].map(d=>'<button class="seg-btn" data-days="'+d+'">'+d+'D</button>').join("")+'</div></div><details class="mr3-sector-picker" hidden><summary>選擇板塊（最多五個）</summary><div class="mr3-sector-options">'+(mat.sectors||[]).map(n=>'<label><input type="checkbox" value="'+esc(n)+'"> '+esc(title(n))+'</label>').join("")+'</div></details><div class="mr3-date"><strong></strong><span>RS 分數 · 5日排名變化</span></div><div class="mr3-ranking"></div><div class="mr3-timeline"><button type="button" class="btn" data-step="-1" aria-label="前一交易日">‹</button><button type="button" class="mr3-play" aria-label="播放">▶</button><button type="button" class="btn" data-step="1" aria-label="後一交易日">›</button><input type="range" aria-label="交易日時間軸"><button type="button" class="btn mr3-current">最新</button></div><div class="mr3-range"><span></span><span></span></div><p class="mr3-historical-note"></p></div>';
    const q=s=>el.querySelector(s), slider=q('input[type=range]'),rank=q(".mr3-ranking"),play=q(".mr3-play"),picker=q("details");
    function halt(){if(timer!==null){clearInterval(timer);timer=null}play.textContent="▶";play.setAttribute("aria-label","播放")}
    function render(){
      let rows=rowsAt(mat,frame);
      if(prefs.filter==="rising")rows=rows.filter(x=>x.d>0).sort((a,b)=>b.d-a.d||a.rank-b.rank).slice(0,5);
      else if(prefs.filter==="custom")rows=rows.filter(x=>pick().includes(x.n));
      else rows=rows.slice(0,5);
      q(".mr3-date strong").textContent=dates[frame];
      q(".mr3-range span:first-child").textContent=dates[first()];q(".mr3-range span:last-child").textContent=dates[last];
      slider.min=first();slider.max=last;slider.value=frame;
      el.querySelectorAll("[data-filter]").forEach(b=>b.classList.toggle("active",b.dataset.filter===prefs.filter));
      el.querySelectorAll("[data-days]").forEach(b=>b.classList.toggle("active",+b.dataset.days===prefs.days));
      picker.hidden=prefs.filter!=="custom";
      picker.querySelectorAll("input").forEach(c=>c.checked=pick().includes(c.value));
      const wanted=new Set(rows.map(x=>x.n));
      for(const node of [...rank.children])if(!wanted.has(node.dataset.sector))node.remove();
      for(const x of rows){
        let node=[...rank.children].find(b=>b.dataset.sector===x.n);
        if(!node){node=document.createElement("button");node.type="button";node.className="mr3-rankrow";node.dataset.sector=x.n;node.innerHTML='<span class="mr3-rank"></span><span class="mr3-name"></span><span class="mr3-rail"><span></span></span><strong class="mr3-score"></strong><span class="mr3-change"></span>';node.addEventListener("click",()=>{halt();onSelect(x.n)})}
        node.querySelector(".mr3-rank").textContent="#"+x.rank;
        node.querySelector(".mr3-name").textContent=title(x.n);
        node.querySelector(".mr3-rail span").style.width=Math.max(0,Math.min(100,x.score))+"%";
        node.querySelector(".mr3-score").textContent=x.score.toFixed(1);
        let d=node.querySelector(".mr3-change");d.className="mr3-change "+(x.d>0?"pos":x.d<0?"neg":"muted");d.textContent=x.d==null?"—":x.d>0?"↑"+x.d:x.d<0?"↓"+Math.abs(x.d):"—";
        node.title=x.n+" · 點擊開啟最新個股圖牆";
        rank.appendChild(node);
      }
      if(!rows.length){rank.innerHTML='<p class="muted">此日期尚無符合條件的板塊。</p>'}
      q(".mr3-historical-note").textContent=frame===last?"點擊板塊，直接查看最新領漲個股。":"歷史日期僅回放當時排名與 RS；點擊板塊開啟最新個股圖牆。";
    }
    el.querySelectorAll("[data-filter]").forEach(b=>b.onclick=()=>{prefs.filter=b.dataset.filter;if(prefs.filter==="custom"&&!pick().length)prefs.custom.set(market,rowsAt(mat,frame).slice(0,5).map(x=>x.n));picker.open=prefs.filter==="custom";render()});
    el.querySelectorAll("[data-days]").forEach(b=>b.onclick=()=>{halt();prefs.days=+b.dataset.days;frame=Math.max(first(),frame);render()});
    picker.addEventListener("change",e=>{if(e.target.tagName!=="INPUT")return;let chosen=[...picker.querySelectorAll("input:checked")].map(c=>c.value);if(chosen.length>5){e.target.checked=false;return}prefs.custom.set(market,chosen);render()});
    slider.oninput=()=>{halt();frame=+slider.value;render()};
    el.querySelectorAll("[data-step]").forEach(b=>b.onclick=()=>{halt();frame=Math.max(first(),Math.min(last,frame+Number(b.dataset.step)));render()});
    q(".mr3-current").onclick=()=>{halt();frame=last;render()};
    play.onclick=()=>{if(timer!==null){halt();return}if(frame===last)frame=first();render();play.textContent="Ⅱ";play.setAttribute("aria-label","暫停");timer=setInterval(()=>{if(!el.isConnected||frame>=last){halt();return}frame++;render()},650)};
    cleanup=halt;render();
  }
  window.MarketRadarV3={mount,stop,rowsAt};
})();
