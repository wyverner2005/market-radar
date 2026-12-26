/* Shared Binance read-only market data engine v1.0.0.
 * Identical vendored copies in Market Radar and RS Scanner, same-origin IDB cache.
 * No API keys, no trading, no alternate exchange or spot substitution. */
(function(root) {
  "use strict";
  const VERSION = "1.0.0";
  const STEPS = {"15m":900000,"30m":1800000,"1h":3600000,"4h":14400000,"1d":86400000};
  const HOSTS = {"BN-FUT":"https://fapi.binance.com/fapi/v1/klines","BN-SPOT":"https://api.binance.com/api/v3/klines"};
  const memory = new Map(), pending = new Map(), paused = new Map();
  let dbPromise, writes = 0, running = 0, nextStart = 0;
  const queue = [];
  const now = () => Date.now();
  function error(code, message) { const e = new Error(message); e.code = code; return e; }
  function openDB() {
    if (dbPromise) return dbPromise;
    dbPromise = new Promise(resolve => {
      if (!root.indexedDB) return resolve(null);
      let done = false;
      const finish = value => { if (!done) { done = true; resolve(value); } };
      setTimeout(() => finish(null), 1500);
      try {
        const r = root.indexedDB.open("shared-binance-market-data-v1", 1);
        r.onupgradeneeded = () => {
          if (!r.result.objectStoreNames.contains("candles")) r.result.createObjectStore("candles");
        };
        r.onsuccess = () => { if (done) r.result.close(); else finish(r.result); };
        r.onerror = r.onblocked = () => finish(null);
      } catch (_) { finish(null); }
    });
    return dbPromise;
  }
  async function diskGet(key) {
    const db = await openDB(); if (!db) return null;
    return new Promise(resolve => {
      const timer = setTimeout(() => resolve(null), 1000);
      try {
        const r = db.transaction("candles").objectStore("candles").get(key);
        r.onsuccess = () => {clearTimeout(timer); resolve(r.result || null);};
        r.onerror = () => {clearTimeout(timer); resolve(null);};
      } catch (_) {clearTimeout(timer); resolve(null);}
    });
  }
  async function diskPut(key, data) {
    const db = await openDB(); if (!db) return;
    try {
      const tx = db.transaction("candles","readwrite"), store = tx.objectStore("candles");
      store.put(data,key);
      if (++writes % 20 === 0) {
        const cursor = store.openCursor();
        cursor.onsuccess = () => { const c=cursor.result; if (!c) return; 
          if (now()-Number(c.value.fetchedAt || 0)>86400000) c.delete(); c.continue(); };
      }
    } catch (_) {}
  }
  function remember(key, result) {
    memory.delete(key); memory.set(key,result);
    while(memory.size>256) memory.delete(memory.keys().next().value);
  }
  function expectedClose(tf, at) { return Math.floor(at / STEPS[tf]) * STEPS[tf]; }
  function parse(raw, tf, at) {
    if (!Array.isArray(raw) || !raw.length) throw error("INVALID_DATA","Binance 無有效 K 線");
    const step = STEPS[tf], seen = new Set(), candles = [];
    for (const k of raw) {
      if (!Array.isArray(k) || k.length<8) throw error("INVALID_DATA","K 線欄位不完整");
      const c={time:Number(k[0]),closeTime:Number(k[6])+1,open:Number(k[1]),high:Number(k[2]),low:Number(k[3]),close:Number(k[4]),volume:Number(k[5]),quoteVolume:Number(k[7])};
      if (!Object.values(c).every(Number.isFinite) || c.time%step !== 0 || c.closeTime!==c.time+step ||
          c.open<=0 || c.close<=0 || c.low<=0 || c.high<Math.max(c.open,c.close,c.low) || c.low>Math.min(c.open,c.close) ||
          c.volume<0 || c.quoteVolume<0 || seen.has(c.time) || c.time>at)
        throw error("INVALID_DATA","K 線價格或時間不正確");
      seen.add(c.time); candles.push(c);
    }
    candles.sort((a,b)=>a.time-b.time);
    const closedBars=candles.filter(c=>c.closeTime<=at), lastClosed=closedBars.at(-1)?.closeTime || null;
    const latest=lastClosed===expectedClose(tf,at);
    if (!latest) throw error("STALE_CANDLES","最後閉合 K 線未達應有水位");
    for(let i=1;i<closedBars.length;i++) if(closedBars[i].time-closedBars[i-1].time!==step)
      throw error("GAPPED_CANDLES","閉合 K 線不連續");
    return {candles,closedBars,lastClosedCandleTime:lastClosed};
  }
  function schedule(task) {
    return new Promise((resolve,reject)=>{queue.push({task,resolve,reject});pump();});
  }
  let timer=null;
  function pump(){
    if(timer || running>=3 || !queue.length) return;
    const delay=Math.max(0,nextStart-now());
    if(delay){timer=setTimeout(()=>{timer=null;pump();},delay);return;}
    const q=queue.shift(); running++;nextStart=now()+220;
    Promise.resolve().then(q.task).then(q.resolve,q.reject).finally(()=>{running--;pump();});
    pump();
  }
  function validCache(r, market, symbol, tf, maxAgeMs) {
    return r && r.version===VERSION && r.market===market && r.symbol===symbol && r.tf===tf &&
      r.lastClosedCandleTime===expectedClose(tf,now()) &&
      now()-r.fetchedAt>=0 && now()-r.fetchedAt<=maxAgeMs &&
      Array.isArray(r.closedBars) && r.closedBars.length>0;
  }
  async function getCandles(opts) {
    const {symbol,tf,market="BN-FUT",force=false,maxAgeMs=120000}=opts || {};
    // Exchange-qualified caller determines explicit contract. No cross-market fallback.
    if(!HOSTS[market] || !STEPS[tf] || !/^[A-Z0-9]{3,30}$/.test(symbol || "") ||
       (market==="BN-FUT" && !symbol.endsWith("USDT")))
      throw error("INVALID_SYMBOL","僅支援明確的 Binance USDT 永續或指定現貨");
    const limit=Math.min(400,Math.max(61,Number(opts.limit)||400));
    const key=[VERSION,market,symbol,tf,limit].join(":");
    if(pending.has(key)) return pending.get(key);
    const p=(async()=>{
      if(!force) {
        const cached=memory.get(key) || await diskGet(key);
        if(validCache(cached,market,symbol,tf,maxAgeMs)){remember(key,cached);return cached;}
      }
      return schedule(async()=>{
        if((paused.get(market)||0)>now()) throw error("BACKOFF","Binance 暫停請求・等待退避");
        const url=HOSTS[market]+"?symbol="+encodeURIComponent(symbol)+"&interval="+encodeURIComponent(tf)+"&limit="+limit;
        const ac=new AbortController(), timeout=setTimeout(()=>ac.abort(),18000);
        let resp;
        try {
          resp=await root.fetch(url,{signal:ac.signal,cache:"no-store"});
          if(!resp.ok){
            if([418,429].includes(resp.status)){
              const retry=Number(resp.headers.get("Retry-After"));
              const ms=retry>0?retry*1000:60000;
              paused.set(market,now()+Math.max(ms,60000));
            }
            if([403,451].includes(resp.status)) paused.set(market,now()+300000);
            throw error("HTTP_"+resp.status,"Binance HTTP "+resp.status);
          }
          const contentType=resp.headers.get("Content-Type")||"";
          if(!contentType.toLowerCase().includes("json")) throw error("NON_JSON","Binance 非 JSON 回應");
          const raw=await resp.json(), at=now(), parsed=parse(raw,tf,at);
          const data={...parsed,version:VERSION,market,symbol,tf,fetchedAt:at,source:"BINANCE_PUBLIC_REST",endpoint:HOSTS[market]};
          remember(key,data);void diskPut(key,data);return data;
        } finally {clearTimeout(timeout);}
      });
    })().finally(()=>pending.delete(key));
    pending.set(key,p); return p;
  }
  root.BinanceMarketData=Object.freeze({version:VERSION,getCandles,expectedClose,parse});
})(typeof window!=="undefined"?window:globalThis);
