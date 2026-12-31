// Node VM test of the actual app.js route/init/health functions; not a visual browser test.
// Usage: node tests/test_equities_site_routes.js path/to/real-or-fixture/site/data
const fs = require('fs'), path = require('path'), vm = require('vm'), assert = require('assert');
const dataDir = process.argv[2];
if (!dataDir) throw Error('data directory required');
const source = fs.readFileSync(path.join(__dirname,'../site/app.js'),'utf8');
const html = fs.readFileSync(path.join(__dirname,'../site/index.html'),'utf8');
assert(!html.includes('data-market="crypto"') && !html.includes('binance-market-data.js'));
const cache = new Map([['market_radar_prefs_v11', JSON.stringify({lastMarket:'crypto'})]]);
const req = [], nodes = new Map();
function node(id) {
  if(!nodes.has(id)) nodes.set(id,{innerHTML:'',textContent:'',className:'',classList:{add(){},toggle(){},remove(){}},addEventListener(){},style:{}});
  return nodes.get(id);
}
const loc = {hash:'#market=crypto&view=rs&concept=crypto:old',search:''};
const sandbox = {
  URLSearchParams, Map, Set, Date, Math, JSON, console,
  window:{location:loc, MRCharts:{formatDateTimeInTZ:()=> 'stamp',tzShortLabel:()=> 'TST'}},
  document:{getElementById:node,querySelectorAll:()=>[],documentElement:node('html'),addEventListener(){}},
  history:{replaceState(_a,_b,h){loc.hash=h}},
  localStorage:{getItem:k=>cache.get(k),setItem:(k,v)=>cache.set(k,v)},
  setTimeout:()=>0,clearTimeout(){}, setInterval:()=>0,clearInterval(){},
  fetch:async (p)=>{
    req.push(p);
    let f=path.join(dataDir,p.replace(/^\.\/data\//,''));
    try {const json=JSON.parse(fs.readFileSync(f));if(p.endsWith('manifest.json'))json.markets.crypto={integrity_status:'FAIL',freshness_status:'STALE'};return {ok:true,json:async()=>json};}
    catch {return {ok:false,status:404};}
  },
};
const marker='})();';
assert(source.endsWith(marker+'\n')||source.endsWith(marker));
vm.createContext(sandbox);
vm.runInContext(source.slice(0,source.lastIndexOf(marker))+
'globalThis.testAPI={STATE,PREFS,applyHashRoute,syncHashRoute,initData,openIntegrityModal,updateHeaderUI};})();',sandbox);
(async()=>{
  const a=sandbox.testAPI;
  assert(a.STATE.market==='tw');
  assert(a.applyHashRoute());
  assert(a.STATE.market==='tw' && a.STATE.view==='rotation' && a.STATE.rsConcepts.length===0);
  a.syncHashRoute();assert(loc.hash==='#market=tw&view=rotation');
  await a.initData();
  assert(a.STATE.data.tw && a.STATE.data.us);
  assert(!('crypto' in a.STATE.manifest.markets));
  a.openIntegrityModal();
  const modal=node('modalBody').innerHTML;
  assert(modal.includes('台股全市場')&&modal.includes('美股全市場')&&!modal.includes('加密全市場'));
  loc.hash='#market=us&view=rs';assert(a.applyHashRoute());assert(a.STATE.market==='us'&&a.STATE.view==='rs');
  a.updateHeaderUI();assert(node('healthText').textContent.includes('美股'));
  loc.hash='#market=tw&view=rs';a.applyHashRoute();assert(a.STATE.market==='tw'&&a.STATE.view==='rs');
  loc.hash='';loc.search='?market=crypto';a.applyHashRoute();assert(a.STATE.market==='tw'&&a.STATE.view==='rotation');
  assert(!req.some(x=>/crypto|binance/i.test(x)));
  console.log('PASS actual entry script routing, real equity snapshot loads, legacy hash/query fallback, health projection, TW/US RS selection; crypto requests=0.');
})().catch(e=>{console.error(e);process.exitCode=1});
