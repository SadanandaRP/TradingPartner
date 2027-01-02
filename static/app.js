(()=>{
'use strict';
const diag=(message,level='info')=>window.__tpDiag?.record?.(message,level);
diag('APP SCRIPT EXECUTING · '+location.pathname);
const $=id=>document.getElementById(id);
const state={page:'overview',dashboard:null,gold:null,monitor:null,analytics:null,health:null,fyers:null,scanner:null,premarket:null,missedAudit:null,historical:null,dataFeedQuality:null,quotes:[],scanResult:null,busy:false,socketBusy:false,depthBusy:false,marketStream:null,monitorSeen:false,openPositionIds:new Set(),snapshotMeta:{},historicalTradeChartMode:'full',historicalTradeChartVisibleBars:1,historicalTradeChartPlaying:false,historicalTradeChartSpeed:4,historicalTradeChartTimer:null};
const panelRequestSeq={datafeed:0,journal:0};
const pages={
 overview:['Portfolio overview','Account and market status'],
 markets:['Market watch','Live quote and liquidity observations'],
 datafeed:['Candle infrastructure','Sequential market-data construction and validation'],
 scanner:['Strategy scanner','Per-symbol research stages and candidate decisions'],
 execution:['Paper execution','Trigger-to-entry authorization and paper decision evidence'],
 positions:['Positions','Open exposure and completed paper trades'],
 analytics:['Quant analytics','Descriptive realized performance and trade-path metrics'],
 risk:['Risk & controls','Paper risk budgets, account limits and entry-freeze controls'],
 validation:['Research & Strategy Lab','Historical replay, robustness checks and missed-pattern audit'],
 audit:['Audit journal','Timestamped operational and trading evidence'],
 system:['System health','Application, worker, broker and isolated REST diagnostics']
};
const esc=v=>String(v??'—').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const asObject=v=>v&&typeof v==='object'&&!Array.isArray(v)?v:{};
const setHtml=(id,value)=>{const el=$(id);if(el)el.innerHTML=value;};
function safeRender(name,fn){try{fn();return true;}catch(error){console.error('Dashboard panel render failed ['+name+']:',error);const el=$('last-updated');if(el)el.textContent='PANEL ERROR · '+name.toUpperCase();return false;}}
const num=v=>{if(v===null||v===undefined||v==='')return null;const n=Number(v);return Number.isFinite(n)?n:null};
const money=v=>{const n=num(v);return n===null?'—':new Intl.NumberFormat('en-IN',{style:'currency',currency:'INR',maximumFractionDigits:2}).format(n)};
const compact=v=>{const n=num(v);return n===null?'—':new Intl.NumberFormat('en-IN',{maximumFractionDigits:2}).format(n)};
const formatR=v=>{const n=num(v);if(n===null)return '—';const fixed=n.toFixed(4);return (n!==0&&Number(fixed)===0?n.toExponential(3):fixed)+'R'};
const formatProfitFactor=v=>{if(v===null||v===undefined||String(v).trim()==='')return '—';const s=String(v).trim();if(/^(?:inf(?:inity)?|∞)$/i.test(s))return '∞';const n=Number(s);return Number.isFinite(n)?n.toFixed(2):'—'};
const pct=v=>{const n=num(v);return n===null?'—':n.toFixed(2)+'%'};
const time=v=>{if(!v)return'—';const d=new Date(typeof v==='number'?v*1000:v);return Number.isNaN(d.getTime())?'—':d.toLocaleString('en-IN',{day:'2-digit',month:'short',hour:'2-digit',minute:'2-digit'});};
const first=(o,keys,fallback=null)=>{for(const k of keys){if(o&&o[k]!==undefined&&o[k]!==null)return o[k]}return fallback};
const set=(id,v)=>{const el=$(id);if(el)el.textContent=v};
const cls=v=>Number(v)>0?'positive':Number(v)<0?'negative':'neutral';
function snapshotClock(value){const d=new Date(value);return Number.isNaN(d.getTime())?'—':d.toLocaleTimeString('en-IN',{hour:'2-digit',minute:'2-digit',second:'2-digit'});}
function sourceTimestampMs(value){
 if(value===null||value===undefined||value==='')return null;
 const numeric=Number(value);
 if(Number.isFinite(numeric)&&numeric>0)return numeric<1e12?numeric*1000:numeric;
 const parsed=Date.parse(value);return Number.isFinite(parsed)?parsed:null;
}
function markSnapshot(key,elementId,sourceAt=null,detail=''){
 const receivedAt=Date.now(),sourceMs=sourceTimestampMs(sourceAt);
 state.snapshotMeta[key]={receivedAt,sourceAt:sourceMs,detail};
 const node=$(elementId);if(node){node.textContent='RECEIVED '+snapshotClock(receivedAt)+(sourceMs?' · SOURCE '+snapshotClock(sourceMs):'')+(detail?' · '+detail:'');node.dataset.state='live';node.title='Source-event age and browser receipt age are tracked separately.';}
}
function refreshSnapshotAges(){
 const limits={scanner:90000,datafeed:15000,journal:15000,positions:15000,'closed-positions':15000,analytics:90000,excursions:90000,system:90000,markets:15000,execution:90000,risk:15000};
 for(const [key,limit] of Object.entries(limits)){
  const meta=state.snapshotMeta[key];if(!meta)continue;
  const node=$('snapshot-'+key+'-freshness');if(!node)continue;
  const ageBase=meta.sourceAt||meta.receivedAt;
  const age=Math.max(0,Math.floor((Date.now()-ageBase)/1000));
  const stale=age*1000>limit||meta.unavailable===true;node.dataset.state=stale?'stale':'live';
  const stateLabel=meta.unavailable?'UNAVAILABLE · ':stale?'STALE · ':'LIVE · ';
  node.textContent=stateLabel+age+'s since '+(meta.sourceAt?'source':'received')+(meta.sourceAt?' · SOURCE '+snapshotClock(meta.sourceAt):'')+(meta.detail?' · '+meta.detail:'');
 }
}
const sign=v=>Number(v)>0?'+':'';
const toast=(message)=>{const el=$('toast');clearTimeout(toast.timer);el.classList.remove('trade-started');el.textContent=message;el.classList.add('show');toast.timer=setTimeout(()=>{el.classList.remove('show','trade-started');el.textContent=''},3200)};
 function tradeStartedAlert(symbol,quantity){const el=$('toast');el.innerHTML='<span class="trade-sparkle" aria-hidden="true">✦　✧　✦</span><span class="toast-kicker">✨  A NEW TRADE IS LIVE</span><span class="toast-symbol">'+esc(symbol)+'</span><span class="toast-details">'+esc(quantity)+' units · Paper position opened</span><span class="trade-surprise-foot">THE MARKET IS IN MOTION</span>';el.classList.add('show','trade-started');clearTimeout(toast.timer);toast.timer=setTimeout(()=>{el.classList.remove('show','trade-started');el.textContent=''},6500);}
async function api(path,options={},timeout=20000){
 const diagnosticPath=String(path).split('?')[0];diag('API REQUEST STARTED · '+diagnosticPath);
 const controller=new AbortController(),timer=setTimeout(()=>controller.abort(),timeout);
 try{const res=await fetch(path,{...options,cache:'no-store',signal:controller.signal,headers:{'Accept':'application/json',...(options.body?{'Content-Type':'application/json'}:{}),...(options.headers||{})}});
 let data;try{data=await res.json()}catch{data=null}
 if(!res.ok){const detail=data?.detail;let msg=typeof detail==='string'?detail:detail?.message||'Request could not be completed';throw new Error(msg)}
 diag('API REQUEST OK · '+diagnosticPath+' · HTTP '+res.status);
 return data;
 }catch(e){const error=e.name==='AbortError'?new Error('Request timed out'):e;diag('API REQUEST FAILED · '+diagnosticPath+' · '+(error?.message||'Unknown error'),'error');throw error}finally{clearTimeout(timer)}
}
function navigate(page){if(!pages[page])return;if(page!=='validation')stopHistoricalTradePlayback();state.page=page;document.body.classList.toggle('overview-active',page==='overview');document.querySelectorAll('.page-view').forEach(el=>el.classList.toggle('active',el.id==='page-'+page));document.querySelectorAll('.nav-item').forEach(el=>el.classList.toggle('active',el.dataset.page===page));set('page-title',pages[page][0]);set('page-subtitle',pages[page][1]);if(page==='positions')setTimeout(refreshCandleCharts,0);if(page==='datafeed')setTimeout(refreshDataFeedQuality,0);if(page==='markets'){setTimeout(startMarketStream,0);}if(['overview','audit','risk','execution'].includes(page))refreshJournalEvents();if(['risk','execution'].includes(page))setTimeout(renderGovernancePages,0);if(page==='validation'){setTimeout(refreshHistorical,0);setTimeout(refreshMissedAudit,0);}}
document.querySelectorAll('[data-page]').forEach(el=>el.addEventListener('click',()=>navigate(el.dataset.page)));
document.querySelectorAll('[data-goto]').forEach(el=>el.addEventListener('click',()=>navigate(el.dataset.goto)));
diag('DOM HANDLERS REGISTERED');
function updateLocalClock(){const now=new Date();const timeText=new Intl.DateTimeFormat('en-IN',{timeZone:'Asia/Kolkata',hour:'2-digit',minute:'2-digit',second:'2-digit',hour12:false}).format(now);const dateText=new Intl.DateTimeFormat('en-IN',{timeZone:'Asia/Kolkata',weekday:'short',day:'2-digit',month:'short',year:'numeric'}).format(now);set('local-clock-time',timeText+' IST');set('local-clock-date',dateText+' · INDIA');}

let clockSyncBusy=false,clockOffsetSamples=[];
async function syncClockOffset(){
 if(clockSyncBusy||document.hidden)return;clockSyncBusy=true;
 const badge=$('clock-sync-value');
 try{
  const clientStart=Date.now();
  const response=await fetch('/api/clock-sync',{cache:'no-store',headers:{'Accept':'application/json'}});
  const clientEnd=Date.now();
  if(!response.ok)throw new Error('Clock sync unavailable');
  const payload=await response.json(),serverTime=Number(payload?.server_time_ms);
  if(!Number.isFinite(serverTime))throw new Error('Invalid server clock');
  const offset=Math.round(serverTime-((clientStart+clientEnd)/2));
  clockOffsetSamples.push(offset);if(clockOffsetSamples.length>5)clockOffsetSamples.shift();
  const sorted=[...clockOffsetSamples].sort((a,b)=>a-b),stable=sorted[Math.floor(sorted.length/2)];
  badge.textContent=(stable>0?'+':'')+stable+' ms';
  badge.dataset.state='synced';badge.title='Application/browser clock offset only; this is not the independent dual-source NTP verification used by the entry gate.';
 }catch(e){badge.textContent='UNSYNCED';badge.dataset.state='error';badge.title='Unable to measure server clock offset';clockOffsetSamples=[]}
 finally{clockSyncBusy=false}
}

function showError(label){toast(label+' data is temporarily unavailable.');}
function renderDashboard(d){
 state.dashboard=d||{};
 const incoming=Array.isArray(d?.quotes)?d.quotes:[];
 const previous=Array.isArray(state.quotes)?state.quotes:[];
 state.quotes=incoming.map(q=>{
  const prior=previous.find(p=>sameMarketSymbol(p,q));
  const keepDepth=prior?.depth_valid===true&&q?.depth_status==='NOT_CHECKED';
  return keepDepth?{
   ...q,bid:prior.bid,ask:prior.ask,spread_pct:prior.spread_pct,
   bid_depth_qty:prior.bid_depth_qty,ask_depth_qty:prior.ask_depth_qty,
   bid_top_qty:prior.bid_top_qty,ask_top_qty:prior.ask_top_qty,
   bid_levels:prior.bid_levels,ask_levels:prior.ask_levels,
   depth_valid:true,depth_fresh:false,depth_status:'STALE',
   depth_checked_at:prior.depth_checked_at,depth_source:prior.depth_source,
   depth_error:null,entry_eligible:false,market_data_entry_eligible:false
  }:{...q};
 });
 const p=d?.performance||{},gold=state.gold||{},reg=d?.regime||{};
 const balance=first(p,['balance','net_liquidation_value','equity','current_balance']);
 const starting=first(p,['starting_capital','initial_capital','starting_balance']);
 const realized=first(p,['realized_net_pnl','net_pnl','total_net_pnl','realized_pnl']);
 const open=first(gold.positions,['open'],Array.isArray(d?.positions)?d.positions.filter(x=>x.status==='OPEN').length:null);
 const cap=first(gold.positions,['capacity'],null);
 const pnl=first(p,['realized_net_pnl','net_pnl','total_net_pnl','realized_pnl']);
 set('metric-balance',money(balance));set('metric-capital','Capital '+money(starting));set('metric-pnl',money(pnl));{const el=$('metric-pnl');if(el)el.className='metric-value '+cls(pnl);}
 set('metric-pnl-note','Closed trades · excludes open P&L');set('metric-open',open===null?'—':String(open));set('metric-capacity',open===null?'—':open+' / '+(cap===null?'—':cap)+' slots');
 const winRate=first(p,['win_rate','win_rate_pct']);set('metric-winrate',pct(winRate));
 set('metric-trades',String(first(p,['closed_trades','total_trades','trade_count'],0))+' closed · sample size');
 const regime=first(reg,['regime','name'],'UNKNOWN');set('regime-value',String(regime).replaceAll('_',' '));set('regime-badge',regime);
 set('regime-copy',first(reg,['reason','description'],'Market context is provided by the market-intelligence service.'));
 set('regime-entry',reg.entries_allowed?'Directional context only · scanner 15m hysteresis and all entry gates still required':'Restricted · no entry authorization');
 set('regime-session',first(d?.market_session,['status','session','state'],'—'));
 renderQuotes(state.quotes);renderCompactPositions(d?.positions||[]);
 const health=d?.health||state.health||{};renderHealthOverview(health);
 const session=d?.market_session||{};set('session-state',first(session,['status','activity','session'],'Status unavailable'));
 set('last-updated','UPDATED '+new Date().toLocaleTimeString('en-IN',{hour:'2-digit',minute:'2-digit',second:'2-digit'}));
}
function renderOverviewCommandCenter(){
 const d=state.dashboard||{},h=state.health||{},f=state.fyers||{},s=state.scanner||{},p=state.premarket||{},hist=state.historical||{},feed=state.dataFeedQuality||d.data_quality||{};
 const healthStatus=String(first(h,['status'],'UNKNOWN')).toUpperCase();
 // The FYERS status endpoint reports account/session authorization only.
 // Socket transport and candle diagnostics remain separately isolated.
 const fyersConnected=f.connected===true;
 const rest=feed.fyers_rest_usage||{};
 set('overview-rest-requests',rest.storage_status==='UNAVAILABLE'?'UNAVAILABLE':String(rest.rest_requests??'—'));
 set('overview-rest-history',String(rest.history_requests??'—'));
 set('overview-rest-quotes',String(rest.quotes_requests??'—'));
 set('overview-rest-depth',String(rest.depth_requests??'—'));
 set('overview-rest-date','IST · '+String(rest.date_ist||'TODAY'));
 set('overview-rest-period',rest.note||'Daily persisted totals · retries included · WebSocket excluded');
 const feedStatus=String(first(feed,['transport_status','live_feed_status','status'],'UNKNOWN')).toUpperCase();
 const scannerStatus=String(first(s,['last_status','status'],'UNKNOWN')).toUpperCase();
 const scannerReady=['READY','ACTIVE'].includes(scannerStatus)||/SCANNING|RUNNING|COMPLETE|RESEARCH_ONLY|OBSERVE_ONLY|PAPER_ENTRIES_BLOCKED/.test(scannerStatus);
 const appGood=['HEALTHY','OK','READY','UP'].includes(healthStatus);
 const fyersLabel=fyersConnected?'CONNECTED':'NOT CONNECTED';
 const feedLabel=/WAITING|NOT_STARTED/.test(feedStatus)?'PENDING':feedStatus.replaceAll('_',' ');
 const session=d.market_session||{};
 const sessionRaw=String(first(session,['status','session','state'],'UNKNOWN')).toUpperCase();
 const marketClosed=/CLOSED|POST_SESSION/.test(sessionRaw);
 const scannerLabel=marketClosed?'PAUSED':/SCANNING|RUNNING/.test(scannerStatus)?'RUNNING':scannerReady?'ACTIVE':scannerStatus.replaceAll('_',' ');
 const setStatus=(id,value,tone)=>{const el=$(id);if(!el)return;el.textContent=value;el.dataset.state=tone||'unknown';};
 setStatus('overview-app-status',healthStatus,appGood?'good':'bad');
 set('overview-app-detail','Local service');
 setStatus('overview-fyers-status',fyersLabel,fyersConnected?'good':'bad');
 set('overview-fyers-detail',fyersConnected?'Read-only authorization · socket status separate':'Authorization unavailable');
 const feedGood=['VALID','HEALTHY','READY','CONNECTED','RUNNING'].includes(feedStatus);
 setStatus('overview-feed-status',feedLabel,feedGood?'good':feedStatus.includes('WAITING')?'warn':'bad');
 const freshCount=Number(feed.fresh_check_quotes??feed.fresh_quote_symbols??0);const expectedCount=Number(feed.fresh_check_expected_symbols??feed.symbols_expected??0);const checkState=String(feed.fresh_check_status||'').toUpperCase();set('overview-feed-detail',!checkState||/NOT_STARTED|WAITING/.test(checkState)?'Fresh check pending':freshCount+' / '+(expectedCount||'—')+' fresh');
 setStatus('overview-scanner-status',scannerLabel,scannerReady?'good':/SCANNING|RUNNING/.test(scannerStatus)?'warn':'bad');
 set('overview-scanner-detail',marketClosed?'Market closed':scannerReady?'Per-symbol clean-data scanning':'Scanner status unavailable');
 const sessionShort=/CLOSED|POST_SESSION/.test(sessionRaw)?'CLOSED':/PRE/.test(sessionRaw)?'PRE-MARKET':/OPEN|REGULAR/.test(sessionRaw)?'OPEN':sessionRaw.replaceAll('_',' ');set('overview-session-value',sessionShort);
 set('overview-session-detail',sessionShort==='CLOSED'?'Market closed':sessionShort==='OPEN'?'Market open':sessionShort);
 const quotes=Array.isArray(state.quotes)?state.quotes:[];
 const marketIndices=Array.isArray(d.market_indices)?d.market_indices:[];
 const contextQuotes=quotes.concat(marketIndices);
 const findQuote=(terms)=>contextQuotes.find(q=>{const key=String(q.fyers_symbol||q.symbol||q.display_symbol||'').toUpperCase().replaceAll(':','');return terms.some(t=>key.includes(t));});
 const nifty=findQuote(['NIFTY50','NIFTY 50']),vix=findQuote(['INDIAVIX','INDIA VIX']);
 const quoteValue=q=>q?money(first(q,['ltp','last_price','price'])):'—';
 const quoteChange=q=>{const v=num(first(q,['change_pct','change_percent','percent_change','chp']));return v===null?'—':(v>0?'+':'')+v.toFixed(2)+'%';};
 set('overview-nifty-value',quoteValue(nifty));set('overview-nifty-change',quoteChange(nifty));
 set('overview-vix-value',quoteValue(vix));set('overview-vix-change',quoteChange(vix));
 // Use the current dashboard's configured equity roster as the single source of truth.
 // The separately polled feed-quality response may be older and its scanner count
 // includes index instruments; it must never be used as this equity denominator.
 const universe=d.data_quality?.stock_universe||{};
 const configuredSymbols=Array.isArray(universe.equity_symbols)?universe.equity_symbols:[];
 // Match configured short names (e.g. RELIANCE) with FYERS instrument
 // names (e.g. NSE:RELIANCE-EQ) using the same canonical symbol function
 // used by Market Watch. Keep index instruments out of the equity denominator.
 const configuredSet=new Set(configuredSymbols.map(normalizeMarketSymbol).filter(Boolean));
 const allEquityRows=quotes.filter(q=>{
  const raw=String(q.fyers_symbol||q.symbol||q.display_symbol||'').toUpperCase();
  return raw&&!raw.includes('-INDEX');
 });
 const equityQuotes=configuredSet.size
  ?allEquityRows.filter(q=>configuredSet.has(normalizeMarketSymbol(q.fyers_symbol||q.symbol||q.display_symbol)))
  :allEquityRows;
 const uniqueEquityRows=new Map(equityQuotes.map(q=>[normalizeMarketSymbol(q.fyers_symbol||q.symbol||q.display_symbol),q]));
 const freshEquities=[...uniqueEquityRows.values()].filter(q=>q.quote_fresh===true||q.socket_live===true).length;
 const configuredEquityCount=configuredSet.size||Number(d.data_quality?.equity_universe_size??0);
 const returnedEquityCount=uniqueEquityRows.size;
 const missingEquityRows=Math.max(0,configuredEquityCount-returnedEquityCount);
 set('overview-universe-value',freshEquities+' / '+(configuredEquityCount||'—'));
 set('overview-universe-detail',returnedEquityCount+' / '+(configuredEquityCount||'—')+' equity rows returned · '+missingEquityRows+' missing · fresh ≤15s');
 setStatus('overview-check-app',appGood?'HEALTHY':healthStatus,appGood?'good':'bad');
 setStatus('overview-check-fyers',fyersLabel,fyersConnected?'good':'bad');
 const preStatus=String(first(p,['status'],'NOT RUN')).toUpperCase();
 setStatus('overview-check-premarket',preStatus.replaceAll('_',' '),preStatus==='COMPLETE'||preStatus==='READY'?'good':preStatus==='RUNNING'?'warn':'unknown');
 setStatus('overview-check-market',configuredEquityCount?freshEquities+' / '+configuredEquityCount+' EQUITIES FRESH':'NO UNIVERSE DATA',freshEquities?'good':'bad');
 setStatus('overview-check-feed',feedLabel,feedGood?'good':'bad');
 const histStatus=String(first(hist,['status'],'NOT RUN')).toUpperCase();
 setStatus('overview-check-history',histStatus.replaceAll('_',' '),histStatus==='COMPLETE'||histStatus==='VALID'?'good':histStatus==='RUNNING'||histStatus==='QUEUED'?'warn':'unknown');
 const checks=['overview-check-app','overview-check-fyers','overview-check-premarket','overview-check-market','overview-check-feed','overview-check-history'];
 const goodCount=checks.filter(id=>$(id)?.dataset.state==='good').length;
 set('overview-readiness-badge',goodCount+' / '+checks.length+' CHECKS PASSED');
 set('overview-scan-engine',marketClosed?'PAUSED':scannerStatus.replaceAll('_',' '));
 set('overview-scan-last',time(first(s,['last_scan_at','last_heartbeat_at'])));
 const duration=num(first(s,['last_scan_duration_seconds']));
 set('overview-scan-duration',duration===null?'—':duration.toFixed(2)+' sec');
 set('overview-scan-ranked',compact(first(s,['last_universe_ranked'],s.last_scan_coverage?.ranked_candidates)));
 const signals=Array.isArray(s.last_signals)?s.last_signals:[];
 set('overview-scan-signals',signals.filter(x=>String(x.status||'').toUpperCase()==='SIGNAL').length);
 set('overview-scan-next',time(s.next_scan_at));
 set('overview-scan-blocker',marketClosed?'Market closed':(s?.last_scan_error_detail||s?.last_reason||'Available clean symbols are scanned; unavailable symbols are skipped.'));
 set('overview-safety-mode',first(d,['mode'],'UNKNOWN'));
 set('overview-safety-paper',String(d.mode||'').includes('PAPER')?'ENABLED':'NOT CONFIRMED');
 set('overview-safety-live',d.live_orders_enabled===false&&f.live_orders_enabled===false?'DISABLED':'NOT CONFIRMED');
 set('overview-safety-entry',d.entry_authorized===true?'AUTHORIZED':'NOT AUTHORIZED');
 const events=Array.isArray(state.gold?.recent_events)?state.gold.recent_events.slice().reverse().slice(0,6):[];
 const activity=$('overview-recent-activity');
 if(activity)activity.innerHTML=events.map(e=>'<div class="overview-activity-row"><div><b>'+esc(String(e.event_type||'EVENT').replaceAll('_',' '))+'</b><small>'+esc(e.symbol||e.reason||'System event')+'</small></div><time>'+esc(time(e.created_at))+'</time></div>').join('')||'<div class="empty-state">No recent journal events returned.</div>';
}
function renderQuotes(rows){
 const list=Array.isArray(rows)?rows:[];
 const now=Date.now();
 // Age optional depth for display only; L2 freshness is not a global entry gate.
 list.forEach(q=>{
  if(q?.depth_valid===true&&q.depth_checked_at){
   const checkedAt=Date.parse(q.depth_checked_at);
   if(!Number.isFinite(checkedAt)||now-checkedAt>15000){
    q.depth_fresh=false;q.depth_status='STALE';
   }
  }
 });
 const depthLabel=q=>{
  const status=String(q?.depth_status||'').toUpperCase();
  if(status==='NOT_CHECKED'&&q?.socket_live&&num(q.socket_bid)>0&&num(q.socket_ask)>0)return 'L1 LIVE · L2 PENDING';
  if(status==='NOT_CHECKED')return 'PENDING CHECK';
  if(status==='STALE'&&q?.depth_valid===true&&q?.socket_live&&num(q.socket_bid)>0&&num(q.socket_ask)>0)return 'L2 STALE · L1 LIVE';
  if(status==='STALE'&&q?.depth_valid===true)return 'STALE · '+depthAge(q.depth_checked_at);
  if(status)return status.replaceAll('_',' ');
  if(q?.depth_valid&&q?.depth_fresh)return 'VALID';
  if(q?.depth_valid)return 'STALE';
  return q?.quote_valid?'QUOTE ONLY':'UNVERIFIED';
 };
 const depthTone=q=>{
  const status=String(q?.depth_status||'').toUpperCase();
  if(q?.depth_valid&&q?.depth_fresh)return 'good';
  if(status==='NOT_CHECKED'||status==='STALE'||status==='UNAVAILABLE')return 'warn';
  return 'warn';
 };
 const depthAge=stamp=>{
  const ms=Date.parse(stamp);if(!Number.isFinite(ms))return 'age unknown';
  const seconds=Math.max(0,Math.floor((Date.now()-ms)/1000));
  return seconds<60?seconds+'s ago':Math.floor(seconds/60)+'m '+(seconds%60)+'s ago';
 };
 const depthReason=q=>{
  const status=String(q?.depth_status||'').toUpperCase();
  if(status==='NOT_CHECKED'&&q?.socket_live&&num(q.socket_bid)>0&&num(q.socket_ask)>0)return 'Live FYERS Level-1 best bid/ask from the WebSocket. Optional five-level L2 depth has not been checked yet.';
  if(status==='NOT_CHECKED')return 'Waiting for the rotating FYERS five-level depth check. The scheduler checks one symbol about every 7 seconds while this page is open.';
  if(status==='STALE'&&q?.depth_valid===true&&q?.socket_live)return 'FYERS Level-1 bid/ask is live; optional five-level L2 snapshot: '+depthAge(q?.depth_checked_at)+'.';
  if(status==='STALE')return 'Last genuine optional FYERS depth snapshot: '+depthAge(q?.depth_checked_at)+'. Shown for reference only.';
  return q?.depth_error||((q?.quality_reasons||[]).concat(q?.entry_rejection_reasons||[]).join(', '))||'Optional depth is unavailable; quote and symbol eligibility are evaluated independently.';
 };
 const row=q=>{
  const symbol=first(q,['symbol','display_symbol','name'],'—');
  const ltp=first(q,['ltp','last_price','price','last_traded_price']);
  const change=first(q,['change_pct','change_percent','percent_change','chp']);
  const changeVal=num(change);
  return {symbol,ltp,change,changeVal,q,quality:depthLabel(q)};
 };
 const parsed=list.map(row);
 const overview=parsed.slice(0,7).map(x=>'<tr><td><span class="table-symbol">'+esc(x.symbol)+'</span></td><td class="mono">'+esc(money(x.ltp))+'</td><td class="'+cls(x.changeVal)+'">'+(x.changeVal===null?'—':sign(x.changeVal)+x.changeVal.toFixed(2)+'%')+'</td><td><span class="depth-pill '+depthTone(x.q)+'" title="'+esc(depthReason(x.q))+'">'+esc(x.quality)+'</span></td></tr>').join('');
 const overviewQuotes=$('overview-quotes');if(overviewQuotes)overviewQuotes.innerHTML=overview||'<tr><td colspan="4" class="empty-cell">No quote data returned. Connect FYERS or check the market feed.</td></tr>';
 setHtml('market-table',parsed.map(x=>{const q=x.q,hasDepth=q.depth_valid===true,hasFreshDepth=hasDepth&&q.depth_fresh===true,useSocketL1=q.socket_live===true&&num(q.socket_bid)>0&&num(q.socket_ask)>0&&!hasFreshDepth,shownBid=useSocketL1?q.socket_bid:hasDepth?q.bid:null,shownAsk=useSocketL1?q.socket_ask:hasDepth?q.ask:null,shownSpread=useSocketL1?q.socket_spread_pct:hasDepth?q.spread_pct:null;return '<tr><td><span class="table-symbol">'+esc(x.symbol)+'</span><span class="table-sub">'+esc(q.fyers_symbol||'NSE')+'</span><span class="table-sub">'+(q.socket_live?'LIVE SOCKET · '+esc(q.socket_age_seconds)+'s':q.socket_seen?'LAST SOCKET TICK · '+esc(q.socket_age_seconds)+'s':'WAITING FOR SOCKET TICK')+'</span><span class="table-sub">LAST TRADE · '+esc(time(q.last_trade_timestamp))+'</span><span class="table-sub">QUOTE RECEIVED · '+esc(time(q.received_at))+'</span></td><td class="mono">'+esc(money(x.ltp))+'</td><td class="'+cls(x.changeVal)+'">'+(x.changeVal===null?'—':sign(x.changeVal)+x.changeVal.toFixed(2)+'%')+'</td><td class="mono">'+esc(money(shownBid))+'</td><td class="mono">'+esc(money(shownAsk))+'</td><td class="mono">'+esc(pct(shownSpread))+'</td><td><span class="depth-pill '+depthTone(q)+'" title="'+esc(depthReason(q))+'">'+esc(x.quality)+'</span></td></tr>'}).join('')||'<tr><td colspan="7" class="empty-cell">Market data unavailable. No synthetic prices are displayed.</td></tr>');
 set('market-count',parsed.length+' instruments');set('quote-source','Source: '+first(state.dashboard,['market_intelligence_source'],'FYERS read-only feed'));
 const quality=state.dashboard?.data_quality||{};
 const total=Number(quality.symbols_expected??list.length)||0;
 const ltp=list.filter(q=>num(q.ltp)!==null&&num(q.ltp)>0).length;
 const l2=list.filter(q=>q.depth_valid===true&&q.depth_fresh===true).length;
 const pending=list.filter(q=>String(q.depth_status||'').toUpperCase()==='NOT_CHECKED').length;
 const unavailable=list.filter(q=>String(q.depth_status||'').toUpperCase()==='UNAVAILABLE').length;
 const stale=list.filter(q=>String(q.depth_status||'').toUpperCase()==='STALE'||(q.depth_valid===true&&q.depth_fresh!==true)).length;
 // L2 is optional diagnostics; never represent it as entry readiness.
 const invalid=Math.max(0,total-ltp);
 set('quote-quality',ltp+'/'+(total||'—')+' LTP snapshots');
 set('market-data-quality','LTP '+ltp+'/'+(total||'—')+' · optional L2 '+l2+' valid / '+pending+' pending / '+unavailable+' unavailable / '+stale+' stale'+(invalid?' · LTP missing '+invalid:''));
}
function renderCompactPositions(rows){
 const open=(Array.isArray(rows)?rows:[]).filter(p=>p.status==='OPEN');
 const target=$('overview-positions');if(target)target.innerHTML=open.slice(0,5).map(p=>'<div class="compact-position"><div class="compact-symbol"><b>'+esc(p.symbol)+'</b><small>'+esc(p.side)+' · '+esc(p.quantity)+' units</small></div><span class="compact-price">'+esc(money(p.entry_price))+'</span><span class="compact-pnl neutral">OPEN</span></div>').join('')||'<div class="empty-state">No open positions.</div>';
}
function statusClass(s){const v=String(s||'').toUpperCase();return /OK|HEALTHY|CONNECTED|RUNNING|VALID|LIVE/.test(v)?'':/WARN|STALE|RECOVER|PENDING|UNKNOWN|NOT_CONNECTED/.test(v)?'warn':'bad'}
function renderHealthOverview(h){
 const entries=Object.entries(h||{}).filter(([k,v])=>typeof v!=='object'&&v!==null).slice(0,4);
 const target=$('overview-health');if(target)target.innerHTML=entries.map(([k,v])=>'<div class="health-item"><span>'+esc(k.replaceAll('_',' '))+'</span><span class="health-state '+statusClass(v)+'"><i></i>'+esc(v)+'</span></div>').join('')||'<div class="health-item"><span>Application</span><span class="health-state warn"><i></i>Checking</span></div>';
}
function candleChartSvg(candles,position){
 const bars=(Array.isArray(candles)?candles:[]).filter(b=>[b.open,b.high,b.low,b.close].every(v=>Number.isFinite(Number(v))&&Number(v)>0)).slice(-100);
 if(!bars.length)return '<div class="trade-chart-empty">Waiting for genuine FYERS WebSocket ticks. No synthetic candles are shown.</div>';
 const W=1000,H=390,L=18,R=92,T=16,priceBottom=238,volumeTop=270,volumeBottom=344,plotW=W-L-R,plotH=priceBottom-T;
 const levels=[['ENTRY',num(position.entry_price),'#24b47e'],['INITIAL SL',num(position.initial_stop_loss),'#ef5350'],['TRAILING SL',num(position.stop_loss),'#579bff']];
 let lo=Math.min(...bars.map(b=>Number(b.low))),hi=Math.max(...bars.map(b=>Number(b.high)));
 const vals=levels.map(x=>x[1]).filter(v=>v!==null&&v>0&&v>=lo-(hi-lo)*.35&&v<=hi+(hi-lo)*.35);
 if(vals.length){lo=Math.min(lo,...vals);hi=Math.max(hi,...vals)}
 const pad=Math.max((hi-lo)*.08,hi*.0005);lo-=pad;hi+=pad;
 const y=v=>T+(hi-v)/(hi-lo)*plotH,step=plotW/bars.length,cw=Math.max(3,Math.min(11,step*.58));
 const maxVolume=Math.max(1,...bars.map(b=>num(b.volume)||0));
 let svg='<svg class="trade-candle-svg" viewBox="0 0 '+W+' '+H+'" role="img" aria-label="FYERS '+esc(position.chart_interval||'1m')+' candlestick chart for '+esc(position.symbol)+'">';
 for(let i=0;i<4;i++){const yy=T+i*plotH/3,price=hi-i*(hi-lo)/3;svg+='<line x1="'+L+'" y1="'+yy.toFixed(1)+'" x2="'+(W-R+4)+'" y2="'+yy.toFixed(1)+'" class="chart-grid-line"/><text x="'+(W-R+9)+'" y="'+(yy+4).toFixed(1)+'" class="chart-axis-label">'+price.toFixed(2)+'</text>'}
 svg+='<line x1="'+L+'" y1="'+volumeTop+'" x2="'+(W-R+4)+'" y2="'+volumeTop+'" class="chart-grid-line"/><text x="'+L+'" y="'+(volumeTop-7)+'" class="chart-volume-label">VOLUME</text>';
 for(let i=0;i<bars.length;i++){const b=bars[i],x=L+i*step+step/2,up=Number(b.close)>=Number(b.open),color=up?'#20b889':'#e45e68',top=y(Math.max(Number(b.open),Number(b.close))),bottom=y(Math.min(Number(b.open),Number(b.close))),height=Math.max(2,bottom-top),vol=Math.max(0,num(b.volume)||0),vh=vol/maxVolume*(volumeBottom-volumeTop);svg+='<line x1="'+x.toFixed(1)+'" y1="'+y(Number(b.high)).toFixed(1)+'" x2="'+x.toFixed(1)+'" y2="'+y(Number(b.low)).toFixed(1)+'" stroke="'+color+'" stroke-width="1.6"/><rect x="'+(x-cw/2).toFixed(1)+'" y="'+top.toFixed(1)+'" width="'+cw.toFixed(1)+'" height="'+height.toFixed(1)+'" rx="1" fill="'+color+'"/><rect x="'+(x-cw/2).toFixed(1)+'" y="'+(volumeBottom-vh).toFixed(1)+'" width="'+cw.toFixed(1)+'" height="'+vh.toFixed(1)+'" fill="'+color+'" opacity=".68"/>'}
 for(const [label,value,color] of levels){if(value!==null&&value>=lo&&value<=hi){const yy=y(value);svg+='<line x1="'+L+'" y1="'+yy.toFixed(1)+'" x2="'+(W-R+3)+'" y2="'+yy.toFixed(1)+'" stroke="'+color+'" stroke-width="1.5" stroke-dasharray="7 5"/><text x="'+(W-R+9)+'" y="'+(yy-5).toFixed(1)+'" fill="'+color+'" class="chart-level-label">'+label+'</text>'}}
 const last=bars[bars.length-1],lastX=L+(bars.length-.5)*step;
 svg+='<circle cx="'+lastX.toFixed(1)+'" cy="'+y(Number(last.close)).toFixed(1)+'" r="3" fill="#d5e5f2"/><text x="'+L+'" y="374" class="chart-axis-label">'+time(bars[0].timestamp)+'</text><text x="'+(W-R-4)+'" y="374" text-anchor="end" class="chart-axis-label">'+time(last.timestamp)+'</text></svg>';
 return svg;
}
function renderOverviewPositionChart(){
 const host=$('overview-position-chart');if(!host)return;
 const positions=(Array.isArray(state.monitor?.positions)?state.monitor.positions:[]).filter(p=>p.status==='OPEN');
 if(!positions.length){host.innerHTML='<div class="trade-chart-empty">No active paper position. The chart will appear automatically when a position opens.</div>';set('overview-chart-status','AWAITING TRADE');return;}
 const p=positions[0],pid=String(p.position_id),interval=state.overviewChartInterval||1;
 const levels=[['ENTRY PRICE',p.entry_price,'entry'],['INITIAL STOP LOSS',p.initial_stop_loss,'initial'],['TRAILING STOP LOSS',p.stop_loss,'trailing']];
 host.innerHTML='<div class="overview-chart-toolbar"><div><b>'+esc(p.symbol)+'</b><small>'+esc(p.side)+' · '+esc(p.quantity)+' units · '+interval+'m · FYERS WebSocket</small></div><div class="chart-timeframes">'+[1,5,15].map(n=>'<button type="button" data-chart-interval="'+n+'" class="'+(interval===n?'active':'')+'">'+n+'m</button>').join('')+'</div></div><div class="overview-chart-layout"><div class="overview-chart-main"><div class="overview-chart-plot" id="overview-chart-plot"><div class="trade-chart-empty">Loading market candles…</div></div><div class="trade-chart-legend"><span><i class="entry"></i>Entry</span><span><i class="stop"></i>Initial SL</span><span><i class="trailing"></i>Trailing SL</span><span class="chart-note">Volume · actual FYERS ticks</span></div></div><aside class="overview-chart-levels">'+levels.map(([label,value,kind])=>'<div class="chart-level-card '+kind+'"><span>'+label+'</span><b>'+esc(money(value))+'</b></div>').join('')+'</aside></div>';
 set('overview-chart-status',p.chart_status||'WAITING');
 host.querySelectorAll('[data-chart-interval]').forEach(button=>button.addEventListener('click',()=>{state.overviewChartInterval=Number(button.dataset.chartInterval);refreshCandleCharts();}));
 host.dataset.positionId=pid;
}
async function refreshCandleCharts(){
 if(document.hidden||!['overview','positions'].includes(state.page))return;
 try{
  const interval=state.page==='overview'?(state.overviewChartInterval||1):1;
  const data=await api('/api/paper/candles?interval='+interval,{},8000),rows=data?.positions||{};
  if(state.page==='overview'){
   renderOverviewPositionChart();
   const host=$('overview-position-chart'),pid=host?.dataset.positionId,row=pid?rows[pid]:null;
   const plot=$('overview-chart-plot');
   if(plot&&row)plot.innerHTML=candleChartSvg(row.candles,{...row.position,chart_interval:interval+'m'});
  }
  document.querySelectorAll('.trade-chart-wrap[data-chart-id]').forEach(w=>{
   const row=rows[w.dataset.chartId];if(!row)return;
   const plot=w.querySelector('.trade-chart-plot'),status=w.querySelector('.trade-chart-status');
   if(plot)plot.innerHTML=candleChartSvg(row.candles,w._position||{symbol:'',entry_price:null,initial_stop_loss:null,stop_loss:null});
   if(status){status.textContent=row.status||'WAITING';status.className='trade-chart-status '+String(row.status||'WAITING').toLowerCase()}
  });
 }catch(e){const status=$('overview-chart-status');if(status)status.textContent='FEED UNAVAILABLE';document.querySelectorAll('.trade-chart-status').forEach(x=>{x.textContent='FEED UNAVAILABLE';x.className='trade-chart-status stale'})}
}
function renderMonitor(m,gold){
 markSnapshot('positions','snapshot-positions-freshness',null,'open paper positions');
 state.monitor=m||{};const positions=Array.isArray(m?.positions)?m.positions:[];
 const currentIds=new Set(positions.map(p=>String(p.position_id||'')).filter(Boolean));
 if(state.monitorSeen){const started=positions.filter(p=>p.position_id&&!state.openPositionIds.has(String(p.position_id)));if(started.length){const p=started[0];const extra=started.length>1?' + '+(started.length-1)+' more':'';tradeStartedAlert(p.symbol,compact(p.quantity)+(started.length>1?' positions opened':' position opened'));}}
 state.openPositionIds=currentIds;state.monitorSeen=true;
 const unreal=positions.reduce((s,p)=>s+(num(p.unrealized_net_pnl)||0),0);
 const costs=positions.reduce((s,p)=>s+(num(p.estimated_exit_costs)||0),0);
 renderOverviewPositionChart();set('position-count',positions.length+' OPEN');set('position-open-count',positions.length);set('position-unrealized',money(unreal));{const el=$('position-unrealized');if(el)el.className='metric-value '+cls(unreal);}set('position-costs',money(costs));set('position-feed',m?.chart_feed?.connected?'CONNECTED':'WAITING');
 const guardianActions=Array.isArray(m?.management_actions)?m.management_actions:[];
 const guardianStatus=first(m,['management_actions_worker_status'],'STOPPED');
 const guardianCycle=m?.management_actions_cycle_at?time(m.management_actions_cycle_at):'No completed cycle';
 const riskAgeSeconds=num(m?.guardian_risk_snapshot_age_seconds);
 const rawRiskStatus=String(m?.guardian_risk_snapshot_status||'UNKNOWN');
 const riskStatus=riskAgeSeconds!==null&&riskAgeSeconds>12?'STALE':rawRiskStatus;
 const riskAge=riskAgeSeconds===null?'—':riskAgeSeconds+'s';
 const drawdown=m?.guardian_peak_drawdown_pct==null?'—':pct(m.guardian_peak_drawdown_pct);
 set('guardian-actions-status',String(guardianStatus)+' · '+guardianCycle+' · '+Number(m?.management_actions_cycles_completed||0)+' cycles · RISK '+riskStatus+' '+riskAge+' · SAMPLER '+(m?.guardian_risk_thread_alive===true?'ALIVE':'STOPPED')+' · PEAK DD '+drawdown+(m?.guardian_peak_drawdown_active===true?' ACTIVE':''));
 const guardianTable=$('guardian-actions-table');
 if(guardianTable)guardianTable.innerHTML=guardianActions.map(a=>{
  const reason=a.reason||a.detail||a.result?.reason||a.result?.status||'—';
  const stop=a.stop_loss??a.result?.stop_loss??'—';
  const peak=a.peak_r??a.result?.peak_r??'—';
  return '<tr><td><b>'+esc(a.symbol||'—')+'</b></td><td>'+esc(a.position_id||'—')+'</td><td><span class="depth-pill '+(a.action==='CLOSED'?'good':a.action==='POSITION_MANAGEMENT_ERROR'?'bad':'warn')+'">'+esc(String(a.action||'UNKNOWN').replaceAll('_',' '))+'</span></td><td>'+esc(reason)+'</td><td>'+esc(stop==='—'?'—':money(stop))+'</td><td>'+esc(peak)+'</td></tr>';
 }).join('')||'<tr><td colspan="6" class="empty-cell">No management action in the latest completed guardian cycle.</td></tr>';
 $('position-cards').innerHTML=positions.map(p=>{
  const pnl=num(p.unrealized_net_pnl),chart=p.chart_status||'WAITING',pid=esc(p.position_id);
  return '<article class="position-card"><div class="position-card-head"><div><b>'+esc(p.symbol)+'</b><div class="table-sub">'+pid+'</div></div><span class="side-pill '+(p.side==='SHORT'?'short':'')+'">'+esc(p.side)+'</span></div><div class="position-numbers"><div><span>QUANTITY</span><b>'+esc(p.quantity)+'</b></div><div><span>ENTRY PRICE</span><b>'+esc(money(p.entry_price))+'</b></div><div><span>MARK PRICE</span><b>'+esc(money(p.current_price))+'</b></div></div><div class="position-numbers"><div><span>STOP LOSS</span><b>'+esc(money(p.stop_loss))+'</b></div><div><span>2R RUNWAY REF</span><b>'+esc(money(p.target_price))+'</b></div><div><span>NET P&amp;L</span><b class="'+cls(pnl)+'">'+esc(money(pnl))+'</b></div></div><section class="trade-chart-wrap" data-chart-id="'+pid+'"><div class="trade-chart-head"><div><b>PRICE ACTION</b><small>1 MIN · FYERS WEBSOCKET · '+esc(Array.isArray(p.chart_candles)?p.chart_candles.length:0)+' BARS</small></div><span class="trade-chart-status '+String(chart).toLowerCase()+'">'+esc(chart)+'</span></div><div class="trade-chart-plot">'+candleChartSvg(p.chart_candles,p)+'</div><div class="trade-chart-legend"><span><i class="entry"></i>Entry</span><span><i class="stop"></i>Stop loss</span><span><i class="target"></i>2R runway ref</span><span class="chart-note">Actual FYERS socket updates only</span></div></section><div class="position-card-foot"><small>'+esc(p.chart_source||'FYERS_WEBSOCKET')+' · '+esc(p.chart_interval||'1m')+'</small><button class="small-danger" data-close-position="'+pid+'">Close paper position</button></div></article>';
 }).join('')||'<article class="panel position-empty-panel"><div class="position-empty-head"><div><div class="section-kicker">LIVE PRICE ACTION</div><h3>Position chart</h3><p>1-minute candles · FYERS market feed</p></div><span class="position-empty-badge">AWAITING TRADE</span></div><div class="position-empty-chart"><svg viewBox="0 0 960 270" role="img" aria-label="Empty price chart awaiting the first open position"><g class="empty-chart-grid"><path d="M54 28H930M54 78H930M54 128H930M54 178H930M54 228H930"/><path d="M54 28V228M200 28V228M346 28V228M492 28V228M638 28V228M784 28V228M930 28V228"/></g><path class="empty-chart-crosshair" d="M492 28V228M54 128H930"/><circle class="empty-chart-ring" cx="492" cy="128" r="28"/><path class="empty-chart-plus" d="M482 128h20M492 118v20"/><g class="empty-chart-axis"><text x="18" y="32">—</text><text x="18" y="82">—</text><text x="18" y="132">—</text><text x="18" y="182">—</text><text x="18" y="232">—</text><text x="54" y="252">09:15</text><text x="492" y="252" text-anchor="middle">SESSION</text><text x="930" y="252" text-anchor="end">15:30</text></g></svg><div class="position-empty-message"><b>Waiting for your first position</b><span>Live candles and trade levels will appear here when an approved paper position opens.</span></div></div><div class="position-empty-foot"><span><i></i> No active position</span><span>NO SYNTHETIC PRICE DATA</span></div></article>';
 $('position-cards').querySelectorAll('.trade-chart-wrap').forEach(w=>{const p=positions.find(x=>String(x.position_id)===w.dataset.chartId);if(p)w._position=p});
 $('position-cards').querySelectorAll('[data-close-position]').forEach(b=>b.addEventListener('click',()=>confirmAction('Close paper position','A fresh validated FYERS bid/ask is required. This closes only the selected simulated position.',async()=>{await api('/api/paper/positions/'+encodeURIComponent(b.dataset.closePosition)+'/close',{method:'POST'});toast('Paper position closed.');await refreshAll();})));
 const closed=gold?.closed_positions||[];
 $('closed-table').innerHTML=closed.slice(-250).reverse().map(p=>{const gross=num(p.gross_pnl),net=num(p.net_pnl),costs=gross!==null&&net!==null?gross-net:null;return '<tr><td>'+esc(p.symbol)+'</td><td>'+esc(p.side)+'</td><td>'+esc(p.quantity)+'</td><td>'+esc(money(p.entry_price))+'</td><td>'+esc(money(p.exit_price))+'</td><td class="'+cls(gross)+'">'+esc(money(gross))+'</td><td>'+esc(money(costs))+'</td><td class="'+cls(net)+'">'+esc(money(net))+'</td><td>'+esc(time(p.opened_at))+'</td><td>'+esc(time(p.closed_at))+'</td></tr>';}).join('')||'<tr><td colspan="10" class="empty-cell">No closed position records.</td></tr>';
}
function renderPremarket(p){
 state.premarket=p||{};
 const rows=Array.isArray(p?.results)?p.results:[];
 const ready=rows.filter(x=>x.status==='READY');
 const count=bias=>ready.filter(x=>x.bias===bias).length;
 set('premarket-status',first(p,['status'],'WAITING'));
 set('premarket-last',time(p?.last_run_at));
 const configuredEquities=Number(state.dataFeedQuality?.equity_universe_size??state.dashboard?.data_quality?.equity_universe_size??0);
 set('premarket-ready',ready.length+' / '+(Number(p?.total)||configuredEquities||'—'));
 set('premarket-bullish',count('BULLISH'));
 set('premarket-bearish',count('BEARISH'));
 set('premarket-mixed',count('MIXED'));
 set('premarket-gap','PENDING');
 set('premarket-asof',p?.session_date||'Awaiting analysis');
 set('premarket-reason',first(p,['reason'],'Scheduled analysis begins at 08:30 IST on NSE trading days.'));
 const context=p?.market_context||{},nifty=context.nifty50||{},vix=context.india_vix||{};
 set('premarket-nifty-bias',first(nifty,['bias','status'],'—'));
 set('premarket-nifty-close',money(nifty.last_close));
 set('premarket-nifty-change','5D '+pct(nifty.change_5d_pct)+' · 20D '+pct(nifty.change_20d_pct));
 set('premarket-vix-state',first(vix,['status'],'—'));
 set('premarket-vix-close',compact(vix.last_close));
 set('premarket-vix-change','1D '+pct(vix.change_1d_pct));
 {const premarketTable=$('premarket-table');if(premarketTable)premarketTable.innerHTML=rows.map(x=>{
  const bias=String(x.bias||'UNKNOWN');
  const biasClass=bias==='BULLISH'?'good':bias==='BEARISH'?'bad':'warn';
  const change5=num(x.change_5d_pct),change20=num(x.change_20d_pct);
  return '<tr><td title="'+esc(x.rationale||'')+'"><span class="table-symbol">'+esc(x.symbol)+'</span></td><td><span class="depth-pill '+biasClass+'">'+esc(bias)+'</span></td><td class="mono">'+esc(money(x.previous_close))+'</td><td class="'+cls(change5)+'">'+(change5===null?'—':sign(change5)+change5.toFixed(2)+'%')+'</td><td class="'+cls(change20)+'">'+(change20===null?'—':sign(change20)+change20.toFixed(2)+'%')+'</td><td class="mono">'+esc(money(x.atr14))+' <span class="table-sub">'+esc(pct(x.atr14_pct))+'</span></td><td class="mono">'+(num(x.volume_ratio)===null?'—':compact(x.volume_ratio)+'×')+'</td><td class="mono">'+esc(money(x.high_20d))+' / '+esc(money(x.low_20d))+'</td><td class="mono">'+esc(money(x.reference_upper))+' / '+esc(money(x.reference_lower))+'</td><td><span class="depth-pill warn" title="No verified indicative pre-open price is currently used for gap classification.">'+esc(String(x.gap_status||'PENDING').replaceAll('_',' '))+'</span></td></tr>';
 }).join('')||'<tr><td colspan="10" class="empty-cell">No pre-market analysis yet. The engine runs at 08:30 IST on NSE trading days or use Refresh analysis.</td></tr>';}

}
function renderAnalytics(a){
 markSnapshot('analytics','snapshot-analytics-freshness',null,'analytics');
 state.analytics=a||{};const o=a?.outcomes||{},wins=Number(o.wins)||0,losses=Number(o.losses)||0,be=Number(o.breakeven)||0,total=wins+losses+be;
 const trades=Array.isArray(a?.trades)?a.trades:[];
 set('analytics-trades',first(a,['trade_count'],0));set('analytics-pnl',money(a.realized_net_pnl));{const el=$('analytics-pnl');if(el)el.className='metric-value '+cls(a.realized_net_pnl);}
 set('analytics-pf',formatProfitFactor(a.profit_factor));set('analytics-expectancy',a.expectancy_per_trade===null||a.expectancy_per_trade===undefined?'—':money(a.expectancy_per_trade));
 const winValues=trades.map(t=>num(t.net_pnl)).filter(v=>v!==null&&v>0),lossValues=trades.map(t=>num(t.net_pnl)).filter(v=>v!==null&&v<0);
 const avgWin=winValues.length?winValues.reduce((x,y)=>x+y,0)/winValues.length:null,avgLoss=lossValues.length?lossValues.reduce((x,y)=>x+y,0)/lossValues.length:null;
 set('analytics-average-win-loss',(avgWin===null?'—':money(avgWin))+' / '+(avgLoss===null?'—':money(avgLoss)));
 const stamps=trades.flatMap(t=>[t.opened_at,t.closed_at]).filter(Boolean).map(x=>new Date(x)).filter(x=>!Number.isNaN(x.getTime())).sort((x,y)=>x-y);
 set('analytics-sample-window',stamps.length?'Sample window · '+time(stamps[0])+' to '+time(stamps[stamps.length-1])+' · '+trades.length+' strategy-attributed closed trades':'No timestamped strategy-attributed trades in this report.');
 if(total){const w=wins/total*100,l=losses/total*100,b=be/total*100;$('outcome-visual').innerHTML='<div class="donut" style="background:conic-gradient(#53c99a 0 '+w+'%,#e47c86 '+w+'% '+(w+l)+'%,#657c94 '+(w+l)+'% 100%)"><div class="donut-center"><b>'+total+'</b><small>TRADES</small></div></div>';$('outcome-legend').innerHTML='<span class="legend-item"><i style="background:#53c99a"></i>Wins '+wins+'</span><span class="legend-item"><i style="background:#e47c86"></i>Losses '+losses+'</span><span class="legend-item"><i style="background:#657c94"></i>Breakeven '+be+'</span>'}else{$('outcome-visual').innerHTML='<div class="empty-state">No attributed outcomes yet.</div>';$('outcome-legend').innerHTML=''}
 $('module-table').innerHTML=(a?.modules||[]).map(m=>'<tr><td>'+esc(m.module)+'</td><td>'+esc(m.samples)+'</td><td>'+esc(pct(m.win_rate))+'</td><td>'+esc(compact(m.average_score))+'</td></tr>').join('')||'<tr><td colspan="4" class="empty-cell">No module attribution data.</td></tr>';
 $('analytics-trades-table').innerHTML=trades.slice().reverse().map(t=>'<tr><td>'+esc(t.symbol)+'</td><td>'+esc(t.side)+'</td><td>'+esc(t.outcome)+'</td><td class="'+cls(t.net_pnl)+'">'+esc(money(t.net_pnl))+'</td><td>'+esc(t.exit_reason)+'</td><td>'+esc(t.trade_class)+'</td></tr>').join('')||'<tr><td colspan="6" class="empty-cell">No attributed strategy trades.</td></tr>';
}
function renderExcursionAnalytics(v){
 markSnapshot('excursions','snapshot-excursions-freshness',null,'MFE / MAE / realised R');
 const fmtR=x=>x===null||x===undefined?'—':Number(x).toFixed(2)+'R';
 set('excursion-sample-count',(v?.measured_closed_trade_count??0)+' measured / '+(v?.closed_trade_count??0)+' closed');
 set('excursion-mfe',fmtR(v?.average_mfe_r));set('excursion-mae',fmtR(v?.average_mae_r));
 set('excursion-realised',fmtR(v?.average_realised_r));set('excursion-giveback',fmtR(v?.average_profit_given_back_r));
 const buckets=v?.time_in_r_buckets_seconds||{};
 const labels={'BELOW_MINUS_1R':'< -1R','MINUS_1_TO_0R':'-1 to 0R','0_TO_1R':'0 to 1R','1_TO_2R':'1 to 2R','2_TO_3R':'2 to 3R','3_TO_5R':'3 to 5R','5R_PLUS':'5R+'};
 const bucketText=Object.entries(buckets).map(([k,seconds])=>(labels[k]||k)+' '+Math.round(Number(seconds)/60)+'m').join(' · ');
 set('excursion-buckets',bucketText||'No time-in-R observations yet.');
 const rows=(v?.trades||[]).slice().reverse();
 $('excursion-trades-table').innerHTML=rows.map(t=>{
  const time=Object.entries(t.time_in_r_buckets||{}).map(([k,s])=>(labels[k]||k)+' '+Math.round(Number(s)/60)+'m').join(' · ')||'—';
  return '<tr><td>'+esc(t.symbol)+'</td><td>'+esc(t.status)+(t.measured?'':' · UNMEASURED')+'</td><td>'+esc(fmtR(t.mfe_r))+'</td><td>'+esc(fmtR(t.mae_r))+'</td><td>'+esc(fmtR(t.realised_r))+'</td><td>'+esc(fmtR(t.profit_given_back_r))+'</td><td>'+esc(time)+'</td></tr>';
 }).join('')||'<tr><td colspan="7" class="empty-cell">No excursion samples yet.</td></tr>';
}
function renderSystem(h,f,s,startup){
 state.health=h||{};state.fyers=f||{};state.scanner=s||{};
 const workers=h?.workers||{},workerScanner=workers.research_scanner||{},guardian=workers.paper_guardian||{};
 set('system-app',first(h,['status'],'UNKNOWN'));set('system-fyers',f?.connected?'CONNECTED':first(f,['connection_state'],'NOT CONNECTED'));set('system-scanner',first(workerScanner,['status'],'UNKNOWN'));set('system-guardian',first(guardian,['status'],'UNKNOWN'));
 set('fyers-state',first(f,['connection_state'],'UNKNOWN'));
 const fyersRows=[['Provider',first(f,['provider'],'FYERS')],['Data access',first(f,['data_access'],'READ ONLY')],['Credentials configured',f?.credentials_configured?'Yes':'No'],['SDK installed',f?.sdk_installed?'Yes':'No'],['Authentication',first(f,['connection_state'],'UNKNOWN')],['Last authentication issue',first(f,['last_error'],'None reported')],['Connected at',time(f?.connected_at)],['Token expiry',time(f?.token_expires_at)],['Token storage',first(f,['token_storage'],'UNKNOWN')],['Live orders',f?.live_orders_enabled?'Enabled':'Disabled']];
 $('fyers-details').innerHTML=fyersRows.map(([k,v])=>'<div class="detail-row"><span>'+esc(k)+'</span><b>'+esc(v)+'</b></div>').join('');
 const socket=workers.fyers_read_only_socket||{},restWorker=workers.fyers_rest_executor||workers.fyers_rest_worker||{};
 const workerRows=[['Research scanner',workerScanner,'worker_alive'],['Paper guardian',guardian,'worker_alive'],['FYERS WebSocket',socket,'connected'],['REST executor',restWorker,'worker_alive']];
 const workerHost=$('worker-details');if(workerHost)workerHost.innerHTML=workerRows.map(([name,w,aliveKey])=>{const status=w?.status||'NOT REPORTED',alive=w?.[aliveKey]===true;const detail=[['STARTED',first(w,['started_at','worker_started_at'])],['HEARTBEAT',first(w,['last_heartbeat_at','heartbeat_at'])],['LAST SUCCESS',first(w,['last_success_at','last_completed_at','last_scan_at'])],['QUEUE',first(w,['queue_depth','queue_pending'])],['LAST ERROR',first(w,['last_error','last_exception'])]].filter(([,v])=>v!==null&&v!==undefined&&v!=='').map(([k,v])=>k+' '+(k==='LAST ERROR'?String(v):time(v))).join(' · ');return '<div class="health-item"><span>'+esc(name)+(detail?'<small class="table-sub">'+esc(detail)+'</small>':'<small class="table-sub">Lifecycle detail not reported by worker</small>')+'</span><span class="health-state '+(alive||status==='HEALTHY'?'':statusClass(status))+'"><i></i>'+esc(status)+(w?.worker_alive===false?' · NOT ALIVE':'')+'</span></div>';}).join('');
 state.startupAlignment=startup||state.startupAlignment||{};
 const sa=state.startupAlignment||{},saSocket=sa.socket||{},saHistory=sa.history||{},historyWorker=sa.history_worker||{};
 const startupRows=[
  ['Aligned startup',sa.status||'NOT REPORTED'],
  ['Scheduled 5-minute boundary',sa.boundary_at?time(sa.boundary_at):'—'],
  ['Socket start invocation',saSocket.status||'NOT REPORTED'],
  ['Socket start result',saSocket.start_result_status||'—'],
  ['Socket startup error',saSocket.start_invocation_error||'—'],
  ['History start invocation',saHistory.status||'NOT REPORTED'],
  ['History start result',saHistory.start_result_status||'—'],
  ['History worker current state',historyWorker.status||'NOT REPORTED'],
  ['History worker alive',historyWorker.worker_alive===true?'YES':historyWorker.worker_alive===false?'NO':'—'],
  ['History startup error',saHistory.start_invocation_error||historyWorker.worker_start_error||'—'],
  ['Scheduler error',sa.scheduler_error||'—']
 ];
 if(workerHost)workerHost.insertAdjacentHTML('beforeend','<div class="health-item"><span><b>Authenticated startup alignment</b><small class="table-sub">'+startupRows.map(([k,v])=>esc(k)+': '+esc(v)).join(' · ')+'</small></span><span class="health-state '+statusClass(sa.status||'UNKNOWN')+'"><i></i>'+esc(sa.status||'NOT REPORTED')+'</span></div>');
 const rest=state.dataFeedQuality?.fyers_rest_usage||{};
 set('system-rest-date','IST · '+String(rest.date_ist||'TODAY'));set('system-rest-total',rest.storage_status==='UNAVAILABLE'?'UNAVAILABLE':String(rest.rest_requests??'—'));set('system-rest-history',String(rest.history_requests??'—'));set('system-rest-quotes',String(rest.quotes_requests??'—'));set('system-rest-depth',String(rest.depth_requests??'—'));set('system-rest-note',rest.note||'Persisted daily REST totals · retries included · WebSocket traffic excluded. REST activity is isolated from socket reception.');
 const dot=$('sidebar-dot');dot.className='status-dot '+(f?.connected?'':'warn');set('sidebar-connection',f?.connected?'FYERS CONNECTED':'FYERS NOT CONNECTED');set('sidebar-connection-sub',f?.connected?'READ-ONLY AUTHORIZED · SOCKET STATUS SEPARATE':(first(f,['last_error'],'')?String(f.last_error).replaceAll('_',' '):first(f,['next_action'],'Connect to receive market data')));
}
function renderScanValidation(v){
 const badge=$('scan-validation-status'),grid=$('scan-validation-grid'),foot=$('scan-validation-foot');
 if(!badge||!grid||!foot)return;
 if(!v){badge.textContent='NOT RUN';grid.innerHTML='<div class="empty-cell">Validation details will appear after a completed scan.</div>';return;}
 const counts=v.counts||{};
 const indicatorChecks=v.indicator_checks||{};
 const rows=[
  ['Daily candle series',counts.daily_checked??0],
  ['Intraday candle series',counts.intraday_checked??0],
  ['Indicator comparisons',counts.indicator_checked??0],
  ...['ema20','atr14','vwap','adx14_15m'].map(key=>[key.toUpperCase()+' PASS / FAIL',String(indicatorChecks[key]?.pass??0)+' / '+String(indicatorChecks[key]?.fail??0)]),
  ['Daily data failures',counts.daily_failed??0],
  ['Intraday data failures',counts.intraday_failed??0],
  ['Stale intraday feeds',counts.intraday_stale??0],
  ['Ranked candidates / independently validated',String(counts.ranked_candidates??0)+' / '+String(counts.decision_validation_checked??0)],
  ['Decision validations not completed',String(counts.decision_validation_not_checked??0)],
  ['Signal arithmetic checks / failures',String(counts.decision_checked??0)+' / '+String(counts.decision_failed??0)],
  ['Failure samples',v.failure_count??0]
 ];
 grid.innerHTML=rows.map(([label,value])=>'<div class="regime-metric"><span>'+esc(label)+'</span><b>'+esc(value)+'</b></div>').join('');
 const status=String(v.status||'UNKNOWN').toUpperCase();
 badge.textContent=status;
 badge.classList.toggle('badge-green',status==='PASS');
 badge.classList.toggle('badge-amber',status==='DEGRADED');
 const samples=Array.isArray(v.failure_samples)?v.failure_samples.slice(0,3).map(x=>String(x.symbol||'')+' '+String(x.stage||'')+' '+String(x.details?.failure_reason||x.details?.[0]?.reason||'')).join(' | '):'';
 foot.textContent=(v.method||'Validation')+' · '+(v.checks_performed??0)+' checks · '+(v.failure_count??0)+' failures'+(samples?' · '+samples:'')+' · Research only; no entry authority.';
}
function renderMissedAudit(v){
 state.missedAudit=v||{};
 const status=String(v?.status||'NOT RUN').toUpperCase();
 const queued=['QUEUED','QUEUED_FOR_SAFE_WINDOW','QUEUED_UNTIL_MARKET_CLOSE'].includes(status);
 const configuredEquities=Number(state.dataFeedQuality?.equity_universe_size??state.dashboard?.data_quality?.equity_universe_size??0);
 const reportedTotal=Number(v?.symbols_total);
 const total=Number.isFinite(reportedTotal)&&reportedTotal>0?reportedTotal:configuredEquities;
 const done=Number(v?.symbols_done)||0;
 const setups=Array.isArray(v?.potential_setups)?v.potential_setups:[];
 const results=Array.isArray(v?.results)?v.results:[];
 const failures=Array.isArray(v?.failures)?v.failures:[];
 const bars=results.reduce((n,x)=>n+(Number(x.bars_evaluated)||0),0);
 const eligible=setups.filter(x=>x.classification==='CLOCK_ELIGIBLE_PATTERN_ONLY').length;
 const outside=setups.filter(x=>x.classification==='OUTSIDE_ENTRY_WINDOW').length;
 const runButton=$('run-missed-audit');if(runButton){const active=status==='RUNNING'||queued;const windowBlocked=v?.research_scheduler?.market_window?.missed_trade_audit_allowed===false;runButton.disabled=active||windowBlocked;runButton.textContent=active?'Audit running…':windowBlocked?'Research unavailable':'Run missed trade audit ↗';runButton.title=windowBlocked?'The research service is currently unavailable.':'';}
 set('missed-audit-status',status);
 const historyDone=Number(v?.history_symbols_done)||0,replayDone=Number(v?.replay_symbols_done)||done;
 const progressPct=status==='COMPLETE'||status==='PARTIAL'?100:Math.max(0,Math.min(100,Number(v?.progress_pct)||0));
 const phase=String(v?.stage||status).replaceAll('_',' ');
 set('missed-audit-progress',status==='RUNNING'?phase+' · '+(phase==='HISTORY FETCH'?historyDone:replayDone)+' / '+(phase==='HISTORY FETCH'?total:(v?.replay_symbols_total||total)):done+' / '+(total||'—'));
 set('missed-audit-count',setups.length);
 set('missed-audit-clock-eligible',eligible);
 set('missed-audit-outside-window',outside);
 set('missed-audit-bars',bars);
 set('missed-audit-failures',failures.length);
 set('missed-audit-progress-state',status);
 set('missed-audit-progress-label',phase==='WAITING FOR FYERS AUTH'?'Waiting for FYERS read-only authentication · no history requests dispatched':queued?'Queued · waiting for FYERS connection / replay worker':status==='RUNNING'?(phase==='HISTORY FETCH'?'Fetching daily and intraday history · '+historyDone+' / '+total+' symbols':phase==='POINT IN TIME REPLAY'?'Replaying validated history · '+replayDone+' / '+(v?.replay_symbols_total||total)+' symbols':phase):status==='COMPLETE'?'Replay completed':status==='PARTIAL'?'Replay completed with data gaps':status==='ERROR'?'Audit failed — inspect failure details':'Run the audit to begin replay');
 set('missed-audit-progress-detail',failures.length+' data failures · '+setups.length+' potential patterns');
 const fill=$('missed-audit-progress-fill');if(fill){fill.style.width=progressPct+'%';fill.classList.toggle('is-active',status==='RUNNING'||queued);fill.classList.toggle('is-complete',status==='COMPLETE'||status==='PARTIAL');fill.classList.toggle('is-error',status==='ERROR');}
 set('missed-audit-result-badge',setups.length+' POTENTIAL PATTERNS');
 const rows=setups.map(x=>'<tr><td><b>'+esc(x.symbol)+'</b></td><td>'+esc(x.side||'—')+'</td><td>'+esc(time(x.trigger_bar_close))+'</td><td>'+esc(x.score??'—')+'</td><td>'+esc(x.entry_reference??'—')+'</td><td>'+esc(x.stop_loss??'—')+'</td><td><span class="depth-pill warn">'+esc(x.classification||'UNVERIFIED')+'</span></td></tr>').join('');
 const table=$('missed-audit-table');if(table)table.innerHTML=rows||'<tr><td colspan="7" class="empty-cell">'+(status==='RUNNING'||queued?'No pattern confirmed yet; replay is waiting or running.':status==='NOT_RUN'?'No audit has run yet. Select “Run missed trade audit” to start the chronological replay.':status==='ERROR'?'Audit failed before completing the replay. Inspect the data coverage failure details below.':status==='PARTIAL'?'No potential patterns confirmed in the symbols that were successfully replayed. Review unavailable symbols below.':'Replay completed: no potential setup patterns met the current research rules.')+'</td></tr>';
 const bySymbol=new Map(results.map(x=>[x.symbol,x]));
 const coverage=[...results.map(x=>{const reasons=[...Object.entries(x.decision_reasons||{}),...Object.entries(x.skipped_reasons||{})].map(([k,n])=>k+' ('+n+')').join(' · ');const covered=Number(x.bars_evaluated||0)>0;return '<tr><td><b>'+esc(x.symbol)+'</b></td><td>'+esc(x.session_bars??0)+'</td><td>'+esc(x.bars_evaluated??0)+'</td><td>'+esc(x.potential_setup_count??0)+'</td><td><span class="depth-pill '+(covered?'good':'warn')+'">'+(covered?'REPLAYED':'NO BARS EVALUATED')+'</span></td><td>'+esc(reasons||'No rejection reason recorded')+'</td></tr>'})];
 for(const x of failures)coverage.push('<tr><td><b>'+esc(x.symbol||'—')+'</b></td><td>—</td><td>—</td><td>—</td><td><span class="depth-pill warn">UNAVAILABLE</span></td><td>'+esc(x.reason||'Data unavailable')+'</td></tr>');
 const cov=$('missed-audit-coverage');if(cov)cov.innerHTML=coverage.join('')||'<tr><td colspan="6" class="empty-cell">No instrument results yet.</td></tr>';
 const reconciliation=v?.scanner_reconciliation||{};
 const reconStatus=String(reconciliation.status||'NOT RUN').replaceAll('_',' ');
 set('missed-audit-scanner-status',reconStatus);
 const counts=Object.entries(reconciliation.counts_by_status||{}).map(([k,n])=>k.replaceAll('_',' ')+' '+n).join(' · ');
 set('missed-audit-scanner-summary',(reconciliation.scan_cycles_found??0)+' detailed scan cycles · '+(reconciliation.summary_only_cycles??0)+' older summary-only cycles · '+(reconciliation.records_found??0)+' journal records · '+(reconciliation.patterns_compared??0)+' patterns compared'+(counts?' · '+counts:'')+'. '+(reconciliation.note||''));
 const reconRows=setups.map(x=>{const r=x.scanner_reconciliation||{};return '<tr><td><b>'+esc(x.symbol)+'</b></td><td><span class="depth-pill '+(r.same_trigger_bar?'good':'warn')+'">'+esc(String(r.status||'NOT CHECKED').replaceAll('_',' '))+'</span></td><td>'+esc(r.scanner_status||'—')+'</td><td>'+esc(r.scanner_reason||'No scanner evidence')+'</td><td>'+esc(r.scan_completed_at?time(r.scan_completed_at):'—')+'</td></tr>';}).join('');
 const reconTable=$('missed-audit-scanner-table');if(reconTable)reconTable.innerHTML=reconRows||'<tr><td colspan="5" class="empty-cell">No potential patterns to reconcile.</td></tr>';
 const replayTotal=Number(v?.replay_symbols_total)||0;
 const auditCounts=status==='RUNNING'&&phase!=='HISTORY FETCH'
  ?replayDone+' of '+replayTotal+' eligible symbols replayed ('+historyDone+' of '+total+' history-checked)'
  :historyDone+' of '+total+' symbols history-checked'+(replayTotal?' · '+replayDone+' of '+replayTotal+' eligible symbols replayed':'');
 const foot=status==='NOT_RUN'?'Audit has not been started. No market data has been replayed.':queued?'Audit queued; waiting for the next permitted research window.':status==='RUNNING'?'Audit running; '+auditCounts+'.':status==='ERROR'?'Audit failed: '+(failures[0]?.reason||'startup or instrument-master error')+'.': 'Audit '+status.toLowerCase()+' '+(v?.completed_at?'at '+time(v.completed_at):'')+' · '+auditCounts+'. Historical regime, breadth, spread/depth, ranking and portfolio risk are not reconstructed. Potential patterns are not confirmed missed paper trades. Journal persisted: '+(v?.journal_persisted?'YES':'NO')+'. No execution authority.';
 set('missed-audit-foot',foot);
}
async function refreshMissedAudit(){
 try{renderMissedAudit(await api('/api/strategy/scan/missed-audit/status',{},10000));}
 catch(error){set('missed-audit-status','STATUS UNAVAILABLE');}
}
const missedAuditButton=$('run-missed-audit');
if(missedAuditButton)missedAuditButton.addEventListener('click',async()=>{
 missedAuditButton.disabled=true;missedAuditButton.classList.add('spinning');
 try{
  const result=await api('/api/strategy/scan/missed-audit',{method:'POST'},12000);
  renderMissedAudit(result);toast(result.message||'Missed trade audit request processed.');
 }catch(error){toast('Could not start missed trade audit: '+error.message);}
 finally{try{await refreshMissedAudit();}catch(_error){}const active=['QUEUED','RUNNING','QUEUED_FOR_SAFE_WINDOW','QUEUED_UNTIL_MARKET_CLOSE'].includes(String(state.missedAudit?.status||'').toUpperCase());const blocked=state.missedAudit?.research_scheduler?.market_window?.missed_trade_audit_allowed===false;missedAuditButton.disabled=active||blocked;missedAuditButton.classList.toggle('spinning',active);}
});
function renderScanner(s){
 const serverScanAt=Date.parse(s?.last_scan_at||'')||0;
 const manualResult=state.scanResult;
 const manualAt=Number(state.scanResultAt||0);
 if(manualResult&&manualAt>serverScanAt){
  s={...s,
   last_status:manualResult.status||s?.last_status,
   last_signals:Array.isArray(manualResult.signals)?manualResult.signals:s?.last_signals,
   last_universe_ranked:manualResult.universe_ranked??s?.last_universe_ranked,
   last_scan_coverage:manualResult.scan_coverage||s?.last_scan_coverage,
   last_scan_validation:manualResult.scan_validation||s?.last_scan_validation,
   last_scan_performance:manualResult.scan_performance||s?.last_scan_performance,
   last_symbol_scan_timings:manualResult.symbol_scan_timings||s?.last_symbol_scan_timings,
   last_scan_diagnostics:manualResult.symbol_diagnostics||s?.last_scan_diagnostics,
   last_scan_cycle_id:manualResult.cycle_id||'MANUAL',
   last_scan_diagnostic_source:'MANUAL RESEARCH RESULT',
   last_scan_diagnostic_received_at:new Date(manualAt).toISOString()
  };
 }else if(manualResult&&serverScanAt>=manualAt){
  state.scanResult=null;state.scanResultAt=0;
 }
 markSnapshot('scanner','snapshot-scanner-freshness',s?.last_scan_at||s?.last_scan_diagnostic_received_at||null,s?.last_scan_cycle_id?'CYCLE '+s.last_scan_cycle_id:'scanner status');
 state.scanner=s||{};
 set('scanner-status',first(s,['last_status','status'],'UNKNOWN'));
 set('scanner-last',time(first(s,['last_scan_at','last_heartbeat_at'])));
 set('scanner-candidates',first(s,['last_universe_ranked','last_candidate_count','candidate_count'],'—'));
 const opened=Number(s?.last_paper_entries_opened||0);
 const rejected=Number(s?.last_paper_entries_rejected||0);
 const paperStatus=$('scanner-paper-execution');
 const paperDetail=$('scanner-paper-execution-detail');
 if(paperStatus) paperStatus.textContent='PAPER EXPERIMENT';
 if(paperDetail){
  const lastScan=String(s?.last_status||s?.status||'').toUpperCase();
  if(/SCANNING|RUNNING/.test(lastScan)) paperDetail.textContent='Candidate evaluation · local simulation only · live orders disabled';
  else if(s?.last_scan_at) paperDetail.textContent=opened+' simulated opens · '+rejected+' blocked in last cycle · evidence pending';
  else paperDetail.textContent='Uncalibrated research mode · local paper only · live orders disabled';
 }
 const status=String(s?.last_status||s?.status||'UNKNOWN').toUpperCase();
 renderScanProgress(s?.scan_progress||null,status,s?.last_reason||s?.last_scan_error_detail||'');
 const explicitDetail=s?.last_scan_error_detail||s?.last_reason;
 const outcomes=Array.isArray(s?.signals)?s.signals:(Array.isArray(s?.last_signals)?s.last_signals:[]);
 const signalCount=outcomes.filter(x=>String(x.status||'').toUpperCase()==='SIGNAL').length;
 const watchCount=outcomes.filter(x=>String(x.status||'').toUpperCase()==='WATCHLIST_ONLY').length;
 const coverage=s?.last_scan_coverage||{};
 const ranked=Number(coverage.ranked_candidates??s?.last_universe_ranked??0)||0;
 let detail=explicitDetail;
 if(!detail&&(status==='RESEARCH_ONLY'||status==='OBSERVE_ONLY'||status==='COMPLETE'||status==='PAPER_ENTRIES_BLOCKED')){
  detail='Scan completed: '+outcomes.length+' symbol outcomes; '+ranked+' ranked candidates; '+signalCount+' signals and '+watchCount+' watchlist-only setups. ';
  detail+=ranked===0?'No symbols reached ranking; inspect the research rationale and data coverage.':
   signalCount||watchCount?'Review the research decisions below.':'No qualifying setup trigger was found among ranked candidates.';

 }
 if(!detail)detail=status==='SCANNING'?'The automatic scanner is evaluating market data and candidate setups.':'No scan diagnostic has been reported yet.';
 const readiness=s?.data_readiness||{};
 renderScannerDeepDiagnostics(s);
  renderScannerFailure(s?.last_scan_error||null);
 const readinessText=readiness.status?('Scanner startup: '+readiness.status+' — '+(readiness.reason||'')+' · entry eligibility is checked separately for each candidate'):'';
 const coverageText=Number(coverage.requested)>0
  ?('Coverage: '+(coverage.daily_validated??0)+'/'+coverage.requested+' daily validated · '+(coverage.intraday_checked??0)+' intraday checked · '+(coverage.candidate_pool??0)+' candidates · '+(coverage.ranked_candidates??0)+' ranked · '+(coverage.final_symbol_outcomes??outcomes.length)+' outcomes · '+(coverage.skipped_symbols??0)+' skipped'+(coverage.diagnostic_rows_synthesized?' · '+coverage.diagnostic_rows_synthesized+' diagnostic rows reconstructed':''))
  :'Coverage: awaiting a completed symbol-level scan';
 if(Number(coverage.research_only_quote_assumptions)>0)
  detail+=' '+coverage.research_only_quote_assumptions+' research-only evaluations used a conservative maximum-spread assumption; they cannot authorize entries.';
 const diagnostic=$('scanner-diagnostic');
 if(diagnostic){
  diagnostic.textContent=[String(detail),coverageText,readinessText].filter(Boolean).join(' · ');
  diagnostic.classList.toggle('is-blocked',status==='BLOCKED');
  diagnostic.classList.toggle('is-scanning',status==='SCANNING');
 }


 renderScanResult({status:s?.status||s?.last_status||'AWAITING SCAN',
  signals:Array.isArray(s?.signals)?s.signals:(Array.isArray(s?.last_signals)?s.last_signals:[]),
  reason:s?.reason||s?.last_reason||'No research decisions yet.',
  last_universe_ranked:s?.universe_ranked??s?.last_universe_ranked,
  last_watchlist_only_count:s?.watchlist_only_count??s?.last_watchlist_only_count,
  symbol_scan_timings:s?.symbol_scan_timings||s?.last_symbol_scan_timings});
}

function renderScannerFailure(error){
 const panel=$("scanner-error-panel");
 if(!panel)return;
 const visible=Boolean(error&&typeof error==="object");
 panel.hidden=!visible;
 if(!visible)return;
 const put=(id,value)=>{const node=$(id);if(node)node.textContent=String(value??"—");};
 put("scanner-error-stage",error.stage||"UNKNOWN");
 put("scanner-error-type",error.exception_type||"Unknown exception");
 put("scanner-error-time",error.timestamp||"—");
 put("scanner-error-message",error.message||"(no exception message)");
 put("scanner-error-traceback",error.traceback||"Traceback was not captured.");
}
function renderScannerDeepDiagnostics(s){
 const readiness=s?.data_readiness||{},coverage=s?.scan_coverage||s?.last_scan_coverage||{};
 const validation=s?.scan_validation||s?.last_scan_validation||{},preload=s?.history_preload||readiness.history_preload||{};
 const diagnostics=s?.symbol_diagnostics||s?.last_scan_diagnostics||{};
 const openedSymbols=new Set(s?.last_paper_opened_symbols||[]),rejectedSymbols=new Set(s?.last_paper_rejected_symbols||[]);
 const auditPriority=d=>{
  const o=d?.outcome||{},p=d?.paper_entry||{};
  const status=String(o.status||"").toUpperCase(),paper=String(p.status||"").toUpperCase();
  if(status==="SIGNAL"||paper==="OPENED"||o.paper_entry_opened||o.entry_opened||o.execution_status==="OPENED")return 0;
  if(paper==="REJECTED"||paper==="NOT_ATTEMPTED"||o.paper_entry_rejected||o.execution_status==="REJECTED")return 1;
  if(status==="NO_SIGNAL"||status==="NO SIGNAL")return 2;
  if(status==="SKIPPED")return 3;
  return 4;
 };
 const rows=Object.values(diagnostics).filter(x=>x&&typeof x==="object").sort((a,b)=>auditPriority(a)-auditPriority(b)||String(a.symbol||"").localeCompare(String(b.symbol||"")));
 const stageNames=[
  ["daily_history","Daily history validation"],["daily_prefilter","Daily context calculation"],
  ["intraday_history","Intraday feed and quote validation"],["candidate_eligibility","Candidate eligibility"],
  ["volume_verification","Session volume verification"],["rvol","Time-of-day RVOL"],
  ["final_ranking","Final candidate ranking"],["independent_validation","Independent data and indicator validation"],
  ["strategy_evaluation","Strategy evaluation execution"],["setup_window","Setup window availability"],
  ["impulse","Directional impulse"],["pullback","Pullback retracement"],
  ["trigger_confirmation","Trigger confirmation"],["score_validation","Minimum score validation"],
  ["stop_and_runway","Structural stop and runway"],["strategy_setup","Final strategy setup"]
 ];
 const outcome=d=>d?.outcome||{};
 const setupOf=d=>outcome(d).setup_diagnostics||d?.stages?.strategy_setup?.setup_diagnostics||d?.stages?.final_outcome?.setup_diagnostics||{};
 // Backend stage records are authoritative; do not reconstruct stage outcomes in JavaScript.
 const matrixStages=[
  ["daily_history","Daily history validation"],["daily_prefilter","Daily context calculation"],
  ["intraday_history","Intraday feed and quote validation"],["candidate_eligibility","Candidate eligibility"],
  ["volume_verification","Session volume verification"],["rvol","Time-of-day RVOL"],
  ["final_ranking","Final candidate ranking"],["independent_validation","Independent data and indicator validation"],
  ["strategy_evaluation","Strategy evaluation execution"],["setup_window","Setup window availability"],
  ["impulse","Directional impulse"],["pullback","Pullback retracement"],
  ["trigger_confirmation","Trigger confirmation"],["score_validation","Minimum score validation"],
  ["stop_and_runway","Structural stop and runway"],["strategy_setup","Final strategy setup"]
 ];
 const matrixHead=$("scanner-stage-matrix-head");
 if(matrixHead)matrixHead.innerHTML='<th>SYMBOL</th><th>STAGES PASSED</th>'+matrixStages.map(([,label])=>'<th>'+esc(label.toUpperCase())+'</th>').join('');
 const matrixResult=(d,key)=>d?.stages?.[key]||null;
 const matrixRows=rows.map(d=>{
  let stopped=false,passed=0;
  const cells=matrixStages.map(([key])=>{
   if(stopped)return "<td></td>";
   const stage=matrixResult(d,key),raw=String(stage?.status||"").toUpperCase();
   if(!stage||["NOT_REACHED","NOT RECORDED",""].includes(raw)){stopped=true;return "<td></td>";}
   const ok=["PASSED","PASS","SELECTED","VERIFIED","RANKED"].includes(raw);
   const failed=["FAILED","FAIL","REJECTED","BLOCKED","ERROR","UNAVAILABLE","NOT_SELECTED","NOT_RANKED"].includes(raw);
   if(!ok&&!failed){stopped=true;return "<td></td>";}
   if(ok)passed++;else stopped=true;
   const reason=stage.reason||stage.failure_reason||"";
   return '<td><span class="scanner-stage-pill '+(ok?"pass":"fail")+'"'+(reason?' title="'+esc(reason)+'"':"")+'>'+(ok?"PASSED":"FAILED")+'</span>'+
    (!ok&&reason?'<small class="scanner-stage-reason">'+esc(reason)+'</small>':"")+'</td>';
  });
  return {d,passed,cells};
 }).sort((a,b)=>b.passed-a.passed||String(a.d.symbol||"").localeCompare(String(b.d.symbol||"")));
 const matrixBody=$("scanner-stage-matrix");
 if(matrixBody)matrixBody.innerHTML=matrixRows.map(({d,passed,cells})=>
  '<tr><td class="scanner-stage-symbol"><b>'+esc(d.symbol||"—")+'</b></td><td class="scanner-stage-count">'+passed+' / '+matrixStages.length+'</td>'+cells.join("")+'</tr>'
 ).join("")||'<tr><td colspan="'+(matrixStages.length+2)+'" class="empty-cell">No per-symbol stage diagnostics returned for this scan.</td></tr>';
 const matrixCount=$("scanner-stage-matrix-count");
 if(matrixCount)matrixCount.textContent=matrixRows.length+" SYMBOLS · SORTED BY STAGES PASSED";
 const human=v=>String(v??"Not recorded").replaceAll("_"," ").replace(/\s+/g," ").trim();
 const scalar=v=>{
  if(v===undefined||v===null||v==="")return "Not recorded";
  if(typeof v==="boolean")return v?"Yes":"No";
  if(Array.isArray(v))return v.length?v.map(x=>typeof x==="object"?Object.entries(x||{}).map(([k,val])=>human(k)+": "+scalar(val)).join(", "):scalar(x)).join("; "):"None";
  if(typeof v==="object")return Object.entries(v).map(([k,val])=>human(k)+": "+scalar(val)).join("; ");
  if(typeof v==="number"&&v>1000000000&&v<100000000000)return new Date(v*1000).toLocaleString("en-IN",{timeZone:"Asia/Kolkata"});
  if(typeof v==="string"&&/^\d{10}$/.test(v))return new Date(Number(v)*1000).toLocaleString("en-IN",{timeZone:"Asia/Kolkata"});
  return String(v);
 };
 const fact=(label,value)=>'<div class="ledger-fact"><span>'+esc(label)+'</span><b>'+esc(scalar(value))+'</b></div>';
 const facts=(items)=>items.filter(x=>x&&x.length>1&&x[1]!==undefined&&x[1]!==null&&x[1]!=="").map(x=>fact(x[0],x[1])).join("");
 const section=(heading,content)=>content?'<section class="ledger-detail-section"><h4>'+esc(heading)+'</h4>'+content+'</section>':"";
 const reasonText=(d)=>{
  const o=outcome(d),setup=setupOf(d),paper=d?.paper_entry||{};
  if(String(paper.status||"").toUpperCase()==="OPENED")return "Paper entry opened; all recorded entry checks passed.";
  const code=(["REJECTED","NOT_ATTEMPTED"].includes(String(paper.status||"").toUpperCase())?paper.reason:null)||o.reason||setup.failure_reason||d?.stages?.final_outcome?.reason||d?.validation_failures?.[0]?.details?.[0]?.reason;
  if(!code)return "No qualifying setup was produced.";
  if(code==="INSUFFICIENT_SAME_SESSION_SETUP_BARS"){
   const b=setup.input_bars||{},have=b.same_session_5m_available,need=b.same_session_5m_required;
   return have!==undefined&&need!==undefined?"Only "+have+" of "+need+" required completed same-session 5-minute candles were available.":"Not enough completed same-session 5-minute candles.";
  }
  if(String(code).startsWith("FRESH_SYMBOL_QUOTE_REQUIRED:"))return "The latest symbol quote was missing, invalid or stale: "+String(code).split(":").slice(1).join(":").replaceAll("_"," ")+".";
  if(String(code).startsWith("ENTRY_AUTHORITY_BLOCKED:"))return "The central paper-entry authority blocked the trade: "+String(code).split(":").slice(1).join(", ").replaceAll("_"," ")+".";
  if(String(code).startsWith("ADX_BELOW_")){
   const adx=setup.indicator_values?.adx14_15m;
   const minimumAdx=setup.thresholds?.minimum_adx_15m??18;
   return adx!==undefined&&adx!==null?"15-minute ADX was "+adx+"; the strategy minimum is "+minimumAdx+".":"15-minute ADX was below the strategy minimum of "+minimumAdx+".";
  }
  const map={
   PRICE_OUTSIDE_CONFIGURED_UNIVERSE_RANGE:"The observed price was outside the configured universe price range.",
   ONE_ENTRY_PER_SYMBOL_PER_DAY:"A paper entry for this symbol has already been recorded today.",
   VALID_TWO_SIDED_SYMBOL_QUOTE_REQUIRED:"A valid positive bid and ask were not available.",
   SYMBOL_SPREAD_ABOVE_PAPER_LIMIT:"The live bid/ask spread exceeded the paper-entry limit.",
   STALE_SIGNAL_TRIGGER_BAR_NOT_LAST_COMPLETED_CANDLE:"The signal trigger was no longer the latest completed 5-minute candle.",
   SYMBOL_ALREADY_HAS_OPEN_POSITION:"This symbol already has an open paper position.",
   AUTOMATIC_PAPER_MODE_NOT_CONFIRMED:"Automatic paper mode was not confirmed by the entry authority.",
   MAX_OPEN_POSITIONS_REACHED_BEFORE_PAPER_ENTRY_CHECK:"The portfolio position limit was reached before this signal could be checked.",
   NET_REWARD_RISK_BELOW_PHASE_1_MINIMUM:"Estimated costs reduced reward-to-risk below the required minimum.",
   COST_INCLUSIVE_RISK_SIZING_RETURNED_ZERO:"Risk-based position sizing returned zero shares.",
   PAPER_CAPITAL_NOT_CONFIGURED:"Paper starting capital is not configured.",
   AVERAGE_DAILY_RANGE_BELOW_VOLATILITY_FLOOR:"Average daily range was below the required volatility floor.",
   NO_VALID_IMPULSE_PULLBACK_TRIGGER:"No valid impulse, pullback and trigger combination was found.",
   TRIGGER_SCORE_BELOW_MINIMUM:"A valid trigger was not strong enough to meet the minimum setup score.",
   GAP_IN_SESSION_SETUP_CANDLES:"The same-session 5-minute candles contained a timestamp gap.",
   CROSS_SESSION_SETUP_WINDOW:"The setup candles crossed an exchange-session boundary.",
   NO_CURRENT_SESSION_CANDLES:"No eligible completed current-session candles were available."
  };
  return map[code]||human(code)+".";
 };
 const stageSummary=d=>{
  const setup=setupOf(d),failed=setup.failed_stage,paper=d?.paper_entry||{};
  if(["REJECTED","NOT_ATTEMPTED"].includes(String(paper.status||"").toUpperCase()))return human(paper.failed_stage||"PAPER_ENTRY");
  if(failed)return human(failed);
  const stages=d.stages||{};
  for(const [key,label] of stageNames.slice().reverse()){
   const r=stages[key],status=String(r?.status||"").toUpperCase();
   if(r&&["FAILED","REJECTED","BLOCKED","ERROR","UNAVAILABLE","NOT_SELECTED","NOT_RANKED"].includes(status))return label;
  }
  return stages.final_outcome?.status? "Strategy setup":"No stage detail";
 };
 const decision=d=>{
  const o=outcome(d),symbol=d.symbol||"—";
  if(openedSymbols.has(symbol)||d?.paper_entry?.status==="OPENED"||o.paper_entry_opened||o.entry_opened||o.execution_status==="OPENED")return "PAPER OPENED";
  if(d?.paper_entry?.status==="NOT_ATTEMPTED")return "NOT ATTEMPTED";
  if(rejectedSymbols.has(symbol)||d?.paper_entry?.status==="REJECTED"||o.paper_entry_rejected||o.execution_status==="REJECTED")return "ENTRY REJECTED";
  if(String(o.status||"").toUpperCase()==="SIGNAL")return (o.execution_blockers||[]).length?"SIGNAL BLOCKED":"SIGNAL";
  return human(o.status||"NO SIGNAL").toUpperCase();
 };
 const stageDetail=(key,stage)=>{
  if(!stage)return "";
  const common=[["Result",stage.status],["Reason",stage.reason]];
  const byKey={
   daily_history:[["Daily candles",stage.candle_count],["Latest daily candle",stage.latest_timestamp]],
   daily_prefilter:[["Eligibility",stage.status],["Average daily turnover",stage.average_turnover],
    ["Turnover hard filter",stage.turnover_hard_floor_enabled===false?"Disabled":stage.minimum_average_turnover],
    ["Average daily range",stage.average_daily_range],["Average daily range %",stage.average_daily_range_pct],
    ["ADR hard filter",stage.volatility_filter_enabled===false?"Disabled":stage.volatility_floor_pct],
    ["Sector classification",stage.sector_classified===false?"Unclassified; still eligible":null],
    ["Reason",stage.reason]],
   intraday_history:[["5-minute candles",stage.five_minute_candles],["15-minute candles",stage.fifteen_minute_candles],["Latest 5-minute candle",stage.latest_five_minute_timestamp],["Latest 15-minute candle",stage.latest_fifteen_minute_timestamp],["Observed price",stage.research_price],["Price validity",stage.price_valid===true?"Valid positive price":stage.price_valid===false?"Invalid price":null],
    ["Spread",stage.spread_pct==null?null:stage.spread_pct+"%"],["Maximum spread",stage.spread_limit_pct==null?null:stage.spread_limit_pct+"%"],
    ["Opening gap",stage.opening_gap_pct==null?null:stage.opening_gap_pct+"%"],["Maximum opening gap",stage.opening_gap_limit_pct==null?null:stage.opening_gap_limit_pct+"%"],
    ["Price validity check",stage.price_valid===true?"PASS":stage.price_valid===false?"FAIL":null],["Spread check",stage.spread_status],["Opening gap check",stage.opening_gap_status],["Feed sync",stage.feed_sync?.reason]],
   candidate_eligibility:[["Liquidity score",stage.liquidity_score],["ADR score",stage.adr_score],["Observed price",stage.price],["Sector",stage.sector],["Reason",stage.reason]],
   independent_validation:[["Validation result",stage.status],["Validation details",stage.details],["Reason",stage.reason]],
   strategy_evaluation:[["Evaluation result",stage.result_status],["Execution explanation",stage.outcome_explanation],["Reason",stage.reason]],
   setup_window:[["Windows tested",stage.windows_tested],["Reason",stage.reason]],
   impulse:[["Directional impulses",stage.directional_impulses],["Reason",stage.reason]],
   pullback:[["Pullbacks in configured range",stage.pullbacks_in_range],["Reason",stage.reason]],
   trigger_confirmation:[["Directional trigger bars",stage.directional_trigger_bars],["Valid triggers",stage.valid_triggers],["Failed checks",stage.failed_checks],["Reason",stage.reason]],
   score_validation:[["Scores meeting minimum",stage.score_passes],["Reason",stage.reason]],
   stop_and_runway:[["Runway checks passed",stage.runway_passes],["Stop-distance failures",stage.stop_distance_failures],["Runway failures",stage.runway_failures],["Reason",stage.reason]],
   volume_verification:[["Selected for check",stage.checked],["Volume status",stage.status],["Unverified candle times",stage.unverified_timestamps],["Volume evidence",stage.five_minute_volume_diagnostics],["Reason",stage.reason]],
   rvol:[["Relative volume",stage.value],["Volume diagnostics",stage.diagnostics],["Reason",stage.reason]],
   final_ranking:[["Ranking status",stage.status],["Rank",stage.rank],["Composite score",stage.composite_score]],
   strategy_setup:[["Decision",stage.status],["Failed setup stage",stage.failed_stage],["Setup diagnostics",stage.setup_diagnostics],["Reason",stage.reason]]
  };
  const details=facts(byKey[key]||common);
  const status=human(stage.status||"NOT RECORDED");
  return '<div class="ledger-stage-detail-row"><b>'+esc(stageNames.find(x=>x[0]===key)?.[1]||human(key))+'</b><span>'+esc(status)+'</span>'+ (details?'<div class="ledger-stage-facts">'+details+'</div>':"")+'</div>';
 };
 const setupDetails=d=>{
  const setup=setupOf(d),bars=setup.input_bars||{},ind=setup.indicator_values||{},thresholds=setup.thresholds||{};
  const counters=[
   ["Windows examined",setup.windows_tested],["Directional impulses",setup.directional_impulses],
   ["Pullbacks in 25–60% range",setup.pullbacks_in_range],["Directional trigger candles",setup.directional_trigger_bars],
   ["Valid triggers",setup.valid_triggers],["Scores meeting minimum",setup.score_passes],
   ["Runway checks passed",setup.runway_passes],["Stop-distance failures",setup.stop_distance_failures],
   ["Runway failures",setup.runway_failures],["Other level failures",setup.level_validation_failures]
  ];
  const countValue=(available,required)=>available===undefined&&required===undefined?null:
   (available===undefined?"Not recorded":available)+(required===undefined?"":" / required "+required);
  const inputFacts=[
   ["Historical 5-minute candles",countValue(bars.historical_5m_available,bars.historical_5m_required)],
   ["Historical 15-minute candles",countValue(bars.historical_15m_available,bars.historical_15m_required)],
   ["Today's completed 5-minute candles",countValue(bars.same_session_5m_available,bars.same_session_5m_required)],
   ["First same-session candle",bars.first_same_session_timestamp],["Latest same-session candle",bars.latest_same_session_timestamp],
   ["Invalid candle timestamps",bars.invalid_timestamp_count],["Timestamps in order",bars.timestamps_in_order],
   ["No duplicate timestamps",bars.timestamps_unique],["Single exchange session",bars.single_exchange_session],
   ["Continuous 5-minute sequence",bars.five_minute_sequence_contiguous],["Timestamp gaps",bars.same_session_timestamp_gaps]
  ];
  const indicatorFacts=[
   ["EMA 20 · 5m",ind.ema20_5m],["ATR 14 · 5m",ind.atr14_5m],["VWAP · 5m",ind.vwap_5m],
   ["Relative volume 20 · 5m",ind.relative_volume20_5m],["Time-of-day RVOL",ind.time_of_day_rvol],["ADX 14 · 15m",ind.adx14_15m]
  ];
  const thresholdFacts=[
   ["Minimum ADX",thresholds.minimum_adx_15m],["Minimum setup score",thresholds.minimum_setup_score],
   ["Pullback range",thresholds.pullback_retracement_minimum!==undefined?thresholds.pullback_retracement_minimum+" to "+thresholds.pullback_retracement_maximum:null],
   ["Minimum runway",thresholds.minimum_runway_r]
  ];
  const windowRows=(setup.window_records||[]).map((w,i)=>{
   const pull=w.pullback_candles||[],trigger=w.trigger_candle||{};
   const pullHigh=pull.map(x=>Number(x.high)).filter(Number.isFinite),pullLow=pull.map(x=>Number(x.low)).filter(Number.isFinite);
   const structure=facts([
    ["Impulse open / close",w.impulse_open+" / "+w.impulse_close],["Impulse high / low",w.impulse_high+" / "+w.impulse_low],
    ["Pullback high / low",pullHigh.length?Math.max(...pullHigh)+" / "+Math.min(...pullLow):null],
    ["Trigger OHLC",["open","high","low","close"].map(k=>trigger[k]??"—").join(" / ")],
    ["Trigger volume",trigger.volume],["Trigger timestamp",w.trigger_candle_timestamp]
   ]);
   const attempts=(w.attempts||[]).map(at=>{
    const checks=at.trigger_evaluation?.failed_checks||[];
    const attemptFacts=facts([
     ["Side",at.side],["Retracement",at.retracement],["Pullback within 25–60%",at.pullback_in_25_60_band],
     ["Trigger direction matches",at.trigger_candle_direction_match],["Trigger checks",at.trigger_evaluation?.checks],
     ["Trigger measurements",at.trigger_evaluation?{
      body_fraction:at.trigger_evaluation.body_fraction,close_location_fraction:at.trigger_evaluation.close_location_fraction,
      vwap:at.trigger_evaluation.vwap,atr14:at.trigger_evaluation.atr14,
      vwap_distance:at.trigger_evaluation.vwap_distance,vwap_distance_limit:at.trigger_evaluation.vwap_distance_limit
     }:null],
     ["Failed trigger checks",checks],["Score",at.score],["Minimum score",at.minimum_score],
     ["Score components",at.module_scores],["Rejected at",at.rejection_stage],["Rejection reason",at.rejection_reason],
     ["Risk inputs",at.risk_inputs],["Risk result",at.risk_result],["Decision",at.decision]
    ]);
    return '<details class="ledger-attempt-details"><summary>'+esc(human(at.side||"Setup attempt"))+' attempt · '+esc(at.rejection_reason?human(at.rejection_reason):at.decision==="SIGNAL"?"Passed":"Inspect checks")+'</summary>'+attemptFacts+'</details>';
   }).join("");
   return '<div class="ledger-window-row"><b>Window '+(i+1)+': '+w.impulse_bars+' impulse + '+w.pullback_bars+' pullback candles</b><span>'+esc(human(w.impulse_direction))+'</span>'+structure+attempts+'</div>';
  }).join("");
  let html="";
  html+=section("Setup inputs",facts(inputFacts));
  html+=section("Indicator readings",facts(indicatorFacts));
  html+=section("Strategy requirements",facts(thresholdFacts));
  html+=section("Setup evaluation counts",facts(counters));
  html+=section("All setup windows and trigger attempts",windowRows);
  if(setup.failed_stage||setup.failure_reason)html+=section("First failed setup check",facts([["Failed at",setup.failed_stage],["Reason",setup.failure_reason]]));
  return html;
 };
 const validationDetails=d=>{
  const failures=d.validation_failures||[];
  const outcomeValidation=outcome(d).validation;
  const parts=[];
  if(outcomeValidation)parts.push(facts([
   ["Independent validation",outcomeValidation.status],["Validation method",outcomeValidation.method],
   ["Indicator checks",outcomeValidation.indicators],["Independent decision checks",outcomeValidation.decision],
   ["Validation summary",outcomeValidation.reason]
  ]));
  for(const f of failures){
   const detail=Array.isArray(f.details)?f.details.map(x=>typeof x==="object"&&x!==null?
    facts(Object.entries(x).filter(([k,v])=>!["candles","rows","raw"].includes(k)).map(([k,v])=>[human(k),v])):
    fact("Finding",x)).join(""):facts([["Details",f.details]]);
   parts.push('<div class="ledger-validation-row"><b>'+esc(human(f.stage||"Validation"))+'</b>'+detail+'</div>');
  }
  return parts.filter(Boolean).join("")||fact("Independent verification","Not recorded for this outcome; engine decision is not independently confirmed.");
 };
 const evidence=d=>{
  const o=outcome(d),stages=d.stages||{},setup=setupOf(d),paper=d.paper_entry||{};
  const pipeline=stageNames.filter(([key])=>key!=="final_outcome").map(([key])=>stageDetail(key,stages[key])).filter(Boolean).join("");
  const decisionFacts=facts([
   ["Decision",decision(d)],["Failed stage",setup.failed_stage||stageSummary(d)],
   ["Reason",reasonText(d)],["Paper entry status",paper.status],
   ["Research score",o.score],["Side",o.side]
  ]);
  const setupHtml=setupDetails(d)||'<p>No setup measurements were recorded.</p>';
  const riskFacts=facts([
   ["Entry reference",o.entry_reference||paper.entry_price],
   ["Stop loss",o.stop_loss||paper.stop_loss],["Target",o.target_price||paper.target_price],
   ["One R",o.one_r],["Runway R",o.runway_r],
   ["Risk checks",o.risk_checks||stages.final_outcome?.risk_checks]
  ]);
  const paperFacts=facts([
   ["Paper entry attempted",paper.attempted],["Paper entry status",paper.status],
   ["Paper failure stage",paper.failed_stage],["Paper failure reason",paper.reason],
   ["Quantity",paper.quantity],["Paper position ID",paper.position_id],
   ["Entry checks",paper.checks],
   ["Execution blockers",o.execution_blockers||stages.final_outcome?.entry_blockers]
  ]);
  const timingFacts=facts(Object.entries(d.timings_seconds||{}).map(([k,v])=>[human(k)+" timing (sec)",v]));
  return [
   '<div class="ledger-cell-block">'+section("Decision",decisionFacts)+'</div>',
   '<div class="ledger-cell-block">'+(pipeline?section("Earlier pipeline checks",pipeline):'<p>No earlier-stage diagnostics recorded.</p>')+'</div>',
   '<div class="ledger-cell-block">'+setupHtml+'</div>',
   '<div class="ledger-cell-block">'+section("Risk checks, validation and failures",riskFacts)+section("Independent validation",validationDetails(d))+'</div>',
   '<div class="ledger-cell-block">'+section("Execution, blockers and audit trail",paperFacts)+section("Stage timings",timingFacts)+'</div>'
  ];
 };
 const table=rows.map(d=>{
  const symbol=d.symbol||"—",cells=evidence(d),decisionText=decision(d);
  const cls=decisionText.includes("OPENED")||decisionText==="SIGNAL"?"pass":decisionText.includes("BLOCKED")||decisionText.includes("REJECTED")||decisionText==="SKIPPED"?"fail":"neutral";
  return '<tr><td class="ledger-symbol"><b>'+esc(symbol)+'</b></td><td><span class="ledger-pill '+cls+'">'+esc(decisionText)+'</span>'+cells[0]+'</td><td>'+cells[1]+'</td><td>'+cells[2]+'</td><td>'+cells[3]+'</td><td>'+cells[4]+'</td></tr>';
 }).join("");
 const body=$("scanner-master-table");
 if(body)body.innerHTML=table||'<tr><td colspan="6" class="empty-cell">No symbol decisions returned for this scan.</td></tr>';
 const count=$("scanner-master-count");
 if(count)count.textContent=rows.length+" SYMBOLS · "+(s?.last_scan_cycle_id?String(s.last_scan_cycle_id).slice(0,12):"NO CYCLE");
 const quality=readiness.data_feed_quality||{};
 if(count)count.title="Feed: "+(quality.status||readiness.status||"UNKNOWN")+" · History preload: "+(preload.status||"UNKNOWN")+" · Coverage: "+(coverage.requested??"—")+" · Volume verified: "+(coverage.watchlist_volume_verified??0)+" · Validation: "+(validation.status||"NOT RUN");
 const copy=$("scanner-ledger-copy"),copyStatus=$("scanner-ledger-copy-status");
 if(copy)copy.onclick=async()=>{
  const headers=["SYMBOL","DECISION AND REASON","PIPELINE CHECKS","SETUP INPUTS AND WINDOWS","RISK AND PAPER ENTRY","INDEPENDENT VALIDATION AND TIMINGS"];
  const tableNode=$("scanner-master-table");
  const tsv=[headers,...Array.from(tableNode?.querySelectorAll("tr")||[]).map(tr=>
   Array.from(tr.querySelectorAll("td")).map(td=>td.innerText.replace(/\s*\n\s*/g," · ").replace(/[\t\r]+/g," ").trim())
  )].map(row=>row.map(v=>String(v??"").replace(/\t/g," ").replace(/\n/g," | ")).join("\t")).join("\n");
  try{await navigator.clipboard.writeText(tsv);if(copyStatus)copyStatus.textContent="Copied full audit for "+rows.length+" symbols";}
  catch(e){if(copyStatus)copyStatus.textContent="Clipboard unavailable — select and copy the table text";}
 };

}
function renderScanProgress(p,scanStatus="UNKNOWN",scanReason=""){
 const stage=$("scan-progress-stage"),detail=$("scan-progress-detail"),badge=$("scan-progress-state"),elapsed=$("scan-progress-elapsed"),fill=$("scan-progress-fill");
 if(!stage||!detail||!badge||!elapsed||!fill)return;
 p=p||{};
 const fallbackStatus=String(scanStatus||"UNKNOWN").toUpperCase();
 const hasProgress=Boolean(p.stage&&String(p.stage).toUpperCase()!=="IDLE");
 const k=hasProgress?String(p.stage).toUpperCase():
  (fallbackStatus==="SCANNING"||fallbackStatus==="RUNNING"?"RUNNING":
   fallbackStatus==="ERROR"?"ERROR":"IDLE");
 const stages=[
  ["STARTING","Initializing scan"],
  ["INDEX_CONTEXT","NIFTY market context"],
  ["VIX_CONTEXT","India VIX validation"],
  ["LIVE_BREADTH","Live market breadth"],
  ["INDEX_DAILY","Previous-session index data"],
  ["DAILY_HISTORY","Stock daily history"],
  ["DAILY_PREFILTER","Daily history prefilter"],
  ["MARKET_REGIME","Market regime calculation"],
  ["CANDIDATE_RANKING","Candidate ranking and setup checks"],
  ["INTRADAY_HISTORY","Intraday history checks"],
  ["CANDIDATE_EVALUATION","Candidate evaluation"],
  ["WATCHLIST_VOLUME","Candidate-pool volume verification"],
  ["INDEPENDENT_VALIDATION","Independent signal validation"]
 ];
 const index=stages.findIndex(item=>item[0]===k);
 const terminal=k==="COMPLETE"||k==="ERROR";
 const active=!terminal&&k!=="IDLE";
 const label=stages[index]?.[1]||({RUNNING:"Strategy pipeline is running",COMPLETE:"Scan complete",ERROR:"Scan error",IDLE:"Waiting for scan"}[k]||k.replaceAll("_"," "));
 stage.textContent=label;
 detail.textContent=p.detail||(k==="RUNNING"?"The scanner is active; waiting for its next stage update.":scanReason||"The tracker updates automatically when the scanner worker publishes progress.");
 badge.textContent=active?(index>=0?"STEP "+(index+1)+"/"+stages.length:"RUNNING"):k;
 const startAt=p.started_at?Date.parse(p.started_at):NaN;
 elapsed.textContent=Number.isFinite(startAt)&&active
  ?"Elapsed "+Math.max(0,Math.floor((Date.now()-startAt)/1000))+"s"
  :k==="COMPLETE"?"Completed":k==="ERROR"?"Stopped":"Elapsed —";
 // Progress represents reported pipeline stages, not a time-based estimate.
 const percent=k==="COMPLETE"?100:k==="ERROR"?0:k==="IDLE"?0:
  index>=0?Math.round(((index+1)/stages.length)*90):4;
 fill.style.width=percent+"%";
 fill.classList.toggle("is-active",active);
 fill.classList.toggle("is-complete",k==="COMPLETE");
 fill.classList.toggle("is-error",k==="ERROR");
}
function formatMetric(value){
 const n=Number(value);
 return value===null||value===undefined||value===''||!Number.isFinite(n)?'—':n.toFixed(2);
}
function renderRegimeDiagnostics(r){
 const grid=$('regime-diagnostic-grid'),status=$('regime-diagnostic-status'),blockers=$('regime-blockers');
 if(!grid||!status||!blockers)return;
 if(!r||!r.regime){status.textContent='AWAITING SCAN';grid.innerHTML='<div class="empty-cell">No regime calculation is available yet.</div>';blockers.innerHTML='<span>BLOCK REASONS</span><b>Awaiting regime calculation</b>';return;}
 const metrics=[
  ['NIFTY CLOSE / OPEN',r.last_completed_close&&r.session_open?Number(r.last_completed_close).toFixed(2)+' / '+Number(r.session_open).toFixed(2):'—'],
  ['EMA20 SLOPE',r.index_ema20_slope_up===true?'RISING':r.index_ema20_slope_up===false?'FALLING':'—'],
  ['ADX 14',formatMetric(r.index_adx14_15m)],['+DI 14',formatMetric(r.plus_di14)],['−DI 14',formatMetric(r.minus_di14)],
  ['BREADTH',r.breadth_pct!=null?Number(r.breadth_pct).toFixed(1)+'% ('+(r.breadth_observations??0)+' stocks)':'—'],
  ['INDIA VIX',r.india_vix??'—'],['ATR PERCENTILE',r.atr_percentile!=null?Number(r.atr_percentile).toFixed(1)+'%':'—'],
  ['15M HYSTERESIS',r.hysteresis?String(r.hysteresis.confirmations??0)+' / '+String(r.hysteresis.required??2)+' confirmations':'—'],
  ['SIGNAL GATE',r.signal_gate?.allowed===true?'ALLOWED':r.signal_gate?.allowed===false?'BLOCKED':'—']
 ];
 grid.innerHTML=metrics.map(([label,value])=>'<div class="regime-metric"><span>'+esc(label)+'</span><b>'+esc(value)+'</b></div>').join('');
 status.textContent=String(r.regime).replaceAll('_',' ')+(r.hysteresis?.confirmed===true?' · CONFIRMED':' · NOT CONFIRMED');
 const reasons=Array.isArray(r.block_reasons)?r.block_reasons:(Array.isArray(r.classification_reasons)?r.classification_reasons:[]);
 blockers.innerHTML='<span>BLOCK REASONS</span><b>'+esc(reasons.length?reasons.map(x=>String(x).replaceAll('_',' ')).join(' · '):(r.entries_allowed?'Directional regime conditions passed':'No detailed reason supplied by engine'))+'</b>';
}
function renderAudit(g,d){
 markSnapshot('journal','snapshot-journal-freshness',g?.generated_at||null,'event journal');
 const j=d?.journal||{};set('journal-status',first(j,['status','integrity_status','valid'],'—'));set('journal-events',first(j,['event_count','events','total_events'],goldEventCount(g)));set('config-hash',first(g,['config_hash'],d?.config_hash||'—'));set('journal-coverage',g?.event_history_truncated?'Latest 250 · older records in export':'Latest available records');
 const events=Array.isArray(g?.recent_events)?g.recent_events:[];
 const filter=String($('audit-filter')?.value||'').trim().toLowerCase();
 const visible=events.filter(e=>!filter||JSON.stringify(e).toLowerCase().includes(filter));
 $('audit-table').innerHTML=visible.map(e=>{const p=e.payload||{},stage=e.stage||p.stage||p.failed_stage||p.completed_stage||'—',status=e.status||p.status||'—',ref=e.position_id||e.scan_cycle_id||e.cycle_id||e.seq||'—';return '<tr><td class="mono">'+esc(e.seq??'—')+'</td><td>'+esc(time(e.created_at))+'</td><td>'+esc(e.event_type)+'</td><td>'+esc(e.symbol||p.symbol||'—')+'</td><td>'+esc(ref)+'</td><td>'+esc(stage)+' · '+esc(status)+'</td><td>'+esc(e.reason||p.reason||p.message||'—')+'</td><td><details><summary>Inspect</summary><pre class="audit-payload">'+esc(JSON.stringify(p,null,2))+'</pre></details></td></tr>';}).join('')||'<tr><td colspan="8" class="empty-cell">No journal events match this filter.</td></tr>';
 set('audit-history-note',(g?.event_count_total??events.length)+' total events · '+events.length+' loaded · '+(g?.event_history_truncated?'older records available in full JSON export':'returned window complete'));
}
function goldEventCount(g){return g?.event_count_total??g?.event_count_returned??'—'}
function renderGovernancePages(){
 const g=state.gold||{},r=g.risk||{},s=state.scanner||{};
 const put=(id,v)=>set(id,v===null||v===undefined||v===''?'—':String(v));
 markSnapshot('risk','snapshot-risk-freshness',null,'local paper ledger risk snapshot');
 put('risk-data-status',r.risk_data_status||'NOT REPORTED');put('risk-equity',money(r.equity));put('risk-active',money(r.active_stop_risk));put('risk-global-remaining',money(r.global_risk_remaining));put('risk-daily-remaining',money(r.daily_loss_remaining));put('risk-drawdown',(r.peak_drawdown_pct==null?'—':pct(r.peak_drawdown_pct)+(r.peak_drawdown_active?' · HALTED':'')));
 const policy=r.policy||{};const budget=[['Risk per trade',policy.risk_per_trade_pct==null?'—':policy.risk_per_trade_pct+'%'],['Daily loss limit policy',policy.daily_loss_limit_pct==null?'—':policy.daily_loss_limit_pct+'%'],['Maximum losing trades / day',policy.max_daily_losses??'—'],['Global active stop-risk policy',policy.global_active_stop_risk_pct==null?'—':policy.global_active_stop_risk_pct+'%'],['MIS product',policy.mis_product_type||'—'],['MIS maximum leverage',policy.mis_max_leverage==null?'—':policy.mis_max_leverage+'x (simulated)'],['Minimum margin reserve',policy.minimum_margin_reserve_pct==null?'—':policy.minimum_margin_reserve_pct+'%'],['Margin utilization cap',policy.margin_utilization_cap_pct==null?'—':policy.margin_utilization_cap_pct+'%'],['5m volume participation cap',policy.max_participation_pct==null?'—':policy.max_participation_pct+'%'],['Maximum open positions',policy.max_open_positions==null?'—':policy.max_open_positions],['FYERS MIS eligibility',policy.broker_mis_eligibility||'—'],['NSE surveillance status',policy.nse_surveillance_status||'—'],['Daily security-control source',policy.security_control_source||'NOT VERIFIED'],['Daily security-control master date',policy.security_control_master_date||'—'],['Daily security-control coverage',String(policy.security_control_symbols??0)+' symbols'],['Missing security controls',(policy.security_control_missing_symbols||[]).length?(policy.security_control_missing_symbols||[]).join(', '):'None'],['Simulated margin used',money(r.simulated_margin_used)],['Simulated margin remaining',money(r.simulated_margin_remaining)],['Gross open exposure',money(r.gross_open_exposure)],['Global active stop-risk limit',money(r.global_active_risk_limit)],['Active stop risk',money(r.active_stop_risk)],['Remaining global risk',money(r.global_risk_remaining)],['Daily realized net P&L',money(r.daily_realized_pnl)],['Daily unrealized net P&L',money(r.daily_unrealized_net_pnl)],['Daily net P&L',money(r.daily_net_pnl)],['Daily loss limit',money(r.daily_loss_limit)],['Daily loss remaining',money(r.daily_loss_remaining)],['Peak equity',money(r.peak_equity)],['Peak drawdown',r.peak_drawdown_pct==null?'—':pct(r.peak_drawdown_pct)],['Peak drawdown limit',policy.max_peak_drawdown_pct==null?'—':policy.max_peak_drawdown_pct+'%'],['Drawdown circuit breaker',r.peak_drawdown_active===true?'ACTIVE · NEW ENTRIES BLOCKED':r.peak_drawdown_active===false?'CLEAR':'NOT VERIFIED'],['Losing trades today',r.losing_trades_today??'—'],['Open positions',g.positions?.open??'—'],['Maximum positions',g.positions?.capacity??'—'],['Closed positions',g.positions?.closed??'—']];
 setHtml('risk-budget-details',budget.map(([k,v])=>'<div class="detail-row"><span>'+esc(k)+'</span><b>'+esc(v)+'</b></div>').join(''));
 const controls=[['Application mode',g.mode||'—'],['Live broker orders',g.live_orders_enabled===false?'DISABLED':'NOT CONFIRMED'],['Kill switch',g.kill_switch||'NOT REPORTED'],['Entry authorization','Per-candidate central authority'],['Peak drawdown breaker',r.peak_drawdown_active===true?'ACTIVE':r.peak_drawdown_active===false?'CLEAR':'NOT VERIFIED'],['Risk source',g.source||'—'],['Risk calculation',r.risk_data_status||'NOT REPORTED']];
 setHtml('risk-control-details',controls.map(([k,v])=>'<div class="detail-row"><span>'+esc(k)+'</span><b>'+esc(v)+'</b></div>').join(''));
 const issues=Array.isArray(r.risk_data_issues)?r.risk_data_issues:[];
 setHtml('risk-data-issues',issues.map(x=>'<div class="detail-row"><span>UNRESOLVED INPUT</span><b>'+esc(x)+'</b></div>').join('')||'<div class="detail-row"><span>STATUS</span><b>'+(r.risk_data_status==='ESTIMATED_FROM_PAPER_LEDGER'?'No calculation issues reported':'No issue list returned; status not verified')+'</b></div>');
 const ds=s.symbol_diagnostics||s.last_scan_diagnostics||{},rows=Object.entries(ds).map(([symbol,d])=>({symbol,d,p:d?.paper_entry||{}})).filter(x=>Object.keys(x.p).length||String(x.d?.outcome?.status||"").toUpperCase()==="SIGNAL");
 const signals=Array.isArray(s.last_signals)?s.last_signals:(Array.isArray(s.signals)?s.signals:[]);
 put('execution-cycle',s.last_scan_cycle_id||'LATEST AVAILABLE CYCLE');put('execution-signals',signals.filter(x=>String(x.status||'').toUpperCase()==='SIGNAL').length);
 put('execution-opened',s.last_paper_entries_opened??rows.filter(x=>x.p.status==='OPENED').length);put('execution-rejected',s.last_paper_entries_rejected??rows.filter(x=>x.p.status==='REJECTED').length);put('execution-not-attempted',rows.filter(x=>x.p.status==='NOT_ATTEMPTED').length);
 markSnapshot('execution','snapshot-execution-freshness',s.last_scan_at||s.last_scan_diagnostic_received_at||null,'scanner cycle '+(s.last_scan_cycle_id||'—'));
 setHtml('execution-ledger',rows.map(({symbol,d,p})=>{const o=d?.outcome||{},hasPaper=Object.keys(p).length>0,status=p.status||(String(o.status||'').toUpperCase()==='SIGNAL'?'NOT_RECORDED':'—'),stage=p.failed_stage||p.completed_stage||(hasPaper?'—':'PAPER_ENTRY_DIAGNOSTIC_MISSING'),reason=p.reason||(hasPaper?'—':'A scanner SIGNAL has no paper-entry result recorded in this cycle.'),e=Object.keys(p.checks||{}).length?p.checks:p;return '<tr><td><b>'+esc(symbol)+'</b></td><td>'+esc(o.status||'—')+'</td><td><span class="depth-pill '+(status==='OPENED'?'good':status==='REJECTED'?'bad':'warn')+'">'+esc(status)+'</span></td><td>'+esc(stage)+'</td><td>'+esc(reason)+'</td><td>'+esc(p.position_id||'—')+'</td><td><details><summary>Inspect checks</summary><pre class="audit-payload">'+esc(JSON.stringify(e,null,2))+'</pre></details></td></tr>';}).join('')||'<tr><td colspan="7" class="empty-cell">No scanner SIGNAL or paper-entry attempt in the latest available cycle.</td></tr>');
}
let modalResolve=null;
function confirmAction(title,copy,action){$('confirm-title').textContent=title;$('confirm-copy').textContent=copy;$('confirm-modal').classList.add('open');$('confirm-modal').setAttribute('aria-hidden','false');modalResolve=action;}
function closeModal(){$('confirm-modal').classList.remove('open');$('confirm-modal').setAttribute('aria-hidden','true');modalResolve=null}
$('confirm-cancel').addEventListener('click',closeModal);$('confirm-modal').addEventListener('click',e=>{if(e.target===$('confirm-modal'))closeModal()});
$('confirm-accept').addEventListener('click',async()=>{const action=modalResolve;closeModal();if(action){try{await action()}catch(e){toast(e.message||'Action failed.')}}});
$('freeze-button').addEventListener('click',()=>confirmAction('Freeze all new entries','This activates the account-level kill switch. New paper entries will be blocked. This does not place or close broker orders.',async()=>{await api('/api/kill-switch',{method:'POST'});toast('Entry freeze activated.');await refreshAll()}));
$('run-scan').addEventListener('click',async()=>{const b=$('run-scan');b.disabled=true;b.textContent='Scanning…';try{const r=await api('/api/strategy/scan/research',{method:'POST'},120000);state.scanResult=r;state.scanResultAt=Date.now();renderScanResult(r);renderScanner({...state.scanner,...r});renderScanValidation(r.scan_validation||null);toast('Research scan completed.')}catch(e){toast(e.message||'Research scan unavailable.')}finally{b.disabled=false;b.innerHTML='Run research scan <span>↗</span>'}});

function renderScanResult(r){
 const signals=Array.isArray(r?.signals)?r.signals:[];
 const ranked=r?.universe_ranked??r?.last_universe_ranked;
 if(ranked!==undefined&&ranked!==null)set('scanner-candidates',ranked);
 else set('scanner-candidates',signals.length);
 const watchCount=r?.watchlist_only_count??r?.last_watchlist_only_count??signals.filter(x=>x.status==='WATCHLIST_ONLY').length;
 set('scan-result-badge',String(first(r,['status'],'NO DATA'))+(watchCount?' · '+watchCount+' WATCHLIST ONLY':''));
 {const scanTable=$('scan-table');if(scanTable)scanTable.innerHTML=signals.map(s=>{
  const blockers=Array.isArray(s.execution_blockers)&&s.execution_blockers.length?' · '+s.execution_blockers.join(', '):'';
  const validation=s.validation?.status?' · VALIDATION '+String(s.validation.status):'';
  const quoteBasis=s.research_spread_basis==='CONSERVATIVE_MAX_ALLOWED'
   ?' · RESEARCH ONLY · MAX ALLOWED SPREAD ASSUMED (0.08%)':'';
  const economics=s.cost_economics||null;
  const costText=economics
   ?' · NET R:R '+(Number.isFinite(Number(economics.net_reward_risk))?Number(economics.net_reward_risk).toFixed(2):'—')
    +' · STOP/TARGET CHARGES '+money(economics.stop_exit_charges_rupees)+' / '+money(economics.target_exit_charges_rupees)
    +' · SLIPPAGE '+money(economics.slippage_allowance_rupees)+' · QTY '+esc(economics.estimated_quantity??economics.quantity??'—')
   :'';
  const d=s.setup_diagnostics||{};
  let setup='',explanation='';
  if(d.windows_tested!==undefined){
   if(Number(d.windows_tested)>0&&Number(d.directional_impulses)===0)explanation='No directional impulse formed in the tested windows.';
   else if(Number(d.directional_impulses)>0&&Number(d.pullbacks_in_range)===0)explanation='No pullback reached the required 25–60% retracement band.';
   else if(Number(d.pullbacks_in_range)>0&&Number(d.directional_trigger_bars)===0)explanation='Pullbacks formed, but the latest 5-minute candle did not confirm the same direction.';
   else if(Number(d.directional_trigger_bars)>0&&Number(d.valid_triggers)===0)explanation='Directional candles failed trigger confirmation: prior-bar break, candle body/close location, or VWAP-distance check.';
   else if(Number(d.valid_triggers)>0&&Number(d.score_passes)===0)explanation='A trigger formed, but its composite quality score was below the minimum.';
   else if(Number(d.score_passes)>0&&Number(d.runway_passes)===0){
    const stopFails=Number(d.stop_distance_failures||0);
    if(stopFails>0)explanation='Quality passed, but structural stop distance was outside the permitted range ('+stopFails+' setup checks failed).';
    else explanation='Quality passed, but structural stop validation did not complete successfully.';
   }
   setup=' · '+(d.windows_tested||0)+' windows / '+(d.pullbacks_in_range||0)+' pullbacks / '+(d.valid_triggers||0)+' valid triggers';
  }
  const rawReason=String(s.reason||s.message||'—');
  const primaryReason=explanation||rawReason.replaceAll('_',' ');
  return '<tr><td>'+esc(s.symbol)+'</td><td>'+esc(s.side||s.direction||'—')+'</td><td>'+esc(s.status||'—')+'</td><td>'+esc(compact(s.score))+'</td><td>'+esc(primaryReason+blockers+validation+quoteBasis+costText+setup)+'</td></tr>';
 }).join('')||'<tr><td colspan="5" class="empty-cell">'+esc(r?.reason||'No qualifying stock setups returned. Check market-data and candidate filters.')+'</td></tr>';}

}

function applySocketPayload(payload){
 markSnapshot('markets','snapshot-markets-freshness',null,'FYERS quote stream');
 state.snapshotMeta.markets.unavailable=payload?.connected!==true;
 const incoming=Array.isArray(payload?.items)?payload.items:[];
 if(payload?.connected&&incoming.length){
  const bySymbol=new Map(state.quotes.map(q=>[q.fyers_symbol||q.symbol,q]));
  for(const tick of incoming){
   const key=tick.fyers_symbol||tick.symbol,previous=bySymbol.get(key)||{};
   const hasTick=num(tick.ltp)!==null;
   const depthValid=tick.depth_valid===true;
   const keepDepth=!depthValid&&previous.depth_valid===true;
   const l1Bid=num(tick.l1_bid??tick.bid),l1Ask=num(tick.l1_ask??tick.ask);
   bySymbol.set(key,{
    ...previous,...tick,
    ltp:hasTick?tick.ltp:previous.ltp,
    change:tick.change??previous.change,change_pct:tick.change_pct??previous.change_pct,
    socket_seen:hasTick||previous.socket_seen===true,
    socket_live:hasTick&&tick.socket_fresh===true,
    socket_bid:l1Bid,socket_ask:l1Ask,
    socket_spread_pct:l1Bid>0&&l1Ask>=l1Bid?(l1Ask-l1Bid)/((l1Ask+l1Bid)/2)*100:null,
    bid:depthValid?tick.bid:keepDepth?previous.bid:l1Bid,
    ask:depthValid?tick.ask:keepDepth?previous.ask:l1Ask,
    spread_pct:depthValid?tick.spread_pct:keepDepth?previous.spread_pct:null,
    bid_depth_qty:depthValid?tick.bid_depth_qty:keepDepth?previous.bid_depth_qty:null,
    ask_depth_qty:depthValid?tick.ask_depth_qty:keepDepth?previous.ask_depth_qty:null,
    bid_levels:depthValid?tick.bid_levels:keepDepth?previous.bid_levels:[],
    ask_levels:depthValid?tick.ask_levels:keepDepth?previous.ask_levels:[],
    depth_valid:depthValid||keepDepth,
    depth_fresh:depthValid&&tick.depth_fresh===true,
    depth_status:depthValid?(tick.depth_fresh===true?'VALID':'STALE'):keepDepth?'STALE':'NOT_CHECKED',
    depth_checked_at:tick.depth_checked_at||(keepDepth?previous.depth_checked_at:null),
    depth_source:tick.depth_source||(keepDepth?previous.depth_source:null),
    entry_eligible:false,market_data_entry_eligible:false
   });
  }
  state.quotes=Array.from(bySymbol.values());
  if(state.dashboard)state.dashboard.quotes=state.quotes;
  renderQuotes(state.quotes);
  const fresh=Number(payload.fresh_symbols)||0,expected=Number(payload.symbols_expected??0);
  const stamp=new Intl.DateTimeFormat('en-IN',{timeZone:'Asia/Kolkata',hour:'2-digit',minute:'2-digit',second:'2-digit',hour12:false}).format(new Date());
  set('last-updated','LIVE MARKET DATA · '+fresh+'/'+expected+' SYMBOLS FRESH');
 }else if(!payload?.connected){
  renderQuotes(state.quotes);
  set('last-updated','FYERS STREAM '+String(payload?.status||'NOT CONNECTED').replaceAll('_',' '));
 }else{
  renderQuotes(state.quotes);
  set('last-updated','FYERS STREAM CONNECTED · WAITING FOR MARKET DATA');
 }
}
async function pollSocketQuotes(){
 if(state.page!=='markets'||document.hidden||state.socketBusy)return;
 state.socketBusy=true;
 try{applySocketPayload(await api('/api/quotes/socket',{},7000));}
 catch(error){set('last-updated','SOCKET UPDATE UNAVAILABLE');}
 finally{state.socketBusy=false;}
}
function startMarketStream(){
 if(document.hidden||state.marketStream||!('EventSource'in window))return;
 const source=new EventSource('/api/quotes/stream');
 state.marketStream=source;
 source.onmessage=event=>{
  try{applySocketPayload(JSON.parse(event.data));}
  catch(error){set('last-updated','LIVE STREAM DATA INVALID');}
 };
 source.onerror=()=>{
  if(state.page==='markets'&&!document.hidden)set('last-updated','FYERS STREAM RECONNECTING');
 };
}
function stopMarketStream(){
 if(state.marketStream){state.marketStream.close();state.marketStream=null;}
}
function normalizeMarketSymbol(value){
 return String(value||'').toUpperCase().trim().replace(/^NSE:/,'').replace(/-EQ$/,'').replace(/[^A-Z0-9]/g,'');
}
function sameMarketSymbol(a,b){
 const left=new Set([a?.symbol,a?.fyers_symbol,a?.display_symbol,a?.name].map(normalizeMarketSymbol).filter(Boolean));
 const right=[b?.symbol,b?.fyers_symbol,b?.display_symbol,b?.name].map(normalizeMarketSymbol).filter(Boolean);
 return right.some(value=>left.has(value));
}
async function pollDepthChecks(){
 if(state.page!=='markets'||document.hidden||state.depthBusy)return;
 state.depthBusy=true;
 try{
  const payload=await api('/api/quotes/depth/next',{},12000);
  const item=payload?.item;
  if(item){
   const index=state.quotes.findIndex(q=>sameMarketSymbol(q,item));
   if(index>=0){
    const previous=state.quotes[index];
    state.quotes[index]={
     ...previous,...item,
     ltp:num(previous.ltp)!==null?previous.ltp:item.ltp??previous.ltp,
     socket_live:previous.socket_live===true,
     socket_seen:previous.socket_seen===true,
     socket_age_seconds:previous.socket_age_seconds,
     entry_eligible:false,market_data_entry_eligible:false
    };
    if(state.dashboard)state.dashboard.quotes=state.quotes;
    renderQuotes(state.quotes);
    const stamp=new Intl.DateTimeFormat('en-IN',{timeZone:'Asia/Kolkata',hour:'2-digit',minute:'2-digit',second:'2-digit',hour12:false}).format(new Date());
    set('last-updated','DEPTH CHECK UPDATED · '+String(item.symbol||item.fyers_symbol||'SYMBOL')+' · '+String(item.depth_status||payload.status));
   }else{
    set('last-updated','DEPTH SYMBOL NOT MATCHED · '+String(item.symbol||item.fyers_symbol||'UNKNOWN'));
   }
  }else if(payload?.status==='THROTTLED'){
   // Another tab or request used the shared server-side slot; the next cycle will retry.
  }else if(payload?.status==='UNAVAILABLE'){
   set('last-updated','DEPTH CHECK UNAVAILABLE');
  }
 }catch(error){
  set('last-updated','DEPTH CHECK UNAVAILABLE');
 }finally{state.depthBusy=false;}
}

function formatAge(value){
 const n=num(value);return n===null?'—':(n<60?n.toFixed(1)+'s':(n/60).toFixed(1)+'m');
}
function renderDataFeedQuality(payload){
 markSnapshot('datafeed','snapshot-datafeed-freshness',payload?.observed_at||payload?.snapshot_at||payload?.generated_at||null,'feed / candle diagnostics');
 state.dataFeedQuality=payload||{};
 const p=payload||{};
 const progress=p.candle_construction_progress||{};
 const counts=progress.completed_symbols||{};
 const percentages=progress.percentages||{};
 const quality=p.candle_quality_coverage||{};
 const expected=Number(p.scanner_expected_symbols??p.symbols_expected??progress.total_symbols??0);
 const total=Number(progress.total_symbols??expected);
 const coverageTotal=Number(progress.coverage_total_symbols??expected);
 const validation=progress.validation||{};
 const validationCounts=validation.timeframe_symbols_checked||{};
 const stage=String(progress.stage||'WAITING_FOR_1M_SOURCE');
  const validationStatus=String(validation.status||'PENDING');
 const transportDiag=p.feed_diagnostics?.transport||{};
 const socket=p.feed_diagnostics?.socket||{};
 const socketRows=Array.isArray(socket.per_symbol)?socket.per_symbol:[];
 const symbols=Array.isArray(socket.per_symbol)?socket.per_symbol:(Array.isArray(p.symbols)?p.symbols.filter(item=>item&&typeof item==='object'):[]);
 const escHtml=value=>String(value??'—').replace(/[&<>"']/g,ch=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[ch]));
 const fmtTime=stamp=>{const n=Number(stamp);return Number.isFinite(n)&&n>0?new Date(n*1000).toLocaleTimeString('en-IN',{hour:'2-digit',minute:'2-digit',second:'2-digit',hour12:false}):'—';};
 const timeframeRows=['1m','5m','15m'].map(tf=>{
  const m=quality[tf]||{};
  const missingBase=Array.isArray((p.candle_missing_symbols||{})[tf])?(p.candle_missing_symbols||{})[tf]:[];
  const missingRecent=Array.isArray(m.symbols_missing_recent_valid_candle)?m.symbols_missing_recent_valid_candle:[];
  const missingContinuity=Array.isArray(m.symbols_missing_continuous_source)?m.symbols_missing_continuous_source:[];
  const missing=[...new Set([...missingBase,...missingRecent,...missingContinuity])];
  return {tf,completed:Number(m.symbols_with_any_completed_candle??Math.max(0,expected-missingBase.length)),priceValid:Number(m.symbols_with_price_valid_candle??m.symbols_with_recent_valid_candle??0),sourceValid:Number(m.symbols_with_source_valid_candle??m.symbols_with_continuous_source??0),recent:Number(m.symbols_with_recent_valid_candle||0),continuous:Number(m.symbols_with_continuous_source||0),feedValid:Number(m.symbols_with_feed_valid_candle||0),feedRequired:Number(m.feed_valid_required_symbols??expected),missing,m};
 });
 const transport=String(transportDiag.status||p.transport_status||'UNKNOWN').replaceAll('_',' ');
 const qualityStatus=String(p.status||p.live_feed_status||'UNKNOWN');
 const scannerQualityStatus=String(p.scanner_pipeline_status||p.scanner_feed_status||'UNKNOWN');
 const startupStatus=String(p.scanner_startup_status||'UNKNOWN');
 set('datafeed-overall-quality',qualityStatus.replaceAll('_',' '));
 set('datafeed-overall-reason',p.reason||'No live feed quality explanation returned.');
 const preparation=p.data_preparation||{};
 const preparedReady=Number(preparation.symbols_prepared??(preparation.symbols_ready||[]).length??0);
 const preparedExpected=Number(preparation.symbols_expected??p.scanner_expected_symbols??0);
 set('datafeed-scanner-quality','PIPELINE HEALTH · '+scannerQualityStatus.replaceAll('_',' ')+' · SYMBOL READINESS '+preparedReady+'/'+preparedExpected);
 set('datafeed-scanner-quality-reason',p.scanner_feed_reason||'No scanner feed quality explanation returned.');
 set('datafeed-startup-gate',startupStatus.replaceAll('_',' '));
 set('datafeed-startup-reason',p.scanner_startup_reason||'No scanner startup readiness explanation returned.');
 set('datafeed-status',transport);
 const globalAudit=p.scanner_feed_audit||{};
 const connected=p.transport_connected===true;
 const recoveryClear=p.recovery_required!==true&&p.reconnect_gap_detected!==true;
 const quoteState=String(globalAudit.transport_status||globalAudit.quote_stream_status||'DEGRADED');
 const queueState=String(globalAudit.queue_status||'DEGRADED');
 set('datafeed-global-socket',connected?'CONNECTED':'DISCONNECTED');
 set('datafeed-global-recovery',recoveryClear?'CLEAR':'UNRESOLVED');
 set('datafeed-global-quotes','TRANSPORT '+quoteState+' · fresh symbol quotes '+Number(globalAudit.fresh_quotes||0)+'/'+Number(globalAudit.expected_symbols||0)+' (per-symbol)');
 set('datafeed-global-queue',queueState+' · '+(globalAudit.queue_pending===null||globalAudit.queue_pending===undefined?'—':globalAudit.queue_pending+' pending'));
 const flag=(value)=>value===true?'YES':value===false?'NO':'—';
 set('datafeed-socket-detail','Connected '+flag(transportDiag.connected??p.transport_connected)+' · recovery '+flag(transportDiag.recovery_required??p.recovery_required)+' · reconnect gap '+flag(transportDiag.reconnect_gap_detected??p.reconnect_gap_detected));
 set('datafeed-1m-symbols','Completed '+timeframeRows[0].completed+'/'+(expected||'—')+' · recent '+timeframeRows[0].recent+' · source-valid '+timeframeRows[0].continuous);
 set('datafeed-5m-symbols','Completed '+timeframeRows[1].completed+'/'+(expected||'—')+' · recent '+timeframeRows[1].recent+' · source-valid '+timeframeRows[1].continuous);
 set('datafeed-15m-symbols','Completed '+timeframeRows[2].completed+'/'+(expected||'—')+' · recent '+timeframeRows[2].recent+' · source-valid '+timeframeRows[2].continuous);
set('datafeed-scanner-status','GAPS ARE INFORMATIONAL');
 set('datafeed-reason','VALIDATION '+validationStatus+' · '+(validation.last_error||'Price validity, source provenance and freshness are independent counts. Expand symbol exceptions for exact quality states and rejection reasons. Gaps remain informational; no candles are synthesized.'));
 const prep=p.data_preparation||{};
 const prepRows=prep.per_symbol&&typeof prep.per_symbol==='object'?Object.entries(prep.per_symbol):[];
 const stageLabel=stage=>stage?.status==='PASS'?'PASSED':stage?.status==='FAIL'?'FAILED':'NOT CHECKED';
 const stageCombined=(a,b)=>a?.status==='FAIL'||b?.status==='FAIL'?'FAILED':a?.status==='PASS'&&b?.status==='PASS'?'PASSED':'NOT CHECKED';
 const prepBody=prepRows.map(([symbol,row])=>{
   const stages=row.stages||{};
   const fiveIntegrityStage=stages.five_minute_integrity;
   const fiveFreshStage=stages.five_minute_freshness;
   const fifteenIntegrityStage=stages.fifteen_minute_integrity;
   const fifteenFreshStage=stages.fifteen_minute_freshness;
   const volumeStage=stages.session_volume_provenance;
   const baselineStage=stages.historical_volume_baseline;
   const historyStage=stages.historical_session_continuity;
   const rollingStage=stages.rolling_indicator_history_seed;
   const resolved=row.required_stage_statuses||{};
   const displayStage=(name,legacy)=>resolved[name]?stageLabel({status:resolved[name]}):legacy;
   const fiveIntegrityLabel=displayStage('five_minute_integrity',fiveIntegrityStage?stageLabel(fiveIntegrityStage):(row.five_minute_validation?.valid===true?'PASSED':row.five_minute_validation?.valid===false?'FAILED':'NOT CHECKED'));
   const fiveFreshLabel=displayStage('five_minute_freshness',fiveFreshStage?stageLabel(fiveFreshStage):(row.five_minute_fresh===true?'PASSED':row.five_minute_fresh===false?'FAILED':'NOT CHECKED'));
   const fifteenIntegrityLabel=displayStage('fifteen_minute_integrity',fifteenIntegrityStage?stageLabel(fifteenIntegrityStage):(row.feed_sync?.synchronized===true?'PASSED':row.feed_sync?.synchronized===false?'FAILED':'NOT CHECKED'));
   const fifteenFreshLabel=displayStage('fifteen_minute_freshness',fifteenFreshStage?stageLabel(fifteenFreshStage):(row.fifteen_minute_fresh===true?'PASSED':row.fifteen_minute_fresh===false?'FAILED':'NOT CHECKED'));
   const fifteenLabel=fifteenIntegrityLabel==='FAILED'||fifteenFreshLabel==='FAILED'?'FAILED':fifteenIntegrityLabel==='PASSED'&&fifteenFreshLabel==='PASSED'?'PASSED':'NOT CHECKED';
   const volumeLabel=displayStage('session_volume_provenance',volumeStage?stageLabel(volumeStage):(row.current_session_cumulative_volume_valid===true?'PASSED':row.current_session_cumulative_volume_valid===false?'FAILED':'NOT CHECKED'));
   const baselineLabel=displayStage('historical_volume_baseline',baselineStage?stageLabel(baselineStage):(row.historical_volume_baseline_status==='VALID'?'PASSED':row.historical_volume_baseline_status==='INVALID'?'FAILED':'NOT CHECKED'));
   const historyLabel=displayStage('historical_session_continuity',historyStage?stageLabel(historyStage):'NOT CHECKED');
   const rollingLabel=displayStage('rolling_indicator_history_seed',rollingStage?stageLabel(rollingStage):'NOT CHECKED');
   const reason=(prep.symbols_with_stage_failures||{})[symbol]||row.reason||'PREPARATION_STAGE_EVIDENCE_INCOMPLETE';
   const requiredStages=['five_minute_integrity','five_minute_freshness','fifteen_minute_integrity','fifteen_minute_freshness','session_volume_provenance','historical_volume_baseline','historical_session_continuity','rolling_indicator_history_seed'];
   const finalPass=row.status==='READY'&&requiredStages.every(name=>resolved[name]==='PASS');
   const cell=value=>'<span class="prep-stage '+(value==='PASSED'?'pass':value==='FAILED'?'fail':'neutral')+'">'+value+'</span>';
   const baselineInfo=row.historical_volume_baseline?'<small>'+Number(row.historical_volume_baseline.valid_sessions||0)+' / '+Number(row.historical_volume_baseline.required_sessions||20)+' valid sessions</small>':'';
   const volumeInfo=row.current_session_cumulative_volume!==undefined&&row.current_session_cumulative_volume!==null?'<small>'+escHtml(compact(row.current_session_cumulative_volume))+' · quote age '+escHtml(formatAge(row.current_session_cumulative_volume_quote_age_seconds))+'</small>':'';
   const fiveAge=fiveFreshStage?.age_seconds!==undefined?'<small>Age '+escHtml(formatAge(fiveFreshStage.age_seconds))+'</small>':row.latest_5m_age_seconds!==undefined?'<small>Age '+escHtml(formatAge(row.latest_5m_age_seconds))+'</small>':'';
   const fifteenAge=fifteenFreshStage?.age_seconds!==undefined?'<small>Age '+escHtml(formatAge(fifteenFreshStage.age_seconds))+'</small>':row.latest_15m_age_seconds!==undefined?'<small>Age '+escHtml(formatAge(row.latest_15m_age_seconds))+'</small>':'';
   const historyInfo=row.history_continuity_status?'<small>'+escHtml(row.history_continuity_status)+'</small>':'';
   const rollingInfo=row.rolling_sync_status?'<small>'+escHtml(row.rolling_sync_status)+'</small>':'';
   return '<tr><td><b>'+escHtml(symbol)+'</b></td><td>'+cell(fiveIntegrityLabel)+'</td><td>'+cell(fiveFreshLabel)+fiveAge+'</td><td>'+cell(fifteenLabel)+fifteenAge+'</td><td>'+cell(volumeLabel)+volumeInfo+'</td><td>'+cell(baselineLabel)+baselineInfo+'</td><td>'+cell(historyLabel)+historyInfo+'</td><td>'+cell(rollingLabel)+rollingInfo+'</td><td><b class="prep-result '+(finalPass?'ready':'warn')+'">'+(finalPass?'READY':'NOT READY')+'</b><small>'+escHtml(reason)+'</small></td></tr>';
 }).join('');
 const visibleReadyCount=prepRows.filter(([symbol,row])=>{
  const stages=row.required_stage_statuses||{};
  return row.status==='READY'&&
   ['five_minute_integrity','five_minute_freshness','fifteen_minute_integrity','fifteen_minute_freshness','session_volume_provenance','historical_volume_baseline','historical_session_continuity','rolling_indicator_history_seed'].every(name=>stages[name]==='PASS');
 }).length;
 const visibleFailureCount=prepRows.length-visibleReadyCount;
 set('datafeed-preparation-summary',
  prep.status==='MARKET_CLOSED'?'MARKET CLOSED · PREPARATION PAUSED':
  visibleReadyCount+' / '+Number(prep.symbols_expected||prepRows.length||0)+' symbols passed all preparation stages · '+visibleFailureCount+' symbols have incomplete or failed stages');
 const prepTable=$('datafeed-preparation-table');
 if(prepTable)prepTable.innerHTML=prepBody;
 set('candle-build-mode',String(progress.mode||'BUCKET_BASED'));
 const builderCounts=progress.timeframe_symbols_checked||{};
 set('candle-build-active',
  'BUCKET BUILDER '+stage.replaceAll('_',' ')+
  ' · 1M '+Number(builderCounts['1m']||0)+'/'+(total||'—')+
  ' · 5M '+Number(builderCounts['5m']||0)+'/'+(total||'—')+
  ' · 15M '+Number(builderCounts['15m']||0)+'/'+(total||'—'));
  const auditStatus=String(p.candle_missing_symbols_status||'WAITING').replaceAll('_',' ');
 set('candle-build-audit-status',auditStatus);
 const fmtCoverage=tf=>{
  const row=timeframeRows.find(item=>item.tf===tf);
  return tf+' '+Number(row?.completed||0)+'/'+(total||'—')+' bars present · '+Number(row?.recent||0)+' recent price-valid · '+Number(row?.continuous||0)+' source-valid · '+Number(row?.feedValid||0)+'/'+Number(row?.feedRequired||0)+' feed-valid';
 };
 let validationSummary;
 if(validationStatus==='COMPLETE')validationSummary='COMPLETE · checked 1m '+Number(validationCounts['1m']||0)+'/'+(total||'—')+' · 5m '+Number(validationCounts['5m']||0)+'/'+(total||'—')+' · 15m '+Number(validationCounts['15m']||0)+'/'+(total||'—')+' | '+fmtCoverage('1m')+' · '+fmtCoverage('5m')+' · '+fmtCoverage('15m');
 else if(validationStatus==='RUNNING')validationSummary='RUNNING · checked 1m '+Number(validationCounts['1m']||0)+' · 5m '+Number(validationCounts['5m']||0)+' · 15m '+Number(validationCounts['15m']||0)+' | '+fmtCoverage('1m')+' · '+fmtCoverage('5m')+' · '+fmtCoverage('15m');
 else if(validationStatus==='ERROR'||validationStatus==='INTERRUPTED')validationSummary=validationStatus+(validation.last_error?' · '+validation.last_error:'');
 else if(validationStatus==='STALE')validationSummary='STALE · waiting for committed Candle Store outputs to be revalidated';
 else validationSummary='WAITING · read-only validation starts after completed candle publications';
 set('candle-validation-status',validationSummary);
   const stampText=fmtTime;
  const timingBody=$('candle-timing-rows');
  if(timingBody){
   const cards=[
    ['Completed 1m events',Number(aggregation.processed_1m||0),'active'],
    ['Committed 5m candles',Number(aggregation.built_5m||0),'good'],
    ['Committed 15m candles',Number(aggregation.built_15m||0),'good'],
    ['Aggregation event queue',Number(aggregation.queue_depth||0),'active'],
    ['Pending 5m publications',Number(aggregation.pending_5m_publications||0),'muted'],
    ['5m awaiting store commit',Number(aggregation.waiting_5m_commit||0),'muted'],
    ['Pending 15m publications',Number(aggregation.pending_15m_publications||0),'muted'],
    ['15m awaiting store commit',Number(aggregation.waiting_15m_commit||0),'muted'],
    ['Queue overflow',aggregation.overflow_latched?'LATCHED':'CLEAR',aggregation.overflow_latched?'warn':'good'],
    ['Last 5m store commit',fmtTime(aggregation.last_5m_at),'muted'],
    ['Last 15m store commit',fmtTime(aggregation.last_15m_at),'muted'],
    ['Last aggregation error',aggregation.last_error||'NONE',aggregation.last_error?'warn':'good']
   ].map(([label,value,tone])=>'<div class="candle-timing-card"><div class="candle-timing-card-top"><b>'+escHtml(label)+'</b><span class="candle-phase-status '+tone+'">'+escHtml(String(value))+'</span></div></div>').join('');
   timingBody.innerHTML=cards;
  }

  set('candle-build-summary',
   Number(aggregation.processed_1m||0)+' completed 1m events · '+
   Number(aggregation.built_5m||0)+' committed 5m · '+
   Number(aggregation.built_15m||0)+' committed 15m · '+
   'queue '+Number(aggregation.queue_depth||0)+' · '+
   'overflow '+(aggregation.overflow_latched?'LATCHED':'CLEAR'));

const expectedForTimeframe=(tf)=>{
  const explicit=Number(
   progress.timeframe_expected_symbols?.[tf] ??
   progress.expected_symbols_by_timeframe?.[tf] ??
   quality[tf]?.symbols_expected ??
   quality[tf]?.expected_symbols
  );
  if(Number.isFinite(explicit)&&explicit>0)return explicit;
  // INDIAVIX is a 5m-only instrument; do not count a 15m task for it.
  return tf==='15m'?Math.max(0,coverageTotal-1):coverageTotal;
 };
 const progressParts=['1m','5m','15m'].map(tf=>{
  const denominator=expectedForTimeframe(tf);
  const raw=Number(progress.timeframe_symbols_checked?.[tf] ?? counts[tf] ?? quality[tf]?.symbols_with_any_completed_candle);
  const fallback=Number(percentages[tf]);
  const completed=Number.isFinite(raw)?Math.max(0,Math.min(denominator,raw)):
   (Number.isFinite(fallback)?Math.round(denominator*Math.max(0,Math.min(100,fallback))/100):0);
  return {tf,completed,denominator};
 });
 const workCompleted=progressParts.reduce((sum,item)=>sum+item.completed,0);
 const workExpected=progressParts.reduce((sum,item)=>sum+item.denominator,0);
 const overallPct=workExpected>0?Math.max(0,Math.min(100,workCompleted/workExpected*100)):0;
 set('candle-build-overall',workCompleted+' / '+(workExpected||'—')+' · '+overallPct.toFixed(1)+'%');
 set('candle-build-progress-detail',progressParts.map(item=>item.tf+' '+item.completed+'/'+item.denominator).join('  ·  '));
 const overallBar=$('candle-build-overall-fill');
 if(overallBar)overallBar.style.width=overallPct.toFixed(2)+'%';
 const progressTrack=document.querySelector('.candles-feed-progress-track');
 if(progressTrack)progressTrack.setAttribute('aria-valuenow',overallPct.toFixed(1));
 set('datafeed-asof','UPDATED '+new Date().toLocaleTimeString('en-IN',{hour:'2-digit',minute:'2-digit',second:'2-digit'}));
 const feedStartedAt=Number(socket.last_connect_at);
 const feedStartedLabel=Number.isFinite(feedStartedAt)&&feedStartedAt>0
  ?'FEED STARTED · '+new Intl.DateTimeFormat('en-IN',{timeZone:'Asia/Kolkata',day:'2-digit',month:'short',year:'numeric',hour:'2-digit',minute:'2-digit',second:'2-digit',hour12:true}).format(new Date(feedStartedAt*1000))+' IST'
  :'FEED STARTED · WAITING FOR FYERS CONNECTION';
 set('datafeed-started-at',feedStartedLabel);

 const chainTimeList=(values)=>Array.isArray(values)&&values.length?values.map(fmtTime).join(' · '):'—';
 const chainRows=Array.isArray(p.feed_diagnostics?.candles?.per_symbol_candle_diagnostics)?p.feed_diagnostics.candles.per_symbol_candle_diagnostics:[];
 const chainStatus=(value)=>{const v=String(value||'UNKNOWN').toUpperCase();const tone=['READY','ACKNOWLEDGED','STORED','COMPLETE','VALID','HEALTHY','BUILT','PASSED'].some(x=>v.includes(x))?'pass':['BLOCKED','REJECTED','ERROR','FAILED','MISMATCH','INVALID','DEGRADED'].some(x=>v.includes(x))?'fail':'pending';return '<span class="candle-clean-state '+tone+'">'+escHtml(v.replaceAll('_',' '))+'</span>';};
 const constructionCell=(lines)=>lines.filter(Boolean).map((line,i)=>'<div class="construction-fact'+(i===0?' primary':'')+'">'+line+'</div>').join('');
 const constructionRows=[];
 const storePublicationRows=[];
 symbols.forEach(item=>{
  const symbol=String(item.symbol||'—');
  const candle1=item.candles?.['1m']||{};
  const diag1=candle1.construction_diagnostic||{};
  const socketSymbol=socketRows.find(entry=>entry.symbol===symbol)||{};
  const continuity=socketSymbol.local_1m_session_continuity||{};
  const pipe=socketSymbol.candle_pipeline||{};
  const builder1=socketSymbol.one_minute_builder_diagnostic||{};
  const bucketBuild=socketSymbol.bucket_construction||{};
  const state1=continuity.recent_status||continuity.status||diag1.status||candle1.status||'WAITING';
  const coverage1='Recent window '+Number(continuity.recent_completed_minutes||0)+' / '+Number(continuity.recent_expected_minutes||0)+' completed · Session '+Number(continuity.completed_minutes||0)+' / '+Number(continuity.expected_minutes_from_capture_start||0)+' completed';
  const builderState1='Builder memory: '+Number(builder1.completed_buckets_in_builder||0)+' completed · '+Number(builder1.forming_buckets_in_builder||0)+' forming · '+Number(builder1.unconfirmed_elapsed_buckets_in_builder||0)+' elapsed unconfirmed';
  const unconfirmedBuilder1=(builder1.unconfirmed_details||[]).map(row=>fmtTime(row.timestamp)+' '+String(row.reason||'')).join(' · ');
  const oneOutput=constructionCell([
   'Socket buckets created <b>'+Number(builder1.buckets_created_cumulative??pipe.one_minute_bars_created??0)+'</b> <span class="muted">· generation '+Number(builder1.feed_generation??0)+'</span>',
   'Recent builder rows inspected <b>'+Number(builder1.recent_buckets_inspected||0)+'</b> · '+escHtml(builderState1),
   escHtml(coverage1),
   chainStatus(state1)+' <span class="muted">recent window</span> · '+chainStatus(continuity.session_status||'WAITING')+' <span class="muted">session</span>',
   escHtml([unconfirmedBuilder1,continuity.session_reason,pipe.last_rejection_reason].filter(Boolean).join(' · ')||'')
  ]);
  const stageCell=(tf)=>{
   const candle=item.candles?.[tf]||{};
   const diag=candle.construction_diagnostic||{};
   const audit=chainRows.find(entry=>entry.symbol===symbol)?.[tf]||{};
   const publication=candle.publication_chain||{};
   if(tf==='15m'&&diag.required_for_scanner===false)return {
    cell:constructionCell(['Not required for this instrument · VIX is 5m-only']),
    built:0,published:0,committed:0,storeTitle:'Not required for this instrument'
   };
   const expected=Number(diag.expected_source_count)||(tf==='5m'?5:3);
   const observed=diag.observed_source_count===null||diag.observed_source_count===undefined?'—':String(diag.observed_source_count)+' / '+expected;
   const sourceTimes=chainTimeList(diag.observed_source_timestamps||diag.source_timestamps||audit.constituents?.map(x=>x.timestamp));
   const missing=[['Missing',diag.missing_source_timestamps],['Unconfirmed',diag.unconfirmed_source_timestamps],['Forming',diag.forming_source_timestamps],['Pending',diag.pending_source_timestamps]].filter(([,v])=>Array.isArray(v)&&v.length).map(([k,v])=>k+' '+chainTimeList(v)).join(' · ')||'No reported source blockers';
   const bucket=diag.latest_closed_bucket||{};
   let result=bucket.status||diag.status||candle.status||'WAITING';
   const fiveDiagnostic=item.candles?.['5m']?.construction_diagnostic||{};
   const fiveBucket=fiveDiagnostic.latest_closed_bucket||{};
   const fiveStatus=fiveBucket.status||fiveDiagnostic.status||'WAITING';
   let reason=bucket.reason||diag.reason||(audit.reasons||[]).join(', ')||publication.store_last_error||'';
   // A missing 5m source is an expected downstream wait while the first 5m
   // bucket is still collecting constituents or awaiting its Store commit.
   // Do not report 15m as BLOCKED until the upstream 5m stage has actually failed.
   const upstream5mPending=/^(WAITING|BUILDING|VALIDATION_PENDING)/i.test(String(fiveStatus));
   if(tf==='15m'&&String(reason).includes('NO_5M_SOURCE_CANDLES')&&upstream5mPending){
    result='WAITING';
    reason='WAITING_FOR_FIRST_COMMITTED_5M_CANDLE · upstream 5m '+String(fiveStatus);
   }
   const cell=constructionCell([
    'Observed <b>'+escHtml(observed)+'</b> · Consecutive <b>'+escHtml(diag.consecutive_completed_source_count??'—')+' / '+expected+'</b>',
    'Source times <b>'+escHtml(sourceTimes)+'</b>',
    escHtml(missing),
    'Builder mode <b>'+escHtml(String(bucketBuild.mode||'BUCKET_BASED').replaceAll('_',' '))+'</b> · bucket '+fmtTime(bucket.bucket_timestamp??diag.bucket_timestamp),
    chainStatus(result),
    escHtml(reason)
   ]);
   const built=Math.max(0,Number(publication.builder_output_count||0));
   const published=publication.publication_submitted_at?built:0;
   const builderStamp=Number(publication.builder_output_timestamp||0);
   const storedStamp=Number(publication.store_acknowledged_timestamp||0);
   const committed=Boolean(publication.store_acknowledged_at)&&storedStamp===builderStamp?1:0;
   return {cell,built,published,committed,storeTitle:reason||result};
  };
  const five=stageCell('5m'),fifteen=stageCell('15m');
  constructionRows.push('<tr><td class="construction-symbol"><b>'+escHtml(symbol)+'</b></td><td>'+oneOutput+'</td><td>'+five.cell+'</td><td>'+fifteen.cell+'</td></tr>');
  const publicationFor=(tf)=>{
   const publication=item.candles?.[tf]?.publication_chain||{};
   const built=Math.max(0,Number(publication.builder_output_count||0));
   const published=publication.publication_submitted_at?built:0;
   const builderStamp=Number(publication.builder_output_timestamp||0);
   const storedStamp=Number(publication.store_acknowledged_timestamp||0);
   const committed=Boolean(publication.store_acknowledged_at)&&storedStamp===builderStamp?1:0;
   return {built,published,committed,reason:publication.store_last_error||''};
  };
  const storeFrames=socket.candle_store?.per_symbol?.[symbol]||p.candle_store?.per_symbol?.[symbol]||{};
  const boundaryFor=(tf)=>{
   const frame=storeFrames[tf]||{};
   const historyStamp=Number(frame.history_latest_completed_timestamp||0);
   const liveStart=Number(frame.socket_earliest_completed_timestamp||0);
   const interval=Number.parseInt(tf,10);
   const stamp=value=>value>0?new Date(value*1000).toLocaleString('en-IN',{timeZone:'Asia/Kolkata',day:'2-digit',month:'short',hour:'2-digit',minute:'2-digit',hour12:false}):'—';
   if(!historyStamp&&!liveStart)return '<span class="store-boundary neutral">NO HISTORY / LIVE DATA</span>';
   if(!historyStamp)return '<span class="store-boundary neutral" title="No historical candle timestamp is available">HISTORY NOT FOUND</span><small>Live starts '+stamp(liveStart)+'</small>';
   if(!liveStart)return '<span class="store-boundary neutral">WAITING FOR LIVE</span><small>History ends '+stamp(historyStamp)+'</small>';
   const historyDate=new Date(historyStamp*1000).toLocaleDateString('en-CA',{timeZone:'Asia/Kolkata'});
   const liveDate=new Date(liveStart*1000).toLocaleDateString('en-CA',{timeZone:'Asia/Kolkata'});
   if(historyDate!==liveDate)return '<span class="store-boundary neutral">SESSION BREAK</span><small>'+stamp(historyStamp)+' → '+stamp(liveStart)+'</small>';
   const delta=liveStart-historyStamp;
   if(delta<=0)return '<span class="store-boundary warn">OVERLAP / ORDER CHECK</span><small>'+stamp(historyStamp)+' → '+stamp(liveStart)+'</small>';
   const missing=Math.max(0,Math.round(delta/(interval*60))-1);
   return missing===0
    ?'<span class="store-boundary pass">CONTIGUOUS · 0 GAP</span><small>'+stamp(historyStamp)+' → '+stamp(liveStart)+'</small>'
    :'<span class="store-boundary warn">GAP · '+missing+' '+tf.toUpperCase()+' INTERVAL'+(missing===1?'':'S')+'</span><small>'+stamp(historyStamp)+' → '+stamp(liveStart)+'</small>';
  };
  for(const tf of ['1m','5m','15m']){
   const candle=item.candles?.[tf]||{};
   const diag=candle.construction_diagnostic||{};
   if(tf==='15m'&&diag.required_for_scanner===false)continue;
   const metrics=publicationFor(tf);
   const boundary=boundaryFor(tf);
   storePublicationRows.push('<tr><td class="construction-symbol"><b>'+escHtml(symbol)+'</b></td><td>'+tf.toUpperCase()+'</td><td class="indicator-number">'+metrics.built+'</td><td class="indicator-number">'+metrics.published+'</td><td class="indicator-number" title="'+escHtml(metrics.reason||'1 means latest builder output timestamp is present in store; 0 means not confirmed')+'">'+metrics.committed+'</td><td class="store-boundary-cell">'+boundary+'</td></tr>');
  }
 });
 const constructionBody=$('candle-construction-table');
 if(constructionBody)constructionBody.innerHTML=constructionRows.join('')||'<tr><td colspan="4" class="empty-cell">No candle construction diagnostics available.</td></tr>';
 const storePublicationBody=$('candle-store-publication-table');
 if(storePublicationBody)storePublicationBody.innerHTML=storePublicationRows.join('')||'<tr><td colspan="6" class="empty-cell">No Candle Store publication diagnostics available.</td></tr>';

 const transportGrid=$('datafeed-transport-health');
 if(transportGrid){
  const fields=[
   ['Connection',flag(transportDiag.connected??p.transport_connected),'FYERS WebSocket transport'],
   ['Recovery required',flag(transportDiag.recovery_required??p.recovery_required),'Recovery gate'],
   ['Reconnect gap',flag(transportDiag.reconnect_gap_detected??p.reconnect_gap_detected),'Observed reconnect discontinuity'],
   ['L1 queue gap',flag(transportDiag.local_queue_data_gap??socket.local_queue_data_gap),'Market quote queue'],
   ['Depth queue gap',flag(transportDiag.depth_queue_data_gap??socket.depth_queue_data_gap),'Optional depth queue'],
   ['Feed generation',transportDiag.feed_generation??socket.feed_generation??'—','Current transport generation'],
   ['Last error',transportDiag.last_error||socket.last_error||'None reported','Latest transport error detail']
  ];
  const transportTone=(label,value)=>{const v=String(value).toUpperCase();if(label==='Connection')return ['TRUE','CONNECTED','HEALTHY','YES'].some(x=>v.includes(x))?'PASS':'CHECK';if(label==='Recovery required'||label==='Reconnect gap'||label==='L1 queue gap'||label==='Depth queue gap')return ['TRUE','YES','REQUIRED','DETECTED'].some(x=>v.includes(x))?'CHECK':'PASS';if(label==='Last error')return v==='NONE REPORTED'?'PASS':'CHECK';return 'INFO';};
  transportGrid.innerHTML=fields.map(([label,value,meaning])=>'<tr><td><b>'+escHtml(label)+'</b></td><td>'+escHtml(value)+'</td><td><span class="candle-clean-state '+(transportTone(label,value)==='PASS'?'pass':transportTone(label,value)==='CHECK'?'pending':'')+'">'+transportTone(label,value)+'</span> <small>'+escHtml(meaning)+'</small></td></tr>').join('');
 }
 const quoteStore=p.quote_snapshot_store||{};
 const quoteStoreStatus=String(quoteStore.status||'STOPPED').replaceAll('_',' ');
 const quoteStoreExpected=Number(quoteStore.symbols_expected||0);
 const quoteStoreFresh=Number(quoteStore.symbols_fresh||0);
 const quoteStoreUpdated=quoteStore.last_poll_at?new Date(Number(quoteStore.last_poll_at)*1000).toLocaleTimeString('en-IN',{hour:'2-digit',minute:'2-digit',second:'2-digit'}):'NO POLL YET';
 set('quote-snapshot-store-status',quoteStoreStatus);
 set('quote-snapshot-store-coverage','FRESH '+quoteStoreFresh+'/'+quoteStoreExpected+' · MAX AGE '+Number(quoteStore.max_quote_age_seconds||15)+'s');
 set('quote-snapshot-store-updated','LAST POLL '+quoteStoreUpdated+' · NEW QUOTES '+Number(quoteStore.new_quote_count||0));
 set('quote-snapshot-store-reason',quoteStore.last_error||quoteStore.reason||'Read-only quote cache; scanner reads this store, not the socket implementation.');
 const quoteRows=Array.isArray(quoteStore.per_symbol)?quoteStore.per_symbol:[];
 const quoteTable=$('quote-snapshot-store-table');
 if(quoteTable){
  quoteTable.innerHTML=quoteRows.map(row=>{
   const status=String(row.status||'WAITING').toUpperCase();
   const tone=status==='FRESH'?'pass':status==='STALE'?'pending':'';
   const age=num(row.snapshot_age_seconds);
   const received=fmtTime(row.received_at);
   return '<tr><td class="construction-symbol"><b>'+escHtml(row.symbol)+'</b></td><td><span class="candle-clean-state '+tone+'">'+escHtml(status)+'</span></td><td class="indicator-number">'+escHtml(money(row.ltp))+'</td><td class="indicator-number">'+escHtml(money(row.bid))+'</td><td class="indicator-number">'+escHtml(money(row.ask))+'</td><td class="indicator-number">'+escHtml(compact(row.spread))+'</td><td class="indicator-number">'+escHtml(pct(row.spread_pct))+'</td><td class="indicator-number">'+(age===null?'—':age.toFixed(1)+'s')+'</td><td>'+escHtml(received)+'</td></tr>';
  }).join('')||'<tr><td colspan="9" class="empty-cell">No quote symbols are configured.</td></tr>';
 }
 const rolling=p.rolling_indicators||{};
 const rollingSymbols=rolling.symbols||{};
 const preloadSymbols=p.rolling_history_preload?.symbols||{};
 const rollingUniverse=[...new Set([
  ...(Array.isArray(p.rolling_indicator_universe)?p.rolling_indicator_universe:[]),
  ...Object.keys(rollingSymbols)
])].sort();
 const rollingReady=rollingUniverse.filter(symbol=>String(rollingSymbols[symbol]?.status||'').toUpperCase()==='READY').length;
 const rollingErrors=rollingUniverse.filter(symbol=>String(rollingSymbols[symbol]?.status||'').toUpperCase()==='ERROR').length;
 const rollingWarming=Math.max(0,rollingUniverse.length-rollingReady-rollingErrors);
 const preloadReady=rollingUniverse.filter(symbol=>String(preloadSymbols[symbol]?.rolling_seed_status||'').toUpperCase()==='READY').length;
 const storeCommitted=rollingUniverse.filter(symbol=>String(preloadSymbols[symbol]?.intraday_store_commit_status||'').toUpperCase()==='COMMITTED').length;
 const snapshotUpdated=rolling.last_processed_at?new Date(rolling.last_processed_at).toLocaleTimeString('en-IN',{hour:'2-digit',minute:'2-digit',second:'2-digit'}):'NO PROCESSED SNAPSHOT';
 set('rolling-indicator-summary',String(rolling.status||'STOPPED').toUpperCase()+' · READY '+rollingReady+'/'+rollingUniverse.length+' · SEED READY '+preloadReady+' · STORE COMMITTED '+storeCommitted+' · WARMING '+rollingWarming+' · ERROR '+rollingErrors+' · UPDATED '+snapshotUpdated);
 const indicatorValue=(value,digits=2)=>{
  if(value===null||value===undefined||value==='')return '—';
  const number=Number(value);
  return Number.isFinite(number)?number.toFixed(digits):'—';
 };
 const indicatorTime=value=>{
  const number=Number(value);
  return Number.isFinite(number)&&number>0?new Date(number*1000).toLocaleTimeString('en-IN',{hour:'2-digit',minute:'2-digit'}):'—';
 };
 const indicatorUpdated=value=>{
  if(!value)return '—';
  const date=new Date(value);
  return Number.isNaN(date.getTime())?'—':date.toLocaleTimeString('en-IN',{hour:'2-digit',minute:'2-digit',second:'2-digit'});
 };
 const rollingLag=(builder,processed,interval)=>{
  if(builder===null||builder===undefined)return 'WAIT';
  if(processed===null||processed===undefined)return 'NOT PROCESSED';
  const delta=Number(builder)-Number(processed);
  return delta<=0?'0 bars':Math.ceil(delta/interval)+' bars';
 };
 const indicatorBody=$('rolling-indicator-table');
 const scannerHistoryRank={READY:0,RUNNING:1,WAITING:2,NOT_STARTED:3,FAILED:4,ERROR:5};
 const orderedRollingUniverse=[...rollingUniverse].sort((left,right)=>{
  const leftStatus=String(preloadSymbols[left]?.intraday_status||'WAITING').toUpperCase();
  const rightStatus=String(preloadSymbols[right]?.intraday_status||'WAITING').toUpperCase();
  const rank=(value)=>scannerHistoryRank[value]??99;
  return rank(leftStatus)-rank(rightStatus)||left.localeCompare(right);
 });
 if(indicatorBody)indicatorBody.innerHTML=orderedRollingUniverse.map(symbol=>{
  const item=rollingSymbols[symbol]||{};
  const preload=preloadSymbols[symbol]||{};
  const status=String(item.status||(rolling.worker_alive?'WARMING':'WAITING')).toUpperCase();
  const stateClass=status==='READY'?'ready':status==='ERROR'?'error':'warming';
  const scannerStatus=String(preload.intraday_status||'WAITING').toUpperCase();
  const seedStatus=String(item.history_seed_status||preload.rolling_seed_status||'WAITING').toUpperCase();
  const fiveCount=item.five_minute_count??preload.rolling_seed_5m_count??'—';
  const fifteenCount=item.fifteen_minute_count??preload.rolling_seed_15m_count??'—';
  const seedError=item.history_seed_error||preload.rolling_seed_error||item.last_error||'';
  const scannerError=preload.intraday_error||'';
  const readinessReason=item.readiness_reason||'';
  const indicatorDiagnostics=item.indicator_diagnostics||{};
  const indicatorDiagnostic=(name)=>{
   const diagnostic=indicatorDiagnostics[name]||{};
   const status=String(diagnostic.status||'UNKNOWN');
   const reason=diagnostic.reason||'';
   const detail=Object.entries(diagnostic)
    .filter(([key,value])=>!['status','reason'].includes(key)&&value!==null&&value!==undefined&&value!=='')
    .map(([key,value])=>key.replaceAll('_',' ')+' '+value).join(' · ');
   return [name.toUpperCase()+' '+status,reason,detail].filter(Boolean).join(' · ');
  };
  const indicatorDiagnosticSummary=['ema20','atr14','vwap','relative_volume20','adx14']
   .map(name=>{
    const diagnostic=indicatorDiagnostics[name]||{};
    return name.toUpperCase()+' '+(diagnostic.status==='AVAILABLE'?'OK':diagnostic.reason||diagnostic.status||'UNKNOWN');
   }).join(' · ');
  const requestStatus=String(preload.intraday_request_status||'UNKNOWN');
  const requestError=preload.intraday_request_error||'';
  const requestStarted=preload.intraday_request_started_at||'—';
  const requestFailureStage=preload.intraday_request_failure_stage||'—';
  const requestErrorType=preload.intraday_request_error_type||'—';
  const providerStatus=preload.intraday_provider_status||'—';
  const providerCode=preload.intraday_provider_code??'—';
  const providerMessage=preload.intraday_provider_message||'—';
  const providerRows=preload.intraday_provider_rows??'—';
  const uniqueRows=preload.intraday_provider_unique_candles??'—';
  const persistedRows=preload.intraday_readback_rows??'—';
  const validFive=preload.intraday_valid_regular_5m_rows??'—';
  const derivedFifteen=preload.intraday_derived_complete_15m_rows??'—';
  const continuityStatus=preload.intraday_history_continuity_status||'UNKNOWN';
  const continuityError=preload.intraday_history_continuity_error||'';
  const storeCommitStatus=preload.intraday_store_commit_status||'UNKNOWN';
  const storeFiveStatus=preload.intraday_store_5m_publication_status||'UNKNOWN';
  const storeFifteenStatus=preload.intraday_store_15m_publication_status||'UNKNOWN';
  const storeFiveRows=preload.intraday_store_5m_committed_rows??'—';
  const storeFifteenRows=preload.intraday_store_15m_committed_rows??'—';
  const persistStatus=preload.intraday_persistence_status||'UNKNOWN';
  const readStatus=preload.intraday_readback_status||'UNKNOWN';
  const readError=preload.intraday_readback_error||'';
  const dailyError=preload.daily_error||'';
  const fetchSeconds=preload.intraday_fetch_duration_seconds??'—';
  const readSeconds=preload.intraday_readback_duration_seconds??'—';
  const detail=[status,readinessReason,seedStatus,'5m '+fiveCount,'15m '+fifteenCount,
    'request '+requestStatus,'provider rows '+providerRows+' (unique '+uniqueRows+')',
    'SQLite persist '+persistStatus,'SQLite readback '+readStatus+' rows '+persistedRows,
    'valid 5m '+validFive,'derived 15m '+derivedFifteen,
    'continuity '+continuityStatus,'store '+storeCommitStatus+' (5m '+storeFiveStatus+' / 15m '+storeFifteenStatus+')',
    'committed rows '+storeFiveRows+' / '+storeFifteenRows,continuityError,
    'fetch '+fetchSeconds+'s','readback '+readSeconds+'s',
    requestError,readError,dailyError,seedError,scannerError].filter(Boolean).join(' · ');
  return '<tr><td><b>'+escHtml(symbol.replace(/^NSE:/,''))+'</b></td>'+
   '<td><span class="rolling-indicator-state '+stateClass+'" title="'+escHtml(detail||'No diagnostic detail reported')+'">'+escHtml(status)+'</span></td>'+
   '<td title="'+escHtml(scannerError||'Scanner 20-session history validation')+'">'+escHtml(scannerStatus)+'</td>'+
   '<td title="'+escHtml(seedError||'Rolling indicator seed readiness')+'">'+escHtml(seedStatus)+'</td>'+
   '<td>'+escHtml('5m '+fiveCount+' · 15m '+fifteenCount)+'</td>'+
   '<td class="indicator-number" title="'+escHtml(indicatorDiagnostic('adx14'))+'">'+indicatorValue(item.adx14)+'</td>'+
   '<td class="indicator-number" title="'+escHtml(indicatorDiagnostic('ema20'))+'">'+indicatorValue(item.ema20)+'</td>'+
   '<td class="indicator-number" title="'+escHtml(indicatorDiagnostic('atr14'))+'">'+indicatorValue(item.atr14,3)+'</td>'+
   '<td class="indicator-number" title="'+escHtml(indicatorDiagnostic('vwap'))+'">'+indicatorValue(item.vwap)+'</td>'+
   '<td class="indicator-number" title="'+escHtml(indicatorDiagnostic('relative_volume20'))+'">'+indicatorValue(item.relative_volume20,2)+'</td>'+
   '<td title="'+escHtml(item.latest_5m_timestamp?new Date(Number(item.latest_5m_timestamp)*1000).toLocaleString('en-IN'):'No completed 5m candle')+'">'+indicatorTime(item.latest_5m_timestamp)+'</td>'+
   '<td title="'+escHtml(item.latest_15m_timestamp?new Date(Number(item.latest_15m_timestamp)*1000).toLocaleString('en-IN'):'No completed 15m candle')+'">'+indicatorTime(item.latest_15m_timestamp)+'</td>'+
   '<td>'+indicatorUpdated(item.updated_at)+'</td>'+
   '<td title="'+escHtml('Builder/rolling comparison · feed generation '+(item.builder_feed_generation??'—')+'/'+(item.processed_feed_generation??'—'))+'"><b>'+escHtml(item.rolling_sync_status||'WAITING')+'</b></td>'+
   '<td title="'+escHtml('Latest completed candle timestamps published by builder')+'">'+escHtml(indicatorTime(item.builder_latest_5m_timestamp)+' / '+indicatorTime(item.builder_latest_15m_timestamp))+'</td>'+
   '<td title="'+escHtml('Latest completed candle timestamps incorporated by rolling worker')+'">'+escHtml(indicatorTime(item.processed_latest_5m_timestamp)+' / '+indicatorTime(item.processed_latest_15m_timestamp))+'</td>'+
   '<td>'+escHtml(rollingLag(item.builder_latest_5m_timestamp,item.processed_latest_5m_timestamp,300)+' / '+rollingLag(item.builder_latest_15m_timestamp,item.processed_latest_15m_timestamp,900))+'</td>'+
   '<td title="'+escHtml('Pending updates 5m '+(item.pending_5m_updates??0)+' · 15m '+(item.pending_15m_updates??0)+' · queue depth '+(item.rolling_queue_depth??0)+' · pending age '+(item.pending_age_seconds??'—')+'s · processing lag '+(item.processing_lag_seconds??'—')+'s')+'">'+escHtml((item.rolling_queue_status||'—')+' · '+(item.pending_5m_updates??0)+'/'+(item.pending_15m_updates??0))+'</td>'+
   '<td title="'+escHtml('5m gaps '+JSON.stringify(item.five_minute_gaps||{})+' · 15m gaps '+JSON.stringify(item.fifteen_minute_gaps||{}))+'">'+escHtml((item.five_minute_gaps?.missing_intervals??'—')+' / '+(item.fifteen_minute_gaps?.missing_intervals??'—'))+'</td>'+
   '<td title="'+escHtml('Repeated candle updates / corrected candle updates')+'">'+escHtml((item.duplicate_update_count??0)+' / '+(item.corrected_update_count??0))+'</td>'+
   '<td class="rolling-preload-diagnostic" title="'+escHtml([
    'Request '+requestStatus+' @ '+requestStarted,
    'FYERS '+providerStatus+' / code '+providerCode+' / '+requestFailureStage+' / '+requestErrorType,
    'Message '+(providerMessage!=='—'?providerMessage:(requestError||'—')),
    'Provider '+(preload.intraday_request_source||'—')+' rows '+providerRows+' / unique '+uniqueRows+' / duplicates '+(preload.intraday_duplicate_rows_collapsed??'—'),
    'SQLite '+persistStatus+' / readback '+readStatus+' / rows '+persistedRows+(readError?' / '+readError:''),
    'Seed valid 5m '+validFive+' / derived 15m '+derivedFifteen,
    'Session continuity '+continuityStatus+(continuityError?' / '+continuityError:''),
    'Candle Store commit '+storeCommitStatus+' / 5m '+storeFiveStatus+' '+storeFiveRows+' rows / 15m '+storeFifteenStatus+' '+storeFifteenRows+' rows',
    'Timing fetch '+fetchSeconds+'s / readback '+readSeconds+'s',
    'Indicator '+status+(readinessReason?' / '+readinessReason:''),
    'Indicator diagnostics '+indicatorDiagnosticSummary,
    'Rolling seed '+seedStatus+(seedError?' / '+seedError:''),
    'Scanner '+scannerStatus+(scannerError?' / '+scannerError:''),
    dailyError?'Daily '+dailyError:''
   ].filter(Boolean).join(' · '))+'">'+escHtml('REQ '+requestStatus+' · FYERS '+providerStatus+'/'+providerCode+' · '+requestFailureStage+' · '+(providerMessage!=='—'?providerMessage:(requestError||'—'))+' · SQL '+persistStatus+'/'+readStatus+' ('+persistedRows+') · CONT '+continuityStatus+' · STORE '+storeCommitStatus+' ('+storeFiveRows+'/'+storeFifteenRows+') · SEED '+seedStatus+' · '+validFive+'×5m/'+derivedFifteen+'×15m · '+fetchSeconds+'s/'+readSeconds+'s · IND '+indicatorDiagnosticSummary)+'</td></tr>';
 }).join('')||'<tr><td colspan="21" class="empty-cell">No instruments are configured for the rolling indicator monitor.</td></tr>';
 const healthBody=$('datafeed-symbol-health');
 const summaryBody=$('datafeed-socket-summary');
 const socketStats=socketRows.reduce((acc,item)=>{
  const pipe=item.candle_pipeline||{},continuity=item.local_1m_session_continuity||{};
  acc.callbacks+=Number(item.raw_callback_count||0);
  acc.accepted+=Number(pipe.accepted_trade_updates||0);
  acc.built+=Number(pipe.one_minute_bars_created||0);
  acc.rejected+=Number(pipe.rejected_trade_updates||0);
  acc.feedGaps+=Number(continuity.recent_feed_gap_minutes||0);
  acc.unconfirmed+=Number(continuity.recent_unconfirmed_minutes||0);
  acc.noTrade+=Number(continuity.recent_no_trade_minutes||0);
  return acc;
 },{callbacks:0,accepted:0,built:0,rejected:0,feedGaps:0,unconfirmed:0,noTrade:0});
 if(summaryBody)summaryBody.innerHTML=[
  ['Symbols receiving callbacks',socketRows.filter(item=>Number(item.raw_callback_count||0)>0).length+' / '+(expected||socketRows.length)],
  ['Raw callbacks',socketStats.callbacks.toLocaleString('en-IN')],
  ['Accepted updates',socketStats.accepted.toLocaleString('en-IN')],
  ['1m bars built',socketStats.built.toLocaleString('en-IN')],
  ['Rejected updates',socketStats.rejected.toLocaleString('en-IN')],
  ['Recent missing minutes','Feed gap '+socketStats.feedGaps+' · No trade '+socketStats.noTrade+' · Unconfirmed '+socketStats.unconfirmed]
 ].map(([label,value])=>'<div class="socket-summary-card"><small>'+escHtml(label)+'</small><b>'+escHtml(value)+'</b></div>').join('');
 if(healthBody)healthBody.innerHTML=socketRows.map(item=>{
  const callbackAt=Number(item.last_raw_callback_at);
  const callbackTime=Number.isFinite(callbackAt)&&callbackAt>0?new Date(callbackAt*1000).toLocaleTimeString('en-IN',{hour:'2-digit',minute:'2-digit',second:'2-digit'}):'—';
  const pipeline=item.candle_pipeline||{};
  const types=pipeline.messages_by_type||{};
  const tradeMessages=Number(types.sf||0)+Number(types['if']||0);
  const reasons=Object.entries(pipeline.rejections_by_reason||{}).map(([reason,count])=>reason+' × '+count).join(', ');
  const continuity=item.local_1m_session_continuity||{};
  const completed=Number(continuity.recent_completed_minutes||0);
  const noTrade=Number(continuity.recent_no_trade_minutes||0);
  const feedGap=Number(continuity.recent_feed_gap_minutes||0);
  const unconfirmed=Number(continuity.recent_unconfirmed_minutes||0);
  const forming=Number(continuity.recent_forming_minutes||0);
  const missing=Number(continuity.recent_missing_minutes||0);
  const sub=String(item.subscription_call_status||'NOT_REQUESTED').replaceAll('_',' ');
  const rejected=Number(pipeline.rejected_trade_updates||0);
  const state=feedGap>0?'FEED GAP OBSERVED':rejected>0?'TICK REJECTIONS':unconfirmed>0?'UNCONFIRMED INTERVALS':'NO CONFIRMED GAP';
  const tone=feedGap>0||rejected>0?'warn':unconfirmed>0?'muted':'good';
  const detail=[
   ['Subscription call',sub+(item.subscription_call_method?' · '+item.subscription_call_method:'')],
   ['Callbacks',Number(item.raw_callback_count||0)],
   ['sf / if updates',Number(types.sf||0)+' / '+Number(types['if']||0)],
   ['Accepted updates',Number(pipeline.accepted_trade_updates||0)],
   ['1m bars built',Number(pipeline.one_minute_bars_created||0)],
   ['Rejected updates',rejected+(reasons?' · '+reasons:'')],
   ['Recent source coverage',completed+' completed · '+unconfirmed+' unconfirmed · '+noTrade+' no-trade/missing · '+feedGap+' feed gaps · '+forming+' forming now'],
   ['Last callback',(item.last_raw_callback_message_type||'—')+' · '+callbackTime],
   ['Last exchange timestamp',fmtTime(pipeline.last_exchange_timestamp)],
   ['Subscription error',item.subscription_call_error_type||'None']
  ];
  return '<details class="socket-symbol-card"><summary><span class="socket-symbol-name">'+escHtml(item.symbol)+'</span><span class="socket-symbol-status '+tone+'">'+escHtml(state)+'</span><span class="socket-symbol-metrics">'+Number(item.raw_callback_count||0)+' callbacks · '+Number(pipeline.accepted_trade_updates||0)+' accepted · '+Number(pipeline.one_minute_bars_created||0)+' 1m bars</span><span class="socket-symbol-gap">Missing '+missing+' <i>(unconfirmed '+unconfirmed+')</i></span></summary><div class="socket-symbol-detail-grid">'+detail.map(([label,value])=>'<div><small>'+escHtml(label)+'</small><b>'+escHtml(value)+'</b></div>').join('')+'</div><p class="socket-diagnostic-note">Unconfirmed means the available diagnostics cannot establish whether this interval had no trade or a feed interruption. It is not proof of socket data loss.</p></details>';
 }).join('')||'<div class="empty-cell">No per-symbol socket diagnostics yet.</div>';
}
async function startFreshDataFeedCheck(){
 const button=$('datafeed-start-check');
 if(button?.disabled)return;
 if(button){button.disabled=true;button.textContent='Starting…';}
 try{
  const result=await api('/api/data-feed/quality/start',{method:'POST'},12000);
  set('datafeed-check-status',result.status||'RUNNING');
  set('datafeed-check-progress','0 / '+(result.expected_symbols??'—'));
  set('datafeed-check-reason',result.message||'Fresh observation started; waiting for new FYERS socket quotes.');
  toast(result.message||'Fresh data-feed observation started.');
  await refreshDataFeedQuality();
 }catch(error){
  set('datafeed-check-reason','Unable to start fresh check: '+error.message);
  toast('Fresh data check could not start: '+error.message);
 }finally{
  if(button){button.disabled=false;button.textContent='Start fresh check';}
 }
}
async function refreshStartupAlignment(){
 try{
  const p=await api('/api/startup/alignment',{},8000);
  const socketResult=p.socket?.start_result||{};
  const socketStatus=String(p.socket?.status||'—')+' · '+String(p.socket?.start_result_status||'NO RESULT')
   +' · CONNECTED '+(socketResult.connected===true?'YES':socketResult.connected===false?'NO':'—')
   +' · WORKER '+(socketResult.worker_alive===true?'ALIVE':socketResult.worker_alive===false?'STOPPED':'—');
  const history=p.history_worker||{};
  const historyStatus=String(history.status||p.history?.status||'—')
   +' · WORKER '+(history.worker_alive===true?'ALIVE':history.worker_alive===false?'STOPPED':'—')
   +' · EQUITIES '+(history.completed_equities??'—')+'/'+(history.expected_equities??'—');
  set('startup-alignment-status',String(p.status||'UNKNOWN').replaceAll('_',' '));
  set('startup-boundary-at',p.boundary_at?formatReportTimestamp(p.boundary_at):'NOT SCHEDULED');
  set('startup-socket-status',socketStatus);
  set('startup-history-status',historyStatus);
  const detail=p.scheduler_error||p.socket?.start_invocation_error||p.history?.start_invocation_error
   ||(p.shutdown_requested?'Shutdown requested':p.dispatch_pending?'Dispatch scheduler active':'Independent worker starts are tracked separately.');
  set('startup-dispatch-detail',detail);
 }catch(error){
  set('startup-alignment-status','DIAGNOSTICS UNAVAILABLE');
  set('startup-dispatch-detail',error.message||'Startup alignment snapshot unavailable.');
 }
}
async function refreshDataFeedQuality(){
 refreshStartupAlignment();
 const requestSeq=++panelRequestSeq.datafeed;
 let payload;
 try{payload=await api('/api/data-feed/quality',{},10000);}
 catch(error){if(requestSeq===panelRequestSeq.datafeed){const meta=state.snapshotMeta.datafeed||{receivedAt:Date.now(),sourceAt:null,detail:'feed / candle diagnostics'};meta.unavailable=true;state.snapshotMeta.datafeed=meta;const badge=$('snapshot-datafeed-freshness');if(badge){badge.dataset.state='stale';badge.textContent='UNAVAILABLE · LAST SUCCESSFUL SNAPSHOT RETAINED · '+error.message;}set('datafeed-reason','Feed quality request failed; displayed snapshot is not current: '+error.message);}return;}
 if(requestSeq!==panelRequestSeq.datafeed)return;
 try{renderDataFeedQuality(payload);}
 catch(error){set('datafeed-reason','Candle diagnostics display error: '+error.message);}
}

function formatReportTimestamp(value){
 if(!value)return'—';
 const date=new Date(value);
 if(Number.isNaN(date.getTime()))return'—';
 return new Intl.DateTimeFormat('en-IN',{timeZone:'Asia/Kolkata',day:'2-digit',month:'short',year:'numeric',hour:'2-digit',minute:'2-digit',second:'2-digit',hour12:false}).format(date)+' IST';
}
function stopHistoricalTradePlayback(){
 if(state.historicalTradeChartTimer!==null){window.clearInterval(state.historicalTradeChartTimer);state.historicalTradeChartTimer=null;}
 state.historicalTradeChartPlaying=false;
}
function renderHistoricalTradeChart(trade,index){
 const host=$('historical-trade-chart');
 const title=$('historical-trade-chart-title');
 const meta=$('historical-trade-chart-meta');
 const badge=$('historical-trade-chart-status');
 if(!host)return;
 const bindButton=(id,handler)=>{
  const button=$(id);
  if(button&&!button.dataset.bound){button.dataset.bound='1';button.addEventListener('click',handler);}
 };
 const bindControls=()=>{
  bindButton('historical-trade-chart-zoom-in',()=>{state.historicalTradeChartScale=Math.min(2.4,(Number(state.historicalTradeChartScale)||1)+.2);renderHistoricalTradeChart(state.selectedHistoricalTrade,state.selectedHistoricalTradeIndex||0);});
  bindButton('historical-trade-chart-zoom-out',()=>{state.historicalTradeChartScale=Math.max(.6,(Number(state.historicalTradeChartScale)||1)-.2);renderHistoricalTradeChart(state.selectedHistoricalTrade,state.selectedHistoricalTradeIndex||0);});
  bindButton('historical-trade-chart-zoom-reset',()=>{state.historicalTradeChartScale=1;renderHistoricalTradeChart(state.selectedHistoricalTrade,state.selectedHistoricalTradeIndex||0);});
  bindButton('historical-trade-chart-full',()=>{stopHistoricalTradePlayback();state.historicalTradeChartMode='full';renderHistoricalTradeChart(state.selectedHistoricalTrade,state.selectedHistoricalTradeIndex||0);});
  bindButton('historical-trade-chart-playback',()=>{stopHistoricalTradePlayback();state.historicalTradeChartMode='playback';state.historicalTradeChartVisibleBars=1;renderHistoricalTradeChart(state.selectedHistoricalTrade,state.selectedHistoricalTradeIndex||0);});
  bindButton('historical-trade-chart-play-pause',()=>{
   if(state.historicalTradeChartPlaying){stopHistoricalTradePlayback();renderHistoricalTradeChart(state.selectedHistoricalTrade,state.selectedHistoricalTradeIndex||0);return;}
   const current=state.selectedHistoricalTrade;
   const total=Number(state.historicalTradeChartPlaybackTotal)||0;
   if(!total)return;
   if(state.historicalTradeChartVisibleBars>=total)state.historicalTradeChartVisibleBars=1;
   state.historicalTradeChartPlaying=true;
   const advance=()=>{
    const count=Number(state.historicalTradeChartPlaybackTotal)||0;
    state.historicalTradeChartVisibleBars=Math.min(count,(Number(state.historicalTradeChartVisibleBars)||1)+1);
    if(state.historicalTradeChartVisibleBars>=count)stopHistoricalTradePlayback();
    renderHistoricalTradeChart(state.selectedHistoricalTrade,state.selectedHistoricalTradeIndex||0);
   };
   const delay=Math.max(80,700/(Number(state.historicalTradeChartSpeed)||1));
   state.historicalTradeChartTimer=window.setInterval(advance,delay);
   renderHistoricalTradeChart(current,state.selectedHistoricalTradeIndex||0);
  });
  bindButton('historical-trade-chart-step-back',()=>{stopHistoricalTradePlayback();state.historicalTradeChartMode='playback';state.historicalTradeChartVisibleBars=Math.max(1,(Number(state.historicalTradeChartVisibleBars)||1)-1);renderHistoricalTradeChart(state.selectedHistoricalTrade,state.selectedHistoricalTradeIndex||0);});
  bindButton('historical-trade-chart-step-forward',()=>{stopHistoricalTradePlayback();state.historicalTradeChartMode='playback';const count=Number(state.historicalTradeChartPlaybackTotal)||1;state.historicalTradeChartVisibleBars=Math.min(count,(Number(state.historicalTradeChartVisibleBars)||1)+1);renderHistoricalTradeChart(state.selectedHistoricalTrade,state.selectedHistoricalTradeIndex||0);});
  const speed=$('historical-trade-chart-speed');
  if(speed&&!speed.dataset.bound){speed.dataset.bound='1';speed.addEventListener('change',()=>{
   state.historicalTradeChartSpeed=Number(speed.value)||1;
   if(state.historicalTradeChartPlaying){stopHistoricalTradePlayback();const play=$('historical-trade-chart-play-pause');if(play)play.click();}
  });}
 };
 bindControls();
 if(!trade){
  stopHistoricalTradePlayback();const playbackControls=$('historical-trade-playback-controls');if(playbackControls)playbackControls.hidden=true;state.selectedHistoricalTrade=null;
  if(title)title.textContent='Select a completed trade';
  if(meta)meta.textContent='Choose a row in the historical replay ledger.';
  if(badge)badge.textContent='NO TRADE SELECTED';
  const evidenceNode=$('historical-trade-entry-evidence');if(evidenceNode)evidenceNode.textContent='Select a closed trade to inspect its original signal and indicator validation.';
  const outcomeNode=$('historical-trade-outcome-details');if(outcomeNode)outcomeNode.textContent='No trade selected.';
  host.innerHTML='<div class="empty-cell">No closed replay trade is selected.</div>';
  return;
 }
 state.selectedHistoricalTrade=trade;
 const earlyEvidence=$('historical-trade-entry-evidence');
 if(earlyEvidence){const evidence=asObject(trade.entry_decision_evidence);const parameters=asObject(trade.entry_parameter_snapshot);const combined={decision_evidence:evidence,all_entry_parameters:parameters};earlyEvidence.textContent=Object.keys(evidence).length||Object.keys(parameters).length?JSON.stringify(combined,null,2):'Original entry indicator and validation evidence was not included in this report.';}
 const earlyOutcome=$('historical-trade-outcome-details');
 if(earlyOutcome){const netValue=num(trade.net_pnl);const label=netValue===null?'OUTCOME UNKNOWN':netValue>0?'WIN':netValue<0?'LOSS':'BREAKEVEN';const details=[['Outcome',label],['Entry price',money(trade.entry)],['Exit price',money(trade.exit)],['Initial stop',money(trade.initial_stop)],['Final stop',money(trade.stop)],['Quantity',String(trade.qty??'—')],['Exit reason',String(trade.exit_reason||'UNKNOWN').replaceAll('_',' ')],['Gross P&L',money(trade.gross_pnl)],['Estimated costs',money(trade.costs)],['Net P&L',money(trade.net_pnl)],['Realised R',formatR(trade.realised_r)]];earlyOutcome.innerHTML=details.map(([k,v])=>'<div class="detail-row"><span>'+esc(k)+'</span><b>'+esc(v)+'</b></div>').join('');}
 const candles=Array.isArray(trade.chart_candles)?trade.chart_candles:[];
 if(!candles.length){
  stopHistoricalTradePlayback();const playbackControls=$('historical-trade-playback-controls');if(playbackControls)playbackControls.hidden=true;
  const evidenceNode=$('historical-trade-entry-evidence');if(evidenceNode){const evidence=asObject(trade.entry_decision_evidence);const parameters=asObject(trade.entry_parameter_snapshot);const combined={decision_evidence:evidence,all_entry_parameters:parameters};evidenceNode.textContent=Object.keys(evidence).length||Object.keys(parameters).length?JSON.stringify(combined,null,2):'Original entry evidence was not included in this report.';}
  if(title)title.textContent=String(trade.symbol||'TRADE')+' · '+String(trade.side||'');
  const candleError=String(trade.chart_candles_error||'').trim();
  if(meta)meta.textContent='Historical candle data is unavailable for this trade.'+(candleError?' Reason: '+candleError:' The replay report did not provide a candle series.');
  if(badge)badge.textContent='CANDLE DATA UNAVAILABLE';
  host.innerHTML='<div class="empty-cell">Historical candle data is unavailable for this trade.</div>';
  return;
 }
 const chartEpoch=value=>{
  if(value===null||value===undefined||value===''||typeof value==='boolean')return NaN;
  let stamp=Number(value);
  if(!Number.isFinite(stamp)||stamp<=0)return NaN;
  if(stamp>10000000000)stamp/=1000;
  return Number.isInteger(stamp)?stamp:NaN;
 };
 const entryTs=chartEpoch(trade.entry_timestamp);
 const exitBarStart=trade.exit_bar_start_timestamp==null||trade.exit_bar_start_timestamp===''
  ?NaN:chartEpoch(trade.exit_bar_start_timestamp);
 const exitTs=Number.isFinite(exitBarStart)?exitBarStart:chartEpoch(trade.exit_timestamp)-300;
 const entryPrice=Number(trade.entry);
 const exitPrice=Number(trade.exit);
 const points=candles.map((c,i)=>({c,i,ts:chartEpoch(c.timestamp),o:Number(c.open),h:Number(c.high),l:Number(c.low),cl:Number(c.close)}))
  .filter(p=>Number.isFinite(p.ts)&&[p.o,p.h,p.l,p.cl].every(Number.isFinite)&&p.h>=Math.max(p.o,p.cl)&&p.l<=Math.min(p.o,p.cl)).sort((a,b)=>a.ts-b.ts);
 if(!points.length){stopHistoricalTradePlayback();const playbackControls=$('historical-trade-playback-controls');if(playbackControls)playbackControls.hidden=true;if(badge)badge.textContent='NO VALID CANDLES';if(meta)meta.textContent='The recorded trade outcome and entry evidence remain available below, but no valid OHLC candles were supplied for its chart.';host.innerHTML='<div class="empty-cell">No valid OHLC candles are available for this trade.</div>';return;}
 const nearest=ts=>Number.isFinite(ts)?points.findIndex(p=>p.ts===ts):-1;
 const entryIndex=nearest(entryTs),exitIndex=nearest(exitTs);
 if(entryIndex<0||exitIndex<entryIndex){stopHistoricalTradePlayback();const playbackControls=$('historical-trade-playback-controls');if(playbackControls)playbackControls.hidden=true;if(badge)badge.textContent='TRADE / CANDLE TIME MISMATCH';if(meta)meta.textContent='The recorded entry or exit time cannot be matched to the supplied five-minute candles. The trade ledger and entry evidence remain available; chart playback is withheld to avoid displaying a misleading candle sequence.';host.innerHTML='<div class="empty-cell">Trade timestamps do not align with the supplied historical candles.</div>';return;}
 const playbackPoints=points.slice(0,exitIndex+1);
 const fullMode=state.historicalTradeChartMode!=='playback';
 const timeline=fullMode?points:playbackPoints;
 const playbackTotal=timeline.length;
 state.historicalTradeChartPlaybackTotal=playbackTotal;
 const visibleCount=fullMode?timeline.length:Math.max(1,Math.min(playbackTotal,Number(state.historicalTradeChartVisibleBars)||1));
 if(!fullMode)state.historicalTradeChartVisibleBars=visibleCount;
 const shown=timeline.slice(0,visibleCount),lastShown=shown[shown.length-1];
 const entryReached=fullMode||visibleCount>entryIndex;
 const exitReached=fullMode||visibleCount>exitIndex;
 const stopActivationTimestamp=item=>Number(item.effective_from_timestamp??item.timestamp);
 const visibleStops=(Array.isArray(trade.stop_history)?trade.stop_history:[]).filter(item=>fullMode||stopActivationTimestamp(item)<=lastShown.ts);
 const levels=shown.flatMap(p=>[p.h,p.l]);
 if(entryReached)levels.push(Number(trade.entry),Number(trade.initial_stop));
 if(exitReached)levels.push(Number(trade.exit));
 visibleStops.forEach(item=>levels.push(Number(item.price)));
 const validLevels=levels.filter(Number.isFinite);
 let low=Math.min(...validLevels),high=Math.max(...validLevels);
 const spread=Math.max(high-low,Math.abs(high)*0.001,0.01),pad=spread*0.10;
 low-=pad;high+=pad;
 const scale=Math.max(.6,Math.min(2.4,Number(state.historicalTradeChartScale)||1));
 const resetButton=$('historical-trade-chart-zoom-reset');if(resetButton)resetButton.textContent=Math.round(scale*100)+'%';
 const left=72,top=28,bottom=370,step=15*scale,candleWidth=7*scale;
 const width=Math.max(980,left+shown.length*step+80),plotRight=left+shown.length*step;
 const y=value=>top+(high-value)/(high-low)*(bottom-top);
 const x=i=>left+i*step+step/2;
 const fmt=value=>Number.isFinite(Number(value))?Number(value).toFixed(2):'—';
 const fmtTime=ts=>new Intl.DateTimeFormat('en-IN',{timeZone:'Asia/Kolkata',hour:'2-digit',minute:'2-digit',hour12:false}).format(new Date(ts*1000));
 const grid=Array.from({length:5},(_,i)=>{
  const value=high-(high-low)*i/4,yy=y(value);
  return '<line class="historical-chart-grid" x1="'+left+'" y1="'+yy.toFixed(1)+'" x2="'+plotRight+'" y2="'+yy.toFixed(1)+'"/><text class="historical-chart-axis" x="'+(left-9)+'" y="'+(yy+4).toFixed(1)+'" text-anchor="end">'+fmt(value)+'</text>';
 }).join('');
 const bars=shown.map((p,i)=>{
  const xx=x(i),up=p.cl>=p.o,bodyTop=y(Math.max(p.o,p.cl)),bodyBottom=y(Math.min(p.o,p.cl));
  const bodyHeight=Math.max(1,bodyBottom-bodyTop);
  const detail=fmtTime(p.ts)+' · O '+fmt(p.o)+' H '+fmt(p.h)+' L '+fmt(p.l)+' C '+fmt(p.cl);
  const postExit=p.ts>=chartEpoch(trade.exit_timestamp);
  return '<g'+(postExit?' opacity="0.58"':'')+'><title>'+esc(detail+(postExit?' · POST-EXIT':' · IN-TRADE'))+'</title><line class="'+(up?'historical-chart-candle-up':'historical-chart-candle-down')+'" x1="'+xx+'" y1="'+y(p.h).toFixed(1)+'" x2="'+xx+'" y2="'+y(p.l).toFixed(1)+'" stroke-width="1.5"/><rect class="'+(up?'historical-chart-candle-up':'historical-chart-candle-down')+'" x="'+(xx-candleWidth/2)+'" y="'+bodyTop.toFixed(1)+'" width="'+candleWidth+'" height="'+bodyHeight.toFixed(1)+'" rx="1"/></g>';
 }).join('');
 const entryX=entryReached?x(entryIndex):null,exitX=exitReached?x(exitIndex):null;
 let activeStop=Number(trade.initial_stop),stopSegments=[];
 shown.forEach((p,i)=>{
  // Stop history belongs to the trade itself; do not project it into the
  // post-exit observation window.
  if(p.ts<entryTs||p.ts>chartEpoch(trade.exit_timestamp)||!entryReached)return;
  visibleStops.forEach(item=>{if(stopActivationTimestamp(item)<=p.ts&&Number.isFinite(Number(item.price)))activeStop=Number(item.price);});
  stopSegments.push(stopSegments.length===0?('M'+x(i).toFixed(1)+' '+y(activeStop).toFixed(1)):('H'+x(i).toFixed(1)+'V'+y(activeStop).toFixed(1)));
 });
 const stopPath=stopSegments.length?'<path class="historical-chart-stop" d="'+stopSegments.join(' ')+'"/>':'';
 const entryPriceLine=entryReached&&Number.isFinite(entryPrice)?'<line class="historical-chart-entry" x1="'+left+'" y1="'+y(entryPrice).toFixed(1)+'" x2="'+plotRight+'" y2="'+y(entryPrice).toFixed(1)+'"/><text class="historical-chart-axis" x="'+(plotRight+8)+'" y="'+(y(entryPrice)-5).toFixed(1)+'">ENTRY '+fmt(entryPrice)+'</text>':'';
 const exitPriceLine=exitReached&&Number.isFinite(exitPrice)?'<line class="historical-chart-exit" x1="'+left+'" y1="'+y(exitPrice).toFixed(1)+'" x2="'+plotRight+'" y2="'+y(exitPrice).toFixed(1)+'"/><text class="historical-chart-axis" x="'+(plotRight+8)+'" y="'+(y(exitPrice)-5).toFixed(1)+'">EXIT '+fmt(exitPrice)+'</text>':'';
 const postExitContext=asObject(trade.chart_post_exit_context);
 const postExitWindowEnd=Number(postExitContext.window_end_timestamp)||chartEpoch(trade.exit_timestamp)+7200;
 const postExitEffectiveEnd=Number(postExitContext.effective_observation_end_timestamp)||postExitWindowEnd;
 const postExitPoints=points.filter(p=>p.ts>=chartEpoch(trade.exit_timestamp)&&p.ts<postExitEffectiveEnd);
 const firstPostExitIndex=shown.findIndex(p=>p.ts>=chartEpoch(trade.exit_timestamp));
 const postExitMarker=firstPostExitIndex>0
  ?'<line class="historical-chart-marker" stroke="#8da6bd" stroke-dasharray="4 4" x1="'+(left+firstPostExitIndex*step)+'" y1="'+top+'" x2="'+(left+firstPostExitIndex*step)+'" y2="'+bottom+'"/><text class="historical-chart-axis" x="'+(left+firstPostExitIndex*step+4)+'" y="17" fill="#8da6bd">POST-EXIT</text>'
  :'';
 const markers=(entryReached?'<line class="historical-chart-marker" stroke="#55c69a" x1="'+entryX+'" y1="'+top+'" x2="'+entryX+'" y2="'+bottom+'"/><text class="historical-chart-axis" x="'+entryX+'" y="17" text-anchor="middle" fill="#55c69a">ENTRY</text>':'')
  +(exitReached?'<line class="historical-chart-marker" stroke="#df7b85" x1="'+exitX+'" y1="'+top+'" x2="'+exitX+'" y2="'+bottom+'"/><text class="historical-chart-axis" x="'+exitX+'" y="17" text-anchor="middle" fill="#df7b85">EXIT</text>':'')
  +postExitMarker;
 const labels=shown.map((p,i)=>i%Math.max(1,Math.ceil(shown.length/9))===0?'<text class="historical-chart-axis" x="'+x(i)+'" y="398" text-anchor="middle">'+fmtTime(p.ts)+'</text>':'').join('');
 host.innerHTML='<svg xmlns="http://www.w3.org/2000/svg" role="img" aria-label="'+(fullMode?'Full historical':'Historical playback')+' five-minute candlestick chart for '+esc(trade.symbol)+' '+esc(trade.side)+' replay trade" width="'+width+'" height="420" viewBox="0 0 '+width+' 420">'+grid+entryPriceLine+exitPriceLine+bars+stopPath+markers+labels+'</svg>';
 const playButton=$('historical-trade-chart-play-pause');
 if(playButton)playButton.textContent=state.historicalTradeChartPlaying?'Pause':(visibleCount>=timeline.length?'Replay':'Play');
 const speed=$('historical-trade-chart-speed');if(speed)speed.value=String(state.historicalTradeChartSpeed||1);
 const fullButton=$('historical-trade-chart-full'),playbackButton=$('historical-trade-chart-playback');
 if(fullButton)fullButton.classList.toggle('active',fullMode);
 if(playbackButton)playbackButton.classList.toggle('active',!fullMode);
 const controls=$('historical-trade-playback-controls');if(controls)controls.hidden=fullMode;
 if(title)title.textContent=String(trade.symbol||'TRADE')+' · '+String(trade.side||'')+' · '+String(trade.exit_reason||'CLOSED').replaceAll('_',' ');
 const progress=fullMode?'FULL CHART · '+points.length+' BARS':'PLAYBACK · '+visibleCount+'/'+timeline.length+' BARS';
 const observedPostExitCount=postExitPoints.length;
 const expectedPostExitCount=Number.isInteger(Number(postExitContext.expected_post_exit_candles))
  ?Number(postExitContext.expected_post_exit_candles):24;
 const postExitLastEnd=observedPostExitCount?postExitPoints[observedPostExitCount-1].ts+300:null;
 const postExitSequenceComplete=expectedPostExitCount===0
  ||(observedPostExitCount===expectedPostExitCount
   &&postExitPoints.every((point,index)=>point.ts===chartEpoch(trade.exit_timestamp)+index*300)
   &&postExitLastEnd!==null&&postExitLastEnd>=postExitEffectiveEnd);
 const postExitComplete=postExitSequenceComplete;
 const postExitCoverage=postExitContext.eod_before_window_end===true
  ?'POST-EXIT OBSERVATION · EOD CUT-OFF · '+Math.max(0,Math.round((postExitEffectiveEnd-chartEpoch(trade.exit_timestamp))/60))+' MINUTES AVAILABLE · '+(postExitComplete?'SESSION DATA COMPLETE':'SOURCE GAPS ('+observedPostExitCount+'/'+expectedPostExitCount+' 5M BARS)')
  :postExitComplete
   ?'POST-EXIT OBSERVATION · FULL 120-MINUTE WINDOW · 24/24 5M BARS'
   :'POST-EXIT OBSERVATION · INCOMPLETE SOURCE DATA · '+observedPostExitCount+'/'+expectedPostExitCount+' 5M BARS AVAILABLE';
 if(meta)meta.textContent='Entry '+fmtTime(entryTs)+' @ '+fmt(trade.entry)+' · Exit '+fmtTime(exitTs)+' @ '+fmt(trade.exit)+' · Qty '+trade.qty+' · Realised R '+(formatR(trade.realised_r))+' · Net P&L '+money(trade.net_pnl)+' · Exit '+String(trade.exit_reason||'UNKNOWN').replaceAll('_',' ')+' · '+progress+' · '+postExitCoverage+' · post-exit candles are observational only; trade decisions and P&L are unchanged.';
 const evidenceNode=$('historical-trade-entry-evidence');
 if(evidenceNode){const evidence=asObject(trade.entry_decision_evidence);const parameters=asObject(trade.entry_parameter_snapshot);const combined={decision_evidence:evidence,all_entry_parameters:parameters};evidenceNode.textContent=Object.keys(evidence).length||Object.keys(parameters).length?JSON.stringify(combined,null,2):'Original entry indicator and validation evidence was not included in this report.';}
 const outcomeNode=$('historical-trade-outcome-details');
 if(outcomeNode){const netValue=num(trade.net_pnl);const outcomeLabel=netValue===null?'OUTCOME UNKNOWN':netValue>0?'WIN':netValue<0?'LOSS':'BREAKEVEN';const details=[['Outcome',outcomeLabel],['Entry price',money(trade.entry)],['Exit price',money(trade.exit)],['Initial stop',money(trade.initial_stop)],['Final stop',money(trade.stop)],['Quantity',String(trade.qty??'—')],['Exit reason',String(trade.exit_reason||'UNKNOWN').replaceAll('_',' ')],['Gross P&L',money(trade.gross_pnl)],['Estimated costs',money(trade.costs)],['Net P&L',money(trade.net_pnl)],['Realised R',formatR(trade.realised_r)],['Exit time precision',String(trade.exit_time_precision||'FIVE_MINUTE_BAR_INTERVAL').replaceAll('_',' ')]];outcomeNode.innerHTML=details.map(([k,v])=>'<div class="detail-row"><span>'+esc(k)+'</span><b>'+esc(v)+'</b></div>').join('');}
 if(badge)badge.textContent='TRADE '+(index+1)+' · '+progress+' · HISTORICAL';
}
function renderHistoricalDiagnosticsPayload(payload){
 const node=$('historical-diagnostics-json');
 if(!node)return;
 try{node.textContent=payload?JSON.stringify(payload,null,2):'No historical replay status has been loaded yet.';}
 catch(_error){node.textContent='The latest historical replay payload could not be serialized.';}
}
function renderHistorical(payload){
 state.historical=payload||{};
 const diagnosticsPanel=$('historical-diagnostics');
 if(diagnosticsPanel?.open)renderHistoricalDiagnosticsPayload(state.historical);
 const reportCreated=payload?.result?.created_at;
 const reportCompleted=payload?.completed_at;
 const reportStarted=payload?.started_at;
 const timestampLabel=reportCreated?'REPORT GENERATED':reportCompleted?'RUN COMPLETED':reportStarted?'RUN STARTED':'REPORT TIMESTAMP';
 const timestampValue=reportCreated||reportCompleted||reportStarted;
 set('historical-report-timestamp',timestampLabel+' · '+formatReportTimestamp(timestampValue));
 set('historical-status',String(payload?.status||'NOT RUN').replaceAll('_',' '));
 const progressValue=Math.max(0,Math.min(100,Number(payload?.progress)||0));
 const progressStage=String(payload?.stage||'Waiting to start').replaceAll('_',' ').toUpperCase();
 set('historical-progress-label',String(progressValue)+'%');
 set('historical-progress-stage',progressStage);
 set('historical-symbols',(payload?.symbols_loaded??0)+' / '+(payload?.symbols_expected??'—'));
 set('historical-stage',String(payload?.stage||'Waiting to start').replaceAll('_',' '));
 const runStatus=String(payload?.status||'').toUpperCase();
 const replayCoverage=payload?.result?.history_coverage||payload?.history_coverage||{};
 const replayPeriod=payload?.result?.replay_period||{};
 const monthOptions=$('historical-month-options');
 const replayHasPeriod=Boolean(replayPeriod.key||replayCoverage.requested_period_start);
 const replayActive=['QUEUED','RUNNING','QUEUED_FOR_SAFE_WINDOW','QUEUED_UNTIL_MARKET_CLOSE'].includes(runStatus);
 const monthLabel=value=>{const option=(historicalMonthOptions||[]).find(item=>item.value===value);return option?.label||value;};
 const reportMonths=replayHasPeriod?(Array.isArray(replayPeriod.months)?replayPeriod.months:(Array.isArray(payload?.requested_months)?payload.requested_months:[])):(replayActive&&Array.isArray(payload?.requested_months)?payload.requested_months:selectedHistoricalMonths());
 const selectedLabel=reportMonths.map(monthLabel).join(', ');
 const periodStart=replayPeriod.start_date||replayCoverage.requested_period_start;
 const periodEnd=replayPeriod.end_date||replayCoverage.requested_period_end;
 const periodCoverageText=[
  (replayHasPeriod?'Report months: ':'Selected months: ')+(selectedLabel||'None selected')+(periodStart&&periodEnd?' · '+periodStart+' → '+periodEnd:''),
  replayCoverage.intraday_5m_symbols_replay_eligible!==undefined
   ?'5m symbols '+replayCoverage.intraday_5m_symbols_replay_eligible+'/'+(replayCoverage.symbols_expected??'—'):'5m coverage pending',
  replayCoverage.daily_history_coverage_status
   ?'daily history '+String(replayCoverage.daily_history_coverage_status).replaceAll('_',' '):'daily coverage pending',
  replayCoverage.intraday_5m_coverage_status
   ?'intraday '+String(replayCoverage.intraday_5m_coverage_status).replaceAll('_',' '):''
 ].filter(Boolean).join(' · ');
 set('historical-period-summary',periodCoverageText);
 if(monthOptions)monthOptions.querySelectorAll('input[type="checkbox"]').forEach(input=>{input.disabled=replayActive;});
 const selectAll=$('historical-select-all');if(selectAll)selectAll.disabled=replayActive;
 const clearMonths=$('historical-clear-months');if(clearMonths)clearMonths.disabled=replayActive;
 const failedStage=payload?.failed_stage||'UNKNOWN';
 set('historical-detail',runStatus==='ERROR'?(payload?.detail||('Failed during '+String(failedStage).replaceAll('_',' ').toLowerCase()+': '+(payload?.last_error||'No exception detail was recorded.'))):(payload?.detail||payload?.last_error||'Loads completed FYERS history under the shared REST quota.'));
 const bar=$('historical-progress-bar');if(bar){bar.style.width=progressValue+'%';const track=bar.closest('[role="progressbar"]');if(track)track.setAttribute('aria-valuenow',String(progressValue));const active=['QUEUED','RUNNING','QUEUED_FOR_SAFE_WINDOW','QUEUED_UNTIL_MARKET_CLOSE'].includes(String(payload?.status||'').toUpperCase());bar.classList.toggle('is-active',active);bar.classList.toggle('is-complete',['COMPLETE','PARTIAL'].includes(String(payload?.status||'').toUpperCase()));bar.classList.toggle('is-error',String(payload?.status||'').toUpperCase()==='ERROR');}
 const historicalButton=$('run-historical-validation');if(historicalButton){const active=['QUEUED','RUNNING','QUEUED_FOR_SAFE_WINDOW','QUEUED_UNTIL_MARKET_CLOSE'].includes(String(payload?.status||'').toUpperCase());const windowBlocked=payload?.research_scheduler?.market_window?.historical_validation_allowed===false;historicalButton.disabled=active||windowBlocked;historicalButton.textContent=active?'Replay running…':windowBlocked?'Research unavailable':'Run historical replay ↗';historicalButton.title=windowBlocked?'The research service is currently unavailable.':'';}
 const result=payload?.result;
 if(!result){
  stopHistoricalTradePlayback();const playbackControls=$('historical-trade-playback-controls');if(playbackControls)playbackControls.hidden=true;
  ['historical-signals','historical-trades','historical-pnl','historical-drawdown','historical-journal',
   'historical-walk-forward',
   'historical-signal-reconciliation','historical-unresolved-summary','historical-rejected-summary'].forEach(id=>set(id,'—'));
  const finalSummary=$('historical-final-summary');if(finalSummary)finalSummary.innerHTML='<div class="empty-cell">Final trade outcomes will appear when simulation completes.</div>';
  const scorecard=$('historical-profitability-scorecard');if(scorecard)scorecard.innerHTML='<div class="empty-cell">Profitability metrics will appear when trade simulation completes.</div>';
  const monthlySummary=$('historical-monthly-summary');if(monthlySummary)monthlySummary.textContent='Monthly marked-to-market performance and closed-trade realised P&L will be shown separately.';
  set('historical-trade-ledger-summary','Individual closed replay trades will appear after trade simulation completes.');
  const wfNote=$('historical-walk-forward-note');if(wfNote)wfNote.textContent='Fold-level metrics and the untouched chronological holdout will appear when validation completes.';
  const emptyTables=[
   ['historical-outcomes',2],['historical-monthly-performance',8],['historical-walk-forward-folds',8],['historical-exit-breakdown',2],['historical-unresolved-ledger',13],
   ['historical-rejected-ledger',9],['historical-signal-funnel',5],['historical-trade-ledger',25],
   
  ];
  emptyTables.forEach(([id,span])=>{const node=$(id);if(node)node.innerHTML='<tr><td colspan="'+span+'" class="empty-cell">No completed report for the current run.</td></tr>';});
  state.selectedHistoricalTradeIndex=null;
  state.selectedHistoricalTrade=null;
  state.historicalTradeChartMode='full';
  state.historicalTradeChartVisibleBars=1;
  state.historicalTradeRows=[];
  const copyTradesButton=$('copy-historical-trades');if(copyTradesButton){copyTradesButton.disabled=true;copyTradesButton.textContent='Copy all trades (JSON)';}
  const copyTradesStatus=$('historical-trade-copy-status');if(copyTradesStatus)copyTradesStatus.textContent='No completed trade records are available for this replay.';
  const entryEvidence=$('historical-trade-entry-evidence');if(entryEvidence)entryEvidence.textContent='Run a historical replay and select a closed trade to inspect its recorded entry evidence.';
  const tradeOutcome=$('historical-trade-outcome-details');if(tradeOutcome)tradeOutcome.textContent='No trade selected.';
  set('historical-trade-ledger-summary',runStatus==='ERROR'?'Trade simulation did not complete; no final trade ledger is available.':'Individual closed replay trades will appear after trade simulation completes.');
  const chartHost=$('historical-trade-chart');if(chartHost)chartHost.innerHTML='<div class="empty-cell">Run a historical replay to load individual trade charts.</div>';
  set('historical-trade-chart-title','Select a completed trade');set('historical-trade-chart-meta','Historical 5-minute candles will appear here.');set('historical-trade-chart-status','NO TRADE SELECTED');
  const limitations=$('historical-limitations');if(limitations)limitations.innerHTML='';
  set('historical-warning',payload?.last_error||(['QUEUED','RUNNING','QUEUED_FOR_SAFE_WINDOW','QUEUED_UNTIL_MARKET_CLOSE'].includes(String(payload?.status||'').toUpperCase())
   ?'A new validation run is in progress. Previous report values have been cleared.'
   :'No completed historical validation report is available.'));
  return;
 }
 const replay=result.point_in_time_replay||{},bt=result.backtest||{},diag=replay.diagnostics||{};
 const availableSections=new Set(result.available_sections||[]);
 const haveBacktest=availableSections.has('trade_simulation')||!result.is_partial;
 set('historical-signals',compact(diag.signals??replay.signal_count??replay.signals?.length??0));
 set('historical-trades',haveBacktest?compact(bt.closed_trades??0):'—');
 const net=haveBacktest&&num(bt.ending_equity)!==null&&num(bt.starting_equity)!==null?num(bt.ending_equity)-num(bt.starting_equity):null;
 set('historical-pnl',haveBacktest?money(net):'—');set('historical-drawdown',haveBacktest?pct(bt.max_drawdown_pct):'—');
 set('historical-journal',result.journal_persisted?'JOURNAL PERSISTED':(result.is_partial?'PENDING':'JOURNAL NOT CONFIRMED'));
 const outcome=$('historical-outcomes');
 if(outcome&&!haveBacktest){const terminal=runStatus==='ERROR';const message=terminal?('Trade simulation did not complete. Failed during '+String(failedStage).replaceAll('_',' ').toLowerCase()+': '+(payload?.last_error||'No exception detail was recorded.')):'Trade simulation is still running; metrics will appear when this section is published.';outcome.innerHTML='<tr><td colspan="2" class="empty-cell">'+esc(message)+'</td></tr>';}
 if(outcome&&haveBacktest){
  const robustness=result.outcome_validation||{};
  const riskAdjusted=bt.risk_adjusted_metrics||{};
  const ci=Array.isArray(robustness.bootstrap_expectancy_95pct)&&robustness.bootstrap_expectancy_95pct.length===2
   ?Number(robustness.bootstrap_expectancy_95pct[0]).toFixed(3)+'R to '+Number(robustness.bootstrap_expectancy_95pct[1]).toFixed(3)+'R'
   :'Not available';
  const rows=[
   ['Closed trades',String(bt.closed_trades??(Array.isArray(bt.trades)?bt.trades.length:0))],
   ['Net P&L after estimated costs',money(net)],
   ['Return on starting capital',pct(bt.realised_return_on_starting_capital_pct)],
   ['Net expectancy per trade',money(bt.expectancy_net_per_trade)+' · '+(bt.expectancy_on_estimated_stop_risk==null?'—':Number(bt.expectancy_on_estimated_stop_risk).toFixed(3)+'R')],
   ['Win rate',pct(bt.win_rate_pct)],
   ['Profit factor',formatProfitFactor(bt.profit_factor)],
   ['Maximum drawdown',money(bt.max_drawdown_amount)+' · '+pct(bt.max_drawdown_pct)],
   ['Recovery factor',bt.recovery_factor==null?'—':Number(bt.recovery_factor).toFixed(3)],
   ['Sharpe / Sortino',riskAdjusted.status&&riskAdjusted.status!=='AVAILABLE'
    ?String(riskAdjusted.status)+' · '+String(riskAdjusted.daily_observations??0)+' sessions'
    :String(riskAdjusted.sharpe_ratio??'—')+' / '+String(riskAdjusted.sortino_ratio??'—')+' · '+String(riskAdjusted.daily_observations??0)+' sessions'],
   ['Bootstrap expectancy 95% CI',ci+' · '+String(robustness.trades??0)+' trades · '+String(robustness.status||'NOT RUN')],
   ['Historical 97.5% VaR / expected shortfall',String(robustness.historical_var_97_5_r??'—')+'R / '+String(robustness.historical_expected_shortfall_97_5_r??'—')+'R'],
   ['Trade accounting reconciliation',String(bt.accounting_reconciliation_summary?.passed??'—')+' PASS · '+String(bt.accounting_reconciliation_summary?.failed??'—')+' FAIL · '+String(bt.accounting_reconciliation_summary?.incomplete??'—')+' INCOMPLETE']
  ];
  outcome.innerHTML=rows.map(x=>'<tr><td>'+esc(x[0])+'</td><td>'+esc(x[1])+'</td></tr>').join('');
 }
 const tradeRows=(Array.isArray(bt.trades)?bt.trades:[]).slice().sort((a,b)=>{
  const entryTime=row=>{
   const value=row?.entry_timestamp;
   if(typeof value==='number'&&Number.isFinite(value))return value;
   if(value==null||String(value).trim()==='')return Number.POSITIVE_INFINITY;
   const numeric=Number(value);
   if(Number.isFinite(numeric))return numeric;
   const parsed=Date.parse(value);
   return Number.isFinite(parsed)?parsed:Number.POSITIVE_INFINITY;
  };
  return entryTime(a)-entryTime(b);
 });
 const scorecard=$('historical-profitability-scorecard');
 if(scorecard&&haveBacktest){
  const cards=[
   ['MEAN REALISED R',bt.mean_realised_r==null?'—':Number(bt.mean_realised_r).toFixed(3)+'R',String(bt.realised_r_coverage_count??0)+' / '+String(bt.closed_trades??tradeRows.length)+' closed trades have R evidence'],
   ['NET EXPECTANCY / TRADE',money(bt.expectancy_net_per_trade),'Average net ₹ per closed trade after estimated costs'],
   ['PROFIT FACTOR',formatProfitFactor(bt.profit_factor),'Net winning P&L divided by net losing P&L'],
   ['WIN RATE',pct(bt.win_rate_pct),'Based on closed-trade net P&L'],
   ['MAX DRAWDOWN',pct(bt.max_drawdown_pct),money(bt.max_drawdown_amount)+' · completed 5m close marks; intrabar DD unknown'],
   ['RECOVERY FACTOR',bt.recovery_factor==null?'—':Number(bt.recovery_factor).toFixed(3),'Mark-to-market net profit divided by 5m close max drawdown'],
   ['RETURN ON CAPITAL',bt.realised_return_on_starting_capital_pct==null?'—':pct(bt.realised_return_on_starting_capital_pct),'Realised return on replay starting equity']
  ];
  scorecard.innerHTML=cards.map(([label,value,note])=>'<div class="historical-outcome-card"><span class="label">'+esc(label)+'</span><b class="value">'+esc(value)+'</b><span class="note">'+esc(note)+'</span></div>').join('');
 }else if(scorecard){scorecard.innerHTML='<div class="empty-cell">Profitability metrics will appear when trade simulation completes.</div>';}
 const monthly=$('historical-monthly-performance');
 const monthlyRows=Array.isArray(bt.monthly_performance)?bt.monthly_performance:[];
 if(monthly)monthly.innerHTML=monthlyRows.length?monthlyRows.map(row=>'<tr><td class="mono">'+esc(row.month)+'</td><td>'+esc(money(row.starting_marked_equity))+'</td><td>'+esc(money(row.ending_marked_equity))+'</td><td>'+esc(money(row.mark_to_market_net_change))+'</td><td>'+esc(row.mark_to_market_return_pct==null?'—':pct(row.mark_to_market_return_pct))+'</td><td>'+esc(row.closed_trades)+'</td><td>'+esc(money(row.closed_trade_net_pnl))+'</td><td>'+esc(row.month_result||(num(row.mark_to_market_net_change)>0?'PROFITABLE':num(row.mark_to_market_net_change)<0?'LOSING':'BREAKEVEN'))+'</td></tr>').join('')
  :'<tr><td colspan="8" class="empty-cell">'+(haveBacktest?'No daily marked-equity observations were available for monthly aggregation.':'Waiting for trade simulation.')+'</td></tr>';
 const monthlySummary=$('historical-monthly-summary');
 if(monthlySummary)monthlySummary.textContent=haveBacktest
  ?String(bt.profitable_months??0)+' profitable month(s) · '+String(bt.losing_months??0)+' losing month(s) · '+String(bt.breakeven_months??0)+' breakeven month(s) · '+monthlyRows.length+' observed month(s). Monthly return uses month-end marked equity; closed-trade net P&L is reported separately by exit month. First/last observed months may be partial replay windows.'
  :'Monthly performance will be available after trade simulation completes.';
 const unresolvedRows=Array.isArray(bt.unresolved_positions)?bt.unresolved_positions:(Array.isArray(bt.unresolved_overnight)?bt.unresolved_overnight:[]);
 const rejectedRows=Array.isArray(bt.rejected_signals)?bt.rejected_signals:[];
 const finalSummary=$('historical-final-summary');
 if(finalSummary&&haveBacktest){
  const cards=[
   ['CLOSED TRADES',bt.closed_trades??tradeRows.length,'Finalised with an exit'],
   ['WINS',bt.wins??tradeRows.filter(x=>num(x.net_pnl)>0).length,'Net P&L above zero'],
   ['LOSSES',bt.losses??tradeRows.filter(x=>num(x.net_pnl)<0).length,'Net P&L below zero'],
   ['BREAKEVEN',bt.breakeven_trades??tradeRows.filter(x=>num(x.net_pnl)===0).length,'Net P&L exactly zero'],
   ['UNRESOLVED',unresolvedRows.length,'No verified exit; not a closed trade'],
   ['REJECTED SIGNALS',rejectedRows.length,'Entry was not simulated']
  ];
  finalSummary.innerHTML=cards.map(([label,value,note])=>'<div class="historical-outcome-card"><span class="label">'+esc(label)+'</span><b class="value">'+esc(value)+'</b><span class="note">'+esc(note)+'</span></div>').join('');
 }else if(finalSummary){finalSummary.innerHTML='<div class="empty-cell">'+esc(haveBacktest?'No final outcome summary was published.':'Waiting for trade simulation to complete.')+'</div>';}
 const reconciliation=bt.final_outcome_reconciliation||{};
 const generated=Number(reconciliation.generated_signals??bt.signal_diagnostics?.generated??diag.signals??0);
 const entered=Number(reconciliation.entered_signals??bt.signal_diagnostics?.entered??0);
 const rejectedCount=Number(reconciliation.rejected_signals??rejectedRows.length);
 const closedCount=Number(reconciliation.closed_trades??bt.closed_trades??tradeRows.length);
 const unresolvedCount=Number(reconciliation.unresolved_positions??unresolvedRows.length);
 const unclassified=Number(reconciliation.signals_without_disposition??Math.max(0,generated-entered-rejectedCount));
 const signalDelta=Number(reconciliation.signal_disposition_delta??generated-entered-rejectedCount);
 const terminalMismatch=Number(reconciliation.entered_positions_without_terminal_outcome??entered-closedCount-unresolvedCount);
 const reconciliationNode=$('historical-signal-reconciliation');
 if(reconciliationNode)reconciliationNode.textContent=haveBacktest
  ?'Generated '+generated+' = entered '+entered+' + rejected '+rejectedCount+' + unclassified '+unclassified+' (delta '+signalDelta+'). Entered '+entered+' = closed '+closedCount+' + unresolved '+unresolvedCount+' + terminal mismatch '+terminalMismatch+'. '+(signalDelta===0&&terminalMismatch===0?'All generated signals and accepted entries have a reported disposition.':'RECONCILIATION WARNING · review the underlying ledger; counts do not fully reconcile.')
  :'Signal dispositions will be reconciled after trade simulation completes.';
 const exitBreakdown=$('historical-exit-breakdown'),exitReasons=bt.exit_reason_breakdown||tradeRows.reduce((acc,row)=>{const reason=String(row.exit_reason||'UNKNOWN');acc[reason]=(acc[reason]||0)+1;return acc;},{});
 if(exitBreakdown)exitBreakdown.innerHTML=Object.keys(exitReasons).length
  ?Object.entries(exitReasons).sort((a,b)=>b[1]-a[1]||a[0].localeCompare(b[0])).map(([reason,count])=>'<tr><td>'+esc(String(reason).replaceAll('_',' '))+'</td><td>'+esc(count)+'</td></tr>').join('')
  :'<tr><td colspan="2" class="empty-cell">'+(haveBacktest?'No closed trades with an exit reason.':'Waiting for trade simulation.')+'</td></tr>';
 const unresolvedLedger=$('historical-unresolved-ledger');
 if(unresolvedLedger)unresolvedLedger.innerHTML=unresolvedRows.length?unresolvedRows.map(row=>'<tr><td>'+esc(row.symbol)+'</td><td>'+esc(row.side)+'</td><td class="mono">'+esc(time(row.entry_timestamp))+'</td><td class="mono">'+esc(row.entry)+'</td><td class="mono">'+esc(row.qty)+'</td><td class="mono">'+esc(row.mark_price??'—')+'</td><td>'+esc(money(row.mark_to_market_gross_pnl))+'</td><td>'+esc(money(row.mark_to_market_estimated_exit_costs))+'</td><td>'+esc(money(row.mark_to_market_net_pnl))+'</td><td class="mono">'+esc(row.stop)+'</td><td>'+esc(money(row.reserved_notional))+'</td><td>'+esc(money(row.reserved_margin))+'</td><td>'+esc((String(row.mark_status||'UNRESOLVED')+' · '+String(row.reason||'NO_VERIFIED_EXIT')).replaceAll('_',' '))+'</td></tr>').join('')
  :'<tr><td colspan="13" class="empty-cell">'+(haveBacktest?'No unresolved positions at the end of this replay.':'Waiting for trade simulation.')+'</td></tr>';
 const unresolvedSummary=$('historical-unresolved-summary');
 if(unresolvedSummary)unresolvedSummary.textContent=!haveBacktest?'Waiting for trade simulation to publish unresolved-position outcomes.':unresolvedRows.length
  ?unresolvedRows.length+' unresolved position(s) · last observed mark, estimated exit costs, mark-to-market result and reserved capital are shown where available · no exit price or realised P&L is fabricated.'
  :'No unresolved positions at replay end.';
 const rejectedLedger=$('historical-rejected-ledger');
 if(rejectedLedger)rejectedLedger.innerHTML=rejectedRows.length?rejectedRows.map(row=>{
  const details={...row};delete details.symbol;delete details.side;delete details.signal_timestamp;delete details.execution_timestamp;delete details.score;delete details.minimum_score_required;delete details.market_regime;delete details.reason;
  return '<tr><td>'+esc(row.symbol)+'</td><td>'+esc(row.side)+'</td><td class="mono">'+esc(time(row.signal_timestamp))+'</td><td class="mono">'+esc(time(row.execution_timestamp))+'</td><td>'+esc(row.score??'—')+'</td><td>'+esc(row.minimum_score_required??'—')+'</td><td>'+esc(row.market_regime??'—')+'</td><td>'+esc(String(row.reason||'UNKNOWN').replaceAll('_',' '))+'</td><td><details><summary>Details</summary><pre class="mono">'+esc(JSON.stringify(details,null,2))+'</pre></details></td></tr>';
 }).join('')
  :'<tr><td colspan="9" class="empty-cell">'+(haveBacktest?'No rejected entry signals.':'Waiting for trade simulation.')+'</td></tr>';
 const rejectedSummary=$('historical-rejected-summary');
 if(rejectedSummary)rejectedSummary.textContent=!haveBacktest?'Waiting for trade simulation to publish rejected-signal outcomes.':rejectedRows.length
  ?rejectedRows.length+' rejected signal(s) · every row retains its signal timestamp, score, regime, rejection reason and available execution-gate details.'
  :'No generated signal was rejected by the historical execution simulator.';
 const funnel=$('historical-signal-funnel'),candidateFunnel=diag.candidate_funnel||{};
 if(funnel){
  const policy=candidateFunnel.setup_policy||{};
  const sideFunnel=candidateFunnel.directional_setup_funnel||diag.directional_setup_funnel||{};
  const signalFlowCounts=candidateFunnel.signal_flow_filter_counts||diag.signal_flow_filter_counts||{};
  const marketContext=diag.historical_market_context||{};
  const regimeQuality=marketContext.regime_quality_policy||{};
  const stage2=policy.adaptive_market_regime_stage2||{};
  const stage3=policy.adaptive_stock_regime_stage3||{};
  const published=(key)=>policy[key]===undefined||policy[key]===null?'—':String(policy[key]);
  const stage2Value=(key)=>stage2[key]===undefined||stage2[key]===null?'—':String(stage2[key]);
  const stage3Value=(key)=>stage3[key]===undefined||stage3[key]===null?'—':String(stage3[key]);
  const atrLookback=stage2.index_atr_sma_lookback??50;
  const indexAtrFloor=stage2Value('index_atr14_5m_floor').replace('SMA_ATR14_'+String(atrLookback),'SMA(ATR14,'+String(atrLookback)+')');
  const breadthMinimum=regimeQuality.minimum_breadth_observations??'—';
  const breadthCoverage=regimeQuality.minimum_breadth_coverage_pct??'—';
  const diMinimum=regimeQuality.minimum_di_dominance_pct??'—';
  const fractionPctPolicy=(key)=>{const n=num(policy[key]);return n===null?'—':(n*100).toFixed(2)+'%';};
  const integerCount=(value)=>{
   if(value===null||value===undefined||value==='')return null;
   const n=Number(value);
   return Number.isInteger(n)&&n>=0?n:null;
  };
  const metricText=(value)=>String(value);
  const rows=[];
  const outcomeColumns=(raw)=>{
   const value=String(raw??'N/A');
   let match=value.match(/Eligible (\d+) · Eval (\d+) · Pass (\d+) · Reject (\d+) · Missing (\d+)/);
   if(match)return match.slice(1).map(Number);
   match=value.match(/Eval (\d+) · Pass (\d+) · Reject (\d+)/);
   if(match)return [null,...match.slice(1).map(Number),null];
   if(value==='Not evaluated')return [null,0,0,0,null];
   return [null,null,null,null,null];
  };
  const countCell=(value)=>'<td class="signal-flow-count">'+(value===null?'—':esc(value))+'</td>';
  const add=(number,stage,longResult,shortResult,basis,rule,kind='')=>{
   const longCounts=outcomeColumns(longResult),shortCounts=outcomeColumns(shortResult);
   const statusText=[String(longResult??''),String(shortResult??'')].join(' · ');
   let status='SOURCE COUNTER · '+basis;
   if(statusText.includes('UNRECONCILED'))status='PREFILTER COUNTS WITHHELD · reconciliation failed';
   else if(statusText.includes('ACCOUNTING ERROR'))status='ACCOUNTING ERROR · source counts do not reconcile';
   else if(statusText.includes('Not evaluated'))status='NOT EVALUATED · stage was not reached';
   else if(statusText.includes('N/A')||statusText.includes('SHARED GATE'))status='COUNTER NOT PUBLISHED OR SHARED · '+basis;
   rows.push('<tr'+(kind?' class="signal-flow-'+esc(kind)+'"':'')+'><td class="signal-flow-number">'+esc(number)+'</td><td class="signal-flow-stage">'+esc(stage)+'</td><td class="signal-flow-rule">'+esc(rule)+'</td>'+longCounts.map(countCell).join('')+shortCounts.map(countCell).join('')+'<td class="signal-flow-status">'+esc(status)+'</td></tr>');
  };
  const componentOutcome=(filterNumber,side)=>{
   const row=signalFlowCounts?.[String(filterNumber)]?.[side];
   if(!row)return 'N/A';
   const evaluated=integerCount(row.evaluated),passed=integerCount(row.passed),rejected=integerCount(row.rejected);
   if(evaluated===null||passed===null||rejected===null)return 'N/A';
   if(evaluated!==passed+rejected)return 'ACCOUNTING ERROR';
   if(evaluated===0)return 'Not evaluated';
   return 'Eval '+evaluated+' · Pass '+passed+' · Reject '+rejected;
  };
  const componentPair=(filterNumber)=>({
   long:componentOutcome(filterNumber,'LONG'),
   short:componentOutcome(filterNumber,'SHORT')
  });
  const stageFlowOutcome=(side,key)=>{
   const row=sideFunnel?.[side]?.stage_flow?.[key];
   if(!row)return 'N/A';
   const eligible=integerCount(row.eligible),evaluated=integerCount(row.evaluated);
   const passed=integerCount(row.passed),rejected=integerCount(row.rejected),missing=integerCount(row.missing);
   if([eligible,evaluated,passed,rejected,missing].some(value=>value===null))return 'N/A';
   if(eligible!==evaluated+missing||evaluated!==passed+rejected)return 'ACCOUNTING ERROR';
   return 'Eligible '+eligible+' · Eval '+evaluated+' · Pass '+passed+' · Reject '+rejected+' · Missing '+missing;
  };
  const sidePassReject=(side,passKey,rejectKey)=>{
   const row=sideFunnel?.[side]||{};
   const passed=integerCount(row[passKey]),rejected=integerCount(row[rejectKey]);
   if(passed===null||rejected===null)return 'N/A';
   if(passed+rejected===0)return 'Not evaluated';
   return 'Eval '+(passed+rejected)+' · Pass '+passed+' · Reject '+rejected;
  };
  const prefilterRejects=diag.prefilter_rejections||{};
  const prefilterTotal=integerCount(diag.evaluation_bars_seen);
  const setupReached=integerCount(diag.evaluation_setup_evaluations);
  const prefilterGroups=[
   {number:'01',stage:'Historical 5m indicator warm-up',keys:['INDICATOR_WARMUP'],rule:'At least 40 completed 5m bars for the replay EMA20 / ATR14 / ADX14 / RVOL20 indicator warm-up.'},
   {number:'02',stage:'Same-session warm-up',keys:['SESSION_WARMUP'],rule:'At least 5 completed 5m bars in the current session before setup evaluation.'},
   {number:'03',stage:'Historical market-context availability',keys:['HISTORICAL_MARKET_CONTEXT_UNAVAILABLE'],rule:'Point-in-time NIFTY and VIX context must be available.'},
   {number:'04',stage:'Stage 2 · NIFTY market-regime gate',keys:['HISTORICAL_MARKET_REGIME_BLOCKED:*'],rule:'Combined NIFTY market-quality gate and two completed 15m regime confirmations.'},
   {number:'05',stage:'Daily historical context readiness',keys:['DAILY_CONTEXT_UNAVAILABLE','INDEX_DAILY_CONTEXT_UNAVAILABLE','RELATIVE_STRENGTH_UNAVAILABLE','DAILY_SESSION_CONTEXT_REJECTED'],rule:'Stock/index completed daily context and relative-strength inputs must be available.'},
   {number:'06',stage:'Daily regime proxy',keys:['BULLISH_DAILY_REGIME_BEARISH','BULLISH_DAILY_REGIME_UNAVAILABLE'],rule:'Bullish intraday regimes require an allowed bullish/sideways daily NIFTY proxy; no separate bearish daily gate.'},
   {number:'07',stage:'15m historical context warm-up',keys:['15M_CONTEXT_WARMUP'],rule:'At least 30 completed 15m context bars must be available.'},
   {number:'08',stage:'Time-of-day RVOL history',keys:['TIME_OF_DAY_RVOL_UNAVAILABLE'],rule:'A validated 20-session time-of-day volume reference must be available and produce a positive cumulative time-of-day RVOL.'},
   {number:'09',stage:'ADR score readiness',keys:['ADR_SCORE_UNAVAILABLE'],rule:'The 14-session historical ADR ranking input must be available.'},
   {number:'10',stage:'Session choppiness latch',keys:['STOCK_CHOP_REJECTED_FOR_SESSION'],rule:'A prior Stage 3 choppiness failure blocks later bars in that session.'}
  ];
  const validReasonCounts=Object.entries(prefilterRejects).every(([,value])=>integerCount(value)!==null);
  const knownRejected=Object.values(prefilterRejects).reduce((sum,value)=>sum+(integerCount(value)??0),0);
  const rejectionCountFor=(keys)=>{
   let total=0;
   for(const key of keys){
    if(key.endsWith(':*')){
     const prefix=key.slice(0,-1);
     for(const [reason,value] of Object.entries(prefilterRejects)){
      if(reason.startsWith(prefix))total+=integerCount(value)??0;
     }
    }else{
     total+=integerCount(prefilterRejects[key]??0)??0;
    }
   }
   return total;
  };
  const groupedRejections=prefilterGroups.reduce((sum,group)=>sum+rejectionCountFor(group.keys),0);
  const expectedRejected=prefilterTotal!==null&&setupReached!==null?prefilterTotal-setupReached:null;
  let prefilterReconciled=(
   prefilterTotal!==null&&setupReached!==null&&setupReached<=prefilterTotal&&
   validReasonCounts&&expectedRejected===knownRejected&&groupedRejections===knownRejected
  );
  const addComponent=(number,label,filterNumber,basis,rule,shortOverride=null)=>{
   const outcome=componentPair(filterNumber);
   add(number,label,outcome.long,shortOverride??outcome.short,basis,rule,'component');
  };
  const addUncountedCondition=(number,label,rule,basis='Individual counter not published; included in the combined parent filter')=>{
   add(number,label,'N/A','N/A',basis,rule,'component');
  };
  let prefilterEligible=prefilterTotal??0;
  const prefilterOutcomes=[];
  for(const group of prefilterGroups){
   const rejected=rejectionCountFor(group.keys);
   const eligible=prefilterEligible;
   const validRow=prefilterReconciled&&rejected<=eligible;
   const passed=validRow?eligible-rejected:null;
   prefilterOutcomes.push({group,eligible,rejected,passed,valid:validRow});
   if(validRow)prefilterEligible=passed;else prefilterReconciled=false;
  }
  if(prefilterReconciled&&prefilterEligible!==setupReached)prefilterReconciled=false;
  for(const outcome of prefilterOutcomes){
   const {group,eligible,rejected,passed}=outcome;
   add(group.number,group.stage,
    prefilterReconciled?'Eligible '+eligible+' · Eval '+eligible+' · Pass '+passed+' · Reject '+rejected+' · Missing 0':'UNRECONCILED',
    'SHARED GATE','Sequential replay 5m bars',group.rule,'prefilter');
   if(group.number==='04'){
    addComponent('04A','Stage 2 · NIFTY market-quality component',1,'Per-symbol 5m bars with market context','5m ADX14 ≥ '+stage2Value('index_adx14_5m_minimum')+'; ATR14 ≥ '+indexAtrFloor+'; ER10 ≥ '+stage2Value('index_er10_5m_minimum')+'; VWAP-cross limit and 15m EMA alignment.');
    addUncountedCondition('04A1','NIFTY 5m ADX14 minimum','NIFTY completed 5m ADX14 ≥ '+stage2Value('index_adx14_5m_minimum')+'.');
    addUncountedCondition('04A2','NIFTY 5m ATR14 adaptive floor','NIFTY completed 5m ATR14 ≥ '+indexAtrFloor+'.');
    addUncountedCondition('04A3','NIFTY 5m ER10 minimum','NIFTY completed 5m ER10 ≥ '+stage2Value('index_er10_5m_minimum')+'.');
    addUncountedCondition('04A4','NIFTY VWAP crossing limit','Close-side VWAP crossings since '+stage2Value('index_vwap_crosses_since')+' ≤ '+stage2Value('index_vwap_crosses_since_0945_maximum')+'.');
    addUncountedCondition('04A5','NIFTY 15m EMA20 / EMA50 alignment','15m EMA20 '+stage2Value('index_ema20_vs_ema50_15m')+'.');
    addUncountedCondition('04A6','NIFTY VWAP directional alignment','LONG requires NIFTY close above session VWAP; SHORT requires NIFTY close below session VWAP.');
    addUncountedCondition('04A7','NIFTY 15m EMA20 position and slope','Bullish regime requires NIFTY close above 15m EMA20; bearish regime requires close below it; EMA20 slope must be strictly directional.');
    addComponent('04B','Stage 2 · Directional regime + 15m confirmation',2,'Per-symbol 5m bars with market context','Active side must match the directional regime after '+String(marketContext.hysteresis_required_distinct_15m_bars??'—')+' completed 15m confirmations.');
    addUncountedCondition('04B1','Directional regime state','LONG candidates require bullish intraday regime; SHORT candidates require bearish intraday regime.');
    addUncountedCondition('04B2','Two completed 15m confirmations','Require '+String(marketContext.hysteresis_required_distinct_15m_bars??'—')+' distinct completed 15m confirmations before accepting the regime.');
    addUncountedCondition('04B3','Consecutive 15m ADX decline rejection','Reject consecutive 15m ADX14 declines across the latest three completed 15m bars.');
    addComponent('04C','Stage 2 · Breadth coverage',3,'Active-regime-side per-symbol 5m bars','Breadth ≥ '+String(breadthMinimum)+' observations and ≥ '+String(breadthCoverage)+'% coverage.');
    addUncountedCondition('04C1','Minimum breadth observations','At least '+String(breadthMinimum)+' valid breadth observations.');
    addUncountedCondition('04C2','Minimum breadth coverage','Breadth coverage ≥ '+String(breadthCoverage)+'% of the configured equity universe.');
    addUncountedCondition('04C3','Breadth constituent alignment','Breadth observations require prior-close and current-session-open alignment.');
    addComponent('04D','Stage 2 · DI dominance',4,'Active-regime-side per-symbol 5m bars','Directional DI dominance ≥ '+String(diMinimum)+'% of the +DI / −DI sum.');
   }else if(group.number==='05'){
    addUncountedCondition('05A','Stock daily-context availability','The stock must have valid completed daily price/volume context for point-in-time calculations.');
    addUncountedCondition('05B','NIFTY daily-context availability','NIFTY completed daily context must be available for the daily regime proxy.');
    addUncountedCondition('05C','Relative-strength input availability','Required point-in-time relative-strength inputs must be available.');
    addUncountedCondition('05D','Daily-session context integrity','Daily session context must pass the replay session-integrity check.');
   }else if(group.number==='06'){
    add('06A','Daily NIFTY regime proxy component',componentOutcome(5,'LONG'),'N/A · no separate bearish daily-proxy gate','Bullish-regime per-symbol 5m bars','Daily NIFTY proxy uses 20 completed NSE sessions close-to-close; proxy regime boundary is ±1.50%. Bullish intraday regimes allow BULLISH_DAILY_PROXY or SIDEWAYS_DAILY_PROXY; bearish or unavailable proxy fails closed.','component');
   }else if(group.number==='08'){
    addComponent('08A','Time-of-day RVOL readiness component',9,'Per-symbol 5m bars with daily context','Cumulative time-of-day RVOL20 must be available and greater than zero.');
   }
  }
  addComponent('11','Historical setup indicator readiness',6,'Per-symbol 5m evaluations','EMA20, ATR14, VWAP, per-bar RVOL20 and 15m ADX14 must all be available.');
  addUncountedCondition('11A','EMA20 availability','Completed 5m EMA20 value must be available.');
  addUncountedCondition('11B','ATR14 availability','Completed 5m ATR14 value must be available.');
  addUncountedCondition('11C','Session VWAP availability','Current session VWAP must be available.');
  addUncountedCondition('11D','Per-bar RVOL20 availability','Per-bar 5m RVOL20 input must be available.');
  addUncountedCondition('11E','15m ADX14 availability','Completed 15m ADX14 value must be available.');
  addComponent('12','Stock 15m ADX14 minimum',7,'Indicator-ready 5m evaluations','15m ADX14 must meet the configured minimum of '+String(candidateFunnel.minimum_adx_15m??'—')+'.');
  addComponent('13','Stock 15m ADX14 persistence',8,'ADX-minimum-passing evaluations','The required completed 15m ADX readings must meet the minimum.');
  addComponent('14','Same-session candle integrity and setup warm-up',10,'ADX-persistence-passing evaluations','One contiguous session, ordered unique timestamps and sufficient completed 5m setup bars.');
  addUncountedCondition('14A','Same-session candle continuity','All candles in the evaluated setup window must belong to one valid NSE session.');
  addUncountedCondition('14B','Chronological unique candle timestamps','Completed 5m candle timestamps must be strictly ordered and unique.');
  addUncountedCondition('14C','Minimum setup-window history','Sufficient completed 5m candles must exist for the impulse, pullback and trigger window.');

  const stage3Components=[
   ['15','Stage 3 · Stock daily NATR14',11,'Active-regime-side setup evaluations','Latest completed daily NATR14 ≥ '+(stage3.natr_adaptive_floor===undefined||stage3.natr_adaptive_floor===null?'—':'MAX('+String(stage3.natr14_minimum_pct??'0.12')+'%, 0.85 × median of previous 20 completed daily NATR14 readings).')],
   ['16','Stage 3 · Stock 5m RVOL20',12,'Active-regime-side setup evaluations','5m RVOL20 ≥ '+stage3Value('rvol20_minimum')+'.'],
   ['17','Stage 3 · Stock 5m ADX14',13,'Active-regime-side setup evaluations','5m ADX14 ≥ '+stage3Value('adx14_5m_minimum')+'.'],
   ['18','Stage 3 · Stock 5m ER10',14,'Active-regime-side setup evaluations','5m ER10 ≥ '+stage3Value('er10_minimum')+'.'],
   ['19','Stage 3 · Opening-range breakout',15,'Active-regime-side setup evaluations','Directional close beyond the 09:15–09:30 opening range.'],
   ['20','Stage 3 · Stock VWAP choppiness',16,'Active-regime-side setup evaluations','No more than '+stage3Value('vwap_close_crosses_maximum')+' close-side VWAP crosses since '+stage3Value('vwap_close_crosses_since')+'; neutral AT-VWAP closes ignored.'],
   ['21','Stage 3 · Stock EMA20 slope',17,'Active-regime-side setup evaluations','EMA20 strictly aligned versus '+stage3Value('ema20_slope_lookback_completed_5m_bars')+' completed 5m bars earlier.']
  ];
  for(const row of stage3Components)addComponent(row[0],row[1],row[2],row[3],row[4]);
  addComponent('21A','Stage 3 · Directional market-regime alignment',18,'Stage 3-passing market bars','Only the side aligned with the confirmed bullish/bearish market regime is eligible.');
  addUncountedCondition('21B','Choppiness latch · Stock ADX14','Latch the symbol for the rest of the session when 5m ADX14 < '+stage3Value('adx14_5m_minimum')+'.');
  addUncountedCondition('21C','Choppiness latch · Stock ER10','Latch the symbol for the rest of the session when 5m ER10 < '+stage3Value('er10_minimum')+'.');
  addUncountedCondition('21D','Choppiness latch · VWAP crossings','Latch when close-side VWAP crossings since '+stage3Value('vwap_close_crosses_since')+' exceed '+stage3Value('vwap_close_crosses_maximum')+'; neutral AT-VWAP closes are ignored.');
  addUncountedCondition('21E','Choppiness latch · EMA20 slope','Latch when EMA20 slope is flat or opposing versus '+stage3Value('ema20_slope_lookback_completed_5m_bars')+' completed 5m bars earlier.');
  addUncountedCondition('21F','EMA20 slope unavailable handling','If the required EMA20 slope history is unavailable, block the setup; do not latch the symbol.');
  addUncountedCondition('21G','Historical circuit-limit protection','NOT EVALUATED: historical circuit-limit data is unavailable; approved Option B. This is not an entry rejection.','Policy limitation · no replay counter applies.');
  addComponent('22A','Engine diagnostic · Directional setup-window continuity',19,'Directional impulse windows','Raw engine count: gap-free impulse/pullback/trigger window; the identity-linked window funnel below is the canonical candidate-stage count.');

  const longPullback=fractionPctPolicy('pullback_retracement_long_minimum')+'–'+fractionPctPolicy('pullback_retracement_maximum');
  const shortPullback=fractionPctPolicy('pullback_retracement_short_minimum')+'–'+fractionPctPolicy('pullback_retracement_maximum');
  const baselineScoreFloor=num(candidateFunnel.candidate_generation_score_floor??policy.baseline_score_threshold);
  const effectiveScoreFloor=(key)=>{
   const regimeFloor=num(policy[key]);
   if(regimeFloor===null)return '—';
   return String(baselineScoreFloor===null?regimeFloor:Math.max(baselineScoreFloor,regimeFloor));
  };
  const longScore=effectiveScoreFloor('strong_bullish_score_threshold')+' strong / '+effectiveScoreFloor('weak_regime_score_threshold')+' weak';
  const shortScore=effectiveScoreFloor('strong_bearish_score_threshold')+' strong / '+effectiveScoreFloor('weak_bearish_score_threshold')+' weak';

  add('23','Setup-window continuity',
   stageFlowOutcome('LONG','window_continuity'),
   stageFlowOutcome('SHORT','window_continuity'),
   'Unique symbol/session/trigger/window IDs',
   'Contiguous completed 5m impulse + pullback + trigger candles; both directional hypotheses are accounted for.',
   'sequential');
  add('24','Directional impulse',
   stageFlowOutcome('LONG','directional_impulse'),
   stageFlowOutcome('SHORT','directional_impulse'),
   'Continuous setup windows',
   'LONG requires bullish impulse; SHORT requires bearish impulse.',
   'sequential');
  add('25','Impulse structure and quality',
   stageFlowOutcome('LONG','impulse_quality'),
   stageFlowOutcome('SHORT','impulse_quality'),
   'Direction-matched windows',
   'Impulse window: '+published('impulse_bar_counts')+' completed 5m bars. LONG: '+published('long_impulse_minimum_bullish_candles')+' bullish candles minimum; counter-body ratio ≤ '+published('long_impulse_maximum_counter_body_ratio')+'; close location ≥ '+published('long_impulse_close_location_minimum')+'; higher-transition fraction ≥ '+published('long_structure_minimum_higher_transition_fraction')+'. SHORT: '+published('short_impulse_minimum_bearish_candles')+' bearish candles minimum; counter-body ratio ≤ '+published('short_impulse_maximum_counter_body_ratio')+'; close location ≤ '+published('short_impulse_close_location_maximum')+'; lower-transition fraction ≥ '+published('short_structure_minimum_lower_transition_fraction')+'.',
   'sequential');
  add('26','Pullback retracement',
   stageFlowOutcome('LONG','pullback_retracement'),
   stageFlowOutcome('SHORT','pullback_retracement'),
   'Impulse-qualified candidates',
   'LONG '+longPullback+'%; SHORT '+shortPullback+'% retracement; pullback window '+published('pullback_bar_counts')+' completed 5m bars.',
   'sequential');
  add('27','Final pullback rejection candle',
   stageFlowOutcome('LONG','pullback_rejection'),
   stageFlowOutcome('SHORT','pullback_rejection'),
   'In-range pullback candidates',
   'LONG: close location ≥ '+published('pullback_rejection_long_close_location_minimum')+' and lower-wick/body ≥ '+published('pullback_rejection_long_lower_wick_body_minimum')+'. SHORT: close location ≤ '+published('pullback_rejection_short_close_location_maximum')+' and upper-wick/body ≥ '+published('pullback_rejection_short_upper_wick_body_minimum')+'.',
   'sequential');
  add('28','Pullback position relative to VWAP',
   stageFlowOutcome('LONG','pullback_vwap'),
   stageFlowOutcome('SHORT','pullback_vwap'),
   'Rejection-qualified candidates',
   'Entire LONG pullback range above session VWAP; entire SHORT pullback range below session VWAP.',
   'sequential');
  add('29','Trigger candle direction',
   stageFlowOutcome('LONG','trigger_direction'),
   stageFlowOutcome('SHORT','trigger_direction'),
   'VWAP-qualified candidates',
   'LONG trigger candle closes bullish; SHORT trigger candle closes bearish.',
   'sequential');
  add('30','Market-regime alignment',
   stageFlowOutcome('LONG','regime_alignment'),
   stageFlowOutcome('SHORT','regime_alignment'),
   'Direction-confirmed candidates',
   'Candidate direction must match the confirmed intraday market regime.',
   'sequential');

  add('31','Previous-candle breakout',
   sidePassReject('LONG','previous_bar_break_passes','previous_bar_break_rejections'),
   sidePassReject('SHORT','previous_bar_break_passes','previous_bar_break_rejections'),
   'Regime-aligned trigger component evaluations',
   'LONG close above previous candle high; SHORT close below previous candle low.',
   'component');
  add('32','Trigger candle body',
   sidePassReject('LONG','body_passes','body_rejections'),
   sidePassReject('SHORT','body_passes','body_rejections'),
   'Regime-aligned trigger component evaluations',
   'Trigger body fraction ≥ '+fractionPctPolicy('trigger_minimum_body_fraction')+'.',
   'component');
  add('33','Trigger close location',
   sidePassReject('LONG','close_location_passes','close_location_rejections'),
   sidePassReject('SHORT','close_location_passes','close_location_rejections'),
   'Regime-aligned trigger component evaluations',
   'LONG close location ≥ '+fractionPctPolicy('trigger_long_close_location_minimum')+'; SHORT ≤ '+fractionPctPolicy('trigger_short_close_location_maximum')+'.',
   'component');
  add('34A','Trigger VWAP side',
   sidePassReject('LONG','trigger_vwap_side_passes','trigger_vwap_side_rejections'),
   sidePassReject('SHORT','trigger_vwap_side_passes','trigger_vwap_side_rejections'),
   'Trigger component evaluations',
   'Trigger close must be on the correct side of session VWAP.',
   'component');
  add('34B','Trigger VWAP slope',
   sidePassReject('LONG','trigger_vwap_slope_passes','trigger_vwap_slope_rejections'),
   sidePassReject('SHORT','trigger_vwap_slope_passes','trigger_vwap_slope_rejections'),
   'Trigger component evaluations with sufficient slope history',
   'Session VWAP slope must align directionally versus '+published('trigger_vwap_slope_lookback_bars')+' completed 5m bars; unavailable slope history is not counted as an evaluated rejection.',
   'component');
  add('35','Maximum trigger VWAP distance',
   sidePassReject('LONG','vwap_distance_passes','vwap_distance_rejections'),
   sidePassReject('SHORT','vwap_distance_passes','vwap_distance_rejections'),
   'Regime-aligned trigger component evaluations',
   'Trigger close within '+published('trigger_maximum_vwap_distance_atr')+' × ATR14 of VWAP.',
   'component');
  add('36','Maximum trigger candle range',
   sidePassReject('LONG','trigger_range_passes','trigger_range_rejections'),
   sidePassReject('SHORT','trigger_range_passes','trigger_range_rejections'),
   'Regime-aligned trigger component evaluations',
   'LONG ≤ '+published('long_trigger_maximum_range_atr')+' × ATR14; SHORT ≤ '+published('short_trigger_maximum_range_atr')+' × ATR14.',
   'component');
  add('37','Complete trigger confirmation',
   stageFlowOutcome('LONG','trigger_confirmation'),
   stageFlowOutcome('SHORT','trigger_confirmation'),
   'Regime-aligned candidates',
   'All applicable trigger-confirmation checks must pass.',
   'sequential');
  add('38','Baseline composite score (actual setup gate)',
   stageFlowOutcome('LONG','composite_score'),
   stageFlowOutcome('SHORT','composite_score'),
   'Trigger-confirmed candidates',
   'Weighted score gate; baseline threshold '+(baselineScoreFloor===null?'—':String(baselineScoreFloor))+'. Score weights: ADX momentum 25%; dual relative strength 25%; time-of-day RVOL 20%; golden retracement 15%; candle conviction/spread 15%.',
   'sequential');
  add('39','Structural stop construction and validation',
   stageFlowOutcome('LONG','structural_stop'),
   stageFlowOutcome('SHORT','structural_stop'),
   'Score-qualified candidates',
   'LONG stop = pullback low − '+published('structural_stop_atr_buffer_multiple')+' × ATR14; SHORT stop = pullback high + '+published('structural_stop_atr_buffer_multiple')+' × ATR14. Minimum distance = MAX('+published('minimum_stop_distance_atr_multiple')+' × ATR14, 0.30% of entry); maximum = 1.50% of entry; stop rounded outward and entry/stop tick-size validated.',
   'sequential');
  add('40','Independent indicator validation',
   sidePassReject('LONG','indicator_validation_passes','indicator_validation_failures'),
   sidePassReject('SHORT','indicator_validation_passes','indicator_validation_failures'),
   'Signal candidates',
   'Independent historical indicator parity validator.',
   'validation');
  add('41','Independent setup and decision validation',
   sidePassReject('LONG','decision_validation_passes','decision_validation_failures'),
   sidePassReject('SHORT','decision_validation_passes','decision_validation_failures'),
   'Indicator-validated candidates',
   'Independent point-in-time setup and entry-decision validator.',
   'validation');
  add('42','Regime-specific score floor and validated replay signals',
   longScore+' · '+sidePassReject('LONG','validated_signals','validated_signal_rejections'),
   shortScore+' · '+sidePassReject('SHORT','validated_signals','validated_signal_rejections'),
   'Decision-validated candidates',
   'Directional regime-specific score floor; passing candidates become validated replay signals.',
   'validation');
  add('43','POST-SIGNAL SIMULATOR CONTROLS','N/A','N/A','Separate simulator policy; not included in signal-flow counter denominators','The following controls apply after a strategy signal is validated. Their outcomes belong to the simulator/ledger, not the setup funnel.','section');
  add('44','Entry time window','N/A','N/A','Historical simulator policy','Entries permitted 09:45–14:45 IST.','validation');
  add('45','End-of-day entry cutoff','N/A','N/A','Historical simulator policy','No new entries after 15:12 IST.','validation');
  add('46','Configured position capacity','N/A','N/A','Historical simulator policy','Maximum open positions are read dynamically from the configured paper-risk position limit; no fixed slot count is assumed.','validation');
  add('47','Per-trade risk budget','N/A','N/A','Historical simulator policy','Risk budget = 2.00% of current marked portfolio equity per trade.','validation');
  add('48','Aggregate active stop-risk cap','N/A','N/A','Historical simulator policy','Dynamic cap = 2.00% × configured maximum open positions; not a hardcoded 4.00%.','validation');
  add('49','Daily loss limit','N/A','N/A','Historical simulator policy','Daily net-loss limit = 6.00% of the applicable equity basis.','validation');
  add('50','Maximum daily losing trades','N/A','N/A','Historical simulator policy','Maximum 3 losing trades per NSE session.','validation');
  add('51','Consecutive-loss entry pause','N/A','N/A','Historical simulator policy','Pause new entries after 3 consecutive losses within one NSE session.','validation');
  add('52','Weekly loss warning','N/A','N/A','Historical simulator policy','Position-scaled warning = 5.00% × configured positions / 2.','validation');
  add('53','Weekly loss limit','N/A','N/A','Historical simulator policy','Position-scaled weekly loss limit = 8.00% × configured positions / 2.','validation');
  add('54','Peak drawdown limit','N/A','N/A','Historical simulator policy','Position-scaled maximum peak drawdown = 10.00% × configured positions / 2.','validation');
  add('55','MIS leverage limit','N/A','N/A','Historical simulator policy','Maximum simulated MIS leverage = 4.00×.','validation');
  add('56','Cash utilization cap','N/A','N/A','Historical simulator policy','Maximum cash utilization = 98.00%.','validation');
  add('57','Market-volume participation cap','N/A','N/A','Historical simulator policy','Maximum order participation = 2.00% of the applicable 5m volume.','validation');
  add('58','Minimum risk utilization','N/A','N/A','Historical simulator policy','Reject below 20.00% of the per-trade risk budget after costs, risk-margin and participation quantity caps; exactly 20.00% passes.','validation');
  add('59','Slippage cost assumption','N/A','N/A','Historical simulator cost model','Default ₹0.05 per share; environment override is supported. This is a cost assumption, not a signal rejection filter.','validation');
  add('60','2R runway requirement','N/A','N/A','Not present in current historical setup decision validator','No 2R runway gate is published by the current historical replay decision validator; do not treat it as applied.','validation');

  const caption=prefilterReconciled
   ?'Numbers are replay-source counts. Prefilters are sequential per-symbol 5m bars; component rows show recorded checks; candidate rows use identity-linked windows and candidates. Component rows do not invent eligible or missing counts.'
   :'PREFILTER ACCOUNTING ERROR. Prefilter outcomes are withheld; other rows show only source-recorded counters.';
  const warning=!prefilterReconciled
   ?' PREFILTER COUNTS WITHHELD · total bars '+(prefilterTotal??'N/A')+' · setup entries '+(setupReached??'N/A')+' · expected rejects '+(expectedRejected??'N/A')+' · recorded rejects '+knownRejected+' · grouped rejects '+groupedRejections+'.'
   :'';
  funnel.innerHTML='<caption class="scanner-panel-copy" style="caption-side:top;text-align:left;padding:8px 0">'+esc(caption+warning)+'</caption><thead><tr><th>NO.</th><th>STAGE / FILTER</th><th>EXACT CONDITIONS APPLIED</th><th>LONG ELIGIBLE</th><th>LONG EVALUATED</th><th>LONG PASSED</th><th>LONG REJECTED</th><th>LONG MISSING</th><th>SHORT ELIGIBLE</th><th>SHORT EVALUATED</th><th>SHORT PASSED</th><th>SHORT REJECTED</th><th>SHORT MISSING</th><th>STATUS / REASON</th></tr></thead><tbody>'+rows.join('')+'</tbody>';
 }
 const tradeLedger=$('historical-trade-ledger');
 state.historicalTradeRows=tradeRows;
 const copyTradesButton=$('copy-historical-trades');
 const copyTradesStatus=$('historical-trade-copy-status');
 if(copyTradesButton){
  copyTradesButton.disabled=!tradeRows.length;
  copyTradesButton.textContent=tradeRows.length?'Copy all trades ('+tradeRows.length+')':'Copy all trades (JSON)';
  if(!copyTradesButton.dataset.bound){
   copyTradesButton.dataset.bound='1';
   copyTradesButton.addEventListener('click',async()=>{
    const current=Array.isArray(state.historicalTradeRows)?state.historicalTradeRows:[];
    if(!current.length){if(copyTradesStatus)copyTradesStatus.textContent='No completed trade records are available to copy.';return;}
    let copied=false;
    const content=JSON.stringify(current,null,2);
    try{
     if(navigator.clipboard?.writeText){
      try{await navigator.clipboard.writeText(content);copied=true;}catch(_error){}
     }
     if(!copied){
      const helper=document.createElement('textarea');helper.value=content;helper.setAttribute('readonly','');
      helper.style.position='fixed';helper.style.opacity='0';document.body.appendChild(helper);helper.select();
      try{copied=document.execCommand('copy');}finally{helper.remove();}
     }
     if(!copied)throw new Error('Clipboard copy was blocked by the browser.');
     if(copyTradesStatus)copyTradesStatus.textContent='Copied '+current.length+' completed trade record(s), preserving their original values and nested evidence.';
    }catch(error){
     if(copyTradesStatus)copyTradesStatus.textContent='Copy unavailable: '+String(error?.message||error)+'. Retry clipboard permission or manually select the raw trade data.';
    }
   });
  }
 }
 const tradePicker=$('historical-trade-chart-select');
 if(tradePicker){
  const options=tradeRows.map((row,rowIndex)=>{
   const pnl=num(row.net_pnl);
   const result=pnl===null?'P&L —':(pnl>0?'WIN':pnl<0?'LOSS':'FLAT')+' · '+money(pnl);
   return '<option value="'+rowIndex+'">#'+(rowIndex+1)+' · '+esc(row.symbol||'UNKNOWN')+' · '+esc(row.side||'—')+' · '+esc(time(row.entry_timestamp))+' · '+esc(result)+'</option>';
  }).join('');
  tradePicker.innerHTML=options||'<option value="">No closed trades</option>';
  tradePicker.disabled=!tradeRows.length;
  if(!tradePicker.dataset.bound){
   tradePicker.dataset.bound='1';
   tradePicker.addEventListener('change',()=>{
    const selected=Number(tradePicker.value);
    const currentRows=Array.isArray(state.historicalTradeRows)?state.historicalTradeRows:[];
    if(!Number.isInteger(selected)||selected<0||selected>=currentRows.length)return;
    stopHistoricalTradePlayback();
    state.historicalTradeChartMode='full';
    state.historicalTradeChartVisibleBars=1;
    state.selectedHistoricalTradeIndex=selected;
    renderHistoricalTradeChart(currentRows[selected],selected);
    if(tradeLedger)tradeLedger.querySelectorAll('[data-historical-trade-row]').forEach(row=>row.classList.toggle('historical-trade-row-selected',Number(row.dataset.historicalTradeRow)===selected));
   });
  }
 }
 const tradeLedgerSummary=$('historical-trade-ledger-summary');
 if(tradeLedgerSummary){
  tradeLedgerSummary.textContent=!haveBacktest
   ?(runStatus==='ERROR'?'Trade simulation failed; no replay trade ledger is available.':'Waiting for trade simulation to publish closed replay trades.')
   :tradeRows.length
    ?tradeRows.length+' closed replay trades · select a symbol to open its historical 5M chart · unresolved positions and rejected signals are reported in separate ledgers · charges are estimated from the configured historical cost model.'
    :'Trade simulation completed with no closed trades. See the separate unresolved-position and rejected-signal ledgers for every non-closed outcome.';
 }
 if(tradeLedger){
  tradeLedger.innerHTML=tradeRows.length?tradeRows.map((row,rowIndex)=>{
   const entryEvidence=asObject(row.entry_decision_evidence);
   const entryParameters=asObject(row.entry_parameter_snapshot);
   const setupScore=num(entryEvidence.score??entryParameters.signal?.score??row.score);
   const netTradeResult=num(row.net_pnl);
   const tradeResult=netTradeResult===null?'—':netTradeResult>0?'WIN':netTradeResult<0?'LOSS':'BREAKEVEN';
   const realisedR=num(row.realised_r);
   const plannedStopRisk=num(row.estimated_stop_risk);
   const canonicalCostInclusiveR=num(row.cost_inclusive_r);
   const fallbackCostInclusiveRatio=plannedStopRisk!==null&&plannedStopRisk>0&&netTradeResult!==null
    ?netTradeResult/plannedStopRisk:null;
   const costInclusiveR=canonicalCostInclusiveR!==null
    ?canonicalCostInclusiveR
    :(fallbackCostInclusiveRatio!==null&&Number.isFinite(fallbackCostInclusiveRatio)
      ?fallbackCostInclusiveRatio:null);
   const stopHistory=Array.isArray(row.stop_history)?row.stop_history:[];
   const trailingHistory=stopHistory.filter(item=>item&&['BREAKEVEN','ATR_TRAIL'].includes(String(item.kind||'').toUpperCase()));
   const exitBarStart=Number(row.exit_bar_start_timestamp??row.exit_timestamp);
   const protectiveStopsActiveAtExit=trailingHistory.filter(item=>{
    const effective=Number(item.effective_from_timestamp??item.timestamp);
    return Number.isFinite(effective)&&Number.isFinite(exitBarStart)&&effective<=exitBarStart;
   });
   const latestProtectiveStopAtExit=protectiveStopsActiveAtExit.length
    ?protectiveStopsActiveAtExit[protectiveStopsActiveAtExit.length-1]:null;
   const latestTrailing=latestProtectiveStopAtExit;
   const exitStopKind=String(latestProtectiveStopAtExit?.kind||'').toUpperCase();
   const exitReasonLabel=String(row.exit_reason||'').toUpperCase()==='STOP'
    ?(exitStopKind==='ATR_TRAIL'?'ATR TRAILING STOP'
      :exitStopKind==='BREAKEVEN'?'COST-AWARE BREAKEVEN STOP':'INITIAL STRUCTURAL STOP')
    :String(row.exit_reason||'—').replaceAll('_',' ');
   const peakR=num(row.peak_r),mfeR=num(row.mfe_r),maeR=num(row.mae_r);
   const stopHistoryDetail=stopHistory.length
    ?'<details><summary>'+protectiveStopsActiveAtExit.length+' BE / ATR stop update(s) active at exit · '+stopHistory.length+' total</summary><pre class="mono">'+esc(JSON.stringify(stopHistory.map(item=>({
      kind:item?.kind??null,
      timestamp:item?.timestamp??null,
      effective_from_timestamp:item?.effective_from_timestamp??null,
      effective_from_ist:item?.effective_from_timestamp!=null?time(item.effective_from_timestamp):null,
      price:item?.price??null,
      activation:item?.activation??null
     }),null,2)))+'</pre></details>'
    :'—';
   const chargeDetail=row.charge_breakdown&&typeof row.charge_breakdown==='object'
    ?'<details><summary>'+esc(money(row.costs))+'</summary><pre class="mono">'+esc(JSON.stringify({
      itemised_charges:row.charge_breakdown,
      signal_reference_price:row.entry_reference??null,
      execution_bar_open_price:row.entry_reference_price??null,
      actual_entry_price:row.entry??null,
      entry_slippage_embedded_in_fill:row.entry_execution_slippage_cost??null,
      exit_reference_price:row.exit_reference_price??null,
      actual_exit_price:row.exit??null,
      exit_slippage_charged_separately:row.exit_execution_slippage_cost??row.execution_slippage_cost??null,
      cost_inclusive_r:row.cost_inclusive_r??null,
      cost_inclusive_r_status:row.cost_inclusive_r_status??null,
      accounting_reconciliation:row.accounting_reconciliation??null
     },null,2))+'</pre></details>'
    :esc(money(row.costs));
   const riskSizingRows=[
    ['Risk per trade',row.risk_per_trade_pct_applied==null?'—':pct(row.risk_per_trade_pct_applied)],
    ['Equity basis at entry',row.risk_equity_basis==null?'—':money(row.risk_equity_basis)],
    ['Risk budget',row.risk_budget==null?'—':money(row.risk_budget)],
    ['Estimated initial stop risk',row.estimated_stop_risk==null?'—':money(row.estimated_stop_risk)],
    ['Risk-budget utilisation',row.risk_budget_utilization_pct==null?'—':pct(row.risk_budget_utilization_pct)],
    ['Risk-limited quantity',row.risk_limited_quantity==null?'—':compact(row.risk_limited_quantity)],
    ['Margin-limited quantity',row.margin_limited_quantity==null?'—':compact(row.margin_limited_quantity)],
    ['Participation-limited quantity',row.participation_limited_quantity==null?'—':compact(row.participation_limited_quantity)],
    ['Final quantity',row.final_quantity==null?'—':compact(row.final_quantity)],
    ['Quantity-limiting constraint',row.quantity_limiting_constraint??'—'],
    ['Stop distance',row.stop_distance_rupees==null?'—':money(row.stop_distance_rupees)],
    ['Stop distance %',row.stop_distance_pct==null?'—':pct(row.stop_distance_pct)],
    ['Trigger-bar volume',row.trigger_bar_volume==null?'—':compact(row.trigger_bar_volume)],
    ['Participation cap',row.participation_cap_pct==null?'—':pct(row.participation_cap_pct)],
    ['Daily loss limit',row.daily_loss_limit_pct_applied==null?'—':pct(row.daily_loss_limit_pct_applied)],
    ['MIS leverage',row.mis_leverage_factor==null?'—':compact(row.mis_leverage_factor)+'×'],
    ['Cash utilisation cap',row.cash_utilization_cap_pct==null?'—':pct(row.cash_utilization_cap_pct)],
    ['Margin budget',row.margin_budget==null?'—':money(row.margin_budget)],
    ['Committed margin before entry',row.committed_margin_before_entry==null?'—':money(row.committed_margin_before_entry)],
    ['Margin reserved for this entry',row.margin_reserved==null?'—':money(row.margin_reserved)],
    ['Total margin reserved after entry',row.total_margin_reserved_after_entry==null?'—':money(row.total_margin_reserved_after_entry)],
    ['Margin utilisation',row.margin_utilization_pct==null?'—':pct(row.margin_utilization_pct)],
    ['Existing active stop risk',row.existing_active_stop_risk==null?'—':money(row.existing_active_stop_risk)],
    ['Proposed initial stop risk',row.estimated_stop_risk==null?'—':money(row.estimated_stop_risk)],
    ['Aggregate active stop risk after entry',row.aggregate_active_stop_risk_after_entry==null?'—':money(row.aggregate_active_stop_risk_after_entry)],
    ['Aggregate active-stop risk cap',row.aggregate_active_stop_risk_cap==null?'—':money(row.aggregate_active_stop_risk_cap)],
    ['Modeled adverse stop fill',row.modeled_adverse_stop_fill==null?'—':money(row.modeled_adverse_stop_fill)]
   ];
   const riskSizingDetail=riskSizingRows.some(([,value])=>value!=='—')
    ?'<details class="historical-risk-sizing"><summary>'+esc(row.risk_budget==null?'View sizing':money(row.risk_budget)+' risk budget')+'</summary><div class="historical-risk-sizing-grid">'+riskSizingRows.map(([label,value])=>'<div class="detail-row"><span>'+esc(label)+'</span><b>'+esc(value)+'</b></div>').join('')+'</div></details>'
    :'—';
   return '<tr data-historical-trade-row="'+rowIndex+'"><td><button type="button" class="historical-trade-select" data-historical-trade-index="'+rowIndex+'" aria-label="Open '+esc(row.symbol)+' historical trade chart">'+esc(row.symbol)+'</button></td>'
    +'<td>'+esc(row.side)+'</td><td class="mono historical-trade-result '+(tradeResult==='WIN'?'result-win':tradeResult==='LOSS'?'result-loss':'')+'">'+esc(tradeResult)+'</td><td class="mono">'+(setupScore===null?'—':setupScore.toFixed(2))+'</td><td class="mono">'+esc(time(row.entry_timestamp))+'</td>'
    +'<td class="mono">'+esc(row.entry_reference??'—')+'</td>'
    +'<td class="mono">'+esc(row.entry_reference_price??'—')+'</td>'
    +'<td class="mono">'+esc(row.entry)+'</td><td class="mono">'+esc(
      row.exit_bar_start_timestamp!=null&&row.exit_bar_end_timestamp!=null
       ?time(row.exit_bar_start_timestamp)+'–'+time(row.exit_bar_end_timestamp)
       :time(row.exit_timestamp)
     )+'</td>'
    +'<td class="mono">'+esc(row.exit)+'</td><td class="mono">'+esc(row.qty)+'</td><td>'+riskSizingDetail+'</td>'
    +'<td class="mono">'+esc(row.initial_stop)+'</td><td class="mono">'+esc(row.stop)+'</td>'
    +'<td>'+esc(money(row.gross_pnl))+'</td>'
    +'<td>'+chargeDetail+'</td><td>'+esc(money(row.net_pnl))+'</td>'
    +'<td class="mono">'+(formatR(realisedR))+'</td>'
    +'<td class="mono">'+(costInclusiveR===null?'—':costInclusiveR.toFixed(2)+'R')+'</td>'
    +'<td class="mono">'+(peakR===null?'—':peakR.toFixed(2)+'R')+'</td>'
    +'<td>'+(protectiveStopsActiveAtExit.length?'YES':'NO')+'</td>'
    +'<td class="mono">'+protectiveStopsActiveAtExit.length+'</td>'
    +'<td class="mono">'+(latestTrailing?esc(latestTrailing.price??'—'):'—')+'</td>'
    +'<td class="mono">'+(mfeR===null?'—':mfeR.toFixed(2)+'R')+' / '+(maeR===null?'—':maeR.toFixed(2)+'R')+'</td>'
    +'<td>'+stopHistoryDetail+'<span>'+esc(exitReasonLabel)+'</span></td></tr>';
  }).join(''):'<tr><td colspan="25" class="empty-cell">'+(!haveBacktest?'Waiting for completed trade simulation.':'No completed replay trades; unresolved positions are reported separately and are not treated as closed.')+'</td></tr>';
  if(!tradeLedger.dataset.chartBound){
   tradeLedger.dataset.chartBound='1';
   tradeLedger.addEventListener('click',event=>{
    const button=event.target.closest('[data-historical-trade-index]');
    if(!button)return;
    const selected=Number(button.dataset.historicalTradeIndex);
    const currentRows=Array.isArray(state.historicalTradeRows)?state.historicalTradeRows:[];
    if(!Number.isInteger(selected)||selected<0||selected>=currentRows.length)return;
    stopHistoricalTradePlayback();
    state.historicalTradeChartMode='full';
    state.historicalTradeChartVisibleBars=1;
    state.selectedHistoricalTradeIndex=selected;
    renderHistoricalTradeChart(currentRows[selected],selected);
    tradeLedger.querySelectorAll('[data-historical-trade-row]').forEach(row=>row.classList.toggle('historical-trade-row-selected',Number(row.dataset.historicalTradeRow)===selected));
   });
  }
  const selectedIndex=Number.isInteger(state.selectedHistoricalTradeIndex)&&state.selectedHistoricalTradeIndex>=0&&state.selectedHistoricalTradeIndex<tradeRows.length?state.selectedHistoricalTradeIndex:0;
  if(tradeRows.length){
   state.selectedHistoricalTradeIndex=selectedIndex;
   if(tradePicker)tradePicker.value=String(selectedIndex);
   tradeLedger.querySelectorAll('[data-historical-trade-row]').forEach(row=>row.classList.toggle('historical-trade-row-selected',Number(row.dataset.historicalTradeRow)===selectedIndex));
   renderHistoricalTradeChart(tradeRows[selectedIndex],selectedIndex);
  }else{
   state.selectedHistoricalTradeIndex=null;
   if(tradePicker)tradePicker.value='';
   renderHistoricalTradeChart(null,0);
  }
 }
 const wf=result.walk_forward||{};
 const wfReady=!result.is_partial||Object.prototype.hasOwnProperty.call(result,'walk_forward');
 const wfStatus=String(wf.status||'NOT RUN').replaceAll('_',' ');
 set('historical-walk-forward',!wfReady
  ?(runStatus==='ERROR'?'Walk-forward not calculated · replay ended before validation completed':'Walk-forward pending final coverage assessment')
  :'Chronological validation: '+wfStatus+' · '+(wf.total_trades??wf.trades_available??0)+' trades; locked holdout '+(wf.locked_holdout_trades??0)+(wf.locked_holdout?.expectancy_r!==undefined?' · holdout expectancy '+wf.locked_holdout.expectancy_r+' R · PF '+formatProfitFactor(wf.locked_holdout.profit_factor):''));
 const wfBody=$('historical-walk-forward-folds');
 const wfNote=$('historical-walk-forward-note');
 if(wfBody){
  const foldRows=Array.isArray(wf.folds)?wf.folds:[];
  const renderWfRow=(label,period,count,metrics,embargo)=>'<tr><td>'+esc(label)+'</td><td>'+esc(period)+'</td><td>'+esc(count??'—')+'</td><td>'+esc(metrics?.expectancy_r==null?'—':Number(metrics.expectancy_r).toFixed(3)+'R')+'</td><td>'+esc(metrics?.win_rate_pct==null?'—':pct(metrics.win_rate_pct))+'</td><td>'+esc(formatProfitFactor(metrics?.profit_factor))+'</td><td>'+esc(Array.isArray(metrics?.bootstrap_expectancy_95pct)?metrics.bootstrap_expectancy_95pct.map(x=>Number(x).toFixed(3)).join(' to ')+'R':'—')+'</td><td>'+esc(embargo??'—')+'</td></tr>';
  const minimumTrades=Number(wf.minimum_trades_required??150);
  const availableTrades=Number(wf.total_trades??wf.trades_available??0);
  const insufficientSample=wfReady&&availableTrades<minimumTrades;
  const rows=insufficientSample?[]:foldRows.map(row=>renderWfRow('FOLD '+row.fold,String(row.validation_start||'—')+' → '+String(row.validation_end||'—'),row.validation_trades,row.metrics,String(row.embargo_trades_applied??0)+' trades / '+String(row.embargo_timestamp_groups??0)+' groups'));
  if(insufficientSample){
   for(let fold=1;fold<=3;fold++)rows.push(renderWfRow('DEVELOPMENT FOLD '+fold,'Not evaluated',0,null,'Not applied'));
   rows.push(renderWfRow('LOCKED HOLDOUT','Not evaluated',0,null,'Not applied'));
  }else if(wf.locked_holdout)rows.push(renderWfRow('LOCKED HOLDOUT',String(wf.holdout_start||'—')+' → '+String(wf.holdout_end||'—'),wf.locked_holdout_trades,wf.locked_holdout,'NONE'));
  wfBody.innerHTML=rows.length?rows.join(''):'<tr><td colspan="8" class="empty-cell">'+esc(!wfReady?'Waiting for final coverage and walk-forward calculation.':wf.reason||wf.warning||('No fold results: '+wfStatus))+'</td></tr>';
 }
 if(wfNote){
  const methodNote=wf.status==='CHRONOLOGICAL_RESEARCH_ONLY'
   ?'Fixed strategy evaluated on chronological exit-time slices; no per-fold parameter re-optimisation is performed. Same-exit-bar groups stay intact, but overlapping trade holding windows are not purged.'
   :'';
  wfNote.textContent=wfReady?[methodNote,insufficientSample?'NOT EVALUATED: '+availableTrades+' / '+minimumTrades+' required closed trades. Development folds and locked holdout have no performance metrics.':String(wf.warning||wf.reason||'Chronological research metrics only; fold and holdout results are not proof of independent out-of-sample performance.')].filter(Boolean).join(' ')
   :'Fold-level results are withheld until history coverage is assessed and the replay reaches its final validation stage.';
 }
 const sessionFilter=result.intraday_session_filter||{};
 const excluded=Number(sessionFilter.excluded_non_session_candles||0);
 const invalidExcluded=Number(sessionFilter.excluded_invalid_candles||0);
 const misalignedRows=Object.entries(sessionFilter.misaligned_by_symbol||{}).map(([symbol,count])=>symbol+' '+count).join(', ');
 const invalidTimestampRows=Object.entries(sessionFilter.invalid_by_symbol||{}).map(([symbol,count])=>symbol+' '+count).join(', ');
 const filterNote='NSE session data filter (evaluation + warm-up): '+String(sessionFilter.accepted_candles??'—')+' accepted · '+excluded+' non-session candles excluded · '+invalidExcluded+' invalid/misaligned timestamp rows excluded'+(misalignedRows?' · misaligned: '+misalignedRows:'')+(invalidTimestampRows?' · invalid timestamps: '+invalidTimestampRows:'')+(sessionFilter.excluded_by_symbol&&Object.keys(sessionFilter.excluded_by_symbol).length?' · affected symbols: '+Object.keys(sessionFilter.excluded_by_symbol).join(', '):'')+'.';
 const coverage=result.history_coverage||{};
 const niftyCoverage=coverage.nifty_intraday_5m_coverage||{},niftyWarmupCoverage=coverage.nifty_intraday_5m_warmup_coverage||{},vixCoverage=coverage.india_vix_intraday_5m_coverage||{};
 const chunkPolicy=coverage.provider_chunk_policy||{};
 const dailyBySymbol=coverage.daily_history_coverage_by_symbol||{};
 const intradayBySymbol=coverage.intraday_5m_by_symbol||{};
 const intradayWarmupBySymbol=coverage.intraday_5m_warmup_by_symbol||{};
 const coverageStatus=String(coverage.status||'NOT_REPORTED').toUpperCase();
 const coverageTone=coverageStatus==='COMPLETE'?'good':coverageStatus==='PARTIAL'?'warn':'neutral';
 const coverageRows=[...new Set([...Object.keys(dailyBySymbol),...Object.keys(intradayBySymbol),...Object.keys(intradayWarmupBySymbol)])].sort().map(symbol=>{
  const d=dailyBySymbol[symbol]||{},m=intradayBySymbol[symbol]||{},mw=intradayWarmupBySymbol[symbol]||{};
  const dailyState=String(d.status||'NOT_REPORTED').toUpperCase();
  const intradayState=String(m.status||'NOT_REPORTED').toUpperCase();
  const warmupState=String(mw.status||'NOT_REPORTED').toUpperCase();
  const issues=[];
  if(d.missing_sessions)issues.push(d.missing_sessions+' missing daily sessions');
  if(d.duplicate_sessions)issues.push(d.duplicate_sessions+' duplicate daily sessions');
  if(d.invalid_rows)issues.push(d.invalid_rows+' invalid daily rows');
  if(m.missing_candles)issues.push(m.missing_candles+' missing 5M candles');
  if(m.duplicate_timestamps)issues.push(m.duplicate_timestamps+' duplicate timestamps');
  if(m.unexpected_timestamps)issues.push(m.unexpected_timestamps+' unexpected timestamps');
  if(m.invalid_rows)issues.push(m.invalid_rows+' invalid rows');
  if(mw.missing_candles)issues.push(mw.missing_candles+' missing 5M warm-up candles');
  if(mw.duplicate_timestamps)issues.push(mw.duplicate_timestamps+' duplicate warm-up timestamps');
  if(mw.unexpected_timestamps)issues.push(mw.unexpected_timestamps+' unexpected warm-up timestamps');
  if(mw.invalid_rows)issues.push(mw.invalid_rows+' invalid warm-up rows');
  if(!Object.keys(mw).length)issues.push('5M warm-up coverage not recorded by this report version');
  if(d.prior_warmup_sessions_ready===false)issues.push('daily warm-up not ready');
  const warmupEligible=Object.keys(mw).length>0&&mw.status==='COMPLETE';
  const eligible= m.status==='COMPLETE' && warmupEligible && d.status==='COMPLETE' && d.prior_warmup_sessions_ready!==false && !(coverage.daily_failures||{})[symbol] && !(coverage.intraday_5m_failures||{})[symbol] && !(coverage.symbols_skipped_by_replay||{})[symbol];
  return '<tr><td>'+esc(symbol)+'</td><td>'+esc(dailyState)+' · '+esc(d.observed_sessions??'—')+'/'+esc(d.expected_sessions??'—')+'</td><td>'+esc(intradayState)+' · '+esc(m.observed_candles??'—')+'/'+esc(m.expected_candles??'—')+'</td><td>'+esc(warmupState)+' · '+esc(mw.observed_candles??'—')+'/'+esc(mw.expected_candles??'—')+'</td><td>'+esc(eligible?'REPLAY ELIGIBLE':'EXCLUDED / REVIEW')+'</td><td>'+esc(issues.join('; ')||'No reported coverage issue')+'</td></tr>';
 }).join('');
 const gapSamples=[
  ...Object.entries(intradayBySymbol).flatMap(([symbol,item])=>(item.missing_timestamp_samples||item.gap_samples||[]).map(row=>({symbol,coverage_type:'EVALUATION',...row}))),
  ...Object.entries(intradayWarmupBySymbol).flatMap(([symbol,item])=>(item.missing_timestamp_samples||item.gap_samples||[]).map(row=>({symbol,coverage_type:'WARM-UP',...row})))
 ].slice(0,30);
 const dailyMissingSamples=Object.entries(dailyBySymbol).flatMap(([symbol,item])=>(item.missing_date_samples||[]).map(date=>({symbol,date}))).slice(0,30);
 const timestampSamples=Object.entries(intradayBySymbol).flatMap(([symbol,item])=>[
  ...(item.duplicate_timestamp_samples||[]).map(row=>({symbol,type:'DUPLICATE',at:row.timestamp_ist||row.timestamp})),
  ...(item.unexpected_timestamp_samples||[]).map(row=>({symbol,type:'UNEXPECTED',at:row.timestamp_ist||row.timestamp}))
 ]).slice(0,30);
 const failureRows=[
  ...Object.entries(coverage.daily_failures||{}).map(([symbol,reason])=>({kind:'DAILY',symbol,reason,impact:'EXCLUDES SYMBOL'})),
  ...Object.entries(coverage.intraday_5m_failures||{}).map(([symbol,reason])=>({kind:'5M',symbol,reason,impact:'REVIEW EVALUATION / WARM-UP DATES'})),
  ...Object.entries(coverage.index_intraday_5m_failures||{}).map(([symbol,reason])=>({kind:'NIFTY 5M',symbol,reason,impact:'BLOCKS REPLAY'})),
  ...Object.entries(coverage.vix_intraday_5m_failures||{}).map(([symbol,reason])=>({kind:'VIX 5M',symbol,reason,impact:'REDUCES CONFIDENCE'})),
  ...Object.entries(coverage.symbols_skipped_by_replay||{}).map(([symbol,reason])=>({kind:'REPLAY',symbol,reason,impact:'EXCLUDES SYMBOL'}))
 ];
 const marketRows=[
  ['NIFTY daily context',coverage.nifty_daily_context_status||'UNKNOWN',coverage.nifty_daily_sessions_available??'—','Daily context required; failure blocks historical regime context.'],
  ['NIFTY 5M warm-up',niftyWarmupCoverage.status||'NOT_REPORTED',niftyWarmupCoverage.observed_candles??'—','Prior NIFTY bars seed regime indicators; incomplete warm-up blocks all regime decisions.'],
  ['NIFTY 5M evaluation',coverage.nifty_intraday_5m_status||'UNKNOWN',niftyCoverage.observed_candles??'—', 'Missing or invalid expected NIFTY timestamps block the replay.'],
  ['India VIX 5M context',coverage.india_vix_intraday_5m_status||'UNKNOWN',vixCoverage.observed_candles??'—','Unavailable VIX observations fail closed for affected regime decisions; inspect reported failures.']
 ];
 const duplicateKnown=coverage.duplicate_diagnostics_complete===true;
 const duplicateText='Duplicate provider rows collapsed: '+String(coverage.duplicate_rows_collapsed??'—')+(duplicateKnown?' (diagnostics complete).':' (original duplicate counts are not fully available for every cached series).');
 const limitationItems=[filterNote,...(replay.limitations||[]),result.walk_forward?.reason||'',result.outcome_validation?.warning||'',result.research_warning||''].filter(Boolean);
 const list=$('historical-limitations');
 if(list){
  const dailyWarmupStart=coverage.daily_warmup_start||'—';
  const intradayWarmupStart=coverage.intraday_5m_warmup_start||coverage.intraday_5m_request_start||'—';
  const intradayWarmupEnd=coverage.intraday_5m_warmup_end||'—';
  const requestedStart=coverage.requested_period_start||'—',requestedEnd=coverage.requested_period_end||'—';
  const dailyRequired=coverage.daily_warmup_sessions_required??coverage.daily_required_sessions??'—';
  const summary=(label,value)=>'<div class="metric-card"><div class="metric-label">'+esc(label)+'</div><div class="metric-value metric-value-small">'+esc(value)+'</div></div>';
  const missingIntraday=Number(coverage.intraday_5m_missing_candles||0),expectedIntraday=Number(coverage.intraday_5m_expected_candles||0),observedIntraday=Number(coverage.intraday_5m_observed_candles||0);
  const intradayWarmupRows=Object.values(intradayWarmupBySymbol);
  const warmup5mExpected=intradayWarmupRows.reduce((sum,row)=>sum+(Number(row.expected_candles)||0),0);
  const warmup5mObserved=intradayWarmupRows.reduce((sum,row)=>sum+(Number(row.observed_candles)||0),0);
  const warmup5mMissing=intradayWarmupRows.reduce((sum,row)=>sum+(Number(row.missing_candles)||0),0);
  const warmup5mIncomplete=intradayWarmupRows.filter(row=>row.status!=='COMPLETE').length;
  const dailyWarmupRows=Object.values(dailyBySymbol);
  const warmupReady=dailyWarmupRows.filter(x=>x.prior_warmup_sessions_ready===true).length;
  const warmupNotReady=dailyWarmupRows.filter(x=>x.prior_warmup_sessions_ready===false).length;
  const warmupSummary='Required prior daily sessions: '+dailyRequired+' · symbols meeting warm-up: '+(warmupReady||'—')+'/'+(coverage.symbols_expected??'—')+' · not ready: '+warmupNotReady+'.';
  const hasRvolDiagnostics=Object.prototype.hasOwnProperty.call(diag,'rvol_unavailable_reasons');
  const rvolReasons=diag.rvol_unavailable_reasons||{};
  const rvolUnavailableCount=hasRvolDiagnostics?Object.values(rvolReasons).reduce((sum,value)=>sum+(Number(value)||0),0):null;
  const rvolReasonText=hasRvolDiagnostics?(Object.entries(rvolReasons).map(([reason,count])=>reason.replaceAll('_',' ')+' '+count).join(' · ')||'No RVOL-unavailable evaluation bars reported.'):'Not recorded by this report version.';
  const intradayWarmupText='Intraday 5M warm-up fetched: '+intradayWarmupStart+' → '+intradayWarmupEnd+' ('+String(coverage.intraday_5m_warmup_calendar_days??chunkPolicy.intraday_warmup_calendar_days??'—')+' calendar days). Constituent warm-up coverage: '+(intradayWarmupRows.length?warmup5mObserved+'/'+warmup5mExpected+' candles · '+warmup5mMissing+' missing · '+warmup5mIncomplete+' symbols incomplete':'NOT_REPORTED')+'. NIFTY warm-up coverage: '+String(niftyWarmupCoverage.status||'NOT_REPORTED')+' · '+String(niftyWarmupCoverage.observed_candles??'—')+'/'+String(niftyWarmupCoverage.expected_candles??'—')+' candles · '+String(niftyWarmupCoverage.missing_candles??'—')+' missing. RVOL requires '+String(coverage.intraday_rvol_reference_sessions_required??20)+' prior regular sessions; NIFTY regime context requires '+String(coverage.minimum_nifty_15m_context_bars??30)+' completed 15M bars. Warm-up candles initialise indicators only and are excluded from the selected evaluation period. RVOL unavailable: '+(rvolUnavailableCount===null?'—':rvolUnavailableCount)+' bars · '+rvolReasonText;
  const failureHtml=failureRows.length?'<div class="table-scroll"><table class="wide-table"><thead><tr><th>SERIES</th><th>SYMBOL</th><th>REASON</th><th>IMPACT</th></tr></thead><tbody>'+failureRows.map(x=>'<tr><td>'+esc(x.kind)+'</td><td>'+esc(x.symbol)+'</td><td>'+esc(x.reason)+'</td><td>'+esc(x.impact)+'</td></tr>').join('')+'</tbody></table></div>':'<p class="scanner-panel-copy">No explicit history retrieval or replay-exclusion failures were reported.</p>';
  const symbolHtml=coverageRows?'<div class="table-scroll"><table class="wide-table"><thead><tr><th>SYMBOL</th><th>DAILY COVERAGE</th><th>5M EVALUATION</th><th>5M WARM-UP</th><th>REPLAY STATUS</th><th>ISSUES</th></tr></thead><tbody>'+coverageRows+'</tbody></table></div>':'<p class="scanner-panel-copy">Per-symbol coverage has not been published.</p>';
  const sampleHtml=(title,rows,render)=>rows.length?'<h4>'+esc(title)+'</h4><ul class="research-limitations">'+rows.map(render).map(x=>'<li>'+x+'</li>').join('')+'</ul>':'';
  list.innerHTML='<section class="research-coverage-section"><h4>1 · Replay window and overall coverage</h4><div class="metric-grid">'+summary('COVERAGE STATUS',coverageStatus)+' '+summary('REQUESTED PERIOD',String(coverage.requested_period||result.replay_period?.key||'—'))+' '+summary('EVALUATION DATES',requestedStart+' → '+requestedEnd)+' '+summary('NSE SESSIONS',String(coverage.evaluation_session_days??'—'))+' '+summary('5M CANDLE COVERAGE',observedIntraday+'/'+(expectedIntraday||'—'))+' '+summary('MISSING 5M CANDLES',String(missingIntraday))+'</div><p class="scanner-panel-copy">Actual 5M range: '+esc(coverage.intraday_5m_coverage_start||'—')+' → '+esc(coverage.intraday_5m_coverage_end||'—')+' · NSE evaluation sessions: '+esc(coverage.evaluation_session_start||'—')+' → '+esc(coverage.evaluation_session_end||'—')+'. FYERS request chunks: 5M up to '+esc(chunkPolicy.intraday_max_calendar_day_span??'—')+' calendar days; daily up to '+esc(chunkPolicy.daily_max_calendar_day_span??'—')+' calendar days. Synthetic candle fill: '+(chunkPolicy.no_synthetic_candle_fill===true?'DISABLED':'not confirmed')+'.</p><h4>2 · Daily warm-up and indicator readiness</h4><p class="scanner-panel-copy">Daily warm-up begins '+esc(dailyWarmupStart)+'. '+esc(warmupSummary)+' Daily history complete: '+esc(coverage.daily_symbols_loaded??'—')+'/'+esc(coverage.symbols_expected??'—')+' symbols. Prior-session readiness is shown per symbol below; missing warm-up data is not silently treated as valid.</p><h4>3 · Intraday warm-up and market-regime readiness</h4><p class="scanner-panel-copy">'+esc(intradayWarmupText)+'</p><h4>4 · Per-symbol coverage and eligibility</h4>'+symbolHtml+'<h4>5 · Market-context evidence</h4><div class="table-scroll"><table class="wide-table"><thead><tr><th>SERIES</th><th>STATUS</th><th>OBSERVATIONS / SESSIONS</th><th>INTERPRETATION</th></tr></thead><tbody>'+marketRows.map(x=>'<tr>'+x.map(v=>'<td>'+esc(v)+'</td>').join('')+'</tr>').join('')+'</tbody></table></div><p class="scanner-panel-copy">NIFTY daily and 5M are shared market-context dependencies. Missing or discontinuous NIFTY 5M history blocks the baseline replay. India VIX is handled fail-closed when unavailable; the report does not fabricate a substitute series.</p><h4>6 · Integrity samples and limitations</h4><p class="scanner-panel-copy">'+esc(duplicateText)+'</p>'+sampleHtml('Missing 5M evaluation / warm-up timestamp samples (IST)',gapSamples,x=>esc(x.symbol)+' · '+esc(x.coverage_type)+' · '+esc(x.timestamp_ist||x.timestamp||'timestamp unavailable'))+sampleHtml('Missing daily session samples',dailyMissingSamples,x=>esc(x.symbol)+' · '+esc(x.date))+sampleHtml('Duplicate / unexpected timestamp samples',timestampSamples,x=>esc(x.symbol)+' · '+esc(x.type)+' · '+esc(x.at))+'<h4>Retrieval failures and their impact</h4>'+failureHtml+'<h4>Replay assumptions and evidence not available historically</h4><ul class="research-limitations">'+limitationItems.map(x=>'<li>'+esc(x)+'</li>').join('')+'</ul>';
 }
 const rejects=(bt.rejected_signals||[]).reduce((acc,x)=>(acc[x.reason]=(acc[x.reason]||0)+1,acc),{});
 const rejectText=Object.entries(rejects).map(([k,v])=>k.replaceAll('_',' ')+' '+v).join(' · ');
 const runActive=['QUEUED','RUNNING','QUEUED_FOR_SAFE_WINDOW','QUEUED_UNTIL_MARKET_CLOSE'].includes(String(payload?.status||'').toUpperCase());
 const available=(result.available_sections||[]).map(x=>String(x).replaceAll('_',' '));
 const hp=result.history_progress||{};
 const historyLabel=hp.daily_symbols_expected
  ?'History '+(hp.daily_symbols_loaded??0)+'/'+hp.daily_symbols_expected+' daily · '+(hp.intraday_symbols_loaded??0)+'/'+(hp.intraday_symbols_expected??0)+' 5M'
  :'';
 const reportStatus=String(payload?.status||'').toUpperCase();
 const reportPrefix=reportStatus==='ERROR'?'ERROR AFTER REPORT PUBLICATION · ':reportStatus==='PARTIAL'?'PARTIAL COVERAGE · ':'Completed ';
 const reportFailure=reportStatus==='ERROR'?(payload?.last_error||payload?.detail||'A later historical research stage failed.')+' · ':'';
 const reportStartedAt=result.started_at||payload?.started_at||null;
 const codeProvenance=result.code_provenance||{};
 const codeRevision=String(codeProvenance.commit||'UNAVAILABLE');
 const codeTreeStatus=String(codeProvenance.working_tree_status||'UNKNOWN');
 const requestedPeriodKey=String(payload?.requested_period||'').toUpperCase();
 const displayedPeriodKey=String(result.replay_period?.key||result.requested_period||'').toUpperCase();
 const resultCreatedMs=Date.parse(result.created_at||'');
 const queuedAtMs=Date.parse(payload?.queued_at||'');
 const previousReportRetained=runActive&&(
  (requestedPeriodKey&&displayedPeriodKey&&requestedPeriodKey!==displayedPeriodKey)
  ||(Number.isFinite(resultCreatedMs)&&Number.isFinite(queuedAtMs)&&resultCreatedMs<queuedAtMs)
 );
 const periodNames={'1M':'1 month','3M':'3 months','6M':'6 months','1Y':'1 year'};
 set('historical-warning',runActive
  ?previousReportRetained
   ?'NEW REPLAY QUEUED · '+(periodNames[requestedPeriodKey]||requestedPeriodKey)+' is waiting to start. The metrics currently displayed belong to the previous '+(periodNames[displayedPeriodKey]||displayedPeriodKey)+' report and are not results of this run. '+(historyLabel?historyLabel+' · ':'')+'Research only; no execution authority.'
   :'LIVE PARTIAL REPORT · '+(historyLabel?historyLabel+' · ':'')+(available.length?'Available: '+available.join(' · '):'Waiting for the first completed section')+' · Remaining sections will appear as each stage finishes. Research only; no execution authority.'
  :reportPrefix+time(result.created_at)+' · STARTED '+(reportStartedAt?time(reportStartedAt):'NOT RECORDED')+' · CODE '+codeRevision.slice(0,12)+' ('+codeTreeStatus+') · '+String(replay.method||'')+' · '+reportFailure+(rejectText?'Sizing / execution rejections: '+rejectText+' · ':'')+'Research only; not evidence of future profitability.');
}
let scannerProgressBusy=false;
async function refreshScannerProgress(){
 if(scannerProgressBusy||state.busy||document.hidden||state.page!=='scanner')return;
 scannerProgressBusy=true;
 try{
  const payload=asObject(await api('/api/strategy/scan/research/status',{cache:'no-store'},8000));
  if(state.page!=='scanner')return;
  state.scanner={...(state.scanner||{}),...payload};
  const status=String(payload.last_status||payload.status||'UNKNOWN').toUpperCase();
  set('scanner-status',payload.last_status||payload.status||'UNKNOWN');
  renderScanProgress(payload.scan_progress||null,status,payload.last_reason||payload.last_scan_error_detail||'');
 }catch(error){set('scan-progress-detail','Scanner progress poll failed; retaining last confirmed stage: '+error.message);}
 finally{scannerProgressBusy=false;}
}
let historicalRefreshSeq=0;
async function refreshHistorical(){
 const requestSeq=++historicalRefreshSeq;
 try{
  const payload=await api('/api/strategy/historical-validation/status',{},10000);
  if(requestSeq!==historicalRefreshSeq)return;
  renderHistorical(payload);
 }catch(error){
  if(requestSeq!==historicalRefreshSeq)return;
  set('historical-warning','Historical validation status unavailable: '+error.message);
 }
}
const diagnosticsPanel=$('historical-diagnostics');
if(diagnosticsPanel&&!diagnosticsPanel.dataset.bound){
 diagnosticsPanel.dataset.bound='1';
 diagnosticsPanel.addEventListener('toggle',()=>{
  if(diagnosticsPanel.open)renderHistoricalDiagnosticsPayload(state.historical);
 });
}
const diagnosticsCopyButton=$('copy-historical-diagnostics');
if(diagnosticsCopyButton&&!diagnosticsCopyButton.dataset.bound){
 diagnosticsCopyButton.dataset.bound='1';
 diagnosticsCopyButton.addEventListener('click',async()=>{
  const source=$('historical-diagnostics-json');
  const status=$('historical-diagnostics-copy-status');
  const content=source?.textContent||'';
  if(!content.trim()){if(status)status.textContent='No diagnostics are available to copy.';return;}
  try{
   let copied=false;
   if(navigator.clipboard?.writeText){
    try{await navigator.clipboard.writeText(content);copied=true;}catch(_error){}
   }
   if(!copied){
    const helper=document.createElement('textarea');helper.value=content;helper.setAttribute('readonly','');
    helper.style.position='fixed';helper.style.opacity='0';document.body.appendChild(helper);helper.select();
    try{copied=document.execCommand('copy');}finally{helper.remove();}
   }
   if(!copied)throw new Error('Clipboard copy was blocked by the browser.');
   if(status)status.textContent='Copied complete historical replay diagnostics.';
  }catch(error){
   if(status)status.textContent='Copy unavailable: '+String(error?.message||error)+'. Select the JSON text above and copy it manually.';
  }
 });
}
let historicalMonthOptions=[];
function selectedHistoricalMonths(){return Array.from(document.querySelectorAll('#historical-month-options input[type="checkbox"]:checked')).map(input=>input.value);}
function updateHistoricalMonthSummary(){
 const labels=selectedHistoricalMonths().map(value=>historicalMonthOptions.find(item=>item.value===value)?.label||value);
 set('historical-period-summary','Selected months: '+(labels.join(', ')||'None selected')+'. Indicator warm-up is fetched separately; only selected months generate entries.');
}
function renderHistoricalMonthOptions(){
 const host=$('historical-month-options');if(!host)return;
 if(!historicalMonthOptions.length){host.innerHTML='<span class="historical-month-loading">No month options available.</span>';return;}
 host.innerHTML=historicalMonthOptions.map(item=>'<label class="historical-month-option"><input type="checkbox" value="'+esc(item.value)+'"><span>'+esc(item.label)+'</span></label>').join('');
}
async function loadHistoricalMonthOptions(){
 const host=$('historical-month-options');if(!host)return;
 try{const payload=await api('/api/historical-validation/month-options',{},10000);historicalMonthOptions=Array.isArray(payload?.months)?payload.months:[];renderHistoricalMonthOptions();}
 catch(error){host.innerHTML='<span class="historical-month-loading">Month options unavailable: '+esc(error.message||error)+'</span>';}
}
const historicalSelectAll=$('historical-select-all');
if(historicalSelectAll)historicalSelectAll.addEventListener('click',()=>{document.querySelectorAll('#historical-month-options input[type="checkbox"]').forEach(input=>{input.checked=true;});updateHistoricalMonthSummary();});
const historicalClearMonths=$('historical-clear-months');
if(historicalClearMonths)historicalClearMonths.addEventListener('click',()=>{document.querySelectorAll('#historical-month-options input[type="checkbox"]').forEach(input=>{input.checked=false;});updateHistoricalMonthSummary();});
const historicalMonthHost=$('historical-month-options');
if(historicalMonthHost)historicalMonthHost.addEventListener('change',updateHistoricalMonthSummary);
const historicalButton=$('run-historical-validation');
if(historicalButton)historicalButton.addEventListener('click',async()=>{
 historicalButton.disabled=true;
 const selectedMonths=selectedHistoricalMonths();
 if(!selectedMonths.length){toast('Select at least one replay month.');historicalButton.disabled=false;return;}
 try{const response=await api('/api/historical-validation/run?months='+encodeURIComponent(selectedMonths.join(',')),{method:'POST'},12000);toast(response.message||'Selected-month historical replay queued.');await refreshHistorical();}
 catch(error){toast('Unable to start historical validation: '+error.message);}
 finally{try{await refreshHistorical();}catch(_error){}const active=['QUEUED','RUNNING','QUEUED_FOR_SAFE_WINDOW','QUEUED_UNTIL_MARKET_CLOSE'].includes(String(state.historical?.status||'').toUpperCase());const blocked=state.historical?.research_scheduler?.market_window?.historical_validation_allowed===false;const host=$('historical-month-options');if(host)host.querySelectorAll('input[type="checkbox"]').forEach(input=>{input.disabled=active;});if(historicalSelectAll)historicalSelectAll.disabled=active;if(historicalClearMonths)historicalClearMonths.disabled=active;historicalButton.disabled=active||blocked;historicalButton.textContent=active?'Replay running…':blocked?'Research unavailable':'Run historical replay ↗';}
});
loadHistoricalMonthOptions();
let positionRefreshBusy=false,positionRefreshGeneration=0;
async function refreshPositionSnapshot(){
 if(positionRefreshBusy||state.busy||document.hidden)return;
 positionRefreshBusy=true;const generation=++positionRefreshGeneration;
 try{
  const [monitor,goldResult]=await Promise.all([api('/api/paper/monitor',{},10000),api('/api/dashboard/gold',{},10000).then(data=>({ok:true,data})).catch(()=>({ok:false,data:state.gold}))]);
  if(generation!==positionRefreshGeneration||state.busy)return;
  if(goldResult.ok){state.gold=asObject(goldResult.data);markSnapshot('closed-positions','snapshot-closed-positions-freshness',null,'closed paper trades');}
  safeRender('positions',()=>renderMonitor(asObject(monitor),state.gold));
  safeRender('overview status',renderOverviewCommandCenter);
 }catch(error){/* The primary refresh reports service-level failures. */}
 finally{positionRefreshBusy=false;}
}
let refreshQueued=false,refreshGeneration=0;
async function refreshAll(){
 if(state.busy){refreshQueued=true;return;}
 diag('INITIAL SNAPSHOT REFRESH STARTED');
 state.busy=true;refreshQueued=false;const generation=++refreshGeneration;++positionRefreshGeneration;
 const feedSeq=++panelRequestSeq.datafeed,journalSeq=++panelRequestSeq.journal;
 try{
  const sources=[
   {name:'dashboard',path:'/api/dashboard',timeout:25000},
   {name:'journal / closed positions',path:'/api/dashboard/gold'},
   {name:'paper positions',path:'/api/paper/monitor',timeout:25000},
   {name:'analytics',path:'/api/analytics'},
   {name:'health',path:'/healthz'},
   {name:'FYERS status',path:'/api/fyers/status'},
   {name:'scanner status',path:'/api/strategy/scan/research/status'},
   {name:'data-feed quality',path:'/api/data-feed/quality'},
   {name:'excursion analytics',path:'/api/analytics/excursions'},
   {name:'startup alignment',path:'/api/startup/alignment'}
  ];
  const requestSource=source=>api(source.path,{},source.timeout||20000);
  let tasks=await Promise.allSettled(sources.map(requestSource));
  // Retry only failed read-only snapshots once. This handles short-lived server
  // contention without repeating successful requests or mutating trading state.
  const retryIndexes=tasks.map((task,index)=>task.status==='rejected'?index:-1).filter(index=>index>=0);
  if(retryIndexes.length){
   await new Promise(resolve=>setTimeout(resolve,350));
   const retried=await Promise.allSettled(retryIndexes.map(index=>requestSource(sources[index])));
   for(let offset=0;offset<retryIndexes.length;offset++){
    const index=retryIndexes[offset];
    if(retried[offset].status==='fulfilled')tasks[index]=retried[offset];
   }
  }
  const val=i=>tasks[i].status==='fulfilled'?tasks[i].value:null;
  if(generation!==refreshGeneration)return;
  const successCount=tasks.filter(t=>t.status==='fulfilled').length;
  diag('INITIAL SNAPSHOT RESULTS · '+successCount+'/'+tasks.length+' endpoints succeeded'+(successCount<tasks.length?' · '+failedSources.join(' | '):''),successCount===0?'error':'info');
  const failedSources=tasks.map((task,index)=>task.status==='rejected'?sources[index].name+' ('+sources[index].path+'): '+(task.reason?.message||'request failed'):null).filter(Boolean);
  if(val(1)&&journalSeq===panelRequestSeq.journal){state.gold=asObject(val(1));markSnapshot('closed-positions','snapshot-closed-positions-freshness',null,'closed paper trades');}
  if(val(0))safeRender('portfolio',()=>renderDashboard(asObject(val(0))));else showError('Dashboard');
  if(val(2))safeRender('positions',()=>renderMonitor(asObject(val(2)),state.gold));
  if(val(3))safeRender('analytics',()=>renderAnalytics(asObject(val(3))));
  if(val(5))state.fyers=asObject(val(5));
  if(val(7)&&feedSeq===panelRequestSeq.datafeed){state.dataFeedQuality=asObject(val(7));if(state.page==='datafeed')safeRender('data feed quality',()=>renderDataFeedQuality(asObject(val(7))));}
  if(val(9))state.startupAlignment=asObject(val(9));if(val(4)||val(5)||val(6)||val(9))safeRender('system health',()=>renderSystem(val(4)?asObject(val(4)):state.health,val(5)?asObject(val(5)):state.fyers,val(6)?asObject(val(6)):state.scanner,state.startupAlignment));
  if(val(4)&&val(5)&&val(6))markSnapshot('system','snapshot-system-freshness',null,'health / FYERS / scanner worker');
  if(val(1)&&journalSeq===panelRequestSeq.journal)safeRender('audit journal',()=>renderAudit(state.gold,asObject(val(0))));
  if(val(6))safeRender('scanner',()=>renderScanner(asObject(val(6))));if(val(1)||val(6))safeRender('risk and paper execution',renderGovernancePages);
  if(val(8))safeRender('excursion analytics',()=>renderExcursionAnalytics(asObject(val(8))));
  safeRender('overview status',renderOverviewCommandCenter);
  if(successCount){
   const updatedAt=new Date().toLocaleTimeString('en-IN',{hour:'2-digit',minute:'2-digit',second:'2-digit'});
   set('last-updated',(successCount===tasks.length?'ALL SOURCES UPDATED ':'PARTIAL REFRESH · '+successCount+'/'+tasks.length+' SOURCES UPDATED · ')+updatedAt);
   if(successCount<tasks.length){
    const detail='Refresh incomplete after one retry: '+failedSources.join(' · ');
    set('last-updated','PARTIAL REFRESH · '+successCount+'/'+tasks.length+' SOURCES · FAILED: '+failedSources.map(x=>x.split(' (')[0]).join(', '));
    console.warn(detail);
    toast(detail);
   }
  }else{set('last-updated','REFRESH FAILED · CHECK SERVER');toast('Refresh failed: all dashboard snapshot endpoints failed. Check server availability and browser console.');}
 }catch(error){
  console.error('Dashboard refresh failed:',error);set('last-updated','REFRESH FAILED · CHECK CONSOLE');
  toast('Dashboard refresh failed: '+(error?.message||'Unknown error'));
 }finally{state.busy=false;if(refreshQueued&&!document.hidden)setTimeout(()=>refreshAll(),0);}
}


let journalRefreshBusy=false;
async function refreshJournalEvents(){
 if(journalRefreshBusy||state.busy||document.hidden||!['overview','audit','risk','execution'].includes(state.page))return;
 journalRefreshBusy=true;const requestSeq=++panelRequestSeq.journal;
 try{
  const payload=await api('/api/dashboard/gold',{cache:'no-store'},10000);
  if(requestSeq!==panelRequestSeq.journal)return;
  state.gold=asObject(payload);
  if(state.page==='audit')safeRender('audit journal',()=>renderAudit(state.gold,state.dashboard||{}));
  if(state.page==='overview')safeRender('overview recent activity',renderOverviewCommandCenter);if(['risk','execution'].includes(state.page))safeRender('risk and paper execution',renderGovernancePages);
 }catch(error){
  // Keep the last successful journal snapshot visible; the next poll retries.
 }finally{journalRefreshBusy=false;}
}

const auditFilter=$('audit-filter');if(auditFilter)auditFilter.addEventListener('input',()=>renderAudit(state.gold,state.dashboard||{}));
const freshCheckButton=$('datafeed-start-check');
if(freshCheckButton)freshCheckButton.addEventListener('click',startFreshDataFeedCheck);

const freezeButton=$('freeze-button');
async function initial(){
 diag('APP INITIALIZATION STARTED');
 updateLocalClock();setInterval(updateLocalClock,1000);syncClockOffset();setInterval(syncClockOffset,1000);
 navigate('overview');
 set('last-updated','STARTING · LOADING DASHBOARD SNAPSHOTS');
 // Keep the Market Watch snapshot stream warm from dashboard startup; it reuses the existing FYERS socket.
 startMarketStream();
 // Retry the initial snapshot if the first request set does not produce dashboard data.
 // This watchdog is independent of the first refresh completing.
 const startupRetry=setInterval(()=>{if(!document.hidden&&!state.dashboard)refreshAll()},10000);
 await refreshAll();
 clearInterval(startupRetry);
 // Start the browser-based OAuth flow only when credentials and SDK are ready
 // and there is no valid in-memory FYERS session. User approval remains required.
 const fyers=state.fyers||{};
 const needsAuthorization=!fyers.connected
  && fyers.credentials_configured===true
  && fyers.sdk_installed===true
  && ['NOT_CONNECTED','TOKEN_EXPIRED'].includes(String(fyers.connection_state||'').toUpperCase());
 if(needsAuthorization){
  set('sidebar-connection','Opening FYERS authorization');
  set('sidebar-connection-sub','Complete the secure FYERS sign-in in your browser');
  window.location.assign('/api/fyers/login');
  return;
 }
 setInterval(()=>{if(!document.hidden)refreshAll()},60000);
 setInterval(()=>{if(!document.hidden&&state.page==='scanner')refreshScannerProgress()},5000);
 setInterval(refreshSnapshotAges,1000);
 setInterval(()=>{if(!document.hidden&&['overview','audit','risk','execution'].includes(state.page))refreshJournalEvents()},5000);
 setInterval(()=>{if(!document.hidden&&state.page==='validation'){refreshHistorical();refreshMissedAudit();}},5000);
 setInterval(()=>{if(!document.hidden&&state.page==='datafeed')refreshDataFeedQuality()},5000);
 setInterval(()=>{if(!document.hidden&&['overview','positions'].includes(state.page))refreshPositionSnapshot()},5000);
 setInterval(()=>{if(!document.hidden&&['overview','positions'].includes(state.page))refreshCandleCharts()},5000);
 diag('APP INITIALIZATION COMPLETE');
}
document.addEventListener('visibilitychange',()=>{if(!document.hidden){refreshAll();startMarketStream();}else{stopMarketStream();}});
initial();
})();