(()=>{
'use strict';
const $=id=>document.getElementById(id);
const state={page:'overview',dashboard:null,gold:null,monitor:null,analytics:null,health:null,fyers:null,scanner:null,premarket:null,missedAudit:null,historical:null,dataFeedQuality:null,quotes:[],scanResult:null,busy:false,socketBusy:false,depthBusy:false,marketStream:null,monitorSeen:false,openPositionIds:new Set()};
const pages={
 overview:['Portfolio overview',''],
 markets:['Market watch',''],
 scanner:['Strategy scanner',''],
 positions:['Positions',''],
 analytics:['Quant analytics',''],
 system:['System health',''],
 premarket:['Pre-market',''],
 missedaudit:['Missed trade audit',''],
 historical:['Historical validation',''],
 datafeed:['Data feed quality',''],
 audit:['Audit journal','']
};
const esc=v=>String(v??'—').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const num=v=>{if(v===null||v===undefined||v==='')return null;const n=Number(v);return Number.isFinite(n)?n:null};
const money=v=>{const n=num(v);return n===null?'—':new Intl.NumberFormat('en-IN',{style:'currency',currency:'INR',maximumFractionDigits:2}).format(n)};
const compact=v=>{const n=num(v);return n===null?'—':new Intl.NumberFormat('en-IN',{maximumFractionDigits:2}).format(n)};
const pct=v=>{const n=num(v);return n===null?'—':n.toFixed(2)+'%'};
const time=v=>{if(!v)return'—';const d=new Date(typeof v==='number'?v*1000:v);return Number.isNaN(d.getTime())?'—':d.toLocaleString('en-IN',{day:'2-digit',month:'short',hour:'2-digit',minute:'2-digit'});};
const first=(o,keys,fallback=null)=>{for(const k of keys){if(o&&o[k]!==undefined&&o[k]!==null)return o[k]}return fallback};
const set=(id,v)=>{const el=$(id);if(el)el.textContent=v};
const cls=v=>Number(v)>0?'positive':Number(v)<0?'negative':'neutral';
const sign=v=>Number(v)>0?'+':'';
const toast=(message)=>{const el=$('toast');el.textContent=message;el.classList.add('show');clearTimeout(toast.timer);toast.timer=setTimeout(()=>el.classList.remove('show'),3200)};
 function tradeStartedAlert(symbol,quantity){const el=$('toast');el.innerHTML='<span class="trade-sparkle" aria-hidden="true">✦　✧　✦</span><span class="toast-kicker">✨  A NEW TRADE IS LIVE</span><span class="toast-symbol">'+esc(symbol)+'</span><span class="toast-details">'+esc(quantity)+' units · Paper position opened</span><span class="trade-surprise-foot">THE MARKET IS IN MOTION</span>';el.classList.add('show','trade-started');clearTimeout(toast.timer);toast.timer=setTimeout(()=>{el.classList.remove('show','trade-started');el.textContent=''},6500);}
async function api(path,options={},timeout=20000){
 const controller=new AbortController(),timer=setTimeout(()=>controller.abort(),timeout);
 try{const res=await fetch(path,{...options,signal:controller.signal,headers:{'Accept':'application/json',...(options.body?{'Content-Type':'application/json'}:{}),...(options.headers||{})}});
 let data;try{data=await res.json()}catch{data=null}
 if(!res.ok){const detail=data?.detail;let msg=typeof detail==='string'?detail:detail?.message||'Request could not be completed';throw new Error(msg)}
 return data;
 }catch(e){if(e.name==='AbortError')throw new Error('Request timed out');throw e}finally{clearTimeout(timer)}
}
function navigate(page){if(!pages[page])return;state.page=page;document.body.classList.toggle('overview-active',page==='overview');document.querySelectorAll('.page-view').forEach(el=>el.classList.toggle('active',el.id==='page-'+page));document.querySelectorAll('.nav-item').forEach(el=>el.classList.toggle('active',el.dataset.page===page));set('page-title',pages[page][0]);set('page-subtitle',pages[page][1]);if(page==='positions')setTimeout(refreshCandleCharts,0);if(page==='missedaudit')setTimeout(refreshMissedAudit,0);if(page==='historical')setTimeout(refreshHistorical,0);if(page==='datafeed')setTimeout(refreshDataFeedQuality,0);if(page==='markets'){setTimeout(startMarketStream,0);}else{stopMarketStream();}}
document.querySelectorAll('[data-page]').forEach(el=>el.addEventListener('click',()=>navigate(el.dataset.page)));
document.querySelectorAll('[data-goto]').forEach(el=>el.addEventListener('click',()=>navigate(el.dataset.goto)));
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
 set('metric-balance',money(balance));set('metric-capital','Capital '+money(starting));set('metric-pnl',money(pnl));$('metric-pnl').className='metric-value '+cls(pnl);
 set('metric-pnl-note','Closed trades');set('metric-open',open===null?'—':String(open));set('metric-capacity',open===null?'—':open+' / '+(cap===null?'—':cap)+' slots');
 const winRate=first(p,['win_rate','win_rate_pct']);set('metric-winrate',pct(winRate));
 set('metric-trades',String(first(p,['closed_trades','total_trades','trade_count'],0))+' closed');
 const regime=first(reg,['regime','name'],'UNKNOWN');set('regime-value',String(regime).replaceAll('_',' '));set('regime-badge',regime);
 set('regime-copy',first(reg,['reason','description'],'Market context is provided by the market-intelligence service.'));
 set('regime-entry',reg.entries_allowed?'Allowed by regime':'Restricted / not authorized');
 set('regime-session',first(d?.market_session,['status','session','state'],'—'));
 renderQuotes(state.quotes);renderCompactPositions(d?.positions||[]);
 const health=d?.health||state.health||{};renderHealthOverview(health);
 const session=d?.market_session||{};set('session-state',first(session,['status','activity','session'],'Status unavailable'));
 set('last-updated','UPDATED '+new Date().toLocaleTimeString('en-IN',{hour:'2-digit',minute:'2-digit',second:'2-digit'}));
}
function renderOverviewCommandCenter(){
 const d=state.dashboard||{},h=state.health||{},f=state.fyers||{},s=state.scanner||{},p=state.premarket||{},hist=state.historical||{},feed=state.dataFeedQuality||d.data_quality||{};
 const healthStatus=String(first(h,['status'],'UNKNOWN')).toUpperCase();
 const fyersConnected=f.connected===true;
 const rest=feed.fyers_rest_usage||{};
 set('overview-rest-requests',rest.storage_status==='UNAVAILABLE'?'UNAVAILABLE':String(rest.rest_requests??'—'));
 set('overview-rest-history',String(rest.history_requests??'—'));
 set('overview-rest-quotes',String(rest.quotes_requests??'—'));
 set('overview-rest-depth',String(rest.depth_requests??'—'));
 set('overview-rest-date','IST · '+String(rest.date_ist||'TODAY'));
 set('overview-rest-period',rest.note||'Daily persisted totals · retries included · WebSocket excluded');
 const feedStatus=String(first(feed,['scanner_startup_status','scanner_feed_status','live_feed_status','status'],'UNKNOWN')).toUpperCase();
 const scannerStatus=String(first(s,['last_status','status'],'UNKNOWN')).toUpperCase();
 const scannerReady=String(first(feed,['scanner_startup_status'],'UNKNOWN')).toUpperCase()==='READY';
 const appGood=['HEALTHY','OK','READY','UP'].includes(healthStatus);
 const fyersLabel=fyersConnected?'CONNECTED':'NOT CONNECTED';
 const feedLabel=/WAITING|NOT_STARTED/.test(feedStatus)?'PENDING':feedStatus.replaceAll('_',' ');
 const session=d.market_session||{};
 const sessionRaw=String(first(session,['status','session','state'],'UNKNOWN')).toUpperCase();
 const marketClosed=/CLOSED|POST_SESSION/.test(sessionRaw);
 const scannerLabel=scannerReady?'READY':marketClosed?'PAUSED':scannerStatus.replaceAll('_',' ');
 const setStatus=(id,value,tone)=>{const el=$(id);if(!el)return;el.textContent=value;el.dataset.state=tone||'unknown';};
 setStatus('overview-app-status',healthStatus,appGood?'good':'bad');
 set('overview-app-detail','Local service');
 setStatus('overview-fyers-status',fyersLabel,fyersConnected?'good':'bad');
 set('overview-fyers-detail','Read-only');
 const feedGood=['VALID','HEALTHY','READY'].includes(feedStatus);
 setStatus('overview-feed-status',feedLabel,feedGood?'good':feedStatus.includes('WAITING')?'warn':'bad');
 const freshCount=Number(feed.fresh_check_quotes??feed.fresh_quote_symbols??0);const expectedCount=Number(feed.fresh_check_expected_symbols??feed.symbols_expected??0);const checkState=String(feed.fresh_check_status||'').toUpperCase();set('overview-feed-detail',!checkState||/NOT_STARTED|WAITING/.test(checkState)?'Fresh check pending':freshCount+' / '+(expectedCount||'—')+' fresh');
 setStatus('overview-scanner-status',scannerLabel,scannerReady?'good':/SCANNING|RUNNING/.test(scannerStatus)?'warn':'bad');
 set('overview-scanner-detail',marketClosed?'Paused · market closed':scannerReady?'Ready to scan':'Awaiting readiness');
 const sessionShort=/CLOSED|POST_SESSION/.test(sessionRaw)?'CLOSED':/PRE/.test(sessionRaw)?'PRE-MARKET':/OPEN|REGULAR/.test(sessionRaw)?'OPEN':sessionRaw.replaceAll('_',' ');set('overview-session-value',sessionShort);
 set('overview-session-detail',sessionShort==='CLOSED'?'Market closed':sessionShort==='OPEN'?'Market open':sessionShort);
 const quotes=Array.isArray(state.quotes)?state.quotes:[];
 const findQuote=(terms)=>quotes.find(q=>{const key=String(q.fyers_symbol||q.symbol||q.display_symbol||'').toUpperCase().replaceAll(':','');return terms.some(t=>key.includes(t));});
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
 const configuredSet=new Set(configuredSymbols.map(x=>String(x).toUpperCase()));
 const allEquityRows=quotes.filter(q=>{
  const symbol=String(q.fyers_symbol||q.symbol||'').toUpperCase();
  return symbol&&!symbol.endsWith('-INDEX');
 });
 const equityQuotes=configuredSet.size
  ?allEquityRows.filter(q=>configuredSet.has(String(q.fyers_symbol||q.symbol||'').toUpperCase()))
  :allEquityRows;
 const uniqueEquityRows=new Map(equityQuotes.map(q=>[String(q.fyers_symbol||q.symbol||'').toUpperCase(),q]));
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
 set('overview-scan-blocker',marketClosed?'Paused · market closed':scannerReady?'No blocker':'Awaiting readiness');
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
 // A depth snapshot is only fresh for the same 15-second window used by
 // backend entry validation. Age it out in the UI even between REST checks.
 list.forEach(q=>{
  if(q?.depth_valid===true&&q.depth_checked_at){
   const checkedAt=Date.parse(q.depth_checked_at);
   if(!Number.isFinite(checkedAt)||now-checkedAt>15000){
    q.depth_fresh=false;q.depth_status='STALE';q.entry_eligible=false;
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
  if(status==='NOT_CHECKED'||status==='STALE')return 'warn';
  return 'bad';
 };
 const depthAge=stamp=>{
  const ms=Date.parse(stamp);if(!Number.isFinite(ms))return 'age unknown';
  const seconds=Math.max(0,Math.floor((Date.now()-ms)/1000));
  return seconds<60?seconds+'s ago':Math.floor(seconds/60)+'m '+(seconds%60)+'s ago';
 };
 const depthReason=q=>{
  const status=String(q?.depth_status||'').toUpperCase();
  if(status==='NOT_CHECKED'&&q?.socket_live&&num(q.socket_bid)>0&&num(q.socket_ask)>0)return 'Live FYERS Level-1 best bid/ask from the WebSocket. Full five-level L2 depth is still pending; this quote cannot authorize an entry.';
  if(status==='NOT_CHECKED')return 'Waiting for the rotating FYERS five-level depth check. The scheduler checks one symbol about every 7 seconds while this page is open.';
  if(status==='STALE'&&q?.depth_valid===true&&q?.socket_live)return 'FYERS Level-1 bid/ask is live; last five-level L2 snapshot: '+depthAge(q?.depth_checked_at)+'. Stale depth cannot authorize an entry.';
  if(status==='STALE')return 'Last genuine FYERS depth snapshot: '+depthAge(q?.depth_checked_at)+'. Shown for reference only; stale depth cannot authorize an entry.';
  return q?.depth_error||((q?.quality_reasons||[]).concat(q?.entry_rejection_reasons||[]).join(', '))||'Depth is not validated; this row cannot authorize an entry.';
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
 $('market-table').innerHTML=parsed.map(x=>{const q=x.q,hasDepth=q.depth_valid===true,hasFreshDepth=hasDepth&&q.depth_fresh===true,useSocketL1=q.socket_live===true&&num(q.socket_bid)>0&&num(q.socket_ask)>0&&!hasFreshDepth,shownBid=useSocketL1?q.socket_bid:hasDepth?q.bid:null,shownAsk=useSocketL1?q.socket_ask:hasDepth?q.ask:null,shownSpread=useSocketL1?q.socket_spread_pct:hasDepth?q.spread_pct:null;return '<tr><td><span class="table-symbol">'+esc(x.symbol)+'</span><span class="table-sub">'+esc(q.fyers_symbol||'NSE')+'</span><span class="table-sub">'+(q.socket_live?'LIVE SOCKET · '+esc(q.socket_age_seconds)+'s':q.socket_seen?'LAST SOCKET TICK · '+esc(q.socket_age_seconds)+'s':'WAITING FOR SOCKET TICK')+'</span></td><td class="mono">'+esc(money(x.ltp))+'</td><td class="'+cls(x.changeVal)+'">'+(x.changeVal===null?'—':sign(x.changeVal)+x.changeVal.toFixed(2)+'%')+'</td><td class="mono">'+esc(money(shownBid))+'</td><td class="mono">'+esc(money(shownAsk))+'</td><td class="mono">'+esc(pct(shownSpread))+'</td><td><span class="depth-pill '+depthTone(q)+'" title="'+esc(depthReason(q))+'">'+esc(x.quality)+'</span></td></tr>'}).join('')||'<tr><td colspan="7" class="empty-cell">Market data unavailable. No synthetic prices are displayed.</td></tr>';
 set('market-count',parsed.length+' instruments');set('quote-source','Source: '+first(state.dashboard,['market_intelligence_source'],'FYERS read-only feed'));
 const quality=state.dashboard?.data_quality||{};
 const total=Number(quality.symbols_expected??list.length)||0;
 const ltp=list.filter(q=>num(q.ltp)!==null&&num(q.ltp)>0).length;
 const l2=list.filter(q=>q.depth_valid===true&&q.depth_fresh===true).length;
 const pending=list.filter(q=>String(q.depth_status||'').toUpperCase()==='NOT_CHECKED').length;
 const unavailable=list.filter(q=>String(q.depth_status||'').toUpperCase()==='UNAVAILABLE').length;
 const stale=list.filter(q=>String(q.depth_status||'').toUpperCase()==='STALE'||(q.depth_valid===true&&q.depth_fresh!==true)).length;
 // Dashboard depth validation is informational only; entry authorization remains in the backend gates.
 const eligible=0;
 const invalid=Math.max(0,total-ltp);
 set('quote-quality',ltp+'/'+(total||'—')+' LTP snapshots');
 set('market-data-quality','LTP '+ltp+'/'+(total||'—')+' · L2 valid '+l2+' · pending '+pending+' · unavailable '+unavailable+' · stale '+stale+' · entry-ready '+eligible+(invalid?' · LTP missing '+invalid:''));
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
 state.monitor=m||{};const positions=Array.isArray(m?.positions)?m.positions:[];
 const currentIds=new Set(positions.map(p=>String(p.position_id||'')).filter(Boolean));
 if(state.monitorSeen){const started=positions.filter(p=>p.position_id&&!state.openPositionIds.has(String(p.position_id)));if(started.length){const p=started[0];const extra=started.length>1?' + '+(started.length-1)+' more':'';tradeStartedAlert(p.symbol,compact(p.quantity)+(started.length>1?' positions opened':' position opened'));}}
 state.openPositionIds=currentIds;state.monitorSeen=true;
 const unreal=positions.reduce((s,p)=>s+(num(p.unrealized_net_pnl)||0),0);
 const costs=positions.reduce((s,p)=>s+(num(p.estimated_exit_costs)||0),0);
 renderOverviewPositionChart();set('position-count',positions.length+' OPEN');set('position-open-count',positions.length);set('position-unrealized',money(unreal));$('position-unrealized').className='metric-value '+cls(unreal);set('position-costs',money(costs));set('position-feed',m?.chart_feed?.connected?'CONNECTED':'WAITING');
 $('position-cards').innerHTML=positions.map(p=>{
  const pnl=num(p.unrealized_net_pnl),chart=p.chart_status||'WAITING',pid=esc(p.position_id);
  return '<article class="position-card"><div class="position-card-head"><div><b>'+esc(p.symbol)+'</b><div class="table-sub">'+pid+'</div></div><span class="side-pill '+(p.side==='SHORT'?'short':'')+'">'+esc(p.side)+'</span></div><div class="position-numbers"><div><span>QUANTITY</span><b>'+esc(p.quantity)+'</b></div><div><span>ENTRY PRICE</span><b>'+esc(money(p.entry_price))+'</b></div><div><span>MARK PRICE</span><b>'+esc(money(p.current_price))+'</b></div></div><div class="position-numbers"><div><span>STOP LOSS</span><b>'+esc(money(p.stop_loss))+'</b></div><div><span>TARGET</span><b>'+esc(money(p.target_price))+'</b></div><div><span>NET P&amp;L</span><b class="'+cls(pnl)+'">'+esc(money(pnl))+'</b></div></div><section class="trade-chart-wrap" data-chart-id="'+pid+'"><div class="trade-chart-head"><div><b>PRICE ACTION</b><small>1 MIN · FYERS WEBSOCKET · '+esc(Array.isArray(p.chart_candles)?p.chart_candles.length:0)+' BARS</small></div><span class="trade-chart-status '+String(chart).toLowerCase()+'">'+esc(chart)+'</span></div><div class="trade-chart-plot">'+candleChartSvg(p.chart_candles,p)+'</div><div class="trade-chart-legend"><span><i class="entry"></i>Entry</span><span><i class="stop"></i>Stop loss</span><span><i class="target"></i>Target</span><span class="chart-note">Actual FYERS ticks only</span></div></section><div class="position-card-foot"><small>'+esc(p.chart_source||'FYERS_WEBSOCKET')+' · '+esc(p.chart_interval||'1m')+'</small><button class="small-danger" data-close-position="'+pid+'">Close paper position</button></div></article>';
 }).join('')||'<article class="panel position-empty-panel"><div class="position-empty-head"><div><div class="section-kicker">LIVE PRICE ACTION</div><h3>Position chart</h3><p>1-minute candles · FYERS market feed</p></div><span class="position-empty-badge">AWAITING TRADE</span></div><div class="position-empty-chart"><svg viewBox="0 0 960 270" role="img" aria-label="Empty price chart awaiting the first open position"><g class="empty-chart-grid"><path d="M54 28H930M54 78H930M54 128H930M54 178H930M54 228H930"/><path d="M54 28V228M200 28V228M346 28V228M492 28V228M638 28V228M784 28V228M930 28V228"/></g><path class="empty-chart-crosshair" d="M492 28V228M54 128H930"/><circle class="empty-chart-ring" cx="492" cy="128" r="28"/><path class="empty-chart-plus" d="M482 128h20M492 118v20"/><g class="empty-chart-axis"><text x="18" y="32">—</text><text x="18" y="82">—</text><text x="18" y="132">—</text><text x="18" y="182">—</text><text x="18" y="232">—</text><text x="54" y="252">09:15</text><text x="492" y="252" text-anchor="middle">SESSION</text><text x="930" y="252" text-anchor="end">15:30</text></g></svg><div class="position-empty-message"><b>Waiting for your first position</b><span>Live candles and trade levels will appear here when an approved paper position opens.</span></div></div><div class="position-empty-foot"><span><i></i> No active position</span><span>NO SYNTHETIC PRICE DATA</span></div></article>';
 $('position-cards').querySelectorAll('.trade-chart-wrap').forEach(w=>{const p=positions.find(x=>String(x.position_id)===w.dataset.chartId);if(p)w._position=p});
 $('position-cards').querySelectorAll('[data-close-position]').forEach(b=>b.addEventListener('click',()=>confirmAction('Close paper position','A fresh validated FYERS bid/ask is required. This closes only the selected simulated position.',async()=>{await api('/api/paper/positions/'+encodeURIComponent(b.dataset.closePosition)+'/close',{method:'POST'});toast('Paper position closed.');await refreshAll();})));
 const closed=gold?.closed_positions||[];
 $('closed-table').innerHTML=closed.slice(-40).reverse().map(p=>'<tr><td>'+esc(p.symbol)+'</td><td>'+esc(p.side)+'</td><td>'+esc(p.quantity)+'</td><td>'+esc(money(p.entry_price))+'</td><td>'+esc(money(p.exit_price))+'</td><td class="'+cls(p.net_pnl)+'">'+esc(money(p.net_pnl))+'</td><td>'+esc(time(p.closed_at))+'</td></tr>').join('')||'<tr><td colspan="7" class="empty-cell">No closed position records.</td></tr>';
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
 $('premarket-table').innerHTML=rows.map(x=>{
  const bias=String(x.bias||'UNKNOWN');
  const biasClass=bias==='BULLISH'?'good':bias==='BEARISH'?'bad':'warn';
  const change5=num(x.change_5d_pct),change20=num(x.change_20d_pct);
  return '<tr><td title="'+esc(x.rationale||'')+'"><span class="table-symbol">'+esc(x.symbol)+'</span></td><td><span class="depth-pill '+biasClass+'">'+esc(bias)+'</span></td><td class="mono">'+esc(money(x.previous_close))+'</td><td class="'+cls(change5)+'">'+(change5===null?'—':sign(change5)+change5.toFixed(2)+'%')+'</td><td class="'+cls(change20)+'">'+(change20===null?'—':sign(change20)+change20.toFixed(2)+'%')+'</td><td class="mono">'+esc(money(x.atr14))+' <span class="table-sub">'+esc(pct(x.atr14_pct))+'</span></td><td class="mono">'+(num(x.volume_ratio)===null?'—':compact(x.volume_ratio)+'×')+'</td><td class="mono">'+esc(money(x.high_20d))+' / '+esc(money(x.low_20d))+'</td><td class="mono">'+esc(money(x.reference_upper))+' / '+esc(money(x.reference_lower))+'</td><td><span class="depth-pill warn" title="No verified indicative pre-open price is currently used for gap classification.">'+esc(String(x.gap_status||'PENDING').replaceAll('_',' '))+'</span></td></tr>';
 }).join('')||'<tr><td colspan="10" class="empty-cell">No pre-market analysis yet. The engine runs at 08:30 IST on NSE trading days or use Refresh analysis.</td></tr>';
}
function renderAnalytics(a){
 state.analytics=a||{};const o=a?.outcomes||{},wins=Number(o.wins)||0,losses=Number(o.losses)||0,be=Number(o.breakeven)||0,total=wins+losses+be;
 set('analytics-trades',first(a,['trade_count'],0));set('analytics-pnl',money(a.realized_net_pnl));$('analytics-pnl').className='metric-value '+cls(a.realized_net_pnl);
 set('analytics-pf',a.profit_factor===null?'—':a.profit_factor==='INF'?'∞':compact(a.profit_factor));set('analytics-expectancy',a.expectancy_per_trade===null||a.expectancy_per_trade===undefined?'—':money(a.expectancy_per_trade));
 if(total){const w=wins/total*100,l=losses/total*100,b=be/total*100;$('outcome-visual').innerHTML='<div class="donut" style="background:conic-gradient(#53c99a 0 '+w+'%,#e47c86 '+w+'% '+(w+l)+'%,#657c94 '+(w+l)+'% 100%)"><div class="donut-center"><b>'+total+'</b><small>TRADES</small></div></div>';$('outcome-legend').innerHTML='<span class="legend-item"><i style="background:#53c99a"></i>Wins '+wins+'</span><span class="legend-item"><i style="background:#e47c86"></i>Losses '+losses+'</span><span class="legend-item"><i style="background:#657c94"></i>Breakeven '+be+'</span>'}else{$('outcome-visual').innerHTML='<div class="empty-state">No attributed outcomes yet.</div>';$('outcome-legend').innerHTML=''}
 $('module-table').innerHTML=(a?.modules||[]).map(m=>'<tr><td>'+esc(m.module)+'</td><td>'+esc(m.samples)+'</td><td>'+esc(pct(m.win_rate))+'</td><td>'+esc(compact(m.average_score))+'</td></tr>').join('')||'<tr><td colspan="4" class="empty-cell">No module attribution data.</td></tr>';
 $('analytics-trades-table').innerHTML=(a?.trades||[]).slice().reverse().map(t=>'<tr><td>'+esc(t.symbol)+'</td><td>'+esc(t.side)+'</td><td>'+esc(t.outcome)+'</td><td class="'+cls(t.net_pnl)+'">'+esc(money(t.net_pnl))+'</td><td>'+esc(t.exit_reason)+'</td><td>'+esc(t.trade_class)+'</td></tr>').join('')||'<tr><td colspan="6" class="empty-cell">No attributed strategy trades.</td></tr>';
}
function renderExcursionAnalytics(v){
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
function renderSystem(h,f,s){
 state.health=h||{};state.fyers=f||{};state.scanner=s||{};
 const workers=h?.workers||{},workerScanner=workers.research_scanner||{},guardian=workers.paper_guardian||{};
 set('system-app',first(h,['status'],'UNKNOWN'));set('system-fyers',f?.connected?'CONNECTED':first(f,['connection_state'],'NOT CONNECTED'));set('system-scanner',first(workerScanner,['status'],'UNKNOWN'));set('system-guardian',first(guardian,['status'],'UNKNOWN'));
 set('fyers-state',first(f,['connection_state'],'UNKNOWN'));
 const fyersRows=[['Provider',first(f,['provider'],'FYERS')],['Data access',first(f,['data_access'],'READ ONLY')],['Credentials configured',f?.credentials_configured?'Yes':'No'],['SDK installed',f?.sdk_installed?'Yes':'No'],['Token expiry',time(f?.token_expires_at)],['Live orders',f?.live_orders_enabled?'Enabled':'Disabled']];
 $('fyers-details').innerHTML=fyersRows.map(([k,v])=>'<div class="detail-row"><span>'+esc(k)+'</span><b>'+esc(v)+'</b></div>').join('');
 const items=[['Research scanner',workerScanner.status,workerScanner.worker_alive],['Paper guardian',guardian.status,guardian.worker_alive],['FYERS socket',workers.fyers_read_only_socket?.status,workers.fyers_read_only_socket?.connected]];
 $('worker-details').innerHTML=items.map(([name,status,alive])=>'<div class="health-item"><span>'+name+'</span><span class="health-state '+(alive||status==='HEALTHY'?'':statusClass(status))+'"><i></i>'+esc(status||'UNKNOWN')+'</span></div>').join('');
 const dot=$('sidebar-dot');dot.className='status-dot '+(f?.connected?'':'warn');set('sidebar-connection',f?.connected?'FYERS CONNECTED':'FYERS NOT CONNECTED');set('sidebar-connection-sub',f?.connected?'READ-ONLY FEED ACTIVE':first(f,['next_action'],'Connect to receive market data'));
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
  ['Ranked candidates / replayed',String(counts.ranked_candidates??0)+' / '+String(counts.decision_replay_checked??0)],
  ['Replay failures / not checked',String(counts.decision_replay_failed??0)+' / '+String(counts.decision_replay_not_checked??0)],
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
 const runButton=$('run-missed-audit');if(runButton){runButton.disabled=status==='RUNNING'||status==='QUEUED';runButton.textContent=runButton.disabled?'Audit running…':'Run missed trade audit ↗';}
 set('missed-audit-status',status);
 set('missed-audit-progress',done+' / '+(total||'—'));
 set('missed-audit-count',setups.length);
 set('missed-audit-clock-eligible',eligible);
 set('missed-audit-outside-window',outside);
 set('missed-audit-bars',bars);
 set('missed-audit-failures',failures.length);
 set('missed-audit-progress-state',status);
 set('missed-audit-progress-label',status==='RUNNING'||status==='QUEUED'?'Replaying '+done+' of '+total+' instruments':status==='COMPLETE'?'Replay completed':status==='PARTIAL'?'Replay completed with data gaps':status==='ERROR'?'Audit failed — inspect failure details':'Run the audit to begin replay');
 set('missed-audit-progress-detail',failures.length+' data failures · '+setups.length+' potential patterns');
 const fill=$('missed-audit-progress-fill');if(fill)fill.style.width=(total?Math.min(100,done/total*100):0)+'%';
 set('missed-audit-result-badge',setups.length+' POTENTIAL PATTERNS');
 const rows=setups.map(x=>'<tr><td><b>'+esc(x.symbol)+'</b></td><td>'+esc(x.side||'—')+'</td><td>'+esc(time(x.trigger_bar_close))+'</td><td>'+esc(x.score??'—')+'</td><td>'+esc(x.entry_reference??'—')+'</td><td>'+esc(x.stop_loss??'—')+'</td><td>'+esc(x.target_price??'—')+'</td><td>'+esc(x.runway_r??'—')+'</td><td><span class="depth-pill warn">'+esc(x.classification||'UNVERIFIED')+'</span></td></tr>').join('');
 const table=$('missed-audit-table');if(table)table.innerHTML=rows||'<tr><td colspan="9" class="empty-cell">'+(status==='RUNNING'||status==='QUEUED'?'No pattern confirmed yet; replay is still running.':status==='NOT_RUN'?'No audit has run yet. Select “Run missed trade audit” to start the chronological replay.':status==='ERROR'?'Audit failed before completing the replay. Inspect the data coverage failure details below.':status==='PARTIAL'?'No potential patterns confirmed in the symbols that were successfully replayed. Review unavailable symbols below.':'Replay completed: no potential setup patterns met the current research rules.')+'</td></tr>';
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
 const foot=status==='NOT_RUN'?'Audit has not been started. No market data has been replayed.':status==='QUEUED'?'Audit queued; waiting for the replay worker.':status==='RUNNING'?'Audit running; '+done+' of '+total+' instruments processed.':status==='ERROR'?'Audit failed: '+(failures[0]?.reason||'startup or instrument-master error')+'.': 'Audit '+status.toLowerCase()+' '+(v?.completed_at?'at '+time(v.completed_at):'')+' · Historical regime, breadth, spread/depth, ranking and portfolio risk are not reconstructed. Potential patterns are not confirmed missed paper trades. Journal persisted: '+(v?.journal_persisted?'YES':'NO')+'. No execution authority.';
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
  renderMissedAudit(result);toast('Missed trade audit queued. Historical replay will run in the background.');
 }catch(error){toast('Could not start missed trade audit: '+error.message);}
 finally{missedAuditButton.disabled=false;missedAuditButton.classList.remove('spinning');}
});
function renderScanner(s){
 state.scanner=s||{};
 set('scanner-status',first(s,['last_status','status'],'UNKNOWN'));
 set('scanner-last',time(first(s,['last_scan_at','last_heartbeat_at'])));
 set('scanner-candidates',first(s,['last_universe_ranked','last_candidate_count','candidate_count'],'—'));
 const opened=Number(s?.last_paper_entries_opened||0);
 const rejected=Number(s?.last_paper_entries_rejected||0);
 const paperStatus=$('scanner-paper-execution');
 const paperDetail=$('scanner-paper-execution-detail');
 if(paperStatus) paperStatus.textContent='AUTOMATIC';
 if(paperDetail){
  const lastScan=String(s?.last_status||s?.status||'').toUpperCase();
  if(/SCANNING|RUNNING/.test(lastScan)) paperDetail.textContent='Evaluating candidates · automatic risk checks';
  else if(s?.last_scan_at) paperDetail.textContent=opened+' opened · '+rejected+' blocked in last cycle';
  else paperDetail.textContent='No manual approval · risk gates enforced';
 }
 const status=String(s?.last_status||s?.status||'UNKNOWN').toUpperCase();
 const explicitDetail=s?.last_scan_error_detail||s?.last_reason;
 const outcomes=Array.isArray(s?.last_signals)?s.last_signals:[];
 const signalCount=outcomes.filter(x=>String(x.status||'').toUpperCase()==='SIGNAL').length;
 const watchCount=outcomes.filter(x=>String(x.status||'').toUpperCase()==='WATCHLIST_ONLY').length;
 const coverage=s?.last_scan_coverage||{};
 const ranked=Number(coverage.ranked_candidates??s?.last_universe_ranked??0)||0;
 let detail=explicitDetail;
 if(!detail&&(status==='RESEARCH_ONLY'||status==='OBSERVE_ONLY'||status==='COMPLETE'||status==='PAPER_ENTRIES_BLOCKED')){
  detail='Scan completed: '+outcomes.length+' symbol outcomes; '+ranked+' ranked candidates; '+signalCount+' signals and '+watchCount+' watchlist-only setups. ';
  detail+=ranked===0?'No symbols reached ranking; inspect the per-symbol skip reasons below.':
   signalCount||watchCount?'Review the research decisions below.':'No qualifying setup trigger was found among ranked candidates.';
  const regime=s?.last_market_regime_details?.regime;
  if(regime)detail+=' Market regime: '+String(regime).replaceAll('_',' ')+'.';
 }
 if(!detail)detail=status==='SCANNING'?'The automatic scanner is evaluating market data and candidate setups.':'No scan diagnostic has been reported yet.';
 const readiness=s?.data_readiness||{};
 const readinessText=readiness.status?('Feed readiness: '+readiness.status+' — '+(readiness.reason||'')):'';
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
 renderScanProgress(s?.scan_progress||null);
 renderScanValidation(s?.last_scan_validation||null);
 renderRegimeDiagnostics(s?.last_market_regime_details||null);
 renderScanResult({status:s?.last_status||'AWAITING SCAN',
  signals:Array.isArray(s?.last_signals)?s.last_signals:[],
  reason:s?.last_reason||'No automatic research decisions yet.',
  last_universe_ranked:s?.last_universe_ranked,
  last_watchlist_only_count:s?.last_watchlist_only_count,
  symbol_scan_timings:s?.last_symbol_scan_timings});
}

function renderScanProgress(p){
 const stage=$("scan-progress-stage"),detail=$("scan-progress-detail"),badge=$("scan-progress-state"),elapsed=$("scan-progress-elapsed"),fill=$("scan-progress-fill");
 if(!stage||!detail||!badge||!elapsed||!fill)return;
 p=p||{};
 const k=String(p.stage||"IDLE").toUpperCase();
 const stages=[
  ["STARTING","Initializing scan"],
  ["INDEX_CONTEXT","NIFTY market context"],
  ["VIX_CONTEXT","India VIX validation"],
  ["LIVE_BREADTH","Live market breadth"],
  ["INDEX_DAILY","Previous-session index data"],
  ["DAILY_HISTORY","Stock daily history"],
  ["MARKET_REGIME","Market regime calculation"],
  ["CANDIDATE_RANKING","Candidate ranking and setup checks"]
 ];
 const index=stages.findIndex(item=>item[0]===k);
 const terminal=k==="COMPLETE"||k==="ERROR";
 const active=!terminal&&k!=="IDLE";
 const label=stages[index]?.[1]||({RUNNING:"Initializing strategy pipeline",COMPLETE:"Scan complete",ERROR:"Scan error",IDLE:"Waiting for scan"}[k]||k.replaceAll("_"," "));
 stage.textContent=label;
 detail.textContent=p.detail||"Waiting for the next scanner update.";
 badge.textContent=active?(index>=0?"STEP "+(index+1)+"/"+stages.length:"RUNNING"):k;
 const startAt=p.started_at?Date.parse(p.started_at):NaN;
 elapsed.textContent=Number.isFinite(startAt)&&active
  ?"Elapsed "+Math.max(0,Math.floor((Date.now()-startAt)/1000))+"s"
  :k==="COMPLETE"?"Completed":k==="ERROR"?"Stopped":"Elapsed —";
 // This is stage progress, not a fabricated time-based completion estimate.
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
  ['INDIA VIX',r.india_vix??'—'],['ATR PERCENTILE',r.atr_percentile!=null?Number(r.atr_percentile).toFixed(1)+'%':'—']
 ];
 grid.innerHTML=metrics.map(([label,value])=>'<div class="regime-metric"><span>'+esc(label)+'</span><b>'+esc(value)+'</b></div>').join('');
 status.textContent=String(r.regime).replaceAll('_',' ');
 const reasons=Array.isArray(r.classification_reasons)?r.classification_reasons:[];
 blockers.innerHTML='<span>BLOCK REASONS</span><b>'+esc(reasons.length?reasons.map(x=>String(x).replaceAll('_',' ')).join(' · '):(r.entries_allowed?'Directional regime conditions passed':'No detailed reason supplied by engine'))+'</b>';
}
function renderAudit(g,d){
 const j=d?.journal||{};set('journal-status',first(j,['status','integrity_status','valid'],'—'));set('journal-events',first(j,['event_count','events','total_events'],goldEventCount(g)));set('config-hash',first(g,['config_hash'],d?.config_hash||'—'));set('journal-coverage',g?.event_history_truncated?'Recent 40+':'Available history');
 const events=g?.recent_events||[];
 $('audit-table').innerHTML=events.slice().reverse().map(e=>'<tr><td>'+esc(time(e.created_at))+'</td><td>'+esc(e.event_type)+'</td><td>'+esc(e.symbol||'—')+'</td><td>'+esc(e.position_id||e.seq||'—')+'</td><td>'+esc(e.reason||'—')+'</td></tr>').join('')||'<tr><td colspan="5" class="empty-cell">No journal events returned.</td></tr>';
}
function goldEventCount(g){return g?.event_count_returned??'—'}
let modalResolve=null;
function confirmAction(title,copy,action){$('confirm-title').textContent=title;$('confirm-copy').textContent=copy;$('confirm-modal').classList.add('open');$('confirm-modal').setAttribute('aria-hidden','false');modalResolve=action;}
function closeModal(){$('confirm-modal').classList.remove('open');$('confirm-modal').setAttribute('aria-hidden','true');modalResolve=null}
$('confirm-cancel').addEventListener('click',closeModal);$('confirm-modal').addEventListener('click',e=>{if(e.target===$('confirm-modal'))closeModal()});
$('confirm-accept').addEventListener('click',async()=>{const action=modalResolve;closeModal();if(action){try{await action()}catch(e){toast(e.message||'Action failed.')}}});
$('freeze-button').addEventListener('click',()=>confirmAction('Freeze all new entries','This activates the account-level kill switch. New paper entries will be blocked. This does not place or close broker orders.',async()=>{await api('/api/kill-switch',{method:'POST'});toast('Entry freeze activated.');await refreshAll()}));
$('run-scan').addEventListener('click',async()=>{const b=$('run-scan');b.disabled=true;b.textContent='Scanning…';try{const r=await api('/api/strategy/scan/research',{method:'POST'},120000);state.scanResult=r;renderScanResult(r);renderScanValidation(r.scan_validation||null);toast('Research scan completed.')}catch(e){toast(e.message||'Research scan unavailable.')}finally{b.disabled=false;b.innerHTML='Run research scan <span>↗</span>'}});

function renderScanResult(r){
 const signals=Array.isArray(r?.signals)?r.signals:[];
 const timings=r?.symbol_scan_timings||r?.last_symbol_scan_timings||{};
 const timingRows=Object.entries(timings).sort((a,b)=>
  ['daily_history_fetch','daily_prefilter','intraday_history_fetch','candidate_evaluation','independent_validation']
   .reduce((sum,key)=>sum+(b[1]?.[key]||0),0)-
  ['daily_history_fetch','daily_prefilter','intraday_history_fetch','candidate_evaluation','independent_validation']
   .reduce((sum,key)=>sum+(a[1]?.[key]||0),0));
 const timingBody=$('symbol-scan-timing-table');
 if(timingBody){
  timingBody.innerHTML=timingRows.map(([symbol,t])=>{
   const daily=Number(t?.daily_history_fetch||0),prefilter=Number(t?.daily_prefilter||0);
   const intraday=Number(t?.intraday_history_fetch||0);
   const candidate=Number(t?.candidate_evaluation||0),validation=Number(t?.independent_validation||0);
   const total=daily+prefilter+intraday+candidate+validation;
   return '<tr><td>'+esc(symbol)+'</td><td>'+daily.toFixed(4)+' s</td><td>'+prefilter.toFixed(4)+' s</td><td>'+intraday.toFixed(4)+' s</td><td>'+candidate.toFixed(4)+' s</td><td>'+validation.toFixed(4)+' s</td><td><b>'+total.toFixed(4)+' s</b></td></tr>';
  }).join('')||'<tr><td colspan="7" class="empty-cell">Per-stock timings will appear after the next completed scan.</td></tr>';
 }
 const ranked=r?.universe_ranked??r?.last_universe_ranked;
 if(ranked!==undefined&&ranked!==null)set('scanner-candidates',ranked);
 else set('scanner-candidates',signals.length);
 const watchCount=r?.watchlist_only_count??r?.last_watchlist_only_count??signals.filter(x=>x.status==='WATCHLIST_ONLY').length;
 set('scan-result-badge',String(first(r,['status'],'NO DATA'))+(watchCount?' · '+watchCount+' WATCHLIST ONLY':''));
 $('scan-table').innerHTML=signals.map(s=>{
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
  let setup='';
  if(d.windows_tested!==undefined){
   let explanation='';
   if(Number(d.windows_tested)>0&&Number(d.directional_impulses)===0)explanation='No directional impulse formed in the tested windows.';
   else if(Number(d.directional_impulses)>0&&Number(d.pullbacks_in_range)===0)explanation='No pullback reached the required 25–60% retracement band.';
   else if(Number(d.pullbacks_in_range)>0&&Number(d.directional_trigger_bars)===0)explanation='Pullbacks formed, but the latest 5-minute candle did not confirm the same direction.';
   else if(Number(d.directional_trigger_bars)>0&&Number(d.valid_triggers)===0)explanation='Directional candles failed trigger confirmation: prior-bar break, candle body/close location, or VWAP-distance check.';
   else if(Number(d.valid_triggers)>0&&Number(d.score_passes)===0)explanation='A trigger formed, but its composite quality score was below the minimum.';
   else if(Number(d.score_passes)>0&&Number(d.runway_passes)===0){
    const stopFails=Number(d.stop_distance_failures||0),runwayFails=Number(d.runway_failures||0);
    if(stopFails>0&&runwayFails>0)explanation='Quality passed, but both stop-distance ('+stopFails+') and minimum 2R runway ('+runwayFails+') checks failed.';
    else if(stopFails>0)explanation='Quality passed, but stop distance was outside the permitted range ('+stopFails+' setup checks failed).';
    else if(runwayFails>0)explanation='Quality passed, but available price runway was below the required 2R ('+runwayFails+' setup checks failed).';
    else explanation='Quality passed, but stop/runway validation did not complete successfully.';
   }
   setup=' · '+(d.windows_tested||0)+' windows / '+(d.pullbacks_in_range||0)+' pullbacks / '+(d.valid_triggers||0)+' valid triggers'+(explanation?' — '+explanation:'');
  }
  return '<tr><td>'+esc(s.symbol)+'</td><td>'+esc(s.side||s.direction||'—')+'</td><td>'+esc(s.status||'—')+'</td><td>'+esc(compact(s.score))+'</td><td>'+esc((s.reason||s.message||'—')+blockers+validation+quoteBasis+costText+setup)+'</td></tr>';
 }).join('')||'<tr><td colspan="5" class="empty-cell">'+esc(r?.reason||'No qualifying stock setups returned. Check market-data and candidate filters.')+'</td></tr>';
}

function applySocketPayload(payload){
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
 if(state.page!=='markets'||document.hidden||state.marketStream||!('EventSource'in window))return;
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
 state.dataFeedQuality=payload||{};
 const p=payload||{};
 const usage=p.fyers_rest_usage||{};
 set('datafeed-rest-total',usage.storage_status==='UNAVAILABLE'?'UNAVAILABLE':String(usage.rest_requests??0));
 set('datafeed-rest-history',String(usage.history_requests??0));
 set('datafeed-rest-quotes',String(usage.quotes_requests??0));
 set('datafeed-rest-depth',String(usage.depth_requests??0));
 set('datafeed-rest-date','IST · '+String(usage.date_ist||'—'));
 set('datafeed-rest-note',usage.note||'Persistent daily totals · IST');
 const endpointBody=$('datafeed-rest-endpoints');
 if(endpointBody){
  const endpoints=Object.entries(usage.by_endpoint||{}).sort((a,b)=>b[1]-a[1]);
  endpointBody.innerHTML=endpoints.length?endpoints.map(([name,count])=>'<tr><td>'+esc(name.toUpperCase())+'</td><td class="mono">'+esc(count)+'</td></tr>').join('')
   :'<tr><td colspan="2" class="empty-cell">'+(usage.storage_status==='UNAVAILABLE'?'Usage ledger unavailable.':'No FYERS REST requests recorded today.')+'</td></tr>';
 }
 set('datafeed-universe',Number(p.equity_universe_size||0)+' equities · '+Number(p.symbols_expected||0)+' total subscriptions');
 set('datafeed-status',String(p.live_feed_status||p.status||'UNKNOWN').replaceAll('_',' '));
 set('datafeed-check-status',String(p.fresh_check_status||'NOT_STARTED').replaceAll('_',' '));
 set('datafeed-check-progress',String(p.fresh_check_quotes??0)+' / '+String(p.fresh_check_expected_symbols??0)
  +(p.fresh_check_elapsed_seconds!==null&&p.fresh_check_elapsed_seconds!==undefined?' · '+p.fresh_check_elapsed_seconds+'s':''));
 set('datafeed-check-reason',p.fresh_check_reason||'No fresh check has been started.');
 set('datafeed-check-reason',(p.fresh_check_reason||'No fresh check has been started.')+' '+(p.scanner_startup_reason||''));
 set('datafeed-scanner-status',String(p.scanner_feed_status||'UNKNOWN').replaceAll('_',' '));
 set('datafeed-scanner-startup-status',String(p.scanner_startup_status||'UNKNOWN').replaceAll('_',' '));
 set('datafeed-scanner-universe',String(p.scanner_fresh_quotes??0)+' / '+String(p.scanner_expected_symbols??0));
 set('datafeed-missing-1m',String((p.scanner_missing_1m_symbols||[]).length));
 set('datafeed-missing-1m-detail',String((p.scanner_missing_1m_symbols||[]).join(', ')||'No missing symbols reported'));
 set('datafeed-missing-5m',String((p.scanner_missing_5m_symbols||[]).length));
 set('datafeed-missing-15m',String((p.scanner_missing_15m_symbols||[]).length));
 set('datafeed-transport',String(p.transport_status||'UNKNOWN').replaceAll('_',' '));
 set('datafeed-last-message',formatAge(p.last_message_age_seconds));
 set('datafeed-fresh-quotes',String(p.fresh_quote_symbols??0)+' / '+String(p.symbols_expected??0));
 set('datafeed-quote-coverage',compact(p.quote_coverage_pct)+'% of expected symbols');
 const equityFresh=Number(p.equity_fresh_last_trade_symbols??0);
 const equityExpected=Number(p.equity_expected_trade_symbols??0);
 const indexFresh=Number(p.index_fresh_last_trade_symbols??0);
 const indexExpected=Number(p.index_expected_trade_symbols??0);
 set('datafeed-fresh-trades',equityFresh+' / '+equityExpected);
 set('datafeed-trade-coverage',
  'Equities · ≤ 15s | Index timestamps: '+indexFresh+' / '+indexExpected+' (diagnostic only)'
  +' | Overall: '+String(p.fresh_last_trade_symbols??0)+' / '+String(p.symbols_expected??0));
 set('datafeed-1m-symbols',String(p.local_1m_completed_symbols??0)+' completed / '+String(p.local_1m_candle_symbols??0)+' observed');
 set('datafeed-5m-symbols',String(p.local_5m_completed_symbols??0)+' completed / '+String(p.local_5m_candle_symbols??0)+' observed');
 set('datafeed-reason',(p.reason||'No live-feed explanation returned.')+' '+(p.scanner_feed_reason||'')+' Validated 5m-derived 15m fallback: '+String((p.scanner_15m_derived_symbols||[]).length)+' symbols.');
 set('datafeed-asof','UPDATED '+new Date().toLocaleTimeString('en-IN',{hour:'2-digit',minute:'2-digit',second:'2-digit'}));
 set('datafeed-error',p.last_error||'No socket error reported.');
 const d=p.feed_diagnostics||{};
 const session=d.market_session||p.market_session||{};
 const transport=d.transport||{};
 const quotes=d.live_quotes||{};
 const trades=d.last_trades||{};
 const candles=d.candles||{};
 const present5=Array.isArray(candles.symbols_with_local_5m_candle_records)?candles.symbols_with_local_5m_candle_records.length:null;
 const valid5=Array.isArray(candles.symbols_with_valid_local_5m)?candles.symbols_with_valid_local_5m.length:null;
 const expected5=Number(candles.expected_symbols??p.scanner_expected_symbols??p.symbols_expected??0);
 set('datafeed-5m-validation',valid5===null?'Audit unavailable':valid5+' valid / '+expected5+' expected');
 if(present5!==null)set('datafeed-5m-symbols',present5+' with records / '+expected5+' expected');
 const present15=Array.isArray(candles.symbols_with_live_local_15m_candle_records)?candles.symbols_with_live_local_15m_candle_records.length:null;
 const allRecords15=Array.isArray(candles.symbols_with_local_15m_candle_records)?candles.symbols_with_local_15m_candle_records.length:null;
 const valid15=Array.isArray(candles.symbols_with_valid_local_15m)?candles.symbols_with_valid_local_15m.length:null;
 const required15=Number(candles.required_15m_symbols_count??0);
 const notDue15=Array.isArray(candles.symbols_15m_not_yet_due)?candles.symbols_15m_not_yet_due.length:0;
 set('datafeed-15m-symbols',present15===null?'Audit unavailable':present15+' live / '+required15+' required'+(allRecords15!==null&&allRecords15>present15?' ('+(allRecords15-present15)+' history/mixed)':''));
 set('datafeed-15m-validation',valid15===null?'Audit unavailable':(notDue15===required15&&required15>0?'Not yet due':valid15+' valid / '+required15+' required'));

 set('datafeed-session-status',String(session.status||'UNKNOWN').replaceAll('_',' '));
 set('datafeed-diagnostic-summary',String(p.reason||'No live-feed explanation returned.')+' '+String(p.scanner_feed_reason||''));
 set('datafeed-diag-transport',String(transport.status||p.transport_status||'UNKNOWN').replaceAll('_',' '));
 set('datafeed-diag-message','Last message age '+formatAge(transport.last_message_age_seconds??p.last_message_age_seconds));
 set('datafeed-diag-quotes',String(quotes.fresh??0)+' / '+String(quotes.expected??0));
 set('datafeed-diag-trades',String(trades.fresh??0)+' / '+String(trades.required??0));
 const missing1=(candles.missing_1m_symbols||[]),missing5=(candles.missing_5m_symbols||[]),missing15=(candles.missing_15m_symbols||[]);
 set('datafeed-diag-candles',missing1.length+' / '+missing5.length+' / '+missing15.length+' missing');
 set('datafeed-diag-candle-detail','1m / 5m / 15m missing symbols');
 const live1=(candles.symbols_with_live_local_1m_candle_records||[]).length;
 const required1=Number(candles.required_1m_symbols_count??candles.expected_symbols??0);
 const notDue1=(candles.symbols_1m_not_yet_due||[]).length;
 const diagRows=[
  ['1m candle presence',missing1.length?'DEGRADED':(notDue1===required1&&required1>0?'NOT YET DUE':'COVERED'),live1+' / '+required1+' expected symbols have completed socket-built 1m candles; missing: '+String(missing1.join(', ')||'None')+'. '+(notDue1?'Not yet due: '+notDue1+' symbols.':'')],
 ['5m candle presence vs validation',
   valid5!==null&&present5!==null&&valid5===present5?'MATCH':'DIFFERENT',
   (present5===null?'Presence count unavailable':present5+' symbols have local records')+'; '+(valid5===null?'validated count unavailable':valid5+' pass freshness and volume-baseline checks')+'. Missing validated symbols: '+String(missing5.length)+'.'],
  ['15m candle presence vs validation',
   valid15!==null&&present15!==null&&valid15===present15?'MATCH':'DIFFERENT',
   (present15===null?'Live presence count unavailable':present15+' required symbols have fully socket-observed 1m constituents')+'; '+(valid15===null?'validated count unavailable':valid15+' pass completed-bar freshness and volume checks')+'. '+(notDue15?'Not yet due: '+notDue15+' symbols.':'')],
  ['NSE session',session.status||'UNKNOWN',session.reason||'Session status unavailable'],
  ['WebSocket',transport.connected?'CONNECTED':'DISCONNECTED','State '+String(transport.status||'UNKNOWN')+'; recovery_required='+String(!!transport.recovery_required)+'; reconnect_gap='+String(!!transport.reconnect_gap_detected)],
  ['Socket messages',transport.message_fresh?'FRESH':'STALE / MISSING','Last message age '+formatAge(transport.last_message_age_seconds)+'; last error '+String(transport.last_error||'None')],
  ['Live quotes',(quotes.stale_or_missing_symbols||[]).length?'DEGRADED':'FRESH',String((quotes.stale_or_missing_symbols||[]).join(', ')||'All expected quotes fresh')],
  ['Equity last trades',(trades.stale_or_missing_symbols||[]).length?'DEGRADED':'FRESH',String((trades.stale_or_missing_symbols||[]).join(', ')||'All required last trades fresh')],
  ['1-minute candles',missing1.length?'DEGRADED':(notDue1===required1&&required1>0?'NOT YET DUE':'COVERED'),String(missing1.join(', ')||'No missing symbols')+(notDue1?' · not yet due: '+notDue1:'')],
 ['5-minute candles',missing5.length?'DEGRADED':'COVERED',String(missing5.join(', ')||'No missing symbols; freshness limit '+String(candles.max_5m_age_seconds??360)+'s')+' · live validation failures: '+String((candles.expected_symbols??0)-(valid5??0))+'; history fallback: '+String((candles.symbols_using_5m_history_fallback||[]).length)],
  ['15-minute candles',missing15.length?'DEGRADED':'COVERED',String(missing15.join(', ')||'No missing required symbols; freshness limit '+String(candles.max_15m_age_seconds??1200)+'s')+' · validation reasons: '+Object.entries(candles.missing_15m_reasons||{}).map(([symbol,reasons])=>symbol+': '+reasons.join('/')).join('; ')],
  ['Strategy session prefix',d.strategy_session_prefix?.status||'NOT OBSERVED',
   String(d.strategy_session_prefix?.valid_symbols??0)+' / '+String(d.strategy_session_prefix?.expected_symbols??0)+' valid; missing/incomplete: '+String((d.strategy_session_prefix?.missing_or_incomplete_symbols||[]).join(', ')||'None')+'. '+String(d.strategy_session_prefix?.note||'Checked by strategy history adapter when history is requested.')],
  ['Tick queue',(d.feed_diagnostics?.message_queue?.health||'UNKNOWN'),
   'Pending '+String(d.feed_diagnostics?.message_queue?.pending??'—')+'/'+String(d.feed_diagnostics?.message_queue?.capacity??'—')+
   ' · oldest '+String(d.feed_diagnostics?.message_queue?.oldest_pending_age_ms??'—')+' ms · overflow '+String(d.feed_diagnostics?.message_queue?.overflow_count??0)+
   ' · dropped after overflow '+String(d.feed_diagnostics?.message_queue?.dropped_after_overflow??0)+
   ' · worker errors '+String(d.feed_diagnostics?.message_queue?.worker_errors??0)],
  ['Entry authority','DISABLED','Feed diagnostics never authorize entries; paper risk and strategy gates remain independent']
 ];
 const diagBody=$('datafeed-diagnostic-rows');
 if(diagBody)diagBody.innerHTML=diagRows.map(([name,status,detail])=>'<tr><td>'+esc(name)+'</td><td>'+esc(status)+'</td><td>'+esc(detail)+'</td></tr>').join('');

 const qualityBody=$('datafeed-candle-quality-rows');
 if(qualityBody){
  const traceRows=Array.isArray(candles.per_symbol_candle_diagnostics)?candles.per_symbol_candle_diagnostics:[];
  const qualityRows=[];
  for(const row of traceRows){
   for(const tf of ['1m','5m','15m']){
    const q=row[tf]||{};
    qualityRows.push('<tr><td>'+esc(row.symbol)+'</td><td>'+esc(tf)+'</td><td>'+esc(q.price_quality||'UNKNOWN')+'</td><td>'+esc(q.volume_quality||'UNKNOWN')+'</td><td>'+esc(q.coverage_status||'UNKNOWN')+'</td><td>'+esc(q.freshness||'UNKNOWN')+'</td><td>'+esc(q.source_provenance||'UNKNOWN')+'</td><td>'+esc(q.price_only_usable===true?'YES':'NO')+'</td><td>'+esc(q.strategy_eligible===true?'YES':'NO')+'</td></tr>');
   }
  }
  qualityBody.innerHTML=qualityRows.length?qualityRows.join(''):'<tr><td colspan="9" class="empty-cell">No independent candle-quality diagnostics returned.</td></tr>';
 }

 const queueShardBody=$('datafeed-queue-shard-rows');
 if(queueShardBody){
  const queue=d.feed_diagnostics?.message_queue||{};
  const shards=queue.shards&&typeof queue.shards==='object'?Object.entries(queue.shards):[];
  queueShardBody.innerHTML=shards.length?shards.map(([id,row])=>'<tr><td>'+esc(id)+'</td><td>'+esc(String(row.pending??0)+' / '+String(row.capacity??'—'))+'</td><td>'+esc(row.max_pending??0)+'</td><td>'+esc(row.last_queue_age_ms==null?'—':row.last_queue_age_ms+' ms')+'</td><td>'+esc(row.max_queue_age_ms==null?'—':row.max_queue_age_ms+' ms')+'</td><td>'+esc(row.processed??0)+'</td><td>'+esc(row.overflow_count??0)+'</td><td>'+esc(row.worker_errors??0)+'</td></tr>').join(''):'<tr><td colspan="8" class="empty-cell">Per-shard queue diagnostics unavailable.</td></tr>';
 }

 const candleTraceBody=$('datafeed-candle-trace-rows');
 if(candleTraceBody){
  const traceRows=Array.isArray(candles.per_symbol_candle_diagnostics)?candles.per_symbol_candle_diagnostics:[];
  const renderFrame=(frame,tf)=>{
   if(!frame)return 'No '+tf+' diagnostic';
   const cause=(frame.reasons||[]).join(', ')|| (frame.valid?'VALID':'NOT VALIDATED');
   const constituents=Array.isArray(frame.constituents)?frame.constituents:[];
   const stamps=constituents.map(x=>{
    const dt=x.timestamp?new Date(Number(x.timestamp)*1000).toLocaleTimeString('en-IN',{hour:'2-digit',minute:'2-digit'}):'—';
    const source=x.source==='FYERS_SOCKET_1M'?'WS':x.source==='FYERS_HISTORY_BOOTSTRAP_1M'?'HIST':'OTHER';
    const volume=x.volume_baseline_valid?'VOL✓':x.volume_integrity_invalidated?'VOL!':'VOL?';
    return dt+' '+source+' '+volume;
   });
   const coverage=String(frame.socket_constituents??0)+'/'+String(frame.expected_constituents??0)+' socket minutes';
   const baseline='baseline '+(frame.volume_baseline_valid?'VALID':'UNVERIFIED')+' · '+String(frame.volume_source||'source unknown');
   return cause+' · '+coverage+' · '+baseline+(stamps.length?' · '+stamps.join(' | '):' · constituent timestamps unavailable');
  };
  candleTraceBody.innerHTML=traceRows.length?traceRows.map(row=>'<tr><td>'+esc(row.symbol)+'</td><td>'+esc(renderFrame(row['5m'],'5m'))+'</td><td>'+esc((row['5m']?.constituents||[]).map(x=>x.timestamp?new Date(Number(x.timestamp)*1000).toLocaleTimeString('en-IN',{hour:'2-digit',minute:'2-digit'}):'—').join(', ')||'No constituent trace')+'</td><td>'+esc(renderFrame(row['15m'],'15m'))+'</td><td>'+esc((row['15m']?.constituents||[]).map(x=>x.timestamp?new Date(Number(x.timestamp)*1000).toLocaleTimeString('en-IN',{hour:'2-digit',minute:'2-digit'}):'—').join(', ')||'No constituent trace')+'</td></tr>').join(''):'<tr><td colspan="5" class="empty-cell">No candle diagnostics returned.</td></tr>';
 }
 const socket=d.socket||{};
 const messageTypes=socket.message_types||{};
 const rejectionReasons=socket.rejections_by_reason||{};
 const rejectionSummary=Object.entries(rejectionReasons).map(([reason,count])=>reason+' '+count).join(', ');
 set('datafeed-socket-messages',String(socket.raw_messages_received??p.messages_received??0));
 set('datafeed-socket-types','sf '+String(messageTypes.sf??0)+' · if '+String(messageTypes.if??0)+' · dp '+String(messageTypes.dp??socket.depth_messages_received??0)+' · other '+String(messageTypes.OTHER??0));
 set('datafeed-socket-ticks',String(socket.accepted_ticks??0)+' / '+String(socket.rejected_ticks??0));
 set('datafeed-socket-rejects',rejectionSummary||'No rejected ticks recorded');
 set('datafeed-socket-latency',socket.callback_duration_ms_last===null||socket.callback_duration_ms_last===undefined?'—':String(socket.callback_duration_ms_last)+' ms');
 set('datafeed-socket-errors','Max '+String(socket.callback_duration_ms_max??0)+' ms · errors '+String(socket.callback_errors??0));
 set('datafeed-socket-reconnects',String(socket.reconnect_count??0));
 set('datafeed-socket-reconnect-duration',socket.last_reconnect_duration_seconds===null||socket.last_reconnect_duration_seconds===undefined?'No completed reconnect':'Last reconnect '+String(socket.last_reconnect_duration_seconds)+'s · subscription ACK '+String(socket.subscription_acknowledgement||'not exposed'));
 const socketRows=$('datafeed-socket-symbols');
 if(socketRows){
  const rows=Array.isArray(socket.per_symbol)?socket.per_symbol:[];
  socketRows.innerHTML=rows.length?rows.map(row=>'<tr><td>'+esc(row.symbol)+'</td><td>'+esc(formatAge(row.last_event_age_seconds??row.quote_age_seconds))+'</td><td>'+esc(row.last_message_type||'—')+'</td><td>'+esc(row.timestamp_source||'—')+'</td><td>'+esc(row.depth_fresh?(row.depth_valid?'FRESH / VALID':'FRESH / INVALID'):row.depth_age_seconds===null||row.depth_age_seconds===undefined?'NOT SEEN':'STALE')+'</td><td>'+esc((row.last_event||'—')+(row.last_reason?' · '+row.last_reason:''))+'</td><td>'+esc(String(row.accepted_ticks??0)+' / '+String(row.rejected_ticks??0))+'</td></tr>').join('')
   :'<tr><td colspan="7" class="empty-cell">No per-symbol socket events yet.</td></tr>';
 }

 const body=$('datafeed-symbols');
 if(body){
  const rows=Array.isArray(p.symbols)?p.symbols:[];
  body.innerHTML=rows.length?rows.map(row=>{
   const frame=key=>row.candles?.[key]||{};
   const candle=key=>{
    const x=frame(key);
    const history=x.history_bootstrap||{};
    const historyLabel=Number(history.completed_candles)>0
     ?' · HIST '+String(history.completed_candles)+' / '+formatAge(history.latest_completed_age_seconds)
     :'';
    const derived=x.history_derived_from_5m||{};
    const derivedLabel=key==='15m'&&derived.source==='FYERS_HISTORY_5M_DERIVED_15M'
     &&Number(derived.completed_candles)>0
     ?' · 5M→15M VALIDATED '+String(derived.completed_candles)+' / '+formatAge(derived.latest_completed_age_seconds)
     :'';
    const volumeLabel=x.volume_source==='NOT_APPLICABLE_INDEX_NO_VOLUME'
     ?' · VOLUME N/A'
     :(x.volume_baseline_valid?' · BASELINE OK':' · BASELINE —');
    const timeLabel=x.timestamp_source==='SOCKET_RECEIVE_TIME'
     ?' · TIME RX'
     :x.timestamp_source==='EXCHANGE_LAST_TRADE_TIME'?' · TIME EXCH':'';
    const trace=row.candle_trace||{};
    const traceLabel=trace.last_event==='rejected'
     ?' · TRACE '+String(trace.last_reason||'REJECTED')
     :trace.last_event==='accepted'?' · TRACE TICK OK'
     :trace.last_event==='received'?' · TRACE WAITING':'';
    const forming=Number(x.in_progress_candles||0)>0?' · FORMING '+String(x.in_progress_candles):'';
    return 'LOCAL '+String(x.completed_candles??0)+' / '+String(x.candles??0)
     +' · '+formatAge(x.latest_completed_age_seconds)
     +forming+volumeLabel+timeLabel+historyLabel+derivedLabel+traceLabel;
   };
   const quote=row.quote_fresh===true?'FRESH':row.quote_seen?'STALE':'MISSING';
   const trade=row.last_trade_fresh===true?'FRESH':row.last_trade_age_seconds!==null?'STALE':'MISSING';
   const quoteClass=quote==='FRESH'?'good':'bad',tradeClass=trade==='FRESH'?'good':'bad';
   return '<tr><td><span class="table-symbol">'+esc(row.symbol)+'</span></td>'
    +'<td><span class="depth-pill '+quoteClass+'">'+quote+'</span></td>'
    +'<td class="mono">'+esc(formatAge(row.quote_age_seconds))+'</td>'
    +'<td><span class="depth-pill '+tradeClass+'">'+trade+'</span></td>'
    +'<td class="mono">'+esc(formatAge(row.last_trade_age_seconds))+'</td>'
    +'<td class="mono">'+esc(candle('1m'))+'</td>'
    +'<td class="mono">'+esc(candle('5m'))+'</td>'
    +'<td class="mono">'+esc(candle('15m'))+'</td></tr>';
  }).join(''):'<tr><td colspan="8" class="empty-cell">No symbol-level socket observations yet.</td></tr>';
 }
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
async function refreshDataFeedQuality(){
 try{renderDataFeedQuality(await api('/api/data-feed/quality',{},10000));}
 catch(error){set('datafeed-reason','Feed quality endpoint unavailable: '+error.message);}
}

function formatReportTimestamp(value){
 if(!value)return'—';
 const date=new Date(value);
 if(Number.isNaN(date.getTime()))return'—';
 return new Intl.DateTimeFormat('en-IN',{timeZone:'Asia/Kolkata',day:'2-digit',month:'short',year:'numeric',hour:'2-digit',minute:'2-digit',second:'2-digit',hour12:false}).format(date)+' IST';
}
function renderHistorical(payload){
 state.historical=payload||{};
 const reportCreated=payload?.result?.created_at;
 const reportCompleted=payload?.completed_at;
 const reportStarted=payload?.started_at;
 const timestampLabel=reportCreated?'REPORT GENERATED':reportCompleted?'RUN COMPLETED':reportStarted?'RUN STARTED':'REPORT TIMESTAMP';
 const timestampValue=reportCreated||reportCompleted||reportStarted;
 set('historical-report-timestamp',timestampLabel+' · '+formatReportTimestamp(timestampValue));
 set('historical-status',String(payload?.status||'NOT RUN').replaceAll('_',' '));
 set('historical-progress',String(payload?.progress??0)+'%');
 set('historical-symbols',(payload?.symbols_loaded??0)+' / '+(payload?.symbols_expected??'—'));
 set('historical-stage',String(payload?.stage||'Waiting to start').replaceAll('_',' '));
 set('historical-detail',payload?.detail||payload?.last_error||'Loads completed FYERS history under the shared REST quota.');
 const bar=$('historical-progress-bar');if(bar)bar.style.width=Math.max(0,Math.min(100,Number(payload?.progress)||0))+'%';
 const result=payload?.result;
 if(!result){if(payload?.last_error)set('historical-warning',payload.last_error);return;}
 const replay=result.point_in_time_replay||{},bt=result.backtest||{},diag=replay.diagnostics||{};
 set('historical-signals',compact(diag.signals??replay.signals?.length??0));
 set('historical-trades',compact(bt.closed_trades??0));
 const net=num(bt.ending_equity)!==null&&num(bt.starting_equity)!==null?num(bt.ending_equity)-num(bt.starting_equity):null;
 set('historical-pnl',money(net));set('historical-drawdown',pct(bt.max_drawdown_pct));
 set('historical-journal',result.journal_persisted?'JOURNAL PERSISTED':'JOURNAL NOT CONFIRMED');
 const outcome=$('historical-outcomes');
 if(outcome){const excursion=bt.excursion_summary||{},bucketLabels={'BELOW_MINUS_1R':'< -1R','MINUS_1_TO_0R':'-1 to 0R','0_TO_1R':'0 to 1R','1_TO_2R':'1 to 2R','2_TO_3R':'2 to 3R','3_TO_5R':'3 to 5R','5R_PLUS':'5R+'};
 const bucketText=Object.entries(excursion.time_in_r_buckets_seconds||{}).map(([k,v])=>(bucketLabels[k]||k)+' '+Math.round(Number(v)/60)+'m').join(' · ')||'—';
 const rows=[
  ['Starting equity',money(bt.starting_equity)],['Ending equity',money(bt.ending_equity)],
  ['Average MFE / MAE',String(excursion.average_mfe_r??'—')+'R / '+String(excursion.average_mae_r??'—')+'R'],
  ['Average realised R / giveback',String(excursion.average_realised_r??'—')+'R / '+String(excursion.average_profit_given_back_r??'—')+'R'],
  ['Time in R ranges',bucketText],
  ['Win rate',pct(bt.win_rate_pct)],['Profit factor',String(bt.profit_factor??'—')],
  ['Expectancy / trade',money(bt.expectancy_net_per_trade)],['Expectancy (R)',String(bt.expectancy_r??'—')],
  ['Average win / loss',money(bt.average_win_net)+' / '+money(bt.average_loss_net)],
  ['Stop / target / EOD exits',String(bt.stop_exits??0)+' / '+String(bt.target_exits??0)+' / '+String(bt.eod_exits??0)],
  ['Unresolved at end',String(bt.open_at_end??0)],['Rejected signals',String((bt.rejected_signals||[]).length)],
  ['Outcome bootstrap',String(result.outcome_validation?.status||'NOT RUN')+' · '+String(result.outcome_validation?.trades??0)+' trades'],
  ['Bootstrap expectancy 95% CI',Array.isArray(result.outcome_validation?.bootstrap_expectancy_95pct)?result.outcome_validation.bootstrap_expectancy_95pct.join(' to ')+' R':'—'],
  ['Historical 97.5% expected shortfall',String(result.outcome_validation?.historical_expected_shortfall_97_5_r??'—')+' R'],
  ['Simulated 250-trade ruin probability',pct(result.outcome_validation?.simulated_250_trade_ruin_probability_pct)]
 ];outcome.innerHTML=rows.map(x=>'<tr><td>'+esc(x[0])+'</td><td>'+esc(x[1])+'</td></tr>').join('');}
 const regimes=$('historical-regimes'),reg=result.regime_breakdown||{};
 if(regimes){const rows=Object.entries(reg);regimes.innerHTML=rows.length?rows.map(([name,x])=>'<tr><td>'+esc(name.replaceAll('_',' '))+'</td><td>'+esc(x.trades)+'</td><td>'+esc(pct(x.win_rate_pct))+'</td><td>'+esc(money(x.net_pnl))+'</td><td>'+esc(x.profit_factor)+'</td></tr>').join(''):'<tr><td colspan="5" class="empty-cell">No closed trades to attribute by regime.</td></tr>';}
 const sensitivity=$('historical-sensitivity'),runs=result.parameter_sensitivity?.thresholds||{};
 if(sensitivity){const rows=Object.entries(runs);sensitivity.innerHTML=rows.length?rows.map(([threshold,x])=>'<tr><td>'+esc(threshold)+'</td><td>'+esc(x.signals)+'</td><td>'+esc(x.closed_trades)+'</td><td>'+esc(pct(x.win_rate_pct))+'</td><td>'+esc(x.profit_factor??'—')+'</td></tr>').join(''):'<tr><td colspan="4" class="empty-cell">No sensitivity results.</td></tr>';}
 const compare=result.paper_comparison||{};
 set('historical-paper-compare','Closed paper trades: '+(compare.paper_closed_trades??0)+' · matched: '+(compare.matched??0)+' · unmatched: '+(compare.unmatched_paper_trades??0));
 const reconciliation=result.scanner_reconciliation||{};
 const scannerRows=Array.isArray(reconciliation.trades)?reconciliation.trades:[];
 set('historical-scanner-summary',
  'Replay trades checked: '+(reconciliation.trades_checked??0)
  +' · exact scanner trigger matches: '+(reconciliation.exact_trigger_matches??0)
  +' · nearby-only evidence: '+(reconciliation.nearby_scan_matches??0)
  +' · no recorded scanner evidence: '+(reconciliation.without_recorded_evidence??0)
  +' · status: '+String(reconciliation.status||'NOT AVAILABLE').replaceAll('_',' '));
 const scannerBody=$('historical-scanner-trades');
 if(scannerBody){
  scannerBody.innerHTML=scannerRows.length?scannerRows.map(row=>{
   const label=String(row.scanner_status||'UNKNOWN').replaceAll('_',' ');
   return '<tr><td><span class="table-symbol">'+esc(row.symbol)+'</span></td>'
    +'<td>'+esc(row.side)+'</td><td class="mono">'+esc(time(row.signal_timestamp))+'</td>'
    +'<td>'+esc(row.trade_result||'—')+' · '+esc(money(row.net_pnl))+'</td>'
    +'<td><span class="depth-pill '+(row.scanner_status==='EXACT_TRIGGER_RECORDED'?'good':row.scanner_status==='NO_RECORDED_SCANNER_EVIDENCE'?'warn':'bad')+'">'+esc(label)+'</span></td>'
    +'<td>'+esc(row.scanner_reason||'—')+'</td></tr>';
  }).join(''):'<tr><td colspan="6" class="empty-cell">No closed replay trades to reconcile.</td></tr>';
 }
 set('historical-scanner-warning',reconciliation.warning||'Scanner journal evidence is observational. Missing records are unknown, not proof of a missed signal.');

 const wf=result.walk_forward||{};
 set('historical-walk-forward','Walk-forward: '+String(wf.status||'NOT RUN').replaceAll('_',' ')+' · '+(wf.total_trades??wf.trades_available??0)+' trades; locked holdout '+(wf.locked_holdout_trades??0)+(wf.locked_holdout?.expectancy_r!==undefined?' · holdout expectancy '+wf.locked_holdout.expectancy_r+' R · PF '+wf.locked_holdout.profit_factor:''));
 const sessionFilter=result.intraday_session_filter||{};
 const excluded=Number(sessionFilter.excluded_non_session_candles||0);
 const filterNote='NSE session data filter: '+String(sessionFilter.accepted_candles??'—')+' accepted · '+excluded+' non-session candles excluded'+(sessionFilter.excluded_by_symbol&&Object.keys(sessionFilter.excluded_by_symbol).length?' · affected symbols: '+Object.keys(sessionFilter.excluded_by_symbol).join(', '):'')+'.';
 const coverage=result.history_coverage||{};
 const coverageNote=coverage.status?('History coverage: '+coverage.intraday_5m_symbols_loaded+'/'+coverage.symbols_expected+' intraday symbols · '+coverage.daily_symbols_loaded+'/'+coverage.symbols_expected+' daily symbols · '+String(coverage.status)):'';
 const failureNote=Object.entries(coverage.intraday_5m_failures||{}).map(([symbol,reason])=>symbol+': '+reason).join(' · ');
 const duplicateNote='Duplicate FYERS candle rows collapsed: '+(coverage.duplicate_diagnostics_complete?String(coverage.duplicate_rows_collapsed??0):String(coverage.duplicate_rows_collapsed??0)+' confirmed; cached series have no original provider duplicate count')+'.';
 const limits=[filterNote,coverageNote,duplicateNote,failureNote,...(replay.limitations||[]),result.paper_comparison?.warning||'',result.outcome_validation?.warning||'',result.research_warning||''];
 const list=$('historical-limitations');if(list)list.innerHTML=limits.filter(Boolean).map(x=>'<li>'+esc(x)+'</li>').join('');
 const rejects=(bt.rejected_signals||[]).reduce((acc,x)=>(acc[x.reason]=(acc[x.reason]||0)+1,acc),{});
 const rejectText=Object.entries(rejects).map(([k,v])=>k.replaceAll('_',' ')+' '+v).join(' · ');
 set('historical-warning',(payload?.status==='PARTIAL'?'PARTIAL COVERAGE · ':'Completed ')+time(result.created_at)+' · '+String(replay.method||'')+' · '+(rejectText?'Sizing / execution rejections: '+rejectText+' · ':'')+'Research only; not evidence of future profitability.');
}
async function refreshHistorical(){
 try{renderHistorical(await api('/api/strategy/historical-validation/status',{},10000));}
 catch(error){set('historical-warning','Historical validation status unavailable: '+error.message);}
}
const historicalButton=$('run-historical-validation');
if(historicalButton)historicalButton.addEventListener('click',async()=>{
 historicalButton.disabled=true;
 try{const response=await api('/api/strategy/historical-validation/run',{method:'POST'},12000);toast(response.message||'Historical validation queued.');await refreshHistorical();}
 catch(error){toast('Unable to start historical validation: '+error.message);}
 finally{historicalButton.disabled=false;}
});
async function refreshAll(){
 if(state.busy)return;
 state.busy=true;

 try{
  const tasks=await Promise.allSettled([
   api('/api/dashboard',{},25000),api('/api/dashboard/gold'),api('/api/paper/monitor',{},25000),
   api('/api/analytics'),api('/healthz'),api('/api/fyers/status'),api('/api/strategy/scan/research/status'),api('/api/premarket/status'),api('/api/strategy/historical-validation/status'),api('/api/data-feed/quality'),api('/api/analytics/excursions')
  ]);
  const val=i=>tasks[i].status==='fulfilled'?tasks[i].value:null;
  const successCount=tasks.filter(t=>t.status==='fulfilled').length;
  // Resolve the shared account snapshot before rendering dependent overview metrics.
  if(val(1))state.gold=val(1);
  if(val(0))renderDashboard(val(0));else showError('Dashboard');
  if(val(2))renderMonitor(val(2),state.gold);
  if(val(3))renderAnalytics(val(3));
  if(val(5))state.fyers=val(5);
  if(val(4)||val(5)||val(6))renderSystem(val(4),val(5),val(6));
  if(state.gold||val(0))renderAudit(state.gold,val(0));
  if(val(6))renderScanner(val(6));
  if(val(7))renderPremarket(val(7));
  if(val(8))renderHistorical(val(8));
  if(val(9))state.dataFeedQuality=val(9);
  if(val(10))renderExcursionAnalytics(val(10));
  renderOverviewCommandCenter();
  if(successCount){
   const updatedAt=new Date().toLocaleTimeString('en-IN',{hour:'2-digit',minute:'2-digit',second:'2-digit'});
   set('last-updated',(successCount===tasks.length?'ALL SOURCES UPDATED ':'PARTIAL REFRESH · '+successCount+'/'+tasks.length+' SOURCES UPDATED · ')+updatedAt);
   if(successCount<tasks.length)toast('Refresh partially completed. Some panels retain their previous data; check their individual status.');
  }else{
   set('last-updated','REFRESH FAILED · CHECK SERVER');
   toast('Refresh failed. Check that the TradingPartner server is running.');
  }
 }catch(error){
  console.error('Dashboard refresh failed:',error);
  set('last-updated','REFRESH FAILED · CHECK CONSOLE');
  toast('Dashboard refresh failed: '+(error?.message||'Unknown error'));
 }finally{
  state.busy=false;

 }
}

const freshCheckButton=$('datafeed-start-check');
if(freshCheckButton)freshCheckButton.addEventListener('click',startFreshDataFeedCheck);

const freezeButton=$('freeze-button');
async function initial(){
 updateLocalClock();setInterval(updateLocalClock,1000);syncClockOffset();setInterval(syncClockOffset,1000);
 navigate('overview');
 await refreshAll();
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
 
 setInterval(async()=>{if(!document.hidden&&state.page==='premarket'){try{renderPremarket(await api('/api/premarket/status',{},8000))}catch(e){}}},5000);
 setInterval(()=>{if(!document.hidden&&state.page==='datafeed')refreshDataFeedQuality()},5000);
 setInterval(()=>{if(!document.hidden&&state.page==='missedaudit')refreshMissedAudit()},2500);
 setInterval(()=>{if(!document.hidden&&state.page==='historical'&&['QUEUED','RUNNING'].includes(String(state.historical?.status||'')))refreshHistorical()},2500);
 setInterval(()=>{if(!document.hidden&&['overview','positions'].includes(state.page))refreshCandleCharts()},5000);
}
document.addEventListener('visibilitychange',()=>{if(!document.hidden){refreshAll();if(state.page==='markets')startMarketStream();}else{stopMarketStream();}});
initial();
})();