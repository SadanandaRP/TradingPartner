const $=s=>document.querySelector(s);
let tradeMonitorPositions=[];
let tradeMonitorSource='FYERS';
let tradeMonitorUnavailable=[];
// Share one dashboard request across initial load and overlapping refresh routines.
let dashboardSnapshotCache=null;
let dashboardSnapshotFetchedAt=0;
let dashboardSnapshotInFlight=null;
const DASHBOARD_SNAPSHOT_CACHE_MS=8000;
async function fetchDashboardSnapshot({force=false}={}){
 if(dashboardSnapshotInFlight)return dashboardSnapshotInFlight;
 if(!force&&dashboardSnapshotCache&&Date.now()-dashboardSnapshotFetchedAt<DASHBOARD_SNAPSHOT_CACHE_MS)return dashboardSnapshotCache;
 const request=api('/dashboard');
 dashboardSnapshotInFlight=request;
 try{
  const snapshot=await request;
  dashboardSnapshotCache=snapshot;
  dashboardSnapshotFetchedAt=Date.now();
  return snapshot;
 }finally{
  if(dashboardSnapshotInFlight===request)dashboardSnapshotInFlight=null;
 }
}
const esc=v=>String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
async function api(path,options={}){
 const {timeoutMs=15000,...fetchOptions}=options;
 const controller=new AbortController();
 const timer=setTimeout(()=>controller.abort(),timeoutMs);
 try{
  const r=await fetch('/api'+path,{headers:{'Content-Type':'application/json'},...fetchOptions,signal:controller.signal,cache:'no-store'});
  const d=await r.json().catch(()=>({}));
  if(!r.ok){const detail=d.detail;const message=typeof detail==='string'?detail:Array.isArray(detail)?detail.map(x=>x.msg||x.message||'Request validation failed').join('; '):'Request failed ('+r.status+')';throw Error(message||'Request failed ('+r.status+')')}
  return d;
 }catch(e){
  if(e.name==='AbortError')throw Error('Request timed out after '+Math.round(timeoutMs/1000)+' seconds');
  throw e;
 }finally{clearTimeout(timer)}
}
function toast(message){const el=$('#toast');el.textContent=message;el.style.display='block';clearTimeout(toast.timer);toast.timer=setTimeout(()=>el.style.display='none',3500)}
function fmt(n){return Number(n||0).toLocaleString('en-IN',{minimumFractionDigits:2,maximumFractionDigits:2})}
function money(n){return '₹'+fmt(n)}
function quoteValue(n){return n===null||n===undefined?'—':fmt(n)}
function setTone(el,n){el.classList.remove('positive','negative');if(Number(n)>0)el.classList.add('positive');else if(Number(n)<0)el.classList.add('negative')}
function renderPerformance(p){if(!p)return;
 const put=(id,value)=>{const el=$('#'+id);if(el)el.textContent=value};
 put('paper-balance',money(p.balance));put('paper-net',money(p.net_pnl));
 const net=$('#paper-net');if(net)setTone(net,p.net_pnl);
 put('paper-profit',money(p.total_profit));put('paper-loss',money(p.total_loss));
 put('closed-trades',p.closed_trades??0);put('open-trades',p.open_trades??0);
 put('paper-winrate',fmt(p.win_rate)+'%');put('win-loss',(p.winning_trades??0)+' / '+(p.losing_trades??0));
 put('breakeven',p.breakeven_trades??0);put('portfolio-balance',money(p.balance));
}
function isTestDemoPosition(p){return /^(TEST|DEMO)[-_]/i.test(String(p.symbol||''))}
function renderPositions(ps){
 const open=(ps||[]).filter(p=>p.status==='OPEN').length;
 const maxSlots=4; // Owner-approved experimental paper capacity.
 const slotText=$('#slot-text'),slotMeter=$('#slot-meter');
 if(slotText)slotText.textContent=open+' / '+maxSlots+' slots used';
 const botSlots=document.querySelector('#bot-slot-state');if(botSlots)botSlots.textContent=open+' / '+maxSlots;
 if(slotMeter)slotMeter.style.width=Math.min(100,open/maxSlots*100)+'%';
}
function renderTradeMonitor(items,source='FYERS',unavailable=[]){
 const host=$('#trade-charts'),summary=$('#trade-monitor-summary');
 const totalNet=items.reduce((s,p)=>s+Number(p.unrealized_net_pnl||0),0);
 const totalCosts=items.reduce((s,p)=>s+Number(p.estimated_exit_costs||0),0);
 summary.innerHTML='<div><span>Open trades</span><b>'+items.length+'</b></div><div><span>Unrealized net P&amp;L</span><b class="'+(totalNet>=0?'positive':'negative')+'">'+money(totalNet)+'</b></div><div><span>Estimated exit costs</span><b>'+money(totalCosts)+'</b></div><div><span>Feed</span><b>'+esc(source)+'</b></div>';
 $('#monitor-source').textContent=source==='FYERS'?'FYERS · READ-ONLY':source+' · NO LIVE FEED';
 $('#monitor-updated').textContent='Updated '+new Date().toLocaleTimeString('en-IN');
 if(!items.length){host.innerHTML='<div class="empty-monitor">No open positions. Validated opportunities are simulated automatically when all entry gates pass.</div>';return}
 host.innerHTML=items.map(p=>{
  const candles=(p.chart_candles||[]).filter(k=>[k.open,k.high,k.low,k.close].every(v=>Number.isFinite(Number(v))&&Number(v)>0)).slice(-90);
  const levels=[Number(p.entry_price),Number(p.stop_loss),Number(p.target_price)].filter(Number.isFinite);
  const values=candles.flatMap(k=>[Number(k.high),Number(k.low)]).concat(levels);
  const min=values.length?Math.min(...values):Number(p.entry_price)||1;
  const max=values.length?Math.max(...values):min+1;
  const range=Math.max(max-min,Math.abs(min)*0.001,0.05);
  const lo=min-range*.1,hi=max+range*.1;
  const left=42,right=596,top=15,bottom=180;
  const x=i=>candles.length<=1?(left+right)/2:left+i/(candles.length-1)*(right-left);
  const y=v=>top+(hi-v)/(hi-lo)*(bottom-top);
  const step=candles.length>1?(right-left)/(candles.length-1):12;
  const bodyWidth=Math.max(3,Math.min(9,step*.62));
  const candleSvg=candles.map((k,i)=>{
   const cx=x(i),yo=y(Number(k.open)),yc=y(Number(k.close)),yh=y(Number(k.high)),yl=y(Number(k.low));
   const up=Number(k.close)>=Number(k.open),bodyY=Math.min(yo,yc),bodyH=Math.max(1.5,Math.abs(yc-yo));
   const time=new Date(Number(k.timestamp)*1000).toLocaleTimeString('en-IN',{hour:'2-digit',minute:'2-digit',hour12:false});
   return '<g class="'+(up?'candle-up':'candle-down')+'"><title>'+time+' · O '+fmt(k.open)+' H '+fmt(k.high)+' L '+fmt(k.low)+' C '+fmt(k.close)+' · Vol '+Math.round(Number(k.volume||0))+'</title><line x1="'+cx+'" x2="'+cx+'" y1="'+yh+'" y2="'+yl+'" class="candle-wick"/><rect x="'+(cx-bodyWidth/2)+'" y="'+bodyY+'" width="'+bodyWidth+'" height="'+bodyH+'" rx="0.7" class="candle-body"/></g>';
  }).join('');
  const line=(v,cls,label)=>Number.isFinite(v)?'<line x1="'+left+'" x2="'+right+'" y1="'+y(v)+'" y2="'+y(v)+'" class="'+cls+'"/><text x="'+(right-3)+'" y="'+(y(v)-3)+'" text-anchor="end" class="chart-label">'+label+' '+fmt(v)+'</text>':'';
  const firstTime=candles.length?new Date(Number(candles[0].timestamp)*1000).toLocaleTimeString('en-IN',{hour:'2-digit',minute:'2-digit',hour12:false}):'';
  const lastTime=candles.length?new Date(Number(candles[candles.length-1].timestamp)*1000).toLocaleTimeString('en-IN',{hour:'2-digit',minute:'2-digit',hour12:false}):'';
  const chartStatus=p.chart_status||'WAITING';
  const statusClass=chartStatus==='LIVE'?'good':chartStatus==='STALE'?'warn':'';
  const markAvailable=p.current_price!==null&&p.current_price!==undefined;
  const progress=Number(p.target_progress_pct||0);
  return '<article class="trade-chart-card"><div class="trade-card-head"><div><b>'+esc(p.symbol)+' · '+esc(p.side)+'</b><small>'+esc(p.position_id)+'</small></div><span class="status-chip amber">OPEN · SIMULATED</span></div>'+
   '<div class="trade-live-values"><div><span>Current mark</span><b>'+ (markAvailable?money(p.current_price):'—')+'</b></div><div><span>Unrealized net PnL*</span><b class="'+(Number(p.unrealized_net_pnl)>=0?'positive':'negative')+'">'+(p.unrealized_net_pnl==null?'—':money(p.unrealized_net_pnl))+'</b></div><div><span>Gross P&L</span><b>'+(p.unrealized_gross_pnl==null?'—':money(p.unrealized_gross_pnl))+'</b></div></div>'+
   '<div class="candle-toolbar"><b>1-minute candlesticks</b><span class="'+statusClass+'">'+esc(chartStatus)+' · FYERS WEBSOCKET</span><small>'+(p.chart_last_tick_age_seconds==null?'tick age unavailable':fmt(p.chart_last_tick_age_seconds)+'s since last trade')+'</small></div>'+
   '<div class="chart-wrap candle-chart"><svg viewBox="0 0 620 210" role="img" aria-label="One-minute FYERS candlestick chart for '+esc(p.symbol)+'"><line x1="'+left+'" x2="'+right+'" y1="'+bottom+'" y2="'+bottom+'" class="chart-axis"/>'+line(Number(p.entry_price),'entry-line','ENTRY')+line(Number(p.stop_loss),'stop-line','STOP')+line(Number(p.target_price),'target-line','TARGET')+(candles.length?candleSvg:'<text x="320" y="100" text-anchor="middle" class="chart-empty">Waiting for genuine FYERS WebSocket ticks. No synthetic candles are shown.</text>')+'</svg><div class="candle-time-axis"><span>'+firstTime+'</span><span>'+lastTime+'</span></div></div>'+
   '<div class="target-progress"><div><span>Target progress (risk-distance basis)</span><b>'+fmt(progress)+'%</b></div><div class="meter"><span style="width:'+Math.max(0,Math.min(100,progress))+'%"></span></div></div>'+
   '<div class="trade-metrics"><div><span>Entry</span><b>'+fmt(p.entry_price)+'</b></div><div><span>Stop loss</span><b>'+fmt(p.stop_loss)+'</b></div><div><span>Target</span><b>'+fmt(p.target_price)+'</b></div><div><span>Est. exit costs*</span><b>'+(p.estimated_exit_costs==null?'—':money(p.estimated_exit_costs))+'</b></div><div><span>Distance to stop</span><b>'+(p.distance_to_stop_pct==null?'—':fmt(p.distance_to_stop_pct)+'%')+'</b></div><div><span>Distance to target</span><b>'+(p.distance_to_target_pct==null?'—':fmt(p.distance_to_target_pct)+'%')+'</b></div><div><span>Time open</span><b>'+esc(p.time_open||'—')+'</b></div><div><span>Chart source</span><b>FYERS socket</b></div></div><p class="chart-footnote">*Illustrative P&L and estimated costs. Candles are built from FYERS exchange-time ticks; a missing/stale feed is shown as such. No broker execution or live order is involved.</p></article>';
 }).join('');
}
async function loadTradeMonitor(){
 try{
  const r=await api('/paper/monitor');
  tradeMonitorPositions=r.positions||[];
  tradeMonitorSource=r.source||'FYERS';
  tradeMonitorUnavailable=r.unavailable_positions||[];
  renderTradeMonitor(tradeMonitorPositions,tradeMonitorSource,tradeMonitorUnavailable);
  if(tradeMonitorUnavailable.length)$('#trade-charts').insertAdjacentHTML('afterbegin','<div class="empty-monitor">Some open positions have no valid FYERS quote: '+esc(tradeMonitorUnavailable.map(x=>x.symbol+' ('+x.reason+')').join('; '))+'</div>');
 }catch(e){$('#trade-charts').innerHTML='<div class="empty-monitor">Trade monitor unavailable: '+esc(e.message)+'</div>'}
}
async function loadTradeCandles(){
 try{
  const r=await api('/paper/candles');
  const byId=r.positions||{};
  const current=new Map(tradeMonitorPositions.map(p=>[p.position_id,p]));
  Object.entries(byId).forEach(([id,candle])=>{
   if(!current.has(id)&&candle.position)current.set(id,{
    ...candle.position,current_price:null,quote_source:'WAITING',
    unrealized_gross_pnl:null,estimated_exit_costs:null,unrealized_net_pnl:null,
    target_progress_pct:0,distance_to_stop_pct:null,distance_to_target_pct:null,time_open:'—'
   });
   const p=current.get(id);
   if(p)current.set(id,{...p,chart_candles:candle.candles||[],chart_status:candle.status||'WAITING',chart_last_tick_age_seconds:candle.last_tick_age_seconds});
  });
  tradeMonitorPositions=[...current.values()].filter(p=>byId[p.position_id]);
  renderTradeMonitor(tradeMonitorPositions,tradeMonitorSource,tradeMonitorUnavailable);
 }catch(e){
  // A transient chart-cache read must not affect paper positions or entry logic.
 }
}


function barRows(rows,labelKey,valueKey,formatFn){
 if(!rows.length)return '<p class="muted">No realized data yet.</p>';
 const max=Math.max(1,...rows.map(x=>Math.abs(Number(x[valueKey]||0))));
 return rows.map(x=>{const v=Number(x[valueKey]||0),w=Math.max(2,Math.abs(v)/max*100);
  return '<div class="analytics-bar-row"><div class="analytics-bar-label"><span>'+esc(x[labelKey])+'</span><b>'+formatFn(v)+'</b></div><div class="analytics-bar-track"><i class="'+(v<0?'bar-negative':'bar-positive')+'" style="width:'+w+'%"></i></div></div>';
 }).join('');
}
function renderAnalytics(d){
 const o=d.outcomes||{},n=Number(d.trade_count||0),at=Number(d.attributed_trade_count||0);
 const empty=document.querySelector('#analytics-empty-state'),detail=document.querySelector('#analytics-detail-grid');
 if(empty)empty.hidden=n>0;if(detail)detail.hidden=n===0;
 const lower=document.querySelector('.analytics-lower-grid');if(lower)lower.hidden=n===0;
 const strategyTable=document.querySelector('#analytics .analytics-trades');if(strategyTable)strategyTable.hidden=n===0;
 const analyticsHeading=document.querySelector('#analytics h3');if(analyticsHeading)analyticsHeading.hidden=n===0;
 $('#analytics-notice').textContent=n+' strategy trades · '+Number(d.excluded_trade_count||0)+' manual/test/legacy trades excluded from strategy metrics (retained in audit). Module comparisons are descriptive, not causal.';
 $('#analytics-kpis').innerHTML=[
  ['Closed trades',n],['Attributed trades',at],['Realized net P&L',money(d.realized_net_pnl)],['Expectancy / trade',money(d.expectancy_per_trade)],
  ['Profit factor',d.profit_factor===null?'—':d.profit_factor],['Average win',money(d.average_win)],['Average loss',money(d.average_loss)],
  ['Wins',o.wins||0],['Losses',o.losses||0],['Breakeven',o.breakeven||0]
 ].map(x=>'<div class="analytics-kpi"><span>'+x[0]+'</span><b>'+x[1]+'</b></div>').join('');
 const total=Math.max(1,n),wins=Number(o.wins||0),losses=Number(o.losses||0),be=Number(o.breakeven||0);
 const wp=wins/total*100,lp=losses/total*100,bp=be/total*100;
 $('#outcome-chart').innerHTML='<div class="donut-layout"><div class="donut" style="background:conic-gradient(#45c69a 0 '+wp+'%,#ed7882 '+wp+'% '+(wp+lp)+'%,#d8ad69 '+(wp+lp)+'% 100%)"><div><b>'+n+'</b><span>trades</span></div></div><div class="donut-legend"><div><i class="legend-win"></i>Wins <b>'+wins+' · '+fmt(wp)+'%</b></div><div><i class="legend-loss"></i>Losses <b>'+losses+' · '+fmt(lp)+'%</b></div><div><i class="legend-be"></i>Breakeven <b>'+be+' · '+fmt(bp)+'%</b></div></div></div>';
 const modules=d.modules||[];
 $('#module-chart').innerHTML=modules.length?modules.map(m=>'<div class="module-compare"><div><b>'+esc(m.module.replaceAll('_',' '))+'</b><span>n='+m.samples+'</span></div><div class="compare-line"><label>Winner avg</label><div class="analytics-bar-track"><i class="bar-positive" style="width:'+Math.max(0,Math.min(100,Number(m.average_score_winners||0)))+'%"></i></div><b>'+ (m.average_score_winners===null?'—':fmt(m.average_score_winners))+'</b></div><div class="compare-line"><label>Loser avg</label><div class="analytics-bar-track"><i class="bar-negative" style="width:'+Math.max(0,Math.min(100,Number(m.average_score_losers||0)))+'%"></i></div><b>'+(m.average_score_losers===null?'—':fmt(m.average_score_losers))+'</b></div></div>').join(''):'<p class="muted">No attributed strategy trades yet. Module analysis begins when strategy trades are closed.</p>';
 $('#module-table').innerHTML=modules.length?'<table><thead><tr><th>MODULE</th><th>AVG SCORE</th><th>WIN RATE</th><th>SAMPLE</th></tr></thead><tbody>'+modules.map(m=>'<tr><td>'+esc(m.module)+'</td><td>'+fmt(m.average_score)+'</td><td>'+(m.win_rate===null?'—':fmt(m.win_rate)+'%')+'</td><td>'+m.samples+'</td></tr>').join('')+'</tbody></table>':'<p class="muted">No module-attributed outcomes yet.</p>';
 $('#exit-chart').innerHTML=barRows(d.by_exit_reason||[],'name','net_pnl',money);
 $('#symbol-chart').innerHTML=barRows(d.by_symbol||[],'name','net_pnl',money);
 $('#direction-chart').innerHTML=barRows(d.by_direction||[],'name','net_pnl',money);
 const trades=d.trades||[];
 const successful=trades.filter(t=>t.outcome==='WIN'&&Object.keys(t.module_scores||{}).length);
 const failed=trades.filter(t=>t.outcome==='LOSS'&&Object.keys(t.module_scores||{}).length);
 const avg=(arr,k)=>{const vals=arr.map(t=>Number((t.module_scores||{})[k])).filter(Number.isFinite);return vals.length?vals.reduce((a,b)=>a+b,0)/vals.length:null};
 const keys=[...new Set(trades.flatMap(t=>Object.keys(t.module_scores||{})))];
 const explanation=keys.map(k=>{const w=avg(successful,k),l=avg(failed,k);return '<div class="explain-row"><b>'+esc(k.replaceAll('_',' '))+'</b><span>Winner avg: '+(w===null?'—':fmt(w))+'</span><span>Loser avg: '+(l===null?'—':fmt(l))+'</span><em>'+(w!==null&&l!==null?(w>l?'Higher in winners':'Higher in losers'):'Insufficient comparison')+'</em></div>'}).join('');
 $('#trade-explain').innerHTML=explanation||'<p class="muted">No strategy-attributed closed trades yet. Manual and older trades do not contain module evidence. New strategy entries will store module scores and indicators.</p>';
 const decisions=d.scan_decisions||[];
 $('#scan-decisions').innerHTML=decisions.length?decisions.slice(-20).reverse().map(x=>'<div class="decision-row"><b>'+esc(x.symbol||'—')+'</b><span>'+esc(x.status||'—')+(x.score?' · '+fmt(x.score)+' pts':'')+'</span><small>'+esc(x.reason||'NO_REASON_RECORDED')+(Object.keys(x.module_scores||{}).length?' · Module evidence: '+Object.entries(x.module_scores).map(([k,v])=>k+' '+fmt(v)).join(', '):'')+'</small></div>').join(''):'<p class="muted">No persisted scanner decisions yet. Run a manual strategy scan to populate this section.</p>';
 $('#analytics-trades-body').innerHTML=trades.length?trades.slice().reverse().map(t=>'<tr><td>'+esc(t.position_id)+'</td><td>'+esc(t.symbol)+'</td><td>'+esc(t.side)+'</td><td><span class="'+(t.outcome==='WIN'?'positive':t.outcome==='LOSS'?'negative':'')+'">'+esc(t.outcome)+'</span></td><td class="'+(t.net_pnl>=0?'positive':'negative')+'">'+money(t.net_pnl)+'</td><td>'+esc(t.exit_reason)+'</td><td>'+(t.score===null?'—':fmt(t.score))+'</td><td>'+Object.keys(t.module_scores||{}).length+' modules</td></tr>').join(''):'<tr><td colspan="8">No strategy-attributed closed trades recorded yet.</td></tr>';
 const excluded=d.excluded_trades||[];
 $('#excluded-trades-body').innerHTML=excluded.length?excluded.slice().reverse().map(t=>'<tr><td>'+esc(t.position_id)+'</td><td>'+esc(t.symbol)+'</td><td>'+esc(t.side)+'</td><td>'+esc(t.trade_class||'MANUAL / LEGACY')+'</td><td>'+esc(t.closed_at||'—')+'</td><td><span class="'+(t.outcome==='WIN'?'positive':t.outcome==='LOSS'?'negative':'')+'">'+esc(t.outcome)+'</span></td><td class="'+(t.net_pnl>=0?'positive':'negative')+'">'+money(t.net_pnl)+'</td><td>'+esc(t.exit_reason)+'</td></tr>').join(''):'<tr><td colspan="8">No excluded closed trades. All closed ledger records remain available in the audit export.</td></tr>';
}
async function loadAnalytics(){try{renderAnalytics(await api('/analytics'))}catch(e){$('#analytics-notice').textContent='Analytics unavailable: '+e.message}}


function renderHealth(h){
 const labels={status:'Application status',worker_status:'Background workers'};
 const rows=[];
 for(const [key,value] of Object.entries(h||{})){
  if(['clock_sync_status','risk_model_status','release_status'].includes(key)||value===null||value===undefined||typeof value==='object')continue;
  const label=labels[key]||key.replaceAll('_',' ').replace(/\\b\\w/g,c=>c.toUpperCase());
  rows.push('<div class="health-item"><span>'+esc(label)+'</span><b>'+esc(value)+'</b></div>');
 }
 $('#health-detail').innerHTML=rows.join('')||'<p class="muted">Worker health details are not available.</p>';
}
async function loadExperiments(){const xs=await api('/experiments');$('#experiments').innerHTML=xs.map(x=>'<div class="experiment"><b>'+esc(x.experiment_id)+'</b> · '+esc(x.status)+'<br>'+esc(x.hypothesis)+'</div>').join('')||'<p class="muted">No research proposals registered.</p>'}
async function loadGates(){const r=await api('/release-gates');$('#gates').innerHTML=r.gates.map(g=>'<div class="gate"><span>'+esc(String(g.gate).padStart(2,'0'))+' · '+esc(g.name)+'</span><b>'+esc(g.status)+'</b></div>').join('')}
function updateTerminalState(state,detail){
 const host=$('#snapshot-state'),stamp=$('#snapshot-time'),session=$('#session-label');
 if(host){host.textContent=detail||state;host.dataset.state=state.toLowerCase().replaceAll(' ','-');}
 if(stamp)stamp.textContent='UPDATED '+new Date().toLocaleTimeString('en-IN',{hour:'2-digit',minute:'2-digit',second:'2-digit'});
 if(session){
  const parts=new Intl.DateTimeFormat('en-IN',{timeZone:'Asia/Kolkata',weekday:'short',hour:'2-digit',minute:'2-digit',hour12:false}).formatToParts(new Date());
  const p=Object.fromEntries(parts.map(x=>[x.type,x.value]));
  const mins=Number(p.hour)*60+Number(p.minute),open=!['Sat','Sun'].includes(p.weekday)&&mins>=555&&mins<930;
  session.textContent=open?'NSE SESSION · OPEN':'NSE SESSION · CLOSED';
  session.dataset.state=open?'open':'closed';
 }
}
function setPanelMessage(selector,message,tone='neutral'){
 const el=$(selector);if(!el)return;
 el.dataset.state=tone;
 if(selector==='#quotes')el.innerHTML='<tr data-market-row="true"><td colspan="7">'+esc(message)+'</td></tr>';
 else el.innerHTML='<div class="terminal-empty '+tone+'">'+esc(message)+'</div>';
}
function renderMarketWatch(d){
 const rows=Array.isArray(d?.quotes)?d.quotes:[];
 const host=$('#quotes');
 if(!host)return;
 // Keep the live header and row schema in sync even when a browser has cached
 // an older static HTML document.
 const header=host.closest('table')?.querySelector('thead tr');
 if(header)header.innerHTML='<th>INSTRUMENT</th><th>LTP</th><th>BID</th><th>ASK</th><th>SPREAD %</th><th>RESEARCH SCORE</th><th>QUOTE QUALITY / ENTRY</th>';
 host.innerHTML=rows.map(q=>{
  const valid=!!q.quote_valid;
  const entry=!!q.entry_eligible;
  const depth=q.depth_status|| (q.depth_valid?'VALID':'NOT_CHECKED');
  const reasons=[...(q.quality_reasons||[]),...(q.entry_rejection_reasons||[])].filter((v,i,a)=>a.indexOf(v)===i);
  const age=q.quote_age_seconds==null?'last-trade age unavailable':fmt(q.quote_age_seconds)+'s since last trade';
  const responseAge=q.snapshot_age_seconds==null?'response age unavailable':(Number(q.snapshot_age_seconds)<0.01?'<0.01s response age':fmt(q.snapshot_age_seconds)+'s response age');
  const quoteLabel=valid?'QUOTE VALID':(q.bid!=null&&q.ask!=null?'UNVERIFIED · LTT REQUIRED':'QUOTE INCOMPLETE');
  const depthLabel=depth==='NOT_CHECKED'?'DEPTH NOT CHECKED':depth==='VALID'?'L2 DEPTH VALID':depth==='STALE'?'DEPTH STALE':'DEPTH UNAVAILABLE';
  const quality=(valid?'':'red');
  const ltp=q.lp??q.ltp??q.last_price??null;
  return '<tr data-market-row="true"><td><b>'+esc(q.symbol||'—')+'</b><small>'+esc(q.fyers_symbol||'')+'</small></td><td>'+quoteValue(ltp)+'</td><td>'+quoteValue(q.bid)+'</td><td>'+quoteValue(q.ask)+'</td><td>'+(q.bid==null||q.ask==null||q.spread_pct==null||!Number.isFinite(Number(q.spread_pct))?'—':fmt(q.spread_pct)+'%')+'</td><td>'+(q.score==null?'Awaiting validated inputs':esc(q.score))+'</td><td title="'+esc(reasons.join(', ')||'Quote checks passed')+'"><span class="status-chip '+quality+'">'+quoteLabel+'</span> <span class="status-chip amber">'+depthLabel+'</span> <span class="status-chip amber">'+(entry?'ENTRY QUALITY OK':'ENTRY BLOCKED')+'</span><small>'+esc(age)+' · '+esc(responseAge)+' · '+(q.last_trade_timestamp?'FYERS depth last-trade time independently checked':'LTP is informational; trade time is not verified')+(reasons.length?' · '+esc(reasons.join(', ')):'')+(q.depth_error?' · DEPTH ERROR: '+esc(q.depth_error):'')+'</small></td></tr>';
 }).join('')||'<tr data-market-row="true"><td colspan="7">No FYERS quote rows returned. Check the FYERS connection and Market Data permission; no demo prices are substituted.</td></tr>';
 const dq=d.data_quality||{};
 const source=dq.source||'FYERS';
 const badges=document.querySelectorAll('#markets .section-heading .status-chip');
 if(badges[0]){badges[0].textContent=source+' · READ-ONLY';badges[0].className='status-chip '+(dq.status==='OK'?'':'amber')}
 const quality=$('#market-quality');
 if(quality){quality.textContent=rows.length?(dq.valid_two_sided_quotes??0)+' / '+(dq.symbols_expected??rows.length)+' VALID':'UNAVAILABLE';quality.className=dq.status==='OK'?'positive':'negative'}
 const detail=quality?.parentElement?.querySelector('small');
 if(detail)detail.textContent=(dq.depth_checked_symbols??0)+' depth checked · '+(dq.depth_valid_symbols??0)+' fresh · '+(dq.depth_stale_symbols??0)+' stale · '+(dq.depth_unavailable_symbols??0)+' unavailable · '+(dq.depth_pending_symbols??0)+' pending · entries blocked';
 const summary=document.querySelectorAll('.market-summary');
 if(summary[0]){
  const cells=summary[0].querySelectorAll('div');
  if(cells[1]){const b=cells[1].querySelector('b'),s=cells[1].querySelector('small');if(b)b.textContent=source;if(s)s.textContent='FYERS Quotes API · read-only'}
  if(cells[2]){const b=cells[2].querySelector('b'),s=cells[2].querySelector('small');if(b)b.textContent=dq.status||'DEGRADED';if(s)s.textContent=(dq.valid_two_sided_quotes??0)+'/'+(dq.symbols_expected??rows.length)+' validated · '+'L2 '+(dq.depth_valid_symbols??0)+' fresh / '+(dq.depth_stale_symbols??0)+' stale / '+(dq.depth_unavailable_symbols??0)+' unavailable / '+(dq.depth_pending_symbols??0)+' pending · entries blocked'}
 }

}
async function load(dashboardData=null){
 updateTerminalState('loading','Refreshing market and account data…');
 try{
  const d=dashboardData||await fetchDashboardSnapshot({force:true});
  // Render Market Watch before secondary dashboard panels so a non-critical
  // analytics/health widget cannot prevent the quote table from appearing.
  renderMarketWatch(d);
  const quoteSummary=$('#fyers-quote-summary');if(quoteSummary){const q=d.data_quality||{};quoteSummary.innerHTML='<span>Market data</span><b>'+esc(q.status||'CHECKING')+'</b><small>'+esc((q.valid_two_sided_quotes??0)+' of '+(q.symbols_expected??0)+' quotes validated')+'</small>';}
  renderPerformance(d.performance);
  renderPositions(d.positions||[]);
  renderHealth(d.health);
  const journal=d.journal||{};
  $('#journal').textContent=journal.valid===true?'VALID':journal.valid===false?'INVALID':'UNAVAILABLE';
  $('#journal').className=journal.valid===true?'positive':'negative';
  $('#journal-count').textContent=journal.checked==null?'Verification details unavailable':journal.checked+' events checked';
  const regime=d.regime||{};
  $('#regime').textContent=regime.regime||'UNKNOWN';
  $('#regime-reason').textContent=regime.reason||'Market regime is not currently available.';
  await Promise.all([loadGates(),loadAnalytics()]);
  updateTerminalState('ready','Dashboard data received · FYERS values remain subject to freshness checks');
 }catch(e){
  updateTerminalState('error','Dashboard refresh failed · '+(e.message||'Request failed'));
  const message='Dashboard refresh failed: '+esc(e.message||'Request failed');
  const host=$('#quotes');
  if(host&&!dashboardSnapshotCache)host.innerHTML='<tr data-market-row="true"><td colspan="7">'+message+'</td></tr>';
  const riskHost=$('#risk-posture');if(riskHost&&!dashboardSnapshotCache)riskHost.innerHTML='<p class="muted">'+message+'</p>';
  $('#gold-alerts').innerHTML='<div class="dashboard-alert warning"><b>WARNING</b><span>Core dashboard data could not be loaded</span><small>'+message+'</small></div>';
  toast('Dashboard refresh failed: '+(e.message||'Request failed'));
 }
}

// Strategy experiments were removed from the dashboard; do not bind handlers to absent elements.
$('#kill').onclick=async()=>{if(confirm('Freeze new entries? This action is recorded in the local audit journal.'))try{await api('/kill-switch',{method:'POST'});toast('Entry freeze enabled. Reset is intentionally unavailable.')}catch(e){toast(e.message)}};
async function loadFyers(){
 try{
  const response=await fetch('/api/fyers/status',{cache:'no-store'});
  if(!response.ok)throw Error('HTTP '+response.status);
  const s=await response.json();
  const label=s.connected?'CONNECTED · READ-ONLY':(s.connection_state||'NOT CONNECTED').replaceAll('_',' ');
  const botFyers=document.querySelector('#bot-fyers-state');if(botFyers){botFyers.textContent=label;botFyers.className=s.connected?'positive':'negative';}
  $('#fyers-status').textContent=label+(s.token_expires_at?' · expires '+new Date(s.token_expires_at).toLocaleString():'');
  $('#fyers-status').className=s.connected?'positive':'negative';
  const detail=[s.next_action,s.last_error].filter(Boolean).join(' · ');
  const host=$('#fyers-status');
  if(host)host.title=detail||'FYERS connection status';
  const guidance=$('#fyers-guidance');
  const socket=s.data_socket||{};
  const expected=socket.symbols_expected??0;
  const fresh=socket.fresh_symbols??0;
  const recovery=socket.recovery_required?' · HISTORY RECOVERY REQUIRED':socket.status==='BOOTSTRAPPING'?' · HISTORY BACKFILL IN PROGRESS':'';
  const feedSymbols=Object.entries(socket.symbol_health||{}),equityRows=feedSymbols.filter(([symbol])=>!symbol.endsWith('-INDEX')),indexRows=feedSymbols.filter(([symbol])=>symbol.endsWith('-INDEX'));
  const equityExpected=equityRows.length||Math.max(0,expected-2),equityFresh=equityRows.filter(([,item])=>item.quote_fresh).length,indexFresh=indexRows.filter(([,item])=>item.quote_fresh).length;
  const socketSummary='Data Socket '+equityFresh+'/'+equityExpected+' equities · '+indexFresh+'/'+(indexRows.length||2)+' indices fresh · local candles 1m/5m/15m '+(socket.local_1m_candle_symbols??0)+'/'+(socket.local_5m_candle_symbols??0)+'/'+(socket.local_15m_candle_symbols??0)+recovery;
  if(guidance)guidance.textContent=s.connected?'Authenticated in this server process. '+socketSummary:(s.next_action||'Use Connect FYERS to authorize read-only access.')+(s.last_error?' · '+s.last_error:'');
  const healthHost=$('#fyers-stream-health');
  if(healthHost){
    const rows=Object.entries(socket.symbol_health||{}).map(([symbol,item])=>{
     const frames=item.candles||{},five=frames['5m']||{},fifteen=frames['15m']||{};
     const fresh=!!item.quote_fresh&&!!item.last_trade_fresh,tone=fresh?'good':'warn';
     const details='Quote '+(item.quote_fresh?'fresh':'stale')+' · Trade '+(item.last_trade_fresh?'fresh':'stale')+' · 5m '+(five.completed_candles??0)+' candles · 15m '+(fifteen.completed_candles??0)+' candles';
     return '<div class="fyers-symbol-row" title="'+esc(details)+'"><b>'+esc(symbol)+'</b><span class="'+tone+'">'+(fresh?'Fresh':'Stale')+'</span></div>';
    });
    healthHost.innerHTML=rows.length?rows.join(''):'<p class="muted">No live symbol observations yet.</p>';
   }
   return !!s.connected;
 }catch(e){
  $('#fyers-status').textContent='STATUS UNAVAILABLE · '+e.message;
  $('#fyers-status').className='negative';
  return false;
 }
}


function humanizeStatus(value){const raw=String(value??'').trim();if(!raw)return 'Not reported';const known={INSUFFICIENT_DATA:'Insufficient Data',NOT_APPROVED:'Not Approved',MARKET_CONTEXT_UNAVAILABLE:'Context Unavailable',NOT_EVIDENCED:'Not Evidenced',FAIL_CLOSED:'Fail-Closed',FAIL_CLOSED_MODE:'Fail-Closed',ESTIMATED_FROM_PAPER_LEDGER:'Estimated from Ledger',PAPER_SIMULATOR_ONLY:'Simulation Only'};return known[raw.toUpperCase()]||raw.toLowerCase().split('_').map(w=>w? w[0].toUpperCase()+w.slice(1):w).join(' ')}
function riskBar(label,used,limit,remaining){const u=Number(used),l=Number(limit),r=Number(remaining);if(!Number.isFinite(u)||!Number.isFinite(l)||l<=0||!Number.isFinite(r))return '<div class="risk-visual unavailable"><div><b>'+esc(label)+'</b><span>Unavailable · source data incomplete</span></div></div>';const pct=Math.max(0,Math.min(100,u/l*100)),tone=pct>=80?'danger':pct>=50?'warning':'safe';return '<div class="risk-visual"><div class="risk-visual-head"><b>'+esc(label)+'</b><strong>'+money(r)+' remaining</strong></div><div class="risk-track" role="img" aria-label="'+esc(label)+' '+fmt(pct)+' percent used"><span class="'+tone+'" style="width:'+pct.toFixed(1)+'%"></span></div><div class="risk-visual-foot"><span>'+money(u)+' used</span><span>'+money(l)+' limit · '+fmt(pct)+'%</span></div></div>'}
function statusTone(value){const s=String(value??'').toUpperCase();if(['VALID','OK','CONNECTED','HEALTHY','ON','PASS','PAPER_SIMULATOR_ONLY'].includes(s))return 'good';if(['INVALID','ERROR','FAILED','OFFLINE'].includes(s))return 'bad';return 'warn'}
function renderGoldSnapshot(g,d,gatesData){
 const h=d.health||{},dq=d.data_quality||{},j=d.journal||{},risk=g.risk||{};
 const cards=[
  ['FYERS data',dq.source==='FYERS'&&dq.status==='OK'?'HEALTHY':dq.source==='DISCONNECTED'?'DISCONNECTED':'DEGRADED',(dq.valid_two_sided_quotes??0)+' / '+(dq.symbols_expected??0)+' valid quotes'],
  ['Clock',h.clock_sync_status==='VALID'?'VALID':(h.clock_sync_status||'NOT VERIFIED'),'Local offset '+(h.clock_health?.max_absolute_offset_ms==null?'—':Number(h.clock_health.max_absolute_offset_ms).toFixed(1)+' ms')+' · NTP skew '+(h.clock_health?.inter_source_skew_ms==null?'—':Number(h.clock_health.inter_source_skew_ms).toFixed(1)+' ms')],
  ['Journal',j.valid?'VALID':'INVALID',(j.checked??0)+' events checked'],
  ['Entry control',g.kill_switch==='ON'?'FROZEN':'DISABLED','Simulated execution · live orders disabled']
 ];
 $('#gold-status').innerHTML=cards.map(c=>'<div class="gold-status-card"><span>'+esc(c[0])+'</span><b class="'+statusTone(c[1])+'">'+esc(humanizeStatus(c[1]))+'</b><small>'+esc(c[2])+'</small></div>').join('');
 const equityHost=$('#equity-sparkline');
 if(equityHost){
  const closed=(g.closed_positions||[]).filter(p=>Number.isFinite(Number(p.net_pnl))).slice().sort((x,y)=>String(x.closed_at||'').localeCompare(String(y.closed_at||'')));
  const points=[5000];let equity=5000;closed.forEach(p=>{equity+=Number(p.net_pnl);points.push(equity)});if(points.length===1)points.push(5000);
  const min=Math.min(...points),max=Math.max(...points),span=Math.max(max-min,1),w=240,h=38;
  const coords=points.map((v,i)=>(i/(Math.max(points.length-1,1))*w).toFixed(1)+','+(h-5-(v-min)/span*(h-10)).toFixed(1)).join(' ');
  equityHost.innerHTML='<svg viewBox="0 0 240 38" role="img" aria-label="Account equity from '+points.length+' ledger observations"><polyline points="'+coords+'" fill="none" stroke="#65b8ff" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"/></svg><span>'+closed.length+' closed ledger trades</span>';
 }
 const topFyers=$('#top-fyers'),topClock=$('#top-clock');
 if(topFyers){topFyers.textContent='FYERS · '+humanizeStatus(cards[0][1]);topFyers.className='top-status-pill '+(cards[0][1]==='HEALTHY'?'safe':cards[0][1]==='DISCONNECTED'?'danger':'warning');topFyers.title='Raw data status: '+cards[0][1]+' · '+cards[0][2]}
 if(topClock){topClock.textContent='CLOCK · '+humanizeStatus(h.clock_sync_status||'NOT VERIFIED')+(h.clock_health?.max_absolute_offset_ms==null?'':' · LOCAL OFFSET '+Number(h.clock_health.max_absolute_offset_ms).toFixed(1)+' ms');topClock.className='top-status-pill '+(h.clock_sync_status==='VALID'?'safe':'warning');topClock.title='Raw clock status: '+(h.clock_sync_status||'NOT VERIFIED')+' · '+cards[1][2]}
 const metrics=[
  ['Open stop risk',money(risk.active_stop_risk)],
  ['Losing trades today',risk.losing_trades_today??'UNKNOWN']
 ];
 const trustedRisk=risk.risk_data_status!=='INSUFFICIENT_DATA';
 const riskVisuals=trustedRisk
  ?riskBar('Global risk budget',risk.active_stop_risk,risk.global_active_risk_limit,risk.global_risk_remaining)+riskBar('Daily loss budget',Math.max(0,-Number(risk.daily_realized_pnl)),risk.daily_loss_limit,risk.daily_loss_remaining)
  :'<div class="risk-data-warning">Risk utilization visuals unavailable: '+esc((risk.risk_data_issues||[]).join(', ')||'ledger risk evidence is incomplete')+'</div>';
 $('#risk-posture').innerHTML=riskVisuals+metrics.map(x=>'<div class="risk-line"><span>'+esc(x[0])+'</span><b>'+esc(String(x[1]))+'</b></div>').join('')+
  '<p class="chart-footnote"><span class="info-tip" tabindex="0" aria-label="Risk budget methodology" data-tip="Risk budgets are estimates from the local execution ledger and configured limits. Missing or incomplete values are never displayed as zero and are not broker margin.">i</span> Ledger-estimated risk budgets</p>';
 const alerts=[];
 if(dq.status!=='OK')alerts.push(['WARNING','FYERS market data is not healthy',dq.reason||'Quotes are missing, stale or invalid.']);
 if(h.clock_sync_status!=='VALID'){const clock=h.clock_health||{},sources=Object.keys(clock.sources||{}),errors=Object.keys(clock.errors||{});let detail;if(sources.length<2&&errors.length)detail=(sources.length?'Secondary NTP source unreachable: ':'NTP sources unreachable: ')+errors.join(', ');else if(clock.reason==='NTP_SOURCES_DISAGREE')detail='NTP sources disagree by '+Number(clock.inter_source_skew_ms||0).toFixed(1)+' ms.';else if(clock.reason==='NTP_MEASUREMENT_UNCERTAINTY_EXCEEDS_50MS')detail='NTP measurement uncertainty exceeds the 50 ms verification limit.';else if(clock.reason==='NTP_OFFSET_EXCEEDS_50MS')detail='Measured local clock offset exceeds the 50 ms limit.';else detail='Clock verification is incomplete; secondary-source evidence is unavailable.';alerts.push(['WARNING','Clock synchronization degraded',detail]);}
 if(!j.valid)alerts.push(['CRITICAL','Journal integrity check failed','Do not treat the audit history as verified.']);
 if(g.kill_switch==='ON')alerts.push(['WARNING','New entries are frozen','The kill switch is active.']);

 if(gatesData?.status!=='APPROVED')alerts.push(['INFO','Release is not approved','The application remains in restricted simulation mode.']);
 $('#gold-alerts').innerHTML=alerts.length?alerts.map(a=>'<div class="dashboard-alert '+a[0].toLowerCase()+'"><b>'+esc(a[0])+'</b><span>'+esc(a[1])+'</span><small>'+esc(a[2])+'</small></div>').join(''):'<div class="dashboard-clear">No current attention items from the available checks.</div>';
}
async function loadGoldDashboard(){
 try{
  const [g,d,gd]=await Promise.all([api('/dashboard/gold'),fetchDashboardSnapshot(),api('/release-gates')]);
  renderGoldSnapshot(g,d,gd);
 }catch(e){
  const message='Dashboard data unavailable: '+esc(e.message||'Request failed');
  $('#gold-status').innerHTML='<div class="gold-status-card"><span>Dashboard services</span><b class="bad">UNAVAILABLE</b><small>'+message+'</small></div>';
  $('#risk-posture').innerHTML='<p class="muted">'+message+'</p>';
  $('#gold-alerts').innerHTML='<div class="dashboard-alert warning"><b>WARNING</b><span>Dashboard snapshot could not be loaded</span><small>'+message+'</small></div>';
 }
}



function renderAutomaticResearch(r){
 const host=$('#opportunity-rows'),summary=$('#opportunity-summary');
 if(!host||!summary)return;
 const signals=(r.last_signals||[]).slice().sort((a,b)=>(Number(b.score)||0)-(Number(a.score)||0));
 const status=r.last_status||'WAITING_FOR_MARKET_SESSION';
 const botState=document.querySelector('#bot-strategy-state');if(botState)botState.textContent=humanizeStatus(status);
 const stamp=r.last_scan_at?'Last scan: '+new Date(r.last_scan_at).toLocaleString('en-IN'):'No completed scan yet';
 const next=r.next_scan_at?' · Next scan target: '+new Date(Number(r.next_scan_at)*1000).toLocaleTimeString('en-IN'):'';
 const blockers=(r.last_paper_rejection_reasons||[]).slice(0,3).map(x=>(x.symbol||'')+': '+(x.reason||'ENTRY_REJECTED')).join(' | ');
 const cycle=r.last_scan_cycle_id?' · Cycle: '+r.last_scan_cycle_id.slice(0,8):'';
 const duration=Number.isFinite(Number(r.last_scan_duration_seconds))?' · Duration: '+fmt(r.last_scan_duration_seconds)+'s':'';
 const audit=' · Journal audit: '+(r.last_scan_audit_status||'NOT_RUN');
 const feed=r.last_market_data_audit||{};
 const feedStatus=' · Socket feed: '+(r.last_market_data_audit_status||'NOT_RUN')+' ('+(feed.fresh_quotes??0)+'/'+(feed.expected_symbols??0)+' fresh)';
 const cadence=r.last_scan_cadence_audit||{};
 const missed=' · Missed scan cycles: '+(r.last_missed_scan_cycles??0);
 const budget=r.last_fyers_rest_budget||{};
 const rest=' · FYERS REST: '+(budget.status||'NOT_REPORTED')+' ('+(budget.requests_last_minute??'—')+'/'+(budget.max_requests_per_minute??'—')+' per min)';
 summary.innerHTML=[['Scanner',humanizeStatus(status)],['Cycle',(Number(r.last_scan_duration_seconds)||0).toFixed(2)+'s'],['Universe',(r.last_universe_ranked??0)+'/'+(r.last_universe_requested??0)],['Signals',signals.length],['Entry Auth','NO'],['Journal',humanizeStatus(r.last_scan_audit_status||'NOT_RUN')]].map(x=>'<span>'+esc(x[0])+' <b>'+esc(String(x[1]))+'</b></span>').join('')+'<small class="scanner-detail" title="'+esc([stamp,next,cycle,audit,feedStatus,missed,rest,blockers].filter(Boolean).join(' · '))+'">'+esc([stamp,'Regime: '+(r.last_market_regime||'NOT AVAILABLE'),'Rejected: '+(r.last_paper_entries_rejected??0)].join(' · '))+'</small>';
 host.innerHTML=signals.length?signals.map(x=>{const evidence=Object.entries(x.module_scores||{}).map(([k,v])=>k+': '+fmt(v)).join(' · ');return '<tr><td><b>'+esc(x.symbol||'—')+'</b></td><td><span class="status-chip">SIGNAL</span></td><td>'+esc(x.side||'—')+'</td><td>'+(x.score===undefined?'—':fmt(x.score))+'</td><td>'+esc(x.reason||evidence||'Strategy validation passed')+'</td></tr>'}).join(''):'<tr><td colspan="5">No validated opportunities in the latest automatic scan. '+esc(r.last_reason||'Waiting for an eligible NSE session and healthy FYERS data.')+'</td></tr>';
}
let researchStatusInFlight=false;
async function loadAutomaticResearchStatus(){
 if(researchStatusInFlight)return;
 researchStatusInFlight=true;
 try{renderAutomaticResearch(await api('/strategy/scan/research/status'))}
 catch(e){$('#opportunity-summary').textContent='Automatic scanner status unavailable: '+e.message}
 finally{researchStatusInFlight=false}
}

function initWorkspaceTabs(){
 const overview=document.querySelector('#overview'),safeguards=overview?.querySelector('.dashboard-block');
 const riskGrid=overview?.querySelector('.dashboard-main-grid'),operations=document.querySelector('#operations');
 if(safeguards){safeguards.classList.add('safeguards-panel');if(riskGrid)safeguards.appendChild(riskGrid);if(operations)safeguards.appendChild(operations);}
 const tabs=[...document.querySelectorAll('.workspace-tab')];
 const sidebarLinks=[...document.querySelectorAll('.sidebar nav a')];
 const groups={live:['#overview','#live-monitor','#markets','.opportunity-card','#portfolio'],analytics:['#analytics'],ops:['#overview','#portfolio','#operations','#release','#audit','footer']};
 const apply=key=>{
  document.body.dataset.workspace=key;
  tabs.forEach(t=>{const active=t.dataset.tab===key;t.classList.toggle('active',active);t.setAttribute('aria-selected',String(active));});
  document.querySelectorAll('main>.section,main>.dashboard-block,main>footer').forEach(el=>{
   const id=el.id?'#'+el.id:el.classList.contains('opportunity-card')?'.opportunity-card':el.tagName==='FOOTER'?'footer':null;
   if(id)el.hidden=!(groups[key]||[]).includes(id);
  });
  const kpis=document.querySelector('#overview .dashboard-kpis'),heading=document.querySelector('#overview>.section-heading');
  if(kpis)kpis.hidden=key==='ops';if(heading)heading.hidden=key==='ops';
  const opsDetails=document.querySelector('#overview #operations');if(opsDetails)opsDetails.hidden=key!=='ops';
  const portfolioCards=document.querySelectorAll('#portfolio>article');
  if(portfolioCards[0])portfolioCards[0].hidden=key==='ops';
  if(portfolioCards[1])portfolioCards[1].hidden=key==='live';
 };
 const sectionWorkspace={overview:'live',markets:'live',portfolio:'live','live-monitor':'live',analytics:'analytics',operations:'ops',release:'ops',audit:'ops'};
 tabs.forEach(t=>t.addEventListener('click',()=>apply(t.dataset.tab)));
 sidebarLinks.forEach(link=>link.addEventListener('click',event=>{
  const targetId=(link.getAttribute('href')||'').slice(1);
  if(!targetId)return;
  const key=sectionWorkspace[targetId]||'live';
  apply(key);
  const target=document.getElementById(targetId);
  if(target){event.preventDefault();requestAnimationFrame(()=>target.scrollIntoView({behavior:'smooth',block:'start'}));}
  sidebarLinks.forEach(item=>item.classList.toggle('active',item===link));
 }));
 apply('live');
 sidebarLinks[0]?.classList.add('active');
}
initWorkspaceTabs();
const refreshButton=$('#refresh-dashboard');
if(refreshButton)refreshButton.addEventListener('click',async()=>{
 refreshButton.disabled=true;refreshButton.textContent='Refreshing…';
 dashboardSnapshotCache=null;dashboardSnapshotFetchedAt=0;
 try{const snapshot=await fetchDashboardSnapshot({force:true});await load(snapshot);await loadGoldDashboard();await loadFyers();await loadAutomaticResearchStatus();}
 finally{refreshButton.disabled=false;refreshButton.textContent='Refresh data'}
});
load();loadGoldDashboard();loadFyers();loadTradeMonitor();loadTradeCandles();loadAnalytics();loadAutomaticResearchStatus();
const fyersCallback=new URLSearchParams(window.location.search).get('fyers');
if(fyersCallback==='connected'){
 loadFyers().then(async connected=>{
  if(connected){
   try{const snapshot=await fetchDashboardSnapshot({force:true});await load(snapshot);toast('FYERS connected. Read-only quote pipeline refreshed.');}
   catch(e){toast('FYERS login succeeded, but quote verification failed: '+e.message);}
  }else toast('FYERS callback returned, but the server reports no active connection. Check connection status.');
 });
 window.history.replaceState({},document.title,window.location.pathname+window.location.hash);
}
setInterval(loadFyers,10000);
setInterval(loadTradeMonitor,30000);setInterval(loadTradeCandles,5000);setInterval(loadGoldDashboard,30000);setInterval(loadAnalytics,60000);setInterval(loadAutomaticResearchStatus,15000);
// Refresh the read-only market snapshot and one rotating L2 sample every 60 seconds.
// This reduces FYERS daily API consumption; explicit trade checks remain independent.
let marketWatchRefreshInFlight=false;
async function refreshMarketWatch(){
 if(marketWatchRefreshInFlight)return;
 marketWatchRefreshInFlight=true;
 try{
  const snapshot=await fetchDashboardSnapshot();
  const oldError=$('#quotes')?.querySelector('tr[data-refresh-error]');
  if(oldError)oldError.remove();
  renderMarketWatch(snapshot);
 }catch(e){
  const host=$('#quotes');
  if(host){
   const message='Market refresh delayed: '+e.message;
   const oldError=host.querySelector('tr[data-refresh-error]');
   if(oldError)oldError.querySelector('td').textContent=message;
   else host.insertAdjacentHTML('beforeend','<tr data-refresh-error="true"><td colspan="7">'+esc(message)+'</td></tr>');
  }
 }
 finally{marketWatchRefreshInFlight=false}
}
setInterval(refreshMarketWatch,60000);