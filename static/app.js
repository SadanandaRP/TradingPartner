const $=s=>document.querySelector(s);
const tradeSeries=new Map();
const MAX_CHART_POINTS=60;
const esc=v=>String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
async function api(path,options={}){const r=await fetch('/api'+path,{headers:{'Content-Type':'application/json'},...options});const d=await r.json().catch(()=>({}));if(!r.ok)throw Error(typeof d.detail==='string'?d.detail:JSON.stringify(d.detail||d));return d}
function toast(message){const el=$('#toast');el.textContent=message;el.style.display='block';clearTimeout(toast.timer);toast.timer=setTimeout(()=>el.style.display='none',3500)}
function fmt(n){return Number(n||0).toLocaleString('en-IN',{minimumFractionDigits:2,maximumFractionDigits:2})}
function money(n){return '₹'+fmt(n)}
function quoteValue(n){return n===null||n===undefined?'—':fmt(n)}
function setTone(el,n){el.classList.remove('positive','negative');if(Number(n)>0)el.classList.add('positive');else if(Number(n)<0)el.classList.add('negative')}
function renderPerformance(p){if(!p)return;
 $('#paper-balance').textContent=money(p.balance);$('#paper-net').textContent=money(p.net_pnl);setTone($('#paper-net'),p.net_pnl);
 $('#paper-profit').textContent=money(p.total_profit);$('#paper-loss').textContent=money(p.total_loss);
 $('#closed-trades').textContent=p.closed_trades??0;$('#open-trades').textContent=p.open_trades??0;
 $('#paper-winrate').textContent=fmt(p.win_rate)+'%';$('#win-loss').textContent=(p.winning_trades??0)+' / '+(p.losing_trades??0);
 $('#breakeven').textContent=p.breakeven_trades??0;$('#portfolio-balance').textContent=money(p.balance);
}
function renderPositions(ps){const open=ps.filter(p=>p.status==='OPEN');$('#portfolio-open').textContent=open.length;$('#slot-text').textContent=open.length+' / 2 slots';$('#slot-meter').style.width=Math.min(100,open.length/2*100)+'%';
 $('#positions-body').innerHTML=ps.length?ps.map(p=>'<tr><td>'+esc(p.position_id)+'</td><td>'+esc(p.symbol||'—')+'</td><td>'+esc(p.side)+'</td><td>'+esc(p.quantity)+'</td><td>'+fmt(p.entry_price)+'</td><td>'+fmt(p.stop_loss)+'</td><td>'+fmt(p.target_price)+'</td><td><span class="status-chip '+(p.status==='OPEN'?'amber':'')+'">'+esc(p.status)+'</span></td><td>'+(p.status==='OPEN'?'<button class="close" data-id="'+esc(p.position_id)+'">Square off</button>':'—')+'</td></tr>').join(''):'<tr><td colspan="9">No paper positions recorded yet.</td></tr>';
 document.querySelectorAll('.close').forEach(b=>b.onclick=async()=>{try{const r=await api('/paper/positions/'+encodeURIComponent(b.dataset.id)+'/close',{method:'POST'});toast('Paper position closed. Net P&L '+money(r.net_pnl));await load()}catch(e){toast(e.message)}})
}

function renderTradeMonitor(items,source='FYERS',unavailable=[]){
 const host=$('#trade-charts'),summary=$('#trade-monitor-summary');
 const totalNet=items.reduce((s,p)=>s+Number(p.unrealized_net_pnl||0),0);
 const totalCosts=items.reduce((s,p)=>s+Number(p.estimated_exit_costs||0),0);
 summary.innerHTML='<div><span>Open trades</span><b>'+items.length+'</b></div><div><span>Unrealized net PnL</span><b class="'+(totalNet>=0?'positive':'negative')+'">'+money(totalNet)+'</b></div><div><span>Estimated exit costs</span><b>'+money(totalCosts)+'</b></div><div><span>Feed</span><b>'+esc(source)+'</b></div>';
 $('#monitor-source').textContent=source==='FYERS'?'FYERS · READ-ONLY':source+' · NO LIVE FEED';
 $('#monitor-updated').textContent='Updated '+new Date().toLocaleTimeString('en-IN');
 if(!items.length){host.innerHTML='<div class="empty-monitor">No open paper trades. Record a paper trade to see its price chart here.</div>';return}
 host.innerHTML=items.map(p=>{
  const points=tradeSeries.get(p.position_id)||[];
  const vals=[Number(p.entry_price),Number(p.stop_loss),Number(p.target_price),...points.map(x=>x.price)];
  const min=Math.min(...vals),max=Math.max(...vals),range=Math.max(max-min,Number(p.entry_price)*0.002,0.05);
  const lo=min-range*.12,hi=max+range*.12;
  const x=i=>points.length<2?50:40+i/(points.length-1)*560;
  const y=v=>12+(hi-v)/(hi-lo)*126;
  const poly=points.map((pt,i)=>x(i)+','+y(pt.price)).join(' ');
  const line=(v,cls,label)=>'<line x1="40" x2="600" y1="'+y(v)+'" y2="'+y(v)+'" class="'+cls+'"/><text x="596" y="'+(y(v)-4)+'" text-anchor="end" class="chart-label">'+label+' '+fmt(v)+'</text>';
  const progress=Number(p.target_progress_pct||0);
  return '<article class="trade-chart-card"><div class="trade-card-head"><div><b>'+esc(p.symbol)+' · '+esc(p.side)+'</b><small>'+esc(p.position_id)+'</small></div><span class="status-chip amber">OPEN · PAPER</span></div>'+
   '<div class="trade-live-values"><div><span>Current mark</span><b>'+money(p.current_price)+'</b></div><div><span>Unrealized net PnL*</span><b class="'+(p.unrealized_net_pnl>=0?'positive':'negative')+'">'+money(p.unrealized_net_pnl)+'</b></div><div><span>Gross P&L</span><b>'+money(p.unrealized_gross_pnl)+'</b></div></div>'+
   '<div class="chart-wrap"><svg viewBox="0 0 620 150" role="img" aria-label="Price chart for '+esc(p.symbol)+'"><line x1="40" x2="600" y1="138" y2="138" class="chart-axis"/>'+line(Number(p.entry_price),'entry-line','ENTRY')+line(Number(p.stop_loss),'stop-line','STOP')+line(Number(p.target_price),'target-line','TARGET')+(points.length>1?'<polyline points="'+poly+'" class="price-line"/>':'<text x="320" y="75" text-anchor="middle" class="chart-empty">Collecting price samples…</text>')+(points.length?'<circle cx="'+x(points.length-1)+'" cy="'+y(points[points.length-1].price)+'" r="4" class="price-dot"/>':'')+'</svg></div>'+
   '<div class="target-progress"><div><span>Target progress (risk-distance basis)</span><b>'+fmt(progress)+'%</b></div><div class="meter"><span style="width:'+Math.max(0,Math.min(100,progress))+'%"></span></div></div>'+
   '<div class="trade-metrics"><div><span>Entry</span><b>'+fmt(p.entry_price)+'</b></div><div><span>Stop loss</span><b>'+fmt(p.stop_loss)+'</b></div><div><span>Target</span><b>'+fmt(p.target_price)+'</b></div><div><span>Est. exit costs*</span><b>'+money(p.estimated_exit_costs)+'</b></div><div><span>Distance to stop</span><b>'+fmt(p.distance_to_stop_pct)+'%</b></div><div><span>Distance to target</span><b>'+fmt(p.distance_to_target_pct)+'%</b></div><div><span>Time open</span><b>'+esc(p.time_open||'—')+'</b></div><div><span>Quote source</span><b>FYERS</b></div></div><p class="chart-footnote">*Illustrative paper P&L and estimated costs. Mark uses '+(p.side==='LONG'?'bid':'ask')+' as the assumed exit side. No broker execution or live order is involved.</p></article>';
 }).join('');
}
async function loadTradeMonitor(){
 try{
  const r=await api('/paper/monitor');
  (r.positions||[]).forEach(p=>{
   const points=tradeSeries.get(p.position_id)||[];
   points.push({time:Date.now(),price:Number(p.current_price)});
   if(points.length>MAX_CHART_POINTS)points.splice(0,points.length-MAX_CHART_POINTS);
   tradeSeries.set(p.position_id,points);
  });
  const active=new Set((r.positions||[]).map(p=>p.position_id));
  for(const id of tradeSeries.keys())if(!active.has(id))tradeSeries.delete(id);
  renderTradeMonitor(r.positions||[],r.source||'FYERS',r.unavailable_positions||[]);
  if((r.unavailable_positions||[]).length)$('#trade-charts').insertAdjacentHTML('afterbegin','<div class="empty-monitor">Some open positions cannot be priced from FYERS: '+esc(r.unavailable_positions.map(x=>x.symbol+' ('+x.reason+')').join('; '))+'</div>');
 }catch(e){$('#trade-charts').innerHTML='<div class="empty-monitor">Trade monitor unavailable: '+esc(e.message)+'</div>'}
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
 $('#module-chart').innerHTML=modules.length?modules.map(m=>'<div class="module-compare"><div><b>'+esc(m.module.replaceAll('_',' '))+'</b><span>n='+m.samples+'</span></div><div class="compare-line"><label>Winner avg</label><div class="analytics-bar-track"><i class="bar-positive" style="width:'+Math.max(0,Math.min(100,Number(m.average_score_winners||0)))+'%"></i></div><b>'+ (m.average_score_winners===null?'—':fmt(m.average_score_winners))+'</b></div><div class="compare-line"><label>Loser avg</label><div class="analytics-bar-track"><i class="bar-negative" style="width:'+Math.max(0,Math.min(100,Number(m.average_score_losers||0)))+'%"></i></div><b>'+(m.average_score_losers===null?'—':fmt(m.average_score_losers))+'</b></div></div>').join(''):'<p class="muted">No attributed strategy trades yet. Module analysis begins when strategy paper trades are closed.</p>';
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
 $('#analytics-trades-body').innerHTML=trades.length?trades.slice().reverse().map(t=>'<tr><td>'+esc(t.position_id)+'</td><td>'+esc(t.symbol)+'</td><td>'+esc(t.side)+'</td><td><span class="'+(t.outcome==='WIN'?'positive':t.outcome==='LOSS'?'negative':'')+'">'+esc(t.outcome)+'</span></td><td class="'+(t.net_pnl>=0?'positive':'negative')+'">'+money(t.net_pnl)+'</td><td>'+esc(t.exit_reason)+'</td><td>'+(t.score===null?'—':fmt(t.score))+'</td><td>'+Object.keys(t.module_scores||{}).length+' modules</td></tr>').join(''):'<tr><td colspan="8">No closed paper trades recorded yet.</td></tr>';
}
async function loadAnalytics(){try{renderAnalytics(await api('/analytics'))}catch(e){$('#analytics-notice').textContent='Analytics unavailable: '+e.message}}
$('#analytics-refresh').onclick=loadAnalytics;

function renderHealth(h){$('#health-detail').innerHTML=Object.entries(h||{}).map(([k,v])=>'<div class="health-item"><span>'+esc(k.replaceAll('_',' '))+'</span><b>'+esc(typeof v==='object'?JSON.stringify(v):v)+'</b></div>').join('')||'<p class="muted">No health data returned.</p>'}
async function loadExperiments(){const xs=await api('/experiments');$('#experiments').innerHTML=xs.map(x=>'<div class="experiment"><b>'+esc(x.experiment_id)+'</b> · '+esc(x.status)+'<br>'+esc(x.hypothesis)+'</div>').join('')||'<p class="muted">No research proposals registered.</p>'}
async function loadGates(){const r=await api('/release-gates');$('#gates').innerHTML=r.gates.map(g=>'<div class="gate"><span>'+esc(String(g.gate).padStart(2,'0'))+' · '+esc(g.name)+'</span><b>'+esc(g.status)+'</b></div>').join('')}
async function load(dashboardData=null){try{const d=dashboardData||await api('/dashboard');$('#fyers-quotes').textContent=JSON.stringify({source:d.data_quality?.source,request_received_at:d.data_quality?.checked_at,items:d.quotes,data_quality:d.data_quality},null,2);renderPerformance(d.performance);renderPositions(d.positions||[]);renderHealth(d.health);$('#journal').textContent=d.journal.valid?'VALID':'INVALID';$('#journal').className=d.journal.valid?'positive':'negative';$('#journal-count').textContent=(d.journal.checked??0)+' events checked';$('#regime').textContent=d.regime.regime;$('#regime-reason').textContent=d.regime.reason||'Rule-based state from the current regime service.';
 $('#quotes').innerHTML=(d.quotes||[]).map(q=>{const ok=!!q.quote_valid,entry=!!q.entry_eligible;const reasons=[...(q.quality_reasons||[]),...(q.entry_rejection_reasons||[])].filter((v,i,a)=>a.indexOf(v)===i);const age=q.quote_age_seconds===null||q.quote_age_seconds===undefined?'last-trade age unavailable':fmt(q.quote_age_seconds)+'s since last trade';const responseAge=q.snapshot_age_seconds===null||q.snapshot_age_seconds===undefined?'response age unavailable':(Number(q.snapshot_age_seconds)<0.01?'<0.01s response age':fmt(q.snapshot_age_seconds)+'s response age');return '<tr><td><b>'+esc(q.symbol)+'</b><small>'+esc(q.fyers_symbol||'')+'</small></td><td>'+quoteValue(q.bid)+'</td><td>'+quoteValue(q.ask)+'</td><td>'+(q.spread_pct===null?'—':esc(q.spread_pct)+'%')+'</td><td>Not calculated</td><td title="'+esc(reasons.join(', ')||'Quote checks passed')+'"><span class="status-chip '+(ok?'':'red')+'">'+(ok?'QUOTE VALID':'INVALID / STALE')+'</span> <span class="status-chip '+(entry?'':'amber')+'">'+(entry?'ENTRY QUALITY OK':'ENTRY BLOCKED')+'</span><small>'+esc(age)+' · '+esc(responseAge)+(reasons.length?' · '+esc(reasons.join(', ')):'')+'</small></td></tr>'}).join('')||'<tr><td colspan="6">No FYERS quotes. Connect FYERS and verify Market Data permission.</td></tr>';
 const dq=d.data_quality||{};const badges=document.querySelectorAll('#markets .section-heading .status-chip');if(badges[0]){badges[0].textContent=dq.source||'FYERS';badges[0].className='status-chip '+(dq.status==='OK'?'':'amber')};const ms=document.querySelectorAll('.market-summary');if(ms[0]){const cells=ms[0].querySelectorAll('div');if(cells[1]){cells[1].querySelector('b').textContent=dq.source||'FYERS';cells[1].querySelector('small').textContent='Read-only quotes from FYERS';}if(cells[2]){cells[2].querySelector('b').textContent=dq.status||'DEGRADED';cells[2].querySelector('small').textContent=(dq.valid_two_sided_quotes??0)+'/'+(dq.symbols_expected??0)+' fresh valid · '+(dq.entry_eligible_symbols??0)+' entry-quality pass · '+(dq.reason||'Awaiting FYERS quote validation');}}
 $('#symbol').innerHTML=(d.quotes||[]).map(q=>'<option value="'+esc(q.symbol)+'">'+esc(q.symbol)+'</option>').join('');
 await Promise.all([loadExperiments(),loadGates(),loadAnalytics()]);}catch(e){toast('Dashboard refresh failed: '+e.message)}}
$('#enter').onclick=async()=>{try{const r=await api('/paper/positions',{method:'POST',body:JSON.stringify({symbol:$('#symbol').value,side:$('#side').value,quantity:Number($('#qty').value),stop_loss:$('#stop').value,target_price:$('#target').value})});toast('Paper fill recorded at '+money(r.entry_price));await load()}catch(e){toast(e.message)}};
$('#experiment-form').onsubmit=async e=>{e.preventDefault();try{const r=await api('/experiments',{method:'POST',body:JSON.stringify({hypothesis:$('#hypothesis').value,parameters:{proposal:true,min_signal_score:75,max_positions:2},development_period:$('#period').value,experiment_count:Number($('#count').value)})});toast('Research proposal registered: '+r.experiment_id);$('#hypothesis').value='';await loadExperiments()}catch(err){toast(err.message)}};
$('#kill').onclick=async()=>{if(confirm('Freeze new paper entries? This action is recorded in the local audit journal.'))try{await api('/kill-switch',{method:'POST'});toast('Paper entry kill switch enabled. Reset is intentionally unavailable.')}catch(e){toast(e.message)}};
async function loadFyers(){try{const s=await fetch('/api/fyers/status').then(r=>r.json());$('#fyers-status').textContent=s.connected?'CONNECTED · READ-ONLY':'NOT CONNECTED';$('#fyers-status').className=s.connected?'positive':'negative';if(s.last_error)$('#fyers-status').textContent+=' · '+s.last_error;return s.connected}catch(e){$('#fyers-status').textContent='STATUS UNAVAILABLE';$('#fyers-status').className='negative';return false}}
$('#fyers-refresh').onclick=async()=>{try{if(!await loadFyers())throw Error('Connect FYERS first.');const d=await api('/dashboard');$('#fyers-quotes').textContent=JSON.stringify({source:d.data_quality?.source,request_received_at:d.data_quality?.checked_at,items:d.quotes,data_quality:d.data_quality},null,2);await load(d);toast('FYERS quote refresh completed for '+(d.data_quality?.symbols_received??0)+' requested symbols.')}catch(e){toast(e.message)}};

function statusTone(value){const s=String(value??'').toUpperCase();if(['VALID','OK','CONNECTED','HEALTHY','ON','PASS','PAPER_SIMULATOR_ONLY'].includes(s))return 'good';if(['INVALID','ERROR','FAILED','OFFLINE'].includes(s))return 'bad';return 'warn'}
function renderEquityCurve(rows){
 const host=$('#equity-curve');const ordered=(rows||[]).slice().sort((a,b)=>String(a.closed_at||a.opened_at||'').localeCompare(String(b.closed_at||b.opened_at||'')));
 let balance=5000;const points=[{label:'Start',balance}];
 ordered.forEach(p=>{const n=Number(p.net_pnl);if(Number.isFinite(n)){balance+=n;points.push({label:p.closed_at||p.opened_at||p.position_id,balance})}});
 if(points.length===1){host.innerHTML='<div class="equity-empty">No closed paper trades yet. The curve will populate from the ledger after a position is closed.</div>';return}
 const values=points.map(p=>p.balance),min=Math.min(...values),max=Math.max(...values),pad=Math.max((max-min)*.16,5),lo=min-pad,hi=max+pad;
 let peak=values[0],maxDrawdown=0;values.forEach(v=>{peak=Math.max(peak,v);if(peak>0)maxDrawdown=Math.max(maxDrawdown,(peak-v)/peak*100)});
 const x=i=>38+i/(points.length-1)*620,y=v=>12+(hi-v)/(hi-lo)*150;
 const line=points.map((p,i)=>x(i)+','+y(p.balance)).join(' ');
 const area='38,162 '+line+' 658,162';
 host.innerHTML='<svg viewBox="0 0 690 190" role="img" aria-label="Realized paper equity curve"><line x1="38" y1="162" x2="658" y2="162" class="equity-axis"/><line x1="38" y1="87" x2="658" y2="87" class="equity-gridline"/><polygon points="'+area+'" class="equity-area"/><polyline points="'+line+'" class="equity-line"/><text x="38" y="10" class="equity-label">₹'+fmt(max)+'</text><text x="38" y="184" class="equity-label">₹'+fmt(min)+'</text><text x="658" y="184" text-anchor="end" class="equity-label">'+(points.length-1)+' closed trades</text><circle cx="'+x(points.length-1)+'" cy="'+y(balance)+'" r="4" class="equity-point"/></svg><div class="equity-current"><span>Latest realized ledger balance</span><b>'+money(balance)+'</b><small>'+ordered.length+' closed positions · Max realized drawdown '+fmt(maxDrawdown)+'% · '+(balance>=5000?'+':'')+money(balance-5000)+' vs starting capital</small></div>';
}
function renderGoldSnapshot(g,d,gatesData){
 const h=d.health||{},dq=d.data_quality||{},j=d.journal||{};
 const cards=[
  ['FYERS market data',dq.source==='FYERS'&&dq.status==='OK'?'VALIDATED':dq.source==='DISCONNECTED'?'DISCONNECTED':'DEGRADED',dq.valid_two_sided_quotes+' / '+dq.symbols_expected+' valid quotes'],
  ['Clock synchronization',h.clock_sync_status||'NOT VERIFIED','Dual-source NTP health'],
  ['Journal integrity',j.valid?'VALID':'INVALID',(j.checked??0)+' events verified'],
  ['Entry controls',g.kill_switch==='ON'?'FROZEN':'NOT AUTHORIZED','Live orders disabled · paper/research only']
 ];
 $('#gold-status').innerHTML=cards.map(c=>'<div class="gold-status-card"><span>'+esc(c[0])+'</span><b class="'+statusTone(c[1])+'">'+esc(c[1])+'</b><small>'+esc(c[2]??'')+'</small></div>').join('');
 const gateRows=(gatesData?.gates||[]).slice(0,12);
 $('#risk-posture').innerHTML=[
  ['Risk model',h.risk_model_status||'NOT REPORTED'],
  ['Strategy health',h.strategy_health||'NOT REPORTED'],
  ['Entry authorization',h.entries_authorized===true?'AUTHORIZED':'DISABLED'],
  ['Release status',gatesData?.status||h.release_status||'NOT REPORTED'],
  ['Kill switch',g.kill_switch||'NOT REPORTED'],
  ['Market data',dq.status||'NOT REPORTED'],
  ['Paper equity',money(g.risk?.equity)],
  ['Open stop risk',money(g.risk?.active_stop_risk)],
  ['Global risk remaining',money(g.risk?.global_risk_remaining)],
  ['Daily loss remaining',money(g.risk?.daily_loss_remaining)],
  ['Losing trades today',g.risk?.losing_trades_today??'UNKNOWN'],
  ['Risk data quality',g.risk?.risk_data_status||'NOT REPORTED']
 ].map(x=>'<div class="risk-line"><span>'+esc(x[0])+'</span><b class="'+statusTone(x[1])+'">'+esc(x[1])+'</b></div>').join('')+
 (gateRows.length?'<div class="risk-gates">'+gateRows.map(x=>'<div><span>'+esc(x.name||('Gate '+x.gate))+'</span><b class="'+statusTone(x.status)+'">'+esc(x.status)+'</b></div>').join('')+'</div>':'<p class="muted">No release-gate evidence returned.</p>');
 const ev=(g.recent_events||[]).slice().reverse();
 $('#gold-events').innerHTML=ev.length?ev.map(e=>'<div class="gold-event"><i></i><div><b>'+esc(e.event_type||'EVENT')+'</b><small>'+esc(e.created_at||'Timestamp unavailable')+(e.symbol?' · '+esc(e.symbol):'')+(e.position_id?' · '+esc(e.position_id):'')+'</small>'+(e.reason?'<p>'+esc(e.reason)+'</p>':'')+'</div></div>').join(''):'<div class="equity-empty">No journal events are currently available.</div>';
 const alerts=[];
 if(dq.status!=='OK')alerts.push({level:'WARNING',title:'Market data quality degraded',detail:dq.reason||'One or more FYERS quotes are missing or invalid.'});
 if(h.clock_sync_status!=='VALID')alerts.push({level:'CRITICAL',title:'Clock synchronization not verified',detail:'Time-sensitive entry controls should remain fail-closed.'});
 if(!j.valid)alerts.push({level:'CRITICAL',title:'Journal integrity verification failed',detail:'Audit chain requires investigation; do not treat records as verified.'});
 if(g.kill_switch==='ON')alerts.push({level:'WARNING',title:'Paper entries are frozen',detail:'Kill switch is active. This dashboard does not provide an automatic reset.'});
 if(g.risk?.risk_data_status==='INSUFFICIENT_DATA')alerts.push({level:'WARNING',title:'Risk observations incomplete',detail:(g.risk?.risk_data_issues||[]).join(', ')||'Some paper risk inputs are unavailable.'});
 if(gatesData?.status!=='APPROVED')alerts.push({level:'INFO',title:'Release is not approved',detail:'Research and paper-only status remains in force.'});
 if(!alerts.length)alerts.push({level:'INFO',title:'No active dashboard alerts',detail:'This is a local snapshot, not an external alert-delivery or monitoring service.'});
 $('#gold-alerts').innerHTML=alerts.map(a=>'<div class="gold-alert '+a.level.toLowerCase()+'"><span>'+esc(a.level)+'</span><div><b>'+esc(a.title)+'</b><small>'+esc(a.detail)+'</small></div></div>').join('');
 $('#gold-recovery').innerHTML=[
  ['Entry freeze',g.kill_switch==='ON'?'ACTIVE':'NOT REPORTED'],
  ['Execution gateway',h.gateway_status||'UNKNOWN'],
  ['Entry authorization','DISABLED'],
  ['Audit verification',j.valid?'VALID':'INVALID'],
  ['Journal events returned',String(g.event_count_returned??0)],
  ['History truncated',g.event_history_truncated?'YES · older events omitted':'NO · within current fetch window'],
  ['Automated failover','NOT IMPLEMENTED'],
  ['External alert delivery','NOT CONFIGURED']
 ].map(x=>'<div class="risk-line"><span>'+esc(x[0])+'</span><b class="'+statusTone(x[1])+'">'+esc(x[1])+'</b></div>').join('');
 const items=[
  ['FYERS connection',dq.source||'UNKNOWN'],
  ['Quote quality',dq.status||'UNKNOWN'],
  ['Clock verification',h.clock_sync_status||'UNKNOWN'],
  ['Hash-chain journal',j.valid?'VALID':'INVALID'],
  ['Paper execution gateway',h.gateway_status||'UNKNOWN'],
  ['Release approval',gatesData?.status||'UNKNOWN'],
  ['Live order routing','HARD DISABLED']
 ];
 $('#gold-checklist').innerHTML=items.map(x=>'<div class="risk-line"><span>'+esc(x[0])+'</span><b class="'+(x[1]==='HARD DISABLED'?'good':statusTone(x[1]))+'">'+esc(x[1])+'</b></div>').join('');
 renderEquityCurve(g.closed_positions||[]);
}
async function loadGoldDashboard(){
 try{
  const [g,d,gd]=await Promise.all([api('/dashboard/gold'),api('/dashboard'),api('/release-gates')]);
  renderGoldSnapshot(g,d,gd);
 }catch(e){
  $('#gold-status').innerHTML='<div class="gold-status-card"><span>Dashboard snapshot</span><b class="bad">UNAVAILABLE</b><small>'+esc(e.message)+'</small></div>';
 }
}
$('#gold-refresh').onclick=async()=>{await loadGoldDashboard();toast('Control-centre snapshot refreshed.')};


async function runOpportunityScan(){
 const btn=$('#opportunity-scan'),host=$('#opportunity-rows'),summary=$('#opportunity-summary');
 btn.disabled=true;btn.textContent='Scanning FYERS…';summary.textContent='Requesting current FYERS quotes and completed historical candles. No order or paper position will be created.';
 try{
  const r=await api('/strategy/scan');
  const signals=r.signals||[];
  const regime=r.market_regime?.regime||'NOT AVAILABLE';
  summary.textContent='Status: '+(r.status||'UNKNOWN')+' · Regime: '+regime+' · Ranked universe: '+(r.universe_ranked??0)+' / '+(r.universe_requested??0)+' · Entry authorized: NO · '+(r.reason||r.warning||'Research-only scanner output.');
  host.innerHTML=signals.length?signals.map(x=>{
   const evidence=Object.entries(x.module_scores||{}).map(([k,v])=>k+': '+fmt(v)).join(' · ');
   return '<tr><td><b>'+esc(x.symbol||'—')+'</b></td><td><span class="status-chip '+(x.status==='SIGNAL'?'':'amber')+'">'+esc(x.status||'—')+'</span></td><td>'+esc(x.side||'—')+'</td><td>'+ (x.score===undefined?'—':fmt(x.score))+'</td><td>'+esc(x.reason||evidence||'No additional explanation recorded')+'</td></tr>';
  }).join(''):'<tr><td colspan="5">No candidate signals returned. Scanner status: '+esc(r.status||'UNKNOWN')+(r.reason?' · '+esc(r.reason):'')+'</td></tr>';
 }catch(e){summary.textContent='Scan unavailable: '+e.message;host.innerHTML='<tr><td colspan="5">No scan results. Check FYERS connection, market session and scanner prerequisites.</td></tr>'}
 finally{btn.disabled=false;btn.textContent='Run FYERS scan'}
}
$('#opportunity-scan').onclick=runOpportunityScan;

load();loadGoldDashboard();loadFyers();loadTradeMonitor();setInterval(loadTradeMonitor,5000);setInterval(loadGoldDashboard,30000);