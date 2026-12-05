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

function renderHealth(h){$('#health-detail').innerHTML=Object.entries(h||{}).map(([k,v])=>'<div class="health-item"><span>'+esc(k.replaceAll('_',' '))+'</span><b>'+esc(typeof v==='object'?JSON.stringify(v):v)+'</b></div>').join('')||'<p class="muted">No health data returned.</p>'}
async function loadExperiments(){const xs=await api('/experiments');$('#experiments').innerHTML=xs.map(x=>'<div class="experiment"><b>'+esc(x.experiment_id)+'</b> · '+esc(x.status)+'<br>'+esc(x.hypothesis)+'</div>').join('')||'<p class="muted">No research proposals registered.</p>'}
async function loadGates(){const r=await api('/release-gates');$('#gates').innerHTML=r.gates.map(g=>'<div class="gate"><span>'+esc(String(g.gate).padStart(2,'0'))+' · '+esc(g.name)+'</span><b>'+esc(g.status)+'</b></div>').join('')}
async function load(){try{const d=await api('/dashboard');renderPerformance(d.performance);renderPositions(d.positions||[]);renderHealth(d.health);$('#journal').textContent=d.journal.valid?'VALID':'INVALID';$('#journal').className=d.journal.valid?'positive':'negative';$('#journal-count').textContent=(d.journal.checked??0)+' events checked';$('#regime').textContent=d.regime.regime;$('#regime-reason').textContent=d.regime.reason||'Rule-based state from the current regime service.';
 $('#quotes').innerHTML=(d.quotes||[]).map(q=>'<tr><td><b>'+esc(q.symbol)+'</b><small>'+esc(q.fyers_symbol||'')+'</small></td><td>'+quoteValue(q.bid)+'</td><td>'+quoteValue(q.ask)+'</td><td>'+(q.spread_pct===null?'—':esc(q.spread_pct)+'%')+'</td><td>Not calculated</td></tr>').join('')||'<tr><td colspan="5">No FYERS quotes. Connect FYERS and verify Market Data permission.</td></tr>';
 const dq=d.data_quality||{};const badges=document.querySelectorAll('#markets .section-heading .status-chip');if(badges[0]){badges[0].textContent=dq.source||'FYERS';badges[0].className='status-chip '+(dq.status==='OK'?'':'amber')};const ms=document.querySelectorAll('.market-summary');if(ms[0]){const cells=ms[0].querySelectorAll('div');if(cells[1]){cells[1].querySelector('b').textContent=dq.source||'FYERS';cells[1].querySelector('small').textContent='Read-only quotes from FYERS';}if(cells[2]){cells[2].querySelector('b').textContent=dq.status||'DEGRADED';cells[2].querySelector('small').textContent=dq.reason||'Awaiting FYERS quote validation';}}
 $('#symbol').innerHTML=(d.quotes||[]).map(q=>'<option value="'+esc(q.symbol)+'">'+esc(q.symbol)+'</option>').join('');
 await Promise.all([loadExperiments(),loadGates()]);}catch(e){toast('Dashboard refresh failed: '+e.message)}}
$('#enter').onclick=async()=>{try{const r=await api('/paper/positions',{method:'POST',body:JSON.stringify({symbol:$('#symbol').value,side:$('#side').value,quantity:Number($('#qty').value),stop_loss:$('#stop').value,target_price:$('#target').value})});toast('Paper fill recorded at '+money(r.entry_price));await load()}catch(e){toast(e.message)}};
$('#experiment-form').onsubmit=async e=>{e.preventDefault();try{const r=await api('/experiments',{method:'POST',body:JSON.stringify({hypothesis:$('#hypothesis').value,parameters:{proposal:true,min_signal_score:75,max_positions:2},development_period:$('#period').value,experiment_count:Number($('#count').value)})});toast('Research proposal registered: '+r.experiment_id);$('#hypothesis').value='';await loadExperiments()}catch(err){toast(err.message)}};
$('#kill').onclick=async()=>{if(confirm('Freeze new paper entries? This action is recorded in the local audit journal.'))try{await api('/kill-switch',{method:'POST'});toast('Paper entry kill switch enabled. Reset is intentionally unavailable.')}catch(e){toast(e.message)}};
async function loadFyers(){try{const s=await fetch('/api/fyers/status').then(r=>r.json());$('#fyers-status').textContent=s.connected?'CONNECTED · READ-ONLY':'NOT CONNECTED';$('#fyers-status').className=s.connected?'positive':'negative';if(s.last_error)$('#fyers-status').textContent+=' · '+s.last_error;return s.connected}catch(e){$('#fyers-status').textContent='STATUS UNAVAILABLE';$('#fyers-status').className='negative';return false}}
$('#fyers-refresh').onclick=async()=>{try{if(!await loadFyers())throw Error('Connect FYERS first.');const r=await fetch('/api/fyers/quotes?symbols=NSE:RELIANCE-EQ,NSE:INFY-EQ').then(async x=>{const d=await x.json();if(!x.ok)throw Error(d.detail||'Quote request failed');return d});$('#fyers-quotes').textContent=JSON.stringify(r.result,null,2)}catch(e){toast(e.message)}};
load();loadFyers();loadTradeMonitor();setInterval(loadTradeMonitor,5000);