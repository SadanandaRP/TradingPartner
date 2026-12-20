(()=>{
'use strict';
const $=id=>document.getElementById(id),esc=v=>String(v??'—').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
let report=null,poll=null;
const fmt=(v)=>v===null||v===undefined?'—':typeof v==='object'?JSON.stringify(v):String(v);
async function api(path,method='GET',body){const r=await fetch('/api/strategy-research'+path,{method,headers:{'Content-Type':'application/json','Accept':'application/json'},body:body?JSON.stringify(body):undefined});const d=await r.json();if(!r.ok)throw new Error(d.detail||'Request failed');return d}
function table(id,rows,cols,empty){$(id).innerHTML=rows?.length?rows.map(x=>'<tr>'+cols.map(c=>'<td>'+esc(c(x))+'</td>').join('')+'</tr>').join(''):'<tr><td colspan="'+cols.length+'">'+esc(empty)+'</td></tr>'}
function render(r){report=r;if(!r)return;const m=r.metrics||{},d=r.data||{};
$('metrics').innerHTML=[['Signals',m.signals],['Closed trades',m.closed_trades],['Win rate',m.win_rate_pct===null?'—':m.win_rate_pct+'%'],['Net P&L','₹'+fmt(m.net_pnl)],['Average net R',m.average_net_r],['Median net R',m.median_net_r],['Expectancy net R',m.expectancy_net_r],['Profit factor',m.profit_factor],['Max drawdown %',m.max_drawdown_pct],['2R first rate',r.two_r_before_initial_stop?.two_r_first_rate===null||r.two_r_before_initial_stop?.two_r_first_rate===undefined?'—':(Number(r.two_r_before_initial_stop.two_r_first_rate)*100).toFixed(1)+'%'],['2R resolved sample',r.two_r_before_initial_stop?.resolved_sample_size],['Rejected',m.rejected_signals]].map(([k,v])=>'<div class="metric"><span>'+esc(k)+'</span><b>'+esc(fmt(v))+'</b></div>').join('');
const meth=r.methodology||{};$('methodology').innerHTML='<p><b>Signal:</b> '+esc(meth.signal_engine)+'</p><p><b>Entry:</b> '+esc(meth.entry)+'</p><p><b>Exit:</b> '+esc(meth.exit)+'</p><p><b>Costs:</b> '+esc(meth.costs)+'</p><p><b>2R:</b> '+esc(meth['2r'])+'</p><ul>'+(meth.limits||[]).map(x=>'<li>'+esc(x)+'</li>').join('')+'</ul><p>'+esc(r.universe_note)+'</p><p>'+esc(d.coverage_note)+'</p>';
$('recommendations').innerHTML=(r.recommendations||[]).map(x=>'<p><b>'+esc(x.topic)+' · '+esc(x.status)+'</b><br>'+esc(x.finding)+'<br><small>Sample: '+esc(x.sample_size)+'</small></p>').join('')||'No recommendations.';
table('coverage',Object.entries(d.coverage_by_symbol||{}).map(([symbol,x])=>({symbol,...x})),[x=>x.symbol,x=>x.daily_candles,x=>x.five_minute_candles,x=>x.first_5m,x=>x.last_5m,x=>x.status,x=>[x.daily_failure,x.intraday_failure].filter(Boolean).join(' | ')]);
table('signals',r.signals||[],[x=>x.timestamp,x=>x.symbol,x=>x.side,x=>x.score,x=>x.entry||x.entry_price,x=>x.stop||x.stop_loss,x=>x.target||x.target_price||x.runway_r,x=>x.status],'No signals');
table('trades',r.trades||[],[x=>x.entry_timestamp||x.signal_timestamp,x=>x.symbol,x=>x.side,x=>x.entry,x=>x.exit,x=>x.net_pnl,x=>x.realised_r,x=>x.exit_reason||x.reason,x=>x.mfe_r,x=>x.mae_r],'No closed trades');
table('rejected',r.rejected_signals||[],[x=>x.signal_timestamp,x=>x.symbol,x=>x.reason,x=>JSON.stringify(x)],'No rejected signals');
$('raw').textContent=JSON.stringify(r,null,2);
}
async function refresh(){try{const s=await api('/status');$('status').textContent=s.status;$('progress').textContent=(s.progress||0)+'%';$('stage').textContent=s.stage;$('selected').textContent=s.period||'—';$('bar').style.width=(s.progress||0)+'%';$('detail').textContent=s.detail||'';$('error').textContent=s.last_error||'';$('run').disabled=s.status==='RUNNING';$('cancel').disabled=s.status!=='RUNNING';if(s.result)render(s.result);if(s.status==='RUNNING'&&!poll)poll=setInterval(refresh,2500);if(s.status!=='RUNNING'&&poll){clearInterval(poll);poll=null}}catch(e){$('error').textContent=e.message}}
$('run').addEventListener('click',async()=>{try{await api('/run','POST',{period:$('period').value});await refresh()}catch(e){$('error').textContent=e.message}});
$('cancel').addEventListener('click',async()=>{try{await api('/cancel','POST');await refresh()}catch(e){$('error').textContent=e.message}});
$('download').addEventListener('click',()=>{if(!report)return;const blob=new Blob([JSON.stringify(report,null,2)],{type:'application/json'}),url=URL.createObjectURL(blob),a=document.createElement('a');a.href=url;a.download='strategy-research-'+report.period+'-'+new Date().toISOString().slice(0,10)+'.json';a.click();URL.revokeObjectURL(url)});
refresh();
})();