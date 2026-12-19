const $=id=>document.getElementById(id)
const num=(v,s='')=>Number.isFinite(v)?(v||0).toLocaleString('ko-KR',{maximumFractionDigits:2})+s:'—'
const sign=(v,s='')=>(v>0?'+':'')+num(v,s)
const esc=x=>String(x??'—').replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;').replaceAll('"','&quot;')
const color=(v,s='')=>'<span class="'+(v>0?'up':v<0?'down':'')+'">'+sign(v,s)+'</span>'
const table=(labels,rows)=>'<table><thead><tr>'+labels.map(x=>'<th>'+x+'</th>').join('')+'</tr></thead><tbody>'+rows.map(r=>'<tr>'+r.map(x=>'<td>'+x+'</td>').join('')+'</tr>').join('')+'</tbody></table>'
const line=(a,b)=>'<div class="line"><small>'+a+'</small><b>'+b+'</b></div>'
const people=['foreign','institution','individual']
const qualified=(s,n)=>s.investors?.days>=n?s.investors['d'+n]:null
function flows(rows){
 return table(['순매수','외국인','기관','개인','매수 / 매도'],rows.map(([label,v])=>[label,...people.map(k=>color(v?.[k])),esc(v?.buyer)+' / '+esc(v?.seller)]))
}
function detail(s){
 const tr=s.trend,vs=s.vsIndex,full=tr?.days>=60
 const brokers=['buy','sell'].map(k=>s.brokers?.[k]||[])
 const brokerRows=Array.from({length:Math.max(...brokers.map(b=>b.length))},(_,i)=>brokers.flatMap(b=>[esc(b[i]?.name),num(b[i]?.qty)]))
 return '<small>'+esc(s.market)+' · '+esc(s.code)+'</small><h2>'+esc(s.name)+'　'+num(s.price,'원')+' '+color(s.change,'%')+'</h2>'+
 '<p>'+s.themes.map(esc).join(' · ')+'</p><h3>투자자별 수급 · 억원</h3>'+
 flows([['당일*',s.today],...[5,20,60].map(n=>[n+'일',qualified(s,n)])])+
 '<small>* 당일 잠정 · 개인 추정 / 기간 합계는 전 거래일까지</small>'+
 line('프로그램 순매수',color(s.today?.program,'억'))+
 '<h3>주가 흐름　'+(full?esc(tr.label):'기간 부족')+'</h3>'+
 table(['기준','당일','5일','20일','60일'],[
 ['수익률',color(s.change,'%'),color(tr?.return5,'%'),color(tr?.return20,'%'),color(full?tr.return60:null,'%')],
 ['지수 대비',color(vs?.today,'%p'),'—',color(vs?.d20,'%p'),color(full&&data.index[s.market]?.return60!=null?vs?.d60:null,'%p')]])+
 line('60일 저가~고가 내 위치',full&&tr.position!=null?num(tr.position*100,'%'):'—')+
 line('20일 / 60일 이평선 이격',color(tr?.ma20Gap,'%')+' / '+color(tr?.ma60Gap,'%'))+
 '<h3>주요 거래원 · 주</h3>'+(brokerRows.length?table(['매수 창구','수량','매도 창구','수량'],brokerRows):'—')+
 line('외국계 창구 순매수 추정',color(s.today?.foreignBroker,'억'))+
 '<small>증권사 창구만으로 투자자 유형을 확정할 수 없습니다.</small>'
}
let data,code,theme=''
function render(){
 if(!data)return
 const g=data.themes.find(t=>t.name===theme)
 const members=data.stocks.filter(s=>!g||g.codes.includes(s.code))
 const q=$('query').value.trim().toLowerCase(),key=$('sort').value
 const value=s=>(key==='strength'?s.vsIndex?.today:s[key]??s.today?.[key])??-Infinity
 const rows=members.filter(s=>(s.name+s.code).toLowerCase().includes(q)).sort((a,b)=>value(b)-value(a)||a.rank-b.rank)
 const pick=rows.find(s=>s.code===code)||rows[0]
 code=pick?.code
 $('group').innerHTML='<h2>'+esc(g?.name||'전체 종목')+'　<small>'+rows.length+'개 검색 결과 · 금액 단위 억원</small></h2>'
 if(g){
  const count=members.filter(s=>s.vsIndex?.today!=null).length
  const history=members.filter(s=>qualified(s,60)).length
  $('group').innerHTML+='<p>테마 전체 거래대금 '+num(g.amount,'억')+' · 비중 '+num(g.share,'%')+' · 평균 '+color(g.change,'%')+' · 가중 '+color(g.weightedChange,'%')+' · 지수 상회 '+(count?g.strongerCount+'/'+count:'—')+'</p>'+
   flows([['당일 잠정 · 개인 추정',g.today],['60일',history===members.length?g.flow60:null]])+
   '<p>당일은 수집된 종목만 합산합니다. 프로그램 '+color(g.today?.program,'억')+' · 60일 수급 확보 '+history+'/'+members.length+'</p>'
 }
 $('list').innerHTML=rows.length?table(['종목','거래대금','비중','등락률','외국인','기관','개인 추정','프로그램','지수 대비'],rows.map((s,i)=>[
 '<button data-row="'+i+'" aria-pressed="'+(s===pick)+'">'+s.rank+'　'+esc(s.name)+'<small>'+esc(s.market)+' · '+esc(s.code)+'</small></button>',num(s.amount),num(s.share,'%'),color(s.change,'%'),...people.concat('program').map(k=>color(s.today?.[k])),color(s.vsIndex?.today,'%p')])):'검색 결과가 없습니다.'
 $('detail').innerHTML=pick?detail(pick):''
 for(const b of $('list').querySelectorAll('button')){
  const s=rows[b.dataset.row]
  b.closest('tr').classList.toggle('active',s===pick)
  b.onclick=()=>{code=s.code;render();if(innerWidth<=1050)$('detail').scrollIntoView()}
 }
 for(const b of $('themes').children)b.setAttribute('aria-pressed',b.value===theme)
}
function choose(name){
 theme=name
 $('theme').value=name
 $('query').value=''
 $('list').scrollTop=0
 code=null
 render()
}
function update(d){
 data=d
 const card=(a,b)=>'<div><small>'+a+'</small><b>'+b+'</b></div>'
 $('summary').innerHTML=card('상위 '+d.stocks.length+'종목 거래대금',num(d.totalAmount,'억'))+
 ['KOSPI','KOSDAQ'].map(k=>card(k,num(d.index[k]?.value)+' '+color(d.index[k]?.change,'%'))).join('')+
 card('지수 상회 / 비교 가능',d.stocks.filter(s=>s.vsIndex?.stronger).length+' / '+d.stocks.filter(s=>s.vsIndex?.today!=null).length)
 $('theme').replaceChildren(new Option('전체 테마',''))
 $('themes').replaceChildren()
 for(const t of d.themes){
  $('theme').add(new Option(t.name,t.name))
  const b=document.createElement('button')
  b.value=t.name
  b.innerHTML='<b>'+esc(t.name)+'</b><small>'+num(t.amount,'억')+'　'+color(t.change,'%')+'</small>'
  b.onclick=()=>choose(t.name===theme?'':t.name)
  $('themes').append(b)
 }
 $('theme').value=theme
 theme=$('theme').value
 const demo=Boolean(d.sources?.synthetic)
 const failures=Object.keys(d.failures||{})
 $('status').textContent=(demo?'합성 데이터':'서버 데이터')+' · '+({open:'장중',closed:'장 마감',pre:'장 시작 전'}[d.session]||'')+' · 응답 '+new Date(d.asOf).toLocaleString('ko-KR',{timeZone:'Asia/Seoul'})+' KST'
 $('notice').textContent=failures.length?'일부 조회 실패 · 이전 값이 포함될 수 있습니다. '+failures.join(', '):'항목별 조회 시각이 다르며 일부 값은 이전 조회값일 수 있습니다.'
 $('sources').textContent=Object.entries(d.sources||{}).map(([k,v])=>k+' '+v).join(' · ')
 render()
 $('panel').hidden=false
}
async function refresh(){
 $('refresh').disabled=true
 try{
  const r=await fetch('/api/flow',{cache:'no-store',signal:AbortSignal.timeout(12000)})
  const d=await r.json()
  if(r.status===503&&typeof d.detail==='string'){$('status').textContent=d.detail;data=null}
  else if(r.ok)update(d)
  else throw Error()
 }catch{data=null;$('status').textContent='분석 API 연결 실패 · 1분 후 재시도'}
 finally{
  if(!data){$('panel').hidden=true;$('notice').textContent=''}
  $('refresh').disabled=false
 }
}
$('back').href='/'+location.search
$('theme').onchange=e=>choose(e.target.value)
$('query').oninput=$('sort').onchange=()=>{code=null;$('list').scrollTop=0;render()}
$('refresh').onclick=refresh
refresh()
setInterval(()=>{if(!document.hidden&&!$('refresh').disabled)refresh()},60000)
