function metrics(theme,n){
  const sum=a=>a.reduce((s,x)=>s+x,0)
  const amount=sum(theme.amounts.slice(-n))
  return {...theme,amount,delta:amount-sum(theme.amounts.slice(-2*n,-n))}
}
function split(rows,draw,x=0,y=0,w=100,h=100){
  if(rows.length===1)return draw(rows[0],x,y,w,h)
  const total=rows.reduce((s,t)=>s+t.amount,0)
  let i=1,a=rows[0].amount
  while(i<rows.length-1 && a+rows[i].amount/2<total/2)a+=rows[i++].amount
  const f=a/total
  if(w>=h){
    split(rows.slice(0,i),draw,x,y,w*f,h)
    split(rows.slice(i),draw,x+w*f,y,w*(1-f),h)
  }else{
    split(rows.slice(0,i),draw,x,y,w,h*f)
    split(rows.slice(i),draw,x,y+h*f,w,h*(1-f))
  }
}
if(typeof document==='undefined')module.exports={metrics,split}
else {
const el=id=>document.getElementById(id)
const live=new URLSearchParams(location.search).getAll('live').includes('1')
let snapshot,selected
const fmt=x=>x.toLocaleString('ko-KR',{maximumFractionDigits:1})+'억'
const signed=x=>x>0?'+':''
function render(){
  if(!snapshot)return
  const n=Number(el('period').value)
  const rows=snapshot.themes.map(t=>metrics(t,n)).sort((a,b)=>b.delta-a.delta)
  const pick=rows.find(t=>t.name===selected)||rows[0]
  selected=pick.name
  for(const id of ['rank','map','bars'])el(id).replaceChildren()
  function add(parent,tag,label){
    const node=document.createElement(tag)
    node.textContent=label
    parent.append(node)
    return node
  }
  function button(id,t,label){
    const b=add(el(id),'button',label)
    b.setAttribute('aria-pressed',t===pick)
    b.onclick=()=>{selected=t.name;render()}
    return b
  }
  rows.forEach((t,i)=>{
    const b=button('rank',t,String(i+1))
    b.className='row'
    add(b,'b',t.name)
    add(b,'span',fmt(t.amount))
    add(b,'strong',signed(t.delta)+fmt(t.delta)).style.color=t.delta>0?'#ff8990':'#89bbff'
  })
  const active=rows.filter(t=>t.amount>0).sort((a,b)=>b.amount-a.amount)
  if(active.length)split(active,(t,x,y,w,h)=>{
    const b=button('map',t,t.name)
    const color=t.change>0?354:216
    Object.assign(b.style,{left:x+'%',top:y+'%',width:w+'%',height:h+'%',background:t.change?'hsl('+color+' 56% '+(26+Math.min(20,Math.abs(t.change)*6))+'%)':'#38465a'})
    add(b,'small',signed(t.change)+t.change.toFixed(2)+'%')
    add(b,'small',fmt(t.amount))
    b.title=b.innerText
  })
  else el('map').textContent='해당 구간 거래 없음'
  el('detail').textContent=pick.name+'  ·  5분별 거래대금　현재 '+fmt(pick.amount)+' / 직전 '+fmt(pick.amount-pick.delta)
  const time=i=>new Date(Date.parse(snapshot.asOf)+(540-5*i)*60000).toISOString().slice(11,16)
  pick.amounts.forEach((v,i)=>{
    const bar=add(el('bars'),'i','')
    bar.style.height=100*v/Math.max(1,...pick.amounts)+'%'
    if(i>=12-n)bar.style.background='#58dbc3'
    bar.title=time(12-i)+' – '+time(11-i)+' · '+fmt(v)
  })
  el('axis').textContent=time(12)+'　→　'+time(0)+' KST　 ·　 최고 '+fmt(Math.max(...pick.amounts))+'　 ·　 민트색은 선택 구간'
  el('stamp').textContent=(live?'서버 데이터 · ':'가상 데이터 · ')+snapshot.asOf.slice(0,10)+' '+time(0)+' KST'
}
el('period').onchange=render
async function poll(){
  let message='데이터 수신 실패 · 재시도 중'
  try{
    const res=await fetch('/api/themes',{cache:'no-store',signal:AbortSignal.timeout(8000)})
    if(res.status===503){
      const {detail}=await res.json()
      if(typeof detail==='string' && detail.trim())message=detail.trim()+' · 재시도 중'
    }
    if(!res.ok)throw Error()
    const d=await res.json()
    if(!Number.isFinite(Date.parse(d.asOf))||!d.themes.length||!d.themes.every(t=>typeof t.name==='string'&&Number.isFinite(t.change)&&t.amounts.length===12&&t.amounts.every(v=>Number.isFinite(v)&&v>=0)))throw Error()
    snapshot=d
    render()
  }catch{
    snapshot=null
    for(const id of ['rank','map','bars','detail','axis'])el(id).replaceChildren()
    el('stamp').textContent=message
  }
  setTimeout(poll,5000)
}
if(live)poll()
else{
  snapshot={asOf:'2026-12-15T10:00:00+09:00',themes:['반도체','로봇','이차전지','조선','바이오','전력기기','자동차','게임'].map((name,i)=>({
    name,change:[3.21,4.53,-2.1,1.3,-1.4,2.8,-0.7,0.5][i],
    amounts:Array.from({length:12},(_,j)=>Math.round((920-90*i)*(0.9+0.3*Math.sin(i+j*1.8)+j*(i%2?0.02:-0.01))))
  }))}
  render()
}
}
if(typeof document!=='undefined')document.getElementById('analysis')?.setAttribute?.('href','analysis.html'+location.search)
