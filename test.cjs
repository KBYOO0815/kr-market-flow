const {metrics,split}=require('./web/flow.js')
const assert=require('node:assert/strict')
const t={amounts:Array.from({length:12},(_,i)=>i+1)}
for(const n of [1,3,6])assert.equal(metrics(t,n).delta,n*n)
split([4,3,2,1].map(amount=>({amount})),(t,x,y,w,h)=>assert.ok(Math.abs(w*h-t.amount*1000)<1e-6))

const vm=require('node:vm')
const script=require('node:fs').readFileSync(require.resolve('./web/flow.js'),'utf8')
const test=require('node:test')
for(const [search,status,detail,expected] of [
  ['?live=1&theme=a',503,'장 시작 전입니다','장 시작 전입니다'],
  ['?theme=a&live=1',503,'1시간 분량을 모으는 중입니다 (10:00 KST부터 제공)','1시간 분량을 모으는 중입니다 (10:00 KST부터 제공)'],
  ['?live=1',503,' ','데이터 수신 실패'],
  ['?live=1',500,'internal','데이터 수신 실패']
]){
  test(search+' '+status,async()=>{
    const node={replaceChildren(){}}
    let retry
    vm.runInNewContext(script,{
      URLSearchParams,AbortSignal,location:{search},
      document:{getElementById:()=>node},
      fetch:async()=>({status,ok:false,json:async()=>({detail})}),
      setTimeout:(_,ms)=>{retry=ms}
    })
    await new Promise(resolve=>setImmediate(resolve))
    assert.equal(node.textContent,expected+' · 재시도 중')
    assert.equal(retry,5000)
  })
}

test('analysis hides short windows, escapes labels and distinguishes zero from missing',()=>{
 const source=require('node:fs').readFileSync(require.resolve('./web/analysis.js'),'utf8')
 const env=vm.createContext({document:{getElementById:()=>({})},location:{search:''},setInterval(){},fetch:()=>new Promise(()=>{}),AbortSignal})
 vm.runInContext(source,env)
 assert.equal(vm.runInContext('num(null)',env),'—')
 assert.equal(vm.runInContext('num(-0)',env),'0')
 const html=vm.runInContext("detail({name:'<img>',themes:[],trend:{days:5,return60:777},investors:{days:5,d60:{foreign:888}}})",env)
 assert.match(html,/&lt;img&gt;/)
 assert.doesNotMatch(html,/777|888|<img>/)
})
