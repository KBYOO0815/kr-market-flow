const {metrics,split}=require('./web/flow.js')
const assert=require('node:assert/strict')
const t={amounts:Array.from({length:12},(_,i)=>i+1)}
for(const n of [1,3,6])assert.equal(metrics(t,n).delta,n*n)
split([4,3,2,1].map(amount=>({amount})),(t,x,y,w,h)=>assert.ok(Math.abs(w*h-t.amount*1000)<1e-6))
