import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import test from 'node:test';
import vm from 'node:vm';
const source=readFileSync(new URL('../../../crates/live_viewer/src/ui/strategy_chart.js',import.meta.url),'utf8');
test('paper history retains old samples beyond the ordinary thirty-minute window',()=>{
 const context=vm.createContext({window:{}});vm.runInContext(source,context);
 const history=new context.window.MarketChartHistory();history.retentionMs=Infinity;
 const books=new Map([['TEST.USD',{valid:true,bids:[{price:100}],asks:[{price:101}]}]]);
 const helpers={canonicalInstrument:s=>s,finiteOrNull:v=>Number.isFinite(v)?v:null,strategyTelemetryStatus:()=>({label:'Online'})};
 history.recordSnapshot(1000,books,new Map(),helpers);
 history.recordSnapshot(40*60*1000,books,new Map(),helpers);
 assert.equal(history.byInstrument.get('TEST.USD').samples[0].t,1000);
 assert.equal(history.byInstrument.get('TEST.USD').samples.length,2);
});

test('all-history grid can render before its first book arrives',()=>{
 const viewer=readFileSync(new URL('../../../crates/live_viewer/src/ui/viewer.js',import.meta.url),'utf8');
 let calls=0;
 const context=vm.createContext({currentViewerUnixMs:()=>1000,marketView:'grid',marketWindowMs:0,marketShowOrders:true,
   marketChartHistory:{byInstrument:new Map()},marketChartHover:new Map(),canonicalInstrument:s=>s,chosenStrategyIdForInstrument:()=>'',formatPrice:String,
   els:{ladders:{querySelectorAll:()=>[{dataset:{marketCanvas:'TEST.USD'},closest:()=>null}]}},
   window:{drawMarketCanvas:(_canvas,_tip,options)=>{calls++;assert.equal(options.entry,undefined);assert.equal(options.windowMs,1000)}}});
 vm.runInContext(viewer.slice(viewer.indexOf('function drawVisibleMarketCharts('),viewer.indexOf('function removeLadderFromEvent(')),context);
 context.drawVisibleMarketCharts();assert.equal(calls,1);
});
