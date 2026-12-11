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

test('sub-second live updates advance anchored history and keep a current provisional point',()=>{
 const context=vm.createContext({window:{}});vm.runInContext(source,context);
 const history=new context.window.MarketChartHistory();history.retentionMs=Infinity;
 const book={valid:true,bids:[{price:100,quantity:3}],asks:[{price:101,quantity:1}]};
 const books=new Map([['TEST.USD',book]]),helpers={canonicalInstrument:s=>s,finiteOrNull:v=>Number.isFinite(v)?v:null,strategyTelemetryStatus:()=>({label:'Online'})};
 for(let t=0;t<=10000;t+=100){book.bids[0].price=100+t/10000;book.asks[0].price=101+t/10000;history.recordSnapshot(t,books,new Map(),helpers)}
 const entry=history.byInstrument.get('TEST.USD');assert.equal(entry.samples.length,11);
 assert.equal(entry.samples[1].t,1000);assert.equal(entry.samples[10].t,10000);
 history.recordSnapshot(10100,books,new Map(),helpers);
 assert.equal(entry.samples.length,11);assert.equal(entry.samples[10].t,10000);
 assert.equal(entry.liveSample.t,10100);assert.equal(entry.liveSample.mark,101.75);
});

test('stale books cannot extend historical prices as current live marks',()=>{
 const context=vm.createContext({window:{}});vm.runInContext(source,context);
 const history=new context.window.MarketChartHistory();history.retentionMs=Infinity;
 const books=new Map([['TEST.USD',{valid:true,last_update_ns:1000000,bids:[{price:100,quantity:3}],asks:[{price:101,quantity:1}]}]]);
 const helpers={canonicalInstrument:s=>s,finiteOrNull:v=>Number.isFinite(v)?v:null,strategyTelemetryStatus:()=>({label:'Online'})};
 history.recordSnapshot(5000,books,new Map(),helpers);
 const live=history.byInstrument.get('TEST.USD').liveSample;
 assert.equal(live.bid,null);assert.equal(live.ask,null);assert.equal(live.mark,null);
});

test('full paper history does not retain unrelated public-market charts forever',()=>{
 const context=vm.createContext({window:{}});vm.runInContext(source,context);
 const history=new context.window.MarketChartHistory();history.retentionMs=Infinity;
 history.fullSessionInstruments=new Set(['PAPER.USD']);
 const book={valid:true,bids:[{price:100,quantity:1}],asks:[{price:101,quantity:1}]};
 const books=new Map([['PAPER.USD',book],['OTHER.USD',book]]);
 const helpers={canonicalInstrument:s=>s,finiteOrNull:v=>Number.isFinite(v)?v:null,strategyTelemetryStatus:()=>({label:'Online'})};
 history.recordSnapshot(0,books,new Map(),helpers);history.recordSnapshot(3600000,books,new Map(),helpers);
 assert.equal(history.byInstrument.get('PAPER.USD').samples[0].t,0);
 assert.equal(history.byInstrument.get('OTHER.USD').samples.length,1);
 assert.equal(history.byInstrument.get('OTHER.USD').samples[0].t,3600000);
});


test('native grids draw visible charts while retaining offscreen history',()=>{
 const viewer=readFileSync(new URL('../../../crates/live_viewer/src/ui/viewer.js',import.meta.url),'utf8');
 let calls=0;
 const canvas=top=>({dataset:{marketCanvas:'TEST.USD'},closest:()=>null,
   getBoundingClientRect:()=>({top,bottom:top+100,left:0,right:200})});
 const context=vm.createContext({currentViewerUnixMs:()=>1000,marketView:'grid',marketWindowMs:0,marketShowOrders:true,
   marketChartHistory:{byInstrument:new Map()},marketChartHover:new Map(),canonicalInstrument:s=>s,chosenStrategyIdForInstrument:()=>'',formatPrice:String,
   els:{ladders:{querySelectorAll:()=>[canvas(10),canvas(2000)]}},
   window:{innerHeight:900,innerWidth:1600,addEventListener:()=>{},drawMarketCanvas:()=>calls++}});
 vm.runInContext(viewer.slice(viewer.indexOf('function drawVisibleMarketCharts('),viewer.indexOf('function removeLadderFromEvent(')),context);
 context.drawVisibleMarketCharts();assert.equal(calls,1);
});

test('paper reload leaves a visible gap before a later browser-only live tail',()=>{
 const context=vm.createContext({window:{}});vm.runInContext(source,context);
 const history=new context.window.MarketChartHistory();history.retentionMs=Infinity;
 const entry=history.ensure('TEST.USD');entry.samples=[{t:3600000,mark:200,fvs:{}}];
 history.seedPaperSamples('TEST.USD',[{t:1000,mark:100,fvs:{}}],1000);
 assert.equal(entry.samples.length,2);assert.equal(entry.samples[0].t,1000);
 assert.equal(entry.samples[1].t,3600000);assert.equal(entry.samples[1].breakBefore,true);
});

test('a disconnected browser never interpolates a live mark across its missing interval',()=>{
 const context=vm.createContext({window:{}});vm.runInContext(source,context);
 const history=new context.window.MarketChartHistory();history.retentionMs=Infinity;
 const books=new Map([['TEST.USD',{valid:true,bids:[{price:100,quantity:1}],asks:[{price:101,quantity:1}]}]]);
 const helpers={canonicalInstrument:s=>s,finiteOrNull:v=>Number.isFinite(v)?v:null,strategyTelemetryStatus:()=>({label:'Online'})};
 history.recordSnapshot(1000,books,new Map(),helpers);history.recordSnapshot(10000,books,new Map(),helpers);
 assert.equal(history.byInstrument.get('TEST.USD').samples[1].breakBefore,true);
});


test('offline paper strategy keeps recorded orders and fills selected without becoming live',()=>{
 const viewer=readFileSync(new URL('../../../crates/live_viewer/src/ui/viewer.js',import.meta.url),'utf8');
 const entry={orders:new Map([['MarketMakingV1:paper',{history:[{id:'old-fill'}]}]])};
 const history={fullSessionInstruments:new Set(['TEST.USD']),byInstrument:new Map([['TEST.USD',entry]])};
 const context=vm.createContext({marketChartHistory:history,strategiesForInstrument:()=>[],canonicalInstrument:s=>s});
 vm.runInContext(viewer.slice(viewer.indexOf('function chosenStrategyIdForInstrument('),viewer.indexOf('function renderStrategySelector(')),context);
 assert.equal(context.chosenStrategyIdForInstrument('TEST.USD'),'MarketMakingV1:paper');
 assert.equal(context.chosenStrategyIdForInstrument('OTHER.USD'),null);
 history.fullSessionInstruments=null;
 assert.equal(context.chosenStrategyIdForInstrument('TEST.USD'),null);
});

test('persisted paper history bootstraps after a viewer restart without cached NATS strategy status',async()=>{
 const viewer=readFileSync(new URL('../../../crates/live_viewer/src/ui/viewer.js',import.meta.url),'utf8');
 const banner={textContent:''},data={session_id:'archived-session',strategy_id:'MarketMakingV1:paper',start_ms:1000,end_ms:2000,label:'Recorded paper',entries:{'TEST.USD':{samples:[{t:1000,mark:100,fvs:{}}],orders:[{id:'filled-old-order',startMs:1000,endMs:2000,filledQty:1}],fills:[{t:1500,orderId:'filled-old-order'}]}}};
 const context=vm.createContext({window:{},strategies:new Map(),paperHistoryEnabled:true,paperHistoryLoading:false,paperHistoryLoadedAt:0,paperHistorySession:'',paperHistoryCaption:'',
  document:{getElementById:()=>banner},location:{protocol:'http:',hostname:'127.0.0.1'},fetch:async()=>({ok:true,json:async()=>data}),drawVisibleMarketCharts:()=>{}});
 vm.runInContext(source,context);context.marketChartHistory=new context.window.MarketChartHistory();
 vm.runInContext(viewer.slice(viewer.indexOf('async function loadPaperMarketHistory('),viewer.indexOf('if(paperHistoryEnabled) {')),context);
 await context.loadPaperMarketHistory();
 assert.equal(context.window.paperHistoryBootstrap.session_id,'archived-session');
 assert.equal(context.marketChartHistory.byInstrument.get('TEST.USD').orders.get('MarketMakingV1:paper').history[0].id,'filled-old-order');
 assert.equal(context.window.paperHistoryBootstrap.fills,1);assert.match(banner.textContent,/No live paper telemetry/);
});

test('lost paper telemetry neither invents cancellations nor extends unverified resting orders',()=>{
 const context=vm.createContext({window:{}});vm.runInContext(source,context);
 const history=new context.window.MarketChartHistory();history.retentionMs=Infinity;history.fullSessionInstruments=new Set(['TEST.USD']);
 const entry=history.ensure('TEST.USD'),order={id:'known-order',startMs:1000,endMs:null,side:'buy',price:100,filledQty:0,outcome:'active'};
 const store={history:[order],active:new Map([[order.id,order]]),observedThroughMs:2000};entry.orders.set('MarketMakingV1:paper',store);
 const books=new Map([['TEST.USD',{valid:true,bids:[{price:100,quantity:1}],asks:[{price:101,quantity:1}]}]]);
 history.recordSnapshot(10000,books,new Map(),{canonicalInstrument:s=>s,finiteOrNull:v=>Number.isFinite(v)?v:null,strategyTelemetryStatus:()=>({label:'Offline'})});
 assert.equal(order.endMs,null);assert.equal(order.outcome,'active');assert.equal(store.active.size,1);
 assert.equal(context.marketOrderEndMs(order,store,10000),2000);
});
