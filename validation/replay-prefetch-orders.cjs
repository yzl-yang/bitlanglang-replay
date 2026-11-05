const { chromium } = require('C:/Users/yangjiajun/.cache/codex-runtimes/codex-primary-runtime/dependencies/node/node_modules/playwright');
const fs=require('node:fs'),assert=require('node:assert/strict');
const out='.codex-tmp/replay-prefetch-orders';fs.mkdirSync(out,{recursive:true});let browser,page;const results=[],errors=[],requests=[];
const state=()=>page.locator('[data-panel="primary"]').evaluate(n=>({...n.dataset,canvas:{...n.querySelector('.chart-canvas').dataset}}));
const pass=(name,detail)=>{results.push({name,detail});console.log('PASS',name,JSON.stringify(detail));fs.writeFileSync(out+'/results.json',JSON.stringify({results,errors,requests},null,2))};
const ready=()=>page.waitForFunction(()=>{const n=document.querySelector('[data-panel="primary"]');return n?.dataset.datasetStatus==='ready'&&n.dataset.replaySourceEnd===n.dataset.replayCutoff},{},{timeout:60000});
async function step(){const before=(await state()).replayCutoff;await page.getByRole('button',{name:'单步前进',exact:true}).click();await page.waitForFunction(t=>document.querySelector('[data-panel="primary"]').dataset.replayCutoff!==t,before);await ready()}
async function confirmLine(line){if(!await page.getByRole('dialog').count())await line.getByRole('button',{name:'确认',exact:true}).click();await page.getByRole('dialog').getByRole('button',{name:'确认',exact:true}).click()}
(async()=>{
 browser=await chromium.launch({channel:'chrome',headless:true});page=await browser.newPage({viewport:{width:1600,height:1000}});page.on('pageerror',e=>errors.push(e.stack));
 page.on('request',r=>{if(r.url().includes('/klines?')) requests.push({url:r.url(),at:Date.now()})});
 await page.goto('http://127.0.0.1:4186/?tf=1h&dataset=curated-5pct&drawer=open',{waitUntil:'domcontentloaded'});await page.getByRole('button',{name:'进入K线回放',exact:true}).click();await ready();
 assert.equal(await page.locator('.replay-order-market>strong').count(),0);
 const initial=await state(),cutoff=initial.replayCutoff,canvas=page.locator('[data-panel="primary"] .chart-canvas'),box=await canvas.boundingBox();
 // First shrink the chart by a moderate wheel gesture, with a visible older buffer remaining.
 await page.mouse.move(box.x+box.width*.52,box.y+box.height*.45);for(let i=0;i<6;i++){await page.mouse.wheel(0,400);await page.waitForTimeout(90)}
 const triggered=await state();pass('zoom-prefetch-before-edge',{range:triggered.canvas.logicalRange,bars:triggered.canvas.renderedBars});
 await page.waitForFunction(n=>Number(document.querySelector('.chart-canvas').dataset.renderedBars)>n,+initial.canvas.renderedBars,{timeout:20000});
 const grown=await state();assert.equal(grown.replayCutoff,cutoff);assert.equal(grown.canvas.renderedMaxSourceEnd,cutoff);assert(JSON.parse(grown.canvas.logicalRange).from>0);pass('prefetch-fills-buffer-without-time-jump',{before:initial.canvas.renderedBars,after:grown.canvas.renderedBars,range:grown.canvas.logicalRange});
 const samples=[];
 for(let i=0;i<8;i++){await page.mouse.move(box.x+box.width*.25,box.y+box.height*.45);await page.mouse.down();await page.mouse.move(box.x+box.width*.7,box.y+box.height*.45,{steps:8});await page.mouse.up();await page.waitForTimeout(140);const s=await state();samples.push({bars:+s.canvas.renderedBars,...JSON.parse(s.canvas.logicalRange)});}
 assert(samples.every(s=>s.from>=0));pass('continuous-drag-buffer',samples);
 await page.mouse.wheel(0,450);await page.waitForTimeout(1200);const wide=await state();assert(JSON.parse(wide.canvas.logicalRange).from>=0);assert.equal(wide.canvas.renderedMaxSourceEnd,cutoff);pass('wide-zoom-no-historical-blank',{range:wide.canvas.logicalRange,bars:wide.canvas.renderedBars});
 // Reload cleanly to exercise a typical order at the replay head.
 await page.reload({waitUntil:'domcontentloaded'});await page.getByRole('button',{name:'进入K线回放',exact:true}).click();await ready();
 await page.getByRole('button',{name:'买入做多',exact:true}).click();await page.locator('[data-order-line="entry"]').waitFor();
 const entry=page.locator('[data-order-line="entry"]').first();assert.match(await entry.innerText(),/保证金 100 USDT/);await entry.getByRole('button',{name:'止盈',exact:true}).click();await confirmLine(page.locator('[data-order-line=takeProfit]'));await entry.getByRole('button',{name:'止损',exact:true}).click();await confirmLine(page.locator('[data-order-line=stopLoss]'));
 const stop=page.locator('[data-order-line="stopLoss"]').first(),take=page.locator('[data-order-line="takeProfit"]').first();await stop.waitFor();await take.waitFor();
 const priorStop=+(await stop.getAttribute('data-price')),priorTake=+(await take.getAttribute('data-price'));
 for(const [line,delta] of [[stop,22],[take,-22]]){const h=line.locator('.replay-protection-drag'),b=await h.boundingBox();await page.mouse.move(b.x+b.width*.5,b.y+b.height*.5);await page.mouse.down();await page.mouse.move(b.x+b.width*.5,b.y+b.height*.5+delta,{steps:12});await page.mouse.up();await confirmLine(line);}
 await page.waitForTimeout(100);assert(+(await stop.getAttribute('data-price'))<priorStop);assert(+(await take.getAttribute('data-price'))>priorTake);pass('drag-long-stop-and-target',{stop:await stop.getAttribute('data-price'),take:await take.getAttribute('data-price')});
 await page.screenshot({path:out+'/long-protection-dark.png'});
 await page.getByRole('button',{name:'切换深浅主题',exact:true}).click();await page.screenshot({path:out+'/long-protection-light.png'});
 await page.getByRole('tab',{name:'4小时',exact:true}).click();await ready();assert.equal(await page.locator('[data-order-line="stopLoss"]').getAttribute('data-price'),await stop.getAttribute('data-price'));pass('protection-survives-timeframe','4h');
 await page.getByRole('tab',{name:'1小时',exact:true}).click();await ready();
 await page.getByRole('button',{name:'卖出做空',exact:true}).click();const tags=await page.locator('[data-order-line="entry"] .replay-position-tag').evaluateAll(ns=>ns.map(n=>n.getBoundingClientRect().toJSON()));assert.equal(tags.length,2);assert(Math.abs(tags[0].y-tags[1].y)>=26);pass('hedged-position-labels-do-not-overlap',tags.map(t=>({x:t.x,y:t.y})));
 await page.locator('[data-order-line="entry"]').last().getByRole('button',{name:/平仓/}).click();await page.getByRole('dialog').getByRole('button',{name:'确认',exact:true}).click();
 // Put a long stop one tick below the live replay quote using keyboard edit via input-free drag.
 const s=await state(),price=+s.lastClose;const stopHandle=page.locator('[data-order-line="stopLoss"] .replay-protection-drag');
 const eb=await page.locator('[data-order-line="entry"] .replay-position-tag').boundingBox(),sb=await stopHandle.boundingBox();
 await page.mouse.move(sb.x+sb.width*.5,sb.y+sb.height*.5);await page.mouse.down();await page.mouse.move(sb.x+sb.width*.5,eb.y+eb.height*.5+1,{steps:15});await page.mouse.up();
 await confirmLine(page.locator('[data-order-line=stopLoss]'));await page.getByLabel('回放更新周期',{exact:true}).selectOption('5');for(let i=0;i<10&&await page.locator('[data-order-line="entry"]').count();i++)await step();
 assert.equal(await page.locator('[data-order-line="entry"]').count(),0);assert.match(await page.locator('.replay-paper-log').textContent(),/止损/);pass('dragged-stop-executes-and-clears-position',price);
 assert.deepEqual(errors,[]);pass('complete',{requests:requests.length});await browser.close();
})().catch(async e=>{console.error(e);errors.push(e.stack);pass('failed',page?await state():null);if(page)await page.screenshot({path:out+'/failure.png'});if(browser)await browser.close();process.exit(1)});
