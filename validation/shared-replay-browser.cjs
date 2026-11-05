const { chromium } = require('C:/Users/yangjiajun/.cache/codex-runtimes/codex-primary-runtime/dependencies/node/node_modules/playwright');
const fs = require('node:fs');
const out = '.codex-tmp/shared-replay-browser'; fs.mkdirSync(out,{recursive:true});
(async()=>{
 const browser = await chromium.launch({channel:'chrome', headless:true});
 const page = await browser.newPage({viewport:{width:1600,height:1000}});
 page.on('pageerror',e=>console.log('PAGEERROR',e.message));
 page.on('console',m=>{if(m.type()==='error') console.log('CONSOLE',m.text().slice(0,500))});
 page.on('requestfailed',r=>console.log('REQUESTFAIL',r.url(),r.failure()));
 await page.goto('http://127.0.0.1:4186/?tf=1h&dataset=curated-5pct',{waitUntil:'domcontentloaded'});
 await page.waitForTimeout(4000);
 console.log('INITIAL',await page.locator('[data-chart-instance]').evaluateAll(nodes=>nodes.map(n=>({...n.dataset}))));
 await page.getByRole('button',{name:'进入K线回放',exact:true}).click();
 await page.waitForTimeout(25000);
 console.log('REPLAY',await page.locator('[data-chart-instance]').evaluateAll(nodes=>nodes.map(n=>({...n.dataset}))));
 console.log('TEXT', (await page.locator('body').innerText()).slice(-5000));
 await page.screenshot({path:out+'/first.png'});
 await browser.close();
})().catch(e=>{console.error(e);process.exit(1)});
