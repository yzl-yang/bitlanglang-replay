const { chromium } = require('C:/Users/yangjiajun/.cache/codex-runtimes/codex-primary-runtime/dependencies/node/node_modules/playwright');
const fs = require('node:fs'); const out = '.codex-tmp/replay-speed'; fs.mkdirSync(out, { recursive: true });
const mode = process.argv[2] || 'before';
(async () => {
 const browser = await chromium.launch({ channel: 'chrome', headless: true }); const page = await browser.newPage({ viewport: { width: 1440, height: 960 } });
 const requests = [], results = []; const starts = new Map();
 page.on('request', r => { if (r.url().includes('fapi.binance')) { starts.set(r, Date.now()); requests.push({ url: r.url(), at: Date.now() }) } });
 page.on('requestfinished', r => { const item = requests.find(x => x.at === starts.get(r) && x.url === r.url()); if (item) item.ms = Date.now() - starts.get(r) });
 const ready = () => page.waitForFunction(() => { const n = document.querySelector('[data-panel=primary]'); return n?.dataset.datasetStatus === 'ready' && n.dataset.replaySourceEnd === n.dataset.replayCutoff }, {}, { timeout: 60000 });
 try {
 await page.goto('http://127.0.0.1:4186/?tf=1d&theme=light'); await page.getByRole('button', { name: '进入K线回放', exact: true }).click(); await ready();
 for (const tf of ['1小时', '5分', '1小时', '1日', '1小时']) {
  const start = Date.now(), before = requests.length; await page.getByRole('tab', { name: tf, exact: true }).click(); await ready(); results.push({ tf, ms: Date.now() - start, requests: requests.length - before }); console.log(results[results.length - 1]);
 }
 } catch (e) { results.push({ error: e.message }); }
 fs.writeFileSync(`${out}/${mode}.json`, JSON.stringify({ results, requests }, null, 2)); await browser.close();
})().catch(e => { console.error(e); process.exit(1) });
