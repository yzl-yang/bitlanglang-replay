const { chromium } = require('C:/Users/yangjiajun/.cache/codex-runtimes/codex-primary-runtime/dependencies/node/node_modules/playwright');
const fs = require('node:fs'), assert = require('node:assert/strict');
const out = '.codex-tmp/replay-analysis'; fs.mkdirSync(out, { recursive: true });
let browser, page; const errors = [], results = [];
const pass = (name, detail) => { results.push({ name, detail }); console.log('PASS', name, JSON.stringify(detail)); fs.writeFileSync(out + '/results.json', JSON.stringify({ results, errors }, null, 2)) };
const ready = () => page.waitForFunction(() => { const nodes = [...document.querySelectorAll('[data-chart-instance]')]; return nodes.length && nodes.every(n => n.dataset.datasetStatus === 'ready' && n.dataset.replaySourceEnd === n.dataset.replayCutoff) }, {}, { timeout: 90000 });
const panel = () => page.locator('.replay-analysis');
const stats = () => panel().evaluate(n => ({ ...n.dataset }));
const instances = () => page.locator('[data-chart-instance]').evaluateAll(ns => ns.map(n => n.dataset.chartInstance));
async function drawer(open) { if ((await page.locator('.drawer-toggle').getAttribute('aria-expanded') === 'true') !== open) await page.locator('.drawer-toggle').click() }
async function step() { const time = await page.locator('[data-panel=primary]').getAttribute('data-replay-cutoff'); await page.getByRole('button', { name: '单步前进', exact: true }).click(); await page.waitForFunction(t => document.querySelector('[data-panel=primary]').dataset.replayCutoff !== t, time); await ready() }
async function close(percent) { await drawer(true); await page.locator('.replay-paper-position').first().getByRole('button', { name: '平仓', exact: true }).click(); const dialog = page.getByRole('dialog', { name: '确认平仓', exact: true }); await dialog.getByRole('button', { name: percent + '%', exact: true }).click(); await dialog.getByRole('button', { name: '确认', exact: true }).click() }
async function download(name, file) { const pending = page.waitForEvent('download'); await panel().getByRole('button', { name, exact: true }).click(); const d = await pending; await d.saveAs(out + '/' + file); return fs.readFileSync(out + '/' + file, 'utf8') }
(async () => {
  browser = await chromium.launch({ channel: 'chrome', headless: true }); page = await browser.newPage({ viewport: { width: 1680, height: 1100 }, acceptDownloads: true }); page.setDefaultTimeout(25000); page.on('pageerror', e => errors.push(e.stack));
  await page.goto('http://127.0.0.1:4186/?tf=1h&theme=dark'); await page.getByRole('button', { name: '进入K线回放', exact: true }).click(); await ready(); await drawer(false);
  const original = await page.locator('.chart-card').boundingBox(), ids = await instances();
  await page.getByRole('tab', { name: '交易分析', exact: true }).click(); await page.waitForTimeout(250);
  assert(await panel().getByText('从第一笔交易开始', { exact: true }).isVisible());
  const smaller = await page.locator('.chart-card').boundingBox(); assert(smaller.height < original.height - 250); assert.deepEqual(await instances(), ids);
  await page.getByRole('button', { name: '最小化交易分析', exact: true }).click(); await page.waitForTimeout(250); assert(Math.abs((await page.locator('.chart-card').boundingBox()).height - original.height) < 2);
  pass('empty-expand-collapse-preserves-chart', { original: original.height, smaller: smaller.height, ids });
  await page.getByRole('button', { name: '前往日期', exact: true }).click(); await page.getByLabel('日期，格式 YYYY-MM-DD', { exact: true }).fill('2022-07-03'); await page.getByLabel('时间，格式 HH:mm', { exact: true }).fill('22:03'); await page.getByRole('button', { name: '前往到', exact: true }).click(); await page.locator('.goto-date-backdrop').waitFor({ state: 'hidden', timeout: 90000 }); await ready();
  await page.getByLabel('回放更新周期', { exact: true }).selectOption('1');
  await drawer(true); await page.getByLabel('保证金', { exact: true }).fill('100'); await page.getByRole('button', { name: '买入做多', exact: true }).click();
  await step(); await page.getByRole('button', { name: '买入做多', exact: true }).click(); await step();
  await close(50); let s = await stats(); assert.equal(s.tradeCount, '1'); assert.equal(s.completedTrades, '0'); assert.notEqual(+s.realizedPnl, 0);
  pass('scale-in-partial-close-live', s);
  await step(); await close(100); s = await stats(); assert.equal(s.completedTrades, '1'); assert.equal(s.tradeCount, '1');
  await page.getByRole('button', { name: '卖出做空', exact: true }).click(); await step(); await close(100);
  await drawer(false); await page.getByRole('tab', { name: '交易分析', exact: true }).click(); await page.getByRole('button', { name: '最大化交易分析', exact: true }).click(); await page.waitForTimeout(250);
  const analysis = await download('导出 CSV', 'analysis.csv'); assert(analysis.startsWith('\ufeffmetric,value')); assert(analysis.includes('手续费（未模拟）,,USDT'));
  await page.screenshot({ path: out + '/overview-dark.png' });
  await panel().getByRole('tab', { name: '交易清单', exact: true }).click(); await panel().getByRole('button', { name: '展开交易 #1', exact: true }).click(); assert.equal(await panel().locator('.analysis-executions tbody tr').count(), 4);
  const trades = await download('导出 CSV', 'trades.csv'), fills = await download('成交明细 CSV', 'fills.csv'); assert.equal(trades.trim().split('\r\n').length, 3); assert.equal(fills.trim().split('\r\n').length, 7);
  const records = trades.trim().split('\r\n').slice(1).map(x => x.split(',')); const total = records.reduce((n, r) => n + Number(r[11]), 0); assert(Math.abs(total - +(await stats()).realizedPnl) < 1e-9); assert(records.every(r => r[13] === '')); assert.equal(records[0][0], '1');
  await panel().getByLabel('分析交易品种', { exact: true }).selectOption('BTCUSDT'); assert.equal((await stats()).tradeCount, '2'); await panel().getByLabel('分析交易品种', { exact: true }).selectOption(''); await panel().getByRole('button', { name: '切换交易时间排序', exact: true }).click(); assert.equal(await panel().locator('tr[data-trade-id]').first().getAttribute('data-trade-id'), '1'); await panel().getByRole('button', { name: '切换交易时间排序', exact: true }).click(); await panel().getByRole('button', { name: '展开交易 #1', exact: true }).click();
  pass('roundtrip-list-and-real-csv-reconciliation', { total, rows: records.length, fills: 6 }); await page.screenshot({ path: out + '/trades-dark.png' });
  await panel().getByLabel('分析交易方向', { exact: true }).selectOption('short'); assert.equal((await stats()).tradeCount, '1'); const shortCsv = await download('导出 CSV', 'short.csv'); assert(shortCsv.includes(',short,')); assert(!shortCsv.includes(',long,')); await panel().getByLabel('分析交易方向', { exact: true }).selectOption('all');
  await panel().getByRole('tab', { name: '交易分析', exact: true }).click();
  for (const curve of ['累计损益', '每笔盈亏', '回撤', '权益']) await panel().getByRole('tab', { name: curve, exact: true }).click();
  await panel().locator('.analysis-plot').focus(); await page.keyboard.press('ArrowRight'); assert(await panel().locator('.analysis-tooltip').isVisible()); await download('导出曲线 CSV', 'curve.csv');
  await panel().getByRole('tab', { name: '表现', exact: true }).click(); for (const name of ['明细', '期刊', '基准', '保证金使用', '增长与衰退', '成交信号']) await panel().getByRole('tab', { name, exact: true }).click();
  await panel().getByRole('tab', { name: '交易统计', exact: true }).click(); for (const name of ['分布', '连续盈亏', '时间形态', '多空方向']) await panel().getByRole('tab', { name, exact: true }).click(); await page.screenshot({ path: out + '/trade-analysis-dark.png' });
  pass('filters-all-views-keyboard-hover-curve-export', true);
  await panel().getByRole('tab', { name: '概览', exact: true }).click(); await page.getByRole('button', { name: '切换深浅主题', exact: true }).click(); await page.screenshot({ path: out + '/overview-light.png' });
  await page.getByRole('button', { name: '还原交易分析高度', exact: true }).click(); await page.waitForTimeout(250); const resize = panel().getByRole('separator'), box = await resize.boundingBox(); await page.mouse.move(box.x + box.width / 2, box.y + 4); await page.mouse.down(); await page.mouse.move(box.x + box.width / 2, box.y - 100, { steps: 10 }); await page.mouse.up(); await page.waitForTimeout(250); assert((await panel().boundingBox()).height > 450);
  await page.getByRole('button', { name: '打开分屏布局与同步设置', exact: true }).click(); await page.getByRole('button', { name: '四窗网格', exact: true }).click(); await page.locator('.chart-sync-close').click(); await ready(); const fourIds = await instances(); assert.equal(fourIds.length, 4);
  await page.getByRole('button', { name: '关闭交易分析', exact: true }).click(); await page.getByRole('tab', { name: '交易分析', exact: true }).click(); await page.waitForTimeout(250); assert.deepEqual(await instances(), fourIds); assert.equal((await stats()).completedTrades, '2'); await page.screenshot({ path: out + '/four-pane-light.png' });
  await page.setViewportSize({ width: 1024, height: 768 }); await page.waitForTimeout(300); assert((await page.locator('.chart-card').boundingBox()).height >= 150); assert(await panel().getByRole('button', { name: '关闭交易分析', exact: true }).isVisible()); await page.screenshot({ path: out + '/compact-light.png' });
  pass('theme-resize-four-pane-close-reopen-small-viewport', fourIds); assert.deepEqual(errors, []); pass('complete', await stats()); await browser.close();
})().catch(async e => { console.error(e); errors.push(e.stack); pass('failed', page ? await stats().catch(() => null) : null); if (page) await page.screenshot({ path: out + '/failure.png' }); if (browser) await browser.close(); process.exit(1) });
