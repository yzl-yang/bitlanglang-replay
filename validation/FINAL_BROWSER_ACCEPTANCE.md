# 最终浏览器验收：Vite Preview + 双数据集 + 六周期

本清单只用于正式 `dist` 已生成后的最终浏览器验收。它不会生成、修复或替换任何行情数据。验收必须针对 Vite 的生产预览服务器；`validation/serve_final.mjs`、`vite dev`、Python 文件服务器等都不是合格服务器。

## 1. 前置条件与启动方式

先在项目根目录执行静态硬门。任意命令非零退出，立即停止，不进入浏览器验收。

```powershell
python validation/validate_dist_trade_lazy_asset.py
python validation/validate_dist_history.py
```

然后在独立终端启动唯一允许的服务器：

```powershell
.\node_modules\.bin\vite.cmd preview --host 127.0.0.1 --port 4173 --strictPort
```

必须保留完整启动命令作为证据。端口被占用、进程不是 Vite Preview、页面实际 origin 不是 `http://127.0.0.1:4173`，均判失败。

在每个新浏览器上下文中，应先接入浏览器的 console、page error、request/response、request failed 监听，再导航。Performance Resource Timing 只能作补充，因为缓存命中时它可能不给出 HTTP 状态码。

可把 [`browser_acceptance_probe.js`](./browser_acceptance_probe.js) 整段注入当前页面。注入后通过 `window.__langlangAcceptance` 调用以下只读快照或操作：

```javascript
window.__langlangAcceptance.snapshot('label')
window.__langlangAcceptance.clickDataset('all')
window.__langlangAcceptance.clickDataset('curated-5pct')
window.__langlangAcceptance.clickTimeframe('1m')
window.__langlangAcceptance.clickFullHistory()
window.__langlangAcceptance.scrollTradeListToEnd()
window.__langlangAcceptance.clickLastRenderedTrade()
window.__langlangAcceptance.clickPickerButton(1)
window.__langlangAcceptance.openDrawer()
window.__langlangAcceptance.closeDrawerWithEscape()
window.__langlangAcceptance.clickDrawerBackdrop()
```

探针不模拟接口、不修改应用状态、不绕过 UI，只收集 DOM/Resource Timing 并触发真实点击。每次重新导航后都需重新注入。

## 2. 场景 A：精选首屏不得加载 8 MB 全量包

使用新的无缓存上下文访问：

```text
http://127.0.0.1:4173/?dataset=curated-5pct&trade=1&tf=1h&markers=focused&view=focus&drawer=open
```

等待图表从 loading 进入可交互状态后取快照。必须同时满足：

- `trade=1` 被规范化成 URL 和选中项均为 `full:34`；
- 当前数据集为 `curated-5pct`，总数恰为 150；
- DOM 实际渲染交易行在 1–60 之间；
- 从首个 document request 到稳定状态，`trades-all.assessed-*.json` 请求数为 0；
- 图表已就绪，无错误遮罩；
- console error、未捕获 page error、request failed 均为 0。

若首屏请求了全量 JSON，即使来自缓存或请求成功，也判失败。

## 3. 场景 B：全量 4,808、虚拟列表和成功缓存

在场景 A 的同一页面按 UI 点击“全部交割单”，不要改 URL 或直接调用应用内部状态。需观察到 loading 状态，再等待完成。

必须同时满足：

- 当前数据集为 `all`，总数恰为 4,808；
- `trades-all.assessed-<hash>.json` 仅有一次 2xx 请求，且 URL 位于同一 Vite Preview origin；
- 可见 DOM 交易行始终不超过 60，不能一次渲染 4,808 行；
- 所有 canonical key 唯一；
- 把列表滚至末尾后，最后一行是 `full:4808`；点击后该行被选中，URL 仍使用 `full:4808`；
- 切回“5%波动以上精选”，再切回“全部交割单”，累计全量 JSON 请求数仍为 1，证明成功结果使用内存缓存；
- 全程无 console/page/request failure。

资源监听必须去重同一请求的 request/response 事件，但不能把第二次真实网络请求去重掉。

## 4. 场景 C：全量深链接与加载状态

另开新的无缓存上下文，监听器必须在导航前安装：

```text
http://127.0.0.1:4173/?dataset=all&trade=full%3A4808&tf=1h&markers=focused&view=focus&drawer=open
```

必须捕获到 loading 状态，之后总数为 4,808，选中项与 URL 均保留 `full:4808`，并且全量 JSON 恰有一次 2xx 请求。不能先错误选中精选单、把深链接改写为别的 key，或无限 loading。

## 5. 场景 D：同柱聚合 marker picker

使用固定夹具：

```text
http://127.0.0.1:4173/?dataset=curated-5pct&trade=full%3A44&tf=4h&markers=all&view=focus&drawer=closed
```

等待 LUNA/4h 精确 K 线就绪。marker 位于 canvas，无法用稳定 DOM selector 精确定位；这里唯一允许的人工辅助是先截图，在 canvas 上点击可见的 `多×2` 或 `平×2` 聚合 marker。点击后的 DOM 验收仍必须自动读取：

- picker 标题保持所点击的 `多×2` 或 `平×2`；
- picker 恰有 2 个成员，canonical keys 必须是 `full:44` 与 `full:47`；
- 点击非当前成员后选中项切换到对应 canonical key；
- URL 同步更新，picker 随即关闭；
- 不能用“左侧卡片点击”替代 canvas marker 点击。

保留点击前 canvas 截图、picker 展开截图、选择后 URL/DOM 快照。

## 6. 场景 E：六周期 v2 网络合同

仍使用 LUNA。先清空本场景的网络记录，然后通过 UI 依次点击：`1m`、`5m`、`15m`、`1h`、`4h`、`1d`。每次都等精确 K 线完成后再进入下一周期。

每个周期必须满足：

- 图表可交互、无 error overlay；
- 至少一个 2xx 请求匹配 `/data/history-v2/LUNA/<timeframe>/*.json`；
- 请求路径不能落入旧版 `/data/history/`；
- 任何 v2 index、overview、chunk 请求均不得 3xx/4xx/5xx 或 request failed。

六周期完成后点击“全历史”，等待“全历史导航概览”就绪，并确认实际请求了当前 LUNA/周期的 v2 overview 资源。缺任一周期、以其他周期数据冒充、只验证 tab 存在而不验证网络，均判失败。

## 7. 场景 F：390×844 移动抽屉

在新页面把 viewport 设为 `390×844`，访问：

```text
http://127.0.0.1:4173/?dataset=curated-5pct&trade=full%3A44&tf=1h&markers=focused&view=focus&drawer=closed
```

必须同时满足：

- 初始抽屉关闭，图表使用视口主区域，`documentElement.scrollWidth <= innerWidth`；
- 真实点击抽屉 toggle 后抽屉打开，backdrop 可见，焦点进入抽屉；
- 抽屉宽度不超过 `min(92vw, 360px) + 1px`；390 px 视口下即不超过 359.8 px；
- 发送 Escape 后抽屉关闭，焦点回到 toggle；
- 截图中不得出现正文横向溢出、抽屉无法关闭或图表被永久压窄。

建议再重开一次抽屉并点击 backdrop，确认同样能关闭；这是补充检查，不替代 Escape/焦点恢复硬门。

## 8. 证据文件与 SHA 绑定

把浏览器监听结果、探针快照和布尔判断整理为：

```text
validation/reports/final_browser_acceptance.json
```

其 schema 必须为 `final-browser-acceptance-v1`。完整字段合同以 [`test_browser_acceptance_contract.py`](./test_browser_acceptance_contract.py) 中的 `valid_report` 固定夹具为准，不得删除字段或用主观文字代替布尔值/请求数组。

在浏览器验收完成后、执行合同校验前，记录当前产物 SHA：

```powershell
$lazyAssets = @(Get-ChildItem -LiteralPath .\dist\assets -Filter 'trades-all.assessed-*.json' -File)
if ($lazyAssets.Count -ne 1) { throw "expected exactly one hashed trades-all asset, got $($lazyAssets.Count)" }
[ordered]@{
  distIndexSha256       = (Get-FileHash -Algorithm SHA256 -LiteralPath .\dist\index.html).Hash.ToLowerInvariant()
  lazyTradeAssetSha256  = (Get-FileHash -Algorithm SHA256 -LiteralPath $lazyAssets[0].FullName).Hash.ToLowerInvariant()
  historyV2IndexSha256  = (Get-FileHash -Algorithm SHA256 -LiteralPath .\dist\data\history-v2\index.json).Hash.ToLowerInvariant()
  sourceTradesSha256    = (Get-FileHash -Algorithm SHA256 -LiteralPath .\src\data\trades-all.assessed.json).Hash.ToLowerInvariant()
} | ConvertTo-Json
```

把四个值原样写入 `artifactBindings`。合同校验会重新读取当前文件并逐字节计算 SHA，因此浏览器跑完后又 build、替换数据或修改 dist，旧证据必然失败，必须完整重跑浏览器验收。

执行最终合同：

```powershell
python validation/browser_acceptance_contract.py `
  --input validation/reports/final_browser_acceptance.json `
  --dist dist `
  --source src/data/trades-all.assessed.json `
  --output validation/reports/final_browser_acceptance_validation.json
```

只有进程退出码为 0 且输出 `status: passed`、`errorCount: 0` 才算浏览器验收完成。

## 9. Fail-closed 停止条件

遇到下列任一情况，停止并保留证据，不得把该轮标记完成：

- 不是 Vite Preview，或 origin/端口不符；
- SHA 目标缺失、多于一份、与浏览器验收时的产物不一致；
- 精选首屏提前请求全量包；全量包失败、重复请求或不是 4,808 笔；
- 交易列表 DOM 超过 60 行、末笔不是 `full:4808`、canonical key 重复；
- 聚合 picker 缺成员、成员不是 `full:44/full:47`、URL 不更新；
- 任一周期不走匹配的 history-v2 2xx 资源，或出现 legacy history 请求；
- 移动抽屉宽度/焦点/关闭/横向溢出任一不合格；
- 任一 console error、未捕获 page error、request failure、非 2xx 行情请求；
- 监听器安装过晚、证据不完整、重载后探针未重新注入；
- 最终合同脚本非零退出。

失败后只修复根因；修复并重新 build 后，从静态硬门和场景 A 开始整套重跑，不能拼接不同 build 的截图或网络记录。
