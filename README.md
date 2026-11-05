# Bit浪浪 5%波动以上精选交割单复盘网站

这是一个本地静态复盘站：150 笔精选交易、64 个标的，默认筛选「波动大于5%」。网站运行时只读取工作区内已验证的 JSON，不请求交易所，也不包含登录、实时行情或下单功能。

## 启动

在本目录打开 PowerShell：

```powershell
pnpm install
pnpm dev
```

访问 `http://127.0.0.1:4173/`。生产构建与预览：

```powershell
pnpm test
pnpm run build
pnpm preview
```

## 复盘交互

- 盘面占满主要视口；交易列表是可收回、半透明的浮动侧栏，不压缩 K 线。
- 图表左上角可直接切换标的，顶栏保留 `1m / 5m / 15m / 1h / 4h / 1d` 周期入口。
- 「全标记」只控制当前标的全部可绘制交易是否落到盘面；它不改变用户正在看的历史位置或精确/概览模式。点击标记会同步选中交易、侧栏卡片和 URL。
- 「全历史」单独进入全范围导航概览；「查看此处精确K线」可从概览任意位置钻取原周期数据，「聚焦选中」回到当前交割单。
- 精确视图拖到边缘会继续载入相邻历史，不会被限制在交割单附近窗口。
- 普通交易标记显示 `多 / 空 / 平`；只有同标的、同方向且持仓区间连续重叠的疑似加仓链才稳定编号为 `多① / 多②` 或 `空① / 空②`，平仓对应 `平① / 平②`。
- 侧栏卡片包含方向、标的、杠杆、USDT 收益、完整开仓日期时间、收益率、进出场均价、总手续费和最大持仓。
- 144 笔记录有可绘制行情；6 笔保留为「行情不可用」，不会生成伪造 K 线。

## 全历史数据架构

浏览器不再下载单个上百 MB 的 1 分钟 JSON：

- 每个可绘制标的从能够验证的最早来源开始，延伸到本次数据构建时可取得的最新完整 K 线；若合约已经停止交易，则诚实保留真实终点。它是带生成时间的完整静态快照，不冒充实时行情。
- 每个标的/周期的精确 K 线按约 150,000 根分块；单笔复盘初始只请求覆盖焦点与开平仓事件的分块，边缘导航仍按需渐进加载。
- 首屏只载入选中交易所在块及相邻块；最多常驻 7 块，拖到边缘再渐进载入。
- 「全历史」使用由原始 K 线严格聚合出的最多 5,000 柱导航概览；概览不跨真实行情缺口，并明确显示每柱最多汇总多少根原周期 K 线。
- 任意概览位置都能切回该处的精确原周期 K 线，所以概览不会替代或丢失完整历史。
- 图表实例在切筛选、开关侧栏和换主题时保持不销毁，用户已经拖到的视野不会无故重置。

## 主要文件

- `src/data/trades-150.json`：150 笔交易的轻量元数据，不把事件窗口 K 线打进首屏 JS。
- `public/data/history/`：数据修复与审计使用的 v1 原始历史，不进入网站交付包。
- `public-runtime/data/history-v2/`：网站实际读取的分块、概览和索引；精确行情按约 150,000 根 K 线分片，`frame.json` 仅用于审计，不进入生产部署包。
- `archive/history-v2-25000-original-20260819/`：本次结构优化前的 25,000 根分片运行树归档，不进入网站交付包，用于回滚和逐字节审计。
- `validation/build_symbol_history.py`：历史来源选择与有界重建。
- `validation/backfill_history_source_segments.py`：按真实首根和真实活跃状态规划同资产的最早来源、中段与最新尾段。
- 旧版本若已把其他交易所写入现有 K 线，来源策略迁移会返回 `source-policy-rebuild-required`；必须重新取得对应来源的 K 线后才能写入新的来源元数据，禁止只改标签。
- `validation/backfill_binance_archives.py` 与 `validation/backfill_okx_archives.py`：校验官方月包后低内存回填，不把月包或巨型历史整份载入内存。
- `validation/repair_history_gaps.py`：真实缺口补取；不插值、不复制邻近 K 线。
- `validation/derive_timeframes_from_1m.py`：从最终 1 分钟档案按 UTC 严格派生其余五周期，不跨真实缺口或来源边界。
- `validation/build_history_v2.py`：把已验证 v1 转为可恢复的 v2 分块。
- `validation/compact_history_v2.py`：在不改变 K 线数组内容的前提下，把已验证 v2 分块无损合并为较少的部署分片；输出前必须做独立等价性校验。
- `validation/validate_target4_data.py` 与 `validation/validate_history_v2.py`：深度数据验收。
- `validation/reports/target4_acceptance_report.md`：最终交互、数据、构建和已知边界记录。

## 数据重建

只有在修改历史数据后才需要运行：

```powershell
python validation/backfill_history_source_segments.py --timeframes 1m --workers 2
python validation/set_post_trade_tail.py --latest
python validation/finalize_history_terminals.py --timeframes 1m
python validation/finalize_history_terminals.py --timeframes 1m --apply
python validation/backfill_binance_archives.py --timeframes 1m --dry-run
python validation/backfill_binance_archives.py --timeframes 1m --workers 4
python validation/backfill_okx_archives.py --dry-run
python validation/backfill_okx_archives.py --workers 4
python validation/repair_history_gaps.py --timeframes 1m --workers 2
python validation/derive_timeframes_from_1m.py --timeframes 5m 15m 1h 4h 1d
python validation/repair_history_gaps.py --timeframes 5m 15m 1h 4h 1d --workers 2
python validation/validate_target4_data.py
python validation/build_history_v2.py --workers 2 --resume
python validation/validate_history_v2.py
```

原始 Excel 不会被修改，也不会复制到公开站点。盘面刻意不展示交易所名称、时区、数据质量或「需要留意」文案；这些证据只保留在验证报告中。
