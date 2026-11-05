<!-- encoding: UTF-8 -->

# 全量交割单评估（assessment）流程

这条链专门消除原始 4,808 笔数据中 `not_assessed` 与 classification 互相依赖的问题。原始 `src/data/trades-all.json` 始终是只读输入；任何失败都不能覆盖它。

## 固定顺序

1. `full_trade_event_coverage.py` 只做扩容前诊断，不能授予 `available`。
2. 完成并发布最终 `history-v1` index 与它绑定的 bootstrap plan。
3. 运行 `assess_full_trade_dataset.py`。它直接消费原始 trades、最终 index、bootstrap plan，流式深检每个可绘制标的的六周期文件，并要求每笔 entry/exit 共 12 个事件桶全部命中。只有全局通过时才原子发布：
   - `validation/staging/trades-all.assessed.json`
   - `validation/staging/trades-all.assessed.manifest.json`
4. `build_full_history_classification.py` 消费上一步的 assessed 候选，不再消费原始 `not_assessed` 文件。classification 的 `tradesSha256` 绑定候选，`sourceTradesSha256` 绑定原始输入；bootstrap plan 仍绑定原始输入。
5. `validate_history_surface.py` 与 `validate_full_trade_events.py` 消费同一 assessed 候选和 classification，做最终独立复核。

## 状态语义

- `available`：标的可绘制，且 entry/exit 在 `1m/5m/15m/1h/4h/1d` 全部严格命中；没有任何必要事件例外。
- `full_history_unavailable`：仅用于有可重放终止证据的整个标的，或唯一保留的 `full:3513` 非法 exit 时间。原因写入 `marketStatusReason`。
- 负持仓时长：不重排、不丢事件。entry/exit 独立检查；两边 12 个桶都通过即可 `available`。
- AIDOGE 等工作簿价格为零：只跳过“交割价格与 K 线单位比”检查，六周期精确时间桶仍然全部必需。
- 缺 K 线、窗口外、frame 深检失败、价格单位冲突、未知非法时间：都是全局失败，不得借 `unavailable` 伪装或发布候选。
- `full:3513`：entry 仍正常验证；六个 exit 项保留为 `invalid_time_preserved`，整笔交易保持 unavailable。

## 不变量与审计

- 只允许修改顶层 market assessment 字段，以及 relationship 中的 `market_status`/`candle_relationship`。
- `canonicalKey=full:<sourceRowId>`、4,808 行、150 笔精选映射及所有金融字段逐笔保持。
- manifest 记录 source/index/plan SHA、精确输出 SHA/字节数、事件状态统计，以及精选集合 old -> new 状态变化和事件证据。
- 输出与 manifest 使用带回滚的双文件事务；校验、序列化或第二次 replace 失败时恢复原有文件，不能留下半对产物。

## 典型命令

```powershell
python validation/assess_full_trade_dataset.py `
  --expect-source-sha256 <原始trades SHA> `
  --expect-index-sha256 <最终index SHA> `
  --expect-plan-sha256 <bootstrap plan SHA>

python validation/build_full_history_classification.py
python validation/validate_history_surface.py
python validation/validate_full_trade_events.py
```

任何一步非零退出都停止；不得继续 classification、v2 转换或替换前端数据。

## 文件编码

本文档使用不带 BOM 的 UTF-8 编码保存。Windows PowerShell 读取时应显式指定编码：

```powershell
Get-Content -Raw -Encoding UTF8 validation/FULL_TRADE_ASSESSMENT_PIPELINE.md
```

若终端仍显示乱码，应先检查终端的输出编码；不要据此转码或覆盖源文件。
