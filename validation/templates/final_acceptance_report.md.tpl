# Bit浪浪交割单复盘网站最终验收报告

> 结论：**PASSED**  
> 报告生成时间：`${generated_at}`  
> 浏览器证据时间：`${browser_captured_at}`  
> 证据集合 SHA-256：`${evidence_bundle_sha256}`

本报告只汇总下列 SHA-256 绑定的机器验收证据。任一输入缺失、失败、`partial`、存在错误，或与当前产物 SHA 不一致时，生成器都会拒绝输出本报告。

## 验收结论

- 精选数据：`${curated_trade_count}` 笔，`${curated_symbol_count}` 个标的，六周期深度校验通过。
- 全量数据：`${full_trade_count}` 笔；`${full_event_count}` 个六周期进出场事件全部被接受，拒绝数为 `0`。
- 全量行情分类：`${dataset_base_count}` 个标的，其中可绘制 `${drawable_base_count}` 个、严格证据保留为行情不可用 `${unavailable_base_count}` 个。
- 完整行情表面：`${valid_frame_count}` / `${expected_frame_count}` 个六周期 frame 通过严格验证。
- history-v2：`${v2_symbol_count}` 个标的、`${v2_frame_count}` 个 frame、`${v2_candle_count}` 根 K 线、`${v2_chunk_count}` 个分块；`partial=false`。
- 生产 dist：`${dist_file_count}` 个 history-v2 文件、`${dist_artifact_count}` 个索引资产，runtime/dist 树差异为 `0`。
- 已评估全量交割单按需资产：`${lazy_asset_file}`，`${lazy_asset_bytes}` 字节；精选首屏浏览器请求数为 `0`，全量总数为 `${browser_full_trade_count}`。
- 浏览器场景：精选首屏、4,808 虚拟列表、全量深链接、同柱 picker、六周期 v2 网络、移动抽屉均通过。

## Gate 证据账本

| Gate | 原始状态 | 字节数 | JSON SHA-256 |
|---|---:|---:|---|
${gate_rows}

## 跨 Gate 不可变绑定

| 产物 | 字节数 | SHA-256 |
|---|---:|---|
${binding_rows}

分类、完整行情表面、全量事件、history-v2、dist、懒加载产物和浏览器证据均绑定到上表对应字节。报告不把未绑定的运行中数值写成完成事实。

## 精选行情已记录的缺口

下表是 Target 4 已通过其来源/缺口证明合同后仍明确记录的市场数据缺口，不代表无缺口，也不被本报告隐藏。

| 周期 | gap 数 | 缺失 K 线数 |
|---|---:|---:|
${curated_gap_rows}

精选交易中另有 `${curated_unavailable_trade_count}` 笔被明确记录为行情不可用。全量标的/事件层面的不可用范围以上述严格分类与事件证据为准。

## 浏览器验收硬门

- 精选首屏 canonical 交易：`${browser_curated_trade_key}`；未提前加载全量 JSON。
- 全量虚拟列表末笔：`${browser_last_trade_key}`；DOM 同时渲染不超过 60 行。
- 同柱聚合成员：`${picker_members}`。
- 六周期：`${timeframes}`；只接受匹配的 history-v2 2xx 网络证据。
- 移动视口：`${mobile_viewport}`；抽屉宽度 `${mobile_drawer_width}` px，无横向溢出且焦点恢复通过。

## 适用边界

该结论只适用于本报告所列 SHA-256 的输入与产物。任何重新评估、重新生成 classification/history-v2、重新 build、替换 dist 或交易 JSON 的操作都会使本报告失效，必须从全部 gate 和浏览器验收重新运行。
