<!-- encoding: UTF-8 -->

# 最终交付数据/验证总控

`final_delivery_pipeline.py` 只串联已经存在的离线构建与验证门。它不下载行情、不修复 K 线、不刷新快照，也不覆盖不可变的原始导入文件。任一步退出非零、报告状态不符、输入漂移或输出 SHA 漂移，后续步骤都会停止。

## 固定顺序

| 顺序 | 步骤 | 通过条件 |
|---:|---|---|
| 1 | `assessment` | 原始 4,808 笔 + 最终 v1 index + bootstrap plan 的 SHA 均匹配；assessed candidate/manifest 成对发布；报告 `passed` |
| 2 | `classification` | 明确消费 assessed candidate；同时绑定 candidate、原始 trades、index、plan、assessment manifest |
| 3 | `history_surface` | 所有可绘制标的的六周期 v1 表面深检通过 |
| 4 | `full_trade_events` | 全量 entry/exit 六周期事件合同通过 |
| 5 | `curated_target4` | 精选 150 笔、历史 144/行情不可用 6 笔及六周期回归通过 |
| 6 | `history_v2_build` | 使用 `--resume` 构建完整而非 partial 的 v2 index |
| 7 | `history_v2_validate` | v2 chunks、overview、frame manifest 与 v1 源逐项深检；stdout 固化为 `history_v2_validation.json` |
| 8 | `history_v2_prune` | 仅在显式确认后删除旧 generation；不能有比 index 更新而被延迟处理的 generation |
| 9 | `publish_assessed_dataset` | 原子发布 assessed candidate 的字节副本到独立前端源 `src/data/trades-all.assessed.json`；原始 `trades-all.json` 保持不变 |
| 10 | `validate_published_assessed_dataset` | 独立复核前端源与 candidate/assessment manifest 严格一致，且不含 `not_assessed` |
| 11 | `frontend_test` | `pnpm test` 退出 0 |
| 12 | `frontend_build` | `pnpm build` 退出 0，并产生唯一的 hashed `trades-all` 资源 |
| 13 | `dist_history_validate` | dist history-v2 与已验证 runtime 的可部署行情资产完全一致；仅排除运行时不读取的 `frame.json` 审计清单 |
| 14 | `dist_trade_asset_validate` | dist 的 lazy full-trade JSON 与独立 assessed 前端源字节/SHA 完全一致，且没有泄漏回首屏 JS/CSS |

发布器将 assessed candidate 原字节复制到独立的 `src/data/trades-all.assessed.json`，并与发布报告做带回滚的双文件事务；`src/data/trades-all.json` 及其原始 manifest/SHA 始终不变。前端/Vite 必须只从这个独立 assessed 文件打包全量 lazy asset；最后的 dist gate 也只以该文件为发布源，因此不会出现“验证 A、网站打包 B”的假绿。

## Dry run

```powershell
python validation/final_delivery_pipeline.py --dry-run
```

Dry run 会：

- 严格读取 UTF-8 JSON；
- 对原始 trades、最终 index、bootstrap plan、精选输入、所有 index 引用的 v1 K 线、引用的不可用证据缓存、前端/验证代码和工具二进制计算 SHA-256；
- 打印每一步的 argv 数组与 Windows 可复制命令行；
- 用 `<sha256:assessment.output>` 明示只能在第 1 步成功后获得的 candidate SHA；
- 不创建 journal、report、staging、runtime 或 dist 文件。

由于输入冻结包含完整 v1 K 线树，真实仓库上的 dry run 也会进行一次只读全树哈希，可能耗时较长；它仍不会执行 assessment、v2 转换或前端构建。

`src/data/trades-all.assessed.json` 是唯一一个在总控中有指定 producer 的生成输入：初始状态仍被记录，但第 9 步必须把它替换为已锁定 candidate 的精确字节，随后 journal 更新其文件指纹；除此之外的冻结输入在整个运行中都不得变化。

## 真实运行与恢复

首次运行必须显式承认 prune 的删除动作：

```powershell
python validation/final_delivery_pipeline.py `
  --workers 4 `
  --apply-prune
```

默认 journal：

`validation/reports/final_delivery_pipeline.json`

中断或某一步失败后，只能用相同 workspace、相同 `--workers` 和相同冻结输入恢复：

```powershell
python validation/final_delivery_pipeline.py `
  --workers 4 `
  --apply-prune `
  --resume
```

恢复不会相信一个简单的步骤名称：

- journal 的 `schemaVersion`、workspace、选项和完整 `inputsSha256` 必须相同；
- 已通过步骤的命令和输出 SHA 必须仍完全一致；
- v2 build 及之后的步骤必定重新进入；build 自身使用 frame checkpoint 的 `--resume`，随后重新深检、prune、测试、构建与 dist 验证；
- 最终发布前再次对冻结输入做完整 SHA 复核。

## Journal 和证据

Journal schema 为 `final-delivery-pipeline-v1`。核心字段：

- `status`: `running` / `failed` / `passed`；
- `runId`, `createdAt`, `updatedAt`, `completedAt`；
- `inputsSha256` 与分组的 `inputs.sourceFiles/historyFiles/evidenceFiles/codeFiles/toolFiles`；
- `steps[].command`、每次 `attempts`、退出码、stdout/stderr 尾部、输出文件 SHA；
- `failedStep` 与 `error`；
- 仅全绿后生成的 `releaseArtifacts.files` 和 `artifactSetSha256`。

额外固化的机器报告：

- `validation/reports/history_v2_build.json`
- `validation/reports/history_v2_validation.json`
- `validation/reports/history_v2_prune.json`
- `validation/reports/assessed_trade_frontend_publish.json`
- `validation/reports/published_assessed_dataset_validation.json`
- `validation/reports/target4_dist_validation.json`
- `validation/reports/dist_trade_lazy_asset_validation.json`

Journal 与上述 stdout 报告都使用同目录临时文件 + `os.replace` 原子写入。失败时保留最近一次可解析的状态，且不会继续下一步。

## 明确禁止

- 命令表不得出现 `set_post_trade_tail.py`、`--allow-network` 或 `--apply-plan`；
- 总控不调用 bootstrap、archive、REST 修复或任何 snapshot 刷新；
- `--dry-run` 不写磁盘；
- 不带 `--apply-prune` 的真实运行在创建 journal 前直接拒绝；
- `publish_assessed_dataset` 只能写独立的 assessed 前端源，不覆盖原始导入数据；随后必须再过独立 publication validator；
- dist full-trade gate 的 `--source` 固定为独立 assessed 前端源，不允许退回原始 `not_assessed` bundle。
