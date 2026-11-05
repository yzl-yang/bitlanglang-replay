# TON v9 business-unavailable retry01 证据流程

这个独立工具只处理冻结的 5 个 TON 内部缺口，共 43 分钟。它不会写入或修改 history、market cache、stage、bootstrap、formal、canonicalizer，也不会继续 v8 执行。

当前没有可采用的 TON business-unavailable 正式产物。旧 `v1` collection 已完整采集，但在 identity validation 阶段失败；retry01 manifest 尚未写入，网络采集也尚未获得新的独立 GO。

## 旧失败 collection 的冻结 lineage

retry01 必须先只读重放以下旧 authority，不能把它当作新 evidence 使用：

- manifest：`validation/evidence/v9-ton-business-unavailable-20260815.manifest.json`
- manifest file：25,529 bytes，SHA-256 `3b2eefca6276dbd738fd4bdefc9bdd6c1deef8a382fbeaac2c0ba3c48ae464d9`
- manifest semantic SHA-256：`190a8986e85f32d7c5879447c6e1b58b4f402e685fb6d5cd5c143c68d05aaf65`
- evidence root：`validation/evidence/v9-ton-business-unavailable-20260815`
- closed inventory：26 raw + 26 receipts = 52 files，26,451 bytes
- tree SHA-256：`124303dc76a52009da02cd17430d046d5506696990a9775d2407ac158f63d4ef`
- collection coverage：26/26 完整；25 个 candidate payload 均合法
- failure phase：`identity-validation`
- exact error：`Bybit TONUSDT identity/base/quote/contract/status drifted`
- published artifacts：`report=false`、`policyContract=false`、`bundle=false`
- `artifactsAdopted=false`

唯一失败的 identity raw 是 986 bytes，SHA-256 `f5674df85430bd3c8bf028ff85bc49b7bf92ce0d9432971efd9a42c5ffbe5503`；receipt 是 840 bytes，SHA-256 `340d51d0ff6d0fd5f28fa69a93304d8c807bd4a730dc07eadb6140b42f1881a1`。它证明了：

```text
max gap end 1687472340000
  < launchTime 1693460834000
  < deliveryTime 1781514000000
  < response time 1786771974560
```

该行的 exact status 是 `Closed`，而旧 validator 只接受 `Trading`，因此旧 collection 的最终 disposition 只能是 `unresolved-review-required`。其 identity failure projection SHA-256 是 `b9c1134cfb95915c8f74bd6cc4b76e1fb0603d13ccce8f090f3a34c6cb2a48ec`。

## retry01 固定证据范围

每个缺口必须重新采集以下 5 个候选响应；任何缺失、重复、错标或返回任意 K 线数据都会失败：

1. OKX spot `TON-USDT`：HTTP 200，业务码 `51001`，envelope 只允许 `code`、`msg`、空 `data`；
2. Binance spot `TONUSDT`：成功响应，严格空数组 `[]`；
3. Binance linear `TONUSDT`：成功响应，严格空数组 `[]`；
4. Bybit spot `TONUSDT`：HTTP 200，业务码 `10001`，envelope 只允许 `retCode`、`retMsg`、空 `result`、空 `retExtInfo`、整数 `time`；
5. Bybit linear `TONUSDT`：成功响应，`result.list` 严格为空。

业务错误和严格空响应互斥：`51001`、`10001` 永远不能归类为 empty。解析业务码前会递归检查完整 payload；任何已知或未知 `data`、`list`、`rows`、`candles`、`klines`、`ohlc` 容器含内容，或任何嵌套值形似 K 线行，都会失败。错误 envelope 缺字段、增字段、字段类型漂移或夹带市场数据也不能进入 reviewed disposition。

另有且仅有一个共享 Bybit linear instrument identity 请求。唯一 `TONUSDT` 行必须精确满足：

- `baseCoin=TON`、`quoteCoin=USDT`、`settleCoin=USDT`
- `contractType=LinearPerpetual`
- `status=Closed`，大小写必须完全一致
- `launchTime="1693460834000"`
- `deliveryTime="1781514000000"`
- `isPreListing=false`
- `allGapEnds < launchTime < deliveryTime < response.time`

`Trading`、`closed`、字段缺失、不同时间、数字类型替代字符串、`0`，以及任意时间逆序都会失败关闭。

## 新 lineage 与不可复用边界

retry01 使用 TON 内部 `v2` manifest/policy/receipt/review/bundle schema；供 `plan-api-repair-v9` 消费的顶层 report 与 policy contract 仍分别保持 `v9-api-business-unavailable-evidence-report-v1` 和 `v9-api-business-unavailable-contract-v1`。

冻结的 retry01 policy SHA-256 是 `538b2cad1215d4e7b2fee0330cc1ca48c6e844a741eb0366d96bc51fedae0b6d`，production collection attempt ID 是 `b14a3a999c69ad53e492c4cccfcc623460f95348be21433880b3af0289af3023`。

每个新 request ID 都由 request 语义、policy SHA 和 superseded-attempt SHA 共同派生；collection attempt ID 再绑定 frozen v8 plan/result、policy、旧失败 lineage、5 个 gap owner 和全部 26 个新 request ID。每个 `v2` receipt 也必须同时绑定该 attempt ID 与 policy SHA。因此：

- 新旧 26 个 request ID 集合完全不相交；
- 旧 root、旧 manifest 名称和旧 `v1` receipts 不能用于 retry01；
- retry01 必须重新采集全部 26 个请求，不能复制或部分采用旧 raw/receipt；
- policy、attempt、request、receipt 或 superseded projection 任一漂移都会失败。

retry01 的唯一合法名称为：

- manifest：`validation/evidence/v9-ton-business-unavailable-20260815-retry01.manifest.json`
- evidence root：`validation/evidence/v9-ton-business-unavailable-20260815-retry01`

## 允许的离线操作

生成 retry01 manifest 本身不联网，但必须只写入上述新文件名；本轮实现与测试没有执行这条命令：

```powershell
python validation/build_v9_ton_business_unavailable_evidence.py manifest `
  --plan validation/staging/full-history-20260814-v8/api-repair-plan.json `
  --result validation/staging/full-history-20260814-v8/bounded-api-repair-report.json `
  --output validation/evidence/v9-ton-business-unavailable-20260815-retry01.manifest.json
```

离线定向测试：

```powershell
python -m unittest `
  validation.test_v9_ton_business_unavailable_evidence `
  validation.test_api_repair_v9_contract -v
```

测试包含旧 52-file tree 的真实只读重放、恶意 payload/字段漂移矩阵、lineage/attempt/policy/receipt 篡改、旧 root 复用拒绝，以及仅在临时目录中的完整 `review -> verify` E2E。

## 尚未授权的网络采集

在新的独立审查明确给出 GO 前，不得运行 `collect`。GO 后仍必须同时提供显式网络开关和可追溯的 GO reviewer；旧 collection 的 reviewer 或 raw artifacts 不构成 retry01 授权或证据。

```powershell
python validation/build_v9_ton_business_unavailable_evidence.py collect `
  --manifest validation/evidence/v9-ton-business-unavailable-20260815-retry01.manifest.json `
  --evidence-root validation/evidence/v9-ton-business-unavailable-20260815-retry01 `
  --allow-network `
  --independent-go-reviewer <independent-go-reviewer-id>
```

采集采用 raw-first 顺序：先不可变发布原始 HTTP body，再发布绑定 canonical/final URL、HTTP status、Content-Type、Content-Encoding、body SHA/bytes、attempt、policy 和 GO reviewer 的 receipt，最后才解析 JSON/业务码。重定向、非 200、非 JSON MIME、压缩编码、超限响应、部分 raw/receipt 对都会失败关闭。

停止条件：任何一个请求失败、出现部分 pair、identity 不满足 exact `Closed`/时间规则、closed inventory 多一项或少一项、目录身份变化，均立即停止；不得生成 reviewed report，也不得采用任何旧或部分 artifact。

## 离线复核、验证与 v9 接入

26 个新请求完整采集后，由不同于 GO reviewer 的复核者执行：

```powershell
python validation/build_v9_ton_business_unavailable_evidence.py review `
  --manifest validation/evidence/v9-ton-business-unavailable-20260815-retry01.manifest.json `
  --evidence-root validation/evidence/v9-ton-business-unavailable-20260815-retry01 `
  --reviewer <final-reviewer-id>

python validation/build_v9_ton_business_unavailable_evidence.py verify `
  --manifest validation/evidence/v9-ton-business-unavailable-20260815-retry01.manifest.json `
  --evidence-root validation/evidence/v9-ton-business-unavailable-20260815-retry01
```

最终目录必须是封闭清单：`raw/`、`receipts/`、`report.json`、`policy-contract.json`、`bundle.json`，不得存在额外文件、目录、symlink、junction 或 reparse point。`verify` 会稳定重开所有 raw/receipt 并复核目录与文件 identity，防止同名替换和 TOCTOU。

仅当 `verify` 完全通过后，才可把 `report.json` 交给 v9：

```powershell
python validation/orchestrate_full_history_stage.py plan-api-repair-v9 `
  <其余已审核参数> `
  --business-unavailable-evidence validation/evidence/v9-ton-business-unavailable-20260815-retry01/report.json `
  --expected-business-unavailable-evidence-sha256 <report-file-sha256>
```

该 report 只授权 v9 对原 OKX owner 的 5 个业务不可用 evidence-only probe；不会把任何候选交易所数据写入历史，也不会把业务错误伪装成空 K 线。
