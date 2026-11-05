"""Build the durable validation report and a content-addressed manifest."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
VALIDATION = ROOT / "validation"
REPORTS = VALIDATION / "reports"
NORMALIZED = VALIDATION / "normalized"


def read_json(path: Path):
    return json.loads(path.read_text(encoding="utf-8"))


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def pct(value: int, denominator: int) -> str:
    return f"{value / denominator * 100:.1f}%" if denominator else "n/a"


def main() -> None:
    profile = read_json(REPORTS / "profile.json")
    trader_soul = read_json(REPORTS / "tradersoul_comparison.json")
    market = read_json(REPORTS / "market_coverage.json")
    unresolved_rows = [row for row in market["coverage"] if row["source"] is None]
    mismatch_flags = {
        "entry_price_mismatch": sum("entry_price_mismatch" in row["flags"] for row in market["coverage"]),
        "exit_price_mismatch": sum("exit_price_mismatch" in row["flags"] for row in market["coverage"]),
    }
    generated = datetime.now(timezone.utc).isoformat()
    source_sha = profile["source_sha256"]
    source_rows = ", ".join(f"{key}: {value}" for key, value in market["source_counts"].items())
    interval_rows = "\n".join(
        f"| `{key}` | {value} | {pct(value, profile['row_count'])} |"
        for key, value in market["interval_trade_window_counts"].items()
    )
    unresolved_table = "\n".join(
        f"| {row['id']} | `{row['symbol']}` | {row['flags'][0] if row['flags'] else 'unknown'} |"
        for row in unresolved_rows
    ) or "| — | — | none |"
    report = f"""# Bit浪浪 5%波动以上精选交割单：目标一数据验证报告

## 技术摘要

目标一**未通过，已按停止条件暂停网站开发**。Excel 工作表粒度为 150 笔交易，150 个唯一序号、无复合重复；按 `abs(收益率 ÷ 杠杆)` 计算，150/150 笔达到至少 5% 的实际波动口径。

时区验证确认 **UTC+8（北京时间）**：30 笔跨年份、方向和标的的可验证样本中 30/30 匹配 UTC+8，UTC、UTC+2、UTC+9 均为 0/30。TraderSoul 公共报告中另有 17 笔精确价格/方向重合样本，也只在 UTC+8 下同时满足开平时间 ±2 分钟。

行情窗口方面，141/150 笔在 OKX、Binance USDⓈ-M 或 Bybit 之一取得了开平两端窗口；9 笔在三家交易所均没有窗口，超过计划允许的 5 笔，因此不能安全进入目标二。可取得窗口但价格未落入 ±0.5% K 线范围的记录保留并标记为价格异常，不被静默删除。

## 关键证据

| 检查项 | 结果 | 判断 |
|---|---:|---|
| 有效交易记录 | {profile['row_count']} | 通过 |
| 唯一序号 | {profile['unique_id_count']}/{profile['row_count']} | 通过 |
| 复合重复记录 | {profile['duplicate_composite_count']} 组 | 通过 |
| 实际波动 ≥ 5% | {profile['actual_move']['at_least_5pct_count']}/{profile['row_count']} | 通过 |
| 时区样本 UTC+8 | {market['timezone']['scores']['UTC+8']}/{market['representative_count']} | 通过 |
| 有开平 K 线窗口 | {profile['row_count'] - market['unresolved_count']}/{profile['row_count']} | 通过但有异常标签 |
| 三家均无窗口 | {market['unresolved_count']}/{profile['row_count']} | **停止条件触发** |

行情来源分布为：{source_rows}。来源优先级严格执行 OKX → Binance → Bybit，回退来源在逐笔数据中保留。

### 六周期窗口覆盖

| 周期 | 有开平窗口的交易数 | 覆盖率 |
|---|---:|---:|
{interval_rows}

### 三家交易所均无窗口的交易

| Excel 序号 | 标的 | 原因 |
|---:|---|---|
{unresolved_table}

### 价格质量标签

- 开仓价未落入对应 1 分钟 K 线范围：{mismatch_flags['entry_price_mismatch']} 笔。
- 平仓价未落入对应 1 分钟 K 线范围：{mismatch_flags['exit_price_mismatch']} 笔。
- 这些记录仍保留行情窗口和来源，网站阶段必须显示质量提示，不能当作精确成交价验证通过。

## 数据范围与定义

- 源文件：`E:\\bit害害\\000交易\\1_2022.5~2024.6浪浪交易交割单数据3 (1).xlsx`。
- 工作表：`5%波动以上单子`。
- 数据粒度：一行代表一笔已开平交易；原始序号是候选主键。
- 实际波动：`abs(收益率 ÷ 杠杆倍数)`，不是杠杆后的收益率展示值。
- 行情窗口：按确认时区把 Excel 开平时间转换为 UTC，在对应交易所永续合约取得开平两端六周期紧邻窗口。
- 价格匹配容差：K 线高低点外扩 0.5%；本次报告将“有窗口但价格不匹配”与“完全无窗口”分开统计。

## 方法与可复现性

1. `validation/validate_dataset.py` 以只读模式解析工作表并生成标准化交易 JSON、代表样本和基础画像。
2. `validation/compare_tradersoul.py` 读取 TraderSoul 公共 `langlang` 报告，按标的、方向、开平价匹配并比较 UTC、UTC+2、UTC+8、UTC+9。
3. `validation/validate_market.py` 使用 OKX、Binance Futures、Bybit 公开历史 K 线接口，缓存每个请求并记录来源、窗口、匹配结果和失败原因。
4. `validation/generate_validation_report.py` 生成本报告和 Manifest。

参考站与公开接口：

- `https://replay.uenuo.com/`
- `https://tradersoul.cc/chart/public/langlang?entry=main`
- `https://tradersoul.cc/api/trade-report?trader=langlang&entry=main`
- `https://www.okx.com/api/v5/market/history-candles`
- `https://fapi.binance.com/fapi/v1/klines`
- `https://api.bybit.com/v5/market/kline`

重新运行命令：

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File validation\\run_validation.ps1
```

脚本优先使用当前工作区的 bundled Python；若运行环境不同，可先设置
`$env:CODEX_PYTHON` 指向带有 `openpyxl` 的 Python 可执行文件。

## 限制、异常与停止原因

- 9 笔交易对应的 CSPR、STARL、USTC、CEL 永续窗口在三家指定交易所均不可取得；可能是合约未上线、已下架或历史数据不再公开，当前不能推断原始成交来源。
- 30 笔有窗口交易仍有开平价与分钟 K 线范围不一致的情况；这可能来自成交均价、交易所差异、时间记录误差或合约切换，尚不能认定为数据错误。
- 参考站的通用代码注释提到 Tradify UTC+2 转换，但本项目采用逐笔公开报告和交易所 K 线的独立比对；该通用注释不替代本次 UTC+8 结论。
- 本阶段只验证数据，不判断交易策略优劣，不进入网站 UI 开发。

## 下一步建议

目标二暂缓。需要先对 9 笔无窗口交易做一次人工决策：补充原始交易所/行情文件、从用户确认的其他公开来源补齐，或明确把它们作为“无行情记录”保留并调整项目验收阈值。未得到这一决策前，不应把 150 笔标记为完整可绘图数据。

## 后续问题

- 9 笔无窗口交易是否存在用户可提供的原始交易所或 K 线导出？
- 价格不匹配记录是否需要保留成交均价校准字段，还是只在图表上显示质量提示？
- 如果接受 9 笔无行情记录保留，是否允许把目标二样本限制为 10 笔可验证交易？

生成时间（UTC）：{generated}
"""
    report_path = REPORTS / "data_validation_report.md"
    report_path.write_text(report, encoding="utf-8")

    artifacts = {}
    for path in [
        NORMALIZED / "trades.json",
        NORMALIZED / "representatives.json",
        NORMALIZED / "trades_with_market.json",
        REPORTS / "profile.json",
        REPORTS / "tradersoul_comparison.json",
        REPORTS / "market_coverage.json",
        report_path,
    ]:
        if path.exists():
            artifacts[str(path.relative_to(ROOT)).replace("\\", "/")] = {
                "sha256": sha256(path),
                "bytes": path.stat().st_size,
            }
    manifest = {
        "schema_version": "goal1-v1",
        "generated_at_utc": generated,
        "source": {
            "path": profile["source"],
            "sheet": profile["sheet"],
            "sha256": source_sha,
        },
        "trade_count": profile["row_count"],
        "confirmed_timezone": market["confirmed_timezone"],
        "timezone_evidence": market["timezone"],
        "market_sources": market["source_counts"],
        "reference_urls": [
            "https://replay.uenuo.com/",
            "https://tradersoul.cc/chart/public/langlang?entry=main",
            "https://tradersoul.cc/api/trade-report?trader=langlang&entry=main",
            "https://www.okx.com/api/v5/market/history-candles",
            "https://fapi.binance.com/fapi/v1/klines",
            "https://api.bybit.com/v5/market/kline",
        ],
        "interval_trade_window_counts": market["interval_trade_window_counts"],
        "unresolved_trade_ids": market["unresolved_trade_ids"],
        "quality_flag_counts": {
            "profile": profile["quality_flag_counts"],
            "market": {
                key: sum(key in row["flags"] for row in market["coverage"])
                for key in ["entry_price_mismatch", "exit_price_mismatch", "market_source_fallback", "market_window_unavailable"]
            },
        },
        "artifacts": artifacts,
        "gate": {
            "status": "stopped",
            "reason": "unresolved_market_over_5",
            "goal2_allowed": False,
        },
    }
    write_json_path = NORMALIZED / "manifest.json"
    write_json_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"report": str(report_path), "manifest": str(write_json_path), "gate": manifest["gate"]}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
