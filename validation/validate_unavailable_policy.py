"""Validate the user-approved policy that unavailable market data is retained.

This is a derived-data contract check. It never changes the source workbook or
creates candles; it only adds an explicit status field to a policy-normalized
JSON artifact and updates the manifest/report with auditable counts.
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
VALIDATION = ROOT / "validation"
NORMALIZED = VALIDATION / "normalized"
REPORTS = VALIDATION / "reports"
TRADES_PATH = NORMALIZED / "trades_with_market.json"
COVERAGE_PATH = REPORTS / "market_coverage.json"
MANIFEST_PATH = NORMALIZED / "manifest.json"
POLICY_TRADES_PATH = NORMALIZED / "trades_with_policy.json"
POLICY_REPORT_PATH = REPORTS / "retained_unavailable_policy_report.md"

EXPECTED_UNAVAILABLE = {22, 86, 87, 89, 99, 138, 139, 143, 147}
INTERVALS = ["1m", "5m", "15m", "1h", "4h", "1d"]
SOURCES = {"okx", "binance", "bybit"}


def read_json(path: Path):
    return json.loads(path.read_text(encoding="utf-8"))


def write_json(path: Path, value) -> None:
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding="utf-8")


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def main() -> None:
    trades = read_json(TRADES_PATH)
    coverage_doc = read_json(COVERAGE_PATH)
    coverage = {row["id"]: row for row in coverage_doc["coverage"]}
    ids = [trade["id"] for trade in trades]
    duplicate_ids = sorted({item for item in ids if ids.count(item) > 1})
    coverage_ids = set(coverage)
    actual_unavailable = {item for item, row in coverage.items() if row["source"] is None}
    errors: list[str] = []
    if len(trades) != 150:
        errors.append(f"trade_count={len(trades)} expected 150")
    if len(set(ids)) != len(ids):
        errors.append(f"duplicate_ids={duplicate_ids}")
    if coverage_ids != set(ids):
        errors.append("coverage IDs do not equal trade IDs")
    if actual_unavailable != EXPECTED_UNAVAILABLE:
        errors.append(f"unavailable_ids={sorted(actual_unavailable)} expected={sorted(EXPECTED_UNAVAILABLE)}")

    policy_trades = []
    for trade in trades:
        item = dict(trade)
        row = coverage.get(trade["id"])
        if row is None:
            errors.append(f"missing coverage for id={trade['id']}")
            item["market_status"] = "unavailable"
            policy_trades.append(item)
            continue
        if row["source"] is None:
            item["market_status"] = "unavailable"
            if trade.get("market_source") is not None or trade.get("market_symbol") is not None:
                errors.append(f"unavailable id={trade['id']} has market source metadata")
            if row.get("intervals"):
                errors.append(f"unavailable id={trade['id']} has candle intervals")
            if "market_window_unavailable" not in row.get("flags", []):
                errors.append(f"unavailable id={trade['id']} lacks market_window_unavailable flag")
        else:
            item["market_status"] = "available"
            if row["source"] not in SOURCES or not row.get("market_symbol"):
                errors.append(f"available id={trade['id']} lacks valid source metadata")
            for interval in INTERVALS:
                event_rows = row.get("intervals", {}).get(interval, {})
                if any(event_rows.get(label, {}).get("count", 0) <= 0 for label in ["entry", "exit"]):
                    errors.append(f"available id={trade['id']} missing {interval} window")
        policy_trades.append(item)

    available_count = sum(item["market_status"] == "available" for item in policy_trades)
    unavailable_count = sum(item["market_status"] == "unavailable" for item in policy_trades)
    if (available_count, unavailable_count) != (141, 9):
        errors.append(f"status_counts=({available_count},{unavailable_count}) expected=(141,9)")
    write_json(POLICY_TRADES_PATH, policy_trades)

    status = "passed" if not errors else "stopped"
    generated = datetime.now(timezone.utc).isoformat()
    report = f"""# 第二个数据验证目标：行情不可用记录保留策略

## 结论

策略核验 **{status}**。150 笔交易均保留；141 笔标记为 `available`，9 笔标记为 `unavailable`。不可用记录不附带交易所来源、不附带 K 线周期资源，也没有通过插值或相近标的补造图表数据。

## 核验结果

| 契约 | 结果 |
|---|---:|
| 交易记录总数 | {len(policy_trades)} |
| 唯一序号 | {len(set(ids))} |
| 可用行情记录 | {available_count} |
| 行情不可用记录 | {unavailable_count} |
| 预期不可用序号是否完全一致 | {'是' if actual_unavailable == EXPECTED_UNAVAILABLE else '否'} |
| 可用记录六周期开平窗口 | {'141/141' if not errors else '存在失败'} |

## 行情不可用清单

`{', '.join(str(item) for item in sorted(actual_unavailable))}`（CSPR、STARL、USTC、CEL）。这些行仍可在左侧交易列表中出现、筛选和选中；图表区域必须显示“行情不可用”，不得显示伪造 K 线。

## 验证方法

- 对比 `trades_with_market.json`、`market_coverage.json` 和 Manifest 的 ID 集合与数量。
- 对 available 记录逐笔检查 OKX/Binance/Bybit 来源及 1m、5m、15m、1h、4h、1d 的开平窗口。
- 对 unavailable 记录逐笔检查空行情来源、空行情资源和 `market_window_unavailable` 标签。
- 保持源 Excel 只读；本次只生成派生的 `trades_with_policy.json`。

可重跑命令：

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File validation\\run_policy_validation.ps1
```

## 影响与后续

这项策略允许网站保留完整的 150 笔交易，同时把“可查看交易字段”和“可绘制 K 线”分开。目标一的行情发现问题不会被掩盖；MVP 必须至少测试一笔 available 和一笔 unavailable 的状态展示。

## 错误与停止条件

{'无。政策核验通过，可进入网站 MVP 数据契约设计。' if not errors else '\n'.join(f'- {error}' for error in errors)}

生成时间（UTC）：{generated}
"""
    POLICY_REPORT_PATH.write_text(report, encoding="utf-8")

    manifest = read_json(MANIFEST_PATH)
    manifest["data_policy"] = {
        "unavailable": "retain",
        "available_count": available_count,
        "unavailable_count": unavailable_count,
        "unavailable_trade_ids": sorted(actual_unavailable),
        "market_status_values": ["available", "unavailable"],
        "goal2_status": status,
    }
    manifest["gate"] = {
        "status": status,
        "reason": None if not errors else "policy_contract_failed",
        "goal2_allowed": not errors,
    }
    manifest.setdefault("artifacts", {})
    for path in [POLICY_TRADES_PATH, POLICY_REPORT_PATH]:
        manifest["artifacts"][str(path.relative_to(ROOT)).replace("\\", "/")] = {
            "sha256": sha256(path),
            "bytes": path.stat().st_size,
        }
    write_json(MANIFEST_PATH, manifest)
    print(json.dumps({"status": status, "available_count": available_count, "unavailable_count": unavailable_count, "errors": errors}, ensure_ascii=False, indent=2))
    if errors:
        raise SystemExit("STOP: unavailable policy contract failed")


if __name__ == "__main__":
    main()
