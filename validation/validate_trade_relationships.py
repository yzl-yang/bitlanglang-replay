"""Validate ordinary-neighbor and scale-in relationship contracts."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[1]
NORMALIZED = ROOT / "validation" / "normalized"
REPORTS = ROOT / "validation" / "reports"
TRADES_PATH = NORMALIZED / "trades_with_policy.json"
MANIFEST_PATH = NORMALIZED / "manifest.json"
RELATION_PATH = NORMALIZED / "trade_relationships.json"
REPORT_PATH = REPORTS / "trade_relationship_validation_report.md"

CIRCLED = {
    1: "①", 2: "②", 3: "③", 4: "④", 5: "⑤", 6: "⑥", 7: "⑦", 8: "⑧", 9: "⑨", 10: "⑩",
    11: "⑪", 12: "⑫", 13: "⑬", 14: "⑭", 15: "⑮", 16: "⑯", 17: "⑰", 18: "⑱", 19: "⑲", 20: "⑳",
}


def read_json(path: Path):
    return json.loads(path.read_text(encoding="utf-8"))


def write_json(path: Path, value: Any) -> None:
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding="utf-8")


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def parse_time(value: str) -> datetime:
    return datetime.fromisoformat(value)


def label(side: str, index: int, opening: bool) -> str:
    number = CIRCLED.get(index, str(index))
    return (side if opening else "平") + number


def discover_chains(trades: list[dict[str, Any]]) -> list[list[dict[str, Any]]]:
    """Find contiguous same-symbol/same-side chains with active overlap."""
    chains: list[list[dict[str, Any]]] = []
    i = 0
    while i < len(trades) - 1:
        first = trades[i]
        group = [first]
        max_exit = parse_time(first["exit_time_excel"])
        j = i + 1
        while j < len(trades):
            current = trades[j]
            if current["symbol"] != first["symbol"] or current["side"] != first["side"]:
                break
            if parse_time(current["entry_time_excel"]) > max_exit:
                break
            group.append(current)
            max_exit = max(max_exit, parse_time(current["exit_time_excel"]))
            j += 1
        if len(group) >= 2:
            chains.append(group)
            i = j
        else:
            i += 1
    return chains


def build_relationship_index(trades: list[dict[str, Any]]) -> tuple[list[list[dict[str, Any]]], dict[str, Any]]:
    chains = discover_chains(trades)
    chain_by_id: dict[int, tuple[int, int]] = {}
    for chain_number, chain in enumerate(chains, start=1):
        for position, trade in enumerate(chain, start=1):
            chain_by_id[int(trade["id"])] = (chain_number, position)
    index: dict[str, Any] = {}
    for trade in trades:
        trade_id = int(trade["id"])
        if trade_id in chain_by_id:
            chain_number, position = chain_by_id[trade_id]
            entry_label = label(trade["side"], position, True)
            exit_label = label(trade["side"], position, False)
            relationship = "scale_in_chain"
        else:
            chain_number = None
            entry_label = trade["side"]
            exit_label = "平"
            relationship = "ordinary_neighbor"
        market_status = trade.get("market_status", "unavailable" if trade.get("market_source") is None else "available")
        index[str(trade_id)] = {
            "trade_id": trade_id,
            "relationship": relationship,
            "chain_number": chain_number,
            "entry_label": entry_label,
            "exit_label": exit_label,
            "paired_trade_id": trade_id,
            "click_target_id": trade_id,
            "market_status": market_status,
            "candle_relationship": "available" if market_status == "available" else None,
        }
    return chains, index


def fixture_trade(trade_id: int, symbol: str, side: str, entry: str, exit_time: str, market_status: str = "available") -> dict[str, Any]:
    return {
        "id": trade_id,
        "symbol": symbol,
        "side": side,
        "entry_time_excel": f"2024-01-01 {entry}:00",
        "exit_time_excel": f"2024-01-01 {exit_time}:00",
        "market_status": market_status,
        "market_source": "okx" if market_status == "available" else None,
        "market_symbol": f"{symbol}-USDT-SWAP" if market_status == "available" else None,
    }


def run_fixtures() -> dict[str, Any]:
    cases: list[dict[str, Any]] = []

    overlap = [
        fixture_trade(1, "AAA", "多", "10:00", "12:00"),
        fixture_trade(2, "AAA", "多", "11:00", "13:00"),
    ]
    chains, _ = build_relationship_index(overlap)
    cases.append({"name": "连续同向持仓重叠", "expected": [[1, 2]], "actual": [[t["id"] for t in chain] for chain in chains]})

    non_overlap = [
        fixture_trade(1, "AAA", "多", "10:00", "10:30"),
        fixture_trade(2, "AAA", "多", "11:00", "12:00"),
    ]
    chains, index = build_relationship_index(non_overlap)
    cases.append({"name": "连续但上一笔已平仓", "expected": [], "actual": [[t["id"] for t in chain] for chain in chains], "labels": [index["1"]["entry_label"], index["2"]["entry_label"]]})

    reverse = [
        fixture_trade(1, "AAA", "多", "10:00", "12:00"),
        fixture_trade(2, "AAA", "空", "11:00", "13:00"),
    ]
    chains, _ = build_relationship_index(reverse)
    cases.append({"name": "同标的反向", "expected": [], "actual": [[t["id"] for t in chain] for chain in chains]})

    symbol_switch = [
        fixture_trade(1, "AAA", "多", "10:00", "12:00"),
        fixture_trade(2, "BBB", "多", "11:00", "13:00"),
        fixture_trade(3, "AAA", "多", "11:30", "14:00"),
    ]
    chains, _ = build_relationship_index(symbol_switch)
    cases.append({"name": "换标的打断", "expected": [], "actual": [[t["id"] for t in chain] for chain in chains]})

    chain_three = [
        fixture_trade(1, "AAA", "多", "10:00", "14:00"),
        fixture_trade(2, "AAA", "多", "11:00", "12:00"),
        fixture_trade(3, "AAA", "多", "12:30", "13:00"),
    ]
    chains, _ = build_relationship_index(chain_three)
    cases.append({"name": "三笔链式重叠（第三笔与上一笔不重叠但链仍活跃）", "expected": [[1, 2, 3]], "actual": [[t["id"] for t in chain] for chain in chains]})

    unavailable = [
        fixture_trade(1, "AAA", "多", "10:00", "12:00", "unavailable"),
        fixture_trade(2, "AAA", "多", "11:00", "13:00", "unavailable"),
    ]
    chains, index = build_relationship_index(unavailable)
    cases.append({"name": "行情不可用不生成 candle relationship", "expected_candle_relationships": [None, None], "actual_candle_relationships": [index["1"]["candle_relationship"], index["2"]["candle_relationship"]]})

    long_chain = [fixture_trade(i, "AAA", "多", "10:00", "23:59") for i in range(1, 22)]
    chains, index = build_relationship_index(long_chain)
    cases.append({"name": "超过 20 笔使用普通数字", "expected": ["多⑳", "多21"], "actual": [index["20"]["entry_label"], index["21"]["entry_label"]]})

    failures = []
    for case in cases:
        for key in ["expected", "expected_candle_relationships"]:
            if key in case:
                actual_key = "actual" if key == "expected" else "actual_candle_relationships"
                if case[key] != case[actual_key]:
                    failures.append({"case": case["name"], "expected": case[key], "actual": case[actual_key]})
    return {"case_count": len(cases), "passed_count": len(cases) - len(failures), "failures": failures, "cases": cases}


def main() -> None:
    trades = read_json(TRADES_PATH)
    chains, index = build_relationship_index(trades)
    fixture_result = run_fixtures()
    ids = [int(trade["id"]) for trade in trades]
    real_errors = []
    if len(trades) != 150:
        real_errors.append(f"trade_count={len(trades)} expected 150")
    if len(set(ids)) != len(ids):
        real_errors.append("real trade IDs are not unique")
    unavailable_ids = {int(trade["id"]) for trade in trades if trade.get("market_status") == "unavailable"}
    if any(index[str(trade_id)]["candle_relationship"] is not None for trade_id in unavailable_ids):
        real_errors.append("unavailable trade has candle relationship")
    if any(item["relationship"] == "scale_in_chain" for item in index.values()):
        real_errors.append("real curated data unexpectedly contains a scale-in chain; inspect before UI implementation")
    errors = real_errors + fixture_result["failures"]
    status = "passed" if not errors else "stopped"
    relationship_doc = {
        "schema_version": "relationship-v1",
        "source": "validation/normalized/trades_with_policy.json",
        "trade_count": len(trades),
        "chain_count": len(chains),
        "chains": [
            {"chain_number": number, "trade_ids": [int(trade["id"]) for trade in chain]}
            for number, chain in enumerate(chains, start=1)
        ],
        "index": index,
        "ordinary_neighbor_rule": "多/空/平 without visible-window numbering",
        "scale_in_rule": "contiguous original order, same symbol and side, next entry <= active chain max exit",
        "status": status,
    }
    write_json(RELATION_PATH, relationship_doc)
    generated = datetime.now(timezone.utc).isoformat()
    report = f"""# 第三个数据验证目标：交易关系与复盘交互数据契约

## 结论

关系契约核验 **{status}**。真实 150 笔交易均保留且 ID 唯一；当前真实数据没有符合“连续、同标的、同方向、持仓重叠”条件的加仓链，因此真实关系索引没有编号链。独立夹具覆盖了 7 个正反例。

## 真实数据结果

| 检查项 | 结果 |
|---|---:|
| 交易数 | {len(trades)} |
| 唯一 ID | {len(set(ids))} |
| 真实疑似加仓链 | {len(chains)} |
| 普通邻单默认规则 | `多/空/平`，不按窗口排序编号 |
| unavailable candle relationship | 0 |

真实关系索引：`validation/normalized/trade_relationships.json`。

## 规则验证夹具

| 夹具 | 结果 |
|---|---|
""" + "\n".join(
        f"| {case['name']} | {'通过' if not any(f['case'] == case['name'] for f in fixture_result['failures']) else '失败'} |"
        for case in fixture_result["cases"]
    ) + f"""

关键规则：后一笔开仓时间可以与紧挨着的上一笔不同；只要当前链中仍有任意一笔未平仓，就继续归入同一加仓链。上一链全部平仓后再开的同标的交易仍是普通邻单。

## 验证方法

- 使用 Excel 原始顺序，不按可见窗口、筛选结果或图表排序重排。
- `后一笔开仓时间 <= 当前链最晚平仓时间` 视为分钟精度下仍有活跃重叠。
- 普通邻单为无编号关系；疑似加仓链按原始顺序编号，1–20 使用带圈数字，21 起使用普通数字。
- unavailable 记录允许被选中，但 `candle_relationship=null`。

## 可重跑与限制

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File validation\\run_relationship_validation.ps1
```

本目标只验证关系数据，不验证图表库的点击命中、视觉高亮或浏览器 URL；这些属于网站 MVP 验收。{('++停止原因：' + '; '.join(errors)) if errors else ''}

生成时间（UTC）：{generated}
"""
    REPORT_PATH.write_text(report, encoding="utf-8")

    manifest = read_json(MANIFEST_PATH)
    manifest["relationship_validation"] = {
        "status": status,
        "chain_count": len(chains),
        "fixture_case_count": fixture_result["case_count"],
        "fixture_passed_count": fixture_result["passed_count"],
        "relationship_artifact": "validation/normalized/trade_relationships.json",
        "ordinary_neighbor_label_rule": "多/空/平",
        "scale_in_rule": "contiguous same-symbol same-side active-overlap chain",
    }
    manifest.setdefault("artifacts", {})
    for path in [RELATION_PATH, REPORT_PATH]:
        manifest["artifacts"][str(path.relative_to(ROOT)).replace("\\", "/")] = {
            "sha256": sha256(path),
            "bytes": path.stat().st_size,
        }
    manifest["gate"]["relationship_goal_allowed"] = not errors
    write_json(MANIFEST_PATH, manifest)
    print(json.dumps({"status": status, "real_chain_count": len(chains), "fixture_case_count": fixture_result["case_count"], "fixture_passed_count": fixture_result["passed_count"], "errors": errors}, ensure_ascii=False, indent=2))
    if errors:
        raise SystemExit("STOP: relationship contract failed")


if __name__ == "__main__":
    main()
