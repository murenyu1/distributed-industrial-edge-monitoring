#!/usr/bin/env python3
"""Independently recompute M3 event identity, pairing and fixed-input checks."""
import argparse
import json
from pathlib import Path
import sys

from verify_m0 import save_json
from verify_m1 import require


def check(directory):
    rows = json.loads((directory / "alarms-final.json").read_text())
    observations = [json.loads(line) for line in (directory / "alarm-observations.jsonl").read_text().splitlines()]
    require(rows and observations, "缺少告警原始证据")
    ids = [r["alarm_id"] for r in rows]
    require(len(ids) == len(set(ids)), "alarm_id重复")
    initial = {}
    recovered = set()
    for observation in observations:
        for r in observation["rows"]:
            identity = (r["device_id"], r["point_id"], r["kind"], r["occurred_at"], r["trigger_value"])
            require(r["alarm_id"] not in initial or initial[r["alarm_id"]] == identity,
                    "同一alarm_id发生字段变化")
            initial[r["alarm_id"]] = identity
            if r["alarm_id"] in recovered:
                require(r["recovered_at"] is not None, "已恢复事件重新活动")
            if r["recovered_at"] is not None:
                recovered.add(r["alarm_id"])
                require(bool(r["recovery_reason"]), "恢复原因缺失")
    numeric = [r for r in rows if r["kind"] in ("high", "low")]
    require(len(numeric) == 3, f"数值事件数量应为3，实际{len(numeric)}")
    require(sum(r["kind"] == "high" for r in numeric) == 2, "上限事件数量错误")
    require(sum(r["kind"] == "low" for r in numeric) == 1, "下限事件数量错误")
    for r in numeric:
        require(r["device_id"] == "device-a" and r["point_id"] == "float", "错误点位越限")
        require(r["trigger_value"] == (3 if r["kind"] == "high" else -1), "越限触发值不符/错误0值")
        require(r["recovered_at"] is not None, "数值异常未恢复配对")
    require(sum(r["kind"] == "quality" and r["recovered_at"] is not None for r in rows) == 2,
            "NaN及持续非法地址质量事件必须各自产生并恢复")
    results = json.loads((directory / "results.json").read_text())
    require(results["illegal"]["quality_recovered"] and results["illegal"]["new_offline_events"] == 0,
            "非法地址响应质量或在线判定错误")
    require(sum(r["kind"] == "offline" for r in rows) >= 2, "缺少断连/超时离线")
    driver = json.loads((directory / "driver.json").read_text())
    require(driver["status"] == "PASS", "固定输入driver未通过")
    by_label = {r["label"]: r for r in driver["trace"]}
    require(not by_label["duplicate-cannot-trigger"]["events"], "重复样本延长了持续计时")
    activated = by_label["high-activated"]["events"]
    require(len(activated) == 1 and activated[0]["kind"] == "high", "固定输入触发不符")
    after = by_label["database-after-restart"]["rows"]
    require(len(after) == 1 and after[0]["alarm_id"] == activated[0]["alarm_id"]
            and after[0]["recovered_at"] is not None, "SQLite重启恢复配对不符")
    require(sum(e["kind"] == "offline" for e in by_label["no-samples-offline"]["events"]) == 2,
            "无采样离线事件数量错误")
    return {"status": "PASS", "events": len(rows), "numeric_events": len(numeric),
            "stable_identities": len(initial), "observations": len(observations), "driver_trace": len(driver["trace"])}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evidence-dir", type=Path, required=True)
    options = parser.parse_args()
    try:
        result = check(options.evidence_dir)
    except Exception as error:
        result = {"status": "FAIL", "error": str(error)}
    save_json(options.evidence_dir / "check-result.json", result)
    print(json.dumps(result, ensure_ascii=False))
    return 0 if result["status"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
