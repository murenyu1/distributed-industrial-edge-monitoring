#!/usr/bin/env python3
"""复核 M2 单次验收目录中的逐条账本、历史、待发和 MQTT 证据。"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
from pathlib import Path
import sys
from typing import Any


def require(ok: bool, message: str) -> None:
    if not ok:
        raise ValueError(message)


def read_json(path: Path) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError(f"无法读取有效 JSON：{path}：{error}") from error
    require(isinstance(value, dict), f"JSON 根必须为对象：{path}")
    return value


def digest(payload: str) -> str:
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def safe_case_dir(root: Path, relative: str) -> Path:
    require(isinstance(relative, str) and relative.strip(), "case.path 必须为相对目录")
    path = Path(relative)
    require(not path.is_absolute() and ".." not in path.parts, "case.path 不得越出本次证据目录")
    result = (root / path).resolve(strict=True)
    require(result == root or root in result.parents, "case.path 解析后越界")
    require(result.is_dir(), f"case.path 不是目录：{relative}")
    return result


def verify_fixture(message: dict[str, Any], count: int, gateway_id: str) -> None:
    sequence = message.get("sequence")
    require(isinstance(sequence, int) and not isinstance(sequence, bool)
            and 1 <= sequence <= count, f"fixture sequence 超出固定集合：{sequence!r}")
    index = sequence - 1
    quality = "read_error" if index % 11 == 0 else "good"
    device_state = "offline" if index % 11 == 0 else "online"
    expected_value = None if index % 11 == 0 else index * -13.0 + 0.25
    require(message.get("gateway_id") == gateway_id,
            f"fixture gateway_id 不匹配：sequence={sequence}")
    require(message.get("device_id") == ("fixture-a" if index % 2 == 0 else "fixture-b"),
            f"fixture device_id 错误：sequence={sequence}")
    require(message.get("point_id") == f"point-{index % 7}",
            f"fixture point_id 错误：sequence={sequence}")
    require(message.get("data_type") == "int32", f"fixture data_type 错误：sequence={sequence}")
    require(message.get("sampled_at") == "2026-11-02T00:00:00.000Z",
            f"fixture sampled_at 错误：sequence={sequence}")
    require(message.get("quality") == quality and message.get("device_state") == device_state,
            f"fixture quality/state 错误：sequence={sequence}")
    if expected_value is None:
        require(message.get("value") is None, f"fixture error value 应为 null：sequence={sequence}")
    else:
        actual = message.get("value")
        require(isinstance(actual, (int, float)) and not isinstance(actual, bool)
                and math.isclose(actual, expected_value, rel_tol=0, abs_tol=1e-10),
                f"fixture value 错误：sequence={sequence}，实际={actual!r}，预期={expected_value!r}")


def verify_case(root: Path, case: dict[str, Any]) -> dict[str, Any]:
    name = case.get("name")
    require(isinstance(name, str) and name.strip(), "case.name 必须为非空字符串")
    folder = safe_case_dir(root, case.get("path"))
    snapshot = read_json(folder / "snapshot.json")
    require(snapshot.get("db_uuid"), f"{name}: snapshot 缺少 db_uuid")
    for key in ("committed", "acked", "pending", "history", "page_size", "page_count", "max_page_count"):
        require(isinstance(snapshot.get(key), int) and not isinstance(snapshot[key], bool),
                f"{name}: snapshot.{key} 必须为整数")
    require(snapshot["committed"] >= 0 and snapshot["acked"] >= 0 and snapshot["pending"] >= 0
            and snapshot["history"] >= 0, f"{name}: SQLite 计数不能为负数")
    committed = snapshot.get("committed_records")
    history = snapshot.get("history_records")
    require(isinstance(committed, list) and len(committed) == snapshot["committed"],
            f"{name}: committed_records 未逐条覆盖已提交账本")
    require(isinstance(history, list) and len(history) == snapshot["history"],
            f"{name}: history_records 未逐条覆盖 SQLite 历史")
    require(snapshot["acked"] + snapshot["pending"] == snapshot["committed"],
            f"{name}: 已提交账本 != acked ⊎ pending 数量")
    require(snapshot["page_size"] > 0 and snapshot["page_count"] > 0
            and snapshot["max_page_count"] >= snapshot["page_count"],
            f"{name}: page size/count/max_page_count 不一致")
    require(snapshot.get("database_bytes") == snapshot["page_size"] * snapshot["page_count"],
            f"{name}: 数据库字节数和 page_count×page_size 不一致")
    max_database_bytes = snapshot.get("max_database_bytes")
    if max_database_bytes is not None:
        require(isinstance(max_database_bytes, int) and snapshot["page_count"] * snapshot["page_size"] <= max_database_bytes,
                f"{name}: 主数据库页数超过配置字节上限")

    by_id: dict[int, dict[str, Any]] = {}
    by_message_id: dict[str, dict[str, Any]] = {}
    acked_ids: set[int] = set()
    pending_ids: set[int] = set()
    for record in committed:
        require(isinstance(record, dict), f"{name}: committed_records 项必须为对象")
        row_id, message_id, content_hash = record.get("id"), record.get("message_id"), record.get("hash")
        require(isinstance(row_id, int) and row_id > 0 and row_id not in by_id,
                f"{name}: 重复或无效 ledger id：{row_id!r}")
        require(isinstance(message_id, str) and message_id and message_id not in by_message_id,
                f"{name}: 重复或缺失应用 message_id：{message_id!r}")
        require(isinstance(content_hash, str) and len(content_hash) == 64
                and all(character in "0123456789abcdef" for character in content_hash),
                f"{name}: ledger SHA256 格式无效：{message_id}")
        require(record.get("acked") is (record.get("state") == "acked"),
                f"{name}: acked 标志和 outbox 状态不一致：{message_id}")
        if record["acked"]:
            acked_ids.add(row_id)
        else:
            require(record.get("state") in ("pending", "inflight"),
                    f"{name}: 未确认项没有 pending/inflight 状态：{message_id}")
            pending_ids.add(row_id)
        by_id[row_id] = record
        by_message_id[message_id] = record
    require(acked_ids.isdisjoint(pending_ids)
            and len(acked_ids) == snapshot["acked"] and len(pending_ids) == snapshot["pending"],
            f"{name}: ledger ACK/pending 集合交叠或与统计不符")

    history_ids: set[int] = set()
    history_message_ids: set[str] = set()
    for record in history:
        require(isinstance(record, dict), f"{name}: history_records 项必须为对象")
        row_id, message_id, content_hash, payload = (record.get("id"), record.get("message_id"),
                                                      record.get("hash"), record.get("payload"))
        require(isinstance(row_id, int) and row_id in by_id and row_id not in history_ids,
                f"{name}: 历史引用未知或重复的 ledger id：{row_id!r}")
        ledger = by_id[row_id]
        require(message_id == ledger["message_id"] and content_hash == ledger["hash"],
                f"{name}: 历史关联的 message_id/hash 与账本不一致：{row_id}")
        require(isinstance(payload, str) and digest(payload) == content_hash,
                f"{name}: 历史 payload SHA256 与账本不一致：{message_id}")
        try:
            body = json.loads(payload)
        except json.JSONDecodeError as error:
            raise ValueError(f"{name}: 历史 payload 不是 JSON：{message_id}") from error
        require(isinstance(body, dict) and body.get("message_id") == message_id,
                f"{name}: 历史 JSON message_id 与账本不一致：{message_id}")
        require(body.get("schema_version") == 3, f"{name}: 历史消息 schema_version 不是 3：{message_id}")
        history_ids.add(row_id)
        history_message_ids.add(message_id)

    require(pending_ids.issubset(history_ids),
            f"{name}: 有未确认 outbox 项缺少持久化历史 payload：{sorted(pending_ids - history_ids)[:5]}")
    require(all(not by_id[row_id]["acked"] for row_id in pending_ids)
            and acked_ids.isdisjoint(pending_ids), f"{name}: outbox 状态集合不互斥")

    received_path = folder / "received.jsonl"
    received_unique: dict[str, tuple[str, dict[str, Any]]] = {}
    raw_received = 0
    try:
        lines = received_path.read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeDecodeError) as error:
        raise ValueError(f"{name}: 无法读取 received.jsonl：{error}") from error
    for line_number, line in enumerate(lines, 1):
        if not line.strip():
            continue
        try:
            event = json.loads(line)
        except json.JSONDecodeError as error:
            raise ValueError(f"{name}: received.jsonl 第{line_number}行 JSON 无效：{error}") from error
        require(isinstance(event, dict), f"{name}: received.jsonl 第{line_number}行必须为对象")
        received_at, payload = event.get("received_at"), event.get("payload")
        require(isinstance(received_at, (int, float)) and not isinstance(received_at, bool)
                and math.isfinite(received_at), f"{name}: 接收时间不是有限 Unix 秒")
        require(isinstance(payload, str), f"{name}: 接收 payload 必须是原始 JSON 字符串")
        try:
            body = json.loads(payload)
        except json.JSONDecodeError as error:
            raise ValueError(f"{name}: MQTT 原始 payload JSON 无效：{error}") from error
        require(isinstance(body, dict), f"{name}: MQTT payload 根不是对象")
        message_id = body.get("message_id")
        require(isinstance(message_id, str) and message_id in by_message_id,
                f"{name}: MQTT message_id 不在本地事务账本：{message_id!r}")
        ledger = by_message_id[message_id]
        require(digest(payload) == ledger["hash"],
                f"{name}: MQTT 接收负载和提交时 SHA256 不一致：{message_id}")
        require(body.get("schema_version") == 3,
                f"{name}: MQTT 消息 schema_version 不是 3：{message_id}")
        raw_received += 1
        previous = received_unique.get(message_id)
        if previous is not None:
            require(previous[0] == payload,
                    f"{name}: QoS1 重复 message_id 收到不同 payload：{message_id}")
        else:
            received_unique[message_id] = (payload, body)

    require(snapshot.get("raw_received", raw_received) == raw_received,
            f"{name}: received.jsonl 原始次数与快照统计不一致")
    fixture = case.get("fixture", False)
    require(isinstance(fixture, bool), f"{name}: fixture 必须为布尔值")
    if fixture:
        gateway_id = snapshot.get("gateway_id")
        require(isinstance(gateway_id, str) and gateway_id,
                f"{name}: fixture snapshot 缺少 gateway_id")
        fixture_count = case.get("fixture_count")
        require(isinstance(fixture_count, int) and fixture_count >= 0,
                f"{name}: fixture_count 必须为非负整数")
        if name == "fixed-200":
            require(fixture_count >= 200, "fixed-200: 完整固定验收集合至少需要200条记录")

        # The authoritative fixture source is durable history. This also checks
        # batches committed before a broker could send them or a test crash.
        historical_fixture = [record for record in history]
        history_sequences = []
        for record in historical_fixture:
            message = json.loads(record["payload"])
            verify_fixture(message, fixture_count, gateway_id)
            history_sequences.append(message["sequence"])
        require(len(history_sequences) == fixture_count
                and len(set(history_sequences)) == len(history_sequences)
                and set(history_sequences) == set(range(1, fixture_count + 1)),
                f"{name}: 已提交固定集合历史不完整或sequence映射重复，预期1..{fixture_count}")

        received_sequences = []
        for _, message in received_unique.values():
            verify_fixture(message, fixture_count, gateway_id)
            received_sequences.append(message["sequence"])
        require(len(set(received_sequences)) == len(received_sequences),
                f"{name}: 两个不同message_id对应相同fixture sequence")

    raw_requirement = case.get("require_all_received", False)
    require(isinstance(raw_requirement, bool), f"{name}: require_all_received 必须为布尔值")
    if raw_requirement:
        require(set(received_unique) == set(by_message_id),
                f"{name}: 恢复验收接收集合与已提交集合差异；缺少 {len(set(by_message_id)-set(received_unique))}，多出 {len(set(received_unique)-set(by_message_id))}")
        require(not pending_ids and len(acked_ids) == len(by_message_id),
                f"{name}: 恢复验收后仍有待发/未确认记录")

    return {"name": name, "db_uuid": snapshot["db_uuid"],
            "committed_unique": len(by_message_id), "acked_unique": len(acked_ids),
            "pending_unique": len(pending_ids), "history_payloads_verified": len(history_ids),
            "raw_received": raw_received, "received_unique": len(received_unique),
            "duplicates": raw_received - len(received_unique), "fixture": fixture,
            "require_all_received": raw_requirement}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evidence-dir", required=True, type=Path,
                        help="verify_m2.py 生成的一个时间戳证据目录")
    arguments = parser.parse_args()
    root = arguments.evidence_dir.resolve(strict=True)
    require(root.is_dir(), "--evidence-dir 必须是一个已存在目录")
    manifest = read_json(root / "results.json")
    cases = manifest.get("cases")
    require(isinstance(cases, list) and cases, "results.json 必须包含非空 cases 数组")
    names: set[str] = set()
    summaries = []
    try:
        for case in cases:
            require(isinstance(case, dict), "cases 中的每项必须为对象")
            name = case.get("name")
            require(isinstance(name, str) and name not in names, f"case.name 重复或无效：{name!r}")
            names.add(name)
            summaries.append(verify_case(root, case))
        result = {"status": "PASS", "evidence_dir": str(root), "case_count": len(summaries),
                  "cases": summaries,
                  "invariant": "ledger=acked disjoint-union pending; every pending row has history; per-message hashes and QoS1 duplicate payloads match"}
        (root / "check-result.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n",
                                               encoding="utf-8")
        print(json.dumps(result, ensure_ascii=False))
        return 0
    except Exception as error:
        result = {"status": "FAIL", "evidence_dir": str(root), "case_count": len(summaries),
                  "cases": summaries, "error": str(error)}
        (root / "check-result.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n",
                                               encoding="utf-8")
        print(json.dumps(result, ensure_ascii=False), file=sys.stderr)
        return 1


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as error:
        print(json.dumps({"status": "FAIL", "error": str(error)}, ensure_ascii=False), file=sys.stderr)
        raise SystemExit(1)
