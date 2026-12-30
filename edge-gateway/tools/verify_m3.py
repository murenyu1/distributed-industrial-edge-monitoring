#!/usr/bin/env python3
"""M3 real Modbus faults, alarm persistence and bounded-query acceptance."""

import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import platform
import signal
import socket
import sqlite3
import subprocess
import sys
import time

from verify_m0 import Checks, ROOT, save_json, verify_archives
from verify_m1 import Scenario, EXPECTED, require


class AlarmScenario(Scenario):
    def __init__(self, build, directory, state):
        super().__init__(build, directory)
        self.template = json.loads((ROOT / "config/gateway.m3.json").read_text())
        self.config = self.template
        self.config["gateway_id"] = "m3-verification"
        self.database = state / "gateway.db"
        self.config["storage"]["path"] = str(self.database)
        self.config_path = directory / "config-live.json"
        save_json(self.config_path, self.config)
        self.run_id = self.config["gateway_id"]
        self.observations = []

    def start(self, name):
        self.gateway_log = self.directory / f"gateway-{name}.log"
        self.gateway = self.launch(f"gateway-{name}",
                                   [self.build / "gateway", "--config", self.config_path])

    def alarms(self):
        result = subprocess.run([self.build / "gateway", "--list-alarms", self.config_path,
                                 "--limit", "1000"], capture_output=True, text=True, timeout=2)
        require(result.returncode == 0, f"告警查询失败：{result.stderr}")
        rows = json.loads(result.stdout)
        require(isinstance(rows, list) and len(rows) < 1000, "告警查询应为未截断数组")
        observation = {"monotonic": time.monotonic(), "utc": time.time(), "rows": rows}
        self.observations.append(observation)
        with (self.directory / "alarm-observations.jsonl").open("a", encoding="utf-8") as output:
            output.write(json.dumps(observation, ensure_ascii=False) + "\n")
        return rows

    @staticmethod
    def select(rows, kind, active=None, point="float", device="device-a"):
        return [r for r in rows if r["kind"] == kind and r["device_id"] == device
                and (point is None or r["point_id"] == point)
                and (active is None or (r["recovered_at"] is None) == active)]

    def wait_alarm(self, kind, active=True, point="float", timeout=4):
        found = []
        def predicate():
            rows = self.alarms()
            found[:] = self.select(rows, kind, active, point)
            return bool(found) and (active or not self.select(rows, kind, True, point))
        self.until(predicate, timeout, f"没有观测到 {kind} active={active}")
        return found[-1]

    def stop_live(self, name):
        process, self.gateway = self.gateway, None
        code, elapsed = self.stop(process)
        require(code == 0 and elapsed <= 5, f"网关停止失败：{code}/{elapsed}")
        self.results[name] = {"exit_code": code, "stop_seconds": elapsed}

    def count(self, kind):
        return len(self.select(self.alarms(), kind))

    def value_phase(self, mode, kind):
        self.phase(mode)
        begin = time.monotonic()
        before = self.count(kind)
        self.mode(0, mode)
        row = self.wait_alarm(kind)
        seen = time.monotonic()
        observed_utc = self.observations[-1]["utc"]
        require(self.count(kind) == before + 1, "持续越限必须恰好新增一条")
        value = 3 if mode == "high" else -1
        def inputs():
            candidates = self.records(begin, "device-a", "good", "float")
            return {e["message"]["sequence"]: e for e in candidates
                    if abs(e["message"]["value"] - value) < 1e-5}
        def times():
            return sorted(datetime.fromisoformat(e["message"]["sampled_at"].replace("Z", "+00:00")).timestamp()
                          for e in inputs().values())
        # The alarm transaction precedes telemetry publication for this sample.
        # Preserve the FIRST alarm observation, then wait for input evidence to
        # arrive. Waiting cannot make a late alarm pass the original 500ms gate.
        self.until(lambda: bool(times()) and times()[-1] - times()[0] >= 0.999,
                   2, "没有收到覆盖持续时间的真实输入证据")
        sampled = times()
        require(sampled, "缺少真实越限输入证据")
        # Locate the actual sample that first covers the continuous 1000ms.
        eligible = [t for t in sampled if t - sampled[0] >= 0.999]
        require(eligible, "没有覆盖持续时间的真实输入")
        require(all(e["received_utc"] - datetime.fromisoformat(
            e["message"]["sampled_at"].replace("Z", "+00:00")).timestamp() <= 2
            for e in inputs().values()), "越限输入接收延迟超过原2s门槛")
        require(observed_utc - eligible[0] <= 0.5, "状态满足后告警提交可查超过500ms")
        require(observed_utc >= sampled[0] + 0.999, "越限提前触发")
        self.sleep(0.6)
        require(self.count(kind) == before + 1, "活动异常重复发生")
        self.mode(0, "recover")
        recovered = self.wait_alarm(kind, False)
        require(recovered["alarm_id"] == row["alarm_id"], "恢复没有更新同一事件")
        self.results[mode] = {"alarm_id": row["alarm_id"], "detected_seconds": seen - begin,
                              "commit_visible_after_eligible_sample_seconds": observed_utc - eligible[0]}

    def execute(self):
        for port in (15020, 15021, 18883, 18884, 18885):
            with socket.socket() as probe:
                probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                try:
                    probe.bind(("127.0.0.1", port))
                except OSError as error:
                    raise RuntimeError(f"端口占用 {port}，不终止已有服务") from error
        self.simulator(0)
        self.simulator(1)
        self.start_broker()
        self.subscribe()
        self.start("live")
        self.wait_good("device-a", time.monotonic())
        self.wait_good("device-b", time.monotonic())
        self.phase("baseline-20s")
        start = time.monotonic()
        self.sleep(20)
        baseline = {}
        for device, period in (("device-a", 200), ("device-b", 500)):
            for point in EXPECTED:
                records = self.records(start, device, "good", point)
                result = self.intervals(records, period, int(20000 / period) - 5)
                require(result["p95_error_ms"] <= 150, "基线周期p95超过150ms")
                delays = [e["received_utc"] - datetime.fromisoformat(
                    e["message"]["sampled_at"].replace("Z", "+00:00")).timestamp() for e in records]
                require(max(delays) <= 2, "基线接收延迟超过2s")
                result["max_delay_seconds"] = max(delays)
                baseline[f"{device}/{point}"] = result
        require(self.alarms() == [], "正常基线不应产生告警")
        self.results["baseline"] = baseline
        self.phase("short-high-jitter-equal")
        for mode, duration in (("high", 0.4), ("normal", 0.4), ("high", 0.4),
                               ("normal", 0.4), ("equal", 1.6), ("normal", 0.6)):
            self.mode(0, mode)
            self.sleep(duration)
        require(self.count("high") == 0 and self.count("low") == 0, "短时/抖动/相等误报")
        self.results["short-high-jitter-equal"] = {"numeric_events": 0}
        self.value_phase("high", "high")
        self.value_phase("low", "low")
        self.phase("nan")
        self.mode(0, "nan")
        self.wait_alarm("quality")
        require(self.count("high") == 1 and self.count("low") == 1, "无效数值误触发越限")
        self.mode(0, "normal")
        self.wait_alarm("quality", False)
        self.phase("illegal")
        offline_before = len(self.select(self.alarms(), "offline", point=None))
        quality_before = self.count("quality")
        self.mode(0, "illegal")
        since = time.monotonic()
        self.until(lambda: self.records(since, "device-a", "read_error"), 3, "未收到非法地址质量")
        illegal_quality = self.wait_alarm("quality")
        require(self.count("quality") == quality_before + 1, "持续非法地址必须产生一个点位质量事件")
        # Cover the former 4s reconnect-backoff window, beyond offline_ms=3s.
        self.sleep(4.2)
        require(len(self.select(self.alarms(), "offline", point=None)) == offline_before,
                "设备持续返回协议异常，不得误报离线")
        self.mode(0, "normal")
        self.wait_good("device-a", time.monotonic(), 5)
        recovered_quality = self.wait_alarm("quality", False)
        require(recovered_quality["alarm_id"] == illegal_quality["alarm_id"], "非法地址质量恢复没有配对")
        self.results["illegal"] = {"alarm_id": illegal_quality["alarm_id"], "quality_recovered": True,
                                    "new_offline_events": 0}
        for fault in ("timeout", "disconnect"):
            self.phase(fault)
            since = time.monotonic()
            if fault == "disconnect":
                self.stop(self.sims[0])
            else:
                self.mode(0, fault)
            self.wait_alarm("offline", point=None, timeout=3.5)
            require(time.monotonic() - since <= 3.5, "离线产生超过offline_ms+500ms")
            self.sleep(0.5)
            for point in EXPECTED:
                self.intervals(self.records(since, "device-b", "good", point), 500, 4)
            self.phase(fault + "-recover")
            since = time.monotonic()
            if fault == "disconnect":
                self.simulator(0)
            else:
                self.mode(0, "normal")
            self.wait_good("device-a", since, 5)
            responses = self.records(since, "device-a", "good")
            first = min(e["received_monotonic"] for e in responses)
            # Assert a newly recovered current offline episode, not an old row.
            self.until(lambda: not self.select(self.alarms(), "offline", True, None),
                       max(0.01, first + 1.2 - time.monotonic()), "离线恢复超时")
            self.results[fault] = {"recovered_after_first_received_seconds": time.monotonic() - first}
        self.phase("broker-off-10s")
        offline_before = len(self.select(self.alarms(), "offline", point=None))
        self.stop(self.broker)
        self.sleep(10)
        require(len(self.select(self.alarms(), "offline", point=None)) == offline_before,
                "Broker故障误报设备离线")
        self.start_broker()
        self.subscribed()
        self.sleep(3)
        self.results["broker-off"] = {"seconds": 10, "new_offline_events": 0}
        self.phase("active-high-sigkill")
        self.mode(0, "high")
        active = self.wait_alarm("high")
        old_id = active["alarm_id"]
        process, self.gateway = self.gateway, None
        process.kill()
        require(process.wait(timeout=3) == -signal.SIGKILL, "未执行真实SIGKILL")
        self.start("restart")
        self.sleep(1.8)
        require([r["alarm_id"] for r in self.select(self.alarms(), "high", True)] == [old_id],
                "重启活动告警丢失或重复")
        self.mode(0, "normal")
        self.until(lambda: not self.select(self.alarms(), "high", True), 2, "重启活动告警未恢复")
        require(any(r["alarm_id"] == old_id and r["recovered_at"] for r in self.alarms()), "恢复未配对")
        self.results["restart"] = {"alarm_id": old_id, "same_id_recovered": True}
        self.stop_live("normal-stop")
        self.phase("stop-during-device-timeout")
        self.mode(0, "timeout")
        self.start("timeout-stop")
        self.sleep(1)
        self.stop_live("timeout-stop")
        self.mode(0, "normal")
        self.stop(self.broker)
        self.start("broker-stop")
        self.sleep(1)
        self.stop_live("broker-stop")
        save_json(self.directory / "alarms-final.json", self.alarms())
        with sqlite3.connect(self.database) as source, sqlite3.connect(self.directory / "gateway-final.db") as target:
            source.backup(target)
        save_json(self.directory / "results.json", self.results)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build-dir", type=Path, required=True)
    parser.add_argument("--state-dir", type=Path, required=True)
    parser.add_argument("--evidence-dir", type=Path, required=True)
    options = parser.parse_args()
    require(options.build_dir.is_absolute() and str(options.build_dir).startswith("/home/rainwood/"), "构建路径非法")
    require(options.state_dir.is_absolute() and str(options.state_dir).startswith("/home/rainwood/"), "状态路径非法")
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ")
    directory = options.evidence_dir.resolve() / ("verification-" + stamp)
    state = options.state_dir / ("verification-" + stamp)
    directory.mkdir(parents=True)
    state.mkdir(parents=True)
    checks = Checks(directory)
    summary = {"status": "FAIL", "started_utc": stamp}
    scenario = None
    try:
        save_json(directory / "environment.json", {"platform": platform.platform(), "uid": os.getuid(),
            "os_release": Path("/etc/os-release").read_text(), "source": str(ROOT), "state": str(state)})
        summary["archives_before"] = verify_archives()
        files = [p for d in ("src", "include", "tests", "tools", "config") for p in (ROOT / d).rglob("*")
                 if p.suffix in (".h", ".cpp", ".py", ".json", ".conf")]
        files.append(ROOT / "CMakeLists.txt")
        save_json(directory / "source-manifest.json", [{"path": p.relative_to(ROOT).as_posix(),
                   "sha256": hashlib.sha256(p.read_bytes()).hexdigest()} for p in sorted(files)])
        checks.run("configure", ["cmake", "-S", str(ROOT), "-B", str(options.build_dir), "-G", "Ninja",
                                 "-DCMAKE_BUILD_TYPE=Debug", "-DBUILD_TESTING=ON"])
        checks.run("build", ["cmake", "--build", str(options.build_dir), "--parallel", "3"], timeout=180)
        checks.run("ctest", ["ctest", "--test-dir", str(options.build_dir), "--output-on-failure"])
        checks.run("driver", [str(options.build_dir / "m3_driver"), str(state / "driver"),
                               str(directory / "driver.json"), str(ROOT / "config/gateway.m3.json")])
        scenario = AlarmScenario(options.build_dir, directory, state)
        scenario.execute()
        checks.run("event-check", [sys.executable, str(ROOT / "tools/check_m3.py"), "--evidence-dir", str(directory)])
        summary["archives_after"] = verify_archives()
        summary["status"] = "PASS"
    except Exception as error:
        summary["error"] = str(error)
        print(f"M3 检查失败：{error}", file=sys.stderr, flush=True)
    finally:
        if scenario:
            save_json(directory / "results.json", scenario.results)
            errors = scenario.cleanup()
            if errors:
                summary["status"], summary["cleanup_errors"] = "FAIL", errors
        summary["commands"] = checks.commands
        save_json(directory / "summary.json", summary)
        save_json(options.evidence_dir.resolve() / "latest-verification.json",
                  {"directory": directory.name, "status": summary["status"]})
    print(json.dumps({"status": summary["status"], "evidence": str(directory)}, ensure_ascii=False), flush=True)
    return 0 if summary["status"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
