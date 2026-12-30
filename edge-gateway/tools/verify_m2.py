#!/usr/bin/env python3
"""M2 real SQLite/Modbus/MQTT failure matrix; never stops foreign processes."""
import argparse
import copy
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
import threading
import time

from verify_m0 import Checks, ROOT, save_json, verify_archives
from verify_m1 import Scenario, EXPECTED, require


class Matrix(Scenario):
    def __init__(self, build, directory, state, checks):
        super().__init__(build, directory)
        self.state = state
        self.checks = checks
        self.cases = []
        self.template = json.loads((ROOT / "config/gateway.m2.json").read_text())
        self.proxy_mode = directory / "proxy.mode"
        self.proxy_mode.write_text("normal\n")
        self.database_peaks = {}

    def read_messages(self):
        try:
            with (self.directory / "received.jsonl").open("w", encoding="utf-8") as output:
                for line in self.subscriber.stdout:
                    message = json.loads(line)
                    entry = {"received_at": time.time(), "received_monotonic": time.monotonic(),
                             "payload": line.rstrip("\n"), "message": message}
                    output.write(json.dumps(entry, ensure_ascii=False) + "\n")
                    output.flush()
                    with self.lock:
                        self.messages.append(entry)
        except Exception as error:
            self.reader_errors.append(str(error))

    def config(self, name, **storage):
        config = copy.deepcopy(self.template)
        config["gateway_id"] = "m2-" + name
        folder = self.state / name
        folder.mkdir()
        config["storage"].update(storage)
        config["storage"]["path"] = str(folder / "gateway.db")
        path = self.directory / ("config-" + name + ".json")
        save_json(path, config)
        return config, path

    def driver(self, name, action, config, count=None, window=None):
        argv = [self.build / "m2_driver", action, config]
        if count is not None:
            argv.append(str(count))
        if window:
            argv.append(window)
        return self.launch(name, argv)

    def run_driver(self, name, action, path, count=None):
        argv = [str(self.build / "m2_driver"), action, str(path)]
        if count is not None:
            argv.append(str(count))
        return self.checks.run(name, argv, timeout=20)

    def db_counts(self, config):
        path = Path(config["storage"]["path"])
        if not path.exists():
            return None
        try:
            with sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=0.2) as db:
                rows = db.execute("SELECT count(*),coalesce(sum(acked),0) FROM ledger").fetchone()
                return {"committed": rows[0], "acked": rows[1], "pending": rows[0] - rows[1]}
        except sqlite3.OperationalError as error:
            if getattr(error, "sqlite_errorcode", 0) & 255 in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                return None
            raise

    def wait_acked(self, config, timeout=30):
        self.until(lambda: (counts := self.db_counts(config)) is not None
                   and counts["committed"] > 0 and counts["pending"] == 0,
                   timeout, "待发集合没有在固定期限内全部本地确认")

    def stop_owned(self, process, label):
        code, seconds = self.stop(process, 5)
        require(code == 0 and seconds <= 5, f"{label} 退出/停止超时：{code}/{seconds}")
        return seconds

    def barrier_kill(self, process, label, window):
        log = self.directory / f"{label}.log"
        self.until(lambda: any(json.loads(line).get("window") == window
                              for line in log.read_text().splitlines() if line.startswith("{")),
                   10, "没有到达确定性崩溃屏障：" + window)
        state = Path(f"/proc/{process.pid}/status").read_text()
        require("T (stopped)" in state, "屏障日志已输出但进程没有停止")
        process.kill()
        require(process.wait(timeout=3) == -signal.SIGKILL, "未记录真实SIGKILL退出")
        self.results.setdefault("crash_windows", []).append({"window": window,
            "pid": process.pid, "exit_code": process.returncode, "barrier_log": log.name})

    def save_case(self, name, config, config_path, fixture=False, fixture_count=None, all_received=True):
        case = self.directory / "cases" / name
        case.mkdir(parents=True)
        snapshot = json.loads(self.run_driver("snapshot-" + name, "snapshot", config_path))
        save_json(case / "snapshot.json", snapshot)
        with self.lock:
            records = [row for row in self.messages if row["message"]["gateway_id"] == config["gateway_id"]]
        with (case / "received.jsonl").open("w", encoding="utf-8") as output:
            for row in records:
                output.write(json.dumps({"received_at": row["received_at"], "payload": row["payload"]},
                                        ensure_ascii=False) + "\n")
        source = Path(config["storage"]["path"])
        with sqlite3.connect(source) as db:
            require(db.execute("PRAGMA integrity_check").fetchall() == [("ok",)], "数据库完整性检查失败")
            require(db.execute("PRAGMA foreign_key_check").fetchall() == [], "数据库外键检查失败")
            with sqlite3.connect(case / "database.db") as backup:
                db.backup(backup)
        self.cases.append({"name": name, "path": "cases/" + name, "fixture": fixture,
                           "fixture_count": fixture_count, "require_all_received": all_received})
        save_json(self.directory / "results.json", {**self.results, "cases": self.cases})
        self.database_peaks[name] = {"database_bytes": snapshot["database_bytes"],
            "max_database_bytes": snapshot["max_database_bytes"],
            "journal_peak_observed": self.results.get(name, {}).get("journal_peak_observed", 0)}

    def fixed(self, window=None):
        name = window or "fixed-200"
        self.phase(name)
        config, path = self.config(name)
        if window in ("before_commit", "after_commit"):
            label = "crash-" + name
            process = self.driver(label, "seed", path, 200, window)
            self.barrier_kill(process, label, window)
            before = self.db_counts(config)
            expected = 0 if window == "before_commit" else 25
            require(before["committed"] == expected, "事务崩溃窗口提交集合不符")
            if expected == 0:
                self.run_driver("seed-" + name, "seed", path, 200)
                expected = 200
        else:
            self.run_driver("seed-" + name, "seed", path, 200)
            expected = 200
            if window:
                if window == "after_publish":
                    config["mqtt"]["port"] = 18884
                    save_json(path, config)
                    self.proxy_mode.write_text("drop\n")
                label = "crash-" + name
                process = self.driver(label, "run", path, window=window)
                self.barrier_kill(process, label, window)
                self.proxy_mode.write_text("normal\n")
                before = self.db_counts(config)
                if window == "after_ack_commit":
                    require(before["acked"] == 1, "确认事务提交后崩溃未保留确认")
                else:
                    require(before["acked"] == 0, "确认事务提交前出现已确认记录")
        seeded = self.db_counts(config)
        require(seeded["committed"] == expected, "固定集合大小不符")
        process = self.driver("replay-" + name, "run", path)
        self.wait_acked(config)
        self.stop_owned(process, name)
        time.sleep(0.1)
        self.save_case(name, config, path, fixture=True, fixture_count=expected)

    def repeated_connections(self):
        name = "repeated-connections"
        self.phase(name)
        config, path = self.config(name)
        config["mqtt"]["port"] = 18884
        save_json(path, config)
        self.run_driver("seed-" + name, "seed", path, 200)
        self.proxy_mode.write_text("drop\n")
        process = self.driver("run-" + name, "run", path)
        proxy_log = self.directory / "proxy.log"
        self.until(lambda: proxy_log.read_text().count('"mode": "drop"') >= 3, 15,
                   "未完成三次真实PUBACK丢弃和连接重试")
        require(self.db_counts(config)["pending"] == 200, "PUBACK丢弃时不应本地确认")
        self.proxy_mode.write_text("delay\n")
        self.sleep(1.5)
        self.proxy_mode.write_text("normal\n")
        self.wait_acked(config)
        self.stop_owned(process, name)
        time.sleep(0.1)
        self.save_case(name, config, path, fixture=True, fixture_count=200)
        with self.lock:
            values = [row["message"]["message_id"] for row in self.messages
                      if row["message"]["gateway_id"] == config["gateway_id"]]
        require(len(values) > len(set(values)), "未观察到真实重试重复消息")

    def service_fairness(self):
        name = "service-fairness"
        self.phase(name)
        config, path = self.config(name)
        self.run_driver("seed-" + name, "seed", path, 5)
        process = self.driver("run-" + name, "fairness", path)
        self.until(lambda: (counts := self.db_counts(config)) is not None
                   and counts["committed"] == 10 and counts["pending"] == 0,
                   10, "生产服务公平性样本未完成")
        self.stop_owned(process, name)
        rows = [json.loads(line) for line in (self.directory / ("run-" + name + ".log")).read_text().splitlines()
                if line.startswith("{")]
        order = [row["id"] for row in rows if row.get("event") == "selected"]
        require(order[:4] == [1, 2, 3, 6], "生产服务首次新旧选择不符合最多3旧1新：" + str(order))
        self.results[name] = {"selection_order": order}
        self.save_case(name, config, path)

    def live(self):
        name = "live"
        self.phase("live-baseline-20s")
        config, path = self.config(name)
        self.run_id = config["gateway_id"]
        self.gateway_log = self.directory / "gateway-live.log"
        self.gateway = self.launch("gateway-live", [self.build / "gateway", "--config", path])
        started = time.monotonic()
        self.wait_good("device-a", started)
        self.wait_good("device-b", started)
        self.sleep(20)
        baseline = self.records(started)
        metrics = {}
        for device, period in (("device-a", 200), ("device-b", 500)):
            for point in EXPECTED:
                rows = [row for row in baseline if row["message"]["device_id"] == device
                        and row["message"]["point_id"] == point and row["message"]["quality"] == "good"]
                result = self.intervals(rows, period, 20 if device == "device-b" else 60)
                require(result["p95_error_ms"] <= 150, "M2持久化拖慢采样周期")
                metrics[device + "/" + point] = result
        for row in baseline:
            message = row["message"]
            require(message["device_id"] in ("device-a", "device-b")
                    and message["point_id"] in EXPECTED, "真实设备/点位标识错误")
            expected, kind = EXPECTED[message["point_id"]]
            require(message["data_type"] == kind, "真实点位类型错误")
            require(message["quality"] == "good" and message["device_state"] == "online", "基线质量/状态错误")
            value = message["value"]
            require(type(value) in (int, float), "真实有效样本缺少数值")
            tolerance = max(1e-5, abs(expected) * 1e-6) if kind == "float32" else 0
            require(abs(value - expected) <= tolerance, "真实采样值不符")
            sample_time = datetime.fromisoformat(row["message"]["sampled_at"].replace("Z", "+00:00")).timestamp()
            require(-1 <= row["received_at"] - sample_time <= 2, "基线接收延迟超出[-1,2]秒")
        self.phase("live-broker-down-10s")
        self.stop_owned(self.broker, "broker")
        before = self.db_counts(config)
        previous_sampled = self.stats()[-1]["sampled"]
        self.sleep(10)
        offline = self.db_counts(config)
        require(offline["committed"] > before["committed"] and offline["pending"] > 0,
                "Broker停止期间没有持续提交")
        require(self.stats()[-1]["sampled"] > previous_sampled, "Broker停止期间采集没有推进")
        with sqlite3.connect(config["storage"]["path"]) as db:
            frozen = {row[0] for row in db.execute("SELECT l.message_id FROM ledger l JOIN outbox o ON l.id=o.id")}
            boundary = db.execute("SELECT max(id) FROM ledger").fetchone()[0]
        self.phase("live-broker-recovery")
        recovered = time.monotonic()
        self.start_broker()
        self.subscribed()
        self.until(lambda: any(row["message"]["message_id"] in frozen for row in self.records(recovered)),
                   5, "Broker恢复5秒内没有开始补传")
        first_replay_seconds = time.monotonic() - recovered

        def frozen_acked():
            try:
                with sqlite3.connect(config["storage"]["path"], timeout=0.2) as db:
                    return db.execute("SELECT count(*) FROM ledger WHERE id<=? AND acked=0", (boundary,)).fetchone()[0] == 0
            except sqlite3.OperationalError as error:
                if getattr(error, "sqlite_errorcode", 0) & 255 in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                    return False  # until() retains the original 30-second deadline
                raise
        self.until(frozen_acked, 30, "恢复时冻结集合30秒内没有确认完毕")
        replay_seconds = time.monotonic() - recovered
        with self.lock:
            new_seen = any(row["received_monotonic"] >= recovered
                           and int(row["message"]["message_id"].rsplit(":", 1)[1]) > boundary
                           and row["message"]["gateway_id"] == config["gateway_id"] for row in self.messages)
        require(new_seen, "补传期间没有发送新数据")
        self.phase("live-stop")
        process, self.gateway = self.gateway, None
        stopped = self.stop_owned(process, "live")
        stats = self.stats()[-1]
        require(stats["sampled"] == stats["committed"] + stats["persist_rejected"]
                + stats["dropped_oldest"] + stats["stop_dropped"], "M2静止采样/提交计数不守恒")
        # Finish the committed tail after stopping collectors.
        replay = self.driver("live-final-replay", "run", path)
        self.wait_acked(config)
        self.stop_owned(replay, "live-final-replay")
        self.results["live"] = {"baseline": metrics, "before_outage": before, "after_outage": offline,
            "frozen_pending_count": len(frozen), "first_replay_seconds": first_replay_seconds,
            "replay_seconds": replay_seconds, "stop_seconds": stopped, "stopped_stats": stats}
        self.save_case(name, config, path)

    def bounded_faults(self):
        self.phase("capacity-and-lock")
        config, path = self.config("pending-limit", max_pending=25)
        self.run_driver("seed-pending-limit", "seed", path, 25)
        self.checks.run("pending-full-rejected", [str(self.build / "m2_driver"), "seed", str(path), "1"], expected=1)
        require(self.db_counts(config)["committed"] == 25, "到限错误更改了已提交集合")
        self.save_case("pending-limit", config, path, fixture=True, fixture_count=25, all_received=False)

        for name, mode in (("queue-and-lock", "lock"), ("broker-stop", "broker"), ("device-timeout", "device")):
            config, path = self.config(name)
            config["queue_capacity"] = 4
            config["devices"][0]["period_ms"] = 100
            config["devices"][1]["period_ms"] = 100
            if mode == "broker":
                config["mqtt"]["port"] = 18885 # intentionally no broker
            save_json(path, config)
            self.run_driver("seed-" + name, "seed", path, 1)
            log = self.directory / ("gateway-" + name + ".log")
            process = self.launch("gateway-" + name, [self.build / "gateway", "--config", path])
            lock = None
            try:
                self.sleep(1)
                if mode == "lock":
                    lock = sqlite3.connect(config["storage"]["path"], timeout=1)
                    lock.execute("BEGIN IMMEDIATE")
                if mode == "device":
                    self.mode(0, "timeout")
                journal_peak = 0
                for _ in range(30):
                    journal = Path(config["storage"]["path"] + "-journal")
                    try:
                        journal_peak = max(journal_peak, journal.stat().st_size)
                    except FileNotFoundError:
                        pass
                    self.sleep(0.1)
                seconds = self.stop_owned(process, name)
            finally:
                if lock:
                    lock.rollback()
                    lock.close()
                self.mode(0, "normal")
            rows = [json.loads(line) for line in log.read_text().splitlines() if line.startswith("{")]
            stats = rows[-1]
            require(stats["queue_high_water"] <= 4, "队列容量越界")
            if mode == "lock":
                require(stats["dropped_oldest"] > 0 and stats["busy_errors"] > 0,
                        "未覆盖数据库阻塞导致队列满与BUSY路径")
                require(stats["persist_rejected"] > 0, "数据库提交失败没有未持久化拒绝计数")
            self.results[name] = {"stop_seconds": seconds, "stats": stats, "journal_peak_observed": journal_peak}
            self.save_case(name, config, path, all_received=False)

    def execute(self):
        for port in (15020, 15021, 18883, 18884, 18885):
            with socket.socket() as probe:
                probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                probe.bind(("127.0.0.1", port))
        self.start_broker()
        self.subscribe()
        proxy = self.launch("proxy", [sys.executable, ROOT / "tools/mqtt_fault_proxy.py",
                            "--mode-file", self.proxy_mode])
        self.wait_port(18884, proxy)
        for index in range(2):
            self.simulator(index)
        self.fixed()
        for window in ("before_commit", "after_commit", "before_publish", "after_publish",
                       "before_ack_commit", "after_ack_commit"):
            self.fixed(window)
        self.repeated_connections()
        self.service_fairness()
        self.live()
        self.bounded_faults()
        self.results["database_sizes"] = self.database_peaks
        save_json(self.directory / "results.json", {**self.results, "cases": self.cases})
        self.checks.run("dedup-and-set-check", [sys.executable, str(ROOT / "tools/check_m2.py"),
                        "--evidence-dir", str(self.directory)])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build-dir", type=Path, required=True)
    parser.add_argument("--state-dir", type=Path, required=True)
    parser.add_argument("--evidence-dir", type=Path, required=True)
    args = parser.parse_args()
    build, state = args.build_dir.resolve(), args.state_dir.resolve()
    approved_pairs = {
        (Path("/home/rainwood/build/industrial-gateway/m2"),
         Path("/home/rainwood/.local/state/industrial-gateway/m2")),
        (Path("/home/rainwood/build/industrial-gateway/m3"),
         Path("/home/rainwood/.local/state/industrial-gateway/m3/m2-regression")),
        (Path("/home/rainwood/build/industrial-gateway/m4"),
         Path("/home/rainwood/.local/state/industrial-gateway/m4/m2-regression")),
    }
    import re
    m5_pair = (build.parent == Path('/home/rainwood/build/industrial-gateway/m5')
               and re.fullmatch(r'clean-\d{8}T\d{6}\.\d{3}Z', build.name) is not None
               and state == Path('/home/rainwood/.local/state/industrial-gateway/m5/m2-regression'))
    require((build, state) in approved_pairs or m5_pair,
            "只允许方案指定的M2/M3/M4或M5 clean-UTC回归构建/状态目录对")
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ")
    directory = args.evidence_dir.resolve() / ("verification-" + stamp)
    directory.mkdir(parents=True)
    state = state / directory.name
    state.mkdir(parents=True)
    checks = Checks(directory)
    matrix = None
    summary = {"status": "FAIL", "started_utc": stamp,
               "independence": "由实际调用者和AI Loop原生执行证据判定，本工具不自行声明独立身份"}
    try:
        save_json(directory / "environment.json", {"platform": platform.platform(), "python": sys.version,
            "sqlite": sqlite3.sqlite_version, "uid": os.getuid(), "state_dir": str(state), "build_dir": str(build)})
        summary["archives_before"] = verify_archives()
        checks.run("configure", ["cmake", "-S", str(ROOT), "-B", str(build), "-G", "Ninja",
                   "-DCMAKE_BUILD_TYPE=Debug", "-DBUILD_TESTING=ON"])
        checks.run("build", ["cmake", "--build", str(build), "--parallel", "3"], timeout=180)
        checks.run("ctest", ["ctest", "--test-dir", str(build), "--output-on-failure"])
        manifest = [{"path": path.relative_to(ROOT).as_posix(), "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}
                    for folder in ("src", "include", "tests", "tools", "config")
                    for path in sorted((ROOT / folder).rglob("*")) if path.is_file() and "__pycache__" not in path.parts]
        manifest.append({"path": "CMakeLists.txt", "sha256": hashlib.sha256((ROOT / "CMakeLists.txt").read_bytes()).hexdigest()})
        save_json(directory / "source-manifest.json", manifest)
        matrix = Matrix(build, directory, state, checks)
        matrix.execute()
        summary["archives_after"] = verify_archives()
        summary["status"] = "PASS"
    except Exception as error:
        summary["error"] = str(error)
        print(f"M2 检查失败：{error}", file=sys.stderr, flush=True)
    finally:
        if matrix:
            errors = matrix.cleanup()
            if errors:
                summary["status"] = "FAIL"
                summary["cleanup_errors"] = errors
        save_json(directory / "summary.json", summary)
        save_json(args.evidence_dir.resolve() / "latest-verification.json",
                  {"directory": directory.name, "status": summary["status"]})
    print(json.dumps({"status": summary["status"], "evidence": str(directory)}, ensure_ascii=False), flush=True)
    return 0 if summary["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
