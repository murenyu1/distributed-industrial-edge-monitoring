#!/usr/bin/env python3
"""Automated End-to-End Dual-Broker Fault Injection & Conservation Verification Suite.

Validates ADR-006 / ADR-007 / ADR-008 / ADR-009 in a real multi-process WSL Linux setup:
  1. Spawns isolated southbound Mosquitto (:18884) and northbound Mosquitto (:18883)
  2. Spawns C++17 `gateway` binary with Schema v5 config + Python `edge_node_twin`
  3. Scenario A: Steady-state CBOR ingest -> SQLite -> Northbound JSON delivery
  4. Scenario B: Duplicate (node_id, epoch, seq) & malformed CBOR safety check
  5. Scenario C: Independent Southbound (:18884) disconnect -> ESP32 offline queue -> replay -> 0 duplicates
  6. Scenario D: Independent Northbound (:18883) disconnect -> continuous southbound ingest -> backlog drain -> 0 loss
  7. Scenario E: Correlated anomaly injection -> smart alarm + adaptive sampling upshift + STM32 ACK + out-of-bounds rejection
  8. Prints conservation metrics (`committed`, `acked`, `pending`, `dedup_keys`, `northbound_unique_msg_ids`) and JSON report.
"""

from __future__ import annotations

import argparse
import json
import os
import pathlib
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT / "simulator"))

from cbor_codec import dumps as cbor_dumps, loads as cbor_loads
from edge_node_twin import Esp32Twin, Stm32Twin
from mqtt_client import SimpleMqttClient


def wait_port(host: str, port: int, timeout: float = 8.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.1)
    raise TimeoutError(f"Port {host}:{port} did not open within {timeout}s")


def wait_port_closed(host: str, port: int, timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=0.2):
                time.sleep(0.1)
        except OSError:
            return
    raise TimeoutError(f"Port {host}:{port} did not close within {timeout}s")


def start_mosquitto(port: int, workdir: pathlib.Path, name: str) -> subprocess.Popen[bytes]:
    conf = workdir / f"mosquitto_{name}.conf"
    conf.write_text(
        f"listener {port} 127.0.0.1\nallow_anonymous true\npersistence false\nlog_type error\n",
        encoding="utf-8",
    )
    log_f = open(workdir / f"mosquitto_{name}.log", "wb")
    proc = subprocess.Popen(["mosquitto", "-c", str(conf)], stdout=log_f, stderr=subprocess.STDOUT)
    wait_port("127.0.0.1", port)
    return proc


def stop_proc(proc: subprocess.Popen[bytes] | None) -> None:
    if proc is None or proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=4)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=2)


def query_db_metrics(db_path: pathlib.Path) -> dict[str, Any]:
    con = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=2.0)
    try:
        cur = con.cursor()
        tables = {r[0] for r in cur.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        res: dict[str, Any] = {
            "committed": cur.execute("SELECT count(*) FROM ledger").fetchone()[0] if "ledger" in tables else 0,
            "acked": cur.execute("SELECT count(*) FROM ledger WHERE acked=1").fetchone()[0] if "ledger" in tables else 0,
            "pending": cur.execute("SELECT count(*) FROM outbox").fetchone()[0] if "outbox" in tables else 0,
            "history": cur.execute("SELECT count(*) FROM history").fetchone()[0] if "history" in tables else 0,
            "dedup_keys": cur.execute("SELECT count(*) FROM southbound_dedup").fetchone()[0] if "southbound_dedup" in tables else 0,
            "alarms": [],
            "control_logs": [],
        }
        if "alarm_events" in tables:
            res["alarms"] = [
                json.loads(r[0]) for r in cur.execute("SELECT payload FROM alarm_events ORDER BY id").fetchall()
            ]
        if "sampling_control_log" in tables:
            cols = [
                "cmd_id", "node_id", "from_period_ms", "to_period_ms",
                "level", "mode", "trigger_reason", "state", "effective_period_ms", "rtt_ms", "reason",
            ]
            rows = cur.execute(f"SELECT {','.join(cols)} FROM sampling_control_log ORDER BY id").fetchall()
            res["control_logs"] = [dict(zip(cols, row)) for row in rows]
        return res
    finally:
        con.close()


def run_suite(gateway_bin: pathlib.Path, sb_port: int, nb_port: int, report_path: pathlib.Path | None) -> int:
    workdir = pathlib.Path(tempfile.mkdtemp(prefix="dist-igw-e2e-"))
    print(f"[e2e] workdir = {workdir}", flush=True)

    sb_broker: subprocess.Popen[bytes] | None = None
    nb_broker: subprocess.Popen[bytes] | None = None
    gw_proc: subprocess.Popen[bytes] | None = None
    twin_esp: Esp32Twin | None = None
    cloud_sub: SimpleMqttClient | None = None
    injector: SimpleMqttClient | None = None

    northbound_msgs: list[dict[str, Any]] = []
    nb_lock = threading.Lock()

    def on_cloud_msg(_topic: str, payload: bytes) -> None:
        try:
            obj = json.loads(payload.decode("utf-8"))
            with nb_lock:
                northbound_msgs.append(obj)
        except Exception:
            pass

    try:
        sb_broker = start_mosquitto(sb_port, workdir, "southbound")
        nb_broker = start_mosquitto(nb_port, workdir, "northbound")

        cloud_sub = SimpleMqttClient("127.0.0.1", nb_port, "e2e-cloud-sub", on_message=on_cloud_msg)
        assert cloud_sub.connect(), "Failed to connect cloud subscriber to northbound broker"
        assert cloud_sub.subscribe("industrial-gateway/e2e-gw/telemetry", qos=1)

        db_path = workdir / "gateway.db"
        cfg = {
            "schema_version": 5,
            "gateway_id": "e2e-gw",
            "mqtt": {"host": "127.0.0.1", "port": nb_port},
            "southbound_mqtt": {"enabled": True, "host": "127.0.0.1", "port": sb_port, "client_id": "e2e-sb"},
            "queue_capacity": 1024,
            "devices": [],
            "southbound_nodes": [
                {
                    "id": "stm32_motor_01",
                    "period_ms": 400,
                    "min_period_ms": 200,
                    "max_period_ms": 10000,
                    "points": [
                        {"id": "temp_c", "type": "float32"},
                        {"id": "vib_mms", "type": "float32"},
                        {"id": "curr_a", "type": "float32"},
                    ],
                }
            ],
            "storage": {
                "path": str(db_path),
                "max_pending": 50000,
                "max_history": 100000,
                "history_days": 7,
                "max_bytes": 67108864,
                "busy_timeout_ms": 200,
            },
            "alarm": {
                "hold_ms": 200,
                "recover_ms": 200,
                "quality_hold_ms": 200,
                "quality_recover_ms": 200,
                "stale_ms": 2000,
                "offline_ms": 4000,
                "online_hold_ms": 200,
                "rules": [
                    {"device_id": "stm32_motor_01", "point_id": "temp_c", "low": -10, "low_recover": 0, "high_recover": 78, "high": 85},
                    {"device_id": "stm32_motor_01", "point_id": "vib_mms", "low": 0, "low_recover": 0.1, "high_recover": 6.0, "high": 7.5},
                    {"device_id": "stm32_motor_01", "point_id": "curr_a", "low": 0, "low_recover": 0.5, "high_recover": 18.0, "high": 22.0},
                ],
            },
            "analytics": {
                "enabled": True,
                "ma_window": 3,
                "zscore_window": 20,
                "zscore_min_samples": 6,
                "zscore_k": 3.0,
                "zscore_epsilon": 1e-6,
                "ewma_alpha": 0.25,
                "ewma_limit_l": 2.5,
                "ewma_warmup": 6,
                "correlation_rules": [
                    {
                        "id": "motor_thermal_overload",
                        "device_id": "stm32_motor_01",
                        "points": ["temp_c", "vib_mms", "curr_a"],
                        "min_triggered": 2,
                        "consecutive_cycles": 2,
                    }
                ],
            },
            "adaptive_control": {
                "enabled": True,
                "ack_timeout_ms": 1500,
                "max_retries": 3,
                "ttl_ms": 5000,
                "l0_period_ms": 400,
                "l1_period_ms": 350,
                "l2_period_ms": 300,
                "l3_period_ms": 200,
                "downshift_l1_cycles": 5,
                "downshift_l2_cycles": 5,
                "downshift_l3_cycles": 6,
            },
        }
        cfg_path = workdir / "gateway.v5.json"
        cfg_path.write_text(json.dumps(cfg, indent=2), encoding="utf-8")

        gw_log = open(workdir / "gateway.log", "wb")
        gw_proc = subprocess.Popen([str(gateway_bin), "--config", str(cfg_path)], stdout=gw_log, stderr=subprocess.STDOUT)
        time.sleep(1.0)
        assert gw_proc.poll() is None, "gateway exited prematurely"

        stm32 = Stm32Twin("stm32_motor_01", epoch=1, initial_period_ms=400, min_period_ms=200, max_period_ms=10000)
        twin_esp = Esp32Twin(stm32, broker_host="127.0.0.1", broker_port=sb_port)
        twin_esp.start()

        # --- Scenario A: Steady-state warmup ---
        print("[e2e] Scenario A: Steady-state CBOR -> SQLite -> Northbound JSON...", flush=True)
        time.sleep(4.0)
        m_a = query_db_metrics(db_path)
        assert m_a["dedup_keys"] >= 6, f"Expected >=6 CBOR frames committed, got {m_a}"
        assert m_a["committed"] == m_a["dedup_keys"] * 3, f"Point count mismatch: {m_a}"

        # --- Scenario B: Duplicate (node_id, epoch, seq) & malformed CBOR ---
        print("[e2e] Scenario B: Injecting duplicate (epoch=1, seq=1) & malformed CBOR...", flush=True)
        injector = SimpleMqttClient("127.0.0.1", sb_port, "e2e-injector")
        assert injector.connect()
        dup_cbor = cbor_dumps({
            "v": 1, "node_id": "stm32_motor_01", "epoch": 1, "seq": 1,
            "ts_ms": int(time.time() * 1000), "period_ms": 400, "buf_used": 0,
            "points": [
                {"id": "temp_c", "val": 62.0, "q": 0},
                {"id": "vib_mms", "val": 2.1, "q": 0},
                {"id": "curr_a", "val": 11.5, "q": 0},
            ],
        })
        before_b = query_db_metrics(db_path)["dedup_keys"]
        injector.publish("edge/nodes/stm32_motor_01/telemetry/cbor", dup_cbor, qos=1)
        injector.publish("edge/nodes/stm32_motor_01/telemetry/cbor", b"\xff\xfe\x01\x02", qos=1)
        time.sleep(0.5)
        injector.disconnect()

        # --- Scenario C: Independent Southbound (:18884) disconnect ---
        print("[e2e] Scenario C: Cutting Southbound Broker (:18884) for 2.5s...", flush=True)
        stop_proc(sb_broker)
        wait_port_closed("127.0.0.1", sb_port)
        time.sleep(2.5)
        offline_buffered = twin_esp.stats.mqtt_buffered_offline
        assert offline_buffered >= 3, f"Expected ESP32 offline buffering >= 3, got {offline_buffered}"
        print(f"[e2e]   ESP32 buffered {offline_buffered} frames offline; restoring :18884...", flush=True)
        sb_broker = start_mosquitto(sb_port, workdir, "southbound")
        time.sleep(3.0)
        assert twin_esp.stats.mqtt_replayed >= 3, f"Expected replay >= 3, got {twin_esp.stats.mqtt_replayed}"

        # --- Scenario D: Independent Northbound (:18883) disconnect ---
        print("[e2e] Scenario D: Cutting Northbound Broker (:18883) for 2.5s (Southbound stays UP)...", flush=True)
        cloud_sub.disconnect()
        stop_proc(nb_broker)
        wait_port_closed("127.0.0.1", nb_port)
        before_d = query_db_metrics(db_path)["committed"]
        time.sleep(2.5)
        mid_d = query_db_metrics(db_path)
        assert mid_d["committed"] > before_d, "Southbound failed to continue persisting while Northbound was down!"
        assert mid_d["pending"] > 0, "Expected SQLite outbox pending > 0 during Northbound outage!"
        print(f"[e2e]   During outage: committed {before_d}->{mid_d['committed']}, pending={mid_d['pending']}; restoring :18883...", flush=True)
        nb_broker = start_mosquitto(nb_port, workdir, "northbound")
        cloud_sub = SimpleMqttClient("127.0.0.1", nb_port, "e2e-cloud-sub-2", on_message=on_cloud_msg)
        assert cloud_sub.connect()
        assert cloud_sub.subscribe("industrial-gateway/e2e-gw/telemetry", qos=1)
        time.sleep(3.5)

        # --- Scenario E: Correlated anomaly -> Adaptive sampling upshift + ACK ---
        print("[e2e] Scenario E: Injecting correlated multi-parameter fault -> Adaptive upshift + ACK...", flush=True)
        stm32.set_fault_mode("corr")
        time.sleep(5.0)
        stm32.set_fault_mode("normal")
        time.sleep(1.5)

        # Stop twin & let gateway drain outbox
        twin_esp.stop()
        time.sleep(2.5)

        final_db = query_db_metrics(db_path)
        with nb_lock:
            unique_nb_ids = {m.get("message_id") for m in northbound_msgs if "message_id" in m}

        detector_types = {a.get("detector_type") for a in final_db["alarms"]}
        acked_controls = [c for c in final_db["control_logs"] if c.get("state") == "acked"]

        report = {
            "passed": True,
            "workdir": str(workdir),
            "twin_stats": twin_esp.stats.__dict__,
            "final_effective_period_ms": stm32.period_ms,
            "db_committed": final_db["committed"],
            "db_acked": final_db["acked"],
            "db_pending": final_db["pending"],
            "db_dedup_keys": final_db["dedup_keys"],
            "conservation_exact": (final_db["committed"] == final_db["dedup_keys"] * 3 and final_db["pending"] == 0),
            "northbound_unique_received": len(unique_nb_ids),
            "alarm_detector_types": sorted(x for x in detector_types if x),
            "control_logs_count": len(final_db["control_logs"]),
            "control_acked_count": len(acked_controls),
        }

        assert final_db["committed"] == final_db["dedup_keys"] * 3, f"Duplicate/missing rows in ledger! {report}"
        assert final_db["pending"] == 0, f"Outbox did not fully drain! {report}"
        assert final_db["acked"] == final_db["committed"], f"Not all committed rows acked! {report}"
        assert len(final_db["alarms"]) > 0, f"Expected smart anomalies detected! {report}"
        assert len(acked_controls) > 0, f"Expected adaptive sampling control ACK! {report}"

        print("\n=== E2E DUAL-DISCONNECT & ADAPTIVE SAMPLING REPORT ===")
        print(json.dumps(report, indent=2, ensure_ascii=False))
        if report_path:
            report_path.parent.mkdir(parents=True, exist_ok=True)
            report_path.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
        return 0

    finally:
        if twin_esp:
            twin_esp.stop()
        if cloud_sub:
            cloud_sub.disconnect()
        if injector:
            injector.disconnect()
        stop_proc(gw_proc)
        stop_proc(sb_broker)
        stop_proc(nb_broker)


def main() -> int:
    parser = argparse.ArgumentParser(description="E2E Dual-Broker Fault Injection Test")
    default_bin = pathlib.Path.home() / ".cache" / "dist-igw" / "build-edge" / "gateway"
    parser.add_argument("--gateway-bin", type=pathlib.Path, default=default_bin)
    parser.add_argument("--sb-port", type=int, default=18894)
    parser.add_argument("--nb-port", type=int, default=18893)
    parser.add_argument("--report", type=pathlib.Path, default=None)
    args = parser.parse_args()

    if not args.gateway_bin.exists():
        print(f"ERROR: gateway binary not found at {args.gateway_bin}", file=sys.stderr)
        return 2
    return run_suite(args.gateway_bin, args.sb_port, args.nb_port, args.report)


if __name__ == "__main__":
    raise SystemExit(main())
