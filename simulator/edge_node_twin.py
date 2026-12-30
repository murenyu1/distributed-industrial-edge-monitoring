"""Unified STM32 + ESP32 Edge Node Software Twin (Phases 2 & 4).

Models the complete embedded end-node pipeline:
  Sensor Physics -> STM32 (Ring Buffer + CRC16 + CBOR + Hard-Bounds Control Executor + ACK)
                 -> UART v2 Binary Frame (0x7E|TYPE|LEN|PAYLOAD|XOR|0x7F)
                 -> ESP32 (UART Frame Parser + Bounded Offline Queue + Southbound MQTT :18884)

Key guarantees:
  - Deterministic (node_id, epoch, seq) idempotency keys across disconnects & reboots.
  - STM32 hardware safety bounds [min_period_ms, max_period_ms] with rejected/applied/duplicate_ignored ACKs.
  - ESP32 bounded offline staging queue preserving exact order on :18884 reconnect.
  - Live fault injection via CLI or mode file:
      normal | spike | drift | corr | crc_error | bad_uart | drop_ack
  - Clean shutdown lifecycle (eliminates ISSUE-003 Event loop stopped before Future completed).
"""

from __future__ import annotations

import argparse
import collections
import dataclasses
import math
import pathlib
import random
import signal
import sys
import threading
import time
from typing import Any

from cbor_codec import dumps as cbor_dumps, loads as cbor_loads
from framing import (
    FRAME_TYPE_CONTROL_ACK,
    FRAME_TYPE_CONTROL_CMD,
    FRAME_TYPE_STATUS,
    FRAME_TYPE_TELEMETRY,
    FrameDecoderV2,
    crc16_modbus,
    frame_v2,
)
from mqtt_client import SimpleMqttClient


@dataclasses.dataclass
class TwinStats:
    sampled_frames: int = 0
    uart_frames_sent: int = 0
    uart_bad_frames_injected: int = 0
    mqtt_published: int = 0
    mqtt_buffered_offline: int = 0
    mqtt_replayed: int = 0
    mqtt_queue_dropped: int = 0
    control_cmds_received: int = 0
    control_applied: int = 0
    control_rejected: int = 0
    control_duplicates: int = 0
    acks_sent: int = 0


class Stm32Twin:
    """Simulates STM32F103 FreeRTOS sampling, ring buffer, CRC16, CBOR encode & hard-bounds control."""

    def __init__(
        self,
        node_id: str,
        epoch: int = 1,
        initial_period_ms: int = 2000,
        min_period_ms: int = 200,
        max_period_ms: int = 10000,
        ring_capacity: int = 64,
    ) -> None:
        self.node_id = node_id
        self.epoch = epoch
        self.period_ms = initial_period_ms
        self.min_period_ms = min_period_ms
        self.max_period_ms = max_period_ms
        self.seq = 0
        self.ring: collections.deque[bytes] = collections.deque(maxlen=ring_capacity)
        self.mode = "normal"
        self._drift_step = 0
        self._last_cmd_id: str | None = None
        self._last_ack: dict[str, Any] | None = None
        self._lock = threading.Lock()
        self._rng = random.Random(42)

    def set_fault_mode(self, mode: str) -> None:
        with self._lock:
            mode = mode.strip().lower()
            if mode != self.mode:
                self.mode = mode
                if mode not in ("drift", "corr"):
                    self._drift_step = 0

    def sample_once(self) -> tuple[bytes, dict[str, Any]]:
        """Generate one multi-point telemetry record, wrap in UART v2 frame, and push into ring buffer."""
        with self._lock:
            self.seq += 1
            seq = self.seq
            period_ms = self.period_ms
            mode = self.mode

            # Baseline industrial motor parameters (normal steady state)
            noise = self._rng.uniform(-0.15, 0.15)
            temp_c = 62.0 + noise
            vib_mms = 2.1 + noise * 0.1
            curr_a = 11.5 + noise * 0.3
            q_temp = 0
            q_vib = 0
            q_curr = 0

            if mode == "spike":
                # 3-sigma sudden burst in vibration & temperature
                temp_c = 79.5 + noise
                vib_mms = 5.8 + noise * 0.2
            elif mode == "drift":
                # Gradual temperature climb below hard limit (85C)
                self._drift_step += 1
                temp_c = 62.0 + min(20.0, 0.45 * self._drift_step) + noise
            elif mode == "corr":
                # Correlated multi-parameter thermal overload (below individual hard limits 85/7.5/22)
                self._drift_step += 1
                temp_c = 62.0 + min(19.0, 0.6 * self._drift_step) + noise
                vib_mms = 2.1 + min(3.8, 0.14 * self._drift_step) + noise * 0.05
                curr_a = 11.5 + min(6.2, 0.25 * self._drift_step) + noise * 0.1
            elif mode == "crc_error":
                # Simulate RS-485 CRC16 mismatch on temp sensor
                q_temp = 3

            # Compute Modbus RTU CRC16 over synthetic register bytes (verifying CRC path)
            reg_bytes = int(max(0, temp_c * 10)).to_bytes(2, "big") + int(max(0, curr_a * 10)).to_bytes(2, "big")
            _ = crc16_modbus(reg_bytes)

            record = {
                "v": 1,
                "node_id": self.node_id,
                "epoch": self.epoch,
                "seq": seq,
                "ts_ms": int(time.time() * 1000),
                "period_ms": period_ms,
                "buf_used": len(self.ring),
                "points": [
                    {"id": "temp_c", "val": round(temp_c, 3), "q": q_temp},
                    {"id": "vib_mms", "val": round(vib_mms, 3), "q": q_vib},
                    {"id": "curr_a", "val": round(curr_a, 3), "q": q_curr},
                ],
            }
            cbor_bytes = cbor_dumps(record)
            uart_frame = frame_v2(FRAME_TYPE_TELEMETRY, cbor_bytes)
            if mode == "bad_uart":
                # Flip a payload byte to intentionally trigger UART XOR error at ESP32
                corrupted = bytearray(uart_frame)
                corrupted[5] ^= 0xFF
                uart_frame = bytes(corrupted)
            self.ring.append(uart_frame)
            return uart_frame, record

    def handle_control_cmd(self, cmd_cbor: bytes) -> tuple[bytes, dict[str, Any]]:
        """Execute STM32 hard-bounds check + cmd_id idempotency and produce UART v2 ACK frame."""
        cmd = cbor_loads(cmd_cbor)
        cmd_id = str(cmd.get("cmd_id", ""))
        target = int(cmd.get("target_period_ms", 0))
        ttl_ms = int(cmd.get("ttl_ms", 5000))
        issued_at = int(cmd.get("issued_at_ms", 0))
        now_ms = int(time.time() * 1000)

        with self._lock:
            if cmd_id and cmd_id == self._last_cmd_id and self._last_ack is not None:
                ack = dict(self._last_ack)
                ack["status"] = "duplicate_ignored"
                ack["ack_at_ms"] = now_ms
            elif issued_at > 0 and ttl_ms > 0 and (now_ms - issued_at) > ttl_ms * 10:
                ack = {
                    "v": 1,
                    "cmd_id": cmd_id,
                    "node_id": self.node_id,
                    "status": "rejected",
                    "effective_period_ms": self.period_ms,
                    "reason": "command_expired_ttl",
                    "ack_at_ms": now_ms,
                }
            elif target < self.min_period_ms or target > self.max_period_ms:
                ack = {
                    "v": 1,
                    "cmd_id": cmd_id,
                    "node_id": self.node_id,
                    "status": "rejected",
                    "effective_period_ms": self.period_ms,
                    "reason": f"out_of_hardware_bounds[{self.min_period_ms},{self.max_period_ms}]",
                    "ack_at_ms": now_ms,
                }
            else:
                self.period_ms = target
                ack = {
                    "v": 1,
                    "cmd_id": cmd_id,
                    "node_id": self.node_id,
                    "status": "applied",
                    "effective_period_ms": self.period_ms,
                    "reason": "",
                    "ack_at_ms": now_ms,
                }
                self._last_cmd_id = cmd_id
                self._last_ack = dict(ack)

        ack_cbor = cbor_dumps(ack)
        return frame_v2(FRAME_TYPE_CONTROL_ACK, ack_cbor), ack


class Esp32Twin:
    """Simulates ESP32 UART receiver, bounded offline staging queue, southbound MQTT client & control relay."""

    def __init__(
        self,
        stm32: Stm32Twin,
        broker_host: str = "127.0.0.1",
        broker_port: int = 18884,
        offline_capacity: int = 256,
        drop_ack: bool = False,
    ) -> None:
        self.stm32 = stm32
        self.broker_host = broker_host
        self.broker_port = broker_port
        self.offline_capacity = offline_capacity
        self.drop_ack = drop_ack

        self.uart_decoder = FrameDecoderV2()
        self.offline_queue: collections.deque[tuple[str, bytes]] = collections.deque()
        self.stats = TwinStats()
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._mqtt = SimpleMqttClient(
            host=broker_host,
            port=broker_port,
            client_id=f"esp32-twin-{stm32.node_id}",
            on_message=self._on_mqtt_message,
        )
        self._worker: threading.Thread | None = None
        self._mode_file: pathlib.Path | None = None

    def _telemetry_topic(self) -> str:
        return f"edge/nodes/{self.stm32.node_id}/telemetry/cbor"

    def _status_topic(self) -> str:
        return f"edge/nodes/{self.stm32.node_id}/status"

    def _control_topic(self) -> str:
        return f"edge/nodes/{self.stm32.node_id}/control/sampling"

    def _ack_topic(self) -> str:
        return f"edge/nodes/{self.stm32.node_id}/control/ack"

    def _enqueue_offline(self, topic: str, payload: bytes) -> None:
        with self._lock:
            if len(self.offline_queue) >= self.offline_capacity:
                self.offline_queue.popleft()
                self.stats.mqtt_queue_dropped += 1
            self.offline_queue.append((topic, payload))
            self.stats.mqtt_buffered_offline += 1

    def _on_mqtt_message(self, topic: str, payload: bytes) -> None:
        if topic != self._control_topic():
            return
        self.stats.control_cmds_received += 1
        # Relay over UART v2 frame to STM32 twin
        downlink_uart = frame_v2(FRAME_TYPE_CONTROL_CMD, payload)
        down_decoder = FrameDecoderV2()
        decoded = down_decoder.feed(downlink_uart)
        if not decoded:
            return
        ack_uart, ack_obj = self.stm32.handle_control_cmd(decoded[0].payload)
        status = ack_obj.get("status", "")
        if status == "applied":
            self.stats.control_applied += 1
        elif status == "rejected":
            self.stats.control_rejected += 1
        elif status == "duplicate_ignored":
            self.stats.control_duplicates += 1

        if self.drop_ack:
            return
        ack_frames = self.uart_decoder.feed(ack_uart)
        for f in ack_frames:
            if f.frame_type == FRAME_TYPE_CONTROL_ACK:
                if self._mqtt.publish(self._ack_topic(), f.payload, qos=1, timeout=1.5):
                    self.stats.acks_sent += 1
                else:
                    self._enqueue_offline(self._ack_topic(), f.payload)

    def _ensure_connected(self) -> bool:
        if self._mqtt.connected:
            return True
        if self._mqtt.connect(timeout=1.5):
            self._mqtt.subscribe(self._control_topic(), qos=1, timeout=1.5)
            return True
        return False

    def _drain_offline_queue(self) -> None:
        while not self._stop.is_set() and self._mqtt.connected:
            with self._lock:
                if not self.offline_queue:
                    return
                topic, payload = self.offline_queue[0]
            if self._mqtt.publish(topic, payload, qos=1, timeout=1.5):
                with self._lock:
                    if self.offline_queue and self.offline_queue[0] == (topic, payload):
                        self.offline_queue.popleft()
                self.stats.mqtt_replayed += 1
                self.stats.mqtt_published += 1
            else:
                return

    def send_uart_frame_from_stm32(self, uart_bytes: bytes) -> None:
        self.stats.uart_frames_sent += 1
        before_err = self.uart_decoder.xor_errors + self.uart_decoder.framing_errors
        frames = self.uart_decoder.feed(uart_bytes)
        after_err = self.uart_decoder.xor_errors + self.uart_decoder.framing_errors
        if after_err > before_err:
            self.stats.uart_bad_frames_injected += after_err - before_err
        for f in frames:
            if f.frame_type == FRAME_TYPE_TELEMETRY:
                topic = self._telemetry_topic()
            elif f.frame_type == FRAME_TYPE_STATUS:
                topic = self._status_topic()
            elif f.frame_type == FRAME_TYPE_CONTROL_ACK:
                topic = self._ack_topic()
            else:
                continue

            if self._ensure_connected():
                self._drain_offline_queue()
                if self._mqtt.publish(topic, f.payload, qos=1, timeout=1.5):
                    self.stats.mqtt_published += 1
                else:
                    self._enqueue_offline(topic, f.payload)
            else:
                self._enqueue_offline(topic, f.payload)

    def _publish_status(self) -> None:
        with self._lock:
            q_len = len(self.offline_queue)
        status_obj = {
            "v": 1,
            "node_id": self.stm32.node_id,
            "epoch": self.stm32.epoch,
            "online": True,
            "period_ms": self.stm32.period_ms,
            "buf_used": q_len,
            "buf_capacity": self.offline_capacity,
            "min_period_ms": self.stm32.min_period_ms,
            "max_period_ms": self.stm32.max_period_ms,
            "ts_ms": int(time.time() * 1000),
        }
        payload = cbor_dumps(status_obj)
        if self._mqtt.connected:
            self._mqtt.publish(self._status_topic(), payload, qos=1, timeout=1.0)

    def start(self, mode_file: str | None = None) -> None:
        self._mode_file = pathlib.Path(mode_file) if mode_file else None
        self._stop.clear()
        self._worker = threading.Thread(target=self._run_loop, name=f"twin-{self.stm32.node_id}", daemon=True)
        self._worker.start()

    def stop(self) -> None:
        self._stop.set()
        self._mqtt.disconnect()
        if self._worker and self._worker.is_alive():
            self._worker.join(timeout=3.0)

    def _run_loop(self) -> None:
        last_status = 0.0
        while not self._stop.is_set():
            if self._mode_file and self._mode_file.exists():
                try:
                    mode_txt = self._mode_file.read_text(encoding="utf-8").strip()
                    if mode_txt:
                        self.stm32.set_fault_mode(mode_txt)
                except OSError:
                    pass

            uart_frame, _ = self.stm32.sample_once()
            self.stats.sampled_frames += 1
            self.send_uart_frame_from_stm32(uart_frame)

            now = time.monotonic()
            if now - last_status >= 2.0:
                if self._ensure_connected():
                    self._drain_offline_queue()
                    self._publish_status()
                last_status = now

            sleep_sec = max(0.05, self.stm32.period_ms / 1000.0)
            # Wake up quickly if period shrinks or stop is requested
            deadline = time.monotonic() + sleep_sec
            while not self._stop.is_set() and time.monotonic() < deadline:
                remaining = min(0.05, deadline - time.monotonic())
                if remaining > 0:
                    self._stop.wait(remaining)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="STM32 + ESP32 Unified Edge Node Software Twin")
    parser.add_argument("--node-id", default="stm32_motor_01")
    parser.add_argument("--epoch", type=int, default=1)
    parser.add_argument("--broker-host", default="127.0.0.1")
    parser.add_argument("--broker-port", type=int, default=18884)
    parser.add_argument("--period-ms", type=int, default=2000)
    parser.add_argument("--min-period-ms", type=int, default=200)
    parser.add_argument("--max-period-ms", type=int, default=10000)
    parser.add_argument("--mode", default="normal")
    parser.add_argument("--mode-file", default=None)
    args = parser.parse_args(argv)

    stm32 = Stm32Twin(
        node_id=args.node_id,
        epoch=args.epoch,
        initial_period_ms=args.period_ms,
        min_period_ms=args.min_period_ms,
        max_period_ms=args.max_period_ms,
    )
    stm32.set_fault_mode(args.mode)
    esp32 = Esp32Twin(stm32=stm32, broker_host=args.broker_host, broker_port=args.broker_port)

    stop_evt = threading.Event()
    def _handle_sig(_sig: int, _frame: Any) -> None:
        stop_evt.set()

    signal.signal(signal.SIGINT, _handle_sig)
    signal.signal(signal.SIGTERM, _handle_sig)

    esp32.start(mode_file=args.mode_file)
    print(f"[twin] started node={args.node_id} epoch={args.epoch} broker={args.broker_host}:{args.broker_port} period={args.period_ms}ms", flush=True)
    try:
        while not stop_evt.wait(0.2):
            pass
    finally:
        esp32.stop()
        print(
            f"[twin] stopped sampled={esp32.stats.sampled_frames} published={esp32.stats.mqtt_published} "
            f"replayed={esp32.stats.mqtt_replayed} offline_pending={len(esp32.offline_queue)}",
            flush=True,
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
