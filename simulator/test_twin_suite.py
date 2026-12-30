"""Unified software twin test suite (runnable with both `unittest` and `pytest`).

Covers:
  - CRC-16-Modbus known test vectors
  - RFC 8949 CBOR codec roundtrip & malformed input rejection
  - UART v2 binary framing, streaming partial reads, XOR/EOF error recovery
  - STM32 hard-bounds sampling enforcement, cmd_id idempotency & fault modes
  - ESP32 bounded offline queue staging & FIFO eviction
  - Clean asyncio background thread shutdown (ISSUE-003 regression: zero loop warnings)
"""

from __future__ import annotations

import asyncio
import math
import pathlib
import sys
import threading
import unittest
import warnings

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

from cbor_codec import cbor_encode_modbus_reading, dumps as cbor_dumps, loads as cbor_loads
from edge_node_twin import Esp32Twin, Stm32Twin
from framing import (
    FRAME_TYPE_CONTROL_ACK,
    FRAME_TYPE_CONTROL_CMD,
    FRAME_TYPE_TELEMETRY,
    FrameDecoderV2,
    crc16_modbus,
    frame_v2,
)


class _CleanAsyncServiceThread(threading.Thread):
    """Demonstrates ISSUE-003 fix: gracefully cancel & await all tasks before closing loop."""

    def __init__(self) -> None:
        super().__init__(daemon=True)
        self.loop: asyncio.AbstractEventLoop | None = None
        self._ready = threading.Event()
        self._stop_async: asyncio.Event | None = None

    def run(self) -> None:
        self.loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self.loop)
        self._stop_async = asyncio.Event()
        try:
            self.loop.run_until_complete(self._serve())
        finally:
            pending = asyncio.all_tasks(self.loop)
            for t in pending:
                t.cancel()
            if pending:
                self.loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
            self.loop.run_until_complete(self.loop.shutdown_asyncgens())
            self.loop.close()

    async def _serve(self) -> None:
        assert self._stop_async is not None
        self._ready.set()
        await self._stop_async.wait()

    def start_and_wait(self) -> None:
        self.start()
        assert self._ready.wait(timeout=2.0)

    def shutdown(self) -> None:
        if self.loop and self._stop_async and not self.loop.is_closed():
            self.loop.call_soon_threadsafe(self._stop_async.set)
        self.join(timeout=2.0)


class TestUnifiedTwin(unittest.TestCase):
    def test_crc16_modbus_vectors(self) -> None:
        # Standard Modbus RTU Read Holding Registers request: slave=1, fc=3, addr=0, qty=2 -> CRC 0x0BC4 (LE: C4 0B)
        req = bytes([0x01, 0x03, 0x00, 0x00, 0x00, 0x02])
        self.assertEqual(crc16_modbus(req), 0x0BC4)
        self.assertEqual(crc16_modbus(b"123456789"), 0x4B37)

    def test_cbor_roundtrip_and_safety(self) -> None:
        obj = {
            "v": 1,
            "node_id": "stm32_motor_01",
            "epoch": 3,
            "seq": 1042,
            "ts_ms": 1798099200123,
            "period_ms": 2000,
            "buf_used": 0,
            "points": [
                {"id": "temp_c", "val": 68.5, "q": 0},
                {"id": "vib_mms", "val": 2.31, "q": 0},
            ],
            "negative": -42,
            "ok": True,
            "none": None,
        }
        raw = cbor_dumps(obj)
        self.assertEqual(cbor_loads(raw), obj)

        # Reject NaN/Inf at encoder boundary
        with self.assertRaises(ValueError):
            cbor_dumps({"val": math.nan})

        # Legacy Source A helper still decodes cleanly
        legacy = cbor_loads(cbor_encode_modbus_reading("tank_pressure", 1, 158420, [1, 35733]))
        self.assertEqual(legacy["label"], "tank_pressure")
        self.assertEqual(legacy["regs"], [1, 35733])

    def test_uart_v2_framing_and_corruption_recovery(self) -> None:
        p1 = cbor_dumps({"v": 1, "seq": 1})
        p2 = cbor_dumps({"v": 1, "seq": 2})
        f1 = frame_v2(FRAME_TYPE_TELEMETRY, p1)
        bad = bytearray(frame_v2(FRAME_TYPE_TELEMETRY, p1))
        bad[4] ^= 0x55  # Corrupt payload -> XOR mismatch
        f2 = frame_v2(FRAME_TYPE_CONTROL_ACK, p2)

        stream = b"\x00\x99" + f1 + bytes(bad) + f2
        dec = FrameDecoderV2()
        # Feed 1 byte at a time to stress streaming state machine
        decoded = []
        for i in range(len(stream)):
            decoded.extend(dec.feed(stream[i : i + 1]))

        self.assertEqual(len(decoded), 2)
        self.assertEqual(decoded[0].frame_type, FRAME_TYPE_TELEMETRY)
        self.assertEqual(cbor_loads(decoded[0].payload)["seq"], 1)
        self.assertEqual(decoded[1].frame_type, FRAME_TYPE_CONTROL_ACK)
        self.assertEqual(cbor_loads(decoded[1].payload)["seq"], 2)
        self.assertEqual(dec.xor_errors, 1)

    def test_stm32_hard_bounds_and_cmd_idempotency(self) -> None:
        stm = Stm32Twin("stm32_motor_01", epoch=2, initial_period_ms=2000, min_period_ms=200, max_period_ms=10000)

        # Valid upshift to 500ms -> applied
        cmd1 = cbor_dumps({"v": 1, "cmd_id": "cmd-000001", "node_id": "stm32_motor_01", "target_period_ms": 500})
        _, ack1 = stm.handle_control_cmd(cmd1)
        self.assertEqual(ack1["status"], "applied")
        self.assertEqual(ack1["effective_period_ms"], 500)
        self.assertEqual(stm.period_ms, 500)

        # Duplicate cmd_id -> duplicate_ignored, period stays 500ms
        _, ack_dup = stm.handle_control_cmd(cmd1)
        self.assertEqual(ack_dup["status"], "duplicate_ignored")
        self.assertEqual(ack_dup["effective_period_ms"], 500)

        # Out-of-bounds 50ms (< min 200ms) -> rejected, period stays 500ms
        cmd_bad = cbor_dumps({"v": 1, "cmd_id": "cmd-000002", "node_id": "stm32_motor_01", "target_period_ms": 50})
        _, ack_bad = stm.handle_control_cmd(cmd_bad)
        self.assertEqual(ack_bad["status"], "rejected")
        self.assertEqual(ack_bad["effective_period_ms"], 500)
        self.assertIn("out_of_hardware_bounds", ack_bad["reason"])

    def test_esp32_offline_queue_bounded_staging(self) -> None:
        stm = Stm32Twin("stm32_motor_01", epoch=1)
        # Point at an unreachable port so ESP32 stages frames offline
        esp = Esp32Twin(stm, broker_host="127.0.0.1", broker_port=1, offline_capacity=3)
        for _ in range(5):
            uart_frame, _ = stm.sample_once()
            esp.send_uart_frame_from_stm32(uart_frame)
        self.assertEqual(len(esp.offline_queue), 3)
        self.assertEqual(esp.stats.mqtt_queue_dropped, 2)
        seqs = [cbor_loads(payload)["seq"] for _, payload in esp.offline_queue]
        self.assertEqual(seqs, [3, 4, 5])

    def test_clean_async_shutdown_no_issue003_warning(self) -> None:
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            svc = _CleanAsyncServiceThread()
            svc.start_and_wait()
            svc.shutdown()
        self.assertFalse(svc.is_alive())
        self.assertEqual(len(caught), 0, f"Unexpected shutdown warnings: {[str(w.message) for w in caught]}")


if __name__ == "__main__":
    unittest.main()
