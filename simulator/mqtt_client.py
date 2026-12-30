"""Minimal zero-dependency MQTT 3.1.1 QoS 0/1 client for the software twin and E2E tests.

Uses standard library `socket` + `threading` so the simulator and fault-injection
suite run cleanly out-of-the-box on any Python 3.10+ environment (including WSL
Ubuntu without system paho-mqtt installed).
"""

from __future__ import annotations

import socket
import struct
import threading
import time
from typing import Callable


def _encode_remaining_length(n: int) -> bytes:
    out = bytearray()
    while True:
        byte = n % 128
        n //= 128
        if n > 0:
            byte |= 0x80
        out.append(byte)
        if n == 0:
            break
    return bytes(out)


def _recv_exact(sock: socket.socket, n: int) -> bytes:
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("MQTT socket closed by peer")
        buf.extend(chunk)
    return bytes(buf)


def _read_remaining_length(sock: socket.socket) -> int:
    multiplier = 1
    value = 0
    for _ in range(4):
        b = _recv_exact(sock, 1)[0]
        value += (b & 0x7F) * multiplier
        if (b & 0x80) == 0:
            return value
        multiplier *= 128
    raise ValueError("Malformed MQTT remaining length")


def _encode_str(s: str) -> bytes:
    b = s.encode("utf-8")
    return struct.pack(">H", len(b)) + b


class SimpleMqttClient:
    """Thread-safe MQTT 3.1.1 client supporting QoS 1 publish & subscribe."""

    def __init__(
        self,
        host: str,
        port: int,
        client_id: str,
        keepalive: int = 10,
        on_message: Callable[[str, bytes], None] | None = None,
    ) -> None:
        self.host = host
        self.port = port
        self.client_id = client_id
        self.keepalive = keepalive
        self.on_message = on_message

        self._sock: socket.socket | None = None
        self._lock = threading.Lock()
        self._packet_id = 0
        self._pending_pubacks: dict[int, threading.Event] = {}
        self._pending_subacks: dict[int, threading.Event] = {}
        self._stop = threading.Event()
        self._connected = False
        self._rx_thread: threading.Thread | None = None
        self._ping_thread: threading.Thread | None = None

    @property
    def connected(self) -> bool:
        return self._connected

    def _next_pid(self) -> int:
        self._packet_id = (self._packet_id % 65535) + 1
        return self._packet_id

    def connect(self, timeout: float = 2.0) -> bool:
        self.disconnect()
        self._stop.clear()
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(timeout)
        try:
            sock.connect((self.host, self.port))
            var_hdr = _encode_str("MQTT") + bytes([0x04, 0x02]) + struct.pack(">H", self.keepalive)
            payload = _encode_str(self.client_id)
            pkt = bytes([0x10]) + _encode_remaining_length(len(var_hdr) + len(payload)) + var_hdr + payload
            sock.sendall(pkt)

            hdr = _recv_exact(sock, 1)[0]
            rem = _read_remaining_length(sock)
            body = _recv_exact(sock, rem)
            if (hdr >> 4) != 2 or len(body) < 2 or body[1] != 0:
                raise ConnectionError(f"MQTT CONNACK rejected: {body!r}")

            sock.settimeout(0.5)
            self._sock = sock
            self._connected = True
            self._rx_thread = threading.Thread(target=self._rx_loop, daemon=True)
            self._ping_thread = threading.Thread(target=self._ping_loop, daemon=True)
            self._rx_thread.start()
            self._ping_thread.start()
            return True
        except Exception:
            try:
                sock.close()
            except Exception:
                pass
            self._connected = False
            return False

    def disconnect(self) -> None:
        self._stop.set()
        self._connected = False
        with self._lock:
            sock = self._sock
            self._sock = None
            for ev in list(self._pending_pubacks.values()):
                ev.set()
            for ev in list(self._pending_subacks.values()):
                ev.set()
            self._pending_pubacks.clear()
            self._pending_subacks.clear()
        if sock is not None:
            try:
                sock.sendall(b"\xe0\x00")
            except Exception:
                pass
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except Exception:
                pass
            try:
                sock.close()
            except Exception:
                pass
        if self._rx_thread and self._rx_thread.is_alive() and threading.current_thread() != self._rx_thread:
            self._rx_thread.join(timeout=1.5)
        if self._ping_thread and self._ping_thread.is_alive() and threading.current_thread() != self._ping_thread:
            self._ping_thread.join(timeout=1.5)

    def subscribe(self, topic: str, qos: int = 1, timeout: float = 2.0) -> bool:
        if not self._connected:
            return False
        ev = threading.Event()
        with self._lock:
            if not self._sock:
                return False
            pid = self._next_pid()
            self._pending_subacks[pid] = ev
            body = struct.pack(">H", pid) + _encode_str(topic) + bytes([qos & 0x03])
            pkt = bytes([0x82]) + _encode_remaining_length(len(body)) + body
            try:
                self._sock.sendall(pkt)
            except Exception:
                self._pending_subacks.pop(pid, None)
                self._connected = False
                return False
        ok = ev.wait(timeout=timeout) and self._connected
        with self._lock:
            self._pending_subacks.pop(pid, None)
        return ok

    def publish(self, topic: str, payload: bytes, qos: int = 1, timeout: float = 2.0) -> bool:
        if not self._connected:
            return False
        ev = threading.Event() if qos == 1 else None
        pid = 0
        with self._lock:
            if not self._sock:
                return False
            body = _encode_str(topic)
            flags = 0x30 | ((qos & 0x03) << 1)
            if qos == 1:
                pid = self._next_pid()
                body += struct.pack(">H", pid)
                assert ev is not None
                self._pending_pubacks[pid] = ev
            body += payload
            pkt = bytes([flags]) + _encode_remaining_length(len(body)) + body
            try:
                self._sock.sendall(pkt)
            except Exception:
                if qos == 1:
                    self._pending_pubacks.pop(pid, None)
                self._connected = False
                return False
        if qos == 0:
            return True
        assert ev is not None
        acked = ev.wait(timeout=timeout) and self._connected
        with self._lock:
            self._pending_pubacks.pop(pid, None)
        return acked

    def _ping_loop(self) -> None:
        interval = max(1.0, self.keepalive / 2.0)
        while not self._stop.wait(interval):
            if not self._connected:
                break
            with self._lock:
                if not self._sock:
                    break
                try:
                    self._sock.sendall(b"\xc0\x00")
                except Exception:
                    self._connected = False
                    break

    def _rx_loop(self) -> None:
        while not self._stop.is_set() and self._connected:
            sock = self._sock
            if sock is None:
                break
            try:
                hdr = _recv_exact(sock, 1)[0]
                rem = _read_remaining_length(sock)
                body = _recv_exact(sock, rem) if rem > 0 else b""
            except socket.timeout:
                continue
            except Exception:
                self._connected = False
                with self._lock:
                    for ev in self._pending_pubacks.values():
                        ev.set()
                    for ev in self._pending_subacks.values():
                        ev.set()
                break

            ptype = hdr >> 4
            if ptype == 4 and len(body) >= 2:  # PUBACK
                pid = struct.unpack(">H", body[:2])[0]
                with self._lock:
                    ev = self._pending_pubacks.get(pid)
                if ev:
                    ev.set()
            elif ptype == 9 and len(body) >= 2:  # SUBACK
                pid = struct.unpack(">H", body[:2])[0]
                with self._lock:
                    ev = self._pending_subacks.get(pid)
                if ev:
                    ev.set()
            elif ptype == 3:  # PUBLISH
                qos = (hdr >> 1) & 0x03
                tlen = struct.unpack(">H", body[:2])[0]
                topic = body[2 : 2 + tlen].decode("utf-8", errors="replace")
                idx = 2 + tlen
                if qos > 0:
                    pid = struct.unpack(">H", body[idx : idx + 2])[0]
                    idx += 2
                    if qos == 1:
                        with self._lock:
                            if self._sock:
                                try:
                                    self._sock.sendall(bytes([0x40, 0x02]) + struct.pack(">H", pid))
                                except Exception:
                                    self._connected = False
                msg_payload = body[idx:]
                if self.on_message:
                    try:
                        self.on_message(topic, msg_payload)
                    except Exception:
                        pass
