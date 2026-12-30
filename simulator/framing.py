"""CRC-16-Modbus and STM32 <-> ESP32 UART binary framing (v2 typed + v1 legacy).

Wire layout (v2, see protocols/uart_frame_spec.md):
  [0x7E] [TYPE:1B] [LEN_LE:2B] [PAYLOAD:LEN B] [XOR(TYPE,LEN,PAYLOAD):1B] [0x7F]
"""

from __future__ import annotations

import dataclasses

START_BYTE = 0x7E
END_BYTE = 0x7F
MAX_PAYLOAD = 512

FRAME_TYPE_TELEMETRY = 0x01
FRAME_TYPE_STATUS = 0x02
FRAME_TYPE_CONTROL_CMD = 0x10
FRAME_TYPE_CONTROL_ACK = 0x11


def crc16_modbus(data: bytes) -> int:
    """CRC-16-Modbus (poly 0xA001, init 0xFFFF), identical to firmware-stm32/Core/Src/crc16.c."""
    crc = 0xFFFF
    for byte in data:
        crc ^= byte
        for _ in range(8):
            crc = (crc >> 1) ^ 0xA001 if (crc & 1) else (crc >> 1)
    return crc


def frame_v2(frame_type: int, payload: bytes) -> bytes:
    """Wrap CBOR payload into a v2 typed UART frame."""
    if not (1 <= len(payload) <= MAX_PAYLOAD):
        raise ValueError(f"UART v2 payload length out of range 1..{MAX_PAYLOAD}: {len(payload)}")
    header = bytes([frame_type & 0xFF]) + len(payload).to_bytes(2, "little")
    xor_val = 0
    for b in header:
        xor_val ^= b
    for b in payload:
        xor_val ^= b
    return bytes([START_BYTE]) + header + payload + bytes([xor_val & 0xFF, END_BYTE])


def frame_v1(payload: bytes) -> bytes:
    """Legacy Source A untyped frame: 0x7E | LEN_LE | PAYLOAD | XOR(PAYLOAD) | 0x7F."""
    if not (1 <= len(payload) <= MAX_PAYLOAD):
        raise ValueError(f"UART v1 payload length out of range: {len(payload)}")
    xor_val = 0
    for b in payload:
        xor_val ^= b
    return bytes([START_BYTE]) + len(payload).to_bytes(2, "little") + payload + bytes([xor_val & 0xFF, END_BYTE])


@dataclasses.dataclass
class DecodedFrame:
    frame_type: int
    payload: bytes


class FrameDecoderV2:
    """Streaming byte-by-byte UART v2 frame parser matching ESP32 bridge_rx.c."""

    _WAIT_SOF = 0
    _READ_TYPE = 1
    _READ_LEN_L = 2
    _READ_LEN_H = 3
    _READ_PAYLOAD = 4
    _READ_XOR = 5
    _WAIT_EOF = 6

    def __init__(self) -> None:
        self._state = self._WAIT_SOF
        self._type = 0
        self._len_l = 0
        self._length = 0
        self._xor = 0
        self._buf = bytearray()
        self.frames_seen = 0
        self.xor_errors = 0
        self.framing_errors = 0

    def reset(self) -> None:
        self._state = self._WAIT_SOF
        self._buf.clear()
        self._xor = 0

    def feed(self, data: bytes) -> list[DecodedFrame]:
        out: list[DecodedFrame] = []
        for b in data:
            if self._state == self._WAIT_SOF:
                if b == START_BYTE:
                    self._state = self._READ_TYPE
                    self._xor = 0
                    self._buf.clear()
            elif self._state == self._READ_TYPE:
                self._type = b
                self._xor ^= b
                self._state = self._READ_LEN_L
            elif self._state == self._READ_LEN_L:
                self._len_l = b
                self._xor ^= b
                self._state = self._READ_LEN_H
            elif self._state == self._READ_LEN_H:
                self._xor ^= b
                self._length = self._len_l | (b << 8)
                if self._length == 0 or self._length > MAX_PAYLOAD:
                    self.framing_errors += 1
                    self.reset()
                else:
                    self._state = self._READ_PAYLOAD
            elif self._state == self._READ_PAYLOAD:
                self._buf.append(b)
                self._xor ^= b
                if len(self._buf) == self._length:
                    self._state = self._READ_XOR
            elif self._state == self._READ_XOR:
                if (self._xor & 0xFF) != b:
                    self.xor_errors += 1
                    self.reset()
                else:
                    self._state = self._WAIT_EOF
            elif self._state == self._WAIT_EOF:
                if b == END_BYTE:
                    self.frames_seen += 1
                    out.append(DecodedFrame(frame_type=self._type, payload=bytes(self._buf)))
                else:
                    self.framing_errors += 1
                self.reset()
        return out
