"""Pure-Python RFC 8949 CBOR encoder/decoder interoperable with nlohmann::json::from_cbor.

Supports unsigned/negative integers, IEEE 754 float32/float64, byte strings,
UTF-8 text strings, arrays, maps, booleans, and null. Also retains Source A's
legacy 4-key Modbus reading CBOR helper for backward compatibility.
"""

from __future__ import annotations

import math
import struct
from typing import Any, Iterable

_MT_UINT = 0
_MT_NINT = 1
_MT_BSTR = 2
_MT_TSTR = 3
_MT_ARRAY = 4
_MT_MAP = 5
_MT_SIMPLE = 7


def _encode_head(major: int, value: int) -> bytes:
    prefix = major << 5
    if value < 24:
        return bytes([prefix | value])
    if value <= 0xFF:
        return bytes([prefix | 24, value])
    if value <= 0xFFFF:
        return bytes([prefix | 25]) + struct.pack(">H", value)
    if value <= 0xFFFFFFFF:
        return bytes([prefix | 26]) + struct.pack(">I", value)
    if value <= 0xFFFFFFFFFFFFFFFF:
        return bytes([prefix | 27]) + struct.pack(">Q", value)
    raise ValueError(f"CBOR integer out of uint64 range: {value}")


def dumps(obj: Any) -> bytes:
    """Encode a Python value to RFC 8949 CBOR bytes."""
    if obj is None:
        return b"\xf6"
    if isinstance(obj, bool):
        return b"\xf5" if obj else b"\xf4"
    if isinstance(obj, int):
        if obj >= 0:
            return _encode_head(_MT_UINT, obj)
        return _encode_head(_MT_NINT, -1 - obj)
    if isinstance(obj, float):
        if not math.isfinite(obj):
            raise ValueError("Refusing to encode non-finite float in CBOR telemetry")
        return bytes([(_MT_SIMPLE << 5) | 27]) + struct.pack(">d", obj)
    if isinstance(obj, (bytes, bytearray)):
        raw = bytes(obj)
        return _encode_head(_MT_BSTR, len(raw)) + raw
    if isinstance(obj, str):
        raw = obj.encode("utf-8")
        return _encode_head(_MT_TSTR, len(raw)) + raw
    if isinstance(obj, (list, tuple)):
        parts = [_encode_head(_MT_ARRAY, len(obj))]
        for item in obj:
            parts.append(dumps(item))
        return b"".join(parts)
    if isinstance(obj, dict):
        parts = [_encode_head(_MT_MAP, len(obj))]
        for k, v in obj.items():
            parts.append(dumps(k))
            parts.append(dumps(v))
        return b"".join(parts)
    raise TypeError(f"Unsupported CBOR type: {type(obj).__name__}")


def _decode_uint(buf: memoryview, pos: int, ai: int) -> tuple[int, int]:
    if ai < 24:
        return ai, pos
    if ai == 24:
        if pos + 1 > len(buf):
            raise ValueError("Truncated CBOR uint8")
        return buf[pos], pos + 1
    if ai == 25:
        if pos + 2 > len(buf):
            raise ValueError("Truncated CBOR uint16")
        return struct.unpack(">H", buf[pos : pos + 2])[0], pos + 2
    if ai == 26:
        if pos + 4 > len(buf):
            raise ValueError("Truncated CBOR uint32")
        return struct.unpack(">I", buf[pos : pos + 4])[0], pos + 4
    if ai == 27:
        if pos + 8 > len(buf):
            raise ValueError("Truncated CBOR uint64")
        return struct.unpack(">Q", buf[pos : pos + 8])[0], pos + 8
    raise ValueError(f"Unsupported CBOR additional info: {ai}")


def _decode_item(buf: memoryview, pos: int, depth: int = 0) -> tuple[Any, int]:
    if depth > 32:
        raise ValueError("CBOR nesting depth exceeded")
    if pos >= len(buf):
        raise ValueError("Unexpected end of CBOR buffer")
    initial = buf[pos]
    pos += 1
    major = initial >> 5
    ai = initial & 0x1F

    if major == _MT_UINT:
        return _decode_uint(buf, pos, ai)
    if major == _MT_NINT:
        val, pos = _decode_uint(buf, pos, ai)
        return -1 - val, pos
    if major == _MT_BSTR:
        length, pos = _decode_uint(buf, pos, ai)
        if pos + length > len(buf):
            raise ValueError("Truncated CBOR byte string")
        return bytes(buf[pos : pos + length]), pos + length
    if major == _MT_TSTR:
        length, pos = _decode_uint(buf, pos, ai)
        if pos + length > len(buf):
            raise ValueError("Truncated CBOR text string")
        return bytes(buf[pos : pos + length]).decode("utf-8"), pos + length
    if major == _MT_ARRAY:
        count, pos = _decode_uint(buf, pos, ai)
        arr = []
        for _ in range(count):
            item, pos = _decode_item(buf, pos, depth + 1)
            arr.append(item)
        return arr, pos
    if major == _MT_MAP:
        count, pos = _decode_uint(buf, pos, ai)
        mapping = {}
        for _ in range(count):
            k, pos = _decode_item(buf, pos, depth + 1)
            v, pos = _decode_item(buf, pos, depth + 1)
            mapping[k] = v
        return mapping, pos
    if major == _MT_SIMPLE:
        if ai == 20:
            return False, pos
        if ai == 21:
            return True, pos
        if ai == 22:
            return None, pos
        if ai == 25:
            if pos + 2 > len(buf):
                raise ValueError("Truncated CBOR float16")
            return struct.unpack(">e", buf[pos : pos + 2])[0], pos + 2
        if ai == 26:
            if pos + 4 > len(buf):
                raise ValueError("Truncated CBOR float32")
            return struct.unpack(">f", buf[pos : pos + 4])[0], pos + 4
        if ai == 27:
            if pos + 8 > len(buf):
                raise ValueError("Truncated CBOR float64")
            return struct.unpack(">d", buf[pos : pos + 8])[0], pos + 8
        raise ValueError(f"Unsupported CBOR simple/float value ai={ai}")
    raise ValueError(f"Unsupported CBOR major type {major}")


def loads(data: bytes | bytearray) -> Any:
    """Decode RFC 8949 CBOR bytes into a Python object."""
    view = memoryview(data)
    value, pos = _decode_item(view, 0, 0)
    if pos != len(view):
        raise ValueError("Trailing bytes after CBOR item")
    return value


def cbor_encode_modbus_reading(label: str, slave: int, ts_ms: int, regs: Iterable[int]) -> bytes:
    """Legacy Source A 4-key Modbus reading CBOR encoder."""
    return dumps({
        "label": label,
        "slave": int(slave),
        "ts_ms": int(ts_ms),
        "regs": [int(r) for r in regs],
    })
