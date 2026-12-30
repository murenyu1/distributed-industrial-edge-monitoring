#!/usr/bin/env python3
"""Local test-only MQTT relay with deterministic PUBACK loss/delay."""
import argparse
import json
from pathlib import Path
import signal
import socket
import threading
import time


def packet(stream):
    first = stream.recv(1)
    if not first:
        return None
    header = first
    size, multiplier = 0, 1
    for _ in range(4):
        byte = stream.recv(1)
        if not byte:
            raise EOFError("truncated MQTT length")
        header += byte
        size += (byte[0] & 127) * multiplier
        if byte[0] < 128:
            break
        multiplier *= 128
    else:
        raise ValueError("invalid MQTT length")
    if size > 1024 * 1024:
        raise ValueError("test packet too large")
    body = bytearray()
    while len(body) < size:
        chunk = stream.recv(size - len(body))
        if not chunk:
            raise EOFError("truncated MQTT payload")
        body.extend(chunk)
    return header + body


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=18884)
    parser.add_argument("--target-port", type=int, default=18883)
    parser.add_argument("--mode-file", type=Path, required=True)
    args = parser.parse_args()
    stopped = threading.Event()
    owned, threads = [], []
    lock = threading.Lock()
    signal.signal(signal.SIGTERM, lambda *_: stopped.set())
    signal.signal(signal.SIGINT, lambda *_: stopped.set())

    def relay(source, target, acknowledgments):
        try:
            while not stopped.is_set():
                data = packet(source)
                if data is None:
                    break
                if acknowledgments and data[0] >> 4 == 4:
                    mode = args.mode_file.read_text().strip()
                    print(json.dumps({"event": "puback", "mode": mode}), flush=True)
                    if mode == "drop":
                        continue
                    if mode == "delay" and stopped.wait(0.7):
                        break
                target.sendall(data)
        except (OSError, EOFError):
            pass
        finally:
            for stream in (source, target):
                try:
                    stream.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                stream.close()

    with socket.socket() as listener:
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind(("127.0.0.1", args.port))
        listener.listen(8)
        listener.settimeout(0.2)
        try:
            while not stopped.is_set():
                try:
                    client, _ = listener.accept()
                except socket.timeout:
                    continue
                try:
                    broker = socket.create_connection(("127.0.0.1", args.target_port), timeout=1)
                    broker.settimeout(None)
                except OSError:
                    client.close()
                    continue
                with lock:
                    owned.extend((client, broker))
                for source, target, ack in ((client, broker, False), (broker, client, True)):
                    thread = threading.Thread(target=relay, args=(source, target, ack))
                    thread.start()
                    threads.append(thread)
        finally:
            for stream in owned:
                try:
                    stream.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                stream.close()
            for thread in threads:
                thread.join(timeout=2)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
