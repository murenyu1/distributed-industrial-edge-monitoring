#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)"
edge_root="$repo_root/edge-gateway"
cd "$repo_root"

for command in cmake ninja c++ pkg-config python3 mosquitto flock; do
    if ! command -v "$command" >/dev/null; then
        printf '缺少命令 %s，请先按 README 安装依赖。\n' "$command" >&2
        exit 1
    fi
done

if [[ -z ${DISPLAY:-} && -z ${WAYLAND_DISPLAY:-} && -z ${QT_QPA_PLATFORM:-} ]]; then
    printf '未检测到图形会话，请在 Linux 桌面或启用 WSLg 的 Ubuntu 中运行。\n' >&2
    exit 1
fi

# Preserve WSLg XWayland compatibility settings (ISSUE-004 / ADR-010)
if [[ -n ${WSL_DISTRO_NAME:-} && -d /mnt/wslg && -n ${DISPLAY:-} && -z ${QT_QPA_PLATFORM:-} ]]; then
    export QT_QPA_PLATFORM=xcb
    export QT_XCB_NO_MITSHM=${QT_XCB_NO_MITSHM:-1}
    export QT_XCB_GL_INTEGRATION=${QT_XCB_GL_INTEGRATION:-none}
fi

state_root="${XDG_STATE_HOME:-$HOME/.local/state}/dist-industrial-gateway/demo"
mkdir -p "$state_root"
exec 9>"$state_root/launch.lock"
if ! flock -n 9; then
    printf '已有演示正在运行，请先关闭当前监控窗口。\n' >&2
    exit 1
fi

python3 - <<'PY'
from contextlib import ExitStack
import socket

with ExitStack() as stack:
    for port in (15020, 15021, 18883, 18884):
        listener = stack.enter_context(socket.socket())
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            listener.bind(("127.0.0.1", port))
        except OSError as error:
            raise SystemExit(f"端口 {port} 已被占用：{error}。请先关闭占用进程后重试。")
PY

build="${XDG_CACHE_HOME:-$HOME/.cache}/dist-igw/build-edge"
if ! cmake -S "$edge_root" -B "$build" -G Ninja -DCMAKE_BUILD_TYPE=Debug -DBUILD_TESTING=OFF; then
    printf 'CMake 配置失败，请检查依赖安装。\n' >&2
    exit 1
fi
cmake --build "$build" --parallel --target gateway_gui modbus_sim

state="$(mktemp -d "$state_root/session.XXXXXX")"
printf '%s\n' "$state" > "$state_root/latest_session"
printf '本次演示日志、故障模式文件与 SQLite 数据库目录：%s\n' "$state"
printf 'normal\n' > "$state/plc-a.mode"
printf 'normal\n' > "$state/plc-b.mode"
printf 'normal\n' > "$state/stm32_motor_01.mode"

python3 - "$state" "$repo_root/deploy/gateway.demo.json" <<'PY'
import json
import sys
from pathlib import Path

state = Path(sys.argv[1])
config = json.loads(Path(sys.argv[2]).read_text(encoding="utf-8"))
config["storage"]["path"] = str(state / "gateway.db")
(state / "gateway.json").write_text(json.dumps(config, indent=2), encoding="utf-8")
PY

pids=()
cleanup() {
    if (( ${#pids[@]} > 0 )); then
        kill "${pids[@]}" 2>/dev/null || true
        wait "${pids[@]}" 2>/dev/null || true
    fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
trap 'exit 129' HUP

# 1. Start Modbus TCP simulated devices
"$build/modbus_sim" 15020 "$state/plc-a.mode" > "$state/plc-a.log" 2>&1 & pids+=("$!")
"$build/modbus_sim" 15021 "$state/plc-b.mode" > "$state/plc-b.log" 2>&1 & pids+=("$!")

# 2. Start isolated dual Mosquitto Brokers (:18883 Northbound Cloud / :18884 Southbound Edge)
mosquitto -c "$repo_root/deploy/mosquitto_northbound.conf" > "$state/broker_north.log" 2>&1 & pids+=("$!")
mosquitto -c "$repo_root/deploy/mosquitto_southbound.conf" > "$state/broker_south.log" 2>&1 & pids+=("$!")

python3 - "${pids[@]}" <<'PY'
import os
import socket
import sys
import time

services = zip((15020, 15021, 18883, 18884), map(int, sys.argv[1:]))
deadline = time.monotonic() + 8
for port, pid in services:
    while True:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            raise SystemExit(f"端口 {port} 对应演示进程意外退出，请检查日志。")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                break
        except OSError:
            if time.monotonic() >= deadline:
                raise SystemExit(f"等待端口 {port} 就绪超时。")
            time.sleep(0.1)
PY

# 3. Start unified STM32 + ESP32 software twin publishing CBOR to :18884
python3 "$repo_root/simulator/edge_node_twin.py" \
    --node-id stm32_motor_01 \
    --epoch 1 \
    --broker-host 127.0.0.1 \
    --broker-port 18884 \
    --period-ms 2000 \
    --mode-file "$state/stm32_motor_01.mode" \
    > "$state/twin_motor01.log" 2>&1 &
pids+=("$!")

printf '提示：在另一个终端执行 bash deploy/inject_fault.sh <normal|spike|drift|corr|crc_error> 可实时向演示注入故障。\n'

# 4. Launch Qt6 GUI monitoring client
"$build/gateway_gui" --config "$state/gateway.json" > "$state/gateway.log" 2>&1 &
gui=$!
pids+=("$gui")
status=0
wait "$gui" || status=$?
unset 'pids[5]'
if (( status != 0 )); then
    printf 'Qt6 网关监控界面退出码为 %s，请查看 %s/gateway.log。\n' "$status" "$state" >&2
fi
exit "$status"
