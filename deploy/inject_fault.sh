#!/usr/bin/env bash
set -euo pipefail

mode="${1:-}"
if [[ -z "$mode" ]]; then
    echo "用法：bash deploy/inject_fault.sh <normal|spike|drift|corr|crc_error|bad_uart>"
    exit 2
fi

state_root="${XDG_STATE_HOME:-$HOME/.local/state}/dist-industrial-gateway/demo"
if [[ ! -f "$state_root/latest_session" ]]; then
    echo "未找到运行中的演示会话，请先运行 bash deploy/start_demo.sh" >&2
    exit 1
fi

session="$(cat "$state_root/latest_session")"
if [[ ! -d "$session" ]]; then
    echo "演示会话目录不存在：$session" >&2
    exit 1
fi

printf '%s\n' "$mode" > "$session/stm32_motor_01.mode"
echo "已向 stm32_motor_01 注入故障模式：$mode（文件：$session/stm32_motor_01.mode）"
