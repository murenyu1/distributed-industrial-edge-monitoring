# STM32 ↔ ESP32 UART 二进制帧协议规范（v2.0）

> 继承源项目 A `docs/protocol_bridge.md` 的定界帧结构，并扩展 **帧类型字段（Frame Type）** 以支持双向通信（上行遥测/心跳/控制 ACK + 下行自适应采样控制）。

---

## 1. 物理层与串口参数

- **接口**：STM32 USART2 ↔ ESP32 UART2（全双工）
- **波特率**：`115200 bps`，8N1，无硬件流控
- **最大载荷长度**：`512` 字节（`BRIDGE_MAX_PAYLOAD = 512`）

---

## 2. 二进制帧布局（双向统一）

| 字节偏移 | 长度 | 字段名 | 说明 |
|---|---|---|---|
| `0` | 1 B | `SOF` | 帧起始标志，固定 `0x7E` |
| `1` | 1 B | `TYPE` | 帧类型字节（见下表） |
| `2..3` | 2 B | `LEN` | `PAYLOAD` 字节长度（小端无符号 `uint16_t`，范围 `1..512`） |
| `4..(3+LEN)` | `LEN` B | `PAYLOAD` | CBOR 编码载荷（见 `protocols/cbor_schema.md`） |
| `4+LEN` | 1 B | `XOR` | `TYPE`、`LEN_L`、`LEN_H` 与全部 `PAYLOAD` 字节的按位异或校验值 |
| `5+LEN` | 1 B | `EOF` | 帧结束标志，固定 `0x7F` |

> **向后兼容模式（Legacy v1 帧）**：源项目 A 的历史单向遥测帧不含 `TYPE` 字节（`0x7E | LEN_L | LEN_H | PAYLOAD | XOR(PAYLOAD) | 0x7F`）。在 `simulator/` 与纯 C 解析测试中同时提供 `v1` 兼容选项，本项目新链路默认使用 `v2` 带 `TYPE` 字段帧。

---

## 3. 帧类型定义（`TYPE`）

| 枚举值 | 名称 | 方向 | 对应南向 MQTT Topic |
|---|---|---|---|
| `0x01` | `FRAME_TYPE_TELEMETRY` | STM32 → ESP32 | `edge/nodes/<node_id>/telemetry/cbor` |
| `0x02` | `FRAME_TYPE_STATUS` | STM32 → ESP32 | `edge/nodes/<node_id>/status` |
| `0x10` | `FRAME_TYPE_CONTROL_CMD` | ESP32 → STM32 | `edge/nodes/<node_id>/control/sampling` |
| `0x11` | `FRAME_TYPE_CONTROL_ACK` | STM32 → ESP32 | `edge/nodes/<node_id>/control/ack` |

---

## 4. STM32 端硬件安全限幅与执行语义

1. 固件内置编译期/配置期硬限幅：
   - `MIN_SAMPLING_PERIOD_MS = 200`（防止 RS-485 9600/115200bps 轮询来不及完成导致队列堆积）
   - `MAX_SAMPLING_PERIOD_MS = 10000`（防止采样过慢导致故障漏检）
2. STM32 收到 `FRAME_TYPE_CONTROL_CMD` 后：
   - 校验帧 XOR 与 CBOR 字段；
   - 若 `cmd_id` 与最近一次已执行 `cmd_id` 相同 → 幂等返回 `status = "duplicate_ignored"` 与当前 `effective_period_ms`；
   - 若 `target_period_ms < MIN_SAMPLING_PERIOD_MS` 或 `target_period_ms > MAX_SAMPLING_PERIOD_MS` → **拒绝修改**（保护硬件总线），返回 `status = "rejected"`、`reason = "out_of_hardware_bounds"`、`effective_period_ms = <当前周期>`；
   - 若合法 → 原子更新 FreeRTOS 采集任务周期变量，返回 `status = "applied"`、`effective_period_ms = target_period_ms`。
3. 所有回执均封装为 `FRAME_TYPE_CONTROL_ACK` 发回 ESP32，由 ESP32 立即发布至 `edge/nodes/<node_id>/control/ack`。

---

## 5. 校验与错误恢复策略

- 接收端采用逐字节状态机（`WAIT_SOF → READ_TYPE → READ_LEN_L → READ_LEN_H → READ_PAYLOAD → READ_XOR → WAIT_EOF`）。
- 若 `LEN == 0` 或 `LEN > 512`、XOR 校验失败或 `EOF != 0x7F`：递增对应错误计数器，立即重置状态机为 `WAIT_SOF` 同步下一帧，不产生阻塞或内存越界。
