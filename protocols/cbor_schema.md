# 南向 CBOR 与北向 JSON 数据 Schema 规范（v1.0）

> 关联决策：ADR-006（`nlohmann::json::from_cbor`）、ADR-008（控制与 ACK）、ADR-009（`(node_id, epoch, seq)` 幂等键）

---

## 1. 质量码与错误码统一定义

### 1.1 点位质量码 `q`（uint8）
| 数值 | 枚举名 | 语义 | Linux 网关映射 |
|---|---|---|---|
| `0` | `GOOD` | 传感器与总线读取正常，数值有效 | `good` |
| `1` | `READ_ERROR` | Modbus RTU 超时或从站无响应 | `read_error` |
| `2` | `INVALID_VALUE` | 寄存器数值越出物理量程或 NaN/Inf | `invalid_value` |
| `3` | `CRC_ERROR` | RS-485 帧 CRC16 校验失败或串口坏帧 | `crc_error` |

### 1.2 控制回执状态 `status`（text string）
| 值 | 语义 | 端侧行为 |
|---|---|---|
| `applied` | 指令合法且在固件硬限幅范围内 | 已更新采集周期并生效 |
| `clamped` | 指令超出软阈值或被端侧限幅钳位（保留可选策略） | 钳位至 `[min_period_ms, max_period_ms]` 并生效 |
| `rejected` | 指令超出硬件安全限幅、TTL 过期或格式非法 | 保持原周期不变，填写 `reason` |
| `duplicate_ignored` | 收到已执行过的重复 `cmd_id` | 幂等忽略，直接重发上次生效结果 |

---

## 2. 南向遥测上行 CBOR Schema（`edge/nodes/<node_id>/telemetry/cbor`）

载荷为标准 RFC 8949 CBOR Map（确定性编码或标准流式编码均可被 `nlohmann::json::from_cbor` 解码）：

```json
{
  "v": 1,
  "node_id": "stm32_motor_01",
  "epoch": 3,
  "seq": 1042,
  "ts_ms": 1798099200123,
  "period_ms": 2000,
  "buf_used": 2,
  "points": [
    {"id": "temp_c", "val": 68.5, "q": 0},
    {"id": "vib_mms", "val": 2.31, "q": 0},
    {"id": "curr_a", "val": 12.6, "q": 0}
  ]
}
```

### 字段校验规则
| 字段 | CBOR 类型 | 必填 | 校验约束 |
|---|---|---|---|
| `v` | uint | 是 | 必须为 `1` |
| `node_id` | tstr | 是 | 非空，匹配 `[A-Za-z0-9._-]{1,64}`，且与 Topic `<node_id>` 一致 |
| `epoch` | uint64 | 是 | `>= 1`，每次节点重启递增，防止 `seq` 归零撞号 |
| `seq` | uint64 | 是 | `>= 1`，单 epoch 内单调递增 |
| `ts_ms` | uint64 | 是 | 端侧毫秒时间戳（Unix ms 或设备单调 ms，Linux 保留原值并补充 `received_at_utc`） |
| `period_ms` | uint32 | 是 | 当前节点实际采样周期，`100..60000` |
| `buf_used` | uint32 | 否 | 端侧（STM32+ESP32）待发送缓冲条数，默认 `0` |
| `points` | array | 是 | 长度 `1..64`，每个元素必须为包含 `id`(tstr)、`val`(number，有限值，非 NaN/Inf)、`q`(uint 0..3) 的 Map |

> **向后兼容说明**：同时兼容源项目 A 旧帧格式（`{"label", "slave", "ts_ms", "regs": [...]}`）的映射解析器（在 `simulator/` 过渡桥接或测试转换器中使用），正式南向接入主链路统一采用本 `v = 1` Schema。

---

## 3. 南向节点心跳 CBOR Schema（`edge/nodes/<node_id>/status`）

```json
{
  "v": 1,
  "node_id": "stm32_motor_01",
  "epoch": 3,
  "online": true,
  "period_ms": 2000,
  "buf_used": 0,
  "buf_capacity": 128,
  "min_period_ms": 200,
  "max_period_ms": 10000,
  "ts_ms": 1798099200500
}
```

---

## 4. 自适应采样控制下行 CBOR Schema（`edge/nodes/<node_id>/control/sampling`）

```json
{
  "v": 1,
  "cmd_id": "cmd-000042",
  "node_id": "stm32_motor_01",
  "target_period_ms": 500,
  "level": "L2_abnormal",
  "mode": "auto",
  "ttl_ms": 5000,
  "issued_at_ms": 1798099201000
}
```

| 字段 | 类型 | 必填 | 约束 |
|---|---|---|---|
| `v` | uint | 是 | `1` |
| `cmd_id` | tstr | 是 | 全局唯一命令 ID（如 `cmd-000042`），用于重传幂等与 ACK 关联 |
| `node_id` | tstr | 是 | 目标节点 ID |
| `target_period_ms` | uint32 | 是 | 目标采样周期（ms） |
| `level` | tstr | 是 | `L0_normal` / `L1_watch` / `L2_abnormal` / `L3_critical` / `manual` |
| `mode` | tstr | 是 | `auto` / `manual` |
| `ttl_ms` | uint32 | 是 | 指令有效期（默认 `5000` ms） |
| `issued_at_ms` | uint64 | 是 | 下发时 UTC 毫秒时间戳 |

---

## 5. 端侧控制回执 CBOR Schema（`edge/nodes/<node_id>/control/ack`）

```json
{
  "v": 1,
  "cmd_id": "cmd-000042",
  "node_id": "stm32_motor_01",
  "status": "applied",
  "effective_period_ms": 500,
  "reason": "",
  "ack_at_ms": 1798099201045
}
```

---

## 6. Linux 端安全解码防护要求

1. 单包长度硬上限：`4096` 字节，超限直接拒收。
2. 嵌套深度与容器大小限制：CBOR 解码关闭异常（`nlohmann::json::from_cbor(begin, end, true, false)`），检查 `is_discarded()` 及顶层必须为 `object`。
3. 严格检查数值有限性（`std::isfinite(val)`），拒绝 `NaN`、`+Inf`、`-Inf`。
4. 解码失败不崩溃、不阻塞 MQTT 回调线程，记录错误计数并在日志中输出截断摘要。
