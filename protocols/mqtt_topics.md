# 统一 MQTT Topic 命名规范与 QoS 契约（v1.0）

> 关联决策：ADR-006（双 Broker 端口隔离）、ADR-008（自适应采样闭环）、ADR-009（端到端幂等去重）

---

## 1. 双 Broker 物理隔离拓扑

| 链路方向 | Broker 角色 | 默认监听地址 | 承载协议 | 故障域模拟用途 |
|---|---|---|---|---|
| **南向（局域网/现场侧）** | Edge Local Broker | `127.0.0.1:18884` | MQTT 3.1.1 QoS 1 + CBOR（RFC 8949） | 独立模拟 Wi-Fi / 车间内网断连，验证 ESP32 离线暂存队列与 `(node_id, epoch, seq)` 幂等补传 |
| **北向（广域网/云侧）** | Cloud Sim Broker | `127.0.0.1:18883` | MQTT 3.1.1 QoS 1 + UTF-8 JSON | 独立模拟外网断连（内网持续采集），验证 Linux SQLite 事务账本、`3 旧 / 1 新` 防饥饿补传与 `message_id` 去重 |

---

## 2. 南向 Broker（`:18884`）Topic 清单

| Topic 模板 | 方向 | QoS | Retain | 载荷格式 | 语义说明 |
|---|---|---|---|---|---|
| `edge/nodes/<node_id>/telemetry/cbor` | ESP32 → Linux | 1 | false | CBOR Map | 端侧周期性采集与断网补传的遥测数据帧，携带幂等键 `(node_id, epoch, seq)` |
| `edge/nodes/<node_id>/status` | ESP32 → Linux | 1 | false | CBOR Map | 节点心跳、在线状态、当前生效周期、离线缓冲队列水位 |
| `edge/nodes/<node_id>/control/sampling` | Linux → ESP32 | 1 | false | CBOR Map | 自适应采样频率控制指令（含 `cmd_id`、`target_period_ms`、`level`、`mode`、`ttl_ms`） |
| `edge/nodes/<node_id>/control/ack` | ESP32 → Linux | 1 | false | CBOR Map | STM32 校验限幅执行后的回执（含 `cmd_id`、`status`、`effective_period_ms`、`reason`） |

### 订阅通配符约定
- Linux 边缘网关南向客户端默认订阅：
  - `edge/nodes/+/telemetry/cbor`
  - `edge/nodes/+/status`
  - `edge/nodes/+/control/ack`
- ESP32 节点（及软件孪生）订阅自身控制主题：
  - `edge/nodes/<node_id>/control/sampling`

---

## 3. 北向 Broker（`:18883`）Topic 清单

| Topic 模板 | 方向 | QoS | Retain | 载荷格式 | 语义说明 |
|---|---|---|---|---|---|
| `industrial-gateway/<gateway_id>/telemetry` | Linux → Cloud | 1 | false | UTF-8 JSON | 归一化遥测上报（兼容原 v2 字段，扩展 `protocol_source`、`node_epoch`、`node_seq`、`sampling_period_ms`） |
| `industrial-gateway/<gateway_id>/events` | Linux → Cloud | 1 | false | UTF-8 JSON | 边缘异常事件（含 `detector_type`、`severity`、`evidence`）与自适应采样控制状态变更事件 |

---

## 4. 命名约束与安全边界

1. `<node_id>` 与 `<gateway_id>` 仅允许 `[A-Za-z0-9._-]`，长度 `1..64`，严禁包含 MQTT 通配符 `+`、`#` 或 `/` 路径分隔符。
2. Topic 中的 `<node_id>` 必须与 CBOR 载荷内的 `node_id` 字段完全一致；不一致时 Linux 边缘网关必须直接拒收并递增 `southbound_invalid_frames` 计数。
3. 南向所有 CBOR 载荷单帧最大长度限制为 **4096 字节**（`4 KiB`），超长直接丢弃，防止恶意/损坏包触发 OOM。
