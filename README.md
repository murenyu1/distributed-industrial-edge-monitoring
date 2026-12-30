# 基于 STM32、ESP32 与 Linux 的分布式工业数据采集与智能边缘监测系统

> **核心技术栈**：C++17 / Qt6 Widgets / SQLite3 / Paho MQTT C / libmodbus / nlohmann-json / FreeRTOS (STM32) / ESP-IDF (ESP32) / Python 3 软件孪生  
> **架构定位**：双 Broker 物理隔离（南向 `:18884` + 北向 `:18883`）的端-边-云协同工业采集、纯 C++17 智能异常检测与自适应采样频率双向闭环系统

---

## 1. 系统总体架构

```text
[北向云模拟 Broker :18883]  ◀── MQTT QoS 1 (JSON, message_id 去重) ──┐
                                                                      │
┌─────────────────────────────────────────────────────────────────────┴────┐
│                    Linux C++17 边缘计算网关 (edge-gateway/)                │
│  ├─ 南向接入：Modbus TCP 轮询线程 + 南向 MQTT(:18884) CBOR 解码            │
│  ├─ 幂等与存储：SQLite 单写事务 (southbound_dedup/ledger/outbox/history)   │
│  ├─ 智能分析：滑动平均 / Welford 3σ / EWMA 漂移 / 多参数关联预警            │
│  ├─ 闭环控制：4 档自适应采样状态机 + 迟滞降频防抖 + cmd_id 超时重试         │
│  └─ 桌面监控：Qt6 Widgets 异步只读分页、异构节点视图、采样 AUTO/MANUAL     │
└──────────────▲─────────────────────────────────────▲─────────────────────┘
               │ 南向局域网 Broker :18884             │ Modbus TCP (:15020/15021)
               │ 上行 CBOR / 下行控制 / ACK           │
    ┌──────────┴──────────┐               ┌──────────┴──────────┐
    │ ESP32 无线转发节点   │               │ Modbus TCP 工业设备  │
    │ 离线暂存队列+控制透传│               └─────────────────────┘
    └──────────▲──────────┘
               │ UART 二进制帧 (0x7E ... XOR 0x7F)
    ┌──────────┴──────────┐
    │ STM32 实时采集节点   │  FreeRTOS + 环形缓冲 + CRC16 + 硬限幅调频 + ACK
    └─────────────────────┘
```

## 2. 仓库目录结构

- `docs/`：系统总体设计框架与实现方案（`项目设计框架与实现方案.md`）
- `protocols/`：统一 MQTT Topic 命名规范、CBOR 遥测/控制/ACK Schema 与 STM32↔ESP32 UART 二进制帧契约
- `edge-gateway/`：Linux C++17 边缘网关核心源码、Qt6 监控客户端与 C++ 单元测试套件
- `firmware-stm32/`：STM32F103 FreeRTOS 实时采集与调频执行固件（含轻量 CMSIS/FreeRTOS/启动汇编/链接脚本、CMake 交叉编译配置及宿主单测）
- `firmware-esp32/`：ESP32 本地边缘 Broker 客户端、离线环形缓冲与下行控制转发固件（含纯 C 平台无关核心库与宿主 `ctest` 单测）
- `simulator/`：统一 Python 3 软件孪生（Modbus TCP 仿真 + STM32/ESP32 端侧孪生 + 环形缓冲/离线补传 + 硬限幅 ACK）
- `deploy/`：双 Mosquitto Broker 配置、Schema v3 演示配置、WSLg/Linux 一键演示脚本与 Windows 启动入口
- `tests/`：端到端双断网故障注入脚本、数据守恒校验器与综合回归套件

## 3. 快速构建与测试（WSL Ubuntu）

```bash
# 1. 编译 Linux 边缘网关与 C++ 单测
cmake -S edge-gateway -B ~/.cache/dist-igw/build-edge -G Ninja -DCMAKE_BUILD_TYPE=Debug
cmake --build ~/.cache/dist-igw/build-edge --parallel
ctest --test-dir ~/.cache/dist-igw/build-edge --output-on-failure

# 2. 编译并运行 ESP32 与 STM32 纯 C 宿主侧单测
cmake -S firmware-esp32/host_tests -B ~/.cache/dist-igw/build-esp32-host -G Ninja
cmake --build ~/.cache/dist-igw/build-esp32-host && ctest --test-dir ~/.cache/dist-igw/build-esp32-host --output-on-failure

cmake -S firmware-stm32/host_tests -B ~/.cache/dist-igw/build-stm32-host -G Ninja
cmake --build ~/.cache/dist-igw/build-stm32-host && ctest --test-dir ~/.cache/dist-igw/build-stm32-host --output-on-failure

# 3. 运行统一软件孪生测试（支持 unittest 或 pytest）
python3 -m unittest discover -s simulator -p "test_*.py" -v

# 4. 启动一键完整演示（WSLg / Linux 桌面）
bash deploy/start_demo.sh
```

> **验收口径说明（ADR-003）**：本项目严格区分「WSL + 软件孪生仿真验收」与「真实 STM32/ESP32 双板物理硬件验收」，所有测试结论均如实标注运行环境与边界。
