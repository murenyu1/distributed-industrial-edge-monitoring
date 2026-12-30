#include "gateway/config.h"
#include "gateway/publisher.h"
#include "gateway/southbound.h"
#include "gateway/store.h"

#include <cmath>
#include <filesystem>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <unistd.h>
#include <nlohmann/json.hpp>

using namespace gateway;
namespace {
void check(bool cond, const char* msg) { if (!cond) throw std::runtime_error(msg); }
}

int main()
{
    try {
        // 1. Valid CBOR telemetry roundtrip
        CborTelemetryFrame src;
        src.version = 1;
        src.node_id = "stm32_motor_01";
        src.epoch = 3;
        src.seq = 1042;
        src.ts_ms = 1798099200123ULL;
        src.period_ms = 2000;
        src.buf_used = 2;
        src.points = {
            {"temp_c", 68.5, 0},
            {"vib_mms", 2.31, 0},
            {"curr_a", 12.6, 0}
        };
        const auto bytes = encode_cbor_telemetry(src);
        CborTelemetryFrame decoded;
        std::string err;
        check(decode_cbor_telemetry("edge/nodes/stm32_motor_01/telemetry/cbor",
                                    bytes.data(), bytes.size(), decoded, err),
              "合法 CBOR 遥测解码失败");
        check(decoded.node_id == "stm32_motor_01" && decoded.epoch == 3 && decoded.seq == 1042
              && decoded.points.size() == 3 && std::fabs(decoded.points[0].value - 68.5) < 1e-9,
              "CBOR 解码字段不匹配");

        // 2. Security & malformed frame protections
        check(!decode_cbor_telemetry("edge/nodes/other_node/telemetry/cbor",
                                     bytes.data(), bytes.size(), decoded, err),
              "Topic 与载荷 node_id 不一致未被拒绝");
        std::vector<uint8_t> oversized(kMaxSouthboundCborBytes + 1, 0xa0);
        check(!decode_cbor_telemetry("edge/nodes/stm32_motor_01/telemetry/cbor",
                                     oversized.data(), oversized.size(), decoded, err),
              "超长 CBOR 包未被拒绝");
        std::vector<uint8_t> garbage = {0xff, 0xfe, 0x01, 0x02};
        check(!decode_cbor_telemetry("edge/nodes/stm32_motor_01/telemetry/cbor",
                                     garbage.data(), garbage.size(), decoded, err),
              "损坏 CBOR 字节未被拒绝");
        nlohmann::json nan_doc = {
            {"v", 1}, {"node_id", "stm32_motor_01"}, {"epoch", 1}, {"seq", 1},
            {"ts_ms", 1000}, {"period_ms", 2000},
            {"points", {{{"id", "temp_c"}, {"val", std::numeric_limits<double>::quiet_NaN()}, {"q", 0}}}}
        };
        auto nan_cbor = nlohmann::json::to_cbor(nan_doc);
        check(!decode_cbor_telemetry("edge/nodes/stm32_motor_01/telemetry/cbor",
                                     nan_cbor.data(), nan_cbor.size(), decoded, err),
              "NaN 浮点值未被拒绝");

        // 3. Control command & ACK CBOR roundtrip
        CborControlCmd cmd;
        cmd.cmd_id = "cmd-000042";
        cmd.node_id = "stm32_motor_01";
        cmd.target_period_ms = 500;
        cmd.level = "L2_abnormal";
        cmd.mode = "auto";
        cmd.ttl_ms = 5000;
        cmd.issued_at_ms = 1798099201000ULL;
        const auto cmd_bytes = encode_cbor_control_cmd(cmd);
        auto cmd_json = nlohmann::json::from_cbor(cmd_bytes);
        check(cmd_json.at("cmd_id") == "cmd-000042" && cmd_json.at("target_period_ms") == 500,
              "控制指令 CBOR 编码异常");

        CborControlAckFrame ack{1, "cmd-000042", "stm32_motor_01", "applied", 500, "", 1798099201045ULL};
        const auto ack_bytes = encode_cbor_control_ack(ack);
        CborControlAckFrame ack_dec;
        check(decode_cbor_control_ack("edge/nodes/stm32_motor_01/control/ack",
                                      ack_bytes.data(), ack_bytes.size(), ack_dec, err),
              "控制 ACK CBOR 解码失败");
        check(ack_dec.cmd_id == "cmd-000042" && ack_dec.status == "applied" && ack_dec.effective_period_ms == 500,
              "控制 ACK 字段不匹配");

        // 4. SQLite single-transaction (node_id, epoch, seq) idempotent deduplication
        std::string pattern = "/tmp/sb-dedup.XXXXXX";
        check(mkdtemp(pattern.data()) != nullptr, "mkdtemp 失败");
        Config cfg;
        cfg.gateway_id = "gw-sb-test";
        cfg.schema_version = 5;
        cfg.storage.path = pattern + "/sb.db";

        Store store(cfg.storage, cfg.gateway_id);
        std::atomic<uint64_t> gseq{0};
        const auto samples = telemetry_frame_to_samples(decoded, gseq, "2026-12-30T00:00:00.000Z",
                                                        std::chrono::steady_clock::now());
        std::vector<std::string> payloads;
        for (const auto& s : samples) payloads.push_back(encode_sample(cfg, s));

        bool dedup1 = true;
        auto first = store.append_southbound("stm32_motor_01", 3, 1042, "2026-12-30T00:00:00.000Z", payloads, dedup1);
        check(!dedup1 && first.size() == 3, "首次南向入库失败");

        // Replay exact same (node_id, epoch, seq) -> must be deduplicated with zero duplicate rows
        bool dedup2 = false;
        auto second = store.append_southbound("stm32_motor_01", 3, 1042, "2026-12-30T00:00:01.000Z", payloads, dedup2);
        check(dedup2 && second.empty(), "重复 (node_id, epoch, seq) 未被去重");

        // Node rebooted -> epoch incremented to 4, seq reset to 1 -> must be accepted!
        bool dedup3 = true;
        auto third = store.append_southbound("stm32_motor_01", 4, 1, "2026-12-30T00:00:02.000Z", payloads, dedup3);
        check(!dedup3 && third.size() == 3, "重启递增 epoch 后的 seq=1 被误拦截");

        auto snap = store.snapshot();
        check(snap.at("committed") == 6 && store.southbound_dedup_count() == 2,
              "SQLite 南向去重计数与提交记录数不符");

        // 5. Reject dual-broker port collision in schema v5 config
        auto v5 = nlohmann::json::parse(R"({
            "schema_version": 5, "gateway_id": "gw1",
            "mqtt": {"host": "127.0.0.1", "port": 18883},
            "southbound_mqtt": {"enabled": true, "host": "127.0.0.1", "port": 18883, "client_id": "sb1"},
            "queue_capacity": 64, "devices": [],
            "southbound_nodes": [{"id": "n1", "period_ms": 2000, "min_period_ms": 200, "max_period_ms": 10000,
                                  "points": [{"id": "temp_c", "type": "float32"}]}],
            "storage": {"path": "/tmp/x.db", "max_pending": 100, "max_history": 100, "history_days": 1, "max_bytes": 65536, "busy_timeout_ms": 50},
            "alarm": {"hold_ms": 0, "recover_ms": 0, "quality_hold_ms": 0, "quality_recover_ms": 0, "stale_ms": 4000, "offline_ms": 6000, "online_hold_ms": 0,
                      "rules": [{"device_id": "n1", "point_id": "temp_c", "low": 0, "low_recover": 1, "high_recover": 80, "high": 90}]},
            "analytics": {"enabled": true, "ma_window": 5, "zscore_window": 30, "zscore_min_samples": 10, "zscore_k": 3.0, "zscore_epsilon": 1e-6, "ewma_alpha": 0.2, "ewma_limit_l": 3.0, "ewma_warmup": 10, "correlation_rules": []},
            "adaptive_control": {"enabled": true, "ack_timeout_ms": 2000, "max_retries": 3, "ttl_ms": 5000, "l0_period_ms": 2000, "l1_period_ms": 1000, "l2_period_ms": 500, "l3_period_ms": 200, "downshift_l1_cycles": 10, "downshift_l2_cycles": 10, "downshift_l3_cycles": 15}
        })");
        bool port_rejected = false;
        try { (void)parse_config(v5.dump()); }
        catch (const std::exception&) { port_rejected = true; }
        check(port_rejected, "同端口双 Broker 配置未被 ADR-006 校验拒绝");

        std::filesystem::remove_all(pattern);
        std::cout << "test_southbound 全部通过（CBOR编解码/安全防护/SQLite事务去重/Schema v5双Broker校验）\n";
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "test_southbound 失败：" << e.what() << '\n';
        return 1;
    }
}
