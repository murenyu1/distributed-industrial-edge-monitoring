#include "gateway/control.h"
#include "gateway/store.h"

#include <chrono>
#include <filesystem>
#include <iostream>
#include <stdexcept>
#include <unistd.h>

using namespace gateway;
namespace {
void check(bool cond, const char* msg) { if (!cond) throw std::runtime_error(msg); }
}

int main()
{
    try {
        Config cfg;
        cfg.gateway_id = "gw-ctrl";
        cfg.schema_version = 5;
        cfg.southbound_nodes.push_back({"stm32_motor_01", 2000, 200, 10000, {{"temp_c", "float32"}}});
        cfg.adaptive_control.enabled = true;
        cfg.adaptive_control.ack_timeout_ms = 2000;
        cfg.adaptive_control.max_retries = 3;
        cfg.adaptive_control.l0_period_ms = 2000;
        cfg.adaptive_control.l1_period_ms = 1000;
        cfg.adaptive_control.l2_period_ms = 500;
        cfg.adaptive_control.l3_period_ms = 200;
        cfg.adaptive_control.downshift_l1_cycles = 3;
        cfg.adaptive_control.downshift_l2_cycles = 3;
        cfg.adaptive_control.downshift_l3_cycles = 4;

        AdaptiveSamplingController ctrl(cfg);
        auto t0 = std::chrono::steady_clock::now();

        // 1. Immediate upshift from L0 (2000ms) -> L2 (500ms) on zscore_3sigma
        auto d1 = ctrl.evaluate_cycle("stm32_motor_01", 2, "zscore_3sigma", t0, 1000, "2026-12-30T00:00:00.000Z");
        check(d1 && d1->cmd.target_period_ms == 500 && d1->cmd.level == "L2_abnormal",
              "L2 异常未立即升频至 500ms");

        // 2. ACK timeout retry with same cmd_id
        std::vector<ControlLogEntry> terminal;
        auto r1 = ctrl.tick(t0 + std::chrono::milliseconds(2100), 3100, "2026-12-30T00:00:02.100Z", terminal);
        check(r1.size() == 1 && r1[0].cmd.cmd_id == d1->cmd.cmd_id && terminal.empty(),
              "超时未沿用相同 cmd_id 重试");

        // 3. Receive ACK -> clears pending & records RTT
        CborControlAckFrame ack{1, d1->cmd.cmd_id, "stm32_motor_01", "applied", 500, "", 3200};
        auto ack_log = ctrl.on_ack(ack, t0 + std::chrono::milliseconds(2150), "2026-12-30T00:00:02.150Z");
        check(ack_log && ack_log->state == "acked" && ack_log->effective_period_ms == 500 && ack_log->rtt_ms >= 2000,
              "ACK 处理异常");

        // 4. Hysteresis downshift debounce: 2 clean cycles must NOT downshift; 3rd steps down L2 -> L1 (1000ms)
        check(!ctrl.evaluate_cycle("stm32_motor_01", 0, "", t0 + std::chrono::seconds(3), 4000, "2026-12-30T00:00:03.000Z").has_value(),
              "第1个正常周期不应提前降频");
        check(!ctrl.evaluate_cycle("stm32_motor_01", 0, "", t0 + std::chrono::seconds(4), 5000, "2026-12-30T00:00:04.000Z").has_value(),
              "第2个正常周期不应提前降频");
        auto d2 = ctrl.evaluate_cycle("stm32_motor_01", 0, "", t0 + std::chrono::seconds(5), 6000, "2026-12-30T00:00:05.000Z");
        check(d2 && d2->cmd.target_period_ms == 1000 && d2->cmd.level == "L1_watch",
              "满足迟滞周期后未平滑降频至 L1 (1000ms)");

        // 5. Manual mode locks out automatic evaluation; switching back to AUTO resumes sync
        auto dm = ctrl.set_mode("stm32_motor_01", "manual", 250, t0 + std::chrono::seconds(6), 7000, "2026-12-30T00:00:06.000Z");
        check(dm && dm->cmd.mode == "manual" && dm->cmd.target_period_ms == 250, "手动模式切换失败");
        check(!ctrl.evaluate_cycle("stm32_motor_01", 3, "multi_param_corr", t0 + std::chrono::seconds(7), 8000, "2026-12-30T00:00:07.000Z").has_value(),
              "手动模式下自动升频未锁定");
        auto da = ctrl.set_mode("stm32_motor_01", "auto", 0, t0 + std::chrono::seconds(8), 9000, "2026-12-30T00:00:08.000Z");
        check(da && da->cmd.mode == "auto", "切回自动模式未下发同步命令");

        // 6. Persist sampling_control_log to SQLite
        std::string pattern = "/tmp/ctrl-log.XXXXXX";
        check(mkdtemp(pattern.data()) != nullptr, "mkdtemp 失败");
        cfg.storage.path = pattern + "/ctrl.db";
        Store store(cfg.storage, cfg.gateway_id);
        store.upsert_control_log(d1->log_entry);
        store.upsert_control_log(*ack_log);
        auto logs = store.list_control_logs(10);
        check(logs.size() == 1 && logs[0].at("cmd_id") == d1->cmd.cmd_id && logs[0].at("state") == "acked",
              "sampling_control_log 落库更新不一致");

        std::filesystem::remove_all(pattern);
        std::cout << "test_control 全部通过（4档即时升频/迟滞防抖降频/cmd_id超时重试/手动覆盖/控制日志落库）\n";
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "test_control 失败：" << e.what() << '\n';
        return 1;
    }
}
