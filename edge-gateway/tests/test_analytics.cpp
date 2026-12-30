#include "gateway/analytics.h"

#include <cmath>
#include <iostream>
#include <limits>
#include <stdexcept>

using namespace gateway;
namespace {
void check(bool cond, const char* msg) { if (!cond) throw std::runtime_error(msg); }

Sample make_sample(const std::string& dev, const std::string& pt, double val, uint64_t seq)
{
    Sample s;
    s.device_id = dev;
    s.point_id = pt;
    s.data_type = "float32";
    s.sequence = seq;
    s.sampled_at = "2026-12-30T00:00:00.000Z";
    s.value = val;
    s.quality = "good";
    s.device_state = "online";
    s.communication_ok = true;
    return s;
}
} // namespace

int main()
{
    try {
        // 1. MovingAverageFilter basic smoothing & NaN safety
        MovingAverageFilter ma(5);
        for (double v : {10.0, 12.0, 14.0, 16.0, 18.0}) ma.update(v);
        check(std::fabs(ma.current() - 14.0) < 1e-9, "滑动平均计算错误");
        ma.update(std::numeric_limits<double>::quiet_NaN());
        check(std::fabs(ma.current() - 14.0) < 1e-9, "NaN 污染滑动平均");

        // 2. RollingZScoreDetector: constant steady state (zero variance) must NOT false alarm
        RollingZScoreDetector zconst(20, 10, 3.0, 1e-6);
        for (int i = 0; i < 20; ++i) {
            auto r = zconst.evaluate_and_update(50.0);
            check(!r.anomalous, "恒定零方差稳态触发 3σ 误报");
        }

        // 3. RollingZScoreDetector: spike burst detection
        RollingZScoreDetector zburst(30, 10, 3.0, 1e-6);
        for (int i = 0; i < 20; ++i) {
            double v = 50.0 + ((i % 2 == 0) ? 0.5 : -0.5);
            auto r = zburst.evaluate_and_update(v);
            check(!r.anomalous, "正常小幅波动触发 3σ 误报");
        }
        auto spike = zburst.evaluate_and_update(65.0);
        check(spike.evaluated && spike.anomalous && spike.zscore > 10.0, "3σ 突发尖峰未检出");

        // 4. EwmaDriftDetector: gradual drift below hard threshold
        EwmaDriftDetector ewma(0.2, 3.0, 10, 1e-6);
        for (int i = 0; i < 10; ++i) {
            double v = 60.0 + ((i % 2 == 0) ? 0.2 : -0.2);
            auto r = ewma.update(v);
            check(!r.baseline_ready && !r.drifting, "预热期不应触发 EWMA 漂移");
        }
        bool detected_drift = false;
        for (int i = 1; i <= 25; ++i) {
            auto r = ewma.update(60.0 + 0.15 * static_cast<double>(i));
            if (r.drifting && r.positive_drift) { detected_drift = true; break; }
        }
        check(detected_drift, "EWMA 缓慢温升漂移未检出");

        // 5. AnalyticsEngine multi-parameter correlation (below individual hard limits)
        Config cfg;
        cfg.gateway_id = "gw-an";
        cfg.schema_version = 5;
        cfg.alarm.rules_hash = "test-hash";
        cfg.analytics.enabled = true;
        cfg.analytics.ma_window = 3;
        cfg.analytics.zscore_window = 20;
        cfg.analytics.zscore_min_samples = 10;
        cfg.analytics.zscore_k = 3.5;
        cfg.analytics.ewma_alpha = 0.25;
        cfg.analytics.ewma_limit_l = 2.5;
        cfg.analytics.ewma_warmup = 8;
        cfg.analytics.correlation_rules.push_back(
            {"motor_overload", "stm32_motor_01", {"temp_c", "vib_mms", "curr_a"}, 2, 3});

        AnalyticsEngine engine(cfg);
        uint64_t seq = 0;
        // Warmup baseline
        for (int c = 0; c < 10; ++c) {
            double n = (c % 2 == 0) ? 0.1 : -0.1;
            engine.process(make_sample("stm32_motor_01", "temp_c", 60.0 + n, ++seq), "2026-12-30T00:00:00.000Z");
            engine.process(make_sample("stm32_motor_01", "vib_mms", 2.0 + n * 0.2, ++seq), "2026-12-30T00:00:00.000Z");
            engine.process(make_sample("stm32_motor_01", "curr_a", 10.0 + n * 0.5, ++seq), "2026-12-30T00:00:00.000Z");
        }
        // Inject correlated gentle rise in temp_c + curr_a + vib_mms (none breaches hard limits 85/7.5/22)
        bool corr_triggered = false;
        for (int c = 1; c <= 15; ++c) {
            engine.process(make_sample("stm32_motor_01", "temp_c", 60.0 + 0.5 * c, ++seq), "2026-12-30T00:01:00.000Z");
            engine.process(make_sample("stm32_motor_01", "vib_mms", 2.0 + 0.08 * c, ++seq), "2026-12-30T00:01:00.000Z");
            auto res = engine.process(make_sample("stm32_motor_01", "curr_a", 10.0 + 0.25 * c, ++seq), "2026-12-30T00:01:00.000Z");
            for (const auto& ev : res.triggered_events) {
                if (ev.detector_type == "multi_param_corr" && ev.severity == "critical") {
                    corr_triggered = true;
                }
            }
        }
        check(corr_triggered, "多参数关联预警 multi_param_corr 未触发");
        check(engine.device_level("stm32_motor_01") == 3, "关联故障设备等级应为 L3(3)");

        std::cout << "test_analytics 全部通过（滑动平均/零方差防护/Welford 3σ/EWMA漂移/多参数关联预警）\n";
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "test_analytics 失败：" << e.what() << '\n';
        return 1;
    }
}
