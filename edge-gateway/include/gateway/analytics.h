#pragma once

#include "gateway/alarm.h"
#include "gateway/config.h"
#include "gateway/sample.h"

#include <cstddef>
#include <cstdint>
#include <deque>
#include <map>
#include <optional>
#include <string>
#include <vector>

namespace gateway {

// Fixed-window O(1) moving average noise filter.
class MovingAverageFilter {
public:
    explicit MovingAverageFilter(std::size_t window = 5);
    double update(double value);
    std::size_t count() const noexcept { return buffer_.size(); }
    double current() const noexcept { return buffer_.empty() ? 0.0 : sum_ / static_cast<double>(buffer_.size()); }
    void reset();

private:
    std::size_t window_;
    std::deque<double> buffer_;
    double sum_ = 0.0;
};

struct ZScoreResult {
    bool evaluated = false;
    bool anomalous = false;
    double mean = 0.0;
    double stddev = 0.0;
    double zscore = 0.0;
    std::size_t sample_count = 0;
};

// Sliding-window 3-sigma burst detector with Welford numerical stability and zero-variance guard.
class RollingZScoreDetector {
public:
    RollingZScoreDetector(std::size_t window = 30, std::size_t min_samples = 10,
                          double k = 3.0, double epsilon = 1e-6);

    // Evaluates x against the prior window statistics, then appends x to the window.
    ZScoreResult evaluate_and_update(double x);
    void reset();

private:
    std::size_t window_;
    std::size_t min_samples_;
    double k_;
    double epsilon_;
    std::deque<double> values_;
};

struct EwmaResult {
    bool baseline_ready = false;
    bool drifting = false;
    bool positive_drift = false;
    double ewma = 0.0;
    double baseline_mean = 0.0;
    double baseline_std = 0.0;
    double upper_limit = 0.0;
    double lower_limit = 0.0;
    double deviation = 0.0;
};

// EWMA slow-drift detector with warmup baseline and dynamic control limits.
class EwmaDriftDetector {
public:
    EwmaDriftDetector(double alpha = 0.2, double limit_l = 3.0,
                      std::size_t warmup = 10, double epsilon = 1e-6);

    EwmaResult update(double x);
    void reset();

private:
    double alpha_;
    double limit_l_;
    std::size_t warmup_;
    double epsilon_;
    std::size_t count_ = 0;
    double welford_mean_ = 0.0;
    double welford_m2_ = 0.0;
    double baseline_mean_ = 0.0;
    double baseline_std_ = 0.0;
    double ewma_ = 0.0;
    bool baseline_ready_ = false;
};

struct SmartAnalysisResult {
    double smoothed_value = 0.0;
    ZScoreResult zscore;
    EwmaResult ewma;
    std::vector<AlarmEvent> triggered_events;
    // Highest severity level observed for this device: 0=L0_normal, 1=L1_watch, 2=L2_abnormal, 3=L3_critical.
    int device_severity_level = 0;
};

// Single-thread-owned pure C++17 smart edge anomaly detection engine.
class AnalyticsEngine {
public:
    explicit AnalyticsEngine(const Config& config);

    SmartAnalysisResult process(const Sample& sample, const std::string& utc_now);

    // Returns current highest anomaly level per device (0..3).
    int device_level(const std::string& device_id) const;

    // Active smart anomaly events (can be merged with threshold AlarmEvaluator for persistence).
    std::vector<AlarmEvent> active_events() const;
    const std::vector<AlarmEvent>& all_events() const { return events_; }

private:
    struct PointState {
        MovingAverageFilter ma;
        RollingZScoreDetector zscore;
        EwmaDriftDetector ewma;
        bool last_ewma_positive = false;
        bool last_zscore_anomalous = false;
        double last_smoothed = 0.0;
    };

    struct CorrelationState {
        CorrelationRuleConfig rule;
        int consecutive_hits = 0;
        bool active = false;
        std::string active_alarm_id;
    };

    void upsert_smart_alarm(const std::string& device_id, const std::string& point_id,
                            const std::string& kind, const std::string& detector_type,
                            const std::string& severity, double trigger_val,
                            const std::string& evidence_json, const std::string& utc_now,
                            std::vector<AlarmEvent>& emitted);
    void recover_smart_alarm(const std::string& device_id, const std::string& point_id,
                             const std::string& kind, double recovery_val,
                             const std::string& reason, const std::string& utc_now,
                             std::vector<AlarmEvent>& emitted);

    Config config_;
    std::map<std::string, PointState> points_;
    std::vector<CorrelationState> correlations_;
    std::vector<AlarmEvent> events_;
    std::map<std::string, std::size_t> active_index_; // key: device/point/kind -> index in events_
    uint64_t next_seq_ = 0;
};

} // namespace gateway
