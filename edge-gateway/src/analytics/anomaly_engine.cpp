#include "gateway/analytics.h"

#include <algorithm>
#include <cmath>
#include <nlohmann/json.hpp>

namespace gateway {

// --- MovingAverageFilter ---

MovingAverageFilter::MovingAverageFilter(std::size_t window)
    : window_(std::max<std::size_t>(1, window)) {}

double MovingAverageFilter::update(double value)
{
    if (!std::isfinite(value)) {
        return current();
    }
    buffer_.push_back(value);
    sum_ += value;
    if (buffer_.size() > window_) {
        sum_ -= buffer_.front();
        buffer_.pop_front();
    }
    return sum_ / static_cast<double>(buffer_.size());
}

void MovingAverageFilter::reset()
{
    buffer_.clear();
    sum_ = 0.0;
}

// --- RollingZScoreDetector ---

RollingZScoreDetector::RollingZScoreDetector(std::size_t window, std::size_t min_samples,
                                             double k, double epsilon)
    : window_(std::max<std::size_t>(2, window)),
      min_samples_(std::max<std::size_t>(2, std::min(min_samples, window_))),
      k_(k),
      epsilon_(epsilon) {}

ZScoreResult RollingZScoreDetector::evaluate_and_update(double x)
{
    ZScoreResult res;
    if (!std::isfinite(x)) {
        return res;
    }

    // Compute exact window mean and sample variance via Welford's online recurrence
    // over the existing window before inserting x (avoids catastrophic cancellation).
    const std::size_t n = values_.size();
    res.sample_count = n;
    if (n >= min_samples_) {
        double mean = 0.0;
        double m2 = 0.0;
        std::size_t count = 0;
        for (double v : values_) {
            ++count;
            const double delta = v - mean;
            mean += delta / static_cast<double>(count);
            const double delta2 = v - mean;
            m2 += delta * delta2;
        }
        const double variance = m2 / static_cast<double>(count - 1);
        const double stddev = std::sqrt(std::max(0.0, variance));
        res.mean = mean;
        res.stddev = stddev;
        if (stddev > epsilon_) {
            res.evaluated = true;
            res.zscore = (x - mean) / stddev;
            res.anomalous = std::fabs(res.zscore) > k_;
        }
    }

    // Only append non-extreme samples or always slide window?
    // Appending x slides the window; for single-point spike isolation, still update window
    // so sustained regime shifts eventually adapt while isolated bursts trigger immediately.
    values_.push_back(x);
    if (values_.size() > window_) {
        values_.pop_front();
    }
    return res;
}

void RollingZScoreDetector::reset()
{
    values_.clear();
}

// --- EwmaDriftDetector ---

EwmaDriftDetector::EwmaDriftDetector(double alpha, double limit_l,
                                     std::size_t warmup, double epsilon)
    : alpha_(std::clamp(alpha, 0.01, 0.99)),
      limit_l_(limit_l),
      warmup_(std::max<std::size_t>(2, warmup)),
      epsilon_(epsilon) {}

EwmaResult EwmaDriftDetector::update(double x)
{
    EwmaResult res;
    if (!std::isfinite(x)) {
        return res;
    }

    ++count_;
    if (!baseline_ready_) {
        // Welford accumulation during warmup period.
        const double delta = x - welford_mean_;
        welford_mean_ += delta / static_cast<double>(count_);
        const double delta2 = x - welford_mean_;
        welford_m2_ += delta * delta2;
        ewma_ = (count_ == 1) ? x : (alpha_ * x + (1.0 - alpha_) * ewma_);

        if (count_ >= warmup_) {
            baseline_mean_ = welford_mean_;
            const double var = welford_m2_ / static_cast<double>(count_ - 1);
            baseline_std_ = std::sqrt(std::max(0.0, var));
            baseline_ready_ = true;
            ewma_ = baseline_mean_;
        }
        res.ewma = ewma_;
        res.baseline_mean = welford_mean_;
        res.baseline_std = (count_ > 1) ? std::sqrt(std::max(0.0, welford_m2_ / static_cast<double>(count_ - 1))) : 0.0;
        return res;
    }

    ewma_ = alpha_ * x + (1.0 - alpha_) * ewma_;
    const double sigma_factor = std::sqrt(alpha_ / (2.0 - alpha_));
    // Guard against zero baseline variance by applying a tiny floor when checking drift.
    const double eff_std = std::max(baseline_std_, epsilon_);
    const double half_width = limit_l_ * eff_std * sigma_factor;

    res.baseline_ready = true;
    res.ewma = ewma_;
    res.baseline_mean = baseline_mean_;
    res.baseline_std = baseline_std_;
    res.upper_limit = baseline_mean_ + half_width;
    res.lower_limit = baseline_mean_ - half_width;
    res.deviation = ewma_ - baseline_mean_;

    if (baseline_std_ > epsilon_) {
        res.drifting = (ewma_ > res.upper_limit) || (ewma_ < res.lower_limit);
        res.positive_drift = (ewma_ > res.upper_limit);
    }
    return res;
}

void EwmaDriftDetector::reset()
{
    count_ = 0;
    welford_mean_ = 0.0;
    welford_m2_ = 0.0;
    baseline_mean_ = 0.0;
    baseline_std_ = 0.0;
    ewma_ = 0.0;
    baseline_ready_ = false;
}

// --- AnalyticsEngine ---

AnalyticsEngine::AnalyticsEngine(const Config& config) : config_(config)
{
    for (const auto& rule : config_.analytics.correlation_rules) {
        CorrelationState st;
        st.rule = rule;
        correlations_.push_back(std::move(st));
    }
}

void AnalyticsEngine::upsert_smart_alarm(const std::string& device_id, const std::string& point_id,
                                         const std::string& kind, const std::string& detector_type,
                                         const std::string& severity, double trigger_val,
                                         const std::string& evidence_json, const std::string& utc_now,
                                         std::vector<AlarmEvent>& emitted)
{
    const std::string key = device_id + '/' + point_id + '/' + kind;
    if (active_index_.count(key)) {
        return; // Already active; avoid duplicate active alarm rows.
    }
    AlarmEvent ev;
    ev.alarm_id = "smart-" + device_id + "-" + point_id + "-" + kind + "-" + std::to_string(++next_seq_);
    ev.device_id = device_id;
    ev.point_id = point_id;
    ev.kind = kind;
    ev.occurred_at = utc_now;
    ev.trigger_value = trigger_val;
    ev.quality = "good";
    ev.rule_hash = config_.alarm.rules_hash.empty() ? "smart-analytics" : config_.alarm.rules_hash;
    ev.detector_type = detector_type;
    ev.severity = severity;
    ev.evidence_json = evidence_json;

    active_index_[key] = events_.size();
    events_.push_back(ev);
    emitted.push_back(std::move(ev));
}

void AnalyticsEngine::recover_smart_alarm(const std::string& device_id, const std::string& point_id,
                                          const std::string& kind, double recovery_val,
                                          const std::string& reason, const std::string& utc_now,
                                          std::vector<AlarmEvent>& emitted)
{
    const std::string key = device_id + '/' + point_id + '/' + kind;
    const auto it = active_index_.find(key);
    if (it == active_index_.end()) {
        return;
    }
    auto& ev = events_[it->second];
    ev.recovered_at = utc_now;
    ev.recovery_value = recovery_val;
    ev.recovery_reason = reason;
    emitted.push_back(ev);
    active_index_.erase(it);
}

SmartAnalysisResult AnalyticsEngine::process(const Sample& sample, const std::string& utc_now)
{
    SmartAnalysisResult result;
    if (!config_.analytics.enabled || sample.quality != "good" || !sample.value || !std::isfinite(*sample.value)) {
        result.device_severity_level = device_level(sample.device_id);
        return result;
    }

    const double raw = *sample.value;
    const std::string pkey = sample.device_id + '/' + sample.point_id;
    auto it = points_.find(pkey);
    if (it == points_.end()) {
        PointState st{
            MovingAverageFilter(config_.analytics.ma_window),
            RollingZScoreDetector(config_.analytics.zscore_window,
                                  config_.analytics.zscore_min_samples,
                                  config_.analytics.zscore_k,
                                  config_.analytics.zscore_epsilon),
            EwmaDriftDetector(config_.analytics.ewma_alpha,
                              config_.analytics.ewma_limit_l,
                              config_.analytics.ewma_warmup,
                              config_.analytics.zscore_epsilon),
            false,
            false,
            raw
        };
        it = points_.emplace(pkey, std::move(st)).first;
    }

    PointState& state = it->second;
    // 1. Moving average smoothing
    result.smoothed_value = state.ma.update(raw);
    state.last_smoothed = result.smoothed_value;

    // 2. Rolling 3-sigma burst detection on raw value (preserves sharp spikes)
    result.zscore = state.zscore.evaluate_and_update(raw);
    state.last_zscore_anomalous = result.zscore.anomalous;
    if (result.zscore.evaluated) {
        if (result.zscore.anomalous) {
            nlohmann::json ev = {
                {"raw", raw}, {"smoothed", result.smoothed_value},
                {"mean", result.zscore.mean}, {"stddev", result.zscore.stddev},
                {"zscore", result.zscore.zscore}, {"k", config_.analytics.zscore_k}
            };
            upsert_smart_alarm(sample.device_id, sample.point_id, "zscore_3sigma",
                               "zscore_3sigma", "warning", raw, ev.dump(), utc_now,
                               result.triggered_events);
        } else {
            recover_smart_alarm(sample.device_id, sample.point_id, "zscore_3sigma",
                                raw, "zscore_returned_normal", utc_now,
                                result.triggered_events);
        }
    }

    // 3. EWMA slow drift detection on smoothed value (filters transient glitches)
    result.ewma = state.ewma.update(result.smoothed_value);
    state.last_ewma_positive = result.ewma.positive_drift;
    if (result.ewma.baseline_ready) {
        if (result.ewma.drifting) {
            nlohmann::json ev = {
                {"ewma", result.ewma.ewma}, {"baseline_mean", result.ewma.baseline_mean},
                {"baseline_std", result.ewma.baseline_std},
                {"upper_limit", result.ewma.upper_limit}, {"lower_limit", result.ewma.lower_limit},
                {"deviation", result.ewma.deviation}
            };
            upsert_smart_alarm(sample.device_id, sample.point_id, "ewma_drift",
                               "ewma_drift", "info", result.ewma.ewma, ev.dump(), utc_now,
                               result.triggered_events);
        } else {
            recover_smart_alarm(sample.device_id, sample.point_id, "ewma_drift",
                                result.ewma.ewma, "ewma_returned_normal", utc_now,
                                result.triggered_events);
        }
    }

    // 4. Multi-parameter correlation warning (device-level)
    for (auto& corr : correlations_) {
        if (corr.rule.device_id != sample.device_id) { continue; }
        // Re-evaluate when the last configured point of the group arrives, or any member updates.
        if (std::find(corr.rule.points.begin(), corr.rule.points.end(), sample.point_id) == corr.rule.points.end()) {
            continue;
        }
        // Only count once per cycle (when the last point in rule.points updates) to avoid double-counting.
        if (sample.point_id != corr.rule.points.back()) {
            continue;
        }
        int triggered_count = 0;
        nlohmann::json snapshot = nlohmann::json::object();
        for (const auto& pid : corr.rule.points) {
            const auto pit = points_.find(sample.device_id + '/' + pid);
            if (pit != points_.end()) {
                const bool hit = pit->second.last_ewma_positive || pit->second.last_zscore_anomalous;
                if (hit) { ++triggered_count; }
                snapshot[pid] = {
                    {"smoothed", pit->second.last_smoothed},
                    {"ewma_positive_drift", pit->second.last_ewma_positive},
                    {"zscore_anomalous", pit->second.last_zscore_anomalous}
                };
            }
        }
        if (triggered_count >= corr.rule.min_triggered) {
            ++corr.consecutive_hits;
            if (corr.consecutive_hits >= corr.rule.consecutive_cycles) {
                corr.active = true;
                nlohmann::json ev = {
                    {"rule_id", corr.rule.id},
                    {"triggered_points", triggered_count},
                    {"consecutive_cycles", corr.consecutive_hits},
                    {"snapshot", snapshot}
                };
                upsert_smart_alarm(sample.device_id, corr.rule.id, "multi_param_corr",
                                   "multi_param_corr", "critical",
                                   static_cast<double>(triggered_count), ev.dump(), utc_now,
                                   result.triggered_events);
            }
        } else {
            corr.consecutive_hits = 0;
            if (corr.active) {
                corr.active = false;
                recover_smart_alarm(sample.device_id, corr.rule.id, "multi_param_corr",
                                    static_cast<double>(triggered_count), "correlation_cleared",
                                    utc_now, result.triggered_events);
            }
        }
    }

    result.device_severity_level = device_level(sample.device_id);
    return result;
}

int AnalyticsEngine::device_level(const std::string& device_id) const
{
    int level = 0;
    for (const auto& item : active_index_) {
        const auto& ev = events_[item.second];
        if (ev.device_id != device_id) { continue; }
        if (ev.detector_type == "multi_param_corr" || ev.severity == "critical") {
            level = std::max(level, 3);
        } else if (ev.detector_type == "zscore_3sigma" || ev.severity == "warning") {
            level = std::max(level, 2);
        } else if (ev.detector_type == "ewma_drift" || ev.severity == "info") {
            level = std::max(level, 1);
        }
    }
    return level;
}

std::vector<AlarmEvent> AnalyticsEngine::active_events() const
{
    std::vector<AlarmEvent> out;
    out.reserve(active_index_.size());
    for (const auto& item : active_index_) {
        out.push_back(events_[item.second]);
    }
    return out;
}

} // namespace gateway
