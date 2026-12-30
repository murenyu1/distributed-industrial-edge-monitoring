#include "gateway/control.h"

#include <algorithm>
#include <cstdio>

namespace gateway {

std::string sampling_level_name(SamplingLevel level)
{
    switch (level) {
        case SamplingLevel::L0_Normal: return "L0_normal";
        case SamplingLevel::L1_Watch: return "L1_watch";
        case SamplingLevel::L2_Abnormal: return "L2_abnormal";
        case SamplingLevel::L3_Critical: return "L3_critical";
    }
    return "L0_normal";
}

AdaptiveSamplingController::AdaptiveSamplingController(const Config& config)
    : cfg_(config.adaptive_control)
{
    for (const auto& node : config.southbound_nodes) {
        NodeControlState st;
        st.node_id = node.id;
        st.target_period_ms = static_cast<uint32_t>(node.period_ms);
        st.effective_period_ms = static_cast<uint32_t>(node.period_ms);
        st.manual_period_ms = static_cast<uint32_t>(node.period_ms);
        st.min_period_ms = static_cast<uint32_t>(node.min_period_ms);
        st.max_period_ms = static_cast<uint32_t>(node.max_period_ms);
        nodes_.emplace(node.id, std::move(st));
    }
}

uint32_t AdaptiveSamplingController::period_for_level(SamplingLevel level) const
{
    switch (level) {
        case SamplingLevel::L0_Normal: return static_cast<uint32_t>(cfg_.l0_period_ms);
        case SamplingLevel::L1_Watch: return static_cast<uint32_t>(cfg_.l1_period_ms);
        case SamplingLevel::L2_Abnormal: return static_cast<uint32_t>(cfg_.l2_period_ms);
        case SamplingLevel::L3_Critical: return static_cast<uint32_t>(cfg_.l3_period_ms);
    }
    return static_cast<uint32_t>(cfg_.l0_period_ms);
}

int AdaptiveSamplingController::downshift_threshold(SamplingLevel current) const
{
    switch (current) {
        case SamplingLevel::L1_Watch: return cfg_.downshift_l1_cycles;
        case SamplingLevel::L2_Abnormal: return cfg_.downshift_l2_cycles;
        case SamplingLevel::L3_Critical: return cfg_.downshift_l3_cycles;
        case SamplingLevel::L0_Normal: return 0;
    }
    return cfg_.downshift_l1_cycles;
}

std::string AdaptiveSamplingController::next_cmd_id()
{
    char buf[32]{};
    std::snprintf(buf, sizeof(buf), "cmd-%06llu", static_cast<unsigned long long>(++cmd_seq_));
    return std::string(buf);
}

ControlDispatch AdaptiveSamplingController::issue_command(
    NodeControlState& st, uint32_t target_period_ms, const std::string& level_str,
    const std::string& reason, std::chrono::steady_clock::time_point now,
    uint64_t now_unix_ms, const std::string& utc_now)
{
    const uint32_t from_period = st.effective_period_ms;
    CborControlCmd cmd;
    cmd.version = 1;
    cmd.cmd_id = next_cmd_id();
    cmd.node_id = st.node_id;
    cmd.target_period_ms = target_period_ms;
    cmd.level = level_str;
    cmd.mode = st.mode;
    cmd.ttl_ms = static_cast<uint32_t>(cfg_.ttl_ms);
    cmd.issued_at_ms = now_unix_ms;

    st.target_period_ms = target_period_ms;
    st.pending = true;
    st.pending_cmd = cmd;
    st.sent_at = now;
    st.first_sent_at = now;
    st.retries = 0;
    st.trigger_reason = reason;
    st.last_cmd_id = cmd.cmd_id;
    st.last_ack_status = "pending";
    st.last_ack_reason.clear();

    ControlLogEntry log;
    log.cmd_id = cmd.cmd_id;
    log.node_id = st.node_id;
    log.from_period_ms = from_period;
    log.to_period_ms = target_period_ms;
    log.level = level_str;
    log.mode = st.mode;
    log.trigger_reason = reason;
    log.state = "pending";
    log.effective_period_ms = st.effective_period_ms;
    log.rtt_ms = -1;
    log.created_at = utc_now;
    log.updated_at = utc_now;

    return ControlDispatch{std::move(cmd), std::move(log)};
}

std::optional<ControlDispatch> AdaptiveSamplingController::evaluate_cycle(
    const std::string& node_id, int observed_level, const std::string& reason,
    std::chrono::steady_clock::time_point now, uint64_t now_unix_ms,
    const std::string& utc_now)
{
    if (!cfg_.enabled) { return std::nullopt; }
    auto it = nodes_.find(node_id);
    if (it == nodes_.end()) { return std::nullopt; }
    auto& st = it->second;
    if (st.mode == "manual") { return std::nullopt; }

    const int clamped = std::clamp(observed_level, 0, 3);
    const auto observed = static_cast<SamplingLevel>(clamped);

    if (static_cast<int>(observed) > static_cast<int>(st.level)) {
        // Immediate upshift on rising severity.
        st.level = observed;
        st.clean_cycles = 0;
        const uint32_t target = period_for_level(st.level);
        if (target != st.target_period_ms || target != st.effective_period_ms) {
            return issue_command(st, target, sampling_level_name(st.level),
                                 reason.empty() ? "anomaly_upshift" : reason,
                                 now, now_unix_ms, utc_now);
        }
        return std::nullopt;
    }

    if (static_cast<int>(observed) < static_cast<int>(st.level)) {
        // Hysteresis downshift debounce: require N consecutive clean cycles before stepping down 1 level.
        ++st.clean_cycles;
        if (st.clean_cycles >= downshift_threshold(st.level)) {
            st.level = static_cast<SamplingLevel>(static_cast<int>(st.level) - 1);
            st.clean_cycles = 0;
            const uint32_t target = period_for_level(st.level);
            return issue_command(st, target, sampling_level_name(st.level),
                                 "hysteresis_downshift", now, now_unix_ms, utc_now);
        }
        return std::nullopt;
    }

    // Same level: reset downshift counter.
    st.clean_cycles = 0;
    return std::nullopt;
}

std::vector<ControlDispatch> AdaptiveSamplingController::tick(
    std::chrono::steady_clock::time_point now, uint64_t now_unix_ms,
    const std::string& utc_now, std::vector<ControlLogEntry>& terminal_logs)
{
    std::vector<ControlDispatch> dispatches;
    if (!cfg_.enabled) { return dispatches; }

    const auto timeout = std::chrono::milliseconds(cfg_.ack_timeout_ms);
    for (auto& kv : nodes_) {
        auto& st = kv.second;
        if (!st.pending) { continue; }
        if (now - st.sent_at < timeout) { continue; }

        if (st.retries < cfg_.max_retries) {
            ++st.retries;
            st.sent_at = now;
            st.pending_cmd.issued_at_ms = now_unix_ms; // Keep same cmd_id for idempotent retry!

            ControlLogEntry log;
            log.cmd_id = st.pending_cmd.cmd_id;
            log.node_id = st.node_id;
            log.from_period_ms = st.effective_period_ms;
            log.to_period_ms = st.pending_cmd.target_period_ms;
            log.level = st.pending_cmd.level;
            log.mode = st.pending_cmd.mode;
            log.trigger_reason = st.trigger_reason + " (retry #" + std::to_string(st.retries) + ")";
            log.state = "pending";
            log.effective_period_ms = st.effective_period_ms;
            log.rtt_ms = -1;
            log.created_at = utc_now;
            log.updated_at = utc_now;
            dispatches.push_back(ControlDispatch{st.pending_cmd, std::move(log)});
        } else {
            st.pending = false;
            st.last_ack_status = "timeout";
            st.last_ack_reason = "ack_timeout_exhausted";

            ControlLogEntry log;
            log.cmd_id = st.pending_cmd.cmd_id;
            log.node_id = st.node_id;
            log.from_period_ms = st.effective_period_ms;
            log.to_period_ms = st.pending_cmd.target_period_ms;
            log.level = st.pending_cmd.level;
            log.mode = st.pending_cmd.mode;
            log.trigger_reason = st.trigger_reason;
            log.state = "timeout";
            log.effective_period_ms = st.effective_period_ms;
            log.rtt_ms = -1;
            log.reason = "ack_timeout_exhausted";
            log.created_at = utc_now;
            log.updated_at = utc_now;
            terminal_logs.push_back(std::move(log));
        }
    }
    return dispatches;
}

std::optional<ControlLogEntry> AdaptiveSamplingController::on_ack(
    const CborControlAckFrame& ack, std::chrono::steady_clock::time_point now,
    const std::string& utc_now)
{
    auto it = nodes_.find(ack.node_id);
    if (it == nodes_.end()) { return std::nullopt; }
    auto& st = it->second;

    if (!st.pending || st.pending_cmd.cmd_id != ack.cmd_id) {
        // Stale or duplicate ACK; still record observed effective period if applied.
        if (ack.status == "applied" || ack.status == "clamped") {
            st.effective_period_ms = ack.effective_period_ms;
        }
        return std::nullopt;
    }

    const int64_t rtt = std::chrono::duration_cast<std::chrono::milliseconds>(now - st.first_sent_at).count();
    const uint32_t from_period = st.effective_period_ms;
    st.pending = false;
    st.last_cmd_id = ack.cmd_id;
    st.last_ack_status = ack.status;
    st.last_ack_reason = ack.reason;
    st.last_rtt_ms = rtt;
    if (ack.status == "applied" || ack.status == "clamped" || ack.status == "duplicate_ignored") {
        st.effective_period_ms = ack.effective_period_ms;
    }

    ControlLogEntry log;
    log.cmd_id = ack.cmd_id;
    log.node_id = st.node_id;
    log.from_period_ms = from_period;
    log.to_period_ms = st.pending_cmd.target_period_ms;
    log.level = st.pending_cmd.level;
    log.mode = st.pending_cmd.mode;
    log.trigger_reason = st.trigger_reason;
    log.state = (ack.status == "applied" || ack.status == "duplicate_ignored") ? "acked" : ack.status;
    log.effective_period_ms = ack.effective_period_ms;
    log.rtt_ms = rtt;
    log.reason = ack.reason;
    log.created_at = utc_now;
    log.updated_at = utc_now;
    return log;
}

std::optional<ControlDispatch> AdaptiveSamplingController::set_mode(
    const std::string& node_id, const std::string& mode, uint32_t manual_period_ms,
    std::chrono::steady_clock::time_point now, uint64_t now_unix_ms,
    const std::string& utc_now)
{
    auto it = nodes_.find(node_id);
    if (it == nodes_.end()) { return std::nullopt; }
    auto& st = it->second;

    if (mode == "manual") {
        st.mode = "manual";
        st.manual_period_ms = manual_period_ms;
        return issue_command(st, manual_period_ms, "manual", "manual_override",
                             now, now_unix_ms, utc_now);
    }
    if (mode == "auto") {
        st.mode = "auto";
        st.clean_cycles = 0;
        const uint32_t target = period_for_level(st.level);
        if (target != st.effective_period_ms || target != st.target_period_ms) {
            return issue_command(st, target, sampling_level_name(st.level),
                                 "resume_auto_sync", now, now_unix_ms, utc_now);
        }
    }
    return std::nullopt;
}

void AdaptiveSamplingController::update_observed_period(const std::string& node_id, uint32_t period_ms)
{
    auto it = nodes_.find(node_id);
    if (it != nodes_.end() && period_ms > 0) {
        it->second.effective_period_ms = period_ms;
    }
}

nlohmann::json AdaptiveSamplingController::snapshot() const
{
    nlohmann::json arr = nlohmann::json::array();
    for (const auto& kv : nodes_) {
        const auto& st = kv.second;
        arr.push_back({
            {"node_id", st.node_id},
            {"mode", st.mode},
            {"level", sampling_level_name(st.level)},
            {"target_period_ms", st.target_period_ms},
            {"effective_period_ms", st.effective_period_ms},
            {"min_period_ms", st.min_period_ms},
            {"max_period_ms", st.max_period_ms},
            {"clean_cycles", st.clean_cycles},
            {"pending", st.pending},
            {"retries", st.retries},
            {"last_cmd_id", st.last_cmd_id},
            {"last_ack_status", st.last_ack_status},
            {"last_ack_reason", st.last_ack_reason},
            {"last_rtt_ms", st.last_rtt_ms}
        });
    }
    return arr;
}

std::optional<NodeControlState> AdaptiveSamplingController::node_state(const std::string& node_id) const
{
    const auto it = nodes_.find(node_id);
    if (it == nodes_.end()) { return std::nullopt; }
    return it->second;
}

} // namespace gateway
