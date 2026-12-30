#pragma once

#include "gateway/config.h"
#include "gateway/southbound.h"
#include "gateway/store.h"

#include <chrono>
#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <vector>

namespace gateway {

enum class SamplingLevel : int {
    L0_Normal = 0,
    L1_Watch = 1,
    L2_Abnormal = 2,
    L3_Critical = 3
};

std::string sampling_level_name(SamplingLevel level);

struct NodeControlState {
    std::string node_id;
    std::string mode = "auto"; // "auto" or "manual"
    SamplingLevel level = SamplingLevel::L0_Normal;
    uint32_t target_period_ms = 2000;
    uint32_t effective_period_ms = 2000;
    uint32_t manual_period_ms = 2000;
    uint32_t min_period_ms = 200;
    uint32_t max_period_ms = 10000;
    int clean_cycles = 0;

    // Pending command retry tracking
    bool pending = false;
    CborControlCmd pending_cmd;
    std::chrono::steady_clock::time_point sent_at{};
    std::chrono::steady_clock::time_point first_sent_at{};
    int retries = 0;
    std::string trigger_reason;

    // Last ACK observability
    std::string last_cmd_id;
    std::string last_ack_status = "none";
    std::string last_ack_reason;
    int64_t last_rtt_ms = -1;
};

struct ControlDispatch {
    CborControlCmd cmd;
    ControlLogEntry log_entry;
};

// Pure C++17 4-level adaptive sampling state machine with hysteresis downshift,
// cmd_id idempotency, bounded timeout retries, and AUTO/MANUAL override.
class AdaptiveSamplingController {
public:
    explicit AdaptiveSamplingController(const Config& config);

    // Evaluates anomaly level (0..3) for a node on each telemetry cycle.
    // Returns a command to publish if the target period changed.
    std::optional<ControlDispatch> evaluate_cycle(const std::string& node_id,
                                                  int observed_level,
                                                  const std::string& reason,
                                                  std::chrono::steady_clock::time_point now,
                                                  uint64_t now_unix_ms,
                                                  const std::string& utc_now);

    // Periodic timer tick to handle ACK timeouts and bounded retries.
    std::vector<ControlDispatch> tick(std::chrono::steady_clock::time_point now,
                                      uint64_t now_unix_ms,
                                      const std::string& utc_now,
                                      std::vector<ControlLogEntry>& terminal_logs);

    // Handles an incoming ACK from the edge node.
    std::optional<ControlLogEntry> on_ack(const CborControlAckFrame& ack,
                                          std::chrono::steady_clock::time_point now,
                                          const std::string& utc_now);

    // Switches a node between AUTO and MANUAL (or updates manual period).
    std::optional<ControlDispatch> set_mode(const std::string& node_id,
                                            const std::string& mode,
                                            uint32_t manual_period_ms,
                                            std::chrono::steady_clock::time_point now,
                                            uint64_t now_unix_ms,
                                            const std::string& utc_now);

    // Updates effective period observed from node telemetry/status heartbeats.
    void update_observed_period(const std::string& node_id, uint32_t period_ms);

    uint32_t period_for_level(SamplingLevel level) const;
    int downshift_threshold(SamplingLevel current) const;

    nlohmann::json snapshot() const;
    std::optional<NodeControlState> node_state(const std::string& node_id) const;

private:
    ControlDispatch issue_command(NodeControlState& st, uint32_t target_period_ms,
                                  const std::string& level_str, const std::string& reason,
                                  std::chrono::steady_clock::time_point now,
                                  uint64_t now_unix_ms, const std::string& utc_now);
    std::string next_cmd_id();

    AdaptiveControlConfig cfg_;
    std::map<std::string, NodeControlState> nodes_;
    uint64_t cmd_seq_ = 0;
};

} // namespace gateway
