#pragma once

#include "gateway/collector.h"
#include "gateway/config.h"
#include "gateway/sample.h"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <mutex>
#include <string>
#include <vector>

namespace gateway {

inline constexpr std::size_t kMaxSouthboundCborBytes = 4096;

struct CborTelemetryPoint {
    std::string id;
    double value = 0.0;
    uint8_t quality_code = 0; // 0=good, 1=read_error, 2=invalid_value, 3=crc_error
};

struct CborTelemetryFrame {
    uint32_t version = 1;
    std::string node_id;
    uint64_t epoch = 0;
    uint64_t seq = 0;
    uint64_t ts_ms = 0;
    uint32_t period_ms = 0;
    uint32_t buf_used = 0;
    std::vector<CborTelemetryPoint> points;
};

struct CborStatusFrame {
    uint32_t version = 1;
    std::string node_id;
    uint64_t epoch = 0;
    bool online = true;
    uint32_t period_ms = 0;
    uint32_t buf_used = 0;
    uint32_t buf_capacity = 0;
    uint32_t min_period_ms = 200;
    uint32_t max_period_ms = 10000;
    uint64_t ts_ms = 0;
};

struct CborControlCmd {
    uint32_t version = 1;
    std::string cmd_id;
    std::string node_id;
    uint32_t target_period_ms = 2000;
    std::string level = "L0_normal";
    std::string mode = "auto";
    uint32_t ttl_ms = 5000;
    uint64_t issued_at_ms = 0;
};

struct CborControlAckFrame {
    uint32_t version = 1;
    std::string cmd_id;
    std::string node_id;
    std::string status; // applied / clamped / rejected / duplicate_ignored
    uint32_t effective_period_ms = 0;
    std::string reason;
    uint64_t ack_at_ms = 0;
};

std::string quality_code_to_string(uint8_t code);
bool parse_southbound_topic(const std::string& topic, std::string& node_id, std::string& kind);

bool decode_cbor_telemetry(const std::string& topic, const uint8_t* data, std::size_t len,
                           CborTelemetryFrame& out, std::string& error);
bool decode_cbor_status(const std::string& topic, const uint8_t* data, std::size_t len,
                        CborStatusFrame& out, std::string& error);
bool decode_cbor_control_ack(const std::string& topic, const uint8_t* data, std::size_t len,
                             CborControlAckFrame& out, std::string& error);

std::vector<uint8_t> encode_cbor_control_cmd(const CborControlCmd& cmd);
std::vector<uint8_t> encode_cbor_telemetry(const CborTelemetryFrame& frame);
std::vector<uint8_t> encode_cbor_control_ack(const CborControlAckFrame& ack);

std::vector<Sample> telemetry_frame_to_samples(const CborTelemetryFrame& frame,
                                               std::atomic<uint64_t>& global_sequence,
                                               const std::string& utc_now,
                                               std::chrono::steady_clock::time_point steady_now);

struct SouthboundStats {
    std::atomic<bool> connected{false};
    std::atomic<uint64_t> frames_received{0};
    std::atomic<uint64_t> invalid_frames{0};
    std::atomic<uint64_t> dedup_dropped{0};
    std::atomic<uint64_t> status_received{0};
    std::atomic<uint64_t> acks_received{0};
    std::atomic<uint64_t> control_published{0};
    std::atomic<uint64_t> control_publish_errors{0};
};

class SouthboundMqttClient {
public:
    using TelemetryCallback = std::function<void(const CborTelemetryFrame&)>;
    using StatusCallback = std::function<void(const CborStatusFrame&)>;
    using AckCallback = std::function<void(const CborControlAckFrame&)>;

    SouthboundMqttClient(const SouthboundMqttConfig& config, SouthboundStats& stats,
                         TelemetryCallback on_telemetry, StatusCallback on_status,
                         AckCallback on_ack);
    ~SouthboundMqttClient();

    SouthboundMqttClient(const SouthboundMqttClient&) = delete;
    SouthboundMqttClient& operator=(const SouthboundMqttClient&) = delete;

    // Blocking loop until stop is requested; run on a dedicated worker thread.
    void run(StopSignal& stop);

    // Thread-safe publish of sampling control command to edge/nodes/<node_id>/control/sampling.
    bool publish_control_cmd(const CborControlCmd& cmd);

private:
    struct Impl;
    Impl* impl_;
};

} // namespace gateway
