#pragma once

#include "gateway/collector.h"
#include "gateway/southbound.h"
#include "gateway/store.h"
#include <atomic>
#include <deque>
#include <functional>
#include <mutex>
#include <string>

namespace gateway {
struct PublishStats {
    std::atomic<bool> connected{false};
    std::atomic<bool> fatal{false};
    std::atomic<uint64_t> published{0};
    std::atomic<uint64_t> failures{0};
    std::atomic<uint64_t> inflight{0};
    std::atomic<uint64_t> stop_dropped{0};
    std::atomic<uint64_t> committed{0};
    std::atomic<uint64_t> acknowledged{0};
    std::atomic<uint64_t> pending{0};
    std::atomic<uint64_t> history{0};
    std::atomic<uint64_t> database_bytes{0};
    std::atomic<uint64_t> persist_rejected{0};
    std::atomic<uint64_t> store_failures{0};
    std::atomic<uint64_t> busy_errors{0};
    std::atomic<uint64_t> full_errors{0};
    std::atomic<uint64_t> io_errors{0};
};

struct ManualModeRequest {
    std::string node_id;
    std::string mode; // "auto" or "manual"
    uint32_t manual_period_ms = 2000;
};

// Thread-safe bridge connecting SouthboundMqttClient, Qt6 UI, and DB/Analytics/Control pipeline thread.
struct EdgePipelineBridge {
    mutable std::mutex mutex;
    std::deque<CborTelemetryFrame> southbound_frames;
    std::deque<CborControlAckFrame> control_acks;
    std::deque<ManualModeRequest> mode_requests;
    std::size_t max_frames = 1024;
    nlohmann::json control_snapshot = nlohmann::json::array();

    std::atomic<uint64_t>* global_sequence = nullptr;
    SouthboundStats* southbound_stats = nullptr;
    std::function<void(const Sample&)> on_accepted_sample;
    std::function<bool(const CborControlCmd&)> publish_control;
};

// A transport token is valid only within the matching connection and attempt.
// The callback can arrive before publishMessage returns its token.
class DeliveryTracker {
public:
    void begin(uint64_t connection, uint64_t attempt);
    bool confirm(uint64_t connection, uint64_t attempt, int token);
    bool matches(uint64_t connection, uint64_t attempt, int token) const;
private:
    uint64_t connection_ = 0;
    uint64_t attempt_ = 0;
    int token_ = 0;
    bool confirmed_ = false;
};

std::string encode_sample(const Config& config, const Sample& sample);
void publish_samples(const Config& config, SampleQueue& queue, StopSignal& stop,
                     PublishStats& stats);
void persist_samples(const Config& config, SampleQueue& queue, StopSignal& stop,
                     PublishStats& stats, Store::Hook hook = {},
                     EdgePipelineBridge* bridge = nullptr);
} // namespace gateway
