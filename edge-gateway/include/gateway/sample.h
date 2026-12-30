#pragma once

#include <cstdint>
#include <chrono>
#include <optional>
#include <string>

namespace gateway {
struct Sample {
    std::string device_id;
    std::string point_id;
    std::string data_type;
    uint64_t sequence = 0;
    std::string sampled_at;
    std::optional<double> value;
    std::string quality;
    std::string device_state;
    std::chrono::steady_clock::time_point sampled_steady{};
    bool communication_ok = false;

    // Southbound heterogeneous protocol metadata (defaults preserve Modbus TCP behavior).
    std::string protocol_source = "modbus_tcp";
    uint64_t node_epoch = 0;
    uint64_t node_seq = 0;
    uint32_t sampling_period_ms = 0;
    uint32_t buf_used = 0;

    bool has_southbound_dedup_key() const noexcept
    {
        return protocol_source == "mqtt_cbor" && node_epoch > 0 && node_seq > 0;
    }
};
} // namespace gateway
