#pragma once

#include "gateway/config.h"

#include <nlohmann/json.hpp>
#include <cstdint>
#include <functional>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>
#include "gateway/alarm.h"

namespace gateway {

// Opens an existing database read-only. Never takes the writer's flock or
// creates/migrates a database; identity and alarm rules must match.
nlohmann::json query_alarms(const Config& config, std::size_t limit);

struct StoredMessage {
    int64_t id = 0;
    std::string message_id;
    std::string payload;
    std::string hash;
};

struct ControlLogEntry {
    std::string cmd_id;
    std::string node_id;
    uint32_t from_period_ms = 0;
    uint32_t to_period_ms = 0;
    std::string level;
    std::string mode;
    std::string trigger_reason;
    std::string state; // pending / acked / timeout / rejected / clamped / duplicate_ignored
    uint32_t effective_period_ms = 0;
    int64_t rtt_ms = -1;
    std::string reason;
    std::string created_at;
    std::string updated_at;
};

class StoreError : public std::runtime_error {
public:
    StoreError(int code, const std::string& message);
    int code() const noexcept { return code_; }

private:
    int code_;
};

// This class owns one SQLite connection and is deliberately not thread safe.
// Every method, including destruction, must run on its owning database thread.
class Store {
public:
    using Hook = std::function<void(const std::string&)>;

    Store(const StorageConfig& options, const std::string& gateway_id,
          Hook hook = {}, const char* vfs = nullptr);
    ~Store();

    Store(const Store&) = delete;
    Store& operator=(const Store&) = delete;
    Store(Store&&) = delete;
    Store& operator=(Store&&) = delete;

    // Each input is a complete schema-version-2 telemetry JSON payload.
    // All inputs commit atomically and receive a stable message_id on success.
    std::vector<StoredMessage> append(const std::vector<std::string>& payloads);

    // Single-transaction southbound idempotent append using (node_id, epoch, seq).
    // If the dedup key already exists, sets deduplicated=true and writes nothing.
    std::vector<StoredMessage> append_southbound(const std::string& node_id,
                                                 uint64_t epoch, uint64_t seq,
                                                 const std::string& received_at_utc,
                                                 const std::vector<std::string>& payloads,
                                                 bool& deduplicated);

    int64_t southbound_dedup_count() const;

    // Returns and durably marks one row inflight, using a 3-old : 1-new policy.
    std::optional<StoredMessage> next();
    // Freeze the current committed set as backlog after a broker reconnect.
    void begin_recovery();
    void ack(int64_t id);
    // Atomically acknowledge id and reserve the next message. A duplicate
    // acknowledgment returns no message and never reserves an extra row.
    std::optional<StoredMessage> ack_next(int64_t id);
    void retry(int64_t id);
    void prune();
    // Counts are constant-space for production status polling. Set details=true
    // only for a quiescent test evidence snapshot.
    nlohmann::json snapshot(bool details = false) const;

    std::vector<AlarmEvent> load_active_alarms() const;
    void save_alarms(const std::vector<AlarmEvent>& events, const std::string& rules_hash);
    nlohmann::json list_alarms(std::size_t limit) const;

    void upsert_control_log(const ControlLogEntry& entry);
    nlohmann::json list_control_logs(std::size_t limit) const;

private:
    std::optional<StoredMessage> advance(std::optional<int64_t> acknowledged);
    struct Impl;
    Impl* impl_;
};

} // namespace gateway
