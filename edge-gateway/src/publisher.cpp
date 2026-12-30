#include "gateway/publisher.h"
#include "gateway/analytics.h"
#include "gateway/control.h"

#include <optional>
#include <stdexcept>
#include <iostream>
#include <thread>
#include <ctime>
#include <iomanip>
#include <sstream>
#include <sqlite3.h>
#include <QUuid>
#include <MQTTClient.h>
#include <nlohmann/json.hpp>

namespace gateway {
namespace {
struct Confirmation {
    std::mutex mutex;
    std::condition_variable ready;
    MQTTClient_deliveryToken token = 0;
    std::atomic<bool>* connected = nullptr;
    bool acknowledged = false;
    bool lost = false;
};
struct ClientGuard {
    MQTTClient& client;
    std::atomic<bool>* connected = nullptr;
    ~ClientGuard()
    {
        if (connected) connected->store(false);
        if (client) {
            MQTTClient_disconnect(client, 0);
            MQTTClient_destroy(&client);
        }
    }
};
void delivered(void* context, MQTTClient_deliveryToken token)
{
    auto& confirmation = *static_cast<Confirmation*>(context);
    std::lock_guard<std::mutex> lock(confirmation.mutex);
    confirmation.token = token;
    confirmation.acknowledged = true;
    confirmation.ready.notify_all();
}
void disconnected(void* context, char*)
{
    auto& confirmation = *static_cast<Confirmation*>(context);
    std::lock_guard<std::mutex> lock(confirmation.mutex);
    if (confirmation.connected) confirmation.connected->store(false);
    confirmation.lost = true;
    confirmation.ready.notify_all();
}
int received(void*, char* topic, int, MQTTClient_message* message)
{
    // This publishing client never subscribes; release any unexpected delivery.
    MQTTClient_freeMessage(&message);
    MQTTClient_free(topic);
    return 1;
}
} // namespace

std::string encode_sample(const Config& config, const Sample& sample)
{
    nlohmann::json message = {{"schema_version", 2}, {"message_type", "telemetry"},
        {"gateway_id", config.gateway_id}, {"device_id", sample.device_id},
        {"point_id", sample.point_id}, {"data_type", sample.data_type},
        {"sequence", sample.sequence}, {"sampled_at", sample.sampled_at},
        {"value", nullptr}, {"quality", sample.quality}, {"device_state", sample.device_state},
        {"protocol_source", sample.protocol_source}};
    if (sample.value) { message["value"] = *sample.value; }
    if (sample.protocol_source == "mqtt_cbor") {
        message["node_epoch"] = sample.node_epoch;
        message["node_seq"] = sample.node_seq;
        message["sampling_period_ms"] = sample.sampling_period_ms;
        message["buf_used"] = sample.buf_used;
    }
    return message.dump();
}

void publish_samples(const Config& config, SampleQueue& queue, StopSignal& stop,
                     PublishStats& stats)
{
    const auto uri = "tcp://" + config.mqtt_host + ':' + std::to_string(config.mqtt_port);
    const auto client_id = QUuid::createUuid().toString(QUuid::Id128).toStdString();
    const auto topic = "industrial-gateway/" + config.gateway_id + "/telemetry";
    Confirmation confirmation;
    confirmation.connected = &stats.connected;
    MQTTClient client = nullptr;
    if (MQTTClient_create(&client, uri.c_str(), client_id.c_str(),
            MQTTCLIENT_PERSISTENCE_NONE, nullptr) != MQTTCLIENT_SUCCESS) {
        ++stats.failures;
        stats.fatal.store(true);
        stop.request();
        return;
    }
    // Destroy the client before its callback state, including exception exits.
    ClientGuard cleanup{client, &stats.connected};
    std::optional<Sample> pending;
    if (MQTTClient_setCallbacks(client, &confirmation, disconnected, received, delivered) != MQTTCLIENT_SUCCESS) {
        stats.fatal.store(true);
        stop.request();
        return;
    }
    unsigned failures = 0;
    while (!stop.requested()) {
        if (!MQTTClient_isConnected(client)) {
            MQTTClient_connectOptions options = MQTTClient_connectOptions_initializer;
            options.connectTimeout = 1;
            options.keepAliveInterval = 5;
            options.cleansession = 1;
            options.reliable = 1;
            {
                std::lock_guard<std::mutex> lock(confirmation.mutex);
                confirmation.lost = false;
            }
            if (MQTTClient_connect(client, &options) != MQTTCLIENT_SUCCESS) {
                ++stats.failures;
                failures = std::min(failures + 1, 4U);
                stop.wait_for(std::chrono::milliseconds(retry_delay_ms(failures)));
                continue;
            }
            failures = 0;
            stats.connected.store(true);
        }
        if (!pending) {
            Sample sample;
            if (!queue.pop(sample, std::chrono::milliseconds(100))) { continue; }
            pending = std::move(sample);
            stats.inflight.store(1);
        }
        const auto payload = encode_sample(config, *pending);
        MQTTClient_message message = MQTTClient_message_initializer;
        message.payload = const_cast<char*>(payload.data());
        message.payloadlen = static_cast<int>(payload.size());
        message.qos = 1;
        message.retained = 0;
        MQTTClient_deliveryToken token = 0;
        {
            std::lock_guard<std::mutex> lock(confirmation.mutex);
            confirmation.acknowledged = false;
        }
        int result = MQTTClient_publishMessage(client, topic.c_str(), &message, &token);
        if (result == MQTTCLIENT_SUCCESS) {
            std::unique_lock<std::mutex> lock(confirmation.mutex);
            confirmation.ready.wait_for(lock, std::chrono::milliseconds(500), [&] {
                return (confirmation.acknowledged && confirmation.token == token) || confirmation.lost;
            });
            result = confirmation.acknowledged && confirmation.token == token
                ? MQTTCLIENT_SUCCESS : MQTTCLIENT_FAILURE;
        }
        if (result == MQTTCLIENT_SUCCESS) {
            ++stats.published;
            pending.reset();
            stats.inflight.store(0);
        } else {
            ++stats.failures;
            stats.connected.store(false);
            MQTTClient_disconnect(client, 0);
            failures = std::min(failures + 1, 4U);
            stop.wait_for(std::chrono::milliseconds(retry_delay_ms(failures)));
        }
    }
    if (pending) { ++stats.stop_dropped; }
    stats.inflight.store(0);
}
} // namespace gateway

namespace gateway {
void DeliveryTracker::begin(uint64_t connection, uint64_t attempt)
{
    connection_ = connection; attempt_ = attempt; token_ = 0; confirmed_ = false;
}
bool DeliveryTracker::confirm(uint64_t connection, uint64_t attempt, int token)
{
    if (connection != connection_ || attempt != attempt_ || token <= 0 || confirmed_) { return false; }
    token_ = token; confirmed_ = true; return true;
}
bool DeliveryTracker::matches(uint64_t connection, uint64_t attempt, int token) const
{
    return confirmed_ && connection == connection_ && attempt == attempt_ && token == token_;
}

namespace {
struct DeliverySlot {
    std::mutex mutex;
    std::condition_variable changed;
    std::optional<StoredMessage> message;
    std::optional<bool> result;
    bool active = false;
    bool recovered = false;
    bool ready = false;
};

struct ReliableConfirmation {
    std::mutex mutex;
    std::condition_variable changed;
    DeliveryTracker tracker;
    std::atomic<bool>* connected = nullptr;
    uint64_t connection = 0;
    uint64_t attempt = 0;
    bool lost = false;
};

void reliable_delivered(void* context, MQTTClient_deliveryToken token)
{
    auto& state = *static_cast<ReliableConfirmation*>(context);
    std::lock_guard<std::mutex> lock(state.mutex);
    state.tracker.confirm(state.connection, state.attempt, token);
    state.changed.notify_all();
}
void reliable_lost(void* context, char*)
{
    auto& state = *static_cast<ReliableConfirmation*>(context);
    std::lock_guard<std::mutex> lock(state.mutex);
    if (state.connected) state.connected->store(false);
    state.lost = true; state.changed.notify_all();
}

void send_persisted(const Config& config, DeliverySlot& slot, StopSignal& stop,
                    PublishStats& stats, const Store::Hook& hook)
{
    const auto uri = "tcp://" + config.mqtt_host + ':' + std::to_string(config.mqtt_port);
    const auto topic = "industrial-gateway/" + config.gateway_id + "/telemetry";
    const auto client_id = QUuid::createUuid().toString(QUuid::Id128).toStdString();
    uint64_t connection = 0;
    uint64_t attempt = 0;
    unsigned failures = 0;
    while (!stop.requested()) {
        ReliableConfirmation state;
        state.connected = &stats.connected;
        state.connection = ++connection;
        MQTTClient client = nullptr;
        if (MQTTClient_create(&client, uri.c_str(), client_id.c_str(),
                MQTTCLIENT_PERSISTENCE_NONE, nullptr) != MQTTCLIENT_SUCCESS) {
            throw std::runtime_error("M2 MQTT 客户端创建失败");
        }
        ClientGuard guard{client, &stats.connected}; // callbacks remain alive until destroy returns
        if (MQTTClient_setCallbacks(client, &state, reliable_lost, received, reliable_delivered)
                != MQTTCLIENT_SUCCESS) { throw std::runtime_error("M2 MQTT 回调配置失败"); }
        MQTTClient_connectOptions options = MQTTClient_connectOptions_initializer;
        options.connectTimeout = 1; options.keepAliveInterval = 5;
        options.cleansession = 1; options.reliable = 1;
        if (MQTTClient_connect(client, &options) != MQTTCLIENT_SUCCESS) {
            ++stats.failures;
            failures = std::min(failures + 1, 4U);
            stop.wait_for(std::chrono::milliseconds(retry_delay_ms(failures)));
            continue;
        }
        failures = 0;
        stats.connected.store(true);
        {
            std::lock_guard<std::mutex> lock(slot.mutex);
            slot.recovered = true; slot.changed.notify_all();
        }
        bool reconnect = false;
        int previous_token = 0;
        while (!stop.requested() && !reconnect) {
            if (!MQTTClient_isConnected(client)) { stats.connected.store(false); reconnect = true; break; }
            StoredMessage pending;
            {
                std::unique_lock<std::mutex> lock(slot.mutex);
                slot.changed.wait_for(lock, std::chrono::milliseconds(20), [&] {
                    return slot.message.has_value() && !slot.active && !slot.result.has_value();
                });
                if (stop.requested()) { break; }
                if (!slot.message || slot.active || slot.result) { continue; }
                pending = *slot.message; slot.active = true;
            }
            stats.inflight.store(1);
            if (hook) { hook("selected:" + std::to_string(pending.id)); }
            if (hook) { hook("before_publish"); }
            const auto current_attempt = ++attempt;
            {
                std::lock_guard<std::mutex> lock(state.mutex);
                state.attempt = current_attempt;
                state.tracker.begin(connection, current_attempt);
            }
            MQTTClient_message message = MQTTClient_message_initializer;
            message.payload = const_cast<char*>(pending.payload.data());
            message.payloadlen = static_cast<int>(pending.payload.size());
            message.qos = 1; message.retained = 0;
            MQTTClient_deliveryToken token = 0;
            const int published = MQTTClient_publishMessage(client, topic.c_str(), &message, &token);
            if (hook) { hook("after_publish"); }
            bool confirmed = false;
            if (published == MQTTCLIENT_SUCCESS && token > previous_token) {
                std::unique_lock<std::mutex> lock(state.mutex);
                const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(500);
                while (!stop.requested() && !state.lost
                    && !state.tracker.matches(connection, current_attempt, token)
                    && std::chrono::steady_clock::now() < deadline) {
                    state.changed.wait_for(lock, std::chrono::milliseconds(20));
                }
                confirmed = state.tracker.matches(connection, current_attempt, token);
            }
            // Recreate the connection on wrap/reuse so an old transport token
            // can never identify a later message in this connection.
            previous_token = token;
            if (confirmed) {
                if (hook) { hook("after_puback"); }
                ++stats.published;
            } else { ++stats.failures; reconnect = true; }
            {
                std::lock_guard<std::mutex> lock(slot.mutex);
                slot.result = confirmed;
                if (!confirmed) { slot.ready = false; }
                slot.changed.notify_all();
            }
            stats.inflight.store(0);
            // Wait for the database owner to commit the local result.
            while (!stop.requested()) {
                std::unique_lock<std::mutex> lock(slot.mutex);
                if (!slot.active) { break; }
                slot.changed.wait_for(lock, std::chrono::milliseconds(20));
            }
        }
        if (reconnect) {
            failures = std::min(failures + 1, 4U);
            stop.wait_for(std::chrono::milliseconds(retry_delay_ms(failures)));
        }
    }
    stats.inflight.store(0);
}
} // namespace

void persist_samples(const Config& config, SampleQueue& queue, StopSignal& stop,
                     PublishStats& stats, Store::Hook hook, EdgePipelineBridge* bridge)
{
    Store store(config.storage, config.gateway_id, hook);
    AlarmEvaluator alarms(config);
    AnalyticsEngine analytics(config);
    AdaptiveSamplingController controller(config);
    if (config.alarm.enabled) {
        store.save_alarms({}, config.alarm.rules_hash);
        alarms.restore(store.load_active_alarms());
    }
    auto unix_now_ms = [] {
        return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count());
    };
    auto publish_control_snapshot = [&] {
        if (!bridge) { return; }
        auto snap = controller.snapshot();
        std::lock_guard<std::mutex> lock(bridge->mutex);
        bridge->control_snapshot = std::move(snap);
    };
    publish_control_snapshot();
    DeliverySlot slot; // bounded: exactly one record and one confirmation
    auto refresh = [&] {
        const auto snapshot = store.snapshot();
        stats.committed.store(snapshot.at("committed").get<uint64_t>());
        stats.acknowledged.store(snapshot.at("acked").get<uint64_t>());
        stats.pending.store(snapshot.at("pending").get<uint64_t>());
        stats.history.store(snapshot.at("history").get<uint64_t>());
        stats.database_bytes.store(snapshot.at("database_bytes").get<uint64_t>());
    };
    refresh();
    auto last_error = std::chrono::steady_clock::time_point::min();
    auto store_error = [&](const StoreError& error) {
        ++stats.store_failures;
        const int code = error.code() & 0xff;
        if (code == SQLITE_BUSY || code == SQLITE_LOCKED) { ++stats.busy_errors; }
        else if (code == SQLITE_FULL) { ++stats.full_errors; }
        else { ++stats.io_errors; }
        const auto now = std::chrono::steady_clock::now();
        if (last_error == std::chrono::steady_clock::time_point::min()
            || now - last_error >= std::chrono::seconds(1)) {
            std::cerr << "SQLite 暂时无法提交，已持久化待发记录保留：" << error.what() << '\n';
            last_error = now;
        }
    };
    auto utc_now = [] {
        const auto current = std::chrono::system_clock::now();
        const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(current.time_since_epoch()).count();
        const time_t seconds = static_cast<time_t>(ms / 1000);
        tm utc{}; gmtime_r(&seconds, &utc);
        std::ostringstream out;
        out << std::put_time(&utc, "%Y-%m-%dT%H:%M:%S") << '.' << std::setw(3) << std::setfill('0') << ms % 1000 << 'Z';
        return out.str();
    };
    auto accept_alarms = [&](AlarmEvaluator next) {
        const auto& before = alarms.events();
        const auto& after = next.events();
        bool changed = before.size() != after.size();
        for (std::size_t i = 0; !changed && i < before.size(); ++i)
            changed = before[i].alarm_id != after[i].alarm_id || before[i].recovered_at != after[i].recovered_at;
        if (changed) {
            unsigned retries = 0;
            while (!stop.requested()) {
                try { store.save_alarms(after, config.alarm.rules_hash); break; }
                catch (const StoreError& error) {
                    store_error(error);
                    if ((error.code() != SQLITE_BUSY && error.code() != SQLITE_LOCKED) || ++retries >= 3)
                        throw std::runtime_error(std::string("告警状态无法持久化，停止运行：") + error.what());
                    stop.wait_for(std::chrono::milliseconds(20));
                }
            }
            if (stop.requested()) return;
        }
        alarms = std::move(next);
    };
    auto persist_smart_events = [&](const std::vector<AlarmEvent>& smart_events) {
        if (smart_events.empty() || !config.alarm.enabled) { return; }
        try { store.save_alarms(smart_events, config.alarm.rules_hash); }
        catch (const StoreError& error) { store_error(error); }
    };
    auto dispatch_control = [&](const ControlDispatch& dispatch) {
        try { store.upsert_control_log(dispatch.log_entry); }
        catch (const StoreError& error) { store_error(error); }
        if (bridge && bridge->publish_control) {
            bridge->publish_control(dispatch.cmd);
        }
        publish_control_snapshot();
    };
    auto evaluate_control_for_device = [&](const std::string& device_id, const std::string& reason) {
        if (!config.adaptive_control.enabled) { return; }
        int level = analytics.device_level(device_id);
        for (const auto& ev : alarms.active_events()) {
            if (ev.device_id == device_id) {
                level = std::max(level, (ev.kind == "offline" || ev.kind == "high" || ev.kind == "low") ? 2 : 1);
            }
        }
        auto cmd = controller.evaluate_cycle(device_id, level, reason,
                                             std::chrono::steady_clock::now(), unix_now_ms(), utc_now());
        if (cmd) { dispatch_control(*cmd); }
        else { publish_control_snapshot(); }
    };
    std::thread sender([&] {
        try { send_persisted(config, slot, stop, stats, hook); }
        catch (const std::exception& error) {
            std::cerr << "M2 发送线程错误：" << error.what() << '\n';
            stats.fatal.store(true); stop.request();
        }
    });
    auto finish = [&] {
        stop.request(); slot.changed.notify_all();
        if (sender.joinable()) { sender.join(); }
    };
    auto next_maintenance = std::chrono::steady_clock::now();
    try {
        while (!stop.requested()) {
            if (config.alarm.enabled) accept_alarms(alarms.tick(AlarmClock::now(), utc_now()));
            // Keep each error iteration bounded. A failed confirmation remains
            // in the single slot until the local transaction succeeds.
            try {
                std::unique_lock<std::mutex> lock(slot.mutex);
                if (slot.recovered) {
                    lock.unlock(); store.begin_recovery(); lock.lock();
                    slot.recovered = false; slot.ready = true;
                }
                if (slot.result && slot.message) {
                    const auto id = slot.message->id;
                    const bool acked = *slot.result;
                    lock.unlock();
                    std::optional<StoredMessage> next;
                    if (acked) { next = store.ack_next(id); } else { store.retry(id); }
                    lock.lock();
                    slot.result.reset(); slot.message = std::move(next); slot.active = false;
                    slot.changed.notify_all();
                }
            } catch (const StoreError& error) { store_error(error); }

            std::vector<std::string> batch;
            Sample sample;
            if (queue.pop(sample, std::chrono::milliseconds(1))) {
                const auto now_utc = utc_now();
                if (config.alarm.enabled) accept_alarms(alarms.preview(sample, AlarmClock::now(), now_utc));
                if (config.analytics.enabled) {
                    auto res = analytics.process(sample, now_utc);
                    persist_smart_events(res.triggered_events);
                }
                batch.push_back(encode_sample(config, sample));
                while (batch.size() < 32 && queue.pop(sample, std::chrono::milliseconds(0))) {
                    const auto u = utc_now();
                    if (config.alarm.enabled) accept_alarms(alarms.preview(sample, AlarmClock::now(), u));
                    if (config.analytics.enabled) {
                        auto res = analytics.process(sample, u);
                        persist_smart_events(res.triggered_events);
                    }
                    batch.push_back(encode_sample(config, sample));
                }
                try { store.append(batch); }
                catch (const StoreError& error) {
                    stats.persist_rejected.fetch_add(batch.size()); store_error(error);
                    stop.wait_for(std::chrono::milliseconds(20));
                }
            }

            // Process southbound CBOR frames atomically with (node_id, epoch, seq) deduplication,
            // plus incoming control ACKs and UI manual mode requests.
            bool processed_bridge = false;
            if (bridge) {
                std::deque<CborTelemetryFrame> frames;
                std::deque<CborControlAckFrame> acks;
                std::deque<ManualModeRequest> modes;
                {
                    std::lock_guard<std::mutex> lock(bridge->mutex);
                    frames.swap(bridge->southbound_frames);
                    acks.swap(bridge->control_acks);
                    modes.swap(bridge->mode_requests);
                }
                for (const auto& ack : acks) {
                    processed_bridge = true;
                    auto log = controller.on_ack(ack, std::chrono::steady_clock::now(), utc_now());
                    if (log) {
                        try { store.upsert_control_log(*log); }
                        catch (const StoreError& error) { store_error(error); }
                    }
                    publish_control_snapshot();
                }
                for (const auto& req : modes) {
                    processed_bridge = true;
                    auto cmd = controller.set_mode(req.node_id, req.mode, req.manual_period_ms,
                                                   std::chrono::steady_clock::now(), unix_now_ms(), utc_now());
                    if (cmd) { dispatch_control(*cmd); }
                    else { publish_control_snapshot(); }
                }
                for (const auto& frame : frames) {
                    processed_bridge = true;
                    const auto now_utc = utc_now();
                    const auto now_steady = std::chrono::steady_clock::now();
                    std::atomic<uint64_t> fallback_seq{0};
                    auto& seq_ref = bridge->global_sequence ? *bridge->global_sequence : fallback_seq;
                    auto samples = telemetry_frame_to_samples(frame, seq_ref, now_utc, now_steady);
                    std::vector<std::string> sb_payloads;
                    sb_payloads.reserve(samples.size());
                    for (const auto& s : samples) { sb_payloads.push_back(encode_sample(config, s)); }
                    bool deduplicated = false;
                    try {
                        store.append_southbound(frame.node_id, frame.epoch, frame.seq, now_utc, sb_payloads, deduplicated);
                    } catch (const StoreError& error) {
                        stats.persist_rejected.fetch_add(sb_payloads.size());
                        store_error(error);
                        stop.wait_for(std::chrono::milliseconds(20));
                        continue;
                    }
                    if (deduplicated) {
                        if (bridge->southbound_stats) { ++bridge->southbound_stats->dedup_dropped; }
                        continue;
                    }
                    controller.update_observed_period(frame.node_id, frame.period_ms);
                    std::string trigger_reason;
                    for (const auto& s : samples) {
                        if (bridge->on_accepted_sample) { bridge->on_accepted_sample(s); }
                        if (config.alarm.enabled) accept_alarms(alarms.preview(s, AlarmClock::now(), now_utc));
                        if (config.analytics.enabled) {
                            auto res = analytics.process(s, now_utc);
                            if (!res.triggered_events.empty()) {
                                trigger_reason = res.triggered_events.back().detector_type;
                            }
                            persist_smart_events(res.triggered_events);
                        }
                    }
                    evaluate_control_for_device(frame.node_id, trigger_reason);
                }
                if (config.adaptive_control.enabled) {
                    std::vector<ControlLogEntry> timeouts;
                    auto retries = controller.tick(std::chrono::steady_clock::now(), unix_now_ms(), utc_now(), timeouts);
                    for (const auto& r : retries) { dispatch_control(r); }
                    for (const auto& t : timeouts) {
                        try { store.upsert_control_log(t); }
                        catch (const StoreError& error) { store_error(error); }
                        publish_control_snapshot();
                    }
                }
            }
            try {
                std::unique_lock<std::mutex> lock(slot.mutex);
                if (!slot.message && slot.ready) {
                    lock.unlock(); auto message = store.next(); lock.lock();
                    if (message) { slot.message = std::move(message); slot.changed.notify_all(); }
                }
                lock.unlock();
                if (std::chrono::steady_clock::now() >= next_maintenance) {
                    store.prune(); refresh();
                    next_maintenance = std::chrono::steady_clock::now() + std::chrono::seconds(1);
                }
                if (batch.empty() && !processed_bridge) {
                    std::unique_lock<std::mutex> idle(slot.mutex);
                    if (!slot.message) { slot.changed.wait_for(idle, std::chrono::milliseconds(5)); }
                }
            } catch (const StoreError& error) {
                store_error(error); stop.wait_for(std::chrono::milliseconds(20));
            }
        }
        finish();
        // Unacknowledged records (including the slot) survive the next start.
        try { refresh(); } catch (const StoreError& error) { store_error(error); }
    } catch (...) { finish(); throw; }
}
} // namespace gateway
