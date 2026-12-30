#include "gateway/runtime.h"
#include <iostream>
#include <memory>
#include <thread>

namespace gateway {
Runtime::Runtime(Config config) : config_(std::move(config)), queue_(config_.queue_capacity)
{
    bridge_.max_frames = config_.queue_capacity;
    bridge_.global_sequence = &sequence_;
    bridge_.southbound_stats = &southbound_stats_;
    for (const auto& device : config_.devices) for (const auto& point : device.points) {
        Sample sample;
        sample.device_id=device.id; sample.point_id=point.id; sample.data_type=point.type;
        sample.quality="no_sample"; sample.protocol_source="modbus_tcp";
        sample.sampling_period_ms=static_cast<uint32_t>(device.period_ms);
        latest_.emplace(device.id+"/"+point.id,std::move(sample));
    }
    for (const auto& node : config_.southbound_nodes) for (const auto& point : node.points) {
        Sample sample;
        sample.device_id=node.id; sample.point_id=point.id; sample.data_type=point.type;
        sample.quality="no_sample"; sample.protocol_source="mqtt_cbor";
        sample.sampling_period_ms=static_cast<uint32_t>(node.period_ms);
        latest_.emplace(node.id+"/"+point.id,std::move(sample));
    }
}
void Runtime::request_stop() { stop_.request(); }

void Runtime::set_node_sampling_mode(const std::string& node_id, const std::string& mode, uint32_t manual_period_ms)
{
    std::lock_guard<std::mutex> lock(bridge_.mutex);
    bridge_.mode_requests.push_back(ManualModeRequest{node_id, mode, manual_period_ms});
}

nlohmann::json Runtime::snapshot() const
{
    const auto q = queue_.stats();
    const auto database_bytes = stats_.database_bytes.load();
    const auto database_limit = config_.schema_version >= 3 ? config_.storage.max_bytes : 0;
    nlohmann::json out = {{"sampled",q.pushed},{"popped",q.popped},{"queue_depth",q.depth},
        {"queue_capacity",config_.queue_capacity},{"queue_high_water",q.high_water},
        {"dropped_oldest",q.dropped_oldest},{"stop_dropped",q.stop_dropped},
        {"inflight",stats_.inflight.load()},{"inflight_dropped",stats_.stop_dropped.load()},
        {"published",stats_.published.load()},{"publish_failures",stats_.failures.load()},
        {"committed",stats_.committed.load()},{"acknowledged",stats_.acknowledged.load()},
        {"pending",stats_.pending.load()},{"history",stats_.history.load()},
        {"database_bytes",database_bytes},{"database_limit_bytes",database_limit},
        {"database_near_limit",database_limit != 0 && database_bytes >= database_limit - database_limit / 5},
        {"persist_rejected",stats_.persist_rejected.load()},{"store_failures",stats_.store_failures.load()},
        {"busy_errors",stats_.busy_errors.load()},{"full_errors",stats_.full_errors.load()},
        {"io_errors",stats_.io_errors.load()},{"fatal",stats_.fatal.load()},
        {"mqtt_connected",stats_.connected.load()},{"running",running_.load()},
        {"southbound_enabled",config_.southbound_mqtt.enabled},
        {"southbound_connected",southbound_stats_.connected.load()},
        {"southbound_frames_received",southbound_stats_.frames_received.load()},
        {"southbound_invalid_frames",southbound_stats_.invalid_frames.load()},
        {"southbound_dedup_dropped",southbound_stats_.dedup_dropped.load()},
        {"southbound_acks_received",southbound_stats_.acks_received.load()},
        {"southbound_control_published",southbound_stats_.control_published.load()},
        {"points",nlohmann::json::array()},{"devices",nlohmann::json::object()},
        {"sampling_nodes",nlohmann::json::array()}};
    {
        std::lock_guard<std::mutex> lock(bridge_.mutex);
        out["sampling_nodes"] = bridge_.control_snapshot;
    }
    std::lock_guard<std::mutex> lock(mutex_);
    out["error"] = error_;
    const auto now = std::chrono::steady_clock::now();
    const auto limit = std::chrono::milliseconds(config_.alarm.enabled ? config_.alarm.offline_ms : 3000);
    for (const auto& device : config_.devices) {
        const auto found = last_response_.find(device.id);
        out["devices"][device.id] = found == last_response_.end() ? (now-created_>=limit?"offline":"unknown") :
            (now - found->second >= limit ? "offline" : "online");
    }
    for (const auto& node : config_.southbound_nodes) {
        const auto found = last_response_.find(node.id);
        out["devices"][node.id] = found == last_response_.end() ? (now-created_>=limit?"offline":"unknown") :
            (now - found->second >= limit ? "offline" : "online");
    }
    for (const auto& item : latest_) {
        const auto& s = item.second;
        auto row = nlohmann::json{{"device_id",s.device_id},{"point_id",s.point_id},
            {"protocol_source",s.protocol_source},
            {"sampling_period_ms",s.sampling_period_ms},
            {"buf_used",s.buf_used},
            {"sampled_at",s.sampled_at},{"sequence",s.sequence},{"quality",s.quality},
            {"value",nullptr},{"age_ms",std::chrono::duration_cast<std::chrono::milliseconds>(now-s.sampled_steady).count()}};
        if (s.value) row["value"] = *s.value;
        if (s.sequence==0) { row["sampled_at"]=nullptr; row["age_ms"]=nullptr; }
        out["points"].push_back(std::move(row));
    }
    return out;
}

int Runtime::run(const std::function<bool()>& interrupted)
{
    if (started_.exchange(true)) throw std::runtime_error("运行实例不能重复启动");
    if (config_.schema_version < 2 || config_.schema_version > 5)
        throw std::runtime_error("采集运行需要版本2、3、4或5配置");
    running_.store(true);
    std::vector<std::thread> workers;
    std::unique_ptr<SouthboundMqttClient> sb_client;

    auto guard = [&](auto action) { return [&, action] {
        try { action(); }
        catch (const std::exception& e) {
            { std::lock_guard<std::mutex> lock(mutex_); error_ = e.what(); }
            stats_.fatal.store(true); stop_.request();
        } catch (...) {
            { std::lock_guard<std::mutex> lock(mutex_); error_ = "未知工作线程错误"; }
            stats_.fatal.store(true); stop_.request();
        }
    }; };
    auto cleanup = [&] {
        stop_.request(); queue_.close();
        for (auto& worker : workers) if (worker.joinable()) worker.join();
        sb_client.reset();
        running_.store(false); stats_.connected.store(false); southbound_stats_.connected.store(false);
    };
    try {
        bridge_.on_accepted_sample = [&](const Sample& s) {
            std::lock_guard<std::mutex> lock(mutex_);
            latest_[s.device_id+"/"+s.point_id] = s;
            if (s.communication_ok) last_response_[s.device_id] = s.sampled_steady;
        };
        if (config_.southbound_mqtt.enabled) {
            sb_client = std::make_unique<SouthboundMqttClient>(
                config_.southbound_mqtt, southbound_stats_,
                [&](const CborTelemetryFrame& frame) {
                    std::lock_guard<std::mutex> lock(bridge_.mutex);
                    if (bridge_.southbound_frames.size() >= bridge_.max_frames) {
                        bridge_.southbound_frames.pop_front();
                    }
                    bridge_.southbound_frames.push_back(frame);
                },
                [&](const CborStatusFrame& status) {
                    std::lock_guard<std::mutex> lock(mutex_);
                    node_status_[status.node_id] = status;
                    if (status.online) last_response_[status.node_id] = std::chrono::steady_clock::now();
                },
                [&](const CborControlAckFrame& ack) {
                    std::lock_guard<std::mutex> lock(bridge_.mutex);
                    bridge_.control_acks.push_back(ack);
                });
            bridge_.publish_control = [&](const CborControlCmd& cmd) {
                return sb_client && sb_client->publish_control_cmd(cmd);
            };
        }

        workers.reserve(config_.devices.size() + 2);
        for (std::size_t i=0;i<config_.devices.size();++i) {
            workers.emplace_back(guard([&,i] {
                collect_device(config_.devices[i],queue_,stop_,sequence_,[&](const Sample& s) {
                    std::lock_guard<std::mutex> lock(mutex_);
                    latest_[s.device_id+"/"+s.point_id]=s;
                    if (s.communication_ok) last_response_[s.device_id]=s.sampled_steady;
                });
            }));
        }
        if (sb_client) {
            workers.emplace_back(guard([&] { sb_client->run(stop_); }));
        }
        workers.emplace_back(guard([&] {
            if (config_.schema_version>=3) persist_samples(config_,queue_,stop_,stats_,{},&bridge_);
            else publish_samples(config_,queue_,stop_,stats_);
        }));
        auto next = std::chrono::steady_clock::now();
        while (!stop_.requested() && !(interrupted && interrupted())) {
            if (std::chrono::steady_clock::now() >= next) {
                auto report=snapshot(); report["event"]="stats";
                std::cout<<report.dump()<<std::endl; next+=std::chrono::seconds(1);
            }
            stop_.wait_for(std::chrono::milliseconds(20));
        }
    } catch (...) { cleanup(); throw; }
    cleanup();
    auto report=snapshot(); report["event"]="stopped";
    std::cout<<report.dump()<<std::endl;
    return stats_.fatal.load()?1:0;
}
}
