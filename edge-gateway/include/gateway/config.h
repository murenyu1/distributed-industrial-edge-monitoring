#pragma once

#include <string>
#include <cstddef>
#include <cstdint>
#include <vector>

namespace gateway {

struct Point {
    std::string id;
    int address;
    std::string type;
    std::string order;
    double scale;
};

struct Device {
    std::string id;
    std::string host;
    int port;
    int slave;
    int period_ms;
    std::vector<Point> points;
};

struct AlarmRule {
    std::string device_id;
    std::string point_id;
    double low;
    double low_recover;
    double high_recover;
    double high;
};

struct AlarmConfig {
    bool enabled = false;
    int hold_ms = 0;
    int recover_ms = 0;
    int quality_hold_ms = 0;
    int quality_recover_ms = 0;
    int stale_ms = 0;
    int offline_ms = 0;
    int online_hold_ms = 0;
    std::vector<AlarmRule> rules;
    std::string rules_hash;
};

struct StorageConfig {
    std::string path;
    std::size_t max_pending = 50000;
    std::size_t max_history = 100000;
    int history_days = 7;
    uint64_t max_bytes = 268435456;
    int busy_timeout_ms = 200;
};

struct SouthboundPoint {
    std::string id;
    std::string type = "float32";
};

struct SouthboundNode {
    std::string id;
    int period_ms = 2000;
    int min_period_ms = 200;
    int max_period_ms = 10000;
    std::vector<SouthboundPoint> points;
};

struct SouthboundMqttConfig {
    bool enabled = false;
    std::string host = "127.0.0.1";
    int port = 18884;
    std::string client_id = "edge-southbound";
};

struct CorrelationRuleConfig {
    std::string id;
    std::string device_id;
    std::vector<std::string> points;
    int min_triggered = 2;
    int consecutive_cycles = 3;
};

struct AnalyticsConfig {
    bool enabled = false;
    std::size_t ma_window = 5;
    std::size_t zscore_window = 30;
    std::size_t zscore_min_samples = 10;
    double zscore_k = 3.0;
    double zscore_epsilon = 1e-6;
    double ewma_alpha = 0.2;
    double ewma_limit_l = 3.0;
    std::size_t ewma_warmup = 10;
    std::vector<CorrelationRuleConfig> correlation_rules;
};

struct AdaptiveControlConfig {
    bool enabled = false;
    int ack_timeout_ms = 2000;
    int max_retries = 3;
    int ttl_ms = 5000;
    int l0_period_ms = 2000;
    int l1_period_ms = 1000;
    int l2_period_ms = 500;
    int l3_period_ms = 200;
    int downshift_l1_cycles = 10;
    int downshift_l2_cycles = 10;
    int downshift_l3_cycles = 15;
};

struct Config {
    std::string gateway_id;
    std::string mqtt_host;
    int mqtt_port = 18883;
    int schema_version = 1;
    std::size_t queue_capacity = 1024;
    std::vector<Device> devices;
    StorageConfig storage;
    AlarmConfig alarm;
    SouthboundMqttConfig southbound_mqtt;
    std::vector<SouthboundNode> southbound_nodes;
    AnalyticsConfig analytics;
    AdaptiveControlConfig adaptive_control;
};

Config parse_config(const std::string& text);
Config load_config(const std::string& path);

} // namespace gateway
