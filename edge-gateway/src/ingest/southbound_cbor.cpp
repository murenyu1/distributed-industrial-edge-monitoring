#include "gateway/southbound.h"

#include <cmath>
#include <regex>
#include <nlohmann/json.hpp>

namespace gateway {
namespace {

bool is_valid_id(const std::string& id)
{
    static const std::regex pattern("[A-Za-z0-9._-]{1,64}");
    return std::regex_match(id, pattern);
}

bool parse_cbor_object(const uint8_t* data, std::size_t len, nlohmann::json& out, std::string& error)
{
    if (!data || len == 0) {
        error = "CBOR 载荷为空";
        return false;
    }
    if (len > kMaxSouthboundCborBytes) {
        error = "CBOR 载荷长度超过 4096 字节上限";
        return false;
    }
    out = nlohmann::json::from_cbor(data, data + len, true, false);
    if (out.is_discarded() || !out.is_object()) {
        error = "CBOR 解码失败或顶层非 Map 对象";
        return false;
    }
    return true;
}

bool read_uint64(const nlohmann::json& obj, const char* key, uint64_t& value, std::string& error)
{
    if (!obj.contains(key)) {
        error = std::string("缺少必填字段：") + key;
        return false;
    }
    const auto& v = obj[key];
    if (v.is_boolean() || (!v.is_number_unsigned() && !(v.is_number_integer() && v.get<int64_t>() >= 0))) {
        error = std::string("字段非无符号整数：") + key;
        return false;
    }
    value = v.get<uint64_t>();
    return true;
}

bool read_string(const nlohmann::json& obj, const char* key, std::string& value, std::string& error)
{
    if (!obj.contains(key) || !obj[key].is_string()) {
        error = std::string("缺少或非法字符串字段：") + key;
        return false;
    }
    value = obj[key].get<std::string>();
    return true;
}

} // namespace

std::string quality_code_to_string(uint8_t code)
{
    switch (code) {
        case 0: return "good";
        case 1: return "read_error";
        case 2: return "invalid_value";
        case 3: return "crc_error";
        default: return "invalid_value";
    }
}

bool parse_southbound_topic(const std::string& topic, std::string& node_id, std::string& kind)
{
    static constexpr const char* kPrefix = "edge/nodes/";
    static constexpr std::size_t kPrefixLen = 11;
    if (topic.rfind(kPrefix, 0) != 0) { return false; }
    const auto slash = topic.find('/', kPrefixLen);
    if (slash == std::string::npos) { return false; }
    node_id = topic.substr(kPrefixLen, slash - kPrefixLen);
    if (!is_valid_id(node_id)) { return false; }
    kind = topic.substr(slash + 1);
    return kind == "telemetry/cbor" || kind == "status" || kind == "control/ack" || kind == "control/sampling";
}

bool decode_cbor_telemetry(const std::string& topic, const uint8_t* data, std::size_t len,
                           CborTelemetryFrame& out, std::string& error)
{
    std::string topic_node, kind;
    if (!parse_southbound_topic(topic, topic_node, kind) || kind != "telemetry/cbor") {
        error = "南向遥测 Topic 非法：" + topic;
        return false;
    }
    nlohmann::json doc;
    if (!parse_cbor_object(data, len, doc, error)) { return false; }

    uint64_t v = 0, epoch = 0, seq = 0, ts_ms = 0, period_ms = 0, buf_used = 0;
    std::string node_id;
    if (!read_uint64(doc, "v", v, error) || v != 1) {
        if (error.empty()) error = "CBOR 协议版本不支持";
        return false;
    }
    if (!read_string(doc, "node_id", node_id, error) || !is_valid_id(node_id) || node_id != topic_node) {
        if (error.empty()) error = "CBOR node_id 非法或与 Topic 不一致";
        return false;
    }
    if (!read_uint64(doc, "epoch", epoch, error) || epoch < 1) {
        if (error.empty()) error = "epoch 必须 >= 1";
        return false;
    }
    if (!read_uint64(doc, "seq", seq, error) || seq < 1) {
        if (error.empty()) error = "seq 必须 >= 1";
        return false;
    }
    if (!read_uint64(doc, "ts_ms", ts_ms, error)) { return false; }
    if (!read_uint64(doc, "period_ms", period_ms, error) || period_ms < 100 || period_ms > 60000) {
        if (error.empty()) error = "period_ms 超出 [100, 60000]";
        return false;
    }
    if (doc.contains("buf_used")) {
        if (!read_uint64(doc, "buf_used", buf_used, error)) { return false; }
    }
    if (!doc.contains("points") || !doc["points"].is_array() || doc["points"].empty() || doc["points"].size() > 64) {
        error = "points 必须为 1～64 个元素数组";
        return false;
    }

    CborTelemetryFrame parsed;
    parsed.version = static_cast<uint32_t>(v);
    parsed.node_id = std::move(node_id);
    parsed.epoch = epoch;
    parsed.seq = seq;
    parsed.ts_ms = ts_ms;
    parsed.period_ms = static_cast<uint32_t>(period_ms);
    parsed.buf_used = static_cast<uint32_t>(buf_used);
    parsed.points.reserve(doc["points"].size());

    for (const auto& item : doc["points"]) {
        if (!item.is_object()) { error = "point 元素必须为 Map"; return false; }
        CborTelemetryPoint pt;
        if (!read_string(item, "id", pt.id, error) || !is_valid_id(pt.id)) {
            if (error.empty()) error = "point.id 非法";
            return false;
        }
        if (!item.contains("val") || !item["val"].is_number() || item["val"].is_boolean()) {
            error = "point.val 必须为数字";
            return false;
        }
        pt.value = item["val"].get<double>();
        if (!std::isfinite(pt.value)) {
            error = "point.val 存在 NaN 或 Inf";
            return false;
        }
        uint64_t q = 0;
        if (!read_uint64(item, "q", q, error) || q > 3) {
            if (error.empty()) error = "point.q 必须为 0～3";
            return false;
        }
        pt.quality_code = static_cast<uint8_t>(q);
        parsed.points.push_back(std::move(pt));
    }

    out = std::move(parsed);
    return true;
}

bool decode_cbor_status(const std::string& topic, const uint8_t* data, std::size_t len,
                        CborStatusFrame& out, std::string& error)
{
    std::string topic_node, kind;
    if (!parse_southbound_topic(topic, topic_node, kind) || kind != "status") {
        error = "南向状态 Topic 非法：" + topic;
        return false;
    }
    nlohmann::json doc;
    if (!parse_cbor_object(data, len, doc, error)) { return false; }

    uint64_t v = 0, epoch = 0, period_ms = 0, buf_used = 0, buf_cap = 0, min_p = 200, max_p = 10000, ts_ms = 0;
    std::string node_id;
    if (!read_uint64(doc, "v", v, error) || v != 1) { return false; }
    if (!read_string(doc, "node_id", node_id, error) || node_id != topic_node) {
        if (error.empty()) error = "status node_id 与 Topic 不一致";
        return false;
    }
    if (!read_uint64(doc, "epoch", epoch, error) || epoch < 1) { return false; }
    if (!doc.contains("online") || !doc["online"].is_boolean()) { error = "缺少 online 布尔字段"; return false; }
    if (!read_uint64(doc, "period_ms", period_ms, error)) { return false; }
    if (doc.contains("buf_used") && !read_uint64(doc, "buf_used", buf_used, error)) { return false; }
    if (doc.contains("buf_capacity") && !read_uint64(doc, "buf_capacity", buf_cap, error)) { return false; }
    if (doc.contains("min_period_ms") && !read_uint64(doc, "min_period_ms", min_p, error)) { return false; }
    if (doc.contains("max_period_ms") && !read_uint64(doc, "max_period_ms", max_p, error)) { return false; }
    if (doc.contains("ts_ms") && !read_uint64(doc, "ts_ms", ts_ms, error)) { return false; }

    out.version = static_cast<uint32_t>(v);
    out.node_id = std::move(node_id);
    out.epoch = epoch;
    out.online = doc["online"].get<bool>();
    out.period_ms = static_cast<uint32_t>(period_ms);
    out.buf_used = static_cast<uint32_t>(buf_used);
    out.buf_capacity = static_cast<uint32_t>(buf_cap);
    out.min_period_ms = static_cast<uint32_t>(min_p);
    out.max_period_ms = static_cast<uint32_t>(max_p);
    out.ts_ms = ts_ms;
    return true;
}

bool decode_cbor_control_ack(const std::string& topic, const uint8_t* data, std::size_t len,
                             CborControlAckFrame& out, std::string& error)
{
    std::string topic_node, kind;
    if (!parse_southbound_topic(topic, topic_node, kind) || kind != "control/ack") {
        error = "控制 ACK Topic 非法：" + topic;
        return false;
    }
    nlohmann::json doc;
    if (!parse_cbor_object(data, len, doc, error)) { return false; }

    uint64_t v = 0, eff = 0, ack_at = 0;
    std::string cmd_id, node_id, status, reason;
    if (!read_uint64(doc, "v", v, error) || v != 1) { return false; }
    if (!read_string(doc, "cmd_id", cmd_id, error) || cmd_id.empty() || cmd_id.size() > 64) {
        if (error.empty()) error = "cmd_id 非法";
        return false;
    }
    if (!read_string(doc, "node_id", node_id, error) || node_id != topic_node) {
        if (error.empty()) error = "ACK node_id 与 Topic 不一致";
        return false;
    }
    if (!read_string(doc, "status", status, error)) { return false; }
    if (status != "applied" && status != "clamped" && status != "rejected" && status != "duplicate_ignored") {
        error = "未知 ACK status：" + status;
        return false;
    }
    if (!read_uint64(doc, "effective_period_ms", eff, error)) { return false; }
    if (doc.contains("reason")) {
        if (!doc["reason"].is_string()) { error = "reason 必须为字符串"; return false; }
        reason = doc["reason"].get<std::string>();
    }
    if (doc.contains("ack_at_ms") && !read_uint64(doc, "ack_at_ms", ack_at, error)) { return false; }

    out.version = static_cast<uint32_t>(v);
    out.cmd_id = std::move(cmd_id);
    out.node_id = std::move(node_id);
    out.status = std::move(status);
    out.effective_period_ms = static_cast<uint32_t>(eff);
    out.reason = std::move(reason);
    out.ack_at_ms = ack_at;
    return true;
}

std::vector<uint8_t> encode_cbor_control_cmd(const CborControlCmd& cmd)
{
    nlohmann::json doc = {
        {"v", cmd.version},
        {"cmd_id", cmd.cmd_id},
        {"node_id", cmd.node_id},
        {"target_period_ms", cmd.target_period_ms},
        {"level", cmd.level},
        {"mode", cmd.mode},
        {"ttl_ms", cmd.ttl_ms},
        {"issued_at_ms", cmd.issued_at_ms}
    };
    return nlohmann::json::to_cbor(doc);
}

std::vector<uint8_t> encode_cbor_telemetry(const CborTelemetryFrame& frame)
{
    nlohmann::json pts = nlohmann::json::array();
    for (const auto& pt : frame.points) {
        pts.push_back({{"id", pt.id}, {"val", pt.value}, {"q", pt.quality_code}});
    }
    nlohmann::json doc = {
        {"v", frame.version},
        {"node_id", frame.node_id},
        {"epoch", frame.epoch},
        {"seq", frame.seq},
        {"ts_ms", frame.ts_ms},
        {"period_ms", frame.period_ms},
        {"buf_used", frame.buf_used},
        {"points", std::move(pts)}
    };
    return nlohmann::json::to_cbor(doc);
}

std::vector<uint8_t> encode_cbor_control_ack(const CborControlAckFrame& ack)
{
    nlohmann::json doc = {
        {"v", ack.version},
        {"cmd_id", ack.cmd_id},
        {"node_id", ack.node_id},
        {"status", ack.status},
        {"effective_period_ms", ack.effective_period_ms},
        {"reason", ack.reason},
        {"ack_at_ms", ack.ack_at_ms}
    };
    return nlohmann::json::to_cbor(doc);
}

std::vector<Sample> telemetry_frame_to_samples(const CborTelemetryFrame& frame,
                                               std::atomic<uint64_t>& global_sequence,
                                               const std::string& utc_now,
                                               std::chrono::steady_clock::time_point steady_now)
{
    std::vector<Sample> out;
    out.reserve(frame.points.size());
    for (const auto& pt : frame.points) {
        Sample s;
        s.device_id = frame.node_id;
        s.point_id = pt.id;
        s.data_type = "float32";
        s.sequence = global_sequence.fetch_add(1) + 1;
        s.sampled_at = utc_now;
        s.quality = quality_code_to_string(pt.quality_code);
        if (pt.quality_code == 0) {
            s.value = pt.value;
        }
        s.device_state = "online";
        s.sampled_steady = steady_now;
        s.communication_ok = true;
        s.protocol_source = "mqtt_cbor";
        s.node_epoch = frame.epoch;
        s.node_seq = frame.seq;
        s.sampling_period_ms = frame.period_ms;
        s.buf_used = frame.buf_used;
        out.push_back(std::move(s));
    }
    return out;
}

} // namespace gateway
