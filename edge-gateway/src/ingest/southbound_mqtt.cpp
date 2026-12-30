#include "gateway/southbound.h"

#include <MQTTClient.h>
#include <QUuid>
#include <algorithm>
#include <chrono>
#include <cstring>
#include <iostream>

namespace gateway {

struct SouthboundMqttClient::Impl {
    SouthboundMqttConfig config;
    SouthboundStats& stats;
    TelemetryCallback on_telemetry;
    StatusCallback on_status;
    AckCallback on_ack;

    std::mutex client_mutex;
    MQTTClient client = nullptr;

    Impl(const SouthboundMqttConfig& cfg, SouthboundStats& st,
         TelemetryCallback tel_cb, StatusCallback st_cb, AckCallback ack_cb)
        : config(cfg), stats(st), on_telemetry(std::move(tel_cb)),
          on_status(std::move(st_cb)), on_ack(std::move(ack_cb)) {}

    ~Impl()
    {
        std::lock_guard<std::mutex> lock(client_mutex);
        stats.connected.store(false);
        if (client) {
            MQTTClient_disconnect(client, 200);
            MQTTClient_destroy(&client);
            client = nullptr;
        }
    }

    static void on_connection_lost(void* context, char*)
    {
        auto* self = static_cast<Impl*>(context);
        self->stats.connected.store(false);
    }

    static int on_message_arrived(void* context, char* topic_name, int topic_len,
                                  MQTTClient_message* message)
    {
        auto* self = static_cast<Impl*>(context);
        std::string topic;
        if (topic_name) {
            topic = (topic_len > 0) ? std::string(topic_name, static_cast<std::size_t>(topic_len))
                                    : std::string(topic_name);
        }
        const auto* payload = message ? static_cast<const uint8_t*>(message->payload) : nullptr;
        const std::size_t len = (message && message->payloadlen > 0)
            ? static_cast<std::size_t>(message->payloadlen) : 0;

        std::string node_id, kind, err;
        if (!parse_southbound_topic(topic, node_id, kind)) {
            ++self->stats.invalid_frames;
        } else if (kind == "telemetry/cbor") {
            CborTelemetryFrame frame;
            if (decode_cbor_telemetry(topic, payload, len, frame, err)) {
                ++self->stats.frames_received;
                if (self->on_telemetry) { self->on_telemetry(frame); }
            } else {
                ++self->stats.invalid_frames;
            }
        } else if (kind == "status") {
            CborStatusFrame frame;
            if (decode_cbor_status(topic, payload, len, frame, err)) {
                ++self->stats.status_received;
                if (self->on_status) { self->on_status(frame); }
            } else {
                ++self->stats.invalid_frames;
            }
        } else if (kind == "control/ack") {
            CborControlAckFrame frame;
            if (decode_cbor_control_ack(topic, payload, len, frame, err)) {
                ++self->stats.acks_received;
                if (self->on_ack) { self->on_ack(frame); }
            } else {
                ++self->stats.invalid_frames;
            }
        }

        if (message) { MQTTClient_freeMessage(&message); }
        if (topic_name) { MQTTClient_free(topic_name); }
        return 1;
    }

    static void on_delivery_complete(void*, MQTTClient_deliveryToken) {}
};

SouthboundMqttClient::SouthboundMqttClient(const SouthboundMqttConfig& config, SouthboundStats& stats,
                                           TelemetryCallback on_telemetry, StatusCallback on_status,
                                           AckCallback on_ack)
    : impl_(new Impl(config, stats, std::move(on_telemetry), std::move(on_status), std::move(on_ack))) {}

SouthboundMqttClient::~SouthboundMqttClient()
{
    delete impl_;
}

void SouthboundMqttClient::run(StopSignal& stop)
{
    const std::string uri = "tcp://" + impl_->config.host + ':' + std::to_string(impl_->config.port);
    const std::string cid = impl_->config.client_id + "-" + QUuid::createUuid().toString(QUuid::Id128).toStdString().substr(0, 8);

    {
        std::lock_guard<std::mutex> lock(impl_->client_mutex);
        if (MQTTClient_create(&impl_->client, uri.c_str(), cid.c_str(),
                              MQTTCLIENT_PERSISTENCE_NONE, nullptr) != MQTTCLIENT_SUCCESS) {
            return;
        }
        if (MQTTClient_setCallbacks(impl_->client, impl_, Impl::on_connection_lost,
                                    Impl::on_message_arrived, Impl::on_delivery_complete) != MQTTCLIENT_SUCCESS) {
            MQTTClient_destroy(&impl_->client);
            impl_->client = nullptr;
            return;
        }
    }

    unsigned failures = 0;
    while (!stop.requested()) {
        bool connected = false;
        {
            std::lock_guard<std::mutex> lock(impl_->client_mutex);
            connected = impl_->client && MQTTClient_isConnected(impl_->client);
        }
        if (!connected) {
            impl_->stats.connected.store(false);
            MQTTClient_connectOptions opts = MQTTClient_connectOptions_initializer;
            opts.connectTimeout = 1;
            opts.keepAliveInterval = 5;
            opts.cleansession = 1;
            opts.reliable = 1;

            int rc = MQTTCLIENT_FAILURE;
            {
                std::lock_guard<std::mutex> lock(impl_->client_mutex);
                if (impl_->client) {
                    rc = MQTTClient_connect(impl_->client, &opts);
                    if (rc == MQTTCLIENT_SUCCESS) {
                        const char* topics[3] = {
                            "edge/nodes/+/telemetry/cbor",
                            "edge/nodes/+/status",
                            "edge/nodes/+/control/ack"
                        };
                        int qos[3] = {1, 1, 1};
                        rc = MQTTClient_subscribeMany(impl_->client, 3, const_cast<char**>(topics), qos);
                        if (rc != MQTTCLIENT_SUCCESS) {
                            MQTTClient_disconnect(impl_->client, 100);
                        }
                    }
                }
            }
            if (rc != MQTTCLIENT_SUCCESS) {
                failures = std::min(failures + 1, 4U);
                stop.wait_for(std::chrono::milliseconds(retry_delay_ms(failures)));
                continue;
            }
            failures = 0;
            impl_->stats.connected.store(true);
        }
        stop.wait_for(std::chrono::milliseconds(100));
    }

    std::lock_guard<std::mutex> lock(impl_->client_mutex);
    impl_->stats.connected.store(false);
    if (impl_->client) {
        MQTTClient_disconnect(impl_->client, 200);
        MQTTClient_destroy(&impl_->client);
        impl_->client = nullptr;
    }
}

bool SouthboundMqttClient::publish_control_cmd(const CborControlCmd& cmd)
{
    const auto bytes = encode_cbor_control_cmd(cmd);
    const std::string topic = "edge/nodes/" + cmd.node_id + "/control/sampling";

    std::lock_guard<std::mutex> lock(impl_->client_mutex);
    if (!impl_->client || !MQTTClient_isConnected(impl_->client)) {
        ++impl_->stats.control_publish_errors;
        return false;
    }

    MQTTClient_message msg = MQTTClient_message_initializer;
    msg.payload = const_cast<uint8_t*>(bytes.data());
    msg.payloadlen = static_cast<int>(bytes.size());
    msg.qos = 1;
    msg.retained = 0;
    MQTTClient_deliveryToken token = 0;
    const int rc = MQTTClient_publishMessage(impl_->client, topic.c_str(), &msg, &token);
    if (rc != MQTTCLIENT_SUCCESS) {
        ++impl_->stats.control_publish_errors;
        return false;
    }
    ++impl_->stats.control_published;
    return true;
}

} // namespace gateway
