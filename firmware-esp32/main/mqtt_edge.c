#include "mqtt_edge.h"
#include "edge_core.h"

#include <string.h>
#include "freertos/FreeRTOS.h"
#include "freertos/semphr.h"
#include "esp_log.h"
#include "mqtt_client.h"

static const char *TAG = "edge-mqtt";
static esp_mqtt_client_handle_t s_client;
static volatile bool s_connected;
static char s_node_id[64];
static char s_ctrl_topic[128];
static mqtt_control_cb_t s_on_control;
static esp32_offline_queue_t s_offline_q;
static SemaphoreHandle_t s_q_lock;

static bool raw_publish(const char *topic, const uint8_t *data, size_t len, void *ctx)
{
    (void)ctx;
    if (!s_connected || !s_client) return false;
    int msg_id = esp_mqtt_client_publish(s_client, topic, (const char *)data, (int)len, 1, 0);
    return msg_id >= 0;
}

static void mqtt_event(void *args, esp_event_base_t base, int32_t id, void *data)
{
    (void)args;
    (void)base;
    esp_mqtt_event_handle_t evt = (esp_mqtt_event_handle_t)data;
    switch ((esp_mqtt_event_id_t)id) {
        case MQTT_EVENT_CONNECTED:
            s_connected = true;
            ESP_LOGI(TAG, "Connected to local edge Broker; subscribing %s", s_ctrl_topic);
            esp_mqtt_client_subscribe(s_client, s_ctrl_topic, 1);
            mqtt_edge_try_drain_offline();
            break;
        case MQTT_EVENT_DISCONNECTED:
            s_connected = false;
            ESP_LOGW(TAG, "Disconnected from local edge Broker; staging frames offline");
            break;
        case MQTT_EVENT_DATA:
            if (s_on_control && evt->topic_len == (int)strlen(s_ctrl_topic)
                && memcmp(evt->topic, s_ctrl_topic, (size_t)evt->topic_len) == 0
                && evt->data_len > 0) {
                s_on_control((const uint8_t *)evt->data, (size_t)evt->data_len);
            }
            break;
        default:
            break;
    }
}

esp_err_t mqtt_edge_start(const char *broker_uri, const char *node_id, mqtt_control_cb_t on_control)
{
    strncpy(s_node_id, node_id ? node_id : "stm32_motor_01", sizeof(s_node_id) - 1u);
    esp32_control_topic(s_node_id, s_ctrl_topic, sizeof(s_ctrl_topic));
    s_on_control = on_control;
    esp32_offline_queue_init(&s_offline_q, ESP32_OFFLINE_QUEUE_CAP);
    s_q_lock = xSemaphoreCreateMutex();

    esp_mqtt_client_config_t cfg = {
        .broker.address.uri = broker_uri,
    };
    s_client = esp_mqtt_client_init(&cfg);
    if (!s_client) return ESP_FAIL;
    esp_mqtt_client_register_event(s_client, ESP_EVENT_ANY_ID, mqtt_event, NULL);
    return esp_mqtt_client_start(s_client);
}

void mqtt_edge_try_drain_offline(void)
{
    if (!s_connected || !s_q_lock) return;
    if (xSemaphoreTake(s_q_lock, pdMS_TO_TICKS(100)) == pdTRUE) {
        size_t replayed = esp32_offline_queue_drain(&s_offline_q, s_node_id, raw_publish, NULL);
        if (replayed > 0) {
            ESP_LOGI(TAG, "Replayed %u buffered frames to edge Broker", (unsigned)replayed);
        }
        xSemaphoreGive(s_q_lock);
    }
}

esp_err_t mqtt_edge_publish_frame(uint8_t frame_type, const uint8_t *cbor, size_t len)
{
    if (!s_q_lock) return ESP_ERR_INVALID_STATE;
    if (xSemaphoreTake(s_q_lock, pdMS_TO_TICKS(100)) != pdTRUE) return ESP_ERR_TIMEOUT;

    char topic[128];
    if (!esp32_topic_for_frame(s_node_id, frame_type, topic, sizeof(topic))) {
        xSemaphoreGive(s_q_lock);
        return ESP_ERR_INVALID_ARG;
    }

    esp_err_t res = ESP_OK;
    if (s_connected) {
        esp32_offline_queue_drain(&s_offline_q, s_node_id, raw_publish, NULL);
        if (s_offline_q.count == 0 && raw_publish(topic, cbor, len, NULL)) {
            xSemaphoreGive(s_q_lock);
            return ESP_OK;
        }
    }
    if (!esp32_offline_queue_push(&s_offline_q, frame_type, cbor, len)) {
        res = ESP_FAIL;
    }
    xSemaphoreGive(s_q_lock);
    return res;
}
