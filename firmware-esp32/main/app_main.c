#include <stdio.h>
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "esp_log.h"
#include "sdkconfig.h"

#include "wifi_sta.h"
#include "mqtt_edge.h"
#include "bridge_rx.h"

#define BRIDGE_UART     UART_NUM_1
#define BRIDGE_RX_GPIO  16
#define BRIDGE_TX_GPIO  17
#define BRIDGE_BAUD     115200

static const char *TAG = "app";

static void on_stm32_frame(uint8_t frame_type, const uint8_t *cbor, size_t len)
{
    esp_err_t err = mqtt_edge_publish_frame(frame_type, cbor, len);
    if (err != ESP_OK) {
        ESP_LOGW(TAG, "Frame type=0x%02x failed publish/stage (%d)", frame_type, err);
    }
}

static void on_edge_control(const uint8_t *cbor, size_t len)
{
    esp_err_t err = bridge_tx_control_cmd(cbor, len);
    if (err != ESP_OK) {
        ESP_LOGW(TAG, "Failed forwarding sampling control command to STM32 (%d)", err);
    }
}

void app_main(void)
{
    ESP_LOGI(TAG, "Distributed Edge Gateway ESP32 node (%s) starting", CONFIG_EDGE_NODE_ID);

    ESP_ERROR_CHECK(wifi_sta_start_blocking(CONFIG_WIFI_SSID, CONFIG_WIFI_PASSWORD));
    ESP_ERROR_CHECK(mqtt_edge_start(CONFIG_EDGE_MQTT_URI, CONFIG_EDGE_NODE_ID, on_edge_control));
    ESP_ERROR_CHECK(bridge_rx_start(BRIDGE_UART, BRIDGE_RX_GPIO, BRIDGE_TX_GPIO,
                                    BRIDGE_BAUD, on_stm32_frame));

    while (1) {
        mqtt_edge_try_drain_offline();
        vTaskDelay(pdMS_TO_TICKS(1000));
    }
}
