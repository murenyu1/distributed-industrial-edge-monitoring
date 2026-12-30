#include "bridge_rx.h"
#include "edge_core.h"

#include <stdlib.h>
#include "driver/uart.h"
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "esp_log.h"

static const char *TAG = "bridge-rx";
static int s_uart_num = -1;

typedef struct {
    int uart;
    bridge_frame_cb_t cb;
    esp32_frame_parser_t parser;
} bridge_state_t;

static void bridge_task(void *arg)
{
    bridge_state_t *st = (bridge_state_t *)arg;
    esp32_frame_parser_init(&st->parser);

    while (1) {
        uint8_t b = 0;
        int n = uart_read_bytes(st->uart, &b, 1, pdMS_TO_TICKS(100));
        if (n <= 0) continue;
        if (esp32_frame_parser_feed(&st->parser, b)) {
            st->cb(st->parser.frame_type, st->parser.payload, st->parser.expected_len);
        }
    }
}

esp_err_t bridge_rx_start(int uart_num, int rx_gpio, int tx_gpio, int baud,
                          bridge_frame_cb_t on_frame)
{
    uart_config_t cfg = {
        .baud_rate = baud,
        .data_bits = UART_DATA_8_BITS,
        .parity = UART_PARITY_DISABLE,
        .stop_bits = UART_STOP_BITS_1,
        .flow_ctrl = UART_HW_FLOWCTRL_DISABLE,
    };
    ESP_ERROR_CHECK(uart_driver_install(uart_num, 1024, 1024, 0, NULL, 0));
    ESP_ERROR_CHECK(uart_param_config(uart_num, &cfg));
    ESP_ERROR_CHECK(uart_set_pin(uart_num, tx_gpio, rx_gpio, -1, -1));
    s_uart_num = uart_num;

    bridge_state_t *st = (bridge_state_t *)malloc(sizeof(*st));
    if (!st) return ESP_ERR_NO_MEM;
    st->uart = uart_num;
    st->cb = on_frame;
    xTaskCreate(bridge_task, "bridge-rx", 4096, st, 5, NULL);
    return ESP_OK;
}

esp_err_t bridge_tx_control_cmd(const uint8_t *cbor, size_t len)
{
    if (s_uart_num < 0 || !cbor || len == 0) return ESP_ERR_INVALID_STATE;
    uint8_t wire[ESP32_UART_MAX_PAYLOAD + 6u];
    size_t n = esp32_frame_v2_encode(ESP32_FRAME_CONTROL_CMD, cbor, len, wire, sizeof(wire));
    if (n == 0) return ESP_ERR_INVALID_SIZE;
    int written = uart_write_bytes(s_uart_num, (const char *)wire, n);
    if (written < 0) {
        ESP_LOGW(TAG, "Failed writing control frame to STM32 UART");
        return ESP_FAIL;
    }
    return ESP_OK;
}
