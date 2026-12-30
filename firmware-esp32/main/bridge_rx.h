#pragma once

#include <stddef.h>
#include <stdint.h>
#include "esp_err.h"

typedef void (*bridge_frame_cb_t)(uint8_t frame_type, const uint8_t *cbor, size_t len);

esp_err_t bridge_rx_start(int uart_num, int rx_gpio, int tx_gpio, int baud,
                          bridge_frame_cb_t on_frame);

esp_err_t bridge_tx_control_cmd(const uint8_t *cbor, size_t len);
