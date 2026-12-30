#pragma once

#include <stddef.h>
#include <stdint.h>
#include "esp_err.h"

typedef void (*mqtt_control_cb_t)(const uint8_t *cbor_payload, size_t len);

esp_err_t mqtt_edge_start(const char *broker_uri, const char *node_id, mqtt_control_cb_t on_control);
esp_err_t mqtt_edge_publish_frame(uint8_t frame_type, const uint8_t *cbor, size_t len);
void mqtt_edge_try_drain_offline(void);
