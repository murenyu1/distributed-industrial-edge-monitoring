#pragma once

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define ESP32_UART_SOF             0x7Eu
#define ESP32_UART_EOF             0x7Fu
#define ESP32_UART_MAX_PAYLOAD     512u

#define ESP32_FRAME_TELEMETRY      0x01u
#define ESP32_FRAME_STATUS         0x02u
#define ESP32_FRAME_CONTROL_CMD    0x10u
#define ESP32_FRAME_CONTROL_ACK    0x11u

#define ESP32_OFFLINE_QUEUE_CAP    64u

typedef struct {
    uint8_t state;
    uint8_t frame_type;
    uint16_t expected_len;
    uint16_t received;
    uint8_t xor_acc;
    uint8_t payload[ESP32_UART_MAX_PAYLOAD];
    uint32_t frames_ok;
    uint32_t xor_errors;
    uint32_t framing_errors;
} esp32_frame_parser_t;

typedef struct {
    uint8_t frame_type;
    uint16_t len;
    uint8_t payload[ESP32_UART_MAX_PAYLOAD];
} esp32_queued_frame_t;

typedef struct {
    esp32_queued_frame_t slots[ESP32_OFFLINE_QUEUE_CAP];
    size_t capacity;
    size_t head;
    size_t tail;
    size_t count;
    uint32_t dropped_oldest;
    uint32_t total_enqueued;
    uint32_t total_replayed;
} esp32_offline_queue_t;

typedef bool (*esp32_publish_fn_t)(const char *topic, const uint8_t *data, size_t len, void *ctx);

void esp32_frame_parser_init(esp32_frame_parser_t *p);
bool esp32_frame_parser_feed(esp32_frame_parser_t *p, uint8_t b);
size_t esp32_frame_v2_encode(uint8_t frame_type, const uint8_t *payload, size_t len,
                             uint8_t *out, size_t out_cap);

bool esp32_topic_for_frame(const char *node_id, uint8_t frame_type, char *out, size_t out_cap);
bool esp32_control_topic(const char *node_id, char *out, size_t out_cap);

void esp32_offline_queue_init(esp32_offline_queue_t *q, size_t capacity);
bool esp32_offline_queue_push(esp32_offline_queue_t *q, uint8_t frame_type,
                              const uint8_t *payload, size_t len);
const esp32_queued_frame_t *esp32_offline_queue_peek(const esp32_offline_queue_t *q);
void esp32_offline_queue_pop(esp32_offline_queue_t *q);

/* Drains queued offline frames in FIFO order via publish_fn. Stops immediately on publish failure.
 * Returns number of frames successfully replayed. */
size_t esp32_offline_queue_drain(esp32_offline_queue_t *q, const char *node_id,
                                 esp32_publish_fn_t publish_fn, void *ctx);

#ifdef __cplusplus
}
#endif
