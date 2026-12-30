#include "edge_core.h"

#include <stdio.h>
#include <string.h>

enum {
    E_WAIT_SOF = 0,
    E_READ_TYPE,
    E_READ_LEN_L,
    E_READ_LEN_H,
    E_READ_PAYLOAD,
    E_READ_XOR,
    E_WAIT_EOF
};

void esp32_frame_parser_init(esp32_frame_parser_t *p)
{
    memset(p, 0, sizeof(*p));
    p->state = E_WAIT_SOF;
}

bool esp32_frame_parser_feed(esp32_frame_parser_t *p, uint8_t b)
{
    switch (p->state) {
        case E_WAIT_SOF:
            if (b == ESP32_UART_SOF) {
                p->state = E_READ_TYPE;
                p->xor_acc = 0;
                p->received = 0;
            }
            return false;
        case E_READ_TYPE:
            p->frame_type = b;
            p->xor_acc ^= b;
            p->state = E_READ_LEN_L;
            return false;
        case E_READ_LEN_L:
            p->expected_len = b;
            p->xor_acc ^= b;
            p->state = E_READ_LEN_H;
            return false;
        case E_READ_LEN_H:
            p->expected_len |= (uint16_t)((uint16_t)b << 8);
            p->xor_acc ^= b;
            if (p->expected_len == 0 || p->expected_len > ESP32_UART_MAX_PAYLOAD) {
                p->framing_errors++;
                p->state = E_WAIT_SOF;
            } else {
                p->state = E_READ_PAYLOAD;
            }
            return false;
        case E_READ_PAYLOAD:
            p->payload[p->received++] = b;
            p->xor_acc ^= b;
            if (p->received >= p->expected_len) {
                p->state = E_READ_XOR;
            }
            return false;
        case E_READ_XOR:
            if (b != p->xor_acc) {
                p->xor_errors++;
                p->state = E_WAIT_SOF;
            } else {
                p->state = E_WAIT_EOF;
            }
            return false;
        case E_WAIT_EOF:
            p->state = E_WAIT_SOF;
            if (b == ESP32_UART_EOF) {
                p->frames_ok++;
                return true;
            }
            p->framing_errors++;
            return false;
        default:
            p->state = E_WAIT_SOF;
            return false;
    }
}

size_t esp32_frame_v2_encode(uint8_t frame_type, const uint8_t *payload, size_t len,
                             uint8_t *out, size_t out_cap)
{
    if (!payload || len == 0 || len > ESP32_UART_MAX_PAYLOAD || out_cap < len + 6u) {
        return 0;
    }
    size_t m = 0;
    uint8_t x = 0;
    out[m++] = ESP32_UART_SOF;
    out[m++] = frame_type;                    x ^= frame_type;
    out[m++] = (uint8_t)(len & 0xFFu);        x ^= (uint8_t)(len & 0xFFu);
    out[m++] = (uint8_t)((len >> 8) & 0xFFu); x ^= (uint8_t)((len >> 8) & 0xFFu);
    for (size_t i = 0; i < len; ++i) {
        out[m++] = payload[i];
        x ^= payload[i];
    }
    out[m++] = x;
    out[m++] = ESP32_UART_EOF;
    return m;
}

bool esp32_topic_for_frame(const char *node_id, uint8_t frame_type, char *out, size_t out_cap)
{
    if (!node_id || node_id[0] == '\0' || !out || out_cap == 0) return false;
    const char *suffix = NULL;
    if (frame_type == ESP32_FRAME_TELEMETRY) suffix = "telemetry/cbor";
    else if (frame_type == ESP32_FRAME_STATUS) suffix = "status";
    else if (frame_type == ESP32_FRAME_CONTROL_ACK) suffix = "control/ack";
    else return false;

    int n = snprintf(out, out_cap, "edge/nodes/%s/%s", node_id, suffix);
    return n > 0 && (size_t)n < out_cap;
}

bool esp32_control_topic(const char *node_id, char *out, size_t out_cap)
{
    if (!node_id || node_id[0] == '\0' || !out || out_cap == 0) return false;
    int n = snprintf(out, out_cap, "edge/nodes/%s/control/sampling", node_id);
    return n > 0 && (size_t)n < out_cap;
}

void esp32_offline_queue_init(esp32_offline_queue_t *q, size_t capacity)
{
    memset(q, 0, sizeof(*q));
    if (capacity == 0 || capacity > ESP32_OFFLINE_QUEUE_CAP) {
        capacity = ESP32_OFFLINE_QUEUE_CAP;
    }
    q->capacity = capacity;
}

bool esp32_offline_queue_push(esp32_offline_queue_t *q, uint8_t frame_type,
                              const uint8_t *payload, size_t len)
{
    if (!q || !payload || len == 0 || len > ESP32_UART_MAX_PAYLOAD || q->capacity == 0) {
        return false;
    }
    if (q->count >= q->capacity) {
        q->head = (q->head + 1u) % q->capacity;
        q->count--;
        q->dropped_oldest++;
    }
    esp32_queued_frame_t *slot = &q->slots[q->tail];
    slot->frame_type = frame_type;
    slot->len = (uint16_t)len;
    memcpy(slot->payload, payload, len);
    q->tail = (q->tail + 1u) % q->capacity;
    q->count++;
    q->total_enqueued++;
    return true;
}

const esp32_queued_frame_t *esp32_offline_queue_peek(const esp32_offline_queue_t *q)
{
    if (!q || q->count == 0) return NULL;
    return &q->slots[q->head];
}

void esp32_offline_queue_pop(esp32_offline_queue_t *q)
{
    if (!q || q->count == 0) return;
    q->head = (q->head + 1u) % q->capacity;
    q->count--;
}

size_t esp32_offline_queue_drain(esp32_offline_queue_t *q, const char *node_id,
                                 esp32_publish_fn_t publish_fn, void *ctx)
{
    if (!q || !node_id || !publish_fn) return 0;
    size_t sent = 0;
    char topic[128];
    while (q->count > 0) {
        const esp32_queued_frame_t *item = esp32_offline_queue_peek(q);
        if (!item) break;
        if (!esp32_topic_for_frame(node_id, item->frame_type, topic, sizeof(topic))) {
            esp32_offline_queue_pop(q);
            continue;
        }
        if (!publish_fn(topic, item->payload, item->len, ctx)) {
            break;
        }
        esp32_offline_queue_pop(q);
        q->total_replayed++;
        sent++;
    }
    return sent;
}
