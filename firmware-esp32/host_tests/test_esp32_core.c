#include "edge_core.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static void check(int cond, const char *msg)
{
    if (!cond) {
        fprintf(stderr, "FAIL: %s\n", msg);
        exit(1);
    }
}

typedef struct {
    int fail_after;
    int count;
    char last_topic[128];
    uint8_t received_first_byte[16];
} mock_pub_ctx_t;

static bool mock_publish(const char *topic, const uint8_t *data, size_t len, void *ctx)
{
    mock_pub_ctx_t *m = (mock_pub_ctx_t *)ctx;
    if (m->fail_after >= 0 && m->count >= m->fail_after) {
        return false;
    }
    strncpy(m->last_topic, topic, sizeof(m->last_topic) - 1u);
    if (m->count < 16 && len > 0) {
        m->received_first_byte[m->count] = data[0];
    }
    m->count++;
    return true;
}

int main(void)
{
    /* 1. Topic routing */
    char topic[128];
    check(esp32_topic_for_frame("stm32_motor_01", ESP32_FRAME_TELEMETRY, topic, sizeof(topic))
          && strcmp(topic, "edge/nodes/stm32_motor_01/telemetry/cbor") == 0,
          "Telemetry topic routing wrong");
    check(esp32_topic_for_frame("stm32_motor_01", ESP32_FRAME_CONTROL_ACK, topic, sizeof(topic))
          && strcmp(topic, "edge/nodes/stm32_motor_01/control/ack") == 0,
          "ACK topic routing wrong");
    check(esp32_control_topic("stm32_motor_01", topic, sizeof(topic))
          && strcmp(topic, "edge/nodes/stm32_motor_01/control/sampling") == 0,
          "Control topic wrong");

    /* 2. UART v2 frame encode/parse + bad XOR recovery */
    const uint8_t p1[] = {0xA1, 0x01, 0x02};
    const uint8_t p2[] = {0xA1, 0x09, 0x0A};
    uint8_t w1[32], w2[32], bad[32];
    size_t l1 = esp32_frame_v2_encode(ESP32_FRAME_TELEMETRY, p1, sizeof(p1), w1, sizeof(w1));
    size_t lbad = esp32_frame_v2_encode(ESP32_FRAME_TELEMETRY, p1, sizeof(p1), bad, sizeof(bad));
    size_t l2 = esp32_frame_v2_encode(ESP32_FRAME_CONTROL_ACK, p2, sizeof(p2), w2, sizeof(w2));
    check(l1 > 0 && lbad > 0 && l2 > 0, "Frame encode failed");
    bad[4] ^= 0xAAu; /* corrupt payload */

    esp32_frame_parser_t parser;
    esp32_frame_parser_init(&parser);
    int ok_frames = 0;
    for (size_t i = 0; i < l1; ++i) if (esp32_frame_parser_feed(&parser, w1[i])) ok_frames++;
    for (size_t i = 0; i < lbad; ++i) if (esp32_frame_parser_feed(&parser, bad[i])) ok_frames++;
    for (size_t i = 0; i < l2; ++i) if (esp32_frame_parser_feed(&parser, w2[i])) {
        ok_frames++;
        check(parser.frame_type == ESP32_FRAME_CONTROL_ACK, "Second frame type mismatch");
        check(memcmp(parser.payload, p2, sizeof(p2)) == 0, "Second frame payload mismatch");
    }
    check(ok_frames == 2 && parser.xor_errors == 1, "Parser did not recover after XOR error");

    /* 3. Bounded offline ring queue FIFO + oldest eviction + partial/full replay */
    esp32_offline_queue_t q;
    esp32_offline_queue_init(&q, 3u);
    for (uint8_t i = 1; i <= 5; ++i) {
        uint8_t payload[2] = {i, 0xEE};
        check(esp32_offline_queue_push(&q, ESP32_FRAME_TELEMETRY, payload, sizeof(payload)), "Queue push failed");
    }
    check(q.count == 3u && q.dropped_oldest == 2u, "Bounded ring eviction count wrong");

    /* Partial drain (simulate broker drops again after 1 message) */
    mock_pub_ctx_t pub = { .fail_after = 1, .count = 0 };
    size_t replayed1 = esp32_offline_queue_drain(&q, "stm32_motor_01", mock_publish, &pub);
    check(replayed1 == 1u && q.count == 2u && pub.received_first_byte[0] == 3u, "Partial drain FIFO order wrong");

    /* Full drain of remaining 2 frames */
    pub.fail_after = -1;
    size_t replayed2 = esp32_offline_queue_drain(&q, "stm32_motor_01", mock_publish, &pub);
    check(replayed2 == 2u && q.count == 0u && q.total_replayed == 3u, "Full drain failed");
    check(pub.received_first_byte[1] == 4u && pub.received_first_byte[2] == 5u, "Remaining FIFO order wrong");

    printf("test_esp32_core ALL PASSED (Topic routing, UART v2 parser/recovery, bounded offline queue FIFO & replay)\n");
    return 0;
}
