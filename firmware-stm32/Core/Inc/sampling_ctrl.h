#pragma once

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define STM32_UART_SOF             0x7Eu
#define STM32_UART_EOF             0x7Fu
#define STM32_UART_MAX_PAYLOAD     512u

#define STM32_FRAME_TELEMETRY      0x01u
#define STM32_FRAME_STATUS         0x02u
#define STM32_FRAME_CONTROL_CMD    0x10u
#define STM32_FRAME_CONTROL_ACK    0x11u

#define STM32_MIN_PERIOD_MS        200u
#define STM32_MAX_PERIOD_MS        10000u
#define STM32_DEFAULT_PERIOD_MS    2000u

typedef enum {
    STM32_ACK_APPLIED = 0,
    STM32_ACK_REJECTED = 1,
    STM32_ACK_DUPLICATE_IGNORED = 2,
} stm32_ack_status_t;

typedef struct {
    char node_id[64];
    uint32_t epoch;
    uint32_t seq;
    uint32_t min_period_ms;
    uint32_t max_period_ms;
    volatile uint32_t current_period_ms;
    char last_cmd_id[64];
    uint32_t applied_count;
    uint32_t rejected_count;
    uint32_t duplicate_count;
} stm32_sampling_ctrl_t;

typedef struct {
    uint8_t state;
    uint8_t frame_type;
    uint16_t expected_len;
    uint16_t received;
    uint8_t xor_acc;
    uint8_t payload[STM32_UART_MAX_PAYLOAD];
    uint32_t xor_errors;
    uint32_t framing_errors;
} stm32_frame_parser_t;

typedef struct {
    char cmd_id[64];
    uint32_t target_period_ms;
    uint32_t ttl_ms;
} stm32_control_cmd_t;

void stm32_sampling_ctrl_init(stm32_sampling_ctrl_t *ctrl, const char *node_id,
                              uint32_t epoch, uint32_t initial_period_ms);

void stm32_frame_parser_init(stm32_frame_parser_t *parser);

/* Feeds 1 byte into UART v2 frame parser. Returns true when a complete verified frame is ready in parser->payload. */
bool stm32_frame_parser_feed(stm32_frame_parser_t *parser, uint8_t byte);

/* Encodes a payload into UART v2 frame: [0x7E][TYPE][LEN_L][LEN_H][PAYLOAD][XOR][0x7F]. Returns total bytes or 0 on error. */
size_t stm32_frame_v2_encode(uint8_t frame_type, const uint8_t *payload, size_t len,
                             uint8_t *out, size_t out_cap);

/* Parses minimal CBOR control command map extracting cmd_id and target_period_ms. */
bool stm32_cbor_parse_control_cmd(const uint8_t *cbor, size_t len, stm32_control_cmd_t *out);

/* Applies sampling command with hardware hard-bounds protection and cmd_id idempotency. */
stm32_ack_status_t stm32_sampling_apply_cmd(stm32_sampling_ctrl_t *ctrl,
                                            const stm32_control_cmd_t *cmd,
                                            const char **out_reason);

/* Encodes control ACK as RFC 8949 CBOR map matching protocols/cbor_schema.md. */
size_t stm32_cbor_encode_control_ack(uint8_t *out, size_t cap,
                                     const stm32_sampling_ctrl_t *ctrl,
                                     const char *cmd_id,
                                     stm32_ack_status_t status,
                                     const char *reason,
                                     uint32_t ack_at_ms);

#ifdef __cplusplus
}
#endif
