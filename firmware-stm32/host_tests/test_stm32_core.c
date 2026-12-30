#include "crc16.h"
#include "cbor_encode.h"
#include "sampling_ctrl.h"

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

int main(void)
{
    /* 1. CRC-16-Modbus */
    const uint8_t req[] = {0x01, 0x03, 0x00, 0x00, 0x00, 0x02};
    check(crc16_modbus(req, sizeof(req)) == 0x0BC4u, "CRC16 vector mismatch");

    /* 2. UART v2 frame encode & streaming parse + XOR error recovery */
    const uint8_t sample_payload[] = {0xA1, 0x61, 'v', 0x01};
    uint8_t wire[64];
    size_t wire_len = stm32_frame_v2_encode(STM32_FRAME_TELEMETRY, sample_payload, sizeof(sample_payload), wire, sizeof(wire));
    check(wire_len == sizeof(sample_payload) + 6u, "UART v2 encoded length mismatch");

    stm32_frame_parser_t parser;
    stm32_frame_parser_init(&parser);
    int got_frame = 0;
    for (size_t i = 0; i < wire_len; ++i) {
        if (stm32_frame_parser_feed(&parser, wire[i])) {
            got_frame = 1;
            check(parser.frame_type == STM32_FRAME_TELEMETRY, "Frame type mismatch");
            check(parser.expected_len == sizeof(sample_payload), "Decoded length mismatch");
            check(memcmp(parser.payload, sample_payload, sizeof(sample_payload)) == 0, "Decoded payload mismatch");
        }
    }
    check(got_frame == 1 && parser.xor_errors == 0, "Valid UART v2 frame not parsed");

    /* Corrupt 1 payload byte -> must trigger XOR error */
    wire[4] ^= 0xFFu;
    got_frame = 0;
    for (size_t i = 0; i < wire_len; ++i) {
        if (stm32_frame_parser_feed(&parser, wire[i])) got_frame = 1;
    }
    check(got_frame == 0 && parser.xor_errors == 1, "Corrupted UART frame not rejected");

    /* 3. CBOR control command parse + hard bounds + cmd_id idempotency + ACK encode */
    /* CBOR map(2): "cmd_id": "cmd-000007", "target_period_ms": 500 */
    const uint8_t cbor_ok[] = {
        0xA2,
        0x66, 'c','m','d','_','i','d',
        0x6A, 'c','m','d','-','0','0','0','0','0','7',
        0x70, 't','a','r','g','e','t','_','p','e','r','i','o','d','_','m','s',
        0x19, 0x01, 0xF4 /* 500 */
    };
    stm32_control_cmd_t cmd;
    check(stm32_cbor_parse_control_cmd(cbor_ok, sizeof(cbor_ok), &cmd), "Failed to parse valid CBOR control cmd");
    check(strcmp(cmd.cmd_id, "cmd-000007") == 0 && cmd.target_period_ms == 500u, "Parsed control cmd values wrong");

    stm32_sampling_ctrl_t ctrl;
    stm32_sampling_ctrl_init(&ctrl, "stm32_motor_01", 2u, 2000u);
    const char *reason = "";
    check(stm32_sampling_apply_cmd(&ctrl, &cmd, &reason) == STM32_ACK_APPLIED, "Valid 500ms cmd not applied");
    check(ctrl.current_period_ms == 500u, "Effective period not updated to 500ms");

    /* Duplicate cmd_id -> duplicate_ignored */
    check(stm32_sampling_apply_cmd(&ctrl, &cmd, &reason) == STM32_ACK_DUPLICATE_IGNORED, "Duplicate cmd_id not ignored");

    /* Out-of-bounds 50ms -> rejected, effective stays 500ms */
    stm32_control_cmd_t cmd_oob = {"cmd-000008", 50u, 5000u};
    check(stm32_sampling_apply_cmd(&ctrl, &cmd_oob, &reason) == STM32_ACK_REJECTED, "Out-of-bounds 50ms not rejected");
    check(ctrl.current_period_ms == 500u && strcmp(reason, "out_of_hardware_bounds") == 0, "Period modified on OOB reject");

    /* Encode ACK CBOR */
    uint8_t ack_buf[256];
    size_t ack_len = stm32_cbor_encode_control_ack(ack_buf, sizeof(ack_buf), &ctrl, "cmd-000008", STM32_ACK_REJECTED, reason, 12345u);
    check(ack_len > 20u && ack_buf[0] == 0xA7u, "ACK CBOR encoding failed");

    printf("test_stm32_core ALL PASSED (CRC16, UART v2, CBOR control, hard bounds, cmd_id idempotency, ACK)\n");
    return 0;
}
