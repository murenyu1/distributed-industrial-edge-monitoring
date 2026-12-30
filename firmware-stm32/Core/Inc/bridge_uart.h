#pragma once

#include <stdbool.h>
#include <stdint.h>
#include <stddef.h>
#include "modbus_rtu.h"
#include "sampling_ctrl.h"

void bridge_uart_init(uint32_t baud);

// Frame a Modbus response into CBOR (v2 UART frame) and ship it to ESP32 over USART2.
void bridge_uart_publish(const modbus_poll_entry_t *entry,
                         const modbus_response_t *resp);

// Send a raw typed UART v2 frame (e.g. FRAME_TYPE_CONTROL_ACK) to ESP32.
void bridge_uart_send_typed(uint8_t frame_type, const uint8_t *payload, size_t len);

// Non-blocking poll of USART2 RX byte to handle incoming adaptive sampling control frames.
bool bridge_uart_poll_control(stm32_frame_parser_t *parser, stm32_sampling_ctrl_t *ctrl, uint32_t now_ms);
