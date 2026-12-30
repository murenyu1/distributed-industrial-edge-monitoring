#include "bridge_uart.h"
#include "cbor_encode.h"
#include "stm32f1xx.h"

void bridge_uart_init(uint32_t baud)
{
    RCC->APB2ENR |= RCC_APB2ENR_IOPAEN;
    RCC->APB1ENR |= RCC_APB1ENR_USART2EN;

    // PA2 = USART2_TX (AF push-pull)
    GPIOA->CRL &= ~(0xFu << (4u * 2u));
    GPIOA->CRL |=  (0xBu << (4u * 2u));
    // PA3 = USART2_RX (input floating)
    GPIOA->CRL &= ~(0xFu << (4u * 3u));
    GPIOA->CRL |=  (0x4u << (4u * 3u));

    // USART2 sits on APB1 = 36 MHz
    USART2->BRR = 36000000UL / baud;
    USART2->CR1 = USART_CR1_UE | USART_CR1_TE | USART_CR1_RE;
}

static void uart_write_blocking(const uint8_t *data, size_t len)
{
    for (size_t i = 0; i < len; i++) {
        while (!(USART2->SR & USART_SR_TXE)) { }
        USART2->DR = data[i];
    }
    while (!(USART2->SR & USART_SR_TC)) { }
}

void bridge_uart_send_typed(uint8_t frame_type, const uint8_t *payload, size_t len)
{
    uint8_t framed[STM32_UART_MAX_PAYLOAD + 6u];
    size_t m = stm32_frame_v2_encode(frame_type, payload, len, framed, sizeof(framed));
    if (m > 0u) {
        uart_write_blocking(framed, m);
    }
}

void bridge_uart_publish(const modbus_poll_entry_t *entry,
                         const modbus_response_t *resp)
{
    uint8_t buf[300];
    size_t n = cbor_encode_modbus_reading(buf, sizeof(buf), entry, resp);
    if (n == 0u) return;
    bridge_uart_send_typed(STM32_FRAME_TELEMETRY, buf, n);
}

bool bridge_uart_poll_control(stm32_frame_parser_t *parser, stm32_sampling_ctrl_t *ctrl, uint32_t now_ms)
{
    bool handled = false;
    while (USART2->SR & USART_SR_RXNE) {
        uint8_t b = (uint8_t)USART2->DR;
        if (stm32_frame_parser_feed(parser, b) && parser->frame_type == STM32_FRAME_CONTROL_CMD) {
            stm32_control_cmd_t cmd;
            const char *reason = "";
            stm32_ack_status_t st = STM32_ACK_REJECTED;
            if (stm32_cbor_parse_control_cmd(parser->payload, parser->expected_len, &cmd)) {
                st = stm32_sampling_apply_cmd(ctrl, &cmd, &reason);
            } else {
                cmd.cmd_id[0] = '\0';
                reason = "malformed_cbor";
            }
            uint8_t ack_cbor[256];
            size_t ack_len = stm32_cbor_encode_control_ack(
                ack_cbor, sizeof(ack_cbor), ctrl, cmd.cmd_id, st, reason, now_ms);
            if (ack_len > 0u) {
                bridge_uart_send_typed(STM32_FRAME_CONTROL_ACK, ack_cbor, ack_len);
            }
            handled = true;
        }
    }
    return handled;
}
