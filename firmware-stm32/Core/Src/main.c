/*
 * Distributed Industrial Edge Monitoring System — STM32F103 Node Firmware
 *
 * FreeRTOS tasks:
 *   1. modbus_master_task: polls RS-485 Modbus RTU slaves using dynamically
 *      controlled sampling period (adaptive control closed-loop with hard bounds).
 *   2. bridge_task:        drains telemetry queue -> UART v2 CBOR TX to ESP32,
 *      and polls USART2 RX for adaptive sampling control commands + emits ACK.
 */

#include "stm32f1xx.h"

#include "FreeRTOS.h"
#include "task.h"
#include "queue.h"

#include "modbus_rtu.h"
#include "rs485_uart.h"
#include "bridge_uart.h"
#include "sampling_ctrl.h"

typedef struct {
    const modbus_poll_entry_t *entry;
    modbus_response_t resp;
} polled_reading_t;

static QueueHandle_t s_bridge_q;
static stm32_sampling_ctrl_t s_sampling_ctrl;
static stm32_frame_parser_t s_rx_parser;

static const modbus_poll_entry_t s_poll_table[] = {
    { .slave_id = 0x01, .start_register = 0x0000, .register_count = 2,
      .poll_interval_ms = 2000, .label = "temp_c" },
    { .slave_id = 0x01, .start_register = 0x0010, .register_count = 1,
      .poll_interval_ms = 2000, .label = "vib_mms" },
    { .slave_id = 0x02, .start_register = 0x0020, .register_count = 2,
      .poll_interval_ms = 2000, .label = "curr_a" },
};
#define POLL_TABLE_LEN (sizeof(s_poll_table) / sizeof(s_poll_table[0]))

static void modbus_master_task(void *arg)
{
    (void)arg;
    rs485_uart_init(9600);
    modbus_rtu_init();

    uint32_t next_poll_ms[POLL_TABLE_LEN] = {0};
    polled_reading_t pr;

    for (;;) {
        uint32_t now_ms = (uint32_t)(xTaskGetTickCount() * portTICK_PERIOD_MS);
        uint32_t active_period = s_sampling_ctrl.current_period_ms;
        for (size_t i = 0; i < POLL_TABLE_LEN; i++) {
            if ((int32_t)(now_ms - next_poll_ms[i]) < 0) continue;
            pr.entry = &s_poll_table[i];
            modbus_status_t st = modbus_poll(pr.entry, &pr.resp);
            if (st == MB_OK) {
                xQueueSend(s_bridge_q, &pr, 0);
            }
            next_poll_ms[i] = now_ms + active_period;
        }
        vTaskDelay(pdMS_TO_TICKS(20));
    }
}

static void bridge_task(void *arg)
{
    (void)arg;
    bridge_uart_init(115200);
    polled_reading_t pr;
    for (;;) {
        uint32_t now_ms = (uint32_t)(xTaskGetTickCount() * portTICK_PERIOD_MS);
        bridge_uart_poll_control(&s_rx_parser, &s_sampling_ctrl, now_ms);
        if (xQueueReceive(s_bridge_q, &pr, pdMS_TO_TICKS(20)) == pdTRUE) {
            bridge_uart_publish(pr.entry, &pr.resp);
        }
    }
}

int main(void)
{
    SystemInit();
    SystemCoreClockUpdate();
    stm32_sampling_ctrl_init(&s_sampling_ctrl, "stm32_motor_01", 1u, STM32_DEFAULT_PERIOD_MS);
    stm32_frame_parser_init(&s_rx_parser);

    s_bridge_q = xQueueCreate(16, sizeof(polled_reading_t));
    configASSERT(s_bridge_q);

    xTaskCreate(modbus_master_task, "modbus", 512, NULL, 4, NULL);
    xTaskCreate(bridge_task,        "bridge", 512, NULL, 3, NULL);

    vTaskStartScheduler();
    for (;;) { }
}
