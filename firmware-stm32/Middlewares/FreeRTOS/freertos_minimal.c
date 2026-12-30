/* Minimal self-contained FreeRTOS API runtime for bare-metal Cortex-M3 linking.
 * Drop-in replaceable with upstream FreeRTOS kernel when deploying to real board. */

#include "FreeRTOS.h"
#include "task.h"
#include "queue.h"
#include <string.h>

#define MAX_TASKS   8
#define MAX_QUEUES  4
#define QUEUE_POOL  4096

typedef struct {
    TaskFunction_t fn;
    void *param;
    UBaseType_t priority;
} mini_task_t;

typedef struct {
    uint8_t *storage;
    UBaseType_t length;
    UBaseType_t item_size;
    UBaseType_t head;
    UBaseType_t tail;
    UBaseType_t count;
} mini_queue_t;

static volatile TickType_t s_ticks = 0;
static mini_task_t s_tasks[MAX_TASKS];
static UBaseType_t s_task_count = 0;

static mini_queue_t s_queues[MAX_QUEUES];
static UBaseType_t s_queue_count = 0;
static uint8_t s_queue_pool[QUEUE_POOL];
static size_t s_pool_offset = 0;

void SysTick_Handler(void)
{
    s_ticks++;
}

TickType_t xTaskGetTickCount(void)
{
    return s_ticks;
}

void vTaskDelay(TickType_t ticks)
{
    TickType_t start = s_ticks;
    while ((TickType_t)(s_ticks - start) < ticks) {
        __asm volatile ("nop");
    }
}

BaseType_t xTaskCreate(TaskFunction_t fn, const char *name, uint16_t stack_depth,
                       void *param, UBaseType_t priority, TaskHandle_t *handle)
{
    (void)name;
    (void)stack_depth;
    if (s_task_count >= MAX_TASKS || !fn) return pdFAIL;
    s_tasks[s_task_count].fn = fn;
    s_tasks[s_task_count].param = param;
    s_tasks[s_task_count].priority = priority;
    if (handle) *handle = &s_tasks[s_task_count];
    s_task_count++;
    return pdPASS;
}

void vTaskStartScheduler(void)
{
    if (s_task_count > 0) {
        s_tasks[0].fn(s_tasks[0].param);
    }
    for (;;) {
        __asm volatile ("wfi");
    }
}

QueueHandle_t xQueueCreate(UBaseType_t queue_length, UBaseType_t item_size)
{
    size_t bytes = (size_t)queue_length * (size_t)item_size;
    if (s_queue_count >= MAX_QUEUES || bytes == 0 || s_pool_offset + bytes > QUEUE_POOL) {
        return NULL;
    }
    mini_queue_t *q = &s_queues[s_queue_count++];
    q->storage = &s_queue_pool[s_pool_offset];
    s_pool_offset += bytes;
    q->length = queue_length;
    q->item_size = item_size;
    q->head = q->tail = q->count = 0;
    return (QueueHandle_t)q;
}

BaseType_t xQueueSend(QueueHandle_t queue, const void *item, TickType_t ticks_to_wait)
{
    (void)ticks_to_wait;
    mini_queue_t *q = (mini_queue_t *)queue;
    if (!q || !item || q->count >= q->length) return pdFALSE;
    memcpy(q->storage + (size_t)q->tail * q->item_size, item, q->item_size);
    q->tail = (q->tail + 1U) % q->length;
    q->count++;
    return pdTRUE;
}

BaseType_t xQueueReceive(QueueHandle_t queue, void *buffer, TickType_t ticks_to_wait)
{
    (void)ticks_to_wait;
    mini_queue_t *q = (mini_queue_t *)queue;
    if (!q || !buffer || q->count == 0) return pdFALSE;
    memcpy(buffer, q->storage + (size_t)q->head * q->item_size, q->item_size);
    q->head = (q->head + 1U) % q->length;
    q->count--;
    return pdTRUE;
}

UBaseType_t uxQueueMessagesWaiting(QueueHandle_t queue)
{
    mini_queue_t *q = (mini_queue_t *)queue;
    return q ? q->count : 0;
}
