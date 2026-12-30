#include "stm32f1xx.h"

uint32_t SystemCoreClock = 72000000UL;

void SystemInit(void)
{
    /* Enable HSI (8 MHz) and clear clock configuration defaults.
     * Production board brings up HSE 8 MHz + PLLx9 = 72 MHz here. */
    RCC->CR |= 0x00000001UL;
    RCC->CFGR &= 0xF8FF0000UL;
    RCC->CIR = 0x009F0000UL;
}

void SystemCoreClockUpdate(void)
{
    SystemCoreClock = 72000000UL;
}
