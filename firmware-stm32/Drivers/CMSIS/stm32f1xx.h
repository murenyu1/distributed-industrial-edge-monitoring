#pragma once

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct {
    volatile uint32_t CR;
    volatile uint32_t CFGR;
    volatile uint32_t CIR;
    volatile uint32_t APB2RSTR;
    volatile uint32_t APB1RSTR;
    volatile uint32_t AHBENR;
    volatile uint32_t APB2ENR;
    volatile uint32_t APB1ENR;
    volatile uint32_t BDCR;
    volatile uint32_t CSR;
} RCC_TypeDef;

typedef struct {
    volatile uint32_t CRL;
    volatile uint32_t CRH;
    volatile uint32_t IDR;
    volatile uint32_t ODR;
    volatile uint32_t BSRR;
    volatile uint32_t BRR;
    volatile uint32_t LCKR;
} GPIO_TypeDef;

typedef struct {
    volatile uint32_t SR;
    volatile uint32_t DR;
    volatile uint32_t BRR;
    volatile uint32_t CR1;
    volatile uint32_t CR2;
    volatile uint32_t CR3;
    volatile uint32_t GTPR;
} USART_TypeDef;

#define PERIPH_BASE        0x40000000UL
#define APB1PERIPH_BASE    PERIPH_BASE
#define APB2PERIPH_BASE    (PERIPH_BASE + 0x00010000UL)
#define AHBPERIPH_BASE     (PERIPH_BASE + 0x00020000UL)

#define RCC_BASE           (AHBPERIPH_BASE + 0x00001000UL)
#define GPIOA_BASE         (APB2PERIPH_BASE + 0x00000800UL)
#define USART1_BASE        (APB2PERIPH_BASE + 0x00003800UL)
#define USART2_BASE        (APB1PERIPH_BASE + 0x00004400UL)

#define RCC                ((RCC_TypeDef *)RCC_BASE)
#define GPIOA              ((GPIO_TypeDef *)GPIOA_BASE)
#define USART1             ((USART_TypeDef *)USART1_BASE)
#define USART2             ((USART_TypeDef *)USART2_BASE)

#define RCC_APB2ENR_AFIOEN    (1UL << 0)
#define RCC_APB2ENR_IOPAEN    (1UL << 2)
#define RCC_APB2ENR_USART1EN  (1UL << 14)
#define RCC_APB1ENR_USART2EN  (1UL << 17)

#define USART_SR_RXNE      (1UL << 5)
#define USART_SR_TC        (1UL << 6)
#define USART_SR_TXE       (1UL << 7)

#define USART_CR1_RE       (1UL << 2)
#define USART_CR1_TE       (1UL << 3)
#define USART_CR1_UE       (1UL << 13)

extern uint32_t SystemCoreClock;
void SystemInit(void);
void SystemCoreClockUpdate(void);

#ifdef __cplusplus
}
#endif
