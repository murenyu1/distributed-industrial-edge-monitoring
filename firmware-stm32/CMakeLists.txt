cmake_minimum_required(VERSION 3.22)
project(stm32_edge_node LANGUAGES C ASM)

set(CMAKE_C_STANDARD 11)
set(CMAKE_C_STANDARD_REQUIRED ON)

set(MCU_FLAGS -mcpu=cortex-m3 -mthumb -ffunction-sections -fdata-sections -Wall -Wextra)

add_executable(stm32_edge_node.elf
    startup/startup_stm32f103xb.s
    Drivers/CMSIS/system_stm32f1xx.c
    Middlewares/FreeRTOS/freertos_minimal.c
    Core/Src/main.c
    Core/Src/crc16.c
    Core/Src/modbus_rtu.c
    Core/Src/rs485_uart.c
    Core/Src/cbor_encode.c
    Core/Src/bridge_uart.c
    Core/Src/sampling_ctrl.c
)

target_include_directories(stm32_edge_node.elf PRIVATE
    Core/Inc
    Drivers/CMSIS
    Middlewares/FreeRTOS/include
)

target_compile_options(stm32_edge_node.elf PRIVATE
    $<$<COMPILE_LANGUAGE:C>:${MCU_FLAGS} -Os>
    $<$<COMPILE_LANGUAGE:ASM>:-mcpu=cortex-m3 -mthumb>
)

target_link_options(stm32_edge_node.elf PRIVATE
    ${MCU_FLAGS}
    -T${CMAKE_CURRENT_SOURCE_DIR}/linker/STM32F103C8Tx_FLASH.ld
    -Wl,--gc-sections
    -Wl,-Map=${CMAKE_CURRENT_BINARY_DIR}/stm32_edge_node.map
    -nostartfiles
    --specs=nano.specs
    --specs=nosys.specs
)

add_custom_command(TARGET stm32_edge_node.elf POST_BUILD
    COMMAND ${CMAKE_OBJCOPY} -O binary $<TARGET_FILE:stm32_edge_node.elf> ${CMAKE_CURRENT_BINARY_DIR}/stm32_edge_node.bin
    COMMAND ${CMAKE_SIZE} $<TARGET_FILE:stm32_edge_node.elf>
    COMMENT "Generating .bin and printing STM32F103 Flash/RAM usage"
)
