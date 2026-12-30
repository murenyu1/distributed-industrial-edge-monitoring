cmake_minimum_required(VERSION 3.22)
project(stm32_host_tests LANGUAGES C)

set(CMAKE_C_STANDARD 11)
set(CMAKE_C_STANDARD_REQUIRED ON)
include(CTest)

add_executable(test_stm32_core
    test_stm32_core.c
    ../Core/Src/crc16.c
    ../Core/Src/cbor_encode.c
    ../Core/Src/sampling_ctrl.c
)
target_include_directories(test_stm32_core PRIVATE ../Core/Inc)
target_compile_options(test_stm32_core PRIVATE -Wall -Wextra -Wpedantic)

add_test(NAME stm32_core_host_tests COMMAND test_stm32_core)
