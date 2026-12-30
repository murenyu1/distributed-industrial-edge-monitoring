cmake_minimum_required(VERSION 3.22)
project(esp32_host_tests LANGUAGES C)

set(CMAKE_C_STANDARD 11)
set(CMAKE_C_STANDARD_REQUIRED ON)
include(CTest)

add_executable(test_esp32_core
    test_esp32_core.c
    ../main/edge_core.c
)
target_include_directories(test_esp32_core PRIVATE ../main)
target_compile_options(test_esp32_core PRIVATE -Wall -Wextra -Wpedantic)

add_test(NAME esp32_core_host_tests COMMAND test_esp32_core)
