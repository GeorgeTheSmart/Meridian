cmake_minimum_required(VERSION 3.20)
project(meridian VERSION 1.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release CACHE STRING "" FORCE)
endif()

option(MERIDIAN_NATIVE   "Tune for the build machine (-march=native)" ON)
set(MERIDIAN_SANITIZE "" CACHE STRING "Sanitizers to enable, e.g. 'address,undefined' or 'thread'")

find_package(Threads REQUIRED)

# Header-only core library
add_library(meridian INTERFACE)
add_library(meridian::lob ALIAS meridian)
target_include_directories(meridian INTERFACE ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(meridian INTERFACE Threads::Threads)
if(WIN32)
  target_link_libraries(meridian INTERFACE ws2_32)  # net/ (Winsock); Linux needs nothing extra
endif()

add_library(meridian_warnings INTERFACE)
target_compile_options(meridian_warnings INTERFACE -Wall -Wextra -Wpedantic -Wshadow -Wconversion -Wno-sign-conversion)

add_library(meridian_tuning INTERFACE)
if(CMAKE_BUILD_TYPE STREQUAL "Release")
  target_compile_options(meridian_tuning INTERFACE -O3 -fno-plt)
  if(MERIDIAN_NATIVE)
    target_compile_options(meridian_tuning INTERFACE -march=native)
  endif()
endif()
if(MERIDIAN_SANITIZE)
  target_compile_options(meridian_tuning INTERFACE -fsanitize=${MERIDIAN_SANITIZE} -fno-omit-frame-pointer -g)
  target_link_options(meridian_tuning INTERFACE -fsanitize=${MERIDIAN_SANITIZE})
endif()

# support/ holds the allocation counter (replaces global operator new to count
# allocations) and the std::map reference book (test oracle + bench baseline).

# Tests
add_executable(meridian_tests tests/test_main.cpp tests/test_nse.cpp tests/test_durability.cpp tests/test_net.cpp
               support/alloc_counter.cpp)
target_link_libraries(meridian_tests PRIVATE meridian::lob meridian_warnings meridian_tuning)
target_include_directories(meridian_tests PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/support)

# Benchmarks
add_executable(meridian_bench bench/bench.cpp support/alloc_counter.cpp)
target_link_libraries(meridian_bench PRIVATE meridian::lob meridian_warnings meridian_tuning)
target_include_directories(meridian_bench PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/support)

add_executable(meridian_bench_systems bench/bench_systems.cpp)
target_link_libraries(meridian_bench_systems PRIVATE meridian::lob meridian_warnings meridian_tuning)

# Demo
add_executable(meridian_demo examples/demo.cpp)
target_link_libraries(meridian_demo PRIVATE meridian::lob meridian_warnings meridian_tuning)

add_executable(meridian_nse_day examples/nse_trading_day.cpp)
target_link_libraries(meridian_nse_day PRIVATE meridian::lob meridian_warnings meridian_tuning)

add_executable(meridian_recovery_demo examples/crash_recovery.cpp)
target_link_libraries(meridian_recovery_demo PRIVATE meridian::lob meridian_warnings meridian_tuning)

add_executable(meridian_net examples/net_exchange.cpp)
target_link_libraries(meridian_net PRIVATE meridian::lob meridian_warnings meridian_tuning)

enable_testing()
add_test(NAME meridian_tests COMMAND meridian_tests)
