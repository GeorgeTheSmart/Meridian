cmake_minimum_required(VERSION 3.20)
project(apex_lob VERSION 1.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release CACHE STRING "" FORCE)
endif()

option(APEX_NATIVE   "Tune for the build machine (-march=native)" ON)
set(APEX_SANITIZE "" CACHE STRING "Sanitizers to enable, e.g. 'address,undefined' or 'thread'")

find_package(Threads REQUIRED)

# Header-only core library
add_library(apex_lob INTERFACE)
add_library(apex::lob ALIAS apex_lob)
target_include_directories(apex_lob INTERFACE ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(apex_lob INTERFACE Threads::Threads)
if(WIN32)
  target_link_libraries(apex_lob INTERFACE ws2_32)  # net/ (Winsock); Linux needs nothing extra
endif()

add_library(apex_warnings INTERFACE)
target_compile_options(apex_warnings INTERFACE -Wall -Wextra -Wpedantic -Wshadow -Wconversion -Wno-sign-conversion)

add_library(apex_tuning INTERFACE)
if(CMAKE_BUILD_TYPE STREQUAL "Release")
  target_compile_options(apex_tuning INTERFACE -O3 -fno-plt)
  if(APEX_NATIVE)
    target_compile_options(apex_tuning INTERFACE -march=native)
  endif()
endif()
if(APEX_SANITIZE)
  target_compile_options(apex_tuning INTERFACE -fsanitize=${APEX_SANITIZE} -fno-omit-frame-pointer -g)
  target_link_options(apex_tuning INTERFACE -fsanitize=${APEX_SANITIZE})
endif()

# support/ holds the allocation counter (replaces global operator new to count
# allocations) and the std::map reference book (test oracle + bench baseline).

# Tests
add_executable(apex_tests tests/test_main.cpp tests/test_nse.cpp tests/test_durability.cpp tests/test_net.cpp
               support/alloc_counter.cpp)
target_link_libraries(apex_tests PRIVATE apex::lob apex_warnings apex_tuning)
target_include_directories(apex_tests PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/support)

# Benchmarks
add_executable(apex_bench bench/bench.cpp support/alloc_counter.cpp)
target_link_libraries(apex_bench PRIVATE apex::lob apex_warnings apex_tuning)
target_include_directories(apex_bench PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/support)

add_executable(apex_bench_systems bench/bench_systems.cpp)
target_link_libraries(apex_bench_systems PRIVATE apex::lob apex_warnings apex_tuning)

# Demo
add_executable(apex_demo examples/demo.cpp)
target_link_libraries(apex_demo PRIVATE apex::lob apex_warnings apex_tuning)

add_executable(apex_nse_day examples/nse_trading_day.cpp)
target_link_libraries(apex_nse_day PRIVATE apex::lob apex_warnings apex_tuning)

add_executable(apex_recovery_demo examples/crash_recovery.cpp)
target_link_libraries(apex_recovery_demo PRIVATE apex::lob apex_warnings apex_tuning)

add_executable(apex_net examples/net_exchange.cpp)
target_link_libraries(apex_net PRIVATE apex::lob apex_warnings apex_tuning)

enable_testing()
add_test(NAME apex_tests COMMAND apex_tests)
