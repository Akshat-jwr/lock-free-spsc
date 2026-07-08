cmake_minimum_required(VERSION 3.20)
project(lock_free_spsc CXX)

# ─── Compiler Settings ────────────────────────────────────────────────────────
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# Release flags: -O3 enables all loop vectorization, -march=native enables AVX/AVX2
# if available on the host CPU. -DNDEBUG strips all assert() calls.
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()
set(CMAKE_CXX_FLAGS_RELEASE "-O3 -march=native -DNDEBUG")

# ThreadSanitizer build flags.
# NOTE: Apple clang 15 TSan crashes at startup on macOS 26 beta (Darwin 25.5 arm64)
# due to a known TSan runtime incompatibility with the beta dynamic linker.
# Use Homebrew LLVM clang instead:
#   /opt/homebrew/opt/llvm/bin/clang++ -std=c++20 -O1 -g -fsanitize=thread \
#     -fno-omit-frame-pointer -isysroot $(xcrun --show-sdk-path) \
#     -I include tests/test_ring_buffer.cpp -o build-tsan/test_tsan -lpthread
# See tsan_results.txt for the committed clean run.
set(CMAKE_CXX_FLAGS_DEBUG   "-O1 -g -fsanitize=thread -fno-omit-frame-pointer")

# On macOS, shm_open/mmap live in the standard library — no -lrt needed.
# On Linux, you would add: target_link_libraries(<target> rt pthread)
find_package(Threads REQUIRED)

# ─── Shared include directory ─────────────────────────────────────────────────
set(INCLUDE_DIR ${CMAKE_SOURCE_DIR}/include)

# ─── Phase 1: Unit Tests ──────────────────────────────────────────────────────
add_executable(test_ring_buffer
    tests/test_ring_buffer.cpp
)
target_include_directories(test_ring_buffer PRIVATE ${INCLUDE_DIR})
target_link_libraries(test_ring_buffer PRIVATE Threads::Threads)

# ─── Phase 2: Producer & Consumer Processes ───────────────────────────────────
add_executable(producer
    src/producer.cpp
)
target_include_directories(producer PRIVATE ${INCLUDE_DIR})
target_link_libraries(producer PRIVATE Threads::Threads)

add_executable(consumer
    src/consumer.cpp
)
target_include_directories(consumer PRIVATE ${INCLUDE_DIR})
target_link_libraries(consumer PRIVATE Threads::Threads)

# ─── Phase 3: Single-Process Benchmark ───────────────────────────────────────
add_executable(benchmark
    bench/benchmark.cpp
)
target_include_directories(benchmark PRIVATE ${INCLUDE_DIR})
target_link_libraries(benchmark PRIVATE Threads::Threads)

# ─── Phase 4: Mutex vs Lock-Free Comparison ──────────────────────────────────
add_executable(mutex_comparison
    bench/mutex_comparison.cpp
)
target_include_directories(mutex_comparison PRIVATE ${INCLUDE_DIR})
target_link_libraries(mutex_comparison PRIVATE Threads::Threads)

# ─── Build summary ────────────────────────────────────────────────────────────
message(STATUS "Build type   : ${CMAKE_BUILD_TYPE}")
message(STATUS "C++ standard : ${CMAKE_CXX_STANDARD}")
message(STATUS "Targets      : test_ring_buffer | producer | consumer | benchmark")
