/**
 * lock_free_spsc/bench/benchmark.cpp
 * =====================================
 * Single-process two-thread throughput benchmark.
 *
 * Measures how many MarketEvent messages per second can be passed through
 * the ring buffer between a producer thread and a consumer thread.
 *
 * Why single-process for benchmarking?
 *   The IPC (two separate processes with shm_open) benchmark is harder
 *   to run reproducibly without controlling process scheduling. This
 *   in-process version removes that noise and gives cleaner numbers.
 *   The ring buffer is identical — only the shared memory wrapper differs.
 *
 * Thread pinning:
 *   For reproducible numbers, the consumer (main thread) is pinned to core 1
 *   and the producer thread to core 0 before any timing begins.
 *   On Linux: pthread_setaffinity_np (hard pin — OS cannot migrate the thread).
 *   On macOS: thread_policy_set THREAD_AFFINITY_POLICY (best-effort hint —
 *   encourages different physical cores, but is advisory not mandatory).
 *   Production deployments combine pinning with isolcpus + SCHED_FIFO.
 *
 * What we benchmark:
 *   [BENCH 1] Effect of buffer capacity on throughput (256, 1024, 4096, 16384)
 *   [BENCH 2] Sustained latency test (50M messages, 4096 slots)
 */

#include "ring_buffer.hpp"
#include "market_event.hpp"
#include "cpu_hints.hpp"
#include "cpu_affinity.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <numeric>
#include <thread>
#include <vector>

// ─── Helpers ──────────────────────────────────────────────────────────────────

static uint64_t now_ns() {
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::high_resolution_clock::now().time_since_epoch()
        ).count()
    );
}

static void print_separator() {
    std::printf("  ─────────────────────────────────────────────────────\n");
}

// ─────────────────────────────────────────────────────────────────────────────
// Core benchmark runner
// ─────────────────────────────────────────────────────────────────────────────
/**
 * Runs the producer thread (pinned to core 0), runs the consumer on the
 * calling thread (pinned to core 1), then reports throughput and latency.
 *
 * @param label         Display label for this run
 * @param num_messages  How many messages to pass
 */
template <size_t Capacity>
void run_benchmark(const char* label, uint64_t num_messages) {
    RingBuffer<MarketEvent, Capacity> ring;
    std::vector<uint64_t> latencies;
    latencies.reserve(num_messages);

    std::atomic<bool> ready{false};

    // ── Producer thread ────────────────────────────────────────────────────
    std::thread producer([&]() {
        // Pin producer to core 0 (different physical core from consumer)
        (void)pin_thread_to_core(0);

        // Wait for consumer to signal it's ready (avoids timing the startup)
        while (!ready.load(std::memory_order_acquire)) {
            cpu_pause();
        }

        for (uint64_t i = 0; i < num_messages; ++i) {
            MarketEvent ev = MarketEvent::make(i, now_ns());
            while (!ring.try_push(ev)) {
                cpu_pause();
            }
        }
    });

    // ── Consumer (runs on calling thread, pinned to core 1) ───────────────
    (void)pin_thread_to_core(1);
    ready.store(true, std::memory_order_release);

    const auto t_start = std::chrono::high_resolution_clock::now();

    uint64_t received     = 0;
    uint64_t expected_seq = 0;
    bool     integrity_ok = true;
    MarketEvent ev{};

    while (received < num_messages) {
        if (ring.try_pop(ev)) {
            const uint64_t recv_time = now_ns();
            latencies.push_back(recv_time - ev.timestamp_ns);

            if (ev.sequence != expected_seq) {
                integrity_ok = false;
            }
            expected_seq = ev.sequence + 1;
            ++received;
        } else {
            cpu_pause();
        }
    }

    const auto t_end = std::chrono::high_resolution_clock::now();
    producer.join();

    // ── Compute results ────────────────────────────────────────────────────
    const double elapsed_us = std::chrono::duration_cast<std::chrono::microseconds>(
        t_end - t_start
    ).count();
    const double throughput_m = static_cast<double>(num_messages) / elapsed_us;

    std::sort(latencies.begin(), latencies.end());
    auto pct = [&](double p) -> uint64_t {
        size_t idx = static_cast<size_t>(p / 100.0 * latencies.size());
        return latencies[std::min(idx, latencies.size() - 1)];
    };
    const uint64_t mean_ns = static_cast<uint64_t>(
        std::accumulate(latencies.begin(), latencies.end(), 0ULL) / latencies.size()
    );

    // ── Print results ──────────────────────────────────────────────────────
    std::printf("\n  ┌─ %s\n", label);
    std::printf("  │  Capacity     : %zu slots × %zu bytes = %zu KB\n",
        Capacity, sizeof(MarketEvent), (Capacity * sizeof(MarketEvent)) / 1024);
    std::printf("  │  Messages     : %llu\n", (unsigned long long)num_messages);
    std::printf("  │  Elapsed      : %.2f ms\n", elapsed_us / 1e3);
    std::printf("  │  Throughput   : %.2f million msg/sec\n", throughput_m);
    std::printf("  │  Integrity    : %s\n", integrity_ok ? "✓ All sequences valid" : "✗ SEQUENCE ERRORS");
    std::printf("  │  Latency (ns) : mean=%-6llu  p50=%-6llu  p95=%-6llu  p99=%-6llu  p99.9=%-6llu  max=%-6llu\n",
        (unsigned long long)mean_ns,
        (unsigned long long)pct(50.0),
        (unsigned long long)pct(95.0),
        (unsigned long long)pct(99.0),
        (unsigned long long)pct(99.9),
        (unsigned long long)latencies.back()
    );
    std::printf("  └─────────────────────────────────────────────────────\n");
}

// ─────────────────────────────────────────────────────────────────────────────
// main
// ─────────────────────────────────────────────────────────────────────────────
int main() {
    std::printf("═══════════════════════════════════════════════════════\n");
    std::printf("  Lock-Free SPSC Ring Buffer — Throughput Benchmark\n");
    std::printf("═══════════════════════════════════════════════════════\n");
    std::printf("  Message type : MarketEvent (%zu bytes, cache-line sized)\n", sizeof(MarketEvent));
    std::printf("  Memory order : acquire-release (minimum sufficient)\n");
    std::printf("  Padding      : alignas(64) on both indices (no false sharing)\n");
    std::printf("  Compiler opt : -O3 -march=native\n");

    // Report pinning capability
    {
#if defined(__linux__)
        std::printf("  Thread pin   : Linux sched_setaffinity (hard pin)\n");
#elif defined(__APPLE__)
        std::printf("  Thread pin   : macOS THREAD_AFFINITY_POLICY (best-effort, advisory)\n");
        std::printf("                 NOTE: macOS does not support hard core pinning.\n");
        std::printf("                 For production-representative numbers, run on Linux\n");
        std::printf("                 with isolcpus + SCHED_FIFO.\n");
#else
        std::printf("  Thread pin   : unsupported platform\n");
#endif
    }

    std::printf("\n  Pinning consumer (main) to core 1...\n");
    bool consumer_pinned = pin_thread_to_core(1);
    std::printf("  Consumer pin : %s\n", consumer_pinned ? "✓ ok" : "✗ failed (OS may migrate thread)");

    std::printf("\n  Warming up CPU caches...\n");

    // Warmup: one small run to prime the caches and branch predictors
    run_benchmark<1024>("WARMUP (discard)", 500'000ULL);

    // ── Bench 1: Effect of capacity on throughput ────────────────────────
    std::printf("\n  ── BENCH 1: Capacity Sweep (10M messages each) ───────\n");
    run_benchmark<256>  ("Capacity =    256 slots ( 16 KB)", 10'000'000ULL);
    run_benchmark<1024> ("Capacity =  1,024 slots ( 64 KB)", 10'000'000ULL);
    run_benchmark<4096> ("Capacity =  4,096 slots (256 KB)", 10'000'000ULL);
    run_benchmark<16384>("Capacity = 16,384 slots (  1 MB)", 10'000'000ULL);

    // ── Bench 2: High-volume latency test ────────────────────────────────
    std::printf("\n  ── BENCH 2: Latency Test (50M messages, 4096 slots) ──\n");
    run_benchmark<4096>("50M messages (sustained throughput)", 50'000'000ULL);

    std::printf("\n═══════════════════════════════════════════════════════\n");
    std::printf("  Benchmark complete.\n");
    std::printf("  Note: Latency figures reflect in-process measurement\n");
    std::printf("  (producer + consumer as two threads, same process).\n");
    std::printf("  IPC latency (two separate processes via shm_open/mmap)\n");
    std::printf("  is verified separately via ./producer + ./consumer.\n");
    std::printf("  In-process and IPC numbers are NOT directly comparable:\n");
    std::printf("  they differ in queue depth, scheduling, and workload pattern.\n");
    std::printf("═══════════════════════════════════════════════════════\n\n");

    return 0;
}
