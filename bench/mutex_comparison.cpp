/**
 * lock_free_spsc/bench/mutex_comparison.cpp
 * ==========================================
 * Head-to-head: Lock-Free SPSC vs three mutex-based alternatives.
 *
 * Contestants
 * ───────────
 *  [A] Lock-Free SPSC        — this project (acquire-release atomics, no kernel)
 *  [B] Mutex + std::queue    — naive mutex queue (most common textbook impl)
 *  [C] Mutex + Condition Var — mutex + condvar (standard "blocking" producer/consumer)
 *  [D] std::mutex ring       — mutex-guarded version of the same ring layout
 *
 * What we measure
 * ───────────────
 *  • Throughput   (million messages / second)
 *  • Latency percentiles: p50 / p95 / p99 / p99.9 / max
 *  • Sequence integrity (no messages dropped or reordered)
 *
 * All tests: 5,000,000 messages of MarketEvent (64 bytes)
 * Same number of threads (1 producer + 1 consumer) across all contestants.
 */

#include "ring_buffer.hpp"
#include "market_event.hpp"
#include "cpu_hints.hpp"
#include "cpu_affinity.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <mutex>
#include <numeric>
#include <queue>
#include <thread>
#include <vector>

// ─────────────────────────────────────────────────────────────────────────────
// Helpers
// ─────────────────────────────────────────────────────────────────────────────

static uint64_t now_ns() {
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::high_resolution_clock::now().time_since_epoch()
        ).count()
    );
}

struct BenchResult {
    const char* name;
    double      throughput_m;   // million msg/sec
    uint64_t    p50, p95, p99, p99_9, max_ns;
    bool        integrity_ok;
};

static void print_result(const BenchResult& r) {
    std::printf("  ┌─ %-48s\n", r.name);
    std::printf("  │  Throughput   : %.2f million msg/sec\n", r.throughput_m);
    std::printf("  │  Integrity    : %s\n", r.integrity_ok ? "✓" : "✗ ERRORS");
    std::printf("  │  Latency (ns) : p50=%-8llu  p95=%-8llu  p99=%-8llu  p99.9=%-8llu  max=%-8llu\n",
        (unsigned long long)r.p50,
        (unsigned long long)r.p95,
        (unsigned long long)r.p99,
        (unsigned long long)r.p99_9,
        (unsigned long long)r.max_ns);
    std::printf("  └─────────────────────────────────────────────────────────────────\n\n");
}

static BenchResult make_result(const char* name, uint64_t num_msgs,
                               double elapsed_us,
                               std::vector<uint64_t>& latencies,
                               bool integrity) {
    std::sort(latencies.begin(), latencies.end());
    auto pct = [&](double p) -> uint64_t {
        size_t idx = static_cast<size_t>(p / 100.0 * latencies.size());
        return latencies[std::min(idx, latencies.size() - 1)];
    };
    BenchResult r;
    r.name          = name;
    r.throughput_m  = static_cast<double>(num_msgs) / elapsed_us;
    r.p50           = pct(50.0);
    r.p95           = pct(95.0);
    r.p99           = pct(99.0);
    r.p99_9         = pct(99.9);
    r.max_ns        = latencies.back();
    r.integrity_ok  = integrity;
    return r;
}

// ─────────────────────────────────────────────────────────────────────────────
// [A] Lock-Free SPSC (this project)
// ─────────────────────────────────────────────────────────────────────────────

BenchResult bench_lockfree_spsc(uint64_t N) {
    static constexpr size_t kCap = 4096;
    RingBuffer<MarketEvent, kCap> ring;
    std::vector<uint64_t> latencies;
    latencies.reserve(N);

    std::atomic<bool> ready{false};
    std::thread producer([&]() {
        (void)pin_thread_to_core(0);  // producer: core 0
        while (!ready.load(std::memory_order_acquire)) cpu_pause();
        for (uint64_t i = 0; i < N; ++i) {
            MarketEvent ev = MarketEvent::make(i, now_ns());
            while (!ring.try_push(ev)) cpu_pause();
        }
    });

    (void)pin_thread_to_core(1);  // consumer: core 1
    ready.store(true, std::memory_order_release);
    const auto t0 = std::chrono::high_resolution_clock::now();

    uint64_t recv = 0; uint64_t expected = 0; bool ok = true;
    MarketEvent ev{};
    while (recv < N) {
        if (ring.try_pop(ev)) {
            latencies.push_back(now_ns() - ev.timestamp_ns);
            if (ev.sequence != expected++) ok = false;
            ++recv;
        } else cpu_pause();
    }

    const auto t1 = std::chrono::high_resolution_clock::now();
    producer.join();
    double us = std::chrono::duration_cast<std::chrono::microseconds>(t1 - t0).count();
    return make_result("[A] Lock-Free SPSC (this project)", N, us, latencies, ok);
}

// ─────────────────────────────────────────────────────────────────────────────
// [B] Mutex + std::queue  (naive, most common textbook implementation)
// ─────────────────────────────────────────────────────────────────────────────

BenchResult bench_mutex_queue(uint64_t N) {
    std::queue<MarketEvent> q;
    std::mutex              mtx;
    std::vector<uint64_t>   latencies;
    latencies.reserve(N);

    std::atomic<bool> ready{false};
    std::atomic<bool> done{false};

    std::thread producer([&]() {
        (void)pin_thread_to_core(0);
        while (!ready.load(std::memory_order_acquire)) cpu_pause();
        for (uint64_t i = 0; i < N; ++i) {
            MarketEvent ev = MarketEvent::make(i, now_ns());
            std::lock_guard<std::mutex> lk(mtx);
            q.push(ev);
        }
        done.store(true, std::memory_order_release);
    });

    (void)pin_thread_to_core(1);
    ready.store(true, std::memory_order_release);
    const auto t0 = std::chrono::high_resolution_clock::now();

    uint64_t recv = 0; uint64_t expected = 0; bool ok = true;
    while (recv < N) {
        std::unique_lock<std::mutex> lk(mtx);
        if (!q.empty()) {
            MarketEvent ev = q.front(); q.pop();
            lk.unlock();
            latencies.push_back(now_ns() - ev.timestamp_ns);
            if (ev.sequence != expected++) ok = false;
            ++recv;
        }
        // no else spin — just re-acquire the lock
    }

    const auto t1 = std::chrono::high_resolution_clock::now();
    producer.join();
    double us = std::chrono::duration_cast<std::chrono::microseconds>(t1 - t0).count();
    return make_result("[B] Mutex + std::queue  (naive textbook)", N, us, latencies, ok);
}

// ─────────────────────────────────────────────────────────────────────────────
// [C] Mutex + condition_variable  (standard "blocking" producer/consumer)
// ─────────────────────────────────────────────────────────────────────────────

BenchResult bench_condvar_queue(uint64_t N) {
    std::queue<MarketEvent>  q;
    std::mutex               mtx;
    std::condition_variable  cv;
    std::vector<uint64_t>    latencies;
    latencies.reserve(N);

    std::atomic<bool> all_sent{false};

    std::thread producer([&]() {
        (void)pin_thread_to_core(0);
        for (uint64_t i = 0; i < N; ++i) {
            MarketEvent ev = MarketEvent::make(i, now_ns());
            {
                std::lock_guard<std::mutex> lk(mtx);
                q.push(ev);
            }
            cv.notify_one();
        }
        all_sent.store(true, std::memory_order_release);
        cv.notify_all();
    });

    (void)pin_thread_to_core(1);
    const auto t0 = std::chrono::high_resolution_clock::now();

    uint64_t recv = 0; uint64_t expected = 0; bool ok = true;
    while (recv < N) {
        std::unique_lock<std::mutex> lk(mtx);
        cv.wait(lk, [&]{ return !q.empty(); });
        MarketEvent ev = q.front(); q.pop();
        lk.unlock();
        latencies.push_back(now_ns() - ev.timestamp_ns);
        if (ev.sequence != expected++) ok = false;
        ++recv;
    }

    const auto t1 = std::chrono::high_resolution_clock::now();
    producer.join();
    double us = std::chrono::duration_cast<std::chrono::microseconds>(t1 - t0).count();
    return make_result("[C] Mutex + condition_variable  (blocking)", N, us, latencies, ok);
}

// ─────────────────────────────────────────────────────────────────────────────
// [D] Mutex-guarded ring buffer  (same ring layout, but mutex instead of atomics)
// Isolates the cost of the mutex itself vs. the acquire-release pattern.
// ─────────────────────────────────────────────────────────────────────────────

struct MutexRing {
    static constexpr size_t kCap  = 4096;
    static constexpr size_t kMask = kCap - 1;

    MarketEvent slots[kCap];
    size_t      write_idx = 0;
    size_t      read_idx  = 0;
    std::mutex  mtx;

    bool try_push(const MarketEvent& item) {
        std::lock_guard<std::mutex> lk(mtx);
        if (write_idx - read_idx == kCap) return false;
        slots[write_idx & kMask] = item;
        ++write_idx;
        return true;
    }

    bool try_pop(MarketEvent& item) {
        std::lock_guard<std::mutex> lk(mtx);
        if (read_idx == write_idx) return false;
        item = slots[read_idx & kMask];
        ++read_idx;
        return true;
    }
};

BenchResult bench_mutex_ring(uint64_t N) {
    MutexRing ring;
    std::vector<uint64_t> latencies;
    latencies.reserve(N);

    std::atomic<bool> ready{false};
    std::thread producer([&]() {
        (void)pin_thread_to_core(0);
        while (!ready.load(std::memory_order_acquire)) cpu_pause();
        for (uint64_t i = 0; i < N; ++i) {
            MarketEvent ev = MarketEvent::make(i, now_ns());
            while (!ring.try_push(ev)) cpu_pause();
        }
    });

    (void)pin_thread_to_core(1);
    ready.store(true, std::memory_order_release);
    const auto t0 = std::chrono::high_resolution_clock::now();

    uint64_t recv = 0; uint64_t expected = 0; bool ok = true;
    MarketEvent ev{};
    while (recv < N) {
        if (ring.try_pop(ev)) {
            latencies.push_back(now_ns() - ev.timestamp_ns);
            if (ev.sequence != expected++) ok = false;
            ++recv;
        } else cpu_pause();
    }

    const auto t1 = std::chrono::high_resolution_clock::now();
    producer.join();
    double us = std::chrono::duration_cast<std::chrono::microseconds>(t1 - t0).count();
    return make_result("[D] Mutex-guarded ring  (same layout, mutex instead of atomics)", N, us, latencies, ok);
}

// ─────────────────────────────────────────────────────────────────────────────
// main
// ─────────────────────────────────────────────────────────────────────────────

int main() {
    constexpr uint64_t N = 5'000'000ULL;

    std::printf("═══════════════════════════════════════════════════════════════════\n");
    std::printf("  Lock-Free SPSC vs Mutex-Based Queues — Head-to-Head Benchmark\n");
    std::printf("═══════════════════════════════════════════════════════════════════\n");
    std::printf("  Messages     : %llu per contestant\n", (unsigned long long)N);
    std::printf("  Message size : %zu bytes (MarketEvent, cache-line aligned)\n", sizeof(MarketEvent));
    std::printf("  Threads      : 1 producer + 1 consumer (same for all)\n");
    std::printf("  Compiler     : -O3 -march=native\n");
    std::printf("═══════════════════════════════════════════════════════════════════\n\n");

    // Warmup to prime caches and branch predictors
    std::printf("  Warming up...\n\n");
    bench_lockfree_spsc(200'000ULL);

    std::vector<BenchResult> results;
    results.push_back(bench_lockfree_spsc(N));
    results.push_back(bench_mutex_ring(N));
    results.push_back(bench_mutex_queue(N));
    results.push_back(bench_condvar_queue(N));

    std::printf("  ─── Results ────────────────────────────────────────────────────\n\n");
    for (auto& r : results) print_result(r);

    // Summary comparison table
    std::printf("  ─── Summary (relative to lock-free SPSC) ──────────────────────\n\n");
    std::printf("  %-52s  %8s  %10s  %10s\n", "Contestant", "M msg/s", "p50 (ns)", "p99 (ns)");
    std::printf("  %s\n", std::string(85, '-').c_str());
    double base_tp = results[0].throughput_m;
    for (auto& r : results) {
        double ratio = r.throughput_m / base_tp;
        std::printf("  %-52s  %7.2f   %10llu  %10llu  (%.2fx)\n",
            r.name,
            r.throughput_m,
            (unsigned long long)r.p50,
            (unsigned long long)r.p99,
            ratio);
    }
    std::printf("\n═══════════════════════════════════════════════════════════════════\n\n");

    return 0;
}
