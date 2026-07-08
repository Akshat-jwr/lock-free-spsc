/**
 * lock_free_spsc/src/consumer.cpp
 * ==================================
 * Strategy Engine simulation — attaches to shared memory, reads
 * 10 million MarketEvent messages, validates sequence integrity,
 * and prints a latency histogram.
 *
 * Usage (in a SEPARATE terminal from producer):
 *   ./consumer
 *
 * The consumer validates every sequence number (detects drops/corruption),
 * measures per-message latency (now - event.timestamp_ns), and reports
 * p50/p95/p99/p99.9 latency percentiles at the end.
 */

#include "shm_ring_buffer.hpp"
#include "market_event.hpp"
#include "cpu_hints.hpp"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <iostream>
#include <vector>

// ─── Configuration (must match producer.cpp) ──────────────────────────────────
static constexpr size_t   kCapacity      = 4096;
static constexpr uint64_t kTotalMessages = 10'000'000ULL;
static const     char*    kShmName       = "/spsc_market_feed";

// ─── Latency histogram ────────────────────────────────────────────────────────
// We collect all per-message latencies and sort them for percentile reporting.
// In a real system you'd use a pre-allocated histogram array to avoid
// allocating during the hot loop. Here we trade accuracy for simplicity.
static std::vector<uint64_t> g_latencies;

// ─────────────────────────────────────────────────────────────────────────────

int main() {
    std::cout << "============================================\n"
              << "  Lock-Free SPSC Ring Buffer — CONSUMER\n"
              << "============================================\n"
              << "Expected messages : " << kTotalMessages << "\n"
              << "Ring capacity     : " << kCapacity << " slots\n"
              << "Shared memory     : " << kShmName << "\n\n";

    // Attach to the shared memory segment created by the producer.
    // ShmConsumer spins on the `ready` flag until Producer signals.
    ShmConsumer<MarketEvent, kCapacity> shm(kShmName);
    RingBuffer<MarketEvent, kCapacity>& ring = shm.ring();

    // Pre-allocate latency storage to avoid hot-loop allocations.
    g_latencies.reserve(kTotalMessages);

    const auto t_start = std::chrono::high_resolution_clock::now();

    MarketEvent event{};
    uint64_t    received      = 0;
    uint64_t    dropped       = 0;     // sequence gaps detected
    uint64_t    expected_seq  = 0;
    uint64_t    spin_count    = 0;     // times we spun on an empty buffer

    while (received < kTotalMessages) {
        if (ring.try_pop(event)) {
            // ── Sequence validation ──────────────────────────────────────
            // If we see a gap, a message was dropped or corrupted.
            // In a real system this is catastrophic — a missed tick could
            // mean trading on stale data.
            if (event.sequence != expected_seq) {
                dropped += (event.sequence - expected_seq);
                std::printf("[Consumer] WARNING: sequence gap! expected=%llu got=%llu\n",
                    static_cast<unsigned long long>(expected_seq),
                    static_cast<unsigned long long>(event.sequence));
            }
            expected_seq = event.sequence + 1;
            ++received;

            // ── Latency measurement ──────────────────────────────────────
            // Measure the time from when Producer stamped the event to now.
            // This includes the ring buffer transit time.
            const uint64_t now_ns = static_cast<uint64_t>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(
                    std::chrono::high_resolution_clock::now().time_since_epoch()
                ).count()
            );
            const uint64_t latency_ns = now_ns - event.timestamp_ns;
            g_latencies.push_back(latency_ns);

            // Heartbeat every million messages
            if (received % 1'000'000 == 0) {
                const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                    std::chrono::high_resolution_clock::now() - t_start
                ).count();
                std::printf("[Consumer] %6llu M received | %.1f M/sec | dropped: %llu\n",
                    static_cast<unsigned long long>(received / 1'000'000),
                    static_cast<double>(received) / static_cast<double>(elapsed) * 1e3 / 1e6,
                    static_cast<unsigned long long>(dropped));
            }
        } else {
            ++spin_count;
            cpu_pause(); // spin politely while buffer is empty
        }
    }

    const auto t_end   = std::chrono::high_resolution_clock::now();
    const auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
        t_end - t_start
    ).count();

    // ── Sort latencies for percentile calculation ─────────────────────────────
    std::sort(g_latencies.begin(), g_latencies.end());

    auto percentile = [&](double pct) -> uint64_t {
        const size_t idx = static_cast<size_t>(pct / 100.0 * g_latencies.size());
        return g_latencies[std::min(idx, g_latencies.size() - 1)];
    };

    // ── Results ───────────────────────────────────────────────────────────────
    std::printf("\n[Consumer] Done! Results:\n");
    std::printf("  Messages received : %llu\n",
        static_cast<unsigned long long>(received));
    std::printf("  Messages dropped  : %llu (%.4f%%)\n",
        static_cast<unsigned long long>(dropped),
        100.0 * static_cast<double>(dropped) / static_cast<double>(kTotalMessages));
    std::printf("  Total time        : %.3f ms\n", elapsed / 1e3);
    std::printf("  Throughput        : %.2f million msg/sec\n",
        static_cast<double>(received) / static_cast<double>(elapsed) * 1e3 / 1e6);
    std::printf("  Spin count        : %llu\n\n",
        static_cast<unsigned long long>(spin_count));

    std::printf("  ─── Latency Histogram ───────────────────\n");
    std::printf("  p50   : %7llu ns\n",  static_cast<unsigned long long>(percentile(50.0)));
    std::printf("  p75   : %7llu ns\n",  static_cast<unsigned long long>(percentile(75.0)));
    std::printf("  p95   : %7llu ns\n",  static_cast<unsigned long long>(percentile(95.0)));
    std::printf("  p99   : %7llu ns\n",  static_cast<unsigned long long>(percentile(99.0)));
    std::printf("  p99.9 : %7llu ns\n",  static_cast<unsigned long long>(percentile(99.9)));
    std::printf("  max   : %7llu ns\n",  static_cast<unsigned long long>(g_latencies.back()));
    std::printf("  ─────────────────────────────────────────\n");

    if (dropped == 0) {
        std::printf("\n  ✓ All %llu sequence numbers verified. Zero drops.\n\n",
            static_cast<unsigned long long>(received));
    } else {
        std::printf("\n  ✗ WARNING: %llu messages dropped or corrupted!\n\n",
            static_cast<unsigned long long>(dropped));
    }

    return (dropped == 0) ? 0 : 1;
}
