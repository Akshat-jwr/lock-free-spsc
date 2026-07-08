/**
 * lock_free_spsc/src/producer.cpp
 * ==================================
 * Feed Handler simulation — creates shared memory, writes 10 million
 * MarketEvent messages as fast as possible.
 *
 * Usage:
 *   Terminal 1: ./producer
 *   Terminal 2: ./consumer   (start within a few seconds)
 *
 * The producer writes messages forever (or up to kTotalMessages) and
 * prints a throughput report when done. It then waits a moment for the
 * consumer to drain the remaining messages before cleaning up.
 */

#include "shm_ring_buffer.hpp"
#include "market_event.hpp"
#include "cpu_hints.hpp"

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <thread>
#include <iostream>

// ─── Configuration ────────────────────────────────────────────────────────────
static constexpr size_t   kCapacity      = 4096;          // Must be power of two
static constexpr uint64_t kTotalMessages = 10'000'000ULL; // 10 million
static const     char*    kShmName       = "/spsc_market_feed";

// ─────────────────────────────────────────────────────────────────────────────

int main() {
    std::cout << "============================================\n"
              << "  Lock-Free SPSC Ring Buffer — PRODUCER\n"
              << "============================================\n"
              << "Total messages : " << kTotalMessages << "\n"
              << "Ring capacity  : " << kCapacity << " slots\n"
              << "Slot size      : " << sizeof(MarketEvent) << " bytes\n"
              << "Shared memory  : " << kShmName << "\n\n";

    // Create the shared memory segment and construct the ring buffer in it.
    ShmProducer<MarketEvent, kCapacity> shm(kShmName);
    RingBuffer<MarketEvent, kCapacity>& ring = shm.ring();

    // Track timing for throughput calculation
    const auto t_start = std::chrono::high_resolution_clock::now();

    uint64_t pushed     = 0;
    uint64_t spin_count = 0; // how many times we had to wait (buffer was full)

    while (pushed < kTotalMessages) {
        // Build the market event — in a real feed handler, this would come
        // from a parsed exchange packet, not a synthetic factory.
        const auto now_ns = static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::high_resolution_clock::now().time_since_epoch()
            ).count()
        );
        const MarketEvent event = MarketEvent::make(pushed, now_ns);

        // Non-blocking push: spin if the ring is full (Consumer is slow).
        // In HFT, you might drop messages instead of spinning, to avoid
        // blocking the feed handler from processing newer data.
        if (ring.try_push(event)) {
            ++pushed;
        } else {
            ++spin_count;
            // PAUSE: tells the x86 CPU "I am in a spin-wait loop".
            // Benefits:
            //   1. Reduces power consumption
            //   2. Reduces branch-misprediction penalties
            //   3. On HyperThreaded CPUs, yields execution slots to the
            //      sibling thread sharing the physical core
            cpu_pause();
        }

        // Print a heartbeat every million messages
        if (pushed % 1'000'000 == 0) {
            const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::high_resolution_clock::now() - t_start
            ).count();
            std::printf("[Producer] %6llu M messages | %.1f M/sec | ring fill: %zu/%zu\n",
                static_cast<unsigned long long>(pushed / 1'000'000),
                static_cast<double>(pushed) / static_cast<double>(elapsed) * 1e3 / 1e6,
                ring.size(), kCapacity
            );
        }
    }

    const auto t_end   = std::chrono::high_resolution_clock::now();
    const auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
        t_end - t_start
    ).count();

    std::printf("\n[Producer] Done! Results:\n");
    std::printf("  Messages pushed : %llu\n",
        static_cast<unsigned long long>(pushed));
    std::printf("  Total time      : %.3f ms\n", elapsed / 1e3);
    std::printf("  Throughput      : %.2f million msg/sec\n",
        static_cast<double>(pushed) / static_cast<double>(elapsed) * 1e3 / 1e6);
    std::printf("  Spin count      : %llu (%.2f%% of pushes)\n\n",
        static_cast<unsigned long long>(spin_count),
        100.0 * static_cast<double>(spin_count) /
            static_cast<double>(pushed + spin_count));

    // Wait for Consumer to drain remaining messages before destructing shm
    std::cout << "[Producer] Waiting for consumer to drain...\n";
    while (!ring.empty()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    std::cout << "[Producer] Ring is empty. Cleaning up.\n";

    // ShmProducer destructor calls shm_unlink, munmap, close.
    return 0;
}
