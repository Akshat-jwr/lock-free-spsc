/**
 * lock_free_spsc/tests/test_ring_buffer.cpp
 * ==========================================
 * Unit tests for RingBuffer<T, Capacity>.
 *
 * Tests are intentionally written WITHOUT any external testing framework
 * (no GoogleTest, no Catch2). Each test is a plain function that calls
 * ASSERT_TRUE / ASSERT_EQ and aborts on first failure. This keeps the
 * project completely dependency-free while still being verifiable.
 *
 * Test plan:
 *   [T01] Basic push and pop (single element)
 *   [T02] FIFO ordering (multiple elements)
 *   [T03] Empty buffer detection
 *   [T04] Full buffer detection
 *   [T05] try_push returns false when full (no overwrite)
 *   [T06] try_pop returns false when empty
 *   [T07] Wraparound: push > Capacity total elements, verify wrap
 *   [T08] Fill → drain → refill (multiple cycles)
 *   [T09] Size() consistency
 *   [T10] Two-thread concurrent producer/consumer (correctness under load)
 */

#include "ring_buffer.hpp"
#include "market_event.hpp"
#include "cpu_hints.hpp"

#include <atomic>
#include <cassert>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <thread>
#include <vector>

// ─── Test infrastructure ──────────────────────────────────────────────────────

static int g_tests_run    = 0;
static int g_tests_passed = 0;

#define ASSERT_TRUE(cond) do { \
    if (!(cond)) { \
        std::printf("  FAIL: %s:%d — ASSERT_TRUE(%s)\n", __FILE__, __LINE__, #cond); \
        std::abort(); \
    } \
} while(0)

#define ASSERT_EQ(a, b) do { \
    auto _a = (a); auto _b = (b); \
    if (_a != _b) { \
        std::printf("  FAIL: %s:%d — ASSERT_EQ(%s, %s) → (%lld != %lld)\n", \
            __FILE__, __LINE__, #a, #b, (long long)_a, (long long)_b); \
        std::abort(); \
    } \
} while(0)

void begin_test(const char* name) {
    ++g_tests_run;
    std::printf("  [T%02d] %s ... ", g_tests_run, name);
}

void pass_test() {
    ++g_tests_passed;
    std::printf("PASS\n");
}

// ─────────────────────────────────────────────────────────────────────────────
// [T01] Basic push and pop
// ─────────────────────────────────────────────────────────────────────────────
void test_basic_push_pop() {
    begin_test("Basic push and pop");

    RingBuffer<int, 8> ring;
    ASSERT_TRUE(ring.try_push(42));

    int out = 0;
    ASSERT_TRUE(ring.try_pop(out));
    ASSERT_EQ(out, 42);

    pass_test();
}

// ─────────────────────────────────────────────────────────────────────────────
// [T02] FIFO ordering
// ─────────────────────────────────────────────────────────────────────────────
void test_fifo_ordering() {
    begin_test("FIFO ordering (8 elements)");

    RingBuffer<int, 16> ring;
    for (int i = 0; i < 8; ++i) ASSERT_TRUE(ring.try_push(i));

    for (int i = 0; i < 8; ++i) {
        int out = -1;
        ASSERT_TRUE(ring.try_pop(out));
        ASSERT_EQ(out, i);
    }

    pass_test();
}

// ─────────────────────────────────────────────────────────────────────────────
// [T03] Empty detection
// ─────────────────────────────────────────────────────────────────────────────
void test_empty_detection() {
    begin_test("Empty buffer detection");

    RingBuffer<int, 4> ring;
    ASSERT_TRUE(ring.empty());
    ASSERT_EQ(ring.size(), 0u);

    (void)ring.try_push(1);

    ASSERT_TRUE(!ring.empty());
    ASSERT_EQ(ring.size(), 1u);

    int x;
    (void)ring.try_pop(x);
    ASSERT_TRUE(ring.empty());
    ASSERT_EQ(ring.size(), 0u);

    pass_test();
}

// ─────────────────────────────────────────────────────────────────────────────
// [T04] Full detection
// ─────────────────────────────────────────────────────────────────────────────
void test_full_detection() {
    begin_test("Full buffer detection");

    RingBuffer<int, 4> ring;
    // Capacity = 4, but can only hold 4 items max
    ASSERT_TRUE(ring.try_push(1));
    ASSERT_TRUE(ring.try_push(2));
    ASSERT_TRUE(ring.try_push(3));
    ASSERT_TRUE(ring.try_push(4));
    ASSERT_TRUE(ring.full());
    ASSERT_EQ(ring.size(), 4u);

    pass_test();
}

// ─────────────────────────────────────────────────────────────────────────────
// [T05] try_push returns false when full — no overwrite
// ─────────────────────────────────────────────────────────────────────────────
void test_push_when_full() {
    begin_test("try_push returns false when full (no data loss)");

    RingBuffer<int, 4> ring;
    ASSERT_TRUE(ring.try_push(10));
    ASSERT_TRUE(ring.try_push(20));
    ASSERT_TRUE(ring.try_push(30));
    ASSERT_TRUE(ring.try_push(40));

    // 5th push should fail — buffer full
    ASSERT_TRUE(!ring.try_push(99));

    // Pop all four — ensure 99 was NOT written
    int out;
    (void)ring.try_pop(out); ASSERT_EQ(out, 10);
    (void)ring.try_pop(out); ASSERT_EQ(out, 20);
    (void)ring.try_pop(out); ASSERT_EQ(out, 30);
    (void)ring.try_pop(out); ASSERT_EQ(out, 40);

    pass_test();
}

// ─────────────────────────────────────────────────────────────────────────────
// [T06] try_pop returns false when empty
// ─────────────────────────────────────────────────────────────────────────────
void test_pop_when_empty() {
    begin_test("try_pop returns false when empty");

    RingBuffer<int, 4> ring;
    int out = 999;
    ASSERT_TRUE(!ring.try_pop(out));
    ASSERT_EQ(out, 999); // output should be unchanged on false return

    pass_test();
}

// ─────────────────────────────────────────────────────────────────────────────
// [T07] Wraparound: push more than Capacity total elements
// ─────────────────────────────────────────────────────────────────────────────
void test_wraparound() {
    begin_test("Wraparound (interleaved push/pop over 3x capacity)");

    // Capacity = 8, push/pop 24 elements (3 complete loops around the array)
    RingBuffer<int, 8> ring;
    constexpr int kRounds = 24;

    for (int i = 0; i < kRounds; ++i) {
        ASSERT_TRUE(ring.try_push(i * 10));

        int out = -1;
        ASSERT_TRUE(ring.try_pop(out));
        ASSERT_EQ(out, i * 10);
    }

    // Buffer should be empty after all rounds
    ASSERT_TRUE(ring.empty());
    pass_test();
}

// ─────────────────────────────────────────────────────────────────────────────
// [T08] Fill → drain → refill (multiple cycles)
// ─────────────────────────────────────────────────────────────────────────────
void test_fill_drain_cycles() {
    begin_test("Fill → drain → refill (5 cycles)");

    RingBuffer<int, 8> ring;

    for (int cycle = 0; cycle < 5; ++cycle) {
        // Fill completely
        for (int i = 0; i < 8; ++i) {
            ASSERT_TRUE(ring.try_push(cycle * 100 + i));
        }
        ASSERT_TRUE(ring.full());

        // Drain completely
        for (int i = 0; i < 8; ++i) {
            int out = -1;
            ASSERT_TRUE(ring.try_pop(out));
            ASSERT_EQ(out, cycle * 100 + i);
        }
        ASSERT_TRUE(ring.empty());
    }

    pass_test();
}

// ─────────────────────────────────────────────────────────────────────────────
// [T09] size() consistency
// ─────────────────────────────────────────────────────────────────────────────
void test_size_consistency() {
    begin_test("size() consistency through push/pop sequence");

    RingBuffer<int, 16> ring;
    ASSERT_EQ(ring.size(), 0u);

    for (size_t i = 1; i <= 16; ++i) {
        (void)ring.try_push(static_cast<int>(i));
        ASSERT_EQ(ring.size(), i);
    }
    for (size_t i = 15; i >= 1; --i) {
        int x; (void)ring.try_pop(x);
        ASSERT_EQ(ring.size(), i);
        if (i == 1) break; // avoid underflow in size_t loop
    }
    int x; (void)ring.try_pop(x);
    ASSERT_EQ(ring.size(), 0u);

    pass_test();
}

// ─────────────────────────────────────────────────────────────────────────────
// [T10] Two-thread concurrent correctness (10 million messages)
// ─────────────────────────────────────────────────────────────────────────────
void test_concurrent_correctness() {
    begin_test("Two-thread SPSC correctness (1M messages, sequence check)");

    static constexpr size_t   kCap  = 4096;
    static constexpr uint64_t kMsgs = 1'000'000ULL;

    RingBuffer<uint64_t, kCap> ring;
    std::atomic<bool> producer_done{false};
    uint64_t received = 0;
    bool     ok       = true;

    // Producer thread
    std::thread producer([&]() {
        for (uint64_t i = 0; i < kMsgs; ++i) {
            while (!ring.try_push(i)) {
                cpu_pause();
            }
        }
        producer_done.store(true, std::memory_order_release);
    });

    // Consumer (runs on main thread)
    uint64_t expected = 0;
    while (expected < kMsgs) {
        uint64_t val;
        if (ring.try_pop(val)) {
            if (val != expected) {
                std::printf("\n  SEQUENCE ERROR: expected %llu got %llu",
                    (unsigned long long)expected,
                    (unsigned long long)val);
                ok = false;
            }
            ++expected;
            ++received;
        } else {
            cpu_pause();
        }
    }

    producer.join();

    ASSERT_EQ(received, kMsgs);
    ASSERT_TRUE(ok);
    ASSERT_TRUE(ring.empty());

    pass_test();
}

// ─────────────────────────────────────────────────────────────────────────────
// [T11] MarketEvent round-trip integrity
// ─────────────────────────────────────────────────────────────────────────────
void test_market_event_roundtrip() {
    begin_test("MarketEvent round-trip (struct fields preserved)");

    RingBuffer<MarketEvent, 64> ring;

    const MarketEvent original = MarketEvent::make(12345, 9876543210ULL);
    ASSERT_TRUE(ring.try_push(original));

    MarketEvent received{};
    ASSERT_TRUE(ring.try_pop(received));

    ASSERT_EQ(received.sequence,     original.sequence);
    ASSERT_EQ(received.timestamp_ns, original.timestamp_ns);
    ASSERT_EQ(received.bid_qty,      original.bid_qty);
    ASSERT_EQ(received.ask_qty,      original.ask_qty);

    pass_test();
}

// ─────────────────────────────────────────────────────────────────────────────
// main
// ─────────────────────────────────────────────────────────────────────────────
int main() {
    std::printf("================================================\n");
    std::printf("  Lock-Free SPSC Ring Buffer — Unit Tests\n");
    std::printf("================================================\n\n");

    test_basic_push_pop();
    test_fifo_ordering();
    test_empty_detection();
    test_full_detection();
    test_push_when_full();
    test_pop_when_empty();
    test_wraparound();
    test_fill_drain_cycles();
    test_size_consistency();
    test_concurrent_correctness();
    test_market_event_roundtrip();

    std::printf("\n================================================\n");
    std::printf("  Results: %d / %d tests passed\n", g_tests_passed, g_tests_run);
    std::printf("================================================\n");

    return (g_tests_passed == g_tests_run) ? 0 : 1;
}
