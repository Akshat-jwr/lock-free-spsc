#pragma once
/**
 * lock_free_spsc/include/ring_buffer.hpp
 * ========================================
 * Lock-Free Single-Producer Single-Consumer (SPSC) Ring Buffer
 *
 * ─── WHY SPSC? ────────────────────────────────────────────────────────────────
 *   Multi-Producer Multi-Consumer (MPMC) queues require Compare-And-Swap (CAS)
 *   loops — expensive because two producers may race on the same slot.
 *   In HFT, the architecture is almost always ONE feed handler → ONE strategy.
 *   SPSC is sufficient, and its guarantee (no CAS, just stores/loads) is far
 *   cheaper on modern CPUs.
 *
 * ─── THE CORE INVARIANT ───────────────────────────────────────────────────────
 *   write_idx_ is written EXCLUSIVELY by the Producer.
 *   read_idx_  is written EXCLUSIVELY by the Consumer.
 *
 *   Because of this single-writer invariant, each thread reads its OWN index
 *   with memory_order_relaxed (no need for expensive fences — nobody else
 *   is modifying it). But when reading the OTHER thread's index, we must
 *   synchronize with memory_order_acquire.
 *
 * ─── MONOTONICALLY GROWING INDICES ───────────────────────────────────────────
 *   Both indices grow from 0 → ∞ (never wrapping). The slot accessed is:
 *       slot = index & (Capacity - 1)   (fast bitwise AND, not slow modulo)
 *
 *   This elegantly solves the "full vs empty ambiguity" present in naive
 *   ring buffers where both states look like read_idx == write_idx.
 *   With monotonic indices:
 *       empty : write_idx == read_idx
 *       full  : write_idx - read_idx == Capacity
 *
 * ─── ACQUIRE / RELEASE MEMORY ORDERING ───────────────────────────────────────
 *   Producer side:
 *     (1) slots_[wIdx & mask] = item;                    ← write data
 *     (2) write_idx_.store(wIdx+1, memory_order_release) ← PUBLISH pointer
 *
 *   Consumer side:
 *     (3) write_idx_.load(memory_order_acquire)           ← SEE pointer
 *     (4) item = slots_[rIdx & mask];                    ← read data
 *
 *   The RELEASE in (2) guarantees: "everything written before me (step 1)
 *   is visible to whoever ACQUIRES me." The ACQUIRE in (3) guarantees:
 *   "I can now safely observe all writes that happened before the matching
 *   release." This is the exact guarantee a mutex provides — without any
 *   kernel involvement or system call.
 *
 * ─── ARM64 vs x86 ISA — WHAT ACQUIRE/RELEASE ACTUALLY COMPILES TO ─────────
 *
 *   C++ memory_order is an abstract model. The actual cost depends entirely
 *   on the ISA's hardware memory model:
 *
 *   ┌─────────────────────┬──────────────────────────────┬──────────────────────────────┐
 *   │ C++ operation       │ x86-64 (TSO)                 │ ARM64 (weaker model)         │
 *   ├─────────────────────┼──────────────────────────────┼──────────────────────────────┤
 *   │ acquire load        │ plain MOV (free — TSO        │ LDAR (Load-Acquire) — real   │
 *   │                     │ guarantees loads don't pass  │ hardware barrier; prevents   │
 *   │                     │ prior loads/stores)          │ reordering with later loads) │
 *   ├─────────────────────┼──────────────────────────────┼──────────────────────────────┤
 *   │ release store       │ plain MOV + compiler fence   │ STLR (Store-Release) — real  │
 *   │                     │ (TSO guarantees stores are   │ hardware barrier; prevents   │
 *   │                     │ observed in program order)   │ reordering with earlier      │
 *   │                     │                              │ stores)                      │
 *   ├─────────────────────┼──────────────────────────────┼──────────────────────────────┤
 *   │ seq_cst fence       │ MFENCE (expensive)           │ DMB ISH (expensive)          │
 *   └─────────────────────┴──────────────────────────────┴──────────────────────────────┘
 *
 *   Key implication: on x86, acquire-release atomics are ZERO COST at runtime
 *   (handled entirely by the TSO hardware). On ARM64, LDAR/STLR carry a real
 *   barrier cost (~2–5 cycles each). The benchmark on Apple M1 INCLUDES this
 *   ARM64 barrier overhead — the same code on x86 would be faster still.
 *
 *   We deliberately avoid memory_order_seq_cst (which would emit MFENCE on
 *   x86 and DMB ISH on ARM64 — far more expensive) by using the minimal
 *   sufficient ordering: acquire on loads that observe another thread's index,
 *   release on stores that publish an updated index.
 *
 *   This code is fully portable: the abstraction is correct on all conforming
 *   C++20 implementations regardless of ISA. The ISA column above is an
 *   implementation detail, not a portability concern.
 *
 * ─── CACHE LINE ISOLATION (defeating False Sharing) ──────────────────────────
 *   A CPU cache line is 64 bytes. If write_idx_ and read_idx_ sit on the
 *   same cache line, every time Core 0 (Producer) updates write_idx_, the
 *   hardware invalidates that cache line on Core 1 (Consumer), forcing a
 *   round-trip to L3 cache — even though Core 1 only cares about read_idx_.
 *   This "false sharing" can degrade throughput by 3–7x.
 *
 *   Fix: alignas(64) forces each index onto a DEDICATED 64-byte cache line.
 *   Now Core 0 and Core 1 own entirely separate cache lines with no
 *   interference. The explicit char padding arrays make this layout visible
 *   in sizeof() inspections and static_asserts.
 * --- WHY NOT volatile? -------------------------------------------------------
 *   A common misconception: "use volatile for inter-thread communication."
 *   volatile only prevents the COMPILER from caching a value in a register.
 *   It gives ZERO hardware ordering guarantees. On ARM64, without LDAR/STLR,
 *   the CPU itself can freely reorder loads and stores across cores. Two threads
 *   communicating via volatile would see each other's writes in arbitrary order.
 *
 *   std::atomic with the appropriate memory_order is the correct tool:
 *     - Ordering guarantee at the C++ abstract machine level.
 *     - Compiler translates to the correct ISA barrier (LDAR/STLR on ARM64;
 *       plain MOV on x86 TSO; volatile would emit neither).
 *   volatile is for memory-mapped I/O device registers — not for IPC/ITC.
 *
 * --- INDEX TYPE: why size_t, and is overflow safe? ---------------------------
 *   Indices are size_t (platform pointer width: 64-bit on x86-64 and ARM64).
 *   On all relevant HFT targets (64-bit Linux servers, Apple Silicon),
 *   size_t == uint64_t.
 *
 *   Overflow at 20M messages/sec: 2^64 / 20,000,000 ~= 29,000 years. Safe.
 *
 *   On a 32-bit build: indices wrap at 2^32. The subtraction
 *   (write_idx_ - read_idx_) is still correct under two's-complement
 *   wraparound as long as occupancy <= Capacity (the full check ensures this).
 *   For strict portability, use uint64_t explicitly.
 *
 * --- CACHE LINE SIZE: why 64, not std::hardware_destructive_interference_size?
 *   C++17 introduced std::hardware_destructive_interference_size for portability.
 *   We use the literal 64 because:
 *     1. All x86-64 and ARM64 hardware uses 64-byte cache lines.
 *     2. Apple clang raises -Wgnu-static-assert if the constant is used in
 *        static_assert (it is not constexpr in all implementations).
 *     3. Hardcoding 64 with explicit static_asserts is the established pattern
 *        in production code (Folly, LMAX Disruptor, Linux kernel).
 *   For IBM POWER (128-byte cache lines), change kCacheLineBytes to 128.
 */

#include <atomic>
#include <cassert>
#include <cstddef>
#include <type_traits>

// ─────────────────────────────────────────────────────────────────────────────

template <typename T, size_t Capacity>
class RingBuffer {
    // ── Compile-time checks ──────────────────────────────────────────────────
    static_assert(
        (Capacity & (Capacity - 1)) == 0,
        "Capacity must be a power of two. "
        "This allows replacing the slow modulo (%) with fast bitwise AND (&).");
    static_assert(
        Capacity >= 2,
        "Capacity must be at least 2. "
        "A 1-slot buffer cannot distinguish 'full' from 'empty'.");
    static_assert(
        std::is_trivially_copyable_v<T>,
        "T must be trivially copyable for safe placement in shared memory. "
        "Avoid types with virtual functions, non-trivial destructors, or "
        "internal pointers — those are meaningless across process boundaries.");

public:
    // ── Public constants ─────────────────────────────────────────────────────
    static constexpr size_t kCapacity       = Capacity;
    static constexpr size_t kCacheLineBytes = 64;   // x86-64 / Apple Silicon
    static constexpr size_t kMask           = Capacity - 1; // for fast AND-wrap

    // ── Constructor / Destructor ─────────────────────────────────────────────
    RingBuffer() noexcept {
        // In shared memory scenarios (placement new), memory is zeroed by
        // ftruncate(). We still initialize explicitly for stack/heap use.
        write_idx_.store(0, std::memory_order_relaxed);
        read_idx_.store(0, std::memory_order_relaxed);
    }

    // This object must NOT be copied or moved. It lives in a specific memory
    // address (shared memory) that is mapped identically in both processes.
    // A copy would be a brand-new object at a different address — useless for IPC.
    RingBuffer(const RingBuffer&)            = delete;
    RingBuffer& operator=(const RingBuffer&) = delete;
    RingBuffer(RingBuffer&&)                 = delete;
    RingBuffer& operator=(RingBuffer&&)      = delete;

    // ─────────────────────────────────────────────────────────────────────────
    // try_push — PRODUCER THREAD ONLY
    // ─────────────────────────────────────────────────────────────────────────
    /**
     * Attempts to enqueue one item. Non-blocking: returns immediately.
     *
     * @param item  The item to enqueue (copied into the ring buffer slot).
     * @return      true  on success; false if the buffer is currently full.
     *
     * Call site pattern (producer spin loop):
     *   while (!ring.try_push(event)) {
     *       __builtin_ia32_pause();  // x86 PAUSE hint — polite spinning
     *   }
     */
    [[nodiscard]] bool try_push(const T& item) noexcept {
        // ① Read OUR OWN write index.
        //   memory_order_relaxed: No other thread ever writes write_idx_,
        //   so we don't need any synchronization guarantee on this load.
        const size_t wIdx = write_idx_.load(std::memory_order_relaxed);

        // ② Full check: the buffer is full when the Consumer is exactly
        //   `Capacity` slots behind us. We ACQUIRE read_idx_ to observe
        //   the Consumer's latest committed pop. Without acquire here,
        //   the CPU/compiler could use a stale cached value of read_idx_,
        //   causing us to incorrectly think we're full and spin forever.
        if (wIdx - read_idx_.load(std::memory_order_acquire) == Capacity) {
            return false; // Buffer full — caller decides to spin, drop, or back off
        }

        // ③ Write the payload into the correct slot.
        //   The bitwise AND maps the ever-growing index to [0, Capacity-1].
        slots_[wIdx & kMask] = item;

        // ④ RELEASE the updated write index.
        //   This is THE synchronization point. The release fence says:
        //   "Every memory write that occurred before this store — including
        //    the slots_ write in ③ — is now visible to any thread that
        //    subsequently ACQUIRES write_idx_."
        //   The Consumer does exactly that in try_pop's ② step below.
        write_idx_.store(wIdx + 1, std::memory_order_release);
        return true;
    }

    // ─────────────────────────────────────────────────────────────────────────
    // try_pop — CONSUMER THREAD ONLY
    // ─────────────────────────────────────────────────────────────────────────
    /**
     * Attempts to dequeue one item. Non-blocking: returns immediately.
     *
     * @param item  Output parameter — filled with the dequeued item on success.
     * @return      true  on success; false if the buffer is currently empty.
     *
     * Call site pattern (consumer spin loop):
     *   while (!ring.try_pop(event)) {
     *       __builtin_ia32_pause();
     *   }
     *   process(event);
     */
    [[nodiscard]] bool try_pop(T& item) noexcept {
        // ① Read OUR OWN read index with relaxed ordering.
        //   Only the Consumer ever writes read_idx_, so relaxed is safe.
        const size_t rIdx = read_idx_.load(std::memory_order_relaxed);

        // ② Empty check: ACQUIRE write_idx_.
        //   If write_idx_ == rIdx, the Producer hasn't published anything new.
        //   The ACQUIRE pairs with the Producer's RELEASE in try_push ④:
        //   if we see write_idx_ > rIdx, we are GUARANTEED to also see the
        //   data written in try_push ③. Without this acquire, the CPU could
        //   speculate and read stale data from the slot even though write_idx_
        //   appears updated. Acquire prevents this reordering.
        if (rIdx == write_idx_.load(std::memory_order_acquire)) {
            return false; // Buffer empty
        }

        // ③ Read the payload. Safe because the acquire in ② guarantees
        //   the Producer's slots_ write is visible here.
        item = slots_[rIdx & kMask];

        // ④ RELEASE the updated read index.
        //   Signals to the Producer that this slot is now free to be reused.
        //   The Producer acquires read_idx_ in try_push ② to check for fullness.
        read_idx_.store(rIdx + 1, std::memory_order_release);
        return true;
    }

    // ── Diagnostic helpers ────────────────────────────────────────────────────
    // These are approximate when observed from outside the SPSC pair;
    // use them only for monitoring, never for control flow in production.

    [[nodiscard]] bool   empty()    const noexcept { return size() == 0; }
    [[nodiscard]] bool   full()     const noexcept { return size() == Capacity; }
    [[nodiscard]] size_t size()     const noexcept {
        const size_t w = write_idx_.load(std::memory_order_acquire);
        const size_t r = read_idx_.load(std::memory_order_acquire);
        return w - r; // monotonic indices: subtraction gives exact occupancy
    }
    static constexpr size_t capacity() noexcept { return Capacity; }

private:
    // ── Data storage ──────────────────────────────────────────────────────────
    // Placed first in the struct (lowest address offset). For large Capacity,
    // this array occupies many cache lines, naturally separating it from the
    // indices that follow it.
    T slots_[Capacity];

    // ── Producer-owned write index ────────────────────────────────────────────
    // alignas(64): This member is forced to start at a 64-byte boundary.
    // ONLY Core 0 (Producer) ever writes this variable. So only Core 0's
    // cache lines are invalidated on each update — Core 1 is unaffected.
    alignas(kCacheLineBytes) std::atomic<size_t> write_idx_{0};

    // Explicit tail padding: ensures write_idx_ fills its entire 64-byte
    // cache line, so the next member (read_idx_) cannot share it even if
    // a future compiler changes alignment rules.
    // Size = 64 - 8 (atomic<size_t>) = 56 bytes.
    [[maybe_unused]] char _write_pad[kCacheLineBytes - sizeof(std::atomic<size_t>)];

    // ── Consumer-owned read index ─────────────────────────────────────────────
    // ONLY Core 1 (Consumer) ever writes this variable. Lives on its own
    // dedicated cache line — invisible to Core 0's write traffic.
    alignas(kCacheLineBytes) std::atomic<size_t> read_idx_{0};

    [[maybe_unused]] char _read_pad[kCacheLineBytes - sizeof(std::atomic<size_t>)];
};
