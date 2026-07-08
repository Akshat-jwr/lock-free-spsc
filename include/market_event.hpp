#pragma once
/**
 * lock_free_spsc/include/market_event.hpp
 * =========================================
 * The "message" type passed between the Feed Handler (Producer) and
 * the Strategy Engine (Consumer). This represents one normalized market
 * data tick from an exchange.
 *
 * ─── DESIGN DECISIONS ─────────────────────────────────────────────────────
 *
 * 1. TRIVIALLY COPYABLE
 *    The struct has no virtual functions, no internal pointers, and a trivial
 *    destructor. This is MANDATORY for shared-memory safety. When the Producer
 *    writes `slots_[i] = event`, the CPU copies the raw bytes. On the Consumer
 *    side, those same bytes are read. No constructors or destructors run in
 *    the middle of a hot loop — that would be far too slow.
 *
 * 2. CACHE LINE ALIGNED (64 bytes)
 *    alignas(64) ensures each MarketEvent starts at a 64-byte boundary.
 *    Combined with sizeof(MarketEvent) == 64, each event occupies EXACTLY
 *    ONE cache line. This means:
 *      - No two events ever share a cache line.
 *      - When the CPU fetches one event, it fetches exactly that event.
 *      - No false sharing between adjacent slots in the ring buffer.
 *
 * 3. THE `sequence` FIELD
 *    A monotonically-increasing counter written by the Producer and validated
 *    by the Consumer. If the Consumer ever sees sequence[n] != sequence[n-1]+1,
 *    it means a message was dropped or corrupted. This is our integrity check —
 *    the equivalent of a TCP sequence number, but in shared memory.
 *
 * 4. THE `timestamp_ns` FIELD
 *    Written by the Producer at push time using a high-resolution clock.
 *    The Consumer reads this after popping and calculates:
 *        latency = now() - event.timestamp_ns
 *    This gives end-to-end message latency in nanoseconds.
 */

#include <cstdint>
#include <cstring>

// ─────────────────────────────────────────────────────────────────────────────

struct alignas(64) MarketEvent {
    // ── Metadata (16 bytes) ────────────────────────────────────────────────
    uint64_t sequence;      ///< Monotonically increasing. Used for integrity validation.
    uint64_t timestamp_ns;  ///< Nanoseconds since epoch when Producer wrote this event.

    // ── Pricing data (16 bytes) ────────────────────────────────────────────
    double   bid_price;     ///< Best bid price (e.g., 175.34)
    double   ask_price;     ///< Best ask price (e.g., 175.36)

    // ── Size data (8 bytes) ────────────────────────────────────────────────
    uint32_t bid_qty;       ///< Shares/contracts available at bid_price
    uint32_t ask_qty;       ///< Shares/contracts available at ask_price

    // ── Instrument identifier (8 bytes) ───────────────────────────────────
    char     symbol[8];     ///< Null-padded ticker symbol, e.g. "AAPL\0\0\0\0"

    // ── Explicit padding to reach 64 bytes (16 bytes) ─────────────────────
    // Calculated: 8+8 + 8+8 + 4+4 + 8 = 48 bytes of fields.
    // Adding 16 bytes of padding → 64 bytes = 1 cache line exactly.
    // This padding may be used in future for flags, venue ID, etc.
    char     _reserved[16];

    // ── Factory helper ─────────────────────────────────────────────────────
    /**
     * Create a synthetic MarketEvent for testing/benchmarking.
     * In a real feed handler, this would be populated by the parser.
     */
    static MarketEvent make(uint64_t seq, uint64_t ts_ns) noexcept {
        MarketEvent e{};
        e.sequence     = seq;
        e.timestamp_ns = ts_ns;
        e.bid_price    = 175.00 + static_cast<double>(seq % 100) * 0.01;
        e.ask_price    = e.bid_price + 0.02;
        e.bid_qty      = static_cast<uint32_t>(100 + seq % 900);
        e.ask_qty      = static_cast<uint32_t>(50  + seq % 450);
        std::memcpy(e.symbol, "AAPL    ", 8); // 8-char padded symbol
        return e;
    }
};

// Compile-time guarantee: if this fails, adjust the _reserved padding.
static_assert(sizeof(MarketEvent) == 64,
    "MarketEvent must be exactly 64 bytes (one cache line). "
    "Adjust _reserved[] padding if fields change.");

static_assert(alignof(MarketEvent) == 64,
    "MarketEvent must be 64-byte aligned for cache-line isolation.");
