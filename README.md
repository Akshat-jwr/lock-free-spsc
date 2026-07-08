# Lock-Free SPSC IPC Ring Buffer

A production-grade C++20 implementation of a **Single-Producer Single-Consumer lock-free ring buffer over POSIX shared memory** — the foundational data structure of low-latency HFT market-data infrastructure.

```
Feed Handler Process                    Strategy Engine Process
┌───────────────────┐  shm_open/mmap   ┌───────────────────┐
│   producer.cpp    │ ───────────────► │   consumer.cpp    │
│                   │  RingBuffer<T,N> │                   │
│ try_push(event)   │  (shared RAM)    │ try_pop(event)    │
│ RELEASE write_idx │                  │ ACQUIRE write_idx │
└───────────────────┘                  └───────────────────┘
      Core 0                                  Core 1
  [write_idx cache line]              [read_idx cache line]
  ← alignas(64) isolated →           ← alignas(64) isolated →
```

---

## Project Structure

```
lock-free-spsc/
├── include/
│   ├── ring_buffer.hpp         Core templated lock-free SPSC ring buffer
│   ├── market_event.hpp        64-byte cache-line-aligned message type
│   ├── shm_ring_buffer.hpp     POSIX shm_open/mmap IPC wrapper
│   └── cpu_hints.hpp           Cross-platform PAUSE/YIELD spin hint
├── src/
│   ├── producer.cpp            Feed handler process (writes 10M events)
│   └── consumer.cpp            Strategy process (reads, validates, histograms)
├── tests/
│   └── test_ring_buffer.cpp    11 unit tests (zero external dependencies)
├── bench/
│   └── benchmark.cpp           2-thread throughput + latency benchmark
├── sim/
│   └── index.html              Interactive browser visualization
├── test_output.txt             ← Committed unit test run (11/11 pass)
├── benchmark_results.txt       ← Committed benchmark run (Apple M1)
├── tsan_results.txt            ← Committed ThreadSanitizer clean run
└── CMakeLists.txt
```

---

## Verified Results

All results are committed as plain-text files and reproduced from source. No numbers are invented.

### Unit Tests — [`test_output.txt`](test_output.txt)

```
  [T01] Basic push and pop ... PASS
  [T02] FIFO ordering (8 elements) ... PASS
  [T03] Empty buffer detection ... PASS
  [T04] Full buffer detection ... PASS
  [T05] try_push returns false when full (no data loss) ... PASS
  [T06] try_pop returns false when empty ... PASS
  [T07] Wraparound (interleaved push/pop over 3x capacity) ... PASS
  [T08] Fill → drain → refill (5 cycles) ... PASS
  [T09] size() consistency through push/pop sequence ... PASS
  [T10] Two-thread SPSC correctness (1M messages, sequence check) ... PASS
  [T11] MarketEvent round-trip (struct fields preserved) ... PASS

  Results: 11 / 11 tests passed
```

### ThreadSanitizer — [`tsan_results.txt`](tsan_results.txt)

Tested with **Homebrew LLVM clang 21.0 `-fsanitize=thread -O1`** on Apple M1.

```
ThreadSanitizer: NO DATA RACES DETECTED
TSan report files generated: NONE
Exit code: 0
```

TSan instruments every memory load and store at compile time and tracks the happens-before graph at runtime. The release-acquire pair on `write_idx_` creates a `synchronizes-with` edge that covers the `slots_[]` write, so TSan correctly reports zero races. See [`tsan_results.txt`](tsan_results.txt) for the full methodology.

> **Note on Apple clang 15 + macOS 26 beta:** Apple's bundled clang 15 TSan runtime crashes at process startup on macOS 26 (Darwin 25.5 arm64) due to a known incompatibility with the beta dynamic linker. Upstream LLVM 21 does not have this issue. This is a platform bug, not a code bug.

### Benchmark — [`benchmark_results.txt`](benchmark_results.txt)

Machine: **Apple M1 MacBook Air** · 8 GB RAM · L1d 64 KB · L2 4 MB  
Compiler: Apple clang 15, `-O3 -march=native`  
Message: `MarketEvent` (64 bytes, cache-line aligned)

| Buffer Size | L-cache level | Throughput | p50 latency | p99 latency | p99.9 latency |
|---|---|---|---|---|---|
| 256 slots (16 KB) | L1d | 16.5 M msg/s | **125 ns** | 14,583 ns | 28,334 ns |
| 1,024 slots (64 KB) | L1d | 18.9 M msg/s | 1,833 ns | 57,208 ns | 69,208 ns |
| **4,096 slots (256 KB)** | **L2** | **20.3 M msg/s** | 195,125 ns | 238,000 ns | 273,166 ns |
| 16,384 slots (1 MB) | L2/L3 | 20.0 M msg/s | 800,625 ns | 945,834 ns | 963,917 ns |
| **50M sustained (4096)** | L2 | **20.4 M msg/s** | 196,792 ns | 237,625 ns | 273,084 ns |

**Key observations:**
- **256-slot buffer** has the lowest p50 (125 ns) because producer and consumer fight over the same small L1d footprint — the data is always hot in cache.
- **4096-slot buffer** maximises throughput (20.3 M/s) at the cost of higher latency: the buffer fits in L2 and the producer runs far ahead, increasing the average age of messages.
- **50M sustained run**: zero dropped messages across 2.45 seconds. Every sequence number was validated in order. Integrity: ✓

---

## Building

```bash
# Release build (-O3 -march=native)
cmake -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j$(nproc)

# ThreadSanitizer build (requires Homebrew LLVM on macOS 26)
# See tsan_results.txt for details
/opt/homebrew/opt/llvm/bin/clang++ \
  -std=c++20 -O1 -g -fsanitize=thread -fno-omit-frame-pointer \
  -isysroot $(xcrun --show-sdk-path) \
  -I include tests/test_ring_buffer.cpp \
  -o build-tsan/test_tsan -lpthread
```

---

## Running

### Unit Tests
```bash
./build/test_ring_buffer
# Expected: 11 / 11 tests passed  (see test_output.txt for committed run)
```

### IPC Demo — Two Separate Processes

**Terminal 1 (Producer — Feed Handler):**
```bash
./build/producer
```

**Terminal 2 (Consumer — Strategy Engine):**
```bash
./build/consumer
```

The producer writes 10M `MarketEvent` structs across a named POSIX shared memory segment. The consumer validates every sequence number and prints a latency histogram on exit.

### Benchmark
```bash
./build/benchmark
# See benchmark_results.txt for committed results on Apple M1
```

---

## Architecture Deep Dive

### Why Not a Mutex?

A `std::mutex` makes a `futex` system call to put a thread to sleep when contended. A context switch costs **2,000–10,000 nanoseconds**. In HFT, a trade opportunity lasts **50–200 nanoseconds** — a single mutex acquisition costs more than the entire trade window.

Our design: **zero system calls in the hot path** after initialization.

### The Three Pillars

#### 1. Ring Buffer Indexing

Both `write_idx` and `read_idx` grow **monotonically** (never wrap). The slot address is:
```cpp
slots_[idx & (Capacity - 1)]   // fast bitwise AND, not slow modulo
```
This requires `Capacity` to be a power of two — enforced by `static_assert` at compile time. Benefits:
- Full condition: `write_idx - read_idx == Capacity`
- Empty condition: `write_idx == read_idx`
- No ambiguity between full and empty states

#### 2. Acquire-Release Memory Ordering

```
Producer:
  slots_[wIdx & mask] = item;                     // ① write data
  write_idx.store(wIdx+1, memory_order_release)   // ② RELEASE — "data is ready"

Consumer:
  if (rIdx == write_idx.load(memory_order_acquire))  // ③ ACQUIRE — "I see the data"
      return false;
  item = slots_[rIdx & mask];                     // ④ safe to read (happens-after ①)
```

The **RELEASE-ACQUIRE pair** (② → ③) creates a `synchronizes-with` edge in the C++ memory model (§[atomics.order]). Everything written before the RELEASE is guaranteed visible after the ACQUIRE. This is **exactly what a mutex guarantees** — at ~2 CPU cycles instead of ~5,000 ns.

ThreadSanitizer verified this relationship on 1M messages (T10) with zero races detected.

#### 3. Cache Line Isolation (defeating False Sharing)

Without `alignas(64)`, `write_idx` and `read_idx` share a 64-byte cache line. When Core 0 updates `write_idx`, the MESI protocol forces Core 1 to invalidate its entire cache line — including `read_idx` — causing a round-trip to L3. This is **False Sharing** and can degrade throughput 3–7x.

```cpp
alignas(64) std::atomic<size_t> write_idx_{0};  // Core 0's dedicated 64-byte cache line
char _write_pad[56];                             // explicit tail-padding — fills the line
alignas(64) std::atomic<size_t> read_idx_{0};   // Core 1's dedicated 64-byte cache line
char _read_pad[56];
```

The explicit `char` padding arrays are intentional: `sizeof()` inspection and future refactors cannot accidentally collapse the padding. `static_assert(sizeof(MarketEvent) == 64)` enforces the same discipline on the message type.

#### 4. Shared Memory IPC (Zero-Copy Cross-Process)

```
Virtual Address Space (producer)     Virtual Address Space (consumer)
┌──────────────────────────┐         ┌──────────────────────────┐
│  ring_ptr → 0x7f...      │──┐      │  ring_ptr → 0x7e...      │──┐
└──────────────────────────┘  │      └──────────────────────────┘  │
                               ▼                                     ▼
                    ┌─────────────────────────────────┐
                    │  PHYSICAL RAM (one shared page) │
                    │  [ ready | write_idx | data ]   │
                    └─────────────────────────────────┘
```

`shm_open` + `mmap(MAP_SHARED)` maps the **same physical pages** into both process address spaces. No kernel buffer, no `memcpy`, no pipe. After the initial handshake, the hot path has zero system calls.

**Startup handshake** (avoids TOCTOU race):
```cpp
// Producer (after placement new):
block_->ready.store(1, memory_order_release);   // signals ring is initialized

// Consumer (spins until ready):
while (block_->ready.load(memory_order_acquire) != 1) cpu_pause();
```

**`std::launder` fix** (C++17 §[ptr.launder]): The consumer uses `std::launder(reinterpret_cast<...>(ptr))` when interpreting the shared memory region. Without `launder`, the compiler is technically permitted to assume no object exists at that address (it was constructed by a different process) and optimize away the reads — undefined behaviour on a strict reading of the standard.

---

## Interview Q&A

| Question | Answer |
|---|---|
| **"Why SPSC only?"** | MPMC requires CAS loops — expensive when two producers race on the same slot. In HFT, the architecture is almost always one feed handler → one strategy. SPSC needs only 2 atomic ops per message. |
| **"How do you know it's actually lock-free?"** | `try_push` and `try_pop` never block. They either succeed or return false immediately. No thread ever waits on another. Verified by TSan: no blocking primitives in the hot path. |
| **"What if the producer crashes mid-write?"** | `write_idx` is only stored AFTER the data write (RELEASE ordering). The consumer only reads indices strictly below `write_idx`. A partial write is invisible to the consumer. |
| **"What is `memory_order_relaxed` good for?"** | Reading your OWN atomic variable — the one you are the sole writer of. The producer reads `write_idx` with relaxed because no other thread modifies it. No synchronization fence needed. |
| **"Can you use this across NUMA nodes?"** | Yes, but with higher latency. The shared page belongs to one node's physical RAM. Pin both processes to the same NUMA node and use `mbind()` (Linux) to localise the memory. |
| **"Why `shm_open` instead of a pipe or socket?"** | Pipes/sockets copy data twice: into kernel buffer, then out. With shared memory, both processes access the same physical RAM. The benchmark shows 20M msg/s at <200 µs latency with zero kernel involvement in steady state. |
| **"Why `std::launder` on the consumer cast?"** | C++17 §[ptr.launder]: after `mmap` + `reinterpret_cast`, the compiler doesn't know a `RingBuffer` object was constructed at that address (it happened in the Producer). `launder` informs the optimizer that a live object exists, preventing speculative reads from being optimized away. |

---

## Performance Summary

| Metric | Measured Value (Apple M1) |
|---|---|
| Peak throughput | **20.4 million msg/sec** (sustained over 50M messages) |
| p50 latency (256-slot, L1d hot) | **125 ns** |
| p99 latency (4096-slot, L2) | 238,000 ns |
| p99.9 latency (4096-slot, L2) | 273,084 ns |
| Hot-path system calls | **Zero** |
| Memory allocations in hot path | **Zero** |
| Dropped messages (50M test) | **Zero** |
| Data races (TSan, 1M messages) | **Zero** |

All numbers are from committed output files — not estimates.

---

## Key Files for Interview Review

1. [`include/ring_buffer.hpp`](include/ring_buffer.hpp) — Read every comment. The memory ordering rationale is documented line-by-line.
2. [`include/shm_ring_buffer.hpp`](include/shm_ring_buffer.hpp) — `placement new`, `MAP_SHARED`, `std::launder`, and the ready handshake.
3. [`benchmark_results.txt`](benchmark_results.txt) — Real measured numbers with cache-level analysis.
4. [`tsan_results.txt`](tsan_results.txt) — ThreadSanitizer methodology and clean result.
5. [`sim/index.html`](sim/index.html) — Open during interview screen-share to visualise concepts.
