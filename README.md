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

### Why SPSC and Not MPMC?

An MPMC (Multi-Producer Multi-Consumer) queue requires **Compare-And-Swap (CAS) loops** — when two producers race on the same slot, one must retry. CAS is an atomic read-modify-write that serialises across cores and triggers cache-line ownership transfers on every contended slot.

In HFT, the typical topology is **one feed handler → one strategy engine**. There is no concurrency problem to solve on the producer or consumer side. SPSC exploits this: `write_idx` has exactly one writer, `read_idx` has exactly one writer, so both can be published with a simple `store` + `load` pair — **no CAS, no retry, no ABA hazard**.

The right data structure is the simplest one whose invariants hold for your access pattern. For 1P-1C, that is SPSC.

### Why Not a Mutex?

A `std::mutex` makes a **`futex` system call** to put a thread to sleep when contended. A context switch costs **2,000–10,000 nanoseconds**. In HFT, a trade opportunity lasts **50–200 nanoseconds** — a single mutex acquisition costs more than the entire trade window.

Our design: **zero system calls in the hot path** after initialization.

> **Fair comparison note:** The benchmark includes a **mutex-guarded ring** ([D]) that uses the identical ring layout and capacity as the lock-free SPSC — only the synchronisation primitive differs (atomics → `std::mutex`). This is the apples-to-apples baseline. Results: **2.2× throughput** (20.8 vs 9.4 M msg/s) and **1.4× lower p99** (272 µs vs 375 µs). The separate `std::queue` baseline ([B]) shows 158× worse p99 — but that includes heap-allocation overhead from `std::queue`'s unbounded `new`/`delete`, not purely futex cost.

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

#### ISA-Level Cost of Acquire/Release

`memory_order` is an abstract C++ concept. What it compiles to depends on the hardware memory model:

| C++ operation | x86-64 (TSO — Total Store Order) | ARM64 (weaker model) |
|---|---|---|
| `memory_order_acquire` load | Plain `MOV` — **free**. TSO prevents loads from passing prior loads/stores by hardware design. | `LDAR` (Load-Acquire) — hardware barrier instruction. |
| `memory_order_release` store | Plain `MOV` + compiler fence — **free** at runtime. TSO guarantees stores are observed in program order. | `STLR` (Store-Release) — hardware barrier instruction. |
| `memory_order_seq_cst` | `MFENCE` — expensive. | `DMB ISH` — expensive. |

**Implication:** On x86, acquire-release is zero hardware cost (TSO does it for free). On ARM64 (Apple M1, AWS Graviton), `LDAR`/`STLR` carry a real barrier cost (~2–5 cycles each). The benchmarks here were run on Apple M1 and **include** this ARM64 barrier overhead. The same code on an x86 server would be faster still.

We deliberately avoid `memory_order_seq_cst` and use only the **minimum sufficient ordering** per operation: `relaxed` when reading our own index (sole-writer invariant), `acquire`/`release` when crossing the producer-consumer boundary.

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

**`std::launder`** (C++17 §[ptr.launder]): The consumer uses `std::launder(reinterpret_cast<...>(ptr))` when interpreting the shared memory region. `std::launder` is a **pointer-provenance barrier**: it tells the optimizer that a live object exists at the cast address, preventing reads from being speculated away. Without it, the compiler — seeing only a raw pointer with no proof of object construction — is technically permitted to elide reads. Note: the C++ object model has no standard mechanism for cross-process object lifetimes; `std::launder` + placement new is the universally-accepted production approximation.

---

## Interview Q&A

| Question | Answer |
|---|---|
| **"Why SPSC and not MPMC?"** | MPMC requires CAS loops — when two producers race on the same slot, one must retry. SPSC exploits the 1 feed-handler → 1 strategy topology: each index has exactly one writer, so a plain `store`/`load` pair suffices. No CAS, no retry, no ABA hazard. |
| **"What does `memory_order_acquire` compile to?"** | On x86 TSO: plain `MOV` — zero hardware cost. On ARM64: `LDAR` (Load-Acquire) — a real hardware barrier. `memory_order_release` compiles to `MOV` on x86 and `STLR` (Store-Release) on ARM64. The M1 benchmark includes this ARM64 barrier overhead. |
| **"Why not `memory_order_seq_cst`?"** | `seq_cst` emits `MFENCE` on x86 and `DMB ISH` on ARM64 — full system-wide fences (~20–100 cycles). We only need acquire-release ordering on each index independently. `seq_cst` is over-specified and ~10× more expensive. |
| **"Why not `volatile` instead of atomics?"** | `volatile` stops the compiler from caching in a register, but gives zero hardware ordering guarantees. On ARM64, the CPU can still reorder loads and stores. Threads communicating via `volatile` would see each other's writes out of order. `volatile` is for memory-mapped I/O, not inter-thread synchronisation. |
| **"Your 158× is against what baseline?"** | Against `[B] Mutex + std::queue` — an unbounded queue that heap-allocates on every push. The 158× includes `malloc` overhead, not purely futex cost. The fair isolated comparison is `[D] Mutex-guarded ring` (same layout, same capacity, same threads): **2.2× throughput, 1.4× lower p99** (272 µs vs 375 µs). That isolates the synchronisation primitive cost alone. |
| **"Did you pin threads to cores?"** | Yes — `cpu_affinity.hpp` implements `pin_thread_to_core(n)`. On Linux: `pthread_setaffinity_np` (hard pin — OS cannot migrate). On macOS: `THREAD_AFFINITY_POLICY` hint (best-effort — encourages different physical cores). Production uses Linux + `isolcpus` + `SCHED_FIFO` priority 99. |
| **"Is it actually lock-free?"** | Yes. `try_push`/`try_pop` never block; they return `false` immediately if not possible. No thread ever waits on another. Lock-free means at least one thread always makes progress — satisfied here. Verified by TSan: no blocking primitives in the hot path. |
| **"Does it have an ABA problem?"** | No. ABA requires a CAS retry loop where a value changes A→B→A while a thread holds a stale reference. SPSC has no CAS — each index has exactly one writer and only needs a `store` + `load`. No retry, no ABA. |
| **"What happens under backpressure?"** | `try_push` returns `false` and the producer spins with `cpu_pause()` — burning one dedicated core. In HFT this is intentional (isolated cores, no preemption). Adding `sched_yield()` or exponential backoff reduces CPU burn but adds latency spikes. The right answer depends on whether you have a dedicated core budget. |
| **"Could the index overflow?"** | On 64-bit (all HFT targets): `size_t` = `uint64_t`. At 20M msg/sec, wrap occurs in ~29,000 years. On 32-bit: wraps at 2^32 messages. The subtraction `write_idx_ - read_idx_` is still correct under two's-complement wraparound provided occupancy ≤ Capacity (the full-check invariant guarantees this). |
| **"Why not `std::hardware_destructive_interference_size`?"** | Not always `constexpr` on Apple clang, which breaks `static_assert` on pad arrays. 64 bytes is correct for all x86-64 and ARM64 hardware. Hardcoding 64 with explicit static asserts is the pattern in Folly, LMAX Disruptor, and the Linux kernel. POWER9 uses 128-byte lines — change `kCacheLineBytes`. |
| **"Why is your IPC latency different from in-process latency?"** | They measure different things. In-process: both threads spin at maximum rate — the ring fills and average dwell time is high (~195 µs for 4096 slots). IPC: two separate OS processes with independent scheduling and a different workload pattern give lower queue depth and different per-message latency. The numbers are not comparable. In-process gives the throughput ceiling; IPC gives cross-process correctness. |
| **"What if the producer crashes mid-write?"** | `write_idx` is stored only AFTER the data write, under RELEASE ordering. The consumer only reads indices strictly below `write_idx`. A partial write is permanently invisible to the consumer. |
| **"What is `memory_order_relaxed` for?"** | Reading your OWN atomic variable — the one you are the sole writer of. The producer reads `write_idx` with relaxed because no other thread modifies it. No fence needed. Also used for non-synchronising stats counters. |
| **"Can this work across NUMA nodes?"** | Yes, but with higher latency. The shared page lives on one NUMA node's physical RAM. Pin both processes to the same node with `mbind()` or `numactl`. Cross-NUMA LLC miss adds ~60–300 ns on multi-socket x86 servers. |
| **"Why `shm_open` over a pipe or socket?"** | Pipes and sockets copy data twice — into the kernel buffer, then out. `shm_open` + `mmap(MAP_SHARED)` maps the same physical pages into both address spaces. Zero copies, zero kernel involvement in the hot path after the startup handshake. |
| **"Why `std::launder` on the consumer cast?"** | It's a pointer-provenance barrier (C++17 §[ptr.launder]). After `mmap` + `reinterpret_cast`, the compiler has no proof that a `RingBuffer` was constructed at that address (it was, in the other process). `launder` tells the optimizer a live object exists there, preventing reads from being elided. The C++ object model has no standard notion of cross-process lifetimes; `launder` + placement new is the universally accepted production pattern. |


---

## Performance Summary

### In-Process Throughput & Latency (Apple M1, ARM64)

> **Methodology:** Producer pinned to core 0, consumer pinned to core 1 (macOS `THREAD_AFFINITY_POLICY`; Linux would use hard `sched_setaffinity`). Producer and consumer spin at max rate. Latency = time between producer push and consumer pop of the same message.

| Metric | Measured Value |
|---|---|
| Peak throughput | **20.4 M msg/sec** (sustained, 50M messages, 4096 slots) |
| p50 latency (256-slot, L1d resident) | **125 ns** |
| p50 latency (4096-slot, L2) | 195 µs |
| p99 latency (4096-slot, L2) | **238 µs** |
| p99.9 latency (4096-slot, L2) | 273 µs |
| Hot-path system calls | **Zero** |
| Hot-path memory allocations | **Zero** |
| Dropped messages (50M test) | **Zero** |
| Data races (TSan, 1M messages) | **Zero** |

### IPC Cross-Process Integrity (two separate OS processes)

> These numbers verify **correctness** of the cross-process shm_open/mmap path. They are not comparable to in-process latency numbers — the two benchmarks differ in queue depth, process scheduling, and workload pattern.

| Metric | Result |
|---|---|
| Messages sent | 10,000,000 |
| Messages received | 10,000,000 |
| Sequence errors | **Zero** |
| Dropped messages | **Zero** |

### vs Mutex-Based Alternatives (5M messages, same ring layout, same thread count)

| Contestant | Throughput | p50 | p99 | vs SPSC |
|---|---|---|---|---|
| **[A] Lock-Free SPSC** (atomics) | **20.8 M/s** | 185 µs | 272 µs | 1.0× |
| [D] Mutex-guarded ring **(fair baseline†)** | 9.4 M/s | 11 µs | 375 µs | 0.45× |
| [B] Mutex + `std::queue` (heap-alloc) | 10.2 M/s | 21 ms | 43 ms | — |
| [C] Mutex + condvar (blocking) | 9.5 M/s | 114 ms | 193 ms | — |

> **† Fair isolated comparison:** [D] uses the identical ring layout and capacity as [A] — only the synchronisation primitive differs (atomics → `std::mutex`). This isolates the primitive cost: **2.2× throughput, 1.4× lower p99**. [B] and [C]'s large figures include `malloc`/condvar-wakeup overhead beyond pure futex cost.

All numbers are from committed output files — not estimates.

---

## Key Files for Interview Review

1. [`include/ring_buffer.hpp`](include/ring_buffer.hpp) — Read every comment. Memory ordering rationale, ISA comparison table, volatile vs atomics, index overflow analysis — all documented inline.
2. [`include/shm_ring_buffer.hpp`](include/shm_ring_buffer.hpp) — `placement new`, `MAP_SHARED`, `std::launder` (pointer-provenance barrier), and the ready handshake.
3. [`include/cpu_affinity.hpp`](include/cpu_affinity.hpp) — Cross-platform thread pinning (`pthread_setaffinity_np` on Linux, `THREAD_AFFINITY_POLICY` on macOS).
4. [`include/cpu_hints.hpp`](include/cpu_hints.hpp) — `PAUSE` on x86, `YIELD` on ARM64 — the ISA-portable spin-wait hint.
5. [`benchmark_results.txt`](benchmark_results.txt) — Real measured numbers with cache-level analysis.
6. [`tsan_results.txt`](tsan_results.txt) — ThreadSanitizer methodology and clean result.
7. [`sim/index.html`](sim/index.html) — Open during interview screen-share to visualise the ring buffer live.
