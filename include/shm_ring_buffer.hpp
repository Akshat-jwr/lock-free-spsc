#pragma once
/**
 * lock_free_spsc/include/shm_ring_buffer.hpp
 * ============================================
 * POSIX Shared Memory wrapper that places a RingBuffer<T, Capacity>
 * directly inside a named shared memory segment.
 *
 * ─── HOW SHARED MEMORY WORKS ──────────────────────────────────────────────
 *
 *  Virtual Address Space (Process A)      Virtual Address Space (Process B)
 *  ┌──────────────────────────┐           ┌──────────────────────────┐
 *  │                          │           │                          │
 *  │  0x7f... ring_ptr ───────┼──────┐    │  0x7e... ring_ptr ───────┼──────┐
 *  │                          │      │    │                          │      │
 *  └──────────────────────────┘      │    └──────────────────────────┘      │
 *                                    ▼                                       ▼
 *                          ┌─────────────────────────────────┐
 *                          │  PHYSICAL RAM (one shared page) │
 *                          │  [ write_idx | read_idx | data ]│
 *                          └─────────────────────────────────┘
 *
 *  The OS page table maps the SAME physical RAM pages into BOTH process
 *  address spaces. Writes from Process A are IMMEDIATELY visible in
 *  Process B — no copying, no sockets, no kernel message passing.
 *
 * ─── KEY IMPLEMENTATION DETAILS ───────────────────────────────────────────
 *
 * 1. PLACEMENT NEW
 *    After mmap() returns a raw void* pointer, we cannot simply dereference
 *    it as a RingBuffer<>. We must use PLACEMENT NEW:
 *        new(ptr) RingBuffer<T, Capacity>()
 *    This runs the RingBuffer constructor INSIDE the shared memory region,
 *    properly initializing the atomic indices to zero. If we used regular
 *    `new RingBuffer<>()`, the object would live on Process A's heap —
 *    invisible to Process B entirely.
 *
 * 2. PLACEMENT DESTROY
 *    To clean up, we call the destructor explicitly:
 *        ring_ptr_->~RingBuffer()
 *    And then munmap() to release the virtual mapping.
 *
 * 3. THE PRODUCER CREATES, THE CONSUMER ATTACHES
 *    - Producer: shm_open with O_CREAT | O_RDWR, ftruncate, mmap, placement new
 *    - Consumer: shm_open with O_RDWR (no O_CREAT), mmap, reinterpret_cast
 *    - Producer: shm_unlink when done (removes the name from /dev/shm or /tmp)
 *
 * 4. SYNCHRONIZATION ON STARTUP
 *    The Consumer must not access the ring buffer before the Producer has
 *    finished placement new. We handle this via a simple atomic "ready" flag
 *    embedded in the SharedMemoryBlock struct, set by the Producer after init
 *    and polled by the Consumer before use.
 *
 * ─── PLATFORM NOTE ────────────────────────────────────────────────────────
 *    macOS:  shm_open is in <sys/mman.h>. No -lrt needed.
 *    Linux:  Same API, but must link with -lrt: target_link_libraries(... rt)
 */

#include "ring_buffer.hpp"
#include "cpu_hints.hpp"

#include <sys/mman.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <unistd.h>

#include <atomic>
#include <cstddef>
#include <cstring>
#include <stdexcept>
#include <string>
#include <iostream>

// ─────────────────────────────────────────────────────────────────────────────
// SharedMemoryBlock
// ─────────────────────────────────────────────────────────────────────────────
/**
 * Layout of the shared memory segment on disk:
 *
 *  Offset 0:   SharedMemoryBlock::ready  (atomic<uint32_t>, 4 bytes)
 *              ↑ Written to 1 by Producer after ring buffer is initialized.
 *              ↑ Consumer spins here until it reads 1 (acquire ordering).
 *
 *  Offset 64:  RingBuffer<T, Capacity>   (large, cache-line aligned)
 *
 *  We pad `ready` to its own cache line so the Consumer's spin loop
 *  doesn't interfere with the ring buffer traffic.
 */
template <typename T, size_t Capacity>
struct alignas(64) SharedMemoryBlock {
    // Startup handshake flag. Producer sets to 1 after placement-new of ring.
    std::atomic<uint32_t> ready{0};

    // Explicit padding so `ring` starts at cache-line offset 64.
    [[maybe_unused]] char _pad[60];

    // The ring buffer object itself, laid out directly in shared memory.
    RingBuffer<T, Capacity> ring;

    static constexpr size_t kTotalSize = sizeof(SharedMemoryBlock<T, Capacity>);
};

// ─────────────────────────────────────────────────────────────────────────────
// ShmProducer — creates the shared memory segment
// ─────────────────────────────────────────────────────────────────────────────
template <typename T, size_t Capacity>
class ShmProducer {
public:
    /**
     * @param name  Shared memory object name. MUST start with '/'.
     *              Example: "/spsc_market_feed"
     */
    explicit ShmProducer(const std::string& name)
        : name_(name)
    {
        // ── Step 1: Create (or re-create) the shared memory object ────────
        // O_CREAT | O_EXCL would fail if it already exists (from a crashed
        // previous run). We use just O_CREAT | O_RDWR to overwrite stale data.
        // In production, you'd want a more robust handshake.
        fd_ = ::shm_open(name_.c_str(), O_CREAT | O_RDWR | O_TRUNC, 0666);
        if (fd_ == -1) {
            throw std::runtime_error("shm_open failed: " + std::string(strerror(errno)));
        }

        // ── Step 2: Set the size of the shared memory object ──────────────
        // ftruncate() sets the size and zero-fills the new pages.
        // This is why our RingBuffer constructor finds zeroed memory.
        const size_t total = SharedMemoryBlock<T, Capacity>::kTotalSize;
        if (::ftruncate(fd_, static_cast<off_t>(total)) == -1) {
            ::close(fd_);
            throw std::runtime_error("ftruncate failed: " + std::string(strerror(errno)));
        }

        // ── Step 3: Map the shared memory into this process's address space ─
        // MAP_SHARED: writes are immediately visible to other processes
        //             that have mapped the same shm object.
        // PROT_READ | PROT_WRITE: we need both for the ring buffer.
        void* ptr = ::mmap(
            nullptr,            // Let OS choose the virtual address
            total,
            PROT_READ | PROT_WRITE,
            MAP_SHARED,
            fd_,
            0                   // Offset 0 in the shm object
        );
        if (ptr == MAP_FAILED) {
            ::close(fd_);
            throw std::runtime_error("mmap failed: " + std::string(strerror(errno)));
        }

        // ── Step 4: Construct the SharedMemoryBlock in-place ──────────────
        // PLACEMENT NEW: Runs the constructor at address `ptr`, initializing
        // atomic indices to 0. Without this, the memory contains uninitialized
        // garbage — accessing it would be undefined behavior.
        block_ = new(ptr) SharedMemoryBlock<T, Capacity>();

        // ── Step 5: Signal to Consumer that initialization is complete ─────
        // We RELEASE the ready flag so the Consumer can ACQUIRE it and be
        // guaranteed to see a fully-constructed ring buffer.
        block_->ready.store(1, std::memory_order_release);

        std::cout << "[Producer] Shared memory created: " << name_
                  << " (" << total << " bytes)\n"
                  << "[Producer] Ring buffer capacity: " << Capacity << " slots\n"
                  << "[Producer] Slot size: " << sizeof(T) << " bytes\n";
    }

    ~ShmProducer() {
        if (block_) {
            // Explicit destructor call (matches the placement new above)
            block_->~SharedMemoryBlock();
            ::munmap(block_, SharedMemoryBlock<T, Capacity>::kTotalSize);
        }
        if (fd_ != -1) ::close(fd_);
        // Remove the name from the shared memory namespace.
        // After this, new processes cannot open it (but existing mappings persist).
        ::shm_unlink(name_.c_str());
        std::cout << "[Producer] Shared memory cleaned up: " << name_ << "\n";
    }

    // Non-copyable
    ShmProducer(const ShmProducer&) = delete;
    ShmProducer& operator=(const ShmProducer&) = delete;

    /**
     * Expose the underlying ring buffer for push operations.
     * Caller must only invoke try_push() — never try_pop().
     */
    RingBuffer<T, Capacity>& ring() noexcept { return block_->ring; }

private:
    std::string                         name_;
    int                                 fd_    = -1;
    SharedMemoryBlock<T, Capacity>*     block_ = nullptr;
};

// ─────────────────────────────────────────────────────────────────────────────
// ShmConsumer — attaches to an existing shared memory segment
// ─────────────────────────────────────────────────────────────────────────────
template <typename T, size_t Capacity>
class ShmConsumer {
public:
    /**
     * @param name  Same name used by ShmProducer. Must already exist.
     */
    explicit ShmConsumer(const std::string& name)
        : name_(name)
    {
        // ── Step 1: Open existing shared memory object ────────────────────
        // No O_CREAT — we are attaching to what the Producer created.
        // If it doesn't exist yet, shm_open returns -1.
        fd_ = ::shm_open(name_.c_str(), O_RDWR, 0666);
        if (fd_ == -1) {
            throw std::runtime_error(
                "shm_open failed (did you start producer first?): " +
                std::string(strerror(errno)));
        }

        // ── Step 2: Map the same shared memory into our address space ─────
        const size_t total = SharedMemoryBlock<T, Capacity>::kTotalSize;
        void* ptr = ::mmap(
            nullptr, total,
            PROT_READ | PROT_WRITE,
            MAP_SHARED,
            fd_, 0
        );
        if (ptr == MAP_FAILED) {
            ::close(fd_);
            throw std::runtime_error("mmap failed: " + std::string(strerror(errno)));
        }

        // ── Step 3: Interpret the raw memory as our SharedMemoryBlock ─────
        // NO placement new here — the Producer already constructed the object.
        // std::launder is required (C++17 §[ptr.launder]) to tell the compiler
        // "this pointer points to an object whose lifetime has started via
        // placement new in the Producer process." Without launder, the compiler
        // is technically permitted to assume no object exists here and optimize
        // away the reads — undefined behaviour on a strict reading of the
        // standard, even though it works in practice on all known compilers.
        block_ = std::launder(
            reinterpret_cast<SharedMemoryBlock<T, Capacity>*>(ptr)
        );

        // ── Step 4: Wait for Producer to finish initialization ────────────
        // Spin on the ready flag with ACQUIRE semantics. When we see `1`,
        // the Producer's RELEASE guarantees we see a fully-constructed ring.
        std::cout << "[Consumer] Waiting for producer to initialize...\n";
        while (block_->ready.load(std::memory_order_acquire) != 1) {
            cpu_pause(); // CPU spin-wait hint: reduces power & branch-misprediction penalty
        }
        std::cout << "[Consumer] Attached to shared memory: " << name_ << "\n"
                  << "[Consumer] Ring buffer capacity: " << Capacity << " slots\n";
    }

    ~ShmConsumer() {
        if (block_) {
            ::munmap(block_, SharedMemoryBlock<T, Capacity>::kTotalSize);
        }
        if (fd_ != -1) ::close(fd_);
        // Consumer does NOT call shm_unlink — Producer owns the lifecycle.
    }

    ShmConsumer(const ShmConsumer&) = delete;
    ShmConsumer& operator=(const ShmConsumer&) = delete;

    /**
     * Expose the underlying ring buffer for pop operations.
     * Caller must only invoke try_pop() — never try_push().
     */
    RingBuffer<T, Capacity>& ring() noexcept { return block_->ring; }

private:
    std::string                         name_;
    int                                 fd_    = -1;
    SharedMemoryBlock<T, Capacity>*     block_ = nullptr;
};
