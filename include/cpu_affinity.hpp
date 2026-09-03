#pragma once
/**
 * lock_free_spsc/include/cpu_affinity.hpp
 * =========================================
 * Cross-platform thread-to-core affinity helper.
 *
 * ─── Linux ────────────────────────────────────────────────────────────────────
 *   pthread_setaffinity_np / sched_setaffinity:
 *     Hard-pins the calling thread to a specific logical CPU core.
 *     The kernel's CFS scheduler will never migrate the thread off that core.
 *     Production HFT systems combine this with:
 *       - isolcpus=<core> kernel boot parameter (removes core from scheduler pool)
 *       - SCHED_FIFO / SCHED_RR with priority 99 (real-time, no preemption)
 *
 * ─── macOS ────────────────────────────────────────────────────────────────────
 *   macOS does not expose sched_setaffinity. The closest equivalent is
 *   thread_policy_set with THREAD_AFFINITY_POLICY, which assigns an "affinity
 *   tag" (integer hint) to a thread. Threads with the same tag are scheduled
 *   on the same physical core cluster; threads with different tags prefer
 *   different clusters. This is a HINT — the OS may ignore it.
 *
 *   On Apple M1 (4 Firestorm perf cores + 4 Icestorm efficiency cores):
 *     - Different affinity tags encourage producer and consumer to land on
 *       separate Firestorm cores.
 *     - True core isolation (as in production Linux HFT) requires Linux.
 *
 * Usage:
 *   pin_thread_to_core(0);   // call from producer thread — prefer core 0
 *   pin_thread_to_core(1);   // call from consumer thread — prefer core 1
 *   // Returns true if pinning succeeded, false if unsupported or failed.
 */

#include <cstdio>

#if defined(__linux__)
// ── Linux: hard affinity via sched_setaffinity ──────────────────────────────
#include <pthread.h>
#include <sched.h>

[[nodiscard]] static inline bool pin_thread_to_core(int core_id) noexcept {
    cpu_set_t cpuset;
    CPU_ZERO(&cpuset);
    CPU_SET(core_id, &cpuset);
    int rc = pthread_setaffinity_np(pthread_self(), sizeof(cpu_set_t), &cpuset);
    if (rc != 0) {
        std::fprintf(stderr,
            "[cpu_affinity] pthread_setaffinity_np(core=%d) failed: errno=%d\n",
            core_id, rc);
        return false;
    }
    return true;
}

#elif defined(__APPLE__)
// ── macOS: best-effort affinity tag via thread_policy_set ───────────────────
#include <mach/mach.h>
#include <mach/thread_act.h>
#include <mach/thread_policy.h>
#include <pthread.h>

[[nodiscard]] static inline bool pin_thread_to_core(int core_id) noexcept {
    // Assign an affinity tag. Threads with different tags are scheduled on
    // different physical cores when possible. This is advisory — not a hard pin.
    thread_affinity_policy_data_t policy{static_cast<integer_t>(core_id + 1)};
    kern_return_t kr = thread_policy_set(
        pthread_mach_thread_np(pthread_self()),
        THREAD_AFFINITY_POLICY,
        reinterpret_cast<thread_policy_t>(&policy),
        THREAD_AFFINITY_POLICY_COUNT
    );
    if (kr != KERN_SUCCESS) {
        std::fprintf(stderr,
            "[cpu_affinity] thread_policy_set(tag=%d) failed: kr=%d\n",
            core_id + 1, kr);
        return false;
    }
    return true;
}

#else
// ── Fallback: unsupported platform ──────────────────────────────────────────
[[nodiscard]] static inline bool pin_thread_to_core(int /*core_id*/) noexcept {
    std::fprintf(stderr, "[cpu_affinity] thread pinning not supported on this platform\n");
    return false;
}
#endif
