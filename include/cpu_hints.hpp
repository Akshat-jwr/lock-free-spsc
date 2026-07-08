#pragma once
/**
 * lock_free_spsc/include/cpu_hints.hpp
 * ========================================
 * Cross-platform CPU spin-wait hint.
 *
 * On x86-64:     PAUSE instruction
 *   - Reduces pipeline pressure in spin loops
 *   - Prevents store-forwarding stalls
 *   - Yields execution slots to HyperThreading siblings
 *
 * On ARM64 (Apple Silicon / AWS Graviton):
 *   - YIELD instruction (equivalent semantics)
 *   - Hints to the CPU that this is a spin-wait
 *
 * Usage: call cpu_pause() instead of a bare loop to make spinning
 * efficient and polite to the OS scheduler.
 */

#if defined(__x86_64__) || defined(_M_X64) || defined(__i386__)
  // x86 / x86-64: use the PAUSE instruction
  #define cpu_pause() __asm__ volatile("pause" ::: "memory")

#elif defined(__aarch64__) || defined(__arm64__)
  // ARM64 (Apple M1/M2, Graviton): use the YIELD instruction
  #define cpu_pause() __asm__ volatile("yield" ::: "memory")

#else
  // Fallback: compiler barrier to prevent infinite-loop optimization
  #define cpu_pause() __asm__ volatile("" ::: "memory")
#endif
