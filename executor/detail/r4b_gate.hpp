/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_R4B_GATE_HPP
#define TINYLAMB_EXECUTOR_DETAIL_R4B_GATE_HPP

#include <atomic>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <mutex>
#include <optional>
#include <utility>

#include "common/platform/process.hpp"
#include "expression/jit.hpp"

namespace tinylamb {

// Non-owning handle to per-execution JIT compile telemetry counters (e.g.
// PipelineContext::{jit_compile_ns, jit_compiles}). Kept independent of
// pipeline_ir.hpp so high_program.hpp and batch_expression.hpp stay acyclic.
struct JitCompileSink {
  std::atomic<uint64_t>* compile_ns{nullptr};
  std::atomic<uint64_t>* compiles{nullptr};

  void RecordMs(double ms) const noexcept {
    if (compiles != nullptr) {
      compiles->fetch_add(1, std::memory_order_relaxed);
    }
    if (compile_ns != nullptr && std::isfinite(ms) && ms > 0.0) {
      // Guard against std::llround overflow (INT64_MAX ~= 9.22e18).
      constexpr double kMaxNs = 9.0e18;
      const double ns_d = ms * 1e6;
      const uint64_t ns =
          ns_d >= kMaxNs
              ? static_cast<uint64_t>(std::numeric_limits<int64_t>::max())
              : static_cast<uint64_t>(std::llround(ns_d));
      compile_ns->fetch_add(ns, std::memory_order_relaxed);
    }
  }

  void RecordIfFresh(
      const std::optional<JitInt64Kernels>& kernel) const noexcept {
    if (!kernel.has_value() || kernel->WasCacheHit()) {
      return;
    }
    RecordMs(kernel->CompileMilliseconds());
  }

  void RecordIfFresh(
      const std::optional<JitGroupAggKernel>& kernel) const noexcept {
    if (!kernel.has_value() || kernel->WasCacheHit()) {
      return;
    }
    RecordMs(kernel->CompileMilliseconds());
  }
};

// Thread-safe single-promotion slot shared across pipeline workers (no mutex
// added to the lock order; mirrors LambDecimalKernelCache::Slot).
template <typename Kernel>
struct R4bSlot {
  std::atomic<bool> lookup_done{false};
  std::atomic<bool> promoted{false};
  std::once_flag promote;
  std::optional<Kernel> kernel;
};

// Unified R4b adaptive JIT promotion gate:
//   - Never compiles on a 0-row batch (even when `threshold == 0`) or when
//     `threshold == SIZE_MAX` or `TINYLAMB_DISABLE_STAGE_JIT` is set.
//   - Probes the process-wide JIT cache once per slot via non-blocking
//     `lookup()` below threshold so already-resident kernels skip warmup.
//   - Compiles once per slot via `std::call_once` once a worker-shared row
//     counter reaches `threshold` (or `early_threshold` on a full batch),
//     recording `CompileMilliseconds()` only when `!kernel->WasCacheHit()`.
struct R4bGate {
  [[nodiscard]] static bool WouldReach(size_t before, size_t rows,
                                       size_t threshold) noexcept {
    if (threshold == SIZE_MAX || rows == 0) {
      return false;
    }
    return before >= threshold || rows >= threshold - before;
  }

  [[nodiscard]] static bool ObserveRows(
      std::atomic<size_t>& row_counter, size_t rows, size_t threshold,
      size_t early_threshold = SIZE_MAX,
      size_t min_early_batch_rows = 1024) noexcept {
    if (threshold == SIZE_MAX) {
      return false;
    }
    size_t total = row_counter.load(std::memory_order_relaxed);
    if (rows > 0) {
      while (total < threshold) {
        const size_t next = rows > SIZE_MAX - total ? SIZE_MAX : total + rows;
        if (row_counter.compare_exchange_weak(total, next,
                                              std::memory_order_relaxed,
                                              std::memory_order_relaxed)) {
          total = next;
          break;
        }
      }
    }
    if (rows == 0) {
      return false;
    }
    if (total >= threshold) {
      return true;
    }
    return early_threshold != SIZE_MAX && rows >= min_early_batch_rows &&
           total >= early_threshold;
  }

  template <typename Slot, typename Lookup, typename Compile>
  [[nodiscard]] static auto ResolveWithDecision(bool reached, Slot& slot,
                                                size_t rows, size_t threshold,
                                                Lookup&& lookup,
                                                Compile&& compile,
                                                JitCompileSink sink = {})
      -> const typename decltype(slot.kernel)::value_type* {
    if (threshold == SIZE_MAX) {
      return nullptr;
    }
    if (slot.promoted.load(std::memory_order_acquire)) {
      return slot.kernel ? &*slot.kernel : nullptr;
    }
    if (rows == 0) {
      return nullptr;
    }
    if (!reached) {
      if (!slot.lookup_done.exchange(true, std::memory_order_relaxed) &&
          !platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT")) {
        if (auto cached = lookup()) {
          std::call_once(slot.promote,
                         [&] { slot.kernel = std::move(cached); });
          slot.promoted.store(true, std::memory_order_release);
          return slot.kernel ? &*slot.kernel : nullptr;
        }
      }
      return nullptr;
    }
    std::call_once(slot.promote, [&] {
      if (platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT")) {
        return;
      }
      slot.kernel = compile();
      sink.RecordIfFresh(slot.kernel);
    });
    slot.promoted.store(true, std::memory_order_release);
    return slot.kernel ? &*slot.kernel : nullptr;
  }

  template <typename Slot, typename Lookup, typename Compile>
  [[nodiscard]] static auto Resolve(std::atomic<size_t>& row_counter,
                                    Slot& slot, size_t rows, size_t threshold,
                                    Lookup&& lookup, Compile&& compile,
                                    JitCompileSink sink = {},
                                    size_t early_threshold = SIZE_MAX,
                                    size_t min_early_batch_rows = 1024) -> const
      typename decltype(slot.kernel)::value_type* {
    if (threshold == SIZE_MAX) {
      return nullptr;
    }
    // Always count up to threshold even after an R4b cache hit so sibling
    // callers sharing `row_counter` (e.g. fused filter-project) see true
    // row volume before compiling an uncached kernel.
    const bool reached = ObserveRows(row_counter, rows, threshold,
                                     early_threshold, min_early_batch_rows);
    return ResolveWithDecision(reached, slot, rows, threshold,
                               std::forward<Lookup>(lookup),
                               std::forward<Compile>(compile), sink);
  }
};

}  // namespace tinylamb

#endif  // TINYLAMB_EXECUTOR_DETAIL_R4B_GATE_HPP
