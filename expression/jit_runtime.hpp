/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_JIT_RUNTIME_HPP
#define TINYLAMB_EXPRESSION_JIT_RUNTIME_HPP

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <list>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/memory_budget.hpp"

#ifdef TINYLAMB_HAS_LLVM
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wcpp"
#include <llvm/Config/llvm-config.h>
#if LLVM_VERSION_MAJOR < 21
#error "tinylamb LLVM JIT requires LLVM >= 21"
#endif
#if __has_include(<llvm/ExecutionEngine/Orc/AbsoluteSymbols.h>)
#include <llvm/ExecutionEngine/Orc/AbsoluteSymbols.h>
#endif
#include <llvm/Bitcode/BitcodeReader.h>
#include <llvm/ExecutionEngine/JITLink/JITLinkMemoryManager.h>
#include <llvm/ExecutionEngine/Orc/Core.h>
#include <llvm/Linker/Linker.h>
#if LLVM_VERSION_MAJOR >= 23
#include <llvm/ADT/FloatingPointMode.h>
#include <llvm/ExecutionEngine/Orc/EHFrameRegistrationPlugin.h>
#endif
#include <llvm/ExecutionEngine/Orc/LLJIT.h>
#include <llvm/ExecutionEngine/Orc/ObjectLinkingLayer.h>
#include <llvm/IR/Attributes.h>
#include <llvm/IR/BasicBlock.h>
#include <llvm/IR/Constants.h>
#include <llvm/IR/DataLayout.h>
#include <llvm/IR/DerivedTypes.h>
#include <llvm/IR/Function.h>
#include <llvm/IR/IRBuilder.h>
#include <llvm/IR/InstrTypes.h>
#include <llvm/IR/Instruction.h>
#include <llvm/IR/Intrinsics.h>
#if defined(__x86_64__) || defined(_M_X64)
#include <llvm/IR/IntrinsicsX86.h>
#elif defined(__aarch64__) || defined(_M_ARM64)
#include <llvm/IR/IntrinsicsAArch64.h>
#endif
#include <llvm/IR/LLVMContext.h>
#include <llvm/IR/MDBuilder.h>
#include <llvm/IR/Metadata.h>
#include <llvm/IR/Module.h>
#include <llvm/Support/Error.h>
#include <llvm/Support/ModRef.h>
#pragma GCC diagnostic pop
#endif

namespace tinylamb::jit_detail {

// Set by std::atexit to skip ResourceTracker::remove() during static teardown.
inline std::atomic<bool>& JitProcessExitingFlag() noexcept {
  static std::atomic<bool> exiting{false};
  return exiting;
}
inline bool IsJitProcessExiting() noexcept {
  return JitProcessExitingFlag().load(std::memory_order_acquire);
}

// Thread-local sink that captures actual LLVM compile duration and count from
// `SharedOrcJitEngine::CompileModule` (including lazy variant compiles on
// Stage / Reduce / GroupAgg / Window / HtProbe) directly into a statement's
// `PipelineContext::{jit_compile_ns, jit_compiles}`.
class ScopedThreadJitCompileSink {
 public:
  ScopedThreadJitCompileSink(std::atomic<uint64_t>* compile_ns,
                             std::atomic<uint64_t>* compiles) noexcept;
  ~ScopedThreadJitCompileSink() noexcept;
  ScopedThreadJitCompileSink(const ScopedThreadJitCompileSink&) = delete;
  ScopedThreadJitCompileSink& operator=(const ScopedThreadJitCompileSink&) =
      delete;
  static void RecordCompileNs(uint64_t ns) noexcept;
  [[nodiscard]] static bool HasActiveSink() noexcept;

 private:
  std::atomic<uint64_t>* prev_ns_{nullptr};
  std::atomic<uint64_t>* prev_compiles_{nullptr};
};

// Process-wide coordinator for bounded JIT caches (64 MiB default cap).
class JitCacheRegistry {
 public:
  static constexpr size_t kDefaultGlobalBudgetBytes = size_t{64} << 20;
  static constexpr size_t kMinGlobalBudgetBytes = size_t{4} << 20;
  enum class Mode { kEvict, kReleaseCode };
  using ReclaimFn = std::function<size_t(size_t target_bytes, Mode)>;

  static JitCacheRegistry& Global();
  void RegisterCache(ReclaimFn reclaim_fn, bool is_shared_child = false);
  size_t Reclaim(size_t target_bytes, Mode mode = Mode::kEvict) noexcept;

  void AddCachedBytes(size_t bytes) noexcept {
    if (bytes > 0) {
      total_cached_bytes_.fetch_add(bytes, std::memory_order_relaxed);
    }
  }
  void SubCachedBytes(size_t bytes) noexcept {
    if (bytes == 0) {
      return;
    }
    size_t cur = total_cached_bytes_.load(std::memory_order_relaxed);
    while (cur > 0 &&
           !total_cached_bytes_.compare_exchange_weak(
               cur, cur > bytes ? cur - bytes : 0, std::memory_order_relaxed,
               std::memory_order_relaxed)) {
    }
  }
  void AddOrphanBytes(size_t bytes) noexcept {
    if (bytes > 0) {
      orphan_bytes_.fetch_add(bytes, std::memory_order_relaxed);
    }
  }
  void SubOrphanBytes(size_t bytes) noexcept {
    if (bytes == 0) {
      return;
    }
    size_t cur = orphan_bytes_.load(std::memory_order_relaxed);
    while (cur > 0 &&
           !orphan_bytes_.compare_exchange_weak(
               cur, cur > bytes ? cur - bytes : 0, std::memory_order_relaxed,
               std::memory_order_relaxed)) {
    }
  }
  [[nodiscard]] size_t OrphanBytes() const noexcept {
    return orphan_bytes_.load(std::memory_order_relaxed);
  }
  void AddIdlePoolBytes(size_t bytes) noexcept {
    if (bytes > 0) {
      idle_pool_bytes_.fetch_add(bytes, std::memory_order_relaxed);
    }
  }
  void SubIdlePoolBytes(size_t bytes) noexcept {
    if (bytes == 0) {
      return;
    }
    size_t cur = idle_pool_bytes_.load(std::memory_order_relaxed);
    while (cur > 0 &&
           !idle_pool_bytes_.compare_exchange_weak(
               cur, cur > bytes ? cur - bytes : 0, std::memory_order_relaxed,
               std::memory_order_relaxed)) {
    }
  }
  [[nodiscard]] size_t IdlePoolBytes() const noexcept {
    return idle_pool_bytes_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] size_t TotalCachedBytes() const noexcept {
    return total_cached_bytes_.load(std::memory_order_relaxed) +
           orphan_bytes_.load(std::memory_order_relaxed) +
           idle_pool_bytes_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] size_t EffectiveGlobalBudgetBytes() const noexcept {
    if (const size_t ov =
            test_budget_override_bytes_.load(std::memory_order_acquire);
        ov > 0) {
      return ov;
    }
    const size_t col = ProcessMemoryBudget::Global().ColumnarPoolLimit();
    return col == 0 ? kDefaultGlobalBudgetBytes
                    : std::clamp(col / 4, kMinGlobalBudgetBytes,
                                 kDefaultGlobalBudgetBytes);
  }
  void SetGlobalBudgetOverrideForTest(size_t bytes) noexcept {
    test_budget_override_bytes_.store(bytes, std::memory_order_release);
  }
  void MaybeEnforceGlobalBudget() noexcept {
    const size_t budget = EffectiveGlobalBudgetBytes(),
                 total = TotalCachedBytes();
    if (total > budget) {
      (void)Reclaim(total - budget);
    }
  }

 private:
  JitCacheRegistry() = default;
  alignas(64) std::mutex mu_;
  std::shared_ptr<const std::vector<ReclaimFn>> reclaim_fns_;
  std::shared_ptr<const std::vector<ReclaimFn>> shared_child_reclaim_fns_;
  alignas(64) std::atomic<size_t> total_cached_bytes_{0};
  alignas(64) std::atomic<size_t> orphan_bytes_{0};
  alignas(64) std::atomic<size_t> idle_pool_bytes_{0};
  alignas(64) std::atomic<size_t> test_budget_override_bytes_{0};
};

// Tiered LLVM middle-end and codegen policy (M5). Tier C0 (JitBatchKernel)
// executes directly in C++ without LLVM compilation and has no entry here.
enum class JitCompileTier : uint8_t {
  kTierA = 0,  // Lean pipeline (no LoopVectorize) + Default CG.
  kTierB = 1,  // Default: OptimizationLevel::O2 + Default CG.
  kTierD = 2,  // Diagnostic: stripped optional attrs/MD, 1-lane, None CG,
               // plus runtime pointer-disjointness checks at kernel entry.
};
inline constexpr size_t kJitCompileTierCount = 3;

// Sub-shape for Tier A middle-end passes (A7-1): explicit-SIMD modules skip
// SLP/unroll, while scalar-loop modules (HtProbe, non-SoA GroupAgg, Window,
// AMAC) enable SLP vectorization and bounded loop unrolling.
enum class JitPipelineShape : uint8_t {
  kExplicitVec = 0,
  kScalar = 1,
};

[[nodiscard]] bool HasRuntimeBitcode() noexcept;

// Resolves the effective tier for a newly compiled or looked-up kernel:
// ScopedJitCompileTierForTest takes precedence, then TINYLAMB_JIT_TIER
// ("a"/"b"/"d", case-insensitive), otherwise `default_tier`.
[[nodiscard]] JitCompileTier ResolveJitCompileTier(
    JitCompileTier default_tier) noexcept;

// Process-wide RAII override for tests and differential harnesses (avoids
// mutating process environment variables). Restores the prior override on exit.
class ScopedJitCompileTierForTest {
 public:
  explicit ScopedJitCompileTierForTest(JitCompileTier tier) noexcept;
  ScopedJitCompileTierForTest(const ScopedJitCompileTierForTest&) = delete;
  ScopedJitCompileTierForTest& operator=(const ScopedJitCompileTierForTest&) =
      delete;
  ScopedJitCompileTierForTest(ScopedJitCompileTierForTest&&) = delete;
  ScopedJitCompileTierForTest& operator=(ScopedJitCompileTierForTest&&) =
      delete;
  ~ScopedJitCompileTierForTest() noexcept;

 private:
  uint8_t prev_;
};

// Process-wide ORC compile/removal counters for tests. Declared outside
// TINYLAMB_HAS_LLVM (which is PRIVATE to tinylamb_expression) so test binaries
// can observe them without pulling in LLVM headers; return 0 when LLVM is off.
[[nodiscard]] uint64_t TotalJitCompilesForTest() noexcept;
[[nodiscard]] uint64_t TotalJitCompilesByTierForTest(
    JitCompileTier tier) noexcept;
[[nodiscard]] uint64_t TotalJitRemovalsForTest() noexcept;
[[nodiscard]] uint64_t TotalJitOverlapViolationsForTest() noexcept;
[[nodiscard]] uint64_t TotalJitContextReusesForTest() noexcept;
[[nodiscard]] size_t IdleJitContextsForTest() noexcept;
// Returns the `TINYLAMB_JIT_PREFER_VECTOR_WIDTH` override (256 or 512), or 0
// when unset/unrecognized. Temporary G1 Q14b tuning knob.
[[nodiscard]] uint16_t PreferJitVectorWidth() noexcept;
// Flushes accumulated per-kernel `jit_stats-<pid>.json` files for every
// still-existing `TINYLAMB_JIT_DUMP_DIR` captured at compile time (also run
// automatically at process exit). No-op when LLVM is disabled.
void FlushJitStatsForTest() noexcept;

// Snapshot of the global <2 GiB JITLink slab memory manager (M10). All fields
// are zero when LLVM is disabled or before the JIT engine is initialized.
struct JitSlabStatsForTest {
  uintptr_t base{0};
  size_t capacity_bytes{0};
  size_t page_size{0};
  size_t committed_bytes{0};
  size_t free_span_count{0};
  size_t live_span_count{0};
  uint64_t total_allocs{0};
  uint64_t total_frees{0};
  uint64_t exhaustion_count{0};
};
[[nodiscard]] JitSlabStatsForTest GetJitSlabStatsForTest() noexcept;

// Temporarily caps committed bytes in the global JITLink slab to exercise
// graceful exhaustion/reclaim without reserving 2 GiB of RSS. `SIZE_MAX`
// restores full slab capacity. No-op when LLVM is disabled.
class ScopedJitSlabCapForTest {
 public:
  explicit ScopedJitSlabCapForTest(size_t max_committed_bytes) noexcept;
  ScopedJitSlabCapForTest(const ScopedJitSlabCapForTest&) = delete;
  ScopedJitSlabCapForTest& operator=(const ScopedJitSlabCapForTest&) = delete;
  ScopedJitSlabCapForTest(ScopedJitSlabCapForTest&&) = delete;
  ScopedJitSlabCapForTest& operator=(ScopedJitSlabCapForTest&&) = delete;
  ~ScopedJitSlabCapForTest() noexcept;

 private:
  size_t prev_{0};
  bool active_{false};
};

// Keyed singleflight + bounded LRU cache; compile_fn and eviction dtors run
// outside mu_, and ReclaimTryLock uses try_to_lock to avoid lock inversions.
template <typename Key, typename ValuePtr, typename Hash = std::hash<Key>,
          typename KeyEqual = std::equal_to<Key>>
class SingleflightJitCache {
 public:
  using Mode = JitCacheRegistry::Mode;
  using HasSharedRefFn = bool (*)(const ValuePtr&) noexcept;
  SingleflightJitCache(size_t max_entries, size_t max_bytes,
                       size_t metadata_bytes = 0,
                       HasSharedRefFn has_shared_ref = nullptr,
                       bool is_shared_child = false)
      : max_entries_(std::max<size_t>(1, max_entries)),
        max_bytes_(std::max<size_t>(4096, max_bytes)),
        metadata_bytes_(metadata_bytes),
        has_shared_ref_(has_shared_ref) {
    JitCacheRegistry::Global().RegisterCache(
        [this](size_t n, Mode mode) { return ReclaimTryLock(n, mode); },
        is_shared_child);
  }
  SingleflightJitCache(const SingleflightJitCache&) = delete;
  SingleflightJitCache& operator=(const SingleflightJitCache&) = delete;
  SingleflightJitCache(SingleflightJitCache&&) = delete;
  SingleflightJitCache& operator=(SingleflightJitCache&&) = delete;
  ~SingleflightJitCache() = default;

  // Non-compiling, non-blocking cache-hit lookup (R4b). Refreshes LRU on hit
  // and never starts or waits on an in-flight compilation.
  [[nodiscard]] ValuePtr Lookup(const Key& key) {
    std::scoped_lock lk(mu_);
    const auto it = map_.find(key);
    if (it == map_.end()) {
      return ValuePtr{};
    }
    lru_.splice(lru_.begin(), lru_, it->second);
    return it->second->value;
  }

  template <typename CompileFn, typename BytesFn>
  ValuePtr GetOrCompile(const Key& key, CompileFn&& compile_fn,
                        BytesFn&& bytes_fn, bool* out_cache_hit = nullptr) {
    auto set_hit = [&](bool h) {
      if (out_cache_hit != nullptr) {
        *out_cache_hit = h;
      }
    };
    std::shared_ptr<InFlight> wait_slot, my_slot;
    {
      std::scoped_lock lk(mu_);
      if (const auto it = map_.find(key); it != map_.end()) {
        lru_.splice(lru_.begin(), lru_, it->second);
        set_hit(true);
        return it->second->value;
      }
      if (const auto fit = in_flight_.find(key); fit != in_flight_.end()) {
        wait_slot = fit->second;
      } else {
        my_slot = std::make_shared<InFlight>();
        in_flight_.emplace(key, my_slot);
      }
    }
    if (wait_slot != nullptr) {
      std::unique_lock wlk(wait_slot->m);
      wait_slot->cv.wait(wlk, [&] { return wait_slot->done; });
      set_hit(wait_slot->result != nullptr);
      return wait_slot->result;
    }
    set_hit(false);

    bool published = false;
    auto abort_flight = [&](const bool*) {
      if (!published) {
        {
          std::scoped_lock lk(mu_);
          EraseInFlightLocked(key, my_slot);
        }
        CompleteSlot(my_slot, ValuePtr{});
      }
    };
    const std::unique_ptr<const bool, decltype(abort_flight)> guard(
        &published, abort_flight);

    ValuePtr compiled = compile_fn();
    const size_t entry_bytes = compiled ? bytes_fn(compiled) : 0;
    ValuePtr redundant;
    ListType evicted;
    size_t added_bytes = 0;
    {
      std::scoped_lock lk(mu_);
      EraseInFlightLocked(key, my_slot);
      if (compiled) {
        if (const auto ex = map_.find(key); ex != map_.end()) {
          lru_.splice(lru_.begin(), lru_, ex->second);
          redundant = std::move(compiled);
          compiled = ex->second->value;
        } else {
          lru_.push_front(LruNode{key, compiled, entry_bytes});
          map_.emplace(key, lru_.begin());
          cached_bytes_ += entry_bytes;
          added_bytes = entry_bytes;
          JitCacheRegistry::Global().AddCachedBytes(added_bytes);
          EvictWhileLocked(
              [&](size_t) {
                return map_.size() > max_entries_ ||
                       (cached_bytes_ > max_bytes_ && map_.size() > 1);
              },
              &evicted);
        }
      }
    }
    published = true;
    CompleteSlot(my_slot, compiled);
    FinishEviction(&evicted, added_bytes > 0);
    return compiled;
  }

  bool AddEntryBytes(const Key& key,
                     const typename ValuePtr::element_type* expected_ptr,
                     size_t delta_bytes) {
    if (delta_bytes == 0 || expected_ptr == nullptr) {
      return false;
    }
    bool updated = false;
    ListType evicted;
    {
      std::scoped_lock lk(mu_);
      const auto it = map_.find(key);
      if (it != map_.end() && it->second->value.get() == expected_ptr) {
        it->second->bytes += delta_bytes;
        cached_bytes_ += delta_bytes;
        JitCacheRegistry::Global().AddCachedBytes(delta_bytes);
        lru_.splice(lru_.begin(), lru_, it->second);
        updated = true;
        EvictWhileLocked(
            [&](size_t) {
              return cached_bytes_ > max_bytes_ && map_.size() > 1;
            },
            &evicted);
      }
    }
    FinishEviction(&evicted, updated);
    return updated;
  }

  size_t ReclaimTryLock(size_t target_bytes, Mode mode) noexcept {
    ListType evicted;
    size_t freed = 0;
    {
      std::unique_lock lk(mu_, std::try_to_lock);
      if (!lk.owns_lock() || lru_.empty()) {
        return 0;
      }
      freed = EvictWhileLocked(
          [&](size_t f) { return target_bytes == 0 || f < target_bytes; },
          &evicted, mode);
    }
    FinishEviction(&evicted, false);
    return freed;
  }

  [[nodiscard]] size_t Size() const {
    std::scoped_lock lk(mu_);
    return map_.size();
  }
  [[nodiscard]] size_t CachedBytes() const {
    std::scoped_lock lk(mu_);
    return cached_bytes_;
  }

 private:
  struct LruNode {
    Key key;
    ValuePtr value;
    size_t bytes{0};
  };
  struct InFlight {
    std::mutex m;
    std::condition_variable cv;
    bool done{false};
    ValuePtr result{};
  };
  using ListType = std::list<LruNode>;
  using ListIter = typename ListType::iterator;

  void EraseInFlightLocked(const Key& key,
                           const std::shared_ptr<InFlight>& slot) {
    if (const auto it = in_flight_.find(key);
        it != in_flight_.end() && it->second == slot) {
      in_flight_.erase(it);
    }
  }
  static void CompleteSlot(const std::shared_ptr<InFlight>& slot,
                           ValuePtr val) {
    {
      std::scoped_lock slk(slot->m);
      slot->result = std::move(val);
      slot->done = true;
    }
    slot->cv.notify_all();
  }
  template <typename Pred>
  size_t EvictWhileLocked(Pred&& pred, ListType* evicted,
                          Mode mode = Mode::kEvict) {
    size_t freed = 0, removed = 0;
    // Cache limits count all entries. A reservation retry needs actual
    // columnar bytes, so walk past active kernels and uncompiled metadata.
    for (auto it = lru_.end(); it != lru_.begin() && pred(freed);) {
      --it;
      const bool shared_parent =
          mode == Mode::kReleaseCode && has_shared_ref_ != nullptr &&
          it->value.use_count() == 1 && has_shared_ref_(it->value);
      if (mode == Mode::kReleaseCode && !shared_parent &&
          (it->value.use_count() != 1 || it->bytes <= metadata_bytes_))
        continue;
      map_.erase(it->key);
      cached_bytes_ -= it->bytes;
      removed += it->bytes;
      freed +=
          mode == Mode::kReleaseCode
              ? (it->bytes > metadata_bytes_ ? it->bytes - metadata_bytes_ : 0)
              : it->bytes;
      // No allocation under pressure. Destroy ORC trackers outside mu_.
      auto victim = it++;
      evicted->splice(evicted->end(), lru_, victim);
    }
    JitCacheRegistry::Global().SubCachedBytes(removed);
    return freed;
  }
  static void FinishEviction(ListType* evicted, bool enforce_budget) noexcept {
    if (!evicted->empty()) {
      evicted->clear();
    }
    if (enforce_budget) {
      JitCacheRegistry::Global().MaybeEnforceGlobalBudget();
    }
  }

  alignas(64) mutable std::mutex mu_;
  ListType lru_;
  std::unordered_map<Key, ListIter, Hash, KeyEqual> map_;
  std::unordered_map<Key, std::shared_ptr<InFlight>, Hash, KeyEqual> in_flight_;
  size_t cached_bytes_{0}, max_entries_, max_bytes_, metadata_bytes_;
  HasSharedRefFn has_shared_ref_{nullptr};
};

#ifdef TINYLAMB_HAS_LLVM

// 6-stage JIT compilation breakdown in microseconds (excludes IR/object dump
// file I/O so `TINYLAMB_JIT_DUMP_DIR` does not inflate `total`).
struct JitCompileUs {
  uint64_t tm{0};
  uint64_t ir_build{0};
  uint64_t verify{0};
  uint64_t middle_end{0};
  uint64_t backend{0};
  uint64_t jitlink{0};
  uint64_t total{0};
};

// Per-kernel LambSSA optimization pass counters emitted inside `kernels[]`
// (`"lamb_ssa":{...}`) in `jit_stats-<pid>.json`.
struct JitLambSsaStats {
  uint64_t amac_loops_lowered{0};
  uint64_t micro_buffers_inserted{0};
  uint64_t double_range_proven{0};
  uint64_t loop_unswitch{0};
  uint64_t dead_regions_removed{0};
  uint64_t sparse_touched_soa{0};
  uint64_t monomorphic_probe_spec{0};
  uint64_t m13_licm_hoisted{0};
};

// Per-kernel telemetry entry allocated only when `TINYLAMB_JIT_DUMP_DIR` is set
// at compile time; flushed to `<dump_dir>/jit_stats-<pid>.json`.
struct JitKernelStatsEntry {
  std::string dump_dir;
  std::string tag;
  uint64_t seq{0};
  JitCompileTier tier{JitCompileTier::kTierB};
  JitCompileUs compile_us{};
  bool has_lamb_ssa{false};
  JitLambSsaStats lamb_ssa{};
  std::atomic<uint64_t> executed{0};
  std::atomic<uint64_t> rows{0};
};

// Owns one compiled module's ResourceTracker and ProcessMemoryBudget charge.
class CompiledModuleHandle {
 public:
  CompiledModuleHandle(llvm::orc::ResourceTrackerSP tracker,
                       std::vector<std::pair<std::string, void*>> symbols,
                       size_t charged_bytes, bool charged_to_budget,
                       std::shared_ptr<JitKernelStatsEntry> stats = nullptr)
      : tracker_(std::move(tracker)),
        symbols_(std::move(symbols)),
        charged_bytes_(charged_bytes),
        charged_to_budget_(charged_to_budget),
        stats_(std::move(stats)) {}
  CompiledModuleHandle(const CompiledModuleHandle&) = delete;
  CompiledModuleHandle& operator=(const CompiledModuleHandle&) = delete;
  CompiledModuleHandle(CompiledModuleHandle&&) = delete;
  CompiledModuleHandle& operator=(CompiledModuleHandle&&) = delete;
  ~CompiledModuleHandle();

  [[nodiscard]] void* LookupRaw(std::string_view symbol) const noexcept {
    for (const auto& [name, ptr] : symbols_) {
      if (name == symbol) {
        return ptr;
      }
    }
    return nullptr;
  }
  template <typename Fn>
  [[nodiscard]] Fn Lookup(std::string_view symbol) const noexcept {
    return reinterpret_cast<Fn>(LookupRaw(symbol));
  }
  [[nodiscard]] size_t ChargedBytes() const noexcept { return charged_bytes_; }
  void RecordOrphanBytes(size_t bytes) const noexcept {
    if (bytes > 0) {
      orphan_bytes_.fetch_add(bytes, std::memory_order_relaxed);
      JitCacheRegistry::Global().AddOrphanBytes(bytes);
    }
  }
  void RecordExecution(uint64_t row_count) const noexcept {
    if (stats_ != nullptr) [[unlikely]] {
      stats_->executed.fetch_add(1, std::memory_order_relaxed);
      stats_->rows.fetch_add(row_count, std::memory_order_relaxed);
    }
  }
  [[nodiscard]] const std::shared_ptr<JitKernelStatsEntry>& StatsEntry()
      const noexcept {
    return stats_;
  }

 private:
  llvm::orc::ResourceTrackerSP tracker_;
  std::vector<std::pair<std::string, void*>> symbols_;
  size_t charged_bytes_{0};
  mutable std::atomic<size_t> orphan_bytes_{0};
  bool charged_to_budget_{false};
  std::shared_ptr<JitKernelStatsEntry> stats_;
};

class SlabJitLinkMemoryManager;

// Wires an explicit JITLink `ObjectLinkingLayer` backed by `SlabMm::Create()`
// into `builder`, isolating the LLVM 23 `LLJITBuilder` ownership/signature
// change in one place. On LLVM >= 23 `LLJIT` owns the memory manager
// (`owned_slab_mm` stays null); on LLVM 21/22 `owned_slab_mm` owns it and must
// outlive `LLJIT`. `raw_slab` is populated before `builder.create()` returns
// (so `raw_slab` must outlive `builder.create()`).
template <typename SlabMm>
bool ConfigureJitLinkObjectLayer(llvm::orc::LLJITBuilder& builder,
                                 std::unique_ptr<SlabMm>& owned_slab_mm,
                                 SlabMm*& raw_slab) {
#if LLVM_VERSION_MAJOR >= 23
  (void)owned_slab_mm;
  builder.setMemoryManagerCreator(
      [&raw_slab](llvm::orc::ExecutionSession&)
          -> llvm::Expected<
              std::unique_ptr<llvm::jitlink::JITLinkMemoryManager>> {
        auto mm = SlabMm::Create();
        if (!mm) {
          return llvm::make_error<llvm::StringError>(
              "failed to reserve JITLink slab", llvm::inconvertibleErrorCode());
        }
        raw_slab = mm.get();
        return std::unique_ptr<llvm::jitlink::JITLinkMemoryManager>(
            std::move(mm));
      });
  builder.setObjectLinkingLayerCreator(
      [](llvm::orc::ExecutionSession& es,
         llvm::jitlink::JITLinkMemoryManager& mm)
          -> llvm::Expected<std::unique_ptr<llvm::orc::ObjectLayer>> {
        auto oll = std::make_unique<llvm::orc::ObjectLinkingLayer>(es, mm);
        if (auto eh = llvm::orc::EHFrameRegistrationPlugin::Create(es)) {
          oll->addPlugin(std::move(*eh));
        } else {
          llvm::consumeError(eh.takeError());
        }
        return oll;
      });
  return true;
#else
  owned_slab_mm = SlabMm::Create();
  if (!owned_slab_mm) return false;
  raw_slab = owned_slab_mm.get();
  // LLVM 21/22 ObjectLinkingLayerCreator takes (ExecutionSession&) (the Triple
  // parameter was removed in LLVM 21; JITLinkMemoryManager& was added in 23).
  // EHFrameRegistrationPlugin::Create(es) is omitted here because all emitted
  // JIT entry points are `nounwind` and its factory signature changed in 23.
  builder.setObjectLinkingLayerCreator(
      [raw_slab](llvm::orc::ExecutionSession& es)
          -> llvm::Expected<std::unique_ptr<llvm::orc::ObjectLayer>> {
        return std::make_unique<llvm::orc::ObjectLinkingLayer>(es, *raw_slab);
      });
  return true;
#endif
}

// Shared host LLJIT: parallel tiered IR/MC codegen, locked link per
// ResourceTracker.
// NOLINTNEXTLINE(clang-analyzer-optin.performance.Padding)
class SharedOrcJitEngine {
 public:
  static SharedOrcJitEngine& Global();
  [[nodiscard]] bool Available() const noexcept { return jit_ != nullptr; }
  [[nodiscard]] const llvm::DataLayout& HostDataLayout() const noexcept {
    return data_layout_;
  }
  [[nodiscard]] std::string_view TargetFeatures() const noexcept {
    return features_;
  }
  struct PooledContext {
    std::unique_ptr<llvm::LLVMContext> ctx;
    uint32_t uses{0};
  };
  [[nodiscard]] PooledContext AcquireContext();
  void ReleaseContext(PooledContext pooled) noexcept;
  [[nodiscard]] std::shared_ptr<const CompiledModuleHandle> CompileModule(
      std::unique_ptr<llvm::Module> module,
      std::unique_ptr<llvm::LLVMContext> context,
      std::string_view dump_tag = {},
      JitCompileTier tier = JitCompileTier::kTierB, uint64_t ir_build_us = 0,
      uint32_t context_uses = UINT32_MAX,
      JitPipelineShape pipeline_shape = JitPipelineShape::kExplicitVec);
  void RemoveTracker(const llvm::orc::ResourceTrackerSP& tracker) noexcept;
  [[nodiscard]] uint64_t TotalCompilesForTest() const noexcept {
    return total_compiles_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] uint64_t TotalCompilesByTierForTest(
      JitCompileTier tier) const noexcept {
    const auto idx = static_cast<size_t>(tier);
    return idx < kJitCompileTierCount
               ? compiles_by_tier_[idx].load(std::memory_order_relaxed)
               : 0;
  }
  [[nodiscard]] uint64_t TotalRemovalsForTest() const noexcept {
    return total_removals_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] JitSlabStatsForTest SlabStatsForTest() const noexcept;
  [[nodiscard]] size_t SetSlabCapForTest(size_t max_committed_bytes) noexcept;
  [[nodiscard]] uint64_t ContextReusesForTest() const noexcept;
  [[nodiscard]] size_t IdleContextsForTest() const noexcept;

 private:
  struct CompilerPool;
  SharedOrcJitEngine();
  ~SharedOrcJitEngine();
  // Owned only on LLVM 21/22 (null on LLVM >= 23, where LLJIT owns the slab).
  // Declared before `jit_` so LLJIT tears down ObjectLinkingLayer first.
  std::unique_ptr<SlabJitLinkMemoryManager> owned_slab_mm_;
  std::unique_ptr<llvm::orc::LLJIT> jit_;
  SlabJitLinkMemoryManager* slab_mm_{nullptr};
  std::unique_ptr<llvm::orc::JITTargetMachineBuilder> jtmb_;
  std::unique_ptr<CompilerPool> compiler_pool_;
  llvm::DataLayout data_layout_{""};
  std::string cpu_, features_;
  alignas(64) std::mutex link_mu_;
  alignas(64) std::atomic<uint64_t> module_seq_{0};
  alignas(64) std::atomic<uint64_t> total_compiles_{0};
  alignas(64) std::array<std::atomic<uint64_t>,
                         kJitCompileTierCount> compiles_by_tier_{};
  alignas(64) std::atomic<uint64_t> total_removals_{0};
};

// Target-natural explicit SIMD lane width for 64-bit elements (M1): always a
// power-of-2 divisor of 64 (AVX-512 -> 8, or 4 when `prefer_bits == 256`;
// AVX2 -> 4; NEON/fallback -> 2).
[[nodiscard]] inline unsigned SimdLaneWidth64(
    llvm::StringRef features, uint16_t prefer_bits = 0) noexcept {
  if (features.contains("+avx512f")) return prefer_bits == 256U ? 4U : 8U;
  if (features.contains("+avx2")) return 4U;
  return 2U;
}

// Target-natural explicit SIMD lane width for 8-bit elements (DI-09):
// AVX-512BW -> 64, AVX2 -> 32, SSSE3/NEON -> 16, else 0 (scalar fallback).
[[nodiscard]] inline unsigned SimdLaneWidth8(
    llvm::StringRef features) noexcept {
#if defined(__x86_64__) || defined(_M_X64)
  if (features.contains("+avx512bw")) return 64U;
  if (features.contains("+avx2")) return 32U;
  if (features.contains("+ssse3")) return 16U;
#elif defined(__aarch64__) || defined(_M_ARM64)
  if (features.contains("+neon")) return 16U;
#else
  (void)features;
#endif
  return 0U;
}

// Target-natural explicit SIMD lane width for `elem_bits` in {8, 16, 32, 64}
// (C4 narrow-width SIMD, AVX2/AVX-512BW/NEON symmetric). Always returns a
// power-of-2 divisor of 64 matching `EmitLoopRegion<W>`.
[[nodiscard]] inline unsigned SimdLaneWidthForBits(
    llvm::StringRef features, uint8_t elem_bits,
    uint16_t prefer_bits = 0) noexcept {
  const bool allow_512 = (prefer_bits != 256U);
  unsigned vec_bits = 128U;
  if (elem_bits <= 16U) {
    if (allow_512 && features.contains("+avx512bw")) {
      vec_bits = 512U;
    } else if (features.contains("+avx2")) {
      vec_bits = 256U;
    }
  } else {
    if (allow_512 && features.contains("+avx512f")) {
      vec_bits = 512U;
    } else if (features.contains("+avx2")) {
      vec_bits = 256U;
    }
  }
  const unsigned bits =
      elem_bits == 8U || elem_bits == 16U || elem_bits == 32U ? elem_bits : 64U;
  return vec_bits / bits;
}

inline llvm::Function* IntrinsicDecl(llvm::Module* module,
                                     llvm::Intrinsic::ID id,
                                     llvm::ArrayRef<llvm::Type*> tys) {
  return llvm::Intrinsic::getOrInsertDeclaration(module, id, tys);
}

inline void SetCodeGenOptLevel(llvm::orc::JITTargetMachineBuilder& jtmb,
                               JitCompileTier tier) {
  const bool diag = tier == JitCompileTier::kTierD;
  jtmb.setCodeGenOptLevel(diag ? llvm::CodeGenOptLevel::None
                               : llvm::CodeGenOptLevel::Default);
}

// LLVM 21+ uses captures(none) instead of Attribute::NoCapture.
inline void AddNoCaptureParamAttr(llvm::Function* fn, unsigned idx) {
  fn->addParamAttr(idx, llvm::Attribute::getWithCaptureInfo(
                            fn->getContext(), llvm::CaptureInfo::none()));
}

template <typename AttrOwner>
inline void RemoveNoCaptureParamAttr(AttrOwner* owner, unsigned idx) {
  owner->removeParamAttr(idx, llvm::Attribute::Captures);
}

// Removes optional M2/M3 parameter attributes (leaving ABI attributes such as
// byval/sret and their required alignment intact).
template <typename AttrOwner>
inline void RemoveOptionalParamAttrs(AttrOwner* owner, unsigned idx,
                                     bool keep_align) {
  using A = llvm::Attribute;
  static constexpr A::AttrKind kKinds[] = {
      A::NoAlias,         A::ReadOnly,
      A::WriteOnly,       A::ReadNone,
      A::NonNull,         A::NoUndef,
      A::Dereferenceable, A::DereferenceableOrNull,
      A::NoFree,          A::Range,
      A::NoFPClass,       A::Writable,
      A::DeadOnUnwind,
#if LLVM_VERSION_MAJOR >= 23
      A::DeadOnReturn,
#endif
  };
  for (A::AttrKind kind : kKinds) {
    owner->removeParamAttr(idx, kind);
  }
  RemoveNoCaptureParamAttr(owner, idx);
  if (!keep_align) {
    owner->removeParamAttr(idx, A::Alignment);
  }
}

template <typename AttrOwner>
inline void RemoveOptionalRetAttrs(AttrOwner* owner) {
  using A = llvm::Attribute;
  static constexpr A::AttrKind kKinds[] = {
      A::NoAlias,
      A::NonNull,
      A::NoUndef,
      A::Dereferenceable,
      A::DereferenceableOrNull,
      A::Alignment,
      A::Range,
      A::NoFPClass,
  };
  for (A::AttrKind kind : kKinds) {
    owner->removeRetAttr(kind);
  }
}

// Removes optional alias/effect function or call-site attributes while keeping
// NoUnwind (all runtime helpers are noexcept), NoInline, and target attrs.
template <typename AttrOwner>
inline void RemoveOptionalFnAttrs(AttrOwner* owner) {
  using A = llvm::Attribute;
  static constexpr A::AttrKind kKinds[] = {
      A::Memory,     A::ReadOnly, A::WriteOnly, A::ReadNone,
      A::WillReturn, A::NoFree,   A::NoSync,    A::Cold,
  };
  for (A::AttrKind kind : kKinds) {
    owner->removeFnAttr(kind);
  }
}

// Drops poison-generating flags (nsw/nuw/exact/inbounds/disjoint/nneg/...) and
// optional M2/M3/M7 metadata from an instruction. Preserves LoadInst/StoreInst
// alignment (e.g. `align 1` for unaligned accesses) and MD_loop (handled
// separately per loop header).
inline void DropOptionalInstructionAnnotations(llvm::Instruction& inst) {
  inst.dropPoisonGeneratingAnnotations();
  static constexpr unsigned kOptionalMd[] = {
      llvm::LLVMContext::MD_tbaa,
      llvm::LLVMContext::MD_tbaa_struct,
      llvm::LLVMContext::MD_prof,
      llvm::LLVMContext::MD_range,
      llvm::LLVMContext::MD_invariant_load,
      llvm::LLVMContext::MD_alias_scope,
      llvm::LLVMContext::MD_noalias,
      llvm::LLVMContext::MD_nonnull,
      llvm::LLVMContext::MD_dereferenceable,
      llvm::LLVMContext::MD_dereferenceable_or_null,
      llvm::LLVMContext::MD_align,
      llvm::LLVMContext::MD_noundef,
      llvm::LLVMContext::MD_noalias_addrspace,
#if LLVM_VERSION_MAJOR >= 23
      llvm::LLVMContext::MD_nofpclass,
#endif
  };
  for (unsigned kind : kOptionalMd) {
    if (inst.getMetadata(kind) != nullptr) {
      inst.setMetadata(kind, nullptr);
    }
  }
  if (auto* cb = llvm::dyn_cast<llvm::CallBase>(&inst)) {
    const llvm::Function* callee = cb->getCalledFunction();
    if (callee == nullptr || !callee->isIntrinsic()) {
      RemoveOptionalFnAttrs(cb);
      RemoveOptionalRetAttrs(cb);
      for (unsigned i = 0; i < cb->arg_size(); ++i) {
        const bool keep_align = cb->paramHasAttr(i, llvm::Attribute::ByVal) ||
                                cb->paramHasAttr(i, llvm::Attribute::StructRet);
        RemoveOptionalParamAttrs(cb, i, keep_align);
      }
    }
  }
}

// Attaches M3 Proven nonnull/alignment/dereferenceable parameter attributes
// (stripped by RemoveOptionalParamAttrs in Tier D).
inline void SetParamNonNullAlignDeref(llvm::Function* fn, unsigned idx,
                                      uint64_t align_bytes,
                                      uint64_t deref_bytes) {
  if (deref_bytes == 0) return;
  auto& ctx = fn->getContext();
  fn->addParamAttr(idx, llvm::Attribute::NonNull);
  fn->addParamAttr(
      idx, llvm::Attribute::getWithDereferenceableBytes(ctx, deref_bytes));
  if (align_bytes > 1) {
    fn->addParamAttr(
        idx, llvm::Attribute::getWithAlignment(ctx, llvm::Align(align_bytes)));
  }
}

// Attaches M3 half-open signed !range metadata [lo, hi + 1) to a LoadInst or
// CallBase when [lo, hi] is a proper subset of i64 (stripped in Tier D).
inline void SetSignedRangeMetadata(llvm::Instruction* inst, int64_t lo,
                                   int64_t hi) {
  if (!inst || lo > hi || hi == INT64_MAX ||
      (!llvm::isa<llvm::LoadInst>(inst) && !llvm::isa<llvm::CallBase>(inst)))
    return;
  if (!inst->getType()->isIntegerTy(64)) return;
  llvm::MDBuilder mdb(inst->getContext());
  inst->setMetadata(
      llvm::LLVMContext::MD_range,
      mdb.createRange(llvm::APInt(64, static_cast<uint64_t>(lo), true),
                      llvm::APInt(64, static_cast<uint64_t>(hi + 1), true)));
}

// Attaches ZoneMap/stage_opt-proven `!nofpclass(nan inf)` metadata
// (fcNan | fcInf == 519) to FP-typed loads (stripped in Tier D). Strictly zero
// fast-math flags (`fast`/`reassoc`/`contract`/`nsz`).
inline void SetNoFpClassNanInfMetadata(llvm::Instruction* inst) {
#if LLVM_VERSION_MAJOR >= 23
  if (!inst || !llvm::isa<llvm::LoadInst>(inst)) return;
  if (!inst->getType()->isFPOrFPVectorTy()) return;
  auto& ctx = inst->getContext();
  constexpr uint32_t kNanInfMask =
      static_cast<uint32_t>(llvm::fcNan | llvm::fcInf);
  static_assert(kNanInfMask == 519U);
  inst->setMetadata(
      llvm::LLVMContext::MD_nofpclass,
      llvm::MDNode::get(ctx,
                        llvm::ConstantAsMetadata::get(llvm::ConstantInt::get(
                            llvm::Type::getInt32Ty(ctx), kNanInfMask))));
#else
  (void)inst;
#endif
}

inline void SetFunctionMemoryEffects(llvm::Function* fn,
                                     llvm::MemoryEffects effects) {
  fn->setMemoryEffects(effects);
}

inline void SetCallMemoryEffects(llvm::CallInst* call,
                                 llvm::MemoryEffects effects) {
  call->setMemoryEffects(effects);
}

// Builds explicit per-location MemoryEffects starting from none() so helpers
// do not implicitly claim ModRef on InaccessibleMem, ErrnoMem, or TargetMem.
inline llvm::MemoryEffects HelperMemoryEffects(
    llvm::ModRefInfo arg_mem, llvm::ModRefInfo other_mem,
    llvm::ModRefInfo inaccessible_mem = llvm::ModRefInfo::NoModRef,
    llvm::ModRefInfo errno_mem = llvm::ModRefInfo::NoModRef) {
  return llvm::MemoryEffects::none()
      .getWithModRef(llvm::IRMemLocation::ArgMem, arg_mem)
      .getWithModRef(llvm::IRMemLocation::Other, other_mem)
      .getWithModRef(llvm::IRMemLocation::InaccessibleMem, inaccessible_mem)
      .getWithModRef(llvm::IRMemLocation::ErrnoMem, errno_mem);
}

struct IrUnit {
  std::chrono::steady_clock::time_point build_start;
  std::unique_ptr<llvm::LLVMContext> ctx;
  uint32_t ctx_uses{0};
  std::unique_ptr<llvm::Module> mod;
  llvm::IRBuilder<> b;
  llvm::Type *i1, *i8, *i16, *i32, *i64, *i128, *ptr, *void_ty;

  explicit IrUnit(llvm::StringRef module_name)
      : IrUnit(module_name, SharedOrcJitEngine::Global().AcquireContext()) {}

  ~IrUnit() {
    b.ClearInsertionPoint();
    mod.reset();
    if (ctx) {
      SharedOrcJitEngine::Global().ReleaseContext({std::move(ctx), ctx_uses});
    }
  }

  IrUnit(const IrUnit&) = delete;
  IrUnit& operator=(const IrUnit&) = delete;

 private:
  IrUnit(llvm::StringRef module_name, SharedOrcJitEngine::PooledContext pooled)
      : build_start(std::chrono::steady_clock::now()),
        ctx(std::move(pooled.ctx)),
        ctx_uses(pooled.uses),
        mod(std::make_unique<llvm::Module>(module_name, *ctx)),
        b(*ctx),
        i1(b.getInt1Ty()),
        i8(b.getInt8Ty()),
        i16(b.getInt16Ty()),
        i32(b.getInt32Ty()),
        i64(b.getInt64Ty()),
        i128(b.getInt128Ty()),
        ptr(llvm::PointerType::getUnqual(*ctx)),
        void_ty(b.getVoidTy()) {
    mod->setDataLayout(SharedOrcJitEngine::Global().HostDataLayout());
  }

 public:
  [[nodiscard]] llvm::Function* CreateFn(
      llvm::Type* ret, llvm::ArrayRef<llvm::Type*> args, llvm::StringRef name,
      llvm::GlobalValue::LinkageTypes linkage = llvm::Function::ExternalLinkage,
      llvm::ArrayRef<unsigned> noalias_args = {},
      llvm::ArrayRef<unsigned> readonly_args = {},
      llvm::ArrayRef<unsigned> writeonly_args = {},
      llvm::ArrayRef<unsigned> nocapture_args = {}) const {
    auto* fn = llvm::Function::Create(llvm::FunctionType::get(ret, args, false),
                                      linkage, name, *mod);
    for (unsigned idx : noalias_args) {
      fn->addParamAttr(idx, llvm::Attribute::NoAlias);
    }
    for (unsigned idx : readonly_args) {
      fn->addParamAttr(idx, llvm::Attribute::ReadOnly);
    }
    for (unsigned idx : writeonly_args) {
      fn->addParamAttr(idx, llvm::Attribute::WriteOnly);
    }
    for (unsigned idx : nocapture_args) {
      AddNoCaptureParamAttr(fn, idx);
    }
    return fn;
  }
  [[nodiscard]] llvm::Function* DeclareHelper(
      llvm::StringRef name, llvm::Type* ret, llvm::ArrayRef<llvm::Type*> args,
      llvm::MemoryEffects effects, llvm::ArrayRef<unsigned> readonly_args = {},
      llvm::ArrayRef<unsigned> nocapture_args = {},
      bool no_sync_no_free = false, bool preserve_most = false) const {
    if (auto* existing = mod->getFunction(name)) {
      const auto merged = existing->getMemoryEffects() | effects;
      if (merged != existing->getMemoryEffects()) {
        SetFunctionMemoryEffects(existing, merged);
      }
      if (!no_sync_no_free) {
        existing->removeFnAttr(llvm::Attribute::NoSync);
        existing->removeFnAttr(llvm::Attribute::NoFree);
      }
      return existing;
    }
    auto* fn = CreateFn(ret, args, name, llvm::Function::ExternalLinkage, {},
                        readonly_args, {}, nocapture_args);
#if defined(__clang__) && (defined(__x86_64__) || defined(__aarch64__))
    if (preserve_most) {
      fn->setCallingConv(llvm::CallingConv::PreserveMost);
    }
#else
    (void)preserve_most;
#endif
    fn->addFnAttr(llvm::Attribute::NoUnwind);
    fn->addFnAttr(llvm::Attribute::WillReturn);
    if (no_sync_no_free) {
      fn->addFnAttr(llvm::Attribute::NoSync);
      fn->addFnAttr(llvm::Attribute::NoFree);
    }
    SetFunctionMemoryEffects(fn, effects);
    return fn;
  }
  // Coarse, code-key-independent branch weights for cold exits (M7).
  static constexpr uint32_t kColdWeight = 1;
  static constexpr uint32_t kHotWeight = (1U << 20) - 1;
  [[nodiscard]] llvm::MDNode* BranchWeights(uint32_t true_weight,
                                            uint32_t false_weight) const {
    return llvm::MDBuilder(*ctx).createBranchWeights(true_weight, false_weight);
  }
  [[nodiscard]] llvm::MDNode* UnlikelyWeights() const {
    return BranchWeights(kColdWeight, kHotWeight);
  }
  [[nodiscard]] llvm::MDNode* LikelyWeights() const {
    return BranchWeights(kHotWeight, kColdWeight);
  }

  [[nodiscard]] llvm::BasicBlock* BB(llvm::Function* fn,
                                     const llvm::Twine& name = "") const {
    return llvm::BasicBlock::Create(*ctx, name, fn);
  }
  using V = llvm::Value*;
  using T = llvm::Type*;
  using B = llvm::BasicBlock*;
  using F = llvm::Function*;
  B Entry(F fn) {
    auto* e = BB(fn, "entry");
    b.SetInsertPoint(e);
    return e;
  }
  [[nodiscard]] F Intrinsic(llvm::Intrinsic::ID id,
                            llvm::ArrayRef<T> tys) const {
    return IntrinsicDecl(mod.get(), id, tys);
  }
  llvm::ConstantInt* I32(uint32_t v) { return b.getInt32(v); }
  llvm::ConstantInt* I64(uint64_t v) { return b.getInt64(v); }
  V Z8(V v) { return b.CreateZExt(v, i8); }
  V Z64(V v) { return b.CreateZExt(v, i64); }
  V Add(V x, V y) { return b.CreateAdd(x, y); }
  V Sub(V x, V y) { return b.CreateSub(x, y); }
  V Mul(V x, V y) { return b.CreateMul(x, y); }
  V And(V x, V y) { return b.CreateAnd(x, y); }
  V Or(V x, V y) { return b.CreateOr(x, y); }
  V Xor(V x, V y) { return b.CreateXor(x, y); }
  V Shl(V x, V y) { return b.CreateShl(x, y); }
  V LShr(V x, V y) { return b.CreateLShr(x, y); }
  V Not(V x) { return b.CreateNot(x); }
  V Eq(V x, V y) { return b.CreateICmpEQ(x, y); }
  V Ne(V x, V y) { return b.CreateICmpNE(x, y); }
  V Ult(V x, V y) { return b.CreateICmpULT(x, y); }
  V Ule(V x, V y) { return b.CreateICmpULE(x, y); }
  V Slt(V x, V y) { return b.CreateICmpSLT(x, y); }
  V Sgt(V x, V y) { return b.CreateICmpSGT(x, y); }
  V Sel(V c, V t, V f) { return b.CreateSelect(c, t, f); }
  V Store(V v, V p) { return b.CreateStore(v, p); }
  V Cttz(V v) {
    return b.CreateCall(Intrinsic(llvm::Intrinsic::cttz, {v->getType()}),
                        {v, b.getTrue()});
  }
  llvm::LoadInst* Load(T ty, V p, unsigned align = 0) {
    auto* ld = b.CreateLoad(ty, p);
    if (align > 0) {
      ld->setAlignment(llvm::Align(align));
    }
    return ld;
  }
  llvm::LoadInst* LoadAt(T ty, V base, V idx, unsigned align = 0,
                         bool inbounds = false) {
    return Load(ty,
                inbounds ? b.CreateInBoundsGEP(ty, base, idx)
                         : b.CreateGEP(ty, base, idx),
                align);
  }
  llvm::StoreInst* StoreAt(T ty, V val, V base, V idx, unsigned align = 0,
                           bool inbounds = false) {
    auto* st = b.CreateStore(val, inbounds ? b.CreateInBoundsGEP(ty, base, idx)
                                           : b.CreateGEP(ty, base, idx));
    if (align > 0) {
      st->setAlignment(llvm::Align(align));
    }
    return st;
  }
  llvm::PHINode* Phi2(T ty, V v0, B b0, V v1, B b1,
                      const llvm::Twine& name = "") {
    auto* phi = b.CreatePHI(ty, 2, name);
    phi->addIncoming(v0, b0);
    phi->addIncoming(v1, b1);
    return phi;
  }
  template <typename TrueFn, typename FalseFn>
  V IfElse(V cond, const llvm::Twine& pfx, TrueFn&& t_fn, FalseFn&& f_fn) {
    auto* fn = b.GetInsertBlock()->getParent();
    auto *tb = BB(fn, pfx + ".t"), *fb = BB(fn, pfx + ".f"),
         *mb = BB(fn, pfx + ".m");
    b.CreateCondBr(cond, tb, fb);
    b.SetInsertPoint(tb);
    V vt = t_fn();
    auto* te = b.GetInsertBlock();
    b.CreateBr(mb);
    b.SetInsertPoint(fb);
    V vf = f_fn();
    auto* fe = b.GetInsertBlock();
    b.CreateBr(mb);
    b.SetInsertPoint(mb);
    return Phi2(vt->getType(), vt, te, vf, fe);
  }
  // When `nuw_step` is true, the caller must guarantee `cur + step` never wraps
  // unsigned for any `cur < end` reached by the loop (e.g. `step == 1`, or
  // `step == 2` when `end - start` is even).
  template <typename BodyFn>
  std::vector<V> ForLoop(F fn, V start, V end, V step, llvm::ArrayRef<V> inits,
                         B done_bb, const std::string& tag, BodyFn&& body,
                         bool nuw_step = false,
                         bool disable_vec_unroll = false) {
    auto* pred = b.GetInsertBlock();
    auto *hdr = BB(fn, tag + ".h"), *body_bb = BB(fn, tag + ".b");
    const bool own_done = (done_bb == nullptr);
    if (own_done) {
      done_bb = BB(fn, tag + ".d");
    }
    b.CreateBr(hdr);
    b.SetInsertPoint(hdr);
    auto* cur = b.CreatePHI(start->getType(), 2);
    cur->addIncoming(start, pred);
    std::vector<llvm::PHINode*> phis;
    std::vector<V> out;
    for (V init : inits) {
      auto* p = b.CreatePHI(init->getType(), 2);
      p->addIncoming(init, pred);
      phis.push_back(p);
      out.push_back(p);
    }
    b.CreateCondBr(Ult(cur, end), body_bb, done_bb);
    b.SetInsertPoint(body_bb);
    auto next_vals = body(cur, phis);
    auto* latch = b.GetInsertBlock();
    cur->addIncoming(nuw_step ? b.CreateAdd(cur, step, "", /*HasNUW=*/true,
                                            /*HasNSW=*/false)
                              : Add(cur, step),
                     latch);
    for (size_t i = 0; i < phis.size(); ++i) {
      phis[i]->addIncoming(next_vals[i], latch);
    }
    auto* back_br = b.CreateBr(hdr);
    if (disable_vec_unroll) {
      auto& lctx = *ctx;
      auto* no_vec = llvm::MDNode::get(
          lctx,
          {llvm::MDString::get(lctx, "llvm.loop.vectorize.enable"),
           llvm::ConstantAsMetadata::get(llvm::ConstantInt::getFalse(lctx))});
      auto* no_interleave = llvm::MDNode::get(
          lctx,
          {llvm::MDString::get(lctx, "llvm.loop.interleave.count"),
           llvm::ConstantAsMetadata::get(llvm::ConstantInt::get(i32, 1))});
      auto* no_unroll = llvm::MDNode::get(
          lctx, {llvm::MDString::get(lctx, "llvm.loop.unroll.disable")});
      auto* loop_id = llvm::MDNode::getDistinct(
          lctx, {nullptr, no_vec, no_interleave, no_unroll});
      loop_id->replaceOperandWith(0, loop_id);
      back_br->setMetadata(llvm::LLVMContext::MD_loop, loop_id);
    }
    if (own_done) {
      b.SetInsertPoint(done_bb);
    }
    return out;
  }
  // Emits a portable vectorized byte-table lookup (<64 x i8> AVX-512BW,
  // <32 x i8> AVX2, <16 x i8> SSSE3 pshufb or NEON tbl1), returning nullptr
  // when unsupported on the host/target.
  [[nodiscard]] llvm::Value* TryEmitSimdByteLutVec(
      llvm::Value* tbl_vec, llvm::Value* idx_vec, unsigned width,
      std::string_view target_features) {
#if defined(__x86_64__) || defined(_M_X64)
    if (width == 64U &&
        target_features.find("+avx512bw") != std::string_view::npos) {
      return b.CreateCall(
          Intrinsic(llvm::Intrinsic::x86_avx512_pshuf_b_512, {}),
          {tbl_vec, idx_vec});
    }
    if (width == 32U &&
        target_features.find("+avx2") != std::string_view::npos) {
      return b.CreateCall(Intrinsic(llvm::Intrinsic::x86_avx2_pshuf_b, {}),
                          {tbl_vec, idx_vec});
    }
    const bool has_ssse3 =
        target_features.find("+ssse3") != std::string_view::npos ||
        (target_features.find("+avx2") != std::string_view::npos &&
         target_features.find("-ssse3") == std::string_view::npos);
    if (width == 16U && has_ssse3) {
      return b.CreateCall(Intrinsic(llvm::Intrinsic::x86_ssse3_pshuf_b_128, {}),
                          {tbl_vec, idx_vec});
    }
#elif defined(__aarch64__) || defined(_M_ARM64)
    if (width == 16U &&
        target_features.find("+neon") != std::string_view::npos) {
      auto* vec_ty = llvm::FixedVectorType::get(i8, 16);
      return b.CreateCall(
          Intrinsic(llvm::Intrinsic::aarch64_neon_tbl1, {vec_ty}),
          {tbl_vec, idx_vec});
    }
#else
    (void)tbl_vec;
    (void)idx_vec;
    (void)width;
    (void)target_features;
#endif
    return nullptr;
  }
  // Emits a 16-byte SIMD table lookup (SSSE3/AVX2 pshufb or NEON tbl1) for
  // idx in [0, 15], returning nullptr when unsupported on the host/target.
  [[nodiscard]] llvm::Value* TryEmitSimdByteLut16(
      const std::array<uint8_t, 16>& bytes, llvm::Value* idx,
      std::string_view target_features) {
    auto* vec_ty = llvm::FixedVectorType::get(i8, 16);
    auto* tbl = llvm::ConstantDataVector::get(*ctx, bytes);
    auto* shuf_idx = b.CreateInsertElement(llvm::Constant::getNullValue(vec_ty),
                                           b.CreateTrunc(idx, i8), I64(0));
    auto* res_vec = TryEmitSimdByteLutVec(tbl, shuf_idx, 16U, target_features);
    return res_vec != nullptr ? b.CreateExtractElement(res_vec, I64(0))
                              : nullptr;
  }
  std::shared_ptr<const CompiledModuleHandle> Compile(
      std::string_view dump_tag = {},
      JitCompileTier tier = JitCompileTier::kTierB,
      JitPipelineShape pipeline_shape = JitPipelineShape::kExplicitVec) {
    const auto ir_build_us = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - build_start)
            .count());
    b.ClearInsertionPoint();
    return SharedOrcJitEngine::Global().CompileModule(
        std::move(mod), std::move(ctx), dump_tag, tier, ir_build_us, ctx_uses,
        pipeline_shape);
  }
};

#endif  // TINYLAMB_HAS_LLVM

}  // namespace tinylamb::jit_detail

#endif  // TINYLAMB_EXPRESSION_JIT_RUNTIME_HPP
