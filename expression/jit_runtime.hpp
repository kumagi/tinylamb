/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_JIT_RUNTIME_HPP
#define TINYLAMB_EXPRESSION_JIT_RUNTIME_HPP

#include <algorithm>
#include <atomic>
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
#include <llvm/ExecutionEngine/Orc/Core.h>
#include <llvm/ExecutionEngine/Orc/LLJIT.h>
#include <llvm/IR/DataLayout.h>
#include <llvm/IR/LLVMContext.h>
#include <llvm/IR/Module.h>
#endif

namespace tinylamb::jit_detail {

// Global monotonic eviction epoch bumped whenever any JIT cache evicts or
// reclaims an entry. Bounded thread-local caches compare against this epoch on
// lookup and drop stale shared_ptr leases so evicted ResourceTrackers reclaim
// their native code promptly with zero use-after-free risk.
inline std::atomic<uint64_t>& JitEvictionEpoch() noexcept {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto& epoch = *new std::atomic<uint64_t>{1};
  return epoch;
}

inline void BumpJitEvictionEpoch() noexcept {
  JitEvictionEpoch().fetch_add(1, std::memory_order_release);
}

// Set by std::atexit when the process begins tearing down statics. Skips
// ResourceTracker::remove() during static destruction so ORC teardown never
// races LLVM's own UnwindInfoManager statics (SDOF safety).
inline std::atomic<bool>& JitProcessExitingFlag() noexcept {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto& exiting = *new std::atomic<bool>{false};
  return exiting;
}

inline bool IsJitProcessExiting() noexcept {
  return JitProcessExitingFlag().load(std::memory_order_acquire);
}

// Process-wide coordinator for all bounded JIT caches. Tracks aggregate cached
// code bytes, registers a single non-blocking ReclaimHook(kColumnar) with
// ProcessMemoryBudget, and enforces the global JIT code cache cap (default
// 64 MiB, scaling down under tight ProcessMemoryBudget columnar caps).
class JitCacheRegistry {
 public:
  static constexpr size_t kDefaultGlobalBudgetBytes = size_t{64} << 20;
  static constexpr size_t kMinGlobalBudgetBytes = size_t{4} << 20;

  static JitCacheRegistry& Global();

  using ReclaimFn = std::function<size_t(size_t target_bytes)>;

  void RegisterCache(ReclaimFn reclaim_fn);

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
    while (cur > 0) {
      const size_t next = cur > bytes ? cur - bytes : 0;
      if (total_cached_bytes_.compare_exchange_weak(
              cur, next, std::memory_order_relaxed,
              std::memory_order_relaxed)) {
        return;
      }
    }
  }

  [[nodiscard]] size_t TotalCachedBytes() const noexcept {
    return total_cached_bytes_.load(std::memory_order_relaxed);
  }

  [[nodiscard]] size_t EffectiveGlobalBudgetBytes() const noexcept {
    const size_t override_cap =
        test_budget_override_bytes_.load(std::memory_order_acquire);
    if (override_cap > 0) {
      return override_cap;
    }
    const size_t col_limit = ProcessMemoryBudget::Global().ColumnarPoolLimit();
    if (col_limit == 0) {
      return kDefaultGlobalBudgetBytes;
    }
    const size_t scaled = std::max(kMinGlobalBudgetBytes, col_limit / 4);
    return std::min(kDefaultGlobalBudgetBytes, scaled);
  }

  void SetGlobalBudgetOverrideForTest(size_t bytes) noexcept {
    test_budget_override_bytes_.store(bytes, std::memory_order_release);
  }

  // Reclaims up to `target_bytes` across registered JIT caches using
  // non-blocking try_lock on each cache. Safe to call from ProcessMemoryBudget
  // reclaim hooks without lock-order inversion.
  size_t Reclaim(size_t target_bytes) noexcept;

  void MaybeEnforceGlobalBudget() noexcept {
    const size_t budget = EffectiveGlobalBudgetBytes();
    const size_t total = TotalCachedBytes();
    if (total > budget) {
      (void)Reclaim(total - budget);
    }
  }

 private:
  JitCacheRegistry();

  alignas(64) std::mutex mu_;
  std::vector<ReclaimFn> reclaim_fns_;
  alignas(64) std::atomic<size_t> total_cached_bytes_{0};
  alignas(64) std::atomic<size_t> test_budget_override_bytes_{0};
  uint64_t reclaim_hook_id_{0};
};

// Keyed singleflight + bounded LRU cache.
//
// Lock discipline:
// - `mu_` is ONLY held for O(1) map lookup, LRU list splice, and in_flight_
//   table updates.
// - `compile_fn()` ALWAYS runs completely outside `mu_`, so distinct keys
//   compile 100% in parallel across cores, while concurrent callers for the
//   exact same key coalesce onto a single in-flight compilation.
// - Evicted `ValuePtr`s are ALWAYS destroyed after unlocking `mu_` so heavy
//   ResourceTracker::remove() teardown never blocks lookups.
// - `ReclaimTryLock()` uses `std::try_to_lock` on `mu_`, never blocking.
template <typename Key, typename ValuePtr, typename Hash = std::hash<Key>,
          typename KeyEqual = std::equal_to<Key>>
class SingleflightJitCache {
 public:
  SingleflightJitCache(size_t max_entries, size_t max_bytes)
      : max_entries_(std::max<size_t>(1, max_entries)),
        max_bytes_(std::max<size_t>(4096, max_bytes)) {
    JitCacheRegistry::Global().RegisterCache(
        [this](size_t target_bytes) -> size_t {
          return this->ReclaimTryLock(target_bytes);
        });
  }

  SingleflightJitCache(const SingleflightJitCache&) = delete;
  SingleflightJitCache& operator=(const SingleflightJitCache&) = delete;

  template <typename CompileFn, typename BytesFn>
  ValuePtr GetOrCompile(const Key& key, CompileFn&& compile_fn,
                        BytesFn&& bytes_fn, bool* out_cache_hit = nullptr) {
    std::shared_ptr<InFlight> wait_slot;
    std::shared_ptr<InFlight> my_slot;
    {
      std::scoped_lock lk(mu_);
      const auto it = map_.find(key);
      if (it != map_.end()) {
        lru_.splice(lru_.begin(), lru_, it->second);
        if (out_cache_hit != nullptr) {
          *out_cache_hit = true;
        }
        return it->second->value;
      }
      const auto fit = in_flight_.find(key);
      if (fit != in_flight_.end()) {
        wait_slot = fit->second;
      } else {
        my_slot = std::make_shared<InFlight>();
        in_flight_.emplace(key, my_slot);
      }
    }

    if (wait_slot != nullptr) {
      std::unique_lock wlk(wait_slot->m);
      wait_slot->cv.wait(wlk, [&] { return wait_slot->done; });
      if (out_cache_hit != nullptr) {
        *out_cache_hit = (wait_slot->result != nullptr);
      }
      return wait_slot->result;
    }

    if (out_cache_hit != nullptr) {
      *out_cache_hit = false;
    }

    // Ensure waiters are ALWAYS unblocked even if compile_fn throws.
    ValuePtr compiled{};
    bool published = false;
    struct FlightGuard {
      SingleflightJitCache* self;
      const Key* key_ptr;
      std::shared_ptr<InFlight>& slot;
      bool& done_flag;
      ~FlightGuard() {
        if (!done_flag) {
          {
            std::scoped_lock lk(self->mu_);
            const auto it = self->in_flight_.find(*key_ptr);
            if (it != self->in_flight_.end() && it->second == slot) {
              self->in_flight_.erase(it);
            }
          }
          {
            std::scoped_lock slk(slot->m);
            slot->result = ValuePtr{};
            slot->done = true;
          }
          slot->cv.notify_all();
        }
      }
    } guard{this, &key, my_slot, published};

    compiled = compile_fn();
    const size_t entry_bytes = compiled ? bytes_fn(compiled) : 0;

    std::vector<ValuePtr> evicted;
    size_t added_bytes = 0;
    {
      std::scoped_lock lk(mu_);
      const auto fit = in_flight_.find(key);
      if (fit != in_flight_.end() && fit->second == my_slot) {
        in_flight_.erase(fit);
      }
      if (compiled) {
        const auto existing = map_.find(key);
        if (existing != map_.end()) {
          // Another path already inserted this key; prefer existing entry.
          lru_.splice(lru_.begin(), lru_, existing->second);
          evicted.push_back(std::move(compiled));
          compiled = existing->second->value;
        } else {
          lru_.push_front(LruNode{key, compiled, entry_bytes});
          map_.emplace(key, lru_.begin());
          cached_bytes_ += entry_bytes;
          added_bytes = entry_bytes;
          if (added_bytes > 0) {
            JitCacheRegistry::Global().AddCachedBytes(added_bytes);
          }
          size_t evicted_bytes = 0;
          while ((map_.size() > max_entries_ ||
                  (cached_bytes_ > max_bytes_ && map_.size() > 1)) &&
                 !lru_.empty()) {
            LruNode& victim = lru_.back();
            map_.erase(victim.key);
            cached_bytes_ = cached_bytes_ >= victim.bytes
                                ? cached_bytes_ - victim.bytes
                                : 0;
            evicted_bytes += victim.bytes;
            evicted.push_back(std::move(victim.value));
            lru_.pop_back();
          }
          if (evicted_bytes > 0) {
            JitCacheRegistry::Global().SubCachedBytes(evicted_bytes);
          }
        }
      }
    }

    {
      std::scoped_lock slk(my_slot->m);
      my_slot->result = compiled;
      my_slot->done = true;
    }
    published = true;
    my_slot->cv.notify_all();

    if (!evicted.empty()) {
      BumpJitEvictionEpoch();
      evicted.clear();
    }
    if (added_bytes > 0) {
      JitCacheRegistry::Global().MaybeEnforceGlobalBudget();
    }
    return compiled;
  }

  // Accounts for bytes added lazily to an existing cached entry (such as
  // on-demand compiled variants). Matches `expected_ptr` under `mu_` so an
  // entry that was already evicted or replaced is never double-counted or
  // leaked. Must be called without holding any entry-local mutex.
  bool AddEntryBytes(const Key& key,
                     const typename ValuePtr::element_type* expected_ptr,
                     size_t delta_bytes) {
    if (delta_bytes == 0 || expected_ptr == nullptr) {
      return false;
    }
    bool updated = false;
    std::vector<ValuePtr> evicted;
    {
      std::scoped_lock lk(mu_);
      const auto it = map_.find(key);
      if (it != map_.end() && it->second->value.get() == expected_ptr) {
        it->second->bytes += delta_bytes;
        cached_bytes_ += delta_bytes;
        JitCacheRegistry::Global().AddCachedBytes(delta_bytes);
        lru_.splice(lru_.begin(), lru_, it->second);
        updated = true;
        size_t evicted_bytes = 0;
        while (cached_bytes_ > max_bytes_ && map_.size() > 1 && !lru_.empty()) {
          LruNode& victim = lru_.back();
          map_.erase(victim.key);
          cached_bytes_ =
              cached_bytes_ >= victim.bytes ? cached_bytes_ - victim.bytes : 0;
          evicted_bytes += victim.bytes;
          evicted.push_back(std::move(victim.value));
          lru_.pop_back();
        }
        if (evicted_bytes > 0) {
          JitCacheRegistry::Global().SubCachedBytes(evicted_bytes);
        }
      }
    }
    if (!evicted.empty()) {
      BumpJitEvictionEpoch();
      evicted.clear();
    }
    if (updated) {
      JitCacheRegistry::Global().MaybeEnforceGlobalBudget();
    }
    return updated;
  }

  size_t ReclaimTryLock(size_t target_bytes) noexcept {
    std::vector<ValuePtr> evicted;
    size_t freed = 0;
    {
      std::unique_lock lk(mu_, std::try_to_lock);
      if (!lk.owns_lock() || lru_.empty()) {
        return 0;
      }
      while (!lru_.empty() && (target_bytes == 0 || freed < target_bytes)) {
        LruNode& victim = lru_.back();
        const size_t b = victim.bytes;
        map_.erase(victim.key);
        cached_bytes_ = cached_bytes_ >= b ? cached_bytes_ - b : 0;
        freed += b;
        evicted.push_back(std::move(victim.value));
        lru_.pop_back();
      }
      if (freed > 0) {
        JitCacheRegistry::Global().SubCachedBytes(freed);
      }
    }
    if (!evicted.empty()) {
      BumpJitEvictionEpoch();
      evicted.clear();
    }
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

  alignas(64) mutable std::mutex mu_;
  ListType lru_;
  std::unordered_map<Key, ListIter, Hash, KeyEqual> map_;
  std::unordered_map<Key, std::shared_ptr<InFlight>, Hash, KeyEqual> in_flight_;
  size_t cached_bytes_{0};
  size_t max_entries_;
  size_t max_bytes_;
};

// Bounded thread-local lookup cache holding shared_ptr leases, invalidated
// automatically whenever JitEvictionEpoch() advances so evicted JIT code is
// released promptly and never suffers use-after-free.
template <typename Key, typename ValuePtr, size_t kMaxEntries = 64,
          typename Hash = std::hash<Key>,
          typename KeyEqual = std::equal_to<Key>>
class BoundedTlsJitCache {
 public:
  ValuePtr Lookup(const Key& key) {
    const uint64_t cur_epoch =
        JitEvictionEpoch().load(std::memory_order_acquire);
    if (seen_epoch_ != cur_epoch) {
      entries_.clear();
      seen_epoch_ = cur_epoch;
      return ValuePtr{};
    }
    const auto it = entries_.find(key);
    return it == entries_.end() ? ValuePtr{} : it->second;
  }

  void Insert(const Key& key, const ValuePtr& value) {
    if (!value) {
      return;
    }
    const uint64_t cur_epoch =
        JitEvictionEpoch().load(std::memory_order_acquire);
    if (seen_epoch_ != cur_epoch) {
      entries_.clear();
      seen_epoch_ = cur_epoch;
    }
    if (entries_.size() >= kMaxEntries && !entries_.contains(key)) {
      entries_.erase(entries_.begin());
    }
    entries_[key] = value;
  }

 private:
  uint64_t seen_epoch_{0};
  std::unordered_map<Key, ValuePtr, Hash, KeyEqual> entries_;
};

#ifdef TINYLAMB_HAS_LLVM

// Handle owning one compiled module's ResourceTracker inside the shared
// process-wide LLJIT and its ProcessMemoryBudget(kColumnar) reservation.
class CompiledModuleHandle {
 public:
  CompiledModuleHandle(llvm::orc::ResourceTrackerSP tracker,
                       std::vector<std::pair<std::string, void*>> symbols,
                       size_t charged_bytes, bool charged_to_budget)
      : tracker_(std::move(tracker)),
        symbols_(std::move(symbols)),
        charged_bytes_(charged_bytes),
        charged_to_budget_(charged_to_budget) {}

  CompiledModuleHandle(const CompiledModuleHandle&) = delete;
  CompiledModuleHandle& operator=(const CompiledModuleHandle&) = delete;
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

 private:
  llvm::orc::ResourceTrackerSP tracker_;
  std::vector<std::pair<std::string, void*>> symbols_;
  size_t charged_bytes_{0};
  bool charged_to_budget_{false};
};

// Process-wide shared LLVM ORC LLJIT runtime.
//
// - Detects host target & builds ONE shared LLJIT once at startup.
// - Runs LLVM O3 middle-end optimization AND MC object-file codegen completely
//   lock-free in parallel across calling threads.
// - Links object buffers into the shared MainJITDylib under per-module
//   ResourceTrackerSPs with unique mangled suffixes so modules never collide
//   and can be individually evicted without tearing down the shared LLJIT.
class SharedOrcJitEngine {
 public:
  static SharedOrcJitEngine& Global();

  [[nodiscard]] bool Available() const noexcept { return jit_ != nullptr; }

  [[nodiscard]] const llvm::DataLayout& HostDataLayout() const noexcept {
    return data_layout_;
  }

  [[nodiscard]] std::shared_ptr<const CompiledModuleHandle> CompileModule(
      std::unique_ptr<llvm::Module> module,
      std::unique_ptr<llvm::LLVMContext> context,
      std::string_view dump_tag = {});

  void RemoveTracker(llvm::orc::ResourceTrackerSP tracker) noexcept;

  [[nodiscard]] uint64_t TotalCompilesForTest() const noexcept {
    return total_compiles_.load(std::memory_order_relaxed);
  }

  [[nodiscard]] uint64_t TotalRemovalsForTest() const noexcept {
    return total_removals_.load(std::memory_order_relaxed);
  }

 private:
  SharedOrcJitEngine();

  std::unique_ptr<llvm::orc::LLJIT> jit_;
  std::unique_ptr<llvm::orc::JITTargetMachineBuilder> jtmb_;
  llvm::DataLayout data_layout_{""};
  std::string target_triple_;
  std::string cpu_;
  std::string features_;
  alignas(64) std::mutex link_mu_;
  alignas(64) std::atomic<uint64_t> module_seq_{0};
  alignas(64) std::atomic<uint64_t> total_compiles_{0};
  alignas(64) std::atomic<uint64_t> total_removals_{0};
};

#endif  // TINYLAMB_HAS_LLVM

}  // namespace tinylamb::jit_detail

#endif  // TINYLAMB_EXPRESSION_JIT_RUNTIME_HPP
