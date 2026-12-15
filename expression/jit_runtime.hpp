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
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wcpp"
#include <llvm/Config/llvm-config.h>
#include <llvm/ExecutionEngine/Orc/Core.h>
#include <llvm/ExecutionEngine/Orc/LLJIT.h>
#include <llvm/IR/BasicBlock.h>
#include <llvm/IR/DataLayout.h>
#include <llvm/IR/DerivedTypes.h>
#include <llvm/IR/Function.h>
#include <llvm/IR/IRBuilder.h>
#include <llvm/IR/Intrinsics.h>
#include <llvm/IR/LLVMContext.h>
#include <llvm/IR/Module.h>
#pragma GCC diagnostic pop
#endif

namespace tinylamb::jit_detail {

// Global monotonic eviction epoch for bounded TLS cache invalidation.
inline std::atomic<uint64_t>& JitEvictionEpoch() noexcept {
  static std::atomic<uint64_t> epoch{1};
  return epoch;
}
inline void BumpJitEvictionEpoch() noexcept {
  JitEvictionEpoch().fetch_add(1, std::memory_order_release);
}

// Set by std::atexit to skip ResourceTracker::remove() during static teardown.
inline std::atomic<bool>& JitProcessExitingFlag() noexcept {
  static std::atomic<bool> exiting{false};
  return exiting;
}
inline bool IsJitProcessExiting() noexcept {
  return JitProcessExitingFlag().load(std::memory_order_acquire);
}

// Process-wide coordinator for bounded JIT caches (64 MiB default cap).
class JitCacheRegistry {
 public:
  static constexpr size_t kDefaultGlobalBudgetBytes = size_t{64} << 20;
  static constexpr size_t kMinGlobalBudgetBytes = size_t{4} << 20;
  using ReclaimFn = std::function<size_t(size_t target_bytes)>;

  static JitCacheRegistry& Global();
  void RegisterCache(ReclaimFn reclaim_fn);
  size_t Reclaim(size_t target_bytes) noexcept;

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
  [[nodiscard]] size_t TotalCachedBytes() const noexcept {
    return total_cached_bytes_.load(std::memory_order_relaxed);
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
  JitCacheRegistry();
  alignas(64) std::mutex mu_;
  std::vector<ReclaimFn> reclaim_fns_;
  alignas(64) std::atomic<size_t> total_cached_bytes_{0};
  alignas(64) std::atomic<size_t> test_budget_override_bytes_{0};
  uint64_t reclaim_hook_id_{0};
};

// Keyed singleflight + bounded LRU cache; compile_fn and eviction dtors run
// outside mu_, and ReclaimTryLock uses try_to_lock to avoid lock inversions.
template <typename Key, typename ValuePtr, typename Hash = std::hash<Key>,
          typename KeyEqual = std::equal_to<Key>>
class SingleflightJitCache {
 public:
  SingleflightJitCache(size_t max_entries, size_t max_bytes)
      : max_entries_(std::max<size_t>(1, max_entries)),
        max_bytes_(std::max<size_t>(4096, max_bytes)) {
    JitCacheRegistry::Global().RegisterCache(
        [this](size_t n) -> size_t { return this->ReclaimTryLock(n); });
  }
  SingleflightJitCache(const SingleflightJitCache&) = delete;
  SingleflightJitCache& operator=(const SingleflightJitCache&) = delete;
  SingleflightJitCache(SingleflightJitCache&&) = delete;
  SingleflightJitCache& operator=(SingleflightJitCache&&) = delete;
  ~SingleflightJitCache() = default;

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
    std::vector<ValuePtr> evicted;
    size_t added_bytes = 0;
    {
      std::scoped_lock lk(mu_);
      EraseInFlightLocked(key, my_slot);
      if (compiled) {
        if (const auto ex = map_.find(key); ex != map_.end()) {
          lru_.splice(lru_.begin(), lru_, ex->second);
          evicted.push_back(std::move(compiled));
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

  size_t ReclaimTryLock(size_t target_bytes) noexcept {
    std::vector<ValuePtr> evicted;
    size_t freed = 0;
    {
      std::unique_lock lk(mu_, std::try_to_lock);
      if (!lk.owns_lock() || lru_.empty()) {
        return 0;
      }
      freed = EvictWhileLocked(
          [&](size_t f) { return target_bytes == 0 || f < target_bytes; },
          &evicted);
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
  size_t EvictWhileLocked(Pred&& pred, std::vector<ValuePtr>* evicted) {
    size_t freed = 0;
    while (!lru_.empty() && pred(freed)) {
      LruNode& v = lru_.back();
      map_.erase(v.key);
      cached_bytes_ = cached_bytes_ >= v.bytes ? cached_bytes_ - v.bytes : 0;
      freed += v.bytes;
      evicted->push_back(std::move(v.value));
      lru_.pop_back();
    }
    JitCacheRegistry::Global().SubCachedBytes(freed);
    return freed;
  }
  static void FinishEviction(std::vector<ValuePtr>* evicted,
                             bool enforce_budget) noexcept {
    if (!evicted->empty()) {
      BumpJitEvictionEpoch();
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
  size_t cached_bytes_{0}, max_entries_, max_bytes_;
};

// Bounded TLS lookup cache invalidated on JitEvictionEpoch() advance.
template <typename Key, typename ValuePtr, size_t kMaxEntries = 64,
          typename Hash = std::hash<Key>,
          typename KeyEqual = std::equal_to<Key>>
class BoundedTlsJitCache {
 public:
  ValuePtr Lookup(const Key& key) {
    if (RefreshEpoch()) {
      return ValuePtr{};
    }
    const auto it = entries_.find(key);
    return it == entries_.end() ? ValuePtr{} : it->second;
  }
  void Insert(const Key& key, const ValuePtr& value) {
    if (!value) {
      return;
    }
    (void)RefreshEpoch();
    if (entries_.size() >= kMaxEntries && !entries_.contains(key)) {
      entries_.erase(entries_.begin());
    }
    entries_[key] = value;
  }

 private:
  bool RefreshEpoch() {
    const uint64_t cur = JitEvictionEpoch().load(std::memory_order_acquire);
    if (seen_epoch_ == cur) {
      return false;
    }
    entries_.clear();
    seen_epoch_ = cur;
    return true;
  }
  uint64_t seen_epoch_{0};
  std::unordered_map<Key, ValuePtr, Hash, KeyEqual> entries_;
};

#ifdef TINYLAMB_HAS_LLVM

// Owns one compiled module's ResourceTracker and ProcessMemoryBudget charge.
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

 private:
  llvm::orc::ResourceTrackerSP tracker_;
  std::vector<std::pair<std::string, void*>> symbols_;
  size_t charged_bytes_{0};
  bool charged_to_budget_{false};
};

// Shared host LLJIT: parallel O3/MC codegen, locked link per ResourceTracker.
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
  void RemoveTracker(const llvm::orc::ResourceTrackerSP& tracker) noexcept;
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
  std::string target_triple_, cpu_, features_;
  alignas(64) std::mutex link_mu_;
  alignas(64) std::atomic<uint64_t> module_seq_{0};
  alignas(64) std::atomic<uint64_t> total_compiles_{0};
  alignas(64) std::atomic<uint64_t> total_removals_{0};
};

inline llvm::Function* IntrinsicDecl(llvm::Module* module,
                                     llvm::Intrinsic::ID id,
                                     llvm::ArrayRef<llvm::Type*> tys) {
#if LLVM_VERSION_MAJOR >= 20
  return llvm::Intrinsic::getOrInsertDeclaration(module, id, tys);
#else
  return llvm::Intrinsic::getDeclaration(module, id, tys);
#endif
}

struct IrUnit {
  std::unique_ptr<llvm::LLVMContext> ctx;
  std::unique_ptr<llvm::Module> mod;
  llvm::IRBuilder<> b;
  llvm::Type *i1, *i8, *i16, *i32, *i64, *i128, *f64, *ptr, *void_ty;

  explicit IrUnit(llvm::StringRef module_name)
      : ctx(std::make_unique<llvm::LLVMContext>()),
        mod(std::make_unique<llvm::Module>(module_name, *ctx)),
        b(*ctx),
        i1(b.getInt1Ty()),
        i8(b.getInt8Ty()),
        i16(b.getInt16Ty()),
        i32(b.getInt32Ty()),
        i64(b.getInt64Ty()),
        i128(b.getInt128Ty()),
        f64(b.getDoubleTy()),
        ptr(llvm::PointerType::getUnqual(*ctx)),
        void_ty(b.getVoidTy()) {
    mod->setDataLayout(SharedOrcJitEngine::Global().HostDataLayout());
  }

  [[nodiscard]] llvm::Function* CreateFn(
      llvm::Type* ret, llvm::ArrayRef<llvm::Type*> args, llvm::StringRef name,
      llvm::GlobalValue::LinkageTypes linkage = llvm::Function::ExternalLinkage,
      llvm::ArrayRef<unsigned> noalias_args = {},
      llvm::ArrayRef<unsigned> readonly_args = {}) const {
    auto* fn = llvm::Function::Create(llvm::FunctionType::get(ret, args, false),
                                      linkage, name, *mod);
    for (unsigned idx : noalias_args) {
      fn->addParamAttr(idx, llvm::Attribute::NoAlias);
    }
    for (unsigned idx : readonly_args) {
      fn->addParamAttr(idx, llvm::Attribute::ReadOnly);
    }
    return fn;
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
  V PtrAt(T ty, V p, V idx) { return b.CreateInBoundsGEP(ty, p, idx); }
  V PtrByte(V p, V idx) { return b.CreateInBoundsGEP(i8, p, idx); }
  V Z8(V v) { return b.CreateZExt(v, i8); }
  V Z64(V v) { return b.CreateZExt(v, i64); }
  V S128(V v) { return b.CreateSExt(v, i128); }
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
  V Call1(llvm::Intrinsic::ID id, V v) {
    return b.CreateCall(Intrinsic(id, {v->getType()}), {v});
  }
  V BSwap(V v) { return Call1(llvm::Intrinsic::bswap, v); }
  V Ctpop(V v) { return Call1(llvm::Intrinsic::ctpop, v); }
  V BitRev(V v) { return Call1(llvm::Intrinsic::bitreverse, v); }
  V Cttz(V v) {
    return b.CreateCall(Intrinsic(llvm::Intrinsic::cttz, {v->getType()}),
                        {v, b.getTrue()});
  }
  V NWords(V n) { return LShr(Add(n, I64(63)), I64(6)); }
  V InRangeU(V v, V lo, V span) { return b.CreateICmpULE(Sub(v, lo), span); }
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
  llvm::StoreInst* StoreAt(T ty, V val, V base, V idx, unsigned align = 0) {
    auto* st = b.CreateStore(val, b.CreateGEP(ty, base, idx));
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
  template <typename CondFn, typename BodyFn, typename StepFn>
  std::vector<V> WhileLoop(F fn, V start, llvm::ArrayRef<V> inits, B done_bb,
                           const std::string& tag, CondFn&& cond_fn,
                           BodyFn&& body, StepFn&& step_fn) {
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
    b.CreateCondBr(cond_fn(cur), body_bb, done_bb);
    b.SetInsertPoint(body_bb);
    auto next_vals = body(cur, phis);
    auto* latch = b.GetInsertBlock();
    cur->addIncoming(step_fn(cur), latch);
    for (size_t i = 0; i < phis.size(); ++i) {
      phis[i]->addIncoming(next_vals[i], latch);
    }
    b.CreateBr(hdr);
    if (own_done) {
      b.SetInsertPoint(done_bb);
    }
    return out;
  }
  template <typename BodyFn>
  std::vector<V> ForLoop(F fn, V start, V end, V step, llvm::ArrayRef<V> inits,
                         B done_bb, const std::string& tag, BodyFn&& body) {
    return WhileLoop(
        fn, start, inits, done_bb, tag, [&](V i) { return Ult(i, end); }, body,
        [&](V i) { return Add(i, step); });
  }
  template <typename BodyFn>
  std::vector<V> BitLoop(F fn, V init_w, llvm::ArrayRef<V> inits, B done_bb,
                         const std::string& tag, BodyFn&& body) {
    return WhileLoop(
        fn, init_w, inits, done_bb, tag, [&](V w) { return Ne(w, I64(0)); },
        [&](V w, const auto& ps) { return body(Cttz(w), ps); },
        [&](V w) { return And(w, Sub(w, I64(1))); });
  }
  std::shared_ptr<const CompiledModuleHandle> Compile(
      std::string_view dump_tag = {}) {
    return SharedOrcJitEngine::Global().CompileModule(std::move(mod),
                                                      std::move(ctx), dump_tag);
  }
};

#endif  // TINYLAMB_HAS_LLVM

}  // namespace tinylamb::jit_detail

#endif  // TINYLAMB_EXPRESSION_JIT_RUNTIME_HPP
