/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/jit.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <ratio>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/hash.hpp"
#include "common/join_hash.hpp"
#include "common/log_message.hpp"
#include "common/platform/process.hpp"
#include "common/regex_guard.hpp"
#include "expression/bytecode.hpp"
#include "expression/jit_runtime.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

#if defined(__APPLE__) && defined(__aarch64__)
#include <libkern/OSCacheControl.h>
#include <pthread.h>
#include <sys/mman.h>
#endif

#ifdef TINYLAMB_HAS_LLVM
#include <llvm/IR/DerivedTypes.h>
#include <llvm/IR/Value.h>

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wcpp"
#include <llvm/Config/llvm-config.h>
#include <llvm/ExecutionEngine/Orc/LLJIT.h>
#include <llvm/ExecutionEngine/Orc/ObjectTransformLayer.h>
#include <llvm/ExecutionEngine/Orc/ThreadSafeModule.h>
#include <llvm/IR/BasicBlock.h>
#include <llvm/IR/Constants.h>
#include <llvm/IR/Function.h>
#include <llvm/IR/IRBuilder.h>
#include <llvm/IR/Intrinsics.h>
#include <llvm/IR/LLVMContext.h>
#include <llvm/IR/LegacyPassManager.h>
#include <llvm/IR/Module.h>
#include <llvm/IR/Verifier.h>
#include <llvm/Passes/PassBuilder.h>
#include <llvm/Support/Error.h>
#include <llvm/Support/FileSystem.h>
#include <llvm/Support/SmallVectorMemoryBuffer.h>
#include <llvm/Support/TargetSelect.h>
#include <llvm/Support/raw_ostream.h>
#include <llvm/Target/TargetMachine.h>
#pragma GCC diagnostic pop
namespace {
// getOrInsertDeclaration replaced getDeclaration in LLVM 20.
llvm::Function* IntrinsicDecl(llvm::Module* module, llvm::Intrinsic::ID id,
                              llvm::ArrayRef<llvm::Type*> tys) {
#if LLVM_VERSION_MAJOR >= 20
  return llvm::Intrinsic::getOrInsertDeclaration(module, id, tys);
#else
  return llvm::Intrinsic::getDeclaration(module, id, tys);
#endif
}
}  // namespace
#endif

// LLVM's PHINode uses hung-off-operands: memory preceding the User object is
// valid by construction, but clang's analyzer cannot model the allocation and
// reports a bogus out-of-bounds read inside LLVM headers. Suppress the check
// for this LLVM-integration TU only.
#ifdef __clang__
#pragma clang diagnostic push
// Older analyzers expose the check under a name clang 21 no longer accepts
// as a compiler warning group; __has_warning keeps the pragma portable.
#if __has_warning("-Wanalyzer-security.ArrayBound")
#pragma clang diagnostic ignored "-Wanalyzer-security.ArrayBound"
#endif
#endif

namespace tinylamb {

namespace jit_detail {

struct CachedEnvBool {
  const char* name;
  // Packed atomic state: (observed_gen << 1) | (truthy ? 1 : 0).
  // Single-word CAS ensures delayed stale readers never overwrite a newer
  // EnvGeneration() epoch.
  std::atomic<uint64_t> state{0};

  [[nodiscard]] bool Get() noexcept {
    uint64_t cur_gen = ::tinylamb::platform::EnvGeneration();
    uint64_t snap = state.load(std::memory_order_acquire);
    if ((snap >> 1) == cur_gen) {
      return (snap & 1ULL) != 0ULL;
    }
    for (;;) {
      const bool truthy = ::tinylamb::platform::EnvTruthy(name);
      const uint64_t post_gen = ::tinylamb::platform::EnvGeneration();
      if (post_gen != cur_gen) {
        cur_gen = post_gen;
        continue;
      }
      const uint64_t desired = (cur_gen << 1) | (truthy ? 1ULL : 0ULL);
      while ((snap >> 1) < cur_gen) {
        if (state.compare_exchange_weak(snap, desired,
                                        std::memory_order_release,
                                        std::memory_order_acquire)) {
          return truthy;
        }
      }
      if ((snap >> 1) == cur_gen) {
        return (snap & 1ULL) != 0ULL;
      }
      cur_gen = ::tinylamb::platform::EnvGeneration();
    }
  }
};

namespace {
CachedEnvBool g_disable_jit_opt_env{"TINYLAMB_JIT_DISABLE_OPT"};
CachedEnvBool g_disable_literal_search_env{
    "TINYLAMB_DISABLE_LITERAL_SEARCH_JIT"};
CachedEnvBool g_disable_full_literal_mask_env{
    "TINYLAMB_DISABLE_FULL_LITERAL_MASK_JIT"};
CachedEnvBool g_disable_delimited_capture_env{
    "TINYLAMB_DISABLE_DELIMITED_CAPTURE_JIT"};
CachedEnvBool g_disable_group_hash_env{"TINYLAMB_DISABLE_GROUP_HASH_JIT"};
CachedEnvBool g_disable_date_part_hash_env{
    "TINYLAMB_DISABLE_DATE_PART_HASH_JIT"};
CachedEnvBool g_disable_string_fingerprint_env{
    "TINYLAMB_DISABLE_STRING_FINGERPRINT_JIT"};
#if defined(__APPLE__) && defined(__aarch64__)
CachedEnvBool g_enable_tpde_jit_env{"TINYLAMB_ENABLE_TPDE_JIT"};
CachedEnvBool g_disable_tpde_jit_env{"TINYLAMB_DISABLE_TPDE_JIT"};
#endif
CachedEnvBool g_disable_fast_compose_env{"TINYLAMB_DISABLE_FAST_COMPOSE"};
}  // namespace

JitCacheRegistry& JitCacheRegistry::Global() {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const instance = new JitCacheRegistry();
  return *instance;
}

JitCacheRegistry::JitCacheRegistry() {
  reclaim_hook_id_ = ProcessMemoryBudget::Global().RegisterReclaimHook(
      ReclaimStage::kColumnar,
      [this](size_t target_bytes) -> size_t { return Reclaim(target_bytes); });
}

void JitCacheRegistry::RegisterCache(ReclaimFn reclaim_fn) {
  std::scoped_lock lk(mu_);
  reclaim_fns_.push_back(std::move(reclaim_fn));
}

size_t JitCacheRegistry::Reclaim(size_t target_bytes) noexcept {
  std::vector<ReclaimFn> snapshot;
  {
    std::unique_lock lk(mu_, std::try_to_lock);
    if (!lk.owns_lock()) {
      return 0;
    }
    snapshot = reclaim_fns_;
  }
  size_t total_freed = 0;
  for (const auto& fn : snapshot) {
    if (target_bytes > 0 && total_freed >= target_bytes) {
      break;
    }
    const size_t remaining =
        target_bytes > 0 ? (target_bytes - total_freed) : 0;
    total_freed += fn(remaining);
  }
  return total_freed;
}

#ifdef TINYLAMB_HAS_LLVM

CompiledModuleHandle::~CompiledModuleHandle() {
  if (charged_to_budget_ && charged_bytes_ > 0) {
    ProcessMemoryBudget::Global().Release(MemoryPoolKind::kColumnar,
                                          charged_bytes_);
  }
  if (tracker_ != nullptr && !IsJitProcessExiting()) {
    SharedOrcJitEngine::Global().RemoveTracker(std::move(tracker_));
  }
}

SharedOrcJitEngine& SharedOrcJitEngine::Global() {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const instance = new SharedOrcJitEngine();
  return *instance;
}

SharedOrcJitEngine::SharedOrcJitEngine() {
  static std::once_flag init_flag;
  std::call_once(init_flag, [] {
    llvm::InitializeNativeTarget();
    llvm::InitializeNativeTargetAsmPrinter();
    std::atexit(
        [] { JitProcessExitingFlag().store(true, std::memory_order_release); });
  });

  auto target = llvm::orc::JITTargetMachineBuilder::detectHost();
  if (!target) {
    llvm::consumeError(target.takeError());
    return;
  }
#if LLVM_VERSION_MAJOR >= 18
  target->setCodeGenOptLevel(llvm::CodeGenOptLevel::Aggressive);
#else
  target->setCodeGenOptLevel(llvm::CodeGenOpt::Aggressive);
#endif
  auto tm = target->createTargetMachine();
  if (!tm) {
    llvm::consumeError(tm.takeError());
    return;
  }
  data_layout_ = (*tm)->createDataLayout();
  target_triple_ = target->getTargetTriple().str();
  cpu_ = target->getCPU();
  features_ = target->getFeatures().getString();

  auto jit =
      llvm::orc::LLJITBuilder().setJITTargetMachineBuilder(*target).create();
  if (!jit) {
    llvm::consumeError(jit.takeError());
    return;
  }
  jtmb_ =
      std::make_unique<llvm::orc::JITTargetMachineBuilder>(std::move(*target));
  jit_ = std::move(*jit);
}

std::shared_ptr<const CompiledModuleHandle> SharedOrcJitEngine::CompileModule(
    std::unique_ptr<llvm::Module> module,
    std::unique_ptr<llvm::LLVMContext> context, std::string_view dump_tag) {
  if (!jit_ || !jtmb_ || !module || !context) {
    return nullptr;
  }

  // Step 1 (100% lock-free & parallel across threads): configure target attrs,
  // run LLVM O3 middle-end pipeline, rename external symbols with a unique
  // module suffix, and emit a native object buffer.
  auto machine = jtmb_->createTargetMachine();
  if (!machine) {
    llvm::consumeError(machine.takeError());
    return nullptr;
  }
  module->setDataLayout(data_layout_);
#if LLVM_VERSION_MAJOR >= 21
  module->setTargetTriple(jtmb_->getTargetTriple());
#else
  module->setTargetTriple(target_triple_);
#endif
  for (auto& fn : *module) {
    if (!fn.isDeclaration()) {
      fn.addFnAttr("target-cpu", cpu_);
      fn.addFnAttr("target-features", features_);
    }
  }
  if (llvm::verifyModule(*module, &llvm::errs())) {
    return nullptr;
  }
  if (!g_disable_jit_opt_env.Get()) {
    llvm::LoopAnalysisManager loops;
    llvm::FunctionAnalysisManager functions;
    llvm::CGSCCAnalysisManager cgscc;
    llvm::ModuleAnalysisManager modules;
    llvm::PassBuilder passes(machine->get());
    passes.registerModuleAnalyses(modules);
    passes.registerCGSCCAnalyses(cgscc);
    passes.registerFunctionAnalyses(functions);
    passes.registerLoopAnalyses(loops);
    passes.crossRegisterProxies(loops, functions, cgscc, modules);
    auto pipeline =
        passes.buildPerModuleDefaultPipeline(llvm::OptimizationLevel::O3);
    pipeline.run(*module, modules);
  }

  const uint64_t seq = module_seq_.fetch_add(1, std::memory_order_relaxed);
  std::string dump_prefix;
  if (const char* directory =
          ::tinylamb::platform::GetEnv("TINYLAMB_JIT_DUMP_DIR")) {
    std::error_code error;
    std::filesystem::create_directories(directory, error);
    if (!error) {
      const std::string_view tag =
          !dump_tag.empty() ? dump_tag : std::string_view("jit");
      dump_prefix = (std::filesystem::path(directory) /
                     (std::string(tag) + "-" + std::to_string(seq)))
                        .string();
      llvm::raw_fd_ostream ir(dump_prefix + ".ll", error);
      if (!error) {
        module->print(ir, nullptr);
      }
    }
  }

  // Assign a unique suffix to every defined external function and global so
  // concurrent modules in the single shared MainJITDylib never collide.
  const std::string suffix = "$tl" + std::to_string(seq);
  std::vector<std::pair<std::string, std::string>> exported;
  for (auto& fn : *module) {
    if (!fn.isDeclaration() && fn.hasExternalLinkage()) {
      std::string orig = fn.getName().str();
      std::string mangled = orig + suffix;
      fn.setName(mangled);
      exported.emplace_back(std::move(orig), std::move(mangled));
    }
  }
  for (auto& gv : module->globals()) {
    if (!gv.isDeclaration() && gv.hasExternalLinkage()) {
      gv.setName(gv.getName().str() + suffix);
    }
  }

  llvm::SmallVector<char, 0> obj_vec;
  {
    llvm::raw_svector_ostream obj_os(obj_vec);
    llvm::legacy::PassManager cg_pm;
    if ((*machine)->addPassesToEmitFile(cg_pm, obj_os, nullptr,
                                        llvm::CodeGenFileType::ObjectFile)) {
      return nullptr;
    }
    cg_pm.run(*module);
  }
  if (obj_vec.empty()) {
    return nullptr;
  }
  if (!dump_prefix.empty()) {
    std::ofstream file(dump_prefix + ".o", std::ios::binary);
    file.write(obj_vec.data(), static_cast<std::streamsize>(obj_vec.size()));
  }

  const size_t obj_bytes = obj_vec.size();
  // Release IR/Context memory before linking or waiting on link_mu_.
  module.reset();
  context.reset();

  const size_t charge_bytes = std::max<size_t>(2048, obj_bytes + 1024);
  if (!ProcessMemoryBudget::Global().TryReserveWithReclaim(
          MemoryPoolKind::kColumnar, charge_bytes)) {
    return nullptr;
  }

  auto obj_buf = std::make_unique<llvm::SmallVectorMemoryBuffer>(
      std::move(obj_vec), "tl_jit_obj_" + std::to_string(seq),
      /*RequiresNullTerminator=*/false);

  // Step 2 (short critical section): link object buffer into the shared LLJIT
  // under its own evictable ResourceTracker and resolve exported addresses.
  llvm::orc::ResourceTrackerSP rt;
  std::vector<std::pair<std::string, void*>> resolved;
  resolved.reserve(exported.size());
  {
    std::scoped_lock lk(link_mu_);
    rt = jit_->getMainJITDylib().createResourceTracker();
    if (llvm::Error err = jit_->addObjectFile(rt, std::move(obj_buf))) {
      llvm::consumeError(std::move(err));
      llvm::consumeError(rt->remove());
      ProcessMemoryBudget::Global().Release(MemoryPoolKind::kColumnar,
                                            charge_bytes);
      return nullptr;
    }
    for (const auto& [orig, mangled] : exported) {
      auto sym = jit_->lookup(mangled);
      if (!sym) {
        llvm::consumeError(sym.takeError());
        llvm::consumeError(rt->remove());
        ProcessMemoryBudget::Global().Release(MemoryPoolKind::kColumnar,
                                              charge_bytes);
        return nullptr;
      }
      resolved.emplace_back(orig, sym->toPtr<void*>());
    }
  }
  total_compiles_.fetch_add(1, std::memory_order_relaxed);
  return std::make_shared<CompiledModuleHandle>(
      std::move(rt), std::move(resolved), charge_bytes,
      /*charged_to_budget=*/true);
}

void SharedOrcJitEngine::RemoveTracker(
    llvm::orc::ResourceTrackerSP tracker) noexcept {
  if (!tracker || !jit_ || IsJitProcessExiting()) {
    return;
  }
  std::scoped_lock lk(link_mu_);
  if (llvm::Error err = tracker->remove()) {
    llvm::consumeError(std::move(err));
  }
  total_removals_.fetch_add(1, std::memory_order_relaxed);
}

#endif  // TINYLAMB_HAS_LLVM

}  // namespace jit_detail

void UnpackNullBitmapToBytes(std::span<const uint64_t> bitmap, size_t count,
                             uint8_t* out_bytes) noexcept {
  if (count == 0) {
    return;
  }
  static constexpr auto kByteExpandLut = []() consteval {
    std::array<std::array<uint8_t, 8>, 256> lut{};
    for (uint32_t m = 0; m < 256; ++m) {
      for (uint32_t b = 0; b < 8; ++b) {
        lut[m][b] = static_cast<uint8_t>((m >> b) & 1U);
      }
    }
    return lut;
  }();
  const size_t full_words = count / 64;
  for (size_t w = 0; w < full_words; ++w) {
    const uint64_t word = w < bitmap.size() ? bitmap[w] : 0ULL;
    uint8_t* dst = out_bytes + (w * 64);
    if (word == 0ULL) {
      std::memset(dst, 0, 64);
      continue;
    }
    if (word == ~0ULL) {
      std::memset(dst, 1, 64);
      continue;
    }
    for (size_t k = 0; k < 8; ++k) {
      std::memcpy(dst + (k * 8),
                  kByteExpandLut[(word >> (k * 8)) & 0xFFULL].data(), 8);
    }
  }
  const size_t rem_base = full_words * 64;
  if (rem_base < count) {
    const uint64_t word =
        full_words < bitmap.size() ? bitmap[full_words] : 0ULL;
    size_t i = rem_base;
    for (; i + 8 <= count; i += 8) {
      std::memcpy(out_bytes + i,
                  kByteExpandLut[(word >> (i - rem_base)) & 0xFFULL].data(), 8);
    }
    for (; i < count; ++i) {
      out_bytes[i] = static_cast<uint8_t>((word >> (i - rem_base)) & 1ULL);
    }
  }
}

// Lean proof: lean/TinylambOpt/BranchlessJitCodegen.lean
//   (zonemap_prefix_sum_masked_sound; the masked sum degenerates to the
//   plain sum on NULL-free batches, so this envelope also covers the
//   unchecked-sum and fused filter-project-sum callers)
bool JitInt64Kernels::CanUseUncheckedSum(int64_t running_total,
                                         int64_t min_value, int64_t max_value,
                                         size_t count) noexcept {
  if (min_value > max_value) {
    return false;
  }
  const auto n = static_cast<platform::Int128>(count);
  const platform::Int128 min_neg =
      min_value < 0 ? static_cast<platform::Int128>(min_value) : 0;
  const platform::Int128 max_pos =
      max_value > 0 ? static_cast<platform::Int128>(max_value) : 0;
  const platform::Int128 lo_env =
      static_cast<platform::Int128>(running_total) + (n * min_neg);
  const platform::Int128 hi_env =
      static_cast<platform::Int128>(running_total) + (n * max_pos);
  return lo_env >= std::numeric_limits<int64_t>::min() &&
         hi_env <= std::numeric_limits<int64_t>::max();
}

bool JitInt64Kernels::CanUseUncheckedSumWithEnvelope(
    int64_t running_total, platform::Int128 prefix_min,
    platform::Int128 prefix_max) noexcept {
  if (prefix_min > prefix_max) {
    return false;
  }
  const platform::Int128 lo_env =
      static_cast<platform::Int128>(running_total) + prefix_min;
  const platform::Int128 hi_env =
      static_cast<platform::Int128>(running_total) + prefix_max;
  return lo_env >= std::numeric_limits<int64_t>::min() &&
         hi_env <= std::numeric_limits<int64_t>::max();
}

bool JitInt64Kernels::CanUseUncheckedSumForInitialRange(int64_t init_lo,
                                                        int64_t init_hi,
                                                        int64_t min_value,
                                                        int64_t max_value,
                                                        size_t count) noexcept {
  if (init_lo > init_hi) {
    return false;
  }
  return CanUseUncheckedSum(init_lo, min_value, max_value, count) &&
         CanUseUncheckedSum(init_hi, min_value, max_value, count);
}

// Lean proof: lean/TinylambOpt/FusedAggregateJit.lean
// (affine_endpoints_bound, guarded_fused_sum)
bool JitInt64Kernels::CanUseFilterProjectSum(int64_t min_value,
                                             int64_t max_value,
                                             int64_t multiplier, int64_t addend,
                                             int64_t initial,
                                             size_t count) noexcept {
  if (min_value > max_value) {
    return false;
  }
  const auto first = static_cast<platform::Int128>(min_value) * multiplier;
  const auto last = static_cast<platform::Int128>(max_value) * multiplier;
  const auto low = std::min(first, last);
  const auto high = std::max(first, last);
  constexpr auto kMin = std::numeric_limits<int64_t>::min();
  constexpr auto kMax = std::numeric_limits<int64_t>::max();
  return low >= kMin && high <= kMax && low + addend >= kMin &&
         high + addend <= kMax &&
         CanUseUncheckedSum(initial, static_cast<int64_t>(low + addend),
                            static_cast<int64_t>(high + addend), count);
}

struct JitInt64Kernels::Impl {
#ifdef TINYLAMB_HAS_LLVM
  std::shared_ptr<const jit_detail::CompiledModuleHandle> jit;
#endif
  FilterFn filter{nullptr};
  ProjectionFn projection{nullptr};
  SumFn sum{nullptr};
  MaskedSumFn masked_sum{nullptr};
  FilterProjectSumFn filter_project_sum{nullptr};
  FilterHashProbeFn filter_hash_probe{nullptr};
  SumCheckedFn sum_checked{nullptr};
  ProjectionCheckedFn projection_checked{nullptr};
  double compile_ms{0};
};

#ifdef TINYLAMB_HAS_LLVM
namespace {
using KernelImplPtr = std::shared_ptr<JitInt64Kernels::Impl>;

struct Int64KernelKey {
  uint8_t kind{0};
  uint8_t op{0};
  uint8_t flag{0};
  bool operator==(const Int64KernelKey&) const noexcept = default;
};

struct Int64KernelKeyHash {
  size_t operator()(const Int64KernelKey& k) const noexcept {
    return (static_cast<size_t>(k.kind) << 16U) |
           (static_cast<size_t>(k.op) << 8U) | static_cast<size_t>(k.flag);
  }
};

using Int64KernelCache =
    jit_detail::SingleflightJitCache<Int64KernelKey, KernelImplPtr,
                                     Int64KernelKeyHash>;

Int64KernelCache& Int64KernelsCache() {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const cache = new Int64KernelCache(64, size_t{4} << 20);
  return *cache;
}

void InitializeLlvm() { (void)jit_detail::SharedOrcJitEngine::Global(); }

std::shared_ptr<const jit_detail::CompiledModuleHandle>
OptimizeAndCompileModule(std::unique_ptr<llvm::Module> module,
                         std::unique_ptr<llvm::LLVMContext> context,
                         std::string_view dump_tag) {
  return jit_detail::SharedOrcJitEngine::Global().CompileModule(
      std::move(module), std::move(context), dump_tag);
}

std::shared_ptr<JitInt64Kernels::Impl> CreateImpl(
    std::unique_ptr<llvm::Module> module,
    std::unique_ptr<llvm::LLVMContext> context, std::string_view symbol) {
  auto impl = std::make_shared<JitInt64Kernels::Impl>();
  impl->jit =
      OptimizeAndCompileModule(std::move(module), std::move(context), symbol);
  if (!impl->jit) {
    return nullptr;
  }
  void* address = impl->jit->LookupRaw(symbol);
  if (address == nullptr) {
    return nullptr;
  }
  if (symbol == "tinylamb_filter") {
    impl->filter = reinterpret_cast<JitInt64Kernels::FilterFn>(address);
  } else if (symbol == "tinylamb_project") {
    impl->projection = reinterpret_cast<JitInt64Kernels::ProjectionFn>(address);
  } else if (symbol == "tinylamb_sum") {
    impl->sum = reinterpret_cast<JitInt64Kernels::SumFn>(address);
  } else if (symbol == "tinylamb_masked_sum") {
    impl->masked_sum = reinterpret_cast<JitInt64Kernels::MaskedSumFn>(address);
  } else if (symbol == "tinylamb_filter_project_sum") {
    impl->filter_project_sum =
        reinterpret_cast<JitInt64Kernels::FilterProjectSumFn>(address);
  } else if (symbol == "tinylamb_filter_hash_probe") {
    impl->filter_hash_probe =
        reinterpret_cast<JitInt64Kernels::FilterHashProbeFn>(address);
  } else if (symbol == "tinylamb_project_checked") {
    impl->projection_checked =
        reinterpret_cast<JitInt64Kernels::ProjectionCheckedFn>(address);
  } else if (symbol != "tinylamb_sum_checked") {
    return nullptr;
  } else {
    impl->sum_checked =
        reinterpret_cast<JitInt64Kernels::SumCheckedFn>(address);
  }
  return impl;
}

llvm::Value* Comparison(llvm::IRBuilder<>& builder, BinaryOperation operation,
                        llvm::Value* left, llvm::Value* right) {
  switch (operation) {
    case BinaryOperation::kEquals:
      return builder.CreateICmpEQ(left, right);
    case BinaryOperation::kNotEquals:
      return builder.CreateICmpNE(left, right);
    case BinaryOperation::kLessThan:
      return builder.CreateICmpSLT(left, right);
    case BinaryOperation::kLessThanEquals:
      return builder.CreateICmpSLE(left, right);
    case BinaryOperation::kGreaterThan:
      return builder.CreateICmpSGT(left, right);
    case BinaryOperation::kGreaterThanEquals:
      return builder.CreateICmpSGE(left, right);
    default:
      // Let callers decline JIT compilation so the expression can use the
      // ordinary evaluator if this switch and its operation gates drift.
      return nullptr;
  }
}

}  // namespace
#endif

JitInt64Kernels::JitInt64Kernels(std::shared_ptr<Impl> impl)
    : impl_(std::move(impl)) {}
JitInt64Kernels::JitInt64Kernels(JitInt64Kernels&&) noexcept = default;
JitInt64Kernels& JitInt64Kernels::operator=(JitInt64Kernels&&) noexcept =
    default;
JitInt64Kernels::~JitInt64Kernels() = default;

bool JitInt64Kernels::Available() noexcept {
#ifdef TINYLAMB_HAS_LLVM
  return true;
#else
  return false;
#endif
}

std::optional<JitInt64Kernels> JitInt64Kernels::CompileFilter(
    BinaryOperation operation) {
#ifndef TINYLAMB_HAS_LLVM
  (void)operation;
  return std::nullopt;
#else
  if (!IsComparison(operation)) {
    return std::nullopt;
  }
  const Int64KernelKey cache_key{
      .kind = 0, .op = static_cast<uint8_t>(operation), .flag = 0};
  auto cached = Int64KernelsCache().GetOrCompile(
      cache_key,
      [&]() -> KernelImplPtr {
        InitializeLlvm();
        const auto begin = std::chrono::steady_clock::now();
        auto context = std::make_unique<llvm::LLVMContext>();
        auto module =
            std::make_unique<llvm::Module>("tinylamb_filter", *context);
        llvm::IRBuilder<> builder(*context);
        llvm::Type* i64 = builder.getInt64Ty();
        llvm::Type* i8 = builder.getInt8Ty();
        auto* type = llvm::FunctionType::get(
            builder.getVoidTy(),
            {llvm::PointerType::getUnqual(*context),
             llvm::PointerType::getUnqual(*context), i64, i64},
            false);
        auto* function = llvm::Function::Create(
            type, llvm::Function::ExternalLinkage, "tinylamb_filter", *module);
        function->addParamAttr(0, llvm::Attribute::NoAlias);
        function->addParamAttr(1, llvm::Attribute::NoAlias);
        auto* argument = function->arg_begin();
        llvm::Value* input = argument++;
        llvm::Value* output = argument++;
        llvm::Value* count = argument++;
        llvm::Value* constant = argument++;
        auto* entry = llvm::BasicBlock::Create(*context, "entry", function);
        auto* loop = llvm::BasicBlock::Create(*context, "loop", function);
        auto* body = llvm::BasicBlock::Create(*context, "body", function);
        auto* exit = llvm::BasicBlock::Create(*context, "exit", function);
        builder.SetInsertPoint(entry);
        builder.CreateBr(loop);
        builder.SetInsertPoint(loop);
        auto* index = builder.CreatePHI(i64, 2, "index");
        index->addIncoming(builder.getInt64(0), entry);
        builder.CreateCondBr(builder.CreateICmpULT(index, count), body, exit);
        builder.SetInsertPoint(body);
        auto* input_ptr = builder.CreateGEP(i64, input, index);
        auto* value = builder.CreateLoad(i64, input_ptr);
        auto* compared = Comparison(builder, operation, value, constant);
        if (compared == nullptr) {
          return nullptr;
        }
        auto* output_ptr = builder.CreateGEP(i8, output, index);
        builder.CreateStore(builder.CreateZExt(compared, i8), output_ptr);
        auto* next = builder.CreateAdd(index, builder.getInt64(1));
        builder.CreateBr(loop);
        index->addIncoming(next, body);
        builder.SetInsertPoint(exit);
        builder.CreateRetVoid();
        auto impl = CreateImpl(std::move(module), std::move(context),
                               "tinylamb_filter");
        if (!impl) {
          return nullptr;
        }
        impl->compile_ms = std::chrono::duration<double, std::milli>(
                               std::chrono::steady_clock::now() - begin)
                               .count();
        return impl;
      },
      [](const KernelImplPtr& p) {
        return p->jit ? p->jit->ChargedBytes() : 0;
      });
  return cached ? std::optional<JitInt64Kernels>(
                      JitInt64Kernels(std::move(cached)))
                : std::nullopt;
#endif
}

std::optional<JitInt64Kernels> JitInt64Kernels::CompileProjection() {
#ifndef TINYLAMB_HAS_LLVM
  return std::nullopt;
#else
  const Int64KernelKey cache_key{.kind = 1, .op = 0, .flag = 0};
  auto cached = Int64KernelsCache().GetOrCompile(
      cache_key,
      []() -> KernelImplPtr {
        InitializeLlvm();
        const auto begin = std::chrono::steady_clock::now();
        auto context = std::make_unique<llvm::LLVMContext>();
        auto module =
            std::make_unique<llvm::Module>("tinylamb_project", *context);
        llvm::IRBuilder<> builder(*context);
        llvm::Type* i64 = builder.getInt64Ty();
        auto* type = llvm::FunctionType::get(
            builder.getVoidTy(),
            {llvm::PointerType::getUnqual(*context),
             llvm::PointerType::getUnqual(*context), i64, i64, i64},
            false);
        auto* function = llvm::Function::Create(
            type, llvm::Function::ExternalLinkage, "tinylamb_project", *module);
        function->addParamAttr(0, llvm::Attribute::NoAlias);
        function->addParamAttr(1, llvm::Attribute::NoAlias);
        auto* argument = function->arg_begin();
        llvm::Value* input = argument++;
        llvm::Value* output = argument++;
        llvm::Value* count = argument++;
        llvm::Value* multiplier = argument++;
        llvm::Value* addend = argument++;
        auto* entry = llvm::BasicBlock::Create(*context, "entry", function);
        auto* loop = llvm::BasicBlock::Create(*context, "loop", function);
        auto* body = llvm::BasicBlock::Create(*context, "body", function);
        auto* exit = llvm::BasicBlock::Create(*context, "exit", function);
        builder.SetInsertPoint(entry);
        builder.CreateBr(loop);
        builder.SetInsertPoint(loop);
        auto* index = builder.CreatePHI(i64, 2);
        index->addIncoming(builder.getInt64(0), entry);
        builder.CreateCondBr(builder.CreateICmpULT(index, count), body, exit);
        builder.SetInsertPoint(body);
        auto* value =
            builder.CreateLoad(i64, builder.CreateGEP(i64, input, index));
        auto* projected =
            builder.CreateAdd(builder.CreateMul(value, multiplier), addend);
        builder.CreateStore(projected, builder.CreateGEP(i64, output, index));
        auto* next = builder.CreateAdd(index, builder.getInt64(1));
        builder.CreateBr(loop);
        index->addIncoming(next, body);
        builder.SetInsertPoint(exit);
        builder.CreateRetVoid();
        auto impl = CreateImpl(std::move(module), std::move(context),
                               "tinylamb_project");
        if (!impl) {
          return nullptr;
        }
        impl->compile_ms = std::chrono::duration<double, std::milli>(
                               std::chrono::steady_clock::now() - begin)
                               .count();
        return impl;
      },
      [](const KernelImplPtr& p) {
        return p->jit ? p->jit->ChargedBytes() : 0;
      });
  return cached ? std::optional<JitInt64Kernels>(
                      JitInt64Kernels(std::move(cached)))
                : std::nullopt;
#endif
}

std::optional<JitInt64Kernels> JitInt64Kernels::CompileSum() {
#ifndef TINYLAMB_HAS_LLVM
  return std::nullopt;
#else
  const Int64KernelKey cache_key{.kind = 2, .op = 0, .flag = 0};
  auto cached = Int64KernelsCache().GetOrCompile(
      cache_key,
      []() -> KernelImplPtr {
        InitializeLlvm();
        const auto begin = std::chrono::steady_clock::now();
        auto context = std::make_unique<llvm::LLVMContext>();
        auto module = std::make_unique<llvm::Module>("tinylamb_sum", *context);
        llvm::IRBuilder<> builder(*context);
        llvm::Type* i64 = builder.getInt64Ty();
        auto* type = llvm::FunctionType::get(
            i64, {llvm::PointerType::getUnqual(*context), i64}, false);
        auto* function = llvm::Function::Create(
            type, llvm::Function::ExternalLinkage, "tinylamb_sum", *module);
        function->addParamAttr(0, llvm::Attribute::NoAlias);
        auto* argument = function->arg_begin();
        llvm::Value* input = argument++;
        llvm::Value* count = argument++;
        auto* entry = llvm::BasicBlock::Create(*context, "entry", function);
        auto* loop = llvm::BasicBlock::Create(*context, "loop", function);
        auto* body = llvm::BasicBlock::Create(*context, "body", function);
        auto* exit = llvm::BasicBlock::Create(*context, "exit", function);
        builder.SetInsertPoint(entry);
        builder.CreateBr(loop);
        builder.SetInsertPoint(loop);
        auto* index = builder.CreatePHI(i64, 2);
        auto* total = builder.CreatePHI(i64, 2);
        index->addIncoming(builder.getInt64(0), entry);
        total->addIncoming(builder.getInt64(0), entry);
        builder.CreateCondBr(builder.CreateICmpULT(index, count), body, exit);
        builder.SetInsertPoint(body);
        auto* value =
            builder.CreateLoad(i64, builder.CreateGEP(i64, input, index));
        auto* next_total = builder.CreateAdd(total, value);
        auto* next = builder.CreateAdd(index, builder.getInt64(1));
        builder.CreateBr(loop);
        index->addIncoming(next, body);
        total->addIncoming(next_total, body);
        builder.SetInsertPoint(exit);
        builder.CreateRet(total);
        auto impl =
            CreateImpl(std::move(module), std::move(context), "tinylamb_sum");
        if (!impl) {
          return nullptr;
        }
        impl->compile_ms = std::chrono::duration<double, std::milli>(
                               std::chrono::steady_clock::now() - begin)
                               .count();
        return impl;
      },
      [](const KernelImplPtr& p) {
        return p->jit ? p->jit->ChargedBytes() : 0;
      });
  return cached ? std::optional<JitInt64Kernels>(
                      JitInt64Kernels(std::move(cached)))
                : std::nullopt;
#endif
}

// Lean proof: lean/TinylambOpt/BranchlessJitCodegen.lean
//   (zonemap_prefix_sum_masked_sound)
std::optional<JitInt64Kernels> JitInt64Kernels::CompileMaskedSum() {
#ifndef TINYLAMB_HAS_LLVM
  return std::nullopt;
#else
  const Int64KernelKey cache_key{.kind = 3, .op = 0, .flag = 0};
  auto cached = Int64KernelsCache().GetOrCompile(
      cache_key,
      []() -> KernelImplPtr {
        InitializeLlvm();
        const auto begin = std::chrono::steady_clock::now();
        auto context = std::make_unique<llvm::LLVMContext>();
        auto module =
            std::make_unique<llvm::Module>("tinylamb_masked_sum", *context);
        llvm::IRBuilder<> builder(*context);
        llvm::Type* i64 = builder.getInt64Ty();
        llvm::Type* i8 = builder.getInt8Ty();
        auto* ptr_ty = llvm::PointerType::getUnqual(*context);
        auto* type = llvm::FunctionType::get(i64, {ptr_ty, ptr_ty, i64}, false);
        auto* function =
            llvm::Function::Create(type, llvm::Function::ExternalLinkage,
                                   "tinylamb_masked_sum", *module);
        function->addParamAttr(0, llvm::Attribute::NoAlias);
        function->addParamAttr(1, llvm::Attribute::NoAlias);
        auto* argument = function->arg_begin();
        llvm::Value* input = argument++;
        llvm::Value* nulls = argument++;
        llvm::Value* count = argument++;
        auto* entry = llvm::BasicBlock::Create(*context, "entry", function);
        auto* loop = llvm::BasicBlock::Create(*context, "loop", function);
        auto* body = llvm::BasicBlock::Create(*context, "body", function);
        auto* exit = llvm::BasicBlock::Create(*context, "exit", function);
        builder.SetInsertPoint(entry);
        builder.CreateBr(loop);
        builder.SetInsertPoint(loop);
        auto* index = builder.CreatePHI(i64, 2);
        auto* total = builder.CreatePHI(i64, 2);
        index->addIncoming(builder.getInt64(0), entry);
        total->addIncoming(builder.getInt64(0), entry);
        builder.CreateCondBr(builder.CreateICmpULT(index, count), body, exit);
        builder.SetInsertPoint(body);
        auto* value =
            builder.CreateLoad(i64, builder.CreateGEP(i64, input, index));
        auto* null_byte =
            builder.CreateLoad(i8, builder.CreateGEP(i8, nulls, index));
        auto* is_null = builder.CreateICmpNE(null_byte, builder.getInt8(0));
        auto* masked =
            builder.CreateSelect(is_null, builder.getInt64(0), value);
        auto* next_total = builder.CreateAdd(total, masked);
        auto* next = builder.CreateAdd(index, builder.getInt64(1));
        builder.CreateBr(loop);
        index->addIncoming(next, body);
        total->addIncoming(next_total, body);
        builder.SetInsertPoint(exit);
        builder.CreateRet(total);
        auto impl = CreateImpl(std::move(module), std::move(context),
                               "tinylamb_masked_sum");
        if (!impl) {
          return nullptr;
        }
        impl->compile_ms = std::chrono::duration<double, std::milli>(
                               std::chrono::steady_clock::now() - begin)
                               .count();
        return impl;
      },
      [](const KernelImplPtr& p) {
        return p->jit ? p->jit->ChargedBytes() : 0;
      });
  return cached ? std::optional<JitInt64Kernels>(
                      JitInt64Kernels(std::move(cached)))
                : std::nullopt;
#endif
}

// Lean proof: lean/TinylambOpt/FusedAggregateJit.lean
// (fused_matches_materialized, guarded_fused_sum)
std::optional<JitInt64Kernels> JitInt64Kernels::CompileFilterProjectSum(
    BinaryOperation op, bool skip_rejected_loads) {
#ifndef TINYLAMB_HAS_LLVM
  (void)op;
  (void)skip_rejected_loads;
  return std::nullopt;
#else
  if (!IsComparison(op)) {
    return std::nullopt;
  }
  const Int64KernelKey cache_key{
      .kind = 4,
      .op = static_cast<uint8_t>(op),
      .flag = static_cast<uint8_t>(skip_rejected_loads ? 1 : 0)};
  auto cached = Int64KernelsCache().GetOrCompile(
      cache_key,
      [&]() -> KernelImplPtr {
        InitializeLlvm();
        const auto begin = std::chrono::steady_clock::now();
        auto context = std::make_unique<llvm::LLVMContext>();
        auto module = std::make_unique<llvm::Module>(
            skip_rejected_loads ? "fused_sum_conditional_load"
                                : "fused_sum_masked",
            *context);
        llvm::IRBuilder<> builder(*context);
        auto* i64 = builder.getInt64Ty();
        auto* ptr = builder.getPtrTy();
        auto* type = llvm::FunctionType::get(
            i64, {ptr, ptr, i64, i64, i64, i64, i64, ptr}, false);
        constexpr const char* kSymbol = "tinylamb_filter_project_sum";
        auto* function = llvm::Function::Create(
            type, llvm::Function::ExternalLinkage, kSymbol, *module);
        function->addParamAttr(7, llvm::Attribute::NoAlias);
        auto* keys = function->getArg(0);
        auto* payload = function->getArg(1);
        auto* count = function->getArg(2);
        auto* constant = function->getArg(3);
        auto* multiplier = function->getArg(4);
        auto* addend = function->getArg(5);
        auto* initial = function->getArg(6);
        auto* output_count = function->getArg(7);

        auto block = [&](const char* name) {
          return llvm::BasicBlock::Create(*context, name, function);
        };
        auto* entry = block("entry");
        auto* loop = block("loop");
        auto* body = block("body");
        auto* exit = block("exit");
        auto* zero = builder.getInt64(0);
        builder.SetInsertPoint(entry);
        builder.CreateBr(loop);
        builder.SetInsertPoint(loop);
        auto* index = builder.CreatePHI(i64, 2, "row");
        auto* sum = builder.CreatePHI(i64, 2, "sum");
        auto* kept = builder.CreatePHI(i64, 2, "kept");
        index->addIncoming(zero, entry);
        sum->addIncoming(initial, entry);
        kept->addIncoming(zero, entry);
        builder.CreateCondBr(builder.CreateICmpULT(index, count), body, exit);
        builder.SetInsertPoint(body);
        auto* key =
            builder.CreateLoad(i64, builder.CreateGEP(i64, keys, index));
        auto* pass = Comparison(builder, op, key, constant);
        if (pass == nullptr) {
          return nullptr;
        }
        const auto project = [&] {
          auto* value =
              builder.CreateLoad(i64, builder.CreateGEP(i64, payload, index));
          return builder.CreateAdd(builder.CreateMul(value, multiplier),
                                   addend);
        };
        llvm::Value* contribution = nullptr;
        if (skip_rejected_loads) {
          auto* accepted = block("accepted");
          auto* latch = block("latch");
          builder.CreateCondBr(pass, accepted, latch);
          builder.SetInsertPoint(accepted);
          auto* value = project();
          builder.CreateBr(latch);
          builder.SetInsertPoint(latch);
          auto* selected = builder.CreatePHI(i64, 2, "contribution");
          selected->addIncoming(zero, body);
          selected->addIncoming(value, accepted);
          contribution = selected;
        } else {
          contribution = builder.CreateSelect(pass, project(), zero);
        }
        auto* latch = builder.GetInsertBlock();
        index->addIncoming(builder.CreateAdd(index, builder.getInt64(1)),
                           latch);
        sum->addIncoming(builder.CreateAdd(sum, contribution), latch);
        kept->addIncoming(
            builder.CreateAdd(kept, builder.CreateZExt(pass, i64)), latch);
        builder.CreateBr(loop);
        builder.SetInsertPoint(exit);
        builder.CreateStore(kept, output_count);
        builder.CreateRet(sum);
        auto impl = CreateImpl(std::move(module), std::move(context), kSymbol);
        if (!impl) {
          return nullptr;
        }
        impl->compile_ms = std::chrono::duration<double, std::milli>(
                               std::chrono::steady_clock::now() - begin)
                               .count();
        return impl;
      },
      [](const KernelImplPtr& p) {
        return p->jit ? p->jit->ChargedBytes() : 0;
      });
  return cached ? std::optional<JitInt64Kernels>(
                      JitInt64Kernels(std::move(cached)))
                : std::nullopt;
#endif
}

// Lean model: TinylambOpt.FilterHashProbe. The native and generated loops use
// the same hash constants and stop linear probing on the same empty slot.
std::optional<JitInt64Kernels> JitInt64Kernels::CompileFilterHashProbe(
    BinaryOperation op) {
#ifndef TINYLAMB_HAS_LLVM
  (void)op;
  return std::nullopt;
#else
  if (sizeof(size_t) != sizeof(uint64_t) ||
      std::endian::native != std::endian::little || !IsComparison(op)) {
    return std::nullopt;
  }
  const Int64KernelKey cache_key{
      .kind = 5, .op = static_cast<uint8_t>(op), .flag = 0};
  auto cached = Int64KernelsCache().GetOrCompile(
      cache_key,
      [&]() -> KernelImplPtr {
        InitializeLlvm();
        const auto begin = std::chrono::steady_clock::now();
        auto context = std::make_unique<llvm::LLVMContext>();
        auto module =
            std::make_unique<llvm::Module>("filter_hash_probe", *context);
        llvm::IRBuilder<> builder(*context);
        auto* i64 = builder.getInt64Ty();
        auto* ptr = builder.getPtrTy();
        auto* type = llvm::FunctionType::get(
            i64, {ptr, ptr, i64, i64, ptr, ptr, i64, ptr, ptr, ptr}, false);
        constexpr const char* kSymbol = "tinylamb_filter_hash_probe";
        auto* function = llvm::Function::Create(
            type, llvm::Function::ExternalLinkage, kSymbol, *module);
        auto* filter = function->getArg(0);
        auto* keys = function->getArg(1);
        auto* count = function->getArg(2);
        auto* constant = function->getArg(3);
        auto* heads = function->getArg(4);
        auto* slot_keys = function->getArg(5);
        auto* mask = function->getArg(6);
        auto* cursor = function->getArg(7);
        auto* output_row = function->getArg(8);
        auto* accepted = function->getArg(9);

        const auto block = [&](const char* name) {
          return llvm::BasicBlock::Create(*context, name, function);
        };
        auto* entry = block("entry");
        auto* loop = block("mask_loop");
        auto* refill = block("refill");
        auto* test_width = block("test_width");
        auto* compare_vector = block("compare_vector");
        auto* compare_tail = block("compare_tail");
        auto* hash_key = block("hash");
        auto* slot_loop = block("slot_loop");
        auto* test_key = block("test_key");
        auto* collision = block("collision");
        auto* done = block("done");
        auto* one = builder.getInt64(1);
        auto* width = builder.getInt64(8);
        auto* empty = builder.getInt64(UINT64_MAX);
        auto* zero = builder.getInt64(0);
        const auto load = [&](llvm::Value* base, llvm::Value* offset) {
          return builder.CreateLoad(i64, builder.CreateGEP(i64, base, offset));
        };

        builder.SetInsertPoint(entry);
        auto* packed = builder.CreateLoad(i64, cursor);
        auto* begin_block = builder.CreateLShr(packed, 8);
        auto* begin_mask = builder.CreateAnd(packed, builder.getInt64(255));
        builder.CreateBr(loop);
        builder.SetInsertPoint(loop);
        auto* block_end = builder.CreatePHI(i64, 4, "block_end");
        auto* pending = builder.CreatePHI(i64, 4, "pending");
        auto* kept = builder.CreatePHI(i64, 4, "kept");
        block_end->addIncoming(begin_block, entry);
        pending->addIncoming(begin_mask, entry);
        kept->addIncoming(zero, entry);
        builder.CreateCondBr(builder.CreateICmpNE(pending, zero), hash_key,
                             refill);

        builder.SetInsertPoint(refill);
        builder.CreateCondBr(builder.CreateICmpULT(block_end, count),
                             test_width, done);
        builder.SetInsertPoint(test_width);
        builder.CreateCondBr(
            builder.CreateICmpUGE(builder.CreateSub(count, block_end), width),
            compare_vector, compare_tail);
        builder.SetInsertPoint(compare_vector);
        auto* vector_type = llvm::FixedVectorType::get(i64, 8);
        auto* vector = builder.CreateAlignedLoad(
            vector_type, builder.CreateGEP(i64, filter, block_end),
            llvm::Align(8));
        auto* passes = Comparison(builder, op, vector,
                                  builder.CreateVectorSplat(8, constant));
        if (passes == nullptr) {
          return nullptr;
        }
        auto* bits = builder.CreateBitCast(passes, builder.getInt8Ty());
        block_end->addIncoming(builder.CreateAdd(block_end, width),
                               compare_vector);
        pending->addIncoming(builder.CreateZExt(bits, i64), compare_vector);
        kept->addIncoming(kept, compare_vector);
        builder.CreateBr(loop);

        builder.SetInsertPoint(compare_tail);
        auto* pass = Comparison(builder, op, load(filter, block_end), constant);
        if (pass == nullptr) {
          return nullptr;
        }
        block_end->addIncoming(builder.CreateAdd(block_end, one), compare_tail);
        pending->addIncoming(
            builder.CreateSelect(pass, builder.getInt64(128), zero),
            compare_tail);
        kept->addIncoming(kept, compare_tail);
        builder.CreateBr(loop);

        builder.SetInsertPoint(hash_key);
        auto* cttz = IntrinsicDecl(module.get(), llvm::Intrinsic::cttz, {i64});
        auto* lane = builder.CreateCall(cttz, {pending, builder.getTrue()});
        auto* row =
            builder.CreateSub(block_end, builder.CreateSub(width, lane));
        auto* remaining =
            builder.CreateAnd(pending, builder.CreateSub(pending, one));
        auto* after_kept = builder.CreateAdd(kept, one);
        auto* key = load(keys, row);
        llvm::Value* hash =
            builder.CreateMul(key, builder.getInt64(kJoinHashMultiplier1));
        hash =
            builder.CreateXor(hash, builder.CreateLShr(hash, kJoinHashShift1));
        hash = builder.CreateMul(hash, builder.getInt64(kJoinHashMultiplier2));
        hash =
            builder.CreateXor(hash, builder.CreateLShr(hash, kJoinHashShift2));
        auto* home = builder.CreateAnd(hash, mask);
        builder.CreateBr(slot_loop);

        builder.SetInsertPoint(slot_loop);
        auto* slot = builder.CreatePHI(i64, 2, "slot");
        slot->addIncoming(home, hash_key);
        auto* head = load(heads, slot);
        block_end->addIncoming(block_end, slot_loop);
        pending->addIncoming(remaining, slot_loop);
        kept->addIncoming(after_kept, slot_loop);
        builder.CreateCondBr(builder.CreateICmpEQ(head, empty), loop, test_key);
        builder.SetInsertPoint(test_key);
        builder.CreateCondBr(builder.CreateICmpEQ(load(slot_keys, slot), key),
                             done, collision);
        builder.SetInsertPoint(collision);
        slot->addIncoming(builder.CreateAnd(builder.CreateAdd(slot, one), mask),
                          collision);
        builder.CreateBr(slot_loop);

        builder.SetInsertPoint(done);
        auto* result = builder.CreatePHI(i64, 2);
        auto* result_row = builder.CreatePHI(i64, 2);
        auto* result_mask = builder.CreatePHI(i64, 2);
        auto* selected = builder.CreatePHI(i64, 2);
        result->addIncoming(empty, refill);
        result->addIncoming(head, test_key);
        result_row->addIncoming(count, refill);
        result_row->addIncoming(row, test_key);
        result_mask->addIncoming(zero, refill);
        result_mask->addIncoming(remaining, test_key);
        selected->addIncoming(kept, refill);
        selected->addIncoming(after_kept, test_key);
        builder.CreateStore(
            builder.CreateOr(builder.CreateShl(block_end, 8), result_mask),
            cursor);
        builder.CreateStore(result_row, output_row);
        builder.CreateStore(selected, accepted);
        builder.CreateRet(result);
        auto impl = CreateImpl(std::move(module), std::move(context), kSymbol);
        if (!impl) {
          return nullptr;
        }
        impl->compile_ms = std::chrono::duration<double, std::milli>(
                               std::chrono::steady_clock::now() - begin)
                               .count();
        return impl;
      },
      [](const KernelImplPtr& p) {
        return p->jit ? p->jit->ChargedBytes() : 0;
      });
  return cached ? std::optional<JitInt64Kernels>(
                      JitInt64Kernels(std::move(cached)))
                : std::nullopt;
#endif
}

std::optional<JitInt64Kernels> JitInt64Kernels::CompileProjectionChecked() {
#ifndef TINYLAMB_HAS_LLVM
  return std::nullopt;
#else
  const Int64KernelKey cache_key{.kind = 6, .op = 0, .flag = 0};
  auto cached = Int64KernelsCache().GetOrCompile(
      cache_key,
      []() -> KernelImplPtr {
        InitializeLlvm();
        const auto begin = std::chrono::steady_clock::now();
        auto context = std::make_unique<llvm::LLVMContext>();
        auto module = std::make_unique<llvm::Module>("tinylamb_project_checked",
                                                     *context);
        llvm::IRBuilder<> builder(*context);
        llvm::Type* i64 = builder.getInt64Ty();
        llvm::Type* i8 = builder.getInt8Ty();
        llvm::Type* i1 = builder.getInt1Ty();
        auto* i8_ptr = llvm::PointerType::getUnqual(*context);
        auto* type =
            llvm::FunctionType::get(builder.getVoidTy(),
                                    {llvm::PointerType::getUnqual(*context),
                                     llvm::PointerType::getUnqual(*context),
                                     i64, i64, i64, i8_ptr, i8_ptr},
                                    false);
        auto* function =
            llvm::Function::Create(type, llvm::Function::ExternalLinkage,
                                   "tinylamb_project_checked", *module);
        function->addParamAttr(0, llvm::Attribute::NoAlias);
        function->addParamAttr(1, llvm::Attribute::NoAlias);
        function->addParamAttr(5, llvm::Attribute::NoAlias);
        function->addParamAttr(6, llvm::Attribute::NoAlias);
        auto* argument = function->arg_begin();
        llvm::Value* input = argument++;
        llvm::Value* output = argument++;
        llvm::Value* count = argument++;
        llvm::Value* multiplier = argument++;
        llvm::Value* addend = argument++;
        llvm::Value* mul_overflow_out = argument++;
        llvm::Value* add_overflow_out = argument++;
        llvm::Function* smul = IntrinsicDecl(
            module.get(), llvm::Intrinsic::smul_with_overflow, {i64});
        llvm::Function* sadd = IntrinsicDecl(
            module.get(), llvm::Intrinsic::sadd_with_overflow, {i64});
        auto* entry = llvm::BasicBlock::Create(*context, "entry", function);
        auto* loop = llvm::BasicBlock::Create(*context, "loop", function);
        auto* body = llvm::BasicBlock::Create(*context, "body", function);
        auto* exit = llvm::BasicBlock::Create(*context, "exit", function);
        builder.SetInsertPoint(entry);
        builder.CreateBr(loop);
        builder.SetInsertPoint(loop);
        auto* index = builder.CreatePHI(i64, 2);
        auto* mul_overflow = builder.CreatePHI(i1, 2);
        auto* add_overflow = builder.CreatePHI(i1, 2);
        index->addIncoming(builder.getInt64(0), entry);
        mul_overflow->addIncoming(builder.getFalse(), entry);
        add_overflow->addIncoming(builder.getFalse(), entry);
        builder.CreateCondBr(builder.CreateICmpULT(index, count), body, exit);
        builder.SetInsertPoint(body);
        auto* value =
            builder.CreateLoad(i64, builder.CreateGEP(i64, input, index));
        auto* mul_pair = builder.CreateCall(smul, {value, multiplier});
        auto* product = builder.CreateExtractValue(mul_pair, 0);
        auto* mul_of = builder.CreateExtractValue(mul_pair, 1);
        auto* add_pair = builder.CreateCall(sadd, {product, addend});
        auto* projected = builder.CreateExtractValue(add_pair, 0);
        auto* add_of = builder.CreateExtractValue(add_pair, 1);
        builder.CreateStore(projected, builder.CreateGEP(i64, output, index));
        auto* next = builder.CreateAdd(index, builder.getInt64(1));
        auto* next_mul_overflow = builder.CreateOr(mul_overflow, mul_of);
        auto* next_add_overflow = builder.CreateOr(add_overflow, add_of);
        builder.CreateBr(loop);
        index->addIncoming(next, body);
        mul_overflow->addIncoming(next_mul_overflow, body);
        add_overflow->addIncoming(next_add_overflow, body);
        builder.SetInsertPoint(exit);
        builder.CreateStore(builder.CreateZExt(mul_overflow, i8),
                            mul_overflow_out);
        builder.CreateStore(builder.CreateZExt(add_overflow, i8),
                            add_overflow_out);
        builder.CreateRetVoid();
        auto impl = CreateImpl(std::move(module), std::move(context),
                               "tinylamb_project_checked");
        if (!impl) {
          return nullptr;
        }
        impl->compile_ms = std::chrono::duration<double, std::milli>(
                               std::chrono::steady_clock::now() - begin)
                               .count();
        return impl;
      },
      [](const KernelImplPtr& p) {
        return p->jit ? p->jit->ChargedBytes() : 0;
      });
  return cached ? std::optional<JitInt64Kernels>(
                      JitInt64Kernels(std::move(cached)))
                : std::nullopt;
#endif
}

std::optional<JitInt64Kernels> JitInt64Kernels::CompileSumChecked() {
#ifndef TINYLAMB_HAS_LLVM
  return std::nullopt;
#else
  const Int64KernelKey cache_key{.kind = 7, .op = 0, .flag = 0};
  auto cached = Int64KernelsCache().GetOrCompile(
      cache_key,
      []() -> KernelImplPtr {
        InitializeLlvm();
        const auto begin = std::chrono::steady_clock::now();
        auto context = std::make_unique<llvm::LLVMContext>();
        auto module =
            std::make_unique<llvm::Module>("tinylamb_sum_checked", *context);
        llvm::IRBuilder<> builder(*context);
        llvm::Type* i64 = builder.getInt64Ty();
        llvm::Type* i8 = builder.getInt8Ty();
        llvm::Type* i1 = builder.getInt1Ty();
        auto* type = llvm::FunctionType::get(
            i64,
            {llvm::PointerType::getUnqual(*context), i64,
             llvm::PointerType::getUnqual(*context)},
            false);
        auto* function =
            llvm::Function::Create(type, llvm::Function::ExternalLinkage,
                                   "tinylamb_sum_checked", *module);
        function->addParamAttr(0, llvm::Attribute::NoAlias);
        function->addParamAttr(2, llvm::Attribute::NoAlias);
        auto* argument = function->arg_begin();
        llvm::Value* input = argument++;
        llvm::Value* count = argument++;
        llvm::Value* overflow_out = argument++;
        llvm::Function* sadd = IntrinsicDecl(
            module.get(), llvm::Intrinsic::sadd_with_overflow, {i64});
        auto* entry = llvm::BasicBlock::Create(*context, "entry", function);
        auto* loop = llvm::BasicBlock::Create(*context, "loop", function);
        auto* body = llvm::BasicBlock::Create(*context, "body", function);
        auto* exit = llvm::BasicBlock::Create(*context, "exit", function);
        builder.SetInsertPoint(entry);
        builder.CreateBr(loop);
        builder.SetInsertPoint(loop);
        auto* index = builder.CreatePHI(i64, 2);
        auto* total = builder.CreatePHI(i64, 2);
        auto* overflow = builder.CreatePHI(i1, 2);
        index->addIncoming(builder.getInt64(0), entry);
        total->addIncoming(builder.getInt64(0), entry);
        overflow->addIncoming(builder.getFalse(), entry);
        builder.CreateCondBr(builder.CreateICmpULT(index, count), body, exit);
        builder.SetInsertPoint(body);
        auto* value =
            builder.CreateLoad(i64, builder.CreateGEP(i64, input, index));
        auto* pair = builder.CreateCall(sadd, {total, value});
        auto* next_total = builder.CreateExtractValue(pair, 0);
        auto* step_overflow = builder.CreateExtractValue(pair, 1);
        auto* next = builder.CreateAdd(index, builder.getInt64(1));
        auto* next_overflow = builder.CreateOr(overflow, step_overflow);
        builder.CreateBr(loop);
        index->addIncoming(next, body);
        total->addIncoming(next_total, body);
        overflow->addIncoming(next_overflow, body);
        builder.SetInsertPoint(exit);
        builder.CreateStore(builder.CreateZExt(overflow, i8), overflow_out);
        builder.CreateRet(total);
        auto impl = CreateImpl(std::move(module), std::move(context),
                               "tinylamb_sum_checked");
        if (!impl) {
          return nullptr;
        }
        impl->compile_ms = std::chrono::duration<double, std::milli>(
                               std::chrono::steady_clock::now() - begin)
                               .count();
        return impl;
      },
      [](const KernelImplPtr& p) {
        return p->jit ? p->jit->ChargedBytes() : 0;
      });
  return cached ? std::optional<JitInt64Kernels>(
                      JitInt64Kernels(std::move(cached)))
                : std::nullopt;
#endif
}

// Clang's function-type sanitizer probes eight bytes BEFORE an indirect-call
// target for its type header. ORC machine code has no Clang UBSan header and
// can start at the first byte of an executable mapping: that probe itself
// faults before entering the kernel. Disable only this header-based check at
// the foreign-code boundaries; address/other undefined-behavior checks and
// the checked-kernel overflow contract remain enabled.
#ifdef __clang__
#define TINYLAMB_JIT_CALL_BOUNDARY __attribute__((no_sanitize("function")))
#else
#define TINYLAMB_JIT_CALL_BOUNDARY
#endif

// Lean proof: lean/TinylambOpt/PhysicalJitFusion.lean
// (anchored_first_match, first_mask_lane, vector_window_load_in_bounds,
//  overlapping_tail_safe, shifted_literal_mask_exact, literal_mask_tail_safe)
std::optional<JitLiteralSearch> JitLiteralSearch::Compile(
    std::string_view needle) {
#ifndef TINYLAMB_HAS_LLVM
  (void)needle;
  return std::nullopt;
#else
  constexpr size_t kMaxNeedle = 16;
  constexpr size_t kMaxCachedNeedles = 32;
  // The lane mask uses lane 0 as its least significant bit.
  if (std::endian::native != std::endian::little || needle.size() < 2 ||
      needle.size() > kMaxNeedle ||
      jit_detail::g_disable_literal_search_env.Get()) {
    return std::nullopt;
  }
  bool full_literal_mask = false;
#if defined(__x86_64__) && (defined(__GNUC__) || defined(__clang__))
  full_literal_mask = needle.size() <= 8 &&
                      __builtin_cpu_supports("avx512bw") &&
                      !jit_detail::g_disable_full_literal_mask_env.Get();
#endif
  const size_t lanes = full_literal_mask ? 64 : 32;
  struct Entry {
    std::shared_ptr<const jit_detail::CompiledModuleHandle> jit;
    FindFn find{nullptr};
  };
  using EntryPtr = std::shared_ptr<const Entry>;
  using Cache = jit_detail::SingleflightJitCache<std::string, EntryPtr>;
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const cache = new Cache(kMaxCachedNeedles, size_t{4} << 20);
  const std::string key(needle);
  auto entry_ptr = cache->GetOrCompile(
      key,
      [&]() -> EntryPtr {
        InitializeLlvm();
        auto context = std::make_unique<llvm::LLVMContext>();
        auto module =
            std::make_unique<llvm::Module>("tinylamb.literal_search", *context);
        llvm::IRBuilder<> builder(*context);
        constexpr std::string_view kSymbol = "tinylamb_find_literal";
        auto* fn = llvm::Function::Create(
            llvm::FunctionType::get(builder.getInt64Ty(),
                                    {builder.getPtrTy(), builder.getInt64Ty()},
                                    false),
            llvm::Function::ExternalLinkage, kSymbol, *module);
        auto* bytes = fn->getArg(0);
        auto* size = fn->getArg(1);
        auto block = [&](std::string_view name) {
          return llvm::BasicBlock::Create(*context, name, fn);
        };
        auto* entry = block("entry");
        auto* loop = block("loop");
        auto* dispatch = block("dispatch");
        auto* vector = block("vector");
        auto* advance = block("advance");
        auto* candidate = block("candidate");
        auto* verify = block("verify");
        auto* next = block("next");
        auto* hit = block("hit");
        auto* miss = block("miss");

        builder.SetInsertPoint(entry);
        const size_t last = needle.size() - 1;
        const size_t starts = full_literal_mask ? lanes - last : lanes;
        auto* mask_type = builder.getIntNTy(static_cast<unsigned>(lanes));
        auto* limit = builder.CreateSub(size, builder.getInt64(last));
        builder.CreateBr(loop);

        builder.SetInsertPoint(loop);
        auto* offset = builder.CreatePHI(builder.getInt64Ty(), 3, "offset");
        offset->addIncoming(builder.getInt64(0), entry);
        builder.CreateCondBr(builder.CreateICmpULT(offset, limit), dispatch,
                             miss);

        builder.SetInsertPoint(dispatch);
        builder.CreateCondBr(
            builder.CreateICmpUGE(limit, builder.getInt64(starts)), vector,
            verify);

        auto load_at = [&](llvm::Type* type, llvm::Value* start, size_t delta) {
          auto* index = builder.CreateAdd(start, builder.getInt64(delta));
          auto* ptr =
              builder.CreateInBoundsGEP(builder.getInt8Ty(), bytes, index);
          return builder.CreateAlignedLoad(type, ptr, llvm::Align(1));
        };
        auto byte = [&](size_t i) {
          return builder.getInt8(static_cast<uint8_t>(needle[i]));
        };

        builder.SetInsertPoint(vector);
        // For the tail, load the last complete SIMD window. Mask out the starts
        // already visited by the loop. Its last lane still fits the original
        // input.
        auto* last_vector = builder.CreateSub(limit, builder.getInt64(starts));
        auto* base = builder.CreateSelect(
            builder.CreateICmpULT(offset, last_vector), offset, last_vector);
        const auto splat = [&](size_t i) {
          return llvm::ConstantVector::getSplat(
              llvm::ElementCount::getFixed(static_cast<unsigned>(lanes)),
              byte(i));
        };
        auto* vector_type = splat(0)->getType();
        llvm::Value* mask = nullptr;
        if (full_literal_mask) {
          auto* window = load_at(vector_type, base, 0);
          std::array<llvm::Value*, 256> equals{};
          mask = llvm::ConstantInt::getAllOnesValue(mask_type);
          for (size_t i = 0; i < needle.size(); ++i) {
            auto*& same = equals[static_cast<uint8_t>(needle[i])];
            if (same == nullptr) {
              same = builder.CreateBitCast(
                  builder.CreateICmpEQ(window, splat(i)), mask_type);
            }
            mask = builder.CreateAnd(mask, builder.CreateLShr(same, i));
          }
        } else {
          auto* first_matches =
              builder.CreateICmpEQ(load_at(vector_type, base, 0), splat(0));
          auto* last_matches = builder.CreateICmpEQ(
              load_at(vector_type, base, last), splat(last));
          mask = builder.CreateBitCast(
              builder.CreateAnd(first_matches, last_matches), mask_type);
        }
        mask = builder.CreateAnd(
            mask,
            builder.CreateShl(llvm::ConstantInt::getAllOnesValue(mask_type),
                              builder.CreateZExtOrTrunc(
                                  builder.CreateSub(offset, base), mask_type)));
        builder.CreateCondBr(
            builder.CreateICmpEQ(mask, llvm::ConstantInt::get(mask_type, 0)),
            advance, candidate);

        builder.SetInsertPoint(advance);
        offset->addIncoming(builder.CreateAdd(base, builder.getInt64(starts)),
                            advance);
        builder.CreateBr(loop);

        builder.SetInsertPoint(candidate);
        auto* lane = builder.CreateCall(
            IntrinsicDecl(module.get(), llvm::Intrinsic::cttz, {mask_type}),
            {mask, builder.getTrue()});
        auto* start = builder.CreateAdd(
            base, builder.CreateZExtOrTrunc(lane, builder.getInt64Ty()));
        if (full_literal_mask) {
          builder.CreateRet(start);
        } else {
          builder.CreateBr(verify);
        }

        builder.SetInsertPoint(verify);
        auto* position = builder.CreatePHI(builder.getInt64Ty(), 2, "position");
        position->addIncoming(offset, dispatch);
        if (!full_literal_mask) {
          position->addIncoming(start, candidate);
        }
        llvm::Value* equal = builder.getTrue();
        for (size_t i = 0; i < needle.size(); ++i) {
          equal = builder.CreateAnd(
              equal, builder.CreateICmpEQ(
                         load_at(builder.getInt8Ty(), position, i), byte(i)));
        }
        builder.CreateCondBr(equal, hit, next);

        builder.SetInsertPoint(next);
        offset->addIncoming(builder.CreateAdd(position, builder.getInt64(1)),
                            next);
        builder.CreateBr(loop);

        builder.SetInsertPoint(hit);
        builder.CreateRet(position);
        builder.SetInsertPoint(miss);
        builder.CreateRet(size);

        auto jit = OptimizeAndCompileModule(
            std::move(module), std::move(context), "literal-search");
        if (jit == nullptr) {
          return nullptr;
        }
        const auto find = jit->Lookup<FindFn>(kSymbol);
        if (find == nullptr) {
          return nullptr;
        }
        return std::make_shared<Entry>(
            Entry{.jit = std::move(jit), .find = find});
      },
      [](const EntryPtr& p) { return p->jit ? p->jit->ChargedBytes() : 0; });
  if (!entry_ptr) {
    return std::nullopt;
  }
  return JitLiteralSearch(entry_ptr->find, needle.size(), std::move(entry_ptr));
#endif
}

TINYLAMB_JIT_CALL_BOUNDARY
size_t JitLiteralSearch::Find(std::span<const uint8_t> bytes) const noexcept {
  if (bytes.size() < length_) {
    return bytes.size();
  }
  return static_cast<size_t>(find_(bytes.data(), bytes.size()));
}

// Lean: DelimitedCaptureJit (prefix_expansion, first_delimiter_capture,
// packed_slice, PhysicalJitFusion.overlapping_tail_safe).
std::optional<JitDelimitedCapture> JitDelimitedCapture::Compile(
    const DelimitedRegexCapture& capture) {
#ifndef TINYLAMB_HAS_LLVM
  (void)capture;
  return std::nullopt;
#else
  constexpr size_t kLanes = 32;
  if (std::endian::native != std::endian::little || capture.prefixes.empty() ||
      capture.prefixes.size() > 8 ||
      std::ranges::any_of(
          capture.prefixes,
          [](const auto& prefix) { return prefix.size() > 32; }) ||
      jit_detail::g_disable_delimited_capture_env.Get()) {
    return std::nullopt;
  }
  struct Entry {
    std::shared_ptr<const jit_detail::CompiledModuleHandle> jit;
    CaptureFn capture{nullptr};
  };
  using EntryPtr = std::shared_ptr<const Entry>;
  using Cache = jit_detail::SingleflightJitCache<std::string, EntryPtr>;
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const cache = new Cache(64, size_t{4} << 20);
  std::string key(1, static_cast<char>(capture.delimiter));
  for (const auto& prefix : capture.prefixes) {
    key.push_back(static_cast<char>(prefix.size()));
    key += prefix;
  }
  auto entry_ptr = cache->GetOrCompile(
      key,
      [&]() -> EntryPtr {
        InitializeLlvm();
        auto context = std::make_unique<llvm::LLVMContext>();
        auto module = std::make_unique<llvm::Module>(
            "tinylamb.delimited_capture", *context);
        llvm::IRBuilder<> b(*context);
        constexpr std::string_view kSymbol = "tinylamb_delimited_capture";
        auto* fn = llvm::Function::Create(
            llvm::FunctionType::get(b.getInt64Ty(),
                                    {b.getPtrTy(), b.getInt64Ty()}, false),
            llvm::Function::ExternalLinkage, kSymbol, *module);
        auto* bytes = fn->getArg(0);
        auto* size = fn->getArg(1);
        const auto block = [&](std::string_view name) {
          return llvm::BasicBlock::Create(*context, name, fn);
        };
        const auto load = [&](llvm::Type* type, llvm::Value* index) {
          return b.CreateAlignedLoad(
              type, b.CreateInBoundsGEP(b.getInt8Ty(), bytes, index),
              llvm::Align(1));
        };
        auto* next = block("entry");
        auto* delimiter = b.getInt8(capture.delimiter);
        auto* delimiter_vector = llvm::ConstantVector::getSplat(
            llvm::ElementCount::getFixed(kLanes), delimiter);
        auto* cttz = IntrinsicDecl(module.get(), llvm::Intrinsic::cttz,
                                   {b.getInt32Ty()});
        for (const auto& prefix : capture.prefixes) {
          auto* guard = next;
          auto* compare = block("prefix");
          auto* loop = block("delimiter");
          auto* dispatch = block("delimiter.dispatch");
          auto* vector = block("delimiter.vector");
          auto* vector_step = block("delimiter.vector.step");
          auto* vector_hit = block("delimiter.vector.hit");
          auto* scalar = block("delimiter.scalar");
          auto* scalar_step = block("delimiter.scalar.step");
          auto* found = block("delimiter.found");
          auto* result = block("capture");
          next = block("next.prefix");
          auto* start = b.getInt64(prefix.size());
          b.SetInsertPoint(guard);
          b.CreateCondBr(b.CreateICmpUGE(size, b.getInt64(prefix.size() + 2)),
                         compare, next);
          b.SetInsertPoint(compare);
          llvm::Value* matches = b.getTrue();
          for (size_t i = 0; i < prefix.size();) {
            const size_t width =
                std::bit_floor(std::min<size_t>(8, prefix.size() - i));
            uint64_t value = 0;
            for (size_t j = 0; j < width; ++j) {
              value |=
                  static_cast<uint64_t>(static_cast<uint8_t>(prefix[i + j]))
                  << (8 * j);
            }
            auto* type = b.getIntNTy(static_cast<unsigned>(8 * width));
            matches = b.CreateAnd(
                matches, b.CreateICmpEQ(load(type, b.getInt64(i)),
                                        llvm::ConstantInt::get(type, value)));
            i += width;
          }
          b.CreateCondBr(matches, loop, next);

          b.SetInsertPoint(loop);
          auto* offset = b.CreatePHI(b.getInt64Ty(), 3);
          offset->addIncoming(start, compare);
          b.CreateCondBr(b.CreateICmpULT(offset, size), dispatch, next);
          b.SetInsertPoint(dispatch);
          b.CreateCondBr(b.CreateICmpUGE(size, b.getInt64(kLanes)), vector,
                         scalar);

          b.SetInsertPoint(vector);
          auto* last = b.CreateSub(size, b.getInt64(kLanes));
          auto* base =
              b.CreateSelect(b.CreateICmpULT(offset, last), offset, last);
          auto* bits = b.CreateBitCast(
              b.CreateICmpEQ(load(delimiter_vector->getType(), base),
                             delimiter_vector),
              b.getInt32Ty());
          auto* mask = b.CreateAnd(
              bits, b.CreateShl(b.getInt32(UINT32_MAX),
                                b.CreateTrunc(b.CreateSub(offset, base),
                                              b.getInt32Ty())));
          b.CreateCondBr(b.CreateICmpNE(mask, b.getInt32(0)), vector_hit,
                         vector_step);
          b.SetInsertPoint(vector_step);
          offset->addIncoming(b.CreateAdd(base, b.getInt64(kLanes)),
                              vector_step);
          b.CreateBr(loop);
          b.SetInsertPoint(vector_hit);
          auto* lane = b.CreateCall(cttz, {mask, b.getTrue()});
          auto* position =
              b.CreateAdd(base, b.CreateZExt(lane, b.getInt64Ty()));
          b.CreateBr(found);

          b.SetInsertPoint(scalar);
          b.CreateCondBr(b.CreateICmpEQ(load(b.getInt8Ty(), offset), delimiter),
                         found, scalar_step);
          b.SetInsertPoint(scalar_step);
          offset->addIncoming(b.CreateAdd(offset, b.getInt64(1)), scalar_step);
          b.CreateBr(loop);

          b.SetInsertPoint(found);
          auto* end = b.CreatePHI(b.getInt64Ty(), 2);
          end->addIncoming(position, vector_hit);
          end->addIncoming(offset, scalar);
          b.CreateCondBr(b.CreateICmpUGT(end, start), result, next);
          b.SetInsertPoint(result);
          b.CreateRet(b.CreateOr(b.getInt64(uint64_t{prefix.size()} << 32),
                                 b.CreateSub(end, start)));
        }
        b.SetInsertPoint(next);
        b.CreateRet(b.getInt64(0));
        auto jit = OptimizeAndCompileModule(
            std::move(module), std::move(context), "delimited-capture");
        if (jit == nullptr) {
          return nullptr;
        }
        const auto compiled = jit->Lookup<CaptureFn>(kSymbol);
        if (compiled == nullptr) {
          return nullptr;
        }
        return std::make_shared<Entry>(
            Entry{.jit = std::move(jit), .capture = compiled});
      },
      [](const EntryPtr& p) { return p->jit ? p->jit->ChargedBytes() : 0; });
  if (!entry_ptr) {
    return std::nullopt;
  }
  return JitDelimitedCapture(entry_ptr->capture, std::move(entry_ptr));
#endif
}

TINYLAMB_JIT_CALL_BOUNDARY
std::string_view JitDelimitedCapture::Replace(
    std::string_view input) const noexcept {
  if (input.size() > UINT32_MAX) {
    return input;  // TLCS value offsets are 32-bit.
  }
  const uint64_t capture = capture_(input.data(), input.size());
  return capture == 0 ? input : input.substr(capture >> 32, uint32_t(capture));
}

#ifdef TINYLAMB_HAS_LLVM
namespace {
constexpr unsigned kGroupHashLanes = 8;

llvm::Constant* GroupHashConstant(llvm::Type* type, uint64_t n) {
  auto* c = llvm::ConstantInt::get(type->getScalarType(), n);
  return type->isVectorTy()
             ? llvm::ConstantVector::getSplat(
                   llvm::ElementCount::getFixed(kGroupHashLanes), c)
             : c;
}

llvm::Value* EmitGroupMix64(llvm::IRBuilder<>& b, llvm::Value* x) {
  auto* type = x->getType();
  const auto constant = [&](uint64_t n) { return GroupHashConstant(type, n); };
  x = b.CreateAdd(x, constant(0x9e3779b97f4a7c15ULL));
  x = b.CreateMul(b.CreateXor(x, b.CreateLShr(x, constant(30))),
                  constant(0xbf58476d1ce4e5b9ULL));
  x = b.CreateMul(b.CreateXor(x, b.CreateLShr(x, constant(27))),
                  constant(0x94d049bb133111ebULL));
  return b.CreateXor(x, b.CreateLShr(x, constant(31)));
}

template <typename Body>
void EmitGroupHashLoop(llvm::IRBuilder<>& b, llvm::Function* fn,
                       llvm::Value* size, llvm::Value* seed, Body emit) {
  constexpr unsigned lanes = kGroupHashLanes;
  auto* i64 = b.getInt64Ty();
  const auto block = [&](std::string_view name) {
    return llvm::BasicBlock::Create(b.getContext(), name, fn);
  };
  auto* entry = block("entry");
  auto* vector_loop = block("vector.loop");
  auto* vector_body = block("vector.body");
  auto* tail_loop = block("tail.loop");
  auto* tail_body = block("tail.body");
  auto* exit = block("exit");
  auto* vector = llvm::FixedVectorType::get(i64, lanes);
  b.SetInsertPoint(entry);
  auto* full = b.CreateAnd(size, b.getInt64(~uint64_t{lanes - 1}));
  auto* vector_seed = b.CreateVectorSplat(lanes, seed);
  b.CreateBr(vector_loop);
  b.SetInsertPoint(vector_loop);
  auto* i = b.CreatePHI(i64, 2);
  i->addIncoming(b.getInt64(0), entry);
  b.CreateCondBr(b.CreateICmpULT(i, full), vector_body, tail_loop);
  b.SetInsertPoint(vector_body);
  emit(vector, i, vector_seed);
  i->addIncoming(b.CreateAdd(i, b.getInt64(lanes)), vector_body);
  b.CreateBr(vector_loop);
  b.SetInsertPoint(tail_loop);
  auto* tail = b.CreatePHI(i64, 2);
  tail->addIncoming(full, vector_loop);
  b.CreateCondBr(b.CreateICmpULT(tail, size), tail_body, exit);
  b.SetInsertPoint(tail_body);
  emit(i64, tail, seed);
  tail->addIncoming(b.CreateAdd(tail, b.getInt64(1)), tail_body);
  b.CreateBr(tail_loop);
  b.SetInsertPoint(exit);
  b.CreateRetVoid();
}
}  // namespace
#endif

// Lean: SimdGroupHash (int_hash_lane, full_vector_fits).
std::optional<JitGroupHash> JitGroupHash::Compile() {
#ifndef TINYLAMB_HAS_LLVM
  return std::nullopt;
#else
  if (jit_detail::g_disable_group_hash_env.Get()) {
    return std::nullopt;
  }
  struct Entry {
    std::shared_ptr<const jit_detail::CompiledModuleHandle> jit;
    HashFn hash{nullptr};
  };
  using EntryPtr = std::shared_ptr<const Entry>;
  using Cache = jit_detail::SingleflightJitCache<uint8_t, EntryPtr>;
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const cache = new Cache(4, size_t{1} << 20);
  auto entry_ptr = cache->GetOrCompile(
      uint8_t{0},
      []() -> EntryPtr {
        InitializeLlvm();
        auto context = std::make_unique<llvm::LLVMContext>();
        auto module =
            std::make_unique<llvm::Module>("tinylamb.group_hash", *context);
        llvm::IRBuilder<> b(*context);
        constexpr std::string_view kSymbol = "tinylamb_group_hash";
        auto* i64 = b.getInt64Ty();
        auto* fn = llvm::Function::Create(
            llvm::FunctionType::get(
                b.getVoidTy(), {b.getPtrTy(), b.getPtrTy(), i64, i64}, false),
            llvm::Function::ExternalLinkage, kSymbol, *module);
        fn->addParamAttr(0, llvm::Attribute::NoAlias);
        fn->addParamAttr(1, llvm::Attribute::NoAlias);
        auto* input = fn->getArg(0);
        auto* output = fn->getArg(1);
        auto* size = fn->getArg(2);
        auto* seed = fn->getArg(3);
        EmitGroupHashLoop(
            b, fn, size, seed,
            [&](llvm::Type* type, llvm::Value* index, llvm::Value* group_seed) {
              auto* key = b.CreateAlignedLoad(
                  type, b.CreateInBoundsGEP(i64, input, index), llvm::Align(8));
              auto* hash = EmitGroupMix64(
                  b, b.CreateXor(group_seed, EmitGroupMix64(b, key)));
              b.CreateAlignedStore(hash,
                                   b.CreateInBoundsGEP(i64, output, index),
                                   llvm::Align(8));
            });
        auto jit = OptimizeAndCompileModule(std::move(module),
                                            std::move(context), "group-hash");
        if (jit == nullptr) {
          return nullptr;
        }
        const auto compiled = jit->Lookup<HashFn>(kSymbol);
        if (compiled == nullptr) {
          return nullptr;
        }
        return std::make_shared<Entry>(
            Entry{.jit = std::move(jit), .hash = compiled});
      },
      [](const EntryPtr& p) { return p->jit ? p->jit->ChargedBytes() : 0; });
  if (!entry_ptr) {
    return std::nullopt;
  }
  return JitGroupHash(entry_ptr->hash, std::move(entry_ptr));
#endif
}

TINYLAMB_JIT_CALL_BOUNDARY
void JitGroupHash::Hash(const int64_t* keys, uint64_t* hashes, size_t size,
                        uint64_t seed) const noexcept {
  hash_(keys, hashes, size, seed);
}

// Lean: SimdGroupHash (decimal_pair_little_endian, civil_component,
// fixed_component_load_fits).
std::optional<JitDatePartHash> JitDatePartHash::Compile(unsigned offset) {
#ifndef TINYLAMB_HAS_LLVM
  (void)offset;
  return std::nullopt;
#else
  if (std::endian::native != std::endian::little ||
      (offset != 11 && offset != 14) ||
      jit_detail::g_disable_date_part_hash_env.Get()) {
    return std::nullopt;
  }
  struct Entry {
    std::shared_ptr<const jit_detail::CompiledModuleHandle> jit;
    HashFn hash{nullptr};
  };
  using EntryPtr = std::shared_ptr<const Entry>;
  using Cache = jit_detail::SingleflightJitCache<unsigned, EntryPtr>;
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const cache = new Cache(4, size_t{1} << 20);
  auto entry_ptr = cache->GetOrCompile(
      offset,
      [&]() -> EntryPtr {
        InitializeLlvm();
        auto context = std::make_unique<llvm::LLVMContext>();
        auto module =
            std::make_unique<llvm::Module>("tinylamb.date_part_hash", *context);
        llvm::IRBuilder<> b(*context);
        auto* i32 = b.getInt32Ty();
        auto* i64 = b.getInt64Ty();
        auto* ptr = b.getPtrTy();
        constexpr std::string_view kSymbol = "tinylamb_date_part_hash";
        auto* fn = llvm::Function::Create(
            llvm::FunctionType::get(b.getVoidTy(),
                                    {ptr, ptr, ptr, ptr, ptr, i64, i64}, false),
            llvm::Function::ExternalLinkage, kSymbol, *module);
        for (unsigned i = 0; i < 5; ++i) {
          fn->addParamAttr(i, llvm::Attribute::NoAlias);
        }
        auto* keys = fn->getArg(0);
        auto* bytes = fn->getArg(1);
        auto* starts = fn->getArg(2);
        auto* parts = fn->getArg(3);
        auto* hashes = fn->getArg(4);
        auto* i32_vector = llvm::FixedVectorType::get(i32, kGroupHashLanes);
        EmitGroupHashLoop(
            b, fn, fn->getArg(5), fn->getArg(6),
            [&](llvm::Type* type, llvm::Value* index, llvm::Value* seed) {
              const bool vector = type->isVectorTy();
              llvm::Type* index_type =
                  vector ? static_cast<llvm::Type*>(i32_vector) : i32;
              auto* start = b.CreateAlignedLoad(
                  index_type, b.CreateInBoundsGEP(i32, starts, index),
                  llvm::Align(4));
              auto* location = b.CreateAdd(b.CreateZExt(start, type),
                                           GroupHashConstant(type, offset));
              auto* address =
                  b.CreateInBoundsGEP(b.getInt8Ty(), bytes, location);
              llvm::Value* packed =
                  vector ? static_cast<llvm::Value*>(b.CreateMaskedGather(
                               index_type, address, llvm::Align(1)))
                         : b.CreateAlignedLoad(i32, address, llvm::Align(1));
              const auto digit = [&](unsigned shift) {
                return b.CreateSub(
                    b.CreateAnd(b.CreateLShr(packed, GroupHashConstant(
                                                         index_type, shift)),
                                GroupHashConstant(index_type, 255)),
                    GroupHashConstant(index_type, '0'));
              };
              auto* part = b.CreateZExt(
                  b.CreateAdd(
                      b.CreateMul(digit(0), GroupHashConstant(index_type, 10)),
                      digit(8)),
                  type);
              auto* key = b.CreateAlignedLoad(
                  type, b.CreateInBoundsGEP(i64, keys, index), llvm::Align(8));
              auto* first =
                  EmitGroupMix64(b, b.CreateXor(seed, EmitGroupMix64(b, key)));
              auto* second = EmitGroupMix64(
                  b, b.CreateXor(
                         first, b.CreateAdd(EmitGroupMix64(b, part),
                                            GroupHashConstant(
                                                type, 0x9e3779b97f4a7c15ULL))));
              b.CreateAlignedStore(part, b.CreateInBoundsGEP(i64, parts, index),
                                   llvm::Align(8));
              b.CreateAlignedStore(second,
                                   b.CreateInBoundsGEP(i64, hashes, index),
                                   llvm::Align(8));
            });
        auto jit = OptimizeAndCompileModule(
            std::move(module), std::move(context), "date-part-hash");
        if (jit == nullptr) {
          return nullptr;
        }
        const auto compiled = jit->Lookup<HashFn>(kSymbol);
        if (compiled == nullptr) {
          return nullptr;
        }
        return std::make_shared<Entry>(
            Entry{.jit = std::move(jit), .hash = compiled});
      },
      [](const EntryPtr& p) { return p->jit ? p->jit->ChargedBytes() : 0; });
  if (!entry_ptr) {
    return std::nullopt;
  }
  return JitDatePartHash(entry_ptr->hash, std::move(entry_ptr));
#endif
}

TINYLAMB_JIT_CALL_BOUNDARY
void JitDatePartHash::Hash(const int64_t* keys, const char* bytes,
                           const uint32_t* starts, int64_t* date_parts,
                           uint64_t* hashes, size_t size,
                           uint64_t seed) const noexcept {
  hash_(keys, bytes, starts, date_parts, hashes, size, seed);
}

namespace {
constexpr std::array<uint64_t, 4> kFingerprintMultipliers{
    0x9e3779b97f4a7c15ULL, 0xe7037ed1a0b428dbULL, 0x8ebc6af09c88c6e3ULL,
    0x589965cc75374cc3ULL};
}  // namespace

uint64_t JitStringFingerprint::Scalar(std::string_view value,
                                      uint64_t seed) noexcept {
  const size_t length = value.size();
  const size_t extent = length >= 4 ? length - 4 : 0;
  const auto word = [&](size_t offset) {
    uint32_t result = 0;
    for (size_t i = 0; i < std::min<size_t>(4, length); ++i) {
      result |= static_cast<uint32_t>(static_cast<uint8_t>(value[offset + i]))
                << (8 * i);
    }
    return result;
  };
  uint64_t x = seed ^ (length * kFingerprintMultipliers[0]) ^
               (word(0) * kFingerprintMultipliers[1]) ^
               (word(extent / 2) * kFingerprintMultipliers[2]) ^
               (word(extent) * kFingerprintMultipliers[3]);
  return SplitMix64(x);
}

// Lean: SimdGroupHash (sample_window_fits, short_sample_mask,
// fingerprint_congr).
std::optional<JitStringFingerprint> JitStringFingerprint::Compile() {
#ifndef TINYLAMB_HAS_LLVM
  return std::nullopt;
#else
  if (std::endian::native != std::endian::little ||
      jit_detail::g_disable_string_fingerprint_env.Get()) {
    return std::nullopt;
  }
  struct Entry {
    std::shared_ptr<const jit_detail::CompiledModuleHandle> jit;
    HashFn hash{nullptr};
  };
  using EntryPtr = std::shared_ptr<const Entry>;
  using Cache = jit_detail::SingleflightJitCache<uint8_t, EntryPtr>;
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const cache = new Cache(4, size_t{1} << 20);
  auto entry_ptr = cache->GetOrCompile(
      uint8_t{0},
      []() -> EntryPtr {
        InitializeLlvm();
        auto context = std::make_unique<llvm::LLVMContext>();
        auto module = std::make_unique<llvm::Module>(
            "tinylamb.string_fingerprint", *context);
        llvm::IRBuilder<> b(*context);
        auto* i32 = b.getInt32Ty();
        auto* i64 = b.getInt64Ty();
        auto* ptr = b.getPtrTy();
        constexpr std::string_view kSymbol = "tinylamb_string_fingerprint";
        auto* fn = llvm::Function::Create(
            llvm::FunctionType::get(b.getVoidTy(),
                                    {ptr, i64, ptr, ptr, ptr, i64, i64}, false),
            llvm::Function::ExternalLinkage, kSymbol, *module);
        fn->addParamAttr(4, llvm::Attribute::NoAlias);
        auto* data = fn->getArg(0);
        auto* byte_count = fn->getArg(1);
        auto* starts = fn->getArg(2);
        auto* ends = fn->getArg(3);
        auto* output = fn->getArg(4);
        auto* i32_vector = llvm::FixedVectorType::get(i32, kGroupHashLanes);
        EmitGroupHashLoop(
            b, fn, fn->getArg(5), fn->getArg(6),
            [&](llvm::Type* type, llvm::Value* index, llvm::Value* seed) {
              const bool vector = type->isVectorTy();
              llvm::Type* words =
                  vector ? static_cast<llvm::Type*>(i32_vector) : i32;
              const auto c = [&](uint64_t value) {
                return GroupHashConstant(type, value);
              };
              const auto c32 = [&](uint32_t value) {
                return GroupHashConstant(words, value);
              };
              const auto offset = [&](llvm::Value* base) {
                return b.CreateZExt(
                    b.CreateAlignedLoad(words,
                                        b.CreateInBoundsGEP(i32, base, index),
                                        llvm::Align(4)),
                    type);
              };
              auto* start = offset(starts);
              auto* end = offset(ends);
              auto* size =
                  vector ? b.CreateVectorSplat(kGroupHashLanes, byte_count)
                         : byte_count;
              auto* valid = b.CreateAnd(b.CreateICmpULE(start, end),
                                        b.CreateICmpULE(end, size));
              start = b.CreateSelect(valid, start, c(0));
              end = b.CreateSelect(valid, end, c(0));
              auto* length = b.CreateSub(end, start);
              auto* long_value = b.CreateICmpUGE(length, c(4));
              auto* extent =
                  b.CreateSelect(long_value, b.CreateSub(length, c(4)), c(0));
              auto* last_safe = b.CreateSub(size, c(4));
              auto* first_position = b.CreateSelect(
                  b.CreateICmpULE(start, last_safe), start, last_safe);
              const auto load = [&](llvm::Value* position) -> llvm::Value* {
                auto* address =
                    b.CreateInBoundsGEP(b.getInt8Ty(), data, position);
                if (vector) {
                  return b.CreateMaskedGather(words, address, llvm::Align(1));
                }
                return b.CreateAlignedLoad(i32, address, llvm::Align(1));
              };
              auto* short_shift = b.CreateMul(
                  b.CreateAnd(b.CreateSub(start, first_position), c(3)), c(8));
              auto* mask_shift = b.CreateMul(
                  b.CreateAnd(b.CreateSub(c(4), length), c(3)), c(8));
              mask_shift = b.CreateSelect(long_value, c(0), mask_shift);
              auto* first =
                  b.CreateAnd(b.CreateLShr(load(first_position),
                                           b.CreateTrunc(short_shift, words)),
                              b.CreateLShr(c32(UINT32_MAX),
                                           b.CreateTrunc(mask_shift, words)));
              first =
                  b.CreateSelect(b.CreateICmpEQ(length, c(0)), c32(0), first);
              auto* middle = b.CreateSelect(
                  long_value,
                  load(b.CreateSelect(
                      long_value,
                      b.CreateAdd(start, b.CreateLShr(extent, c(1))),
                      first_position)),
                  first);
              auto* last = b.CreateSelect(
                  long_value,
                  load(b.CreateSelect(long_value, b.CreateSub(end, c(4)),
                                      first_position)),
                  first);
              auto* x = b.CreateXor(
                  seed, b.CreateMul(length, c(kFingerprintMultipliers[0])));
              const std::array samples{first, middle, last};
              for (size_t j = 0; j < samples.size(); ++j) {
                x = b.CreateXor(x,
                                b.CreateMul(b.CreateZExt(samples[j], type),
                                            c(kFingerprintMultipliers[j + 1])));
              }
              b.CreateAlignedStore(EmitGroupMix64(b, x),
                                   b.CreateInBoundsGEP(i64, output, index),
                                   llvm::Align(8));
            });
        auto jit = OptimizeAndCompileModule(
            std::move(module), std::move(context), "string-fingerprint");
        if (jit == nullptr) {
          return nullptr;
        }
        const auto compiled = jit->Lookup<HashFn>(kSymbol);
        if (compiled == nullptr) {
          return nullptr;
        }
        return std::make_shared<Entry>(
            Entry{.jit = std::move(jit), .hash = compiled});
      },
      [](const EntryPtr& p) { return p->jit ? p->jit->ChargedBytes() : 0; });
  if (!entry_ptr) {
    return std::nullopt;
  }
  return JitStringFingerprint(entry_ptr->hash, std::move(entry_ptr));
#endif
}

TINYLAMB_JIT_CALL_BOUNDARY
void JitStringFingerprint::Hash(const char* bytes, size_t byte_count,
                                const uint32_t* starts, const uint32_t* ends,
                                uint64_t* hashes, size_t size,
                                uint64_t seed) const noexcept {
  if (byte_count >= 4) {
    hash_(bytes, byte_count, starts, ends, hashes, size, seed);
    return;
  }
  for (size_t i = 0; i < size; ++i) {
    const size_t begin = starts[i], end = ends[i];
    hashes[i] = Scalar(begin < end && end <= byte_count
                           ? std::string_view(bytes + begin, end - begin)
                           : std::string_view{},
                       seed);
  }
}

std::optional<JitBytesKernels> JitBytesKernels::CompileEqualsConst() {
#ifndef TINYLAMB_HAS_LLVM
  return std::nullopt;
#else
  struct Entry {
    std::shared_ptr<const jit_detail::CompiledModuleHandle> jit;
    FilterEqFn fn{nullptr};
  };
  using EntryPtr = std::shared_ptr<const Entry>;
  using Cache = jit_detail::SingleflightJitCache<uint8_t, EntryPtr>;
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const cache = new Cache(4, size_t{1} << 20);
  auto entry_ptr = cache->GetOrCompile(
      uint8_t{0},
      []() -> EntryPtr {
        InitializeLlvm();
        auto context = std::make_unique<llvm::LLVMContext>();
        auto module =
            std::make_unique<llvm::Module>("tinylamb.bytes_eq", *context);
        llvm::IRBuilder<> b(*context);
        llvm::Type* i64 = b.getInt64Ty();
        llvm::Type* i32 = b.getInt32Ty();
        llvm::Type* i8 = b.getInt8Ty();
        llvm::Type* ptr = b.getPtrTy();
        constexpr std::string_view kSymbol = "tinylamb_bytes_filter_eq";
        auto* fn = llvm::Function::Create(
            llvm::FunctionType::get(
                b.getVoidTy(), {ptr, i64, ptr, ptr, ptr, ptr, i64, i64, ptr},
                false),
            llvm::Function::ExternalLinkage, kSymbol, *module);
        for (unsigned idx : {0U, 2U, 3U, 4U, 5U}) {
          fn->addParamAttr(idx, llvm::Attribute::ReadOnly);
        }
        fn->addParamAttr(8, llvm::Attribute::NoAlias);
        auto* bytes = fn->getArg(0);
        auto* byte_count = fn->getArg(1);
        auto* starts = fn->getArg(2);
        auto* ends = fn->getArg(3);
        auto* nulls = fn->getArg(4);
        auto* needle = fn->getArg(5);
        auto* needle_len = fn->getArg(6);
        auto* count = fn->getArg(7);
        auto* out_keep = fn->getArg(8);

        auto* entry = llvm::BasicBlock::Create(*context, "entry", fn);
        auto* loop = llvm::BasicBlock::Create(*context, "loop", fn);
        auto* check_span = llvm::BasicBlock::Create(*context, "check_span", fn);
        auto* cmp_init = llvm::BasicBlock::Create(*context, "cmp_init", fn);
        auto* cmp_loop = llvm::BasicBlock::Create(*context, "cmp_loop", fn);
        auto* cmp_step = llvm::BasicBlock::Create(*context, "cmp_step", fn);
        auto* store_res = llvm::BasicBlock::Create(*context, "store_res", fn);
        auto* exit = llvm::BasicBlock::Create(*context, "exit", fn);

        b.SetInsertPoint(entry);
        auto* has_nulls = b.CreateICmpNE(
            nulls,
            llvm::ConstantPointerNull::get(llvm::cast<llvm::PointerType>(ptr)));
        b.CreateCondBr(b.CreateICmpEQ(count, b.getInt64(0)), exit, loop);

        b.SetInsertPoint(loop);
        auto* idx = b.CreatePHI(i64, 2, "i");
        idx->addIncoming(b.getInt64(0), entry);
        llvm::BasicBlock* null_false_bb = check_span;
        auto* null_check_bb =
            llvm::BasicBlock::Create(*context, "null_check", fn);
        b.CreateCondBr(has_nulls, null_check_bb, check_span);

        b.SetInsertPoint(null_check_bb);
        auto* null_byte = b.CreateLoad(i8, b.CreateInBoundsGEP(i8, nulls, idx));
        b.CreateCondBr(b.CreateICmpNE(null_byte, b.getInt8(0)), store_res,
                       null_false_bb);

        b.SetInsertPoint(check_span);
        auto* st = b.CreateZExt(
            b.CreateLoad(i32, b.CreateInBoundsGEP(i32, starts, idx)), i64);
        auto* en = b.CreateZExt(
            b.CreateLoad(i32, b.CreateInBoundsGEP(i32, ends, idx)), i64);
        auto* span_ok = b.CreateAnd(b.CreateICmpULE(st, en),
                                    b.CreateICmpULE(en, byte_count));
        auto* len = b.CreateSub(en, st);
        auto* len_ok = b.CreateAnd(span_ok, b.CreateICmpEQ(len, needle_len));
        b.CreateCondBr(len_ok, cmp_init, store_res);

        b.SetInsertPoint(cmp_init);
        b.CreateCondBr(b.CreateICmpEQ(needle_len, b.getInt64(0)), store_res,
                       cmp_loop);

        b.SetInsertPoint(cmp_loop);
        auto* k = b.CreatePHI(i64, 2, "k");
        k->addIncoming(b.getInt64(0), cmp_init);
        auto* lhs_b = b.CreateLoad(
            i8, b.CreateInBoundsGEP(i8, bytes, b.CreateAdd(st, k)));
        auto* rhs_b = b.CreateLoad(i8, b.CreateInBoundsGEP(i8, needle, k));
        b.CreateCondBr(b.CreateICmpEQ(lhs_b, rhs_b), cmp_step, store_res);

        b.SetInsertPoint(cmp_step);
        auto* next_k = b.CreateAdd(k, b.getInt64(1));
        k->addIncoming(next_k, cmp_step);
        b.CreateCondBr(b.CreateICmpULT(next_k, needle_len), cmp_loop,
                       store_res);

        b.SetInsertPoint(store_res);
        auto* keep_phi = b.CreatePHI(i8, 5, "keep");
        keep_phi->addIncoming(b.getInt8(0), null_check_bb);
        keep_phi->addIncoming(b.getInt8(0), check_span);
        keep_phi->addIncoming(b.getInt8(1), cmp_init);
        keep_phi->addIncoming(b.getInt8(0), cmp_loop);
        keep_phi->addIncoming(b.getInt8(1), cmp_step);
        b.CreateStore(keep_phi, b.CreateInBoundsGEP(i8, out_keep, idx));
        auto* next_i = b.CreateAdd(idx, b.getInt64(1));
        idx->addIncoming(next_i, store_res);
        b.CreateCondBr(b.CreateICmpULT(next_i, count), loop, exit);

        b.SetInsertPoint(exit);
        b.CreateRetVoid();

        auto jit = OptimizeAndCompileModule(std::move(module),
                                            std::move(context), "bytes-eq");
        if (jit == nullptr) {
          return nullptr;
        }
        auto compiled = jit->Lookup<FilterEqFn>(kSymbol);
        if (compiled == nullptr) {
          return nullptr;
        }
        return std::make_shared<Entry>(
            Entry{.jit = std::move(jit), .fn = compiled});
      },
      [](const EntryPtr& p) { return p->jit ? p->jit->ChargedBytes() : 0; });
  if (!entry_ptr) {
    return std::nullopt;
  }
  return JitBytesKernels(entry_ptr->fn, nullptr, std::move(entry_ptr));
#endif
}

std::optional<JitBytesKernels> JitBytesKernels::CompileByteLength() {
#ifndef TINYLAMB_HAS_LLVM
  return std::nullopt;
#else
  struct Entry {
    std::shared_ptr<const jit_detail::CompiledModuleHandle> jit;
    ByteLenFn fn{nullptr};
  };
  using EntryPtr = std::shared_ptr<const Entry>;
  using Cache = jit_detail::SingleflightJitCache<uint8_t, EntryPtr>;
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const cache = new Cache(4, size_t{1} << 20);
  auto entry_ptr = cache->GetOrCompile(
      uint8_t{0},
      []() -> EntryPtr {
        InitializeLlvm();
        auto context = std::make_unique<llvm::LLVMContext>();
        auto module =
            std::make_unique<llvm::Module>("tinylamb.bytes_len", *context);
        llvm::IRBuilder<> b(*context);
        llvm::Type* i64 = b.getInt64Ty();
        llvm::Type* i32 = b.getInt32Ty();
        llvm::Type* i8 = b.getInt8Ty();
        llvm::Type* ptr = b.getPtrTy();
        constexpr std::string_view kSymbol = "tinylamb_bytes_length";
        auto* fn = llvm::Function::Create(
            llvm::FunctionType::get(b.getVoidTy(),
                                    {i64, ptr, ptr, ptr, i64, ptr, ptr}, false),
            llvm::Function::ExternalLinkage, kSymbol, *module);
        for (unsigned idx : {1U, 2U, 3U}) {
          fn->addParamAttr(idx, llvm::Attribute::ReadOnly);
        }
        fn->addParamAttr(5, llvm::Attribute::NoAlias);
        fn->addParamAttr(6, llvm::Attribute::NoAlias);
        auto* byte_count = fn->getArg(0);
        auto* starts = fn->getArg(1);
        auto* ends = fn->getArg(2);
        auto* nulls = fn->getArg(3);
        auto* count = fn->getArg(4);
        auto* out_lengths = fn->getArg(5);
        auto* out_nulls = fn->getArg(6);

        auto* entry = llvm::BasicBlock::Create(*context, "entry", fn);
        auto* loop_nonnull =
            llvm::BasicBlock::Create(*context, "loop_nonnull", fn);
        auto* loop_nullable =
            llvm::BasicBlock::Create(*context, "loop_nullable", fn);
        auto* exit = llvm::BasicBlock::Create(*context, "exit", fn);

        b.SetInsertPoint(entry);
        auto* empty = b.CreateICmpEQ(count, b.getInt64(0));
        auto* has_nulls = b.CreateICmpNE(
            nulls,
            llvm::ConstantPointerNull::get(llvm::cast<llvm::PointerType>(ptr)));
        auto* dispatch = llvm::BasicBlock::Create(*context, "dispatch", fn);
        b.CreateCondBr(empty, exit, dispatch);

        b.SetInsertPoint(dispatch);
        b.CreateCondBr(has_nulls, loop_nullable, loop_nonnull);

        const auto emit_step = [&](llvm::BasicBlock* bb, bool nullable) {
          b.SetInsertPoint(bb);
          auto* idx = b.CreatePHI(i64, 2, "i");
          idx->addIncoming(b.getInt64(0), dispatch);
          auto* st = b.CreateZExt(
              b.CreateLoad(i32, b.CreateInBoundsGEP(i32, starts, idx)), i64);
          auto* en = b.CreateZExt(
              b.CreateLoad(i32, b.CreateInBoundsGEP(i32, ends, idx)), i64);
          auto* span_ok = b.CreateAnd(b.CreateICmpULE(st, en),
                                      b.CreateICmpULE(en, byte_count));
          llvm::Value* is_null = b.getFalse();
          if (nullable) {
            is_null = b.CreateICmpNE(
                b.CreateLoad(i8, b.CreateInBoundsGEP(i8, nulls, idx)),
                b.getInt8(0));
          }
          auto* ok = b.CreateAnd(b.CreateNot(is_null), span_ok);
          auto* len = b.CreateSelect(ok, b.CreateSub(en, st), b.getInt64(0));
          b.CreateStore(len, b.CreateInBoundsGEP(i64, out_lengths, idx));
          b.CreateStore(b.CreateZExt(is_null, i8),
                        b.CreateInBoundsGEP(i8, out_nulls, idx));
          auto* next_i = b.CreateAdd(idx, b.getInt64(1));
          idx->addIncoming(next_i, bb);
          b.CreateCondBr(b.CreateICmpULT(next_i, count), bb, exit);
        };
        emit_step(loop_nonnull, false);
        emit_step(loop_nullable, true);

        b.SetInsertPoint(exit);
        b.CreateRetVoid();

        auto jit = OptimizeAndCompileModule(std::move(module),
                                            std::move(context), "bytes-len");
        if (jit == nullptr) {
          return nullptr;
        }
        auto compiled = jit->Lookup<ByteLenFn>(kSymbol);
        if (compiled == nullptr) {
          return nullptr;
        }
        return std::make_shared<Entry>(
            Entry{.jit = std::move(jit), .fn = compiled});
      },
      [](const EntryPtr& p) { return p->jit ? p->jit->ChargedBytes() : 0; });
  if (!entry_ptr) {
    return std::nullopt;
  }
  return JitBytesKernels(nullptr, entry_ptr->fn, std::move(entry_ptr));
#endif
}

TINYLAMB_JIT_CALL_BOUNDARY
void JitBytesKernels::FilterEquals(const char* bytes, size_t byte_count,
                                   const uint32_t* starts, const uint32_t* ends,
                                   const uint8_t* nulls, const char* needle,
                                   size_t needle_len, size_t count,
                                   uint8_t* out_keep) const noexcept {
  CHECK_MSG(filter_eq_ != nullptr, "not a bytes filter kernel");
  filter_eq_(bytes, static_cast<uint64_t>(byte_count), starts, ends, nulls,
             needle, static_cast<uint64_t>(needle_len),
             static_cast<uint64_t>(count), out_keep);
}

TINYLAMB_JIT_CALL_BOUNDARY
void JitBytesKernels::ComputeByteLength(size_t byte_count,
                                        const uint32_t* starts,
                                        const uint32_t* ends,
                                        const uint8_t* nulls, size_t count,
                                        int64_t* out_lengths,
                                        uint8_t* out_nulls) const noexcept {
  CHECK_MSG(byte_len_ != nullptr, "not a bytes length kernel");
  byte_len_(static_cast<uint64_t>(byte_count), starts, ends, nulls,
            static_cast<uint64_t>(count), out_lengths, out_nulls);
}

TINYLAMB_JIT_CALL_BOUNDARY
void JitInt64Kernels::Filter(const int64_t* input, uint8_t* output,
                             size_t count, int64_t constant) const {
  if (impl_ == nullptr || impl_->filter == nullptr) {
    CHECK_MSG(false, "not a filter kernel");
  }
  impl_->filter(input, output, static_cast<uint64_t>(count), constant);
}
TINYLAMB_JIT_CALL_BOUNDARY
void JitInt64Kernels::Project(const int64_t* input, int64_t* output,
                              size_t count, int64_t multiplier,
                              int64_t addend) const {
  if (impl_ == nullptr || impl_->projection == nullptr) {
    CHECK_MSG(false, "not a projection kernel");
  }
  impl_->projection(input, output, static_cast<uint64_t>(count), multiplier,
                    addend);
}
TINYLAMB_JIT_CALL_BOUNDARY
int64_t JitInt64Kernels::Sum(const int64_t* input, size_t count) const {
  if (impl_ == nullptr || impl_->sum == nullptr) {
    CHECK_MSG(false, "not a sum kernel");
  }
  return impl_->sum(input, static_cast<uint64_t>(count));
}
TINYLAMB_JIT_CALL_BOUNDARY
int64_t JitInt64Kernels::MaskedSum(const int64_t* input, const uint8_t* nulls,
                                   size_t count) const {
  if (impl_ == nullptr || impl_->masked_sum == nullptr) {
    CHECK_MSG(false, "not a masked sum kernel");
  }
  return impl_->masked_sum(input, nulls, static_cast<uint64_t>(count));
}
TINYLAMB_JIT_CALL_BOUNDARY
int64_t JitInt64Kernels::FilterProjectSum(const int64_t* filter,
                                          const int64_t* input, size_t count,
                                          int64_t constant, int64_t multiplier,
                                          int64_t addend, int64_t initial,
                                          uint64_t* selected) const {
  CHECK_MSG(impl_ && impl_->filter_project_sum, "not a fused sum kernel");
  return impl_->filter_project_sum(filter, input, count, constant, multiplier,
                                   addend, initial, selected);
}
TINYLAMB_JIT_CALL_BOUNDARY
size_t JitInt64Kernels::FilterHashProbe(const int64_t* filter,
                                        const int64_t* keys, size_t count,
                                        int64_t constant, const size_t* heads,
                                        const int64_t* slot_keys,
                                        size_t slot_mask, uint64_t* cursor,
                                        size_t* row, size_t* accepted) const {
  CHECK_MSG(impl_ && impl_->filter_hash_probe, "not a fused hash probe kernel");
  return impl_->filter_hash_probe(filter, keys, count, constant, heads,
                                  slot_keys, slot_mask, cursor, row, accepted);
}
TINYLAMB_JIT_CALL_BOUNDARY
void JitInt64Kernels::ProjectChecked(const int64_t* input, int64_t* output,
                                     size_t count, int64_t multiplier,
                                     int64_t addend, bool* multiply_overflowed,
                                     bool* add_overflowed) const {
  if (impl_ == nullptr || impl_->projection_checked == nullptr) {
    CHECK_MSG(false, "not a checked projection kernel");
  }
  uint8_t mul_of = 0;
  uint8_t add_of = 0;
  impl_->projection_checked(input, output, static_cast<uint64_t>(count),
                            multiplier, addend, &mul_of, &add_of);
  if (multiply_overflowed != nullptr) {
    *multiply_overflowed = mul_of != 0;
  }
  if (add_overflowed != nullptr) {
    *add_overflowed = add_of != 0;
  }
}
TINYLAMB_JIT_CALL_BOUNDARY
int64_t JitInt64Kernels::SumChecked(const int64_t* input, size_t count,
                                    bool* overflowed) const {
  if (impl_ == nullptr || impl_->sum_checked == nullptr) {
    CHECK_MSG(false, "not a checked sum kernel");
  }
  uint8_t of = 0;
  const int64_t total =
      impl_->sum_checked(input, static_cast<uint64_t>(count), &of);
  if (overflowed != nullptr) {
    *overflowed = of != 0;
  }
  return total;
}

double JitInt64Kernels::CompileMilliseconds() const {
  return impl_ ? impl_->compile_ms : 0.0;
}

// ============================================================================
// Proof-backed General Branchless Bytecode JIT (`JitBranchlessProgram`)
// ============================================================================

namespace {

constexpr size_t kMaxJitReferencedColumns = 32;
constexpr size_t kZeroNullSliceRows = 4096;
alignas(64) constexpr std::array<uint8_t, kZeroNullSliceRows> kZeroNullSlice{};
constexpr int64_t kDummyDictZero = 0;

alignas(64) std::atomic<size_t> g_fast_compose_stencil_hits{0};
alignas(64) std::atomic<size_t> g_fast_compose_stencil_misses{0};

struct ValidatedProgram {
  static constexpr size_t kUnreached = std::numeric_limits<size_t>::max();

  std::vector<BytecodeInstruction> instructions;
  std::vector<Value> constants;
  std::vector<Int64RangeSpec> int64_ranges;
  std::vector<ReciprocalDivModSpec> reciprocals;
  std::vector<uint16_t> referenced_columns;
  std::vector<JitColumnEncodingSpec> column_encodings;
  std::vector<uint16_t> inst_dense_col;
  std::vector<size_t> depths;
  bool has_fallible_ops{false};
  bool use_const_pool{false};
  std::vector<uint32_t> inst_const_slot;
  std::vector<int64_t> bound_consts;
  std::string cache_key;
};

// Static Bytecode DAG & Stack-Depth Verifier.
// Enforces `ValidStackDepths` and `stepInst_forward`, required by the
// `if_conversion_sound_and_complete` theorem in
// `lean/TinylambOpt/BranchlessJitCodegen.lean`.
[[maybe_unused]] std::optional<ValidatedProgram> ValidateForBranchlessJit(
    const BytecodeProgram& program, const Schema& schema,
    std::span<const JitColumnEncodingSpec> schema_encodings) {
  if (program.ResultType() != ValueType::kInt64 ||
      program.Instructions().empty()) {
    return std::nullopt;
  }
  if (!schema_encodings.empty() &&
      schema_encodings.size() != schema.ColumnCount()) {
    return std::nullopt;
  }
  ValidatedProgram out;
  out.instructions = program.Instructions();
  out.constants = program.Constants();
  out.int64_ranges = program.Int64Ranges();
  out.reciprocals = program.Reciprocals();
  const size_t n = out.instructions.size();
  out.inst_dense_col.assign(n, 0);
  out.use_const_pool = JitBranchlessProgram::IsFastComposeEnabled();
  out.inst_const_slot.assign(n, 0);

  std::unordered_map<uint16_t, uint16_t> col_to_dense;
  for (size_t pc = 0; pc < n; ++pc) {
    const BytecodeInstruction& inst = out.instructions[pc];
    switch (inst.opcode) {
      case BytecodeOp::kLoadColumn: {
        if (inst.operand >= schema.ColumnCount()) {
          return std::nullopt;
        }
        const Column& col = schema.GetColumn(inst.operand);
        if (col.Type() != ValueType::kInt64 || col.IsUnsigned()) {
          return std::nullopt;
        }
        auto [it, inserted] = col_to_dense.try_emplace(
            inst.operand, static_cast<uint16_t>(out.referenced_columns.size()));
        if (inserted) {
          if (out.referenced_columns.size() >= kMaxJitReferencedColumns) {
            return std::nullopt;
          }
          out.referenced_columns.push_back(inst.operand);
        }
        out.inst_dense_col[pc] = it->second;
        break;
      }
      case BytecodeOp::kLoadConstant: {
        if (inst.operand >= out.constants.size()) {
          return std::nullopt;
        }
        const Value& c = out.constants[inst.operand];
        if (!c.IsNull() && (c.type != ValueType::kInt64 || c.IsUnsigned())) {
          return std::nullopt;
        }
        break;
      }
      case BytecodeOp::kBinaryInt64:
        switch (inst.binary) {
          case BinaryOperation::kAdd:
          case BinaryOperation::kSubtract:
          case BinaryOperation::kMultiply:
          case BinaryOperation::kModulo:
          case BinaryOperation::kEquals:
          case BinaryOperation::kNotEquals:
          case BinaryOperation::kLessThan:
          case BinaryOperation::kLessThanEquals:
          case BinaryOperation::kGreaterThan:
          case BinaryOperation::kGreaterThanEquals:
          case BinaryOperation::kIsDistinctFrom:
          case BinaryOperation::kIsNotDistinctFrom:
          case BinaryOperation::kAnd:
          case BinaryOperation::kOr:
          case BinaryOperation::kXor:
            out.has_fallible_ops = true;
            break;
          default:
            return std::nullopt;
        }
        break;
      case BytecodeOp::kUnaryInt64:
        switch (inst.unary) {
          case UnaryOperation::kMinus:
            out.has_fallible_ops = true;
            break;
          case UnaryOperation::kIsNull:
          case UnaryOperation::kIsNotNull:
          case UnaryOperation::kIsTrue:
          case UnaryOperation::kIsNotTrue:
          case UnaryOperation::kIsFalse:
          case UnaryOperation::kIsNotFalse:
          case UnaryOperation::kNot:
          case UnaryOperation::kBitwiseNot:
            break;
          default:
            return std::nullopt;
        }
        break;
      case BytecodeOp::kAbs:
        out.has_fallible_ops = true;
        break;
      case BytecodeOp::kInt64InRange: {
        if (inst.operand >= out.int64_ranges.size()) {
          return std::nullopt;
        }
        const Int64RangeSpec& rspec = out.int64_ranges[inst.operand];
        if (rspec.expected_type != ValueType::kInt64 || rspec.lo > rspec.hi) {
          return std::nullopt;
        }
        break;
      }
      case BytecodeOp::kDivInt64Const:
      case BytecodeOp::kModInt64Const: {
        if (inst.operand >= out.reciprocals.size()) {
          return std::nullopt;
        }
        const ReciprocalDivModSpec& rspec = out.reciprocals[inst.operand];
        if (rspec.abs_d < 2 || rspec.divisor == 0 || rspec.divisor == 1 ||
            rspec.divisor == -1) {
          return std::nullopt;
        }
        break;
      }
      case BytecodeOp::kPop:
      case BytecodeOp::kDup:
        break;
      case BytecodeOp::kJump:
      case BytecodeOp::kJumpIfFalse:
      case BytecodeOp::kJumpIfTrue:
      case BytecodeOp::kJumpIfNotNull: {
        if ((inst.opcode == BytecodeOp::kJumpIfFalse ||
             inst.opcode == BytecodeOp::kJumpIfTrue) &&
            inst.operand != 0) {
          out.has_fallible_ops = true;
        }
        if (inst.jump_target < 1) {
          return std::nullopt;
        }
        const size_t target = pc + static_cast<size_t>(inst.jump_target);
        if (target > n) {
          return std::nullopt;
        }
        break;
      }
      default:
        return std::nullopt;
    }
  }

  // Forward abstract stack-depth check (`ValidStackDepths` in Lean).
  out.depths.assign(n + 1, ValidatedProgram::kUnreached);
  out.depths[0] = 0;
  auto propagate = [&](size_t target, size_t depth) -> bool {
    if (target > n) {
      return false;
    }
    if (out.depths[target] == ValidatedProgram::kUnreached) {
      out.depths[target] = depth;
      return true;
    }
    return out.depths[target] == depth;
  };

  for (size_t pc = 0; pc < n; ++pc) {
    const size_t d = out.depths[pc];
    if (d == ValidatedProgram::kUnreached) {
      continue;
    }
    const BytecodeInstruction& inst = out.instructions[pc];
    switch (inst.opcode) {
      case BytecodeOp::kLoadColumn:
      case BytecodeOp::kLoadConstant:
        if (!propagate(pc + 1, d + 1)) {
          return std::nullopt;
        }
        break;
      case BytecodeOp::kBinaryInt64:
        if (d < 2 || !propagate(pc + 1, d - 1)) {
          return std::nullopt;
        }
        break;
      case BytecodeOp::kUnaryInt64:
      case BytecodeOp::kAbs:
      case BytecodeOp::kInt64InRange:
      case BytecodeOp::kDivInt64Const:
      case BytecodeOp::kModInt64Const:
        if (d < 1 || !propagate(pc + 1, d)) {
          return std::nullopt;
        }
        break;
      case BytecodeOp::kPop:
        if (d <= inst.operand || !propagate(pc + 1, d - 1)) {
          return std::nullopt;
        }
        break;
      case BytecodeOp::kDup:
        if (d <= inst.operand || !propagate(pc + 1, d + 1)) {
          return std::nullopt;
        }
        break;
      case BytecodeOp::kJump: {
        const size_t target = pc + static_cast<size_t>(inst.jump_target);
        if (!propagate(target, d)) {
          return std::nullopt;
        }
        break;
      }
      case BytecodeOp::kJumpIfFalse:
      case BytecodeOp::kJumpIfTrue:
      case BytecodeOp::kJumpIfNotNull: {
        if (d < 1) {
          return std::nullopt;
        }
        const size_t target = pc + static_cast<size_t>(inst.jump_target);
        if (!propagate(target, d) || !propagate(pc + 1, d)) {
          return std::nullopt;
        }
        break;
      }
      default:
        return std::nullopt;
    }
  }
  if (out.depths[n] != 1) {
    return std::nullopt;
  }

  out.column_encodings.reserve(out.referenced_columns.size());
  for (uint16_t col_idx : out.referenced_columns) {
    JitColumnEncodingSpec spec{};
    if (!schema_encodings.empty()) {
      spec = schema_encodings[col_idx];
    }
    switch (spec.encoding) {
      case JitColumnEncoding::kFlat:
      case JitColumnEncoding::kConstant:
        spec.bit_width = 64;
        break;
      case JitColumnEncoding::kForBitPack:
      case JitColumnEncoding::kDictInt64:
        if (spec.bit_width > 64) {
          return std::nullopt;
        }
        break;
      default:
        return std::nullopt;
    }
    out.column_encodings.push_back(spec);
  }

  // Build deterministic minimal specialization cache key over reachable,
  // dense-column-normalized bytecode + literal constants + column encodings
  // so identical shapes across tables/queries share one compiled LLJIT module
  // while distinct encoding specs never collide.
  // Lean proof:
  //   lean/TinylambOpt/ResearchProofs/JitFrontiers/SpecializationCache/
  //     (Goal_BoundComparison_UnusedScale, Goal_NullPolicy_DeadLiteral,
  //      Goal_BoundComparison_CompileOnce, Goal_BoundComparison_Substitute)
  std::string key;
  key.reserve((n * 12) + (out.column_encodings.size() * 8) + 48);
  key.append(out.use_const_pool ? "fc=1;cols=" : "fc=0;cols=");
  key.append(std::to_string(out.referenced_columns.size()));
  key.append(";enc=");
  for (size_t u = 0; u < out.column_encodings.size(); ++u) {
    if (u > 0) {
      key.push_back(',');
    }
    const JitColumnEncodingSpec& es = out.column_encodings[u];
    key.append(std::to_string(static_cast<uint32_t>(es.encoding)));
    key.push_back(':');
    key.append(std::to_string(static_cast<uint32_t>(es.bit_width)));
    key.push_back(':');
    key.push_back(es.has_nulls ? '1' : '0');
  }
  key.push_back(';');
  for (size_t pc = 0; pc < n; ++pc) {
    if (out.depths[pc] == ValidatedProgram::kUnreached) {
      continue;
    }
    const BytecodeInstruction& inst = out.instructions[pc];
    key.append(std::to_string(pc));
    key.push_back('@');
    key.append(std::to_string(static_cast<uint32_t>(inst.opcode)));
    key.push_back(':');
    if (inst.opcode == BytecodeOp::kLoadColumn) {
      key.append(std::to_string(out.inst_dense_col[pc]));
    } else if (inst.opcode == BytecodeOp::kLoadConstant) {
      const Value& c = out.constants[inst.operand];
      if (c.IsNull()) {
        key.append("N");
      } else if (out.use_const_pool) {
        const auto slot = static_cast<uint32_t>(out.bound_consts.size());
        out.inst_const_slot[pc] = slot;
        out.bound_consts.push_back(c.value.int_value);
        key.push_back('P');
        key.append(std::to_string(slot));
      } else {
        key.push_back('I');
        key.append(std::to_string(c.value.int_value));
      }
    } else if (inst.opcode == BytecodeOp::kInt64InRange) {
      const Int64RangeSpec& rspec = out.int64_ranges[inst.operand];
      key.push_back('R');
      if (out.use_const_pool) {
        const auto slot = static_cast<uint32_t>(out.bound_consts.size());
        out.inst_const_slot[pc] = slot;
        out.bound_consts.push_back(rspec.lo);
        out.bound_consts.push_back(static_cast<int64_t>(
            static_cast<uint64_t>(rspec.hi) - static_cast<uint64_t>(rspec.lo)));
        key.push_back('P');
        key.append(std::to_string(slot));
      } else {
        key.append(std::to_string(rspec.lo));
        key.push_back(',');
        key.append(std::to_string(rspec.hi));
      }
    } else if (inst.opcode == BytecodeOp::kDivInt64Const ||
               inst.opcode == BytecodeOp::kModInt64Const) {
      const ReciprocalDivModSpec& rspec = out.reciprocals[inst.operand];
      key.push_back(inst.opcode == BytecodeOp::kDivInt64Const ? 'D' : 'M');
      if (out.use_const_pool) {
        const auto slot = static_cast<uint32_t>(out.bound_consts.size());
        out.inst_const_slot[pc] = slot;
        out.bound_consts.push_back(static_cast<int64_t>(rspec.recip));
        out.bound_consts.push_back(static_cast<int64_t>(rspec.abs_d));
        out.bound_consts.push_back(rspec.divisor < 0 ? 1 : 0);
        key.push_back('P');
        key.append(std::to_string(slot));
      } else {
        key.append(std::to_string(rspec.divisor));
      }
    } else if (inst.opcode == BytecodeOp::kBinaryInt64) {
      key.append(std::to_string(static_cast<uint32_t>(inst.binary)));
    } else if (inst.opcode == BytecodeOp::kUnaryInt64) {
      key.append(std::to_string(static_cast<uint32_t>(inst.unary)));
    } else if (inst.opcode == BytecodeOp::kJump ||
               inst.opcode == BytecodeOp::kJumpIfNotNull) {
      key.append(std::to_string(inst.jump_target));
    } else if (inst.opcode == BytecodeOp::kJumpIfFalse ||
               inst.opcode == BytecodeOp::kJumpIfTrue) {
      key.append(std::to_string(inst.jump_target));
      key.push_back(',');
      key.append(std::to_string(inst.operand));
    } else if (inst.opcode == BytecodeOp::kPop ||
               inst.opcode == BytecodeOp::kDup) {
      key.append(std::to_string(inst.operand));
    }
    key.push_back(';');
  }
  out.cache_key = std::move(key);
  return out;
}

// Interval abstract domain for ZoneMap-guided overflow-check elimination.
// Lean proofs: lean/TinylambOpt/BranchlessJitCodegen.lean
//   (`zonemap_interval_mul_4corners_sound`,
//    `zonemap_interval_add_sub_abs_neg_sound`)
struct AbstractSlot {
  bool may_be_nonnull{false};
  bool may_be_null{true};
  int64_t lo{0};
  int64_t hi{0};
};

struct AbstractEdge {
  size_t target{0};
  bool may_be_active{false};
  std::vector<AbstractSlot> stk;
};

AbstractSlot MergeAbstractSlot(const AbstractSlot& a, const AbstractSlot& b) {
  if (!a.may_be_nonnull && !b.may_be_nonnull) {
    return {.may_be_nonnull = false, .may_be_null = true, .lo = 0, .hi = 0};
  }
  if (!a.may_be_nonnull) {
    return {.may_be_nonnull = true,
            .may_be_null = a.may_be_null || b.may_be_null,
            .lo = b.lo,
            .hi = b.hi};
  }
  if (!b.may_be_nonnull) {
    return {.may_be_nonnull = true,
            .may_be_null = a.may_be_null || b.may_be_null,
            .lo = a.lo,
            .hi = a.hi};
  }
  return {.may_be_nonnull = true,
          .may_be_null = a.may_be_null || b.may_be_null,
          .lo = std::min(a.lo, b.lo),
          .hi = std::max(a.hi, b.hi)};
}

bool FitsI64(platform::Int128 v) noexcept {
  return v >= static_cast<platform::Int128>(
                  std::numeric_limits<int64_t>::min()) &&
         v <=
             static_cast<platform::Int128>(std::numeric_limits<int64_t>::max());
}

}  // namespace

struct JitBranchlessProgram::Impl {
  struct CompiledColDesc {
    const void* data_ptr{nullptr};
    const uint8_t* nulls_ptr{nullptr};
    const int64_t* dict_ptr{nullptr};
    int64_t base_or_dict_size{0};
  };
  static_assert(sizeof(CompiledColDesc) == 32);
  static_assert(offsetof(CompiledColDesc, data_ptr) == 0);
  static_assert(offsetof(CompiledColDesc, nulls_ptr) == 8);
  static_assert(offsetof(CompiledColDesc, dict_ptr) == 16);
  static_assert(offsetof(CompiledColDesc, base_or_dict_size) == 24);

  using EvalFn = void (*)(const CompiledColDesc* cols, uint64_t count,
                          const int64_t* const_pool, int64_t* out_values,
                          uint8_t* out_nulls, uint8_t* out_any_null,
                          uint8_t* out_any_err);
  using FilterFn = void (*)(const CompiledColDesc* cols, uint64_t count,
                            const int64_t* const_pool, uint8_t* out_keep,
                            uint8_t* out_any_err);

  static constexpr size_t VariantIndex(bool nullable_cols, bool filter_only,
                                       bool checked,
                                       bool has_fallible_ops) noexcept {
    const size_t unchecked_bit = (!checked && has_fallible_ops) ? 4U : 0U;
    return (nullable_cols ? 1U : 0U) | (filter_only ? 2U : 0U) | unchecked_bit;
  }

  ValidatedProgram spec;
  std::array<std::atomic<void*>, 8> variant_fns_{};
#ifdef TINYLAMB_HAS_LLVM
  std::array<std::shared_ptr<const jit_detail::CompiledModuleHandle>, 8>
      variant_handles_;
  alignas(64) std::array<std::mutex, 8> variant_mu_;
#endif
  std::atomic<uint64_t> compile_ns_{0};
  std::atomic<size_t> compiled_variants_{0};
  std::atomic<size_t> charged_bytes_{4096};

  [[nodiscard]] void* EnsureVariant(bool nullable_cols, bool filter_only,
                                    bool checked);
};

#ifdef TINYLAMB_HAS_LLVM
namespace {

using BranchlessImplPtr = std::shared_ptr<JitBranchlessProgram::Impl>;
// Live programs retain their own shared ownership after cache eviction.
constexpr size_t kMaxBranchlessCacheEntries = 256;
using BranchlessCache =
    jit_detail::SingleflightJitCache<std::string, BranchlessImplPtr>;
// NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
BranchlessCache& branchless_program_cache =
    *new BranchlessCache(kMaxBranchlessCacheEntries, size_t{16} << 20);

struct SsaLane {
  llvm::Value* bits{nullptr};     // i64
  llvm::Value* is_null{nullptr};  // i1
};

struct SsaCutEdge {
  size_t target{0};
  llvm::Value* cond{nullptr};  // i1
  std::vector<SsaLane> stk;    // bottom-to-top (back() is stack top)
};

// Unpacks an unsigned `bit_width`-bit LSB-first code at row `index` from
// `packed_ptr` without ever reading past `total_bytes =
// ceil(count*bit_width/8)`.
llvm::Value* EmitBitUnpackCode(llvm::Module* module, llvm::IRBuilder<>& builder,
                               llvm::Value* packed_ptr, llvm::Value* index,
                               llvm::Value* total_bytes,
                               llvm::Value* last_valid_byte,
                               uint8_t bit_width) {
  llvm::Type* i64 = builder.getInt64Ty();
  llvm::Type* i32 = builder.getInt32Ty();
  llvm::Type* i16 = builder.getInt16Ty();
  llvm::Type* i8 = builder.getInt8Ty();

  if (bit_width == 0) {
    return builder.getInt64(0);
  }
  if (bit_width == 8) {
    llvm::Value* b =
        builder.CreateLoad(i8, builder.CreateGEP(i8, packed_ptr, index));
    return builder.CreateZExt(b, i64);
  }
  if (bit_width == 16) {
    auto* ld =
        builder.CreateLoad(i16, builder.CreateGEP(i16, packed_ptr, index));
    ld->setAlignment(llvm::Align(1));
    return builder.CreateZExt(ld, i64);
  }
  if (bit_width == 32) {
    auto* ld =
        builder.CreateLoad(i32, builder.CreateGEP(i32, packed_ptr, index));
    ld->setAlignment(llvm::Align(1));
    return builder.CreateZExt(ld, i64);
  }
  if (bit_width == 64) {
    auto* ld =
        builder.CreateLoad(i64, builder.CreateGEP(i64, packed_ptr, index));
    ld->setAlignment(llvm::Align(1));
    return ld;
  }

  // Arbitrary 1..63 bit LSB-first bit-packed stream.
  llvm::Value* bit_pos = builder.CreateMul(index, builder.getInt64(bit_width));
  llvm::Value* byte_pos = builder.CreateLShr(bit_pos, builder.getInt64(3));
  llvm::Value* bit_off = builder.CreateAnd(bit_pos, builder.getInt64(7));

  const unsigned max_span = (static_cast<unsigned>(bit_width) + 14U) / 8U;
  const unsigned lo_bytes = std::min(max_span, 8U);
  llvm::Value* lo64 = nullptr;
  for (unsigned b = 0; b < lo_bytes; ++b) {
    llvm::Value* addr =
        b == 0 ? byte_pos : builder.CreateAdd(byte_pos, builder.getInt64(b));
    llvm::Value* safe_addr =
        b == 0 ? byte_pos
               : builder.CreateSelect(builder.CreateICmpULT(addr, total_bytes),
                                      addr, last_valid_byte);
    llvm::Value* bv = builder.CreateZExt(
        builder.CreateLoad(i8, builder.CreateGEP(i8, packed_ptr, safe_addr)),
        i64);
    if (b == 0) {
      lo64 = bv;
    } else {
      lo64 = builder.CreateOr(
          lo64, builder.CreateShl(bv, builder.getInt64(uint64_t{b} * 8)));
    }
  }

  llvm::Value* shifted = nullptr;
  if (max_span <= 8U) {
    shifted = builder.CreateLShr(lo64, bit_off);
  } else {
    llvm::Value* addr8 = builder.CreateAdd(byte_pos, builder.getInt64(8));
    llvm::Value* safe_addr8 = builder.CreateSelect(
        builder.CreateICmpULT(addr8, total_bytes), addr8, last_valid_byte);
    llvm::Value* hi8 = builder.CreateZExt(
        builder.CreateLoad(i8, builder.CreateGEP(i8, packed_ptr, safe_addr8)),
        i64);
    llvm::Function* fshr = IntrinsicDecl(module, llvm::Intrinsic::fshr, {i64});
    shifted = builder.CreateCall(fshr, {hi8, lo64, bit_off});
  }
  const uint64_t mask = (uint64_t{1} << bit_width) - 1ULL;
  return builder.CreateAnd(shifted, builder.getInt64(mask));
}

// Loads/decodes one column `u` at `index` in-register according to `es`,
// ORing any `kDictInt64` out-of-bounds error into `*row_err_io`.
SsaLane EmitLoadCompressedColumn(llvm::Module* module,
                                 llvm::IRBuilder<>& builder,
                                 const JitColumnEncodingSpec& es,
                                 llvm::Value* data_ptr, llvm::Value* dict_ptr,
                                 llvm::Value* scalar, llvm::Value* null_ptr,
                                 llvm::Value* total_bytes,
                                 llvm::Value* last_valid_byte,
                                 llvm::Value* index, llvm::Value** row_err_io) {
  llvm::Type* i64 = builder.getInt64Ty();
  llvm::Type* i8 = builder.getInt8Ty();
  llvm::Value* is_n = builder.getFalse();
  if (null_ptr != nullptr) {
    llvm::Value* nb =
        builder.CreateLoad(i8, builder.CreateGEP(i8, null_ptr, index));
    is_n = builder.CreateICmpNE(nb, builder.getInt8(0));
  }
  llvm::Value* v = nullptr;
  switch (es.encoding) {
    case JitColumnEncoding::kFlat:
      v = builder.CreateLoad(i64, builder.CreateGEP(i64, data_ptr, index));
      break;
    case JitColumnEncoding::kConstant:
      v = scalar;
      break;
    case JitColumnEncoding::kForBitPack: {
      llvm::Value* code =
          EmitBitUnpackCode(module, builder, data_ptr, index, total_bytes,
                            last_valid_byte, es.bit_width);
      v = es.bit_width == 0 ? scalar : builder.CreateAdd(scalar, code);
      break;
    }
    case JitColumnEncoding::kDictInt64: {
      llvm::Value* code =
          EmitBitUnpackCode(module, builder, data_ptr, index, total_bytes,
                            last_valid_byte, es.bit_width);
      llvm::Value* in_bounds = builder.CreateICmpULT(code, scalar);
      llvm::Value* oob = builder.CreateAnd(builder.CreateNot(is_n),
                                           builder.CreateNot(in_bounds));
      *row_err_io = builder.CreateOr(*row_err_io, oob);
      llvm::Value* safe_code =
          builder.CreateSelect(in_bounds, code, builder.getInt64(0));
      v = builder.CreateLoad(i64, builder.CreateGEP(i64, dict_ptr, safe_code));
      break;
    }
  }
  return {.bits = v, .is_null = is_n};
}

llvm::Value* EmitBranchlessInRange(
    llvm::IRBuilder<>& builder, const ValidatedProgram& spec, size_t pc,
    std::span<llvm::Value* const> preloaded_consts, llvm::Value* child_bits) {
  llvm::Type* i64 = builder.getInt64Ty();
  llvm::Value* ulo_val = nullptr;
  llvm::Value* uwidth_val = nullptr;
  if (spec.use_const_pool && !preloaded_consts.empty()) {
    const uint32_t slot = spec.inst_const_slot[pc];
    ulo_val = preloaded_consts[slot];
    uwidth_val = preloaded_consts[slot + 1];
  } else {
    const Int64RangeSpec& rspec =
        spec.int64_ranges[spec.instructions[pc].operand];
    const auto ulo = static_cast<uint64_t>(rspec.lo);
    const uint64_t uwidth = static_cast<uint64_t>(rspec.hi) - ulo;
    ulo_val = builder.getInt64(ulo);
    uwidth_val = builder.getInt64(uwidth);
  }
  llvm::Value* diff = builder.CreateSub(child_bits, ulo_val);
  llvm::Value* in_range = builder.CreateICmpULE(diff, uwidth_val);
  return builder.CreateZExt(in_range, i64);
}

llvm::Value* EmitBranchlessConstDivMod(
    llvm::IRBuilder<>& builder, const ValidatedProgram& spec, size_t pc,
    std::span<llvm::Value* const> preloaded_consts, llvm::Value* i64_zero,
    llvm::Value* child_bits) {
  llvm::Type* i64 = builder.getInt64Ty();
  llvm::Type* i128 = builder.getInt128Ty();
  const BytecodeInstruction& inst = spec.instructions[pc];
  llvm::Value* recip128 = nullptr;
  llvm::Value* abs_d64 = nullptr;
  llvm::Value* abs_d128 = nullptr;
  llvm::Value* div_neg_i1 = nullptr;
  if (spec.use_const_pool && !preloaded_consts.empty()) {
    const uint32_t slot = spec.inst_const_slot[pc];
    recip128 = builder.CreateZExt(preloaded_consts[slot], i128);
    abs_d64 = preloaded_consts[slot + 1];
    abs_d128 = builder.CreateZExt(abs_d64, i128);
    div_neg_i1 = builder.CreateICmpNE(preloaded_consts[slot + 2], i64_zero);
  } else {
    const ReciprocalDivModSpec& rspec = spec.reciprocals[inst.operand];
    recip128 = llvm::ConstantInt::get(i128, rspec.recip);
    abs_d64 = builder.getInt64(rspec.abs_d);
    abs_d128 = llvm::ConstantInt::get(i128, rspec.abs_d);
    div_neg_i1 = builder.getInt1(rspec.divisor < 0);
  }
  llvm::Value* x_neg = builder.CreateICmpSLT(child_bits, i64_zero);
  llvm::Value* neg_x = builder.CreateSub(i64_zero, child_bits);
  llvm::Value* ax = builder.CreateSelect(x_neg, neg_x, child_bits);
  llvm::Value* ax128 = builder.CreateZExt(ax, i128);
  llvm::Value* prod = builder.CreateMul(ax128, recip128);
  llvm::Value* q_est = builder.CreateTrunc(builder.CreateLShr(prod, 64), i64);
  llvm::Value* over = builder.CreateICmpUGT(
      builder.CreateMul(builder.CreateZExt(q_est, i128), abs_d128), ax128);
  llvm::Value* q = builder.CreateSub(q_est, builder.CreateZExt(over, i64));
  if (inst.opcode == BytecodeOp::kDivInt64Const) {
    llvm::Value* res_neg = builder.CreateXor(x_neg, div_neg_i1);
    llvm::Value* neg_q = builder.CreateSub(i64_zero, q);
    return builder.CreateSelect(res_neg, neg_q, q);
  }
  llvm::Value* qd = builder.CreateMul(q, abs_d64);
  llvm::Value* rem = builder.CreateSub(ax, qd);
  llvm::Value* neg_r = builder.CreateSub(i64_zero, rem);
  return builder.CreateSelect(x_neg, neg_r, rem);
}

// Lowers a `ValidatedProgram` into straight-line branchless SSA over
// `loaded_cols` (indexed by `spec.inst_dense_col[pc]`), returning
// `{final_lane, expr_err}`.
std::optional<std::pair<SsaLane, llvm::Value*>> EmitValidatedBytecodeExpr(
    llvm::IRBuilder<>& builder, const ValidatedProgram& spec,
    std::span<const SsaLane> loaded_cols, bool checked_arith,
    llvm::Function* sadd, llvm::Function* ssub, llvm::Function* smul) {
  llvm::Type* i64 = builder.getInt64Ty();
  llvm::Value* row_err = builder.getFalse();
  const size_t num_insts = spec.instructions.size();

  // Lean proof:
  //   lean/TinylambOpt/ResearchProofs/JitFrontiers/DemandSSA_All.lean
  //     (IdenticalArms.Projection, IdenticalArms.ReuseBudget)
  auto select_stack = [&](llvm::Value* cond, const std::vector<SsaLane>& on_t,
                          const std::vector<SsaLane>& on_f) {
    const size_t depth = on_t.size() > on_f.size() ? on_t.size() : on_f.size();
    const SsaLane missing{.bits = builder.getInt64(0),
                          .is_null = builder.getTrue()};
    std::vector<SsaLane> merged(depth);
    for (size_t s = 0; s < depth; ++s) {
      const SsaLane& t = s < on_t.size() ? on_t[s] : missing;
      const SsaLane& f = s < on_f.size() ? on_f[s] : missing;
      llvm::Value* bits = (t.bits == f.bits)
                              ? t.bits
                              : builder.CreateSelect(cond, t.bits, f.bits);
      llvm::Value* is_null =
          (t.is_null == f.is_null)
              ? t.is_null
              : builder.CreateSelect(cond, t.is_null, f.is_null);
      merged[s] = {.bits = bits, .is_null = is_null};
    }
    return merged;
  };

  auto merge_incoming =
      [&](size_t pc, size_t default_depth, std::vector<SsaCutEdge>* edges,
          llvm::Value** out_active, std::vector<SsaLane>* out_stk) {
        llvm::Value* acc_act = builder.getFalse();
        std::vector<SsaLane> acc_stk(
            default_depth,
            SsaLane{.bits = builder.getInt64(0), .is_null = builder.getTrue()});
        bool first_hit = true;
        std::vector<SsaCutEdge> rem;
        rem.reserve(edges->size());
        for (size_t idx = edges->size(); idx-- > 0;) {
          SsaCutEdge& e = (*edges)[idx];
          if (e.target == pc) {
            if (e.cond == builder.getFalse()) {
              continue;
            }
            if (first_hit) {
              acc_act = e.cond;
              acc_stk = std::move(e.stk);
              first_hit = false;
            } else {
              acc_act = builder.CreateOr(e.cond, acc_act);
              acc_stk = select_stack(e.cond, e.stk, acc_stk);
            }
          } else {
            rem.push_back(std::move(e));
          }
        }
        std::reverse(rem.begin(), rem.end());
        *edges = std::move(rem);
        *out_active = acc_act;
        *out_stk = std::move(acc_stk);
      };

  std::vector<SsaCutEdge> cut_edges;
  cut_edges.reserve(num_insts);
  cut_edges.push_back(
      SsaCutEdge{.target = 0, .cond = builder.getTrue(), .stk = {}});

  const llvm::Value* const i64_zero = builder.getInt64(0);
  const llvm::Value* const i64_one = builder.getInt64(1);
  const llvm::Value* const i64_neg_one = builder.getInt64(-1);
  const llvm::Value* const i64_min =
      builder.getInt64(std::numeric_limits<int64_t>::min());

  for (size_t pc = 0; pc < num_insts; ++pc) {
    const size_t depth = spec.depths[pc];
    if (depth == ValidatedProgram::kUnreached) {
      continue;
    }
    llvm::Value* active = nullptr;
    std::vector<SsaLane> stk;
    merge_incoming(pc, depth, &cut_edges, &active, &stk);
    if (stk.size() != depth) {
      return std::nullopt;
    }

    const BytecodeInstruction& inst = spec.instructions[pc];
    llvm::Value* local_err = builder.getFalse();

    switch (inst.opcode) {
      case BytecodeOp::kLoadColumn: {
        stk.push_back(loaded_cols[spec.inst_dense_col[pc]]);
        cut_edges.push_back(
            {.target = pc + 1, .cond = active, .stk = std::move(stk)});
        break;
      }
      case BytecodeOp::kLoadConstant: {
        const Value& c = spec.constants[inst.operand];
        if (c.IsNull()) {
          stk.push_back(
              {.bits = builder.getInt64(0), .is_null = builder.getTrue()});
        } else {
          stk.push_back({.bits = builder.getInt64(c.value.int_value),
                         .is_null = builder.getFalse()});
        }
        cut_edges.push_back(
            {.target = pc + 1, .cond = active, .stk = std::move(stk)});
        break;
      }
      case BytecodeOp::kPop: {
        stk.erase(stk.end() - 1 - static_cast<std::ptrdiff_t>(inst.operand));
        cut_edges.push_back(
            {.target = pc + 1, .cond = active, .stk = std::move(stk)});
        break;
      }
      case BytecodeOp::kDup: {
        stk.push_back(stk[stk.size() - 1 - inst.operand]);
        cut_edges.push_back(
            {.target = pc + 1, .cond = active, .stk = std::move(stk)});
        break;
      }
      case BytecodeOp::kJump: {
        const size_t target = pc + static_cast<size_t>(inst.jump_target);
        cut_edges.push_back(
            {.target = target, .cond = active, .stk = std::move(stk)});
        break;
      }
      case BytecodeOp::kJumpIfFalse:
      case BytecodeOp::kJumpIfTrue: {
        const SsaLane& top = stk.back();
        llvm::Value* truthy =
            builder.CreateICmpNE(top.bits, const_cast<llvm::Value*>(i64_zero));
        llvm::Value* not_null = builder.CreateNot(top.is_null);
        if (inst.operand != 0) {
          llvm::Value* is_bool = builder.CreateICmpULE(
              top.bits, const_cast<llvm::Value*>(i64_one));
          llvm::Value* non_bool =
              builder.CreateAnd(not_null, builder.CreateNot(is_bool));
          row_err =
              builder.CreateOr(row_err, builder.CreateAnd(active, non_bool));
        }
        llvm::Value* decides =
            inst.opcode == BytecodeOp::kJumpIfFalse
                ? builder.CreateAnd(not_null, builder.CreateNot(truthy))
                : builder.CreateAnd(not_null, truthy);
        std::vector<SsaLane> taken_stk = stk;
        taken_stk.back() = {.bits = inst.opcode == BytecodeOp::kJumpIfTrue
                                        ? const_cast<llvm::Value*>(i64_one)
                                        : const_cast<llvm::Value*>(i64_zero),
                            .is_null = builder.getFalse()};
        const size_t target = pc + static_cast<size_t>(inst.jump_target);
        cut_edges.push_back({.target = target,
                             .cond = builder.CreateAnd(active, decides),
                             .stk = std::move(taken_stk)});
        cut_edges.push_back(
            {.target = pc + 1,
             .cond = builder.CreateAnd(active, builder.CreateNot(decides)),
             .stk = std::move(stk)});
        break;
      }
      case BytecodeOp::kJumpIfNotNull: {
        const SsaLane& top = stk.back();
        llvm::Value* decides = builder.CreateNot(top.is_null);
        std::vector<SsaLane> taken_stk = stk;
        const size_t target = pc + static_cast<size_t>(inst.jump_target);
        cut_edges.push_back({.target = target,
                             .cond = builder.CreateAnd(active, decides),
                             .stk = std::move(taken_stk)});
        cut_edges.push_back(
            {.target = pc + 1,
             .cond = builder.CreateAnd(active, builder.CreateNot(decides)),
             .stk = std::move(stk)});
        break;
      }
      case BytecodeOp::kAbs: {
        SsaLane child = stk.back();
        llvm::Value* mask = builder.CreateAShr(child.bits, 63);
        llvm::Value* abs_val =
            builder.CreateXor(builder.CreateAdd(child.bits, mask), mask);
        if (checked_arith) {
          llvm::Value* is_min = builder.CreateICmpEQ(
              child.bits, const_cast<llvm::Value*>(i64_min));
          local_err =
              builder.CreateAnd(builder.CreateNot(child.is_null), is_min);
        }
        stk.back() = {.bits = abs_val, .is_null = child.is_null};
        row_err =
            builder.CreateOr(row_err, builder.CreateAnd(active, local_err));
        cut_edges.push_back(
            {.target = pc + 1, .cond = active, .stk = std::move(stk)});
        break;
      }
      case BytecodeOp::kUnaryInt64: {
        SsaLane child = stk.back();
        SsaLane out_lane{};
        llvm::Value* truthy = builder.CreateICmpNE(
            child.bits, const_cast<llvm::Value*>(i64_zero));
        const bool bool_test = inst.unary == UnaryOperation::kIsTrue ||
                               inst.unary == UnaryOperation::kIsNotTrue ||
                               inst.unary == UnaryOperation::kIsFalse ||
                               inst.unary == UnaryOperation::kIsNotFalse ||
                               inst.unary == UnaryOperation::kNot;
        llvm::Value* is_bool = builder.CreateICmpULE(
            child.bits, const_cast<llvm::Value*>(i64_one));
        llvm::Value* bool_truthy = builder.CreateAnd(truthy, is_bool);
        if (bool_test) {
          local_err = builder.CreateAnd(builder.CreateNot(child.is_null),
                                        builder.CreateNot(is_bool));
        }
        switch (inst.unary) {
          case UnaryOperation::kIsNull:
            out_lane = {.bits = builder.CreateZExt(child.is_null, i64),
                        .is_null = builder.getFalse()};
            break;
          case UnaryOperation::kIsNotNull:
            out_lane = {.bits = builder.CreateZExt(
                            builder.CreateNot(child.is_null), i64),
                        .is_null = builder.getFalse()};
            break;
          case UnaryOperation::kIsTrue:
            out_lane = {.bits = builder.CreateZExt(
                            builder.CreateAnd(builder.CreateNot(child.is_null),
                                              bool_truthy),
                            i64),
                        .is_null = builder.getFalse()};
            break;
          case UnaryOperation::kIsNotTrue:
            out_lane = {.bits = builder.CreateZExt(
                            builder.CreateOr(child.is_null,
                                             builder.CreateNot(bool_truthy)),
                            i64),
                        .is_null = builder.getFalse()};
            break;
          case UnaryOperation::kIsFalse:
            out_lane = {.bits = builder.CreateZExt(
                            builder.CreateAnd(builder.CreateNot(child.is_null),
                                              builder.CreateNot(bool_truthy)),
                            i64),
                        .is_null = builder.getFalse()};
            break;
          case UnaryOperation::kIsNotFalse:
            out_lane = {.bits = builder.CreateZExt(
                            builder.CreateOr(child.is_null, bool_truthy), i64),
                        .is_null = builder.getFalse()};
            break;
          case UnaryOperation::kNot:
            out_lane = {
                .bits = builder.CreateZExt(builder.CreateNot(bool_truthy), i64),
                .is_null = child.is_null};
            break;
          case UnaryOperation::kBitwiseNot:
            out_lane = {.bits = builder.CreateNot(child.bits),
                        .is_null = child.is_null};
            break;
          case UnaryOperation::kMinus:
            if (checked_arith) {
              auto* pair = builder.CreateCall(
                  ssub, {const_cast<llvm::Value*>(i64_zero), child.bits});
              out_lane = {.bits = builder.CreateExtractValue(pair, 0),
                          .is_null = child.is_null};
              local_err =
                  builder.CreateAnd(builder.CreateNot(child.is_null),
                                    builder.CreateExtractValue(pair, 1));
            } else {
              out_lane = {.bits = builder.CreateNeg(child.bits),
                          .is_null = child.is_null};
            }
            break;
        }
        stk.back() = out_lane;
        row_err =
            builder.CreateOr(row_err, builder.CreateAnd(active, local_err));
        cut_edges.push_back(
            {.target = pc + 1, .cond = active, .stk = std::move(stk)});
        break;
      }
      case BytecodeOp::kBinaryInt64: {
        SsaLane right = stk.back();
        stk.pop_back();
        SsaLane left = stk.back();
        stk.pop_back();
        SsaLane res{};
        llvm::Value* either_null =
            builder.CreateOr(left.is_null, right.is_null);
        llvm::Value* neither_null = builder.CreateNot(either_null);

        switch (inst.binary) {
          case BinaryOperation::kAnd: {
            llvm::Value* l_is_bool = builder.CreateICmpULE(
                left.bits, const_cast<llvm::Value*>(i64_one));
            llvm::Value* r_is_bool = builder.CreateICmpULE(
                right.bits, const_cast<llvm::Value*>(i64_one));
            llvm::Value* non_bool = builder.CreateOr(
                builder.CreateAnd(builder.CreateNot(left.is_null),
                                  builder.CreateNot(l_is_bool)),
                builder.CreateAnd(builder.CreateNot(right.is_null),
                                  builder.CreateNot(r_is_bool)));
            row_err =
                builder.CreateOr(row_err, builder.CreateAnd(active, non_bool));
            llvm::Value* l_nz = builder.CreateICmpNE(
                left.bits, const_cast<llvm::Value*>(i64_zero));
            llvm::Value* r_nz = builder.CreateICmpNE(
                right.bits, const_cast<llvm::Value*>(i64_zero));
            if (left.is_null == builder.getFalse() &&
                right.is_null == builder.getFalse()) {
              res = {.bits =
                         builder.CreateZExt(builder.CreateAnd(l_nz, r_nz), i64),
                     .is_null = builder.getFalse()};
            } else {
              llvm::Value* lt =
                  builder.CreateAnd(builder.CreateNot(left.is_null), l_nz);
              llvm::Value* rt =
                  builder.CreateAnd(builder.CreateNot(right.is_null), r_nz);
              llvm::Value* r_null_or_t = builder.CreateOr(right.is_null, r_nz);
              llvm::Value* res_null =
                  builder.CreateOr(builder.CreateAnd(left.is_null, r_null_or_t),
                                   builder.CreateAnd(lt, right.is_null));
              res = {.bits = builder.CreateZExt(builder.CreateAnd(lt, rt), i64),
                     .is_null = res_null};
            }
            break;
          }
          case BinaryOperation::kOr: {
            llvm::Value* l_is_bool = builder.CreateICmpULE(
                left.bits, const_cast<llvm::Value*>(i64_one));
            llvm::Value* r_is_bool = builder.CreateICmpULE(
                right.bits, const_cast<llvm::Value*>(i64_one));
            llvm::Value* non_bool = builder.CreateOr(
                builder.CreateAnd(builder.CreateNot(left.is_null),
                                  builder.CreateNot(l_is_bool)),
                builder.CreateAnd(builder.CreateNot(right.is_null),
                                  builder.CreateNot(r_is_bool)));
            row_err =
                builder.CreateOr(row_err, builder.CreateAnd(active, non_bool));
            llvm::Value* l_nz = builder.CreateICmpNE(
                left.bits, const_cast<llvm::Value*>(i64_zero));
            llvm::Value* r_nz = builder.CreateICmpNE(
                right.bits, const_cast<llvm::Value*>(i64_zero));
            if (left.is_null == builder.getFalse() &&
                right.is_null == builder.getFalse()) {
              res = {
                  .bits = builder.CreateZExt(builder.CreateOr(l_nz, r_nz), i64),
                  .is_null = builder.getFalse()};
            } else {
              llvm::Value* lt =
                  builder.CreateAnd(builder.CreateNot(left.is_null), l_nz);
              llvm::Value* rt =
                  builder.CreateAnd(builder.CreateNot(right.is_null), r_nz);
              llvm::Value* res_true = builder.CreateOr(lt, rt);
              res = {.bits = builder.CreateZExt(res_true, i64),
                     .is_null = builder.CreateAnd(builder.CreateNot(res_true),
                                                  either_null)};
            }
            break;
          }
          case BinaryOperation::kXor: {
            llvm::Value* l_is_bool = builder.CreateICmpULE(
                left.bits, const_cast<llvm::Value*>(i64_one));
            llvm::Value* r_is_bool = builder.CreateICmpULE(
                right.bits, const_cast<llvm::Value*>(i64_one));
            llvm::Value* non_bool = builder.CreateOr(
                builder.CreateAnd(builder.CreateNot(left.is_null),
                                  builder.CreateNot(l_is_bool)),
                builder.CreateAnd(builder.CreateNot(right.is_null),
                                  builder.CreateNot(r_is_bool)));
            row_err =
                builder.CreateOr(row_err, builder.CreateAnd(active, non_bool));
            llvm::Value* lt = builder.CreateICmpNE(
                left.bits, const_cast<llvm::Value*>(i64_zero));
            llvm::Value* rt = builder.CreateICmpNE(
                right.bits, const_cast<llvm::Value*>(i64_zero));
            res = {.bits = builder.CreateZExt(builder.CreateXor(lt, rt), i64),
                   .is_null = either_null};
            break;
          }
          case BinaryOperation::kIsDistinctFrom:
          case BinaryOperation::kIsNotDistinctFrom: {
            llvm::Value* both_null =
                builder.CreateAnd(left.is_null, right.is_null);
            llvm::Value* eq_vals = builder.CreateICmpEQ(left.bits, right.bits);
            llvm::Value* not_distinct = builder.CreateOr(
                both_null, builder.CreateAnd(neither_null, eq_vals));
            llvm::Value* flag =
                inst.binary == BinaryOperation::kIsNotDistinctFrom
                    ? not_distinct
                    : builder.CreateNot(not_distinct);
            res = {.bits = builder.CreateZExt(flag, i64),
                   .is_null = builder.getFalse()};
            break;
          }
          case BinaryOperation::kEquals:
          case BinaryOperation::kNotEquals:
          case BinaryOperation::kLessThan:
          case BinaryOperation::kLessThanEquals:
          case BinaryOperation::kGreaterThan:
          case BinaryOperation::kGreaterThanEquals: {
            llvm::Value* cmp =
                Comparison(builder, inst.binary, left.bits, right.bits);
            if (cmp == nullptr) {
              res = {.bits = builder.getInt64(0), .is_null = builder.getTrue()};
              local_err = builder.getTrue();
              break;
            }
            res = {.bits = builder.CreateZExt(cmp, i64),
                   .is_null = either_null};
            break;
          }
          case BinaryOperation::kAdd:
          case BinaryOperation::kSubtract:
          case BinaryOperation::kMultiply: {
            if (checked_arith) {
              llvm::Function* fn = inst.binary == BinaryOperation::kAdd ? sadd
                                   : inst.binary == BinaryOperation::kSubtract
                                       ? ssub
                                       : smul;
              auto* pair = builder.CreateCall(fn, {left.bits, right.bits});
              res = {.bits = builder.CreateExtractValue(pair, 0),
                     .is_null = either_null};
              local_err = builder.CreateAnd(
                  neither_null, builder.CreateExtractValue(pair, 1));
            } else {
              llvm::Value* v = inst.binary == BinaryOperation::kAdd
                                   ? builder.CreateAdd(left.bits, right.bits)
                               : inst.binary == BinaryOperation::kSubtract
                                   ? builder.CreateSub(left.bits, right.bits)
                                   : builder.CreateMul(left.bits, right.bits);
              res = {.bits = v, .is_null = either_null};
            }
            break;
          }
          case BinaryOperation::kModulo: {
            llvm::Value* r_is_zero = builder.CreateICmpEQ(
                right.bits, const_cast<llvm::Value*>(i64_zero));
            llvm::Value* min_div_neg1 = builder.CreateAnd(
                builder.CreateICmpEQ(left.bits,
                                     const_cast<llvm::Value*>(i64_min)),
                builder.CreateICmpEQ(right.bits,
                                     const_cast<llvm::Value*>(i64_neg_one)));
            llvm::Value* bad_div = builder.CreateOr(r_is_zero, min_div_neg1);
            llvm::Value* must_sanitize = builder.CreateOr(either_null, bad_div);
            llvm::Value* safe_divisor = builder.CreateSelect(
                must_sanitize, const_cast<llvm::Value*>(i64_one), right.bits);
            llvm::Value* rem_val = builder.CreateSRem(left.bits, safe_divisor);
            if (checked_arith) {
              local_err = builder.CreateAnd(neither_null, bad_div);
            }
            res = {.bits = rem_val, .is_null = either_null};
            break;
          }
          default:
            res = {.bits = builder.getInt64(0), .is_null = builder.getTrue()};
            local_err = builder.getTrue();
            break;
        }

        stk.push_back(res);
        row_err =
            builder.CreateOr(row_err, builder.CreateAnd(active, local_err));
        cut_edges.push_back(
            {.target = pc + 1, .cond = active, .stk = std::move(stk)});
        break;
      }
      case BytecodeOp::kInt64InRange: {
        SsaLane child = stk.back();
        stk.back() = {
            .bits = EmitBranchlessInRange(builder, spec, pc, {}, child.bits),
            .is_null = child.is_null};
        cut_edges.push_back(
            {.target = pc + 1, .cond = active, .stk = std::move(stk)});
        break;
      }
      case BytecodeOp::kDivInt64Const:
      case BytecodeOp::kModInt64Const: {
        SsaLane child = stk.back();
        stk.back() = {.bits = EmitBranchlessConstDivMod(
                          builder, spec, pc, {},
                          const_cast<llvm::Value*>(i64_zero), child.bits),
                      .is_null = child.is_null};
        cut_edges.push_back(
            {.target = pc + 1, .cond = active, .stk = std::move(stk)});
        break;
      }
      default:
        return std::nullopt;
    }
  }

  llvm::Value* end_active = nullptr;
  std::vector<SsaLane> end_stk;
  merge_incoming(num_insts, 1, &cut_edges, &end_active, &end_stk);
  if (end_stk.size() != 1) {
    return std::nullopt;
  }
  return std::pair<SsaLane, llvm::Value*>{end_stk[0], row_err};
}

// Emits an `internal noinline` inner loop with direct `NoAlias` output pointer
// arguments (so LLVM BasicAA + LoopVectorize sees zero memory aliasing) plus
// an external C-callable wrapper accepting a `CompiledColDesc` array.
bool EmitBranchlessKernelPair(llvm::Module* module,
                              const ValidatedProgram& spec, bool nullable_cols,
                              bool checked_arith, bool filter_only,
                              std::string_view outer_name) {
  llvm::LLVMContext& ctx = module->getContext();
  llvm::IRBuilder<> builder(ctx);
  llvm::Type* void_ty = builder.getVoidTy();
  llvm::Type* ptr_ty = llvm::PointerType::getUnqual(ctx);
  llvm::Type* i64 = builder.getInt64Ty();
  llvm::Type* i8 = builder.getInt8Ty();
  llvm::Type* i1 = builder.getInt1Ty();

  const size_t k = spec.referenced_columns.size();

  // Inner function parameter layout (per column `u`, specialized by encoding):
  //   kFlat:       ptr values
  //   kConstant:   i64 base_value
  //   kForBitPack: [ptr packed_codes (if bit_width > 0)], i64 base_value
  //   kDictInt64:  [ptr packed_codes (if bit_width > 0)], ptr dict_values,
  //                i64 dict_size
  //   followed by ptr nulls_u for each `u` with
  //     `nullable_cols && spec.column_encodings[u].has_nulls`
  //   followed by i64 count and NoAlias output pointers.
  std::vector<llvm::Type*> inner_params;
  std::vector<unsigned> readonly_param_indices;
  inner_params.reserve((k * 4) + 6);
  for (size_t u = 0; u < k; ++u) {
    const JitColumnEncodingSpec& es = spec.column_encodings[u];
    switch (es.encoding) {
      case JitColumnEncoding::kFlat:
        readonly_param_indices.push_back(
            static_cast<unsigned>(inner_params.size()));
        inner_params.push_back(ptr_ty);
        break;
      case JitColumnEncoding::kConstant:
        inner_params.push_back(i64);
        break;
      case JitColumnEncoding::kForBitPack:
        if (es.bit_width > 0) {
          readonly_param_indices.push_back(
              static_cast<unsigned>(inner_params.size()));
          inner_params.push_back(ptr_ty);
        }
        inner_params.push_back(i64);
        break;
      case JitColumnEncoding::kDictInt64:
        if (es.bit_width > 0) {
          readonly_param_indices.push_back(
              static_cast<unsigned>(inner_params.size()));
          inner_params.push_back(ptr_ty);
        }
        readonly_param_indices.push_back(
            static_cast<unsigned>(inner_params.size()));
        inner_params.push_back(ptr_ty);
        inner_params.push_back(i64);
        break;
    }
  }
  if (nullable_cols) {
    for (size_t u = 0; u < k; ++u) {
      if (spec.column_encodings[u].has_nulls) {
        readonly_param_indices.push_back(
            static_cast<unsigned>(inner_params.size()));
        inner_params.push_back(ptr_ty);
      }
    }
  }
  inner_params.push_back(i64);  // count
  const size_t const_pool_param = inner_params.size();
  inner_params.push_back(ptr_ty);  // const_pool
  const size_t first_out_param = inner_params.size();
  if (filter_only) {
    inner_params.push_back(ptr_ty);  // out_keep
    inner_params.push_back(ptr_ty);  // out_any_err
  } else {
    inner_params.push_back(ptr_ty);  // out_values
    inner_params.push_back(ptr_ty);  // out_nulls
    inner_params.push_back(ptr_ty);  // out_any_null
    inner_params.push_back(ptr_ty);  // out_any_err
  }

  auto* inner_fn_ty = llvm::FunctionType::get(void_ty, inner_params, false);
  auto* inner_fn =
      llvm::Function::Create(inner_fn_ty, llvm::Function::InternalLinkage,
                             std::string(outer_name) + "_inner", *module);
  inner_fn->addFnAttr(llvm::Attribute::NoInline);
  // Lean proof:
  //   lean/TinylambOpt/ResearchProofs/JitFrontiers/VectorMemory/
  //     (ForwardCopy.DependenceGuard, ForwardCopy.DisjointDistance,
  //      ForwardCopy.GatherCache)
  // Input column buffers are strictly read-only and never escape; output
  // buffers are disjoint (checked at the C++ entry boundary) and never escape.
  for (unsigned p : readonly_param_indices) {
    inner_fn->addParamAttr(p, llvm::Attribute::ReadOnly);
  }
  inner_fn->addParamAttr(static_cast<unsigned>(const_pool_param),
                         llvm::Attribute::ReadOnly);
  for (size_t p = first_out_param; p < inner_params.size(); ++p) {
    inner_fn->addParamAttr(static_cast<unsigned>(p), llvm::Attribute::NoAlias);
  }

  auto* arg_it = inner_fn->arg_begin();
  std::vector<llvm::Value*> col_data_ptrs(k, nullptr);
  std::vector<llvm::Value*> col_dict_ptrs(k, nullptr);
  std::vector<llvm::Value*> col_scalars(k, nullptr);
  std::vector<llvm::Value*> col_null_ptrs(k, nullptr);
  for (size_t u = 0; u < k; ++u) {
    const JitColumnEncodingSpec& es = spec.column_encodings[u];
    switch (es.encoding) {
      case JitColumnEncoding::kFlat:
        col_data_ptrs[u] = arg_it++;
        break;
      case JitColumnEncoding::kConstant:
        col_scalars[u] = arg_it++;
        break;
      case JitColumnEncoding::kForBitPack:
        if (es.bit_width > 0) {
          col_data_ptrs[u] = arg_it++;
        }
        col_scalars[u] = arg_it++;
        break;
      case JitColumnEncoding::kDictInt64:
        if (es.bit_width > 0) {
          col_data_ptrs[u] = arg_it++;
        }
        col_dict_ptrs[u] = arg_it++;
        col_scalars[u] = arg_it++;
        break;
    }
  }
  if (nullable_cols) {
    for (size_t u = 0; u < k; ++u) {
      if (spec.column_encodings[u].has_nulls) {
        col_null_ptrs[u] = arg_it++;
      }
    }
  }
  llvm::Value* count = arg_it++;
  llvm::Value* const_pool = arg_it++;
  llvm::Value* out_keep = nullptr;
  llvm::Value* out_values = nullptr;
  llvm::Value* out_nulls = nullptr;
  llvm::Value* out_any_null = nullptr;
  llvm::Value* out_any_err = nullptr;
  if (filter_only) {
    out_keep = arg_it++;
    out_any_err = arg_it++;
  } else {
    out_values = arg_it++;
    out_nulls = arg_it++;
    out_any_null = arg_it++;
    out_any_err = arg_it++;
  }

  llvm::Function* sadd =
      checked_arith
          ? IntrinsicDecl(module, llvm::Intrinsic::sadd_with_overflow, {i64})
          : nullptr;
  llvm::Function* ssub =
      checked_arith
          ? IntrinsicDecl(module, llvm::Intrinsic::ssub_with_overflow, {i64})
          : nullptr;
  llvm::Function* smul =
      checked_arith
          ? IntrinsicDecl(module, llvm::Intrinsic::smul_with_overflow, {i64})
          : nullptr;

  auto* entry = llvm::BasicBlock::Create(ctx, "entry", inner_fn);
  auto* loop = llvm::BasicBlock::Create(ctx, "loop", inner_fn);
  auto* body = llvm::BasicBlock::Create(ctx, "body", inner_fn);
  auto* exit = llvm::BasicBlock::Create(ctx, "exit", inner_fn);

  builder.SetInsertPoint(entry);
  std::vector<llvm::Value*> col_total_bytes(k, nullptr);
  std::vector<llvm::Value*> col_last_valid_byte(k, nullptr);
  for (size_t u = 0; u < k; ++u) {
    const JitColumnEncodingSpec& es = spec.column_encodings[u];
    const bool needs_bitpack_bounds =
        (es.encoding == JitColumnEncoding::kForBitPack ||
         es.encoding == JitColumnEncoding::kDictInt64) &&
        es.bit_width > 0 && es.bit_width != 8 && es.bit_width != 16 &&
        es.bit_width != 32 && es.bit_width != 64;
    if (needs_bitpack_bounds) {
      llvm::Value* total_bits =
          builder.CreateMul(count, builder.getInt64(es.bit_width));
      llvm::Value* tb =
          builder.CreateLShr(builder.CreateAdd(total_bits, builder.getInt64(7)),
                             builder.getInt64(3));
      col_total_bytes[u] = tb;
      col_last_valid_byte[u] = builder.CreateSub(tb, builder.getInt64(1));
    }
  }
  std::vector<llvm::Value*> preloaded_consts;
  if (spec.use_const_pool && !spec.bound_consts.empty()) {
    preloaded_consts.resize(spec.bound_consts.size());
    for (size_t cidx = 0; cidx < spec.bound_consts.size(); ++cidx) {
      preloaded_consts[cidx] = builder.CreateLoad(
          i64, builder.CreateGEP(i64, const_pool, builder.getInt64(cidx)));
    }
  }
  builder.CreateBr(loop);

  builder.SetInsertPoint(loop);
  auto* index = builder.CreatePHI(i64, 2, "index");
  auto* any_err_phi = builder.CreatePHI(i1, 2, "any_err");
  llvm::PHINode* any_null_phi =
      filter_only ? nullptr : builder.CreatePHI(i1, 2, "any_null");
  index->addIncoming(builder.getInt64(0), entry);
  any_err_phi->addIncoming(builder.getFalse(), entry);
  if (any_null_phi != nullptr) {
    any_null_phi->addIncoming(builder.getFalse(), entry);
  }
  builder.CreateCondBr(builder.CreateICmpULT(index, count), body, exit);

  // ========================================================================
  // SINGLE STRAIGHT-LINE BASIC BLOCK (`body`): ZERO internal branches!
  // Directly implements `runPredLoop` + `mergeIncoming` + `stepInst` proven
  // in `lean/TinylambOpt/BranchlessJitCodegen.lean`.
  // ========================================================================
  builder.SetInsertPoint(body);

  llvm::Value* row_err = builder.getFalse();

  // Pre-load/decode each referenced column once per row in-register inside
  // `body` according to its compile-time `JitColumnEncodingSpec`.
  std::vector<SsaLane> loaded_cols(k);
  for (size_t u = 0; u < k; ++u) {
    const JitColumnEncodingSpec& es = spec.column_encodings[u];
    llvm::Value* is_n = builder.getFalse();
    if (col_null_ptrs[u] != nullptr) {
      llvm::Value* nb = builder.CreateLoad(
          i8, builder.CreateGEP(i8, col_null_ptrs[u], index));
      is_n = builder.CreateICmpNE(nb, builder.getInt8(0));
    }
    llvm::Value* v = nullptr;
    switch (es.encoding) {
      case JitColumnEncoding::kFlat:
        v = builder.CreateLoad(i64,
                               builder.CreateGEP(i64, col_data_ptrs[u], index));
        break;
      case JitColumnEncoding::kConstant:
        v = col_scalars[u];
        break;
      case JitColumnEncoding::kForBitPack: {
        llvm::Value* code = EmitBitUnpackCode(
            module, builder, col_data_ptrs[u], index, col_total_bytes[u],
            col_last_valid_byte[u], es.bit_width);
        v = es.bit_width == 0 ? col_scalars[u]
                              : builder.CreateAdd(col_scalars[u], code);
        break;
      }
      case JitColumnEncoding::kDictInt64: {
        llvm::Value* code = EmitBitUnpackCode(
            module, builder, col_data_ptrs[u], index, col_total_bytes[u],
            col_last_valid_byte[u], es.bit_width);
        llvm::Value* in_bounds = builder.CreateICmpULT(code, col_scalars[u]);
        llvm::Value* oob = builder.CreateAnd(builder.CreateNot(is_n),
                                             builder.CreateNot(in_bounds));
        row_err = builder.CreateOr(row_err, oob);
        llvm::Value* safe_code =
            builder.CreateSelect(in_bounds, code, builder.getInt64(0));
        v = builder.CreateLoad(
            i64, builder.CreateGEP(i64, col_dict_ptrs[u], safe_code));
        break;
      }
    }
    loaded_cols[u] = {.bits = v, .is_null = is_n};
  }

  const size_t num_insts = spec.instructions.size();
  // Lean proof:
  //   lean/TinylambOpt/ResearchProofs/JitFrontiers/DemandSSA_All.lean
  //     (IdenticalArms.Projection, IdenticalArms.ReuseBudget)
  auto select_stack = [&](llvm::Value* cond, const std::vector<SsaLane>& on_t,
                          const std::vector<SsaLane>& on_f) {
    // Defensive: keep the merged stack depth well-defined even if a future
    // edit breaks the equal-depth invariant (assert() vanishes under NDEBUG).
    const size_t depth = on_t.size() > on_f.size() ? on_t.size() : on_f.size();
    const SsaLane missing{.bits = builder.getInt64(0),
                          .is_null = builder.getTrue()};
    std::vector<SsaLane> merged(depth);
    for (size_t s = 0; s < depth; ++s) {
      const SsaLane& t = s < on_t.size() ? on_t[s] : missing;
      const SsaLane& f = s < on_f.size() ? on_f[s] : missing;
      llvm::Value* bits = (t.bits == f.bits)
                              ? t.bits
                              : builder.CreateSelect(cond, t.bits, f.bits);
      llvm::Value* is_null =
          (t.is_null == f.is_null)
              ? t.is_null
              : builder.CreateSelect(cond, t.is_null, f.is_null);
      merged[s] = {.bits = bits, .is_null = is_null};
    }
    return merged;
  };

  auto merge_incoming =
      [&](size_t pc, size_t default_depth, std::vector<SsaCutEdge>* edges,
          llvm::Value** out_active, std::vector<SsaLane>* out_stk) {
        llvm::Value* acc_act = builder.getFalse();
        std::vector<SsaLane> acc_stk(
            default_depth,
            SsaLane{.bits = builder.getInt64(0), .is_null = builder.getTrue()});
        bool first_hit = true;
        std::vector<SsaCutEdge> rem;
        rem.reserve(edges->size());
        // Iterate right-to-left to match `mergeIncoming` list fold order,
        // though incoming active conditions are pairwise disjoint
        // (`UniqueActiveEdge`).
        for (size_t idx = edges->size(); idx-- > 0;) {
          SsaCutEdge& e = (*edges)[idx];
          if (e.target == pc) {
            if (e.cond == builder.getFalse()) {
              continue;
            }
            if (first_hit) {
              acc_act = e.cond;
              acc_stk = std::move(e.stk);
              first_hit = false;
            } else {
              acc_act = builder.CreateOr(e.cond, acc_act);
              acc_stk = select_stack(e.cond, e.stk, acc_stk);
            }
          } else {
            rem.push_back(std::move(e));
          }
        }
        std::reverse(rem.begin(), rem.end());
        *edges = std::move(rem);
        *out_active = acc_act;
        *out_stk = std::move(acc_stk);
      };

  std::vector<SsaCutEdge> cut_edges;
  cut_edges.reserve(num_insts);
  cut_edges.push_back(
      SsaCutEdge{.target = 0, .cond = builder.getTrue(), .stk = {}});

  const llvm::Value* const i64_zero = builder.getInt64(0);
  const llvm::Value* const i64_one = builder.getInt64(1);
  const llvm::Value* const i64_neg_one = builder.getInt64(-1);
  const llvm::Value* const i64_min =
      builder.getInt64(std::numeric_limits<int64_t>::min());

  for (size_t pc = 0; pc < num_insts; ++pc) {
    const size_t depth = spec.depths[pc];
    if (depth == ValidatedProgram::kUnreached) {
      continue;
    }
    llvm::Value* active = nullptr;
    std::vector<SsaLane> stk;
    merge_incoming(pc, depth, &cut_edges, &active, &stk);
    if (stk.size() != depth) {
      return false;
    }

    const BytecodeInstruction& inst = spec.instructions[pc];
    llvm::Value* local_err = builder.getFalse();

    switch (inst.opcode) {
      case BytecodeOp::kLoadColumn: {
        stk.push_back(loaded_cols[spec.inst_dense_col[pc]]);
        cut_edges.push_back(
            {.target = pc + 1, .cond = active, .stk = std::move(stk)});
        break;
      }
      case BytecodeOp::kLoadConstant: {
        const Value& c = spec.constants[inst.operand];
        if (c.IsNull()) {
          stk.push_back(
              {.bits = builder.getInt64(0), .is_null = builder.getTrue()});
        } else if (spec.use_const_pool) {
          stk.push_back({.bits = preloaded_consts[spec.inst_const_slot[pc]],
                         .is_null = builder.getFalse()});
        } else {
          stk.push_back({.bits = builder.getInt64(c.value.int_value),
                         .is_null = builder.getFalse()});
        }
        cut_edges.push_back(
            {.target = pc + 1, .cond = active, .stk = std::move(stk)});
        break;
      }
      case BytecodeOp::kPop: {
        stk.erase(stk.end() - 1 - static_cast<std::ptrdiff_t>(inst.operand));
        cut_edges.push_back(
            {.target = pc + 1, .cond = active, .stk = std::move(stk)});
        break;
      }
      case BytecodeOp::kDup: {
        stk.push_back(stk[stk.size() - 1 - inst.operand]);
        cut_edges.push_back(
            {.target = pc + 1, .cond = active, .stk = std::move(stk)});
        break;
      }
      case BytecodeOp::kJump: {
        const size_t target = pc + static_cast<size_t>(inst.jump_target);
        cut_edges.push_back(
            {.target = target, .cond = active, .stk = std::move(stk)});
        break;
      }
      case BytecodeOp::kJumpIfFalse:
      case BytecodeOp::kJumpIfTrue: {
        const SsaLane& top = stk.back();
        llvm::Value* truthy =
            builder.CreateICmpNE(top.bits, const_cast<llvm::Value*>(i64_zero));
        llvm::Value* not_null = builder.CreateNot(top.is_null);
        if (inst.operand != 0) {
          llvm::Value* is_bool = builder.CreateICmpULE(
              top.bits, const_cast<llvm::Value*>(i64_one));
          llvm::Value* non_bool =
              builder.CreateAnd(not_null, builder.CreateNot(is_bool));
          row_err =
              builder.CreateOr(row_err, builder.CreateAnd(active, non_bool));
        }
        llvm::Value* decides =
            inst.opcode == BytecodeOp::kJumpIfFalse
                ? builder.CreateAnd(not_null, builder.CreateNot(truthy))
                : builder.CreateAnd(not_null, truthy);
        std::vector<SsaLane> taken_stk = stk;
        taken_stk.back() = {.bits = inst.opcode == BytecodeOp::kJumpIfTrue
                                        ? const_cast<llvm::Value*>(i64_one)
                                        : const_cast<llvm::Value*>(i64_zero),
                            .is_null = builder.getFalse()};
        const size_t target = pc + static_cast<size_t>(inst.jump_target);
        cut_edges.push_back({.target = target,
                             .cond = builder.CreateAnd(active, decides),
                             .stk = std::move(taken_stk)});
        cut_edges.push_back(
            {.target = pc + 1,
             .cond = builder.CreateAnd(active, builder.CreateNot(decides)),
             .stk = std::move(stk)});
        break;
      }
      case BytecodeOp::kJumpIfNotNull: {
        const SsaLane& top = stk.back();
        llvm::Value* decides = builder.CreateNot(top.is_null);
        std::vector<SsaLane> taken_stk = stk;
        const size_t target = pc + static_cast<size_t>(inst.jump_target);
        cut_edges.push_back({.target = target,
                             .cond = builder.CreateAnd(active, decides),
                             .stk = std::move(taken_stk)});
        cut_edges.push_back(
            {.target = pc + 1,
             .cond = builder.CreateAnd(active, builder.CreateNot(decides)),
             .stk = std::move(stk)});
        break;
      }
      case BytecodeOp::kAbs: {
        // Lean proof: `branchlessAbsBV_exact`
        SsaLane child = stk.back();
        llvm::Value* mask = builder.CreateAShr(child.bits, 63);
        llvm::Value* abs_val =
            builder.CreateXor(builder.CreateAdd(child.bits, mask), mask);
        if (checked_arith) {
          llvm::Value* is_min = builder.CreateICmpEQ(
              child.bits, const_cast<llvm::Value*>(i64_min));
          local_err =
              builder.CreateAnd(builder.CreateNot(child.is_null), is_min);
        }
        stk.back() = {.bits = abs_val, .is_null = child.is_null};
        row_err =
            builder.CreateOr(row_err, builder.CreateAnd(active, local_err));
        cut_edges.push_back(
            {.target = pc + 1, .cond = active, .stk = std::move(stk)});
        break;
      }
      case BytecodeOp::kUnaryInt64: {
        SsaLane child = stk.back();
        SsaLane out_lane{};
        llvm::Value* truthy = builder.CreateICmpNE(
            child.bits, const_cast<llvm::Value*>(i64_zero));
        // AST rejects a non-BOOL INT64 for IS [NOT] TRUE/FALSE and NOT. Mirror
        // that domain check so a JIT filter cannot silently turn 2 into TRUE.
        const bool bool_test = inst.unary == UnaryOperation::kIsTrue ||
                               inst.unary == UnaryOperation::kIsNotTrue ||
                               inst.unary == UnaryOperation::kIsFalse ||
                               inst.unary == UnaryOperation::kIsNotFalse ||
                               inst.unary == UnaryOperation::kNot;
        llvm::Value* is_bool = builder.CreateICmpULE(
            child.bits, const_cast<llvm::Value*>(i64_one));
        llvm::Value* bool_truthy = builder.CreateAnd(truthy, is_bool);
        if (bool_test) {
          local_err = builder.CreateAnd(builder.CreateNot(child.is_null),
                                        builder.CreateNot(is_bool));
        }
        switch (inst.unary) {
          case UnaryOperation::kIsNull:
            out_lane = {.bits = builder.CreateZExt(child.is_null, i64),
                        .is_null = builder.getFalse()};
            break;
          case UnaryOperation::kIsNotNull:
            out_lane = {.bits = builder.CreateZExt(
                            builder.CreateNot(child.is_null), i64),
                        .is_null = builder.getFalse()};
            break;
          case UnaryOperation::kIsTrue:
            out_lane = {.bits = builder.CreateZExt(
                            builder.CreateAnd(builder.CreateNot(child.is_null),
                                              bool_truthy),
                            i64),
                        .is_null = builder.getFalse()};
            break;
          case UnaryOperation::kIsNotTrue:
            out_lane = {.bits = builder.CreateZExt(
                            builder.CreateOr(child.is_null,
                                             builder.CreateNot(bool_truthy)),
                            i64),
                        .is_null = builder.getFalse()};
            break;
          case UnaryOperation::kIsFalse:
            out_lane = {.bits = builder.CreateZExt(
                            builder.CreateAnd(builder.CreateNot(child.is_null),
                                              builder.CreateNot(bool_truthy)),
                            i64),
                        .is_null = builder.getFalse()};
            break;
          case UnaryOperation::kIsNotFalse:
            out_lane = {.bits = builder.CreateZExt(
                            builder.CreateOr(child.is_null, bool_truthy), i64),
                        .is_null = builder.getFalse()};
            break;
          case UnaryOperation::kNot:
            out_lane = {
                .bits = builder.CreateZExt(builder.CreateNot(bool_truthy), i64),
                .is_null = child.is_null};
            break;
          case UnaryOperation::kBitwiseNot:
            out_lane = {.bits = builder.CreateNot(child.bits),
                        .is_null = child.is_null};
            break;
          case UnaryOperation::kMinus:
            if (checked_arith) {
              auto* pair = builder.CreateCall(
                  ssub, {const_cast<llvm::Value*>(i64_zero), child.bits});
              out_lane = {.bits = builder.CreateExtractValue(pair, 0),
                          .is_null = child.is_null};
              local_err =
                  builder.CreateAnd(builder.CreateNot(child.is_null),
                                    builder.CreateExtractValue(pair, 1));
            } else {
              out_lane = {.bits = builder.CreateNeg(child.bits),
                          .is_null = child.is_null};
            }
            break;
        }
        stk.back() = out_lane;
        row_err =
            builder.CreateOr(row_err, builder.CreateAnd(active, local_err));
        cut_edges.push_back(
            {.target = pc + 1, .cond = active, .stk = std::move(stk)});
        break;
      }
      case BytecodeOp::kBinaryInt64: {
        SsaLane right = stk.back();
        stk.pop_back();
        SsaLane left = stk.back();
        stk.pop_back();
        SsaLane res{};
        llvm::Value* either_null =
            builder.CreateOr(left.is_null, right.is_null);
        llvm::Value* neither_null = builder.CreateNot(either_null);

        switch (inst.binary) {
          // Lean proof: `jit_3vl_lane_sound`,
          //   lean/TinylambOpt/ResearchProofs/JitFrontiers/PredicateBallots_All.lean
          //     (Conjunction: MaskedTruth, NullOutput, DisjointOutputs)
          case BinaryOperation::kAnd: {
            llvm::Value* l_is_bool = builder.CreateICmpULE(
                left.bits, const_cast<llvm::Value*>(i64_one));
            llvm::Value* r_is_bool = builder.CreateICmpULE(
                right.bits, const_cast<llvm::Value*>(i64_one));
            llvm::Value* non_bool = builder.CreateOr(
                builder.CreateAnd(builder.CreateNot(left.is_null),
                                  builder.CreateNot(l_is_bool)),
                builder.CreateAnd(builder.CreateNot(right.is_null),
                                  builder.CreateNot(r_is_bool)));
            row_err =
                builder.CreateOr(row_err, builder.CreateAnd(active, non_bool));
            llvm::Value* l_nz = builder.CreateICmpNE(
                left.bits, const_cast<llvm::Value*>(i64_zero));
            llvm::Value* r_nz = builder.CreateICmpNE(
                right.bits, const_cast<llvm::Value*>(i64_zero));
            if (left.is_null == builder.getFalse() &&
                right.is_null == builder.getFalse()) {
              res = {.bits =
                         builder.CreateZExt(builder.CreateAnd(l_nz, r_nz), i64),
                     .is_null = builder.getFalse()};
            } else {
              llvm::Value* lt =
                  builder.CreateAnd(builder.CreateNot(left.is_null), l_nz);
              llvm::Value* rt =
                  builder.CreateAnd(builder.CreateNot(right.is_null), r_nz);
              llvm::Value* r_null_or_t = builder.CreateOr(right.is_null, r_nz);
              llvm::Value* res_null =
                  builder.CreateOr(builder.CreateAnd(left.is_null, r_null_or_t),
                                   builder.CreateAnd(lt, right.is_null));
              res = {.bits = builder.CreateZExt(builder.CreateAnd(lt, rt), i64),
                     .is_null = res_null};
            }
            break;
          }
          case BinaryOperation::kOr: {
            llvm::Value* l_is_bool = builder.CreateICmpULE(
                left.bits, const_cast<llvm::Value*>(i64_one));
            llvm::Value* r_is_bool = builder.CreateICmpULE(
                right.bits, const_cast<llvm::Value*>(i64_one));
            llvm::Value* non_bool = builder.CreateOr(
                builder.CreateAnd(builder.CreateNot(left.is_null),
                                  builder.CreateNot(l_is_bool)),
                builder.CreateAnd(builder.CreateNot(right.is_null),
                                  builder.CreateNot(r_is_bool)));
            row_err =
                builder.CreateOr(row_err, builder.CreateAnd(active, non_bool));
            llvm::Value* l_nz = builder.CreateICmpNE(
                left.bits, const_cast<llvm::Value*>(i64_zero));
            llvm::Value* r_nz = builder.CreateICmpNE(
                right.bits, const_cast<llvm::Value*>(i64_zero));
            if (left.is_null == builder.getFalse() &&
                right.is_null == builder.getFalse()) {
              res = {
                  .bits = builder.CreateZExt(builder.CreateOr(l_nz, r_nz), i64),
                  .is_null = builder.getFalse()};
            } else {
              llvm::Value* lt =
                  builder.CreateAnd(builder.CreateNot(left.is_null), l_nz);
              llvm::Value* rt =
                  builder.CreateAnd(builder.CreateNot(right.is_null), r_nz);
              llvm::Value* res_true = builder.CreateOr(lt, rt);
              res = {.bits = builder.CreateZExt(res_true, i64),
                     .is_null = builder.CreateAnd(builder.CreateNot(res_true),
                                                  either_null)};
            }
            break;
          }
          case BinaryOperation::kXor: {
            llvm::Value* l_is_bool = builder.CreateICmpULE(
                left.bits, const_cast<llvm::Value*>(i64_one));
            llvm::Value* r_is_bool = builder.CreateICmpULE(
                right.bits, const_cast<llvm::Value*>(i64_one));
            llvm::Value* non_bool = builder.CreateOr(
                builder.CreateAnd(builder.CreateNot(left.is_null),
                                  builder.CreateNot(l_is_bool)),
                builder.CreateAnd(builder.CreateNot(right.is_null),
                                  builder.CreateNot(r_is_bool)));
            row_err =
                builder.CreateOr(row_err, builder.CreateAnd(active, non_bool));
            llvm::Value* lt = builder.CreateICmpNE(
                left.bits, const_cast<llvm::Value*>(i64_zero));
            llvm::Value* rt = builder.CreateICmpNE(
                right.bits, const_cast<llvm::Value*>(i64_zero));
            res = {.bits = builder.CreateZExt(builder.CreateXor(lt, rt), i64),
                   .is_null = either_null};
            break;
          }
          case BinaryOperation::kIsDistinctFrom:
          case BinaryOperation::kIsNotDistinctFrom: {
            llvm::Value* both_null =
                builder.CreateAnd(left.is_null, right.is_null);
            llvm::Value* eq_vals = builder.CreateICmpEQ(left.bits, right.bits);
            llvm::Value* not_distinct = builder.CreateOr(
                both_null, builder.CreateAnd(neither_null, eq_vals));
            llvm::Value* flag =
                inst.binary == BinaryOperation::kIsNotDistinctFrom
                    ? not_distinct
                    : builder.CreateNot(not_distinct);
            res = {.bits = builder.CreateZExt(flag, i64),
                   .is_null = builder.getFalse()};
            break;
          }
          case BinaryOperation::kEquals:
          case BinaryOperation::kNotEquals:
          case BinaryOperation::kLessThan:
          case BinaryOperation::kLessThanEquals:
          case BinaryOperation::kGreaterThan:
          case BinaryOperation::kGreaterThanEquals: {
            llvm::Value* cmp =
                Comparison(builder, inst.binary, left.bits, right.bits);
            if (cmp == nullptr) {
              res = {.bits = builder.getInt64(0), .is_null = builder.getTrue()};
              local_err = builder.getTrue();
              break;
            }
            res = {.bits = builder.CreateZExt(cmp, i64),
                   .is_null = either_null};
            break;
          }
          case BinaryOperation::kAdd:
          case BinaryOperation::kSubtract:
          case BinaryOperation::kMultiply: {
            // Lean proof: `jitCheckedAdd_null_garbage_immune`,
            //             `zonemap_interval_mul_4corners_sound`,
            //             `zonemap_interval_add_sub_abs_neg_sound`
            if (checked_arith) {
              llvm::Function* fn = inst.binary == BinaryOperation::kAdd ? sadd
                                   : inst.binary == BinaryOperation::kSubtract
                                       ? ssub
                                       : smul;
              auto* pair = builder.CreateCall(fn, {left.bits, right.bits});
              res = {.bits = builder.CreateExtractValue(pair, 0),
                     .is_null = either_null};
              local_err = builder.CreateAnd(
                  neither_null, builder.CreateExtractValue(pair, 1));
            } else {
              llvm::Value* v = inst.binary == BinaryOperation::kAdd
                                   ? builder.CreateAdd(left.bits, right.bits)
                               : inst.binary == BinaryOperation::kSubtract
                                   ? builder.CreateSub(left.bits, right.bits)
                                   : builder.CreateMul(left.bits, right.bits);
              res = {.bits = v, .is_null = either_null};
            }
            break;
          }
          case BinaryOperation::kModulo: {
            // Lean proof: `safeDivisorBV_never_traps_and_exact`
            llvm::Value* r_is_zero = builder.CreateICmpEQ(
                right.bits, const_cast<llvm::Value*>(i64_zero));
            llvm::Value* min_div_neg1 = builder.CreateAnd(
                builder.CreateICmpEQ(left.bits,
                                     const_cast<llvm::Value*>(i64_min)),
                builder.CreateICmpEQ(right.bits,
                                     const_cast<llvm::Value*>(i64_neg_one)));
            llvm::Value* bad_div = builder.CreateOr(r_is_zero, min_div_neg1);
            llvm::Value* must_sanitize = builder.CreateOr(either_null, bad_div);
            llvm::Value* safe_divisor = builder.CreateSelect(
                must_sanitize, const_cast<llvm::Value*>(i64_one), right.bits);
            llvm::Value* rem_val = builder.CreateSRem(left.bits, safe_divisor);
            if (checked_arith) {
              local_err = builder.CreateAnd(neither_null, bad_div);
            }
            res = {.bits = rem_val, .is_null = either_null};
            break;
          }
          default:
            // Unknown binary op: emit a NULL error lane instead of assert(),
            // which is compiled out under NDEBUG and would leave res empty.
            res = {.bits = builder.getInt64(0), .is_null = builder.getTrue()};
            local_err = builder.getTrue();
            break;
        }

        stk.push_back(res);
        row_err =
            builder.CreateOr(row_err, builder.CreateAnd(active, local_err));
        cut_edges.push_back(
            {.target = pc + 1, .cond = active, .stk = std::move(stk)});
        break;
      }
      case BytecodeOp::kInt64InRange: {
        // Lean proof: lean/TinylambOpt/SimdInRange.lean
        //   (simd_in_range_sound, int64_range_lowering)
        // Wrapping subtraction (no nsw/nuw) matches unsigned range test across
        // full [INT64_MIN, INT64_MAX].
        SsaLane child = stk.back();
        stk.back() = {.bits = EmitBranchlessInRange(
                          builder, spec, pc, preloaded_consts, child.bits),
                      .is_null = child.is_null};
        cut_edges.push_back(
            {.target = pc + 1, .cond = active, .stk = std::move(stk)});
        break;
      }
      case BytecodeOp::kDivInt64Const:
      case BytecodeOp::kModInt64Const: {
        // Lean proof: lean/TinylambOpt/ResearchProofs/ReciprocalDivMod.lean
        //   (est_bounds, sound)
        SsaLane child = stk.back();
        stk.back() = {.bits = EmitBranchlessConstDivMod(
                          builder, spec, pc, preloaded_consts,
                          const_cast<llvm::Value*>(i64_zero), child.bits),
                      .is_null = child.is_null};
        cut_edges.push_back(
            {.target = pc + 1, .cond = active, .stk = std::move(stk)});
        break;
      }
      default:
        return false;
    }
  }

  llvm::Value* end_active = nullptr;
  std::vector<SsaLane> end_stk;
  merge_incoming(num_insts, 1, &cut_edges, &end_active, &end_stk);
  if (end_stk.size() != 1) {
    return false;
  }
  const SsaLane& final_lane = end_stk[0];

  if (filter_only) {
    llvm::Value* keep = builder.CreateAnd(
        builder.CreateNot(final_lane.is_null),
        builder.CreateICmpNE(final_lane.bits,
                             const_cast<llvm::Value*>(i64_zero)));
    builder.CreateStore(builder.CreateZExt(keep, i8),
                        builder.CreateGEP(i8, out_keep, index));
  } else {
    builder.CreateStore(final_lane.bits,
                        builder.CreateGEP(i64, out_values, index));
    builder.CreateStore(builder.CreateZExt(final_lane.is_null, i8),
                        builder.CreateGEP(i8, out_nulls, index));
  }

  llvm::Value* next_index = builder.CreateAdd(index, builder.getInt64(1));
  llvm::Value* next_any_err = builder.CreateOr(any_err_phi, row_err);
  llvm::Value* next_any_null =
      any_null_phi != nullptr
          ? builder.CreateOr(any_null_phi, final_lane.is_null)
          : nullptr;
  builder.CreateBr(loop);
  index->addIncoming(next_index, body);
  any_err_phi->addIncoming(next_any_err, body);
  if (any_null_phi != nullptr) {
    any_null_phi->addIncoming(next_any_null, body);
  }

  builder.SetInsertPoint(exit);
  builder.CreateStore(builder.CreateZExt(any_err_phi, i8), out_any_err);
  if (any_null_phi != nullptr) {
    builder.CreateStore(builder.CreateZExt(any_null_phi, i8), out_any_null);
  }
  builder.CreateRetVoid();

  // Emit thin C-ABI outer trampoline unpacking `CompiledColDesc` array into
  // direct specialized arguments.
  auto* col_desc_ty = llvm::StructType::get(ctx, {ptr_ty, ptr_ty, ptr_ty, i64});
  std::vector<llvm::Type*> outer_params =
      filter_only
          ? std::vector<llvm::Type*>{ptr_ty, i64, ptr_ty, ptr_ty, ptr_ty}
          : std::vector<llvm::Type*>{ptr_ty, i64,    ptr_ty, ptr_ty,
                                     ptr_ty, ptr_ty, ptr_ty};
  auto* outer_fn_ty = llvm::FunctionType::get(void_ty, outer_params, false);
  auto* outer_fn = llvm::Function::Create(
      outer_fn_ty, llvm::Function::ExternalLinkage, outer_name, *module);
  auto* oarg = outer_fn->arg_begin();
  llvm::Value* arr_cols = oarg++;
  llvm::Value* o_count = oarg++;
  llvm::Value* o_const_pool = oarg++;

  auto* outer_entry = llvm::BasicBlock::Create(ctx, "entry", outer_fn);
  builder.SetInsertPoint(outer_entry);
  auto load_desc_field = [&](size_t u, unsigned field,
                             llvm::Type* ty) -> llvm::Value* {
    llvm::Value* gep = builder.CreateGEP(
        col_desc_ty, arr_cols, {builder.getInt64(u), builder.getInt32(field)});
    return builder.CreateLoad(ty, gep);
  };
  std::vector<llvm::Value*> call_args;
  call_args.reserve(inner_params.size());
  for (size_t u = 0; u < k; ++u) {
    const JitColumnEncodingSpec& es = spec.column_encodings[u];
    switch (es.encoding) {
      case JitColumnEncoding::kFlat:
        call_args.push_back(load_desc_field(u, 0, ptr_ty));
        break;
      case JitColumnEncoding::kConstant:
        call_args.push_back(load_desc_field(u, 3, i64));
        break;
      case JitColumnEncoding::kForBitPack:
        if (es.bit_width > 0) {
          call_args.push_back(load_desc_field(u, 0, ptr_ty));
        }
        call_args.push_back(load_desc_field(u, 3, i64));
        break;
      case JitColumnEncoding::kDictInt64:
        if (es.bit_width > 0) {
          call_args.push_back(load_desc_field(u, 0, ptr_ty));
        }
        call_args.push_back(load_desc_field(u, 2, ptr_ty));
        call_args.push_back(load_desc_field(u, 3, i64));
        break;
    }
  }
  if (nullable_cols) {
    for (size_t u = 0; u < k; ++u) {
      if (spec.column_encodings[u].has_nulls) {
        call_args.push_back(load_desc_field(u, 1, ptr_ty));
      }
    }
  }
  call_args.push_back(o_count);
  call_args.push_back(o_const_pool);
  while (oarg != outer_fn->arg_end()) {
    call_args.push_back(oarg++);
  }
  builder.CreateCall(inner_fn, call_args);
  builder.CreateRetVoid();
  return true;
}

#if defined(__APPLE__) && defined(__aarch64__)
// TPDE-style Low-Latency Tier-1 Direct ARM64 JIT Backend (ADMS@VLDB 2026).
// Compiles straight-line flat-column INT64 BytecodePrograms directly to ARM64
// machine code in a single pass (~10 us vs ~5-15 ms for LLVM ORC), falling
// back to LLVM ORC for control-flow/compressed/complex ops.
class TpdeArm64Arena {
 public:
  static TpdeArm64Arena& Instance() {
    // Process-lifetime executable slab arena (matches ORC cache lifetime).
    // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
    static auto* arena = new TpdeArm64Arena();
    return *arena;
  }

  ~TpdeArm64Arena() {
    for (const auto& [ptr, sz] : slabs_) {
      ::munmap(ptr, sz);
    }
    if (total_allocated_bytes_ > 0) {
      ProcessMemoryBudget::Global().Release(MemoryPoolKind::kColumnar,
                                            total_allocated_bytes_);
    }
  }

  void* Emit(std::span<const uint32_t> insns) {
    if (insns.empty()) {
      return nullptr;
    }
    const size_t bytes = insns.size() * sizeof(uint32_t);
    const size_t aligned = (bytes + 15U) & ~size_t{15};  // 16B aligned
    std::scoped_lock lock(mu_);
    if (slab_ == nullptr || offset_ + aligned > slab_size_) {
      constexpr size_t kMaxTotalBytes = size_t{16} << 20;  // 16 MiB RWX cap
      const size_t alloc_size = std::max<size_t>(size_t{4} << 20, aligned);
      if (alloc_size > kMaxTotalBytes ||
          total_allocated_bytes_ > kMaxTotalBytes - alloc_size) {
        return nullptr;
      }
      if (!ProcessMemoryBudget::Global().TryReserveWithReclaim(
              MemoryPoolKind::kColumnar, alloc_size)) {
        return nullptr;
      }
      void* p = ::mmap(nullptr, alloc_size, PROT_READ | PROT_WRITE | PROT_EXEC,
                       MAP_PRIVATE | MAP_ANONYMOUS | MAP_JIT, -1, 0);
      if (p == MAP_FAILED) {
        ProcessMemoryBudget::Global().Release(MemoryPoolKind::kColumnar,
                                              alloc_size);
        return nullptr;
      }
      slabs_.emplace_back(p, alloc_size);
      slab_ = static_cast<uint8_t*>(p);
      slab_size_ = alloc_size;
      offset_ = 0;
      total_allocated_bytes_ += alloc_size;
    }
    uint8_t* dst = slab_ + offset_;
    offset_ += aligned;
    ::pthread_jit_write_protect_np(0);
    std::memcpy(dst, insns.data(), bytes);
    ::pthread_jit_write_protect_np(1);
    ::sys_icache_invalidate(dst, bytes);
    return dst;
  }

 private:
  std::mutex mu_;
  uint8_t* slab_{nullptr};
  size_t slab_size_{0};
  size_t offset_{0};
  size_t total_allocated_bytes_{0};
  std::vector<std::pair<void*, size_t>> slabs_;
};

struct Arm64Emitter {
  std::vector<uint32_t> code;

  static constexpr uint32_t kCondEQ = 0;
  static constexpr uint32_t kCondNE = 1;
  static constexpr uint32_t kCondLO = 3;
  static constexpr uint32_t kCondVS = 6;
  static constexpr uint32_t kCondHI = 8;
  static constexpr uint32_t kCondLS = 9;
  static constexpr uint32_t kCondGE = 10;
  static constexpr uint32_t kCondLT = 11;
  static constexpr uint32_t kCondGT = 12;
  static constexpr uint32_t kCondLE = 13;

  void Emit(uint32_t insn) { code.push_back(insn); }
  void MovReg(uint32_t rd, uint32_t rm) {
    Emit(0xAA0003E0U | (rm << 16U) | rd);
  }
  void MovImm64(uint32_t rd, uint64_t val) {
    Emit(0xD2800000U | ((val & 0xFFFFULL) << 5U) | rd);
    if ((val >> 16U) & 0xFFFFULL) {
      Emit(0xF2A00000U | (((val >> 16U) & 0xFFFFULL) << 5U) | rd);
    }
    if ((val >> 32U) & 0xFFFFULL) {
      Emit(0xF2C00000U | (((val >> 32U) & 0xFFFFULL) << 5U) | rd);
    }
    if ((val >> 48U) & 0xFFFFULL) {
      Emit(0xF2E00000U | (((val >> 48U) & 0xFFFFULL) << 5U) | rd);
    }
  }
  void StpPre(uint32_t rt1, uint32_t rt2, int32_t imm_bytes) {
    const auto imm7 = static_cast<uint32_t>((imm_bytes / 8) & 0x7F);
    Emit(0xA9800000U | (imm7 << 15U) | (rt2 << 10U) | (31U << 5U) | rt1);
  }
  void StpOff(uint32_t rt1, uint32_t rt2, int32_t imm_bytes) {
    const auto imm7 = static_cast<uint32_t>((imm_bytes / 8) & 0x7F);
    Emit(0xA9000000U | (imm7 << 15U) | (rt2 << 10U) | (31U << 5U) | rt1);
  }
  void LdpOff(uint32_t rt1, uint32_t rt2, int32_t imm_bytes) {
    const auto imm7 = static_cast<uint32_t>((imm_bytes / 8) & 0x7F);
    Emit(0xA9400000U | (imm7 << 15U) | (rt2 << 10U) | (31U << 5U) | rt1);
  }
  void LdpPost(uint32_t rt1, uint32_t rt2, int32_t imm_bytes) {
    const auto imm7 = static_cast<uint32_t>((imm_bytes / 8) & 0x7F);
    Emit(0xA8C00000U | (imm7 << 15U) | (rt2 << 10U) | (31U << 5U) | rt1);
  }
  void Ret() { Emit(0xD65F03C0U); }
  void LdrUoff(uint32_t rt, uint32_t rn, uint32_t byte_off) {
    Emit(0xF9400000U | ((byte_off / 8U) << 10U) | (rn << 5U) | rt);
  }
  void LdrRegScaled8(uint32_t rt, uint32_t rn, uint32_t rm) {
    Emit(0xF8607800U | (rm << 16U) | (rn << 5U) | rt);
  }
  void StrRegScaled8(uint32_t rt, uint32_t rn, uint32_t rm) {
    Emit(0xF8207800U | (rm << 16U) | (rn << 5U) | rt);
  }
  void LdrbReg(uint32_t rt, uint32_t rn, uint32_t rm) {
    Emit(0x38606800U | (rm << 16U) | (rn << 5U) | rt);
  }
  void StrbReg(uint32_t rt, uint32_t rn, uint32_t rm) {
    Emit(0x38206800U | (rm << 16U) | (rn << 5U) | rt);
  }
  void StrbZero(uint32_t rt, uint32_t rn) {
    Emit(0x39000000U | (rn << 5U) | rt);
  }
  void AddImm(uint32_t rd, uint32_t rn, uint32_t imm12) {
    Emit(0x91000000U | (imm12 << 10U) | (rn << 5U) | rd);
  }
  void AddReg(uint32_t rd, uint32_t rn, uint32_t rm) {
    Emit(0x8B000000U | (rm << 16U) | (rn << 5U) | rd);
  }
  void AddsReg(uint32_t rd, uint32_t rn, uint32_t rm) {
    Emit(0xAB000000U | (rm << 16U) | (rn << 5U) | rd);
  }
  void SubReg(uint32_t rd, uint32_t rn, uint32_t rm) {
    Emit(0xCB000000U | (rm << 16U) | (rn << 5U) | rd);
  }
  void SubsReg(uint32_t rd, uint32_t rn, uint32_t rm) {
    Emit(0xEB000000U | (rm << 16U) | (rn << 5U) | rd);
  }
  void MulReg(uint32_t rd, uint32_t rn, uint32_t rm) {
    Emit(0x9B007C00U | (rm << 16U) | (rn << 5U) | rd);
  }
  void SmulhReg(uint32_t rd, uint32_t rn, uint32_t rm) {
    Emit(0x9B407C00U | (rm << 16U) | (rn << 5U) | rd);
  }
  void CmpReg(uint32_t rn, uint32_t rm) {
    Emit(0xEB00001FU | (rm << 16U) | (rn << 5U));
  }
  void CmpImm(uint32_t rn, uint32_t imm12) {
    Emit(0xF100001FU | (imm12 << 10U) | (rn << 5U));
  }
  void CmpAsr63(uint32_t rn, uint32_t rm) {
    Emit(0xEB80FC1FU | (rm << 16U) | (rn << 5U));
  }
  void AndReg(uint32_t rd, uint32_t rn, uint32_t rm) {
    Emit(0x8A000000U | (rm << 16U) | (rn << 5U) | rd);
  }
  void OrrReg(uint32_t rd, uint32_t rn, uint32_t rm) {
    Emit(0xAA000000U | (rm << 16U) | (rn << 5U) | rd);
  }
  void BicReg(uint32_t rd, uint32_t rn, uint32_t rm) {
    Emit(0x8A200000U | (rm << 16U) | (rn << 5U) | rd);
  }
  void Cset(uint32_t rd, uint32_t cond) {
    Emit(0x9A9F07E0U | ((cond ^ 1U) << 12U) | rd);
  }
  void CbzPatch(size_t idx, uint32_t rt, int32_t rel_insns) {
    code[idx] = 0xB4000000U |
                ((static_cast<uint32_t>(rel_insns) & 0x7FFFFU) << 5U) | rt;
  }
  void BCond(uint32_t cond, int32_t rel_insns) {
    Emit(0x54000000U | ((static_cast<uint32_t>(rel_insns) & 0x7FFFFU) << 5U) |
         cond);
  }
};

bool CanUseTpdeArm64(const ValidatedProgram& spec) {
  // PAPER-23: TPDE Tier-1 ARM64 JIT is opt-in (default OFF) to avoid
  // unbounded RWX slab leaks and replacing LLVM auto-vectorized SIMD kernels.
  if (!jit_detail::g_enable_tpde_jit_env.Get() ||
      jit_detail::g_disable_tpde_jit_env.Get()) {
    return false;
  }
  if (spec.referenced_columns.size() > 16 || spec.bound_consts.size() > 4000) {
    return false;
  }
  for (const JitColumnEncodingSpec& enc : spec.column_encodings) {
    if (enc.encoding != JitColumnEncoding::kFlat) {
      return false;
    }
  }
  int depth = 0;
  for (size_t pc = 0; pc < spec.instructions.size(); ++pc) {
    const BytecodeInstruction& inst = spec.instructions[pc];
    switch (inst.opcode) {
      case BytecodeOp::kLoadColumn:
        ++depth;
        break;
      case BytecodeOp::kLoadConstant: {
        if (inst.operand >= spec.constants.size()) {
          return false;
        }
        const Value& v = spec.constants[inst.operand];
        if (!v.IsNull() && v.type != ValueType::kInt64) {
          return false;
        }
        ++depth;
        break;
      }
      case BytecodeOp::kBinaryInt64: {
        switch (inst.binary) {
          case BinaryOperation::kEquals:
          case BinaryOperation::kNotEquals:
          case BinaryOperation::kLessThan:
          case BinaryOperation::kLessThanEquals:
          case BinaryOperation::kGreaterThan:
          case BinaryOperation::kGreaterThanEquals:
          case BinaryOperation::kAdd:
          case BinaryOperation::kSubtract:
          case BinaryOperation::kMultiply:
          case BinaryOperation::kAnd:
          case BinaryOperation::kOr:
            break;
          default:
            return false;
        }
        --depth;
        break;
      }
      case BytecodeOp::kUnaryInt64: {
        switch (inst.unary) {
          case UnaryOperation::kNot:
          case UnaryOperation::kIsNull:
          case UnaryOperation::kIsNotNull:
            break;
          default:
            return false;
        }
        break;
      }
      case BytecodeOp::kInt64InRange: {
        if (inst.operand >= spec.int64_ranges.size() ||
            spec.int64_ranges[inst.operand].expected_type !=
                ValueType::kInt64) {
          return false;
        }
        break;
      }
      default:
        return false;
    }
    if (depth < 1 || depth > 7) {
      return false;
    }
  }
  return depth == 1;
}

void* EmitTpdeArm64Kernel(const ValidatedProgram& spec, bool nullable_cols,
                          bool filter_only, bool checked) {
  Arm64Emitter e;
  e.code.reserve(128);
  // Prologue: save x19..x28, x29, x30 (96 bytes).
  e.StpPre(19, 20, -96);
  e.StpOff(21, 22, 16);
  e.StpOff(23, 24, 32);
  e.StpOff(25, 26, 48);
  e.StpOff(27, 28, 64);
  e.StpOff(29, 30, 80);

  // Save arguments to callee-saved registers.
  e.MovReg(19, 0);  // cols
  e.MovReg(20, 1);  // count
  e.MovReg(21, 2);  // const_pool
  e.MovReg(22, 3);  // out_values or out_keep
  if (filter_only) {
    e.MovReg(25, 4);  // out_any_err
  } else {
    e.MovReg(23, 4);  // out_nulls
    e.MovReg(24, 5);  // out_any_null
    e.MovReg(25, 6);  // out_any_err
  }

  e.MovImm64(26, 0);  // i = 0
  e.MovImm64(27, 0);  // acc_any_null = 0
  e.MovImm64(28, 0);  // acc_any_err = 0

  const size_t cbz_idx = e.code.size();
  e.Emit(0);  // patched to CBZ x20, .done

  const size_t loop_idx = e.code.size();
  int sp = 0;  // stack slot index -> val = 2*slot, null = 2*slot + 1
  for (size_t pc = 0; pc < spec.instructions.size(); ++pc) {
    const BytecodeInstruction& inst = spec.instructions[pc];
    switch (inst.opcode) {
      case BytecodeOp::kLoadColumn: {
        const uint32_t vr = static_cast<uint32_t>(sp * 2);
        const uint32_t nr = vr + 1U;
        const uint32_t col_off =
            static_cast<uint32_t>(spec.inst_dense_col[pc]) * 32U;
        e.LdrUoff(14, 19, col_off);
        e.LdrRegScaled8(vr, 14, 26);
        if (nullable_cols) {
          e.LdrUoff(15, 19, col_off + 8U);
          const size_t null_cbz = e.code.size();
          e.Emit(0);  // CBZ x15, .null_zero
          e.LdrbReg(nr, 15, 26);
          e.CmpImm(nr, 0);
          e.Cset(nr, Arm64Emitter::kCondNE);
          e.Emit(0x14000002U);  // B +2 (skip MovImm64)
          e.CbzPatch(null_cbz, 15,
                     static_cast<int32_t>(e.code.size() - null_cbz));
          e.MovImm64(nr, 0);
        } else {
          e.MovImm64(nr, 0);
        }
        ++sp;
        break;
      }
      case BytecodeOp::kLoadConstant: {
        const uint32_t vr = static_cast<uint32_t>(sp * 2);
        const uint32_t nr = vr + 1U;
        const Value& v = spec.constants[inst.operand];
        if (v.IsNull()) {
          e.MovImm64(vr, 0);
          e.MovImm64(nr, 1);
        } else if (spec.use_const_pool) {
          const uint32_t slot = spec.inst_const_slot[pc];
          e.LdrUoff(vr, 21, slot * 8U);
          e.MovImm64(nr, 0);
        } else {
          e.MovImm64(vr, static_cast<uint64_t>(v.value.int_value));
          e.MovImm64(nr, 0);
        }
        ++sp;
        break;
      }
      case BytecodeOp::kBinaryInt64: {
        const uint32_t r_vr = static_cast<uint32_t>((sp - 1) * 2);
        const uint32_t r_nr = r_vr + 1U;
        const uint32_t l_vr = static_cast<uint32_t>((sp - 2) * 2);
        const uint32_t l_nr = l_vr + 1U;
        switch (inst.binary) {
          case BinaryOperation::kEquals:
          case BinaryOperation::kNotEquals:
          case BinaryOperation::kLessThan:
          case BinaryOperation::kLessThanEquals:
          case BinaryOperation::kGreaterThan:
          case BinaryOperation::kGreaterThanEquals: {
            uint32_t cond = Arm64Emitter::kCondEQ;
            if (inst.binary == BinaryOperation::kNotEquals) {
              cond = Arm64Emitter::kCondNE;
            } else if (inst.binary == BinaryOperation::kLessThan) {
              cond = Arm64Emitter::kCondLT;
            } else if (inst.binary == BinaryOperation::kLessThanEquals) {
              cond = Arm64Emitter::kCondLE;
            } else if (inst.binary == BinaryOperation::kGreaterThan) {
              cond = Arm64Emitter::kCondGT;
            } else if (inst.binary == BinaryOperation::kGreaterThanEquals) {
              cond = Arm64Emitter::kCondGE;
            }
            e.CmpReg(l_vr, r_vr);
            e.Cset(l_vr, cond);
            e.OrrReg(l_nr, l_nr, r_nr);
            break;
          }
          case BinaryOperation::kAdd: {
            e.OrrReg(l_nr, l_nr, r_nr);
            if (checked) {
              e.AddsReg(l_vr, l_vr, r_vr);
              e.Cset(14, Arm64Emitter::kCondVS);
              e.BicReg(14, 14, l_nr);
              e.OrrReg(28, 28, 14);
            } else {
              e.AddReg(l_vr, l_vr, r_vr);
            }
            break;
          }
          case BinaryOperation::kSubtract: {
            e.OrrReg(l_nr, l_nr, r_nr);
            if (checked) {
              e.SubsReg(l_vr, l_vr, r_vr);
              e.Cset(14, Arm64Emitter::kCondVS);
              e.BicReg(14, 14, l_nr);
              e.OrrReg(28, 28, 14);
            } else {
              e.SubReg(l_vr, l_vr, r_vr);
            }
            break;
          }
          case BinaryOperation::kMultiply: {
            e.OrrReg(l_nr, l_nr, r_nr);
            if (checked) {
              e.MulReg(14, l_vr, r_vr);
              e.SmulhReg(15, l_vr, r_vr);
              e.CmpAsr63(15, 14);
              e.Cset(15, Arm64Emitter::kCondNE);
              e.BicReg(15, 15, l_nr);
              e.OrrReg(28, 28, 15);
              e.MovReg(l_vr, 14);
            } else {
              e.MulReg(l_vr, l_vr, r_vr);
            }
            break;
          }
          case BinaryOperation::kAnd: {
            // Non-bool domain check for non-null operands.
            e.CmpImm(l_vr, 1);
            e.Cset(14, Arm64Emitter::kCondHI);
            e.BicReg(14, 14, l_nr);
            e.OrrReg(28, 28, 14);
            e.CmpImm(r_vr, 1);
            e.Cset(14, Arm64Emitter::kCondHI);
            e.BicReg(14, 14, r_nr);
            e.OrrReg(28, 28, 14);
            // 3VL AND: garbage-immune truth bits lt = l_nz & ~l_nr, rt = r_nz &
            // ~r_nr.
            e.CmpImm(l_vr, 0);
            e.Cset(l_vr, Arm64Emitter::kCondNE);
            e.BicReg(l_vr, l_vr, l_nr);
            e.CmpImm(r_vr, 0);
            e.Cset(r_vr, Arm64Emitter::kCondNE);
            e.BicReg(r_vr, r_vr, r_nr);
            e.OrrReg(14, r_nr, r_vr);
            e.AndReg(14, l_nr, 14);
            e.AndReg(15, r_nr, l_vr);
            e.OrrReg(14, 14, 15);
            e.AndReg(l_vr, l_vr, r_vr);
            e.MovReg(l_nr, 14);
            break;
          }
          case BinaryOperation::kOr: {
            // Non-bool domain check for non-null operands.
            e.CmpImm(l_vr, 1);
            e.Cset(14, Arm64Emitter::kCondHI);
            e.BicReg(14, 14, l_nr);
            e.OrrReg(28, 28, 14);
            e.CmpImm(r_vr, 1);
            e.Cset(14, Arm64Emitter::kCondHI);
            e.BicReg(14, 14, r_nr);
            e.OrrReg(28, 28, 14);
            // 3VL OR: res_true = lt | rt; res_null = (l_nr | r_nr) & ~res_true.
            e.CmpImm(l_vr, 0);
            e.Cset(l_vr, Arm64Emitter::kCondNE);
            e.BicReg(l_vr, l_vr, l_nr);
            e.CmpImm(r_vr, 0);
            e.Cset(r_vr, Arm64Emitter::kCondNE);
            e.BicReg(r_vr, r_vr, r_nr);
            e.OrrReg(l_vr, l_vr, r_vr);
            e.OrrReg(14, l_nr, r_nr);
            e.BicReg(l_nr, 14, l_vr);
            break;
          }
          default:
            return nullptr;
        }
        --sp;
        break;
      }
      case BytecodeOp::kUnaryInt64: {
        const uint32_t vr = static_cast<uint32_t>((sp - 1) * 2);
        const uint32_t nr = vr + 1U;
        if (inst.unary == UnaryOperation::kNot) {
          e.CmpImm(vr, 1);
          e.Cset(14, Arm64Emitter::kCondHI);
          e.BicReg(14, 14, nr);
          e.OrrReg(28, 28, 14);
          e.CmpImm(vr, 0);
          e.Cset(vr, Arm64Emitter::kCondEQ);
        } else if (inst.unary == UnaryOperation::kIsNull) {
          e.MovReg(vr, nr);
          e.MovImm64(nr, 0);
        } else if (inst.unary == UnaryOperation::kIsNotNull) {
          e.CmpImm(nr, 0);
          e.Cset(vr, Arm64Emitter::kCondEQ);
          e.MovImm64(nr, 0);
        }
        break;
      }
      case BytecodeOp::kInt64InRange: {
        const uint32_t vr = static_cast<uint32_t>((sp - 1) * 2);
        if (spec.use_const_pool) {
          const uint32_t slot = spec.inst_const_slot[pc];
          e.LdrUoff(14, 21, slot * 8U);
          e.LdrUoff(15, 21, (slot + 1U) * 8U);
        } else {
          const Int64RangeSpec& range = spec.int64_ranges[inst.operand];
          e.MovImm64(14, static_cast<uint64_t>(range.lo));
          e.MovImm64(15, static_cast<uint64_t>(range.hi) -
                             static_cast<uint64_t>(range.lo));
        }
        e.SubReg(14, vr, 14);
        e.CmpReg(14, 15);
        e.Cset(vr, Arm64Emitter::kCondLS);
        break;
      }
      default:
        return nullptr;
    }
  }

  if (filter_only) {
    e.CmpImm(0, 0);
    e.Cset(14, Arm64Emitter::kCondNE);
    e.BicReg(14, 14, 1);
    e.StrbReg(14, 22, 26);
  } else {
    e.StrRegScaled8(0, 22, 26);
    e.StrbReg(1, 23, 26);
    e.OrrReg(27, 27, 1);
  }

  e.AddImm(26, 26, 1);
  e.CmpReg(26, 20);
  e.BCond(Arm64Emitter::kCondLO,
          static_cast<int32_t>(loop_idx) - static_cast<int32_t>(e.code.size()));

  const size_t done_idx = e.code.size();
  e.CbzPatch(cbz_idx, 20, static_cast<int32_t>(done_idx - cbz_idx));

  if (!filter_only) {
    e.StrbZero(27, 24);
  }
  e.StrbZero(28, 25);

  e.LdpOff(29, 30, 80);
  e.LdpOff(27, 28, 64);
  e.LdpOff(25, 26, 48);
  e.LdpOff(23, 24, 32);
  e.LdpOff(21, 22, 16);
  e.LdpPost(19, 20, 96);
  e.Ret();
  return TpdeArm64Arena::Instance().Emit(e.code);
}

BranchlessImplPtr TryCompileTpdeArm64(ValidatedProgram&& validated) {
  if (!CanUseTpdeArm64(validated)) {
    return nullptr;
  }
  const auto begin = std::chrono::steady_clock::now();
  auto impl = std::make_shared<JitBranchlessProgram::Impl>();
  const auto emit_slot = [&](bool nullable_cols, bool filter_only,
                             bool checked) -> bool {
    void* fn =
        EmitTpdeArm64Kernel(validated, nullable_cols, filter_only, checked);
    if (fn == nullptr) {
      return false;
    }
    const size_t idx = JitBranchlessProgram::Impl::VariantIndex(
        nullable_cols, filter_only, checked, validated.has_fallible_ops);
    impl->variant_fns_[idx].store(fn, std::memory_order_release);
    impl->compiled_variants_.fetch_add(1, std::memory_order_relaxed);
    return true;
  };
  if (!emit_slot(false, false, true) || !emit_slot(true, false, true) ||
      !emit_slot(false, true, true) || !emit_slot(true, true, true)) {
    return nullptr;
  }
  if (validated.has_fallible_ops) {
    if (!emit_slot(false, false, false) || !emit_slot(true, false, false) ||
        !emit_slot(false, true, false) || !emit_slot(true, true, false)) {
      return nullptr;
    }
  }
  impl->spec = std::move(validated);
  impl->compile_ns_.store(
      static_cast<uint64_t>(
          std::chrono::duration_cast<std::chrono::nanoseconds>(
              std::chrono::steady_clock::now() - begin)
              .count()),
      std::memory_order_relaxed);
  return impl;
}
#endif  // defined(__APPLE__) && defined(__aarch64__)

}  // namespace

void* JitBranchlessProgram::Impl::EnsureVariant(bool nullable_cols,
                                                bool filter_only,
                                                bool checked) {
  const bool eff_checked = checked || !spec.has_fallible_ops;
  const size_t idx = VariantIndex(nullable_cols, filter_only, eff_checked,
                                  spec.has_fallible_ops);
  if (void* cached = variant_fns_[idx].load(std::memory_order_acquire);
      cached != nullptr) {
    return cached;
  }
  void* fn = nullptr;
  size_t bytes = 0;
  {
    std::scoped_lock lk(variant_mu_[idx]);
    if (void* cached = variant_fns_[idx].load(std::memory_order_acquire);
        cached != nullptr) {
      return cached;
    }

    InitializeLlvm();
    const auto begin = std::chrono::steady_clock::now();
    auto context = std::make_unique<llvm::LLVMContext>();
    auto module = std::make_unique<llvm::Module>("tinylamb_branchless_bytecode",
                                                 *context);
    static constexpr std::array<std::string_view, 8> kVariantSymbols{{
        "tinylamb_bc_eval_nonnull_checked",
        "tinylamb_bc_eval_nullable_checked",
        "tinylamb_bc_filter_nonnull_checked",
        "tinylamb_bc_filter_nullable_checked",
        "tinylamb_bc_eval_nonnull_unchecked",
        "tinylamb_bc_eval_nullable_unchecked",
        "tinylamb_bc_filter_nonnull_unchecked",
        "tinylamb_bc_filter_nullable_unchecked",
    }};
    const std::string_view symbol = kVariantSymbols[idx];
    if (!EmitBranchlessKernelPair(module.get(), spec, nullable_cols,
                                  eff_checked, filter_only, symbol)) {
      return nullptr;
    }
    auto handle = OptimizeAndCompileModule(
        std::move(module), std::move(context), "tinylamb_branchless_bc");
    if (!handle) {
      return nullptr;
    }
    fn = handle->LookupRaw(symbol);
    if (fn == nullptr) {
      return nullptr;
    }
    bytes = handle->ChargedBytes();
    variant_handles_[idx] = std::move(handle);
    charged_bytes_.fetch_add(bytes, std::memory_order_relaxed);
    compile_ns_.fetch_add(
        static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now() - begin)
                .count()),
        std::memory_order_relaxed);
    compiled_variants_.fetch_add(1, std::memory_order_relaxed);
    variant_fns_[idx].store(fn, std::memory_order_release);
  }
  if (bytes > 0) {
    branchless_program_cache.AddEntryBytes(spec.cache_key, this, bytes);
  }
  return fn;
}
#else
void* JitBranchlessProgram::Impl::EnsureVariant(bool, bool, bool) {
  return nullptr;
}
#endif

bool JitBranchlessProgram::IsFastComposeEnabled() noexcept {
  return !jit_detail::g_disable_fast_compose_env.Get();
}

JitBranchlessProgram::FastComposeStats
JitBranchlessProgram::GetFastComposeStats() noexcept {
  return {.stencil_hits =
              g_fast_compose_stencil_hits.load(std::memory_order_relaxed),
          .stencil_misses =
              g_fast_compose_stencil_misses.load(std::memory_order_relaxed)};
}

void JitBranchlessProgram::ResetFastComposeStats() noexcept {
  g_fast_compose_stencil_hits.store(0, std::memory_order_relaxed);
  g_fast_compose_stencil_misses.store(0, std::memory_order_relaxed);
}

JitBranchlessProgram::JitBranchlessProgram(
    std::shared_ptr<Impl> impl, std::vector<uint16_t> referenced_columns,
    std::vector<int64_t> bound_consts)
    : impl_(std::move(impl)),
      referenced_columns_(std::move(referenced_columns)),
      bound_consts_(std::move(bound_consts)) {}
JitBranchlessProgram::JitBranchlessProgram(JitBranchlessProgram&&) noexcept =
    default;
JitBranchlessProgram& JitBranchlessProgram::operator=(
    JitBranchlessProgram&&) noexcept = default;
JitBranchlessProgram::~JitBranchlessProgram() = default;

std::optional<JitBranchlessProgram> JitBranchlessProgram::Compile(
    const BytecodeProgram& program, const Schema& schema) {
  return Compile(program, schema, {});
}

std::optional<JitBranchlessProgram> JitBranchlessProgram::Compile(
    const BytecodeProgram& program, const Schema& schema,
    std::span<const JitColumnEncodingSpec> column_encodings) {
#ifndef TINYLAMB_HAS_LLVM
  (void)program;
  (void)schema;
  (void)column_encodings;
  return std::nullopt;
#else
  std::optional<ValidatedProgram> validated =
      ValidateForBranchlessJit(program, schema, column_encodings);
  if (!validated) {
    return std::nullopt;
  }
  std::vector<uint16_t> refs = validated->referenced_columns;
  std::vector<int64_t> bound_consts = validated->bound_consts;
  const bool used_const_pool = validated->use_const_pool;
  const std::string cache_key = validated->cache_key;

  bool cache_hit = false;
  auto impl = branchless_program_cache.GetOrCompile(
      cache_key,
      [&]() -> BranchlessImplPtr {
#if defined(__APPLE__) && defined(__aarch64__)
        if (CanUseTpdeArm64(*validated)) {
          ValidatedProgram tpde_spec = *validated;
          if (BranchlessImplPtr tpde_impl =
                  TryCompileTpdeArm64(std::move(tpde_spec))) {
            return tpde_impl;
          }
        }
#endif
        // On-demand LLVM compilation (JIT-07): store the validated spec now
        // and compile only the exact (nullable, filter, checked) variant
        // actually invoked at runtime instead of eagerly O3-compiling 4..8
        // variants up front.
        auto lazy_impl = std::make_shared<Impl>();
        lazy_impl->spec = std::move(*validated);
        return lazy_impl;
      },
      [](const BranchlessImplPtr& p) {
        return p ? p->charged_bytes_.load(std::memory_order_relaxed) : 0;
      },
      &cache_hit);
  if (!impl) {
    return std::nullopt;
  }
  if (used_const_pool) {
    if (cache_hit) {
      g_fast_compose_stencil_hits.fetch_add(1, std::memory_order_relaxed);
    } else {
      g_fast_compose_stencil_misses.fetch_add(1, std::memory_order_relaxed);
    }
  }
  return JitBranchlessProgram(std::move(impl), std::move(refs),
                              std::move(bound_consts));
#endif
}

std::optional<JitBranchlessProgram> JitBranchlessProgram::TryCompile(
    const Expression& expr, const Schema& schema) {
  return TryCompile(expr, schema, {});
}

std::optional<JitBranchlessProgram> JitBranchlessProgram::TryCompile(
    const Expression& expr, const Schema& schema,
    std::span<const JitColumnEncodingSpec> column_encodings) {
  if (!expr) {
    return std::nullopt;
  }
  std::optional<BytecodeProgram> bc = BytecodeCompiler::Compile(expr, schema);
  if (!bc) {
    return std::nullopt;
  }
  return Compile(*bc, schema, column_encodings);
}

const std::vector<uint16_t>& JitBranchlessProgram::ReferencedColumns()
    const noexcept {
  return referenced_columns_;
}

const std::vector<JitColumnEncodingSpec>&
JitBranchlessProgram::ColumnEncodings() const noexcept {
  static const std::vector<JitColumnEncodingSpec> kEmpty;
  return impl_ ? impl_->spec.column_encodings : kEmpty;
}

double JitBranchlessProgram::CompileMilliseconds() const noexcept {
  return impl_ ? static_cast<double>(
                     impl_->compile_ns_.load(std::memory_order_relaxed)) /
                     1e6
               : 0.0;
}

size_t JitBranchlessProgram::CompiledVariantCountForTest() const noexcept {
  return impl_ ? impl_->compiled_variants_.load(std::memory_order_relaxed) : 0;
}

// Lean proofs: lean/TinylambOpt/BranchlessJitCodegen.lean
//   (`zonemap_interval_mul_4corners_sound`,
//    `zonemap_interval_add_sub_abs_neg_sound`)
bool JitBranchlessProgram::ProveOverflowFree(
    std::span<const JitColumnInput> columns) const {
  if (!impl_) {
    return false;
  }
  const ValidatedProgram& spec = impl_->spec;
  if (columns.size() != spec.referenced_columns.size()) {
    return false;
  }
  if (!spec.has_fallible_ops) {
    return true;
  }

  const size_t n = spec.instructions.size();
  std::vector<AbstractEdge> edges;
  edges.push_back({.target = 0, .may_be_active = true, .stk = {}});

  for (size_t pc = 0; pc < n; ++pc) {
    if (spec.depths[pc] == ValidatedProgram::kUnreached) {
      continue;
    }
    bool active = false;
    std::vector<AbstractSlot> stk(spec.depths[pc]);
    bool first = true;
    std::vector<AbstractEdge> rem;
    rem.reserve(edges.size());
    for (auto& e : edges) {
      if (e.target == pc) {
        if (!e.may_be_active) {
          continue;
        }
        active = true;
        if (first) {
          stk = std::move(e.stk);
          first = false;
        } else {
          for (size_t s = 0; s < stk.size(); ++s) {
            stk[s] = MergeAbstractSlot(stk[s], e.stk[s]);
          }
        }
      } else {
        rem.push_back(std::move(e));
      }
    }
    edges = std::move(rem);
    if (!active) {
      continue;
    }

    const BytecodeInstruction& inst = spec.instructions[pc];
    switch (inst.opcode) {
      case BytecodeOp::kLoadColumn: {
        const JitColumnInput& col = columns[spec.inst_dense_col[pc]];
        AbstractSlot slot{};
        if (col.has_bounds && col.min_value <= col.max_value) {
          slot = {.may_be_nonnull = true,
                  .may_be_null = col.has_nulls,
                  .lo = col.min_value,
                  .hi = col.max_value};
        } else if (col.encoding == JitColumnEncoding::kConstant ||
                   (col.encoding == JitColumnEncoding::kForBitPack &&
                    col.bit_width == 0)) {
          slot = {.may_be_nonnull = true,
                  .may_be_null = col.has_nulls,
                  .lo = col.base_value,
                  .hi = col.base_value};
        } else if (col.encoding == JitColumnEncoding::kForBitPack &&
                   col.bit_width < 63) {
          const platform::Int128 max_delta =
              (platform::Int128{1} << col.bit_width) - 1;
          const platform::Int128 hi =
              static_cast<platform::Int128>(col.base_value) + max_delta;
          if (FitsI64(hi)) {
            slot = {.may_be_nonnull = true,
                    .may_be_null = col.has_nulls,
                    .lo = col.base_value,
                    .hi = static_cast<int64_t>(hi)};
          } else {
            slot = {.may_be_nonnull = true,
                    .may_be_null = col.has_nulls,
                    .lo = std::numeric_limits<int64_t>::min(),
                    .hi = std::numeric_limits<int64_t>::max()};
          }
        } else if (!col.has_bounds && col.has_nulls) {
          // Unbounded or all-null: must conservatively assume full INT64 range
          // unless caller provided bounds.
          slot = {.may_be_nonnull = true,
                  .may_be_null = true,
                  .lo = std::numeric_limits<int64_t>::min(),
                  .hi = std::numeric_limits<int64_t>::max()};
        } else {
          slot = {.may_be_nonnull = true,
                  .may_be_null = col.has_nulls,
                  .lo = std::numeric_limits<int64_t>::min(),
                  .hi = std::numeric_limits<int64_t>::max()};
        }
        stk.push_back(slot);
        edges.push_back(
            {.target = pc + 1, .may_be_active = true, .stk = std::move(stk)});
        break;
      }
      case BytecodeOp::kLoadConstant: {
        const Value& c = spec.constants[inst.operand];
        if (c.IsNull()) {
          stk.push_back(
              {.may_be_nonnull = false, .may_be_null = true, .lo = 0, .hi = 0});
        } else {
          const int64_t val = spec.use_const_pool
                                  ? bound_consts_[spec.inst_const_slot[pc]]
                                  : c.value.int_value;
          stk.push_back({.may_be_nonnull = true,
                         .may_be_null = false,
                         .lo = val,
                         .hi = val});
        }
        edges.push_back(
            {.target = pc + 1, .may_be_active = true, .stk = std::move(stk)});
        break;
      }
      case BytecodeOp::kPop:
        stk.erase(stk.end() - 1 - static_cast<std::ptrdiff_t>(inst.operand));
        edges.push_back(
            {.target = pc + 1, .may_be_active = true, .stk = std::move(stk)});
        break;
      case BytecodeOp::kDup:
        stk.push_back(stk[stk.size() - 1 - inst.operand]);
        edges.push_back(
            {.target = pc + 1, .may_be_active = true, .stk = std::move(stk)});
        break;
      case BytecodeOp::kJump:
        edges.push_back({.target = pc + static_cast<size_t>(inst.jump_target),
                         .may_be_active = true,
                         .stk = std::move(stk)});
        break;
      case BytecodeOp::kJumpIfFalse:
      case BytecodeOp::kJumpIfTrue: {
        // Lean proof:
        //   lean/TinylambOpt/ResearchProofs/JitFrontiers/RelationalGuards/
        //     (Goal_CorrelatedSub_DeadEdge, Goal_CorrelatedSub_OmitOverflow)
        // Prune statically unreachable jump/fallthrough edges so dead fallible
        // branches do not block the unchecked `nsw` SIMD fast path.
        const AbstractSlot& top = stk.back();
        const bool may_be_true =
            top.may_be_nonnull && (top.lo != 0 || top.hi != 0);
        const bool may_be_false =
            top.may_be_nonnull && (top.lo <= 0 && 0 <= top.hi);
        const bool may_jump =
            inst.opcode == BytecodeOp::kJumpIfTrue ? may_be_true : may_be_false;
        const bool may_fall =
            top.may_be_null ||
            (inst.opcode == BytecodeOp::kJumpIfTrue ? may_be_false
                                                    : may_be_true);
        if (may_jump) {
          std::vector<AbstractSlot> taken = stk;
          const int64_t norm = inst.opcode == BytecodeOp::kJumpIfTrue ? 1 : 0;
          taken.back() = {.may_be_nonnull = true,
                          .may_be_null = false,
                          .lo = norm,
                          .hi = norm};
          edges.push_back({.target = pc + static_cast<size_t>(inst.jump_target),
                           .may_be_active = true,
                           .stk = std::move(taken)});
        }
        if (may_fall) {
          edges.push_back(
              {.target = pc + 1, .may_be_active = true, .stk = std::move(stk)});
        }
        break;
      }
      case BytecodeOp::kJumpIfNotNull: {
        std::vector<AbstractSlot> taken = stk;
        taken.back().may_be_null = false;
        if (taken.back().may_be_nonnull) {
          edges.push_back({.target = pc + static_cast<size_t>(inst.jump_target),
                           .may_be_active = true,
                           .stk = std::move(taken)});
        }
        if (stk.back().may_be_null) {
          stk.back() = {
              .may_be_nonnull = false, .may_be_null = true, .lo = 0, .hi = 0};
          edges.push_back(
              {.target = pc + 1, .may_be_active = true, .stk = std::move(stk)});
        }
        break;
      }
      case BytecodeOp::kAbs: {
        const AbstractSlot child = stk.back();
        if (child.may_be_nonnull) {
          if (child.lo == std::numeric_limits<int64_t>::min()) {
            return false;
          }
          const int64_t a = child.lo < 0 ? -child.lo : child.lo;
          const int64_t b = child.hi < 0 ? -child.hi : child.hi;
          const int64_t new_hi = std::max(a, b);
          const int64_t new_lo =
              (child.lo <= 0 && 0 <= child.hi) ? 0 : std::min(a, b);
          stk.back() = {.may_be_nonnull = true,
                        .may_be_null = child.may_be_null,
                        .lo = new_lo,
                        .hi = new_hi};
        }
        edges.push_back(
            {.target = pc + 1, .may_be_active = true, .stk = std::move(stk)});
        break;
      }
      case BytecodeOp::kUnaryInt64: {
        const AbstractSlot child = stk.back();
        if (inst.unary == UnaryOperation::kMinus) {
          if (child.may_be_nonnull) {
            if (child.lo == std::numeric_limits<int64_t>::min()) {
              return false;
            }
            stk.back() = {.may_be_nonnull = true,
                          .may_be_null = child.may_be_null,
                          .lo = -child.hi,
                          .hi = -child.lo};
          }
        } else if (inst.unary == UnaryOperation::kBitwiseNot) {
          if (child.may_be_nonnull) {
            stk.back() = {.may_be_nonnull = true,
                          .may_be_null = child.may_be_null,
                          .lo = ~child.hi,
                          .hi = ~child.lo};
          }
        } else if (inst.unary == UnaryOperation::kNot) {
          if (child.may_be_nonnull) {
            const bool always_zero = (child.lo == 0 && child.hi == 0);
            const bool always_nonzero = (child.lo > 0 || child.hi < 0);
            stk.back() = {.may_be_nonnull = true,
                          .may_be_null = child.may_be_null,
                          .lo = always_zero ? 1 : 0,
                          .hi = always_nonzero ? 0 : 1};
          }
        } else if (inst.unary == UnaryOperation::kIsNull) {
          stk.back() = {.may_be_nonnull = true,
                        .may_be_null = false,
                        .lo = child.may_be_nonnull ? 0 : 1,
                        .hi = child.may_be_null ? 1 : 0};
        } else if (inst.unary == UnaryOperation::kIsNotNull) {
          stk.back() = {.may_be_nonnull = true,
                        .may_be_null = false,
                        .lo = child.may_be_null ? 0 : 1,
                        .hi = child.may_be_nonnull ? 1 : 0};
        } else {
          // IS [NOT] TRUE/FALSE: always non-null boolean [0, 1].
          stk.back() = {
              .may_be_nonnull = true, .may_be_null = false, .lo = 0, .hi = 1};
        }
        edges.push_back(
            {.target = pc + 1, .may_be_active = true, .stk = std::move(stk)});
        break;
      }
      case BytecodeOp::kBinaryInt64: {
        const AbstractSlot right = stk.back();
        stk.pop_back();
        const AbstractSlot left = stk.back();
        stk.pop_back();
        const bool both_nonnull = left.may_be_nonnull && right.may_be_nonnull;
        const bool res_may_null = left.may_be_null || right.may_be_null;
        AbstractSlot res{};
        switch (inst.binary) {
          case BinaryOperation::kAdd:
            if (both_nonnull) {
              const platform::Int128 lo =
                  static_cast<platform::Int128>(left.lo) + right.lo;
              const platform::Int128 hi =
                  static_cast<platform::Int128>(left.hi) + right.hi;
              if (!FitsI64(lo) || !FitsI64(hi)) {
                return false;
              }
              res = {.may_be_nonnull = true,
                     .may_be_null = res_may_null,
                     .lo = static_cast<int64_t>(lo),
                     .hi = static_cast<int64_t>(hi)};
            } else {
              res = {.may_be_nonnull = false, .may_be_null = true};
            }
            break;
          case BinaryOperation::kSubtract:
            if (both_nonnull) {
              const platform::Int128 lo =
                  static_cast<platform::Int128>(left.lo) - right.hi;
              const platform::Int128 hi =
                  static_cast<platform::Int128>(left.hi) - right.lo;
              if (!FitsI64(lo) || !FitsI64(hi)) {
                return false;
              }
              res = {.may_be_nonnull = true,
                     .may_be_null = res_may_null,
                     .lo = static_cast<int64_t>(lo),
                     .hi = static_cast<int64_t>(hi)};
            } else {
              res = {.may_be_nonnull = false, .may_be_null = true};
            }
            break;
          case BinaryOperation::kMultiply:
            if (both_nonnull) {
              const platform::Int128 c0 =
                  static_cast<platform::Int128>(left.lo) * right.lo;
              const platform::Int128 c1 =
                  static_cast<platform::Int128>(left.lo) * right.hi;
              const platform::Int128 c2 =
                  static_cast<platform::Int128>(left.hi) * right.lo;
              const platform::Int128 c3 =
                  static_cast<platform::Int128>(left.hi) * right.hi;
              const platform::Int128 mn = std::min({c0, c1, c2, c3});
              const platform::Int128 mx = std::max({c0, c1, c2, c3});
              if (!FitsI64(mn) || !FitsI64(mx)) {
                return false;
              }
              res = {.may_be_nonnull = true,
                     .may_be_null = res_may_null,
                     .lo = static_cast<int64_t>(mn),
                     .hi = static_cast<int64_t>(mx)};
            } else {
              res = {.may_be_nonnull = false, .may_be_null = true};
            }
            break;
          case BinaryOperation::kModulo:
            if (both_nonnull) {
              // Divisor must strictly exclude 0, and exclude -1 if left can be
              // INT64_MIN.
              if (right.lo <= 0 && 0 <= right.hi) {
                return false;
              }
              if (left.lo == std::numeric_limits<int64_t>::min() &&
                  right.lo <= -1 && -1 <= right.hi) {
                return false;
              }
              const auto abs_u64 = [](int64_t v) -> uint64_t {
                return v < 0 ? (uint64_t{0} - static_cast<uint64_t>(v))
                             : static_cast<uint64_t>(v);
              };
              const uint64_t max_abs_div =
                  std::max(abs_u64(right.lo), abs_u64(right.hi));
              // |a % b| <= |b| - 1; for b = INT64_MIN (|b| = 2^63), the
              // remainder magnitude can reach INT64_MAX.
              const uint64_t bound_u64 =
                  max_abs_div > 0 ? (max_abs_div - 1) : 0;
              const int64_t bound = static_cast<int64_t>(std::min<uint64_t>(
                  bound_u64,
                  static_cast<uint64_t>(std::numeric_limits<int64_t>::max())));
              res = {.may_be_nonnull = true,
                     .may_be_null = res_may_null,
                     .lo = left.lo < 0 ? -bound : 0,
                     .hi = left.hi > 0 ? bound : 0};
            } else {
              res = {.may_be_nonnull = false, .may_be_null = true};
            }
            break;
          case BinaryOperation::kEquals:
          case BinaryOperation::kNotEquals:
          case BinaryOperation::kLessThan:
          case BinaryOperation::kLessThanEquals:
          case BinaryOperation::kGreaterThan:
          case BinaryOperation::kGreaterThanEquals: {
            // Lean proof:
            //   lean/TinylambOpt/ResearchProofs/JitFrontiers/RelationalGuards/
            //     (Goal_CorrelatedSub_FoldCompare, Goal_CorrelatedSub_DeadEdge)
            // Fold comparisons whose intervals statically prove constant 0 or 1
            // so downstream kJumpIfFalse/True prunes dead fallible branches.
            if (!both_nonnull) {
              res = {.may_be_nonnull = false, .may_be_null = true};
            } else {
              bool always_true = false;
              bool always_false = false;
              switch (inst.binary) {
                case BinaryOperation::kEquals:
                  always_true = (left.lo == left.hi && right.lo == right.hi &&
                                 left.lo == right.lo);
                  always_false = (left.hi < right.lo || right.hi < left.lo);
                  break;
                case BinaryOperation::kNotEquals:
                  always_true = (left.hi < right.lo || right.hi < left.lo);
                  always_false = (left.lo == left.hi && right.lo == right.hi &&
                                  left.lo == right.lo);
                  break;
                case BinaryOperation::kLessThan:
                  always_true = (left.hi < right.lo);
                  always_false = (left.lo >= right.hi);
                  break;
                case BinaryOperation::kLessThanEquals:
                  always_true = (left.hi <= right.lo);
                  always_false = (left.lo > right.hi);
                  break;
                case BinaryOperation::kGreaterThan:
                  always_true = (left.lo > right.hi);
                  always_false = (left.hi <= right.lo);
                  break;
                case BinaryOperation::kGreaterThanEquals:
                  always_true = (left.lo >= right.hi);
                  always_false = (left.hi < right.lo);
                  break;
                default:
                  break;
              }
              res = {.may_be_nonnull = true,
                     .may_be_null = res_may_null,
                     .lo = always_true ? 1 : 0,
                     .hi = always_false ? 0 : 1};
            }
            break;
          }
          case BinaryOperation::kIsDistinctFrom:
          case BinaryOperation::kIsNotDistinctFrom:
            res = {
                .may_be_nonnull = true, .may_be_null = false, .lo = 0, .hi = 1};
            break;
          default:
            res = {.may_be_nonnull = true,
                   .may_be_null = res_may_null,
                   .lo = 0,
                   .hi = 1};
            break;
        }
        stk.push_back(res);
        edges.push_back(
            {.target = pc + 1, .may_be_active = true, .stk = std::move(stk)});
        break;
      }
      case BytecodeOp::kInt64InRange: {
        const AbstractSlot child = stk.back();
        int64_t lo = 0;
        int64_t hi = 0;
        if (spec.use_const_pool) {
          const uint32_t slot = spec.inst_const_slot[pc];
          lo = bound_consts_[slot];
          hi = static_cast<int64_t>(
              static_cast<uint64_t>(lo) +
              static_cast<uint64_t>(bound_consts_[slot + 1]));
        } else {
          const Int64RangeSpec& rspec = spec.int64_ranges[inst.operand];
          lo = rspec.lo;
          hi = rspec.hi;
        }
        if (!child.may_be_nonnull) {
          stk.back() = {.may_be_nonnull = false, .may_be_null = true};
        } else {
          const bool always_in = (child.lo >= lo && child.hi <= hi);
          const bool always_out = (child.hi < lo || child.lo > hi);
          stk.back() = {.may_be_nonnull = true,
                        .may_be_null = child.may_be_null,
                        .lo = always_in ? 1 : 0,
                        .hi = always_out ? 0 : 1};
        }
        edges.push_back(
            {.target = pc + 1, .may_be_active = true, .stk = std::move(stk)});
        break;
      }
      case BytecodeOp::kDivInt64Const: {
        const AbstractSlot child = stk.back();
        ReciprocalDivModSpec rspec{};
        if (spec.use_const_pool) {
          const uint32_t slot = spec.inst_const_slot[pc];
          rspec.recip = static_cast<uint64_t>(bound_consts_[slot]);
          rspec.abs_d = static_cast<uint64_t>(bound_consts_[slot + 1]);
          rspec.divisor = bound_consts_[slot + 2] != 0
                              ? static_cast<int64_t>(uint64_t{0} - rspec.abs_d)
                              : static_cast<int64_t>(rspec.abs_d);
        } else {
          rspec = spec.reciprocals[inst.operand];
        }
        if (child.may_be_nonnull) {
          const int64_t q0 = rspec.Div(child.lo);
          const int64_t q1 = rspec.Div(child.hi);
          stk.back() = {.may_be_nonnull = true,
                        .may_be_null = child.may_be_null,
                        .lo = std::min(q0, q1),
                        .hi = std::max(q0, q1)};
        } else {
          stk.back() = {.may_be_nonnull = false, .may_be_null = true};
        }
        edges.push_back(
            {.target = pc + 1, .may_be_active = true, .stk = std::move(stk)});
        break;
      }
      case BytecodeOp::kModInt64Const: {
        const AbstractSlot child = stk.back();
        const uint64_t abs_d =
            spec.use_const_pool
                ? static_cast<uint64_t>(
                      bound_consts_[spec.inst_const_slot[pc] + 1])
                : spec.reciprocals[inst.operand].abs_d;
        if (child.may_be_nonnull) {
          const uint64_t rem_bound = std::min<uint64_t>(
              abs_d - 1,
              static_cast<uint64_t>(std::numeric_limits<int64_t>::max()));
          const auto bound = static_cast<int64_t>(rem_bound);
          stk.back() = {.may_be_nonnull = true,
                        .may_be_null = child.may_be_null,
                        .lo = child.lo < 0 ? -bound : 0,
                        .hi = child.hi > 0 ? bound : 0};
        } else {
          stk.back() = {.may_be_nonnull = false, .may_be_null = true};
        }
        edges.push_back(
            {.target = pc + 1, .may_be_active = true, .stk = std::move(stk)});
        break;
      }
      default:
        return false;
    }
  }
  return true;
}

namespace {

// Lean proof:
//   lean/TinylambOpt/ResearchProofs/JitFrontiers/VectorMemory/
//     (ForwardCopy.DisjointDistance)
// Verifies two half-open byte intervals `[a, a + a_bytes)` and
// `[b, b + b_bytes)` are disjoint so LLVM `noalias` preconditions hold.
bool ByteSpansOverlap(const void* a, size_t a_bytes, const void* b,
                      size_t b_bytes) noexcept {
  if (a == nullptr || b == nullptr || a_bytes == 0 || b_bytes == 0) {
    return false;
  }
  const auto a0 = reinterpret_cast<uintptr_t>(a);
  const auto b0 = reinterpret_cast<uintptr_t>(b);
  const uintptr_t a1 = a0 + a_bytes;
  const uintptr_t b1 = b0 + b_bytes;
  return a0 < b1 && b0 < a1;
}

bool ValidateRuntimeColumns(
    std::span<const JitColumnEncodingSpec> expected_encodings,
    std::span<const JitColumnInput> columns) noexcept {
  if (columns.size() != expected_encodings.size()) {
    return false;
  }
  for (size_t u = 0; u < columns.size(); ++u) {
    const JitColumnInput& col = columns[u];
    const JitColumnEncodingSpec& expected = expected_encodings[u];
    if (col.encoding != expected.encoding) {
      return false;
    }
    if (!expected.has_nulls && col.has_nulls) {
      return false;
    }
    if (col.has_nulls && col.nulls == nullptr) {
      return false;
    }
    switch (col.encoding) {
      case JitColumnEncoding::kFlat:
        if (col.values == nullptr) {
          return false;
        }
        break;
      case JitColumnEncoding::kConstant:
        break;
      case JitColumnEncoding::kForBitPack:
        if (col.bit_width != expected.bit_width) {
          return false;
        }
        if (col.bit_width > 0 && col.packed_codes == nullptr) {
          return false;
        }
        break;
      case JitColumnEncoding::kDictInt64:
        if (col.bit_width != expected.bit_width) {
          return false;
        }
        if (col.bit_width > 0 && col.packed_codes == nullptr) {
          return false;
        }
        if (col.dict_size > 0 && col.dict_values == nullptr) {
          return false;
        }
        break;
    }
  }
  return true;
}

bool ValidateRuntimeColumns(const ValidatedProgram& spec,
                            std::span<const JitColumnInput> columns) noexcept {
  return ValidateRuntimeColumns(spec.column_encodings, columns);
}

bool InputColumnOverlaps(const JitColumnInput& col, size_t count,
                         const void* out_ptr, size_t out_bytes) noexcept {
  if (col.has_nulls && ByteSpansOverlap(col.nulls, count, out_ptr, out_bytes)) {
    return true;
  }
  switch (col.encoding) {
    case JitColumnEncoding::kFlat:
      return ByteSpansOverlap(col.values, count * sizeof(int64_t), out_ptr,
                              out_bytes);
    case JitColumnEncoding::kConstant:
      return false;
    case JitColumnEncoding::kForBitPack:
      if (col.bit_width > 0) {
        const size_t packed_bytes =
            ((count * static_cast<size_t>(col.bit_width)) + 7U) / 8U;
        return ByteSpansOverlap(col.packed_codes, packed_bytes, out_ptr,
                                out_bytes);
      }
      return false;
    case JitColumnEncoding::kDictInt64:
      if (col.bit_width > 0) {
        const size_t packed_bytes =
            ((count * static_cast<size_t>(col.bit_width)) + 7U) / 8U;
        if (ByteSpansOverlap(col.packed_codes, packed_bytes, out_ptr,
                             out_bytes)) {
          return true;
        }
      }
      if (col.dict_size > 0) {
        return ByteSpansOverlap(
            col.dict_values,
            static_cast<size_t>(col.dict_size) * sizeof(int64_t), out_ptr,
            out_bytes);
      }
      return false;
  }
  return false;
}

void FillColDescs(std::span<const JitColumnEncodingSpec> expected_encodings,
                  std::span<const JitColumnInput> columns, size_t row_offset,
                  bool any_input_nulls,
                  JitBranchlessProgram::Impl::CompiledColDesc* out) noexcept {
  for (size_t u = 0; u < columns.size(); ++u) {
    const JitColumnInput& col = columns[u];
    auto& desc = out[u];
    desc = {};
    switch (col.encoding) {
      case JitColumnEncoding::kFlat:
        desc.data_ptr = col.values + row_offset;
        break;
      case JitColumnEncoding::kConstant:
        desc.base_or_dict_size = col.base_value;
        break;
      case JitColumnEncoding::kForBitPack:
        if (col.bit_width > 0) {
          desc.data_ptr =
              col.packed_codes +
              ((row_offset * static_cast<size_t>(col.bit_width)) / 8U);
        }
        desc.base_or_dict_size = col.base_value;
        break;
      case JitColumnEncoding::kDictInt64:
        if (col.bit_width > 0) {
          desc.data_ptr =
              col.packed_codes +
              ((row_offset * static_cast<size_t>(col.bit_width)) / 8U);
        }
        desc.dict_ptr = col.dict_size > 0 ? col.dict_values : &kDummyDictZero;
        desc.base_or_dict_size = static_cast<int64_t>(col.dict_size);
        break;
    }
    if (any_input_nulls && expected_encodings[u].has_nulls) {
      desc.nulls_ptr =
          col.has_nulls ? (col.nulls + row_offset) : kZeroNullSlice.data();
    }
  }
}

void FillColDescs(const ValidatedProgram& spec,
                  std::span<const JitColumnInput> columns, size_t row_offset,
                  bool any_input_nulls,
                  JitBranchlessProgram::Impl::CompiledColDesc* out) noexcept {
  FillColDescs(spec.column_encodings, columns, row_offset, any_input_nulls,
               out);
}

}  // namespace

TINYLAMB_JIT_CALL_BOUNDARY
bool JitBranchlessProgram::Evaluate(std::span<const JitColumnInput> columns,
                                    size_t count, int64_t* out_values,
                                    uint8_t* out_nulls, bool* out_has_any_null,
                                    bool* out_used_unchecked) const {
  if (!impl_ || columns.size() != impl_->spec.referenced_columns.size()) {
    return false;
  }
  if (count == 0) {
    if (out_has_any_null != nullptr) {
      *out_has_any_null = false;
    }
    if (out_used_unchecked != nullptr) {
      *out_used_unchecked = true;
    }
    return true;
  }
  if (!ValidateRuntimeColumns(impl_->spec, columns)) {
    return false;
  }
  if (out_values == nullptr || out_nulls == nullptr) {
    return false;
  }
  const size_t val_bytes = count * sizeof(int64_t);
  if (ByteSpansOverlap(out_values, val_bytes, out_nulls, count)) {
    return false;
  }
  for (const JitColumnInput& col : columns) {
    if (InputColumnOverlaps(col, count, out_values, val_bytes) ||
        InputColumnOverlaps(col, count, out_nulls, count)) {
      return false;
    }
  }

  bool any_input_nulls = false;
  for (const JitColumnInput& col : columns) {
    if (col.has_nulls) {
      any_input_nulls = true;
      break;
    }
  }
  const bool unchecked = ProveOverflowFree(columns);
  if (out_used_unchecked != nullptr) {
    *out_used_unchecked = unchecked;
  }

  std::array<Impl::CompiledColDesc, kMaxJitReferencedColumns> descs{};
  const int64_t* const_pool =
      bound_consts_.empty() ? nullptr : bound_consts_.data();

  if (!any_input_nulls) {
    const auto fn = reinterpret_cast<Impl::EvalFn>(impl_->EnsureVariant(
        /*nullable_cols=*/false, /*filter_only=*/false,
        /*checked=*/!unchecked));
    if (fn == nullptr) {
      return false;
    }
    FillColDescs(impl_->spec, columns, 0, false, descs.data());
    uint8_t any_null = 0;
    uint8_t any_err = 0;
    fn(descs.data(), static_cast<uint64_t>(count), const_pool, out_values,
       out_nulls, &any_null, &any_err);
    if (out_has_any_null != nullptr) {
      *out_has_any_null = any_null != 0;
    }
    return any_err == 0;
  }

  const auto fn = reinterpret_cast<Impl::EvalFn>(impl_->EnsureVariant(
      /*nullable_cols=*/true, /*filter_only=*/false, /*checked=*/!unchecked));
  if (fn == nullptr) {
    return false;
  }
  bool accumulated_null = false;
  size_t offset = 0;
  while (offset < count) {
    const size_t slice = std::min(count - offset, kZeroNullSliceRows);
    FillColDescs(impl_->spec, columns, offset, true, descs.data());
    uint8_t slice_null = 0;
    uint8_t slice_err = 0;
    fn(descs.data(), static_cast<uint64_t>(slice), const_pool,
       out_values + offset, out_nulls + offset, &slice_null, &slice_err);
    if (slice_err != 0) {
      return false;
    }
    accumulated_null = accumulated_null || (slice_null != 0);
    offset += slice;
  }
  if (out_has_any_null != nullptr) {
    *out_has_any_null = accumulated_null;
  }
  return true;
}

TINYLAMB_JIT_CALL_BOUNDARY
bool JitBranchlessProgram::Filter(std::span<const JitColumnInput> columns,
                                  size_t count, uint8_t* out_keep,
                                  bool* out_used_unchecked) const {
  if (!impl_ || columns.size() != impl_->spec.referenced_columns.size()) {
    return false;
  }
  if (count == 0) {
    if (out_used_unchecked != nullptr) {
      *out_used_unchecked = true;
    }
    return true;
  }
  if (!ValidateRuntimeColumns(impl_->spec, columns)) {
    return false;
  }
  for (const JitColumnInput& col : columns) {
    if (InputColumnOverlaps(col, count, out_keep, count)) {
      return false;
    }
  }

  bool any_input_nulls = false;
  for (const JitColumnInput& col : columns) {
    if (col.has_nulls) {
      any_input_nulls = true;
      break;
    }
  }
  const bool unchecked = ProveOverflowFree(columns);
  if (out_used_unchecked != nullptr) {
    *out_used_unchecked = unchecked;
  }

  std::array<Impl::CompiledColDesc, kMaxJitReferencedColumns> descs{};
  const int64_t* const_pool =
      bound_consts_.empty() ? nullptr : bound_consts_.data();

  if (!any_input_nulls) {
    const auto fn = reinterpret_cast<Impl::FilterFn>(impl_->EnsureVariant(
        /*nullable_cols=*/false, /*filter_only=*/true, /*checked=*/!unchecked));
    if (fn == nullptr) {
      return false;
    }
    FillColDescs(impl_->spec, columns, 0, false, descs.data());
    uint8_t any_err = 0;
    fn(descs.data(), static_cast<uint64_t>(count), const_pool, out_keep,
       &any_err);
    return any_err == 0;
  }

  const auto fn = reinterpret_cast<Impl::FilterFn>(impl_->EnsureVariant(
      /*nullable_cols=*/true, /*filter_only=*/true, /*checked=*/!unchecked));
  if (fn == nullptr) {
    return false;
  }
  size_t offset = 0;
  while (offset < count) {
    const size_t slice = std::min(count - offset, kZeroNullSliceRows);
    FillColDescs(impl_->spec, columns, offset, true, descs.data());
    uint8_t slice_err = 0;
    fn(descs.data(), static_cast<uint64_t>(slice), const_pool,
       out_keep + offset, &slice_err);
    if (slice_err != 0) {
      return false;
    }
    offset += slice;
  }
  return true;
}

TINYLAMB_JIT_CALL_BOUNDARY
bool JitBranchlessProgram::FilterFirstMatch(
    std::span<const JitColumnInput> columns, size_t count,
    size_t* out_match_row, bool* out_used_unchecked) const {
  if (!impl_ || columns.size() != impl_->spec.referenced_columns.size() ||
      out_match_row == nullptr) {
    return false;
  }
  if (count == 0) {
    *out_match_row = 0;
    if (out_used_unchecked != nullptr) {
      *out_used_unchecked = true;
    }
    return true;
  }
  if (!ValidateRuntimeColumns(impl_->spec, columns)) {
    return false;
  }

  bool any_input_nulls = false;
  for (const JitColumnInput& col : columns) {
    if (col.has_nulls) {
      any_input_nulls = true;
      break;
    }
  }
  const bool unchecked = ProveOverflowFree(columns);
  if (out_used_unchecked != nullptr) {
    *out_used_unchecked = unchecked;
  }

  const auto fn = reinterpret_cast<Impl::FilterFn>(impl_->EnsureVariant(
      any_input_nulls, /*filter_only=*/true, /*checked=*/!unchecked));
  if (fn == nullptr) {
    return false;
  }

  std::array<Impl::CompiledColDesc, kMaxJitReferencedColumns> descs{};
  const int64_t* const_pool =
      bound_consts_.empty() ? nullptr : bound_consts_.data();
  constexpr size_t kBallotLanes = 64;
  std::array<uint8_t, kBallotLanes> keep_buf{};

  // Lean proof:
  //   lean/TinylambOpt/ResearchProofs/JitFrontiers/PredicateBallots_All.lean
  //     (LimitBeforeFault, TrapBallot, MaskedTruth)
  // Process 64-lane ballot slices sequentially: a fault in a slice before an
  // earlier confirmed match bails out cleanly so scalar evaluation picks the
  // exact earliest event (match vs fault).
  size_t offset = 0;
  while (offset < count) {
    const size_t slice = std::min(count - offset, kBallotLanes);
    FillColDescs(impl_->spec, columns, offset, any_input_nulls, descs.data());
    uint8_t slice_err = 0;
    fn(descs.data(), static_cast<uint64_t>(slice), const_pool, keep_buf.data(),
       &slice_err);
    if (slice_err != 0) {
      return false;
    }
    for (size_t i = 0; i < slice; ++i) {
      if (keep_buf[i] != 0) {
        *out_match_row = offset + i;
        return true;
      }
    }
    offset += slice;
  }
  *out_match_row = count;
  return true;
}

// ============================================================================
// Stage-Wide Fused LLVM ORC JIT Module (`JitStageProgram`)
// ============================================================================

static_assert(sizeof(JitStageAggState) == 40);
static_assert(offsetof(JitStageAggState, value) == 0);
static_assert(offsetof(JitStageAggState, count) == 8);
static_assert(offsetof(JitStageAggState, overflow) == 16);
static_assert(offsetof(JitStageAggState, min_prefix) == 24);
static_assert(offsetof(JitStageAggState, max_prefix) == 32);

namespace {

constexpr size_t kMaxStageOutputs = 32;

enum class StageMode : uint8_t {
  kFilterProject = 0,
  kFilterAggregate = 1,
};

struct ValidatedStage {
  StageMode mode{StageMode::kFilterProject};
  std::optional<ValidatedProgram> predicate;
  std::vector<ValidatedProgram> exprs;
  std::vector<JitStageAggKind> agg_kinds;
  std::vector<uint16_t> referenced_columns;
  std::vector<JitColumnEncodingSpec> column_encodings;
  std::vector<bool> col_used_in_pred;
  std::vector<uint16_t> pred_col_map;
  std::vector<std::vector<uint16_t>> expr_col_maps;
  std::string cache_key;
};

#ifdef TINYLAMB_HAS_LLVM
constexpr size_t kMaxStageCacheEntries = 128;

void AppendExprCacheKey(const ValidatedProgram& prog,
                        std::span<const uint16_t> col_map, std::string* key) {
  const size_t n = prog.instructions.size();
  for (size_t pc = 0; pc < n; ++pc) {
    if (prog.depths[pc] == ValidatedProgram::kUnreached) {
      continue;
    }
    const BytecodeInstruction& inst = prog.instructions[pc];
    key->append(std::to_string(pc));
    key->push_back('@');
    key->append(std::to_string(static_cast<uint32_t>(inst.opcode)));
    key->push_back(':');
    if (inst.opcode == BytecodeOp::kLoadColumn) {
      key->append(std::to_string(col_map[prog.inst_dense_col[pc]]));
    } else if (inst.opcode == BytecodeOp::kLoadConstant) {
      const Value& c = prog.constants[inst.operand];
      if (c.IsNull()) {
        key->append("N");
      } else {
        key->push_back('I');
        key->append(std::to_string(c.value.int_value));
      }
    } else if (inst.opcode == BytecodeOp::kInt64InRange) {
      const Int64RangeSpec& rspec = prog.int64_ranges[inst.operand];
      key->push_back('R');
      key->append(std::to_string(rspec.lo));
      key->push_back(',');
      key->append(std::to_string(rspec.hi));
    } else if (inst.opcode == BytecodeOp::kDivInt64Const ||
               inst.opcode == BytecodeOp::kModInt64Const) {
      const ReciprocalDivModSpec& rspec = prog.reciprocals[inst.operand];
      key->push_back(inst.opcode == BytecodeOp::kDivInt64Const ? 'D' : 'M');
      key->append(std::to_string(rspec.divisor));
    } else if (inst.opcode == BytecodeOp::kBinaryInt64) {
      key->append(std::to_string(static_cast<uint32_t>(inst.binary)));
    } else if (inst.opcode == BytecodeOp::kUnaryInt64) {
      key->append(std::to_string(static_cast<uint32_t>(inst.unary)));
    } else if (inst.opcode == BytecodeOp::kJump ||
               inst.opcode == BytecodeOp::kJumpIfNotNull) {
      key->append(std::to_string(inst.jump_target));
    } else if (inst.opcode == BytecodeOp::kJumpIfFalse ||
               inst.opcode == BytecodeOp::kJumpIfTrue) {
      key->append(std::to_string(inst.jump_target));
      key->push_back(',');
      key->append(std::to_string(inst.operand));
    } else if (inst.opcode == BytecodeOp::kPop ||
               inst.opcode == BytecodeOp::kDup) {
      key->append(std::to_string(inst.operand));
    }
    key->push_back(';');
  }
}

bool FinalizeStageColumnsAndKey(
    ValidatedStage* stage, const Schema& schema,
    std::span<const JitColumnEncodingSpec> schema_encodings) {
  if (!schema_encodings.empty() &&
      schema_encodings.size() != schema.ColumnCount()) {
    return false;
  }
  std::unordered_map<uint16_t, uint16_t> schema_to_stage;
  auto register_cols = [&](const ValidatedProgram& prog, bool in_pred,
                           std::vector<uint16_t>* out_map) -> bool {
    out_map->clear();
    out_map->reserve(prog.referenced_columns.size());
    for (uint16_t col_idx : prog.referenced_columns) {
      auto [it, inserted] = schema_to_stage.try_emplace(
          col_idx, static_cast<uint16_t>(stage->referenced_columns.size()));
      if (inserted) {
        if (stage->referenced_columns.size() >= kMaxJitReferencedColumns) {
          return false;
        }
        stage->referenced_columns.push_back(col_idx);
        stage->col_used_in_pred.push_back(in_pred);
      } else if (in_pred) {
        stage->col_used_in_pred[it->second] = true;
      }
      out_map->push_back(it->second);
    }
    return true;
  };

  if (stage->predicate.has_value()) {
    if (!register_cols(*stage->predicate, /*in_pred=*/true,
                       &stage->pred_col_map)) {
      return false;
    }
  }
  stage->expr_col_maps.resize(stage->exprs.size());
  for (size_t j = 0; j < stage->exprs.size(); ++j) {
    if (!stage->exprs[j].instructions.empty()) {
      if (!register_cols(stage->exprs[j], /*in_pred=*/false,
                         &stage->expr_col_maps[j])) {
        return false;
      }
    }
  }

  stage->column_encodings.reserve(stage->referenced_columns.size());
  for (uint16_t col_idx : stage->referenced_columns) {
    JitColumnEncodingSpec spec{};
    if (!schema_encodings.empty()) {
      spec = schema_encodings[col_idx];
    }
    switch (spec.encoding) {
      case JitColumnEncoding::kFlat:
      case JitColumnEncoding::kConstant:
        spec.bit_width = 64;
        break;
      case JitColumnEncoding::kForBitPack:
      case JitColumnEncoding::kDictInt64:
        if (spec.bit_width > 64) {
          return false;
        }
        break;
      default:
        return false;
    }
    stage->column_encodings.push_back(spec);
  }

  std::string key;
  key.reserve(256);
  key.append(stage->mode == StageMode::kFilterProject ? "FP;" : "FA;");
  key.append("cols=");
  key.append(std::to_string(stage->referenced_columns.size()));
  key.append(";enc=");
  for (size_t u = 0; u < stage->column_encodings.size(); ++u) {
    if (u > 0) {
      key.push_back(',');
    }
    const JitColumnEncodingSpec& es = stage->column_encodings[u];
    key.append(std::to_string(static_cast<uint32_t>(es.encoding)));
    key.push_back(':');
    key.append(std::to_string(static_cast<uint32_t>(es.bit_width)));
    key.push_back(':');
    key.push_back(es.has_nulls ? '1' : '0');
  }
  key.append(stage->predicate.has_value() ? ";P=1;" : ";P=0;");
  if (stage->predicate.has_value()) {
    AppendExprCacheKey(*stage->predicate, stage->pred_col_map, &key);
  }
  if (stage->mode == StageMode::kFilterProject) {
    key.append("|O=");
    key.append(std::to_string(stage->exprs.size()));
    key.push_back(';');
    for (size_t j = 0; j < stage->exprs.size(); ++j) {
      key.append("#");
      key.append(std::to_string(j));
      key.push_back(':');
      AppendExprCacheKey(stage->exprs[j], stage->expr_col_maps[j], &key);
    }
  } else {
    key.append("|A=");
    key.append(std::to_string(stage->agg_kinds.size()));
    key.push_back(';');
    for (size_t a = 0; a < stage->agg_kinds.size(); ++a) {
      key.append("#");
      key.append(std::to_string(static_cast<uint32_t>(stage->agg_kinds[a])));
      key.push_back(':');
      if (stage->agg_kinds[a] != JitStageAggKind::kCountStar) {
        AppendExprCacheKey(stage->exprs[a], stage->expr_col_maps[a], &key);
      }
    }
  }
  stage->cache_key = std::move(key);
  return true;
}
#endif  // TINYLAMB_HAS_LLVM

}  // namespace

struct JitStageProgram::Impl {
  using CompiledColDesc = JitBranchlessProgram::Impl::CompiledColDesc;
  using FilterProjectFn = uint8_t (*)(
      const CompiledColDesc* cols, uint64_t count, int64_t* const* out_values,
      uint8_t* const* out_nulls, uint8_t* out_any_nulls, uint64_t* out_count,
      uint32_t* out_selected_indices);
  using FilterAggFn = uint8_t (*)(const CompiledColDesc* cols, uint64_t count,
                                  JitStageAggState* states,
                                  uint64_t* out_selected_rows);

#ifdef TINYLAMB_HAS_LLVM
  std::shared_ptr<const jit_detail::CompiledModuleHandle> jit;
#endif
  ValidatedStage spec;
  FilterProjectFn fp_nonnull{nullptr};
  FilterProjectFn fp_nullable{nullptr};
  FilterAggFn fa_nonnull{nullptr};
  FilterAggFn fa_nullable{nullptr};
  double compile_ms{0.0};
};

#ifdef TINYLAMB_HAS_LLVM
namespace {

using StageImplPtr = std::shared_ptr<JitStageProgram::Impl>;
using StageCache = jit_detail::SingleflightJitCache<std::string, StageImplPtr>;
// NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
StageCache& stage_program_cache =
    *new StageCache(kMaxStageCacheEntries, size_t{16} << 20);

llvm::MDNode* StageUnlikelyWeights(llvm::LLVMContext& ctx) {
  auto* i32 = llvm::Type::getInt32Ty(ctx);
  const std::array<llvm::Metadata*, 3> md = {
      llvm::MDString::get(ctx, "branch_weights"),
      llvm::ConstantAsMetadata::get(llvm::ConstantInt::get(i32, 1)),
      llvm::ConstantAsMetadata::get(llvm::ConstantInt::get(i32, 100000)),
  };
  return llvm::MDNode::get(ctx, md);
}

void AppendStageInputParamTypes(const ValidatedStage& stage, bool nullable_cols,
                                llvm::Type* ptr_ty, llvm::Type* i64,
                                std::vector<llvm::Type*>* inner_params,
                                std::vector<unsigned>* readonly_indices) {
  const size_t k = stage.referenced_columns.size();
  for (size_t u = 0; u < k; ++u) {
    const JitColumnEncodingSpec& es = stage.column_encodings[u];
    switch (es.encoding) {
      case JitColumnEncoding::kFlat:
        readonly_indices->push_back(
            static_cast<unsigned>(inner_params->size()));
        inner_params->push_back(ptr_ty);
        break;
      case JitColumnEncoding::kConstant:
        inner_params->push_back(i64);
        break;
      case JitColumnEncoding::kForBitPack:
        if (es.bit_width > 0) {
          readonly_indices->push_back(
              static_cast<unsigned>(inner_params->size()));
          inner_params->push_back(ptr_ty);
        }
        inner_params->push_back(i64);
        break;
      case JitColumnEncoding::kDictInt64:
        if (es.bit_width > 0) {
          readonly_indices->push_back(
              static_cast<unsigned>(inner_params->size()));
          inner_params->push_back(ptr_ty);
        }
        readonly_indices->push_back(
            static_cast<unsigned>(inner_params->size()));
        inner_params->push_back(ptr_ty);
        inner_params->push_back(i64);
        break;
    }
  }
  if (nullable_cols) {
    for (size_t u = 0; u < k; ++u) {
      if (stage.column_encodings[u].has_nulls) {
        readonly_indices->push_back(
            static_cast<unsigned>(inner_params->size()));
        inner_params->push_back(ptr_ty);
      }
    }
  }
}

struct StageInputArgs {
  std::vector<llvm::Value*> data_ptrs;
  std::vector<llvm::Value*> dict_ptrs;
  std::vector<llvm::Value*> scalars;
  std::vector<llvm::Value*> null_ptrs;
  std::vector<llvm::Value*> total_bytes;
  std::vector<llvm::Value*> last_valid_byte;
};

StageInputArgs ExtractStageInputArgs(const ValidatedStage& stage,
                                     bool nullable_cols,
                                     llvm::Function::arg_iterator* arg_it) {
  const size_t k = stage.referenced_columns.size();
  StageInputArgs out;
  out.data_ptrs.assign(k, nullptr);
  out.dict_ptrs.assign(k, nullptr);
  out.scalars.assign(k, nullptr);
  out.null_ptrs.assign(k, nullptr);
  out.total_bytes.assign(k, nullptr);
  out.last_valid_byte.assign(k, nullptr);
  for (size_t u = 0; u < k; ++u) {
    const JitColumnEncodingSpec& es = stage.column_encodings[u];
    switch (es.encoding) {
      case JitColumnEncoding::kFlat:
        out.data_ptrs[u] = (*arg_it)++;
        break;
      case JitColumnEncoding::kConstant:
        out.scalars[u] = (*arg_it)++;
        break;
      case JitColumnEncoding::kForBitPack:
        if (es.bit_width > 0) {
          out.data_ptrs[u] = (*arg_it)++;
        }
        out.scalars[u] = (*arg_it)++;
        break;
      case JitColumnEncoding::kDictInt64:
        if (es.bit_width > 0) {
          out.data_ptrs[u] = (*arg_it)++;
        }
        out.dict_ptrs[u] = (*arg_it)++;
        out.scalars[u] = (*arg_it)++;
        break;
    }
  }
  if (nullable_cols) {
    for (size_t u = 0; u < k; ++u) {
      if (stage.column_encodings[u].has_nulls) {
        out.null_ptrs[u] = (*arg_it)++;
      }
    }
  }
  return out;
}

void EmitStageBitpackBounds(llvm::IRBuilder<>& builder,
                            const ValidatedStage& stage, llvm::Value* count,
                            StageInputArgs* args) {
  const size_t k = stage.referenced_columns.size();
  for (size_t u = 0; u < k; ++u) {
    const JitColumnEncodingSpec& es = stage.column_encodings[u];
    const bool needs_bounds = (es.encoding == JitColumnEncoding::kForBitPack ||
                               es.encoding == JitColumnEncoding::kDictInt64) &&
                              es.bit_width > 0 && es.bit_width != 8 &&
                              es.bit_width != 16 && es.bit_width != 32 &&
                              es.bit_width != 64;
    if (needs_bounds) {
      llvm::Value* total_bits =
          builder.CreateMul(count, builder.getInt64(es.bit_width));
      llvm::Value* tb =
          builder.CreateLShr(builder.CreateAdd(total_bits, builder.getInt64(7)),
                             builder.getInt64(3));
      args->total_bytes[u] = tb;
      args->last_valid_byte[u] = builder.CreateSub(tb, builder.getInt64(1));
    }
  }
}

void AppendOuterColDescArgs(llvm::IRBuilder<>& builder,
                            const ValidatedStage& stage, bool nullable_cols,
                            llvm::StructType* col_desc_ty,
                            llvm::Value* arr_cols, llvm::Type* ptr_ty,
                            llvm::Type* i64,
                            std::vector<llvm::Value*>* call_args) {
  auto load_desc_field = [&](size_t u, unsigned field,
                             llvm::Type* ty) -> llvm::Value* {
    llvm::Value* gep = builder.CreateGEP(
        col_desc_ty, arr_cols, {builder.getInt64(u), builder.getInt32(field)});
    return builder.CreateLoad(ty, gep);
  };
  const size_t k = stage.referenced_columns.size();
  for (size_t u = 0; u < k; ++u) {
    const JitColumnEncodingSpec& es = stage.column_encodings[u];
    switch (es.encoding) {
      case JitColumnEncoding::kFlat:
        call_args->push_back(load_desc_field(u, 0, ptr_ty));
        break;
      case JitColumnEncoding::kConstant:
        call_args->push_back(load_desc_field(u, 3, i64));
        break;
      case JitColumnEncoding::kForBitPack:
        if (es.bit_width > 0) {
          call_args->push_back(load_desc_field(u, 0, ptr_ty));
        }
        call_args->push_back(load_desc_field(u, 3, i64));
        break;
      case JitColumnEncoding::kDictInt64:
        if (es.bit_width > 0) {
          call_args->push_back(load_desc_field(u, 0, ptr_ty));
        }
        call_args->push_back(load_desc_field(u, 2, ptr_ty));
        call_args->push_back(load_desc_field(u, 3, i64));
        break;
    }
  }
  if (nullable_cols) {
    for (size_t u = 0; u < k; ++u) {
      if (stage.column_encodings[u].has_nulls) {
        call_args->push_back(load_desc_field(u, 1, ptr_ty));
      }
    }
  }
}

std::vector<SsaLane> GatherExprLanes(std::span<const SsaLane> stage_lanes,
                                     std::span<const uint16_t> col_map) {
  std::vector<SsaLane> out;
  out.reserve(col_map.size());
  for (uint16_t idx : col_map) {
    out.push_back(stage_lanes[idx]);
  }
  return out;
}

bool EmitStageFilterProjectKernelPair(llvm::Module* module,
                                      const ValidatedStage& stage,
                                      bool nullable_cols,
                                      std::string_view outer_name) {
  llvm::LLVMContext& ctx = module->getContext();
  llvm::IRBuilder<> builder(ctx);
  llvm::Type* ptr_ty = llvm::PointerType::getUnqual(ctx);
  llvm::Type* i64 = builder.getInt64Ty();
  llvm::Type* i8 = builder.getInt8Ty();
  llvm::Type* i1 = builder.getInt1Ty();

  const size_t k = stage.referenced_columns.size();
  const size_t m = stage.exprs.size();
  const bool has_pred = stage.predicate.has_value();

  std::vector<llvm::Type*> inner_params;
  std::vector<unsigned> readonly_indices;
  inner_params.reserve((k * 4) + (m * 2) + 4);
  AppendStageInputParamTypes(stage, nullable_cols, ptr_ty, i64, &inner_params,
                             &readonly_indices);
  inner_params.push_back(i64);  // count
  const size_t first_out_param = inner_params.size();
  for (size_t j = 0; j < m; ++j) {
    inner_params.push_back(ptr_ty);  // out_val[j]
  }
  for (size_t j = 0; j < m; ++j) {
    inner_params.push_back(ptr_ty);  // out_null[j]
  }
  inner_params.push_back(ptr_ty);  // out_any_nulls
  inner_params.push_back(ptr_ty);  // out_count
  inner_params.push_back(ptr_ty);  // out_selected_indices (nullable)

  auto* inner_fn_ty = llvm::FunctionType::get(i8, inner_params, false);
  auto* inner_fn =
      llvm::Function::Create(inner_fn_ty, llvm::Function::InternalLinkage,
                             std::string(outer_name) + "_inner", *module);
  inner_fn->addFnAttr(llvm::Attribute::NoInline);
  for (unsigned p : readonly_indices) {
    inner_fn->addParamAttr(p, llvm::Attribute::ReadOnly);
  }
  for (size_t p = first_out_param; p < inner_params.size(); ++p) {
    inner_fn->addParamAttr(static_cast<unsigned>(p), llvm::Attribute::NoAlias);
  }

  auto* arg_it = inner_fn->arg_begin();
  StageInputArgs in_args = ExtractStageInputArgs(stage, nullable_cols, &arg_it);
  llvm::Value* count = arg_it++;
  std::vector<llvm::Value*> out_val_ptrs(m);
  for (size_t j = 0; j < m; ++j) {
    out_val_ptrs[j] = arg_it++;
  }
  std::vector<llvm::Value*> out_null_ptrs(m);
  for (size_t j = 0; j < m; ++j) {
    out_null_ptrs[j] = arg_it++;
  }
  llvm::Value* out_any_nulls = arg_it++;
  llvm::Value* out_count = arg_it++;
  llvm::Value* out_sel_indices = arg_it++;

  llvm::Function* sadd =
      IntrinsicDecl(module, llvm::Intrinsic::sadd_with_overflow, {i64});
  llvm::Function* ssub =
      IntrinsicDecl(module, llvm::Intrinsic::ssub_with_overflow, {i64});
  llvm::Function* smul =
      IntrinsicDecl(module, llvm::Intrinsic::smul_with_overflow, {i64});
  llvm::MDNode* unlikely = StageUnlikelyWeights(ctx);

  auto* entry = llvm::BasicBlock::Create(ctx, "entry", inner_fn);
  auto* loop = llvm::BasicBlock::Create(ctx, "loop", inner_fn);
  auto* pred_bb = llvm::BasicBlock::Create(ctx, "pred", inner_fn);
  llvm::BasicBlock* pred_check_bb =
      has_pred ? llvm::BasicBlock::Create(ctx, "pred_check", inner_fn)
               : nullptr;
  auto* survive_bb = llvm::BasicBlock::Create(ctx, "survive", inner_fn);
  auto* store_bb = llvm::BasicBlock::Create(ctx, "store", inner_fn);
  auto* store_sel_bb = llvm::BasicBlock::Create(ctx, "store_sel", inner_fn);
  auto* store_done_bb = llvm::BasicBlock::Create(ctx, "store_done", inner_fn);
  auto* latch_bb = llvm::BasicBlock::Create(ctx, "latch", inner_fn);
  auto* exit_bb = llvm::BasicBlock::Create(ctx, "exit", inner_fn);
  auto* err_bb = llvm::BasicBlock::Create(ctx, "err", inner_fn);

  builder.SetInsertPoint(entry);
  EmitStageBitpackBounds(builder, stage, count, &in_args);
  llvm::Value* has_sel_out = builder.CreateICmpNE(
      out_sel_indices,
      llvm::ConstantPointerNull::get(llvm::cast<llvm::PointerType>(ptr_ty)));
  builder.CreateBr(loop);

  builder.SetInsertPoint(loop);
  auto* index = builder.CreatePHI(i64, 2, "index");
  auto* out_idx = builder.CreatePHI(i64, 2, "out_idx");
  std::vector<llvm::PHINode*> any_null_phis(m);
  index->addIncoming(builder.getInt64(0), entry);
  out_idx->addIncoming(builder.getInt64(0), entry);
  for (size_t j = 0; j < m; ++j) {
    any_null_phis[j] = builder.CreatePHI(i1, 2, "any_null");
    any_null_phis[j]->addIncoming(builder.getFalse(), entry);
  }
  builder.CreateCondBr(builder.CreateICmpULT(index, count), pred_bb, exit_bb);

  // Predicate & early-loaded columns.
  builder.SetInsertPoint(pred_bb);
  llvm::Value* pred_err = builder.getFalse();
  std::vector<SsaLane> loaded_cols(k);
  for (size_t u = 0; u < k; ++u) {
    if (!has_pred || stage.col_used_in_pred[u]) {
      loaded_cols[u] = EmitLoadCompressedColumn(
          module, builder, stage.column_encodings[u], in_args.data_ptrs[u],
          in_args.dict_ptrs[u], in_args.scalars[u], in_args.null_ptrs[u],
          in_args.total_bytes[u], in_args.last_valid_byte[u], index, &pred_err);
    }
  }
  if (has_pred) {
    auto pred_lanes = GatherExprLanes(loaded_cols, stage.pred_col_map);
    auto pred_res =
        EmitValidatedBytecodeExpr(builder, *stage.predicate, pred_lanes,
                                  /*checked_arith=*/true, sadd, ssub, smul);
    if (!pred_res) {
      return false;
    }
    pred_err = builder.CreateOr(pred_err, pred_res->second);
    builder.CreateCondBr(pred_err, err_bb, pred_check_bb, unlikely);

    builder.SetInsertPoint(pred_check_bb);
    llvm::Value* keep = builder.CreateAnd(
        builder.CreateNot(pred_res->first.is_null),
        builder.CreateICmpNE(pred_res->first.bits, builder.getInt64(0)));
    builder.CreateCondBr(keep, survive_bb, latch_bb);
  } else {
    builder.CreateCondBr(pred_err, err_bb, survive_bb, unlikely);
  }

  // Surviving-row column loads & multi-expression evaluation.
  builder.SetInsertPoint(survive_bb);
  llvm::Value* survive_err = builder.getFalse();
  for (size_t u = 0; u < k; ++u) {
    if (has_pred && !stage.col_used_in_pred[u]) {
      loaded_cols[u] = EmitLoadCompressedColumn(
          module, builder, stage.column_encodings[u], in_args.data_ptrs[u],
          in_args.dict_ptrs[u], in_args.scalars[u], in_args.null_ptrs[u],
          in_args.total_bytes[u], in_args.last_valid_byte[u], index,
          &survive_err);
    }
  }
  std::vector<SsaLane> out_lanes(m);
  for (size_t j = 0; j < m; ++j) {
    auto expr_lanes = GatherExprLanes(loaded_cols, stage.expr_col_maps[j]);
    auto res =
        EmitValidatedBytecodeExpr(builder, stage.exprs[j], expr_lanes,
                                  /*checked_arith=*/true, sadd, ssub, smul);
    if (!res) {
      return false;
    }
    out_lanes[j] = res->first;
    survive_err = builder.CreateOr(survive_err, res->second);
  }
  builder.CreateCondBr(survive_err, err_bb, store_bb, unlikely);

  // Store surviving-row outputs directly at `out_idx`.
  builder.SetInsertPoint(store_bb);
  std::vector<llvm::Value*> next_any_nulls(m);
  for (size_t j = 0; j < m; ++j) {
    builder.CreateStore(out_lanes[j].bits,
                        builder.CreateGEP(i64, out_val_ptrs[j], out_idx));
    builder.CreateStore(builder.CreateZExt(out_lanes[j].is_null, i8),
                        builder.CreateGEP(i8, out_null_ptrs[j], out_idx));
    next_any_nulls[j] =
        builder.CreateOr(any_null_phis[j], out_lanes[j].is_null);
  }
  builder.CreateCondBr(has_sel_out, store_sel_bb, store_done_bb);

  builder.SetInsertPoint(store_sel_bb);
  llvm::Type* i32 = builder.getInt32Ty();
  builder.CreateStore(builder.CreateTrunc(index, i32),
                      builder.CreateGEP(i32, out_sel_indices, out_idx));
  builder.CreateBr(store_done_bb);

  builder.SetInsertPoint(store_done_bb);
  llvm::Value* next_out_idx = builder.CreateAdd(out_idx, builder.getInt64(1));
  builder.CreateBr(latch_bb);

  // Loop latch.
  builder.SetInsertPoint(latch_bb);
  llvm::Value* latch_out_idx = next_out_idx;
  std::vector<llvm::Value*> latch_any_nulls = next_any_nulls;
  if (has_pred) {
    auto* out_phi = builder.CreatePHI(i64, 2, "latch_out_idx");
    out_phi->addIncoming(out_idx, pred_check_bb);
    out_phi->addIncoming(next_out_idx, store_done_bb);
    latch_out_idx = out_phi;
    for (size_t j = 0; j < m; ++j) {
      auto* null_phi = builder.CreatePHI(i1, 2, "latch_any_null");
      null_phi->addIncoming(any_null_phis[j], pred_check_bb);
      null_phi->addIncoming(next_any_nulls[j], store_done_bb);
      latch_any_nulls[j] = null_phi;
    }
  }
  llvm::Value* next_index = builder.CreateAdd(index, builder.getInt64(1));
  builder.CreateBr(loop);
  index->addIncoming(next_index, latch_bb);
  out_idx->addIncoming(latch_out_idx, latch_bb);
  for (size_t j = 0; j < m; ++j) {
    any_null_phis[j]->addIncoming(latch_any_nulls[j], latch_bb);
  }

  builder.SetInsertPoint(exit_bb);
  builder.CreateStore(out_idx, out_count);
  for (size_t j = 0; j < m; ++j) {
    builder.CreateStore(
        builder.CreateZExt(any_null_phis[j], i8),
        builder.CreateGEP(i8, out_any_nulls, builder.getInt64(j)));
  }
  builder.CreateRet(builder.getInt8(0));

  builder.SetInsertPoint(err_bb);
  builder.CreateRet(builder.getInt8(1));

  // Outer C-ABI trampoline unpacking `CompiledColDesc` and output pointer
  // arrays into direct `ReadOnly` / `NoAlias` arguments.
  auto* col_desc_ty = llvm::StructType::get(ctx, {ptr_ty, ptr_ty, ptr_ty, i64});
  auto* outer_fn_ty = llvm::FunctionType::get(
      i8, {ptr_ty, i64, ptr_ty, ptr_ty, ptr_ty, ptr_ty, ptr_ty}, false);
  auto* outer_fn = llvm::Function::Create(
      outer_fn_ty, llvm::Function::ExternalLinkage, outer_name, *module);
  auto* oarg = outer_fn->arg_begin();
  llvm::Value* arr_cols = oarg++;
  llvm::Value* o_count = oarg++;
  llvm::Value* arr_out_vals = oarg++;
  llvm::Value* arr_out_nulls = oarg++;
  llvm::Value* o_any_nulls = oarg++;
  llvm::Value* o_out_count = oarg++;
  llvm::Value* o_sel_indices = oarg++;

  auto* outer_entry = llvm::BasicBlock::Create(ctx, "entry", outer_fn);
  builder.SetInsertPoint(outer_entry);
  std::vector<llvm::Value*> call_args;
  call_args.reserve(inner_params.size());
  AppendOuterColDescArgs(builder, stage, nullable_cols, col_desc_ty, arr_cols,
                         ptr_ty, i64, &call_args);
  call_args.push_back(o_count);
  for (size_t j = 0; j < m; ++j) {
    call_args.push_back(builder.CreateLoad(
        ptr_ty, builder.CreateGEP(ptr_ty, arr_out_vals, builder.getInt64(j))));
  }
  for (size_t j = 0; j < m; ++j) {
    call_args.push_back(builder.CreateLoad(
        ptr_ty, builder.CreateGEP(ptr_ty, arr_out_nulls, builder.getInt64(j))));
  }
  call_args.push_back(o_any_nulls);
  call_args.push_back(o_out_count);
  call_args.push_back(o_sel_indices);
  llvm::Value* rc = builder.CreateCall(inner_fn, call_args);
  builder.CreateRet(rc);
  return true;
}

bool EmitStageFilterAggKernelPair(llvm::Module* module,
                                  const ValidatedStage& stage,
                                  bool nullable_cols,
                                  std::string_view outer_name) {
  llvm::LLVMContext& ctx = module->getContext();
  llvm::IRBuilder<> builder(ctx);
  llvm::Type* ptr_ty = llvm::PointerType::getUnqual(ctx);
  llvm::Type* i64 = builder.getInt64Ty();
  llvm::Type* i8 = builder.getInt8Ty();
  auto* pad7_ty = llvm::ArrayType::get(i8, 7);
  auto* agg_state_ty =
      llvm::StructType::get(ctx, {i64, i64, i8, pad7_ty, i64, i64});

  const size_t k = stage.referenced_columns.size();
  const size_t a_cnt = stage.agg_kinds.size();
  const bool has_pred = stage.predicate.has_value();
  const bool has_sum = std::ranges::any_of(
      stage.agg_kinds,
      [](JitStageAggKind kind) { return kind == JitStageAggKind::kSumInt64; });

  std::vector<llvm::Type*> inner_params;
  std::vector<unsigned> readonly_indices;
  inner_params.reserve((k * 4) + 4);
  AppendStageInputParamTypes(stage, nullable_cols, ptr_ty, i64, &inner_params,
                             &readonly_indices);
  inner_params.push_back(i64);  // count
  const size_t first_out_param = inner_params.size();
  inner_params.push_back(ptr_ty);  // states
  inner_params.push_back(ptr_ty);  // out_selected_rows

  auto* inner_fn_ty = llvm::FunctionType::get(i8, inner_params, false);
  auto* inner_fn =
      llvm::Function::Create(inner_fn_ty, llvm::Function::InternalLinkage,
                             std::string(outer_name) + "_inner", *module);
  inner_fn->addFnAttr(llvm::Attribute::NoInline);
  for (unsigned p : readonly_indices) {
    inner_fn->addParamAttr(p, llvm::Attribute::ReadOnly);
  }
  for (size_t p = first_out_param; p < inner_params.size(); ++p) {
    inner_fn->addParamAttr(static_cast<unsigned>(p), llvm::Attribute::NoAlias);
  }

  auto* arg_it = inner_fn->arg_begin();
  StageInputArgs in_args = ExtractStageInputArgs(stage, nullable_cols, &arg_it);
  llvm::Value* count = arg_it++;
  llvm::Value* states_ptr = arg_it++;
  llvm::Value* out_sel_ptr = arg_it++;

  llvm::Function* sadd =
      IntrinsicDecl(module, llvm::Intrinsic::sadd_with_overflow, {i64});
  llvm::Function* ssub =
      IntrinsicDecl(module, llvm::Intrinsic::ssub_with_overflow, {i64});
  llvm::Function* smul =
      IntrinsicDecl(module, llvm::Intrinsic::smul_with_overflow, {i64});
  llvm::MDNode* unlikely = StageUnlikelyWeights(ctx);

  auto* entry = llvm::BasicBlock::Create(ctx, "entry", inner_fn);
  auto* loop = llvm::BasicBlock::Create(ctx, "loop", inner_fn);
  auto* pred_bb = llvm::BasicBlock::Create(ctx, "pred", inner_fn);
  llvm::BasicBlock* pred_check_bb =
      has_pred ? llvm::BasicBlock::Create(ctx, "pred_check", inner_fn)
               : nullptr;
  auto* survive_bb = llvm::BasicBlock::Create(ctx, "survive", inner_fn);
  llvm::BasicBlock* sum_check_bb =
      has_sum ? llvm::BasicBlock::Create(ctx, "sum_check", inner_fn) : nullptr;
  llvm::BasicBlock* sum_ovf_bb =
      has_sum ? llvm::BasicBlock::Create(ctx, "sum_ovf", inner_fn) : nullptr;
  auto* latch_bb = llvm::BasicBlock::Create(ctx, "latch", inner_fn);
  auto* exit_bb = llvm::BasicBlock::Create(ctx, "exit", inner_fn);
  auto* err_bb = llvm::BasicBlock::Create(ctx, "err", inner_fn);

  builder.SetInsertPoint(entry);
  EmitStageBitpackBounds(builder, stage, count, &in_args);
  std::vector<llvm::Value*> init_vals(a_cnt);
  std::vector<llvm::Value*> init_cnts(a_cnt);
  std::vector<llvm::Value*> init_min_pfx(a_cnt, nullptr);
  std::vector<llvm::Value*> init_max_pfx(a_cnt, nullptr);
  for (size_t a = 0; a < a_cnt; ++a) {
    llvm::Value* v_ptr = builder.CreateGEP(
        agg_state_ty, states_ptr, {builder.getInt64(a), builder.getInt32(0)});
    llvm::Value* c_ptr = builder.CreateGEP(
        agg_state_ty, states_ptr, {builder.getInt64(a), builder.getInt32(1)});
    init_vals[a] = builder.CreateLoad(i64, v_ptr);
    init_cnts[a] = builder.CreateLoad(i64, c_ptr);
    if (stage.agg_kinds[a] == JitStageAggKind::kSumInt64) {
      llvm::Value* min_ptr = builder.CreateGEP(
          agg_state_ty, states_ptr, {builder.getInt64(a), builder.getInt32(4)});
      llvm::Value* max_ptr = builder.CreateGEP(
          agg_state_ty, states_ptr, {builder.getInt64(a), builder.getInt32(5)});
      init_min_pfx[a] = builder.CreateLoad(i64, min_ptr);
      init_max_pfx[a] = builder.CreateLoad(i64, max_ptr);
    }
  }
  builder.CreateBr(loop);

  builder.SetInsertPoint(loop);
  auto* index = builder.CreatePHI(i64, 2, "index");
  auto* sel_rows = builder.CreatePHI(i64, 2, "sel_rows");
  std::vector<llvm::PHINode*> acc_val_phis(a_cnt);
  std::vector<llvm::PHINode*> acc_cnt_phis(a_cnt);
  std::vector<llvm::PHINode*> acc_min_pfx_phis(a_cnt, nullptr);
  std::vector<llvm::PHINode*> acc_max_pfx_phis(a_cnt, nullptr);
  index->addIncoming(builder.getInt64(0), entry);
  sel_rows->addIncoming(builder.getInt64(0), entry);
  for (size_t a = 0; a < a_cnt; ++a) {
    acc_val_phis[a] = builder.CreatePHI(i64, 2, "acc_val");
    acc_cnt_phis[a] = builder.CreatePHI(i64, 2, "acc_cnt");
    acc_val_phis[a]->addIncoming(init_vals[a], entry);
    acc_cnt_phis[a]->addIncoming(init_cnts[a], entry);
    if (stage.agg_kinds[a] == JitStageAggKind::kSumInt64) {
      acc_min_pfx_phis[a] = builder.CreatePHI(i64, 2, "acc_min_pfx");
      acc_max_pfx_phis[a] = builder.CreatePHI(i64, 2, "acc_max_pfx");
      acc_min_pfx_phis[a]->addIncoming(init_min_pfx[a], entry);
      acc_max_pfx_phis[a]->addIncoming(init_max_pfx[a], entry);
    }
  }
  builder.CreateCondBr(builder.CreateICmpULT(index, count), pred_bb, exit_bb);

  builder.SetInsertPoint(pred_bb);
  llvm::Value* pred_err = builder.getFalse();
  std::vector<SsaLane> loaded_cols(k);
  for (size_t u = 0; u < k; ++u) {
    if (!has_pred || stage.col_used_in_pred[u]) {
      loaded_cols[u] = EmitLoadCompressedColumn(
          module, builder, stage.column_encodings[u], in_args.data_ptrs[u],
          in_args.dict_ptrs[u], in_args.scalars[u], in_args.null_ptrs[u],
          in_args.total_bytes[u], in_args.last_valid_byte[u], index, &pred_err);
    }
  }
  if (has_pred) {
    auto pred_lanes = GatherExprLanes(loaded_cols, stage.pred_col_map);
    auto pred_res =
        EmitValidatedBytecodeExpr(builder, *stage.predicate, pred_lanes,
                                  /*checked_arith=*/true, sadd, ssub, smul);
    if (!pred_res) {
      return false;
    }
    pred_err = builder.CreateOr(pred_err, pred_res->second);
    builder.CreateCondBr(pred_err, err_bb, pred_check_bb, unlikely);

    builder.SetInsertPoint(pred_check_bb);
    llvm::Value* keep = builder.CreateAnd(
        builder.CreateNot(pred_res->first.is_null),
        builder.CreateICmpNE(pred_res->first.bits, builder.getInt64(0)));
    builder.CreateCondBr(keep, survive_bb, latch_bb);
  } else {
    builder.CreateCondBr(pred_err, err_bb, survive_bb, unlikely);
  }

  builder.SetInsertPoint(survive_bb);
  llvm::Value* survive_err = builder.getFalse();
  for (size_t u = 0; u < k; ++u) {
    if (has_pred && !stage.col_used_in_pred[u]) {
      loaded_cols[u] = EmitLoadCompressedColumn(
          module, builder, stage.column_encodings[u], in_args.data_ptrs[u],
          in_args.dict_ptrs[u], in_args.scalars[u], in_args.null_ptrs[u],
          in_args.total_bytes[u], in_args.last_valid_byte[u], index,
          &survive_err);
    }
  }

  std::vector<llvm::Value*> next_acc_vals(a_cnt);
  std::vector<llvm::Value*> next_acc_cnts(a_cnt);
  std::vector<llvm::Value*> next_acc_min_pfx(a_cnt, nullptr);
  std::vector<llvm::Value*> next_acc_max_pfx(a_cnt, nullptr);
  std::vector<llvm::Value*> sum_ovf_flags(a_cnt, nullptr);
  llvm::Value* any_sum_ovf = builder.getFalse();

  for (size_t a = 0; a < a_cnt; ++a) {
    const JitStageAggKind kind = stage.agg_kinds[a];
    if (kind == JitStageAggKind::kCountStar) {
      next_acc_vals[a] =
          builder.CreateAdd(acc_val_phis[a], builder.getInt64(1));
      next_acc_cnts[a] =
          builder.CreateAdd(acc_cnt_phis[a], builder.getInt64(1));
      continue;
    }
    auto expr_lanes = GatherExprLanes(loaded_cols, stage.expr_col_maps[a]);
    auto res =
        EmitValidatedBytecodeExpr(builder, stage.exprs[a], expr_lanes,
                                  /*checked_arith=*/true, sadd, ssub, smul);
    if (!res) {
      return false;
    }
    survive_err = builder.CreateOr(survive_err, res->second);
    const SsaLane& lane = res->first;
    llvm::Value* not_null = builder.CreateNot(lane.is_null);
    llvm::Value* inc = builder.CreateZExt(not_null, i64);
    next_acc_cnts[a] = builder.CreateAdd(acc_cnt_phis[a], inc);

    switch (kind) {
      case JitStageAggKind::kCountStar:
        break;
      case JitStageAggKind::kCountExpr:
        next_acc_vals[a] = builder.CreateAdd(acc_val_phis[a], inc);
        break;
      case JitStageAggKind::kSumInt64: {
        auto* pair = builder.CreateCall(sadd, {acc_val_phis[a], lane.bits});
        llvm::Value* sum_next = builder.CreateExtractValue(pair, 0);
        llvm::Value* ovf =
            builder.CreateAnd(not_null, builder.CreateExtractValue(pair, 1));
        sum_ovf_flags[a] = ovf;
        any_sum_ovf = builder.CreateOr(any_sum_ovf, ovf);
        llvm::Value* updated_sum =
            builder.CreateSelect(not_null, sum_next, acc_val_phis[a]);
        next_acc_vals[a] = updated_sum;
        llvm::Value* is_lt =
            builder.CreateICmpSLT(updated_sum, acc_min_pfx_phis[a]);
        next_acc_min_pfx[a] =
            builder.CreateSelect(is_lt, updated_sum, acc_min_pfx_phis[a]);
        llvm::Value* is_gt =
            builder.CreateICmpSGT(updated_sum, acc_max_pfx_phis[a]);
        next_acc_max_pfx[a] =
            builder.CreateSelect(is_gt, updated_sum, acc_max_pfx_phis[a]);
        break;
      }
      case JitStageAggKind::kMinInt64: {
        llvm::Value* is_first =
            builder.CreateICmpEQ(acc_cnt_phis[a], builder.getInt64(0));
        llvm::Value* lt = builder.CreateICmpSLT(lane.bits, acc_val_phis[a]);
        llvm::Value* take =
            builder.CreateAnd(not_null, builder.CreateOr(is_first, lt));
        next_acc_vals[a] =
            builder.CreateSelect(take, lane.bits, acc_val_phis[a]);
        break;
      }
      case JitStageAggKind::kMaxInt64: {
        llvm::Value* is_first =
            builder.CreateICmpEQ(acc_cnt_phis[a], builder.getInt64(0));
        llvm::Value* gt = builder.CreateICmpSGT(lane.bits, acc_val_phis[a]);
        llvm::Value* take =
            builder.CreateAnd(not_null, builder.CreateOr(is_first, gt));
        next_acc_vals[a] =
            builder.CreateSelect(take, lane.bits, acc_val_phis[a]);
        break;
      }
    }
  }
  llvm::Value* next_sel_rows = builder.CreateAdd(sel_rows, builder.getInt64(1));
  if (has_sum) {
    builder.CreateCondBr(survive_err, err_bb, sum_check_bb, unlikely);
    builder.SetInsertPoint(sum_check_bb);
    builder.CreateCondBr(any_sum_ovf, sum_ovf_bb, latch_bb, unlikely);

    builder.SetInsertPoint(sum_ovf_bb);
    for (size_t a = 0; a < a_cnt; ++a) {
      if (sum_ovf_flags[a] != nullptr) {
        llvm::Value* ovf_ptr =
            builder.CreateGEP(agg_state_ty, states_ptr,
                              {builder.getInt64(a), builder.getInt32(2)});
        builder.CreateStore(builder.CreateZExt(sum_ovf_flags[a], i8), ovf_ptr);
      }
    }
    builder.CreateRet(builder.getInt8(1));
  } else {
    builder.CreateCondBr(survive_err, err_bb, latch_bb, unlikely);
  }

  llvm::BasicBlock* survive_pred_bb = has_sum ? sum_check_bb : survive_bb;
  builder.SetInsertPoint(latch_bb);
  llvm::Value* latch_sel_rows = next_sel_rows;
  std::vector<llvm::Value*> latch_acc_vals = next_acc_vals;
  std::vector<llvm::Value*> latch_acc_cnts = next_acc_cnts;
  std::vector<llvm::Value*> latch_acc_min_pfx = next_acc_min_pfx;
  std::vector<llvm::Value*> latch_acc_max_pfx = next_acc_max_pfx;
  if (has_pred) {
    auto* sel_phi = builder.CreatePHI(i64, 2, "latch_sel");
    sel_phi->addIncoming(sel_rows, pred_check_bb);
    sel_phi->addIncoming(next_sel_rows, survive_pred_bb);
    latch_sel_rows = sel_phi;
    for (size_t a = 0; a < a_cnt; ++a) {
      auto* v_phi = builder.CreatePHI(i64, 2, "latch_val");
      v_phi->addIncoming(acc_val_phis[a], pred_check_bb);
      v_phi->addIncoming(next_acc_vals[a], survive_pred_bb);
      latch_acc_vals[a] = v_phi;

      auto* c_phi = builder.CreatePHI(i64, 2, "latch_cnt");
      c_phi->addIncoming(acc_cnt_phis[a], pred_check_bb);
      c_phi->addIncoming(next_acc_cnts[a], survive_pred_bb);
      latch_acc_cnts[a] = c_phi;

      if (stage.agg_kinds[a] == JitStageAggKind::kSumInt64) {
        auto* min_phi = builder.CreatePHI(i64, 2, "latch_min_pfx");
        min_phi->addIncoming(acc_min_pfx_phis[a], pred_check_bb);
        min_phi->addIncoming(next_acc_min_pfx[a], survive_pred_bb);
        latch_acc_min_pfx[a] = min_phi;

        auto* max_phi = builder.CreatePHI(i64, 2, "latch_max_pfx");
        max_phi->addIncoming(acc_max_pfx_phis[a], pred_check_bb);
        max_phi->addIncoming(next_acc_max_pfx[a], survive_pred_bb);
        latch_acc_max_pfx[a] = max_phi;
      }
    }
  }
  llvm::Value* next_index = builder.CreateAdd(index, builder.getInt64(1));
  builder.CreateBr(loop);
  index->addIncoming(next_index, latch_bb);
  sel_rows->addIncoming(latch_sel_rows, latch_bb);
  for (size_t a = 0; a < a_cnt; ++a) {
    acc_val_phis[a]->addIncoming(latch_acc_vals[a], latch_bb);
    acc_cnt_phis[a]->addIncoming(latch_acc_cnts[a], latch_bb);
    if (stage.agg_kinds[a] == JitStageAggKind::kSumInt64) {
      acc_min_pfx_phis[a]->addIncoming(latch_acc_min_pfx[a], latch_bb);
      acc_max_pfx_phis[a]->addIncoming(latch_acc_max_pfx[a], latch_bb);
    }
  }

  builder.SetInsertPoint(exit_bb);
  for (size_t a = 0; a < a_cnt; ++a) {
    llvm::Value* v_ptr = builder.CreateGEP(
        agg_state_ty, states_ptr, {builder.getInt64(a), builder.getInt32(0)});
    llvm::Value* c_ptr = builder.CreateGEP(
        agg_state_ty, states_ptr, {builder.getInt64(a), builder.getInt32(1)});
    builder.CreateStore(acc_val_phis[a], v_ptr);
    builder.CreateStore(acc_cnt_phis[a], c_ptr);
    if (stage.agg_kinds[a] == JitStageAggKind::kSumInt64) {
      llvm::Value* min_ptr = builder.CreateGEP(
          agg_state_ty, states_ptr, {builder.getInt64(a), builder.getInt32(4)});
      llvm::Value* max_ptr = builder.CreateGEP(
          agg_state_ty, states_ptr, {builder.getInt64(a), builder.getInt32(5)});
      builder.CreateStore(acc_min_pfx_phis[a], min_ptr);
      builder.CreateStore(acc_max_pfx_phis[a], max_ptr);
    }
  }
  builder.CreateStore(sel_rows, out_sel_ptr);
  builder.CreateRet(builder.getInt8(0));

  builder.SetInsertPoint(err_bb);
  builder.CreateRet(builder.getInt8(1));

  // Outer C-ABI trampoline.
  auto* col_desc_ty = llvm::StructType::get(ctx, {ptr_ty, ptr_ty, ptr_ty, i64});
  auto* outer_fn_ty =
      llvm::FunctionType::get(i8, {ptr_ty, i64, ptr_ty, ptr_ty}, false);
  auto* outer_fn = llvm::Function::Create(
      outer_fn_ty, llvm::Function::ExternalLinkage, outer_name, *module);
  auto* oarg = outer_fn->arg_begin();
  llvm::Value* arr_cols = oarg++;
  llvm::Value* o_count = oarg++;
  llvm::Value* o_states = oarg++;
  llvm::Value* o_sel = oarg++;

  auto* outer_entry = llvm::BasicBlock::Create(ctx, "entry", outer_fn);
  builder.SetInsertPoint(outer_entry);
  std::vector<llvm::Value*> call_args;
  call_args.reserve(inner_params.size());
  AppendOuterColDescArgs(builder, stage, nullable_cols, col_desc_ty, arr_cols,
                         ptr_ty, i64, &call_args);
  call_args.push_back(o_count);
  call_args.push_back(o_states);
  call_args.push_back(o_sel);
  llvm::Value* rc = builder.CreateCall(inner_fn, call_args);
  builder.CreateRet(rc);
  return true;
}

}  // namespace
#endif  // TINYLAMB_HAS_LLVM

JitStageProgram::JitStageProgram(std::shared_ptr<Impl> impl,
                                 std::vector<uint16_t> referenced_columns)
    : impl_(std::move(impl)),
      referenced_columns_(std::move(referenced_columns)) {}
JitStageProgram::JitStageProgram(JitStageProgram&&) noexcept = default;
JitStageProgram& JitStageProgram::operator=(JitStageProgram&&) noexcept =
    default;
JitStageProgram::~JitStageProgram() = default;

std::optional<JitStageProgram> JitStageProgram::CompileFilterProject(
    const BytecodeProgram* predicate, std::span<const BytecodeProgram> outputs,
    const Schema& schema,
    std::span<const JitColumnEncodingSpec> column_encodings) {
#ifndef TINYLAMB_HAS_LLVM
  (void)predicate;
  (void)outputs;
  (void)schema;
  (void)column_encodings;
  return std::nullopt;
#else
  if (outputs.empty() || outputs.size() > kMaxStageOutputs) {
    return std::nullopt;
  }
  ValidatedStage stage;
  stage.mode = StageMode::kFilterProject;
  if (predicate != nullptr) {
    auto validated_pred =
        ValidateForBranchlessJit(*predicate, schema, column_encodings);
    if (!validated_pred) {
      return std::nullopt;
    }
    stage.predicate = std::move(*validated_pred);
  }
  stage.exprs.reserve(outputs.size());
  for (const BytecodeProgram& out_prog : outputs) {
    auto validated_out =
        ValidateForBranchlessJit(out_prog, schema, column_encodings);
    if (!validated_out) {
      return std::nullopt;
    }
    stage.exprs.push_back(std::move(*validated_out));
  }
  if (!FinalizeStageColumnsAndKey(&stage, schema, column_encodings)) {
    return std::nullopt;
  }

  std::vector<uint16_t> refs = stage.referenced_columns;
  const std::string cache_key = stage.cache_key;
  auto impl = stage_program_cache.GetOrCompile(
      cache_key,
      [&]() -> StageImplPtr {
        InitializeLlvm();
        const auto begin = std::chrono::steady_clock::now();
        auto context = std::make_unique<llvm::LLVMContext>();
        auto module =
            std::make_unique<llvm::Module>("tinylamb_stage_fp", *context);
        if (!EmitStageFilterProjectKernelPair(module.get(), stage,
                                              /*nullable_cols=*/false,
                                              "tinylamb_stage_fp_nonnull") ||
            !EmitStageFilterProjectKernelPair(module.get(), stage,
                                              /*nullable_cols=*/true,
                                              "tinylamb_stage_fp_nullable")) {
          return nullptr;
        }
        auto jit = OptimizeAndCompileModule(
            std::move(module), std::move(context), "tinylamb_stage_fp");
        if (!jit) {
          return nullptr;
        }
        auto compiled = std::make_shared<Impl>();
        compiled->jit = std::move(jit);
        compiled->fp_nonnull = compiled->jit->Lookup<Impl::FilterProjectFn>(
            "tinylamb_stage_fp_nonnull");
        compiled->fp_nullable = compiled->jit->Lookup<Impl::FilterProjectFn>(
            "tinylamb_stage_fp_nullable");
        if (compiled->fp_nonnull == nullptr ||
            compiled->fp_nullable == nullptr) {
          return nullptr;
        }
        compiled->spec = std::move(stage);
        compiled->compile_ms = std::chrono::duration<double, std::milli>(
                                   std::chrono::steady_clock::now() - begin)
                                   .count();
        return compiled;
      },
      [](const StageImplPtr& p) {
        return p->jit ? p->jit->ChargedBytes() : 0;
      });
  if (!impl) {
    return std::nullopt;
  }
  return JitStageProgram(std::move(impl), std::move(refs));
#endif
}

std::optional<JitStageProgram> JitStageProgram::TryCompileFilterProject(
    const Expression& predicate, std::span<const Expression> outputs,
    const Schema& schema,
    std::span<const JitColumnEncodingSpec> column_encodings) {
  if (outputs.empty() || outputs.size() > kMaxStageOutputs) {
    return std::nullopt;
  }
  std::optional<BytecodeProgram> pred_bc;
  if (predicate) {
    pred_bc = BytecodeCompiler::Compile(predicate, schema);
    if (!pred_bc) {
      return std::nullopt;
    }
  }
  std::vector<BytecodeProgram> out_bcs;
  out_bcs.reserve(outputs.size());
  for (const Expression& expr : outputs) {
    if (!expr) {
      return std::nullopt;
    }
    auto bc = BytecodeCompiler::Compile(expr, schema);
    if (!bc) {
      return std::nullopt;
    }
    out_bcs.push_back(std::move(*bc));
  }
  return CompileFilterProject(pred_bc ? &*pred_bc : nullptr, out_bcs, schema,
                              column_encodings);
}

std::optional<JitStageProgram> JitStageProgram::CompileFilterAggregate(
    const BytecodeProgram* predicate,
    std::span<const JitStageAggSpec> aggregates, const Schema& schema,
    std::span<const JitColumnEncodingSpec> column_encodings) {
#ifndef TINYLAMB_HAS_LLVM
  (void)predicate;
  (void)aggregates;
  (void)schema;
  (void)column_encodings;
  return std::nullopt;
#else
  if (aggregates.empty() || aggregates.size() > kMaxStageOutputs) {
    return std::nullopt;
  }
  ValidatedStage stage;
  stage.mode = StageMode::kFilterAggregate;
  if (predicate != nullptr) {
    auto validated_pred =
        ValidateForBranchlessJit(*predicate, schema, column_encodings);
    if (!validated_pred) {
      return std::nullopt;
    }
    stage.predicate = std::move(*validated_pred);
  }
  stage.agg_kinds.reserve(aggregates.size());
  stage.exprs.reserve(aggregates.size());
  for (const JitStageAggSpec& agg : aggregates) {
    stage.agg_kinds.push_back(agg.kind);
    if (agg.kind == JitStageAggKind::kCountStar) {
      stage.exprs.emplace_back();
    } else {
      if (agg.expr == nullptr) {
        return std::nullopt;
      }
      auto validated_expr =
          ValidateForBranchlessJit(*agg.expr, schema, column_encodings);
      if (!validated_expr) {
        return std::nullopt;
      }
      stage.exprs.push_back(std::move(*validated_expr));
    }
  }
  if (!FinalizeStageColumnsAndKey(&stage, schema, column_encodings)) {
    return std::nullopt;
  }

  std::vector<uint16_t> refs = stage.referenced_columns;
  const std::string cache_key = stage.cache_key;
  auto impl = stage_program_cache.GetOrCompile(
      cache_key,
      [&]() -> StageImplPtr {
        InitializeLlvm();
        const auto begin = std::chrono::steady_clock::now();
        auto context = std::make_unique<llvm::LLVMContext>();
        auto module =
            std::make_unique<llvm::Module>("tinylamb_stage_fa", *context);
        if (!EmitStageFilterAggKernelPair(module.get(), stage,
                                          /*nullable_cols=*/false,
                                          "tinylamb_stage_fa_nonnull") ||
            !EmitStageFilterAggKernelPair(module.get(), stage,
                                          /*nullable_cols=*/true,
                                          "tinylamb_stage_fa_nullable")) {
          return nullptr;
        }
        auto jit = OptimizeAndCompileModule(
            std::move(module), std::move(context), "tinylamb_stage_fa");
        if (!jit) {
          return nullptr;
        }
        auto compiled = std::make_shared<Impl>();
        compiled->jit = std::move(jit);
        compiled->fa_nonnull = compiled->jit->Lookup<Impl::FilterAggFn>(
            "tinylamb_stage_fa_nonnull");
        compiled->fa_nullable = compiled->jit->Lookup<Impl::FilterAggFn>(
            "tinylamb_stage_fa_nullable");
        if (compiled->fa_nonnull == nullptr ||
            compiled->fa_nullable == nullptr) {
          return nullptr;
        }
        compiled->spec = std::move(stage);
        compiled->compile_ms = std::chrono::duration<double, std::milli>(
                                   std::chrono::steady_clock::now() - begin)
                                   .count();
        return compiled;
      },
      [](const StageImplPtr& p) {
        return p->jit ? p->jit->ChargedBytes() : 0;
      });
  if (!impl) {
    return std::nullopt;
  }
  return JitStageProgram(std::move(impl), std::move(refs));
#endif
}

bool JitStageProgram::MergeAggState(JitStageAggKind kind, JitStageAggState* dst,
                                    const JitStageAggState& src) noexcept {
  if (dst == nullptr) {
    return false;
  }
  if (dst->overflow != 0 || src.overflow != 0) {
    dst->overflow = 1;
    return false;
  }
  switch (kind) {
    case JitStageAggKind::kCountStar:
    case JitStageAggKind::kCountExpr: {
      int64_t next = 0;
      if (__builtin_add_overflow(dst->value, src.value, &next)) {
        dst->overflow = 1;
        return false;
      }
      dst->value = next;
      dst->count += src.count;
      return true;
    }
    case JitStageAggKind::kSumInt64: {
      if (src.count == 0) {
        return true;
      }
      if (dst->count == 0) {
        dst->value = src.value;
        dst->count = src.count;
        dst->min_prefix = src.min_prefix;
        dst->max_prefix = src.max_prefix;
        return true;
      }
      int64_t next = 0;
      int64_t next_min = 0;
      int64_t next_max = 0;
      if (__builtin_add_overflow(dst->value, src.min_prefix, &next_min) ||
          __builtin_add_overflow(dst->value, src.max_prefix, &next_max) ||
          __builtin_add_overflow(dst->value, src.value, &next)) {
        dst->overflow = 1;
        return false;
      }
      dst->min_prefix = std::min(dst->min_prefix, next_min);
      dst->max_prefix = std::max(dst->max_prefix, next_max);
      dst->value = next;
      dst->count += src.count;
      return true;
    }
    case JitStageAggKind::kMinInt64: {
      if (src.count == 0) {
        return true;
      }
      if (dst->count == 0 || src.value < dst->value) {
        dst->value = src.value;
      }
      dst->count += src.count;
      return true;
    }
    case JitStageAggKind::kMaxInt64: {
      if (src.count == 0) {
        return true;
      }
      if (dst->count == 0 || src.value > dst->value) {
        dst->value = src.value;
      }
      dst->count += src.count;
      return true;
    }
  }
  return false;
}

const std::vector<uint16_t>& JitStageProgram::ReferencedColumns()
    const noexcept {
  return referenced_columns_;
}

const std::vector<JitColumnEncodingSpec>& JitStageProgram::ColumnEncodings()
    const noexcept {
  static const std::vector<JitColumnEncodingSpec> kEmpty;
  return impl_ ? impl_->spec.column_encodings : kEmpty;
}

size_t JitStageProgram::OutputCount() const noexcept {
  if (!impl_) {
    return 0;
  }
  return impl_->spec.mode == StageMode::kFilterProject
             ? impl_->spec.exprs.size()
             : impl_->spec.agg_kinds.size();
}

bool JitStageProgram::HasPredicate() const noexcept {
  return impl_ != nullptr && impl_->spec.predicate.has_value();
}

double JitStageProgram::CompileMilliseconds() const noexcept {
  return impl_ ? impl_->compile_ms : 0.0;
}

TINYLAMB_JIT_CALL_BOUNDARY
bool JitStageProgram::ExecuteFilterProject(
    std::span<const JitColumnInput> columns, size_t count,
    std::span<int64_t* const> out_values, std::span<uint8_t* const> out_nulls,
    size_t* out_count, std::span<uint8_t> out_any_nulls,
    uint32_t* out_selected_indices) const {
  if (!impl_ || impl_->spec.mode != StageMode::kFilterProject ||
      out_count == nullptr) {
    return false;
  }
  const size_t m = impl_->spec.exprs.size();
  if (columns.size() != impl_->spec.referenced_columns.size() ||
      out_values.size() != m || out_nulls.size() != m ||
      (!out_any_nulls.empty() && out_any_nulls.size() != m)) {
    return false;
  }
  if (count == 0) {
    *out_count = 0;
    for (uint8_t& flag : out_any_nulls) {
      flag = 0;
    }
    return true;
  }
  if (!ValidateRuntimeColumns(impl_->spec.column_encodings, columns)) {
    return false;
  }
  const size_t val_bytes = count * sizeof(int64_t);
  const size_t sel_bytes = count * sizeof(uint32_t);
  if (out_selected_indices != nullptr) {
    if (count > std::numeric_limits<uint32_t>::max()) {
      return false;
    }
    for (const JitColumnInput& col : columns) {
      if (InputColumnOverlaps(col, count, out_selected_indices, sel_bytes)) {
        return false;
      }
    }
  }
  for (size_t j = 0; j < m; ++j) {
    if (out_values[j] == nullptr || out_nulls[j] == nullptr) {
      return false;
    }
    for (const JitColumnInput& col : columns) {
      if (InputColumnOverlaps(col, count, out_values[j], val_bytes) ||
          InputColumnOverlaps(col, count, out_nulls[j], count)) {
        return false;
      }
    }
    if (ByteSpansOverlap(out_values[j], val_bytes, out_nulls[j], count)) {
      return false;
    }
    if (out_selected_indices != nullptr &&
        (ByteSpansOverlap(out_values[j], val_bytes, out_selected_indices,
                          sel_bytes) ||
         ByteSpansOverlap(out_nulls[j], count, out_selected_indices,
                          sel_bytes))) {
      return false;
    }
    for (size_t j2 = j + 1; j2 < m; ++j2) {
      if (ByteSpansOverlap(out_values[j], val_bytes, out_values[j2],
                           val_bytes) ||
          ByteSpansOverlap(out_values[j], val_bytes, out_nulls[j2], count) ||
          ByteSpansOverlap(out_nulls[j], count, out_values[j2], val_bytes) ||
          ByteSpansOverlap(out_nulls[j], count, out_nulls[j2], count)) {
        return false;
      }
    }
  }

  bool any_input_nulls = false;
  for (const JitColumnInput& col : columns) {
    if (col.has_nulls) {
      any_input_nulls = true;
      break;
    }
  }
  std::array<Impl::CompiledColDesc, kMaxJitReferencedColumns> descs{};
  std::array<uint8_t, kMaxStageOutputs> any_null_acc{};

  if (!any_input_nulls || count <= kZeroNullSliceRows) {
    FillColDescs(impl_->spec.column_encodings, columns, /*row_offset=*/0,
                 any_input_nulls, descs.data());
    uint64_t written = 0;
    auto fn = any_input_nulls ? impl_->fp_nullable : impl_->fp_nonnull;
    const uint8_t err = fn(descs.data(), static_cast<uint64_t>(count),
                           out_values.data(), out_nulls.data(),
                           any_null_acc.data(), &written, out_selected_indices);
    if (err != 0) {
      return false;
    }
    *out_count = static_cast<size_t>(written);
    for (size_t j = 0; j < out_any_nulls.size(); ++j) {
      out_any_nulls[j] = any_null_acc[j];
    }
    return true;
  }

  // Nullable slice loop bounded by `kZeroNullSliceRows` (4096, a multiple of
  // 8 so bit-packed byte offsets remain exact).
  size_t total_out = 0;
  std::array<int64_t*, kMaxStageOutputs> slice_vals{};
  std::array<uint8_t*, kMaxStageOutputs> slice_nulls{};
  std::array<uint8_t, kMaxStageOutputs> slice_any_nulls{};
  for (size_t offset = 0; offset < count; offset += kZeroNullSliceRows) {
    const size_t slice = std::min(kZeroNullSliceRows, count - offset);
    FillColDescs(impl_->spec.column_encodings, columns, offset,
                 /*any_input_nulls=*/true, descs.data());
    for (size_t j = 0; j < m; ++j) {
      slice_vals[j] = out_values[j] + total_out;
      slice_nulls[j] = out_nulls[j] + total_out;
    }
    uint32_t* slice_sel = out_selected_indices != nullptr
                              ? out_selected_indices + total_out
                              : nullptr;
    uint64_t slice_written = 0;
    const uint8_t err = impl_->fp_nullable(
        descs.data(), static_cast<uint64_t>(slice), slice_vals.data(),
        slice_nulls.data(), slice_any_nulls.data(), &slice_written, slice_sel);
    if (err != 0) {
      return false;
    }
    if (slice_sel != nullptr && offset > 0) {
      const auto base = static_cast<uint32_t>(offset);
      for (uint64_t i = 0; i < slice_written; ++i) {
        slice_sel[i] += base;
      }
    }
    total_out += static_cast<size_t>(slice_written);
    for (size_t j = 0; j < m; ++j) {
      any_null_acc[j] |= slice_any_nulls[j];
    }
  }
  *out_count = total_out;
  for (size_t j = 0; j < out_any_nulls.size(); ++j) {
    out_any_nulls[j] = any_null_acc[j];
  }
  return true;
}

TINYLAMB_JIT_CALL_BOUNDARY
bool JitStageProgram::ExecuteFilterAggregate(
    std::span<const JitColumnInput> columns, size_t count,
    std::span<JitStageAggState> states, uint64_t* out_selected_rows) const {
  if (!impl_ || impl_->spec.mode != StageMode::kFilterAggregate) {
    return false;
  }
  const size_t a_cnt = impl_->spec.agg_kinds.size();
  if (columns.size() != impl_->spec.referenced_columns.size() ||
      states.size() != a_cnt) {
    return false;
  }
  if (count == 0) {
    if (out_selected_rows != nullptr) {
      *out_selected_rows = 0;
    }
    return true;
  }
  if (!ValidateRuntimeColumns(impl_->spec.column_encodings, columns)) {
    return false;
  }
  for (size_t a = 0; a < a_cnt; ++a) {
    if (states[a].overflow != 0) {
      return false;
    }
  }

  bool any_input_nulls = false;
  for (const JitColumnInput& col : columns) {
    if (col.has_nulls) {
      any_input_nulls = true;
      break;
    }
  }
  std::array<Impl::CompiledColDesc, kMaxJitReferencedColumns> descs{};

  if (!any_input_nulls || count <= kZeroNullSliceRows) {
    FillColDescs(impl_->spec.column_encodings, columns, /*row_offset=*/0,
                 any_input_nulls, descs.data());
    uint64_t sel_rows = 0;
    auto fn = any_input_nulls ? impl_->fa_nullable : impl_->fa_nonnull;
    const uint8_t err = fn(descs.data(), static_cast<uint64_t>(count),
                           states.data(), &sel_rows);
    if (err != 0) {
      return false;
    }
    if (out_selected_rows != nullptr) {
      *out_selected_rows = sel_rows;
    }
    return true;
  }

  // Run over a stack copy across 4096-row slices so `states[a].value`/`count`
  // remain untouched if a later slice fails.
  std::array<JitStageAggState, kMaxStageOutputs> working{};
  for (size_t a = 0; a < a_cnt; ++a) {
    working[a] = states[a];
  }
  uint64_t total_sel = 0;
  for (size_t offset = 0; offset < count; offset += kZeroNullSliceRows) {
    const size_t slice = std::min(kZeroNullSliceRows, count - offset);
    FillColDescs(impl_->spec.column_encodings, columns, offset,
                 /*any_input_nulls=*/true, descs.data());
    uint64_t slice_sel = 0;
    const uint8_t err = impl_->fa_nullable(
        descs.data(), static_cast<uint64_t>(slice), working.data(), &slice_sel);
    if (err != 0) {
      for (size_t a = 0; a < a_cnt; ++a) {
        if (working[a].overflow != 0) {
          states[a].overflow = 1;
        }
      }
      return false;
    }
    total_sel += slice_sel;
  }
  for (size_t a = 0; a < a_cnt; ++a) {
    states[a] = working[a];
  }
  if (out_selected_rows != nullptr) {
    *out_selected_rows = total_sel;
  }
  return true;
}

#ifdef TINYLAMB_HAS_LLVM
namespace {

llvm::Value* EmitSplitMix64Packed(llvm::IRBuilder<>& b, llvm::Value* k) {
  llvm::Value* h = b.CreateMul(b.CreateXor(k, b.CreateLShr(k, b.getInt64(30))),
                               b.getInt64(0xbf58476d1ce4e5b9ULL));
  h = b.CreateMul(b.CreateXor(h, b.CreateLShr(h, b.getInt64(27))),
                  b.getInt64(0x94d049bb133111ebULL));
  return b.CreateXor(h, b.CreateLShr(h, b.getInt64(31)));
}

void EmitPrefetchRead(llvm::IRBuilder<>& b, llvm::Function* pf_fn,
                      llvm::Value* ptr) {
  b.CreateCall(pf_fn, {ptr, b.getInt32(0), b.getInt32(3), b.getInt32(1)});
}

void EmitPrefetchWrite(llvm::IRBuilder<>& b, llvm::Function* pf_fn,
                       llvm::Value* ptr) {
  b.CreateCall(pf_fn, {ptr, b.getInt32(1), b.getInt32(3), b.getInt32(1)});
}

llvm::MDNode* UnlikelyBranchWeights(llvm::LLVMContext& ctx) {
  auto* i32 = llvm::Type::getInt32Ty(ctx);
  const std::array<llvm::Metadata*, 3> md = {
      llvm::MDString::get(ctx, "branch_weights"),
      llvm::ConstantAsMetadata::get(llvm::ConstantInt::get(i32, 1)),
      llvm::ConstantAsMetadata::get(llvm::ConstantInt::get(i32, 100000)),
  };
  return llvm::MDNode::get(ctx, md);
}

llvm::Value* LoadAsDouble(llvm::IRBuilder<>& b, llvm::Value* ptr,
                          llvm::Value* idx, bool as_int64) {
  auto* i64 = b.getInt64Ty();
  auto* raw = b.CreateLoad(i64, b.CreateInBoundsGEP(i64, ptr, idx));
  return as_int64 ? b.CreateSIToFP(raw, b.getDoubleTy())
                  : b.CreateBitCast(raw, b.getDoubleTy());
}

}  // namespace
#endif  // TINYLAMB_HAS_LLVM

// ----------------------------------------------------------------------------
// JitDenseSplitRadixAgg
// ----------------------------------------------------------------------------

std::optional<JitDenseSplitRadixAgg::ExtractKernel>
JitDenseSplitRadixAgg::CompileExtract(ExtractSpec spec) {
#ifndef TINYLAMB_HAS_LLVM
  (void)spec;
  return std::nullopt;
#else
  if (spec.part_shift == 0 || spec.part_shift > kMaxPartShift ||
      static_cast<uint8_t>(spec.op) >
          static_cast<uint8_t>(ExprOp::kCoalesceMulIntZero)) {
    return std::nullopt;
  }
  // div_const is a runtime argument. The fusion caller only enables the
  // kSubDivConst / kSubSubAddDivConst shapes when fast_div != 0.0, so the
  // fdiv emitted below keeps AST's non-zero-divisor contract.
  uint8_t used_mask = 0x03U;
  if (spec.op == ExprOp::kColDouble || spec.op == ExprOp::kColInt64) {
    used_mask = 0x01U;
  } else if (spec.op == ExprOp::kSubSubAddDivConst) {
    used_mask = 0x0FU;
  }
  const uint8_t masked_val_nulls = spec.val_null_mask & used_mask;
  const uint32_t key =
      (static_cast<uint32_t>(spec.op) & 0x0FU) |
      (static_cast<uint32_t>(spec.use_sel ? 1U : 0U) << 4U) |
      (static_cast<uint32_t>(spec.jk_has_null ? 1U : 0U) << 5U) |
      (static_cast<uint32_t>(spec.pk0_has_null ? 1U : 0U) << 6U) |
      (static_cast<uint32_t>(masked_val_nulls) << 8U) |
      (static_cast<uint32_t>(spec.part_shift) << 12U);

  struct CacheEntry {
    std::shared_ptr<const jit_detail::CompiledModuleHandle> jit;
    ExtractFn fn{nullptr};
  };
  using EntryPtr = std::shared_ptr<const CacheEntry>;
  using Cache = jit_detail::SingleflightJitCache<uint32_t, EntryPtr>;
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const cache = new Cache(256, size_t{8} << 20);
  auto entry_ptr = cache->GetOrCompile(
      key,
      [&]() -> EntryPtr {
        InitializeLlvm();
        auto ctx = std::make_unique<llvm::LLVMContext>();
        auto module = std::make_unique<llvm::Module>(
            "tinylamb.dense_split_extract", *ctx);
        llvm::IRBuilder<> b(*ctx);
        auto* i8 = b.getInt8Ty();
        auto* i32 = b.getInt32Ty();
        auto* i64 = b.getInt64Ty();
        auto* f64 = b.getDoubleTy();
        auto* ptr = b.getPtrTy();
        constexpr std::string_view kSymbol = "tinylamb_dense_split_extract";
        std::array<llvm::Type*, 27> arg_tys{i32, ptr, ptr, ptr, i64, i64, ptr,
                                            ptr, ptr, i64, i64, ptr, i32, ptr,
                                            ptr, ptr, ptr, ptr, ptr, ptr, ptr,
                                            f64, ptr, ptr, ptr, i32, i64};
        auto* fn = llvm::Function::Create(
            llvm::FunctionType::get(i32, arg_tys, false),
            llvm::Function::ExternalLinkage, kSymbol, *module);
        for (unsigned ai = 1; ai <= 20; ++ai) {
          if (arg_tys[ai] == ptr) {
            fn->addParamAttr(ai, llvm::Attribute::ReadOnly);
          }
        }
        fn->addParamAttr(22, llvm::Attribute::NoAlias);
        fn->addParamAttr(23, llvm::Attribute::NoAlias);
        fn->addParamAttr(24, llvm::Attribute::NoAlias);

        auto* count = fn->getArg(0);
        auto* sel = fn->getArg(1);
        auto* jk_vals = fn->getArg(2);
        auto* jk_nulls = fn->getArg(3);
        auto* jk_min = fn->getArg(4);
        auto* jk_span = fn->getArg(5);
        auto* key_to_rsubgid = fn->getArg(6);
        auto* pk0_vals = fn->getArg(7);
        auto* pk0_nulls = fn->getArg(8);
        auto* pk0_min = fn->getArg(9);
        auto* pk0_span = fn->getArg(10);
        auto* pk0_subgid = fn->getArg(11);
        auto* pk0_card = fn->getArg(12);
        std::array<llvm::Value*, 4> v_ptrs{fn->getArg(13), fn->getArg(15),
                                           fn->getArg(17), fn->getArg(19)};
        std::array<llvm::Value*, 4> n_ptrs{fn->getArg(14), fn->getArg(16),
                                           fn->getArg(18), fn->getArg(20)};
        auto* div_const = fn->getArg(21);
        auto* out_tagged = fn->getArg(22);
        auto* out_vals = fn->getArg(23);
        auto* part_hist = fn->getArg(24);
        auto* source_count = fn->getArg(25);
        auto* part_count = fn->getArg(26);

        const auto blk = [&](std::string_view name) {
          return llvm::BasicBlock::Create(*ctx, name, fn);
        };
        auto* entry = blk("entry");
        auto* valid_input = blk("valid.input");
        auto* loop_hdr = blk("loop.hdr");
        auto* loop_latch = blk("loop.latch");
        auto* exit_blk = blk("exit");
        auto* invalid_input = blk("invalid.input");

        b.SetInsertPoint(entry);
        b.CreateCondBr(b.CreateICmpEQ(count, b.getInt32(0)), exit_blk,
                       valid_input);

        b.SetInsertPoint(valid_input);
        auto* inputs_ok = spec.use_sel ? b.CreateIsNotNull(sel)
                                       : b.CreateICmpULE(count, source_count);
        b.CreateCondBr(inputs_ok, loop_hdr, invalid_input);

        b.SetInsertPoint(loop_hdr);
        auto* idx_phi = b.CreatePHI(i32, 2, "idx");
        auto* m_phi = b.CreatePHI(i32, 2, "m");
        idx_phi->addIncoming(b.getInt32(0), valid_input);
        m_phi->addIncoming(b.getInt32(0), valid_input);

        llvm::Value* r64 = b.CreateZExt(idx_phi, i64);
        if (spec.use_sel) {
          auto* r32 = b.CreateLoad(i32, b.CreateInBoundsGEP(i32, sel, r64));
          auto* selected_row = blk("selected.row");
          b.CreateCondBr(b.CreateICmpULT(r32, source_count), selected_row,
                         invalid_input);
          b.SetInsertPoint(selected_row);
          r64 = b.CreateZExt(r32, i64);
        }

        std::vector<llvm::BasicBlock*> skip_blocks;
        if (spec.jk_has_null) {
          auto* next_b = blk("jk.lookup");
          auto* jkn = b.CreateLoad(i8, b.CreateInBoundsGEP(i8, jk_nulls, r64));
          auto* cur = b.GetInsertBlock();
          b.CreateCondBr(b.CreateICmpEQ(jkn, b.getInt8(0)), next_b, loop_latch);
          skip_blocks.push_back(cur);
          b.SetInsertPoint(next_b);
        }

        auto* jk = b.CreateLoad(i64, b.CreateInBoundsGEP(i64, jk_vals, r64));
        auto* jk_off = b.CreateSub(jk, jk_min);
        {
          auto* next_b = blk("jk.table");
          auto* cur = b.GetInsertBlock();
          b.CreateCondBr(b.CreateICmpULT(jk_off, jk_span), next_b, loop_latch);
          skip_blocks.push_back(cur);
          b.SetInsertPoint(next_b);
        }
        auto* r_subgid =
            b.CreateLoad(i32, b.CreateInBoundsGEP(i32, key_to_rsubgid, jk_off));
        {
          auto* next_b = blk(spec.pk0_has_null ? "pk0.null" : "pk0.lookup");
          auto* cur = b.GetInsertBlock();
          b.CreateCondBr(b.CreateICmpNE(r_subgid, b.getInt32(UINT32_MAX)),
                         next_b, loop_latch);
          skip_blocks.push_back(cur);
          b.SetInsertPoint(next_b);
        }

        if (spec.pk0_has_null) {
          auto* next_b = blk("pk0.lookup");
          auto* pkn = b.CreateLoad(i8, b.CreateInBoundsGEP(i8, pk0_nulls, r64));
          auto* cur = b.GetInsertBlock();
          b.CreateCondBr(b.CreateICmpEQ(pkn, b.getInt8(0)), next_b, loop_latch);
          skip_blocks.push_back(cur);
          b.SetInsertPoint(next_b);
        }

        auto* pk = b.CreateLoad(i64, b.CreateInBoundsGEP(i64, pk0_vals, r64));
        auto* pk_off = b.CreateSub(pk, pk0_min);
        {
          auto* next_b = blk("pk0.table");
          auto* cur = b.GetInsertBlock();
          b.CreateCondBr(b.CreateICmpULT(pk_off, pk0_span), next_b, loop_latch);
          skip_blocks.push_back(cur);
          b.SetInsertPoint(next_b);
        }
        auto* p_subgid =
            b.CreateLoad(i32, b.CreateInBoundsGEP(i32, pk0_subgid, pk_off));
        {
          auto* next_b = blk("emit");
          auto* cur = b.GetInsertBlock();
          b.CreateCondBr(b.CreateICmpNE(p_subgid, b.getInt32(UINT32_MAX)),
                         next_b, loop_latch);
          skip_blocks.push_back(cur);
          b.SetInsertPoint(next_b);
        }

        auto* gid = b.CreateAdd(b.CreateMul(r_subgid, pk0_card), p_subgid);
        llvm::Value* any_null = b.getFalse();
        for (uint8_t c = 0; c < 4; ++c) {
          if ((masked_val_nulls & (1U << c)) != 0U) {
            auto* nc =
                b.CreateLoad(i8, b.CreateInBoundsGEP(i8, n_ptrs[c], r64));
            any_null = b.CreateOr(any_null, b.CreateICmpNE(nc, b.getInt8(0)));
          }
        }

        const auto [raw_val,
                    is_coalesce] = [&]() -> std::pair<llvm::Value*, bool> {
          switch (spec.op) {
            case ExprOp::kColDouble:
              return {LoadAsDouble(b, v_ptrs[0], r64, false), false};
            case ExprOp::kColInt64:
              return {LoadAsDouble(b, v_ptrs[0], r64, true), false};
            case ExprOp::kSubDouble:
              return {b.CreateFSub(LoadAsDouble(b, v_ptrs[0], r64, false),
                                   LoadAsDouble(b, v_ptrs[1], r64, false)),
                      false};
            case ExprOp::kAddDouble:
              return {b.CreateFAdd(LoadAsDouble(b, v_ptrs[0], r64, false),
                                   LoadAsDouble(b, v_ptrs[1], r64, false)),
                      false};
            case ExprOp::kSubDivConst:
              return {b.CreateFDiv(
                          b.CreateFSub(LoadAsDouble(b, v_ptrs[0], r64, false),
                                       LoadAsDouble(b, v_ptrs[1], r64, false)),
                          div_const),
                      false};
            case ExprOp::kSubSubAddDivConst: {
              auto* d01 = b.CreateFSub(LoadAsDouble(b, v_ptrs[0], r64, false),
                                       LoadAsDouble(b, v_ptrs[1], r64, false));
              auto* d2 =
                  b.CreateFSub(d01, LoadAsDouble(b, v_ptrs[2], r64, false));
              auto* d3 =
                  b.CreateFAdd(d2, LoadAsDouble(b, v_ptrs[3], r64, false));
              return {b.CreateFDiv(d3, div_const), false};
            }
            case ExprOp::kMulDoubleInt:
              return {b.CreateFMul(LoadAsDouble(b, v_ptrs[0], r64, false),
                                   LoadAsDouble(b, v_ptrs[1], r64, true)),
                      false};
            case ExprOp::kCoalesceMulZero:
              return {b.CreateFMul(LoadAsDouble(b, v_ptrs[0], r64, false),
                                   LoadAsDouble(b, v_ptrs[1], r64, true)),
                      true};
            case ExprOp::kMulDoubleDouble:
              return {b.CreateFMul(LoadAsDouble(b, v_ptrs[0], r64, false),
                                   LoadAsDouble(b, v_ptrs[1], r64, false)),
                      false};
            case ExprOp::kCoalesceMulDoubleZero:
              return {b.CreateFMul(LoadAsDouble(b, v_ptrs[0], r64, false),
                                   LoadAsDouble(b, v_ptrs[1], r64, false)),
                      true};
            case ExprOp::kMulIntInt:
              return {b.CreateFMul(LoadAsDouble(b, v_ptrs[0], r64, true),
                                   LoadAsDouble(b, v_ptrs[1], r64, true)),
                      false};
            case ExprOp::kCoalesceMulIntZero:
              return {b.CreateFMul(LoadAsDouble(b, v_ptrs[0], r64, true),
                                   LoadAsDouble(b, v_ptrs[1], r64, true)),
                      true};
            default:
              llvm_unreachable(
                  "unexpected expression op in fused grouped join");
          }
        }();

        auto* emit_val =
            b.CreateSelect(any_null, llvm::ConstantFP::get(f64, 0.0), raw_val);
        // The fusion caller bounds dom = r_subgid * pk0_card + p_subgid to
        // 2^21, so a valid gid never sets bit31 and cannot collide with the
        // NULL marker added below.
        llvm::Value* tagged = gid;
        if (!is_coalesce && masked_val_nulls != 0U) {
          auto* sign_bit =
              b.CreateShl(b.CreateZExt(any_null, i32), b.getInt32(31));
          tagged = b.CreateOr(gid, sign_bit);
        }
        auto* p64 =
            b.CreateZExt(b.CreateLShr(gid, b.getInt32(spec.part_shift)), i64);
        auto* emit_blk = blk("emit");
        b.CreateCondBr(b.CreateICmpULT(p64, part_count), emit_blk,
                       invalid_input);
        b.SetInsertPoint(emit_blk);
        auto* m64 = b.CreateZExt(m_phi, i64);
        b.CreateStore(tagged, b.CreateInBoundsGEP(i32, out_tagged, m64));
        b.CreateStore(emit_val, b.CreateInBoundsGEP(f64, out_vals, m64));
        auto* hist_p = b.CreateInBoundsGEP(i32, part_hist, p64);
        b.CreateStore(b.CreateAdd(b.CreateLoad(i32, hist_p), b.getInt32(1)),
                      hist_p);
        auto* m_inc = b.CreateAdd(m_phi, b.getInt32(1));
        b.CreateBr(loop_latch);

        b.SetInsertPoint(loop_latch);
        auto* m_next =
            b.CreatePHI(i32, static_cast<unsigned>(skip_blocks.size() + 1));
        for (llvm::BasicBlock* sb : skip_blocks) {
          m_next->addIncoming(m_phi, sb);
        }
        m_next->addIncoming(m_inc, emit_blk);
        auto* idx_next = b.CreateAdd(idx_phi, b.getInt32(1));
        idx_phi->addIncoming(idx_next, loop_latch);
        m_phi->addIncoming(m_next, loop_latch);
        b.CreateCondBr(b.CreateICmpULT(idx_next, count), loop_hdr, exit_blk);

        b.SetInsertPoint(exit_blk);
        auto* ret_phi = b.CreatePHI(i32, 2);
        ret_phi->addIncoming(b.getInt32(0), entry);
        ret_phi->addIncoming(m_next, loop_latch);
        b.CreateRet(ret_phi);

        b.SetInsertPoint(invalid_input);
        b.CreateRet(b.getInt32(kInvalidExtractCount));

        auto jit = OptimizeAndCompileModule(std::move(module), std::move(ctx),
                                            "dense-split-extract");
        if (!jit) {
          return nullptr;
        }
        auto compiled = jit->Lookup<ExtractFn>(kSymbol);
        if (compiled == nullptr) {
          return nullptr;
        }
        return std::make_shared<CacheEntry>(
            CacheEntry{.jit = std::move(jit), .fn = compiled});
      },
      [](const EntryPtr& p) { return p->jit ? p->jit->ChargedBytes() : 0; });
  if (!entry_ptr) {
    return std::nullopt;
  }
  return ExtractKernel(entry_ptr->fn, std::move(entry_ptr));
#endif
}

std::optional<JitDenseSplitRadixAgg::ScatterKernel>
JitDenseSplitRadixAgg::CompileScatter(uint8_t part_shift) {
#ifndef TINYLAMB_HAS_LLVM
  (void)part_shift;
  return std::nullopt;
#else
  if (part_shift == 0 || part_shift > kMaxPartShift) {
    return std::nullopt;
  }
  struct CacheEntry {
    std::shared_ptr<const jit_detail::CompiledModuleHandle> jit;
    ScatterFn fn{nullptr};
  };
  using EntryPtr = std::shared_ptr<const CacheEntry>;
  using Cache = jit_detail::SingleflightJitCache<uint8_t, EntryPtr>;
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const cache = new Cache(32, size_t{2} << 20);
  auto entry_ptr = cache->GetOrCompile(
      part_shift,
      [&]() -> EntryPtr {
        InitializeLlvm();
        auto ctx = std::make_unique<llvm::LLVMContext>();
        auto module = std::make_unique<llvm::Module>(
            "tinylamb.dense_split_scatter", *ctx);
        llvm::IRBuilder<> b(*ctx);
        auto* i32 = b.getInt32Ty();
        auto* i64 = b.getInt64Ty();
        auto* f64 = b.getDoubleTy();
        auto* ptr = b.getPtrTy();
        constexpr std::string_view kSymbol = "tinylamb_dense_split_scatter";
        auto* fn = llvm::Function::Create(
            llvm::FunctionType::get(b.getVoidTy(),
                                    {i32, ptr, ptr, ptr, ptr, ptr}, false),
            llvm::Function::ExternalLinkage, kSymbol, *module);
        fn->addParamAttr(1, llvm::Attribute::ReadOnly);
        fn->addParamAttr(2, llvm::Attribute::ReadOnly);
        fn->addParamAttr(3, llvm::Attribute::ReadOnly);
        fn->addParamAttr(4, llvm::Attribute::ReadOnly);
        fn->addParamAttr(5, llvm::Attribute::NoAlias);

        auto* count = fn->getArg(0);
        auto* in_tgs = fn->getArg(1);
        auto* in_vals = fn->getArg(2);
        auto* dst_gids = fn->getArg(3);
        auto* dst_vals = fn->getArg(4);
        auto* dst_pos = fn->getArg(5);

        auto* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
        auto* body = llvm::BasicBlock::Create(*ctx, "body", fn);
        auto* exit_blk = llvm::BasicBlock::Create(*ctx, "exit", fn);

        b.SetInsertPoint(entry);
        b.CreateCondBr(b.CreateICmpEQ(count, b.getInt32(0)), exit_blk, body);

        b.SetInsertPoint(body);
        auto* i_phi = b.CreatePHI(i32, 2);
        i_phi->addIncoming(b.getInt32(0), entry);
        auto* i64_v = b.CreateZExt(i_phi, i64);
        auto* tg = b.CreateLoad(i32, b.CreateInBoundsGEP(i32, in_tgs, i64_v));
        auto* val = b.CreateLoad(f64, b.CreateInBoundsGEP(f64, in_vals, i64_v));
        auto* gid = b.CreateAnd(tg, b.getInt32(0x7FFFFFFFU));
        auto* p64 =
            b.CreateZExt(b.CreateLShr(gid, b.getInt32(part_shift)), i64);
        const uint32_t low_mask = (uint32_t{1} << part_shift) - 1U;
        auto* local_tg = b.CreateOr(b.CreateAnd(gid, b.getInt32(low_mask)),
                                    b.CreateAnd(tg, b.getInt32(0x80000000U)));
        auto* pos_ptr = b.CreateInBoundsGEP(i32, dst_pos, p64);
        auto* pos = b.CreateLoad(i32, pos_ptr);
        b.CreateStore(b.CreateAdd(pos, b.getInt32(1)), pos_ptr);
        auto* pos64 = b.CreateZExt(pos, i64);
        auto* gp = b.CreateLoad(ptr, b.CreateInBoundsGEP(ptr, dst_gids, p64));
        auto* vp = b.CreateLoad(ptr, b.CreateInBoundsGEP(ptr, dst_vals, p64));
        b.CreateStore(local_tg, b.CreateInBoundsGEP(i32, gp, pos64));
        b.CreateStore(val, b.CreateInBoundsGEP(f64, vp, pos64));
        auto* i_next = b.CreateAdd(i_phi, b.getInt32(1));
        i_phi->addIncoming(i_next, body);
        b.CreateCondBr(b.CreateICmpULT(i_next, count), body, exit_blk);

        b.SetInsertPoint(exit_blk);
        b.CreateRetVoid();

        auto jit = OptimizeAndCompileModule(std::move(module), std::move(ctx),
                                            "dense-split-scatter");
        if (!jit) {
          return nullptr;
        }
        auto compiled = jit->Lookup<ScatterFn>(kSymbol);
        if (compiled == nullptr) {
          return nullptr;
        }
        return std::make_shared<CacheEntry>(
            CacheEntry{.jit = std::move(jit), .fn = compiled});
      },
      [](const EntryPtr& p) { return p->jit ? p->jit->ChargedBytes() : 0; });
  if (!entry_ptr) {
    return std::nullopt;
  }
  return ScatterKernel(entry_ptr->fn, std::move(entry_ptr));
#endif
}

std::optional<JitDenseSplitRadixAgg::AccumKernel>
JitDenseSplitRadixAgg::CompileAccum(bool is_avg, bool check_inf) {
#ifndef TINYLAMB_HAS_LLVM
  (void)is_avg;
  (void)check_inf;
  return std::nullopt;
#else
  const auto key =
      static_cast<uint8_t>((is_avg ? 1U : 0U) | (check_inf ? 2U : 0U));
  struct CacheEntry {
    std::shared_ptr<const jit_detail::CompiledModuleHandle> jit;
    AccumFn fn{nullptr};
  };
  using EntryPtr = std::shared_ptr<const CacheEntry>;
  using Cache = jit_detail::SingleflightJitCache<uint8_t, EntryPtr>;
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const cache = new Cache(8, size_t{2} << 20);
  auto entry_ptr = cache->GetOrCompile(
      key,
      [&]() -> EntryPtr {
        InitializeLlvm();
        auto ctx = std::make_unique<llvm::LLVMContext>();
        auto module =
            std::make_unique<llvm::Module>("tinylamb.dense_split_accum", *ctx);
        llvm::IRBuilder<> b(*ctx);
        auto* i32 = b.getInt32Ty();
        auto* i64 = b.getInt64Ty();
        auto* f64 = b.getDoubleTy();
        auto* ptr = b.getPtrTy();
        constexpr std::string_view kSymbol = "tinylamb_dense_split_accum";
        auto* fn = llvm::Function::Create(
            llvm::FunctionType::get(
                b.getVoidTy(), {i32, ptr, ptr, ptr, ptr, ptr, ptr, ptr}, false),
            llvm::Function::ExternalLinkage, kSymbol, *module);
        fn->addParamAttr(1, llvm::Attribute::ReadOnly);
        fn->addParamAttr(2, llvm::Attribute::ReadOnly);
        fn->addParamAttr(3, llvm::Attribute::NoAlias);
        fn->addParamAttr(4, llvm::Attribute::NoAlias);
        fn->addParamAttr(5, llvm::Attribute::NoAlias);
        fn->addParamAttr(6, llvm::Attribute::NoAlias);
        fn->addParamAttr(7, llvm::Attribute::NoAlias);

        auto* count = fn->getArg(0);
        auto* in_tgs = fn->getArg(1);
        auto* in_vals = fn->getArg(2);
        auto* sums = fn->getArg(3);
        auto* counts = fn->getArg(4);
        auto* matched_bits = fn->getArg(5);
        auto* nonnull_bits = fn->getArg(6);
        auto* inf_flag = fn->getArg(7);

        llvm::Function* pf_fn =
            IntrinsicDecl(module.get(), llvm::Intrinsic::prefetch, {ptr});
        llvm::Function* fabs_fn =
            check_inf
                ? IntrinsicDecl(module.get(), llvm::Intrinsic::fabs, {f64})
                : nullptr;
        llvm::Constant* pos_inf =
            check_inf ? llvm::ConstantFP::getInfinity(f64) : nullptr;
        llvm::MDNode* unlikely_md =
            check_inf ? UnlikelyBranchWeights(*ctx) : nullptr;

        auto* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
        auto* pf_cond = llvm::BasicBlock::Create(*ctx, "pf.cond", fn);
        auto* tail_cond = llvm::BasicBlock::Create(*ctx, "tail.cond", fn);
        auto* exit_blk = llvm::BasicBlock::Create(*ctx, "exit", fn);

        b.SetInsertPoint(entry);
        auto* has_pf = b.CreateICmpUGT(count, b.getInt32(8));
        auto* pf_end = b.CreateSelect(has_pf, b.CreateSub(count, b.getInt32(8)),
                                      b.getInt32(0));
        b.CreateBr(pf_cond);

        const auto build_stage =
            [&](llvm::BasicBlock* cond_blk, llvm::BasicBlock* prev_blk,
                llvm::BasicBlock* next_stage, llvm::Value* start_i,
                llvm::Value* end_i, bool do_pf,
                std::string_view tag) -> llvm::Value* {
          const auto mk = [&](std::string_view s) {
            return llvm::BasicBlock::Create(
                *ctx, std::string(tag) + std::string(s), fn);
          };
          auto* body = mk(".body");
          auto* nonnull_blk = mk(".nonnull");
          auto* latch = mk(".latch");

          b.SetInsertPoint(cond_blk);
          auto* i_phi = b.CreatePHI(i32, 2);
          i_phi->addIncoming(start_i, prev_blk);
          b.CreateCondBr(b.CreateICmpULT(i_phi, end_i), body, next_stage);

          b.SetInsertPoint(body);
          auto* i64_v = b.CreateZExt(i_phi, i64);
          if (do_pf) {
            auto* pf_idx = b.CreateAdd(i64_v, b.getInt64(8));
            auto* pf_tg =
                b.CreateLoad(i32, b.CreateInBoundsGEP(i32, in_tgs, pf_idx));
            auto* pf_lg =
                b.CreateZExt(b.CreateAnd(pf_tg, b.getInt32(0x7FFFFFFFU)), i64);
            EmitPrefetchWrite(b, pf_fn, b.CreateInBoundsGEP(f64, sums, pf_lg));
          }
          auto* tg = b.CreateLoad(i32, b.CreateInBoundsGEP(i32, in_tgs, i64_v));
          auto* lg32 = b.CreateAnd(tg, b.getInt32(0x7FFFFFFFU));
          auto* lg64 = b.CreateZExt(lg32, i64);
          auto* widx = b.CreateLShr(lg64, b.getInt64(6));
          auto* bit =
              b.CreateShl(b.getInt64(1), b.CreateAnd(lg64, b.getInt64(63)));
          auto* mb_ptr = b.CreateInBoundsGEP(i64, matched_bits, widx);
          b.CreateStore(b.CreateOr(b.CreateLoad(i64, mb_ptr), bit), mb_ptr);
          b.CreateCondBr(b.CreateICmpSGE(tg, b.getInt32(0)), nonnull_blk,
                         latch);

          b.SetInsertPoint(nonnull_blk);
          auto* nb_ptr = b.CreateInBoundsGEP(i64, nonnull_bits, widx);
          b.CreateStore(b.CreateOr(b.CreateLoad(i64, nb_ptr), bit), nb_ptr);
          auto* s_ptr = b.CreateInBoundsGEP(f64, sums, lg64);
          auto* prev = b.CreateLoad(f64, s_ptr);
          auto* dv =
              b.CreateLoad(f64, b.CreateInBoundsGEP(f64, in_vals, i64_v));
          auto* next_s = b.CreateFAdd(prev, dv);
          if (check_inf) {
            auto* inf_next =
                b.CreateFCmpOEQ(b.CreateCall(fabs_fn, {next_s}), pos_inf);
            auto* fin_prev =
                b.CreateFCmpUNE(b.CreateCall(fabs_fn, {prev}), pos_inf);
            auto* fin_dv =
                b.CreateFCmpUNE(b.CreateCall(fabs_fn, {dv}), pos_inf);
            auto* ovf = b.CreateAnd(inf_next, b.CreateAnd(fin_prev, fin_dv));
            auto* set_inf = mk(".set_inf");
            auto* after_inf = mk(".after_inf");
            auto* br = b.CreateCondBr(ovf, set_inf, after_inf);
            br->setMetadata(llvm::LLVMContext::MD_prof, unlikely_md);
            b.SetInsertPoint(set_inf);
            b.CreateStore(b.getInt8(1), inf_flag);
            b.CreateBr(after_inf);
            b.SetInsertPoint(after_inf);
          }
          b.CreateStore(next_s, s_ptr);
          if (is_avg) {
            auto* c_ptr = b.CreateInBoundsGEP(i64, counts, lg64);
            b.CreateStore(b.CreateAdd(b.CreateLoad(i64, c_ptr), b.getInt64(1)),
                          c_ptr);
          }
          b.CreateBr(latch);

          b.SetInsertPoint(latch);
          auto* i_next = b.CreateAdd(i_phi, b.getInt32(1));
          i_phi->addIncoming(i_next, latch);
          b.CreateBr(cond_blk);
          return end_i;
        };

        llvm::Value* tail_start = build_stage(
            pf_cond, entry, tail_cond, b.getInt32(0), pf_end, true, "pf");
        (void)build_stage(tail_cond, pf_cond, exit_blk, tail_start, count,
                          false, "tl");

        b.SetInsertPoint(exit_blk);
        b.CreateRetVoid();

        auto jit = OptimizeAndCompileModule(std::move(module), std::move(ctx),
                                            "dense-split-accum");
        if (!jit) {
          return nullptr;
        }
        auto compiled = jit->Lookup<AccumFn>(kSymbol);
        if (compiled == nullptr) {
          return nullptr;
        }
        return std::make_shared<CacheEntry>(
            CacheEntry{.jit = std::move(jit), .fn = compiled});
      },
      [](const EntryPtr& p) { return p->jit ? p->jit->ChargedBytes() : 0; });
  if (!entry_ptr) {
    return std::nullopt;
  }
  return AccumKernel(entry_ptr->fn, std::move(entry_ptr));
#endif
}

TINYLAMB_JIT_CALL_BOUNDARY
uint32_t JitDenseSplitRadixAgg::ExtractKernel::Run(
    uint32_t count, uint32_t source_count, const uint32_t* sel,
    const int64_t* jk_vals, const uint8_t* jk_nulls, int64_t jk_min,
    uint64_t jk_span, const uint32_t* key_to_rsubgid, const int64_t* pk0_vals,
    const uint8_t* pk0_nulls, int64_t pk0_min, uint64_t pk0_span,
    const uint32_t* pk0_subgid, uint32_t pk0_card, const int64_t* v0,
    const uint8_t* n0, const int64_t* v1, const uint8_t* n1, const int64_t* v2,
    const uint8_t* n2, const int64_t* v3, const uint8_t* n3, double div_const,
    uint32_t* out_tagged_gids, double* out_vals,
    std::span<uint32_t> part_hist) const noexcept {
  if (count == kInvalidExtractCount) {
    return kInvalidExtractCount;
  }
  return fn_(count, sel, jk_vals, jk_nulls, jk_min, jk_span, key_to_rsubgid,
             pk0_vals, pk0_nulls, pk0_min, pk0_span, pk0_subgid, pk0_card, v0,
             n0, v1, n1, v2, n2, v3, n3, div_const, out_tagged_gids, out_vals,
             part_hist.data(), source_count, part_hist.size());
}

TINYLAMB_JIT_CALL_BOUNDARY
void JitDenseSplitRadixAgg::ScatterKernel::Run(
    uint32_t count, const uint32_t* in_tagged_gids, const double* in_vals,
    uint32_t* const* dst_gids, double* const* dst_vals,
    uint32_t* dst_pos) const noexcept {
  fn_(count, in_tagged_gids, in_vals, dst_gids, dst_vals, dst_pos);
}

TINYLAMB_JIT_CALL_BOUNDARY
void JitDenseSplitRadixAgg::AccumKernel::Run(
    uint32_t count, const uint32_t* local_tagged_gids, const double* vals,
    double* sums, uint64_t* counts, uint64_t* matched_bits,
    uint64_t* nonnull_bits, uint8_t* inf_flag) const noexcept {
  fn_(count, local_tagged_gids, vals, sums, counts, matched_bits, nonnull_bits,
      inf_flag);
}

// ----------------------------------------------------------------------------
// JitPacked2x32HashProbe
// ----------------------------------------------------------------------------

std::optional<JitPacked2x32HashProbe> JitPacked2x32HashProbe::Compile(
    bool has_null0, bool has_null1, bool has_bloom, bool has_bias) {
#ifndef TINYLAMB_HAS_LLVM
  (void)has_null0;
  (void)has_null1;
  (void)has_bloom;
  (void)has_bias;
  return std::nullopt;
#else
  const auto key =
      static_cast<uint8_t>((has_null0 ? 1U : 0U) | (has_null1 ? 2U : 0U) |
                           (has_bloom ? 4U : 0U) | (has_bias ? 8U : 0U));
  struct CacheEntry {
    std::shared_ptr<const jit_detail::CompiledModuleHandle> jit;
    ProbeFn fn{nullptr};
  };
  using EntryPtr = std::shared_ptr<const CacheEntry>;
  using Cache = jit_detail::SingleflightJitCache<uint8_t, EntryPtr>;
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const cache = new Cache(16, size_t{2} << 20);
  auto entry_ptr = cache->GetOrCompile(
      key,
      [&]() -> EntryPtr {
        InitializeLlvm();
        auto ctx = std::make_unique<llvm::LLVMContext>();
        auto module = std::make_unique<llvm::Module>(
            "tinylamb.packed2x32_hash_probe", *ctx);
        llvm::IRBuilder<> b(*ctx);
        auto* i8 = b.getInt8Ty();
        auto* i32 = b.getInt32Ty();
        auto* i64 = b.getInt64Ty();
        auto* ptr = b.getPtrTy();
        constexpr std::string_view kSymbol = "tinylamb_packed2x32_hash_probe";
        auto* fn = llvm::Function::Create(
            llvm::FunctionType::get(b.getVoidTy(),
                                    {i32, ptr, ptr, ptr, ptr, i64, i64, ptr,
                                     i64, ptr, ptr, i64, ptr},
                                    false),
            llvm::Function::ExternalLinkage, kSymbol, *module);
        for (unsigned ai : {1U, 2U, 3U, 4U, 7U, 9U, 10U}) {
          fn->addParamAttr(ai, llvm::Attribute::ReadOnly);
        }
        fn->addParamAttr(12, llvm::Attribute::NoAlias);

        auto* count = fn->getArg(0);
        auto* k0_ptr = fn->getArg(1);
        auto* n0_ptr = fn->getArg(2);
        auto* k1_ptr = fn->getArg(3);
        auto* n1_ptr = fn->getArg(4);
        auto* bias0 = fn->getArg(5);
        auto* bias1 = fn->getArg(6);
        auto* bloom_words = fn->getArg(7);
        auto* bloom_mask = fn->getArg(8);
        auto* ht_keys = fn->getArg(9);
        auto* ht_heads = fn->getArg(10);
        auto* ht_mask = fn->getArg(11);
        auto* out_heads = fn->getArg(12);

        llvm::Function* pf_fn =
            IntrinsicDecl(module.get(), llvm::Intrinsic::prefetch, {ptr});

        auto* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
        auto* pf_cond = llvm::BasicBlock::Create(*ctx, "pf.cond", fn);
        auto* tl_cond = llvm::BasicBlock::Create(*ctx, "tl.cond", fn);
        auto* exit_blk = llvm::BasicBlock::Create(*ctx, "exit", fn);

        b.SetInsertPoint(entry);
        auto* pf_end =
            b.CreateSelect(b.CreateICmpUGT(count, b.getInt32(8)),
                           b.CreateSub(count, b.getInt32(8)), b.getInt32(0));
        b.CreateBr(pf_cond);

        const auto pack_and_hash = [&](llvm::Value* v0, llvm::Value* v1,
                                       llvm::Value** out_packed,
                                       llvm::Value** out_fits) {
          if (has_bias) {
            v0 = b.CreateAdd(v0, bias0);
            v1 = b.CreateAdd(v1, bias1);
          }
          auto* t0 = b.CreateTrunc(v0, i32);
          auto* t1 = b.CreateTrunc(v1, i32);
          *out_fits = b.CreateAnd(b.CreateICmpEQ(b.CreateSExt(t0, i64), v0),
                                  b.CreateICmpEQ(b.CreateSExt(t1, i64), v1));
          *out_packed =
              b.CreateOr(b.CreateShl(b.CreateZExt(t0, i64), b.getInt64(32)),
                         b.CreateZExt(t1, i64));
          return EmitSplitMix64Packed(b, *out_packed);
        };

        const auto build_stage = [&](llvm::BasicBlock* cond_blk,
                                     llvm::BasicBlock* prev_blk,
                                     llvm::BasicBlock* next_stage,
                                     llvm::Value* start_i, llvm::Value* end_i,
                                     bool do_pf, std::string_view tag) {
          const auto mk = [&](std::string_view s) {
            return llvm::BasicBlock::Create(
                *ctx, std::string(tag) + std::string(s), fn);
          };
          auto* body = mk(".body");
          auto* check_range = mk(".range");
          auto* probe_hdr = mk(".probe.hdr");
          auto* probe_key = mk(".probe.key");
          auto* write_miss = mk(".miss");
          auto* latch = mk(".latch");

          b.SetInsertPoint(cond_blk);
          auto* i_phi = b.CreatePHI(i32, 2);
          i_phi->addIncoming(start_i, prev_blk);
          b.CreateCondBr(b.CreateICmpULT(i_phi, end_i), body, next_stage);

          b.SetInsertPoint(body);
          auto* i64_v = b.CreateZExt(i_phi, i64);
          if (do_pf) {
            auto* pi = b.CreateAdd(i64_v, b.getInt64(8));
            auto* pv0 = b.CreateLoad(i64, b.CreateInBoundsGEP(i64, k0_ptr, pi));
            auto* pv1 = b.CreateLoad(i64, b.CreateInBoundsGEP(i64, k1_ptr, pi));
            llvm::Value* pf_packed = nullptr;
            llvm::Value* pf_fits = nullptr;
            auto* ph = pack_and_hash(pv0, pv1, &pf_packed, &pf_fits);
            (void)pf_packed;
            (void)pf_fits;
            if (has_bloom) {
              auto* bw =
                  b.CreateAnd(b.CreateLShr(ph, b.getInt64(6)), bloom_mask);
              EmitPrefetchRead(b, pf_fn,
                               b.CreateInBoundsGEP(i64, bloom_words, bw));
            } else {
              auto* ps = b.CreateAnd(ph, ht_mask);
              EmitPrefetchRead(b, pf_fn,
                               b.CreateInBoundsGEP(i32, ht_heads, ps));
              EmitPrefetchRead(b, pf_fn, b.CreateInBoundsGEP(i64, ht_keys, ps));
            }
          }

          if (has_null0 || has_null1) {
            llvm::Value* any_null = b.getFalse();
            if (has_null0) {
              auto* nv0 =
                  b.CreateLoad(i8, b.CreateInBoundsGEP(i8, n0_ptr, i64_v));
              any_null =
                  b.CreateOr(any_null, b.CreateICmpNE(nv0, b.getInt8(0)));
            }
            if (has_null1) {
              auto* nv1 =
                  b.CreateLoad(i8, b.CreateInBoundsGEP(i8, n1_ptr, i64_v));
              any_null =
                  b.CreateOr(any_null, b.CreateICmpNE(nv1, b.getInt8(0)));
            }
            b.CreateCondBr(any_null, write_miss, check_range);
          } else {
            b.CreateBr(check_range);
          }

          b.SetInsertPoint(check_range);
          auto* v0 = b.CreateLoad(i64, b.CreateInBoundsGEP(i64, k0_ptr, i64_v));
          auto* v1 = b.CreateLoad(i64, b.CreateInBoundsGEP(i64, k1_ptr, i64_v));
          llvm::Value* packed = nullptr;
          llvm::Value* fits = nullptr;
          auto* h = pack_and_hash(v0, v1, &packed, &fits);
          auto* init_slot = b.CreateAnd(h, ht_mask);
          if (has_bloom) {
            auto* bloom_chk = mk(".bloom");
            b.CreateCondBr(fits, bloom_chk, write_miss);
            b.SetInsertPoint(bloom_chk);
            auto* w0_idx =
                b.CreateAnd(b.CreateLShr(h, b.getInt64(6)), bloom_mask);
            auto* w1_idx =
                b.CreateAnd(b.CreateLShr(h, b.getInt64(30)), bloom_mask);
            auto* w0 = b.CreateLoad(
                i64, b.CreateInBoundsGEP(i64, bloom_words, w0_idx));
            auto* w1 = b.CreateLoad(
                i64, b.CreateInBoundsGEP(i64, bloom_words, w1_idx));
            auto* b0 =
                b.CreateAnd(b.CreateLShr(w0, b.CreateAnd(h, b.getInt64(63))),
                            b.getInt64(1));
            auto* b1 = b.CreateAnd(
                b.CreateLShr(w1, b.CreateAnd(b.CreateLShr(h, b.getInt64(24)),
                                             b.getInt64(63))),
                b.getInt64(1));
            auto* both = b.CreateICmpNE(b.CreateAnd(b0, b1), b.getInt64(0));
            b.CreateCondBr(both, probe_hdr, write_miss);
          } else {
            b.CreateCondBr(fits, probe_hdr, write_miss);
          }

          llvm::BasicBlock* probe_pred = b.GetInsertBlock();
          b.SetInsertPoint(probe_hdr);
          auto* slot_phi = b.CreatePHI(i64, 2);
          slot_phi->addIncoming(init_slot, probe_pred);
          auto* probes_phi = b.CreatePHI(i64, 2);
          probes_phi->addIncoming(b.getInt64(0), probe_pred);
          // A full walk of the table is the longest useful probe. Without this
          // bound a completely full hash table spins forever on a missing key.
          auto* exhausted = b.CreateICmpUGT(probes_phi, ht_mask);
          auto* check_head = mk(".check_head");
          b.CreateCondBr(exhausted, write_miss, check_head);
          b.SetInsertPoint(check_head);
          auto* head =
              b.CreateLoad(i32, b.CreateInBoundsGEP(i32, ht_heads, slot_phi));
          b.CreateCondBr(b.CreateICmpEQ(head, b.getInt32(UINT32_MAX)),
                         write_miss, probe_key);

          b.SetInsertPoint(probe_key);
          auto* hk =
              b.CreateLoad(i64, b.CreateInBoundsGEP(i64, ht_keys, slot_phi));
          auto* hit_blk = mk(".hit");
          auto* next_slot_blk = mk(".next_slot");
          b.CreateCondBr(b.CreateICmpEQ(hk, packed), hit_blk, next_slot_blk);

          b.SetInsertPoint(hit_blk);
          b.CreateStore(head, b.CreateInBoundsGEP(i32, out_heads, i64_v));
          b.CreateBr(latch);

          b.SetInsertPoint(next_slot_blk);
          auto* next_slot =
              b.CreateAnd(b.CreateAdd(slot_phi, b.getInt64(1)), ht_mask);
          slot_phi->addIncoming(next_slot, next_slot_blk);
          probes_phi->addIncoming(b.CreateAdd(probes_phi, b.getInt64(1)),
                                  next_slot_blk);
          b.CreateBr(probe_hdr);

          b.SetInsertPoint(write_miss);
          b.CreateStore(b.getInt32(UINT32_MAX),
                        b.CreateInBoundsGEP(i32, out_heads, i64_v));
          b.CreateBr(latch);

          b.SetInsertPoint(latch);
          auto* i_next = b.CreateAdd(i_phi, b.getInt32(1));
          i_phi->addIncoming(i_next, latch);
          b.CreateBr(cond_blk);
        };

        build_stage(pf_cond, entry, tl_cond, b.getInt32(0), pf_end, true, "pf");
        build_stage(tl_cond, pf_cond, exit_blk, pf_end, count, false, "tl");

        b.SetInsertPoint(exit_blk);
        b.CreateRetVoid();

        auto jit = OptimizeAndCompileModule(std::move(module), std::move(ctx),
                                            "packed2x32-hash-probe");
        if (!jit) {
          return nullptr;
        }
        auto compiled = jit->Lookup<ProbeFn>(kSymbol);
        if (compiled == nullptr) {
          return nullptr;
        }
        return std::make_shared<CacheEntry>(
            CacheEntry{.jit = std::move(jit), .fn = compiled});
      },
      [](const EntryPtr& p) { return p->jit ? p->jit->ChargedBytes() : 0; });
  if (!entry_ptr) {
    return std::nullopt;
  }
  return JitPacked2x32HashProbe(entry_ptr->fn, std::move(entry_ptr));
#endif
}

TINYLAMB_JIT_CALL_BOUNDARY
void JitPacked2x32HashProbe::Probe(uint32_t count, const int64_t* k0,
                                   const uint8_t* n0, const int64_t* k1,
                                   const uint8_t* n1, int64_t bias0,
                                   int64_t bias1, const uint64_t* bloom_words,
                                   uint64_t bloom_word_mask,
                                   const uint64_t* ht_keys,
                                   const uint32_t* ht_heads, uint64_t ht_mask,
                                   uint32_t* out_heads) const noexcept {
  fn_(count, k0, n0, k1, n1, bias0, bias1, bloom_words, bloom_word_mask,
      ht_keys, ht_heads, ht_mask, out_heads);
}

// ----------------------------------------------------------------------------
// JitPacked2x32RadixDedup
// ----------------------------------------------------------------------------

std::optional<JitPacked2x32RadixDedup::PackKernel>
JitPacked2x32RadixDedup::CompilePack(bool has_null0, bool has_null1,
                                     bool use_sel, uint8_t part_shift) {
#ifndef TINYLAMB_HAS_LLVM
  (void)has_null0;
  (void)has_null1;
  (void)use_sel;
  (void)part_shift;
  return std::nullopt;
#else
  if (part_shift < 40 || part_shift >= 64) {
    return std::nullopt;
  }
  const uint32_t key = (has_null0 ? 1U : 0U) | (has_null1 ? 2U : 0U) |
                       (use_sel ? 4U : 0U) |
                       (static_cast<uint32_t>(part_shift) << 8U);
  struct CacheEntry {
    std::shared_ptr<const jit_detail::CompiledModuleHandle> jit;
    PackFn fn{nullptr};
  };
  using EntryPtr = std::shared_ptr<const CacheEntry>;
  using Cache = jit_detail::SingleflightJitCache<uint32_t, EntryPtr>;
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const cache = new Cache(128, size_t{4} << 20);
  auto entry_ptr = cache->GetOrCompile(
      key,
      [&]() -> EntryPtr {
        InitializeLlvm();
        auto ctx = std::make_unique<llvm::LLVMContext>();
        auto module = std::make_unique<llvm::Module>(
            "tinylamb.packed2x32_dedup_pack", *ctx);
        llvm::IRBuilder<> b(*ctx);
        auto* i8 = b.getInt8Ty();
        auto* i32 = b.getInt32Ty();
        auto* i64 = b.getInt64Ty();
        auto* ptr = b.getPtrTy();
        constexpr std::string_view kSymbol = "tinylamb_packed2x32_dedup_pack";
        auto* fn = llvm::Function::Create(
            llvm::FunctionType::get(
                b.getVoidTy(),
                {i32, ptr, ptr, ptr, ptr, ptr, ptr, ptr, ptr, ptr, ptr}, false),
            llvm::Function::ExternalLinkage, kSymbol, *module);
        for (unsigned ai : {1U, 2U, 3U, 4U, 5U}) {
          fn->addParamAttr(ai, llvm::Attribute::ReadOnly);
        }
        for (unsigned ai : {6U, 7U, 8U, 9U, 10U}) {
          fn->addParamAttr(ai, llvm::Attribute::NoAlias);
        }

        auto* count = fn->getArg(0);
        auto* sel = fn->getArg(1);
        auto* k0_ptr = fn->getArg(2);
        auto* n0_ptr = fn->getArg(3);
        auto* k1_ptr = fn->getArg(4);
        auto* n1_ptr = fn->getArg(5);
        auto* out_packed = fn->getArg(6);
        auto* out_hist = fn->getArg(7);
        auto* out_fb = fn->getArg(8);
        auto* out_packed_cnt = fn->getArg(9);
        auto* out_fb_cnt = fn->getArg(10);

        auto* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
        auto* loop_hdr = llvm::BasicBlock::Create(*ctx, "loop.hdr", fn);
        auto* range_chk = llvm::BasicBlock::Create(*ctx, "range.chk", fn);
        auto* emit_pack = llvm::BasicBlock::Create(*ctx, "emit.pack", fn);
        auto* emit_fb = llvm::BasicBlock::Create(*ctx, "emit.fb", fn);
        auto* loop_latch = llvm::BasicBlock::Create(*ctx, "loop.latch", fn);
        auto* exit_blk = llvm::BasicBlock::Create(*ctx, "exit", fn);

        b.SetInsertPoint(entry);
        b.CreateCondBr(b.CreateICmpEQ(count, b.getInt32(0)), exit_blk,
                       loop_hdr);

        b.SetInsertPoint(loop_hdr);
        auto* idx_phi = b.CreatePHI(i32, 2);
        auto* m_phi = b.CreatePHI(i32, 2);
        auto* fb_phi = b.CreatePHI(i32, 2);
        idx_phi->addIncoming(b.getInt32(0), entry);
        m_phi->addIncoming(b.getInt32(0), entry);
        fb_phi->addIncoming(b.getInt32(0), entry);

        llvm::Value* r32 = idx_phi;
        if (use_sel) {
          r32 = b.CreateLoad(
              i32, b.CreateInBoundsGEP(i32, sel, b.CreateZExt(idx_phi, i64)));
        }
        auto* r64 = b.CreateZExt(r32, i64);
        if (has_null0 || has_null1) {
          llvm::Value* any_null = b.getFalse();
          if (has_null0) {
            auto* nv0 = b.CreateLoad(i8, b.CreateInBoundsGEP(i8, n0_ptr, r64));
            any_null = b.CreateOr(any_null, b.CreateICmpNE(nv0, b.getInt8(0)));
          }
          if (has_null1) {
            auto* nv1 = b.CreateLoad(i8, b.CreateInBoundsGEP(i8, n1_ptr, r64));
            any_null = b.CreateOr(any_null, b.CreateICmpNE(nv1, b.getInt8(0)));
          }
          b.CreateCondBr(any_null, emit_fb, range_chk);
        } else {
          b.CreateBr(range_chk);
        }

        b.SetInsertPoint(range_chk);
        auto* v0 = b.CreateLoad(i64, b.CreateInBoundsGEP(i64, k0_ptr, r64));
        auto* v1 = b.CreateLoad(i64, b.CreateInBoundsGEP(i64, k1_ptr, r64));
        auto* t0 = b.CreateTrunc(v0, i32);
        auto* t1 = b.CreateTrunc(v1, i32);
        auto* fits = b.CreateAnd(b.CreateICmpEQ(b.CreateSExt(t0, i64), v0),
                                 b.CreateICmpEQ(b.CreateSExt(t1, i64), v1));
        b.CreateCondBr(fits, emit_pack, emit_fb);

        b.SetInsertPoint(emit_pack);
        auto* packed =
            b.CreateOr(b.CreateShl(b.CreateZExt(t0, i64), b.getInt64(32)),
                       b.CreateZExt(t1, i64));
        auto* h = EmitSplitMix64Packed(b, packed);
        auto* part = b.CreateLShr(h, b.getInt64(part_shift));
        b.CreateStore(packed, b.CreateInBoundsGEP(i64, out_packed,
                                                  b.CreateZExt(m_phi, i64)));
        auto* hist_ptr = b.CreateInBoundsGEP(i32, out_hist, part);
        b.CreateStore(b.CreateAdd(b.CreateLoad(i32, hist_ptr), b.getInt32(1)),
                      hist_ptr);
        auto* m_inc = b.CreateAdd(m_phi, b.getInt32(1));
        b.CreateBr(loop_latch);

        b.SetInsertPoint(emit_fb);
        b.CreateStore(
            r32, b.CreateInBoundsGEP(i32, out_fb, b.CreateZExt(fb_phi, i64)));
        auto* fb_inc = b.CreateAdd(fb_phi, b.getInt32(1));
        b.CreateBr(loop_latch);

        b.SetInsertPoint(loop_latch);
        auto* m_next = b.CreatePHI(i32, 2);
        m_next->addIncoming(m_inc, emit_pack);
        m_next->addIncoming(m_phi, emit_fb);
        auto* fb_next = b.CreatePHI(i32, 2);
        fb_next->addIncoming(fb_phi, emit_pack);
        fb_next->addIncoming(fb_inc, emit_fb);
        auto* idx_next = b.CreateAdd(idx_phi, b.getInt32(1));
        idx_phi->addIncoming(idx_next, loop_latch);
        m_phi->addIncoming(m_next, loop_latch);
        fb_phi->addIncoming(fb_next, loop_latch);
        b.CreateCondBr(b.CreateICmpULT(idx_next, count), loop_hdr, exit_blk);

        b.SetInsertPoint(exit_blk);
        auto* m_final = b.CreatePHI(i32, 2);
        m_final->addIncoming(b.getInt32(0), entry);
        m_final->addIncoming(m_next, loop_latch);
        auto* fb_final = b.CreatePHI(i32, 2);
        fb_final->addIncoming(b.getInt32(0), entry);
        fb_final->addIncoming(fb_next, loop_latch);
        b.CreateStore(m_final, out_packed_cnt);
        b.CreateStore(fb_final, out_fb_cnt);
        b.CreateRetVoid();

        auto jit = OptimizeAndCompileModule(std::move(module), std::move(ctx),
                                            "packed2x32-dedup-pack");
        if (!jit) {
          return nullptr;
        }
        auto compiled = jit->Lookup<PackFn>(kSymbol);
        if (compiled == nullptr) {
          return nullptr;
        }
        return std::make_shared<CacheEntry>(
            CacheEntry{.jit = std::move(jit), .fn = compiled});
      },
      [](const EntryPtr& p) { return p->jit ? p->jit->ChargedBytes() : 0; });
  if (!entry_ptr) {
    return std::nullopt;
  }
  return PackKernel(entry_ptr->fn, std::move(entry_ptr));
#endif
}

std::optional<JitPacked2x32RadixDedup::ScatterKernel>
JitPacked2x32RadixDedup::CompileScatter(uint8_t part_shift) {
#ifndef TINYLAMB_HAS_LLVM
  (void)part_shift;
  return std::nullopt;
#else
  if (part_shift < 40 || part_shift >= 64) {
    return std::nullopt;
  }
  struct CacheEntry {
    std::shared_ptr<const jit_detail::CompiledModuleHandle> jit;
    ScatterFn fn{nullptr};
  };
  using EntryPtr = std::shared_ptr<const CacheEntry>;
  using Cache = jit_detail::SingleflightJitCache<uint8_t, EntryPtr>;
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const cache = new Cache(32, size_t{2} << 20);
  auto entry_ptr = cache->GetOrCompile(
      part_shift,
      [&]() -> EntryPtr {
        InitializeLlvm();
        auto ctx = std::make_unique<llvm::LLVMContext>();
        auto module = std::make_unique<llvm::Module>(
            "tinylamb.packed2x32_dedup_scatter", *ctx);
        llvm::IRBuilder<> b(*ctx);
        auto* i32 = b.getInt32Ty();
        auto* i64 = b.getInt64Ty();
        auto* ptr = b.getPtrTy();
        constexpr std::string_view kSymbol =
            "tinylamb_packed2x32_dedup_scatter";
        auto* fn = llvm::Function::Create(
            llvm::FunctionType::get(b.getVoidTy(), {i32, ptr, ptr, ptr}, false),
            llvm::Function::ExternalLinkage, kSymbol, *module);
        fn->addParamAttr(1, llvm::Attribute::ReadOnly);
        fn->addParamAttr(2, llvm::Attribute::ReadOnly);
        fn->addParamAttr(3, llvm::Attribute::NoAlias);

        auto* count = fn->getArg(0);
        auto* in_packed = fn->getArg(1);
        auto* dst_ptrs = fn->getArg(2);
        auto* dst_pos = fn->getArg(3);

        auto* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
        auto* body = llvm::BasicBlock::Create(*ctx, "body", fn);
        auto* exit_blk = llvm::BasicBlock::Create(*ctx, "exit", fn);

        b.SetInsertPoint(entry);
        b.CreateCondBr(b.CreateICmpEQ(count, b.getInt32(0)), exit_blk, body);

        b.SetInsertPoint(body);
        auto* i_phi = b.CreatePHI(i32, 2);
        i_phi->addIncoming(b.getInt32(0), entry);
        auto* i64_v = b.CreateZExt(i_phi, i64);
        auto* packed =
            b.CreateLoad(i64, b.CreateInBoundsGEP(i64, in_packed, i64_v));
        auto* p = b.CreateLShr(EmitSplitMix64Packed(b, packed),
                               b.getInt64(part_shift));
        auto* pos_ptr = b.CreateInBoundsGEP(i32, dst_pos, p);
        auto* pos = b.CreateLoad(i32, pos_ptr);
        b.CreateStore(b.CreateAdd(pos, b.getInt32(1)), pos_ptr);
        auto* dst_base =
            b.CreateLoad(ptr, b.CreateInBoundsGEP(ptr, dst_ptrs, p));
        b.CreateStore(
            packed, b.CreateInBoundsGEP(i64, dst_base, b.CreateZExt(pos, i64)));
        auto* i_next = b.CreateAdd(i_phi, b.getInt32(1));
        i_phi->addIncoming(i_next, body);
        b.CreateCondBr(b.CreateICmpULT(i_next, count), body, exit_blk);

        b.SetInsertPoint(exit_blk);
        b.CreateRetVoid();

        auto jit = OptimizeAndCompileModule(std::move(module), std::move(ctx),
                                            "packed2x32-dedup-scatter");
        if (!jit) {
          return nullptr;
        }
        auto compiled = jit->Lookup<ScatterFn>(kSymbol);
        if (compiled == nullptr) {
          return nullptr;
        }
        return std::make_shared<CacheEntry>(
            CacheEntry{.jit = std::move(jit), .fn = compiled});
      },
      [](const EntryPtr& p) { return p->jit ? p->jit->ChargedBytes() : 0; });
  if (!entry_ptr) {
    return std::nullopt;
  }
  return ScatterKernel(entry_ptr->fn, std::move(entry_ptr));
#endif
}

std::optional<JitPacked2x32RadixDedup::DedupKernel>
JitPacked2x32RadixDedup::CompileOpenAddrDedup() {
#ifndef TINYLAMB_HAS_LLVM
  return std::nullopt;
#else
  struct CacheEntry {
    std::shared_ptr<const jit_detail::CompiledModuleHandle> jit;
    DedupFn fn{nullptr};
  };
  using EntryPtr = std::shared_ptr<const CacheEntry>;
  using Cache = jit_detail::SingleflightJitCache<uint8_t, EntryPtr>;
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const cache = new Cache(4, size_t{1} << 20);
  auto entry_ptr = cache->GetOrCompile(
      uint8_t{0},
      []() -> EntryPtr {
        InitializeLlvm();
        auto ctx = std::make_unique<llvm::LLVMContext>();
        auto module = std::make_unique<llvm::Module>(
            "tinylamb.packed2x32_open_addr_dedup", *ctx);
        llvm::IRBuilder<> b(*ctx);
        auto* i32 = b.getInt32Ty();
        auto* i64 = b.getInt64Ty();
        auto* ptr = b.getPtrTy();
        constexpr std::string_view kSymbol =
            "tinylamb_packed2x32_open_addr_dedup";
        auto* fn = llvm::Function::Create(
            llvm::FunctionType::get(
                i32, {i32, ptr, ptr, ptr, i32, i64, i32, ptr, ptr, ptr}, false),
            llvm::Function::ExternalLinkage, kSymbol, *module);
        fn->addParamAttr(1, llvm::Attribute::ReadOnly);
        for (unsigned ai : {2U, 3U, 7U, 8U, 9U}) {
          fn->addParamAttr(ai, llvm::Attribute::NoAlias);
        }

        auto* count = fn->getArg(0);
        auto* in_keys = fn->getArg(1);
        auto* ht_keys = fn->getArg(2);
        auto* ht_gens = fn->getArg(3);
        auto* cur_gen = fn->getArg(4);
        auto* ht_mask = fn->getArg(5);
        auto* max_load = fn->getArg(6);
        auto* n_occ_ptr = fn->getArg(7);
        auto* out_k0 = fn->getArg(8);
        auto* out_k1 = fn->getArg(9);

        llvm::Function* pf_fn =
            IntrinsicDecl(module.get(), llvm::Intrinsic::prefetch, {ptr});

        auto* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
        auto* pf_cond = llvm::BasicBlock::Create(*ctx, "pf.cond", fn);
        auto* tl_cond = llvm::BasicBlock::Create(*ctx, "tl.cond", fn);
        auto* full_exit = llvm::BasicBlock::Create(*ctx, "full.exit", fn);
        auto* done_exit = llvm::BasicBlock::Create(*ctx, "done.exit", fn);

        b.SetInsertPoint(entry);
        auto* init_occ = b.CreateLoad(i32, n_occ_ptr);
        auto* pf_end =
            b.CreateSelect(b.CreateICmpUGT(count, b.getInt32(8)),
                           b.CreateSub(count, b.getInt32(8)), b.getInt32(0));
        b.CreateBr(pf_cond);

        std::vector<std::pair<llvm::Value*, llvm::BasicBlock*>> full_preds;
        std::vector<std::pair<llvm::Value*, llvm::BasicBlock*>> full_occ_preds;

        const auto build_stage = [&](llvm::BasicBlock* cond_blk,
                                     llvm::BasicBlock* prev_blk,
                                     llvm::Value* start_i,
                                     llvm::Value* start_occ,
                                     llvm::BasicBlock* next_stage,
                                     llvm::Value* end_i, bool do_pf,
                                     std::string_view tag) {
          const auto mk = [&](std::string_view s) {
            return llvm::BasicBlock::Create(
                *ctx, std::string(tag) + std::string(s), fn);
          };
          auto* body = mk(".body");
          auto* probe_hdr = mk(".probe.hdr");
          auto* probe_key = mk(".probe.key");
          auto* ins_check = mk(".ins.chk");
          auto* ins_do = mk(".ins.do");
          auto* next_slot = mk(".next.slot");
          auto* latch = mk(".latch");

          b.SetInsertPoint(cond_blk);
          auto* i_phi = b.CreatePHI(i32, 2);
          auto* occ_phi = b.CreatePHI(i32, 2);
          i_phi->addIncoming(start_i, prev_blk);
          occ_phi->addIncoming(start_occ, prev_blk);
          b.CreateCondBr(b.CreateICmpULT(i_phi, end_i), body, next_stage);

          b.SetInsertPoint(body);
          auto* i64_v = b.CreateZExt(i_phi, i64);
          if (do_pf) {
            auto* pf_k = b.CreateLoad(
                i64, b.CreateInBoundsGEP(i64, in_keys,
                                         b.CreateAdd(i64_v, b.getInt64(8))));
            auto* pf_slot = b.CreateAnd(EmitSplitMix64Packed(b, pf_k), ht_mask);
            EmitPrefetchRead(b, pf_fn,
                             b.CreateInBoundsGEP(i32, ht_gens, pf_slot));
            EmitPrefetchRead(b, pf_fn,
                             b.CreateInBoundsGEP(i64, ht_keys, pf_slot));
          }
          auto* k = b.CreateLoad(i64, b.CreateInBoundsGEP(i64, in_keys, i64_v));
          auto* init_slot = b.CreateAnd(EmitSplitMix64Packed(b, k), ht_mask);
          b.CreateBr(probe_hdr);

          b.SetInsertPoint(probe_hdr);
          auto* slot_phi = b.CreatePHI(i64, 2);
          slot_phi->addIncoming(init_slot, body);
          auto* g =
              b.CreateLoad(i32, b.CreateInBoundsGEP(i32, ht_gens, slot_phi));
          b.CreateCondBr(b.CreateICmpNE(g, cur_gen), ins_check, probe_key);

          b.SetInsertPoint(ins_check);
          b.CreateCondBr(b.CreateICmpUGE(occ_phi, max_load), full_exit, ins_do);
          full_preds.emplace_back(i_phi, ins_check);
          full_occ_preds.emplace_back(occ_phi, ins_check);

          b.SetInsertPoint(ins_do);
          b.CreateStore(k, b.CreateInBoundsGEP(i64, ht_keys, slot_phi));
          b.CreateStore(cur_gen, b.CreateInBoundsGEP(i32, ht_gens, slot_phi));
          auto* occ64 = b.CreateZExt(occ_phi, i64);
          auto* k0_val = b.CreateSExt(
              b.CreateTrunc(b.CreateLShr(k, b.getInt64(32)), i32), i64);
          auto* k1_val = b.CreateSExt(b.CreateTrunc(k, i32), i64);
          b.CreateStore(k0_val, b.CreateInBoundsGEP(i64, out_k0, occ64));
          b.CreateStore(k1_val, b.CreateInBoundsGEP(i64, out_k1, occ64));
          auto* occ_inc = b.CreateAdd(occ_phi, b.getInt32(1));
          b.CreateBr(latch);

          b.SetInsertPoint(probe_key);
          auto* hk =
              b.CreateLoad(i64, b.CreateInBoundsGEP(i64, ht_keys, slot_phi));
          b.CreateCondBr(b.CreateICmpEQ(hk, k), latch, next_slot);

          b.SetInsertPoint(next_slot);
          // Lean proof:
          //   lean/TinylambOpt/ResearchProofs/JitFrontiers/BailoutState/
          //     (Goal_CountRows_FullTableHit, Goal_CountRows_BailReason,
          //      Goal_CountRows_RestartRow)
          // At capacity (occ_phi == max_load), probing an existing key must NOT
          // spuriously bail out on a hash collision; stop only if the linear
          // probe wraps all the way back to init_slot (table completely full of
          // cur_gen).
          auto* next_s =
              b.CreateAnd(b.CreateAdd(slot_phi, b.getInt64(1)), ht_mask);
          auto* wrapped = b.CreateICmpEQ(next_s, init_slot);
          full_preds.emplace_back(i_phi, next_slot);
          full_occ_preds.emplace_back(occ_phi, next_slot);
          slot_phi->addIncoming(next_s, next_slot);
          b.CreateCondBr(wrapped, full_exit, probe_hdr);

          b.SetInsertPoint(latch);
          auto* occ_next = b.CreatePHI(i32, 2);
          occ_next->addIncoming(occ_inc, ins_do);
          occ_next->addIncoming(occ_phi, probe_key);
          auto* i_next = b.CreateAdd(i_phi, b.getInt32(1));
          i_phi->addIncoming(i_next, latch);
          occ_phi->addIncoming(occ_next, latch);
          b.CreateBr(cond_blk);

          return std::pair<llvm::Value*, llvm::Value*>{i_phi, occ_phi};
        };

        auto [pf_end_i, pf_end_occ] =
            build_stage(pf_cond, entry, b.getInt32(0), init_occ, tl_cond,
                        pf_end, true, "pf");
        auto [tl_end_i, tl_end_occ] =
            build_stage(tl_cond, pf_cond, pf_end_i, pf_end_occ, done_exit,
                        count, false, "tl");
        (void)tl_end_i;

        b.SetInsertPoint(full_exit);
        auto* ret_full =
            b.CreatePHI(i32, static_cast<unsigned>(full_preds.size()));
        auto* occ_full =
            b.CreatePHI(i32, static_cast<unsigned>(full_occ_preds.size()));
        for (const auto& [v, bb] : full_preds) {
          ret_full->addIncoming(v, bb);
        }
        for (const auto& [v, bb] : full_occ_preds) {
          occ_full->addIncoming(v, bb);
        }
        b.CreateStore(occ_full, n_occ_ptr);
        b.CreateRet(ret_full);

        b.SetInsertPoint(done_exit);
        b.CreateStore(tl_end_occ, n_occ_ptr);
        b.CreateRet(count);

        auto jit = OptimizeAndCompileModule(std::move(module), std::move(ctx),
                                            "packed2x32-open-addr-dedup");
        if (!jit) {
          return nullptr;
        }
        auto compiled = jit->Lookup<DedupFn>(kSymbol);
        if (compiled == nullptr) {
          return nullptr;
        }
        return std::make_shared<CacheEntry>(
            CacheEntry{.jit = std::move(jit), .fn = compiled});
      },
      [](const EntryPtr& p) { return p->jit ? p->jit->ChargedBytes() : 0; });
  if (!entry_ptr) {
    return std::nullopt;
  }
  return DedupKernel(entry_ptr->fn, std::move(entry_ptr));
#endif
}

TINYLAMB_JIT_CALL_BOUNDARY
void JitPacked2x32RadixDedup::PackKernel::Run(
    uint32_t count, const uint32_t* sel, const int64_t* k0, const uint8_t* n0,
    const int64_t* k1, const uint8_t* n1, uint64_t* out_packed,
    uint32_t* out_hist, uint32_t* out_fb_rows, uint32_t* out_packed_count,
    uint32_t* out_fb_count) const noexcept {
  fn_(count, sel, k0, n0, k1, n1, out_packed, out_hist, out_fb_rows,
      out_packed_count, out_fb_count);
}

TINYLAMB_JIT_CALL_BOUNDARY
void JitPacked2x32RadixDedup::ScatterKernel::Run(
    uint32_t count, const uint64_t* in_packed, uint64_t* const* dst_ptrs,
    uint32_t* dst_pos) const noexcept {
  fn_(count, in_packed, dst_ptrs, dst_pos);
}

TINYLAMB_JIT_CALL_BOUNDARY
uint32_t JitPacked2x32RadixDedup::DedupKernel::Run(
    uint32_t count, const uint64_t* in_keys, uint64_t* ht_keys,
    uint32_t* ht_gens, uint32_t cur_gen, uint64_t ht_mask, uint32_t max_load,
    uint32_t* n_occ, int64_t* out_k0, int64_t* out_k1) const noexcept {
  return fn_(count, in_keys, ht_keys, ht_gens, cur_gen, ht_mask, max_load,
             n_occ, out_k0, out_k1);
}

// ----------------------------------------------------------------------------
// JitRadixKeyDoubleAgg
// ----------------------------------------------------------------------------

std::optional<JitRadixKeyDoubleAgg> JitRadixKeyDoubleAgg::Compile(
    bool check_inf) {
#ifndef TINYLAMB_HAS_LLVM
  (void)check_inf;
  return std::nullopt;
#else
  struct CacheEntry {
    std::shared_ptr<const jit_detail::CompiledModuleHandle> jit;
    AggFn fn{nullptr};
  };
  using EntryPtr = std::shared_ptr<const CacheEntry>;
  using Cache = jit_detail::SingleflightJitCache<uint8_t, EntryPtr>;
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const cache = new Cache(4, size_t{2} << 20);
  const uint8_t key = check_inf ? 1U : 0U;
  auto entry_ptr = cache->GetOrCompile(
      key,
      [&]() -> EntryPtr {
        InitializeLlvm();
        auto ctx = std::make_unique<llvm::LLVMContext>();
        auto module = std::make_unique<llvm::Module>(
            "tinylamb.radix_key_double_agg", *ctx);
        llvm::IRBuilder<> b(*ctx);
        auto* i8 = b.getInt8Ty();
        auto* i32 = b.getInt32Ty();
        auto* i64 = b.getInt64Ty();
        auto* f64 = b.getDoubleTy();
        auto* ptr = b.getPtrTy();
        constexpr std::string_view kSymbol = "tinylamb_radix_key_double_agg";
        auto* fn = llvm::Function::Create(
            llvm::FunctionType::get(i32,
                                    {i32, ptr, ptr, ptr, ptr, ptr, ptr, ptr,
                                     ptr, i32, i64, i32, ptr, ptr},
                                    false),
            llvm::Function::ExternalLinkage, kSymbol, *module);
        for (unsigned ai : {1U, 2U, 3U}) {
          fn->addParamAttr(ai, llvm::Attribute::ReadOnly);
        }
        for (unsigned ai : {4U, 5U, 6U, 7U, 8U, 12U, 13U}) {
          fn->addParamAttr(ai, llvm::Attribute::NoAlias);
        }

        auto* count = fn->getArg(0);
        auto* in_keys = fn->getArg(1);
        auto* in_vals = fn->getArg(2);
        auto* in_valids = fn->getArg(3);
        auto* ht_keys = fn->getArg(4);
        auto* ht_sums = fn->getArg(5);
        auto* ht_counts = fn->getArg(6);
        auto* ht_gens = fn->getArg(7);
        auto* ht_inf = fn->getArg(8);
        auto* cur_gen = fn->getArg(9);
        auto* ht_mask = fn->getArg(10);
        auto* max_load = fn->getArg(11);
        auto* occupied = fn->getArg(12);
        auto* n_occ_ptr = fn->getArg(13);

        llvm::Function* pf_fn =
            IntrinsicDecl(module.get(), llvm::Intrinsic::prefetch, {ptr});
        llvm::Function* fabs_fn =
            check_inf
                ? IntrinsicDecl(module.get(), llvm::Intrinsic::fabs, {f64})
                : nullptr;
        llvm::Constant* pos_inf =
            check_inf ? llvm::ConstantFP::getInfinity(f64) : nullptr;
        llvm::MDNode* unlikely_md =
            check_inf ? UnlikelyBranchWeights(*ctx) : nullptr;

        auto* entry = llvm::BasicBlock::Create(*ctx, "entry", fn);
        auto* pf_cond = llvm::BasicBlock::Create(*ctx, "pf.cond", fn);
        auto* tl_cond = llvm::BasicBlock::Create(*ctx, "tl.cond", fn);
        auto* full_exit = llvm::BasicBlock::Create(*ctx, "full.exit", fn);
        auto* done_exit = llvm::BasicBlock::Create(*ctx, "done.exit", fn);

        b.SetInsertPoint(entry);
        auto* init_occ = b.CreateLoad(i32, n_occ_ptr);
        auto* pf_end =
            b.CreateSelect(b.CreateICmpUGT(count, b.getInt32(8)),
                           b.CreateSub(count, b.getInt32(8)), b.getInt32(0));
        b.CreateBr(pf_cond);

        std::vector<std::pair<llvm::Value*, llvm::BasicBlock*>> full_preds;
        std::vector<std::pair<llvm::Value*, llvm::BasicBlock*>> full_occ_preds;

        const auto build_stage = [&](llvm::BasicBlock* cond_blk,
                                     llvm::BasicBlock* prev_blk,
                                     llvm::Value* start_i,
                                     llvm::Value* start_occ,
                                     llvm::BasicBlock* next_stage,
                                     llvm::Value* end_i, bool do_pf,
                                     std::string_view tag) {
          const auto mk = [&](std::string_view s) {
            return llvm::BasicBlock::Create(
                *ctx, std::string(tag) + std::string(s), fn);
          };
          auto* body = mk(".body");
          auto* probe_hdr = mk(".probe.hdr");
          auto* probe_key = mk(".probe.key");
          auto* ins_chk = mk(".ins.chk");
          auto* ins_do = mk(".ins.do");
          auto* next_slot = mk(".next.slot");
          auto* check_valid = mk(".chk.valid");
          auto* do_add = mk(".do.add");
          auto* latch = mk(".latch");

          b.SetInsertPoint(cond_blk);
          auto* i_phi = b.CreatePHI(i32, 2);
          auto* occ_phi = b.CreatePHI(i32, 2);
          i_phi->addIncoming(start_i, prev_blk);
          occ_phi->addIncoming(start_occ, prev_blk);
          b.CreateCondBr(b.CreateICmpULT(i_phi, end_i), body, next_stage);

          b.SetInsertPoint(body);
          auto* i64_v = b.CreateZExt(i_phi, i64);
          if (do_pf) {
            auto* pf_k = b.CreateLoad(
                i64, b.CreateInBoundsGEP(i64, in_keys,
                                         b.CreateAdd(i64_v, b.getInt64(8))));
            auto* pf_slot = b.CreateAnd(EmitSplitMix64Packed(b, pf_k), ht_mask);
            EmitPrefetchWrite(b, pf_fn,
                              b.CreateInBoundsGEP(i32, ht_gens, pf_slot));
            EmitPrefetchWrite(b, pf_fn,
                              b.CreateInBoundsGEP(i64, ht_keys, pf_slot));
            EmitPrefetchWrite(b, pf_fn,
                              b.CreateInBoundsGEP(f64, ht_sums, pf_slot));
          }
          auto* k = b.CreateLoad(i64, b.CreateInBoundsGEP(i64, in_keys, i64_v));
          auto* init_slot = b.CreateAnd(EmitSplitMix64Packed(b, k), ht_mask);
          b.CreateBr(probe_hdr);

          b.SetInsertPoint(probe_hdr);
          auto* slot_phi = b.CreatePHI(i64, 2);
          slot_phi->addIncoming(init_slot, body);
          auto* g =
              b.CreateLoad(i32, b.CreateInBoundsGEP(i32, ht_gens, slot_phi));
          b.CreateCondBr(b.CreateICmpNE(g, cur_gen), ins_chk, probe_key);

          b.SetInsertPoint(ins_chk);
          b.CreateCondBr(b.CreateICmpUGE(occ_phi, max_load), full_exit, ins_do);
          full_preds.emplace_back(i_phi, ins_chk);
          full_occ_preds.emplace_back(occ_phi, ins_chk);

          b.SetInsertPoint(ins_do);
          b.CreateStore(k, b.CreateInBoundsGEP(i64, ht_keys, slot_phi));
          b.CreateStore(llvm::ConstantFP::get(f64, 0.0),
                        b.CreateInBoundsGEP(f64, ht_sums, slot_phi));
          b.CreateStore(b.getInt64(0),
                        b.CreateInBoundsGEP(i64, ht_counts, slot_phi));
          b.CreateStore(cur_gen, b.CreateInBoundsGEP(i32, ht_gens, slot_phi));
          if (check_inf) {
            b.CreateStore(b.getInt8(0),
                          b.CreateInBoundsGEP(i8, ht_inf, slot_phi));
          }
          b.CreateStore(
              b.CreateTrunc(slot_phi, i32),
              b.CreateInBoundsGEP(i32, occupied, b.CreateZExt(occ_phi, i64)));
          auto* occ_inc = b.CreateAdd(occ_phi, b.getInt32(1));
          b.CreateBr(check_valid);

          b.SetInsertPoint(probe_key);
          auto* hk =
              b.CreateLoad(i64, b.CreateInBoundsGEP(i64, ht_keys, slot_phi));
          b.CreateCondBr(b.CreateICmpEQ(hk, k), check_valid, next_slot);

          b.SetInsertPoint(next_slot);
          // Lean proof:
          //   lean/TinylambOpt/ResearchProofs/JitFrontiers/BailoutState_All.lean
          //     (SumValid_FullTableHit, SumValid_BailReason)
          // Guarantee probe termination even if max_load == ht_mask + 1 while
          // still allowing existing-key hits at capacity without spurious
          // resize.
          auto* next_slot_idx =
              b.CreateAnd(b.CreateAdd(slot_phi, b.getInt64(1)), ht_mask);
          auto* wrapped = b.CreateICmpEQ(next_slot_idx, init_slot);
          full_preds.emplace_back(i_phi, next_slot);
          full_occ_preds.emplace_back(occ_phi, next_slot);
          slot_phi->addIncoming(next_slot_idx, next_slot);
          b.CreateCondBr(wrapped, full_exit, probe_hdr);

          b.SetInsertPoint(check_valid);
          auto* occ_cur = b.CreatePHI(i32, 2);
          occ_cur->addIncoming(occ_inc, ins_do);
          occ_cur->addIncoming(occ_phi, probe_key);
          auto* vld =
              b.CreateLoad(i8, b.CreateInBoundsGEP(i8, in_valids, i64_v));
          b.CreateCondBr(b.CreateICmpNE(vld, b.getInt8(0)), do_add, latch);

          b.SetInsertPoint(do_add);
          auto* sum_ptr = b.CreateInBoundsGEP(f64, ht_sums, slot_phi);
          auto* cnt_ptr = b.CreateInBoundsGEP(i64, ht_counts, slot_phi);
          auto* prev = b.CreateLoad(f64, sum_ptr);
          auto* dv =
              b.CreateLoad(f64, b.CreateInBoundsGEP(f64, in_vals, i64_v));
          auto* next_s = b.CreateFAdd(prev, dv);
          if (check_inf) {
            auto* inf_next =
                b.CreateFCmpOEQ(b.CreateCall(fabs_fn, {next_s}), pos_inf);
            auto* fin_prev =
                b.CreateFCmpUNE(b.CreateCall(fabs_fn, {prev}), pos_inf);
            auto* fin_dv =
                b.CreateFCmpUNE(b.CreateCall(fabs_fn, {dv}), pos_inf);
            auto* ovf = b.CreateAnd(inf_next, b.CreateAnd(fin_prev, fin_dv));
            auto* set_inf = mk(".set_inf");
            auto* after_inf = mk(".after_inf");
            auto* br = b.CreateCondBr(ovf, set_inf, after_inf);
            br->setMetadata(llvm::LLVMContext::MD_prof, unlikely_md);
            b.SetInsertPoint(set_inf);
            b.CreateStore(b.getInt8(1),
                          b.CreateInBoundsGEP(i8, ht_inf, slot_phi));
            b.CreateBr(after_inf);
            b.SetInsertPoint(after_inf);
          }
          b.CreateStore(next_s, sum_ptr);
          b.CreateStore(b.CreateAdd(b.CreateLoad(i64, cnt_ptr), b.getInt64(1)),
                        cnt_ptr);
          auto* add_end = b.GetInsertBlock();
          b.CreateBr(latch);

          b.SetInsertPoint(latch);
          (void)add_end;
          auto* i_next = b.CreateAdd(i_phi, b.getInt32(1));
          i_phi->addIncoming(i_next, latch);
          occ_phi->addIncoming(occ_cur, latch);
          b.CreateBr(cond_blk);

          return std::pair<llvm::Value*, llvm::Value*>{i_phi, occ_phi};
        };

        auto [pf_end_i, pf_end_occ] =
            build_stage(pf_cond, entry, b.getInt32(0), init_occ, tl_cond,
                        pf_end, true, "pf");
        auto [tl_end_i, tl_end_occ] =
            build_stage(tl_cond, pf_cond, pf_end_i, pf_end_occ, done_exit,
                        count, false, "tl");
        (void)tl_end_i;

        b.SetInsertPoint(full_exit);
        auto* ret_full =
            b.CreatePHI(i32, static_cast<unsigned>(full_preds.size()));
        auto* occ_full =
            b.CreatePHI(i32, static_cast<unsigned>(full_occ_preds.size()));
        for (const auto& [v, bb] : full_preds) {
          ret_full->addIncoming(v, bb);
        }
        for (const auto& [v, bb] : full_occ_preds) {
          occ_full->addIncoming(v, bb);
        }
        b.CreateStore(occ_full, n_occ_ptr);
        b.CreateRet(ret_full);

        b.SetInsertPoint(done_exit);
        b.CreateStore(tl_end_occ, n_occ_ptr);
        b.CreateRet(count);

        auto jit = OptimizeAndCompileModule(std::move(module), std::move(ctx),
                                            "radix-key-double-agg");
        if (!jit) {
          return nullptr;
        }
        auto compiled = jit->Lookup<AggFn>(kSymbol);
        if (compiled == nullptr) {
          return nullptr;
        }
        return std::make_shared<CacheEntry>(
            CacheEntry{.jit = std::move(jit), .fn = compiled});
      },
      [](const EntryPtr& p) { return p->jit ? p->jit->ChargedBytes() : 0; });
  if (!entry_ptr) {
    return std::nullopt;
  }
  return JitRadixKeyDoubleAgg(entry_ptr->fn, std::move(entry_ptr));
#endif
}

TINYLAMB_JIT_CALL_BOUNDARY
uint32_t JitRadixKeyDoubleAgg::Accumulate(
    uint32_t count, const uint64_t* in_keys, const double* in_vals,
    const uint8_t* in_valids, uint64_t* ht_keys, double* ht_sums,
    uint64_t* ht_counts, uint32_t* ht_gens, uint8_t* ht_inf, uint32_t cur_gen,
    uint64_t ht_mask, uint32_t max_load, uint32_t* occupied,
    uint32_t* n_occ) const noexcept {
  return fn_(count, in_keys, in_vals, in_valids, ht_keys, ht_sums, ht_counts,
             ht_gens, ht_inf, cur_gen, ht_mask, max_load, occupied, n_occ);
}

#undef TINYLAMB_JIT_CALL_BOUNDARY

namespace {

size_t ParseJitRowThresholdEnv(const char* name, size_t fallback) noexcept {
  const char* raw = ::tinylamb::platform::GetEnv(name);
  if (raw == nullptr || raw[0] < '0' || raw[0] > '9') {
    return fallback;
  }
  char* end = nullptr;
  errno = 0;
  const unsigned long long parsed = std::strtoull(raw, &end, 10);
  if (errno != 0 || end == raw || *end != '\0' ||
      !std::in_range<size_t>(parsed)) {
    return fallback;
  }
  return static_cast<size_t>(parsed);
}

}  // namespace

size_t JitDefaultThresholdRows() noexcept {
  constexpr size_t kDefaultThresholdRows = 65'536;
  return ParseJitRowThresholdEnv("TINYLAMB_JIT_THRESHOLD_ROWS",
                                 kDefaultThresholdRows);
}

size_t JitEarlyPromotionRows() noexcept {
  constexpr size_t kDefaultEarlyPromotionRows = 16'384;
  return ParseJitRowThresholdEnv("TINYLAMB_JIT_EARLY_PROMOTION_ROWS",
                                 kDefaultEarlyPromotionRows);
}

}  // namespace tinylamb

#ifdef __clang__
#pragma clang diagnostic pop
#endif
