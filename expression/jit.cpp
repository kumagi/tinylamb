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
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/join_hash.hpp"
#include "common/log_message.hpp"
#include "common/platform/process.hpp"
#include "expression/bytecode.hpp"
#include "expression/jit_runtime.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

#ifdef TINYLAMB_HAS_LLVM
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wcpp"
#include <llvm/IR/Constants.h>
#include <llvm/IR/LegacyPassManager.h>
#include <llvm/IR/Verifier.h>
#include <llvm/Passes/PassBuilder.h>
#include <llvm/Support/Error.h>
#include <llvm/Support/SmallVectorMemoryBuffer.h>
#include <llvm/Support/TargetSelect.h>
#include <llvm/Support/raw_ostream.h>
#include <llvm/Target/TargetMachine.h>
#pragma GCC diagnostic pop
#endif

// Suppress bogus clang-analyzer ArrayBound on LLVM PHINode hung-off-operands.
#ifdef __clang__
#pragma clang diagnostic push
#if __has_warning("-Wanalyzer-security.ArrayBound")
#pragma clang diagnostic ignored "-Wanalyzer-security.ArrayBound"
#endif
#endif

namespace tinylamb {

namespace jit_detail {

struct CachedEnvBool {
  const char* name;
  // Packed atomic state: (observed_gen << 1) | (truthy ? 1 : 0).
  std::atomic<uint64_t> state{0};
  explicit constexpr CachedEnvBool(const char* n) noexcept : name(n) {}

  [[nodiscard]] bool Get() noexcept {
    uint64_t gen = platform::EnvGeneration();
    uint64_t snap = state.load(std::memory_order_acquire);
    for (;;) {
      if ((snap >> 1) == gen) {
        return (snap & 1ULL) != 0ULL;
      }
      const bool truthy = platform::EnvTruthy(name);
      if (const uint64_t post = platform::EnvGeneration(); post != gen) {
        gen = post;
        continue;
      }
      const uint64_t desired = (gen << 1) | (truthy ? 1ULL : 0ULL);
      while ((snap >> 1) < gen) {
        if (state.compare_exchange_weak(snap, desired,
                                        std::memory_order_release,
                                        std::memory_order_acquire)) {
          return truthy;
        }
      }
      if ((snap >> 1) != gen) {
        gen = platform::EnvGeneration();
      }
    }
  }
};

namespace {
#ifdef TINYLAMB_HAS_LLVM
CachedEnvBool g_disable_jit_opt_env{"TINYLAMB_JIT_DISABLE_OPT"};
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
      ReclaimStage::kColumnar, [this](size_t n) { return Reclaim(n); });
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
  size_t freed = 0;
  for (const auto& fn : snapshot) {
    if (target_bytes > 0 && freed >= target_bytes) {
      break;
    }
    freed += fn(target_bytes > 0 ? (target_bytes - freed) : 0);
  }
  return freed;
}

#ifdef TINYLAMB_HAS_LLVM
CompiledModuleHandle::~CompiledModuleHandle() {
  if (charged_to_budget_ && charged_bytes_ > 0) {
    ProcessMemoryBudget::Global().Release(MemoryPoolKind::kColumnar,
                                          charged_bytes_);
  }
  if (tracker_ != nullptr && !IsJitProcessExiting()) {
    SharedOrcJitEngine::Global().RemoveTracker(tracker_);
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
    (void)std::atexit(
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
    llvm::LoopAnalysisManager lam;
    llvm::FunctionAnalysisManager fam;
    llvm::CGSCCAnalysisManager cgam;
    llvm::ModuleAnalysisManager mam;
    llvm::PassBuilder pb(machine->get());
    pb.registerModuleAnalyses(mam);
    pb.registerCGSCCAnalyses(cgam);
    pb.registerFunctionAnalyses(fam);
    pb.registerLoopAnalyses(lam);
    pb.crossRegisterProxies(lam, fam, cgam, mam);
    pb.buildPerModuleDefaultPipeline(llvm::OptimizationLevel::O3)
        .run(*module, mam);
  }
  const uint64_t seq = module_seq_.fetch_add(1, std::memory_order_relaxed);
  std::string dump_prefix;
  if (const char* dir = platform::GetEnv("TINYLAMB_JIT_DUMP_DIR")) {
    std::error_code err;
    std::filesystem::create_directories(dir, err);
    if (!err) {
      const std::string tag(dump_tag.empty() ? "jit" : dump_tag);
      dump_prefix =
          (std::filesystem::path(dir) / (tag + "-" + std::to_string(seq)))
              .string();
      llvm::raw_fd_ostream ir(dump_prefix + ".ll", err);
      if (!err) {
        module->print(ir, nullptr);
      }
    }
  }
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
    std::ofstream(dump_prefix + ".o", std::ios::binary)
        .write(obj_vec.data(), static_cast<std::streamsize>(obj_vec.size()));
  }
  const size_t charge = std::max<size_t>(2048, obj_vec.size() + 1024);
  module.reset();
  context.reset();
  if (!ProcessMemoryBudget::Global().TryReserveWithReclaim(
          MemoryPoolKind::kColumnar, charge)) {
    return nullptr;
  }
  auto obj_buf = std::make_unique<llvm::SmallVectorMemoryBuffer>(
      std::move(obj_vec), "tl_jit_obj_" + std::to_string(seq), false);
  llvm::orc::ResourceTrackerSP rt;
  std::vector<std::pair<std::string, void*>> resolved;
  resolved.reserve(exported.size());
  {
    std::scoped_lock lk(link_mu_);
    rt = jit_->getMainJITDylib().createResourceTracker();
    auto fail = [&](llvm::Error err) {
      llvm::consumeError(std::move(err));
      llvm::consumeError(rt->remove());
      ProcessMemoryBudget::Global().Release(MemoryPoolKind::kColumnar, charge);
      return nullptr;
    };
    if (llvm::Error err = jit_->addObjectFile(rt, std::move(obj_buf))) {
      return fail(std::move(err));
    }
    for (const auto& [orig, mangled] : exported) {
      auto sym = jit_->lookup(mangled);
      if (!sym) {
        return fail(sym.takeError());
      }
      resolved.emplace_back(orig, sym->toPtr<void*>());
    }
  }
  total_compiles_.fetch_add(1, std::memory_order_relaxed);
  return std::make_shared<CompiledModuleHandle>(
      std::move(rt), std::move(resolved), charge, true);
}

void SharedOrcJitEngine::RemoveTracker(
    const llvm::orc::ResourceTrackerSP& tracker) noexcept {
  if (!tracker || !jit_ || IsJitProcessExiting()) {
    return;
  }
  std::scoped_lock lk(link_mu_);
  llvm::consumeError(tracker->remove());
  total_removals_.fetch_add(1, std::memory_order_relaxed);
}
#endif  // TINYLAMB_HAS_LLVM

}  // namespace jit_detail

namespace {
using std::array;
using std::optional;
using std::span;
using std::vector;
using BO = BinaryOperation;
using UO = UnaryOperation;
using Op = BytecodeOp;
using Enc = JitColumnEncoding;
using EncSpec = JitColumnEncodingSpec;
using i128 = platform::Int128;

constexpr int64_t kI64Min = std::numeric_limits<int64_t>::min();
constexpr int64_t kI64Max = std::numeric_limits<int64_t>::max();

inline bool FitsI64(i128 v) noexcept { return v >= kI64Min && v <= kI64Max; }
inline bool IsBitPacked(Enc e) noexcept {
  return e == Enc::kForBitPack || e == Enc::kDictInt64;
}
template <typename T>
inline void SetOpt(T* dst, T v) noexcept {
  if (dst != nullptr) {
    *dst = v;
  }
}
}  // namespace

void UnpackNullBitmapToBytes(std::span<const uint64_t> bitmap, size_t count,
                             uint8_t* out_bytes) noexcept {
  if (count == 0) {
    return;
  }
  static constexpr auto kLut = []() consteval {
    array<array<uint8_t, 8>, 256> lut{};
    for (uint32_t m = 0; m < 256; ++m) {
      for (uint32_t b = 0; b < 8; ++b) {
        lut[m][b] = static_cast<uint8_t>((m >> b) & 1U);
      }
    }
    return lut;
  }();
  const size_t full = count / 64;
  for (size_t w = 0; w < full; ++w) {
    const uint64_t word = w < bitmap.size() ? bitmap[w] : 0ULL;
    uint8_t* dst = out_bytes + (w * 64);
    if (word == 0ULL || word == ~0ULL) {
      std::memset(dst, word == 0ULL ? 0 : 1, 64);
      continue;
    }
    for (size_t k = 0; k < 8; ++k) {
      std::memcpy(dst + (k * 8), kLut[(word >> (k * 8)) & 0xFFULL].data(), 8);
    }
  }
  const size_t base = full * 64;
  if (base < count) {
    const uint64_t word = full < bitmap.size() ? bitmap[full] : 0ULL;
    size_t i = base;
    for (; i + 8 <= count; i += 8) {
      std::memcpy(out_bytes + i, kLut[(word >> (i - base)) & 0xFFULL].data(),
                  8);
    }
    for (; i < count; ++i) {
      out_bytes[i] = static_cast<uint8_t>((word >> (i - base)) & 1ULL);
    }
  }
}

// Lean proof: lean/TinylambOpt/BranchlessJitCodegen.lean
//   (zonemap_prefix_sum_masked_sound)
bool JitInt64Kernels::CanUseUncheckedSum(int64_t running_total,
                                         int64_t min_value, int64_t max_value,
                                         size_t count) noexcept {
  if (min_value > max_value) {
    return false;
  }
  const i128 n = static_cast<i128>(count);
  return CanUseUncheckedSumWithEnvelope(
      running_total, n * (min_value < 0 ? i128{min_value} : 0),
      n * (max_value > 0 ? i128{max_value} : 0));
}

bool JitInt64Kernels::CanUseUncheckedSumWithEnvelope(
    int64_t running_total, platform::Int128 prefix_min,
    platform::Int128 prefix_max) noexcept {
  return prefix_min <= prefix_max &&
         FitsI64(i128{running_total} + prefix_min) &&
         FitsI64(i128{running_total} + prefix_max);
}

bool JitInt64Kernels::CanUseUncheckedSumForInitialRange(int64_t init_lo,
                                                        int64_t init_hi,
                                                        int64_t min_value,
                                                        int64_t max_value,
                                                        size_t count) noexcept {
  return init_lo <= init_hi &&
         CanUseUncheckedSum(init_lo, min_value, max_value, count) &&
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
  const auto [lo, hi] =
      std::minmax({i128{min_value} * multiplier, i128{max_value} * multiplier});
  return FitsI64(lo) && FitsI64(hi) && FitsI64(lo + addend) &&
         FitsI64(hi + addend) &&
         CanUseUncheckedSum(initial, static_cast<int64_t>(lo + addend),
                            static_cast<int64_t>(hi + addend), count);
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
using jit_detail::IrUnit;
using BB = llvm::BasicBlock;
using LFn = llvm::Function;
using Phi = llvm::PHINode;
using Ty = llvm::Type;
using Val = llvm::Value;
using KernelImplPtr = std::shared_ptr<JitInt64Kernels::Impl>;
using Int64KernelCache =
    jit_detail::SingleflightJitCache<uint32_t, KernelImplPtr>;

Int64KernelCache& Int64KernelsCache() {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const cache = new Int64KernelCache(64, size_t{4} << 20);
  return *cache;
}
constexpr uint32_t KKey(uint8_t kind, uint8_t op = 0,
                        uint8_t flag = 0) noexcept {
  return (uint32_t{kind} << 16U) | (uint32_t{op} << 8U) | flag;
}
using Clock = std::chrono::steady_clock;
inline double ElapsedMs(Clock::time_point t0) noexcept {
  return std::chrono::duration<double, std::milli>(Clock::now() - t0).count();
}
void InitializeLlvm() { (void)jit_detail::SharedOrcJitEngine::Global(); }

optional<llvm::CmpInst::Predicate> CmpPred(BO op) noexcept {
  using P = llvm::CmpInst;
  switch (op) {
    case BO::kEquals:
      return P::ICMP_EQ;
    case BO::kNotEquals:
      return P::ICMP_NE;
    case BO::kLessThan:
      return P::ICMP_SLT;
    case BO::kLessThanEquals:
      return P::ICMP_SLE;
    case BO::kGreaterThan:
      return P::ICMP_SGT;
    case BO::kGreaterThanEquals:
      return P::ICMP_SGE;
    default:
      return std::nullopt;
  }
}

std::pair<Val*, Val*> EmitOvf(IrUnit& u, LFn* fn, Val* a, Val* b) {
  auto* p = u.b.CreateCall(fn, {a, b});
  return {u.b.CreateExtractValue(p, 0), u.b.CreateExtractValue(p, 1)};
}

template <typename FnPtr, typename BuildFn>
KernelImplPtr CompileInt64Kernel(uint32_t key, const char* mod_name,
                                 const char* sym,
                                 FnPtr JitInt64Kernels::Impl::* slot,
                                 BuildFn&& build_fn) {
  return Int64KernelsCache().GetOrCompile(
      key,
      [&]() -> KernelImplPtr {
        InitializeLlvm();
        const auto t0 = Clock::now();
        IrUnit u(mod_name);
        build_fn(u);
        auto jit = u.Compile(sym);
        auto fn = jit ? jit->Lookup<FnPtr>(sym) : nullptr;
        if (fn == nullptr) {
          return nullptr;
        }
        auto impl = std::make_shared<JitInt64Kernels::Impl>();
        impl->jit = std::move(jit);
        impl.get()->*slot = fn;
        impl->compile_ms = ElapsedMs(t0);
        return impl;
      },
      [](const KernelImplPtr& p) {
        return p->jit ? p->jit->ChargedBytes() : 0;
      });
}

KernelImplPtr CompileProjectionImpl(bool checked) {
  const char* sym = checked ? "tinylamb_project_checked" : "tinylamb_project";
  auto build = [checked, sym](IrUnit& u) {
    vector<Ty*> pt{u.ptr, u.ptr, u.i64, u.i64, u.i64};
    vector<unsigned> na{0, 1};
    if (checked) {
      pt.insert(pt.end(), {u.ptr, u.ptr});
      na = {0, 1, 5, 6};
    }
    auto* fn = u.CreateFn(u.void_ty, pt, sym, LFn::ExternalLinkage, na);
    u.Entry(fn);
    Val *in = fn->getArg(0), *out = fn->getArg(1), *cnt = fn->getArg(2),
        *mul = fn->getArg(3), *add = fn->getArg(4);
    LFn *smul = checked
                    ? u.Intrinsic(llvm::Intrinsic::smul_with_overflow, {u.i64})
                    : nullptr,
        *sadd = checked
                    ? u.Intrinsic(llvm::Intrinsic::sadd_with_overflow, {u.i64})
                    : nullptr;
    const vector<Val*> inits =
        checked ? vector<Val*>{u.b.getFalse(), u.b.getFalse()} : vector<Val*>{};
    auto res =
        u.ForLoop(fn, u.I64(0), cnt, u.I64(1), inits, nullptr, "p",
                  [&](Val* i, const auto& acc) -> vector<Val*> {
                    Val* v = u.LoadAt(u.i64, in, i);
                    if (!checked) {
                      u.StoreAt(u.i64, u.Add(u.Mul(v, mul), add), out, i);
                      return {};
                    }
                    auto [mv, mo] = EmitOvf(u, smul, v, mul);
                    auto [av, ao] = EmitOvf(u, sadd, mv, add);
                    u.StoreAt(u.i64, av, out, i);
                    return {u.Or(acc[0], mo), u.Or(acc[1], ao)};
                  });
    if (checked) {
      u.Store(u.b.CreateZExt(res[0], u.i8), fn->getArg(5));
      u.Store(u.b.CreateZExt(res[1], u.i8), fn->getArg(6));
    }
    u.b.CreateRetVoid();
  };
  return checked
             ? CompileInt64Kernel(KKey(6), sym, sym,
                                  &JitInt64Kernels::Impl::projection_checked,
                                  build)
             : CompileInt64Kernel(KKey(1), sym, sym,
                                  &JitInt64Kernels::Impl::projection, build);
}

KernelImplPtr CompileSumImpl(bool masked, bool checked) {
  const uint8_t kind = checked ? 7 : (masked ? 3 : 2);
  const char* sym = checked ? "tinylamb_sum_checked"
                            : (masked ? "tinylamb_masked_sum" : "tinylamb_sum");
  auto build = [masked, checked, sym](IrUnit& u) {
    vector<Ty*> pt{u.ptr};
    vector<unsigned> na{0};
    if (masked) {
      pt.push_back(u.ptr);
      na.push_back(1);
    }
    pt.push_back(u.i64);
    if (checked) {
      na.push_back(static_cast<unsigned>(pt.size()));
      pt.push_back(u.ptr);
    }
    auto* fn = u.CreateFn(u.i64, pt, sym, LFn::ExternalLinkage, na);
    u.Entry(fn);
    Val *in = fn->getArg(0), *nulls = masked ? fn->getArg(1) : nullptr,
        *cnt = fn->getArg(masked ? 2 : 1);
    LFn* sadd = checked
                    ? u.Intrinsic(llvm::Intrinsic::sadd_with_overflow, {u.i64})
                    : nullptr;
    const vector<Val*> inits = checked ? vector<Val*>{u.I64(0), u.b.getFalse()}
                                       : vector<Val*>{u.I64(0)};
    auto res =
        u.ForLoop(fn, u.I64(0), cnt, u.I64(1), inits, nullptr, "s",
                  [&](Val* i, const auto& acc) -> vector<Val*> {
                    Val* v = u.LoadAt(u.i64, in, i);
                    if (masked) {
                      v = u.Sel(u.Ne(u.LoadAt(u.i8, nulls, i), u.b.getInt8(0)),
                                u.I64(0), v);
                    }
                    if (!checked) {
                      return {u.Add(acc[0], v)};
                    }
                    auto [sv, so] = EmitOvf(u, sadd, acc[0], v);
                    return {sv, u.Or(acc[1], so)};
                  });
    if (checked) {
      u.Store(u.b.CreateZExt(res[1], u.i8), fn->getArg(masked ? 3 : 2));
    }
    u.b.CreateRet(res[0]);
  };
  if (checked) {
    return CompileInt64Kernel(KKey(kind), sym, sym,
                              &JitInt64Kernels::Impl::sum_checked, build);
  }
  return masked ? CompileInt64Kernel(KKey(kind), sym, sym,
                                     &JitInt64Kernels::Impl::masked_sum, build)
                : CompileInt64Kernel(KKey(kind), sym, sym,
                                     &JitInt64Kernels::Impl::sum, build);
}

void BuildFilterHashProbe(IrUnit& u, llvm::CmpInst::Predicate pred) {
  auto* fn = u.CreateFn(
      u.i64,
      {u.ptr, u.ptr, u.i64, u.i64, u.ptr, u.ptr, u.i64, u.ptr, u.ptr, u.ptr},
      "tinylamb_filter_hash_probe");
  Val *flt = fn->getArg(0), *keys = fn->getArg(1), *cnt = fn->getArg(2),
      *cst = fn->getArg(3), *heads = fn->getArg(4), *skeys = fn->getArg(5),
      *mask = fn->getArg(6), *cur = fn->getArg(7), *orow = fn->getArg(8),
      *acc = fn->getArg(9);
  Val *z = u.I64(0), *one = u.I64(1), *w8 = u.I64(8),
      *empty = u.I64(UINT64_MAX);
  auto *entry = u.Entry(fn), *loop = u.BB(fn, "ml"), *refill = u.BB(fn, "rf"),
       *tw = u.BB(fn, "tw"), *cv = u.BB(fn, "cv"), *ct = u.BB(fn, "ct"),
       *hk = u.BB(fn, "hk"), *sl = u.BB(fn, "sl"), *tk = u.BB(fn, "tk"),
       *coll = u.BB(fn, "co"), *done = u.BB(fn, "dn");

  Val* packed = u.Load(u.i64, cur);
  Val *init_end = u.LShr(packed, w8), *init_pend = u.And(packed, u.I64(255));
  u.b.CreateBr(loop);

  u.b.SetInsertPoint(loop);
  auto *bend = u.b.CreatePHI(u.i64, 4), *pend = u.b.CreatePHI(u.i64, 4),
       *kept = u.b.CreatePHI(u.i64, 4);
  auto add_inc = [&](Val* e, Val* p, Val* k, BB* from) {
    bend->addIncoming(e, from);
    pend->addIncoming(p, from);
    kept->addIncoming(k, from);
  };
  add_inc(init_end, init_pend, z, entry);
  u.b.CreateCondBr(u.Ne(pend, z), hk, refill);

  u.b.SetInsertPoint(refill);
  u.b.CreateCondBr(u.Ult(bend, cnt), tw, done);
  u.b.SetInsertPoint(tw);
  u.b.CreateCondBr(u.b.CreateICmpUGE(u.Sub(cnt, bend), w8), cv, ct);

  u.b.SetInsertPoint(cv);
  Val* pv = u.b.CreateICmp(pred,
                           u.Load(llvm::FixedVectorType::get(u.i64, 8),
                                  u.b.CreateGEP(u.i64, flt, bend), 8),
                           u.b.CreateVectorSplat(8, cst));
  add_inc(u.Add(bend, w8), u.Z64(u.b.CreateBitCast(pv, u.i8)), kept, cv);
  u.b.CreateBr(loop);

  u.b.SetInsertPoint(ct);
  Val* ps = u.b.CreateICmp(pred, u.LoadAt(u.i64, flt, bend), cst);
  add_inc(u.Add(bend, one), u.Sel(ps, u.I64(128), z), kept, ct);
  u.b.CreateBr(loop);

  u.b.SetInsertPoint(hk);
  Val *row = u.Sub(bend, u.Sub(w8, u.Cttz(pend))),
      *rem = u.And(pend, u.Sub(pend, one)), *nkept = u.Add(kept, one),
      *key = u.LoadAt(u.i64, keys, row);
  Val* h = u.Mul(key, u.I64(kJoinHashMultiplier1));
  h = u.b.CreateXor(h, u.LShr(h, u.I64(kJoinHashShift1)));
  h = u.Mul(h, u.I64(kJoinHashMultiplier2));
  h = u.b.CreateXor(h, u.LShr(h, u.I64(kJoinHashShift2)));
  Val* init_slot = u.And(h, mask);
  u.b.CreateBr(sl);

  u.b.SetInsertPoint(sl);
  auto* slot = u.b.CreatePHI(u.i64, 2);
  slot->addIncoming(init_slot, hk);
  Val* head = u.LoadAt(u.i64, heads, slot);
  add_inc(bend, rem, nkept, sl);
  u.b.CreateCondBr(u.Eq(head, empty), loop, tk);

  u.b.SetInsertPoint(tk);
  u.b.CreateCondBr(u.Eq(u.LoadAt(u.i64, skeys, slot), key), done, coll);
  u.b.SetInsertPoint(coll);
  slot->addIncoming(u.And(u.Add(slot, one), mask), coll);
  u.b.CreateBr(sl);

  u.b.SetInsertPoint(done);
  Val *d_rem = u.Phi2(u.i64, z, refill, rem, tk),
      *d_row = u.Phi2(u.i64, cnt, refill, row, tk),
      *d_kept = u.Phi2(u.i64, kept, refill, nkept, tk),
      *d_head = u.Phi2(u.i64, empty, refill, head, tk);
  u.Store(u.Or(u.Shl(bend, w8), d_rem), cur);
  u.Store(d_row, orow);
  u.Store(d_kept, acc);
  u.b.CreateRet(d_head);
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

#ifndef TINYLAMB_HAS_LLVM
std::optional<JitInt64Kernels> JitInt64Kernels::CompileFilter(BinaryOperation) {
  return std::nullopt;
}
std::optional<JitInt64Kernels> JitInt64Kernels::CompileProjection() {
  return std::nullopt;
}
std::optional<JitInt64Kernels> JitInt64Kernels::CompileSum() {
  return std::nullopt;
}
std::optional<JitInt64Kernels> JitInt64Kernels::CompileMaskedSum() {
  return std::nullopt;
}
std::optional<JitInt64Kernels> JitInt64Kernels::CompileFilterProjectSum(
    BinaryOperation, bool) {
  return std::nullopt;
}
std::optional<JitInt64Kernels> JitInt64Kernels::CompileFilterHashProbe(
    BinaryOperation) {
  return std::nullopt;
}
std::optional<JitInt64Kernels> JitInt64Kernels::CompileProjectionChecked() {
  return std::nullopt;
}
std::optional<JitInt64Kernels> JitInt64Kernels::CompileSumChecked() {
  return std::nullopt;
}
#else
std::optional<JitInt64Kernels> JitInt64Kernels::CompileFilter(
    BinaryOperation op) {
  const auto pred = CmpPred(op);
  if (!pred) {
    return std::nullopt;
  }
  auto p = CompileInt64Kernel(
      KKey(0, static_cast<uint8_t>(op)), "tinylamb_filter", "tinylamb_filter",
      &Impl::filter, [pr = *pred](IrUnit& u) {
        auto* fn = u.CreateFn(u.void_ty, {u.ptr, u.ptr, u.i64, u.i64},
                              "tinylamb_filter", LFn::ExternalLinkage, {0, 1});
        u.Entry(fn);
        (void)u.ForLoop(
            fn, u.I64(0), fn->getArg(2), u.I64(1), {}, nullptr, "f",
            [&](Val* i, const auto&) -> vector<Val*> {
              Val* c = u.b.CreateICmp(pr, u.LoadAt(u.i64, fn->getArg(0), i),
                                      fn->getArg(3));
              u.StoreAt(u.i8, u.b.CreateZExt(c, u.i8), fn->getArg(1), i);
              return {};
            });
        u.b.CreateRetVoid();
      });
  return p ? std::optional(JitInt64Kernels(std::move(p))) : std::nullopt;
}
std::optional<JitInt64Kernels> JitInt64Kernels::CompileProjection() {
  auto p = CompileProjectionImpl(false);
  return p ? std::optional(JitInt64Kernels(std::move(p))) : std::nullopt;
}
std::optional<JitInt64Kernels> JitInt64Kernels::CompileSum() {
  auto p = CompileSumImpl(false, false);
  return p ? std::optional(JitInt64Kernels(std::move(p))) : std::nullopt;
}
// Lean proof: lean/TinylambOpt/BranchlessJitCodegen.lean
//   (zonemap_prefix_sum_masked_sound)
std::optional<JitInt64Kernels> JitInt64Kernels::CompileMaskedSum() {
  auto p = CompileSumImpl(true, false);
  return p ? std::optional(JitInt64Kernels(std::move(p))) : std::nullopt;
}
std::optional<JitInt64Kernels> JitInt64Kernels::CompileProjectionChecked() {
  auto p = CompileProjectionImpl(true);
  return p ? std::optional(JitInt64Kernels(std::move(p))) : std::nullopt;
}
std::optional<JitInt64Kernels> JitInt64Kernels::CompileSumChecked() {
  auto p = CompileSumImpl(false, true);
  return p ? std::optional(JitInt64Kernels(std::move(p))) : std::nullopt;
}

// Lean proof: lean/TinylambOpt/FusedAggregateJit.lean
// (fused_matches_materialized, guarded_fused_sum)
std::optional<JitInt64Kernels> JitInt64Kernels::CompileFilterProjectSum(
    BinaryOperation op, bool skip_rejected_loads) {
  const auto pred = CmpPred(op);
  if (!pred) {
    return std::nullopt;
  }
  auto p = CompileInt64Kernel(
      KKey(4, static_cast<uint8_t>(op), skip_rejected_loads ? 1 : 0),
      skip_rejected_loads ? "fused_sum_conditional_load" : "fused_sum_masked",
      "tinylamb_filter_project_sum", &Impl::filter_project_sum,
      [pr = *pred, skip_rejected_loads](IrUnit& u) {
        auto* fn = u.CreateFn(
            u.i64, {u.ptr, u.ptr, u.i64, u.i64, u.i64, u.i64, u.i64, u.ptr},
            "tinylamb_filter_project_sum", LFn::ExternalLinkage, {7});
        u.Entry(fn);
        Val* z = u.I64(0);
        auto res = u.ForLoop(
            fn, z, fn->getArg(2), u.I64(1), {fn->getArg(6), z}, nullptr, "fps",
            [&](Val* i, const auto& acc) -> vector<Val*> {
              Val* pass = u.b.CreateICmp(pr, u.LoadAt(u.i64, fn->getArg(0), i),
                                         fn->getArg(3));
              auto proj = [&] {
                return u.Add(
                    u.Mul(u.LoadAt(u.i64, fn->getArg(1), i), fn->getArg(4)),
                    fn->getArg(5));
              };
              Val* c = skip_rejected_loads
                           ? u.IfElse(pass, "acc", proj, [&] { return z; })
                           : u.Sel(pass, proj(), z);
              return {u.Add(acc[0], c), u.Add(acc[1], u.Z64(pass))};
            });
        u.Store(res[1], fn->getArg(7));
        u.b.CreateRet(res[0]);
      });
  return p ? std::optional(JitInt64Kernels(std::move(p))) : std::nullopt;
}

// Lean model: TinylambOpt.FilterHashProbe.
std::optional<JitInt64Kernels> JitInt64Kernels::CompileFilterHashProbe(
    BinaryOperation op) {
  const auto pred = CmpPred(op);
  if (sizeof(size_t) != sizeof(uint64_t) ||
      std::endian::native != std::endian::little || !pred) {
    return std::nullopt;
  }
  auto p = CompileInt64Kernel(
      KKey(5, static_cast<uint8_t>(op)), "filter_hash_probe",
      "tinylamb_filter_hash_probe", &Impl::filter_hash_probe,
      [pr = *pred](IrUnit& u) { BuildFilterHashProbe(u, pr); });
  return p ? std::optional(JitInt64Kernels(std::move(p))) : std::nullopt;
}
#endif  // TINYLAMB_HAS_LLVM

// ORC machine code lacks Clang UBSan's function-type header before entry.
#ifdef __clang__
#define TINYLAMB_JIT_CALL_BOUNDARY __attribute__((no_sanitize("function")))
#else
#define TINYLAMB_JIT_CALL_BOUNDARY
#endif

namespace {
template <typename Fn, typename... Args>
TINYLAMB_JIT_CALL_BOUNDARY decltype(auto) CallJit(Fn fn, Args&&... args) {
  return fn(std::forward<Args>(args)...);
}
}  // namespace

TINYLAMB_JIT_CALL_BOUNDARY
void JitInt64Kernels::Filter(const int64_t* input, uint8_t* output,
                             size_t count, int64_t constant) const {
  CHECK_MSG(impl_ && impl_->filter, "not a filter kernel");
  impl_->filter(input, output, static_cast<uint64_t>(count), constant);
}
TINYLAMB_JIT_CALL_BOUNDARY
void JitInt64Kernels::Project(const int64_t* input, int64_t* output,
                              size_t count, int64_t multiplier,
                              int64_t addend) const {
  CHECK_MSG(impl_ && impl_->projection, "not a projection kernel");
  impl_->projection(input, output, static_cast<uint64_t>(count), multiplier,
                    addend);
}
TINYLAMB_JIT_CALL_BOUNDARY
int64_t JitInt64Kernels::Sum(const int64_t* input, size_t count) const {
  CHECK_MSG(impl_ && impl_->sum, "not a sum kernel");
  return impl_->sum(input, static_cast<uint64_t>(count));
}
TINYLAMB_JIT_CALL_BOUNDARY
int64_t JitInt64Kernels::MaskedSum(const int64_t* input, const uint8_t* nulls,
                                   size_t count) const {
  CHECK_MSG(impl_ && impl_->masked_sum, "not a masked sum kernel");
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
  CHECK_MSG(impl_ && impl_->projection_checked,
            "not a checked projection kernel");
  uint8_t mo = 0, ao = 0;
  impl_->projection_checked(input, output, static_cast<uint64_t>(count),
                            multiplier, addend, &mo, &ao);
  SetOpt(multiply_overflowed, mo != 0);
  SetOpt(add_overflowed, ao != 0);
}
TINYLAMB_JIT_CALL_BOUNDARY
int64_t JitInt64Kernels::SumChecked(const int64_t* input, size_t count,
                                    bool* overflowed) const {
  CHECK_MSG(impl_ && impl_->sum_checked, "not a checked sum kernel");
  uint8_t of = 0;
  const int64_t total =
      impl_->sum_checked(input, static_cast<uint64_t>(count), &of);
  SetOpt(overflowed, of != 0);
  return total;
}
double JitInt64Kernels::CompileMilliseconds() const {
  return impl_ ? impl_->compile_ms : 0.0;
}

// Proof-backed General Branchless Bytecode JIT (`JitBranchlessProgram`).
namespace {

constexpr size_t kMaxJitReferencedColumns = 32;
constexpr size_t kZeroNullSliceRows = 4096;
alignas(64) constexpr array<uint8_t, kZeroNullSliceRows> kZeroNullSlice{};
constexpr int64_t kDummyDictZero = 0;
alignas(64) std::atomic<size_t> g_fast_compose_stencil_hits{0};
alignas(64) std::atomic<size_t> g_fast_compose_stencil_misses{0};

struct ValidatedProgram {
  static constexpr size_t kUnreached = std::numeric_limits<size_t>::max();
  vector<BytecodeInstruction> instructions;
  vector<Value> constants;
  vector<Int64RangeSpec> int64_ranges;
  vector<ReciprocalDivModSpec> reciprocals;
  vector<uint16_t> referenced_columns, inst_dense_col;
  vector<EncSpec> column_encodings;
  vector<size_t> depths;
  bool has_fallible_ops{false}, use_const_pool{false};
  vector<uint32_t> inst_const_slot;
  vector<int64_t> bound_consts;
  std::string cache_key;
};

bool ResolveColumnEncodings(span<const uint16_t> refs,
                            span<const EncSpec> schema_encs,
                            vector<EncSpec>* out) {
  out->reserve(refs.size());
  for (uint16_t col : refs) {
    EncSpec s = schema_encs.empty() ? EncSpec{} : schema_encs[col];
    if (s.encoding == Enc::kFlat || s.encoding == Enc::kConstant) {
      s.bit_width = 64;
    } else if (!IsBitPacked(s.encoding) || s.bit_width > 64) {
      return false;
    }
    out->push_back(s);
  }
  return true;
}

void AppendColumnEncodingsKey(size_t col_count, span<const EncSpec> encs,
                              std::string* key) {
  key->append("cols=" + std::to_string(col_count) + ";enc=");
  for (size_t i = 0; i < encs.size(); ++i) {
    if (i > 0) {
      key->push_back(',');
    }
    key->append(std::to_string(static_cast<uint32_t>(encs[i].encoding)) + ":" +
                std::to_string(encs[i].bit_width) + ":" +
                (encs[i].has_nulls ? '1' : '0'));
  }
}

void AppendProgramInstructionsKey(const ValidatedProgram& prog,
                                  span<const uint16_t> col_map,
                                  ValidatedProgram* bind, std::string* key) {
  using std::to_string;
  auto add_slot = [&](size_t pc, std::initializer_list<int64_t> vals) {
    const auto slot = static_cast<uint32_t>(bind->bound_consts.size());
    bind->inst_const_slot[pc] = slot;
    bind->bound_consts.insert(bind->bound_consts.end(), vals);
    key->append("P" + to_string(slot));
  };
  for (size_t pc = 0; pc < prog.instructions.size(); ++pc) {
    if (prog.depths[pc] == ValidatedProgram::kUnreached) {
      continue;
    }
    const auto& in = prog.instructions[pc];
    key->append(to_string(pc) + "@" +
                to_string(static_cast<uint32_t>(in.opcode)) + ":");
    switch (in.opcode) {
      case Op::kLoadColumn:
        key->append(to_string(col_map.empty()
                                  ? prog.inst_dense_col[pc]
                                  : col_map[prog.inst_dense_col[pc]]));
        break;
      case Op::kLoadConstant: {
        const Value& c = prog.constants[in.operand];
        if (c.IsNull()) {
          key->push_back('N');
        } else if (bind != nullptr) {
          add_slot(pc, {c.value.int_value});
        } else {
          key->append("I" + to_string(c.value.int_value));
        }
        break;
      }
      case Op::kInt64InRange: {
        const auto& r = prog.int64_ranges[in.operand];
        key->push_back('R');
        if (bind != nullptr) {
          add_slot(pc,
                   {r.lo, static_cast<int64_t>(static_cast<uint64_t>(r.hi) -
                                               static_cast<uint64_t>(r.lo))});
        } else {
          key->append(to_string(r.lo) + "," + to_string(r.hi));
        }
        break;
      }
      case Op::kDivInt64Const:
      case Op::kModInt64Const: {
        const auto& r = prog.reciprocals[in.operand];
        key->push_back(in.opcode == Op::kDivInt64Const ? 'D' : 'M');
        if (bind != nullptr) {
          add_slot(pc, {static_cast<int64_t>(r.recip),
                        static_cast<int64_t>(r.abs_d), r.divisor < 0 ? 1 : 0});
        } else {
          key->append(to_string(r.divisor));
        }
        break;
      }
      case Op::kBinaryInt64:
        key->append(to_string(static_cast<uint32_t>(in.binary)));
        break;
      case Op::kUnaryInt64:
        key->append(to_string(static_cast<uint32_t>(in.unary)));
        break;
      case Op::kJump:
      case Op::kJumpIfNotNull:
        key->append(to_string(in.jump_target));
        break;
      case Op::kJumpIfFalse:
      case Op::kJumpIfTrue:
        key->append(to_string(in.jump_target) + "," + to_string(in.operand));
        break;
      case Op::kPop:
      case Op::kDup:
        key->append(to_string(in.operand));
        break;
      default:
        break;
    }
    key->push_back(';');
  }
}

bool IsSupportedBranchlessBinary(BO op) noexcept {
  static constexpr array<BO, 15> kOk = {BO::kAdd,
                                        BO::kSubtract,
                                        BO::kMultiply,
                                        BO::kModulo,
                                        BO::kEquals,
                                        BO::kNotEquals,
                                        BO::kLessThan,
                                        BO::kLessThanEquals,
                                        BO::kGreaterThan,
                                        BO::kGreaterThanEquals,
                                        BO::kIsDistinctFrom,
                                        BO::kIsNotDistinctFrom,
                                        BO::kAnd,
                                        BO::kOr,
                                        BO::kXor};
  return std::ranges::find(kOk, op) != kOk.end();
}

bool IsSupportedBranchlessUnary(UO op) noexcept {
  static constexpr array<UO, 9> kOk = {
      UO::kMinus,      UO::kIsNull,    UO::kIsNotNull,
      UO::kIsTrue,     UO::kIsNotTrue, UO::kIsFalse,
      UO::kIsNotFalse, UO::kNot,       UO::kBitwiseNot};
  return std::ranges::find(kOk, op) != kOk.end();
}

// Static Bytecode DAG & Stack-Depth Verifier (`ValidStackDepths`,
// `stepInst_forward` in `lean/TinylambOpt/BranchlessJitCodegen.lean`).
[[maybe_unused]] optional<ValidatedProgram> ValidateForBranchlessJit(
    const BytecodeProgram& program, const Schema& schema,
    span<const EncSpec> schema_encs) {
  if (program.ResultType() != ValueType::kInt64 ||
      program.Instructions().empty() ||
      (!schema_encs.empty() && schema_encs.size() != schema.ColumnCount())) {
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
    const auto& in = out.instructions[pc];
    switch (in.opcode) {
      case Op::kLoadColumn: {
        if (in.operand >= schema.ColumnCount()) {
          return std::nullopt;
        }
        const Column& col = schema.GetColumn(in.operand);
        if (col.Type() != ValueType::kInt64 || col.IsUnsigned()) {
          return std::nullopt;
        }
        auto [it, ins] = col_to_dense.try_emplace(
            in.operand, static_cast<uint16_t>(out.referenced_columns.size()));
        if (ins) {
          if (out.referenced_columns.size() >= kMaxJitReferencedColumns) {
            return std::nullopt;
          }
          out.referenced_columns.push_back(in.operand);
        }
        out.inst_dense_col[pc] = it->second;
        break;
      }
      case Op::kLoadConstant: {
        if (in.operand >= out.constants.size()) {
          return std::nullopt;
        }
        const Value& c = out.constants[in.operand];
        if (!c.IsNull() && (c.type != ValueType::kInt64 || c.IsUnsigned())) {
          return std::nullopt;
        }
        break;
      }
      case Op::kBinaryInt64:
        if (!IsSupportedBranchlessBinary(in.binary)) {
          return std::nullopt;
        }
        out.has_fallible_ops = true;
        break;
      case Op::kUnaryInt64:
        if (!IsSupportedBranchlessUnary(in.unary)) {
          return std::nullopt;
        }
        out.has_fallible_ops |= (in.unary == UO::kMinus);
        break;
      case Op::kAbs:
        out.has_fallible_ops = true;
        break;
      case Op::kInt64InRange:
        if (in.operand >= out.int64_ranges.size() ||
            out.int64_ranges[in.operand].expected_type != ValueType::kInt64 ||
            out.int64_ranges[in.operand].lo > out.int64_ranges[in.operand].hi) {
          return std::nullopt;
        }
        break;
      case Op::kDivInt64Const:
      case Op::kModInt64Const: {
        if (in.operand >= out.reciprocals.size()) {
          return std::nullopt;
        }
        const auto& r = out.reciprocals[in.operand];
        if (r.abs_d < 2 || r.divisor == 0 || r.divisor == 1 ||
            r.divisor == -1) {
          return std::nullopt;
        }
        break;
      }
      case Op::kPop:
      case Op::kDup:
        break;
      case Op::kJump:
      case Op::kJumpIfFalse:
      case Op::kJumpIfTrue:
      case Op::kJumpIfNotNull:
        out.has_fallible_ops |=
            (in.opcode == Op::kJumpIfFalse || in.opcode == Op::kJumpIfTrue) &&
            in.operand != 0;
        if (in.jump_target < 1 ||
            pc + static_cast<size_t>(in.jump_target) > n) {
          return std::nullopt;
        }
        break;
      default:
        return std::nullopt;
    }
  }

  out.depths.assign(n + 1, ValidatedProgram::kUnreached);
  out.depths[0] = 0;
  auto prop = [&](size_t tgt, size_t d) {
    if (tgt > n) {
      return false;
    }
    if (out.depths[tgt] == ValidatedProgram::kUnreached) {
      out.depths[tgt] = d;
    }
    return out.depths[tgt] == d;
  };
  for (size_t pc = 0; pc < n; ++pc) {
    const size_t d = out.depths[pc];
    if (d == ValidatedProgram::kUnreached) {
      continue;
    }
    const auto& in = out.instructions[pc];
    const size_t jt = pc + static_cast<size_t>(in.jump_target);
    bool ok = false;
    switch (in.opcode) {
      case Op::kLoadColumn:
      case Op::kLoadConstant:
        ok = prop(pc + 1, d + 1);
        break;
      case Op::kBinaryInt64:
        ok = d >= 2 && prop(pc + 1, d - 1);
        break;
      case Op::kUnaryInt64:
      case Op::kAbs:
      case Op::kInt64InRange:
      case Op::kDivInt64Const:
      case Op::kModInt64Const:
        ok = d >= 1 && prop(pc + 1, d);
        break;
      case Op::kPop:
      case Op::kDup:
        ok = d > in.operand &&
             prop(pc + 1, in.opcode == Op::kPop ? d - 1 : d + 1);
        break;
      case Op::kJump:
        ok = prop(jt, d);
        break;
      case Op::kJumpIfFalse:
      case Op::kJumpIfTrue:
      case Op::kJumpIfNotNull:
        ok = d >= 1 && prop(jt, d) && prop(pc + 1, d);
        break;
      default:
        break;
    }
    if (!ok) {
      return std::nullopt;
    }
  }
  if (out.depths[n] != 1 ||
      !ResolveColumnEncodings(out.referenced_columns, schema_encs,
                              &out.column_encodings)) {
    return std::nullopt;
  }
  // Lean proof:
  //   lean/TinylambOpt/ResearchProofs/JitFrontiers/SpecializationCache/
  //     (Goal_BoundComparison_UnusedScale, Goal_NullPolicy_DeadLiteral,
  //      Goal_BoundComparison_CompileOnce, Goal_BoundComparison_Substitute)
  out.cache_key.reserve((n * 12) + (out.column_encodings.size() * 8) + 48);
  out.cache_key.append(out.use_const_pool ? "fc=1;" : "fc=0;");
  AppendColumnEncodingsKey(out.referenced_columns.size(), out.column_encodings,
                           &out.cache_key);
  out.cache_key.push_back(';');
  AppendProgramInstructionsKey(out, {}, out.use_const_pool ? &out : nullptr,
                               &out.cache_key);
  return out;
}

// Interval abstract domain for ZoneMap-guided overflow-check elimination.
// Lean proofs: lean/TinylambOpt/BranchlessJitCodegen.lean
//   (`zonemap_interval_mul_4corners_sound`,
//    `zonemap_interval_add_sub_abs_neg_sound`)
struct AbstractSlot {
  bool may_be_nonnull{false}, may_be_null{true};
  int64_t lo{0}, hi{0};
  constexpr AbstractSlot() = default;
  constexpr AbstractSlot(bool nn, bool nl, int64_t l, int64_t h) noexcept
      : may_be_nonnull(nn), may_be_null(nl), lo(l), hi(h) {}
  static AbstractSlot Null() noexcept { return {}; }
  static AbstractSlot Const(int64_t v, bool nl = false) noexcept {
    return {true, nl, v, v};
  }
  static AbstractSlot Range(bool nl, int64_t l, int64_t h) noexcept {
    return {true, nl, l, h};
  }
  static AbstractSlot Bool(bool t, bool f, bool nl = false) noexcept {
    return {true, nl, t ? 1 : 0, f ? 0 : 1};
  }
};

struct AbstractEdge {
  size_t target{0};
  vector<AbstractSlot> stk;
};

AbstractSlot MergeAbstractSlot(const AbstractSlot& a, const AbstractSlot& b) {
  if (!a.may_be_nonnull && !b.may_be_nonnull) {
    return AbstractSlot::Null();
  }
  const bool nl = a.may_be_null || b.may_be_null;
  if (!a.may_be_nonnull || !b.may_be_nonnull) {
    const AbstractSlot& x = a.may_be_nonnull ? a : b;
    return AbstractSlot::Range(nl, x.lo, x.hi);
  }
  return AbstractSlot::Range(nl, std::min(a.lo, b.lo), std::max(a.hi, b.hi));
}

}  // namespace

struct JitBranchlessProgram::Impl {
  struct CompiledColDesc {
    const void* data_ptr{nullptr};
    const uint8_t* nulls_ptr{nullptr};
    const int64_t* dict_ptr{nullptr};
    int64_t base_or_dict_size{0};
  };
  static_assert(sizeof(CompiledColDesc) == 32 &&
                offsetof(CompiledColDesc, data_ptr) == 0 &&
                offsetof(CompiledColDesc, nulls_ptr) == 8 &&
                offsetof(CompiledColDesc, dict_ptr) == 16 &&
                offsetof(CompiledColDesc, base_or_dict_size) == 24);

  using EvalFn = void (*)(const CompiledColDesc*, uint64_t, const int64_t*,
                          int64_t*, uint8_t*, uint8_t*, uint8_t*);
  using FilterFn = void (*)(const CompiledColDesc*, uint64_t, const int64_t*,
                            uint8_t*, uint8_t*);

  static constexpr size_t VariantIndex(bool nullable, bool filter_only,
                                       bool checked, bool fallible) noexcept {
    return (nullable ? 1U : 0U) | (filter_only ? 2U : 0U) |
           ((!checked && fallible) ? 4U : 0U);
  }

  ValidatedProgram spec;
  array<std::atomic<void*>, 8> variant_fns_{};
#ifdef TINYLAMB_HAS_LLVM
  array<std::shared_ptr<const jit_detail::CompiledModuleHandle>, 8>
      variant_handles_;
  alignas(64) array<std::mutex, 8> variant_mu_;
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
using BranchlessCache =
    jit_detail::SingleflightJitCache<std::string, BranchlessImplPtr>;
// Live programs retain shared ownership after cache eviction.
// NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
BranchlessCache& branchless_program_cache =
    *new BranchlessCache(256, size_t{16} << 20);

struct SsaLane {
  Val *bits{nullptr}, *is_null{nullptr};  // i64, i1
  SsaLane() = default;
  SsaLane(Val* b, Val* n) noexcept : bits(b), is_null(n) {}
};

struct SsaCutEdge {
  size_t target{0};
  Val* cond{nullptr};
  vector<SsaLane> stk;  // bottom-to-top (back() is top)
};

struct StageInputArgs {
  array<vector<Val*>, 4>
      slots;  // CompiledColDesc fields: 0 data, 1 null, 2 dict, 3 scalar
  vector<Val*> total_bytes, last_valid_byte;
};

struct OverflowIntrinsics {
  LFn *sadd{nullptr}, *ssub{nullptr}, *smul{nullptr};
};

OverflowIntrinsics GetOverflowIntrinsics(IrUnit& u, bool enabled) {
  if (!enabled) {
    return {};
  }
  return {.sadd = u.Intrinsic(llvm::Intrinsic::sadd_with_overflow, {u.i64}),
          .ssub = u.Intrinsic(llvm::Intrinsic::ssub_with_overflow, {u.i64}),
          .smul = u.Intrinsic(llvm::Intrinsic::smul_with_overflow, {u.i64})};
}

inline bool IsByteAlignedWidth(uint8_t w) noexcept {
  return w == 8 || w == 16 || w == 32 || w == 64;
}

// Unpacks an unsigned `w`-bit LSB-first code without reading past `total`.
Val* EmitBitUnpackCode(IrUnit& u, Val* packed, Val* idx, Val* total, Val* last,
                       uint8_t w) {
  if (w == 0) {
    return u.I64(0);
  }
  if (IsByteAlignedWidth(w)) {
    Ty* ty = w == 8 ? u.i8 : (w == 16 ? u.i16 : (w == 32 ? u.i32 : u.i64));
    Val* v = u.LoadAt(ty, packed, idx, 1);
    return w == 64 ? v : u.Z64(v);
  }
  Val* bp = u.Mul(idx, u.I64(w));
  Val *byte_pos = u.LShr(bp, u.I64(3)), *bit_off = u.And(bp, u.I64(7));
  auto load_b = [&](unsigned off) {
    Val* a = off == 0 ? byte_pos : u.Add(byte_pos, u.I64(off));
    Val* s = off == 0 ? byte_pos : u.Sel(u.Ult(a, total), a, last);
    return u.Z64(u.LoadAt(u.i8, packed, s));
  };
  const unsigned span_b = (static_cast<unsigned>(w) + 14U) / 8U;
  Val* lo = load_b(0);
  for (unsigned b = 1; b < std::min(span_b, 8U); ++b) {
    lo = u.Or(lo, u.Shl(load_b(b), u.I64(uint64_t{b} * 8)));
  }
  Val* sh = span_b <= 8U
                ? u.LShr(lo, bit_off)
                : u.b.CreateCall(u.Intrinsic(llvm::Intrinsic::fshr, {u.i64}),
                                 {load_b(8), lo, bit_off});
  return u.And(sh, u.I64((uint64_t{1} << w) - 1ULL));
}

SsaLane EmitLoadCompressedColumn(IrUnit& u, const EncSpec& es,
                                 const StageInputArgs& in, size_t c, Val* idx,
                                 Val** err_io) {
  Val *data = in.slots[0][c], *nullp = in.slots[1][c], *dict = in.slots[2][c],
      *scalar = in.slots[3][c];
  Val* is_n = nullp != nullptr
                  ? u.Ne(u.LoadAt(u.i8, nullp, idx), u.b.getInt8(0))
                  : u.b.getFalse();
  if (es.encoding == Enc::kFlat) {
    return {u.LoadAt(u.i64, data, idx), is_n};
  }
  if (es.encoding == Enc::kConstant) {
    return {scalar, is_n};
  }
  Val* code = EmitBitUnpackCode(u, data, idx, in.total_bytes[c],
                                in.last_valid_byte[c], es.bit_width);
  if (es.encoding == Enc::kForBitPack) {
    return {es.bit_width == 0 ? scalar : u.Add(scalar, code), is_n};
  }
  Val* ok = u.Ult(code, scalar);
  *err_io = u.Or(*err_io, u.And(u.Not(is_n), u.Not(ok)));
  return {u.LoadAt(u.i64, dict, u.Sel(ok, code, u.I64(0))), is_n};
}

Val* EmitBranchlessInRange(IrUnit& u, const ValidatedProgram& spec, size_t pc,
                           span<Val* const> pool, Val* x) {
  Val *lo = nullptr, *w = nullptr;
  if (!pool.empty()) {
    const uint32_t s = spec.inst_const_slot[pc];
    lo = pool[s];
    w = pool[s + 1];
  } else {
    const auto& r = spec.int64_ranges[spec.instructions[pc].operand];
    lo = u.I64(static_cast<uint64_t>(r.lo));
    w = u.I64(static_cast<uint64_t>(r.hi) - static_cast<uint64_t>(r.lo));
  }
  return u.Z64(u.InRangeU(x, lo, w));
}

Val* EmitBranchlessConstDivMod(IrUnit& u, const ValidatedProgram& spec,
                               size_t pc, span<Val* const> pool, Val* x) {
  const auto& in = spec.instructions[pc];
  Val *z = u.I64(0), *rec = nullptr, *ad = nullptr, *dneg = nullptr;
  if (!pool.empty()) {
    const uint32_t s = spec.inst_const_slot[pc];
    rec = u.b.CreateZExt(pool[s], u.i128);
    ad = pool[s + 1];
    dneg = u.Ne(pool[s + 2], z);
  } else {
    const auto& r = spec.reciprocals[in.operand];
    rec = llvm::ConstantInt::get(u.i128, r.recip);
    ad = u.I64(r.abs_d);
    dneg = u.b.getInt1(r.divisor < 0);
  }
  Val* xneg = u.Slt(x, z);
  Val* ax = u.Sel(xneg, u.Sub(z, x), x);
  Val* ax128 = u.b.CreateZExt(ax, u.i128);
  Val* qe = u.b.CreateTrunc(u.b.CreateLShr(u.Mul(ax128, rec), 64), u.i64);
  Val* over = u.b.CreateICmpUGT(
      u.Mul(u.b.CreateZExt(qe, u.i128), u.b.CreateZExt(ad, u.i128)), ax128);
  Val* q = u.Sub(qe, u.Z64(over));
  if (in.opcode == Op::kDivInt64Const) {
    return u.Sel(u.Xor(xneg, dneg), u.Sub(z, q), q);
  }
  Val* rem = u.Sub(ax, u.Mul(q, ad));
  return u.Sel(xneg, u.Sub(z, rem), rem);
}

template <typename Fn>
void ForEachEncodedColSlot(span<const EncSpec> encs, bool nullable, Fn&& fn) {
  for (size_t c = 0; c < encs.size(); ++c) {
    const EncSpec& es = encs[c];
    if (es.encoding == Enc::kFlat ||
        (IsBitPacked(es.encoding) && es.bit_width > 0)) {
      fn(c, 0U);
    }
    if (es.encoding == Enc::kDictInt64) {
      fn(c, 2U);
    }
    if (es.encoding != Enc::kFlat) {
      fn(c, 3U);
    }
  }
  for (size_t c = 0; nullable && c < encs.size(); ++c) {
    if (encs[c].has_nulls) {
      fn(c, 1U);
    }
  }
}

LFn* CreateEncodedInnerKernelFn(IrUnit& u, span<const EncSpec> encs,
                                bool nullable, Ty* ret_ty, size_t n_mid,
                                size_t n_out, std::string_view outer_name,
                                StageInputArgs* in_args, Val** out_count,
                                vector<Val*>* mid_args,
                                vector<Val*>* out_ptrs) {
  const size_t k = encs.size();
  vector<Ty*> params;
  vector<unsigned> ro, na;
  ForEachEncodedColSlot(encs, nullable, [&](size_t, unsigned field) {
    if (field != 3U) {
      ro.push_back(static_cast<unsigned>(params.size()));
    }
    params.push_back(field != 3U ? u.ptr : u.i64);
  });
  params.push_back(u.i64);
  auto add_ptrs = [&](size_t n, vector<unsigned>& idx) {
    for (size_t i = 0; i < n; ++i) {
      idx.push_back(static_cast<unsigned>(params.size()));
      params.push_back(u.ptr);
    }
  };
  add_ptrs(n_mid, ro);
  add_ptrs(n_out, na);

  auto* fn = u.CreateFn(ret_ty, params, std::string(outer_name) + "_inner",
                        LFn::InternalLinkage, na, ro);
  fn->addFnAttr(llvm::Attribute::NoInline);
  for (auto& s : in_args->slots) {
    s.assign(k, nullptr);
  }
  in_args->total_bytes.assign(k, nullptr);
  in_args->last_valid_byte.assign(k, nullptr);
  auto* it = fn->arg_begin();
  ForEachEncodedColSlot(encs, nullable, [&](size_t c, unsigned field) {
    in_args->slots[field][c] = it++;
  });
  *out_count = it++;
  auto take = [&](vector<Val*>* dst, size_t n) {
    if (dst != nullptr) {
      dst->clear();
      for (size_t i = 0; i < n; ++i) {
        dst->push_back(it++);
      }
    }
  };
  take(mid_args, n_mid);
  take(out_ptrs, n_out);
  return fn;
}

void EmitCompressedBitpackBounds(IrUnit& u, span<const EncSpec> encs,
                                 Val* count, StageInputArgs* args) {
  for (size_t i = 0; i < encs.size(); ++i) {
    const uint8_t w = encs[i].bit_width;
    if (IsBitPacked(encs[i].encoding) && w > 0 && !IsByteAlignedWidth(w)) {
      Val* tb = u.LShr(u.Add(u.Mul(count, u.I64(w)), u.I64(7)), u.I64(3));
      args->total_bytes[i] = tb;
      args->last_valid_byte[i] = u.Sub(tb, u.I64(1));
    }
  }
}

void ForwardArgs(LFn::arg_iterator it, LFn::arg_iterator end,
                 vector<Val*>* out) {
  while (it != end) {
    out->push_back(it++);
  }
}

template <typename ExtraArgsFn>
void EmitEncodedOuterTrampoline(IrUnit& u, span<const EncSpec> encs,
                                bool nullable, Ty* ret_ty, size_t n_extra,
                                std::string_view name, LFn* inner_fn,
                                ExtraArgsFn&& append_extra) {
  auto* desc_ty = llvm::StructType::get(*u.ctx, {u.ptr, u.ptr, u.ptr, u.i64});
  vector<Ty*> params(n_extra + 2, u.ptr);
  params[1] = u.i64;
  auto* outer = u.CreateFn(ret_ty, params, name);
  auto* it = outer->arg_begin();
  Val *cols = it++, *cnt = it++;
  u.Entry(outer);
  vector<Val*> args;
  args.reserve(inner_fn->arg_size());
  ForEachEncodedColSlot(encs, nullable, [&](size_t c, unsigned field) {
    args.push_back(
        u.b.CreateLoad(field != 3U ? u.ptr : u.i64,
                       u.b.CreateGEP(desc_ty, cols, {u.I64(c), u.I32(field)})));
  });
  args.push_back(cnt);
  append_extra(it, outer->arg_end(), &args);
  Val* call = u.b.CreateCall(inner_fn, args);
  if (ret_ty->isVoidTy()) {
    u.b.CreateRetVoid();
  } else {
    u.b.CreateRet(call);
  }
}

Val* EmitNonBool(IrUnit& u, const SsaLane& l) {
  return u.And(u.Not(l.is_null), u.Not(u.Ule(l.bits, u.I64(1))));
}

SsaLane EmitUnarySsa(IrUnit& u, UO op, const SsaLane& c, bool checked,
                     const OverflowIntrinsics& ovf, Val** err) {
  Val *nn = u.Not(c.is_null), *z = u.I64(0);
  if (op == UO::kIsNull || op == UO::kIsNotNull) {
    return {u.Z64(op == UO::kIsNull ? c.is_null : nn), u.b.getFalse()};
  }
  if (op == UO::kBitwiseNot) {
    return {u.Not(c.bits), c.is_null};
  }
  if (op == UO::kMinus) {
    if (!checked) {
      return {u.b.CreateNeg(c.bits), c.is_null};
    }
    auto [v, o] = EmitOvf(u, ovf.ssub, z, c.bits);
    *err = u.And(nn, o);
    return {v, c.is_null};
  }
  *err = EmitNonBool(u, c);
  Val* bt = u.And(u.Ne(c.bits, z), u.Ule(c.bits, u.I64(1)));
  if (op == UO::kNot) {
    return {u.Z64(u.Not(bt)), c.is_null};
  }
  const bool want_t = op == UO::kIsTrue || op == UO::kIsNotTrue;
  const bool inv = op == UO::kIsNotTrue || op == UO::kIsNotFalse;
  Val* hit = u.And(nn, want_t ? bt : u.Not(bt));
  return {u.Z64(inv ? u.Not(hit) : hit), u.b.getFalse()};
}

SsaLane EmitBinarySsa(IrUnit& u, BO op, const SsaLane& l, const SsaLane& r,
                      bool checked, const OverflowIntrinsics& ovf, Val** err) {
  Val *en = u.Or(l.is_null, r.is_null), *nn = u.Not(en), *z = u.I64(0);
  if (const auto pred = CmpPred(op)) {
    return {u.Z64(u.b.CreateICmp(*pred, l.bits, r.bits)), en};
  }
  switch (op) {
    case BO::kAnd:
    case BO::kOr:
    case BO::kXor: {
      *err = u.Or(EmitNonBool(u, l), EmitNonBool(u, r));
      Val *lnz = u.Ne(l.bits, z), *rnz = u.Ne(r.bits, z);
      if (op == BO::kXor) {
        return {u.Z64(u.Xor(lnz, rnz)), en};
      }
      const bool is_and = op == BO::kAnd;
      if (l.is_null == u.b.getFalse() && r.is_null == u.b.getFalse()) {
        return {u.Z64(is_and ? u.And(lnz, rnz) : u.Or(lnz, rnz)),
                u.b.getFalse()};
      }
      Val *lt = u.And(u.Not(l.is_null), lnz),
          *rt = u.And(u.Not(r.is_null), rnz);
      Val* rb = is_and ? u.And(lt, rt) : u.Or(lt, rt);
      Val* rn = is_and ? u.Or(u.And(l.is_null, u.Or(r.is_null, rnz)),
                              u.And(lt, r.is_null))
                       : u.And(u.Not(rb), en);
      return {u.Z64(rb), rn};
    }
    case BO::kIsDistinctFrom:
    case BO::kIsNotDistinctFrom: {
      Val* eq =
          u.Or(u.And(l.is_null, r.is_null), u.And(nn, u.Eq(l.bits, r.bits)));
      return {u.Z64(op == BO::kIsNotDistinctFrom ? eq : u.Not(eq)),
              u.b.getFalse()};
    }
    case BO::kAdd:
    case BO::kSubtract:
    case BO::kMultiply:
      if (checked) {
        LFn* fn = op == BO::kAdd        ? ovf.sadd
                  : op == BO::kSubtract ? ovf.ssub
                                        : ovf.smul;
        auto [v, o] = EmitOvf(u, fn, l.bits, r.bits);
        *err = u.And(nn, o);
        return {v, en};
      }
      return {op == BO::kAdd        ? u.Add(l.bits, r.bits)
              : op == BO::kSubtract ? u.Sub(l.bits, r.bits)
                                    : u.Mul(l.bits, r.bits),
              en};
    case BO::kModulo: {
      Val* bad = u.Or(u.Eq(r.bits, z),
                      u.And(u.Eq(l.bits, u.I64(static_cast<uint64_t>(kI64Min))),
                            u.Eq(r.bits, u.I64(~uint64_t{0}))));
      Val* sd = u.Sel(u.Or(en, bad), u.I64(1), r.bits);
      if (checked) {
        *err = u.And(nn, bad);
      }
      return {u.b.CreateSRem(l.bits, sd), en};
    }
    default:
      *err = u.b.getTrue();
      return {z, u.b.getTrue()};
  }
}

// Lowers a `ValidatedProgram` into straight-line branchless SSA.
optional<std::pair<SsaLane, Val*>> EmitValidatedBytecodeExpr(
    IrUnit& u, const ValidatedProgram& spec, span<const SsaLane> loaded_cols,
    bool checked, const OverflowIntrinsics& ovf,
    span<Val* const> preloaded = {}) {
  const span<Val* const> pool =
      spec.use_const_pool ? preloaded : span<Val* const>{};
  Val *row_err = u.b.getFalse(), *z = u.I64(0), *one = u.I64(1);
  const SsaLane null_lane{z, u.b.getTrue()};
  const size_t n = spec.instructions.size();
  vector<SsaCutEdge> edges;
  edges.reserve(n);
  edges.push_back({.target = 0, .cond = u.b.getTrue(), .stk = {}});

  // Lean proof:
  //   lean/TinylambOpt/ResearchProofs/JitFrontiers/DemandSSA_All.lean
  //     (IdenticalArms.Projection, IdenticalArms.ReuseBudget)
  auto merge_incoming = [&](size_t pc, size_t def_d, Val** out_act,
                            vector<SsaLane>* out_stk) {
    Val* act = u.b.getFalse();
    vector<SsaLane> acc(def_d, null_lane);
    bool first = true;
    vector<SsaCutEdge> rem;
    rem.reserve(edges.size());
    for (size_t i = edges.size(); i-- > 0;) {
      SsaCutEdge& e = edges[i];
      if (e.target != pc) {
        rem.push_back(std::move(e));
      } else if (e.cond != u.b.getFalse()) {
        if (first) {
          act = e.cond;
          acc = std::move(e.stk);
          first = false;
        } else {
          act = u.Or(e.cond, act);
          const size_t d = std::max(e.stk.size(), acc.size());
          acc.resize(d, null_lane);
          for (size_t s = 0; s < d; ++s) {
            const SsaLane t = s < e.stk.size() ? e.stk[s] : null_lane;
            const SsaLane f = acc[s];
            acc[s] = {t.bits == f.bits ? t.bits : u.Sel(e.cond, t.bits, f.bits),
                      t.is_null == f.is_null
                          ? t.is_null
                          : u.Sel(e.cond, t.is_null, f.is_null)};
          }
        }
      }
    }
    std::reverse(rem.begin(), rem.end());
    edges = std::move(rem);
    *out_act = act;
    *out_stk = std::move(acc);
  };

  for (size_t pc = 0; pc < n; ++pc) {
    const size_t depth = spec.depths[pc];
    if (depth == ValidatedProgram::kUnreached) {
      continue;
    }
    Val* act = nullptr;
    vector<SsaLane> stk;
    merge_incoming(pc, depth, &act, &stk);
    if (stk.size() != depth) {
      return std::nullopt;
    }
    const auto& in = spec.instructions[pc];
    const size_t jt = pc + static_cast<size_t>(in.jump_target);
    Val* lerr = u.b.getFalse();
    bool fall = true;
    auto push = [&](size_t tgt, Val* c, vector<SsaLane> ns) {
      edges.push_back({.target = tgt, .cond = c, .stk = std::move(ns)});
    };
    auto branch = [&](Val* dec, vector<SsaLane> taken) {
      push(jt, u.And(act, dec), std::move(taken));
      push(pc + 1, u.And(act, u.Not(dec)), std::move(stk));
      fall = false;
    };
    switch (in.opcode) {
      case Op::kLoadColumn:
        stk.push_back(loaded_cols[spec.inst_dense_col[pc]]);
        break;
      case Op::kLoadConstant: {
        const Value& c = spec.constants[in.operand];
        stk.push_back(
            c.IsNull()
                ? null_lane
                : SsaLane(!pool.empty()
                              ? pool[spec.inst_const_slot[pc]]
                              : u.I64(static_cast<uint64_t>(c.value.int_value)),
                          u.b.getFalse()));
        break;
      }
      case Op::kPop:
        stk.erase(stk.end() - 1 - static_cast<std::ptrdiff_t>(in.operand));
        break;
      case Op::kDup:
        stk.push_back(stk[stk.size() - 1 - in.operand]);
        break;
      case Op::kJump:
        push(jt, act, std::move(stk));
        continue;
      case Op::kJumpIfFalse:
      case Op::kJumpIfTrue: {
        const SsaLane& top = stk.back();
        Val* truthy = u.Ne(top.bits, z);
        if (in.operand != 0) {
          lerr = EmitNonBool(u, top);
        }
        const bool is_t = in.opcode == Op::kJumpIfTrue;
        Val* dec = u.And(u.Not(top.is_null), is_t ? truthy : u.Not(truthy));
        vector<SsaLane> taken = stk;
        taken.back() = {is_t ? one : z, u.b.getFalse()};
        branch(dec, std::move(taken));
        break;
      }
      case Op::kJumpIfNotNull:
        branch(u.Not(stk.back().is_null), stk);
        break;
      case Op::kAbs: {
        SsaLane& c = stk.back();
        Val* mask = u.b.CreateAShr(c.bits, 63);
        if (checked) {
          lerr = u.And(u.Not(c.is_null),
                       u.Eq(c.bits, u.I64(static_cast<uint64_t>(kI64Min))));
        }
        c.bits = u.Xor(u.Add(c.bits, mask), mask);
        break;
      }
      case Op::kUnaryInt64:
        stk.back() = EmitUnarySsa(u, in.unary, stk.back(), checked, ovf, &lerr);
        break;
      case Op::kBinaryInt64: {
        const SsaLane r = stk.back();
        stk.pop_back();
        stk.back() =
            EmitBinarySsa(u, in.binary, stk.back(), r, checked, ovf, &lerr);
        break;
      }
      case Op::kInt64InRange:
        stk.back().bits =
            EmitBranchlessInRange(u, spec, pc, pool, stk.back().bits);
        break;
      case Op::kDivInt64Const:
      case Op::kModInt64Const:
        stk.back().bits =
            EmitBranchlessConstDivMod(u, spec, pc, pool, stk.back().bits);
        break;
      default:
        return std::nullopt;
    }
    if (fall) {
      push(pc + 1, act, std::move(stk));
    }
    row_err = u.Or(row_err, u.And(act, lerr));
  }
  Val* end_act = nullptr;
  vector<SsaLane> end_stk;
  merge_incoming(n, 1, &end_act, &end_stk);
  if (end_stk.size() != 1) {
    return std::nullopt;
  }
  return std::pair<SsaLane, Val*>{end_stk[0], row_err};
}

// Emits an `internal noinline` inner loop with direct `NoAlias` output pointers
// plus an external wrapper accepting a `CompiledColDesc` array.
bool EmitBranchlessKernelPair(IrUnit& u, const ValidatedProgram& spec,
                              bool nullable, bool checked, bool filter_only,
                              std::string_view outer_name) {
  const size_t k = spec.referenced_columns.size();
  StageInputArgs in_args;
  Val* count = nullptr;
  vector<Val*> mid_args, out_ptrs;
  LFn* inner = CreateEncodedInnerKernelFn(
      u, spec.column_encodings, nullable, u.void_ty, 1, filter_only ? 2 : 4,
      outer_name, &in_args, &count, &mid_args, &out_ptrs);
  const OverflowIntrinsics ovf = GetOverflowIntrinsics(u, checked);
  u.Entry(inner);
  EmitCompressedBitpackBounds(u, spec.column_encodings, count, &in_args);
  vector<Val*> preloaded;
  if (spec.use_const_pool && !spec.bound_consts.empty()) {
    preloaded.resize(spec.bound_consts.size());
    for (size_t i = 0; i < spec.bound_consts.size(); ++i) {
      preloaded[i] = u.LoadAt(u.i64, mid_args[0], u.I64(i));
    }
  }
  const vector<Val*> inits(filter_only ? 1 : 2, u.b.getFalse());
  bool ok = true;
  auto res = u.ForLoop(
      inner, u.I64(0), count, u.I64(1), inits, nullptr, "bc",
      [&](Val* idx, const auto& acc) -> vector<Val*> {
        Val* row_err = u.b.getFalse();
        vector<SsaLane> cols(k);
        for (size_t c = 0; c < k; ++c) {
          cols[c] = EmitLoadCompressedColumn(u, spec.column_encodings[c],
                                             in_args, c, idx, &row_err);
        }
        auto er =
            EmitValidatedBytecodeExpr(u, spec, cols, checked, ovf, preloaded);
        if (!er) {
          ok = false;
          return vector<Val*>(inits.size(), u.b.getFalse());
        }
        const SsaLane& fl = er->first;
        Val* ne = u.Or(acc[0], u.Or(row_err, er->second));
        if (filter_only) {
          Val* keep = u.And(u.Not(fl.is_null), u.Ne(fl.bits, u.I64(0)));
          u.StoreAt(u.i8, u.Z8(keep), out_ptrs[0], idx);
          return {ne};
        }
        u.StoreAt(u.i64, fl.bits, out_ptrs[0], idx);
        u.StoreAt(u.i8, u.Z8(fl.is_null), out_ptrs[1], idx);
        return {ne, u.Or(acc[1], fl.is_null)};
      });
  if (!ok) {
    return false;
  }
  u.Store(u.Z8(res[0]), out_ptrs[filter_only ? 1 : 3]);
  if (!filter_only) {
    u.Store(u.Z8(res[1]), out_ptrs[2]);
  }
  u.b.CreateRetVoid();
  EmitEncodedOuterTrampoline(u, spec.column_encodings, nullable, u.void_ty,
                             filter_only ? 3 : 5, outer_name, inner,
                             ForwardArgs);
  return true;
}

}  // namespace

void* JitBranchlessProgram::Impl::EnsureVariant(bool nullable_cols,
                                                bool filter_only,
                                                bool checked) {
  const bool eff = checked || !spec.has_fallible_ops;
  const size_t idx =
      VariantIndex(nullable_cols, filter_only, eff, spec.has_fallible_ops);
  if (void* c = variant_fns_[idx].load(std::memory_order_acquire)) {
    return c;
  }
  static constexpr array<std::string_view, 8> kSyms{{
      "tinylamb_bc_eval_nonnull_checked",
      "tinylamb_bc_eval_nullable_checked",
      "tinylamb_bc_filter_nonnull_checked",
      "tinylamb_bc_filter_nullable_checked",
      "tinylamb_bc_eval_nonnull_unchecked",
      "tinylamb_bc_eval_nullable_unchecked",
      "tinylamb_bc_filter_nonnull_unchecked",
      "tinylamb_bc_filter_nullable_unchecked",
  }};
  void* fn = nullptr;
  size_t bytes = 0;
  {
    std::scoped_lock lk(variant_mu_[idx]);
    if (void* c = variant_fns_[idx].load(std::memory_order_acquire)) {
      return c;
    }
    InitializeLlvm();
    const auto t0 = Clock::now();
    IrUnit u("tinylamb_branchless_bytecode");
    if (!EmitBranchlessKernelPair(u, spec, nullable_cols, eff, filter_only,
                                  kSyms[idx])) {
      return nullptr;
    }
    auto handle = u.Compile("tinylamb_branchless_bc");
    fn = handle ? handle->LookupRaw(kSyms[idx]) : nullptr;
    if (fn == nullptr) {
      return nullptr;
    }
    bytes = handle->ChargedBytes();
    variant_handles_[idx] = std::move(handle);
    charged_bytes_.fetch_add(bytes, std::memory_order_relaxed);
    compile_ns_.fetch_add(
        static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() -
                                                                 t0)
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
  auto validated = ValidateForBranchlessJit(program, schema, column_encodings);
  if (!validated) {
    return std::nullopt;
  }
  // Capture per-query column offsets and bound constants before cache lookup.
  vector<uint16_t> refs = validated->referenced_columns;
  vector<int64_t> bound_consts = validated->bound_consts;
  const bool pooled = validated->use_const_pool;
  const std::string key = validated->cache_key;
  bool hit = false;
  auto impl = branchless_program_cache.GetOrCompile(
      key,
      [&]() -> BranchlessImplPtr {
        auto p = std::make_shared<Impl>();
        p->spec = std::move(*validated);
        return p;
      },
      [](const BranchlessImplPtr& p) {
        return p ? p->charged_bytes_.load(std::memory_order_relaxed) : 0;
      },
      &hit);
  if (!impl) {
    return std::nullopt;
  }
  if (pooled) {
    (hit ? g_fast_compose_stencil_hits : g_fast_compose_stencil_misses)
        .fetch_add(1, std::memory_order_relaxed);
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
  auto bc = expr ? BytecodeCompiler::Compile(expr, schema) : std::nullopt;
  return bc ? Compile(*bc, schema, column_encodings) : std::nullopt;
}

const std::vector<uint16_t>& JitBranchlessProgram::ReferencedColumns()
    const noexcept {
  return referenced_columns_;
}
const std::vector<JitColumnEncodingSpec>&
JitBranchlessProgram::ColumnEncodings() const noexcept {
  static const vector<EncSpec> kEmpty;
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

namespace {

AbstractSlot ColumnInterval(const JitColumnInput& col) noexcept {
  if (col.has_bounds && col.min_value <= col.max_value) {
    return AbstractSlot::Range(col.has_nulls, col.min_value, col.max_value);
  }
  if (col.encoding == Enc::kConstant ||
      (col.encoding == Enc::kForBitPack && col.bit_width == 0)) {
    return AbstractSlot::Const(col.base_value, col.has_nulls);
  }
  if (col.encoding == Enc::kForBitPack && col.bit_width < 63) {
    const i128 hi = i128{col.base_value} + (i128{1} << col.bit_width) - 1;
    if (FitsI64(hi)) {
      return AbstractSlot::Range(col.has_nulls, col.base_value,
                                 static_cast<int64_t>(hi));
    }
  }
  return AbstractSlot::Range(col.has_nulls, kI64Min, kI64Max);
}

AbstractSlot ModInterval(const AbstractSlot& c, bool nl,
                         uint64_t max_div) noexcept {
  const auto b = static_cast<int64_t>(std::min<uint64_t>(
      max_div > 0 ? max_div - 1 : 0, static_cast<uint64_t>(kI64Max)));
  return AbstractSlot::Range(nl, c.lo < 0 ? -b : 0, c.hi > 0 ? b : 0);
}

bool EvalUnaryInterval(UO op, AbstractSlot* s) noexcept {
  const AbstractSlot c = *s;
  if (op == UO::kIsNull || op == UO::kIsNotNull) {
    const bool isn = op == UO::kIsNull;
    *s = AbstractSlot::Bool(!(isn ? c.may_be_nonnull : c.may_be_null),
                            !(isn ? c.may_be_null : c.may_be_nonnull));
    return true;
  }
  if (op != UO::kMinus && op != UO::kBitwiseNot && op != UO::kNot) {
    *s = AbstractSlot::Bool(false, false);
    return true;
  }
  if (!c.may_be_nonnull) {
    return true;
  }
  if (op == UO::kMinus) {
    if (c.lo == kI64Min) {
      return false;
    }
    *s = AbstractSlot::Range(c.may_be_null, -c.hi, -c.lo);
  } else if (op == UO::kBitwiseNot) {
    *s = AbstractSlot::Range(c.may_be_null, ~c.hi, ~c.lo);
  } else {
    *s = AbstractSlot::Bool(c.lo == 0 && c.hi == 0, c.lo > 0 || c.hi < 0,
                            c.may_be_null);
  }
  return true;
}

bool EvalBinaryInterval(BO op, const AbstractSlot& l, const AbstractSlot& r,
                        AbstractSlot* out) noexcept {
  const bool nl = l.may_be_null || r.may_be_null;
  if (op == BO::kIsDistinctFrom || op == BO::kIsNotDistinctFrom) {
    *out = AbstractSlot::Bool(false, false);
    return true;
  }
  if (!(l.may_be_nonnull && r.may_be_nonnull) && op <= BO::kGreaterThanEquals) {
    *out = AbstractSlot::Null();
    return true;
  }
  auto set_range = [&](i128 lo, i128 hi) {
    if (!FitsI64(lo) || !FitsI64(hi)) {
      return false;
    }
    *out = AbstractSlot::Range(nl, static_cast<int64_t>(lo),
                               static_cast<int64_t>(hi));
    return true;
  };
  switch (op) {
    case BO::kAdd:
    case BO::kSubtract: {
      const bool add = op == BO::kAdd;
      return set_range(i128{l.lo} + (add ? i128{r.lo} : -i128{r.hi}),
                       i128{l.hi} + (add ? i128{r.hi} : -i128{r.lo}));
    }
    case BO::kMultiply: {
      const auto [mn, mx] = std::minmax({i128{l.lo} * r.lo, i128{l.lo} * r.hi,
                                         i128{l.hi} * r.lo, i128{l.hi} * r.hi});
      return set_range(mn, mx);
    }
    case BO::kModulo: {
      if ((r.lo <= 0 && 0 <= r.hi) ||
          (l.lo == kI64Min && r.lo <= -1 && -1 <= r.hi)) {
        return false;
      }
      auto abs_u = [](int64_t v) {
        const auto uv = static_cast<uint64_t>(v);
        return v < 0 ? (uint64_t{0} - uv) : uv;
      };
      *out = ModInterval(l, nl, std::max(abs_u(r.lo), abs_u(r.hi)));
      return true;
    }
    case BO::kEquals:
    case BO::kNotEquals: {
      const bool eq = l.lo == l.hi && r.lo == r.hi && l.lo == r.lo;
      const bool neq = l.hi < r.lo || r.hi < l.lo;
      *out = op == BO::kEquals ? AbstractSlot::Bool(eq, neq, nl)
                               : AbstractSlot::Bool(neq, eq, nl);
      return true;
    }
    case BO::kLessThan:
    case BO::kGreaterThan:
    case BO::kLessThanEquals:
    case BO::kGreaterThanEquals: {
      // Lean proof:
      //   lean/TinylambOpt/ResearchProofs/JitFrontiers/RelationalGuards/
      //     (Goal_CorrelatedSub_FoldCompare, Goal_CorrelatedSub_DeadEdge)
      const bool strict = op == BO::kLessThan || op == BO::kGreaterThan;
      const bool flip = op == BO::kGreaterThan || op == BO::kGreaterThanEquals;
      const AbstractSlot &a = flip ? r : l, &b = flip ? l : r;
      *out = AbstractSlot::Bool(strict ? a.hi < b.lo : a.hi <= b.lo,
                                strict ? a.lo >= b.hi : a.lo > b.hi, nl);
      return true;
    }
    default:
      *out = AbstractSlot::Bool(false, false, nl);
      return true;
  }
}

}  // namespace

// Lean proofs: lean/TinylambOpt/BranchlessJitCodegen.lean
//   (`zonemap_interval_mul_4corners_sound`,
//    `zonemap_interval_add_sub_abs_neg_sound`)
bool JitBranchlessProgram::ProveOverflowFree(
    std::span<const JitColumnInput> columns) const {
  if (!impl_ || columns.size() != impl_->spec.referenced_columns.size()) {
    return false;
  }
  const ValidatedProgram& spec = impl_->spec;
  if (!spec.has_fallible_ops) {
    return true;
  }
  vector<AbstractEdge> edges;
  edges.push_back({.target = 0, .stk = {}});
  for (size_t pc = 0; pc < spec.instructions.size(); ++pc) {
    if (spec.depths[pc] == ValidatedProgram::kUnreached) {
      continue;
    }
    bool active = false;
    vector<AbstractSlot> stk(spec.depths[pc]);
    vector<AbstractEdge> rem;
    rem.reserve(edges.size());
    for (auto& e : edges) {
      if (e.target != pc) {
        rem.push_back(std::move(e));
      } else if (!active) {
        stk = std::move(e.stk);
        active = true;
      } else {
        for (size_t s = 0; s < stk.size(); ++s) {
          stk[s] = MergeAbstractSlot(stk[s], e.stk[s]);
        }
      }
    }
    edges = std::move(rem);
    if (!active) {
      continue;
    }
    const auto& in = spec.instructions[pc];
    const size_t jt = pc + static_cast<size_t>(in.jump_target);
    bool fall = true;
    switch (in.opcode) {
      case Op::kLoadColumn:
        stk.push_back(ColumnInterval(columns[spec.inst_dense_col[pc]]));
        break;
      case Op::kLoadConstant: {
        const Value& c = spec.constants[in.operand];
        stk.push_back(c.IsNull()
                          ? AbstractSlot::Null()
                          : AbstractSlot::Const(
                                spec.use_const_pool
                                    ? bound_consts_[spec.inst_const_slot[pc]]
                                    : c.value.int_value));
        break;
      }
      case Op::kPop:
        stk.erase(stk.end() - 1 - static_cast<std::ptrdiff_t>(in.operand));
        break;
      case Op::kDup:
        stk.push_back(stk[stk.size() - 1 - in.operand]);
        break;
      case Op::kJump:
        edges.push_back({.target = jt, .stk = std::move(stk)});
        continue;
      case Op::kJumpIfFalse:
      case Op::kJumpIfTrue: {
        // Lean proof:
        //   lean/TinylambOpt/ResearchProofs/JitFrontiers/RelationalGuards/
        //     (Goal_CorrelatedSub_DeadEdge, Goal_CorrelatedSub_OmitOverflow)
        const AbstractSlot& top = stk.back();
        const bool mt = top.may_be_nonnull && (top.lo != 0 || top.hi != 0);
        const bool mf = top.may_be_nonnull && (top.lo <= 0 && 0 <= top.hi);
        const bool is_t = in.opcode == Op::kJumpIfTrue;
        if (is_t ? mt : mf) {
          vector<AbstractSlot> taken = stk;
          taken.back() = AbstractSlot::Const(is_t ? 1 : 0);
          edges.push_back({.target = jt, .stk = std::move(taken)});
        }
        fall = top.may_be_null || (is_t ? mf : mt);
        break;
      }
      case Op::kJumpIfNotNull: {
        if (stk.back().may_be_nonnull) {
          vector<AbstractSlot> taken = stk;
          taken.back().may_be_null = false;
          edges.push_back({.target = jt, .stk = std::move(taken)});
        }
        fall = stk.back().may_be_null;
        if (fall) {
          stk.back() = AbstractSlot::Null();
        }
        break;
      }
      case Op::kAbs: {
        AbstractSlot& c = stk.back();
        if (c.may_be_nonnull) {
          if (c.lo == kI64Min) {
            return false;
          }
          const auto [mn, mx] =
              std::minmax({c.lo < 0 ? -c.lo : c.lo, c.hi < 0 ? -c.hi : c.hi});
          c = AbstractSlot::Range(c.may_be_null,
                                  (c.lo <= 0 && 0 <= c.hi) ? 0 : mn, mx);
        }
        break;
      }
      case Op::kUnaryInt64:
        if (!EvalUnaryInterval(in.unary, &stk.back())) {
          return false;
        }
        break;
      case Op::kBinaryInt64: {
        const AbstractSlot r = stk.back();
        stk.pop_back();
        const AbstractSlot l = stk.back();
        if (!EvalBinaryInterval(in.binary, l, r, &stk.back())) {
          return false;
        }
        break;
      }
      case Op::kInt64InRange: {
        AbstractSlot& c = stk.back();
        const uint32_t s = spec.inst_const_slot[pc];
        const int64_t lo = spec.use_const_pool
                               ? bound_consts_[s]
                               : spec.int64_ranges[in.operand].lo;
        const int64_t hi =
            spec.use_const_pool
                ? static_cast<int64_t>(
                      static_cast<uint64_t>(lo) +
                      static_cast<uint64_t>(bound_consts_[s + 1]))
                : spec.int64_ranges[in.operand].hi;
        c = c.may_be_nonnull
                ? AbstractSlot::Bool(c.lo >= lo && c.hi <= hi,
                                     c.hi < lo || c.lo > hi, c.may_be_null)
                : AbstractSlot::Null();
        break;
      }
      case Op::kDivInt64Const:
      case Op::kModInt64Const: {
        AbstractSlot& c = stk.back();
        if (!c.may_be_nonnull) {
          c = AbstractSlot::Null();
          break;
        }
        ReciprocalDivModSpec r{};
        if (spec.use_const_pool) {
          const uint32_t s = spec.inst_const_slot[pc];
          r.recip = static_cast<uint64_t>(bound_consts_[s]);
          r.abs_d = static_cast<uint64_t>(bound_consts_[s + 1]);
          r.divisor = static_cast<int64_t>(
              bound_consts_[s + 2] != 0 ? (uint64_t{0} - r.abs_d) : r.abs_d);
        } else {
          r = spec.reciprocals[in.operand];
        }
        if (in.opcode == Op::kModInt64Const) {
          c = ModInterval(c, c.may_be_null, r.abs_d);
        } else {
          const auto [q0, q1] = std::minmax({r.Div(c.lo), r.Div(c.hi)});
          c = AbstractSlot::Range(c.may_be_null, q0, q1);
        }
        break;
      }
      default:
        return false;
    }
    if (fall) {
      edges.push_back({.target = pc + 1, .stk = std::move(stk)});
    }
  }
  return true;
}

namespace {

using ByteSpan = std::pair<const void*, size_t>;
using ColDesc = JitBranchlessProgram::Impl::CompiledColDesc;

// Lean proof:
//   lean/TinylambOpt/ResearchProofs/JitFrontiers/VectorMemory/
//     (ForwardCopy.DisjointDistance)
bool AnyInputHasNulls(span<const JitColumnInput> cols) noexcept {
  return std::ranges::any_of(cols, &JitColumnInput::has_nulls);
}

bool ByteSpansOverlap(const void* a, size_t an, const void* b,
                      size_t bn) noexcept {
  if (a == nullptr || b == nullptr || an == 0 || bn == 0) {
    return false;
  }
  const auto a0 = reinterpret_cast<uintptr_t>(a);
  const auto b0 = reinterpret_cast<uintptr_t>(b);
  return a0 < (b0 + bn) && b0 < (a0 + an);
}

bool ValidateRuntimeColumns(span<const EncSpec> encs,
                            span<const JitColumnInput> cols) noexcept {
  if (cols.size() != encs.size()) {
    return false;
  }
  for (size_t i = 0; i < cols.size(); ++i) {
    const auto& c = cols[i];
    const auto& e = encs[i];
    if (c.encoding != e.encoding || (!e.has_nulls && c.has_nulls) ||
        (c.has_nulls && c.nulls == nullptr) ||
        (c.encoding == Enc::kFlat && c.values == nullptr) ||
        (IsBitPacked(c.encoding) &&
         (c.bit_width != e.bit_width ||
          (c.bit_width > 0 && c.packed_codes == nullptr))) ||
        (c.encoding == Enc::kDictInt64 && c.dict_size > 0 &&
         c.dict_values == nullptr)) {
      return false;
    }
  }
  return true;
}

bool AnyColumnOverlaps(span<const JitColumnInput> cols, size_t count,
                       const void* p, size_t n) noexcept {
  return std::ranges::any_of(cols, [&](const JitColumnInput& c) {
    if (c.has_nulls && ByteSpansOverlap(c.nulls, count, p, n)) {
      return true;
    }
    if (c.encoding == Enc::kFlat) {
      return ByteSpansOverlap(c.values, count * sizeof(int64_t), p, n);
    }
    if (IsBitPacked(c.encoding) && c.bit_width > 0 &&
        ByteSpansOverlap(c.packed_codes,
                         ((count * size_t{c.bit_width}) + 7U) / 8U, p, n)) {
      return true;
    }
    return c.encoding == Enc::kDictInt64 && c.dict_size > 0 &&
           ByteSpansOverlap(c.dict_values,
                            size_t{c.dict_size} * sizeof(int64_t), p, n);
  });
}

bool OutputsDisjoint(span<const JitColumnInput> cols, size_t count,
                     span<const ByteSpan> outs) noexcept {
  for (size_t i = 0; i < outs.size(); ++i) {
    if (outs[i].first == nullptr ||
        AnyColumnOverlaps(cols, count, outs[i].first, outs[i].second)) {
      return false;
    }
    for (size_t j = i + 1; j < outs.size(); ++j) {
      if (ByteSpansOverlap(outs[i].first, outs[i].second, outs[j].first,
                           outs[j].second)) {
        return false;
      }
    }
  }
  return true;
}

void FillColDescs(span<const EncSpec> encs, span<const JitColumnInput> cols,
                  size_t off, bool any_nulls, ColDesc* out) noexcept {
  for (size_t i = 0; i < cols.size(); ++i) {
    const auto& c = cols[i];
    ColDesc& d = out[i] = {};
    if (c.encoding == Enc::kFlat) {
      d.data_ptr = c.values + off;
    } else {
      if (IsBitPacked(c.encoding) && c.bit_width > 0) {
        d.data_ptr = c.packed_codes + ((off * size_t{c.bit_width}) / 8U);
      }
      const bool is_dict = c.encoding == Enc::kDictInt64;
      if (is_dict) {
        d.dict_ptr = c.dict_size > 0 ? c.dict_values : &kDummyDictZero;
      }
      d.base_or_dict_size =
          is_dict ? static_cast<int64_t>(c.dict_size) : c.base_value;
    }
    if (any_nulls && encs[i].has_nulls) {
      d.nulls_ptr = c.has_nulls ? (c.nulls + off) : kZeroNullSlice.data();
    }
  }
}

template <typename SliceFn>
bool RunKernelSlices(span<const EncSpec> encs, span<const JitColumnInput> cols,
                     size_t count, bool any_nulls, SliceFn&& fn) {
  array<ColDesc, kMaxJitReferencedColumns> descs{};
  const size_t step = any_nulls ? kZeroNullSliceRows : count;
  for (size_t off = 0; off < count; off += step) {
    const size_t n = std::min(step, count - off);
    FillColDescs(encs, cols, off, any_nulls, descs.data());
    if (!fn(descs.data(), off, n)) {
      return false;
    }
  }
  return true;
}

template <typename Fn>
Fn ResolveBranchlessFn(const JitBranchlessProgram& prog,
                       JitBranchlessProgram::Impl* impl,
                       span<const JitColumnInput> cols, bool filter_only,
                       bool* any_nulls, bool* out_unchecked) {
  *any_nulls = AnyInputHasNulls(cols);
  const bool unchecked = prog.ProveOverflowFree(cols);
  SetOpt(out_unchecked, unchecked);
  return reinterpret_cast<Fn>(
      impl->EnsureVariant(*any_nulls, filter_only, !unchecked));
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
    SetOpt(out_has_any_null, false);
    SetOpt(out_used_unchecked, true);
    return true;
  }
  const array<ByteSpan, 2> outs{
      {{out_values, count * sizeof(int64_t)}, {out_nulls, count}}};
  if (!ValidateRuntimeColumns(impl_->spec.column_encodings, columns) ||
      !OutputsDisjoint(columns, count, outs)) {
    return false;
  }
  bool any_nulls = false;
  const auto fn = ResolveBranchlessFn<Impl::EvalFn>(
      *this, impl_.get(), columns, false, &any_nulls, out_used_unchecked);
  if (fn == nullptr) {
    return false;
  }
  const int64_t* pool = bound_consts_.empty() ? nullptr : bound_consts_.data();
  bool acc_null = false;
  const bool ok =
      RunKernelSlices(impl_->spec.column_encodings, columns, count, any_nulls,
                      [&](const ColDesc* d, size_t off, size_t n) {
                        uint8_t sn = 0, se = 0;
                        CallJit(fn, d, static_cast<uint64_t>(n), pool,
                                out_values + off, out_nulls + off, &sn, &se);
                        acc_null = acc_null || (sn != 0);
                        return se == 0;
                      });
  if (ok) {
    SetOpt(out_has_any_null, acc_null);
  }
  return ok;
}

TINYLAMB_JIT_CALL_BOUNDARY
bool JitBranchlessProgram::Filter(std::span<const JitColumnInput> columns,
                                  size_t count, uint8_t* out_keep,
                                  bool* out_used_unchecked) const {
  if (!impl_ || columns.size() != impl_->spec.referenced_columns.size()) {
    return false;
  }
  if (count == 0) {
    SetOpt(out_used_unchecked, true);
    return true;
  }
  if (!ValidateRuntimeColumns(impl_->spec.column_encodings, columns) ||
      AnyColumnOverlaps(columns, count, out_keep, count)) {
    return false;
  }
  bool any_nulls = false;
  const auto fn = ResolveBranchlessFn<Impl::FilterFn>(
      *this, impl_.get(), columns, true, &any_nulls, out_used_unchecked);
  if (fn == nullptr) {
    return false;
  }
  const int64_t* pool = bound_consts_.empty() ? nullptr : bound_consts_.data();
  return RunKernelSlices(
      impl_->spec.column_encodings, columns, count, any_nulls,
      [&](const ColDesc* d, size_t off, size_t n) {
        uint8_t se = 0;
        CallJit(fn, d, static_cast<uint64_t>(n), pool, out_keep + off, &se);
        return se == 0;
      });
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
    SetOpt(out_used_unchecked, true);
    return true;
  }
  if (!ValidateRuntimeColumns(impl_->spec.column_encodings, columns)) {
    return false;
  }
  bool any_nulls = false;
  const auto fn = ResolveBranchlessFn<Impl::FilterFn>(
      *this, impl_.get(), columns, true, &any_nulls, out_used_unchecked);
  if (fn == nullptr) {
    return false;
  }
  array<ColDesc, kMaxJitReferencedColumns> descs{};
  const int64_t* pool = bound_consts_.empty() ? nullptr : bound_consts_.data();
  constexpr size_t kBallotLanes = 64;
  array<uint8_t, kBallotLanes> keep{};
  // Lean proof:
  //   lean/TinylambOpt/ResearchProofs/JitFrontiers/PredicateBallots_All.lean
  //     (LimitBeforeFault, TrapBallot, MaskedTruth)
  for (size_t off = 0; off < count; off += kBallotLanes) {
    const size_t n = std::min(count - off, kBallotLanes);
    FillColDescs(impl_->spec.column_encodings, columns, off, any_nulls,
                 descs.data());
    uint8_t se = 0;
    fn(descs.data(), static_cast<uint64_t>(n), pool, keep.data(), &se);
    if (se != 0) {
      return false;
    }
    for (size_t i = 0; i < n; ++i) {
      if (keep[i] != 0) {
        *out_match_row = off + i;
        return true;
      }
    }
  }
  *out_match_row = count;
  return true;
}

// Stage-Wide Fused LLVM ORC JIT Module (`JitStageProgram`).
static_assert(sizeof(JitStageAggState) == 40 &&
              offsetof(JitStageAggState, value) == 0 &&
              offsetof(JitStageAggState, count) == 8 &&
              offsetof(JitStageAggState, overflow) == 16 &&
              offsetof(JitStageAggState, min_prefix) == 24 &&
              offsetof(JitStageAggState, max_prefix) == 32);

namespace {

using Agg = JitStageAggKind;
constexpr size_t kMaxStageOutputs = 32;
enum class StageMode : uint8_t { kFilterProject = 0, kFilterAggregate = 1 };

struct ValidatedStage {
  StageMode mode{StageMode::kFilterProject};
  optional<ValidatedProgram> predicate;
  vector<ValidatedProgram> exprs;
  vector<Agg> agg_kinds;
  vector<uint16_t> referenced_columns, pred_col_map;
  vector<EncSpec> column_encodings;
  vector<bool> col_used_in_pred;
  vector<vector<uint16_t>> expr_col_maps;
  std::string cache_key;
};

#ifdef TINYLAMB_HAS_LLVM
bool FinalizeStageColumnsAndKey(ValidatedStage* stage, const Schema& schema,
                                span<const EncSpec> schema_encs) {
  if (!schema_encs.empty() && schema_encs.size() != schema.ColumnCount()) {
    return false;
  }
  std::unordered_map<uint16_t, uint16_t> to_stage;
  auto reg = [&](const ValidatedProgram& p, bool in_pred,
                 vector<uint16_t>* out) {
    out->clear();
    out->reserve(p.referenced_columns.size());
    for (uint16_t col : p.referenced_columns) {
      auto [it, ins] = to_stage.try_emplace(
          col, static_cast<uint16_t>(stage->referenced_columns.size()));
      if (ins) {
        if (stage->referenced_columns.size() >= kMaxJitReferencedColumns) {
          return false;
        }
        stage->referenced_columns.push_back(col);
        stage->col_used_in_pred.push_back(in_pred);
      } else if (in_pred) {
        stage->col_used_in_pred[it->second] = true;
      }
      out->push_back(it->second);
    }
    return true;
  };
  if (stage->predicate && !reg(*stage->predicate, true, &stage->pred_col_map)) {
    return false;
  }
  stage->expr_col_maps.resize(stage->exprs.size());
  for (size_t j = 0; j < stage->exprs.size(); ++j) {
    if (!stage->exprs[j].instructions.empty() &&
        !reg(stage->exprs[j], false, &stage->expr_col_maps[j])) {
      return false;
    }
  }
  if (!ResolveColumnEncodings(stage->referenced_columns, schema_encs,
                              &stage->column_encodings)) {
    return false;
  }
  const bool is_fp = stage->mode == StageMode::kFilterProject;
  std::string key;
  key.reserve(256);
  key.append(is_fp ? "FP;" : "FA;");
  AppendColumnEncodingsKey(stage->referenced_columns.size(),
                           stage->column_encodings, &key);
  key.append(stage->predicate ? ";P=1;" : ";P=0;");
  if (stage->predicate) {
    AppendProgramInstructionsKey(*stage->predicate, stage->pred_col_map,
                                 nullptr, &key);
  }
  const size_t cnt = is_fp ? stage->exprs.size() : stage->agg_kinds.size();
  key.append((is_fp ? "|O=" : "|A=") + std::to_string(cnt) + ";");
  for (size_t i = 0; i < cnt; ++i) {
    const size_t tag = is_fp ? i : static_cast<size_t>(stage->agg_kinds[i]);
    key.append("#" + std::to_string(tag) + ":");
    if (is_fp || stage->agg_kinds[i] != Agg::kCountStar) {
      AppendProgramInstructionsKey(stage->exprs[i], stage->expr_col_maps[i],
                                   nullptr, &key);
    }
  }
  stage->cache_key = std::move(key);
  return true;
}
#endif  // TINYLAMB_HAS_LLVM

}  // namespace

struct JitStageProgram::Impl {
  using FilterProjectFn = uint8_t (*)(const ColDesc*, uint64_t, int64_t* const*,
                                      uint8_t* const*, uint8_t*, uint64_t*,
                                      uint32_t*);
  using FilterAggFn = uint8_t (*)(const ColDesc*, uint64_t, JitStageAggState*,
                                  uint64_t*);
#ifdef TINYLAMB_HAS_LLVM
  std::shared_ptr<const jit_detail::CompiledModuleHandle> jit;
#endif
  ValidatedStage spec;
  FilterProjectFn fp_nonnull{nullptr}, fp_nullable{nullptr};
  FilterAggFn fa_nonnull{nullptr}, fa_nullable{nullptr};
  double compile_ms{0.0};
};

#ifdef TINYLAMB_HAS_LLVM
namespace {

using StageImplPtr = std::shared_ptr<JitStageProgram::Impl>;
using StageCache = jit_detail::SingleflightJitCache<std::string, StageImplPtr>;
// NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
StageCache& stage_program_cache = *new StageCache(128, size_t{16} << 20);

llvm::MDNode* StageUnlikelyWeights(IrUnit& u) {
  return llvm::MDNode::get(*u.ctx,
                           {llvm::MDString::get(*u.ctx, "branch_weights"),
                            llvm::ConstantAsMetadata::get(u.I32(1)),
                            llvm::ConstantAsMetadata::get(u.I32(100000))});
}

vector<SsaLane> GatherExprLanes(span<const SsaLane> lanes,
                                span<const uint16_t> col_map) {
  vector<SsaLane> out;
  out.reserve(col_map.size());
  for (uint16_t i : col_map) {
    out.push_back(lanes[i]);
  }
  return out;
}

struct StageKernelFrame {
  LFn* inner_fn{nullptr};
  StageInputArgs in_args;
  Val* count{nullptr};
  vector<Val*> out_ptrs;
  OverflowIntrinsics ovf;
  llvm::MDNode* unlikely{nullptr};
  BB *entry{nullptr}, *loop{nullptr}, *pred_bb{nullptr},
      *pred_check_bb{nullptr}, *survive_bb{nullptr}, *latch_bb{nullptr},
      *exit_bb{nullptr}, *err_bb{nullptr};
  Phi* index{nullptr};
};

StageKernelFrame CreateStageFrame(IrUnit& u, const ValidatedStage& stage,
                                  bool nullable, size_t n_out,
                                  std::string_view outer_name) {
  StageKernelFrame f;
  f.inner_fn = CreateEncodedInnerKernelFn(
      u, stage.column_encodings, nullable, u.i8, 0, n_out, outer_name,
      &f.in_args, &f.count, nullptr, &f.out_ptrs);
  f.ovf = GetOverflowIntrinsics(u, true);
  f.unlikely = StageUnlikelyWeights(u);
  f.entry = u.BB(f.inner_fn, "entry");
  f.loop = u.BB(f.inner_fn, "loop");
  f.pred_bb = u.BB(f.inner_fn, "pred");
  if (stage.predicate) {
    f.pred_check_bb = u.BB(f.inner_fn, "pred_check");
  }
  f.survive_bb = u.BB(f.inner_fn, "survive");
  f.latch_bb = u.BB(f.inner_fn, "latch");
  f.exit_bb = u.BB(f.inner_fn, "exit");
  f.err_bb = u.BB(f.inner_fn, "err");
  u.b.SetInsertPoint(f.err_bb);
  u.b.CreateRet(u.b.getInt8(1));
  u.b.SetInsertPoint(f.entry);
  EmitCompressedBitpackBounds(u, stage.column_encodings, f.count, &f.in_args);
  return f;
}

template <typename BodyFn>
bool RunStageLoop(IrUnit& u, const ValidatedStage& stage, StageKernelFrame* f,
                  span<Val* const> inits, BodyFn&& body,
                  vector<Phi*>* out_phis) {
  const size_t k = stage.referenced_columns.size();
  const bool has_pred = stage.predicate.has_value();
  u.b.CreateBr(f->loop);
  u.b.SetInsertPoint(f->loop);
  f->index = u.b.CreatePHI(u.i64, 2, "index");
  f->index->addIncoming(u.I64(0), f->entry);
  vector<Phi*> phis(inits.size());
  for (size_t i = 0; i < inits.size(); ++i) {
    phis[i] = u.b.CreatePHI(inits[i]->getType(), 2);
    phis[i]->addIncoming(inits[i], f->entry);
  }
  u.b.CreateCondBr(u.Ult(f->index, f->count), f->pred_bb, f->exit_bb);

  vector<SsaLane> cols(k);
  auto load_subset = [&](bool pred_phase) {
    Val* err = u.b.getFalse();
    for (size_t c = 0; c < k; ++c) {
      if (pred_phase == (!has_pred || stage.col_used_in_pred[c])) {
        cols[c] = EmitLoadCompressedColumn(u, stage.column_encodings[c],
                                           f->in_args, c, f->index, &err);
      }
    }
    return err;
  };
  u.b.SetInsertPoint(f->pred_bb);
  Val* pred_err = load_subset(true);
  if (has_pred) {
    auto pr = EmitValidatedBytecodeExpr(
        u, *stage.predicate, GatherExprLanes(cols, stage.pred_col_map), true,
        f->ovf);
    if (!pr) {
      return false;
    }
    u.b.CreateCondBr(u.Or(pred_err, pr->second), f->err_bb, f->pred_check_bb,
                     f->unlikely);
    u.b.SetInsertPoint(f->pred_check_bb);
    Val* keep = u.And(u.Not(pr->first.is_null), u.Ne(pr->first.bits, u.I64(0)));
    u.b.CreateCondBr(keep, f->survive_bb, f->latch_bb);
  } else {
    u.b.CreateCondBr(pred_err, f->err_bb, f->survive_bb, f->unlikely);
  }

  u.b.SetInsertPoint(f->survive_bb);
  Val* surv_err = load_subset(false);
  BB* surv_end = nullptr;
  vector<Val*> nexts(inits.size(), nullptr);
  if (!body(phis, cols, surv_err, &surv_end, &nexts)) {
    return false;
  }
  u.b.SetInsertPoint(f->latch_bb);
  for (size_t i = 0; i < phis.size(); ++i) {
    Val* v = has_pred ? u.Phi2(phis[i]->getType(), phis[i], f->pred_check_bb,
                               nexts[i], surv_end)
                      : nexts[i];
    phis[i]->addIncoming(v, f->latch_bb);
  }
  f->index->addIncoming(u.Add(f->index, u.I64(1)), f->latch_bb);
  u.b.CreateBr(f->loop);
  u.b.SetInsertPoint(f->exit_bb);
  *out_phis = std::move(phis);
  return true;
}

bool EmitStageFilterProjectKernelPair(IrUnit& u, const ValidatedStage& stage,
                                      bool nullable,
                                      std::string_view outer_name) {
  const size_t m = stage.exprs.size();
  StageKernelFrame f =
      CreateStageFrame(u, stage, nullable, (m * 2) + 3, outer_name);
  Val *out_any = f.out_ptrs[m * 2], *out_cnt = f.out_ptrs[(m * 2) + 1],
      *out_sel = f.out_ptrs[(m * 2) + 2];
  Val* has_sel = u.Ne(out_sel, llvm::ConstantPointerNull::get(
                                   llvm::cast<llvm::PointerType>(u.ptr)));
  vector<Val*> inits(m + 1, u.b.getFalse());
  inits[0] = u.I64(0);
  vector<Phi*> phis;
  const bool ok = RunStageLoop(
      u, stage, &f, inits,
      [&](const vector<Phi*>& ps, span<const SsaLane> cols, Val* serr,
          BB** surv_end, vector<Val*>* nexts) {
        vector<SsaLane> lanes(m);
        for (size_t j = 0; j < m; ++j) {
          auto r = EmitValidatedBytecodeExpr(
              u, stage.exprs[j], GatherExprLanes(cols, stage.expr_col_maps[j]),
              true, f.ovf);
          if (!r) {
            return false;
          }
          lanes[j] = r->first;
          serr = u.Or(serr, r->second);
        }
        BB *store_bb = u.BB(f.inner_fn, "store"),
           *sel_bb = u.BB(f.inner_fn, "store_sel"),
           *done_bb = u.BB(f.inner_fn, "store_done");
        u.b.CreateCondBr(serr, f.err_bb, store_bb, f.unlikely);
        u.b.SetInsertPoint(store_bb);
        for (size_t j = 0; j < m; ++j) {
          u.StoreAt(u.i64, lanes[j].bits, f.out_ptrs[j], ps[0]);
          u.StoreAt(u.i8, u.Z8(lanes[j].is_null), f.out_ptrs[m + j], ps[0]);
          (*nexts)[j + 1] = u.Or(ps[j + 1], lanes[j].is_null);
        }
        u.b.CreateCondBr(has_sel, sel_bb, done_bb);
        u.b.SetInsertPoint(sel_bb);
        u.StoreAt(u.i32, u.b.CreateTrunc(f.index, u.i32), out_sel, ps[0]);
        u.b.CreateBr(done_bb);
        u.b.SetInsertPoint(done_bb);
        (*nexts)[0] = u.Add(ps[0], u.I64(1));
        u.b.CreateBr(f.latch_bb);
        *surv_end = done_bb;
        return true;
      },
      &phis);
  if (!ok) {
    return false;
  }
  u.Store(phis[0], out_cnt);
  for (size_t j = 0; j < m; ++j) {
    u.StoreAt(u.i8, u.Z8(phis[j + 1]), out_any, u.I64(j));
  }
  u.b.CreateRet(u.b.getInt8(0));
  EmitEncodedOuterTrampoline(
      u, stage.column_encodings, nullable, u.i8, 5, outer_name, f.inner_fn,
      [&](LFn::arg_iterator it, LFn::arg_iterator end, vector<Val*>* args) {
        Val *av = it++, *an = it++;
        for (Val* arr : {av, an}) {
          for (size_t j = 0; j < m; ++j) {
            args->push_back(u.LoadAt(u.ptr, arr, u.I64(j)));
          }
        }
        ForwardArgs(it, end, args);
      });
  return true;
}

bool EmitStageFilterAggKernelPair(IrUnit& u, const ValidatedStage& stage,
                                  bool nullable, std::string_view outer_name) {
  static constexpr array<unsigned, 4> kFields{0, 1, 4, 5};
  auto* st_ty = llvm::StructType::get(
      *u.ctx,
      {u.i64, u.i64, u.i8, llvm::ArrayType::get(u.i8, 7), u.i64, u.i64});
  const size_t na = stage.agg_kinds.size();
  const bool has_sum = std::ranges::find(stage.agg_kinds, Agg::kSumInt64) !=
                       stage.agg_kinds.end();
  StageKernelFrame f = CreateStageFrame(u, stage, nullable, 2, outer_name);
  Val *states = f.out_ptrs[0], *out_sel = f.out_ptrs[1];
  auto fptr = [&](size_t a, unsigned fld) {
    return u.b.CreateGEP(st_ty, states, {u.I64(a), u.I32(fld)});
  };
  vector<size_t> base(na);
  vector<Val*> inits{u.I64(0)};
  for (size_t a = 0; a < na; ++a) {
    base[a] = inits.size();
    const size_t nf = stage.agg_kinds[a] == Agg::kSumInt64 ? 4 : 2;
    for (size_t s = 0; s < nf; ++s) {
      inits.push_back(u.b.CreateLoad(u.i64, fptr(a, kFields[s])));
    }
  }
  vector<Phi*> phis;
  const bool ok = RunStageLoop(
      u, stage, &f, inits,
      [&](const vector<Phi*>& ps, span<const SsaLane> cols, Val* serr,
          BB** surv_end, vector<Val*>* nexts) {
        vector<Val*> ovf_flags(na, nullptr);
        Val* any_ovf = u.b.getFalse();
        for (size_t a = 0; a < na; ++a) {
          const Agg kind = stage.agg_kinds[a];
          const size_t b = base[a];
          if (kind == Agg::kCountStar) {
            (*nexts)[b] = u.Add(ps[b], u.I64(1));
            (*nexts)[b + 1] = u.Add(ps[b + 1], u.I64(1));
            continue;
          }
          auto r = EmitValidatedBytecodeExpr(
              u, stage.exprs[a], GatherExprLanes(cols, stage.expr_col_maps[a]),
              true, f.ovf);
          if (!r) {
            return false;
          }
          serr = u.Or(serr, r->second);
          const SsaLane& ln = r->first;
          Val *nn = u.Not(ln.is_null), *inc = u.Z64(nn);
          (*nexts)[b + 1] = u.Add(ps[b + 1], inc);
          if (kind == Agg::kCountExpr) {
            (*nexts)[b] = u.Add(ps[b], inc);
          } else if (kind == Agg::kSumInt64) {
            auto [sv, so] = EmitOvf(u, f.ovf.sadd, ps[b], ln.bits);
            ovf_flags[a] = u.And(nn, so);
            any_ovf = u.Or(any_ovf, ovf_flags[a]);
            Val* upd = u.Sel(nn, sv, ps[b]);
            (*nexts)[b] = upd;
            (*nexts)[b + 2] = u.Sel(u.Slt(upd, ps[b + 2]), upd, ps[b + 2]);
            (*nexts)[b + 3] = u.Sel(u.Sgt(upd, ps[b + 3]), upd, ps[b + 3]);
          } else {
            Val* better = kind == Agg::kMinInt64 ? u.Slt(ln.bits, ps[b])
                                                 : u.Sgt(ln.bits, ps[b]);
            Val* take = u.And(nn, u.Or(u.Eq(ps[b + 1], u.I64(0)), better));
            (*nexts)[b] = u.Sel(take, ln.bits, ps[b]);
          }
        }
        (*nexts)[0] = u.Add(ps[0], u.I64(1));
        if (!has_sum) {
          u.b.CreateCondBr(serr, f.err_bb, f.latch_bb, f.unlikely);
          *surv_end = f.survive_bb;
          return true;
        }
        BB *chk = u.BB(f.inner_fn, "sum_check"),
           *ovf_bb = u.BB(f.inner_fn, "sum_ovf");
        u.b.CreateCondBr(serr, f.err_bb, chk, f.unlikely);
        u.b.SetInsertPoint(chk);
        u.b.CreateCondBr(any_ovf, ovf_bb, f.latch_bb, f.unlikely);
        u.b.SetInsertPoint(ovf_bb);
        for (size_t a = 0; a < na; ++a) {
          if (ovf_flags[a] != nullptr) {
            u.Store(u.Z8(ovf_flags[a]), fptr(a, 2));
          }
        }
        u.b.CreateRet(u.b.getInt8(1));
        *surv_end = chk;
        return true;
      },
      &phis);
  if (!ok) {
    return false;
  }
  for (size_t a = 0; a < na; ++a) {
    const size_t nf = stage.agg_kinds[a] == Agg::kSumInt64 ? 4 : 2;
    for (size_t s = 0; s < nf; ++s) {
      u.Store(phis[base[a] + s], fptr(a, kFields[s]));
    }
  }
  u.Store(phis[0], out_sel);
  u.b.CreateRet(u.b.getInt8(0));
  EmitEncodedOuterTrampoline(u, stage.column_encodings, nullable, u.i8, 2,
                             outer_name, f.inner_fn, ForwardArgs);
  return true;
}

bool InitStagePredicate(ValidatedStage* stage, const BytecodeProgram* pred,
                        const Schema& schema, span<const EncSpec> encs) {
  if (pred == nullptr) {
    return true;
  }
  stage->predicate = ValidateForBranchlessJit(*pred, schema, encs);
  return stage->predicate.has_value();
}

template <typename FnPtr, typename EmitPairFn>
std::pair<StageImplPtr, vector<uint16_t>> CompileStageModule(
    ValidatedStage stage, const Schema& schema, span<const EncSpec> encs,
    const char* mod, EmitPairFn&& emit_pair,
    FnPtr JitStageProgram::Impl::* nn_slot,
    FnPtr JitStageProgram::Impl::* nl_slot) {
  if (!FinalizeStageColumnsAndKey(&stage, schema, encs)) {
    return {nullptr, {}};
  }
  // Capture per-query schema column offsets before cache lookup (a hit may
  // return a shared canonicalized Impl from a schema with different indices).
  vector<uint16_t> refs = stage.referenced_columns;
  const std::string key = stage.cache_key;
  auto impl = stage_program_cache.GetOrCompile(
      key,
      [&]() -> StageImplPtr {
        InitializeLlvm();
        const auto t0 = Clock::now();
        const std::string nn = std::string(mod) + "_nonnull";
        const std::string nl = std::string(mod) + "_nullable";
        IrUnit u(mod);
        if (!emit_pair(u, stage, false, nn) || !emit_pair(u, stage, true, nl)) {
          return nullptr;
        }
        auto jit = u.Compile(mod);
        auto fn_nn = jit ? jit->Lookup<FnPtr>(nn) : nullptr;
        auto fn_nl = jit ? jit->Lookup<FnPtr>(nl) : nullptr;
        if (fn_nn == nullptr || fn_nl == nullptr) {
          return nullptr;
        }
        auto out = std::make_shared<JitStageProgram::Impl>();
        out->jit = std::move(jit);
        out.get()->*nn_slot = fn_nn;
        out.get()->*nl_slot = fn_nl;
        out->spec = std::move(stage);
        out->compile_ms = ElapsedMs(t0);
        return out;
      },
      [](const StageImplPtr& p) {
        return p->jit ? p->jit->ChargedBytes() : 0;
      });
  return {std::move(impl), std::move(refs)};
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
  ValidatedStage stage;
  stage.mode = StageMode::kFilterProject;
  if (outputs.empty() || outputs.size() > kMaxStageOutputs ||
      !InitStagePredicate(&stage, predicate, schema, column_encodings)) {
    return std::nullopt;
  }
  stage.exprs.reserve(outputs.size());
  for (const BytecodeProgram& p : outputs) {
    auto v = ValidateForBranchlessJit(p, schema, column_encodings);
    if (!v) {
      return std::nullopt;
    }
    stage.exprs.push_back(std::move(*v));
  }
  auto [impl, refs] = CompileStageModule(
      std::move(stage), schema, column_encodings, "tinylamb_stage_fp",
      EmitStageFilterProjectKernelPair, &Impl::fp_nonnull, &Impl::fp_nullable);
  return impl ? optional(JitStageProgram(std::move(impl), std::move(refs)))
              : std::nullopt;
#endif
}

std::optional<JitStageProgram> JitStageProgram::TryCompileFilterProject(
    const Expression& predicate, std::span<const Expression> outputs,
    const Schema& schema,
    std::span<const JitColumnEncodingSpec> column_encodings) {
  if (outputs.empty() || outputs.size() > kMaxStageOutputs) {
    return std::nullopt;
  }
  optional<BytecodeProgram> pred_bc;
  if (predicate) {
    pred_bc = BytecodeCompiler::Compile(predicate, schema);
    if (!pred_bc) {
      return std::nullopt;
    }
  }
  vector<BytecodeProgram> out_bcs;
  out_bcs.reserve(outputs.size());
  for (const Expression& expr : outputs) {
    auto bc = expr ? BytecodeCompiler::Compile(expr, schema) : std::nullopt;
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
  ValidatedStage stage;
  stage.mode = StageMode::kFilterAggregate;
  if (aggregates.empty() || aggregates.size() > kMaxStageOutputs ||
      !InitStagePredicate(&stage, predicate, schema, column_encodings)) {
    return std::nullopt;
  }
  stage.agg_kinds.reserve(aggregates.size());
  stage.exprs.reserve(aggregates.size());
  for (const JitStageAggSpec& agg : aggregates) {
    stage.agg_kinds.push_back(agg.kind);
    if (agg.kind == Agg::kCountStar) {
      stage.exprs.emplace_back();
      continue;
    }
    auto v = agg.expr != nullptr
                 ? ValidateForBranchlessJit(*agg.expr, schema, column_encodings)
                 : std::nullopt;
    if (!v) {
      return std::nullopt;
    }
    stage.exprs.push_back(std::move(*v));
  }
  auto [impl, refs] = CompileStageModule(
      std::move(stage), schema, column_encodings, "tinylamb_stage_fa",
      EmitStageFilterAggKernelPair, &Impl::fa_nonnull, &Impl::fa_nullable);
  return impl ? optional(JitStageProgram(std::move(impl), std::move(refs)))
              : std::nullopt;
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
  if (kind == Agg::kCountStar || kind == Agg::kCountExpr) {
    int64_t next = 0;
    if (__builtin_add_overflow(dst->value, src.value, &next)) {
      dst->overflow = 1;
      return false;
    }
    dst->value = next;
    dst->count += src.count;
    return true;
  }
  if (src.count == 0) {
    return true;
  }
  if (kind == Agg::kSumInt64) {
    if (dst->count == 0) {
      *dst = src;
      return true;
    }
    int64_t next = 0, nmin = 0, nmax = 0;
    if (__builtin_add_overflow(dst->value, src.min_prefix, &nmin) ||
        __builtin_add_overflow(dst->value, src.max_prefix, &nmax) ||
        __builtin_add_overflow(dst->value, src.value, &next)) {
      dst->overflow = 1;
      return false;
    }
    dst->min_prefix = std::min(dst->min_prefix, nmin);
    dst->max_prefix = std::max(dst->max_prefix, nmax);
    dst->value = next;
    dst->count += src.count;
    return true;
  }
  if (kind == Agg::kMinInt64 || kind == Agg::kMaxInt64) {
    const bool take = kind == Agg::kMinInt64 ? (src.value < dst->value)
                                             : (src.value > dst->value);
    if (dst->count == 0 || take) {
      dst->value = src.value;
    }
    dst->count += src.count;
    return true;
  }
  return false;
}

const std::vector<uint16_t>& JitStageProgram::ReferencedColumns()
    const noexcept {
  return referenced_columns_;
}
const std::vector<JitColumnEncodingSpec>& JitStageProgram::ColumnEncodings()
    const noexcept {
  static const vector<EncSpec> kEmpty;
  return impl_ ? impl_->spec.column_encodings : kEmpty;
}
size_t JitStageProgram::OutputCount() const noexcept {
  return !impl_ ? 0
         : impl_->spec.mode == StageMode::kFilterProject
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
    std::ranges::fill(out_any_nulls, uint8_t{0});
    return true;
  }
  if (!ValidateRuntimeColumns(impl_->spec.column_encodings, columns) ||
      (out_selected_indices != nullptr &&
       count > std::numeric_limits<uint32_t>::max())) {
    return false;
  }
  array<ByteSpan, (kMaxStageOutputs * 2) + 1> outs{};
  size_t n_outs = 0;
  for (size_t j = 0; j < m; ++j) {
    outs[n_outs++] = {out_values[j], count * sizeof(int64_t)};
    outs[n_outs++] = {out_nulls[j], count};
  }
  if (out_selected_indices != nullptr) {
    outs[n_outs++] = {out_selected_indices, count * sizeof(uint32_t)};
  }
  if (!OutputsDisjoint(columns, count, span(outs).first(n_outs))) {
    return false;
  }

  const bool any_nulls = AnyInputHasNulls(columns);
  auto fn = any_nulls ? impl_->fp_nullable : impl_->fp_nonnull;
  size_t total_out = 0;
  array<uint8_t, kMaxStageOutputs> any_acc{}, s_any{};
  array<int64_t*, kMaxStageOutputs> s_vals{};
  array<uint8_t*, kMaxStageOutputs> s_nulls{};
  const bool ok = RunKernelSlices(
      impl_->spec.column_encodings, columns, count, any_nulls,
      [&](const ColDesc* d, size_t off, size_t n) {
        for (size_t j = 0; j < m; ++j) {
          s_vals[j] = out_values[j] + total_out;
          s_nulls[j] = out_nulls[j] + total_out;
        }
        uint32_t* s_sel = out_selected_indices != nullptr
                              ? out_selected_indices + total_out
                              : nullptr;
        uint64_t written = 0;
        if (CallJit(fn, d, static_cast<uint64_t>(n), s_vals.data(),
                    s_nulls.data(), s_any.data(), &written, s_sel) != 0) {
          return false;
        }
        if (s_sel != nullptr && off > 0) {
          const auto base = static_cast<uint32_t>(off);
          for (uint64_t i = 0; i < written; ++i) {
            s_sel[i] += base;
          }
        }
        total_out += static_cast<size_t>(written);
        for (size_t j = 0; j < m; ++j) {
          any_acc[j] |= s_any[j];
        }
        return true;
      });
  if (!ok) {
    return false;
  }
  *out_count = total_out;
  std::copy_n(any_acc.data(), out_any_nulls.size(), out_any_nulls.data());
  return true;
}

TINYLAMB_JIT_CALL_BOUNDARY
bool JitStageProgram::ExecuteFilterAggregate(
    std::span<const JitColumnInput> columns, size_t count,
    std::span<JitStageAggState> states, uint64_t* out_selected_rows) const {
  if (!impl_ || impl_->spec.mode != StageMode::kFilterAggregate) {
    return false;
  }
  const size_t na = impl_->spec.agg_kinds.size();
  if (columns.size() != impl_->spec.referenced_columns.size() ||
      states.size() != na) {
    return false;
  }
  if (count == 0) {
    SetOpt(out_selected_rows, uint64_t{0});
    return true;
  }
  if (!ValidateRuntimeColumns(impl_->spec.column_encodings, columns) ||
      std::ranges::any_of(states,
                          [](const auto& s) { return s.overflow != 0; })) {
    return false;
  }
  const bool any_nulls = AnyInputHasNulls(columns);
  auto fn = any_nulls ? impl_->fa_nullable : impl_->fa_nonnull;
  // Stage into a stack copy so faults leave `states` untouched except overflow.
  array<JitStageAggState, kMaxStageOutputs> work{};
  std::copy_n(states.data(), na, work.data());
  uint64_t total_sel = 0;
  const bool ok =
      RunKernelSlices(impl_->spec.column_encodings, columns, count, any_nulls,
                      [&](const ColDesc* d, size_t, size_t n) {
                        uint64_t s_sel = 0;
                        if (CallJit(fn, d, static_cast<uint64_t>(n),
                                    work.data(), &s_sel) != 0) {
                          for (size_t a = 0; a < na; ++a) {
                            if (work[a].overflow != 0) {
                              states[a].overflow = 1;
                            }
                          }
                          return false;
                        }
                        total_sel += s_sel;
                        return true;
                      });
  if (!ok) {
    return false;
  }
  std::copy_n(work.data(), na, states.data());
  SetOpt(out_selected_rows, total_sel);
  return true;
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
  const unsigned long long v = std::strtoull(raw, &end, 10);
  return (errno != 0 || end == raw || *end != '\0' || !std::in_range<size_t>(v))
             ? fallback
             : static_cast<size_t>(v);
}
}  // namespace

size_t JitDefaultThresholdRows() noexcept {
  return ParseJitRowThresholdEnv("TINYLAMB_JIT_THRESHOLD_ROWS", 65'536);
}
size_t JitEarlyPromotionRows() noexcept {
  return ParseJitRowThresholdEnv("TINYLAMB_JIT_EARLY_PROMOTION_ROWS", 16'384);
}

}  // namespace tinylamb

#ifdef __clang__
#pragma clang diagnostic pop
#endif
