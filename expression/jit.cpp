/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/jit.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cerrno>
#include <chrono>
#include <cmath>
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
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/join_hash.hpp"
#include "common/literal_like_pattern.hpp"
#include "common/log_message.hpp"
#include "common/platform/int128_conversion.hpp"
#include "common/platform/process.hpp"
#include "common/value_type.hpp"
#include "expression/bytecode.hpp"
#include "expression/data_chunk.hpp"
#include "expression/jit_runtime.hpp"
#include "type/date.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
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
namespace {
#ifdef TINYLAMB_HAS_LLVM
namespace fs = std::filesystem;
using std::make_unique;
using std::pair;
using std::string;
using std::unique_ptr;
using std::vector;
inline constexpr auto kRelaxed = std::memory_order_relaxed;
#endif
struct CachedEnvBool {
  const char* name;
  // Packed atomic state: (observed_gen << 1) | (truthy ? 1 : 0).
  std::atomic<uint64_t> state{0};
  explicit constexpr CachedEnvBool(const char* n) noexcept : name(n) {}
  [[nodiscard]] bool Get() noexcept {
    uint64_t gen = platform::EnvGeneration(),
             snap = state.load(std::memory_order_acquire);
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
#ifdef TINYLAMB_HAS_LLVM
CachedEnvBool g_disable_jit_opt_env{"TINYLAMB_JIT_DISABLE_OPT"};
template <typename T>
bool OkOrConsume(llvm::Expected<T>& exp) {
  if (exp) {
    return true;
  }
  llvm::consumeError(exp.takeError());
  return false;
}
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
  if (!OkOrConsume(target)) {
    return;
  }
#if LLVM_VERSION_MAJOR >= 18
  target->setCodeGenOptLevel(llvm::CodeGenOptLevel::Aggressive);
#else
  target->setCodeGenOptLevel(llvm::CodeGenOpt::Aggressive);
#endif
  auto tm = target->createTargetMachine();
  if (!OkOrConsume(tm)) {
    return;
  }
  data_layout_ = (*tm)->createDataLayout();
  target_triple_ = target->getTargetTriple().str();
  cpu_ = target->getCPU();
  features_ = target->getFeatures().getString();
  auto jit =
      llvm::orc::LLJITBuilder().setJITTargetMachineBuilder(*target).create();
  if (!OkOrConsume(jit)) {
    return;
  }
  jtmb_ =
      std::make_unique<llvm::orc::JITTargetMachineBuilder>(std::move(*target));
  jit_ = std::move(*jit);
}
std::shared_ptr<const CompiledModuleHandle> SharedOrcJitEngine::CompileModule(
    unique_ptr<llvm::Module> module, unique_ptr<llvm::LLVMContext> context,
    std::string_view dump_tag) {
  if (!jit_ || !jtmb_ || !module || !context) {
    return nullptr;
  }
  auto machine = jtmb_->createTargetMachine();
  if (!OkOrConsume(machine)) {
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
  const uint64_t seq = module_seq_.fetch_add(1, kRelaxed);
  string dump_prefix;
  if (const char* dir = platform::GetEnv("TINYLAMB_JIT_DUMP_DIR")) {
    std::error_code err;
    fs::create_directories(dir, err);
    if (!err) {
      dump_prefix =
          (fs::path(dir) / (string(dump_tag.empty() ? "jit" : dump_tag) + "-" +
                            std::to_string(seq)))
              .string();
      llvm::raw_fd_ostream ir(dump_prefix + ".ll", err);
      if (!err) {
        module->print(ir, nullptr);
      }
    }
  }
  const string suffix = "$tl" + std::to_string(seq);
  vector<pair<string, string>> exported;
  for (auto& fn : *module) {
    if (!fn.isDeclaration() && fn.hasExternalLinkage()) {
      string orig = fn.getName().str();
      string mangled = orig + suffix;
      fn.setName(mangled);
      exported.emplace_back(orig, mangled);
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
  auto obj_buf = make_unique<llvm::SmallVectorMemoryBuffer>(
      std::move(obj_vec), "tl_jit_obj_" + std::to_string(seq), false);
  llvm::orc::ResourceTrackerSP rt;
  vector<pair<string, void*>> resolved;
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
  total_compiles_.fetch_add(1, kRelaxed);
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
// ORC machine code lacks Clang UBSan's function-type header before entry.
#ifdef __clang__
#define TINYLAMB_JIT_CALL_BOUNDARY __attribute__((no_sanitize("function")))
#else
#define TINYLAMB_JIT_CALL_BOUNDARY
#endif

namespace {
using std::array;
using std::optional;
using std::pair;
using std::shared_ptr;
using std::span;
using std::string;
using std::string_view;
using std::vector;
using BO = BinaryOperation;
using UO = UnaryOperation;
using Op = BytecodeOp;
using Enc = JitColumnEncoding;
using EncSpec = JitColumnEncodingSpec;
using ColIn = JitColumnInput;
using Agg = JitStageAggKind;
using AggSpec = JitStageAggSpec;
using AggState = JitStageAggState;
using i128 = platform::Int128;
using OptK = optional<JitInt64Kernels>;
using OptB = optional<JitBranchlessProgram>;
using OptS = optional<JitStageProgram>;
using Clock = std::chrono::steady_clock;
constexpr int64_t kI64Min = std::numeric_limits<int64_t>::min();
constexpr int64_t kI64Max = std::numeric_limits<int64_t>::max();
constexpr size_t kMaxJitCols = 32, kMaxStageOutputs = 32,
                 kZeroNullSliceRows = 4096;
alignas(64) constexpr array<uint8_t, kZeroNullSliceRows> kZeroNullSlice{};
constexpr int64_t kDummyDictZero = 0;
inline constexpr auto kRelaxed = std::memory_order_relaxed;
template <typename T>
constexpr uint64_t U64(T v) noexcept {
  return static_cast<uint64_t>(v);
}
template <typename T>
inline string Str(T v) {
  if constexpr (std::is_enum_v<T>) {
    return std::to_string(static_cast<uint32_t>(v));
  } else {
    return std::to_string(v);
  }
}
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
template <typename Fn, typename... Args>
TINYLAMB_JIT_CALL_BOUNDARY decltype(auto) CallJit(Fn fn, Args&&... args) {
  return fn(std::forward<Args>(args)...);
}
}  // namespace
void UnpackNullBitmapToBytes(span<const uint64_t> bitmap, size_t count,
                             uint8_t* out_bytes) noexcept {
  static constexpr auto kLut = []() consteval {
    array<array<uint8_t, 8>, 256> lut{};
    for (uint32_t m = 0; m < 256; ++m) {
      for (uint32_t b = 0; b < 8; ++b) {
        lut[m][b] = static_cast<uint8_t>((m >> b) & 1U);
      }
    }
    return lut;
  }();
  for (size_t w = 0, nw = (count + 63U) / 64U; w < nw; ++w) {
    const uint64_t word = w < bitmap.size() ? bitmap[w] : 0ULL;
    const size_t n = std::min<size_t>(64, count - (w * 64));
    uint8_t* dst = out_bytes + (w * 64);
    if (n == 64 && (word == 0ULL || word == ~0ULL)) {
      std::memset(dst, word == 0ULL ? 0 : 1, 64);
      continue;
    }
    size_t b = 0;
    for (; b + 8 <= n; b += 8) {
      std::memcpy(dst + b, kLut[(word >> b) & 0xFFULL].data(), 8);
    }
    for (; b < n; ++b) {
      dst[b] = static_cast<uint8_t>((word >> b) & 1ULL);
    }
  }
}
struct JitInt64Kernels::Impl {
  static OptK Wrap(shared_ptr<Impl> p) {
    return p ? OptK(JitInt64Kernels(std::move(p))) : std::nullopt;
  }
#ifdef TINYLAMB_HAS_LLVM
  shared_ptr<const jit_detail::CompiledModuleHandle> jit;
#endif
  FilterFn filter{nullptr};
  ProjectionFn projection{nullptr};
  FilterHashProbeFn filter_hash_probe{nullptr};
  ProjectionCheckedFn projection_checked{nullptr};
  double compile_ms{0};
};
#ifdef TINYLAMB_HAS_LLVM
namespace {
using jit_detail::IrUnit;
namespace Intr = llvm::Intrinsic;
using BB = llvm::BasicBlock;
using LFn = llvm::Function;
using Phi = llvm::PHINode;
using Ty = llvm::Type;
using Val = llvm::Value;
using KernelImplPtr = shared_ptr<JitInt64Kernels::Impl>;
using Int64KernelCache =
    jit_detail::SingleflightJitCache<uint32_t, KernelImplPtr>;
inline double ElapsedMs(Clock::time_point t0) noexcept {
  return std::chrono::duration<double, std::milli>(Clock::now() - t0).count();
}
inline uint64_t ElapsedNs(Clock::time_point t0) noexcept {
  return U64(
      std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - t0)
          .count());
}
inline void Br(IrUnit& u, BB* bb) { u.b.CreateBr(bb); }
inline void CBr(IrUnit& u, Val* c, BB* t, BB* f, llvm::MDNode* w = nullptr) {
  u.b.CreateCondBr(c, t, f, w);
}
inline void SetIP(IrUnit& u, BB* bb) { u.b.SetInsertPoint(bb); }
inline Val* Gep(IrUnit& u, Ty* t, Val* p, llvm::ArrayRef<Val*> idx) {
  return u.b.CreateGEP(t, p, idx);
}
inline Val* Z128(IrUnit& u, Val* v) { return u.b.CreateZExt(v, u.i128); }
inline void RetV(IrUnit& u) { u.b.CreateRetVoid(); }
inline void Ret(IrUnit& u, Val* v) { u.b.CreateRet(v); }
inline Val* I8(IrUnit& u, uint8_t v) { return u.b.getInt8(v); }
inline Val* BFalse(IrUnit& u) { return u.b.getFalse(); }
inline Val* BTrue(IrUnit& u) { return u.b.getTrue(); }
Int64KernelCache& Int64KernelsCache() {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const cache = new Int64KernelCache(64, size_t{4} << 20);
  return *cache;
}
constexpr uint32_t KKey(uint8_t k, uint8_t op = 0, uint8_t f = 0) noexcept {
  return (uint32_t{k} << 16U) | (uint32_t{op} << 8U) | f;
}
void InitializeLlvm() { (void)jit_detail::SharedOrcJitEngine::Global(); }
optional<llvm::CmpInst::Predicate> CmpPred(BO op) noexcept {
  using P = llvm::CmpInst;
  static constexpr array<P::Predicate, 6> kP{P::ICMP_EQ,  P::ICMP_NE,
                                             P::ICMP_SLT, P::ICMP_SLE,
                                             P::ICMP_SGT, P::ICMP_SGE};
  return IsComparison(op) ? optional(kP[static_cast<size_t>(op) -
                                        static_cast<size_t>(BO::kEquals)])
                          : std::nullopt;
}
pair<Val*, Val*> EmitOvf(IrUnit& u, Intr::ID id, Val* a, Val* b) {
  auto* p = u.b.CreateCall(u.Intrinsic(id, {u.i64}), {a, b});
  return {u.b.CreateExtractValue(p, 0), u.b.CreateExtractValue(p, 1)};
}
template <typename FnPtr, typename BuildFn>
OptK CompileInt64Kernel(uint32_t key, const char* sym,
                        FnPtr JitInt64Kernels::Impl::* slot, BuildFn&& build_fn,
                        const char* mod = nullptr) {
  return JitInt64Kernels::Impl::Wrap(Int64KernelsCache().GetOrCompile(
      key,
      [&]() -> KernelImplPtr {
        InitializeLlvm();
        const auto t0 = Clock::now();
        IrUnit u(mod ? mod : sym);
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
      }));
}
template <auto Slot>
OptK CompileProjT(uint8_t kind, const char* sym, bool checked) {
  return CompileInt64Kernel(KKey(kind), sym, Slot, [&](IrUnit& u) {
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
    auto body = [&](Val* i, const auto& acc) -> vector<Val*> {
      Val* v = u.LoadAt(u.i64, in, i);
      if (!checked) {
        u.StoreAt(u.i64, u.Add(u.Mul(v, mul), add), out, i);
        return {};
      }
      auto [mv, mo] = EmitOvf(u, Intr::smul_with_overflow, v, mul);
      auto [av, ao] = EmitOvf(u, Intr::sadd_with_overflow, mv, add);
      u.StoreAt(u.i64, av, out, i);
      return {u.Or(acc[0], mo), u.Or(acc[1], ao)};
    };
    auto res =
        u.ForLoop(fn, u.I64(0), cnt, u.I64(1),
                  vector<Val*>(checked ? 2 : 0, BFalse(u)), nullptr, "p", body);
    if (checked) {
      u.Store(u.Z8(res[0]), fn->getArg(5));
      u.Store(u.Z8(res[1]), fn->getArg(6));
    }
    RetV(u);
  });
}
void BuildFilterHashProbe(IrUnit& u, llvm::CmpInst::Predicate pred) {
  auto* fn = u.CreateFn(
      u.i64,
      {u.ptr, u.ptr, u.i64, u.i64, u.ptr, u.ptr, u.i64, u.ptr, u.ptr, u.ptr},
      "tinylamb_filter_hash_probe");
  Val *flt = fn->getArg(0), *keys = fn->getArg(1), *cnt = fn->getArg(2),
      *cst = fn->getArg(3), *heads = fn->getArg(4), *skeys = fn->getArg(5),
      *mask = fn->getArg(6), *cur = fn->getArg(7), *orow = fn->getArg(8),
      *acc = fn->getArg(9), *z = u.I64(0), *one = u.I64(1), *w8 = u.I64(8),
      *empty = u.I64(UINT64_MAX);
  auto *entry = u.Entry(fn), *loop = u.BB(fn, "ml"), *rf = u.BB(fn, "rf"),
       *tw = u.BB(fn, "tw"), *cv = u.BB(fn, "cv"), *ct = u.BB(fn, "ct"),
       *hk = u.BB(fn, "hk"), *sl = u.BB(fn, "sl"), *tk = u.BB(fn, "tk"),
       *coll = u.BB(fn, "co"), *done = u.BB(fn, "dn");
  Val* packed = u.Load(u.i64, cur);
  Val *init_end = u.LShr(packed, w8), *init_pend = u.And(packed, u.I64(255));
  Br(u, loop);
  SetIP(u, loop);
  auto *bend = u.b.CreatePHI(u.i64, 4), *pend = u.b.CreatePHI(u.i64, 4),
       *kept = u.b.CreatePHI(u.i64, 4);
  auto inc = [&](Val* e, Val* p, Val* k, BB* from) {
    bend->addIncoming(e, from);
    pend->addIncoming(p, from);
    kept->addIncoming(k, from);
  };
  inc(init_end, init_pend, z, entry);
  CBr(u, u.Ne(pend, z), hk, rf);
  SetIP(u, rf);
  CBr(u, u.Ult(bend, cnt), tw, done);
  SetIP(u, tw);
  CBr(u, u.b.CreateICmpUGE(u.Sub(cnt, bend), w8), cv, ct);
  SetIP(u, cv);
  auto icmp = [&](auto p, Val* a, Val* b) { return u.b.CreateICmp(p, a, b); };
  auto* v8 = llvm::FixedVectorType::get(u.i64, 8);
  Val* pv = icmp(pred, u.Load(v8, Gep(u, u.i64, flt, bend), 8),
                 u.b.CreateVectorSplat(8, cst));
  inc(u.Add(bend, w8), u.Z64(u.b.CreateBitCast(pv, u.i8)), kept, cv);
  Br(u, loop);
  SetIP(u, ct);
  Val* s_ok = icmp(pred, u.LoadAt(u.i64, flt, bend), cst);
  inc(u.Add(bend, one), u.Sel(s_ok, u.I64(128), z), kept, ct);
  Br(u, loop);
  SetIP(u, hk);
  Val *row = u.Sub(bend, u.Sub(w8, u.Cttz(pend))),
      *rem = u.And(pend, u.Sub(pend, one)), *nkept = u.Add(kept, one),
      *key = u.LoadAt(u.i64, keys, row);
  Val* h = u.Mul(key, u.I64(kJoinHashMultiplier1));
  h = u.Mul(u.Xor(h, u.LShr(h, u.I64(kJoinHashShift1))),
            u.I64(kJoinHashMultiplier2));
  h = u.Xor(h, u.LShr(h, u.I64(kJoinHashShift2)));
  Val* init_slot = u.And(h, mask);
  Br(u, sl);
  SetIP(u, sl);
  auto* slot = u.b.CreatePHI(u.i64, 2);
  slot->addIncoming(init_slot, hk);
  Val* head = u.LoadAt(u.i64, heads, slot);
  inc(bend, rem, nkept, sl);
  CBr(u, u.Eq(head, empty), loop, tk);
  SetIP(u, tk);
  CBr(u, u.Eq(u.LoadAt(u.i64, skeys, slot), key), done, coll);
  SetIP(u, coll);
  slot->addIncoming(u.And(u.Add(slot, one), mask), coll);
  Br(u, sl);
  SetIP(u, done);
  auto p2 = [&](Val* a, Val* b) { return u.Phi2(u.i64, a, rf, b, tk); };
  Val *d_rem = p2(z, rem), *d_row = p2(cnt, row), *d_kept = p2(kept, nkept),
      *d_head = p2(empty, head);
  u.Store(u.Or(u.Shl(bend, w8), d_rem), cur);
  u.Store(d_row, orow);
  u.Store(d_kept, acc);
  Ret(u, d_head);
}
}  // namespace
#endif
JitInt64Kernels::JitInt64Kernels(shared_ptr<Impl> impl)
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
OptK JitInt64Kernels::CompileFilter(BO) { return std::nullopt; }
OptK JitInt64Kernels::CompileProjection() { return std::nullopt; }
OptK JitInt64Kernels::CompileFilterHashProbe(BO) { return std::nullopt; }
OptK JitInt64Kernels::CompileProjectionChecked() { return std::nullopt; }
#else
OptK JitInt64Kernels::CompileFilter(BO op) {
  const auto pred = CmpPred(op);
  if (!pred) {
    return std::nullopt;
  }
  return CompileInt64Kernel(
      KKey(0, static_cast<uint8_t>(op)), "tinylamb_filter", &Impl::filter,
      [pr = *pred](IrUnit& u) {
        auto* fn = u.CreateFn(u.void_ty, {u.ptr, u.ptr, u.i64, u.i64},
                              "tinylamb_filter", LFn::ExternalLinkage, {0, 1});
        u.Entry(fn);
        auto body = [&](Val* i, const auto&) -> vector<Val*> {
          Val* b = u.b.CreateICmp(pr, u.LoadAt(u.i64, fn->getArg(0), i),
                                  fn->getArg(3));
          u.StoreAt(u.i8, u.Z8(b), fn->getArg(1), i);
          return {};
        };
        (void)u.ForLoop(fn, u.I64(0), fn->getArg(2), u.I64(1), {}, nullptr, "f",
                        body);
        RetV(u);
      });
}
OptK JitInt64Kernels::CompileProjection() {
  return CompileProjT<&Impl::projection>(1, "tinylamb_project", false);
}
OptK JitInt64Kernels::CompileProjectionChecked() {
  return CompileProjT<&Impl::projection_checked>(6, "tinylamb_project_checked",
                                                 true);
}
// Lean model: TinylambOpt.FilterHashProbe.
OptK JitInt64Kernels::CompileFilterHashProbe(BO op) {
  const auto pred = CmpPred(op);
  if (sizeof(size_t) != sizeof(uint64_t) ||
      std::endian::native != std::endian::little || !pred) {
    return std::nullopt;
  }
  return CompileInt64Kernel(
      KKey(5, static_cast<uint8_t>(op)), "tinylamb_filter_hash_probe",
      &Impl::filter_hash_probe,
      [pr = *pred](IrUnit& u) { BuildFilterHashProbe(u, pr); },
      "filter_hash_probe");
}
#endif  // TINYLAMB_HAS_LLVM
TINYLAMB_JIT_CALL_BOUNDARY
void JitInt64Kernels::Filter(const int64_t* input, uint8_t* output,
                             size_t count, int64_t constant) const {
  CHECK_MSG(impl_ && impl_->filter, "not a filter kernel");
  impl_->filter(input, output, U64(count), constant);
}
TINYLAMB_JIT_CALL_BOUNDARY
void JitInt64Kernels::Project(const int64_t* input, int64_t* output,
                              size_t count, int64_t multiplier,
                              int64_t addend) const {
  CHECK_MSG(impl_ && impl_->projection, "not a projection kernel");
  impl_->projection(input, output, U64(count), multiplier, addend);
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
  impl_->projection_checked(input, output, U64(count), multiplier, addend, &mo,
                            &ao);
  SetOpt(multiply_overflowed, mo != 0);
  SetOpt(add_overflowed, ao != 0);
}
double JitInt64Kernels::CompileMilliseconds() const {
  return impl_ ? impl_->compile_ms : 0.0;
}

// Proof-backed General Branchless Bytecode JIT (`JitBranchlessProgram`).
namespace {
alignas(64) std::atomic<size_t> g_fast_compose_stencil_hits{0};
alignas(64) std::atomic<size_t> g_fast_compose_stencil_misses{0};
struct DictVarcharPred {
  uint16_t dense_slot{0};
  BO op{BO::kEquals};
  string pattern;
};
struct ValidatedProgram {
  static constexpr size_t kUnreached = std::numeric_limits<size_t>::max();
  vector<BytecodeInstruction> instructions;
  vector<Value> constants;
  vector<CastSpec> casts;
  vector<Int64RangeSpec> int64_ranges;
  vector<ReciprocalDivModSpec> reciprocals;
  vector<uint16_t> referenced_columns, inst_dense_col;
  vector<uint8_t> col_is_double;
  vector<DictVarcharPred> dict_varchar_preds;
  vector<EncSpec> column_encodings;
  vector<size_t> depths;
  ValueType result_type{ValueType::kInt64};
  bool has_fallible_ops{false}, has_double_ops{false}, use_const_pool{false};
  vector<uint32_t> inst_const_slot;
  vector<int64_t> bound_consts;
  string cache_key;
};
#ifdef TINYLAMB_HAS_LLVM
bool InternColumn(std::unordered_map<uint16_t, uint16_t>& map,
                  vector<uint16_t>& refs, uint16_t col, uint16_t* out_idx,
                  bool* inserted = nullptr) {
  auto [it, ins] = map.try_emplace(col, static_cast<uint16_t>(refs.size()));
  if (ins) {
    if (refs.size() >= kMaxJitCols) {
      return false;
    }
    refs.push_back(col);
  }
  *out_idx = it->second;
  SetOpt(inserted, ins);
  return true;
}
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
                              string* key) {
  key->append("cols=" + Str(col_count) + ";enc=");
  for (size_t i = 0; i < encs.size(); ++i) {
    if (i > 0) {
      key->push_back(',');
    }
    key->append(Str(encs[i].encoding) + ":" + Str(encs[i].bit_width) + ":" +
                (encs[i].has_nulls ? '1' : '0'));
  }
}
void AppendProgramInstructionsKey(const ValidatedProgram& prog,
                                  span<const uint16_t> col_map,
                                  ValidatedProgram* bind, string* key) {
  using enum Op;
  auto slot = [&](size_t pc, std::initializer_list<int64_t> vals) {
    const auto idx = static_cast<uint32_t>(bind->bound_consts.size());
    bind->inst_const_slot[pc] = idx;
    bind->bound_consts.insert(bind->bound_consts.end(), vals);
    return "P" + Str(idx);
  };
  for (size_t pc = 0; pc < prog.instructions.size(); ++pc) {
    if (prog.depths[pc] == ValidatedProgram::kUnreached) {
      continue;
    }
    const auto& in = prog.instructions[pc];
    const Op op = in.opcode;
    key->append(Str(pc) + "@" + Str(op) + ":");
    if (op == kLoadColumn) {
      key->append(Str(col_map.empty() ? prog.inst_dense_col[pc]
                                      : col_map[prog.inst_dense_col[pc]]));
    } else if (op == kLoadConstant) {
      const Value& c = prog.constants[in.operand];
      if (c.IsNull()) {
        key->append("N");
      } else if (c.type == ValueType::kDouble) {
        const auto bits = std::bit_cast<int64_t>(c.value.double_value);
        key->append(bind != nullptr ? ("D" + slot(pc, {bits}))
                                    : ("D" + Str(U64(bits))));
      } else if (c.type == ValueType::kDate) {
        const int64_t d = c.DateDays();
        key->append(bind != nullptr ? ("T" + slot(pc, {d})) : ("T" + Str(d)));
      } else {
        key->append(bind != nullptr ? slot(pc, {c.value.int_value})
                                    : ("I" + Str(c.value.int_value)));
      }
    } else if (op == kInt64InRange) {
      const auto& r = prog.int64_ranges[in.operand];
      key->append(
          "R" +
          (bind != nullptr
               ? slot(pc, {r.lo, static_cast<int64_t>(U64(r.hi) - U64(r.lo))})
               : (Str(r.lo) + "," + Str(r.hi))));
    } else if (op == kDivInt64Const || op == kModInt64Const) {
      const auto& r = prog.reciprocals[in.operand];
      key->push_back(op == kDivInt64Const ? 'D' : 'M');
      key->append(bind != nullptr ? slot(pc, {static_cast<int64_t>(r.recip),
                                              static_cast<int64_t>(r.abs_d),
                                              r.divisor < 0 ? 1 : 0})
                                  : Str(r.divisor));
    } else if (op == kBinaryInt64 || op == kBinaryDate || op == kBinaryDouble ||
               op == kUnaryInt64 || op == kUnaryDouble) {
      key->append(
          (op == kBinaryInt64 || op == kBinaryDate || op == kBinaryDouble)
              ? Str(in.binary)
              : Str(in.unary));
    } else if (op == kExtractDatePart) {
      key->append("E" + Str(in.operand));
    } else if (op == kCast) {
      key->append("C" + Str(prog.casts[in.operand].target_value_type));
    } else if (op == kBinaryVarchar) {
      key->append("V" + Str(in.binary) + "@" +
                  Str(col_map.empty() ? prog.inst_dense_col[pc]
                                      : col_map[prog.inst_dense_col[pc]]));
    } else if (op == kJump || op == kJumpIfNotNull) {
      key->append(Str(in.jump_target));
    } else if (op == kJumpIfFalse || op == kJumpIfTrue) {
      key->append(Str(in.jump_target) + "," + Str(in.operand));
    } else if (op == kPop || op == kDup) {
      key->append(Str(in.operand));
    }
    key->push_back(';');
  }
}
bool IsSupportedBranchlessBinary(BO op) noexcept {
  return op <= BO::kMultiply || op == BO::kModulo || IsComparison(op) ||
         (op >= BO::kIsDistinctFrom && op <= BO::kXor);
}
bool IsSupportedBranchlessUnary(UO op) noexcept {
  using enum UO;
  static constexpr array<UO, 9> kOk{kMinus,      kIsNull,    kIsNotNull,
                                    kIsTrue,     kIsNotTrue, kIsFalse,
                                    kIsNotFalse, kNot,       kBitwiseNot};
  return std::ranges::find(kOk, op) != kOk.end();
}
bool IsSupportedBranchlessDoubleBinary(BO op) noexcept {
  return op == BO::kAdd || op == BO::kSubtract || op == BO::kMultiply ||
         op == BO::kDivide || IsComparison(op);
}
bool IsSupportedBranchlessDoubleUnary(UO op) noexcept {
  return op == UO::kMinus || op == UO::kIsNull || op == UO::kIsNotNull;
}
bool IsSupportedDictVarcharBinary(BO op) noexcept {
  return IsComparison(op) || op == BO::kLike || op == BO::kNotLike;
}
// Static Bytecode DAG & Stack-Depth Verifier (`ValidStackDepths`,
// `stepInst_forward` in `lean/TinylambOpt/BranchlessJitCodegen.lean`).
optional<ValidatedProgram> ValidateForBranchlessJit(
    const BytecodeProgram& program, const Schema& schema,
    span<const EncSpec> schema_encs, bool allow_dict_varchar = false) {
  using enum Op;
  const ValueType rt = program.ResultType();
  if ((rt != ValueType::kInt64 && rt != ValueType::kDate &&
       rt != ValueType::kDouble) ||
      program.Instructions().empty() ||
      (!schema_encs.empty() && schema_encs.size() != schema.ColumnCount())) {
    return std::nullopt;
  }
  ValidatedProgram out;
  out.result_type = rt;
  out.instructions = program.Instructions();
  out.constants = program.Constants();
  out.casts = program.Casts();
  out.int64_ranges = program.Int64Ranges();
  out.reciprocals = program.Reciprocals();
  const size_t n = out.instructions.size();
  out.inst_dense_col.assign(n, std::numeric_limits<uint16_t>::max());
  out.use_const_pool = JitBranchlessProgram::IsFastComposeEnabled();
  out.inst_const_slot.assign(n, 0);
  auto& depths = out.depths;
  depths.assign(n + 1, ValidatedProgram::kUnreached);
  depths[0] = 0;
  enum class SlotKind : uint8_t {
    kNull = 0,
    kInt = 1,
    kDate = 2,
    kDouble = 3,
    kVarcharCol = 4,
    kVarcharConst = 5,
  };
  struct SlotInfo {
    SlotKind kind{SlotKind::kNull};
    uint16_t aux{0};
  };
  vector<vector<SlotInfo>> slot_kinds(n + 1);
  auto is_int_or_date = [](SlotKind k) noexcept {
    return k == SlotKind::kNull || k == SlotKind::kInt || k == SlotKind::kDate;
  };
  auto is_numeric = [](SlotKind k) noexcept {
    return k == SlotKind::kNull || k == SlotKind::kInt ||
           k == SlotKind::kDouble;
  };
  auto prop = [&](size_t tgt, const vector<SlotInfo>& sk) {
    if (tgt > n) {
      return false;
    }
    if (depths[tgt] == ValidatedProgram::kUnreached) {
      depths[tgt] = sk.size();
      slot_kinds[tgt] = sk;
      return true;
    }
    if (depths[tgt] != sk.size()) {
      return false;
    }
    auto& dst = slot_kinds[tgt];
    for (size_t i = 0; i < sk.size(); ++i) {
      if (dst[i].kind == SlotKind::kNull) {
        dst[i] = sk[i];
      } else if (sk[i].kind != SlotKind::kNull &&
                 (dst[i].kind != sk[i].kind || dst[i].aux != sk[i].aux)) {
        if ((dst[i].kind == SlotKind::kInt &&
             sk[i].kind == SlotKind::kDouble) ||
            (dst[i].kind == SlotKind::kDouble &&
             sk[i].kind == SlotKind::kInt)) {
          dst[i] = {SlotKind::kDouble, 0};
        } else {
          return false;
        }
      }
    }
    return true;
  };
  std::unordered_map<uint16_t, uint16_t> col_to_dense;
  for (size_t pc = 0; pc < n; ++pc) {
    const auto& in = out.instructions[pc];
    const Op op = in.opcode;
    const size_t d = depths[pc];
    const bool live = d != ValidatedProgram::kUnreached;
    vector<SlotInfo> cur = live ? slot_kinds[pc] : vector<SlotInfo>{};
    bool ok = false;
    if (op == kLoadColumn && in.operand < schema.ColumnCount()) {
      const Column& c = schema.GetColumn(in.operand);
      const bool is_int = (c.Type() == ValueType::kInt64 && !c.IsUnsigned());
      const bool is_date = (c.Type() == ValueType::kDate);
      const bool is_dbl = (c.Type() == ValueType::kDouble);
      const bool is_vc =
          (allow_dict_varchar && c.Type() == ValueType::kVarChar &&
           c.GetCollation() == 0);
      if (is_vc) {
        if (!live) {
          ok = true;
        } else {
          cur.push_back(
              {SlotKind::kVarcharCol, static_cast<uint16_t>(in.operand)});
          ok = prop(pc + 1, cur);
        }
      } else {
        bool ins = false;
        if ((is_int || is_date || is_dbl) &&
            InternColumn(col_to_dense, out.referenced_columns, in.operand,
                         &out.inst_dense_col[pc], &ins)) {
          if (ins) {
            out.col_is_double.push_back(is_dbl ? 1U : 0U);
          }
          if (is_dbl) {
            out.has_double_ops = true;
          }
          if (!live) {
            ok = true;
          } else {
            cur.push_back({is_dbl
                               ? SlotKind::kDouble
                               : (is_date ? SlotKind::kDate : SlotKind::kInt),
                           0});
            ok = prop(pc + 1, cur);
          }
        }
      }
    } else if (op == kLoadConstant && in.operand < out.constants.size()) {
      const Value& c = out.constants[in.operand];
      const bool is_null = c.IsNull();
      const bool is_int =
          !is_null && c.type == ValueType::kInt64 && !c.IsUnsigned();
      const bool is_date = !is_null && c.type == ValueType::kDate;
      const bool is_dbl = !is_null && c.type == ValueType::kDouble;
      const bool is_vc = !is_null && allow_dict_varchar &&
                         c.type == ValueType::kVarChar &&
                         !c.IsCaseInsensitive();
      if (is_null || is_int || is_date || is_dbl || is_vc) {
        if (is_dbl) {
          out.has_double_ops = true;
        }
        if (!live) {
          ok = true;
        } else {
          SlotInfo si{SlotKind::kNull, 0};
          if (is_int) {
            si.kind = SlotKind::kInt;
          } else if (is_date) {
            si.kind = SlotKind::kDate;
          } else if (is_dbl) {
            si.kind = SlotKind::kDouble;
          } else if (is_vc) {
            si = {SlotKind::kVarcharConst, static_cast<uint16_t>(in.operand)};
          }
          cur.push_back(si);
          ok = prop(pc + 1, cur);
        }
      }
    } else if (op == kBinaryVarchar && allow_dict_varchar && in.operand == 0 &&
               IsSupportedDictVarcharBinary(in.binary)) {
      if (!live) {
        ok = true;
      } else if (d >= 2 && cur[d - 2].kind == SlotKind::kVarcharCol &&
                 cur[d - 1].kind == SlotKind::kVarcharConst) {
        const uint16_t schema_col = cur[d - 2].aux;
        const Value& vc = out.constants[cur[d - 1].aux];
        const std::string_view pat = vc.value.varchar_value;
        const bool is_like =
            (in.binary == BO::kLike || in.binary == BO::kNotLike);
        if ((!is_like || !HasTrailingUnescapedBackslash(pat)) &&
            out.referenced_columns.size() < kMaxJitCols) {
          const auto dense =
              static_cast<uint16_t>(out.referenced_columns.size());
          out.referenced_columns.push_back(schema_col);
          out.col_is_double.push_back(0U);
          out.dict_varchar_preds.push_back({dense, in.binary, string(pat)});
          out.inst_dense_col[pc] = dense;
          out.has_double_ops = true;
          out.use_const_pool = false;
          cur.pop_back();
          cur.back() = {SlotKind::kInt, 0};
          ok = prop(pc + 1, cur);
        }
      }
    } else if (op == kExtractDatePart && in.operand <= 2) {
      out.has_fallible_ops = true;
      out.has_double_ops = true;
      if (!live) {
        ok = true;
      } else if (d >= 1 && (cur.back().kind == SlotKind::kDate ||
                            cur.back().kind == SlotKind::kNull)) {
        cur.back() = {SlotKind::kInt, 0};
        ok = prop(pc + 1, cur);
      }
    } else if (op == kCast && in.operand < out.casts.size() &&
               out.casts[in.operand].target_value_type == ValueType::kDouble) {
      out.has_double_ops = true;
      if (!live) {
        ok = true;
      } else if (d >= 1 && is_numeric(cur.back().kind)) {
        cur.back() = {SlotKind::kDouble, 0};
        ok = prop(pc + 1, cur);
      }
    } else if (op == kBinaryInt64 || op == kBinaryDate) {
      if (op == kBinaryInt64) {
        out.has_fallible_ops = true;
      }
      const bool op_ok =
          op == kBinaryInt64
              ? IsSupportedBranchlessBinary(in.binary)
              : (IsComparison(in.binary) || in.binary == BO::kIsDistinctFrom ||
                 in.binary == BO::kIsNotDistinctFrom);
      if (op_ok) {
        if (!live) {
          ok = true;
        } else if (d >= 2 && is_int_or_date(cur[d - 2].kind) &&
                   is_int_or_date(cur[d - 1].kind)) {
          cur.pop_back();
          cur.back() = {SlotKind::kInt, 0};
          ok = prop(pc + 1, cur);
        }
      }
    } else if (op == kBinaryDouble) {
      out.has_double_ops = true;
      if (!IsComparison(in.binary)) {
        out.has_fallible_ops = true;
      }
      if (IsSupportedBranchlessDoubleBinary(in.binary)) {
        if (!live) {
          ok = true;
        } else if (d >= 2 && is_numeric(cur[d - 2].kind) &&
                   is_numeric(cur[d - 1].kind)) {
          cur.pop_back();
          cur.back() = {
              IsComparison(in.binary) ? SlotKind::kInt : SlotKind::kDouble, 0};
          ok = prop(pc + 1, cur);
        }
      }
    } else if (op == kUnaryInt64) {
      out.has_fallible_ops |= (in.unary == UO::kMinus);
      if (IsSupportedBranchlessUnary(in.unary)) {
        if (!live) {
          ok = true;
        } else if (d >= 1 && is_int_or_date(cur.back().kind)) {
          cur.back() = {SlotKind::kInt, 0};
          ok = prop(pc + 1, cur);
        }
      }
    } else if (op == kUnaryDouble) {
      out.has_double_ops = true;
      if (IsSupportedBranchlessDoubleUnary(in.unary)) {
        if (!live) {
          ok = true;
        } else if (d >= 1 && is_numeric(cur.back().kind)) {
          cur.back() = {
              (in.unary == UO::kMinus) ? SlotKind::kDouble : SlotKind::kInt, 0};
          ok = prop(pc + 1, cur);
        }
      }
    } else if (op == kAbs) {
      out.has_fallible_ops = true;
      if (!live) {
        ok = true;
      } else if (d >= 1 && is_int_or_date(cur.back().kind)) {
        cur.back() = {SlotKind::kInt, 0};
        ok = prop(pc + 1, cur);
      }
    } else if (op == kInt64InRange && in.operand < out.int64_ranges.size()) {
      const auto& r = out.int64_ranges[in.operand];
      if ((r.expected_type == ValueType::kInt64 ||
           r.expected_type == ValueType::kDate) &&
          r.lo <= r.hi) {
        if (!live) {
          ok = true;
        } else if (d >= 1 && is_int_or_date(cur.back().kind)) {
          cur.back() = {SlotKind::kInt, 0};
          ok = prop(pc + 1, cur);
        }
      }
    } else if ((op == kDivInt64Const || op == kModInt64Const) &&
               in.operand < out.reciprocals.size()) {
      const auto& r = out.reciprocals[in.operand];
      if (r.abs_d >= 2 && r.divisor != 0 && r.divisor != 1 && r.divisor != -1) {
        if (!live) {
          ok = true;
        } else if (d >= 1 && is_int_or_date(cur.back().kind)) {
          cur.back() = {SlotKind::kInt, 0};
          ok = prop(pc + 1, cur);
        }
      }
    } else if (op == kPop || op == kDup) {
      if (!live) {
        ok = true;
      } else if (d >= size_t{in.operand} + 1) {
        if (op == kPop) {
          cur.erase(cur.end() - 1 - static_cast<std::ptrdiff_t>(in.operand));
        } else {
          cur.push_back(cur[cur.size() - 1 - in.operand]);
        }
        ok = prop(pc + 1, cur);
      }
    } else if (op == kJump || op == kJumpIfFalse || op == kJumpIfTrue ||
               op == kJumpIfNotNull) {
      out.has_fallible_ops |=
          (op == kJumpIfFalse || op == kJumpIfTrue) && in.operand != 0;
      const size_t jt = pc + static_cast<size_t>(in.jump_target);
      if (in.jump_target >= 1 && jt <= n) {
        if (!live) {
          ok = true;
        } else if (op == kJump) {
          ok = prop(jt, cur);
        } else if (d >= 1 && cur.back().kind != SlotKind::kVarcharCol &&
                   cur.back().kind != SlotKind::kVarcharConst &&
                   ((op != kJumpIfFalse && op != kJumpIfTrue) ||
                    cur.back().kind != SlotKind::kDouble)) {
          ok = prop(jt, cur) && prop(pc + 1, cur);
        }
      }
    }
    if (!ok) {
      return std::nullopt;
    }
  }
  if (depths[n] != 1 || slot_kinds[n][0].kind == SlotKind::kVarcharCol ||
      slot_kinds[n][0].kind == SlotKind::kVarcharConst ||
      !ResolveColumnEncodings(out.referenced_columns, schema_encs,
                              &out.column_encodings)) {
    return std::nullopt;
  }
  for (const auto& dp : out.dict_varchar_preds) {
    out.column_encodings[dp.dense_slot] =
        EncSpec{.encoding = Enc::kDictInt64, .bit_width = 8, .has_nulls = true};
  }
  // Lean: SpecializationCache (BoundComparison_UnusedScale/CompileOnce/Subst).
  string& k = out.cache_key;
  k.reserve((n * 12) + (out.column_encodings.size() * 8) + 64);
  k.append(out.use_const_pool ? "fc=1;" : "fc=0;");
  k.append("rt=" + Str(out.result_type) + ";dt=");
  for (uint8_t is_d : out.col_is_double) {
    k.push_back(is_d != 0 ? '1' : '0');
  }
  k.push_back(';');
  AppendColumnEncodingsKey(out.referenced_columns.size(), out.column_encodings,
                           &k);
  k.push_back(';');
  AppendProgramInstructionsKey(out, {}, out.use_const_pool ? &out : nullptr,
                               &k);
  return out;
}
#endif  // TINYLAMB_HAS_LLVM
template <typename T>
void ApplyStackMove(Op op, uint32_t operand, vector<T>& stk) {
  if (op == Op::kPop) {
    stk.erase(stk.end() - 1 - static_cast<std::ptrdiff_t>(operand));
  } else {
    stk.push_back(stk[stk.size() - 1 - operand]);
  }
}
pair<int64_t, uint64_t> ResolveInRangeSpec(const ValidatedProgram& spec,
                                           size_t pc,
                                           span<const int64_t> bound) {
  if (!bound.empty()) {
    const uint32_t s = spec.inst_const_slot[pc];
    return {bound[s], U64(bound[s + 1])};
  }
  const auto& r = spec.int64_ranges[spec.instructions[pc].operand];
  return {r.lo, U64(r.hi) - U64(r.lo)};
}
ReciprocalDivModSpec ResolveRecipSpec(const ValidatedProgram& spec, size_t pc,
                                      span<const int64_t> bound) {
  if (bound.empty()) {
    return spec.reciprocals[spec.instructions[pc].operand];
  }
  const uint32_t s = spec.inst_const_slot[pc];
  const uint64_t ad = U64(bound[s + 1]);
  return {.divisor =
              static_cast<int64_t>(bound[s + 2] != 0 ? (uint64_t{0} - ad) : ad),
          .abs_d = ad,
          .recip = U64(bound[s])};
}
template <typename Edge, typename MatchFn>
void DrainEdgesForPc(vector<Edge>& edges, size_t pc, MatchFn&& on_match) {
  size_t keep = 0;
  for (size_t i = 0; i < edges.size(); ++i) {
    if (edges[i].target != pc) {
      if (keep != i) {
        edges[keep] = std::move(edges[i]);
      }
      ++keep;
    } else {
      on_match(edges[i]);
    }
  }
  edges.resize(keep);
}
// Interval abstract domain for ZoneMap-guided overflow-check elimination.
// Lean: BranchlessJitCodegen (zonemap_interval_{mul_4corners,add_sub_abs_neg}).
struct AbstractSlot {
  bool may_be_nonnull{false}, may_be_null{true};
  int64_t lo{0}, hi{0};
  constexpr AbstractSlot() = default;
  constexpr AbstractSlot(bool nn, bool nl, int64_t l, int64_t h) noexcept
      : may_be_nonnull(nn), may_be_null(nl), lo(l), hi(h) {}
  static constexpr AbstractSlot Null() noexcept { return {}; }
  static constexpr AbstractSlot Const(int64_t v, bool nl = false) noexcept {
    return {true, nl, v, v};
  }
  static constexpr AbstractSlot Range(bool nl, int64_t l, int64_t h) noexcept {
    return {true, nl, l, h};
  }
  static constexpr AbstractSlot Bool(bool t, bool f, bool nl = false) noexcept {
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
AbstractSlot ColumnInterval(const ColIn& col) noexcept {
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
  const auto b = static_cast<int64_t>(
      std::min<uint64_t>(max_div > 0 ? max_div - 1 : 0, U64(kI64Max)));
  return AbstractSlot::Range(nl, c.lo < 0 ? -b : 0, c.hi > 0 ? b : 0);
}
bool EvalUnaryInterval(UO op, AbstractSlot* s) noexcept {
  using enum UO;
  using S = AbstractSlot;
  const S c = *s;
  if (op == kIsNull || op == kIsNotNull) {
    const bool isn = op == kIsNull;
    *s = S::Bool(!(isn ? c.may_be_nonnull : c.may_be_null),
                 !(isn ? c.may_be_null : c.may_be_nonnull));
    return true;
  }
  if (op != kMinus && op != kBitwiseNot && op != kNot) {
    *s = S::Bool(false, false);
    return true;
  }
  if (!c.may_be_nonnull) {
    return true;
  }
  if (op == kMinus) {
    if (c.lo == kI64Min) {
      return false;
    }
    *s = S::Range(c.may_be_null, -c.hi, -c.lo);
  } else {
    *s = op == kBitwiseNot ? S::Range(c.may_be_null, ~c.hi, ~c.lo)
                           : S::Bool(c.lo == 0 && c.hi == 0,
                                     c.lo > 0 || c.hi < 0, c.may_be_null);
  }
  return true;
}
bool EvalBinaryInterval(BO op, const AbstractSlot& l, const AbstractSlot& r,
                        AbstractSlot* out) noexcept {
  using enum BO;
  using S = AbstractSlot;
  const bool nl = l.may_be_null || r.may_be_null;
  if (op == kIsDistinctFrom || op == kIsNotDistinctFrom) {
    *out = S::Bool(false, false);
    return true;
  }
  if (!(l.may_be_nonnull && r.may_be_nonnull) && op <= kGreaterThanEquals) {
    *out = S::Null();
    return true;
  }
  auto set_r = [&](i128 lo, i128 hi) {
    if (!FitsI64(lo) || !FitsI64(hi)) {
      return false;
    }
    *out = S::Range(nl, static_cast<int64_t>(lo), static_cast<int64_t>(hi));
    return true;
  };
  if (op == kAdd || op == kSubtract) {
    const bool add = op == kAdd;
    return set_r(i128{l.lo} + (add ? i128{r.lo} : -i128{r.hi}),
                 i128{l.hi} + (add ? i128{r.hi} : -i128{r.lo}));
  }
  if (op == kMultiply) {
    const auto [mn, mx] = std::minmax({i128{l.lo} * r.lo, i128{l.lo} * r.hi,
                                       i128{l.hi} * r.lo, i128{l.hi} * r.hi});
    return set_r(mn, mx);
  }
  if (op == kModulo) {
    if ((r.lo <= 0 && 0 <= r.hi) ||
        (l.lo == kI64Min && r.lo <= -1 && -1 <= r.hi)) {
      return false;
    }
    auto absu = [](int64_t v) {
      return v < 0 ? (uint64_t{0} - U64(v)) : U64(v);
    };
    *out = ModInterval(l, nl, std::max(absu(r.lo), absu(r.hi)));
    return true;
  }
  if (op == kEquals || op == kNotEquals) {
    const bool eq = l.lo == l.hi && r.lo == r.hi && l.lo == r.lo,
               neq = l.hi < r.lo || r.hi < l.lo;
    *out = op == kEquals ? S::Bool(eq, neq, nl) : S::Bool(neq, eq, nl);
    return true;
  }
  if (IsComparison(op)) {
    // Lean: RelationalGuards (Goal_CorrelatedSub_FoldCompare, DeadEdge).
    const bool strict = op == kLessThan || op == kGreaterThan,
               flip = op == kGreaterThan || op == kGreaterThanEquals;
    const S &a = flip ? r : l, &b = flip ? l : r;
    *out = S::Bool(strict ? a.hi < b.lo : a.hi <= b.lo,
                   strict ? a.lo >= b.hi : a.lo > b.hi, nl);
    return true;
  }
  *out = S::Bool(false, false, nl);
  return true;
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
#ifdef TINYLAMB_HAS_LLVM
  alignas(64) array<std::mutex, 8> variant_mu_;
#endif
  std::atomic<uint64_t> compile_ns_{0};
  std::atomic<size_t> compiled_variants_{0}, charged_bytes_{4096};
  array<std::atomic<void*>, 8> variant_fns_{};
#ifdef TINYLAMB_HAS_LLVM
  array<shared_ptr<const jit_detail::CompiledModuleHandle>, 8> variant_handles_;
#endif
  ValidatedProgram spec;
  [[nodiscard]] void* EnsureVariant(bool nullable_cols, bool filter_only,
                                    bool checked);
};
#ifdef TINYLAMB_HAS_LLVM
namespace {
using BranchlessImplPtr = shared_ptr<JitBranchlessProgram::Impl>;
using BranchlessCache =
    jit_detail::SingleflightJitCache<string, BranchlessImplPtr>;
// Live programs retain shared ownership after cache eviction.
BranchlessCache& BranchlessProgramCache() {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const cache = new BranchlessCache(256, size_t{16} << 20);
  return *cache;
}
struct SsaLane {
  Val *bits{nullptr}, *is_null{nullptr};  // i64, i1
  bool is_double{false};
  SsaLane() = default;
  SsaLane(Val* b, Val* n, bool dbl = false) noexcept
      : bits(b), is_null(n), is_double(dbl) {}
};
struct SsaCutEdge {
  size_t target{0};
  Val* cond{nullptr};
  vector<SsaLane> stk;
};
struct StageInputArgs {
  array<vector<Val*>, 4> slots;  // 0:data, 1:null, 2:dict, 3:scalar
  vector<Val*> total_bytes, last_valid_byte;
};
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
    return u.Z64(u.LoadAt(
        u.i8, packed, off == 0 ? byte_pos : u.Sel(u.Ult(a, total), a, last)));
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
  Val* is_n =
      nullp != nullptr ? u.Ne(u.LoadAt(u.i8, nullp, idx), I8(u, 0)) : BFalse(u);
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
  if (!pool.empty()) {
    const uint32_t s = spec.inst_const_slot[pc];
    return u.Z64(u.InRangeU(x, pool[s], pool[s + 1]));
  }
  const auto [lo, w] = ResolveInRangeSpec(spec, pc, {});
  return u.Z64(u.InRangeU(x, u.I64(U64(lo)), u.I64(w)));
}
Val* EmitBranchlessConstDivMod(IrUnit& u, const ValidatedProgram& spec,
                               size_t pc, span<Val* const> pool, Val* x) {
  const auto& in = spec.instructions[pc];
  Val *z = u.I64(0), *rec = nullptr, *ad = nullptr, *dneg = nullptr;
  if (!pool.empty()) {
    const uint32_t s = spec.inst_const_slot[pc];
    rec = Z128(u, pool[s]);
    ad = pool[s + 1];
    dneg = u.Ne(pool[s + 2], z);
  } else {
    const auto r = ResolveRecipSpec(spec, pc, {});
    rec = llvm::ConstantInt::get(u.i128, r.recip);
    ad = u.I64(r.abs_d);
    dneg = u.b.getInt1(r.divisor < 0);
  }
  Val *xneg = u.Slt(x, z), *ax = u.Sel(xneg, u.Sub(z, x), x),
      *ax128 = Z128(u, ax);
  Val* qe = u.b.CreateTrunc(u.b.CreateLShr(u.Mul(ax128, rec), 64), u.i64);
  Val* over = u.b.CreateICmpUGT(u.Mul(Z128(u, qe), Z128(u, ad)), ax128);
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
                                size_t n_out, string_view outer_name,
                                StageInputArgs* in_args, Val** out_count,
                                vector<Val*>* mid_args,
                                vector<Val*>* out_ptrs) {
  vector<Ty*> params;
  vector<unsigned> ro, na;
  ForEachEncodedColSlot(encs, nullable, [&](size_t, unsigned f) {
    if (f != 3U) {
      ro.push_back(static_cast<unsigned>(params.size()));
    }
    params.push_back(f != 3U ? u.ptr : u.i64);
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
  auto* fn = u.CreateFn(ret_ty, params, string(outer_name) + "_inner",
                        LFn::InternalLinkage, na, ro);
  fn->addFnAttr(llvm::Attribute::NoInline);
  for (auto& s : in_args->slots) {
    s.assign(encs.size(), nullptr);
  }
  in_args->total_bytes.assign(encs.size(), nullptr);
  in_args->last_valid_byte.assign(encs.size(), nullptr);
  auto* it = fn->arg_begin();
  ForEachEncodedColSlot(encs, nullable, [&](size_t c, unsigned f) {
    in_args->slots[f][c] = it++;
  });
  *out_count = it++;
  auto take = [&](vector<Val*>* dst, size_t n) {
    for (size_t i = 0; i < n; ++i, ++it) {
      if (dst != nullptr) {
        dst->push_back(it);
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
    if (const uint8_t w = encs[i].bit_width;
        IsBitPacked(encs[i].encoding) && w > 0 && !IsByteAlignedWidth(w)) {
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
                                string_view name, LFn* inner_fn,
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
  ForEachEncodedColSlot(encs, nullable, [&](size_t c, unsigned f) {
    Val* gep = Gep(u, desc_ty, cols, {u.I64(c), u.I32(f)});
    args.push_back(u.b.CreateLoad(f != 3U ? u.ptr : u.i64, gep));
  });
  args.push_back(cnt);
  append_extra(it, outer->arg_end(), &args);
  Val* call = u.b.CreateCall(inner_fn, args);
  if (ret_ty->isVoidTy()) {
    RetV(u);
  } else {
    Ret(u, call);
  }
}
Val* EmitNonBool(IrUnit& u, const SsaLane& l) {
  return u.And(u.Not(l.is_null), u.Not(u.Ule(l.bits, u.I64(1))));
}
SsaLane EmitUnarySsa(IrUnit& u, UO op, const SsaLane& c, bool checked,
                     Val** err) {
  using enum UO;
  Val *nn = u.Not(c.is_null), *z = u.I64(0);
  if (op == kIsNull || op == kIsNotNull) {
    return {u.Z64(op == kIsNull ? c.is_null : nn), BFalse(u)};
  }
  if (op == kBitwiseNot) {
    return {u.Not(c.bits), c.is_null};
  }
  if (op == kMinus) {
    if (!checked) {
      return {u.b.CreateNeg(c.bits), c.is_null};
    }
    auto [v, o] = EmitOvf(u, Intr::ssub_with_overflow, z, c.bits);
    *err = u.And(nn, o);
    return {v, c.is_null};
  }
  *err = EmitNonBool(u, c);
  Val* bt = u.And(u.Ne(c.bits, z), u.Ule(c.bits, u.I64(1)));
  if (op == kNot) {
    return {u.Z64(u.Not(bt)), c.is_null};
  }
  Val* hit = u.And(nn, (op == kIsTrue || op == kIsNotTrue) ? bt : u.Not(bt));
  return {u.Z64((op == kIsNotTrue || op == kIsNotFalse) ? u.Not(hit) : hit),
          BFalse(u)};
}
SsaLane EmitBinarySsa(IrUnit& u, BO op, const SsaLane& l, const SsaLane& r,
                      bool checked, Val** err) {
  using enum BO;
  Val *en = u.Or(l.is_null, r.is_null), *nn = u.Not(en), *z = u.I64(0);
  if (const auto pred = CmpPred(op)) {
    return {u.Z64(u.b.CreateICmp(*pred, l.bits, r.bits)), en};
  }
  if (op == kAnd || op == kOr || op == kXor) {
    *err = u.Or(EmitNonBool(u, l), EmitNonBool(u, r));
    Val *lnz = u.Ne(l.bits, z), *rnz = u.Ne(r.bits, z);
    if (op == kXor) {
      return {u.Z64(u.Xor(lnz, rnz)), en};
    }
    const bool is_and = op == kAnd;
    if (l.is_null == BFalse(u) && r.is_null == BFalse(u)) {
      return {u.Z64(is_and ? u.And(lnz, rnz) : u.Or(lnz, rnz)), BFalse(u)};
    }
    Val *lt = u.And(u.Not(l.is_null), lnz), *rt = u.And(u.Not(r.is_null), rnz),
        *rb = is_and ? u.And(lt, rt) : u.Or(lt, rt);
    return {u.Z64(rb), is_and ? u.Or(u.And(l.is_null, u.Or(r.is_null, rnz)),
                                     u.And(lt, r.is_null))
                              : u.And(u.Not(rb), en)};
  }
  if (op == kIsDistinctFrom || op == kIsNotDistinctFrom) {
    Val* eq =
        u.Or(u.And(l.is_null, r.is_null), u.And(nn, u.Eq(l.bits, r.bits)));
    return {u.Z64(op == kIsNotDistinctFrom ? eq : u.Not(eq)), BFalse(u)};
  }
  if (op == kAdd || op == kSubtract || op == kMultiply) {
    if (checked) {
      const Intr::ID id = op == kAdd        ? Intr::sadd_with_overflow
                          : op == kSubtract ? Intr::ssub_with_overflow
                                            : Intr::smul_with_overflow;
      auto [v, o] = EmitOvf(u, id, l.bits, r.bits);
      *err = u.And(nn, o);
      return {v, en};
    }
    Val* res = op == kAdd        ? u.Add(l.bits, r.bits)
               : op == kSubtract ? u.Sub(l.bits, r.bits)
                                 : u.Mul(l.bits, r.bits);
    return {res, en};
  }
  if (op == kModulo) {
    Val* m1 = u.I64(~uint64_t{0});
    Val* bad = u.Or(u.Eq(r.bits, z),
                    u.And(u.Eq(l.bits, u.I64(U64(kI64Min))), u.Eq(r.bits, m1)));
    if (checked) {
      *err = u.And(nn, bad);
    }
    return {u.b.CreateSRem(l.bits, u.Sel(u.Or(en, bad), u.I64(1), r.bits)), en};
  }
  *err = BTrue(u);
  return {z, BTrue(u)};
}
Val* EmitIsInfBits(IrUnit& u, Val* bits) {
  return u.Eq(u.And(bits, u.I64(0x7FFFFFFFFFFFFFFFULL)),
              u.I64(0x7FF0000000000000ULL));
}
Val* EmitIsFiniteBits(IrUnit& u, Val* bits) {
  return u.Ne(u.And(bits, u.I64(0x7FF0000000000000ULL)),
              u.I64(0x7FF0000000000000ULL));
}
Val* EmitLaneToF64(IrUnit& u, const SsaLane& lane) {
  Ty* f64 = u.b.getDoubleTy();
  return lane.is_double ? u.b.CreateBitCast(lane.bits, f64)
                        : u.b.CreateSIToFP(lane.bits, f64);
}
SsaLane EmitUnaryDoubleSsa(IrUnit& u, UO op, const SsaLane& c) {
  using enum UO;
  if (op == kIsNull || op == kIsNotNull) {
    return {u.Z64(op == kIsNull ? c.is_null : u.Not(c.is_null)), BFalse(u),
            false};
  }
  Val* f = EmitLaneToF64(u, c);
  Val* neg = u.b.CreateFNeg(f);
  return {u.b.CreateBitCast(neg, u.i64), c.is_null, true};
}
SsaLane EmitBinaryDoubleSsa(IrUnit& u, BO op, const SsaLane& l,
                            const SsaLane& r, Val** err) {
  using enum BO;
  Ty* f64 = u.b.getDoubleTy();
  Val *en = u.Or(l.is_null, r.is_null), *nn = u.Not(en);
  Val *lf = EmitLaneToF64(u, l), *rf = EmitLaneToF64(u, r);
  if (IsComparison(op)) {
    Val* cmp = nullptr;
    switch (op) {
      case kEquals:
        cmp = u.b.CreateFCmpOEQ(lf, rf);
        break;
      case kNotEquals:
        cmp = u.b.CreateFCmpUNE(lf, rf);
        break;
      case kLessThan:
        cmp = u.b.CreateFCmpOLT(lf, rf);
        break;
      case kLessThanEquals:
        cmp = u.b.CreateFCmpOLE(lf, rf);
        break;
      case kGreaterThan:
        cmp = u.b.CreateFCmpOGT(lf, rf);
        break;
      case kGreaterThanEquals:
        cmp = u.b.CreateFCmpOGE(lf, rf);
        break;
      default:
        *err = BTrue(u);
        return {u.I64(0), BTrue(u), false};
    }
    return {u.Z64(cmp), en, false};
  }
  Val *lfb = u.b.CreateBitCast(lf, u.i64), *rfb = u.b.CreateBitCast(rf, u.i64);
  Val* d = nullptr;
  Val* div_zero = BFalse(u);
  if (op == kAdd) {
    d = u.b.CreateFAdd(lf, rf);
  } else if (op == kSubtract) {
    d = u.b.CreateFSub(lf, rf);
  } else if (op == kMultiply) {
    d = u.b.CreateFMul(lf, rf);
  } else if (op == kDivide) {
    div_zero = u.b.CreateFCmpOEQ(rf, llvm::ConstantFP::get(f64, 0.0));
    Val* safe_r =
        u.Sel(u.Or(en, div_zero), llvm::ConstantFP::get(f64, 1.0), rf);
    d = u.b.CreateFDiv(lf, safe_r);
  } else {
    *err = BTrue(u);
    return {u.I64(0), BTrue(u), true};
  }
  Val* db = u.b.CreateBitCast(d, u.i64);
  Val* ovf = u.And(u.And(EmitIsFiniteBits(u, lfb), EmitIsFiniteBits(u, rfb)),
                   EmitIsInfBits(u, db));
  *err = u.And(nn, u.Or(div_zero, ovf));
  return {db, en, true};
}
SsaLane EmitExtractDatePartSsa(IrUnit& u, uint16_t part, const SsaLane& c,
                               Val** err) {
  Val* nn = u.Not(c.is_null);
  Val* oob = u.Or(u.Slt(c.bits, u.I64(U64(kDateMinDays))),
                  u.Sgt(c.bits, u.I64(U64(kDateMaxDays))));
  *err = u.And(nn, oob);
  Val* safe = u.Sel(u.Or(c.is_null, oob), u.I64(0), c.bits);
  Val* z = u.Add(safe, u.I64(719468));
  Val* neg = u.Slt(z, u.I64(0));
  Val* z_adj = u.Sel(neg, u.Sub(z, u.I64(146096)), z);
  Val* era = u.b.CreateSDiv(z_adj, u.I64(146097));
  Val* doe = u.Sub(z, u.Mul(era, u.I64(146097)));
  Val* doe_1460 = u.b.CreateUDiv(doe, u.I64(1460));
  Val* doe_36524 = u.b.CreateUDiv(doe, u.I64(36524));
  Val* doe_146096 = u.b.CreateUDiv(doe, u.I64(146096));
  Val* yoe = u.b.CreateUDiv(
      u.Sub(u.Add(u.Sub(doe, doe_1460), doe_36524), doe_146096), u.I64(365));
  Val* y = u.Add(yoe, u.Mul(era, u.I64(400)));
  Val* doy = u.Sub(
      doe, u.Sub(u.Add(u.Mul(u.I64(365), yoe), u.b.CreateUDiv(yoe, u.I64(4))),
                 u.b.CreateUDiv(yoe, u.I64(100))));
  Val* mp = u.b.CreateUDiv(u.Add(u.Mul(u.I64(5), doy), u.I64(2)), u.I64(153));
  Val* d = u.Add(
      u.Sub(doy,
            u.b.CreateUDiv(u.Add(u.Mul(u.I64(153), mp), u.I64(2)), u.I64(5))),
      u.I64(1));
  Val* m = u.Add(mp, u.Sel(u.Ult(mp, u.I64(10)), u.I64(3),
                           u.I64(U64(static_cast<int64_t>(-9)))));
  Val* res = nullptr;
  if (part == 0) {
    res = u.Add(y, u.Z64(u.Ule(m, u.I64(2))));
  } else if (part == 1) {
    res = m;
  } else {
    res = d;
  }
  return {res, c.is_null, false};
}
void MergeSsaEdges(IrUnit& u, vector<SsaCutEdge>& edges, size_t pc,
                   size_t def_d, const SsaLane& kNull, Val** out_act,
                   vector<SsaLane>* out_stk) {
  Val* act = BFalse(u);
  vector<SsaLane> acc(def_d, kNull);
  DrainEdgesForPc(edges, pc, [&](SsaCutEdge& e) {
    if (e.cond == BFalse(u)) {
      return;
    }
    if (act == BFalse(u)) {
      act = e.cond;
      acc = std::move(e.stk);
      return;
    }
    act = u.Or(e.cond, act);
    const size_t d = std::max(e.stk.size(), acc.size());
    acc.resize(d, kNull);
    for (size_t s = 0; s < d; ++s) {
      const SsaLane t = s < e.stk.size() ? e.stk[s] : kNull, f = acc[s];
      const bool merged_dbl = t.is_double || f.is_double;
      Val* tb = t.bits;
      Val* fb = f.bits;
      if (merged_dbl && !t.is_double && t.is_null != BTrue(u)) {
        tb = u.b.CreateBitCast(u.b.CreateSIToFP(tb, u.b.getDoubleTy()), u.i64);
      }
      if (merged_dbl && !f.is_double && f.is_null != BTrue(u)) {
        fb = u.b.CreateBitCast(u.b.CreateSIToFP(fb, u.b.getDoubleTy()), u.i64);
      }
      acc[s] = {tb == fb ? tb : u.Sel(e.cond, tb, fb),
                t.is_null == f.is_null ? t.is_null
                                       : u.Sel(e.cond, t.is_null, f.is_null),
                merged_dbl};
    }
  });
  *out_act = act;
  *out_stk = std::move(acc);
}
// Lowers a `ValidatedProgram` into straight-line branchless SSA.
optional<pair<SsaLane, Val*>> EmitValidatedBytecodeExpr(
    IrUnit& u, const ValidatedProgram& spec, span<const SsaLane> cols,
    bool checked, span<Val* const> pool = {}) {
  using enum Op;
  const span<Val* const> bp = spec.use_const_pool ? pool : span<Val* const>{};
  Val *row_err = BFalse(u), *z = u.I64(0), *one = u.I64(1);
  const SsaLane kNull{z, BTrue(u)};
  const size_t n = spec.instructions.size();
  vector<SsaCutEdge> edges{{.target = 0, .cond = BTrue(u), .stk = {}}};
  edges.reserve(n);
  // Lean: DemandSSA_All (IdenticalArms.Projection, IdenticalArms.ReuseBudget).
  for (size_t pc = 0; pc < n; ++pc) {
    const size_t depth = spec.depths[pc];
    if (depth == ValidatedProgram::kUnreached) {
      continue;
    }
    Val* act = nullptr;
    vector<SsaLane> stk;
    MergeSsaEdges(u, edges, pc, depth, kNull, &act, &stk);
    if (stk.size() != depth) {
      return std::nullopt;
    }
    const auto& in = spec.instructions[pc];
    const Op op = in.opcode;
    const size_t jt = pc + static_cast<size_t>(in.jump_target);
    Val* lerr = BFalse(u);
    auto push = [&](size_t tgt, Val* c, vector<SsaLane> ns) {
      edges.push_back({tgt, c, std::move(ns)});
    };
    auto branch = [&](Val* dec, vector<SsaLane> taken) {
      push(jt, u.And(act, dec), std::move(taken));
      push(pc + 1, u.And(act, u.Not(dec)), std::move(stk));
    };
    if (op == kJump) {
      push(jt, act, std::move(stk));
      continue;
    }
    bool fall = true;
    if (op == kLoadColumn) {
      stk.push_back(spec.inst_dense_col[pc] < cols.size()
                        ? cols[spec.inst_dense_col[pc]]
                        : kNull);
    } else if (op == kLoadConstant) {
      const Value& c = spec.constants[in.operand];
      if (c.IsNull() || c.type == ValueType::kVarChar) {
        stk.push_back(kNull);
      } else {
        const bool is_dbl = (c.type == ValueType::kDouble);
        const uint64_t raw =
            is_dbl ? U64(std::bit_cast<int64_t>(c.value.double_value))
                   : U64(c.type == ValueType::kDate ? c.DateDays()
                                                    : c.value.int_value);
        Val* v = !bp.empty() ? bp[spec.inst_const_slot[pc]] : u.I64(raw);
        stk.push_back(SsaLane(v, BFalse(u), is_dbl));
      }
    } else if (op == kBinaryVarchar) {
      stk.pop_back();
      stk.back() = cols[spec.inst_dense_col[pc]];
    } else if (op == kExtractDatePart) {
      stk.back() = EmitExtractDatePartSsa(u, in.operand, stk.back(), &lerr);
    } else if (op == kCast) {
      SsaLane& c = stk.back();
      Val* f = EmitLaneToF64(u, c);
      c = {u.b.CreateBitCast(f, u.i64), c.is_null, true};
    } else if (op == kPop || op == kDup) {
      ApplyStackMove(op, in.operand, stk);
    } else if (op == kJumpIfFalse || op == kJumpIfTrue) {
      const SsaLane& top = stk.back();
      if (in.operand != 0) {
        lerr = EmitNonBool(u, top);
      }
      const bool is_t = op == kJumpIfTrue;
      Val* tz = u.Ne(top.bits, z);
      auto taken = stk;
      taken.back() = {is_t ? one : z, BFalse(u), false};
      branch(u.And(u.Not(top.is_null), is_t ? tz : u.Not(tz)),
             std::move(taken));
      fall = false;
    } else if (op == kJumpIfNotNull) {
      branch(u.Not(stk.back().is_null), stk);
      fall = false;
    } else if (op == kAbs) {
      SsaLane& c = stk.back();
      Val* mask = u.b.CreateAShr(c.bits, 63);
      if (checked) {
        lerr = u.And(u.Not(c.is_null), u.Eq(c.bits, u.I64(U64(kI64Min))));
      }
      c.bits = u.Xor(u.Add(c.bits, mask), mask);
    } else if (op == kUnaryInt64) {
      stk.back() = EmitUnarySsa(u, in.unary, stk.back(), checked, &lerr);
    } else if (op == kUnaryDouble) {
      stk.back() = EmitUnaryDoubleSsa(u, in.unary, stk.back());
    } else if (op == kBinaryInt64 || op == kBinaryDate) {
      const SsaLane r = stk.back();
      stk.pop_back();
      stk.back() = EmitBinarySsa(u, in.binary, stk.back(), r, checked, &lerr);
    } else if (op == kBinaryDouble) {
      const SsaLane r = stk.back();
      stk.pop_back();
      stk.back() = EmitBinaryDoubleSsa(u, in.binary, stk.back(), r, &lerr);
    } else if (op == kInt64InRange) {
      stk.back().bits = EmitBranchlessInRange(u, spec, pc, bp, stk.back().bits);
    } else if (op == kDivInt64Const || op == kModInt64Const) {
      stk.back().bits =
          EmitBranchlessConstDivMod(u, spec, pc, bp, stk.back().bits);
    } else {
      return std::nullopt;
    }
    if (fall) {
      push(pc + 1, act, std::move(stk));
    }
    row_err = u.Or(row_err, u.And(act, lerr));
  }
  Val* end_act = nullptr;
  vector<SsaLane> end_stk;
  MergeSsaEdges(u, edges, n, 1, kNull, &end_act, &end_stk);
  if (end_stk.size() != 1) {
    return std::nullopt;
  }
  return pair<SsaLane, Val*>{end_stk[0], row_err};
}
// Emits an `internal noinline` inner loop with direct `NoAlias` output pointers
// plus an external wrapper accepting a `CompiledColDesc` array.
bool EmitBranchlessKernelPair(IrUnit& u, const ValidatedProgram& spec,
                              bool nullable, bool checked, bool filter_only,
                              string_view outer_name) {
  const size_t k = spec.referenced_columns.size();
  StageInputArgs in_args;
  Val* count = nullptr;
  vector<Val*> mid, outs, pre;
  LFn* inner = CreateEncodedInnerKernelFn(
      u, spec.column_encodings, nullable, u.void_ty, 1, filter_only ? 2 : 4,
      outer_name, &in_args, &count, &mid, &outs);
  u.Entry(inner);
  EmitCompressedBitpackBounds(u, spec.column_encodings, count, &in_args);
  if (spec.use_const_pool && !spec.bound_consts.empty()) {
    pre.resize(spec.bound_consts.size());
    for (size_t i = 0; i < spec.bound_consts.size(); ++i) {
      pre[i] = u.LoadAt(u.i64, mid[0], u.I64(i));
    }
  }
  const vector<Val*> inits(filter_only ? 1 : 2, BFalse(u));
  bool ok = true;
  auto body = [&](Val* idx, const auto& acc) -> vector<Val*> {
    Val* row_err = BFalse(u);
    vector<SsaLane> cols(k);
    for (size_t c = 0; c < k; ++c) {
      cols[c] = EmitLoadCompressedColumn(u, spec.column_encodings[c], in_args,
                                         c, idx, &row_err);
      cols[c].is_double = (spec.col_is_double[c] != 0);
    }
    auto er = EmitValidatedBytecodeExpr(u, spec, cols, checked, pre);
    if (!er) {
      ok = false;
      return vector<Val*>(inits.size(), BFalse(u));
    }
    const SsaLane& fl = er->first;
    Val* ne = u.Or(acc[0], u.Or(row_err, er->second));
    if (filter_only) {
      Val* keep = u.And(u.Not(fl.is_null), u.Ne(fl.bits, u.I64(0)));
      u.StoreAt(u.i8, u.Z8(keep), outs[0], idx);
      return {ne};
    }
    u.StoreAt(u.i64, fl.bits, outs[0], idx);
    u.StoreAt(u.i8, u.Z8(fl.is_null), outs[1], idx);
    return {ne, u.Or(acc[1], fl.is_null)};
  };
  auto res =
      u.ForLoop(inner, u.I64(0), count, u.I64(1), inits, nullptr, "bc", body);
  if (!ok) {
    return false;
  }
  u.Store(u.Z8(res[0]), outs[filter_only ? 1 : 3]);
  if (!filter_only) {
    u.Store(u.Z8(res[1]), outs[2]);
  }
  RetV(u);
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
  static constexpr array<const char*, 8> kSyms{
      "tinylamb_bc_eval_nonnull_checked",
      "tinylamb_bc_eval_nullable_checked",
      "tinylamb_bc_filter_nonnull_checked",
      "tinylamb_bc_filter_nullable_checked",
      "tinylamb_bc_eval_nonnull_unchecked",
      "tinylamb_bc_eval_nullable_unchecked",
      "tinylamb_bc_filter_nonnull_unchecked",
      "tinylamb_bc_filter_nullable_unchecked"};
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
    charged_bytes_.fetch_add(bytes, kRelaxed);
    compile_ns_.fetch_add(ElapsedNs(t0), kRelaxed);
    compiled_variants_.fetch_add(1, kRelaxed);
    variant_fns_[idx].store(fn, std::memory_order_release);
  }
  if (bytes > 0) {
    BranchlessProgramCache().AddEntryBytes(spec.cache_key, this, bytes);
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
  return {.stencil_hits = g_fast_compose_stencil_hits.load(kRelaxed),
          .stencil_misses = g_fast_compose_stencil_misses.load(kRelaxed)};
}
void JitBranchlessProgram::ResetFastComposeStats() noexcept {
  g_fast_compose_stencil_hits.store(0, kRelaxed);
  g_fast_compose_stencil_misses.store(0, kRelaxed);
}
JitBranchlessProgram::JitBranchlessProgram(shared_ptr<Impl> impl,
                                           vector<uint16_t> referenced_columns,
                                           vector<int64_t> bound_consts)
    : impl_(std::move(impl)),
      referenced_columns_(std::move(referenced_columns)),
      bound_consts_(std::move(bound_consts)) {}
JitBranchlessProgram::JitBranchlessProgram(JitBranchlessProgram&&) noexcept =
    default;
JitBranchlessProgram& JitBranchlessProgram::operator=(
    JitBranchlessProgram&&) noexcept = default;
JitBranchlessProgram::~JitBranchlessProgram() = default;
OptB JitBranchlessProgram::Compile(const BytecodeProgram& program,
                                   const Schema& schema) {
  return Compile(program, schema, {});
}
#ifndef TINYLAMB_HAS_LLVM
OptB JitBranchlessProgram::Compile(const BytecodeProgram&, const Schema&,
                                   span<const EncSpec>) {
  return std::nullopt;
}
OptB JitBranchlessProgram::CompileForChunk(const BytecodeProgram&,
                                           const Schema&) {
  return std::nullopt;
}
#else
OptB JitBranchlessProgram::Compile(const BytecodeProgram& program,
                                   const Schema& schema,
                                   span<const EncSpec> column_encodings) {
  auto validated = ValidateForBranchlessJit(program, schema, column_encodings);
  if (!validated) {
    return std::nullopt;
  }
  vector<uint16_t> refs = validated->referenced_columns;
  vector<int64_t> bound_consts = validated->bound_consts;
  const bool pooled = validated->use_const_pool;
  const string key = validated->cache_key;
  bool hit = false;
  auto impl = BranchlessProgramCache().GetOrCompile(
      key,
      [&]() -> BranchlessImplPtr {
        auto p = std::make_shared<Impl>();
        p->spec = std::move(*validated);
        return p;
      },
      [](const BranchlessImplPtr& p) {
        return p ? p->charged_bytes_.load(kRelaxed) : 0;
      },
      &hit);
  if (!impl) {
    return std::nullopt;
  }
  if (pooled) {
    (hit ? g_fast_compose_stencil_hits : g_fast_compose_stencil_misses)
        .fetch_add(1, kRelaxed);
  }
  return JitBranchlessProgram(std::move(impl), std::move(refs),
                              std::move(bound_consts));
}
OptB JitBranchlessProgram::CompileForChunk(const BytecodeProgram& program,
                                           const Schema& schema) {
  auto validated = ValidateForBranchlessJit(program, schema, {}, true);
  if (!validated) {
    return std::nullopt;
  }
  vector<uint16_t> refs = validated->referenced_columns;
  vector<int64_t> bound_consts = validated->bound_consts;
  const bool pooled = validated->use_const_pool;
  const string key = validated->cache_key;
  bool hit = false;
  auto impl = BranchlessProgramCache().GetOrCompile(
      key,
      [&]() -> BranchlessImplPtr {
        auto p = std::make_shared<Impl>();
        p->spec = std::move(*validated);
        return p;
      },
      [](const BranchlessImplPtr& p) {
        return p ? p->charged_bytes_.load(kRelaxed) : 0;
      },
      &hit);
  if (!impl) {
    return std::nullopt;
  }
  if (pooled) {
    (hit ? g_fast_compose_stencil_hits : g_fast_compose_stencil_misses)
        .fetch_add(1, kRelaxed);
  }
  return JitBranchlessProgram(std::move(impl), std::move(refs),
                              std::move(bound_consts));
}
#endif
OptB JitBranchlessProgram::TryCompile(const Expression& expr,
                                      const Schema& schema) {
  return TryCompile(expr, schema, {});
}
OptB JitBranchlessProgram::TryCompile(const Expression& expr,
                                      const Schema& schema,
                                      span<const EncSpec> column_encodings) {
  auto bc = expr ? BytecodeCompiler::Compile(expr, schema) : std::nullopt;
  return bc ? Compile(*bc, schema, column_encodings) : std::nullopt;
}
const vector<uint16_t>& JitBranchlessProgram::ReferencedColumns()
    const noexcept {
  return referenced_columns_;
}
const vector<EncSpec>& JitBranchlessProgram::ColumnEncodings() const noexcept {
  static const vector<EncSpec> kEmpty;
  return impl_ ? impl_->spec.column_encodings : kEmpty;
}
double JitBranchlessProgram::CompileMilliseconds() const noexcept {
  return impl_ ? (static_cast<double>(impl_->compile_ns_.load(kRelaxed)) / 1e6)
               : 0.0;
}
size_t JitBranchlessProgram::CompiledVariantCountForTest() const noexcept {
  return impl_ ? impl_->compiled_variants_.load(kRelaxed) : 0;
}
ValueType JitBranchlessProgram::ResultType() const noexcept {
  return impl_ ? impl_->spec.result_type : ValueType::kInt64;
}
bool JitBranchlessProgram::HasDictVarcharPreds() const noexcept {
  return impl_ && !impl_->spec.dict_varchar_preds.empty();
}
namespace {
bool EvalDictVarcharPred(BO op, std::string_view lhs,
                         std::string_view rhs) noexcept {
  switch (op) {
    case BO::kEquals:
      return lhs == rhs;
    case BO::kNotEquals:
      return lhs != rhs;
    case BO::kLessThan:
      return lhs < rhs;
    case BO::kLessThanEquals:
      return lhs <= rhs;
    case BO::kGreaterThan:
      return lhs > rhs;
    case BO::kGreaterThanEquals:
      return lhs >= rhs;
    case BO::kLike:
      return FastLikeDisabledFlag().load(std::memory_order_relaxed)
                 ? EscapedLikeMatchUtf8(lhs, rhs)
                 : CompiledLikePattern::Compile(rhs).Matches(lhs);
    case BO::kNotLike:
      return !(FastLikeDisabledFlag().load(std::memory_order_relaxed)
                   ? EscapedLikeMatchUtf8(lhs, rhs)
                   : CompiledLikePattern::Compile(rhs).Matches(lhs));
    default:
      return false;
  }
}
}  // namespace
bool TryEvaluateChunkWithJit(const JitBranchlessProgram& jit,
                             const DataChunk& input, ColumnVector* out) {
  if (out == nullptr || !jit.impl_ || input.HasSelection() || input.Empty()) {
    return false;
  }
  const size_t n = input.Size();
  const auto& refs = jit.ReferencedColumns();
  const auto& dict_preds = jit.impl_->spec.dict_varchar_preds;
  const size_t k = refs.size();
  vector<JitColumnInput> cols(k);
  vector<vector<uint8_t>> in_nulls;
  vector<array<int64_t, 256>> dict_luts(dict_preds.size());
  for (size_t u = 0; u < k; ++u) {
    const uint16_t cidx = refs[u];
    if (cidx >= input.ColumnCount()) {
      return false;
    }
    const ColumnVector& cv = input.ColumnAt(cidx);
    if (cv.IsHeterogeneous() || cv.Size() != n) {
      return false;
    }
    const DictVarcharPred* dpred = nullptr;
    size_t dpred_idx = 0;
    for (size_t dp = 0; dp < dict_preds.size(); ++dp) {
      if (dict_preds[dp].dense_slot == u) {
        dpred = &dict_preds[dp];
        dpred_idx = dp;
        break;
      }
    }
    JitColumnInput ci{};
    if (dpred != nullptr) {
      if (cv.Type() != ValueType::kVarChar || !cv.HasDictCodes() ||
          cv.HasMixedCollation() || cv.ColumnCollation() != Collation::kNone) {
        return false;
      }
      const auto& entries = cv.DictEntries();
      if (entries.empty() || entries.size() > 256) {
        return false;
      }
      auto& lut = dict_luts[dpred_idx];
      for (size_t e = 0; e < entries.size(); ++e) {
        lut[e] =
            EvalDictVarcharPred(dpred->op, entries[e], dpred->pattern) ? 1 : 0;
      }
      ci.encoding = JitColumnEncoding::kDictInt64;
      ci.bit_width = 8;
      ci.packed_codes = cv.DictCodes();
      ci.dict_values = lut.data();
      ci.dict_size = entries.size();
    } else if ((cv.Type() == ValueType::kInt64 && !cv.IsUnsigned()) ||
               cv.Type() == ValueType::kDate) {
      if (cv.IntegerData().size() < n) {
        return false;
      }
      ci.encoding = JitColumnEncoding::kFlat;
      ci.values = cv.IntegerData().data();
    } else if (cv.Type() == ValueType::kDouble) {
      if (cv.DoubleData().size() < n) {
        return false;
      }
      ci.encoding = JitColumnEncoding::kFlat;
      ci.values = reinterpret_cast<const int64_t*>(cv.DoubleData().data());
    } else {
      return false;
    }
    if (!cv.NullBitmap().empty()) {
      if (in_nulls.size() < k) {
        in_nulls.resize(k);
      }
      in_nulls[u].resize(n);
      UnpackNullBitmapToBytes(cv.NullBitmap(), n, in_nulls[u].data());
      ci.nulls = in_nulls[u].data();
      ci.has_nulls = true;
    }
    cols[u] = ci;
  }
  vector<int64_t> out_vals(n);
  vector<uint8_t> out_nulls(n);
  bool has_any_null = false;
  if (!jit.Evaluate(cols, n, out_vals.data(), out_nulls.data(),
                    &has_any_null)) {
    return false;
  }
  out->Reset();
  const uint8_t* nulls = has_any_null ? out_nulls.data() : nullptr;
  const ValueType rt = jit.ResultType();
  if (rt == ValueType::kDouble) {
    out->AppendDoubleBatch(reinterpret_cast<const double*>(out_vals.data()),
                           nulls, n, nullptr);
  } else {
    out->AppendIntBatch(rt, /*is_unsigned=*/false, out_vals.data(), nulls, n,
                        nullptr);
  }
  return true;
}
// Lean: BranchlessJitCodegen (zonemap_interval_{mul_4corners,add_sub_abs_neg}).
bool JitBranchlessProgram::ProveOverflowFree(span<const ColIn> columns) const {
  using enum Op;
  using S = AbstractSlot;
  if (!impl_ || columns.size() != impl_->spec.referenced_columns.size()) {
    return false;
  }
  const ValidatedProgram& spec = impl_->spec;
  if (spec.has_double_ops) {
    return false;
  }
  if (!spec.has_fallible_ops) {
    return true;
  }
  const span<const int64_t> bound = spec.use_const_pool
                                        ? span<const int64_t>(bound_consts_)
                                        : span<const int64_t>{};
  vector<AbstractEdge> edges{{.target = 0, .stk = {}}};
  for (size_t pc = 0; pc < spec.instructions.size(); ++pc) {
    if (spec.depths[pc] == ValidatedProgram::kUnreached) {
      continue;
    }
    bool active = false;
    vector<S> stk(spec.depths[pc]);
    DrainEdgesForPc(edges, pc, [&](AbstractEdge& e) {
      if (!active) {
        stk = std::move(e.stk);
        active = true;
        return;
      }
      for (size_t s = 0; s < stk.size(); ++s) {
        stk[s] = MergeAbstractSlot(stk[s], e.stk[s]);
      }
    });
    if (!active) {
      continue;
    }
    const auto& in = spec.instructions[pc];
    const Op op = in.opcode;
    const size_t jt = pc + static_cast<size_t>(in.jump_target);
    if (op == kJump) {
      edges.push_back({jt, std::move(stk)});
      continue;
    }
    bool fall = true;
    if (op == kLoadColumn) {
      stk.push_back(ColumnInterval(columns[spec.inst_dense_col[pc]]));
    } else if (op == kLoadConstant) {
      const Value& c = spec.constants[in.operand];
      const int64_t cv =
          bound.empty() ? c.value.int_value : bound[spec.inst_const_slot[pc]];
      stk.push_back(c.IsNull() ? S::Null() : S::Const(cv));
    } else if (op == kPop || op == kDup) {
      ApplyStackMove(op, in.operand, stk);
    } else if (op == kJumpIfFalse || op == kJumpIfTrue) {
      // Lean: RelationalGuards (Goal_CorrelatedSub_DeadEdge, OmitOverflow).
      const S& top = stk.back();
      const bool mt = top.may_be_nonnull && (top.lo != 0 || top.hi != 0),
                 mf = top.may_be_nonnull && (top.lo <= 0 && 0 <= top.hi),
                 is_t = op == kJumpIfTrue;
      if (is_t ? mt : mf) {
        auto taken = stk;
        taken.back() = S::Const(is_t ? 1 : 0);
        edges.push_back({jt, std::move(taken)});
      }
      fall = top.may_be_null || (is_t ? mf : mt);
    } else if (op == kJumpIfNotNull) {
      if (stk.back().may_be_nonnull) {
        auto taken = stk;
        taken.back().may_be_null = false;
        edges.push_back({jt, std::move(taken)});
      }
      fall = stk.back().may_be_null;
      stk.back() = S::Null();
    } else if (op == kAbs) {
      S& c = stk.back();
      if (c.may_be_nonnull) {
        if (c.lo == kI64Min) {
          return false;
        }
        const auto [mn, mx] =
            std::minmax({c.lo < 0 ? -c.lo : c.lo, c.hi < 0 ? -c.hi : c.hi});
        c = S::Range(c.may_be_null, (c.lo <= 0 && 0 <= c.hi) ? 0 : mn, mx);
      }
    } else if (op == kUnaryInt64) {
      if (!EvalUnaryInterval(in.unary, &stk.back())) {
        return false;
      }
    } else if (op == kBinaryInt64) {
      const S r = stk.back();
      stk.pop_back();
      if (!EvalBinaryInterval(in.binary, stk.back(), r, &stk.back())) {
        return false;
      }
    } else if (op == kInt64InRange || op == kDivInt64Const ||
               op == kModInt64Const) {
      S& c = stk.back();
      if (!c.may_be_nonnull) {
        c = S::Null();
      } else if (op == kInt64InRange) {
        const auto [lo, w] = ResolveInRangeSpec(spec, pc, bound);
        const auto hi = static_cast<int64_t>(U64(lo) + w);
        c = S::Bool(c.lo >= lo && c.hi <= hi, c.hi < lo || c.lo > hi,
                    c.may_be_null);
      } else {
        const auto r = ResolveRecipSpec(spec, pc, bound);
        if (op == kModInt64Const) {
          c = ModInterval(c, c.may_be_null, r.abs_d);
        } else {
          const auto [q0, q1] = std::minmax({r.Div(c.lo), r.Div(c.hi)});
          c = S::Range(c.may_be_null, q0, q1);
        }
      }
    } else {
      return false;
    }
    if (fall) {
      edges.push_back({pc + 1, std::move(stk)});
    }
  }
  return true;
}

namespace {
using ByteSpan = pair<const void*, size_t>;
using ColDesc = JitBranchlessProgram::Impl::CompiledColDesc;
// Lean: VectorMemory (ForwardCopy.DisjointDistance).
bool AnyInputHasNulls(span<const ColIn> cols) noexcept {
  return std::ranges::any_of(cols, &ColIn::has_nulls);
}
bool ByteSpansOverlap(const void* a, size_t an, const void* b,
                      size_t bn) noexcept {
  if (a == nullptr || b == nullptr || an == 0 || bn == 0) {
    return false;
  }
  const auto a0 = reinterpret_cast<uintptr_t>(a),
             b0 = reinterpret_cast<uintptr_t>(b);
  return a0 < (b0 + bn) && b0 < (a0 + an);
}
bool ValidateRuntimeColumns(span<const EncSpec> encs,
                            span<const ColIn> cols) noexcept {
  if (cols.size() != encs.size()) {
    return false;
  }
  for (size_t i = 0; i < cols.size(); ++i) {
    const ColIn& c = cols[i];
    const EncSpec& e = encs[i];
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
bool AnyColumnOverlaps(span<const ColIn> cols, size_t count, const void* p,
                       size_t n) noexcept {
  return std::ranges::any_of(cols, [&](const ColIn& c) {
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
bool OutputsDisjoint(span<const ColIn> cols, size_t count,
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
void FillColDescs(span<const EncSpec> encs, span<const ColIn> cols, size_t off,
                  bool any_nulls, ColDesc* out) noexcept {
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
bool RunKernelSlices(span<const EncSpec> encs, span<const ColIn> cols,
                     size_t count, bool any_nulls, SliceFn&& fn) {
  array<ColDesc, kMaxJitCols> descs{};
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
Fn PrepareBranchlessExec(const JitBranchlessProgram& prog,
                         JitBranchlessProgram::Impl* impl,
                         span<const ColIn> cols, size_t count,
                         span<const ByteSpan> outs, bool filter_only,
                         bool* any_nulls, bool* out_unchecked,
                         bool* early_empty) {
  *early_empty = false;
  if (impl == nullptr || cols.size() != impl->spec.referenced_columns.size()) {
    return nullptr;
  }
  if (count == 0) {
    SetOpt(out_unchecked, true);
    *early_empty = true;
    return nullptr;
  }
  if (!ValidateRuntimeColumns(impl->spec.column_encodings, cols) ||
      (!outs.empty() && !OutputsDisjoint(cols, count, outs))) {
    return nullptr;
  }
  *any_nulls = AnyInputHasNulls(cols);
  const bool unchecked = prog.ProveOverflowFree(cols);
  SetOpt(out_unchecked, unchecked);
  return reinterpret_cast<Fn>(
      impl->EnsureVariant(*any_nulls, filter_only, !unchecked));
}
}  // namespace
TINYLAMB_JIT_CALL_BOUNDARY
bool JitBranchlessProgram::Evaluate(span<const ColIn> columns, size_t count,
                                    int64_t* out_values, uint8_t* out_nulls,
                                    bool* out_has_any_null,
                                    bool* out_used_unchecked) const {
  const auto& spec = impl_->spec;
  const array<ByteSpan, 2> outs{
      {{out_values, count * sizeof(int64_t)}, {out_nulls, count}}};
  bool any_nulls = false, empty = false;
  const auto fn = PrepareBranchlessExec<Impl::EvalFn>(
      *this, impl_.get(), columns, count, outs, false, &any_nulls,
      out_used_unchecked, &empty);
  if (empty || fn == nullptr) {
    if (empty) {
      SetOpt(out_has_any_null, false);
    }
    return empty;
  }
  const int64_t* pool = bound_consts_.empty() ? nullptr : bound_consts_.data();
  bool acc_null = false;
  const bool ok =
      RunKernelSlices(spec.column_encodings, columns, count, any_nulls,
                      [&](const ColDesc* d, size_t off, size_t n) {
                        uint8_t sn = 0, se = 0;
                        CallJit(fn, d, U64(n), pool, out_values + off,
                                out_nulls + off, &sn, &se);
                        acc_null = acc_null || (sn != 0);
                        return se == 0;
                      });
  if (ok) {
    SetOpt(out_has_any_null, acc_null);
  }
  return ok;
}
TINYLAMB_JIT_CALL_BOUNDARY
bool JitBranchlessProgram::Filter(span<const ColIn> columns, size_t count,
                                  uint8_t* out_keep,
                                  bool* out_used_unchecked) const {
  const array<ByteSpan, 1> outs{{{out_keep, count}}};
  bool any_nulls = false, empty = false;
  const auto fn = PrepareBranchlessExec<Impl::FilterFn>(
      *this, impl_.get(), columns, count, outs, true, &any_nulls,
      out_used_unchecked, &empty);
  if (fn == nullptr) {
    return empty;
  }
  const int64_t* pool = bound_consts_.empty() ? nullptr : bound_consts_.data();
  return RunKernelSlices(impl_->spec.column_encodings, columns, count,
                         any_nulls,
                         [&](const ColDesc* d, size_t off, size_t n) {
                           uint8_t se = 0;
                           CallJit(fn, d, U64(n), pool, out_keep + off, &se);
                           return se == 0;
                         });
}
// Stage-Wide Fused LLVM ORC JIT Module (`JitStageProgram`).
static_assert(sizeof(AggState) == 40 && offsetof(AggState, value) == 0 &&
              offsetof(AggState, count) == 8 &&
              offsetof(AggState, overflow) == 16 &&
              offsetof(AggState, min_prefix) == 24 &&
              offsetof(AggState, max_prefix) == 32);

namespace {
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
  string cache_key;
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
    out->reserve(p.referenced_columns.size());
    for (uint16_t col : p.referenced_columns) {
      uint16_t idx = 0;
      bool ins = false;
      if (!InternColumn(to_stage, stage->referenced_columns, col, &idx, &ins)) {
        return false;
      }
      if (ins) {
        stage->col_used_in_pred.push_back(in_pred);
      } else if (in_pred) {
        stage->col_used_in_pred[idx] = true;
      }
      out->push_back(idx);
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
  const bool fp = stage->mode == StageMode::kFilterProject;
  string& k = stage->cache_key;
  k = fp ? "FP;" : "FA;";
  k.reserve(256);
  AppendColumnEncodingsKey(stage->referenced_columns.size(),
                           stage->column_encodings, &k);
  k.append(";dt=");
  for (uint16_t col : stage->referenced_columns) {
    k.push_back(schema.GetColumn(col).Type() == ValueType::kDouble ? '1' : '0');
  }
  k.append(stage->predicate ? ";P=1;" : ";P=0;");
  if (stage->predicate) {
    AppendProgramInstructionsKey(*stage->predicate, stage->pred_col_map,
                                 nullptr, &k);
  }
  const size_t cnt = fp ? stage->exprs.size() : stage->agg_kinds.size();
  k.append((fp ? "|O=" : "|A=") + Str(cnt) + ";");
  for (size_t i = 0; i < cnt; ++i) {
    k.append("#" + Str(fp ? i : static_cast<size_t>(stage->agg_kinds[i])) +
             ":");
    if (fp || stage->agg_kinds[i] != Agg::kCountStar) {
      AppendProgramInstructionsKey(stage->exprs[i], stage->expr_col_maps[i],
                                   nullptr, &k);
    }
  }
  return true;
}
#endif  // TINYLAMB_HAS_LLVM
}  // namespace
struct JitStageProgram::Impl {
  using FilterProjectFn = uint8_t (*)(const ColDesc*, uint64_t, int64_t* const*,
                                      uint8_t* const*, uint8_t*, uint64_t*,
                                      uint32_t*);
  using FilterAggFn = uint8_t (*)(const ColDesc*, uint64_t, AggState*,
                                  uint64_t*);
  static OptS Wrap(shared_ptr<Impl> p, vector<uint16_t> refs) {
    return p ? OptS(JitStageProgram(std::move(p), std::move(refs)))
             : std::nullopt;
  }
#ifdef TINYLAMB_HAS_LLVM
  shared_ptr<const jit_detail::CompiledModuleHandle> jit;
#endif
  ValidatedStage spec;
  FilterProjectFn fp_nonnull{nullptr}, fp_nullable{nullptr};
  FilterAggFn fa_nonnull{nullptr}, fa_nullable{nullptr};
  double compile_ms{0.0};
};
#ifdef TINYLAMB_HAS_LLVM
namespace {
using StageImplPtr = shared_ptr<JitStageProgram::Impl>;
using StageCache = jit_detail::SingleflightJitCache<string, StageImplPtr>;
// NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
StageCache& stage_program_cache = *new StageCache(128, size_t{16} << 20);
optional<pair<SsaLane, Val*>> EmitStageExpr(IrUnit& u,
                                            const ValidatedProgram& p,
                                            span<const SsaLane> cols,
                                            span<const uint16_t> col_map) {
  vector<SsaLane> g;
  g.reserve(col_map.size());
  for (size_t i = 0; i < col_map.size(); ++i) {
    SsaLane ln = cols[col_map[i]];
    ln.is_double = (p.col_is_double[i] != 0);
    g.push_back(ln);
  }
  return EmitValidatedBytecodeExpr(u, p, g, true);
}
struct StageKernelFrame {
  LFn* inner_fn{nullptr};
  StageInputArgs in_args;
  Val *count{nullptr}, *surv_err{nullptr};
  vector<Val*> out_ptrs;
  llvm::MDNode* unlikely{nullptr};
  BB *entry{nullptr}, *loop{nullptr}, *pred_chk{nullptr}, *survive_bb{nullptr},
      *latch_bb{nullptr}, *exit_bb{nullptr}, *err_bb{nullptr};
  Phi* index{nullptr};
  vector<Phi*> phis;
  vector<SsaLane> cols;
  void Init(IrUnit& u, const ValidatedStage& st, bool nl, size_t n_out,
            string_view name) {
    inner_fn =
        CreateEncodedInnerKernelFn(u, st.column_encodings, nl, u.i8, 0, n_out,
                                   name, &in_args, &count, nullptr, &out_ptrs);
    auto md = [&](uint32_t w) {
      return llvm::ConstantAsMetadata::get(u.I32(w));
    };
    unlikely = llvm::MDNode::get(
        *u.ctx,
        {llvm::MDString::get(*u.ctx, "branch_weights"), md(1), md(100000)});
    entry = u.BB(inner_fn, "entry");
    loop = u.BB(inner_fn, "loop");
    pred_chk = st.predicate ? u.BB(inner_fn, "pred_check") : nullptr;
    survive_bb = u.BB(inner_fn, "survive");
    latch_bb = u.BB(inner_fn, "latch");
    exit_bb = u.BB(inner_fn, "exit");
    err_bb = u.BB(inner_fn, "err");
    SetIP(u, err_bb);
    Ret(u, I8(u, 1));
    SetIP(u, entry);
    EmitCompressedBitpackBounds(u, st.column_encodings, count, &in_args);
  }
  bool Begin(IrUnit& u, const ValidatedStage& st, const vector<Val*>& inits) {
    const size_t k = st.referenced_columns.size();
    const bool hp = st.predicate.has_value();
    BB* pred_bb = u.BB(inner_fn, "pred");
    Br(u, loop);
    SetIP(u, loop);
    index = u.b.CreatePHI(u.i64, 2, "index");
    index->addIncoming(u.I64(0), entry);
    for (Val* v : inits) {
      Phi* p = u.b.CreatePHI(v->getType(), 2);
      p->addIncoming(v, entry);
      phis.push_back(p);
    }
    CBr(u, u.Ult(index, count), pred_bb, exit_bb);
    cols.resize(k);
    auto load_sub = [&](bool pred_phase) {
      Val* err = BFalse(u);
      for (size_t c = 0; c < k; ++c) {
        if (pred_phase == (!hp || st.col_used_in_pred[c])) {
          cols[c] = EmitLoadCompressedColumn(u, st.column_encodings[c], in_args,
                                             c, index, &err);
        }
      }
      return err;
    };
    SetIP(u, pred_bb);
    Val* pred_err = load_sub(true);
    if (hp) {
      auto pr = EmitStageExpr(u, *st.predicate, cols, st.pred_col_map);
      if (!pr) {
        return false;
      }
      CBr(u, u.Or(pred_err, pr->second), err_bb, pred_chk, unlikely);
      SetIP(u, pred_chk);
      CBr(u, u.And(u.Not(pr->first.is_null), u.Ne(pr->first.bits, u.I64(0))),
          survive_bb, latch_bb);
    } else {
      CBr(u, pred_err, err_bb, survive_bb, unlikely);
    }
    SetIP(u, survive_bb);
    surv_err = load_sub(false);
    return true;
  }
  void Finish(IrUnit& u, const ValidatedStage& st, const vector<Val*>& nexts,
              BB* surv_end) {
    SetIP(u, latch_bb);
    for (size_t i = 0; i < phis.size(); ++i) {
      Val* in_v = st.predicate ? u.Phi2(phis[i]->getType(), phis[i], pred_chk,
                                        nexts[i], surv_end)
                               : nexts[i];
      phis[i]->addIncoming(in_v, latch_bb);
    }
    index->addIncoming(u.Add(index, u.I64(1)), latch_bb);
    Br(u, loop);
    SetIP(u, exit_bb);
  }
};
bool EmitStageFilterProjectKernelPair(IrUnit& u, const ValidatedStage& stage,
                                      bool nullable, string_view outer_name) {
  const size_t m = stage.exprs.size();
  StageKernelFrame f;
  f.Init(u, stage, nullable, (m * 2) + 3, outer_name);
  vector<Val*> inits(m + 1, BFalse(u)), nexts(m + 1, nullptr);
  inits[0] = u.I64(0);
  if (!f.Begin(u, stage, inits)) {
    return false;
  }
  Val *out_sel = f.out_ptrs[(m * 2) + 2], *serr = f.surv_err;
  vector<SsaLane> lanes(m);
  for (size_t j = 0; j < m; ++j) {
    auto r = EmitStageExpr(u, stage.exprs[j], f.cols, stage.expr_col_maps[j]);
    if (!r) {
      return false;
    }
    lanes[j] = r->first;
    serr = u.Or(serr, r->second);
  }
  BB *store_bb = u.BB(f.inner_fn, "store"),
     *sel_bb = u.BB(f.inner_fn, "store_sel"),
     *done_bb = u.BB(f.inner_fn, "store_done");
  CBr(u, serr, f.err_bb, store_bb, f.unlikely);
  SetIP(u, store_bb);
  for (size_t j = 0; j < m; ++j) {
    u.StoreAt(u.i64, lanes[j].bits, f.out_ptrs[j], f.phis[0]);
    u.StoreAt(u.i8, u.Z8(lanes[j].is_null), f.out_ptrs[m + j], f.phis[0]);
    nexts[j + 1] = u.Or(f.phis[j + 1], lanes[j].is_null);
  }
  CBr(u, u.Ne(out_sel, llvm::Constant::getNullValue(u.ptr)), sel_bb, done_bb);
  SetIP(u, sel_bb);
  u.StoreAt(u.i32, u.b.CreateTrunc(f.index, u.i32), out_sel, f.phis[0]);
  Br(u, done_bb);
  SetIP(u, done_bb);
  nexts[0] = u.Add(f.phis[0], u.I64(1));
  Br(u, f.latch_bb);
  f.Finish(u, stage, nexts, done_bb);
  u.Store(f.phis[0], f.out_ptrs[(m * 2) + 1]);
  for (size_t j = 0; j < m; ++j) {
    u.StoreAt(u.i8, u.Z8(f.phis[j + 1]), f.out_ptrs[m * 2], u.I64(j));
  }
  Ret(u, I8(u, 0));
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
                                  bool nullable, string_view outer_name) {
  static constexpr array<unsigned, 4> kFields{0, 1, 4, 5};
  auto* st_ty = llvm::StructType::get(
      *u.ctx,
      {u.i64, u.i64, u.i8, llvm::ArrayType::get(u.i8, 7), u.i64, u.i64});
  const size_t na = stage.agg_kinds.size();
  const bool has_sum = std::ranges::find(stage.agg_kinds, Agg::kSumInt64) !=
                       stage.agg_kinds.end();
  StageKernelFrame f;
  f.Init(u, stage, nullable, 2, outer_name);
  auto fptr = [&](size_t a, unsigned fld) {
    return Gep(u, st_ty, f.out_ptrs[0], {u.I64(a), u.I32(fld)});
  };
  auto nf_of = [&](size_t a) -> size_t {
    return stage.agg_kinds[a] == Agg::kSumInt64 ? 4 : 2;
  };
  vector<size_t> base(na);
  vector<Val*> inits{u.I64(0)};
  for (size_t a = 0; a < na; ++a) {
    base[a] = inits.size();
    for (size_t s = 0; s < nf_of(a); ++s) {
      inits.push_back(u.Load(u.i64, fptr(a, kFields[s])));
    }
  }
  if (!f.Begin(u, stage, inits)) {
    return false;
  }
  Val *serr = f.surv_err, *any_ovf = BFalse(u);
  vector<Val*> nexts(inits.size(), nullptr), ovf_flags(na, nullptr);
  for (size_t a = 0; a < na; ++a) {
    const Agg kind = stage.agg_kinds[a];
    const size_t b = base[a];
    if (kind == Agg::kCountStar) {
      nexts[b] = u.Add(f.phis[b], u.I64(1));
      nexts[b + 1] = u.Add(f.phis[b + 1], u.I64(1));
      continue;
    }
    auto r = EmitStageExpr(u, stage.exprs[a], f.cols, stage.expr_col_maps[a]);
    if (!r) {
      return false;
    }
    serr = u.Or(serr, r->second);
    const SsaLane& ln = r->first;
    Val *nn = u.Not(ln.is_null), *inc = u.Z64(nn);
    nexts[b + 1] = u.Add(f.phis[b + 1], inc);
    if (kind == Agg::kCountExpr) {
      nexts[b] = u.Add(f.phis[b], inc);
    } else if (kind == Agg::kSumInt64) {
      auto [sv, so] = EmitOvf(u, Intr::sadd_with_overflow, f.phis[b], ln.bits);
      ovf_flags[a] = u.And(nn, so);
      any_ovf = u.Or(any_ovf, ovf_flags[a]);
      Val* upd = u.Sel(nn, sv, f.phis[b]);
      nexts[b] = upd;
      nexts[b + 2] = u.Sel(u.Slt(upd, f.phis[b + 2]), upd, f.phis[b + 2]);
      nexts[b + 3] = u.Sel(u.Sgt(upd, f.phis[b + 3]), upd, f.phis[b + 3]);
    } else if (kind == Agg::kSumDouble || kind == Agg::kAvgDouble) {
      Val* val_f = EmitLaneToF64(u, ln);
      Val* val_b = u.b.CreateBitCast(val_f, u.i64);
      Val* cur_f = u.b.CreateBitCast(f.phis[b], u.b.getDoubleTy());
      Val* sum_f = u.b.CreateFAdd(cur_f, val_f);
      Val* sum_b = u.b.CreateBitCast(sum_f, u.i64);
      Val* ovf = u.And(nn, u.And(u.And(EmitIsFiniteBits(u, f.phis[b]),
                                       EmitIsFiniteBits(u, val_b)),
                                 EmitIsInfBits(u, sum_b)));
      serr = u.Or(serr, ovf);
      nexts[b] = u.Sel(nn, sum_b, f.phis[b]);
    } else if (kind == Agg::kMinDouble || kind == Agg::kMaxDouble) {
      Val* val_f = EmitLaneToF64(u, ln);
      Val* val_b = u.b.CreateBitCast(val_f, u.i64);
      Val* cur_f = u.b.CreateBitCast(f.phis[b], u.b.getDoubleTy());
      Val* is_nan = u.b.CreateFCmpUNO(val_f, val_f);
      serr = u.Or(serr, u.And(nn, is_nan));
      Val* better = kind == Agg::kMinDouble ? u.b.CreateFCmpOLT(val_f, cur_f)
                                            : u.b.CreateFCmpOGT(val_f, cur_f);
      nexts[b] = u.Sel(u.And(nn, u.Or(u.Eq(f.phis[b + 1], u.I64(0)), better)),
                       val_b, f.phis[b]);
    } else {
      Val* better = kind == Agg::kMinInt64 ? u.Slt(ln.bits, f.phis[b])
                                           : u.Sgt(ln.bits, f.phis[b]);
      nexts[b] = u.Sel(u.And(nn, u.Or(u.Eq(f.phis[b + 1], u.I64(0)), better)),
                       ln.bits, f.phis[b]);
    }
  }
  nexts[0] = u.Add(f.phis[0], u.I64(1));
  BB* surv_end = f.survive_bb;
  if (!has_sum) {
    CBr(u, serr, f.err_bb, f.latch_bb, f.unlikely);
  } else {
    BB *chk = u.BB(f.inner_fn, "sum_check"),
       *ovf_bb = u.BB(f.inner_fn, "sum_ovf");
    CBr(u, serr, f.err_bb, chk, f.unlikely);
    SetIP(u, chk);
    CBr(u, any_ovf, ovf_bb, f.latch_bb, f.unlikely);
    SetIP(u, ovf_bb);
    for (size_t a = 0; a < na; ++a) {
      if (ovf_flags[a] != nullptr) {
        u.Store(u.Z8(ovf_flags[a]), fptr(a, 2));
      }
    }
    Ret(u, I8(u, 1));
    surv_end = chk;
  }
  f.Finish(u, stage, nexts, surv_end);
  for (size_t a = 0; a < na; ++a) {
    for (size_t s = 0; s < nf_of(a); ++s) {
      u.Store(f.phis[base[a] + s], fptr(a, kFields[s]));
    }
  }
  u.Store(f.phis[0], f.out_ptrs[1]);
  Ret(u, I8(u, 0));
  EmitEncodedOuterTrampoline(u, stage.column_encodings, nullable, u.i8, 2,
                             outer_name, f.inner_fn, ForwardArgs);
  return true;
}
template <typename FnPtr, typename EmitPairFn>
OptS CompileStageModule(ValidatedStage stage, const Schema& schema,
                        span<const EncSpec> encs, const char* mod,
                        EmitPairFn&& emit_pair,
                        FnPtr JitStageProgram::Impl::* nn_slot,
                        FnPtr JitStageProgram::Impl::* nl_slot) {
  if (!FinalizeStageColumnsAndKey(&stage, schema, encs)) {
    return std::nullopt;
  }
  // Capture per-query column offsets before lookup (canonical Impl may differ).
  vector<uint16_t> refs = stage.referenced_columns;
  const string key = stage.cache_key;
  auto impl = stage_program_cache.GetOrCompile(
      key,
      [&]() -> StageImplPtr {
        InitializeLlvm();
        const auto t0 = Clock::now();
        const string nn = string(mod) + "_nonnull",
                     nl = string(mod) + "_nullable";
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
  return JitStageProgram::Impl::Wrap(std::move(impl), std::move(refs));
}
bool InitStage(ValidatedStage* stage, StageMode mode, size_t n,
               const BytecodeProgram* pred, const Schema& schema,
               span<const EncSpec> encs) {
  stage->mode = mode;
  if (n == 0 || n > kMaxStageOutputs) {
    return false;
  }
  if (pred != nullptr) {
    stage->predicate = ValidateForBranchlessJit(*pred, schema, encs);
    return stage->predicate.has_value();
  }
  return true;
}
}  // namespace
#endif  // TINYLAMB_HAS_LLVM
JitStageProgram::JitStageProgram(shared_ptr<Impl> impl,
                                 vector<uint16_t> referenced_columns)
    : impl_(std::move(impl)),
      referenced_columns_(std::move(referenced_columns)) {}
JitStageProgram::JitStageProgram(JitStageProgram&&) noexcept = default;
JitStageProgram& JitStageProgram::operator=(JitStageProgram&&) noexcept =
    default;
JitStageProgram::~JitStageProgram() = default;
#ifndef TINYLAMB_HAS_LLVM
OptS JitStageProgram::CompileFilterProject(const BytecodeProgram*,
                                           span<const BytecodeProgram>,
                                           const Schema&, span<const EncSpec>) {
  return std::nullopt;
}
OptS JitStageProgram::CompileFilterAggregate(const BytecodeProgram*,
                                             span<const AggSpec>, const Schema&,
                                             span<const EncSpec>) {
  return std::nullopt;
}
#else
OptS JitStageProgram::CompileFilterProject(
    const BytecodeProgram* predicate, span<const BytecodeProgram> outputs,
    const Schema& schema, span<const EncSpec> column_encodings) {
  ValidatedStage stage;
  if (!InitStage(&stage, StageMode::kFilterProject, outputs.size(), predicate,
                 schema, column_encodings)) {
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
  return CompileStageModule(
      std::move(stage), schema, column_encodings, "tinylamb_stage_fp",
      EmitStageFilterProjectKernelPair, &Impl::fp_nonnull, &Impl::fp_nullable);
}
OptS JitStageProgram::CompileFilterAggregate(
    const BytecodeProgram* predicate, span<const AggSpec> aggregates,
    const Schema& schema, span<const EncSpec> column_encodings) {
  ValidatedStage stage;
  if (!InitStage(&stage, StageMode::kFilterAggregate, aggregates.size(),
                 predicate, schema, column_encodings)) {
    return std::nullopt;
  }
  stage.agg_kinds.reserve(aggregates.size());
  stage.exprs.reserve(aggregates.size());
  for (const AggSpec& agg : aggregates) {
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
  return CompileStageModule(std::move(stage), schema, column_encodings,
                            "tinylamb_stage_fa", EmitStageFilterAggKernelPair,
                            &Impl::fa_nonnull, &Impl::fa_nullable);
}
#endif
OptS JitStageProgram::TryCompileFilterProject(
    const Expression& predicate, span<const Expression> outputs,
    const Schema& schema, span<const EncSpec> column_encodings) {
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
bool JitStageProgram::MergeAggState(Agg kind, AggState* dst,
                                    const AggState& src) noexcept {
  auto fail = [&] {
    if (dst != nullptr) {
      dst->overflow = 1;
    }
    return false;
  };
  if (dst == nullptr || dst->overflow != 0 || src.overflow != 0) {
    return fail();
  }
  if (kind == Agg::kCountStar || kind == Agg::kCountExpr) {
    int64_t next = 0;
    if (__builtin_add_overflow(dst->value, src.value, &next)) {
      return fail();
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
      return fail();
    }
    dst->min_prefix = std::min(dst->min_prefix, nmin);
    dst->max_prefix = std::max(dst->max_prefix, nmax);
    dst->value = next;
    dst->count += src.count;
    return true;
  }
  if (kind == Agg::kSumDouble || kind == Agg::kAvgDouble) {
    if (dst->count == 0) {
      *dst = src;
      return true;
    }
    const double l = std::bit_cast<double>(dst->value);
    const double r = std::bit_cast<double>(src.value);
    const double s = l + r;
    if (std::isfinite(l) && std::isfinite(r) && std::isinf(s)) {
      return fail();
    }
    dst->value = std::bit_cast<int64_t>(s);
    dst->count += src.count;
    return true;
  }
  if (kind == Agg::kMinDouble || kind == Agg::kMaxDouble) {
    const double sv = std::bit_cast<double>(src.value);
    const double dv = std::bit_cast<double>(dst->value);
    if (std::isnan(sv) || (dst->count != 0 && std::isnan(dv))) {
      return fail();
    }
    if (dst->count == 0 || (kind == Agg::kMinDouble ? (sv < dv) : (sv > dv))) {
      dst->value = src.value;
    }
    dst->count += src.count;
    return true;
  }
  if (kind == Agg::kMinInt64 || kind == Agg::kMaxInt64) {
    if (dst->count == 0 ||
        (kind == Agg::kMinInt64 ? (src.value < dst->value)
                                : (src.value > dst->value))) {
      dst->value = src.value;
    }
    dst->count += src.count;
    return true;
  }
  return false;
}
const vector<uint16_t>& JitStageProgram::ReferencedColumns() const noexcept {
  return referenced_columns_;
}
const vector<EncSpec>& JitStageProgram::ColumnEncodings() const noexcept {
  static const vector<EncSpec> kEmpty;
  return impl_ ? impl_->spec.column_encodings : kEmpty;
}
size_t JitStageProgram::OutputCount() const noexcept {
  return !impl_ ? 0
         : impl_->spec.mode == StageMode::kFilterProject
             ? impl_->spec.exprs.size()
             : impl_->spec.agg_kinds.size();
}
ValueType JitStageProgram::OutputType(size_t index) const noexcept {
  if (!impl_ || impl_->spec.mode != StageMode::kFilterProject ||
      index >= impl_->spec.exprs.size()) {
    return ValueType::kInt64;
  }
  return impl_->spec.exprs[index].result_type;
}
bool JitStageProgram::HasPredicate() const noexcept {
  return impl_ != nullptr && impl_->spec.predicate.has_value();
}
double JitStageProgram::CompileMilliseconds() const noexcept {
  return impl_ ? impl_->compile_ms : 0.0;
}
TINYLAMB_JIT_CALL_BOUNDARY
bool JitStageProgram::ExecuteFilterProject(
    span<const ColIn> columns, size_t count, span<int64_t* const> out_values,
    span<uint8_t* const> out_nulls, size_t* out_count,
    span<uint8_t> out_any_nulls, uint32_t* out_selected_indices) const {
  const auto& st = impl_->spec;
  const size_t m = st.exprs.size();
  if (st.mode != StageMode::kFilterProject || out_count == nullptr ||
      columns.size() != st.referenced_columns.size() ||
      out_values.size() != m || out_nulls.size() != m ||
      (!out_any_nulls.empty() && out_any_nulls.size() != m)) {
    return false;
  }
  if (count == 0) {
    *out_count = 0;
    std::ranges::fill(out_any_nulls, uint8_t{0});
    return true;
  }
  if (!ValidateRuntimeColumns(st.column_encodings, columns) ||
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
  auto slice = [&](const ColDesc* d, size_t off, size_t n) {
    for (size_t j = 0; j < m; ++j) {
      s_vals[j] = out_values[j] + total_out;
      s_nulls[j] = out_nulls[j] + total_out;
    }
    uint32_t* s_sel = out_selected_indices != nullptr
                          ? out_selected_indices + total_out
                          : nullptr;
    uint64_t written = 0;
    if (CallJit(fn, d, U64(n), s_vals.data(), s_nulls.data(), s_any.data(),
                &written, s_sel) != 0) {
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
  };
  if (!RunKernelSlices(st.column_encodings, columns, count, any_nulls, slice)) {
    return false;
  }
  *out_count = total_out;
  std::copy_n(any_acc.data(), out_any_nulls.size(), out_any_nulls.data());
  return true;
}
TINYLAMB_JIT_CALL_BOUNDARY
bool JitStageProgram::ExecuteFilterAggregate(
    span<const ColIn> columns, size_t count, span<AggState> states,
    uint64_t* out_selected_rows) const {
  if (!impl_) {
    return false;
  }
  const auto& st = impl_->spec;
  const size_t na = st.agg_kinds.size();
  if (st.mode != StageMode::kFilterAggregate ||
      columns.size() != st.referenced_columns.size() || states.size() != na) {
    return false;
  }
  if (count == 0) {
    SetOpt(out_selected_rows, uint64_t{0});
    return true;
  }
  if (!ValidateRuntimeColumns(st.column_encodings, columns) ||
      std::ranges::any_of(states,
                          [](const auto& s) { return s.overflow != 0; })) {
    return false;
  }
  const bool any_nulls = AnyInputHasNulls(columns);
  auto fn = any_nulls ? impl_->fa_nullable : impl_->fa_nonnull;
  // Stage into a stack copy so faults leave `states` untouched except overflow.
  array<AggState, kMaxStageOutputs> work{};
  std::copy_n(states.data(), na, work.data());
  uint64_t total_sel = 0;
  auto slice = [&](const ColDesc* d, size_t, size_t n) {
    uint64_t s_sel = 0;
    if (CallJit(fn, d, U64(n), work.data(), &s_sel) != 0) {
      for (size_t a = 0; a < na; ++a) {
        if (work[a].overflow != 0) {
          states[a].overflow = 1;
        }
      }
      return false;
    }
    total_sel += s_sel;
    return true;
  };
  if (!RunKernelSlices(st.column_encodings, columns, count, any_nulls, slice)) {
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
struct JitGroupAggKernel::Impl {
  using ExecFn = uint64_t (*)(const uint32_t*, uint64_t, const int64_t* const*,
                              const uint8_t* const*, JitGroupAggSlot*,
                              uint8_t*);
#ifdef TINYLAMB_HAS_LLVM
  shared_ptr<const jit_detail::CompiledModuleHandle> jit;
#endif
  ExecFn fn{nullptr};
  size_t agg_count{0};
  double compile_ms{0.0};
};
#ifdef TINYLAMB_HAS_LLVM
namespace {
using GroupAggImplPtr = shared_ptr<JitGroupAggKernel::Impl>;
using GroupAggCache = jit_detail::SingleflightJitCache<string, GroupAggImplPtr>;
// NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
GroupAggCache& group_agg_cache = *new GroupAggCache(128, size_t{8} << 20);

bool EmitGroupAggKernel(IrUnit& u, span<const JitGroupAggSpec> specs,
                        string_view fn_name) {
  const size_t na = specs.size();
  auto* slot_ty = llvm::StructType::get(*u.ctx, {u.i64, u.i64});
  auto* fn = u.CreateFn(u.i64, {u.ptr, u.i64, u.ptr, u.ptr, u.ptr, u.ptr},
                        fn_name, LFn::ExternalLinkage, {}, {0, 2, 3});
  auto* it = fn->arg_begin();
  Val *gids = it++, *count = it++, *col_vals = it++, *col_nulls = it++,
      *slots = it++, *metas = it++;
  auto md = [&](uint32_t w) { return llvm::ConstantAsMetadata::get(u.I32(w)); };
  llvm::MDNode* unlikely = llvm::MDNode::get(
      *u.ctx,
      {llvm::MDString::get(*u.ctx, "branch_weights"), md(1), md(100000)});

  BB *entry = u.BB(fn, "entry"), *loop = u.BB(fn, "loop"),
     *body = u.BB(fn, "body"), *store_bb = u.BB(fn, "store"),
     *err_bb = u.BB(fn, "err"), *exit_bb = u.BB(fn, "exit");

  SetIP(u, entry);
  vector<Val*> val_ptrs(na, nullptr), null_ptrs(na, nullptr);
  for (size_t a = 0; a < na; ++a) {
    if (specs[a].kind != Agg::kCountStar) {
      val_ptrs[a] = u.LoadAt(u.ptr, col_vals, u.I64(a));
      if (specs[a].nullable) {
        null_ptrs[a] = u.LoadAt(u.ptr, col_nulls, u.I64(a));
      }
    }
  }
  Br(u, loop);

  SetIP(u, loop);
  Phi* idx = u.b.CreatePHI(u.i64, 2, "idx");
  idx->addIncoming(u.I64(0), entry);
  CBr(u, u.Ult(idx, count), body, exit_bb);

  SetIP(u, body);
  Val* gid = u.Z64(u.LoadAt(u.i32, gids, idx));
  Val* base_off = na == 1 ? gid : u.Mul(gid, u.I64(na));
  Val* row_err = BFalse(u);
  Ty* f64 = u.b.getDoubleTy();
  Val* f64_zero = llvm::ConstantFP::get(f64, 0.0);

  vector<Val*> offs(na), new_cnts(na), new_vals(na), write_metas(na);
  for (size_t a = 0; a < na; ++a) {
    const auto& sp = specs[a];
    Val* off = a == 0 ? base_off : u.Add(base_off, u.I64(a));
    offs[a] = off;
    Val* cnt_ptr = Gep(u, slot_ty, slots, {off, u.I32(0)});
    Val* val_ptr = Gep(u, slot_ty, slots, {off, u.I32(1)});
    Val* old_cnt = u.Load(u.i64, cnt_ptr);
    if (sp.kind == Agg::kCountStar) {
      new_cnts[a] = u.Add(old_cnt, u.I64(1));
      new_vals[a] = nullptr;
      write_metas[a] = BFalse(u);
      continue;
    }
    Val* nn = sp.nullable ? u.Eq(u.LoadAt(u.i8, null_ptrs[a], idx), I8(u, 0))
                          : BTrue(u);
    Val* inc = u.Z64(nn);
    new_cnts[a] = u.Add(old_cnt, inc);
    if (sp.kind == Agg::kCountExpr) {
      new_vals[a] = nullptr;
      write_metas[a] = BFalse(u);
      continue;
    }
    Val* old_val = u.Load(u.i64, val_ptr);
    Val* raw = u.LoadAt(u.i64, val_ptrs[a], idx);
    Val* first = u.Eq(old_cnt, u.I64(0));
    write_metas[a] = sp.meta_kind_byte != 0 ? u.And(nn, first) : BFalse(u);
    if (sp.kind == Agg::kSumInt64) {
      Val* cur = u.Sel(first, u.I64(0), old_val);
      auto [sv, so] = EmitOvf(u, Intr::sadd_with_overflow, cur, raw);
      row_err = u.Or(row_err, u.And(nn, so));
      new_vals[a] = u.Sel(nn, sv, old_val);
    } else if (sp.kind == Agg::kMinInt64 || sp.kind == Agg::kMaxInt64) {
      Val* better =
          sp.kind == Agg::kMinInt64 ? u.Slt(raw, old_val) : u.Sgt(raw, old_val);
      new_vals[a] = u.Sel(u.And(nn, u.Or(first, better)), raw, old_val);
    } else if (sp.kind == Agg::kSumDouble || sp.kind == Agg::kAvgDouble) {
      Val* val_f = sp.input_is_int64 ? u.b.CreateSIToFP(raw, f64)
                                     : u.b.CreateBitCast(raw, f64);
      Val* val_b = u.b.CreateBitCast(val_f, u.i64);
      Val* cur_f = u.Sel(first, f64_zero, u.b.CreateBitCast(old_val, f64));
      Val* sum_f = u.b.CreateFAdd(cur_f, val_f);
      Val* sum_b = u.b.CreateBitCast(sum_f, u.i64);
      Val* bad = u.Or(u.Not(EmitIsFiniteBits(u, val_b)),
                      u.Not(EmitIsFiniteBits(u, sum_b)));
      row_err = u.Or(row_err, u.And(nn, bad));
      new_vals[a] = u.Sel(nn, sum_b, old_val);
    } else if (sp.kind == Agg::kMinDouble || sp.kind == Agg::kMaxDouble) {
      Val* val_f = u.b.CreateBitCast(raw, f64);
      Val* cur_f = u.b.CreateBitCast(old_val, f64);
      Val* is_nan = u.b.CreateFCmpUNO(val_f, val_f);
      row_err = u.Or(row_err, u.And(nn, is_nan));
      Val* better = sp.kind == Agg::kMinDouble
                        ? u.b.CreateFCmpOLT(val_f, cur_f)
                        : u.b.CreateFCmpOGT(val_f, cur_f);
      new_vals[a] = u.Sel(u.And(nn, u.Or(first, better)), raw, old_val);
    } else {
      return false;
    }
  }
  CBr(u, row_err, err_bb, store_bb, unlikely);

  SetIP(u, store_bb);
  for (size_t a = 0; a < na; ++a) {
    Val* off = offs[a];
    u.Store(new_cnts[a], Gep(u, slot_ty, slots, {off, u.I32(0)}));
    if (new_vals[a] != nullptr) {
      u.Store(new_vals[a], Gep(u, slot_ty, slots, {off, u.I32(1)}));
    }
    if (specs[a].meta_kind_byte != 0) {
      Val* old_m = u.LoadAt(u.i8, metas, off);
      Val* new_m = u.Sel(write_metas[a], I8(u, specs[a].meta_kind_byte), old_m);
      u.StoreAt(u.i8, new_m, metas, off);
    }
  }
  Val* next_idx = u.Add(idx, u.I64(1));
  idx->addIncoming(next_idx, store_bb);
  Br(u, loop);

  SetIP(u, err_bb);
  Ret(u, idx);

  SetIP(u, exit_bb);
  Ret(u, count);
  return true;
}
}  // namespace
#endif  // TINYLAMB_HAS_LLVM

JitGroupAggKernel::JitGroupAggKernel(shared_ptr<Impl> impl)
    : impl_(std::move(impl)) {}
JitGroupAggKernel::JitGroupAggKernel(JitGroupAggKernel&&) noexcept = default;
JitGroupAggKernel& JitGroupAggKernel::operator=(JitGroupAggKernel&&) noexcept =
    default;
JitGroupAggKernel::~JitGroupAggKernel() = default;

#ifndef TINYLAMB_HAS_LLVM
optional<JitGroupAggKernel> JitGroupAggKernel::Compile(
    span<const JitGroupAggSpec>) {
  return std::nullopt;
}
#else
optional<JitGroupAggKernel> JitGroupAggKernel::Compile(
    span<const JitGroupAggSpec> specs) {
  if (specs.empty() || specs.size() > 32) {
    return std::nullopt;
  }
  string key = "GA;";
  key.reserve(specs.size() * 8 + 8);
  for (const auto& sp : specs) {
    key.append(Str(sp.kind) + ":" + Str(sp.meta_kind_byte) + ":" +
               (sp.input_is_int64 ? '1' : '0') + (sp.nullable ? '1' : '0') +
               ';');
  }
  auto impl = group_agg_cache.GetOrCompile(
      key,
      [&]() -> GroupAggImplPtr {
        InitializeLlvm();
        const auto t0 = Clock::now();
        IrUnit u("tinylamb_group_agg");
        if (!EmitGroupAggKernel(u, specs, "tinylamb_group_agg_exec")) {
          return nullptr;
        }
        auto jit = u.Compile("tinylamb_group_agg");
        auto fn = jit ? jit->Lookup<Impl::ExecFn>("tinylamb_group_agg_exec")
                      : nullptr;
        if (fn == nullptr) {
          return nullptr;
        }
        auto out = std::make_shared<Impl>();
        out->jit = std::move(jit);
        out->fn = fn;
        out->agg_count = specs.size();
        out->compile_ms = ElapsedMs(t0);
        return out;
      },
      [](const GroupAggImplPtr& p) {
        return p && p->jit ? p->jit->ChargedBytes() : 0;
      });
  return impl ? optional<JitGroupAggKernel>(JitGroupAggKernel(std::move(impl)))
              : std::nullopt;
}
#endif

size_t JitGroupAggKernel::Execute(const uint32_t* gids, size_t count,
                                  const int64_t* const* col_vals,
                                  const uint8_t* const* col_nulls,
                                  JitGroupAggSlot* slots,
                                  uint8_t* metas) const noexcept {
  if (!impl_ || impl_->fn == nullptr || count == 0) {
    return count;
  }
  return static_cast<size_t>(
      CallJit(impl_->fn, gids, U64(count), col_vals, col_nulls, slots, metas));
}

size_t JitGroupAggKernel::AggCount() const noexcept {
  return impl_ ? impl_->agg_count : 0;
}

double JitGroupAggKernel::CompileMilliseconds() const noexcept {
  return impl_ ? impl_->compile_ms : 0.0;
}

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
