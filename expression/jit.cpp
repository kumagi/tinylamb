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
#include <numeric>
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
#include "common/memory_budget.hpp"
#include "common/platform/int128_conversion.hpp"
#include "common/platform/process.hpp"
#include "common/regex_guard.hpp"
#include "common/string_util.hpp"
#include "common/value_type.hpp"
#include "expression/binary_expression.hpp"
#include "expression/bytecode.hpp"
#include "expression/cast_expression.hpp"
#include "expression/data_chunk.hpp"
#include "expression/evaluation_context.hpp"
#include "expression/exact_sum.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/jit_batch.hpp"
#include "expression/jit_runtime.hpp"
#include "expression/lamb_numeric.hpp"
#include "expression/lamb_stage_arena.hpp"
#include "expression/padded_text.hpp"
#include "expression/repeated_text.hpp"
#include "expression/replaced_text.hpp"
#include "expression/reversed_text.hpp"
#include "expression/stage_opt.hpp"
#include "expression/stage_program.hpp"
#include "expression/text_encoding.hpp"
#include "type/date.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#ifdef TINYLAMB_HAS_LLVM
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wcpp"
#include <llvm/ADT/SmallVector.h>
#include <llvm/Analysis/AliasAnalysis.h>
#include <llvm/Analysis/CFG.h>
#include <llvm/IR/Constants.h>
#include <llvm/IR/GlobalVariable.h>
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

StatusOr<const StringSlice*> LambStageArena::TextResult(
    ScalarFunctionId id, bool bytes, std::string_view input,
    std::optional<std::string_view> second, int64_t arg,
    std::optional<int64_t> length,
    std::optional<std::string_view> replacement) {
  RETURN_IF_FAIL(GetStatus());
  const StringSlice* result;
  if (id == ScalarFunctionId::kConcat && second) {
    result = Concat(input, *second);
  } else if (TextEncoding::Encodes(id) || TextEncoding::Decodes(id)) {
    ASSIGN_OR_RETURN(TextEncoding, text, TextEncoding::Prepare(id, input));
    result = MakeSlice(text.Size(), [&](char* dst) { text.WriteTo(dst); });
  } else if (id == ScalarFunctionId::kUpper || id == ScalarFunctionId::kLower) {
    const bool upper = id == ScalarFunctionId::kUpper;
    const size_t size =
        bytes ? input.size() : WriteUnicodeCase(input, upper, {});
    result = MakeSlice(size, [&](char* dst) {
      if (bytes) {
        for (char c : input) *dst++ = upper ? AsciiToUpper(c) : AsciiToLower(c);
      } else if (WriteUnicodeCase(input, upper, {dst, size}) != size) {
        RecordFailure(StatusCode::kCorrupt);
      }
    });
  } else if (id == ScalarFunctionId::kReverse ||
             id == ScalarFunctionId::kByteReverse) {
    if (!bytes && id == ScalarFunctionId::kByteReverse) return Status::kCorrupt;
    const ReversedText text(input, bytes);
    result = MakeSlice(text.Size(), [&](char* dst) { text.WriteTo(dst); });
  } else if (id == ScalarFunctionId::kReplace && second && replacement) {
    ASSIGN_OR_RETURN(ReplacedText, text,
                     ReplacedText::Prepare(input, *second, *replacement));
    result = MakeSlice(text.Size(), [&](char* dst) { text.WriteTo(dst); });
  } else if (id == ScalarFunctionId::kLpad || id == ScalarFunctionId::kRpad) {
    ASSIGN_OR_RETURN(
        PaddedText, text,
        PaddedText::Prepare(input, bytes, arg, replacement.value_or(" "),
                            id == ScalarFunctionId::kLpad));
    result = MakeSlice(text.Size(), [&](char* dst) { text.WriteTo(dst); });
  } else if (id == ScalarFunctionId::kRepeat) {
    ASSIGN_OR_RETURN(RepeatedText, text, RepeatedText::Prepare(input, arg));
    result = MakeSlice(text.Size(), [&](char* dst) { text.WriteTo(dst); });
  } else if ((id == ScalarFunctionId::kRegexpReplace ||
              id == ScalarFunctionId::kByteRegexpReplace) &&
             second && replacement) {
    // Allocate only the measured output. Borrow also handles an unchanged
    // input or a direct capture, without copying into a temporary string.
    const RegexOutput output{
        this, [](void* context, size_t size) -> StatusOr<char*> {
          auto& arena = *static_cast<LambStageArena*>(context);
          if (auto* dst = arena.Allocate(size)) return dst;
          return arena.GetStatus();
        }};
    ASSIGN_OR_RETURN(
        std::string_view, part,
        ReplaceCheckedRegexInto(input, *second, *replacement, bytes, output));
    result = Borrow(part);
  } else if ((id == ScalarFunctionId::kRegexpExtract ||
              id == ScalarFunctionId::kByteRegexpExtract ||
              id == ScalarFunctionId::kRegexpSubstr) &&
             second) {
    ASSIGN_OR_RETURN(
        std::optional<std::string_view>, match,
        RegexExtractView(input, bytes, *second, length.value_or(1)));
    if (!match) return static_cast<const StringSlice*>(nullptr);
    result = Borrow(*match);
  } else if (LambScalar::IsTrim(id)) {
    ASSIGN_OR_RETURN(std::string_view, part,
                     TrimView(input, bytes, id, second));
    result = Borrow(part);
  } else if (LambScalar::IsSubstring(id)) {
    ASSIGN_OR_RETURN(std::string_view, part,
                     SubstringView(input, bytes, id, arg, length));
    result = Borrow(part);
  } else {
    return Status::kCorrupt;
  }
  if (!result) return GetStatus();
  return result;
}

namespace {
struct SignedDivMagicI64 {
  int64_t mul{};
  uint64_t shift_and_flags{};
};

// Granlund-Montgomery / Hacker's Delight (2nd ed., Fig. 10-1) signed 64-bit
// division magic for truncating-toward-zero division x / d. Kept outside
// TINYLAMB_HAS_LLVM so PopulateLambDerivedFrame and JIT codegen share it.
[[nodiscard]] SignedDivMagicI64 ComputeSignedDivMagicI64(int64_t d) noexcept {
  if (d == 0) {
    return {0, static_cast<uint64_t>(LambScalar::kDerivedErrSql)
                   << LambScalar::kDivMagicErrShift};
  }
  if (d == 1) return {0, LambScalar::kDivMagicPosOne};
  if (d == -1) return {0, LambScalar::kDivMagicNegOne};
  constexpr uint64_t kTwo63 = uint64_t{1} << 63U;
  const uint64_t ud = std::bit_cast<uint64_t>(d);
  const uint64_t ad = d < 0 ? (uint64_t{0} - ud) : ud;
  const uint64_t t = kTwo63 + (ud >> 63U);
  const uint64_t anc = t - 1U - (t % ad);
  uint64_t p = 63U;
  uint64_t q1 = kTwo63 / anc;
  uint64_t r1 = kTwo63 - q1 * anc;
  uint64_t q2 = kTwo63 / ad;
  uint64_t r2 = kTwo63 - q2 * ad;
  uint64_t delta = 0;
  do {
    ++p;
    q1 *= 2U;
    r1 *= 2U;
    if (r1 >= anc) {
      ++q1;
      r1 -= anc;
    }
    q2 *= 2U;
    r2 *= 2U;
    if (r2 >= ad) {
      ++q2;
      r2 -= ad;
    }
    delta = ad - r2;
  } while (q1 < delta || (q1 == delta && r1 == 0));
  const uint64_t mag = q2 + 1U;
  const int64_t mul = std::bit_cast<int64_t>(d < 0 ? (uint64_t{0} - mag) : mag);
  uint64_t flags = (p - 64U) & LambScalar::kDivMagicShiftMask;
  if (d > 0 && mul < 0) flags |= LambScalar::kDivMagicAdd;
  if (d < 0 && mul > 0) flags |= LambScalar::kDivMagicSub;
  if (d > 1 && (ud & (ud - 1U)) == 0) flags |= LambScalar::kDivMagicPow2;
  return {mul, flags};
}
}  // namespace

bool PopulateLambDerivedFrame(const LambScalar& program,
                              std::span<int64_t> words) noexcept {
  if (program.num_derived == 0) return true;
  if (words.size() < program.FrameHeaderWords()) return false;
  auto read_slice = [&](uint32_t slot, int64_t* off_out,
                        std::string_view* text_out) noexcept -> bool {
    if (slot >= program.num_frame_slots) return false;
    const int64_t off = words[slot];
    if (off < 0 || static_cast<uint64_t>(off) < program.FrameHeaderWords() ||
        static_cast<uint64_t>(off) >= words.size())
      return false;
    const size_t uoff = static_cast<size_t>(off);
    const int64_t len = words[uoff];
    if (len < 0) return false;
    const uint64_t ulen = static_cast<uint64_t>(len);
    const size_t avail_words = words.size() - uoff - 1;
    if ((ulen + 7U) / 8U > avail_words) return false;
    *off_out = off;
    *text_out = LambScalar::LiteralText(words.data() + uoff);
    return true;
  };
  using DK = LambScalar::DerivedKind;
  for (const auto& inst : program.code) {
    if (inst.kind != LambScalar::Kind::kDerivedFrame) continue;
    if (inst.lhs >= program.num_derived || inst.rhs >= program.num_frame_slots)
      return false;
    const size_t dst = program.DerivedWordOffset(inst.lhs);
    switch (inst.GetDerivedKind()) {
      case DK::kLikeDesc: {
        int64_t off = 0;
        std::string_view pat;
        if (!read_slice(inst.rhs, &off, &pat)) return false;
        if (HasTrailingUnescapedBackslash(pat)) {
          words[dst] = std::bit_cast<int64_t>(UINT64_MAX);
          words[dst + 1] = LambScalar::kDerivedErrSql;
          break;
        }
        using enum LiteralLikePattern::Kind;
        const auto compiled = LiteralLikePattern::Compile(pat);
        const uint64_t len = (compiled && (compiled->kind == kExact ||
                                           compiled->kind == kPrefix))
                                 ? compiled->literal.size()
                                 : UINT64_MAX;
        words[dst] = std::bit_cast<int64_t>(len);
        words[dst + 1] = LambScalar::kDerivedErrOk;
        break;
      }
      case DK::kInSetDesc: {
        const CompiledInConstantSet* set = nullptr;
        if (!InExpression::FastInDisabled()) {
          const auto* expr =
              std::bit_cast<const InExpression*>(words[inst.rhs]);
          if (expr) {
            const auto* cand = expr->CompiledSetPtr().get();
            if (cand && cand->ValidForSize(expr->List().size()) &&
                cand->domain_type == inst.type) {
              set = cand;
            }
          }
        }
        words[dst] = std::bit_cast<int64_t>(set);
        words[dst + 1] =
            set ? LambScalar::kDerivedErrOk : LambScalar::kDerivedErrReplay;
        break;
      }
      case DK::kSliceHeader8: {
        int64_t off = 0;
        std::string_view text;
        if (!read_slice(inst.rhs, &off, &text) || text.size() > UINT32_MAX)
          return false;
        int64_t w0 = 0;
        int64_t w1 = 0;
        if (text.size() <= StringSlice::kInlineLimit) {
          const StringSlice s = StringSlice::MakeInline(text);
          std::memcpy(&w0, &s, sizeof(w0));
          std::memcpy(&w1, reinterpret_cast<const char*>(&s) + 8, sizeof(w1));
        } else {
          const StringSlice s = StringSlice::MakePointer(
              text.data(), static_cast<uint32_t>(text.size()));
          std::memcpy(&w0, &s, sizeof(w0));
          w1 = off;  // Copy-relocatable body word offset.
        }
        words[dst] = w0;
        words[dst + 1] = w1;
        break;
      }
      case DK::kDivMagicI64: {
        const SignedDivMagicI64 magic =
            ComputeSignedDivMagicI64(words[inst.rhs]);
        words[dst] = magic.mul;
        words[dst + 1] = std::bit_cast<int64_t>(magic.shift_and_flags);
        break;
      }
      default:
        return false;
    }
  }
  return true;
}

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

inline constexpr uint8_t kNoTierOverride = 0xFFU;
std::atomic<uint8_t> g_test_tier_override{kNoTierOverride};
std::atomic<uint64_t> g_overlap_violations{0};

uint8_t ParseJitTierEnv(const char* raw) noexcept {
  if (raw == nullptr || raw[0] == '\0' || raw[1] != '\0') {
    return kNoTierOverride;
  }
  switch (raw[0]) {
    case 'a':
    case 'A':
      return static_cast<uint8_t>(JitCompileTier::kTierA);
    case 'b':
    case 'B':
      return static_cast<uint8_t>(JitCompileTier::kTierB);
    case 'd':
    case 'D':
      return static_cast<uint8_t>(JitCompileTier::kTierD);
    default:
      return kNoTierOverride;
  }
}

struct CachedEnvTier {
  // Packed atomic state: ((observed_gen + 1) << 8) | tier_or_0xFF.
  // Adding 1 ensures state == 0 always forces an initial lookup even if
  // EnvGeneration() starts at 0.
  std::atomic<uint64_t> state{0};
  [[nodiscard]] uint8_t Get() noexcept {
    uint64_t gen = platform::EnvGeneration();
    uint64_t snap = state.load(std::memory_order_acquire);
    for (;;) {
      const uint64_t tag = gen + 1ULL;
      if ((snap >> 8) == tag) {
        return static_cast<uint8_t>(snap & 0xFFULL);
      }
      const uint8_t parsed =
          ParseJitTierEnv(platform::GetEnv("TINYLAMB_JIT_TIER"));
      if (const uint64_t post = platform::EnvGeneration(); post != gen) {
        gen = post;
        continue;
      }
      const uint64_t desired = (tag << 8) | parsed;
      while ((snap >> 8) < tag) {
        if (state.compare_exchange_weak(snap, desired,
                                        std::memory_order_release,
                                        std::memory_order_acquire)) {
          return parsed;
        }
      }
      if ((snap >> 8) != tag) {
        gen = platform::EnvGeneration();
      }
    }
  }
};
CachedEnvTier g_jit_tier_env;

#ifdef TINYLAMB_HAS_LLVM
// Lean middle-end pipeline for Tier A (M5): inlines single-use M2 inner
// trampolines (lowering their `noalias` params into `!alias.scope`/`!noalias`
// metadata without stack-passed ABI args), then simplifies explicit-SIMD and
// single-row kernels without running LoopVectorize or SLPVectorize. Using
// PassBuilder's textual parser avoids pass-constructor drift across LLVM
// 19/21/23; `no-verify-fixpoint` matches `default<O2>` because textual
// `instcombine` defaults to verifying a 1-iteration fixpoint via fatal error.
inline constexpr llvm::StringLiteral kTierAPipeline =
    "always-inline,"
    "function(sroa,early-cse,instcombine<no-verify-fixpoint>,simplifycfg,"
    "loop-mssa(licm),gvn,dse,adce,instcombine<no-verify-fixpoint>,simplifycfg)";
inline constexpr llvm::StringLiteral kTierDPipeline = "function(mem2reg)";

void DisableLoopVectorization(llvm::Function& fn) {
  llvm::SmallVector<std::pair<const llvm::BasicBlock*, const llvm::BasicBlock*>,
                    8>
      backedges;
  llvm::FindFunctionBackedges(fn, backedges);
  if (backedges.empty()) {
    return;
  }
  auto& ctx = fn.getContext();
  auto* disable_vec = llvm::MDNode::get(
      ctx, {llvm::MDString::get(ctx, "llvm.loop.vectorize.enable"),
            llvm::ConstantAsMetadata::get(llvm::ConstantInt::getFalse(ctx))});
  auto* no_interleave = llvm::MDNode::get(
      ctx, {llvm::MDString::get(ctx, "llvm.loop.interleave.count"),
            llvm::ConstantAsMetadata::get(
                llvm::ConstantInt::get(llvm::Type::getInt32Ty(ctx), 1))});
  // Share one distinct MDNode across all latches of the same loop header so
  // LoopInfo::getLoopID() recognizes it on multi-latch loops.
  std::unordered_map<const llvm::BasicBlock*, const llvm::BasicBlock*>
      latch_to_header;
  std::unordered_map<const llvm::BasicBlock*, llvm::MDNode*> loop_ids;
  for (const auto& [latch, header] : backedges) {
    latch_to_header.try_emplace(latch, header);
    auto& loop_id = loop_ids[header];
    if (loop_id == nullptr) {
      loop_id =
          llvm::MDNode::getDistinct(ctx, {nullptr, disable_vec, no_interleave});
      loop_id->replaceOperandWith(0, loop_id);
    }
  }
  for (auto& bb : fn) {
    const auto it = latch_to_header.find(&bb);
    if (it == latch_to_header.end()) {
      continue;
    }
    if (auto* term = bb.getTerminator()) {
      term->setMetadata(llvm::LLVMContext::MD_loop, loop_ids[it->second]);
    }
  }
}

void StripForDiagnosticTier(llvm::Module& module) {
  for (auto& fn : module) {
    // Intrinsic declarations must keep their canonical LLVM attributes to
    // satisfy verifyModule.
    if (fn.isIntrinsic()) {
      continue;
    }
    RemoveOptionalFnAttrs(&fn);
    RemoveOptionalRetAttrs(&fn);
    for (unsigned i = 0; i < fn.arg_size(); ++i) {
      const bool keep_align =
          fn.hasParamAttribute(i, llvm::Attribute::ByVal) ||
          fn.hasParamAttribute(i, llvm::Attribute::StructRet);
      RemoveOptionalParamAttrs(&fn, i, keep_align);
    }
    if (fn.getMetadata(llvm::LLVMContext::MD_prof) != nullptr) {
      fn.setMetadata(llvm::LLVMContext::MD_prof, nullptr);
    }
    if (fn.isDeclaration()) {
      continue;
    }
    for (auto& bb : fn) {
      for (auto& inst : bb) {
        DropOptionalInstructionAnnotations(inst);
      }
    }
    DisableLoopVectorization(fn);
  }
}
#endif
}  // namespace

JitCompileTier ResolveJitCompileTier(JitCompileTier default_tier) noexcept {
  const uint8_t test_ov = g_test_tier_override.load(std::memory_order_acquire);
  if (test_ov < kJitCompileTierCount) {
    return static_cast<JitCompileTier>(test_ov);
  }
  const uint8_t env_ov = g_jit_tier_env.Get();
  if (env_ov < kJitCompileTierCount) {
    return static_cast<JitCompileTier>(env_ov);
  }
  return default_tier;
}

ScopedJitCompileTierForTest::ScopedJitCompileTierForTest(
    JitCompileTier tier) noexcept
    : prev_(g_test_tier_override.exchange(static_cast<uint8_t>(tier),
                                          std::memory_order_acq_rel)) {}

ScopedJitCompileTierForTest::~ScopedJitCompileTierForTest() noexcept {
  g_test_tier_override.store(prev_, std::memory_order_release);
}
JitCacheRegistry& JitCacheRegistry::Global() {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const instance = new JitCacheRegistry();
  static const ScopedReclaimHook hook(ReclaimStage::kColumnar, [](size_t n) {
    return instance->Reclaim(n, Mode::kReleaseCode);
  });
  return *instance;
}
void JitCacheRegistry::RegisterCache(ReclaimFn reclaim_fn) {
  std::scoped_lock lk(mu_);
  auto next = std::make_shared<std::vector<ReclaimFn>>();
  if (reclaim_fns_) *next = *reclaim_fns_;
  next->push_back(std::move(reclaim_fn));
  reclaim_fns_ = std::move(next);
}
size_t JitCacheRegistry::Reclaim(size_t target_bytes, Mode mode) noexcept {
  decltype(reclaim_fns_) snapshot;
  {
    std::unique_lock lk(mu_, std::try_to_lock);
    if (!lk.owns_lock() || !reclaim_fns_) return 0;
    snapshot = reclaim_fns_;
  }
  size_t freed = 0;
  for (const auto& fn : *snapshot) {
    if (target_bytes && freed >= target_bytes) break;
    freed += fn(target_bytes ? target_bytes - freed : 0, mode);
  }
  return freed;
}
#ifdef TINYLAMB_HAS_LLVM
CompiledModuleHandle::~CompiledModuleHandle() {
  if (tracker_ != nullptr && !IsJitProcessExiting()) {
    SharedOrcJitEngine::Global().RemoveTracker(tracker_);
  }
  if (charged_to_budget_ && charged_bytes_ > 0) {
    ProcessMemoryBudget::Global().Release(MemoryPoolKind::kColumnar,
                                          charged_bytes_);
  }
}
namespace {
std::atomic<SharedOrcJitEngine*> g_jit_engine_instance{nullptr};
}  // namespace
SharedOrcJitEngine& SharedOrcJitEngine::Global() {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const instance = [] {
    auto* engine = new SharedOrcJitEngine();
    g_jit_engine_instance.store(engine, std::memory_order_release);
    return engine;
  }();
  return *instance;
}
bool RegisterJitRuntimeSymbols(llvm::orc::LLJIT& jit);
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
  SetCodeGenOptLevel(*target, JitCompileTier::kTierB);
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
  if (!OkOrConsume(jit) || !RegisterJitRuntimeSymbols(**jit)) {
    return;
  }
  jtmb_ =
      std::make_unique<llvm::orc::JITTargetMachineBuilder>(std::move(*target));
  jit_ = std::move(*jit);
}
std::shared_ptr<const CompiledModuleHandle> SharedOrcJitEngine::CompileModule(
    unique_ptr<llvm::Module> input, unique_ptr<llvm::LLVMContext> context,
    std::string_view dump_tag, JitCompileTier tier) {
  // All exits must destroy the module before its context, independent of
  // the compiler's parameter destruction order.
  auto module = std::move(input);
  if (!jit_ || !jtmb_ || !module || !context) {
    return nullptr;
  }
  // Cache hits never reach this point. If the entire pool cannot hold
  // even the minimum code cache, compiling on every correlated activation
  // can dominate execution while repeatedly displacing other live data.
  const auto& budget = ProcessMemoryBudget::Global();
  const size_t columnar = budget.ColumnarPoolLimit();
  if ((columnar && columnar < JitCacheRegistry::kMinGlobalBudgetBytes) ||
      (!budget.Unlimited() &&
       budget.Limit() < JitCacheRegistry::kMinGlobalBudgetBytes)) {
    return nullptr;
  }
  if (static_cast<size_t>(tier) >= kJitCompileTierCount) {
    return nullptr;
  }
  auto machine = [&] {
    if (tier != JitCompileTier::kTierD) {
      return jtmb_->createTargetMachine();
    }
    llvm::orc::JITTargetMachineBuilder diag_jtmb(*jtmb_);
    SetCodeGenOptLevel(diag_jtmb, tier);
    return diag_jtmb.createTargetMachine();
  }();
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
  if (tier == JitCompileTier::kTierD) {
    StripForDiagnosticTier(*module);
    if (llvm::verifyModule(*module, &llvm::errs())) {
      return nullptr;
    }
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
    }
  }
  auto dump_ir = [&](const char* extension) {
    if (dump_prefix.empty()) return;
    std::error_code err;
    llvm::raw_fd_ostream ir(dump_prefix + extension, err);
    if (err) return;
    module->print(ir, nullptr);
    ir.close();
    // A diagnostic write failure must not abort the query on destruction.
    ir.clear_error();
  };
  dump_ir(".pre.ll");
  if (!g_disable_jit_opt_env.Get()) {
    llvm::LoopAnalysisManager lam;
    llvm::FunctionAnalysisManager fam;
    llvm::CGSCCAnalysisManager cgam;
    llvm::ModuleAnalysisManager mam;
    llvm::PassBuilder pb(machine->get());
    if (tier == JitCompileTier::kTierA) {
      fam.registerPass([&] { return pb.buildDefaultAAPipeline(); });
    }
    pb.registerModuleAnalyses(mam);
    pb.registerCGSCCAnalyses(cgam);
    pb.registerFunctionAnalyses(fam);
    pb.registerLoopAnalyses(lam);
    pb.crossRegisterProxies(lam, fam, cgam, mam);
    if (tier == JitCompileTier::kTierB) {
      pb.buildPerModuleDefaultPipeline(llvm::OptimizationLevel::O2)
          .run(*module, mam);
    } else {
      llvm::ModulePassManager mpm;
      const llvm::StringRef pipeline =
          tier == JitCompileTier::kTierA ? kTierAPipeline : kTierDPipeline;
      if (llvm::Error err = pb.parsePassPipeline(mpm, pipeline)) {
        llvm::consumeError(std::move(err));
        return nullptr;
      }
      mpm.run(*module, mam);
    }
    if (llvm::verifyModule(*module, &llvm::errs())) return nullptr;
  }
  dump_ir(".ll");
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
  compiles_by_tier_[static_cast<size_t>(tier)].fetch_add(1, kRelaxed);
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
uint64_t TotalJitCompilesForTest() noexcept {
#ifdef TINYLAMB_HAS_LLVM
  const auto* engine = g_jit_engine_instance.load(std::memory_order_acquire);
  return engine ? engine->TotalCompilesForTest() : 0;
#else
  return 0;
#endif
}
uint64_t TotalJitCompilesByTierForTest(JitCompileTier tier) noexcept {
#ifdef TINYLAMB_HAS_LLVM
  const auto* engine = g_jit_engine_instance.load(std::memory_order_acquire);
  return engine ? engine->TotalCompilesByTierForTest(tier) : 0;
#else
  (void)tier;
  return 0;
#endif
}
#ifdef TINYLAMB_HAS_LLVM
std::optional<std::string_view> TryGetHostTargetFeaturesLE() noexcept {
  const auto* engine = g_jit_engine_instance.load(std::memory_order_acquire);
  if (!engine || !engine->Available() ||
      !engine->HostDataLayout().isLittleEndian())
    return std::nullopt;
  return engine->TargetFeatures();
}
void DisableFnLoopVectorization(llvm::Function& fn) {
  DisableLoopVectorization(fn);
}
#endif
uint64_t TotalJitRemovalsForTest() noexcept {
#ifdef TINYLAMB_HAS_LLVM
  const auto* engine = g_jit_engine_instance.load(std::memory_order_acquire);
  return engine ? engine->TotalRemovalsForTest() : 0;
#else
  return 0;
#endif
}
void RecordOverlapViolation() noexcept {
  g_overlap_violations.fetch_add(1, std::memory_order_relaxed);
}
uint64_t TotalJitOverlapViolationsForTest() noexcept {
  return g_overlap_violations.load(std::memory_order_relaxed);
}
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
using i128 = platform::Int128;
using OptK = optional<JitInt64Kernels>;
using OptB = optional<JitBranchlessProgram>;
using Clock = std::chrono::steady_clock;
constexpr int64_t kI64Min = std::numeric_limits<int64_t>::min();
constexpr int64_t kI64Max = std::numeric_limits<int64_t>::max();
constexpr size_t kZeroNullSliceRows = 4096;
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
using ByteSpan = pair<const void*, size_t>;
// Overflow-safe half-open [a, a + an) vs [b, b + bn) overlap check.
bool ByteSpansOverlap(const void* a, size_t an, const void* b,
                      size_t bn) noexcept {
  if (a == nullptr || b == nullptr || an == 0 || bn == 0) {
    return false;
  }
  const auto a0 = reinterpret_cast<uintptr_t>(a);
  const auto b0 = reinterpret_cast<uintptr_t>(b);
  return a0 <= b0 ? (b0 - a0) < an : (a0 - b0) < bn;
}
bool ByteSpansOverlap(ByteSpan a, ByteSpan b) noexcept {
  return ByteSpansOverlap(a.first, a.second, b.first, b.second);
}
bool CheckedMulBytes(uint64_t count, size_t elem_bytes, size_t* out) noexcept {
  if (elem_bytes != 0 &&
      count > std::numeric_limits<size_t>::max() / elem_bytes) {
    return false;
  }
  *out = static_cast<size_t>(count) * elem_bytes;
  return true;
}
// Builds [base + start * elem_bytes, base + (start + count) * elem_bytes) via
// uintptr_t so out-of-range offsets never trigger pointer-arithmetic UB.
bool MakeByteSpan(const void* base, uint64_t start, uint64_t count,
                  size_t elem_bytes, ByteSpan* out) noexcept {
  if (base == nullptr || count == 0 || elem_bytes == 0) {
    *out = {nullptr, 0};
    return true;
  }
  size_t off = 0, bytes = 0;
  if (!CheckedMulBytes(start, elem_bytes, &off) ||
      !CheckedMulBytes(count, elem_bytes, &bytes)) {
    return false;
  }
  const auto addr = reinterpret_cast<uintptr_t>(base);
  if (off > std::numeric_limits<uintptr_t>::max() - addr ||
      bytes > std::numeric_limits<uintptr_t>::max() - (addr + off)) {
    return false;
  }
  *out = {reinterpret_cast<const void*>(addr + off), bytes};
  return true;
}
bool FailOverlap() noexcept {
  jit_detail::RecordOverlapViolation();
  return false;
}
// Populated only for Tier D diagnostic stage kernels (zero overhead on A/B).
struct StageDiagFrame {
  vector<uint8_t> input_elem_bytes;
  uint32_t literal_slots{};
};
static_assert(static_cast<uint8_t>(DecimalLayout::kNone) == 0);
static_assert(LambScalar::DecimalInput{}.layout == DecimalLayout::kNone);
static_assert(LambScalar::DecimalInput{}.scale == kUnspecifiedDecimalScale);

struct Numeric128Layout {
  int64_t hi;
  uint64_t lo;
  uint8_t scale;
};
static_assert(std::is_standard_layout_v<Numeric128> &&
              std::is_trivially_copyable_v<Numeric128> &&
              sizeof(Numeric128) == sizeof(Numeric128Layout) &&
              sizeof(Numeric128) == 24 && alignof(Numeric128) == 8 &&
              offsetof(Numeric128Layout, hi) == 0 &&
              offsetof(Numeric128Layout, lo) == 8 &&
              offsetof(Numeric128Layout, scale) == 16);
static_assert([] {
  constexpr auto n =
      Numeric128::FromRaw(0x0102030405060708LL, 0x1112131415161718ULL, 9);
  constexpr auto r = std::bit_cast<Numeric128Layout>(n);
  return r.hi == 0x0102030405060708LL && r.lo == 0x1112131415161718ULL &&
         r.scale == 9;
}());

#ifdef TINYLAMB_HAS_LLVM
StageDiagFrame BuildStageDiagFrame(
    const LambScalar& program,
    span<const LambScalar::DecimalInput> decimal_inputs = {}) {
  StageDiagFrame frame;
  for (const auto& inst : program.code) {
    if (inst.kind == LambScalar::Kind::kInput) {
      if (inst.lhs >= frame.input_elem_bytes.size()) {
        frame.input_elem_bytes.resize(inst.lhs + 1, 0);
      }
      size_t elem = sizeof(int64_t);
      if (LambScalar::SliceInput(inst.type)) {
        elem = sizeof(StringSlice);
      } else if (inst.type == ValueType::kNumeric) {
        const DecimalLayout dl = inst.lhs < decimal_inputs.size()
                                     ? decimal_inputs[inst.lhs].layout
                                     : DecimalLayout::kNone;
        elem = dl == DecimalLayout::kDec64    ? sizeof(int64_t)
               : dl == DecimalLayout::kDec128 ? sizeof(Decimal128Bits)
                                              : sizeof(Value);
      }
      frame.input_elem_bytes[inst.lhs] = static_cast<uint8_t>(elem);
    } else if (inst.Binding() == LambScalar::BindingScope::kQuery) {
      const uint32_t slot = (inst.kind == LambScalar::Kind::kInSet ||
                             inst.kind == LambScalar::Kind::kDerivedFrame)
                                ? inst.rhs
                                : inst.lhs;
      frame.literal_slots = std::max(frame.literal_slots, slot + 1);
    }
  }
  if (program.num_derived > 0) {
    frame.literal_slots = static_cast<uint32_t>(
        std::max<size_t>(frame.literal_slots, program.FrameHeaderWords()));
  }
  return frame;
}
#endif
// Allocation-free Tier D disjointness check for JitInt64Kernels::RunStage.
// Inputs may alias each other; every mutable output buffer must be disjoint
// from every other output buffer and from every accessed input range.
bool CheckStageDisjoint(span<const LambScalar::Output> outputs,
                        const uint32_t* selection, uint64_t count,
                        bool filtered, const StageDiagFrame& diag_filter,
                        span<const StageDiagFrame> diag_frames,
                        const LambScalar::Input* filter_inputs,
                        const int64_t* filter_literals,
                        const uint32_t* logical_rows,
                        const LambStageArena* arena) noexcept {
  size_t val_bytes = 0, null_bytes = 0, sel_bytes = 0;
  const uint64_t null_words = (count + 63U) / 64U;
  if ((!outputs.empty() &&
       (!CheckedMulBytes(count, sizeof(int64_t), &val_bytes) ||
        !CheckedMulBytes(null_words, sizeof(uint64_t), &null_bytes))) ||
      ((filtered || selection != nullptr) &&
       !CheckedMulBytes(count, sizeof(uint32_t), &sel_bytes))) {
    return FailOverlap();
  }
  const size_t num_outs = (outputs.size() * 2) + (filtered ? 1U : 0U);
  auto out_span = [&](size_t k) noexcept -> ByteSpan {
    if (k == outputs.size() * 2) {
      return {logical_rows, sel_bytes};
    }
    const auto& o = outputs[k / 2];
    return (k & 1U) == 0 ? ByteSpan{o.values, val_bytes}
                         : ByteSpan{o.nulls, null_bytes};
  };
  for (size_t i = 0; i < num_outs; ++i) {
    const ByteSpan oi = out_span(i);
    ByteSpan checked{};
    if (!MakeByteSpan(oi.first, 0, oi.second, 1, &checked)) {
      return FailOverlap();
    }
    for (size_t j = i + 1; j < num_outs; ++j) {
      if (ByteSpansOverlap(oi, out_span(j))) {
        return FailOverlap();
      }
    }
  }
  auto check_in = [&](ByteSpan in) noexcept -> bool {
    for (size_t i = 0; i < num_outs; ++i) {
      if (ByteSpansOverlap(out_span(i), in)) {
        return false;
      }
    }
    return true;
  };
  ByteSpan sp{};
  if (!MakeByteSpan(outputs.data(), 0, outputs.size(),
                    sizeof(LambScalar::Output), &sp) ||
      !check_in(sp) ||
      !MakeByteSpan(selection, 0, count, sizeof(uint32_t), &sp) ||
      !check_in(sp) ||
      !MakeByteSpan(arena, 0, 1, sizeof(LambStageArena), &sp) ||
      !check_in(sp)) {
    return FailOverlap();
  }
  uint64_t min_row = 0, max_row = count - 1;
  if (selection != nullptr) {
    uint32_t lo = selection[0], hi = selection[0];
    for (uint64_t i = 1; i < count; ++i) {
      lo = std::min(lo, selection[i]);
      hi = std::max(hi, selection[i]);
    }
    min_row = lo;
    max_row = hi;
  }
  const uint64_t row_span = (max_row - min_row) + 1;
  const uint64_t word_min = min_row >> 6;
  const uint64_t word_span = (max_row >> 6) - word_min + 1;
  auto check_frame = [&](const StageDiagFrame& frame,
                         const LambScalar::Input* inputs,
                         const int64_t* literals) noexcept -> bool {
    if (inputs != nullptr && !frame.input_elem_bytes.empty()) {
      if (!MakeByteSpan(inputs, 0, frame.input_elem_bytes.size(),
                        sizeof(LambScalar::Input), &sp) ||
          !check_in(sp)) {
        return false;
      }
      for (size_t s = 0; s < frame.input_elem_bytes.size(); ++s) {
        const size_t elem = frame.input_elem_bytes[s];
        if (elem == 0) continue;
        if (!MakeByteSpan(inputs[s].values, min_row, row_span, elem, &sp) ||
            !check_in(sp) ||
            !MakeByteSpan(inputs[s].nulls, word_min, word_span,
                          sizeof(uint64_t), &sp) ||
            !check_in(sp)) {
          return false;
        }
      }
    }
    if (literals != nullptr && frame.literal_slots > 0) {
      if (!MakeByteSpan(literals, 0, frame.literal_slots, sizeof(int64_t),
                        &sp) ||
          !check_in(sp)) {
        return false;
      }
    }
    return true;
  };
  if (filtered && !check_frame(diag_filter, filter_inputs, filter_literals)) {
    return FailOverlap();
  }
  for (size_t p = 0; p < diag_frames.size(); ++p) {
    if (!check_frame(diag_frames[p], outputs[p].inputs, outputs[p].literals)) {
      return FailOverlap();
    }
  }
  return true;
}
bool CheckPackedSelectionDisjoint(span<const JitPackedInput> columns,
                                  span<const JitPackedLayout> layouts,
                                  uint64_t count, const int64_t* literals,
                                  uint32_t literal_slots,
                                  const uint32_t* logical) noexcept {
  ByteSpan out_sp{}, sp{};
  if (!MakeByteSpan(logical, 0, count, sizeof(uint32_t), &out_sp)) {
    return FailOverlap();
  }
  if (literals != nullptr && literal_slots > 0) {
    if (!MakeByteSpan(literals, 0, literal_slots, sizeof(int64_t), &sp) ||
        ByteSpansOverlap(out_sp, sp)) {
      return FailOverlap();
    }
  }
  for (size_t i = 0; i < columns.size(); ++i) {
    const auto& col = columns[i];
    const auto& layout = layouts[i];
    const uint64_t code_bytes = ((col.first_row + count) * layout.bits + 7) / 8;
    if (!MakeByteSpan(col.codes.data(), 0, code_bytes, 1, &sp) ||
        ByteSpansOverlap(out_sp, sp) ||
        !MakeByteSpan(col.nulls, 0, count, sizeof(uint8_t), &sp) ||
        ByteSpansOverlap(out_sp, sp)) {
      return FailOverlap();
    }
    if (layout.dictionary && !col.dictionary.empty()) {
      if (!MakeByteSpan(col.dictionary.data(), 0, col.dictionary.size(), 1,
                        &sp) ||
          ByteSpansOverlap(out_sp, sp)) {
        return FailOverlap();
      }
    }
  }
  return true;
}
bool CheckProbeBatchDisjoint(const size_t* heads, size_t mask,
                             const int64_t* keys, const int64_t* column,
                             const uint32_t* selection, size_t base,
                             size_t begin, size_t count,
                             const size_t* out) noexcept {
  if (out == nullptr) return false;
  if (mask == std::numeric_limits<size_t>::max() ||
      begin > std::numeric_limits<size_t>::max() - count) {
    return FailOverlap();
  }
  const uint64_t buckets = uint64_t{mask} + 1;
  ByteSpan out_sp{}, sp{};
  if (!MakeByteSpan(out, 0, count, sizeof(size_t), &out_sp) ||
      !MakeByteSpan(heads, 0, buckets, sizeof(size_t), &sp) ||
      ByteSpansOverlap(out_sp, sp) ||
      !MakeByteSpan(keys, 0, buckets, sizeof(int64_t), &sp) ||
      ByteSpansOverlap(out_sp, sp)) {
    return FailOverlap();
  }
  uint64_t min_row = begin, max_row = begin + count - 1;
  if (selection != nullptr) {
    if (!MakeByteSpan(selection, begin, count, sizeof(uint32_t), &sp) ||
        ByteSpansOverlap(out_sp, sp)) {
      return FailOverlap();
    }
    uint32_t lo = selection[begin], hi = selection[begin];
    for (size_t k = 1; k < count; ++k) {
      lo = std::min(lo, selection[begin + k]);
      hi = std::max(hi, selection[begin + k]);
    }
    min_row = lo;
    max_row = hi;
  }
  if (base > std::numeric_limits<uint64_t>::max() - max_row ||
      !MakeByteSpan(column, uint64_t{base} + min_row, (max_row - min_row) + 1,
                    sizeof(int64_t), &sp) ||
      ByteSpansOverlap(out_sp, sp)) {
    return FailOverlap();
  }
  return true;
}
bool CheckProbeLinkDisjoint(const size_t* heads, size_t mask,
                            const int64_t* keys, const LowProbe::Entry* entries,
                            size_t entry) noexcept {
  if (mask == std::numeric_limits<size_t>::max()) {
    return FailOverlap();
  }
  const uint64_t buckets = uint64_t{mask} + 1;
  ByteSpan h_sp{}, k_sp{}, e_sp{};
  if (!MakeByteSpan(heads, 0, buckets, sizeof(size_t), &h_sp) ||
      !MakeByteSpan(keys, 0, buckets, sizeof(int64_t), &k_sp) ||
      !MakeByteSpan(entries, entry, 1, sizeof(LowProbe::Entry), &e_sp) ||
      ByteSpansOverlap(h_sp, k_sp) || ByteSpansOverlap(h_sp, e_sp) ||
      ByteSpansOverlap(k_sp, e_sp)) {
    return FailOverlap();
  }
  return true;
}
bool CheckGroupAggDisjoint(span<const JitGroupAggSpec> specs, bool uses_tags,
                           const uint32_t* gids, size_t count,
                           const int64_t* const* col_vals,
                           const uint64_t* const* col_nulls,
                           const JitGroupAggSlot* slots, const uint8_t* metas,
                           const uint32_t* mapping, size_t offset,
                           const uint32_t* multiplicities,
                           JitGroupAggKernel::Encoding encoding) noexcept {
  if (slots == nullptr) return false;
  if (offset > std::numeric_limits<size_t>::max() - count) {
    return FailOverlap();
  }
  uint32_t min_gid = gids != nullptr ? gids[0] : 0U, max_gid = min_gid;
  uint64_t min_phys = std::numeric_limits<uint64_t>::max(), max_phys = 0;
  size_t last_i = 0;
  for (size_t i = 0; i < count;) {
    last_i = i;
    const uint32_t gid = gids != nullptr ? gids[i] : 0U;
    min_gid = std::min(min_gid, gid);
    max_gid = std::max(max_gid, gid);
    const size_t logical = i + offset;
    const uint64_t phys =
        mapping != nullptr ? uint64_t{mapping[logical]} : uint64_t{logical};
    min_phys = std::min(min_phys, phys);
    max_phys = std::max(max_phys, phys);
    size_t step = 1;
    if (multiplicities != nullptr) {
      const uint32_t w = multiplicities[i];
      if (w == 0) break;
      if (encoding == JitGroupAggKernel::Encoding::kExpanded) {
        step = w;
        if (step > count - i) break;
      }
    }
    i += step;
  }
  const size_t agg_count = specs.size();
  const uint64_t gid_span = (uint64_t{max_gid} - min_gid) + 1;
  size_t slot_start = 0, slot_count = 0;
  ByteSpan slot_sp{}, meta_sp{};
  if (!CheckedMulBytes(min_gid, agg_count, &slot_start) ||
      !CheckedMulBytes(gid_span, agg_count, &slot_count) ||
      !MakeByteSpan(slots, slot_start, slot_count, sizeof(JitGroupAggSlot),
                    &slot_sp) ||
      (uses_tags && metas != nullptr &&
       !MakeByteSpan(metas, slot_start, slot_count, sizeof(uint8_t),
                     &meta_sp)) ||
      ByteSpansOverlap(slot_sp, meta_sp)) {
    return FailOverlap();
  }
  auto check_in = [&](ByteSpan in) noexcept -> bool {
    return !ByteSpansOverlap(slot_sp, in) && !ByteSpansOverlap(meta_sp, in);
  };
  const uint64_t visited = uint64_t{last_i} + 1;
  ByteSpan sp{};
  if (!MakeByteSpan(gids, 0, visited, sizeof(uint32_t), &sp) || !check_in(sp) ||
      !MakeByteSpan(multiplicities, 0, visited, sizeof(uint32_t), &sp) ||
      !check_in(sp) ||
      !MakeByteSpan(mapping, offset, visited, sizeof(uint32_t), &sp) ||
      !check_in(sp)) {
    return FailOverlap();
  }
  for (size_t a = 0; a < agg_count; ++a) {
    const auto& spec = specs[a];
    const uint64_t r_min = spec.logical ? uint64_t{offset} : min_phys;
    const uint64_t r_max = spec.logical ? uint64_t{offset + last_i} : max_phys;
    const uint64_t r_span = (r_max - r_min) + 1;
    if (spec.kind != Agg::kCountStar && spec.kind != Agg::kCountExpr &&
        col_vals != nullptr) {
      if (!MakeByteSpan(col_vals, a, 1, sizeof(const int64_t*), &sp) ||
          !check_in(sp) ||
          !MakeByteSpan(col_vals[a], r_min, r_span, sizeof(int64_t), &sp) ||
          !check_in(sp)) {
        return FailOverlap();
      }
    }
    if (spec.nullable && spec.kind != Agg::kCountStar && col_nulls != nullptr) {
      const uint64_t w_min = r_min >> 6;
      const uint64_t w_span = (r_max >> 6) - w_min + 1;
      if (!MakeByteSpan(col_nulls, a, 1, sizeof(const uint64_t*), &sp) ||
          !check_in(sp) ||
          !MakeByteSpan(col_nulls[a], w_min, w_span, sizeof(uint64_t), &sp) ||
          !check_in(sp)) {
        return FailOverlap();
      }
    }
  }
  return true;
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
  using StageFn = uint64_t (*)(const LambScalar::Output*, const uint32_t*,
                               uint64_t, const LambScalar::Input*,
                               const int64_t*, uint32_t*, LambStageArena*);
  struct PackedColumn {
    const uint8_t *codes, *nulls, *entries;
    int64_t base;
    uint64_t first, bytes;
  };
  using PackedFn = uint64_t (*)(const PackedColumn*, const int64_t*, uint64_t,
                                uint32_t*);
  using FusedSumFn = uint64_t (*)(const LambScalar::Input*, const int64_t*,
                                  uint64_t, const LambScalar::Input*,
                                  const int64_t*, ExactF64Sum*, int32_t);
  static OptK Compile(
      span<const LambScalar* const> programs, const LambScalar* filter,
      span<const JitPackedLayout> layouts, span<const uint8_t> input_columns,
      LambScalar::Columns columns = {},
      LambScalar::DecimalInputs decimal_inputs = {},
      bool compile_on_miss = true, const StageProgram* stage = nullptr,
      bool fused_sum_double = false, const StageInputGuards* guards = nullptr);
  vector<LambScalar::Dominance::Alias> aliases;
  StageFn stage{};
  PackedFn packed_selection{};
  FusedSumFn fused_sum{};
  array<JitPackedLayout, kMaxJitCols> layouts{};
  size_t column_count{};
  LambScalar::Bindings filter_bindings{};
  bool needs_arena{};
  ProcessMemoryCharge output_charge{MemoryPoolKind::kColumnar};
  vector<LambScalar::Bindings> output_bindings;
  StageDiagFrame diag_filter;
  vector<StageDiagFrame> diag_frames;
  bool filtered{};
  jit_detail::JitCompileTier tier{jit_detail::JitCompileTier::kTierB};
  double compile_ms{0};
};
namespace {
bool IsPair(span<const JitBatchKernel::Input> inputs, size_t i) noexcept {
  using Input = JitBatchKernel::Input;
  return inputs[i] == Input::kFilterProject && i + 1 < inputs.size() &&
         (inputs[i + 1] == Input::kDense || inputs[i + 1] == Input::kSelection);
}
}  // namespace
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
    jit_detail::SingleflightJitCache<string, KernelImplPtr>;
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
  // Rebalanced after retiring the 8 MiB JitBatchKernel cache: per-cache caps
  // sum to 32 + 16 + 8 + 2 = 58 MiB <= kDefaultGlobalBudgetBytes (64 MiB),
  // governed by JitCacheRegistry's ScopedReclaimHook and kColumnar budget (M8).
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const cache = new Int64KernelCache(512, size_t{32} << 20);
  return *cache;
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
optional<llvm::CmpInst::Predicate> UCmpPred(BO op) noexcept {
  using P = llvm::CmpInst;
  static constexpr array<P::Predicate, 6> kP{P::ICMP_EQ,  P::ICMP_NE,
                                             P::ICMP_ULT, P::ICMP_ULE,
                                             P::ICMP_UGT, P::ICMP_UGE};
  return IsComparison(op) ? optional(kP[static_cast<size_t>(op) -
                                        static_cast<size_t>(BO::kEquals)])
                          : std::nullopt;
}
pair<Val*, Val*> EmitOvf(IrUnit& u, Intr::ID id, Val* a, Val* b) {
  auto* p = u.b.CreateCall(u.Intrinsic(id, {u.i64}), {a, b});
  return {u.b.CreateExtractValue(p, 0), u.b.CreateExtractValue(p, 1)};
}
struct ValidatedProgram;
struct SsaLane {
  Val *bits{nullptr}, *is_null{nullptr};  // i64, i1
  bool is_double{false};
  SsaLane() = default;
  SsaLane(Val* b, Val* n, bool dbl = false) noexcept
      : bits(b), is_null(n), is_double(dbl) {}
};
static size_t StageOutputCount(span<const LambScalar* const> programs) {
  return programs.size() == 1 && !programs.front()->outputs.empty()
             ? programs.front()->outputs.size()
             : programs.size();
}

// Emits into the current LLVM module. No independent instruction stream or
// interpreter is created between the stage declaration and llvm::IRBuilder.
class CodegenBuilder {
 public:
  explicit CodegenBuilder(IrUnit& unit) : u(unit) {}
  bool EmitGroupAgg(span<const JitGroupAggSpec> specs, string_view fn_name,
                    unsigned simd_width = 0);
  void EmitProbe(LowProbe probe);
  optional<pair<SsaLane, Val*>> EmitScalar(const ValidatedProgram& spec,
                                           span<const SsaLane> cols,
                                           bool checked, span<Val* const> pool);
  void EmitStage(span<const LambScalar* const> programs,
                 const LambScalar* filter, span<const JitPackedLayout> layouts,
                 span<const uint8_t> input_columns,
                 const LambScalar::Dominance& links,
                 LambScalar::DecimalInputs decimal_inputs,
                 const StageProgram& stage_ir, unsigned simd_width = 0,
                 bool fused_sum_double = false, bool use_opt_facts = true,
                 const StageInputGuards* guards = nullptr);

 private:
  // Specialize outside the loop. Each emitted branch ends in a return.
  template <typename Emit>
  void SplitPointer(LFn* fn, Val* ptr, Emit emit) {
    auto* absent = u.BB(fn, "absent");
    auto* present = u.BB(fn, "present");
    CBr(u, u.b.CreateIsNull(ptr), absent, present);
    SetIP(u, absent);
    emit(nullptr);
    SetIP(u, present);
    emit(ptr);
  }

  static void TagAlias(llvm::Instruction* inst, llvm::MDNode* scope,
                       llvm::MDNode* noalias) {
    if (scope) inst->setMetadata(llvm::LLVMContext::MD_alias_scope, scope);
    if (noalias) inst->setMetadata(llvm::LLVMContext::MD_noalias, noalias);
  }

  Val* PhysicalRow(Val* rows, Val* lane, llvm::MDNode* scope = nullptr,
                   llvm::MDNode* noalias = nullptr, bool inbounds = false) {
    if (!rows) return lane;
    auto* ld = u.LoadAt(u.i32, rows, lane, 0, inbounds);
    TagAlias(ld, scope, noalias);
    return u.b.CreateZExt(ld, u.i64);
  }

  Val* IsNull(Val* bitmap, Val* physical, llvm::MDNode* scope = nullptr,
              llvm::MDNode* noalias = nullptr, bool inbounds = false) {
    auto* word = u.LoadAt(u.i64, bitmap, u.b.CreateLShr(physical, u.I64(6)), 0,
                          inbounds);
    TagAlias(word, scope, noalias);
    auto* bit = u.b.CreateLShr(word, u.b.CreateAnd(physical, u.I64(63)));
    return u.b.CreateTrunc(bit, u.i1);
  }

  IrUnit& u;
};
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
OptK JitInt64Kernels::CompileSelection(
    const LambScalar& filter,
    span<const LambScalar::DecimalInput> decimal_inputs,
    const StageProgram* stage) {
  if (decimal_inputs.empty())
    return CompileStage(span<const LambScalar* const>{}, &filter, {}, {},
                        stage);
  const span<const LambScalar::DecimalInput> frames[] = {decimal_inputs};
  return CompileStage(span<const LambScalar* const>{}, &filter, {}, frames,
                      stage);
}
OptK JitInt64Kernels::CompileStage(const LambScalar& program,
                                   const LambScalar* filter,
                                   LambScalar::DecimalInputs decimal_inputs,
                                   const StageProgram* stage,
                                   const StageInputGuards* guards) {
  const LambScalar* programs[] = {&program};
  return CompileStage(programs, filter, {}, decimal_inputs, stage, guards);
}
OptK JitInt64Kernels::CompileStage(span<const LambScalar* const> programs,
                                   const LambScalar* filter,
                                   LambScalar::Columns columns,
                                   LambScalar::DecimalInputs decimal_inputs,
                                   const StageProgram* stage,
                                   const StageInputGuards* guards) {
  return Impl::Compile(programs, filter, {}, {}, columns, decimal_inputs,
                       /*compile_on_miss=*/true, stage,
                       /*fused_sum_double=*/false, guards);
}
namespace {
bool ValidatePackedSelection(const LambScalar& predicate,
                             span<const JitPackedLayout> layouts,
                             span<const uint8_t> input_columns) noexcept {
  if (layouts.empty() || layouts.size() > kMaxJitCols ||
      input_columns.size() != predicate.num_inputs)
    return false;
  for (const auto& layout : layouts)
    if (layout.bits > 64 ||
        (layout.raw_double && (layout.bits != 64 || layout.dictionary)))
      return false;
  for (const auto col : input_columns)
    if (col >= layouts.size()) return false;
  array<ValueType, kMaxJitCols> used{};
  for (const auto& inst : predicate.code) {
    if (inst.kind != LambScalar::Kind::kInput) continue;
    if (!JitPackedLayout::SupportsSelection(inst.type) ||
        inst.lhs >= input_columns.size())
      return false;
    const auto column = input_columns[inst.lhs];
    if (layouts[column].raw_double != (inst.type == ValueType::kDouble))
      return false;
    auto& type = used[column];
    if (type != ValueType::kNull && type != inst.type) return false;
    type = inst.type;
  }
  return std::find(used.begin(), used.begin() + layouts.size(),
                   ValueType::kNull) == used.begin() + layouts.size();
}
}  // namespace
OptK JitInt64Kernels::CompilePackedSelection(
    const LambScalar& predicate, span<const JitPackedLayout> layouts,
    span<const uint8_t> input_columns) {
  if (!ValidatePackedSelection(predicate, layouts, input_columns))
    return std::nullopt;
  return Impl::Compile({}, &predicate, layouts, input_columns);
}
OptK JitInt64Kernels::LookupSelection(
    const LambScalar& filter,
    span<const LambScalar::DecimalInput> decimal_inputs,
    const StageProgram* stage) {
  if (decimal_inputs.empty())
    return LookupStage(span<const LambScalar* const>{}, &filter, {}, {}, stage);
  const span<const LambScalar::DecimalInput> frames[] = {decimal_inputs};
  return LookupStage(span<const LambScalar* const>{}, &filter, {}, frames,
                     stage);
}
OptK JitInt64Kernels::LookupStage(const LambScalar& program,
                                  const LambScalar* filter,
                                  LambScalar::DecimalInputs decimal_inputs,
                                  const StageProgram* stage) {
  const LambScalar* programs[] = {&program};
  return LookupStage(programs, filter, {}, decimal_inputs, stage);
}
OptK JitInt64Kernels::LookupStage(span<const LambScalar* const> programs,
                                  const LambScalar* filter,
                                  LambScalar::Columns columns,
                                  LambScalar::DecimalInputs decimal_inputs,
                                  const StageProgram* stage) {
  return Impl::Compile(programs, filter, {}, {}, columns, decimal_inputs,
                       /*compile_on_miss=*/false, stage);
}
OptK JitInt64Kernels::LookupPackedSelection(const LambScalar& predicate,
                                            span<const JitPackedLayout> layouts,
                                            span<const uint8_t> input_columns) {
  if (!ValidatePackedSelection(predicate, layouts, input_columns))
    return std::nullopt;
  return Impl::Compile({}, &predicate, layouts, input_columns, {}, {},
                       /*compile_on_miss=*/false);
}
namespace {
bool CanEmitSimdProgram(const LambScalar& program) noexcept {
  using enum LambScalar::Kind;
  using SF = ScalarFunctionId;
  using VT = ValueType;
  if (program.BorrowsOutput() || program.NeedsArena()) return false;
  auto ok_ty = [](VT t) {
    return t == VT::kInt64 || t == VT::kDate || t == VT::kDouble;
  };
  for (size_t i = 0; i < program.code.size(); ++i) {
    const auto& inst = program.code[i];
    if (inst.kind == kMask) continue;
    if (inst.kind == kDerivedFrame) {
      if (inst.GetDerivedKind() != LambScalar::DerivedKind::kDivMagicI64)
        return false;
      continue;
    }
    if (!ok_ty(inst.type)) return false;
    switch (inst.kind) {
      case kInput:
      case kFrameSlot:
      case kImm:
      case kNull:
      case kCheckBool:
      case kIsError:
      case kNullIfError:
      case kIfError:
      case kSelect:
      case kCoalesce:
        break;
      case kCast:
      case kSafeCast:
        if (!ok_ty(program.code[inst.lhs].type)) return false;
        break;
      case kUnary:
        if (inst.unary != UO::kIsNull && inst.unary != UO::kIsNotNull &&
            inst.unary != UO::kIsTrue && inst.unary != UO::kIsFalse &&
            inst.unary != UO::kIsNotTrue && inst.unary != UO::kIsNotFalse &&
            inst.unary != UO::kMinus && inst.unary != UO::kBitwiseNot &&
            inst.unary != UO::kNot)
          return false;
        break;
      case kNullIf:
      case kBinary: {
        const BO op = inst.op;
        const bool ok_op =
            (op == BO::kAdd || op == BO::kSubtract || op == BO::kMultiply ||
             op == BO::kDivide || op == BO::kModulo || op == BO::kShiftLeft ||
             op == BO::kShiftRight || op == BO::kEquals ||
             op == BO::kNotEquals || op == BO::kLessThan ||
             op == BO::kLessThanEquals || op == BO::kGreaterThan ||
             op == BO::kGreaterThanEquals || op == BO::kIsDistinctFrom ||
             op == BO::kIsNotDistinctFrom || op == BO::kAnd || op == BO::kOr ||
             op == BO::kXor);
        if (!ok_op) return false;
        break;
      }
      case kCallBuiltin: {
        const SF b = inst.builtin;
        if (b != SF::kSqrt && b != SF::kIeeeDivide && b != SF::kBitCount &&
            b != SF::kDiv && b != SF::kMod && b != SF::kAbs &&
            b != SF::kInternalBitAnd && b != SF::kInternalBitOr &&
            b != SF::kInternalBitXor && b != SF::kInternalShiftLeft &&
            b != SF::kInternalShiftRight)
          return false;
        break;
      }
      default:
        return false;
    }
  }
  return true;
}

[[maybe_unused]] bool CanEmitSimdStage(span<const LambScalar* const> programs,
                                       const LambScalar* filter) noexcept {
  if (filter && !CanEmitSimdProgram(*filter)) return false;
  for (const auto* p : programs) {
    if (!p || !CanEmitSimdProgram(*p)) return false;
  }
  return filter != nullptr || !programs.empty();
}
}  // namespace
OptK JitInt64Kernels::CompileFusedSumDouble(const LambScalar& expr,
                                            const LambScalar* filter,
                                            const StageProgram* stage) {
  if (!expr.outputs.empty() || !expr.Valid() ||
      expr.code.back().type != ValueType::kDouble || !CanEmitSimdProgram(expr))
    return std::nullopt;
  if (filter && (!filter->outputs.empty() || !filter->Valid() ||
                 !filter->IsPredicate() || !CanEmitSimdProgram(*filter)))
    return std::nullopt;
  const LambScalar* programs[] = {&expr};
  return Impl::Compile(programs, filter, {}, {}, {}, {},
                       /*compile_on_miss=*/true, stage,
                       /*fused_sum_double=*/true);
}
#ifndef TINYLAMB_HAS_LLVM
OptK JitInt64Kernels::Impl::Compile(span<const LambScalar* const>,
                                    const LambScalar*,
                                    span<const JitPackedLayout>,
                                    span<const uint8_t>, LambScalar::Columns,
                                    LambScalar::DecimalInputs, bool,
                                    const StageProgram*, bool,
                                    const StageInputGuards*) {
  return std::nullopt;
}
#else
OptK JitInt64Kernels::Impl::Compile(
    span<const LambScalar* const> programs, const LambScalar* filter,
    span<const JitPackedLayout> layouts, span<const uint8_t> input_columns,
    LambScalar::Columns columns, LambScalar::DecimalInputs decimal_inputs,
    bool compile_on_miss, const StageProgram* stage, bool fused_sum_double,
    const StageInputGuards* guards) {
  if ((!filter && programs.empty()) ||
      (filter && (!filter->outputs.empty() || !filter->Valid() ||
                  !filter->IsPredicate())))
    return std::nullopt;
  // Validate StageProgram early so explicit-SIMD / Tier A routing sees the
  // canonical `rof_planned` and `CanSinkErrors()` flags (M1/M5/L10).
  StageProgram owned_stage;
  const StageProgram* stage_ir = stage;
  if (stage_ir != nullptr) {
    if (!stage_ir->ValidFor(filter, programs)) return std::nullopt;
  } else {
    owned_stage = StageProgram::Build(filter, programs);
    stage_ir = &owned_stage;
  }
  const bool want_simd = (fused_sum_double || stage_ir->rof_planned) &&
                         layouts.empty() && columns.empty() &&
                         stage_ir->CanSinkErrors() &&
                         CanEmitSimdStage(programs, filter);
  const auto tier = jit_detail::ResolveJitCompileTier(
      want_simd ? jit_detail::JitCompileTier::kTierA
                : jit_detail::JitCompileTier::kTierB);
  unsigned simd_width = 0;
  if (want_simd && tier != jit_detail::JitCompileTier::kTierD) {
    if (compile_on_miss) InitializeLlvm();
    if (const auto feats = jit_detail::TryGetHostTargetFeaturesLE()) {
      simd_width = jit_detail::SimdLaneWidth64(*feats);
    } else if (!compile_on_miss) {
      return std::nullopt;
    }
  }
  constexpr uint8_t kStageAbiVersion = 7;
  string key;
  key.push_back(static_cast<char>(kStageAbiVersion));
  key.push_back(static_cast<char>(tier));
  key.push_back(static_cast<char>(simd_width));
  key.push_back(static_cast<char>(fused_sum_double));
  bool needs_arena = filter && filter->NeedsArena();
  // A constant FOR input (width zero) still uses the compressed ABI.
  key.push_back(static_cast<char>(layouts.size()));
  for (const auto& layout : layouts) {
    key.push_back(static_cast<char>(layout.bits));
    key.push_back(static_cast<char>(layout.msb_first));
    key.push_back(static_cast<char>(layout.dictionary));
    key.push_back(static_cast<char>(layout.raw_double));
  }
  // Length-prefix the optional filter, input_columns map, and each projection
  // in order. The full key determines the output count but excludes bindings.
  auto append = [&](const LambScalar* program) {
    const auto n = program ? static_cast<uint32_t>(program->code.size()) : 0U;
    key.append(reinterpret_cast<const char*>(&n), sizeof(n));
    if (!program) return;
    key.append(reinterpret_cast<const char*>(&program->num_inputs),
               sizeof(program->num_inputs));
    key.append(reinterpret_cast<const char*>(&program->num_frame_slots),
               sizeof(program->num_frame_slots));
    key.append(reinterpret_cast<const char*>(&program->num_derived),
               sizeof(program->num_derived));
    const auto roots = program->outputs.size();
    key.append(reinterpret_cast<const char*>(&roots), sizeof(roots));
    for (auto id : program->outputs)
      key.append(reinterpret_cast<const char*>(&id), sizeof(id));
    const auto mask_count = program->masks.size();
    key.append(reinterpret_cast<const char*>(&mask_count), sizeof(mask_count));
    for (auto m : program->masks)
      key.append(reinterpret_cast<const char*>(&m), sizeof(m));
    const auto extra_count = program->extra_operands.size();
    key.append(reinterpret_cast<const char*>(&extra_count),
               sizeof(extra_count));
    for (auto id : program->extra_operands)
      key.append(reinterpret_cast<const char*>(&id), sizeof(id));
    const auto imm_count = program->imm_words.size();
    key.append(reinterpret_cast<const char*>(&imm_count), sizeof(imm_count));
    for (auto w : program->imm_words)
      key.append(reinterpret_cast<const char*>(&w), sizeof(w));
    for (const auto& inst : program->code) {
      key.push_back(static_cast<char>(inst.kind));
      key.push_back(static_cast<char>(inst.predicate_result));
      if (inst.kind == LambScalar::Kind::kCallBuiltin) {
        key.push_back(static_cast<char>(inst.arity));
        key.append(reinterpret_cast<const char*>(&inst.builtin),
                   sizeof(inst.builtin));
      }
      key.push_back(static_cast<char>(inst.unary));
      key.push_back(static_cast<char>(inst.op));
      key.push_back(static_cast<char>(inst.type));
      key.append(reinterpret_cast<const char*>(&inst.lhs), sizeof(inst.lhs));
      key.append(reinterpret_cast<const char*>(&inst.rhs), sizeof(inst.rhs));
    }
  };
  const size_t program_count = programs.size();
  key.append(reinterpret_cast<const char*>(&program_count),
             sizeof(program_count));
  append(filter);
  const size_t input_col_count = input_columns.size();
  key.append(reinterpret_cast<const char*>(&input_col_count),
             sizeof(input_col_count));
  for (auto col : input_columns) key.push_back(static_cast<char>(col));
  for (const auto* program : programs) {
    if (!program || !program->Valid() ||
        (!program->outputs.empty() && programs.size() != 1))
      return std::nullopt;
    needs_arena |= program->NeedsArena();
    append(program);
  }
  const bool use_opt_facts = tier != jit_detail::JitCompileTier::kTierD;
  const bool single_frame = (filter != nullptr && programs.empty()) ||
                            (filter == nullptr && programs.size() == 1);
  if (guards != nullptr && !single_frame) return std::nullopt;
  key.push_back(static_cast<char>(use_opt_facts && guards != nullptr));
  if (use_opt_facts && guards != nullptr) {
    // Key strictly on the derived fact bits (never raw ZoneMap* pointers) so
    // guarded kernels never alias unguarded or differently-guarded entries.
    const LambScalar& gp = filter ? *filter : *programs[0];
    const auto opt =
        AnalyzeLambScalar(gp, {.root_true_only = filter != nullptr}, *guards);
    for (const auto& f : opt.facts) {
      const uint8_t bits =
          (f.unchecked != FactStrength::kNone ? 1U : 0U) |
          (f.date_range_check_free != FactStrength::kNone ? 2U : 0U) |
          (f.date_clamp_redundant != FactStrength::kNone ? 4U : 0U);
      key.push_back(static_cast<char>(bits));
    }
  }
  key.push_back(static_cast<char>(stage_ir->CanSinkErrors()));
  const size_t filter_offset = filter ? 1U : 0U;
  auto frame_decimals =
      [&](size_t frame) -> span<const LambScalar::DecimalInput> {
    return decimal_inputs.empty() ? span<const LambScalar::DecimalInput>{}
                                  : decimal_inputs[frame];
  };
  auto decimal_at = [](span<const LambScalar::DecimalInput> specs,
                       uint32_t slot) -> LambScalar::DecimalInput {
    return slot < specs.size() ? specs[slot] : LambScalar::DecimalInput{};
  };
  bool has_packed_decimal = false;
  if (!decimal_inputs.empty()) {
    if (!layouts.empty() ||
        decimal_inputs.size() != filter_offset + programs.size())
      return std::nullopt;
    auto validate_frame = [&](const LambScalar& program,
                              span<const LambScalar::DecimalInput> specs) {
      if (specs.empty()) return true;
      if (specs.size() != program.num_inputs) return false;
      vector<uint8_t> is_numeric(specs.size(), 0);
      for (const auto& inst : program.code) {
        if (inst.kind == LambScalar::Kind::kInput &&
            inst.type == ValueType::kNumeric)
          is_numeric[inst.lhs] = 1;
      }
      for (size_t s = 0; s < specs.size(); ++s) {
        const auto& spec = specs[s];
        if (spec.layout == DecimalLayout::kNone) {
          if (spec.scale != kUnspecifiedDecimalScale) return false;
        } else if (spec.layout == DecimalLayout::kDec64 ||
                   spec.layout == DecimalLayout::kDec128) {
          if (!is_numeric[s] || spec.scale > Numeric128::kMaxNumericScale)
            return false;
          has_packed_decimal = true;
        } else {
          return false;
        }
      }
      return true;
    };
    if (filter && !validate_frame(*filter, decimal_inputs[0]))
      return std::nullopt;
    for (size_t i = 0; i < programs.size(); ++i)
      if (!validate_frame(*programs[i], decimal_inputs[filter_offset + i]))
        return std::nullopt;
  }
  LambScalar::Dominance links;
  if (!columns.empty()) {
    if (!filter || programs.empty()) return std::nullopt;
    auto result = filter->LinkPassingRows(programs, columns);
    if (!result) return std::nullopt;
    links = std::move(*result);
  }
  if (has_packed_decimal) {
    for (const auto& alias : links.aliases) {
      if (decimal_at(frame_decimals(alias.frame), alias.slot) !=
          decimal_at(frame_decimals(0), alias.filter_slot))
        return std::nullopt;
    }
  }
  // Encode links, never column addresses. The column IDs may change while
  // the same equality constraints still hold on a rebound batch.
  key.push_back(static_cast<char>(!columns.empty()));
  for (const auto& source : links.sources)
    for (auto id : source)
      key.append(reinterpret_cast<const char*>(&id), sizeof(id));
  const size_t alias_count = links.aliases.size();
  key.append(reinterpret_cast<const char*>(&alias_count), sizeof(alias_count));
  for (const auto& alias : links.aliases) {
    key.append(reinterpret_cast<const char*>(&alias.frame),
               sizeof(alias.frame));
    key.append(reinterpret_cast<const char*>(&alias.slot), sizeof(alias.slot));
    key.append(reinterpret_cast<const char*>(&alias.filter_slot),
               sizeof(alias.filter_slot));
  }
  // Canonicalize all-kNone decimal specs to the same key as an empty span.
  key.push_back(static_cast<char>(has_packed_decimal));
  if (has_packed_decimal) {
    auto append_decimals = [&](const LambScalar& program,
                               span<const LambScalar::DecimalInput> specs) {
      for (uint32_t s = 0; s < program.num_inputs; ++s) {
        const auto spec = decimal_at(specs, s);
        key.push_back(static_cast<char>(spec.layout));
        key.push_back(static_cast<char>(spec.scale));
      }
    };
    if (filter) append_decimals(*filter, frame_decimals(0));
    for (size_t i = 0; i < programs.size(); ++i)
      append_decimals(*programs[i], frame_decimals(filter_offset + i));
  }
  // Packed predicates do not receive the stage arena.
  if (needs_arena && !layouts.empty()) return std::nullopt;
  if (!compile_on_miss) return Impl::Wrap(Int64KernelsCache().Lookup(key));
  return Impl::Wrap(Int64KernelsCache().GetOrCompile(
      key,
      [&]() -> KernelImplPtr {
        InitializeLlvm();
        const auto t0 = Clock::now();
        const auto sym = fused_sum_double ? "tinylamb_fused_sum_double"
                                          : "tinylamb_scalar_stage";
        IrUnit unit(sym);
        CodegenBuilder(unit).EmitStage(
            programs, filter, layouts, input_columns, links, decimal_inputs,
            *stage_ir, simd_width, fused_sum_double, use_opt_facts, guards);
        auto jit = unit.Compile(sym, tier);
        if (!jit) return nullptr;
        auto impl = std::make_shared<Impl>();
        if (fused_sum_double) {
          impl->fused_sum = jit->Lookup<FusedSumFn>(sym);
          if (!impl->fused_sum) return nullptr;
        } else if (!layouts.empty()) {
          impl->packed_selection = jit->Lookup<PackedFn>(sym);
          if (!impl->packed_selection) return nullptr;
          impl->column_count = layouts.size();
          std::copy(layouts.begin(), layouts.end(), impl->layouts.begin());
        } else {
          impl->stage = jit->Lookup<StageFn>(sym);
          if (!impl->stage) return nullptr;
        }
        impl->jit = std::move(jit);
        impl->needs_arena = needs_arena;
        if (filter) impl->filter_bindings = filter->RequiredBindings();
        impl->aliases = std::move(links.aliases);
        if (!impl->aliases.empty() &&
            !impl->output_charge.TryAdd(impl->aliases.capacity() *
                                        sizeof(LambScalar::Dominance::Alias)))
          return nullptr;
        impl->output_bindings.resize(StageOutputCount(programs));
        if (!impl->output_charge.TryAdd(impl->output_bindings.capacity() *
                                        sizeof(LambScalar::Bindings)))
          return nullptr;
        // All roots of a shared DAG consume the first descriptor's frame.
        for (size_t i = 0; i < programs.size(); ++i)
          impl->output_bindings[i] = programs[i]->RequiredBindings();
        if (tier == jit_detail::JitCompileTier::kTierD) {
          size_t diag_bytes = 0;
          if (filter) {
            impl->diag_filter = BuildStageDiagFrame(*filter, frame_decimals(0));
            diag_bytes += impl->diag_filter.input_elem_bytes.capacity();
          }
          impl->diag_frames.reserve(programs.size());
          for (size_t i = 0; i < programs.size(); ++i) {
            impl->diag_frames.push_back(BuildStageDiagFrame(
                *programs[i], frame_decimals(filter_offset + i)));
            diag_bytes += impl->diag_frames.back().input_elem_bytes.capacity();
          }
          diag_bytes += impl->diag_frames.capacity() * sizeof(StageDiagFrame);
          if (diag_bytes > 0 && !impl->output_charge.TryAdd(diag_bytes))
            return nullptr;
        }
        impl->filtered = filter != nullptr;
        impl->tier = tier;
        impl->compile_ms = ElapsedMs(t0);
        return impl;
      },
      [](const KernelImplPtr& p) {
        return p->jit->ChargedBytes() + p->output_charge.Bytes();
      }));
}
#endif  // TINYLAMB_HAS_LLVM
TINYLAMB_JIT_CALL_BOUNDARY
uint64_t JitInt64Kernels::RunPackedSelection(span<const JitPackedInput> columns,
                                             uint64_t count,
                                             const int64_t* literals,
                                             uint32_t* logical) const noexcept {
  if (!impl_ || !impl_->packed_selection || count > UINT32_MAX ||
      columns.size() != impl_->column_count)
    return UINT64_MAX;
  if (!count) return 0;
  if (!logical || (impl_->filter_bindings.query && !literals))
    return UINT64_MAX;
  array<Impl::PackedColumn, kMaxJitCols> args;
  for (size_t i = 0; i < columns.size(); ++i) {
    const auto& [codes, first_row, nulls, base, dictionary] = columns[i];
    const auto& layout = impl_->layouts[i];
    // Two 32-bit row counts and a width <= 64 fit in uint64_t.
    const uint64_t bytes = ((first_row + count) * layout.bits + 7) / 8;
    if (bytes > codes.size() || (layout.raw_double && base != 0))
      return UINT64_MAX;
    auto& arg = args[i];
    arg = {codes.data(), nulls, dictionary.data(), base, first_row, bytes};
    if (layout.dictionary) {
      if (dictionary.size() % sizeof(int64_t)) return UINT64_MAX;
      arg.base = static_cast<int64_t>(dictionary.size() / sizeof(int64_t));
      // Even an empty dictionary may back a slice containing only NULLs.
      if (!arg.base)
        arg.entries = reinterpret_cast<const uint8_t*>(&kDummyDictZero);
    } else if (!dictionary.empty()) {
      return UINT64_MAX;
    }
  }
  if (impl_->tier == jit_detail::JitCompileTier::kTierD &&
      !CheckPackedSelectionDisjoint(
          columns, span(impl_->layouts.data(), impl_->column_count), count,
          literals, impl_->diag_filter.literal_slots, logical)) {
    return UINT64_MAX;
  }
  return impl_->packed_selection(args.data(), literals, count, logical);
}
uint64_t JitInt64Kernels::RunSelection(const LambScalar::Input* inputs,
                                       const int64_t* literals,
                                       const uint32_t* selection,
                                       uint64_t count, uint32_t* logical_rows,
                                       LambStageArena* arena) const noexcept {
  CHECK_MSG(impl_ && impl_->stage && impl_->output_bindings.empty(),
            "not a selection kernel");
  return RunStage(span<const LambScalar::Output>{}, selection, count, inputs,
                  literals, logical_rows, arena);
}

uint64_t JitInt64Kernels::RunStage(const LambScalar::Input* inputs,
                                   const int64_t* literals,
                                   const uint32_t* selection, uint64_t count,
                                   int64_t* output, uint64_t* output_nulls,
                                   const LambScalar::Input* filter_inputs,
                                   const int64_t* filter_literals,
                                   uint32_t* logical_rows,
                                   LambStageArena* arena) const noexcept {
  const LambScalar::Output outputs[] = {
      {inputs, literals, output, output_nulls}};
  return RunStage(outputs, selection, count, filter_inputs, filter_literals,
                  logical_rows, arena);
}

TINYLAMB_JIT_CALL_BOUNDARY
uint64_t JitInt64Kernels::RunStage(span<const LambScalar::Output> outputs,
                                   const uint32_t* selection, uint64_t count,
                                   const LambScalar::Input* filter_inputs,
                                   const int64_t* filter_literals,
                                   uint32_t* logical_rows,
                                   LambStageArena* arena) const noexcept {
  CHECK_MSG(impl_ && impl_->stage, "not a scalar stage kernel");
  if (outputs.size() != impl_->output_bindings.size() ||
      (impl_->needs_arena && !arena) ||
      (impl_->filtered && (count > UINT32_MAX || (count && !logical_rows))))
    return UINT64_MAX;
  if (!count) return 0;
  if (!impl_->filter_bindings.Accepts(filter_inputs, filter_literals))
    return UINT64_MAX;
  for (size_t i = 0; i < outputs.size(); ++i)
    if (!outputs[i].values || !outputs[i].nulls ||
        !impl_->output_bindings[i].Accepts(outputs[i].inputs,
                                           outputs[i].literals))
      return UINT64_MAX;
  for (const auto& alias : impl_->aliases) {
    const auto& source = filter_inputs[alias.filter_slot];
    const auto& dest = (alias.frame ? outputs[alias.frame - 1].inputs
                                    : filter_inputs)[alias.slot];
    if (source.values != dest.values || source.nulls != dest.nulls)
      return UINT64_MAX;
  }
  if (impl_->tier == jit_detail::JitCompileTier::kTierD &&
      !CheckStageDisjoint(outputs, selection, count, impl_->filtered,
                          impl_->diag_filter, impl_->diag_frames, filter_inputs,
                          filter_literals, logical_rows, arena)) {
    return UINT64_MAX;
  }
  return impl_->stage(outputs.data(), selection, count, filter_inputs,
                      filter_literals, logical_rows, arena);
}

TINYLAMB_JIT_CALL_BOUNDARY
uint64_t JitInt64Kernels::RunFusedSumDouble(
    const LambScalar::Input* inputs, const int64_t* literals, uint64_t count,
    ExactF64Sum* dst, const LambScalar::Input* filter_inputs,
    const int64_t* filter_literals, int32_t window_base) const noexcept {
  CHECK_MSG(impl_ && impl_->fused_sum, "not a fused SUM(DOUBLE) kernel");
  if (!dst) return UINT64_MAX;
  if (!count) return 0;
  if (!impl_->filter_bindings.Accepts(filter_inputs, filter_literals) ||
      impl_->output_bindings.empty() ||
      !impl_->output_bindings[0].Accepts(inputs, literals))
    return UINT64_MAX;
  const int32_t w0 = std::clamp(window_base, ExactF64Sum::kMinWindowBase,
                                ExactF64Sum::kMaxWindowBase);
  // Accumulate into a stack-local ExactF64Sum and merge only on full batch
  // success so SQL errors or Wide OOM on any tile leave `*dst` intact.
  ExactF64Sum local;
  const uint64_t matched = impl_->fused_sum(
      inputs, literals, count, filter_inputs, filter_literals, &local, w0);
  if (matched == UINT64_MAX) return UINT64_MAX;
  try {
    dst->Merge(local);
  } catch (const std::bad_alloc&) {
    return UINT64_MAX;
  }
  return matched;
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
  key->append("rt=" + Str(prog.result_type) + ";");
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
      } else if (c.type == ValueType::kVarChar) {
        // The dictionary predicate is stored in the shared compiled spec.
        // Length-prefix the bytes, including embedded NULs and key delimiters.
        const auto text = c.value.varchar_value;
        key->append("S" + Str(text.size()) + ":").append(text);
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
         op == BO::kDivide || LambScalar::IsComparisonPredicate(op);
}
bool IsSupportedBranchlessDoubleUnary(UO op) noexcept {
  return op == UO::kMinus || op == UO::kIsNull || op == UO::kIsNotNull;
}
bool IsSupportedDictVarcharBinary(BO op) noexcept {
  return IsComparison(op) || op == BO::kLike || op == BO::kNotLike;
}
// Static Bytecode DAG & Stack-Depth Verifier (`ValidStackDepths`,
// `stepInst_forward` in `lean/TinylambOpt/JitSimd/BranchlessJitCodegen.lean`).
optional<ValidatedProgram> ValidateBytecode(const BytecodeProgram& program,
                                            const Schema& schema,
                                            span<const EncSpec> schema_encs,
                                            bool allow_dict_varchar) {
  using enum Op;
  const ValueType rt = program.ResultType();
  if ((rt != ValueType::kInt64 && rt != ValueType::kDate &&
       rt != ValueType::kDouble) ||
      program.Instructions().empty() ||
      // Constant binding reserves at most three uint32-indexed words per PC.
      program.Instructions().size() > UINT32_MAX / 3 ||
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
  auto is_int_lane = [](SlotKind k) noexcept {
    return k == SlotKind::kNull || k == SlotKind::kInt;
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
                         !c.IsCaseInsensitive() && !c.IsInterval();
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
               out.casts[in.operand].target_value_type == ValueType::kDouble &&
               (out.casts[in.operand].target_type_name == "FLOAT64" ||
                out.casts[in.operand].target_type_name == "DOUBLE")) {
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
      const bool op_ok = op == kBinaryInt64
                             ? IsSupportedBranchlessBinary(in.binary)
                             : LambScalar::IsComparisonPredicate(in.binary);
      if (op_ok) {
        if (!live) {
          ok = true;
        } else if (d >= 2) {
          // INT64 and DATE share a machine word, but SQL does not permit
          // their implicit interchange. Keep invalid operations observable.
          const auto expected =
              op == kBinaryDate ? SlotKind::kDate : SlotKind::kInt;
          if ((cur[d - 2].kind != expected &&
               cur[d - 2].kind != SlotKind::kNull) ||
              (cur[d - 1].kind != expected &&
               cur[d - 1].kind != SlotKind::kNull))
            return std::nullopt;
          cur.pop_back();
          cur.back() = {SlotKind::kInt, 0};
          ok = prop(pc + 1, cur);
        }
      }
    } else if (op == kBinaryDouble) {
      out.has_double_ops = true;
      const bool predicate = LambScalar::IsComparisonPredicate(in.binary);
      if (!predicate) out.has_fallible_ops = true;
      if (IsSupportedBranchlessDoubleBinary(in.binary)) {
        if (!live) {
          ok = true;
        } else if (d >= 2 && is_numeric(cur[d - 2].kind) &&
                   is_numeric(cur[d - 1].kind)) {
          cur.pop_back();
          cur.back() = {predicate ? SlotKind::kInt : SlotKind::kDouble, 0};
          ok = prop(pc + 1, cur);
        }
      }
    } else if (op == kUnaryInt64) {
      out.has_fallible_ops |= (in.unary == UO::kMinus);
      if (IsSupportedBranchlessUnary(in.unary)) {
        if (!live) {
          ok = true;
        } else if (d >= 1 && (is_int_lane(cur.back().kind) ||
                              (cur.back().kind == SlotKind::kDate &&
                               (in.unary == UO::kIsNull ||
                                in.unary == UO::kIsNotNull)))) {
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
      } else if (d >= 1 && is_int_lane(cur.back().kind)) {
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
        } else if (d >= 1 &&
                   (cur.back().kind == SlotKind::kNull ||
                    cur.back().kind == (r.expected_type == ValueType::kDate
                                            ? SlotKind::kDate
                                            : SlotKind::kInt))) {
          cur.back() = {SlotKind::kInt, 0};
          ok = prop(pc + 1, cur);
        }
      }
    } else if ((op == kDivInt64Const || op == kModInt64Const) &&
               in.operand < out.reciprocals.size()) {
      const auto& r = out.reciprocals[in.operand];
      // ModInterval relies on the emitted quotient using this exact divisor.
      // A hand-built bytecode side table can disagree with the divisor.
      const auto expected = ReciprocalDivModSpec::FromDivisor(r.divisor);
      if (expected.abs_d >= 2 && r.abs_d == expected.abs_d &&
          r.recip == expected.recip) {
        if (!live) {
          ok = true;
        } else if (d >= 1 && is_int_lane(cur.back().kind)) {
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
                   (op == kJumpIfNotNull || is_int_lane(cur.back().kind))) {
          ok = prop(jt, cur) && prop(pc + 1, cur);
        }
      }
    }
    if (!ok) {
      return std::nullopt;
    }
  }
  // Select promotes mixed numeric edges. Every non-NULL exit must have
  // the representation consumed by the stage and its output buffers.
  const auto expected_result = rt == ValueType::kDouble ? SlotKind::kDouble
                               : rt == ValueType::kDate ? SlotKind::kDate
                                                        : SlotKind::kInt;
  if (depths[n] != 1 ||
      (slot_kinds[n][0].kind != SlotKind::kNull &&
       slot_kinds[n][0].kind != expected_result) ||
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
  k.append("dt=");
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
  static OptB Bind(optional<ValidatedProgram> validated);
  alignas(64) array<std::mutex, 8> variant_mu_;
  // A new binding can retry after memory pressure has subsided. Batches of
  // an existing binding must not run the optimizer again after rejection.
  std::atomic<uint8_t> unavailable_{0};
#endif
  std::atomic<uint64_t> compile_ns_{0};
  static constexpr size_t kMetadataBytes = 4096;
  std::atomic<size_t> compiled_variants_{0}, charged_bytes_{kMetadataBytes};
  array<std::atomic<void*>, 8> variant_fns_{};
#ifdef TINYLAMB_HAS_LLVM
  array<shared_ptr<const jit_detail::CompiledModuleHandle>, 8> variant_handles_;
#endif
  ValidatedProgram spec;
  jit_detail::JitCompileTier tier{jit_detail::JitCompileTier::kTierB};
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
  static auto* const cache = new BranchlessCache(
      256, size_t{16} << 20, JitBranchlessProgram::Impl::kMetadataBytes);
  return *cache;
}
struct StageInputArgs {
  array<vector<Val*>, 4> slots;  // 0:data, 1:null, 2:dict, 3:scalar
  vector<Val*> total_bytes, last_valid_byte;
};
inline bool IsByteAlignedWidth(uint8_t w) noexcept {
  return w == 8 || w == 16 || w == 32 || w == 64;
}
// Minimum contiguous bytes starting at byte_pos required to unpack any w-bit
// code without clamping (9 for widths {59, 61, 62, 63} that can span 9 bytes).
inline uint8_t BitUnpackSafeBytes(uint8_t w) noexcept {
  return (unsigned{w} + 8U - std::gcd(8U, unsigned{w}) > 64U) ? 9U : 8U;
}
// Unpacks an unsigned code without reading past the final required byte.
// When `bounds_checked` is false, the caller guarantees
// `byte_pos + BitUnpackSafeBytes(w) <= total_bytes` (peeled safe body, L5b).
Val* EmitBitUnpackCode(IrUnit& u, Val* packed, Val* idx, Val* total, Val* last,
                       uint8_t w, bool msb_first = false,
                       bool bounds_checked = true) {
  if (w == 0) {
    return u.I64(0);
  }
  if (IsByteAlignedWidth(w)) {
    Ty* ty = w == 8 ? u.i8 : (w == 16 ? u.i16 : (w == 32 ? u.i32 : u.i64));
    Val* v = u.LoadAt(ty, packed, idx, 1);
    if (w > 8 && msb_first != (std::endian::native == std::endian::big))
      v = u.b.CreateCall(u.Intrinsic(llvm::Intrinsic::bswap, {ty}), {v});
    return w == 64 ? v : u.Z64(v);
  }
  Val* bp = u.Mul(idx, u.I64(w));
  Val *byte_pos = u.LShr(bp, u.I64(3)), *bit_off = u.And(bp, u.I64(7));
  constexpr bool native_msb = std::endian::native == std::endian::big;
  Val* word = nullptr;
  Val* carry = nullptr;
  if (!bounds_checked) {
    word = u.Load(u.i64, u.b.CreateInBoundsGEP(u.i8, packed, byte_pos), 1);
    if (msb_first != native_msb) {
      word =
          u.b.CreateCall(u.Intrinsic(llvm::Intrinsic::bswap, {u.i64}), {word});
    }
    if (BitUnpackSafeBytes(w) > 8U) {
      Val* tail = u.Z64(u.LoadAt(u.i8, packed, u.Add(byte_pos, u.I64(8)), 1,
                                 /*inbounds=*/true));
      carry = msb_first ? u.Shl(tail, u.I64(56)) : tail;
    }
  } else {
    // A w-bit code always occupies at least ceil(w/8) bytes. Load exactly
    // that prefix, even at the end of an unpadded region. Integer widths such
    // as i24 have a three-byte store size, so use byte addressing and align 1.
    const unsigned bytes = (w + 7U) / 8U;
    auto* addr = u.b.CreateGEP(u.i8, packed, byte_pos);
    word = u.Load(u.b.getIntNTy(bytes * 8), addr, 1);
    if (bytes < 8) word = u.Z64(word);
    if (msb_first != native_msb) {
      word =
          u.b.CreateCall(u.Intrinsic(llvm::Intrinsic::bswap, {u.i64}), {word});
    }
    if (native_msb && bytes < 8) {
      auto* pad = u.I64(64 - bytes * 8);
      word = msb_first ? u.Shl(word, pad) : u.LShr(word, pad);
    }

    // Possible starting offsets are multiples of gcd(w, 8). Only the
    // optional final byte needs clamping. When absent its bits shift out.
    if (w + 8U - std::gcd(8U, unsigned(w)) > bytes * 8) {
      auto* next = u.Add(byte_pos, u.I64(bytes));
      auto* tail =
          u.Z64(u.LoadAt(u.i8, packed, u.Sel(u.Ult(next, total), next, last)));
      if (bytes < 8) {
        word =
            u.Or(word, u.Shl(tail, u.I64((msb_first ? 7 - bytes : bytes) * 8)));
      } else {
        carry = msb_first ? u.Shl(tail, u.I64(56)) : tail;
      }
    }
  }
  if (msb_first) {
    Val* aligned =
        carry ? u.b.CreateCall(u.Intrinsic(llvm::Intrinsic::fshl, {u.i64}),
                               {word, carry, bit_off})
              : u.Shl(word, bit_off);
    return u.LShr(aligned, u.I64(64 - w));
  }
  Val* sh = carry ? u.b.CreateCall(u.Intrinsic(llvm::Intrinsic::fshr, {u.i64}),
                                   {carry, word, bit_off})
                  : u.LShr(word, bit_off);
  return u.And(sh, u.I64((uint64_t{1} << w) - 1ULL));
}
SsaLane EmitDictionaryLookup(IrUnit& u, Val* dict, Val* size, Val* code,
                             Val* missing, bool big_endian, Val** err_io) {
  Val* ok = u.Ult(code, size);
  *err_io = u.Or(*err_io, u.And(u.Not(missing), u.Not(ok)));
  Val* bits = u.LoadAt(u.i64, dict, u.Sel(ok, code, u.I64(0)), 1);
  if (big_endian && std::endian::native == std::endian::little)
    bits = u.b.CreateCall(u.Intrinsic(llvm::Intrinsic::bswap, {u.i64}), {bits});
  return {bits, missing};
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
  return EmitDictionaryLookup(u, dict, scalar, code, is_n, false, err_io);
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
// SQL distinctness is total. Neither operand's payload is observable
// when its null bit is set.
SsaLane EmitDistinctSsa(IrUnit& u, BO op, const SsaLane& l, const SsaLane& r,
                        Val* equal) {
  auto* same =
      u.Sel(u.Or(l.is_null, r.is_null), u.And(l.is_null, r.is_null), equal);
  return {u.Z64(op == BO::kIsNotDistinctFrom ? same : u.Not(same)), BFalse(u)};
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
  if (LambScalar::IsDistinct(op))
    return EmitDistinctSsa(u, op, l, r, u.Eq(l.bits, r.bits));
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
  if (op == kShiftLeft || op == kShiftRight) {
    // LLVM shifts by >= 64 are poison, including on speculative lanes.
    // SQL returns zero for large offsets and rejects negative offsets only
    // when both operands are present. Right shift always zero-fills.
    *err = u.And(nn, u.Slt(r.bits, z));
    Val* amount = u.And(r.bits, u.I64(63));
    Val* shifted =
        op == kShiftLeft ? u.Shl(l.bits, amount) : u.LShr(l.bits, amount);
    return {u.Sel(u.Ult(r.bits, u.I64(64)), shifted, z), en};
  }
  if (op == kModulo || op == kDivide) {
    Val* m1 = u.I64(~uint64_t{0});
    Val* bad = u.Or(u.Eq(r.bits, z),
                    u.And(u.Eq(l.bits, u.I64(U64(kI64Min))), u.Eq(r.bits, m1)));
    if (checked) {
      *err = u.And(nn, bad);
    }
    // Both sdiv and srem are poison for INT64_MIN / -1 and zero
    // divisors, even on lanes discarded by an enclosing branch.
    auto* divisor = u.Sel(u.Or(en, bad), u.I64(1), r.bits);
    return {op == kModulo ? u.b.CreateSRem(l.bits, divisor)
                          : u.b.CreateSDiv(l.bits, divisor),
            en};
  }
  *err = BTrue(u);
  return {z, BTrue(u)};
}
SsaLane EmitUnaryDoubleSsa(IrUnit& u, UO op, const SsaLane& c);
SsaLane EmitBinaryDoubleSsa(IrUnit& u, BO op, const SsaLane& l,
                            const SsaLane& r, Val** err);
// A borrowed slice remains valid only for the current stage invocation.
static std::string_view StageTextView(const void* data, bool literal) noexcept {
  return literal ? LambScalar::LiteralText(static_cast<const int64_t*>(data))
                 : static_cast<const StringSlice*>(data)->View();
}

extern "C" int64_t TinylambProbeIn(const CompiledInConstantSet* set,
                                   int64_t bits) noexcept {
  if (set->domain_type == ValueType::kVarChar)
    return set->ProbeString(std::bit_cast<const StringSlice*>(bits)->View());
  return set->ProbeInt64(bits);
}

// Conditional arms must agree on the representation of the selected value.
// A frame-relative literal cannot be exposed as a column descriptor.
extern "C" const StringSlice* TinylambLiteralSlice(LambStageArena* arena,
                                                   const void* data) noexcept {
  return arena->Borrow(StageTextView(data, true));
}

extern "C" void TinylambFinishLane(LambStageArena* arena) noexcept {
  arena->FinishLane();
}

// Returned in two integer registers (SysV AMD64 rax:rdx, AAPCS64 x0:x1) so
// callers avoid an escaping stack out-parameter alloca (M6).
#ifdef _WIN32
#error "16-byte register-return JIT helper ABI requires SysV AMD64 or AAPCS64"
#endif
struct JitWordResult {
  uint64_t bits;
  uint64_t tag;
};
struct JitPtrResult {
  const void* ptr;
  uint64_t tag;
};
static_assert(sizeof(void*) == 8);
static_assert(sizeof(JitWordResult) == 16 &&
              std::is_standard_layout_v<JitWordResult> &&
              std::is_trivially_copyable_v<JitWordResult>);
static_assert(sizeof(JitPtrResult) == 16 &&
              std::is_standard_layout_v<JitPtrResult> &&
              std::is_trivially_copyable_v<JitPtrResult>);

// One ABI for all variable-length text results. A catchable SQL error
// is distinct from a failed invocation, even inside a recovery arm.
extern "C" JitPtrResult TinylambTextResult(LambStageArena* arena,
                                           uint32_t operation, uint32_t flags,
                                           const void* data, const void* rhs,
                                           int64_t arg, int64_t length,
                                           const void* replacement) noexcept {
  try {
    const auto id = static_cast<ScalarFunctionId>(operation);
    const auto input = StageTextView(data, flags & 1);
    const auto second =
        rhs ? std::optional{StageTextView(rhs, flags & 2)} : std::nullopt;
    // Frame literals have no StringSlice descriptor to lend.
    if (id == ScalarFunctionId::kConcat && second) {
      if (second->empty() && !(flags & 1)) {
        return {data, 0};
      }
      if (input.empty() && !(flags & 2)) {
        return {rhs, 0};
      }
    }
    auto result = arena->TextResult(
        id, flags & 4, input, second, arg,
        flags & 8 ? optional<int64_t>(length) : std::nullopt,
        replacement ? std::optional{StageTextView(replacement, flags & 16)}
                    : std::nullopt);
    if (!result.HasValue()) {
      const auto& status = result.GetStatus();
      if (!MustAbortEvaluation(status) &&
          status.GetCode() != StatusCode::kCorrupt)
        return {nullptr, 1};
      arena->RecordFailure(status.GetCode());
      return {nullptr, 2};
    }
    if (!result.Value()) return {nullptr, 3};
    return {result.Value(), 0};
  } catch (const std::bad_alloc&) {
    arena->RecordFailure(StatusCode::kMemoryLimitExceeded);
    return {nullptr, 2};
  } catch (...) {
    return {nullptr, 2};
  }
}

// Bits 0 and 1 of literal_mask distinguish frame-relative text from
// borrowed column slices. 0/1 are results, 2 requests ordered replay,
// and 3 is a SQL error that the enclosing expression may handle.
extern "C" uint64_t TinylambCompareText(uint32_t operation,
                                        uint32_t literal_mask, const void* lhs,
                                        const void* rhs) noexcept {
  try {
    auto result = CompareUncollatedSlice(static_cast<BO>(operation), false,
                                         StageTextView(lhs, literal_mask & 1),
                                         StageTextView(rhs, literal_mask & 2));
    if (!result.HasValue()) return 3;
    if (!result.Value().IsNull()) return result.Value().Truthy();
  } catch (...) {
    // Exceptions cannot cross the JIT boundary.
  }
  return 2;
}

// Literal frame slots and borrowed StringSlice descriptors have different
// layouts. Resolve both from this invocation's binding, only on active lanes.
struct SliceViewIr {
  Val* length;
  Val* data;
};
SliceViewIr EmitSliceView(IrUnit& u, Val* slot, bool literal) {
  if (literal) return {u.Load(u.i64, slot), Gep(u, u.i64, slot, u.I64(1))};
  static_assert(offsetof(StringSlice, length) == 0);
  auto* length = u.Z64(u.Load(u.i32, slot));
  auto* prefix = Gep(u, u.i8, slot, u.I64(offsetof(StringSlice, prefix)));
  auto* tail = Gep(u, u.i8, slot, u.I64(offsetof(StringSlice, tail)));
  return {length, u.Sel(u.Ule(length, u.I64(StringSlice::kInlineLimit)), prefix,
                        u.Load(u.ptr, tail))};
}

// Match Utf8CodePointCountSwar, including malformed continuation bytes.
// Neither the word loop nor the tail assumes padding after borrowed bytes.
Val* EmitCharacterCount(IrUnit& u, SliceViewIr text) {
  auto* fn = u.b.GetInsertBlock()->getParent();
  auto* end = u.And(text.length, u.I64(~uint64_t{7}));
  auto words = u.ForLoop(
      fn, u.I64(0), end, u.I64(8), {text.length}, nullptr, "utf8.words",
      [&](Val* i, const auto& count) {
        auto* w = u.Load(u.i64, Gep(u, u.i8, text.data, i), 1);
        auto* cont = u.And(u.And(w, u.Not(u.Shl(w, u.I64(1)))),
                           u.I64(0x8080808080808080ULL));
        auto* n = u.b.CreateCall(u.Intrinsic(Intr::ctpop, {u.i64}), {cont});
        return array{u.Sub(count[0], n)};
      });
  return u.ForLoop(fn, end, text.length, u.I64(1), words, nullptr, "utf8.tail",
                   [&](Val* i, const auto& count) {
                     auto* c = u.LoadAt(u.i8, text.data, i);
                     auto* cont = u.Eq(u.And(c, I8(u, 0xc0)), I8(u, 0x80));
                     return array{u.Sub(count[0], u.Z64(cont))};
                   })[0];
}

Val* EmitAffixMatch(IrUnit& u, SliceViewIr text, SliceViewIr needle,
                    bool suffix, Val* exact = nullptr) {
  auto* fn = u.b.GetInsertBlock()->getParent();
  auto* compare = u.BB(fn, "affix.compare");
  auto* miss = u.BB(fn, "affix.miss");
  auto* done = u.BB(fn, "affix.done");
  auto* fits = u.Ule(needle.length, text.length);
  if (exact) fits = u.Sel(exact, u.Eq(needle.length, text.length), fits);
  CBr(u, fits, compare, miss);
  SetIP(u, compare);
  auto* start = suffix
                    ? Gep(u, u.i8, text.data, u.Sub(text.length, needle.length))
                    : text.data;
  auto* end = u.And(needle.length, u.I64(~uint64_t{7}));
  auto check = [&](Ty* type, Val* first, Val* last, unsigned stride) {
    u.ForLoop(fn, first, last, u.I64(stride), {}, nullptr, "affix",
              [&](Val* i, const auto&) {
                auto* left = u.Load(type, Gep(u, u.i8, start, i), 1);
                auto* right = u.Load(type, Gep(u, u.i8, needle.data, i), 1);
                auto* next = u.BB(fn, "affix.next");
                CBr(u, u.Eq(left, right), next, miss);
                SetIP(u, next);
                return array<Val*, 0>{};
              });
  };
  check(u.i64, u.I64(0), end, 8);
  check(u.i8, end, needle.length, 1);
  auto* hit = u.b.GetInsertBlock();
  Br(u, done);
  SetIP(u, miss);
  Br(u, done);
  SetIP(u, done);
  return u.Phi2(u.i64, u.I64(1), hit, u.I64(0), miss);
}

Val* EmitMemcmp(IrUnit& u, Val* lhs, Val* rhs, Val* len) {
  static_assert(sizeof(int) == 4);
  auto* size_type = u.b.getIntNTy(8 * sizeof(size_t));
  auto* callee = u.DeclareHelper(
      "memcmp", u.i32, {u.ptr, u.ptr, size_type},
      llvm::MemoryEffects::argMemOnly(llvm::ModRefInfo::Ref), {0, 1}, {0, 1});
  return u.b.CreateCall(callee,
                        {lhs, rhs, u.b.CreateZExtOrTrunc(len, size_type)});
}

// BYTES and uncollated VARCHAR (Collation::kNone) use unsigned lexicographic
// byte order. Only read the common prefix, then use the lengths to break a
// tie. Neither input needs a terminator. Used when either side is a raw
// frame-relative literal (not a 16B zero-padded StringSlice).
Val* EmitBytesComparison(IrUnit& u, BO op, SliceViewIr left,
                         SliceViewIr right) {
  if (op == BO::kEquals || op == BO::kNotEquals) {
    auto* same = EmitAffixMatch(u, left, right, false, u.b.getTrue());
    return op == BO::kEquals ? same : u.Xor(same, u.I64(1));
  }
  auto* n = u.Sel(u.Ule(left.length, right.length), left.length, right.length);
  auto* cmp = u.IfElse(
      u.Eq(n, u.I64(0)), "bytes.empty", [&] { return u.I32(0); },
      [&] { return EmitMemcmp(u, left.data, right.data, n); });
  const auto spred = *CmpPred(op);
  const auto upred = *UCmpPred(op);
  auto* zero = u.I32(0);
  return u.Z64(u.Sel(u.Eq(cmp, zero),
                     u.b.CreateICmp(upred, left.length, right.length),
                     u.b.CreateICmp(spred, cmp, zero)));
}

// Direct unsigned lexicographic comparison of two 16B zero-padded StringSlice
// descriptors (8B-aligned, active non-NULL lanes only).
Val* EmitStringSliceComparison(IrUnit& u, BO op, Val* lhs_slot, Val* rhs_slot) {
  static_assert(sizeof(StringSlice) == 16 && alignof(StringSlice) == 8 &&
                offsetof(StringSlice, length) == 0 &&
                offsetof(StringSlice, prefix) == 4 &&
                offsetof(StringSlice, tail) == 8 &&
                StringSlice::kInlineLimit == 12);
  static_assert(std::endian::native == std::endian::little ||
                std::endian::native == std::endian::big);
  if (op == BO::kEquals || op == BO::kNotEquals) {
    // Word 0 holds {uint32_t length, char prefix[4]} (zero-padded).
    Val* l_w0 = u.Load(u.i64, lhs_slot);
    Val* r_w0 = u.Load(u.i64, rhs_slot);
    Val* eq = u.IfElse(
        u.Eq(l_w0, r_w0), "slice.eq.head",
        [&]() -> Val* {
          Val* len = u.Load(u.i32, lhs_slot);
          Val* l_tail = Gep(u, u.i8, lhs_slot, u.I64(8));
          Val* r_tail = Gep(u, u.i8, rhs_slot, u.I64(8));
          return u.IfElse(
              u.Ule(len, u.I32(StringSlice::kInlineLimit)), "slice.eq.inline",
              [&]() -> Val* {
                // Zero-padded inlined_tail[8] compares in one 8B word.
                return u.Eq(u.Load(u.i64, l_tail), u.Load(u.i64, r_tail));
              },
              [&]() -> Val* {
                // len > 12 => len - 4 >= 9 > 0; prefix[0..3] already matched.
                Val* lp = Gep(u, u.i8, u.Load(u.ptr, l_tail), u.I64(4));
                Val* rp = Gep(u, u.i8, u.Load(u.ptr, r_tail), u.I64(4));
                return u.Eq(EmitMemcmp(u, lp, rp, u.Sub(len, u.I32(4))),
                            u.I32(0));
              });
        },
        [&]() -> Val* { return BFalse(u); });
    return u.Z64(op == BO::kEquals ? eq : u.Not(eq));
  }
  auto to_be = [&](Val* v) -> Val* {
    if constexpr (std::endian::native == std::endian::little) {
      return u.b.CreateCall(u.Intrinsic(Intr::bswap, {v->getType()}), {v});
    }
    return v;
  };
  const auto spred = *CmpPred(op);
  const auto upred = *UCmpPred(op);
  // Zero-padded prefix[4] (and inlined_tail[8] below): if the first differing
  // byte index k >= min(ll, rl), the shorter side holds 0x00 at k while the
  // longer side holds a non-zero byte, so unsigned big-endian order still
  // yields shorter < longer. Ties break on length to handle embedded NULs.
  Val* lp = to_be(u.Load(u.i32, Gep(u, u.i8, lhs_slot, u.I64(4))));
  Val* rp = to_be(u.Load(u.i32, Gep(u, u.i8, rhs_slot, u.I64(4))));
  Val* res = u.IfElse(
      u.Ne(lp, rp), "slice.ord.pfx",
      [&]() -> Val* { return u.b.CreateICmp(upred, lp, rp); },
      [&]() -> Val* {
        Val* ll = u.Load(u.i32, lhs_slot);
        Val* rl = u.Load(u.i32, rhs_slot);
        Val* min_len = u.Sel(u.Ule(ll, rl), ll, rl);
        return u.IfElse(
            u.Ule(min_len, u.I32(4)), "slice.ord.short",
            [&]() -> Val* { return u.b.CreateICmp(upred, ll, rl); },
            [&]() -> Val* {
              Val* l_inl = u.Ule(ll, u.I32(StringSlice::kInlineLimit));
              Val* r_inl = u.Ule(rl, u.I32(StringSlice::kInlineLimit));
              Val* l_tail = Gep(u, u.i8, lhs_slot, u.I64(8));
              Val* r_tail = Gep(u, u.i8, rhs_slot, u.I64(8));
              return u.IfElse(
                  u.And(l_inl, r_inl), "slice.ord.inline",
                  [&]() -> Val* {
                    Val* lt = to_be(u.Load(u.i64, l_tail));
                    Val* rt = to_be(u.Load(u.i64, r_tail));
                    return u.Sel(u.Eq(lt, rt), u.b.CreateICmp(upred, ll, rl),
                                 u.b.CreateICmp(upred, lt, rt));
                  },
                  [&]() -> Val* {
                    // min_len > 4 => min_len - 4 >= 1. Non-inbounds GEP on
                    // the unselected inline tail is never dereferenced.
                    Val* l_rest =
                        u.Sel(l_inl, l_tail,
                              Gep(u, u.i8, u.Load(u.ptr, l_tail), u.I64(4)));
                    Val* r_rest =
                        u.Sel(r_inl, r_tail,
                              Gep(u, u.i8, u.Load(u.ptr, r_tail), u.I64(4)));
                    Val* cmp =
                        EmitMemcmp(u, l_rest, r_rest, u.Sub(min_len, u.I32(4)));
                    return u.Sel(u.Eq(cmp, u.I32(0)),
                                 u.b.CreateICmp(upred, ll, rl),
                                 u.b.CreateICmp(spred, cmp, u.I32(0)));
                  });
            });
      });
  return u.Z64(res);
}

// Fixed-width calls return a tag separately from the result word. No bit
// pattern (including -1 or -2) is reserved. Only SQL failures are catchable.
// Without an arena, rejecting the private batch requests ordered replay.
template <class Invoke>
JitWordResult FixedResult(ValueType expected, LambStageArena* arena,
                          Invoke&& invoke) noexcept {
  auto reject = [arena](StatusCode code) -> JitWordResult {
    if (arena) arena->RecordFailure(code);
    return {0, 2};
  };
  try {
    auto result = invoke();
    if (!result.HasValue()) {
      const auto& status = result.GetStatus();
      if (MustAbortEvaluation(status) ||
          status.GetCode() == StatusCode::kCorrupt)
        return reject(status.GetCode());
      return {0, 1};
    }
    const auto& value = result.Value();
    if (value.IsNull()) return {0, 3};
    if (value.type != expected) return reject(StatusCode::kCorrupt);
    if (expected == ValueType::kNumeric) {
      const auto* stored = arena->StoreNumeric(value.AsNumeric());
      if (!stored) return {0, 2};
      return {std::bit_cast<uint64_t>(stored), 0};
    }
    if (expected == ValueType::kDouble)
      return {std::bit_cast<uint64_t>(value.value.double_value), 0};
    if (expected == ValueType::kDate)
      return {std::bit_cast<uint64_t>(value.DateDays()), 0};
    if (expected == ValueType::kTime)
      return {std::bit_cast<uint64_t>(value.AsTimeNanos()), 0};
    if (expected == ValueType::kInt64)
      return {std::bit_cast<uint64_t>(value.value.int_value), 0};
    return reject(StatusCode::kCorrupt);
  } catch (const std::bad_alloc&) {
    return reject(StatusCode::kMemoryLimitExceeded);
  } catch (...) {
    return {0, 2};
  }
}

// Text casts carry a type byte and a 16-bit decimal spec. Numeric
// operations carry three type bytes. Both reserve bit 24 for BOOL.
constexpr uint32_t kPredicateCast = 1U << 24;

extern "C" JitWordResult TinylambCastScalarText(
    const void* data, uint32_t literal, uint32_t target,
    LambStageArena* arena) noexcept {
  const auto type = static_cast<ValueType>(target & 255);
  return FixedResult(type, arena, [&] {
    return TryCastScalarText(StageTextView(data, literal), type,
                             NumericCastSpec::Decode((target >> 8) & 0xffff),
                             target & kPredicateCast);
  });
}

// Low three bytes encode the first two arguments and result. Builtins
// use the remaining byte for the optional third argument.
constexpr uint32_t FixedSignature(ValueType lhs, ValueType rhs,
                                  ValueType result) {
  return static_cast<uint32_t>(lhs) | (static_cast<uint32_t>(rhs) << 8) |
         (static_cast<uint32_t>(result) << 16);
}
// A boxed numeric input comes from a nested Value column (packed inputs and
// frame literals are materialized directly into lane-local stack slots).
// Only active, non-NULL lanes may inspect the cell.
extern "C" const Numeric128* TinylambNumericLeaf(LambStageArena* arena,
                                                 const void* base,
                                                 uint64_t index) noexcept {
  const auto& cell = static_cast<const Value*>(base)[index];
  if (!cell.IsNumeric()) {
    arena->RecordFailure(StatusCode::kCorrupt);
    return nullptr;
  }
  return arena->StoreNumeric(cell.AsNumeric());
}

// Copies a lane-local stack Numeric128 (from a packed Decimal64/Decimal128
// input or numeric literal) into the batch arena when it escapes as a stage
// output. A zero word records kCorrupt (e.g. an out-of-range literal scale).
// Takes the address as uint64_t (matching TinylambNumericOp) so emitted LLVM
// IR contains no inttoptr.
extern "C" const Numeric128* TinylambStoreNumeric(
    LambStageArena* arena, uint64_t value_word) noexcept {
  if (value_word == 0) {
    arena->RecordFailure(StatusCode::kCorrupt);
    return nullptr;
  }
  return arena->StoreNumeric(*std::bit_cast<const Numeric128*>(value_word));
}

// The compiled module can outlive its source program. Carry the operation
// tags as constants, not a pointer into that program's instruction vector.
extern "C" JitWordResult TinylambNumericOp(uint32_t tags, uint32_t signature,
                                           uint64_t lhs, uint64_t rhs,
                                           uint64_t lhs_null, uint64_t rhs_null,
                                           LambStageArena* arena) noexcept {
  using enum LambScalar::Kind;
  const auto kind = static_cast<LambScalar::Kind>(tags & 255);
  const auto op = tags >> 8;
  const auto first = static_cast<ValueType>(signature & 255);
  const auto second = static_cast<ValueType>((signature >> 8) & 255);
  const auto result = static_cast<ValueType>((signature >> 16) & 255);
  LambScalar::Inst inst(kind, 0, LambScalar::IsCast(kind) ? op : 0, {}, result);
  inst.predicate_result = signature & kPredicateCast;
  if (kind == kBinary) inst.op = static_cast<BinaryOperation>(op);
  if (kind == kUnary) inst.unary = static_cast<UnaryOperation>(op);
  if (kind == kCallBuiltin) {
    inst.builtin = static_cast<ScalarFunctionId>(op);
    inst.arity = second == ValueType::kNull ? 1 : 2;
  }
  auto read = [](ValueType type, uint64_t word, bool missing) {
    if (missing || type == ValueType::kNull) return Value();
    if (type == ValueType::kNumeric)
      return Value::Numeric(*std::bit_cast<const Numeric128*>(word));
    return LambScalar::FixedValue(type, std::bit_cast<int64_t>(word));
  };
  return FixedResult(result, arena, [&] {
    const auto a = read(first, lhs, lhs_null);
    return EvaluateLambNumeric(inst, a, read(second, rhs, rhs_null));
  });
}

// Three argument words. The low 16 bits name the function and the next
// three bits identify raw literal payloads. A NULL slice has a zero word.
// Absent arguments instead carry the kNull type in the signature.
extern "C" JitWordResult TinylambFixedBuiltin(uint32_t tag, uint32_t signature,
                                              uint64_t lhs, uint64_t rhs,
                                              uint64_t third,
                                              LambStageArena* arena) noexcept {
  const auto id = static_cast<ScalarFunctionId>(tag & 0xffff);
  const auto first = static_cast<ValueType>(signature & 255);
  const auto second = static_cast<ValueType>((signature >> 8) & 255);
  const auto result = static_cast<ValueType>((signature >> 16) & 255);
  const auto last = static_cast<ValueType>(signature >> 24);
  // Numeric results route through TinylambNumericOp; never allocate into
  // arena slabs here so the declaration's non-writing Other memory effect
  // holds unconditionally.
  if (result == ValueType::kNumeric) {
    if (arena) arena->RecordFailure(StatusCode::kCorrupt);
    return {0, 2};
  }
  return FixedResult(result, arena, [&] {
    auto view = [&](uint64_t word, unsigned i) {
      return StageTextView(std::bit_cast<const void*>(word),
                           tag & (1u << (16 + i)));
    };
    if (LambScalar::SliceInput(first))
      return ExecuteSliceBuiltin(
          id, first == ValueType::kBytes, view(lhs, 0),
          rhs ? view(rhs, 1) : std::string_view{},
          last == ValueType::kInt64 ? std::bit_cast<int64_t>(third) : 1);
    auto read = [&](ValueType type, uint64_t word, unsigned i) {
      if (type == ValueType::kNull) return Value();
      if (!LambScalar::SliceInput(type))
        return LambScalar::FixedValue(type, std::bit_cast<int64_t>(word));
      if (!word) return Value();
      auto data = view(word, i);
      return type == ValueType::kBytes ? Value::Bytes(data)
                                       : Value(std::string(data));
    };
    const Value args[] = {read(first, lhs, 0), read(second, rhs, 1),
                          read(last, third, 2)};
    return ExecuteFixedBuiltin(id, {args, last != ValueType::kNull     ? 3U
                                          : second != ValueType::kNull ? 2U
                                                                       : 1U});
  });
}

Val* EmitLaneToF64(IrUnit& u, const SsaLane& lane);
SsaLane EmitExtractDatePartSsa(IrUnit& u, ScalarFunctionId part,
                               const SsaLane& c, Val** err);

// Inputs are already typed by LambScalar. Only errors produced here can be
// absorbed by SAFE_* functions. The enclosing stage propagates child errors.
optional<SsaLane> EmitNumericBuiltin(IrUnit& u, ScalarFunctionId id,
                                     const SsaLane& arg, const SsaLane* right,
                                     bool floating, Val** failed) {
  using enum ScalarFunctionId;
  auto* zero = u.I64(0);
  auto safe = [&](SsaLane result, Val* invalid) {
    result.is_null = u.Or(result.is_null, invalid);
    return result;
  };
  switch (id) {
    case kGreatest:
    case kLeast: {
      const auto& other = right ? *right : arg;
      auto* missing = u.Or(arg.is_null, other.is_null);
      if (!floating) {
        auto* take = id == kGreatest ? u.Sgt(other.bits, arg.bits)
                                     : u.Slt(other.bits, arg.bits);
        return SsaLane{u.Sel(take, other.bits, arg.bits), missing};
      }
      auto* lhs = EmitLaneToF64(u, arg);
      auto* rhs = EmitLaneToF64(u, other);
      auto* take = id == kGreatest ? u.b.CreateFCmpOGT(rhs, lhs)
                                   : u.b.CreateFCmpOLT(rhs, lhs);
      auto* chosen = u.b.CreateBitCast(u.Sel(take, rhs, lhs), u.i64);
      auto* nan = u.I64(
          std::bit_cast<uint64_t>(std::numeric_limits<double>::quiet_NaN()));
      return SsaLane{u.Sel(u.b.CreateFCmpUNO(lhs, rhs), nan, chosen), missing,
                     true};
    }
    case kSafeAdd:
    case kSafeSubtract:
    case kSafeMultiply:
    case kSafeDivide: {
      const auto op = id == kSafeAdd        ? BO::kAdd
                      : id == kSafeSubtract ? BO::kSubtract
                      : id == kSafeMultiply ? BO::kMultiply
                                            : BO::kDivide;
      Val* invalid = BFalse(u);
      auto result = floating
                        ? EmitBinaryDoubleSsa(u, op, arg, *right, &invalid)
                        : EmitBinarySsa(u, op, arg, *right, true, &invalid);
      return safe(result, invalid);
    }
    case kSafeNegate: {
      if (arg.is_double) return EmitUnaryDoubleSsa(u, UO::kMinus, arg);
      Val* invalid = BFalse(u);
      auto result = EmitUnarySsa(u, UO::kMinus, arg, true, &invalid);
      return safe(result, invalid);
    }
    case kAbs:
      if (arg.is_double)
        return SsaLane{u.And(arg.bits, u.I64(0x7fffffffffffffffULL)),
                       arg.is_null, true};
      *failed = u.And(u.Not(arg.is_null), u.Eq(arg.bits, u.I64(U64(kI64Min))));
      return SsaLane{
          u.Sel(u.Slt(arg.bits, zero), u.b.CreateNeg(arg.bits), arg.bits),
          arg.is_null};
    case kSign: {
      if (!arg.is_double)
        return SsaLane{
            u.Sub(u.Z64(u.Sgt(arg.bits, zero)), u.Z64(u.Slt(arg.bits, zero))),
            arg.is_null};
      auto* x = EmitLaneToF64(u, arg);
      auto* z = llvm::ConstantFP::get(x->getType(), 0.0);
      auto* v =
          u.Sel(u.b.CreateFCmpOGT(x, z), u.I64(std::bit_cast<uint64_t>(1.0)),
                u.Sel(u.b.CreateFCmpOLT(x, z),
                      u.I64(std::bit_cast<uint64_t>(-1.0)), zero));
      return SsaLane{u.Sel(u.b.CreateFCmpUNO(x, x), arg.bits, v), arg.is_null,
                     true};
    }
    case kIsInf:
    case kIsNan: {
      if (!arg.is_double) return SsaLane{zero, arg.is_null};
      auto* mag = u.And(arg.bits, u.I64(0x7fffffffffffffffULL));
      auto* inf = u.I64(0x7ff0000000000000ULL);
      return SsaLane{u.Z64(id == kIsInf ? u.Eq(mag, inf) : u.Ult(inf, mag)),
                     arg.is_null};
    }
    case kRound:
    case kTrunc:
    case kTruncate:
    case kCeil:
    case kCeiling:
    case kFloor: {
      // A supplied precision requires the checked decimal scaling routine.
      if (right) return {};
      if (!arg.is_double) return arg;
      auto* x = EmitLaneToF64(u, arg);
      const auto op = id == kFloor                      ? Intr::floor
                      : id == kRound                    ? Intr::round
                      : id == kTrunc || id == kTruncate ? Intr::trunc
                                                        : Intr::ceil;
      auto* fn = u.Intrinsic(op, {x->getType()});
      auto* bits = u.b.CreateBitCast(u.b.CreateCall(fn, {x}), u.i64);
      if (op == Intr::round || op == Intr::trunc)
        bits = u.Sel(u.b.CreateFCmpUNO(x, x), arg.bits, bits);
      return SsaLane{bits, arg.is_null, true};
    }
    case kInternalBitAnd:
      return SsaLane{u.And(arg.bits, right->bits),
                     u.Or(arg.is_null, right->is_null)};
    case kInternalBitOr:
      return SsaLane{u.Or(arg.bits, right->bits),
                     u.Or(arg.is_null, right->is_null)};
    case kInternalBitXor:
      return SsaLane{u.b.CreateXor(arg.bits, right->bits),
                     u.Or(arg.is_null, right->is_null)};
    case kInternalShiftLeft:
    case kInternalShiftRight:
    case kDiv:
    case kMod: {
      // Only signed DIV uses integer division. Ordinary / produces DOUBLE.
      const auto op = id == kDiv                 ? BO::kDivide
                      : id == kMod               ? BO::kModulo
                      : id == kInternalShiftLeft ? BO::kShiftLeft
                                                 : BO::kShiftRight;
      return EmitBinarySsa(u, op, arg, *right, true, failed);
    }
    case kBitCount: {
      auto* call =
          u.b.CreateCall(u.Intrinsic(Intr::ctpop, {u.i64}), {arg.bits});
      jit_detail::SetSignedRangeMetadata(call, 0, 64);
      return SsaLane{call, arg.is_null};
    }
    case kSqrt: {
      if (right) return {};
      auto* x = EmitLaneToF64(u, arg);
      auto* z = llvm::ConstantFP::get(x->getType(), 0.0);
      auto* neg = u.b.CreateFCmpOLT(x, z);
      *failed = u.And(u.Not(arg.is_null), neg);
      // llvm.sqrt returns poison for strictly negative operands (< -0.0);
      // -0.0 and NaN are preserved (-0.0 is not < 0.0).
      auto* safe_x = u.Sel(u.Or(arg.is_null, neg), z, x);
      auto* res =
          u.b.CreateCall(u.Intrinsic(Intr::sqrt, {x->getType()}), {safe_x});
      return SsaLane{u.b.CreateBitCast(res, u.i64), arg.is_null, true};
    }
    case kIeeeDivide: {
      if (!right) return {};
      auto* lhs = EmitLaneToF64(u, arg);
      auto* rhs = EmitLaneToF64(u, *right);
      // IEEE_DIVIDE follows IEEE-754 directly without raising on 0 or overflow.
      auto* res = u.b.CreateFDiv(lhs, rhs);
      return SsaLane{u.b.CreateBitCast(res, u.i64),
                     u.Or(arg.is_null, right->is_null), true};
    }
    default:
      return {};
  }
}

// Cap direct-pointer expansion into `internal alwaysinline` inner kernels (M2).
// Inlining lowers `noalias` params to `!alias.scope` / `!noalias` metadata
// without forcing >6-arg trampolines through stack-passed ABI slots. Wider
// stages keep hoisted descriptor loads in the outer entry block and attach
// !alias.scope / !noalias metadata directly.
constexpr size_t kMaxInnerKernelArgs = 64;

struct InnerArgBuilder {
  struct DerefInfo {
    unsigned idx{};
    uint64_t align_bytes{};
    uint64_t deref_bytes{};
  };
  vector<Ty*> types;
  vector<Val*> call_args;
  vector<Val**> slots;
  vector<unsigned> noalias, readonly, writeonly, nocapture;
  vector<DerefInfo> deref;

  void Add(Val** slot, bool is_noalias = false, bool is_readonly = false,
           bool is_writeonly = false, bool is_nocapture = false,
           uint64_t deref_bytes = 0, uint64_t align_bytes = 0) {
    if (!*slot) return;
    const auto idx = static_cast<unsigned>(types.size());
    types.push_back((*slot)->getType());
    call_args.push_back(*slot);
    slots.push_back(slot);
    if (is_noalias) noalias.push_back(idx);
    if (is_readonly) readonly.push_back(idx);
    if (is_writeonly) writeonly.push_back(idx);
    if (is_nocapture) nocapture.push_back(idx);
    if (deref_bytes > 0) deref.push_back({idx, align_bytes, deref_bytes});
  }
  [[nodiscard]] size_t Size() const noexcept { return types.size(); }
  LFn* EmitTrampoline(IrUnit& u, Ty* ret_ty, string_view name) {
    auto* inner = u.CreateFn(ret_ty, types, name, LFn::InternalLinkage, noalias,
                             readonly, writeonly, nocapture);
    for (const auto& d : deref) {
      jit_detail::SetParamNonNullAlignDeref(inner, d.idx, d.align_bytes,
                                            d.deref_bytes);
    }
    inner->addFnAttr(llvm::Attribute::AlwaysInline);
    inner->addFnAttr(llvm::Attribute::NoUnwind);
    inner->addFnAttr(llvm::Attribute::WillReturn);
    auto* call = u.b.CreateCall(inner, call_args);
    if (ret_ty->isVoidTy())
      RetV(u);
    else
      Ret(u, call);
    for (size_t i = 0; i < slots.size(); ++i)
      *slots[i] = inner->getArg(static_cast<unsigned>(i));
    u.Entry(inner);
    return inner;
  }
};

extern "C" uint64_t TinylambExactAddWindow3(ExactF64Sum* dst, int32_t w0,
                                            int64_t l0, int64_t l1, int64_t l2,
                                            uint32_t flags) noexcept {
  return ExactF64Sum::TryAddWindow3(dst, static_cast<int>(w0), l0, l1, l2,
                                    static_cast<uint8_t>(flags));
}

struct K5bWindowState {
  Val *l0{}, *l1{}, *l2{}, *seen{}, *nnz{}, *oow{};
};

K5bWindowState MakeZeroK5bState(IrUnit& u, unsigned W) {
  Val* z64 = W > 1 ? u.b.CreateVectorSplat(W, u.I64(0)) : u.I64(0);
  Val* z1 = W > 1 ? u.b.CreateVectorSplat(W, BFalse(u)) : BFalse(u);
  return {z64, z64, z64, z1, z1, z1};
}

// Accumulates IEEE-754 binary64 bit patterns into a 3-limb fixed-exponent
// window (K5b: w0 ∈ [1, 61], T <= 1024). Strictly AVX2/NEON-symmetric (unsigned
// lshr + negate, NO vpsravq), zero fast-math flags, zero shift poison.
K5bWindowState EmitK5bWindow3Step(IrUnit& u, unsigned W, Val* bits, Val* keep,
                                  Val* w0_i64, const K5bWindowState& st) {
  auto c64 = [&](uint64_t v) -> Val* {
    return W > 1 ? u.b.CreateVectorSplat(W, u.I64(v)) : u.I64(v);
  };
  auto w0v = W > 1 ? u.b.CreateVectorSplat(W, w0_i64) : w0_i64;
  Val* exp = u.b.CreateAnd(u.b.CreateLShr(bits, c64(52)), c64(0x7FFULL));
  Val* base_exp = u.b.CreateAdd(u.b.CreateShl(w0v, c64(5)), c64(1));
  Val* rel = u.b.CreateSub(exp, base_exp);
  Val* in_win = u.b.CreateICmpULE(rel, c64(63));
  Val* is_zero =
      u.b.CreateICmpEQ(u.b.CreateAnd(bits, c64(0x7FFFFFFFFFFFFFFFULL)), c64(0));
  Val* is_hi = u.b.CreateICmpNE(u.b.CreateAnd(rel, c64(32)), c64(0));
  Val* off = u.b.CreateAnd(rel, c64(31));
  Val* inv_off = u.b.CreateSub(c64(32), off);
  Val* m = u.b.CreateOr(u.b.CreateAnd(bits, c64((uint64_t{1} << 52) - 1)),
                        c64(uint64_t{1} << 52));
  Val* u_low = u.b.CreateAnd(u.b.CreateShl(m, off), c64(0xFFFFFFFFULL));
  Val* u_high = u.b.CreateLShr(m, inv_off);
  Val* neg = u.b.CreateICmpSLT(bits, c64(0));
  Val* s_low = u.b.CreateSelect(neg, u.b.CreateNeg(u_low), u_low);
  Val* s_high = u.b.CreateSelect(neg, u.b.CreateNeg(u_high), u_high);
  Val* act = u.b.CreateAnd(keep, in_win);
  Val* add0 =
      u.b.CreateSelect(u.b.CreateAnd(act, u.b.CreateNot(is_hi)), s_low, c64(0));
  Val* add1 =
      u.b.CreateSelect(act, u.b.CreateSelect(is_hi, s_low, s_high), c64(0));
  Val* add2 = u.b.CreateSelect(u.b.CreateAnd(act, is_hi), s_high, c64(0));
  Val* nnz_bit = u.b.CreateICmpNE(bits, c64(0x8000000000000000ULL));
  return {
      u.b.CreateAdd(st.l0, add0),
      u.b.CreateAdd(st.l1, add1),
      u.b.CreateAdd(st.l2, add2),
      u.b.CreateOr(st.seen, keep),
      u.b.CreateOr(st.nnz, u.b.CreateAnd(keep, nnz_bit)),
      u.b.CreateOr(st.oow,
                   u.b.CreateAnd(keep, u.b.CreateAnd(u.b.CreateNot(is_zero),
                                                     u.b.CreateNot(in_win)))),
  };
}

// Emits tile-end flush for K5b window state: when `oow == 0 && seen != 0`,
// calls `TinylambExactAddWindow3(dst, w0, l0, l1, l2, flags)`; when
// `oow != 0`, invokes `emit_replay()` (calling `TinylambExactAddBits` without
// committing `l0..l2` so there is zero double-add). Branches to `oom_bb` on
// allocation failure (return 0).
template <typename ReplayFn>
void EmitK5bWindow3Commit(IrUnit& u, LFn* fn, Val* dst, Val* w0_i64,
                          const K5bWindowState& s, BB* oom_bb,
                          ReplayFn&& emit_replay) {
  Val* flags =
      u.Or(u.Sel(s.seen, u.I32(ExactF64Sum::kFlagSeen), u.I32(0)),
           u.Sel(s.nnz, u.I32(ExactF64Sum::kFlagNonNegativeZero), u.I32(0)));
  BB* oow_bb = u.BB(fn, "k5b.oow");
  BB* chk_seen = u.BB(fn, "k5b.seen");
  BB* win_bb = u.BB(fn, "k5b.win");
  BB* done_bb = u.BB(fn, "k5b.done");
  CBr(u, s.oow, oow_bb, chk_seen, u.UnlikelyWeights());
  SetIP(u, oow_bb);
  emit_replay();
  Br(u, done_bb);
  SetIP(u, chk_seen);
  CBr(u, s.seen, win_bb, done_bb);
  SetIP(u, win_bb);
  auto* callee = u.DeclareHelper("TinylambExactAddWindow3", u.i64,
                                 {u.ptr, u.i32, u.i64, u.i64, u.i64, u.i32},
                                 llvm::MemoryEffects::unknown(), {}, {0});
  Val* ok = u.b.CreateCall(
      callee, {dst, u.b.CreateTrunc(w0_i64, u.i32), s.l0, s.l1, s.l2, flags});
  CBr(u, u.Eq(ok, u.I64(0)), oom_bb, done_bb, u.UnlikelyWeights());
  SetIP(u, done_bb);
}

void CodegenBuilder::EmitStage(
    span<const LambScalar* const> programs, const LambScalar* filter,
    span<const JitPackedLayout> layouts, span<const uint8_t> input_columns,
    const LambScalar::Dominance& links,
    LambScalar::DecimalInputs decimal_inputs, const StageProgram& stage_ir,
    unsigned simd_width, bool fused_sum_double, bool use_opt_facts,
    const StageInputGuards* guards) {
  const bool packed = !layouts.empty();
  const size_t filter_offset = filter ? 1U : 0U;
  auto frame_decimals =
      [&](size_t frame) -> span<const LambScalar::DecimalInput> {
    return decimal_inputs.empty() ? span<const LambScalar::DecimalInput>{}
                                  : decimal_inputs[frame];
  };
  auto has_slice_literal = [](const LambScalar* program) {
    return program &&
           std::any_of(program->code.begin(), program->code.end(),
                       [](const auto& inst) {
                         return inst.kind == LambScalar::Kind::kFrameSlot &&
                                LambScalar::SliceInput(inst.type);
                       });
  };
  vector<unsigned> outer_nc;
  if (fused_sum_double) {
    outer_nc = {0, 1, 3, 4, 5};
  } else if (packed) {
    outer_nc = {0, 3};
    if (!has_slice_literal(filter)) outer_nc.push_back(1);
  } else {
    outer_nc = {0, 1, 3, 5, 6};
    if (!has_slice_literal(filter)) outer_nc.push_back(4);
  }
  LFn* outer = nullptr;
  if (fused_sum_double) {
    outer = u.CreateFn(u.i64, {u.ptr, u.ptr, u.i64, u.ptr, u.ptr, u.ptr, u.i32},
                       "tinylamb_fused_sum_double", LFn::ExternalLinkage, {5},
                       {0, 1, 3, 4}, {}, outer_nc);
  } else if (packed) {
    outer =
        u.CreateFn(u.i64, {u.ptr, u.ptr, u.i64, u.ptr}, "tinylamb_scalar_stage",
                   LFn::ExternalLinkage, {3}, {0, 1}, {3}, outer_nc);
  } else {
    outer = u.CreateFn(u.i64, {u.ptr, u.ptr, u.i64, u.ptr, u.ptr, u.ptr, u.ptr},
                       "tinylamb_scalar_stage", LFn::ExternalLinkage, {5, 6},
                       {0, 1, 3, 4}, {5}, outer_nc);
  }
  outer->addFnAttr(llvm::Attribute::NoUnwind);
  outer->addFnAttr(llvm::Attribute::WillReturn);
  u.Entry(outer);
  auto has_call = [](const LambScalar* program) {
    return program &&
           std::any_of(program->code.begin(), program->code.end(),
                       [](const auto& inst) {
                         return inst.kind == LambScalar::Kind::kCallBuiltin ||
                                inst.kind == LambScalar::Kind::kInSet ||
                                inst.type == ValueType::kNumeric ||
                                LambScalar::SliceInput(inst.type);
                       });
  };
  const bool any_call = has_call(filter) ||
                        std::any_of(programs.begin(), programs.end(), has_call);
  auto* word_res_ty = llvm::StructType::get(*u.ctx, {u.i64, u.i64});
  auto* ptr_res_ty = llvm::StructType::get(*u.ctx, {u.ptr, u.i64});
  auto* null_ptr = llvm::ConstantPointerNull::get(u.b.getPtrTy());
  auto word_res_const = [&](uint64_t tag) -> Val* {
    return llvm::ConstantStruct::get(word_res_ty, {u.I64(0), u.I64(tag)});
  };
  auto ptr_res_const = [&](uint64_t tag) -> Val* {
    return llvm::ConstantStruct::get(ptr_res_ty, {null_ptr, u.I64(tag)});
  };
  const auto read_all_mem = jit_detail::HelperMemoryEffects(
      llvm::ModRefInfo::Ref, llvm::ModRefInfo::Ref);
  const auto write_arg_read_other_mem = jit_detail::HelperMemoryEffects(
      llvm::ModRefInfo::ModRef, llvm::ModRefInfo::Ref);
  auto literal_like = [](const LambScalar& program,
                         const LambScalar::Inst& inst) {
    return inst.kind == LambScalar::Kind::kBinary &&
           LambScalar::IsLike(inst.op) &&
           program.code[inst.rhs].kind == LambScalar::Kind::kFrameSlot;
  };
  struct DerivedBinding {
    Val* w0{};  // kLikeDesc: len; kInSetDesc: set ptr; kSliceHeader8: slot ptr
    Val* w1{};  // kLikeDesc / kInSetDesc: deferred err_tag; kDivMagicI64: flags
    // Unpacked prologue invariants for kDivMagicI64 (E4).
    Val *mul128{}, *shift{}, *is_zero{}, *is_err_replay{}, *is_add{}, *is_sub{},
        *is_pos1{}, *is_neg1{};
  };
  using DerivedMap = std::unordered_map<uint64_t, DerivedBinding>;
  struct InputBinding {
    Val* data{};
    Val* bitmap{};
    bool is_slice{};
    LambScalar::DecimalInput decimal{};
    Val* num_slot{};
  };
  // Hoist Input {values, nulls} descriptors once in the outer entry block.
  auto load_inputs = [&](const LambScalar& program, Val* inputs_ptr,
                         span<const uint32_t> sources,
                         span<const LambScalar::DecimalInput> dec_specs) {
    using Input = LambScalar::Input;
    static_assert(sizeof(Input) == 2 * sizeof(void*) &&
                  offsetof(Input, nulls) == sizeof(void*));
    vector<InputBinding> cols;
    for (size_t id = 0; id < program.code.size(); ++id) {
      const auto& inst = program.code[id];
      if (inst.kind != LambScalar::Kind::kInput) continue;
      if (inst.lhs >= cols.size()) cols.resize(inst.lhs + 1);
      if (!sources.empty() && sources[id]) continue;
      if (cols[inst.lhs].data) continue;
      const auto base = uint64_t{inst.lhs} * 2;
      const auto dec = inst.lhs < dec_specs.size() ? dec_specs[inst.lhs]
                                                   : LambScalar::DecimalInput{};
      cols[inst.lhs] = {u.LoadAt(u.ptr, inputs_ptr, u.I64(base)),
                        u.LoadAt(u.ptr, inputs_ptr, u.I64(base + 1)),
                        LambScalar::SliceInput(inst.type), dec, nullptr};
    }
    return cols;
  };
  Val* count_arg = outer->getArg(2);
  Val* selection_arg =
      (packed || fused_sum_double) ? nullptr : outer->getArg(1);
  Val* logical_rows_arg =
      (filter && !fused_sum_double) ? outer->getArg(packed ? 3 : 5) : nullptr;
  Val* arena_arg =
      (!packed && !fused_sum_double && any_call) ? outer->getArg(6) : nullptr;
  Val* fused_dst_arg = fused_sum_double ? outer->getArg(5) : nullptr;
  Val* fused_w0_arg = nullptr;
  if (fused_sum_double) {
    Val* raw_w0 = u.b.CreateSExt(outer->getArg(6), u.i64);
    Val* lo = u.Sel(u.Slt(raw_w0, u.I64(ExactF64Sum::kMinWindowBase)),
                    u.I64(ExactF64Sum::kMinWindowBase), raw_w0);
    fused_w0_arg = u.Sel(u.Sgt(lo, u.I64(ExactF64Sum::kMaxWindowBase)),
                         u.I64(ExactF64Sum::kMaxWindowBase), lo);
  }
  Val* filter_literals = (filter && filter->RequiredBindings().query)
                             ? outer->getArg(packed ? 1 : 4)
                             : nullptr;
  auto filter_cols =
      (filter && !packed)
          ? load_inputs(*filter, outer->getArg(3), {}, frame_decimals(0))
          : vector<InputBinding>{};
  // Load descriptors once, outside both the dense and selected loops.
  using Output = LambScalar::Output;
  static_assert(sizeof(Output) == 4 * sizeof(void*) &&
                offsetof(Output, literals) == sizeof(void*) &&
                offsetof(Output, values) == 2 * sizeof(void*) &&
                offsetof(Output, nulls) == 3 * sizeof(void*));
  struct Binding {
    vector<InputBinding> cols;
    Val *literals{}, *values{}, *nulls{};
    DerivedMap derived;
    vector<Val*> num_lit_slots;
    llvm::MDNode *val_scope{}, *val_noalias{};
    llvm::MDNode *null_scope{}, *null_noalias{};
  };
  vector<Binding> bindings;
  const size_t output_count = StageOutputCount(programs);
  bindings.reserve(output_count);
  for (size_t i = 0; i < output_count; ++i) {
    if (fused_sum_double) {
      const auto req = programs[i]->RequiredBindings();
      auto cols = req.row ? load_inputs(*programs[i], outer->getArg(0), {}, {})
                          : vector<InputBinding>{};
      Val* literals = req.query ? outer->getArg(1) : nullptr;
      bindings.push_back({std::move(cols), literals, nullptr, nullptr, {}, {}});
      continue;
    }
    auto field = [&](size_t slot) {
      return u.LoadAt(u.ptr, outer->getArg(0), u.I64(4 * i + slot));
    };
    // Only the first output binds operands for a multi-root graph.
    if (i >= programs.size()) {
      bindings.push_back({{}, nullptr, field(2), field(3), {}, {}});
      continue;
    }
    const auto req = programs[i]->RequiredBindings();
    const span<const uint32_t> src =
        links.sources.empty() ? span<const uint32_t>{}
                              : span<const uint32_t>{links.sources[i]};
    auto cols = req.row ? load_inputs(*programs[i], field(0), src,
                                      frame_decimals(filter_offset + i))
                        : vector<InputBinding>{};
    Val* literals = req.query ? field(1) : nullptr;
    bindings.push_back({std::move(cols), literals, field(2), field(3), {}, {}});
  }
  using Column = JitInt64Kernels::Impl::PackedColumn;
  static_assert(sizeof(Column) == 48 && offsetof(Column, nulls) == 8 &&
                offsetof(Column, entries) == 16 &&
                offsetof(Column, base) == 24 && offsetof(Column, first) == 32 &&
                offsetof(Column, bytes) == 40);
  struct PackedBinding {
    Val *codes{}, *nulls{}, *entries{}, *base{}, *first{}, *bytes{};
  };
  array<PackedBinding, kMaxJitCols> columns{};
  for (size_t i = 0; i < layouts.size(); ++i) {
    const auto& layout = layouts[i];
    auto field = [&](auto* type, size_t slot) {
      return u.LoadAt(type, outer->getArg(0), u.I64(6 * i + slot));
    };
    auto& col = columns[i];
    if (layout.bits > 0) {
      col.codes = field(u.ptr, 0);
      col.first = field(u.i64, 4);
      col.bytes = field(u.i64, 5);
    }
    col.nulls = field(u.ptr, 1);
    if (layout.dictionary) col.entries = field(u.ptr, 2);
    if (layout.dictionary || !layout.raw_double) col.base = field(u.i64, 3);
  }

  // Forward hoisted pointers into an `internal alwaysinline` inner kernel so
  // LLVM sees direct `noalias writeonly` outputs and `readonly` inputs and
  // lowers them to `!alias.scope` / `!noalias` metadata on inlining (inputs may
  // alias each other, so never put `noalias` on inputs; slice pointers and
  // slice-bearing literal frames may be borrowed into arena/output, so omit
  // `nocapture` on them).
  InnerArgBuilder inner_args;
  // RunStage and RunPackedSelection return early on count == 0 and validate
  // output, logical_rows, and query-literal pointers, so these pointers are
  // proven nonnull and at least one element dereferenceable (M3).
  inner_args.Add(&count_arg);
  inner_args.Add(&selection_arg, false, true, false, true);
  inner_args.Add(&logical_rows_arg, true, false, true, true, sizeof(uint32_t),
                 alignof(uint32_t));
  inner_args.Add(&arena_arg, true, false, false, true);
  inner_args.Add(&fused_dst_arg, true, false, false, true);
  inner_args.Add(&fused_w0_arg);
  auto add_program_args = [&](const LambScalar& program,
                              vector<InputBinding>& cols, Val** literals) {
    for (auto& col : cols) {
      inner_args.Add(&col.data, false, true, false, !col.is_slice);
      inner_args.Add(&col.bitmap, false, true, false, true);
    }
    inner_args.Add(literals, false, true, false, !has_slice_literal(&program),
                   sizeof(int64_t), alignof(int64_t));
  };
  if (filter) add_program_args(*filter, filter_cols, &filter_literals);
  for (size_t i = 0; i < layouts.size(); ++i) {
    auto& col = columns[i];
    inner_args.Add(&col.codes, false, true, false, true);
    inner_args.Add(&col.nulls, false, true, false, true);
    inner_args.Add(&col.entries, false, true, false, true);
    inner_args.Add(&col.base);
    inner_args.Add(&col.first);
    inner_args.Add(&col.bytes);
  }
  for (size_t i = 0; i < output_count; ++i) {
    auto& b = bindings[i];
    if (i < programs.size())
      add_program_args(*programs[i], b.cols, &b.literals);
    inner_args.Add(&b.values, true, false, true, true, sizeof(int64_t),
                   alignof(int64_t));
    // Bit-packed uint64_t* null bitmap uses RMW for non-multiple-of-64 lanes,
    // so it must NOT be marked writeonly.
    inner_args.Add(&b.nulls, true, false, false, true, sizeof(uint64_t),
                   alignof(uint64_t));
  }

  LFn* fn = outer;
  BB* overflow = nullptr;
  llvm::MDNode* in_scope_md = nullptr;
  llvm::MDNode* all_out_md = nullptr;
  if (inner_args.Size() <= kMaxInnerKernelArgs) {
    fn = inner_args.EmitTrampoline(u, u.i64,
                                   fused_sum_double
                                       ? "tinylamb_fused_sum_double_inner"
                                       : "tinylamb_scalar_stage_inner");
    if (!any_call && !fused_sum_double) {
      jit_detail::SetFunctionMemoryEffects(
          fn, llvm::MemoryEffects::argMemOnly(llvm::ModRefInfo::ModRef));
    }
    overflow = u.BB(fn, "overflow");
  } else {
    overflow = u.BB(fn, "overflow");
    if (output_count > 0) {
      llvm::MDBuilder mdb(*u.ctx);
      auto* domain = mdb.createAliasScopeDomain("tinylamb.stage");
      auto* in_scope = mdb.createAliasScope("in", domain);
      vector<llvm::Metadata*> out_scopes;
      out_scopes.reserve(output_count * 2);
      for (size_t i = 0; i < output_count; ++i) {
        out_scopes.push_back(mdb.createAliasScope("out.val." + Str(i), domain));
        out_scopes.push_back(
            mdb.createAliasScope("out.null." + Str(i), domain));
      }
      in_scope_md = llvm::MDNode::get(*u.ctx, {in_scope});
      all_out_md = llvm::MDNode::get(*u.ctx, out_scopes);
      auto make_other = [&](size_t self) {
        vector<llvm::Metadata*> others;
        others.reserve(out_scopes.size());
        others.push_back(in_scope);
        for (size_t k = 0; k < out_scopes.size(); ++k)
          if (k != self) others.push_back(out_scopes[k]);
        return llvm::MDNode::get(*u.ctx, others);
      };
      for (size_t i = 0; i < output_count; ++i) {
        bindings[i].val_scope = llvm::MDNode::get(*u.ctx, {out_scopes[2 * i]});
        bindings[i].val_noalias = make_other(2 * i);
        bindings[i].null_scope =
            llvm::MDNode::get(*u.ctx, {out_scopes[2 * i + 1]});
        bindings[i].null_noalias = make_other(2 * i + 1);
      }
    }
  }
  Val* const arena_val = arena_arg ? arena_arg : static_cast<Val*>(null_ptr);
  // Allocate reusable lane-local Numeric128 slots in fn's true entry block
  // (shared by both dense and selected loops) so packed Decimal64/Decimal128
  // inputs and numeric literals avoid per-row TinylambNumericLeaf arena calls.
  auto* num_slot_ty = llvm::ArrayType::get(u.i8, sizeof(Numeric128));
  auto alloc_num_slot = [&](optional<uint8_t> fixed_scale,
                            optional<std::pair<uint64_t, uint64_t>> init_hilo =
                                std::nullopt) -> Val* {
    llvm::IRBuilder<> eb(&fn->getEntryBlock(), fn->getEntryBlock().begin());
    auto* slot = eb.CreateAlloca(num_slot_ty);
    slot->setAlignment(llvm::Align(alignof(Numeric128)));
    if (init_hilo) {
      eb.CreateStore(eb.getInt64(init_hilo->first), slot);
      eb.CreateStore(eb.getInt64(init_hilo->second),
                     eb.CreateGEP(u.i8, slot, eb.getInt64(8)));
    }
    // Zero scale + 7 trailing padding bytes once so by-value copies of
    // Numeric128 never touch uninitialized stack bytes.
    auto* tail = eb.CreateGEP(u.i8, slot, eb.getInt64(16));
    eb.CreateStore(eb.getInt64(0), tail);
    if (fixed_scale) eb.CreateStore(eb.getInt8(*fixed_scale), tail);
    return slot;
  };
  auto init_num_slots = [&](const LambScalar& program,
                            vector<InputBinding>& cols,
                            vector<Val*>& lit_slots) {
    for (auto& col : cols) {
      if (col.data && col.decimal.layout != DecimalLayout::kNone)
        col.num_slot = alloc_num_slot(col.decimal.scale);
    }
    for (size_t id = 0; id < program.code.size(); ++id) {
      const auto& inst = program.code[id];
      if (inst.kind == LambScalar::Kind::kFrameSlot &&
          inst.type == ValueType::kNumeric) {
        if (lit_slots.empty()) lit_slots.resize(program.code.size());
        lit_slots[id] = alloc_num_slot(std::nullopt);
      } else if (inst.kind == LambScalar::Kind::kImm &&
                 inst.type == ValueType::kNumeric) {
        if (lit_slots.empty()) lit_slots.resize(program.code.size());
        const auto hi = std::bit_cast<uint64_t>(program.imm_words[inst.lhs]);
        const auto lo =
            std::bit_cast<uint64_t>(program.imm_words[inst.lhs + 1]);
        const auto sc = static_cast<uint8_t>(program.imm_words[inst.lhs + 2]);
        lit_slots[id] = alloc_num_slot(sc, std::pair{hi, lo});
      } else if (inst.kind == LambScalar::Kind::kImm &&
                 LambScalar::SliceInput(inst.type)) {
        if (lit_slots.empty()) lit_slots.resize(program.code.size());
        // Match the frame-literal {int64_t len, bytes...} layout so
        // EmitSliceView and StageTextView read kImm slices uniformly.
        const auto text = program.ImmText(inst);
        vector<uint8_t> buf(sizeof(int64_t) + text.size(), 0);
        const auto len = static_cast<int64_t>(text.size());
        std::memcpy(buf.data(), &len, sizeof(len));
        if (!text.empty())
          std::memcpy(buf.data() + sizeof(len), text.data(), text.size());
        auto* init = llvm::ConstantDataArray::get(*u.ctx, buf);
        auto* gv = new llvm::GlobalVariable(
            *fn->getParent(), init->getType(), /*isConstant=*/true,
            llvm::GlobalValue::PrivateLinkage, init, "lamb.imm.str");
        gv->setAlignment(llvm::Align(alignof(int64_t)));
        gv->setUnnamedAddr(llvm::GlobalValue::UnnamedAddr::Global);
        lit_slots[id] = gv;
      }
    }
  };
  vector<Val*> filter_num_lit_slots;
  if (filter) init_num_slots(*filter, filter_cols, filter_num_lit_slots);
  for (size_t i = 0; i < programs.size(); ++i)
    init_num_slots(*programs[i], bindings[i].cols, bindings[i].num_lit_slots);
  auto call_store_numeric = [&](Val* word) -> Val* {
    auto* callee =
        u.DeclareHelper("TinylambStoreNumeric", u.ptr, {u.ptr, u.i64},
                        llvm::MemoryEffects::unknown(), {}, {0});
    return u.b.CreateCall(callee, {arena_val, word});
  };
  auto load_in = [&](Ty* ty, Val* base, Val* idx, bool inbounds = false) {
    auto* ld = u.LoadAt(ty, base, idx, 0, inbounds);
    TagAlias(ld, in_scope_md, all_out_md);
    return ld;
  };
  // Hoist precomputed kDerivedFrame descriptors (C8) once in fn's prologue,
  // before both dense and selected loops. No runtime bind helpers are called
  // and no deferred err_tag is acted on until an active non-NULL lane.
  auto* slice_slot_ty = llvm::ArrayType::get(u.i8, sizeof(StringSlice));
  auto init_derived = [&](const LambScalar& program, Val* literals) {
    DerivedMap out;
    if (program.num_derived == 0 || !literals) return out;
    using DK = LambScalar::DerivedKind;
    for (const auto& inst : program.code) {
      if (inst.kind != LambScalar::Kind::kDerivedFrame) continue;
      const DK dk = inst.GetDerivedKind();
      const uint64_t key = LambScalar::DerivedUseKey(dk, inst.rhs);
      if (out.contains(key)) continue;
      const uint64_t off = program.DerivedWordOffset(inst.lhs);
      if (dk == DK::kSliceHeader8) {
        llvm::IRBuilder<> eb(&fn->getEntryBlock(), fn->getEntryBlock().begin());
        auto* slot = eb.CreateAlloca(slice_slot_ty);
        slot->setAlignment(llvm::Align(alignof(StringSlice)));
        Val* w0 = load_in(u.i64, literals, u.I64(off));
        Val* w1 = load_in(u.i64, literals, u.I64(off + 1));
        u.Store(w0, slot);
        Val* len = u.Load(u.i32, slot);
        Val* tail = Gep(u, u.i8, slot, u.I64(8));
        auto* inl_bb = u.BB(fn, "dslice.inl");
        auto* ptr_bb = u.BB(fn, "dslice.ptr");
        auto* join_bb = u.BB(fn, "dslice.m");
        CBr(u, u.Ule(len, u.I32(StringSlice::kInlineLimit)), inl_bb, ptr_bb);
        SetIP(u, inl_bb);
        u.Store(w1, tail);
        Br(u, join_bb);
        SetIP(u, ptr_bb);
        // Resolve copy-relocatable body word offset with zero inttoptr.
        u.Store(Gep(u, u.i64, literals, u.Add(w1, u.I64(1))), tail);
        Br(u, join_bb);
        SetIP(u, join_bb);
        out.emplace(key, DerivedBinding{slot, nullptr});
      } else if (dk == DK::kDivMagicI64) {
        Val* w0 = load_in(u.i64, literals, u.I64(off));
        Val* w1 = load_in(u.i64, literals, u.I64(off + 1));
        DerivedBinding db;
        db.w0 = w0;
        db.w1 = w1;
        db.mul128 = u.b.CreateSExt(w0, u.i128);
        db.shift = u.And(w1, u.I64(LambScalar::kDivMagicShiftMask));
        Val* err_tag = u.And(w1, u.I64(LambScalar::kDivMagicErrMask));
        db.is_zero = u.Eq(err_tag, u.I64(uint64_t{LambScalar::kDerivedErrSql}
                                         << LambScalar::kDivMagicErrShift));
        // Any non-zero error tag other than kDerivedErrSql routes to replay.
        db.is_err_replay = u.And(u.Ne(err_tag, u.I64(0)), u.Not(db.is_zero));
        db.is_add = u.Ne(u.And(w1, u.I64(LambScalar::kDivMagicAdd)), u.I64(0));
        db.is_sub = u.Ne(u.And(w1, u.I64(LambScalar::kDivMagicSub)), u.I64(0));
        db.is_pos1 =
            u.Ne(u.And(w1, u.I64(LambScalar::kDivMagicPosOne)), u.I64(0));
        db.is_neg1 =
            u.Ne(u.And(w1, u.I64(LambScalar::kDivMagicNegOne)), u.I64(0));
        out.emplace(key, db);
      } else {
        Ty* w0_ty = dk == DK::kInSetDesc ? u.ptr : u.i64;
        Val* w0 = load_in(w0_ty, literals, u.I64(off));
        Val* w1 = load_in(u.i64, literals, u.I64(off + 1));
        out.emplace(key, DerivedBinding{w0, w1});
      }
    }
    return out;
  };
  const DerivedMap filter_derived =
      filter ? init_derived(*filter, filter_literals) : DerivedMap{};
  for (size_t i = 0; i < programs.size(); ++i)
    bindings[i].derived = init_derived(*programs[i], bindings[i].literals);
  const DerivedMap empty_derived;
  struct IntRange {
    int64_t lo{};
    int64_t hi{};
  };
  auto try_range_binary = [](BO op, IntRange a,
                             IntRange b) noexcept -> optional<IntRange> {
    using I128 = __int128;
    constexpr I128 kMin = kI64Min;
    constexpr I128 kMax = kI64Max;
    I128 lo = 0, hi = 0;
    if (op == BO::kAdd) {
      lo = I128(a.lo) + I128(b.lo);
      hi = I128(a.hi) + I128(b.hi);
    } else if (op == BO::kSubtract) {
      lo = I128(a.lo) - I128(b.hi);
      hi = I128(a.hi) - I128(b.lo);
    } else if (op == BO::kMultiply) {
      const I128 p0 = I128(a.lo) * I128(b.lo);
      const I128 p1 = I128(a.lo) * I128(b.hi);
      const I128 p2 = I128(a.hi) * I128(b.lo);
      const I128 p3 = I128(a.hi) * I128(b.hi);
      lo = std::min({p0, p1, p2, p3});
      hi = std::max({p0, p1, p2, p3});
    } else {
      return std::nullopt;
    }
    if (lo < kMin || hi > kMax) return std::nullopt;
    return IntRange{static_cast<int64_t>(lo), static_cast<int64_t>(hi)};
  };
  struct Checked {
    SsaLane value;
    Val* failed{};
    bool stack_numeric{};
    optional<Proven<IntRange>> range{};
  };
  StageOptResult filter_opt;
  vector<StageOptResult> proj_opts(programs.size());
  if (use_opt_facts) {
    const bool single_frame = (filter != nullptr && programs.empty()) ||
                              (filter == nullptr && programs.size() == 1);
    const StageInputGuards empty_guards;
    if (filter) {
      filter_opt =
          AnalyzeLambScalar(*filter, {.root_true_only = true},
                            (single_frame && guards) ? *guards : empty_guards);
    }
    for (size_t i = 0; i < programs.size(); ++i) {
      proj_opts[i] =
          AnalyzeLambScalar(*programs[i], {.root_true_only = false},
                            (single_frame && guards) ? *guards : empty_guards);
    }
  }
  auto find_in_range_hint = [](const StageOptResult* opt,
                               size_t id) noexcept -> const InRangeHint* {
    if (!opt) return nullptr;
    for (const auto& h : opt->in_range_hints) {
      if (h.and_id == id) return &h;
    }
    return nullptr;
  };
  auto evaluate = [&](const LambScalar& program, span<const InputBinding> cols,
                      Val* literals, const DerivedMap& derived,
                      span<Val* const> num_lit_slots, Val* physical,
                      span<const Checked> cached, span<const uint8_t> hoist,
                      const SsaLane* decoded = nullptr,
                      Val* invalid_code = nullptr,
                      span<const Checked> passing = {},
                      span<const uint32_t> sources = {},
                      Val** arena_dirty = nullptr, Val** err_io = nullptr,
                      bool dense_inbounds = false, bool assume_nonnull = false,
                      const StageOptResult* opt = nullptr) {
    // Unified explicit-mask SSA error model: every instruction carries its own
    // catchable SQL error bit in values[id].failed (fatal/arena failures live
    // separately in runtime_failure and are never absorbed by IFERROR).
    // `uncaught_error` prevents a later arena/helper call from shadowing an
    // earlier uncaught SQL error (any op in a pure eager DAG, or an already
    // completed output root in a multi-root DAG).
    auto try_div_mod_magic =
        [&](bool is_mod, uint32_t lhs_id, uint32_t rhs_id, const SsaLane& lv,
            const SsaLane& rv, Val** err_out,
            Val** replay_out = nullptr) -> optional<SsaLane> {
      using enum LambScalar::Kind;
      using DK = LambScalar::DerivedKind;
      const auto& li = program.code[lhs_id];
      const auto& ri = program.code[rhs_id];
      if (li.type != ValueType::kInt64 || ri.type != ValueType::kInt64)
        return std::nullopt;
      Val* en = u.Or(lv.is_null, rv.is_null);
      Val* nn = u.Not(en);
      if (ri.kind == kImm) {
        const int64_t d = program.imm_words[ri.lhs];
        if (d == 0) {
          *err_out = nn;
          return SsaLane{u.I64(0), en};
        }
        if (d == 1) {
          *err_out = BFalse(u);
          return SsaLane{is_mod ? u.I64(0) : lv.bits, en};
        }
        if (d == -1) {
          *err_out = u.And(nn, u.Eq(lv.bits, u.I64(U64(kI64Min))));
          return SsaLane{is_mod ? u.I64(0) : u.b.CreateNeg(lv.bits), en};
        }
        const SignedDivMagicI64 magic = ComputeSignedDivMagicI64(d);
        const uint64_t s =
            magic.shift_and_flags & LambScalar::kDivMagicShiftMask;
        *err_out = BFalse(u);
        if (magic.shift_and_flags & LambScalar::kDivMagicPow2) {
          Val* sign = u.b.CreateAShr(lv.bits, u.I64(s));
          Val* adj = u.LShr(sign, u.I64(63U - s));
          Val* q = u.b.CreateAShr(u.Add(lv.bits, adj), u.I64(s + 1U));
          return SsaLane{is_mod ? u.Sub(lv.bits, u.Shl(q, u.I64(s + 1U))) : q,
                         en};
        }
        Val* prod =
            u.b.CreateMul(u.b.CreateSExt(lv.bits, u.i128),
                          llvm::ConstantInt::getSigned(u.i128, magic.mul));
        Val* q = u.b.CreateTrunc(u.b.CreateLShr(prod, 64), u.i64);
        if (magic.shift_and_flags & LambScalar::kDivMagicAdd)
          q = u.Add(q, lv.bits);
        if (magic.shift_and_flags & LambScalar::kDivMagicSub)
          q = u.Sub(q, lv.bits);
        if (s > 0) q = u.b.CreateAShr(q, u.I64(s));
        q = u.Add(q, u.LShr(q, u.I64(63)));
        return SsaLane{is_mod ? u.Sub(lv.bits, u.Mul(q, u.I64(U64(d)))) : q,
                       en};
      }
      if (ri.kind == kFrameSlot) {
        const auto it =
            derived.find(LambScalar::DerivedUseKey(DK::kDivMagicI64, ri.lhs));
        if (it == derived.end()) return std::nullopt;
        const auto& dm = it->second;
        Val* prod = u.b.CreateMul(u.b.CreateSExt(lv.bits, u.i128), dm.mul128);
        Val* q = u.b.CreateTrunc(u.b.CreateLShr(prod, 64), u.i64);
        q = u.Sel(dm.is_add, u.Add(q, lv.bits), q);
        q = u.Sel(dm.is_sub, u.Sub(q, lv.bits), q);
        q = u.b.CreateAShr(q, dm.shift);
        q = u.Add(q, u.LShr(q, u.I64(63)));
        q = u.Sel(dm.is_pos1, lv.bits, q);
        q = u.Sel(dm.is_neg1, u.b.CreateNeg(lv.bits), q);
        Val* neg1_ovf = u.And(dm.is_neg1, u.Eq(lv.bits, u.I64(U64(kI64Min))));
        *err_out = u.And(nn, u.Or(dm.is_zero, neg1_ovf));
        if (replay_out) *replay_out = u.And(nn, dm.is_err_replay);
        return SsaLane{is_mod ? u.Sub(lv.bits, u.Mul(q, rv.bits)) : q, en};
      }
      return std::nullopt;
    };
    const bool has_sc = program.HasShortCircuit();
    Val* uncaught_error = BFalse(u);
    const auto meta =
        has_call(&program) ? program.Analyze() : vector<LambScalar::InstMeta>{};
    vector<uint8_t> is_root;
    if (!program.outputs.empty() && has_call(&program)) {
      is_root.assign(program.code.size(), 0);
      for (const uint32_t r : program.outputs) is_root[r] = 1;
    }
    auto note_uncaught = [&](size_t id, Val* err) {
      if (!has_sc || (!is_root.empty() && is_root[id]))
        uncaught_error = u.Or(uncaught_error, err);
    };
    auto raw_literal = [&](uint32_t operand) {
      return LambScalar::IsLiteralLeaf(program.code[operand].kind) &&
             (meta.empty() || !meta[operand].NeedsSliceDesc());
    };
    Val* runtime_failure = BFalse(u);
    const auto count = hoist.empty() ? program.code.size() : hoist.size();
    vector<Checked> values;
    values.reserve(count);
    vector<Val*> mask_vals(program.masks.empty() ? 0 : count, nullptr);
    auto mask_of = [&](size_t id) -> Val* {
      const uint32_t m = program.MaskOf(id);
      return m == LambScalar::kRootMask ? BTrue(u) : mask_vals[m - 1];
    };
    auto call_active = [&](Val* missing_arg, Val* child_failed) {
      auto* active =
          u.And(mask_of(values.size()),
                u.Not(u.Or(missing_arg, u.Or(child_failed, uncaught_error))));
      active = u.And(active, u.Not(runtime_failure));
      if (invalid_code) active = u.And(active, u.Not(invalid_code));
      return active;
    };
    auto mark_arena_dirty = [&](Val* active) {
      if (arena_dirty) *arena_dirty = u.Or(*arena_dirty, active);
    };
    auto numeric_leaf = [&](Val* base, Val* index, Val* missing) {
      auto* active = call_active(missing, BFalse(u));
      mark_arena_dirty(active);
      auto* number = u.IfElse(
          active, "numeric_leaf",
          [&]() -> Val* {
            auto* callee = u.DeclareHelper(
                "TinylambNumericLeaf", u.ptr, {u.ptr, u.ptr, u.i64},
                llvm::MemoryEffects::unknown(), {1}, {0, 1});
            return u.b.CreateCall(callee, {arena_val, base, index});
          },
          [&] { return null_ptr; });
      auto* absent = u.b.CreateIsNull(number);
      runtime_failure = u.Or(runtime_failure, u.And(active, absent));
      return SsaLane{u.b.CreatePtrToInt(number, u.i64), absent};
    };
    for (size_t id = 0; id < count; ++id) {
      if (!hoist.empty() && !hoist[id]) {
        // Preserve definition IDs. No hoisted operation can read this slot.
        values.push_back({});
        continue;
      }
      if (id < cached.size() && cached[id].failed) {
        values.push_back(cached[id]);
        note_uncaught(id, cached[id].failed);
        continue;
      }
      const auto& inst = program.code[id];
      using enum LambScalar::Kind;
      if (!sources.empty() && sources[values.size()]) {
        values.push_back(passing[sources[values.size()] - 1]);
        continue;
      }
      SsaLane value;
      Val* failed = BFalse(u);
      bool stack_numeric = false;
      optional<Proven<IntRange>> range;
      bool date_in_range = false;
      auto apply_nullif = [&] {
        // Equality determines only nullability. Preserve the original lane,
        // including its type, decimal scale and signed zero.
        auto* equal = u.And(u.Not(value.is_null), u.Ne(value.bits, u.I64(0)));
        value = values[inst.lhs].value;
        value.is_null = u.Or(value.is_null, equal);
        stack_numeric = values[inst.lhs].stack_numeric;
      };
      const bool two_args = inst.kind == kBinary || inst.kind == kNullIf ||
                            (inst.kind == kCallBuiltin && inst.arity == 2);
      if ((two_args || inst.kind == kUnary || LambScalar::IsCast(inst.kind) ||
           inst.kind == kCallBuiltin) &&
          program.code[inst.lhs].type != ValueType::kVarChar &&
          (inst.type == ValueType::kNumeric ||
           program.code[inst.lhs].type == ValueType::kNumeric ||
           (two_args && program.code[inst.rhs].type == ValueType::kNumeric))) {
        const auto& left = values[inst.lhs];
        const auto& right = two_args ? values[inst.rhs] : left;
        auto* child_failed = u.Or(left.failed, right.failed);
        const auto opcode =
            LambScalar::IsCast(inst.kind) ? inst.rhs
            : inst.kind == kCallBuiltin   ? static_cast<uint32_t>(inst.builtin)
            : inst.kind == kUnary         ? static_cast<uint32_t>(inst.unary)
                                          : static_cast<uint32_t>(inst.op);
        const auto kind = inst.kind == kNullIf ? kBinary : inst.kind;
        const auto tags = static_cast<uint32_t>(kind) | (opcode << 8);
        const auto signature =
            FixedSignature(
                program.code[inst.lhs].type,
                two_args ? program.code[inst.rhs].type : ValueType::kNull,
                inst.kind == kNullIf ? ValueType::kInt64 : inst.type) |
            (inst.predicate_result ? kPredicateCast : 0U);
        const bool allocates_numeric =
            inst.kind != kNullIf && inst.type == ValueType::kNumeric;
        auto* active = call_active(BFalse(u), child_failed);
        if (allocates_numeric) mark_arena_dirty(active);
        auto* res = u.IfElse(
            active, "numeric_op",
            [&]() -> Val* {
              auto* callee = u.DeclareHelper(
                  "TinylambNumericOp", word_res_ty,
                  {u.i32, u.i32, u.i64, u.i64, u.i64, u.i64, u.ptr},
                  llvm::MemoryEffects::unknown(), {}, {6});
              auto* call = u.b.CreateCall(
                  callee, {u.I32(tags), u.I32(signature), left.value.bits,
                           right.value.bits, u.Z64(left.value.is_null),
                           u.Z64(right.value.is_null), arena_val});
              if (!allocates_numeric)
                jit_detail::SetCallMemoryEffects(call,
                                                 write_arg_read_other_mem);
              return call;
            },
            [&] { return word_res_const(3); });
        auto* code = u.b.CreateExtractValue(res, 1);
        runtime_failure = u.Or(runtime_failure, u.Eq(code, u.I64(2)));
        failed = u.Or(child_failed, u.Eq(code, u.I64(1)));
        value = {u.b.CreateExtractValue(res, 0), u.Eq(code, u.I64(3)),
                 inst.type == ValueType::kDouble};
        if (inst.kind == kNullIf) apply_nullif();
        note_uncaught(id, failed);
        values.push_back({value, failed, stack_numeric});
        continue;
      }
      switch (inst.kind) {
        case kInput: {
          if (decoded) {
            value = decoded[input_columns[inst.lhs]];
            break;
          }
          auto* data = cols[inst.lhs].data;
          auto* bitmap = cols[inst.lhs].bitmap;
          Val* missing =
              assume_nonnull
                  ? static_cast<Val*>(BFalse(u))
                  : u.IfElse(
                        u.b.CreateIsNull(bitmap), "nulls",
                        [&] { return BFalse(u); },
                        [&] {
                          return IsNull(bitmap, physical, in_scope_md,
                                        all_out_md, dense_inbounds);
                        });
          if (inst.type == ValueType::kNumeric) {
            const auto& col = cols[inst.lhs];
            if (col.decimal.layout == DecimalLayout::kNone) {
              value = numeric_leaf(data, physical, missing);
            } else {
              auto* active = call_active(missing, BFalse(u));
              Val* slot = col.num_slot;
              auto* number = u.IfElse(
                  active, "numeric_packed",
                  [&]() -> Val* {
                    Val* hi = nullptr;
                    Val* lo = nullptr;
                    if (col.decimal.layout == DecimalLayout::kDec64) {
                      lo = load_in(u.i64, data, physical);
                      hi = u.b.CreateAShr(lo, u.I64(63));
                    } else {
                      // Decimal128Bits is {lo @0, hi @8}; Numeric128 is
                      // {hi @0, lo @8, scale @16} (scale stored in entry).
                      Val* base_idx = u.Shl(physical, u.I64(1));
                      lo = load_in(u.i64, data, base_idx);
                      hi = load_in(u.i64, data, u.Or(base_idx, u.I64(1)));
                    }
                    u.Store(hi, slot);
                    u.Store(lo, Gep(u, u.i8, slot, u.I64(8)));
                    return slot;
                  },
                  [&] { return null_ptr; });
              value = {u.b.CreatePtrToInt(number, u.i64),
                       u.b.CreateIsNull(number)};
              stack_numeric = true;
            }
            break;
          }
          if (LambScalar::SliceInput(inst.type)) {
            // Never load a slice payload
            // before resolving the input NULL and control-flow masks.
            static_assert(sizeof(StringSlice) == 16 &&
                          offsetof(StringSlice, length) == 0);
            value = {
                Gep(u, u.i8, data, u.Mul(physical, u.I64(sizeof(StringSlice)))),
                missing};
            break;
          }
          value = {load_in(u.i64, data, physical, dense_inbounds), missing,
                   inst.type == ValueType::kDouble};
          break;
        }
        case kFrameSlot:
        case kImm: {
          const bool is_imm = inst.kind == kImm;
          if (inst.type == ValueType::kNumeric) {
            if (is_imm) {
              // Valid() guarantees 0 <= scale <= kMaxScale; entry block wrote
              // the immutable {hi, lo, scale} triple into num_lit_slots[id].
              value = {u.b.CreatePtrToInt(num_lit_slots[id], u.i64), BFalse(u)};
              stack_numeric = true;
              break;
            }
            auto* active = call_active(BFalse(u), BFalse(u));
            Val* slot = num_lit_slots[id];
            auto* number = u.IfElse(
                active, "numeric_lit",
                [&]() -> Val* {
                  auto* offset = load_in(u.i64, literals, u.I64(inst.lhs));
                  auto* body = Gep(u, u.i64, literals, offset);
                  auto* hi = load_in(u.i64, body, u.I64(0));
                  auto* lo = load_in(u.i64, body, u.I64(1));
                  auto* sc = load_in(u.i64, body, u.I64(2));
                  auto* bad = u.Ult(u.I64(Numeric128::kMaxScale), sc);
                  auto* bad_bb = u.BB(fn, "numeric_lit.bad");
                  auto* ok_bb = u.BB(fn, "numeric_lit.ok");
                  auto* join_bb = u.BB(fn, "numeric_lit.m");
                  CBr(u, bad, bad_bb, ok_bb, u.UnlikelyWeights());
                  SetIP(u, bad_bb);
                  auto* err_ptr = call_store_numeric(u.I64(0));
                  Br(u, join_bb);
                  SetIP(u, ok_bb);
                  u.Store(hi, slot);
                  u.Store(lo, Gep(u, u.i8, slot, u.I64(8)));
                  u.Store(u.b.CreateTrunc(sc, u.i8),
                          Gep(u, u.i8, slot, u.I64(16)));
                  Br(u, join_bb);
                  SetIP(u, join_bb);
                  return u.Phi2(u.ptr, err_ptr, bad_bb, slot, ok_bb);
                },
                [&] { return null_ptr; });
            auto* absent = u.b.CreateIsNull(number);
            runtime_failure = u.Or(runtime_failure, u.And(active, absent));
            value = {u.b.CreatePtrToInt(number, u.i64), absent};
            stack_numeric = true;
            break;
          }
          if (LambScalar::SliceInput(inst.type)) {
            Val* body = is_imm ? num_lit_slots[id]
                               : Gep(u, u.i64, literals,
                                     load_in(u.i64, literals, u.I64(inst.lhs)));
            value = {body, BFalse(u)};
            if (!meta.empty() && meta[id].NeedsSliceDesc()) {
              auto* active = call_active(value.is_null, failed);
              mark_arena_dirty(active);
              auto* slice = u.IfElse(
                  active, "literal_slice",
                  [&]() -> Val* {
                    // Borrow stores a pointer into `data` for non-inline text,
                    // so arg 1 must NOT be marked nocapture.
                    auto* callee = u.DeclareHelper(
                        "TinylambLiteralSlice", u.ptr, {u.ptr, u.ptr},
                        llvm::MemoryEffects::unknown(), {1}, {0});
                    return u.b.CreateCall(callee, {arena_val, value.bits});
                  },
                  [&] { return null_ptr; });
              auto* absent = u.b.CreateIsNull(slice);
              runtime_failure = u.Or(runtime_failure, u.And(active, absent));
              value = {slice, absent};
            }
            break;
          }
          Val* bits = is_imm ? static_cast<Val*>(u.I64(std::bit_cast<uint64_t>(
                                   program.imm_words[inst.lhs])))
                             : load_in(u.i64, literals, u.I64(inst.lhs));
          value = {bits, BFalse(u), inst.type == ValueType::kDouble};
          break;
        }
        case kNull:
          value = {LambScalar::SliceInput(inst.type)
                       ? llvm::Constant::getNullValue(u.ptr)
                       : u.I64(0),
                   BTrue(u), inst.type == ValueType::kDouble};
          break;
        case kPromoteNumeric:
        case kCast:
        case kSafeCast: {
          const auto& child = values[inst.lhs];
          const auto& arg = child.value;
          failed = child.failed;
          const auto& source = program.code[inst.lhs];
          if (source.type == ValueType::kVarChar) {
            const bool allocates_numeric = inst.type == ValueType::kNumeric;
            auto* active = call_active(arg.is_null, failed);
            if (allocates_numeric) mark_arena_dirty(active);
            auto* res = u.IfElse(
                active, "cast_text",
                [&]() -> Val* {
                  auto* callee = u.DeclareHelper(
                      "TinylambCastScalarText", word_res_ty,
                      {u.ptr, u.i32, u.i32, u.ptr},
                      llvm::MemoryEffects::unknown(), {0}, {0, 3});
                  auto* call = u.b.CreateCall(
                      callee,
                      {arg.bits, u.I32(raw_literal(inst.lhs)),
                       u.I32(static_cast<uint32_t>(inst.type) |
                             (inst.rhs << 8) |
                             (inst.predicate_result ? kPredicateCast : 0U)),
                       arena_val});
                  if (!allocates_numeric)
                    jit_detail::SetCallMemoryEffects(call,
                                                     write_arg_read_other_mem);
                  return call;
                },
                [&] { return word_res_const(0); });
            auto* code = u.b.CreateExtractValue(res, 1);
            runtime_failure = u.Or(runtime_failure, u.Eq(code, u.I64(2)));
            auto* invalid = u.Eq(code, u.I64(1));
            value = {u.b.CreateExtractValue(res, 0),
                     u.Or(arg.is_null, u.Eq(code, u.I64(3))),
                     inst.type == ValueType::kDouble};
            if (inst.kind == kSafeCast)
              value.is_null = u.Or(value.is_null, invalid);
            else
              failed = u.Or(failed, invalid);
            break;
          }
          if (inst.predicate_result) {
            // NaN is true. Both signs of floating zero are false.
            auto* nonzero = arg.is_double
                                ? u.b.CreateFCmpUNE(EmitLaneToF64(u, arg),
                                                    llvm::ConstantFP::get(
                                                        u.b.getDoubleTy(), 0.0))
                                : u.Ne(arg.bits, u.I64(0));
            value = {u.Z64(nonzero), arg.is_null};
            break;
          }
          // An explicit BOOL -> INT64 drops the predicate domain but keeps
          // the physical word, including UNKNOWN's null flag.
          if (LambScalar::Predicate(source) && inst.type == ValueType::kInt64) {
            value = arg;
            break;
          }
          if (source.type == ValueType::kDate ||
              inst.type == ValueType::kDate) {
            // DATE stores signed epoch days. Only the integer-to-DATE
            // direction requires a positive year (TryFormatDateDays).
            value = arg;
            if (inst.type == ValueType::kDate) {
              using namespace std::chrono;
              constexpr auto first =
                  sys_days{year{1} / January / 1}.time_since_epoch().count();
              auto* invalid =
                  u.And(u.Not(arg.is_null),
                        u.Or(u.Slt(arg.bits, u.I64(U64(first))),
                             u.Sgt(arg.bits, u.I64(U64(kDateMaxDays)))));
              if (inst.kind == kSafeCast)
                value.is_null = u.Or(arg.is_null, invalid);
              else
                failed = u.Or(failed, invalid);
            }
            break;
          }
          auto* number = EmitLaneToF64(u, arg);
          if (inst.type == ValueType::kDouble) {
            value = {u.b.CreateBitCast(number, u.i64), arg.is_null, true};
          } else {
            // CastToInteger rounds ties away from zero. Ordered comparisons
            // also reject NaN. Keep poison out of FPToSI even in skipped arms.
            auto* f64 = u.b.getDoubleTy();
            auto* zero = llvm::ConstantFP::get(f64, 0.0);
            auto* rounded =
                u.b.CreateCall(u.Intrinsic(llvm::Intrinsic::round, {f64}),
                               {u.Sel(arg.is_null, zero, number)});
            auto* valid = u.And(
                u.b.CreateFCmpOGE(rounded, llvm::ConstantFP::get(f64, -0x1p63)),
                u.b.CreateFCmpOLT(rounded, llvm::ConstantFP::get(f64, 0x1p63)));
            value = {u.b.CreateFPToSI(u.Sel(valid, rounded, zero), u.i64),
                     arg.is_null, false};
            if (inst.kind == kSafeCast)
              value.is_null = u.Or(arg.is_null, u.Not(valid));
            else
              failed = u.Or(failed, u.Not(valid));
          }
          break;
        }
        case kCallBuiltin: {
          const auto& arg = values[inst.lhs];
          if (IsIntegerDatePart(inst.builtin)) {
            // Pure integer arithmetic on safe day counts. As for unary
            // operations, enclosing control flow masks inactive failures.
            value = EmitExtractDatePartSsa(u, inst.builtin, arg.value, &failed);
            failed = u.Or(arg.failed, failed);
            break;
          }
          const uint32_t arg1_id =
              inst.arity >= 2 ? program.CallArg(id, 1) : 0U;
          const uint32_t arg2_id =
              inst.arity == 3 ? program.CallArg(id, 2) : 0U;
          auto* missing_arg = arg.value.is_null;
          auto* child_failed = arg.failed;
          if (inst.arity >= 2) {
            const auto& right = values[arg1_id];
            if (inst.builtin != ScalarFunctionId::kDateTrunc)
              missing_arg = u.Or(missing_arg, right.value.is_null);
            child_failed = u.Or(child_failed, right.failed);
          }
          const auto* third = inst.arity == 3 ? &values[arg2_id] : nullptr;
          if (third) {
            if (inst.builtin != ScalarFunctionId::kDateDiff)
              missing_arg = u.Or(missing_arg, third->value.is_null);
            child_failed = u.Or(child_failed, third->failed);
          }
          if (inst.arity == 2 && (inst.builtin == ScalarFunctionId::kDiv ||
                                  inst.builtin == ScalarFunctionId::kMod)) {
            Val* replay = BFalse(u);
            if (auto magic_res = try_div_mod_magic(
                    inst.builtin == ScalarFunctionId::kMod, inst.lhs, arg1_id,
                    arg.value, values[arg1_id].value, &failed, &replay)) {
              runtime_failure =
                  u.Or(runtime_failure, u.And(mask_of(id), replay));
              value = *magic_res;
              failed = u.Or(child_failed, failed);
              break;
            }
          }
          if (auto direct = EmitNumericBuiltin(
                  u, inst.builtin, arg.value,
                  inst.arity >= 2 ? &values[arg1_id].value : nullptr,
                  inst.type == ValueType::kDouble, &failed)) {
            value = *direct;
            failed = u.Or(child_failed, failed);
            break;
          }
          auto* active = call_active(missing_arg, child_failed);
          const auto source = program.code[inst.lhs].type;
          auto fixed_call = [&] {
            Val* arena = arena_val;
            auto* res = u.IfElse(
                active, "call_builtin",
                [&]() -> Val* {
                  auto* callee = u.DeclareHelper(
                      "TinylambFixedBuiltin", word_res_ty,
                      {u.i32, u.i32, u.i64, u.i64, u.i64, u.ptr},
                      write_arg_read_other_mem, {}, {5});
                  uint32_t tag = static_cast<uint32_t>(inst.builtin);
                  const uint32_t ids[] = {inst.lhs, arg1_id, arg2_id};
                  Val* words[] = {u.I64(0), u.I64(0), u.I64(0)};
                  for (unsigned i = 0; i < inst.arity; ++i) {
                    const auto& lane = values[ids[i]].value;
                    words[i] = lane.bits;
                    if (!LambScalar::SliceInput(program.code[ids[i]].type))
                      continue;
                    if (raw_literal(ids[i])) tag |= 1u << (16 + i);
                    words[i] = u.Sel(lane.is_null, u.I64(0),
                                     u.b.CreatePtrToInt(lane.bits, u.i64));
                  }
                  const auto second = inst.arity >= 2
                                          ? program.code[arg1_id].type
                                          : ValueType::kNull;
                  const auto last =
                      third ? program.code[arg2_id].type : ValueType::kNull;
                  const auto signature =
                      FixedSignature(source, second, inst.type) |
                      (static_cast<uint32_t>(last) << 24);
                  return u.b.CreateCall(
                      callee, {u.I32(tag), u.I32(signature), words[0], words[1],
                               words[2], arena});
                },
                [&] { return word_res_const(3); });
            auto* code = u.b.CreateExtractValue(res, 1);
            runtime_failure = u.Or(runtime_failure, u.Eq(code, u.I64(2)));
            failed = u.Or(child_failed, u.Eq(code, u.I64(1)));
            value = {u.b.CreateExtractValue(res, 0), u.Ne(code, u.I64(0)),
                     inst.type == ValueType::kDouble};
          };
          if (LambScalar::SliceInput(source)) {
            const unsigned flags =
                (raw_literal(inst.lhs) ? 1 : 0) |
                (inst.arity >= 2 && raw_literal(arg1_id) ? 2 : 0) |
                (source == ValueType::kBytes ? 4 : 0);
            if (LambScalar::SliceInput(inst.type)) {
              const bool text_rhs =
                  inst.arity >= 2 &&
                  LambScalar::SliceInput(program.code[arg1_id].type);
              const bool text_third =
                  third && LambScalar::SliceInput(program.code[arg2_id].type);
              const unsigned third_flags = text_third
                                               ? (raw_literal(arg2_id) ? 16 : 0)
                                               : (third ? 8 : 0);
              mark_arena_dirty(active);
              auto* res = u.IfElse(
                  active, "text_result",
                  [&]() -> Val* {
                    // kConcat/Borrow can return or store pointers derived from
                    // data/rhs/replacement, so only `arena` (arg 0) is
                    // nocapture.
                    auto* callee = u.DeclareHelper(
                        "TinylambTextResult", ptr_res_ty,
                        {u.ptr, u.i32, u.i32, u.ptr, u.ptr, u.i64, u.i64,
                         u.ptr},
                        llvm::MemoryEffects::unknown(), {3, 4, 7}, {0});
                    return u.b.CreateCall(
                        callee,
                        {arena_val, u.I32(static_cast<uint32_t>(inst.builtin)),
                         u.I32(flags | third_flags), arg.value.bits,
                         text_rhs ? values[arg1_id].value.bits : null_ptr,
                         inst.arity >= 2 && !text_rhs
                             ? values[arg1_id].value.bits
                             : u.I64(0),
                         third && !text_third ? third->value.bits : u.I64(0),
                         text_third ? third->value.bits : null_ptr});
                  },
                  [&] { return ptr_res_const(3); });
              auto* code = u.b.CreateExtractValue(res, 1);
              runtime_failure = u.Or(runtime_failure, u.Eq(code, u.I64(2)));
              failed = u.Or(child_failed, u.Eq(code, u.I64(1)));
              auto* absent = u.Ne(code, u.I64(0));
              value = {u.Sel(absent, null_ptr, u.b.CreateExtractValue(res, 0)),
                       absent};
              break;
            }
            using enum ScalarFunctionId;
            const bool byte_length =
                LambScalar::ByteLength(inst.builtin, source);
            const bool characters = inst.builtin == kLength ||
                                    inst.builtin == kCharLength ||
                                    inst.builtin == kCharacterLength;
            const bool affix =
                inst.builtin == kStartsWith || inst.builtin == kEndsWith;
            if (!byte_length && !characters && !affix &&
                inst.builtin != kAscii) {
              fixed_call();
              break;
            }
            auto* result = u.IfElse(
                active, "slice_builtin",
                [&]() -> Val* {
                  auto text = EmitSliceView(u, arg.value.bits, flags & 1);
                  if (byte_length) return text.length;
                  if (characters) return EmitCharacterCount(u, text);
                  if (affix)
                    return EmitAffixMatch(
                        u, text,
                        EmitSliceView(u, values[inst.rhs].value.bits,
                                      flags & 2),
                        inst.builtin == kEndsWith);
                  return u.IfElse(
                      u.Eq(text.length, u.I64(0)), "ascii.empty",
                      [&] { return u.I64(0); },
                      [&]() -> Val* { return u.Z64(u.Load(u.i8, text.data)); });
                },
                [&] { return u.I64(0); });
            value = {result, missing_arg, false};
            failed = child_failed;
            if (inst.builtin == kAscii && source != ValueType::kBytes)
              failed = u.Or(failed, u.Ult(u.I64(127), result));
            break;
          }
          fixed_call();
          break;
        }
        case kUnary: {
          const auto& child = values[inst.lhs];
          const ScalarInstFacts* sf =
              opt && id < opt->facts.size() ? &opt->facts[id] : nullptr;
          if (!child.value.is_double && inst.unary == UO::kMinus && sf &&
              sf->unchecked != FactStrength::kNone) {
            const bool root_nonnull =
                program.MaskOf(static_cast<uint32_t>(id)) ==
                    LambScalar::kRootMask &&
                child.value.is_null == BFalse(u);
            value = {u.b.CreateSub(u.I64(0), child.value.bits, "",
                                   /*HasNUW=*/false, root_nonnull),
                     child.value.is_null, false};
          } else {
            value =
                child.value.is_double
                    ? EmitUnaryDoubleSsa(u, inst.unary, child.value)
                    : EmitUnarySsa(u, inst.unary, child.value, true, &failed);
          }
          failed = u.Or(child.failed, failed);
          break;
        }
        case kDerivedFrame:
          values.push_back({{u.I64(0), BFalse(u)}, BFalse(u), false});
          continue;
        case kMask: {
          if (!mask_vals.empty()) {
            using MO = LambScalar::MaskOp;
            const auto& src = values[inst.lhs];
            Val* ok = u.Not(src.failed);
            Val* cond = BFalse(u);
            switch (inst.GetMaskOp()) {
              case MO::kIsTrue:
                cond = u.And(ok, u.And(u.Not(src.value.is_null),
                                       u.Ne(src.value.bits, u.I64(0))));
                break;
              case MO::kIsNotTrue:
                cond = u.And(ok, u.Or(src.value.is_null,
                                      u.Eq(src.value.bits, u.I64(0))));
                break;
              case MO::kIsNull:
                cond = u.And(ok, src.value.is_null);
                break;
              case MO::kAndRight:
                cond = u.And(ok, u.Or(src.value.is_null,
                                      u.Ne(src.value.bits, u.I64(0))));
                break;
              case MO::kOrRight:
                cond = u.And(ok, u.Or(src.value.is_null,
                                      u.Eq(src.value.bits, u.I64(0))));
                break;
              case MO::kOnOk:
                cond = ok;
                break;
              case MO::kOnError:
                cond = src.failed;
                break;
            }
            mask_vals[id] = u.And(mask_of(id), cond);
          }
          values.push_back({{u.I64(0), BFalse(u)}, BFalse(u), false});
          continue;
        }
        case kCheckBool: {
          const auto& input = values[inst.lhs];
          failed = u.Or(input.failed, EmitNonBool(u, input.value));
          // Keep the failure on this child. A skipped right operand must
          // not fail the parent's eager validation of its value bits.
          value = {u.And(input.value.bits, u.I64(1)), input.value.is_null};
          break;
        }
        case kEmptyIn:
          value = {u.I64(0), BFalse(u)};
          failed = values[inst.lhs].failed;
          break;
        case kInSet: {
          const auto& child = values[inst.lhs];
          const auto& db = derived.at(LambScalar::DerivedUseKey(
              LambScalar::DerivedKind::kInSetDesc, inst.rhs));
          Val* set = db.w0;
          Val* err_tag = db.w1;
          auto* hit = u.IfElse(
              call_active(child.value.is_null, child.failed), "probe_in",
              [&]() -> Val* {
                auto* bad =
                    u.Or(u.Ne(err_tag, u.I64(0)), u.b.CreateIsNull(set));
                auto* bad_bb = u.BB(fn, "probe_in.replay");
                auto* ok_bb = u.BB(fn, "probe_in.ok");
                auto* join_bb = u.BB(fn, "probe_in.m");
                CBr(u, bad, bad_bb, ok_bb, u.UnlikelyWeights());
                SetIP(u, bad_bb);
                Br(u, join_bb);
                SetIP(u, ok_bb);
                auto* callee =
                    u.DeclareHelper("TinylambProbeIn", u.i64, {u.ptr, u.i64},
                                    llvm::MemoryEffects::readOnly(), {0}, {0});
                auto* bits = child.value.bits;
                if (program.code[inst.lhs].type == ValueType::kVarChar)
                  bits = u.b.CreatePtrToInt(bits, u.i64);
                Val* probed = u.b.CreateCall(callee, {set, bits});
                Br(u, join_bb);
                SetIP(u, join_bb);
                return u.Phi2(u.i64, u.I64(2), bad_bb, probed, ok_bb);
              },
              [&] { return u.I64(UINT64_MAX); });
          runtime_failure = u.Or(runtime_failure, u.Eq(hit, u.I64(2)));
          value = {u.Z64(u.Eq(hit, u.I64(1))), u.Eq(hit, u.I64(UINT64_MAX))};
          failed = child.failed;
          break;
        }
        case kIsError:
          value = {u.Z64(values[inst.lhs].failed), BFalse(u), false};
          break;
        case kNullIfError: {
          const auto& input = values[inst.lhs];
          value = input.value;
          value.is_null = u.Or(value.is_null, input.failed);
          stack_numeric = input.stack_numeric;
          break;
        }
        case kIfError:
        case kSelect:
        case kCoalesce: {
          const auto& lhs = values[inst.lhs];
          const bool select = inst.kind == kSelect;
          const bool recover = inst.kind == kIfError;
          const auto& yes = select ? values[program.SelectThen(id)] : lhs;
          const auto& no =
              select ? values[program.SelectElse(id)] : values[inst.rhs];
          auto* take = u.Not(recover ? lhs.failed : lhs.value.is_null);
          if (select) take = u.And(take, u.Ne(lhs.value.bits, u.I64(0)));
          const bool floating = inst.type == ValueType::kDouble;
          auto bits = [&](const SsaLane& arm) {
            return floating && !arm.is_double
                       ? u.b.CreateBitCast(EmitLaneToF64(u, arm), u.i64)
                       : arm.bits;
          };
          value = {u.Sel(take, bits(yes.value), bits(no.value)),
                   u.Sel(take, yes.value.is_null, no.value.is_null), floating};
          stack_numeric = inst.type == ValueType::kNumeric &&
                          (yes.stack_numeric || no.stack_numeric);
          // IFERROR alone consumes a failure in its first argument.
          failed = recover
                       ? u.And(lhs.failed, no.failed)
                       : u.Or(lhs.failed, u.Sel(take, yes.failed, no.failed));
          break;
        }
        case kNullIf:
        case kBinary: {
          const auto& lhs = values[inst.lhs].value;
          const auto& rhs = values[inst.rhs].value;
          if (LambScalar::SliceInput(program.code[inst.lhs].type)) {
            auto* missing = u.Or(lhs.is_null, rhs.is_null);
            auto* child_failed =
                u.Or(values[inst.lhs].failed, values[inst.rhs].failed);
            auto* active = call_active(missing, child_failed);
            const unsigned mask = (raw_literal(inst.lhs) ? 1 : 0) |
                                  (raw_literal(inst.rhs) ? 2 : 0);
            const bool distinct = LambScalar::IsDistinct(inst.op);
            const auto compare = distinct ? BO::kEquals : inst.op;
            auto runtime_compare = [&]() -> Val* {
              auto* callee = u.DeclareHelper("TinylambCompareText", u.i64,
                                             {u.i32, u.i32, u.ptr, u.ptr},
                                             read_all_mem, {2, 3}, {2, 3});
              return u.b.CreateCall(
                  callee, {u.I32(static_cast<uint32_t>(compare)), u.I32(mask),
                           lhs.bits, rhs.bits});
            };
            using DK = LambScalar::DerivedKind;
            Val* like_length = nullptr;
            Val* like_err = nullptr;
            if (literal_like(program, inst)) {
              if (auto it = derived.find(LambScalar::DerivedUseKey(
                      DK::kLikeDesc, program.code[inst.rhs].lhs));
                  it != derived.end()) {
                like_length = it->second.w0;
                like_err = it->second.w1;
              }
            }
            // EmitStage only binds Collation::kNone, non-JSON, non-interval
            // VARCHAR slices (enforced by BindStageInputs / high_program).
            // Only LIKE/NOT LIKE still calls TinylambCompareText.
            const bool direct_slice_cmp =
                program.code[inst.lhs].type == ValueType::kBytes ||
                !LambScalar::IsLike(compare);
            auto* result = u.IfElse(
                active, "compare_text",
                [&]() -> Val* {
                  if (direct_slice_cmp) {
                    Val* cmp_lhs = lhs.bits;
                    Val* cmp_rhs = rhs.bits;
                    unsigned cmp_mask = mask;
                    auto try_hdr = [&](uint32_t operand, unsigned bit,
                                       Val*& ptr) {
                      if ((cmp_mask & bit) &&
                          program.code[operand].kind == kFrameSlot) {
                        if (auto it = derived.find(LambScalar::DerivedUseKey(
                                DK::kSliceHeader8, program.code[operand].lhs));
                            it != derived.end()) {
                          ptr = it->second.w0;
                          cmp_mask &= ~bit;
                        }
                      }
                    };
                    try_hdr(inst.lhs, 1U, cmp_lhs);
                    try_hdr(inst.rhs, 2U, cmp_rhs);
                    if (cmp_mask == 0)
                      return EmitStringSliceComparison(u, compare, cmp_lhs,
                                                       cmp_rhs);
                    return EmitBytesComparison(
                        u, compare, EmitSliceView(u, cmp_lhs, cmp_mask & 1),
                        EmitSliceView(u, cmp_rhs, cmp_mask & 2));
                  }
                  if (!like_length) return runtime_compare();
                  auto* err_bb = u.BB(fn, "like.err");
                  auto* ok_bb = u.BB(fn, "like.ok");
                  auto* join_bb = u.BB(fn, "like.m");
                  CBr(u, u.Ne(like_err, u.I64(0)), err_bb, ok_bb,
                      u.UnlikelyWeights());
                  SetIP(u, err_bb);
                  Val* err_code =
                      u.Sel(u.Eq(like_err, u.I64(LambScalar::kDerivedErrSql)),
                            u.I64(3), u.I64(2));
                  Br(u, join_bb);
                  SetIP(u, ok_bb);
                  Val* ok_val = u.IfElse(
                      u.Eq(like_length, u.I64(UINT64_MAX)), "like.runtime",
                      runtime_compare, [&]() -> Val* {
                        auto text = EmitSliceView(u, lhs.bits, mask & 1);
                        auto pattern = EmitSliceView(u, rhs.bits, mask & 2);
                        auto* hit = EmitAffixMatch(
                            u, text, {like_length, pattern.data}, false,
                            u.Eq(like_length, pattern.length));
                        return compare == BO::kNotLike ? u.Xor(hit, u.I64(1))
                                                       : hit;
                      });
                  BB* ok_end = u.b.GetInsertBlock();
                  Br(u, join_bb);
                  SetIP(u, join_bb);
                  return u.Phi2(u.i64, err_code, err_bb, ok_val, ok_end);
                },
                [&] { return u.I64(0); });
            if (direct_slice_cmp) {
              // Direct bytewise comparison is total and only returns 0 or 1.
              failed = child_failed;
            } else {
              runtime_failure = u.Or(runtime_failure, u.Eq(result, u.I64(2)));
              failed = u.Or(child_failed, u.Eq(result, u.I64(3)));
            }
            value = distinct ? EmitDistinctSsa(u, inst.op, lhs, rhs,
                                               u.Eq(result, u.I64(1)))
                             : SsaLane{u.And(result, u.I64(1)), missing};
            break;
          }
          if (inst.op == BO::kModulo) {
            Val* replay = BFalse(u);
            if (auto magic_res = try_div_mod_magic(
                    /*is_mod=*/true, inst.lhs, inst.rhs, lhs, rhs, &failed,
                    &replay)) {
              runtime_failure =
                  u.Or(runtime_failure, u.And(mask_of(id), replay));
              value = *magic_res;
              failed = u.Or(failed, u.Or(values[inst.lhs].failed,
                                         values[inst.rhs].failed));
              break;
            }
          }
          if (inst.op == BO::kAnd) {
            if (const InRangeHint* h = find_in_range_hint(opt, id)) {
              const auto& xv_i = program.code[h->value_id];
              const auto& lv_i = program.code[h->lo_id];
              const auto& hv_i = program.code[h->hi_id];
              if (LambScalar::IsLiteralLeaf(lv_i.kind) &&
                  LambScalar::IsLiteralLeaf(hv_i.kind) &&
                  (xv_i.type == ValueType::kInt64 ||
                   xv_i.type == ValueType::kDate) &&
                  !LambScalar::Predicate(xv_i) &&
                  !LambScalar::Predicate(lv_i) &&
                  !LambScalar::Predicate(hv_i) &&
                  !program.InstMayError(h->value_id)) {
                const auto& xv = values[h->value_id].value;
                const auto& lov = values[h->lo_id].value;
                const auto& hiv = values[h->hi_id].value;
                Val* ordered = u.b.CreateICmpSLE(lov.bits, hiv.bits);
                Val* span = u.Sub(hiv.bits, lov.bits);
                Val* in_rng =
                    u.And(ordered, u.InRangeU(xv.bits, lov.bits, span));
                value = SsaLane{u.Z64(in_rng), xv.is_null};
                failed = values[inst.lhs].failed;
                break;
              }
            }
            auto parse_bound = [&](uint32_t cmp_id, uint32_t* x_id,
                                   uint32_t* lit_id, bool* is_lo) -> bool {
              const auto& ci = program.code[cmp_id];
              if (ci.kind != kBinary || (ci.op != BO::kGreaterThanEquals &&
                                         ci.op != BO::kLessThanEquals))
                return false;
              const auto& cl = program.code[ci.lhs];
              const auto& cr = program.code[ci.rhs];
              if (cl.type != cr.type ||
                  (cl.type != ValueType::kInt64 &&
                   cl.type != ValueType::kDate) ||
                  LambScalar::Predicate(cl) || LambScalar::Predicate(cr))
                return false;
              if (LambScalar::IsLiteralLeaf(cr.kind)) {
                *x_id = ci.lhs;
                *lit_id = ci.rhs;
                *is_lo = ci.op == BO::kGreaterThanEquals;
                return true;
              }
              if (LambScalar::IsLiteralLeaf(cl.kind)) {
                *x_id = ci.rhs;
                *lit_id = ci.lhs;
                *is_lo = ci.op == BO::kLessThanEquals;
                return true;
              }
              return false;
            };
            uint32_t x1 = 0, l1 = 0, x2 = 0, l2 = 0;
            bool lo1 = false, lo2 = false;
            // InstMayError(x1) is intentionally shallow: for x1 == x2 both
            // comparisons share values[x1].failed (and bounds are non-throwing
            // literal leaves), so keeping values[inst.lhs].failed preserves
            // operand errors.
            if (parse_bound(inst.lhs, &x1, &l1, &lo1) &&
                parse_bound(inst.rhs, &x2, &l2, &lo2) && lo1 != lo2 &&
                !program.InstMayError(x1) &&
                (x1 == x2 || (program.code[x1].kind == kInput &&
                              program.code[x2].kind == kInput &&
                              program.code[x1].lhs == program.code[x2].lhs &&
                              program.code[x1].type == program.code[x2].type &&
                              !program.code[x1].predicate_result &&
                              !program.code[x2].predicate_result))) {
              const auto& xv = values[x1].value;
              const auto& lov = values[lo1 ? l1 : l2].value;
              const auto& hiv = values[lo1 ? l2 : l1].value;
              // (u64)(x - lo) <= (u64)(hi - lo) gated on signed lo <= hi; NULL
              // x stays NULL (NULL AND NULL == NULL in 3VL).
              Val* ordered = u.b.CreateICmpSLE(lov.bits, hiv.bits);
              Val* span = u.Sub(hiv.bits, lov.bits);
              Val* in_rng = u.And(ordered, u.InRangeU(xv.bits, lov.bits, span));
              value = SsaLane{u.Z64(in_rng), xv.is_null};
              failed = values[inst.lhs].failed;
              break;
            }
          }
          const bool floating =
              inst.type == ValueType::kDouble || lhs.is_double || rhs.is_double;
          const ScalarInstFacts* sf =
              opt && id < opt->facts.size() ? &opt->facts[id] : nullptr;
          // Emit poison-safe `nsw` (skipping *.with.overflow) only on unmasked
          // kRootMask lanes with proven non-NULL, non-overflowing operand
          // ranges (M3; stripped in Tier D).
          const bool root_nonnull = program.MaskOf(static_cast<uint32_t>(id)) ==
                                        LambScalar::kRootMask &&
                                    lhs.is_null == BFalse(u) &&
                                    rhs.is_null == BFalse(u);
          bool handled_arith = false;
          if (!floating && (inst.op == BO::kAdd || inst.op == BO::kSubtract ||
                            inst.op == BO::kMultiply)) {
            optional<Proven<IntRange>> proven;
            if (root_nonnull && values[inst.lhs].range &&
                values[inst.rhs].range) {
              if (const auto r =
                      try_range_binary(inst.op, values[inst.lhs].range->value,
                                       values[inst.rhs].range->value))
                proven = Proven<IntRange>{*r};
            }
            if (proven || (sf && sf->unchecked != FactStrength::kNone)) {
              Val* res =
                  inst.op == BO::kAdd
                      ? u.b.CreateAdd(lhs.bits, rhs.bits, "", /*HasNUW=*/false,
                                      /*HasNSW=*/root_nonnull)
                  : inst.op == BO::kSubtract
                      ? u.b.CreateSub(lhs.bits, rhs.bits, "", /*HasNUW=*/false,
                                      /*HasNSW=*/root_nonnull)
                      : u.b.CreateMul(lhs.bits, rhs.bits, "", /*HasNUW=*/false,
                                      /*HasNSW=*/root_nonnull);
              value = SsaLane{res, u.Or(lhs.is_null, rhs.is_null)};
              range = proven;
              handled_arith = true;
              if (inst.type == ValueType::kDate &&
                  ((proven && proven->value.lo >= kDateMinDays &&
                    proven->value.hi <= kDateMaxDays) ||
                   (sf && sf->date_range_check_free != FactStrength::kNone))) {
                date_in_range = true;
              }
            }
          }
          if (!handled_arith) {
            value = floating
                        ? EmitBinaryDoubleSsa(u, inst.op, lhs, rhs, &failed)
                        : EmitBinarySsa(u, inst.op, lhs, rhs, true, &failed);
          }
          if (inst.type == ValueType::kDate && !date_in_range) {
            // A day offset may fit in i64 but exceed the DATE domain.
            // Record the error before normalizing the payload below.
            auto* outside = u.Or(u.Slt(value.bits, u.I64(U64(kDateMinDays))),
                                 u.Sgt(value.bits, u.I64(U64(kDateMaxDays))));
            failed = u.Or(failed, u.And(u.Not(value.is_null), outside));
          }
          auto* right_error = values[inst.rhs].failed;
          if (LambScalar::IsLogical(inst.op)) {
            // NeedsBooleanRight: NULL on the left still evaluates the
            // right subtree. Suppress errors only on short-circuited lanes.
            auto* active = u.Or(lhs.is_null, inst.op == BO::kAnd
                                                 ? u.Ne(lhs.bits, u.I64(0))
                                                 : u.Eq(lhs.bits, u.I64(0)));
            right_error = u.And(active, right_error);
          }
          failed = u.Or(failed, u.Or(values[inst.lhs].failed, right_error));
          break;
        }
      }
      if (inst.kind == kNullIf) apply_nullif();
      // Match Value::DateFromDays for both literal
      // bindings and raw column words before comparing signed day counts.
      if (inst.type == ValueType::kDate) {
        const ScalarInstFacts* sf =
            opt && id < opt->facts.size() ? &opt->facts[id] : nullptr;
        const bool skip_clamp =
            date_in_range ||
            (sf && sf->date_clamp_redundant != FactStrength::kNone);
        if (!skip_clamp) {
          auto* lo = u.I64(U64(kDateMinDays));
          auto* hi = u.I64(U64(kDateMaxDays));
          value.bits = u.Sel(u.Slt(value.bits, lo), lo,
                             u.Sel(u.Sgt(value.bits, hi), hi, value.bits));
        }
        if (value.is_null == BFalse(u) && !range)
          range = Proven<IntRange>{{kDateMinDays, kDateMaxDays}};
      } else if (value.is_null == BFalse(u) && !range) {
        if (inst.kind == kImm && inst.type == ValueType::kInt64) {
          const int64_t v = program.imm_words[inst.lhs];
          range = Proven<IntRange>{{v, v}};
        } else if (inst.kind == kCallBuiltin &&
                   inst.builtin == ScalarFunctionId::kBitCount) {
          range = Proven<IntRange>{{0, 64}};
        }
      }
      note_uncaught(id, failed);
      values.push_back({value, failed, stack_numeric, range});
    }
    // The preheader computes facts only. A rejected row must never
    // observe an overflow in its projection.
    if (!hoist.empty()) return values;
    // Invalid non-NULL input codes invalidate the slice independently of
    // short-circuit suppression of arithmetic errors inside the predicate.
    Val* sql_failed = BFalse(u);
    if (program.outputs.empty()) {
      sql_failed = values.back().failed;
    } else {
      for (const uint32_t root : program.outputs)
        sql_failed = u.Or(sql_failed, values[root].failed);
    }
    auto* failed = u.Or(runtime_failure, sql_failed);
    auto* row_failed = invalid_code ? u.Or(failed, invalid_code) : failed;
    // Sink the error barrier out of the loop only for pure, replayable stages
    // with no fatal runtime_failure channel (S6). Callers discard all output
    // on UINT64_MAX and replay sequentially for exact first-error order.
    if (err_io && runtime_failure == BFalse(u)) {
      *err_io = u.Or(*err_io, row_failed);
      return values;
    }
    auto* valid = u.BB(fn, "valid");
    CBr(u, row_failed, overflow, valid, u.UnlikelyWeights());
    SetIP(u, valid);
    return values;
  };
  auto precompute = [&](const LambScalar& program, Val* literals,
                        const StageOptResult* opt) {
    const auto mask = program.InvariantMask();
    return !mask.empty() ? evaluate(program, {}, literals, empty_derived, {},
                                    nullptr, {}, mask, nullptr, nullptr, {}, {},
                                    nullptr, nullptr, false, false, opt)
                         : vector<Checked>{};
  };
  const auto filter_cache =
      filter ? precompute(*filter, filter_literals,
                          use_opt_facts ? &filter_opt : nullptr)
             : vector<Checked>{};
  vector<vector<Checked>> precomputed;
  for (size_t i = 0; i < programs.size(); ++i)
    precomputed.push_back(precompute(*programs[i], bindings[i].literals,
                                     use_opt_facts ? &proj_opts[i] : nullptr));
  // Only fixed-width results can release intermediates before publication.
  const bool reuse = ((filter && filter->NeedsArena()) ||
                      std::ranges::any_of(
                          programs, [](auto* p) { return p->NeedsArena(); })) &&
                     std::ranges::none_of(
                         programs, [](auto* p) { return p->BorrowsOutput(); });
  const bool sink_errors = stage_ir.CanSinkErrors();
  array<Val*, kMaxJitCols> packed_last{};
  size_t unaligned_packed_count = 0;
  size_t single_unaligned_col = 0;
  for (size_t i = 0; i < layouts.size(); ++i) {
    if (layouts[i].bits > 0) {
      packed_last[i] = u.Sub(columns[i].bytes, u.I64(1));
      if (!IsByteAlignedWidth(layouts[i].bits)) {
        single_unaligned_col = i;
        ++unaligned_packed_count;
      }
    }
  }
  auto store_null_bit = [&](Val* is_null, Val* base, Val* idx,
                            llvm::MDNode* scope, llvm::MDNode* noalias) {
    Val* wi = u.LShr(idx, u.I64(6));
    Val* bo = u.And(idx, u.I64(63));
    Val* bit = u.Shl(u.I64(1), bo);
    Val* p = u.b.CreateInBoundsGEP(u.i64, base, wi);
    Val* cur = u.IfElse(
        u.Eq(bo, u.I64(0)), "nb.z", [&]() -> Val* { return u.I64(0); },
        [&]() -> Val* {
          auto* ld = u.Load(u.i64, p);
          TagAlias(ld, scope, noalias);
          return ld;
        });
    Val* next = u.Sel(is_null, u.Or(cur, bit), u.And(cur, u.Not(bit)));
    auto* st = u.b.CreateStore(next, p);
    st->setAlignment(llvm::Align(alignof(uint64_t)));
    TagAlias(st, scope, noalias);
  };
  auto emit_loop = [&](Val* optional_rows, bool assume_nonnull,
                       const std::string& loop_tag) {
    const bool is_dense = optional_rows == nullptr;
    vector<Val*> inits;
    if (filter) inits.push_back(u.I64(0));
    if (sink_errors) inits.push_back(BFalse(u));
    auto make_body = [&](bool bounds_checked) {
      return [&, bounds_checked, is_dense, assume_nonnull](
                 Val* lane, const auto& state) -> vector<Val*> {
        Val* cursor = filter ? static_cast<Val*>(state[0]) : lane;
        Val* err_acc =
            sink_errors ? static_cast<Val*>(state[filter ? 1 : 0]) : nullptr;
        Val* physical = PhysicalRow(optional_rows, lane, in_scope_md,
                                    all_out_md, /*inbounds=*/true);
        Val* lane_dirty = BFalse(u);
        auto finish_lane = [&](Val* dirty) {
          // Rewind only when an arena-allocating helper actually ran on this
          // lane (LambStageArena owns private multi-slab storage + grant
          // release, so the rewind itself stays in TinylambFinishLane).
          if (!reuse || dirty == BFalse(u)) return;
          auto* rewind = u.BB(fn, "arena.rewind");
          auto* cont = u.BB(fn, "arena.done");
          CBr(u, dirty, rewind, cont);
          SetIP(u, rewind);
          auto* callee =
              u.DeclareHelper("TinylambFinishLane", u.void_ty, {u.ptr},
                              llvm::MemoryEffects::unknown(), {}, {0});
          u.b.CreateCall(callee, {arena_val});
          Br(u, cont);
          SetIP(u, cont);
        };
        auto record = [&] {
          u.StoreAt(u.i32, u.b.CreateTrunc(lane, u.i32), logical_rows_arg,
                    cursor, 0, /*inbounds=*/true);
        };
        vector<Checked> passing;
        auto project = [&](Val** dirty_io, Val** err_io) {
          for (size_t i = 0; i < programs.size(); ++i) {
            const auto& out = bindings[i];
            const auto& program = *programs[i];
            const auto values = evaluate(
                program, out.cols, out.literals, out.derived, out.num_lit_slots,
                physical, precomputed[i], {}, nullptr, nullptr, passing,
                links.sources.empty() ? span<const uint32_t>{}
                                      : span<const uint32_t>{links.sources[i]},
                dirty_io, err_io, is_dense, assume_nonnull,
                use_opt_facts ? &proj_opts[i] : nullptr);
            auto store = [&](size_t id, const Binding& dest) {
              auto result = values[id].value;
              if (LambScalar::SliceInput(program.code[id].type)) {
                result.bits = u.b.CreatePtrToInt(result.bits, u.i64);
              } else if (values[id].stack_numeric) {
                // Lane-local stack slots are overwritten on the next row and
                // die when RunStage returns; copy live escaping values to the
                // arena.
                auto* live = u.Not(result.is_null);
                auto* stored = u.IfElse(
                    live, "numeric_out",
                    [&]() -> Val* { return call_store_numeric(result.bits); },
                    [&] { return null_ptr; });
                auto* ok = u.BB(fn, "numeric_out.ok");
                CBr(u, u.And(live, u.b.CreateIsNull(stored)), overflow, ok,
                    u.UnlikelyWeights());
                SetIP(u, ok);
                result.bits = u.b.CreatePtrToInt(stored, u.i64);
              }
              TagAlias(u.StoreAt(u.i64, result.bits, dest.values, cursor, 0,
                                 /*inbounds=*/true),
                       dest.val_scope, dest.val_noalias);
              store_null_bit(result.is_null, dest.nulls, cursor,
                             dest.null_scope, dest.null_noalias);
            };
            if (program.outputs.empty())
              store(values.size() - 1, out);
            else
              for (size_t j = 0; j < program.outputs.size(); ++j)
                store(program.outputs[j], bindings[j]);
          }
          if (filter) record();
          return filter ? u.b.CreateAdd(cursor, u.I64(1), "", /*HasNUW=*/true,
                                        /*HasNSW=*/false)
                        : cursor;
        };
        if (!filter) {
          Val* lane_err = BFalse(u);
          (void)project(reuse ? &lane_dirty : nullptr,
                        sink_errors ? &lane_err : nullptr);
          finish_lane(lane_dirty);
          if (sink_errors) return {u.Or(err_acc, lane_err)};
          return {};
        }
        array<SsaLane, kMaxJitCols> decoded;
        Val* invalid_code = nullptr;
        // Reconstruct each physical column once, including repeated references.
        for (size_t i = 0; i < layouts.size(); ++i) {
          const auto& col = columns[i];
          const auto& layout = layouts[i];
          Val* code = layout.bits == 0
                          ? u.I64(0)
                          : EmitBitUnpackCode(
                                u, col.codes, u.Add(col.first, lane),
                                bounds_checked ? col.bytes : nullptr,
                                bounds_checked ? packed_last[i] : nullptr,
                                layout.bits, layout.msb_first, bounds_checked);
          auto* missing = u.IfElse(
              u.b.CreateIsNull(col.nulls), "nulls", [&] { return BFalse(u); },
              [&] { return u.Ne(u.LoadAt(u.i8, col.nulls, lane), I8(u, 0)); });
          if (layout.dictionary) {
            if (!invalid_code) invalid_code = BFalse(u);
            decoded[i] =
                EmitDictionaryLookup(u, col.entries, col.base, code, missing,
                                     layout.msb_first, &invalid_code);
          } else if (layout.raw_double) {
            decoded[i] = {code, missing, true};
          } else {
            decoded[i] = {u.Add(col.base, code), missing};
          }
        }
        Val* filter_err = BFalse(u);
        passing = evaluate(
            *filter, filter_cols, filter_literals, filter_derived,
            filter_num_lit_slots, physical, filter_cache, {},
            packed ? decoded.data() : nullptr, invalid_code, {}, {},
            reuse ? &lane_dirty : nullptr, sink_errors ? &filter_err : nullptr,
            is_dense, assume_nonnull, use_opt_facts ? &filter_opt : nullptr);
        auto test = passing.back().value;
        auto* keep = u.And(u.Not(test.is_null), u.Ne(test.bits, u.I64(0)));
        if (programs.empty()) {
          // Rejected lanes overwrite only the unpublished tail.
          record();
          finish_lane(lane_dirty);
          auto* next_cursor = u.b.CreateAdd(cursor, u.Z64(keep), "",
                                            /*HasNUW=*/true, /*HasNSW=*/false);
          if (sink_errors) return {next_cursor, u.Or(err_acc, filter_err)};
          return {next_cursor};
        }
        // Projection errors are only observable on passing lanes.
        if (sink_errors) keep = u.And(u.Not(filter_err), keep);
        auto* keep_bb = u.BB(fn, "keep.t");
        auto* skip_bb = u.BB(fn, "keep.f");
        auto* merge_bb = u.BB(fn, "keep.m");
        CBr(u, keep, keep_bb, skip_bb);
        SetIP(u, keep_bb);
        Val* proj_dirty = lane_dirty;
        Val* proj_err = BFalse(u);
        auto* kept_cursor = project(reuse ? &proj_dirty : nullptr,
                                    sink_errors ? &proj_err : nullptr);
        auto* keep_end = u.b.GetInsertBlock();
        Br(u, merge_bb);
        SetIP(u, skip_bb);
        Br(u, merge_bb);
        SetIP(u, merge_bb);
        auto* next_cursor =
            u.Phi2(u.i64, kept_cursor, keep_end, cursor, skip_bb);
        Val* merged_err = nullptr;
        if (sink_errors) {
          Val* taken_err =
              proj_err == BFalse(u)
                  ? BFalse(u)
                  : u.Phi2(u.i1, proj_err, keep_end, BFalse(u), skip_bb);
          merged_err = u.Or(err_acc, u.Or(filter_err, taken_err));
        }
        if (reuse) {
          Val* merged_dirty =
              proj_dirty == lane_dirty
                  ? lane_dirty
                  : u.Phi2(u.i1, proj_dirty, keep_end, lane_dirty, skip_bb);
          finish_lane(merged_dirty);
        }
        if (sink_errors) return {next_cursor, merged_err};
        return {next_cursor};
      };
    };
    vector<Val*> end;
    if (packed && unaligned_packed_count > 0) {
      // L5b BoundaryPeelAndStripMine: split [0, count) into an optional
      // byte-alignment head, a safe word-level body where every column has
      // byte_pos + BitUnpackSafeBytes(w) <= bytes (no ult clamp, no i24/i40
      // loads), and a strictly clamped tail.
      Val* safe_end = count_arg;
      for (size_t i = 0; i < layouts.size(); ++i) {
        const uint8_t w = layouts[i].bits;
        if (w == 0 || IsByteAlignedWidth(w)) continue;
        const uint64_t sb = BitUnpackSafeBytes(w);
        const auto& col = columns[i];
        Val* has_room = u.Ule(u.I64(sb), col.bytes);
        Val* slack = u.Sel(has_room, u.Sub(col.bytes, u.I64(sb)), u.I64(0));
        Val* max_bits = u.Add(u.Shl(slack, u.I64(3)), u.I64(7));
        Val* max_idx = u.b.CreateUDiv(max_bits, u.I64(w));
        Val* can_start = u.And(has_room, u.Ule(col.first, max_idx));
        Val* col_safe = u.Sel(
            can_start, u.Add(u.Sub(max_idx, col.first), u.I64(1)), u.I64(0));
        safe_end = u.Sel(u.Ult(col_safe, safe_end), col_safe, safe_end);
      }
      Val* head_end = u.I64(0);
      Val* body_end = safe_end;
      vector<Val*> cur = inits;
      if (unaligned_packed_count == 1) {
        const uint64_t step =
            8U / std::gcd(8U, unsigned{layouts[single_unaligned_col].bits});
        Val* rem = u.And(columns[single_unaligned_col].first, u.I64(step - 1U));
        Val* need =
            u.Sel(u.Eq(rem, u.I64(0)), u.I64(0), u.Sub(u.I64(step), rem));
        head_end = u.Sel(u.Ult(need, safe_end), need, safe_end);
        body_end = u.Add(head_end,
                         u.And(u.Sub(safe_end, head_end), u.I64(~(step - 1U))));
        cur = u.ForLoop(fn, u.I64(0), head_end, u.I64(1), cur, nullptr,
                        "packed.head", make_body(/*bounds_checked=*/true),
                        /*nuw_step=*/true);
      }
      cur = u.ForLoop(fn, head_end, body_end, u.I64(1), cur, nullptr,
                      "packed.body", make_body(/*bounds_checked=*/false),
                      /*nuw_step=*/true);
      end = u.ForLoop(fn, body_end, count_arg, u.I64(1), cur, nullptr,
                      "packed.tail", make_body(/*bounds_checked=*/true),
                      /*nuw_step=*/true);
    } else {
      end = u.ForLoop(fn, u.I64(0), count_arg, u.I64(1), inits, nullptr,
                      loop_tag, make_body(/*bounds_checked=*/true),
                      /*nuw_step=*/true);
    }
    Val* out_count = filter ? end[0] : count_arg;
    if (sink_errors) {
      Val* end_err = end[filter ? 1 : 0];
      auto* ok = u.BB(fn, "stage.ok");
      CBr(u, end_err, overflow, ok, u.UnlikelyWeights());
      SetIP(u, ok);
    }
    Ret(u, out_count);
  };
  constexpr size_t kMaxVersionedStageInsts = 64;
  size_t total_stage_insts = filter ? filter->code.size() : 0;
  for (const auto* p : programs) total_stage_insts += p->code.size();
  vector<Val*> unique_bitmaps;
  auto collect_bitmaps = [&](span<const InputBinding> cols) {
    for (const auto& c : cols) {
      if (c.bitmap &&
          std::ranges::find(unique_bitmaps, c.bitmap) == unique_bitmaps.end())
        unique_bitmaps.push_back(c.bitmap);
    }
  };
  if (filter) collect_bitmaps(filter_cols);
  for (const auto& b : bindings) collect_bitmaps(b.cols);
  const bool enable_hot_version = !packed && sink_errors && !any_call &&
                                  !unique_bitmaps.empty() &&
                                  total_stage_insts <= kMaxVersionedStageInsts;
  // M1 explicit fixed-width SIMD (<W x T>, W ∈ {2,4,8} divisor of 64) with
  // L10 Word64MaskSkip per 64-row block. Routes through Tier A with
  // `llvm.loop.vectorize.enable = false`, zero fast-math flags, zero
  // `!invariant.load`, trap-sanitized inactive lanes, and a single post-loop
  // error exit. Selected (`selection != nullptr`) reuses `stage_gen`.
  auto emit_simd_dense = [&] {
    using enum LambScalar::Kind;
    using DK = LambScalar::DerivedKind;
    using SF = ScalarFunctionId;
    const unsigned W = simd_width;
    Ty* v64 = llvm::FixedVectorType::get(u.i64, W);
    Ty* vf64 = llvm::FixedVectorType::get(u.b.getDoubleTy(), W);
    Ty* v1 = llvm::FixedVectorType::get(u.i1, W);
    Ty* v128 = llvm::FixedVectorType::get(u.i128, W);
    Ty* mask_int_ty = u.b.getIntNTy(W);
    auto splat64 = [&](Val* s) { return u.b.CreateVectorSplat(W, s); };
    auto splat1 = [&](Val* s) { return u.b.CreateVectorSplat(W, s); };
    auto splatf = [&](Val* s) { return u.b.CreateVectorSplat(W, s); };
    auto vi64 = [&](uint64_t c) { return splat64(u.I64(c)); };
    auto vi1 = [&](bool c) { return splat1(c ? BTrue(u) : BFalse(u)); };
    auto vf = [&](double c) {
      return splatf(llvm::ConstantFP::get(u.b.getDoubleTy(), c));
    };
    struct VecLane {
      Val* bits{};
      Val* is_null{};
      bool is_double{};
    };
    struct VecChecked {
      VecLane value;
      Val* failed{};
    };
    auto to_vf64 = [&](const VecLane& x) -> Val* {
      return x.is_double ? u.b.CreateBitCast(x.bits, vf64)
                         : u.b.CreateSIToFP(x.bits, vf64);
    };
    auto is_inf_v = [&](Val* b) -> Val* {
      return u.b.CreateICmpEQ(u.b.CreateAnd(b, vi64(0x7FFFFFFFFFFFFFFFULL)),
                              vi64(0x7FF0000000000000ULL));
    };
    auto is_fin_v = [&](Val* b) -> Val* {
      return u.b.CreateICmpNE(u.b.CreateAnd(b, vi64(0x7FF0000000000000ULL)),
                              vi64(0x7FF0000000000000ULL));
    };
    auto v_nonbool = [&](const VecLane& x) -> Val* {
      return u.b.CreateAnd(u.b.CreateNot(x.is_null),
                           u.b.CreateICmpUGT(x.bits, vi64(1)));
    };
    auto load_bm_word = [&](Val* bm, Val* word_idx) -> Val* {
      return u.IfElse(
          u.b.CreateIsNull(bm), "vbm.null", [&]() -> Val* { return u.I64(0); },
          [&]() -> Val* {
            return load_in(u.i64, bm, word_idx, /*inbounds=*/true);
          });
    };
    auto bm_slice = [&](Val* bm_word, Val* bit_off) -> Val* {
      if (!bm_word) return vi1(false);
      Val* shifted = u.LShr(bm_word, bit_off);
      return u.b.CreateBitCast(u.b.CreateTrunc(shifted, mask_int_ty), v1);
    };
    auto pack_mask = [&](Val* vkeep) -> Val* {
      return u.b.CreateZExt(u.b.CreateBitCast(vkeep, mask_int_ty), u.i64);
    };
    auto load_vec_i64 = [&](Val* base, Val* idx) -> Val* {
      Val* p = u.b.CreateInBoundsGEP(u.i64, base, idx);
      auto* ld = u.b.CreateLoad(v64, p);
      ld->setAlignment(llvm::Align(alignof(int64_t)));
      return ld;
    };
    auto store_vec_i64 = [&](Val* vec, Val* base, Val* idx) {
      Val* p = u.b.CreateInBoundsGEP(u.i64, base, idx);
      auto* st = u.b.CreateStore(vec, p);
      st->setAlignment(llvm::Align(alignof(int64_t)));
    };
    auto store_vec_null = [&](Val* vnull, Val* base, Val* idx,
                              llvm::MDNode* scope, llvm::MDNode* noalias) {
      Val* bits_w =
          u.b.CreateZExt(u.b.CreateBitCast(vnull, mask_int_ty), u.i64);
      Val* wi = u.LShr(idx, u.I64(6));
      Val* bo = u.And(idx, u.I64(63));
      Val* mask_w = u.I64((uint64_t{1} << W) - 1U);
      Val* p_lo = u.b.CreateInBoundsGEP(u.i64, base, wi);
      Val* cur_lo = u.IfElse(
          u.Eq(bo, u.I64(0)), "vn.z", [&]() -> Val* { return u.I64(0); },
          [&]() -> Val* {
            auto* ld = u.Load(u.i64, p_lo);
            TagAlias(ld, scope, noalias);
            return ld;
          });
      Val* next_lo =
          u.Or(u.And(cur_lo, u.Not(u.Shl(mask_w, bo))), u.Shl(bits_w, bo));
      auto* st_lo = u.b.CreateStore(next_lo, p_lo);
      st_lo->setAlignment(llvm::Align(alignof(uint64_t)));
      TagAlias(st_lo, scope, noalias);
      BB* hi_bb = u.BB(fn, "vn.hi");
      BB* dn_bb = u.BB(fn, "vn.dn");
      CBr(u, u.b.CreateICmpUGT(bo, u.I64(64U - W)), hi_bb, dn_bb);
      SetIP(u, hi_bb);
      Val* rem = u.Sub(u.I64(64), bo);
      Val* p_hi = u.b.CreateInBoundsGEP(u.i64, base, u.Add(wi, u.I64(1)));
      auto* st_hi = u.b.CreateStore(u.LShr(bits_w, rem), p_hi);
      st_hi->setAlignment(llvm::Align(alignof(uint64_t)));
      TagAlias(st_hi, scope, noalias);
      Br(u, dn_bb);
      SetIP(u, dn_bb);
    };
    auto store_vec_rows = [&](Val* cursor, Val* lane_base) {
      llvm::SmallVector<llvm::Constant*, 8> idx_elems;
      for (unsigned k = 0; k < W; ++k) idx_elems.push_back(u.I32(k));
      Val* ramp = llvm::ConstantVector::get(idx_elems);
      Val* base32 = u.b.CreateVectorSplat(W, u.b.CreateTrunc(lane_base, u.i32));
      Val* p = u.b.CreateInBoundsGEP(u.i32, logical_rows_arg, cursor);
      auto* st = u.b.CreateStore(u.b.CreateAdd(base32, ramp), p);
      st->setAlignment(llvm::Align(alignof(uint32_t)));
    };
    auto eval_vec =
        [&](const LambScalar& program, span<const InputBinding> cols,
            Val* literals, const DerivedMap& derived,
            const std::unordered_map<Val*, Val*>& bm_words, Val* lane_base,
            Val* bit_off, bool all_nn, Val** err_out, Val** replay_out,
            const StageOptResult* opt = nullptr) -> vector<VecChecked> {
      const size_t n = program.code.size();
      vector<VecChecked> vals;
      vals.reserve(n);
      vector<Val*> masks(program.masks.empty() ? 0 : n, nullptr);
      auto mask_of = [&](size_t id) -> Val* {
        const uint32_t m = program.MaskOf(id);
        return m == LambScalar::kRootMask ? vi1(true) : masks[m - 1];
      };
      Val* replay_v = vi1(false);
      auto try_div_mod_v = [&](bool is_mod, uint32_t rhs_id, const VecLane& lv,
                               const VecLane& rv,
                               Val** e_out) -> optional<VecLane> {
        const auto& ri = program.code[rhs_id];
        Val* en = u.b.CreateOr(lv.is_null, rv.is_null);
        Val* nn = u.b.CreateNot(en);
        if (ri.kind == kImm) {
          const int64_t d = program.imm_words[ri.lhs];
          if (d == 0) {
            *e_out = nn;
            return VecLane{vi64(0), en, false};
          }
          if (d == 1) {
            *e_out = vi1(false);
            return VecLane{is_mod ? vi64(0) : lv.bits, en, false};
          }
          if (d == -1) {
            *e_out = u.b.CreateAnd(
                nn, u.b.CreateICmpEQ(lv.bits, vi64(U64(kI64Min))));
            return VecLane{is_mod ? vi64(0) : u.b.CreateNeg(lv.bits), en,
                           false};
          }
          const SignedDivMagicI64 magic = ComputeSignedDivMagicI64(d);
          const uint64_t s =
              magic.shift_and_flags & LambScalar::kDivMagicShiftMask;
          *e_out = vi1(false);
          if (magic.shift_and_flags & LambScalar::kDivMagicPow2) {
            Val* sign = u.b.CreateAShr(lv.bits, vi64(s));
            Val* adj = u.b.CreateLShr(sign, vi64(63U - s));
            Val* q = u.b.CreateAShr(u.b.CreateAdd(lv.bits, adj), vi64(s + 1U));
            return VecLane{
                is_mod ? u.b.CreateSub(lv.bits, u.b.CreateShl(q, vi64(s + 1U)))
                       : q,
                en, false};
          }
          Val* prod = u.b.CreateMul(
              u.b.CreateSExt(lv.bits, v128),
              u.b.CreateVectorSplat(
                  W, llvm::ConstantInt::getSigned(u.i128, magic.mul)));
          Val* q = u.b.CreateTrunc(
              u.b.CreateLShr(prod, u.b.CreateVectorSplat(
                                       W, llvm::ConstantInt::get(u.i128, 64))),
              v64);
          if (magic.shift_and_flags & LambScalar::kDivMagicAdd)
            q = u.b.CreateAdd(q, lv.bits);
          if (magic.shift_and_flags & LambScalar::kDivMagicSub)
            q = u.b.CreateSub(q, lv.bits);
          if (s > 0) q = u.b.CreateAShr(q, vi64(s));
          q = u.b.CreateAdd(q, u.b.CreateLShr(q, vi64(63)));
          return VecLane{
              is_mod ? u.b.CreateSub(lv.bits, u.b.CreateMul(q, vi64(U64(d))))
                     : q,
              en, false};
        }
        if (ri.kind == kFrameSlot) {
          const auto it =
              derived.find(LambScalar::DerivedUseKey(DK::kDivMagicI64, ri.lhs));
          if (it == derived.end()) return std::nullopt;
          const auto& dm = it->second;
          Val* prod = u.b.CreateMul(u.b.CreateSExt(lv.bits, v128),
                                    u.b.CreateVectorSplat(W, dm.mul128));
          Val* q = u.b.CreateTrunc(
              u.b.CreateLShr(prod, u.b.CreateVectorSplat(
                                       W, llvm::ConstantInt::get(u.i128, 64))),
              v64);
          q = u.b.CreateSelect(splat1(dm.is_add), u.b.CreateAdd(q, lv.bits), q);
          q = u.b.CreateSelect(splat1(dm.is_sub), u.b.CreateSub(q, lv.bits), q);
          q = u.b.CreateAShr(q, splat64(dm.shift));
          q = u.b.CreateAdd(q, u.b.CreateLShr(q, vi64(63)));
          q = u.b.CreateSelect(splat1(dm.is_pos1), lv.bits, q);
          q = u.b.CreateSelect(splat1(dm.is_neg1), u.b.CreateNeg(lv.bits), q);
          Val* neg1_ovf =
              u.b.CreateAnd(splat1(dm.is_neg1),
                            u.b.CreateICmpEQ(lv.bits, vi64(U64(kI64Min))));
          *e_out =
              u.b.CreateAnd(nn, u.b.CreateOr(splat1(dm.is_zero), neg1_ovf));
          replay_v = u.b.CreateOr(
              replay_v,
              u.b.CreateAnd(mask_of(vals.size()),
                            u.b.CreateAnd(nn, splat1(dm.is_err_replay))));
          return VecLane{
              is_mod ? u.b.CreateSub(lv.bits, u.b.CreateMul(q, rv.bits)) : q,
              en, false};
        }
        return std::nullopt;
      };
      for (size_t id = 0; id < n; ++id) {
        const auto& inst = program.code[id];
        if (inst.kind == kDerivedFrame) {
          vals.push_back({{vi64(0), vi1(false), false}, vi1(false)});
          continue;
        }
        if (inst.kind == kMask) {
          if (!masks.empty()) {
            using MO = LambScalar::MaskOp;
            const auto& src = vals[inst.lhs];
            Val* ok = u.b.CreateNot(src.failed);
            Val* nz = u.b.CreateICmpNE(src.value.bits, vi64(0));
            Val* cond = vi1(false);
            switch (inst.GetMaskOp()) {
              case MO::kIsTrue:
                cond = u.b.CreateAnd(
                    ok, u.b.CreateAnd(u.b.CreateNot(src.value.is_null), nz));
                break;
              case MO::kIsNotTrue:
                cond = u.b.CreateAnd(
                    ok, u.b.CreateOr(src.value.is_null, u.b.CreateNot(nz)));
                break;
              case MO::kIsNull:
                cond = u.b.CreateAnd(ok, src.value.is_null);
                break;
              case MO::kAndRight:
                cond = u.b.CreateAnd(ok, u.b.CreateOr(src.value.is_null, nz));
                break;
              case MO::kOrRight:
                cond = u.b.CreateAnd(
                    ok, u.b.CreateOr(src.value.is_null, u.b.CreateNot(nz)));
                break;
              case MO::kOnOk:
                cond = ok;
                break;
              case MO::kOnError:
                cond = src.failed;
                break;
            }
            masks[id] = u.b.CreateAnd(mask_of(id), cond);
          }
          vals.push_back({{vi64(0), vi1(false), false}, vi1(false)});
          continue;
        }
        VecLane value{vi64(0), vi1(false), inst.type == ValueType::kDouble};
        Val* failed = vi1(false);
        bool date_in_range = false;
        const ScalarInstFacts* sf =
            opt && id < opt->facts.size() ? &opt->facts[id] : nullptr;
        switch (inst.kind) {
          case kInput: {
            const auto& col = cols[inst.lhs];
            Val* bm_w = all_nn ? nullptr : bm_words.at(col.bitmap);
            value = {load_vec_i64(col.data, lane_base), bm_slice(bm_w, bit_off),
                     inst.type == ValueType::kDouble};
            break;
          }
          case kFrameSlot:
            value = {splat64(load_in(u.i64, literals, u.I64(inst.lhs))),
                     vi1(false), inst.type == ValueType::kDouble};
            break;
          case kImm:
            value = {vi64(U64(program.imm_words[inst.lhs])), vi1(false),
                     inst.type == ValueType::kDouble};
            break;
          case kNull:
            value = {vi64(0), vi1(true), inst.type == ValueType::kDouble};
            break;
          case kCheckBool: {
            const auto& in = vals[inst.lhs];
            failed = u.b.CreateOr(in.failed, v_nonbool(in.value));
            value = {u.b.CreateAnd(in.value.bits, vi64(1)), in.value.is_null,
                     false};
            break;
          }
          case kIsError:
            value = {u.b.CreateZExt(vals[inst.lhs].failed, v64), vi1(false),
                     false};
            break;
          case kNullIfError: {
            const auto& in = vals[inst.lhs];
            value = {in.value.bits, u.b.CreateOr(in.value.is_null, in.failed),
                     in.value.is_double};
            break;
          }
          case kIfError:
          case kSelect:
          case kCoalesce: {
            const auto& lhs = vals[inst.lhs];
            const bool is_sel = inst.kind == kSelect;
            const bool is_rec = inst.kind == kIfError;
            const auto& yes = is_sel ? vals[program.SelectThen(id)] : lhs;
            const auto& no =
                is_sel ? vals[program.SelectElse(id)] : vals[inst.rhs];
            Val* take = u.b.CreateNot(is_rec ? lhs.failed : lhs.value.is_null);
            if (is_sel)
              take = u.b.CreateAnd(take,
                                   u.b.CreateICmpNE(lhs.value.bits, vi64(0)));
            const bool flt = inst.type == ValueType::kDouble;
            auto bits_of = [&](const VecLane& arm) -> Val* {
              return flt && !arm.is_double
                         ? u.b.CreateBitCast(to_vf64(arm), v64)
                         : arm.bits;
            };
            value = {
                u.b.CreateSelect(take, bits_of(yes.value), bits_of(no.value)),
                u.b.CreateSelect(take, yes.value.is_null, no.value.is_null),
                flt};
            failed = is_rec ? u.b.CreateAnd(lhs.failed, no.failed)
                            : u.b.CreateOr(lhs.failed,
                                           u.b.CreateSelect(take, yes.failed,
                                                            no.failed));
            break;
          }
          case kCast:
          case kSafeCast: {
            const auto& src = program.code[inst.lhs];
            const auto& arg = vals[inst.lhs];
            failed = arg.failed;
            if (inst.predicate_result) {
              // NaN is true. Both signs of floating zero are false.
              Val* nonzero =
                  arg.value.is_double
                      ? u.b.CreateFCmpUNE(to_vf64(arg.value), vf(0.0))
                      : u.b.CreateICmpNE(arg.value.bits, vi64(0));
              value = {u.b.CreateZExt(nonzero, v64), arg.value.is_null, false};
              break;
            }
            if (src.type == inst.type) {
              value = arg.value;
              break;
            }
            if (LambScalar::Predicate(src) && inst.type == ValueType::kInt64) {
              value = arg.value;
              break;
            }
            if (src.type == ValueType::kDate || inst.type == ValueType::kDate) {
              value = arg.value;
              if (inst.type == ValueType::kDate) {
                using namespace std::chrono;
                constexpr auto first =
                    sys_days{year{1} / January / 1}.time_since_epoch().count();
                Val* inv = u.b.CreateAnd(
                    u.b.CreateNot(arg.value.is_null),
                    u.b.CreateOr(
                        u.b.CreateICmpSLT(arg.value.bits, vi64(U64(first))),
                        u.b.CreateICmpSGT(arg.value.bits,
                                          vi64(U64(kDateMaxDays)))));
                if (inst.kind == kSafeCast)
                  value.is_null = u.b.CreateOr(arg.value.is_null, inv);
                else
                  failed = u.b.CreateOr(failed, inv);
              }
              break;
            }
            Val* num = to_vf64(arg.value);
            if (inst.type == ValueType::kDouble) {
              value = {u.b.CreateBitCast(num, v64), arg.value.is_null, true};
            } else {
              Val* zero_f = vf(0.0);
              Val* rnd = u.b.CreateCall(
                  u.Intrinsic(llvm::Intrinsic::round, {vf64}),
                  {u.b.CreateSelect(arg.value.is_null, zero_f, num)});
              Val* ok = u.b.CreateAnd(u.b.CreateFCmpOGE(rnd, vf(-0x1p63)),
                                      u.b.CreateFCmpOLT(rnd, vf(0x1p63)));
              Val* safe_r = u.b.CreateSelect(ok, rnd, zero_f);
              value = {u.b.CreateFPToSI(safe_r, v64), arg.value.is_null, false};
              if (inst.kind == kSafeCast)
                value.is_null =
                    u.b.CreateOr(arg.value.is_null, u.b.CreateNot(ok));
              else
                failed = u.b.CreateOr(failed, u.b.CreateNot(ok));
            }
            break;
          }
          case kUnary: {
            const auto& ch = vals[inst.lhs];
            const auto& c = ch.value;
            Val* nn = u.b.CreateNot(c.is_null);
            Val* e = vi1(false);
            if (inst.unary == UO::kIsNull || inst.unary == UO::kIsNotNull) {
              value = {u.b.CreateZExt(
                           inst.unary == UO::kIsNull ? c.is_null : nn, v64),
                       vi1(false), false};
            } else if (c.is_double && inst.unary == UO::kMinus) {
              value = {u.b.CreateBitCast(u.b.CreateFNeg(to_vf64(c)), v64),
                       c.is_null, true};
            } else if (inst.unary == UO::kBitwiseNot) {
              value = {u.b.CreateNot(c.bits), c.is_null, false};
            } else if (inst.unary == UO::kMinus) {
              if (sf && sf->unchecked != FactStrength::kNone) {
                const bool has_nsw =
                    all_nn &&
                    program.MaskOf(static_cast<uint32_t>(id)) ==
                        LambScalar::kRootMask &&
                    c.is_null == vi1(false);
                value = {u.b.CreateSub(vi64(0), c.bits, "", /*HasNUW=*/false,
                                       has_nsw),
                         c.is_null, false};
              } else {
                auto* fn_ovf = u.Intrinsic(Intr::ssub_with_overflow, {v64});
                auto* call = u.b.CreateCall(fn_ovf, {vi64(0), c.bits});
                e = u.b.CreateAnd(nn, u.b.CreateExtractValue(call, 1));
                value = {u.b.CreateExtractValue(call, 0), c.is_null, false};
              }
            } else {
              e = v_nonbool(c);
              Val* bt = u.b.CreateAnd(u.b.CreateICmpNE(c.bits, vi64(0)),
                                      u.b.CreateICmpULE(c.bits, vi64(1)));
              if (inst.unary == UO::kNot) {
                value = {u.b.CreateZExt(u.b.CreateNot(bt), v64), c.is_null,
                         false};
              } else {
                Val* hit = u.b.CreateAnd(nn, (inst.unary == UO::kIsTrue ||
                                              inst.unary == UO::kIsNotTrue)
                                                 ? bt
                                                 : u.b.CreateNot(bt));
                Val* out_b = (inst.unary == UO::kIsNotTrue ||
                              inst.unary == UO::kIsNotFalse)
                                 ? u.b.CreateNot(hit)
                                 : hit;
                value = {u.b.CreateZExt(out_b, v64), vi1(false), false};
              }
            }
            failed = u.b.CreateOr(ch.failed, e);
            break;
          }
          case kCallBuiltin: {
            const auto& a = vals[inst.lhs];
            const auto* b =
                inst.arity >= 2 ? &vals[program.CallArg(id, 1)] : nullptr;
            Val* child_f = b ? u.b.CreateOr(a.failed, b->failed) : a.failed;
            Val* e = vi1(false);
            if (inst.builtin == SF::kSqrt) {
              Val* x = to_vf64(a.value);
              Val* z = vf(0.0);
              Val* neg = u.b.CreateFCmpOLT(x, z);
              e = u.b.CreateAnd(u.b.CreateNot(a.value.is_null), neg);
              Val* safe_x =
                  u.b.CreateSelect(u.b.CreateOr(a.value.is_null, neg), z, x);
              Val* res =
                  u.b.CreateCall(u.Intrinsic(Intr::sqrt, {vf64}), {safe_x});
              value = {u.b.CreateBitCast(res, v64), a.value.is_null, true};
            } else if (inst.builtin == SF::kIeeeDivide) {
              Val* res = u.b.CreateFDiv(to_vf64(a.value), to_vf64(b->value));
              value = {u.b.CreateBitCast(res, v64),
                       u.b.CreateOr(a.value.is_null, b->value.is_null), true};
            } else if (inst.builtin == SF::kBitCount) {
              auto* call = u.b.CreateCall(u.Intrinsic(Intr::ctpop, {v64}),
                                          {a.value.bits});
              value = {call, a.value.is_null, false};
            } else if (inst.builtin == SF::kAbs) {
              if (a.value.is_double) {
                value = {
                    u.b.CreateAnd(a.value.bits, vi64(0x7FFFFFFFFFFFFFFFULL)),
                    a.value.is_null, true};
              } else {
                e = u.b.CreateAnd(
                    u.b.CreateNot(a.value.is_null),
                    u.b.CreateICmpEQ(a.value.bits, vi64(U64(kI64Min))));
                value = {
                    u.b.CreateSelect(u.b.CreateICmpSLT(a.value.bits, vi64(0)),
                                     u.b.CreateNeg(a.value.bits), a.value.bits),
                    a.value.is_null, false};
              }
            } else if (inst.builtin == SF::kInternalBitAnd) {
              value = {u.b.CreateAnd(a.value.bits, b->value.bits),
                       u.b.CreateOr(a.value.is_null, b->value.is_null), false};
            } else if (inst.builtin == SF::kInternalBitOr) {
              value = {u.b.CreateOr(a.value.bits, b->value.bits),
                       u.b.CreateOr(a.value.is_null, b->value.is_null), false};
            } else if (inst.builtin == SF::kInternalBitXor) {
              value = {u.b.CreateXor(a.value.bits, b->value.bits),
                       u.b.CreateOr(a.value.is_null, b->value.is_null), false};
            } else if (inst.builtin == SF::kInternalShiftLeft ||
                       inst.builtin == SF::kInternalShiftRight) {
              Val* en = u.b.CreateOr(a.value.is_null, b->value.is_null);
              e = u.b.CreateAnd(u.b.CreateNot(en),
                                u.b.CreateICmpSLT(b->value.bits, vi64(0)));
              Val* amt = u.b.CreateAnd(b->value.bits, vi64(63));
              Val* sh = inst.builtin == SF::kInternalShiftLeft
                            ? u.b.CreateShl(a.value.bits, amt)
                            : u.b.CreateLShr(a.value.bits, amt);
              value = {
                  u.b.CreateSelect(u.b.CreateICmpULT(b->value.bits, vi64(64)),
                                   sh, vi64(0)),
                  en, false};
            } else {
              const bool is_mod = inst.builtin == SF::kMod;
              const uint32_t rhs_id = program.CallArg(id, 1);
              if (auto mr =
                      try_div_mod_v(is_mod, rhs_id, a.value, b->value, &e)) {
                value = *mr;
              } else {
                Val* en = u.b.CreateOr(a.value.is_null, b->value.is_null);
                Val* bad = u.b.CreateOr(
                    u.b.CreateICmpEQ(b->value.bits, vi64(0)),
                    u.b.CreateAnd(
                        u.b.CreateICmpEQ(a.value.bits, vi64(U64(kI64Min))),
                        u.b.CreateICmpEQ(b->value.bits, vi64(~uint64_t{0}))));
                e = u.b.CreateAnd(u.b.CreateNot(en), bad);
                Val* safe_d = u.b.CreateSelect(u.b.CreateOr(en, bad), vi64(1),
                                               b->value.bits);
                value = {is_mod ? u.b.CreateSRem(a.value.bits, safe_d)
                                : u.b.CreateSDiv(a.value.bits, safe_d),
                         en, false};
              }
            }
            failed = u.b.CreateOr(child_f, e);
            break;
          }
          case kNullIf:
          case kBinary: {
            const auto& l = vals[inst.lhs].value;
            const auto& r = vals[inst.rhs].value;
            Val* en = u.b.CreateOr(l.is_null, r.is_null);
            Val* nn = u.b.CreateNot(en);
            Val* e = vi1(false);
            const bool flt =
                inst.type == ValueType::kDouble || l.is_double || r.is_double;
            if (inst.op == BO::kModulo && !flt) {
              if (auto mr = try_div_mod_v(true, inst.rhs, l, r, &e)) {
                value = *mr;
                failed = u.b.CreateOr(e, u.b.CreateOr(vals[inst.lhs].failed,
                                                      vals[inst.rhs].failed));
                break;
              }
            }
            if (inst.op == BO::kAnd && !flt) {
              if (const InRangeHint* h = find_in_range_hint(opt, id)) {
                const auto& xv_i = program.code[h->value_id];
                const auto& lv_i = program.code[h->lo_id];
                const auto& hv_i = program.code[h->hi_id];
                if (LambScalar::IsLiteralLeaf(lv_i.kind) &&
                    LambScalar::IsLiteralLeaf(hv_i.kind) &&
                    (xv_i.type == ValueType::kInt64 ||
                     xv_i.type == ValueType::kDate) &&
                    !LambScalar::Predicate(xv_i) &&
                    !LambScalar::Predicate(lv_i) &&
                    !LambScalar::Predicate(hv_i) &&
                    !program.InstMayError(h->value_id)) {
                  const auto& xv = vals[h->value_id].value;
                  const auto& lov = vals[h->lo_id].value;
                  const auto& hiv = vals[h->hi_id].value;
                  Val* ordered = u.b.CreateICmpSLE(lov.bits, hiv.bits);
                  Val* span = u.b.CreateSub(hiv.bits, lov.bits);
                  Val* in_rng = u.b.CreateAnd(
                      ordered, u.b.CreateICmpULE(
                                   u.b.CreateSub(xv.bits, lov.bits), span));
                  value = {u.b.CreateZExt(in_rng, v64), xv.is_null, false};
                  failed = vals[inst.lhs].failed;
                  break;
                }
              }
            }
            if (flt) {
              Val* lf = to_vf64(l);
              Val* rf = to_vf64(r);
              if (LambScalar::IsDistinct(inst.op)) {
                Val* both_nan = u.b.CreateAnd(u.b.CreateFCmpUNO(lf, lf),
                                              u.b.CreateFCmpUNO(rf, rf));
                Val* eq = u.b.CreateOr(u.b.CreateFCmpOEQ(lf, rf), both_nan);
                Val* same = u.b.CreateSelect(
                    en, u.b.CreateAnd(l.is_null, r.is_null), eq);
                value = {u.b.CreateZExt(inst.op == BO::kIsNotDistinctFrom
                                            ? same
                                            : u.b.CreateNot(same),
                                        v64),
                         vi1(false), false};
              } else if (IsComparison(inst.op)) {
                Val* cmp = nullptr;
                switch (inst.op) {
                  case BO::kEquals:
                    cmp = u.b.CreateFCmpOEQ(lf, rf);
                    break;
                  case BO::kNotEquals:
                    cmp = u.b.CreateFCmpUNE(lf, rf);
                    break;
                  case BO::kLessThan:
                    cmp = u.b.CreateFCmpOLT(lf, rf);
                    break;
                  case BO::kLessThanEquals:
                    cmp = u.b.CreateFCmpOLE(lf, rf);
                    break;
                  case BO::kGreaterThan:
                    cmp = u.b.CreateFCmpOGT(lf, rf);
                    break;
                  case BO::kGreaterThanEquals:
                    cmp = u.b.CreateFCmpOGE(lf, rf);
                    break;
                  default:
                    cmp = vi1(false);
                    e = vi1(true);
                    break;
                }
                value = {u.b.CreateZExt(cmp, v64), en, false};
              } else {
                Val* d = nullptr;
                Val* div0 = vi1(false);
                if (inst.op == BO::kAdd)
                  d = u.b.CreateFAdd(lf, rf);
                else if (inst.op == BO::kSubtract)
                  d = u.b.CreateFSub(lf, rf);
                else if (inst.op == BO::kMultiply)
                  d = u.b.CreateFMul(lf, rf);
                else {
                  div0 = u.b.CreateFCmpOEQ(rf, vf(0.0));
                  Val* safe_r =
                      u.b.CreateSelect(u.b.CreateOr(en, div0), vf(1.0), rf);
                  d = u.b.CreateFDiv(lf, safe_r);
                }
                Val* db = u.b.CreateBitCast(d, v64);
                Val* lfb = u.b.CreateBitCast(lf, v64);
                Val* rfb = u.b.CreateBitCast(rf, v64);
                Val* ovf = u.b.CreateAnd(
                    u.b.CreateAnd(is_fin_v(lfb), is_fin_v(rfb)), is_inf_v(db));
                e = u.b.CreateAnd(nn, u.b.CreateOr(div0, ovf));
                value = {db, en, true};
              }
            } else if (const auto pred = CmpPred(inst.op)) {
              value = {
                  u.b.CreateZExt(u.b.CreateICmp(*pred, l.bits, r.bits), v64),
                  en, false};
            } else if (LambScalar::IsDistinct(inst.op)) {
              Val* same =
                  u.b.CreateSelect(en, u.b.CreateAnd(l.is_null, r.is_null),
                                   u.b.CreateICmpEQ(l.bits, r.bits));
              value = {u.b.CreateZExt(inst.op == BO::kIsNotDistinctFrom
                                          ? same
                                          : u.b.CreateNot(same),
                                      v64),
                       vi1(false), false};
            } else if (inst.op == BO::kAnd || inst.op == BO::kOr ||
                       inst.op == BO::kXor) {
              e = u.b.CreateOr(v_nonbool(l), v_nonbool(r));
              Val* lnz = u.b.CreateICmpNE(l.bits, vi64(0));
              Val* rnz = u.b.CreateICmpNE(r.bits, vi64(0));
              if (inst.op == BO::kXor) {
                value = {u.b.CreateZExt(u.b.CreateXor(lnz, rnz), v64), en,
                         false};
              } else {
                const bool is_and = inst.op == BO::kAnd;
                Val* lt = u.b.CreateAnd(u.b.CreateNot(l.is_null), lnz);
                Val* rt = u.b.CreateAnd(u.b.CreateNot(r.is_null), rnz);
                Val* rb = is_and ? u.b.CreateAnd(lt, rt) : u.b.CreateOr(lt, rt);
                Val* rn = is_and
                              ? u.b.CreateOr(
                                    u.b.CreateAnd(l.is_null,
                                                  u.b.CreateOr(r.is_null, rnz)),
                                    u.b.CreateAnd(lt, r.is_null))
                              : u.b.CreateAnd(u.b.CreateNot(rb), en);
                value = {u.b.CreateZExt(rb, v64), rn, false};
              }
            } else if (inst.op == BO::kAdd || inst.op == BO::kSubtract ||
                       inst.op == BO::kMultiply) {
              if (sf && sf->unchecked != FactStrength::kNone) {
                const bool has_nsw =
                    all_nn &&
                    program.MaskOf(static_cast<uint32_t>(id)) ==
                        LambScalar::kRootMask &&
                    l.is_null == vi1(false) && r.is_null == vi1(false);
                Val* res = inst.op == BO::kAdd
                               ? u.b.CreateAdd(l.bits, r.bits, "",
                                               /*HasNUW=*/false, has_nsw)
                           : inst.op == BO::kSubtract
                               ? u.b.CreateSub(l.bits, r.bits, "",
                                               /*HasNUW=*/false, has_nsw)
                               : u.b.CreateMul(l.bits, r.bits, "",
                                               /*HasNUW=*/false, has_nsw);
                value = {res, en, false};
                if (inst.type == ValueType::kDate &&
                    sf->date_range_check_free != FactStrength::kNone) {
                  date_in_range = true;
                }
              } else {
                const Intr::ID oid =
                    inst.op == BO::kAdd        ? Intr::sadd_with_overflow
                    : inst.op == BO::kSubtract ? Intr::ssub_with_overflow
                                               : Intr::smul_with_overflow;
                auto* call =
                    u.b.CreateCall(u.Intrinsic(oid, {v64}), {l.bits, r.bits});
                e = u.b.CreateAnd(nn, u.b.CreateExtractValue(call, 1));
                value = {u.b.CreateExtractValue(call, 0), en, false};
              }
            } else if (inst.op == BO::kShiftLeft ||
                       inst.op == BO::kShiftRight) {
              e = u.b.CreateAnd(nn, u.b.CreateICmpSLT(r.bits, vi64(0)));
              Val* amt = u.b.CreateAnd(r.bits, vi64(63));
              Val* sh = inst.op == BO::kShiftLeft ? u.b.CreateShl(l.bits, amt)
                                                  : u.b.CreateLShr(l.bits, amt);
              value = {u.b.CreateSelect(u.b.CreateICmpULT(r.bits, vi64(64)), sh,
                                        vi64(0)),
                       en, false};
            } else {
              Val* bad = u.b.CreateOr(
                  u.b.CreateICmpEQ(r.bits, vi64(0)),
                  u.b.CreateAnd(u.b.CreateICmpEQ(l.bits, vi64(U64(kI64Min))),
                                u.b.CreateICmpEQ(r.bits, vi64(~uint64_t{0}))));
              e = u.b.CreateAnd(nn, bad);
              Val* safe_d =
                  u.b.CreateSelect(u.b.CreateOr(en, bad), vi64(1), r.bits);
              value = {inst.op == BO::kModulo ? u.b.CreateSRem(l.bits, safe_d)
                                              : u.b.CreateSDiv(l.bits, safe_d),
                       en, false};
            }
            if (inst.type == ValueType::kDate && !date_in_range) {
              Val* lo = vi64(U64(kDateMinDays));
              Val* hi = vi64(U64(kDateMaxDays));
              Val* outside = u.b.CreateOr(u.b.CreateICmpSLT(value.bits, lo),
                                          u.b.CreateICmpSGT(value.bits, hi));
              e = u.b.CreateOr(
                  e, u.b.CreateAnd(u.b.CreateNot(value.is_null), outside));
            }
            Val* r_err = vals[inst.rhs].failed;
            if (LambScalar::IsLogical(inst.op)) {
              Val* act = u.b.CreateOr(l.is_null,
                                      inst.op == BO::kAnd
                                          ? u.b.CreateICmpNE(l.bits, vi64(0))
                                          : u.b.CreateICmpEQ(l.bits, vi64(0)));
              r_err = u.b.CreateAnd(act, r_err);
            }
            failed =
                u.b.CreateOr(e, u.b.CreateOr(vals[inst.lhs].failed, r_err));
            break;
          }
          default:
            break;
        }
        if (inst.kind == kNullIf) {
          Val* hit = u.b.CreateAnd(u.b.CreateNot(value.is_null),
                                   u.b.CreateICmpNE(value.bits, vi64(0)));
          const auto& src = vals[inst.lhs].value;
          value = {src.bits, u.b.CreateOr(src.is_null, hit), src.is_double};
        }
        if (inst.type == ValueType::kDate && !date_in_range &&
            !(sf && sf->date_clamp_redundant != FactStrength::kNone)) {
          Val* lo = vi64(U64(kDateMinDays));
          Val* hi = vi64(U64(kDateMaxDays));
          value.bits = u.b.CreateSelect(
              u.b.CreateICmpSLT(value.bits, lo), lo,
              u.b.CreateSelect(u.b.CreateICmpSGT(value.bits, hi), hi,
                               value.bits));
        }
        vals.push_back({value, failed});
      }
      Val* sql_f = vi1(false);
      if (program.outputs.empty()) {
        sql_f = vals.back().failed;
      } else {
        for (const uint32_t root : program.outputs)
          sql_f = u.b.CreateOr(sql_f, vals[root].failed);
      }
      *err_out = u.b.CreateOr(*err_out, sql_f);
      *replay_out = u.b.CreateOr(*replay_out, replay_v);
      return vals;
    };
    auto project_scalar_one = [&](Val* lane, Val* cur_pos,
                                  bool assume_nn) -> Val* {
      Val* lane_err = BFalse(u);
      for (size_t i = 0; i < programs.size(); ++i) {
        const auto& out = bindings[i];
        const auto& program = *programs[i];
        const auto values = evaluate(
            program, out.cols, out.literals, out.derived, out.num_lit_slots,
            lane, precomputed[i], {}, nullptr, nullptr, {}, {}, nullptr,
            &lane_err, /*dense_inbounds=*/true, assume_nn,
            use_opt_facts ? &proj_opts[i] : nullptr);
        auto st_one = [&](size_t id, const Binding& dest) {
          auto res = values[id].value;
          TagAlias(u.StoreAt(u.i64, res.bits, dest.values, cur_pos, 0,
                             /*inbounds=*/true),
                   dest.val_scope, dest.val_noalias);
          store_null_bit(res.is_null, dest.nulls, cur_pos, dest.null_scope,
                         dest.null_noalias);
        };
        if (program.outputs.empty())
          st_one(values.size() - 1, out);
        else
          for (size_t j = 0; j < program.outputs.size(); ++j)
            st_one(program.outputs[j], bindings[j]);
      }
      if (filter)
        u.StoreAt(u.i32, u.b.CreateTrunc(lane, u.i32), logical_rows_arg,
                  cur_pos, 0, /*inbounds=*/true);
      return lane_err;
    };
    auto emit_cttz_loop = [&](Val* init_w, Val* blk_base, Val* init_cur,
                              bool emit_proj) -> std::pair<Val*, Val*> {
      BB* pre = u.b.GetInsertBlock();
      BB* hdr = u.BB(fn, "l10.h");
      BB* body = u.BB(fn, "l10.b");
      BB* done = u.BB(fn, "l10.d");
      Br(u, hdr);
      SetIP(u, hdr);
      auto* w_phi = u.b.CreatePHI(u.i64, 2, "l10.w");
      auto* cur_phi = u.b.CreatePHI(u.i64, 2, "l10.cur");
      auto* err_phi = u.b.CreatePHI(u.i1, 2, "l10.err");
      w_phi->addIncoming(init_w, pre);
      cur_phi->addIncoming(init_cur, pre);
      err_phi->addIncoming(BFalse(u), pre);
      // Guard cttz(w, is_zero_undef=true) so w == 0 never invokes cttz(0).
      CBr(u, u.Ne(w_phi, u.I64(0)), body, done);
      SetIP(u, body);
      Val* bit = u.b.CreateCall(u.Intrinsic(Intr::cttz, {u.i64}),
                                {w_phi, u.b.getTrue()});
      Val* lane = u.b.CreateAdd(blk_base, bit, "", /*HasNUW=*/true, false);
      Val* step_err = BFalse(u);
      if (emit_proj) {
        step_err = project_scalar_one(lane, cur_phi, /*assume_nn=*/false);
      } else {
        u.StoreAt(u.i32, u.b.CreateTrunc(lane, u.i32), logical_rows_arg,
                  cur_phi, 0, /*inbounds=*/true);
      }
      Val* next_w = u.And(w_phi, u.Sub(w_phi, u.I64(1)));
      Val* next_cur = u.b.CreateAdd(cur_phi, u.I64(1), "", true, false);
      Val* next_err = u.Or(err_phi, step_err);
      BB* latch = u.b.GetInsertBlock();
      w_phi->addIncoming(next_w, latch);
      cur_phi->addIncoming(next_cur, latch);
      err_phi->addIncoming(next_err, latch);
      Br(u, hdr);
      SetIP(u, done);
      return {cur_phi, err_phi};
    };

    // Main 64-row Word64MaskSkip block loop (single post-loop error exit).
    // In fused_sum_double mode, wrap <= 1024-row tiles around the 64-row
    // blocks so K5b 3-limb register windows flush once per tile via
    // ExactF64Sum::TryAddWindow3 (zero TinylambExactAddBits in the hot loop).
    if (fused_sum_double) {
      auto* exact_add_bits =
          u.DeclareHelper("TinylambExactAddBits", u.i64, {u.ptr, u.i64, u.i64},
                          llvm::MemoryEffects::unknown(), {}, {0});
      auto z_k5b = MakeZeroK5bState(u, W);
      auto reduce_k5b = [&](const std::vector<Val*>& s, size_t off) {
        return K5bWindowState{
            u.b.CreateAddReduce(s[off + 0]), u.b.CreateAddReduce(s[off + 1]),
            u.b.CreateAddReduce(s[off + 2]), u.b.CreateOrReduce(s[off + 3]),
            u.b.CreateOrReduce(s[off + 4]),  u.b.CreateOrReduce(s[off + 5]),
        };
      };
      auto merge_k5b = [&](const K5bWindowState& a, const K5bWindowState& b) {
        return K5bWindowState{
            u.b.CreateAdd(a.l0, b.l0),  u.b.CreateAdd(a.l1, b.l1),
            u.b.CreateAdd(a.l2, b.l2),  u.b.CreateOr(a.seen, b.seen),
            u.b.CreateOr(a.nnz, b.nnz), u.b.CreateOr(a.oow, b.oow)};
      };
      auto scalar_one_k5b = [&](Val* lane, const K5bWindowState& ks)
          -> std::tuple<Val*, Val*, K5bWindowState> {
        Val* fe = BFalse(u);
        Val* keep = BTrue(u);
        if (filter) {
          auto fv =
              evaluate(*filter, filter_cols, filter_literals, filter_derived,
                       filter_num_lit_slots, lane, filter_cache, {}, nullptr,
                       nullptr, {}, {}, nullptr, &fe, true, false,
                       use_opt_facts ? &filter_opt : nullptr);
          const auto& t = fv.back().value;
          keep = u.And(u.Not(t.is_null), u.Ne(t.bits, u.I64(0)));
        }
        Val* pe = BFalse(u);
        const auto& out = bindings[0];
        const auto& prog = *programs[0];
        auto ev = evaluate(prog, out.cols, out.literals, out.derived,
                           out.num_lit_slots, lane, precomputed[0], {}, nullptr,
                           nullptr, {}, {}, nullptr, &pe, true, false,
                           use_opt_facts ? &proj_opts[0] : nullptr);
        const auto& res = ev.back().value;
        Val* valid = u.And(keep, u.Not(res.is_null));
        Val* next_err = u.Or(fe, u.And(keep, pe));
        return {u.Z64(keep), next_err,
                EmitK5bWindow3Step(u, 1, res.bits, valid, fused_w0_arg, ks)};
      };
      auto fold_scalar_lane0 = [&](const K5bWindowState& kst, Val* l0, Val* l1,
                                   Val* l2, Val* s, Val* n, Val* o) {
        return K5bWindowState{
            u.b.CreateInsertElement(
                kst.l0,
                u.b.CreateAdd(u.b.CreateExtractElement(kst.l0, u.I64(0)), l0),
                u.I64(0)),
            u.b.CreateInsertElement(
                kst.l1,
                u.b.CreateAdd(u.b.CreateExtractElement(kst.l1, u.I64(0)), l1),
                u.I64(0)),
            u.b.CreateInsertElement(
                kst.l2,
                u.b.CreateAdd(u.b.CreateExtractElement(kst.l2, u.I64(0)), l2),
                u.I64(0)),
            u.b.CreateInsertElement(
                kst.seen,
                u.b.CreateOr(u.b.CreateExtractElement(kst.seen, u.I64(0)), s),
                u.I64(0)),
            u.b.CreateInsertElement(
                kst.nnz,
                u.b.CreateOr(u.b.CreateExtractElement(kst.nnz, u.I64(0)), n),
                u.I64(0)),
            u.b.CreateInsertElement(
                kst.oow,
                u.b.CreateOr(u.b.CreateExtractElement(kst.oow, u.I64(0)), o),
                u.I64(0))};
      };
      auto tile_end_res = u.ForLoop(
          fn, u.I64(0), count_arg, u.I64(ExactF64Sum::kWindowMaxRows),
          {u.I64(0)}, nullptr, "k5b.tile",
          [&](Val* tile_start, const auto& ts) -> vector<Val*> {
            Val* rem_t = u.Sub(count_arg, tile_start);
            Val* tile_len =
                u.Sel(u.Ult(rem_t, u.I64(ExactF64Sum::kWindowMaxRows)), rem_t,
                      u.I64(ExactF64Sum::kWindowMaxRows));
            Val* tile_end =
                u.b.CreateAdd(tile_start, tile_len, "", true, false);
            auto blk_res = u.ForLoop(
                fn, tile_start, tile_end, u.I64(64),
                {u.I64(0), BFalse(u), z_k5b.l0, z_k5b.l1, z_k5b.l2, z_k5b.seen,
                 z_k5b.nnz, z_k5b.oow},
                nullptr, "simd.w64",
                [&](Val* blk, const auto& st) -> vector<Val*> {
                  Val* mcnt = st[0];
                  Val* err_acc = st[1];
                  K5bWindowState kst{st[2], st[3], st[4], st[5], st[6], st[7]};
                  Val* rem = u.Sub(tile_end, blk);
                  Val* blk_len = u.Sel(u.Ult(rem, u.I64(64)), rem, u.I64(64));
                  Val* word_idx = u.LShr(blk, u.I64(6));
                  Val* is_full = u.Eq(blk_len, u.I64(64));
                  Val* vec_end = u.And(blk_len, u.I64(~uint64_t{W - 1U}));
                  std::unordered_map<Val*, Val*> bm_words;
                  for (Val* bm : unique_bitmaps) {
                    bm_words.emplace(bm, load_bm_word(bm, word_idx));
                  }
                  auto run_expr_vec =
                      [&](Val* lim,
                          bool all_nn) -> std::pair<Val*, K5bWindowState> {
                    auto pv = u.ForLoop(
                        fn, u.I64(0), lim, u.I64(W),
                        {vi1(false), vi1(false), z_k5b.l0, z_k5b.l1, z_k5b.l2,
                         z_k5b.seen, z_k5b.nnz, z_k5b.oow},
                        nullptr, all_nn ? "simd.prj" : "simd.warm",
                        [&](Val* off, const auto& ps) -> vector<Val*> {
                          Val* verr = ps[0];
                          Val* vrep = ps[1];
                          Val* lb = u.b.CreateAdd(blk, off, "", true, false);
                          auto vals = eval_vec(
                              *programs[0], bindings[0].cols,
                              bindings[0].literals, bindings[0].derived,
                              bm_words, lb, off, all_nn, &verr, &vrep,
                              use_opt_facts ? &proj_opts[0] : nullptr);
                          const auto& rv = vals.back().value;
                          Val* vvalid = u.b.CreateNot(rv.is_null);
                          auto nks = EmitK5bWindow3Step(
                              u, W, rv.bits, vvalid, fused_w0_arg,
                              {ps[2], ps[3], ps[4], ps[5], ps[6], ps[7]});
                          return {verr,   vrep,     nks.l0,  nks.l1,
                                  nks.l2, nks.seen, nks.nnz, nks.oow};
                        },
                        /*nuw_step=*/true);
                    return {u.Or(u.b.CreateOrReduce(pv[0]),
                                 u.b.CreateOrReduce(pv[1])),
                            {pv[2], pv[3], pv[4], pv[5], pv[6], pv[7]}};
                  };
                  if (!filter) {
                    auto [verr, nks] = run_expr_vec(vec_end, false);
                    auto red = reduce_k5b(
                        {nks.l0, nks.l1, nks.l2, nks.seen, nks.nnz, nks.oow},
                        0);
                    auto pt = u.ForLoop(
                        fn, vec_end, blk_len, u.I64(1),
                        {verr, red.l0, red.l1, red.l2, red.seen, red.nnz,
                         red.oow},
                        nullptr, "simd.warm.t",
                        [&](Val* off, const auto& ps) -> vector<Val*> {
                          Val* lane = u.b.CreateAdd(blk, off, "", true, false);
                          auto [_, se, sks] = scalar_one_k5b(
                              lane, {ps[1], ps[2], ps[3], ps[4], ps[5], ps[6]});
                          return {u.Or(ps[0], se), sks.l0,  sks.l1, sks.l2,
                                  sks.seen,        sks.nnz, sks.oow};
                        },
                        /*nuw_step=*/true);
                    auto mks = fold_scalar_lane0(kst, pt[1], pt[2], pt[3],
                                                 pt[4], pt[5], pt[6]);
                    return {u.b.CreateAdd(mcnt, blk_len, "", true, false),
                            u.Or(err_acc, pt[0]),
                            mks.l0,
                            mks.l1,
                            mks.l2,
                            mks.seen,
                            mks.nnz,
                            mks.oow};
                  }
                  auto f_vec = u.ForLoop(
                      fn, u.I64(0), vec_end, u.I64(W),
                      {u.I64(0), vi1(false), vi1(false)}, nullptr, "simd.flt",
                      [&](Val* off, const auto& fs) -> vector<Val*> {
                        Val* verr = fs[1];
                        Val* vrep = fs[2];
                        auto vals = eval_vec(
                            *filter, filter_cols, filter_literals,
                            filter_derived, bm_words,
                            u.b.CreateAdd(blk, off, "", true, false), off,
                            /*all_nn=*/false, &verr, &vrep,
                            use_opt_facts ? &filter_opt : nullptr);
                        const auto& t = vals.back().value;
                        Val* keep =
                            u.b.CreateAnd(u.b.CreateNot(t.is_null),
                                          u.b.CreateICmpNE(t.bits, vi64(0)));
                        return {u.Or(fs[0], u.Shl(pack_mask(keep), off)), verr,
                                vrep};
                      },
                      /*nuw_step=*/true);
                  Val* f_err = u.Or(u.b.CreateOrReduce(f_vec[1]),
                                    u.b.CreateOrReduce(f_vec[2]));
                  auto f_tail = u.ForLoop(
                      fn, vec_end, blk_len, u.I64(1), {f_vec[0], f_err},
                      nullptr, "simd.flt.t",
                      [&](Val* off, const auto& ts2) -> vector<Val*> {
                        Val* te = BFalse(u);
                        auto vals =
                            evaluate(*filter, filter_cols, filter_literals,
                                     filter_derived, filter_num_lit_slots,
                                     u.b.CreateAdd(blk, off, "", true, false),
                                     filter_cache, {}, nullptr, nullptr, {}, {},
                                     nullptr, &te, true, false,
                                     use_opt_facts ? &filter_opt : nullptr);
                        const auto& t = vals.back().value;
                        Val* keep =
                            u.And(u.Not(t.is_null), u.Ne(t.bits, u.I64(0)));
                        return {u.Or(ts2[0], u.Shl(u.Z64(keep), off)),
                                u.Or(ts2[1], te)};
                      },
                      /*nuw_step=*/true);
                  Val* pass_word = u.Sel(f_tail[1], u.I64(0), f_tail[0]);
                  BB* skip_bb = u.BB(fn, "l10.skip");
                  BB* non0_bb = u.BB(fn, "l10.non0");
                  BB* all_bb = u.BB(fn, "l10.all");
                  BB* mix_bb = u.BB(fn, "l10.mix");
                  BB* join_bb = u.BB(fn, "l10.j");
                  CBr(u, u.Eq(pass_word, u.I64(0)), skip_bb, non0_bb);
                  SetIP(u, skip_bb);
                  Br(u, join_bb);
                  SetIP(u, non0_bb);
                  CBr(u, u.And(is_full, u.Eq(pass_word, u.I64(~uint64_t{0}))),
                      all_bb, mix_bb);
                  SetIP(u, all_bb);
                  auto [all_err, all_ks] = run_expr_vec(u.I64(64), false);
                  auto all_m = merge_k5b(kst, all_ks);
                  Val* all_cnt =
                      u.b.CreateAdd(mcnt, u.I64(64), "", true, false);
                  BB* all_end = u.b.GetInsertBlock();
                  Br(u, join_bb);
                  SetIP(u, mix_bb);
                  BB* mpre = u.b.GetInsertBlock();
                  BB* mhdr = u.BB(fn, "l10.h");
                  BB* mbody = u.BB(fn, "l10.b");
                  BB* mdone = u.BB(fn, "l10.d");
                  Br(u, mhdr);
                  SetIP(u, mhdr);
                  auto* mw = u.b.CreatePHI(u.i64, 2, "l10.w");
                  auto* mc = u.b.CreatePHI(u.i64, 2, "l10.c");
                  auto* me = u.b.CreatePHI(u.i1, 2, "l10.e");
                  auto* ml0 = u.b.CreatePHI(u.i64, 2);
                  auto* ml1 = u.b.CreatePHI(u.i64, 2);
                  auto* ml2 = u.b.CreatePHI(u.i64, 2);
                  auto* ms = u.b.CreatePHI(u.i1, 2);
                  auto* mn = u.b.CreatePHI(u.i1, 2);
                  auto* mo = u.b.CreatePHI(u.i1, 2);
                  mw->addIncoming(pass_word, mpre);
                  mc->addIncoming(mcnt, mpre);
                  me->addIncoming(BFalse(u), mpre);
                  ml0->addIncoming(u.I64(0), mpre);
                  ml1->addIncoming(u.I64(0), mpre);
                  ml2->addIncoming(u.I64(0), mpre);
                  ms->addIncoming(BFalse(u), mpre);
                  mn->addIncoming(BFalse(u), mpre);
                  mo->addIncoming(BFalse(u), mpre);
                  CBr(u, u.Ne(mw, u.I64(0)), mbody, mdone);
                  SetIP(u, mbody);
                  Val* bit = u.b.CreateCall(u.Intrinsic(Intr::cttz, {u.i64}),
                                            {mw, u.b.getTrue()});
                  Val* lane = u.b.CreateAdd(blk, bit, "", true, false);
                  auto [_, pe, nsk] =
                      scalar_one_k5b(lane, {ml0, ml1, ml2, ms, mn, mo});
                  Val* next_w = u.And(mw, u.Sub(mw, u.I64(1)));
                  Val* next_c = u.b.CreateAdd(mc, u.I64(1), "", true, false);
                  Val* next_e = u.Or(me, pe);
                  BB* mlatch = u.b.GetInsertBlock();
                  mw->addIncoming(next_w, mlatch);
                  mc->addIncoming(next_c, mlatch);
                  me->addIncoming(next_e, mlatch);
                  ml0->addIncoming(nsk.l0, mlatch);
                  ml1->addIncoming(nsk.l1, mlatch);
                  ml2->addIncoming(nsk.l2, mlatch);
                  ms->addIncoming(nsk.seen, mlatch);
                  mn->addIncoming(nsk.nnz, mlatch);
                  mo->addIncoming(nsk.oow, mlatch);
                  Br(u, mhdr);
                  SetIP(u, mdone);
                  auto mix_ks =
                      fold_scalar_lane0(kst, ml0, ml1, ml2, ms, mn, mo);
                  BB* mix_end = u.b.GetInsertBlock();
                  Br(u, join_bb);
                  SetIP(u, join_bb);
                  auto mk_phi = [&](Ty* ty, Val* v0, Val* v1, Val* v2) {
                    auto* p = u.b.CreatePHI(ty, 3);
                    p->addIncoming(v0, skip_bb);
                    p->addIncoming(v1, all_end);
                    p->addIncoming(v2, mix_end);
                    return p;
                  };
                  Val* jc = mk_phi(u.i64, mcnt, all_cnt, mc);
                  Val* je = mk_phi(u.i1, BFalse(u), all_err, me);
                  Val* jl0 = mk_phi(v64, kst.l0, all_m.l0, mix_ks.l0);
                  Val* jl1 = mk_phi(v64, kst.l1, all_m.l1, mix_ks.l1);
                  Val* jl2 = mk_phi(v64, kst.l2, all_m.l2, mix_ks.l2);
                  Val* js = mk_phi(v1, kst.seen, all_m.seen, mix_ks.seen);
                  Val* jn = mk_phi(v1, kst.nnz, all_m.nnz, mix_ks.nnz);
                  Val* jo = mk_phi(v1, kst.oow, all_m.oow, mix_ks.oow);
                  return {jc,  u.Or(err_acc, u.Or(f_tail[1], je)),
                          jl0, jl1,
                          jl2, js,
                          jn,  jo};
                },
                /*nuw_step=*/false);
            // Never commit a failing tile; return UINT64_MAX for replay.
            BB* commit_bb = u.BB(fn, "k5b.chk_ok");
            CBr(u, blk_res[1], overflow, commit_bb, u.UnlikelyWeights());
            SetIP(u, commit_bb);
            auto red = reduce_k5b(blk_res, 2);
            EmitK5bWindow3Commit(
                u, fn, fused_dst_arg, fused_w0_arg, red, overflow, [&] {
                  u.ForLoop(
                      fn, tile_start, tile_end, u.I64(1), {}, nullptr,
                      "k5b.replay",
                      [&](Val* lane, const auto&) -> vector<Val*> {
                        Val* keep = BTrue(u);
                        Val* le = BFalse(u);
                        if (filter) {
                          auto fv =
                              evaluate(*filter, filter_cols, filter_literals,
                                       filter_derived, filter_num_lit_slots,
                                       lane, filter_cache, {}, nullptr, nullptr,
                                       {}, {}, nullptr, &le, true, false,
                                       use_opt_facts ? &filter_opt : nullptr);
                          const auto& t = fv.back().value;
                          keep =
                              u.And(u.Not(t.is_null), u.Ne(t.bits, u.I64(0)));
                        }
                        auto ev = evaluate(
                            *programs[0], bindings[0].cols,
                            bindings[0].literals, bindings[0].derived,
                            bindings[0].num_lit_slots, lane, precomputed[0], {},
                            nullptr, nullptr, {}, {}, nullptr, &le, true, false,
                            use_opt_facts ? &proj_opts[0] : nullptr);
                        const auto& res = ev.back().value;
                        Val* valid = u.And(keep, u.Not(res.is_null));
                        BB* add_bb = u.BB(fn, "k5b.rep.a");
                        BB* nxt_bb = u.BB(fn, "k5b.rep.n");
                        CBr(u, valid, add_bb, nxt_bb);
                        SetIP(u, add_bb);
                        Val* ok =
                            u.b.CreateCall(exact_add_bits,
                                           {fused_dst_arg, res.bits, u.I64(1)});
                        CBr(u, u.Eq(ok, u.I64(0)), overflow, nxt_bb,
                            u.UnlikelyWeights());
                        SetIP(u, nxt_bb);
                        return {};
                      },
                      /*nuw_step=*/true);
                });
            return {u.b.CreateAdd(ts[0], blk_res[0], "", true, false)};
          },
          /*nuw_step=*/false);
      Ret(u, tile_end_res[0]);
      return;
    }
    vector<Val*> inits;
    if (filter) inits.push_back(u.I64(0));
    inits.push_back(BFalse(u));
    auto end = u.ForLoop(
        fn, u.I64(0), count_arg, u.I64(64), inits, nullptr, "simd.w64",
        [&](Val* blk, const auto& st) -> vector<Val*> {
          Val* cursor = filter ? static_cast<Val*>(st[0]) : blk;
          Val* err_acc = st[filter ? 1 : 0];
          Val* rem = u.Sub(count_arg, blk);
          Val* blk_len = u.Sel(u.Ult(rem, u.I64(64)), rem, u.I64(64));
          Val* word_idx = u.LShr(blk, u.I64(6));
          Val* is_full = u.Eq(blk_len, u.I64(64));
          Val* vec_end = u.And(blk_len, u.I64(~uint64_t{W - 1U}));
          std::unordered_map<Val*, Val*> bm_words;
          Val* null_or = u.I64(0);
          for (Val* bm : unique_bitmaps) {
            Val* word = load_bm_word(bm, word_idx);
            bm_words.emplace(bm, word);
            null_or = u.Or(null_or, word);
          }
          if (filter) {
            auto f_vec = u.ForLoop(
                fn, u.I64(0), vec_end, u.I64(W),
                {u.I64(0), vi1(false), vi1(false)}, nullptr, "simd.flt",
                [&](Val* off, const auto& fs) -> vector<Val*> {
                  Val* verr = fs[1];
                  Val* vrep = fs[2];
                  auto vals = eval_vec(
                      *filter, filter_cols, filter_literals, filter_derived,
                      bm_words, u.b.CreateAdd(blk, off, "", true, false), off,
                      /*all_nn=*/false, &verr, &vrep,
                      use_opt_facts ? &filter_opt : nullptr);
                  const auto& t = vals.back().value;
                  Val* keep = u.b.CreateAnd(u.b.CreateNot(t.is_null),
                                            u.b.CreateICmpNE(t.bits, vi64(0)));
                  Val* next_w = u.Or(fs[0], u.Shl(pack_mask(keep), off));
                  return {next_w, verr, vrep};
                },
                /*nuw_step=*/true);
            Val* f_err = u.Or(u.b.CreateOrReduce(f_vec[1]),
                              u.b.CreateOrReduce(f_vec[2]));
            auto f_tail = u.ForLoop(
                fn, vec_end, blk_len, u.I64(1), {f_vec[0], f_err}, nullptr,
                "simd.flt.t",
                [&](Val* off, const auto& ts) -> vector<Val*> {
                  Val* te = BFalse(u);
                  auto vals = evaluate(*filter, filter_cols, filter_literals,
                                       filter_derived, filter_num_lit_slots,
                                       u.b.CreateAdd(blk, off, "", true, false),
                                       filter_cache, {}, nullptr, nullptr, {},
                                       {}, nullptr, &te, true, false,
                                       use_opt_facts ? &filter_opt : nullptr);
                  const auto& t = vals.back().value;
                  Val* keep = u.And(u.Not(t.is_null), u.Ne(t.bits, u.I64(0)));
                  Val* next_w = u.Or(ts[0], u.Shl(u.Z64(keep), off));
                  return {next_w, u.Or(ts[1], te)};
                },
                /*nuw_step=*/true);
            Val* pass_word = u.Sel(f_tail[1], u.I64(0), f_tail[0]);
            if (programs.empty()) {
              auto [next_cur, _] = emit_cttz_loop(pass_word, blk, cursor,
                                                  /*emit_proj=*/false);
              return {next_cur, u.Or(err_acc, f_tail[1])};
            }
            // L10 Word64MaskSkip: skip all 64 projection rows when 0, run
            // dense <W x T> SIMD when ~0ULL, else sparse cttz loop.
            BB* skip_bb = u.BB(fn, "l10.skip");
            BB* non0_bb = u.BB(fn, "l10.non0");
            BB* all_bb = u.BB(fn, "l10.all");
            BB* mix_bb = u.BB(fn, "l10.mix");
            BB* join_bb = u.BB(fn, "l10.j");
            CBr(u, u.Eq(pass_word, u.I64(0)), skip_bb, non0_bb);
            SetIP(u, skip_bb);
            Br(u, join_bb);
            SetIP(u, non0_bb);
            CBr(u, u.And(is_full, u.Eq(pass_word, u.I64(~uint64_t{0}))), all_bb,
                mix_bb);
            SetIP(u, all_bb);
            auto pv = u.ForLoop(
                fn, u.I64(0), u.I64(64), u.I64(W), {vi1(false), vi1(false)},
                nullptr, "simd.prj",
                [&](Val* off, const auto& ps) -> vector<Val*> {
                  Val* verr = ps[0];
                  Val* vrep = ps[1];
                  Val* lane_base = u.b.CreateAdd(blk, off, "", true, false);
                  Val* cur_base = u.b.CreateAdd(cursor, off, "", true, false);
                  for (size_t i = 0; i < programs.size(); ++i) {
                    const auto& out = bindings[i];
                    const auto& prog = *programs[i];
                    auto vals = eval_vec(
                        prog, out.cols, out.literals, out.derived, bm_words,
                        lane_base, off, /*all_nn=*/false, &verr, &vrep,
                        use_opt_facts ? &proj_opts[i] : nullptr);
                    auto sv = [&](size_t id, const Binding& dest) {
                      store_vec_i64(vals[id].value.bits, dest.values, cur_base);
                      store_vec_null(vals[id].value.is_null, dest.nulls,
                                     cur_base, dest.null_scope,
                                     dest.null_noalias);
                    };
                    if (prog.outputs.empty())
                      sv(vals.size() - 1, out);
                    else
                      for (size_t j = 0; j < prog.outputs.size(); ++j)
                        sv(prog.outputs[j], bindings[j]);
                  }
                  store_vec_rows(cur_base, lane_base);
                  return {verr, vrep};
                },
                /*nuw_step=*/true);
            Val* all_cur = u.b.CreateAdd(cursor, u.I64(64), "", true, false);
            Val* all_err =
                u.Or(u.b.CreateOrReduce(pv[0]), u.b.CreateOrReduce(pv[1]));
            BB* all_end = u.b.GetInsertBlock();
            Br(u, join_bb);
            SetIP(u, mix_bb);
            auto [mix_cur, mix_err] = emit_cttz_loop(pass_word, blk, cursor,
                                                     /*emit_proj=*/true);
            BB* mix_end = u.b.GetInsertBlock();
            Br(u, join_bb);
            SetIP(u, join_bb);
            auto* cur_phi = u.b.CreatePHI(u.i64, 3, "l10.ncur");
            cur_phi->addIncoming(cursor, skip_bb);
            cur_phi->addIncoming(all_cur, all_end);
            cur_phi->addIncoming(mix_cur, mix_end);
            auto* err_phi = u.b.CreatePHI(u.i1, 3, "l10.nerr");
            err_phi->addIncoming(BFalse(u), skip_bb);
            err_phi->addIncoming(all_err, all_end);
            err_phi->addIncoming(mix_err, mix_end);
            return {cur_phi, u.Or(err_acc, u.Or(f_tail[1], err_phi))};
          }
          // Projection-only dense block: hot all-nonnull <W x T> vs masked
          // <W x T> + scalar tail.
          auto run_proj_vec = [&](bool all_nn) -> Val* {
            auto pv = u.ForLoop(
                fn, u.I64(0), vec_end, u.I64(W), {vi1(false), vi1(false)},
                nullptr, all_nn ? "simd.hot" : "simd.warm",
                [&](Val* off, const auto& ps) -> vector<Val*> {
                  Val* verr = ps[0];
                  Val* vrep = ps[1];
                  Val* lane_base = u.b.CreateAdd(blk, off, "", true, false);
                  for (size_t i = 0; i < programs.size(); ++i) {
                    const auto& out = bindings[i];
                    const auto& prog = *programs[i];
                    auto vals =
                        eval_vec(prog, out.cols, out.literals, out.derived,
                                 bm_words, lane_base, off, all_nn, &verr, &vrep,
                                 use_opt_facts ? &proj_opts[i] : nullptr);
                    auto sv = [&](size_t id, const Binding& dest) {
                      store_vec_i64(vals[id].value.bits, dest.values,
                                    lane_base);
                      store_vec_null(vals[id].value.is_null, dest.nulls,
                                     lane_base, dest.null_scope,
                                     dest.null_noalias);
                    };
                    if (prog.outputs.empty())
                      sv(vals.size() - 1, out);
                    else
                      for (size_t j = 0; j < prog.outputs.size(); ++j)
                        sv(prog.outputs[j], bindings[j]);
                  }
                  return {verr, vrep};
                },
                /*nuw_step=*/true);
            Val* verr =
                u.Or(u.b.CreateOrReduce(pv[0]), u.b.CreateOrReduce(pv[1]));
            auto pt = u.ForLoop(
                fn, vec_end, blk_len, u.I64(1), {verr}, nullptr,
                all_nn ? "simd.hot.t" : "simd.warm.t",
                [&](Val* off, const auto& ts) -> vector<Val*> {
                  Val* lane = u.b.CreateAdd(blk, off, "", true, false);
                  return {u.Or(ts[0], project_scalar_one(lane, lane, all_nn))};
                },
                /*nuw_step=*/true);
            return pt[0];
          };
          BB* hot_bb = u.BB(fn, "simd.blk.hot");
          BB* warm_bb = u.BB(fn, "simd.blk.warm");
          BB* join_bb = u.BB(fn, "simd.blk.j");
          CBr(u, u.Eq(null_or, u.I64(0)), hot_bb, warm_bb, u.LikelyWeights());
          SetIP(u, hot_bb);
          Val* hot_err = run_proj_vec(true);
          BB* hot_end = u.b.GetInsertBlock();
          Br(u, join_bb);
          SetIP(u, warm_bb);
          Val* warm_err = run_proj_vec(false);
          BB* warm_end = u.b.GetInsertBlock();
          Br(u, join_bb);
          SetIP(u, join_bb);
          return {u.Or(err_acc,
                       u.Phi2(u.i1, hot_err, hot_end, warm_err, warm_end))};
        },
        /*nuw_step=*/false);
    Val* out_count = filter ? end[0] : count_arg;
    Val* end_err = end[filter ? 1 : 0];
    BB* ok = u.BB(fn, "stage.ok");
    CBr(u, end_err, overflow, ok, u.UnlikelyWeights());
    SetIP(u, ok);
    Ret(u, out_count);
  };
  if (packed) {
    emit_loop(nullptr, /*assume_nonnull=*/false, "scalar_stage");
  } else if (fused_sum_double && simd_width >= 2U) {
    emit_simd_dense();
  } else if (fused_sum_double) {
    // Tier D scalar diagnostic path: no explicit SIMD, direct TryAddBits.
    auto* exact_add_bits =
        u.DeclareHelper("TinylambExactAddBits", u.i64, {u.ptr, u.i64, u.i64},
                        llvm::MemoryEffects::unknown(), {}, {0});
    auto res = u.ForLoop(
        fn, u.I64(0), count_arg, u.I64(1), {u.I64(0)}, nullptr, "fused_d",
        [&](Val* lane, const auto& st) -> vector<Val*> {
          Val* keep = BTrue(u);
          Val* fe = BFalse(u);
          if (filter) {
            auto fv =
                evaluate(*filter, filter_cols, filter_literals, filter_derived,
                         filter_num_lit_slots, lane, filter_cache, {}, nullptr,
                         nullptr, {}, {}, nullptr, &fe, false, false);
            const auto& t = fv.back().value;
            keep = u.And(u.Not(t.is_null), u.Ne(t.bits, u.I64(0)));
          }
          BB* ferr_ok = u.BB(fn, "fd.fok");
          CBr(u, fe, overflow, ferr_ok);
          SetIP(u, ferr_ok);
          BB* k_bb = u.BB(fn, "fd.keep");
          BB* s_bb = u.BB(fn, "fd.skip");
          BB* m_bb = u.BB(fn, "fd.m");
          CBr(u, keep, k_bb, s_bb);
          SetIP(u, k_bb);
          Val* pe = BFalse(u);
          auto ev =
              evaluate(*programs[0], bindings[0].cols, bindings[0].literals,
                       bindings[0].derived, bindings[0].num_lit_slots, lane,
                       precomputed[0], {}, nullptr, nullptr, {}, {}, nullptr,
                       &pe, false, false);
          const auto& rv = ev.back().value;
          BB* pok = u.BB(fn, "fd.pok");
          CBr(u, pe, overflow, pok);
          SetIP(u, pok);
          BB* add_bb = u.BB(fn, "fd.add");
          CBr(u, u.Not(rv.is_null), add_bb, m_bb);
          SetIP(u, add_bb);
          Val* ok = u.b.CreateCall(exact_add_bits,
                                   {fused_dst_arg, rv.bits, u.I64(1)});
          CBr(u, u.Eq(ok, u.I64(0)), overflow, m_bb);
          SetIP(u, s_bb);
          Br(u, m_bb);
          SetIP(u, m_bb);
          return {u.Add(st[0], u.Z64(keep))};
        });
    Ret(u, res[0]);
  } else if (simd_width >= 2U) {
    SplitPointer(fn, selection_arg, [&](Val* optional_rows) {
      if (optional_rows != nullptr) {
        emit_loop(optional_rows, /*assume_nonnull=*/false, "stage_gen");
        return;
      }
      emit_simd_dense();
    });
  } else if (enable_hot_version) {
    // L4 budgeted 2+1 loop versioning (max 3 versions, never 2^k):
    //   1. hot:     dense && tile_all_nonnull (bitmap loads eliminated)
    //   2. warm:    dense (nullable, inbounds GEPs)
    //   3. general: selection != nullptr (full fallback)
    SplitPointer(fn, selection_arg, [&](Val* optional_rows) {
      if (optional_rows != nullptr) {
        emit_loop(optional_rows, /*assume_nonnull=*/false, "stage_gen");
        return;
      }
      Val* any_null = BFalse(u);
      Val* full_words = u.LShr(count_arg, u.I64(6));
      Val* rem = u.And(count_arg, u.I64(63));
      Val* has_tail = u.Ne(rem, u.I64(0));
      Val* tail_mask = u.Sub(u.Shl(u.I64(1), rem), u.I64(1));
      for (Val* bm : unique_bitmaps) {
        Val* bm_has_null = u.IfElse(
            u.b.CreateIsNull(bm), "bm.null",
            [&]() -> Val* { return BFalse(u); },
            [&]() -> Val* {
              auto res = u.ForLoop(
                  fn, u.I64(0), full_words, u.I64(1), {u.I64(0)}, nullptr,
                  "bm.scan",
                  [&](Val* w, const auto& st) -> vector<Val*> {
                    return {u.Or(st[0], load_in(u.i64, bm, w,
                                                /*inbounds=*/true))};
                  },
                  /*nuw_step=*/true);
              Val* tail_bits = u.IfElse(
                  has_tail, "bm.tail",
                  [&]() -> Val* {
                    return u.And(
                        load_in(u.i64, bm, full_words, /*inbounds=*/true),
                        tail_mask);
                  },
                  [&]() -> Val* { return u.I64(0); });
              return u.Ne(u.Or(res[0], tail_bits), u.I64(0));
            });
        any_null = u.Or(any_null, bm_has_null);
      }
      const Guard<bool> all_nonnull_guard{true};
      auto* hot_bb = u.BB(fn, "stage.hot");
      auto* warm_bb = u.BB(fn, "stage.warm");
      CBr(u, any_null, warm_bb, hot_bb, u.UnlikelyWeights());
      SetIP(u, hot_bb);
      emit_loop(nullptr, all_nonnull_guard.value, "stage_hot");
      SetIP(u, warm_bb);
      emit_loop(nullptr, /*assume_nonnull=*/false, "stage_warm");
    });
  } else {
    SplitPointer(fn, selection_arg, [&](Val* optional_rows) {
      emit_loop(optional_rows, /*assume_nonnull=*/false, "scalar_stage");
    });
  }
  SetIP(u, overflow);
  Ret(u, u.I64(UINT64_MAX));
  if (simd_width >= 2U && !packed) jit_detail::DisableFnLoopVectorization(*fn);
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
  if (LambScalar::IsDistinct(op)) {
    // EvalDistinctBinary groups all NaNs together, regardless of payload.
    // Ordered equality handles signed zeros and equal infinities.
    auto* both_nan =
        u.And(u.b.CreateFCmpUNO(lf, lf), u.b.CreateFCmpUNO(rf, rf));
    return EmitDistinctSsa(u, op, l, r,
                           u.Or(u.b.CreateFCmpOEQ(lf, rf), both_nan));
  }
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
SsaLane EmitExtractDatePartSsa(IrUnit& u, ScalarFunctionId part,
                               const SsaLane& c, Val** err) {
  Val* nn = u.Not(c.is_null);
  Val* oob = u.Or(u.Slt(c.bits, u.I64(U64(kDateMinDays))),
                  u.Sgt(c.bits, u.I64(U64(kDateMaxDays))));
  *err = u.And(nn, oob);
  Val* safe = u.Sel(u.Or(c.is_null, oob), u.I64(0), c.bits);
  using enum ScalarFunctionId;
  // DATE has midnight clock fields. Keep the input NULL and failure masks.
  if (part == kExtractHour || part == kExtractMinute ||
      part == kExtractSecond || part == kExtractMillisecond ||
      part == kExtractMicrosecond || part == kExtractNanosecond)
    return {u.I64(0), c.is_null, false};

  // The epoch was Thursday. Shift by whole weeks before unsigned division
  // so that dates before the epoch also have a non-negative remainder.
  auto weekday = [&](uint64_t epoch) {
    constexpr uint64_t shift = ((-kDateMinDays + 6) / 7) * 7;
    return u.b.CreateURem(u.Add(safe, u.I64(shift + epoch)), u.I64(7));
  };
  if (part == kExtractDayofweek || part == kExtractWeekday)
    return {u.Add(weekday(part == kExtractDayofweek ? 4 : 3), u.I64(1)),
            c.is_null, false};

  // Use the Thursday of this ISO week to select both its calendar year
  // and its ordinal among the Thursdays of that year.
  const bool iso = part == kExtractIsoyear || part == kExtractIsoweek;
  Val* days = iso ? u.Sub(u.Add(safe, u.I64(3)), weekday(3)) : safe;
  Val* z = u.Add(days, u.I64(719468));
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
  if (part == kExtractMonth) return {m, c.is_null, false};
  if (part == kExtractDay) return {d, c.is_null, false};
  if (part == kExtractQuarter)
    return {u.b.CreateUDiv(u.Add(m, u.I64(2)), u.I64(3)), c.is_null, false};
  auto* jan_feb = u.Ule(m, u.I64(2));
  auto* year = u.Add(y, u.Z64(jan_feb));
  if (part == kExtractYear || part == kExtractIsoyear)
    return {year, c.is_null, false};

  // doy starts at zero on March 1. January starts at index 306 and
  // March starts 59 or 60 days into the calendar year.
  auto divisible = [&](uint64_t n) {
    return u.Eq(u.b.CreateSRem(year, u.I64(n)), u.I64(0));
  };
  auto* leap = u.And(divisible(4), u.Or(u.Not(divisible(100)), divisible(400)));
  auto* ordinal = u.Sel(jan_feb, u.Sub(doy, u.I64(306)),
                        u.Add(doy, u.Add(u.I64(59), u.Z64(leap))));
  if (part == kExtractDayofyear)
    return {u.Add(ordinal, u.I64(1)), c.is_null, false};
  if (part == kExtractIsoweek)
    return {u.Add(u.b.CreateUDiv(ordinal, u.I64(7)), u.I64(1)), c.is_null,
            false};
  // WEEK counts Sundays, including today. Days before the first use week 0.
  return {u.b.CreateUDiv(u.Sub(u.Add(ordinal, u.I64(7)), weekday(4)), u.I64(7)),
          c.is_null, false};
}
// Validation proves all edges point forward and merged stacks agree in depth.
// Only pending branches retain LLVM values. A popped result may be discarded
// by LLVM, but any error it produced is still rooted in the row error mask.
optional<pair<SsaLane, Val*>> CodegenBuilder::EmitScalar(
    const ValidatedProgram& spec, span<const SsaLane> cols, bool checked,
    span<Val* const> pool) {
  using enum Op;
  const span<Val* const> bp = spec.use_const_pool ? pool : span<Val* const>{};
  Val *row_err = BFalse(u), *z = u.I64(0);
  const SsaLane kNull{z, BTrue(u)};
  struct State {
    Val* active;
    vector<SsaLane> stack;
  };
  const size_t n = spec.instructions.size();
  vector<optional<State>> pending(n + 1);
  pending[0] = State{BTrue(u), {}};
  auto send = [&](size_t target, Val* guard, vector<SsaLane> values) {
    auto& dst = pending[target];
    if (!dst) {
      dst = State{guard, std::move(values)};
      return;
    }
    for (size_t i = 0; i < values.size(); ++i) {
      auto& prev = dst->stack[i];
      const SsaLane a = values[i], b = prev;
      if (a.bits == b.bits && a.is_null == b.is_null &&
          a.is_double == b.is_double)
        continue;
      const bool dbl = a.is_double || b.is_double;
      auto bits = [&](const SsaLane& v) {
        return dbl && !v.is_double && v.is_null != BTrue(u)
                   ? u.b.CreateBitCast(
                         u.b.CreateSIToFP(v.bits, u.b.getDoubleTy()), u.i64)
                   : v.bits;
      };
      prev = {u.Sel(guard, bits(a), bits(b)),
              u.Sel(guard, a.is_null, b.is_null), dbl};
    }
    dst->active = u.Or(guard, dst->active);
  };
  for (size_t pc = 0; pc < n; ++pc) {
    if (!pending[pc]) continue;
    auto [act, stack] = std::move(*pending[pc]);
    const auto& in = spec.instructions[pc];
    const auto op = in.opcode;
    if (op == kJump) {
      send(pc + in.jump_target, act, std::move(stack));
      continue;
    }
    if (op == kJumpIfTrue || op == kJumpIfFalse || op == kJumpIfNotNull) {
      auto taken = stack;
      const SsaLane a = stack.back();
      Val* take = u.Not(a.is_null);
      if (op != kJumpIfNotNull) {
        if (in.operand != 0)
          row_err = u.Or(row_err, u.And(act, EmitNonBool(u, a)));
        take =
            u.And(take, op == kJumpIfTrue ? u.Ne(a.bits, z) : u.Eq(a.bits, z));
        taken.back() = {u.I64(op == kJumpIfTrue ? 1 : 0), BFalse(u)};
      }
      Val* guard = u.And(act, take);
      send(pc + in.jump_target, guard, std::move(taken));
      send(pc + 1, u.And(act, u.Not(guard)), std::move(stack));
      continue;
    }
    if (op == kPop || op == kDup) {
      ApplyStackMove(op, in.operand, stack);
      send(pc + 1, act, std::move(stack));
      continue;
    }
    SsaLane b = kNull;
    if (op == kBinaryInt64 || op == kBinaryDouble || op == kBinaryDate ||
        op == kBinaryVarchar) {
      b = stack.back();
      stack.pop_back();
    } else if (op == kLoadColumn || op == kLoadConstant) {
      stack.push_back(kNull);
    }
    const SsaLane a = stack.back();
    auto& dst = stack.back();
    Val* err = BFalse(u);
    if (op == kBinaryVarchar) {
      // The lookup column carries the source bitmap. A Select on either
      // operand can choose SQL NULL (LowProgramSsa.dictionaryValidity).
      dst = cols[spec.inst_dense_col[pc]];
      dst.is_null = u.Or(dst.is_null, u.Or(a.is_null, b.is_null));
    } else if (op == kLoadColumn) {
      const auto slot = spec.inst_dense_col[pc];
      // A dictionary reference has no numeric payload. Track whether this
      // arm selected the reference until the comparison consumes it.
      dst = slot < cols.size() ? cols[slot] : SsaLane{z, BFalse(u)};
    } else if (op == kLoadConstant) {
      const Value& c = spec.constants[in.operand];
      if (!c.IsNull() && c.type == ValueType::kVarChar) {
        dst = {z, BFalse(u)};
      } else if (!c.IsNull()) {
        const bool dbl = c.type == ValueType::kDouble;
        const auto raw =
            dbl ? U64(std::bit_cast<int64_t>(c.value.double_value))
                : U64(c.type == ValueType::kDate ? c.DateDays()
                                                 : c.value.int_value);
        dst = {bp.empty() ? u.I64(raw) : bp[spec.inst_const_slot[pc]],
               BFalse(u), dbl};
      }
    } else if (op == kExtractDatePart) {
      // Bytecode validation accepts only these three historical ordinals.
      constexpr ScalarFunctionId fields[] = {ScalarFunctionId::kExtractYear,
                                             ScalarFunctionId::kExtractMonth,
                                             ScalarFunctionId::kExtractDay};
      dst = EmitExtractDatePartSsa(u, fields[in.operand], a, &err);
    } else if (op == kCast) {
      dst = {u.b.CreateBitCast(EmitLaneToF64(u, a), u.i64), a.is_null, true};
    } else if (op == kAbs) {
      Val* mask = u.b.CreateAShr(a.bits, 63);
      if (checked)
        err = u.And(u.Not(a.is_null), u.Eq(a.bits, u.I64(U64(kI64Min))));
      dst = {u.Xor(u.Add(a.bits, mask), mask), a.is_null, a.is_double};
    } else if (op == kUnaryInt64) {
      dst = EmitUnarySsa(u, in.unary, a, checked, &err);
    } else if (op == kUnaryDouble) {
      dst = EmitUnaryDoubleSsa(u, in.unary, a);
    } else if (op == kBinaryInt64 || op == kBinaryDate) {
      dst = EmitBinarySsa(u, in.binary, a, b, checked, &err);
    } else if (op == kBinaryDouble) {
      dst = EmitBinaryDoubleSsa(u, in.binary, a, b, &err);
    } else if (op == kInt64InRange || op == kDivInt64Const ||
               op == kModInt64Const) {
      dst = a;
      dst.bits = op == kInt64InRange
                     ? EmitBranchlessInRange(u, spec, pc, bp, a.bits)
                     : EmitBranchlessConstDivMod(u, spec, pc, bp, a.bits);
    } else {
      return std::nullopt;
    }
    if (err != BFalse(u)) row_err = u.Or(row_err, u.And(act, err));
    send(pc + 1, act, std::move(stack));
  }
  return pair<SsaLane, Val*>{pending[n]->stack.back(), row_err};
}
// Emits an `internal noinline` inner loop with direct `NoAlias` output pointers
// plus an external wrapper accepting a `CompiledColDesc` array.
// Match Value::Truthy, including both signed zeros, NaN and day zero.
Val* EmitFilterKeep(IrUnit& u, const SsaLane& lane, ValueType type) {
  Val* present = u.Not(lane.is_null);
  if (type == ValueType::kDate) {
    return present;
  }
  Val* bits = lane.bits;
  if (type == ValueType::kDouble) {
    bits = u.And(bits, u.I64(0x7fffffffffffffffULL));
  }
  return u.And(present, u.Ne(bits, u.I64(0)));
}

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
    auto er = CodegenBuilder(u).EmitScalar(spec, cols, checked, pre);
    if (!er) {
      ok = false;
      return vector<Val*>(inits.size(), BFalse(u));
    }
    const SsaLane& fl = er->first;
    Val* ne = u.Or(acc[0], u.Or(row_err, er->second));
    if (filter_only) {
      Val* keep = EmitFilterKeep(u, fl, spec.result_type);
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
  const auto bit = static_cast<uint8_t>(1U << idx);
  if (unavailable_.load(kRelaxed) & bit) return nullptr;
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
    if (unavailable_.load(kRelaxed) & bit) return nullptr;
    auto reject = [&]() -> void* {
      unavailable_.fetch_or(bit, kRelaxed);
      return nullptr;
    };
    InitializeLlvm();
    const auto t0 = Clock::now();
    IrUnit u("tinylamb_branchless_bytecode");
    if (!EmitBranchlessKernelPair(u, spec, nullable_cols, eff, filter_only,
                                  kSyms[idx])) {
      return reject();
    }
    auto handle = u.Compile("tinylamb_branchless_bc", tier);
    fn = handle ? handle->LookupRaw(kSyms[idx]) : nullptr;
    if (fn == nullptr) {
      return reject();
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
      bound_consts_(std::move(bound_consts)) {
#ifdef TINYLAMB_HAS_LLVM
  if (impl_ && impl_->unavailable_.load(kRelaxed))
    impl_->unavailable_.store(0, kRelaxed);
#endif
}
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
  return Impl::Bind(ValidateBytecode(program, schema, column_encodings, false));
}
OptB JitBranchlessProgram::CompileForChunk(const BytecodeProgram& program,
                                           const Schema& schema) {
  return Impl::Bind(ValidateBytecode(program, schema, {}, true));
}
OptB JitBranchlessProgram::Impl::Bind(optional<ValidatedProgram> validated) {
  if (!validated) return std::nullopt;
  // Capture the tier at bind time so lazy EnsureVariant compiles stay on the
  // same tier and spec.cache_key matches AddEntryBytes().
  const auto tier =
      jit_detail::ResolveJitCompileTier(jit_detail::JitCompileTier::kTierB);
  validated->cache_key.append(";t=");
  validated->cache_key.append(Str(tier));
  // Equivalent expressions share code, but not source slots or pool values.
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
        p->tier = tier;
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
using ColDesc = JitBranchlessProgram::Impl::CompiledColDesc;
// Lean: VectorMemory (ForwardCopy.DisjointDistance).
bool AnyInputHasNulls(span<const ColIn> cols) noexcept {
  return std::ranges::any_of(cols, &ColIn::has_nulls);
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
  if (!ValidateRuntimeColumns(impl->spec.column_encodings, cols)) {
    return nullptr;
  }
  if (!outs.empty() && !OutputsDisjoint(cols, count, outs)) {
    if (impl->tier == jit_detail::JitCompileTier::kTierD &&
        std::ranges::all_of(
            outs, [](const ByteSpan& s) { return s.first != nullptr; })) {
      jit_detail::RecordOverlapViolation();
    }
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
  if (impl_ == nullptr) return false;
  size_t val_bytes = 0;
  if (!CheckedMulBytes(count, sizeof(int64_t), &val_bytes)) {
    if (impl_->tier == jit_detail::JitCompileTier::kTierD) {
      jit_detail::RecordOverlapViolation();
    }
    return false;
  }
  const auto& spec = impl_->spec;
  const array<ByteSpan, 2> outs{{{out_values, val_bytes}, {out_nulls, count}}};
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
struct JitProbe::Module {
#ifdef TINYLAMB_HAS_LLVM
  shared_ptr<const jit_detail::CompiledModuleHandle> code;
#endif
  Fn fn{};
  BatchFn batch{};
  LinkFn link{};
  jit_detail::JitCompileTier tier{jit_detail::JitCompileTier::kTierB};
};

#ifdef TINYLAMB_HAS_LLVM
namespace {
void EmitLink(IrUnit& u, LFn* lookup) {
  // heads/keys/entries are disjoint arrays (heads and keys are read-modify-
  // written; entries is write-only); key points to a caller stack local.
  auto* fn = u.CreateFn(
      u.i64, {u.ptr, u.i64, u.ptr, u.ptr, u.i64, u.i64, u.i64, u.ptr, u.i64},
      "tinylamb_link", LFn::ExternalLinkage, {0, 2, 3}, {7}, {3}, {0, 2, 3, 7});
  fn->addFnAttr(llvm::Attribute::NoUnwind);
  fn->addFnAttr(llvm::Attribute::WillReturn);
  jit_detail::SetFunctionMemoryEffects(
      fn, llvm::MemoryEffects::argMemOnly(llvm::ModRefInfo::ModRef));
  auto it = fn->arg_begin();
  Val *heads = it++, *mask = it++, *keys = it++, *entries = it++, *entry = it++,
      *row = it++, *hash = it++, *key = it++, *limit = it++;
  u.Entry(fn);
  auto* nil = llvm::Constant::getNullValue(u.ptr);
  auto* pos = u.b.CreateCall(
      lookup, {heads, mask, hash, keys, key, nil, nil, u.I64(0), limit});
  auto* full = u.BB(fn, "partition_overflow");
  auto* write = u.BB(fn, "link");
  CBr(u, u.Eq(pos, u.I64(UINT64_MAX)), full, write, u.UnlikelyWeights());
  SetIP(u, full);
  Ret(u, u.I64(static_cast<uint64_t>(LowProbe::InsertResult::kOverflow)));
  SetIP(u, write);
  auto* prev = u.LoadAt(u.i64, heads, pos);
  auto* base = u.Mul(entry, u.I64(2));
  u.StoreAt(u.i64, u.Load(u.i64, key), keys, pos);
  u.StoreAt(u.i64, row, entries, base);
  u.StoreAt(u.i64, prev, entries, u.Add(base, u.I64(1)));
  u.StoreAt(u.i64, entry, heads, pos);
  Ret(u, u.Z64(u.Eq(prev, u.I64(UINT64_MAX))));
}
void EmitProbeBatch(IrUnit& u, LFn* lookup) {
  // Match the scalar probe threshold (4096 buckets * 16B = 64 KiB, above L1)
  // and keep a power-of-two ring of 8 in-flight (heads, keys) prefetches so
  // each key is loaded and hashed once with no inter-group bubble (L7).
  constexpr uint64_t kPrefetchDistance = 8;
  constexpr uint64_t kPrefetchMinMask = 4095;
  static_assert((kPrefetchDistance & (kPrefetchDistance - 1)) == 0);
  // Inputs may alias each other (readonly only); out is disjoint and
  // write-only. llvm.prefetch is inaccessiblemem_or_argmemonly.
  auto* fn = u.CreateFn(
      u.void_ty,
      {u.ptr, u.i64, u.ptr, u.ptr, u.ptr, u.i64, u.i64, u.i64, u.ptr},
      "tinylamb_probe_batch", LFn::ExternalLinkage, {8}, {0, 2, 3, 4}, {8},
      {0, 2, 3, 4, 8});
  fn->addFnAttr(llvm::Attribute::NoUnwind);
  fn->addFnAttr(llvm::Attribute::WillReturn);
  jit_detail::SetFunctionMemoryEffects(
      fn,
      llvm::MemoryEffects::inaccessibleOrArgMemOnly(llvm::ModRefInfo::ModRef));
  auto it = fn->arg_begin();
  Val *heads = it++, *mask = it++, *keys = it++, *column = it++,
      *selection = it++, *base = it++, *begin = it++, *count = it++,
      *out = it++;
  u.Entry(fn);
  auto* ring_ty = llvm::ArrayType::get(u.i64, kPrefetchDistance);
  auto* ring_hash = u.b.CreateAlloca(ring_ty);
  auto* ring_key = u.b.CreateAlloca(ring_ty);
  auto* nil = llvm::Constant::getNullValue(u.ptr);
  auto* dense = u.Eq(selection, nil);
  auto* prefetch_fn = u.Intrinsic(Intr::prefetch, {u.ptr});
  auto* direct_bb = u.BB(fn, "direct");
  auto* pf_bb = u.BB(fn, "prefetch");
  auto* done = u.BB(fn, "done");

  auto key_addr = [&](Val* k) -> Val* {
    auto* ordinal = u.Add(begin, k);
    auto* row = u.IfElse(
        dense, "probe.row", [&] { return ordinal; },
        [&] { return u.Z64(u.LoadAt(u.i32, selection, ordinal)); });
    return Gep(u, u.i64, column, u.Add(base, row));
  };
  auto hash_key = [&](Val* key) -> Val* {
    Val* h = u.Mul(key, u.I64(kJoinHashMultiplier1));
    h = u.Mul(u.Xor(h, u.LShr(h, u.I64(kJoinHashShift1))),
              u.I64(kJoinHashMultiplier2));
    return u.Xor(h, u.LShr(h, u.I64(kJoinHashShift2)));
  };
  auto probe_one = [&](Val* i, Val* h, Val* key_ptr) {
    auto* pos = u.b.CreateCall(
        lookup, {heads, mask, h, keys, key_ptr, nil, nil, u.I64(0), u.I64(0)});
    auto* exhausted = u.Eq(pos, u.I64(UINT64_MAX));
    auto* head = u.LoadAt(u.i64, heads, u.Sel(exhausted, u.I64(0), pos));
    u.StoreAt(u.i64, u.Sel(exhausted, u.I64(UINT64_MAX), head), out, i);
  };
  auto stage_prefetch = [&](Val* k, Val* slot) {
    auto* key = u.Load(u.i64, key_addr(k));
    auto* h = hash_key(key);
    u.StoreAt(u.i64, h, ring_hash, slot);
    u.StoreAt(u.i64, key, ring_key, slot);
    auto* bucket = u.And(h, mask);
    u.b.CreateCall(prefetch_fn, {Gep(u, u.i64, heads, bucket), u.I32(0),
                                 u.I32(1), u.I32(1)});
    u.b.CreateCall(prefetch_fn,
                   {Gep(u, u.i64, keys, bucket), u.I32(0), u.I32(1), u.I32(1)});
  };

  CBr(u, u.Ult(mask, u.I64(kPrefetchMinMask)), direct_bb, pf_bb);
  SetIP(u, direct_bb);
  u.ForLoop(fn, u.I64(0), count, u.I64(1), {}, done, "rows",
            [&](Val* i, const auto&) {
              auto* addr = key_addr(i);
              probe_one(i, hash_key(u.Load(u.i64, addr)), addr);
              return array<Val*, 0>{};
            });

  SetIP(u, pf_bb);
  auto* dist = u.I64(kPrefetchDistance);
  auto* pre_end = u.Sel(u.Ult(count, dist), count, dist);
  u.ForLoop(fn, u.I64(0), pre_end, u.I64(1), {}, nullptr, "pf.init",
            [&](Val* j, const auto&) {
              stage_prefetch(j, j);
              return array<Val*, 0>{};
            });
  u.ForLoop(fn, u.I64(0), count, u.I64(1), {}, done, "pf.rows",
            [&](Val* i, const auto&) {
              auto* slot = u.And(i, u.I64(kPrefetchDistance - 1));
              auto* h = u.LoadAt(u.i64, ring_hash, slot);
              probe_one(i, h, Gep(u, u.i64, ring_key, slot));
              auto* refill = u.BB(fn, "pf.refill");
              auto* cont = u.BB(fn, "pf.cont");
              // Overflow-safe `i + kPrefetchDistance < count` (i < count
              // holds).
              CBr(u, u.Ult(dist, u.Sub(count, i)), refill, cont);
              SetIP(u, refill);
              stage_prefetch(u.Add(i, dist), slot);
              Br(u, cont);
              SetIP(u, cont);
              return array<Val*, 0>{};
            });

  SetIP(u, done);
  RetV(u);
}

void CodegenBuilder::EmitProbe(LowProbe probe) {
  using Layout = LowProbe::Layout;
  // Callers may alias needle with keys or the byte arena; readonly + nocapture
  // only (never noalias).
  auto* fn = u.CreateFn(
      u.i64, {u.ptr, u.i64, u.i64, u.ptr, u.ptr, u.ptr, u.ptr, u.i64, u.i64},
      "tinylamb_probe", LFn::ExternalLinkage, {}, {0, 3, 4, 5, 6}, {},
      {0, 3, 4, 5, 6});
  fn->addFnAttr(llvm::Attribute::NoUnwind);
  fn->addFnAttr(llvm::Attribute::WillReturn);
  jit_detail::SetFunctionMemoryEffects(
      fn, llvm::MemoryEffects::argMemOnly(llvm::ModRefInfo::Ref));
  auto* it = fn->arg_begin();
  Val *heads = it++, *mask = it++, *hash = it++, *keys = it++, *needle = it++,
      *hashes = it++, *nulls = it++, *nm = it++, *limit = it++;
  auto* entry = u.Entry(fn);
  auto* loop = u.BB(fn, "bucket");
  auto* cmp = u.BB(fn, "equal");
  auto* next = u.BB(fn, "collision");
  auto* done = u.BB(fn, "found_or_empty");
  // Compare serialized join keys with unaligned 8B/4B overlapping loads (M4).
  // Never touch either pointer for length zero and never read past len - 1.
  auto compare_bytes = [&](Val* storage, Val* off, Val* len, Val* data,
                           Val* size, BB* match) {
    auto* hit_w = u.ProbeHitWeights();
    auto* len_ok = u.BB(fn, "bytes.len_ok");
    auto* nonempty = u.BB(fn, "bytes.nonempty");
    auto* wide_init = u.BB(fn, "bytes.wide");
    auto* word_hdr = u.BB(fn, "bytes.word.h");
    auto* word_body = u.BB(fn, "bytes.word.b");
    auto* word_tail_chk = u.BB(fn, "bytes.word.tail_chk");
    auto* word_tail = u.BB(fn, "bytes.word.tail");
    auto* small = u.BB(fn, "bytes.small");
    auto* mid = u.BB(fn, "bytes.mid");
    auto* tiny = u.BB(fn, "bytes.tiny");
    CBr(u, u.Eq(len, size), len_ok, next, hit_w);
    SetIP(u, len_ok);
    CBr(u, u.Eq(len, u.I64(0)), match, nonempty);
    SetIP(u, nonempty);
    auto* lhs = Gep(u, u.i8, storage, off);
    auto eq_at = [&](Ty* ty, Val* idx) {
      return u.Eq(u.Load(ty, Gep(u, u.i8, lhs, idx), 1),
                  u.Load(ty, Gep(u, u.i8, data, idx), 1));
    };
    CBr(u, u.Ult(len, u.I64(8)), small, wide_init);

    SetIP(u, wide_init);
    auto* word_end = u.And(len, u.I64(~uint64_t{7}));
    Br(u, word_hdr);
    SetIP(u, word_hdr);
    auto* j = u.b.CreatePHI(u.i64, 2);
    j->addIncoming(u.I64(0), wide_init);
    CBr(u, u.Ult(j, word_end), word_body, word_tail_chk);
    SetIP(u, word_body);
    auto* same_word = eq_at(u.i64, j);
    j->addIncoming(u.Add(j, u.I64(8)), word_body);
    CBr(u, same_word, word_hdr, next, hit_w);
    SetIP(u, word_tail_chk);
    CBr(u, u.Eq(word_end, len), match, word_tail);
    SetIP(u, word_tail);
    CBr(u, eq_at(u.i64, u.Sub(len, u.I64(8))), match, next, hit_w);

    SetIP(u, small);
    CBr(u, u.Ult(len, u.I64(4)), tiny, mid);
    SetIP(u, mid);
    auto* same_mid =
        u.And(eq_at(u.i32, u.I64(0)), eq_at(u.i32, u.Sub(len, u.I64(4))));
    CBr(u, same_mid, match, next, hit_w);
    SetIP(u, tiny);
    auto* same_tiny =
        u.And(eq_at(u.i8, u.I64(0)), u.And(eq_at(u.i8, u.LShr(len, u.I64(1))),
                                           eq_at(u.i8, u.Sub(len, u.I64(1)))));
    CBr(u, same_tiny, match, next, hit_w);
  };

  auto* start = u.And(hash, mask);
  Br(u, loop);
  SetIP(u, loop);
  auto* pos = u.b.CreatePHI(u.i64, 2, "bucket_index");
  pos->addIncoming(start, entry);
  const bool indirect = probe.layout == Layout::kGroupId;
  auto* head = u.LoadAt(indirect ? u.i32 : u.i64, heads, pos);
  CBr(u, u.Eq(head, indirect ? u.I32(UINT32_MAX) : u.I64(UINT64_MAX)), done,
      cmp);
  SetIP(u, cmp);
  Val* row = indirect ? u.Z64(head) : pos;
  if (indirect) {
    auto* same_hash = u.Eq(u.LoadAt(u.i64, hashes, row), hash);
    auto* same_nulls = u.Eq(u.Z64(u.LoadAt(u.i16, nulls, row)), nm);
    auto* check = u.BB(fn, "key");
    CBr(u, u.And(same_hash, same_nulls), check, next, u.ProbeHitWeights());
    SetIP(u, check);
  }
  if (probe.layout == Layout::kBytes) {
    // The hashes argument carries the arena for byte keys.
    static_assert(sizeof(LowProbe::Slice) == 16);
    auto* off = u.Mul(pos, u.I64(2));
    auto* length = u.LoadAt(u.i64, keys, u.Add(off, u.I64(1)));
    auto* offset = u.LoadAt(u.i64, keys, off);
    compare_bytes(hashes, offset, length, needle, nm, done);

  } else {
    auto* base = u.Mul(row, u.I64(probe.width));
    Val* equal = BTrue(u);
    for (size_t i = 0; i < probe.width; ++i) {
      auto* k = u.I64(i);
      equal = u.And(equal, u.Eq(u.LoadAt(u.i64, keys, u.Add(base, k)),
                                u.LoadAt(u.i64, needle, k)));
    }
    CBr(u, equal, done, next, u.ProbeHitWeights());
  }
  SetIP(u, next);
  auto* past = u.Add(pos, u.I64(1));
  auto* following = u.And(past, mask);
  pos->addIncoming(following, next);
  auto* overflow = u.BB(fn, "limit");
  CBr(u, u.Or(u.Eq(past, limit), u.Eq(following, start)), overflow, loop,
      u.UnlikelyWeights());
  SetIP(u, overflow);
  Ret(u, u.I64(UINT64_MAX));

  SetIP(u, done);
  Ret(u, pos);
  if (probe.SupportsBatch()) {
    EmitLink(u, fn);
    EmitProbeBatch(u, fn);
  }
}
}  // namespace
#endif

JitProbe::JitProbe(LowProbe probe) {
#ifdef TINYLAMB_HAS_LLVM
  if (!probe.Valid() || sizeof(size_t) != 8) return;
  using Handle = shared_ptr<const Module>;
  static auto* const cache =
      new jit_detail::SingleflightJitCache<size_t, Handle>(32, 2U << 20);
  const bool batch = probe.SupportsBatch();
  // Single-row probes have no batch loop to auto-vectorize, so they use the
  // lean Tier A pipeline by default; batch probes keep Tier B (O2).
  const auto tier = jit_detail::ResolveJitCompileTier(
      batch ? jit_detail::JitCompileTier::kTierB
            : jit_detail::JitCompileTier::kTierA);
  static_assert(jit_detail::kJitCompileTierCount <= 4);
  const size_t key =
      ((probe.width * 4 + static_cast<size_t>(probe.layout)) * 4) +
      static_cast<size_t>(tier);
  module_ = cache->GetOrCompile(
      key,
      [&]() -> Handle {
        InitializeLlvm();
        IrUnit u("tinylamb_probe");
        CodegenBuilder(u).EmitProbe(probe);
        auto code = u.Compile("tinylamb_probe", tier);
        auto entry_fn = code ? code->Lookup<Fn>("tinylamb_probe") : nullptr;
        if (!entry_fn) return nullptr;
        auto batch_fn =
            batch ? code->Lookup<BatchFn>("tinylamb_probe_batch") : nullptr;
        return std::make_shared<Module>(Module{
            code, entry_fn, batch_fn,
            batch ? code->Lookup<LinkFn>("tinylamb_link") : nullptr, tier});
      },
      [](const Handle& h) { return h->code->ChargedBytes(); });
  if (module_) fn_ = module_->fn;
#else
  (void)probe;
#endif
}
size_t JitProbe::Bucket(const void* heads, size_t mask, uint64_t hash,
                        const int64_t* keys, const int64_t* needle,
                        const uint64_t* hashes, const uint16_t* nulls,
                        uint16_t null_mask) const noexcept {
  return CallJit(fn_, heads, U64(mask), hash, keys, needle, hashes, nulls,
                 U64(null_mask), U64(0));
}
size_t JitProbe::ByteBucket(const size_t* heads, size_t mask, uint64_t hash,
                            const LowProbe::Slice* slices, const char* arena,
                            std::string_view key) const noexcept {
  return CallJit(fn_, heads, U64(mask), hash, slices, key.data(), arena,
                 nullptr, U64(key.size()), U64(0));
}
bool JitProbe::FindBatch(const size_t* heads, size_t mask, const int64_t* keys,
                         const int64_t* column, const uint32_t* selection,
                         size_t base, size_t begin, size_t count,
                         size_t* out) const noexcept {
  if (!module_ || !module_->batch) return false;
  if (module_->tier == jit_detail::JitCompileTier::kTierD && count > 0 &&
      !CheckProbeBatchDisjoint(heads, mask, keys, column, selection, base,
                               begin, count, out)) {
    return false;
  }
  CallJit(module_->batch, heads, U64(mask), keys, column, selection, U64(base),
          U64(begin), U64(count), out);
  return true;
}

LowProbe::InsertResult JitProbe::Link(size_t* heads, size_t mask, int64_t* keys,
                                      LowProbe::Entry* entries, size_t entry,
                                      size_t row, uint64_t hash, int64_t key,
                                      size_t limit) const noexcept {
  using Result = LowProbe::InsertResult;
  if (module_ && module_->link) {
    if (module_->tier == jit_detail::JitCompileTier::kTierD &&
        !CheckProbeLinkDisjoint(heads, mask, keys, entries, entry)) {
      return Result::kOverflow;
    }
    return static_cast<Result>(CallJit(module_->link, heads, U64(mask), keys,
                                       entries, U64(entry), U64(row), hash,
                                       &key, U64(limit)));
  }
  const size_t start = hash & mask;
  size_t pos = start;
  while (heads[pos] != SIZE_MAX && keys[pos] != key) {
    if (pos + 1 == limit) return Result::kOverflow;
    pos = (pos + 1) & mask;
    if (pos == start) return Result::kOverflow;
  }
  const size_t head = heads[pos];
  keys[pos] = key;
  entries[entry] = {row, head};
  heads[pos] = entry;
  return head == SIZE_MAX ? Result::kNew : Result::kExisting;
}

struct JitGroupAggKernel::Impl {
  using ExecFn = uint64_t (*)(const uint32_t*, uint64_t, const int64_t* const*,
                              const uint64_t* const*, JitGroupAggSlot*,
                              uint8_t*, const uint32_t*, uint64_t,
                              const uint32_t*, uint64_t);
#ifdef TINYLAMB_HAS_LLVM
  shared_ptr<const jit_detail::CompiledModuleHandle> jit;
#endif
  ExecFn fn{nullptr};
  size_t agg_count{0};
  bool uses_two_sum{};
  bool uses_tags{};
  array<JitGroupAggSpec, 32> specs{};
  jit_detail::JitCompileTier tier{jit_detail::JitCompileTier::kTierB};
  double compile_ms{0.0};
};
#ifdef TINYLAMB_HAS_LLVM
namespace {
using GroupAggImplPtr = shared_ptr<JitGroupAggKernel::Impl>;
using GroupAggCache = jit_detail::SingleflightJitCache<string, GroupAggImplPtr>;
// NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
GroupAggCache& group_agg_cache = *new GroupAggCache(128, size_t{8} << 20);

extern "C" uint64_t TinylambExactAddBits(ExactF64Sum* dst, uint64_t bits,
                                         uint64_t valid) noexcept {
  return ExactF64Sum::TryAddBits(dst, bits, valid);
}

// Update the mutable integer digits of an exact sum after the commit
// barrier. Window changes, carries and exceptional inputs stay in the
// accumulator runtime. No SQL operand or group cardinality is inspected.
void EmitExactAdd(IrUnit& u, LFn* fn, Val* state, Val* bits, Val* valid) {
  using L = ExactF64Sum::Layout;
  auto* start = u.BB(fn, "exact.valid");
  auto* update = u.BB(fn, "exact.add");
  auto* runtime = u.BB(fn, "exact.maintain");
  auto* fail = u.BB(fn, "allocation_failed");
  auto* next = u.BB(fn, "continue_commit");
  CBr(u, valid, start, next);
  SetIP(u, start);
  auto at = [&](size_t off) { return Gep(u, u.i8, state, u.I64(off)); };
  auto* shift = u.Sub(u.And(u.LShr(bits, u.I64(52)), u.I64(2047)), u.I64(1));
  auto* word = u.LShr(shift, u.I64(5));
  auto* base = u.Z64(u.Load(u.i8, at(L::base)));
  auto* last = u.Z64(u.Load(u.i8, at(L::last)));
  auto* count = u.Load(u.i32, at(L::pending));
  auto* inside = u.And(u.Ule(base, word), u.Ule(word, last));
  // Zero/subnormal exponents underflow the unsigned shift. An empty
  // window has base 255 so cannot pass this check.
  auto* regular =
      u.And(u.Ult(shift, u.I64(2046)), u.Ult(count, u.I32(L::carry - 1)));
  CBr(u, u.And(inside, regular), update, runtime, u.LikelyWeights());
  SetIP(u, update);
  auto* wide = u.Load(u.ptr, at(L::wide));
  auto* digits =
      u.Sel(u.Eq(wide, llvm::ConstantPointerNull::get(u.b.getPtrTy())),
            at(L::digits), wide);
  auto* addr = Gep(u, u.i64, digits, u.Sub(word, base));
  auto* upper = Gep(u, u.i64, addr, u.I64(1));
  auto* m = u.Or(u.And(bits, u.I64((uint64_t{1} << 52) - 1)),
                 u.I64(uint64_t{1} << 52));
  auto* signed_m = u.Sel(u.Slt(bits, u.I64(0)), u.b.CreateNeg(m), m);
  auto* off = u.And(shift, u.I64(31));
  auto* low = u.And(u.Shl(signed_m, off), u.I64(0xffffffffULL));
  auto* high = u.b.CreateAShr(signed_m, u.Sub(u.I64(32), off));
  u.Store(u.Add(u.Load(u.i64, addr), low), addr);
  u.Store(u.Add(u.Load(u.i64, upper), high), upper);
  u.Store(u.Add(count, u.I32(1)), at(L::pending));
  auto* flags = at(L::flags);
  u.Store(u.Or(u.Load(u.i8, flags), I8(u, L::finite)), flags);
  Br(u, next);
  SetIP(u, runtime);
  auto* callee =
      u.DeclareHelper("TinylambExactAddBits", u.i64, {u.ptr, u.i64, u.i64},
                      llvm::MemoryEffects::unknown(), {}, {0});
  auto* ok = u.b.CreateCall(callee, {state, bits, u.I64(1)});
  CBr(u, u.Eq(ok, u.I64(0)), fail, next, u.UnlikelyWeights());
  SetIP(u, fail);
  Ret(u, u.I64(UINT64_MAX));
  SetIP(u, next);
}

bool CodegenBuilder::EmitGroupAgg(span<const JitGroupAggSpec> specs,
                                  string_view fn_name, unsigned simd_width) {
  auto* slot_ty = llvm::StructType::get(*u.ctx, {u.i64, u.i64, u.i64});
  // slots and tags are disjoint read-modify-write arrays; input arrays may
  // alias each other (e.g. SUM(x) and MIN(x)), so inputs get readonly only.
  auto* outer = u.CreateFn(
      u.i64,
      {u.ptr, u.i64, u.ptr, u.ptr, u.ptr, u.ptr, u.ptr, u.i64, u.ptr, u.i64},
      fn_name, LFn::ExternalLinkage, {4, 5}, {0, 2, 3, 6, 8}, {},
      {0, 2, 3, 4, 5, 6, 8});
  outer->addFnAttr(llvm::Attribute::NoUnwind);
  outer->addFnAttr(llvm::Attribute::WillReturn);
  auto* it = outer->arg_begin();
  Val *gids = it++, *count = it++, *values = it++, *nulls = it++, *slots = it++,
      *tags = it++, *mapping = it++, *offset = it++, *weights = it++,
      *packed = it++;
  u.Entry(outer);
  // Hoist per-aggregate column descriptors once outside the row loop, loading
  // only slots actually referenced so callers may pass null for unused arrays.
  vector<Val*> col_vals(specs.size(), nullptr);
  vector<Val*> col_nulls(specs.size(), nullptr);
  bool uses_tags = false;
  bool has_sum_double = false;
  for (size_t a = 0; a < specs.size(); ++a) {
    const auto& spec = specs[a];
    if (spec.nullable && spec.kind != Agg::kCountStar)
      col_nulls[a] = u.LoadAt(u.ptr, nulls, u.I64(a));
    if (spec.kind != Agg::kCountStar && spec.kind != Agg::kCountExpr) {
      col_vals[a] = u.LoadAt(u.ptr, values, u.I64(a));
      uses_tags |= spec.meta_kind_byte != 0 ||
                   (spec.kind == Agg::kSumDouble && spec.lazy_exact_f64);
    }
    has_sum_double |= spec.kind == Agg::kSumDouble;
  }
  if (!uses_tags) tags = nullptr;
  InnerArgBuilder inner_args;
  inner_args.Add(&gids, false, true, false, true);
  inner_args.Add(&count);
  inner_args.Add(&slots, true, false, false, true);
  inner_args.Add(&tags, true, false, false, true);
  inner_args.Add(&mapping, false, true, false, true);
  inner_args.Add(&offset);
  inner_args.Add(&weights, false, true, false, true);
  inner_args.Add(&packed);
  for (size_t a = 0; a < specs.size(); ++a) {
    inner_args.Add(&col_vals[a], false, true, false, true);
    inner_args.Add(&col_nulls[a], false, true, false, true);
  }
  LFn* fn = outer;
  if (inner_args.Size() <= kMaxInnerKernelArgs) {
    fn = inner_args.EmitTrampoline(u, u.i64, string(fn_name) + "_inner");
    if (!has_sum_double) {
      jit_detail::SetFunctionMemoryEffects(
          fn, llvm::MemoryEffects::argMemOnly(llvm::ModRefInfo::ModRef));
    }
  }
  BB *single_check = u.BB(fn, "single.check"),
     *single_entry = u.BB(fn, "single.entry"),
     *gen_entry = u.BB(fn, "gen.entry"), *loop = u.BB(fn, "loop"),
     *body = u.BB(fn, "body"), *store = u.BB(fn, "commit"),
     *error = u.BB(fn, "reject"), *done = u.BB(fn, "done");
  auto* is_single = u.b.CreateIsNull(gids);
  auto* unit_weight = u.b.CreateIsNull(weights);
  auto* dense = u.b.CreateIsNull(mapping);
  auto* f64 = u.b.getDoubleTy();
  auto* wide = u.b.getInt128Ty();
  auto* null_ptr = llvm::ConstantPointerNull::get(u.b.getPtrTy());
  BB* dispatch_bb = u.b.GetInsertBlock();
  CBr(u, u.And(is_single, unit_weight), single_check, gen_entry);

  // L9/L6/K5a single-group (gids == nullptr, unit weight) fast path: skip
  // loading all-zero gids, promote accumulators to SSA PHIs (1 load at entry,
  // 1 store at exit only when err_acc == 0), interleave K = 2 independent
  // accumulators for associative ops (never raw fadd), and accumulate SUM(i64)
  // in i64 per <=1024-row tile with Int128 replay on overflow.
  SetIP(u, single_check);
  auto slot0_addr = [&](size_t a, unsigned field) {
    return Gep(u, slot_ty, slots, {u.I64(a), u.I32(field)});
  };
  vector<Val*> init_cnt(specs.size(), nullptr);
  vector<Val*> init_lo(specs.size(), nullptr);
  vector<Val*> init_hi(specs.size(), nullptr);
  vector<Val*> init_tag(specs.size(), nullptr);
  vector<Val*> init_is_exact(specs.size(), nullptr);
  Val* can_single = BTrue(u);
  Val* any_exact_ptr = BFalse(u);
  Val* any_inline_lazy = BFalse(u);
  bool has_double_minmax = false;
  bool any_physical = false;
  for (size_t a = 0; a < specs.size(); ++a) {
    const auto& spec = specs[a];
    init_cnt[a] = u.Load(u.i64, slot0_addr(a, 0));
    can_single =
        u.And(can_single,
              u.And(u.b.CreateICmpSGE(init_cnt[a], u.I64(0)),
                    u.Ule(count, u.Sub(u.I64(U64(kI64Max)), init_cnt[a]))));
    if (spec.kind == Agg::kCountStar) continue;
    any_physical |= !spec.logical;
    if (spec.kind == Agg::kCountExpr) continue;
    if (spec.kind != Agg::kSumDouble)
      init_lo[a] = u.Load(u.i64, slot0_addr(a, 1));
    if (spec.kind == Agg::kSumInt64)
      init_hi[a] = u.Load(u.i64, slot0_addr(a, 2));
    if (spec.meta_kind_byte != 0 ||
        (spec.kind == Agg::kSumDouble && spec.lazy_exact_f64))
      init_tag[a] = u.LoadAt(u.i8, tags, u.I64(a));
    if (spec.kind == Agg::kSumDouble) {
      if (!spec.lazy_exact_f64) {
        any_exact_ptr = BTrue(u);
      } else {
        init_is_exact[a] = u.Eq(u.And(init_tag[a], I8(u, 7)), I8(u, 5));
        any_exact_ptr = u.Or(any_exact_ptr, init_is_exact[a]);
        any_inline_lazy = u.Or(any_inline_lazy, u.Not(init_is_exact[a]));
      }
    }
    if (spec.kind == Agg::kMinDouble || spec.kind == Agg::kMaxDouble)
      has_double_minmax = true;
  }
  Val* any_can_reject =
      has_double_minmax ? static_cast<Val*>(BTrue(u)) : any_inline_lazy;
  // Never mutate an in-place ExactF64Sum* alongside a fallible aggregate in
  // the same uncheckpointed tile.
  can_single = u.And(can_single, u.Not(u.And(any_exact_ptr, any_can_reject)));
  CBr(u, can_single, single_entry, gen_entry, u.LikelyWeights());

  SetIP(u, single_entry);
  // K5b fast path for single-group ExactF64Sum* (gids == nullptr, unit weight,
  // dense): accumulate in 3 <W x i64> limb registers per <= 1024-row tile and
  // flush once via ExactF64Sum::TryAddWindow3 (zero TinylambExactAddBits in the
  // hot loop; replays uncommitted tile via TinylambExactAddBits on oow).
  bool emitted_k5b = false;
  if (simd_width >= 2U && specs.size() == 1 &&
      specs[0].kind == Agg::kSumDouble && !specs[0].lazy_exact_f64) {
    emitted_k5b = true;
    BB* k5b_go = u.BB(fn, "ga.k5b.go");
    BB* k5b_fb = u.BB(fn, "ga.k5b.fb");
    CBr(u, dense, k5b_go, k5b_fb);
    SetIP(u, k5b_go);
    Val* dst = u.Load(u.ptr, slot0_addr(0, 1));
    Val* w0 = u.I64(31);
    const unsigned W = simd_width;
    Ty* v64 = llvm::FixedVectorType::get(u.i64, W);
    Ty* mask_int_ty = u.b.getIntNTy(W);
    Ty* v1 = llvm::FixedVectorType::get(u.i1, W);
    auto z_k5b = MakeZeroK5bState(u, W);
    auto* exact_add_bits =
        u.DeclareHelper("TinylambExactAddBits", u.i64, {u.ptr, u.i64, u.i64},
                        llvm::MemoryEffects::unknown(), {}, {0});
    BB* k5b_oom = u.BB(fn, "ga.k5b.oom");
    auto tot_res = u.ForLoop(
        fn, u.I64(0), count, u.I64(ExactF64Sum::kWindowMaxRows), {init_cnt[0]},
        nullptr, "ga.k5b.tile",
        [&](Val* tile_start, const auto& ts) -> vector<Val*> {
          Val* rem_t = u.Sub(count, tile_start);
          Val* tile_len =
              u.Sel(u.Ult(rem_t, u.I64(ExactF64Sum::kWindowMaxRows)), rem_t,
                    u.I64(ExactF64Sum::kWindowMaxRows));
          Val* tile_end = u.b.CreateAdd(tile_start, tile_len, "", true, false);
          Val* vec_end =
              u.Add(tile_start, u.And(tile_len, u.I64(~uint64_t{W - 1U})));
          auto pv = u.ForLoop(
              fn, tile_start, vec_end, u.I64(W),
              {u.I64(0), z_k5b.l0, z_k5b.l1, z_k5b.l2, z_k5b.seen, z_k5b.nnz,
               z_k5b.oow},
              nullptr, "ga.k5b.vec",
              [&](Val* idx, const auto& ps) -> vector<Val*> {
                Val* row = u.Add(idx, offset);
                Val* p = u.b.CreateInBoundsGEP(u.i64, col_vals[0], row);
                auto* ld = u.b.CreateLoad(v64, p);
                ld->setAlignment(llvm::Align(alignof(int64_t)));
                Val* vvalid = u.b.CreateVectorSplat(W, BTrue(u));
                if (specs[0].nullable) {
                  Val* wi = u.LShr(row, u.I64(6));
                  Val* off = u.And(row, u.I64(63));
                  Val* bits64 = u.IfElse(
                      u.b.CreateIsNull(col_nulls[0]), "ga.bmn",
                      [&]() -> Val* { return u.I64(0); },
                      [&]() -> Val* {
                        Val* w_lo = u.LoadAt(u.i64, col_nulls[0], wi);
                        Val* w_hi = u.IfElse(
                            u.Sgt(off, u.I64(64U - W)), "ga.bmh",
                            [&]() -> Val* {
                              return u.LoadAt(u.i64, col_nulls[0],
                                              u.Add(wi, u.I64(1)));
                            },
                            [&]() -> Val* { return u.I64(0); });
                        return u.b.CreateCall(u.Intrinsic(Intr::fshr, {u.i64}),
                                              {w_hi, w_lo, off});
                      });
                  Val* vnull = u.b.CreateBitCast(
                      u.b.CreateTrunc(bits64, mask_int_ty), v1);
                  vvalid = u.b.CreateNot(vnull);
                }
                Val* vcnt = u.b.CreateAdd(
                    ps[0], u.Z64(u.b.CreateCall(
                               u.Intrinsic(Intr::ctpop, {mask_int_ty}),
                               {u.b.CreateBitCast(vvalid, mask_int_ty)})));
                auto nks = EmitK5bWindow3Step(
                    u, W, ld, vvalid, w0,
                    {ps[1], ps[2], ps[3], ps[4], ps[5], ps[6]});
                return {vcnt,     nks.l0,  nks.l1, nks.l2,
                        nks.seen, nks.nnz, nks.oow};
              },
              /*nuw_step=*/true);
          K5bWindowState red{
              u.b.CreateAddReduce(pv[1]), u.b.CreateAddReduce(pv[2]),
              u.b.CreateAddReduce(pv[3]), u.b.CreateOrReduce(pv[4]),
              u.b.CreateOrReduce(pv[5]),  u.b.CreateOrReduce(pv[6]),
          };
          auto pt = u.ForLoop(
              fn, vec_end, tile_end, u.I64(1),
              {pv[0], red.l0, red.l1, red.l2, red.seen, red.nnz, red.oow},
              nullptr, "ga.k5b.tail",
              [&](Val* idx, const auto& ps) -> vector<Val*> {
                Val* row = u.Add(idx, offset);
                Val* valid =
                    specs[0].nullable
                        ? u.IfElse(
                              u.b.CreateIsNull(col_nulls[0]), "ga.tn",
                              [&]() -> Val* { return BTrue(u); },
                              [&]() -> Val* {
                                return u.Not(IsNull(col_nulls[0], row));
                              })
                        : static_cast<Val*>(BTrue(u));
                Val* raw = u.LoadAt(u.i64, col_vals[0], row);
                auto nks = EmitK5bWindow3Step(
                    u, 1, raw, valid, w0,
                    {ps[1], ps[2], ps[3], ps[4], ps[5], ps[6]});
                return {u.Add(ps[0], u.Z64(valid)),
                        nks.l0,
                        nks.l1,
                        nks.l2,
                        nks.seen,
                        nks.nnz,
                        nks.oow};
              },
              /*nuw_step=*/true);
          EmitK5bWindow3Commit(
              u, fn, dst, w0, {pt[1], pt[2], pt[3], pt[4], pt[5], pt[6]},
              k5b_oom, [&] {
                u.ForLoop(
                    fn, tile_start, tile_end, u.I64(1), {}, nullptr,
                    "ga.k5b.rep",
                    [&](Val* idx, const auto&) -> vector<Val*> {
                      Val* row = u.Add(idx, offset);
                      Val* valid =
                          specs[0].nullable
                              ? u.IfElse(
                                    u.b.CreateIsNull(col_nulls[0]), "ga.rn",
                                    [&]() -> Val* { return BTrue(u); },
                                    [&]() -> Val* {
                                      return u.Not(IsNull(col_nulls[0], row));
                                    })
                              : static_cast<Val*>(BTrue(u));
                      Val* raw = u.LoadAt(u.i64, col_vals[0], row);
                      BB* ab = u.BB(fn, "ga.k5b.ra");
                      BB* nb = u.BB(fn, "ga.k5b.rn");
                      CBr(u, valid, ab, nb);
                      SetIP(u, ab);
                      Val* ok =
                          u.b.CreateCall(exact_add_bits, {dst, raw, u.I64(1)});
                      CBr(u, u.Eq(ok, u.I64(0)), k5b_oom, nb,
                          u.UnlikelyWeights());
                      SetIP(u, nb);
                      return {};
                    },
                    /*nuw_step=*/true);
              });
          return {u.b.CreateAdd(ts[0], pt[0], "", false, true)};
        },
        /*nuw_step=*/false);
    u.Store(tot_res[0], slot0_addr(0, 0));
    Ret(u, count);
    SetIP(u, k5b_oom);
    Ret(u, u.I64(UINT64_MAX));
    SetIP(u, k5b_fb);
  }
  vector<Val*> exact_ptr(specs.size(), nullptr);
  struct RunIdx {
    int cnt{-1}, val{-1}, tot{-1}, emp{-1};
  };
  vector<RunIdx> ridx(specs.size());
  vector<Val*> run_inits;
  for (size_t a = 0; a < specs.size(); ++a) {
    const auto& spec = specs[a];
    ridx[a].cnt = static_cast<int>(run_inits.size());
    run_inits.push_back(init_cnt[a]);
    if (spec.kind == Agg::kSumInt64) {
      Val* prior = u.Or(u.b.CreateShl(u.b.CreateZExt(init_hi[a], wide), 64),
                        u.b.CreateZExt(init_lo[a], wide));
      ridx[a].tot = static_cast<int>(run_inits.size());
      run_inits.push_back(u.Sel(u.Eq(init_cnt[a], u.I64(0)),
                                llvm::ConstantInt::get(wide, 0), prior));
    } else if (spec.kind == Agg::kMinInt64 || spec.kind == Agg::kMaxInt64 ||
               spec.kind == Agg::kMinDouble || spec.kind == Agg::kMaxDouble) {
      ridx[a].val = static_cast<int>(run_inits.size());
      run_inits.push_back(init_lo[a]);
    } else if (spec.kind == Agg::kSumDouble) {
      if (!spec.lazy_exact_f64) {
        exact_ptr[a] = u.Load(u.ptr, slot0_addr(a, 1));
      } else {
        exact_ptr[a] = u.IfElse(
            init_is_exact[a], "exact.ptr",
            [&]() -> Val* { return u.Load(u.ptr, slot0_addr(a, 1)); },
            [&]() -> Val* { return null_ptr; });
        init_lo[a] = u.IfElse(
            init_is_exact[a], "inline.lo", [&]() -> Val* { return u.I64(0); },
            [&]() -> Val* { return u.Load(u.i64, slot0_addr(a, 1)); });
        ridx[a].val = static_cast<int>(run_inits.size());
        run_inits.push_back(init_lo[a]);
        ridx[a].emp = static_cast<int>(run_inits.size());
        run_inits.push_back(u.Eq(u.And(init_tag[a], I8(u, 7)), I8(u, 0)));
      }
    }
  }
  BB* single_preheader = u.b.GetInsertBlock();
  BB* tile_hdr = u.BB(fn, "single.tile.h");
  BB* tile_body = u.BB(fn, "single.tile.b");
  BB* tile_ok = u.BB(fn, "single.tile.ok");
  BB* single_reject = u.BB(fn, "single.reject");
  BB* single_partial = u.BB(fn, "single.partial");
  BB* single_done = u.BB(fn, "single.done");
  BB* single_commit = u.BB(fn, "single.commit");
  BB* single_ret = u.BB(fn, "single.ret");
  Br(u, tile_hdr);

  SetIP(u, tile_hdr);
  auto* tile_start = u.b.CreatePHI(u.i64, 2, "tile_start");
  tile_start->addIncoming(u.I64(0), single_preheader);
  vector<llvm::PHINode*> run_phis;
  run_phis.reserve(run_inits.size());
  for (Val* init : run_inits) {
    auto* p = u.b.CreatePHI(init->getType(), 2);
    p->addIncoming(init, single_preheader);
    run_phis.push_back(p);
  }
  CBr(u, u.Ult(tile_start, count), tile_body, single_done);

  SetIP(u, tile_body);
  constexpr uint64_t kSingleTileRows = 1024;
  Val* tile_rem = u.Sub(count, tile_start);
  Val* tile_len = u.Sel(u.Ult(tile_rem, u.I64(kSingleTileRows)), tile_rem,
                        u.I64(kSingleTileRows));
  Val* tile_end = u.b.CreateAdd(tile_start, tile_len, "", /*HasNUW=*/true,
                                /*HasNSW=*/false);
  const bool interleave = specs.size() <= 8;
  Val* pair_end = interleave
                      ? u.Add(tile_start, u.And(tile_len, u.I64(~uint64_t{1})))
                      : tile_start;
  struct TileIdx {
    int c0{-1}, c1{-1}, s0{-1}, s1{-1}, ovf{-1}, h0{-1}, h1{-1}, v0{-1}, v1{-1},
        emp{-1};
  };
  vector<TileIdx> tidx(specs.size());
  vector<Val*> tile_inits;
  const int err_idx = 0;
  tile_inits.push_back(BFalse(u));
  auto add_ti = [&](Val* v) {
    const int idx = static_cast<int>(tile_inits.size());
    tile_inits.push_back(v);
    return idx;
  };
  for (size_t a = 0; a < specs.size(); ++a) {
    const auto& spec = specs[a];
    if (spec.kind == Agg::kCountStar) continue;
    if (spec.kind == Agg::kCountExpr ||
        (spec.kind == Agg::kSumDouble && !spec.lazy_exact_f64)) {
      tidx[a].c0 = add_ti(u.I64(0));
      tidx[a].c1 = add_ti(u.I64(0));
    } else if (spec.kind == Agg::kSumInt64) {
      tidx[a].c0 = add_ti(u.I64(0));
      tidx[a].c1 = add_ti(u.I64(0));
      tidx[a].s0 = add_ti(u.I64(0));
      tidx[a].s1 = add_ti(u.I64(0));
      tidx[a].ovf = add_ti(BFalse(u));
    } else if (spec.kind == Agg::kMinInt64 || spec.kind == Agg::kMaxInt64) {
      tidx[a].c0 = add_ti(u.I64(0));
      tidx[a].c1 = add_ti(u.I64(0));
      tidx[a].h0 = add_ti(u.Ne(run_phis[ridx[a].cnt], u.I64(0)));
      tidx[a].v0 = add_ti(run_phis[ridx[a].val]);
      tidx[a].h1 = add_ti(BFalse(u));
      tidx[a].v1 = add_ti(u.I64(0));
    } else if (spec.kind == Agg::kMinDouble || spec.kind == Agg::kMaxDouble) {
      // Strictly K = 1 in row order: strict olt/ogt keeps the first-seen zero
      // sign bit on {-0.0, +0.0} ties, which is not commutative.
      tidx[a].c0 = add_ti(u.I64(0));
      tidx[a].h0 = add_ti(u.Ne(run_phis[ridx[a].cnt], u.I64(0)));
      tidx[a].v0 = add_ti(run_phis[ridx[a].val]);
    } else if (spec.kind == Agg::kSumDouble && spec.lazy_exact_f64) {
      tidx[a].c0 = add_ti(u.I64(0));
      tidx[a].v0 = add_ti(run_phis[ridx[a].val]);
      tidx[a].emp = add_ti(run_phis[ridx[a].emp]);
    } else {
      return false;
    }
  }
  auto row_for = [&](Val* idx, bool logical_col) -> Val* {
    Val* log = u.Add(idx, offset);
    if (logical_col) return log;
    return u.IfElse(
        dense, "srow", [&] { return log; },
        [&] { return PhysicalRow(mapping, log, nullptr, nullptr, true); });
  };
  auto step_lane = [&](Val* idx, bool lane1, vector<Val*>& st) {
    Val* log = u.Add(idx, offset);
    Val* phys = any_physical ? u.IfElse(
                                   dense, "srow", [&] { return log; },
                                   [&] {
                                     return PhysicalRow(mapping, log, nullptr,
                                                        nullptr, true);
                                   })
                             : log;
    for (size_t a = 0; a < specs.size(); ++a) {
      const auto& spec = specs[a];
      if (spec.kind == Agg::kCountStar) continue;
      const auto& ti = tidx[a];
      Val* row = spec.logical ? log : phys;
      Val* valid = spec.nullable ? u.Not(IsNull(col_nulls[a], row))
                                 : static_cast<Val*>(BTrue(u));
      Val* vz = u.Z64(valid);
      if (spec.kind == Agg::kCountExpr) {
        const int ci = lane1 ? ti.c1 : ti.c0;
        st[ci] =
            u.b.CreateAdd(st[ci], vz, "", /*HasNUW=*/true, /*HasNSW=*/false);
        continue;
      }
      Val* raw = u.LoadAt(u.i64, col_vals[a], row);
      if (spec.kind == Agg::kSumInt64) {
        const int ci = lane1 ? ti.c1 : ti.c0;
        const int si = lane1 ? ti.s1 : ti.s0;
        st[ci] =
            u.b.CreateAdd(st[ci], vz, "", /*HasNUW=*/true, /*HasNSW=*/false);
        auto [ns, ov] = EmitOvf(u, Intr::sadd_with_overflow, st[si],
                                u.Sel(valid, raw, u.I64(0)));
        st[si] = ns;
        st[ti.ovf] = u.Or(st[ti.ovf], ov);
      } else if (spec.kind == Agg::kMinInt64 || spec.kind == Agg::kMaxInt64) {
        const int ci = lane1 ? ti.c1 : ti.c0;
        const int hi = lane1 ? ti.h1 : ti.h0;
        const int vi = lane1 ? ti.v1 : ti.v0;
        st[ci] =
            u.b.CreateAdd(st[ci], vz, "", /*HasNUW=*/true, /*HasNSW=*/false);
        Val* better = spec.kind == Agg::kMinInt64 ? u.Slt(raw, st[vi])
                                                  : u.Sgt(raw, st[vi]);
        Val* take = u.And(valid, u.Or(u.Not(st[hi]), better));
        st[vi] = u.Sel(take, raw, st[vi]);
        st[hi] = u.Or(st[hi], valid);
      } else if (spec.kind == Agg::kMinDouble || spec.kind == Agg::kMaxDouble) {
        // Strictly K = 1 in row order to preserve bit-exact -0.0/+0.0 ties.
        st[ti.c0] =
            u.b.CreateAdd(st[ti.c0], vz, "", /*HasNUW=*/true, /*HasNSW=*/false);
        Val* vf = u.b.CreateBitCast(raw, f64);
        Val* pf = u.b.CreateBitCast(st[ti.v0], f64);
        st[err_idx] =
            u.Or(st[err_idx], u.And(valid, u.b.CreateFCmpUNO(vf, vf)));
        Val* better = spec.kind == Agg::kMinDouble ? u.b.CreateFCmpOLT(vf, pf)
                                                   : u.b.CreateFCmpOGT(vf, pf);
        Val* take = u.And(valid, u.Or(u.Not(st[ti.h0]), better));
        st[ti.v0] = u.Sel(take, raw, st[ti.v0]);
        st[ti.h0] = u.Or(st[ti.h0], valid);
      } else if (spec.kind == Agg::kSumDouble && !spec.lazy_exact_f64) {
        const int ci = lane1 ? ti.c1 : ti.c0;
        st[ci] =
            u.b.CreateAdd(st[ci], vz, "", /*HasNUW=*/true, /*HasNSW=*/false);
        EmitExactAdd(u, fn, exact_ptr[a], raw, valid);
      } else if (spec.kind == Agg::kSumDouble && spec.lazy_exact_f64) {
        // Strictly K = 1 in row order (never reassociate raw fadd).
        st[ti.c0] =
            u.b.CreateAdd(st[ti.c0], vz, "", /*HasNUW=*/true, /*HasNSW=*/false);
        auto* ex_bb = u.BB(fn, "slazy.exact");
        auto* in_bb = u.BB(fn, "slazy.inline");
        auto* mg_bb = u.BB(fn, "slazy.m");
        CBr(u, init_is_exact[a], ex_bb, in_bb);
        SetIP(u, ex_bb);
        EmitExactAdd(u, fn, exact_ptr[a], raw, valid);
        BB* ex_end = u.b.GetInsertBlock();
        Br(u, mg_bb);
        SetIP(u, in_bb);
        Val* x_f = u.b.CreateBitCast(raw, f64);
        Val* cur_f = u.b.CreateBitCast(st[ti.v0], f64);
        Val* sum_f = u.b.CreateFAdd(cur_f, x_f);
        Val* bb_f = u.b.CreateFSub(sum_f, cur_f);
        Val* err_f =
            u.b.CreateFAdd(u.b.CreateFSub(cur_f, u.b.CreateFSub(sum_f, bb_f)),
                           u.b.CreateFSub(x_f, bb_f));
        Val* sum_bits = u.b.CreateBitCast(sum_f, u.i64);
        Val* cand_bits = u.Sel(st[ti.emp], raw, sum_bits);
        Val* inline_ok = u.And(
            EmitIsFiniteBits(u, cand_bits),
            u.Or(st[ti.emp],
                 u.b.CreateFCmpOEQ(err_f, llvm::ConstantFP::get(f64, 0.0))));
        Val* in_err = u.Or(st[err_idx], u.And(valid, u.Not(inline_ok)));
        Val* in_v = u.Sel(valid, cand_bits, st[ti.v0]);
        Val* in_emp = u.Sel(valid, BFalse(u), st[ti.emp]);
        Br(u, mg_bb);
        SetIP(u, mg_bb);
        st[err_idx] = u.Phi2(u.i1, st[err_idx], ex_end, in_err, in_bb);
        st[ti.v0] = u.Phi2(u.i64, st[ti.v0], ex_end, in_v, in_bb);
        st[ti.emp] = u.Phi2(u.i1, st[ti.emp], ex_end, in_emp, in_bb);
      }
    }
  };
  vector<Val*> cur = tile_inits;
  if (interleave) {
    cur = u.ForLoop(
        fn, tile_start, pair_end, u.I64(2), cur, nullptr, "single.k2",
        [&](Val* j, const auto& phis) {
          vector<Val*> st(phis.begin(), phis.end());
          step_lane(j, false, st);
          step_lane(
              u.b.CreateAdd(j, u.I64(1), "", /*HasNUW=*/true, /*HasNSW=*/false),
              true, st);
          return st;
        },
        /*nuw_step=*/true);
  }
  cur = u.ForLoop(
      fn, pair_end, tile_end, u.I64(1), cur, nullptr, "single.k1",
      [&](Val* j, const auto& phis) {
        vector<Val*> st(phis.begin(), phis.end());
        step_lane(j, false, st);
        return st;
      },
      /*nuw_step=*/true);
  CBr(u, cur[err_idx], single_reject, tile_ok, u.UnlikelyWeights());

  SetIP(u, tile_ok);
  vector<Val*> next_run(run_inits.size(), nullptr);
  for (size_t a = 0; a < specs.size(); ++a) {
    const auto& spec = specs[a];
    const auto& ri = ridx[a];
    const auto& ti = tidx[a];
    if (spec.kind == Agg::kCountStar) {
      next_run[ri.cnt] = u.b.CreateAdd(run_phis[ri.cnt], tile_len, "",
                                       /*HasNUW=*/false, /*HasNSW=*/true);
      continue;
    }
    Val* dc = (ti.c1 >= 0) ? u.Add(cur[ti.c0], cur[ti.c1]) : cur[ti.c0];
    next_run[ri.cnt] = u.b.CreateAdd(run_phis[ri.cnt], dc, "",
                                     /*HasNUW=*/false, /*HasNSW=*/true);
    if (spec.kind == Agg::kSumInt64) {
      Val* fast_tot = u.b.CreateAdd(
          run_phis[ri.tot], u.b.CreateAdd(u.b.CreateSExt(cur[ti.s0], wide),
                                          u.b.CreateSExt(cur[ti.s1], wide)));
      auto* ovf_bb = u.BB(fn, "k5a.ovf");
      auto* join_bb = u.BB(fn, "k5a.m");
      BB* fast_bb = u.b.GetInsertBlock();
      CBr(u, cur[ti.ovf], ovf_bb, join_bb, u.UnlikelyWeights());
      SetIP(u, ovf_bb);
      auto rep = u.ForLoop(
          fn, tile_start, tile_end, u.I64(1), {run_phis[ri.tot]}, nullptr,
          "k5a.replay",
          [&](Val* j, const auto& phis) -> vector<Val*> {
            Val* row = row_for(j, spec.logical);
            Val* valid = spec.nullable ? u.Not(IsNull(col_nulls[a], row))
                                       : static_cast<Val*>(BTrue(u));
            Val* raw = u.LoadAt(u.i64, col_vals[a], row);
            Val* delta = u.Sel(valid, u.b.CreateSExt(raw, wide),
                               llvm::ConstantInt::get(wide, 0));
            return {u.b.CreateAdd(phis[0], delta)};
          },
          /*nuw_step=*/true);
      BB* rep_end = u.b.GetInsertBlock();
      Br(u, join_bb);
      SetIP(u, join_bb);
      next_run[ri.tot] = u.Phi2(wide, fast_tot, fast_bb, rep[0], rep_end);
    } else if (spec.kind == Agg::kMinInt64 || spec.kind == Agg::kMaxInt64) {
      Val* better = spec.kind == Agg::kMinInt64 ? u.Slt(cur[ti.v1], cur[ti.v0])
                                                : u.Sgt(cur[ti.v1], cur[ti.v0]);
      Val* take1 = u.And(cur[ti.h1], u.Or(u.Not(cur[ti.h0]), better));
      next_run[ri.val] = u.Sel(take1, cur[ti.v1], cur[ti.v0]);
    } else if (spec.kind == Agg::kMinDouble || spec.kind == Agg::kMaxDouble) {
      next_run[ri.val] = cur[ti.v0];
    } else if (spec.kind == Agg::kSumDouble && spec.lazy_exact_f64) {
      next_run[ri.val] = cur[ti.v0];
      next_run[ri.emp] = cur[ti.emp];
    }
  }
  BB* tile_latch = u.b.GetInsertBlock();
  tile_start->addIncoming(tile_end, tile_latch);
  for (size_t k = 0; k < run_phis.size(); ++k)
    run_phis[k]->addIncoming(next_run[k], tile_latch);
  Br(u, tile_hdr);

  SetIP(u, single_reject);
  // Hand the failing tile to the row-wise general loop at tile_start so the
  // caller receives the exact failing row (no repeated 1024-row rescans) and
  // zero stores happen when tile_start == 0 and row 0 fails.
  CBr(u, u.Eq(tile_start, u.I64(0)), gen_entry, single_partial);
  SetIP(u, single_partial);
  Br(u, single_commit);
  SetIP(u, single_done);
  Br(u, single_commit);

  SetIP(u, single_commit);
  Val* resume_gen =
      u.Phi2(u.i1, BFalse(u), single_done, BTrue(u), single_partial);
  for (size_t a = 0; a < specs.size(); ++a) {
    const auto& spec = specs[a];
    const auto& ri = ridx[a];
    Val* final_cnt = run_phis[ri.cnt];
    u.Store(final_cnt, slot0_addr(a, 0));
    if (spec.kind == Agg::kCountStar || spec.kind == Agg::kCountExpr) continue;
    Val* any_new = u.Ne(final_cnt, init_cnt[a]);
    if (spec.kind == Agg::kSumInt64) {
      Val* tot = run_phis[ri.tot];
      u.Store(u.Sel(any_new, u.b.CreateTrunc(tot, u.i64), init_lo[a]),
              slot0_addr(a, 1));
      u.Store(u.Sel(any_new, u.b.CreateTrunc(u.b.CreateLShr(tot, 64), u.i64),
                    init_hi[a]),
              slot0_addr(a, 2));
    } else if (spec.kind == Agg::kMinInt64 || spec.kind == Agg::kMaxInt64 ||
               spec.kind == Agg::kMinDouble || spec.kind == Agg::kMaxDouble) {
      u.Store(u.Sel(any_new, run_phis[ri.val], init_lo[a]), slot0_addr(a, 1));
    } else if (spec.kind == Agg::kSumDouble) {
      if (spec.lazy_exact_f64) {
        auto* wi_bb = u.BB(fn, "slazy.store");
        auto* wd_bb = u.BB(fn, "slazy.store.d");
        CBr(u, u.And(any_new, u.Not(init_is_exact[a])), wi_bb, wd_bb);
        SetIP(u, wi_bb);
        u.Store(run_phis[ri.val], slot0_addr(a, 1));
        u.StoreAt(u.i8, I8(u, 3), tags, u.I64(a));
        Br(u, wd_bb);
        SetIP(u, wd_bb);
      }
      continue;
    }
    if (spec.meta_kind_byte != 0) {
      u.StoreAt(u.i8,
                u.Sel(u.And(any_new, u.Eq(init_cnt[a], u.I64(0))),
                      I8(u, spec.meta_kind_byte), init_tag[a]),
                tags, u.I64(a));
    }
  }
  BB* commit_end = u.b.GetInsertBlock();
  CBr(u, resume_gen, gen_entry, single_ret, u.UnlikelyWeights());
  SetIP(u, single_ret);
  Ret(u, count);

  SetIP(u, gen_entry);
  auto* gen_start = u.b.CreatePHI(u.i64, 4, "gen_start");
  gen_start->addIncoming(u.I64(0), dispatch_bb);
  gen_start->addIncoming(u.I64(0), single_check);
  gen_start->addIncoming(u.I64(0), single_reject);
  gen_start->addIncoming(tile_start, commit_end);
  Br(u, loop);
  SetIP(u, loop);
  auto* i = u.b.CreatePHI(u.i64, 2, "logical_row");
  i->addIncoming(gen_start, gen_entry);
  CBr(u, u.Ult(i, count), body, done);
  SetIP(u, body);
  auto* logical = u.Add(i, offset);
  auto* physical = u.IfElse(
      dense, "row", [&] { return logical; },
      [&] { return PhysicalRow(mapping, logical); });
  auto* weight = u.IfElse(
      unit_weight, "weight", [&]() -> Val* { return u.I64(1); },
      [&] { return u.Z64(u.LoadAt(u.i32, weights, i)); });
  auto* step = u.Sel(u.Eq(packed, u.I64(0)), weight, u.I64(1));
  auto* failed = u.Or(u.Eq(weight, u.I64(0)), u.Ult(u.Sub(count, i), step));
  auto* gid = u.IfElse(
      is_single, "gid", [&]() -> Val* { return u.I64(0); },
      [&] { return u.Z64(u.LoadAt(u.i32, gids, i)); });
  auto* base = u.Mul(gid, u.I64(specs.size()));

  // Append stores to a separate block chain. Its only incoming edge is
  // emitted after the last fallible transition has been checked.
  BB* tail = store;
  auto commit = [&](auto write) {
    auto* check = u.b.GetInsertBlock();
    SetIP(u, tail);
    write();
    tail = u.b.GetInsertBlock();
    SetIP(u, check);
  };
  for (size_t a = 0; a < specs.size(); ++a) {
    const auto& spec = specs[a];
    auto* column = u.I64(a);
    auto* slot = u.Add(base, column);
    auto addr = [&](unsigned field) {
      return Gep(u, slot_ty, slots, {slot, u.I32(field)});
    };
    auto* row = spec.logical ? logical : physical;
    Val* valid = BTrue(u);
    if (spec.nullable && spec.kind != Agg::kCountStar)
      valid = u.Not(IsNull(col_nulls[a], row));
    auto* cnt = u.Load(u.i64, addr(0));
    auto [updated, overflow] = EmitOvf(u, Intr::sadd_with_overflow, cnt,
                                       u.Sel(valid, weight, u.I64(0)));
    failed = u.Or(failed, overflow);
    commit([&] { u.Store(updated, addr(0)); });
    if (spec.kind == Agg::kCountStar || spec.kind == Agg::kCountExpr) continue;

    auto* raw = u.LoadAt(u.i64, col_vals[a], row);
    // Load ExactF64Sum* directly as ptr (never via i64 + inttoptr) to keep
    // pointer provenance intact and avoid GVN forwarding i64 into ptr.
    Val* old = spec.kind == Agg::kSumDouble ? nullptr : u.Load(u.i64, addr(1));
    auto* first = u.Eq(cnt, u.I64(0));
    auto reject = [&](Val* bad) { failed = u.Or(failed, u.And(valid, bad)); };
    Val* candidate = nullptr;
    switch (spec.kind) {
      case Agg::kSumInt64: {
        // The checked count bounds the magnitude by INT64_MAX * 2^63.
        // Preserve both words across batches, including weighted updates.
        auto* high = u.Load(u.i64, addr(2));
        auto* prior = u.Or(u.b.CreateShl(u.b.CreateZExt(high, wide), 64),
                           u.b.CreateZExt(old, wide));
        auto* scaled = u.b.CreateMul(u.b.CreateSExt(raw, wide),
                                     u.b.CreateZExt(weight, wide));
        auto* total = u.b.CreateAdd(
            u.Sel(first, llvm::ConstantInt::get(wide, 0), prior), scaled);
        candidate = u.Sel(valid, u.b.CreateTrunc(total, u.i64), old);
        auto* next_high = u.Sel(
            valid, u.b.CreateTrunc(u.b.CreateLShr(total, 64), u.i64), high);
        commit([&] { u.Store(next_high, addr(2)); });
        break;
      }
      case Agg::kMinInt64:
      case Agg::kMaxInt64:
      case Agg::kMinDouble:
      case Agg::kMaxDouble: {
        Val* better;
        if (spec.kind == Agg::kMinInt64 || spec.kind == Agg::kMaxInt64) {
          better =
              spec.kind == Agg::kMinInt64 ? u.Slt(raw, old) : u.Sgt(raw, old);
        } else {
          auto* val = u.b.CreateBitCast(raw, f64);
          auto* prev = u.b.CreateBitCast(old, f64);
          reject(u.b.CreateFCmpUNO(val, val));
          better = spec.kind == Agg::kMinDouble ? u.b.CreateFCmpOLT(val, prev)
                                                : u.b.CreateFCmpOGT(val, prev);
        }
        candidate = u.Sel(u.And(valid, u.Or(first, better)), raw, old);
        break;
      }
      case Agg::kSumDouble: {
        // Never scale an exact sum or treat a promoted pointer as a double.
        failed = u.Or(failed, u.Not(u.Eq(weight, u.I64(1))));
        if (!spec.lazy_exact_f64) {
          commit(
              [&] { EmitExactAdd(u, fn, u.Load(u.ptr, addr(1)), raw, valid); });
          break;
        }
        auto* tag = u.And(u.LoadAt(u.i8, tags, slot), I8(u, 7));
        auto* is_exact = u.Eq(tag, I8(u, 5));
        auto* check_bb = u.BB(fn, "twosum.check");
        auto* merge_bb = u.BB(fn, "twosum.merge");
        auto* cur_bb = u.b.GetInsertBlock();
        CBr(u, is_exact, merge_bb, check_bb);
        SetIP(u, check_bb);
        auto* is_empty = u.Eq(tag, I8(u, 0));
        auto* x_f = u.b.CreateBitCast(raw, f64);
        auto* cur_f = u.b.CreateBitCast(u.Load(u.i64, addr(1)), f64);
        auto* sum_f = u.b.CreateFAdd(cur_f, x_f);
        auto* bb_f = u.b.CreateFSub(sum_f, cur_f);
        auto* err_f =
            u.b.CreateFAdd(u.b.CreateFSub(cur_f, u.b.CreateFSub(sum_f, bb_f)),
                           u.b.CreateFSub(x_f, bb_f));
        auto* sum_bits = u.b.CreateBitCast(sum_f, u.i64);
        auto* cand_bits = u.Sel(is_empty, raw, sum_bits);
        auto* cand_finite = EmitIsFiniteBits(u, cand_bits);
        auto* zero_err =
            u.b.CreateFCmpOEQ(err_f, llvm::ConstantFP::get(f64, 0.0));
        auto* inline_ok = u.And(cand_finite, u.Or(is_empty, zero_err));
        auto* need_promote = u.And(valid, u.Not(inline_ok));
        auto* next_failed = u.Or(failed, need_promote);
        Br(u, merge_bb);
        SetIP(u, merge_bb);
        auto* phi_cand = u.b.CreatePHI(u.i64, 2, "twosum.cand");
        phi_cand->addIncoming(u.I64(0), cur_bb);
        phi_cand->addIncoming(cand_bits, check_bb);
        auto* phi_failed = u.b.CreatePHI(u.i1, 2, "twosum.fail");
        phi_failed->addIncoming(failed, cur_bb);
        phi_failed->addIncoming(next_failed, check_bb);
        failed = phi_failed;
        commit([&] {
          auto* valid_bb = u.BB(fn, "lazy.valid");
          auto* inline_bb = u.BB(fn, "lazy.inline");
          auto* exact_bb = u.BB(fn, "lazy.exact");
          auto* done_bb = u.BB(fn, "lazy.done");
          CBr(u, valid, valid_bb, done_bb);
          SetIP(u, valid_bb);
          CBr(u, is_exact, exact_bb, inline_bb);
          SetIP(u, inline_bb);
          u.Store(phi_cand, addr(1));
          u.StoreAt(u.i8, I8(u, 3), tags, slot);
          Br(u, done_bb);
          SetIP(u, exact_bb);
          EmitExactAdd(u, fn, u.Load(u.ptr, addr(1)), raw, BTrue(u));
          Br(u, done_bb);
          SetIP(u, done_bb);
        });
        continue;
      }
      default:
        return false;
    }
    commit([&] {
      if (candidate) u.Store(candidate, addr(1));
      if (spec.meta_kind_byte)
        u.StoreAt(u.i8,
                  u.Sel(u.And(valid, first), I8(u, spec.meta_kind_byte),
                        u.LoadAt(u.i8, tags, slot)),
                  tags, slot);
    });
  }
  CBr(u, failed, error, store, u.UnlikelyWeights());
  SetIP(u, tail);
  i->addIncoming(u.Add(i, step), tail);
  Br(u, loop);
  SetIP(u, error);
  Ret(u, i);
  SetIP(u, done);
  Ret(u, count);
  if (emitted_k5b) jit_detail::DisableFnLoopVectorization(*fn);
  return true;
}
}  // namespace

namespace jit_detail {
bool RegisterJitRuntimeSymbols(llvm::orc::LLJIT& jit) {
  llvm::orc::SymbolMap symbols;
  const auto flags =
      llvm::JITSymbolFlags::Exported | llvm::JITSymbolFlags::Callable;
  auto add = [&](llvm::StringRef name, auto* fn) {
    symbols[jit.mangleAndIntern(name)] = llvm::orc::ExecutorSymbolDef(
        llvm::orc::ExecutorAddr::fromPtr(fn), flags);
  };
  // Register standard memory routines alongside memcmp so LibCallSimplifier
  // and LoopIdiomRecognize (e.g. memcmp -> bcmp, copy/fill loops) always link.
  add("memcmp", &std::memcmp);
  add("bcmp", &std::memcmp);
  add("memcpy", &std::memcpy);
  add("memmove", &std::memmove);
  add("memset", &std::memset);
  add("TinylambProbeIn", &TinylambProbeIn);
  add("TinylambLiteralSlice", &TinylambLiteralSlice);
  add("TinylambFinishLane", &TinylambFinishLane);
  add("TinylambTextResult", &TinylambTextResult);
  add("TinylambCompareText", &TinylambCompareText);
  add("TinylambCastScalarText", &TinylambCastScalarText);
  add("TinylambNumericLeaf", &TinylambNumericLeaf);
  add("TinylambStoreNumeric", &TinylambStoreNumeric);
  add("TinylambNumericOp", &TinylambNumericOp);
  add("TinylambFixedBuiltin", &TinylambFixedBuiltin);
  add("TinylambExactAddBits", &TinylambExactAddBits);
  add("TinylambExactAddWindow3", &TinylambExactAddWindow3);
  if (auto err = jit.getMainJITDylib().define(
          llvm::orc::absoluteSymbols(std::move(symbols)))) {
    llvm::consumeError(std::move(err));
    return false;
  }
  return true;
}
}  // namespace jit_detail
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
  const auto tier =
      jit_detail::ResolveJitCompileTier(jit_detail::JitCompileTier::kTierB);
  string key = "GA;t=" + Str(tier) + ";";
  key.reserve(specs.size() * 8 + 16);
  for (const auto& sp : specs) {
    key.append(Str(sp.kind) + ":" + Str(sp.meta_kind_byte) + ":" +
               (sp.nullable ? '1' : '0') + (sp.logical ? '1' : '0') +
               (sp.lazy_exact_f64 ? '1' : '0') + ';');
  }
  auto impl = group_agg_cache.GetOrCompile(
      key,
      [&]() -> GroupAggImplPtr {
        InitializeLlvm();
        const auto t0 = Clock::now();
        IrUnit u("tinylamb_group_agg");
        unsigned ga_simd_w = 0;
        if (tier != jit_detail::JitCompileTier::kTierD && specs.size() == 1 &&
            specs[0].kind == Agg::kSumDouble && !specs[0].lazy_exact_f64) {
          if (const auto feats = jit_detail::TryGetHostTargetFeaturesLE())
            ga_simd_w = jit_detail::SimdLaneWidth64(*feats);
        }
        if (!CodegenBuilder(u).EmitGroupAgg(specs, "tinylamb_group_agg_exec",
                                            ga_simd_w)) {
          return nullptr;
        }
        auto jit = u.Compile("tinylamb_group_agg", tier);
        auto fn = jit ? jit->Lookup<Impl::ExecFn>("tinylamb_group_agg_exec")
                      : nullptr;
        if (fn == nullptr) {
          return nullptr;
        }
        auto out = std::make_shared<Impl>();
        out->jit = std::move(jit);
        out->fn = fn;
        out->agg_count = specs.size();
        out->uses_two_sum =
            std::ranges::any_of(specs, &JitGroupAggSpec::lazy_exact_f64);
        out->uses_tags =
            std::ranges::any_of(specs, [](const JitGroupAggSpec& sp) {
              return sp.kind != Agg::kCountStar && sp.kind != Agg::kCountExpr &&
                     (sp.meta_kind_byte != 0 ||
                      (sp.kind == Agg::kSumDouble && sp.lazy_exact_f64));
            });
        std::copy(specs.begin(), specs.end(), out->specs.begin());
        out->tier = tier;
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
                                  const uint64_t* const* col_nulls,
                                  JitGroupAggSlot* slots, uint8_t* metas,
                                  const uint32_t* mapping, size_t offset,
                                  const uint32_t* multiplicities,
                                  Encoding encoding) const noexcept {
  if (!impl_ || impl_->fn == nullptr || count == 0) {
    return count;
  }
  // A cached kernel can run on a different worker than the compiler.
  // Reject before the first commit so scalar replay starts at row zero.
  if (impl_->uses_two_sum && !ExactF64Sum::CanUseTwoSum()) return 0;
  if (impl_->tier == jit_detail::JitCompileTier::kTierD &&
      !CheckGroupAggDisjoint(span(impl_->specs.data(), impl_->agg_count),
                             impl_->uses_tags, gids, count, col_vals, col_nulls,
                             slots, metas, mapping, offset, multiplicities,
                             encoding)) {
    return 0;
  }
  return static_cast<size_t>(CallJit(
      impl_->fn, gids, U64(count), col_vals, col_nulls, slots, metas, mapping,
      U64(offset), multiplicities, static_cast<uint64_t>(encoding)));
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
JitBatchKernel::JitBatchKernel(std::span<const Input> inputs, bool pull,
                               bool dense)
    : inputs_(inputs.begin(), inputs.end()), pull_(pull), dense_(dense) {}

void JitBatchKernel::Run(void* frame, const Calls& calls) const noexcept {
  do {
    if (pull_ && (calls[kBegin](frame, 0) <= 0 || calls[kPull](frame, 0) <= 0))
      return;
    for (uint32_t i = 0; i < inputs_.size(); ++i) {
      if (inputs_[i] == Input::kPassThrough) continue;
      const auto nonempty = calls[kNonEmpty](frame, 0);
      if (nonempty < 0) return;
      if (nonempty == 0) break;
      if (IsPair(inputs_, i)) {
        const auto result = calls[kTryPair](frame, i);
        if (result < 0) return;
        if (result == 0) {
          ++i;
          continue;
        }
      }
      if (inputs_[i] == Input::kSelection ||
          inputs_[i] == Input::kFilterProject) {
        const auto result = calls[kSelect](frame, i);
        if (result < 0) return;
        if (result == 0) continue;
      }
      if (calls[kTransform](frame, i) <= 0) return;
    }
    if (calls[kPublish](frame, dense_) < 0) return;
  } while (pull_ && calls[kYield](frame, 0) == 0);
}
}  // namespace tinylamb

#ifdef __clang__
#pragma clang diagnostic pop
#endif
