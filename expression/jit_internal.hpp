/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
// Private shared header for expression/jit*.cpp translation units only.
#ifndef TINYLAMB_EXPRESSION_JIT_INTERNAL_HPP
#define TINYLAMB_EXPRESSION_JIT_INTERNAL_HPP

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
#include <iterator>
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
#include "common/hash.hpp"
#include "common/literal_like_pattern.hpp"
#include "common/log_message.hpp"
#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/int128_conversion.hpp"
#include "common/platform/process.hpp"
#include "common/regex_guard.hpp"
#include "common/statement_deadline.hpp"
#include "common/string_util.hpp"
#include "common/value_type.hpp"
#include "expression/binary_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/data_chunk.hpp"
#include "expression/evaluation_context.hpp"
#include "expression/exact_sum.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/jit.hpp"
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
#include "expression/tier_c0.hpp"
#include "table/fastlanes_bitpack.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#ifdef TINYLAMB_HAS_LLVM
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wcpp"
#include <llvm/ADT/STLExtras.h>
#include <llvm/ADT/SmallVector.h>
#include <llvm/Analysis/AliasAnalysis.h>
#include <llvm/Analysis/CFG.h>
#include <llvm/IR/Constants.h>
#include <llvm/IR/GlobalVariable.h>
#include <llvm/IR/Operator.h>
#include <llvm/Support/CodeGen.h>
#include <llvm/Support/Error.h>
#include <llvm/Support/MathExtras.h>
#include <llvm/Support/raw_ostream.h>
#pragma GCC diagnostic pop
#endif

#include <functional>

#ifdef __clang__
#define TINYLAMB_JIT_CALL_BOUNDARY __attribute__((no_sanitize("function")))
#else
#define TINYLAMB_JIT_CALL_BOUNDARY
#endif

namespace tinylamb {
namespace jit_detail {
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
using Agg = JitStageAggKind;
using VT = ValueType;
using SF = ScalarFunctionId;
using FS = FactStrength;
using LK = LambScalar::Kind;
using OptK = optional<JitInt64Kernels>;
using Clock = std::chrono::steady_clock;
constexpr auto kAcq = std::memory_order_acquire;
constexpr auto kRel = std::memory_order_release;
constexpr auto kRlx = std::memory_order_relaxed;
inline bool InstTouchesNumeric(const LambScalar& program, size_t i) noexcept {
  const auto& inst = program.code[i];
  return inst.type == VT::kNumeric ||
         (inst.kind != LK::kInput && inst.kind != LK::kFrameSlot &&
          inst.kind != LK::kImm && inst.kind != LK::kNull &&
          inst.kind != LK::kEmptyIn && inst.lhs < i &&
          program.code[inst.lhs].type == VT::kNumeric) ||
         ((inst.kind == LK::kBinary || inst.kind == LK::kNullIf) &&
          inst.rhs < i && program.code[inst.rhs].type == VT::kNumeric);
}
inline span<const LambScalar::DecimalInput> FrameDecSpan(
    LambScalar::DecimalInputs decs, size_t frame) noexcept {
  return frame < decs.size() ? decs[frame]
                             : span<const LambScalar::DecimalInput>{};
}
inline span<const LambScalar::DecimalInput> ProjOutDecimals(
    span<const LambScalar* const> programs,
    span<const LambScalar::DecimalInput> decimal_outputs, size_t i) noexcept {
  if (decimal_outputs.empty()) return {};
  if (programs.size() == 1U && programs[0] && !programs[0]->outputs.empty()) {
    return decimal_outputs;
  }
  return i < decimal_outputs.size() ? decimal_outputs.subspan(i, 1U)
                                    : span<const LambScalar::DecimalInput>{};
}
inline uint32_t EffMissCap(const uint16_t* rows, const uint32_t* count,
                           uint32_t cap) noexcept {
  return (rows != nullptr && count != nullptr) ? cap : 0U;
}
inline size_t ClampIndex64(int64_t x, size_t m) noexcept {
  return static_cast<size_t>(
      std::clamp<int64_t>(x, 0, static_cast<int64_t>(m)));
}
#ifdef TINYLAMB_HAS_LLVM
constexpr int64_t kI64Min = std::numeric_limits<int64_t>::min();
constexpr int64_t kI64Max = std::numeric_limits<int64_t>::max();
#endif
constexpr int64_t kDummyDictZero = 0;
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
// E11: upper bits of kLikeDesc word 1 (bits [0..1] stay err_tag so kExact and
// kPrefix keep w1 == 0 bit-for-bit).
constexpr uint64_t kLikeDescKindShift = 2U;
constexpr uint64_t kLikeDescKindSuffix = 1ULL;
constexpr uint64_t kLikeDescKindContains = 2ULL;
constexpr uint64_t kLikeDescKindAffix = 3ULL;
constexpr uint64_t kLikeDescAffixHasInterior = 1ULL << 4U;
// B1: set on kContains when every byte of the extracted literal is ASCII
// (<0x80) and leading '%' count fits in bits [40..63]
// (`kLikeDescContainsOffShift`).
constexpr uint64_t kLikeDescAsciiLiteral = 1ULL << 5U;
constexpr unsigned kLikeDescContainsOffShift = 40U;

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
inline StageDiagFrame BuildStageDiagFrame(
    const LambScalar& program,
    span<const LambScalar::DecimalInput> decimal_inputs = {}) {
  StageDiagFrame frame;
  for (const auto& inst : program.code) {
    if (inst.kind == LK::kInput) {
      if (inst.lhs >= frame.input_elem_bytes.size()) {
        frame.input_elem_bytes.resize(inst.lhs + 1, 0);
      }
      size_t elem = sizeof(int64_t);
      if (LambScalar::SliceInput(inst.type)) {
        elem = sizeof(StringSlice);
      } else if (inst.type == VT::kNumeric) {
        const DecimalLayout dl = inst.lhs < decimal_inputs.size()
                                     ? decimal_inputs[inst.lhs].layout
                                     : DecimalLayout::kNone;
        elem = dl == DecimalLayout::kDec64    ? sizeof(int64_t)
               : dl == DecimalLayout::kDec128 ? sizeof(Decimal128Bits)
                                              : sizeof(Value);
      }
      frame.input_elem_bytes[inst.lhs] = static_cast<uint8_t>(elem);
    } else if (inst.Binding() == LambScalar::BindingScope::kQuery) {
      const uint32_t slot =
          (inst.kind == LK::kInSet || inst.kind == LK::kDerivedFrame)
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

bool ByteSpansOverlap(const void* a, size_t an, const void* b,
                      size_t bn) noexcept;
bool ByteSpansOverlap(ByteSpan a, ByteSpan b) noexcept;
bool CheckedMulBytes(uint64_t count, size_t elem_bytes, size_t* out) noexcept;
bool MakeByteSpan(const void* base, uint64_t start, uint64_t count,
                  size_t elem_bytes, ByteSpan* out) noexcept;
bool FailOverlap() noexcept;
bool CheckStageDisjoint(span<const LambScalar::Output> outputs,
                        const uint32_t* selection, uint64_t count,
                        bool filtered, const StageDiagFrame& diag_filter,
                        span<const StageDiagFrame> diag_frames,
                        const LambScalar::Input* filter_inputs,
                        const int64_t* filter_literals,
                        const uint32_t* logical_rows,
                        const LambStageArena* arena) noexcept;
bool CheckPackedSelectionDisjoint(span<const JitPackedInput> columns,
                                  span<const JitPackedLayout> layouts,
                                  uint64_t count, const int64_t* literals,
                                  uint32_t literal_slots,
                                  const uint32_t* logical) noexcept;
bool CheckGroupAggDisjoint(
    const AggStateLayout& layout, span<const JitGroupAggSpec> specs,
    const uint32_t* gids, size_t count, const int64_t* const* col_vals,
    const uint64_t* const* col_nulls, const uint8_t* state_buf,
    const uint32_t* mapping, size_t offset, const uint32_t* multiplicities,
    JitInt64Kernels::GroupedAggEncoding encoding) noexcept;
bool CheckGroupAggDenseDisjoint(
    const AggStateLayout& layout, span<const JitGroupAggSpec> specs,
    const JitInt64Kernels::GroupedAggStageArgs& args, uint64_t eff_span,
    uint32_t eff_miss_cap) noexcept;
constexpr uint8_t kAggKindMask = 0x0FU;
constexpr uint8_t kAggKindDec64 = 7U;
[[nodiscard]] constexpr platform::UInt128 Pow10U128(unsigned exp) noexcept {
  platform::UInt128 v = 1;
  for (unsigned k = 0; k < exp; ++k) v *= 10U;
  return v;
}
constexpr platform::UInt128 kNumericUnscaledBound128 =
    Pow10U128(Numeric128::kMaxPrecision);
constexpr platform::UInt128 kNumericSafePriorBound128 =
    kNumericUnscaledBound128 / 2U;
[[nodiscard]] constexpr bool IsDec64SumSpec(const JitGroupAggSpec& s) noexcept {
  return s.kind == Agg::kSumInt64 && s.meta_kind_byte == kAggKindDec64 &&
         s.polymorphic && s.needs_scale && s.needs_count;
}
[[nodiscard]] constexpr bool ReadsAggValue(JitStageAggKind kind) noexcept {
  return kind != Agg::kCountStar && kind != Agg::kCountExpr;
}
[[nodiscard]] constexpr bool IsAggExtreme(JitStageAggKind kind) noexcept {
  return kind == Agg::kMinInt64 || kind == Agg::kMaxInt64 ||
         AggStateLayout::IsDoubleExtreme(kind);
}
[[nodiscard]] constexpr platform::UInt128 AbsInt128(
    platform::Int128 v) noexcept {
  const auto uv = static_cast<platform::UInt128>(v);
  return v < 0 ? (~uv + platform::UInt128{1}) : uv;
}
[[nodiscard]] inline AggregationType StageAggToAggregationType(
    JitStageAggKind kind) noexcept {
  using enum JitStageAggKind;
  switch (kind) {
    case kCountStar:
    case kCountExpr:
      return AggregationType::kCount;
    case kSumInt64:
    case kSumDouble:
      return AggregationType::kSum;
    case kMinInt64:
    case kMinDouble:
      return AggregationType::kMin;
    case kMaxInt64:
    case kMaxDouble:
      return AggregationType::kMax;
  }
  return AggregationType::kArrayAgg;
}
[[nodiscard]] inline bool ReduceAggDecomposable(JitStageAggKind kind) noexcept {
  const AggregateTraits tr =
      GetAggregateTraits(StageAggToAggregationType(kind));
  return tr.ignores_nulls_default &&
         (tr.count_decomposable || tr.self_decomposable ||
          tr.supports_partial_mode);
}
[[nodiscard]] constexpr bool BitmapBit(const uint64_t* bm,
                                       size_t idx) noexcept {
  return bm != nullptr && ((bm[idx >> 6U] >> (idx & 63U)) & 1ULL) != 0ULL;
}
// Clamps `span` at `INT64_MAX` so `uint64_t(key) - uint64_t(base) < eff`
// cannot wrap `INT64_MIN` into range when `base` sits near `INT64_MAX`.
[[nodiscard]] constexpr uint64_t ClampDenseSpan(int64_t base,
                                                uint64_t span) noexcept {
  const uint64_t max_nonwrap =
      base == std::numeric_limits<int64_t>::min()
          ? UINT64_MAX
          : (U64(std::numeric_limits<int64_t>::max()) - U64(base)) + 1ULL;
  return span < max_nonwrap ? span : max_nonwrap;
}
struct SoaAggSlot {
  size_t off{0};
  size_t count_word{0};
  bool inline_sum{false};
  bool window_sum{false};
};
struct SoaSlotLayout {
  size_t stride{0};
  size_t num_k5b{0};
  size_t num_inl{0};
  size_t col_ptrs{0};
  bool any_nullable{false};
  bool any_dec64{false};
  bool ok{true};
};
template <typename SpecAt>
[[nodiscard]] inline SoaSlotLayout BuildSoaAggSlots(size_t count,
                                                    SpecAt&& spec_at,
                                                    uint32_t inline_mask,
                                                    SoaAggSlot* out_slots) {
  SoaSlotLayout r;
  for (size_t a = 0; a < count; ++a) {
    const JitGroupAggSpec& sp = spec_at(a);
    r.any_dec64 |= IsDec64SumSpec(sp);
    SoaAggSlot s;
    s.off = r.stride;
    if (sp.kind == Agg::kSumDouble) {
      s.count_word = 3;
      s.inline_sum = sp.lazy_exact_f64 && ((inline_mask >> a) & 1U) != 0U;
      s.window_sum = !s.inline_sum;
      ++(s.inline_sum ? r.num_inl : r.num_k5b);
      if (s.window_sum) ++r.col_ptrs;
    } else if (sp.kind == Agg::kSumInt64) {
      s.count_word = 2;
    } else if (IsAggExtreme(sp.kind)) {
      s.count_word = 1;
    } else if (ReadsAggValue(sp.kind)) {
      r.ok = false;
      return r;
    }
    r.stride += s.count_word + 1U;
    if (ReadsAggValue(sp.kind)) ++r.col_ptrs;
    if (sp.nullable && sp.kind != Agg::kCountStar) {
      r.any_nullable = true;
      ++r.col_ptrs;
    }
    if (out_slots != nullptr) out_slots[a] = s;
  }
  return r;
}
[[nodiscard]] inline uint32_t CasInlineMask(std::atomic<uint32_t>& slot,
                                            uint32_t mask) noexcept {
  uint32_t expected = 0U;
  return slot.compare_exchange_strong(expected, mask, std::memory_order_acq_rel,
                                      kAcq)
             ? mask
             : expected;
}
[[nodiscard]] inline bool AggFieldIsEmpty(const AggStateLayout& layout,
                                          const AggFieldLayout& f,
                                          const uint8_t* rec,
                                          uint64_t prior_count = 0,
                                          bool have_count = false) noexcept {
  if (f.has_tag) return (rec[f.tag_offset] & kAggKindMask) == 0U;
  if (f.has_count) {
    return (have_count
                ? prior_count
                : U64(AggStateLayout::LoadI64(rec, f.count_offset))) == 0ULL;
  }
  return !AggStateLayout::TestBit(rec, layout.non_empty_offset,
                                  f.non_empty_bit);
}
[[nodiscard]] inline bool AggFieldIsExact(const AggStateLayout& layout,
                                          const AggFieldLayout& f,
                                          const JitGroupAggSpec& sp,
                                          const uint8_t* rec) noexcept {
  if (!sp.lazy_exact_f64) return true;
  if (f.has_tag) return (rec[f.tag_offset] & kAggKindMask) == 5U;
  return AggStateLayout::TestBit(rec, layout.exact_offset, f.exact_bit);
}
[[nodiscard]] inline bool AggFieldSawNan(const AggStateLayout& layout,
                                         const AggFieldLayout& f,
                                         const uint8_t* rec) noexcept {
  if (f.has_nan_bit) {
    return AggStateLayout::TestBit(rec, layout.nan_offset, f.nan_bit);
  }
  return f.has_tag && (rec[f.tag_offset] & kAggKindMask) == 4U;
}
inline void AggFieldMarkSeen(const AggStateLayout& layout,
                             const AggFieldLayout& f, uint8_t meta_kind_byte,
                             uint8_t* rec, bool first) noexcept {
  if (f.has_tag && meta_kind_byte != 0U) {
    if (first) rec[f.tag_offset] = meta_kind_byte;
  } else if (f.needs_non_empty_bit) {
    AggStateLayout::SetBit(rec, layout.non_empty_offset, f.non_empty_bit);
  }
}
inline void AggFieldStoreInlineSum(const AggStateLayout& layout,
                                   const AggFieldLayout& f, uint8_t* rec,
                                   int64_t bits) noexcept {
  AggStateLayout::StoreI64(rec, f.value_offset, bits);
  if (f.has_tag) {
    rec[f.tag_offset] = 3U;
  } else if (f.needs_non_empty_bit) {
    AggStateLayout::SetBit(rec, layout.non_empty_offset, f.non_empty_bit);
  }
}
inline void AggFieldMarkNonEmpty(const AggStateLayout& layout,
                                 const AggFieldLayout& f,
                                 uint8_t* rec) noexcept {
  if (f.needs_non_empty_bit) {
    AggStateLayout::SetBit(rec, layout.non_empty_offset, f.non_empty_bit);
  }
}
[[nodiscard]] inline bool AggExtremeBetter(JitStageAggKind kind, int64_t cand,
                                           int64_t cur) noexcept {
  if (kind == Agg::kMinInt64) return cand < cur;
  if (kind == Agg::kMaxInt64) return cand > cur;
  const double a = std::bit_cast<double>(cand);
  const double b = std::bit_cast<double>(cur);
  return kind == Agg::kMinDouble ? (a < b) : (a > b);
}
inline void AggFieldMergeSumOrExtreme(const AggFieldLayout& f,
                                      JitStageAggKind kind, uint8_t* rec,
                                      bool first, int64_t raw_bits,
                                      platform::Int128 delta128 = 0,
                                      bool use_delta128 = false) noexcept {
  if (kind == Agg::kSumInt64) {
    const platform::Int128 prior =
        first ? platform::Int128{0} : AggStateLayout::LoadInt128(rec, f);
    const platform::Int128 d =
        use_delta128 ? delta128 : static_cast<platform::Int128>(raw_bits);
    AggStateLayout::StoreInt128(
        rec, f,
        static_cast<platform::Int128>(static_cast<platform::UInt128>(prior) +
                                      static_cast<platform::UInt128>(d)));
    return;
  }
  if (first || AggExtremeBetter(kind, raw_bits,
                                AggStateLayout::LoadI64(rec, f.value_offset))) {
    AggStateLayout::StoreI64(rec, f.value_offset, raw_bits);
  }
}

constexpr size_t kMaxPackedSimdCols = 12U;
constexpr uint32_t kMaxSimdInSets = 4U;
constexpr uint8_t kStageAbiVersion = 15;
constexpr size_t kMaxHotRemapInputs = 16;
constexpr uint32_t kPredicateCast = 1U << 24;
size_t ParseJitRowThresholdEnv(const char* name, size_t fallback) noexcept;
[[nodiscard]] int32_t ClampK5bW0(int32_t w0) noexcept;
[[nodiscard]] int32_t AutoPickW0FromDirect(const int64_t* vals,
                                           const uint64_t* nulls,
                                           const uint32_t* selection,
                                           uint64_t count,
                                           uint64_t offset = 0) noexcept;
extern std::atomic<uint64_t> g_jit_reclaim_epoch;
bool IsJitOptDisabled() noexcept;
bool CanRunAsyncJit() noexcept;
void RecordOverlapViolation() noexcept;
uint16_t PreferJitVectorWidth() noexcept;
optional<string_view> TryGetHostTargetFeaturesLE() noexcept;
constexpr uint32_t FixedSignature(ValueType lhs, ValueType rhs,
                                  ValueType result) {
  return static_cast<uint32_t>(lhs) | (static_cast<uint32_t>(rhs) << 8) |
         (static_cast<uint32_t>(result) << 16);
}
struct SignedDivMagicI64 {
  int64_t mul{};
  uint64_t shift_and_flags{};
};
[[nodiscard]] SignedDivMagicI64 ComputeSignedDivMagicI64(int64_t d) noexcept;
[[nodiscard]] inline bool FailedEpochSuppressed(uint64_t failed_ep,
                                                uint64_t cur_epoch) noexcept {
  return failed_ep == UINT64_MAX || (failed_ep != 0 && failed_ep == cur_epoch);
}
[[nodiscard]] inline bool FailedEpochSuppressed(uint64_t failed_ep) noexcept {
  return failed_ep == UINT64_MAX ||
         (failed_ep != 0 && failed_ep == g_jit_reclaim_epoch.load(kAcq));
}
[[nodiscard]] inline bool HasJitCompileBudget() noexcept {
  const auto& b = ProcessMemoryBudget::Global();
  const size_t col = b.ColumnarPoolLimit();
  const size_t lim = b.Limit();
  constexpr size_t kMin = JitCacheRegistry::kMinGlobalBudgetBytes;
  return (col == 0 || col >= kMin) && (lim == 0 || lim >= kMin);
}
[[nodiscard]] inline bool IsStatementCanceledOrExpired() noexcept {
  if (const auto* cf = ThreadStatementCancelFlag();
      cf != nullptr && cf->load(kAcq)) {
    return true;
  }
  const int64_t dl = ThreadStatementDeadlineNs();
  return dl != 0 && std::chrono::duration_cast<std::chrono::nanoseconds>(
                        Clock::now().time_since_epoch())
                            .count() >= dl;
}
inline void RecordAsyncTierSubmit() noexcept {
  if (auto* submits = ThreadStatementAsyncTierSubmits(); submits != nullptr) {
    submits->fetch_add(1, kRlx);
  }
}
inline constexpr auto kChargedBytesOf = [](const auto& m) noexcept -> size_t {
  return m ? m->ChargedBytes() : size_t{0};
};
struct KeyWriter {
  string& out;
  template <typename T>
  void B(T v) {
    out.push_back(static_cast<char>(v));
  }
  template <typename T>
  void Pod(const T& v) {
    out.append(reinterpret_cast<const char*>(&v), sizeof(T));
  }
  template <typename T>
  void Bytes(const T& seq) {
    for (const auto& v : seq) B(v);
  }
};
#ifdef TINYLAMB_HAS_LLVM
void DisableFnLoopVectorization(llvm::Function& fn);
void RecordStageOptStats(const StageOptStats& s) noexcept;
void AccumulateStageOptStats(StageOptStats& acc,
                             const StageOptStats& s) noexcept;
bool SubmitAsyncJitTask(std::function<void()> task) noexcept;
bool RegisterJitRuntimeSymbols(llvm::orc::LLJIT& jit);
#endif
}  // namespace jit_detail

using jit_detail::array;
using jit_detail::optional;
using jit_detail::OptK;
using jit_detail::pair;
using jit_detail::shared_ptr;
using jit_detail::span;
using jit_detail::StageDiagFrame;
using jit_detail::string;
using jit_detail::string_view;
using jit_detail::vector;
[[nodiscard]] std::string_view ExtractRequiredRegexLiteral(
    std::string_view pat) noexcept;
// E13: zero-alloc ASCII case-insensitive DATE_TRUNC unit parser.
enum class DatePartUnit : uint8_t {
  kOther = 0,
  kYear = 1,
  kQuarter = 2,
  kMonth = 3,
  kDay = 4,
};
[[nodiscard]] DatePartUnit ParseDatePartUnit(std::string_view unit) noexcept;
[[nodiscard]] std::optional<int64_t> TryTruncDateByUnit(
    int64_t days, DatePartUnit unit) noexcept;

struct JitInt64Kernels::Impl : std::enable_shared_from_this<Impl> {
  static OptK Wrap(shared_ptr<Impl> p, bool cache_hit) {
    return p ? OptK(JitInt64Kernels(std::move(p), cache_hit)) : std::nullopt;
  }
  enum class Variant : uint8_t {
    kHot = 0,          // Dense, no input null bitmaps (explicit SIMD)
    kWarm = 1,         // Dense, at least one input null bitmap (explicit SIMD)
    kGen = 2,          // Selected-row (scalar)
    kDenseScalar = 3,  // Dense scalar LLVM for non-SIMD derived shapes (LIKE)
  };
  static constexpr size_t kVariantCount = 4;
  [[nodiscard]] static constexpr Variant SelectVariant(
      const uint32_t* selection, bool any_input_null_bitmap) noexcept {
    if (selection != nullptr) return Variant::kGen;
    if (any_input_null_bitmap) return Variant::kWarm;
    return Variant::kHot;
  }
  struct StageRecipe {
    optional<LambScalar> filter;
    vector<LambScalar> programs;
    vector<const LambScalar*> program_ptrs;
    LambScalar::Dominance links;
    vector<vector<LambScalar::DecimalInput>> decimal_storage;
    vector<span<const LambScalar::DecimalInput>> decimal_spans;
    vector<LambScalar::DecimalInput> decimal_outputs;
    StageProgram stage_ir;
    StageOptResult filter_opt;
    vector<StageOptResult> proj_opts;
    vector<StageAggBinding> reduce_aggs;
    vector<StageGroupKeyBinding> group_keys;
    vector<StarProbeStepSpec> star_steps;
    vector<uint8_t> expr_col_sources;
    vector<uint8_t> direct_agg_sources;
    bool use_opt_facts{false};
    bool wp_all_unchecked{false};
    StageWpGuard frame_only_wp;
    uint32_t frame_only_wp_slots{0};
    uint16_t prefer_vector_width{0};

    bool is_hot_iota_filter{false};
    optional<LambScalar> hot_filter;
    StageOptResult hot_filter_opt;
    optional<LambScalar> hot_proj;
    vector<const LambScalar*> hot_proj_ptrs;
    vector<StageOptResult> hot_proj_opts;
    vector<uint32_t> hot_input_map;
    string hot_cache_key;
    // Unhoisted fallback recipe used by `RunStage` Tier C0 when `e16_slot_eqs`
    // fails on rebound unequal `kFrameSlot` literals.
    optional<LambScalar> e16_orig_filter;
    vector<LambScalar> e16_orig_programs;
    vector<const LambScalar*> e16_orig_program_ptrs;
    StageProgram e16_orig_stage_ir;

    [[nodiscard]] size_t EstimateBytes() const noexcept {
      auto vb = []<typename T>(const vector<T>& v) noexcept {
        return v.capacity() * sizeof(T);
      };
      auto lb = [&](const LambScalar& p) noexcept {
        return vb(p.code) + vb(p.outputs) + vb(p.masks) + vb(p.extra_operands) +
               vb(p.imm_words);
      };
      auto ob = [&](const optional<LambScalar>& p) noexcept {
        return p ? lb(*p) : size_t{0};
      };
      auto lvb = [&](const vector<LambScalar>& vs) noexcept {
        size_t n = vb(vs);
        for (const auto& p : vs) n += lb(p);
        return n;
      };
      auto vvb = [&]<typename T>(const vector<vector<T>>& vs) noexcept {
        size_t n = vb(vs);
        for (const auto& v : vs) n += vb(v);
        return n;
      };
      auto ovb = [&](const vector<StageOptResult>& vs) noexcept {
        size_t n = vb(vs);
        for (const auto& o : vs) n += vb(o.facts);
        return n;
      };
      return sizeof(StageRecipe) + ob(filter) + ob(hot_filter) + ob(hot_proj) +
             ob(e16_orig_filter) + lvb(e16_orig_programs) +
             vb(e16_orig_program_ptrs) + vb(hot_filter_opt.facts) +
             vb(hot_proj_ptrs) + ovb(hot_proj_opts) + vb(hot_input_map) +
             hot_cache_key.capacity() + lvb(programs) + vb(program_ptrs) +
             vvb(links.sources) + vb(links.aliases) + vvb(decimal_storage) +
             vb(decimal_spans) + vb(decimal_outputs) + vb(stage_ir.domains) +
             vb(stage_ir.ops) + vb(stage_ir.input_cols) +
             vb(stage_ir.output_slots) + vb(stage_ir.passthrough) +
             vb(stage_ir.regions) + vb(filter_opt.facts) + ovb(proj_opts) +
             vb(reduce_aggs) + vb(group_keys) + vb(star_steps) +
             vb(expr_col_sources) + vb(direct_agg_sources) +
             vb(frame_only_wp.slots) + vb(frame_only_wp.frame_slots) +
             vb(frame_only_wp.param_guards);
    }
  };
  struct StageInputSlot {
    uint32_t frame{};  // 0 = filter, 1 + i = programs[i]
    uint32_t slot{};
    bool operator<(const StageInputSlot& o) const noexcept {
      return frame != o.frame ? frame < o.frame : slot < o.slot;
    }
    bool operator==(const StageInputSlot&) const noexcept = default;
  };
  struct S8DerivedRef {
    uint32_t frame{};     // 0 = filter, 1 + i = programs[i]
    uint32_t src_slot{};  // source kFrameSlot ordinal
    uint32_t word_off{};
    LambScalar::DerivedKind kind{};
  };
  struct ShapeRef {
    uint32_t frame{};     // 0 = filter, 1 + i = programs[i]
    uint32_t src_slot{};  // source kFrameSlot ordinal
    uint32_t word_off{};
    LambScalar::DerivedKind kind{};
    bool is_str_in{};
  };
  struct DerivedShapeSpec {
    uint32_t frame{};
    uint32_t src_slot{};
    LambScalar::DerivedKind kind{};
    uint8_t shape_tag{};
  };
  static constexpr size_t kMaxShapeSpecs = 7;
  static constexpr size_t kMaxShapeRefsPerStage = 16;
  struct ShapeSlot {
    uint64_t sig{0};
    string tags;
    uint64_t (*fn)(const LambScalar::Output*, const uint32_t*, uint64_t,
                   const LambScalar::Input*, const int64_t*, uint32_t*,
                   LambStageArena*){nullptr};
#ifdef TINYLAMB_HAS_LLVM
    shared_ptr<const jit_detail::CompiledModuleHandle> jit;
#endif
  };
#ifdef TINYLAMB_HAS_LLVM
  shared_ptr<const jit_detail::CompiledModuleHandle> jit;
  array<shared_ptr<const jit_detail::CompiledModuleHandle>, kVariantCount>
      variant_jits{};
#endif
  using StageFn = uint64_t (*)(const LambScalar::Output*, const uint32_t*,
                               uint64_t, const LambScalar::Input*,
                               const int64_t*, uint32_t*, LambStageArena*);
  struct PackedColumn {
    const uint8_t* codes;
    const uint8_t* nulls;  // LE: byte-pre-shifted by null_offset >> 3.
    const uint8_t* entries;
    int64_t base;
    uint32_t first;
    uint32_t null_offset;  // LE: null_offset & 7 (0 when nulls == nullptr).
    uint64_t bytes;
  };
  using PackedFn = uint64_t (*)(const PackedColumn*, const int64_t*, uint64_t,
                                uint32_t*);
  struct ReduceK5bOut {
    int64_t l0{0};
    int64_t l1{0};
    int64_t l2{0};
    uint64_t flags{0};  // ExactF64Sum::kFlagSeen | kFlagNonNegativeZero
  };
  static_assert(sizeof(ReduceK5bOut) == 32);
  struct ReduceExecDesc {
    const LambScalar::Input* const* expr_inputs{nullptr};
    const int64_t* const* expr_literals{nullptr};
    const LambScalar::Input* filter_inputs{nullptr};
    const int64_t* filter_literals{nullptr};
    const uint32_t* selection{nullptr};
    uint8_t* state_buf{nullptr};
    ExactF64MissBuf* miss_buf{nullptr};  // null when unusable / cap == 0
    ReduceK5bOut* k5b_out{nullptr};      // [na]
    const int64_t* dvals[kMaxReduceStageAggs]{};
    const uint64_t* dnulls[kMaxReduceStageAggs]{};
    int32_t w0[kMaxReduceStageAggs]{};
  };
  // Executes a single tile [start, end) with end - start <= kWindowMaxRows.
  using ReduceFn = uint64_t (*)(const ReduceExecDesc*, uint64_t, uint64_t);
  struct FusedMissDesc {
    uint16_t* rows{nullptr};
    uint32_t* count{nullptr};
    uint64_t cap{0};
  };
  struct FusedTableDesc {
    const uint32_t* dense_gids{nullptr};
    int64_t dense_base{0};
    uint64_t dense_span{0};
    uint64_t dense_null_gid{UINT32_MAX};
    const void* buckets{nullptr};
    uint64_t bucket_mask{0};
    const int64_t* stored_keys{nullptr};
    const uint16_t* stored_key_nulls{nullptr};
  };
  struct FusedGroupAggDesc {
    const LambScalar::Input* const* expr_inputs{nullptr};  // [0]
    const int64_t* const* expr_literals{nullptr};          // [1]
    const int64_t* const* direct_key_vals{nullptr};        // [2]
    const uint64_t* const* direct_key_nulls{nullptr};      // [3]
    const int64_t* const* direct_agg_vals{nullptr};        // [4]
    const uint64_t* const* direct_agg_nulls{nullptr};      // [5]
    const uint8_t* agg_col_scales{nullptr};                // [6]
    const uint32_t* selection{nullptr};                    // [7]
    const FusedTableDesc* table{nullptr};                  // [8]
    const FusedMissDesc* miss{nullptr};                    // [9]
    const uint64_t* w0_per_agg{nullptr};                   // [10]
    const StarProbeStepRuntime* star_steps{nullptr};       // [11]
    uint64_t* out_step_hits{nullptr};                      // [12]
    uint64_t* out_step_null_rej{nullptr};                  // [13]
  };
  static_assert(sizeof(FusedGroupAggDesc) == 14 * sizeof(uint64_t));
  static_assert(sizeof(StarProbeStepRuntime) == 6 * sizeof(uint64_t));
  using FusedGroupAggFn = uint64_t (*)(const FusedGroupAggDesc*, uint64_t*,
                                       uint64_t);
  enum class FusedGroupAggVariant : uint8_t {
    kHashSoa = 0,
    kHashSoaInl = 1,
    kDenseSoa = 2,
    kDenseSoaInl = 3,
    kHashSoaNn = 4,
    kHashSoaInlNn = 5,
    kDenseSoaNn = 6,
    kDenseSoaInlNn = 7,
    kCount = 8,
  };
  static constexpr size_t kFusedGroupVariantCount =
      static_cast<size_t>(FusedGroupAggVariant::kCount);
  static constexpr const char* FusedGroupAggSymName(
      FusedGroupAggVariant v) noexcept {
    constexpr array<const char*, kFusedGroupVariantCount> kSyms{
        "tinylamb_group_agg_fused_hash",
        "tinylamb_group_agg_fused_hash_inl",
        "tinylamb_group_agg_fused_dense",
        "tinylamb_group_agg_fused_dense_inl",
        "tinylamb_group_agg_fused_hash_nn",
        "tinylamb_group_agg_fused_hash_inl_nn",
        "tinylamb_group_agg_fused_dense_nn",
        "tinylamb_group_agg_fused_dense_inl_nn",
    };
    const auto i = static_cast<size_t>(v);
    return i < kSyms.size() ? kSyms[i] : "tinylamb_group_agg_fused";
  }
  // Per-variant single-function lazy ReduceStage modules (5 variants x {3L,2L})
  // so queries only compile the exact dense/sel x non-null/nullable variant
  // actually executed (1 fn/mod instead of 3 fns / 5 copies).
  enum class ReduceVariant : uint8_t {
    kDenseHot = 0,
    kDenseWarm = 1,
    kSelHot = 2,
    kSelWarm = 3,
    kGen = 4,
    kCount = 5,
  };
  static constexpr size_t kReduceVariantCount =
      static_cast<size_t>(ReduceVariant::kCount);
  static constexpr size_t kReduceSlotCount = kReduceVariantCount * 2U;
  static constexpr size_t ReduceSlot(ReduceVariant v, bool two_limb) noexcept {
    return (two_limb ? kReduceVariantCount : 0U) + static_cast<size_t>(v);
  }
  static constexpr const char* ReduceSymName(ReduceVariant v,
                                             bool two_limb) noexcept {
    constexpr array<const char*, kReduceSlotCount> kSyms{
        "tinylamb_reduce_stage",
        "tinylamb_reduce_stage_warm",
        "tinylamb_reduce_stage_sel",
        "tinylamb_reduce_stage_sel_warm",
        "tinylamb_reduce_stage_gen",
        "tinylamb_reduce_stage_2l",
        "tinylamb_reduce_stage_2l_warm",
        "tinylamb_reduce_stage_2l_sel",
        "tinylamb_reduce_stage_2l_sel_warm",
        "tinylamb_reduce_stage_2l_gen",
    };
    const auto i = static_cast<size_t>(v);
    return i < kReduceVariantCount ? kSyms[ReduceSlot(v, two_limb)]
                                   : "tinylamb_reduce_stage";
  }
  static OptK Compile(span<const LambScalar* const> programs,
                      const LambScalar* filter,
                      span<const JitPackedLayout> layouts,
                      span<const uint8_t> input_columns,
                      LambScalar::Columns columns = {},
                      LambScalar::DecimalInputs decimal_inputs = {},
                      bool compile_on_miss = true,
                      const StageProgram* stage = nullptr,
                      const StageInputGuards* guards = nullptr,
                      span<const StageAggBinding> reduce_aggs = {},
                      span<const StageInputGuards> frame_guards = {},
                      span<const LambScalar::DecimalInput> decimal_outputs = {},
                      span<const StageGroupKeyBinding> group_keys = {},
                      span<const StarProbeStepSpec> star_steps = {},
                      span<const uint8_t> expr_col_sources = {},
                      span<const uint8_t> direct_agg_sources = {});
#ifdef TINYLAMB_HAS_LLVM
  StageFn CompileVariantUnlocked(
      Variant v, shared_ptr<const jit_detail::CompiledModuleHandle>* out_jit,
      bool* permanent_error, bool* already_charged,
      span<const DerivedShapeSpec> shape_specs = {},
      string_view shape_cache_suffix = {}, bool wp_override = false) const;
  StageFn EnsureVariant(Variant v, bool block_if_busy = false) noexcept;
  StageFn LookupOrCompileShapeVariant(
      Variant v, uint64_t sig, string_view tags,
      span<const DerivedShapeSpec> shape_specs,
      shared_ptr<const jit_detail::CompiledModuleHandle>* out_jit,
      bool* out_over_budget, bool wp_override = false) noexcept;
  ReduceFn EnsureReduceFn(ReduceVariant v, bool two_limb,
                          bool block_if_busy = false) noexcept;
  FusedGroupAggFn EnsureFusedGroupAggFn(FusedGroupAggVariant v,
                                        uint32_t inline_mask) noexcept;
  bool ScheduleReduceAsync(ReduceVariant v, bool two_limb) noexcept;
  void ScheduleVariantAsync(Variant v) noexcept;
#endif
  struct SameFrameAlias {
    uint32_t frame{};
    uint32_t slot{};
    uint32_t first_slot{};
  };
  alignas(64) array<std::atomic<StageFn>, kVariantCount> variant_fns{};
  // 0 = never failed; UINT64_MAX = permanent failure; otherwise the reclaim
  // epoch observed when a transient slab/kColumnar compile shortfall occurred.
  array<std::atomic<uint64_t>, kVariantCount> variant_failed_epoch{};
  array<std::atomic<bool>, kVariantCount> variant_in_flight{};
  std::mutex variant_mu_;
  std::mutex shape_mu_;
  std::atomic<uint8_t> shape_count_{0};
  std::atomic<bool> shape_budget_exhausted_{false};
  std::atomic<bool> shape_in_flight_{false};
  array<ShapeSlot, kMaxShapeSpecs> shape_slots_{};
  string cache_key;
  std::unique_ptr<StageRecipe> recipe;
  vector<StageInputSlot> input_slots;
  vector<S8DerivedRef> s8_derived_refs;
  vector<ShapeRef> shape_refs;
  vector<std::pair<uint32_t, uint32_t>> e16_slot_eqs;
  vector<LambScalar::Dominance::Alias> aliases;
  vector<SameFrameAlias> same_frame_aliases;
  PackedFn packed_selection{};
  array<std::atomic<ReduceFn>, kReduceSlotCount> reduce_fns{};
  array<std::atomic<uint64_t>, kReduceSlotCount> reduce_failed_epoch{};
  array<std::atomic<bool>, kReduceSlotCount> reduce_in_flight{};
  array<std::atomic<uint8_t>, kReduceSlotCount> reduce_submit_retries{};
#ifdef TINYLAMB_HAS_LLVM
  array<shared_ptr<const jit_detail::CompiledModuleHandle>, kReduceSlotCount>
      reduce_jits{};
  array<shared_ptr<const jit_detail::CompiledModuleHandle>,
        kFusedGroupVariantCount>
      fused_group_jits{};
#endif
  array<std::atomic<FusedGroupAggFn>, kFusedGroupVariantCount>
      fused_group_fns{};
  array<std::atomic<uint64_t>, kFusedGroupVariantCount>
      fused_group_failed_epoch{};
  array<std::atomic<uint32_t>, 2> fused_group_inl_mask{};
  vector<StageGroupKeyBinding> fused_group_keys;
  vector<StarProbeStepSpec> fused_star_steps;
  size_t fused_soa_stride{0};
  bool is_fused_grouped{false};
  bool fused_grouped_any_dec64{false};
  vector<StageAggBinding> reduce_aggs;
  AggStateLayout reduce_layout;
  size_t reduce_expr_count{0};
  bool is_reduce{false};
  bool reduce_all_sum_double{false};
  bool reduce_any_sum_double{false};
  bool reduce_default_two_limb{false};
  bool reduce_can_simd_sel{false};
  array<JitPackedLayout, kMaxJitCols> layouts{};
  size_t column_count{};
  size_t cache_charged_bytes{};
  unsigned simd_width{};
  bool is_stage{};
  LambScalar::Bindings filter_bindings{};
  bool needs_arena{};
  ProcessMemoryCharge output_charge{MemoryPoolKind::kColumnar};
  vector<LambScalar::Bindings> output_bindings;
  vector<LambScalar::DecimalInput> decimal_outputs;
  StageDiagFrame diag_filter;
  vector<StageDiagFrame> diag_frames;
  // Packs secondary input pointers, offset, and flags so grouped-agg entry
  // points take only 4 register arguments (zero stack arguments).
  struct GroupAggDesc {
    const int64_t* const* values{nullptr};
    const uint64_t* const* nulls{nullptr};
    const uint32_t* mapping{nullptr};
    const uint32_t* weights{nullptr};
    uint64_t offset{0};
    uint64_t flags{0};
    const uint8_t* col_scales{nullptr};
    uint64_t* undo_buf{nullptr};
    // Optional `[used, row...]` list where row-atomic kernels queue rows that
    // need scalar fallback instead of stopping at the first one.
    uint64_t* fallback{nullptr};
  };
  static_assert(sizeof(GroupAggDesc) == 72 &&
                offsetof(GroupAggDesc, values) == 0 &&
                offsetof(GroupAggDesc, nulls) == 8 &&
                offsetof(GroupAggDesc, mapping) == 16 &&
                offsetof(GroupAggDesc, weights) == 24 &&
                offsetof(GroupAggDesc, offset) == 32 &&
                offsetof(GroupAggDesc, flags) == 40 &&
                offsetof(GroupAggDesc, col_scales) == 48 &&
                offsetof(GroupAggDesc, undo_buf) == 56 &&
                offsetof(GroupAggDesc, fallback) == 64);
  static constexpr size_t kMaxFallbackRows = 64U;
  // Bounded undo log backing tile-split lazy-exact `SUM(DOUBLE)` loops:
  // `[gid, old_val, old_hdr_or_tag, old_cnt]` per committed valid row.
  static constexpr size_t kLazyUndoRows = 256U;
  static constexpr size_t kMaxTileLazySums = 4U;
  static constexpr size_t kLazyUndoWords = 4U;
  // Trailing word: tile row whose inexact TwoSum rolled the tile back (0 when
  // the tile was rejected before touching any lazy sum or failed at row 0).
  static constexpr size_t kLazyUndoFailWord =
      kMaxTileLazySums * kLazyUndoRows * kLazyUndoWords;
  static constexpr size_t kLazyUndoBufWords = kLazyUndoFailWord + 1U;
  // Mirrors `GroupAggDesc` (identical `[0, 48)` prefix) with 1-pass K2
  // `DenseArray` lookup fields and cold-BB-only L11 `miss_rows` fields.
  struct GroupAggDenseDesc {
    const int64_t* const* values{nullptr};
    const uint64_t* const* nulls{nullptr};
    const uint32_t* mapping{nullptr};
    const uint32_t* weights{nullptr};
    uint64_t offset{0};
    uint64_t flags{0};
    const int64_t* dense_keys{nullptr};
    const uint64_t* dense_key_nulls{nullptr};
    int64_t dense_base{0};
    uint64_t dense_span{0};
    uint64_t dense_null_gid{UINT32_MAX};
    uint16_t* miss_rows{nullptr};
    uint32_t* miss_count{nullptr};
    uint64_t miss_cap{0};
    const uint8_t* col_scales{nullptr};
  };
  static_assert(sizeof(GroupAggDenseDesc) == 120 &&
                offsetof(GroupAggDenseDesc, values) == 0 &&
                offsetof(GroupAggDenseDesc, nulls) == 8 &&
                offsetof(GroupAggDenseDesc, mapping) == 16 &&
                offsetof(GroupAggDenseDesc, weights) == 24 &&
                offsetof(GroupAggDenseDesc, offset) == 32 &&
                offsetof(GroupAggDenseDesc, flags) == 40 &&
                offsetof(GroupAggDenseDesc, dense_keys) == 48 &&
                offsetof(GroupAggDenseDesc, dense_key_nulls) == 56 &&
                offsetof(GroupAggDenseDesc, dense_base) == 64 &&
                offsetof(GroupAggDenseDesc, dense_span) == 72 &&
                offsetof(GroupAggDenseDesc, dense_null_gid) == 80 &&
                offsetof(GroupAggDenseDesc, miss_rows) == 88 &&
                offsetof(GroupAggDenseDesc, miss_count) == 96 &&
                offsetof(GroupAggDenseDesc, miss_cap) == 104 &&
                offsetof(GroupAggDenseDesc, col_scales) == 112);
  static constexpr size_t kSoaMaxGroups = 256;
  static constexpr size_t kSoaTileRows = ExactF64Sum::kWindowMaxRows;
  static constexpr size_t kSoaScratchWords = 4096;
  static_assert(kSoaTileRows == 1024);
  [[nodiscard]] static constexpr size_t SoaWordsForAgg(
      JitStageAggKind kind) noexcept {
    switch (kind) {
      case JitStageAggKind::kCountStar:
      case JitStageAggKind::kCountExpr:
        return 1U;
      case JitStageAggKind::kMinInt64:
      case JitStageAggKind::kMaxInt64:
      case JitStageAggKind::kMinDouble:
      case JitStageAggKind::kMaxDouble:
        return 2U;
      case JitStageAggKind::kSumInt64:
        return 3U;
      case JitStageAggKind::kSumDouble:
        return 4U;
    }
    return 4U;
  }
  // Caller-stack-owned compact group-major SoA scratch descriptor for low/mid
  // NDV fused GroupAgg + F1 inline SIMD DenseKey HT.upsert_hit (0 LLVM
  // allocas, no intermediate `lane_buf` round-trip).
  struct GroupAggSoaDesc {
    const int64_t* const* values{nullptr};     // [0]  off 0
    const uint64_t* const* nulls{nullptr};     // [1]  off 8
    uint64_t offset{0};                        // [2]  off 16
    uint64_t num_groups{0};                    // [3]  off 24
    int64_t* soa_buf{nullptr};                 // [4]  off 32  [ng * stride]
    const uint64_t* w0_per_agg{nullptr};       // [5]  off 40  [32]
    uint32_t* tile_gids{nullptr};              // [6]  off 48  [1024]
    const int64_t* dense_keys{nullptr};        // [7]  off 56
    const uint64_t* dense_key_nulls{nullptr};  // [8]  off 64
    int64_t dense_base{0};                     // [9]  off 72
    uint64_t dense_span{0};                    // [10] off 80
    uint64_t dense_null_gid{UINT32_MAX};       // [11] off 88
    const uint8_t* col_scales{nullptr};        // [12] off 96
  };
  static_assert(sizeof(GroupAggSoaDesc) == 104 &&
                offsetof(GroupAggSoaDesc, values) == 0 &&
                offsetof(GroupAggSoaDesc, nulls) == 8 &&
                offsetof(GroupAggSoaDesc, offset) == 16 &&
                offsetof(GroupAggSoaDesc, num_groups) == 24 &&
                offsetof(GroupAggSoaDesc, soa_buf) == 32 &&
                offsetof(GroupAggSoaDesc, w0_per_agg) == 40 &&
                offsetof(GroupAggSoaDesc, tile_gids) == 48 &&
                offsetof(GroupAggSoaDesc, dense_keys) == 56 &&
                offsetof(GroupAggSoaDesc, dense_key_nulls) == 64 &&
                offsetof(GroupAggSoaDesc, dense_base) == 72 &&
                offsetof(GroupAggSoaDesc, dense_span) == 80 &&
                offsetof(GroupAggSoaDesc, dense_null_gid) == 88 &&
                offsetof(GroupAggSoaDesc, col_scales) == 96);
  enum class GroupAggVariant : uint8_t {
    kExec = 0,         // dense unweighted high-NDV multi-group
    kWeighted = 1,     // weighted runs (tinylamb_group_agg_exec_weighted_cold)
    kGen = 2,          // mapped / nullable-gid / fallback
    kSingle = 3,       // single-group SSA-PHI / K5b
    kDense = 4,        // high-NDV 1-pass K2 DenseArray
    kSoa = 5,          // Low/Mid-NDV (1 <= G <= 256) fused L1 SoA (K5b exact)
    kSoaInl = 6,       // Low/Mid-NDV fused L1 SoA with inline TwoSum support
    kDenseSoa = 7,     // F1 SIMD DenseKey HT.upsert_hit + fused L1 SoA
    kDenseSoaInl = 8,  // F1 SIMD DenseKey HT.upsert_hit + fused L1 SoA inline
  };
  static constexpr size_t kGroupAggVariantCount = 9;
  using GroupAggFn = uint64_t (*)(const uint32_t*, uint64_t,
                                  const GroupAggDesc*, uint8_t*);
  using GroupAggDenseFn = uint64_t (*)(const uint32_t*, uint64_t,
                                       const GroupAggDenseDesc*, uint8_t*);
  using GroupAggSoaFn = uint64_t (*)(const uint32_t*, uint64_t,
                                     const GroupAggSoaDesc*, uint8_t*);
  alignas(64) array<std::atomic<void*>, kGroupAggVariantCount> group_agg_fns{};
  array<std::atomic<uint64_t>, kGroupAggVariantCount> group_agg_failed_epoch{};
  std::mutex group_agg_mu_;
#ifdef TINYLAMB_HAS_LLVM
  array<shared_ptr<const jit_detail::CompiledModuleHandle>,
        kGroupAggVariantCount>
      group_agg_jits{};
  void* EnsureGroupAggVariant(GroupAggVariant v,
                              uint32_t soa_inline_mask = 0) noexcept;
#endif
  string group_agg_cache_key;
  unsigned group_agg_simd_w{0};
  uint16_t group_agg_prefer_w{0};
  bool group_agg_enable_single{false};
  AggStateLayout group_agg_layout{};
  size_t group_agg_count{0};
  size_t group_agg_soa_stride{0};
  std::atomic<uint32_t> soa_inl_mask{0};
  std::atomic<uint32_t> dense_soa_inl_mask{0};
  bool group_agg_uses_two_sum{false};
  array<JitGroupAggSpec, 32> group_agg_specs{};
  struct SortColDesc {
    const void* const* col_vals{nullptr};
    const uint64_t* const* col_nulls{nullptr};
    const uint32_t* selection{nullptr};
    uint64_t const_mask{0};
    uint64_t const_null_mask{0};
    // Fence stages only.
    uint64_t flags{0};  // bit 0: strict_less, bit 1: need_rest_on_accept
    const uint8_t* fence_key{nullptr};
    uint8_t* out_keys{nullptr};
  };
  enum class SortStageVariant : uint8_t {
    kNormCols = 0,
    kNormRows = 1,
    kFenceCols = 2,
    kCmpRows = 3,
  };
  static constexpr size_t kSortVariantCount = 4;
  using SortNormColsFn = uint64_t (*)(uint64_t, const SortColDesc*, uint8_t*);
  using SortNormRowsFn = uint64_t (*)(uint64_t, const uint8_t* const*,
                                      uint8_t*);
  using SortFenceColsFn = uint64_t (*)(uint64_t, const SortColDesc*, uint32_t*,
                                       uint8_t*);
  using SortCmpRowsFn = int32_t (*)(const uint8_t*, const uint8_t*);
  alignas(64) array<std::atomic<void*>, kSortVariantCount> sort_fns{};
  array<std::atomic<uint64_t>, kSortVariantCount> sort_failed_epoch{};
  std::mutex sort_mu_;
#ifdef TINYLAMB_HAS_LLVM
  array<shared_ptr<const jit_detail::CompiledModuleHandle>, kSortVariantCount>
      sort_jits{};
  void* EnsureSortVariant(SortStageVariant v) noexcept;
#endif
  string sort_cache_key;
  string sort_col_cache_key;
  uint16_t sort_prefer_w{0};
  SortKeyLayout sort_layout{};
  array<JitSortKeySpec, kMaxSortStageKeys> sort_specs{};
  bool filtered{};
  bool all_outputs_nonnull_hot{false};
  jit_detail::JitCompileTier tier{jit_detail::JitCompileTier::kTierB};
  std::atomic<double> compile_ms{0.0};
};

#ifdef TINYLAMB_HAS_LLVM
namespace jit_detail {
using jit_detail::IrUnit;
namespace Intr = llvm::Intrinsic;
using Attr = llvm::Attribute;
using Cmp = llvm::CmpInst;
using MR = llvm::ModRefInfo;
using BB = llvm::BasicBlock;
using LFn = llvm::Function;
using Phi = llvm::PHINode;
using Ty = llvm::Type;
using Val = llvm::Value;
using KernelImplPtr = shared_ptr<JitInt64Kernels::Impl>;
using Int64KernelCache = SingleflightJitCache<string, KernelImplPtr>;
using CompiledModPtr = shared_ptr<const jit_detail::CompiledModuleHandle>;
using HotStageCache = jit_detail::SingleflightJitCache<string, CompiledModPtr>;
using GroupAggCache = jit_detail::SingleflightJitCache<string, KernelImplPtr>;
using SortStageCache = jit_detail::SingleflightJitCache<string, KernelImplPtr>;
using SortColCache = jit_detail::SingleflightJitCache<string, CompiledModPtr>;
inline double ElapsedMs(Clock::time_point t0) noexcept {
  return std::chrono::duration<double, std::milli>(Clock::now() - t0).count();
}
inline void Br(IrUnit& u, BB* bb) { u.b.CreateBr(bb); }
inline void CBr(IrUnit& u, Val* c, BB* t, BB* f, llvm::MDNode* w = nullptr) {
  u.b.CreateCondBr(c, t, f, w);
}
inline void SetIP(IrUnit& u, BB* bb) { u.b.SetInsertPoint(bb); }
inline Val* Gep(IrUnit& u, Ty* t, Val* p, llvm::ArrayRef<Val*> idx) {
  return u.b.CreateGEP(t, p, idx);
}
inline void SetParamNonNullAlign(LFn* fn, unsigned idx, size_t align_bytes) {
  fn->addParamAttr(idx, Attr::NonNull);
  fn->addParamAttr(
      idx, Attr::getWithAlignment(fn->getContext(), llvm::Align(align_bytes)));
}
inline Val* EmitClampI64(IrUnit& u, Val* x, Val* hi) {
  Val* z = u.Sel(u.Slt(x, u.I64(0)), u.I64(0), x);
  return u.Sel(u.Sgt(z, hi), hi, z);
}
inline BB* CurBB(IrUnit& u) { return u.b.GetInsertBlock(); }
inline Val* Trunc(IrUnit& u, Val* v, Ty* t) { return u.b.CreateTrunc(v, t); }
inline Val* ZExt(IrUnit& u, Val* v, Ty* t) { return u.b.CreateZExt(v, t); }
inline Val* SExt(IrUnit& u, Val* v, Ty* t) { return u.b.CreateSExt(v, t); }
inline Val* BCast(IrUnit& u, Val* v, Ty* t) { return u.b.CreateBitCast(v, t); }
inline Val* IGep(IrUnit& u, Ty* t, Val* p, llvm::ArrayRef<Val*> idx) {
  return u.b.CreateInBoundsGEP(t, p, idx);
}
inline Ty* VecTy(Ty* t, unsigned w) { return llvm::FixedVectorType::get(t, w); }
inline Val* Splat(IrUnit& u, unsigned w, Val* v) {
  return u.b.CreateVectorSplat(w, v);
}
inline Val* IsNullP(IrUnit& u, Val* p) { return u.b.CreateIsNull(p); }
inline Val* IsNotNullP(IrUnit& u, Val* p) { return u.b.CreateIsNotNull(p); }
inline Val* Uge(IrUnit& u, Val* a, Val* b) { return u.b.CreateICmpUGE(a, b); }
inline Val* LAnd(IrUnit& u, Val* a, Val* b) {
  return u.b.CreateLogicalAnd(a, b);
}
inline Val* LOr(IrUnit& u, Val* a, Val* b) { return u.b.CreateLogicalOr(a, b); }
inline Val* AShr(IrUnit& u, Val* a, Val* b) { return u.b.CreateAShr(a, b); }
inline Val* Neg(IrUnit& u, Val* a) { return u.b.CreateNeg(a); }
inline Val* OrRed(IrUnit& u, Val* a) { return u.b.CreateOrReduce(a); }
inline Val* Ev(IrUnit& u, Val* a, unsigned i) {
  return u.b.CreateExtractValue(a, i);
}
inline Val* CInt(Ty* t, uint64_t v) { return llvm::ConstantInt::get(t, v); }
inline void Ret(IrUnit& u, Val* v) { u.b.CreateRet(v); }
inline Val* I8(IrUnit& u, uint8_t v) { return u.b.getInt8(v); }
inline Val* BFalse(IrUnit& u) { return u.b.getFalse(); }
inline Val* BTrue(IrUnit& u) { return u.b.getTrue(); }
template <typename Body>
inline void EmitIfThen(IrUnit& u, Val* cond, const char* tag, Body&& body,
                       llvm::MDNode* w = nullptr) {
  LFn* fn = CurBB(u)->getParent();
  BB* then_bb = u.BB(fn, tag);
  BB* end_bb = u.BB(fn, string(tag) + ".d");
  CBr(u, cond, then_bb, end_bb, w);
  SetIP(u, then_bb);
  body();
  BB* cur = CurBB(u);
  if (cur->empty() || !cur->back().isTerminator()) Br(u, end_bb);
  SetIP(u, end_bb);
}
template <typename TrueFn, typename FalseFn>
inline Val* EmitIfElse(IrUnit& u, Val* cond, const char* tag, TrueFn&& t_fn,
                       FalseFn&& f_fn, llvm::MDNode* w = nullptr) {
  LFn* fn = u.b.GetInsertBlock()->getParent();
  BB* tb = u.BB(fn, string(tag) + ".t");
  BB* fb = u.BB(fn, string(tag) + ".f");
  BB* mb = u.BB(fn, string(tag) + ".m");
  CBr(u, cond, tb, fb, w);
  SetIP(u, tb);
  Val* vt = t_fn();
  BB* te = u.b.GetInsertBlock();
  Br(u, mb);
  SetIP(u, fb);
  Val* vf = f_fn();
  BB* fe = u.b.GetInsertBlock();
  Br(u, mb);
  SetIP(u, mb);
  return u.Phi2(vt->getType(), vt, te, vf, fe);
}
inline Phi* EmitPhi(IrUnit& u, Ty* ty,
                    std::initializer_list<pair<Val*, BB*>> in,
                    const char* name = "") {
  auto* p = u.b.CreatePHI(ty, static_cast<unsigned>(in.size()), name);
  for (const auto& [v, bb] : in) p->addIncoming(v, bb);
  return p;
}
template <typename T>
inline llvm::GlobalVariable* EmitConstArrayGlobal(IrUnit& u, const char* name,
                                                  llvm::ArrayRef<T> data,
                                                  unsigned align = alignof(T)) {
  auto* init = llvm::ConstantDataArray::get(*u.ctx, data);
  auto* gv =
      new llvm::GlobalVariable(*u.mod, init->getType(), true,
                               llvm::GlobalValue::PrivateLinkage, init, name);
  gv->setAlignment(llvm::Align(align));
  gv->setUnnamedAddr(llvm::GlobalValue::UnnamedAddr::Global);
  return gv;
}
inline Val* EmitConstI128(IrUnit& u, platform::UInt128 v) {
  const uint64_t words[2] = {static_cast<uint64_t>(v),
                             static_cast<uint64_t>(v >> 64U)};
  return llvm::ConstantInt::get(u.i128, llvm::APInt(128, words));
}
inline Val* EmitPackI128(IrUnit& u, Val* lo, Val* hi, bool sext_hi = false) {
  Val* h = sext_hi ? u.b.CreateSExt(hi, u.i128) : u.b.CreateZExt(hi, u.i128);
  return u.Or(u.b.CreateShl(h, 64), u.b.CreateZExt(lo, u.i128));
}
inline pair<Val*, Val*> EmitUnpackI128(IrUnit& u, Val* v) {
  return {u.b.CreateTrunc(v, u.i64),
          u.b.CreateTrunc(u.b.CreateLShr(v, 64), u.i64)};
}
inline Val* EmitLaneCount(IrUnit& u, Val* mask, unsigned width) {
  if (width <= 1U) return u.Z64(mask);
  Ty* mt = u.b.getIntNTy(width);
  return u.Z64(u.b.CreateCall(u.Intrinsic(Intr::ctpop, {mt}),
                              {u.b.CreateBitCast(mask, mt)}));
}
Val* EmitHorizontalSum128(IrUnit& u, Val* lo, Val* hi, unsigned width);
Val* EmitHorizontalExtreme(IrUnit& u, JitStageAggKind kind, Val* v,
                           unsigned width);
size_t PromoteWpAllUnchecked(const LambScalar& program, StageOptResult* opt);
bool CollectInstCone(const LambScalar& program, span<const uint32_t> roots,
                     bool require_root_mask, vector<uint8_t>* seen);
Val* EmitLoadPow10I64(IrUnit& u, Val* exp_i64);
using DescRetFn = uint64_t (*)(const void*);
using DescVoidFn = void (*)(const void*);
using DescStateVoidFn = void (*)(const void*, void*);
using DescStateRetFn = uint64_t (*)(const void*, void*);
void InitializeLlvm();

template <typename FnPtr>
struct CompiledSlotResult {
  FnPtr fn{nullptr};
  CompiledModPtr handle;
  size_t charged_bytes{0};
  bool permanent_error{false};
};
template <typename Cache, typename Owner>
inline void ChargeCompiledHandle(Cache& cache, const string& key,
                                 const Owner* owner, const CompiledModPtr& pin,
                                 size_t charged_bytes) noexcept {
  if (charged_bytes == 0 || !pin || IsJitProcessExiting()) return;
  try {
    if (key.empty() || !cache.AddEntryBytes(key, owner, charged_bytes)) {
      pin->RecordOrphanBytes(charged_bytes);
    }
  } catch (...) {
    pin->RecordOrphanBytes(charged_bytes);
  }
}
template <typename FnPtr, typename CompileFn, typename Cache, typename Owner>
inline FnPtr EnsureCompiledSlot(
    std::atomic<FnPtr>& fn_slot, std::atomic<uint64_t>& failed_slot,
    CompiledModPtr& jit_slot, std::mutex& mu, bool block_if_busy,
    bool check_budget_cancel, CompileFn&& compile_fn, Cache& cache,
    const string& cache_key, const Owner* owner,
    std::atomic<double>* compile_ms = nullptr) noexcept {
  if (IsJitProcessExiting()) return nullptr;
  if (FnPtr existing = fn_slot.load(kAcq)) return existing;
  if (FailedEpochSuppressed(failed_slot.load(kAcq))) {
    return nullptr;
  }
  if (check_budget_cancel &&
      (!HasJitCompileBudget() || IsStatementCanceledOrExpired())) {
    return nullptr;
  }
  std::unique_lock lk(mu, std::defer_lock);
  if (block_if_busy) {
    lk.lock();
  } else if (!lk.try_lock()) {
    return nullptr;
  }
  if (IsJitProcessExiting()) return nullptr;
  if (FnPtr existing = fn_slot.load(kRlx)) return existing;
  const uint64_t epoch_before = g_jit_reclaim_epoch.load(kAcq);
  if (FailedEpochSuppressed(failed_slot.load(kRlx), epoch_before)) {
    return nullptr;
  }
  try {
    InitializeLlvm();
    const auto t0 = compile_ms != nullptr ? Clock::now() : Clock::time_point{};
    CompiledSlotResult<FnPtr> res = compile_fn();
    if (!res.fn || !res.handle) {
      failed_slot.store(res.permanent_error ? UINT64_MAX : epoch_before, kRel);
      return nullptr;
    }
    CompiledModPtr pin = res.charged_bytes > 0 ? res.handle : nullptr;
    jit_slot = std::move(res.handle);
    fn_slot.store(res.fn, kRel);
    failed_slot.store(0, kRel);
    if (compile_ms != nullptr) {
      compile_ms->store(compile_ms->load(kRlx) + ElapsedMs(t0), kRlx);
    }
    lk.unlock();
    ChargeCompiledHandle(cache, cache_key, owner, pin, res.charged_bytes);
    return res.fn;
  } catch (...) {
    failed_slot.store(UINT64_MAX, kRel);
    return nullptr;
  }
}
enum class AsyncScheduleStatus : uint8_t {
  kBlocked,
  kReady,
  kInFlight,
  kSubmitted,
  kSubmitFailed,
};
template <typename FnPtr, typename Owner, typename RunFn>
inline AsyncScheduleStatus TryScheduleAsyncSlot(
    std::atomic<FnPtr>& fn_slot, std::atomic<uint64_t>& failed_slot,
    std::atomic<bool>& in_flight_slot, const std::weak_ptr<Owner>& weak,
    bool check_exiting, RunFn&& run_fn,
    uint64_t* out_epoch = nullptr) noexcept {
  if (check_exiting && IsJitProcessExiting()) {
    return AsyncScheduleStatus::kBlocked;
  }
  if (fn_slot.load(kAcq) != nullptr) {
    return AsyncScheduleStatus::kReady;
  }
  const uint64_t epoch = g_jit_reclaim_epoch.load(kAcq);
  SetOpt(out_epoch, epoch);
  if (FailedEpochSuppressed(failed_slot.load(kAcq), epoch) ||
      !HasJitCompileBudget() || IsStatementCanceledOrExpired()) {
    return AsyncScheduleStatus::kBlocked;
  }
  if (in_flight_slot.exchange(true, std::memory_order_acq_rel)) {
    return AsyncScheduleStatus::kInFlight;
  }
  if (fn_slot.load(kAcq) != nullptr) {
    in_flight_slot.store(false, kRel);
    return AsyncScheduleStatus::kReady;
  }
  shared_ptr<Owner> self = weak.lock();
  if (!self) {
    in_flight_slot.store(false, kRel);
    return AsyncScheduleStatus::kBlocked;
  }
  bool submitted = false;
  try {
    submitted =
        SubmitAsyncJitTask([self = std::move(self), &in_flight_slot,
                            run = std::forward<RunFn>(run_fn)]() noexcept {
          if (!IsJitProcessExiting()) run(*self);
          in_flight_slot.store(false, kRel);
        });
  } catch (...) {
    submitted = false;
  }
  if (submitted) {
    RecordAsyncTierSubmit();
    return AsyncScheduleStatus::kSubmitted;
  }
  in_flight_slot.store(false, kRel);
  return AsyncScheduleStatus::kSubmitFailed;
}

Int64KernelCache& Int64KernelsCache();
HotStageCache& HotStageCacheInst();
GroupAggCache& GroupAggCacheInst();
SortStageCache& SortStageCacheInst();
SortColCache& SortColCacheInst();
SortColCache& GroupAggExecCacheInst();
inline optional<Cmp::Predicate> CmpPred(BO op) noexcept {
  using P = llvm::CmpInst;
  static constexpr array<P::Predicate, 6> kP{P::ICMP_EQ,  P::ICMP_NE,
                                             P::ICMP_SLT, P::ICMP_SLE,
                                             P::ICMP_SGT, P::ICMP_SGE};
  return IsComparison(op) ? optional(kP[static_cast<size_t>(op) -
                                        static_cast<size_t>(BO::kEquals)])
                          : std::nullopt;
}
inline optional<Cmp::Predicate> UCmpPred(BO op) noexcept {
  using P = llvm::CmpInst;
  static constexpr array<P::Predicate, 6> kP{P::ICMP_EQ,  P::ICMP_NE,
                                             P::ICMP_ULT, P::ICMP_ULE,
                                             P::ICMP_UGT, P::ICMP_UGE};
  return IsComparison(op) ? optional(kP[static_cast<size_t>(op) -
                                        static_cast<size_t>(BO::kEquals)])
                          : std::nullopt;
}
inline pair<Val*, Val*> EmitOvf(IrUnit& u, Intr::ID id, Val* a, Val* b) {
  auto* p = u.b.CreateCall(u.Intrinsic(id, {a->getType()}), {a, b});
  return {u.b.CreateExtractValue(p, 0), u.b.CreateExtractValue(p, 1)};
}
struct SsaLane {
  // Scalar i64/i1, or `<W x iN>`/`<W x i1>` for a W-lane group (U4d). A DOUBLE
  // payload may also be carried in its floating type.
  Val *bits{nullptr}, *is_null{nullptr};
  bool is_double{false};
  SsaLane() = default;
  SsaLane(Val* b, Val* n, bool dbl = false) noexcept
      : bits(b), is_null(n), is_double(dbl) {}
};
inline size_t StageOutputCount(span<const LambScalar* const> programs) {
  return programs.size() == 1 && !programs.front()->outputs.empty()
             ? programs.front()->outputs.size()
             : programs.size();
}
// C14/M8: fixed-size, zero-allocation soft per-stage specialization cap (at
// most 8 versions per base stage: 1 unguarded general + up to 7 guarded/shaped
// versions; 1 of the 7 specialized counts is held back until a C14
// all-unchecked WP-satisfied version is admitted so partial-guard churn cannot
// starve it). Direct-mapped across 512 buckets, so a hash-bucket collision
// evicts the prior stage's counter (making the cap soft; the global
// SingleflightJitCache entry/byte cap remains hard). Cleared via `try_to_lock`
// on `JitCacheRegistry::Reclaim`.
class StageVersionBudget {
 public:
  static constexpr size_t kMaxVersionsPerStage = 8;
  static constexpr size_t kMaxSpecialized = kMaxVersionsPerStage - 1;
  static constexpr size_t kBuckets = 512;

  static StageVersionBudget& Global() {
    // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
    static auto* const inst = new StageVersionBudget();
    return *inst;
  }

  [[nodiscard]] bool TryAdmit(uint64_t base_hash, uint64_t spec_hash,
                              bool is_all_unchecked) noexcept {
    std::scoped_lock lk(mu_);
    Slot& s = slots_[base_hash & (kBuckets - 1U)];
    if (s.base_hash != base_hash || s.count == 0) {
      s.base_hash = base_hash;
      s.count = 1;
      s.has_all_unchecked = is_all_unchecked;
      s.versions[0] = spec_hash;
      return true;
    }
    for (uint8_t i = 0; i < s.count; ++i) {
      if (s.versions[i] == spec_hash) return true;
    }
    // Keep 1 of the 7 specialized slots reserved for the all-unchecked version
    // until it arrives so partial-guard churn cannot starve it.
    const size_t limit = (!is_all_unchecked && !s.has_all_unchecked)
                             ? (kMaxSpecialized - 1U)
                             : kMaxSpecialized;
    if (s.count >= limit) return false;
    s.versions[s.count++] = spec_hash;
    if (is_all_unchecked) s.has_all_unchecked = true;
    return true;
  }

 private:
  struct Slot {
    uint64_t base_hash{0};
    array<uint64_t, kMaxSpecialized> versions{};
    uint8_t count{0};
    bool has_all_unchecked{false};
  };

  StageVersionBudget() {
    JitCacheRegistry::Global().RegisterCache(
        [this](size_t, JitCacheRegistry::Mode) -> size_t {
          std::unique_lock lk(mu_, std::try_to_lock);
          if (!lk.owns_lock()) return 0;
          for (Slot& s : slots_) {
            s.count = 0;
            s.has_all_unchecked = false;
          }
          return 0;
        });
  }

  std::mutex mu_;
  array<Slot, kBuckets> slots_{};
};
// Shared per-lane-group SSA environment threaded through `EmitRegion` and
// `EmitRegionOp` across scalar/SIMD, encoded, probe, and grouped-agg emitters.
struct RegionValueEnv {
  unsigned width{1};
  Val* lane{nullptr};
  Val* row{nullptr};
  Val* live{nullptr};
  Val* key{nullptr};
  Val* is_null{nullptr};
  Val* hash{nullptr};
  Val* head{nullptr};
  Val* gid{nullptr};
  Val* group_ptr{nullptr};
  Val* key_null_mask{nullptr};
  vector<Val*> state;
  vector<Val*> keys;
  vector<Val*> row_for_src;
  vector<Val*> vnulls;
  BB* cont_bb{nullptr};
  BB* miss_bb{nullptr};
  BB* bail_bb{nullptr};
};
struct NoRegionBegin {
  void operator()(RegionValueEnv&) const noexcept {}
};
struct NoRegionOp {
  void operator()(const StageProgram::Op&, RegionValueEnv&) const noexcept {}
};
struct DefaultRegionEnd {
  vector<Val*> operator()(RegionValueEnv& env) const noexcept {
    return std::move(env.state);
  }
};
// Hooks of `CodegenBuilder::EmitRegion`: `begin(env)` initializes the lane
// group after `env.{width,lane,state}` are bound, each op-family hook consumes
// and updates `env`, and `end(env)` returns the next loop-carried state.
template <typename Begin = NoRegionBegin, typename Read = NoRegionOp,
          typename Filter = NoRegionOp, typename Project = NoRegionOp,
          typename KeyPack = NoRegionOp, typename KeyNorm = NoRegionOp,
          typename Hash = NoRegionOp, typename HtProbe = NoRegionOp,
          typename HtUpsertHit = NoRegionOp,
          typename HtInsertBuild = NoRegionOp, typename TopnFence = NoRegionOp,
          typename AggUpdate = NoRegionOp, typename AggFinalize = NoRegionOp,
          typename OutStore = NoRegionOp, typename Barrier = NoRegionOp,
          typename End = DefaultRegionEnd>
struct RegionHooks {
  Begin begin{};
  Read read{};
  Filter filter{};
  Project project{};
  KeyPack key_pack{};
  KeyNorm key_norm{};
  Hash hash{};
  HtProbe ht_probe{};
  HtUpsertHit ht_upsert_hit{};
  HtInsertBuild ht_insert_build{};
  TopnFence topn_fence{};
  AggUpdate agg_update{};
  AggFinalize agg_finalize{};
  OutStore out_store{};
  Barrier barrier{};
  End end{};
};

// Emits into the current LLVM module. No independent instruction stream or
// interpreter is created between the stage declaration and llvm::IRBuilder.
struct K5bWindowState;
class CodegenBuilder {
 public:
  enum class StageVariant : uint8_t {
    kEntry = 0,
    kSingleHot = 2,
    kSingleWarm = 3,
    kSingleGen = 4,
    kPackedEdge = 5,
    kReduceDenseHot = 6,
    kReduceDenseWarm = 7,
    kReduceSelHot = 8,
    kReduceSelWarm = 9,
    kReduceGen = 10,
    kEscapeRegion = 11,
  };
  enum class GroupAggMode : uint8_t {
    kEntry = 0,
    kSingle = 1,
    kGen = 2,
    kWeighted = 3,
    kDenseKey = 4,
    kSoa = 5,
    kSoaInl = 6,
    kDenseSoa = 7,
    kDenseSoaInl = 8,
  };

  explicit CodegenBuilder(IrUnit& unit) : u(unit) {}
  bool EmitGroupedAggStage(span<const JitGroupAggSpec> specs,
                           string_view fn_name, unsigned simd_width = 0,
                           GroupAggMode mode = GroupAggMode::kEntry,
                           uint32_t soa_inline_mask = 0);
  bool EmitGroupedAggSoa(span<const JitGroupAggSpec> specs,
                         const AggStateLayout& layout, string_view fn_name,
                         unsigned simd_width, uint32_t inline_mask,
                         bool is_dense_key);
  bool EmitSingleGroupAgg(span<const JitGroupAggSpec> specs,
                          const AggStateLayout& layout, string_view fn_name,
                          unsigned simd_width);
  Val* EmitRowAtomicLazySums(span<const JitGroupAggSpec> specs,
                             const AggStateLayout& layout,
                             span<const size_t> lazy, Val* count, Val* gid_base,
                             bool is_entry, bool has_fallback,
                             vector<const Val*>* in_bases,
                             vector<const Val*>* miss_bases);
  LFn* OpenGroupAggFn(string_view name, size_t desc_bytes,
                      const AggStateLayout& layout, bool has_exact_sum,
                      bool other_writes, bool prefetches);
  // Maps `count` keys from row `offset` to `tile_gids`; false on any miss.
  Val* EmitDenseKeyUpsertHit(unsigned W, LFn* fn, Val* count, Val* offset,
                             Val* dense_gids, Val* dense_keys,
                             Val* dense_key_nulls, Val* dense_base,
                             Val* dense_span, Val* dense_null_gid,
                             Val* tile_gids);
  bool EmitSortStage(span<const JitSortKeySpec> keys,
                     const SortKeyLayout& layout,
                     JitInt64Kernels::Impl::SortStageVariant variant,
                     JitCompileTier tier = JitCompileTier::kTierA);
  bool EmitSortCompareRows(span<const JitSortKeySpec> keys);
  // Opens a kernel over a read-only descriptor and, when `state_bytes > 0`, a
  // disjoint read-modify-write state record.
  LFn* OpenDescFn(Ty* ret, string_view name, size_t desc_bytes,
                  JitCompileTier tier, size_t state_bytes = 0,
                  bool deref_state = true);
  // Appends (`row`, `build`) at cursor `n` when `keep`; returns the next
  // cursor. `build_out` is nullptr for no build column, and may be null at run
  // time when `build_optional`.
  Val* EmitAppendPair(LFn* fn, Val* keep, Ty* row_ty, Val* row, Val* rows_out,
                      Val* build, Val* build_out, bool build_optional, Val* n);
  bool EmitHtProbeStage(const StageProgram& stage, string_view fn_name,
                        JitCompileTier tier);
  bool EmitHtInsertBuildStage(const StageProgram& stage, string_view fn_name,
                              JitCompileTier tier);
  bool EmitHtProbeCompositeStage(JitHtProbeStage::Kernel kernel,
                                 string_view fn_name, JitCompileTier tier);
  bool EmitEncodedCodecKernel(JitEncodedCodecStage::Kernel kernel,
                              JitCompileTier tier);
  bool EmitWindowKernel(JitWindowStage::Kernel kernel, JitCompileTier tier,
                        uint8_t frame_slot = 0);
  bool EmitEncodedStage(const LambScalar& program,
                        span<const StageProgram::EncodedReadSpec> read_specs,
                        bool is_filter, string_view fn_name,
                        JitCompileTier tier,
                        const StageInputGuards* guards = nullptr,
                        bool wp_all_unchecked = false);
  struct StageGroupedConfig {
    span<const JitInt64Kernels::StageGroupKeyBinding> keys;
    const char* sym_name{"tinylamb_group_agg_fused"};
    bool is_dense{false};
    bool assume_nonnull{false};
    uint32_t inline_mask{0};
    span<const JitInt64Kernels::StarProbeStepSpec> star_steps{};
    span<const uint8_t> expr_col_sources{};
    span<const uint8_t> direct_agg_sources{};
  };
  void EmitBailIf(LFn* fn, Val* bad, BB* bail_bb, const char* tag);
  void EmitSoaSlotUpdate(LFn* fn, Val* group, const SoaAggSlot& sl,
                         JitStageAggKind kind, Val* valid, Val* raw,
                         const K5bWindowState* k5b, Val* k5b_meta, BB* bail_bb,
                         const char* tag);
  void EmitSoaCheckAndWindow(LFn* fn, unsigned width, const SoaAggSlot& sl,
                             JitStageAggKind kind, Val* valid, Val* raw,
                             Val* w0, BB* bail_bb, const char* ord_tag,
                             const char* win_tag, K5bWindowState* out_k5b,
                             Val** out_meta);
  void EmitMissRowAppend(LFn* fn, Val* row_idx, Val* miss_rows, Val* miss_count,
                         Val* miss_cap, BB* bail_bb, BB* cont_bb,
                         const char* tag);
  Val* EmitFlatAoS16Lookup(LFn* fn, Val* table, Val* mask, Val* key, Val* start,
                           bool check_wrap = true);
  Val* EmitHtLookupScalar(LFn* fn, StageProgram::HtLayout layout, Val* table,
                          Val* p0, Val* p1, Val* key, Val* start_hash,
                          bool inbounds = false, bool check_wrap = true);
  template <typename CostFn, typename SoloFn>
  static vector<vector<size_t>> PlanAggPointerChunks(size_t count,
                                                     size_t max_ptrs,
                                                     CostFn&& ptr_cost,
                                                     SoloFn&& is_solo) {
    vector<vector<size_t>> chunks;
    size_t cur = 0;
    for (size_t a = 0; a < count; ++a) {
      if (is_solo(a)) {
        chunks.push_back({a});
        cur = max_ptrs;
        continue;
      }
      const size_t ap = ptr_cost(a);
      if (chunks.empty() || cur + ap > max_ptrs) {
        chunks.emplace_back();
        cur = 0;
      }
      chunks.back().push_back(a);
      cur += ap;
    }
    return chunks;
  }
  void EmitSoaInitLoop(LFn* fn, Val* num_groups, Val* soa_buf, Val* state_buf,
                       const AggStateLayout& layout,
                       span<const JitGroupAggSpec> specs,
                       span<const SoaAggSlot> slots, size_t stride, unsigned W);
  void EmitSoaCommitLoop(LFn* fn, Val* num_groups, Val* soa_buf, Val* state_buf,
                         const AggStateLayout& layout,
                         span<const JitGroupAggSpec> specs,
                         span<const SoaAggSlot> slots, size_t stride,
                         Val* w0_per_agg, Val* col_scales_ptr, BB* oom_bb);
  void EmitStage(
      span<const LambScalar* const> programs, const LambScalar* filter,
      span<const JitPackedLayout> layouts, span<const uint8_t> input_columns,
      const LambScalar::Dominance& links,
      LambScalar::DecimalInputs decimal_inputs, const StageProgram& stage_ir,
      unsigned simd_width = 0, bool use_opt_facts = true,
      const StageInputGuards* guards = nullptr,
      LambScalar::Columns frame_columns = {},
      StageVariant variant = StageVariant::kEntry,
      LFn* precreated_outer = nullptr, bool wp_all_unchecked = false,
      const StageOptResult* precomputed_filter_opt = nullptr,
      span<const StageOptResult> precomputed_proj_opts = {},
      span<const StageAggBinding> reduce_aggs = {},
      bool reduce_two_limb = false,
      span<const JitInt64Kernels::Impl::DerivedShapeSpec> shape_specs = {},
      uint64_t only_roots_mask = 0ULL, bool escape_has_selection = false,
      bool escape_assume_nonnull = false, bool escape_elide_nulls = false,
      span<const LambScalar::DecimalInput> decimal_outputs = {},
      const StageGroupedConfig* grouped = nullptr);

 private:
  // One loop over groups of `width` rows (W in {1, 2, 4, 8, 16, 32, 64}): the
  // loop primitive under every stage, so all share the same NUW stepping and
  // vectorizer metadata.
  template <typename BodyFn>
  vector<Val*> EmitLoopRegion(unsigned width, LFn* fn, Val* begin, Val* end,
                              llvm::ArrayRef<Val*> inits, string_view tag,
                              BodyFn&& body, bool nuw_step = true,
                              bool disable_vec_unroll = false) {
    CHECK_MSG(std::has_single_bit(width) && width <= 64U,
              "lane width must be a power of two <= 64");
    return u.ForLoop(fn, begin, end, u.I64(width), inits, nullptr, string(tag),
                     std::forward<BodyFn>(body), nuw_step, disable_vec_unroll);
  }
  template <unsigned W, typename BodyFn>
  vector<Val*> EmitLoopRegion(LFn* fn, Val* begin, Val* end,
                              llvm::ArrayRef<Val*> inits, string_view tag,
                              BodyFn&& body, bool nuw_step = true,
                              bool disable_vec_unroll = false) {
    return EmitLoopRegion(W, fn, begin, end, inits, tag,
                          std::forward<BodyFn>(body), nuw_step,
                          disable_vec_unroll);
  }

  // L5a: steps over [begin, end) in tiles of `tile_rows` rows. Calls
  // `tile_body(tile_start, tile_end, tile_len, state)`.
  template <typename TileBodyFn>
  vector<Val*> EmitTiledLoopRegion(LFn* fn, Val* begin, Val* end,
                                   uint32_t tile_rows,
                                   llvm::ArrayRef<Val*> inits, string_view tag,
                                   TileBodyFn&& tile_body,
                                   bool nuw_step = false) {
    CHECK_MSG(
        tile_rows > 0 && tile_rows % TileSizingOptions::kTileAlignRows == 0,
        "tile_rows must be a positive multiple of 64");
    return u.ForLoop(
        fn, begin, end, u.I64(tile_rows), inits, nullptr, string(tag),
        [&](Val* tile_start, const auto& st) -> vector<Val*> {
          Val* rem = u.Sub(end, tile_start);
          Val* tile_len =
              u.Sel(u.Ult(rem, u.I64(tile_rows)), rem, u.I64(tile_rows));
          Val* tile_end = u.b.CreateAdd(tile_start, tile_len, "",
                                        /*HasNUW=*/true, /*HasNSW=*/false);
          return tile_body(tile_start, tile_end, tile_len, st);
        },
        nuw_step);
  }

  // Word64 strip-mined loop over 64-aligned [begin, full_end). Calls
  // `word_body(first_row, word_index, state)`.
  template <typename WordBodyFn>
  vector<Val*> EmitWord64LoopRegion(LFn* fn, Val* begin, Val* full_end,
                                    llvm::ArrayRef<Val*> inits, string_view tag,
                                    WordBodyFn&& word_body,
                                    bool nuw_step = true) {
    return u.ForLoop(
        fn, begin, full_end, u.I64(64), inits, nullptr, string(tag),
        [&](Val* blk, const auto& st) -> vector<Val*> {
          Val* word_idx = u.LShr(blk, u.I64(6));
          return word_body(blk, word_idx, st);
        },
        nuw_step);
  }

  // P1-1 (U4d) region walker: emits `ops` as one loop of `width`-lane groups
  // over [begin, end), threading one shared `RegionValueEnv` through every op.
  template <typename Hooks>
  vector<Val*> EmitRegion(unsigned width, LFn* fn,
                          span<const StageProgram::Op> ops, Val* begin,
                          Val* end, llvm::ArrayRef<Val*> inits, string_view tag,
                          Hooks&& hooks) {
    RegionValueEnv env;
    env.width = width;
    return EmitLoopRegion(width, fn, begin, end, inits, tag,
                          [&](Val* lane, const auto& st) -> vector<Val*> {
                            env.lane = lane;
                            env.state.assign(st.begin(), st.end());
                            hooks.begin(env);
                            for (const StageProgram::Op& op : ops) {
                              EmitRegionOp(op, env, hooks);
                            }
                            return hooks.end(env);
                          });
  }
  template <typename Hooks>
  vector<Val*> EmitRegion(unsigned width, LFn* fn, const StageProgram& stage,
                          uint32_t op_begin, uint32_t op_end, Val* begin,
                          Val* end, llvm::ArrayRef<Val*> inits, string_view tag,
                          Hooks&& hooks) {
    const span<const StageProgram::Op> ops(stage.ops.data() + op_begin,
                                           op_end - op_begin);
    return EmitRegion(width, fn, ops, begin, end, inits, tag,
                      std::forward<Hooks>(hooks));
  }
  template <typename Hooks>
  static void EmitRegionOp(const StageProgram::Op& op, RegionValueEnv& env,
                           Hooks& hooks) {
    using enum StageProgram::OpKind;
    switch (op.kind) {
      case kScanCol:
      case kConst:
      case kDecode:
      case kGather:
        hooks.read(op, env);
        return;
      case kFilter:
        hooks.filter(op, env);
        return;
      case kProject:
        hooks.project(op, env);
        return;
      case kKeyPack:
        hooks.key_pack(op, env);
        return;
      case kKeyNorm:
        hooks.key_norm(op, env);
        return;
      case kHash:
        hooks.hash(op, env);
        return;
      case kHtProbe:
        hooks.ht_probe(op, env);
        return;
      case kHtUpsertHit:
        hooks.ht_upsert_hit(op, env);
        return;
      case kHtInsertBuild:
        hooks.ht_insert_build(op, env);
        return;
      case kTopnFence:
        hooks.topn_fence(op, env);
        return;
      case kAggUpdate:
        hooks.agg_update(op, env);
        return;
      case kAggFinalize:
        hooks.agg_finalize(op, env);
        return;
      case kOutStore:
        hooks.out_store(op, env);
        return;
      case kErrorBarrier:
        hooks.barrier(op, env);
        return;
      case kCompact:
      case kCallTile:
        return;
      case kMaskOp:
      case kRfApply:
      case kCallRow:
      case kDomainWeight:
      case kDomainExpand:
      case kRfInsert:
      case kTopnOffer:
      case kSwcScatter:
      case kGuardAssume:
        CHECK_MSG(false, "StageProgram op has no region lowering");
        return;
    }
  }

 public:
  struct AliasTag {
    llvm::MDNode* scope;
    llvm::MDNode* noalias;
  };

  // C10: one tag per name, each in its own scope and noalias to every other.
  static vector<AliasTag> DisjointTags(IrUnit& u, llvm::StringRef domain_name,
                                       span<const string> names,
                                       vector<llvm::Metadata*>* scopes_out) {
    llvm::MDBuilder mdb(*u.ctx);
    auto* domain = mdb.createAliasScopeDomain(domain_name);
    vector<llvm::Metadata*> scopes;
    for (const string& name : names)
      scopes.push_back(mdb.createAliasScope(name, domain));
    vector<AliasTag> tags;
    for (size_t i = 0; i < scopes.size(); ++i) {
      vector<llvm::Metadata*> others = scopes;
      others.erase(others.begin() + static_cast<ptrdiff_t>(i));
      tags.push_back({llvm::MDNode::get(*u.ctx, {scopes[i]}),
                      llvm::MDNode::get(*u.ctx, others)});
    }
    if (scopes_out != nullptr) *scopes_out = std::move(scopes);
    return tags;
  }

  // Memory `bases` that no other group of the same function overlaps.
  struct AliasGroup {
    string_view name;
    vector<const Val*> bases;
  };
  // Tags every load/store of `fn` with the group its base pointer belongs to,
  // and exact-sum helper calls with `exact_call_group`.
  void TagDisjointMemOps(LFn* fn, llvm::StringRef domain,
                         const vector<AliasGroup>& groups,
                         optional<size_t> exact_call_group = {}) {
    vector<string> names;
    for (const auto& g : groups) names.emplace_back(g.name);
    const auto tags = DisjointTags(u, domain, names, nullptr);
    std::unordered_map<const Val*, AliasTag> bases;
    for (size_t i = 0; i < groups.size(); ++i) {
      for (const Val* p : groups[i].bases) {
        if (p != nullptr) bases.emplace(p, tags[i]);
      }
    }
    TagUntaggedMemOps(fn, bases,
                      exact_call_group ? tags[*exact_call_group] : AliasTag{});
  }

  static void TagAlias(llvm::Instruction* inst, llvm::MDNode* scope,
                       llvm::MDNode* noalias) {
    if (scope) inst->setMetadata(llvm::LLVMContext::MD_alias_scope, scope);
    if (noalias) inst->setMetadata(llvm::LLVMContext::MD_noalias, noalias);
  }

 private:

  static void TagUntaggedMemOps(
      LFn* fn, const std::unordered_map<const Val*, AliasTag>& bases,
      AliasTag exact_sum_call_tag = {}) {
    if (bases.empty() && !exact_sum_call_tag.scope &&
        !exact_sum_call_tag.noalias) {
      return;
    }
    auto strip_gep = [](const Val* p) -> const Val* {
      while (const auto* gep = llvm::dyn_cast<llvm::GEPOperator>(p)) {
        p = gep->getPointerOperand();
      }
      return p;
    };
    for (auto& bb : *fn) {
      for (auto& inst : bb) {
        if (inst.getMetadata(llvm::LLVMContext::MD_alias_scope) != nullptr ||
            inst.getMetadata(llvm::LLVMContext::MD_noalias) != nullptr) {
          continue;
        }
        const Val* ptr = nullptr;
        if (const auto* ld = llvm::dyn_cast<llvm::LoadInst>(&inst)) {
          ptr = ld->getPointerOperand();
        } else if (const auto* st = llvm::dyn_cast<llvm::StoreInst>(&inst)) {
          ptr = st->getPointerOperand();
        } else if (const auto* cb = llvm::dyn_cast<llvm::CallBase>(&inst)) {
          if (cb->getIntrinsicID() == Intr::masked_compressstore &&
              cb->arg_size() >= 2) {
            ptr = cb->getArgOperand(1);
          } else if (exact_sum_call_tag.scope || exact_sum_call_tag.noalias) {
            const LFn* callee = cb->getCalledFunction();
            if (callee && (callee->getName() == "TinylambExactAddBits" ||
                           callee->getName() == "TinylambExactAddWindow3" ||
                           callee->getName() == "TinylambExactRoundBits")) {
              TagAlias(&inst, exact_sum_call_tag.scope,
                       exact_sum_call_tag.noalias);
            }
            continue;
          } else {
            continue;
          }
        } else {
          continue;
        }
        if (const auto it = bases.find(strip_gep(ptr)); it != bases.end()) {
          TagAlias(&inst, it->second.scope, it->second.noalias);
        }
      }
    }
  }

  Val* PhysicalRow(Val* rows, Val* lane, llvm::MDNode* scope = nullptr,
                   llvm::MDNode* noalias = nullptr, bool inbounds = false) {
    if (!rows) return lane;
    auto* ld = u.LoadAt(u.i32, rows, lane, 0, inbounds);
    TagAlias(ld, scope, noalias);
    return u.Z64(ld);
  }

  // With `rotate`, the bit is found without `physical & 63`, which scalar loops
  // short of registers would otherwise keep live between their NULL tests.
  Val* IsNull(Val* bitmap, Val* physical, llvm::MDNode* scope = nullptr,
              llvm::MDNode* noalias = nullptr, bool inbounds = false,
              bool rotate = false) {
    auto* word =
        u.LoadAt(u.i64, bitmap, u.LShr(physical, u.I64(6)), 0, inbounds);
    TagAlias(word, scope, noalias);
    Val* bit = rotate ? u.b.CreateCall(u.Intrinsic(Intr::fshr, {u.i64}),
                                       {word, word, physical})
                      : u.LShr(word, u.And(physical, u.I64(63)));
    return u.b.CreateTrunc(bit, u.i1);
  }

  // `&(record->*member)`.
  template <typename Record, typename T>
  Val* FieldPtr(Val* record, T Record::* member) {
    static const Record layout{};
    const auto off = static_cast<uint64_t>(
        reinterpret_cast<const std::byte*>(&(layout.*member)) -
        reinterpret_cast<const std::byte*>(&layout));
    return u.b.CreateInBoundsGEP(u.i8, record, u.I64(off));
  }
  // Loads `record->*member` as a pointer or an integer of the member's width.
  template <typename Record, typename T>
  Val* DescField(Val* record, T Record::* member) {
    Ty* ty = std::is_pointer_v<T> ? u.ptr : u.b.getIntNTy(sizeof(T) * 8U);
    return u.Load(ty, FieldPtr(record, member), alignof(T));
  }

 public:
  // `width` consecutive elements from `base[index]`.
  Val* EmitLaneLoad(unsigned width, Ty* elem, Val* base, Val* index) {
    if (width == 1U) return u.LoadAt(elem, base, index);
    return u.b.CreateAlignedLoad(
        llvm::FixedVectorType::get(elem, width),
        u.b.CreateInBoundsGEP(elem, base, index),
        llvm::Align(elem->isPointerTy() ? alignof(void*)
                                        : elem->getScalarSizeInBits() / 8U));
  }

  // NULL bits of `width` rows from `row`, which may straddle a bitmap word.
  // With `maybe_absent`, a null `bitmap` means no NULLs.
  Val* EmitLaneNulls(unsigned width, Val* bitmap, Val* row,
                     bool maybe_absent = false) {
    if (maybe_absent) {
      return u.IfElse(
          u.b.CreateIsNull(bitmap), "nulls.no",
          [&]() -> Val* {
            return width == 1U ? static_cast<Val*>(BFalse(u))
                               : u.b.CreateVectorSplat(width, BFalse(u));
          },
          [&]() -> Val* { return EmitLaneNulls(width, bitmap, row); });
    }
    if (width == 1U) return IsNull(bitmap, row);
    Val* word = u.LShr(row, u.I64(6));
    Val* bit = u.And(row, u.I64(63));
    Val* lo = u.LoadAt(u.i64, bitmap, word);
    Val* hi = u.IfElse(
        u.Sgt(bit, u.I64(64U - width)), "nulls.hi",
        [&]() -> Val* {
          return u.LoadAt(u.i64, bitmap, u.Add(word, u.I64(1)));
        },
        [&]() -> Val* { return u.I64(0); });
    Val* bits = u.b.CreateCall(u.Intrinsic(Intr::fshr, {u.i64}), {hi, lo, bit});
    return u.b.CreateBitCast(u.b.CreateTrunc(bits, u.b.getIntNTy(width)),
                             llvm::FixedVectorType::get(u.i1, width));
  }

  IrUnit& u;
};
// Consumes `StageProgram::regions` produced by `PlanStageRegions` (D2: 7-Cut
// Quantitative ROF Fission) so `Compile` and `EmitStage` execute planned
// `tile_rows`, Cut 2 selectivity compaction, Cut 3 Opaque/CallEscape root
// fission, and Cut 6 L19 vertical slicing uniformly.
struct StageRegionExecPlan {
  uint32_t tile_rows{TileSizingOptions::kMaxNarrowTileRows};
  bool has_selectivity_cut{false};
  bool has_call_escape{false};
  uint64_t pure_root_mask{0ULL};
  uint64_t escape_root_mask{0ULL};
  MaskRepr mask_repr{MaskRepr::kBitmask};
  BranchStrategy branch_strategy{BranchStrategy::kTrapFreeSelect};
  LoadStrategy load_strategy{LoadStrategy::kContiguousBulk};
};

// (e.g. div/mod/sqrt, non-inline builtin, or deep chain) are unioned into the
// same group; cheap shared nodes are rematerialized in each consuming loop
// without an intermediate scratch buffer. Returns empty when no split applies
// (single-loop IR stays identical, and no extra cache-key bytes are needed
// because the partition is a pure function of `prog`, `opt`, and variant).
struct MultiRootProjGroup {
  vector<size_t> roots;
  vector<uint8_t> needed;
  vector<uint32_t> in_slots;
  bool unchecked{false};
};

[[nodiscard]] vector<uint8_t> ComputeRootCone(const LambScalar& program,
                                              uint64_t root_mask);
[[nodiscard]] vector<size_t> RootIndicesFromMask(size_t total_roots,
                                                 uint64_t mask);
[[nodiscard]] bool CanSinkErrorsOnCone(const LambScalar& program,
                                       span<const uint8_t> needed) noexcept;
void AnalyzeStageFrames(const LambScalar* filter,
                        span<const LambScalar* const> programs, bool packed,
                        span<const uint8_t> input_columns,
                        LambScalar::Columns frame_columns,
                        span<const StageInputGuards> frame_guards,
                        bool wp_all_unchecked, StageOptResult* filter_opt,
                        vector<StageOptResult>* proj_opts);
[[nodiscard]] StageRegionExecPlan BuildStageRegionExecPlan(
    const StageProgram& stage_ir, const LambScalar* filter,
    span<const LambScalar* const> programs,
    LambScalar::DecimalInputs decimal_inputs, bool allow_speculative_slice,
    bool is_reduce, bool packed,
    span<const LambScalar::DecimalInput> decimal_outputs = {});
void ApplyPreferVectorWidth(llvm::Module& mod, JitCompileTier tier,
                            uint16_t prefer_bits);
[[nodiscard]] bool AllProjOutputsProvenNonNullUnderNonNullInputs(
    span<const LambScalar* const> programs);
[[nodiscard]] bool IsFpRoleInput(const LambScalar& program, size_t id);
[[nodiscard]] vector<MultiRootProjGroup> BuildMultiRootProjGroups(
    const LambScalar& prog, const StageOptResult* opt, bool has_input_bms,
    bool carry_out_nulls, uint64_t only_roots_mask = 0ULL,
    size_t gpr_budget = StagePlanOptions::kDefaultMaxLiveGprs);
uint8_t PreferWidthCacheTag(uint16_t prefer_bits) noexcept;
// M12 lazy per-kernel single-function module family shared by every
// process-cached fixed kernel set (`JitHtProbeStage`, `JitWindowStage`,
// `JitEncodedCodecStage`): one cache key per (tier, opt-disabled, kernel), a
// per-(tier_opt, kernel) async single-flight latch, and a permanent-failure
// latch so a query only ever compiles the exact kernel it invokes.
using LazyKernelEmitFn = CompiledModPtr (*)(uint8_t kernel,
                                            JitCompileTier tier);
class LazyKernelFamily {
 public:
  LazyKernelFamily(span<const char* const> syms, LazyKernelEmitFn emit,
                   JitCompileTier default_tier)
      : syms_(syms),
        emit_(emit),
        default_tier_(default_tier),
        cache_(8U * syms.size(), size_t{4} << 20) {
    CHECK_MSG(!syms.empty() && syms.size() <= 32U, "invalid kernel family");
  }

  [[nodiscard]] const char* Sym(uint8_t kernel) const noexcept {
    return syms_[kernel];
  }

  // Non-compiling, non-blocking cache-hit lookup (R4b).
  [[nodiscard]] CompiledModPtr Lookup(uint8_t kernel) noexcept {
    if (!Usable(kernel)) return nullptr;
    try {
      return cache_.Lookup(Key(TierOpt(nullptr), kernel));
    } catch (...) {
      return nullptr;
    }
  }

  // Returns the pinned single-function module for `kernel`, or nullptr when
  // LLVM is unavailable, the global JIT budget is too small, compilation
  // failed, or an async M12 compile was submitted / is still in flight (the
  // caller serves the batch through its Tier C0 reference).
  [[nodiscard]] CompiledModPtr Acquire(uint8_t kernel,
                                       bool allow_async_compile) noexcept {
    if (!Usable(kernel)) return nullptr;
    try {
      JitCompileTier tier = default_tier_;
      const uint8_t tier_opt = TierOpt(&tier);
      const uint16_t key = Key(tier_opt, kernel);
      const uint32_t bit = 1U << kernel;
      if (CompiledModPtr hit = cache_.Lookup(key)) return hit;
      if ((failed_[tier_opt].load(kAcq) & bit) != 0U ||
          !HasJitCompileBudget()) {
        return nullptr;
      }
      auto compile = [this, key, tier_opt, bit, kernel,
                      tier]() -> CompiledModPtr {
        if (IsJitProcessExiting()) return nullptr;
        auto h = cache_.GetOrCompile(
            key, [this, kernel, tier] { return emit_(kernel, tier); },
            kChargedBytesOf);
        if (!h || h->Lookup<void*>(syms_[kernel]) == nullptr) {
          if (!IsJitProcessExiting()) {
            failed_[tier_opt].fetch_or(bit, std::memory_order_acq_rel);
          }
          return nullptr;
        }
        return h;
      };
      if (!CanRunAsyncJit()) return compile();
      if (!allow_async_compile) return nullptr;
      if ((inflight_[tier_opt].fetch_or(bit, std::memory_order_acq_rel) &
           bit) == 0U) {
        const bool ok =
            SubmitAsyncJitTask([this, compile, tier_opt, bit]() noexcept {
              try {
                if (!IsJitProcessExiting()) (void)compile();
              } catch (...) {
              }
              inflight_[tier_opt].fetch_and(~bit, std::memory_order_acq_rel);
            });
        if (!ok) {
          inflight_[tier_opt].fetch_and(~bit, std::memory_order_acq_rel);
        } else {
          RecordAsyncTierSubmit();
        }
      }
      return nullptr;
    } catch (...) {
      return nullptr;
    }
  }

 private:
  [[nodiscard]] bool Usable(uint8_t kernel) const noexcept {
    return kernel < syms_.size() && JitInt64Kernels::Available() &&
           !IsJitProcessExiting();
  }
  [[nodiscard]] uint8_t TierOpt(JitCompileTier* out_tier) const noexcept {
    const auto tier = ResolveJitCompileTier(default_tier_);
    if (out_tier != nullptr) *out_tier = tier;
    return static_cast<uint8_t>((static_cast<unsigned>(tier) << 1U) |
                                (IsJitOptDisabled() ? 1U : 0U));
  }
  [[nodiscard]] uint16_t Key(uint8_t tier_opt, uint8_t kernel) const noexcept {
    return static_cast<uint16_t>(tier_opt * syms_.size() + kernel);
  }

  span<const char* const> syms_;
  LazyKernelEmitFn emit_;
  JitCompileTier default_tier_;
  SingleflightJitCache<uint16_t, CompiledModPtr> cache_;
  array<std::atomic<uint32_t>, 8> inflight_{};
  array<std::atomic<uint32_t>, 8> failed_{};
};

inline bool IsByteAlignedWidth(uint8_t w) noexcept {
  return w == 8 || w == 16 || w == 32 || w == 64;
}
inline uint8_t BitUnpackSafeBytes(uint8_t w) noexcept {
  if (w == 0) return 0;
  return w <= 8 ? 2 : (w <= 32 ? 5 : 9);
}
Val* EmitBitUnpackCode(IrUnit& u, Val* packed, Val* idx, Val* total, Val* last,
                       uint8_t w, bool msb_first = false,
                       bool bounds_checked = true, bool fastlanes = false);
SsaLane EmitDictionaryLookup(IrUnit& u, Val* dict, Val* size, Val* code,
                             Val* missing, bool big_endian, Val** err_io);
Val* LaneC(const Val* like, uint64_t v);
Ty* LaneTy(const Val* like, Ty* elem);
Val* LaneB(const Val* like, bool v);
Val* LaneZ(IrUnit& u, Val* mask, const Val* like);
Val* EmitSignedMulHi64Vec(IrUnit& u, Val* a, Val* b, unsigned width);
Val* EmitSignedMulHi64(IrUnit& u, Val* a, Val* b);
Val* EmitOutside(IrUnit& u, Val* bits, int64_t lo, int64_t hi);
Val* EmitMaskCond(IrUnit& u, LambScalar::MaskOp op, const SsaLane& src,
                  Val* zero_mask);
Val* EmitNonBool(IrUnit& u, const SsaLane& l);
SsaLane EmitUnarySsa(IrUnit& u, UO op, const SsaLane& c, bool checked,
                     Val** err, bool bool_canonical = false);
SsaLane EmitDistinctSsa(IrUnit& u, BO op, const SsaLane& l, const SsaLane& r,
                        Val* equal);
// Facts about the operands of an integer/BOOL binary that let the emitter drop
// checks. All default to "unknown".
struct LaneOpFacts {
  bool checked{true};       // Overflow / zero-divisor checks required.
  bool l_canonical{false};  // BOOL payload is known to be in {0, 1}.
  bool r_canonical{false};
  bool true_only{false};       // E1: no consumer tells FALSE from NULL.
  bool shift_in_range{false};  // Shift amount is known to be in [0, 63].
  bool unsigned_lanes{false};  // C4: narrow lanes hold zero-extended values.
};

SsaLane EmitBinarySsa(IrUnit& u, BO op, const SsaLane& l, const SsaLane& r,
                      const LaneOpFacts& facts, Val** err);
SsaLane EmitUnaryDoubleSsa(IrUnit& u, UO op, const SsaLane& c);
SsaLane EmitBinaryDoubleSsa(IrUnit& u, BO op, const SsaLane& l,
                            const SsaLane& r, Val** err,
                            bool unchecked = false);
struct SliceViewIr {
  Val* length;
  Val* data;
};
SliceViewIr EmitSliceView(IrUnit& u, Val* slot, bool literal);
Val* EmitCharacterCount(IrUnit& u, SliceViewIr text);
Val* EmitAffixMatch(IrUnit& u, SliceViewIr text, SliceViewIr needle,
                    bool suffix, Val* exact = nullptr);
Val* EmitRare2ByteContainsPrefilter(IrUnit& u, SliceViewIr text, Val* b0,
                                    Val* b1, Val* off_diff, Val* min_len);
Val* EmitIsAllAsciiView(IrUnit& u, SliceViewIr text);
Val* EmitContainsExactMatch(IrUnit& u, SliceViewIr text, SliceViewIr needle,
                            Val* b0, Val* b1, Val* off_diff,
                            Val** non_ascii_out = nullptr);
Val* EmitMemcmp(IrUnit& u, Val* lhs, Val* rhs, Val* len);
Val* EmitBytesComparison(IrUnit& u, BO op, SliceViewIr left, SliceViewIr right);
Val* EmitFixedLenBytesEq(IrUnit& u, SliceViewIr var, string_view imm,
                         bool negated);
// A pre-hashed IN list (`CompiledInPhysicalView`) and the membership test of
// each of its physical layouts, for a scalar lane or `<W x i64>` alike.
struct InViewIr {
  using View = CompiledInPhysicalView;
  IrUnit& u;
  LFn* fn;
  Val* view;

  // The i64 at `byte_off`, broadcast to the lanes of `like`.
  Val* Word(size_t byte_off, const Val* like) const {
    Val* w = u.LoadAt(u.i64, view, u.I64(byte_off / 8U));
    const auto* vt = llvm::dyn_cast<llvm::FixedVectorType>(like->getType());
    return vt ? u.b.CreateVectorSplat(vt->getNumElements(), w) : w;
  }
  Val* Pointer(size_t byte_off) const {
    return u.LoadAt(u.ptr, view, u.I64(byte_off / 8U));
  }
  Val* Kind() const { return u.LoadAt(u.i64, view, u.I64(0)); }
  Val* HasNull() const {
    return u.Ne(u.LoadAt(u.i64, view, u.I64(offsetof(View, has_null) / 8U)),
                u.I64(0));
  }
  Val* InlineKeys(Val* x, Val* len) const {
    Val* count = Word(offsetof(View, mask_or_count), x);
    Val* hit = LaneB(x, false);
    for (size_t k = 0; k < View::kMaxInlineKeys; ++k) {
      Val* eq = u.And(u.Ult(LaneC(x, k), count),
                      u.Eq(x, Word(offsetof(View, inline_keys) + 8U * k, x)));
      if (len != nullptr) {
        Val* key_len =
            u.Z64(u.LoadAt(u.i8, view, u.I64(offsetof(View, inline_lens) + k)));
        if (const auto* vt =
                llvm::dyn_cast<llvm::FixedVectorType>(x->getType()))
          key_len = u.b.CreateVectorSplat(vt->getNumElements(), key_len);
        eq = u.And(eq, u.Eq(len, key_len));
      }
      hit = hit == LaneB(x, false) ? eq : u.Or(hit, eq);
    }
    return hit;
  }
  Val* InlineInts(Val* x) const { return InlineKeys(x, nullptr); }
  // Strings of at most 8 bytes; `raw8` holds bytes [0, 8).
  Val* SmallStrings(Val* len, Val* raw8) const {
    Val* eight = LaneC(len, 8);
    // Clamped so a longer string never shifts by 64 or more.
    Val* shift =
        u.Sel(u.Ult(len, eight), u.Shl(len, LaneC(len, 3)), LaneC(len, 0));
    Val* mask = u.Sel(u.Eq(len, eight), LaneC(len, ~uint64_t{0}),
                      u.Sub(u.Shl(LaneC(len, 1), shift), LaneC(len, 1)));
    return u.And(u.Ule(len, eight), InlineKeys(u.And(raw8, mask), len));
  }
  Val* Mask64(Val* x) const {
    Val* off = u.Sub(x, Word(offsetof(View, min_val), x));
    Val* in = u.Ult(off, LaneC(x, 64));
    Val* bits = u.LShr(Word(offsetof(View, mask_or_count), x),
                       u.Sel(in, off, LaneC(x, 0)));
    return u.And(in, u.Ne(u.And(bits, LaneC(x, 1)), LaneC(x, 0)));
  }
  // `load(words, index, in_span)` reads the bitset word of in-span lanes.
  template <typename Load>
  Val* Bitset(Val* x, Load&& load) const {
    Val* min = Word(offsetof(View, min_val), x);
    Val* off = u.Sub(x, min);
    Val* in = u.Ule(off, u.Sub(Word(offsetof(View, max_val), x), min));
    Val* word =
        load(Pointer(offsetof(View, bitset)), u.LShr(off, LaneC(x, 6)), in);
    return u.And(
        in, u.Ne(u.And(u.LShr(word, u.And(off, LaneC(x, 63))), LaneC(x, 1)),
                 LaneC(x, 0)));
  }
  // Frozen open-addressing table (Fmix64), scalar lanes only.
  Val* IntHash(Val* x) const {
    Val* min = Word(offsetof(View, min_val), x);
    Val* mask = Word(offsetof(View, mask_or_count), x);
    Val* in =
        u.Ule(u.Sub(x, min), u.Sub(Word(offsetof(View, max_val), x), min));
    return u.IfElse(
        in, "pin.ht",
        [&]() -> Val* {
          Val* keys = Pointer(offsetof(View, hash_keys));
          Val* occupied = Pointer(offsetof(View, hash_occupied));
          Val* h = u.Xor(x, u.LShr(x, u.I64(33)));
          h = u.Mul(h, u.I64(0xFF51AFD7ED558CCDULL));
          h = u.Mul(u.Xor(h, u.LShr(h, u.I64(33))),
                    u.I64(0xC4CEB9FE1A85EC53ULL));
          h = u.Xor(h, u.LShr(h, u.I64(33)));
          Val* start = u.And(h, mask);
          BB* pre = u.b.GetInsertBlock();
          BB* loop = u.BB(fn, "pin.htloop");
          BB* check = u.BB(fn, "pin.htcmp");
          BB* done = u.BB(fn, "pin.htdone");
          Br(u, loop);
          SetIP(u, loop);
          auto* slot = u.b.CreatePHI(u.i64, 2, "pin.idx");
          slot->addIncoming(start, pre);
          CBr(u, u.Ne(u.LoadAt(u.i8, occupied, slot), I8(u, 0)), check, done);
          SetIP(u, check);
          Val* eq = u.Eq(u.LoadAt(u.i64, keys, slot), x);
          slot->addIncoming(u.And(u.Add(slot, u.I64(1)), mask), check);
          CBr(u, eq, done, loop);
          SetIP(u, done);
          return u.Phi2(u.i1, BFalse(u), loop, BTrue(u), check);
        },
        [&]() -> Val* { return BFalse(u); });
  }
  // Runs the arm whose layout the view has at run time; `arms` are (kind, emit)
  // pairs whose results, like `fallback`'s, share one type.
  Val* Dispatch(
      std::initializer_list<pair<uint64_t, std::function<Val*()>>> arms,
      const std::function<Val*()>& fallback) const {
    BB* other = u.BB(fn, "pin.fb");
    BB* done = u.BB(fn, "pin.done");
    auto* sw =
        u.b.CreateSwitch(Kind(), other, static_cast<unsigned>(arms.size()));
    vector<pair<Val*, BB*>> results;
    auto run = [&](BB* bb, const std::function<Val*()>& emit) {
      SetIP(u, bb);
      Val* v = emit();
      results.emplace_back(v, u.b.GetInsertBlock());
      Br(u, done);
    };
    for (const auto& [kind, emit] : arms) {
      BB* bb = u.BB(fn, "pin.arm");
      sw->addCase(u.I64(kind), bb);
      run(bb, emit);
    }
    run(other, fallback);
    SetIP(u, done);
    auto* phi = u.b.CreatePHI(results.front().first->getType(),
                              static_cast<unsigned>(results.size()));
    for (const auto& [v, bb] : results) phi->addIncoming(v, bb);
    return phi;
  }
};

Val* EmitInRangeCmp(IrUnit& u, Val* x, Val* lo, Val* hi, uint8_t flags,
                    Val* one, bool is_unsigned = false);
void EmitCompressStore(IrUnit& u, LFn* fn, Val* vec, Val* dst_base, Val* cursor,
                       Val* mask, unsigned width, bool is_64,
                       string_view host_features);
SsaLane EmitCaseLut(IrUnit& u, const LambScalar::CaseLutView& h,
                    const SsaLane& key);
Val* EmitStringSliceComparison(IrUnit& u, BO op, Val* lhs_slot, Val* rhs_slot,
                               Val* lhs_ext_base = nullptr,
                               Val* rhs_ext_base = nullptr);
struct JitWordResult {
  uint64_t bits;
  uint64_t tag;
};
struct JitPtrResult {
  const void* ptr;
  uint64_t tag;
};
constexpr uint64_t kDec64CmpAlwaysFalse = 0;
constexpr uint64_t kDec64CmpAlwaysTrue = 1;
constexpr uint64_t kDec64CmpEq = 2;
constexpr uint64_t kDec64CmpNe = 3;
constexpr uint64_t kDec64CmpLe = 4;
constexpr uint64_t kDec64CmpGt = 5;
constexpr uint64_t kDec64CmpInvalid = 6;
[[nodiscard]] JitWordResult PrepareDec64CmpExact(int64_t hi, uint64_t lo,
                                                 uint64_t lit_scale,
                                                 uint64_t col_scale,
                                                 BO op) noexcept;
struct CivilPartsIr {
  Val* y{nullptr};
  Val* m{nullptr};
  Val* d{nullptr};
  Val* q{nullptr};
  Val* ord{nullptr};  // 0-based day-of-year (0..365).
};

// Neri-Schneider (2022) Euclidean Affine Functions civil_from_days over
// safe_days in [kDateMinDays - 3, kDateMaxDays + 3], for scalar and
// `<W x i64>` lanes, with zero sdiv/udiv/srem/urem.
[[nodiscard]] CivilPartsIr EmitNeriSchneiderCivil(IrUnit& u, Val* safe_i64);
[[nodiscard]] Val* EmitWeekdayMulhi(IrUnit& u, Val* safe_i64,
                                    uint32_t epoch_offset);
[[nodiscard]] Val* EmitDiv7Small(IrUnit& u, Val* v_i64);
[[nodiscard]] Val* EmitTimePartMulhi(IrUnit& u, Val* safe_ns_i64,
                                     ScalarFunctionId part);

Val* EmitLaneToF64(IrUnit& u, const SsaLane& lane);

// One civil_from_days result shared by every EXTRACT of the same DATE value
// under the same mask (E13).
struct CivilDateIr {
  Val* oob{nullptr};
  CivilPartsIr cp{};
  Val* weekday3{nullptr};
  Val* weekday4{nullptr};
};
using CivilCache = std::unordered_map<uint64_t, CivilDateIr>;

SsaLane EmitDatePartSsa(IrUnit& u, ScalarFunctionId part, bool from_time,
                        const SsaLane& c, bool in_range, uint64_t cache_key,
                        CivilCache& cache, Val** err);
SsaLane EmitFixedCastSsa(IrUnit& u, const LambScalar::Inst& inst,
                         const LambScalar::Inst& src, const SsaLane& arg,
                         bool unchecked, Val** err);
SsaLane EmitDivModByImm(IrUnit& u, bool is_mod, int64_t d, const SsaLane& l,
                        Val* en, bool nonneg, bool fits_i32, Val** err);
optional<SsaLane> EmitNumericBuiltin(IrUnit& u, ScalarFunctionId id,
                                     const SsaLane& arg, const SsaLane* right,
                                     bool floating, Val** failed,
                                     bool checked = true);
Val* EmitAppendRows(IrUnit& u, LFn* fn, Val* keep, Val* first_row,
                    Val* rows_out, Val* cursor, unsigned width,
                    string_view target_features);
Val* EmitFastLanesCodes(IrUnit& u, Val* base, Val* row, Val* bits, bool small,
                        unsigned width, llvm::MDNode* scope = nullptr,
                        llvm::MDNode* noalias = nullptr);
Val* EmitByteAlignedCodes(IrUnit& u, Val* base, Val* row, uint8_t bits,
                          unsigned width, bool swap,
                          llvm::MDNode* scope = nullptr,
                          llvm::MDNode* noalias = nullptr);
Val* EmitBitPackedCode(IrUnit& u, Val* base, Val* row, uint8_t bits,
                       bool msb_first);
Val* EmitForBpLanes(IrUnit& u, const StageProgram::EncodedReadSpec& spec,
                    Val* data, Val* ref, Val* stride, Val* row, unsigned width,
                    Ty* elem);
// Shape of one lane group of `EmitFrameLanes`.
struct LaneShape {
  unsigned width{1};
  Ty* elem{nullptr};        // Integer payload lane (i64, or narrower for C4).
  bool is_unsigned{false};  // Narrow lanes hold zero-extended values.
  bool checked{true};       // false: every op is proven exact in `elem`.
};

// DOUBLE payloads as their integer bits; integers unchanged.
inline Val* LaneBits(IrUnit& u, Val* v) {
  return v->getType()->isFPOrFPVectorTy()
             ? u.b.CreateBitCast(v, LaneTy(v, u.i64))
             : v;
}

// Evaluates the instructions `order` of an arena-free fixed-width frame (the
// payload of `kFilter` / `kProject`) on one lane group into the SSA value map
// `vals`. `input(slot)` yields a bound column, `literal(slot)` a scalar i64
// word. Returns the lanes on which an active instruction failed.
template <typename InputFn, typename LiteralFn>
Val* EmitFrameLanes(IrUnit& u, const LambScalar& program,
                    const StageOptResult& opt, span<const uint32_t> order,
                    const LaneShape& shape, InputFn&& input,
                    LiteralFn&& literal, vector<SsaLane>& vals) {
  using enum LambScalar::Kind;
  const bool vec = shape.width > 1U;
  auto lane_ty = [&](Ty* t) -> Ty* {
    return vec ? llvm::FixedVectorType::get(t, shape.width) : t;
  };
  Val* zero = llvm::Constant::getNullValue(lane_ty(shape.elem));
  Val* none = llvm::Constant::getNullValue(lane_ty(u.i1));
  Val* all = LaneB(none, true);
  Val* failed = none;
  vector<Val*> masks(program.code.size(), all);
  vals.assign(program.code.size(), SsaLane{zero, none});
  for (const uint32_t id : order) {
    const auto& inst = program.code[id];
    const uint32_t mask_id = program.MaskOf(id);
    Val* active = mask_id == LambScalar::kRootMask ? all : masks[mask_id - 1U];
    const bool fp = inst.type == VT::kDouble;
    const ScalarInstFacts* fact =
        id < opt.facts.size() ? &opt.facts[id] : nullptr;
    const bool unchecked =
        !shape.checked || (fact != nullptr && fact->unchecked != FS::kNone);
    auto canonical = [&](uint32_t c) {
      return c < opt.facts.size() && opt.facts[c].bool_canonical != FS::kNone;
    };
    // Payload of an operand in the result domain (INT64 arms promote).
    auto promoted = [&](const SsaLane& x) {
      return fp ? EmitLaneToF64(u, x) : x.bits;
    };
    auto binary = [&](BO op, Val** err) {
      const SsaLane &l = vals[inst.lhs], &r = vals[inst.rhs];
      if (fp || l.is_double || r.is_double)
        return EmitBinaryDoubleSsa(u, op, l, r, err, unchecked);
      return EmitBinarySsa(u, op, l, r,
                           {.checked = !unchecked,
                            .l_canonical = canonical(inst.lhs),
                            .r_canonical = canonical(inst.rhs),
                            .unsigned_lanes = shape.is_unsigned},
                           err);
    };
    Val* err = none;
    SsaLane out{zero, none, fp};
    switch (inst.kind) {
      case kMask:
        masks[id] = u.And(
            active, EmitMaskCond(u, inst.GetMaskOp(), vals[inst.lhs], none));
        continue;
      case kImm:
        out.bits = LaneC(zero, U64(program.imm_words[inst.lhs]));
        break;
      case kNull:
        out.is_null = all;
        break;
      case kFrameSlot: {
        Val* v = u.b.CreateTrunc(literal(inst.lhs), shape.elem);
        out.bits = vec ? u.b.CreateVectorSplat(shape.width, v) : v;
        break;
      }
      case kInput:
        out = input(inst.lhs);
        out.is_double = fp;
        break;
      case kUnary: {
        const SsaLane& c = vals[inst.lhs];
        out = c.is_double || (fp && inst.unary == UO::kMinus)
                  ? EmitUnaryDoubleSsa(u, inst.unary, c)
                  : EmitUnarySsa(u, inst.unary, c, !unchecked, &err,
                                 canonical(inst.lhs));
        break;
      }
      case kCast:
        out = EmitFixedCastSsa(u, inst, program.code[inst.lhs], vals[inst.lhs],
                               unchecked, &err);
        break;
      case kInRange: {
        const SsaLane& x = vals[inst.lhs];
        Val* hit = EmitInRangeCmp(u, x.bits, vals[program.InRangeLo(id)].bits,
                                  vals[program.InRangeHi(id)].bits,
                                  inst.InRangeFlags(), LaneC(x.bits, 1),
                                  shape.is_unsigned);
        out = {LaneZ(u, hit, x.bits), x.is_null};
        break;
      }
      case kSelect:
      case kCoalesce: {
        const bool select = inst.kind == kSelect;
        const SsaLane& c = vals[inst.lhs];
        const SsaLane& yes = select ? vals[program.SelectThen(id)] : c;
        const SsaLane& no =
            select ? vals[program.SelectElse(id)] : vals[inst.rhs];
        Val* take = u.Not(c.is_null);
        if (select) take = u.And(take, u.Ne(c.bits, LaneC(c.bits, 0)));
        out = {u.Sel(take, promoted(yes), promoted(no)),
               u.Sel(take, yes.is_null, no.is_null), fp};
        break;
      }
      case kNullIf: {
        const SsaLane& l = vals[inst.lhs];
        const BO op =
            LambScalar::IsComparisonPredicate(inst.op) ? inst.op : BO::kEquals;
        const SsaLane eq = binary(op, &err);
        out = {promoted(l),
               u.Or(l.is_null,
                    u.And(u.Not(eq.is_null), u.Ne(eq.bits, LaneC(eq.bits, 0)))),
               fp};
        break;
      }
      case kBinary:
        out = binary(inst.op, &err);
        if (inst.type == VT::kDate &&
            !(fact != nullptr && fact->date_range_check_free != FS::kNone)) {
          err = u.Or(
              err, u.And(u.Not(out.is_null),
                         EmitOutside(u, out.bits, kDateMinDays, kDateMaxDays)));
        }
        break;
      default:
        CHECK_MSG(false, "instruction not supported by EmitFrameLanes");
    }
    vals[id] = out;
    if (err != none) failed = u.Or(failed, u.And(active, err));
  }
  return failed;
}

struct K5bWindowState {
  Val *l0{}, *l1{}, *l2{}, *seen{}, *nnz{}, *oow{};
};
K5bWindowState MakeZeroK5bState(IrUnit& u, unsigned W);
K5bWindowState EmitK5bWindowStep(IrUnit& u, unsigned W, Val* bits, Val* keep,
                                 Val* w0_i64, const K5bWindowState& st,
                                 bool two_limb, bool split_oow);
K5bWindowState EmitK5bWindow3Step(IrUnit& u, unsigned W, Val* bits, Val* keep,
                                  Val* w0_i64, const K5bWindowState& st);
void EmitExactAddWindow(IrUnit& u, LFn* fn, Val* dst, Val* w0, Val* l0, Val* l1,
                        Val* l2, Val* flags, BB* oom_bb);
template <typename ReplayFn>
void EmitK5bWindow3Commit(IrUnit& u, LFn* fn, Val* dst, Val* w0_i64,
                          const K5bWindowState& s, BB* oom_bb,
                          ReplayFn&& emit_replay,
                          BB* replay_exit_bb = nullptr) {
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
  Br(u, replay_exit_bb != nullptr ? replay_exit_bb : done_bb);
  SetIP(u, chk_seen);
  CBr(u, s.seen, win_bb, done_bb);
  SetIP(u, win_bb);
  EmitExactAddWindow(u, fn, dst, w0_i64, s.l0, s.l1, s.l2, flags, oom_bb);
  Br(u, done_bb);
  SetIP(u, done_bb);
}
Val* EmitExtremeBetter(IrUnit& u, JitStageAggKind kind, Val* a, Val* b);
Val* EmitIsFiniteBits(IrUnit& u, Val* bits);
Val* EmitIsInfBits(IrUnit& u, Val* bits);
pair<Val*, Val*> EmitInlineSumStep(IrUnit& u, Val* cur, Val* x,
                                   Val* empty_or_null);
Val* EmitHashInt64(IrUnit& u, Val* k);
Val* EmitHashCombine64(IrUnit& u, Val* h1, Val* h2);
Val* EmitRecord16(IrUnit& u, Val* base, Val* index, uint64_t off = 0);
void EmitExactAdd(IrUnit& u, LFn* fn, Val* state, Val* bits, Val* valid);
llvm::CallInst* EmitCallExactAddBits(IrUnit& u, Val* state, Val* bits,
                                     bool cold = false);
void EmitPrefetch(IrUnit& u, Val* p, bool for_write, unsigned locality = 1);
// Field accessors of one packed aggregate record (`AggStateLayout`).
struct AggRecordIr {
  IrUnit& u;
  const AggStateLayout& layout;
  Val* rec;

  Val* At(uint32_t off) const { return Gep(u, u.i8, rec, u.I64(off)); }
  Val* Load64(uint32_t off) const { return u.Load(u.i64, At(off)); }
  Val* Bit(uint32_t base, uint16_t bit) const {
    return u.Ne(
        u.And(Load64(base + uint32_t{bit} / 64U * 8U), u.I64(BitOf(bit))),
        u.I64(0));
  }
  Val* Tag(const AggFieldLayout& f) const {
    return f.has_tag ? u.Load(u.i8, At(f.tag_offset)) : nullptr;
  }
  Val* TagIs(Val* tag, uint8_t kind) const {
    return u.Eq(u.And(tag, I8(u, kAggKindMask)), I8(u, kind));
  }
  Val* Empty(const AggFieldLayout& f, Val* tag, Val* count) const {
    if (tag != nullptr) return TagIs(tag, 0);
    if (f.has_count) return u.Eq(count, u.I64(0));
    return u.Not(Bit(layout.non_empty_offset, f.non_empty_bit));
  }
  Val* IsExact(const AggFieldLayout& f, Val* tag) const {
    return tag != nullptr ? TagIs(tag, 5)
                          : Bit(layout.exact_offset, f.exact_bit);
  }
  Val* SawNan(const AggFieldLayout& f, Val* tag) const {
    if (f.has_nan_bit) return Bit(layout.nan_offset, f.nan_bit);
    return tag != nullptr ? TagIs(tag, 4) : static_cast<Val*>(BFalse(u));
  }
  void MarkNonEmpty(const AggFieldLayout& f, Val* cond) const {
    if (!f.needs_non_empty_bit) return;
    Val* p = At(layout.non_empty_offset + uint32_t{f.non_empty_bit} / 64U * 8U);
    u.Store(u.Or(u.Load(u.i64, p),
                 u.Sel(cond, u.I64(BitOf(f.non_empty_bit)), u.I64(0))),
            p);
  }
  void MarkSeen(const AggFieldLayout& f, uint8_t kind, Val* tag, Val* first,
                Val* cond) const {
    if (tag != nullptr && kind != 0U) {
      u.Store(u.Sel(u.And(cond, first), I8(u, kind), tag), At(f.tag_offset));
    } else {
      MarkNonEmpty(f, cond);
    }
  }
  void StoreInlineSum(const AggFieldLayout& f, Val* bits) const {
    u.Store(bits, At(f.value_offset));
    if (f.has_tag) {
      u.Store(I8(u, 3), At(f.tag_offset));
    } else {
      MarkNonEmpty(f, BTrue(u));
    }
  }
  Val* Load128(const AggFieldLayout& f) const {
    return u.Or(
        u.b.CreateShl(u.b.CreateZExt(Load64(f.high_offset), u.i128), 64),
        u.b.CreateZExt(Load64(f.value_offset), u.i128));
  }
  void Store128(const AggFieldLayout& f, Val* total) const {
    u.Store(u.b.CreateTrunc(total, u.i64), At(f.value_offset));
    u.Store(u.b.CreateTrunc(u.b.CreateLShr(total, 64), u.i64),
            At(f.high_offset));
  }
  void StoreSumOrExtreme(const AggFieldLayout& f, const JitGroupAggSpec& spec,
                         Val* raw_or_delta, Val* valid, Val* tag, Val* first,
                         Val* scale_i8 = nullptr, bool is_delta128 = false,
                         Val* weight = nullptr) const {
    const bool cond = valid != nullptr;
    if (spec.kind == Agg::kSumInt64) {
      Val* prior = Load128(f);
      Val* delta =
          is_delta128 ? raw_or_delta : u.b.CreateSExt(raw_or_delta, u.i128);
      if (weight != nullptr) {
        delta = u.Mul(delta, u.b.CreateZExt(weight, u.i128));
      }
      Val* base = u.Sel(first, llvm::ConstantInt::get(u.i128, 0), prior);
      Val* sum = u.Add(base, delta);
      Store128(f, cond ? u.Sel(valid, sum, prior) : sum);
      if (scale_i8 != nullptr) {
        Val* set_sc = cond ? u.And(valid, first) : first;
        u.Store(u.Sel(set_sc, scale_i8, u.Load(u.i8, At(f.scale_offset))),
                At(f.scale_offset));
      }
    } else if (IsAggExtreme(spec.kind)) {
      Val* old = Load64(f.value_offset);
      Val* better = EmitExtremeBetter(u, spec.kind, raw_or_delta, old);
      Val* take =
          cond ? u.b.CreateLogicalAnd(valid, u.b.CreateLogicalOr(first, better))
               : u.Or(first, better);
      u.Store(u.Sel(take, raw_or_delta, old), At(f.value_offset));
    }
    MarkSeen(f, spec.meta_kind_byte, tag, first,
             cond ? valid : static_cast<Val*>(BTrue(u)));
  }

 private:
  static uint64_t BitOf(uint16_t bit) { return uint64_t{1} << (bit & 63U); }
};
// Per-aggregate column pointers behind a group-agg descriptor whose words 0
// and 1 are the value and NULL-bitmap pointer arrays. `Hoist` loads them once;
// otherwise every use reloads them, which keeps wide aggregate lists from
// spilling pointers.
struct AggColumnsIr {
  IrUnit& u;
  Val* desc;
  span<const JitGroupAggSpec> specs;
  vector<const Val*>& in_bases;
  vector<Val*> val{}, null{};
  // Load pointers where they are asked for: volatile keeps LICM from hoisting
  // those of every aggregate out of an outer loop at once.
  bool cold{false};

  Val* Elem(uint64_t word, size_t a, Ty* ty) const {
    auto* arr = u.LoadAt(u.ptr, desc, u.I64(word));
    in_bases.push_back(arr);
    auto* v = u.LoadAt(ty, arr, u.I64(a));
    arr->setVolatile(cold);
    v->setVolatile(cold);
    if (ty == u.ptr) in_bases.push_back(v);
    return v;
  }
  [[nodiscard]] bool HasNulls(size_t a) const {
    return specs[a].nullable && specs[a].kind != Agg::kCountStar;
  }
  void Hoist() {
    val.assign(specs.size(), nullptr);
    null.assign(specs.size(), nullptr);
    for (size_t a = 0; a < specs.size(); ++a) {
      if (HasNulls(a)) null[a] = Elem(1, a, u.ptr);
      if (ReadsAggValue(specs[a].kind)) val[a] = Elem(0, a, u.ptr);
    }
  }
  void HoistSubset(span<const size_t> indices) {
    val.assign(specs.size(), nullptr);
    null.assign(specs.size(), nullptr);
    for (const size_t a : indices) {
      if (HasNulls(a)) null[a] = Elem(1, a, u.ptr);
      if (ReadsAggValue(specs[a].kind)) val[a] = Elem(0, a, u.ptr);
    }
  }
  Val* Values(size_t a) const {
    return (val.empty() || val[a] == nullptr) ? Elem(0, a, u.ptr) : val[a];
  }
  Val* Nulls(size_t a) const {
    return (null.empty() || null[a] == nullptr) ? Elem(1, a, u.ptr) : null[a];
  }
};

}  // namespace jit_detail
#endif  // TINYLAMB_HAS_LLVM
}  // namespace tinylamb

#endif  // TINYLAMB_EXPRESSION_JIT_INTERNAL_HPP
