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
#include "type/date.hpp"
#include "type/interval.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#ifdef TINYLAMB_HAS_LLVM
#include <sys/mman.h>
#include <unistd.h>
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wcpp"
#include <llvm/ADT/STLExtras.h>
#include <llvm/ADT/SmallVector.h>
#include <llvm/Analysis/AliasAnalysis.h>
#include <llvm/Analysis/CFG.h>
#include <llvm/ExecutionEngine/JITLink/JITLinkMemoryManager.h>
#include <llvm/ExecutionEngine/Orc/Shared/AllocationActions.h>
#include <llvm/ExecutionEngine/Orc/Shared/MemoryFlags.h>
#include <llvm/IR/Constants.h>
#include <llvm/IR/GlobalVariable.h>
#include <llvm/IR/LegacyPassManager.h>
#include <llvm/IR/Operator.h>
#include <llvm/IR/Verifier.h>
#include <llvm/Passes/PassBuilder.h>
#include <llvm/Support/CodeGen.h>
#include <llvm/Support/Error.h>
#include <llvm/Support/MathExtras.h>
#include <llvm/Support/Memory.h>
#include <llvm/Support/MemoryBuffer.h>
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
  if (d < -1 && (ad & (ad - 1U)) == 0) flags |= LambScalar::kDivMagicNegPow2;
  // C8: pack 32-bit signed GM magic (Hacker's Delight 2nd ed., Fig. 10-1) into
  // bits [15..63] when d fits in signed 32-bit.
  if (d >= std::numeric_limits<int32_t>::min() &&
      d <= std::numeric_limits<int32_t>::max()) {
    constexpr uint32_t kTwo31 = uint32_t{1} << 31U;
    const auto d32 = static_cast<int32_t>(d);
    const uint32_t ud32 = std::bit_cast<uint32_t>(d32);
    const uint32_t ad32 = d32 < 0 ? (uint32_t{0} - ud32) : ud32;
    const uint32_t t32 = kTwo31 + (ud32 >> 31U);
    const uint32_t anc32 = t32 - 1U - (t32 % ad32);
    uint32_t p32 = 31U;
    uint32_t q1_32 = kTwo31 / anc32;
    uint32_t r1_32 = kTwo31 - q1_32 * anc32;
    uint32_t q2_32 = kTwo31 / ad32;
    uint32_t r2_32 = kTwo31 - q2_32 * ad32;
    uint32_t delta32 = 0;
    do {
      ++p32;
      q1_32 *= 2U;
      r1_32 *= 2U;
      if (r1_32 >= anc32) {
        ++q1_32;
        r1_32 -= anc32;
      }
      q2_32 *= 2U;
      r2_32 *= 2U;
      if (r2_32 >= ad32) {
        ++q2_32;
        r2_32 -= ad32;
      }
      delta32 = ad32 - r2_32;
    } while (q1_32 < delta32 || (q1_32 == delta32 && r1_32 == 0));
    const uint32_t mag32 = q2_32 + 1U;
    const uint32_t mul32_u = d32 < 0 ? (uint32_t{0} - mag32) : mag32;
    const int32_t mul32 = std::bit_cast<int32_t>(mul32_u);
    flags |= LambScalar::kDivMagicHasI32;
    flags |= (static_cast<uint64_t>(p32 - 32U) & 0x1FULL)
             << LambScalar::kDivMagicI32ShiftOff;
    if (d32 > 0 && mul32 < 0) flags |= LambScalar::kDivMagicI32Add;
    if (d32 < 0 && mul32 > 0) flags |= LambScalar::kDivMagicI32Sub;
    flags |= static_cast<uint64_t>(mul32_u) << LambScalar::kDivMagicI32MulOff;
  }
  return {mul, flags};
}
}  // namespace

// E11: upper bits of kLikeDesc word 1 (bits [0..1] stay err_tag so kExact and
// kPrefix keep w1 == 0 bit-for-bit).
constexpr uint64_t kLikeDescKindShift = 2U;
constexpr uint64_t kLikeDescKindSuffix = 1ULL;
constexpr uint64_t kLikeDescKindContains = 2ULL;
constexpr uint64_t kLikeDescKindAffix = 3ULL;
constexpr uint64_t kLikeDescAffixHasInterior = 1ULL << 4U;

// E11: extracts a definitely-required literal run (zero false negatives) from a
// regex pattern without alternation, flags, escapes, or grouping, failing
// closed on any syntax that RE2 might reject so errors are never swallowed.
[[nodiscard]] std::string_view ExtractRequiredRegexLiteral(
    std::string_view pat) noexcept {
  if (pat.empty() || !IsValidUtf8Text(pat)) return {};
  for (char c : pat) {
    if (c == '|' || c == '(' || c == ')' || c == '[' || c == ']' || c == '\\')
      return {};
  }
  auto parse_u1000 = [&](size_t& pos) noexcept -> std::optional<uint32_t> {
    if (pos >= pat.size() || pat[pos] < '0' || pat[pos] > '9')
      return std::nullopt;
    uint32_t val = 0;
    while (pos < pat.size() && pat[pos] >= '0' && pat[pos] <= '9') {
      val = val * 10U + static_cast<uint32_t>(pat[pos] - '0');
      if (val > 1000U) return std::nullopt;
      ++pos;
    }
    return val;
  };
  std::string_view best;
  size_t run_start = 0;
  bool prev_quantifiable = false;
  for (size_t i = 0; i <= pat.size(); ++i) {
    const bool at_end = (i == pat.size());
    const char c = at_end ? '\0' : pat[i];
    if (!at_end && (c == '?' || c == '*' || c == '+' || c == '{')) {
      if (!prev_quantifiable) return {};
      size_t run_end = i;
      if ((c == '?' || c == '*' || c == '{') && run_end > run_start)
        --run_end;  // Preceding char may repeat 0 times (or bounded in {}).
      if (run_end - run_start > best.size()) {
        best = pat.substr(run_start, run_end - run_start);
      }
      if (c == '{') {
        size_t pos = i + 1;
        const auto m = parse_u1000(pos);
        if (!m.has_value() || pos >= pat.size()) return {};
        if (pat[pos] == ',') {
          ++pos;
          if (pos >= pat.size()) return {};
          if (pat[pos] != '}') {
            const auto n = parse_u1000(pos);
            if (!n.has_value() || *n < *m || pos >= pat.size() ||
                pat[pos] != '}')
              return {};
          }
        } else if (pat[pos] != '}') {
          return {};
        }
        i = pos;
      }
      run_start = i + 1;
      prev_quantifiable = false;
      continue;
    }
    if (!at_end && c == '}') return {};
    const bool is_meta = at_end || c == '.' || c == '^' || c == '$';
    if (is_meta) {
      if (i - run_start > best.size()) {
        best = pat.substr(run_start, i - run_start);
      }
      run_start = i + 1;
      prev_quantifiable = (!at_end && c == '.');
    } else {
      prev_quantifiable = true;
    }
  }
  return best;
}

// E13: zero-alloc ASCII case-insensitive DATE_TRUNC unit parser.
enum class DatePartUnit : uint8_t {
  kOther = 0,
  kYear = 1,
  kQuarter = 2,
  kMonth = 3,
  kDay = 4,
};

[[nodiscard]] DatePartUnit ParseDatePartUnit(std::string_view unit) noexcept {
  auto eq_ci = [&](std::string_view lit) noexcept {
    if (unit.size() != lit.size()) return false;
    for (size_t i = 0; i < lit.size(); ++i) {
      char c = unit[i];
      if (c >= 'A' && c <= 'Z') c = static_cast<char>(c + ('a' - 'A'));
      if (c != lit[i]) return false;
    }
    return true;
  };
  if (eq_ci("year")) return DatePartUnit::kYear;
  if (eq_ci("quarter")) return DatePartUnit::kQuarter;
  if (eq_ci("month")) return DatePartUnit::kMonth;
  if (eq_ci("day")) return DatePartUnit::kDay;
  return DatePartUnit::kOther;
}

[[nodiscard]] std::optional<int64_t> TryTruncDateByUnit(
    int64_t days, DatePartUnit unit) noexcept {
  if (unit == DatePartUnit::kOther || days < kDateMinDays ||
      days > kDateMaxDays) {
    return std::nullopt;
  }
  if (unit == DatePartUnit::kDay) return days;
  using namespace std::chrono;
  const year_month_day ymd{sys_days{std::chrono::days{days}}};
  const year y = ymd.year();
  const unsigned m = static_cast<unsigned>(ymd.month());
  if (unit == DatePartUnit::kYear) {
    return sys_days{y / January / 1}.time_since_epoch().count();
  }
  if (unit == DatePartUnit::kQuarter) {
    const unsigned qm = ((m - 1U) / 3U) * 3U + 1U;
    return sys_days{y / month{qm} / 1}.time_since_epoch().count();
  }
  return sys_days{y / month{m} / 1}.time_since_epoch().count();
}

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
        if (compiled) {
          if (compiled->kind == kExact || compiled->kind == kPrefix) {
            words[dst] = std::bit_cast<int64_t>(
                static_cast<uint64_t>(compiled->literal.size()));
            words[dst + 1] = LambScalar::kDerivedErrOk;
            break;
          }
          if (compiled->kind == kSuffix &&
              std::ranges::all_of(compiled->literal,
                                  [](unsigned char c) { return c < 0x80U; })) {
            words[dst] = std::bit_cast<int64_t>(
                static_cast<uint64_t>(compiled->literal.size()));
            words[dst + 1] = std::bit_cast<int64_t>(
                (kLikeDescKindSuffix << kLikeDescKindShift) |
                static_cast<uint64_t>(LambScalar::kDerivedErrOk));
            break;
          }
          if (compiled->kind == kContains && compiled->literal.size() >= 2 &&
              compiled->literal.size() - 1 <= 255) {
            const auto b0 = static_cast<uint8_t>(compiled->literal.front());
            const auto b1 = static_cast<uint8_t>(compiled->literal.back());
            const uint64_t off_diff = compiled->literal.size() - 1;
            words[dst] = std::bit_cast<int64_t>(
                static_cast<uint64_t>(compiled->literal.size()));
            words[dst + 1] = std::bit_cast<int64_t>(
                (kLikeDescKindContains << kLikeDescKindShift) |
                (uint64_t{b0} << 16U) | (uint64_t{b1} << 24U) |
                (off_diff << 32U) |
                static_cast<uint64_t>(LambScalar::kDerivedErrOk));
            break;
          }
        }
        if (pat.find('\\') == std::string_view::npos) {
          const auto full = CompiledLikePattern::Compile(pat);
          if (!full.fallback_only && !full.has_underscore && full.head_anchor &&
              full.tail_anchor && full.head_literal.size() <= UINT32_MAX &&
              full.tail_literal.size() <= UINT32_MAX &&
              full.head_literal.size() <=
                  UINT32_MAX - full.tail_literal.size()) {
            const uint64_t packed =
                static_cast<uint64_t>(full.head_literal.size()) |
                (static_cast<uint64_t>(full.tail_literal.size()) << 32U);
            const uint64_t extra = full.interior_literals.empty()
                                       ? 0ULL
                                       : kLikeDescAffixHasInterior;
            words[dst] = std::bit_cast<int64_t>(packed);
            words[dst + 1] = std::bit_cast<int64_t>(
                (kLikeDescKindAffix << kLikeDescKindShift) | extra |
                static_cast<uint64_t>(LambScalar::kDerivedErrOk));
            break;
          }
        }
        words[dst] = std::bit_cast<int64_t>(UINT64_MAX);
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
CachedEnvBool g_jit_sync_env{"TINYLAMB_JIT_SYNC"};
template <typename T>
bool OkOrConsume(llvm::Expected<T>& exp) {
  if (exp) {
    return true;
  }
  llvm::consumeError(exp.takeError());
  return false;
}
#endif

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

uint8_t ParsePreferVectorWidthEnv(const char* raw) noexcept {
  if (raw == nullptr || raw[0] == '\0') return 0;
  const std::string_view sv(raw);
  if (sv == "256") return 1;
  if (sv == "512") return 2;
  return 0;
}

struct CachedEnvPreferVectorWidth {
  std::atomic<uint64_t> state{0};
  [[nodiscard]] uint8_t Get() noexcept {
    uint64_t gen = platform::EnvGeneration();
    uint64_t snap = state.load(std::memory_order_acquire);
    for (;;) {
      const uint64_t tag = gen + 1ULL;
      if ((snap >> 8) == tag) return static_cast<uint8_t>(snap & 0xFFULL);
      const uint8_t parsed = ParsePreferVectorWidthEnv(
          platform::GetEnv("TINYLAMB_JIT_PREFER_VECTOR_WIDTH"));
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
      if ((snap >> 8) != tag) gen = platform::EnvGeneration();
    }
  }
};
CachedEnvPreferVectorWidth g_prefer_vector_width_env;

#ifdef TINYLAMB_HAS_LLVM
// Lean middle-end pipeline for Tier A (M5/M11): simplifies explicit-SIMD
// kernels (whose `!alias.scope`/`!noalias` metadata is emitted directly on
// `outer` without an `alwaysinline` trampoline) without running LoopVectorize,
// SLPVectorize, GVN, or DSE. Using PassBuilder's textual parser avoids
// pass-constructor drift across LLVM 21+; `no-verify-fixpoint` matches
// `default<O2>` because textual `instcombine` defaults to verifying a
// 1-iteration fixpoint via fatal error.
inline constexpr llvm::StringLiteral kTierAPipeline =
    "function(sroa,early-cse<memssa>,instcombine<no-verify-fixpoint>,"
    "simplifycfg,loop(loop-rotate),loop-mssa(licm),adce,simplifycfg)";
// Per-function no-LICM/no-GVN-PRE pipeline for high-pressure loops: LLVM 23's
// `default<O2>` honors `llvm.licm.disable` in LICM, but GVN load-PRE still
// hoists `%.pre` loads into loop preheaders (15 in sql@64, 68 in tpcds@64),
// pushing hot-fn `(%rsp)` above 5% (sql 5.44%, tpcds 5.24%). Applying this
// pipeline per-function lets sibling functions (e.g. group-agg `_single`) keep
// full `O2` while backend MachineLICM hoists within GPR capacity.
inline constexpr llvm::StringLiteral kNoLicmFnPipeline =
    "sroa,early-cse<memssa>,instcombine<no-verify-fixpoint>,"
    "simplifycfg,loop(loop-rotate),adce,simplifycfg";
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

void DisableLoopLicm(llvm::Function& fn) {
  llvm::SmallVector<std::pair<const llvm::BasicBlock*, const llvm::BasicBlock*>,
                    8>
      backedges;
  llvm::FindFunctionBackedges(fn, backedges);
  if (backedges.empty()) return;
  auto& ctx = fn.getContext();
  auto* no_licm =
      llvm::MDNode::get(ctx, {llvm::MDString::get(ctx, "llvm.licm.disable")});
  std::unordered_map<const llvm::BasicBlock*, const llvm::BasicBlock*>
      latch_to_header;
  std::unordered_map<const llvm::BasicBlock*, llvm::MDNode*> loop_ids;
  for (const auto& [latch, header] : backedges) {
    latch_to_header.try_emplace(latch, header);
    auto& loop_id = loop_ids[header];
    if (loop_id == nullptr) {
      llvm::SmallVector<llvm::Metadata*, 6> ops;
      ops.push_back(nullptr);
      if (const auto* term = latch->getTerminator()) {
        if (const auto* cur = term->getMetadata(llvm::LLVMContext::MD_loop)) {
          for (unsigned i = 1; i < cur->getNumOperands(); ++i) {
            ops.push_back(cur->getOperand(i));
          }
        }
      }
      ops.push_back(no_licm);
      loop_id = llvm::MDNode::getDistinct(ctx, ops);
      loop_id->replaceOperandWith(0, loop_id);
    }
  }
  for (auto& bb : fn) {
    const auto it = latch_to_header.find(&bb);
    if (it == latch_to_header.end()) continue;
    if (auto* term = bb.getTerminator()) {
      term->setMetadata(llvm::LLVMContext::MD_loop, loop_ids[it->second]);
    }
  }
  // Per-function marker consumed by CompilerPool::RunPipeline so only this
  // function skips GVN load-PRE; sibling functions keep full O2.
  fn.addFnAttr("tinylamb.no_licm");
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
void JitCacheRegistry::RegisterCache(ReclaimFn reclaim_fn,
                                     bool is_shared_child) {
  std::scoped_lock lk(mu_);
  auto& target = is_shared_child ? shared_child_reclaim_fns_ : reclaim_fns_;
  auto next = std::make_shared<std::vector<ReclaimFn>>();
  if (target) *next = *target;
  next->push_back(std::move(reclaim_fn));
  target = std::move(next);
}
namespace {
// Monotonic reclaim/slab-cap epoch (starts at 1 so 0 means "never failed").
// Transient variant compile failures (slab/kColumnar shortfall) are suppressed
// until this epoch advances rather than permanently latched.
std::atomic<uint64_t> g_jit_reclaim_epoch{1};
}  // namespace
size_t JitCacheRegistry::Reclaim(size_t target_bytes, Mode mode) noexcept {
  decltype(reclaim_fns_) parents;
  decltype(shared_child_reclaim_fns_) children;
  {
    std::unique_lock lk(mu_, std::try_to_lock);
    if (!lk.owns_lock() || (!reclaim_fns_ && !shared_child_reclaim_fns_)) {
      return 0;
    }
    parents = reclaim_fns_;
    children = shared_child_reclaim_fns_;
  }
  size_t freed = 0;
  // Release idle parent cache entries (which may pin shared hot/sort-column
  // handles) before reclaiming the shared child caches in pass 2.
  for (const auto& snap : {parents, children}) {
    if (!snap) continue;
    for (const auto& fn : *snap) {
      if (target_bytes && freed >= target_bytes) break;
      freed += fn(target_bytes ? target_bytes - freed : 0, mode);
    }
    if (target_bytes && freed >= target_bytes) break;
  }
  if (freed > 0) {
    g_jit_reclaim_epoch.fetch_add(1, std::memory_order_release);
  }
  return freed;
}
#ifdef TINYLAMB_HAS_LLVM
CompiledModuleHandle::~CompiledModuleHandle() {
  if (const size_t ob = orphan_bytes_.load(std::memory_order_relaxed); ob > 0) {
    JitCacheRegistry::Global().SubOrphanBytes(ob);
  }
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

void AppendJsonEscaped(string& out, std::string_view s) {
  for (const unsigned char c : s) {
    if (c == '"' || c == '\\') {
      out.push_back('\\');
      out.push_back(static_cast<char>(c));
    } else if (c < 0x20) {
      constexpr char kHex[] = "0123456789abcdef";
      out.append("\\u00");
      out.push_back(kHex[c >> 4]);
      out.push_back(kHex[c & 0xf]);
    } else {
      out.push_back(static_cast<char>(c));
    }
  }
}

char TierChar(JitCompileTier tier) noexcept {
  switch (tier) {
    case JitCompileTier::kTierA:
      return 'A';
    case JitCompileTier::kTierB:
      return 'B';
    case JitCompileTier::kTierD:
      return 'D';
  }
  return 'B';
}

class JitStatsRegistry {
 public:
  static JitStatsRegistry& Global() {
    // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
    static auto* const instance = new JitStatsRegistry();
    return *instance;
  }

  void Add(std::shared_ptr<JitKernelStatsEntry> entry) {
    std::scoped_lock lk(mu_);
    entries_.push_back(std::move(entry));
  }

  static void AccumulateStageOpt(StageOptStats& acc,
                                 const StageOptStats& s) noexcept {
    acc.commuted += s.commuted;
    acc.true_only_marked += s.true_only_marked;
    acc.bool_canonical_marked += s.bool_canonical_marked;
    acc.unchecked_proven += s.unchecked_proven;
    acc.unchecked_guarded += s.unchecked_guarded;
    acc.date_clamps_redundant += s.date_clamps_redundant;
    acc.errors_suppressed += s.errors_suppressed;
    acc.in_range_detected += s.in_range_detected;
    acc.case_luts_detected += s.case_luts_detected;
    acc.narrowed_ints += s.narrowed_ints;
    acc.pow2_hints += s.pow2_hints;
    acc.gvn_eliminated += s.gvn_eliminated;
    acc.dce_eliminated += s.dce_eliminated;
  }

  void RecordStageOpt(const StageOptStats& s) noexcept {
    const char* dir = platform::GetEnv("TINYLAMB_JIT_DUMP_DIR");
    if (dir == nullptr || dir[0] == '\0') return;
    try {
      std::scoped_lock lk(mu_);
      AccumulateStageOpt(stage_opt_by_dir_[dir], s);
    } catch (...) {
      // Diagnostic stats recording must never fail a compile.
    }
  }

  void Flush() noexcept {
    try {
      vector<std::shared_ptr<JitKernelStatsEntry>> snapshot;
      std::unordered_map<string, StageOptStats> opt_snapshot;
      {
        std::scoped_lock lk(mu_);
        if (entries_.empty()) return;
        snapshot = entries_;
        opt_snapshot = stage_opt_by_dir_;
      }
      std::unordered_map<string, vector<std::shared_ptr<JitKernelStatsEntry>>>
          by_dir;
      for (auto& e : snapshot) {
        by_dir[e->dump_dir].push_back(e);
      }
      const string fname =
          "jit_stats-" + std::to_string(platform::GetPid()) + ".json";
      for (const auto& [dir, list] : by_dir) {
        std::error_code ec;
        if (!fs::is_directory(dir, ec) || ec) continue;
        string json;
        json.reserve(64 + list.size() * 200);
        json.append("{\"schema\":1,\"kernels\":[");
        for (size_t i = 0; i < list.size(); ++i) {
          const auto& e = *list[i];
          if (i > 0) json.push_back(',');
          const string seq_s = std::to_string(e.seq);
          const auto& cu = e.compile_us;
          json.append("{\"name\":\"");
          AppendJsonEscaped(json, e.tag);
          json.push_back('-');
          json.append(seq_s);
          json.append("\",\"tag\":\"");
          AppendJsonEscaped(json, e.tag);
          json.append("\",\"seq\":");
          json.append(seq_s);
          json.append(",\"tier\":\"");
          json.push_back(TierChar(e.tier));
          json.append("\",\"compiled\":1,\"executed\":");
          json.append(std::to_string(e.executed.load(kRelaxed)));
          json.append(",\"rows\":");
          json.append(std::to_string(e.rows.load(kRelaxed)));
          json.append(",\"compile_us\":{\"tm\":");
          json.append(std::to_string(cu.tm));
          json.append(",\"ir_build\":");
          json.append(std::to_string(cu.ir_build));
          json.append(",\"verify\":");
          json.append(std::to_string(cu.verify));
          json.append(",\"middle_end\":");
          json.append(std::to_string(cu.middle_end));
          json.append(",\"backend\":");
          json.append(std::to_string(cu.backend));
          json.append(",\"jitlink\":");
          json.append(std::to_string(cu.jitlink));
          json.append(",\"total\":");
          json.append(std::to_string(cu.total));
          json.append("}}");
        }
        const auto opt_it = opt_snapshot.find(dir);
        const StageOptStats so =
            opt_it != opt_snapshot.end() ? opt_it->second : StageOptStats{};
        json.append("],\"stage_opt\":{\"commuted\":");
        json.append(std::to_string(so.commuted));
        json.append(",\"true_only_marked\":");
        json.append(std::to_string(so.true_only_marked));
        json.append(",\"bool_canonical_marked\":");
        json.append(std::to_string(so.bool_canonical_marked));
        json.append(",\"unchecked_proven\":");
        json.append(std::to_string(so.unchecked_proven));
        json.append(",\"unchecked_guarded\":");
        json.append(std::to_string(so.unchecked_guarded));
        json.append(",\"date_clamps_redundant\":");
        json.append(std::to_string(so.date_clamps_redundant));
        json.append(",\"errors_suppressed\":");
        json.append(std::to_string(so.errors_suppressed));
        json.append(",\"in_range_detected\":");
        json.append(std::to_string(so.in_range_detected));
        json.append(",\"case_luts_detected\":");
        json.append(std::to_string(so.case_luts_detected));
        json.append(",\"narrowed_ints\":");
        json.append(std::to_string(so.narrowed_ints));
        json.append(",\"pow2_hints\":");
        json.append(std::to_string(so.pow2_hints));
        json.append(",\"gvn_eliminated\":");
        json.append(std::to_string(so.gvn_eliminated));
        json.append(",\"dce_eliminated\":");
        json.append(std::to_string(so.dce_eliminated));
        json.append("}}\n");
        const fs::path dst = fs::path(dir) / fname;
        const fs::path tmp = fs::path(dir) / (fname + ".tmp");
        {
          std::ofstream out(tmp, std::ios::binary | std::ios::trunc);
          if (!out) continue;
          out.write(json.data(), static_cast<std::streamsize>(json.size()));
          out.close();
          if (!out) {
            fs::remove(tmp, ec);
            continue;
          }
        }
        fs::rename(tmp, dst, ec);
        if (ec) fs::remove(tmp, ec);
      }
    } catch (...) {
      // Diagnostic stats flush must never terminate or fail a query.
    }
  }

 private:
  std::mutex mu_;
  vector<std::shared_ptr<JitKernelStatsEntry>> entries_;
  std::unordered_map<string, StageOptStats> stage_opt_by_dir_;
};

uint64_t ElapsedUs(std::chrono::steady_clock::time_point t0) noexcept {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::microseconds>(
          std::chrono::steady_clock::now() - t0)
          .count());
}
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
struct SharedOrcJitEngine::CompilerPool {
  static constexpr size_t kMaxPerTier = 4;
  // M12: bounded LLVMContext pool; retire each context after kMaxContextReuses
  // compiles so interned constants, types, and MDNodes stay strictly bounded.
  // At most kMaxContexts (4) idle contexts (each <= 64 reuses) are retained
  // outside ProcessMemoryBudget so cold/warm compiles avoid allocator churn.
  static constexpr size_t kMaxContexts = 4;
  static constexpr uint32_t kMaxContextReuses = 64;
  static constexpr size_t kIdleEntryEstBytes = size_t{256} << 10;
  static constexpr size_t kIdleContextEstBytes = size_t{128} << 10;
  struct Entry {
    // Declaration order matters: mpm/AMs reference pb and tm, so tm dies last.
    std::unique_ptr<llvm::TargetMachine> tm;
    std::unique_ptr<llvm::PassBuilder> pb;
    llvm::LoopAnalysisManager lam;
    llvm::FunctionAnalysisManager fam;
    llvm::CGSCCAnalysisManager cgam;
    llvm::ModuleAnalysisManager mam;
    llvm::ModulePassManager mpm;
    llvm::FunctionPassManager fpm_no_licm;
    bool pipeline_ready{false};

    bool EnsurePipeline(JitCompileTier tier) {
      if (pipeline_ready) return true;
      pb = std::make_unique<llvm::PassBuilder>(tm.get());
      llvm::PassBuilder* pb_ptr = pb.get();
      if (tier == JitCompileTier::kTierA) {
        fam.registerPass([pb_ptr] { return pb_ptr->buildDefaultAAPipeline(); });
      }
      pb->registerModuleAnalyses(mam);
      pb->registerCGSCCAnalyses(cgam);
      pb->registerFunctionAnalyses(fam);
      pb->registerLoopAnalyses(lam);
      pb->crossRegisterProxies(lam, fam, cgam, mam);
      if (tier != JitCompileTier::kTierB) {
        const llvm::StringRef pipeline =
            tier == JitCompileTier::kTierA ? kTierAPipeline : kTierDPipeline;
        if (llvm::Error err = pb->parsePassPipeline(mpm, pipeline)) {
          llvm::consumeError(std::move(err));
          return false;
        }
      } else if (llvm::Error err =
                     pb->parsePassPipeline(fpm_no_licm, kNoLicmFnPipeline)) {
        llvm::consumeError(std::move(err));
        return false;
      }
      pipeline_ready = true;
      return true;
    }

    void RunPipeline(JitCompileTier tier, llvm::Module& module) {
      if (tier == JitCompileTier::kTierB) {
        const bool any_no_licm =
            std::ranges::any_of(module, [](const llvm::Function& f) {
              return !f.isDeclaration() && f.hasFnAttribute("tinylamb.no_licm");
            });
        if (!any_no_licm) {
          // LLVM's ModuleInlinerWrapperPass inside the default O2 pipeline is
          // single-use (mutates/moves its internal CGSCCPassManager on run()),
          // so construct a fresh MPM while reusing tm, pb, and registered AMs.
          pb->buildPerModuleDefaultPipeline(llvm::OptimizationLevel::O2)
              .run(module, mam);
        } else {
          auto fpm_o2 = pb->buildFunctionSimplificationPipeline(
              llvm::OptimizationLevel::O2, llvm::ThinOrFullLTOPhase::None);
          for (llvm::Function& f : module) {
            if (f.isDeclaration()) continue;
            if (f.hasFnAttribute("tinylamb.no_licm")) {
              fpm_no_licm.run(f, fam);
              f.removeFnAttr("tinylamb.no_licm");
            } else {
              fpm_o2.run(f, fam);
            }
          }
        }
      } else {
        mpm.run(module, mam);
      }
      ClearAnalyses();
    }

    void ClearAnalyses() {
      // Clear cached IR results (retaining registered analysis passes) while
      // the Module/LLVMContext are still alive so no ValueHandle dangles.
      mam.clear();
      cgam.clear();
      fam.clear();
      lam.clear();
    }
  };

  static constexpr size_t CapFor(JitCompileTier tier) noexcept {
    return tier == JitCompileTier::kTierD ? 1U : kMaxPerTier;
  }

  std::unique_ptr<Entry> Acquire(
      JitCompileTier tier, const llvm::orc::JITTargetMachineBuilder& jtmb) {
    const auto idx = static_cast<size_t>(tier);
    std::unique_ptr<Entry> reused;
    {
      std::scoped_lock lk(mu_);
      auto& slot = idle_[idx];
      if (slot.count > 0) {
        reused = std::move(slot.items[--slot.count]);
        JitCacheRegistry::Global().SubIdlePoolBytes(kIdleEntryEstBytes);
      }
    }
    if (reused) {
      return reused;
    }
    llvm::orc::JITTargetMachineBuilder local_jtmb(jtmb);
    if (tier == JitCompileTier::kTierD) {
      SetCodeGenOptLevel(local_jtmb, tier);
    }
    auto machine = local_jtmb.createTargetMachine();
    if (!OkOrConsume(machine)) return nullptr;
    auto entry = std::make_unique<Entry>();
    entry->tm = std::move(*machine);
    return entry;
  }

  void Release(JitCompileTier tier, std::unique_ptr<Entry> entry) noexcept {
    if (!entry || IsJitProcessExiting()) return;
    const auto idx = static_cast<size_t>(tier);
    const size_t cap = CapFor(tier);
    {
      std::scoped_lock lk(mu_);
      auto& slot = idle_[idx];
      if (slot.count < cap) {
        slot.items[slot.count++] = std::move(entry);
        JitCacheRegistry::Global().AddIdlePoolBytes(kIdleEntryEstBytes);
      }
    }
    // `entry` is destroyed outside mu_.
  }

  PooledContext AcquireContext() {
    PooledContext reused;
    {
      std::scoped_lock lk(mu_);
      if (idle_ctx_count_ > 0) {
        reused = std::move(idle_ctx_[--idle_ctx_count_]);
        ++reused.uses;
        ctx_reuses_.fetch_add(1, std::memory_order_relaxed);
        JitCacheRegistry::Global().SubIdlePoolBytes(kIdleContextEstBytes);
      }
    }
    if (reused.ctx) {
      return reused;
    }
    return {std::make_unique<llvm::LLVMContext>(), 1U};
  }

  void ReleaseContext(PooledContext pooled) noexcept {
    if (!pooled.ctx || pooled.uses >= kMaxContextReuses ||
        IsJitProcessExiting()) {
      return;
    }
    {
      std::scoped_lock lk(mu_);
      if (idle_ctx_count_ < kMaxContexts) {
        idle_ctx_[idle_ctx_count_++] = std::move(pooled);
        JitCacheRegistry::Global().AddIdlePoolBytes(kIdleContextEstBytes);
      }
    }
    // `pooled.ctx` is destroyed outside mu_.
  }

  [[nodiscard]] uint64_t ContextReuses() const noexcept {
    return ctx_reuses_.load(std::memory_order_relaxed);
  }

  [[nodiscard]] size_t IdleContexts() const noexcept {
    std::scoped_lock lk(mu_);
    return idle_ctx_count_;
  }

  void ClearIdle() noexcept {
    std::array<std::array<std::unique_ptr<Entry>, kMaxPerTier>,
               kJitCompileTierCount>
        victims{};
    std::array<PooledContext, kMaxContexts> ctx_victims{};
    size_t freed = 0;
    {
      std::unique_lock lk(mu_, std::try_to_lock);
      if (!lk.owns_lock()) return;
      for (size_t i = 0; i < kJitCompileTierCount; ++i) {
        for (size_t j = 0; j < idle_[i].count; ++j) {
          victims[i][j] = std::move(idle_[i].items[j]);
        }
        freed += idle_[i].count * kIdleEntryEstBytes;
        idle_[i].count = 0;
      }
      for (size_t j = 0; j < idle_ctx_count_; ++j) {
        ctx_victims[j] = std::move(idle_ctx_[j]);
      }
      freed += idle_ctx_count_ * kIdleContextEstBytes;
      idle_ctx_count_ = 0;
      if (freed > 0 && !IsJitProcessExiting()) {
        JitCacheRegistry::Global().SubIdlePoolBytes(freed);
      }
    }
  }

 private:
  struct TierSlot {
    std::array<std::unique_ptr<Entry>, kMaxPerTier> items{};
    size_t count{0};
  };
  alignas(64) mutable std::mutex mu_;
  std::array<TierSlot, kJitCompileTierCount> idle_{};
  std::array<PooledContext, kMaxContexts> idle_ctx_{};
  size_t idle_ctx_count_{0};
  std::atomic<uint64_t> ctx_reuses_{0};
};

// M10: single <2 GiB PROT_NONE MAP_NORESERVE virtual-address slab backing
// JITLink under CodeModel::Small + Reloc::PIC_. Every intra-slab offset
// (including per-object $__GOT / $__STUBS for >2 GiB external absoluteSymbols)
// fits in a signed 32-bit PC-relative displacement.
//
// Invariants:
// - Zero RSS until pages are committed with mprotect(PROT_READ | PROT_WRITE).
// - Strict W^X: RWX segments are rejected before allocation; pages transition
//   RW -> final MemProt in finalize() and never hold WRITE and EXEC together.
// - Deallocate / abandon releases physical pages via madvise(MADV_DONTNEED) +
//   mprotect(PROT_NONE) and coalesces adjacent spans in a sorted free-list.
//   Free-list capacity is pre-reserved to live_spans_ + 2 during allocation so
//   returning a span never allocates (strictly noexcept).
// - Exact committed page bytes are billed to ProcessMemoryBudget (kColumnar).
//   `mu_` is a leaf lock strictly below `SharedOrcJitEngine::link_mu_`; it
//   never calls TryReserveWithReclaim, mprotect, madvise, or LLJIT.
class SlabJitLinkMemoryManager final
    : public llvm::jitlink::JITLinkMemoryManager {
 public:
  static constexpr size_t kDefaultSlabBytes =
      (size_t{2} << 30) - (size_t{64} << 20);  // 2 GiB - 64 MiB (< INT32_MAX)

  struct LinkBudgetScope {
    // Points directly at CompileModule's `pre_reserved` counter so `pre_guard`
    // always observes the exact unconsumed remainder even if linking unwinds.
    size_t* pre_reserved{nullptr};
    size_t committed_standard{0};
    size_t shortfall{0};
    size_t slab_needed{0};
    bool slab_exhausted{false};
  };

  class ScopedLinkBudget {
   public:
    ScopedLinkBudget(SlabJitLinkMemoryManager& mm,
                     LinkBudgetScope* scope) noexcept
        : mm_(mm) {
      std::scoped_lock lk(mm_.mu_);
      prev_ = mm_.active_scope_;
      mm_.active_scope_ = scope;
    }
    ScopedLinkBudget(const ScopedLinkBudget&) = delete;
    ScopedLinkBudget& operator=(const ScopedLinkBudget&) = delete;
    ~ScopedLinkBudget() noexcept {
      std::scoped_lock lk(mm_.mu_);
      mm_.active_scope_ = prev_;
    }

   private:
    SlabJitLinkMemoryManager& mm_;
    LinkBudgetScope* prev_{nullptr};
  };

  static std::unique_ptr<SlabJitLinkMemoryManager> Create() noexcept {
    const long raw_page = ::sysconf(_SC_PAGESIZE);
    if (raw_page <= 0) return nullptr;
    const auto page_size = static_cast<size_t>(raw_page);
    if (!std::has_single_bit(page_size)) return nullptr;
    int flags = MAP_PRIVATE | MAP_ANONYMOUS;
#ifdef MAP_NORESERVE
    flags |= MAP_NORESERVE;
#endif
    // Fallback ladder keeps JIT usable under tight RLIMIT_AS containers while
    // staying strictly < 2 GiB and >= 2x kDefaultGlobalBudgetBytes (64 MiB).
    constexpr std::array<size_t, 3> kCandidates{
        kDefaultSlabBytes, size_t{512} << 20, size_t{128} << 20};
    for (const size_t cand : kCandidates) {
      const size_t cap = cand & ~(page_size - 1U);
      if (cap == 0) continue;
      void* ptr = ::mmap(nullptr, cap, PROT_NONE, flags, -1, 0);
      if (ptr != MAP_FAILED) {
        try {
          auto* mm = new (std::nothrow) SlabJitLinkMemoryManager(
              static_cast<uint8_t*>(ptr), cap, page_size);
          if (mm == nullptr) {
            (void)::munmap(ptr, cap);
            return nullptr;
          }
          return std::unique_ptr<SlabJitLinkMemoryManager>(mm);
        } catch (const std::bad_alloc&) {
          (void)::munmap(ptr, cap);
          return nullptr;
        }
      }
    }
    return nullptr;
  }

  ~SlabJitLinkMemoryManager() override {
    if (base_ != nullptr) {
      (void)::munmap(base_, capacity_);
      base_ = nullptr;
    }
    if (committed_bytes_ > 0 && !IsJitProcessExiting()) {
      ProcessMemoryBudget::Global().Release(MemoryPoolKind::kColumnar,
                                            committed_bytes_);
      committed_bytes_ = 0;
    }
  }

  [[nodiscard]] size_t PageSize() const noexcept { return page_size_; }

  [[nodiscard]] JitSlabStatsForTest Stats() const noexcept {
    std::scoped_lock lk(mu_);
    return JitSlabStatsForTest{
        .base = reinterpret_cast<uintptr_t>(base_),
        .capacity_bytes = capacity_,
        .page_size = page_size_,
        .committed_bytes = committed_bytes_,
        .free_span_count = free_list_.size(),
        .live_span_count = live_spans_,
        .total_allocs = total_allocs_,
        .total_frees = total_frees_,
        .exhaustion_count = exhaustion_count_,
    };
  }

  [[nodiscard]] size_t SetMaxCommittedForTest(size_t cap) noexcept {
    std::scoped_lock lk(mu_);
    const size_t prev = max_committed_bytes_;
    max_committed_bytes_ = std::min(cap, capacity_);
    return prev;
  }

  using JITLinkMemoryManager::allocate;
  using JITLinkMemoryManager::deallocate;

  void allocate(const llvm::jitlink::JITLinkDylib*, llvm::jitlink::LinkGraph& g,
                OnAllocatedFunction on_allocated) override {
    using llvm::orc::MemLifetime;
    using llvm::orc::MemProt;
    llvm::jitlink::BasicLayout bl(g);
    auto sizes = bl.getContiguousPageBasedLayoutSizes(page_size_);
    if (!sizes) {
      on_allocated(sizes.takeError());
      return;
    }
    for (const auto& [ag, seg] : bl.segments()) {
      (void)seg;
      if (ag.getMemLifetime() == MemLifetime::NoAlloc) continue;
      const auto prot_bits = static_cast<unsigned>(ag.getMemProt());
      if ((prot_bits & static_cast<unsigned>(MemProt::Write)) != 0U &&
          (prot_bits & static_cast<unsigned>(MemProt::Exec)) != 0U) {
        on_allocated(llvm::make_error<llvm::StringError>(
            "JITLink slab rejected RWX segment (W^X)",
            llvm::inconvertibleErrorCode()));
        return;
      }
    }
    constexpr uint64_t kMaxSize = std::numeric_limits<size_t>::max();
    if (sizes->StandardSegs > kMaxSize || sizes->FinalizeSegs > kMaxSize ||
        sizes->StandardSegs > kMaxSize - sizes->FinalizeSegs) {
      on_allocated(llvm::make_error<llvm::StringError>(
          "JITLink segment size overflow", llvm::inconvertibleErrorCode()));
      return;
    }
    const auto std_bytes = static_cast<size_t>(sizes->StandardSegs);
    const auto fin_bytes = static_cast<size_t>(sizes->FinalizeSegs);
    const size_t total_bytes = std_bytes + fin_bytes;

    Span std_span{}, fin_span{};
    if (total_bytes > 0) {
      if (!AllocSpans(std_bytes, fin_bytes, &std_span, &fin_span)) {
        on_allocated(llvm::make_error<llvm::StringError>(
            "JITLink 2 GiB slab exhausted", llvm::inconvertibleErrorCode()));
        return;
      }
      if (!TryChargeBudget(total_bytes)) {
        ReturnUncommittedSpan(fin_span);
        ReturnUncommittedSpan(std_span);
        on_allocated(llvm::make_error<llvm::StringError>(
            "JITLink kColumnar memory budget exhausted",
            llvm::inconvertibleErrorCode()));
        return;
      }
      if (std_span.bytes > 0 &&
          ::mprotect(base_ + std_span.offset, std_span.bytes,
                     PROT_READ | PROT_WRITE) != 0) {
        const int err = errno;
        ReturnUncommittedSpan(fin_span);
        ReturnUncommittedSpan(std_span);
        ProcessMemoryBudget::Global().Release(MemoryPoolKind::kColumnar,
                                              total_bytes);
        on_allocated(llvm::errorCodeToError(
            std::error_code(err, std::generic_category())));
        return;
      }
      if (fin_span.bytes > 0 &&
          ::mprotect(base_ + fin_span.offset, fin_span.bytes,
                     PROT_READ | PROT_WRITE) != 0) {
        const int err = errno;
        ReturnUncommittedSpan(fin_span);
        ProcessMemoryBudget::Global().Release(MemoryPoolKind::kColumnar,
                                              fin_bytes);
        FreeSpan(std_span);
        on_allocated(llvm::errorCodeToError(
            std::error_code(err, std::generic_category())));
        return;
      }
    }

    auto fail_committed = [&](llvm::Error err) {
      FreeSpan(fin_span);
      FreeSpan(std_span);
      on_allocated(std::move(err));
    };

    uint8_t* next_std = std_span.bytes > 0 ? base_ + std_span.offset : nullptr;
    uint8_t* next_fin = fin_span.bytes > 0 ? base_ + fin_span.offset : nullptr;
    size_t rem_std = std_span.bytes;
    size_t rem_fin = fin_span.bytes;
    for (auto& [ag, seg] : bl.segments()) {
      if (ag.getMemLifetime() == MemLifetime::NoAlloc) continue;
      const uint64_t raw_sz =
          static_cast<uint64_t>(seg.ContentSize) + seg.ZeroFillSize;
      const uint64_t aligned_sz = llvm::alignTo(raw_sz, page_size_);
      if (aligned_sz == 0) continue;
      const bool is_fin = ag.getMemLifetime() == MemLifetime::Finalize;
      uint8_t*& cur = is_fin ? next_fin : next_std;
      size_t& rem = is_fin ? rem_fin : rem_std;
      if (cur == nullptr || aligned_sz > rem) {
        fail_committed(llvm::make_error<llvm::StringError>(
            "JITLink segment layout exceeded reserved span",
            llvm::inconvertibleErrorCode()));
        return;
      }
      seg.WorkingMem = reinterpret_cast<char*>(cur);
      seg.Addr = llvm::orc::ExecutorAddr::fromPtr(cur);
      cur += static_cast<size_t>(aligned_sz);
      rem -= static_cast<size_t>(aligned_sz);
    }

    if (llvm::Error err = bl.apply()) {
      fail_committed(std::move(err));
      return;
    }

    auto* raw_alloc = new (std::nothrow)
        SlabInFlightAlloc(*this, std::move(bl), std_span, fin_span);
    if (raw_alloc == nullptr) {
      fail_committed(llvm::make_error<llvm::StringError>(
          "JITLink InFlightAlloc allocation failed",
          llvm::inconvertibleErrorCode()));
      return;
    }
    on_allocated(std::unique_ptr<InFlightAlloc>(raw_alloc));
  }

  void deallocate(std::vector<FinalizedAlloc> allocs,
                  OnDeallocatedFunction on_deallocated) override {
    llvm::Error err = llvm::Error::success();
    for (auto& fa : llvm::reverse(allocs)) {
      if (!fa) continue;
      auto* info = fa.release().toPtr<FinalizedAllocInfo*>();
      if (!info->dealloc_actions.empty()) {
        err = llvm::joinErrors(
            std::move(err),
            llvm::orc::shared::runDeallocActions(info->dealloc_actions));
      }
      FreeSpan(info->std_span);
      delete info;
    }
    on_deallocated(std::move(err));
  }

 private:
  struct Span {
    size_t offset{0};
    size_t bytes{0};
  };

  struct FinalizedAllocInfo {
    Span std_span{};
    std::vector<llvm::orc::shared::WrapperFunctionCall> dealloc_actions;
  };

  class SlabInFlightAlloc final : public InFlightAlloc {
   public:
    SlabInFlightAlloc(SlabJitLinkMemoryManager& owner,
                      llvm::jitlink::BasicLayout bl, Span std_span,
                      Span fin_span) noexcept
        : owner_(owner),
          bl_(std::move(bl)),
          std_span_(std_span),
          fin_span_(fin_span) {}

    ~SlabInFlightAlloc() override { ReleaseAll(); }

    void abandon(OnAbandonedFunction on_abandoned) override {
      ReleaseAll();
      on_abandoned(llvm::Error::success());
    }

    void finalize(OnFinalizedFunction on_finalized) override {
      using llvm::orc::MemLifetime;
      using llvm::orc::MemProt;
      const size_t page_sz = owner_.page_size_;
      for (const auto& [ag, seg] : bl_.segments()) {
        if (ag.getMemLifetime() == MemLifetime::NoAlloc) continue;
        const uint64_t raw_sz =
            static_cast<uint64_t>(seg.ContentSize) + seg.ZeroFillSize;
        const auto seg_bytes =
            static_cast<size_t>(llvm::alignTo(raw_sz, page_sz));
        if (seg_bytes == 0) continue;
        if (seg.ZeroFillSize > 0) {
          std::memset(seg.WorkingMem + seg.ContentSize, 0,
                      static_cast<size_t>(seg.ZeroFillSize));
        }
        const auto prot_bits = static_cast<unsigned>(ag.getMemProt());
        const bool has_r =
            (prot_bits & static_cast<unsigned>(MemProt::Read)) != 0U;
        const bool has_w =
            (prot_bits & static_cast<unsigned>(MemProt::Write)) != 0U;
        const bool has_x =
            (prot_bits & static_cast<unsigned>(MemProt::Exec)) != 0U;
        if (has_w && has_x) {
          ReleaseAll();
          on_finalized(llvm::make_error<llvm::StringError>(
              "JITLink slab rejected RWX segment (W^X)",
              llvm::inconvertibleErrorCode()));
          return;
        }
        int posix_prot = PROT_NONE;
        if (has_r) posix_prot |= PROT_READ;
        if (has_w) posix_prot |= PROT_WRITE;
        if (has_x) posix_prot |= PROT_EXEC;
        if (has_x && !has_r) {
          llvm::sys::Memory::InvalidateInstructionCache(seg.WorkingMem,
                                                        seg_bytes);
        }
        if (::mprotect(seg.WorkingMem, seg_bytes, posix_prot) != 0) {
          const int err = errno;
          ReleaseAll();
          on_finalized(llvm::errorCodeToError(
              std::error_code(err, std::generic_category())));
          return;
        }
        if (has_x && has_r) {
          llvm::sys::Memory::InvalidateInstructionCache(seg.WorkingMem,
                                                        seg_bytes);
        }
      }

      auto dealloc_actions =
          llvm::orc::shared::runFinalizeActions(bl_.graphAllocActions());
      // Finalize-lifetime segments are released immediately after finalize
      // actions complete (whether they succeeded or failed).
      owner_.FreeSpan(std::exchange(fin_span_, Span{}));
      if (!dealloc_actions) {
        owner_.FreeSpan(std::exchange(std_span_, Span{}));
        on_finalized(dealloc_actions.takeError());
        return;
      }

      const Span std_span = std::exchange(std_span_, Span{});
      if (std_span.bytes == 0 && dealloc_actions->empty()) {
        on_finalized(FinalizedAlloc());
        return;
      }
      auto* info = new (std::nothrow) FinalizedAllocInfo();
      if (info == nullptr) {
        llvm::Error err =
            llvm::orc::shared::runDeallocActions(*dealloc_actions);
        owner_.FreeSpan(std_span);
        on_finalized(
            llvm::joinErrors(llvm::make_error<llvm::StringError>(
                                 "JITLink FinalizedAllocInfo allocation failed",
                                 llvm::inconvertibleErrorCode()),
                             std::move(err)));
        return;
      }
      info->std_span = std_span;
      info->dealloc_actions = std::move(*dealloc_actions);
      owner_.RecordCommittedStandard(std_span.bytes);
      on_finalized(FinalizedAlloc(llvm::orc::ExecutorAddr::fromPtr(info)));
    }

   private:
    void ReleaseAll() noexcept {
      owner_.FreeSpan(std::exchange(fin_span_, Span{}));
      owner_.FreeSpan(std::exchange(std_span_, Span{}));
    }

    SlabJitLinkMemoryManager& owner_;
    llvm::jitlink::BasicLayout bl_;
    Span std_span_{};
    Span fin_span_{};
  };

  SlabJitLinkMemoryManager(uint8_t* base, size_t capacity, size_t page_size)
      : base_(base),
        capacity_(capacity),
        page_size_(page_size),
        max_committed_bytes_(capacity) {
    free_list_.reserve(16);
    free_list_.push_back(Span{0, capacity});
  }

  bool AllocOneLocked(size_t bytes, Span* out) noexcept {
    if (bytes == 0) {
      *out = Span{};
      return true;
    }
    if (bytes > max_committed_bytes_ ||
        committed_bytes_ > max_committed_bytes_ - bytes) {
      return false;
    }
    // N live spans induce at most N + 1 disjoint free spans; grow
    // geometrically here so ReturnOneLocked never allocates.
    if (free_list_.capacity() < live_spans_ + 2U) {
      try {
        free_list_.reserve(std::max<size_t>(16U, free_list_.capacity() * 2U));
      } catch (const std::bad_alloc&) {
        return false;
      }
    }
    for (size_t i = 0; i < free_list_.size(); ++i) {
      Span& s = free_list_[i];
      if (s.bytes < bytes) continue;
      *out = Span{s.offset, bytes};
      if (s.bytes == bytes) {
        free_list_.erase(free_list_.begin() + static_cast<ptrdiff_t>(i));
      } else {
        s.offset += bytes;
        s.bytes -= bytes;
      }
      committed_bytes_ += bytes;
      ++live_spans_;
      ++total_allocs_;
      return true;
    }
    return false;
  }

  void ReturnOneLocked(Span span) noexcept {
    if (span.bytes == 0) return;
    const auto it = std::lower_bound(
        free_list_.begin(), free_list_.end(), span.offset,
        [](const Span& a, size_t off) noexcept { return a.offset < off; });
    const bool merge_prev =
        it != free_list_.begin() &&
        (std::prev(it)->offset + std::prev(it)->bytes == span.offset);
    const bool merge_next =
        it != free_list_.end() && (span.offset + span.bytes == it->offset);
    if (merge_prev && merge_next) {
      std::prev(it)->bytes += span.bytes + it->bytes;
      free_list_.erase(it);
    } else if (merge_prev) {
      std::prev(it)->bytes += span.bytes;
    } else if (merge_next) {
      it->offset = span.offset;
      it->bytes += span.bytes;
    } else {
      free_list_.insert(it, span);
    }
    committed_bytes_ -= span.bytes;
    --live_spans_;
    ++total_frees_;
  }

  bool AllocSpans(size_t std_bytes, size_t fin_bytes, Span* std_out,
                  Span* fin_out) noexcept {
    std::scoped_lock lk(mu_);
    *std_out = Span{};
    *fin_out = Span{};
    if (AllocOneLocked(std_bytes, std_out)) {
      if (AllocOneLocked(fin_bytes, fin_out)) {
        return true;
      }
      ReturnOneLocked(*std_out);
      *std_out = Span{};
    }
    ++exhaustion_count_;
    if (active_scope_ != nullptr) {
      active_scope_->slab_exhausted = true;
      active_scope_->slab_needed =
          std::max(active_scope_->slab_needed, std_bytes + fin_bytes);
    }
    return false;
  }

  void ReturnUncommittedSpan(Span span) noexcept {
    if (span.bytes == 0) return;
    std::scoped_lock lk(mu_);
    ReturnOneLocked(span);
  }

  bool TryChargeBudget(size_t bytes) noexcept {
    if (bytes == 0) return true;
    size_t from_pre = 0;
    {
      std::scoped_lock lk(mu_);
      if (active_scope_ != nullptr && active_scope_->pre_reserved != nullptr &&
          *active_scope_->pre_reserved > 0) {
        from_pre = std::min(bytes, *active_scope_->pre_reserved);
        *active_scope_->pre_reserved -= from_pre;
      }
    }
    const size_t rem = bytes - from_pre;
    if (rem == 0) return true;
    // Strictly non-reclaiming: allocate() runs under link_mu_, and reclaim can
    // call RemoveTracker() which acquires link_mu_.
    if (ProcessMemoryBudget::Global().TryReserve(MemoryPoolKind::kColumnar,
                                                 rem)) {
      return true;
    }
    size_t refund_outside = 0;
    {
      std::scoped_lock lk(mu_);
      if (active_scope_ != nullptr) {
        active_scope_->shortfall = std::max(active_scope_->shortfall, rem);
        if (active_scope_->pre_reserved != nullptr) {
          *active_scope_->pre_reserved += from_pre;
        } else {
          refund_outside = from_pre;
        }
      } else {
        refund_outside = from_pre;
      }
    }
    if (refund_outside > 0) {
      ProcessMemoryBudget::Global().Release(MemoryPoolKind::kColumnar,
                                            refund_outside);
    }
    return false;
  }

  void RecordCommittedStandard(size_t bytes) noexcept {
    if (bytes == 0) return;
    std::scoped_lock lk(mu_);
    if (active_scope_ != nullptr) {
      active_scope_->committed_standard += bytes;
    }
  }

  void FreeSpan(Span span) noexcept {
    if (span.bytes == 0) return;
    uint8_t* ptr = base_ + span.offset;
    // Release backing pages and revert to PROT_NONE before returning the span
    // to the free-list so no concurrent allocator can observe stale pages.
    (void)::madvise(ptr, span.bytes, MADV_DONTNEED);
    (void)::mprotect(ptr, span.bytes, PROT_NONE);
    {
      std::scoped_lock lk(mu_);
      ReturnOneLocked(span);
    }
    if (!IsJitProcessExiting()) {
      ProcessMemoryBudget::Global().Release(MemoryPoolKind::kColumnar,
                                            span.bytes);
    }
  }

  uint8_t* base_{nullptr};
  size_t capacity_{0};
  size_t page_size_{0};
  mutable std::mutex mu_;
  std::vector<Span> free_list_;
  size_t committed_bytes_{0};
  size_t max_committed_bytes_{0};
  size_t live_spans_{0};
  uint64_t total_allocs_{0};
  uint64_t total_frees_{0};
  uint64_t exhaustion_count_{0};
  LinkBudgetScope* active_scope_{nullptr};
};

SharedOrcJitEngine::~SharedOrcJitEngine() = default;

bool RegisterJitRuntimeSymbols(llvm::orc::LLJIT& jit);
SharedOrcJitEngine::SharedOrcJitEngine() {
  static std::once_flag init_flag;
  std::call_once(init_flag, [] {
    llvm::InitializeNativeTarget();
    llvm::InitializeNativeTargetAsmPrinter();
    (void)std::atexit([] {
      JitProcessExitingFlag().store(true, std::memory_order_release);
      StopBackgroundTasksForShutdown();
      JitStatsRegistry::Global().Flush();
    });
  });
  auto target = llvm::orc::JITTargetMachineBuilder::detectHost();
  if (!OkOrConsume(target)) {
    return;
  }
  // M10: Small code model + PIC eliminates .ltext and 64-bit movabs
  // relocations; SlabJitLinkMemoryManager keeps all JIT code/data and
  // per-object GOT/PLT stubs within one <2 GiB virtual-address slab.
  target->setCodeModel(llvm::CodeModel::Small);
  target->setRelocationModel(llvm::Reloc::PIC_);
  SetCodeGenOptLevel(*target, JitCompileTier::kTierB);
  auto tm = target->createTargetMachine();
  if (!OkOrConsume(tm)) {
    return;
  }
  data_layout_ = (*tm)->createDataLayout();
  cpu_ = target->getCPU();
  features_ = target->getFeatures().getString();
  SlabJitLinkMemoryManager* raw_slab = nullptr;
  llvm::orc::LLJITBuilder builder;
  builder.setJITTargetMachineBuilder(*target);
  if (!ConfigureJitLinkObjectLayer(builder, owned_slab_mm_, raw_slab)) {
    return;
  }
  auto jit = builder.create();
  const bool jit_ok = OkOrConsume(jit);
  if (!jit_ok || raw_slab == nullptr || !RegisterJitRuntimeSymbols(**jit)) {
    if (jit_ok) jit->reset();
    owned_slab_mm_.reset();
    return;
  }
  jtmb_ =
      std::make_unique<llvm::orc::JITTargetMachineBuilder>(std::move(*target));
  compiler_pool_ = std::make_unique<CompilerPool>();
  {
    auto seed = std::make_unique<CompilerPool::Entry>();
    seed->tm = std::move(*tm);
    compiler_pool_->Release(JitCompileTier::kTierB, std::move(seed));
  }
  JitCacheRegistry::Global().RegisterCache(
      [pool = compiler_pool_.get()](size_t, JitCacheRegistry::Mode) -> size_t {
        // Clear idle TM/Context estimates without counting them toward
        // kColumnar/slab reclaim targets.
        pool->ClearIdle();
        return 0;
      });
  slab_mm_ = raw_slab;
  jit_ = std::move(*jit);
}
SharedOrcJitEngine::PooledContext SharedOrcJitEngine::AcquireContext() {
  if (!compiler_pool_) return {std::make_unique<llvm::LLVMContext>(), 1U};
  return compiler_pool_->AcquireContext();
}

void SharedOrcJitEngine::ReleaseContext(PooledContext pooled) noexcept {
  if (!compiler_pool_) return;
  compiler_pool_->ReleaseContext(std::move(pooled));
}

uint64_t SharedOrcJitEngine::ContextReusesForTest() const noexcept {
  return compiler_pool_ ? compiler_pool_->ContextReuses() : 0;
}

size_t SharedOrcJitEngine::IdleContextsForTest() const noexcept {
  return compiler_pool_ ? compiler_pool_->IdleContexts() : 0;
}

std::shared_ptr<const CompiledModuleHandle> SharedOrcJitEngine::CompileModule(
    unique_ptr<llvm::Module> input, unique_ptr<llvm::LLVMContext> context,
    std::string_view dump_tag, JitCompileTier tier, uint64_t ir_build_us,
    uint32_t context_uses) {
  // All exits must destroy the module before its context, independent of
  // the compiler's parameter destruction order.
  auto module = std::move(input);
  if (!jit_ || !slab_mm_ || !jtmb_ || !module || !context) {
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
  using SteadyClock = std::chrono::steady_clock;
  JitCompileUs compile_us;
  compile_us.ir_build = ir_build_us;
  const auto t_tm = SteadyClock::now();
  auto acquired = compiler_pool_->Acquire(tier, *jtmb_);
  compile_us.tm = ElapsedUs(t_tm);
  if (!acquired) {
    return nullptr;
  }
  auto return_to_pool = [this, tier](CompilerPool::Entry* p) noexcept {
    if (p != nullptr) {
      compiler_pool_->Release(tier, std::unique_ptr<CompilerPool::Entry>(p));
    }
  };
  std::unique_ptr<CompilerPool::Entry, decltype(return_to_pool)> compiler(
      acquired.release(), return_to_pool);
  module->setDataLayout(data_layout_);
  module->setTargetTriple(jtmb_->getTargetTriple());
  for (auto& fn : *module) {
    if (!fn.isDeclaration()) {
      fn.addFnAttr("target-cpu", cpu_);
      fn.addFnAttr("target-features", features_);
      for (auto& bb : fn) {
        for (auto& inst : bb) {
          if (auto* cb = llvm::dyn_cast<llvm::CallBase>(&inst)) {
            if (auto* callee = cb->getCalledFunction()) {
              if (callee->getCallingConv() != cb->getCallingConv()) {
                cb->setCallingConv(callee->getCallingConv());
              }
            }
          }
        }
      }
    }
  }
  {
    const auto t_ver = SteadyClock::now();
    const bool bad = llvm::verifyModule(*module, &llvm::errs());
    compile_us.verify += ElapsedUs(t_ver);
    if (bad) return nullptr;
  }
  if (tier == JitCompileTier::kTierD) {
    StripForDiagnosticTier(*module);
    const auto t_ver = SteadyClock::now();
    const bool bad = llvm::verifyModule(*module, &llvm::errs());
    compile_us.verify += ElapsedUs(t_ver);
    if (bad) return nullptr;
  }
  const uint64_t seq = module_seq_.fetch_add(1, kRelaxed);
  const string tag_str(dump_tag.empty() ? "jit" : dump_tag);
  string dump_dir;
  string dump_prefix;
  if (const char* dir = platform::GetEnv("TINYLAMB_JIT_DUMP_DIR");
      dir != nullptr && dir[0] != '\0') {
    std::error_code err;
    fs::create_directories(dir, err);
    if (!err) {
      dump_dir = dir;
      dump_prefix =
          (fs::path(dir) / (tag_str + "-" + std::to_string(seq))).string();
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
    const auto t_mid = SteadyClock::now();
    if (!compiler->EnsurePipeline(tier)) {
      // Discard a partially initialized entry instead of returning it.
      std::unique_ptr<CompilerPool::Entry> discard(compiler.release());
      return nullptr;
    }
    compiler->RunPipeline(tier, *module);
    compile_us.middle_end = ElapsedUs(t_mid);
    const auto t_ver = SteadyClock::now();
    const bool bad = llvm::verifyModule(*module, &llvm::errs());
    compile_us.verify += ElapsedUs(t_ver);
    if (bad) return nullptr;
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
    const auto t_be = SteadyClock::now();
    llvm::raw_svector_ostream obj_os(obj_vec);
    llvm::legacy::PassManager cg_pm;
    if (compiler->tm->addPassesToEmitFile(cg_pm, obj_os, nullptr,
                                          llvm::CodeGenFileType::ObjectFile)) {
      return nullptr;
    }
    cg_pm.run(*module);
    compile_us.backend = ElapsedUs(t_be);
  }
  // Return the pooled TargetMachine/PassManager before budget reclaim & link.
  compiler.reset();
  if (obj_vec.empty()) {
    return nullptr;
  }
  if (!dump_prefix.empty()) {
    std::ofstream(dump_prefix + ".o", std::ios::binary)
        .write(obj_vec.data(), static_cast<std::streamsize>(obj_vec.size()));
  }
  module.reset();
  ReleaseContext({std::move(context), context_uses});
  // Pre-reserve an estimated page budget via TryReserveWithReclaim outside
  // link_mu_ (docs/lock_order.md §9). SlabJitLinkMemoryManager draws the exact
  // committed page bytes from `pre_reserved` (or non-reclaiming TryReserve) and
  // owns their release on deallocate()/abandon(); any unused remainder is
  // released immediately below.
  auto& mem_budget = ProcessMemoryBudget::Global();
  const size_t page_sz = slab_mm_->PageSize();
  const size_t obj_aligned =
      obj_vec.size() <= std::numeric_limits<size_t>::max() - (page_sz - 1U)
          ? ((obj_vec.size() + page_sz - 1U) & ~(page_sz - 1U))
          : obj_vec.size();
  const size_t initial_est =
      obj_aligned <= std::numeric_limits<size_t>::max() - 4U * page_sz
          ? obj_aligned + 4U * page_sz
          : obj_aligned;
  size_t pre_reserved = 0;
  if (mem_budget.TryReserveWithReclaim(MemoryPoolKind::kColumnar,
                                       initial_est)) {
    pre_reserved = initial_est;
  }
  auto release_unused_pre = [&mem_budget](size_t* rem) noexcept {
    if (rem != nullptr && *rem > 0) {
      mem_budget.Release(MemoryPoolKind::kColumnar, *rem);
      *rem = 0;
    }
  };
  std::unique_ptr<size_t, decltype(release_unused_pre)> pre_guard(
      &pre_reserved, release_unused_pre);

  const string buf_name = "tl_jit_obj_" + std::to_string(seq);
  llvm::orc::ResourceTrackerSP rt;
  vector<pair<string, void*>> resolved;
  resolved.reserve(exported.size());
  for (const auto& [orig, mangled] : exported) {
    (void)mangled;
    resolved.emplace_back(orig, nullptr);
  }
  size_t charge = 0;
  bool linked = false;
  for (int attempt = 0; attempt < 2; ++attempt) {
    std::unique_ptr<llvm::MemoryBuffer> obj_buf;
    if (attempt == 0) {
      obj_buf = llvm::MemoryBuffer::getMemBufferCopy(
          llvm::StringRef(obj_vec.data(), obj_vec.size()), buf_name);
    } else {
      obj_buf = make_unique<llvm::SmallVectorMemoryBuffer>(std::move(obj_vec),
                                                           buf_name, false);
    }
    SlabJitLinkMemoryManager::LinkBudgetScope scope{.pre_reserved =
                                                        &pre_reserved};
    bool ok = true;
    {
      const auto t_link = SteadyClock::now();
      std::scoped_lock lk(link_mu_);
      SlabJitLinkMemoryManager::ScopedLinkBudget scope_guard(*slab_mm_, &scope);
      try {
        rt = jit_->getMainJITDylib().createResourceTracker();
        auto fail = [&](llvm::Error err) {
          llvm::consumeError(std::move(err));
          llvm::consumeError(rt->remove());
          rt.reset();
          ok = false;
        };
        if (llvm::Error err = jit_->addObjectFile(rt, std::move(obj_buf))) {
          fail(std::move(err));
        } else {
          for (size_t i = 0; i < exported.size(); ++i) {
            auto sym = jit_->lookup(exported[i].second);
            if (!sym) {
              fail(sym.takeError());
              break;
            }
            resolved[i].second = sym->toPtr<void*>();
          }
        }
      } catch (...) {
        if (rt) {
          llvm::consumeError(rt->remove());
          rt.reset();
        }
        throw;
      }
      compile_us.jitlink += ElapsedUs(t_link);
    }
    if (ok) {
      charge = scope.committed_standard;
      linked = true;
      break;
    }
    if (attempt == 1) break;
    // Retry once outside link_mu_ if linking failed due to reclaimable slab
    // space or a kColumnar shortfall beyond the initial estimate.
    if (scope.slab_exhausted) {
      const size_t want = std::max(scope.slab_needed, page_sz);
      if (JitCacheRegistry::Global().Reclaim(
              want, JitCacheRegistry::Mode::kReleaseCode) == 0) {
        break;
      }
      continue;
    }
    if (scope.shortfall > 0) {
      if (!mem_budget.TryReserveWithReclaim(MemoryPoolKind::kColumnar,
                                            scope.shortfall)) {
        break;
      }
      pre_reserved += scope.shortfall;
      continue;
    }
    break;
  }
  pre_guard.reset();
  if (!linked) {
    return nullptr;
  }
  auto release_rt = [this](llvm::orc::ResourceTrackerSP* p) noexcept {
    if (p != nullptr && *p) {
      RemoveTracker(*p);
      p->reset();
    }
  };
  std::unique_ptr<llvm::orc::ResourceTrackerSP, decltype(release_rt)> rt_guard(
      &rt, release_rt);
  compile_us.total = compile_us.tm + compile_us.ir_build + compile_us.verify +
                     compile_us.middle_end + compile_us.backend +
                     compile_us.jitlink;
  std::shared_ptr<JitKernelStatsEntry> stats_entry;
  if (!dump_dir.empty()) {
    stats_entry = std::make_shared<JitKernelStatsEntry>();
    stats_entry->dump_dir = std::move(dump_dir);
    stats_entry->tag = tag_str;
    stats_entry->seq = seq;
    stats_entry->tier = tier;
    stats_entry->compile_us = compile_us;
  }
  auto handle = std::make_shared<CompiledModuleHandle>(
      std::move(rt), std::move(resolved), charge, /*charged_to_budget=*/false,
      stats_entry);
  (void)rt_guard.release();
  if (stats_entry) {
    JitStatsRegistry::Global().Add(std::move(stats_entry));
  }
  total_compiles_.fetch_add(1, kRelaxed);
  compiles_by_tier_[static_cast<size_t>(tier)].fetch_add(1, kRelaxed);
  return handle;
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
void DisableFnLoopLicm(llvm::Function& fn) { DisableLoopLicm(fn); }
bool IsJitOptDisabled() noexcept { return g_disable_jit_opt_env.Get(); }
bool CanRunAsyncJit() noexcept {
  if (g_jit_sync_env.Get() || IsJitProcessExiting()) return false;
  if (const char* dump_dir = platform::GetEnv("TINYLAMB_JIT_DUMP_DIR");
      dump_dir != nullptr && *dump_dir != '\0') {
    return false;
  }
  try {
    return ParallelWorkerCount(2) > 1;
  } catch (...) {
    return false;
  }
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
uint64_t TotalJitContextReusesForTest() noexcept {
#ifdef TINYLAMB_HAS_LLVM
  const auto* engine = g_jit_engine_instance.load(std::memory_order_acquire);
  return engine ? engine->ContextReusesForTest() : 0;
#else
  return 0;
#endif
}
size_t IdleJitContextsForTest() noexcept {
#ifdef TINYLAMB_HAS_LLVM
  const auto* engine = g_jit_engine_instance.load(std::memory_order_acquire);
  return engine ? engine->IdleContextsForTest() : 0;
#else
  return 0;
#endif
}
uint16_t PreferJitVectorWidth() noexcept {
  const uint8_t tag = g_prefer_vector_width_env.Get();
  return tag == 1 ? uint16_t{256} : (tag == 2 ? uint16_t{512} : uint16_t{0});
}
void FlushJitStatsForTest() noexcept {
#ifdef TINYLAMB_HAS_LLVM
  JitStatsRegistry::Global().Flush();
#endif
}
#ifdef TINYLAMB_HAS_LLVM
JitSlabStatsForTest SharedOrcJitEngine::SlabStatsForTest() const noexcept {
  return slab_mm_ ? slab_mm_->Stats() : JitSlabStatsForTest{};
}
size_t SharedOrcJitEngine::SetSlabCapForTest(
    size_t max_committed_bytes) noexcept {
  return slab_mm_ ? slab_mm_->SetMaxCommittedForTest(max_committed_bytes) : 0;
}
#endif
JitSlabStatsForTest GetJitSlabStatsForTest() noexcept {
#ifdef TINYLAMB_HAS_LLVM
  const auto* engine = g_jit_engine_instance.load(std::memory_order_acquire);
  return engine ? engine->SlabStatsForTest() : JitSlabStatsForTest{};
#else
  return {};
#endif
}
ScopedJitSlabCapForTest::ScopedJitSlabCapForTest(
    size_t max_committed_bytes) noexcept {
#ifdef TINYLAMB_HAS_LLVM
  DrainBackgroundTasksForTest();
  auto& engine = SharedOrcJitEngine::Global();
  if (engine.Available()) {
    prev_ = engine.SetSlabCapForTest(max_committed_bytes);
    active_ = true;
  }
#else
  (void)max_committed_bytes;
  (void)prev_;
  (void)active_;
#endif
}
ScopedJitSlabCapForTest::~ScopedJitSlabCapForTest() noexcept {
#ifdef TINYLAMB_HAS_LLVM
  DrainBackgroundTasksForTest();
  if (active_ && !IsJitProcessExiting()) {
    (void)SharedOrcJitEngine::Global().SetSlabCapForTest(prev_);
    g_jit_reclaim_epoch.fetch_add(1, std::memory_order_release);
  }
#else
  (void)prev_;
  (void)active_;
#endif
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
using Agg = JitStageAggKind;
using OptK = optional<JitInt64Kernels>;
using Clock = std::chrono::steady_clock;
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
    const uint64_t code_bytes =
        layout.fastlanes ? (uint64_t{128} * layout.bits)
                         : (((col.first_row + count) * layout.bits + 7) / 8);
    const uint64_t null_words =
        col.nulls != nullptr
            ? ((static_cast<uint64_t>(col.null_offset) + count + 63ULL) / 64ULL)
            : 0ULL;
    if (!MakeByteSpan(col.codes.data(), 0, code_bytes, 1, &sp) ||
        ByteSpansOverlap(out_sp, sp) ||
        !MakeByteSpan(col.nulls, 0, null_words, sizeof(uint64_t), &sp) ||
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
bool CheckGroupAggDisjoint(
    const AggStateLayout& layout, span<const JitGroupAggSpec> specs,
    const uint32_t* gids, size_t count, const int64_t* const* col_vals,
    const uint64_t* const* col_nulls, const uint8_t* state_buf,
    const uint32_t* mapping, size_t offset, const uint32_t* multiplicities,
    JitInt64Kernels::GroupedAggEncoding encoding) noexcept {
  if (state_buf == nullptr || layout.record_bytes == 0) return false;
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
      if (encoding == JitInt64Kernels::GroupedAggEncoding::kExpanded) {
        step = w;
        if (step > count - i) break;
      }
    }
    i += step;
  }
  const size_t agg_count = specs.size();
  const uint64_t gid_span = (uint64_t{max_gid} - min_gid) + 1;
  size_t state_start = 0, state_len = 0;
  ByteSpan state_sp{};
  if (!CheckedMulBytes(min_gid, layout.record_bytes, &state_start) ||
      !CheckedMulBytes(gid_span, layout.record_bytes, &state_len) ||
      !MakeByteSpan(state_buf, state_start, state_len, 1, &state_sp)) {
    return FailOverlap();
  }
  auto check_in = [&](ByteSpan in) noexcept -> bool {
    return !ByteSpansOverlap(state_sp, in);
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
bool CheckGroupAggDenseDisjoint(
    const AggStateLayout& layout, span<const JitGroupAggSpec> specs,
    const JitInt64Kernels::GroupedAggStageArgs& args, uint64_t eff_span,
    uint32_t eff_miss_cap) noexcept {
  if (args.state_buf == nullptr || layout.record_bytes == 0 ||
      args.dense_keys == nullptr) {
    return false;
  }
  if (args.offset > std::numeric_limits<size_t>::max() - args.count) {
    return FailOverlap();
  }
  uint64_t min_key_phys = std::numeric_limits<uint64_t>::max();
  uint64_t max_key_phys = 0;
  uint64_t min_dg = std::numeric_limits<uint64_t>::max(), max_dg = 0;
  bool saw_dg = false;
  uint32_t min_gid = UINT32_MAX, max_gid = 0;
  uint64_t min_hit_phys = std::numeric_limits<uint64_t>::max();
  uint64_t max_hit_phys = 0;
  uint64_t min_hit_log = std::numeric_limits<uint64_t>::max();
  uint64_t max_hit_log = 0;
  bool saw_hit = false;
  uint32_t misses = 0;
  size_t last_i = 0;
  for (size_t i = 0; i < args.count; ++i) {
    last_i = i;
    const size_t logical = args.offset + i;
    const uint64_t phys = args.mapping != nullptr
                              ? uint64_t{args.mapping[logical]}
                              : uint64_t{logical};
    min_key_phys = std::min(min_key_phys, phys);
    max_key_phys = std::max(max_key_phys, phys);
    const bool is_null =
        args.dense_key_nulls != nullptr &&
        (((args.dense_key_nulls[phys >> 6] >> (phys & 63U)) & 1ULL) != 0ULL);
    uint32_t gid = UINT32_MAX;
    if (is_null) {
      gid = args.dense_null_gid;
    } else {
      const uint64_t off = static_cast<uint64_t>(args.dense_keys[phys]) -
                           static_cast<uint64_t>(args.dense_base);
      if (off < eff_span) {
        saw_dg = true;
        min_dg = std::min(min_dg, off);
        max_dg = std::max(max_dg, off);
        gid = args.dense_gids[static_cast<size_t>(off)];
      }
    }
    if (gid == UINT32_MAX) {
      if (i > UINT16_MAX || misses >= eff_miss_cap) break;
      ++misses;
    } else {
      saw_hit = true;
      min_gid = std::min(min_gid, gid);
      max_gid = std::max(max_gid, gid);
      min_hit_phys = std::min(min_hit_phys, phys);
      max_hit_phys = std::max(max_hit_phys, phys);
      min_hit_log = std::min(min_hit_log, uint64_t{logical});
      max_hit_log = std::max(max_hit_log, uint64_t{logical});
    }
  }
  ByteSpan state_sp{}, miss_rows_sp{}, miss_cnt_sp{};
  if (saw_hit) {
    const uint64_t gid_span = (uint64_t{max_gid} - min_gid) + 1;
    size_t state_start = 0, state_len = 0;
    if (!CheckedMulBytes(min_gid, layout.record_bytes, &state_start) ||
        !CheckedMulBytes(gid_span, layout.record_bytes, &state_len) ||
        !MakeByteSpan(args.state_buf, state_start, state_len, 1, &state_sp)) {
      return FailOverlap();
    }
  }
  if (eff_miss_cap > 0 && !MakeByteSpan(args.miss_rows, 0, eff_miss_cap,
                                        sizeof(uint16_t), &miss_rows_sp)) {
    return FailOverlap();
  }
  if (args.miss_count != nullptr &&
      !MakeByteSpan(args.miss_count, 0, 1, sizeof(uint32_t), &miss_cnt_sp)) {
    return FailOverlap();
  }
  if (ByteSpansOverlap(state_sp, miss_rows_sp) ||
      ByteSpansOverlap(state_sp, miss_cnt_sp) ||
      ByteSpansOverlap(miss_rows_sp, miss_cnt_sp)) {
    return FailOverlap();
  }
  auto check_in = [&](ByteSpan in) noexcept -> bool {
    return !ByteSpansOverlap(state_sp, in) &&
           !ByteSpansOverlap(miss_rows_sp, in) &&
           !ByteSpansOverlap(miss_cnt_sp, in);
  };
  const uint64_t visited = uint64_t{last_i} + 1;
  const uint64_t key_span = (max_key_phys - min_key_phys) + 1;
  const uint64_t kw_min = min_key_phys >> 6;
  const uint64_t kw_span = (max_key_phys >> 6) - kw_min + 1;
  ByteSpan sp{};
  if (!MakeByteSpan(args.mapping, args.offset, visited, sizeof(uint32_t),
                    &sp) ||
      !check_in(sp) ||
      !MakeByteSpan(args.dense_keys, min_key_phys, key_span, sizeof(int64_t),
                    &sp) ||
      !check_in(sp) ||
      !MakeByteSpan(args.dense_key_nulls, kw_min, kw_span, sizeof(uint64_t),
                    &sp) ||
      !check_in(sp)) {
    return FailOverlap();
  }
  if (saw_dg && (!MakeByteSpan(args.dense_gids, min_dg, (max_dg - min_dg) + 1,
                               sizeof(uint32_t), &sp) ||
                 !check_in(sp))) {
    return FailOverlap();
  }
  // Prologue loads col_vals[a]/col_nulls[a] pointers when `!defer_col_loads`
  // even on all-miss batches, so check pointer-array spans before `saw_hit`.
  for (size_t a = 0; a < specs.size(); ++a) {
    const auto& spec = specs[a];
    if (spec.kind != Agg::kCountStar && spec.kind != Agg::kCountExpr &&
        args.col_vals != nullptr &&
        (!MakeByteSpan(args.col_vals, a, 1, sizeof(const int64_t*), &sp) ||
         !check_in(sp))) {
      return FailOverlap();
    }
    if (spec.nullable && spec.kind != Agg::kCountStar &&
        args.col_nulls != nullptr &&
        (!MakeByteSpan(args.col_nulls, a, 1, sizeof(const uint64_t*), &sp) ||
         !check_in(sp))) {
      return FailOverlap();
    }
  }
  if (!saw_hit) return true;
  for (size_t a = 0; a < specs.size(); ++a) {
    const auto& spec = specs[a];
    const uint64_t r_min = spec.logical ? min_hit_log : min_hit_phys;
    const uint64_t r_max = spec.logical ? max_hit_log : max_hit_phys;
    const uint64_t r_span = (r_max - r_min) + 1;
    if (spec.kind != Agg::kCountStar && spec.kind != Agg::kCountExpr &&
        args.col_vals != nullptr) {
      if (!MakeByteSpan(args.col_vals[a], r_min, r_span, sizeof(int64_t),
                        &sp) ||
          !check_in(sp)) {
        return FailOverlap();
      }
    }
    if (spec.nullable && spec.kind != Agg::kCountStar &&
        args.col_nulls != nullptr) {
      const uint64_t w_min = r_min >> 6;
      const uint64_t w_span = (r_max >> 6) - w_min + 1;
      if (!MakeByteSpan(args.col_nulls[a], w_min, w_span, sizeof(uint64_t),
                        &sp) ||
          !check_in(sp)) {
        return FailOverlap();
      }
    }
  }
  return true;
}
}  // namespace
struct JitInt64Kernels::Impl : std::enable_shared_from_this<Impl> {
  static OptK Wrap(shared_ptr<Impl> p, bool cache_hit) {
    return p ? OptK(JitInt64Kernels(std::move(p), cache_hit)) : std::nullopt;
  }
  enum class Variant : uint8_t {
    kHot = 0,   // Dense, no input null bitmaps
    kWarm = 1,  // Dense, at least one input null bitmap
    kGen = 2,   // Selected-row
  };
  static constexpr size_t kVariantCount = 3;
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
    StageProgram stage_ir;
    StageOptResult filter_opt;
    vector<StageOptResult> proj_opts;
    vector<StageAggBinding> reduce_aggs;
    bool use_opt_facts{false};
    bool wp_all_unchecked{false};
    uint16_t prefer_vector_width{0};

    bool is_hot_iota_filter{false};
    optional<LambScalar> hot_filter;
    StageOptResult hot_filter_opt;
    optional<LambScalar> hot_proj;
    vector<const LambScalar*> hot_proj_ptrs;
    vector<StageOptResult> hot_proj_opts;
    vector<uint32_t> hot_input_map;
    string hot_cache_key;

    [[nodiscard]] size_t EstimateBytes() const noexcept {
      auto lamb_bytes = [](const LambScalar& p) noexcept -> size_t {
        return p.code.capacity() * sizeof(LambScalar::Inst) +
               p.outputs.capacity() * sizeof(uint32_t) +
               p.masks.capacity() * sizeof(uint32_t) +
               p.extra_operands.capacity() * sizeof(uint32_t) +
               p.imm_words.capacity() * sizeof(int64_t);
      };
      size_t bytes = sizeof(StageRecipe);
      if (filter) bytes += lamb_bytes(*filter);
      if (hot_filter) bytes += lamb_bytes(*hot_filter);
      if (hot_proj) bytes += lamb_bytes(*hot_proj);
      bytes += hot_filter_opt.facts.capacity() * sizeof(ScalarInstFacts);
      bytes += hot_proj_ptrs.capacity() * sizeof(const LambScalar*);
      for (const auto& po : hot_proj_opts) {
        bytes += po.facts.capacity() * sizeof(ScalarInstFacts);
      }
      bytes += hot_input_map.capacity() * sizeof(uint32_t);
      bytes += hot_cache_key.capacity();
      bytes += programs.capacity() * sizeof(LambScalar);
      for (const auto& p : programs) bytes += lamb_bytes(p);
      bytes += program_ptrs.capacity() * sizeof(const LambScalar*);
      bytes += links.sources.capacity() * sizeof(vector<uint32_t>);
      for (const auto& s : links.sources) {
        bytes += s.capacity() * sizeof(uint32_t);
      }
      bytes += links.aliases.capacity() * sizeof(LambScalar::Dominance::Alias);
      bytes +=
          decimal_storage.capacity() * sizeof(vector<LambScalar::DecimalInput>);
      for (const auto& d : decimal_storage) {
        bytes += d.capacity() * sizeof(LambScalar::DecimalInput);
      }
      bytes += decimal_spans.capacity() *
               sizeof(span<const LambScalar::DecimalInput>);
      bytes += stage_ir.domains.capacity() * sizeof(StageProgram::Domain);
      bytes += stage_ir.ops.capacity() * sizeof(StageProgram::Op);
      bytes += stage_ir.input_cols.capacity() * sizeof(size_t);
      bytes += stage_ir.output_slots.capacity() * sizeof(size_t);
      bytes +=
          stage_ir.passthrough.capacity() * sizeof(StageProgram::Passthrough);
      bytes += stage_ir.regions.capacity() * sizeof(StageProgram::KernelRegion);
      bytes += filter_opt.facts.capacity() * sizeof(ScalarInstFacts);
      bytes += proj_opts.capacity() * sizeof(StageOptResult);
      for (const auto& o : proj_opts) {
        bytes += o.facts.capacity() * sizeof(ScalarInstFacts);
      }
      bytes += reduce_aggs.capacity() * sizeof(StageAggBinding);
      return bytes;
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
    uint32_t frame{};  // 0 = filter, 1 + i = programs[i]
    uint32_t word_off{};
    LambScalar::DerivedKind kind{};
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
    uint64_t* oow_scratch{nullptr};      // alignas(64) [8]
    const int64_t* dvals[kMaxReduceStageAggs]{};
    const uint64_t* dnulls[kMaxReduceStageAggs]{};
    int32_t w0[kMaxReduceStageAggs]{};
  };
  // Executes a single tile [start, end) with end - start <= kWindowMaxRows.
  using ReduceFn = uint64_t (*)(const ReduceExecDesc*, uint64_t, uint64_t);
  static OptK Compile(span<const LambScalar* const> programs,
                      const LambScalar* filter,
                      span<const JitPackedLayout> layouts,
                      span<const uint8_t> input_columns,
                      LambScalar::Columns columns = {},
                      LambScalar::DecimalInputs decimal_inputs = {},
                      bool compile_on_miss = true,
                      const StageProgram* stage = nullptr,
                      const StageInputGuards* guards = nullptr,
                      span<const StageAggBinding> reduce_aggs = {});
#ifdef TINYLAMB_HAS_LLVM
  StageFn CompileVariantUnlocked(
      Variant v, shared_ptr<const jit_detail::CompiledModuleHandle>* out_jit,
      bool* permanent_error, bool* already_charged) const;
  StageFn EnsureVariant(Variant v, bool block_if_busy = false) noexcept;
  ReduceFn EnsureReduceFn(bool two_limb, bool block_if_busy = false) noexcept;
  bool ScheduleReduceAsync(bool two_limb) noexcept;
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
  string cache_key;
  std::unique_ptr<StageRecipe> recipe;
  vector<StageInputSlot> input_slots;
  vector<S8DerivedRef> s8_derived_refs;
  vector<LambScalar::Dominance::Alias> aliases;
  vector<SameFrameAlias> same_frame_aliases;
  PackedFn packed_selection{};
  array<std::atomic<ReduceFn>, 2> reduce_fns{};  // 0 = 3-limb, 1 = 2-limb
  array<std::atomic<uint64_t>, 2> reduce_failed_epoch{};
  array<std::atomic<bool>, 2> reduce_in_flight{};
  array<std::atomic<uint8_t>, 2> reduce_submit_retries{};
#ifdef TINYLAMB_HAS_LLVM
  array<shared_ptr<const jit_detail::CompiledModuleHandle>, 2> reduce_jits{};
#endif
  vector<StageAggBinding> reduce_aggs;
  AggStateLayout reduce_layout;
  size_t reduce_expr_count{0};
  bool is_reduce{false};
  bool reduce_all_sum_double{false};
  bool reduce_any_sum_double{false};
  bool reduce_default_two_limb{false};
  array<JitPackedLayout, kMaxJitCols> layouts{};
  size_t column_count{};
  size_t cache_charged_bytes{};
  unsigned simd_width{};
  bool is_stage{};
  LambScalar::Bindings filter_bindings{};
  bool needs_arena{};
  ProcessMemoryCharge output_charge{MemoryPoolKind::kColumnar};
  vector<LambScalar::Bindings> output_bindings;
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
  };
  static_assert(sizeof(GroupAggDesc) == 48 &&
                offsetof(GroupAggDesc, values) == 0 &&
                offsetof(GroupAggDesc, nulls) == 8 &&
                offsetof(GroupAggDesc, mapping) == 16 &&
                offsetof(GroupAggDesc, weights) == 24 &&
                offsetof(GroupAggDesc, offset) == 32 &&
                offsetof(GroupAggDesc, flags) == 40);
  // Extends `GroupAggDesc` (identical `[0, 48)` prefix) with 1-pass K2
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
  };
  static_assert(sizeof(GroupAggDenseDesc) == 112 &&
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
                offsetof(GroupAggDenseDesc, miss_cap) == 104);
  enum class GroupAggVariant : uint8_t {
    kExec = 0,      // dense unweighted multi-group (tinylamb_group_agg_exec)
    kWeighted = 1,  // weighted runs (tinylamb_group_agg_exec_weighted_cold)
    kGen = 2,       // mapped / nullable-gid / fallback
    kSingle = 3,    // single-group SSA-PHI / K5b
    kDense = 4,     // 1-pass K2 DenseArray (tinylamb_group_agg_dense)
  };
  static constexpr size_t kGroupAggVariantCount = 5;
  using GroupAggFn = uint64_t (*)(const uint32_t*, uint64_t,
                                  const GroupAggDesc*, uint8_t*);
  using GroupAggDenseFn = uint64_t (*)(const uint32_t*, uint64_t,
                                       const GroupAggDenseDesc*, uint8_t*);
  alignas(64) array<std::atomic<void*>, kGroupAggVariantCount> group_agg_fns{};
  array<std::atomic<uint64_t>, kGroupAggVariantCount> group_agg_failed_epoch{};
  std::mutex group_agg_mu_;
#ifdef TINYLAMB_HAS_LLVM
  array<shared_ptr<const jit_detail::CompiledModuleHandle>,
        kGroupAggVariantCount>
      group_agg_jits{};
  void* EnsureGroupAggVariant(GroupAggVariant v) noexcept;
#endif
  string group_agg_cache_key;
  unsigned group_agg_simd_w{0};
  uint16_t group_agg_prefer_w{0};
  bool group_agg_enable_single{false};
  AggStateLayout group_agg_layout{};
  size_t group_agg_count{0};
  bool group_agg_uses_two_sum{false};
  array<JitGroupAggSpec, 32> group_agg_specs{};
  struct SortColDesc {
    const void* const* col_vals{nullptr};
    const uint64_t* const* col_nulls{nullptr};
    const uint32_t* selection{nullptr};
    uint64_t const_mask{0};
    uint64_t const_null_mask{0};
    uint64_t flags{0};
  };
  static_assert(sizeof(SortColDesc) == 48 &&
                offsetof(SortColDesc, col_vals) == 0 &&
                offsetof(SortColDesc, col_nulls) == 8 &&
                offsetof(SortColDesc, selection) == 16 &&
                offsetof(SortColDesc, const_mask) == 24 &&
                offsetof(SortColDesc, const_null_mask) == 32 &&
                offsetof(SortColDesc, flags) == 40);
  struct SortFenceDesc {
    const void* const* col_vals{nullptr};
    const uint64_t* const* col_nulls{nullptr};
    const uint32_t* selection{nullptr};
    const uint8_t* fence_key{nullptr};
    uint8_t* out_keys{nullptr};
    uint64_t const_mask{0};
    uint64_t const_null_mask{0};
    uint64_t flags{0};  // bit 0: strict_less, bit 1: need_rest_on_accept
  };
  static_assert(sizeof(SortFenceDesc) == 64 &&
                offsetof(SortFenceDesc, col_vals) == 0 &&
                offsetof(SortFenceDesc, col_nulls) == 8 &&
                offsetof(SortFenceDesc, selection) == 16 &&
                offsetof(SortFenceDesc, fence_key) == 24 &&
                offsetof(SortFenceDesc, out_keys) == 32 &&
                offsetof(SortFenceDesc, const_mask) == 40 &&
                offsetof(SortFenceDesc, const_null_mask) == 48 &&
                offsetof(SortFenceDesc, flags) == 56);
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
  using SortFenceColsFn = uint64_t (*)(uint64_t, const SortFenceDesc*,
                                       uint32_t*, uint8_t*);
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
  jit_detail::JitCompileTier tier{jit_detail::JitCompileTier::kTierB};
  std::atomic<double> compile_ms{0.0};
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
    jit_detail::SingleflightJitCache<string, KernelImplPtr>;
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
inline void Ret(IrUnit& u, Val* v) { u.b.CreateRet(v); }
inline Val* I8(IrUnit& u, uint8_t v) { return u.b.getInt8(v); }
inline Val* BFalse(IrUnit& u) { return u.b.getFalse(); }
inline Val* BTrue(IrUnit& u) { return u.b.getTrue(); }
Int64KernelCache& Int64KernelsCache() {
  // Per-cache caps sum to 32 + 8 = 40 MiB <= kDefaultGlobalBudgetBytes
  // (64 MiB), governed by JitCacheRegistry's ScopedReclaimHook and kColumnar
  // budget (M8).
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const cache = new Int64KernelCache(
      512, size_t{32} << 20, /*metadata_bytes=*/0,
#ifdef TINYLAMB_HAS_LLVM
      [](const KernelImplPtr& impl) noexcept {
        return impl &&
               impl->variant_fns[static_cast<size_t>(
                                     JitInt64Kernels::Impl::Variant::kHot)]
                       .load(std::memory_order_acquire) != nullptr;
      }
#else
      nullptr
#endif
  );
  return *cache;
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
    std::array<uint64_t, kMaxSpecialized> versions{};
    uint8_t count{0};
    bool has_all_unchecked{false};
  };

  StageVersionBudget() {
    jit_detail::JitCacheRegistry::Global().RegisterCache(
        [this](size_t, jit_detail::JitCacheRegistry::Mode) -> size_t {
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
  std::array<Slot, kBuckets> slots_{};
};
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
  enum class StageVariant : uint8_t {
    kEntry = 0,
    kSingleHot = 2,
    kSingleWarm = 3,
    kSingleGen = 4,
    kPackedEdge = 5,
    kReduceSel = 6,
  };
  enum class GroupAggMode : uint8_t {
    kEntry = 0,
    kSingle = 1,
    kGen = 2,
    kWeighted = 3,
    kDenseKey = 4,
  };

  explicit CodegenBuilder(IrUnit& unit) : u(unit) {}
  bool EmitGroupedAggStage(span<const JitGroupAggSpec> specs,
                           string_view fn_name, unsigned simd_width = 0,
                           GroupAggMode mode = GroupAggMode::kEntry,
                           LFn* precreated_outer = nullptr);
  bool EmitSortStage(span<const JitSortKeySpec> keys,
                     const SortKeyLayout& layout, int only_variant = -1);
  void EmitStage(span<const LambScalar* const> programs,
                 const LambScalar* filter, span<const JitPackedLayout> layouts,
                 span<const uint8_t> input_columns,
                 const LambScalar::Dominance& links,
                 LambScalar::DecimalInputs decimal_inputs,
                 const StageProgram& stage_ir, unsigned simd_width = 0,
                 bool use_opt_facts = true,
                 const StageInputGuards* guards = nullptr,
                 LambScalar::Columns frame_columns = {},
                 StageVariant variant = StageVariant::kEntry,
                 LFn* precreated_outer = nullptr, bool wp_all_unchecked = false,
                 const StageOptResult* precomputed_filter_opt = nullptr,
                 span<const StageOptResult> precomputed_proj_opts = {},
                 span<const StageAggBinding> reduce_aggs = {},
                 bool reduce_two_limb = false);

 private:
  struct AliasTag {
    llvm::MDNode* scope;
    llvm::MDNode* noalias;
  };

  static void TagAlias(llvm::Instruction* inst, llvm::MDNode* scope,
                       llvm::MDNode* noalias) {
    if (scope) inst->setMetadata(llvm::LLVMContext::MD_alias_scope, scope);
    if (noalias) inst->setMetadata(llvm::LLVMContext::MD_noalias, noalias);
  }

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
                           callee->getName() == "TinylambExactAddWindow3")) {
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
JitInt64Kernels::JitInt64Kernels(shared_ptr<Impl> impl, bool cache_hit)
    : impl_(std::move(impl)), cache_hit_(cache_hit) {}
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
bool JitInt64Kernels::WarmStageVariantForTest(uint8_t variant) const noexcept {
#ifdef TINYLAMB_HAS_LLVM
  if (!impl_) return false;
  if (!impl_->is_stage) {
    return impl_->packed_selection != nullptr;
  }
  if (variant >= Impl::kVariantCount) return false;
  auto v = static_cast<Impl::Variant>(variant);
  if (impl_->input_slots.empty() && v == Impl::Variant::kWarm) {
    v = Impl::Variant::kHot;
  }
  const auto vidx = static_cast<size_t>(v);
  if (v == Impl::Variant::kHot && impl_->recipe &&
      impl_->recipe->is_hot_iota_filter) {
    return true;
  }
  if (impl_->variant_fns[vidx].load(std::memory_order_acquire) != nullptr) {
    return true;
  }
  return impl_->EnsureVariant(v, /*block_if_busy=*/true) != nullptr;
#else
  (void)variant;
  return false;
#endif
}
OptK JitInt64Kernels::CompileSelection(
    const LambScalar& filter,
    span<const LambScalar::DecimalInput> decimal_inputs,
    const StageProgram* stage, const StageInputGuards* guards) {
  if (decimal_inputs.empty())
    return CompileStage(span<const LambScalar* const>{}, &filter, {}, {}, stage,
                        guards);
  const span<const LambScalar::DecimalInput> frames[] = {decimal_inputs};
  return CompileStage(span<const LambScalar* const>{}, &filter, {}, frames,
                      stage, guards);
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
                       /*compile_on_miss=*/true, stage, guards);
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
        (layout.raw_double && (layout.bits != 64 || layout.dictionary)) ||
        (layout.fastlanes &&
         (layout.bits == 0 || layout.bits > 64 || layout.msb_first ||
          layout.dictionary || layout.raw_double)))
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
    const StageProgram* stage, const StageInputGuards* guards) {
  if (decimal_inputs.empty())
    return LookupStage(span<const LambScalar* const>{}, &filter, {}, {}, stage,
                       guards);
  const span<const LambScalar::DecimalInput> frames[] = {decimal_inputs};
  return LookupStage(span<const LambScalar* const>{}, &filter, {}, frames,
                     stage, guards);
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
                                  const StageProgram* stage,
                                  const StageInputGuards* guards) {
  return Impl::Compile(programs, filter, {}, {}, columns, decimal_inputs,
                       /*compile_on_miss=*/false, stage, guards);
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
constexpr size_t kMaxPackedSimdCols = 12U;
constexpr uint32_t kMaxSimdInSets = 4U;

bool CanEmitSimdProgram(const LambScalar& program,
                        span<const LambScalar::DecimalInput> decimal_specs = {},
                        bool allow_speculative_slice = true) noexcept {
  using enum LambScalar::Kind;
  using DK = LambScalar::DerivedKind;
  using SF = ScalarFunctionId;
  using VT = ValueType;
  if (program.BorrowsOutput()) return false;
  auto ok_fixed = [](VT t) {
    return t == VT::kInt64 || t == VT::kDate || t == VT::kTime ||
           t == VT::kDouble;
  };
  bool has_numeric = false;
  bool has_slice = false;
  bool has_spec_slice = false;
  for (const auto& inst : program.code) {
    if (inst.type == VT::kNumeric) has_numeric = true;
    if (LambScalar::SliceInput(inst.type)) {
      has_slice = true;
      if (inst.kind == kCallBuiltin &&
          (inst.builtin == SF::kLower || inst.builtin == SF::kUpper)) {
        has_spec_slice = true;
      }
    }
  }
  if (has_spec_slice && !allow_speculative_slice) return false;
  if (!has_numeric && !has_spec_slice && program.NeedsArena()) return false;
  if (has_numeric || has_slice) {
    // Escaping kNumeric or SliceInput outputs stay on the scalar register path
    // rather than packed fixed-width SIMD.
    auto bad_root = [](VT t) {
      return t == VT::kNumeric || LambScalar::SliceInput(t);
    };
    if (program.outputs.empty()) {
      if (!program.code.empty() && bad_root(program.code.back().type)) {
        return false;
      }
    } else {
      for (const uint32_t out_id : program.outputs) {
        if (out_id < program.code.size() &&
            bad_root(program.code[out_id].type)) {
          return false;
        }
      }
    }
  }
  // E18: slice provenance & inline-imm tracking per instruction.
  //   0 = non-slice
  //   1 = memory-backed StringSlice (kInput, kFrameSlot, kImm, kNull)
  //   2 = synthetic in-register ASCII-folded <=12B slice (kLower/kUpper)
  vector<uint8_t> slice_kind;
  vector<uint8_t> slice_inl_imm;
  vector<uint8_t> has_slice_hdr;
  uint32_t dynamic_slice_cmps = 0;
  uint32_t simd_in_sets = 0;
  if (has_slice) {
    slice_kind.assign(program.code.size(), 0U);
    slice_inl_imm.assign(program.code.size(), 0U);
    if (program.num_frame_slots > 0 && program.num_derived > 0) {
      has_slice_hdr.assign(program.num_frame_slots, 0U);
      for (const auto& di : program.code) {
        if (di.kind == kDerivedFrame &&
            di.GetDerivedKind() == DK::kSliceHeader8 &&
            di.rhs < has_slice_hdr.size()) {
          has_slice_hdr[di.rhs] = 1U;
        }
      }
    }
  }
  // E10: packed Dec64 SIMD classification per instruction.
  //   0 = non-numeric
  //   1 = Dec64 i64 vector value (kInput kDec64, kNull, kPromoteNumeric,
  //       fitting kImm, or derived arithmetic/control-flow value)
  //   2 = root-mask kFrameSlot literal (exact prologue cmp, or i64-checked
  //       arith via deopt)
  //   3 = wide kImm literal (> i64 or scale > 18; exact prologue cmp only)
  vector<uint8_t> dec_kind;
  vector<optional<uint8_t>> dec_scale;
  if (has_numeric) {
    dec_kind.assign(program.code.size(), 0U);
    dec_scale.assign(program.code.size(), std::nullopt);
  }
  auto is_dec_i64_or_int = [&](size_t idx) noexcept {
    const auto& c = program.code[idx];
    if (c.type == VT::kNumeric) return dec_kind[idx] == 1U;
    return c.type == VT::kInt64 && !LambScalar::Predicate(c);
  };
  auto is_dec_any_or_int = [&](size_t idx) noexcept {
    const auto& c = program.code[idx];
    if (c.type == VT::kNumeric) return dec_kind[idx] != 0U;
    return c.type == VT::kInt64 && !LambScalar::Predicate(c);
  };
  auto scale_of = [&](size_t idx) noexcept -> optional<uint8_t> {
    return program.code[idx].type == VT::kNumeric ? dec_scale[idx]
                                                  : optional<uint8_t>{0U};
  };
  auto check_align = [&](size_t l_id, size_t r_id,
                         optional<uint8_t>& out_sc) noexcept -> bool {
    if (program.code[l_id].kind == kNull) {
      out_sc = scale_of(r_id);
      return true;
    }
    if (program.code[r_id].kind == kNull) {
      out_sc = scale_of(l_id);
      return true;
    }
    const auto ls = scale_of(l_id);
    const auto rs = scale_of(r_id);
    if (ls.has_value() && rs.has_value()) {
      const uint8_t d = *ls > *rs ? static_cast<uint8_t>(*ls - *rs)
                                  : static_cast<uint8_t>(*rs - *ls);
      if (d > 18U) return false;
      out_sc = std::max(*ls, *rs);
    }
    return true;
  };
  for (size_t i = 0; i < program.code.size(); ++i) {
    const auto& inst = program.code[i];
    if (inst.kind == kMask) continue;
    if (inst.kind == kDerivedFrame) {
      const DK dk = inst.GetDerivedKind();
      if (dk == DK::kInSetDesc) {
        if (inst.type != VT::kInt64 && inst.type != VT::kDate &&
            inst.type != VT::kTime && inst.type != VT::kVarChar) {
          return false;
        }
        continue;
      }
      if (dk != DK::kDivMagicI64 && dk != DK::kSliceHeader8) return false;
      continue;
    }
    const bool touches_slice =
        has_slice &&
        (LambScalar::SliceInput(inst.type) ||
         (inst.kind != kInput && inst.kind != kFrameSlot && inst.kind != kImm &&
          inst.kind != kNull && inst.kind != kEmptyIn && inst.lhs < i &&
          LambScalar::SliceInput(program.code[inst.lhs].type)) ||
         ((inst.kind == kBinary || inst.kind == kNullIf) && inst.rhs < i &&
          LambScalar::SliceInput(program.code[inst.rhs].type)));
    if (touches_slice) {
      switch (inst.kind) {
        case kInput:
          slice_kind[i] = 1U;
          break;
        case kImm:
          slice_kind[i] = 1U;
          if (inst.rhs <= StringSlice::kInlineLimit) slice_inl_imm[i] = 1U;
          break;
        case kFrameSlot:
          if (program.MaskOf(i) != LambScalar::kRootMask) return false;
          if ((inst.lhs >= has_slice_hdr.size() || !has_slice_hdr[inst.lhs]) &&
              !allow_speculative_slice) {
            return false;
          }
          slice_kind[i] = 1U;
          break;
        case kNull:
          slice_kind[i] = 1U;
          break;
        case kUnary:
          if ((inst.unary != UO::kIsNull && inst.unary != UO::kIsNotNull) ||
              slice_kind[inst.lhs] == 0U) {
            return false;
          }
          break;
        case kCallBuiltin: {
          if (inst.arity != 1U || slice_kind[inst.lhs] == 0U) return false;
          const VT src_t = program.code[inst.lhs].type;
          if (!LambScalar::SliceInput(inst.type) &&
              LambScalar::ByteLength(inst.builtin, src_t)) {
            break;
          }
          if (allow_speculative_slice && LambScalar::SliceInput(inst.type) &&
              (inst.builtin == SF::kLower || inst.builtin == SF::kUpper)) {
            slice_kind[i] = 2U;
            break;
          }
          return false;
        }
        case kBinary: {
          if (LambScalar::SliceInput(inst.type)) return false;
          if (slice_kind[inst.lhs] == 0U || slice_kind[inst.rhs] == 0U)
            return false;
          const BO op = inst.op;
          const bool ok_cmp =
              op == BO::kEquals || op == BO::kNotEquals ||
              op == BO::kLessThan || op == BO::kLessThanEquals ||
              op == BO::kGreaterThan || op == BO::kGreaterThanEquals ||
              op == BO::kIsDistinctFrom || op == BO::kIsNotDistinctFrom;
          if (!ok_cmp) return false;
          const auto& li = program.code[inst.lhs];
          const auto& ri = program.code[inst.rhs];
          if (LambScalar::IsLiteralLeaf(li.kind) &&
              LambScalar::IsLiteralLeaf(ri.kind)) {
            return false;
          }
          const bool is_eq = op == BO::kEquals || op == BO::kNotEquals ||
                             LambScalar::IsDistinct(op);
          const bool zero_call_eq =
              is_eq &&
              (slice_inl_imm[inst.lhs] != 0U || slice_inl_imm[inst.rhs] != 0U ||
               slice_kind[inst.lhs] == 2U || slice_kind[inst.rhs] == 2U);
          if (!zero_call_eq && ++dynamic_slice_cmps > 2U) return false;
          break;
        }
        case kInSet:
          if constexpr (std::endian::native != std::endian::little) {
            return false;
          }
          if (LambScalar::SliceInput(inst.type) || inst.type != VT::kInt64 ||
              program.code[inst.lhs].type != VT::kVarChar ||
              slice_kind[inst.lhs] == 0U || ++simd_in_sets > kMaxSimdInSets) {
            return false;
          }
          break;
        default:
          return false;
      }
      continue;
    }
    if (LambScalar::SliceInput(inst.type)) return false;
    if (!ok_fixed(inst.type) && !(has_numeric && inst.type == VT::kNumeric)) {
      return false;
    }
    const bool touches_num =
        has_numeric &&
        (inst.type == VT::kNumeric ||
         (inst.kind != kInput && inst.kind != kFrameSlot && inst.kind != kImm &&
          inst.kind != kNull && inst.kind != kEmptyIn && inst.lhs < i &&
          program.code[inst.lhs].type == VT::kNumeric) ||
         ((inst.kind == kBinary || inst.kind == kNullIf) && inst.rhs < i &&
          program.code[inst.rhs].type == VT::kNumeric));
    if (touches_num) {
      switch (inst.kind) {
        case kInput:
          if (inst.lhs >= decimal_specs.size() ||
              decimal_specs[inst.lhs].layout != DecimalLayout::kDec64 ||
              decimal_specs[inst.lhs].scale > Numeric128::kMaxNumericScale) {
            return false;
          }
          dec_kind[i] = 1U;
          dec_scale[i] = decimal_specs[inst.lhs].scale;
          break;
        case kImm: {
          const int64_t hi = program.imm_words[inst.lhs];
          const int64_t lo = program.imm_words[inst.lhs + 1];
          const auto sc =
              static_cast<uint64_t>(program.imm_words[inst.lhs + 2]);
          if (sc > Numeric128::kMaxScale) return false;
          const bool fits64 =
              (hi == (lo < 0 ? int64_t{-1} : int64_t{0})) && sc <= 18U;
          dec_kind[i] = fits64 ? 1U : 3U;
          dec_scale[i] = static_cast<uint8_t>(sc);
          break;
        }
        case kFrameSlot:
          if (program.MaskOf(i) != LambScalar::kRootMask) return false;
          dec_kind[i] = 2U;
          break;
        case kNull:
          dec_kind[i] = 1U;
          dec_scale[i] = uint8_t{0};
          break;
        case kPromoteNumeric:
          if (program.code[inst.lhs].type != VT::kInt64) return false;
          dec_kind[i] = 1U;
          dec_scale[i] = uint8_t{0};
          break;
        case kNullIfError:
          if (dec_kind[inst.lhs] == 0U || dec_kind[inst.lhs] == 3U)
            return false;
          dec_kind[i] = 1U;
          dec_scale[i] = dec_scale[inst.lhs];
          break;
        case kIfError:
        case kSelect:
        case kCoalesce: {
          const uint32_t y_id =
              inst.kind == kSelect ? program.SelectThen(i) : inst.lhs;
          const uint32_t n_id =
              inst.kind == kSelect ? program.SelectElse(i) : inst.rhs;
          if (dec_kind[y_id] == 0U || dec_kind[y_id] == 3U ||
              dec_kind[n_id] == 0U || dec_kind[n_id] == 3U) {
            return false;
          }
          if (!check_align(y_id, n_id, dec_scale[i])) return false;
          dec_kind[i] = 1U;
          break;
        }
        case kCast:
        case kSafeCast:
          if (!inst.predicate_result || dec_kind[inst.lhs] == 0U ||
              dec_kind[inst.lhs] == 3U) {
            return false;
          }
          break;
        case kUnary:
          if (inst.unary == UO::kIsNull || inst.unary == UO::kIsNotNull) {
            if (dec_kind[inst.lhs] == 0U) return false;
          } else if (inst.unary == UO::kMinus) {
            if (dec_kind[inst.lhs] == 0U || dec_kind[inst.lhs] == 3U)
              return false;
            dec_kind[i] = 1U;
            dec_scale[i] = dec_scale[inst.lhs];
          } else {
            return false;
          }
          break;
        case kCallBuiltin:
          if (inst.builtin == SF::kAbs && inst.arity == 1 &&
              dec_kind[inst.lhs] != 0U && dec_kind[inst.lhs] != 3U) {
            dec_kind[i] = 1U;
            dec_scale[i] = dec_scale[inst.lhs];
            break;
          }
          return false;
        case kNullIf:
        case kBinary: {
          if (!is_dec_any_or_int(inst.lhs) || !is_dec_any_or_int(inst.rhs))
            return false;
          if (LambScalar::IsComparisonPredicate(inst.op)) {
            const auto& li = program.code[inst.lhs];
            const auto& ri = program.code[inst.rhs];
            const bool l_lit = li.type == VT::kNumeric &&
                               (li.kind == kFrameSlot || li.kind == kImm);
            const bool r_lit = ri.type == VT::kNumeric &&
                               (ri.kind == kFrameSlot || ri.kind == kImm);
            if (l_lit && r_lit) return false;
            if (!l_lit && !r_lit) {
              optional<uint8_t> aligned;
              if (!check_align(inst.lhs, inst.rhs, aligned)) return false;
            }
            if (inst.kind == kNullIf) {
              if (li.type == VT::kNumeric) {
                if (dec_kind[inst.lhs] == 3U) return false;
                dec_kind[i] = 1U;
                dec_scale[i] = dec_scale[inst.lhs];
              }
            }
            break;
          }
          if (inst.kind == kBinary && inst.type == VT::kNumeric &&
              (inst.op == BO::kAdd || inst.op == BO::kSubtract ||
               inst.op == BO::kMultiply)) {
            if ((program.code[inst.lhs].type == VT::kNumeric &&
                 dec_kind[inst.lhs] == 3U) ||
                (program.code[inst.rhs].type == VT::kNumeric &&
                 dec_kind[inst.rhs] == 3U)) {
              return false;
            }
            if (!is_dec_i64_or_int(inst.lhs) && !is_dec_i64_or_int(inst.rhs)) {
              return false;
            }
            if (inst.op == BO::kMultiply) {
              const auto ls = scale_of(inst.lhs);
              const auto rs = scale_of(inst.rhs);
              if (ls.has_value() && rs.has_value()) {
                const unsigned sum_sc = static_cast<unsigned>(*ls) + *rs;
                if (sum_sc > Numeric128::kMaxScale) return false;
                dec_scale[i] = static_cast<uint8_t>(sum_sc);
              }
            } else {
              if (!check_align(inst.lhs, inst.rhs, dec_scale[i])) return false;
            }
            dec_kind[i] = 1U;
            break;
          }
          return false;
        }
        default:
          return false;
      }
      continue;
    }
    switch (inst.kind) {
      case kInput:
      case kFrameSlot:
      case kImm:
      case kNull:
      case kEmptyIn:
      case kCheckBool:
      case kIsError:
      case kNullIfError:
      case kIfError:
      case kSelect:
      case kCoalesce:
      case kInRange:
      case kCaseLut:
        break;
      case kInSet: {
        const VT lt = program.code[inst.lhs].type;
        if (inst.type != VT::kInt64 ||
            (lt != VT::kInt64 && lt != VT::kDate && lt != VT::kTime) ||
            ++simd_in_sets > kMaxSimdInSets) {
          return false;
        }
        break;
      }
      case kCast:
      case kSafeCast: {
        const VT st = program.code[inst.lhs].type;
        if (!ok_fixed(st)) return false;
        if ((st == VT::kTime || inst.type == VT::kTime) && st != inst.type &&
            !inst.predicate_result) {
          return false;
        }
        break;
      }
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
        const bool ok_round =
            (b == SF::kRound || b == SF::kFloor || b == SF::kCeil ||
             b == SF::kCeiling || b == SF::kTrunc || b == SF::kTruncate) &&
            inst.arity == 1;
        const bool ok_minmax =
            (b == SF::kGreatest || b == SF::kLeast) && inst.arity >= 1;
        const bool ok_date_part =
            inst.arity == 1 &&
            ((IsIntegerDatePart(b) &&
              (program.code[inst.lhs].type == VT::kDate ||
               (program.code[inst.lhs].type == VT::kTime &&
                LambScalar::IsTimeClockPart(b)))) ||
             (b == SF::kUnixDate && program.code[inst.lhs].type == VT::kDate) ||
             (b == SF::kDateFromUnixDate &&
              program.code[inst.lhs].type == VT::kInt64));
        if (!ok_round && !ok_minmax && !ok_date_part && b != SF::kSqrt &&
            b != SF::kIeeeDivide && b != SF::kBitCount && b != SF::kDiv &&
            b != SF::kMod && b != SF::kAbs && b != SF::kSign &&
            b != SF::kIsInf && b != SF::kIsNan && b != SF::kSafeAdd &&
            b != SF::kSafeSubtract && b != SF::kSafeMultiply &&
            b != SF::kSafeDivide && b != SF::kSafeNegate &&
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

[[maybe_unused]] bool CanEmitSimdStage(
    span<const LambScalar* const> programs, const LambScalar* filter,
    LambScalar::DecimalInputs decimal_inputs = {},
    bool allow_speculative_slice = true) noexcept {
  const size_t filter_off = filter ? 1U : 0U;
  auto fdec = [&](size_t frame) -> span<const LambScalar::DecimalInput> {
    return frame < decimal_inputs.size()
               ? decimal_inputs[frame]
               : span<const LambScalar::DecimalInput>{};
  };
  auto count_in_set_descs = [](const LambScalar& p) noexcept -> size_t {
    size_t cnt = 0;
    for (const auto& inst : p.code) {
      if (inst.kind == LambScalar::Kind::kDerivedFrame &&
          inst.GetDerivedKind() == LambScalar::DerivedKind::kInSetDesc) {
        ++cnt;
      }
    }
    return cnt;
  };
  size_t total_in_set_descs = filter ? count_in_set_descs(*filter) : 0U;
  if (filter && !CanEmitSimdProgram(*filter, fdec(0), allow_speculative_slice))
    return false;
  for (size_t i = 0; i < programs.size(); ++i) {
    if (!programs[i] || !CanEmitSimdProgram(*programs[i], fdec(filter_off + i),
                                            allow_speculative_slice))
      return false;
    total_in_set_descs += count_in_set_descs(*programs[i]);
  }
  if (total_in_set_descs > kMaxSimdInSets) return false;
  return filter != nullptr || !programs.empty();
}
}  // namespace
namespace {
[[nodiscard]] AggregationType StageAggToAggregationType(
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
[[nodiscard]] bool ReduceAggDecomposable(JitStageAggKind kind) noexcept {
  const AggregateTraits tr =
      GetAggregateTraits(StageAggToAggregationType(kind));
  return tr.ignores_nulls_default &&
         (tr.count_decomposable || tr.self_decomposable ||
          tr.supports_partial_mode);
}
[[nodiscard]] bool ValidReduceStageArgs(span<const StageAggBinding> aggs,
                                        span<const LambScalar* const> exprs,
                                        const LambScalar* filter) noexcept {
  if (aggs.empty() || aggs.size() > kMaxReduceStageAggs) return false;
  if (filter != nullptr && (!filter->outputs.empty() || !filter->Valid() ||
                            !filter->IsPredicate() || filter->NeedsArena())) {
    return false;
  }
  for (const LambScalar* e : exprs) {
    if (e == nullptr || !e->Valid() || e->NeedsArena() ||
        (!e->outputs.empty() && exprs.size() != 1U)) {
      return false;
    }
  }
  using enum JitStageAggKind;
  for (const auto& a : aggs) {
    if (a.spec.polymorphic || !ReduceAggDecomposable(a.spec.kind)) return false;
    if (a.spec.kind == kCountStar) {
      if (a.expr_index != StageAggBinding::kDirectInput || a.root_index != 0)
        return false;
      continue;
    }
    if (a.expr_index == StageAggBinding::kDirectInput) {
      if (a.root_index != 0) return false;
      continue;
    }
    if (a.expr_index >= exprs.size()) return false;
    const LambScalar& prog = *exprs[a.expr_index];
    const size_t nroots = prog.outputs.empty() ? 1U : prog.outputs.size();
    if (a.root_index >= nroots) return false;
    const uint32_t rid = prog.outputs.empty()
                             ? static_cast<uint32_t>(prog.code.size() - 1U)
                             : prog.outputs[a.root_index];
    const ValueType vt = prog.code[rid].type;
    switch (a.spec.kind) {
      case kCountStar:
      case kCountExpr:
        break;
      case kSumInt64:
        if (vt != ValueType::kInt64 && vt != ValueType::kDate) {
          return false;
        }
        break;
      case kMinInt64:
      case kMaxInt64:
        if (vt != ValueType::kInt64 && vt != ValueType::kDate &&
            vt != ValueType::kTime) {
          return false;
        }
        break;
      case kSumDouble:
      case kMinDouble:
      case kMaxDouble:
        if (vt != ValueType::kDouble) return false;
        break;
    }
  }
  return true;
}
}  // namespace
OptK JitInt64Kernels::CompileReduceStage(span<const StageAggBinding> aggs,
                                         span<const LambScalar* const> exprs,
                                         const LambScalar* filter,
                                         const StageProgram* stage) {
  if (!ValidReduceStageArgs(aggs, exprs, filter)) return std::nullopt;
  return Impl::Compile(exprs, filter, {}, {}, {}, {},
                       /*compile_on_miss=*/true, stage, nullptr, aggs);
}
OptK JitInt64Kernels::LookupReduceStage(span<const StageAggBinding> aggs,
                                        span<const LambScalar* const> exprs,
                                        const LambScalar* filter,
                                        const StageProgram* stage) {
  if (!ValidReduceStageArgs(aggs, exprs, filter)) return std::nullopt;
  return Impl::Compile(exprs, filter, {}, {}, {}, {},
                       /*compile_on_miss=*/false, stage, nullptr, aggs);
}
#ifndef TINYLAMB_HAS_LLVM
OptK JitInt64Kernels::Impl::Compile(
    span<const LambScalar* const>, const LambScalar*,
    span<const JitPackedLayout>, span<const uint8_t>, LambScalar::Columns,
    LambScalar::DecimalInputs, bool, const StageProgram*,
    const StageInputGuards*, span<const StageAggBinding>) {
  return std::nullopt;
}
#else
namespace {
void ApplyPreferVectorWidth(llvm::Module& mod, jit_detail::JitCompileTier tier,
                            uint16_t prefer_bits) {
  if (tier == jit_detail::JitCompileTier::kTierD || prefer_bits == 0U) return;
  const char* val = prefer_bits == 256U ? "256" : "512";
  for (auto& fn : mod) {
    if (!fn.isDeclaration()) fn.addFnAttr("prefer-vector-width", val);
  }
}

constexpr uint8_t kStageAbiVersion = 15;
constexpr size_t kMaxHotRemapInputs = 16;

uint32_t EffectiveNumInputs(const LambScalar& program) noexcept {
  uint32_t max_plus_one = 0;
  for (const auto& inst : program.code) {
    if (inst.kind == LambScalar::Kind::kInput && inst.lhs >= max_plus_one) {
      max_plus_one = inst.lhs + 1U;
    }
  }
  return max_plus_one;
}

void AppendLambScalarKey(const LambScalar* program, bool canonicalize_inputs,
                         string* key) {
  const auto n = program ? static_cast<uint32_t>(program->code.size()) : 0U;
  key->append(reinterpret_cast<const char*>(&n), sizeof(n));
  if (!program) return;
  const uint32_t eff_inputs =
      canonicalize_inputs ? EffectiveNumInputs(*program) : program->num_inputs;
  key->append(reinterpret_cast<const char*>(&eff_inputs), sizeof(eff_inputs));
  key->append(reinterpret_cast<const char*>(&program->num_frame_slots),
              sizeof(program->num_frame_slots));
  key->append(reinterpret_cast<const char*>(&program->num_derived),
              sizeof(program->num_derived));
  const auto roots = program->outputs.size();
  key->append(reinterpret_cast<const char*>(&roots), sizeof(roots));
  for (auto id : program->outputs)
    key->append(reinterpret_cast<const char*>(&id), sizeof(id));
  const auto mask_count = program->masks.size();
  key->append(reinterpret_cast<const char*>(&mask_count), sizeof(mask_count));
  for (auto m : program->masks)
    key->append(reinterpret_cast<const char*>(&m), sizeof(m));
  const auto extra_count = program->extra_operands.size();
  key->append(reinterpret_cast<const char*>(&extra_count), sizeof(extra_count));
  for (auto id : program->extra_operands)
    key->append(reinterpret_cast<const char*>(&id), sizeof(id));
  const auto imm_count = program->imm_words.size();
  key->append(reinterpret_cast<const char*>(&imm_count), sizeof(imm_count));
  for (auto w : program->imm_words)
    key->append(reinterpret_cast<const char*>(&w), sizeof(w));
  for (const auto& inst : program->code) {
    key->push_back(static_cast<char>(inst.kind));
    key->push_back(static_cast<char>(inst.predicate_result));
    if (inst.kind == LambScalar::Kind::kCallBuiltin) {
      key->push_back(static_cast<char>(inst.arity));
      key->append(reinterpret_cast<const char*>(&inst.builtin),
                  sizeof(inst.builtin));
    }
    key->push_back(static_cast<char>(inst.unary));
    key->push_back(static_cast<char>(inst.op));
    key->push_back(static_cast<char>(inst.type));
    key->append(reinterpret_cast<const char*>(&inst.lhs), sizeof(inst.lhs));
    key->append(reinterpret_cast<const char*>(&inst.rhs), sizeof(inst.rhs));
  }
}

bool IsTriviallyTrueHotExpr(const LambScalar& p, uint32_t root_id) noexcept {
  std::array<uint32_t, 64> stack{};
  size_t sp = 0;
  stack[sp++] = root_id;
  while (sp > 0) {
    const uint32_t id = stack[--sp];
    if (id >= p.code.size()) return false;
    const auto& inst = p.code[id];
    if (inst.kind == LambScalar::Kind::kUnary && inst.unary == UO::kIsNotNull &&
        inst.lhs < p.code.size() &&
        p.code[inst.lhs].kind == LambScalar::Kind::kInput) {
      continue;
    }
    if (inst.kind == LambScalar::Kind::kUnary && inst.unary == UO::kIsTrue &&
        inst.lhs < p.code.size()) {
      if (sp >= stack.size()) return false;
      stack[sp++] = inst.lhs;
      continue;
    }
    if (inst.kind == LambScalar::Kind::kBinary && inst.op == BO::kAnd) {
      if (sp + 2U > stack.size()) return false;
      stack[sp++] = inst.lhs;
      stack[sp++] = inst.rhs;
      continue;
    }
    return false;
  }
  return true;
}

bool IsTriviallyTrueHotFilter(const LambScalar& filter) noexcept {
  if (filter.code.empty() || filter.outputs.size() > 1U) return false;
  const uint32_t root = filter.outputs.empty()
                            ? static_cast<uint32_t>(filter.code.size() - 1U)
                            : filter.outputs[0];
  return IsTriviallyTrueHotExpr(filter, root);
}

bool StripHotIsNotNullFilter(const LambScalar& src, LambScalar* out,
                             vector<uint32_t>* input_map) {
  if (src.code.empty() || src.outputs.size() > 1U ||
      !src.extra_operands.empty()) {
    return false;
  }
  const bool has_masks = !src.masks.empty();
  if (has_masks && src.masks.size() != src.code.size()) return false;
  vector<uint32_t> collapsed_parent;
  if (has_masks) {
    collapsed_parent.resize(src.code.size() + 1U, 0U);
    for (size_t i = 0; i < src.code.size(); ++i) {
      const auto& inst = src.code[i];
      if (inst.kind == LambScalar::Kind::kMask &&
          inst.GetMaskOp() == LambScalar::MaskOp::kAndRight &&
          IsTriviallyTrueHotExpr(src, inst.lhs)) {
        collapsed_parent[i + 1U] = src.MaskOf(i);
      } else {
        collapsed_parent[i + 1U] = static_cast<uint32_t>(i + 1U);
      }
    }
  }
  auto eff_mask = [&](uint32_t m) noexcept -> uint32_t {
    if (!has_masks) return 0U;
    for (size_t step = 0; m != 0U && step <= src.code.size(); ++step) {
      if (m >= collapsed_parent.size() || collapsed_parent[m] == m) return m;
      m = collapsed_parent[m];
    }
    return m;
  };
  auto is_and_right_of = [&](uint32_t rhs_id, uint32_t lhs_id) noexcept {
    if (!has_masks) return true;
    const uint32_t rm = src.MaskOf(rhs_id);
    if (eff_mask(rm) == 0U) return true;
    if (rm == 0U || rm > src.code.size()) return false;
    const auto& minst = src.code[rm - 1U];
    return minst.kind == LambScalar::Kind::kMask &&
           minst.GetMaskOp() == LambScalar::MaskOp::kAndRight &&
           minst.lhs == lhs_id && eff_mask(src.MaskOf(rm - 1U)) == 0U;
  };
  const uint32_t root = src.outputs.empty()
                            ? static_cast<uint32_t>(src.code.size() - 1U)
                            : src.outputs[0];
  if (eff_mask(src.MaskOf(root)) != 0U) return false;
  vector<uint32_t> kept;
  vector<uint8_t> split_and(src.code.size(), 0);
  bool dropped_any = false;
  vector<uint32_t> work{root};
  while (!work.empty()) {
    const uint32_t id = work.back();
    work.pop_back();
    const auto& inst = src.code[id];
    if (inst.kind == LambScalar::Kind::kBinary && inst.op == BO::kAnd &&
        eff_mask(src.MaskOf(id)) == 0U &&
        eff_mask(src.MaskOf(inst.lhs)) == 0U &&
        is_and_right_of(inst.rhs, inst.lhs)) {
      split_and[id] = 1;
      work.push_back(inst.rhs);
      work.push_back(inst.lhs);
      continue;
    }
    if (IsTriviallyTrueHotExpr(src, id)) {
      dropped_any = true;
      continue;
    }
    kept.push_back(id);
  }
  if (!dropped_any || kept.empty()) return false;

  vector<uint8_t> live(src.code.size(), 0);
  vector<uint32_t> stack = kept;
  vector<uint64_t> used_derived;
  while (!stack.empty()) {
    const uint32_t id = stack.back();
    stack.pop_back();
    if (id >= src.code.size() || live[id] != 0) continue;
    if (split_and[id] != 0) return false;
    live[id] = 1;
    const uint32_t em = eff_mask(src.MaskOf(id));
    if (em != 0U && em <= src.code.size() && live[em - 1U] == 0) {
      stack.push_back(em - 1U);
    }
    const auto& inst = src.code[id];
    if (inst.kind == LambScalar::Kind::kCallBuiltin && inst.arity > 2) {
      return false;
    }
    src.ForEachDerivedUse(id, [&](LambScalar::DerivedKind dk, uint32_t slot) {
      used_derived.push_back(LambScalar::DerivedUseKey(dk, slot));
    });
    src.ForEachOperand(id, [&](uint32_t op_id, LambScalar::Mask) {
      if (op_id < src.code.size() && live[op_id] == 0) stack.push_back(op_id);
    });
  }
  if (!used_derived.empty()) {
    std::sort(used_derived.begin(), used_derived.end());
    used_derived.erase(std::unique(used_derived.begin(), used_derived.end()),
                       used_derived.end());
    for (size_t i = 0; i < src.code.size(); ++i) {
      const auto& inst = src.code[i];
      if (inst.kind != LambScalar::Kind::kDerivedFrame) continue;
      const uint64_t dk =
          LambScalar::DerivedUseKey(inst.GetDerivedKind(), inst.rhs);
      if (std::binary_search(used_derived.begin(), used_derived.end(), dk)) {
        if (eff_mask(src.MaskOf(i)) != 0U) return false;
        live[i] = 1;
      }
    }
  }
  vector<uint32_t> used_slots;
  for (size_t i = 0; i < src.code.size(); ++i) {
    if (live[i] != 0 && src.code[i].kind == LambScalar::Kind::kInput) {
      used_slots.push_back(src.code[i].lhs);
    }
  }
  std::sort(used_slots.begin(), used_slots.end());
  used_slots.erase(std::unique(used_slots.begin(), used_slots.end()),
                   used_slots.end());
  if (used_slots.size() > kMaxHotRemapInputs) return false;

  bool any_live_mask = false;
  if (has_masks) {
    for (size_t i = 0; i < src.code.size(); ++i) {
      if (live[i] != 0 && eff_mask(src.MaskOf(i)) != 0U) {
        any_live_mask = true;
        break;
      }
    }
  }

  LambScalar stripped;
  stripped.num_inputs = static_cast<uint32_t>(used_slots.size());
  stripped.num_frame_slots = src.num_frame_slots;
  stripped.num_derived = src.num_derived;
  stripped.imm_words = src.imm_words;

  vector<uint32_t> id_map(src.code.size(), UINT32_MAX);
  for (size_t i = 0; i < src.code.size(); ++i) {
    if (live[i] == 0) continue;
    LambScalar::Inst inst = src.code[i];
    if (inst.kind == LambScalar::Kind::kInput) {
      const auto it =
          std::lower_bound(used_slots.begin(), used_slots.end(), inst.lhs);
      inst.lhs = static_cast<uint32_t>(it - used_slots.begin());
    } else if (inst.kind != LambScalar::Kind::kFrameSlot &&
               inst.kind != LambScalar::Kind::kImm &&
               inst.kind != LambScalar::Kind::kDerivedFrame &&
               inst.kind != LambScalar::Kind::kNull &&
               inst.kind != LambScalar::Kind::kEmptyIn) {
      inst.lhs = id_map[inst.lhs];
      if (inst.kind == LambScalar::Kind::kBinary ||
          inst.kind == LambScalar::Kind::kNullIf ||
          inst.kind == LambScalar::Kind::kCoalesce ||
          inst.kind == LambScalar::Kind::kIfError ||
          (inst.kind == LambScalar::Kind::kCallBuiltin && inst.arity == 2)) {
        inst.rhs = id_map[inst.rhs];
      }
    }
    id_map[i] = static_cast<uint32_t>(stripped.code.size());
    stripped.code.push_back(inst);
    if (any_live_mask) {
      const uint32_t em = eff_mask(src.MaskOf(i));
      stripped.masks.push_back(em == 0U ? 0U : (id_map[em - 1U] + 1U));
    }
  }
  uint32_t acc = id_map[kept[0]];
  for (size_t k = 1; k < kept.size(); ++k) {
    const uint32_t rhs = id_map[kept[k]];
    const uint32_t next_id = static_cast<uint32_t>(stripped.code.size());
    stripped.code.push_back(
        {LambScalar::Kind::kBinary, acc, rhs, BO::kAnd, ValueType::kInt64});
    if (any_live_mask) stripped.masks.push_back(0U);
    acc = next_id;
  }
  if (!stripped.Valid()) return false;
  *out = std::move(stripped);
  *input_map = std::move(used_slots);
  return true;
}

void AnalyzeStageFrames(const LambScalar* filter,
                        span<const LambScalar* const> programs, bool packed,
                        span<const uint8_t> input_columns,
                        LambScalar::Columns frame_columns,
                        const StageInputGuards* guards, bool wp_all_unchecked,
                        StageOptResult* filter_opt,
                        vector<StageOptResult>* proj_opts) {
  const size_t filter_offset = filter ? 1U : 0U;
  const bool single_frame = (filter != nullptr && programs.empty()) ||
                            (filter == nullptr && programs.size() == 1);
  const StageInputGuards empty_guards;
  vector<size_t> packed_in_cols;
  if (packed && !input_columns.empty()) {
    packed_in_cols.assign(input_columns.begin(), input_columns.end());
  }
  if (filter) {
    const span<const size_t> f_cols =
        packed ? span<const size_t>{packed_in_cols}
               : (!frame_columns.empty() ? frame_columns[0]
                                         : span<const size_t>{});
    *filter_opt = AnalyzeLambScalar(
        *filter, {.root_true_only = true, .input_columns = f_cols},
        (single_frame && guards) ? *guards : empty_guards);
    jit_detail::JitStatsRegistry::Global().RecordStageOpt(filter_opt->stats);
  }
  proj_opts->resize(programs.size());
  for (size_t i = 0; i < programs.size(); ++i) {
    const span<const size_t> p_cols = (filter_offset + i < frame_columns.size())
                                          ? frame_columns[filter_offset + i]
                                          : span<const size_t>{};
    (*proj_opts)[i] = AnalyzeLambScalar(
        *programs[i], {.root_true_only = false, .input_columns = p_cols},
        (single_frame && guards) ? *guards : empty_guards);
    jit_detail::JitStatsRegistry::Global().RecordStageOpt(
        (*proj_opts)[i].stats);
  }
  if (wp_all_unchecked && single_frame) {
    // C14: caller proved `StageWpGuard::SatisfiedBy` with
    // `covers_all_checks == true`, so promote every instruction's own check
    // to `kGuarded` (never `kProven`) for the canonical unchecked kernel.
    StageOptResult& opt = filter ? *filter_opt : (*proj_opts)[0];
    const LambScalar& gp = filter ? *filter : *programs[0];
    for (size_t i = 0; i < opt.facts.size(); ++i) {
      if (opt.facts[i].unchecked == FactStrength::kNone) {
        opt.facts[i].unchecked = FactStrength::kGuarded;
      }
      const auto& inst = gp.code[i];
      if (inst.type == ValueType::kDate &&
          inst.kind == LambScalar::Kind::kBinary &&
          (inst.op == BO::kAdd || inst.op == BO::kSubtract) &&
          opt.facts[i].date_range_check_free == FactStrength::kNone) {
        opt.facts[i].date_range_check_free = FactStrength::kGuarded;
      }
    }
    opt.all_unchecked = true;
  }
}

// L3/L14: partitions a merged multi-root projection-only `LambScalar` DAG
// (`programs.size() == 1 && prog.outputs.size() >= 2`, the canonical shape
// produced by `LambProjectionStage::Merge`) into sequential SIMD loop groups
// when estimated live GPRs exceed `StagePlanOptions::kDefaultMaxLiveGprs`.
// Roots sharing a computed node for which `ShouldRematAcrossCut` returns false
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

[[nodiscard]] vector<MultiRootProjGroup> BuildMultiRootProjGroups(
    const LambScalar& prog, const StageOptResult* opt, bool has_input_bms,
    bool carry_out_nulls) {
  const size_t nr = prog.outputs.size();
  const size_t n = prog.code.size();
  if (nr < 2U || n == 0U) return {};
  const size_t in_w = has_input_bms ? 2U : 1U;
  const size_t out_w = carry_out_nulls ? 2U : 1U;
  constexpr size_t kBudget = StagePlanOptions::kDefaultMaxLiveGprs;
  const size_t base_gprs = 2U + (prog.RequiredBindings().query ? 1U : 0U);
  if (base_gprs + static_cast<size_t>(prog.num_inputs) * in_w + nr * out_w <=
      kBudget) {
    return {};
  }

  using Kind = LambScalar::Kind;
  using SF = ScalarFunctionId;
  const auto meta = prog.Analyze();
  vector<vector<uint8_t>> cones(nr, vector<uint8_t>(n, 0U));
  vector<vector<uint32_t>> root_ins(nr);
  vector<uint8_t> covered(n, 0U);
  vector<uint8_t> all_in(prog.num_inputs, 0U);
  size_t distinct_in = 0;
  vector<uint32_t> stack;
  for (size_t ri = 0; ri < nr; ++ri) {
    const uint32_t rid = prog.outputs[ri];
    if (rid >= n) return {};
    stack.clear();
    stack.push_back(rid);
    auto& cone = cones[ri];
    auto& ins = root_ins[ri];
    while (!stack.empty()) {
      const uint32_t cur = stack.back();
      stack.pop_back();
      if (cone[cur] != 0U) continue;
      cone[cur] = 1U;
      covered[cur] = 1U;
      const auto& inst = prog.code[cur];
      if (inst.kind == Kind::kInput) {
        if (inst.lhs < all_in.size() && all_in[inst.lhs] == 0U) {
          all_in[inst.lhs] = 1U;
          ++distinct_in;
        }
        ins.push_back(inst.lhs);
      } else if (inst.kind == Kind::kMask) {
        if (cone[inst.lhs] == 0U) stack.push_back(inst.lhs);
      } else {
        prog.ForEachOperand(cur, [&](uint32_t child, LambScalar::Mask) {
          if (cone[child] == 0U) stack.push_back(child);
        });
      }
      if (const uint32_t m = prog.MaskOf(cur);
          m != LambScalar::kRootMask && cone[m - 1U] == 0U) {
        stack.push_back(m - 1U);
      }
    }
    std::ranges::sort(ins);
    ins.erase(std::unique(ins.begin(), ins.end()), ins.end());
  }
  if (base_gprs + distinct_in * in_w + nr * out_w <= kBudget) return {};
  // Fail closed if any unreachable instruction could raise an error/replay.
  for (size_t id = 0; id < n; ++id) {
    if (covered[id] == 0U && (meta[id].MayError() || meta[id].HasFatal())) {
      return {};
    }
  }

  constexpr double kMaxCost = 1e12;
  vector<double> cost(n, 0.0);
  for (size_t id = 0; id < n; ++id) {
    const auto& inst = prog.code[id];
    if (inst.kind == Kind::kInput) {
      cost[id] = (LambScalar::SliceInput(inst.type) ||
                  inst.type == ValueType::kNumeric)
                     ? 8.0
                     : 1.0;
      continue;
    }
    if (inst.kind == Kind::kImm || inst.kind == Kind::kFrameSlot ||
        inst.kind == Kind::kNull || inst.kind == Kind::kDerivedFrame ||
        inst.kind == Kind::kMask) {
      cost[id] = 0.0;
      continue;
    }
    double c = 1.0;
    if (inst.kind == Kind::kCallBuiltin) {
      if (!prog.IsInlineBuiltin(id)) {
        c = 25.0;
      } else if (inst.builtin == SF::kDiv || inst.builtin == SF::kMod ||
                 inst.builtin == SF::kSafeDivide ||
                 inst.builtin == SF::kIeeeDivide || inst.builtin == SF::kSqrt) {
        c = 8.0;
      } else {
        c = 3.0;
      }
    } else if (inst.kind == Kind::kInSet || inst.type == ValueType::kNumeric ||
               (inst.kind == Kind::kBinary &&
                LambScalar::SliceInput(prog.code[inst.lhs].type))) {
      c = 16.0;
    } else if (inst.kind == Kind::kBinary &&
               (inst.op == BO::kDivide || inst.op == BO::kModulo)) {
      c = 8.0;
    }
    prog.ForEachOperand(static_cast<uint32_t>(id),
                        [&](uint32_t child, LambScalar::Mask) {
                          c = std::min(kMaxCost, c + cost[child]);
                        });
    cost[id] = c;
  }

  vector<size_t> parent(nr);
  for (size_t i = 0; i < nr; ++i) parent[i] = i;
  auto find = [&](size_t x) {
    while (parent[x] != x) {
      parent[x] = parent[parent[x]];
      x = parent[x];
    }
    return x;
  };
  auto unite = [&](size_t a, size_t b) {
    a = find(a);
    b = find(b);
    if (a != b) parent[std::max(a, b)] = std::min(a, b);
  };

  for (size_t id = 0; id < n; ++id) {
    const auto& inst = prog.code[id];
    if (inst.kind == Kind::kInput || inst.kind == Kind::kImm ||
        inst.kind == Kind::kFrameSlot || inst.kind == Kind::kNull ||
        inst.kind == Kind::kDerivedFrame || inst.kind == Kind::kMask) {
      continue;
    }
    size_t first_r = SIZE_MAX;
    bool shared = false;
    for (size_t ri = 0; ri < nr; ++ri) {
      if (cones[ri][id] == 0U) continue;
      if (first_r == SIZE_MAX) {
        first_r = ri;
      } else {
        shared = true;
        break;
      }
    }
    if (!shared) continue;
    const bool has_fatal = meta[id].HasFatal();
    const bool can_dup =
        !has_fatal && !LambScalar::SliceInput(inst.type) &&
        inst.type != ValueType::kNumeric && inst.kind != Kind::kInSet &&
        !(inst.kind == Kind::kCallBuiltin && !prog.IsInlineBuiltin(id));
    const bool opt_err_never =
        opt != nullptr && id < opt->facts.size() &&
        opt->facts[id].error_state == ErrorState::kNever &&
        opt->facts[id].error_strength != FactStrength::kNone;
    const bool error_free =
        !has_fatal && (!meta[id].MayError() || opt_err_never);
    // `eval_vec` is pure, trap-free, and OR-reduces per-root `failed` masks
    // into one post-loop barrier, so re-evaluating a non-fatal node under its
    // identical `MaskOf(id)` in a second consuming loop cannot introduce a new
    // observable error.
    if (ShouldRematAcrossCut(can_dup, error_free,
                             /*proven_ok_upstream=*/!has_fatal, cost[id],
                             /*scratch_write_cost=*/2.0,
                             /*scratch_read_cost=*/2.0,
                             /*l1_pressure_cost=*/1.0)) {
      continue;
    }
    for (size_t ri = first_r + 1U; ri < nr; ++ri) {
      if (cones[ri][id] != 0U) unite(first_r, ri);
    }
  }

  // Group roots into connected components ordered by lowest root ordinal.
  vector<size_t> comp_of(nr, SIZE_MAX);
  vector<MultiRootProjGroup> comps;
  auto merge_sorted = [](vector<uint32_t>& dst, const vector<uint32_t>& src) {
    vector<uint32_t> out;
    out.reserve(dst.size() + src.size());
    std::ranges::set_union(dst, src, std::back_inserter(out));
    dst = std::move(out);
  };
  auto union_count = [](const vector<uint32_t>& a, const vector<uint32_t>& b) {
    size_t i = 0, j = 0, cnt = 0;
    while (i < a.size() && j < b.size()) {
      if (a[i] < b[j]) {
        ++i;
      } else if (b[j] < a[i]) {
        ++j;
      } else {
        ++i;
        ++j;
      }
      ++cnt;
    }
    return cnt + (a.size() - i) + (b.size() - j);
  };
  for (size_t ri = 0; ri < nr; ++ri) {
    const size_t rep = find(ri);
    if (comp_of[rep] == SIZE_MAX) {
      comp_of[rep] = comps.size();
      comps.push_back({{}, vector<uint8_t>(n, 0U), {}, false});
    }
    auto& c = comps[comp_of[rep]];
    c.roots.push_back(ri);
    for (size_t id = 0; id < n; ++id) c.needed[id] |= cones[ri][id];
    merge_sorted(c.in_slots, root_ins[ri]);
  }
  if (comps.size() <= 1U) return {};

  vector<MultiRootProjGroup> groups;
  for (auto& c : comps) {
    if (!groups.empty()) {
      auto& cur = groups.back();
      const size_t m_in = union_count(cur.in_slots, c.in_slots);
      const size_t m_out = cur.roots.size() + c.roots.size();
      if (base_gprs + m_in * in_w + m_out * out_w <= kBudget) {
        cur.roots.insert(cur.roots.end(), c.roots.begin(), c.roots.end());
        for (size_t id = 0; id < n; ++id) cur.needed[id] |= c.needed[id];
        merge_sorted(cur.in_slots, c.in_slots);
        continue;
      }
    }
    groups.push_back(std::move(c));
  }
  if (groups.size() <= 1U) return {};

  for (auto& g : groups) {
    if (opt != nullptr && prog.num_derived == 0U) {
      if (opt->all_unchecked) {
        g.unchecked = true;
      } else {
        // Mirror `AnalyzeImpl`'s `all_unchecked` predicate on this group's
        // needed cone (never looser than whole-program `all_unchecked`).
        bool ok = true;
        for (size_t id = 0; id < n; ++id) {
          if (g.needed[id] == 0U) continue;
          const auto& inst = prog.code[id];
          if (id >= opt->facts.size() || meta[id].HasFatal() ||
              (meta[id].MayError() &&
               opt->facts[id].unchecked == FactStrength::kNone) ||
              (inst.kind == Kind::kBinary && inst.type == ValueType::kDate &&
               opt->facts[id].date_range_check_free == FactStrength::kNone)) {
            ok = false;
            break;
          }
        }
        g.unchecked = ok;
      }
    }
  }
  return groups;
}

uint8_t PreferWidthCacheTag(uint16_t prefer_bits) noexcept {
  return prefer_bits == 256U ? 1U : (prefer_bits == 512U ? 2U : 0U);
}
}  // namespace

OptK JitInt64Kernels::Impl::Compile(
    span<const LambScalar* const> programs, const LambScalar* filter,
    span<const JitPackedLayout> layouts, span<const uint8_t> input_columns,
    LambScalar::Columns columns, LambScalar::DecimalInputs decimal_inputs,
    bool compile_on_miss, const StageProgram* stage,
    const StageInputGuards* guards, span<const StageAggBinding> reduce_aggs) {
  const bool is_reduce = !reduce_aggs.empty();
  if ((!filter && programs.empty() && !is_reduce) ||
      (filter && (!filter->outputs.empty() || !filter->Valid() ||
                  !filter->IsPredicate())))
    return std::nullopt;
  // Validate original frames, StageProgram, decimal layouts, and same-frame
  // column aliases before execution-only lowering (E15/E7a).
  auto has_unsupported_variadic = [](const LambScalar& p) noexcept {
    for (const auto& inst : p.code) {
      if (inst.kind != LambScalar::Kind::kCallBuiltin) continue;
      if (inst.arity <= 3) continue;
      if (inst.builtin != ScalarFunctionId::kConcat &&
          inst.builtin != ScalarFunctionId::kGreatest &&
          inst.builtin != ScalarFunctionId::kLeast) {
        return true;
      }
    }
    return false;
  };
  if (filter && has_unsupported_variadic(*filter)) return std::nullopt;
  for (const auto* program : programs) {
    if (!program || !program->Valid() || has_unsupported_variadic(*program) ||
        (!program->outputs.empty() && programs.size() != 1))
      return std::nullopt;
  }
  const bool single_frame = (filter != nullptr && programs.empty()) ||
                            (filter == nullptr && programs.size() == 1);
  // StageInputGuards is indexed by a single frame's kInput slot ordinal
  // (filter and each projection have independent slot spaces; a single
  // multi-root DAG already satisfies single_frame).
  if (guards != nullptr && !single_frame) return std::nullopt;
  if (stage != nullptr &&
      !stage->ValidFor(filter, programs, reduce_aggs.size()))
    return std::nullopt;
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
  // Record same-frame aliases on the original frames so RunStage still checks
  // slot equality even if LowerLambScalarForExec folds `kInput(s)` into
  // `kInput(p)`.
  vector<SameFrameAlias> same_frame_aliases;
  if (!columns.empty()) {
    if (!filter || programs.empty() || columns.size() != programs.size() + 1U)
      return std::nullopt;
    for (size_t f = 0; f < columns.size(); ++f) {
      const LambScalar& fp = f == 0 ? *filter : *programs[f - 1];
      if (columns[f].size() != fp.num_inputs) return std::nullopt;
      vector<uint8_t> used(fp.num_inputs, 0);
      for (const auto& inst : fp.code) {
        if (inst.kind == LambScalar::Kind::kInput && inst.lhs < used.size())
          used[inst.lhs] = 1;
      }
      for (uint32_t s = 0; s < columns[f].size(); ++s) {
        if (!used[s]) continue;
        for (uint32_t p = 0; p < s; ++p) {
          if (used[p] && columns[f][p] == columns[f][s]) {
            same_frame_aliases.push_back({static_cast<uint32_t>(f), s, p});
            break;
          }
        }
      }
    }
  }
  // Lower frames for execution (E15 scalar algebra + direct kInRange, E7a
  // direct kCaseLut, canonicalized builtins) before SIMD routing,
  // LinkPassingRows, and cache-key serialization. Skipped on Tier D so the
  // diagnostic reference tier compiles unlowered IR.
  const bool is_tier_d =
      jit_detail::ResolveJitCompileTier(jit_detail::JitCompileTier::kTierB) ==
      jit_detail::JitCompileTier::kTierD;
  const bool use_opt_facts = !is_tier_d;
  LambScalar lowered_filter;
  vector<LambScalar> lowered_programs;
  vector<const LambScalar*> lowered_ptrs;
  StageOptStats lower_stats{};
  if (use_opt_facts) {
    vector<size_t> packed_in_cols;
    if (!layouts.empty() && !input_columns.empty()) {
      packed_in_cols.assign(input_columns.begin(), input_columns.end());
    }
    if (filter) {
      lowered_filter = *filter;
      const span<const size_t> f_cols =
          !layouts.empty() ? span<const size_t>{packed_in_cols}
                           : ((!columns.empty() && !has_packed_decimal)
                                  ? columns[0]
                                  : span<const size_t>{});
      const StageOptStats fstats = LowerLambScalarForExec(
          lowered_filter, {.root_true_only = true, .input_columns = f_cols});
      if (compile_on_miss)
        jit_detail::JitStatsRegistry::AccumulateStageOpt(lower_stats, fstats);
      if (!lowered_filter.outputs.empty() || !lowered_filter.Valid() ||
          !lowered_filter.IsPredicate()) {
        return std::nullopt;
      }
      filter = &lowered_filter;
    }
    if (!programs.empty()) {
      lowered_programs.reserve(programs.size());
      lowered_ptrs.reserve(programs.size());
      for (size_t i = 0; i < programs.size(); ++i) {
        lowered_programs.push_back(*programs[i]);
        const span<const size_t> p_cols =
            (!columns.empty() && !has_packed_decimal)
                ? columns[filter_offset + i]
                : span<const size_t>{};
        const StageOptStats pstats = LowerLambScalarForExec(
            lowered_programs.back(),
            {.root_true_only = false, .input_columns = p_cols});
        if (compile_on_miss)
          jit_detail::JitStatsRegistry::AccumulateStageOpt(lower_stats, pstats);
        if (!lowered_programs.back().Valid() ||
            (!lowered_programs.back().outputs.empty() &&
             programs.size() != 1U)) {
          return std::nullopt;
        }
        lowered_ptrs.push_back(&lowered_programs.back());
      }
      programs = span<const LambScalar* const>{lowered_ptrs};
    }
  }
  StageProgram owned_stage;
  const StageProgram* stage_ir = stage;
  if (stage_ir != nullptr) {
    if (use_opt_facts && filter != nullptr) {
      owned_stage = *stage;
      for (auto& op : owned_stage.ops) {
        if (op.kind == StageProgram::OpKind::kFilter) {
          op.aux = static_cast<uint32_t>(filter->code.size() - 1U);
        }
      }
      stage_ir = &owned_stage;
    }
    if (use_opt_facts &&
        !stage_ir->ValidFor(filter, programs, reduce_aggs.size())) {
      return std::nullopt;
    }
  } else {
    owned_stage = StageProgram::Build(filter, programs);
    if (is_reduce) {
      const uint32_t cur_dom =
          static_cast<uint32_t>(owned_stage.domains.size() - 1U);
      const auto barrier = owned_stage.ops.back();
      owned_stage.ops.pop_back();
      for (size_t a = 0; a < reduce_aggs.size(); ++a) {
        owned_stage.ops.push_back(StageProgram::Op{
            .kind = StageProgram::OpKind::kAggUpdate,
            .regime = ErrorRegime::kStrict,
            .domain_in = cur_dom,
            .domain_out = cur_dom,
            .scalar_id = static_cast<uint32_t>(a),
            .aux = reduce_aggs[a].expr_index,
        });
      }
      owned_stage.ops.push_back(barrier);
    }
    if (!owned_stage.ValidFor(filter, programs, reduce_aggs.size()))
      return std::nullopt;
    stage_ir = &owned_stage;
  }
  // U4d + E10 + E18: every pure, error-sinkable fixed-width/StringSlice stage,
  // packed Dec64 fixed-output stage, speculative ASCII LOWER/UPPER slice stage
  // (arena-free in SIMD with Tier C0 deopt), and compact <=4-column packed
  // selection emits explicit `<W x T>` SIMD at Tier A.
  auto prog_has_spec_slice = [](const LambScalar* prog) noexcept {
    if (!prog) return false;
    for (const auto& inst : prog->code) {
      if (inst.kind == LambScalar::Kind::kCallBuiltin &&
          LambScalar::SliceInput(inst.type) &&
          (inst.builtin == ScalarFunctionId::kLower ||
           inst.builtin == ScalarFunctionId::kUpper)) {
        return true;
      }
    }
    return false;
  };
  const bool has_speculative_slice =
      prog_has_spec_slice(filter) ||
      std::any_of(programs.begin(), programs.end(), prog_has_spec_slice);
  auto prog_has_in_set = [](const LambScalar* prog) noexcept {
    if (!prog) return false;
    return std::ranges::any_of(prog->code, [](const auto& inst) {
      return inst.kind == LambScalar::Kind::kInSet;
    });
  };
  const bool has_in_set =
      prog_has_in_set(filter) ||
      std::any_of(programs.begin(), programs.end(), prog_has_in_set);
  const bool simd_stage_ok = CanEmitSimdStage(
      programs, filter, decimal_inputs, /*allow_speculative_slice=*/!is_reduce);
  const bool want_simd =
      (layouts.empty() || layouts.size() <= kMaxPackedSimdCols) &&
      ((stage_ir->CanSinkErrors() &&
        ((is_reduce && !filter && programs.empty()) || simd_stage_ok)) ||
       ((has_packed_decimal || has_speculative_slice || has_in_set) &&
        !is_reduce && simd_stage_ok));
  // Only explicit <W x T> SIMD stages use the lean Tier A pipeline; non-SIMD
  // scalar loops need Tier B (O2) so LoopVectorize/SLPVectorize can run.
  const bool lean_stage = want_simd;
  const auto tier = jit_detail::ResolveJitCompileTier(
      lean_stage ? jit_detail::JitCompileTier::kTierA
                 : jit_detail::JitCompileTier::kTierB);
  const uint16_t prefer_w = jit_detail::PreferJitVectorWidth();
  unsigned simd_width = 0;
  if (want_simd && tier != jit_detail::JitCompileTier::kTierD) {
    if (compile_on_miss) InitializeLlvm();
    if (const auto feats = jit_detail::TryGetHostTargetFeaturesLE()) {
      simd_width = jit_detail::SimdLaneWidth64(*feats, prefer_w);
    } else if (!compile_on_miss) {
      return std::nullopt;
    }
  }
  string key;
  key.push_back(static_cast<char>(kStageAbiVersion));
  key.push_back(static_cast<char>(tier));
  key.push_back(static_cast<char>(jit_detail::IsJitOptDisabled()));
  key.push_back(static_cast<char>(simd_width));
  key.push_back(static_cast<char>(is_reduce));
  if (is_reduce) {
    key.push_back(static_cast<char>(reduce_aggs.size()));
    for (const auto& a : reduce_aggs) {
      key.push_back(static_cast<char>(a.spec.kind));
      key.push_back(static_cast<char>(a.spec.meta_kind_byte));
      const uint8_t bits = static_cast<uint8_t>(
          (a.spec.nullable ? 1U : 0U) | (a.spec.logical ? 2U : 0U) |
          (a.spec.lazy_exact_f64 ? 4U : 0U) | (a.spec.needs_count ? 8U : 0U) |
          (a.spec.polymorphic ? 16U : 0U));
      key.push_back(static_cast<char>(bits));
      key.append(reinterpret_cast<const char*>(&a.expr_index),
                 sizeof(a.expr_index));
      key.append(reinterpret_cast<const char*>(&a.root_index),
                 sizeof(a.root_index));
    }
  }
  key.push_back(static_cast<char>(PreferWidthCacheTag(prefer_w)));
  bool needs_arena = filter && filter->NeedsArena();
  // A constant FOR input (width zero) still uses the compressed ABI.
  key.push_back(static_cast<char>(layouts.size()));
  for (const auto& layout : layouts) {
    key.push_back(static_cast<char>(layout.bits));
    key.push_back(static_cast<char>(layout.msb_first));
    key.push_back(static_cast<char>(layout.dictionary));
    key.push_back(static_cast<char>(layout.raw_double));
    key.push_back(static_cast<char>(layout.fastlanes));
  }
  // Length-prefix the optional filter, input_columns map, and each projection
  // in order. The full key determines the output count but excludes bindings.
  auto append = [&](const LambScalar* program) {
    const bool canon_inputs =
        program != nullptr && layouts.empty() && program->outputs.size() < 2U;
    AppendLambScalarKey(program, canon_inputs, &key);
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
    needs_arena |= program->NeedsArena();
    append(program);
  }
  key.push_back(static_cast<char>(stage_ir->CanSinkErrors()));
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
  const size_t same_alias_count = same_frame_aliases.size();
  key.append(reinterpret_cast<const char*>(&same_alias_count),
             sizeof(same_alias_count));
  for (const auto& alias : same_frame_aliases) {
    key.append(reinterpret_cast<const char*>(&alias.frame),
               sizeof(alias.frame));
    key.append(reinterpret_cast<const char*>(&alias.slot), sizeof(alias.slot));
    key.append(reinterpret_cast<const char*>(&alias.first_slot),
               sizeof(alias.first_slot));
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
  // C14/M8: append derived guard specialization tag at the end of the key
  // (never raw ZoneMap* pointers or exact [min, max]):
  //   0 = unguarded general version (also used when guards add 0 new bits)
  //   1 + guard_bits = per-inst codegen-observable fact bits (partial guards,
  //       or stages with DATE clamp / Proven input guards such as
  //       bool_canonical/not_null that can tighten C8's proven-i32 GM magic)
  //   2 = single canonical WP-satisfied all-unchecked version (EmitStage runs
  //       with `guards = nullptr` and `wp_all_unchecked = true`, eliminating
  //       overflow checks directly from `StageWpGuard::SatisfiedBy`).
  // Cap each stage at kMaxVersionsPerStage (8: 1 general + 7 specialized),
  // falling back to the unguarded version when the budget is full.
  const StageInputGuards* effective_guards = nullptr;
  string guard_bits;
  uint8_t guard_tag = 0;
  bool wp_all_unchecked = false;
  bool emit_wp_unchecked = false;
  if (use_opt_facts && guards != nullptr) {
    const LambScalar& gp = filter ? *filter : *programs[0];
    const StageWpGuard wp = ComputeStageWpGuard(gp);
    wp_all_unchecked = wp.covers_all_checks && wp.SatisfiedBy(*guards);
    const bool has_date = std::any_of(
        gp.code.begin(), gp.code.end(),
        [](const auto& inst) { return inst.type == ValueType::kDate; });
    const size_t gn = gp.code.size();
    vector<uint8_t> op_role(gn, 0);
    // Operand-role bitmask so `pack_bits` only encodes guard-sensitive facts at
    // instructions/operands where codegen actually reads them (keeping
    // check-free stages like `x == c` deduplicated onto unguarded key 0).
    constexpr uint8_t kRoleNarrow = 1U << 0;  // mul operand or div/mod LHS
    constexpr uint8_t kRoleNonNeg = 1U << 1;  // abs / div-mod LHS
    constexpr uint8_t kRoleShift = 1U << 2;   // shift RHS
    constexpr uint8_t kRoleFp = 1U << 3;      // is_inf/is_nan/fp arith
    constexpr uint8_t kRoleBool = 1U << 4;    // bool-canonical consumer
    constexpr uint8_t kRoleErr = 1U << 5;     // err_never consumer
    bool has_role_op = false;
    for (size_t i = 0; i < gn; ++i) {
      using enum LambScalar::Kind;
      using SF = ScalarFunctionId;
      const auto& inst = gp.code[i];
      if (inst.kind == kBinary) {
        if (inst.type == ValueType::kInt64 && inst.op == BO::kMultiply) {
          op_role[inst.lhs] |= kRoleNarrow;
          op_role[inst.rhs] |= kRoleNarrow;
        } else if (inst.type == ValueType::kInt64 &&
                   (inst.op == BO::kDivide || inst.op == BO::kModulo)) {
          op_role[inst.lhs] |= kRoleNarrow | kRoleNonNeg;
        } else if (inst.type == ValueType::kInt64 &&
                   (inst.op == BO::kShiftLeft || inst.op == BO::kShiftRight)) {
          op_role[inst.rhs] |= kRoleShift;
        } else if (inst.type == ValueType::kDouble &&
                   (inst.op == BO::kAdd || inst.op == BO::kSubtract ||
                    inst.op == BO::kMultiply || inst.op == BO::kDivide)) {
          op_role[inst.lhs] |= kRoleFp;
          op_role[inst.rhs] |= kRoleFp;
          op_role[i] |= kRoleFp;
        } else if (inst.op == BO::kAnd || inst.op == BO::kOr ||
                   inst.op == BO::kXor) {
          op_role[inst.lhs] |= kRoleBool;
          op_role[inst.rhs] |= kRoleBool;
          if (inst.op == BO::kAnd) op_role[inst.rhs] |= kRoleErr;
        }
      } else if (inst.kind == kUnary) {
        if (inst.unary == UO::kNot || inst.unary == UO::kIsTrue ||
            inst.unary == UO::kIsNotTrue || inst.unary == UO::kIsFalse ||
            inst.unary == UO::kIsNotFalse) {
          op_role[inst.lhs] |= kRoleBool;
        }
      } else if (inst.kind == kCheckBool) {
        op_role[inst.lhs] |= kRoleBool;
      } else if (inst.kind == kIfError || inst.kind == kIsError ||
                 inst.kind == kNullIfError) {
        op_role[inst.lhs] |= kRoleErr;
        op_role[i] |= kRoleErr;
      } else if (inst.kind == kCoalesce) {
        op_role[i] |= kRoleErr;
      } else if (inst.kind == kCallBuiltin) {
        if ((inst.builtin == SF::kDiv || inst.builtin == SF::kMod) &&
            inst.arity == 2) {
          op_role[inst.lhs] |= kRoleNarrow | kRoleNonNeg;
        } else if (inst.builtin == SF::kAbs && inst.type == ValueType::kInt64) {
          op_role[inst.lhs] |= kRoleNonNeg;
        } else if ((inst.builtin == SF::kInternalShiftLeft ||
                    inst.builtin == SF::kInternalShiftRight) &&
                   inst.arity == 2) {
          op_role[gp.CallArg(i, 1)] |= kRoleShift;
        } else if (inst.builtin == SF::kIsInf || inst.builtin == SF::kIsNan) {
          op_role[inst.lhs] |= kRoleFp;
        } else if ((inst.builtin == SF::kSafeAdd ||
                    inst.builtin == SF::kSafeSubtract ||
                    inst.builtin == SF::kSafeMultiply ||
                    inst.builtin == SF::kSafeDivide) &&
                   inst.arity == 2 && inst.type == ValueType::kDouble) {
          op_role[inst.lhs] |= kRoleFp;
          op_role[gp.CallArg(i, 1)] |= kRoleFp;
        }
      }
    }
    for (uint8_t r : op_role) has_role_op |= (r != 0);
    const auto is_true = [](const Proven<bool>& b) noexcept { return b.value; };
    const bool has_proven_guard =
        std::any_of(guards->bool_canonical.begin(),
                    guards->bool_canonical.end(), is_true) ||
        std::any_of(guards->not_null.begin(), guards->not_null.end(), is_true);
    if (wp_all_unchecked && !has_date && !has_proven_guard && !has_role_op) {
      if (!wp.slots.empty()) {
        guard_tag = 2;
        emit_wp_unchecked = true;
      }
    } else {
      auto pack_bits = [&](const StageOptResult& r, bool promote_wp) {
        string out;
        out.reserve(r.facts.size() * 2U + 1U);
        for (size_t i = 0; i < r.facts.size(); ++i) {
          const auto& f = r.facts[i];
          const auto& inst = gp.code[i];
          const uint8_t role = op_role[i];
          const bool date_add_sub =
              inst.type == ValueType::kDate &&
              inst.kind == LambScalar::Kind::kBinary &&
              (inst.op == BO::kAdd || inst.op == BO::kSubtract);
          const bool has_rng =
              f.range_strength != FactStrength::kNone && !f.int_range.is_empty;
          const bool narrow_i32 = (role & kRoleNarrow) != 0 &&
                                  f.narrow_signed_bits > 0 &&
                                  f.narrow_signed_bits <= 32 &&
                                  f.range_strength != FactStrength::kNone;
          const bool nonneg =
              (role & kRoleNonNeg) != 0 && has_rng && f.int_range.lo >= 0;
          const bool sh_in_0_63 =
              (role & kRoleShift) != 0 && has_rng && f.int_range.Within(0, 63);
          const bool fp_fin = (role & kRoleFp) != 0 &&
                              f.double_range.IsFiniteNoNan() &&
                              f.range_strength != FactStrength::kNone;
          const bool bool_c = (role & kRoleBool) != 0 &&
                              f.bool_canonical != FactStrength::kNone;
          // Encode `err_never` unconditionally for every instruction (not gated
          // on `kRoleErr`) because `eval_vec` and FP-chain deferral read
          // `is_err_never` directly (e.g. `kCoalesce`).
          const bool err_never = f.error_state == ErrorState::kNever &&
                                 f.error_strength != FactStrength::kNone;
          const uint16_t bits = static_cast<uint16_t>(
              ((promote_wp || f.unchecked != FactStrength::kNone) ? 1U : 0U) |
              (((promote_wp && date_add_sub) ||
                f.date_range_check_free != FactStrength::kNone)
                   ? 2U
                   : 0U) |
              (f.date_clamp_redundant != FactStrength::kNone ? 4U : 0U) |
              (narrow_i32 ? 8U : 0U) | (nonneg ? 16U : 0U) |
              (sh_in_0_63 ? 32U : 0U) | (fp_fin ? 64U : 0U) |
              (bool_c ? 128U : 0U) | (err_never ? 256U : 0U));
          out.push_back(static_cast<char>(bits & 0xFFU));
          out.push_back(static_cast<char>((bits >> 8U) & 0xFFU));
        }
        out.push_back(
            static_cast<char>((promote_wp || r.all_unchecked) ? 1U : 0U));
        return out;
      };
      const StageOptOptions g_opts{.root_true_only = filter != nullptr};
      const string base_bits =
          pack_bits(AnalyzeLambScalar(gp, g_opts), /*promote_wp=*/false);
      string cand_bits = pack_bits(AnalyzeLambScalar(gp, g_opts, *guards),
                                   /*promote_wp=*/wp_all_unchecked);
      if (cand_bits != base_bits) {
        guard_tag = 1;
        guard_bits = std::move(cand_bits);
        effective_guards = guards;
        emit_wp_unchecked = wp_all_unchecked;
      }
    }
  }
  if (guard_tag != 0) {
    const uint64_t base_hash = SplitMix64Finalizer(std::hash<string>{}(key));
    const size_t base_len = key.size();
    key.push_back(static_cast<char>(guard_tag));
    if (guard_tag == 1) key.append(guard_bits);
    const uint64_t spec_hash = SplitMix64Finalizer(
        std::hash<std::string_view>{}(std::string_view(key).substr(base_len)));
    if (compile_on_miss && !Int64KernelsCache().Lookup(key) &&
        !StageVersionBudget::Global().TryAdmit(base_hash, spec_hash,
                                               wp_all_unchecked)) {
      key.resize(base_len);
      key.push_back(0);
      effective_guards = nullptr;
      emit_wp_unchecked = false;
    }
  } else {
    key.push_back(0);
  }
  if (!compile_on_miss) {
    return Impl::Wrap(Int64KernelsCache().Lookup(key), /*cache_hit=*/true);
  }
  bool cache_hit = false;
  auto compiled = Int64KernelsCache().GetOrCompile(
      key,
      [&]() -> KernelImplPtr {
        if (use_opt_facts) {
          jit_detail::JitStatsRegistry::Global().RecordStageOpt(lower_stats);
        }
        InitializeLlvm();
        const auto t0 = Clock::now();
        auto impl = std::make_shared<Impl>();
        impl->needs_arena = needs_arena;
        impl->filtered = filter != nullptr;
        impl->tier = tier;
        impl->simd_width = simd_width;
        if (filter) impl->filter_bindings = filter->RequiredBindings();
        impl->aliases = links.aliases;
        if (!impl->aliases.empty() &&
            !impl->output_charge.TryAdd(impl->aliases.capacity() *
                                        sizeof(LambScalar::Dominance::Alias)))
          return nullptr;
        impl->same_frame_aliases = std::move(same_frame_aliases);
        if (!impl->same_frame_aliases.empty() &&
            !impl->output_charge.TryAdd(impl->same_frame_aliases.capacity() *
                                        sizeof(SameFrameAlias)))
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
        const bool uses_lazy = layouts.empty() && !is_reduce;
        size_t initial_jit_bytes = 0;
        if (uses_lazy) {
          // L18: snapshot lowered frames + StageOptResult values (never raw
          // ZoneMap* or StageInputGuards*) so remaining variants compile lazily
          // into separate single-function LLVM modules on demand, and
          // RunStageTierC0 handles <64-row SIMD tails, S8 slow paths, and slab
          // exhaustion fallback.
          auto rec = std::make_unique<StageRecipe>();
          if (filter) rec->filter = *filter;
          rec->programs.reserve(programs.size());
          rec->program_ptrs.reserve(programs.size());
          for (const LambScalar* p : programs) {
            rec->programs.push_back(*p);
            rec->program_ptrs.push_back(&rec->programs.back());
          }
          rec->links = std::move(links);
          if (has_packed_decimal) {
            rec->decimal_storage.reserve(decimal_inputs.size());
            rec->decimal_spans.reserve(decimal_inputs.size());
            for (size_t fi = 0; fi < decimal_inputs.size(); ++fi) {
              const auto& sp = decimal_inputs[fi];
              auto& dst =
                  rec->decimal_storage.emplace_back(sp.begin(), sp.end());
              const LambScalar* fp =
                  fi < filter_offset
                      ? (rec->filter ? &*rec->filter : nullptr)
                      : ((fi - filter_offset) < rec->programs.size()
                             ? &rec->programs[fi - filter_offset]
                             : nullptr);
              if (fp != nullptr && !dst.empty()) {
                vector<uint8_t> used(dst.size(), 0);
                for (const auto& inst : fp->code) {
                  if (inst.kind == LambScalar::Kind::kInput &&
                      inst.lhs < used.size()) {
                    used[inst.lhs] = 1;
                  }
                }
                for (size_t s = 0; s < dst.size(); ++s) {
                  if (used[s] == 0) dst[s] = LambScalar::DecimalInput{};
                }
              }
              rec->decimal_spans.emplace_back(dst);
            }
          }
          rec->stage_ir = *stage_ir;
          rec->use_opt_facts = use_opt_facts;
          rec->wp_all_unchecked = emit_wp_unchecked;
          rec->prefer_vector_width = prefer_w;
          if (use_opt_facts) {
            AnalyzeStageFrames(filter, programs, /*packed=*/false, {}, columns,
                               effective_guards, emit_wp_unchecked,
                               &rec->filter_opt, &rec->proj_opts);
          }
          if (rec->filter && rec->programs.empty() &&
              rec->links.aliases.empty() && impl->same_frame_aliases.empty() &&
              !has_packed_decimal) {
            if (IsTriviallyTrueHotFilter(*rec->filter)) {
              rec->is_hot_iota_filter = true;
            } else if (guard_tag == 0 && !emit_wp_unchecked) {
              LambScalar stripped;
              vector<uint32_t> remap;
              const LambScalar* hot_src = &*rec->filter;
              if (StripHotIsNotNullFilter(*rec->filter, &stripped, &remap)) {
                rec->hot_filter = std::move(stripped);
                rec->hot_input_map = std::move(remap);
                hot_src = &*rec->hot_filter;
                if (use_opt_facts) {
                  rec->hot_filter_opt = AnalyzeLambScalar(
                      *rec->hot_filter, {.root_true_only = true});
                }
              }
              rec->hot_cache_key.push_back('H');
              rec->hot_cache_key.push_back(static_cast<char>(kStageAbiVersion));
              rec->hot_cache_key.push_back(static_cast<char>(tier));
              rec->hot_cache_key.push_back(
                  static_cast<char>(jit_detail::IsJitOptDisabled()));
              rec->hot_cache_key.push_back(static_cast<char>(simd_width));
              rec->hot_cache_key.push_back(
                  static_cast<char>(PreferWidthCacheTag(prefer_w)));
              rec->hot_cache_key.push_back(
                  static_cast<char>(stage_ir->CanSinkErrors()));
              AppendLambScalarKey(hot_src, /*canonicalize_inputs=*/true,
                                  &rec->hot_cache_key);
            }
          } else if (!rec->filter && rec->programs.size() == 1U &&
                     rec->links.aliases.empty() &&
                     impl->same_frame_aliases.empty() && !has_packed_decimal &&
                     guard_tag == 0 && !emit_wp_unchecked) {
            const LambScalar& p0 = rec->programs[0];
            const bool uses_input = std::any_of(
                p0.code.begin(), p0.code.end(), [](const LambScalar::Inst& x) {
                  return x.kind == LambScalar::Kind::kInput;
                });
            if (!uses_input) {
              LambScalar canon = p0;
              canon.num_inputs = 0;
              if (canon.Valid()) {
                rec->hot_proj = std::move(canon);
                rec->hot_proj_ptrs.push_back(&*rec->hot_proj);
                if (use_opt_facts) {
                  rec->hot_proj_opts.push_back(
                      AnalyzeLambScalar(*rec->hot_proj, {}));
                }
                rec->hot_cache_key.push_back('P');
                rec->hot_cache_key.push_back(
                    static_cast<char>(kStageAbiVersion));
                rec->hot_cache_key.push_back(static_cast<char>(tier));
                rec->hot_cache_key.push_back(
                    static_cast<char>(jit_detail::IsJitOptDisabled()));
                rec->hot_cache_key.push_back(static_cast<char>(simd_width));
                rec->hot_cache_key.push_back(
                    static_cast<char>(PreferWidthCacheTag(prefer_w)));
                rec->hot_cache_key.push_back(
                    static_cast<char>(stage_ir->CanSinkErrors()));
                AppendLambScalarKey(&*rec->hot_proj,
                                    /*canonicalize_inputs=*/true,
                                    &rec->hot_cache_key);
              }
            }
          }
          auto collect_frame_meta = [&](uint32_t frame, const LambScalar& p) {
            for (const auto& inst : p.code) {
              if (inst.kind == LambScalar::Kind::kInput) {
                impl->input_slots.push_back({frame, inst.lhs});
              } else if (use_opt_facts &&
                         inst.kind == LambScalar::Kind::kDerivedFrame) {
                using DK = LambScalar::DerivedKind;
                const DK dk = inst.GetDerivedKind();
                if (dk == DK::kDivMagicI64 || dk == DK::kLikeDesc ||
                    dk == DK::kInSetDesc) {
                  impl->s8_derived_refs.push_back(
                      {frame,
                       static_cast<uint32_t>(p.DerivedWordOffset(inst.lhs)),
                       dk});
                }
              }
            }
          };
          if (rec->filter) collect_frame_meta(0U, *rec->filter);
          for (size_t i = 0; i < rec->programs.size(); ++i) {
            collect_frame_meta(static_cast<uint32_t>(i + 1U), rec->programs[i]);
          }
          std::sort(impl->input_slots.begin(), impl->input_slots.end());
          impl->input_slots.erase(
              std::unique(impl->input_slots.begin(), impl->input_slots.end()),
              impl->input_slots.end());
          impl->cache_key = key;
          const size_t meta_bytes =
              rec->EstimateBytes() + impl->cache_key.capacity() +
              impl->input_slots.capacity() * sizeof(StageInputSlot) +
              impl->s8_derived_refs.capacity() * sizeof(S8DerivedRef);
          if (!impl->output_charge.TryAdd(meta_bytes)) return nullptr;
          impl->recipe = std::move(rec);
          impl->is_stage = true;
        } else if (is_reduce) {
          impl->is_reduce = true;
          impl->cache_key = key;
          impl->reduce_expr_count = programs.size();
          impl->reduce_aggs.assign(reduce_aggs.begin(), reduce_aggs.end());
          vector<JitGroupAggSpec> specs;
          specs.reserve(reduce_aggs.size());
          size_t na_f64 = 0;
          bool all_f64 = true;
          for (const auto& a : reduce_aggs) {
            specs.push_back(a.spec);
            if (a.spec.kind == JitStageAggKind::kSumDouble) {
              ++na_f64;
            } else {
              all_f64 = false;
            }
          }
          impl->reduce_layout = AggStateLayout::Build(specs);
          impl->reduce_any_sum_double = na_f64 > 0;
          impl->reduce_all_sum_double = all_f64;
          impl->reduce_default_two_limb = na_f64 >= 3U;
          auto rec = std::make_unique<StageRecipe>();
          if (filter) rec->filter = *filter;
          rec->programs.reserve(programs.size());
          rec->program_ptrs.reserve(programs.size());
          for (const LambScalar* p : programs) {
            rec->programs.push_back(*p);
            rec->program_ptrs.push_back(&rec->programs.back());
          }
          rec->links = links;
          rec->stage_ir = *stage_ir;
          rec->reduce_aggs = impl->reduce_aggs;
          rec->use_opt_facts = use_opt_facts;
          rec->wp_all_unchecked = emit_wp_unchecked;
          rec->prefer_vector_width = prefer_w;
          if (use_opt_facts) {
            AnalyzeStageFrames(filter, programs, /*packed=*/false, {}, columns,
                               effective_guards, emit_wp_unchecked,
                               &rec->filter_opt, &rec->proj_opts);
          }
          const size_t meta_bytes =
              rec->EstimateBytes() + impl->cache_key.capacity() +
              impl->reduce_aggs.capacity() * sizeof(StageAggBinding);
          if (!impl->output_charge.TryAdd(meta_bytes)) return nullptr;
          impl->recipe = std::move(rec);
          if (!jit_detail::CanRunAsyncJit()) {
            const bool init_2l = impl->reduce_default_two_limb;
            const size_t slot = init_2l ? 1U : 0U;
            const char* sym =
                init_2l ? "tinylamb_reduce_stage_2l" : "tinylamb_reduce_stage";
            const LambScalar* flt =
                impl->recipe->filter ? &*impl->recipe->filter : nullptr;
            const StageOptResult* flt_opt =
                (use_opt_facts && flt) ? &impl->recipe->filter_opt : nullptr;
            const span<const StageOptResult> p_opts =
                use_opt_facts
                    ? span<const StageOptResult>{impl->recipe->proj_opts}
                    : span<const StageOptResult>{};
            IrUnit unit(sym);
            CodegenBuilder(unit).EmitStage(
                impl->recipe->program_ptrs, flt, {}, {}, impl->recipe->links,
                {}, impl->recipe->stage_ir, simd_width, use_opt_facts, nullptr,
                {}, CodegenBuilder::StageVariant::kEntry, nullptr,
                emit_wp_unchecked, flt_opt, p_opts, impl->reduce_aggs, init_2l);
            ApplyPreferVectorWidth(*unit.mod, tier, prefer_w);
            auto jit = unit.Compile(sym, tier);
            if (!jit) return nullptr;
            ReduceFn rfn = jit->Lookup<ReduceFn>(sym);
            if (!rfn) return nullptr;
            initial_jit_bytes = jit->ChargedBytes();
            impl->reduce_jits[slot] = std::move(jit);
            impl->reduce_fns[slot].store(rfn, std::memory_order_release);
          }
        } else {
          const auto sym = "tinylamb_scalar_stage";
          IrUnit unit(sym);
          CodegenBuilder(unit).EmitStage(
              programs, filter, layouts, input_columns, links, decimal_inputs,
              *stage_ir, simd_width, use_opt_facts, effective_guards, columns,
              CodegenBuilder::StageVariant::kEntry, nullptr, emit_wp_unchecked);
          ApplyPreferVectorWidth(*unit.mod, tier, prefer_w);
          auto jit = unit.Compile(sym, tier);
          if (!jit) return nullptr;
          impl->packed_selection = jit->Lookup<PackedFn>(sym);
          if (!impl->packed_selection) return nullptr;
          impl->column_count = layouts.size();
          std::copy(layouts.begin(), layouts.end(), impl->layouts.begin());
          initial_jit_bytes = jit->ChargedBytes();
          impl->jit = std::move(jit);
        }
        impl->cache_charged_bytes =
            initial_jit_bytes + impl->output_charge.Bytes();
        impl->compile_ms.store(ElapsedMs(t0), std::memory_order_relaxed);
        return impl;
      },
      [](const KernelImplPtr& p) { return p->cache_charged_bytes; },
      &cache_hit);
  return Impl::Wrap(std::move(compiled), cache_hit);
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
    const auto& [codes, first_row, nulls, base, dictionary, null_offset] =
        columns[i];
    const auto& layout = impl_->layouts[i];
    uint64_t bytes = 0;
    if (layout.fastlanes) {
      // FastLanes packs one 1024-value tile in `128 * bits` bytes.
      if (first_row > 1024ULL || count > 1024ULL - first_row) {
        return UINT64_MAX;
      }
      bytes = uint64_t{128} * layout.bits;
      if (codes.size() < bytes) return UINT64_MAX;
    } else {
      // Two 32-bit row counts and a width <= 64 fit in uint64_t.
      bytes = ((first_row + count) * layout.bits + 7) / 8;
      if (bytes > codes.size() || (layout.raw_double && base != 0))
        return UINT64_MAX;
    }
    auto& arg = args[i];
    const uint8_t* adj_nulls = reinterpret_cast<const uint8_t*>(nulls);
    uint32_t adj_null_offset = nulls != nullptr ? null_offset : 0U;
    if constexpr (std::endian::native == std::endian::little) {
      if (adj_nulls != nullptr) {
        adj_nulls += (adj_null_offset >> 3U);
        adj_null_offset &= 7U;
      }
    }
    arg = {codes.data(),    adj_nulls, dictionary.data(), base, first_row,
           adj_null_offset, bytes};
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
#ifdef TINYLAMB_HAS_LLVM
  if (impl_->jit) impl_->jit->RecordExecution(count);
#endif
  // Peel a short (1..7 row) unaligned prefix through the same kernel (whose
  // prologue immediately tail-calls `packed_edge_fn`) when doing so aligns
  // every sub-word FastLanes column to `simd_width` and every little-endian
  // nullable column's `null_offset` to a byte boundary. This keeps multi-column
  // scans with mismatched chunk boundaries or mid-byte RLE-split null offsets
  // on the SIMD fast path without adding a non-tail call (and caller-saved
  // spills) to the hot SIMD prologue.
  const uint32_t simd_w = impl_->simd_width;
  if (simd_w >= 2U && simd_w <= 8U && impl_->column_count <= 4U &&
      count >= uint64_t{simd_w} * 2U) {
    uint32_t null_cand = 0U;
    uint32_t fl_cand = 0U;
    uint32_t fl_first0 = 0U;
    bool has_fl = false;
    bool fl_same = true;
    bool all_ok = true;
    for (size_t i = 0; i < impl_->column_count; ++i) {
      const auto& layout = impl_->layouts[i];
      const auto& arg = args[i];
      if (arg.nulls != nullptr) {
        if constexpr (std::endian::native == std::endian::little) {
          if (arg.null_offset != 0U) {
            all_ok = false;
            if (null_cand == 0U) null_cand = 8U - arg.null_offset;
          }
        } else {
          all_ok = false;
          null_cand = 0U;
          fl_cand = 0U;
          break;
        }
      }
      if (layout.fastlanes && layout.bits != 32 && layout.bits != 64) {
        if (!has_fl) {
          fl_first0 = arg.first;
          has_fl = true;
        } else if (arg.first != fl_first0) {
          fl_same = false;
        }
        const uint32_t rem = arg.first & (simd_w - 1U);
        if (rem != 0U) {
          all_ok = false;
          if (fl_cand == 0U) fl_cand = simd_w - rem;
        }
      }
    }
    // Prefer the mod-8 nullable candidate because 8 is a multiple of every
    // simd_w in {2, 4, 8}; the verify loop checks all columns together.
    const uint32_t cand = null_cand != 0U ? null_cand : fl_cand;
    if (!all_ok && fl_same && cand > 0U && count >= uint64_t{cand} + simd_w) {
      bool aligns_all = true;
      for (size_t i = 0; i < impl_->column_count; ++i) {
        const auto& layout = impl_->layouts[i];
        const auto& arg = args[i];
        if (layout.bits > 0 && arg.first > UINT32_MAX - cand) {
          aligns_all = false;
          break;
        }
        if (layout.fastlanes && layout.bits != 32 && layout.bits != 64 &&
            ((arg.first + cand) & (simd_w - 1U)) != 0U) {
          aligns_all = false;
          break;
        }
        if (arg.nulls != nullptr) {
          if constexpr (std::endian::native == std::endian::little) {
            if (((arg.null_offset + cand) & 7U) != 0U) {
              aligns_all = false;
              break;
            }
          } else {
            aligns_all = false;
            break;
          }
        }
      }
      if (aligns_all) {
        const uint64_t kept1 =
            impl_->packed_selection(args.data(), literals, cand, logical);
        if (kept1 == UINT64_MAX) return UINT64_MAX;
        for (size_t i = 0; i < impl_->column_count; ++i) {
          if (impl_->layouts[i].bits > 0) args[i].first += cand;
          if (args[i].nulls != nullptr) {
            if constexpr (std::endian::native == std::endian::little) {
              const uint32_t new_off = args[i].null_offset + cand;
              args[i].nulls += (new_off >> 3U);
              args[i].null_offset = new_off & 7U;
            } else {
              args[i].null_offset += cand;
            }
          }
        }
        const uint64_t kept2 = impl_->packed_selection(
            args.data(), literals, count - cand, logical + kept1);
        if (kept2 == UINT64_MAX) return UINT64_MAX;
        for (uint64_t k = 0; k < kept2; ++k) logical[kept1 + k] += cand;
        return kept1 + kept2;
      }
    }
  }
  return impl_->packed_selection(args.data(), literals, count, logical);
}
uint64_t JitInt64Kernels::RunSelection(const LambScalar::Input* inputs,
                                       const int64_t* literals,
                                       const uint32_t* selection,
                                       uint64_t count, uint32_t* logical_rows,
                                       LambStageArena* arena) const noexcept {
  CHECK_MSG(impl_ && impl_->is_stage && impl_->output_bindings.empty(),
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
  CHECK_MSG(impl_ && impl_->is_stage, "not a scalar stage kernel");
  if (outputs.size() != impl_->output_bindings.size() ||
      (impl_->needs_arena && !arena) || count >= UINT64_MAX - 1ULL ||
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
  for (const auto& alias : impl_->same_frame_aliases) {
    const auto* frame_inputs =
        alias.frame ? outputs[alias.frame - 1].inputs : filter_inputs;
    if (!frame_inputs ||
        frame_inputs[alias.slot].values !=
            frame_inputs[alias.first_slot].values ||
        frame_inputs[alias.slot].nulls != frame_inputs[alias.first_slot].nulls)
      return UINT64_MAX;
  }
  if (impl_->tier == jit_detail::JitCompileTier::kTierD &&
      !CheckStageDisjoint(outputs, selection, count, impl_->filtered,
                          impl_->diag_filter, impl_->diag_frames, filter_inputs,
                          filter_literals, logical_rows, arena)) {
    return UINT64_MAX;
  }
#ifdef TINYLAMB_HAS_LLVM
  const auto& rec = *impl_->recipe;
  const LambScalar* flt = rec.filter ? &*rec.filter : nullptr;
  auto run_c0 = [&](uint64_t start_row,
                    uint64_t initial_out_count) noexcept -> uint64_t {
    return RunStageTierC0(rec.program_ptrs, flt, outputs, selection, start_row,
                          count, filter_inputs, filter_literals, logical_rows,
                          arena, rec.decimal_spans, &rec.stage_ir,
                          initial_out_count);
  };
  bool any_null = false;
  bool any_null_ptr = false;
  if (selection == nullptr) {
    for (const auto& s : impl_->input_slots) {
      const auto* ins =
          s.frame == 0 ? filter_inputs : outputs[s.frame - 1U].inputs;
      if (ins[s.slot].values == nullptr) any_null_ptr = true;
      if (ins[s.slot].nulls != nullptr) any_null = true;
    }
  }
  Impl::Variant v = Impl::SelectVariant(selection, any_null);
  if (impl_->input_slots.empty() && v == Impl::Variant::kWarm) {
    v = Impl::Variant::kHot;
  }
  const bool simd_dense = impl_->simd_width >= 2U && v != Impl::Variant::kGen;
  if (v != Impl::Variant::kGen && !impl_->s8_derived_refs.empty()) {
    constexpr uint64_t kDmSpecial = LambScalar::kDivMagicErrMask |
                                    LambScalar::kDivMagicPosOne |
                                    LambScalar::kDivMagicNegOne;
    using DK = LambScalar::DerivedKind;
    for (const auto& ref : impl_->s8_derived_refs) {
      const int64_t* lits =
          ref.frame == 0 ? filter_literals : outputs[ref.frame - 1U].literals;
      if (lits == nullptr) continue;
      bool bad = false;
      if (ref.kind == DK::kDivMagicI64) {
        bad = (static_cast<uint64_t>(lits[ref.word_off + 1U]) & kDmSpecial) !=
              0ULL;
      } else if (ref.kind == DK::kLikeDesc) {
        bad = (static_cast<uint64_t>(lits[ref.word_off + 1U]) & 3ULL) != 0ULL;
      } else if (ref.kind == DK::kInSetDesc) {
        bad = lits[ref.word_off + 1U] != 0 || lits[ref.word_off] == 0;
        if (!bad && simd_dense) {
          const auto* set =
              std::bit_cast<const CompiledInConstantSet*>(lits[ref.word_off]);
          const uint64_t pk = set->physical_view.kind;
          const bool is_str = set->domain_type == ValueType::kVarChar;
          const bool inline_ok =
              is_str ? (std::endian::native == std::endian::little &&
                        pk == CompiledInPhysicalView::kInlineSmallStr)
                     : (pk == CompiledInPhysicalView::kInlineInt ||
                        pk == CompiledInPhysicalView::kMask64 ||
                        pk == CompiledInPhysicalView::kBitset);
          if (!inline_ok) bad = true;
        }
      }
      if (bad) return run_c0(0ULL, 0ULL);
    }
  }
  if (v == Impl::Variant::kHot && rec.is_hot_iota_filter && !any_null_ptr &&
      logical_rows != nullptr) {
    for (uint64_t i = 0; i < count; ++i) {
      logical_rows[i] = static_cast<uint32_t>(i);
    }
    return count;
  }
  const bool use_hot_remap =
      v == Impl::Variant::kHot && !rec.hot_input_map.empty();
  if (use_hot_remap && any_null_ptr) {
    return run_c0(0ULL, 0ULL);
  }
  if (simd_dense && (count < 64ULL || any_null_ptr)) {
    return run_c0(0ULL, 0ULL);
  }
  const auto vidx = static_cast<size_t>(v);
  Impl::StageFn fn = impl_->variant_fns[vidx].load(std::memory_order_acquire);
  if (fn == nullptr) {
    if (impl_->variant_in_flight[vidx].load(std::memory_order_acquire)) {
      return run_c0(0ULL, 0ULL);
    }
    if (jit_detail::CanRunAsyncJit()) {
      impl_->ScheduleVariantAsync(v);
    } else {
      fn = impl_->EnsureVariant(v);
    }
    if (fn == nullptr) return run_c0(0ULL, 0ULL);
  }
  const uint64_t exec_rows = simd_dense ? (count & ~uint64_t{63}) : count;
  impl_->variant_jits[vidx]->RecordExecution(exec_rows);
  const LambScalar::Input* call_filter_inputs = filter_inputs;
  std::array<LambScalar::Input, kMaxHotRemapInputs> stack_hot_in{};
  if (use_hot_remap) {
    if (rec.hot_input_map.size() > stack_hot_in.size()) {
      return run_c0(0ULL, 0ULL);
    }
    for (size_t i = 0; i < rec.hot_input_map.size(); ++i) {
      stack_hot_in[i] = filter_inputs[rec.hot_input_map[i]];
    }
    call_filter_inputs = stack_hot_in.data();
  }
  const uint64_t ret = fn(outputs.data(), selection, count, call_filter_inputs,
                          filter_literals, logical_rows, arena);
  if (simd_dense && ret == UINT64_MAX - 1ULL) {
    return run_c0(0ULL, 0ULL);
  }
  if (simd_dense && ret != UINT64_MAX && (count & 63ULL) != 0ULL) {
    return run_c0(count & ~uint64_t{63}, ret);
  }
  return ret;
#else
  (void)outputs;
  (void)selection;
  (void)count;
  (void)filter_inputs;
  (void)filter_literals;
  (void)logical_rows;
  (void)arena;
  return UINT64_MAX;
#endif
}

namespace {
[[nodiscard]] int32_t ClampK5bW0(int32_t w0) noexcept {
  return std::clamp(w0, ExactF64Sum::kMinWindowBase,
                    ExactF64Sum::kMaxWindowBase);
}
[[nodiscard]] int32_t AutoPickW0FromDirect(const int64_t* vals,
                                           const uint64_t* nulls,
                                           const uint32_t* selection,
                                           uint64_t count) noexcept {
  if (!vals || count == 0) return -1;
  const uint64_t lim = std::min<uint64_t>(count, 64);
  for (uint64_t i = 0; i < lim; ++i) {
    const uint64_t row = selection != nullptr ? selection[i] : i;
    if (nulls != nullptr && ((nulls[row >> 6] >> (row & 63U)) & 1ULL) != 0ULL) {
      continue;
    }
    const auto bits = static_cast<uint64_t>(vals[row]);
    const uint32_t exp = static_cast<uint32_t>((bits >> 52) & 0x7FFULL);
    if (exp >= 1U && exp <= 2046U) {
      return ClampK5bW0(static_cast<int32_t>((exp - 1U) >> 5));
    }
  }
  return -1;
}

bool DrainK5bMissBuf(ExactF64MissBuf* buf, ExactF64Sum* const* dst_exact,
                     uint32_t* miss_counts, int32_t* first_miss_w0) noexcept {
  if (buf == nullptr || buf->count == 0) return true;
  const uint32_t n = buf->count;
  for (uint32_t i = 0; i < n; ++i) {
    const uint16_t a = buf->agg_idx[i];
    const uint64_t b = buf->bits[i];
    ++miss_counts[a];
    if (first_miss_w0[a] < 0) {
      const uint32_t exp = static_cast<uint32_t>((b >> 52) & 0x7FFULL);
      if (exp >= 1U && exp <= 2046U) {
        first_miss_w0[a] = std::clamp(static_cast<int32_t>((exp - 1U) >> 5),
                                      ExactF64Sum::kMinWindowBase,
                                      ExactF64Sum::kMaxWindowBase);
      }
    }
    ExactF64Sum* dst = dst_exact[a];
    if (dst == nullptr || ExactF64Sum::TryAddBits(dst, b, 1) == 0) {
      buf->count = 0;
      return false;
    }
  }
  buf->count = 0;
  return true;
}
}  // namespace

TINYLAMB_JIT_CALL_BOUNDARY
uint64_t JitInt64Kernels::RunReduceStage(
    const ReduceStageArgs& args) const noexcept {
  if (!impl_ || !impl_->is_reduce) return UINT64_MAX;
  const size_t na = impl_->reduce_aggs.size();
  if (na == 0 || na > kMaxReduceStageAggs) return UINT64_MAX;
  if (!impl_->reduce_all_sum_double && args.state_buf == nullptr) {
    return UINT64_MAX;
  }
  if (impl_->filtered &&
      !impl_->filter_bindings.Accepts(args.filter_inputs, args.filter_literals))
    return UINT64_MAX;
  for (size_t e = 0; e < impl_->reduce_expr_count; ++e) {
    const auto& req = impl_->output_bindings[e];
    const LambScalar::Input* ein =
        args.expr_inputs != nullptr ? args.expr_inputs[e] : nullptr;
    const int64_t* elit =
        args.expr_literals != nullptr ? args.expr_literals[e] : nullptr;
    if (!req.Accepts(ein, elit)) return UINT64_MAX;
  }
  if (args.count == 0) return 0;

  using enum JitStageAggKind;
  const auto& layout = impl_->reduce_layout;
  array<ExactF64Sum*, kMaxReduceStageAggs> dst_exact{};
  array<int32_t, kMaxReduceStageAggs> w0_arr{};
  const bool any_sum_double = impl_->reduce_any_sum_double;
  size_t na_f64 = 0;
  bool any_wants_3 = false;
  bool any_wants_2 = false;
  for (size_t a = 0; a < na; ++a) {
    const auto& binding = impl_->reduce_aggs[a];
    const auto& spec = binding.spec;
    const bool is_direct = binding.expr_index == StageAggBinding::kDirectInput;
    const int64_t* dval = (is_direct && args.direct_vals != nullptr)
                              ? args.direct_vals[a]
                              : nullptr;
    const uint64_t* dnull = (is_direct && args.direct_nulls != nullptr)
                                ? args.direct_nulls[a]
                                : nullptr;
    if (is_direct && spec.kind != kCountStar && spec.kind != kCountExpr &&
        dval == nullptr) {
      return UINT64_MAX;
    }
    if (spec.kind == kSumDouble) {
      ExactF64Sum* dst =
          (args.exact_sums != nullptr) ? args.exact_sums[a] : nullptr;
      if (dst == nullptr) {
        if (spec.lazy_exact_f64 || args.state_buf == nullptr) return UINT64_MAX;
        std::memcpy(&dst, args.state_buf + layout.fields[a].value_offset,
                    sizeof(dst));
        if (dst == nullptr) return UINT64_MAX;
      }
      dst_exact[a] = dst;
      ++na_f64;
      int32_t w0 = 31;
      if (args.window_hints != nullptr) {
        auto& h = args.window_hints[a];
        if (h.w0 >= ExactF64Sum::kMinWindowBase &&
            h.w0 <= ExactF64Sum::kMaxWindowBase) {
          w0 = h.w0;
        } else if (is_direct && dval != nullptr) {
          const int32_t picked =
              AutoPickW0FromDirect(dval, spec.nullable ? dnull : nullptr,
                                   args.selection, args.count);
          if (picked > 0) {
            w0 = picked;
            h.w0 = static_cast<int8_t>(picked);
          }
        }
        if (h.limbs == 0U) {
          h.limbs = impl_->reduce_default_two_limb ? 2U : 3U;
        }
        if (h.limbs == 2U) {
          any_wants_2 = true;
        } else {
          any_wants_3 = true;
        }
      }
      w0_arr[a] = ClampK5bW0(w0);
    }
  }
  const bool want_two_limb =
      any_sum_double &&
      (args.window_hints == nullptr ? impl_->reduce_default_two_limb
                                    : (any_wants_2 && !any_wants_3));

  if (args.miss_buf != nullptr) args.miss_buf->count = 0;
  // Check prior NaN before EnsureReduceFn so a 2L->3L promotion on a state
  // that already holds NaN never triggers a dead compile (executed == 0).
  if (args.state_buf != nullptr) {
    for (size_t a = 0; a < na; ++a) {
      const auto& f = layout.fields[a];
      if (f.has_nan_bit && AggStateLayout::TestBit(
                               args.state_buf, layout.nan_offset, f.nan_bit)) {
        return UINT64_MAX;
      }
    }
  }

  const size_t slot = want_two_limb ? 1U : 0U;
  Impl::ReduceFn fn = impl_->reduce_fns[slot].load(std::memory_order_acquire);
#ifdef TINYLAMB_HAS_LLVM
  if (!fn) {
    const uint64_t failed_ep =
        impl_->reduce_failed_epoch[slot].load(std::memory_order_acquire);
    if (failed_ep == UINT64_MAX ||
        (failed_ep != 0 && failed_ep == jit_detail::g_jit_reclaim_epoch.load(
                                            std::memory_order_acquire))) {
      return UINT64_MAX;
    }
    if (impl_->reduce_in_flight[slot].load(std::memory_order_acquire)) {
      return kReducePending;
    }
    if (jit_detail::CanRunAsyncJit()) {
      return impl_->ScheduleReduceAsync(want_two_limb) ? kReducePending
                                                       : UINT64_MAX;
    }
    fn = impl_->EnsureReduceFn(want_two_limb);
  }
#endif
  if (!fn) return UINT64_MAX;

  array<uint32_t, kMaxReduceStageAggs> miss_counts{};
  array<int32_t, kMaxReduceStageAggs> first_miss_w0{};
  array<bool, kMaxReduceStageAggs> saw_in_win_nz{};
  first_miss_w0.fill(-1);

  alignas(64) array<uint64_t, 8> oow_scratch{};
  array<Impl::ReduceK5bOut, kMaxReduceStageAggs> k5b_out;
  ExactF64MissBuf* usable_miss =
      (args.miss_buf != nullptr && args.miss_buf->bits != nullptr &&
       args.miss_buf->agg_idx != nullptr && args.miss_buf->capacity > 0)
          ? args.miss_buf
          : nullptr;
  Impl::ReduceExecDesc desc{};
  desc.expr_inputs = args.expr_inputs;
  desc.expr_literals = args.expr_literals;
  desc.filter_inputs = args.filter_inputs;
  desc.filter_literals = args.filter_literals;
  desc.selection = args.selection;
  desc.miss_buf = usable_miss;
  desc.k5b_out = any_sum_double ? k5b_out.data() : nullptr;
  desc.oow_scratch = any_sum_double ? oow_scratch.data() : nullptr;
  for (size_t a = 0; a < na; ++a) {
    const auto& binding = impl_->reduce_aggs[a];
    const auto& spec = binding.spec;
    const bool is_direct = binding.expr_index == StageAggBinding::kDirectInput;
    if (is_direct && args.direct_vals != nullptr) {
      desc.dvals[a] = args.direct_vals[a];
    }
    if (is_direct && spec.nullable && spec.kind != kCountStar &&
        args.direct_nulls != nullptr) {
      desc.dnulls[a] = args.direct_nulls[a];
    }
    desc.w0[a] = w0_arr[a];
  }

#ifdef TINYLAMB_HAS_LLVM
  if (impl_->reduce_jits[slot]) {
    impl_->reduce_jits[slot]->RecordExecution(args.count);
  }
#endif

  auto update_hints = [&](uint64_t matched_rows) noexcept {
    if (args.window_hints == nullptr || !any_sum_double) return;
    const uint32_t promote_thr = std::max<uint32_t>(
        4U, static_cast<uint32_t>(std::min<uint64_t>(matched_rows, UINT32_MAX) /
                                  50U));
    for (size_t a = 0; a < na; ++a) {
      if (impl_->reduce_aggs[a].spec.kind != kSumDouble) continue;
      auto& h = args.window_hints[a];
      const bool was_unset = h.w0 < ExactF64Sum::kMinWindowBase ||
                             h.w0 > ExactF64Sum::kMaxWindowBase;
      if (was_unset) {
        if (first_miss_w0[a] >= ExactF64Sum::kMinWindowBase &&
            (!saw_in_win_nz[a] || miss_counts[a] > promote_thr)) {
          h.w0 = static_cast<int8_t>(first_miss_w0[a]);
        } else if (saw_in_win_nz[a]) {
          h.w0 = static_cast<int8_t>(w0_arr[a]);
        }
      } else if (want_two_limb && miss_counts[a] > promote_thr) {
        h.limbs = 3U;
      }
    }
  };

  auto run_seg = [&](uint8_t* dst_state, ExactF64Sum* const* dst_es,
                     uint64_t t0, uint64_t t1,
                     bool drain_miss) noexcept -> uint64_t {
    desc.state_buf = dst_state;
    const uint64_t m = CallJit(fn, &desc, t0, t1);
    if (m == UINT64_MAX) return UINT64_MAX;
    if (any_sum_double) {
      for (size_t a = 0; a < na; ++a) {
        if (impl_->reduce_aggs[a].spec.kind != kSumDouble) continue;
        const auto& ko = k5b_out[a];
        if ((ko.flags & ExactF64Sum::kFlagSeen) == 0) continue;
        if ((ko.l0 | ko.l1 | ko.l2) != 0) saw_in_win_nz[a] = true;
        if (ExactF64Sum::TryAddWindow3(dst_es[a], static_cast<int>(w0_arr[a]),
                                       ko.l0, ko.l1, ko.l2,
                                       static_cast<uint8_t>(ko.flags)) == 0) {
          return UINT64_MAX;
        }
      }
      if (drain_miss && usable_miss != nullptr && usable_miss->count > 0 &&
          !DrainK5bMissBuf(usable_miss, dst_es, miss_counts.data(),
                           first_miss_w0.data())) {
        return UINT64_MAX;
      }
    }
    return m;
  };

  auto fail_reset = [&]() noexcept -> uint64_t {
    if (args.miss_buf != nullptr) args.miss_buf->count = 0;
    return UINT64_MAX;
  };

  const bool is_simd_dense =
      args.selection == nullptr && impl_->simd_width >= 2U;
  const bool single_call =
      args.count <= ExactF64Sum::kWindowMaxRows &&
      (!is_simd_dense || args.count < 64U || (args.count & 63U) == 0U);
  // Direct in-place commit is atomic iff there is no `ExactF64Sum` allocation
  // after `fn()` writes `state_buf`, or there is a single `TryAddWindow3` call
  // (which leaves `*dst` untouched on Wide OOM) with no `state_buf`/`miss_buf`.
  const bool direct_single_call =
      single_call &&
      (!any_sum_double ||
       (args.state_buf == nullptr && na_f64 == 1U && usable_miss == nullptr));
  if (direct_single_call) {
    const uint64_t matched = run_seg(args.state_buf, dst_exact.data(), 0,
                                     args.count, /*drain_miss=*/true);
    if (matched == UINT64_MAX) return fail_reset();
    update_hints(matched);
    return matched;
  }

  // Staged commit for: (a) single-segment calls that could otherwise partially
  // commit `state_buf` or `dst_exact[0..a-1]` on Wide OOM, and (b) L20
  // multi-tile (> 1024 rows) or dense+tail splits (64-aligned SIMD body plus
  // < 64 scalar tail). Caller state is mutated only after every fallible step
  // (SQL errors, count overflow, miss-buf capacity, and Wide allocations)
  // succeeds.
  array<uint64_t, 64> stack_state{};
  uint8_t* local_state = nullptr;
  vector<uint64_t> heap_state;
  if (args.state_buf != nullptr) {
    if (layout.record_bytes <= sizeof(stack_state)) {
      local_state = reinterpret_cast<uint8_t*>(stack_state.data());
    } else {
      try {
        heap_state.assign((layout.record_bytes + 7U) / 8U, 0);
      } catch (...) {
        return UINT64_MAX;
      }
      local_state = reinterpret_cast<uint8_t*>(heap_state.data());
    }
  }
  array<ExactF64Sum, kMaxReduceStageAggs> local_exact;
  array<ExactF64Sum*, kMaxReduceStageAggs> local_exact_ptrs{};
  array<bool, kMaxReduceStageAggs> was_wide{};
  if (any_sum_double) {
    for (size_t a = 0; a < na; ++a) {
      if (impl_->reduce_aggs[a].spec.kind == kSumDouble) {
        local_exact_ptrs[a] = &local_exact[a];
        was_wide[a] = dst_exact[a]->IsWide();
      }
    }
  }
  uint64_t matched = 0;
  if (single_call) {
    desc.state_buf = local_state;
    matched = fn(&desc, 0, args.count);
    if (matched == UINT64_MAX) return fail_reset();
  } else {
    for (uint64_t t0 = 0; t0 < args.count; t0 += ExactF64Sum::kWindowMaxRows) {
      const uint64_t t1 =
          std::min<uint64_t>(t0 + ExactF64Sum::kWindowMaxRows, args.count);
      const uint64_t tlen = t1 - t0;
      if (is_simd_dense && tlen >= 64U && (tlen & 63U) != 0U) {
        const uint64_t tfull = t0 + (tlen & ~uint64_t{63});
        const uint64_t m0 = run_seg(local_state, local_exact_ptrs.data(), t0,
                                    tfull, /*drain_miss=*/false);
        if (m0 == UINT64_MAX) return fail_reset();
        const uint64_t m1 = run_seg(local_state, local_exact_ptrs.data(), tfull,
                                    t1, /*drain_miss=*/true);
        if (m1 == UINT64_MAX) return fail_reset();
        matched += m0 + m1;
      } else {
        const uint64_t m = run_seg(local_state, local_exact_ptrs.data(), t0, t1,
                                   /*drain_miss=*/true);
        if (m == UINT64_MAX) return fail_reset();
        matched += m;
      }
    }
  }
  array<int64_t, kMaxReduceStageAggs> merged_cnt{};
  if (args.state_buf != nullptr) {
    for (size_t a = 0; a < na; ++a) {
      const auto& f = layout.fields[a];
      if (!f.has_count) continue;
      const int64_t c0 =
          AggStateLayout::LoadI64(args.state_buf, f.count_offset);
      const int64_t c1 = AggStateLayout::LoadI64(local_state, f.count_offset);
      if (__builtin_add_overflow(c0, c1, &merged_cnt[a])) return fail_reset();
    }
  }
  if (any_sum_double) {
    // Phase 1 (fallible, zero mutation of `dst_exact` or `args.state_buf`):
    // stage and merge every non-wide destination into `local_exact[a]`. On
    // `single_call`, already-wide destinations stay buffered in `k5b_out` and
    // `usable_miss` so they never request a second Wide allocation.
    if (single_call) {
      for (size_t a = 0; a < na; ++a) {
        if (impl_->reduce_aggs[a].spec.kind != kSumDouble) continue;
        const auto& ko = k5b_out[a];
        if ((ko.flags & ExactF64Sum::kFlagSeen) == 0) continue;
        if ((ko.l0 | ko.l1 | ko.l2) != 0) saw_in_win_nz[a] = true;
        if (!was_wide[a] &&
            ExactF64Sum::TryAddWindow3(
                &local_exact[a], static_cast<int>(w0_arr[a]), ko.l0, ko.l1,
                ko.l2, static_cast<uint8_t>(ko.flags)) == 0) {
          return fail_reset();
        }
      }
      if (usable_miss != nullptr && usable_miss->count > 0) {
        for (uint32_t i = 0; i < usable_miss->count; ++i) {
          const uint16_t a = usable_miss->agg_idx[i];
          const uint64_t b = usable_miss->bits[i];
          ++miss_counts[a];
          if (first_miss_w0[a] < 0) {
            const uint32_t exp = static_cast<uint32_t>((b >> 52) & 0x7FFULL);
            if (exp >= 1U && exp <= 2046U) {
              first_miss_w0[a] =
                  ClampK5bW0(static_cast<int32_t>((exp - 1U) >> 5));
            }
          }
          if (!was_wide[a] &&
              ExactF64Sum::TryAddBits(&local_exact[a], b, 1) == 0) {
            return fail_reset();
          }
        }
      }
    }
    for (size_t a = 0; a < na; ++a) {
      if (impl_->reduce_aggs[a].spec.kind != kSumDouble || was_wide[a] ||
          !local_exact[a].Seen() || !dst_exact[a]->Seen()) {
        continue;
      }
      if (!local_exact[a].TryAddScaled(*dst_exact[a], 1)) return fail_reset();
    }
    // Phase 2 (infallible, zero allocation): commit already-wide destinations
    // in place and `noexcept`-move staged non-wide destinations.
    for (size_t a = 0; a < na; ++a) {
      if (impl_->reduce_aggs[a].spec.kind != kSumDouble) continue;
      if (was_wide[a]) {
        if (single_call) {
          const auto& ko = k5b_out[a];
          if ((ko.flags & ExactF64Sum::kFlagSeen) != 0) {
            [[maybe_unused]] const uint64_t ok = ExactF64Sum::TryAddWindow3(
                dst_exact[a], static_cast<int>(w0_arr[a]), ko.l0, ko.l1, ko.l2,
                static_cast<uint8_t>(ko.flags));
            assert(ok != 0);
          }
        } else if (local_exact[a].Seen()) {
          dst_exact[a]->Merge(local_exact[a]);
        }
      } else if (local_exact[a].Seen()) {
        *dst_exact[a] = std::move(local_exact[a]);
      }
    }
    if (single_call && usable_miss != nullptr && usable_miss->count > 0) {
      for (uint32_t i = 0; i < usable_miss->count; ++i) {
        const uint16_t a = usable_miss->agg_idx[i];
        if (!was_wide[a]) continue;
        [[maybe_unused]] const uint64_t ok =
            ExactF64Sum::TryAddBits(dst_exact[a], usable_miss->bits[i], 1);
        assert(ok != 0);
      }
      usable_miss->count = 0;
    }
  }
  if (args.state_buf != nullptr) {
    for (size_t a = 0; a < na; ++a) {
      const auto& f = layout.fields[a];
      const bool loc_ne =
          f.has_count
              ? AggStateLayout::LoadI64(local_state, f.count_offset) > 0
              : AggStateLayout::TestBit(local_state, layout.non_empty_offset,
                                        f.non_empty_bit);
      const bool dst_ne =
          f.has_count
              ? AggStateLayout::LoadI64(args.state_buf, f.count_offset) > 0
              : AggStateLayout::TestBit(args.state_buf, layout.non_empty_offset,
                                        f.non_empty_bit);
      if (f.has_count) {
        AggStateLayout::StoreI64(args.state_buf, f.count_offset, merged_cnt[a]);
      } else if (f.needs_non_empty_bit && loc_ne) {
        AggStateLayout::SetBit(args.state_buf, layout.non_empty_offset,
                               f.non_empty_bit);
      }
      if (!loc_ne) continue;
      switch (impl_->reduce_aggs[a].spec.kind) {
        case kCountStar:
        case kCountExpr:
        case kSumDouble:
          break;
        case kSumInt64: {
          const auto v1 = AggStateLayout::LoadInt128(local_state, f);
          const auto v0 = dst_ne ? AggStateLayout::LoadInt128(args.state_buf, f)
                                 : platform::Int128{0};
          AggStateLayout::StoreInt128(args.state_buf, f, v0 + v1);
          break;
        }
        case kMinInt64:
        case kMaxInt64: {
          const int64_t v1 =
              AggStateLayout::LoadI64(local_state, f.value_offset);
          const int64_t v0 =
              AggStateLayout::LoadI64(args.state_buf, f.value_offset);
          const bool take =
              !dst_ne ||
              (impl_->reduce_aggs[a].spec.kind == kMinInt64 ? v1 < v0
                                                            : v1 > v0);
          if (take)
            AggStateLayout::StoreI64(args.state_buf, f.value_offset, v1);
          break;
        }
        case kMinDouble:
        case kMaxDouble: {
          const int64_t b1 =
              AggStateLayout::LoadI64(local_state, f.value_offset);
          const int64_t b0 =
              AggStateLayout::LoadI64(args.state_buf, f.value_offset);
          const double d1 = std::bit_cast<double>(b1);
          const double d0 = std::bit_cast<double>(b0);
          const bool take =
              !dst_ne ||
              (impl_->reduce_aggs[a].spec.kind == kMinDouble ? d1 < d0
                                                             : d1 > d0);
          if (take)
            AggStateLayout::StoreI64(args.state_buf, f.value_offset, b1);
          break;
        }
      }
    }
  }
  update_hints(matched);
  return matched;
}

double JitInt64Kernels::CompileMilliseconds() const {
  return impl_ ? impl_->compile_ms.load(std::memory_order_relaxed) : 0.0;
}

#ifdef TINYLAMB_HAS_LLVM
namespace {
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
                       bool bounds_checked = true, bool fastlanes = false) {
  if (w == 0) {
    return u.I64(0);
  }
  constexpr bool native_msb = std::endian::native == std::endian::big;
  if (fastlanes && w != 32 && w != 64) {
    // VLDB'25 FastLanes 1024-value transposed LE bit-packing:
    //   bw in [1, 31]: 32 lanes x 32 steps of LE u32 (128 * bw bytes/tile)
    //   bw in [33, 63]: 16 lanes x 64 steps of LE u64 (128 * bw bytes/tile)
    // Caller guarantees `idx < 1024` and `packed` has >= `128 * bw` bytes.
    if (w <= 31) {
      Val* step = u.LShr(idx, u.I64(5));
      Val* lane = u.And(idx, u.I64(31));
      Val* bp = (w == 1) ? step : u.Mul(step, u.I64(w));
      Val* word_idx = u.LShr(bp, u.I64(5));
      Val* off64 = u.And(bp, u.I64(31));
      Val* off32 = u.b.CreateTrunc(off64, u.i32);
      Val* byte_off = u.Or(u.Shl(word_idx, u.I64(7)), u.Shl(lane, u.I64(2)));
      Val* w0 = u.Load(u.i32, u.b.CreateInBoundsGEP(u.i8, packed, byte_off), 1);
      if constexpr (native_msb) {
        w0 = u.b.CreateCall(u.Intrinsic(llvm::Intrinsic::bswap, {u.i32}), {w0});
      }
      Val* q = nullptr;
      if ((32U % w) == 0U) {
        q = u.b.CreateLShr(w0, off32);
      } else {
        Val* cross = u.Ult(u.I64(32U - w), off64);
        Val* off1 = u.Sel(cross, u.Add(byte_off, u.I64(128)), byte_off);
        Val* w1 = u.Load(u.i32, u.b.CreateInBoundsGEP(u.i8, packed, off1), 1);
        if constexpr (native_msb) {
          w1 = u.b.CreateCall(u.Intrinsic(llvm::Intrinsic::bswap, {u.i32}),
                              {w1});
        }
        q = u.b.CreateCall(u.Intrinsic(llvm::Intrinsic::fshr, {u.i32}),
                           {w1, w0, off32});
      }
      return u.Z64(u.b.CreateAnd(q, u.I32((uint32_t{1} << w) - 1U)));
    }
    Val* step = u.LShr(idx, u.I64(4));
    Val* lane = u.And(idx, u.I64(15));
    Val* bp = u.Mul(step, u.I64(w));
    Val* word_idx = u.LShr(bp, u.I64(6));
    Val* off = u.And(bp, u.I64(63));
    Val* byte_off = u.Or(u.Shl(word_idx, u.I64(7)), u.Shl(lane, u.I64(3)));
    Val* w0 = u.Load(u.i64, u.b.CreateInBoundsGEP(u.i8, packed, byte_off), 1);
    if constexpr (native_msb) {
      w0 = u.b.CreateCall(u.Intrinsic(llvm::Intrinsic::bswap, {u.i64}), {w0});
    }
    Val* cross = u.Ult(u.I64(64U - w), off);
    Val* off1 = u.Sel(cross, u.Add(byte_off, u.I64(128)), byte_off);
    Val* w1 = u.Load(u.i64, u.b.CreateInBoundsGEP(u.i8, packed, off1), 1);
    if constexpr (native_msb) {
      w1 = u.b.CreateCall(u.Intrinsic(llvm::Intrinsic::bswap, {u.i64}), {w1});
    }
    Val* q = u.b.CreateCall(u.Intrinsic(llvm::Intrinsic::fshr, {u.i64}),
                            {w1, w0, off});
    return u.And(q, u.I64((uint64_t{1} << w) - 1ULL));
  }
  if (IsByteAlignedWidth(w)) {
    Ty* ty = w == 8 ? u.i8 : (w == 16 ? u.i16 : (w == 32 ? u.i32 : u.i64));
    Val* v = u.LoadAt(ty, packed, idx, 1);
    if (w > 8 && msb_first != native_msb)
      v = u.b.CreateCall(u.Intrinsic(llvm::Intrinsic::bswap, {ty}), {v});
    return w == 64 ? v : u.Z64(v);
  }
  Val* bp = u.Mul(idx, u.I64(w));
  Val *byte_pos = u.LShr(bp, u.I64(3)), *bit_off = u.And(bp, u.I64(7));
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
  if (big_endian != (std::endian::native == std::endian::big))
    bits = u.b.CreateCall(u.Intrinsic(llvm::Intrinsic::bswap, {u.i64}), {bits});
  return {bits, missing};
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
    Val *lnz = u.Ne(l.bits, z), *rnz = u.Ne(r.bits, z);
    if (op == kXor) {
      *err = u.Or(EmitNonBool(u, l), EmitNonBool(u, r));
      return {u.Z64(u.Xor(lnz, rnz)), en};
    }
    const bool is_and = op == kAnd;
    Val* rhs_active = u.Or(l.is_null, is_and ? lnz : u.Not(lnz));
    *err = u.Or(EmitNonBool(u, l),
                u.Sel(rhs_active, EmitNonBool(u, r), BFalse(u)));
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

#if defined(__clang__) && (defined(__x86_64__) || defined(__aarch64__))
#define TINYLAMB_JIT_HELPER_CC [[clang::preserve_most]]
#else
#define TINYLAMB_JIT_HELPER_CC
#endif

extern "C" TINYLAMB_JIT_HELPER_CC int32_t TinylambMemcmp(const void* lhs,
                                                         const void* rhs,
                                                         size_t len) noexcept {
  return std::memcmp(lhs, rhs, len);
}

extern "C" TINYLAMB_JIT_HELPER_CC int64_t
TinylambProbeIn(const CompiledInConstantSet* set, int64_t bits) noexcept {
  if (set->domain_type == ValueType::kVarChar)
    return set->ProbeString(std::bit_cast<const StringSlice*>(bits)->View());
  return set->ProbeInt64(bits);
}

extern "C" TINYLAMB_JIT_HELPER_CC const CompiledInPhysicalView*
TinylambInSetView(const CompiledInConstantSet* set) noexcept {
  return set ? &set->physical_view : nullptr;
}

// Conditional arms must agree on the representation of the selected value.
// A frame-relative literal cannot be exposed as a column descriptor.
extern "C" TINYLAMB_JIT_HELPER_CC const StringSlice* TinylambLiteralSlice(
    LambStageArena* arena, const void* data) noexcept {
  return arena->Borrow(StageTextView(data, true));
}

extern "C" TINYLAMB_JIT_HELPER_CC void TinylambFinishLane(
    LambStageArena* arena) noexcept {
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

// E18: prologue-only packer for un-derived kFrameSlot slice literals
// (`{int64_t len, bytes...}`) into 16B zero-padded StringSlice words `{w0,w1}`.
// Caller validates `0 <= len <= UINT32_MAX` before calling.
extern "C" TINYLAMB_JIT_HELPER_CC JitWordResult
TinylambPackSliceHeader(const int64_t* body) noexcept {
  if (!body) return {0, 0};
  const int64_t raw_len = body[0];
  if (raw_len < 0 || static_cast<uint64_t>(raw_len) > UINT32_MAX) {
    return {0, 0};
  }
  const auto len = static_cast<uint32_t>(raw_len);
  const char* data = reinterpret_cast<const char*>(body + 1);
  uint64_t w0 = 0;
  uint64_t w1 = 0;
  if (len <= StringSlice::kInlineLimit) {
    const StringSlice s = StringSlice::MakeInline({data, len});
    std::memcpy(&w0, &s, sizeof(w0));
    std::memcpy(&w1, reinterpret_cast<const char*>(&s) + 8, sizeof(w1));
  } else {
    const StringSlice s = StringSlice::MakePointer(data, len);
    std::memcpy(&w0, &s, sizeof(w0));
  }
  return {w0, w1};
}

// E18: sparse cold >12B / prefix-tied StringSlice lane comparator called only
// when `cand_mask != 0`. Keeps live SIMD/k-mask state out of the cold block
// and preserves pure pointer provenance (`lhs_base`/`rhs_base` are typed
// `StringSlice*` or `{int64_t len, bytes...}` literal descriptors).
extern "C" TINYLAMB_JIT_HELPER_CC uint64_t TinylambCompareSliceMask(
    uint64_t cand_mask, const void* lhs_base, const void* rhs_base,
    uint64_t lane_base, uint64_t op_and_flags) noexcept {
  const auto op = static_cast<BO>(op_and_flags & 0xFFFFU);
  const bool lhs_lit = (op_and_flags & (uint64_t{1} << 16U)) != 0ULL;
  const bool rhs_lit = (op_and_flags & (uint64_t{1} << 17U)) != 0ULL;
  const std::string_view l_lit =
      lhs_lit ? StageTextView(lhs_base, true) : std::string_view{};
  const std::string_view r_lit =
      rhs_lit ? StageTextView(rhs_base, true) : std::string_view{};
  const auto* l_arr =
      lhs_lit ? nullptr : static_cast<const StringSlice*>(lhs_base);
  const auto* r_arr =
      rhs_lit ? nullptr : static_cast<const StringSlice*>(rhs_base);
  uint64_t result = 0;
  while (cand_mask != 0ULL) {
    const unsigned j = static_cast<unsigned>(std::countr_zero(cand_mask));
    cand_mask &= cand_mask - 1ULL;
    const std::string_view lv = lhs_lit ? l_lit : l_arr[lane_base + j].View();
    const std::string_view rv = rhs_lit ? r_lit : r_arr[lane_base + j].View();
    bool hit = false;
    if (op == BO::kEquals) {
      hit = lv.size() == rv.size() &&
            (lv.size() <= 4U ||
             std::memcmp(lv.data() + 4U, rv.data() + 4U, lv.size() - 4U) == 0);
    } else {
      const size_t n = std::min(lv.size(), rv.size());
      const int cmp =
          n <= 4U ? 0 : std::memcmp(lv.data() + 4U, rv.data() + 4U, n - 4U);
      const int ord =
          cmp != 0
              ? cmp
              : (lv.size() < rv.size() ? -1 : (lv.size() > rv.size() ? 1 : 0));
      switch (op) {
        case BO::kLessThan:
          hit = ord < 0;
          break;
        case BO::kLessThanEquals:
          hit = ord <= 0;
          break;
        case BO::kGreaterThan:
          hit = ord > 0;
          break;
        case BO::kGreaterThanEquals:
          hit = ord >= 0;
          break;
        default:
          break;
      }
    }
    if (hit) result |= uint64_t{1} << j;
  }
  return result;
}

// One ABI for all variable-length text results. A catchable SQL error
// is distinct from a failed invocation, even inside a recovery arm.
extern "C" TINYLAMB_JIT_HELPER_CC JitPtrResult
TinylambTextResult(LambStageArena* arena, uint32_t operation, uint32_t flags,
                   const void* data, const void* rhs, int64_t arg,
                   int64_t length, const void* replacement) noexcept {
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

// E12: fused 3-way CONCAT with single-pass length sum + 1 arena alloc +
// direct writes (preserving kTooBigData).
extern "C" TINYLAMB_JIT_HELPER_CC JitPtrResult
TinylambConcat3(LambStageArena* arena, uint32_t flags, const void* a,
                const void* b, const void* c) noexcept {
  try {
    const std::string_view parts[3] = {
        StageTextView(a, flags & 1U),
        StageTextView(b, flags & 2U),
        StageTextView(c, flags & 4U),
    };
    const StringSlice* out = arena->ConcatMany(parts);
    if (!out) {
      const auto& status = arena->GetStatus();
      if (!MustAbortEvaluation(status) &&
          status.GetCode() != StatusCode::kCorrupt)
        return {nullptr, 1};
      return {nullptr, 2};
    }
    return {out, 0};
  } catch (const std::bad_alloc&) {
    arena->RecordFailure(StatusCode::kMemoryLimitExceeded);
    return {nullptr, 2};
  } catch (...) {
    return {nullptr, 2};
  }
}

// E12: N-ary CONCAT (arity >= 4) with single-pass length sum + 1 arena alloc +
// direct writes via LambStageArena::ConcatMany (preserving kTooBigData).
extern "C" TINYLAMB_JIT_HELPER_CC JitPtrResult
TinylambConcatN(LambStageArena* arena, uint32_t arity, const uint8_t* lit_flags,
                const void* const* ptrs) noexcept {
  try {
    std::array<std::string_view, 16> small_parts;
    std::vector<std::string_view> big_parts;
    std::string_view* dst = small_parts.data();
    if (arity > small_parts.size()) {
      big_parts.resize(arity);
      dst = big_parts.data();
    }
    for (uint32_t i = 0; i < arity; ++i) {
      dst[i] = StageTextView(ptrs[i], lit_flags[i] != 0U);
    }
    const StringSlice* out = arena->ConcatMany({dst, arity});
    if (!out) {
      const auto& status = arena->GetStatus();
      if (!MustAbortEvaluation(status) &&
          status.GetCode() != StatusCode::kCorrupt)
        return {nullptr, 1};
      return {nullptr, 2};
    }
    return {out, 0};
  } catch (const std::bad_alloc&) {
    arena->RecordFailure(StatusCode::kMemoryLimitExceeded);
    return {nullptr, 2};
  } catch (...) {
    return {nullptr, 2};
  }
}

// Bits 0..15 hold the BinaryOperation and bits 16..31 hold literal_mask
// (bits 0 and 1 distinguish frame-relative text from borrowed column slices).
// Packed into one u32 so TinylambCompareText takes only 3 register arguments.
// 0/1 are results, 2 requests ordered replay, and 3 is a SQL error that the
// enclosing expression may handle.
extern "C" TINYLAMB_JIT_HELPER_CC uint64_t TinylambCompareText(
    uint32_t op_and_mask, const void* lhs, const void* rhs) noexcept {
  const uint32_t operation = op_and_mask & 0xffffu;
  const uint32_t literal_mask = op_and_mask >> 16;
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

// E11: portable <16 x i8> (lowers to pmovmskb on AVX2/SSE2 and NEON masks on
// AArch64) zero-false-negative 2-byte pair prefilter for LIKE '%foo%'.
Val* EmitRare2ByteContainsPrefilter(IrUnit& u, SliceViewIr text, Val* b0,
                                    Val* b1, Val* off_diff, Val* min_len) {
  auto* fn = u.b.GetInsertBlock()->getParent();
  auto* scan_bb = u.BB(fn, "like2b.scan");
  auto* hit_bb = u.BB(fn, "like2b.hit");
  auto* miss_bb = u.BB(fn, "like2b.miss");
  auto* done_bb = u.BB(fn, "like2b.done");
  CBr(u, u.b.CreateICmpUGE(text.length, min_len), scan_bb, miss_bb);
  SetIP(u, scan_bb);
  Val* limit = u.Sub(text.length, off_diff);
  Val* vec_limit = u.Sel(u.b.CreateICmpUGE(limit, u.I64(16)),
                         u.Sub(limit, u.I64(15)), u.I64(0));
  auto* v16_ty = llvm::FixedVectorType::get(u.i8, 16);
  Val* vb0 = u.b.CreateVectorSplat(16, u.b.CreateTrunc(b0, u.i8));
  Val* vb1 = u.b.CreateVectorSplat(16, u.b.CreateTrunc(b1, u.i8));
  auto* vloop = u.BB(fn, "like2b.vec");
  auto* vbody = u.BB(fn, "like2b.vbody");
  auto* tpre = u.BB(fn, "like2b.tpre");
  auto* tloop = u.BB(fn, "like2b.tail");
  auto* tbody = u.BB(fn, "like2b.tbody");
  Br(u, vloop);
  SetIP(u, vloop);
  auto* vi = u.b.CreatePHI(u.i64, 2, "like2b.vi");
  vi->addIncoming(u.I64(0), scan_bb);
  CBr(u, u.Ult(vi, vec_limit), vbody, tpre);
  SetIP(u, vbody);
  Val* p0 = Gep(u, u.i8, text.data, vi);
  Val* p1 = Gep(u, u.i8, text.data, u.Add(vi, off_diff));
  auto* ld0 = u.b.CreateAlignedLoad(v16_ty, p0, llvm::Align(1));
  auto* ld1 = u.b.CreateAlignedLoad(v16_ty, p1, llvm::Align(1));
  Val* eq = u.And(u.b.CreateICmpEQ(ld0, vb0), u.b.CreateICmpEQ(ld1, vb1));
  Val* mask16 = u.b.CreateBitCast(eq, u.i16);
  vi->addIncoming(u.Add(vi, u.I64(16)), vbody);
  CBr(u, u.Ne(mask16, llvm::ConstantInt::get(u.i16, 0)), hit_bb, vloop);
  SetIP(u, tpre);
  Br(u, tloop);
  SetIP(u, tloop);
  auto* ti = u.b.CreatePHI(u.i64, 2, "like2b.ti");
  ti->addIncoming(vi, tpre);
  CBr(u, u.Ult(ti, limit), tbody, miss_bb);
  SetIP(u, tbody);
  Val* c0 = u.LoadAt(u.i8, text.data, ti);
  Val* c1 = u.LoadAt(u.i8, text.data, u.Add(ti, off_diff));
  Val* matched = u.And(u.Eq(c0, u.b.CreateTrunc(b0, u.i8)),
                       u.Eq(c1, u.b.CreateTrunc(b1, u.i8)));
  ti->addIncoming(u.Add(ti, u.I64(1)), tbody);
  CBr(u, matched, hit_bb, tloop);
  SetIP(u, hit_bb);
  Br(u, done_bb);
  SetIP(u, miss_bb);
  Br(u, done_bb);
  SetIP(u, done_bb);
  return u.Phi2(u.i64, u.I64(1), hit_bb, u.I64(0), miss_bb);
}

Val* EmitMemcmp(IrUnit& u, Val* lhs, Val* rhs, Val* len) {
  static_assert(sizeof(int) == 4);
  auto* size_type = u.b.getIntNTy(8 * sizeof(size_t));
  auto* callee = u.DeclareHelper(
      "TinylambMemcmp", u.i32, {u.ptr, u.ptr, size_type},
      llvm::MemoryEffects::argMemOnly(llvm::ModRefInfo::Ref), {0, 1}, {0, 1},
      /*no_sync_no_free=*/true, /*preserve_most=*/true);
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

// E5: unrolled fixed-length equality compare against a <= 16B constant.
Val* EmitFixedLenBytesEq(IrUnit& u, SliceViewIr var, std::string_view imm,
                         bool negate) {
  auto* fn = u.b.GetInsertBlock()->getParent();
  auto* eq_bb = u.BB(fn, "flcmp.eq");
  auto* miss_bb = u.BB(fn, "flcmp.miss");
  auto* done_bb = u.BB(fn, "flcmp.done");
  CBr(u, u.Eq(var.length, u.I64(imm.size())), eq_bb, miss_bb);
  SetIP(u, eq_bb);
  size_t off = 0;
  Val* ok = BTrue(u);
  while (off + 8 <= imm.size()) {
    uint64_t expected = 0;
    std::memcpy(&expected, imm.data() + off, 8);
    Val* got = u.Load(u.i64, Gep(u, u.i8, var.data, u.I64(off)), 1);
    ok = u.And(ok, u.Eq(got, u.I64(expected)));
    off += 8;
  }
  if (off + 4 <= imm.size()) {
    uint32_t expected = 0;
    std::memcpy(&expected, imm.data() + off, 4);
    Val* got = u.Load(u.i32, Gep(u, u.i8, var.data, u.I64(off)), 1);
    ok = u.And(ok, u.Eq(got, u.I32(expected)));
    off += 4;
  }
  if (off + 2 <= imm.size()) {
    uint16_t expected = 0;
    std::memcpy(&expected, imm.data() + off, 2);
    Val* got = u.Load(u.i16, Gep(u, u.i8, var.data, u.I64(off)), 1);
    ok = u.And(ok, u.Eq(got, llvm::ConstantInt::get(u.i16, expected)));
    off += 2;
  }
  if (off < imm.size()) {
    const auto expected = static_cast<uint8_t>(imm[off]);
    Val* got = u.LoadAt(u.i8, var.data, u.I64(off));
    ok = u.And(ok, u.Eq(got, I8(u, expected)));
  }
  Val* hit_val = u.Z64(ok);
  Br(u, done_bb);
  SetIP(u, miss_bb);
  Br(u, done_bb);
  SetIP(u, done_bb);
  Val* same = u.Phi2(u.i64, hit_val, eq_bb, u.I64(0), miss_bb);
  return negate ? u.Xor(same, u.I64(1)) : same;
}

// E15: exact overflow-free, poison-free unsigned-subtract range predicate for
// all four open/closed bound combinations on scalar `i64` or vector `<W x i64>`
// (no `nsw`/`nuw`; `lo`/`hi` are non-NULL literal leaves).
Val* EmitInRangeCmp(IrUnit& u, Val* x, Val* lo, Val* hi, uint8_t flags,
                    Val* one) {
  const bool lo_inc = (flags & LambScalar::kInRangeLoInclusive) != 0;
  const bool hi_inc = (flags & LambScalar::kInRangeHiInclusive) != 0;
  Val* span = u.b.CreateSub(hi, lo);
  if (lo_inc && hi_inc) {
    return u.b.CreateAnd(u.b.CreateICmpSLE(lo, hi),
                         u.b.CreateICmpULE(u.b.CreateSub(x, lo), span));
  }
  Val* ordered = u.b.CreateICmpSLT(lo, hi);
  if (lo_inc) {
    return u.b.CreateAnd(ordered,
                         u.b.CreateICmpULT(u.b.CreateSub(x, lo), span));
  }
  if (hi_inc) {
    return u.b.CreateAnd(ordered,
                         u.b.CreateICmpULT(u.b.CreateSub(hi, x), span));
  }
  return u.b.CreateAnd(
      ordered, u.b.CreateICmpULT(u.b.CreateSub(x, u.b.CreateAdd(lo, one)),
                                 u.b.CreateSub(span, one)));
}

// M9: target-specialized SIMD lane compaction into `dst_base[cursor..)`.
// Callers guarantee `cursor + width <= cap` (all dense SIMD chunks process
// multiples of 64 rows where `cursor <= lane_base` and `lane_base + width <=
// full_end <= count`), so width-wide trailing overwrites stay strictly within
// the destination buffer. Dispatches to AVX-512 `vpcompress{d,q}` + unaligned
// store, AVX2 `vpermilvar.ps` (i32x4) / `vpermd` (i32x8, i64x4) LUT, portable
// 2-lane branchless select+store (NEON / SSE2 `W=2`), or `cttz` fallback.
void EmitCompressStore(IrUnit& u, LFn* fn, Val* vec, Val* dst_base, Val* cursor,
                       Val* mask, unsigned width, bool is_64,
                       string_view target_features) {
  const unsigned elem_bytes = is_64 ? 8U : 4U;
  Ty* elem_ty = is_64 ? u.i64 : u.i32;
  Val* dst_ptr = u.b.CreateInBoundsGEP(elem_ty, dst_base, cursor);
#if defined(__x86_64__) || defined(_M_X64)
  const auto has_feat = [&](string_view f) {
    return target_features.find(f) != string_view::npos;
  };
  const bool has_avx512f = has_feat("+avx512f");
  const bool has_avx512vl = has_feat("+avx512vl");
  if (has_avx512f && ((is_64 && width == 8U) || has_avx512vl) &&
      ((!is_64 && width >= 4U) || (is_64 && width >= 2U))) {
    // Register-dest `vpcompress{d,q} reg{k1}{z}, reg` + unaligned vector store
    // avoids memory-dest `vpcompress` microcode stalls on Ice Lake-class CPUs.
    Val* comp = u.b.CreateCall(
        u.Intrinsic(llvm::Intrinsic::x86_avx512_mask_compress,
                    {vec->getType()}),
        {vec, llvm::Constant::getNullValue(vec->getType()), mask});
    auto* st = u.b.CreateStore(comp, dst_ptr);
    st->setAlignment(llvm::Align(elem_bytes));
    return;
  }
#else
  (void)target_features;
#endif
  if (width == 2U) {
    Val* m0 = u.b.CreateExtractElement(mask, u.I32(0));
    Val* e0 = u.b.CreateExtractElement(vec, u.I32(0));
    Val* e1 = u.b.CreateExtractElement(vec, u.I32(1));
    auto* st0 = u.b.CreateStore(u.b.CreateSelect(m0, e0, e1), dst_ptr);
    st0->setAlignment(llvm::Align(elem_bytes));
    auto* st1 = u.b.CreateStore(
        e1, u.b.CreateInBoundsGEP(elem_ty, dst_base,
                                  u.b.CreateAdd(cursor, u.I64(1))));
    st1->setAlignment(llvm::Align(elem_bytes));
    return;
  }
  Ty* mask_int_ty = u.b.getIntNTy(width);
  Val* mask64 = u.b.CreateZExt(u.b.CreateBitCast(mask, mask_int_ty), u.i64);
#if defined(__x86_64__) || defined(_M_X64)
  auto get_lut_gv = [&](string_view name, llvm::Constant* init) {
    if (auto* existing = fn->getParent()->getGlobalVariable(name, true)) {
      return existing;
    }
    auto* gv = new llvm::GlobalVariable(
        *fn->getParent(), init->getType(), /*isConstant=*/true,
        llvm::GlobalValue::PrivateLinkage, init, name);
    gv->setAlignment(llvm::Align(16));
    gv->setUnnamedAddr(llvm::GlobalValue::UnnamedAddr::Global);
    return gv;
  };
  if (has_feat("+avx2") &&
      ((!is_64 && (width == 4U || width == 8U)) || (is_64 && width == 4U))) {
    if (!is_64 && width == 4U) {
      array<uint32_t, 16 * 4> lut{};
      for (unsigned m = 0; m < 16; ++m) {
        unsigned p = 0;
        for (unsigned j = 0; j < 4; ++j) {
          if (m & (1U << j)) lut[m * 4 + p++] = j;
        }
      }
      auto* gv = get_lut_gv("lamb.m9.i32.lut4",
                            llvm::ConstantDataArray::get(*u.ctx, lut));
      Ty* v4i32 = llvm::FixedVectorType::get(u.i32, 4);
      Ty* v4f32 = llvm::FixedVectorType::get(u.b.getFloatTy(), 4);
      auto* idx32 = u.b.CreateLoad(
          v4i32, u.b.CreateInBoundsGEP(u.i32, gv, u.Shl(mask64, u.I64(2))));
      idx32->setAlignment(llvm::Align(16));
      Val* perm = u.b.CreateCall(
          u.Intrinsic(llvm::Intrinsic::x86_avx_vpermilvar_ps, {}),
          {u.b.CreateBitCast(vec, v4f32), idx32});
      auto* st = u.b.CreateStore(u.b.CreateBitCast(perm, v4i32), dst_ptr);
      st->setAlignment(llvm::Align(4));
      return;
    }
    Ty* v8i32 = llvm::FixedVectorType::get(u.i32, 8);
    if (!is_64) {
      array<uint8_t, 256 * 8> lut{};
      for (unsigned m = 0; m < 256; ++m) {
        unsigned p = 0;
        for (unsigned j = 0; j < 8; ++j) {
          if (m & (1U << j)) lut[m * 8 + p++] = static_cast<uint8_t>(j);
        }
      }
      auto* gv = get_lut_gv("lamb.m9.i32.lut8",
                            llvm::ConstantDataArray::get(*u.ctx, lut));
      Ty* v8i8 = llvm::FixedVectorType::get(u.i8, 8);
      auto* idx8 = u.b.CreateLoad(
          v8i8, u.b.CreateInBoundsGEP(u.i8, gv, u.Shl(mask64, u.I64(3))));
      idx8->setAlignment(llvm::Align(8));
      Val* perm =
          u.b.CreateCall(u.Intrinsic(llvm::Intrinsic::x86_avx2_permd, {}),
                         {vec, u.b.CreateZExt(idx8, v8i32)});
      auto* st = u.b.CreateStore(perm, dst_ptr);
      st->setAlignment(llvm::Align(4));
    } else {
      array<uint32_t, 16 * 8> lut{};
      for (unsigned m = 0; m < 16; ++m) {
        unsigned p = 0;
        for (unsigned j = 0; j < 4; ++j) {
          if (m & (1U << j)) {
            lut[m * 8 + p * 2] = j * 2;
            lut[m * 8 + p * 2 + 1] = j * 2 + 1;
            ++p;
          }
        }
      }
      auto* gv = get_lut_gv("lamb.m9.i64.lut4",
                            llvm::ConstantDataArray::get(*u.ctx, lut));
      auto* idx32 = u.b.CreateLoad(
          v8i32, u.b.CreateInBoundsGEP(u.i32, gv, u.Shl(mask64, u.I64(3))));
      idx32->setAlignment(llvm::Align(16));
      Val* as32 = u.b.CreateBitCast(vec, v8i32);
      Val* perm = u.b.CreateCall(
          u.Intrinsic(llvm::Intrinsic::x86_avx2_permd, {}), {as32, idx32});
      auto* st = u.b.CreateStore(perm, dst_ptr);
      st->setAlignment(llvm::Align(8));
    }
    return;
  }
#endif
  BB* pre = u.b.GetInsertBlock();
  BB* hdr = u.BB(fn, "m9.h");
  BB* body = u.BB(fn, "m9.b");
  BB* done = u.BB(fn, "m9.d");
  Br(u, hdr);
  SetIP(u, hdr);
  auto* m_phi = u.b.CreatePHI(u.i64, 2, "m9.m");
  auto* c_phi = u.b.CreatePHI(u.i64, 2, "m9.c");
  m_phi->addIncoming(mask64, pre);
  c_phi->addIncoming(cursor, pre);
  CBr(u, u.Ne(m_phi, u.I64(0)), body, done);
  SetIP(u, body);
  Val* bit =
      u.b.CreateCall(u.Intrinsic(Intr::cttz, {u.i64}), {m_phi, u.b.getTrue()});
  Val* ev = u.b.CreateExtractElement(vec, u.b.CreateTrunc(bit, u.i32));
  auto* st =
      u.b.CreateStore(ev, u.b.CreateInBoundsGEP(elem_ty, dst_base, c_phi));
  st->setAlignment(llvm::Align(elem_bytes));
  m_phi->addIncoming(u.And(m_phi, u.Sub(m_phi, u.I64(1))), body);
  c_phi->addIncoming(u.b.CreateAdd(c_phi, u.I64(1), "", true, false), body);
  Br(u, hdr);
  SetIP(u, done);
}

// E7a: constant <= 16-slot LUT for pure simple CASE on INT64 key. Uses
// SSSE3/AVX2 pshufb or NEON tbl1 for byte values (portable fallback otherwise),
// keeping ELSE/NULL slots separate and returning ELSE when key is NULL.
SsaLane EmitCaseLut(IrUnit& u, const LambScalar::CaseLutView& h,
                    const SsaLane& key) {
  auto* fn = u.b.GetInsertBlock()->getParent();
  Val* rel = u.Sub(key.bits, u.I64(U64(h.base)));
  Val* in_rng = u.And(u.Not(key.is_null),
                      u.Ult(rel, u.I64(static_cast<uint64_t>(h.span))));
  Val* idx = u.Sel(in_rng, rel, u.I64(0));
  Val* lut_val = nullptr;
  if (h.all_byte_values) {
    array<uint8_t, 16> bytes{};
    for (uint8_t s = 0; s < 16; ++s) {
      bytes[s] = static_cast<uint8_t>(h.values[s] & 0xFF);
    }
    const auto feats = jit_detail::TryGetHostTargetFeaturesLE();
    Val* picked =
        u.TryEmitSimdByteLut16(bytes, idx, feats ? *feats : std::string_view{});
    if (!picked) {
      auto* init = llvm::ConstantDataArray::get(*u.ctx, bytes);
      auto* gv = new llvm::GlobalVariable(
          *fn->getParent(), init->getType(), /*isConstant=*/true,
          llvm::GlobalValue::PrivateLinkage, init, "lamb.case.lut8");
      gv->setAlignment(llvm::Align(16));
      gv->setUnnamedAddr(llvm::GlobalValue::UnnamedAddr::Global);
      picked = u.LoadAt(u.i8, gv, idx);
    }
    lut_val = u.Z64(picked);
  } else {
    array<uint64_t, 17> table{};
    for (uint8_t s = 0; s < 16; ++s) table[s] = U64(h.values[s]);
    table[16] = U64(h.else_val);
    auto* init = llvm::ConstantDataArray::get(*u.ctx, table);
    auto* gv = new llvm::GlobalVariable(
        *fn->getParent(), init->getType(), /*isConstant=*/true,
        llvm::GlobalValue::PrivateLinkage, init, "lamb.case.lut64");
    gv->setAlignment(llvm::Align(alignof(int64_t)));
    gv->setUnnamedAddr(llvm::GlobalValue::UnnamedAddr::Global);
    Val* safe_idx = u.Sel(in_rng, rel, u.I64(16));
    lut_val = u.LoadAt(u.i64, gv, safe_idx);
  }
  Val* final_bits = u.Sel(in_rng, lut_val, u.I64(U64(h.else_val)));
  Val* slot_null =
      u.Ne(u.And(u.LShr(u.I64(h.null_mask), idx), u.I64(1)), u.I64(0));
  Val* final_null = u.Sel(in_rng, slot_null, u.b.getInt1(h.else_is_null));
  return {final_bits, final_null, false};
}

// Exact signed high 64 bits of `a * b` on `<W x i64>` via four unsigned
// 32x32->64 products plus Hacker's Delight §8-2 signed correction. Avoids
// `<W x i128>` multiplies, which LLVM scalarizes on x86-64 into per-lane
// `vpextrq`/`mulxq`/`imulq`/`vmovq` sequences with heavy GPR spilling and
// backend compile bloat (lowers to `vpmuludq` on AVX2/AVX-512, `umull` on
// NEON).
Val* EmitSignedMulHi64Vec(IrUnit& u, Val* a, Val* b, unsigned width) {
  auto splat = [&](uint64_t c) {
    return u.b.CreateVectorSplat(width, u.I64(c));
  };
  Val* lo_mask = splat(0xFFFFFFFFULL);
  Val* s32 = splat(32);
  Val* s63 = splat(63);
  Val* a_lo = u.b.CreateAnd(a, lo_mask);
  Val* a_hi = u.b.CreateLShr(a, s32);
  Val* b_lo = u.b.CreateAnd(b, lo_mask);
  Val* b_hi = u.b.CreateLShr(b, s32);
  Val* p00 = u.b.CreateMul(a_lo, b_lo);
  Val* p01 = u.b.CreateMul(a_lo, b_hi);
  Val* p10 = u.b.CreateMul(a_hi, b_lo);
  Val* p11 = u.b.CreateMul(a_hi, b_hi);
  Val* mid = u.b.CreateAdd(
      u.b.CreateAdd(u.b.CreateLShr(p00, s32), u.b.CreateAnd(p01, lo_mask)),
      u.b.CreateAnd(p10, lo_mask));
  Val* uhi = u.b.CreateAdd(
      u.b.CreateAdd(p11, u.b.CreateLShr(p01, s32)),
      u.b.CreateAdd(u.b.CreateLShr(p10, s32), u.b.CreateLShr(mid, s32)));
  Val* a_neg = u.b.CreateAnd(u.b.CreateAShr(a, s63), b);
  Val* b_neg = u.b.CreateAnd(u.b.CreateAShr(b, s63), a);
  return u.b.CreateSub(u.b.CreateSub(uhi, a_neg), b_neg);
}

// Direct unsigned lexicographic comparison of two 16B zero-padded StringSlice
// descriptors (8B-aligned, active non-NULL lanes only). When `*_ext_base` is
// non-null (a `kSliceHeader8` frame-resident descriptor), offset 8 holds an
// `i64` copy-relocatable body word offset into `*_ext_base` for `len > 12`
// instead of a raw `ptr`, avoiding mixed `i64`/`ptr` allocas and SROA
// `inttoptr` casts.
Val* EmitStringSliceComparison(IrUnit& u, BO op, Val* lhs_slot, Val* rhs_slot,
                               Val* lhs_ext_base = nullptr,
                               Val* rhs_ext_base = nullptr) {
  static_assert(sizeof(StringSlice) == 16 && alignof(StringSlice) == 8 &&
                offsetof(StringSlice, length) == 0 &&
                offsetof(StringSlice, prefix) == 4 &&
                offsetof(StringSlice, tail) == 8 &&
                StringSlice::kInlineLimit == 12);
  static_assert(std::endian::native == std::endian::little ||
                std::endian::native == std::endian::big);
  auto load_ext_ptr = [&](Val* tail, Val* ext_base) -> Val* {
    if (ext_base != nullptr) {
      Val* body_off = u.Load(u.i64, tail);
      return Gep(u, u.i64, ext_base, u.Add(body_off, u.I64(1)));
    }
    return u.Load(u.ptr, tail);
  };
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
                Val* lp =
                    Gep(u, u.i8, load_ext_ptr(l_tail, lhs_ext_base), u.I64(4));
                Val* rp =
                    Gep(u, u.i8, load_ext_ptr(r_tail, rhs_ext_base), u.I64(4));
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
                              Gep(u, u.i8, load_ext_ptr(l_tail, lhs_ext_base),
                                  u.I64(4)));
                    Val* r_rest =
                        u.Sel(r_inl, r_tail,
                              Gep(u, u.i8, load_ext_ptr(r_tail, rhs_ext_base),
                                  u.I64(4)));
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
                          Invoke&& invoke,
                          Numeric128* out_slot = nullptr) noexcept {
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
      if (out_slot != nullptr) {
        *out_slot = value.AsNumeric();
        return {0, 0};
      }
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

extern "C" TINYLAMB_JIT_HELPER_CC JitWordResult
TinylambCastScalarText(const void* data, uint32_t literal, uint32_t target,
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
// Zero-allocation leaf read for boxed Value[] kNumeric columns: returns a
// direct pointer to the cell's inline ValueStorage ({hi@0, lo@8, scale@16},
// alive for the entire RunStage call), or nullptr after recording kCorrupt.
extern "C" TINYLAMB_JIT_HELPER_CC const void* TinylambReadNumericLeaf(
    LambStageArena* arena, const void* base, uint64_t index) noexcept {
  static_assert(offsetof(Value::ValueStorage, numeric_bits) == 0);
  static_assert(offsetof(Value::ValueStorage::NumericBits, hi) == 0);
  static_assert(offsetof(Value::ValueStorage::NumericBits, lo) == 8);
  static_assert(offsetof(Value::ValueStorage, numeric_scale) == 16);
  const auto& cell = static_cast<const Value*>(base)[index];
  if (!cell.IsNumeric()) {
    if (arena) arena->RecordFailure(StatusCode::kCorrupt);
    return nullptr;
  }
  return &cell.value;
}

// Cold register-arg fallback for Numeric128 -> double when |unscaled| > 2^53
// or scale > 22.
extern "C" TINYLAMB_JIT_HELPER_CC double TinylambNumericToDouble(
    int64_t hi, uint64_t lo, uint64_t scale) noexcept {
  if (scale > Numeric128::kMaxScale) return 0.0;
  return Numeric128::FromRaw(hi, lo, static_cast<uint8_t>(scale)).ToDouble();
}

// Cold register-arg tie-breaker for exact Numeric128 vs double comparison
// when round_to_double(num) == d.
extern "C" TINYLAMB_JIT_HELPER_CC int64_t TinylambNumericCmpDouble(
    int64_t hi, uint64_t lo, uint64_t scale, double d) noexcept {
  if (scale > Numeric128::kMaxScale) return 0;
  return Numeric128::FromRaw(hi, lo, static_cast<uint8_t>(scale))
      .CompareWithDouble(d);
}

// Stores a register-resident Numeric128 triple {hi, lo, scale} into the batch
// arena when it escapes as a stage output (or records kCorrupt if `scale >
// 38`).
extern "C" TINYLAMB_JIT_HELPER_CC const Numeric128* TinylambStoreNumericParts(
    LambStageArena* arena, int64_t hi, uint64_t lo, uint64_t scale) noexcept {
  if (scale > Numeric128::kMaxScale) {
    if (arena) arena->RecordFailure(StatusCode::kCorrupt);
    return nullptr;
  }
  return arena->StoreNumeric(
      Numeric128::FromRaw(hi, lo, static_cast<uint8_t>(scale)));
}

// E10: exact prologue reduction of `Dec64(col_scale) <op> Numeric128(lit)` to
// a single signed int64_t threshold or constant boolean for <W x i64> SIMD.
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
                                                 BO op) noexcept {
  if (lit_scale > Numeric128::kMaxScale || col_scale > Numeric128::kMaxScale) {
    return {0, kDec64CmpInvalid};
  }
  const __int128 l_int =
      (static_cast<__int128>(hi) << 64) | static_cast<__uint128_t>(lo);
  constexpr __int128 kI64Min128 = std::numeric_limits<int64_t>::min();
  constexpr __int128 kI64Max128 = std::numeric_limits<int64_t>::max();
  auto pow10_u128 = [](uint64_t exp) noexcept {
    __uint128_t v = 1;
    for (uint64_t k = 0; k < exp; ++k) v *= 10;
    return v;
  };
  bool exact = true;
  int dir = 0;
  int64_t q = 0;
  if (lit_scale <= col_scale) {
    const uint64_t diff = col_scale - lit_scale;
    if (l_int == 0) {
      q = 0;
    } else if (diff > 18) {
      dir = l_int > 0 ? 1 : -1;
    } else if (l_int > kI64Max128) {
      dir = 1;
    } else if (l_int < kI64Min128) {
      dir = -1;
    } else {
      const __int128 t = l_int * static_cast<__int128>(pow10_u128(diff));
      if (t > kI64Max128) {
        dir = 1;
      } else if (t < kI64Min128) {
        dir = -1;
      } else {
        q = static_cast<int64_t>(t);
      }
    }
  } else {
    const uint64_t diff = lit_scale - col_scale;
    const auto p = static_cast<__int128>(pow10_u128(diff));
    __int128 q128 = l_int / p;
    __int128 r128 = l_int % p;
    if (r128 < 0) {
      q128 -= 1;
      r128 += p;
    }
    exact = (r128 == 0);
    if (q128 > kI64Max128) {
      dir = 1;
    } else if (q128 < kI64Min128) {
      dir = -1;
    } else {
      q = static_cast<int64_t>(q128);
    }
  }
  const BO cmp_op = LambScalar::IsDistinct(op) ? BO::kEquals : op;
  if (cmp_op == BO::kEquals) {
    return (dir == 0 && exact) ? JitWordResult{U64(q), kDec64CmpEq}
                               : JitWordResult{0, kDec64CmpAlwaysFalse};
  }
  if (cmp_op == BO::kNotEquals) {
    return (dir == 0 && exact) ? JitWordResult{U64(q), kDec64CmpNe}
                               : JitWordResult{0, kDec64CmpAlwaysTrue};
  }
  const bool want_gt =
      cmp_op == BO::kGreaterThan || cmp_op == BO::kGreaterThanEquals;
  const bool strict_le =
      cmp_op == BO::kLessThan || cmp_op == BO::kGreaterThanEquals;
  uint64_t mode = kDec64CmpAlwaysFalse;
  int64_t bound = 0;
  if (dir > 0) {
    mode = kDec64CmpAlwaysTrue;
  } else if (dir < 0) {
    mode = kDec64CmpAlwaysFalse;
  } else if (!exact) {
    mode = kDec64CmpLe;
    bound = q;
  } else if (!strict_le) {
    mode = kDec64CmpLe;
    bound = q;
  } else if (q == std::numeric_limits<int64_t>::min()) {
    mode = kDec64CmpAlwaysFalse;
  } else {
    mode = kDec64CmpLe;
    bound = q - 1;
  }
  if (want_gt) {
    if (mode == kDec64CmpAlwaysTrue) {
      mode = kDec64CmpAlwaysFalse;
    } else if (mode == kDec64CmpAlwaysFalse) {
      mode = kDec64CmpAlwaysTrue;
    } else {
      mode = kDec64CmpGt;
    }
  }
  return {U64(bound), mode};
}

extern "C" TINYLAMB_JIT_HELPER_CC JitWordResult
TinylambPrepareDec64Cmp(const int64_t* literals, uint64_t slot,
                        uint64_t col_scale, uint32_t op) noexcept {
  const int64_t off = literals[slot];
  if (off < 0) return {0, kDec64CmpInvalid};
  const int64_t* body = literals + off;
  return PrepareDec64CmpExact(body[0], std::bit_cast<uint64_t>(body[1]),
                              std::bit_cast<uint64_t>(body[2]), col_scale,
                              static_cast<BO>(op));
}

extern "C" TINYLAMB_JIT_HELPER_CC JitWordResult
TinylambPrepareDec64CmpParts(int64_t hi, uint64_t lo, uint64_t lit_scale,
                             uint64_t col_scale, uint32_t op) noexcept {
  return PrepareDec64CmpExact(hi, lo, lit_scale, col_scale,
                              static_cast<BO>(op));
}

JitWordResult TinylambNumericOpImpl(uint32_t tags, uint32_t signature,
                                    uint64_t lhs, uint64_t rhs,
                                    uint64_t lhs_null, uint64_t rhs_null,
                                    LambStageArena* arena,
                                    Numeric128* out_slot) noexcept {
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
  return FixedResult(
      result, arena,
      [&] {
        const auto a = read(first, lhs, lhs_null);
        return EvaluateLambNumeric(inst, a, read(second, rhs, rhs_null));
      },
      out_slot);
}

// The compiled module can outlive its source program. Carry the operation
// tags as constants, not a pointer into that program's instruction vector.
extern "C" TINYLAMB_JIT_HELPER_CC JitWordResult TinylambNumericOp(
    uint32_t tags, uint32_t signature, uint64_t lhs, uint64_t rhs,
    uint64_t lhs_null, uint64_t rhs_null, LambStageArena* arena) noexcept {
  return TinylambNumericOpImpl(tags, signature, lhs, rhs, lhs_null, rhs_null,
                               arena, nullptr);
}

JitWordResult TinylambNumericOpRegsImpl(uint64_t meta, int64_t l_hi,
                                        uint64_t l_lo, int64_t r_hi,
                                        uint64_t r_lo, LambStageArena* arena,
                                        bool want_ptr_result) noexcept {
  const auto raw_tags = static_cast<uint32_t>(meta);
  const uint32_t tags = raw_tags & 0xffffu;
  const uint64_t l_scale = (raw_tags >> 16) & 0x3fu;
  const uint64_t lhs_null = (raw_tags >> 24) & 1u;
  const uint64_t rhs_null = (raw_tags >> 25) & 1u;
  const uint64_t r_scale = (raw_tags >> 26) & 0x3fu;
  const auto signature = static_cast<uint32_t>(meta >> 32);
  const auto first = static_cast<ValueType>(signature & 255);
  const auto second = static_cast<ValueType>((signature >> 8) & 255);
  const auto result = static_cast<ValueType>((signature >> 16) & 255);
  if ((result == ValueType::kNumeric) != want_ptr_result) {
    if (arena) arena->RecordFailure(StatusCode::kCorrupt);
    return {0, 2};
  }
  if ((first == ValueType::kNumeric && !lhs_null &&
       l_scale > Numeric128::kMaxScale) ||
      (second == ValueType::kNumeric && !rhs_null &&
       r_scale > Numeric128::kMaxScale)) {
    if (arena) arena->RecordFailure(StatusCode::kCorrupt);
    return {0, 2};
  }
  Numeric128 l_num{};
  Numeric128 r_num{};
  uint64_t lhs_word = l_lo;
  uint64_t rhs_word = r_lo;
  if (!lhs_null && first == ValueType::kNumeric) {
    l_num = Numeric128::FromRaw(l_hi, l_lo, static_cast<uint8_t>(l_scale));
    lhs_word = std::bit_cast<uint64_t>(&l_num);
  }
  if (!rhs_null && second == ValueType::kNumeric) {
    r_num = Numeric128::FromRaw(r_hi, r_lo, static_cast<uint8_t>(r_scale));
    rhs_word = std::bit_cast<uint64_t>(&r_num);
  }
  return TinylambNumericOpImpl(tags, signature, lhs_word, rhs_word, lhs_null,
                               rhs_null, arena, nullptr);
}

// Register-ABI sibling replacing TinylambNumericOpPtr (DI-12): passes both
// Numeric128 operands as {hi, lo} GPR pairs with scales packed in `meta`
// (bits 16..21 = l_scale, bits 26..31 = r_scale), eliminating 3x
// `alloca [24 x i8]` stack slots on hot numeric stages.
extern "C" TINYLAMB_JIT_HELPER_CC JitWordResult
TinylambNumericOpRegs(uint64_t meta, int64_t l_hi, uint64_t l_lo, int64_t r_hi,
                      uint64_t r_lo, LambStageArena* arena) noexcept {
  return TinylambNumericOpRegsImpl(meta, l_hi, l_lo, r_hi, r_lo, arena,
                                   /*want_ptr_result=*/false);
}

// Pointer-returning sibling for cold numeric-returning fallback ops (returns
// {ptr, code} in %rax:%rdx with zero `inttoptr` and zero stack out-params).
extern "C" TINYLAMB_JIT_HELPER_CC JitPtrResult TinylambNumericOpRegsArith(
    uint64_t meta, int64_t l_hi, uint64_t l_lo, int64_t r_hi, uint64_t r_lo,
    LambStageArena* arena) noexcept {
  if (arena == nullptr) return {nullptr, 2};
  const JitWordResult r = TinylambNumericOpRegsImpl(
      meta, l_hi, l_lo, r_hi, r_lo, arena, /*want_ptr_result=*/true);
  return {std::bit_cast<const void*>(r.bits), r.tag};
}

// Three argument words. `tag_and_sig` packs `tag` (low 32 bits: function id in
// 0..15, raw-literal flags in 16..18) and `signature` (high 32 bits) into one
// register so the call takes 5 GPRs. A NULL slice has a zero word. Absent
// arguments instead carry the kNull type in the signature.
extern "C" TINYLAMB_JIT_HELPER_CC JitWordResult
TinylambFixedBuiltin(uint64_t tag_and_sig, uint64_t lhs, uint64_t rhs,
                     uint64_t third, LambStageArena* arena) noexcept {
  const auto tag = static_cast<uint32_t>(tag_and_sig);
  const auto signature = static_cast<uint32_t>(tag_and_sig >> 32);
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
    if (LambScalar::SliceInput(first)) {
      const std::string_view in_sv = view(lhs, 0);
      if (id == ScalarFunctionId::kRegexpContains &&
          first == ValueType::kVarChar && second == ValueType::kVarChar &&
          result == ValueType::kInt64 && rhs != 0 && IsValidUtf8Text(in_sv)) {
        const std::string_view pat = view(rhs, 1);
        const std::string_view lit = ExtractRequiredRegexLiteral(pat);
        if (!lit.empty() && in_sv.find(lit) == std::string_view::npos) {
          return StatusOr<Value>(Value(false));
        }
      }
      return ExecuteSliceBuiltin(
          id, first == ValueType::kBytes, in_sv,
          rhs ? view(rhs, 1) : std::string_view{},
          last == ValueType::kInt64 ? std::bit_cast<int64_t>(third) : 1);
    }
    if (id == ScalarFunctionId::kDateTrunc && first == ValueType::kDate &&
        second == ValueType::kVarChar && last == ValueType::kNull && rhs != 0) {
      if (auto truncated = TryTruncDateByUnit(
              std::bit_cast<int64_t>(lhs), ParseDatePartUnit(view(rhs, 1)))) {
        return StatusOr<Value>(Value::DateFromDays(*truncated));
      }
    }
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

struct CivilPartsIr {
  Val* y{nullptr};
  Val* m{nullptr};
  Val* d{nullptr};
  Val* q{nullptr};
  Val* ord{nullptr};  // 0-based day-of-year (0..365).
};

// Neri-Schneider (2022) Euclidean Affine Functions civil_from_days over
// safe_days in [kDateMinDays - 3, kDateMaxDays + 3]. Works for scalar
// (vec_width == 0) and SIMD <W x i32>/<W x i64> with zero sdiv/udiv/srem/urem.
[[nodiscard]] CivilPartsIr EmitNeriSchneiderCivil(IrUnit& u, Val* safe_i64,
                                                  unsigned vec_width);
[[nodiscard]] Val* EmitWeekdayMulhi(IrUnit& u, Val* safe_i64,
                                    uint32_t epoch_offset, unsigned vec_width);
[[nodiscard]] Val* EmitDiv7Small(IrUnit& u, Val* v_i64, unsigned vec_width);
[[nodiscard]] Val* EmitTimePartMulhi(IrUnit& u, Val* safe_ns_i64,
                                     ScalarFunctionId part, unsigned vec_width);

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

extern "C" TINYLAMB_JIT_HELPER_CC uint64_t
TinylambExactAddWindow3(ExactF64Sum* dst, int32_t w0, int64_t l0, int64_t l1,
                        int64_t l2, uint32_t flags) noexcept {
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

// Accumulates IEEE-754 binary64 bit patterns into a 2- or 3-limb fixed-exponent
// window (K5b: w0 ∈ [1, 61], T <= 1024). When `split_oow` is true, `seen` and
// `nnz` track only `keep & (in_win | is_zero)` and `oow` returns ONLY the new
// out-of-window / special lanes for this step (for `miss_buf` append).
// Strictly AVX2/NEON-symmetric (unsigned lshr + negate, NO vpsravq), zero
// fast-math flags, zero shift poison.
K5bWindowState EmitK5bWindowStep(IrUnit& u, unsigned W, Val* bits, Val* keep,
                                 Val* w0_i64, const K5bWindowState& st,
                                 bool two_limb, bool split_oow) {
  auto c64 = [&](uint64_t v) -> Val* {
    return W > 1 ? u.b.CreateVectorSplat(W, u.I64(v)) : u.I64(v);
  };
  auto w0v = W > 1 ? u.b.CreateVectorSplat(W, w0_i64) : w0_i64;
  Val* exp = u.b.CreateAnd(u.b.CreateLShr(bits, c64(52)), c64(0x7FFULL));
  Val* base_exp = u.b.CreateAdd(u.b.CreateShl(w0v, c64(5)), c64(1));
  Val* rel = u.b.CreateSub(exp, base_exp);
  Val* in_win = u.b.CreateICmpULE(rel, c64(two_limb ? 31ULL : 63ULL));
  Val* is_zero =
      u.b.CreateICmpEQ(u.b.CreateAnd(bits, c64(0x7FFFFFFFFFFFFFFFULL)), c64(0));
  Val* off = u.b.CreateAnd(rel, c64(31));
  Val* inv_off = u.b.CreateSub(c64(32), off);
  Val* m = u.b.CreateOr(u.b.CreateAnd(bits, c64((uint64_t{1} << 52) - 1)),
                        c64(uint64_t{1} << 52));
  Val* u_low = u.b.CreateAnd(u.b.CreateShl(m, off), c64(0xFFFFFFFFULL));
  Val* u_high = u.b.CreateLShr(m, inv_off);
  Val* neg = u.b.CreateICmpSLT(bits, c64(0));
  Val* s_low = u.b.CreateSelect(neg, u.b.CreateNeg(u_low), u_low);
  Val* s_high = u.b.CreateSelect(neg, u.b.CreateNeg(u_high), u_high);
  // Use CreateLogicalAnd so poison in inactive/NULL `bits` lanes cannot leak
  // into `act`, `seen`, `nnz`, or `oow` (TileView allows uninitialized NULLs).
  Val* act = u.b.CreateLogicalAnd(keep, in_win);
  Val* new_l0 = nullptr;
  Val* new_l1 = nullptr;
  Val* new_l2 = st.l2;
  if (two_limb) {
    new_l0 = u.b.CreateAdd(st.l0, u.b.CreateSelect(act, s_low, c64(0)));
    new_l1 = u.b.CreateAdd(st.l1, u.b.CreateSelect(act, s_high, c64(0)));
  } else {
    Val* is_hi = u.b.CreateICmpNE(u.b.CreateAnd(rel, c64(32)), c64(0));
    Val* add0 = u.b.CreateSelect(
        u.b.CreateLogicalAnd(act, u.b.CreateNot(is_hi)), s_low, c64(0));
    Val* add1 =
        u.b.CreateSelect(act, u.b.CreateSelect(is_hi, s_low, s_high), c64(0));
    Val* add2 =
        u.b.CreateSelect(u.b.CreateLogicalAnd(act, is_hi), s_high, c64(0));
    new_l0 = u.b.CreateAdd(st.l0, add0);
    new_l1 = u.b.CreateAdd(st.l1, add1);
    new_l2 = u.b.CreateAdd(st.l2, add2);
  }
  Val* nnz_bit = u.b.CreateICmpNE(bits, c64(0x8000000000000000ULL));
  Val* step_oow = u.b.CreateLogicalAnd(
      keep, u.b.CreateAnd(u.b.CreateNot(is_zero), u.b.CreateNot(in_win)));
  Val* seen_mask =
      split_oow ? u.b.CreateLogicalAnd(keep, u.b.CreateOr(in_win, is_zero))
                : keep;
  return {
      new_l0,
      new_l1,
      new_l2,
      u.b.CreateOr(st.seen, seen_mask),
      u.b.CreateOr(st.nnz, u.b.CreateLogicalAnd(seen_mask, nnz_bit)),
      split_oow ? step_oow : u.b.CreateOr(st.oow, step_oow),
  };
}

K5bWindowState EmitK5bWindow3Step(IrUnit& u, unsigned W, Val* bits, Val* keep,
                                  Val* w0_i64, const K5bWindowState& st) {
  return EmitK5bWindowStep(u, W, bits, keep, w0_i64, st, /*two_limb=*/false,
                           /*split_oow=*/false);
}

// Emits tile-end flush for K5b window state: when `oow == 0 && seen != 0`,
// calls `TinylambExactAddWindow3(dst, w0, l0, l1, l2, flags)`; when
// `oow != 0`, invokes `emit_replay()` (calling `TinylambExactAddBits` without
// committing `l0..l2` so there is zero double-add). Branches to `oom_bb` on
// allocation failure (return 0).
template <typename ReplayFn>
void EmitK5bWindow3Commit(IrUnit& u, LFn* fn, Val* dst, Val* w0_i64,
                          const K5bWindowState& s, BB* oom_bb,
                          llvm::MemoryEffects exact_mem, ReplayFn&& emit_replay,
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
  auto* callee = u.DeclareHelper("TinylambExactAddWindow3", u.i64,
                                 {u.ptr, u.i32, u.i64, u.i64, u.i64, u.i32},
                                 exact_mem, {}, {0}, false, true);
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
    unsigned simd_width, bool use_opt_facts, const StageInputGuards* guards,
    LambScalar::Columns frame_columns, StageVariant variant,
    LFn* precreated_outer, bool wp_all_unchecked,
    const StageOptResult* precomputed_filter_opt,
    span<const StageOptResult> precomputed_proj_opts,
    span<const StageAggBinding> reduce_aggs, bool reduce_two_limb) {
  const bool packed = !layouts.empty();
  const bool is_reduce = !reduce_aggs.empty();
  const bool is_reduce_sel = variant == StageVariant::kReduceSel;
  const bool is_single_hot = variant == StageVariant::kSingleHot;
  const bool is_single_warm = variant == StageVariant::kSingleWarm;
  const bool is_single_gen = variant == StageVariant::kSingleGen;
  const bool is_packed_edge = variant == StageVariant::kPackedEdge;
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
  if (is_reduce) {
    outer_nc = {0};
  } else if (packed) {
    outer_nc = {0, 3};
    if (!has_slice_literal(filter)) outer_nc.push_back(1);
  } else {
    outer_nc = {0, 1, 3, 5, 6};
    if (!has_slice_literal(filter)) outer_nc.push_back(4);
  }
  LFn* outer = precreated_outer;
  if (outer == nullptr) {
    if (is_reduce) {
      const char* rsym = reduce_two_limb ? "tinylamb_reduce_stage_2l"
                                         : "tinylamb_reduce_stage";
      outer = u.CreateFn(u.i64, {u.ptr, u.i64, u.i64}, rsym,
                         LFn::ExternalLinkage, {0}, {0}, {}, outer_nc);
    } else if (packed) {
      outer = u.CreateFn(u.i64, {u.ptr, u.ptr, u.i64, u.ptr},
                         "tinylamb_scalar_stage", LFn::ExternalLinkage, {3},
                         {0, 1}, {3}, outer_nc);
    } else {
      const char* stage_sym = is_single_warm
                                  ? "tinylamb_scalar_stage_warm"
                                  : (is_single_gen ? "tinylamb_scalar_stage_gen"
                                                   : "tinylamb_scalar_stage");
      outer = u.CreateFn(
          u.i64, {u.ptr, u.ptr, u.i64, u.ptr, u.ptr, u.ptr, u.ptr}, stage_sym,
          LFn::ExternalLinkage, {5, 6}, {0, 1, 3, 4}, {5}, outer_nc);
    }
    outer->addFnAttr(llvm::Attribute::NoUnwind);
    outer->addFnAttr(llvm::Attribute::WillReturn);
  }
  u.Entry(outer);
  auto has_call = [](const LambScalar* program) {
    if (!program) return false;
    for (size_t i = 0; i < program->code.size(); ++i) {
      const auto& inst = program->code[i];
      if ((inst.kind == LambScalar::Kind::kCallBuiltin &&
           !program->IsInlineBuiltin(static_cast<uint32_t>(i))) ||
          inst.kind == LambScalar::Kind::kInSet ||
          inst.type == ValueType::kNumeric ||
          LambScalar::SliceInput(inst.type)) {
        return true;
      }
    }
    return false;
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
      llvm::ModRefInfo::ModRef, llvm::ModRefInfo::Ref, llvm::ModRefInfo::ModRef,
      llvm::ModRefInfo::ModRef);
  const auto numeric_ptr_mem = jit_detail::HelperMemoryEffects(
      llvm::ModRefInfo::ModRef, llvm::ModRefInfo::Ref,
      llvm::ModRefInfo::ModRef);
  // LambStageArena bump-allocates and writes into fresh slab bytes reachable
  // through `arena` (non-argument heap memory), so allocating helpers MUST
  // declare Other=ModRef (never Ref/NoModRef). Omit `noalias` on returned
  // pointers so BasicAA never moves a lane's load across TinylambFinishLane's
  // Other=ModRef barrier; omit NoSync/NoFree because slab growth/release
  // touches ProcessMemoryBudget atomics and heap. Output alias disjointness
  // is preserved via explicit `!noalias` tags against `all_out_md`.
  const auto arena_alloc_mem = jit_detail::HelperMemoryEffects(
      llvm::ModRefInfo::ModRef, llvm::ModRefInfo::ModRef,
      llvm::ModRefInfo::ModRef);
  const auto arena_alloc_errno_mem = jit_detail::HelperMemoryEffects(
      llvm::ModRefInfo::ModRef, llvm::ModRefInfo::ModRef,
      llvm::ModRefInfo::ModRef, llvm::ModRefInfo::ModRef);
  const auto arena_finish_mem = jit_detail::HelperMemoryEffects(
      llvm::ModRefInfo::ModRef, llvm::ModRefInfo::ModRef,
      llvm::ModRefInfo::ModRef);
  auto literal_like = [](const LambScalar& program,
                         const LambScalar::Inst& inst) {
    return inst.kind == LambScalar::Kind::kBinary &&
           LambScalar::IsLike(inst.op) &&
           program.code[inst.rhs].kind == LambScalar::Kind::kFrameSlot;
  };
  struct DerivedBinding {
    Val* w0{};  // kLikeDesc: len; kInSetDesc: set ptr; kSliceHeader8: slot ptr
    Val* w1{};  // kLikeDesc / kInSetDesc: deferred err_tag;
                // kDivMagicI64: flags; kSliceHeader8: literals base ptr
    Val* in_view{};  // kInSetDesc: precomputed CompiledInPhysicalView*
    uint64_t
        lazy_off{};  // kInSetDesc: deferred literals word offset when w0==0
    // Unpacked prologue invariants for kDivMagicI64 (E4).
    Val *shift{}, *is_zero{}, *is_err_replay{}, *is_add{}, *is_sub{},
        *is_pos1{}, *is_neg1{}, *is_pow2{};
  };
  using DerivedMap = std::unordered_map<uint64_t, DerivedBinding>;
  struct InputBinding {
    Val* data{};
    Val* bitmap{};
    Val* inputs_base{};
    uint32_t col_idx{};
    bool is_slice{};
    LambScalar::DecimalInput decimal{};
  };
  size_t total_in_sets = 0;
  size_t total_likes = 0;
  size_t total_str_cmps = 0;
  size_t total_in_cols = 0;
  auto count_stage_shape = [&](const LambScalar* p) {
    if (!p) return;
    using DK = LambScalar::DerivedKind;
    std::unordered_set<uint32_t> seen_cols;
    for (const auto& inst : p->code) {
      if (inst.kind == LambScalar::Kind::kInput) {
        seen_cols.insert(inst.lhs);
      } else if (inst.kind == LambScalar::Kind::kDerivedFrame) {
        if (inst.GetDerivedKind() == DK::kInSetDesc) ++total_in_sets;
        if (inst.GetDerivedKind() == DK::kLikeDesc) ++total_likes;
      } else if (inst.kind == LambScalar::Kind::kBinary &&
                 p->code[inst.lhs].type == ValueType::kVarChar &&
                 IsComparison(inst.op) && !LambScalar::IsLike(inst.op)) {
        ++total_str_cmps;
      }
    }
    total_in_cols += seen_cols.size();
  };
  count_stage_shape(filter);
  for (const LambScalar* p : programs) count_stage_shape(p);
  // Wide scalar stages (and reduce stages, which keep accumulator state live
  // across the loop) load Input {values, nulls} descriptors on demand via
  // `inputs_base` instead of hoisting many pointers into `entry` and spilling
  // them to `(%rsp)`.
  const bool defer_in_ptrs =
      is_reduce || (!packed && simd_width == 0 && total_in_cols >= 5U);
  // Hoist Input {values, nulls} descriptors once in the outer entry block when
  // they fit in GPRs, or record `inputs_base` + `col_idx` for deferred loads.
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
      if (cols[inst.lhs].data || cols[inst.lhs].inputs_base) continue;
      const auto dec = inst.lhs < dec_specs.size() ? dec_specs[inst.lhs]
                                                   : LambScalar::DecimalInput{};
      if (defer_in_ptrs) {
        cols[inst.lhs] = {nullptr,
                          nullptr,
                          inputs_ptr,
                          inst.lhs,
                          LambScalar::SliceInput(inst.type),
                          dec};
      } else {
        const auto base = uint64_t{inst.lhs} * 2;
        Val* bm = is_single_hot ? nullptr
                                : u.LoadAt(u.ptr, inputs_ptr, u.I64(base + 1));
        cols[inst.lhs] = {
            u.LoadAt(u.ptr, inputs_ptr, u.I64(base)), bm, nullptr, inst.lhs,
            LambScalar::SliceInput(inst.type),        dec};
      }
    }
    return cols;
  };
  using ReduceDesc = JitInt64Kernels::Impl::ReduceExecDesc;
  using ReduceK5bOut = JitInt64Kernels::Impl::ReduceK5bOut;
  Val* count_arg = is_packed_edge ? outer->getArg(3) : outer->getArg(2);
  Val* start_arg = (is_packed_edge || is_reduce)
                       ? outer->getArg(is_packed_edge ? 2 : 1)
                       : nullptr;
  Val* init_cursor_arg = is_packed_edge ? outer->getArg(4) : nullptr;
  LFn* packed_edge_fn = nullptr;
  LFn* reduce_sel_fn = nullptr;
  Val* reduce_desc = is_reduce ? outer->getArg(0) : nullptr;
  auto load_rdesc_raw = [&](Ty* ty, size_t off) -> llvm::LoadInst* {
    return u.b.CreateLoad(ty,
                          u.b.CreateInBoundsGEP(u.i8, reduce_desc, u.I64(off)));
  };
  Val* selection_arg = is_reduce ? static_cast<Val*>(load_rdesc_raw(
                                       u.ptr, offsetof(ReduceDesc, selection)))
                                 : ((!packed && is_single_gen)
                                        ? static_cast<Val*>(outer->getArg(1))
                                        : nullptr);
  Val* logical_rows_arg =
      is_reduce
          ? nullptr
          : (is_packed_edge
                 ? static_cast<Val*>(outer->getArg(5))
                 : (filter ? static_cast<Val*>(outer->getArg(packed ? 3 : 5))
                           : nullptr));
  Val* arena_arg =
      (!is_reduce && !packed && any_call) ? outer->getArg(6) : nullptr;
  Val* filter_literals =
      (filter && filter->RequiredBindings().query)
          ? (is_reduce ? static_cast<Val*>(load_rdesc_raw(
                             u.ptr, offsetof(ReduceDesc, filter_literals)))
                       : static_cast<Val*>(outer->getArg(packed ? 1 : 4)))
          : nullptr;
  auto filter_cols =
      (filter && !packed && (!is_reduce || filter->RequiredBindings().row))
          ? load_inputs(*filter,
                        is_reduce
                            ? static_cast<Val*>(load_rdesc_raw(
                                  u.ptr, offsetof(ReduceDesc, filter_inputs)))
                            : static_cast<Val*>(outer->getArg(3)),
                        {}, frame_decimals(0))
          : vector<InputBinding>{};
  // Load descriptors once, outside both the dense and selected loops.
  using Output = LambScalar::Output;
  static_assert(sizeof(Output) == 4 * sizeof(void*) &&
                offsetof(Output, literals) == sizeof(void*) &&
                offsetof(Output, values) == 2 * sizeof(void*) &&
                offsetof(Output, nulls) == 3 * sizeof(void*));
  struct HoistedNumLit {
    Val* i128_val{};
    Val* scale_i64{};
    Val* bad_scale{};
  };
  struct Binding {
    vector<InputBinding> cols;
    Val *literals{}, *values{}, *nulls{};
    DerivedMap derived;
    vector<Val*> imm_str_globals;
    vector<HoistedNumLit> hoisted_num_lits;
    llvm::MDNode *val_scope{}, *val_noalias{};
    llvm::MDNode *null_scope{}, *null_noalias{};
    size_t output_idx{};
  };
  vector<Binding> bindings;
  const size_t output_count = StageOutputCount(programs);
  // Defer output descriptor pointer loads when a scalar stage has enough
  // outputs to spill them into `(%rsp)` if hoisted in `entry`; combined with
  // `llvm.licm.disable`, backend MachineLICM hoists only what fits.
  const bool defer_out_ptrs = !is_reduce && !packed && simd_width == 0 &&
                              output_count >= 2U &&
                              (any_call || output_count >= 4U);
  Val* reduce_expr_in_arr = nullptr;
  Val* reduce_expr_lit_arr = nullptr;
  if (is_reduce) {
    bool any_er = false;
    bool any_el = false;
    for (const LambScalar* p : programs) {
      const auto req = p->RequiredBindings();
      any_er |= req.row;
      any_el |= req.query;
    }
    if (any_er)
      reduce_expr_in_arr =
          load_rdesc_raw(u.ptr, offsetof(ReduceDesc, expr_inputs));
    if (any_el)
      reduce_expr_lit_arr =
          load_rdesc_raw(u.ptr, offsetof(ReduceDesc, expr_literals));
  }
  bindings.reserve(output_count);
  for (size_t i = 0; i < output_count; ++i) {
    if (is_reduce) {
      if (i >= programs.size()) {
        bindings.push_back(
            {{}, nullptr, nullptr, nullptr, {}, {}, {}, {}, {}, {}, {}, i});
        continue;
      }
      const auto req = programs[i]->RequiredBindings();
      Val* ei =
          req.row ? u.LoadAt(u.ptr, reduce_expr_in_arr, u.I64(i)) : nullptr;
      auto cols = req.row ? load_inputs(*programs[i], ei, {}, {})
                          : vector<InputBinding>{};
      Val* literals =
          req.query ? u.LoadAt(u.ptr, reduce_expr_lit_arr, u.I64(i)) : nullptr;
      bindings.push_back({std::move(cols),
                          literals,
                          nullptr,
                          nullptr,
                          {},
                          {},
                          {},
                          {},
                          {},
                          {},
                          {},
                          i});
      continue;
    }
    auto field = [&](size_t slot) {
      return u.LoadAt(u.ptr, outer->getArg(0), u.I64(4 * i + slot));
    };
    Val* out_vals = defer_out_ptrs ? nullptr : field(2);
    Val* out_nulls = defer_out_ptrs ? nullptr : field(3);
    // Only the first output binds operands for a multi-root graph.
    if (i >= programs.size()) {
      bindings.push_back(
          {{}, nullptr, out_vals, out_nulls, {}, {}, {}, {}, {}, {}, {}, i});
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
    bindings.push_back({std::move(cols),
                        literals,
                        out_vals,
                        out_nulls,
                        {},
                        {},
                        {},
                        {},
                        {},
                        {},
                        {},
                        i});
  }
  using Column = JitInt64Kernels::Impl::PackedColumn;
  static_assert(sizeof(Column) == 48 && offsetof(Column, nulls) == 8 &&
                offsetof(Column, entries) == 16 &&
                offsetof(Column, base) == 24 && offsetof(Column, first) == 32 &&
                offsetof(Column, null_offset) == 36 &&
                offsetof(Column, bytes) == 40);
  struct PackedBinding {
    Val *codes{}, *nulls{}, *entries{}, *base{}, *first{}, *bytes{};
  };
  auto read_packed_field = [&](Ty* type, size_t i, size_t slot) {
    return u.LoadAt(type, outer->getArg(0), u.I64(6 * i + slot));
  };
  auto read_packed_u32 = [&](size_t i, size_t sub) {
    return u.LoadAt(u.i32, outer->getArg(0), u.I64(12 * i + sub));
  };
  // Loaded lazily inside non-null branches so `null_offset` never consumes a
  // live GPR across packed SIMD loops.
  auto read_packed_null_offset = [&](size_t i) -> Val* {
    return u.b.CreateZExt(read_packed_u32(i, 9), u.i64);
  };
  const bool any_fastlanes_packed =
      std::any_of(layouts.begin(), layouts.end(), [](const JitPackedLayout& l) {
        return l.fastlanes && l.bits != 32 && l.bits != 64;
      });
  // Wide packed selections (>4 columns, up to 32) and SIMD packed selections
  // with >1 column or sub-word FastLanes unpack (which needs 3 extra address
  // GPRs per step) read descriptors lazily from `outer->getArg(0)` (already
  // kept live for the `packed_edge_fn` tail call) so `DisableFnLoopLicm` keeps
  // `codes`/`nulls` folded against `arg0` instead of hoisting and immediately
  // spilling them to `(%rsp)`.
  const bool lazy_packed_cols =
      packed &&
      (layouts.size() > 4U ||
       (simd_width >= 2U && (layouts.size() > 1U || any_fastlanes_packed)));
  array<PackedBinding, kMaxJitCols> columns{};
  auto read_packed_col = [&](size_t i) {
    const auto& layout = layouts[i];
    PackedBinding col{};
    if (layout.bits > 0) {
      col.codes = read_packed_field(u.ptr, i, 0);
      col.first = u.b.CreateZExt(read_packed_u32(i, 8), u.i64);
      col.bytes = read_packed_field(u.i64, i, 5);
    }
    col.nulls = read_packed_field(u.ptr, i, 1);
    if (layout.dictionary) col.entries = read_packed_field(u.ptr, i, 2);
    if (layout.dictionary || !layout.raw_double) {
      col.base = read_packed_field(u.i64, i, 3);
    }
    return col;
  };
  if (!lazy_packed_cols) {
    for (size_t i = 0; i < layouts.size(); ++i) columns[i] = read_packed_col(i);
  }

  const bool sink_errors = stage_ir.CanSinkErrors();
  // L18 + S8: RunStage checks query-scoped derived-descriptor `err_tag` (and
  // `kDivMagicI64` special-divisor / null `kInSetDesc`) and routes to
  // `RunStageTierC0` before entering dense `kSingleHot`/`kSingleWarm` modules,
  // keeping their loops completely free of `err_tag` branches and special
  // divisor guards. `kSingleGen` handles deferred `err_tag` per lane.
  auto prog_has_s8_derived = [](const LambScalar* prog) noexcept {
    if (!prog || prog->num_derived == 0) return false;
    using DK = LambScalar::DerivedKind;
    return std::any_of(prog->code.begin(), prog->code.end(),
                       [](const auto& inst) {
                         if (inst.kind != LambScalar::Kind::kDerivedFrame)
                           return false;
                         const DK dk = inst.GetDerivedKind();
                         return dk == DK::kDivMagicI64 || dk == DK::kLikeDesc ||
                                dk == DK::kInSetDesc;
                       });
  };
  const bool has_s8_derived =
      prog_has_s8_derived(filter) ||
      std::any_of(programs.begin(), programs.end(), prog_has_s8_derived);
  const bool s8_hoist =
      !is_reduce && !packed && use_opt_facts && has_s8_derived;
  const bool derived_err_free = s8_hoist && (is_single_hot || is_single_warm);
  const bool dm_normal_only = derived_err_free;

  AggStateLayout reduce_layout;
  bool reduce_any_sum_double = false;
  bool reduce_all_sum_double = is_reduce;
  if (is_reduce) {
    using enum JitStageAggKind;
    vector<JitGroupAggSpec> specs;
    specs.reserve(reduce_aggs.size());
    for (const auto& a : reduce_aggs) {
      specs.push_back(a.spec);
      if (a.spec.kind == kSumDouble) {
        reduce_any_sum_double = true;
      } else {
        reduce_all_sum_double = false;
      }
    }
    reduce_layout = AggStateLayout::Build(specs);
  }

  // M11: attach proven nonnull/align/dereferenceable directly to `outer`'s
  // ExternalLinkage parameters (never to internal helpers where DAE/inlining
  // could drop them). RunStage and RunPackedSelection return early on
  // count == 0 and validate these pointers at the boundary.
  if (is_reduce) outer->addParamAttr(1, llvm::Attribute::NoUndef);
  outer->addParamAttr(2, llvm::Attribute::NoUndef);
  if (outer->hasExternalLinkage()) {
    using jit_detail::SetParamNonNullAlignDeref;
    const auto filter_req =
        filter ? filter->RequiredBindings() : LambScalar::Bindings{};
    if (is_reduce) {
      SetParamNonNullAlignDeref(outer, 0, alignof(ReduceDesc),
                                sizeof(ReduceDesc));
    } else if (packed) {
      if (!layouts.empty()) {
        SetParamNonNullAlignDeref(outer, 0, alignof(Column),
                                  sizeof(Column) * layouts.size());
      }
      if (filter_req.query) {
        SetParamNonNullAlignDeref(outer, 1, alignof(int64_t), sizeof(int64_t));
      }
      SetParamNonNullAlignDeref(outer, 3, alignof(uint32_t), sizeof(uint32_t));
    } else {
      if (output_count > 0) {
        SetParamNonNullAlignDeref(outer, 0, alignof(Output),
                                  sizeof(Output) * output_count);
      }
      if (is_single_gen) {
        SetParamNonNullAlignDeref(outer, 1, alignof(uint32_t),
                                  sizeof(uint32_t));
      }
      if (filter_req.row) {
        SetParamNonNullAlignDeref(outer, 3, alignof(LambScalar::Input),
                                  sizeof(LambScalar::Input));
      }
      if (filter_req.query) {
        SetParamNonNullAlignDeref(outer, 4, alignof(int64_t), sizeof(int64_t));
      }
      if (filter) {
        SetParamNonNullAlignDeref(outer, 5, alignof(uint32_t),
                                  sizeof(uint32_t));
      }
      const bool needs_arena =
          (filter && filter->NeedsArena()) ||
          std::any_of(programs.begin(), programs.end(),
                      [](const LambScalar* p) { return p && p->NeedsArena(); });
      if (needs_arena) {
        SetParamNonNullAlignDeref(outer, 6, alignof(LambStageArena),
                                  sizeof(LambStageArena));
      }
    }
  }

  // M11: emit `!alias.scope` / `!noalias` directly on `outer` (inputs share one
  // `in` scope because they may alias each other; each output value/null array,
  // `logical_rows`, `reduce_state`, and `arena` gets a distinct disjoint
  // scope).
  LFn* fn = outer;
  if (is_reduce) {
    if (!any_call) {
      jit_detail::SetFunctionMemoryEffects(
          fn, jit_detail::HelperMemoryEffects(llvm::ModRefInfo::Ref,
                                              llvm::ModRefInfo::ModRef));
      fn->addFnAttr(llvm::Attribute::NoSync);
      fn->addFnAttr(llvm::Attribute::NoFree);
    }
  } else if (!any_call) {
    jit_detail::SetFunctionMemoryEffects(
        fn, jit_detail::HelperMemoryEffects(
                filter ? llvm::ModRefInfo::ModRef : llvm::ModRefInfo::Ref,
                output_count > 0 ? llvm::ModRefInfo::ModRef
                                 : llvm::ModRefInfo::Ref));
    fn->addFnAttr(llvm::Attribute::NoSync);
    fn->addFnAttr(llvm::Attribute::NoFree);
  }
  BB* overflow = u.BB(fn, "overflow");
  llvm::MDNode* in_scope_md = nullptr;
  llvm::MDNode* in_noalias_md = nullptr;
  llvm::MDNode* all_out_md = nullptr;
  llvm::MDNode* in_and_out_md = nullptr;
  llvm::MDNode* arena_scope_md = nullptr;
  AliasTag rows_alias{};
  AliasTag reduce_state_alias{};
  {
    llvm::MDBuilder mdb(*u.ctx);
    auto* domain = mdb.createAliasScopeDomain("tinylamb.stage");
    auto* in_scope = mdb.createAliasScope("in", domain);
    llvm::MDNode* arena_scope =
        arena_arg ? mdb.createAliasScope("arena", domain) : nullptr;
    vector<llvm::Metadata*> out_scopes;
    out_scopes.reserve(output_count * 2 + 2);
    vector<std::pair<size_t, size_t>> out_idx(output_count,
                                              {SIZE_MAX, SIZE_MAX});
    for (size_t i = 0; i < output_count; ++i) {
      if (bindings[i].values || defer_out_ptrs) {
        out_idx[i].first = out_scopes.size();
        out_scopes.push_back(mdb.createAliasScope("out.val." + Str(i), domain));
      }
      if (bindings[i].nulls || defer_out_ptrs) {
        out_idx[i].second = out_scopes.size();
        out_scopes.push_back(
            mdb.createAliasScope("out.null." + Str(i), domain));
      }
    }
    size_t rows_idx = SIZE_MAX;
    if (logical_rows_arg) {
      rows_idx = out_scopes.size();
      out_scopes.push_back(mdb.createAliasScope("out.rows", domain));
    }
    size_t reduce_idx = SIZE_MAX;
    if (is_reduce) {
      reduce_idx = out_scopes.size();
      out_scopes.push_back(mdb.createAliasScope("reduce.state", domain));
    }
    if (!out_scopes.empty() || arena_scope != nullptr) {
      in_scope_md = llvm::MDNode::get(*u.ctx, {in_scope});
      if (!out_scopes.empty()) {
        all_out_md = llvm::MDNode::get(*u.ctx, out_scopes);
      }
      vector<llvm::Metadata*> in_na = out_scopes;
      if (arena_scope) {
        arena_scope_md = llvm::MDNode::get(*u.ctx, {arena_scope});
        in_na.push_back(arena_scope);
        vector<llvm::Metadata*> io;
        io.reserve(out_scopes.size() + 1);
        io.push_back(in_scope);
        io.insert(io.end(), out_scopes.begin(), out_scopes.end());
        in_and_out_md = llvm::MDNode::get(*u.ctx, io);
      }
      in_noalias_md = llvm::MDNode::get(*u.ctx, in_na);
      auto make_other = [&](size_t self) {
        vector<llvm::Metadata*> others;
        others.reserve(out_scopes.size() + (arena_scope ? 1 : 0));
        others.push_back(in_scope);
        for (size_t k = 0; k < out_scopes.size(); ++k) {
          if (k != self) others.push_back(out_scopes[k]);
        }
        if (arena_scope) others.push_back(arena_scope);
        return llvm::MDNode::get(*u.ctx, others);
      };
      for (size_t i = 0; i < output_count; ++i) {
        if (out_idx[i].first != SIZE_MAX) {
          bindings[i].val_scope =
              llvm::MDNode::get(*u.ctx, {out_scopes[out_idx[i].first]});
          bindings[i].val_noalias = make_other(out_idx[i].first);
        }
        if (out_idx[i].second != SIZE_MAX) {
          bindings[i].null_scope =
              llvm::MDNode::get(*u.ctx, {out_scopes[out_idx[i].second]});
          bindings[i].null_noalias = make_other(out_idx[i].second);
        }
      }
      if (rows_idx != SIZE_MAX) {
        rows_alias = {llvm::MDNode::get(*u.ctx, {out_scopes[rows_idx]}),
                      make_other(rows_idx)};
      }
      if (reduce_idx != SIZE_MAX) {
        reduce_state_alias = {
            llvm::MDNode::get(*u.ctx, {out_scopes[reduce_idx]}),
            make_other(reduce_idx)};
      }
    }
  }
  // Explicit SIMD evaluates projection frames directly without scalar
  // `passing` forwarding, so mirror `kInput` bindings skipped via
  // `links.sources` from `filter_cols` after the inner-kernel trampoline
  // (avoids duplicate inner-kernel pointer args; RunStage verifies equality).
  if (simd_width >= 2U && !links.aliases.empty()) {
    for (const auto& alias : links.aliases) {
      if (alias.frame == 0) continue;
      auto& pcols = bindings[alias.frame - 1].cols;
      if (alias.slot < pcols.size() && !pcols[alias.slot].data &&
          !pcols[alias.slot].inputs_base &&
          alias.filter_slot < filter_cols.size()) {
        pcols[alias.slot] = filter_cols[alias.filter_slot];
      }
    }
  }
  Val* const arena_val = arena_arg ? arena_arg : static_cast<Val*>(null_ptr);
  // E10 + DI-12: register-resident Dec64/Dec128 and register-ABI fallback
  // helpers keep hot numeric paths alloca-free. Lazily allocate at most 2
  // shared 24-byte entry-block scratch slots ONLY if a stage mixes an arena
  // Numeric128 operand with a register-resident operand in TinylambNumericOp.
  auto* num_slot_ty = llvm::ArrayType::get(u.i8, sizeof(Numeric128));
  auto alloc_cold_num_slot = [&]() -> Val* {
    llvm::IRBuilder<> eb(&fn->getEntryBlock(), fn->getEntryBlock().begin());
    auto* slot = eb.CreateAlloca(num_slot_ty);
    slot->setAlignment(llvm::Align(alignof(Numeric128)));
    // Zero scale + 7 trailing padding bytes once in entry so by-value copies
    // never observe uninitialized stack bytes.
    eb.CreateStore(eb.getInt64(0), eb.CreateGEP(u.i8, slot, eb.getInt64(16)));
    return slot;
  };
  Val* cold_num_lhs = nullptr;
  Val* cold_num_rhs = nullptr;
  auto get_cold_lhs = [&]() -> Val* {
    if (!cold_num_lhs) cold_num_lhs = alloc_cold_num_slot();
    return cold_num_lhs;
  };
  auto get_cold_rhs = [&]() -> Val* {
    if (!cold_num_rhs) cold_num_rhs = alloc_cold_num_slot();
    return cold_num_rhs;
  };
  auto load_in = [&](Ty* ty, Val* base, Val* idx, bool inbounds = false) {
    auto* ld = u.LoadAt(ty, base, idx, 0, inbounds);
    TagAlias(ld, in_scope_md, in_noalias_md);
    return ld;
  };
  auto init_imm_str_globals = [&](const LambScalar& program,
                                  vector<Val*>& str_globals) {
    for (size_t id = 0; id < program.code.size(); ++id) {
      const auto& inst = program.code[id];
      if (inst.kind != LambScalar::Kind::kImm ||
          !LambScalar::SliceInput(inst.type))
        continue;
      if (str_globals.empty()) str_globals.resize(program.code.size());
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
      str_globals[id] = gv;
    }
  };
  // E10: hoist root-mask query-invariant kFrameSlot kNumeric literals once in
  // the prologue into SSA registers (deferring any corrupt-scale error to
  // active lanes so empty/filtered batches preserve exact error semantics).
  auto init_hoisted_num_lits = [&](const LambScalar& program, Val* lits,
                                   vector<HoistedNumLit>& out_lits) {
    if (lits == nullptr) return;
    std::unordered_map<uint32_t, HoistedNumLit> by_slot;
    for (size_t id = 0; id < program.code.size(); ++id) {
      const auto& inst = program.code[id];
      if (inst.kind != LambScalar::Kind::kFrameSlot ||
          inst.type != ValueType::kNumeric ||
          program.MaskOf(id) != LambScalar::kRootMask) {
        continue;
      }
      if (out_lits.empty()) out_lits.resize(program.code.size());
      auto [it, fresh] = by_slot.try_emplace(inst.lhs);
      if (fresh) {
        auto* offset = load_in(u.i64, lits, u.I64(inst.lhs));
        auto* body = Gep(u, u.i64, lits, offset);
        auto* hi = load_in(u.i64, body, u.I64(0));
        auto* lo = load_in(u.i64, body, u.I64(1));
        auto* sc = load_in(u.i64, body, u.I64(2));
        Val* v128 = u.b.CreateOr(u.b.CreateShl(u.b.CreateZExt(hi, u.i128), 64),
                                 u.b.CreateZExt(lo, u.i128));
        Val* bad = u.Ult(u.I64(Numeric128::kMaxScale), sc);
        it->second = HoistedNumLit{v128, sc, bad};
      }
      out_lits[id] = it->second;
    }
  };
  vector<Val*> filter_imm_str_globals;
  vector<HoistedNumLit> filter_hoisted_num_lits;
  if (filter) {
    init_imm_str_globals(*filter, filter_imm_str_globals);
    init_hoisted_num_lits(*filter, filter_literals, filter_hoisted_num_lits);
  }
  for (size_t i = 0; i < programs.size(); ++i) {
    init_imm_str_globals(*programs[i], bindings[i].imm_str_globals);
    init_hoisted_num_lits(*programs[i], bindings[i].literals,
                          bindings[i].hoisted_num_lits);
  }
  auto call_store_numeric_parts = [&](Val* hi, Val* lo, Val* scale) -> Val* {
    auto* callee = u.DeclareHelper("TinylambStoreNumericParts", u.ptr,
                                   {u.ptr, u.i64, u.i64, u.i64},
                                   arena_alloc_mem, {}, {0}, false, true);
    auto* call = u.b.CreateCall(callee, {arena_val, hi, lo, scale});
    TagAlias(call, nullptr, all_out_md);
    return call;
  };
  // Hoist precomputed kDerivedFrame descriptors (C8) once in fn's prologue,
  // before both dense and selected loops. No runtime bind helpers are called
  // and no deferred err_tag is acted on until an active non-NULL lane.
  // Avoid inflating stack frames and live-register pressure with multiple
  // IN-set physical-view switches, string kInlineSmallStr invariant loads,
  // multiple inlined LIKE state machines, or many inlined slice-compare CFGs;
  // delegate to PreserveMost runtime helpers instead.
  const bool inline_like_desc = total_likes <= 1U && output_count <= 1U;
  const bool inline_str_cmp = total_str_cmps <= 2U;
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
        // Point directly at the 8B-aligned `{w0, w1}` pair in `literals` and
        // keep `literals` in `w1` to resolve `>12B` body word offsets with pure
        // pointer provenance (no mixed i64/ptr alloca -> zero SROA inttoptr).
        Val* slot = Gep(u, u.i64, literals, u.I64(off));
        out.emplace(key, DerivedBinding{slot, literals});
      } else if (dk == DK::kDivMagicI64) {
        Val* w0 = load_in(u.i64, literals, u.I64(off));
        Val* w1 = load_in(u.i64, literals, u.I64(off + 1));
        DerivedBinding db;
        db.w0 = w0;
        db.w1 = w1;
        db.shift = u.And(w1, u.I64(LambScalar::kDivMagicShiftMask));
        if (!dm_normal_only) {
          Val* err_tag = u.And(w1, u.I64(LambScalar::kDivMagicErrMask));
          db.is_zero = u.Eq(err_tag, u.I64(uint64_t{LambScalar::kDerivedErrSql}
                                           << LambScalar::kDivMagicErrShift));
          // Any non-zero error tag other than kDerivedErrSql routes to replay.
          db.is_err_replay = u.And(u.Ne(err_tag, u.I64(0)), u.Not(db.is_zero));
          db.is_pos1 =
              u.Ne(u.And(w1, u.I64(LambScalar::kDivMagicPosOne)), u.I64(0));
          db.is_neg1 =
              u.Ne(u.And(w1, u.I64(LambScalar::kDivMagicNegOne)), u.I64(0));
        } else {
          db.is_zero = BFalse(u);
          db.is_err_replay = BFalse(u);
          db.is_pos1 = BFalse(u);
          db.is_neg1 = BFalse(u);
        }
        db.is_add = u.Ne(u.And(w1, u.I64(LambScalar::kDivMagicAdd)), u.I64(0));
        db.is_sub = u.Ne(u.And(w1, u.I64(LambScalar::kDivMagicSub)), u.I64(0));
        db.is_pow2 =
            u.And(u.Ne(u.And(w1, u.I64(LambScalar::kDivMagicPow2)), u.I64(0)),
                  u.Ule(db.shift, u.I64(62)));
        out.emplace(key, db);
      } else if (dk == DK::kInSetDesc) {
        bool is_str_set = false;
        for (const auto& ci : program.code) {
          if (ci.kind == LambScalar::Kind::kInSet && ci.rhs == inst.rhs &&
              program.code[ci.lhs].type == ValueType::kVarChar) {
            is_str_set = true;
            break;
          }
        }
        if ((total_in_sets <= 1U && !is_str_set) ||
            (simd_width >= 2U && total_in_sets <= kMaxSimdInSets)) {
          Val* w0 = load_in(u.ptr, literals, u.I64(off));
          Val* w1 = load_in(u.i64, literals, u.I64(off + 1));
          DerivedBinding db{w0, w1};
          // Returns `&set->physical_view` (pure offset, zero stack alloca).
          auto* view_fn = u.DeclareHelper(
              "TinylambInSetView", u.ptr, {u.ptr}, llvm::MemoryEffects::none(),
              {}, {}, /*no_sync_no_free=*/true, /*preserve_most=*/true);
          if (derived_err_free) {
            db.in_view = u.b.CreateCall(view_fn, {w0});
          } else {
            auto* valid = u.And(u.Eq(w1, u.I64(0)), u.b.CreateIsNotNull(w0));
            db.in_view = u.IfElse(
                valid, "inview",
                [&]() -> Val* { return u.b.CreateCall(view_fn, {w0}); },
                [&]() -> Val* { return null_ptr; });
          }
          out.emplace(key, db);
        } else {
          // Defer loading `set` / `err_tag` from `literals` until the kInSet
          // probe so multi-IN filters do not spill dozens of pointers in entry.
          DerivedBinding db{};
          db.lazy_off = off;
          out.emplace(key, db);
        }
      } else {
        Val* w0 = load_in(u.i64, literals, u.I64(off));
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
  // E10: register-resident Numeric128 value (zero stack alloca on hot paths).
  struct DecReg {
    Val* i128_val{};
    Val* scale_i64{};
    optional<uint8_t> static_scale{};
    Val* i64_val{};  // non-null iff i128_val == sext(i64_val, i128)
    bool in_arena{};
  };
  struct Checked {
    SsaLane value;
    Val* failed{};
    DecReg dec{};
    optional<Proven<IntRange>> range{};
  };
  StageOptResult filter_opt;
  vector<StageOptResult> proj_opts;
  if (use_opt_facts) {
    if ((!filter || precomputed_filter_opt != nullptr) &&
        precomputed_proj_opts.size() == programs.size()) {
      if (filter) filter_opt = *precomputed_filter_opt;
      proj_opts.assign(precomputed_proj_opts.begin(),
                       precomputed_proj_opts.end());
    } else {
      AnalyzeStageFrames(filter, programs, packed, input_columns, frame_columns,
                         guards, wp_all_unchecked, &filter_opt, &proj_opts);
    }
  }
  auto const_shift_width = [](const LambScalar& program,
                              const StageOptResult* opt,
                              uint32_t rhs_id) noexcept -> optional<uint64_t> {
    if (!opt) return std::nullopt;
    const auto& ri = program.code[rhs_id];
    if (ri.kind != LambScalar::Kind::kImm || ri.type != ValueType::kInt64)
      return std::nullopt;
    const int64_t v = program.imm_words[ri.lhs];
    if (v < 0 || v >= 64) return std::nullopt;
    return static_cast<uint64_t>(v);
  };
  auto evaluate = [&](const LambScalar& program, span<const InputBinding> cols,
                      Val* literals, const DerivedMap& derived,
                      span<Val* const> imm_str_globals,
                      span<const HoistedNumLit> hoisted_num_lits, Val* physical,
                      span<const Checked> cached, span<const uint8_t> hoist,
                      const SsaLane* decoded = nullptr,
                      Val* invalid_code = nullptr,
                      span<const Checked> passing = {},
                      span<const uint32_t> sources = {},
                      Val** arena_dirty = nullptr, Val** err_io = nullptr,
                      bool dense_inbounds = false, bool assume_nonnull = false,
                      const StageOptResult* opt = nullptr,
                      span<const std::pair<Val*, Val*>> blk_bm_words = {}) {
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
        const SignedDivMagicI64 magic = ComputeSignedDivMagicI64(d);
        const DivClass dc = ClassifyDivMagic(magic.shift_and_flags);
        if (dc == DivClass::kZero) {
          *err_out = nn;
          return SsaLane{u.I64(0), en};
        }
        if (dc == DivClass::kPosOne) {
          *err_out = BFalse(u);
          return SsaLane{is_mod ? u.I64(0) : lv.bits, en};
        }
        if (dc == DivClass::kNegOne) {
          *err_out = u.And(nn, u.Eq(lv.bits, u.I64(U64(kI64Min))));
          return SsaLane{is_mod ? u.I64(0) : u.b.CreateNeg(lv.bits), en};
        }
        const uint64_t s =
            magic.shift_and_flags & LambScalar::kDivMagicShiftMask;
        *err_out = BFalse(u);
        if (dc == DivClass::kPow2Pos) {
          Val* sign = u.b.CreateAShr(lv.bits, u.I64(s));
          Val* adj = u.LShr(sign, u.I64(63U - s));
          Val* q = u.b.CreateAShr(u.Add(lv.bits, adj), u.I64(s + 1U));
          return SsaLane{is_mod ? u.Sub(lv.bits, u.Shl(q, u.I64(s + 1U))) : q,
                         en};
        }
        if (dc == DivClass::kPow2Neg) {
          const uint64_t ad = uint64_t{0} - U64(d);
          const auto k = static_cast<unsigned>(std::countr_zero(ad));
          if (k == 63U) {
            Val* is_min = u.Eq(lv.bits, u.I64(U64(kI64Min)));
            return SsaLane{
                is_mod ? u.Sel(is_min, u.I64(0), lv.bits) : u.Z64(is_min), en};
          }
          const unsigned sp = k - 1U;
          Val* sign = u.b.CreateAShr(lv.bits, u.I64(sp));
          Val* adj = u.LShr(sign, u.I64(63U - sp));
          Val* q_pos = u.b.CreateAShr(u.Add(lv.bits, adj), u.I64(k));
          return SsaLane{is_mod ? u.Sub(lv.bits, u.Shl(q_pos, u.I64(k)))
                                : u.b.CreateNeg(q_pos),
                         en};
        }
        const bool lhs_i32 =
            opt != nullptr && lhs_id < opt->facts.size() &&
            opt->facts[lhs_id].narrow_signed_bits > 0 &&
            opt->facts[lhs_id].narrow_signed_bits <= 32 &&
            opt->facts[lhs_id].range_strength == FactStrength::kProven;
        Val* q = nullptr;
        if (dc == DivClass::kI32Magic && lhs_i32) {
          const auto s32 = static_cast<uint32_t>(
              (magic.shift_and_flags & LambScalar::kDivMagicI32ShiftMask) >>
              LambScalar::kDivMagicI32ShiftOff);
          const int32_t mul32 = std::bit_cast<int32_t>(static_cast<uint32_t>(
              magic.shift_and_flags >> LambScalar::kDivMagicI32MulOff));
          Val* x32 = u.b.CreateTrunc(lv.bits, u.i32);
          Val* prod = u.b.CreateMul(u.b.CreateSExt(x32, u.i64),
                                    u.I64(U64(static_cast<int64_t>(mul32))));
          Val* q32 = u.b.CreateTrunc(u.LShr(prod, u.I64(32)), u.i32);
          if (magic.shift_and_flags & LambScalar::kDivMagicI32Add)
            q32 = u.b.CreateAdd(q32, x32);
          if (magic.shift_and_flags & LambScalar::kDivMagicI32Sub)
            q32 = u.b.CreateSub(q32, x32);
          if (s32 > 0) q32 = u.b.CreateAShr(q32, u.b.getInt32(s32));
          q32 = u.b.CreateAdd(q32, u.b.CreateLShr(q32, u.b.getInt32(31)));
          q = u.b.CreateSExt(q32, u.i64);
        } else {
          Val* prod =
              u.b.CreateMul(u.b.CreateSExt(lv.bits, u.i128),
                            llvm::ConstantInt::getSigned(u.i128, magic.mul));
          q = u.b.CreateTrunc(u.b.CreateLShr(prod, 64), u.i64);
          if (magic.shift_and_flags & LambScalar::kDivMagicAdd)
            q = u.Add(q, lv.bits);
          if (magic.shift_and_flags & LambScalar::kDivMagicSub)
            q = u.Sub(q, lv.bits);
          if (s > 0) q = u.b.CreateAShr(q, u.I64(s));
          q = u.Add(q, u.LShr(q, u.I64(63)));
        }
        return SsaLane{is_mod ? u.Sub(lv.bits, u.Mul(q, u.I64(U64(d)))) : q,
                       en};
      }
      if (ri.kind == kFrameSlot) {
        const auto it =
            derived.find(LambScalar::DerivedUseKey(DK::kDivMagicI64, ri.lhs));
        if (it == derived.end()) return std::nullopt;
        const auto& dm = it->second;
        Val* prod = u.b.CreateMul(u.b.CreateSExt(lv.bits, u.i128),
                                  u.b.CreateSExt(dm.w0, u.i128));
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
    // Side-effect-free replay requests (e.g. deferred kDivMagicI64 err_tag)
    // still bypass IFERROR/ISERROR via `failed`, without blocking S6 post-loop
    // error sinking like fatal arena/OOM `runtime_failure` does.
    Val* pure_replay = BFalse(u);
    const auto count = hoist.empty() ? program.code.size() : hoist.size();
    // E12: count uses so single-use kConcat(kConcat(a, b), c) fuses to 1 alloc.
    vector<uint32_t> use_counts;
    vector<uint8_t> fused_inner_concat;
    if (hoist.empty()) {
      const bool has_concat =
          std::ranges::any_of(program.code, [](const auto& ins) {
            return ins.kind == LambScalar::Kind::kCallBuiltin &&
                   ins.builtin == ScalarFunctionId::kConcat && ins.arity == 2;
          });
      if (has_concat) {
        use_counts.assign(count, 0);
        if (program.outputs.empty()) {
          use_counts[count - 1] += 2;  // Implicit root cannot be skipped.
        } else {
          for (const uint32_t r : program.outputs) use_counts[r] += 2;
        }
        for (uint32_t i = 0; i < count; ++i) {
          program.ForEachOperand(i, [&](uint32_t child, LambScalar::Mask) {
            ++use_counts[child];
          });
        }
        fused_inner_concat.assign(count, 0);
        for (uint32_t i = 0; i < count; ++i) {
          const auto& outer_c = program.code[i];
          if (outer_c.kind != LambScalar::Kind::kCallBuiltin ||
              outer_c.builtin != ScalarFunctionId::kConcat ||
              outer_c.arity != 2 || fused_inner_concat[i])
            continue;
          const auto& inner_c = program.code[outer_c.lhs];
          if (inner_c.kind == LambScalar::Kind::kCallBuiltin &&
              inner_c.builtin == ScalarFunctionId::kConcat &&
              inner_c.arity == 2 && use_counts[outer_c.lhs] == 1 &&
              !fused_inner_concat[outer_c.lhs] &&
              !fused_inner_concat[outer_c.rhs] &&
              !fused_inner_concat[inner_c.lhs] &&
              !fused_inner_concat[inner_c.rhs] &&
              program.MaskOf(i) == program.MaskOf(outer_c.lhs) &&
              inner_c.type == outer_c.type &&
              program.code[outer_c.rhs].type == outer_c.type) {
            fused_inner_concat[outer_c.lhs] = 1;
          }
        }
      }
    }
    // E13: cache civil_from_days per (mask, DATE SSA ID) inside evaluate().
    struct CivilDateIr {
      Val *oob{}, *y{}, *m{}, *d{}, *q{}, *doy{}, *weekday3{}, *weekday4{};
    };
    std::unordered_map<uint64_t, CivilDateIr> civil_cache;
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
    auto* ptr_res_ty =
        llvm::StructType::get(*u.ctx, {u.ptr, u.i64}, /*isPacked=*/false);
    auto clamp_scale_6 = [&](Val* sc) -> Val* {
      return u.Sel(u.Ule(sc, u.I64(Numeric128::kMaxScale)), sc, u.I64(63));
    };
    auto unpack_dec_args =
        [&](const DecReg& d) -> std::tuple<Val*, Val*, Val*> {
      if (d.i128_val == nullptr) return {u.I64(0), u.I64(0), u.I64(0)};
      Val* hi = u.b.CreateTrunc(u.b.CreateLShr(d.i128_val, 64), u.i64);
      Val* lo = u.b.CreateTrunc(d.i128_val, u.i64);
      return {hi, lo, clamp_scale_6(d.scale_i64)};
    };
    auto load_num128 = [&](Val* ptr) -> pair<Val*, Val*> {
      Val* hi = u.b.CreateZExt(u.Load(u.i64, ptr), u.i128);
      Val* lo =
          u.b.CreateZExt(u.Load(u.i64, Gep(u, u.i8, ptr, u.I64(8))), u.i128);
      Val* sc = u.Z64(u.Load(u.i8, Gep(u, u.i8, ptr, u.I64(16))));
      Val* v = u.b.CreateOr(u.b.CreateShl(hi, 64), lo);
      return {v, sc};
    };
    auto materialize_dec = [&](const DecReg& d, Val* slot) {
      u.Store(u.b.CreateTrunc(u.b.CreateLShr(d.i128_val, 64), u.i64), slot);
      u.Store(u.b.CreateTrunc(d.i128_val, u.i64), Gep(u, u.i8, slot, u.I64(8)));
      u.Store(u.b.CreateTrunc(d.scale_i64, u.i8),
              Gep(u, u.i8, slot, u.I64(16)));
    };
    auto read_numeric_leaf = [&](Val* base, Val* index,
                                 Val* missing) -> pair<SsaLane, DecReg> {
      auto* active = call_active(missing, BFalse(u));
      auto* zero128 = llvm::ConstantInt::get(u.i128, 0);
      auto* cur_bb = u.b.GetInsertBlock();
      auto* ld_bb = u.BB(fn, "numeric_leaf");
      auto* ok_bb = u.BB(fn, "numeric_leaf.ok");
      auto* done_bb = u.BB(fn, "numeric_leaf.m");
      CBr(u, active, ld_bb, done_bb);
      SetIP(u, ld_bb);
      auto* callee = u.DeclareHelper("TinylambReadNumericLeaf", u.ptr,
                                     {u.ptr, u.ptr, u.i64}, numeric_ptr_mem,
                                     {1}, {0}, false, true);
      auto* num_ptr = u.b.CreateCall(callee, {arena_val, base, index});
      TagAlias(num_ptr, nullptr, all_out_md);
      auto* ok_i1 = u.b.CreateIsNotNull(num_ptr);
      CBr(u, ok_i1, ok_bb, done_bb, u.LikelyWeights());
      SetIP(u, ok_bb);
      const auto [v128, sc] = load_num128(num_ptr);
      Br(u, done_bb);
      SetIP(u, done_bb);
      auto* fail_p = u.b.CreatePHI(u.i1, 3, "nl.fail");
      fail_p->addIncoming(BFalse(u), cur_bb);
      fail_p->addIncoming(BTrue(u), ld_bb);
      fail_p->addIncoming(BFalse(u), ok_bb);
      auto* v_p = u.b.CreatePHI(u.i128, 3, "nl.v");
      v_p->addIncoming(zero128, cur_bb);
      v_p->addIncoming(zero128, ld_bb);
      v_p->addIncoming(v128, ok_bb);
      auto* sc_p = u.b.CreatePHI(u.i64, 3, "nl.sc");
      sc_p->addIncoming(u.I64(0), cur_bb);
      sc_p->addIncoming(u.I64(0), ld_bb);
      sc_p->addIncoming(sc, ok_bb);
      runtime_failure = u.Or(runtime_failure, fail_p);
      return {SsaLane{u.I64(0), u.Or(missing, fail_p), false},
              DecReg{v_p, sc_p, std::nullopt, nullptr, false}};
    };
    const auto pure_no_mem = jit_detail::HelperMemoryEffects(
        llvm::ModRefInfo::NoModRef, llvm::ModRefInfo::NoModRef);
    auto get_pow10_f64 = [&](Val* exp_i64) -> Val* {
      // 10^0 .. 10^22 are all bit-exact in IEEE-754 double (5^22 < 2^53).
      static constexpr array<double, 23> kPow10F64 = {
          1e0,  1e1,  1e2,  1e3,  1e4,  1e5,  1e6,  1e7,
          1e8,  1e9,  1e10, 1e11, 1e12, 1e13, 1e14, 1e15,
          1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22};
      auto* gv = fn->getParent()->getGlobalVariable("lamb.pow10.f64", true);
      if (!gv) {
        auto* init = llvm::ConstantDataArray::get(*u.ctx, kPow10F64);
        gv = new llvm::GlobalVariable(
            *fn->getParent(), init->getType(), /*isConstant=*/true,
            llvm::GlobalValue::PrivateLinkage, init, "lamb.pow10.f64");
        gv->setAlignment(llvm::Align(alignof(double)));
        gv->setUnnamedAddr(llvm::GlobalValue::UnnamedAddr::Global);
      }
      return u.LoadAt(u.b.getDoubleTy(), gv, exp_i64);
    };
    // Exact IEEE-754 Numeric128 -> double: for |unscaled| <= 2^53 and
    // scale <= 22, both `double(unscaled)` and `10^scale` are bit-exact so a
    // single hardware `fdiv` is correctly rounded to nearest-even with zero
    // double-rounding; falls back to TinylambNumericToDouble outside that band.
    auto emit_dec_to_double = [&](const DecReg& dreg, Val* skip) -> Val* {
      Ty* f64 = u.b.getDoubleTy();
      Val* lo = dreg.i64_val != nullptr ? dreg.i64_val
                                        : u.b.CreateTrunc(dreg.i128_val, u.i64);
      Val* hi = u.b.CreateTrunc(u.b.CreateLShr(dreg.i128_val, 64), u.i64);
      Val* fits64 = dreg.i64_val != nullptr
                        ? static_cast<Val*>(BTrue(u))
                        : u.Eq(hi, u.b.CreateAShr(lo, u.I64(63)));
      constexpr uint64_t kHalf54 = uint64_t{1} << 53U;
      constexpr uint64_t kSpan54 = uint64_t{1} << 54U;
      Val* in_53 = u.Ule(u.Add(lo, u.I64(kHalf54)), u.I64(kSpan54));
      const bool static_sc = dreg.static_scale.has_value();
      Val* sc_ok =
          static_sc ? static_cast<Val*>(*dreg.static_scale <= 22U ? BTrue(u)
                                                                  : BFalse(u))
                    : u.Ule(dreg.scale_i64, u.I64(22));
      Val* fast = u.b.CreateLogicalOr(
          skip,
          u.b.CreateLogicalAnd(u.b.CreateLogicalAnd(fits64, in_53), sc_ok));
      auto call_slow = [&]() -> Val* {
        auto* callee = u.DeclareHelper(
            "TinylambNumericToDouble", f64, {u.i64, u.i64, u.i64}, pure_no_mem,
            {}, {}, /*no_sync_no_free=*/true, /*preserve_most=*/true);
        return u.b.CreateCall(callee, {hi, lo, dreg.scale_i64});
      };
      if (fast == BFalse(u)) {
        return call_slow();
      }
      BB* fast_bb = u.BB(fn, "dec2dbl.fast");
      BB* slow_bb = u.BB(fn, "dec2dbl.slow");
      BB* join_bb = u.BB(fn, "dec2dbl.j");
      CBr(u, fast, fast_bb, slow_bb, u.LikelyWeights());
      SetIP(u, fast_bb);
      Val* safe_lo = u.Sel(skip, u.I64(0), lo);
      Val* df = u.b.CreateSIToFP(safe_lo, f64);
      Val* fast_res = df;
      if (static_sc) {
        if (*dreg.static_scale > 0U && *dreg.static_scale <= 22U) {
          double p10 = 1.0;
          for (uint8_t k = 0; k < *dreg.static_scale; ++k) p10 *= 10.0;
          fast_res = u.b.CreateFDiv(df, llvm::ConstantFP::get(f64, p10));
        }
      } else {
        Val* safe_sc = u.Sel(skip, u.I64(0), dreg.scale_i64);
        Val* denom = get_pow10_f64(safe_sc);
        fast_res = u.b.CreateFDiv(df, denom);
      }
      BB* fast_end = u.b.GetInsertBlock();
      Br(u, join_bb);
      SetIP(u, slow_bb);
      Val* slow_res = call_slow();
      BB* slow_end = u.b.GetInsertBlock();
      Br(u, join_bb);
      SetIP(u, join_bb);
      return u.Phi2(f64, fast_res, fast_end, slow_res, slow_end);
    };
    auto pow10_i128 = [&](uint8_t exp) -> Val* {
      __uint128_t v = 1;
      for (uint8_t k = 0; k < exp; ++k) v *= 10;
      return llvm::ConstantInt::get(
          u.i128, llvm::APInt(128, {static_cast<uint64_t>(v),
                                    static_cast<uint64_t>(v >> 64)}));
    };
    // E10: constant 10^0..10^18 table for inline register scale alignment.
    auto get_pow10_i64 = [&](Val* exp_i64) -> Val* {
      static constexpr array<uint64_t, 19> kPow10 = [] {
        array<uint64_t, 19> t{};
        uint64_t v = 1;
        for (uint64_t& slot : t) {
          slot = v;
          v *= 10;
        }
        return t;
      }();
      auto* gv = fn->getParent()->getGlobalVariable("lamb.pow10.i64", true);
      if (!gv) {
        auto* init = llvm::ConstantDataArray::get(*u.ctx, kPow10);
        gv = new llvm::GlobalVariable(
            *fn->getParent(), init->getType(), /*isConstant=*/true,
            llvm::GlobalValue::PrivateLinkage, init, "lamb.pow10.i64");
        gv->setAlignment(llvm::Align(alignof(uint64_t)));
        gv->setUnnamedAddr(llvm::GlobalValue::UnnamedAddr::Global);
      }
      return u.b.CreateZExt(u.LoadAt(u.i64, gv, exp_i64), u.i128);
    };
    Val* num_bound = pow10_i128(Numeric128::kMaxPrecision);
    Val* zero128 = llvm::ConstantInt::get(u.i128, 0);
    auto align_i128_pair = [&](Val* lv, Val* lsc, Val* rv,
                               Val* rsc) -> array<Val*, 4> {
      // Returns {ok_i1, aligned_l, aligned_r, common_scale_i64}.
      Val* l_ge_r = u.b.CreateICmpUGE(lsc, rsc);
      Val* common = u.Sel(l_ge_r, lsc, rsc);
      Val* diff = u.Sel(l_ge_r, u.Sub(lsc, rsc), u.Sub(rsc, lsc));
      Val* small_diff = u.Ule(diff, u.I64(18));
      auto* do_bb = u.BB(fn, "num.align");
      auto* done_bb = u.BB(fn, "num.aligned");
      auto* cur_bb = u.b.GetInsertBlock();
      CBr(u, small_diff, do_bb, done_bb);
      SetIP(u, do_bb);
      Val* fac = get_pow10_i64(diff);
      Val* target = u.Sel(l_ge_r, rv, lv);
      auto* smul = u.b.CreateCall(
          u.Intrinsic(Intr::smul_with_overflow, {u.i128}), {target, fac});
      Val* prod = u.b.CreateExtractValue(smul, 0);
      Val* ovf = u.b.CreateExtractValue(smul, 1);
      Val* al = u.Sel(l_ge_r, lv, prod);
      Val* ar = u.Sel(l_ge_r, prod, rv);
      Val* ok = u.Not(ovf);
      Br(u, done_bb);
      SetIP(u, done_bb);
      Val* ok_p = u.Phi2(u.i1, ok, do_bb, BFalse(u), cur_bb);
      Val* al_p = u.Phi2(u.i128, al, do_bb, lv, cur_bb);
      Val* ar_p = u.Phi2(u.i128, ar, do_bb, rv, cur_bb);
      return {ok_p, al_p, ar_p, common};
    };
    auto dec_to_arena = [&](const DecReg& d, Val* live) -> Val* {
      mark_arena_dirty(live);
      auto* stored = u.IfElse(
          live, "numeric_store",
          [&]() -> Val* {
            Val* hi = u.b.CreateTrunc(u.b.CreateLShr(d.i128_val, 64), u.i64);
            Val* lo = u.b.CreateTrunc(d.i128_val, u.i64);
            return call_store_numeric_parts(hi, lo, d.scale_i64);
          },
          [&] { return null_ptr; });
      runtime_failure =
          u.Or(runtime_failure, u.And(live, u.b.CreateIsNull(stored)));
      return u.b.CreatePtrToInt(stored, u.i64);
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
      if (!fused_inner_concat.empty() && fused_inner_concat[id]) {
        values.push_back({});
        continue;
      }
      if (!sources.empty() && sources[values.size()]) {
        values.push_back(passing[sources[values.size()] - 1]);
        continue;
      }
      SsaLane value;
      Val* failed = BFalse(u);
      DecReg dec{};
      optional<Proven<IntRange>> range;
      bool date_in_range = false;
      auto apply_nullif = [&] {
        // Equality determines only nullability. Preserve the original lane,
        // including its type, decimal scale and signed zero.
        auto* equal = u.And(u.Not(value.is_null), u.Ne(value.bits, u.I64(0)));
        value = values[inst.lhs].value;
        value.is_null = u.Or(value.is_null, equal);
        dec = values[inst.lhs].dec;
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
        const ValueType l_ty = program.code[inst.lhs].type;
        const ValueType r_ty =
            two_args ? program.code[inst.rhs].type : ValueType::kNull;

        // E10: inline register-resident unary/cast/promote/abs numeric ops
        // (zero stack allocas, zero helper calls, zero arena allocation).
        if (inst.kind == kUnary &&
            (inst.unary == UO::kIsNull || inst.unary == UO::kIsNotNull)) {
          value = {u.Z64(inst.unary == UO::kIsNull ? left.value.is_null
                                                   : u.Not(left.value.is_null)),
                   BFalse(u), false};
          failed = left.failed;
          note_uncaught(id, failed);
          values.push_back({value, failed, dec});
          continue;
        }
        if (inst.kind == kUnary && inst.unary == UO::kMinus &&
            l_ty == ValueType::kNumeric && left.dec.i128_val != nullptr) {
          // |unscaled| < 10^38 guarantees exact negation with zero overflow.
          Val* neg_v = u.b.CreateNeg(left.dec.i128_val);
          dec = DecReg{neg_v, left.dec.scale_i64, left.dec.static_scale,
                       nullptr, false};
          value = {u.I64(0), left.value.is_null, false};
          failed = left.failed;
          note_uncaught(id, failed);
          values.push_back({value, failed, dec});
          continue;
        }
        if (inst.kind == kCallBuiltin &&
            inst.builtin == ScalarFunctionId::kAbs && inst.arity == 1 &&
            l_ty == ValueType::kNumeric && left.dec.i128_val != nullptr) {
          Val* lv = left.dec.i128_val;
          Val* av =
              u.Sel(u.b.CreateICmpSLT(lv, zero128), u.b.CreateNeg(lv), lv);
          dec = DecReg{av, left.dec.scale_i64, left.dec.static_scale, nullptr,
                       false};
          value = {u.I64(0), left.value.is_null, false};
          failed = left.failed;
          note_uncaught(id, failed);
          values.push_back({value, failed, dec});
          continue;
        }
        if (inst.kind == kPromoteNumeric && l_ty == ValueType::kInt64) {
          Val* lo = left.value.bits;
          Val* v128 = u.b.CreateSExt(lo, u.i128);
          dec = DecReg{v128, u.I64(0), uint8_t{0}, lo, false};
          value = {u.I64(0), left.value.is_null, false};
          failed = left.failed;
          note_uncaught(id, failed);
          values.push_back({value, failed, dec});
          continue;
        }
        if ((inst.kind == kCast || inst.kind == kSafeCast) &&
            inst.predicate_result && l_ty == ValueType::kNumeric &&
            left.dec.i128_val != nullptr) {
          Val* nz = u.b.CreateICmpNE(left.dec.i128_val, zero128);
          value = {u.Z64(nz), left.value.is_null, false};
          failed = left.failed;
          note_uncaught(id, failed);
          values.push_back({value, failed, dec});
          continue;
        }
        if ((inst.kind == kCast || inst.kind == kSafeCast) &&
            inst.type == ValueType::kNumeric && l_ty == ValueType::kInt64) {
          const NumericCastSpec spec = NumericCastSpec::Decode(inst.rhs);
          const uint8_t p = spec.precision;
          const uint8_t s = spec.scale;
          const uint8_t int_digits = static_cast<uint8_t>(p - s);
          Val* x64 = left.value.bits;
          Val* x128 = u.b.CreateSExt(x64, u.i128);
          Val* valid = BTrue(u);
          if (int_digits == 0) {
            valid = u.Eq(x64, u.I64(0));
          } else if (int_digits < 20) {
            Val* mag = u.Sel(u.b.CreateICmpSLT(x128, zero128),
                             u.b.CreateNeg(x128), x128);
            valid = u.b.CreateICmpULT(mag, pow10_i128(int_digits));
          }
          Val* safe_x = u.Sel(valid, x128, zero128);
          Val* unscaled =
              s == 0 ? safe_x : u.b.CreateMul(safe_x, pow10_i128(s));
          Val* inv = u.And(u.Not(left.value.is_null), u.Not(valid));
          if (inst.kind == kSafeCast) {
            value = {u.I64(0), u.Or(left.value.is_null, inv), false};
            failed = left.failed;
          } else {
            value = {u.I64(0), left.value.is_null, false};
            failed = u.Or(left.failed, inv);
          }
          dec = DecReg{unscaled, u.I64(s), s,
                       s == 0 ? u.Sel(valid, x64, u.I64(0)) : nullptr, false};
          note_uncaught(id, failed);
          values.push_back({value, failed, dec});
          continue;
        }
        if ((inst.kind == kCast || inst.kind == kSafeCast) &&
            !inst.predicate_result && inst.type == ValueType::kDouble &&
            l_ty == ValueType::kNumeric && left.dec.i128_val != nullptr) {
          Val* d = emit_dec_to_double(left.dec,
                                      u.Or(left.value.is_null, left.failed));
          value = {u.b.CreateBitCast(d, u.i64), left.value.is_null, true};
          failed = left.failed;
          note_uncaught(id, failed);
          values.push_back({value, failed, dec});
          continue;
        }
        if (inst.kind == kBinary && inst.type == ValueType::kDouble &&
            (inst.op == BO::kAdd || inst.op == BO::kSubtract ||
             inst.op == BO::kMultiply || inst.op == BO::kDivide) &&
            ((l_ty == ValueType::kNumeric && r_ty == ValueType::kDouble &&
              left.dec.i128_val != nullptr) ||
             (l_ty == ValueType::kDouble && r_ty == ValueType::kNumeric &&
              right.dec.i128_val != nullptr))) {
          Val* en = u.Or(left.value.is_null, right.value.is_null);
          Val* skip_op = u.Or(en, child_failed);
          SsaLane dl = left.value;
          SsaLane dr = right.value;
          if (l_ty == ValueType::kNumeric) {
            Val* d = emit_dec_to_double(left.dec, skip_op);
            dl = {u.b.CreateBitCast(d, u.i64), left.value.is_null, true};
          } else {
            Val* d = emit_dec_to_double(right.dec, skip_op);
            dr = {u.b.CreateBitCast(d, u.i64), right.value.is_null, true};
          }
          Val* op_err = BFalse(u);
          value = EmitBinaryDoubleSsa(u, inst.op, dl, dr, &op_err);
          failed = u.Or(child_failed, op_err);
          note_uncaught(id, failed);
          values.push_back({value, failed, dec});
          continue;
        }
        if ((inst.kind == kBinary || inst.kind == kNullIf) &&
            LambScalar::IsComparisonPredicate(inst.op) &&
            ((l_ty == ValueType::kNumeric && r_ty == ValueType::kDouble &&
              left.dec.i128_val != nullptr) ||
             (l_ty == ValueType::kDouble && r_ty == ValueType::kNumeric &&
              right.dec.i128_val != nullptr))) {
          const bool l_dbl = (l_ty == ValueType::kDouble);
          const DecReg& ndec = l_dbl ? right.dec : left.dec;
          Val* dv = EmitLaneToF64(u, l_dbl ? left.value : right.value);
          Val* en = u.Or(left.value.is_null, right.value.is_null);
          Val* skip_cmp = u.Or(en, child_failed);
          Val* nv = emit_dec_to_double(ndec, skip_cmp);
          Val* d_nan = u.b.CreateFCmpUNO(dv, dv);
          Val* lt = u.b.CreateFCmpOLT(nv, dv);
          Val* gt = u.b.CreateFCmpOGT(nv, dv);
          Val* need_tie = u.b.CreateLogicalAnd(
              u.Not(skip_cmp),
              u.b.CreateLogicalAnd(u.Not(d_nan), u.Not(u.Or(lt, gt))));
          Val* fast_cmp = u.Sel(lt, u.I64(U64(int64_t{-1})), u.I64(1));
          BB* pre_bb = u.b.GetInsertBlock();
          BB* tie_bb = u.BB(fn, "num.cmp.tie");
          BB* join_bb = u.BB(fn, "num.cmp.j");
          CBr(u, need_tie, tie_bb, join_bb, u.UnlikelyWeights());
          SetIP(u, tie_bb);
          Val* hi = u.b.CreateTrunc(u.b.CreateLShr(ndec.i128_val, 64), u.i64);
          Val* lo = ndec.i64_val != nullptr
                        ? ndec.i64_val
                        : u.b.CreateTrunc(ndec.i128_val, u.i64);
          auto* callee = u.DeclareHelper(
              "TinylambNumericCmpDouble", u.i64,
              {u.i64, u.i64, u.i64, u.b.getDoubleTy()}, pure_no_mem, {}, {},
              /*no_sync_no_free=*/true, /*preserve_most=*/true);
          Val* tie_cmp = u.b.CreateCall(callee, {hi, lo, ndec.scale_i64, dv});
          BB* tie_end = u.b.GetInsertBlock();
          Br(u, join_bb);
          SetIP(u, join_bb);
          Val* num_vs_d = u.Phi2(u.i64, tie_cmp, tie_end, fast_cmp, pre_bb);
          Val* cmp = l_dbl ? u.b.CreateNeg(num_vs_d) : num_vs_d;
          if (LambScalar::IsDistinct(inst.op)) {
            Val* eq = u.And(u.Not(d_nan), u.Eq(cmp, u.I64(0)));
            Val* same =
                u.Sel(en, u.And(left.value.is_null, right.value.is_null), eq);
            value = {
                u.Z64(inst.op == BO::kIsNotDistinctFrom ? same : u.Not(same)),
                BFalse(u), false};
          } else {
            const auto pred = *CmpPred(inst.op);
            Val* ord = u.b.CreateICmp(pred, cmp, u.I64(0));
            Val* res_b =
                u.Sel(d_nan,
                      inst.op == BO::kNotEquals ? static_cast<Val*>(BTrue(u))
                                                : static_cast<Val*>(BFalse(u)),
                      ord);
            value = {u.Z64(res_b), en, false};
          }
          failed = child_failed;
          if (inst.kind == kNullIf) apply_nullif();
          note_uncaught(id, failed);
          values.push_back({value, failed, dec});
          continue;
        }
        if ((inst.kind == kCast || inst.kind == kSafeCast) &&
            inst.type == ValueType::kNumeric && l_ty == ValueType::kNumeric &&
            left.dec.i128_val != nullptr && left.dec.static_scale.has_value()) {
          const NumericCastSpec spec = NumericCastSpec::Decode(inst.rhs);
          if (*left.dec.static_scale == spec.scale) {
            Val* lv = left.dec.i128_val;
            Val* valid = BTrue(u);
            if (spec.precision < Numeric128::kMaxPrecision) {
              Val* mag =
                  u.Sel(u.b.CreateICmpSLT(lv, zero128), u.b.CreateNeg(lv), lv);
              valid = u.b.CreateICmpULT(mag, pow10_i128(spec.precision));
            }
            Val* inv = u.And(u.Not(left.value.is_null), u.Not(valid));
            if (inst.kind == kSafeCast) {
              value = {u.I64(0), u.Or(left.value.is_null, inv), false};
              failed = left.failed;
            } else {
              value = {u.I64(0), left.value.is_null, false};
              failed = u.Or(left.failed, inv);
            }
            dec = DecReg{lv, left.dec.scale_i64, left.dec.static_scale,
                         left.dec.i64_val, false};
            note_uncaught(id, failed);
            values.push_back({value, failed, dec});
            continue;
          }
        }

        // Lift non-predicate INT64 operand to scale-0 DecReg for mixed
        // NUMERIC <-> INT64 comparisons and arithmetic.
        auto as_dec_reg = [&](size_t op_id,
                              const Checked& ch) -> optional<DecReg> {
          const auto& op_inst = program.code[op_id];
          if (op_inst.type == ValueType::kNumeric) {
            if (ch.dec.i128_val != nullptr) return ch.dec;
            return std::nullopt;
          }
          if (op_inst.type == ValueType::kInt64 &&
              !LambScalar::Predicate(op_inst)) {
            return DecReg{u.b.CreateSExt(ch.value.bits, u.i128), u.I64(0),
                          uint8_t{0}, ch.value.bits, false};
          }
          return std::nullopt;
        };
        const bool is_num_bin = (inst.kind == kBinary || inst.kind == kNullIf);
        const bool is_num_cmp =
            is_num_bin && LambScalar::IsComparisonPredicate(inst.op);
        const bool is_num_arith =
            inst.kind == kBinary && inst.type == ValueType::kNumeric &&
            (inst.op == BO::kAdd || inst.op == BO::kSubtract ||
             inst.op == BO::kMultiply);
        optional<DecReg> ldec = (is_num_cmp || is_num_arith)
                                    ? as_dec_reg(inst.lhs, left)
                                    : std::nullopt;
        optional<DecReg> rdec = (is_num_cmp || is_num_arith)
                                    ? as_dec_reg(inst.rhs, right)
                                    : std::nullopt;
        if (ldec.has_value() && rdec.has_value()) {
          auto* missing_lr = u.Or(left.value.is_null, right.value.is_null);
          // Subcase 1: both operands have compile-time known static_scale.
          if (ldec->static_scale.has_value() &&
              rdec->static_scale.has_value()) {
            const uint8_t lsc = *ldec->static_scale;
            const uint8_t rsc = *rdec->static_scale;
            const uint8_t common_sc = std::max(lsc, rsc);
            const uint8_t diff = lsc >= rsc ? static_cast<uint8_t>(lsc - rsc)
                                            : static_cast<uint8_t>(rsc - lsc);
            const bool small_fits_i64 =
                diff == 0 || (lsc < rsc ? ldec->i64_val != nullptr
                                        : rdec->i64_val != nullptr);
            if (is_num_cmp && (diff == 0 || (diff <= 18 && small_fits_i64))) {
              const BO cmp_op =
                  LambScalar::IsDistinct(inst.op) ? BO::kEquals : inst.op;
              Val* c_i1 = nullptr;
              if (diff == 0 && ldec->i64_val && rdec->i64_val) {
                c_i1 = u.b.CreateICmp(*CmpPred(cmp_op), ldec->i64_val,
                                      rdec->i64_val);
              } else {
                Val* al = lsc < rsc
                              ? u.b.CreateMul(ldec->i128_val, pow10_i128(diff))
                              : ldec->i128_val;
                Val* ar = rsc < lsc
                              ? u.b.CreateMul(rdec->i128_val, pow10_i128(diff))
                              : rdec->i128_val;
                c_i1 = u.b.CreateICmp(*CmpPred(cmp_op), al, ar);
              }
              failed = child_failed;
              if (LambScalar::IsDistinct(inst.op)) {
                value =
                    EmitDistinctSsa(u, inst.op, left.value, right.value, c_i1);
              } else {
                value = {u.Z64(c_i1), missing_lr, false};
              }
              if (inst.kind == kNullIf) apply_nullif();
              note_uncaught(id, failed);
              values.push_back({value, failed, dec});
              continue;
            }
            if (is_num_arith &&
                (inst.op == BO::kAdd || inst.op == BO::kSubtract) &&
                ldec->i64_val != nullptr && rdec->i64_val != nullptr &&
                lsc <= Numeric128::kMaxNumericScale &&
                rsc <= Numeric128::kMaxNumericScale) {
              // |x|,|y| <= 2^63 and diff <= 9 => |al +- ar| <= 1.85e28 < 10^38.
              Val* al = lsc < rsc
                            ? u.b.CreateMul(ldec->i128_val, pow10_i128(diff))
                            : ldec->i128_val;
              Val* ar = rsc < lsc
                            ? u.b.CreateMul(rdec->i128_val, pow10_i128(diff))
                            : rdec->i128_val;
              Val* sum = inst.op == BO::kAdd ? u.b.CreateAdd(al, ar)
                                             : u.b.CreateSub(al, ar);
              dec = DecReg{sum, u.I64(common_sc), common_sc, nullptr, false};
              value = {u.I64(0), missing_lr, false};
              failed = child_failed;
              note_uncaught(id, failed);
              values.push_back({value, failed, dec});
              continue;
            }
            if (is_num_arith && inst.op == BO::kMultiply &&
                ldec->i64_val != nullptr && rdec->i64_val != nullptr &&
                static_cast<unsigned>(lsc) + rsc <= Numeric128::kMaxScale) {
              // |x|*|y| <= 2^126 ~= 8.507e37 < 10^38; sum_sc <= 38 exact.
              const auto sum_sc = static_cast<uint8_t>(lsc + rsc);
              Val* prod = u.b.CreateMul(ldec->i128_val, rdec->i128_val);
              dec = DecReg{prod, u.I64(sum_sc), sum_sc, nullptr, false};
              value = {u.I64(0), missing_lr, false};
              failed = child_failed;
              note_uncaught(id, failed);
              values.push_back({value, failed, dec});
              continue;
            }
          }

          // Subcase 2: register-resident fast path with cold helper fallback
          // (no stack allocas on the fast path; NULL lanes skip both paths).
          auto* active = call_active(missing_lr, child_failed);
          auto* skip_bb = u.b.GetInsertBlock();
          auto* fast_bb = u.BB(fn, "num.fast");
          auto* fb_bb = u.BB(fn, "num.fb");
          auto* join_bb = u.BB(fn, "num.join");
          CBr(u, active, fast_bb, join_bb);

          SetIP(u, fast_bb);
          Val* lv = ldec->i128_val;
          Val* lsc = ldec->scale_i64;
          Val* rv = rdec->i128_val;
          Val* rsc = rdec->scale_i64;
          Val* fast_ok = BFalse(u);
          Val* fast_bits = u.I64(0);
          Val* fast_v128 = zero128;
          Val* fast_sc = u.I64(0);
          auto align_regs = [&]() -> array<Val*, 4> {
            if (ldec->static_scale.has_value() &&
                rdec->static_scale.has_value()) {
              const uint8_t ls = *ldec->static_scale;
              const uint8_t rs = *rdec->static_scale;
              const uint8_t cs = std::max(ls, rs);
              const uint8_t d = ls >= rs ? static_cast<uint8_t>(ls - rs)
                                         : static_cast<uint8_t>(rs - ls);
              if (d == 0) return {BTrue(u), lv, rv, u.I64(cs)};
              if (d <= 18) {
                const bool l_small = ls < rs;
                Val* target = l_small ? lv : rv;
                auto* smul = u.b.CreateCall(
                    u.Intrinsic(Intr::smul_with_overflow, {u.i128}),
                    {target, pow10_i128(d)});
                Val* prod = u.b.CreateExtractValue(smul, 0);
                Val* ovf = u.b.CreateExtractValue(smul, 1);
                return {u.Not(ovf), l_small ? prod : lv, l_small ? rv : prod,
                        u.I64(cs)};
              }
              return {BFalse(u), lv, rv, u.I64(cs)};
            }
            return align_i128_pair(lv, lsc, rv, rsc);
          };
          if (is_num_cmp) {
            const auto [al_ok, al, ar, _] = align_regs();
            const BO cmp_op =
                LambScalar::IsDistinct(inst.op) ? BO::kEquals : inst.op;
            fast_ok = al_ok;
            fast_bits = u.Z64(u.b.CreateICmp(*CmpPred(cmp_op), al, ar));
          } else if (inst.op == BO::kAdd || inst.op == BO::kSubtract) {
            const auto [al_ok, al, ar, common] = align_regs();
            auto* ovf_call = u.b.CreateCall(
                u.Intrinsic(inst.op == BO::kAdd ? Intr::sadd_with_overflow
                                                : Intr::ssub_with_overflow,
                            {u.i128}),
                {al, ar});
            Val* sum = u.b.CreateExtractValue(ovf_call, 0);
            Val* ovf = u.b.CreateExtractValue(ovf_call, 1);
            Val* mag =
                u.Sel(u.b.CreateICmpSLT(sum, zero128), u.b.CreateNeg(sum), sum);
            fast_ok = u.And(
                al_ok, u.And(u.Not(ovf), u.b.CreateICmpULT(mag, num_bound)));
            fast_v128 = sum;
            fast_sc = common;
          } else {
            // kMultiply: exact when sum_sc <= 38 and |prod| < 10^38; overflow
            // or scale > 38 falls back to TinylambNumericOpRegsArith
            // (256-bit round, register-ABI inputs with zero stack allocas).
            Val* sum_sc = u.Add(lsc, rsc);
            Val* sc_ok = u.Ule(sum_sc, u.I64(Numeric128::kMaxScale));
            auto* smul = u.b.CreateCall(
                u.Intrinsic(Intr::smul_with_overflow, {u.i128}), {lv, rv});
            Val* prod = u.b.CreateExtractValue(smul, 0);
            Val* ovf = u.b.CreateExtractValue(smul, 1);
            Val* mag = u.Sel(u.b.CreateICmpSLT(prod, zero128),
                             u.b.CreateNeg(prod), prod);
            fast_ok = u.And(
                sc_ok, u.And(u.Not(ovf), u.b.CreateICmpULT(mag, num_bound)));
            fast_v128 = prod;
            fast_sc = sum_sc;
          }
          BB* fast_end = u.b.GetInsertBlock();
          CBr(u, fast_ok, join_bb, fb_bb, u.LikelyWeights());

          SetIP(u, fb_bb);
          const auto [l_hi, l_lo, l_sc6] = unpack_dec_args(*ldec);
          const auto [r_hi, r_lo, r_sc6] = unpack_dec_args(*rdec);
          const BO fb_op = (is_num_cmp && LambScalar::IsDistinct(inst.op))
                               ? BO::kEquals
                               : inst.op;
          const auto opcode = static_cast<uint32_t>(fb_op);
          const auto kind = inst.kind == kNullIf ? kBinary : inst.kind;
          const auto tags = static_cast<uint32_t>(kind) | (opcode << 8);
          const auto signature =
              FixedSignature(
                  ValueType::kNumeric, ValueType::kNumeric,
                  inst.kind == kNullIf ? ValueType::kInt64 : inst.type) |
              (inst.predicate_result ? kPredicateCast : 0U);
          // fb_bb is reached only when `active` holds (both operands non-NULL).
          const uint64_t base_meta =
              uint64_t{tags & 0xffffu} | (uint64_t{signature} << 32);
          Val* reg_meta = u.Or(u.I64(base_meta), u.Or(u.Shl(l_sc6, u.I64(16)),
                                                      u.Shl(r_sc6, u.I64(26))));
          Val* fb_bits = u.I64(0);
          Val* fb_code = u.I64(0);
          Val* fb_v128 = zero128;
          Val* fb_sc = u.I64(0);
          if (is_num_arith) {
            auto* callee =
                u.DeclareHelper("TinylambNumericOpRegsArith", ptr_res_ty,
                                {u.i64, u.i64, u.i64, u.i64, u.i64, u.ptr},
                                arena_alloc_mem, {}, {5}, false, true);
            auto* call = u.b.CreateCall(
                callee, {reg_meta, l_hi, l_lo, r_hi, r_lo, arena_val});
            TagAlias(call, nullptr, all_out_md);
            Val* fb_ptr = u.b.CreateExtractValue(call, 0);
            fb_code = u.b.CreateExtractValue(call, 1);
            BB* fb_call_bb = u.b.GetInsertBlock();
            BB* fb_ok_bb = u.BB(fn, "num.fb.ok");
            BB* fb_done_bb = u.BB(fn, "num.fb.d");
            CBr(u, u.And(u.Eq(fb_code, u.I64(0)), u.b.CreateIsNotNull(fb_ptr)),
                fb_ok_bb, fb_done_bb, u.LikelyWeights());
            SetIP(u, fb_ok_bb);
            const auto [rv128, rsc64] = load_num128(fb_ptr);
            Br(u, fb_done_bb);
            SetIP(u, fb_done_bb);
            fb_v128 = u.Phi2(u.i128, rv128, fb_ok_bb, zero128, fb_call_bb);
            fb_sc = u.Phi2(u.i64, rsc64, fb_ok_bb, u.I64(0), fb_call_bb);
          } else {
            auto* callee =
                u.DeclareHelper("TinylambNumericOpRegs", word_res_ty,
                                {u.i64, u.i64, u.i64, u.i64, u.i64, u.ptr},
                                numeric_ptr_mem, {}, {5}, false, true);
            auto* call = u.b.CreateCall(
                callee, {reg_meta, l_hi, l_lo, r_hi, r_lo, arena_val});
            TagAlias(call, nullptr, all_out_md);
            fb_bits = u.b.CreateExtractValue(call, 0);
            fb_code = u.b.CreateExtractValue(call, 1);
          }
          BB* fb_end = u.b.GetInsertBlock();
          Br(u, join_bb);

          SetIP(u, join_bb);
          auto* b_phi = u.b.CreatePHI(u.i64, 3, "num.bits");
          auto* c_phi = u.b.CreatePHI(u.i64, 3, "num.code");
          b_phi->addIncoming(u.I64(0), skip_bb);
          c_phi->addIncoming(u.I64(3), skip_bb);
          b_phi->addIncoming(fast_bits, fast_end);
          c_phi->addIncoming(u.I64(0), fast_end);
          b_phi->addIncoming(fb_bits, fb_end);
          c_phi->addIncoming(fb_code, fb_end);
          if (is_num_arith) {
            auto* dirty_phi = u.b.CreatePHI(u.i1, 3, "num.dirty");
            dirty_phi->addIncoming(BFalse(u), skip_bb);
            dirty_phi->addIncoming(BFalse(u), fast_end);
            dirty_phi->addIncoming(BTrue(u), fb_end);
            auto* v_phi = u.b.CreatePHI(u.i128, 3, "num.v");
            auto* s_phi = u.b.CreatePHI(u.i64, 3, "num.sc");
            v_phi->addIncoming(zero128, skip_bb);
            s_phi->addIncoming(u.I64(0), skip_bb);
            v_phi->addIncoming(fast_v128, fast_end);
            s_phi->addIncoming(fast_sc, fast_end);
            v_phi->addIncoming(fb_v128, fb_end);
            s_phi->addIncoming(fb_sc, fb_end);
            mark_arena_dirty(dirty_phi);
            dec = DecReg{v_phi, s_phi, std::nullopt, nullptr, false};
          }

          runtime_failure = u.Or(runtime_failure, u.Eq(c_phi, u.I64(2)));
          failed = u.Or(child_failed, u.Eq(c_phi, u.I64(1)));
          value = {b_phi, u.Eq(c_phi, u.I64(3)), false};
          if (is_num_cmp && LambScalar::IsDistinct(inst.op)) {
            value = EmitDistinctSsa(u, inst.op, left.value, right.value,
                                    u.Eq(b_phi, u.I64(1)));
          }
          if (inst.kind == kNullIf) apply_nullif();
          note_uncaught(id, failed);
          values.push_back({value, failed, dec});
          continue;
        }
        const auto opcode =
            LambScalar::IsCast(inst.kind) ? inst.rhs
            : inst.kind == kCallBuiltin   ? static_cast<uint32_t>(inst.builtin)
            : inst.kind == kUnary         ? static_cast<uint32_t>(inst.unary)
                                          : static_cast<uint32_t>(inst.op);
        const auto kind = inst.kind == kNullIf ? kBinary : inst.kind;
        const auto tags = static_cast<uint32_t>(kind) | (opcode << 8);
        const auto signature =
            FixedSignature(
                l_ty, two_args ? r_ty : ValueType::kNull,
                inst.kind == kNullIf ? ValueType::kInt64 : inst.type) |
            (inst.predicate_result ? kPredicateCast : 0U);
        const bool allocates_numeric =
            inst.kind != kNullIf && inst.type == ValueType::kNumeric;
        auto* active = call_active(BFalse(u), child_failed);
        if (allocates_numeric) mark_arena_dirty(active);
        auto* res = u.IfElse(
            active, "numeric_op",
            [&]() -> Val* {
              const bool lhs_in_arena =
                  l_ty == ValueType::kNumeric &&
                  (left.dec.in_arena || left.dec.i128_val == nullptr);
              const bool rhs_in_arena =
                  two_args && r_ty == ValueType::kNumeric &&
                  (right.dec.in_arena || right.dec.i128_val == nullptr);
              if (!lhs_in_arena && !rhs_in_arena) {
                Val* l_hi = u.I64(0);
                Val* l_lo = left.value.bits;
                Val* l_sc6 = u.I64(0);
                if (l_ty == ValueType::kNumeric) {
                  std::tie(l_hi, l_lo, l_sc6) = unpack_dec_args(left.dec);
                }
                Val* r_hi = u.I64(0);
                Val* r_lo = two_args ? right.value.bits : u.I64(0);
                Val* r_sc6 = u.I64(0);
                if (two_args && r_ty == ValueType::kNumeric) {
                  std::tie(r_hi, r_lo, r_sc6) = unpack_dec_args(right.dec);
                }
                const uint64_t base_meta =
                    uint64_t{tags & 0xffffu} | (uint64_t{signature} << 32);
                Val* reg_meta = u.Or(
                    u.I64(base_meta),
                    u.Or(u.Shl(l_sc6, u.I64(16)),
                         u.Or(u.Shl(r_sc6, u.I64(26)),
                              u.Or(u.Shl(u.Z64(left.value.is_null), u.I64(24)),
                                   u.Shl(u.Z64(right.value.is_null),
                                         u.I64(25))))));
                if (allocates_numeric) {
                  auto* callee = u.DeclareHelper(
                      "TinylambNumericOpRegsArith", ptr_res_ty,
                      {u.i64, u.i64, u.i64, u.i64, u.i64, u.ptr},
                      arena_alloc_mem, {}, {5}, false, true);
                  auto* call = u.b.CreateCall(
                      callee, {reg_meta, l_hi, l_lo, r_hi, r_lo, arena_val});
                  TagAlias(call, nullptr, all_out_md);
                  Val* p_bits = u.b.CreatePtrToInt(
                      u.b.CreateExtractValue(call, 0), u.i64);
                  Val* rc = u.b.CreateExtractValue(call, 1);
                  return u.b.CreateInsertValue(
                      u.b.CreateInsertValue(llvm::PoisonValue::get(word_res_ty),
                                            p_bits, 0),
                      rc, 1);
                }
                auto* callee =
                    u.DeclareHelper("TinylambNumericOpRegs", word_res_ty,
                                    {u.i64, u.i64, u.i64, u.i64, u.i64, u.ptr},
                                    numeric_ptr_mem, {}, {5}, false, true);
                auto* call = u.b.CreateCall(
                    callee, {reg_meta, l_hi, l_lo, r_hi, r_lo, arena_val});
                TagAlias(call, nullptr, all_out_md);
                return call;
              }
              Val* lhs_word = left.value.bits;
              if (l_ty == ValueType::kNumeric && !left.dec.in_arena &&
                  left.dec.i128_val != nullptr) {
                Val* slot = get_cold_lhs();
                materialize_dec(left.dec, slot);
                lhs_word = u.b.CreatePtrToInt(slot, u.i64);
              }
              Val* rhs_word = right.value.bits;
              if (two_args && r_ty == ValueType::kNumeric &&
                  !right.dec.in_arena && right.dec.i128_val != nullptr) {
                Val* slot = get_cold_rhs();
                materialize_dec(right.dec, slot);
                rhs_word = u.b.CreatePtrToInt(slot, u.i64);
              }
              const auto op_mem =
                  allocates_numeric ? arena_alloc_mem : numeric_ptr_mem;
              auto* callee = u.DeclareHelper(
                  "TinylambNumericOp", word_res_ty,
                  {u.i32, u.i32, u.i64, u.i64, u.i64, u.i64, u.ptr}, op_mem, {},
                  {6}, false, true);
              auto* call = u.b.CreateCall(
                  callee, {u.I32(tags), u.I32(signature), lhs_word, rhs_word,
                           u.Z64(left.value.is_null),
                           u.Z64(right.value.is_null), arena_val});
              if (!allocates_numeric) call->setMemoryEffects(numeric_ptr_mem);
              TagAlias(call, nullptr, all_out_md);
              return call;
            },
            [&] { return word_res_const(3); });
        auto* code = u.b.CreateExtractValue(res, 1);
        runtime_failure = u.Or(runtime_failure, u.Eq(code, u.I64(2)));
        failed = u.Or(child_failed, u.Eq(code, u.I64(1)));
        value = {u.b.CreateExtractValue(res, 0), u.Eq(code, u.I64(3)),
                 inst.type == ValueType::kDouble};
        dec.in_arena = allocates_numeric;
        if (inst.kind == kNullIf) apply_nullif();
        note_uncaught(id, failed);
        values.push_back({value, failed, dec});
        continue;
      }
      switch (inst.kind) {
        case kInput: {
          if (decoded) {
            value = decoded[input_columns[inst.lhs]];
            break;
          }
          const auto& in_col = cols[inst.lhs];
          Val* data = in_col.data;
          Val* bitmap = in_col.bitmap;
          if (data == nullptr && in_col.inputs_base != nullptr) {
            const uint64_t base_slot = uint64_t{in_col.col_idx} * 2;
            data = load_in(u.ptr, in_col.inputs_base, u.I64(base_slot));
            if (!assume_nonnull) {
              bitmap = load_in(u.ptr, in_col.inputs_base, u.I64(base_slot + 1));
            }
          }
          Val* hoisted_bm_word = nullptr;
          if (!assume_nonnull && !blk_bm_words.empty()) {
            for (const auto& [bm, word] : blk_bm_words) {
              if (bm == bitmap) {
                hoisted_bm_word = word;
                break;
              }
            }
          }
          Val* missing =
              assume_nonnull
                  ? static_cast<Val*>(BFalse(u))
                  : (hoisted_bm_word != nullptr
                         ? u.b.CreateTrunc(
                               u.b.CreateLShr(
                                   hoisted_bm_word,
                                   u.b.CreateAnd(physical, u.I64(63))),
                               u.i1)
                         : u.IfElse(
                               u.b.CreateIsNull(bitmap), "nulls",
                               [&] { return BFalse(u); },
                               [&] {
                                 return IsNull(bitmap, physical, in_scope_md,
                                               all_out_md, dense_inbounds);
                               }));
          if (inst.type == ValueType::kNumeric) {
            const auto& col = cols[inst.lhs];
            if (col.decimal.layout == DecimalLayout::kNone) {
              auto [lane, dreg] = read_numeric_leaf(data, physical, missing);
              value = lane;
              dec = dreg;
            } else if (col.decimal.layout == DecimalLayout::kDec64) {
              Val* lo = nullptr;
              if (assume_nonnull) {
                lo = load_in(u.i64, data, physical, dense_inbounds);
              } else {
                auto* active = call_active(missing, BFalse(u));
                lo = u.IfElse(
                    active, "dec64.ld",
                    [&]() -> Val* {
                      return load_in(u.i64, data, physical, dense_inbounds);
                    },
                    [&] { return u.I64(0); });
              }
              dec = DecReg{u.b.CreateSExt(lo, u.i128), u.I64(col.decimal.scale),
                           col.decimal.scale, lo, false};
              value = {u.I64(0), missing, false};
            } else {
              // Decimal128Bits is {lo @0, hi @8}; load straight to i128.
              Val* v128 = nullptr;
              if (assume_nonnull) {
                Val* base_idx = u.Shl(physical, u.I64(1));
                Val* lo = load_in(u.i64, data, base_idx, dense_inbounds);
                Val* hi = load_in(u.i64, data, u.Or(base_idx, u.I64(1)),
                                  dense_inbounds);
                v128 =
                    u.b.CreateOr(u.b.CreateShl(u.b.CreateZExt(hi, u.i128), 64),
                                 u.b.CreateZExt(lo, u.i128));
              } else {
                auto* active = call_active(missing, BFalse(u));
                v128 = u.IfElse(
                    active, "dec128.ld",
                    [&]() -> Val* {
                      Val* base_idx = u.Shl(physical, u.I64(1));
                      Val* lo = load_in(u.i64, data, base_idx, dense_inbounds);
                      Val* hi = load_in(u.i64, data, u.Or(base_idx, u.I64(1)),
                                        dense_inbounds);
                      return u.b.CreateOr(
                          u.b.CreateShl(u.b.CreateZExt(hi, u.i128), 64),
                          u.b.CreateZExt(lo, u.i128));
                    },
                    [&] { return zero128; });
              }
              dec = DecReg{v128, u.I64(col.decimal.scale), col.decimal.scale,
                           nullptr, false};
              value = {u.I64(0), missing, false};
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
              const auto hi =
                  std::bit_cast<uint64_t>(program.imm_words[inst.lhs]);
              const auto lo =
                  std::bit_cast<uint64_t>(program.imm_words[inst.lhs + 1]);
              const auto sc =
                  static_cast<uint8_t>(program.imm_words[inst.lhs + 2]);
              Val* v128 =
                  llvm::ConstantInt::get(u.i128, llvm::APInt(128, {lo, hi}));
              const bool fits64 =
                  static_cast<int64_t>(hi) ==
                  (static_cast<int64_t>(lo) < 0 ? int64_t{-1} : int64_t{0});
              dec = DecReg{v128, u.I64(sc), sc, fits64 ? u.I64(lo) : nullptr,
                           false};
              value = {u.I64(0), BFalse(u), false};
              break;
            }
            auto* active = call_active(BFalse(u), BFalse(u));
            Val* v128 = zero128;
            Val* sc = u.I64(0);
            Val* bad_active = BFalse(u);
            if (id < hoisted_num_lits.size() &&
                hoisted_num_lits[id].i128_val != nullptr) {
              v128 = hoisted_num_lits[id].i128_val;
              sc = hoisted_num_lits[id].scale_i64;
              bad_active = u.And(active, hoisted_num_lits[id].bad_scale);
            } else {
              auto* cur_bb = u.b.GetInsertBlock();
              auto* ld_bb = u.BB(fn, "numeric_lit");
              auto* done_bb = u.BB(fn, "numeric_lit.m");
              CBr(u, active, ld_bb, done_bb);
              SetIP(u, ld_bb);
              auto* offset = load_in(u.i64, literals, u.I64(inst.lhs));
              auto* body = Gep(u, u.i64, literals, offset);
              auto* hi = load_in(u.i64, body, u.I64(0));
              auto* lo = load_in(u.i64, body, u.I64(1));
              auto* sc_ld = load_in(u.i64, body, u.I64(2));
              Val* v_ld =
                  u.b.CreateOr(u.b.CreateShl(u.b.CreateZExt(hi, u.i128), 64),
                               u.b.CreateZExt(lo, u.i128));
              Val* bad_ld = u.Ult(u.I64(Numeric128::kMaxScale), sc_ld);
              Br(u, done_bb);
              SetIP(u, done_bb);
              v128 = u.Phi2(u.i128, v_ld, ld_bb, zero128, cur_bb);
              sc = u.Phi2(u.i64, sc_ld, ld_bb, u.I64(0), cur_bb);
              bad_active = u.Phi2(u.i1, bad_ld, ld_bb, BFalse(u), cur_bb);
            }
            // Record kCorrupt on arena only when a bad-scale slot is active.
            auto* bad_bb = u.BB(fn, "numeric_lit.bad");
            auto* cont_bb = u.BB(fn, "numeric_lit.ok");
            CBr(u, bad_active, bad_bb, cont_bb, u.UnlikelyWeights());
            SetIP(u, bad_bb);
            (void)call_store_numeric_parts(u.I64(0), u.I64(0), u.I64(0xFF));
            Br(u, cont_bb);
            SetIP(u, cont_bb);
            runtime_failure = u.Or(runtime_failure, bad_active);
            dec = DecReg{v128, sc, std::nullopt, nullptr, false};
            value = {u.I64(0), bad_active, false};
            break;
          }
          if (LambScalar::SliceInput(inst.type)) {
            Val* body = is_imm ? imm_str_globals[id]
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
                        arena_alloc_mem, {1}, {0}, false, true);
                    auto* call =
                        u.b.CreateCall(callee, {arena_val, value.bits});
                    TagAlias(call, nullptr, all_out_md);
                    return call;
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
          if (inst.type == ValueType::kNumeric) {
            dec = DecReg{zero128, u.I64(0), uint8_t{0}, u.I64(0), false};
          }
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
                  const auto cast_mem = allocates_numeric
                                            ? arena_alloc_errno_mem
                                            : write_arg_read_other_mem;
                  auto* callee =
                      u.DeclareHelper("TinylambCastScalarText", word_res_ty,
                                      {u.ptr, u.i32, u.i32, u.ptr}, cast_mem,
                                      {0}, {0, 3}, false, true);
                  auto* call = u.b.CreateCall(
                      callee,
                      {arg.bits, u.I32(raw_literal(inst.lhs)),
                       u.I32(static_cast<uint32_t>(inst.type) |
                             (inst.rhs << 8) |
                             (inst.predicate_result ? kPredicateCast : 0U)),
                       arena_val});
                  if (!allocates_numeric) {
                    call->setMemoryEffects(write_arg_read_other_mem);
                  }
                  TagAlias(call, nullptr, all_out_md);
                  return call;
                },
                [&] { return word_res_const(0); });
            auto* code = u.b.CreateExtractValue(res, 1);
            runtime_failure = u.Or(runtime_failure, u.Eq(code, u.I64(2)));
            auto* invalid = u.Eq(code, u.I64(1));
            value = {u.b.CreateExtractValue(res, 0),
                     u.Or(arg.is_null, u.Eq(code, u.I64(3))),
                     inst.type == ValueType::kDouble};
            if (allocates_numeric) dec.in_arena = true;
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
            if (program.code[inst.lhs].type == ValueType::kTime) {
              Val* nn = u.Not(arg.value.is_null);
              Val* oob = u.Or(u.Slt(arg.value.bits, u.I64(U64(kTimeMinNanos))),
                              u.Sgt(arg.value.bits, u.I64(U64(kTimeMaxNanos))));
              Val* safe_ns =
                  u.Sel(u.Or(arg.value.is_null, oob), u.I64(0), arg.value.bits);
              value = {
                  EmitTimePartMulhi(u, safe_ns, inst.builtin, /*vec_width=*/0),
                  arg.value.is_null, false};
              failed = u.Or(arg.failed, u.And(nn, oob));
              break;
            }
            // E13 + E17: reuse cached Neri-Schneider civil_from_days across
            // multiple EXTRACTs on the same DATE SSA value within one mask.
            using enum ScalarFunctionId;
            const bool cacheable =
                inst.builtin == kExtractYear || inst.builtin == kExtractMonth ||
                inst.builtin == kExtractDay ||
                inst.builtin == kExtractQuarter ||
                inst.builtin == kExtractDayofyear ||
                inst.builtin == kExtractDayofweek ||
                inst.builtin == kExtractWeekday || inst.builtin == kExtractWeek;
            if (cacheable) {
              const uint64_t ckey =
                  (static_cast<uint64_t>(program.MaskOf(id)) << 32U) | inst.lhs;
              auto [it, fresh] = civil_cache.try_emplace(ckey);
              if (fresh) {
                Val* oob =
                    u.Or(u.Slt(arg.value.bits, u.I64(U64(kDateMinDays))),
                         u.Sgt(arg.value.bits, u.I64(U64(kDateMaxDays))));
                Val* safe = u.Sel(u.Or(arg.value.is_null, oob), u.I64(0),
                                  arg.value.bits);
                const CivilPartsIr cp =
                    EmitNeriSchneiderCivil(u, safe, /*vec_width=*/0);
                Val* wd3 = EmitWeekdayMulhi(u, safe, 3U, /*vec_width=*/0);
                Val* wd4 = EmitWeekdayMulhi(u, safe, 4U, /*vec_width=*/0);
                it->second =
                    CivilDateIr{oob, cp.y, cp.m, cp.d, cp.q, cp.ord, wd3, wd4};
              }
              const CivilDateIr& cv = it->second;
              failed =
                  u.Or(arg.failed, u.And(u.Not(arg.value.is_null), cv.oob));
              Val* out_v = nullptr;
              switch (inst.builtin) {
                case kExtractYear:
                  out_v = cv.y;
                  break;
                case kExtractMonth:
                  out_v = cv.m;
                  break;
                case kExtractDay:
                  out_v = cv.d;
                  break;
                case kExtractQuarter:
                  out_v = cv.q;
                  break;
                case kExtractDayofyear:
                  out_v = u.Add(cv.doy, u.I64(1));
                  break;
                case kExtractDayofweek:
                  out_v = u.Add(cv.weekday4, u.I64(1));
                  break;
                case kExtractWeekday:
                  out_v = u.Add(cv.weekday3, u.I64(1));
                  break;
                default:
                  out_v = EmitDiv7Small(
                      u, u.Sub(u.Add(cv.doy, u.I64(7)), cv.weekday4),
                      /*vec_width=*/0);
                  break;
              }
              value = {out_v, arg.value.is_null, false};
              break;
            }
            // Pure integer mulhi arithmetic on safe day counts.
            value = EmitExtractDatePartSsa(u, inst.builtin, arg.value, &failed);
            failed = u.Or(arg.failed, failed);
            break;
          }
          if (inst.builtin == ScalarFunctionId::kUnixDate &&
              program.code[inst.lhs].type == ValueType::kDate) {
            value = {arg.value.bits, arg.value.is_null, false};
            failed = arg.failed;
            break;
          }
          if (inst.builtin == ScalarFunctionId::kDateFromUnixDate &&
              program.code[inst.lhs].type == ValueType::kInt64) {
            Val* nn = u.Not(arg.value.is_null);
            Val* oob = u.Or(u.Slt(arg.value.bits, u.I64(U64(kDateMinDays))),
                            u.Sgt(arg.value.bits, u.I64(U64(kDateMaxDays))));
            Val* safe =
                u.Sel(u.Or(arg.value.is_null, oob), u.I64(0), arg.value.bits);
            value = {safe, arg.value.is_null, false};
            failed = u.Or(arg.failed, u.And(nn, oob));
            break;
          }
          const uint32_t arg1_id =
              inst.arity >= 2 ? program.CallArg(id, 1) : 0U;
          const uint32_t arg2_id =
              inst.arity == 3 ? program.CallArg(id, 2) : 0U;
          // E12: fuse single-use CONCAT(CONCAT(a, b), c) into TinylambConcat3.
          if (!fused_inner_concat.empty() &&
              inst.builtin == ScalarFunctionId::kConcat && inst.arity == 2 &&
              fused_inner_concat[inst.lhs]) {
            const auto& inner_c = program.code[inst.lhs];
            const auto& a = values[inner_c.lhs];
            const auto& b = values[inner_c.rhs];
            const auto& c = values[arg1_id];
            auto* miss3 =
                u.Or(a.value.is_null, u.Or(b.value.is_null, c.value.is_null));
            auto* fail3 = u.Or(a.failed, u.Or(b.failed, c.failed));
            auto* act3 = call_active(miss3, fail3);
            mark_arena_dirty(act3);
            const unsigned flags3 = (raw_literal(inner_c.lhs) ? 1U : 0U) |
                                    (raw_literal(inner_c.rhs) ? 2U : 0U) |
                                    (raw_literal(arg1_id) ? 4U : 0U);
            auto* res3 = u.IfElse(
                act3, "concat3",
                [&]() -> Val* {
                  auto* callee = u.DeclareHelper(
                      "TinylambConcat3", ptr_res_ty,
                      {u.ptr, u.i32, u.ptr, u.ptr, u.ptr}, arena_alloc_mem,
                      {2, 3, 4}, {0}, false, true);
                  auto* call = u.b.CreateCall(
                      callee, {arena_val, u.I32(flags3), a.value.bits,
                               b.value.bits, c.value.bits});
                  TagAlias(call, nullptr, all_out_md);
                  return call;
                },
                [&] { return ptr_res_const(3); });
            auto* code3 = u.b.CreateExtractValue(res3, 1);
            runtime_failure = u.Or(runtime_failure, u.Eq(code3, u.I64(2)));
            failed = u.Or(fail3, u.Eq(code3, u.I64(1)));
            auto* absent3 = u.Ne(code3, u.I64(0));
            value = {u.Sel(absent3, null_ptr, u.b.CreateExtractValue(res3, 0)),
                     absent3};
            break;
          }
          // E12: direct N-ary CONCAT (arity >= 3) via TinylambConcat3 (0
          // allocas) or TinylambConcatN (single entry-block ptr array).
          if (inst.builtin == ScalarFunctionId::kConcat && inst.arity >= 3) {
            Val* miss_n = arg.value.is_null;
            Val* fail_n = arg.failed;
            for (uint8_t k = 1; k < inst.arity; ++k) {
              const auto& ak = values[program.CallArg(id, k)];
              miss_n = u.Or(miss_n, ak.value.is_null);
              fail_n = u.Or(fail_n, ak.failed);
            }
            auto* act_n = call_active(miss_n, fail_n);
            mark_arena_dirty(act_n);
            auto* res_n = u.IfElse(
                act_n, "concat_n",
                [&]() -> Val* {
                  if (inst.arity == 3) {
                    const unsigned flags3 = (raw_literal(inst.lhs) ? 1U : 0U) |
                                            (raw_literal(arg1_id) ? 2U : 0U) |
                                            (raw_literal(arg2_id) ? 4U : 0U);
                    auto* callee = u.DeclareHelper(
                        "TinylambConcat3", ptr_res_ty,
                        {u.ptr, u.i32, u.ptr, u.ptr, u.ptr}, arena_alloc_mem,
                        {2, 3, 4}, {0}, false, true);
                    auto* call = u.b.CreateCall(
                        callee, {arena_val, u.I32(flags3), arg.value.bits,
                                 values[arg1_id].value.bits,
                                 values[arg2_id].value.bits});
                    TagAlias(call, nullptr, all_out_md);
                    return call;
                  }
                  vector<uint8_t> lf(inst.arity, 0U);
                  for (uint8_t k = 0; k < inst.arity; ++k) {
                    lf[k] = raw_literal(program.CallArg(id, k)) ? 1U : 0U;
                  }
                  auto* lf_init = llvm::ConstantDataArray::get(*u.ctx, lf);
                  auto* lf_gv = new llvm::GlobalVariable(
                      *fn->getParent(), lf_init->getType(), /*isConstant=*/true,
                      llvm::GlobalValue::PrivateLinkage, lf_init,
                      "lamb.concat.lf");
                  lf_gv->setUnnamedAddr(llvm::GlobalValue::UnnamedAddr::Global);
                  auto* arr_ty = llvm::ArrayType::get(u.ptr, inst.arity);
                  llvm::IRBuilder<> eb(&fn->getEntryBlock(),
                                       fn->getEntryBlock().begin());
                  auto* ptr_buf = eb.CreateAlloca(arr_ty);
                  ptr_buf->setAlignment(llvm::Align(alignof(void*)));
                  for (uint8_t k = 0; k < inst.arity; ++k) {
                    const uint32_t aid = program.CallArg(id, k);
                    u.StoreAt(u.ptr, values[aid].value.bits, ptr_buf, u.I64(k),
                              alignof(void*), /*inbounds=*/true);
                  }
                  auto* callee = u.DeclareHelper("TinylambConcatN", ptr_res_ty,
                                                 {u.ptr, u.i32, u.ptr, u.ptr},
                                                 arena_alloc_mem, {2, 3},
                                                 {0, 2, 3}, false, true);
                  auto* call = u.b.CreateCall(
                      callee, {arena_val, u.I32(inst.arity), lf_gv, ptr_buf});
                  TagAlias(call, nullptr, all_out_md);
                  return call;
                },
                [&] { return ptr_res_const(3); });
            auto* code_n = u.b.CreateExtractValue(res_n, 1);
            runtime_failure = u.Or(runtime_failure, u.Eq(code_n, u.I64(2)));
            failed = u.Or(fail_n, u.Eq(code_n, u.I64(1)));
            auto* absent_n = u.Ne(code_n, u.I64(0));
            value = {
                u.Sel(absent_n, null_ptr, u.b.CreateExtractValue(res_n, 0)),
                absent_n};
            break;
          }
          if (inst.builtin == ScalarFunctionId::kGreatest ||
              inst.builtin == ScalarFunctionId::kLeast) {
            const bool flt_mm = inst.type == ValueType::kDouble;
            Val* mm_fail = arg.failed;
            SsaLane acc = *EmitNumericBuiltin(u, inst.builtin, arg.value,
                                              nullptr, flt_mm, &failed);
            for (uint8_t k = 1; k < inst.arity; ++k) {
              const auto& rk = values[program.CallArg(id, k)];
              mm_fail = u.Or(mm_fail, rk.failed);
              acc = *EmitNumericBuiltin(u, inst.builtin, acc, &rk.value, flt_mm,
                                        &failed);
            }
            value = acc;
            failed = mm_fail;
            break;
          }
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
              pure_replay =
                  u.Or(pure_replay,
                       u.And(mask_of(id), u.And(u.Not(child_failed), replay)));
              value = *magic_res;
              failed = u.Or(child_failed, failed);
              break;
            }
          }
          if (inst.arity == 2 &&
              (inst.builtin == ScalarFunctionId::kInternalShiftLeft ||
               inst.builtin == ScalarFunctionId::kInternalShiftRight)) {
            if (const auto sh = const_shift_width(program, opt, arg1_id)) {
              Val* amt = u.I64(*sh);
              Val* shifted =
                  inst.builtin == ScalarFunctionId::kInternalShiftLeft
                      ? u.Shl(arg.value.bits, amt)
                      : u.LShr(arg.value.bits, amt);
              value = SsaLane{shifted, u.Or(arg.value.is_null,
                                            values[arg1_id].value.is_null)};
              failed = child_failed;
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
                      {u.i64, u.i64, u.i64, u.i64, u.ptr},
                      write_arg_read_other_mem, {}, {4}, false, true);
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
                  const uint64_t tag_and_sig =
                      uint64_t{tag} | (uint64_t{signature} << 32);
                  return u.b.CreateCall(callee, {u.I64(tag_and_sig), words[0],
                                                 words[1], words[2], arena});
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
                        arena_alloc_errno_mem, {3, 4, 7}, {0}, false, true);
                    auto* call = u.b.CreateCall(
                        callee,
                        {arena_val, u.I32(static_cast<uint32_t>(inst.builtin)),
                         u.I32(flags | third_flags), arg.value.bits,
                         text_rhs ? values[arg1_id].value.bits : null_ptr,
                         inst.arity >= 2 && !text_rhs
                             ? values[arg1_id].value.bits
                             : u.I64(0),
                         third && !text_third ? third->value.bits : u.I64(0),
                         text_third ? third->value.bits : null_ptr});
                    TagAlias(call, nullptr, all_out_md);
                    return call;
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
          values.push_back({{u.I64(0), BFalse(u)}, BFalse(u)});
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
          values.push_back({{u.I64(0), BFalse(u)}, BFalse(u)});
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
          Val* view = db.in_view;
          const bool is_str =
              program.code[inst.lhs].type == ValueType::kVarChar;
          auto* hit = u.IfElse(
              call_active(child.value.is_null, child.failed), "probe_in",
              [&]() -> Val* {
                Val* probe_set =
                    set ? set : load_in(u.ptr, literals, u.I64(db.lazy_off));
                BB* bad_bb = nullptr;
                BB* join_bb = nullptr;
                if (!derived_err_free) {
                  Val* probe_err = err_tag ? err_tag
                                           : load_in(u.i64, literals,
                                                     u.I64(db.lazy_off + 1));
                  auto* bad = u.Or(u.Ne(probe_err, u.I64(0)),
                                   u.b.CreateIsNull(probe_set));
                  bad_bb = u.BB(fn, "probe_in.replay");
                  auto* ok_bb = u.BB(fn, "probe_in.ok");
                  join_bb = u.BB(fn, "probe_in.m");
                  CBr(u, bad, bad_bb, ok_bb, u.UnlikelyWeights());
                  SetIP(u, bad_bb);
                  Br(u, join_bb);
                  SetIP(u, ok_bb);
                }
                if (view == nullptr) {
                  auto* callee = u.DeclareHelper(
                      "TinylambProbeIn", u.i64, {u.ptr, u.i64}, read_all_mem,
                      {0}, {0}, /*no_sync_no_free=*/true,
                      /*preserve_most=*/true);
                  Val* arg_bits = is_str ? static_cast<Val*>(u.b.CreatePtrToInt(
                                               child.value.bits, u.i64))
                                         : child.value.bits;
                  Val* probe_res =
                      u.b.CreateCall(callee, {probe_set, arg_bits});
                  if (derived_err_free) return probe_res;
                  BB* ok_end = u.b.GetInsertBlock();
                  Br(u, join_bb);
                  SetIP(u, join_bb);
                  return u.Phi2(u.i64, u.I64(2), bad_bb, probe_res, ok_end);
                }
                Val* kind =
                    u.LoadAt(u.i64, view,
                             u.I64(offsetof(CompiledInPhysicalView, kind) / 8));
                Val* has_null = u.LoadAt(
                    u.i64, view,
                    u.I64(offsetof(CompiledInPhysicalView, has_null) / 8));
                Val* miss_val = u.Sel(u.Ne(has_null, u.I64(0)),
                                      u.I64(UINT64_MAX), u.I64(0));
                Val* res_val = nullptr;
                if (is_str) {
                  auto* small_bb = u.BB(fn, "pin.sstr");
                  auto* fb_bb = u.BB(fn, "pin.sfb");
                  auto* sd_bb = u.BB(fn, "pin.sdone");
                  CBr(u,
                      u.Eq(kind,
                           u.I64(CompiledInPhysicalView::kInlineSmallStr)),
                      small_bb, fb_bb);
                  SetIP(u, small_bb);
                  Val* len = u.Z64(u.Load(u.i32, child.value.bits));
                  Val* fits8 = u.Ule(len, u.I64(8));
                  Val* pfx_ptr = Gep(u, u.i8, child.value.bits,
                                     u.I64(offsetof(StringSlice, prefix)));
                  Val* raw8 = u.Load(u.i64, pfx_ptr, 1);
                  // Clamp shift width so len > 8 never produces poison.
                  Val* shift_bits = u.Sel(u.Ult(len, u.I64(8)),
                                          u.Shl(len, u.I64(3)), u.I64(0));
                  Val* w_mask =
                      u.Sel(u.Eq(len, u.I64(8)), u.I64(~uint64_t{0}),
                            u.Sub(u.Shl(u.I64(1), shift_bits), u.I64(1)));
                  Val* masked = u.And(raw8, w_mask);
                  Val* cnt = u.LoadAt(
                      u.i64, view,
                      u.I64(offsetof(CompiledInPhysicalView, mask_or_count) /
                            8));
                  Val* matched = BFalse(u);
                  for (uint64_t k = 0;
                       k < CompiledInPhysicalView::kMaxInlineKeys; ++k) {
                    Val* kw = u.LoadAt(
                        u.i64, view,
                        u.I64(offsetof(CompiledInPhysicalView, inline_keys) /
                                  8 +
                              k));
                    Val* kl = u.Z64(u.LoadAt(
                        u.i8, view,
                        u.I64(offsetof(CompiledInPhysicalView, inline_lens) +
                              k)));
                    matched = u.Or(
                        matched, u.And(u.Ult(u.I64(k), cnt),
                                       u.And(u.Eq(len, kl), u.Eq(masked, kw))));
                  }
                  Val* sm_res =
                      u.Sel(u.And(fits8, matched), u.I64(1), miss_val);
                  Br(u, sd_bb);
                  SetIP(u, fb_bb);
                  auto* callee = u.DeclareHelper(
                      "TinylambProbeIn", u.i64, {u.ptr, u.i64}, read_all_mem,
                      {0}, {0}, /*no_sync_no_free=*/true,
                      /*preserve_most=*/true);
                  Val* fb_res = u.b.CreateCall(
                      callee,
                      {set, u.b.CreatePtrToInt(child.value.bits, u.i64)});
                  Br(u, sd_bb);
                  SetIP(u, sd_bb);
                  res_val = u.Phi2(u.i64, sm_res, small_bb, fb_res, fb_bb);
                  if (derived_err_free) return res_val;
                  Br(u, join_bb);
                  SetIP(u, join_bb);
                  return u.Phi2(u.i64, u.I64(2), bad_bb, res_val, sd_bb);
                }
                // Integer / DATE physical tiers (E9): inline 1..4, u64 mask
                // (span < 64), dense bitset, and frozen OA table (Fmix64).
                Val* x = child.value.bits;
                Val* min_v = u.LoadAt(
                    u.i64, view,
                    u.I64(offsetof(CompiledInPhysicalView, min_val) / 8));
                Val* max_v = u.LoadAt(
                    u.i64, view,
                    u.I64(offsetof(CompiledInPhysicalView, max_val) / 8));
                Val* mc = u.LoadAt(
                    u.i64, view,
                    u.I64(offsetof(CompiledInPhysicalView, mask_or_count) / 8));
                auto* inl_bb = u.BB(fn, "pin.inl");
                auto* m64_bb = u.BB(fn, "pin.m64");
                auto* bs_bb = u.BB(fn, "pin.bs");
                auto* ht_bb = u.BB(fn, "pin.ht");
                auto* fb_bb = u.BB(fn, "pin.fb");
                auto* id_bb = u.BB(fn, "pin.idone");
                auto* sw = u.b.CreateSwitch(kind, fb_bb, 4);
                sw->addCase(u.I64(CompiledInPhysicalView::kInlineInt), inl_bb);
                sw->addCase(u.I64(CompiledInPhysicalView::kMask64), m64_bb);
                sw->addCase(u.I64(CompiledInPhysicalView::kBitset), bs_bb);
                sw->addCase(u.I64(CompiledInPhysicalView::kIntHash), ht_bb);
                auto* res_phi =
                    llvm::PHINode::Create(u.i64, 5, "pin.res", id_bb);

                SetIP(u, inl_bb);
                Val* hit_inl = BFalse(u);
                for (uint64_t k = 0; k < CompiledInPhysicalView::kMaxInlineKeys;
                     ++k) {
                  Val* kv = u.LoadAt(
                      u.i64, view,
                      u.I64(offsetof(CompiledInPhysicalView, inline_keys) / 8 +
                            k));
                  hit_inl =
                      u.Or(hit_inl, u.And(u.Ult(u.I64(k), mc), u.Eq(x, kv)));
                }
                res_phi->addIncoming(u.Sel(hit_inl, u.I64(1), miss_val),
                                     inl_bb);
                Br(u, id_bb);

                SetIP(u, m64_bb);
                Val* off64 = u.Sub(x, min_v);
                Val* in64 = u.Ult(off64, u.I64(64));
                Val* safe_off64 = u.Sel(in64, off64, u.I64(0));
                Val* hit64 = u.And(
                    in64,
                    u.Ne(u.And(u.LShr(mc, safe_off64), u.I64(1)), u.I64(0)));
                res_phi->addIncoming(u.Sel(hit64, u.I64(1), miss_val), m64_bb);
                Br(u, id_bb);

                SetIP(u, bs_bb);
                Val* off_b = u.Sub(x, min_v);
                Val* max_off = u.Sub(max_v, min_v);
                Val* in_b = u.Ule(off_b, max_off);
                auto* bs_in = u.BB(fn, "pin.bsin");
                auto* bs_out = u.BB(fn, "pin.bsout");
                CBr(u, in_b, bs_in, bs_out);
                SetIP(u, bs_in);
                Val* bs_ptr = u.LoadAt(
                    u.ptr, view,
                    u.I64(offsetof(CompiledInPhysicalView, bitset) / 8));
                Val* word = u.LoadAt(u.i64, bs_ptr, u.LShr(off_b, u.I64(6)));
                Val* hit_b =
                    u.Ne(u.And(u.LShr(word, u.And(off_b, u.I64(63))), u.I64(1)),
                         u.I64(0));
                Val* bs_res = u.Sel(hit_b, u.I64(1), miss_val);
                Br(u, id_bb);
                SetIP(u, bs_out);
                Br(u, id_bb);
                res_phi->addIncoming(bs_res, bs_in);
                res_phi->addIncoming(miss_val, bs_out);

                SetIP(u, ht_bb);
                Val* in_h = u.Ule(u.Sub(x, min_v), u.Sub(max_v, min_v));
                auto* ht_loop_pre = u.BB(fn, "pin.htpre");
                auto* ht_loop = u.BB(fn, "pin.htloop");
                auto* ht_cmp = u.BB(fn, "pin.htcmp");
                auto* ht_hit = u.BB(fn, "pin.hthit");
                auto* ht_miss = u.BB(fn, "pin.htmiss");
                CBr(u, in_h, ht_loop_pre, ht_miss);
                SetIP(u, ht_loop_pre);
                Val* keys_ptr = u.LoadAt(
                    u.ptr, view,
                    u.I64(offsetof(CompiledInPhysicalView, hash_keys) / 8));
                Val* occ_ptr = u.LoadAt(
                    u.ptr, view,
                    u.I64(offsetof(CompiledInPhysicalView, hash_occupied) / 8));
                Val* h0 = u.b.CreateXor(x, u.LShr(x, u.I64(33)));
                Val* h1 = u.Mul(h0, u.I64(0xFF51AFD7ED558CCDULL));
                Val* h2 = u.b.CreateXor(h1, u.LShr(h1, u.I64(33)));
                Val* h3 = u.Mul(h2, u.I64(0xC4CEB9FE1A85EC53ULL));
                Val* h4 = u.b.CreateXor(h3, u.LShr(h3, u.I64(33)));
                Val* start_idx = u.And(h4, mc);
                Br(u, ht_loop);
                SetIP(u, ht_loop);
                auto* idx_phi = u.b.CreatePHI(u.i64, 2, "pin.idx");
                idx_phi->addIncoming(start_idx, ht_loop_pre);
                Val* occ = u.LoadAt(u.i8, occ_ptr, idx_phi);
                CBr(u, u.Ne(occ, I8(u, 0)), ht_cmp, ht_miss);
                SetIP(u, ht_cmp);
                Val* cur_k = u.LoadAt(u.i64, keys_ptr, idx_phi);
                Val* next_idx = u.And(u.Add(idx_phi, u.I64(1)), mc);
                idx_phi->addIncoming(next_idx, ht_cmp);
                CBr(u, u.Eq(cur_k, x), ht_hit, ht_loop);
                SetIP(u, ht_hit);
                Br(u, id_bb);
                SetIP(u, ht_miss);
                Br(u, id_bb);
                res_phi->addIncoming(u.I64(1), ht_hit);
                res_phi->addIncoming(miss_val, ht_miss);

                SetIP(u, fb_bb);
                auto* callee = u.DeclareHelper(
                    "TinylambProbeIn", u.i64, {u.ptr, u.i64}, read_all_mem, {0},
                    {0}, /*no_sync_no_free=*/true, /*preserve_most=*/true);
                Val* fb_i = u.b.CreateCall(callee, {set, x});
                Br(u, id_bb);
                res_phi->addIncoming(fb_i, fb_bb);

                SetIP(u, id_bb);
                if (derived_err_free) return res_phi;
                Br(u, join_bb);
                SetIP(u, join_bb);
                return u.Phi2(u.i64, u.I64(2), bad_bb, res_phi, id_bb);
              },
              [&] { return u.I64(UINT64_MAX); });
          if (!derived_err_free) {
            runtime_failure = u.Or(runtime_failure, u.Eq(hit, u.I64(2)));
          }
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
          dec = input.dec;
          break;
        }
        case kInRange: {
          const auto& xv = values[inst.lhs].value;
          const auto& lov = values[program.InRangeLo(id)].value;
          const auto& hiv = values[program.InRangeHi(id)].value;
          Val* in_rng = EmitInRangeCmp(u, xv.bits, lov.bits, hiv.bits,
                                       inst.InRangeFlags(), u.I64(1));
          value = SsaLane{u.Z64(in_rng), xv.is_null};
          failed = values[inst.lhs].failed;
          break;
        }
        case kCaseLut: {
          value = EmitCaseLut(u, program.DecodeCaseLut(inst),
                              values[inst.lhs].value);
          failed = values[inst.lhs].failed;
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
          if (inst.type == ValueType::kNumeric) {
            if (yes.dec.i128_val != nullptr && no.dec.i128_val != nullptr) {
              const bool same_sc =
                  yes.dec.static_scale.has_value() &&
                  no.dec.static_scale.has_value() &&
                  *yes.dec.static_scale == *no.dec.static_scale;
              const bool both_arena = yes.dec.in_arena && no.dec.in_arena;
              dec = DecReg{u.Sel(take, yes.dec.i128_val, no.dec.i128_val),
                           u.Sel(take, yes.dec.scale_i64, no.dec.scale_i64),
                           same_sc ? yes.dec.static_scale : std::nullopt,
                           (yes.dec.i64_val && no.dec.i64_val)
                               ? u.Sel(take, yes.dec.i64_val, no.dec.i64_val)
                               : nullptr,
                           both_arena};
              value = {both_arena ? u.Sel(take, yes.value.bits, no.value.bits)
                                  : u.I64(0),
                       u.Sel(take, yes.value.is_null, no.value.is_null), false};
            } else {
              // Mixed arena-backed arm (e.g. DIVIDE or CAST(VARCHAR AS
              // NUMERIC)) and register-resident arm: spill the selected
              // register arm.
              Val* arm_ok =
                  u.Not(recover ? u.And(lhs.failed, no.failed)
                                : u.Or(lhs.failed,
                                       u.Sel(take, yes.failed, no.failed)));
              Val* base_act = call_active(BFalse(u), u.Not(arm_ok));
              Val* y_bits = yes.value.bits;
              if (!yes.dec.in_arena && yes.dec.i128_val != nullptr) {
                y_bits = dec_to_arena(yes.dec, u.And(u.And(base_act, take),
                                                     u.Not(yes.value.is_null)));
              }
              Val* n_bits = no.value.bits;
              if (!no.dec.in_arena && no.dec.i128_val != nullptr) {
                n_bits =
                    dec_to_arena(no.dec, u.And(u.And(base_act, u.Not(take)),
                                               u.Not(no.value.is_null)));
              }
              value = {u.Sel(take, y_bits, n_bits),
                       u.Sel(take, yes.value.is_null, no.value.is_null), false};
              dec.in_arena = true;
            }
          } else {
            value = {u.Sel(take, bits(yes.value), bits(no.value)),
                     u.Sel(take, yes.value.is_null, no.value.is_null),
                     floating};
          }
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
            auto runtime_compare_op = [&](BO cmp_op) -> Val* {
              // LIKE/NOT LIKE reaches EscapedLikeMatch, which reads an atomic
              // flag, mutates a thread_local pattern cache, and may allocate
              // (potentially setting errno on OOM before catching). Plain
              // relational comparisons call EvalOrdered on string_views only.
              const bool is_ord =
                  IsComparison(cmp_op) && !LambScalar::IsLike(cmp_op);
              const auto cmp_mem =
                  is_ord
                      ? jit_detail::HelperMemoryEffects(llvm::ModRefInfo::Ref,
                                                        llvm::ModRefInfo::Ref)
                      : jit_detail::HelperMemoryEffects(
                            llvm::ModRefInfo::Ref, llvm::ModRefInfo::Ref,
                            llvm::ModRefInfo::ModRef, llvm::ModRefInfo::ModRef);
              auto* callee = u.DeclareHelper(
                  is_ord ? "TinylambCompareTextOrd" : "TinylambCompareText",
                  u.i64, {u.i32, u.ptr, u.ptr}, cmp_mem, {1, 2}, {1, 2},
                  /*no_sync_no_free=*/is_ord, /*preserve_most=*/true);
              const uint32_t op_and_mask =
                  (static_cast<uint32_t>(cmp_op) & 0xffffu) | (mask << 16);
              return u.b.CreateCall(callee,
                                    {u.I32(op_and_mask), lhs.bits, rhs.bits});
            };
            auto runtime_compare = [&]() -> Val* {
              return runtime_compare_op(compare);
            };
            auto runtime_compare_pos = [&]() -> Val* {
              return runtime_compare_op(BO::kLike);
            };
            using DK = LambScalar::DerivedKind;
            Val* like_length = nullptr;
            Val* like_err = nullptr;
            if (inline_like_desc && literal_like(program, inst)) {
              if (auto it = derived.find(LambScalar::DerivedUseKey(
                      DK::kLikeDesc, program.code[inst.rhs].lhs));
                  it != derived.end()) {
                like_length = it->second.w0;
                like_err = it->second.w1;
              }
            }
            // EmitStage only binds Collation::kNone, non-JSON, non-interval
            // VARCHAR slices (enforced by BindStageInputs / high_program).
            // LIKE/NOT LIKE and stages with >= 3 VARCHAR comparisons (which set
            // `inline_str_cmp = false` to bound CFG/register pressure) call
            // TinylambCompareText.
            const bool direct_slice_cmp =
                program.code[inst.lhs].type == ValueType::kBytes ||
                (inline_str_cmp && !LambScalar::IsLike(compare));
            auto* result = u.IfElse(
                active, "compare_text",
                [&]() -> Val* {
                  if (direct_slice_cmp) {
                    const auto& ri = program.code[inst.rhs];
                    if (opt != nullptr && inst.kind == kBinary &&
                        (compare == BO::kEquals || compare == BO::kNotEquals) &&
                        ri.kind == kImm &&
                        ClassifySliceLen(ri.rhs) != SliceLenClass::kLong &&
                        LambScalar::SliceInput(ri.type)) {
                      return EmitFixedLenBytesEq(
                          u, EmitSliceView(u, lhs.bits, mask & 1),
                          program.ImmText(program.code[inst.rhs]),
                          compare == BO::kNotEquals);
                    }
                    Val* cmp_lhs = lhs.bits;
                    Val* cmp_rhs = rhs.bits;
                    Val* lhs_ext = nullptr;
                    Val* rhs_ext = nullptr;
                    unsigned cmp_mask = mask;
                    auto try_hdr = [&](uint32_t operand, unsigned bit,
                                       Val*& ptr, Val*& ext_base) {
                      if ((cmp_mask & bit) &&
                          program.code[operand].kind == kFrameSlot) {
                        if (auto it = derived.find(LambScalar::DerivedUseKey(
                                DK::kSliceHeader8, program.code[operand].lhs));
                            it != derived.end()) {
                          ptr = it->second.w0;
                          ext_base = it->second.w1;
                          cmp_mask &= ~bit;
                        }
                      }
                    };
                    try_hdr(inst.lhs, 1U, cmp_lhs, lhs_ext);
                    try_hdr(inst.rhs, 2U, cmp_rhs, rhs_ext);
                    if (cmp_mask == 0)
                      return EmitStringSliceComparison(
                          u, compare, cmp_lhs, cmp_rhs, lhs_ext, rhs_ext);
                    return EmitBytesComparison(
                        u, compare, EmitSliceView(u, lhs.bits, mask & 1),
                        EmitSliceView(u, rhs.bits, mask & 2));
                  }
                  if (!like_length) return runtime_compare();
                  Val* like_kind = u.And(
                      u.LShr(like_err, u.I64(kLikeDescKindShift)), u.I64(3));
                  BB* err_bb = nullptr;
                  BB* join_bb = nullptr;
                  Val* err_code = nullptr;
                  if (!derived_err_free) {
                    Val* like_err_tag = u.And(like_err, u.I64(3));
                    err_bb = u.BB(fn, "like.err");
                    auto* ok_bb = u.BB(fn, "like.ok");
                    join_bb = u.BB(fn, "like.m");
                    CBr(u, u.Ne(like_err_tag, u.I64(0)), err_bb, ok_bb,
                        u.UnlikelyWeights());
                    SetIP(u, err_bb);
                    err_code = u.Sel(
                        u.Eq(like_err_tag, u.I64(LambScalar::kDerivedErrSql)),
                        u.I64(3), u.I64(2));
                    Br(u, join_bb);
                    SetIP(u, ok_bb);
                  }
                  Val* ok_val = u.IfElse(
                      u.Eq(like_length, u.I64(UINT64_MAX)), "like.runtime",
                      runtime_compare, [&]() -> Val* {
                        auto text = EmitSliceView(u, lhs.bits, mask & 1);
                        auto pattern = EmitSliceView(u, rhs.bits, mask & 2);
                        auto* ep_bb = u.BB(fn, "like.ep");
                        auto* suf_bb = u.BB(fn, "like.suf");
                        auto* cnt_bb = u.BB(fn, "like.cnt");
                        auto* aff_bb = u.BB(fn, "like.aff");
                        auto* lk_done = u.BB(fn, "like.kdone");
                        auto* sw = u.b.CreateSwitch(like_kind, ep_bb, 3);
                        sw->addCase(u.I64(kLikeDescKindSuffix), suf_bb);
                        sw->addCase(u.I64(kLikeDescKindContains), cnt_bb);
                        sw->addCase(u.I64(kLikeDescKindAffix), aff_bb);
                        auto* kphi =
                            llvm::PHINode::Create(u.i64, 4, "like.h", lk_done);

                        SetIP(u, ep_bb);
                        Val* ep_hit = EmitAffixMatch(
                            u, text, {like_length, pattern.data}, false,
                            u.Eq(like_length, pattern.length));
                        kphi->addIncoming(ep_hit, u.b.GetInsertBlock());
                        Br(u, lk_done);

                        SetIP(u, suf_bb);
                        Val* suf_data = Gep(u, u.i8, pattern.data,
                                            u.Sub(pattern.length, like_length));
                        Val* suf_hit =
                            EmitAffixMatch(u, text, {like_length, suf_data},
                                           /*suffix=*/true);
                        kphi->addIncoming(suf_hit, u.b.GetInsertBlock());
                        Br(u, lk_done);

                        SetIP(u, cnt_bb);
                        Val* b0 =
                            u.And(u.LShr(like_err, u.I64(16)), u.I64(0xFF));
                        Val* b1 =
                            u.And(u.LShr(like_err, u.I64(24)), u.I64(0xFF));
                        Val* od =
                            u.And(u.LShr(like_err, u.I64(32)), u.I64(0xFF));
                        Val* cand = EmitRare2ByteContainsPrefilter(
                            u, text, b0, b1, od, like_length);
                        Val* cnt_hit = u.IfElse(
                            u.Ne(cand, u.I64(0)), "like.cnt.exact",
                            runtime_compare_pos, [&] { return u.I64(0); });
                        kphi->addIncoming(cnt_hit, u.b.GetInsertBlock());
                        Br(u, lk_done);

                        SetIP(u, aff_bb);
                        Val* hlen = u.And(like_length, u.I64(0xFFFFFFFFULL));
                        Val* tlen = u.LShr(like_length, u.I64(32));
                        Val* fits_ht =
                            u.b.CreateICmpUGE(text.length, u.Add(hlen, tlen));
                        Val* both_ok = u.IfElse(
                            fits_ht, "like.aff.ht",
                            [&]() -> Val* {
                              Val* hhit = EmitAffixMatch(
                                  u, text, {hlen, pattern.data}, false);
                              return u.IfElse(
                                  u.Ne(hhit, u.I64(0)), "like.aff.t",
                                  [&]() -> Val* {
                                    Val* tdata =
                                        Gep(u, u.i8, pattern.data,
                                            u.Sub(pattern.length, tlen));
                                    return EmitAffixMatch(u, text,
                                                          {tlen, tdata}, true);
                                  },
                                  [&] { return u.I64(0); });
                            },
                            [&] { return u.I64(0); });
                        Val* has_int = u.Ne(
                            u.And(like_err, u.I64(kLikeDescAffixHasInterior)),
                            u.I64(0));
                        Val* aff_hit =
                            u.IfElse(u.And(u.Ne(both_ok, u.I64(0)), has_int),
                                     "like.aff.int", runtime_compare_pos,
                                     [&] { return both_ok; });
                        kphi->addIncoming(aff_hit, u.b.GetInsertBlock());
                        Br(u, lk_done);

                        SetIP(u, lk_done);
                        return compare == BO::kNotLike
                                   ? u.Sel(u.Ult(kphi, u.I64(2)),
                                           u.Xor(kphi, u.I64(1)), kphi)
                                   : static_cast<Val*>(kphi);
                      });
                  if (derived_err_free) return ok_val;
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
          if (inst.op == BO::kShiftLeft || inst.op == BO::kShiftRight) {
            if (const auto sh = const_shift_width(program, opt, inst.rhs)) {
              Val* amt = u.I64(*sh);
              Val* shifted = inst.op == BO::kShiftLeft ? u.Shl(lhs.bits, amt)
                                                       : u.LShr(lhs.bits, amt);
              value = SsaLane{shifted, u.Or(lhs.is_null, rhs.is_null)};
              failed = u.Or(values[inst.lhs].failed, values[inst.rhs].failed);
              break;
            }
          }
          if (inst.op == BO::kModulo) {
            Val* replay = BFalse(u);
            if (auto magic_res = try_div_mod_magic(
                    /*is_mod=*/true, inst.lhs, inst.rhs, lhs, rhs, &failed,
                    &replay)) {
              Val* child_failed =
                  u.Or(values[inst.lhs].failed, values[inst.rhs].failed);
              pure_replay =
                  u.Or(pure_replay,
                       u.And(mask_of(id), u.And(u.Not(child_failed), replay)));
              value = *magic_res;
              failed = u.Or(failed, child_failed);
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
              const IntRange& lr = values[inst.lhs].range->value;
              const IntRange& rr = values[inst.rhs].range->value;
              const CheckedIntRange cr =
                  inst.op == BO::kAdd        ? IntRange::Add(lr, rr)
                  : inst.op == BO::kSubtract ? IntRange::Sub(lr, rr)
                                             : IntRange::Mul(lr, rr);
              if (cr.overflow_free && !cr.is_empty)
                proven = Proven<IntRange>{IntRange::FromChecked(cr)};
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
                  ((proven &&
                    proven->value.Within(kDateMinDays, kDateMaxDays)) ||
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
          range =
              Proven<IntRange>{IntRange::Bounded(kDateMinDays, kDateMaxDays)};
      } else if (value.is_null == BFalse(u) && !range) {
        if (inst.kind == kImm && inst.type == ValueType::kInt64) {
          const int64_t v = program.imm_words[inst.lhs];
          range = Proven<IntRange>{IntRange::Singleton(v)};
        } else if (inst.kind == kCallBuiltin &&
                   inst.builtin == ScalarFunctionId::kBitCount) {
          range = Proven<IntRange>{IntRange::Bounded(0, 64)};
        }
      }
      note_uncaught(id, failed);
      values.push_back({value, failed, dec, range});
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
    auto* failed = u.Or(u.Or(runtime_failure, pure_replay), sql_failed);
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
                                    {}, nullptr, {}, mask, nullptr, nullptr, {},
                                    {}, nullptr, nullptr, false, false, opt)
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
  array<Val*, kMaxJitCols> packed_last{};
  size_t unaligned_packed_count = 0;
  size_t single_unaligned_col = 0;
  for (size_t i = 0; i < layouts.size(); ++i) {
    if (layouts[i].bits > 0) {
      if (!lazy_packed_cols && !layouts[i].fastlanes) {
        packed_last[i] = u.Sub(columns[i].bytes, u.I64(1));
      }
      if (!layouts[i].fastlanes && !IsByteAlignedWidth(layouts[i].bits)) {
        single_unaligned_col = i;
        ++unaligned_packed_count;
      }
    }
  }
  auto compute_packed_safe_end = [&]() -> Val* {
    Val* safe_end = count_arg;
    for (size_t i = 0; i < layouts.size(); ++i) {
      const uint8_t w = layouts[i].bits;
      if (w == 0 || layouts[i].fastlanes || IsByteAlignedWidth(w)) continue;
      const uint64_t sb = BitUnpackSafeBytes(w);
      Val* col_bytes =
          lazy_packed_cols ? read_packed_field(u.i64, i, 5) : columns[i].bytes;
      Val* col_first = lazy_packed_cols
                           ? u.b.CreateZExt(read_packed_u32(i, 8), u.i64)
                           : columns[i].first;
      Val* has_room = u.Ule(u.I64(sb), col_bytes);
      Val* slack = u.Sel(has_room, u.Sub(col_bytes, u.I64(sb)), u.I64(0));
      Val* max_bits = u.Add(u.Shl(slack, u.I64(3)), u.I64(7));
      Val* max_idx = u.b.CreateUDiv(max_bits, u.I64(w));
      Val* can_start = u.And(has_room, u.Ule(col_first, max_idx));
      Val* col_safe = u.Sel(
          can_start, u.Add(u.Sub(max_idx, col_first), u.I64(1)), u.I64(0));
      safe_end = u.Sel(u.Ult(col_safe, safe_end), col_safe, safe_end);
    }
    return safe_end;
  };
  auto ensure_packed_edge_fn = [&]() -> LFn* {
    if (packed_edge_fn != nullptr) return packed_edge_fn;
    vector<unsigned> edge_nc = {0, 5};
    if (!has_slice_literal(filter)) edge_nc.push_back(1);
    packed_edge_fn =
        u.CreateFn(u.i64, {u.ptr, u.ptr, u.i64, u.i64, u.i64, u.ptr},
                   "tinylamb_scalar_stage_edge_cold", LFn::InternalLinkage, {5},
                   {0, 1}, {5}, edge_nc);
    packed_edge_fn->addFnAttr(llvm::Attribute::NoInline);
    packed_edge_fn->addFnAttr(llvm::Attribute::Cold);
    packed_edge_fn->addFnAttr(llvm::Attribute::NoUnwind);
    packed_edge_fn->addFnAttr(llvm::Attribute::WillReturn);
    return packed_edge_fn;
  };
  auto get_out_values = [&](const Binding& dest) -> Val* {
    if (dest.values != nullptr) return dest.values;
    auto* ld =
        u.LoadAt(u.ptr, outer->getArg(0), u.I64(4 * dest.output_idx + 2));
    TagAlias(ld, in_scope_md, all_out_md);
    return ld;
  };
  auto get_out_nulls = [&](const Binding& dest) -> Val* {
    if (dest.nulls != nullptr) return dest.nulls;
    auto* ld =
        u.LoadAt(u.ptr, outer->getArg(0), u.I64(4 * dest.output_idx + 3));
    TagAlias(ld, in_scope_md, all_out_md);
    return ld;
  };
  // C9: write-only u64 register accumulation for output null bitmaps (zero
  // per-row/per-vector bitmap loads or RMW branches; 1 store per 64 rows).
  auto store_null_word = [&](Val* word, const Binding& dest, Val* word_idx) {
    auto* st = u.StoreAt(u.i64, word, get_out_nulls(dest), word_idx,
                         alignof(uint64_t), /*inbounds=*/true);
    TagAlias(st, dest.null_scope, dest.null_noalias);
  };
  auto append_null_bit = [&](Val* cur_word, Val* is_null,
                             Val* bit_off) -> Val* {
    if (is_null == BFalse(u)) return cur_word;
    return u.Or(cur_word, u.Shl(u.Z64(is_null), bit_off));
  };
  auto flush_pending_if_full = [&](Val* cur_pos, Val* bo, vector<Val*>& nw) {
    if (nw.empty()) return;
    BB* pre = u.b.GetInsertBlock();
    BB* fl = u.BB(fn, "nw.flush");
    BB* dn = u.BB(fn, "nw.cont");
    CBr(u, u.Eq(bo, u.I64(63)), fl, dn, u.UnlikelyWeights());
    SetIP(u, fl);
    Val* wi = u.LShr(cur_pos, u.I64(6));
    for (size_t k = 0; k < nw.size(); ++k)
      store_null_word(nw[k], bindings[k], wi);
    Br(u, dn);
    SetIP(u, dn);
    for (size_t k = 0; k < nw.size(); ++k)
      nw[k] = u.Phi2(u.i64, u.I64(0), fl, nw[k], pre);
  };
  auto flush_pending_tail = [&](Val* out_cnt, span<Val* const> nw) {
    if (nw.empty()) return;
    BB* fl = u.BB(fn, "nw.tail");
    BB* dn = u.BB(fn, "nw.done");
    CBr(u, u.Ne(u.And(out_cnt, u.I64(63)), u.I64(0)), fl, dn);
    SetIP(u, fl);
    Val* wi = u.LShr(out_cnt, u.I64(6));
    for (size_t k = 0; k < nw.size(); ++k)
      store_null_word(nw[k], bindings[k], wi);
    Br(u, dn);
    SetIP(u, dn);
  };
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
  auto can_elide_proj_nulls = [&] {
    if (output_count == 0 || !use_opt_facts) return false;
    for (size_t i = 0; i < programs.size(); ++i) {
      const LambScalar& p = *programs[i];
      vector<Proven<bool>> all_nn(bindings[i].cols.size(), Proven<bool>{true});
      const StageInputGuards nn_guards{.not_null = all_nn};
      const auto hot_opt =
          AnalyzeLambScalar(p, {.root_true_only = false}, nn_guards);
      auto is_proven_nn = [&](size_t id) {
        return id < hot_opt.facts.size() &&
               hot_opt.facts[id].null_state == NullState::kNotNull &&
               hot_opt.facts[id].null_strength == FactStrength::kProven;
      };
      if (p.outputs.empty()) {
        if (!is_proven_nn(p.code.size() - 1)) return false;
      } else {
        for (uint32_t out_id : p.outputs) {
          if (!is_proven_nn(out_id)) return false;
        }
      }
    }
    return true;
  };
  auto emit_loop = [&](Val* optional_rows, bool assume_nonnull,
                       const std::string& loop_tag) {
    const bool is_dense = optional_rows == nullptr;
    const size_t nw_base = (filter ? 1U : 0U) + (sink_errors ? 1U : 0U);
    const bool track_nw = output_count > 0;
    // In `stage_hot` (all input bitmaps verified nullptr at entry), when every
    // projection root is proven non-null under all-nonnull inputs, skip
    // per-row null-word PHIs and `.w64` strip-mining and zero each output null
    // bitmap once after `stage.ok`.
    const bool elide_hot_nulls = !filter && assume_nonnull &&
                                 start_arg == nullptr && can_elide_proj_nulls();
    const bool carry_nw = track_nw && !elide_hot_nulls;
    const size_t nw_count = carry_nw ? output_count : 0;
    // Keep `.w64` strip-mining only for optimized, dense, call-free,
    // error-sunk loops where Tier B LoopVectorize can turn the word into an
    // OR-reduction; on Tier D (O0), helper-calling, early-exit, or
    // selected-row loops a single flat loop avoids holding `blk`/`blk_end`/`wi`
    // live across calls or inflating frame spills while remaining strictly
    // write-only (zero bitmap RMW).
    const bool strip_mine_nw = !filter && carry_nw && is_dense && !any_call &&
                               sink_errors && use_opt_facts &&
                               start_arg == nullptr;
    const bool flat_flush_nw = !filter && carry_nw && !strip_mine_nw;
    vector<Val*> inits;
    if (filter) inits.push_back(init_cursor_arg ? init_cursor_arg : u.I64(0));
    if (sink_errors) inits.push_back(BFalse(u));
    auto make_body = [&](bool bounds_checked, Val* blk_base = nullptr,
                         span<const std::pair<Val*, Val*>> blk_bm_words = {},
                         bool packed_all_nonnull = false) {
      return [&, bounds_checked, blk_base, blk_bm_words, packed_all_nonnull,
              is_dense, assume_nonnull, nw_base, carry_nw, nw_count,
              flat_flush_nw](Val* lane, const auto& state) -> vector<Val*> {
        Val* cursor = filter ? static_cast<Val*>(state[0]) : lane;
        Val* err_acc =
            sink_errors ? static_cast<Val*>(state[filter ? 1 : 0]) : nullptr;
        vector<Val*> cur_nw(nw_count);
        for (size_t k = 0; k < nw_count; ++k)
          cur_nw[k] = static_cast<Val*>(state[nw_base + k]);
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
                              arena_finish_mem, {}, {0}, false, true);
          auto* call = u.b.CreateCall(callee, {arena_val});
          TagAlias(call, arena_scope_md, in_and_out_md);
          Br(u, cont);
          SetIP(u, cont);
        };
        auto record = [&] {
          u.StoreAt(u.i32, u.b.CreateTrunc(lane, u.i32), logical_rows_arg,
                    cursor, 0, /*inbounds=*/true);
        };
        vector<Checked> passing;
        auto project = [&](Val** dirty_io, Val** err_io, Val* bit_off,
                           vector<Val*>& nw_io) {
          for (size_t i = 0; i < programs.size(); ++i) {
            const auto& out = bindings[i];
            const auto& program = *programs[i];
            const auto values = evaluate(
                program, out.cols, out.literals, out.derived,
                out.imm_str_globals, out.hoisted_num_lits, physical,
                precomputed[i], {}, nullptr, nullptr, passing,
                links.sources.empty() ? span<const uint32_t>{}
                                      : span<const uint32_t>{links.sources[i]},
                dirty_io, err_io, is_dense, assume_nonnull,
                use_opt_facts ? &proj_opts[i] : nullptr, blk_bm_words);
            auto store = [&](size_t id, size_t out_idx) {
              const Binding& dest = bindings[out_idx];
              auto result = values[id].value;
              if (LambScalar::SliceInput(program.code[id].type)) {
                result.bits = u.b.CreatePtrToInt(result.bits, u.i64);
              } else if (program.code[id].type == ValueType::kNumeric &&
                         !values[id].dec.in_arena &&
                         values[id].dec.i128_val != nullptr) {
                // Register-resident numeric values materialize directly into
                // the arena on escape without any stack alloca.
                auto* live = u.Not(result.is_null);
                const auto& d = values[id].dec;
                auto* stored = u.IfElse(
                    live, "numeric_out",
                    [&]() -> Val* {
                      Val* hi = u.b.CreateTrunc(u.b.CreateLShr(d.i128_val, 64),
                                                u.i64);
                      Val* lo = u.b.CreateTrunc(d.i128_val, u.i64);
                      return call_store_numeric_parts(hi, lo, d.scale_i64);
                    },
                    [&] { return null_ptr; });
                auto* ok = u.BB(fn, "numeric_out.ok");
                CBr(u, u.And(live, u.b.CreateIsNull(stored)), overflow, ok,
                    u.UnlikelyWeights());
                SetIP(u, ok);
                result.bits = u.b.CreatePtrToInt(stored, u.i64);
              }
              TagAlias(u.StoreAt(u.i64, result.bits, get_out_values(dest),
                                 cursor, 0, /*inbounds=*/true),
                       dest.val_scope, dest.val_noalias);
              if (carry_nw) {
                nw_io[out_idx] =
                    append_null_bit(nw_io[out_idx], result.is_null, bit_off);
              }
            };
            if (program.outputs.empty())
              store(values.size() - 1, i);
            else
              for (size_t j = 0; j < program.outputs.size(); ++j)
                store(program.outputs[j], j);
          }
          if (filter) record();
          return filter ? u.b.CreateAdd(cursor, u.I64(1), "", /*HasNUW=*/true,
                                        /*HasNSW=*/false)
                        : cursor;
        };
        if (!filter) {
          Val* lane_err = BFalse(u);
          Val* bit_off = !carry_nw ? nullptr
                                   : (blk_base ? u.Sub(lane, blk_base)
                                               : u.And(lane, u.I64(63)));
          vector<Val*> next_nw = cur_nw;
          (void)project(reuse ? &lane_dirty : nullptr,
                        sink_errors ? &lane_err : nullptr, bit_off, next_nw);
          if (flat_flush_nw) flush_pending_if_full(lane, bit_off, next_nw);
          finish_lane(lane_dirty);
          vector<Val*> ret;
          ret.reserve(nw_base + nw_count);
          if (sink_errors) ret.push_back(u.Or(err_acc, lane_err));
          for (Val* w : next_nw) ret.push_back(w);
          return ret;
        }
        array<SsaLane, kMaxJitCols> decoded;
        Val* invalid_code = nullptr;
        // Reconstruct each physical column once, including repeated references.
        for (size_t i = 0; i < layouts.size(); ++i) {
          const PackedBinding col =
              lazy_packed_cols ? read_packed_col(i) : columns[i];
          const auto& layout = layouts[i];
          Val* last = nullptr;
          if (bounds_checked && layout.bits > 0 && !layout.fastlanes) {
            last =
                lazy_packed_cols ? u.Sub(col.bytes, u.I64(1)) : packed_last[i];
          }
          Val* code =
              layout.bits == 0
                  ? u.I64(0)
                  : EmitBitUnpackCode(u, col.codes, u.Add(col.first, lane),
                                      bounds_checked ? col.bytes : nullptr,
                                      last, layout.bits, layout.msb_first,
                                      bounds_checked, layout.fastlanes);
          auto* missing =
              packed_all_nonnull
                  ? static_cast<Val*>(BFalse(u))
                  : u.IfElse(
                        u.b.CreateIsNull(col.nulls), "nulls",
                        [&] { return BFalse(u); },
                        [&] {
                          Val* bit_idx =
                              u.Add(read_packed_null_offset(i), lane);
                          if constexpr (std::endian::native ==
                                        std::endian::little) {
                            // RunPackedSelection pre-shifted `col.nulls` by
                            // `null_offset >> 3` and reduced `null_offset` to
                            // `[0, 7]`.
                            Val* byte = load_in(u.i8, col.nulls,
                                                u.LShr(bit_idx, u.I64(3)),
                                                /*inbounds=*/true);
                            Val* sh =
                                u.b.CreateTrunc(u.And(bit_idx, u.I64(7)), u.i8);
                            return u.Ne(u.And(u.LShr(byte, sh), I8(u, 1)),
                                        I8(u, 0));
                          } else {
                            Val* word = load_in(u.i64, col.nulls,
                                                u.LShr(bit_idx, u.I64(6)),
                                                /*inbounds=*/true);
                            return u.Ne(
                                u.And(u.LShr(word, u.And(bit_idx, u.I64(63))),
                                      u.I64(1)),
                                u.I64(0));
                          }
                        });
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
        passing =
            evaluate(*filter, filter_cols, filter_literals, filter_derived,
                     filter_imm_str_globals, filter_hoisted_num_lits, physical,
                     filter_cache, {}, packed ? decoded.data() : nullptr,
                     invalid_code, {}, {}, reuse ? &lane_dirty : nullptr,
                     sink_errors ? &filter_err : nullptr, is_dense,
                     assume_nonnull, use_opt_facts ? &filter_opt : nullptr);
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
        Val* bo = u.And(cursor, u.I64(63));
        vector<Val*> kept_nw = cur_nw;
        auto* kept_cursor =
            project(reuse ? &proj_dirty : nullptr,
                    sink_errors ? &proj_err : nullptr, bo, kept_nw);
        flush_pending_if_full(cursor, bo, kept_nw);
        auto* keep_end = u.b.GetInsertBlock();
        Br(u, merge_bb);
        SetIP(u, skip_bb);
        Br(u, merge_bb);
        SetIP(u, merge_bb);
        auto* next_cursor =
            u.Phi2(u.i64, kept_cursor, keep_end, cursor, skip_bb);
        Val* taken_err =
            (sink_errors && proj_err != BFalse(u))
                ? u.Phi2(u.i1, proj_err, keep_end, BFalse(u), skip_bb)
                : BFalse(u);
        Val* merged_dirty =
            (reuse && proj_dirty != lane_dirty)
                ? u.Phi2(u.i1, proj_dirty, keep_end, lane_dirty, skip_bb)
                : lane_dirty;
        vector<Val*> next_nw(output_count);
        for (size_t k = 0; k < output_count; ++k) {
          next_nw[k] =
              kept_nw[k] == cur_nw[k]
                  ? cur_nw[k]
                  : u.Phi2(u.i64, kept_nw[k], keep_end, cur_nw[k], skip_bb);
        }
        Val* merged_err =
            sink_errors ? u.Or(err_acc, u.Or(filter_err, taken_err)) : nullptr;
        if (reuse) finish_lane(merged_dirty);
        vector<Val*> ret;
        ret.reserve(nw_base + output_count);
        ret.push_back(next_cursor);
        if (sink_errors) ret.push_back(merged_err);
        for (Val* w : next_nw) ret.push_back(w);
        return ret;
      };
    };
    auto emit_packed_loop = [&](Val* begin_val, Val* end_val,
                                const vector<Val*>& loop_inits,
                                const std::string& tag, bool bounds_checked,
                                bool disable_vec_unroll) -> vector<Val*> {
      if (is_packed_edge || layouts.size() > 16) {
        return u.ForLoop(fn, begin_val, end_val, u.I64(1), loop_inits, nullptr,
                         tag, make_body(bounds_checked), /*nuw_step=*/true,
                         disable_vec_unroll);
      }
      // Check all column null pointers once in the prologue so all-nonnull
      // scalar packed loops skip per-row `col.nulls == nullptr` checks even
      // under `DisableFnLoopLicm`.
      Val* all_pk_nn = BTrue(u);
      for (size_t i = 0; i < layouts.size(); ++i) {
        Val* nptr = lazy_packed_cols ? read_packed_field(u.ptr, i, 1)
                                     : columns[i].nulls;
        all_pk_nn = u.And(all_pk_nn, u.b.CreateIsNull(nptr));
      }
      BB* nn_bb = u.BB(fn, tag + ".nn");
      BB* null_bb = u.BB(fn, tag + ".null");
      BB* done_bb = u.BB(fn, tag + ".m");
      CBr(u, all_pk_nn, nn_bb, null_bb, u.LikelyWeights());
      SetIP(u, nn_bb);
      auto nn_end =
          u.ForLoop(fn, begin_val, end_val, u.I64(1), loop_inits, nullptr,
                    tag + ".nn", make_body(bounds_checked, nullptr, {}, true),
                    /*nuw_step=*/true, disable_vec_unroll);
      BB* nn_exit = u.b.GetInsertBlock();
      Br(u, done_bb);
      SetIP(u, null_bb);
      auto null_end = u.ForLoop(fn, begin_val, end_val, u.I64(1), loop_inits,
                                nullptr, tag + ".null",
                                make_body(bounds_checked, nullptr, {}, false),
                                /*nuw_step=*/true, disable_vec_unroll);
      BB* null_exit = u.b.GetInsertBlock();
      Br(u, done_bb);
      SetIP(u, done_bb);
      vector<Val*> merged;
      merged.reserve(nn_end.size());
      for (size_t i = 0; i < nn_end.size(); ++i) {
        merged.push_back(u.Phi2(nn_end[i]->getType(), nn_end[i], nn_exit,
                                null_end[i], null_exit));
      }
      return merged;
    };
    vector<Val*> end;
    if (packed && !is_packed_edge && !lazy_packed_cols &&
        unaligned_packed_count > 0) {
      // L5b + L18: keep only the safe word-level `packed.body` loop inline in
      // `outer`; delegate the optional byte-alignment head and clamped tail to
      // one shared `internal noinline cold` `packed_edge_fn` helper.
      Val* safe_end = compute_packed_safe_end();
      Val* head_end = u.I64(0);
      Val* body_end = safe_end;
      vector<Val*> cur = inits;
      LFn* edge = ensure_packed_edge_fn();
      if (unaligned_packed_count == 1) {
        const uint64_t step =
            8U / std::gcd(8U, unsigned{layouts[single_unaligned_col].bits});
        Val* rem = u.And(columns[single_unaligned_col].first, u.I64(step - 1U));
        Val* need =
            u.Sel(u.Eq(rem, u.I64(0)), u.I64(0), u.Sub(u.I64(step), rem));
        head_end = u.Sel(u.Ult(need, safe_end), need, safe_end);
        body_end = u.Add(head_end,
                         u.And(u.Sub(safe_end, head_end), u.I64(~(step - 1U))));
        BB* pre_h = u.b.GetInsertBlock();
        BB* run_h = u.BB(fn, "packed.head.call");
        BB* ok_h = u.BB(fn, "packed.head.ok");
        BB* done_h = u.BB(fn, "packed.head.done");
        CBr(u, u.Ne(head_end, u.I64(0)), run_h, done_h, u.UnlikelyWeights());
        SetIP(u, run_h);
        Val* hc =
            u.b.CreateCall(edge, {outer->getArg(0), outer->getArg(1), u.I64(0),
                                  head_end, cur[0], logical_rows_arg});
        CBr(u, u.Eq(hc, u.I64(UINT64_MAX)), overflow, ok_h,
            u.UnlikelyWeights());
        SetIP(u, ok_h);
        Br(u, done_h);
        SetIP(u, done_h);
        cur[0] = u.Phi2(u.i64, cur[0], pre_h, hc, ok_h);
      }
      cur = emit_packed_loop(head_end, body_end, cur, "packed.body",
                             /*bounds_checked=*/false,
                             /*disable_vec_unroll=*/false);
      if (sink_errors) {
        BB* ok_b = u.BB(fn, "stage.ok");
        CBr(u, cur[1], overflow, ok_b, u.UnlikelyWeights());
        SetIP(u, ok_b);
      }
      BB* run_t = u.BB(fn, "packed.tail.call");
      BB* ret_t = u.BB(fn, "packed.tail.ret");
      CBr(u, u.Ult(body_end, count_arg), run_t, ret_t, u.UnlikelyWeights());
      SetIP(u, run_t);
      auto* tc =
          u.b.CreateCall(edge, {outer->getArg(0), outer->getArg(1), body_end,
                                count_arg, cur[0], logical_rows_arg});
      tc->setTailCallKind(llvm::CallInst::TCK_Tail);
      Ret(u, tc);
      SetIP(u, ret_t);
      Ret(u, cur[0]);
      return;
    } else if (strip_mine_nw) {
      // Strip-mine full 64-row blocks (constant inner trip count 64, peeling
      // the <64 tail outside) and hoist each input null-bitmap word once per
      // 64 rows so Tier B LV avoids per-block epilogue loops and masked
      // gathers of the same bitmap word.
      auto load_blk_bm_words = [&](Val* wi) {
        vector<std::pair<Val*, Val*>> words;
        if (assume_nonnull) return words;
        words.reserve(unique_bitmaps.size());
        for (Val* bm : unique_bitmaps) {
          Val* w = u.IfElse(
              u.b.CreateIsNull(bm), "bm.w", [&] { return u.I64(0); },
              [&] { return load_in(u.i64, bm, wi, /*inbounds=*/true); });
          words.emplace_back(bm, w);
        }
        return words;
      };
      Val* full_end = u.And(count_arg, u.I64(~uint64_t{63}));
      auto full_res = u.ForLoop(
          fn, u.I64(0), full_end, u.I64(64), inits, nullptr, loop_tag + ".w64",
          [&](Val* blk, const auto& ost) -> vector<Val*> {
            Val* wi = u.LShr(blk, u.I64(6));
            const auto bm_words = load_blk_bm_words(wi);
            Val* blk_end = u.b.CreateAdd(blk, u.I64(64), "", /*HasNUW=*/true,
                                         /*HasNSW=*/false);
            vector<Val*> inner_inits;
            inner_inits.reserve(nw_base + output_count);
            if (sink_errors) inner_inits.push_back(ost[0]);
            for (size_t k = 0; k < output_count; ++k)
              inner_inits.push_back(u.I64(0));
            auto inner_end = u.ForLoop(
                fn, blk, blk_end, u.I64(1), inner_inits, nullptr, loop_tag,
                make_body(/*bounds_checked=*/true, blk, bm_words),
                /*nuw_step=*/true);
            for (size_t k = 0; k < output_count; ++k)
              store_null_word(inner_end[nw_base + k], bindings[k], wi);
            if (sink_errors) return {inner_end[0]};
            return {};
          },
          /*nuw_step=*/true);
      BB* pre_tail = u.b.GetInsertBlock();
      BB* tail_bb = u.BB(fn, loop_tag + ".tail");
      BB* done_bb = u.BB(fn, loop_tag + ".done");
      CBr(u, u.Ult(full_end, count_arg), tail_bb, done_bb);
      SetIP(u, tail_bb);
      Val* tail_wi = u.LShr(full_end, u.I64(6));
      const auto tail_bm_words = load_blk_bm_words(tail_wi);
      vector<Val*> tail_inits;
      tail_inits.reserve(nw_base + output_count);
      if (sink_errors) tail_inits.push_back(full_res[0]);
      for (size_t k = 0; k < output_count; ++k) tail_inits.push_back(u.I64(0));
      auto tail_end =
          u.ForLoop(fn, full_end, count_arg, u.I64(1), tail_inits, nullptr,
                    loop_tag + ".t",
                    make_body(/*bounds_checked=*/true, full_end, tail_bm_words),
                    /*nuw_step=*/true, /*disable_vec_unroll=*/true);
      for (size_t k = 0; k < output_count; ++k)
        store_null_word(tail_end[nw_base + k], bindings[k], tail_wi);
      BB* tail_exit = u.b.GetInsertBlock();
      Br(u, done_bb);
      SetIP(u, done_bb);
      if (sink_errors) {
        end = {u.Phi2(u.i1, tail_end[0], tail_exit, full_res[0], pre_tail)};
      }
    } else {
      for (size_t k = 0; k < nw_count; ++k) inits.push_back(u.I64(0));
      // Keep the selected-row gather fallback (`stage_gen`) scalar so Tier B
      // does not emit a bloated gather-vectorized loop + epilogue in the same
      // function frame as the dense fast path.
      Val* loop_begin = start_arg != nullptr ? start_arg : u.I64(0);
      end = packed
                ? emit_packed_loop(
                      loop_begin, count_arg, inits, loop_tag,
                      /*bounds_checked=*/true,
                      /*disable_vec_unroll=*/!is_dense || start_arg != nullptr)
                : u.ForLoop(
                      fn, loop_begin, count_arg, u.I64(1), inits, nullptr,
                      loop_tag, make_body(/*bounds_checked=*/true),
                      /*nuw_step=*/true,
                      /*disable_vec_unroll=*/!is_dense || start_arg != nullptr);
    }
    Val* out_count = filter ? end[0] : count_arg;
    if (sink_errors) {
      Val* end_err = end[filter ? 1 : 0];
      auto* ok = u.BB(fn, "stage.ok");
      CBr(u, end_err, overflow, ok, u.UnlikelyWeights());
      SetIP(u, ok);
    }
    if (elide_hot_nulls) {
      // Overflow- and zero-safe ceil(count_arg / 64) * 8.
      Val* nwords = u.Add(u.LShr(count_arg, u.I64(6)),
                          u.Z64(u.Ne(u.And(count_arg, u.I64(63)), u.I64(0))));
      Val* null_bytes = u.Shl(nwords, u.I64(3));
      for (size_t k = 0; k < output_count; ++k) {
        auto* ms =
            u.b.CreateMemSet(get_out_nulls(bindings[k]), I8(u, 0), null_bytes,
                             llvm::MaybeAlign(alignof(uint64_t)));
        TagAlias(ms, bindings[k].null_scope, bindings[k].null_noalias);
      }
    } else if ((filter && track_nw) || flat_flush_nw) {
      flush_pending_tail(out_count, span<Val* const>(end).subspan(nw_base));
    }
    Ret(u, out_count);
  };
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
    const string_view tgt_feats =
        jit_detail::SharedOrcJitEngine::Global().TargetFeatures();
    Ty* v64 = llvm::FixedVectorType::get(u.i64, W);
    Ty* v32 = llvm::FixedVectorType::get(u.i32, W);
    Ty* vf64 = llvm::FixedVectorType::get(u.b.getDoubleTy(), W);
    Ty* v1 = llvm::FixedVectorType::get(u.i1, W);
    Ty* mask_int_ty = u.b.getIntNTy(W);
    auto splat64 = [&](Val* s) { return u.b.CreateVectorSplat(W, s); };
    auto splat32 = [&](Val* s) { return u.b.CreateVectorSplat(W, s); };
    auto splat1 = [&](Val* s) { return u.b.CreateVectorSplat(W, s); };
    auto splatf = [&](Val* s) { return u.b.CreateVectorSplat(W, s); };
    auto vi64 = [&](uint64_t c) { return splat64(u.I64(c)); };
    auto vi32 = [&](uint32_t c) { return splat32(u.I32(c)); };
    auto vi1 = [&](bool c) { return splat1(c ? BTrue(u) : BFalse(u)); };
    auto vf = [&](double c) {
      return splatf(llvm::ConstantFP::get(u.b.getDoubleTy(), c));
    };
    Val* vf_inf =
        splatf(llvm::ConstantFP::getInfinity(u.b.getDoubleTy(), false));
    Val* vf_nan = splatf(llvm::ConstantFP::getQNaN(u.b.getDoubleTy()));
    llvm::SmallVector<llvm::Constant*, 8> ramp_elems;
    llvm::SmallVector<int, 8> slice_lo_mask;
    llvm::SmallVector<int, 8> slice_hi_mask;
    for (unsigned k = 0; k < W; ++k) {
      ramp_elems.push_back(u.I32(k));
      slice_lo_mask.push_back(static_cast<int>(2U * k));
      slice_hi_mask.push_back(static_cast<int>(2U * k + 1U));
    }
    Val* ramp32 = llvm::ConstantVector::get(ramp_elems);
    Ty* v2w64 = llvm::FixedVectorType::get(u.i64, W * 2U);

    // E20 + E18: typed lane (`v` is `<W x double>` when `is_double`, `<W x
    // i64>`
    // `{len, pfx4}` when `is_slice` with `slice_hi` holding `{inlined_tail8 |
    // ptr_bits}` and `slice_base` preserving pure pointer provenance with zero
    // `inttoptr`, else `<W x i64>`). Strictly zero fast-math flags.
    struct VecLane {
      Val* v{};
      Val* is_null{};
      bool is_double{};
      bool is_slice{};
      Val* slice_hi{};
      Val* slice_base{};
      Val* slice_lit_inl{};
      bool slice_always_inl{};
      bool slice_never_inl{};
    };
    struct VecChecked {
      VecLane value;
      Val* failed{};
    };
    auto to_vf64 = [&](const VecLane& x) -> Val* {
      return x.is_double ? x.v : u.b.CreateSIToFP(x.v, vf64);
    };
    auto as_i64 = [&](const VecLane& x) -> Val* {
      return x.is_double ? u.b.CreateBitCast(x.v, v64) : x.v;
    };
    auto as_bits_v = [&](Val* x) -> Val* {
      return x->getType()->isFPOrFPVectorTy() ? u.b.CreateBitCast(x, v64) : x;
    };
    auto fabs_v = [&](Val* f) -> Val* {
      return u.b.CreateCall(u.Intrinsic(Intr::fabs, {vf64}), {f});
    };
    auto is_inf_f = [&](Val* f) -> Val* {
      return u.b.CreateFCmpOEQ(fabs_v(f), vf_inf);
    };
    auto is_fin_f = [&](Val* f) -> Val* {
      return u.b.CreateFCmpOLT(fabs_v(f), vf_inf);
    };
    auto is_nan_f = [&](Val* f) -> Val* { return u.b.CreateFCmpUNO(f, f); };
    auto is_i1_false = [&](Val* x) -> bool { return x == vi1(false); };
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
    auto load_bm_slice_at = [&](Val* bm, Val* lane_base) -> Val* {
      return u.IfElse(
          u.b.CreateIsNull(bm), "rbm.0", [&]() -> Val* { return vi1(false); },
          [&]() -> Val* {
            if (W <= 8U) {
              Val* b = load_in(u.i8, bm, u.LShr(lane_base, u.I64(3)),
                               /*inbounds=*/true);
              if (W < 8U) {
                Val* sh = u.b.CreateTrunc(u.And(lane_base, u.I64(7)), u.i8);
                b = u.b.CreateLShr(b, sh);
              }
              Val* m = (W == 8U) ? b : u.b.CreateTrunc(b, mask_int_ty);
              return u.b.CreateBitCast(m, v1);
            }
            Val* w = load_in(u.i64, bm, u.LShr(lane_base, u.I64(6)),
                             /*inbounds=*/true);
            return bm_slice(w, u.And(lane_base, u.I64(63)));
          });
    };
    auto pack_mask = [&](Val* vkeep) -> Val* {
      return u.b.CreateZExt(u.b.CreateBitCast(vkeep, mask_int_ty), u.i64);
    };
    auto popcnt_mask = [&](Val* vkeep) -> Val* {
      Val* mi = u.b.CreateBitCast(vkeep, mask_int_ty);
      return u.b.CreateZExt(
          u.b.CreateCall(u.Intrinsic(Intr::ctpop, {mask_int_ty}), {mi}), u.i64);
    };
    auto load_vec_lane = [&](bool flt, Val* base, Val* idx) -> Val* {
      Val* p = u.b.CreateInBoundsGEP(u.i64, base, idx);
      auto* ld = u.b.CreateLoad(flt ? vf64 : v64, p);
      ld->setAlignment(llvm::Align(alignof(int64_t)));
      return ld;
    };
    auto store_vec_lane = [&](const VecLane& x, Val* base, Val* idx) {
      Val* p = u.b.CreateInBoundsGEP(u.i64, base, idx);
      auto* st = u.b.CreateStore(x.v, p);
      st->setAlignment(llvm::Align(alignof(int64_t)));
    };
    auto append_vec_null = [&](Val* cur_word, Val* vnull, Val* off) -> Val* {
      if (is_i1_false(vnull)) return cur_word;
      return u.Or(cur_word, u.Shl(pack_mask(vnull), off));
    };
    auto make_row_vec = [&](Val* lane_base) -> Val* {
      return u.b.CreateAdd(splat32(u.b.CreateTrunc(lane_base, u.i32)), ramp32);
    };
    auto store_vec_rows = [&](Val* cursor, Val* lane_base) {
      Val* p = u.b.CreateInBoundsGEP(u.i32, logical_rows_arg, cursor);
      auto* st = u.b.CreateStore(make_row_vec(lane_base), p);
      st->setAlignment(llvm::Align(alignof(uint32_t)));
    };
    auto emit_compress_rows = [&](Val* cursor, Val* lane_base, Val* keep_v) {
      // `cursor <= lane_base` and `lane_base + W <= full_end <= count_arg`.
      EmitCompressStore(u, fn, make_row_vec(lane_base), logical_rows_arg,
                        cursor, keep_v, W, /*is_64=*/false, tgt_feats);
    };
    auto emit_compress_val = [&](const VecLane& x, Val* dst_base, Val* cursor,
                                 Val* keep_v) {
      EmitCompressStore(u, fn, as_bits_v(x.v), dst_base, cursor, keep_v, W,
                        /*is_64=*/true, tgt_feats);
    };
    auto emit_zero_null_words = [&](Val* n_rows) {
      Val* nwords = u.Add(u.LShr(n_rows, u.I64(6)),
                          u.Z64(u.Ne(u.And(n_rows, u.I64(63)), u.I64(0))));
      Val* null_bytes = u.Shl(nwords, u.I64(3));
      for (size_t k = 0; k < output_count; ++k) {
        auto* ms =
            u.b.CreateMemSet(get_out_nulls(bindings[k]), I8(u, 0), null_bytes,
                             llvm::MaybeAlign(alignof(uint64_t)));
        TagAlias(ms, bindings[k].null_scope, bindings[k].null_noalias);
      }
    };
    // Portable branchless compaction of `W` null bits under `keep_mask` into
    // the low `popcnt(keep_mask)` bits of a uint64_t word (S7 band 2).
    auto compact_null_bits = [&](Val* keep_bits, Val* vnull) -> Val* {
      if (is_i1_false(vnull)) return u.I64(0);
      Val* null_bits = pack_mask(vnull);
      Val* out = u.I64(0);
      Val* pos = u.I64(0);
      for (unsigned j = 0; j < W; ++j) {
        Val* kb =
            u.And(j == 0 ? keep_bits : u.LShr(keep_bits, u.I64(j)), u.I64(1));
        Val* nb =
            u.And(j == 0 ? null_bits : u.LShr(null_bits, u.I64(j)), u.I64(1));
        out = u.Or(out, u.Shl(u.And(nb, kb), pos));
        pos = u.Add(pos, kb);
      }
      return out;
    };
    // Appends `k` (in [0, W], W <= 8) packed bits into `pending[o]` at `cur`,
    // flushing the full 64-bit word whenever `bo + k >= 64`.
    auto append_compacted_nulls = [&](Val* cur, Val* k_cnt, Val* keep_bits,
                                      const vector<Val*>& vnulls,
                                      vector<Val*>& pending) {
      if (pending.empty()) return;
      Val* wi = u.LShr(cur, u.I64(6));
      Val* bo = u.And(cur, u.I64(63));
      Val* sum = u.b.CreateAdd(bo, k_cnt, "", true, false);
      Val* crosses = u.b.CreateICmpUGE(sum, u.I64(64));
      Val* rsh = u.And(u.Sub(u.I64(64), bo), u.I64(63));
      Val* bo_zero = u.Eq(bo, u.I64(0));
      vector<Val*> comps(pending.size(), u.I64(0));
      vector<Val*> merged(pending.size(), u.I64(0));
      for (size_t o = 0; o < pending.size(); ++o) {
        comps[o] = compact_null_bits(keep_bits, vnulls[o]);
        merged[o] = u.Or(pending[o], u.Shl(comps[o], bo));
      }
      BB* pre = u.b.GetInsertBlock();
      BB* fl = u.BB(fn, "s7.nfl");
      BB* dn = u.BB(fn, "s7.ndn");
      CBr(u, crosses, fl, dn, u.UnlikelyWeights());
      SetIP(u, fl);
      vector<Val*> rem(pending.size(), u.I64(0));
      for (size_t o = 0; o < pending.size(); ++o) {
        store_null_word(merged[o], bindings[o], wi);
        rem[o] = u.Sel(bo_zero, u.I64(0), u.LShr(comps[o], rsh));
      }
      Br(u, dn);
      SetIP(u, dn);
      for (size_t o = 0; o < pending.size(); ++o) {
        pending[o] = u.Phi2(u.i64, rem[o], fl, merged[o], pre);
      }
    };

    // E10: lazy deopt exit for speculative <W x i64> Dec64 SIMD (i64 overflow
    // or bad kFrameSlot scale -> RunStage delegates transparently to Tier C0).
    BB* deopt_bb = nullptr;
    auto get_deopt_bb = [&]() -> BB* {
      if (!deopt_bb) {
        auto saved = u.b.saveIP();
        deopt_bb = u.BB(fn, "simd.deopt");
        SetIP(u, deopt_bb);
        Ret(u, u.I64(UINT64_MAX - 1ULL));
        u.b.restoreIP(saved);
      }
      return deopt_bb;
    };
    auto get_simd_pow10_i64 = [&](Val* exp_i64) -> Val* {
      static constexpr array<uint64_t, 19> kPow10 = [] {
        array<uint64_t, 19> t{};
        uint64_t v = 1;
        for (uint64_t& slot : t) {
          slot = v;
          v *= 10;
        }
        return t;
      }();
      auto* gv = fn->getParent()->getGlobalVariable("lamb.pow10.i64", true);
      if (!gv) {
        auto* init = llvm::ConstantDataArray::get(*u.ctx, kPow10);
        gv = new llvm::GlobalVariable(
            *fn->getParent(), init->getType(), /*isConstant=*/true,
            llvm::GlobalValue::PrivateLinkage, init, "lamb.pow10.i64");
        gv->setAlignment(llvm::Align(alignof(uint64_t)));
        gv->setUnnamedAddr(llvm::GlobalValue::UnnamedAddr::Global);
      }
      return u.LoadAt(u.i64, gv, exp_i64);
    };
    auto const_pow10_u64 = [](uint8_t exp) noexcept -> uint64_t {
      uint64_t v = 1;
      for (uint8_t k = 0; k < exp; ++k) v *= 10;
      return v;
    };
    struct SimdDecCmp {
      Val* bound_vec{};
      Val* is_const{};
      Val* const_val{};
      llvm::CmpInst::Predicate pred{llvm::CmpInst::ICMP_EQ};
      bool lit_on_rhs{};
      bool prepared{};
    };
    struct SimdDecOp {
      Val* scale_i64{};
      optional<uint8_t> static_scale{};
      Val* lit_vec{};
      SimdDecCmp cmp{};
      Val* l_mul_vec{};
      Val* r_mul_vec{};
      bool needs_l_mul{};
      bool needs_r_mul{};
      bool is_dec_op{};
    };
    struct SimdDecFrame {
      vector<SimdDecOp> ops;
      bool has_numeric{false};
      bool may_deopt_in_loop{false};
    };
    const auto prep_cmp_mem = jit_detail::HelperMemoryEffects(
        llvm::ModRefInfo::Ref, llvm::ModRefInfo::NoModRef);
    const auto prep_parts_mem = jit_detail::HelperMemoryEffects(
        llvm::ModRefInfo::NoModRef, llvm::ModRefInfo::NoModRef);
    auto cmp_pred_for_dec = [](BO eff_op) noexcept -> llvm::CmpInst::Predicate {
      switch (eff_op) {
        case BO::kEquals:
          return llvm::CmpInst::ICMP_EQ;
        case BO::kNotEquals:
          return llvm::CmpInst::ICMP_NE;
        case BO::kLessThan:
        case BO::kLessThanEquals:
          return llvm::CmpInst::ICMP_SLE;
        case BO::kGreaterThan:
        case BO::kGreaterThanEquals:
          return llvm::CmpInst::ICMP_SGT;
        default:
          return llvm::CmpInst::ICMP_EQ;
      }
    };
    auto emit_deopt_if = [&](Val* cond, const char* tag) {
      if (cond == BFalse(u)) return;
      BB* ok = u.BB(fn, tag);
      CBr(u, cond, get_deopt_bb(), ok, u.UnlikelyWeights());
      SetIP(u, ok);
    };
    auto build_simd_dec_frame =
        [&](const LambScalar& program, span<const InputBinding> cols,
            Val* literals,
            span<const HoistedNumLit> hoisted_lits) -> SimdDecFrame {
      SimdDecFrame fr;
      const size_t n = program.code.size();
      for (const auto& inst : program.code) {
        if (inst.type == ValueType::kNumeric) {
          fr.has_numeric = true;
          break;
        }
      }
      if (!fr.has_numeric) return fr;
      fr.ops.resize(n);
      // Determine which kFrameSlot/kImm kNumeric leaves are used strictly in
      // comparisons (so they use exact TinylambPrepareDec64Cmp without needing
      // to fit in i64) vs also in arithmetic/control-flow.
      vector<uint8_t> non_cmp_user(n, 0);
      for (size_t i = 0; i < n; ++i) {
        const auto& inst = program.code[i];
        if (inst.kind == kMask || inst.kind == kDerivedFrame) continue;
        const bool is_cmp_bin =
            (inst.kind == kBinary || inst.kind == kNullIf) &&
            LambScalar::IsComparisonPredicate(inst.op);
        if (is_cmp_bin) {
          if (inst.kind == kNullIf) non_cmp_user[inst.lhs] = 1;
          continue;
        }
        program.ForEachOperand(
            static_cast<uint32_t>(i),
            [&](uint32_t c, LambScalar::Mask) { non_cmp_user[c] = 1; });
      }
      auto scale_of = [&](size_t idx) -> std::pair<Val*, optional<uint8_t>> {
        const auto& c = program.code[idx];
        if (c.type == ValueType::kNumeric) {
          return {fr.ops[idx].scale_i64, fr.ops[idx].static_scale};
        }
        return {u.I64(0), uint8_t{0}};
      };
      auto prepare_align = [&](size_t l_id, size_t r_id, SimdDecOp& dst) {
        const auto [lsc, lstat] = scale_of(l_id);
        const auto [rsc, rstat] = scale_of(r_id);
        if (program.code[l_id].kind == kNull) {
          dst.scale_i64 = rsc;
          dst.static_scale = rstat;
          return;
        }
        if (program.code[r_id].kind == kNull) {
          dst.scale_i64 = lsc;
          dst.static_scale = lstat;
          return;
        }
        if (lstat.has_value() && rstat.has_value()) {
          const uint8_t ls = *lstat;
          const uint8_t rs = *rstat;
          const uint8_t cs = std::max(ls, rs);
          dst.scale_i64 = u.I64(cs);
          dst.static_scale = cs;
          if (ls < rs) {
            const auto d = static_cast<uint8_t>(rs - ls);
            if (d > 18U) {
              emit_deopt_if(BTrue(u), "dec.align.ok");
              return;
            }
            dst.l_mul_vec = vi64(const_pow10_u64(d));
            dst.needs_l_mul = true;
            fr.may_deopt_in_loop = true;
          } else if (rs < ls) {
            const auto d = static_cast<uint8_t>(ls - rs);
            if (d > 18U) {
              emit_deopt_if(BTrue(u), "dec.align.ok");
              return;
            }
            dst.r_mul_vec = vi64(const_pow10_u64(d));
            dst.needs_r_mul = true;
            fr.may_deopt_in_loop = true;
          }
          return;
        }
        Val* l_ge_r = u.b.CreateICmpUGE(lsc, rsc);
        Val* common = u.Sel(l_ge_r, lsc, rsc);
        Val* diff = u.Sel(l_ge_r, u.Sub(lsc, rsc), u.Sub(rsc, lsc));
        emit_deopt_if(u.Ult(u.I64(18), diff), "dec.align.ok");
        Val* fac = get_simd_pow10_i64(diff);
        Val* lm = u.Sel(l_ge_r, u.I64(1), fac);
        Val* rm = u.Sel(l_ge_r, fac, u.I64(1));
        dst.scale_i64 = common;
        dst.l_mul_vec = splat64(lm);
        dst.r_mul_vec = splat64(rm);
        dst.needs_l_mul = true;
        dst.needs_r_mul = true;
        fr.may_deopt_in_loop = true;
      };
      for (size_t i = 0; i < n; ++i) {
        const auto& inst = program.code[i];
        auto& op = fr.ops[i];
        if (inst.kind == kMask || inst.kind == kDerivedFrame) continue;
        const bool touches_num =
            inst.type == ValueType::kNumeric ||
            (inst.kind != kInput && inst.kind != kFrameSlot &&
             inst.kind != kImm && inst.kind != kNull && inst.kind != kEmptyIn &&
             inst.lhs < i &&
             program.code[inst.lhs].type == ValueType::kNumeric) ||
            ((inst.kind == kBinary || inst.kind == kNullIf) && inst.rhs < i &&
             program.code[inst.rhs].type == ValueType::kNumeric);
        if (!touches_num) continue;
        op.is_dec_op = true;
        switch (inst.kind) {
          case kInput: {
            const uint8_t sc = cols[inst.lhs].decimal.scale;
            op.scale_i64 = u.I64(sc);
            op.static_scale = sc;
            break;
          }
          case kNull:
          case kPromoteNumeric:
            op.scale_i64 = u.I64(0);
            op.static_scale = uint8_t{0};
            break;
          case kImm: {
            const int64_t hi = program.imm_words[inst.lhs];
            const int64_t lo = program.imm_words[inst.lhs + 1];
            const auto sc =
                static_cast<uint8_t>(program.imm_words[inst.lhs + 2]);
            op.scale_i64 = u.I64(sc);
            op.static_scale = sc;
            if (hi == (lo < 0 ? int64_t{-1} : int64_t{0}) && sc <= 18U) {
              op.lit_vec = vi64(U64(lo));
            }
            break;
          }
          case kFrameSlot: {
            if (non_cmp_user[i]) {
              Val* v128 = hoisted_lits[i].i128_val;
              Val* sc = hoisted_lits[i].scale_i64;
              Val* lo = u.b.CreateTrunc(v128, u.i64);
              Val* hi = u.b.CreateTrunc(u.b.CreateLShr(v128, 64), u.i64);
              Val* sign = u.b.CreateAShr(lo, u.I64(63));
              Val* bad = u.Or(u.Ne(hi, sign), u.Ult(u.I64(18), sc));
              emit_deopt_if(bad, "dec.lit.ok");
              op.scale_i64 = sc;
              op.lit_vec = splat64(lo);
            } else if (i < hoisted_lits.size() &&
                       hoisted_lits[i].bad_scale != nullptr) {
              emit_deopt_if(hoisted_lits[i].bad_scale, "dec.lit.bad");
            }
            break;
          }
          case kNullIfError:
          case kUnary:
          case kCallBuiltin:
            if (inst.type == ValueType::kNumeric) {
              op.scale_i64 = fr.ops[inst.lhs].scale_i64;
              op.static_scale = fr.ops[inst.lhs].static_scale;
              if ((inst.kind == kUnary && inst.unary == UO::kMinus) ||
                  (inst.kind == kCallBuiltin && inst.builtin == SF::kAbs)) {
                fr.may_deopt_in_loop = true;
              }
            }
            break;
          case kIfError:
          case kSelect:
          case kCoalesce: {
            const uint32_t y_id =
                inst.kind == kSelect ? program.SelectThen(i) : inst.lhs;
            const uint32_t n_id =
                inst.kind == kSelect ? program.SelectElse(i) : inst.rhs;
            prepare_align(y_id, n_id, op);
            break;
          }
          case kNullIf:
          case kBinary: {
            if (LambScalar::IsComparisonPredicate(inst.op)) {
              const auto& li = program.code[inst.lhs];
              const auto& ri = program.code[inst.rhs];
              const bool l_lit = li.type == ValueType::kNumeric &&
                                 (li.kind == kFrameSlot || li.kind == kImm);
              const bool r_lit = ri.type == ValueType::kNumeric &&
                                 (ri.kind == kFrameSlot || ri.kind == kImm);
              if (l_lit || r_lit) {
                const bool lit_rhs = r_lit;
                const uint32_t lit_id = lit_rhs ? inst.rhs : inst.lhs;
                const uint32_t col_id = lit_rhs ? inst.lhs : inst.rhs;
                const auto& lit_inst = program.code[lit_id];
                const BO eff_op =
                    LambScalar::IsDistinct(inst.op)
                        ? BO::kEquals
                        : (lit_rhs ? inst.op : FlipComparison(inst.op));
                const auto [col_sc, col_stat] = scale_of(col_id);
                Val* bound_val = nullptr;
                Val* mode_val = nullptr;
                if (lit_inst.kind == kImm && col_stat.has_value()) {
                  const auto r = PrepareDec64CmpExact(
                      program.imm_words[lit_inst.lhs],
                      std::bit_cast<uint64_t>(
                          program.imm_words[lit_inst.lhs + 1]),
                      static_cast<uint64_t>(
                          program.imm_words[lit_inst.lhs + 2]),
                      *col_stat, eff_op);
                  bound_val = u.I64(r.bits);
                  mode_val = u.I64(r.tag);
                } else if (lit_inst.kind == kImm) {
                  auto* callee = u.DeclareHelper(
                      "TinylambPrepareDec64CmpParts", word_res_ty,
                      {u.i64, u.i64, u.i64, u.i64, u.i32}, prep_parts_mem, {},
                      {}, /*no_sync_no_free=*/true, /*preserve_most=*/true);
                  auto* call = u.b.CreateCall(
                      callee, {u.I64(U64(program.imm_words[lit_inst.lhs])),
                               u.I64(U64(program.imm_words[lit_inst.lhs + 1])),
                               u.I64(U64(program.imm_words[lit_inst.lhs + 2])),
                               col_sc, u.I32(static_cast<uint32_t>(eff_op))});
                  bound_val = u.b.CreateExtractValue(call, 0);
                  mode_val = u.b.CreateExtractValue(call, 1);
                } else {
                  auto* callee = u.DeclareHelper(
                      "TinylambPrepareDec64Cmp", word_res_ty,
                      {u.ptr, u.i64, u.i64, u.i32}, prep_cmp_mem, {0}, {0},
                      /*no_sync_no_free=*/true, /*preserve_most=*/true);
                  auto* call = u.b.CreateCall(
                      callee, {literals, u.I64(lit_inst.lhs), col_sc,
                               u.I32(static_cast<uint32_t>(eff_op))});
                  bound_val = u.b.CreateExtractValue(call, 0);
                  mode_val = u.b.CreateExtractValue(call, 1);
                }
                emit_deopt_if(u.Eq(mode_val, u.I64(kDec64CmpInvalid)),
                              "dec.cmp.ok");
                op.cmp.bound_vec = splat64(bound_val);
                op.cmp.is_const =
                    splat1(u.Ule(mode_val, u.I64(kDec64CmpAlwaysTrue)));
                op.cmp.const_val =
                    splat1(u.Eq(mode_val, u.I64(kDec64CmpAlwaysTrue)));
                op.cmp.pred = cmp_pred_for_dec(eff_op);
                op.cmp.lit_on_rhs = lit_rhs;
                op.cmp.prepared = true;
              } else {
                prepare_align(inst.lhs, inst.rhs, op);
              }
              if (inst.kind == kNullIf && inst.type == ValueType::kNumeric) {
                op.scale_i64 = fr.ops[inst.lhs].scale_i64;
                op.static_scale = fr.ops[inst.lhs].static_scale;
              }
            } else if (inst.op == BO::kAdd || inst.op == BO::kSubtract) {
              prepare_align(inst.lhs, inst.rhs, op);
              fr.may_deopt_in_loop = true;
            } else if (inst.op == BO::kMultiply) {
              const auto [lsc, lstat] = scale_of(inst.lhs);
              const auto [rsc, rstat] = scale_of(inst.rhs);
              if (lstat.has_value() && rstat.has_value()) {
                const auto sum_sc = static_cast<unsigned>(*lstat) + *rstat;
                if (sum_sc > Numeric128::kMaxScale) {
                  emit_deopt_if(BTrue(u), "dec.mulsc.ok");
                }
                op.scale_i64 = u.I64(sum_sc);
                op.static_scale = static_cast<uint8_t>(sum_sc);
              } else {
                Val* sum_sc = u.Add(lsc, rsc);
                emit_deopt_if(u.Ult(u.I64(Numeric128::kMaxScale), sum_sc),
                              "dec.mulsc.ok");
                op.scale_i64 = sum_sc;
              }
              fr.may_deopt_in_loop = true;
            }
            break;
          }
          default:
            break;
        }
      }
      return fr;
    };
    const SimdDecFrame filter_dec_frame =
        filter ? build_simd_dec_frame(*filter, filter_cols, filter_literals,
                                      filter_hoisted_num_lits)
               : SimdDecFrame{};
    vector<SimdDecFrame> proj_dec_frames(programs.size());
    for (size_t i = 0; i < programs.size(); ++i) {
      proj_dec_frames[i] = build_simd_dec_frame(*programs[i], bindings[i].cols,
                                                bindings[i].literals,
                                                bindings[i].hoisted_num_lits);
    }

    // E18: hoist kImm and kFrameSlot slice literals once in fn's prologue into
    // `<W x i64>` `{len, pfx4}` + `{tail8}` splats plus pure byte-buffer
    // pointer provenance (zero stack allocas, zero `inttoptr`).
    struct SimdSliceLit {
      Val* lo_vec{};
      Val* hi_vec{};
      Val* body_ptr{};
      Val* is_inl_i1{};
      bool always_inl{};
      bool never_inl{};
      bool valid{};
    };
    struct SimdSliceFrame {
      vector<SimdSliceLit> lits;
      bool has_slice{false};
      bool may_deopt_in_loop{false};
    };
    auto build_simd_slice_frame =
        [&](const LambScalar& program, Val* literals, const DerivedMap& derived,
            span<Val* const> imm_str_globals) -> SimdSliceFrame {
      SimdSliceFrame fr;
      for (const auto& inst : program.code) {
        if (LambScalar::SliceInput(inst.type)) {
          fr.has_slice = true;
          if (inst.kind == kCallBuiltin &&
              (inst.builtin == SF::kLower || inst.builtin == SF::kUpper)) {
            fr.may_deopt_in_loop = true;
          }
        }
      }
      if (!fr.has_slice) return fr;
      fr.lits.resize(program.code.size());
      std::unordered_map<uint32_t, SimdSliceLit> by_slot;
      for (size_t id = 0; id < program.code.size(); ++id) {
        const auto& inst = program.code[id];
        if (!LambScalar::SliceInput(inst.type)) continue;
        if (inst.kind == kImm) {
          const std::string_view text = program.ImmText(inst);
          uint64_t w0 = 0;
          uint64_t w1 = 0;
          SimdSliceLit lit;
          if (text.size() <= StringSlice::kInlineLimit) {
            const StringSlice s = StringSlice::MakeInline(text);
            std::memcpy(&w0, &s, sizeof(w0));
            std::memcpy(&w1, reinterpret_cast<const char*>(&s) + 8, sizeof(w1));
            lit.always_inl = true;
            lit.is_inl_i1 = BTrue(u);
          } else {
            const StringSlice s = StringSlice::MakePointer(
                text.data(), static_cast<uint32_t>(text.size()));
            std::memcpy(&w0, &s, sizeof(w0));
            lit.never_inl = true;
            lit.is_inl_i1 = BFalse(u);
          }
          lit.lo_vec = vi64(w0);
          lit.hi_vec = vi64(w1);
          lit.body_ptr = imm_str_globals[id];
          lit.valid = true;
          fr.lits[id] = lit;
        } else if (inst.kind == kFrameSlot) {
          auto [it, fresh] = by_slot.try_emplace(inst.lhs);
          if (fresh) {
            SimdSliceLit lit;
            Val* body_off = load_in(u.i64, literals, u.I64(inst.lhs));
            Val* body = Gep(u, u.i64, literals, body_off);
            lit.body_ptr = body;
            Val* w0 = nullptr;
            Val* w1 = nullptr;
            Val* len32 = nullptr;
            if (auto dit = derived.find(
                    LambScalar::DerivedUseKey(DK::kSliceHeader8, inst.lhs));
                dit != derived.end()) {
              Val* hdr_slot = dit->second.w0;
              w0 = load_in(u.i64, hdr_slot, u.I64(0));
              w1 = load_in(u.i64, hdr_slot, u.I64(1));
              if constexpr (std::endian::native == std::endian::little) {
                len32 = u.b.CreateTrunc(w0, u.i32);
              } else {
                len32 = u.b.CreateTrunc(u.LShr(w0, u.I64(32)), u.i32);
              }
            } else {
              Val* len64 = load_in(u.i64, body, u.I64(0));
              emit_deopt_if(u.Ult(u.I64(UINT32_MAX), len64), "sl.lit.ok");
              auto* pack_fn = u.DeclareHelper(
                  "TinylambPackSliceHeader", word_res_ty, {u.ptr},
                  llvm::MemoryEffects::argMemOnly(llvm::ModRefInfo::Ref), {0},
                  {0}, /*no_sync_no_free=*/true, /*preserve_most=*/true);
              Val* packed_res = u.b.CreateCall(pack_fn, {body});
              w0 = u.b.CreateExtractValue(packed_res, 0);
              w1 = u.b.CreateExtractValue(packed_res, 1);
              len32 = u.b.CreateTrunc(len64, u.i32);
            }
            lit.lo_vec = splat64(w0);
            lit.hi_vec = splat64(w1);
            lit.is_inl_i1 = u.Ule(len32, u.I32(StringSlice::kInlineLimit));
            lit.valid = true;
            it->second = lit;
          }
          fr.lits[id] = it->second;
        }
      }
      return fr;
    };
    const SimdSliceFrame filter_slice_frame =
        filter ? build_simd_slice_frame(*filter, filter_literals,
                                        filter_derived, filter_imm_str_globals)
               : SimdSliceFrame{};
    vector<SimdSliceFrame> proj_slice_frames(programs.size());
    for (size_t i = 0; i < programs.size(); ++i) {
      proj_slice_frames[i] = build_simd_slice_frame(
          *programs[i], bindings[i].literals, bindings[i].derived,
          bindings[i].imm_str_globals);
    }

    auto eval_vec =
        [&](const LambScalar& program, span<const InputBinding> cols,
            Val* literals, const DerivedMap& derived,
            const std::unordered_map<Val*, Val*>& bm_words, Val* lane_base,
            Val* bit_off, bool all_nn, Val** err_out, Val** replay_out,
            const StageOptResult* opt = nullptr,
            span<const VecLane> packed_decoded = {},
            span<const uint8_t> needed = {},
            span<const size_t> active_roots = {},
            const SimdDecFrame* dec_frame = nullptr,
            const SimdSliceFrame* slice_frame = nullptr) -> vector<VecChecked> {
      const size_t n = program.code.size();
      const auto fact_at = [&](size_t id) noexcept -> const ScalarInstFacts* {
        return (opt != nullptr && id < opt->facts.size()) ? &opt->facts[id]
                                                          : nullptr;
      };
      const auto is_bool_canon = [&](size_t id) noexcept {
        // Do NOT trust `LambScalar::Predicate(inst)` here: a raw `kInput` with
        // `predicate_result = true` may carry non-canonical payloads like `2`
        // unless `stage_opt` proved/guarded `bool_canonical != kNone`.
        const ScalarInstFacts* f = fact_at(id);
        return f != nullptr && f->bool_canonical != FactStrength::kNone;
      };
      const auto is_err_never = [&](size_t id) noexcept {
        const ScalarInstFacts* f = fact_at(id);
        return f != nullptr && f->error_state == ErrorState::kNever &&
               f->error_strength != FactStrength::kNone;
      };
      const auto is_known_fin = [&](size_t id) noexcept {
        const ValueType t = program.code[id].type;
        if (t == ValueType::kInt64 || t == ValueType::kDate ||
            t == ValueType::kTime) {
          return true;
        }
        const ScalarInstFacts* f = fact_at(id);
        return f != nullptr && f->double_range.IsFiniteNoNan() &&
               f->range_strength != FactStrength::kNone;
      };
      const auto is_narrow_i32 = [&](size_t id) noexcept {
        const ScalarInstFacts* f = fact_at(id);
        return f != nullptr && f->narrow_signed_bits > 0 &&
               f->narrow_signed_bits <= 32 &&
               f->range_strength != FactStrength::kNone;
      };
      const auto is_nonneg = [&](size_t id) noexcept {
        const ScalarInstFacts* f = fact_at(id);
        return f != nullptr && f->range_strength != FactStrength::kNone &&
               !f->int_range.is_empty && f->int_range.lo >= 0;
      };
      auto is_fp_chain_op = [](const LambScalar::Inst& inst) noexcept {
        return inst.kind == kBinary && inst.type == ValueType::kDouble &&
               (inst.op == BO::kAdd || inst.op == BO::kSubtract ||
                inst.op == BO::kMultiply);
      };

      // E20: precompute single-use, same-mask, non-NULL finite-no-NaN FP
      // overflow-check coalescing (mandatory boundary at fdiv/comparisons/
      // casts/roots/multi-use/nullable siblings).
      vector<uint8_t> can_defer_fp_ovf(n, 0);
      if (opt != nullptr) {
        vector<uint32_t> use_cnt(n, 0);
        vector<uint32_t> sole_user(n, UINT32_MAX);
        vector<uint8_t> is_root(n, 0);
        vector<uint8_t> static_nn(n, 0);
        vector<uint8_t> fin_or_def(n, 0);
        if (program.outputs.empty()) {
          if (n > 0) is_root[n - 1] = 1;
        } else {
          for (uint32_t r : program.outputs) is_root[r] = 1;
        }
        for (size_t i = 0; i < n; ++i) {
          const auto& inst = program.code[i];
          if (inst.kind == kMask) {
            ++use_cnt[inst.lhs];
            is_root[inst.lhs] = 1;
            continue;
          }
          if (uint32_t m = program.MaskOf(i); m != LambScalar::kRootMask) {
            ++use_cnt[m - 1U];
          }
          program.ForEachOperand(static_cast<uint32_t>(i),
                                 [&](uint32_t c, LambScalar::Mask) {
                                   ++use_cnt[c];
                                   sole_user[c] = static_cast<uint32_t>(i);
                                 });
          if (inst.kind == kInput) {
            static_nn[i] = all_nn ? 1 : 0;
          } else if (inst.kind == kImm || inst.kind == kFrameSlot ||
                     inst.kind == kEmptyIn || inst.kind == kIsError) {
            static_nn[i] = 1;
          } else if (is_fp_chain_op(inst)) {
            static_nn[i] = (static_nn[inst.lhs] && static_nn[inst.rhs]) ? 1 : 0;
          }
          if (is_known_fin(i)) {
            fin_or_def[i] = 1;
          } else if (is_fp_chain_op(inst) && static_nn[i] &&
                     fin_or_def[inst.lhs] && fin_or_def[inst.rhs]) {
            fin_or_def[i] = 1;
          }
        }
        for (size_t i = 0; i < n; ++i) {
          const auto& inst = program.code[i];
          const ScalarInstFacts* sf = fact_at(i);
          if (!is_fp_chain_op(inst) || is_root[i] || use_cnt[i] != 1U ||
              !static_nn[i] || (sf && sf->unchecked != FactStrength::kNone) ||
              !fin_or_def[inst.lhs] || !fin_or_def[inst.rhs]) {
            continue;
          }
          const uint32_t uid = sole_user[i];
          if (uid >= n || program.MaskOf(uid) != program.MaskOf(i)) continue;
          const auto& ui = program.code[uid];
          const ScalarInstFacts* uf = fact_at(uid);
          if (!is_fp_chain_op(ui) || !static_nn[uid] || is_err_never(uid) ||
              (uf && (uf->unchecked != FactStrength::kNone ||
                      uf->error_suppressed))) {
            continue;
          }
          const uint32_t other = (ui.lhs == i) ? ui.rhs : ui.lhs;
          if (!fin_or_def[other]) continue;
          can_defer_fp_ovf[i] = 1;
        }
      }

      vector<VecChecked> vals;
      vals.reserve(n);
      struct VecCivilCache {
        Val* oob{nullptr};
        CivilPartsIr cp{};
        Val* wd3{nullptr};
        Val* wd4{nullptr};
      };
      std::unordered_map<uint64_t, VecCivilCache> vec_civil_cache;
      vector<Val*> masks(program.masks.empty() ? 0 : n, nullptr);
      auto mask_of = [&](size_t id) -> Val* {
        const uint32_t m = program.MaskOf(id);
        return m == LambScalar::kRootMask ? vi1(true) : masks[m - 1];
      };
      Val* replay_v = vi1(false);
      auto v_nonbool = [&](size_t op_id, const VecLane& x) -> Val* {
        if (is_bool_canon(op_id)) return vi1(false);
        return u.b.CreateAnd(u.b.CreateNot(x.is_null),
                             u.b.CreateICmpUGT(as_i64(x), vi64(1)));
      };

      auto emit_div_magic_i32_v = [&](Val* x64, Val* mul32_64, Val* s32_v,
                                      Val* add_flag, Val* sub_flag,
                                      bool const_flags, bool c_add, bool c_sub,
                                      bool c_shift_nz) -> Val* {
        Val* x32 = u.b.CreateTrunc(x64, v32);
        Val* prod = u.b.CreateMul(u.b.CreateSExt(x32, v64), mul32_64);
        Val* q32 = u.b.CreateTrunc(u.b.CreateLShr(prod, vi64(32)), v32);
        if (const_flags) {
          if (c_add) q32 = u.b.CreateAdd(q32, x32);
          if (c_sub) q32 = u.b.CreateSub(q32, x32);
          if (c_shift_nz) q32 = u.b.CreateAShr(q32, s32_v);
        } else {
          q32 = u.b.CreateSelect(add_flag, u.b.CreateAdd(q32, x32), q32);
          q32 = u.b.CreateSelect(sub_flag, u.b.CreateSub(q32, x32), q32);
          q32 = u.b.CreateAShr(q32, s32_v);
        }
        q32 = u.b.CreateAdd(q32, u.b.CreateLShr(q32, vi32(31)));
        return u.b.CreateSExt(q32, v64);
      };

      auto try_div_mod_v = [&](bool is_mod, uint32_t lhs_id, uint32_t rhs_id,
                               const VecLane& lv, const VecLane& rv,
                               Val** e_out) -> optional<VecLane> {
        const auto& ri = program.code[rhs_id];
        Val* en = u.b.CreateOr(lv.is_null, rv.is_null);
        Val* nn = u.b.CreateNot(en);
        const bool lhs_i32 = is_narrow_i32(lhs_id);
        const bool lhs_nn = is_nonneg(lhs_id);
        if (ri.kind == kImm) {
          const int64_t d = program.imm_words[ri.lhs];
          const SignedDivMagicI64 magic = ComputeSignedDivMagicI64(d);
          const DivClass dc = ClassifyDivMagic(magic.shift_and_flags);
          if (dc == DivClass::kZero) {
            *e_out = nn;
            return VecLane{vi64(0), en, false};
          }
          if (dc == DivClass::kPosOne) {
            *e_out = vi1(false);
            return VecLane{is_mod ? vi64(0) : lv.v, en, false};
          }
          if (dc == DivClass::kNegOne) {
            *e_out =
                u.b.CreateAnd(nn, u.b.CreateICmpEQ(lv.v, vi64(U64(kI64Min))));
            return VecLane{is_mod ? vi64(0) : u.b.CreateNeg(lv.v), en, false};
          }
          const uint64_t s =
              magic.shift_and_flags & LambScalar::kDivMagicShiftMask;
          *e_out = vi1(false);
          if (dc == DivClass::kPow2Pos) {
            if (lhs_nn) {
              return VecLane{
                  is_mod ? u.b.CreateAnd(lv.v, vi64((uint64_t{2} << s) - 1U))
                         : u.b.CreateLShr(lv.v, vi64(s + 1U)),
                  en, false};
            }
            Val* sign = u.b.CreateAShr(lv.v, vi64(s));
            Val* adj = u.b.CreateLShr(sign, vi64(63U - s));
            Val* q = u.b.CreateAShr(u.b.CreateAdd(lv.v, adj), vi64(s + 1U));
            return VecLane{
                is_mod ? u.b.CreateSub(lv.v, u.b.CreateShl(q, vi64(s + 1U)))
                       : q,
                en, false};
          }
          if (dc == DivClass::kPow2Neg) {
            const uint64_t ad = uint64_t{0} - U64(d);
            const auto k = static_cast<unsigned>(std::countr_zero(ad));
            if (k == 63U) {
              Val* is_min = u.b.CreateICmpEQ(lv.v, vi64(U64(kI64Min)));
              return VecLane{is_mod ? u.b.CreateSelect(is_min, vi64(0), lv.v)
                                    : u.b.CreateZExt(is_min, v64),
                             en, false};
            }
            if (lhs_nn) {
              Val* q_pos = u.b.CreateLShr(lv.v, vi64(k));
              return VecLane{
                  is_mod ? u.b.CreateAnd(lv.v, vi64((uint64_t{1} << k) - 1U))
                         : u.b.CreateNeg(q_pos),
                  en, false};
            }
            const unsigned sp = k - 1U;
            Val* sign = u.b.CreateAShr(lv.v, vi64(sp));
            Val* adj = u.b.CreateLShr(sign, vi64(63U - sp));
            Val* q_pos = u.b.CreateAShr(u.b.CreateAdd(lv.v, adj), vi64(k));
            return VecLane{
                is_mod ? u.b.CreateSub(lv.v, u.b.CreateShl(q_pos, vi64(k)))
                       : u.b.CreateNeg(q_pos),
                en, false};
          }
          Val* q = nullptr;
          if (dc == DivClass::kI32Magic && lhs_i32) {
            const auto s32 = static_cast<uint32_t>(
                (magic.shift_and_flags & LambScalar::kDivMagicI32ShiftMask) >>
                LambScalar::kDivMagicI32ShiftOff);
            const int32_t mul32 = std::bit_cast<int32_t>(static_cast<uint32_t>(
                magic.shift_and_flags >> LambScalar::kDivMagicI32MulOff));
            q = emit_div_magic_i32_v(
                lv.v, vi64(U64(static_cast<int64_t>(mul32))), vi32(s32),
                nullptr, nullptr, /*const_flags=*/true,
                (magic.shift_and_flags & LambScalar::kDivMagicI32Add) != 0,
                (magic.shift_and_flags & LambScalar::kDivMagicI32Sub) != 0,
                s32 > 0);
          } else {
            q = EmitSignedMulHi64Vec(u, lv.v, vi64(U64(magic.mul)), W);
            if (magic.shift_and_flags & LambScalar::kDivMagicAdd)
              q = u.b.CreateAdd(q, lv.v);
            if (magic.shift_and_flags & LambScalar::kDivMagicSub)
              q = u.b.CreateSub(q, lv.v);
            if (s > 0) q = u.b.CreateAShr(q, vi64(s));
            q = u.b.CreateAdd(q, u.b.CreateLShr(q, vi64(63)));
          }
          return VecLane{
              is_mod ? u.b.CreateSub(lv.v, u.b.CreateMul(q, vi64(U64(d)))) : q,
              en, false};
        }
        if (ri.kind == kFrameSlot) {
          const auto it =
              derived.find(LambScalar::DerivedUseKey(DK::kDivMagicI64, ri.lhs));
          if (it == derived.end()) return std::nullopt;
          const auto& dm = it->second;
          // Reuse a single `splat64(dm.shift)` across both the pow2 and
          // Granlund-Montgomery branches (shifting by `dm.shift` then `1` and
          // deriving `(neg << (shift + 1)) - neg` avoids hoisting two extra
          // per-divisor `%zmm` broadcasts that spill under 4+ divisors).
          Val* sh_v = splat64(dm.shift);
          auto emit_gm64 = [&]() -> Val* {
            Val* q = EmitSignedMulHi64Vec(u, lv.v, splat64(dm.w0), W);
            q = u.b.CreateSelect(dm.is_add, u.b.CreateAdd(q, lv.v), q);
            q = u.b.CreateSelect(dm.is_sub, u.b.CreateSub(q, lv.v), q);
            q = u.b.CreateAShr(q, sh_v);
            q = u.b.CreateAdd(q, u.b.CreateLShr(q, vi64(63)));
            if (!dm_normal_only) {
              q = u.b.CreateSelect(dm.is_pos1, lv.v, q);
              q = u.b.CreateSelect(dm.is_neg1, u.b.CreateNeg(lv.v), q);
            }
            return is_mod ? u.b.CreateSub(lv.v, u.b.CreateMul(q, rv.v)) : q;
          };
          Val* out_bits = u.IfElse(
              dm.is_pow2, "dm.pow2",
              [&]() -> Val* {
                Val* q = nullptr;
                if (lhs_nn) {
                  q = u.b.CreateLShr(u.b.CreateLShr(lv.v, sh_v), vi64(1));
                } else {
                  Val* neg = u.b.CreateLShr(lv.v, vi64(63));
                  Val* adj = u.b.CreateSub(
                      u.b.CreateShl(u.b.CreateShl(neg, sh_v), vi64(1)), neg);
                  q = u.b.CreateAShr(
                      u.b.CreateAShr(u.b.CreateAdd(lv.v, adj), sh_v), vi64(1));
                }
                return is_mod ? u.b.CreateSub(
                                    lv.v, u.b.CreateShl(u.b.CreateShl(q, sh_v),
                                                        vi64(1)))
                              : q;
              },
              [&]() -> Val* {
                if (!lhs_i32) return emit_gm64();
                Val* has_i32 = u.Ne(
                    u.And(dm.w1, u.I64(LambScalar::kDivMagicHasI32)), u.I64(0));
                return u.IfElse(
                    has_i32, "dm.i32",
                    [&]() -> Val* {
                      Val* mul32_s = u.b.CreateSExt(
                          u.b.CreateTrunc(
                              u.LShr(dm.w1,
                                     u.I64(LambScalar::kDivMagicI32MulOff)),
                              u.i32),
                          u.i64);
                      Val* s32_s = u.b.CreateTrunc(
                          u.LShr(
                              u.And(dm.w1,
                                    u.I64(LambScalar::kDivMagicI32ShiftMask)),
                              u.I64(LambScalar::kDivMagicI32ShiftOff)),
                          u.i32);
                      Val* add32 =
                          u.Ne(u.And(dm.w1, u.I64(LambScalar::kDivMagicI32Add)),
                               u.I64(0));
                      Val* sub32 =
                          u.Ne(u.And(dm.w1, u.I64(LambScalar::kDivMagicI32Sub)),
                               u.I64(0));
                      Val* q = emit_div_magic_i32_v(
                          lv.v, splat64(mul32_s), splat32(s32_s), add32, sub32,
                          /*const_flags=*/false, false, false, false);
                      return is_mod
                                 ? u.b.CreateSub(lv.v, u.b.CreateMul(q, rv.v))
                                 : q;
                    },
                    emit_gm64);
              });
          if (dm_normal_only) {
            *e_out = vi1(false);
          } else {
            Val* neg1_ovf = u.b.CreateSelect(
                dm.is_neg1, u.b.CreateICmpEQ(lv.v, vi64(U64(kI64Min))),
                vi1(false));
            *e_out = u.b.CreateAnd(
                nn, u.b.CreateSelect(dm.is_zero, vi1(true), neg1_ovf));
            replay_v = u.b.CreateOr(
                replay_v,
                u.b.CreateSelect(dm.is_err_replay,
                                 u.b.CreateAnd(mask_of(vals.size()), nn),
                                 vi1(false)));
          }
          return VecLane{out_bits, en, false};
        }
        return std::nullopt;
      };

      auto emit_checked_int_bin = [&](BO op, const VecLane& l, const VecLane& r,
                                      Val* en, Val* nn,
                                      Val** e_out) -> VecLane {
        if (op == BO::kMultiply) {
          Val* lo = u.b.CreateMul(l.v, r.v);
          Val* hi = EmitSignedMulHi64Vec(u, l.v, r.v, W);
          Val* ovf = u.b.CreateICmpNE(hi, u.b.CreateAShr(lo, vi64(63)));
          *e_out = u.b.CreateAnd(nn, ovf);
          return {lo, en, false};
        }
        if (op == BO::kAdd || op == BO::kSubtract) {
          const Intr::ID oid = op == BO::kAdd ? Intr::sadd_with_overflow
                                              : Intr::ssub_with_overflow;
          auto* call = u.b.CreateCall(u.Intrinsic(oid, {v64}), {l.v, r.v});
          *e_out = u.b.CreateAnd(nn, u.b.CreateExtractValue(call, 1));
          return {u.b.CreateExtractValue(call, 0), en, false};
        }
        Val* bad = u.b.CreateOr(
            u.b.CreateICmpEQ(r.v, vi64(0)),
            u.b.CreateAnd(u.b.CreateICmpEQ(l.v, vi64(U64(kI64Min))),
                          u.b.CreateICmpEQ(r.v, vi64(~uint64_t{0}))));
        *e_out = u.b.CreateAnd(nn, bad);
        Val* safe_d = u.b.CreateSelect(u.b.CreateOr(en, bad), vi64(1), r.v);
        return {op == BO::kModulo ? u.b.CreateSRem(l.v, safe_d)
                                  : u.b.CreateSDiv(l.v, safe_d),
                en, false};
      };

      auto emit_checked_fp_bin =
          [&](BO op, const VecLane& l, const VecLane& r, Val* en, Val* nn,
              Val** e_out, bool skip_check = false, bool defer_check = false,
              bool has_deferred_child = false, bool l_known_fin = false,
              bool r_known_fin = false) -> VecLane {
        Val* lf = to_vf64(l);
        Val* rf = to_vf64(r);
        Val* d = nullptr;
        Val* div0 = vi1(false);
        if (op == BO::kAdd) {
          d = u.b.CreateFAdd(lf, rf);
        } else if (op == BO::kSubtract) {
          d = u.b.CreateFSub(lf, rf);
        } else if (op == BO::kMultiply) {
          d = u.b.CreateFMul(lf, rf);
        } else {
          div0 = u.b.CreateFCmpOEQ(rf, vf(0.0));
          Val* safe_r = skip_check ? rf
                                   : u.b.CreateSelect(u.b.CreateOr(en, div0),
                                                      vf(1.0), rf);
          d = u.b.CreateFDiv(lf, safe_r);
        }
        if ((skip_check && !has_deferred_child) || defer_check) {
          *e_out = vi1(false);
        } else if (has_deferred_child && op != BO::kDivide) {
          // Catches both +-Inf and NaN produced by Inf*0 or Inf-Inf on a
          // chain whose leaf inputs are all known finite-no-NaN.
          *e_out = u.b.CreateAnd(nn, u.b.CreateNot(is_fin_f(d)));
        } else {
          Val* lf_ok = l_known_fin ? vi1(true) : is_fin_f(lf);
          Val* rf_ok = r_known_fin ? vi1(true) : is_fin_f(rf);
          Val* ovf = u.b.CreateAnd(u.b.CreateAnd(lf_ok, rf_ok), is_inf_f(d));
          *e_out = u.b.CreateAnd(nn, u.b.CreateOr(div0, ovf));
        }
        return {d, en, true};
      };

      auto slice_len32_v = [&](Val* lo_v) -> Val* {
        if constexpr (std::endian::native == std::endian::little) {
          return u.b.CreateTrunc(lo_v, v32);
        } else {
          return u.b.CreateTrunc(u.b.CreateLShr(lo_v, vi64(32)), v32);
        }
      };
      auto slice_pfx_be32_v = [&](Val* lo_v) -> Val* {
        if constexpr (std::endian::native == std::endian::little) {
          Val* raw_pfx = u.b.CreateTrunc(u.b.CreateLShr(lo_v, vi64(32)), v32);
          return u.b.CreateCall(u.Intrinsic(Intr::bswap, {v32}), {raw_pfx});
        } else {
          return u.b.CreateTrunc(lo_v, v32);
        }
      };
      auto slice_tail_be64_v = [&](Val* hi_v) -> Val* {
        if constexpr (std::endian::native == std::endian::little) {
          return u.b.CreateCall(u.Intrinsic(Intr::bswap, {v64}), {hi_v});
        } else {
          return hi_v;
        }
      };
      auto swar_ascii_case_v = [&](Val* w, bool upper,
                                   uint64_t hi_mask) -> Val* {
        Val* w_lo = u.b.CreateAnd(w, vi64(0x7F7F7F7F7F7F7F7FULL));
        Val* add_c =
            vi64(upper ? 0x1F1F1F1F1F1F1F1FULL : 0x3F3F3F3F3F3F3F3FULL);
        Val* sub_c =
            vi64(upper ? 0xFAFAFAFAFAFAFAFAULL : 0xDADADADADADADADAULL);
        Val* is_hit = u.b.CreateAnd(
            u.b.CreateAnd(
                u.b.CreateAnd(u.b.CreateNot(w), u.b.CreateAdd(w_lo, add_c)),
                u.b.CreateSub(sub_c, w_lo)),
            vi64(hi_mask));
        Val* bit = u.b.CreateLShr(is_hit, vi64(2));
        return upper ? u.b.CreateXor(w, bit) : u.b.CreateOr(w, bit);
      };
      auto call_compare_slice_mask = [&](Val* cand_mask, const VecLane& l,
                                         const VecLane& r, BO eff_op) -> Val* {
        const auto mem = jit_detail::HelperMemoryEffects(llvm::ModRefInfo::Ref,
                                                         llvm::ModRefInfo::Ref);
        auto* callee = u.DeclareHelper(
            "TinylambCompareSliceMask", u.i64,
            {u.i64, u.ptr, u.ptr, u.i64, u.i64}, mem, {1, 2}, {1, 2},
            /*no_sync_no_free=*/true, /*preserve_most=*/true);
        const uint64_t op_flags =
            (static_cast<uint64_t>(eff_op) & 0xFFFFULL) |
            (l.slice_lit_inl != nullptr ? (uint64_t{1} << 16U) : 0ULL) |
            (r.slice_lit_inl != nullptr ? (uint64_t{1} << 17U) : 0ULL);
        return u.b.CreateCall(callee, {cand_mask, l.slice_base, r.slice_base,
                                       lane_base, u.I64(op_flags)});
      };

      for (size_t id = 0; id < n; ++id) {
        if (!needed.empty() && needed[id] == 0U) {
          vals.push_back({{vi64(0), vi1(false), false}, vi1(false)});
          continue;
        }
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
            Val* nz = u.b.CreateICmpNE(as_i64(src.value), vi64(0));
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
        const bool flt_ty = inst.type == ValueType::kDouble;
        VecLane value{flt_ty ? vf(0.0) : vi64(0), vi1(false), flt_ty};
        Val* failed = vi1(false);
        bool date_in_range = false;
        const ScalarInstFacts* sf = fact_at(id);
        switch (inst.kind) {
          case kInput: {
            if (!packed_decoded.empty()) {
              value = packed_decoded[input_columns[inst.lhs]];
              break;
            }
            const auto& col = cols[inst.lhs];
            Val* data = col.data;
            Val* vnull = vi1(false);
            if (data == nullptr && col.inputs_base != nullptr) {
              const uint64_t base_slot = uint64_t{col.col_idx} * 2;
              data = load_in(u.ptr, col.inputs_base, u.I64(base_slot));
              if (!all_nn) {
                Val* bm = load_in(u.ptr, col.inputs_base, u.I64(base_slot + 1));
                vnull = load_bm_slice_at(bm, lane_base);
              }
            } else if (!all_nn) {
              vnull = bm_slice(bm_words.at(col.bitmap), bit_off);
            }
            if (LambScalar::SliceInput(inst.type)) {
              Val* p = u.b.CreateInBoundsGEP(u.i64, data,
                                             u.Shl(lane_base, u.I64(1)));
              auto* raw = u.b.CreateLoad(v2w64, p);
              raw->setAlignment(llvm::Align(alignof(StringSlice)));
              if (col.data == nullptr) {
                TagAlias(raw, in_scope_md, in_noalias_md);
              }
              Val* poison2w = llvm::PoisonValue::get(v2w64);
              Val* v_lo = u.b.CreateShuffleVector(raw, poison2w, slice_lo_mask);
              Val* v_hi = u.b.CreateShuffleVector(raw, poison2w, slice_hi_mask);
              value = VecLane{
                  .v = v_lo,
                  .is_null = vnull,
                  .is_double = false,
                  .is_slice = true,
                  .slice_hi = v_hi,
                  .slice_base = data,
              };
              break;
            }
            Val* lv = load_vec_lane(flt_ty, data, lane_base);
            if (col.data == nullptr) {
              TagAlias(llvm::cast<llvm::Instruction>(lv), in_scope_md,
                       in_noalias_md);
            }
            value = {lv, vnull, flt_ty};
            break;
          }
          case kFrameSlot: {
            if (LambScalar::SliceInput(inst.type)) {
              const auto& sl = slice_frame->lits[id];
              value = VecLane{
                  .v = sl.lo_vec,
                  .is_null = vi1(false),
                  .is_double = false,
                  .is_slice = true,
                  .slice_hi = sl.hi_vec,
                  .slice_base = sl.body_ptr,
                  .slice_lit_inl = sl.is_inl_i1,
                  .slice_always_inl = sl.always_inl,
                  .slice_never_inl = sl.never_inl,
              };
              break;
            }
            if (inst.type == ValueType::kNumeric) {
              Val* lv = (dec_frame != nullptr && id < dec_frame->ops.size() &&
                         dec_frame->ops[id].lit_vec != nullptr)
                            ? dec_frame->ops[id].lit_vec
                            : vi64(0);
              value = {lv, vi1(false), false};
              break;
            }
            Val* s = load_in(flt_ty ? u.b.getDoubleTy() : u.i64, literals,
                             u.I64(inst.lhs));
            value = {flt_ty ? splatf(s) : splat64(s), vi1(false), flt_ty};
            break;
          }
          case kImm: {
            if (LambScalar::SliceInput(inst.type)) {
              const auto& sl = slice_frame->lits[id];
              value = VecLane{
                  .v = sl.lo_vec,
                  .is_null = vi1(false),
                  .is_double = false,
                  .is_slice = true,
                  .slice_hi = sl.hi_vec,
                  .slice_base = sl.body_ptr,
                  .slice_lit_inl = sl.is_inl_i1,
                  .slice_always_inl = sl.always_inl,
                  .slice_never_inl = sl.never_inl,
              };
              break;
            }
            if (inst.type == ValueType::kNumeric) {
              Val* lv = (dec_frame != nullptr && id < dec_frame->ops.size() &&
                         dec_frame->ops[id].lit_vec != nullptr)
                            ? dec_frame->ops[id].lit_vec
                            : vi64(0);
              value = {lv, vi1(false), false};
              break;
            }
            const uint64_t raw = U64(program.imm_words[inst.lhs]);
            value = {flt_ty ? vf(std::bit_cast<double>(raw)) : vi64(raw),
                     vi1(false), flt_ty};
            break;
          }
          case kPromoteNumeric:
            value = vals[inst.lhs].value;
            failed = vals[inst.lhs].failed;
            break;
          case kNull:
            if (LambScalar::SliceInput(inst.type)) {
              value = VecLane{
                  .v = vi64(0),
                  .is_null = vi1(true),
                  .is_double = false,
                  .is_slice = true,
                  .slice_hi = vi64(0),
                  .slice_always_inl = true,
              };
            } else {
              value = {flt_ty ? vf(0.0) : vi64(0), vi1(true), flt_ty};
            }
            break;
          case kEmptyIn:
            value = {vi64(0), vi1(false), false};
            break;
          case kInSet: {
            const auto& child = vals[inst.lhs];
            const auto& db = derived.at(LambScalar::DerivedUseKey(
                LambScalar::DerivedKind::kInSetDesc, inst.rhs));
            const bool is_str =
                program.code[inst.lhs].type == ValueType::kVarChar;
            Val* act = u.b.CreateAnd(
                mask_of(id), u.b.CreateAnd(u.b.CreateNot(child.value.is_null),
                                           u.b.CreateNot(child.failed)));
            failed = child.failed;
            if (db.in_view == nullptr) {
              replay_v = u.b.CreateOr(replay_v, act);
              value = {vi64(0), vi1(true), false};
              break;
            }
            auto emit_in_view = [&]() -> std::tuple<Val*, Val*, Val*> {
              Val* kind =
                  u.LoadAt(u.i64, db.in_view,
                           u.I64(offsetof(CompiledInPhysicalView, kind) / 8));
              Val* has_null = u.LoadAt(
                  u.i64, db.in_view,
                  u.I64(offsetof(CompiledInPhysicalView, has_null) / 8));
              Val* miss_null = splat1(u.Ne(has_null, u.I64(0)));
              if (is_str) {
                if constexpr (std::endian::native != std::endian::little) {
                  return {vi1(false), vi1(true), act};
                } else {
                  BB* ok_bb = u.BB(fn, "vpin.sstr");
                  BB* fb_bb = u.BB(fn, "vpin.sfb");
                  BB* done_bb = u.BB(fn, "vpin.sdone");
                  CBr(u,
                      u.Eq(kind,
                           u.I64(CompiledInPhysicalView::kInlineSmallStr)),
                      ok_bb, fb_bb, u.LikelyWeights());
                  SetIP(u, ok_bb);
                  Val* len =
                      u.b.CreateZExt(u.b.CreateTrunc(child.value.v, v32), v64);
                  Val* fits8 = u.b.CreateICmpULE(len, vi64(8));
                  Val* raw8 = u.b.CreateOr(
                      u.b.CreateLShr(child.value.v, vi64(32)),
                      u.b.CreateShl(child.value.slice_hi, vi64(32)));
                  Val* sh =
                      u.b.CreateSelect(u.b.CreateICmpULT(len, vi64(8)),
                                       u.b.CreateShl(len, vi64(3)), vi64(0));
                  Val* w_mask = u.b.CreateSelect(
                      u.b.CreateICmpEQ(len, vi64(8)), vi64(~uint64_t{0}),
                      u.b.CreateSub(u.b.CreateShl(vi64(1), sh), vi64(1)));
                  Val* masked = u.b.CreateAnd(raw8, w_mask);
                  Val* vcnt = splat64(u.LoadAt(
                      u.i64, db.in_view,
                      u.I64(offsetof(CompiledInPhysicalView, mask_or_count) /
                            8)));
                  Val* matched = vi1(false);
                  for (uint64_t k = 0;
                       k < CompiledInPhysicalView::kMaxInlineKeys; ++k) {
                    Val* kw = splat64(u.LoadAt(
                        u.i64, db.in_view,
                        u.I64(offsetof(CompiledInPhysicalView, inline_keys) /
                                  8 +
                              k)));
                    Val* kl = splat64(u.Z64(u.LoadAt(
                        u.i8, db.in_view,
                        u.I64(offsetof(CompiledInPhysicalView, inline_lens) +
                              k))));
                    Val* eq_k = u.b.CreateAnd(
                        u.b.CreateICmpULT(vi64(k), vcnt),
                        u.b.CreateAnd(u.b.CreateICmpEQ(len, kl),
                                      u.b.CreateICmpEQ(masked, kw)));
                    matched = u.b.CreateOr(matched, eq_k);
                  }
                  Val* hit = u.b.CreateAnd(fits8, matched);
                  Val* ok_null = u.b.CreateSelect(
                      child.value.is_null, vi1(true),
                      u.b.CreateSelect(hit, vi1(false), miss_null));
                  Br(u, done_bb);
                  SetIP(u, fb_bb);
                  Br(u, done_bb);
                  SetIP(u, done_bb);
                  return {u.Phi2(v1, hit, ok_bb, vi1(false), fb_bb),
                          u.Phi2(v1, ok_null, ok_bb, vi1(true), fb_bb),
                          u.Phi2(v1, vi1(false), ok_bb, act, fb_bb)};
                }
              }
              Val* x = child.value.v;
              Val* min_v = splat64(u.LoadAt(
                  u.i64, db.in_view,
                  u.I64(offsetof(CompiledInPhysicalView, min_val) / 8)));
              Val* max_v = splat64(u.LoadAt(
                  u.i64, db.in_view,
                  u.I64(offsetof(CompiledInPhysicalView, max_val) / 8)));
              Val* mc = u.LoadAt(
                  u.i64, db.in_view,
                  u.I64(offsetof(CompiledInPhysicalView, mask_or_count) / 8));
              Val* vmc = splat64(mc);
              BB* inl_bb = u.BB(fn, "vpin.inl");
              BB* m64_bb = u.BB(fn, "vpin.m64");
              BB* bs_bb = u.BB(fn, "vpin.bs");
              BB* fb_bb = u.BB(fn, "vpin.fb");
              BB* done_bb = u.BB(fn, "vpin.done");
              auto* sw = u.b.CreateSwitch(kind, fb_bb, 3);
              sw->addCase(u.I64(CompiledInPhysicalView::kInlineInt), inl_bb);
              sw->addCase(u.I64(CompiledInPhysicalView::kMask64), m64_bb);
              sw->addCase(u.I64(CompiledInPhysicalView::kBitset), bs_bb);
              auto* hit_p = llvm::PHINode::Create(v1, 4, "vpin.hit", done_bb);
              auto* null_p = llvm::PHINode::Create(v1, 4, "vpin.null", done_bb);
              auto* rep_p = llvm::PHINode::Create(v1, 4, "vpin.rep", done_bb);

              SetIP(u, inl_bb);
              Val* hit_inl = vi1(false);
              for (uint64_t k = 0; k < CompiledInPhysicalView::kMaxInlineKeys;
                   ++k) {
                Val* kv = splat64(u.LoadAt(
                    u.i64, db.in_view,
                    u.I64(offsetof(CompiledInPhysicalView, inline_keys) / 8 +
                          k)));
                hit_inl = u.b.CreateOr(
                    hit_inl, u.b.CreateAnd(u.b.CreateICmpULT(vi64(k), vmc),
                                           u.b.CreateICmpEQ(x, kv)));
              }
              hit_p->addIncoming(hit_inl, inl_bb);
              null_p->addIncoming(
                  u.b.CreateSelect(
                      child.value.is_null, vi1(true),
                      u.b.CreateSelect(hit_inl, vi1(false), miss_null)),
                  inl_bb);
              rep_p->addIncoming(vi1(false), inl_bb);
              Br(u, done_bb);

              SetIP(u, m64_bb);
              Val* off64 = u.b.CreateSub(x, min_v);
              Val* in64 = u.b.CreateICmpULT(off64, vi64(64));
              Val* safe_off64 = u.b.CreateSelect(in64, off64, vi64(0));
              Val* hit64 = u.b.CreateAnd(
                  in64,
                  u.b.CreateICmpNE(
                      u.b.CreateAnd(u.b.CreateLShr(vmc, safe_off64), vi64(1)),
                      vi64(0)));
              hit_p->addIncoming(hit64, m64_bb);
              null_p->addIncoming(
                  u.b.CreateSelect(
                      child.value.is_null, vi1(true),
                      u.b.CreateSelect(hit64, vi1(false), miss_null)),
                  m64_bb);
              rep_p->addIncoming(vi1(false), m64_bb);
              Br(u, done_bb);

              SetIP(u, bs_bb);
              Val* off_b = u.b.CreateSub(x, min_v);
              Val* max_off = u.b.CreateSub(max_v, min_v);
              Val* in_b = u.b.CreateICmpULE(off_b, max_off);
              Val* bs_ptr =
                  u.LoadAt(u.ptr, db.in_view,
                           u.I64(offsetof(CompiledInPhysicalView, bitset) / 8));
              Val* w_idx = u.b.CreateLShr(off_b, vi64(6));
              Val* ptrs = u.b.CreateGEP(u.i64, bs_ptr, w_idx);
              Val* word = u.b.CreateMaskedGather(
                  v64, ptrs, llvm::Align(alignof(uint64_t)),
                  u.b.CreateSelect(act, in_b, vi1(false)), vi64(0));
              Val* hit_b = u.b.CreateAnd(
                  in_b,
                  u.b.CreateICmpNE(
                      u.b.CreateAnd(
                          u.b.CreateLShr(word, u.b.CreateAnd(off_b, vi64(63))),
                          vi64(1)),
                      vi64(0)));
              hit_p->addIncoming(hit_b, bs_bb);
              null_p->addIncoming(
                  u.b.CreateSelect(
                      child.value.is_null, vi1(true),
                      u.b.CreateSelect(hit_b, vi1(false), miss_null)),
                  bs_bb);
              rep_p->addIncoming(vi1(false), bs_bb);
              Br(u, done_bb);

              SetIP(u, fb_bb);
              hit_p->addIncoming(vi1(false), fb_bb);
              null_p->addIncoming(vi1(true), fb_bb);
              rep_p->addIncoming(act, fb_bb);
              Br(u, done_bb);

              SetIP(u, done_bb);
              return {hit_p, null_p, rep_p};
            };
            Val* hit = nullptr;
            Val* is_null = nullptr;
            Val* rep = nullptr;
            if (derived_err_free) {
              std::tie(hit, is_null, rep) = emit_in_view();
            } else {
              BB* valid_bb = u.BB(fn, "vpin.valid");
              BB* bad_bb = u.BB(fn, "vpin.bad");
              BB* m_bb = u.BB(fn, "vpin.m");
              CBr(u, u.b.CreateIsNotNull(db.in_view), valid_bb, bad_bb,
                  u.LikelyWeights());
              SetIP(u, valid_bb);
              auto [vh, vn, vr] = emit_in_view();
              BB* valid_end = u.b.GetInsertBlock();
              Br(u, m_bb);
              SetIP(u, bad_bb);
              Br(u, m_bb);
              SetIP(u, m_bb);
              hit = u.Phi2(v1, vh, valid_end, vi1(false), bad_bb);
              is_null = u.Phi2(v1, vn, valid_end, vi1(true), bad_bb);
              rep = u.Phi2(v1, vr, valid_end, act, bad_bb);
            }
            replay_v = u.b.CreateOr(replay_v, rep);
            value = {u.b.CreateSelect(hit, vi64(1), vi64(0)), is_null, false};
            break;
          }
          case kCheckBool: {
            const auto& in = vals[inst.lhs];
            if (is_bool_canon(inst.lhs)) {
              value = in.value;
              failed = in.failed;
            } else {
              failed = u.b.CreateOr(in.failed, v_nonbool(inst.lhs, in.value));
              value = {u.b.CreateAnd(in.value.v, vi64(1)), in.value.is_null,
                       false};
            }
            break;
          }
          case kIsError:
            value = {is_err_never(inst.lhs)
                         ? vi64(0)
                         : u.b.CreateZExt(vals[inst.lhs].failed, v64),
                     vi1(false), false};
            break;
          case kNullIfError: {
            const auto& in = vals[inst.lhs];
            Val* nf = (is_err_never(inst.lhs) ||
                       (sf && !sf->error_suppressed && is_i1_false(in.failed)))
                          ? in.value.is_null
                          : u.b.CreateOr(in.value.is_null, in.failed);
            value = {in.value.v, nf, in.value.is_double};
            break;
          }
          case kInRange: {
            const auto& xv = vals[inst.lhs].value;
            const auto& lov = vals[program.InRangeLo(id)].value;
            const auto& hiv = vals[program.InRangeHi(id)].value;
            Val* in_rng = EmitInRangeCmp(u, xv.v, lov.v, hiv.v,
                                         inst.InRangeFlags(), vi64(1));
            value = {u.b.CreateZExt(in_rng, v64), xv.is_null, false};
            failed = vals[inst.lhs].failed;
            break;
          }
          case kCaseLut: {
            const auto h = program.DecodeCaseLut(inst);
            const auto& kv = vals[inst.lhs].value;
            Val* rel = u.b.CreateSub(kv.v, vi64(U64(h.base)));
            Val* in_rng = u.b.CreateAnd(
                u.b.CreateNot(kv.is_null),
                u.b.CreateICmpULT(rel, vi64(static_cast<uint64_t>(h.span))));
            Val* safe_idx = u.b.CreateSelect(in_rng, rel, vi64(16));
            array<uint64_t, 17> table{};
            for (uint8_t s = 0; s < 16; ++s) table[s] = U64(h.values[s]);
            table[16] = U64(h.else_val);
            auto* init = llvm::ConstantDataArray::get(*u.ctx, table);
            auto* gv = new llvm::GlobalVariable(
                *fn->getParent(), init->getType(), /*isConstant=*/true,
                llvm::GlobalValue::PrivateLinkage, init, "lamb.case.lut64");
            gv->setAlignment(llvm::Align(alignof(int64_t)));
            gv->setUnnamedAddr(llvm::GlobalValue::UnnamedAddr::Global);
            Val* ptrs = u.b.CreateInBoundsGEP(u.i64, gv, safe_idx);
            Val* out_v =
                u.b.CreateMaskedGather(v64, ptrs, llvm::Align(alignof(int64_t)),
                                       vi1(true), llvm::PoisonValue::get(v64));
            const uint64_t nm = static_cast<uint64_t>(h.null_mask) |
                                (h.else_is_null ? (uint64_t{1} << 16U) : 0ULL);
            Val* out_n = u.b.CreateICmpNE(
                u.b.CreateAnd(u.b.CreateLShr(vi64(nm), safe_idx), vi64(1)),
                vi64(0));
            value = {flt_ty ? u.b.CreateBitCast(out_v, vf64) : out_v, out_n,
                     flt_ty};
            failed = vals[inst.lhs].failed;
            break;
          }
          case kIfError:
          case kSelect:
          case kCoalesce: {
            const auto& lhs = vals[inst.lhs];
            const bool is_sel = inst.kind == kSelect;
            const bool is_rec = inst.kind == kIfError;
            if (is_rec && is_err_never(inst.lhs) &&
                inst.type != ValueType::kNumeric) {
              Val* v = flt_ty ? to_vf64(lhs.value) : lhs.value.v;
              value = {v, lhs.value.is_null, flt_ty};
              failed = vi1(false);
              break;
            }
            const auto& yes = is_sel ? vals[program.SelectThen(id)] : lhs;
            const auto& no =
                is_sel ? vals[program.SelectElse(id)] : vals[inst.rhs];
            Val* take = u.b.CreateNot(is_rec ? lhs.failed : lhs.value.is_null);
            if (is_sel)
              take =
                  u.b.CreateAnd(take, u.b.CreateICmpNE(lhs.value.v, vi64(0)));
            auto lane_of = [&](const VecLane& arm) -> Val* {
              return flt_ty ? to_vf64(arm) : arm.v;
            };
            Val* yv = lane_of(yes.value);
            Val* nv = lane_of(no.value);
            if (inst.type == ValueType::kNumeric && dec_frame != nullptr &&
                id < dec_frame->ops.size()) {
              const auto& dop = dec_frame->ops[id];
              if (dop.needs_l_mul) {
                Val* lo = u.b.CreateMul(yv, dop.l_mul_vec);
                Val* hi = EmitSignedMulHi64Vec(u, yv, dop.l_mul_vec, W);
                Val* ovf = u.b.CreateICmpNE(hi, u.b.CreateAShr(lo, vi64(63)));
                Val* act = u.b.CreateAnd(
                    mask_of(id),
                    u.b.CreateAnd(take, u.b.CreateNot(yes.value.is_null)));
                replay_v = u.b.CreateOr(replay_v, u.b.CreateAnd(act, ovf));
                yv = lo;
              }
              if (dop.needs_r_mul) {
                Val* lo = u.b.CreateMul(nv, dop.r_mul_vec);
                Val* hi = EmitSignedMulHi64Vec(u, nv, dop.r_mul_vec, W);
                Val* ovf = u.b.CreateICmpNE(hi, u.b.CreateAShr(lo, vi64(63)));
                Val* act = u.b.CreateAnd(
                    mask_of(id),
                    u.b.CreateAnd(u.b.CreateNot(take),
                                  u.b.CreateNot(no.value.is_null)));
                replay_v = u.b.CreateOr(replay_v, u.b.CreateAnd(act, ovf));
                nv = lo;
              }
            }
            value = {
                u.b.CreateSelect(take, yv, nv),
                u.b.CreateSelect(take, yes.value.is_null, no.value.is_null),
                flt_ty};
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
              Val* nonzero = arg.value.is_double
                                 ? u.b.CreateFCmpUNE(arg.value.v, vf(0.0))
                                 : u.b.CreateICmpNE(arg.value.v, vi64(0));
              value = {u.b.CreateZExt(nonzero, v64), arg.value.is_null, false};
              break;
            }
            if (src.type == inst.type || (LambScalar::Predicate(src) &&
                                          inst.type == ValueType::kInt64)) {
              value = arg.value;
              break;
            }
            if (src.type == ValueType::kDate || inst.type == ValueType::kDate) {
              value = arg.value;
              if (inst.type == ValueType::kDate) {
                using namespace std::chrono;
                constexpr auto first =
                    sys_days{year{1} / January / 1}.time_since_epoch().count();
                if (sf && sf->unchecked != FactStrength::kNone) {
                  date_in_range = true;
                } else {
                  Val* inv = u.b.CreateAnd(
                      u.b.CreateNot(arg.value.is_null),
                      u.b.CreateOr(
                          u.b.CreateICmpSLT(arg.value.v, vi64(U64(first))),
                          u.b.CreateICmpSGT(arg.value.v,
                                            vi64(U64(kDateMaxDays)))));
                  if (inst.kind == kSafeCast)
                    value.is_null = u.b.CreateOr(arg.value.is_null, inv);
                  else
                    failed = u.b.CreateOr(failed, inv);
                }
              }
              break;
            }
            Val* num = to_vf64(arg.value);
            if (inst.type == ValueType::kDouble) {
              value = {num, arg.value.is_null, true};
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
              value = {u.b.CreateFNeg(c.v), c.is_null, true};
            } else if (inst.unary == UO::kBitwiseNot) {
              value = {u.b.CreateNot(c.v), c.is_null, false};
            } else if (inst.unary == UO::kMinus &&
                       inst.type == ValueType::kNumeric) {
              auto* fn_ovf = u.Intrinsic(Intr::ssub_with_overflow, {v64});
              auto* call = u.b.CreateCall(fn_ovf, {vi64(0), c.v});
              Val* ovf = u.b.CreateAnd(
                  mask_of(id),
                  u.b.CreateAnd(nn, u.b.CreateExtractValue(call, 1)));
              replay_v = u.b.CreateOr(replay_v, ovf);
              value = {u.b.CreateExtractValue(call, 0), c.is_null, false};
            } else if (inst.unary == UO::kMinus) {
              if (sf && sf->unchecked != FactStrength::kNone) {
                const bool has_nsw =
                    all_nn &&
                    program.MaskOf(static_cast<uint32_t>(id)) ==
                        LambScalar::kRootMask &&
                    is_i1_false(c.is_null);
                value = {
                    u.b.CreateSub(vi64(0), c.v, "", /*HasNUW=*/false, has_nsw),
                    c.is_null, false};
              } else {
                auto* fn_ovf = u.Intrinsic(Intr::ssub_with_overflow, {v64});
                auto* call = u.b.CreateCall(fn_ovf, {vi64(0), c.v});
                e = u.b.CreateAnd(nn, u.b.CreateExtractValue(call, 1));
                value = {u.b.CreateExtractValue(call, 0), c.is_null, false};
              }
            } else {
              e = v_nonbool(inst.lhs, c);
              Val* bt = is_bool_canon(inst.lhs)
                            ? u.b.CreateICmpNE(c.v, vi64(0))
                            : u.b.CreateAnd(u.b.CreateICmpNE(c.v, vi64(0)),
                                            u.b.CreateICmpULE(c.v, vi64(1)));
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
            const uint32_t rhs_id =
                inst.arity >= 2 ? program.CallArg(id, 1) : 0;
            const auto* b = inst.arity >= 2 ? &vals[rhs_id] : nullptr;
            Val* child_f = b ? u.b.CreateOr(a.failed, b->failed) : a.failed;
            Val* e = vi1(false);
            if (a.value.is_slice) {
              const ValueType src_t = program.code[inst.lhs].type;
              if (LambScalar::ByteLength(inst.builtin, src_t)) {
                Val* len64 = u.b.CreateZExt(slice_len32_v(a.value.v), v64);
                value = {len64, a.value.is_null, false};
              } else {
                // E18: speculative <=12B ASCII SWAR SIMD LOWER/UPPER with
                // transparent Tier C0 deopt on >12B or non-ASCII kVarChar.
                const bool upper = inst.builtin == SF::kUpper;
                const uint64_t pfx_hi_mask =
                    std::endian::native == std::endian::little
                        ? 0x8080808000000000ULL
                        : 0x0000000080808080ULL;
                Val* len32 = slice_len32_v(a.value.v);
                Val* too_long =
                    u.b.CreateICmpUGT(len32, vi32(StringSlice::kInlineLimit));
                Val* bad = too_long;
                if (src_t == ValueType::kVarChar) {
                  Val* hi_bits =
                      u.b.CreateOr(u.b.CreateAnd(a.value.v, vi64(pfx_hi_mask)),
                                   u.b.CreateAnd(a.value.slice_hi,
                                                 vi64(0x8080808080808080ULL)));
                  Val* non_ascii = u.b.CreateICmpNE(hi_bits, vi64(0));
                  bad = u.b.CreateOr(bad, non_ascii);
                }
                Val* act_nn =
                    u.b.CreateAnd(mask_of(id), u.b.CreateNot(a.value.is_null));
                replay_v = u.b.CreateOr(replay_v, u.b.CreateAnd(act_nn, bad));
                Val* new_lo = swar_ascii_case_v(a.value.v, upper, pfx_hi_mask);
                Val* new_hi = swar_ascii_case_v(a.value.slice_hi, upper,
                                                0x8080808080808080ULL);
                value = VecLane{
                    .v = new_lo,
                    .is_null = a.value.is_null,
                    .is_double = false,
                    .is_slice = true,
                    .slice_hi = new_hi,
                    .slice_always_inl = true,
                };
              }
              failed = child_f;
              break;
            }
            if (IsIntegerDatePart(inst.builtin)) {
              const bool skip_oob =
                  sf != nullptr && sf->unchecked != FactStrength::kNone;
              if (program.code[inst.lhs].type == ValueType::kTime) {
                Val* oob = skip_oob
                               ? vi1(false)
                               : u.b.CreateOr(
                                     u.b.CreateICmpSLT(
                                         a.value.v, vi64(U64(kTimeMinNanos))),
                                     u.b.CreateICmpSGT(
                                         a.value.v, vi64(U64(kTimeMaxNanos))));
                e = u.b.CreateAnd(u.b.CreateNot(a.value.is_null), oob);
                Val* safe = u.b.CreateSelect(u.b.CreateOr(a.value.is_null, oob),
                                             vi64(0), a.value.v);
                value = {EmitTimePartMulhi(u, safe, inst.builtin, W),
                         a.value.is_null, false};
              } else if (LambScalar::IsTimeClockPart(inst.builtin)) {
                Val* oob =
                    skip_oob
                        ? vi1(false)
                        : u.b.CreateOr(u.b.CreateICmpSLT(
                                           a.value.v, vi64(U64(kDateMinDays))),
                                       u.b.CreateICmpSGT(
                                           a.value.v, vi64(U64(kDateMaxDays))));
                e = u.b.CreateAnd(u.b.CreateNot(a.value.is_null), oob);
                value = {vi64(0), a.value.is_null, false};
              } else {
                const bool iso = inst.builtin == SF::kExtractIsoyear ||
                                 inst.builtin == SF::kExtractIsoweek;
                Val* oob =
                    skip_oob
                        ? vi1(false)
                        : u.b.CreateOr(u.b.CreateICmpSLT(
                                           a.value.v, vi64(U64(kDateMinDays))),
                                       u.b.CreateICmpSGT(
                                           a.value.v, vi64(U64(kDateMaxDays))));
                e = u.b.CreateAnd(u.b.CreateNot(a.value.is_null), oob);
                Val* safe = u.b.CreateSelect(u.b.CreateOr(a.value.is_null, oob),
                                             vi64(0), a.value.v);
                if (iso) {
                  Val* wd3 = EmitWeekdayMulhi(u, safe, 3U, W);
                  Val* iso_days =
                      u.b.CreateSub(u.b.CreateAdd(safe, vi64(3)), wd3);
                  const CivilPartsIr cp =
                      EmitNeriSchneiderCivil(u, iso_days, W);
                  Val* out_v =
                      inst.builtin == SF::kExtractIsoyear
                          ? cp.y
                          : u.b.CreateAdd(EmitDiv7Small(u, cp.ord, W), vi64(1));
                  value = {out_v, a.value.is_null, false};
                } else {
                  const uint64_t ckey =
                      (static_cast<uint64_t>(program.MaskOf(id)) << 32U) |
                      inst.lhs;
                  auto [it, fresh] = vec_civil_cache.try_emplace(ckey);
                  if (fresh) {
                    const CivilPartsIr cp = EmitNeriSchneiderCivil(u, safe, W);
                    Val* wd3 = EmitWeekdayMulhi(u, safe, 3U, W);
                    Val* wd4 = EmitWeekdayMulhi(u, safe, 4U, W);
                    it->second = VecCivilCache{oob, cp, wd3, wd4};
                  }
                  const VecCivilCache& cv = it->second;
                  e = u.b.CreateAnd(u.b.CreateNot(a.value.is_null), cv.oob);
                  Val* out_v = nullptr;
                  switch (inst.builtin) {
                    case SF::kExtractYear:
                      out_v = cv.cp.y;
                      break;
                    case SF::kExtractMonth:
                      out_v = cv.cp.m;
                      break;
                    case SF::kExtractDay:
                      out_v = cv.cp.d;
                      break;
                    case SF::kExtractQuarter:
                      out_v = cv.cp.q;
                      break;
                    case SF::kExtractDayofyear:
                      out_v = u.b.CreateAdd(cv.cp.ord, vi64(1));
                      break;
                    case SF::kExtractDayofweek:
                      out_v = u.b.CreateAdd(cv.wd4, vi64(1));
                      break;
                    case SF::kExtractWeekday:
                      out_v = u.b.CreateAdd(cv.wd3, vi64(1));
                      break;
                    default:
                      out_v = EmitDiv7Small(
                          u,
                          u.b.CreateSub(u.b.CreateAdd(cv.cp.ord, vi64(7)),
                                        cv.wd4),
                          W);
                      break;
                  }
                  value = {out_v, a.value.is_null, false};
                }
              }
            } else if (inst.builtin == SF::kUnixDate) {
              value = {a.value.v, a.value.is_null, false};
            } else if (inst.builtin == SF::kDateFromUnixDate) {
              Val* oob =
                  (sf != nullptr && sf->unchecked != FactStrength::kNone)
                      ? vi1(false)
                      : u.b.CreateOr(u.b.CreateICmpSLT(a.value.v,
                                                       vi64(U64(kDateMinDays))),
                                     u.b.CreateICmpSGT(
                                         a.value.v, vi64(U64(kDateMaxDays))));
              e = u.b.CreateAnd(u.b.CreateNot(a.value.is_null), oob);
              Val* safe = u.b.CreateSelect(u.b.CreateOr(a.value.is_null, oob),
                                           vi64(0), a.value.v);
              value = {safe, a.value.is_null, false};
            } else if (inst.builtin == SF::kSqrt) {
              Val* x = to_vf64(a.value);
              Val* z = vf(0.0);
              Val* neg = u.b.CreateFCmpOLT(x, z);
              e = u.b.CreateAnd(u.b.CreateNot(a.value.is_null), neg);
              Val* safe_x =
                  u.b.CreateSelect(u.b.CreateOr(a.value.is_null, neg), z, x);
              Val* res =
                  u.b.CreateCall(u.Intrinsic(Intr::sqrt, {vf64}), {safe_x});
              value = {res, a.value.is_null, true};
            } else if (inst.builtin == SF::kIeeeDivide) {
              Val* res = u.b.CreateFDiv(to_vf64(a.value), to_vf64(b->value));
              value = {res, u.b.CreateOr(a.value.is_null, b->value.is_null),
                       true};
            } else if (inst.builtin == SF::kBitCount) {
              value = {
                  u.b.CreateCall(u.Intrinsic(Intr::ctpop, {v64}), {a.value.v}),
                  a.value.is_null, false};
            } else if (inst.builtin == SF::kAbs) {
              if (inst.type == ValueType::kNumeric) {
                Val* ovf = u.b.CreateAnd(
                    mask_of(id),
                    u.b.CreateAnd(
                        u.b.CreateNot(a.value.is_null),
                        u.b.CreateICmpEQ(a.value.v, vi64(U64(kI64Min)))));
                replay_v = u.b.CreateOr(replay_v, ovf);
                value = {u.b.CreateSelect(u.b.CreateICmpSLT(a.value.v, vi64(0)),
                                          u.b.CreateNeg(a.value.v), a.value.v),
                         a.value.is_null, false};
              } else if (a.value.is_double) {
                value = {fabs_v(a.value.v), a.value.is_null, true};
              } else if (is_nonneg(inst.lhs)) {
                value = {a.value.v, a.value.is_null, false};
              } else {
                if (!(sf && sf->unchecked != FactStrength::kNone)) {
                  e = u.b.CreateAnd(
                      u.b.CreateNot(a.value.is_null),
                      u.b.CreateICmpEQ(a.value.v, vi64(U64(kI64Min))));
                }
                value = {u.b.CreateSelect(u.b.CreateICmpSLT(a.value.v, vi64(0)),
                                          u.b.CreateNeg(a.value.v), a.value.v),
                         a.value.is_null, false};
              }
            } else if (inst.builtin == SF::kSign) {
              if (!a.value.is_double) {
                value = {u.b.CreateSub(
                             u.b.CreateZExt(
                                 u.b.CreateICmpSGT(a.value.v, vi64(0)), v64),
                             u.b.CreateZExt(
                                 u.b.CreateICmpSLT(a.value.v, vi64(0)), v64)),
                         a.value.is_null, false};
              } else {
                Val* x = a.value.v;
                Val* z = vf(0.0);
                Val* v = u.b.CreateSelect(
                    u.b.CreateFCmpOGT(x, z), vf(1.0),
                    u.b.CreateSelect(u.b.CreateFCmpOLT(x, z), vf(-1.0), z));
                value = {u.b.CreateSelect(is_nan_f(x), x, v), a.value.is_null,
                         true};
              }
            } else if (inst.builtin == SF::kIsInf ||
                       inst.builtin == SF::kIsNan) {
              if (!a.value.is_double || is_known_fin(inst.lhs)) {
                value = {vi64(0), a.value.is_null, false};
              } else {
                Val* pred = inst.builtin == SF::kIsInf ? is_inf_f(a.value.v)
                                                       : is_nan_f(a.value.v);
                value = {u.b.CreateZExt(pred, v64), a.value.is_null, false};
              }
            } else if (inst.builtin == SF::kGreatest ||
                       inst.builtin == SF::kLeast) {
              const bool is_gt = inst.builtin == SF::kGreatest;
              Val* en = a.value.is_null;
              if (!flt_ty) {
                Val* acc = a.value.v;
                for (uint8_t k = 1; k < inst.arity; ++k) {
                  const auto& rk = vals[program.CallArg(id, k)];
                  if (k >= 2) child_f = u.b.CreateOr(child_f, rk.failed);
                  en = u.b.CreateOr(en, rk.value.is_null);
                  Val* take = is_gt ? u.b.CreateICmpSGT(rk.value.v, acc)
                                    : u.b.CreateICmpSLT(rk.value.v, acc);
                  acc = u.b.CreateSelect(take, rk.value.v, acc);
                }
                value = {acc, en, false};
              } else {
                Val* acc = to_vf64(a.value);
                Val* any_nan = is_nan_f(acc);
                for (uint8_t k = 1; k < inst.arity; ++k) {
                  const auto& rk = vals[program.CallArg(id, k)];
                  if (k >= 2) child_f = u.b.CreateOr(child_f, rk.failed);
                  en = u.b.CreateOr(en, rk.value.is_null);
                  Val* rf = to_vf64(rk.value);
                  any_nan = u.b.CreateOr(any_nan, is_nan_f(rf));
                  Val* take = is_gt ? u.b.CreateFCmpOGT(rf, acc)
                                    : u.b.CreateFCmpOLT(rf, acc);
                  acc = u.b.CreateSelect(take, rf, acc);
                }
                value = {u.b.CreateSelect(any_nan, vf_nan, acc), en, true};
              }
            } else if (inst.builtin == SF::kRound ||
                       inst.builtin == SF::kTrunc ||
                       inst.builtin == SF::kTruncate ||
                       inst.builtin == SF::kCeil ||
                       inst.builtin == SF::kCeiling ||
                       inst.builtin == SF::kFloor) {
              if (!a.value.is_double) {
                value = a.value;
              } else {
                const Intr::ID rid = inst.builtin == SF::kFloor   ? Intr::floor
                                     : inst.builtin == SF::kRound ? Intr::round
                                     : (inst.builtin == SF::kTrunc ||
                                        inst.builtin == SF::kTruncate)
                                         ? Intr::trunc
                                         : Intr::ceil;
                Val* res =
                    u.b.CreateCall(u.Intrinsic(rid, {vf64}), {a.value.v});
                if (rid == Intr::round || rid == Intr::trunc) {
                  res = u.b.CreateSelect(is_nan_f(a.value.v), a.value.v, res);
                }
                value = {res, a.value.is_null, true};
              }
            } else if (inst.builtin == SF::kSafeAdd ||
                       inst.builtin == SF::kSafeSubtract ||
                       inst.builtin == SF::kSafeMultiply ||
                       inst.builtin == SF::kSafeDivide) {
              const BO sop = inst.builtin == SF::kSafeAdd        ? BO::kAdd
                             : inst.builtin == SF::kSafeSubtract ? BO::kSubtract
                             : inst.builtin == SF::kSafeMultiply ? BO::kMultiply
                                                                 : BO::kDivide;
              Val* en = u.b.CreateOr(a.value.is_null, b->value.is_null);
              Val* nn = u.b.CreateNot(en);
              Val* inv = vi1(false);
              value = flt_ty ? emit_checked_fp_bin(
                                   sop, a.value, b->value, en, nn, &inv,
                                   /*skip_check=*/false, /*defer_check=*/false,
                                   /*has_deferred_child=*/false,
                                   is_known_fin(inst.lhs), is_known_fin(rhs_id))
                             : emit_checked_int_bin(sop, a.value, b->value, en,
                                                    nn, &inv);
              value.is_null = u.b.CreateOr(value.is_null, inv);
            } else if (inst.builtin == SF::kSafeNegate) {
              if (a.value.is_double) {
                value = {u.b.CreateFNeg(a.value.v), a.value.is_null, true};
              } else {
                Val* is_min = u.b.CreateICmpEQ(a.value.v, vi64(U64(kI64Min)));
                value = {u.b.CreateNeg(a.value.v),
                         u.b.CreateOr(a.value.is_null, is_min), false};
              }
            } else if (inst.builtin == SF::kInternalBitAnd) {
              value = {u.b.CreateAnd(a.value.v, b->value.v),
                       u.b.CreateOr(a.value.is_null, b->value.is_null), false};
            } else if (inst.builtin == SF::kInternalBitOr) {
              value = {u.b.CreateOr(a.value.v, b->value.v),
                       u.b.CreateOr(a.value.is_null, b->value.is_null), false};
            } else if (inst.builtin == SF::kInternalBitXor) {
              value = {u.b.CreateXor(a.value.v, b->value.v),
                       u.b.CreateOr(a.value.is_null, b->value.is_null), false};
            } else if (inst.builtin == SF::kInternalShiftLeft ||
                       inst.builtin == SF::kInternalShiftRight) {
              Val* en = u.b.CreateOr(a.value.is_null, b->value.is_null);
              const ScalarInstFacts* rf = fact_at(rhs_id);
              const bool sh_in_0_63 =
                  rf != nullptr && rf->range_strength != FactStrength::kNone &&
                  !rf->int_range.is_empty && rf->int_range.Within(0, 63);
              if (sh_in_0_63) {
                // Keep `& 63` so NULL or inactive derived lanes outside [0,63]
                // cannot produce LLVM poison while still eliding the error
                // check and >= 64 zero-select.
                Val* amt = u.b.CreateAnd(b->value.v, vi64(63));
                value = {inst.builtin == SF::kInternalShiftLeft
                             ? u.b.CreateShl(a.value.v, amt)
                             : u.b.CreateLShr(a.value.v, amt),
                         en, false};
              } else {
                e = u.b.CreateAnd(u.b.CreateNot(en),
                                  u.b.CreateICmpSLT(b->value.v, vi64(0)));
                Val* amt = u.b.CreateAnd(b->value.v, vi64(63));
                Val* sh = inst.builtin == SF::kInternalShiftLeft
                              ? u.b.CreateShl(a.value.v, amt)
                              : u.b.CreateLShr(a.value.v, amt);
                value = {
                    u.b.CreateSelect(u.b.CreateICmpULT(b->value.v, vi64(64)),
                                     sh, vi64(0)),
                    en, false};
              }
            } else {
              const bool is_mod = inst.builtin == SF::kMod;
              if (auto mr = try_div_mod_v(is_mod, inst.lhs, rhs_id, a.value,
                                          b->value, &e)) {
                value = *mr;
              } else {
                Val* en = u.b.CreateOr(a.value.is_null, b->value.is_null);
                value = emit_checked_int_bin(is_mod ? BO::kModulo : BO::kDivide,
                                             a.value, b->value, en,
                                             u.b.CreateNot(en), &e);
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
            if (l.is_slice) {
              const bool is_eq_kind = inst.op == BO::kEquals ||
                                      inst.op == BO::kNotEquals ||
                                      LambScalar::IsDistinct(inst.op);
              Val* act_nn = u.b.CreateAnd(mask_of(id), nn);
              if (is_eq_kind) {
                Val* head_eq = u.b.CreateICmpEQ(l.v, r.v);
                Val* hi_eq = u.b.CreateICmpEQ(l.slice_hi, r.slice_hi);
                const bool always_inl =
                    l.slice_always_inl || r.slice_always_inl;
                Val* eq_v = nullptr;
                if (always_inl) {
                  eq_v = u.b.CreateAnd(head_eq, hi_eq);
                } else {
                  Val* inl_v = nullptr;
                  if (l.slice_never_inl || r.slice_never_inl) {
                    inl_v = vi1(false);
                  } else if (l.slice_lit_inl != nullptr) {
                    inl_v = splat1(l.slice_lit_inl);
                  } else if (r.slice_lit_inl != nullptr) {
                    inl_v = splat1(r.slice_lit_inl);
                  } else {
                    inl_v = u.b.CreateICmpULE(slice_len32_v(l.v),
                                              vi32(StringSlice::kInlineLimit));
                  }
                  Val* base_eq =
                      u.b.CreateAnd(head_eq, u.b.CreateAnd(inl_v, hi_eq));
                  Val* need_long = u.b.CreateAnd(
                      act_nn, u.b.CreateAnd(head_eq, u.b.CreateNot(inl_v)));
                  Val* base_mask = pack_mask(base_eq);
                  Val* cand_mask = pack_mask(need_long);
                  BB* pre = u.b.GetInsertBlock();
                  BB* slow = u.BB(fn, "sl.eq.long");
                  BB* done = u.BB(fn, "sl.eq.done");
                  CBr(u, u.Ne(cand_mask, u.I64(0)), slow, done,
                      u.UnlikelyWeights());
                  SetIP(u, slow);
                  Val* long_mask =
                      call_compare_slice_mask(cand_mask, l, r, BO::kEquals);
                  Val* merged_mask = u.Or(base_mask, long_mask);
                  Br(u, done);
                  SetIP(u, done);
                  Val* final_mask =
                      u.Phi2(u.i64, merged_mask, slow, base_mask, pre);
                  eq_v = u.b.CreateBitCast(
                      u.b.CreateTrunc(final_mask, mask_int_ty), v1);
                }
                if (LambScalar::IsDistinct(inst.op)) {
                  Val* same = u.b.CreateSelect(
                      en, u.b.CreateAnd(l.is_null, r.is_null), eq_v);
                  value = {u.b.CreateZExt(inst.op == BO::kIsNotDistinctFrom
                                              ? same
                                              : u.b.CreateNot(same),
                                          v64),
                           vi1(false), false};
                } else {
                  Val* res_b =
                      inst.op == BO::kEquals ? eq_v : u.b.CreateNot(eq_v);
                  value = {u.b.CreateZExt(res_b, v64), en, false};
                }
              } else {
                const auto upred = *UCmpPred(inst.op);
                Val* l_len = slice_len32_v(l.v);
                Val* r_len = slice_len32_v(r.v);
                Val* l_pfx = slice_pfx_be32_v(l.v);
                Val* r_pfx = slice_pfx_be32_v(r.v);
                Val* pfx_eq = u.b.CreateICmpEQ(l_pfx, r_pfx);
                Val* pfx_cmp = u.b.CreateICmp(upred, l_pfx, r_pfx);
                Val* len_cmp = u.b.CreateICmp(upred, l_len, r_len);
                Val* min_len = u.b.CreateSelect(u.b.CreateICmpULE(l_len, r_len),
                                                l_len, r_len);
                Val* short_cmp = u.b.CreateICmpULE(min_len, vi32(4));
                Val* l_inl = l.slice_always_inl  ? vi1(true)
                             : l.slice_never_inl ? vi1(false)
                             : l.slice_lit_inl
                                 ? splat1(l.slice_lit_inl)
                                 : u.b.CreateICmpULE(
                                       l_len, vi32(StringSlice::kInlineLimit));
                Val* r_inl = r.slice_always_inl  ? vi1(true)
                             : r.slice_never_inl ? vi1(false)
                             : r.slice_lit_inl
                                 ? splat1(r.slice_lit_inl)
                                 : u.b.CreateICmpULE(
                                       r_len, vi32(StringSlice::kInlineLimit));
                Val* both_inl = u.b.CreateAnd(l_inl, r_inl);
                Val* l_t = slice_tail_be64_v(l.slice_hi);
                Val* r_t = slice_tail_be64_v(r.slice_hi);
                Val* tail_res =
                    u.b.CreateSelect(u.b.CreateICmpEQ(l_t, r_t), len_cmp,
                                     u.b.CreateICmp(upred, l_t, r_t));
                Val* fast_res = u.b.CreateSelect(
                    pfx_eq, u.b.CreateSelect(short_cmp, len_cmp, tail_res),
                    pfx_cmp);
                Val* need_long = u.b.CreateAnd(
                    act_nn,
                    u.b.CreateAnd(pfx_eq,
                                  u.b.CreateAnd(u.b.CreateNot(short_cmp),
                                                u.b.CreateNot(both_inl))));
                Val* res_v = fast_res;
                if (l.slice_base == nullptr || r.slice_base == nullptr) {
                  replay_v = u.b.CreateOr(replay_v, need_long);
                } else if (!is_i1_false(need_long)) {
                  Val* fast_mask = pack_mask(fast_res);
                  Val* cand_mask = pack_mask(need_long);
                  BB* pre = u.b.GetInsertBlock();
                  BB* slow = u.BB(fn, "sl.ord.long");
                  BB* done = u.BB(fn, "sl.ord.done");
                  CBr(u, u.Ne(cand_mask, u.I64(0)), slow, done,
                      u.UnlikelyWeights());
                  SetIP(u, slow);
                  Val* long_mask =
                      call_compare_slice_mask(cand_mask, l, r, inst.op);
                  Val* merged_mask =
                      u.Or(u.And(fast_mask, u.Not(cand_mask)), long_mask);
                  Br(u, done);
                  SetIP(u, done);
                  Val* final_mask =
                      u.Phi2(u.i64, merged_mask, slow, fast_mask, pre);
                  res_v = u.b.CreateBitCast(
                      u.b.CreateTrunc(final_mask, mask_int_ty), v1);
                }
                value = {u.b.CreateZExt(res_v, v64), en, false};
              }
              failed =
                  u.b.CreateOr(vals[inst.lhs].failed, vals[inst.rhs].failed);
              break;
            }
            if (dec_frame != nullptr && id < dec_frame->ops.size() &&
                dec_frame->ops[id].is_dec_op) {
              const auto& dop = dec_frame->ops[id];
              Val* act_nn = u.b.CreateAnd(mask_of(id), nn);
              if (dop.cmp.prepared) {
                Val* xv = dop.cmp.lit_on_rhs ? l.v : r.v;
                Val* raw_c =
                    u.b.CreateICmp(dop.cmp.pred, xv, dop.cmp.bound_vec);
                Val* res_c = u.b.CreateSelect(dop.cmp.is_const,
                                              dop.cmp.const_val, raw_c);
                if (LambScalar::IsDistinct(inst.op)) {
                  Val* same = u.b.CreateSelect(
                      en, u.b.CreateAnd(l.is_null, r.is_null), res_c);
                  value = {u.b.CreateZExt(inst.op == BO::kIsNotDistinctFrom
                                              ? same
                                              : u.b.CreateNot(same),
                                          v64),
                           vi1(false), false};
                } else {
                  value = {u.b.CreateZExt(res_c, v64), en, false};
                }
              } else if (inst.op == BO::kMultiply) {
                Val* lo = u.b.CreateMul(l.v, r.v);
                Val* hi = EmitSignedMulHi64Vec(u, l.v, r.v, W);
                Val* ovf = u.b.CreateICmpNE(hi, u.b.CreateAShr(lo, vi64(63)));
                replay_v = u.b.CreateOr(replay_v, u.b.CreateAnd(act_nn, ovf));
                value = {lo, en, false};
              } else {
                Val* al = l.v;
                Val* ar = r.v;
                if (dop.needs_l_mul) {
                  Val* lo = u.b.CreateMul(al, dop.l_mul_vec);
                  Val* hi = EmitSignedMulHi64Vec(u, al, dop.l_mul_vec, W);
                  Val* ovf = u.b.CreateICmpNE(hi, u.b.CreateAShr(lo, vi64(63)));
                  replay_v = u.b.CreateOr(replay_v, u.b.CreateAnd(act_nn, ovf));
                  al = lo;
                }
                if (dop.needs_r_mul) {
                  Val* lo = u.b.CreateMul(ar, dop.r_mul_vec);
                  Val* hi = EmitSignedMulHi64Vec(u, ar, dop.r_mul_vec, W);
                  Val* ovf = u.b.CreateICmpNE(hi, u.b.CreateAShr(lo, vi64(63)));
                  replay_v = u.b.CreateOr(replay_v, u.b.CreateAnd(act_nn, ovf));
                  ar = lo;
                }
                if (const auto pred = CmpPred(inst.op)) {
                  value = {u.b.CreateZExt(u.b.CreateICmp(*pred, al, ar), v64),
                           en, false};
                } else if (LambScalar::IsDistinct(inst.op)) {
                  Val* same =
                      u.b.CreateSelect(en, u.b.CreateAnd(l.is_null, r.is_null),
                                       u.b.CreateICmpEQ(al, ar));
                  value = {u.b.CreateZExt(inst.op == BO::kIsNotDistinctFrom
                                              ? same
                                              : u.b.CreateNot(same),
                                          v64),
                           vi1(false), false};
                } else {
                  const Intr::ID oid = inst.op == BO::kAdd
                                           ? Intr::sadd_with_overflow
                                           : Intr::ssub_with_overflow;
                  auto* call =
                      u.b.CreateCall(u.Intrinsic(oid, {v64}), {al, ar});
                  replay_v = u.b.CreateOr(
                      replay_v,
                      u.b.CreateAnd(act_nn, u.b.CreateExtractValue(call, 1)));
                  value = {u.b.CreateExtractValue(call, 0), en, false};
                }
              }
              failed =
                  u.b.CreateOr(vals[inst.lhs].failed, vals[inst.rhs].failed);
              break;
            }
            const bool flt =
                inst.type == ValueType::kDouble || l.is_double || r.is_double;
            if (inst.op == BO::kModulo && !flt) {
              if (auto mr = try_div_mod_v(true, inst.lhs, inst.rhs, l, r, &e)) {
                value = *mr;
                failed = u.b.CreateOr(e, u.b.CreateOr(vals[inst.lhs].failed,
                                                      vals[inst.rhs].failed));
                break;
              }
            }
            if (flt) {
              Val* lf = to_vf64(l);
              Val* rf = to_vf64(r);
              if (LambScalar::IsDistinct(inst.op)) {
                Val* both_nan = u.b.CreateAnd(is_nan_f(lf), is_nan_f(rf));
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
                const bool has_def_child = can_defer_fp_ovf[inst.lhs] != 0 ||
                                           can_defer_fp_ovf[inst.rhs] != 0;
                const bool skip_chk =
                    sf != nullptr && sf->unchecked != FactStrength::kNone;
                value = emit_checked_fp_bin(
                    inst.op, l, r, en, nn, &e, skip_chk,
                    can_defer_fp_ovf[id] != 0, has_def_child,
                    is_known_fin(inst.lhs), is_known_fin(inst.rhs));
              }
            } else if (const auto pred = CmpPred(inst.op)) {
              value = {u.b.CreateZExt(u.b.CreateICmp(*pred, l.v, r.v), v64), en,
                       false};
            } else if (LambScalar::IsDistinct(inst.op)) {
              Val* same =
                  u.b.CreateSelect(en, u.b.CreateAnd(l.is_null, r.is_null),
                                   u.b.CreateICmpEQ(l.v, r.v));
              value = {u.b.CreateZExt(inst.op == BO::kIsNotDistinctFrom
                                          ? same
                                          : u.b.CreateNot(same),
                                      v64),
                       vi1(false), false};
            } else if (inst.op == BO::kAnd || inst.op == BO::kOr ||
                       inst.op == BO::kXor) {
              Val* lnz = u.b.CreateICmpNE(l.v, vi64(0));
              Val* rnz = u.b.CreateICmpNE(r.v, vi64(0));
              if (inst.op == BO::kXor) {
                e = u.b.CreateOr(v_nonbool(inst.lhs, l),
                                 v_nonbool(inst.rhs, r));
                value = {u.b.CreateZExt(u.b.CreateXor(lnz, rnz), v64), en,
                         false};
              } else {
                const bool is_and = inst.op == BO::kAnd;
                Val* rhs_active =
                    u.b.CreateOr(l.is_null, is_and ? lnz : u.b.CreateNot(lnz));
                e = u.b.CreateOr(
                    v_nonbool(inst.lhs, l),
                    u.b.CreateSelect(rhs_active, v_nonbool(inst.rhs, r),
                                     vi1(false)));
                Val* lt = u.b.CreateAnd(u.b.CreateNot(l.is_null), lnz);
                Val* rt = u.b.CreateAnd(u.b.CreateNot(r.is_null), rnz);
                Val* rb = is_and ? u.b.CreateAnd(lt, rt) : u.b.CreateOr(lt, rt);
                // E1 true_only: stage_opt guarantees no consumer distinguishes
                // FALSE from NULL (and RHS is error-free when on AND's LHS).
                Val* rn = (sf && sf->true_only)
                              ? vi1(false)
                              : (is_and ? u.b.CreateOr(
                                              u.b.CreateAnd(
                                                  l.is_null,
                                                  u.b.CreateOr(r.is_null, rnz)),
                                              u.b.CreateAnd(lt, r.is_null))
                                        : u.b.CreateAnd(u.b.CreateNot(rb), en));
                value = {u.b.CreateZExt(rb, v64), rn, false};
              }
            } else if (inst.op == BO::kAdd || inst.op == BO::kSubtract ||
                       inst.op == BO::kMultiply) {
              // Every kDate operand is clamped to [kDateMinDays, kDateMaxDays]
              // (~[-11M, +11M]) upon production, so DATE - DATE -> INT64 can
              // never overflow i64 (matching scalar evaluate's range proof).
              const bool date_sub_safe =
                  inst.op == BO::kSubtract && inst.type == ValueType::kInt64 &&
                  program.code[inst.lhs].type == ValueType::kDate &&
                  program.code[inst.rhs].type == ValueType::kDate;
              if (date_sub_safe ||
                  (sf && sf->unchecked != FactStrength::kNone)) {
                const bool has_nsw =
                    all_nn &&
                    program.MaskOf(static_cast<uint32_t>(id)) ==
                        LambScalar::kRootMask &&
                    is_i1_false(l.is_null) && is_i1_false(r.is_null);
                Val* res = nullptr;
                if (inst.op == BO::kAdd) {
                  res = u.b.CreateAdd(l.v, r.v, "", /*HasNUW=*/false, has_nsw);
                } else if (inst.op == BO::kSubtract) {
                  res = u.b.CreateSub(l.v, r.v, "", /*HasNUW=*/false, has_nsw);
                } else if (sf->pow2_shift != ScalarInstFacts::kNoPow2Shift &&
                           inst.type == ValueType::kInt64) {
                  const int64_t p2 = int64_t{1} << sf->pow2_shift;
                  const auto& ri = program.code[inst.rhs];
                  Val* var =
                      (ri.kind == kImm && program.imm_words[ri.lhs] == p2)
                          ? l.v
                          : r.v;
                  res = u.b.CreateShl(var, vi64(sf->pow2_shift), "",
                                      /*HasNUW=*/false, has_nsw);
                } else if (is_narrow_i32(inst.lhs) && is_narrow_i32(inst.rhs) &&
                           inst.type == ValueType::kInt64) {
                  Val* l32 = u.b.CreateSExt(u.b.CreateTrunc(l.v, v32), v64);
                  Val* r32 = u.b.CreateSExt(u.b.CreateTrunc(r.v, v32), v64);
                  res = u.b.CreateMul(l32, r32, "", /*HasNUW=*/false, has_nsw);
                } else {
                  res = u.b.CreateMul(l.v, r.v, "", /*HasNUW=*/false, has_nsw);
                }
                value = {res, en, false};
                if (inst.type == ValueType::kDate &&
                    sf->date_range_check_free != FactStrength::kNone) {
                  date_in_range = true;
                }
              } else {
                value = emit_checked_int_bin(inst.op, l, r, en, nn, &e);
              }
            } else if (inst.op == BO::kShiftLeft ||
                       inst.op == BO::kShiftRight) {
              const ScalarInstFacts* rf = fact_at(inst.rhs);
              const bool sh_in_0_63 =
                  rf != nullptr && rf->range_strength != FactStrength::kNone &&
                  !rf->int_range.is_empty && rf->int_range.Within(0, 63);
              if (sh_in_0_63) {
                // Keep `& 63` so NULL or inactive derived lanes outside [0,63]
                // cannot produce LLVM poison while still eliding the error
                // check and >= 64 zero-select.
                Val* amt = u.b.CreateAnd(r.v, vi64(63));
                value = {inst.op == BO::kShiftLeft ? u.b.CreateShl(l.v, amt)
                                                   : u.b.CreateLShr(l.v, amt),
                         en, false};
              } else {
                e = u.b.CreateAnd(nn, u.b.CreateICmpSLT(r.v, vi64(0)));
                Val* amt = u.b.CreateAnd(r.v, vi64(63));
                Val* sh = inst.op == BO::kShiftLeft ? u.b.CreateShl(l.v, amt)
                                                    : u.b.CreateLShr(l.v, amt);
                value = {u.b.CreateSelect(u.b.CreateICmpULT(r.v, vi64(64)), sh,
                                          vi64(0)),
                         en, false};
              }
            } else {
              value = emit_checked_int_bin(inst.op, l, r, en, nn, &e);
            }
            if (inst.type == ValueType::kDate && !date_in_range) {
              Val* lo = vi64(U64(kDateMinDays));
              Val* hi = vi64(U64(kDateMaxDays));
              Val* outside = u.b.CreateOr(u.b.CreateICmpSLT(value.v, lo),
                                          u.b.CreateICmpSGT(value.v, hi));
              e = u.b.CreateOr(
                  e, u.b.CreateAnd(u.b.CreateNot(value.is_null), outside));
            }
            Val* l_err = vals[inst.lhs].failed;
            Val* r_err = vals[inst.rhs].failed;
            if (LambScalar::IsLogical(inst.op)) {
              Val* lnz = u.b.CreateICmpNE(l.v, vi64(0));
              Val* act = u.b.CreateOr(
                  l.is_null, inst.op == BO::kAnd ? lnz : u.b.CreateNot(lnz));
              r_err = u.b.CreateAnd(act, r_err);
            }
            failed = u.b.CreateOr(e, u.b.CreateOr(l_err, r_err));
            break;
          }
          default:
            break;
        }
        if (inst.kind == kNullIf) {
          Val* hit = u.b.CreateAnd(u.b.CreateNot(value.is_null),
                                   u.b.CreateICmpNE(value.v, vi64(0)));
          const auto& src = vals[inst.lhs].value;
          value = {src.v, u.b.CreateOr(src.is_null, hit), src.is_double};
        }
        if (inst.type == ValueType::kDate && !date_in_range &&
            !(sf && sf->date_clamp_redundant != FactStrength::kNone)) {
          Val* lo = vi64(U64(kDateMinDays));
          Val* hi = vi64(U64(kDateMaxDays));
          value.v = u.b.CreateSelect(
              u.b.CreateICmpSLT(value.v, lo), lo,
              u.b.CreateSelect(u.b.CreateICmpSGT(value.v, hi), hi, value.v));
        }
        if (is_err_never(id) && can_defer_fp_ovf[id] == 0) {
          failed = vi1(false);
        }
        vals.push_back({value, failed});
      }
      if (!(opt != nullptr && opt->all_unchecked)) {
        Val* sql_f = vi1(false);
        if (program.outputs.empty()) {
          sql_f = vals.back().failed;
        } else if (!active_roots.empty()) {
          for (const size_t ri : active_roots)
            sql_f = u.b.CreateOr(sql_f, vals[program.outputs[ri]].failed);
        } else {
          for (const uint32_t root : program.outputs)
            sql_f = u.b.CreateOr(sql_f, vals[root].failed);
        }
        *err_out = u.b.CreateOr(*err_out, sql_f);
      }
      *replay_out = u.b.CreateOr(*replay_out, replay_v);
      return vals;
    };
    auto project_scalar_one = [&](Val* lane, Val* cur_pos, bool assume_nn,
                                  Val* bit_off, vector<Val*>& nw_io) -> Val* {
      Val* lane_err = BFalse(u);
      for (size_t i = 0; i < programs.size(); ++i) {
        const auto& out = bindings[i];
        const auto& program = *programs[i];
        const auto values = evaluate(
            program, out.cols, out.literals, out.derived, out.imm_str_globals,
            out.hoisted_num_lits, lane, precomputed[i], {}, nullptr, nullptr,
            {}, {}, nullptr, &lane_err, /*dense_inbounds=*/true, assume_nn,
            use_opt_facts ? &proj_opts[i] : nullptr);
        auto st_one = [&](size_t id, size_t out_idx) {
          const Binding& dest = bindings[out_idx];
          auto res = values[id].value;
          TagAlias(u.StoreAt(u.i64, res.bits, dest.values, cur_pos, 0,
                             /*inbounds=*/true),
                   dest.val_scope, dest.val_noalias);
          if (!nw_io.empty()) {
            nw_io[out_idx] =
                append_null_bit(nw_io[out_idx], res.is_null, bit_off);
          }
        };
        if (program.outputs.empty())
          st_one(values.size() - 1, i);
        else
          for (size_t j = 0; j < program.outputs.size(); ++j)
            st_one(program.outputs[j], j);
      }
      if (filter)
        u.StoreAt(u.i32, u.b.CreateTrunc(lane, u.i32), logical_rows_arg,
                  cur_pos, 0, /*inbounds=*/true);
      return lane_err;
    };
    auto emit_cttz_loop =
        [&](Val* init_w, Val* blk_base, Val* init_cur, bool emit_proj,
            span<Val* const> init_nw,
            bool all_nn = false) -> std::tuple<Val*, Val*, vector<Val*>> {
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
      vector<Phi*> nw_phis;
      vector<Val*> nw_out;
      if (emit_proj) {
        nw_phis.reserve(init_nw.size());
        nw_out.reserve(init_nw.size());
        for (Val* w : init_nw) {
          auto* p = u.b.CreatePHI(u.i64, 2, "l10.nw");
          p->addIncoming(w, pre);
          nw_phis.push_back(p);
          nw_out.push_back(p);
        }
      }
      // Guard cttz(w, is_zero_undef=true) so w == 0 never invokes cttz(0).
      CBr(u, u.Ne(w_phi, u.I64(0)), body, done);
      SetIP(u, body);
      Val* bit = u.b.CreateCall(u.Intrinsic(Intr::cttz, {u.i64}),
                                {w_phi, u.b.getTrue()});
      Val* lane = u.b.CreateAdd(blk_base, bit, "", /*HasNUW=*/true, false);
      Val* step_err = BFalse(u);
      vector<Val*> step_nw;
      if (emit_proj) {
        step_nw.assign(nw_out.begin(), nw_out.end());
        Val* bo = u.And(cur_phi, u.I64(63));
        step_err = project_scalar_one(lane, cur_phi, all_nn, bo, step_nw);
        flush_pending_if_full(cur_phi, bo, step_nw);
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
      for (size_t k = 0; k < nw_phis.size(); ++k)
        nw_phis[k]->addIncoming(step_nw[k], latch);
      Br(u, hdr);
      SetIP(u, done);
      return {cur_phi, err_phi, std::move(nw_out)};
    };

    if (packed) {
      // Explicit `<W x T>` SIMD packed selection for compact (<=12-column)
      // bit-packed/FOR/raw-double/dictionary predicates, reusing `eval_vec` and
      // `emit_compress_rows` (M9). Outlines the `<W` / clamped remainder to
      // `packed_edge_fn` so RegAllocGreedy isolates the SIMD body.
      constexpr bool native_msb = std::endian::native == std::endian::big;
      Val* safe_end =
          unaligned_packed_count > 0 ? compute_packed_safe_end() : count_arg;
      Val* vec_end = u.And(safe_end, u.I64(~uint64_t{W - 1U}));
      // Check once in the prologue that all sub-word FastLanes columns share
      // the same `first_row` (always `r0 % kRowGroupSize` for PaxChunk's
      // 1024-row FastLanes row groups) and satisfy `fl_first0 % W == 0`, and
      // (on LE with W <= 8) that every column's pre-shifted `null_offset & 7
      // == 0` (RunPackedSelection already sets `null_offset` to 0 when
      // `nulls == nullptr` and peels compatible 1..7-row prefixes). Sharing
      // `fl_first0` computes `step`/`lane0` once across FastLanes columns
      // (avoiding per-column `first*4` IV spills), while non-FastLanes columns
      // (e.g. multi-row-group kDict/kPlain/kForBp tails) read their own
      // `first_row` independently so mixed-codec scans stay on the SIMD path.
      constexpr size_t kNoFlCol = ~size_t{0};
      size_t fl0_idx = kNoFlCol;
      bool any_fl32 = false;
      bool any_fl64 = false;
      for (size_t i = 0; i < layouts.size(); ++i) {
        if (layouts[i].fastlanes && layouts[i].bits != 32 &&
            layouts[i].bits != 64) {
          if (fl0_idx == kNoFlCol) fl0_idx = i;
          if (layouts[i].bits <= 31) {
            any_fl32 = true;
          } else {
            any_fl64 = true;
          }
        }
      }
      auto load_first32 = [&](size_t i) -> Val* {
        return lazy_packed_cols ? read_packed_u32(i, 8)
                                : u.b.CreateTrunc(columns[i].first, u.i32);
      };
      Val* fl_first0_32 = fl0_idx != kNoFlCol ? load_first32(fl0_idx) : nullptr;
      Val* fl_first0 = fl_first0_32 != nullptr
                           ? u.b.CreateZExt(fl_first0_32, u.i64)
                           : u.I64(0);
      Val* bad_or = nullptr;
      auto or_bad = [&](Val* cond_bits) {
        bad_or = bad_or != nullptr ? u.Or(bad_or, cond_bits) : cond_bits;
      };
      if (fl_first0_32 != nullptr) {
        for (size_t i = fl0_idx + 1U; i < layouts.size(); ++i) {
          if (layouts[i].fastlanes && layouts[i].bits != 32 &&
              layouts[i].bits != 64) {
            or_bad(u.b.CreateXor(load_first32(i), fl_first0_32));
          }
        }
        or_bad(u.And(fl_first0_32, u.b.getInt32(W - 1U)));
      }
      if constexpr (!native_msb) {
        if (W > 8U) {
          vec_end = u.I64(0);
        } else {
          for (size_t i = 0; i < layouts.size(); ++i) {
            or_bad(read_packed_u32(i, 9));
          }
        }
      }
      if (bad_or != nullptr) {
        vec_end = u.Sel(u.Eq(bad_or, u.b.getInt32(0)), vec_end, u.I64(0));
      }
      if constexpr (native_msb) {
        Val* all_be_nonnull = BTrue(u);
        for (size_t i = 0; i < layouts.size(); ++i) {
          Val* nulls = lazy_packed_cols ? read_packed_field(u.ptr, i, 1)
                                        : columns[i].nulls;
          all_be_nonnull = u.And(all_be_nonnull, u.b.CreateIsNull(nulls));
        }
        if (all_be_nonnull != BTrue(u)) {
          vec_end = u.Sel(all_be_nonnull, vec_end, u.I64(0));
        }
      }
      // Pre-broadcast scalar FOR/dictionary base integers into vector
      // registers in the prologue so `DisableFnLoopLicm` on wide lazy packed
      // stages still keeps constant splats out of `packed.simd`.
      array<Val*, kMaxPackedSimdCols> packed_vbases{};
      for (size_t i = 0; i < layouts.size(); ++i) {
        if (layouts[i].dictionary || !layouts[i].raw_double) {
          Val* base = lazy_packed_cols ? read_packed_field(u.i64, i, 3)
                                       : columns[i].base;
          packed_vbases[i] = splat64(base);
        }
      }
      const bool any_dict =
          std::any_of(layouts.begin(), layouts.end(),
                      [](const JitPackedLayout& l) { return l.dictionary; });
      const bool all_unchecked_pk = use_opt_facts && filter_opt.all_unchecked &&
                                    !any_dict && filter->num_derived == 0;
      const std::unordered_map<Val*, Val*> empty_bmw;
      auto decode_and_step = [&](Val* lane, Val* cur, Val* verr,
                                 Val* vrep) -> std::tuple<Val*, Val*, Val*> {
        // Decode all column payloads straight-line before branching on NULL
        // bitmaps so LLVM does not hoist all columns' unpack address GPRs
        // across interleaved `rbm.0` checks.
        Val* fl_base_row =
            fl0_idx != kNoFlCol ? u.Add(fl_first0, lane) : nullptr;
        Val* fl32_step = any_fl32 ? u.LShr(fl_base_row, u.I64(5)) : nullptr;
        Val* fl32_lane_off =
            any_fl32 ? u.Shl(u.And(fl_base_row, u.I64(31)), u.I64(2)) : nullptr;
        Val* fl64_step = any_fl64 ? u.LShr(fl_base_row, u.I64(4)) : nullptr;
        Val* fl64_lane_off =
            any_fl64 ? u.Shl(u.And(fl_base_row, u.I64(15)), u.I64(3)) : nullptr;
        array<Val*, kMaxPackedSimdCols> vcodes{};
        for (size_t i = 0; i < layouts.size(); ++i) {
          const auto& layout = layouts[i];
          const uint8_t bw = layout.bits;
          if (bw == 0) {
            vcodes[i] = vi64(0);
            continue;
          }
          Val* col_codes = lazy_packed_cols ? read_packed_field(u.ptr, i, 0)
                                            : columns[i].codes;
          struct {
            Val* codes;
          } col{col_codes};
          Val* vcode = nullptr;
          if (layout.fastlanes && bw != 32 && bw != 64) {
            // L21: FastLanes contiguous <W x i32/i64> unpack (zero gathers).
            if (bw <= 31) {
              Val* bp = (bw == 1) ? fl32_step : u.Mul(fl32_step, u.I64(bw));
              Val* word_idx = u.LShr(bp, u.I64(5));
              Val* off64 = u.And(bp, u.I64(31));
              Val* byte_off = u.Or(u.Shl(word_idx, u.I64(7)), fl32_lane_off);
              auto* ld0 = u.b.CreateLoad(
                  v32, u.b.CreateInBoundsGEP(u.i8, col.codes, byte_off));
              ld0->setAlignment(llvm::Align(1));
              TagAlias(ld0, in_scope_md, in_noalias_md);
              Val* w0 = ld0;
              if constexpr (native_msb) {
                w0 = u.b.CreateCall(u.Intrinsic(Intr::bswap, {v32}), {w0});
              }
              Val* voff = splat32(u.b.CreateTrunc(off64, u.i32));
              Val* q = nullptr;
              if ((32U % bw) == 0U) {
                q = u.b.CreateLShr(w0, voff);
              } else {
                Val* cross = u.Ult(u.I64(32U - bw), off64);
                Val* off1 = u.Sel(cross, u.Add(byte_off, u.I64(128)), byte_off);
                auto* ld1 = u.b.CreateLoad(
                    v32, u.b.CreateInBoundsGEP(u.i8, col.codes, off1));
                ld1->setAlignment(llvm::Align(1));
                TagAlias(ld1, in_scope_md, in_noalias_md);
                Val* w1 = ld1;
                if constexpr (native_msb) {
                  w1 = u.b.CreateCall(u.Intrinsic(Intr::bswap, {v32}), {w1});
                }
                q = u.b.CreateCall(u.Intrinsic(Intr::fshr, {v32}),
                                   {w1, w0, voff});
              }
              vcode = u.b.CreateZExt(
                  u.b.CreateAnd(q, vi32((uint32_t{1} << bw) - 1U)), v64);
            } else {
              Val* bp = u.Mul(fl64_step, u.I64(bw));
              Val* word_idx = u.LShr(bp, u.I64(6));
              Val* off = u.And(bp, u.I64(63));
              Val* byte_off = u.Or(u.Shl(word_idx, u.I64(7)), fl64_lane_off);
              auto* ld0 = u.b.CreateLoad(
                  v64, u.b.CreateInBoundsGEP(u.i8, col.codes, byte_off));
              ld0->setAlignment(llvm::Align(1));
              TagAlias(ld0, in_scope_md, in_noalias_md);
              Val* w0 = ld0;
              if constexpr (native_msb) {
                w0 = u.b.CreateCall(u.Intrinsic(Intr::bswap, {v64}), {w0});
              }
              Val* cross = u.Ult(u.I64(64U - bw), off);
              Val* off1 = u.Sel(cross, u.Add(byte_off, u.I64(128)), byte_off);
              auto* ld1 = u.b.CreateLoad(
                  v64, u.b.CreateInBoundsGEP(u.i8, col.codes, off1));
              ld1->setAlignment(llvm::Align(1));
              TagAlias(ld1, in_scope_md, in_noalias_md);
              Val* w1 = ld1;
              if constexpr (native_msb) {
                w1 = u.b.CreateCall(u.Intrinsic(Intr::bswap, {v64}), {w1});
              }
              Val* q = u.b.CreateCall(u.Intrinsic(Intr::fshr, {v64}),
                                      {w1, w0, splat64(off)});
              vcode = u.b.CreateAnd(q, vi64((uint64_t{1} << bw) - 1ULL));
            }
          } else if (IsByteAlignedWidth(bw)) {
            Ty* et = bw == 8 ? u.i8
                             : (bw == 16 ? u.i16 : (bw == 32 ? u.i32 : u.i64));
            Ty* vt = llvm::FixedVectorType::get(et, W);
            Val* col_first = lazy_packed_cols
                                 ? u.b.CreateZExt(read_packed_u32(i, 8), u.i64)
                                 : columns[i].first;
            Val* p =
                u.b.CreateInBoundsGEP(et, col.codes, u.Add(col_first, lane));
            auto* ld = u.b.CreateLoad(vt, p);
            ld->setAlignment(llvm::Align(1));
            TagAlias(ld, in_scope_md, in_noalias_md);
            Val* v = ld;
            if (bw > 8 && layout.msb_first != native_msb) {
              v = u.b.CreateCall(u.Intrinsic(Intr::bswap, {vt}), {v});
            }
            vcode = bw == 64 ? v : u.b.CreateZExt(v, v64);
          } else {
            Val* col_first = lazy_packed_cols
                                 ? u.b.CreateZExt(read_packed_u32(i, 8), u.i64)
                                 : columns[i].first;
            Val* base_idx = splat64(u.Add(col_first, lane));
            Val* ramp64 = u.b.CreateZExt(ramp32, v64);
            Val* bp = u.b.CreateMul(u.b.CreateAdd(base_idx, ramp64), vi64(bw));
            Val* byte_pos = u.b.CreateLShr(bp, vi64(3));
            Val* bit_off = u.b.CreateAnd(bp, vi64(7));
            Val* ptrs = u.b.CreateInBoundsGEP(u.i8, col.codes, byte_pos);
            auto* word_g =
                u.b.CreateMaskedGather(v64, ptrs, llvm::Align(1), vi1(true),
                                       llvm::PoisonValue::get(v64));
            TagAlias(word_g, in_scope_md, in_noalias_md);
            Val* word = word_g;
            if (layout.msb_first != native_msb) {
              word = u.b.CreateCall(u.Intrinsic(Intr::bswap, {v64}), {word});
            }
            Val* carry = nullptr;
            if (BitUnpackSafeBytes(bw) > 8U) {
              Ty* v8 = llvm::FixedVectorType::get(u.i8, W);
              Val* c_ptrs = u.b.CreateInBoundsGEP(
                  u.i8, col.codes, u.b.CreateAdd(byte_pos, vi64(8)));
              auto* cg =
                  u.b.CreateMaskedGather(v8, c_ptrs, llvm::Align(1), vi1(true),
                                         llvm::PoisonValue::get(v8));
              TagAlias(cg, in_scope_md, in_noalias_md);
              Val* c64 = u.b.CreateZExt(cg, v64);
              carry = layout.msb_first ? u.b.CreateShl(c64, vi64(56)) : c64;
            }
            if (layout.msb_first) {
              Val* aligned =
                  carry ? u.b.CreateCall(u.Intrinsic(Intr::fshl, {v64}),
                                         {word, carry, bit_off})
                        : u.b.CreateShl(word, bit_off);
              vcode = u.b.CreateLShr(aligned, vi64(64U - bw));
            } else {
              Val* aligned =
                  carry ? u.b.CreateCall(u.Intrinsic(Intr::fshr, {v64}),
                                         {carry, word, bit_off})
                        : u.b.CreateLShr(word, bit_off);
              const uint64_t mask =
                  bw == 64U ? ~uint64_t{0} : ((uint64_t{1} << bw) - 1U);
              vcode = u.b.CreateAnd(aligned, vi64(mask));
            }
          }
          vcodes[i] = vcode;
        }
        array<VecLane, kMaxPackedSimdCols> decoded{};
        for (size_t i = 0; i < layouts.size(); ++i) {
          const auto& layout = layouts[i];
          Val* vcode = vcodes[i];
          Val* col_nulls = lazy_packed_cols ? read_packed_field(u.ptr, i, 1)
                                            : columns[i].nulls;
          Val* vnull =
              native_msb ? vi1(false) : load_bm_slice_at(col_nulls, lane);
          if (layout.dictionary) {
            Val* col_entries = lazy_packed_cols ? read_packed_field(u.ptr, i, 2)
                                                : columns[i].entries;
            Val* oob =
                u.b.CreateAnd(u.b.CreateNot(vnull),
                              u.b.CreateICmpUGE(vcode, packed_vbases[i]));
            verr = u.b.CreateOr(verr, oob);
            Val* active =
                u.b.CreateAnd(u.b.CreateNot(vnull), u.b.CreateNot(oob));
            Val* ptrs = u.b.CreateGEP(u.i64, col_entries, vcode);
            Val* dv = u.b.CreateMaskedGather(v64, ptrs, llvm::Align(1), active,
                                             vi64(0));
            if (layout.msb_first != native_msb) {
              dv = u.b.CreateCall(u.Intrinsic(Intr::bswap, {v64}), {dv});
            }
            decoded[i] = {dv, vnull, false};
          } else if (layout.raw_double) {
            decoded[i] = {u.b.CreateBitCast(vcode, vf64), vnull, true};
          } else {
            decoded[i] = {u.b.CreateAdd(packed_vbases[i], vcode), vnull, false};
          }
        }
        auto vals =
            eval_vec(*filter, filter_cols, filter_literals, filter_derived,
                     empty_bmw, lane, u.I64(0), /*all_nn=*/false, &verr, &vrep,
                     use_opt_facts ? &filter_opt : nullptr,
                     span<const VecLane>(decoded.data(), layouts.size()));
        const auto& t = vals.back().value;
        Val* keep = u.b.CreateAnd(u.b.CreateNot(t.is_null),
                                  u.b.CreateICmpNE(as_i64(t), vi64(0)));
        if (!all_unchecked_pk) {
          keep = u.b.CreateAnd(keep, u.b.CreateNot(vals.back().failed));
        }
        emit_compress_rows(cur, lane, keep);
        Val* ncur = u.b.CreateAdd(cur, popcnt_mask(keep), "", true, false);
        return {ncur, verr, vrep};
      };
      Val* cur_out = nullptr;
      Val* any_err = BFalse(u);
      if (all_unchecked_pk) {
        auto res = u.ForLoop(
            fn, u.I64(0), vec_end, u.I64(W), {u.I64(0)}, nullptr, "packed.simd",
            [&](Val* lane, const auto& st) -> vector<Val*> {
              auto [nc, _e, _r] =
                  decode_and_step(lane, st[0], vi1(false), vi1(false));
              return {nc};
            },
            /*nuw_step=*/true);
        cur_out = res[0];
      } else {
        auto res = u.ForLoop(
            fn, u.I64(0), vec_end, u.I64(W), {u.I64(0), vi1(false), vi1(false)},
            nullptr, "packed.simd",
            [&](Val* lane, const auto& st) -> vector<Val*> {
              auto [nc, ne, nr] = decode_and_step(lane, st[0], st[1], st[2]);
              return {nc, ne, nr};
            },
            /*nuw_step=*/true);
        cur_out = res[0];
        any_err = u.Or(u.b.CreateOrReduce(res[1]), u.b.CreateOrReduce(res[2]));
      }
      if (!all_unchecked_pk || any_err != BFalse(u)) {
        BB* ok = u.BB(fn, "stage.ok");
        CBr(u, any_err, overflow, ok, u.UnlikelyWeights());
        SetIP(u, ok);
      }
      LFn* edge = ensure_packed_edge_fn();
      BB* run_t = u.BB(fn, "packed.tail.call");
      BB* ret_t = u.BB(fn, "packed.tail.ret");
      CBr(u, u.Ult(vec_end, count_arg), run_t, ret_t, u.UnlikelyWeights());
      SetIP(u, run_t);
      auto* tc =
          u.b.CreateCall(edge, {outer->getArg(0), outer->getArg(1), vec_end,
                                count_arg, cur_out, logical_rows_arg});
      tc->setTailCallKind(llvm::CallInst::TCK_Tail);
      Ret(u, tc);
      SetIP(u, ret_t);
      Ret(u, cur_out);
      return;
    }

    if (is_reduce) {
      CHECK_MSG(W <= 8U, "reduce oow_scratch holds at most 8 i64 lanes");
      using enum JitStageAggKind;
      const size_t na = reduce_aggs.size();
      auto* f64_ty = u.b.getDoubleTy();
      auto* i128_ty = u.b.getInt128Ty();
      auto r_byte = [&](Val* base, uint32_t off) -> Val* {
        return off == 0 ? base : u.b.CreateInBoundsGEP(u.i8, base, u.I64(off));
      };
      auto load_rdesc = [&](Ty* ty, size_t off) -> Val* {
        auto* ld = u.b.CreateLoad(
            ty, u.b.CreateInBoundsGEP(u.i8, reduce_desc, u.I64(off)));
        TagAlias(ld, in_scope_md, in_noalias_md);
        return ld;
      };
      auto r_load = [&](Ty* ty, Val* ptr, unsigned align = 0) -> Val* {
        auto* ld = u.b.CreateLoad(ty, ptr);
        if (align > 0) ld->setAlignment(llvm::Align(align));
        TagAlias(ld, reduce_state_alias.scope, reduce_state_alias.noalias);
        return ld;
      };
      auto r_store = [&](Val* v, Val* ptr, unsigned align = 0) {
        auto* st = u.b.CreateStore(v, ptr);
        if (align > 0) st->setAlignment(llvm::Align(align));
        TagAlias(st, reduce_state_alias.scope, reduce_state_alias.noalias);
      };
      auto r_bit_ptr = [&](Val* rec, uint32_t base_off, uint16_t bit) {
        return r_byte(rec, base_off + (static_cast<uint32_t>(bit >> 6) * 8U));
      };
      auto r_test_bit = [&](Val* rec, uint32_t base_off, uint16_t bit) {
        return u.Ne(u.And(r_load(u.i64, r_bit_ptr(rec, base_off, bit)),
                          u.I64(uint64_t{1} << (bit & 63U))),
                    u.I64(0));
      };
      auto r_set_bit = [&](Val* rec, uint32_t base_off, uint16_t bit,
                           Val* cond) {
        Val* p = r_bit_ptr(rec, base_off, bit);
        r_store(u.Or(r_load(u.i64, p),
                     u.Sel(cond, u.I64(uint64_t{1} << (bit & 63U)), u.I64(0))),
                p);
      };
      // Pack all per-agg seen/wseen/wnnz bits + error bit into one `<W x i64>`
      // vector accumulator (na <= kMaxReduceStageAggs == 16 => 49 bits) and
      // OrReduce once at tile exit. On AVX-512 each update is a single masked
      // `vporq` (no `kortestb`/`setne`, zero loop-carried k-masks, and zero
      // `i1` GPR pressure across the cold OOW blocks).
      static_assert(1U + 3U * kMaxReduceStageAggs <= 64U);
      constexpr uint64_t kErrBit = uint64_t{1};
      auto seen_bit = [](size_t a) constexpr -> uint64_t {
        return uint64_t{1} << (1U + 3U * a);
      };
      auto wseen_bit = [](size_t a) constexpr -> uint64_t {
        return uint64_t{1} << (2U + 3U * a);
      };
      auto wnnz_bit = [](size_t a) constexpr -> uint64_t {
        return uint64_t{1} << (3U + 3U * a);
      };
      auto set_vflag_if = [&](Val* vflg, Val* cond_v, uint64_t mask) -> Val* {
        if (mask == 0 || is_i1_false(cond_v)) return vflg;
        return u.b.CreateSelect(cond_v, u.b.CreateOr(vflg, vi64(mask)), vflg);
      };
      // Inline OOW miss-buffer append (zero `call`s, so live ZMM accumulators
      // are never clobbered by preserve_most/preserve_all on AVX-512).
      auto emit_append_oow = [&](size_t a, Val* bits_v, Val* oow_v) {
        Val* mask64 = pack_mask(oow_v);
        BB* ob = u.BB(fn, "k5b.oow");
        BB* okb = u.BB(fn, "k5b.ok");
        CBr(u, u.Ne(mask64, u.I64(0)), ob, okb, u.UnlikelyWeights());
        SetIP(u, ob);
        Val* mb = load_rdesc(u.ptr, offsetof(ReduceDesc, miss_buf));
        BB* ob_chk = u.BB(fn, "k5b.chk");
        CBr(u, u.b.CreateIsNull(mb), overflow, ob_chk, u.UnlikelyWeights());
        SetIP(u, ob_chk);
        Val* cnt64 = u.b.CreateZExt(
            r_load(u.i32, r_byte(mb, offsetof(ExactF64MissBuf, count))), u.i64);
        Val* cap64 = u.b.CreateZExt(
            r_load(u.i32, r_byte(mb, offsetof(ExactF64MissBuf, capacity))),
            u.i64);
        Val* pop64 =
            u.b.CreateCall(u.Intrinsic(Intr::ctpop, {u.i64}), {mask64});
        Val* new_cnt64 = u.b.CreateAdd(cnt64, pop64, "", true, false);
        BB* ob_wr = u.BB(fn, "k5b.wr");
        CBr(u, u.b.CreateICmpUGT(new_cnt64, cap64), overflow, ob_wr,
            u.UnlikelyWeights());
        SetIP(u, ob_wr);
        Val* scr = load_rdesc(u.ptr, offsetof(ReduceDesc, oow_scratch));
        r_store(bits_v, scr, 64);
        Val* bp = r_load(u.ptr, r_byte(mb, offsetof(ExactF64MissBuf, bits)));
        Val* ap = r_load(u.ptr, r_byte(mb, offsetof(ExactF64MissBuf, agg_idx)));
        BB* lp = u.BB(fn, "k5b.lp");
        BB* ld_bb = u.BB(fn, "k5b.ld");
        Br(u, lp);
        SetIP(u, lp);
        auto* mp = u.b.CreatePHI(u.i64, 2);
        auto* cp = u.b.CreatePHI(u.i64, 2);
        mp->addIncoming(mask64, ob_wr);
        cp->addIncoming(cnt64, ob_wr);
        Val* lane = u.b.CreateCall(u.Intrinsic(Intr::cttz, {u.i64}),
                                   {mp, u.b.getTrue()});
        Val* nm = u.And(mp, u.Sub(mp, u.I64(1)));
        Val* v = r_load(u.i64, u.b.CreateInBoundsGEP(u.i64, scr, lane));
        r_store(v, u.b.CreateInBoundsGEP(u.i64, bp, cp));
        r_store(u.b.getInt16(static_cast<uint16_t>(a)),
                u.b.CreateInBoundsGEP(u.b.getInt16Ty(), ap, cp));
        Val* nc = u.b.CreateAdd(cp, u.I64(1), "", true, false);
        mp->addIncoming(nm, lp);
        cp->addIncoming(nc, lp);
        CBr(u, u.Ne(nm, u.I64(0)), lp, ld_bb);
        SetIP(u, ld_bb);
        Val* mb2 = load_rdesc(u.ptr, offsetof(ReduceDesc, miss_buf));
        r_store(u.b.CreateTrunc(nc, u.i32),
                r_byte(mb2, offsetof(ExactF64MissBuf, count)));
        Br(u, okb);
        SetIP(u, okb);
      };
      struct SlotInfo {
        bool narrow_i64{false};
        bool needs_cnt{false};
        bool needs_seen{false};
        size_t cnt_ord{0};
        size_t s0{0};
      };
      // Each tile has end - start <= kWindowMaxRows (1024 < 65536), so pack
      // 4 per-agg 16-bit non-null counters per i64 GPR with zero carry.
      static_assert(ExactF64Sum::kWindowMaxRows <= 0xFFFFU);
      vector<SlotInfo> sinfo(na);
      size_t num_cnts = 0;
      for (size_t a = 0; a < na; ++a) {
        const auto& ab = reduce_aggs[a];
        const auto& f = reduce_layout.fields[a];
        const bool is_dir = ab.expr_index == StageAggBinding::kDirectInput;
        const bool may_null = !is_dir || ab.spec.nullable;
        const bool is_minmax =
            ab.spec.kind == kMinInt64 || ab.spec.kind == kMaxInt64 ||
            ab.spec.kind == kMinDouble || ab.spec.kind == kMaxDouble;
        auto& si = sinfo[a];
        si.needs_cnt = f.has_count && ab.spec.kind != kCountStar && may_null;
        if (si.needs_cnt) si.cnt_ord = num_cnts++;
        si.needs_seen =
            !f.has_count && (f.needs_non_empty_bit || is_minmax) && may_null;
      }
      vector<Val*> zero_state;
      zero_state.push_back(vi64(0));  // [0] packed vector flags
      const size_t matched_slot = filter ? zero_state.size() : SIZE_MAX;
      if (filter) zero_state.push_back(u.I64(0));
      const size_t cnt_base = zero_state.size();
      const size_t num_cnt_words = (num_cnts + 3U) / 4U;
      for (size_t w = 0; w < num_cnt_words; ++w) zero_state.push_back(u.I64(0));
      for (size_t a = 0; a < na; ++a) {
        const auto& ab = reduce_aggs[a];
        const bool is_dir = ab.expr_index == StageAggBinding::kDirectInput;
        auto& si = sinfo[a];
        si.s0 = zero_state.size();
        switch (ab.spec.kind) {
          case kCountStar:
          case kCountExpr:
            break;
          case kSumInt64:
            if (!is_dir && use_opt_facts && ab.expr_index < proj_opts.size()) {
              const auto& prog = *programs[ab.expr_index];
              const uint32_t rid =
                  prog.outputs.empty()
                      ? static_cast<uint32_t>(prog.code.size() - 1U)
                      : prog.outputs[ab.root_index];
              if (rid < proj_opts[ab.expr_index].facts.size()) {
                const auto& rf = proj_opts[ab.expr_index].facts[rid];
                if (rf.narrow_signed_bits > 0U &&
                    rf.narrow_signed_bits <= 32U &&
                    rf.range_strength == FactStrength::kProven) {
                  si.narrow_i64 = true;
                }
              }
            }
            zero_state.push_back(vi64(0));
            if (!si.narrow_i64) zero_state.push_back(vi64(0));
            break;
          case kMinInt64:
          case kMaxInt64:
            zero_state.push_back(vi64(
                ab.spec.kind == kMinInt64
                    ? static_cast<uint64_t>(std::numeric_limits<int64_t>::max())
                    : static_cast<uint64_t>(
                          std::numeric_limits<int64_t>::min())));
            break;
          case kMinDouble:
          case kMaxDouble:
            zero_state.push_back(
                vf(ab.spec.kind == kMinDouble
                       ? std::numeric_limits<double>::infinity()
                       : -std::numeric_limits<double>::infinity()));
            break;
          case kSumDouble:
            zero_state.push_back(vi64(0));
            zero_state.push_back(vi64(0));
            if (!reduce_two_limb) zero_state.push_back(vi64(0));
            break;
        }
      }
      const size_t nslots = zero_state.size();
      auto add_packed_cnt = [&](vector<Val*>& st, size_t ord, Val* delta) {
        const size_t wi = cnt_base + (ord >> 2U);
        const uint64_t sh = static_cast<uint64_t>((ord & 3U) * 16U);
        Val* d = sh == 0 ? delta : u.Shl(delta, u.I64(sh));
        st[wi] = u.b.CreateAdd(st[wi], d, "", true, false);
      };
      auto get_packed_cnt = [&](const vector<Val*>& st, size_t ord) -> Val* {
        const size_t wi = cnt_base + (ord >> 2U);
        const uint64_t sh = static_cast<uint64_t>((ord & 3U) * 16U);
        Val* v = sh == 0 ? st[wi] : u.LShr(st[wi], u.I64(sh));
        return u.And(v, u.I64(0xFFFFU));
      };
      const std::unordered_map<Val*, Val*> empty_bmw;
      auto step_vec_aggs = [&](Val* lane_base, Val* bit_off, Val* keep_v,
                               bool all_pass, vector<Val*> st) -> vector<Val*> {
        vector<vector<VecChecked>> evals(programs.size());
        for (size_t e = 0; e < programs.size(); ++e) {
          Val* pe = vi1(false);
          Val* pr = vi1(false);
          evals[e] = eval_vec(
              *programs[e], bindings[e].cols, bindings[e].literals,
              bindings[e].derived, empty_bmw, lane_base, bit_off,
              /*all_nn=*/false, &pe, &pr,
              use_opt_facts ? &proj_opts[e] : nullptr, {}, {}, {}, nullptr,
              proj_slice_frames[e].has_slice ? &proj_slice_frames[e] : nullptr);
          Val* e_any = u.b.CreateOr(pe, pr);
          if (!is_i1_false(e_any)) {
            Val* em = all_pass ? e_any : u.b.CreateLogicalAnd(keep_v, e_any);
            st[0] = set_vflag_if(st[0], em, kErrBit);
          }
        }
        auto get_val = [&](size_t a) -> std::pair<Val*, Val*> {
          const auto& ab = reduce_aggs[a];
          if (ab.expr_index == StageAggBinding::kDirectInput) {
            Val* vnull = vi1(false);
            if (ab.spec.nullable) {
              Val* bm = load_rdesc(
                  u.ptr, offsetof(ReduceDesc, dnulls) + a * sizeof(void*));
              vnull = load_bm_slice_at(bm, lane_base);
            }
            Val* act = all_pass
                           ? u.b.CreateNot(vnull)
                           : u.b.CreateLogicalAnd(keep_v, u.b.CreateNot(vnull));
            if (ab.spec.kind == kCountExpr) return {nullptr, act};
            Val* dv = load_rdesc(
                u.ptr, offsetof(ReduceDesc, dvals) + a * sizeof(void*));
            Val* ld = load_vec_lane(/*flt=*/false, dv, lane_base);
            TagAlias(llvm::cast<llvm::Instruction>(ld), in_scope_md,
                     in_noalias_md);
            return {ld, act};
          }
          const auto& prog = *programs[ab.expr_index];
          const uint32_t rid =
              prog.outputs.empty()
                  ? static_cast<uint32_t>(prog.code.size() - 1U)
                  : prog.outputs[ab.root_index];
          const auto& rv = evals[ab.expr_index][rid].value;
          Val* act = all_pass ? u.b.CreateNot(rv.is_null)
                              : u.b.CreateLogicalAnd(keep_v,
                                                     u.b.CreateNot(rv.is_null));
          return {ab.spec.kind == kCountExpr ? nullptr : as_i64(rv), act};
        };
        for (size_t a = 0; a < na; ++a) {
          const auto& ab = reduce_aggs[a];
          const auto& si = sinfo[a];
          if (ab.spec.kind == kCountStar) continue;
          auto [bits_v, act] = get_val(a);
          const size_t idx = si.s0;
          switch (ab.spec.kind) {
            case kCountStar:
              break;
            case kCountExpr:
              if (si.needs_cnt)
                add_packed_cnt(st, si.cnt_ord, popcnt_mask(act));
              break;
            case kSumInt64: {
              Val* v_lo = u.b.CreateSelect(act, bits_v, vi64(0));
              if (si.narrow_i64) {
                st[idx] = u.b.CreateAdd(st[idx], v_lo);
              } else {
                Val* v_hi = u.b.CreateAShr(v_lo, vi64(63));
                Val* nlo = u.b.CreateAdd(st[idx], v_lo);
                Val* carry = u.b.CreateICmpULT(nlo, st[idx]);
                st[idx] = nlo;
                st[idx + 1] = u.b.CreateAdd(u.b.CreateAdd(st[idx + 1], v_hi),
                                            u.b.CreateZExt(carry, v64));
              }
              if (si.needs_cnt)
                add_packed_cnt(st, si.cnt_ord, popcnt_mask(act));
              if (si.needs_seen) st[0] = set_vflag_if(st[0], act, seen_bit(a));
              break;
            }
            case kMinInt64:
            case kMaxInt64: {
              Val* acc = st[idx];
              Val* cmp = ab.spec.kind == kMinInt64
                             ? u.b.CreateICmpSLT(bits_v, acc)
                             : u.b.CreateICmpSGT(bits_v, acc);
              st[idx] =
                  u.b.CreateSelect(u.b.CreateLogicalAnd(act, cmp), bits_v, acc);
              if (si.needs_cnt)
                add_packed_cnt(st, si.cnt_ord, popcnt_mask(act));
              if (si.needs_seen) st[0] = set_vflag_if(st[0], act, seen_bit(a));
              break;
            }
            case kMinDouble:
            case kMaxDouble: {
              Val* fv = u.b.CreateBitCast(bits_v, vf64);
              Val* uno = u.b.CreateLogicalAnd(act, u.b.CreateFCmpUNO(fv, fv));
              st[0] = set_vflag_if(st[0], uno, kErrBit);
              Val* acc = st[idx];
              Val* cmp = ab.spec.kind == kMinDouble
                             ? u.b.CreateFCmpOLT(fv, acc)
                             : u.b.CreateFCmpOGT(fv, acc);
              st[idx] =
                  u.b.CreateSelect(u.b.CreateLogicalAnd(act, cmp), fv, acc);
              if (si.needs_cnt)
                add_packed_cnt(st, si.cnt_ord, popcnt_mask(act));
              if (si.needs_seen) st[0] = set_vflag_if(st[0], act, seen_bit(a));
              break;
            }
            case kSumDouble: {
              Val* w0_i64 =
                  u.b.CreateSExt(load_rdesc(u.i32, offsetof(ReduceDesc, w0) +
                                                       a * sizeof(int32_t)),
                                 u.i64);
              Val* l2 = reduce_two_limb ? nullptr : st[idx + 2];
              auto nks = EmitK5bWindowStep(
                  u, W, bits_v, act, w0_i64,
                  {st[idx], st[idx + 1], l2, vi1(false), vi1(false), nullptr},
                  reduce_two_limb, /*split_oow=*/true);
              st[idx] = nks.l0;
              st[idx + 1] = nks.l1;
              if (!reduce_two_limb) st[idx + 2] = nks.l2;
              if (si.needs_seen) st[0] = set_vflag_if(st[0], act, seen_bit(a));
              st[0] = set_vflag_if(st[0], nks.seen, wseen_bit(a));
              st[0] = set_vflag_if(st[0], nks.nnz, wnnz_bit(a));
              if (si.needs_cnt)
                add_packed_cnt(st, si.cnt_ord, popcnt_mask(act));
              emit_append_oow(a, bits_v, nks.oow);
              break;
            }
          }
        }
        return st;
      };
      // Caller guarantees selection == nullptr and (start_arg | count_arg) is
      // 64-aligned with count_arg - start_arg <= kWindowMaxRows.
      vector<Val*> res;
      if (!filter) {
        res = u.ForLoop(
            fn, start_arg, count_arg, u.I64(W), zero_state, nullptr, "r.vec",
            [&](Val* lb, const auto& st) -> vector<Val*> {
              return step_vec_aggs(lb, u.And(lb, u.I64(63)), vi1(true),
                                   /*all_pass=*/true,
                                   vector<Val*>(st.begin(), st.end()));
            },
            /*nuw_step=*/true);
      } else {
        const uint64_t w_mask =
            (W == 64U) ? ~uint64_t{0} : ((uint64_t{1} << W) - 1U);
        res = u.ForLoop(
            fn, start_arg, count_arg, u.I64(64), zero_state, nullptr,
            "simd.w64",
            [&](Val* blk, const auto& st) -> vector<Val*> {
              auto fv = u.ForLoop(
                  fn, u.I64(0), u.I64(64), u.I64(W), {u.I64(0), BFalse(u)},
                  nullptr, "simd.flt",
                  [&](Val* off, const auto& fs) -> vector<Val*> {
                    Val* verr = vi1(false);
                    Val* vrep = vi1(false);
                    auto vals = eval_vec(
                        *filter, filter_cols, filter_literals, filter_derived,
                        empty_bmw, u.b.CreateAdd(blk, off, "", true, false),
                        off, /*all_nn=*/false, &verr, &vrep,
                        use_opt_facts ? &filter_opt : nullptr, {}, {}, {},
                        nullptr,
                        filter_slice_frame.has_slice ? &filter_slice_frame
                                                     : nullptr);
                    const auto& t = vals.back().value;
                    Val* kv = u.b.CreateLogicalAnd(
                        u.b.CreateNot(t.is_null),
                        u.b.CreateICmpNE(as_i64(t), vi64(0)));
                    Val* e_any = u.b.CreateOr(verr, vrep);
                    Val* fe = is_i1_false(e_any)
                                  ? static_cast<Val*>(fs[1])
                                  : u.Or(fs[1], u.b.CreateOrReduce(e_any));
                    return {u.Or(fs[0], u.Shl(pack_mask(kv), off)), fe};
                  },
                  /*nuw_step=*/true);
              Val* f_err = fv[1];
              Val* pw = u.Sel(f_err, u.I64(0), fv[0]);
              vector<Val*> cur(st.begin(), st.end());
              cur[0] = u.b.CreateSelect(
                  f_err, u.b.CreateOr(cur[0], vi64(kErrBit)), cur[0]);
              Val* pop =
                  u.b.CreateCall(u.Intrinsic(Intr::ctpop, {u.i64}), {pw});
              cur[matched_slot] =
                  u.b.CreateAdd(cur[matched_slot], pop, "", true, false);
              // Single W-aligned cttz SIMD loop: skips empty 64-row blocks
              // and empty W-lane chunks in O(active chunks) without
              // duplicating the aggregate body or spilling on scalar extracts.
              BB* pre_bb = u.b.GetInsertBlock();
              BB* hdr_bb = u.BB(fn, "r.vh");
              BB* body_bb = u.BB(fn, "r.vb");
              BB* done_bb = u.BB(fn, "r.vd");
              Br(u, hdr_bb);
              SetIP(u, hdr_bb);
              auto* mw = u.b.CreatePHI(u.i64, 2);
              mw->addIncoming(pw, pre_bb);
              vector<Phi*> vph(nslots);
              for (size_t k = 0; k < nslots; ++k) {
                vph[k] = u.b.CreatePHI(cur[k]->getType(), 2);
                vph[k]->addIncoming(cur[k], pre_bb);
              }
              CBr(u, u.Ne(mw, u.I64(0)), body_bb, done_bb);
              SetIP(u, body_bb);
              Val* off = u.And(u.b.CreateCall(u.Intrinsic(Intr::cttz, {u.i64}),
                                              {mw, u.b.getTrue()}),
                               u.I64(~static_cast<uint64_t>(W - 1U)));
              Val* sub = u.And(u.LShr(mw, off), u.I64(w_mask));
              Val* nmw = u.And(mw, u.b.CreateNot(u.Shl(u.I64(w_mask), off)));
              Val* kv =
                  u.b.CreateBitCast(u.b.CreateTrunc(sub, mask_int_ty), v1);
              vector<Val*> bcur(vph.begin(), vph.end());
              auto bnxt =
                  step_vec_aggs(u.b.CreateAdd(blk, off, "", true, false), off,
                                kv, /*all_pass=*/false, std::move(bcur));
              BB* latch_bb = u.b.GetInsertBlock();
              mw->addIncoming(nmw, latch_bb);
              for (size_t k = 0; k < nslots; ++k) {
                vph[k]->addIncoming(bnxt[k], latch_bb);
              }
              Br(u, hdr_bb);
              SetIP(u, done_bb);
              return vector<Val*>(vph.begin(), vph.end());
            },
            /*nuw_step=*/true);
      }
      Val* flags_v = u.b.CreateOrReduce(res[0]);
      BB* ok_err = u.BB(fn, "r.ok");
      CBr(u, u.Ne(u.And(flags_v, u.I64(kErrBit)), u.I64(0)), overflow, ok_err,
          u.UnlikelyWeights());
      SetIP(u, ok_err);
      Val* t_matched = filter ? res[matched_slot] : u.Sub(count_arg, start_arg);
      bool any_has_count = false;
      bool any_state_touch = !reduce_all_sum_double;
      vector<Val*> add_cnt(na, nullptr);
      vector<Val*> new_cnt(na, nullptr);
      for (size_t a = 0; a < na; ++a) {
        const auto& f = reduce_layout.fields[a];
        if (f.has_count) {
          any_has_count = true;
          any_state_touch = true;
          add_cnt[a] = sinfo[a].needs_cnt
                           ? get_packed_cnt(res, sinfo[a].cnt_ord)
                           : t_matched;
        } else if (f.needs_non_empty_bit) {
          any_state_touch = true;
        }
      }
      Val* st_ptr = any_state_touch
                        ? load_rdesc(u.ptr, offsetof(ReduceDesc, state_buf))
                        : nullptr;
      if (any_has_count) {
        auto check_counts = [&] {
          for (size_t a = 0; a < na; ++a) {
            const auto& f = reduce_layout.fields[a];
            if (!f.has_count) continue;
            Val* c0 = r_load(u.i64, r_byte(st_ptr, f.count_offset));
            auto [nc, ovf] =
                EmitOvf(u, Intr::sadd_with_overflow, c0, add_cnt[a]);
            new_cnt[a] = nc;
            BB* cok = u.BB(fn, "r.cok");
            CBr(u, ovf, overflow, cok, u.UnlikelyWeights());
            SetIP(u, cok);
          }
        };
        if (!reduce_all_sum_double) {
          check_counts();
        } else {
          BB* pre_cst = u.b.GetInsertBlock();
          BB* chk_st = u.BB(fn, "r.cst");
          BB* skip_st = u.BB(fn, "r.cst.d");
          CBr(u, u.b.CreateIsNotNull(st_ptr), chk_st, skip_st);
          SetIP(u, chk_st);
          check_counts();
          BB* chk_end = u.b.GetInsertBlock();
          Br(u, skip_st);
          SetIP(u, skip_st);
          for (size_t a = 0; a < na; ++a) {
            if (new_cnt[a] != nullptr) {
              new_cnt[a] =
                  u.Phi2(u.i64, new_cnt[a], chk_end, u.I64(0), pre_cst);
            }
          }
        }
      }
      Val* ko_base = reduce_any_sum_double
                         ? load_rdesc(u.ptr, offsetof(ReduceDesc, k5b_out))
                         : nullptr;
      for (size_t a = 0; a < na; ++a) {
        const auto& ab = reduce_aggs[a];
        const auto& f = reduce_layout.fields[a];
        const auto& si = sinfo[a];
        auto any_valid_of = [&]() -> Val* {
          if (f.has_count) return u.Ne(add_cnt[a], u.I64(0));
          if (si.needs_seen)
            return u.Ne(u.And(flags_v, u.I64(seen_bit(a))), u.I64(0));
          return u.Ne(t_matched, u.I64(0));
        };
        auto commit_meta = [&](Val* any_valid, bool guarded_state) {
          if (!f.has_count && !f.needs_non_empty_bit) return;
          auto do_meta = [&] {
            if (f.has_count) {
              r_store(new_cnt[a], r_byte(st_ptr, f.count_offset));
            } else {
              r_set_bit(st_ptr, reduce_layout.non_empty_offset, f.non_empty_bit,
                        any_valid);
            }
          };
          if (!guarded_state) {
            do_meta();
            return;
          }
          BB* ms = u.BB(fn, "r.ms");
          BB* md = u.BB(fn, "r.md");
          CBr(u, u.b.CreateIsNotNull(st_ptr), ms, md);
          SetIP(u, ms);
          do_meta();
          Br(u, md);
          SetIP(u, md);
        };
        auto prior_ne = [&]() -> Val* {
          if (f.has_count) {
            return u.Ne(r_load(u.i64, r_byte(st_ptr, f.count_offset)),
                        u.I64(0));
          }
          return r_test_bit(st_ptr, reduce_layout.non_empty_offset,
                            f.non_empty_bit);
        };
        switch (ab.spec.kind) {
          case kCountStar:
          case kCountExpr:
            commit_meta(BTrue(u), false);
            break;
          case kSumInt64: {
            Val* sum128 = nullptr;
            if (si.narrow_i64) {
              sum128 = u.b.CreateSExt(u.b.CreateAddReduce(res[si.s0]), i128_ty);
            } else {
              Val* vlo = res[si.s0];
              Val* vhi = res[si.s0 + 1];
              sum128 = llvm::ConstantInt::get(i128_ty, 0);
              for (unsigned k = 0; k < W; ++k) {
                Val* ek_lo = u.b.CreateZExt(
                    u.b.CreateExtractElement(vlo, u.I64(k)), i128_ty);
                Val* ek_hi = u.b.CreateShl(
                    u.b.CreateSExt(u.b.CreateExtractElement(vhi, u.I64(k)),
                                   i128_ty),
                    llvm::ConstantInt::get(i128_ty, 64));
                sum128 = u.b.CreateAdd(sum128, u.b.CreateOr(ek_lo, ek_hi));
              }
            }
            Val* pne = prior_ne();
            Val* p_lo = r_load(u.i64, r_byte(st_ptr, f.value_offset));
            Val* p_hi = r_load(u.i64, r_byte(st_ptr, f.high_offset));
            Val* p128 = u.b.CreateOr(
                u.b.CreateZExt(p_lo, i128_ty),
                u.b.CreateShl(u.b.CreateSExt(p_hi, i128_ty),
                              llvm::ConstantInt::get(i128_ty, 64)));
            Val* tot = u.b.CreateAdd(
                u.Sel(pne, p128, llvm::ConstantInt::get(i128_ty, 0)), sum128);
            r_store(u.b.CreateTrunc(tot, u.i64),
                    r_byte(st_ptr, f.value_offset));
            r_store(u.b.CreateTrunc(u.b.CreateLShr(tot, llvm::ConstantInt::get(
                                                            i128_ty, 64)),
                                    u.i64),
                    r_byte(st_ptr, f.high_offset));
            commit_meta(any_valid_of(), false);
            break;
          }
          case kMinInt64:
          case kMaxInt64: {
            Val* cur = ab.spec.kind == kMinInt64
                           ? u.b.CreateIntMinReduce(res[si.s0], true)
                           : u.b.CreateIntMaxReduce(res[si.s0], true);
            Val* any_v = any_valid_of();
            Val* pne = prior_ne();
            Val* pv = r_load(u.i64, r_byte(st_ptr, f.value_offset));
            Val* cmp =
                ab.spec.kind == kMinInt64 ? u.Slt(cur, pv) : u.Sgt(cur, pv);
            Val* take = u.b.CreateLogicalAnd(
                any_v, u.b.CreateLogicalOr(u.Not(pne), cmp));
            r_store(u.Sel(take, cur, pv), r_byte(st_ptr, f.value_offset));
            commit_meta(any_v, false);
            break;
          }
          case kMinDouble:
          case kMaxDouble: {
            Val* vacc = res[si.s0];
            Val* cur = u.b.CreateExtractElement(vacc, u.I64(0));
            for (unsigned k = 1; k < W; ++k) {
              Val* ek = u.b.CreateExtractElement(vacc, u.I64(k));
              Val* cmp = ab.spec.kind == kMinDouble
                             ? u.b.CreateFCmpOLT(ek, cur)
                             : u.b.CreateFCmpOGT(ek, cur);
              cur = u.Sel(cmp, ek, cur);
            }
            Val* any_v = any_valid_of();
            Val* pne = prior_ne();
            Val* pbits = r_load(u.i64, r_byte(st_ptr, f.value_offset));
            Val* pf = u.b.CreateBitCast(pbits, f64_ty);
            Val* cmp = ab.spec.kind == kMinDouble ? u.b.CreateFCmpOLT(cur, pf)
                                                  : u.b.CreateFCmpOGT(cur, pf);
            Val* take = u.b.CreateLogicalAnd(
                any_v, u.b.CreateLogicalOr(u.Not(pne), cmp));
            r_store(u.Sel(take, u.b.CreateBitCast(cur, u.i64), pbits),
                    r_byte(st_ptr, f.value_offset));
            commit_meta(any_v, false);
            break;
          }
          case kSumDouble: {
            commit_meta(any_valid_of(), reduce_all_sum_double);
            Val* ko = r_byte(ko_base,
                             static_cast<uint32_t>(a * sizeof(ReduceK5bOut)));
            Val* sl0 = u.b.CreateAddReduce(res[si.s0]);
            Val* sl1 = u.b.CreateAddReduce(res[si.s0 + 1]);
            Val* sl2 = reduce_two_limb ? static_cast<Val*>(u.I64(0))
                                       : u.b.CreateAddReduce(res[si.s0 + 2]);
            Val* wseen = u.Ne(u.And(flags_v, u.I64(wseen_bit(a))), u.I64(0));
            Val* wnnz = u.Ne(u.And(flags_v, u.I64(wnnz_bit(a))), u.I64(0));
            Val* kflg = u.Sel(wseen,
                              u.Sel(wnnz,
                                    u.I64(ExactF64Sum::kFlagSeen |
                                          ExactF64Sum::kFlagNonNegativeZero),
                                    u.I64(ExactF64Sum::kFlagSeen)),
                              u.I64(0));
            r_store(sl0, r_byte(ko, offsetof(ReduceK5bOut, l0)));
            r_store(sl1, r_byte(ko, offsetof(ReduceK5bOut, l1)));
            r_store(sl2, r_byte(ko, offsetof(ReduceK5bOut, l2)));
            r_store(kflg, r_byte(ko, offsetof(ReduceK5bOut, flags)));
            break;
          }
        }
      }
      Ret(u, t_matched);
      return;
    }

    // Main 64-row Word64MaskSkip block loop (single post-loop error exit).
    // L17 + C9 + M9 + S7: full 64-row SIMD body with `<W x i1>` error/replay
    // accumulators deferred to loop exit (and omitted entirely when every
    // frame is `all_unchecked`), `M9` masked compressstore, and `S7` 4-band
    // Word64 dispatch (`0` / `1..8` / `9..63` / `64`) for filter+project.
    const bool simd_all_nn = is_single_hot || unique_bitmaps.empty();
    const bool elide_simd_nulls = simd_all_nn && can_elide_proj_nulls();
    const size_t simd_nw_cnt = elide_simd_nulls ? 0U : output_count;
    bool any_dec_deopt = filter_dec_frame.may_deopt_in_loop ||
                         filter_slice_frame.may_deopt_in_loop;
    bool any_proj_slice_deopt = false;
    for (size_t i = 0; i < programs.size(); ++i) {
      any_dec_deopt |= proj_dec_frames[i].may_deopt_in_loop ||
                       proj_slice_frames[i].may_deopt_in_loop;
      any_proj_slice_deopt |= proj_slice_frames[i].may_deopt_in_loop;
    }
    bool all_frames_unchecked = use_opt_facts && !any_dec_deopt;
    if (filter) {
      all_frames_unchecked &= filter_opt.all_unchecked && !has_s8_derived &&
                              filter->num_derived == 0;
    }
    for (size_t i = 0; i < programs.size(); ++i) {
      all_frames_unchecked &=
          proj_opts[i].all_unchecked && programs[i]->num_derived == 0;
    }
    Val* full_end = u.And(count_arg, u.I64(~uint64_t{63}));
    Val* body_cursor = filter ? static_cast<Val*>(u.I64(0)) : full_end;
    Val* body_err = BFalse(u);
    Val* body_deopt = BFalse(u);
    vector<Val*> body_nw(simd_nw_cnt, u.I64(0));
    const std::unordered_map<Val*, Val*> empty_bm_words;
    const SimdDecFrame* flt_dec_ptr =
        filter_dec_frame.has_numeric ? &filter_dec_frame : nullptr;
    auto proj_dec_ptr = [&](size_t i) -> const SimdDecFrame* {
      return proj_dec_frames[i].has_numeric ? &proj_dec_frames[i] : nullptr;
    };
    const SimdSliceFrame* flt_slice_ptr =
        filter_slice_frame.has_slice ? &filter_slice_frame : nullptr;
    auto proj_slice_ptr = [&](size_t i) -> const SimdSliceFrame* {
      return proj_slice_frames[i].has_slice ? &proj_slice_frames[i] : nullptr;
    };

    if (filter && programs.empty()) {
      // Filter-only SIMD: stream-compact matching 32-bit row ordinals with M9
      // (vpcompressd on AVX-512F/VL). `hot` runs a flat step=W loop with zero
      // bitmap loads and zero error PHIs when `all_frames_unchecked`.
      auto step_flt = [&](Val* lane_base, Val* off,
                          const std::unordered_map<Val*, Val*>& bmw, Val* cur,
                          Val* verr,
                          Val* vrep) -> std::tuple<Val*, Val*, Val*> {
        auto vals =
            eval_vec(*filter, filter_cols, filter_literals, filter_derived, bmw,
                     lane_base, off, simd_all_nn, &verr, &vrep,
                     use_opt_facts ? &filter_opt : nullptr, {}, {}, {},
                     flt_dec_ptr, flt_slice_ptr);
        const auto& t = vals.back().value;
        Val* keep = u.b.CreateAnd(u.b.CreateNot(t.is_null),
                                  u.b.CreateICmpNE(as_i64(t), vi64(0)));
        if (!all_frames_unchecked) {
          keep = u.b.CreateAnd(keep, u.b.CreateNot(vals.back().failed));
        }
        emit_compress_rows(cur, lane_base, keep);
        Val* ncur = u.b.CreateAdd(cur, popcnt_mask(keep), "", true, false);
        return {ncur, verr, vrep};
      };
      if (simd_all_nn) {
        if (all_frames_unchecked) {
          auto res = u.ForLoop(
              fn, u.I64(0), full_end, u.I64(W), {u.I64(0)}, nullptr,
              "simd.flt.hot",
              [&](Val* lane_base, const auto& st) -> vector<Val*> {
                auto [nc, _e, _r] =
                    step_flt(lane_base, u.I64(0), empty_bm_words, st[0],
                             vi1(false), vi1(false));
                return {nc};
              },
              /*nuw_step=*/true);
          body_cursor = res[0];
        } else {
          auto res = u.ForLoop(
              fn, u.I64(0), full_end, u.I64(W),
              {u.I64(0), vi1(false), vi1(false)}, nullptr, "simd.flt.hot",
              [&](Val* lane_base, const auto& st) -> vector<Val*> {
                auto [nc, ne, nr] = step_flt(
                    lane_base, u.I64(0), empty_bm_words, st[0], st[1], st[2]);
                return {nc, ne, nr};
              },
              /*nuw_step=*/true);
          body_cursor = res[0];
          body_err = u.b.CreateOrReduce(res[1]);
          body_deopt = u.b.CreateOrReduce(res[2]);
        }
      } else {
        auto res = u.ForLoop(
            fn, u.I64(0), full_end, u.I64(64),
            {u.I64(0), vi1(false), vi1(false)}, nullptr, "simd.w64",
            [&](Val* blk, const auto& st) -> vector<Val*> {
              Val* word_idx = u.LShr(blk, u.I64(6));
              std::unordered_map<Val*, Val*> bmw;
              for (Val* bm : unique_bitmaps) {
                bmw.emplace(bm, load_bm_word(bm, word_idx));
              }
              return u.ForLoop(
                  fn, u.I64(0), u.I64(64), u.I64(W), {st[0], st[1], st[2]},
                  nullptr, "simd.flt.warm",
                  [&](Val* off, const auto& fs) -> vector<Val*> {
                    Val* lb = u.b.CreateAdd(blk, off, "", true, false);
                    auto [nc, ne, nr] =
                        step_flt(lb, off, bmw, fs[0], fs[1], fs[2]);
                    return {nc, ne, nr};
                  },
                  /*nuw_step=*/true);
            },
            /*nuw_step=*/true);
        body_cursor = res[0];
        body_err = u.b.CreateOrReduce(res[1]);
        body_deopt = u.b.CreateOrReduce(res[2]);
      }
    } else if (!filter) {
      // Projection-only SIMD. L3/L14: for wide merged multi-root DAGs
      // (`programs.size() == 1 && outputs.size() >= 2`), split roots across
      // sequential SIMD loops when live GPRs exceed `kDefaultMaxLiveGprs`,
      // keeping only each group's cone, bitmaps, and null-word PHIs live and
      // OR-reducing errors into `body_err` for the single post-loop barrier.
      const vector<MultiRootProjGroup> mr_groups =
          (use_opt_facts && programs.size() == 1U &&
           programs[0]->outputs.size() >= 2U)
              ? BuildMultiRootProjGroups(*programs[0], &proj_opts[0],
                                         /*has_input_bms=*/!simd_all_nn,
                                         /*carry_out_nulls=*/!elide_simd_nulls)
              : vector<MultiRootProjGroup>{};
      auto merge_err = [&](Val* ve, Val* vr) {
        Val* ge = u.b.CreateOrReduce(ve);
        Val* gd = u.b.CreateOrReduce(vr);
        body_err = (body_err == BFalse(u)) ? ge : u.Or(body_err, ge);
        body_deopt = (body_deopt == BFalse(u)) ? gd : u.Or(body_deopt, gd);
      };
      if (!mr_groups.empty()) {
        const auto& out = bindings[0];
        const auto& prog = *programs[0];
        for (const auto& grp : mr_groups) {
          if (elide_simd_nulls) {
            if (grp.unchecked && !any_dec_deopt) {
              (void)u.ForLoop(
                  fn, u.I64(0), full_end, u.I64(W), {}, nullptr, "simd.hot",
                  [&](Val* lane_base, const auto&) -> vector<Val*> {
                    Val* ve = vi1(false);
                    Val* vr = vi1(false);
                    auto vals =
                        eval_vec(prog, out.cols, out.literals, out.derived,
                                 empty_bm_words, lane_base, u.I64(0),
                                 /*all_nn=*/true, &ve, &vr, &proj_opts[0], {},
                                 grp.needed, grp.roots, proj_dec_ptr(0),
                                 proj_slice_ptr(0));
                    for (const size_t ri : grp.roots) {
                      store_vec_lane(vals[prog.outputs[ri]].value,
                                     bindings[ri].values, lane_base);
                    }
                    return {};
                  },
                  /*nuw_step=*/true);
            } else {
              auto res = u.ForLoop(
                  fn, u.I64(0), full_end, u.I64(W), {vi1(false), vi1(false)},
                  nullptr, "simd.hot",
                  [&](Val* lane_base, const auto& st) -> vector<Val*> {
                    Val* verr = st[0];
                    Val* vrep = st[1];
                    auto vals =
                        eval_vec(prog, out.cols, out.literals, out.derived,
                                 empty_bm_words, lane_base, u.I64(0),
                                 /*all_nn=*/true, &verr, &vrep, &proj_opts[0],
                                 {}, grp.needed, grp.roots, proj_dec_ptr(0),
                                 proj_slice_ptr(0));
                    for (const size_t ri : grp.roots) {
                      store_vec_lane(vals[prog.outputs[ri]].value,
                                     bindings[ri].values, lane_base);
                    }
                    return {verr, vrep};
                  },
                  /*nuw_step=*/true);
              merge_err(res[0], res[1]);
            }
          } else {
            vector<Val*> grp_bms;
            if (!simd_all_nn) {
              for (const uint32_t slot : grp.in_slots) {
                if (slot < out.cols.size() &&
                    out.cols[slot].bitmap != nullptr &&
                    std::ranges::find(grp_bms, out.cols[slot].bitmap) ==
                        grp_bms.end()) {
                  grp_bms.push_back(out.cols[slot].bitmap);
                }
              }
            }
            const size_t grp_nw_cnt = grp.roots.size();
            auto res = u.ForLoop(
                fn, u.I64(0), full_end, u.I64(64), {vi1(false), vi1(false)},
                nullptr, "simd.w64",
                [&](Val* blk, const auto& st) -> vector<Val*> {
                  Val* word_idx = u.LShr(blk, u.I64(6));
                  std::unordered_map<Val*, Val*> bmw;
                  for (Val* bm : grp_bms) {
                    bmw.emplace(bm, load_bm_word(bm, word_idx));
                  }
                  vector<Val*> pv_inits;
                  pv_inits.reserve(2 + grp_nw_cnt);
                  pv_inits.push_back(st[0]);
                  pv_inits.push_back(st[1]);
                  for (size_t k = 0; k < grp_nw_cnt; ++k)
                    pv_inits.push_back(u.I64(0));
                  auto pv = u.ForLoop(
                      fn, u.I64(0), u.I64(64), u.I64(W), pv_inits, nullptr,
                      simd_all_nn ? "simd.hot" : "simd.warm",
                      [&](Val* off, const auto& ps) -> vector<Val*> {
                        Val* verr = ps[0];
                        Val* vrep = ps[1];
                        Val* lane_base =
                            u.b.CreateAdd(blk, off, "", true, false);
                        auto vals = eval_vec(
                            prog, out.cols, out.literals, out.derived, bmw,
                            lane_base, off, simd_all_nn, &verr, &vrep,
                            &proj_opts[0], {}, grp.needed, grp.roots,
                            proj_dec_ptr(0), proj_slice_ptr(0));
                        vector<Val*> ret;
                        ret.reserve(2 + grp_nw_cnt);
                        ret.push_back(verr);
                        ret.push_back(vrep);
                        for (size_t k = 0; k < grp_nw_cnt; ++k) {
                          const size_t ri = grp.roots[k];
                          const auto& rv = vals[prog.outputs[ri]].value;
                          store_vec_lane(rv, bindings[ri].values, lane_base);
                          ret.push_back(
                              append_vec_null(ps[2 + k], rv.is_null, off));
                        }
                        return ret;
                      },
                      /*nuw_step=*/true);
                  for (size_t k = 0; k < grp_nw_cnt; ++k) {
                    store_null_word(pv[2 + k], bindings[grp.roots[k]],
                                    word_idx);
                  }
                  return {pv[0], pv[1]};
                },
                /*nuw_step=*/true);
            merge_err(res[0], res[1]);
          }
        }
      } else if (elide_simd_nulls) {
        if (all_frames_unchecked) {
          (void)u.ForLoop(
              fn, u.I64(0), full_end, u.I64(W), {}, nullptr, "simd.hot",
              [&](Val* lane_base, const auto&) -> vector<Val*> {
                for (size_t i = 0; i < programs.size(); ++i) {
                  Val* ve = vi1(false);
                  Val* vr = vi1(false);
                  const auto& out = bindings[i];
                  const auto& prog = *programs[i];
                  auto vals = eval_vec(
                      prog, out.cols, out.literals, out.derived, empty_bm_words,
                      lane_base, u.I64(0), /*all_nn=*/true, &ve, &vr,
                      use_opt_facts ? &proj_opts[i] : nullptr, {}, {}, {},
                      proj_dec_ptr(i), proj_slice_ptr(i));
                  auto sv = [&](size_t id, size_t out_idx) {
                    store_vec_lane(vals[id].value, bindings[out_idx].values,
                                   lane_base);
                  };
                  if (prog.outputs.empty())
                    sv(vals.size() - 1, i);
                  else
                    for (size_t j = 0; j < prog.outputs.size(); ++j)
                      sv(prog.outputs[j], j);
                }
                return {};
              },
              /*nuw_step=*/true);
        } else {
          auto res = u.ForLoop(
              fn, u.I64(0), full_end, u.I64(W), {vi1(false), vi1(false)},
              nullptr, "simd.hot",
              [&](Val* lane_base, const auto& st) -> vector<Val*> {
                Val* verr = st[0];
                Val* vrep = st[1];
                for (size_t i = 0; i < programs.size(); ++i) {
                  const auto& out = bindings[i];
                  const auto& prog = *programs[i];
                  auto vals = eval_vec(
                      prog, out.cols, out.literals, out.derived, empty_bm_words,
                      lane_base, u.I64(0), /*all_nn=*/true, &verr, &vrep,
                      use_opt_facts ? &proj_opts[i] : nullptr, {}, {}, {},
                      proj_dec_ptr(i), proj_slice_ptr(i));
                  auto sv = [&](size_t id, size_t out_idx) {
                    store_vec_lane(vals[id].value, bindings[out_idx].values,
                                   lane_base);
                  };
                  if (prog.outputs.empty())
                    sv(vals.size() - 1, i);
                  else
                    for (size_t j = 0; j < prog.outputs.size(); ++j)
                      sv(prog.outputs[j], j);
                }
                return {verr, vrep};
              },
              /*nuw_step=*/true);
          body_err = u.b.CreateOrReduce(res[0]);
          body_deopt = u.b.CreateOrReduce(res[1]);
        }
      } else {
        auto res = u.ForLoop(
            fn, u.I64(0), full_end, u.I64(64), {vi1(false), vi1(false)},
            nullptr, "simd.w64",
            [&](Val* blk, const auto& st) -> vector<Val*> {
              Val* word_idx = u.LShr(blk, u.I64(6));
              std::unordered_map<Val*, Val*> bmw;
              for (Val* bm : unique_bitmaps) {
                bmw.emplace(bm, load_bm_word(bm, word_idx));
              }
              vector<Val*> pv_inits;
              pv_inits.reserve(2 + output_count);
              pv_inits.push_back(st[0]);
              pv_inits.push_back(st[1]);
              for (size_t k = 0; k < output_count; ++k)
                pv_inits.push_back(u.I64(0));
              auto pv = u.ForLoop(
                  fn, u.I64(0), u.I64(64), u.I64(W), pv_inits, nullptr,
                  simd_all_nn ? "simd.hot" : "simd.warm",
                  [&](Val* off, const auto& ps) -> vector<Val*> {
                    Val* verr = ps[0];
                    Val* vrep = ps[1];
                    vector<Val*> blk_nw(output_count);
                    for (size_t k = 0; k < output_count; ++k)
                      blk_nw[k] = ps[2 + k];
                    Val* lane_base = u.b.CreateAdd(blk, off, "", true, false);
                    for (size_t i = 0; i < programs.size(); ++i) {
                      const auto& out = bindings[i];
                      const auto& prog = *programs[i];
                      auto vals = eval_vec(
                          prog, out.cols, out.literals, out.derived, bmw,
                          lane_base, off, simd_all_nn, &verr, &vrep,
                          use_opt_facts ? &proj_opts[i] : nullptr, {}, {}, {},
                          proj_dec_ptr(i), proj_slice_ptr(i));
                      auto sv = [&](size_t id, size_t out_idx) {
                        store_vec_lane(vals[id].value, bindings[out_idx].values,
                                       lane_base);
                        blk_nw[out_idx] = append_vec_null(
                            blk_nw[out_idx], vals[id].value.is_null, off);
                      };
                      if (prog.outputs.empty())
                        sv(vals.size() - 1, i);
                      else
                        for (size_t j = 0; j < prog.outputs.size(); ++j)
                          sv(prog.outputs[j], j);
                    }
                    vector<Val*> ret;
                    ret.reserve(2 + output_count);
                    ret.push_back(verr);
                    ret.push_back(vrep);
                    for (Val* w : blk_nw) ret.push_back(w);
                    return ret;
                  },
                  /*nuw_step=*/true);
              for (size_t k = 0; k < output_count; ++k)
                store_null_word(pv[2 + k], bindings[k], word_idx);
              return {pv[0], pv[1]};
            },
            /*nuw_step=*/true);
        body_err = u.b.CreateOrReduce(res[0]);
        body_deopt = u.b.CreateOrReduce(res[1]);
      }
    } else {
      // S7 4-band Word64 for filter + project:
      //   0         -> skip all 64 rows
      //   1..8      -> sparse scalar cttz loop
      //   9..63     -> masked SIMD + M9 compressstore (errors masked by keep_v)
      //   64 (~0)   -> dense unmasked SIMD
      constexpr uint64_t kSparseTau = 8;
      vector<Val*> inits;
      inits.reserve(3 + simd_nw_cnt);
      inits.push_back(u.I64(0));
      inits.push_back(vi1(false));
      inits.push_back(vi1(false));
      for (size_t k = 0; k < simd_nw_cnt; ++k) inits.push_back(u.I64(0));
      auto end = u.ForLoop(
          fn, u.I64(0), full_end, u.I64(64), inits, nullptr, "simd.w64",
          [&](Val* blk, const auto& st) -> vector<Val*> {
            Val* cursor = st[0];
            Val* word_idx = u.LShr(blk, u.I64(6));
            std::unordered_map<Val*, Val*> bmw;
            for (Val* bm : unique_bitmaps) {
              bmw.emplace(bm, load_bm_word(bm, word_idx));
            }
            auto f_vec = u.ForLoop(
                fn, u.I64(0), u.I64(64), u.I64(W), {u.I64(0), st[1], st[2]},
                nullptr, "simd.flt",
                [&](Val* off, const auto& fs) -> vector<Val*> {
                  Val* verr = fs[1];
                  Val* vrep = fs[2];
                  auto vals = eval_vec(*filter, filter_cols, filter_literals,
                                       filter_derived, bmw,
                                       u.b.CreateAdd(blk, off, "", true, false),
                                       off, simd_all_nn, &verr, &vrep,
                                       use_opt_facts ? &filter_opt : nullptr,
                                       {}, {}, {}, flt_dec_ptr, flt_slice_ptr);
                  const auto& t = vals.back().value;
                  Val* keep =
                      u.b.CreateAnd(u.b.CreateNot(t.is_null),
                                    u.b.CreateICmpNE(as_i64(t), vi64(0)));
                  if (!all_frames_unchecked) {
                    keep =
                        u.b.CreateAnd(keep, u.b.CreateNot(vals.back().failed));
                  }
                  return {u.Or(fs[0], u.Shl(pack_mask(keep), off)), verr, vrep};
                },
                /*nuw_step=*/true);
            Val* pass_word = f_vec[0];
            Val* f_verr = f_vec[1];
            Val* f_vrep = f_vec[2];
            vector<Val*> pending(simd_nw_cnt);
            for (size_t k = 0; k < simd_nw_cnt; ++k) pending[k] = st[3 + k];

            BB* skip_bb = u.BB(fn, "s7.skip");
            BB* non0_bb = u.BB(fn, "s7.non0");
            BB* all_bb = u.BB(fn, "s7.all");
            BB* partial_bb = u.BB(fn, "s7.part");
            BB* sparse_bb = u.BB(fn, "s7.sparse");
            BB* mid_bb = u.BB(fn, "s7.mid");
            BB* join_bb = u.BB(fn, "s7.j");
            CBr(u, u.Eq(pass_word, u.I64(0)), skip_bb, non0_bb);
            SetIP(u, skip_bb);
            Br(u, join_bb);

            SetIP(u, non0_bb);
            CBr(u, u.Eq(pass_word, u.I64(~uint64_t{0})), all_bb, partial_bb);

            // Band 3: all 64 rows pass -> dense unmasked SIMD.
            SetIP(u, all_bb);
            vector<Val*> pv_inits;
            pv_inits.reserve(2 + simd_nw_cnt);
            pv_inits.push_back(f_verr);
            pv_inits.push_back(f_vrep);
            for (size_t k = 0; k < simd_nw_cnt; ++k)
              pv_inits.push_back(u.I64(0));
            auto pv = u.ForLoop(
                fn, u.I64(0), u.I64(64), u.I64(W), pv_inits, nullptr,
                "simd.prj",
                [&](Val* off, const auto& ps) -> vector<Val*> {
                  Val* verr = ps[0];
                  Val* vrep = ps[1];
                  vector<Val*> blk_nw(simd_nw_cnt);
                  for (size_t k = 0; k < simd_nw_cnt; ++k)
                    blk_nw[k] = ps[2 + k];
                  Val* lane_base = u.b.CreateAdd(blk, off, "", true, false);
                  Val* cur_base = u.b.CreateAdd(cursor, off, "", true, false);
                  for (size_t i = 0; i < programs.size(); ++i) {
                    const auto& out = bindings[i];
                    const auto& prog = *programs[i];
                    auto vals =
                        eval_vec(prog, out.cols, out.literals, out.derived, bmw,
                                 lane_base, off, simd_all_nn, &verr, &vrep,
                                 use_opt_facts ? &proj_opts[i] : nullptr, {},
                                 {}, {}, proj_dec_ptr(i), proj_slice_ptr(i));
                    auto sv = [&](size_t id, size_t out_idx) {
                      store_vec_lane(vals[id].value, bindings[out_idx].values,
                                     cur_base);
                      if (!elide_simd_nulls) {
                        blk_nw[out_idx] = append_vec_null(
                            blk_nw[out_idx], vals[id].value.is_null, off);
                      }
                    };
                    if (prog.outputs.empty())
                      sv(vals.size() - 1, i);
                    else
                      for (size_t j = 0; j < prog.outputs.size(); ++j)
                        sv(prog.outputs[j], j);
                  }
                  store_vec_rows(cur_base, lane_base);
                  vector<Val*> ret;
                  ret.reserve(2 + simd_nw_cnt);
                  ret.push_back(verr);
                  ret.push_back(vrep);
                  for (Val* w : blk_nw) ret.push_back(w);
                  return ret;
                },
                /*nuw_step=*/true);
            vector<Val*> all_nw(simd_nw_cnt);
            if (!elide_simd_nulls) {
              Val* wi = u.LShr(cursor, u.I64(6));
              Val* bo = u.And(cursor, u.I64(63));
              Val* bo_zero = u.Eq(bo, u.I64(0));
              Val* rsh = u.And(u.Sub(u.I64(64), bo), u.I64(63));
              for (size_t k = 0; k < simd_nw_cnt; ++k) {
                Val* bw = pv[2 + k];
                store_null_word(u.Or(pending[k], u.Shl(bw, bo)), bindings[k],
                                wi);
                all_nw[k] = u.Sel(bo_zero, u.I64(0), u.LShr(bw, rsh));
              }
            }
            Val* all_cur = u.b.CreateAdd(cursor, u.I64(64), "", true, false);
            BB* all_end = u.b.GetInsertBlock();
            Br(u, join_bb);

            // Split partial (1..63) into Band 1 (<=8, cttz) vs Band 2 (9..63).
            // Skip scalar Band 1 when a projection has speculative arena-backed
            // slice ops so the SIMD kernel stays 100% arena-free.
            SetIP(u, partial_bb);
            if (any_proj_slice_deopt) {
              Br(u, mid_bb);
            } else {
              Val* pop = u.b.CreateCall(u.Intrinsic(Intr::ctpop, {u.i64}),
                                        {pass_word});
              CBr(u, u.Ule(pop, u.I64(kSparseTau)), sparse_bb, mid_bb);
            }

            // Band 1: sparse scalar cttz loop.
            SetIP(u, sparse_bb);
            if (filter_dec_frame.may_deopt_in_loop ||
                filter_slice_frame.may_deopt_in_loop) {
              emit_deopt_if(u.b.CreateOrReduce(f_vrep), "s7.sp.ok");
            }
            auto [sp_cur, sp_err, sp_nw] =
                emit_cttz_loop(pass_word, blk, cursor, /*emit_proj=*/true,
                               pending, simd_all_nn);
            Val* sp_verr = u.b.CreateOr(f_verr, splat1(sp_err));
            BB* sp_end = u.b.GetInsertBlock();
            Br(u, join_bb);

            // Band 2: masked SIMD + M9 compressstore.
            SetIP(u, mid_bb);
            vector<Val*> mid_inits;
            mid_inits.reserve(3 + simd_nw_cnt);
            mid_inits.push_back(cursor);
            mid_inits.push_back(f_verr);
            mid_inits.push_back(f_vrep);
            for (Val* w : pending) mid_inits.push_back(w);
            auto mv = u.ForLoop(
                fn, u.I64(0), u.I64(64), u.I64(W), mid_inits, nullptr, "s7.vec",
                [&](Val* off, const auto& ms) -> vector<Val*> {
                  Val* mcur = ms[0];
                  Val* verr = ms[1];
                  Val* vrep = ms[2];
                  vector<Val*> mnw(simd_nw_cnt);
                  for (size_t k = 0; k < simd_nw_cnt; ++k) mnw[k] = ms[3 + k];
                  Val* keep_v = bm_slice(pass_word, off);
                  Val* keep_bits = pack_mask(keep_v);
                  Val* lane_base = u.b.CreateAdd(blk, off, "", true, false);
                  vector<Val*> vnulls(simd_nw_cnt, vi1(false));
                  for (size_t i = 0; i < programs.size(); ++i) {
                    const auto& out = bindings[i];
                    const auto& prog = *programs[i];
                    Val* pe = vi1(false);
                    Val* pr = vi1(false);
                    auto vals =
                        eval_vec(prog, out.cols, out.literals, out.derived, bmw,
                                 lane_base, off, simd_all_nn, &pe, &pr,
                                 use_opt_facts ? &proj_opts[i] : nullptr, {},
                                 {}, {}, proj_dec_ptr(i), proj_slice_ptr(i));
                    // Projection errors are observable only on passing lanes;
                    // use select (not and) so poison on filtered lanes never
                    // propagates into the OR-reduce branch.
                    verr = u.b.CreateOr(
                        verr, u.b.CreateSelect(keep_v, pe, vi1(false)));
                    vrep = u.b.CreateOr(
                        vrep, u.b.CreateSelect(keep_v, pr, vi1(false)));
                    auto sv = [&](size_t id, size_t out_idx) {
                      emit_compress_val(vals[id].value,
                                        bindings[out_idx].values, mcur, keep_v);
                      if (!elide_simd_nulls)
                        vnulls[out_idx] = vals[id].value.is_null;
                    };
                    if (prog.outputs.empty())
                      sv(vals.size() - 1, i);
                    else
                      for (size_t j = 0; j < prog.outputs.size(); ++j)
                        sv(prog.outputs[j], j);
                  }
                  emit_compress_rows(mcur, lane_base, keep_v);
                  Val* k_cnt = popcnt_mask(keep_v);
                  append_compacted_nulls(mcur, k_cnt, keep_bits, vnulls, mnw);
                  Val* next_c = u.b.CreateAdd(mcur, k_cnt, "", true, false);
                  vector<Val*> ret;
                  ret.reserve(3 + simd_nw_cnt);
                  ret.push_back(next_c);
                  ret.push_back(verr);
                  ret.push_back(vrep);
                  for (Val* w : mnw) ret.push_back(w);
                  return ret;
                },
                /*nuw_step=*/true);
            BB* mid_end = u.b.GetInsertBlock();
            Br(u, join_bb);

            SetIP(u, join_bb);
            auto mk4 = [&](Ty* ty, Val* v0, Val* v1p, Val* v2, Val* v3) {
              auto* phi = u.b.CreatePHI(ty, 4);
              phi->addIncoming(v0, skip_bb);
              phi->addIncoming(v1p, all_end);
              phi->addIncoming(v2, sp_end);
              phi->addIncoming(v3, mid_end);
              return phi;
            };
            vector<Val*> ret;
            ret.reserve(3 + simd_nw_cnt);
            ret.push_back(mk4(u.i64, cursor, all_cur, sp_cur, mv[0]));
            ret.push_back(mk4(v1, f_verr, pv[0], sp_verr, mv[1]));
            ret.push_back(mk4(v1, f_vrep, pv[1], f_vrep, mv[2]));
            for (size_t k = 0; k < simd_nw_cnt; ++k) {
              ret.push_back(
                  mk4(u.i64, pending[k], all_nw[k], sp_nw[k], mv[3 + k]));
            }
            return ret;
          },
          /*nuw_step=*/true);
      body_cursor = end[0];
      body_err = u.b.CreateOrReduce(end[1]);
      body_deopt = u.b.CreateOrReduce(end[2]);
      for (size_t k = 0; k < simd_nw_cnt; ++k) body_nw[k] = end[3 + k];
    }

    // L18 + E10: check deopt before error barrier (RunStage transparently
    // replays on Tier C0 when speculative Dec64 i64 SIMD overflows).
    if (body_deopt != BFalse(u)) {
      BB* no_deopt = u.BB(fn, "stage.nodeopt");
      CBr(u, body_deopt, get_deopt_bb(), no_deopt, u.UnlikelyWeights());
      SetIP(u, no_deopt);
    }
    if (!all_frames_unchecked || body_err != BFalse(u)) {
      BB* ok = u.BB(fn, "stage.ok");
      CBr(u, body_err, overflow, ok, u.UnlikelyWeights());
      SetIP(u, ok);
    }
    Val* out_count = filter ? body_cursor : full_end;
    if (elide_simd_nulls) {
      emit_zero_null_words(out_count);
    } else if (filter && output_count > 0) {
      flush_pending_tail(out_count, body_nw);
    }
    Ret(u, out_count);
  };
  if (is_packed_edge) {
    emit_loop(nullptr, /*assume_nonnull=*/false, "packed.edge");
  } else if (is_reduce && simd_width >= 2U && !is_reduce_sel) {
    reduce_sel_fn =
        u.CreateFn(u.i64, {u.ptr, u.i64, u.i64}, "tinylamb_reduce_stage_gen",
                   LFn::InternalLinkage, {0}, {0}, {}, {0});
    reduce_sel_fn->addFnAttr(llvm::Attribute::NoInline);
    reduce_sel_fn->addFnAttr(llvm::Attribute::NoUnwind);
    reduce_sel_fn->addFnAttr(llvm::Attribute::WillReturn);
    Val* unaligned =
        u.Ne(u.And(u.Or(start_arg, count_arg), u.I64(63)), u.I64(0));
    Val* need_gen = u.Or(u.b.CreateIsNotNull(selection_arg), unaligned);
    BB* sel_bb = u.BB(fn, "r.sel");
    BB* dns_bb = u.BB(fn, "r.dns");
    CBr(u, need_gen, sel_bb, dns_bb, u.UnlikelyWeights());
    SetIP(u, sel_bb);
    auto* tc =
        u.b.CreateCall(reduce_sel_fn, {reduce_desc, start_arg, count_arg});
    tc->setTailCallKind(llvm::CallInst::TCK_Tail);
    Ret(u, tc);
    SetIP(u, dns_bb);
    emit_simd_dense();
  } else if (is_reduce) {
    using enum JitStageAggKind;
    const size_t na = reduce_aggs.size();
    auto* f64_ty = u.b.getDoubleTy();
    auto* i128_ty = u.b.getInt128Ty();
    auto r_byte = [&](Val* base, uint32_t off) -> Val* {
      return off == 0 ? base : u.b.CreateInBoundsGEP(u.i8, base, u.I64(off));
    };
    auto load_rdesc = [&](Ty* ty, size_t off) -> Val* {
      auto* ld = u.b.CreateLoad(
          ty, u.b.CreateInBoundsGEP(u.i8, reduce_desc, u.I64(off)));
      TagAlias(ld, in_scope_md, in_noalias_md);
      return ld;
    };
    auto r_load = [&](Ty* ty, Val* ptr) -> Val* {
      auto* ld = u.b.CreateLoad(ty, ptr);
      TagAlias(ld, reduce_state_alias.scope, reduce_state_alias.noalias);
      return ld;
    };
    auto r_store = [&](Val* v, Val* ptr) {
      auto* st = u.b.CreateStore(v, ptr);
      TagAlias(st, reduce_state_alias.scope, reduce_state_alias.noalias);
    };
    auto r_bit_ptr = [&](Val* rec, uint32_t base_off, uint16_t bit) {
      return r_byte(rec, base_off + (static_cast<uint32_t>(bit >> 6) * 8U));
    };
    auto r_test_bit = [&](Val* rec, uint32_t base_off, uint16_t bit) {
      return u.Ne(u.And(r_load(u.i64, r_bit_ptr(rec, base_off, bit)),
                        u.I64(uint64_t{1} << (bit & 63U))),
                  u.I64(0));
    };
    auto r_set_bit = [&](Val* rec, uint32_t base_off, uint16_t bit, Val* cond) {
      Val* p = r_bit_ptr(rec, base_off, bit);
      r_store(u.Or(r_load(u.i64, p),
                   u.Sel(cond, u.I64(uint64_t{1} << (bit & 63U)), u.I64(0))),
              p);
    };
    constexpr uint64_t kErrBit = uint64_t{1};
    auto seen_bit = [](size_t a) constexpr -> uint64_t {
      return uint64_t{1} << (1U + 3U * a);
    };
    auto wseen_bit = [](size_t a) constexpr -> uint64_t {
      return uint64_t{1} << (2U + 3U * a);
    };
    auto wnnz_bit = [](size_t a) constexpr -> uint64_t {
      return uint64_t{1} << (3U + 3U * a);
    };
    auto set_flag_if = [&](Val* flg, Val* cond, uint64_t mask) -> Val* {
      if (mask == 0 || cond == BFalse(u)) return flg;
      return u.Or(flg, u.Sel(cond, u.I64(mask), u.I64(0)));
    };
    struct SInfo {
      bool needs_cnt{false};
      bool needs_seen{false};
      size_t cnt_ord{0};
      size_t s0{0};
    };
    vector<SInfo> sinfo(na);
    size_t num_cnts = 0;
    for (size_t a = 0; a < na; ++a) {
      const auto& ab = reduce_aggs[a];
      const auto& f = reduce_layout.fields[a];
      const bool is_dir = ab.expr_index == StageAggBinding::kDirectInput;
      const bool may_null = !is_dir || ab.spec.nullable;
      const bool is_minmax =
          ab.spec.kind == kMinInt64 || ab.spec.kind == kMaxInt64 ||
          ab.spec.kind == kMinDouble || ab.spec.kind == kMaxDouble;
      sinfo[a].needs_cnt =
          f.has_count && ab.spec.kind != kCountStar && may_null;
      if (sinfo[a].needs_cnt) sinfo[a].cnt_ord = num_cnts++;
      sinfo[a].needs_seen =
          !f.has_count && (f.needs_non_empty_bit || is_minmax) && may_null;
    }
    vector<Val*> zst;
    zst.push_back(u.I64(0));  // [0] packed flags
    const size_t matched_slot = filter ? zst.size() : SIZE_MAX;
    if (filter) zst.push_back(u.I64(0));
    const size_t cnt_base = zst.size();
    const size_t num_cnt_words = (num_cnts + 3U) / 4U;
    for (size_t w = 0; w < num_cnt_words; ++w) zst.push_back(u.I64(0));
    for (size_t a = 0; a < na; ++a) {
      sinfo[a].s0 = zst.size();
      switch (reduce_aggs[a].spec.kind) {
        case kCountStar:
        case kCountExpr:
          break;
        case kSumInt64:
          zst.push_back(llvm::ConstantInt::get(i128_ty, 0));
          break;
        case kMinInt64:
          zst.push_back(u.I64(
              static_cast<uint64_t>(std::numeric_limits<int64_t>::max())));
          break;
        case kMaxInt64:
          zst.push_back(u.I64(
              static_cast<uint64_t>(std::numeric_limits<int64_t>::min())));
          break;
        case kMinDouble:
          zst.push_back(llvm::ConstantFP::get(
              f64_ty, std::numeric_limits<double>::infinity()));
          break;
        case kMaxDouble:
          zst.push_back(llvm::ConstantFP::get(
              f64_ty, -std::numeric_limits<double>::infinity()));
          break;
        case kSumDouble:
          zst.push_back(u.I64(0));
          zst.push_back(u.I64(0));
          if (!reduce_two_limb) zst.push_back(u.I64(0));
          break;
      }
    }
    const size_t nslots = zst.size();
    auto add_packed_cnt = [&](vector<Val*>& st, size_t ord, Val* valid) {
      const size_t wi = cnt_base + (ord >> 2U);
      const uint64_t sh = static_cast<uint64_t>((ord & 3U) * 16U);
      Val* d = u.Sel(valid, u.I64(uint64_t{1} << sh), u.I64(0));
      st[wi] = u.b.CreateAdd(st[wi], d, "", true, false);
    };
    auto get_packed_cnt = [&](const vector<Val*>& st, size_t ord) -> Val* {
      const size_t wi = cnt_base + (ord >> 2U);
      const uint64_t sh = static_cast<uint64_t>((ord & 3U) * 16U);
      Val* v = sh == 0 ? st[wi] : u.LShr(st[wi], u.I64(sh));
      return u.And(v, u.I64(0xFFFFU));
    };
    auto row_res = u.ForLoop(
        fn, start_arg, count_arg, u.I64(1), zst, nullptr, "rs.row",
        [&](Val* idx, const auto& st) -> vector<Val*> {
          Val* sel_p = load_rdesc(u.ptr, offsetof(ReduceDesc, selection));
          Val* lane = u.IfElse(
              u.b.CreateIsNotNull(sel_p), "rs.l",
              [&]() -> Val* {
                return u.b.CreateZExt(load_in(u.i32, sel_p, idx, true), u.i64);
              },
              [&]() -> Val* { return idx; });
          auto apply = [&](vector<Val*> cur) -> vector<Val*> {
            if (filter) {
              cur[matched_slot] =
                  u.b.CreateAdd(cur[matched_slot], u.I64(1), "", true, false);
            }
            vector<vector<Checked>> evals(programs.size());
            for (size_t e = 0; e < programs.size(); ++e) {
              Val* pe = BFalse(u);
              evals[e] =
                  evaluate(*programs[e], bindings[e].cols, bindings[e].literals,
                           bindings[e].derived, bindings[e].imm_str_globals,
                           bindings[e].hoisted_num_lits, lane, precomputed[e],
                           {}, nullptr, nullptr, {}, {}, nullptr, &pe,
                           /*dense_inbounds=*/false, false,
                           use_opt_facts ? &proj_opts[e] : nullptr);
              cur[0] = set_flag_if(cur[0], pe, kErrBit);
            }
            for (size_t a = 0; a < na; ++a) {
              const auto& ab = reduce_aggs[a];
              const auto& si = sinfo[a];
              if (ab.spec.kind == kCountStar) continue;
              Val* sbits = nullptr;
              Val* valid = nullptr;
              if (ab.expr_index == StageAggBinding::kDirectInput) {
                if (ab.spec.nullable) {
                  Val* bm = load_rdesc(
                      u.ptr, offsetof(ReduceDesc, dnulls) + a * sizeof(void*));
                  valid = u.IfElse(
                      u.b.CreateIsNull(bm), "rsn.0",
                      [&]() -> Val* { return BTrue(u); },
                      [&]() -> Val* {
                        Val* w =
                            load_in(u.i64, bm, u.LShr(lane, u.I64(6)), true);
                        return u.Eq(
                            u.And(u.LShr(w, u.And(lane, u.I64(63))), u.I64(1)),
                            u.I64(0));
                      });
                } else {
                  valid = BTrue(u);
                }
                if (ab.spec.kind != kCountExpr) {
                  Val* dv = load_rdesc(
                      u.ptr, offsetof(ReduceDesc, dvals) + a * sizeof(void*));
                  sbits = load_in(u.i64, dv, lane, true);
                }
              } else {
                const auto& prog = *programs[ab.expr_index];
                const uint32_t rid =
                    prog.outputs.empty()
                        ? static_cast<uint32_t>(prog.code.size() - 1U)
                        : prog.outputs[ab.root_index];
                const auto& rv = evals[ab.expr_index][rid].value;
                valid = u.Not(rv.is_null);
                sbits = ab.spec.kind == kCountExpr ? nullptr : rv.bits;
              }
              const size_t k = si.s0;
              switch (ab.spec.kind) {
                case kCountStar:
                  break;
                case kCountExpr:
                  if (si.needs_cnt) add_packed_cnt(cur, si.cnt_ord, valid);
                  break;
                case kSumInt64:
                  cur[k] = u.b.CreateAdd(
                      cur[k],
                      u.b.CreateSExt(u.Sel(valid, sbits, u.I64(0)), i128_ty));
                  if (si.needs_cnt) add_packed_cnt(cur, si.cnt_ord, valid);
                  if (si.needs_seen)
                    cur[0] = set_flag_if(cur[0], valid, seen_bit(a));
                  break;
                case kMinInt64:
                case kMaxInt64: {
                  Val* cmp = ab.spec.kind == kMinInt64 ? u.Slt(sbits, cur[k])
                                                       : u.Sgt(sbits, cur[k]);
                  cur[k] =
                      u.Sel(u.b.CreateLogicalAnd(valid, cmp), sbits, cur[k]);
                  if (si.needs_cnt) add_packed_cnt(cur, si.cnt_ord, valid);
                  if (si.needs_seen)
                    cur[0] = set_flag_if(cur[0], valid, seen_bit(a));
                  break;
                }
                case kMinDouble:
                case kMaxDouble: {
                  Val* fv = u.b.CreateBitCast(sbits, f64_ty);
                  cur[0] = set_flag_if(
                      cur[0],
                      u.b.CreateLogicalAnd(valid, u.b.CreateFCmpUNO(fv, fv)),
                      kErrBit);
                  Val* cmp = ab.spec.kind == kMinDouble
                                 ? u.b.CreateFCmpOLT(fv, cur[k])
                                 : u.b.CreateFCmpOGT(fv, cur[k]);
                  cur[k] = u.Sel(u.b.CreateLogicalAnd(valid, cmp), fv, cur[k]);
                  if (si.needs_cnt) add_packed_cnt(cur, si.cnt_ord, valid);
                  if (si.needs_seen)
                    cur[0] = set_flag_if(cur[0], valid, seen_bit(a));
                  break;
                }
                case kSumDouble: {
                  Val* w0_i64 = u.b.CreateSExt(
                      load_rdesc(u.i32, offsetof(ReduceDesc, w0) +
                                            a * sizeof(int32_t)),
                      u.i64);
                  Val* c2 = reduce_two_limb ? nullptr : cur[k + 2];
                  auto nks = EmitK5bWindowStep(
                      u, 1, sbits, valid, w0_i64,
                      {cur[k], cur[k + 1], c2, BFalse(u), BFalse(u), nullptr},
                      reduce_two_limb, /*split_oow=*/true);
                  cur[k] = nks.l0;
                  cur[k + 1] = nks.l1;
                  if (!reduce_two_limb) cur[k + 2] = nks.l2;
                  const uint64_t ws_mask =
                      wseen_bit(a) | (si.needs_seen ? seen_bit(a) : 0ULL);
                  cur[0] = set_flag_if(cur[0], nks.seen, ws_mask);
                  cur[0] = set_flag_if(cur[0], nks.nnz, wnnz_bit(a));
                  if (si.needs_cnt) add_packed_cnt(cur, si.cnt_ord, valid);
                  BB* pre_o = u.b.GetInsertBlock();
                  BB* ob = u.BB(fn, "rso.w");
                  BB* ob_c = u.BB(fn, "rso.c");
                  BB* ob_s = u.BB(fn, "rso.s");
                  BB* okb = u.BB(fn, "rso.ok");
                  CBr(u, nks.oow, ob, okb, u.UnlikelyWeights());
                  SetIP(u, ob);
                  Val* mb = load_rdesc(u.ptr, offsetof(ReduceDesc, miss_buf));
                  CBr(u, u.b.CreateIsNull(mb), overflow, ob_c,
                      u.UnlikelyWeights());
                  SetIP(u, ob_c);
                  Val* cnt_p = r_byte(mb, offsetof(ExactF64MissBuf, count));
                  Val* cnt32 = r_load(u.i32, cnt_p);
                  Val* cap32 = r_load(
                      u.i32, r_byte(mb, offsetof(ExactF64MissBuf, capacity)));
                  CBr(u, u.b.CreateICmpUGE(cnt32, cap32), overflow, ob_s,
                      u.UnlikelyWeights());
                  SetIP(u, ob_s);
                  Val* cnt64 = u.b.CreateZExt(cnt32, u.i64);
                  Val* bp = r_load(u.ptr,
                                   r_byte(mb, offsetof(ExactF64MissBuf, bits)));
                  Val* ap = r_load(
                      u.ptr, r_byte(mb, offsetof(ExactF64MissBuf, agg_idx)));
                  r_store(sbits, u.b.CreateInBoundsGEP(u.i64, bp, cnt64));
                  r_store(u.b.getInt16(static_cast<uint16_t>(a)),
                          u.b.CreateInBoundsGEP(u.b.getInt16Ty(), ap, cnt64));
                  r_store(u.b.CreateAdd(cnt32, u.I32(1), "", true, false),
                          cnt_p);
                  Val* ob_flg =
                      si.needs_seen ? u.Or(cur[0], u.I64(seen_bit(a))) : cur[0];
                  Br(u, okb);
                  SetIP(u, okb);
                  if (si.needs_seen) {
                    cur[0] = u.Phi2(u.i64, cur[0], pre_o, ob_flg, ob_s);
                  }
                  break;
                }
              }
            }
            return cur;
          };
          if (!filter) return apply(vector<Val*>(st.begin(), st.end()));
          Val* fe = BFalse(u);
          auto fv =
              evaluate(*filter, filter_cols, filter_literals, filter_derived,
                       filter_imm_str_globals, filter_hoisted_num_lits, lane,
                       filter_cache, {}, nullptr, nullptr, {}, {}, nullptr, &fe,
                       /*dense_inbounds=*/false, false,
                       use_opt_facts ? &filter_opt : nullptr);
          const auto& t = fv.back().value;
          Val* keep = u.b.CreateLogicalAnd(
              u.Not(fe),
              u.b.CreateLogicalAnd(u.Not(t.is_null), u.Ne(t.bits, u.I64(0))));
          vector<Val*> st_e(st.begin(), st.end());
          st_e[0] = set_flag_if(st_e[0], fe, kErrBit);
          BB* pre = u.b.GetInsertBlock();
          BB* kb = u.BB(fn, "rs.k");
          BB* mb = u.BB(fn, "rs.m");
          CBr(u, keep, kb, mb);
          SetIP(u, kb);
          auto nxt = apply(st_e);
          BB* ke = u.b.GetInsertBlock();
          Br(u, mb);
          SetIP(u, mb);
          vector<Val*> mg(nslots);
          for (size_t k = 0; k < nslots; ++k) {
            mg[k] = (nxt[k] == st_e[k])
                        ? st_e[k]
                        : static_cast<Val*>(u.Phi2(st_e[k]->getType(), nxt[k],
                                                   ke, st_e[k], pre));
          }
          return mg;
        },
        /*nuw_step=*/true);
    Val* flags_v = row_res[0];
    BB* ok_e = u.BB(fn, "rs.ok");
    CBr(u, u.Ne(u.And(flags_v, u.I64(kErrBit)), u.I64(0)), overflow, ok_e,
        u.UnlikelyWeights());
    SetIP(u, ok_e);
    Val* t_matched =
        filter ? row_res[matched_slot] : u.Sub(count_arg, start_arg);
    bool any_has_count = false;
    bool any_state_touch = !reduce_all_sum_double;
    vector<Val*> add_cnt(na, nullptr);
    vector<Val*> new_cnt(na, nullptr);
    for (size_t a = 0; a < na; ++a) {
      const auto& f = reduce_layout.fields[a];
      if (f.has_count) {
        any_has_count = true;
        any_state_touch = true;
        add_cnt[a] = sinfo[a].needs_cnt
                         ? get_packed_cnt(row_res, sinfo[a].cnt_ord)
                         : t_matched;
      } else if (f.needs_non_empty_bit) {
        any_state_touch = true;
      }
    }
    Val* st_ptr = any_state_touch
                      ? load_rdesc(u.ptr, offsetof(ReduceDesc, state_buf))
                      : nullptr;
    if (any_has_count) {
      auto check_counts = [&] {
        for (size_t a = 0; a < na; ++a) {
          const auto& f = reduce_layout.fields[a];
          if (!f.has_count) continue;
          Val* c0 = r_load(u.i64, r_byte(st_ptr, f.count_offset));
          auto [nc, ovf] = EmitOvf(u, Intr::sadd_with_overflow, c0, add_cnt[a]);
          new_cnt[a] = nc;
          BB* cok = u.BB(fn, "rs.cok");
          CBr(u, ovf, overflow, cok, u.UnlikelyWeights());
          SetIP(u, cok);
        }
      };
      if (!reduce_all_sum_double) {
        check_counts();
      } else {
        BB* pre_cs = u.b.GetInsertBlock();
        BB* cs = u.BB(fn, "rs.cs");
        BB* cd = u.BB(fn, "rs.cd");
        CBr(u, u.b.CreateIsNotNull(st_ptr), cs, cd);
        SetIP(u, cs);
        check_counts();
        BB* ce = u.b.GetInsertBlock();
        Br(u, cd);
        SetIP(u, cd);
        for (size_t a = 0; a < na; ++a) {
          if (new_cnt[a] != nullptr)
            new_cnt[a] = u.Phi2(u.i64, new_cnt[a], ce, u.I64(0), pre_cs);
        }
      }
    }
    Val* ko_base = reduce_any_sum_double
                       ? load_rdesc(u.ptr, offsetof(ReduceDesc, k5b_out))
                       : nullptr;
    for (size_t a = 0; a < na; ++a) {
      const auto& ab = reduce_aggs[a];
      const auto& f = reduce_layout.fields[a];
      const auto& si = sinfo[a];
      auto any_valid_of = [&]() -> Val* {
        if (f.has_count) return u.Ne(add_cnt[a], u.I64(0));
        if (si.needs_seen)
          return u.Ne(u.And(flags_v, u.I64(seen_bit(a))), u.I64(0));
        return u.Ne(t_matched, u.I64(0));
      };
      auto commit_meta = [&](Val* any_v, bool guarded) {
        if (!f.has_count && !f.needs_non_empty_bit) return;
        auto dm = [&] {
          if (f.has_count)
            r_store(new_cnt[a], r_byte(st_ptr, f.count_offset));
          else
            r_set_bit(st_ptr, reduce_layout.non_empty_offset, f.non_empty_bit,
                      any_v);
        };
        if (!guarded) {
          dm();
          return;
        }
        BB* ms = u.BB(fn, "rsm.s");
        BB* md = u.BB(fn, "rsm.d");
        CBr(u, u.b.CreateIsNotNull(st_ptr), ms, md);
        SetIP(u, ms);
        dm();
        Br(u, md);
        SetIP(u, md);
      };
      auto pne = [&]() -> Val* {
        if (f.has_count)
          return u.Ne(r_load(u.i64, r_byte(st_ptr, f.count_offset)), u.I64(0));
        return r_test_bit(st_ptr, reduce_layout.non_empty_offset,
                          f.non_empty_bit);
      };
      switch (ab.spec.kind) {
        case kCountStar:
        case kCountExpr:
          commit_meta(BTrue(u), false);
          break;
        case kSumInt64: {
          Val* p_lo = r_load(u.i64, r_byte(st_ptr, f.value_offset));
          Val* p_hi = r_load(u.i64, r_byte(st_ptr, f.high_offset));
          Val* p128 =
              u.b.CreateOr(u.b.CreateZExt(p_lo, i128_ty),
                           u.b.CreateShl(u.b.CreateSExt(p_hi, i128_ty),
                                         llvm::ConstantInt::get(i128_ty, 64)));
          Val* tot = u.b.CreateAdd(
              u.Sel(pne(), p128, llvm::ConstantInt::get(i128_ty, 0)),
              row_res[si.s0]);
          r_store(u.b.CreateTrunc(tot, u.i64), r_byte(st_ptr, f.value_offset));
          r_store(u.b.CreateTrunc(
                      u.b.CreateLShr(tot, llvm::ConstantInt::get(i128_ty, 64)),
                      u.i64),
                  r_byte(st_ptr, f.high_offset));
          commit_meta(any_valid_of(), false);
          break;
        }
        case kMinInt64:
        case kMaxInt64: {
          Val* any_v = any_valid_of();
          Val* pv = r_load(u.i64, r_byte(st_ptr, f.value_offset));
          Val* cmp = ab.spec.kind == kMinInt64 ? u.Slt(row_res[si.s0], pv)
                                               : u.Sgt(row_res[si.s0], pv);
          r_store(u.Sel(u.b.CreateLogicalAnd(
                            any_v, u.b.CreateLogicalOr(u.Not(pne()), cmp)),
                        row_res[si.s0], pv),
                  r_byte(st_ptr, f.value_offset));
          commit_meta(any_v, false);
          break;
        }
        case kMinDouble:
        case kMaxDouble: {
          Val* any_v = any_valid_of();
          Val* pb = r_load(u.i64, r_byte(st_ptr, f.value_offset));
          Val* pf = u.b.CreateBitCast(pb, f64_ty);
          Val* cmp = ab.spec.kind == kMinDouble
                         ? u.b.CreateFCmpOLT(row_res[si.s0], pf)
                         : u.b.CreateFCmpOGT(row_res[si.s0], pf);
          r_store(u.Sel(u.b.CreateLogicalAnd(
                            any_v, u.b.CreateLogicalOr(u.Not(pne()), cmp)),
                        u.b.CreateBitCast(row_res[si.s0], u.i64), pb),
                  r_byte(st_ptr, f.value_offset));
          commit_meta(any_v, false);
          break;
        }
        case kSumDouble: {
          commit_meta(any_valid_of(), reduce_all_sum_double);
          Val* ko =
              r_byte(ko_base, static_cast<uint32_t>(a * sizeof(ReduceK5bOut)));
          Val* sl2 = reduce_two_limb ? static_cast<Val*>(u.I64(0))
                                     : row_res[si.s0 + 2];
          Val* wseen = u.Ne(u.And(flags_v, u.I64(wseen_bit(a))), u.I64(0));
          Val* wnnz = u.Ne(u.And(flags_v, u.I64(wnnz_bit(a))), u.I64(0));
          Val* kflg = u.Sel(wseen,
                            u.Sel(wnnz,
                                  u.I64(ExactF64Sum::kFlagSeen |
                                        ExactF64Sum::kFlagNonNegativeZero),
                                  u.I64(ExactF64Sum::kFlagSeen)),
                            u.I64(0));
          r_store(row_res[si.s0], r_byte(ko, offsetof(ReduceK5bOut, l0)));
          r_store(row_res[si.s0 + 1], r_byte(ko, offsetof(ReduceK5bOut, l1)));
          r_store(sl2, r_byte(ko, offsetof(ReduceK5bOut, l2)));
          r_store(kflg, r_byte(ko, offsetof(ReduceK5bOut, flags)));
          break;
        }
      }
    }
    Ret(u, t_matched);
  } else if (packed && simd_width >= 2U) {
    emit_simd_dense();
  } else if (packed) {
    emit_loop(nullptr, /*assume_nonnull=*/false, "scalar_stage");
  } else if (is_single_gen) {
    emit_loop(selection_arg, /*assume_nonnull=*/false, "stage_gen");
  } else if (simd_width >= 2U) {
    emit_simd_dense();
  } else if (is_single_hot) {
    emit_loop(nullptr, /*assume_nonnull=*/true, "stage_hot");
  } else {
    emit_loop(nullptr, /*assume_nonnull=*/false, "stage_warm");
  }
  SetIP(u, overflow);
  Ret(u, u.I64(UINT64_MAX));
  if (in_scope_md != nullptr) {
    std::unordered_map<const Val*, AliasTag> alias_bases;
    const AliasTag in_tag{in_scope_md, in_noalias_md};
    auto add_in = [&](const Val* p) {
      if (p) alias_bases.emplace(p, in_tag);
    };
    add_in(selection_arg);
    add_in(filter_literals);
    add_in(reduce_desc);
    add_in(reduce_expr_in_arr);
    add_in(reduce_expr_lit_arr);
    if (packed) {
      add_in(outer->getArg(0));
    } else if (filter && !is_reduce) {
      add_in(outer->getArg(3));
    }
    for (const auto& c : filter_cols) {
      add_in(c.data);
      add_in(c.bitmap);
      add_in(c.inputs_base);
    }
    for (size_t i = 0; i < layouts.size(); ++i) {
      add_in(columns[i].codes);
      add_in(columns[i].nulls);
      add_in(columns[i].entries);
    }
    for (const auto& b : bindings) {
      add_in(b.literals);
      for (const auto& c : b.cols) {
        add_in(c.data);
        add_in(c.bitmap);
        add_in(c.inputs_base);
      }
      if (b.values)
        alias_bases.emplace(b.values, AliasTag{b.val_scope, b.val_noalias});
      if (b.nulls)
        alias_bases.emplace(b.nulls, AliasTag{b.null_scope, b.null_noalias});
    }
    if (logical_rows_arg) alias_bases.emplace(logical_rows_arg, rows_alias);
    TagUntaggedMemOps(fn, alias_bases);
  }
  if (simd_width >= 2U && !is_single_gen) {
    jit_detail::DisableFnLoopVectorization(*fn);
  }
  auto has_external_call = [](const LFn& f) {
    for (const auto& bb : f) {
      for (const auto& inst : bb) {
        if (const auto* cb = llvm::dyn_cast<llvm::CallBase>(&inst)) {
          const LFn* callee = cb->getCalledFunction();
          if (callee == nullptr || !callee->isIntrinsic()) return true;
        }
      }
    }
    return false;
  };
  if (is_reduce || lazy_packed_cols) {
    jit_detail::DisableFnLoopLicm(*fn);
  }
  if (!is_reduce && !packed && simd_width == 0 &&
      (total_in_sets >= 1U || total_likes >= 1U || total_str_cmps >= 2U ||
       has_external_call(*fn) || (defer_out_ptrs && output_count >= 5U))) {
    jit_detail::DisableFnLoopLicm(*fn);
  }
  if (packed_edge_fn != nullptr) {
    EmitStage(programs, filter, layouts, input_columns, links, decimal_inputs,
              stage_ir, /*simd_width=*/0, use_opt_facts, guards, frame_columns,
              StageVariant::kPackedEdge, packed_edge_fn, wp_all_unchecked);
  }
  if (reduce_sel_fn != nullptr) {
    EmitStage(programs, filter, {}, {}, links, {}, stage_ir, /*simd_width=*/0,
              use_opt_facts, guards, frame_columns, StageVariant::kReduceSel,
              reduce_sel_fn, wp_all_unchecked, precomputed_filter_opt,
              precomputed_proj_opts, reduce_aggs, reduce_two_limb);
  }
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
CivilPartsIr EmitNeriSchneiderCivil(IrUnit& u, Val* safe_i64,
                                    unsigned vec_width) {
  auto* t32 = vec_width > 0 ? static_cast<llvm::Type*>(
                                  llvm::FixedVectorType::get(u.i32, vec_width))
                            : static_cast<llvm::Type*>(u.i32);
  auto* t64 = vec_width > 0 ? static_cast<llvm::Type*>(
                                  llvm::FixedVectorType::get(u.i64, vec_width))
                            : static_cast<llvm::Type*>(u.i64);
  auto c32 = [&](uint32_t v) -> Val* {
    auto* s = u.I32(v);
    return vec_width > 0 ? llvm::ConstantVector::getSplat(
                               llvm::ElementCount::getFixed(vec_width), s)
                         : static_cast<Val*>(s);
  };
  auto c64 = [&](uint64_t v) -> Val* {
    auto* s = u.I64(v);
    return vec_width > 0 ? llvm::ConstantVector::getSplat(
                               llvm::ElementCount::getFixed(vec_width), s)
                         : static_cast<Val*>(s);
  };
  // Shift by 719468 + 72 * 146097 = 11,238,452 so r0 in [238449, 22238455].
  Val* r0 = u.b.CreateAdd(u.b.CreateTrunc(safe_i64, t32), c32(11238452U));
  Val* n1 = u.b.CreateAdd(u.b.CreateShl(r0, c32(2U)), c32(3U));
  Val* q1 = u.b.CreateTrunc(
      u.b.CreateLShr(u.b.CreateMul(u.b.CreateZExt(n1, t64), c64(963315389ULL)),
                     c64(47U)),
      t32);
  Val* r1 = u.b.CreateSub(n1, u.b.CreateMul(q1, c32(146097U)));
  Val* n2 = u.b.CreateOr(r1, c32(3U));
  Val* q2 = u.b.CreateTrunc(
      u.b.CreateLShr(u.b.CreateMul(u.b.CreateZExt(n2, t64), c64(2939745ULL)),
                     c64(32U)),
      t32);
  Val* r2 = u.b.CreateSub(n2, u.b.CreateMul(q2, c32(1461U)));
  Val* doy_mar = u.b.CreateLShr(r2, c32(2U));
  Val* n3 = u.b.CreateAdd(u.b.CreateMul(doy_mar, c32(2141U)), c32(197913U));
  Val* m_mar = u.b.CreateLShr(n3, c32(16U));
  Val* day = u.b.CreateAdd(
      u.b.CreateLShr(
          u.b.CreateMul(u.b.CreateAnd(n3, c32(0xFFFFU)), c32(31345U)),
          c32(26U)),
      c32(1U));
  Val* jan_feb = u.b.CreateICmpUGE(doy_mar, c32(306U));
  Val* m = u.b.CreateSelect(jan_feb, u.b.CreateSub(m_mar, c32(12U)), m_mar);
  Val* y_mar = u.b.CreateAdd(u.b.CreateMul(q1, c32(100U)), q2);
  Val* y = u.b.CreateSub(u.b.CreateAdd(y_mar, u.b.CreateZExt(jan_feb, t32)),
                         c32(28800U));
  Val* q = u.b.CreateLShr(u.b.CreateMul(u.b.CreateAdd(m, c32(2U)), c32(11U)),
                          c32(5U));
  Val* q2_div4 = u.b.CreateICmpEQ(u.b.CreateAnd(q2, c32(3U)), c32(0U));
  Val* q2_nz = u.b.CreateICmpNE(q2, c32(0U));
  Val* q1_div4 = u.b.CreateICmpEQ(u.b.CreateAnd(q1, c32(3U)), c32(0U));
  Val* leap = u.b.CreateAnd(q2_div4, u.b.CreateOr(q2_nz, q1_div4));
  Val* ord = u.b.CreateSelect(
      jan_feb, u.b.CreateSub(doy_mar, c32(306U)),
      u.b.CreateAdd(doy_mar,
                    u.b.CreateAdd(c32(59U), u.b.CreateZExt(leap, t32))));
  return CivilPartsIr{
      .y = u.b.CreateSExt(y, t64),
      .m = u.b.CreateZExt(m, t64),
      .d = u.b.CreateZExt(day, t64),
      .q = u.b.CreateZExt(q, t64),
      .ord = u.b.CreateZExt(ord, t64),
  };
}

Val* EmitWeekdayMulhi(IrUnit& u, Val* safe_i64, uint32_t epoch_offset,
                      unsigned vec_width) {
  constexpr uint32_t kShift7 =
      static_cast<uint32_t>(((-kDateMinDays + 6) / 7) * 7);
  auto* t32 = vec_width > 0 ? static_cast<llvm::Type*>(
                                  llvm::FixedVectorType::get(u.i32, vec_width))
                            : static_cast<llvm::Type*>(u.i32);
  auto* t64 = vec_width > 0 ? static_cast<llvm::Type*>(
                                  llvm::FixedVectorType::get(u.i64, vec_width))
                            : static_cast<llvm::Type*>(u.i64);
  auto c32 = [&](uint32_t v) -> Val* {
    auto* s = u.I32(v);
    return vec_width > 0 ? llvm::ConstantVector::getSplat(
                               llvm::ElementCount::getFixed(vec_width), s)
                         : static_cast<Val*>(s);
  };
  auto c64 = [&](uint64_t v) -> Val* {
    auto* s = u.I64(v);
    return vec_width > 0 ? llvm::ConstantVector::getSplat(
                               llvm::ElementCount::getFixed(vec_width), s)
                         : static_cast<Val*>(s);
  };
  Val* x = u.b.CreateAdd(u.b.CreateTrunc(safe_i64, t32),
                         c32(kShift7 + epoch_offset));
  Val* q = u.b.CreateTrunc(
      u.b.CreateLShr(u.b.CreateMul(u.b.CreateZExt(x, t64), c64(613566757ULL)),
                     c64(32U)),
      t32);
  return u.b.CreateZExt(u.b.CreateSub(x, u.b.CreateMul(q, c32(7U))), t64);
}

Val* EmitDiv7Small(IrUnit& u, Val* v_i64, unsigned vec_width) {
  auto* t32 = vec_width > 0 ? static_cast<llvm::Type*>(
                                  llvm::FixedVectorType::get(u.i32, vec_width))
                            : static_cast<llvm::Type*>(u.i32);
  auto* t64 = vec_width > 0 ? static_cast<llvm::Type*>(
                                  llvm::FixedVectorType::get(u.i64, vec_width))
                            : static_cast<llvm::Type*>(u.i64);
  auto c32 = [&](uint32_t v) -> Val* {
    auto* s = u.I32(v);
    return vec_width > 0 ? llvm::ConstantVector::getSplat(
                               llvm::ElementCount::getFixed(vec_width), s)
                         : static_cast<Val*>(s);
  };
  Val* v32 = u.b.CreateTrunc(v_i64, t32);
  return u.b.CreateZExt(
      u.b.CreateLShr(u.b.CreateMul(v32, c32(9363U)), c32(16U)), t64);
}

Val* EmitTimePartMulhi(IrUnit& u, Val* safe_ns_i64, ScalarFunctionId part,
                       unsigned vec_width) {
  using enum ScalarFunctionId;
  auto* t32 = vec_width > 0 ? static_cast<llvm::Type*>(
                                  llvm::FixedVectorType::get(u.i32, vec_width))
                            : static_cast<llvm::Type*>(u.i32);
  auto* t64 = vec_width > 0 ? static_cast<llvm::Type*>(
                                  llvm::FixedVectorType::get(u.i64, vec_width))
                            : static_cast<llvm::Type*>(u.i64);
  auto c32 = [&](uint32_t v) -> Val* {
    auto* s = u.I32(v);
    return vec_width > 0 ? llvm::ConstantVector::getSplat(
                               llvm::ElementCount::getFixed(vec_width), s)
                         : static_cast<Val*>(s);
  };
  auto c64 = [&](uint64_t v) -> Val* {
    auto* s = u.I64(v);
    return vec_width > 0 ? llvm::ConstantVector::getSplat(
                               llvm::ElementCount::getFixed(vec_width), s)
                         : static_cast<Val*>(s);
  };
  // Exact 1-step mulhi division by 10^9 = 2^9 * 1,953,125 over [0, 86400e9-1].
  Val* x = u.b.CreateLShr(safe_ns_i64, c64(9U));
  Val* q0 = u.b.CreateLShr(
      u.b.CreateMul(u.b.CreateLShr(x, c64(16U)), c64(144115188ULL)), c64(32U));
  Val* rem = u.b.CreateSub(x, u.b.CreateMul(q0, c64(1953125ULL)));
  Val* corr = u.b.CreateZExt(u.b.CreateICmpUGE(rem, c64(1953125ULL)), t64);
  Val* sec64 = u.b.CreateAdd(q0, corr);
  Val* sec = u.b.CreateTrunc(sec64, t32);
  if (part == kExtractHour || part == kExtractMinute ||
      part == kExtractSecond) {
    Val* hr = u.b.CreateTrunc(
        u.b.CreateLShr(u.b.CreateMul(u.b.CreateZExt(sec, t64), c64(1193047ULL)),
                       c64(32U)),
        t32);
    if (part == kExtractHour) return u.b.CreateZExt(hr, t64);
    Val* rem_s = u.b.CreateSub(sec, u.b.CreateMul(hr, c32(3600U)));
    Val* mn = u.b.CreateTrunc(
        u.b.CreateLShr(
            u.b.CreateMul(u.b.CreateZExt(rem_s, t64), c64(71582789ULL)),
            c64(32U)),
        t32);
    if (part == kExtractMinute) return u.b.CreateZExt(mn, t64);
    return u.b.CreateZExt(u.b.CreateSub(rem_s, u.b.CreateMul(mn, c32(60U))),
                          t64);
  }
  Val* sub_ns = u.b.CreateTrunc(
      u.b.CreateSub(safe_ns_i64, u.b.CreateMul(sec64, c64(1000000000ULL))),
      t32);
  if (part == kExtractNanosecond) return u.b.CreateZExt(sub_ns, t64);
  if (part == kExtractMillisecond) {
    return u.b.CreateLShr(
        u.b.CreateMul(u.b.CreateZExt(u.b.CreateLShr(sub_ns, c32(6U)), t64),
                      c64(17592187ULL)),
        c64(38U));
  }
  return u.b.CreateLShr(
      u.b.CreateMul(u.b.CreateZExt(u.b.CreateLShr(sub_ns, c32(3U)), t64),
                    c64(137438954ULL)),
      c64(34U));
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
  if (LambScalar::IsTimeClockPart(part)) return {u.I64(0), c.is_null, false};

  if (part == kExtractDayofweek || part == kExtractWeekday) {
    Val* wd = EmitWeekdayMulhi(u, safe, part == kExtractDayofweek ? 4U : 3U,
                               /*vec_width=*/0);
    return {u.Add(wd, u.I64(1)), c.is_null, false};
  }

  const bool iso = part == kExtractIsoyear || part == kExtractIsoweek;
  Val* days =
      iso ? u.Sub(u.Add(safe, u.I64(3)), EmitWeekdayMulhi(u, safe, 3U, 0))
          : safe;
  const CivilPartsIr cp = EmitNeriSchneiderCivil(u, days, /*vec_width=*/0);
  if (part == kExtractMonth) return {cp.m, c.is_null, false};
  if (part == kExtractDay) return {cp.d, c.is_null, false};
  if (part == kExtractQuarter) return {cp.q, c.is_null, false};
  if (part == kExtractYear || part == kExtractIsoyear)
    return {cp.y, c.is_null, false};
  if (part == kExtractDayofyear)
    return {u.Add(cp.ord, u.I64(1)), c.is_null, false};
  if (part == kExtractIsoweek) {
    return {u.Add(EmitDiv7Small(u, cp.ord, /*vec_width=*/0), u.I64(1)),
            c.is_null, false};
  }
  Val* wd4 = EmitWeekdayMulhi(u, safe, 4U, /*vec_width=*/0);
  return {EmitDiv7Small(u, u.Sub(u.Add(cp.ord, u.I64(7)), wd4), 0), c.is_null,
          false};
}
}  // namespace
#endif  // TINYLAMB_HAS_LLVM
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

#ifdef TINYLAMB_HAS_LLVM
namespace {
using CompiledModPtr = shared_ptr<const jit_detail::CompiledModuleHandle>;
using HotStageCache = jit_detail::SingleflightJitCache<string, CompiledModPtr>;
// NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
HotStageCache& hot_stage_cache =
    *new HotStageCache(256, size_t{8} << 20, /*metadata_bytes=*/0,
                       /*has_shared_ref=*/nullptr, /*is_shared_child=*/true);
using GroupAggCache = jit_detail::SingleflightJitCache<string, KernelImplPtr>;
// NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
GroupAggCache& group_agg_cache = *new GroupAggCache(
    128, size_t{8} << 20, /*metadata_bytes=*/0,
    [](const KernelImplPtr& impl) noexcept {
      return impl && impl
                             ->group_agg_fns[static_cast<size_t>(
                                 JitInt64Kernels::Impl::GroupAggVariant::kExec)]
                             .load(std::memory_order_acquire) != nullptr;
    });
using SortStageCache = jit_detail::SingleflightJitCache<string, KernelImplPtr>;
// NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
SortStageCache& sort_stage_cache = *new SortStageCache(
    128, size_t{8} << 20, /*metadata_bytes=*/0,
    [](const KernelImplPtr& impl) noexcept {
      using SV = JitInt64Kernels::Impl::SortStageVariant;
      return impl && (impl->sort_fns[static_cast<size_t>(SV::kNormCols)].load(
                          std::memory_order_acquire) != nullptr ||
                      impl->sort_fns[static_cast<size_t>(SV::kFenceCols)].load(
                          std::memory_order_acquire) != nullptr);
    });
using SortColCache = jit_detail::SingleflightJitCache<string, CompiledModPtr>;
// NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
SortColCache& sort_col_cache =
    *new SortColCache(128, size_t{8} << 20, /*metadata_bytes=*/0,
                      /*has_shared_ref=*/nullptr, /*is_shared_child=*/true);
// NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
SortColCache& group_agg_exec_cache =
    *new SortColCache(128, size_t{8} << 20, /*metadata_bytes=*/0,
                      /*has_shared_ref=*/nullptr, /*is_shared_child=*/true);

extern "C" TINYLAMB_JIT_HELPER_CC uint64_t
TinylambExactAddBits(ExactF64Sum* dst, uint64_t bits, uint64_t valid) noexcept {
  return ExactF64Sum::TryAddBits(dst, bits, valid);
}

// Update the mutable integer digits of an exact sum after the commit
// barrier. Window changes, carries and exceptional inputs stay in the
// accumulator runtime. No SQL operand or group cardinality is inspected.
void EmitExactAdd(IrUnit& u, LFn* fn, Val* state, Val* bits, Val* valid) {
  using L = ExactF64Sum::Layout;
  auto* start = u.BB(fn, "exact.valid");
  auto* update = u.BB(fn, "exact.add");
  auto* zero_chk = u.BB(fn, "exact.zchk");
  auto* zero_bb = u.BB(fn, "exact.zero");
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
  CBr(u, u.And(inside, regular), update, zero_chk, u.LikelyWeights());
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
  SetIP(u, zero_chk);
  // Handle ±0.0 inline (matches ExactF64Sum::TryAddBits) without calling
  // TinylambExactAddBits; normal in-window values still take only 1 branch.
  CBr(u, u.Eq(u.Shl(bits, u.I64(1)), u.I64(0)), zero_bb, runtime);
  SetIP(u, zero_bb);
  auto* zflag =
      u.Sel(u.Slt(bits, u.I64(0)), I8(u, ExactF64Sum::kFlagSeen),
            I8(u, ExactF64Sum::kFlagSeen | ExactF64Sum::kFlagNonNegativeZero));
  auto* zflags = at(L::flags);
  u.Store(u.Or(u.Load(u.i8, zflags), zflag), zflags);
  Br(u, next);
  SetIP(u, runtime);
  // EmitExactAdd reads/writes dst->wide_->digits in IR, so Other stays ModRef
  // (and Wide touches ProcessMemoryBudget atomics / may free on bad_alloc);
  // ErrnoMem and TargetMem are never touched.
  const auto ga_exact_mem = jit_detail::HelperMemoryEffects(
      llvm::ModRefInfo::ModRef, llvm::ModRefInfo::ModRef,
      llvm::ModRefInfo::ModRef);
  auto* callee =
      u.DeclareHelper("TinylambExactAddBits", u.i64, {u.ptr, u.i64, u.i64},
                      ga_exact_mem, {}, {0}, false, true);
  auto* ok = u.b.CreateCall(callee, {state, bits, u.I64(1)});
  CBr(u, u.Eq(ok, u.I64(0)), fail, next, u.UnlikelyWeights());
  SetIP(u, fail);
  Ret(u, u.I64(UINT64_MAX));
  SetIP(u, next);
}

bool CodegenBuilder::EmitGroupedAggStage(span<const JitGroupAggSpec> specs,
                                         string_view fn_name,
                                         unsigned simd_width, GroupAggMode mode,
                                         LFn* precreated_outer) {
  const AggStateLayout layout = AggStateLayout::Build(specs);
  if (layout.record_bytes == 0 || layout.fields.size() != specs.size()) {
    return false;
  }
  const bool is_entry = mode == GroupAggMode::kEntry;
  const bool is_single_mode = mode == GroupAggMode::kSingle;
  const bool weighted_only = mode == GroupAggMode::kWeighted;
  const bool is_dense_mode = mode == GroupAggMode::kDenseKey;
  // gids, count, desc, state_buf (4 register args, 0 stack args).
  // state_buf is disjoint read-modify-write storage; input arrays may alias
  // each other (e.g. SUM(x) and MIN(x)), so inputs get readonly only.
  LFn* outer = precreated_outer;
  if (outer == nullptr) {
    outer = u.CreateFn(u.i64, {u.ptr, u.i64, u.ptr, u.ptr}, fn_name,
                       LFn::ExternalLinkage, {3}, {0, 2}, {}, {0, 2, 3});
    outer->addFnAttr(llvm::Attribute::NoUnwind);
    outer->addFnAttr(llvm::Attribute::WillReturn);
    outer->addParamAttr(1, llvm::Attribute::NoUndef);
    jit_detail::SetParamNonNullAlignDeref(
        outer, 2, alignof(void*),
        (is_dense_mode ? 14U : 6U) * sizeof(uint64_t));
    // Callers may pass a std::array<uint8_t, N> in tests, so keep align = 1.
    jit_detail::SetParamNonNullAlignDeref(outer, 3, /*align_bytes=*/1,
                                          layout.record_bytes);
  }
  auto* it = outer->arg_begin();
  Val *gids = it++, *count = it++, *desc = it++, *state_buf = it++;
  u.Entry(outer);
  // L18: each grouped-agg variant compiles into its own standalone
  // single-function LLVM module on first use; `RunGroupedAggStage` dispatches
  // directly in C++ (and resumes `_single` tails via `_gen`).
  Val* weights = nullptr;
  Val* mapping = nullptr;
  if (weighted_only) weights = u.LoadAt(u.ptr, desc, u.I64(3));
  if (!is_entry && !is_single_mode) mapping = u.LoadAt(u.ptr, desc, u.I64(2));
  // Hoist per-aggregate column descriptors once outside the row loop when they
  // fit in physical GPRs; defer to on-demand loads via `desc` inside the loop
  // (with middle-end LICM disabled) for wider aggregate lists so
  // RegAllocGreedy does not spill descriptor pointers into `(%rsp)`.
  size_t total_col_ptrs = 0;
  for (const auto& spec : specs) {
    if (spec.nullable && spec.kind != Agg::kCountStar) ++total_col_ptrs;
    if (spec.kind != Agg::kCountStar && spec.kind != Agg::kCountExpr) {
      ++total_col_ptrs;
    }
  }
  // Key on live column-pointer count rather than `specs.size()` so `COUNT(*)`
  // (0 column pointers, e.g. `COUNT(*) + SUM(i64) + AVG(f64)`) keeps its 2
  // column pointers hoisted with LICM enabled. `kDenseKey` also holds
  // `dense_keys`, so its threshold is 3.
  const bool defer_col_loads =
      !is_single_mode &&
      (is_dense_mode ? total_col_ptrs >= 3U : total_col_ptrs >= 4U);
  Val* values = nullptr;
  Val* nulls = nullptr;
  Val* dense_keys = nullptr;
  vector<Val*> col_vals(specs.size(), nullptr);
  vector<Val*> col_nulls(specs.size(), nullptr);
  vector<Val*> lazy_in_ptrs;
  vector<Val*> miss_ptrs;
  if (is_dense_mode && !defer_col_loads) {
    dense_keys = u.LoadAt(u.ptr, desc, u.I64(6));
  }
  if (!defer_col_loads) {
    for (size_t a = 0; a < specs.size(); ++a) {
      const auto& spec = specs[a];
      if (spec.nullable && spec.kind != Agg::kCountStar) {
        if (!nulls) nulls = u.LoadAt(u.ptr, desc, u.I64(1));
        col_nulls[a] = u.LoadAt(u.ptr, nulls, u.I64(a));
      }
      if (spec.kind != Agg::kCountStar && spec.kind != Agg::kCountExpr) {
        if (!values) values = u.LoadAt(u.ptr, desc, u.I64(0));
        col_vals[a] = u.LoadAt(u.ptr, values, u.I64(a));
      }
    }
  }
  bool has_sum_double = false;
  size_t non_cs_count = 0;
  for (const auto& sp : specs) {
    has_sum_double |= sp.kind == Agg::kSumDouble;
    if (sp.kind != Agg::kCountStar) ++non_cs_count;
  }
  LFn* fn = outer;
  if (!has_sum_double) {
    // Reads column arrays via `values`/`nulls` (Other=Ref; `kDenseKey` also
    // writes `miss_rows`/`miss_count` via `desc`, so Other=ModRef), updates
    // `state_buf` (ArgMem=ModRef), and non-dense modes may issue llvm.prefetch
    // (InaccessibleMem=ModRef).
    jit_detail::SetFunctionMemoryEffects(
        fn,
        jit_detail::HelperMemoryEffects(
            llvm::ModRefInfo::ModRef,
            is_dense_mode ? llvm::ModRefInfo::ModRef : llvm::ModRefInfo::Ref,
            is_dense_mode ? llvm::ModRefInfo::NoModRef
                          : llvm::ModRefInfo::ModRef));
    fn->addFnAttr(llvm::Attribute::NoSync);
    fn->addFnAttr(llvm::Attribute::NoFree);
  }
  // In `kDenseKey`, leave `offset` (plus `dense_key_nulls`/`dense_base`/
  // `dense_span`/`dense_null_gid`/`miss_*`) in L1-hot `desc` to fold into
  // memory operands and keep scratch GPRs free without spilling to `(%rsp)`.
  Val* offset = (defer_col_loads || is_dense_mode)
                    ? nullptr
                    : u.LoadAt(u.i64, desc, u.I64(4));
  Val* flags_arg = (defer_col_loads || is_dense_mode)
                       ? nullptr
                       : u.LoadAt(u.i64, desc, u.I64(5));
  Val* packed =
      weighted_only
          ? u.And(flags_arg ? flags_arg : u.LoadAt(u.i64, desc, u.I64(5)),
                  u.I64(1))
          : static_cast<Val*>(u.I64(0));
  Val* enable_pf = (defer_col_loads || is_dense_mode)
                       ? nullptr
                       : u.Ne(u.And(flags_arg, u.I64(2)), u.I64(0));
  Val* is_single = (is_entry || is_dense_mode)
                       ? static_cast<Val*>(BFalse(u))
                       : (is_single_mode ? static_cast<Val*>(BTrue(u))
                                         : u.b.CreateIsNull(gids));
  Val* dense = (is_entry || is_single_mode) ? static_cast<Val*>(BTrue(u))
                                            : u.b.CreateIsNull(mapping);
  auto* f64 = u.b.getDoubleTy();
  auto* wide = u.b.getInt128Ty();
  auto* null_ptr = llvm::ConstantPointerNull::get(u.b.getPtrTy());
  auto rec_ptr = [&](Val* gid) -> Val* {
    return Gep(u, u.i8, state_buf, u.Mul(gid, u.I64(layout.record_bytes)));
  };
  auto byte_at = [&](Val* rec, uint32_t off) -> Val* {
    return Gep(u, u.i8, rec, u.I64(off));
  };
  auto bit_word_ptr = [&](Val* rec, uint32_t base_off, uint16_t bit) -> Val* {
    return byte_at(rec, base_off + (static_cast<uint32_t>(bit >> 6) * 8U));
  };
  auto test_bit = [&](Val* rec, uint32_t base_off, uint16_t bit) -> Val* {
    return u.Ne(u.And(u.Load(u.i64, bit_word_ptr(rec, base_off, bit)),
                      u.I64(uint64_t{1} << (bit & 63U))),
                u.I64(0));
  };
  auto set_bit_if = [&](Val* rec, uint32_t base_off, uint16_t bit, Val* cond) {
    Val* p = bit_word_ptr(rec, base_off, bit);
    Val* w = u.Load(u.i64, p);
    u.Store(u.Or(w, u.Sel(cond, u.I64(uint64_t{1} << (bit & 63U)), u.I64(0))),
            p);
  };
  auto apply_group_agg_alias = [&] {
    llvm::MDBuilder mdb(*u.ctx);
    auto* domain = mdb.createAliasScopeDomain(
        is_dense_mode ? "tinylamb.group_agg_dense" : "tinylamb.group_agg");
    auto* in_s = mdb.createAliasScope("in", domain);
    auto* state_s = mdb.createAliasScope("state", domain);
    auto* miss_s =
        is_dense_mode ? mdb.createAliasScope("miss", domain) : nullptr;
    auto* in_md = llvm::MDNode::get(*u.ctx, {in_s});
    auto* state_md = llvm::MDNode::get(*u.ctx, {state_s});
    auto* in_no =
        is_dense_mode ? llvm::MDNode::get(*u.ctx, {state_s, miss_s}) : state_md;
    auto* state_no =
        is_dense_mode ? llvm::MDNode::get(*u.ctx, {in_s, miss_s}) : in_md;
    std::unordered_map<const Val*, AliasTag> alias_bases;
    const AliasTag in_tag{in_md, in_no};
    const AliasTag state_tag{state_md, state_no};
    for (const Val* p :
         {gids, desc, values, nulls, mapping, weights, dense_keys}) {
      if (p) alias_bases.emplace(p, in_tag);
    }
    for (size_t a = 0; a < specs.size(); ++a) {
      if (col_vals[a]) alias_bases.emplace(col_vals[a], in_tag);
      if (col_nulls[a]) alias_bases.emplace(col_nulls[a], in_tag);
    }
    for (const Val* p : lazy_in_ptrs) alias_bases.emplace(p, in_tag);
    if (is_dense_mode) {
      const AliasTag miss_tag{llvm::MDNode::get(*u.ctx, {miss_s}),
                              llvm::MDNode::get(*u.ctx, {in_s, state_s})};
      for (const Val* p : miss_ptrs) alias_bases.emplace(p, miss_tag);
    }
    alias_bases.emplace(state_buf, state_tag);
    TagUntaggedMemOps(fn, alias_bases, state_tag);
  };
  if (is_single_mode) {
    BB* single_check = u.BB(fn, "single.check");
    BB* single_entry = u.BB(fn, "single.entry");
    BB* single_fallback = u.BB(fn, "single.fallback");
    Br(u, single_check);

    // L9/L6/K5a single-group (gids == nullptr, unit weight) fast path: skip
    // loading all-zero gids, promote accumulators to SSA PHIs (1 load at entry,
    // 1 store at exit only when err_acc == 0), interleave K = 2 independent
    // accumulators for associative ops (never raw fadd), and accumulate
    // SUM(i64) in i64 per <=1024-row tile with Int128 replay on overflow.
    SetIP(u, single_check);
    Val* rec0 = state_buf;
    vector<Val*> init_cnt(specs.size(), nullptr);
    vector<Val*> init_ne(specs.size(), nullptr);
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
      const auto& f = layout.fields[a];
      if (f.has_count) {
        init_cnt[a] = u.Load(u.i64, byte_at(rec0, f.count_offset));
        can_single =
            u.And(can_single,
                  u.And(u.b.CreateICmpSGE(init_cnt[a], u.I64(0)),
                        u.Ule(count, u.Sub(u.I64(U64(kI64Max)), init_cnt[a]))));
      } else {
        init_cnt[a] = u.I64(0);
      }
      if (f.has_tag) {
        init_tag[a] = u.Load(u.i8, byte_at(rec0, f.tag_offset));
        init_ne[a] = u.Ne(u.And(init_tag[a], I8(u, 7)), I8(u, 0));
      } else if (f.needs_non_empty_bit) {
        init_ne[a] = test_bit(rec0, layout.non_empty_offset, f.non_empty_bit);
      } else {
        init_ne[a] = u.Ne(init_cnt[a], u.I64(0));
      }
      if (spec.kind == Agg::kCountStar) continue;
      any_physical |= !spec.logical;
      if (spec.kind == Agg::kCountExpr) continue;
      if (spec.kind != Agg::kSumDouble)
        init_lo[a] = u.Load(u.i64, byte_at(rec0, f.value_offset));
      if (spec.kind == Agg::kSumInt64)
        init_hi[a] = u.Load(u.i64, byte_at(rec0, f.high_offset));
      if (spec.kind == Agg::kSumDouble) {
        if (!spec.lazy_exact_f64) {
          any_exact_ptr = BTrue(u);
        } else {
          init_is_exact[a] =
              f.has_tag ? u.Eq(u.And(init_tag[a], I8(u, 7)), I8(u, 5))
                        : test_bit(rec0, layout.exact_offset, f.exact_bit);
          any_exact_ptr = u.Or(any_exact_ptr, init_is_exact[a]);
          any_inline_lazy = u.Or(any_inline_lazy, u.Not(init_is_exact[a]));
        }
      }
      if (spec.kind == Agg::kMinDouble || spec.kind == Agg::kMaxDouble) {
        has_double_minmax = true;
        Val* prior_nan =
            f.has_nan_bit
                ? test_bit(rec0, layout.nan_offset, f.nan_bit)
                : (f.has_tag ? u.Eq(u.And(init_tag[a], I8(u, 7)), I8(u, 4))
                             : static_cast<Val*>(BFalse(u)));
        can_single = u.And(can_single, u.Not(prior_nan));
      }
    }
    Val* any_can_reject =
        has_double_minmax ? static_cast<Val*>(BTrue(u)) : any_inline_lazy;
    // Never mutate an in-place ExactF64Sum* alongside a fallible aggregate in
    // the same uncheckpointed tile.
    can_single = u.And(can_single, u.Not(u.And(any_exact_ptr, any_can_reject)));
    CBr(u, can_single, single_entry, single_fallback, u.LikelyWeights());

    SetIP(u, single_entry);
    // K5b fast path for single-group ExactF64Sum* (gids == nullptr, unit
    // weight, dense): accumulate in 3 <W x i64> limb registers per <= 1024-row
    // tile and flush once via ExactF64Sum::TryAddWindow3 (zero
    // TinylambExactAddBits in the hot loop; replays uncommitted tile via
    // TinylambExactAddBits on oow).
    if (simd_width >= 2U && specs.size() == 1 &&
        specs[0].kind == Agg::kSumDouble) {
      const auto& f0 = layout.fields[0];
      BB* k5b_go = u.BB(fn, "ga.k5b.go");
      Val* k5b_cond =
          specs[0].lazy_exact_f64 ? u.And(dense, init_is_exact[0]) : dense;
      CBr(u, k5b_cond, k5b_go, single_fallback);
      SetIP(u, k5b_go);
      Val* dst = u.Load(u.ptr, byte_at(rec0, f0.value_offset));
      Val* w0 = u.I64(31);
      const unsigned W = simd_width;
      Ty* v64 = llvm::FixedVectorType::get(u.i64, W);
      Ty* mask_int_ty = u.b.getIntNTy(W);
      Ty* v1 = llvm::FixedVectorType::get(u.i1, W);
      auto z_k5b = MakeZeroK5bState(u, W);
      const auto ga_exact_mem = jit_detail::HelperMemoryEffects(
          llvm::ModRefInfo::ModRef, llvm::ModRefInfo::ModRef,
          llvm::ModRefInfo::ModRef);
      BB* k5b_oom = u.BB(fn, "ga.k5b.oom");
      Val* full_vec_count = u.And(count, u.I64(~uint64_t{W - 1U}));
      auto tot_res = u.ForLoop(
          fn, u.I64(0), full_vec_count, u.I64(ExactF64Sum::kWindowMaxRows),
          {init_cnt[0]}, nullptr, "ga.k5b.tile",
          [&](Val* tile_start, const auto& ts) -> vector<Val*> {
            Val* rem_t = u.Sub(full_vec_count, tile_start);
            Val* tile_len =
                u.Sel(u.Ult(rem_t, u.I64(ExactF64Sum::kWindowMaxRows)), rem_t,
                      u.I64(ExactF64Sum::kWindowMaxRows));
            Val* tile_end =
                u.b.CreateAdd(tile_start, tile_len, "", true, false);
            auto pv = u.ForLoop(
                fn, tile_start, tile_end, u.I64(W),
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
                          return u.b.CreateCall(
                              u.Intrinsic(Intr::fshr, {u.i64}),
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
            BB* oow_exit = u.BB(fn, "ga.k5b.oow.ret");
            EmitK5bWindow3Commit(
                u, fn, dst, w0, red, k5b_oom, ga_exact_mem,
                [&] {
                  if (f0.has_count) {
                    u.Store(ts[0], byte_at(rec0, f0.count_offset));
                  } else if (f0.needs_non_empty_bit) {
                    set_bit_if(rec0, layout.non_empty_offset, f0.non_empty_bit,
                               u.Ne(ts[0], u.I64(0)));
                  }
                },
                oow_exit);
            BB* after_commit = u.b.GetInsertBlock();
            SetIP(u, oow_exit);
            Ret(u, tile_start);
            SetIP(u, after_commit);
            return {u.b.CreateAdd(ts[0], pv[0], "", false, true)};
          },
          /*nuw_step=*/false);
      if (layout.fields[0].has_count) {
        u.Store(tot_res[0], byte_at(rec0, layout.fields[0].count_offset));
      } else if (layout.fields[0].needs_non_empty_bit) {
        set_bit_if(rec0, layout.non_empty_offset,
                   layout.fields[0].non_empty_bit, u.Ne(tot_res[0], u.I64(0)));
      }
      BB* k5b_tail_bb = u.BB(fn, "ga.k5b.tail");
      BB* k5b_ret_bb = u.BB(fn, "ga.k5b.ret");
      CBr(u, u.Ult(full_vec_count, count), k5b_tail_bb, k5b_ret_bb,
          u.UnlikelyWeights());
      SetIP(u, k5b_tail_bb);
      Ret(u, full_vec_count);
      SetIP(u, k5b_ret_bb);
      Ret(u, count);
      SetIP(u, k5b_oom);
      Ret(u, u.I64(UINT64_MAX));
      // Return 0 so `RunGroupedAggStage` lazily dispatches non-dense or
      // still-inline lazy-exact-f64 callers to standalone `_gen`.
      SetIP(u, single_fallback);
      Ret(u, u.I64(0));
      apply_group_agg_alias();
      jit_detail::DisableFnLoopVectorization(*fn);
      return true;
    }
    vector<Val*> exact_ptr(specs.size(), nullptr);
    struct RunIdx {
      int cnt{-1}, val{-1}, tot{-1}, emp{-1};
    };
    vector<RunIdx> ridx(specs.size());
    vector<Val*> run_inits;
    for (size_t a = 0; a < specs.size(); ++a) {
      const auto& spec = specs[a];
      const auto& f = layout.fields[a];
      ridx[a].cnt = static_cast<int>(run_inits.size());
      run_inits.push_back(init_cnt[a]);
      if (spec.kind == Agg::kSumInt64) {
        Val* prior = u.Or(u.b.CreateShl(u.b.CreateZExt(init_hi[a], wide), 64),
                          u.b.CreateZExt(init_lo[a], wide));
        ridx[a].tot = static_cast<int>(run_inits.size());
        run_inits.push_back(
            u.Sel(init_ne[a], prior, llvm::ConstantInt::get(wide, 0)));
      } else if (spec.kind == Agg::kMinInt64 || spec.kind == Agg::kMaxInt64 ||
                 spec.kind == Agg::kMinDouble || spec.kind == Agg::kMaxDouble) {
        ridx[a].val = static_cast<int>(run_inits.size());
        run_inits.push_back(init_lo[a]);
      } else if (spec.kind == Agg::kSumDouble) {
        if (!spec.lazy_exact_f64) {
          exact_ptr[a] = u.Load(u.ptr, byte_at(rec0, f.value_offset));
        } else {
          exact_ptr[a] = u.IfElse(
              init_is_exact[a], "exact.ptr",
              [&]() -> Val* {
                return u.Load(u.ptr, byte_at(rec0, f.value_offset));
              },
              [&]() -> Val* { return null_ptr; });
          init_lo[a] = u.IfElse(
              init_is_exact[a], "inline.lo", [&]() -> Val* { return u.I64(0); },
              [&]() -> Val* {
                return u.Load(u.i64, byte_at(rec0, f.value_offset));
              });
          ridx[a].val = static_cast<int>(run_inits.size());
          run_inits.push_back(init_lo[a]);
          ridx[a].emp = static_cast<int>(run_inits.size());
          run_inits.push_back(u.Not(init_ne[a]));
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
    // K = 2 interleaving only helps a single non-COUNT(*) integer aggregate;
    // >= 2 aggregates already supply independent ILP without doubling PHIs, and
    // SUM(double) cannot split ExactF64Sum across two independent accumulators.
    const bool interleave = !has_sum_double && non_cs_count <= 1;
    Val* pair_end =
        interleave ? u.Add(tile_start, u.And(tile_len, u.I64(~uint64_t{1})))
                   : tile_start;
    struct TileIdx {
      int c0{-1}, c1{-1}, s0{-1}, s1{-1}, ovf{-1}, h0{-1}, h1{-1}, v0{-1},
          v1{-1}, emp{-1};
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
        if (interleave) tidx[a].c1 = add_ti(u.I64(0));
      } else if (spec.kind == Agg::kSumInt64) {
        tidx[a].c0 = add_ti(u.I64(0));
        if (interleave) tidx[a].c1 = add_ti(u.I64(0));
        tidx[a].s0 = add_ti(u.I64(0));
        if (interleave) tidx[a].s1 = add_ti(u.I64(0));
        tidx[a].ovf = add_ti(BFalse(u));
      } else if (spec.kind == Agg::kMinInt64 || spec.kind == Agg::kMaxInt64) {
        tidx[a].c0 = add_ti(u.I64(0));
        if (interleave) tidx[a].c1 = add_ti(u.I64(0));
        tidx[a].h0 =
            add_ti(u.Or(init_ne[a], u.Ne(run_phis[ridx[a].cnt], u.I64(0))));
        tidx[a].v0 = add_ti(run_phis[ridx[a].val]);
        if (interleave) {
          tidx[a].h1 = add_ti(BFalse(u));
          tidx[a].v1 = add_ti(u.I64(0));
        }
      } else if (spec.kind == Agg::kMinDouble || spec.kind == Agg::kMaxDouble) {
        // Strictly K = 1 in row order: strict olt/ogt keeps the first-seen zero
        // sign bit on {-0.0, +0.0} ties, which is not commutative.
        tidx[a].c0 = add_ti(u.I64(0));
        tidx[a].h0 =
            add_ti(u.Or(init_ne[a], u.Ne(run_phis[ridx[a].cnt], u.I64(0))));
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
          Val* take = u.b.CreateLogicalAnd(
              valid, u.b.CreateLogicalOr(u.Not(st[hi]), better));
          st[vi] = u.Sel(take, raw, st[vi]);
          st[hi] = u.Or(st[hi], valid);
        } else if (spec.kind == Agg::kMinDouble ||
                   spec.kind == Agg::kMaxDouble) {
          // Strictly K = 1 in row order to preserve bit-exact -0.0/+0.0 ties.
          st[ti.c0] = u.b.CreateAdd(st[ti.c0], vz, "", /*HasNUW=*/true,
                                    /*HasNSW=*/false);
          Val* vf = u.b.CreateBitCast(raw, f64);
          Val* pf = u.b.CreateBitCast(st[ti.v0], f64);
          st[err_idx] =
              u.Or(st[err_idx],
                   u.b.CreateLogicalAnd(valid, u.b.CreateFCmpUNO(vf, vf)));
          Val* better = spec.kind == Agg::kMinDouble
                            ? u.b.CreateFCmpOLT(vf, pf)
                            : u.b.CreateFCmpOGT(vf, pf);
          Val* take = u.b.CreateLogicalAnd(
              valid, u.b.CreateLogicalOr(u.Not(st[ti.h0]), better));
          st[ti.v0] = u.Sel(take, raw, st[ti.v0]);
          st[ti.h0] = u.Or(st[ti.h0], valid);
        } else if (spec.kind == Agg::kSumDouble && !spec.lazy_exact_f64) {
          const int ci = lane1 ? ti.c1 : ti.c0;
          st[ci] =
              u.b.CreateAdd(st[ci], vz, "", /*HasNUW=*/true, /*HasNSW=*/false);
          EmitExactAdd(u, fn, exact_ptr[a], raw, valid);
        } else if (spec.kind == Agg::kSumDouble && spec.lazy_exact_f64) {
          // Strictly K = 1 in row order (never reassociate raw fadd).
          st[ti.c0] = u.b.CreateAdd(st[ti.c0], vz, "", /*HasNUW=*/true,
                                    /*HasNSW=*/false);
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
          Val* inline_ok = u.b.CreateLogicalAnd(
              EmitIsFiniteBits(u, cand_bits),
              u.b.CreateLogicalOr(
                  st[ti.emp],
                  u.b.CreateFCmpOEQ(err_f, llvm::ConstantFP::get(f64, 0.0))));
          Val* in_err =
              u.Or(st[err_idx], u.b.CreateLogicalAnd(valid, u.Not(inline_ok)));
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
            step_lane(u.b.CreateAdd(j, u.I64(1), "", /*HasNUW=*/true,
                                    /*HasNSW=*/false),
                      true, st);
            return st;
          },
          /*nuw_step=*/true);
    }
    if (interleave) {
      // `pair_end = tile_start + (tile_len & ~1)`, so at most one odd tail row
      // remains; emit a single branch instead of a 0..1-trip loop that Tier B
      // would runtime-unroll.
      BB* k1_h = u.BB(fn, "single.k1.h");
      BB* k1_b = u.BB(fn, "single.k1.b");
      BB* k1_d = u.BB(fn, "single.k1.d");
      Br(u, k1_h);
      SetIP(u, k1_h);
      CBr(u, u.Ult(pair_end, tile_end), k1_b, k1_d);
      SetIP(u, k1_b);
      vector<Val*> tail_st(cur.begin(), cur.end());
      step_lane(pair_end, false, tail_st);
      BB* k1_b_end = u.b.GetInsertBlock();
      Br(u, k1_d);
      SetIP(u, k1_d);
      for (size_t i = 0; i < cur.size(); ++i) {
        cur[i] = u.Phi2(cur[i]->getType(), cur[i], k1_h, tail_st[i], k1_b_end);
      }
    } else {
      cur = u.ForLoop(
          fn, pair_end, tile_end, u.I64(1), cur, nullptr, "single.k1",
          [&](Val* j, const auto& phis) {
            vector<Val*> st(phis.begin(), phis.end());
            step_lane(j, false, st);
            return st;
          },
          /*nuw_step=*/true);
    }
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
      next_run[ri.cnt] =
          layout.fields[a].has_count
              ? u.b.CreateAdd(run_phis[ri.cnt], dc, "", /*HasNUW=*/false,
                              /*HasNSW=*/true)
              : u.Or(run_phis[ri.cnt], u.Z64(u.Ne(dc, u.I64(0))));
      if (spec.kind == Agg::kSumInt64) {
        Val* tile_sum = u.b.CreateSExt(cur[ti.s0], wide);
        if (ti.s1 >= 0) {
          tile_sum = u.b.CreateAdd(tile_sum, u.b.CreateSExt(cur[ti.s1], wide));
        }
        Val* fast_tot = u.b.CreateAdd(run_phis[ri.tot], tile_sum);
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
        if (ti.h1 >= 0) {
          Val* better = spec.kind == Agg::kMinInt64
                            ? u.Slt(cur[ti.v1], cur[ti.v0])
                            : u.Sgt(cur[ti.v1], cur[ti.v0]);
          Val* take1 = u.b.CreateLogicalAnd(
              cur[ti.h1], u.b.CreateLogicalOr(u.Not(cur[ti.h0]), better));
          next_run[ri.val] = u.Sel(take1, cur[ti.v1], cur[ti.v0]);
        } else {
          next_run[ri.val] = cur[ti.v0];
        }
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
    CBr(u, u.Eq(tile_start, u.I64(0)), single_fallback, single_partial);
    SetIP(u, single_partial);
    Br(u, single_commit);
    SetIP(u, single_done);
    Br(u, single_commit);

    SetIP(u, single_commit);
    Val* resume_gen =
        u.Phi2(u.i1, BFalse(u), single_done, BTrue(u), single_partial);
    for (size_t a = 0; a < specs.size(); ++a) {
      const auto& spec = specs[a];
      const auto& f = layout.fields[a];
      const auto& ri = ridx[a];
      Val* final_cnt = run_phis[ri.cnt];
      if (f.has_count) {
        u.Store(final_cnt, byte_at(rec0, f.count_offset));
      }
      if (spec.kind == Agg::kCountStar || spec.kind == Agg::kCountExpr)
        continue;
      Val* any_new = f.has_count ? u.Ne(final_cnt, init_cnt[a])
                                 : u.Ne(final_cnt, u.I64(0));
      if (spec.kind == Agg::kSumInt64) {
        Val* tot = run_phis[ri.tot];
        u.Store(u.Sel(any_new, u.b.CreateTrunc(tot, u.i64), init_lo[a]),
                byte_at(rec0, f.value_offset));
        u.Store(u.Sel(any_new, u.b.CreateTrunc(u.b.CreateLShr(tot, 64), u.i64),
                      init_hi[a]),
                byte_at(rec0, f.high_offset));
      } else if (spec.kind == Agg::kMinInt64 || spec.kind == Agg::kMaxInt64 ||
                 spec.kind == Agg::kMinDouble || spec.kind == Agg::kMaxDouble) {
        u.Store(u.Sel(any_new, run_phis[ri.val], init_lo[a]),
                byte_at(rec0, f.value_offset));
      } else if (spec.kind == Agg::kSumDouble) {
        if (spec.lazy_exact_f64) {
          auto* wi_bb = u.BB(fn, "slazy.store");
          auto* wd_bb = u.BB(fn, "slazy.store.d");
          CBr(u, u.And(any_new, u.Not(init_is_exact[a])), wi_bb, wd_bb);
          SetIP(u, wi_bb);
          u.Store(run_phis[ri.val], byte_at(rec0, f.value_offset));
          if (f.has_tag) {
            u.Store(I8(u, 3), byte_at(rec0, f.tag_offset));
          } else if (f.needs_non_empty_bit) {
            set_bit_if(rec0, layout.non_empty_offset, f.non_empty_bit,
                       BTrue(u));
          }
          Br(u, wd_bb);
          SetIP(u, wd_bb);
        } else if (f.needs_non_empty_bit) {
          set_bit_if(rec0, layout.non_empty_offset, f.non_empty_bit, any_new);
        }
        continue;
      }
      if (f.has_tag && spec.meta_kind_byte != 0) {
        u.Store(u.Sel(u.And(any_new, u.Not(init_ne[a])),
                      I8(u, spec.meta_kind_byte), init_tag[a]),
                byte_at(rec0, f.tag_offset));
      } else if (f.needs_non_empty_bit) {
        set_bit_if(rec0, layout.non_empty_offset, f.non_empty_bit, any_new);
      }
    }
    BB* single_resume = u.BB(fn, "single.resume");
    CBr(u, resume_gen, single_resume, single_ret, u.UnlikelyWeights());
    SetIP(u, single_ret);
    Ret(u, count);
    SetIP(u, single_fallback);
    Ret(u, u.I64(0));
    SetIP(u, single_resume);
    Ret(u, tile_start);
    apply_group_agg_alias();
    jit_detail::DisableFnLoopVectorization(*fn);
    return true;
  }
  BB *gen_entry = u.BB(fn, "gen.entry"), *done = u.BB(fn, "done");
  Br(u, gen_entry);
  SetIP(u, gen_entry);
  constexpr uint64_t kGroupAggPrefetchDistance = 8;
  Val* pf_dist = u.I64(kGroupAggPrefetchDistance);
  Val* can_pf = enable_pf ? u.And(u.Not(is_single), enable_pf) : nullptr;
  auto* prefetch_fn = (weighted_only || is_dense_mode)
                          ? nullptr
                          : u.Intrinsic(Intr::prefetch, {u.ptr});
  // `unit_weight` is unswitched at `outer` entry: `!weighted_only` emits only
  // the unweighted `loop` (no weight load, run-straddle check, i128 multiply
  // in kSumInt64, or weight == 1 guard in kSumDouble); `weighted_only` emits
  // only `loop.w` inside the outlined `_weighted_cold` function.
  BB* active_loop = u.BB(fn, weighted_only ? "loop.w" : "loop");
  Br(u, active_loop);
  auto emit_gen_loop = [&](bool is_unit_weight, BB* loop) -> bool {
    BB* body = u.BB(fn, is_unit_weight ? "body" : "body.w");
    BB* store = u.BB(fn, is_unit_weight ? "commit" : "commit.w");
    BB* error = u.BB(fn, is_unit_weight ? "reject" : "reject.w");
    SetIP(u, loop);
    auto* i = u.b.CreatePHI(u.i64, 2, "logical_row");
    i->addIncoming(u.I64(0), gen_entry);
    CBr(u, u.Ult(i, count), body, done);
    SetIP(u, body);
    Val* cur_offset = offset ? offset : u.LoadAt(u.i64, desc, u.I64(4));
    auto* logical = u.Add(i, cur_offset);
    auto* physical = u.IfElse(
        dense, "row", [&] { return logical; },
        [&] { return PhysicalRow(mapping, logical); });
    Val* weight = is_unit_weight ? static_cast<Val*>(u.I64(1))
                                 : u.Z64(u.LoadAt(u.i32, weights, i));
    Val* step = is_unit_weight
                    ? static_cast<Val*>(u.I64(1))
                    : u.Sel(u.Eq(packed, u.I64(0)), weight, u.I64(1));
    Val* failed = is_unit_weight ? static_cast<Val*>(BFalse(u))
                                 : u.Or(u.Eq(weight, u.I64(0)),
                                        u.Ult(u.Sub(count, i), step));
    BB* latch = is_dense_mode ? u.BB(fn, "dk.latch") : nullptr;
    Val* gid = nullptr;
    if (is_dense_mode) {
      // 1-pass K2 DenseArray lookup (`gids` arg 0 holds `dense_gids`;
      // `dense_span` is already clamped at `INT64_MAX` in RunGroupedAggStage
      // so a single unsigned `sub + ult` is exact for all `int64_t` keys).
      // L11 `miss_*` fields are loaded strictly inside the cold `dk.miss*` BBs.
      BB* dk_chkn = u.BB(fn, "dk.chkn");
      BB* dk_null = u.BB(fn, "dk.null");
      BB* dk_val = u.BB(fn, "dk.val");
      BB* dk_in = u.BB(fn, "dk.in");
      BB* dk_merge = u.BB(fn, "dk.merge");
      BB* dk_miss = u.BB(fn, "dk.miss");
      BB* dk_mchk = u.BB(fn, "dk.mchk");
      BB* dk_mst = u.BB(fn, "dk.mst");
      BB* dk_hit = u.BB(fn, "dk.hit");
      Val* dkn = u.LoadAt(u.ptr, desc, u.I64(7));
      lazy_in_ptrs.push_back(dkn);
      CBr(u, u.b.CreateIsNull(dkn), dk_val, dk_chkn, u.LikelyWeights());
      SetIP(u, dk_chkn);
      CBr(u, IsNull(dkn, physical), dk_null, dk_val, u.UnlikelyWeights());
      SetIP(u, dk_null);
      Val* null_gid = u.LoadAt(u.i64, desc, u.I64(10));
      Br(u, dk_merge);
      SetIP(u, dk_val);
      Val* dk = dense_keys;
      if (dk == nullptr) {
        dk = u.LoadAt(u.ptr, desc, u.I64(6));
        lazy_in_ptrs.push_back(dk);
      }
      Val* key = u.LoadAt(u.i64, dk, physical);
      Val* dbase = u.LoadAt(u.i64, desc, u.I64(8));
      Val* dspan = u.LoadAt(u.i64, desc, u.I64(9));
      Val* key_off = u.Sub(key, dbase);
      CBr(u, u.Ult(key_off, dspan), dk_in, dk_miss, u.LikelyWeights());
      SetIP(u, dk_in);
      Val* slot_gid = u.Z64(u.LoadAt(u.i32, gids, key_off));
      Br(u, dk_merge);
      SetIP(u, dk_merge);
      gid = u.Phi2(u.i64, null_gid, dk_null, slot_gid, dk_in);
      CBr(u, u.Eq(gid, u.I64(UINT32_MAX)), dk_miss, dk_hit,
          u.UnlikelyWeights());
      SetIP(u, dk_miss);
      Val* mcap = u.LoadAt(u.i64, desc, u.I64(13));
      CBr(u, u.And(u.Ule(i, u.I64(UINT16_MAX)), u.Ne(mcap, u.I64(0))), dk_mchk,
          error, u.LikelyWeights());
      SetIP(u, dk_mchk);
      Val* mc_ptr = u.LoadAt(u.ptr, desc, u.I64(12));
      miss_ptrs.push_back(mc_ptr);
      Val* mc = u.Z64(u.Load(u.i32, mc_ptr));
      CBr(u, u.Ult(mc, mcap), dk_mst, error, u.LikelyWeights());
      SetIP(u, dk_mst);
      Val* mr_ptr = u.LoadAt(u.ptr, desc, u.I64(11));
      miss_ptrs.push_back(mr_ptr);
      u.Store(u.b.CreateTrunc(i, u.i16), Gep(u, u.i16, mr_ptr, mc));
      u.Store(u.b.CreateTrunc(u.Add(mc, u.I64(1)), u.i32), mc_ptr);
      Br(u, latch);
      SetIP(u, dk_hit);
    } else {
      gid = u.IfElse(
          is_single, "gid", [&]() -> Val* { return u.I64(0); },
          [&] { return u.Z64(u.LoadAt(u.i32, gids, i)); });
    }
    Val* rec = rec_ptr(gid);
    if (is_unit_weight && !is_dense_mode) {
      // Software-prefetch the upcoming group's packed record ahead of `gids`
      // only when `state_bytes > L2` (`enable_pf`), `gids != nullptr`, and
      // `i + dist < count` (never on weighted runs or L2-resident tables).
      BB* pf_bb = u.BB(fn, "ga.pf");
      BB* pf_cont = u.BB(fn, "ga.pf.cont");
      Val* cur_can_pf =
          can_pf ? can_pf
                 : u.And(u.Not(is_single),
                         u.Ne(u.And(u.LoadAt(u.i64, desc, u.I64(5)), u.I64(2)),
                              u.I64(0)));
      CBr(u,
          u.And(u.Ult(pf_dist, count),
                u.And(u.Ult(i, u.Sub(count, pf_dist)), cur_can_pf)),
          pf_bb, pf_cont);
      SetIP(u, pf_bb);
      Val* pf_gid = u.Z64(u.LoadAt(u.i32, gids, u.Add(i, pf_dist)));
      Val* pf_rec = rec_ptr(pf_gid);
      u.b.CreateCall(prefetch_fn, {pf_rec, u.I32(1), u.I32(3), u.I32(1)});
      if (layout.record_bytes > 64) {
        u.b.CreateCall(prefetch_fn, {byte_at(pf_rec, layout.record_bytes - 1),
                                     u.I32(1), u.I32(3), u.I32(1)});
      }
      Br(u, pf_cont);
      SetIP(u, pf_cont);
    }

    // For wider unweighted aggregate lists (>= 2 specs), validate all fallible
    // transitions first (keeping only 1 `i1` bit live across specs) and then
    // write each spec in place so updated values do not stay simultaneously
    // live across the whole loop body and spill into `(%rsp)`.
    const bool two_phase = is_unit_weight && specs.size() >= 2U;
    auto load_valid_at = [&](size_t a, Val* row) -> Val* {
      const auto& spec = specs[a];
      if (!spec.nullable || spec.kind == Agg::kCountStar) return BTrue(u);
      Val* np = col_nulls[a];
      if (np == nullptr) {
        Val* ns = nulls ? nulls : u.LoadAt(u.ptr, desc, u.I64(1));
        lazy_in_ptrs.push_back(ns);
        np = u.LoadAt(u.ptr, ns, u.I64(a));
        lazy_in_ptrs.push_back(np);
      }
      return u.Not(IsNull(np, row));
    };
    auto load_raw_at = [&](size_t a, Val* row) -> Val* {
      Val* vp = col_vals[a];
      if (vp == nullptr) {
        Val* vs = values ? values : u.LoadAt(u.ptr, desc, u.I64(0));
        lazy_in_ptrs.push_back(vs);
        vp = u.LoadAt(u.ptr, vs, u.I64(a));
        lazy_in_ptrs.push_back(vp);
      }
      return u.LoadAt(u.i64, vp, row);
    };
    vector<Val*> p1_twosum_cand(specs.size(), nullptr);
    if (two_phase) {
      for (size_t a = 0; a < specs.size(); ++a) {
        const auto& spec = specs[a];
        const auto& f = layout.fields[a];
        auto* row = spec.logical ? logical : physical;
        const bool check_fp_minmax =
            spec.kind == Agg::kMinDouble || spec.kind == Agg::kMaxDouble;
        const bool check_lazy_f64 =
            spec.kind == Agg::kSumDouble && spec.lazy_exact_f64;
        if (!f.has_count && !check_fp_minmax && !check_lazy_f64) continue;
        Val* valid = load_valid_at(a, row);
        Val* cnt_v = nullptr;
        if (f.has_count) {
          cnt_v = u.Load(u.i64, byte_at(rec, f.count_offset));
          failed = u.Or(
              failed,
              u.And(valid,
                    u.Eq(cnt_v, u.I64(std::numeric_limits<int64_t>::max()))));
        }
        if (check_fp_minmax) {
          Val* raw = load_raw_at(a, row);
          auto* val = u.b.CreateBitCast(raw, f64);
          Val* prior_nan =
              f.has_nan_bit
                  ? test_bit(rec, layout.nan_offset, f.nan_bit)
                  : (f.has_tag
                         ? u.Eq(u.And(u.Load(u.i8, byte_at(rec, f.tag_offset)),
                                      I8(u, 7)),
                                I8(u, 4))
                         : static_cast<Val*>(BFalse(u)));
          failed = u.Or(
              failed, u.b.CreateLogicalAnd(
                          valid, u.b.CreateLogicalOr(
                                     prior_nan, u.b.CreateFCmpUNO(val, val))));
        } else if (check_lazy_f64) {
          Val* tag_val =
              f.has_tag ? u.Load(u.i8, byte_at(rec, f.tag_offset)) : nullptr;
          auto* is_exact =
              f.has_tag ? u.Eq(u.And(tag_val, I8(u, 7)), I8(u, 5))
                        : test_bit(rec, layout.exact_offset, f.exact_bit);
          auto* is_empty =
              f.has_tag
                  ? u.Eq(u.And(tag_val, I8(u, 7)), I8(u, 0))
                  : (f.has_count ? u.Eq(cnt_v, u.I64(0))
                                 : u.Not(test_bit(rec, layout.non_empty_offset,
                                                  f.non_empty_bit)));
          auto* check_bb = u.BB(fn, "twosum.p1");
          auto* merge_bb = u.BB(fn, "twosum.p1m");
          auto* cur_bb = u.b.GetInsertBlock();
          CBr(u, u.And(valid, u.Not(is_exact)), check_bb, merge_bb);
          SetIP(u, check_bb);
          Val* raw = load_raw_at(a, row);
          auto* x_f = u.b.CreateBitCast(raw, f64);
          auto* cur_f = u.Load(f64, byte_at(rec, f.value_offset));
          auto* sum_f = u.b.CreateFAdd(cur_f, x_f);
          auto* bb_f = u.b.CreateFSub(sum_f, cur_f);
          auto* err_f =
              u.b.CreateFAdd(u.b.CreateFSub(cur_f, u.b.CreateFSub(sum_f, bb_f)),
                             u.b.CreateFSub(x_f, bb_f));
          auto* cand_f = u.Sel(is_empty, x_f, sum_f);
          auto* cand_bits = u.b.CreateBitCast(cand_f, u.i64);
          auto* inline_ok = u.b.CreateLogicalAnd(
              EmitIsFiniteBits(u, cand_bits),
              u.b.CreateLogicalOr(
                  is_empty,
                  u.b.CreateFCmpOEQ(err_f, llvm::ConstantFP::get(f64, 0.0))));
          auto* next_failed = u.Or(failed, u.Not(inline_ok));
          Br(u, merge_bb);
          SetIP(u, merge_bb);
          auto* phi_failed = u.b.CreatePHI(u.i1, 2, "twosum.p1f");
          phi_failed->addIncoming(failed, cur_bb);
          phi_failed->addIncoming(next_failed, check_bb);
          // Carry the exact Knuth TwoSum result as `double` (XMM register) into
          // Phase 2 so `lazy.inline` stores directly in 1 pass without
          // reloading `v_addr`, reloading `raw`, or re-executing `fadd`.
          auto* phi_cand = u.b.CreatePHI(f64, 2, "twosum.p1c");
          phi_cand->addIncoming(llvm::PoisonValue::get(f64), cur_bb);
          phi_cand->addIncoming(cand_f, check_bb);
          p1_twosum_cand[a] = phi_cand;
          failed = phi_failed;
        }
      }
      CBr(u, failed, error, store, u.UnlikelyWeights());
      SetIP(u, store);
    }

    // Append stores to a separate block chain (or directly in place after
    // Phase 1 validation). Its only incoming edge is emitted after the last
    // fallible transition has been checked.
    BB* tail = store;
    auto commit = [&](auto write) {
      if (two_phase) {
        write();
        return;
      }
      auto* check = u.b.GetInsertBlock();
      SetIP(u, tail);
      write();
      tail = u.b.GetInsertBlock();
      SetIP(u, check);
    };
    for (size_t a = 0; a < specs.size(); ++a) {
      const auto& spec = specs[a];
      const auto& f = layout.fields[a];
      auto* row = spec.logical ? logical : physical;
      Val* valid = load_valid_at(a, row);
      Val* cnt = nullptr;
      if (f.has_count) {
        Val* c_addr = byte_at(rec, f.count_offset);
        cnt = u.Load(u.i64, c_addr);
        if (two_phase) {
          u.Store(u.Add(cnt, u.Sel(valid, weight, u.I64(0))), c_addr);
        } else {
          auto [updated, overflow] = EmitOvf(u, Intr::sadd_with_overflow, cnt,
                                             u.Sel(valid, weight, u.I64(0)));
          failed = u.Or(failed, overflow);
          commit([&] { u.Store(updated, c_addr); });
        }
      }
      if (spec.kind == Agg::kCountStar || spec.kind == Agg::kCountExpr)
        continue;

      const bool reuse_p1_twosum =
          two_phase && spec.kind == Agg::kSumDouble && spec.lazy_exact_f64;
      auto* raw = reuse_p1_twosum ? nullptr : load_raw_at(a, row);
      Val* v_addr = byte_at(rec, f.value_offset);
      // Load ExactF64Sum* directly as ptr (never via i64 + inttoptr) to keep
      // pointer provenance intact and avoid GVN forwarding i64 into ptr.
      Val* old = spec.kind == Agg::kSumDouble ? nullptr : u.Load(u.i64, v_addr);
      Val* tag_val =
          f.has_tag ? u.Load(u.i8, byte_at(rec, f.tag_offset)) : nullptr;
      Val* first =
          reuse_p1_twosum
              ? nullptr
              : (f.has_tag ? u.Eq(u.And(tag_val, I8(u, 7)), I8(u, 0))
                           : (f.has_count
                                  ? u.Eq(cnt, u.I64(0))
                                  : u.Not(test_bit(rec, layout.non_empty_offset,
                                                   f.non_empty_bit))));
      auto reject = [&](Val* bad) {
        if (!two_phase) failed = u.Or(failed, u.b.CreateLogicalAnd(valid, bad));
      };
      Val* candidate = nullptr;
      switch (spec.kind) {
        case Agg::kSumInt64: {
          // The checked count bounds the magnitude by INT64_MAX * 2^63.
          // Preserve both words across batches, including weighted updates.
          Val* h_addr = byte_at(rec, f.high_offset);
          auto* high = u.Load(u.i64, h_addr);
          auto* prior = u.Or(u.b.CreateShl(u.b.CreateZExt(high, wide), 64),
                             u.b.CreateZExt(old, wide));
          auto* scaled = is_unit_weight
                             ? u.b.CreateSExt(raw, wide)
                             : u.b.CreateMul(u.b.CreateSExt(raw, wide),
                                             u.b.CreateZExt(weight, wide));
          auto* total = u.b.CreateAdd(
              u.Sel(first, llvm::ConstantInt::get(wide, 0), prior), scaled);
          candidate = u.Sel(valid, u.b.CreateTrunc(total, u.i64), old);
          auto* next_high = u.Sel(
              valid, u.b.CreateTrunc(u.b.CreateLShr(total, 64), u.i64), high);
          commit([&] { u.Store(next_high, h_addr); });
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
            Val* prior_nan =
                f.has_nan_bit
                    ? test_bit(rec, layout.nan_offset, f.nan_bit)
                    : (f.has_tag ? u.Eq(u.And(tag_val, I8(u, 7)), I8(u, 4))
                                 : static_cast<Val*>(BFalse(u)));
            reject(u.b.CreateLogicalOr(prior_nan, u.b.CreateFCmpUNO(val, val)));
            better = spec.kind == Agg::kMinDouble
                         ? u.b.CreateFCmpOLT(val, prev)
                         : u.b.CreateFCmpOGT(val, prev);
          }
          candidate = u.Sel(
              u.b.CreateLogicalAnd(valid, u.b.CreateLogicalOr(first, better)),
              raw, old);
          break;
        }
        case Agg::kSumDouble: {
          // Never scale an exact sum or treat a promoted pointer as a double.
          if (!is_unit_weight)
            failed = u.Or(failed, u.Not(u.Eq(weight, u.I64(1))));
          if (!spec.lazy_exact_f64) {
            commit([&] {
              EmitExactAdd(u, fn, u.Load(u.ptr, v_addr), raw, valid);
              if (f.needs_non_empty_bit) {
                set_bit_if(rec, layout.non_empty_offset, f.non_empty_bit,
                           valid);
              }
            });
            break;
          }
          auto* is_exact =
              f.has_tag ? u.Eq(u.And(tag_val, I8(u, 7)), I8(u, 5))
                        : test_bit(rec, layout.exact_offset, f.exact_bit);
          if (two_phase) {
            auto* valid_bb = u.BB(fn, "lazy.valid");
            auto* inline_bb = u.BB(fn, "lazy.inline");
            auto* exact_bb = u.BB(fn, "lazy.exact");
            auto* done_bb = u.BB(fn, "lazy.done");
            CBr(u, valid, valid_bb, done_bb);
            SetIP(u, valid_bb);
            CBr(u, is_exact, exact_bb, inline_bb);
            SetIP(u, inline_bb);
            u.Store(p1_twosum_cand[a], v_addr);
            if (f.has_tag) {
              u.Store(I8(u, 3), byte_at(rec, f.tag_offset));
            } else if (f.needs_non_empty_bit) {
              set_bit_if(rec, layout.non_empty_offset, f.non_empty_bit,
                         BTrue(u));
            }
            Br(u, done_bb);
            SetIP(u, exact_bb);
            EmitExactAdd(u, fn, u.Load(u.ptr, v_addr), load_raw_at(a, row),
                         BTrue(u));
            Br(u, done_bb);
            SetIP(u, done_bb);
            continue;
          }
          auto* is_empty = first;
          auto* check_bb = u.BB(fn, "twosum.check");
          auto* merge_bb = u.BB(fn, "twosum.merge");
          auto* cur_bb = u.b.GetInsertBlock();
          CBr(u, is_exact, merge_bb, check_bb);
          SetIP(u, check_bb);
          auto* x_f = u.b.CreateBitCast(raw, f64);
          auto* cur_f = u.b.CreateBitCast(u.Load(u.i64, v_addr), f64);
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
          auto* inline_ok = u.b.CreateLogicalAnd(
              cand_finite, u.b.CreateLogicalOr(is_empty, zero_err));
          auto* need_promote = u.b.CreateLogicalAnd(valid, u.Not(inline_ok));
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
            u.Store(phi_cand, v_addr);
            if (f.has_tag) {
              u.Store(I8(u, 3), byte_at(rec, f.tag_offset));
            } else if (f.needs_non_empty_bit) {
              set_bit_if(rec, layout.non_empty_offset, f.non_empty_bit,
                         BTrue(u));
            }
            Br(u, done_bb);
            SetIP(u, exact_bb);
            EmitExactAdd(u, fn, u.Load(u.ptr, v_addr), raw, BTrue(u));
            Br(u, done_bb);
            SetIP(u, done_bb);
          });
          continue;
        }
        default:
          return false;
      }
      commit([&] {
        if (candidate) u.Store(candidate, v_addr);
        if (f.has_tag && spec.meta_kind_byte != 0) {
          u.Store(
              u.Sel(u.And(valid, first), I8(u, spec.meta_kind_byte), tag_val),
              byte_at(rec, f.tag_offset));
        } else if (f.needs_non_empty_bit) {
          set_bit_if(rec, layout.non_empty_offset, f.non_empty_bit, valid);
        }
      });
    }
    if (!two_phase) {
      CBr(u, failed, error, store, u.UnlikelyWeights());
      SetIP(u, tail);
    }
    if (latch != nullptr) {
      Br(u, latch);
      SetIP(u, latch);
    }
    i->addIncoming(u.Add(i, step), u.b.GetInsertBlock());
    Br(u, loop);
    SetIP(u, error);
    Ret(u, i);
    return true;
  };
  if (!emit_gen_loop(/*is_unit_weight=*/!weighted_only, active_loop)) {
    return false;
  }
  SetIP(u, done);
  Ret(u, count);
  apply_group_agg_alias();
  if (defer_col_loads || is_dense_mode) {
    jit_detail::DisableFnLoopLicm(*fn);
  }
  return true;
}
}  // namespace

JitInt64Kernels::Impl::StageFn JitInt64Kernels::Impl::CompileVariantUnlocked(
    Variant v, shared_ptr<const jit_detail::CompiledModuleHandle>* out_jit,
    bool* permanent_error, bool* already_charged) const {
  *permanent_error = false;
  if (already_charged != nullptr) *already_charged = false;
  if (!recipe) {
    *permanent_error = true;
    return nullptr;
  }
  const StageRecipe& r = *recipe;
  CodegenBuilder::StageVariant sv = CodegenBuilder::StageVariant::kSingleHot;
  const char* sym = "tinylamb_scalar_stage";
  if (v == Variant::kWarm) {
    sv = CodegenBuilder::StageVariant::kSingleWarm;
    sym = "tinylamb_scalar_stage_warm";
  } else if (v == Variant::kGen) {
    sv = CodegenBuilder::StageVariant::kSingleGen;
    sym = "tinylamb_scalar_stage_gen";
  }
  const unsigned v_simd_w = v == Variant::kGen ? 0U : simd_width;
  const bool use_hot_cache = v == Variant::kHot && !r.hot_cache_key.empty();
  const LambScalar* flt = use_hot_cache && r.hot_filter
                              ? &*r.hot_filter
                              : (r.filter ? &*r.filter : nullptr);
  const span<const LambScalar* const> progs =
      use_hot_cache && !r.hot_proj_ptrs.empty()
          ? span<const LambScalar* const>{r.hot_proj_ptrs}
          : span<const LambScalar* const>{r.program_ptrs};
  const StageOptResult* flt_opt =
      (r.use_opt_facts && r.filter)
          ? (use_hot_cache && r.hot_filter ? &r.hot_filter_opt : &r.filter_opt)
          : nullptr;
  const span<const StageOptResult> p_opts =
      r.use_opt_facts ? (use_hot_cache && !r.hot_proj_opts.empty()
                             ? span<const StageOptResult>{r.hot_proj_opts}
                             : span<const StageOptResult>{r.proj_opts})
                      : span<const StageOptResult>{};
  auto compile_mod = [&]() -> CompiledModPtr {
    IrUnit unit(sym);
    CodegenBuilder(unit).EmitStage(progs, flt, {}, {}, r.links, r.decimal_spans,
                                   r.stage_ir, v_simd_w, r.use_opt_facts,
                                   nullptr, {}, sv, nullptr, r.wp_all_unchecked,
                                   flt_opt, p_opts);
    ApplyPreferVectorWidth(*unit.mod, tier, r.prefer_vector_width);
    return unit.Compile(sym, tier);
  };
  CompiledModPtr handle;
  if (use_hot_cache) {
    bool hot_hit = false;
    handle = hot_stage_cache.GetOrCompile(
        r.hot_cache_key, compile_mod,
        [](const CompiledModPtr& h) { return h ? h->ChargedBytes() : 0; },
        &hot_hit);
    if (already_charged != nullptr) *already_charged = true;
  } else {
    handle = compile_mod();
  }
  if (!handle) return nullptr;
  StageFn fn = handle->Lookup<StageFn>(sym);
  if (!fn) {
    *permanent_error = true;
    return nullptr;
  }
  *out_jit = std::move(handle);
  return fn;
}

JitInt64Kernels::Impl::StageFn JitInt64Kernels::Impl::EnsureVariant(
    Variant v, bool block_if_busy) noexcept {
  const auto vidx = static_cast<size_t>(v);
  if (vidx >= kVariantCount || jit_detail::IsJitProcessExiting()) {
    return nullptr;
  }
  const auto failed_is_suppressed = [&](uint64_t failed_ep) noexcept {
    return failed_ep == UINT64_MAX ||
           (failed_ep != 0 && failed_ep == jit_detail::g_jit_reclaim_epoch.load(
                                               std::memory_order_acquire));
  };
  if (failed_is_suppressed(
          variant_failed_epoch[vidx].load(std::memory_order_acquire))) {
    return nullptr;
  }
  const auto& mem_budget = ProcessMemoryBudget::Global();
  const size_t col_limit = mem_budget.ColumnarPoolLimit();
  if ((col_limit != 0 &&
       col_limit < jit_detail::JitCacheRegistry::kMinGlobalBudgetBytes) ||
      (mem_budget.Limit() != 0 &&
       mem_budget.Limit() <
           jit_detail::JitCacheRegistry::kMinGlobalBudgetBytes)) {
    return nullptr;
  }
  const auto* cancel_flag = ThreadStatementCancelFlag();
  if (cancel_flag != nullptr && cancel_flag->load(std::memory_order_acquire)) {
    return nullptr;
  }
  const int64_t deadline_ns = ThreadStatementDeadlineNs();
  if (deadline_ns != 0 &&
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
              .count() >= deadline_ns) {
    return nullptr;
  }
  std::unique_lock lk(variant_mu_, std::defer_lock);
  if (block_if_busy) {
    lk.lock();
  } else if (!lk.try_lock()) {
    return nullptr;
  }
  if (jit_detail::IsJitProcessExiting()) return nullptr;
  if (StageFn existing = variant_fns[vidx].load(std::memory_order_relaxed)) {
    return existing;
  }
  const uint64_t epoch_before =
      jit_detail::g_jit_reclaim_epoch.load(std::memory_order_acquire);
  if (failed_is_suppressed(
          variant_failed_epoch[vidx].load(std::memory_order_relaxed))) {
    return nullptr;
  }
  StageFn fn = nullptr;
  size_t charged_bytes = 0;
  try {
    InitializeLlvm();
    shared_ptr<const jit_detail::CompiledModuleHandle> handle;
    bool permanent_error = false;
    bool already_charged = false;
    fn = CompileVariantUnlocked(v, &handle, &permanent_error, &already_charged);
    if (!fn || !handle) {
      variant_failed_epoch[vidx].store(
          permanent_error ? UINT64_MAX : epoch_before,
          std::memory_order_release);
      return nullptr;
    }
    charged_bytes = already_charged ? 0 : handle->ChargedBytes();
    shared_ptr<const jit_detail::CompiledModuleHandle> handle_pin;
    if (charged_bytes > 0) handle_pin = handle;
    variant_jits[vidx] = std::move(handle);
    variant_fns[vidx].store(fn, std::memory_order_release);
    variant_failed_epoch[vidx].store(0, std::memory_order_release);
    lk.unlock();
    if (charged_bytes > 0 && !jit_detail::IsJitProcessExiting()) {
      try {
        if (cache_key.empty() || !Int64KernelsCache().AddEntryBytes(
                                     cache_key, this, charged_bytes)) {
          handle_pin->RecordOrphanBytes(charged_bytes);
        }
      } catch (...) {
        handle_pin->RecordOrphanBytes(charged_bytes);
      }
    }
    return fn;
  } catch (...) {
    variant_failed_epoch[vidx].store(UINT64_MAX, std::memory_order_release);
    return nullptr;
  }
  return fn;
}

void JitInt64Kernels::Impl::ScheduleVariantAsync(Variant v) noexcept {
  const auto vidx = static_cast<size_t>(v);
  if (vidx >= kVariantCount || jit_detail::IsJitProcessExiting() ||
      variant_fns[vidx].load(std::memory_order_acquire) != nullptr) {
    return;
  }
  const uint64_t failed_ep =
      variant_failed_epoch[vidx].load(std::memory_order_acquire);
  if (failed_ep == UINT64_MAX ||
      (failed_ep != 0 && failed_ep == jit_detail::g_jit_reclaim_epoch.load(
                                          std::memory_order_acquire))) {
    return;
  }
  const auto& mem_budget = ProcessMemoryBudget::Global();
  const size_t col_limit = mem_budget.ColumnarPoolLimit();
  if ((col_limit != 0 &&
       col_limit < jit_detail::JitCacheRegistry::kMinGlobalBudgetBytes) ||
      (mem_budget.Limit() != 0 &&
       mem_budget.Limit() <
           jit_detail::JitCacheRegistry::kMinGlobalBudgetBytes)) {
    return;
  }
  const auto* cancel_flag = ThreadStatementCancelFlag();
  if (cancel_flag != nullptr && cancel_flag->load(std::memory_order_acquire)) {
    return;
  }
  const int64_t deadline_ns = ThreadStatementDeadlineNs();
  if (deadline_ns != 0 &&
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
              .count() >= deadline_ns) {
    return;
  }
  if (variant_in_flight[vidx].exchange(true, std::memory_order_acq_rel)) {
    return;
  }
  if (variant_fns[vidx].load(std::memory_order_acquire) != nullptr) {
    variant_in_flight[vidx].store(false, std::memory_order_release);
    return;
  }
  shared_ptr<Impl> self = weak_from_this().lock();
  if (!self) {
    variant_in_flight[vidx].store(false, std::memory_order_release);
    return;
  }
  bool submitted = false;
  try {
    submitted =
        TrySubmitBackgroundTask([self = std::move(self), v, vidx]() noexcept {
          if (!jit_detail::IsJitProcessExiting()) {
            (void)self->EnsureVariant(v, /*block_if_busy=*/true);
          }
          self->variant_in_flight[vidx].store(false, std::memory_order_release);
        });
  } catch (...) {
    submitted = false;
  }
  if (submitted) {
    if (auto* submits = ThreadStatementAsyncTierSubmits(); submits != nullptr) {
      submits->fetch_add(1, std::memory_order_relaxed);
    }
  } else {
    variant_in_flight[vidx].store(false, std::memory_order_release);
  }
}

bool JitInt64Kernels::Impl::ScheduleReduceAsync(bool two_limb) noexcept {
  const size_t slot = two_limb ? 1U : 0U;
  if (!recipe || !is_reduce) return false;
  const uint64_t epoch_before =
      jit_detail::g_jit_reclaim_epoch.load(std::memory_order_acquire);
  const auto failed_is_suppressed =
      [epoch_before](uint64_t failed_ep) noexcept {
        return failed_ep == UINT64_MAX ||
               (failed_ep != 0 && failed_ep == epoch_before);
      };
  if (failed_is_suppressed(
          reduce_failed_epoch[slot].load(std::memory_order_acquire))) {
    return false;
  }
  const auto& mem_budget = ProcessMemoryBudget::Global();
  const size_t col_limit = mem_budget.ColumnarPoolLimit();
  if ((col_limit != 0 &&
       col_limit < jit_detail::JitCacheRegistry::kMinGlobalBudgetBytes) ||
      (mem_budget.Limit() != 0 &&
       mem_budget.Limit() <
           jit_detail::JitCacheRegistry::kMinGlobalBudgetBytes)) {
    return false;
  }
  const auto* cancel_flag = ThreadStatementCancelFlag();
  if (cancel_flag != nullptr && cancel_flag->load(std::memory_order_acquire)) {
    return false;
  }
  const int64_t deadline_ns = ThreadStatementDeadlineNs();
  if (deadline_ns != 0 &&
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
              .count() >= deadline_ns) {
    return false;
  }
  if (reduce_in_flight[slot].exchange(true, std::memory_order_acq_rel)) {
    return true;
  }
  if (reduce_fns[slot].load(std::memory_order_acquire) != nullptr) {
    reduce_in_flight[slot].store(false, std::memory_order_release);
    return true;
  }
  shared_ptr<Impl> self = weak_from_this().lock();
  if (!self) {
    reduce_in_flight[slot].store(false, std::memory_order_release);
    return false;
  }
  bool submitted = false;
  try {
    submitted = TrySubmitBackgroundTask(
        [self = std::move(self), two_limb, slot]() noexcept {
          if (!jit_detail::IsJitProcessExiting()) {
            (void)self->EnsureReduceFn(two_limb, /*block_if_busy=*/true);
          }
          self->reduce_in_flight[slot].store(false, std::memory_order_release);
        });
  } catch (...) {
    submitted = false;
  }
  if (submitted) {
    reduce_submit_retries[slot].store(0, std::memory_order_relaxed);
    if (auto* submits = ThreadStatementAsyncTierSubmits(); submits != nullptr) {
      submits->fetch_add(1, std::memory_order_relaxed);
    }
    return true;
  }
  constexpr uint8_t kMaxReduceSubmitRetries = 4;
  const uint8_t failures =
      reduce_submit_retries[slot].fetch_add(1, std::memory_order_relaxed) + 1U;
  const bool give_up = failures >= kMaxReduceSubmitRetries;
  if (give_up) {
    reduce_failed_epoch[slot].store(
        epoch_before == 0 ? UINT64_MAX : epoch_before,
        std::memory_order_release);
    reduce_submit_retries[slot].store(0, std::memory_order_relaxed);
  }
  reduce_in_flight[slot].store(false, std::memory_order_release);
  return !give_up;
}

JitInt64Kernels::Impl::ReduceFn JitInt64Kernels::Impl::EnsureReduceFn(
    bool two_limb, bool block_if_busy) noexcept {
  const size_t slot = two_limb ? 1U : 0U;
  if (!recipe || !is_reduce) return nullptr;
  const auto failed_is_suppressed = [](uint64_t failed_ep) noexcept {
    return failed_ep == UINT64_MAX ||
           (failed_ep != 0 && failed_ep == jit_detail::g_jit_reclaim_epoch.load(
                                               std::memory_order_acquire));
  };
  if (failed_is_suppressed(
          reduce_failed_epoch[slot].load(std::memory_order_acquire))) {
    return nullptr;
  }
  std::unique_lock lk(variant_mu_, std::defer_lock);
  if (block_if_busy) {
    lk.lock();
  } else if (!lk.try_lock()) {
    return nullptr;
  }
  if (ReduceFn existing = reduce_fns[slot].load(std::memory_order_relaxed)) {
    return existing;
  }
  const uint64_t epoch_before =
      jit_detail::g_jit_reclaim_epoch.load(std::memory_order_acquire);
  if (failed_is_suppressed(
          reduce_failed_epoch[slot].load(std::memory_order_relaxed))) {
    return nullptr;
  }
  ReduceFn fn = nullptr;
  size_t charged_bytes = 0;
  try {
    InitializeLlvm();
    const StageRecipe& r = *recipe;
    const char* sym =
        two_limb ? "tinylamb_reduce_stage_2l" : "tinylamb_reduce_stage";
    const LambScalar* flt = r.filter ? &*r.filter : nullptr;
    const StageOptResult* flt_opt =
        (r.use_opt_facts && flt) ? &r.filter_opt : nullptr;
    const span<const StageOptResult> p_opts =
        r.use_opt_facts ? span<const StageOptResult>{r.proj_opts}
                        : span<const StageOptResult>{};
    IrUnit unit(sym);
    CodegenBuilder(unit).EmitStage(
        r.program_ptrs, flt, {}, {}, r.links, {}, r.stage_ir, simd_width,
        r.use_opt_facts, nullptr, {}, CodegenBuilder::StageVariant::kEntry,
        nullptr, r.wp_all_unchecked, flt_opt, p_opts, r.reduce_aggs, two_limb);
    ApplyPreferVectorWidth(*unit.mod, tier, r.prefer_vector_width);
    auto handle = unit.Compile(sym, tier);
    if (!handle) {
      reduce_failed_epoch[slot].store(epoch_before, std::memory_order_release);
      return nullptr;
    }
    fn = handle->Lookup<ReduceFn>(sym);
    if (!fn) {
      reduce_failed_epoch[slot].store(UINT64_MAX, std::memory_order_release);
      return nullptr;
    }
    charged_bytes = handle->ChargedBytes();
    shared_ptr<const jit_detail::CompiledModuleHandle> handle_pin;
    if (charged_bytes > 0) handle_pin = handle;
    reduce_jits[slot] = std::move(handle);
    reduce_fns[slot].store(fn, std::memory_order_release);
    reduce_failed_epoch[slot].store(0, std::memory_order_release);
    lk.unlock();
    if (charged_bytes > 0 && !jit_detail::IsJitProcessExiting()) {
      try {
        if (cache_key.empty() || !Int64KernelsCache().AddEntryBytes(
                                     cache_key, this, charged_bytes)) {
          handle_pin->RecordOrphanBytes(charged_bytes);
        }
      } catch (...) {
        handle_pin->RecordOrphanBytes(charged_bytes);
      }
    }
    return fn;
  } catch (...) {
    reduce_failed_epoch[slot].store(UINT64_MAX, std::memory_order_release);
    return nullptr;
  }
}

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
  add("TinylambMemcmp", &TinylambMemcmp);
  add("TinylambPackSliceHeader", &TinylambPackSliceHeader);
  add("TinylambCompareSliceMask", &TinylambCompareSliceMask);
  add("TinylambProbeIn", &TinylambProbeIn);
  add("TinylambInSetView", &TinylambInSetView);
  add("TinylambLiteralSlice", &TinylambLiteralSlice);
  add("TinylambFinishLane", &TinylambFinishLane);
  add("TinylambTextResult", &TinylambTextResult);
  add("TinylambConcat3", &TinylambConcat3);
  add("TinylambConcatN", &TinylambConcatN);
  add("TinylambCompareText", &TinylambCompareText);
  add("TinylambCompareTextOrd", &TinylambCompareText);
  add("TinylambCastScalarText", &TinylambCastScalarText);
  add("TinylambReadNumericLeaf", &TinylambReadNumericLeaf);
  add("TinylambNumericToDouble", &TinylambNumericToDouble);
  add("TinylambNumericCmpDouble", &TinylambNumericCmpDouble);
  add("TinylambStoreNumericParts", &TinylambStoreNumericParts);
  add("TinylambPrepareDec64Cmp", &TinylambPrepareDec64Cmp);
  add("TinylambPrepareDec64CmpParts", &TinylambPrepareDec64CmpParts);
  add("TinylambNumericOp", &TinylambNumericOp);
  add("TinylambNumericOpRegs", &TinylambNumericOpRegs);
  add("TinylambNumericOpRegsArith", &TinylambNumericOpRegsArith);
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

#ifndef TINYLAMB_HAS_LLVM
optional<JitInt64Kernels> JitInt64Kernels::CompileGroupedAggStage(
    span<const JitGroupAggSpec>) {
  return std::nullopt;
}
optional<JitInt64Kernels> JitInt64Kernels::LookupGroupedAggStage(
    span<const JitGroupAggSpec>) {
  return std::nullopt;
}
#else
namespace {
string BuildGroupAggCacheKey(span<const JitGroupAggSpec> specs,
                             jit_detail::JitCompileTier tier, uint16_t prefer_w,
                             bool include_logical = true) {
  string key = (include_logical ? "GA;t=" : "GAE;t=") + Str(tier) +
               ";no=" + (jit_detail::IsJitOptDisabled() ? '1' : '0') +
               ";pw=" + static_cast<char>('0' + PreferWidthCacheTag(prefer_w)) +
               ";";
  key.reserve(specs.size() * 12 + 16);
  for (const auto& sp : specs) {
    key.append(Str(sp.kind) + ":" + Str(sp.meta_kind_byte) + ":" +
               (sp.nullable ? '1' : '0') +
               (include_logical ? (sp.logical ? '1' : '0') : 'X') +
               (sp.lazy_exact_f64 ? '1' : '0') + (sp.needs_count ? '1' : '0') +
               (sp.polymorphic ? '1' : '0') + ';');
  }
  return key;
}
bool GroupAggEnableSingle(span<const JitGroupAggSpec> specs) noexcept {
  bool has_sum_double = false;
  size_t non_cs_count = 0;
  for (const auto& sp : specs) {
    has_sum_double |= sp.kind == Agg::kSumDouble;
    if (sp.kind != Agg::kCountStar) ++non_cs_count;
  }
  return non_cs_count <= 1 && (!has_sum_double || specs.size() == 1);
}
}  // namespace

void* JitInt64Kernels::Impl::EnsureGroupAggVariant(GroupAggVariant v) noexcept {
  const auto vidx = static_cast<size_t>(v);
  if (vidx >= kGroupAggVariantCount || jit_detail::IsJitProcessExiting()) {
    return nullptr;
  }
  if (void* existing = group_agg_fns[vidx].load(std::memory_order_acquire)) {
    return existing;
  }
  const auto failed_is_suppressed = [&](uint64_t failed_ep) noexcept {
    return failed_ep == UINT64_MAX ||
           (failed_ep != 0 && failed_ep == jit_detail::g_jit_reclaim_epoch.load(
                                               std::memory_order_acquire));
  };
  if (failed_is_suppressed(
          group_agg_failed_epoch[vidx].load(std::memory_order_acquire))) {
    return nullptr;
  }
  const auto& mem_budget = ProcessMemoryBudget::Global();
  const size_t col_limit = mem_budget.ColumnarPoolLimit();
  if ((col_limit != 0 &&
       col_limit < jit_detail::JitCacheRegistry::kMinGlobalBudgetBytes) ||
      (mem_budget.Limit() != 0 &&
       mem_budget.Limit() <
           jit_detail::JitCacheRegistry::kMinGlobalBudgetBytes)) {
    return nullptr;
  }
  const auto* cancel_flag = ThreadStatementCancelFlag();
  if (cancel_flag != nullptr && cancel_flag->load(std::memory_order_acquire)) {
    return nullptr;
  }
  const int64_t deadline_ns = ThreadStatementDeadlineNs();
  if (deadline_ns != 0 &&
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
              .count() >= deadline_ns) {
    return nullptr;
  }
  std::unique_lock lk(group_agg_mu_);
  if (jit_detail::IsJitProcessExiting()) return nullptr;
  if (void* existing = group_agg_fns[vidx].load(std::memory_order_relaxed)) {
    return existing;
  }
  const uint64_t epoch_before =
      jit_detail::g_jit_reclaim_epoch.load(std::memory_order_acquire);
  if (failed_is_suppressed(
          group_agg_failed_epoch[vidx].load(std::memory_order_relaxed))) {
    return nullptr;
  }
  const char* sym = "tinylamb_group_agg_exec";
  CodegenBuilder::GroupAggMode mode = CodegenBuilder::GroupAggMode::kEntry;
  unsigned simd_w = 0;
  switch (v) {
    case GroupAggVariant::kExec:
      sym = "tinylamb_group_agg_exec";
      mode = CodegenBuilder::GroupAggMode::kEntry;
      break;
    case GroupAggVariant::kWeighted:
      sym = "tinylamb_group_agg_exec_weighted_cold";
      mode = CodegenBuilder::GroupAggMode::kWeighted;
      break;
    case GroupAggVariant::kGen:
      sym = "tinylamb_group_agg_exec_gen";
      mode = CodegenBuilder::GroupAggMode::kGen;
      break;
    case GroupAggVariant::kSingle:
      sym = "tinylamb_group_agg_exec_single";
      mode = CodegenBuilder::GroupAggMode::kSingle;
      simd_w = group_agg_simd_w;
      break;
    case GroupAggVariant::kDense:
      sym = "tinylamb_group_agg_dense";
      mode = CodegenBuilder::GroupAggMode::kDenseKey;
      break;
  }
  void* fn = nullptr;
  size_t charged_bytes = 0;
  try {
    InitializeLlvm();
    const auto t0 = Clock::now();
    const span<const JitGroupAggSpec> specs(group_agg_specs.data(),
                                            group_agg_count);
    auto compile_ga = [&]() -> CompiledModPtr {
      IrUnit u("tinylamb_group_agg");
      CodegenBuilder cb(u);
      if (!cb.EmitGroupedAggStage(specs, sym, simd_w, mode)) {
        return nullptr;
      }
      ApplyPreferVectorWidth(*u.mod, tier, group_agg_prefer_w);
      return u.Compile("tinylamb_group_agg", tier);
    };
    CompiledModPtr handle;
    if (v == GroupAggVariant::kExec) {
      const string exec_key = BuildGroupAggCacheKey(
          specs, tier, group_agg_prefer_w, /*include_logical=*/false);
      bool exec_hit = false;
      handle = group_agg_exec_cache.GetOrCompile(
          exec_key, compile_ga,
          [](const CompiledModPtr& h) { return h ? h->ChargedBytes() : 0; },
          &exec_hit);
    } else {
      handle = compile_ga();
    }
    if (!handle) {
      group_agg_failed_epoch[vidx].store(epoch_before,
                                         std::memory_order_release);
      return nullptr;
    }
    fn = v == GroupAggVariant::kDense
             ? reinterpret_cast<void*>(handle->Lookup<GroupAggDenseFn>(sym))
             : reinterpret_cast<void*>(handle->Lookup<GroupAggFn>(sym));
    if (fn == nullptr) {
      group_agg_failed_epoch[vidx].store(UINT64_MAX, std::memory_order_release);
      return nullptr;
    }
    charged_bytes = v == GroupAggVariant::kExec ? 0 : handle->ChargedBytes();
    shared_ptr<const jit_detail::CompiledModuleHandle> handle_pin;
    if (charged_bytes > 0) handle_pin = handle;
    group_agg_jits[vidx] = std::move(handle);
    group_agg_fns[vidx].store(fn, std::memory_order_release);
    group_agg_failed_epoch[vidx].store(0, std::memory_order_release);
    compile_ms.store(compile_ms.load(std::memory_order_relaxed) + ElapsedMs(t0),
                     std::memory_order_relaxed);
    lk.unlock();
    if (charged_bytes > 0 && !jit_detail::IsJitProcessExiting()) {
      try {
        if (group_agg_cache_key.empty() ||
            !group_agg_cache.AddEntryBytes(group_agg_cache_key, this,
                                           charged_bytes)) {
          handle_pin->RecordOrphanBytes(charged_bytes);
        }
      } catch (...) {
        handle_pin->RecordOrphanBytes(charged_bytes);
      }
    }
    return fn;
  } catch (...) {
    group_agg_failed_epoch[vidx].store(UINT64_MAX, std::memory_order_release);
    return nullptr;
  }
}

optional<JitInt64Kernels> JitInt64Kernels::LookupGroupedAggStage(
    span<const JitGroupAggSpec> specs) {
  if (specs.empty() || specs.size() > 32) {
    return std::nullopt;
  }
  const auto tier =
      jit_detail::ResolveJitCompileTier(jit_detail::JitCompileTier::kTierA);
  const uint16_t prefer_w = jit_detail::PreferJitVectorWidth();
  auto impl =
      group_agg_cache.Lookup(BuildGroupAggCacheKey(specs, tier, prefer_w));
  return Impl::Wrap(std::move(impl), /*cache_hit=*/true);
}

optional<JitInt64Kernels> JitInt64Kernels::CompileGroupedAggStage(
    span<const JitGroupAggSpec> specs) {
  if (specs.empty() || specs.size() > 32) {
    return std::nullopt;
  }
  for (const auto& sp : specs) {
    if (static_cast<uint8_t>(sp.kind) > static_cast<uint8_t>(Agg::kMaxDouble)) {
      return std::nullopt;
    }
  }
  const auto tier =
      jit_detail::ResolveJitCompileTier(jit_detail::JitCompileTier::kTierA);
  const uint16_t prefer_w = jit_detail::PreferJitVectorWidth();
  const string key = BuildGroupAggCacheKey(specs, tier, prefer_w);
  bool cache_hit = false;
  auto impl = group_agg_cache.GetOrCompile(
      key,
      [&]() -> KernelImplPtr {
        StageProgram stage = StageProgram::Build(nullptr, {});
        if (stage.domains.empty() || stage.ops.empty()) return nullptr;
        const uint32_t cur_dom =
            static_cast<uint32_t>(stage.domains.size() - 1U);
        auto barrier = stage.ops.back();
        stage.ops.pop_back();
        barrier.aux =
            static_cast<uint32_t>(StageProgram::BarrierMode::kPerLane);
        stage.ops.push_back(StageProgram::Op{
            .kind = StageProgram::OpKind::kHtUpsertHit,
            .regime = ErrorRegime::kStrict,
            .domain_in = cur_dom,
            .domain_out = cur_dom,
            .scalar_id = 0,
            .aux = 0,
        });
        for (size_t a = 0; a < specs.size(); ++a) {
          stage.ops.push_back(StageProgram::Op{
              .kind = StageProgram::OpKind::kAggUpdate,
              .regime = ErrorRegime::kStrict,
              .domain_in = cur_dom,
              .domain_out = cur_dom,
              .scalar_id = static_cast<uint32_t>(a),
              .aux = StageAggBinding::kDirectInput,
          });
        }
        stage.ops.push_back(barrier);
        if (!stage.ValidFor(nullptr, {}, specs.size(), /*grouped=*/true)) {
          return nullptr;
        }
        const AggStateLayout layout = AggStateLayout::Build(specs);
        if (layout.record_bytes == 0 || layout.fields.size() != specs.size()) {
          return nullptr;
        }
        unsigned ga_simd_w = 0;
        if (tier != jit_detail::JitCompileTier::kTierD && specs.size() == 1 &&
            specs[0].kind == Agg::kSumDouble) {
          InitializeLlvm();
          if (const auto feats = jit_detail::TryGetHostTargetFeaturesLE())
            ga_simd_w = jit_detail::SimdLaneWidth64(*feats, prefer_w);
        }
        auto out = std::make_shared<Impl>();
        out->group_agg_cache_key = key;
        out->group_agg_simd_w = ga_simd_w;
        out->group_agg_prefer_w = prefer_w;
        out->group_agg_enable_single = GroupAggEnableSingle(specs);
        out->group_agg_layout = layout;
        out->group_agg_count = specs.size();
        out->group_agg_uses_two_sum =
            std::ranges::any_of(specs, &JitGroupAggSpec::lazy_exact_f64);
        std::copy(specs.begin(), specs.end(), out->group_agg_specs.begin());
        out->tier = tier;
        return out;
      },
      [](const KernelImplPtr&) { return size_t{0}; }, &cache_hit);
  return Impl::Wrap(std::move(impl), cache_hit);
}
#endif

size_t JitInt64Kernels::RunGroupedAggStage(
    const GroupedAggStageArgs& args) const noexcept {
  const auto reset_miss = [&]() noexcept {
    if (args.dense_keys != nullptr && args.miss_count != nullptr) {
      *args.miss_count = 0;
    }
  };
  if (args.count == 0) {
    reset_miss();
    return 0;
  }
  if (!impl_ || impl_->group_agg_count == 0 || args.state_buf == nullptr ||
      (args.state_bytes > 0 &&
       args.state_bytes < impl_->group_agg_layout.record_bytes)) {
    reset_miss();
    return 0;
  }
  // A cached kernel can run on a different worker than the compiler.
  // Reject before the first commit so scalar replay starts at row zero.
  if (impl_->group_agg_uses_two_sum && !ExactF64Sum::CanUseTwoSum()) {
    reset_miss();
    return 0;
  }
  const auto specs =
      span(impl_->group_agg_specs.data(), impl_->group_agg_count);
  auto resolve_fn = [&](Impl::GroupAggVariant v) noexcept -> void* {
    const auto idx = static_cast<size_t>(v);
    if (void* fn = impl_->group_agg_fns[idx].load(std::memory_order_acquire)) {
      return fn;
    }
#ifdef TINYLAMB_HAS_LLVM
    return impl_->EnsureGroupAggVariant(v);
#else
    return nullptr;
#endif
  };
  auto record_exec = [&](Impl::GroupAggVariant v, size_t rows) noexcept {
#ifdef TINYLAMB_HAS_LLVM
    const auto idx = static_cast<size_t>(v);
    if (impl_->group_agg_jits[idx]) {
      impl_->group_agg_jits[idx]->RecordExecution(rows);
    }
#else
    (void)v;
    (void)rows;
#endif
  };
  if (args.dense_keys != nullptr) {
    if (args.gids != nullptr || args.multiplicities != nullptr ||
        (args.dense_span > 0 && args.dense_gids == nullptr)) {
      reset_miss();
      return 0;
    }
    // Clamp `dense_span` at `INT64_MAX` so `uint64_t(key) - uint64_t(base)`
    // cannot wrap `INT64_MIN` into `[0, dense_span)` when `dense_base` sits
    // near `INT64_MAX`.
    const uint64_t max_nonwrap =
        (args.dense_base == std::numeric_limits<int64_t>::min())
            ? UINT64_MAX
            : (static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) -
               static_cast<uint64_t>(args.dense_base)) +
                  1ULL;
    const uint64_t eff_span = std::min<uint64_t>(args.dense_span, max_nonwrap);
    const uint32_t eff_miss_cap =
        (args.miss_rows != nullptr && args.miss_count != nullptr)
            ? args.miss_cap
            : 0U;
    if (impl_->tier == jit_detail::JitCompileTier::kTierD &&
        !CheckGroupAggDenseDisjoint(impl_->group_agg_layout, specs, args,
                                    eff_span, eff_miss_cap)) {
      return 0;
    }
    auto dense_fn = reinterpret_cast<Impl::GroupAggDenseFn>(
        resolve_fn(Impl::GroupAggVariant::kDense));
    if (dense_fn == nullptr) {
      reset_miss();
      return 0;
    }
    reset_miss();
    record_exec(Impl::GroupAggVariant::kDense, args.count);
    const Impl::GroupAggDenseDesc desc{
        .values = args.col_vals,
        .nulls = args.col_nulls,
        .mapping = args.mapping,
        .weights = nullptr,
        .offset = U64(args.offset),
        .flags = 0,
        .dense_keys = args.dense_keys,
        .dense_key_nulls = args.dense_key_nulls,
        .dense_base = args.dense_base,
        .dense_span = eff_span,
        .dense_null_gid = uint64_t{args.dense_null_gid},
        .miss_rows = eff_miss_cap > 0 ? args.miss_rows : nullptr,
        .miss_count = eff_miss_cap > 0 ? args.miss_count : nullptr,
        .miss_cap = uint64_t{eff_miss_cap},
    };
    return static_cast<size_t>(CallJit(dense_fn, args.dense_gids,
                                       U64(args.count), &desc, args.state_buf));
  }
  if (impl_->tier == jit_detail::JitCompileTier::kTierD &&
      !CheckGroupAggDisjoint(impl_->group_agg_layout, specs, args.gids,
                             args.count, args.col_vals, args.col_nulls,
                             args.state_buf, args.mapping, args.offset,
                             args.multiplicities, args.encoding)) {
    return 0;
  }
  const uint64_t pf_flag =
      args.state_bytes > TileSizingOptions::kDefaultL2PerCoreBytes ? 2ULL
                                                                   : 0ULL;
  const uint64_t flags = static_cast<uint64_t>(args.encoding) | pf_flag;
  Impl::GroupAggVariant variant = Impl::GroupAggVariant::kExec;
  if (args.multiplicities != nullptr) {
    variant = Impl::GroupAggVariant::kWeighted;
  } else if (args.gids == nullptr && args.mapping == nullptr &&
             impl_->group_agg_enable_single) {
    variant = Impl::GroupAggVariant::kSingle;
  } else if (args.mapping != nullptr || args.gids == nullptr) {
    variant = Impl::GroupAggVariant::kGen;
  }
  auto fn = reinterpret_cast<Impl::GroupAggFn>(resolve_fn(variant));
  if (fn == nullptr) {
    reset_miss();
    return 0;
  }
  record_exec(variant, args.count);
  const Impl::GroupAggDesc desc{args.col_vals,    args.col_nulls,
                                args.mapping,     args.multiplicities,
                                U64(args.offset), flags};
  const uint64_t done =
      CallJit(fn, args.gids, U64(args.count), &desc, args.state_buf);
  if (variant == Impl::GroupAggVariant::kSingle && done != UINT64_MAX &&
      done < args.count) {
    auto gen_fn = reinterpret_cast<Impl::GroupAggFn>(
        resolve_fn(Impl::GroupAggVariant::kGen));
    if (gen_fn == nullptr) {
      return static_cast<size_t>(done);
    }
    const size_t rem = args.count - static_cast<size_t>(done);
    record_exec(Impl::GroupAggVariant::kGen, rem);
    const Impl::GroupAggDesc gen_desc{
        args.col_vals,       args.col_nulls,          args.mapping,
        args.multiplicities, U64(args.offset + done), flags};
    const uint64_t rem_done =
        CallJit(gen_fn, args.gids, U64(rem), &gen_desc, args.state_buf);
    return rem_done == UINT64_MAX ? SIZE_MAX
                                  : static_cast<size_t>(done + rem_done);
  }
  return static_cast<size_t>(done);
}

const AggStateLayout& JitInt64Kernels::AggLayout() const noexcept {
  static const AggStateLayout kEmpty{};
  return impl_ ? impl_->group_agg_layout : kEmpty;
}

#ifndef TINYLAMB_HAS_LLVM
optional<JitInt64Kernels> JitInt64Kernels::CompileSortStage(
    span<const JitSortKeySpec>) {
  return std::nullopt;
}
optional<JitInt64Kernels> JitInt64Kernels::LookupSortStage(
    span<const JitSortKeySpec>) {
  return std::nullopt;
}
#else
namespace {

string BuildSortColumnCacheKey(span<const JitSortKeySpec> keys,
                               jit_detail::JitCompileTier tier,
                               uint16_t prefer_w) {
  string key = "SC;t=" + Str(tier) +
               ";no=" + (jit_detail::IsJitOptDisabled() ? '1' : '0') +
               ";pw=" + static_cast<char>('0' + PreferWidthCacheTag(prefer_w)) +
               ";";
  key.reserve(keys.size() * 12U + 20U);
  for (const auto& k : keys) {
    key.append(Str(k.kind) + ":" + (k.ascending ? '1' : '0') +
               (k.nulls_first ? '1' : '0') + (k.nullable ? '1' : '0') + ":" +
               std::to_string(k.str_prefix_len) + ';');
  }
  return key;
}

string BuildSortCacheKey(span<const JitSortKeySpec> keys,
                         jit_detail::JitCompileTier tier, uint16_t prefer_w) {
  string key = "SK;t=" + Str(tier) +
               ";no=" + (jit_detail::IsJitOptDisabled() ? '1' : '0') +
               ";pw=" + static_cast<char>('0' + PreferWidthCacheTag(prefer_w)) +
               ";";
  key.reserve(keys.size() * 18U + 20U);
  for (const auto& k : keys) {
    key.append(Str(k.kind) + ":" + (k.ascending ? '1' : '0') +
               (k.nulls_first ? '1' : '0') + (k.nullable ? '1' : '0') + ":" +
               std::to_string(k.str_prefix_len) + ":" +
               std::to_string(k.null_bit_index) + ":" +
               std::to_string(k.row_byte_offset) + ';');
  }
  return key;
}

size_t JitSortStrideBytes(JitSortKeyKind kind) noexcept {
  switch (kind) {
    case JitSortKeyKind::kNull:
      return 0;
    case JitSortKeyKind::kInt64:
    case JitSortKeyKind::kUint64:
    case JitSortKeyKind::kDate:
    case JitSortKeyKind::kTime:
    case JitSortKeyKind::kDouble:
    case JitSortKeyKind::kDec64:
      return 8;
    case JitSortKeyKind::kTimestamp:
    case JitSortKeyKind::kDatetime:
      return sizeof(TimestampValue);
    case JitSortKeyKind::kInterval:
      return sizeof(IntervalValue);
    case JitSortKeyKind::kVarChar:
    case JitSortKeyKind::kBytes:
      return sizeof(StringSlice);
  }
  return 0;
}

Val* EmitSwapBe32(IrUnit& u, Val* v) {
  if constexpr (std::endian::native == std::endian::little) {
    return u.b.CreateCall(u.Intrinsic(llvm::Intrinsic::bswap, {u.i32}), {v});
  }
  return v;
}

Val* EmitSwapBe64(IrUnit& u, Val* v) {
  if constexpr (std::endian::native == std::endian::little) {
    return u.b.CreateCall(u.Intrinsic(llvm::Intrinsic::bswap, {u.i64}), {v});
  }
  return v;
}

void StoreUnaligned(IrUnit& u, Val* val, Val* ptr) {
  auto* st = u.b.CreateStore(val, ptr);
  st->setAlignment(llvm::Align(1));
}

Val* EmitDoubleToSortableU64Ir(IrUnit& u, Val* raw) {
  Val* exp_mask = u.I64(0x7ff0000000000000ULL);
  Val* mant_mask = u.I64(0x000fffffffffffffULL);
  Val* is_nan = u.And(u.Eq(u.And(raw, exp_mask), exp_mask),
                      u.Ne(u.And(raw, mant_mask), u.I64(0)));
  Val* is_neg_zero = u.Eq(raw, u.I64(0x8000000000000000ULL));
  Val* bits = u.Sel(is_neg_zero, u.I64(0), raw);
  Val* is_neg = u.Slt(bits, u.I64(0));
  Val* flip = u.Sel(is_neg, u.I64(~uint64_t{0}), u.I64(uint64_t{1} << 63U));
  return u.Sel(is_nan, u.I64(0), u.Xor(bits, flip));
}

void EmitSortZeroFill(IrUnit& u, Val* dst, size_t off, size_t n, uint8_t byte) {
  size_t pos = 0;
  const uint64_t b64 = byte == 0 ? 0ULL : ~uint64_t{0};
  const uint32_t b32 = byte == 0 ? 0U : ~uint32_t{0};
  const uint16_t b16 = byte == 0 ? uint16_t{0} : ~uint16_t{0};
  while (pos + 8U <= n) {
    StoreUnaligned(u, u.I64(b64),
                   u.b.CreateInBoundsGEP(u.i8, dst, u.I64(off + pos)));
    pos += 8U;
  }
  if (pos + 4U <= n) {
    StoreUnaligned(u, u.I32(b32),
                   u.b.CreateInBoundsGEP(u.i8, dst, u.I64(off + pos)));
    pos += 4U;
  }
  if (pos + 2U <= n) {
    StoreUnaligned(u, u.b.getInt16(b16),
                   u.b.CreateInBoundsGEP(u.i8, dst, u.I64(off + pos)));
    pos += 2U;
  }
  if (pos < n) {
    StoreUnaligned(u, u.b.getInt8(byte),
                   u.b.CreateInBoundsGEP(u.i8, dst, u.I64(off + pos)));
  }
}

struct SortKeyStepState {
  Val* state{nullptr};   // i8 (0 = eq, 1 = less, 2 = greater) when fencing
  Val* row_tb{nullptr};  // i8 (0/1) tie-break flag
};

void EmitSortStore(IrUnit& u, LFn* fn, Val* dst, Val* write_cond, Val* byte_off,
                   Val* val, const std::string& tag) {
  if (dst == nullptr) return;
  auto emit_st = [&] {
    StoreUnaligned(u, val, u.b.CreateInBoundsGEP(u.i8, dst, byte_off));
  };
  if (write_cond == nullptr) {
    emit_st();
    return;
  }
  auto* st_bb = u.BB(fn, tag + ".st");
  auto* cont_bb = u.BB(fn, tag + ".sc");
  u.b.CreateCondBr(write_cond, st_bb, cont_bb);
  u.b.SetInsertPoint(st_bb);
  emit_st();
  u.b.CreateBr(cont_bb);
  u.b.SetInsertPoint(cont_bb);
}

// Compares host-order sortable `val_host` against big-endian bytes at
// `fence + byte_off` branchlessly (0 = eq, 1 = lt, 2 = gt), and optionally
// writes big-endian `val_host` into `dst + byte_off`.
Val* EmitSortPiece8(IrUnit& u, LFn* fn, Val* val, Val* dst, Val* write_cond,
                    Val* fence, Val* byte_off, Val* state,
                    const std::string& tag) {
  EmitSortStore(u, fn, dst, write_cond, byte_off, val, tag);
  if (fence == nullptr) return state;
  Val* fv = u.Load(u.i8, u.b.CreateInBoundsGEP(u.i8, fence, byte_off), 1);
  Val* gt = u.b.CreateICmpUGT(val, fv);
  Val* lt = u.Ult(val, fv);
  Val* cmp =
      u.Sel(lt, u.b.getInt8(1), u.Sel(gt, u.b.getInt8(2), u.b.getInt8(0)));
  return u.Sel(u.Eq(state, u.b.getInt8(0)), cmp, state);
}

Val* EmitSortPiece32(IrUnit& u, LFn* fn, Val* val_host, Val* dst,
                     Val* write_cond, Val* fence, Val* byte_off, Val* state,
                     const std::string& tag) {
  if (dst != nullptr) {
    EmitSortStore(u, fn, dst, write_cond, byte_off, EmitSwapBe32(u, val_host),
                  tag);
  }
  if (fence == nullptr) return state;
  Val* raw_f = u.Load(u.i32, u.b.CreateInBoundsGEP(u.i8, fence, byte_off), 1);
  Val* fv = EmitSwapBe32(u, raw_f);
  Val* gt = u.b.CreateICmpUGT(val_host, fv);
  Val* lt = u.Ult(val_host, fv);
  Val* cmp =
      u.Sel(lt, u.b.getInt8(1), u.Sel(gt, u.b.getInt8(2), u.b.getInt8(0)));
  return u.Sel(u.Eq(state, u.b.getInt8(0)), cmp, state);
}

Val* EmitSortPiece64(IrUnit& u, LFn* fn, Val* val_host, Val* dst,
                     Val* write_cond, Val* fence, Val* byte_off, Val* state,
                     const std::string& tag) {
  if (dst != nullptr) {
    EmitSortStore(u, fn, dst, write_cond, byte_off, EmitSwapBe64(u, val_host),
                  tag);
  }
  if (fence == nullptr) return state;
  Val* raw_f = u.Load(u.i64, u.b.CreateInBoundsGEP(u.i8, fence, byte_off), 1);
  Val* fv = EmitSwapBe64(u, raw_f);
  Val* gt = u.b.CreateICmpUGT(val_host, fv);
  Val* lt = u.Ult(val_host, fv);
  Val* cmp =
      u.Sel(lt, u.b.getInt8(1), u.Sel(gt, u.b.getInt8(2), u.b.getInt8(0)));
  return u.Sel(u.Eq(state, u.b.getInt8(0)), cmp, state);
}

Val* EmitSortPiece32(IrUnit& u, LFn* fn, Val* val_host, Val* dst,
                     Val* write_cond, Val* fence, size_t byte_off, Val* state,
                     const std::string& tag) {
  return EmitSortPiece32(u, fn, val_host, dst, write_cond, fence,
                         u.I64(byte_off), state, tag);
}

Val* EmitSortPiece64(IrUnit& u, LFn* fn, Val* val_host, Val* dst,
                     Val* write_cond, Val* fence, size_t byte_off, Val* state,
                     const std::string& tag) {
  return EmitSortPiece64(u, fn, val_host, dst, write_cond, fence,
                         u.I64(byte_off), state, tag);
}

llvm::StructType* SortKeyEntryType(llvm::LLVMContext& ctx) {
  auto* i8 = llvm::Type::getInt8Ty(ctx);
  auto* i16 = llvm::Type::getInt16Ty(ctx);
  auto* i32 = llvm::Type::getInt32Ty(ctx);
  return llvm::StructType::get(ctx, {i8, i8, i8, i8, i16, i16, i32, i32});
}

llvm::GlobalVariable* EmitSortKeyTable(IrUnit& u,
                                       span<const JitSortKeySpec> keys,
                                       const SortKeyLayout& layout) {
  auto* entry_ty = SortKeyEntryType(*u.ctx);
  auto* i8 = u.i8;
  auto* i16 = llvm::Type::getInt16Ty(*u.ctx);
  auto* i32 = u.i32;
  std::vector<llvm::Constant*> elems;
  elems.reserve(keys.size());
  for (size_t k = 0; k < keys.size(); ++k) {
    const JitSortKeySpec& s = keys[k];
    const uint8_t flags = static_cast<uint8_t>((s.ascending ? 1U : 0U) |
                                               (s.nulls_first ? 2U : 0U) |
                                               (s.nullable ? 4U : 0U));
    const uint8_t payload =
        static_cast<uint8_t>(SortKeyPayloadBytes(s.kind, s.str_prefix_len));
    const uint8_t stride = static_cast<uint8_t>(JitSortStrideBytes(s.kind));
    elems.push_back(llvm::ConstantStruct::get(
        entry_ty,
        {llvm::ConstantInt::get(i8, static_cast<uint8_t>(s.kind)),
         llvm::ConstantInt::get(i8, flags), llvm::ConstantInt::get(i8, payload),
         llvm::ConstantInt::get(i8, stride),
         llvm::ConstantInt::get(i16, s.null_bit_index),
         llvm::ConstantInt::get(i16, 0),
         llvm::ConstantInt::get(i32, s.row_byte_offset),
         llvm::ConstantInt::get(i32,
                                static_cast<uint32_t>(layout.offsets[k]))}));
  }
  auto* arr_ty = llvm::ArrayType::get(entry_ty, keys.size());
  auto* init = llvm::ConstantArray::get(arr_ty, elems);
  auto* gv = new llvm::GlobalVariable(*u.mod, arr_ty, /*isConstant=*/true,
                                      llvm::GlobalValue::PrivateLinkage, init,
                                      "tinylamb_sort_keys");
  gv->setUnnamedAddr(llvm::GlobalValue::UnnamedAddr::Global);
  gv->setAlignment(llvm::Align(4));
  return gv;
}

SortKeyStepState EmitEncodeOneSortKeyDynamicIr(
    IrUnit& u, LFn* fn, Val* kind, Val* asc, Val* nf, Val* nullable,
    Val* payload_bytes, Val* key_off, Val* cell_ptr, Val* is_null, Val* dst,
    Val* write_cond, Val* fence, Val* state, Val* row_tb, bool compute_tb) {
  using enum JitSortKeyKind;
  Val* is_var = u.Or(u.Eq(kind, u.b.getInt8(static_cast<uint8_t>(kVarChar))),
                     u.Eq(kind, u.b.getInt8(static_cast<uint8_t>(kBytes))));
  Val* null_tag = u.Sel(nf, u.b.getInt8(0), u.b.getInt8(2));
  auto* tag_bb = u.BB(fn, "dk.tag");
  auto* after_tag_bb = u.BB(fn, "dk.atag");
  auto* entry_bb = u.b.GetInsertBlock();
  u.b.CreateCondBr(nullable, tag_bb, after_tag_bb);
  u.b.SetInsertPoint(tag_bb);
  Val* tag_v = u.Sel(is_null, null_tag, u.b.getInt8(1));
  Val* tag_st = EmitSortPiece8(u, fn, tag_v, dst, write_cond, fence, key_off,
                               state, "dk.nt");
  Val* next_p_off = u.Add(key_off, u.I64(1));
  auto* tag_end = u.b.GetInsertBlock();
  u.b.CreateBr(after_tag_bb);
  u.b.SetInsertPoint(after_tag_bb);
  Val* p_off = u.Phi2(u.i64, key_off, entry_bb, next_p_off, tag_end);
  state =
      fence != nullptr ? u.Phi2(u.i8, state, entry_bb, tag_st, tag_end) : state;

  auto* null_bb = u.BB(fn, "dk.null");
  auto* val_bb = u.BB(fn, "dk.val");
  auto* join_bb = u.BB(fn, "dk.join");
  u.b.CreateCondBr(is_null, null_bb, val_bb);

  u.b.SetInsertPoint(null_bb);
  Val* null_pad =
      u.Sel(u.And(is_var, u.Not(asc)), u.b.getInt8(0xff), u.b.getInt8(0x00));
  Val* null_st = state;
  {
    vector<Val*> init_vals;
    if (fence != nullptr) init_vals.push_back(null_st);
    auto nres = u.ForLoop(
        fn, u.I64(0), payload_bytes, u.I64(1), init_vals, nullptr, "dk.np",
        [&](Val* b, const vector<llvm::PHINode*>& phis) -> vector<Val*> {
          Val* cur_st = fence != nullptr ? phis[0] : nullptr;
          Val* ns = EmitSortPiece8(u, fn, null_pad, dst, write_cond, fence,
                                   u.Add(p_off, b), cur_st, "dk.npb");
          return fence != nullptr ? vector<Val*>{ns} : vector<Val*>{};
        },
        /*nuw_step=*/true);
    if (fence != nullptr) null_st = nres[0];
  }
  auto* null_end = u.b.GetInsertBlock();
  u.b.CreateBr(join_bb);

  u.b.SetInsertPoint(val_bb);
  constexpr uint64_t kSign64 = uint64_t{1} << 63U;
  Val* inv64 = u.Sel(asc, u.I64(0), u.I64(~uint64_t{0}));
  Val* inv32 = u.Sel(asc, u.I32(0), u.I32(~uint32_t{0}));
  auto* sw_done = u.BB(fn, "dk.swd");
  auto* s64_bb = u.BB(fn, "dk.s64");
  auto* u64_bb = u.BB(fn, "dk.u64");
  auto* dbl_bb = u.BB(fn, "dk.dbl");
  auto* ts_bb = u.BB(fn, "dk.ts");
  auto* iv_bb = u.BB(fn, "dk.iv");
  auto* var_bb = u.BB(fn, "dk.var");
  auto* sw = u.b.CreateSwitch(kind, sw_done, 11);
  sw->addCase(u.b.getInt8(static_cast<uint8_t>(kInt64)), s64_bb);
  sw->addCase(u.b.getInt8(static_cast<uint8_t>(kDate)), s64_bb);
  sw->addCase(u.b.getInt8(static_cast<uint8_t>(kTime)), s64_bb);
  sw->addCase(u.b.getInt8(static_cast<uint8_t>(kDec64)), s64_bb);
  sw->addCase(u.b.getInt8(static_cast<uint8_t>(kUint64)), u64_bb);
  sw->addCase(u.b.getInt8(static_cast<uint8_t>(kDouble)), dbl_bb);
  sw->addCase(u.b.getInt8(static_cast<uint8_t>(kTimestamp)), ts_bb);
  sw->addCase(u.b.getInt8(static_cast<uint8_t>(kDatetime)), ts_bb);
  sw->addCase(u.b.getInt8(static_cast<uint8_t>(kInterval)), iv_bb);
  sw->addCase(u.b.getInt8(static_cast<uint8_t>(kVarChar)), var_bb);
  sw->addCase(u.b.getInt8(static_cast<uint8_t>(kBytes)), var_bb);

  auto* sw_st_phi = fence != nullptr
                        ? llvm::PHINode::Create(u.i8, 7, "dk.sst", sw_done)
                        : nullptr;
  auto* sw_tb_phi = llvm::PHINode::Create(u.i8, 7, "dk.stb", sw_done);
  auto finish_case = [&](Val* cst, Val* ctb) {
    auto* cur = u.b.GetInsertBlock();
    if (sw_st_phi != nullptr) sw_st_phi->addIncoming(cst, cur);
    sw_tb_phi->addIncoming(ctb, cur);
    u.b.CreateBr(sw_done);
  };
  if (sw_st_phi != nullptr) sw_st_phi->addIncoming(state, val_bb);
  sw_tb_phi->addIncoming(row_tb, val_bb);

  u.b.SetInsertPoint(s64_bb);
  {
    Val* v = u.Load(u.i64, cell_ptr, 1);
    Val* st = EmitSortPiece64(u, fn, u.Xor(u.Xor(v, u.I64(kSign64)), inv64),
                              dst, write_cond, fence, p_off, state, "dk.s64");
    finish_case(st, row_tb);
  }
  u.b.SetInsertPoint(u64_bb);
  {
    Val* v = u.Load(u.i64, cell_ptr, 1);
    Val* st = EmitSortPiece64(u, fn, u.Xor(v, inv64), dst, write_cond, fence,
                              p_off, state, "dk.u64");
    finish_case(st, row_tb);
  }
  u.b.SetInsertPoint(dbl_bb);
  {
    Val* raw = u.Load(u.i64, cell_ptr, 1);
    Val* st =
        EmitSortPiece64(u, fn, u.Xor(EmitDoubleToSortableU64Ir(u, raw), inv64),
                        dst, write_cond, fence, p_off, state, "dk.dbl");
    finish_case(st, row_tb);
  }
  u.b.SetInsertPoint(ts_bb);
  {
    Val* sec = u.Load(u.i64, cell_ptr, 1);
    Val* ns = u.Load(u.i32, u.b.CreateInBoundsGEP(u.i8, cell_ptr, u.I64(8)), 1);
    Val* st = EmitSortPiece64(u, fn, u.Xor(u.Xor(sec, u.I64(kSign64)), inv64),
                              dst, write_cond, fence, p_off, state, "dk.ts");
    st = EmitSortPiece32(u, fn, u.Xor(ns, inv32), dst, write_cond, fence,
                         u.Add(p_off, u.I64(8)), st, "dk.tn");
    finish_case(st, row_tb);
  }
  u.b.SetInsertPoint(iv_bb);
  {
    Val* mo = u.Load(u.i64, cell_ptr, 1);
    Val* dy = u.Load(u.i64, u.b.CreateInBoundsGEP(u.i8, cell_ptr, u.I64(8)), 1);
    Val* ns =
        u.Load(u.i64, u.b.CreateInBoundsGEP(u.i8, cell_ptr, u.I64(16)), 1);
    Val* st = EmitSortPiece64(u, fn, u.Xor(u.Xor(mo, u.I64(kSign64)), inv64),
                              dst, write_cond, fence, p_off, state, "dk.im");
    st =
        EmitSortPiece64(u, fn, u.Xor(u.Xor(dy, u.I64(kSign64)), inv64), dst,
                        write_cond, fence, u.Add(p_off, u.I64(8)), st, "dk.id");
    st = EmitSortPiece64(u, fn, u.Xor(u.Xor(ns, u.I64(kSign64)), inv64), dst,
                         write_cond, fence, u.Add(p_off, u.I64(16)), st,
                         "dk.in");
    finish_case(st, row_tb);
  }
  u.b.SetInsertPoint(var_bb);
  {
    Val* len = u.Load(u.i32, cell_ptr, 1);
    Val* is_inline = u.Ule(len, u.I32(StringSlice::kInlineLimit));
    Val* inline_ptr = u.b.CreateInBoundsGEP(u.i8, cell_ptr, u.I64(4));
    Val* heap_ptr = u.IfElse(
        is_inline, "dk.sp", [&] { return inline_ptr; },
        [&] {
          return u.Load(u.ptr, u.b.CreateInBoundsGEP(u.i8, cell_ptr, u.I64(8)),
                        1);
        });
    Val* v_tb = row_tb;
    if (compute_tb) {
      Val* p32 = u.b.CreateTrunc(payload_bytes, u.i32);
      v_tb = u.Or(v_tb, u.Z8(u.b.CreateICmpUGT(len, p32)));
    }
    vector<Val*> init_vals{v_tb};
    if (fence != nullptr) init_vals.push_back(state);
    auto sres = u.ForLoop(
        fn, u.I64(0), payload_bytes, u.I64(1), init_vals, nullptr, "dk.sl",
        [&](Val* b, const vector<llvm::PHINode*>& phis) -> vector<Val*> {
          Val* cur_tb = phis[0];
          Val* cur_st = fence != nullptr ? phis[1] : nullptr;
          Val* b32 = u.b.CreateTrunc(b, u.i32);
          Val* in_range = u.Ult(b32, len);
          Val* ch = u.IfElse(
              in_range, "dk.sb",
              [&] {
                return u.Load(u.i8, u.b.CreateInBoundsGEP(u.i8, heap_ptr, b),
                              1);
              },
              [&] { return u.b.getInt8(0); });
          if (compute_tb) {
            cur_tb =
                u.Or(cur_tb, u.Z8(u.And(in_range, u.Eq(ch, u.b.getInt8(0)))));
          }
          Val* enc = u.Sel(asc, ch, u.Xor(ch, u.b.getInt8(0xff)));
          Val* next_st = EmitSortPiece8(u, fn, enc, dst, write_cond, fence,
                                        u.Add(p_off, b), cur_st, "dk.sw");
          return fence != nullptr ? vector<Val*>{cur_tb, next_st}
                                  : vector<Val*>{cur_tb};
        },
        /*nuw_step=*/true);
    finish_case(fence != nullptr ? sres[1] : nullptr, sres[0]);
  }
  u.b.SetInsertPoint(sw_done);
  Val* val_st = sw_st_phi != nullptr ? static_cast<Val*>(sw_st_phi) : state;
  Val* val_tb = sw_tb_phi;
  auto* val_end = u.b.GetInsertBlock();
  u.b.CreateBr(join_bb);

  u.b.SetInsertPoint(join_bb);
  Val* out_st = fence != nullptr
                    ? u.Phi2(u.i8, null_st, null_end, val_st, val_end)
                    : state;
  Val* out_tb = u.Phi2(u.i8, row_tb, null_end, val_tb, val_end);
  return {out_st, out_tb};
}

LFn* EmitSortEncKeyHelper(IrUnit& u) {
  // Packs (key_off:16 | payload:8 | kind:8 | flags:8 | is_null:1 | compute_tb:1
  // | row_tb:1 | state:2) into i64 %3; returns (state:8 | tb:8).
  // Keeping this helper out-of-line for >3-key loops prevents outer-loop state
  // (col_vals/col_nulls/selection/const_mask/out_rows/out_n) from colliding
  // with inner switch/byte-loop registers and spilling to (%rsp).
  LFn* fn = u.CreateFn(u.i64, {u.ptr, u.ptr, u.ptr, u.i64},
                       "tinylamb_sort_enc_key", LFn::PrivateLinkage,
                       /*noalias=*/{}, /*readonly=*/{1, 2}, /*writeonly=*/{0},
                       /*nocapture=*/{0, 1, 2});
  fn->addFnAttr(llvm::Attribute::NoUnwind);
  fn->addFnAttr(llvm::Attribute::WillReturn);
  fn->addFnAttr(llvm::Attribute::NoInline);
  auto* it = fn->arg_begin();
  Val *dst = it++, *fence = it++, *cell_ptr = it++, *packed = it++;
  u.Entry(fn);
  auto* null_ptr =
      llvm::ConstantPointerNull::get(llvm::cast<llvm::PointerType>(u.ptr));
  Val* key_off = u.And(packed, u.I64(0xffff));
  Val* payload_bytes = u.And(u.LShr(packed, u.I64(16)), u.I64(0xff));
  Val* kind = u.b.CreateTrunc(u.LShr(packed, u.I64(24)), u.i8);
  Val* flags = u.b.CreateTrunc(u.LShr(packed, u.I64(32)), u.i8);
  Val* asc = u.Ne(u.And(flags, u.b.getInt8(1)), u.b.getInt8(0));
  Val* nf = u.Ne(u.And(flags, u.b.getInt8(2)), u.b.getInt8(0));
  Val* nullable = u.Ne(u.And(flags, u.b.getInt8(4)), u.b.getInt8(0));
  Val* is_null = u.Ne(u.And(u.LShr(packed, u.I64(40)), u.I64(1)), u.I64(0));
  Val* compute_tb = u.Ne(u.And(u.LShr(packed, u.I64(41)), u.I64(1)), u.I64(0));
  Val* row_tb =
      u.b.CreateTrunc(u.And(u.LShr(packed, u.I64(42)), u.I64(1)), u.i8);
  Val* state =
      u.b.CreateTrunc(u.And(u.LShr(packed, u.I64(43)), u.I64(3)), u.i8);
  Val* has_dst = u.Ne(dst, null_ptr);
  Val* has_fence = u.Ne(fence, null_ptr);
  auto* f_bb = u.BB(fn, "eh.f");
  auto* nf_bb = u.BB(fn, "eh.nf");
  u.b.CreateCondBr(has_fence, f_bb, nf_bb);

  u.b.SetInsertPoint(f_bb);
  {
    auto step = EmitEncodeOneSortKeyDynamicIr(
        u, fn, kind, asc, nf, nullable, payload_bytes, key_off, cell_ptr,
        is_null, dst, has_dst, fence, state, row_tb, true);
    Val* ret = u.Or(u.Z64(step.state), u.Shl(u.Z64(step.row_tb), u.I64(8)));
    Ret(u, ret);
  }
  u.b.SetInsertPoint(nf_bb);
  {
    auto* tb_bb = u.BB(fn, "eh.nfb");
    auto* ntb_bb = u.BB(fn, "eh.nfc");
    u.b.CreateCondBr(compute_tb, tb_bb, ntb_bb);
    u.b.SetInsertPoint(tb_bb);
    {
      auto step = EmitEncodeOneSortKeyDynamicIr(
          u, fn, kind, asc, nf, nullable, payload_bytes, key_off, cell_ptr,
          is_null, dst, nullptr, nullptr, nullptr, row_tb, true);
      Ret(u, u.Shl(u.Z64(step.row_tb), u.I64(8)));
    }
    u.b.SetInsertPoint(ntb_bb);
    {
      (void)EmitEncodeOneSortKeyDynamicIr(
          u, fn, kind, asc, nf, nullable, payload_bytes, key_off, cell_ptr,
          is_null, dst, nullptr, nullptr, nullptr, row_tb, false);
      Ret(u, u.Shl(u.Z64(row_tb), u.I64(8)));
    }
  }
  return fn;
}

pair<Val*, Val*> EmitResolveColCellDynamicIr(IrUnit& u, LFn* fn, Val* k,
                                             Val* kind, Val* nullable,
                                             Val* stride, Val* desc,
                                             size_t const_mask_off, Val* phys64,
                                             Val* row_null) {
  auto* null_ptr =
      llvm::ConstantPointerNull::get(llvm::cast<llvm::PointerType>(u.ptr));
  Val* col_vals_arr = u.Load(u.ptr, desc, 8);
  Val* col_nulls_arr =
      u.Load(u.ptr, u.b.CreateInBoundsGEP(u.i8, desc, u.I64(8)), 8);
  Val* const_mask = u.Load(
      u.i64, u.b.CreateInBoundsGEP(u.i8, desc, u.I64(const_mask_off)), 8);
  Val* const_null_mask = u.Load(
      u.i64, u.b.CreateInBoundsGEP(u.i8, desc, u.I64(const_mask_off + 8U)), 8);
  Val* is_knull =
      u.Eq(kind, u.b.getInt8(static_cast<uint8_t>(JitSortKeyKind::kNull)));
  Val* bit = u.Shl(u.I64(1), k);
  Val* is_const = u.Ne(u.And(const_mask, bit), u.I64(0));
  Val* is_const_null = u.Ne(u.And(const_null_mask, bit), u.I64(0));
  Val* has_nulls = u.Ne(col_nulls_arr, null_ptr);
  Val* flat_null = u.IfElse(
      u.Or(is_knull,
           u.Or(row_null, u.Or(is_const, u.Not(u.And(nullable, has_nulls))))),
      "drc.fn", [&] { return u.b.getFalse(); },
      [&] {
        Val* bm = u.LoadAt(u.ptr, col_nulls_arr, k, 8);
        return u.IfElse(
            u.Eq(bm, null_ptr), "drc.bm", [&] { return u.b.getFalse(); },
            [&] {
              Val* word = u.LoadAt(u.i64, bm, u.LShr(phys64, u.I64(6)), 8);
              Val* mask = u.Shl(u.I64(1), u.And(phys64, u.I64(63)));
              return u.Ne(u.And(word, mask), u.I64(0));
            });
      });
  Val* col_null =
      u.Or(is_knull, u.Or(row_null, u.Sel(is_const, is_const_null,
                                          u.And(nullable, flat_null))));
  Val* cell = u.IfElse(
      is_knull, "drc.c", [&] { return static_cast<Val*>(null_ptr); },
      [&] {
        Val* base = u.LoadAt(u.ptr, col_vals_arr, k, 8);
        Val* idx_off =
            u.Sel(u.Or(is_const, col_null), u.I64(0), u.Mul(phys64, stride));
        return static_cast<Val*>(u.b.CreateGEP(u.i8, base, idx_off));
      });
  (void)fn;
  return {cell, col_null};
}

// Encodes key `k` at `base_off` (and compares against `fence` when non-null).
// Never dereferences `cell_ptr` when `is_null` is true.
SortKeyStepState EmitEncodeOneSortKeyIr(IrUnit& u, LFn* fn, size_t k,
                                        const JitSortKeySpec& spec,
                                        size_t base_off, Val* cell_ptr,
                                        Val* is_null, Val* dst, Val* write_cond,
                                        Val* fence, Val* state, Val* row_tb,
                                        bool compute_tb) {
  using enum JitSortKeyKind;
  static_assert(offsetof(TimestampValue, seconds) == 0 &&
                offsetof(TimestampValue, nanos) == 8 &&
                sizeof(TimestampValue) == 16);
  static_assert(offsetof(IntervalValue, months) == 0 &&
                offsetof(IntervalValue, days) == 8 &&
                offsetof(IntervalValue, nanos) == 16 &&
                sizeof(IntervalValue) == 24);
  static_assert(offsetof(StringSlice, length) == 0 &&
                offsetof(StringSlice, prefix) == 4 &&
                offsetof(StringSlice, tail) == 8 && sizeof(StringSlice) == 16);
  const std::string pfx = "sk" + std::to_string(k);
  const uint8_t null_tag = spec.nulls_first ? uint8_t{0} : uint8_t{2};
  const size_t payload_bytes =
      SortKeyPayloadBytes(spec.kind, spec.str_prefix_len);
  const size_t p_off = base_off + (spec.nullable ? size_t{1} : size_t{0});
  const bool is_var = spec.kind == kVarChar || spec.kind == kBytes;

  if (spec.kind == kNull) {
    if (spec.nullable) {
      state = EmitSortPiece8(u, fn, u.b.getInt8(null_tag), dst, write_cond,
                             fence, u.I64(base_off), state, pfx + ".nt");
    }
    return {state, row_tb};
  }
  if (spec.nullable) {
    Val* tag_v = u.Sel(is_null, u.b.getInt8(null_tag), u.b.getInt8(1));
    state = EmitSortPiece8(u, fn, tag_v, dst, write_cond, fence,
                           u.I64(base_off), state, pfx + ".nt");
  }
  if (payload_bytes == 0) {
    if (is_var && compute_tb) {
      Val* nonnull_tb = u.IfElse(
          is_null, pfx + ".nntb", [&] { return row_tb; },
          [&] {
            Val* len = u.Load(u.i32, cell_ptr, 1);
            return u.Or(row_tb, u.Z8(u.Ne(len, u.I32(0))));
          });
      return {state, nonnull_tb};
    }
    return {state, row_tb};
  }

  auto* null_bb = u.BB(fn, pfx + ".null");
  auto* val_bb = u.BB(fn, pfx + ".val");
  auto* join_bb = u.BB(fn, pfx + ".join");
  u.b.CreateCondBr(is_null, null_bb, val_bb);

  u.b.SetInsertPoint(null_bb);
  const uint8_t null_pad = (is_var && !spec.ascending) ? 0xff : 0x00;
  Val* null_st = state;
  if (!spec.nullable && fence != nullptr) {
    if (payload_bytes == 8U) {
      null_st = EmitSortPiece64(
          u, fn, u.I64(null_pad == 0 ? 0ULL : ~uint64_t{0}), dst, write_cond,
          fence, p_off, null_st, pfx + ".np64");
    } else {
      auto np_res = u.ForLoop(
          fn, u.I64(0), u.I64(payload_bytes), u.I64(1), {null_st}, nullptr,
          pfx + ".np",
          [&](Val* b, const vector<llvm::PHINode*>& phis) -> vector<Val*> {
            Val* off = u.Add(u.I64(p_off), b);
            return {EmitSortPiece8(u, fn, u.b.getInt8(null_pad), dst,
                                   write_cond, fence, off, phis[0],
                                   pfx + ".npb")};
          },
          /*nuw_step=*/true);
      null_st = np_res[0];
    }
  } else if (dst != nullptr) {
    if (write_cond == nullptr) {
      EmitSortZeroFill(u, dst, p_off, payload_bytes, null_pad);
    } else {
      auto* z_bb = u.BB(fn, pfx + ".nz");
      auto* zd_bb = u.BB(fn, pfx + ".nzd");
      u.b.CreateCondBr(write_cond, z_bb, zd_bb);
      u.b.SetInsertPoint(z_bb);
      EmitSortZeroFill(u, dst, p_off, payload_bytes, null_pad);
      u.b.CreateBr(zd_bb);
      u.b.SetInsertPoint(zd_bb);
    }
  }
  auto* null_end = u.b.GetInsertBlock();
  u.b.CreateBr(join_bb);

  u.b.SetInsertPoint(val_bb);
  Val* val_st = state;
  Val* val_tb = row_tb;
  constexpr uint64_t kSign64 = uint64_t{1} << 63U;
  Val* inv64 = u.I64(spec.ascending ? uint64_t{0} : ~uint64_t{0});
  Val* inv32 = u.I32(spec.ascending ? uint32_t{0} : ~uint32_t{0});
  switch (spec.kind) {
    case kNull:
      break;
    case kInt64:
    case kDate:
    case kTime:
    case kDec64: {
      Val* v = u.Load(u.i64, cell_ptr, 1);
      Val* norm = u.Xor(u.Xor(v, u.I64(kSign64)), inv64);
      val_st = EmitSortPiece64(u, fn, norm, dst, write_cond, fence, p_off,
                               val_st, pfx);
      break;
    }
    case kUint64: {
      Val* v = u.Load(u.i64, cell_ptr, 1);
      Val* norm = u.Xor(v, inv64);
      val_st = EmitSortPiece64(u, fn, norm, dst, write_cond, fence, p_off,
                               val_st, pfx);
      break;
    }
    case kDouble: {
      Val* raw = u.Load(u.i64, cell_ptr, 1);
      Val* norm = u.Xor(EmitDoubleToSortableU64Ir(u, raw), inv64);
      val_st = EmitSortPiece64(u, fn, norm, dst, write_cond, fence, p_off,
                               val_st, pfx);
      break;
    }
    case kTimestamp:
    case kDatetime: {
      Val* sec = u.Load(u.i64, cell_ptr, 1);
      Val* ns =
          u.Load(u.i32, u.b.CreateInBoundsGEP(u.i8, cell_ptr, u.I64(8)), 1);
      Val* nsec = u.Xor(u.Xor(sec, u.I64(kSign64)), inv64);
      Val* nns = u.Xor(ns, inv32);
      val_st = EmitSortPiece64(u, fn, nsec, dst, write_cond, fence, p_off,
                               val_st, pfx + ".s");
      val_st = EmitSortPiece32(u, fn, nns, dst, write_cond, fence, p_off + 8U,
                               val_st, pfx + ".n");
      break;
    }
    case kInterval: {
      Val* mo = u.Load(u.i64, cell_ptr, 1);
      Val* dy =
          u.Load(u.i64, u.b.CreateInBoundsGEP(u.i8, cell_ptr, u.I64(8)), 1);
      Val* ns =
          u.Load(u.i64, u.b.CreateInBoundsGEP(u.i8, cell_ptr, u.I64(16)), 1);
      val_st =
          EmitSortPiece64(u, fn, u.Xor(u.Xor(mo, u.I64(kSign64)), inv64), dst,
                          write_cond, fence, p_off, val_st, pfx + ".m");
      val_st =
          EmitSortPiece64(u, fn, u.Xor(u.Xor(dy, u.I64(kSign64)), inv64), dst,
                          write_cond, fence, p_off + 8U, val_st, pfx + ".d");
      val_st =
          EmitSortPiece64(u, fn, u.Xor(u.Xor(ns, u.I64(kSign64)), inv64), dst,
                          write_cond, fence, p_off + 16U, val_st, pfx + ".n");
      break;
    }
    case kVarChar:
    case kBytes: {
      Val* len = u.Load(u.i32, cell_ptr, 1);
      Val* is_inline = u.Ule(len, u.I32(StringSlice::kInlineLimit));
      Val* inline_ptr = u.b.CreateInBoundsGEP(u.i8, cell_ptr, u.I64(4));
      Val* heap_ptr = u.IfElse(
          is_inline, pfx + ".sp", [&] { return inline_ptr; },
          [&] {
            return u.Load(u.ptr,
                          u.b.CreateInBoundsGEP(u.i8, cell_ptr, u.I64(8)), 1);
          });
      if (compute_tb) {
        Val* trunc =
            u.b.CreateICmpUGT(len, u.I32(static_cast<uint32_t>(payload_bytes)));
        val_tb = u.Or(val_tb, u.Z8(trunc));
      }
      // Compact byte loop avoids unrolling 16 nested compare/tiebreak diamonds
      // and eliminates per-byte boolean (%rsp) spills under Tier A/B.
      vector<Val*> init_vals{val_tb};
      if (fence != nullptr) init_vals.push_back(val_st);
      auto sres = u.ForLoop(
          fn, u.I64(0), u.I64(payload_bytes), u.I64(1), init_vals, nullptr,
          pfx + ".sl",
          [&](Val* b, const vector<llvm::PHINode*>& phis) -> vector<Val*> {
            Val* cur_tb = phis[0];
            Val* cur_st = fence != nullptr ? phis[1] : nullptr;
            Val* b32 = u.b.CreateTrunc(b, u.i32);
            Val* in_range = u.Ult(b32, len);
            Val* ch = nullptr;
            if (payload_bytes <= StringSlice::kInlineLimit) {
              // Both inline (zero-padded 12B tail) and pointer (len >= 13)
              // guarantee bytes [0, 12) are readable without branching.
              ch = u.Load(u.i8, u.b.CreateInBoundsGEP(u.i8, heap_ptr, b), 1);
            } else {
              ch = u.IfElse(
                  in_range, pfx + ".sb",
                  [&] {
                    return u.Load(u.i8,
                                  u.b.CreateInBoundsGEP(u.i8, heap_ptr, b), 1);
                  },
                  [&] { return u.b.getInt8(0); });
            }
            if (compute_tb) {
              Val* is_nul = u.And(in_range, u.Eq(ch, u.b.getInt8(0)));
              cur_tb = u.Or(cur_tb, u.Z8(is_nul));
            }
            Val* enc = spec.ascending ? ch : u.Xor(ch, u.b.getInt8(0xff));
            Val* next_st =
                EmitSortPiece8(u, fn, enc, dst, write_cond, fence,
                               u.Add(u.I64(p_off), b), cur_st, pfx + ".sw");
            return fence != nullptr ? vector<Val*>{cur_tb, next_st}
                                    : vector<Val*>{cur_tb};
          },
          /*nuw_step=*/true);
      val_tb = sres[0];
      if (fence != nullptr) val_st = sres[1];
      break;
    }
  }
  auto* val_end = u.b.GetInsertBlock();
  u.b.CreateBr(join_bb);

  u.b.SetInsertPoint(join_bb);
  Val* out_st = fence != nullptr
                    ? u.Phi2(u.i8, null_st, null_end, val_st, val_end)
                    : state;
  Val* out_tb = u.Phi2(u.i8, row_tb, null_end, val_tb, val_end);
  return {out_st, out_tb};
}

pair<Val*, Val*> EmitResolveColCellIr(
    IrUnit& u, LFn* fn, size_t k, const JitSortKeySpec& spec, Val* col_vals_arr,
    Val* col_nulls_arr, Val* hoisted_val, Val* hoisted_null, Val* has_nulls_arr,
    Val* const_mask, Val* const_null_mask, Val* phys64, Val* row_null) {
  auto* null_ptr =
      llvm::ConstantPointerNull::get(llvm::cast<llvm::PointerType>(u.ptr));
  if (spec.kind == JitSortKeyKind::kNull) {
    return {null_ptr, u.b.getTrue()};
  }
  const std::string pfx = "rc" + std::to_string(k);
  Val* bit = u.I64(uint64_t{1} << k);
  Val* is_const = u.Ne(u.And(const_mask, bit), u.I64(0));
  Val* is_const_null = u.Ne(u.And(const_null_mask, bit), u.I64(0));
  Val* base = hoisted_val != nullptr
                  ? hoisted_val
                  : u.LoadAt(u.ptr, col_vals_arr, u.I64(k), 8);
  Val* col_null = nullptr;
  if (spec.nullable) {
    Val* flat_null = u.IfElse(
        u.Or(row_null, u.Or(is_const, u.Not(has_nulls_arr))), pfx + ".fn",
        [&] { return u.b.getFalse(); },
        [&] {
          Val* bm = hoisted_null != nullptr
                        ? hoisted_null
                        : u.LoadAt(u.ptr, col_nulls_arr, u.I64(k), 8);
          return u.IfElse(
              u.Eq(bm, null_ptr), pfx + ".bm", [&] { return u.b.getFalse(); },
              [&] {
                Val* word = u.LoadAt(u.i64, bm, u.LShr(phys64, u.I64(6)), 8);
                Val* mask = u.Shl(u.I64(1), u.And(phys64, u.I64(63)));
                return u.Ne(u.And(word, mask), u.I64(0));
              });
        });
    col_null = u.Or(row_null, u.Sel(is_const, is_const_null, flat_null));
  } else {
    col_null = u.Or(row_null, u.And(is_const, is_const_null));
  }
  Val* stride = u.I64(JitSortStrideBytes(spec.kind));
  Val* idx_off =
      u.Sel(u.Or(is_const, col_null), u.I64(0), u.Mul(phys64, stride));
  Val* cell = u.b.CreateGEP(u.i8, base, idx_off);
  (void)fn;
  return {cell, col_null};
}

}  // namespace

bool CodegenBuilder::EmitSortStage(span<const JitSortKeySpec> keys,
                                   const SortKeyLayout& layout,
                                   int only_variant) {
  if (!layout.Valid() || keys.size() != layout.key_count) {
    return false;
  }
  const bool need_key_loop = keys.size() > 3U && only_variant != 3;
  const bool use_key_loop = keys.size() > 3U;
  llvm::GlobalVariable* key_table =
      need_key_loop ? EmitSortKeyTable(u, keys, layout) : nullptr;
  auto* entry_ty = need_key_loop ? SortKeyEntryType(*u.ctx) : nullptr;
  LFn* enc_helper = need_key_loop ? EmitSortEncKeyHelper(u) : nullptr;
  auto call_enc_helper = [&](Val* dst, Val* fence, Val* cell, Val* key_off,
                             Val* payload, Val* kind, Val* flags, Val* is_null,
                             Val* row_tb, Val* state) -> SortKeyStepState {
    Val* packed = u.Or(key_off, u.Shl(payload, u.I64(16)));
    packed = u.Or(packed, u.Shl(u.Z64(kind), u.I64(24)));
    packed = u.Or(packed, u.Shl(u.Z64(flags), u.I64(32)));
    packed = u.Or(packed, u.Shl(u.Z64(is_null), u.I64(40)));
    if (layout.has_variable_len) {
      packed = u.Or(packed, u.I64(uint64_t{1} << 41U));
    }
    packed = u.Or(packed, u.Shl(u.Z64(row_tb), u.I64(42)));
    if (state != nullptr) {
      packed = u.Or(packed, u.Shl(u.Z64(state), u.I64(43)));
    }
    Val* res = u.b.CreateCall(enc_helper, {dst, fence, cell, packed});
    Val* out_st =
        state != nullptr
            ? static_cast<Val*>(u.b.CreateTrunc(u.And(res, u.I64(0xff)), u.i8))
            : nullptr;
    Val* out_tb = u.b.CreateTrunc(u.And(u.LShr(res, u.I64(8)), u.I64(1)), u.i8);
    return {out_st, out_tb};
  };
  auto load_entry = [&](Val* k) {
    struct EntryVals {
      Val* kind;
      Val* flags;
      Val* nullable;
      Val* payload;
      Val* stride;
      Val* null_bit_idx;
      Val* row_off;
      Val* key_off;
    };
    Val* ep = u.b.CreateInBoundsGEP(entry_ty, key_table, k);
    Val* kind = u.Load(u.i8, u.b.CreateStructGEP(entry_ty, ep, 0), 1);
    Val* flags = u.Load(u.i8, u.b.CreateStructGEP(entry_ty, ep, 1), 1);
    Val* payload = u.Z64(u.Load(u.i8, u.b.CreateStructGEP(entry_ty, ep, 2), 1));
    Val* stride = u.Z64(u.Load(u.i8, u.b.CreateStructGEP(entry_ty, ep, 3), 1));
    Val* nbi = u.Z64(u.Load(llvm::Type::getInt16Ty(*u.ctx),
                            u.b.CreateStructGEP(entry_ty, ep, 4), 2));
    Val* roff = u.Z64(u.Load(u.i32, u.b.CreateStructGEP(entry_ty, ep, 6), 4));
    Val* koff = u.Z64(u.Load(u.i32, u.b.CreateStructGEP(entry_ty, ep, 7), 4));
    return EntryVals{
        kind,    flags,  u.Ne(u.And(flags, u.b.getInt8(4)), u.b.getInt8(0)),
        payload, stride, nbi,
        roff,    koff,
    };
  };
  const bool hoist_cols = keys.size() <= 2U;
  auto* null_ptr =
      llvm::ConstantPointerNull::get(llvm::cast<llvm::PointerType>(u.ptr));

  // 1. tinylamb_sort_norm_cols(count, desc, out_keys) -> uint64_t (needs_tb)
  if (only_variant < 0 || only_variant == 0) {
    LFn* fn =
        u.CreateFn(u.i64, {u.i64, u.ptr, u.ptr}, "tinylamb_sort_norm_cols",
                   LFn::ExternalLinkage, /*noalias=*/{2},
                   /*readonly=*/{1}, /*writeonly=*/{2},
                   /*nocapture=*/{1, 2});
    fn->addFnAttr(llvm::Attribute::NoUnwind);
    fn->addFnAttr(llvm::Attribute::WillReturn);
    fn->addParamAttr(0, llvm::Attribute::NoUndef);
    jit_detail::SetParamNonNullAlignDeref(
        fn, 1, alignof(void*), sizeof(JitInt64Kernels::Impl::SortColDesc));
    auto* it = fn->arg_begin();
    Val *count = it++, *desc = it++, *out_keys = it++;
    u.Entry(fn);
    Val* selection =
        u.Load(u.ptr, u.b.CreateInBoundsGEP(u.i8, desc, u.I64(16)), 8);
    Val* has_sel = u.Ne(selection, null_ptr);
    Val* col_vals = nullptr;
    Val* col_nulls = nullptr;
    Val* const_mask = nullptr;
    Val* const_null_mask = nullptr;
    Val* has_nulls = nullptr;
    vector<Val*> h_vals(keys.size(), nullptr);
    vector<Val*> h_nulls(keys.size(), nullptr);
    if (!use_key_loop) {
      col_vals = u.Load(u.ptr, desc, 8);
      col_nulls = u.Load(u.ptr, u.b.CreateInBoundsGEP(u.i8, desc, u.I64(8)), 8);
      const_mask =
          u.Load(u.i64, u.b.CreateInBoundsGEP(u.i8, desc, u.I64(24)), 8);
      const_null_mask =
          u.Load(u.i64, u.b.CreateInBoundsGEP(u.i8, desc, u.I64(32)), 8);
      has_nulls = u.Ne(col_nulls, null_ptr);
      if (hoist_cols) {
        for (size_t k = 0; k < keys.size(); ++k) {
          h_vals[k] = u.LoadAt(u.ptr, col_vals, u.I64(k), 8);
          if (keys[k].nullable) {
            h_nulls[k] = u.IfElse(
                has_nulls, "hn" + std::to_string(k),
                [&] { return u.LoadAt(u.ptr, col_nulls, u.I64(k), 8); },
                [&] { return null_ptr; });
          }
        }
      }
    }
    auto res = u.ForLoop(
        fn, u.I64(0), count, u.I64(1), {u.b.getInt8(0)}, nullptr, "snc",
        [&](Val* i, const vector<llvm::PHINode*>& phis) -> vector<Val*> {
          Val* tb = phis[0];
          Val* phys64 = u.IfElse(
              has_sel, "sel",
              [&] { return u.Z64(u.LoadAt(u.i32, selection, i, 4)); },
              [&] { return i; });
          Val* row_null =
              u.And(has_sel, u.Eq(phys64, u.I64(uint64_t{kNullRowIndex})));
          Val* row_dst =
              u.b.CreateGEP(u.i8, out_keys, u.Mul(i, u.I64(layout.key_width)));
          if (use_key_loop) {
            auto kres = u.ForLoop(
                fn, u.I64(0), u.I64(keys.size()), u.I64(1), {tb}, nullptr,
                "snck",
                [&](Val* k,
                    const vector<llvm::PHINode*>& kphis) -> vector<Val*> {
                  auto e = load_entry(k);
                  auto [cell, is_null] = EmitResolveColCellDynamicIr(
                      u, fn, k, e.kind, e.nullable, e.stride, desc, 24U, phys64,
                      row_null);
                  Val* ntb = call_enc_helper(row_dst, null_ptr, cell, e.key_off,
                                             e.payload, e.kind, e.flags,
                                             is_null, kphis[0], nullptr)
                                 .row_tb;
                  return {ntb};
                },
                /*nuw_step=*/true);
            tb = kres[0];
          } else {
            for (size_t k = 0; k < keys.size(); ++k) {
              auto [cell, is_null] = EmitResolveColCellIr(
                  u, fn, k, keys[k], col_vals, col_nulls, h_vals[k], h_nulls[k],
                  has_nulls, const_mask, const_null_mask, phys64, row_null);
              tb = EmitEncodeOneSortKeyIr(u, fn, k, keys[k], layout.offsets[k],
                                          cell, is_null, row_dst, nullptr,
                                          nullptr, nullptr, tb,
                                          layout.has_variable_len)
                       .row_tb;
            }
          }
          return {tb};
        },
        /*nuw_step=*/true);
    Ret(u, u.Z64(res[0]));
  }

  // 2. tinylamb_sort_norm_rows(count, row_ptrs, out_keys) -> uint64_t
  //    Returns 0/1 needs_tiebreak, or UINT64_MAX on a null row pointer.
  if (only_variant < 0 || only_variant == 1) {
    LFn* fn =
        u.CreateFn(u.i64, {u.i64, u.ptr, u.ptr}, "tinylamb_sort_norm_rows",
                   LFn::ExternalLinkage, /*noalias=*/{2},
                   /*readonly=*/{1}, /*writeonly=*/{2},
                   /*nocapture=*/{1, 2});
    fn->addFnAttr(llvm::Attribute::NoUnwind);
    fn->addFnAttr(llvm::Attribute::WillReturn);
    fn->addParamAttr(0, llvm::Attribute::NoUndef);
    auto* it = fn->arg_begin();
    Val *count = it++, *row_ptrs = it++, *out_keys = it++;
    u.Entry(fn);
    auto* fail_bb = u.BB(fn, "snr.nullrow");
    auto res = u.ForLoop(
        fn, u.I64(0), count, u.I64(1), {u.b.getInt8(0)}, nullptr, "snr",
        [&](Val* i, const vector<llvm::PHINode*>& phis) -> vector<Val*> {
          Val* tb = phis[0];
          Val* row = u.LoadAt(u.ptr, row_ptrs, i, 8);
          auto* ok_bb = u.BB(fn, "snr.ok");
          auto* br = u.b.CreateCondBr(u.Eq(row, null_ptr), fail_bb, ok_bb);
          br->setMetadata(llvm::LLVMContext::MD_prof, u.UnlikelyWeights());
          u.b.SetInsertPoint(ok_bb);
          Val* row_dst =
              u.b.CreateGEP(u.i8, out_keys, u.Mul(i, u.I64(layout.key_width)));
          if (use_key_loop) {
            auto kres = u.ForLoop(
                fn, u.I64(0), u.I64(keys.size()), u.I64(1), {tb}, nullptr,
                "snrk",
                [&](Val* k,
                    const vector<llvm::PHINode*>& kphis) -> vector<Val*> {
                  auto e = load_entry(k);
                  Val* is_knull = u.Eq(
                      e.kind,
                      u.b.getInt8(static_cast<uint8_t>(JitSortKeyKind::kNull)));
                  Val* bit_null = u.IfElse(
                      u.And(e.nullable, u.Not(is_knull)), "snrk.bn",
                      [&] {
                        Val* nb = u.Load(
                            u.i8,
                            u.b.CreateInBoundsGEP(
                                u.i8, row, u.LShr(e.null_bit_idx, u.I64(3))),
                            1);
                        Val* mask = u.b.CreateTrunc(
                            u.Shl(u.I64(1), u.And(e.null_bit_idx, u.I64(7))),
                            u.i8);
                        return u.Ne(u.And(nb, mask), u.b.getInt8(0));
                      },
                      [&] { return u.b.getFalse(); });
                  Val* is_null = u.Or(is_knull, bit_null);
                  Val* cell = u.b.CreateGEP(u.i8, row, e.row_off);
                  Val* ntb = call_enc_helper(row_dst, null_ptr, cell, e.key_off,
                                             e.payload, e.kind, e.flags,
                                             is_null, kphis[0], nullptr)
                                 .row_tb;
                  return {ntb};
                },
                /*nuw_step=*/true);
            tb = kres[0];
          } else {
            for (size_t k = 0; k < keys.size(); ++k) {
              const JitSortKeySpec& spec = keys[k];
              Val* is_null = u.b.getFalse();
              if (spec.kind == JitSortKeyKind::kNull) {
                is_null = u.b.getTrue();
              } else if (spec.nullable) {
                Val* nb =
                    u.Load(u.i8,
                           u.b.CreateInBoundsGEP(
                               u.i8, row, u.I64(spec.null_bit_index >> 3U)),
                           1);
                is_null =
                    u.Ne(u.And(nb, u.b.getInt8(static_cast<uint8_t>(
                                       1U << (spec.null_bit_index & 7U)))),
                         u.b.getInt8(0));
              }
              Val* cell =
                  spec.kind == JitSortKeyKind::kNull
                      ? static_cast<Val*>(null_ptr)
                      : u.b.CreateGEP(u.i8, row, u.I64(spec.row_byte_offset));
              tb = EmitEncodeOneSortKeyIr(u, fn, k, spec, layout.offsets[k],
                                          cell, is_null, row_dst, nullptr,
                                          nullptr, nullptr, tb,
                                          layout.has_variable_len)
                       .row_tb;
            }
          }
          return {tb};
        },
        /*nuw_step=*/true);
    Ret(u, u.Z64(res[0]));
    u.b.SetInsertPoint(fail_bb);
    Ret(u, u.I64(UINT64_MAX));
  }

  // 3. tinylamb_sort_fence_cols(count, desc, out_rows, out_needs_tb) -> out_n
  // For >=2 keys, outline per-row evaluation into a private noinline helper so
  // outer-loop state (count/out_rows/out_tb/selection/out_keys/i/out_n/any_tb)
  // does not collide with key-loop or per-key encoding registers and spill to
  // (%rsp).
  if (only_variant < 0 || only_variant == 2) {
    LFn* fence_row_fn = nullptr;
    if (keys.size() >= 2U) {
      fence_row_fn = u.CreateFn(u.i64, {u.ptr, u.ptr, u.i64, u.i64},
                                "tinylamb_sort_fence_row", LFn::PrivateLinkage,
                                /*noalias=*/{}, /*readonly=*/{0},
                                /*writeonly=*/{1}, /*nocapture=*/{0, 1});
      fence_row_fn->addFnAttr(llvm::Attribute::NoUnwind);
      fence_row_fn->addFnAttr(llvm::Attribute::WillReturn);
      fence_row_fn->addFnAttr(llvm::Attribute::NoInline);
      jit_detail::SetParamNonNullAlignDeref(
          fence_row_fn, 0, alignof(void*),
          sizeof(JitInt64Kernels::Impl::SortFenceDesc));
      auto* rit = fence_row_fn->arg_begin();
      Val *rdesc = rit++, *row_dst = rit++, *phys64 = rit++,
          *row_null_i64 = rit++;
      u.Entry(fence_row_fn);
      Val* fence_key =
          u.Load(u.ptr, u.b.CreateInBoundsGEP(u.i8, rdesc, u.I64(24)), 8);
      Val* rflags =
          u.Load(u.i64, u.b.CreateInBoundsGEP(u.i8, rdesc, u.I64(56)), 8);
      Val* has_out_keys = u.Ne(row_dst, null_ptr);
      Val* strict_less = u.Ne(u.And(rflags, u.I64(1)), u.I64(0));
      Val* need_rest = u.Ne(u.And(rflags, u.I64(2)), u.I64(0));
      Val* row_null = u.Ne(row_null_i64, u.I64(0));
      Val* col_vals = nullptr;
      Val* col_nulls = nullptr;
      Val* const_mask = nullptr;
      Val* const_null_mask = nullptr;
      Val* has_nulls = nullptr;
      vector<Val*> h_vals(keys.size(), nullptr);
      vector<Val*> h_nulls(keys.size(), nullptr);
      if (!use_key_loop) {
        col_vals = u.Load(u.ptr, rdesc, 8);
        col_nulls =
            u.Load(u.ptr, u.b.CreateInBoundsGEP(u.i8, rdesc, u.I64(8)), 8);
        const_mask =
            u.Load(u.i64, u.b.CreateInBoundsGEP(u.i8, rdesc, u.I64(40)), 8);
        const_null_mask =
            u.Load(u.i64, u.b.CreateInBoundsGEP(u.i8, rdesc, u.I64(48)), 8);
        has_nulls = u.Ne(col_nulls, null_ptr);
        if (hoist_cols) {
          for (size_t k = 0; k < keys.size(); ++k) {
            h_vals[k] = u.LoadAt(u.ptr, col_vals, u.I64(k), 8);
            if (keys[k].nullable) {
              h_nulls[k] = u.IfElse(
                  has_nulls, "fhn" + std::to_string(k),
                  [&] { return u.LoadAt(u.ptr, col_nulls, u.I64(k), 8); },
                  [&] { return null_ptr; });
            }
          }
        }
      }
      auto* accept_bb = u.BB(fence_row_fn, "sfr.acc");
      auto* reject_bb = u.BB(fence_row_fn, "sfr.rej");
      auto* row_tb_phi = llvm::PHINode::Create(u.i8, 0, "sfr.rtb", accept_bb);
      if (use_key_loop) {
        auto* khdr = u.BB(fence_row_fn, "sfk.hdr");
        auto* kbody = u.BB(fence_row_fn, "sfk.body");
        auto* knr = u.BB(fence_row_fn, "sfk.nr");
        auto* klat = u.BB(fence_row_fn, "sfk.lat");
        auto* kdone = u.BB(fence_row_fn, "sfk.done");
        auto* pre = u.b.GetInsertBlock();
        u.b.CreateBr(khdr);
        u.b.SetInsertPoint(khdr);
        auto* kphi = llvm::PHINode::Create(u.i64, 2, "sfk.k", khdr);
        auto* sphi = llvm::PHINode::Create(u.i8, 2, "sfk.st", khdr);
        auto* tphi = llvm::PHINode::Create(u.i8, 2, "sfk.tb", khdr);
        kphi->addIncoming(u.I64(0), pre);
        sphi->addIncoming(u.b.getInt8(0), pre);
        tphi->addIncoming(u.b.getInt8(0), pre);
        u.b.CreateCondBr(u.Ult(kphi, u.I64(keys.size())), kbody, kdone);

        u.b.SetInsertPoint(kbody);
        auto e = load_entry(kphi);
        auto [cell, is_null] = EmitResolveColCellDynamicIr(
            u, fence_row_fn, kphi, e.kind, e.nullable, e.stride, rdesc, 40U,
            phys64, row_null);
        auto step =
            call_enc_helper(row_dst, fence_key, cell, e.key_off, e.payload,
                            e.kind, e.flags, is_null, tphi, sphi);
        u.b.CreateCondBr(u.Eq(step.state, u.b.getInt8(2)), reject_bb, knr);

        u.b.SetInsertPoint(knr);
        Val* early_acc =
            u.And(u.Eq(step.state, u.b.getInt8(1)), u.Not(need_rest));
        row_tb_phi->addIncoming(step.row_tb, knr);
        u.b.CreateCondBr(early_acc, accept_bb, klat);

        u.b.SetInsertPoint(klat);
        Val* next_k = u.b.CreateAdd(kphi, u.I64(1), "", true, true);
        kphi->addIncoming(next_k, klat);
        sphi->addIncoming(step.state, klat);
        tphi->addIncoming(step.row_tb, klat);
        u.b.CreateBr(khdr);

        u.b.SetInsertPoint(kdone);
        Val* keep = u.Or(u.Eq(sphi, u.b.getInt8(1)), u.Not(strict_less));
        row_tb_phi->addIncoming(tphi, kdone);
        u.b.CreateCondBr(keep, accept_bb, reject_bb);
      } else {
        Val* st = u.b.getInt8(0);
        Val* row_tb = u.b.getInt8(0);
        for (size_t k = 0; k < keys.size(); ++k) {
          auto [cell, is_null] = EmitResolveColCellIr(
              u, fence_row_fn, k, keys[k], col_vals, col_nulls, h_vals[k],
              h_nulls[k], has_nulls, const_mask, const_null_mask, phys64,
              row_null);
          auto step = EmitEncodeOneSortKeyIr(
              u, fence_row_fn, k, keys[k], layout.offsets[k], cell, is_null,
              row_dst, has_out_keys, fence_key, st, row_tb,
              layout.has_variable_len);
          st = step.state;
          row_tb = step.row_tb;
          if (k + 1U < keys.size()) {
            auto* not_rej_bb =
                u.BB(fence_row_fn, "sf.nr" + std::to_string(k + 1U));
            u.b.CreateCondBr(u.Eq(st, u.b.getInt8(2)), reject_bb, not_rej_bb);
            u.b.SetInsertPoint(not_rej_bb);
            Val* early_acc = u.And(u.Eq(st, u.b.getInt8(1)), u.Not(need_rest));
            auto* cont_bb = u.BB(fence_row_fn, "sf.k" + std::to_string(k + 1U));
            row_tb_phi->addIncoming(row_tb, u.b.GetInsertBlock());
            u.b.CreateCondBr(early_acc, accept_bb, cont_bb);
            u.b.SetInsertPoint(cont_bb);
          }
        }
        Val* rej = u.Eq(st, u.b.getInt8(2));
        Val* keep = u.And(u.Not(rej),
                          u.Or(u.Eq(st, u.b.getInt8(1)), u.Not(strict_less)));
        row_tb_phi->addIncoming(row_tb, u.b.GetInsertBlock());
        u.b.CreateCondBr(keep, accept_bb, reject_bb);
      }

      u.b.SetInsertPoint(accept_bb);
      Ret(u, u.Or(u.I64(1), u.Shl(u.Z64(row_tb_phi), u.I64(1))));
      u.b.SetInsertPoint(reject_bb);
      Ret(u, u.I64(0));
    }

    LFn* fn =
        u.CreateFn(u.i64, {u.i64, u.ptr, u.ptr, u.ptr},
                   "tinylamb_sort_fence_cols", LFn::ExternalLinkage,
                   /*noalias=*/{2, 3}, /*readonly=*/{1}, /*writeonly=*/{2, 3},
                   /*nocapture=*/{1, 2, 3});
    fn->addFnAttr(llvm::Attribute::NoUnwind);
    fn->addFnAttr(llvm::Attribute::WillReturn);
    fn->addParamAttr(0, llvm::Attribute::NoUndef);
    jit_detail::SetParamNonNullAlignDeref(
        fn, 1, alignof(void*), sizeof(JitInt64Kernels::Impl::SortFenceDesc));
    auto* it = fn->arg_begin();
    Val *count = it++, *desc = it++, *out_rows = it++, *out_tb = it++;
    u.Entry(fn);
    Val* selection =
        u.Load(u.ptr, u.b.CreateInBoundsGEP(u.i8, desc, u.I64(16)), 8);
    Val* out_keys =
        u.Load(u.ptr, u.b.CreateInBoundsGEP(u.i8, desc, u.I64(32)), 8);
    Val* has_sel = u.Ne(selection, null_ptr);
    Val* has_out_keys = u.Ne(out_keys, null_ptr);
    Val* fence_key = nullptr;
    Val* strict_less = nullptr;
    Val* col_vals = nullptr;
    Val* col_nulls = nullptr;
    Val* const_mask = nullptr;
    Val* const_null_mask = nullptr;
    Val* has_nulls = nullptr;
    vector<Val*> h_vals(keys.size(), nullptr);
    vector<Val*> h_nulls(keys.size(), nullptr);
    if (fence_row_fn == nullptr) {
      fence_key =
          u.Load(u.ptr, u.b.CreateInBoundsGEP(u.i8, desc, u.I64(24)), 8);
      Val* flags =
          u.Load(u.i64, u.b.CreateInBoundsGEP(u.i8, desc, u.I64(56)), 8);
      strict_less = u.Ne(u.And(flags, u.I64(1)), u.I64(0));
      col_vals = u.Load(u.ptr, desc, 8);
      col_nulls = u.Load(u.ptr, u.b.CreateInBoundsGEP(u.i8, desc, u.I64(8)), 8);
      const_mask =
          u.Load(u.i64, u.b.CreateInBoundsGEP(u.i8, desc, u.I64(40)), 8);
      const_null_mask =
          u.Load(u.i64, u.b.CreateInBoundsGEP(u.i8, desc, u.I64(48)), 8);
      has_nulls = u.Ne(col_nulls, null_ptr);
      h_vals[0] = u.LoadAt(u.ptr, col_vals, u.I64(0), 8);
      if (keys[0].nullable) {
        h_nulls[0] = u.IfElse(
            has_nulls, "fhn0",
            [&] { return u.LoadAt(u.ptr, col_nulls, u.I64(0), 8); },
            [&] { return null_ptr; });
      }
    }
    auto res = u.ForLoop(
        fn, u.I64(0), count, u.I64(1), {u.I64(0), u.b.getInt8(0)}, nullptr,
        "sf",
        [&](Val* i, const vector<llvm::PHINode*>& phis) -> vector<Val*> {
          Val* out_n = phis[0];
          Val* any_tb = phis[1];
          Val* phys64 = u.IfElse(
              has_sel, "sf.sel",
              [&] { return u.Z64(u.LoadAt(u.i32, selection, i, 4)); },
              [&] { return i; });
          Val* row_null =
              u.And(has_sel, u.Eq(phys64, u.I64(uint64_t{kNullRowIndex})));
          Val* row_dst =
              u.Sel(has_out_keys,
                    u.b.CreateGEP(u.i8, out_keys,
                                  u.Mul(out_n, u.I64(layout.key_width))),
                    null_ptr);
          auto* accept_bb = u.BB(fn, "sf.acc");
          auto* reject_bb = u.BB(fn, "sf.rej");
          auto* latch_bb = u.BB(fn, "sf.lat");
          auto* row_tb_phi =
              llvm::PHINode::Create(u.i8, 0, "sf.rtb", accept_bb);
          if (fence_row_fn != nullptr) {
            Val* rstep = u.b.CreateCall(
                fence_row_fn, {desc, row_dst, phys64, u.Z64(row_null)});
            Val* keep = u.Ne(u.And(rstep, u.I64(1)), u.I64(0));
            Val* rtb =
                u.b.CreateTrunc(u.And(u.LShr(rstep, u.I64(1)), u.I64(1)), u.i8);
            row_tb_phi->addIncoming(rtb, u.b.GetInsertBlock());
            u.b.CreateCondBr(keep, accept_bb, reject_bb);
          } else {
            auto [cell, is_null] = EmitResolveColCellIr(
                u, fn, 0, keys[0], col_vals, col_nulls, h_vals[0], h_nulls[0],
                has_nulls, const_mask, const_null_mask, phys64, row_null);
            auto step = EmitEncodeOneSortKeyIr(
                u, fn, 0, keys[0], layout.offsets[0], cell, is_null, row_dst,
                has_out_keys, fence_key, u.b.getInt8(0), u.b.getInt8(0),
                layout.has_variable_len);
            Val* rej = u.Eq(step.state, u.b.getInt8(2));
            Val* keep = u.And(u.Not(rej), u.Or(u.Eq(step.state, u.b.getInt8(1)),
                                               u.Not(strict_less)));
            row_tb_phi->addIncoming(step.row_tb, u.b.GetInsertBlock());
            u.b.CreateCondBr(keep, accept_bb, reject_bb);
          }

          u.b.SetInsertPoint(accept_bb);
          u.StoreAt(u.i32, u.b.CreateTrunc(i, u.i32), out_rows, out_n, 4);
          Val* next_out_n = u.Add(out_n, u.I64(1));
          Val* next_tb = u.Or(any_tb, row_tb_phi);
          u.b.CreateBr(latch_bb);

          u.b.SetInsertPoint(reject_bb);
          u.b.CreateBr(latch_bb);

          u.b.SetInsertPoint(latch_bb);
          return {u.Phi2(u.i64, next_out_n, accept_bb, out_n, reject_bb),
                  u.Phi2(u.i8, next_tb, accept_bb, any_tb, reject_bb)};
        },
        /*nuw_step=*/true);
    StoreUnaligned(u, res[1], out_tb);
    Ret(u, res[0]);
  }

  // 4. tinylamb_sort_cmp_rows(lhs, rhs) -> int32_t (-1, 0, +1)
  if (only_variant < 0 || only_variant == 3) {
    LFn* fn = u.CreateFn(u.i32, {u.ptr, u.ptr}, "tinylamb_sort_cmp_rows",
                         LFn::ExternalLinkage, /*noalias=*/{},
                         /*readonly=*/{0, 1}, /*writeonly=*/{},
                         /*nocapture=*/{0, 1});
    fn->addFnAttr(llvm::Attribute::NoUnwind);
    fn->addFnAttr(llvm::Attribute::WillReturn);
    auto* it = fn->arg_begin();
    Val *lhs = it++, *rhs = it++;
    u.Entry(fn);
    auto* same_bb = u.BB(fn, "sc.same");
    auto* start_bb = u.BB(fn, "sc.k0");
    u.b.CreateCondBr(u.Eq(lhs, rhs), same_bb, start_bb);
    u.b.SetInsertPoint(same_bb);
    Ret(u, u.I32(0));
    u.b.SetInsertPoint(start_bb);

    auto emit_ret_cmp = [&](Val* is_lt, Val* is_ne, bool asc,
                            BB* next_bb) -> void {
      Val* lt_res = u.I32(static_cast<uint32_t>(asc ? -1 : 1));
      Val* gt_res = u.I32(static_cast<uint32_t>(asc ? 1 : -1));
      auto* diff_bb = u.BB(fn, "sc.diff");
      u.b.CreateCondBr(is_ne, diff_bb, next_bb);
      u.b.SetInsertPoint(diff_bb);
      Ret(u, u.Sel(is_lt, lt_res, gt_res));
    };

    for (size_t k = 0; k < keys.size(); ++k) {
      const JitSortKeySpec& spec = keys[k];
      if (spec.kind == JitSortKeyKind::kNull) continue;
      auto* next_bb = u.BB(fn, "sc.k" + std::to_string(k + 1U));
      const bool asc = spec.ascending;
      if (spec.nullable) {
        Val* b_off = u.I64(spec.null_bit_index >> 3U);
        Val* mask =
            u.b.getInt8(static_cast<uint8_t>(1U << (spec.null_bit_index & 7U)));
        Val* nl =
            u.Ne(u.And(u.Load(u.i8, u.b.CreateInBoundsGEP(u.i8, lhs, b_off), 1),
                       mask),
                 u.b.getInt8(0));
        Val* nr =
            u.Ne(u.And(u.Load(u.i8, u.b.CreateInBoundsGEP(u.i8, rhs, b_off), 1),
                       mask),
                 u.b.getInt8(0));
        auto* ndiff_bb = u.BB(fn, "sc.nd" + std::to_string(k));
        auto* nsame_bb = u.BB(fn, "sc.ns" + std::to_string(k));
        auto* both_val_bb = u.BB(fn, "sc.bv" + std::to_string(k));
        u.b.CreateCondBr(u.Ne(nl, nr), ndiff_bb, nsame_bb);
        u.b.SetInsertPoint(ndiff_bb);
        Val* nl_ret = u.I32(static_cast<uint32_t>(spec.nulls_first ? -1 : 1));
        Val* nr_ret = u.I32(static_cast<uint32_t>(spec.nulls_first ? 1 : -1));
        Ret(u, u.Sel(nl, nl_ret, nr_ret));
        u.b.SetInsertPoint(nsame_bb);
        u.b.CreateCondBr(nl, next_bb, both_val_bb);
        u.b.SetInsertPoint(both_val_bb);
      }
      Val* lp = u.b.CreateInBoundsGEP(u.i8, lhs, u.I64(spec.row_byte_offset));
      Val* rp = u.b.CreateInBoundsGEP(u.i8, rhs, u.I64(spec.row_byte_offset));
      using enum JitSortKeyKind;
      switch (spec.kind) {
        case kNull:
          u.b.CreateBr(next_bb);
          break;
        case kInt64:
        case kDate:
        case kTime:
        case kDec64: {
          Val* a = u.Load(u.i64, lp, 1);
          Val* b = u.Load(u.i64, rp, 1);
          emit_ret_cmp(u.Slt(a, b), u.Ne(a, b), asc, next_bb);
          break;
        }
        case kUint64: {
          Val* a = u.Load(u.i64, lp, 1);
          Val* b = u.Load(u.i64, rp, 1);
          emit_ret_cmp(u.Ult(a, b), u.Ne(a, b), asc, next_bb);
          break;
        }
        case kDouble: {
          Val* a = EmitDoubleToSortableU64Ir(u, u.Load(u.i64, lp, 1));
          Val* b = EmitDoubleToSortableU64Ir(u, u.Load(u.i64, rp, 1));
          emit_ret_cmp(u.Ult(a, b), u.Ne(a, b), asc, next_bb);
          break;
        }
        case kTimestamp:
        case kDatetime: {
          Val* sa = u.Load(u.i64, lp, 1);
          Val* sb = u.Load(u.i64, rp, 1);
          auto* ns_bb = u.BB(fn, "sc.tsn" + std::to_string(k));
          emit_ret_cmp(u.Slt(sa, sb), u.Ne(sa, sb), asc, ns_bb);
          u.b.SetInsertPoint(ns_bb);
          Val* na = u.Load(u.i32, u.b.CreateInBoundsGEP(u.i8, lp, u.I64(8)), 1);
          Val* nb = u.Load(u.i32, u.b.CreateInBoundsGEP(u.i8, rp, u.I64(8)), 1);
          emit_ret_cmp(u.Slt(na, nb), u.Ne(na, nb), asc, next_bb);
          break;
        }
        case kInterval: {
          Val* ma = u.Load(u.i64, lp, 1);
          Val* mb = u.Load(u.i64, rp, 1);
          auto* d_bb = u.BB(fn, "sc.ivd" + std::to_string(k));
          emit_ret_cmp(u.Slt(ma, mb), u.Ne(ma, mb), asc, d_bb);
          u.b.SetInsertPoint(d_bb);
          Val* da = u.Load(u.i64, u.b.CreateInBoundsGEP(u.i8, lp, u.I64(8)), 1);
          Val* db = u.Load(u.i64, u.b.CreateInBoundsGEP(u.i8, rp, u.I64(8)), 1);
          auto* n_bb = u.BB(fn, "sc.ivn" + std::to_string(k));
          emit_ret_cmp(u.Slt(da, db), u.Ne(da, db), asc, n_bb);
          u.b.SetInsertPoint(n_bb);
          Val* na =
              u.Load(u.i64, u.b.CreateInBoundsGEP(u.i8, lp, u.I64(16)), 1);
          Val* nb =
              u.Load(u.i64, u.b.CreateInBoundsGEP(u.i8, rp, u.I64(16)), 1);
          emit_ret_cmp(u.Slt(na, nb), u.Ne(na, nb), asc, next_bb);
          break;
        }
        case kVarChar:
        case kBytes: {
          Val* ll = u.Load(u.i32, lp, 1);
          Val* lr = u.Load(u.i32, rp, 1);
          Val* pl = EmitSwapBe32(
              u, u.Load(u.i32, u.b.CreateInBoundsGEP(u.i8, lp, u.I64(4)), 1));
          Val* pr = EmitSwapBe32(
              u, u.Load(u.i32, u.b.CreateInBoundsGEP(u.i8, rp, u.I64(4)), 1));
          auto* pfx_eq_bb = u.BB(fn, "sc.spe" + std::to_string(k));
          emit_ret_cmp(u.Ult(pl, pr), u.Ne(pl, pr), asc, pfx_eq_bb);
          u.b.SetInsertPoint(pfx_eq_bb);

          Val* both_le4 = u.And(u.Ule(ll, u.I32(4)), u.Ule(lr, u.I32(4)));
          auto* len_bb = u.BB(fn, "sc.slen" + std::to_string(k));
          auto* gt4_bb = u.BB(fn, "sc.sgt4" + std::to_string(k));
          u.b.CreateCondBr(both_le4, len_bb, gt4_bb);

          u.b.SetInsertPoint(gt4_bb);
          Val* l_inl = u.Ule(ll, u.I32(StringSlice::kInlineLimit));
          Val* r_inl = u.Ule(lr, u.I32(StringSlice::kInlineLimit));
          auto* inl_bb = u.BB(fn, "sc.sinl" + std::to_string(k));
          auto* ext_bb = u.BB(fn, "sc.sext" + std::to_string(k));
          u.b.CreateCondBr(u.And(l_inl, r_inl), inl_bb, ext_bb);

          u.b.SetInsertPoint(inl_bb);
          Val* tl = EmitSwapBe64(
              u, u.Load(u.i64, u.b.CreateInBoundsGEP(u.i8, lp, u.I64(8)), 1));
          Val* tr = EmitSwapBe64(
              u, u.Load(u.i64, u.b.CreateInBoundsGEP(u.i8, rp, u.I64(8)), 1));
          emit_ret_cmp(u.Ult(tl, tr), u.Ne(tl, tr), asc, len_bb);

          u.b.SetInsertPoint(ext_bb);
          Val* min_len = u.Sel(u.Ule(ll, lr), ll, lr);
          auto* mc_bb = u.BB(fn, "sc.smc" + std::to_string(k));
          u.b.CreateCondBr(u.b.CreateICmpUGT(min_len, u.I32(4)), mc_bb, len_bb);
          u.b.SetInsertPoint(mc_bb);
          Val* dl = u.IfElse(
              l_inl, "sc.dl" + std::to_string(k),
              [&] { return u.b.CreateInBoundsGEP(u.i8, lp, u.I64(4)); },
              [&] {
                return u.Load(u.ptr, u.b.CreateInBoundsGEP(u.i8, lp, u.I64(8)),
                              1);
              });
          Val* dr = u.IfElse(
              r_inl, "sc.dr" + std::to_string(k),
              [&] { return u.b.CreateInBoundsGEP(u.i8, rp, u.I64(4)); },
              [&] {
                return u.Load(u.ptr, u.b.CreateInBoundsGEP(u.i8, rp, u.I64(8)),
                              1);
              });
          Val* rem = u.Z64(u.Sub(min_len, u.I32(4)));
          Val* mc = EmitMemcmp(u, u.b.CreateInBoundsGEP(u.i8, dl, u.I64(4)),
                               u.b.CreateInBoundsGEP(u.i8, dr, u.I64(4)), rem);
          emit_ret_cmp(u.Slt(mc, u.I32(0)), u.Ne(mc, u.I32(0)), asc, len_bb);

          u.b.SetInsertPoint(len_bb);
          emit_ret_cmp(u.Ult(ll, lr), u.Ne(ll, lr), asc, next_bb);
          break;
        }
      }
      u.b.SetInsertPoint(next_bb);
    }
    Ret(u, u.I32(0));
  }
  return true;
}

optional<JitInt64Kernels> JitInt64Kernels::LookupSortStage(
    span<const JitSortKeySpec> keys) {
  const SortKeyLayout layout = SortKeyLayout::Build(keys);
  if (!layout.Valid()) {
    return std::nullopt;
  }
  const auto tier =
      jit_detail::ResolveJitCompileTier(jit_detail::JitCompileTier::kTierA);
  const uint16_t prefer_w = jit_detail::PreferJitVectorWidth();
  auto impl = sort_stage_cache.Lookup(BuildSortCacheKey(keys, tier, prefer_w));
  return Impl::Wrap(std::move(impl), /*cache_hit=*/true);
}

void* JitInt64Kernels::Impl::EnsureSortVariant(SortStageVariant v) noexcept {
  const auto vidx = static_cast<size_t>(v);
  if (vidx >= kSortVariantCount || jit_detail::IsJitProcessExiting()) {
    return nullptr;
  }
  if (void* existing = sort_fns[vidx].load(std::memory_order_acquire)) {
    return existing;
  }
  const auto failed_is_suppressed = [&](uint64_t failed_ep) noexcept {
    return failed_ep == UINT64_MAX ||
           (failed_ep != 0 && failed_ep == jit_detail::g_jit_reclaim_epoch.load(
                                               std::memory_order_acquire));
  };
  if (failed_is_suppressed(
          sort_failed_epoch[vidx].load(std::memory_order_acquire))) {
    return nullptr;
  }
  const auto& mem_budget = ProcessMemoryBudget::Global();
  const size_t col_limit = mem_budget.ColumnarPoolLimit();
  if ((col_limit != 0 &&
       col_limit < jit_detail::JitCacheRegistry::kMinGlobalBudgetBytes) ||
      (mem_budget.Limit() != 0 &&
       mem_budget.Limit() <
           jit_detail::JitCacheRegistry::kMinGlobalBudgetBytes)) {
    return nullptr;
  }
  const auto* cancel_flag = ThreadStatementCancelFlag();
  if (cancel_flag != nullptr && cancel_flag->load(std::memory_order_acquire)) {
    return nullptr;
  }
  const int64_t deadline_ns = ThreadStatementDeadlineNs();
  if (deadline_ns != 0 &&
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
              .count() >= deadline_ns) {
    return nullptr;
  }
  std::unique_lock lk(sort_mu_);
  if (jit_detail::IsJitProcessExiting()) return nullptr;
  if (void* existing = sort_fns[vidx].load(std::memory_order_relaxed)) {
    return existing;
  }
  const uint64_t epoch_before =
      jit_detail::g_jit_reclaim_epoch.load(std::memory_order_acquire);
  if (failed_is_suppressed(
          sort_failed_epoch[vidx].load(std::memory_order_relaxed))) {
    return nullptr;
  }
  const char* sym = "tinylamb_sort_norm_cols";
  switch (v) {
    case SortStageVariant::kNormCols:
      sym = "tinylamb_sort_norm_cols";
      break;
    case SortStageVariant::kNormRows:
      sym = "tinylamb_sort_norm_rows";
      break;
    case SortStageVariant::kFenceCols:
      sym = "tinylamb_sort_fence_cols";
      break;
    case SortStageVariant::kCmpRows:
      sym = "tinylamb_sort_cmp_rows";
      break;
  }
  void* fn = nullptr;
  size_t charged_bytes = 0;
  const bool is_col_variant =
      v == SortStageVariant::kNormCols || v == SortStageVariant::kFenceCols;
  try {
    InitializeLlvm();
    const auto t0 = Clock::now();
    auto compile_sort = [&]() -> CompiledModPtr {
      IrUnit u("tinylamb_sort_stage");
      CodegenBuilder cb(u);
      array<JitSortKeySpec, kMaxSortStageKeys> col_keys{};
      const JitSortKeySpec* key_ptr = sort_specs.data();
      if (is_col_variant) {
        for (size_t k = 0; k < sort_layout.key_count; ++k) {
          col_keys[k] = sort_specs[k];
          col_keys[k].null_bit_index = 0;
          col_keys[k].row_byte_offset = 0;
        }
        key_ptr = col_keys.data();
      }
      const span<const JitSortKeySpec> keys(key_ptr, sort_layout.key_count);
      if (!cb.EmitSortStage(keys, sort_layout, static_cast<int>(v))) {
        return nullptr;
      }
      ApplyPreferVectorWidth(*u.mod, tier, sort_prefer_w);
      return u.Compile("tinylamb_sort_stage", tier);
    };
    CompiledModPtr handle;
    if (is_col_variant && !sort_col_cache_key.empty()) {
      string col_key;
      col_key.reserve(sort_col_cache_key.size() + 1U);
      col_key.push_back(static_cast<char>('0' + vidx));
      col_key.append(sort_col_cache_key);
      bool col_hit = false;
      handle = sort_col_cache.GetOrCompile(
          col_key, compile_sort,
          [](const CompiledModPtr& h) { return h ? h->ChargedBytes() : 0; },
          &col_hit);
      charged_bytes = 0;
    } else {
      handle = compile_sort();
      charged_bytes = handle ? handle->ChargedBytes() : 0;
    }
    if (!handle) {
      sort_failed_epoch[vidx].store(epoch_before, std::memory_order_release);
      return nullptr;
    }
    switch (v) {
      case SortStageVariant::kNormCols:
        fn = reinterpret_cast<void*>(handle->Lookup<SortNormColsFn>(sym));
        break;
      case SortStageVariant::kNormRows:
        fn = reinterpret_cast<void*>(handle->Lookup<SortNormRowsFn>(sym));
        break;
      case SortStageVariant::kFenceCols:
        fn = reinterpret_cast<void*>(handle->Lookup<SortFenceColsFn>(sym));
        break;
      case SortStageVariant::kCmpRows:
        fn = reinterpret_cast<void*>(handle->Lookup<SortCmpRowsFn>(sym));
        break;
    }
    if (fn == nullptr) {
      sort_failed_epoch[vidx].store(UINT64_MAX, std::memory_order_release);
      return nullptr;
    }
    shared_ptr<const jit_detail::CompiledModuleHandle> handle_pin;
    if (charged_bytes > 0) handle_pin = handle;
    sort_jits[vidx] = std::move(handle);
    sort_fns[vidx].store(fn, std::memory_order_release);
    sort_failed_epoch[vidx].store(0, std::memory_order_release);
    compile_ms.store(compile_ms.load(std::memory_order_relaxed) + ElapsedMs(t0),
                     std::memory_order_relaxed);
    lk.unlock();
    if (charged_bytes > 0 && !jit_detail::IsJitProcessExiting()) {
      try {
        if (sort_cache_key.empty() ||
            !sort_stage_cache.AddEntryBytes(sort_cache_key, this,
                                            charged_bytes)) {
          handle_pin->RecordOrphanBytes(charged_bytes);
        }
      } catch (...) {
        handle_pin->RecordOrphanBytes(charged_bytes);
      }
    }
    return fn;
  } catch (...) {
    sort_failed_epoch[vidx].store(UINT64_MAX, std::memory_order_release);
    return nullptr;
  }
}

optional<JitInt64Kernels> JitInt64Kernels::CompileSortStage(
    span<const JitSortKeySpec> keys) {
  const SortKeyLayout layout = SortKeyLayout::Build(keys);
  if (!layout.Valid()) {
    return std::nullopt;
  }
  const auto tier =
      jit_detail::ResolveJitCompileTier(jit_detail::JitCompileTier::kTierA);
  const uint16_t prefer_w = jit_detail::PreferJitVectorWidth();
  const string key = BuildSortCacheKey(keys, tier, prefer_w);
  bool cache_hit = false;
  auto impl = sort_stage_cache.GetOrCompile(
      key,
      [&]() -> KernelImplPtr {
        StageProgram stage = StageProgram::Build(nullptr, {});
        if (stage.domains.empty() || stage.ops.empty()) return nullptr;
        const uint32_t cur_dom =
            static_cast<uint32_t>(stage.domains.size() - 1U);
        auto barrier = stage.ops.back();
        stage.ops.pop_back();
        barrier.aux =
            static_cast<uint32_t>(StageProgram::BarrierMode::kPerLane);
        for (size_t k = 0; k < keys.size(); ++k) {
          stage.ops.push_back(StageProgram::Op{
              .kind = StageProgram::OpKind::kKeyNorm,
              .regime = ErrorRegime::kStrict,
              .domain_in = cur_dom,
              .domain_out = cur_dom,
              .scalar_id = static_cast<uint32_t>(k),
              .aux = static_cast<uint32_t>(keys[k].kind),
          });
        }
        stage.ops.push_back(StageProgram::Op{
            .kind = StageProgram::OpKind::kTopnFence,
            .regime = ErrorRegime::kStrict,
            .domain_in = cur_dom,
            .domain_out = cur_dom,
            .scalar_id = 0,
            .aux = static_cast<uint32_t>(keys.size()),
        });
        stage.ops.push_back(barrier);
        if (!stage.Valid()) {
          return nullptr;
        }
        auto out = std::make_shared<Impl>();
        out->sort_cache_key = key;
        out->sort_col_cache_key = BuildSortColumnCacheKey(keys, tier, prefer_w);
        out->sort_prefer_w = prefer_w;
        out->sort_layout = layout;
        std::copy(keys.begin(), keys.end(), out->sort_specs.begin());
        out->tier = tier;
        return out;
      },
      [](const KernelImplPtr&) { return size_t{0}; }, &cache_hit);
  return Impl::Wrap(std::move(impl), cache_hit);
}
#endif

namespace {
bool ValidateSortColInputs(span<const JitSortKeySpec> keys,
                           const void* const* col_vals, uint32_t const_mask,
                           uint32_t const_null_mask) noexcept {
  if (col_vals == nullptr) return false;
  for (size_t k = 0; k < keys.size(); ++k) {
    const uint32_t bit = uint32_t{1} << k;
    const bool is_const_null =
        ((const_mask & bit) != 0U) && ((const_null_mask & bit) != 0U);
    if (keys[k].kind != JitSortKeyKind::kNull && !is_const_null &&
        col_vals[k] == nullptr) {
      return false;
    }
  }
  return true;
}
}  // namespace

const SortKeyLayout& JitInt64Kernels::SortLayout() const noexcept {
  static const SortKeyLayout kEmpty{};
  return impl_ ? impl_->sort_layout : kEmpty;
}

bool JitInt64Kernels::EncodeSortKeysColumns(
    const SortColumnArgs& args) const noexcept {
  if (!impl_ || !impl_->sort_layout.Valid()) {
    return false;
  }
  const SortKeyLayout& layout = impl_->sort_layout;
  if (args.out_needs_tiebreak != nullptr) {
    *args.out_needs_tiebreak = 0;
  }
  if (args.out_diff_mask != nullptr) {
    std::memset(args.out_diff_mask, 0, layout.key_width);
  }
  if (args.count == 0) {
    return true;
  }
  const span<const JitSortKeySpec> keys(impl_->sort_specs.data(),
                                        layout.key_count);
  if (args.out_keys == nullptr ||
      !ValidateSortColInputs(keys, args.col_vals, args.const_mask,
                             args.const_null_mask)) {
    return false;
  }
  constexpr auto kV = Impl::SortStageVariant::kNormCols;
  constexpr auto kIdx = static_cast<size_t>(kV);
  void* raw_fn = impl_->sort_fns[kIdx].load(std::memory_order_acquire);
#ifdef TINYLAMB_HAS_LLVM
  if (raw_fn == nullptr) raw_fn = impl_->EnsureSortVariant(kV);
#endif
  if (raw_fn == nullptr) return false;
#ifdef TINYLAMB_HAS_LLVM
  if (impl_->sort_jits[kIdx])
    impl_->sort_jits[kIdx]->RecordExecution(args.count);
#endif
  const Impl::SortColDesc desc{args.col_vals,        args.col_nulls,
                               args.selection,       args.const_mask,
                               args.const_null_mask, 0};
  const uint64_t tb = CallJit(reinterpret_cast<Impl::SortNormColsFn>(raw_fn),
                              U64(args.count), &desc, args.out_keys);
  if (args.out_needs_tiebreak != nullptr) {
    *args.out_needs_tiebreak = static_cast<uint8_t>(tb != 0ULL ? 1U : 0U);
  }
  ComputeSortDiffMask(args.out_keys, args.count, layout.key_width,
                      args.out_diff_mask);
  return true;
}

bool JitInt64Kernels::EncodeSortKeysRows(
    const SortRowArgs& args) const noexcept {
  if (!impl_ || !impl_->sort_layout.Valid()) {
    return false;
  }
  const SortKeyLayout& layout = impl_->sort_layout;
  if (args.out_needs_tiebreak != nullptr) {
    *args.out_needs_tiebreak = 0;
  }
  if (args.out_diff_mask != nullptr) {
    std::memset(args.out_diff_mask, 0, layout.key_width);
  }
  if (args.count == 0) {
    return true;
  }
  if (args.row_ptrs == nullptr || args.out_keys == nullptr) {
    return false;
  }
  constexpr auto kV = Impl::SortStageVariant::kNormRows;
  constexpr auto kIdx = static_cast<size_t>(kV);
  void* raw_fn = impl_->sort_fns[kIdx].load(std::memory_order_acquire);
#ifdef TINYLAMB_HAS_LLVM
  if (raw_fn == nullptr) raw_fn = impl_->EnsureSortVariant(kV);
#endif
  if (raw_fn == nullptr) return false;
#ifdef TINYLAMB_HAS_LLVM
  if (impl_->sort_jits[kIdx])
    impl_->sort_jits[kIdx]->RecordExecution(args.count);
#endif
  const uint64_t tb = CallJit(reinterpret_cast<Impl::SortNormRowsFn>(raw_fn),
                              U64(args.count), args.row_ptrs, args.out_keys);
  if (tb == UINT64_MAX) {
    return false;
  }
  if (args.out_needs_tiebreak != nullptr) {
    *args.out_needs_tiebreak = static_cast<uint8_t>(tb != 0ULL ? 1U : 0U);
  }
  ComputeSortDiffMask(args.out_keys, args.count, layout.key_width,
                      args.out_diff_mask);
  return true;
}

size_t JitInt64Kernels::FilterTopNFenceColumns(
    const SortFenceArgs& args) const noexcept {
  if (!impl_ || !impl_->sort_layout.Valid()) {
    return SIZE_MAX;
  }
  const SortKeyLayout& layout = impl_->sort_layout;
  if (args.out_needs_tiebreak != nullptr) {
    *args.out_needs_tiebreak = 0;
  }
  if (args.count == 0) {
    return 0;
  }
  const span<const JitSortKeySpec> keys(impl_->sort_specs.data(),
                                        layout.key_count);
  if (args.fence_key == nullptr || args.out_rows == nullptr ||
      !ValidateSortColInputs(keys, args.col_vals, args.const_mask,
                             args.const_null_mask)) {
    return SIZE_MAX;
  }
  constexpr auto kV = Impl::SortStageVariant::kFenceCols;
  constexpr auto kIdx = static_cast<size_t>(kV);
  void* raw_fn = impl_->sort_fns[kIdx].load(std::memory_order_acquire);
#ifdef TINYLAMB_HAS_LLVM
  if (raw_fn == nullptr) raw_fn = impl_->EnsureSortVariant(kV);
#endif
  if (raw_fn == nullptr) return SIZE_MAX;
  const bool strict_less = args.allow_equal_skip && layout.all_fixed_width;
  const bool need_rest =
      args.out_keys != nullptr || args.out_needs_tiebreak != nullptr;
  const uint64_t flags = (strict_less ? uint64_t{1} : uint64_t{0}) |
                         (need_rest ? uint64_t{2} : uint64_t{0});
#ifdef TINYLAMB_HAS_LLVM
  if (impl_->sort_jits[kIdx])
    impl_->sort_jits[kIdx]->RecordExecution(args.count);
#endif
  const Impl::SortFenceDesc desc{
      args.col_vals, args.col_nulls,  args.selection,       args.fence_key,
      args.out_keys, args.const_mask, args.const_null_mask, flags};
  uint8_t tb = 0;
  const uint64_t out_n =
      CallJit(reinterpret_cast<Impl::SortFenceColsFn>(raw_fn), U64(args.count),
              &desc, args.out_rows, &tb);
  if (args.out_needs_tiebreak != nullptr) {
    *args.out_needs_tiebreak = tb != 0U ? 1U : 0U;
  }
  return static_cast<size_t>(out_n);
}

int32_t JitInt64Kernels::CompareSortRows(const uint8_t* lhs,
                                         const uint8_t* rhs) const noexcept {
  if (lhs == rhs) {
    return 0;
  }
  if (lhs == nullptr) {
    return -1;
  }
  if (rhs == nullptr) {
    return 1;
  }
  assert(impl_ && impl_->sort_layout.Valid());
  if (!impl_ || !impl_->sort_layout.Valid()) {
    return 0;
  }
  constexpr auto kV = Impl::SortStageVariant::kCmpRows;
  constexpr auto kIdx = static_cast<size_t>(kV);
  void* raw_fn = impl_->sort_fns[kIdx].load(std::memory_order_acquire);
#ifdef TINYLAMB_HAS_LLVM
  if (raw_fn == nullptr) raw_fn = impl_->EnsureSortVariant(kV);
#endif
  if (raw_fn == nullptr) {
    return CompareSortRowsTierC0(
        span(impl_->sort_specs.data(), impl_->sort_layout.key_count), lhs, rhs);
  }
#ifdef TINYLAMB_HAS_LLVM
  if (impl_->sort_jits[kIdx]) impl_->sort_jits[kIdx]->RecordExecution(1);
#endif
  return CallJit(reinterpret_cast<Impl::SortCmpRowsFn>(raw_fn), lhs, rhs);
}

#ifdef TINYLAMB_HAS_LLVM
namespace {
using DictFilterU8Fn = uint64_t (*)(const uint8_t*, const uint64_t*,
                                    const uint8_t*, uint64_t, uint32_t*);
using DictFilterU8Cache =
    jit_detail::SingleflightJitCache<uint8_t, CompiledModPtr>;

DictFilterU8Cache& DictFilterU8JitCache() {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const cache = new DictFilterU8Cache(8, size_t{4} << 20);
  return *cache;
}

CompiledModPtr EmitDictFilterU8Module(jit_detail::JitCompileTier tier) {
  if constexpr (std::endian::native != std::endian::little) {
    return nullptr;
  } else {
    InitializeLlvm();
    const auto feats_opt = jit_detail::TryGetHostTargetFeaturesLE();
    if (!feats_opt.has_value()) {
      return nullptr;
    }
    const std::string_view feats = *feats_opt;
    const unsigned w = jit_detail::SimdLaneWidth8(feats);
    if (w != 16U && w != 32U && w != 64U) {
      return nullptr;
    }
    IrUnit u("tinylamb_dict_filter_u8");
    auto* fty = llvm::FunctionType::get(
        u.i64, {u.ptr, u.ptr, u.ptr, u.i64, u.ptr}, false);
    auto* fn = llvm::Function::Create(fty, llvm::Function::ExternalLinkage,
                                      "tinylamb_dict_filter_u8", *u.mod);
    fn->addFnAttr(llvm::Attribute::NoUnwind);
    fn->addFnAttr(llvm::Attribute::WillReturn);
    if (tier != jit_detail::JitCompileTier::kTierD) {
      for (unsigned i : {0U, 1U, 2U, 4U}) {
        jit_detail::AddNoCaptureParamAttr(fn, i);
      }
      fn->addParamAttr(0, llvm::Attribute::ReadOnly);
      fn->addParamAttr(1, llvm::Attribute::ReadOnly);
      fn->addParamAttr(2, llvm::Attribute::ReadOnly);
      fn->addParamAttr(4, llvm::Attribute::WriteOnly);
    }
    Val* codes = fn->getArg(0);
    Val* null_bm = fn->getArg(1);
    Val* bitset32 = fn->getArg(2);
    Val* count = fn->getArg(3);
    Val* out_rows = fn->getArg(4);

    auto* entry = u.BB(fn, "entry");
    auto* vec_hdr = u.BB(fn, "vec.hdr");
    auto* vec_body = u.BB(fn, "vec.body");
    auto* vec_null = u.BB(fn, "vec.null");
    auto* vec_emit = u.BB(fn, "vec.emit");
    auto* emit_hdr = u.BB(fn, "emit.hdr");
    auto* emit_body = u.BB(fn, "emit.body");
    auto* vec_latch = u.BB(fn, "vec.latch");
    auto* tail_hdr = u.BB(fn, "tail.hdr");
    auto* tail_body = u.BB(fn, "tail.body");
    auto* tail_check = u.BB(fn, "tail.check");
    auto* tail_store = u.BB(fn, "tail.store");
    auto* tail_next = u.BB(fn, "tail.next");
    auto* done = u.BB(fn, "done");

    SetIP(u, entry);
    auto* v16_ty = llvm::FixedVectorType::get(u.i8, 16);
    auto* vw_ty = llvm::FixedVectorType::get(u.i8, w);
    auto* mask_ty = w == 64U ? u.i64 : (w == 32U ? u.i32 : u.i16);
    const unsigned shift_w = w == 64U ? 6U : (w == 32U ? 5U : 4U);
    const uint64_t all_w_bits = w == 64U ? ~uint64_t{0} : ((1ULL << w) - 1ULL);

    auto bcast16 = [&](Val* v16) -> Val* {
      if (w == 16U) return v16;
      std::vector<int> idx;
      idx.reserve(w);
      for (unsigned j = 0; j < w; ++j) idx.push_back(static_cast<int>(j & 15U));
      return u.b.CreateShuffleVector(v16, v16, idx);
    };
    auto* tbl0_16 = u.b.CreateAlignedLoad(v16_ty, bitset32, llvm::Align(1));
    auto* tbl1_16 = u.b.CreateAlignedLoad(
        v16_ty, u.b.CreateInBoundsGEP(u.i8, bitset32, u.I64(16)),
        llvm::Align(1));
    const std::array<uint8_t, 16> pow2_arr = {1, 2, 4, 8, 16, 32, 64, 128,
                                              1, 2, 4, 8, 16, 32, 64, 128};
    Val* tbl0 = bcast16(tbl0_16);
    Val* tbl1 = bcast16(tbl1_16);
    Val* pow2 = bcast16(llvm::ConstantDataVector::get(*u.ctx, pow2_arr));
    Val* splat3 = llvm::ConstantVector::getSplat(
        llvm::ElementCount::getFixed(w), u.b.getInt8(3));
    Val* splat7 = llvm::ConstantVector::getSplat(
        llvm::ElementCount::getFixed(w), u.b.getInt8(7));
    Val* splat16 = llvm::ConstantVector::getSplat(
        llvm::ElementCount::getFixed(w), u.b.getInt8(16));
    Val* splat80 = llvm::ConstantVector::getSplat(
        llvm::ElementCount::getFixed(w), u.b.getInt8(0x80));
    Val* vzero = llvm::Constant::getNullValue(vw_ty);
    Val* has_null = u.Ne(null_bm, llvm::ConstantPointerNull::get(u.ptr));
    Br(u, vec_hdr);

    SetIP(u, vec_hdr);
    auto* i_vec = u.b.CreatePHI(u.i64, 2, "i.vec");
    auto* o_vec = u.b.CreatePHI(u.i64, 2, "o.vec");
    i_vec->addIncoming(u.I64(0), entry);
    o_vec->addIncoming(u.I64(0), entry);
    CBr(u, u.Ule(u.Add(i_vec, u.I64(w)), count), vec_body, tail_hdr);

    SetIP(u, vec_body);
    auto* code_v = u.b.CreateAlignedLoad(
        vw_ty, u.b.CreateInBoundsGEP(u.i8, codes, i_vec), llvm::Align(1));
    Val* byte_idx = u.b.CreateLShr(code_v, splat3);
#if defined(__x86_64__) || defined(_M_X64)
    Val* idx0 = u.b.CreateSelect(u.b.CreateICmpUGE(byte_idx, splat16), splat80,
                                 byte_idx);
#else
    Val* idx0 = byte_idx;
#endif
    Val* idx1 = u.b.CreateSub(byte_idx, splat16);
    Val* b0 = u.TryEmitSimdByteLutVec(tbl0, idx0, w, feats);
    Val* b1 = u.TryEmitSimdByteLutVec(tbl1, idx1, w, feats);
    if (b0 == nullptr || b1 == nullptr) {
      return nullptr;
    }
    Val* byte_val = u.b.CreateOr(b0, b1);
    Val* bit_mask =
        u.TryEmitSimdByteLutVec(pow2, u.b.CreateAnd(code_v, splat7), w, feats);
    if (bit_mask == nullptr) {
      return nullptr;
    }
    Val* hit_v = u.b.CreateICmpNE(u.b.CreateAnd(byte_val, bit_mask), vzero);
    Val* hit_raw = u.b.CreateBitCast(hit_v, mask_ty);
    Val* hit_m = u.b.CreateZExt(hit_raw, u.i64);
    CBr(u, has_null, vec_null, vec_emit);

    SetIP(u, vec_null);
    Val* nw_ptr =
        u.b.CreateInBoundsGEP(mask_ty, null_bm, u.LShr(i_vec, u.I64(shift_w)));
    Val* nw = u.b.CreateZExt(
        u.b.CreateAlignedLoad(mask_ty, nw_ptr, llvm::Align(w / 8U)), u.i64);
    Val* masked_m = u.And(hit_m, u.Xor(nw, u.I64(all_w_bits)));
    Br(u, vec_emit);

    SetIP(u, vec_emit);
    Val* live_m = u.Phi2(u.i64, hit_m, vec_body, masked_m, vec_null);
    Br(u, emit_hdr);

    SetIP(u, emit_hdr);
    auto* m_phi = u.b.CreatePHI(u.i64, 2, "m.phi");
    auto* o_emit = u.b.CreatePHI(u.i64, 2, "o.emit");
    m_phi->addIncoming(live_m, vec_emit);
    o_emit->addIncoming(o_vec, vec_emit);
    CBr(u, u.Ne(m_phi, u.I64(0)), emit_body, vec_latch);

    SetIP(u, emit_body);
    Val* bit = u.b.CreateCall(u.Intrinsic(Intr::cttz, {u.i64}),
                              {m_phi, u.b.getTrue()});
    Val* row_u32 = u.b.CreateTrunc(u.Add(i_vec, bit), u.i32);
    auto* st = u.b.CreateStore(row_u32,
                               u.b.CreateInBoundsGEP(u.i32, out_rows, o_emit));
    st->setAlignment(llvm::Align(alignof(uint32_t)));
    m_phi->addIncoming(u.And(m_phi, u.Sub(m_phi, u.I64(1))), emit_body);
    o_emit->addIncoming(u.Add(o_emit, u.I64(1)), emit_body);
    Br(u, emit_hdr);

    SetIP(u, vec_latch);
    i_vec->addIncoming(u.Add(i_vec, u.I64(w)), vec_latch);
    o_vec->addIncoming(o_emit, vec_latch);
    Br(u, vec_hdr);

    SetIP(u, tail_hdr);
    auto* i_tail = u.b.CreatePHI(u.i64, 2, "i.tail");
    auto* o_tail = u.b.CreatePHI(u.i64, 2, "o.tail");
    i_tail->addIncoming(i_vec, vec_hdr);
    o_tail->addIncoming(o_vec, vec_hdr);
    CBr(u, u.Ult(i_tail, count), tail_body, done);

    SetIP(u, tail_body);
    auto* t_null_chk = u.BB(fn, "tail.null");
    CBr(u, has_null, t_null_chk, tail_check);

    SetIP(u, t_null_chk);
    Val* t_nw = u.LoadAt(u.i64, null_bm, u.LShr(i_tail, u.I64(6)));
    Val* t_is_null =
        u.Ne(u.And(u.LShr(t_nw, u.And(i_tail, u.I64(63))), u.I64(1)), u.I64(0));
    CBr(u, t_is_null, tail_next, tail_check);

    SetIP(u, tail_check);
    Val* tc = u.Z64(u.LoadAt(u.i8, codes, i_tail));
    Val* t_byte = u.Z64(u.LoadAt(u.i8, bitset32, u.LShr(tc, u.I64(3))));
    Val* t_hit =
        u.Ne(u.And(u.LShr(t_byte, u.And(tc, u.I64(7))), u.I64(1)), u.I64(0));
    CBr(u, t_hit, tail_store, tail_next);

    SetIP(u, tail_store);
    auto* tst = u.b.CreateStore(u.b.CreateTrunc(i_tail, u.i32),
                                u.b.CreateInBoundsGEP(u.i32, out_rows, o_tail));
    tst->setAlignment(llvm::Align(alignof(uint32_t)));
    Val* o_inc = u.Add(o_tail, u.I64(1));
    Br(u, tail_next);

    SetIP(u, tail_next);
    auto* o_next = u.b.CreatePHI(u.i64, 3, "o.next");
    o_next->addIncoming(o_tail, t_null_chk);
    o_next->addIncoming(o_tail, tail_check);
    o_next->addIncoming(o_inc, tail_store);
    i_tail->addIncoming(u.Add(i_tail, u.I64(1)), tail_next);
    o_tail->addIncoming(o_next, tail_next);
    Br(u, tail_hdr);

    SetIP(u, done);
    Ret(u, o_tail);
    return u.Compile("tinylamb_dict_filter_u8", tier);
  }
}
}  // namespace

std::optional<uint64_t> JitInt64Kernels::FilterDictCodesU8(
    const uint8_t* codes, const uint64_t* null_bm, const uint8_t* bitset32,
    uint64_t count, uint32_t* out_rows) noexcept {
  if (count == 0) {
    return uint64_t{0};
  }
  if (codes == nullptr || bitset32 == nullptr || out_rows == nullptr ||
      count > uint64_t{UINT32_MAX} || !Available()) {
    return std::nullopt;
  }
  if constexpr (std::endian::native != std::endian::little) {
    return std::nullopt;
  } else {
    try {
      const auto tier =
          jit_detail::ResolveJitCompileTier(jit_detail::JitCompileTier::kTierA);
      const auto key =
          static_cast<uint8_t>((static_cast<unsigned>(tier) << 1U) |
                               (jit_detail::IsJitOptDisabled() ? 1U : 0U));
      auto handle = DictFilterU8JitCache().GetOrCompile(
          key, [tier] { return EmitDictFilterU8Module(tier); },
          [](const CompiledModPtr& h) noexcept {
            return h ? h->ChargedBytes() : size_t{0};
          });
      if (!handle) {
        return std::nullopt;
      }
      auto fn = handle->Lookup<DictFilterU8Fn>("tinylamb_dict_filter_u8");
      if (fn == nullptr) {
        return std::nullopt;
      }
      handle->RecordExecution(count);
      return CallJit(fn, codes, null_bm, bitset32, count, out_rows);
    } catch (...) {
      return std::nullopt;
    }
  }
}
#else
std::optional<uint64_t> JitInt64Kernels::FilterDictCodesU8(const uint8_t*,
                                                           const uint64_t*,
                                                           const uint8_t*,
                                                           uint64_t count,
                                                           uint32_t*) noexcept {
  if (count == 0) {
    return uint64_t{0};
  }
  return std::nullopt;
}
#endif

size_t JitDefaultThresholdRows() noexcept {
  return ParseJitRowThresholdEnv("TINYLAMB_JIT_THRESHOLD_ROWS", 1'024);
}
size_t JitEarlyPromotionRows() noexcept {
  return ParseJitRowThresholdEnv("TINYLAMB_JIT_EARLY_PROMOTION_ROWS", 1'024);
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
      if (inputs_[i] == Input::kStage) {
        const auto consumed = calls[kTryStage](frame, i);
        if (consumed < 0) return;
        if (consumed > 0) {
          const uint32_t span = static_cast<uint32_t>(consumed);
          if (span > inputs_.size() - i) return;
          i += span - 1U;
          continue;
        }
      }
      if (inputs_[i] == Input::kSelection || inputs_[i] == Input::kStage) {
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
