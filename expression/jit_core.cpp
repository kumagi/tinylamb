/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/jit_internal.hpp"
#include "expression/partial_sum_avg_header.hpp"
#ifdef TINYLAMB_HAS_LLVM
#include <sys/mman.h>
#include <unistd.h>

#include <thread>
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wcpp"
#include <llvm/ExecutionEngine/JITLink/JITLinkMemoryManager.h>
#include <llvm/ExecutionEngine/Orc/Shared/AllocationActions.h>
#include <llvm/ExecutionEngine/Orc/Shared/MemoryFlags.h>
#include <llvm/IR/LegacyPassManager.h>
#include <llvm/IR/Verifier.h>
#include <llvm/Passes/PassBuilder.h>
#include <llvm/Support/MemoryBuffer.h>
#ifdef TINYLAMB_HAS_RUNTIME_BC
#include "jit_runtime_bc_data.hpp"
#endif
#include <llvm/Support/Memory.h>
#include <llvm/Support/MemoryBuffer.h>
#include <llvm/Support/SmallVectorMemoryBuffer.h>
#include <llvm/Support/TargetSelect.h>
#include <llvm/Target/TargetMachine.h>
#pragma GCC diagnostic pop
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
  } else if (id == ScalarFunctionId::kInternalScalePartialSum) {
    if (!bytes) {
      return StatusError(StatusCode::kInvalidArgument,
                         "__scale_partial_sum requires a BYTES state");
    }
    PartialSumAvgHeader hdr;
    if (arg >= 0 && input.size() == PartialSumAvgHeader::kByteSize &&
        TryDecodePartialSumAvgHeader(input, &hdr) &&
        (IsValidSignedInt64Partial(hdr) || IsValidUint64Partial(hdr))) {
      if (arg == 0 || hdr.count == 0) {
        return static_cast<const StringSlice*>(nullptr);
      }
      if (arg == 1) {
        result = Borrow(input);
      } else {
        const auto uw = static_cast<uint64_t>(arg);
        platform::Int128 new_total = 0;
        if (uw > static_cast<uint64_t>(INT64_MAX) /
                     static_cast<uint64_t>(hdr.count) ||
            __builtin_mul_overflow(hdr.int_total,
                                   static_cast<platform::Int128>(arg),
                                   &new_total)) {
          return StatusError(StatusCode::kIsInfinity,
                             "aggregate count overflow");
        }
        const auto new_count =
            static_cast<int64_t>(static_cast<uint64_t>(hdr.count) * uw);
        result = MakeSlice(PartialSumAvgHeader::kByteSize, [&](char* dst) {
          EncodePartialSumAvgHeader(dst, new_count, new_total, hdr.flags);
        });
      }
    } else {
      ASSIGN_OR_RETURN(Value, scaled, ScalePartialSumAvgBlob(input, arg));
      if (scaled.IsNull()) {
        return static_cast<const StringSlice*>(nullptr);
      }
      const std::string_view sv = scaled.value.varchar_value;
      result = MakeSlice(sv.size(), [&](char* dst) {
        std::memcpy(dst, sv.data(), sv.size());
      });
    }
  } else {
    return Status::kCorrupt;
  }
  if (!result) return GetStatus();
  return result;
}

namespace jit_detail {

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
}  // namespace jit_detail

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
                (jit_detail::kLikeDescKindSuffix
                 << jit_detail::kLikeDescKindShift) |
                static_cast<uint64_t>(LambScalar::kDerivedErrOk));
            break;
          }
          if (compiled->kind == kContains && compiled->literal.size() >= 2 &&
              compiled->literal.size() - 1 <= 255) {
            const size_t lead_pct = pat.find_first_not_of('%');
            if (lead_pct != std::string_view::npos &&
                lead_pct < (size_t{1} << 24U)) {
              const auto b0 = static_cast<uint8_t>(compiled->literal.front());
              const auto b1 = static_cast<uint8_t>(compiled->literal.back());
              const uint64_t off_diff = compiled->literal.size() - 1;
              const uint64_t ascii_flag =
                  std::ranges::all_of(compiled->literal,
                                      [](unsigned char c) { return c < 0x80U; })
                      ? jit_detail::kLikeDescAsciiLiteral
                      : 0ULL;
              words[dst] = std::bit_cast<int64_t>(
                  static_cast<uint64_t>(compiled->literal.size()));
              words[dst + 1] = std::bit_cast<int64_t>(
                  (jit_detail::kLikeDescKindContains
                   << jit_detail::kLikeDescKindShift) |
                  ascii_flag | (uint64_t{b0} << 16U) | (uint64_t{b1} << 24U) |
                  (off_diff << 32U) |
                  (static_cast<uint64_t>(lead_pct)
                   << jit_detail::kLikeDescContainsOffShift) |
                  static_cast<uint64_t>(LambScalar::kDerivedErrOk));
              break;
            }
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
                                       : jit_detail::kLikeDescAffixHasInterior;
            words[dst] = std::bit_cast<int64_t>(packed);
            words[dst + 1] = std::bit_cast<int64_t>(
                (jit_detail::kLikeDescKindAffix
                 << jit_detail::kLikeDescKindShift) |
                extra | static_cast<uint64_t>(LambScalar::kDerivedErrOk));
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
        const jit_detail::SignedDivMagicI64 magic =
            jit_detail::ComputeSignedDivMagicI64(words[inst.rhs]);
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
thread_local std::atomic<uint64_t>* g_tls_jit_compile_ns{nullptr};
thread_local std::atomic<uint64_t>* g_tls_jit_compiles{nullptr};
}  // namespace

ScopedThreadJitCompileSink::ScopedThreadJitCompileSink(
    std::atomic<uint64_t>* compile_ns, std::atomic<uint64_t>* compiles) noexcept
    : prev_ns_(g_tls_jit_compile_ns), prev_compiles_(g_tls_jit_compiles) {
  g_tls_jit_compile_ns = compile_ns;
  g_tls_jit_compiles = compiles;
}

ScopedThreadJitCompileSink::~ScopedThreadJitCompileSink() noexcept {
  g_tls_jit_compile_ns = prev_ns_;
  g_tls_jit_compiles = prev_compiles_;
}

void ScopedThreadJitCompileSink::RecordCompileNs(uint64_t ns) noexcept {
  if (g_tls_jit_compiles != nullptr) {
    g_tls_jit_compiles->fetch_add(1, kRlx);
  }
  if (g_tls_jit_compile_ns != nullptr && ns > 0) {
    g_tls_jit_compile_ns->fetch_add(ns, kRlx);
  }
}

bool ScopedThreadJitCompileSink::HasActiveSink() noexcept {
  return g_tls_jit_compile_ns != nullptr || g_tls_jit_compiles != nullptr;
}

namespace {
#ifdef TINYLAMB_HAS_LLVM
namespace fs = std::filesystem;
using std::make_unique;
using std::pair;
using std::string;
using std::unique_ptr;
using std::vector;
inline constexpr auto kRelaxed = kRlx;
#endif
// Packed atomic state: ((observed_gen + 1) << 8) | value_byte.
// Adding 1 ensures state == 0 forces an initial lookup when EnvGeneration == 0.
struct CachedEnvByte {
  const char* name;
  uint8_t (*read)(const char*) noexcept;
  std::atomic<uint64_t> state{0};
  constexpr CachedEnvByte(const char* n,
                          uint8_t (*r)(const char*) noexcept) noexcept
      : name(n), read(r) {}
  [[nodiscard]] uint8_t Get() noexcept {
    uint64_t gen = platform::EnvGeneration();
    uint64_t snap = state.load(kAcq);
    for (;;) {
      const uint64_t tag = gen + 1ULL;
      if ((snap >> 8) == tag) return static_cast<uint8_t>(snap & 0xFFULL);
      const uint8_t val = read(name);
      if (const uint64_t post = platform::EnvGeneration(); post != gen) {
        gen = post;
        continue;
      }
      const uint64_t desired = (tag << 8) | val;
      while ((snap >> 8) < tag) {
        if (state.compare_exchange_weak(snap, desired, kRel, kAcq)) {
          return val;
        }
      }
      if ((snap >> 8) != tag) gen = platform::EnvGeneration();
    }
  }
};
#ifdef TINYLAMB_HAS_LLVM
uint8_t ReadEnvBoolByte(const char* name) noexcept {
  return platform::EnvTruthy(name) ? 1U : 0U;
}
CachedEnvByte g_disable_jit_opt_env{"TINYLAMB_JIT_DISABLE_OPT",
                                    &ReadEnvBoolByte};
CachedEnvByte g_jit_sync_env{"TINYLAMB_JIT_SYNC", &ReadEnvBoolByte};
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

uint8_t ReadJitTierEnv(const char* name) noexcept {
  const char* raw = platform::GetEnv(name);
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
CachedEnvByte g_jit_tier_env{"TINYLAMB_JIT_TIER", &ReadJitTierEnv};

uint8_t ReadPreferVectorWidthEnv(const char* name) noexcept {
  const char* raw = platform::GetEnv(name);
  if (raw == nullptr || raw[0] == '\0') return 0;
  const string_view sv(raw);
  return sv == "256" ? 1U : (sv == "512" ? 2U : 0U);
}
CachedEnvByte g_prefer_vector_width_env{"TINYLAMB_JIT_PREFER_VECTOR_WIDTH",
                                        &ReadPreferVectorWidthEnv};

#ifdef TINYLAMB_HAS_LLVM
// Lean middle-end pipelines for Tier A (M5/M11/A7-1):
//  - `kTierAVecPipeline` (explicit-SIMD & grouped-agg kernels): links/inlines
//    any `.bc` helpers, runs reassociate + unswitch + LICM + post-LICM
//    early-cse<memssa> (M14) + indvars + loop-deletion + sccp +
//    correlated-propagation + constraint-elimination + metadata-guided
//    loop-unroll (no peeling/runtime/partial heuristics) + dse + bdce + adce
//    without LoopVectorize, SLPVectorize, or GVN LoadPRE (which hoists
//    intentionally deferred cold-branch loads into preheaders and causes GPR
//    spills).
inline constexpr llvm::StringLiteral kTierAVecPipeline =
    "always-inline,function(sroa,early-cse<memssa>,"
    "instcombine<no-verify-fixpoint>,simplifycfg,reassociate,"
    "loop-mssa(loop-rotate,simple-loop-unswitch<nontrivial>,licm),"
    "early-cse<memssa>,"
    "loop(indvars),simplifycfg,loop(loop-deletion),"
    "sccp,correlated-propagation,constraint-elimination,"
    "loop-unroll<no-peeling;no-runtime;no-partial;no-upperbound;O0>,"
    "dse,bdce,adce,instcombine<no-verify-fixpoint>,simplifycfg)";
inline constexpr llvm::StringLiteral kTierAScalarPipeline =
    "always-inline,function(sroa,early-cse<memssa>,"
    "instcombine<no-verify-fixpoint>,simplifycfg,reassociate,"
    "loop-mssa(loop-rotate,simple-loop-unswitch<nontrivial>,licm),"
    "simplifycfg,loop(loop-deletion),"
    "sccp,correlated-propagation,constraint-elimination,"
    "early-cse<memssa>,instcombine<no-verify-fixpoint>,slp-vectorizer,"
    "loop-unroll,instcombine<no-verify-fixpoint>,dse,bdce,adce,simplifycfg)";
inline constexpr llvm::StringLiteral kTierDPipeline = "function(mem2reg)";

// A7-2: Selectively links and internalizes embedded runtime bitcode helpers
// (`TinylambBc*`) into `module` only when `module` declares at least one such
// helper. Pure integer/SIMD modules without `TinylambBc*` declarations pay
// zero parsing/linking cost.
bool LinkRuntimeBitcodeIfNeeded(llvm::Module& module, llvm::StringRef cpu,
                                llvm::StringRef features, JitCompileTier tier) {
#ifdef TINYLAMB_HAS_RUNTIME_BC
  bool needs_bc = false;
  for (const auto& fn : module) {
    if (fn.isDeclaration() && fn.getName().starts_with("TinylambBc")) {
      needs_bc = true;
      break;
    }
  }
  if (!needs_bc) return true;

  auto buf = llvm::MemoryBuffer::getMemBuffer(
      llvm::StringRef(reinterpret_cast<const char*>(kTinylambRuntimeBc),
                      kTinylambRuntimeBcSize),
      "tinylamb_runtime_bc", /*RequiresNullTerminator=*/false);
  auto bc_or_err =
      llvm::parseBitcodeFile(buf->getMemBufferRef(), module.getContext());
  if (!bc_or_err) {
    llvm::consumeError(bc_or_err.takeError());
    return false;
  }
  std::unique_ptr<llvm::Module> bc_mod = std::move(*bc_or_err);
  bc_mod->setDataLayout(module.getDataLayout());
  bc_mod->setTargetTriple(module.getTargetTriple());
  for (auto& fn : *bc_mod) {
    if (!fn.isDeclaration()) {
      fn.removeFnAttr("target-cpu");
      fn.removeFnAttr("target-features");
      fn.addFnAttr("target-cpu", cpu);
      fn.addFnAttr("target-features", features);
      fn.removeFnAttr(llvm::Attribute::NoInline);
      fn.removeFnAttr(llvm::Attribute::OptimizeNone);
    }
  }
  // Record previously defined function names so newly linked bitcode helpers
  // can be internalized cleanly without touching the module's public entries.
  std::unordered_set<std::string> orig_defs;
  for (const auto& fn : module) {
    if (!fn.isDeclaration()) orig_defs.insert(fn.getName().str());
  }
  if (llvm::Linker::linkModules(module, std::move(bc_mod),
                                llvm::Linker::Flags::LinkOnlyNeeded)) {
    return false;
  }
  for (auto& fn : module) {
    if (fn.isDeclaration()) continue;
    if (orig_defs.contains(fn.getName().str())) continue;
    fn.setLinkage(llvm::GlobalValue::InternalLinkage);
    fn.setComdat(nullptr);
    fn.setDSOLocal(true);
    if (tier != JitCompileTier::kTierD) {
      fn.addFnAttr(llvm::Attribute::AlwaysInline);
    } else {
      fn.removeFnAttr(llvm::Attribute::AlwaysInline);
    }
  }
  // Keep call sites' calling conventions synchronized with both internalized
  // bitcode helpers and any cold preserve_most declarations pulled in by them.
  for (auto& fn : module) {
    if (fn.isDeclaration()) continue;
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
  return true;
#else
  (void)module;
  (void)cpu;
  (void)features;
  (void)tier;
  return true;
#endif
}

void DisableLoopVectorization(llvm::Function& fn) {
  llvm::SmallVector<pair<const llvm::BasicBlock*, const llvm::BasicBlock*>, 8>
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
      const bool keep_align = fn.hasParamAttribute(i, Attr::ByVal) ||
                              fn.hasParamAttribute(i, Attr::StructRet);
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
  const uint8_t test_ov = g_test_tier_override.load(kAcq);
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
  g_test_tier_override.store(prev_, kRel);
}
JitCacheRegistry& JitCacheRegistry::Global() {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const instance = new JitCacheRegistry();
  static const ScopedReclaimHook hook(ReclaimStage::kCodegen, [](size_t n) {
    return instance->Reclaim(n, Mode::kReleaseCode);
  });
  return *instance;
}
void JitCacheRegistry::RegisterCache(ReclaimFn reclaim_fn,
                                     bool is_shared_child) {
  std::scoped_lock lk(mu_);
  auto& target = is_shared_child ? shared_child_reclaim_fns_ : reclaim_fns_;
  auto next = std::make_shared<vector<ReclaimFn>>();
  if (target) *next = *target;
  next->push_back(std::move(reclaim_fn));
  target = std::move(next);
}
namespace {
// Monotonic reclaim/slab-cap epoch (combined with ColumnarReleaseEpoch() in
// CurrentJitRetryEpoch() so transient slab/kColumnar shortfalls retry after
// reclaim or release rather than staying permanently latched).
}  // namespace
std::atomic<uint64_t> g_jit_reclaim_epoch{1};
std::atomic<uint64_t> g_jit_async_completions{0};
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
    g_jit_reclaim_epoch.fetch_add(1, kRel);
  }
  return freed;
}
#ifdef TINYLAMB_HAS_LLVM
CompiledModuleHandle::~CompiledModuleHandle() {
  if (const size_t ob = orphan_bytes_.load(kRlx); ob > 0) {
    JitCacheRegistry::Global().SubOrphanBytes(ob);
  }
  if (tracker_ != nullptr && !IsJitProcessExiting()) {
    SharedOrcJitEngine::Global().RemoveTracker(tracker_);
  }
  if (charged_to_budget_ && charged_bytes_ > 0) {
    ProcessMemoryBudget::Global().Release(MemoryPoolKind::kColumnar,
                                          charged_bytes_,
                                          MemoryReservePriority::kHigh);
  }
}
namespace {
thread_local bool g_is_jit_main_thread = false;
const bool g_jit_main_thread_marked = []() noexcept {
  g_is_jit_main_thread = true;
  return true;
}();

void ArmMainThreadJitExitGuard() noexcept {
  if (!g_is_jit_main_thread) return;
  struct MainThreadJitExitGuard {
    ~MainThreadJitExitGuard() noexcept {
      // Constructed after main() begins (and thus after parallel_work.cpp's
      // startup MainThreadBackgroundPoolShutdown), so C++ [basic.start.term]/2
      // runs this destructor FIRST: flag exit before joining background
      // workers so queued compiles drop and in-flight compiles bail out at the
      // next phase checkpoint instead of stalling short-lived CLI exit.
      JitProcessExitingFlag().store(true, kRel);
      StopBackgroundTasksForShutdown();
    }
  };
  static thread_local MainThreadJitExitGuard guard;
  (void)&guard;
}
}  // namespace

bool SubmitAsyncJitTask(std::function<void()> task) noexcept {
  if (IsJitProcessExiting() || !task) return false;
  ArmMainThreadJitExitGuard();
  try {
    return TrySubmitBackgroundTask([fn = std::move(task)]() noexcept {
      try {
        fn();
      } catch (...) {
      }
      g_jit_async_completions.fetch_add(1, kRel);
    });
  } catch (...) {
    return false;
  }
}

namespace {

std::atomic<SharedOrcJitEngine*> g_jit_engine_instance{nullptr};

void AppendJsonEscaped(string& out, string_view s) {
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

namespace {
thread_local uint64_t g_pending_double_range_proven = 0;
}  // namespace

class JitStatsRegistry {
 public:
  static JitStatsRegistry& Global() {
    // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
    static auto* const instance = new JitStatsRegistry();
    return *instance;
  }

  void Add(shared_ptr<JitKernelStatsEntry> entry) {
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
    acc.masks_hoisted += s.masks_hoisted;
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

  void RecordLambSsa(const std::shared_ptr<const CompiledModuleHandle>& handle,
                     const JitLambSsaStats& s) noexcept {
    const uint64_t pending = std::exchange(g_pending_double_range_proven, 0);
    if (!handle || !handle->StatsEntry()) return;
    std::scoped_lock lk(mu_);
    const auto& entry = handle->StatsEntry();
    entry->has_lamb_ssa = true;
    entry->lamb_ssa = s;
    const bool is_scalar_builder =
        entry->tag.starts_with("tinylamb_scalar_stage") ||
        entry->tag.starts_with("tinylamb_reduce_stage") ||
        entry->tag.starts_with("tinylamb_group_agg_fused");
    if (entry->tier != JitCompileTier::kTierD && is_scalar_builder) {
      entry->lamb_ssa.double_range_proven += pending;
    }
  }

  void RecordMonomorphicProbeSpec(
      const std::shared_ptr<const CompiledModuleHandle>& handle,
      uint64_t count) noexcept {
    if (!handle || !handle->StatsEntry() || count == 0) return;
    std::scoped_lock lk(mu_);
    const auto& entry = handle->StatsEntry();
    if (entry->tier == JitCompileTier::kTierD) return;
    entry->has_lamb_ssa = true;
    entry->lamb_ssa.monomorphic_probe_spec += count;
  }

  void RecordSparseTouchedSoa(
      const std::shared_ptr<const CompiledModuleHandle>& handle,
      uint64_t count) noexcept {
    if (!handle || !handle->StatsEntry() || count == 0) return;
    std::scoped_lock lk(mu_);
    const auto& entry = handle->StatsEntry();
    if (entry->tier == JitCompileTier::kTierD) return;
    entry->has_lamb_ssa = true;
    entry->lamb_ssa.sparse_touched_soa += count;
  }

  void Flush() noexcept {
    try {
      struct EntrySnapshot {
        shared_ptr<JitKernelStatsEntry> entry;
        bool has_lamb_ssa{false};
        JitLambSsaStats lamb_ssa{};
      };
      vector<EntrySnapshot> snapshot;
      std::unordered_map<string, StageOptStats> opt_snapshot;
      {
        std::scoped_lock lk(mu_);
        if (entries_.empty()) return;
        snapshot.reserve(entries_.size());
        for (auto& e : entries_) {
          snapshot.push_back(EntrySnapshot{
              .entry = e,
              .has_lamb_ssa = e->has_lamb_ssa,
              .lamb_ssa = e->lamb_ssa,
          });
        }
        opt_snapshot = stage_opt_by_dir_;
      }
      std::unordered_map<string, vector<EntrySnapshot>> by_dir;
      for (auto& s : snapshot) {
        by_dir[s.entry->dump_dir].push_back(std::move(s));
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
          const auto& snap = list[i];
          const auto& e = *snap.entry;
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
          json.push_back('}');
          if (snap.has_lamb_ssa) {
            const auto& ls = snap.lamb_ssa;
            json.append(",\"lamb_ssa\":{\"amac_loops_lowered\":");
            json.append(std::to_string(ls.amac_loops_lowered));
            json.append(",\"micro_buffers_inserted\":");
            json.append(std::to_string(ls.micro_buffers_inserted));
            json.append(",\"double_range_proven\":");
            json.append(std::to_string(ls.double_range_proven));
            json.append(",\"loop_unswitch\":");
            json.append(std::to_string(ls.loop_unswitch));
            json.append(",\"dead_regions_removed\":");
            json.append(std::to_string(ls.dead_regions_removed));
            json.append(",\"sparse_touched_soa\":");
            json.append(std::to_string(ls.sparse_touched_soa));
            json.append(",\"monomorphic_probe_spec\":");
            json.append(std::to_string(ls.monomorphic_probe_spec));
            json.append(",\"m13_licm_hoisted\":");
            json.append(std::to_string(ls.m13_licm_hoisted));
            json.push_back('}');
          }
          json.push_back('}');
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
        json.append(",\"masks_hoisted\":");
        json.append(std::to_string(so.masks_hoisted));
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
  vector<shared_ptr<JitKernelStatsEntry>> entries_;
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
    g_jit_engine_instance.store(engine, kRel);
    return engine;
  }();
  return *instance;
}
struct SharedOrcJitEngine::CompilerPool {
  static constexpr size_t kMaxPerTier = 16;
  // M12: bounded LLVMContext pool; retire each context after kMaxContextReuses
  // compiles so interned constants, types, and MDNodes stay strictly bounded.
  // At most EffectivePoolCap() (up to kMaxContexts) idle contexts (each <= 64
  // reuses) are retained outside ProcessMemoryBudget so cold/warm compiles
  // avoid allocator churn.
  static constexpr size_t kMaxContexts = 16;
  static constexpr uint32_t kMaxContextReuses = 64;
  static constexpr size_t kIdleEntryEstBytes = size_t{256} << 10;
  static constexpr size_t kIdleContextEstBytes = size_t{128} << 10;
  static constexpr size_t kPoolSlotCount = 4;  // TierA-Vec, TierA-Scalar, B, D
  static constexpr size_t SlotIndex(JitCompileTier tier,
                                    JitPipelineShape shape) noexcept {
    if (tier == JitCompileTier::kTierA) {
      return shape == JitPipelineShape::kScalar ? 1U : 0U;
    }
    return tier == JitCompileTier::kTierB ? 2U : 3U;
  }

  struct Entry {
    // Declaration order matters: mpm/AMs reference pb and tm, so tm dies last.
    std::unique_ptr<llvm::TargetMachine> tm;
    std::unique_ptr<llvm::PassBuilder> pb;
    llvm::LoopAnalysisManager lam;
    llvm::FunctionAnalysisManager fam;
    llvm::CGSCCAnalysisManager cgam;
    llvm::ModuleAnalysisManager mam;
    llvm::ModulePassManager mpm;
    bool pipeline_ready{false};

    bool EnsurePipeline(JitCompileTier tier, JitPipelineShape shape) {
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
            tier == JitCompileTier::kTierA
                ? (shape == JitPipelineShape::kScalar ? kTierAScalarPipeline
                                                      : kTierAVecPipeline)
                : kTierDPipeline;
        if (llvm::Error err = pb->parsePassPipeline(mpm, pipeline)) {
          llvm::consumeError(std::move(err));
          return false;
        }
      }
      pipeline_ready = true;
      return true;
    }

    void RunPipeline(JitCompileTier tier, llvm::Module& module) {
      if (tier == JitCompileTier::kTierB) {
        // LLVM's ModuleInlinerWrapperPass inside the default O2 pipeline is
        // single-use (mutates/moves its internal CGSCCPassManager on run()),
        // so construct a fresh MPM while reusing tm, pb, and registered AMs.
        pb->buildPerModuleDefaultPipeline(llvm::OptimizationLevel::O2)
            .run(module, mam);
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

  static size_t EffectivePoolCap() noexcept {
    try {
      return std::clamp<size_t>(ParallelWorkerCount(kMaxPerTier), size_t{1},
                                kMaxPerTier);
    } catch (...) {
      return size_t{4};
    }
  }

  static size_t CapFor(JitCompileTier tier) noexcept {
    return tier == JitCompileTier::kTierD ? size_t{1} : EffectivePoolCap();
  }

  std::unique_ptr<Entry> Acquire(
      JitCompileTier tier, JitPipelineShape shape,
      const llvm::orc::JITTargetMachineBuilder& jtmb) {
    if (IsJitProcessExiting()) return nullptr;
    const size_t idx = SlotIndex(tier, shape);
    std::unique_ptr<Entry> reused;
    {
      std::scoped_lock lk(mu_);
      auto& slot = idle_[idx];
      if (slot.count > 0) {
        reused = std::move(slot.items[--slot.count]);
        JitCacheRegistry::Global().SubIdlePoolBytes(kIdleEntryEstBytes);
      } else if (tier != JitCompileTier::kTierD) {
        // Tier A (Vec/Scalar) and Tier B share CodeGenOptLevel::Default; steal
        // an unprimed seed TargetMachine from any sibling slot.
        for (size_t sib : {size_t{0}, size_t{1}, size_t{2}}) {
          if (sib == idx) continue;
          auto& sib_slot = idle_[sib];
          for (size_t i = sib_slot.count; i > 0; --i) {
            if (sib_slot.items[i - 1] &&
                !sib_slot.items[i - 1]->pipeline_ready) {
              reused = std::move(sib_slot.items[i - 1]);
              for (size_t j = i - 1; j + 1 < sib_slot.count; ++j) {
                sib_slot.items[j] = std::move(sib_slot.items[j + 1]);
              }
              sib_slot.items[--sib_slot.count].reset();
              JitCacheRegistry::Global().SubIdlePoolBytes(kIdleEntryEstBytes);
              break;
            }
          }
          if (reused) break;
        }
      }
    }
    if (reused) {
      return reused;
    }
    if (IsJitProcessExiting()) return nullptr;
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

  void Release(JitCompileTier tier, JitPipelineShape shape,
               std::unique_ptr<Entry> entry) noexcept {
    if (!entry || IsJitProcessExiting()) return;
    const size_t idx = SlotIndex(tier, shape);
    const size_t cap = CapFor(tier);
    auto& reg = JitCacheRegistry::Global();
    const size_t idle_budget = reg.EffectiveGlobalBudgetBytes() / 2U;
    {
      std::scoped_lock lk(mu_);
      auto& slot = idle_[idx];
      if (slot.count < cap &&
          (slot.count == 0 ||
           reg.IdlePoolBytes() + kIdleEntryEstBytes <= idle_budget)) {
        slot.items[slot.count++] = std::move(entry);
        reg.AddIdlePoolBytes(kIdleEntryEstBytes);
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
        ctx_reuses_.fetch_add(1, kRlx);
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
    const size_t cap = EffectivePoolCap();
    auto& reg = JitCacheRegistry::Global();
    const size_t idle_budget = reg.EffectiveGlobalBudgetBytes() / 2U;
    {
      std::scoped_lock lk(mu_);
      if (idle_ctx_count_ < cap &&
          (idle_ctx_count_ == 0 ||
           reg.IdlePoolBytes() + kIdleContextEstBytes <= idle_budget)) {
        idle_ctx_[idle_ctx_count_++] = std::move(pooled);
        reg.AddIdlePoolBytes(kIdleContextEstBytes);
      }
    }
    // `pooled.ctx` is destroyed outside mu_.
  }

  [[nodiscard]] uint64_t ContextReuses() const noexcept {
    return ctx_reuses_.load(kRlx);
  }

  [[nodiscard]] size_t IdleContexts() const noexcept {
    std::scoped_lock lk(mu_);
    return idle_ctx_count_;
  }

  void ClearIdle() noexcept {
    array<array<std::unique_ptr<Entry>, kMaxPerTier>, kPoolSlotCount> victims{};
    array<PooledContext, kMaxContexts> ctx_victims{};
    size_t freed = 0;
    {
      std::unique_lock lk(mu_, std::try_to_lock);
      if (!lk.owns_lock()) return;
      for (size_t i = 0; i < kPoolSlotCount; ++i) {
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
    array<std::unique_ptr<Entry>, kMaxPerTier> items{};
    size_t count{0};
  };
  alignas(64) mutable std::mutex mu_;
  array<TierSlot, kPoolSlotCount> idle_{};
  array<PooledContext, kMaxContexts> idle_ctx_{};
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
  struct Span {
    size_t offset{0};
    size_t bytes{0};
  };

 public:
  static constexpr size_t kDefaultSlabBytes =
      (size_t{2} << 30) - (size_t{64} << 20);  // 2 GiB - 64 MiB (< INT32_MAX)

  // Collects spans freed while SharedOrcJitEngine::link_mu_ is held so
  // madvise(MADV_DONTNEED) + mprotect(PROT_NONE) (TLB shootdowns), free-list
  // coalescing, and ProcessMemoryBudget::Release run strictly outside link_mu_
  // before the caller returns. Spans stay reserved (never reallocated) until
  // flushed. Strictly noexcept with zero heap allocation.
  class DeferredFrees {
   public:
    static constexpr size_t kInlineCap = 16;

    explicit DeferredFrees(SlabJitLinkMemoryManager& owner) noexcept
        : owner_(owner) {}
    DeferredFrees(const DeferredFrees&) = delete;
    DeferredFrees& operator=(const DeferredFrees&) = delete;
    DeferredFrees(DeferredFrees&&) = delete;
    DeferredFrees& operator=(DeferredFrees&&) = delete;
    ~DeferredFrees() noexcept { Flush(); }

    void Flush() noexcept {
      for (size_t i = 0; i < count_; ++i) {
        owner_.FreeSpanImmediate(spans_[i], /*from_deferred=*/true);
      }
      count_ = 0;
    }

   private:
    friend class SlabJitLinkMemoryManager;
    [[nodiscard]] bool TryPush(Span span) noexcept {
      if (count_ >= kInlineCap) return false;
      spans_[count_++] = span;
      return true;
    }

    SlabJitLinkMemoryManager& owner_;
    array<Span, kInlineCap> spans_{};
    size_t count_{0};
  };

  class ScopedDeferredFrees {
   public:
    ScopedDeferredFrees(SlabJitLinkMemoryManager& mm,
                        DeferredFrees* deferred) noexcept
        : mm_(mm) {
      std::scoped_lock lk(mm_.mu_);
      prev_ = mm_.active_deferred_;
      mm_.active_deferred_ = deferred;
    }
    ScopedDeferredFrees(const ScopedDeferredFrees&) = delete;
    ScopedDeferredFrees& operator=(const ScopedDeferredFrees&) = delete;
    ~ScopedDeferredFrees() noexcept {
      std::scoped_lock lk(mm_.mu_);
      mm_.active_deferred_ = prev_;
    }

   private:
    SlabJitLinkMemoryManager& mm_;
    DeferredFrees* prev_{nullptr};
  };

  struct LinkBudgetScope {
    // Points directly at CompileModule's `pre_reserved` counter so `pre_guard`
    // always observes the exact unconsumed remainder even if linking unwinds.
    size_t* pre_reserved{nullptr};
    size_t committed_standard{0};
    size_t shortfall{0};
    size_t slab_needed{0};
    bool slab_exhausted{false};
    bool had_pending_frees{false};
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
    constexpr array<size_t, 3> kCandidates{kDefaultSlabBytes, size_t{512} << 20,
                                           size_t{128} << 20};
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
                                            committed_bytes_,
                                            MemoryReservePriority::kHigh);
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
                                              total_bytes,
                                              MemoryReservePriority::kHigh);
        on_allocated(llvm::errorCodeToError(
            std::error_code(err, std::generic_category())));
        return;
      }
      if (fin_span.bytes > 0 &&
          ::mprotect(base_ + fin_span.offset, fin_span.bytes,
                     PROT_READ | PROT_WRITE) != 0) {
        const int err = errno;
        ReturnUncommittedSpan(fin_span);
        ProcessMemoryBudget::Global().Release(
            MemoryPoolKind::kColumnar, fin_bytes, MemoryReservePriority::kHigh);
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

  void deallocate(vector<FinalizedAlloc> allocs,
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
  struct FinalizedAllocInfo {
    Span std_span{};
    vector<llvm::orc::shared::WrapperFunctionCall> dealloc_actions;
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
      active_scope_->had_pending_frees = pending_free_bytes_ > 0;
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
    if (ProcessMemoryBudget::Global().TryReserve(
            MemoryPoolKind::kColumnar, rem, /*respect_soft_limit=*/true,
            MemoryReservePriority::kHigh)) {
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
                                            refund_outside,
                                            MemoryReservePriority::kHigh);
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
    {
      std::scoped_lock lk(mu_);
      if (active_deferred_ != nullptr && active_deferred_->TryPush(span)) {
        pending_free_bytes_ += span.bytes;
        return;
      }
    }
    FreeSpanImmediate(span, /*from_deferred=*/false);
  }

  void FreeSpanImmediate(Span span, bool from_deferred) noexcept {
    if (span.bytes == 0) return;
    uint8_t* ptr = base_ + span.offset;
    // Release backing pages and revert to PROT_NONE before returning the span
    // to the free-list so no concurrent allocator can observe stale pages.
    (void)::madvise(ptr, span.bytes, MADV_DONTNEED);
    (void)::mprotect(ptr, span.bytes, PROT_NONE);
    {
      std::scoped_lock lk(mu_);
      ReturnOneLocked(span);
      if (from_deferred) {
        pending_free_bytes_ -= span.bytes;
      }
    }
    if (!IsJitProcessExiting()) {
      ProcessMemoryBudget::Global().Release(
          MemoryPoolKind::kColumnar, span.bytes, MemoryReservePriority::kHigh);
    }
  }

  uint8_t* base_{nullptr};
  size_t capacity_{0};
  size_t page_size_{0};
  mutable std::mutex mu_;
  vector<Span> free_list_;
  size_t committed_bytes_{0};
  size_t max_committed_bytes_{0};
  size_t live_spans_{0};
  size_t pending_free_bytes_{0};
  uint64_t total_allocs_{0};
  uint64_t total_frees_{0};
  uint64_t exhaustion_count_{0};
  LinkBudgetScope* active_scope_{nullptr};
  DeferredFrees* active_deferred_{nullptr};
};

SharedOrcJitEngine::~SharedOrcJitEngine() = default;

SharedOrcJitEngine::SharedOrcJitEngine() {
  static std::once_flag init_flag;
  std::call_once(init_flag, [] {
    llvm::InitializeNativeTarget();
    llvm::InitializeNativeTargetAsmPrinter();
    (void)std::atexit([] {
      JitProcessExitingFlag().store(true, kRel);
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
    compiler_pool_->Release(JitCompileTier::kTierB,
                            JitPipelineShape::kExplicitVec, std::move(seed));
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

shared_ptr<const CompiledModuleHandle> SharedOrcJitEngine::CompileModule(
    unique_ptr<llvm::Module> input, unique_ptr<llvm::LLVMContext> context,
    string_view dump_tag, JitCompileTier tier, uint64_t ir_build_us,
    uint32_t context_uses, JitPipelineShape pipeline_shape) {
  // All exits must destroy the module before its context, independent of
  // the compiler's parameter destruction order.
  auto module = std::move(input);
  if (!jit_ || !slab_mm_ || !jtmb_ || !module || !context ||
      IsJitProcessExiting()) {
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
  auto acquired = compiler_pool_->Acquire(tier, pipeline_shape, *jtmb_);
  compile_us.tm = ElapsedUs(t_tm);
  if (!acquired) {
    return nullptr;
  }
  auto return_to_pool = [this, tier,
                         pipeline_shape](CompilerPool::Entry* p) noexcept {
    if (p != nullptr) {
      compiler_pool_->Release(tier, pipeline_shape,
                              std::unique_ptr<CompilerPool::Entry>(p));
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
  if (IsJitProcessExiting()) return nullptr;
  auto verify_mod = [&]() {
    const auto t_ver = SteadyClock::now();
    const bool bad = llvm::verifyModule(*module, &llvm::errs());
    compile_us.verify += ElapsedUs(t_ver);
    return !bad;
  };
  if (!LinkRuntimeBitcodeIfNeeded(*module, cpu_, features_, tier)) {
    return nullptr;
  }
  if (!verify_mod()) return nullptr;
  if (tier == JitCompileTier::kTierD) {
    StripForDiagnosticTier(*module);
    if (!verify_mod()) return nullptr;
  }
  if (IsJitProcessExiting()) return nullptr;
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
    if (IsJitProcessExiting()) return nullptr;
    const auto t_mid = SteadyClock::now();
    if (!compiler->EnsurePipeline(tier, pipeline_shape)) {
      // Discard a partially initialized entry instead of returning it.
      std::unique_ptr<CompilerPool::Entry> discard(compiler.release());
      return nullptr;
    }
    if (IsJitProcessExiting()) return nullptr;
    compiler->RunPipeline(tier, *module);
    compile_us.middle_end = ElapsedUs(t_mid);
    if (IsJitProcessExiting() || !verify_mod()) return nullptr;
  }
  dump_ir(".ll");
  if (IsJitProcessExiting()) return nullptr;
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
  if (IsJitProcessExiting()) return nullptr;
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
  if (obj_vec.empty() || IsJitProcessExiting()) {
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
  if (mem_budget.TryReserveWithReclaim(MemoryPoolKind::kColumnar, initial_est,
                                       MemoryReservePriority::kHigh)) {
    pre_reserved = initial_est;
  }
  auto release_unused_pre = [&mem_budget](size_t* rem) noexcept {
    if (rem != nullptr && *rem > 0) {
      mem_budget.Release(MemoryPoolKind::kColumnar, *rem,
                         MemoryReservePriority::kHigh);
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
    const auto t_link = SteadyClock::now();
    {
      SlabJitLinkMemoryManager::DeferredFrees deferred(*slab_mm_);
      std::scoped_lock lk(link_mu_);
      SlabJitLinkMemoryManager::ScopedDeferredFrees defer_guard(*slab_mm_,
                                                                &deferred);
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
    }
    compile_us.jitlink += ElapsedUs(t_link);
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
              want, JitCacheRegistry::Mode::kReleaseCode) > 0) {
        continue;
      }
      if (scope.had_pending_frees) {
        std::this_thread::yield();
        continue;
      }
      break;
    }
    if (scope.shortfall > 0) {
      if (!mem_budget.TryReserveWithReclaim(MemoryPoolKind::kColumnar,
                                            scope.shortfall,
                                            MemoryReservePriority::kHigh)) {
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
  shared_ptr<JitKernelStatsEntry> stats_entry;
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
  ScopedThreadJitCompileSink::RecordCompileNs(compile_us.total * 1000ULL);
  total_compiles_.fetch_add(1, kRelaxed);
  compiles_by_tier_[static_cast<size_t>(tier)].fetch_add(1, kRelaxed);
  return handle;
}
void SharedOrcJitEngine::RemoveTracker(
    const llvm::orc::ResourceTrackerSP& tracker) noexcept {
  if (!tracker || !jit_ || !slab_mm_ || IsJitProcessExiting()) {
    return;
  }
  SlabJitLinkMemoryManager::DeferredFrees deferred(*slab_mm_);
  std::scoped_lock lk(link_mu_);
  SlabJitLinkMemoryManager::ScopedDeferredFrees defer_guard(*slab_mm_,
                                                            &deferred);
  llvm::consumeError(tracker->remove());
  total_removals_.fetch_add(1, kRlx);
}
#endif  // TINYLAMB_HAS_LLVM
bool HasRuntimeBitcode() noexcept {
#if defined(TINYLAMB_HAS_LLVM) && defined(TINYLAMB_HAS_RUNTIME_BC)
  return true;
#else
  return false;
#endif
}

uint64_t TotalJitCompilesForTest() noexcept {
#ifdef TINYLAMB_HAS_LLVM
  const auto* engine = g_jit_engine_instance.load(kAcq);
  return engine ? engine->TotalCompilesForTest() : 0;
#else
  return 0;
#endif
}
uint64_t TotalJitCompilesByTierForTest(JitCompileTier tier) noexcept {
#ifdef TINYLAMB_HAS_LLVM
  const auto* engine = g_jit_engine_instance.load(kAcq);
  return engine ? engine->TotalCompilesByTierForTest(tier) : 0;
#else
  (void)tier;
  return 0;
#endif
}
#ifdef TINYLAMB_HAS_LLVM
optional<string_view> TryGetHostTargetFeaturesLE() noexcept {
  const auto* engine = g_jit_engine_instance.load(kAcq);
  if (!engine || !engine->Available() ||
      !engine->HostDataLayout().isLittleEndian())
    return std::nullopt;
  return engine->TargetFeatures();
}
void DisableFnLoopVectorization(llvm::Function& fn) {
  DisableLoopVectorization(fn);
}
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
  const auto* engine = g_jit_engine_instance.load(kAcq);
  return engine ? engine->TotalRemovalsForTest() : 0;
#else
  return 0;
#endif
}
void RecordOverlapViolation() noexcept {
  g_overlap_violations.fetch_add(1, kRlx);
}
uint64_t TotalJitOverlapViolationsForTest() noexcept {
  return g_overlap_violations.load(kRlx);
}
uint64_t TotalJitContextReusesForTest() noexcept {
#ifdef TINYLAMB_HAS_LLVM
  const auto* engine = g_jit_engine_instance.load(kAcq);
  return engine ? engine->ContextReusesForTest() : 0;
#else
  return 0;
#endif
}
size_t IdleJitContextsForTest() noexcept {
#ifdef TINYLAMB_HAS_LLVM
  const auto* engine = g_jit_engine_instance.load(kAcq);
  return engine ? engine->IdleContextsForTest() : 0;
#else
  return 0;
#endif
}
uint16_t PreferJitVectorWidth() noexcept {
  const uint8_t tag = g_prefer_vector_width_env.Get();
  return tag == 1 ? uint16_t{256} : (tag == 2 ? uint16_t{512} : uint16_t{0});
}
#ifdef TINYLAMB_HAS_LLVM
void RecordStageOptStats(const StageOptStats& s) noexcept {
  JitStatsRegistry::Global().RecordStageOpt(s);
}
void AccumulateStageOptStats(StageOptStats& acc,
                             const StageOptStats& s) noexcept {
  JitStatsRegistry::AccumulateStageOpt(acc, s);
}
void RecordLambSsaStats(
    const std::shared_ptr<const CompiledModuleHandle>& handle,
    const JitLambSsaStats& s) noexcept {
  JitStatsRegistry::Global().RecordLambSsa(handle, s);
}
void RecordMonomorphicProbeSpecStats(
    const std::shared_ptr<const CompiledModuleHandle>& handle,
    uint64_t count) noexcept {
  JitStatsRegistry::Global().RecordMonomorphicProbeSpec(handle, count);
}
void RecordSparseTouchedSoaStats(
    const std::shared_ptr<const CompiledModuleHandle>& handle,
    uint64_t count) noexcept {
  JitStatsRegistry::Global().RecordSparseTouchedSoa(handle, count);
}
#endif
void RecordDoubleRangeProvenStats(JitCompileTier tier,
                                  uint64_t count) noexcept {
#ifdef TINYLAMB_HAS_LLVM
  if (tier == JitCompileTier::kTierD || count == 0) return;
  g_pending_double_range_proven += count;
#else
  (void)tier;
  (void)count;
#endif
}
void ResetPendingDoubleRangeProvenStats() noexcept {
#ifdef TINYLAMB_HAS_LLVM
  g_pending_double_range_proven = 0;
#endif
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
  const auto* engine = g_jit_engine_instance.load(kAcq);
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
    g_jit_reclaim_epoch.fetch_add(1, kRel);
  }
#else
  (void)prev_;
  (void)active_;
#endif
}
}  // namespace jit_detail

namespace jit_detail {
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
  RecordOverlapViolation();
  return false;
}
template <typename OutFn>
struct DisjointView {
  size_t count;
  OutFn out_at;
  bool Ok(const void* base, uint64_t start, uint64_t n,
          size_t elem) const noexcept {
    ByteSpan sp{};
    if (!MakeByteSpan(base, start, n, elem, &sp)) return false;
    for (size_t i = 0; i < count; ++i) {
      if (ByteSpansOverlap(out_at(i), sp)) return false;
    }
    return true;
  }
  bool OkBitmap(const uint64_t* bm, uint64_t rmin,
                uint64_t rmax) const noexcept {
    const uint64_t wmin = rmin >> 6;
    return Ok(bm, wmin, (rmax >> 6) - wmin + 1, sizeof(uint64_t));
  }
  bool CheckAggCols(span<const JitGroupAggSpec> specs,
                    const int64_t* const* col_vals,
                    const uint64_t* const* col_nulls, bool check_ptrs,
                    bool check_data, uint64_t log_min = 0, uint64_t log_max = 0,
                    uint64_t phys_min = 0,
                    uint64_t phys_max = 0) const noexcept {
    for (size_t a = 0; a < specs.size(); ++a) {
      const auto& spec = specs[a];
      const bool has_v = spec.kind != Agg::kCountStar &&
                         spec.kind != Agg::kCountExpr && col_vals != nullptr;
      const bool has_n =
          spec.nullable && spec.kind != Agg::kCountStar && col_nulls != nullptr;
      if (check_ptrs &&
          ((has_v && !Ok(col_vals, a, 1, sizeof(const int64_t*))) ||
           (has_n && !Ok(col_nulls, a, 1, sizeof(const uint64_t*))))) {
        return false;
      }
      if (!check_data) continue;
      const uint64_t rmin = spec.logical ? log_min : phys_min;
      const uint64_t rmax = spec.logical ? log_max : phys_max;
      if ((has_v &&
           !Ok(col_vals[a], rmin, (rmax - rmin) + 1, sizeof(int64_t))) ||
          (has_n && !OkBitmap(col_nulls[a], rmin, rmax))) {
        return false;
      }
    }
    return true;
  }
};
bool MakeGidStateSpan(const uint8_t* state_buf, size_t rec_bytes,
                      uint32_t min_gid, uint32_t max_gid,
                      ByteSpan* out) noexcept {
  size_t start = 0, len = 0;
  return CheckedMulBytes(min_gid, rec_bytes, &start) &&
         CheckedMulBytes((uint64_t{max_gid} - min_gid) + 1, rec_bytes, &len) &&
         MakeByteSpan(state_buf, start, len, 1, out);
}
template <typename OutFn>
bool CheckOutputsPairwise(size_t n, const OutFn& out_at) noexcept {
  for (size_t i = 0; i < n; ++i) {
    const ByteSpan oi = out_at(i);
    ByteSpan checked{};
    if (!MakeByteSpan(oi.first, 0, oi.second, 1, &checked)) return false;
    for (size_t j = i + 1; j < n; ++j) {
      if (ByteSpansOverlap(oi, out_at(j))) return false;
    }
  }
  return true;
}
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
  if ((!outputs.empty() &&
       (!CheckedMulBytes(count, sizeof(int64_t), &val_bytes) ||
        !CheckedMulBytes((count + 63U) / 64U, sizeof(uint64_t),
                         &null_bytes))) ||
      ((filtered || selection != nullptr) &&
       !CheckedMulBytes(count, sizeof(uint32_t), &sel_bytes))) {
    return FailOverlap();
  }
  const size_t num_outs = (outputs.size() * 2) + (filtered ? 1U : 0U);
  auto out_span = [&](size_t k) noexcept -> ByteSpan {
    if (k == outputs.size() * 2) return {logical_rows, sel_bytes};
    const auto& o = outputs[k / 2];
    return (k & 1U) == 0 ? ByteSpan{o.values, val_bytes}
                         : ByteSpan{o.nulls, null_bytes};
  };
  const DisjointView chk{num_outs, out_span};
  if (!CheckOutputsPairwise(num_outs, out_span) ||
      !chk.Ok(outputs.data(), 0, outputs.size(), sizeof(LambScalar::Output)) ||
      !chk.Ok(selection, 0, count, sizeof(uint32_t)) ||
      !chk.Ok(arena, 0, 1, sizeof(LambStageArena))) {
    return FailOverlap();
  }
  uint64_t min_row = 0, max_row = count - 1;
  if (selection != nullptr) {
    const auto [lo, hi] = std::minmax_element(selection, selection + count);
    min_row = *lo;
    max_row = *hi;
  }
  const uint64_t row_span = (max_row - min_row) + 1;
  auto check_frame = [&](const StageDiagFrame& frame,
                         const LambScalar::Input* inputs,
                         const int64_t* literals) noexcept -> bool {
    if (inputs != nullptr && !frame.input_elem_bytes.empty()) {
      if (!chk.Ok(inputs, 0, frame.input_elem_bytes.size(),
                  sizeof(LambScalar::Input))) {
        return false;
      }
      for (size_t s = 0; s < frame.input_elem_bytes.size(); ++s) {
        const size_t elem = frame.input_elem_bytes[s];
        if (elem != 0 && (!chk.Ok(inputs[s].values, min_row, row_span, elem) ||
                          !chk.OkBitmap(inputs[s].nulls, min_row, max_row))) {
          return false;
        }
      }
    }
    return literals == nullptr || frame.literal_slots == 0 ||
           chk.Ok(literals, 0, frame.literal_slots, sizeof(int64_t));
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
  ByteSpan out_sp{};
  if (!MakeByteSpan(logical, 0, count, sizeof(uint32_t), &out_sp)) {
    return FailOverlap();
  }
  const DisjointView chk{1U, [&](size_t) noexcept { return out_sp; }};
  if (literals != nullptr && literal_slots > 0 &&
      !chk.Ok(literals, 0, literal_slots, sizeof(int64_t))) {
    return FailOverlap();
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
    if (!chk.Ok(col.codes.data(), 0, code_bytes, 1) ||
        !chk.Ok(col.nulls, 0, null_words, sizeof(uint64_t)) ||
        (layout.dictionary && !col.dictionary.empty() &&
         !chk.Ok(col.dictionary.data(), 0, col.dictionary.size(), 1))) {
      return FailOverlap();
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
  if (offset > std::numeric_limits<size_t>::max() - count) return FailOverlap();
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
  ByteSpan state_sp{};
  if (!MakeGidStateSpan(state_buf, layout.record_bytes, min_gid, max_gid,
                        &state_sp)) {
    return FailOverlap();
  }
  const DisjointView chk{1U, [&](size_t) noexcept { return state_sp; }};
  const uint64_t visited = uint64_t{last_i} + 1;
  if (!chk.Ok(gids, 0, visited, sizeof(uint32_t)) ||
      !chk.Ok(multiplicities, 0, visited, sizeof(uint32_t)) ||
      !chk.Ok(mapping, offset, visited, sizeof(uint32_t)) ||
      !chk.CheckAggCols(specs, col_vals, col_nulls, true, true, offset,
                        offset + last_i, min_phys, max_phys)) {
    return FailOverlap();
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
  constexpr uint64_t kMax64 = std::numeric_limits<uint64_t>::max();
  uint64_t min_kp = kMax64, max_kp = 0, min_dg = kMax64, max_dg = 0;
  uint64_t min_hp = kMax64, max_hp = 0, min_hl = kMax64, max_hl = 0;
  uint32_t min_gid = UINT32_MAX, max_gid = 0, misses = 0;
  bool saw_dg = false, saw_hit = false;
  size_t last_i = 0;
  for (size_t i = 0; i < args.count; ++i) {
    last_i = i;
    const size_t logical = args.offset + i;
    const uint64_t phys = args.mapping != nullptr
                              ? uint64_t{args.mapping[logical]}
                              : uint64_t{logical};
    min_kp = std::min(min_kp, phys);
    max_kp = std::max(max_kp, phys);
    uint32_t gid = UINT32_MAX;
    if (BitmapBit(args.dense_key_nulls, phys)) {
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
      min_hp = std::min(min_hp, phys);
      max_hp = std::max(max_hp, phys);
      min_hl = std::min(min_hl, uint64_t{logical});
      max_hl = std::max(max_hl, uint64_t{logical});
    }
  }
  array<ByteSpan, 3> outs{};
  if ((saw_hit && !MakeGidStateSpan(args.state_buf, layout.record_bytes,
                                    min_gid, max_gid, &outs[0])) ||
      (eff_miss_cap > 0 && !MakeByteSpan(args.miss_rows, 0, eff_miss_cap,
                                         sizeof(uint16_t), &outs[1])) ||
      (args.miss_count != nullptr &&
       !MakeByteSpan(args.miss_count, 0, 1, sizeof(uint32_t), &outs[2]))) {
    return FailOverlap();
  }
  auto out_at = [&](size_t i) noexcept { return outs[i]; };
  const DisjointView chk{outs.size(), out_at};
  const uint64_t visited = uint64_t{last_i} + 1;
  // Check pointer arrays before `saw_hit` since prologue loads them even on
  // all-miss batches when `!defer_col_loads`.
  if (!CheckOutputsPairwise(outs.size(), out_at) ||
      !chk.Ok(args.mapping, args.offset, visited, sizeof(uint32_t)) ||
      !chk.Ok(args.dense_keys, min_kp, (max_kp - min_kp) + 1,
              sizeof(int64_t)) ||
      !chk.OkBitmap(args.dense_key_nulls, min_kp, max_kp) ||
      (saw_dg && !chk.Ok(args.dense_gids, min_dg, (max_dg - min_dg) + 1,
                         sizeof(uint32_t))) ||
      !chk.CheckAggCols(specs, args.col_vals, args.col_nulls, true, saw_hit,
                        min_hl, max_hl, min_hp, max_hp)) {
    return FailOverlap();
  }
  return true;
}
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

#ifdef TINYLAMB_HAS_LLVM
Int64KernelCache& Int64KernelsCache() {
  // Per-cache entry caps avoid premature LRU eviction across multi-query
  // suites (e.g. TPC-DS 99 queries), while byte usage remains strictly
  // governed by JitCacheRegistry's MaybeEnforceGlobalBudget()
  // (kDefaultGlobalBudgetBytes = 64 MiB), ScopedReclaimHook, and kColumnar
  // budget (M8).
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const cache = new Int64KernelCache(
      2048, size_t{48} << 20, /*metadata_bytes=*/0,
#ifdef TINYLAMB_HAS_LLVM
      [](const KernelImplPtr& impl) noexcept {
        return impl &&
               (impl->variant_fns[static_cast<size_t>(
                                      JitInt64Kernels::Impl::Variant::kHot)]
                        .load(kAcq) != nullptr ||
                impl->shape_count_.load(kAcq) > 0);
      }
#else
      nullptr
#endif
  );
  return *cache;
}
void InitializeLlvm() { (void)SharedOrcJitEngine::Global(); }

template <typename Tag, typename Cache, size_t Cap>
Cache& SharedChildCacheInst() {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const c =
      new Cache(Cap, size_t{16} << 20, /*metadata_bytes=*/0,
                /*has_shared_ref=*/nullptr, /*is_shared_child=*/true);
  return *c;
}
HotStageCache& HotStageCacheInst() {
  return SharedChildCacheInst<struct HotStageTag, HotStageCache, 1024>();
}
GroupAggCache& GroupAggCacheInst() {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const c = new GroupAggCache(
      512, size_t{8} << 20, /*metadata_bytes=*/0,
      [](const KernelImplPtr& impl) noexcept {
        return impl &&
               impl
                       ->group_agg_fns[static_cast<size_t>(
                           JitInt64Kernels::Impl::GroupAggVariant::kExec)]
                       .load(kAcq) != nullptr;
      });
  return *c;
}
SortStageCache& SortStageCacheInst() {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const c = new SortStageCache(
      512, size_t{8} << 20, /*metadata_bytes=*/0,
      [](const KernelImplPtr& impl) noexcept {
        using SV = JitInt64Kernels::Impl::SortStageVariant;
        return impl &&
               (impl->sort_fns[static_cast<size_t>(SV::kNormCols)].load(kAcq) !=
                    nullptr ||
                impl->sort_fns[static_cast<size_t>(SV::kFenceCols)].load(
                    kAcq) != nullptr);
      });
  return *c;
}
SortColCache& SortColCacheInst() {
  return SharedChildCacheInst<struct SortColTag, SortColCache, 512>();
}
SortColCache& GroupAggExecCacheInst() {
  return SharedChildCacheInst<struct GroupAggExecTag, SortColCache, 512>();
}
#endif  // TINYLAMB_HAS_LLVM
}  // namespace jit_detail

size_t JitDefaultThresholdRows() noexcept {
  return jit_detail::ParseJitRowThresholdEnv("TINYLAMB_JIT_THRESHOLD_ROWS",
                                             1'024);
}
size_t JitEarlyPromotionRows() noexcept {
  return jit_detail::ParseJitRowThresholdEnv(
      "TINYLAMB_JIT_EARLY_PROMOTION_ROWS", 1'024);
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
