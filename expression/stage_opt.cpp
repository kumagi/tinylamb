/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/stage_opt.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <chrono>
#include <cmath>
#include <compare>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <span>
#include <string_view>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/hash.hpp"
#include "common/value_type.hpp"
#include "expression/data_chunk.hpp"
#include "expression/exact_sum.hpp"
#include "expression/function_registry.hpp"
#include "expression/ir_editor.hpp"
#include "expression/op_traits.hpp"
#include "type/collation.hpp"
#include "type/date.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

using Inst = LambScalar::Inst;
using InstMeta = LambScalar::InstMeta;
using Kind = LambScalar::Kind;
using MaskOp = LambScalar::MaskOp;

[[nodiscard]] bool IsIntegerLike(ValueType type) noexcept {
  return type == ValueType::kInt64 || type == ValueType::kDate ||
         type == ValueType::kTime;
}

[[nodiscard]] bool IsCommutativeBinary(const Inst& inst) noexcept {
  if (inst.kind == Kind::kBinary) {
    switch (inst.op) {
      case BinaryOperation::kAdd:
      case BinaryOperation::kMultiply:
      case BinaryOperation::kEquals:
      case BinaryOperation::kNotEquals:
      case BinaryOperation::kIsDistinctFrom:
      case BinaryOperation::kIsNotDistinctFrom:
      case BinaryOperation::kXor:
        return true;
      default:
        return false;
    }
  }
  if (inst.kind == Kind::kCallBuiltin && inst.arity == 2) {
    switch (inst.builtin) {
      case ScalarFunctionId::kSafeAdd:
      case ScalarFunctionId::kSafeMultiply:
      case ScalarFunctionId::kInternalBitAnd:
      case ScalarFunctionId::kInternalBitOr:
      case ScalarFunctionId::kInternalBitXor:
        return true;
      default:
        return false;
    }
  }
  return false;
}

// CAST(INT64 AS DATE) validates via TryFormatDateDays, which rejects year <= 0
// (days < 0001-01-01 == -719162), strictly tighter than kDateMinDays.
inline constexpr int64_t kCastDateMinDays = -719162;
static_assert(std::chrono::sys_days{std::chrono::year{1} /
                                    std::chrono::January / 1}
                  .time_since_epoch()
                  .count() == kCastDateMinDays);

[[nodiscard]] std::pair<NullState, FactStrength> JoinNullWithStrength(
    NullState a, FactStrength sa, NullState b, FactStrength sb) noexcept {
  const NullState joined = JoinNullState(a, b);
  if (joined != NullState::kMayNull) {
    return {joined, MeetFactStrength(sa, sb)};
  }
  return {NullState::kMayNull, FactStrength::kNone};
}

[[nodiscard]] std::pair<NullState, FactStrength> StrictNullWithStrength(
    NullState a, FactStrength sa, NullState b, FactStrength sb) noexcept {
  if (a == NullState::kAlwaysNull && b == NullState::kAlwaysNull) {
    return {NullState::kAlwaysNull, JoinFactStrength(sa, sb)};
  }
  if (a == NullState::kAlwaysNull) return {NullState::kAlwaysNull, sa};
  if (b == NullState::kAlwaysNull) return {NullState::kAlwaysNull, sb};
  if (a == NullState::kNotNull && b == NullState::kNotNull) {
    return {NullState::kNotNull, MeetFactStrength(sa, sb)};
  }
  return {NullState::kMayNull, FactStrength::kNone};
}

[[nodiscard]] std::pair<ErrorState, FactStrength> JoinErrorWithStrength(
    ErrorState a, FactStrength sa, ErrorState b, FactStrength sb) noexcept {
  const ErrorState joined = JoinErrorState(a, b);
  if (joined == ErrorState::kNever) {
    return {ErrorState::kNever, MeetFactStrength(sa, sb)};
  }
  return {joined, FactStrength::kNone};
}

[[nodiscard]] FactStrength BinaryEmptyAwareStrength(bool a_empty,
                                                    FactStrength sa,
                                                    bool b_empty,
                                                    FactStrength sb) noexcept {
  if (a_empty && b_empty) return JoinFactStrength(sa, sb);
  if (a_empty) return sa;
  if (b_empty) return sb;
  return MeetFactStrength(sa, sb);
}

[[nodiscard]] inline double WidenZeroLo(double d) noexcept {
  return d == 0.0 ? -0.0 : d;
}

[[nodiscard]] inline double WidenZeroHi(double d) noexcept {
  return d == 0.0 ? 0.0 : d;
}

[[nodiscard]] inline DoubleRange IntersectDoubleRange(DoubleRange a,
                                                      DoubleRange b) noexcept {
  if (a.is_empty || b.is_empty) return DoubleRange::Empty();
  if (std::isnan(a.lo) || std::isnan(a.hi) || std::isnan(b.lo) ||
      std::isnan(b.hi)) {
    return DoubleRange::Full();
  }
  const bool nan = a.may_be_nan && b.may_be_nan;
  const double lo = DoubleRange::MaxBound(a.lo, b.lo);
  const double hi = DoubleRange::MinBound(a.hi, b.hi);
  const bool numeric_empty = lo > hi || (lo == 0.0 && hi == 0.0 &&
                                         !std::signbit(lo) && std::signbit(hi));
  if (numeric_empty) {
    return nan ? a : DoubleRange::Empty();
  }
  return {lo, hi, nan, false};
}

[[nodiscard]] constexpr KnownBits KnownBitsAdd(KnownBits a,
                                               KnownBits b) noexcept {
  const uint64_t a_max = ~a.zero;
  const uint64_t b_max = ~b.zero;
  const uint64_t sum_max = a_max + b_max;
  const uint64_t sum_min = a.one + b.one;
  const uint64_t carry_zero = ~(sum_max ^ a_max ^ b_max);
  const uint64_t carry_one = sum_min ^ a.one ^ b.one;
  return KnownBits::Xor(KnownBits::Xor(a, b), KnownBits{carry_zero, carry_one});
}

[[nodiscard]] constexpr KnownBits KnownBitsSub(KnownBits a,
                                               KnownBits b) noexcept {
  const uint64_t a_max = ~a.zero;
  const uint64_t b_max = ~b.one;
  const uint64_t sum_max = a_max + b_max + 1ULL;
  const uint64_t sum_min = a.one + b.zero + 1ULL;
  const uint64_t carry_zero = ~(sum_max ^ a_max ^ b_max);
  const uint64_t carry_one = sum_min ^ a.one ^ b.zero;
  return KnownBits::Xor(KnownBits::Xor(a, KnownBits::Not(b)),
                        KnownBits{carry_zero, carry_one});
}

[[nodiscard]] constexpr KnownBits KnownBitsMul(KnownBits a,
                                               KnownBits b) noexcept {
  if (a.zero == ~uint64_t{0} || b.zero == ~uint64_t{0}) {
    return KnownBits::Constant(0);
  }
  if ((a.zero | a.one) == ~uint64_t{0} && (b.zero | b.one) == ~uint64_t{0}) {
    return KnownBits::Constant(std::bit_cast<int64_t>(a.one * b.one));
  }
  const int tz =
      std::min(64, std::countr_zero(~a.zero) + std::countr_zero(~b.zero));
  if (tz == 64) return KnownBits::Constant(0);
  if (tz == 0) return KnownBits::Unknown();
  return KnownBits{(uint64_t{1} << tz) - 1U, 0};
}

[[nodiscard]] uint8_t PositivePow2Shift(int64_t value) noexcept {
  if (value <= 1) return ScalarInstFacts::kNoPow2Shift;
  const auto u = static_cast<uint64_t>(value);
  if ((u & (u - 1)) != 0) return ScalarInstFacts::kNoPow2Shift;
  return static_cast<uint8_t>(std::countr_zero(u));
}

[[nodiscard]] std::optional<int64_t> Int64ImmValue(const LambScalar& program,
                                                   uint32_t id) noexcept {
  const Inst& inst = program.code[id];
  if (inst.kind != Kind::kImm || inst.type != ValueType::kInt64) return {};
  return program.imm_words[inst.lhs];
}

[[nodiscard]] bool SafeMaskDominates(const LambScalar& program,
                                     std::span<const InstMeta> meta,
                                     uint32_t ancestor,
                                     uint32_t node) noexcept {
  if (ancestor == LambScalar::kRootMask) return true;
  if (node == LambScalar::kRootMask) return false;
  if (meta[ancestor - 1].dom_in != 0 && meta[node - 1].dom_in != 0)
    return LambScalar::MaskDominates(meta, ancestor, node);
  while (node != ancestor && node != LambScalar::kRootMask)
    node = program.MaskOf(node - 1);
  return node == ancestor;
}

// E1: canonicalize commutative binary operands in ascending SSA ID order when
// both operands share the same type, are completely error/fatal-free in their
// subtrees, and already dominate the instruction's enclosing mask (so
// `LambScalar::Valid()`'s mask-dominance and error-order contracts hold).
size_t CanonicalizeCommutative(LambScalar& program) {
  const size_t n = program.code.size();
  const auto meta = program.Analyze();
  std::vector<uint8_t> subtree_err(n, 0);
  for (size_t i = 0; i < n; ++i) {
    uint8_t err = (meta[i].MayError() || meta[i].HasFatal()) ? 1U : 0U;
    if (err == 0) {
      program.ForEachOperand(
          static_cast<uint32_t>(i), [&](uint32_t child, LambScalar::Mask) {
            err = static_cast<uint8_t>(err | subtree_err[child]);
          });
    }
    subtree_err[i] = err;
  }
  size_t commuted = 0;
  for (size_t i = 0; i < n; ++i) {
    Inst& inst = program.code[i];
    if (!IsCommutativeBinary(inst) || inst.lhs <= inst.rhs) continue;
    if (program.code[inst.lhs].type != program.code[inst.rhs].type) continue;
    if (subtree_err[inst.lhs] != 0 || subtree_err[inst.rhs] != 0) continue;
    const uint32_t m = program.MaskOf(i);
    if (!SafeMaskDominates(program, meta, program.MaskOf(inst.lhs), m) ||
        !SafeMaskDominates(program, meta, program.MaskOf(inst.rhs), m))
      continue;
    std::swap(inst.lhs, inst.rhs);
    ++commuted;
  }
  return commuted;
}

// E15: move literal-leaf operands to the RHS of commutative binaries and
// ordered comparisons (flipping `<`/`<=`/`>`/`>=`) when both subtrees are
// error/fatal-free and dominate the enclosing mask. Used only by
// `LowerLambScalarForExec` so `RewriteLambScalar` keeps `Match`/`Merge` order.
size_t CanonicalizeConstRhs(LambScalar& program) {
  const size_t n = program.code.size();
  const auto meta = program.Analyze();
  std::vector<uint8_t> subtree_err(n, 0);
  for (size_t i = 0; i < n; ++i) {
    uint8_t err = (meta[i].MayError() || meta[i].HasFatal()) ? 1U : 0U;
    if (err == 0) {
      program.ForEachOperand(
          static_cast<uint32_t>(i), [&](uint32_t child, LambScalar::Mask) {
            err = static_cast<uint8_t>(err | subtree_err[child]);
          });
    }
    subtree_err[i] = err;
  }
  auto flip_cmp =
      [](BinaryOperation op) noexcept -> std::optional<BinaryOperation> {
    using enum BinaryOperation;
    switch (op) {
      case kLessThan:
        return kGreaterThan;
      case kLessThanEquals:
        return kGreaterThanEquals;
      case kGreaterThan:
        return kLessThan;
      case kGreaterThanEquals:
        return kLessThanEquals;
      default:
        return std::nullopt;
    }
  };
  auto lit_rank = [](Kind k) noexcept -> int {
    if (k == Kind::kImm) return 2;
    if (k == Kind::kFrameSlot) return 1;
    return 0;
  };
  size_t swapped = 0;
  for (size_t i = 0; i < n; ++i) {
    Inst& inst = program.code[i];
    if (inst.kind != Kind::kBinary) continue;
    const bool comm = IsCommutativeBinary(inst);
    const auto flipped =
        comm ? std::optional<BinaryOperation>{inst.op} : flip_cmp(inst.op);
    if (!flipped) continue;
    const Inst& li = program.code[inst.lhs];
    const Inst& ri = program.code[inst.rhs];
    if (li.type != ri.type) continue;
    if (lit_rank(li.kind) <= lit_rank(ri.kind)) continue;
    if (subtree_err[inst.lhs] != 0 || subtree_err[inst.rhs] != 0) continue;
    const uint32_t m = program.MaskOf(i);
    if (!SafeMaskDominates(program, meta, program.MaskOf(inst.lhs), m) ||
        !SafeMaskDominates(program, meta, program.MaskOf(inst.rhs), m))
      continue;
    std::swap(inst.lhs, inst.rhs);
    inst.op = *flipped;
    ++swapped;
  }
  return swapped;
}

// E6: stage-wide masked GVN + effect-aware DCE via `ScalarEditor`. Reuses an
// earlier live definition only when its enclosing mask dominates the current
// instruction's mask, never hoisting or widening a throwing instruction's
// domain. Preserves live `kDerivedFrame` nodes (all in single-root,
// referenced-only in multi-root, emitted first so `code.back()` stays a value
// instruction) and binding-frame sizes (`num_inputs`, `num_frame_slots`,
// `num_derived`, `imm_words`).
void RunMaskedGvnAndDce(LambScalar& program, const StageOptOptions& options,
                        StageOptStats& stats) {
  auto ed = ScalarEditor::FromProgram(
      program,
      ScalarEditor::Options{
          .input_columns = options.input_columns,
          .domain_id = options.domain_id,
          .regime = options.regime,
          .collation = options.collation,
          .hash_cons = true,
          // Keep kMod / kInternalShift{Left,Right} as kCallBuiltin until
          // executor/high_ir_test.cpp's CheckBuiltinStage expectation moves.
          .canonicalize_builtin_binary = false,
          .preserve_explicit_outputs = false,
      },
      /*preserve_implicit_root_inst=*/true);
  if (!ed) return;
  if (ed->HashConsHits() == 0 && ed->LastDceEliminated() == 0) return;
  auto candidate = ed->Commit();
  if (!candidate) return;
  program = std::move(*candidate);
  stats.gvn_eliminated += ed->HashConsHits();
  stats.dce_eliminated += ed->LastDceEliminated();
}

// E16 (MaskUnionAndLcaHoist): evaluates an expression duplicated in sibling
// mask arms (`CASE` / `AND` / `OR`) once, in the outermost enclosing mask that
//   - dominates every merged duplicate and is their lowest common ancestor,
//   - has all operands available (leaves are re-materialized there), and
//   - for fallible duplicates, is exactly the union of the arms (`mask.or`):
//     `kIsTrue(c)` and `kIsNotTrue(c)` of an error-free `c` partition their
//     parent, so the evaluation domain is not widened and no lane observes an
//     error it did not already raise. Strictly total duplicates may widen to
//     the plain LCA. Fatal/arena instructions never move.
// Duplicates are matched by a structural value number that ignores masks, so
// whole nested expressions converge bottom-up in a single pass.
void HoistAcrossSiblingMasks(
    LambScalar& program, const StageOptOptions& options,
    const ScalarEditor::Options& ed_opts, const StageInputGuards* guards,
    bool all_unchecked, StageOptStats& stats,
    std::vector<std::pair<uint32_t, uint32_t>>* required_slot_eqs = nullptr,
    std::span<const int64_t> eq_frame_literals = {}) {
  // Settle any pending GVN/DCE/canonicalization so `ScalarEditor::FromProgram`
  // preserves 1:1 node IDs with `program.code` instead of abandoning E16.
  std::optional<ScalarEditor> ed_opt;
  for (size_t settle = 0; settle < 3U; ++settle) {
    auto ed_chk = ScalarEditor::FromProgram(
        program, ed_opts, /*preserve_implicit_root_inst=*/false);
    if (!ed_chk) return;
    if (ed_chk->NodeCount() == program.code.size() &&
        ed_chk->HashConsHits() == 0 && ed_chk->LastDceEliminated() == 0 &&
        ed_chk->CanonicalizedCount() == 0) {
      ed_opt = std::move(ed_chk);
      break;
    }
    auto cand = ed_chk->Commit();
    if (!cand) return;
    program = std::move(*cand);
    stats.gvn_eliminated += ed_chk->HashConsHits();
    stats.dce_eliminated += ed_chk->LastDceEliminated();
  }
  if (!ed_opt) {
    ScalarEditor::Options raw_opts = ed_opts;
    raw_opts.hash_cons = false;
    raw_opts.canonicalize_builtin_binary = false;
    auto ed_chk = ScalarEditor::FromProgram(
        program, raw_opts, /*preserve_implicit_root_inst=*/false);
    if (!ed_chk || ed_chk->NodeCount() != program.code.size()) return;
    ed_opt = std::move(ed_chk);
  }
  const size_t n = program.code.size();
  const auto meta = program.Analyze();
  bool any_nonzero_eq = false;
  bool all_eq_le_slot = true;
  std::vector<uint32_t> pinned_slots;
  for (const Inst& inst : program.code) {
    if (inst.kind == Kind::kFrameSlot) {
      any_nonzero_eq |= (inst.rhs != 0U);
      all_eq_le_slot &= (inst.rhs <= inst.lhs);
    } else if (inst.kind == Kind::kDerivedFrame) {
      pinned_slots.push_back(inst.rhs);
    }
  }
  const bool use_eq_group =
      ed_opts.trust_frame_slot_eq_group || (any_nonzero_eq && all_eq_le_slot);
  auto is_pinned = [&](uint32_t slot) noexcept {
    return std::ranges::find(pinned_slots, slot) != pinned_slots.end();
  };
  auto is_leaf = [&](uint32_t id) noexcept {
    const Inst& inst = program.code[id];
    return LambScalar::FixedWidth(inst.type) &&
           (inst.kind == Kind::kInput || inst.kind == Kind::kImm ||
            inst.kind == Kind::kFrameSlot || inst.kind == Kind::kNull);
  };
  auto is_movable = [&](uint32_t id) noexcept {
    const Inst& inst = program.code[id];
    if (!meta[id].IsLive() || meta[id].HasFatal() ||
        !LambScalar::FixedWidth(inst.type) ||
        (inst.kind != Kind::kUnary && inst.kind != Kind::kBinary &&
         inst.kind != Kind::kCast && inst.kind != Kind::kInRange &&
         inst.kind != Kind::kCaseLut &&
         !(inst.kind == Kind::kCallBuiltin && program.IsInlineBuiltin(id)))) {
      return false;
    }
    bool fixed = true;
    program.ForEachOperand(id, [&](uint32_t op, LambScalar::Mask) {
      fixed = fixed && LambScalar::FixedWidth(program.code[op].type);
    });
    return fixed;
  };

  // Mask-insensitive structural value numbers (immovable nodes are opaque).
  std::vector<uint32_t> vn(n, 0);
  std::vector<uint8_t> subtree_err(n, 0);
  std::vector<std::vector<uint32_t>> defs;  // vn -> editor node IDs.
  std::map<std::vector<uint64_t>, uint32_t> numbering;
  std::map<std::pair<uint8_t, int64_t>, uint32_t> lit_canon;
  std::map<uint32_t, uint32_t> canon_of_slot;
  bool has_dup = false;
  for (uint32_t i = 0; i < n; ++i) {
    const Inst& inst = program.code[i];
    subtree_err[i] =
        (!all_unchecked && (meta[i].MayError() || meta[i].HasFatal())) ? 1U
                                                                       : 0U;
    program.ForEachOperand(i, [&](uint32_t op, LambScalar::Mask) {
      subtree_err[i] = static_cast<uint8_t>(subtree_err[i] | subtree_err[op]);
    });
    const bool movable = is_movable(i);
    if (!movable && !is_leaf(i)) {
      vn[i] = static_cast<uint32_t>(defs.size());
      defs.push_back({i});
      continue;
    }
    std::vector<uint64_t> key{
        static_cast<uint64_t>(inst.kind),    static_cast<uint64_t>(inst.op),
        static_cast<uint64_t>(inst.type),    static_cast<uint64_t>(inst.unary),
        static_cast<uint64_t>(inst.builtin), uint64_t{inst.arity},
        uint64_t{inst.predicate_result}};
    program.ForEachOperand(
        i, [&](uint32_t op, LambScalar::Mask) { key.push_back(vn[op]); });
    if (inst.kind == Kind::kInput) {
      key.push_back(inst.lhs < options.input_columns.size()
                        ? options.input_columns[inst.lhs]
                        : inst.lhs);
    } else if (inst.kind == Kind::kFrameSlot) {
      uint32_t slot_key =
          (use_eq_group && !is_pinned(inst.lhs)) ? inst.rhs : inst.lhs;
      const std::span<const int64_t> eq_lits =
          !eq_frame_literals.empty()
              ? eq_frame_literals
              : (guards != nullptr ? guards->frame_literals
                                   : std::span<const int64_t>{});
      if (required_slot_eqs != nullptr && !is_pinned(inst.lhs) &&
          LambScalar::FixedWidth(inst.type) && inst.lhs < eq_lits.size()) {
        const auto [lit_it, lit_fresh] = lit_canon.try_emplace(
            {static_cast<uint8_t>(inst.type), eq_lits[inst.lhs]}, slot_key);
        if (!lit_fresh && lit_it->second != slot_key) {
          canon_of_slot.emplace(inst.lhs, lit_it->second);
          slot_key = lit_it->second;
        }
      }
      key.push_back(slot_key);
    } else if (inst.kind == Kind::kImm || inst.kind == Kind::kCaseLut) {
      const uint32_t at = inst.kind == Kind::kImm ? inst.lhs : inst.rhs;
      const size_t words =
          inst.kind == Kind::kImm
              ? 1U
              : LambScalar::CaseLutWordCount(program.imm_words[at + 1U]);
      for (size_t w = 0; w < words; ++w) {
        key.push_back(std::bit_cast<uint64_t>(program.imm_words[at + w]));
      }
    }
    const auto [it, fresh] = numbering.try_emplace(
        std::move(key), static_cast<uint32_t>(defs.size()));
    if (fresh) defs.emplace_back();
    vn[i] = it->second;
    defs[vn[i]].push_back(i);
    has_dup = has_dup || (movable && defs[vn[i]].size() >= 2U);
  }
  if (!has_dup) return;

  ScalarEditor& ed = *ed_opt;

  auto known_int_const = [&](uint32_t id) -> std::optional<int64_t> {
    const Inst& inst = program.code[id];
    if (!IsIntegerLike(inst.type)) return std::nullopt;
    if (inst.kind == Kind::kImm) return program.imm_words[inst.lhs];
    if (inst.kind == Kind::kFrameSlot && guards != nullptr &&
        inst.lhs < guards->frame_literals.size()) {
      return guards->frame_literals[inst.lhs];
    }
    return std::nullopt;
  };
  auto refine_cmp = [](IntRange r, BinaryOperation op, int64_t c,
                       bool want_true) noexcept -> IntRange {
    using enum BinaryOperation;
    if (!want_true) {
      switch (op) {
        case kEquals:
          op = kNotEquals;
          break;
        case kNotEquals:
          op = kEquals;
          break;
        case kLessThan:
          op = kGreaterThanEquals;
          break;
        case kLessThanEquals:
          op = kGreaterThan;
          break;
        case kGreaterThan:
          op = kLessThanEquals;
          break;
        case kGreaterThanEquals:
          op = kLessThan;
          break;
        default:
          return r;
      }
    }
    switch (op) {
      case kEquals:
        return IntRange::Intersect(r, IntRange::Bounded(c, c));
      case kLessThan:
        return c == IntRange::kMin
                   ? IntRange::Empty()
                   : IntRange::Intersect(
                         r, IntRange::Bounded(IntRange::kMin, c - 1));
      case kLessThanEquals:
        return IntRange::Intersect(r, IntRange::Bounded(IntRange::kMin, c));
      case kGreaterThan:
        return c == IntRange::kMax
                   ? IntRange::Empty()
                   : IntRange::Intersect(
                         r, IntRange::Bounded(c + 1, IntRange::kMax));
      case kGreaterThanEquals:
        return IntRange::Intersect(r, IntRange::Bounded(c, IntRange::kMax));
      default:
        return r;
    }
  };
  auto flip_cmp = [](BinaryOperation op) noexcept {
    using enum BinaryOperation;
    switch (op) {
      case kLessThan:
        return kGreaterThan;
      case kLessThanEquals:
        return kGreaterThanEquals;
      case kGreaterThan:
        return kLessThan;
      case kGreaterThanEquals:
        return kLessThanEquals;
      default:
        return op;
    }
  };
  auto input_key = [&](uint32_t id) -> uint64_t {
    const uint32_t s = program.code[id].lhs;
    return s < options.input_columns.size() ? options.input_columns[s] : s;
  };
  // Sound over-approximation of `id`'s non-NULL INT64 range under `mask`
  // (strictly from ZoneMap guards and enclosing `kIsTrue`/`kIsNotTrue` bounds).
  const auto range_in_mask = [&](const auto& self, uint32_t id, uint32_t mask,
                                 unsigned depth) -> std::pair<IntRange, bool> {
    if (depth > 8U) return {IntRange::Full(), false};
    if (const auto c = known_int_const(id)) {
      return {IntRange::Bounded(*c, *c), true};
    }
    const Inst& inst = program.code[id];
    if (inst.kind == Kind::kInput && IsIntegerLike(inst.type)) {
      IntRange r = IntRange::Full();
      if (guards != nullptr && inst.lhs < guards->zone_maps.size()) {
        if (const ZoneMap* zm = guards->zone_maps[inst.lhs].value;
            zm != nullptr && zm->EnvelopeTrusted()) {
          if (zm->ValueCount() == 0) {
            r = IntRange::Empty();
          } else if (zm->Minimum() && zm->Maximum() &&
                     zm->Minimum()->type == inst.type &&
                     zm->Maximum()->type == inst.type &&
                     !zm->Minimum()->IsUnsigned() &&
                     !zm->Maximum()->IsUnsigned()) {
            const int64_t lo = zm->Minimum()->value.int_value;
            const int64_t hi = zm->Maximum()->value.int_value;
            if (lo <= hi) {
              r = IntRange::Intersect(r, IntRange::Bounded(lo, hi));
            }
          }
        }
      }
      const uint64_t ik = input_key(id);
      for (uint32_t m = mask; m != LambScalar::kRootMask;) {
        const uint32_t mi = m - 1U;
        m = program.MaskOf(mi);
        const Inst& minst = program.code[mi];
        if (minst.kind != Kind::kMask) continue;
        const MaskOp mop = minst.GetMaskOp();
        if (mop != MaskOp::kIsTrue && mop != MaskOp::kIsNotTrue) continue;
        const bool want_true = (mop == MaskOp::kIsTrue);
        const Inst& pi = program.code[minst.lhs];
        if (pi.kind != Kind::kBinary || !IsComparison(pi.op)) continue;
        const Inst& pli = program.code[pi.lhs];
        const Inst& pri = program.code[pi.rhs];
        if (pli.type != pri.type || pli.type != inst.type ||
            LambScalar::Predicate(pli) || LambScalar::Predicate(pri)) {
          continue;
        }
        if (pli.kind == Kind::kInput && input_key(pi.lhs) == ik) {
          if (const auto c = known_int_const(pi.rhs)) {
            r = refine_cmp(r, pi.op, *c, want_true);
          }
        } else if (pri.kind == Kind::kInput && input_key(pi.rhs) == ik) {
          if (const auto c = known_int_const(pi.lhs)) {
            r = refine_cmp(r, flip_cmp(pi.op), *c, want_true);
          }
        }
      }
      return {r, true};
    }
    if (inst.type == ValueType::kInt64 && inst.kind == Kind::kUnary &&
        inst.unary == UnaryOperation::kMinus) {
      const auto [cr, cok] = self(self, inst.lhs, mask, depth + 1U);
      const auto chk = IntRange::Sub(IntRange::Bounded(0, 0), cr);
      return {IntRange::FromChecked(chk), cok && chk.overflow_free};
    }
    if (inst.type == ValueType::kInt64 && inst.kind == Kind::kBinary &&
        (inst.op == BinaryOperation::kAdd ||
         inst.op == BinaryOperation::kSubtract ||
         inst.op == BinaryOperation::kMultiply) &&
        program.code[inst.lhs].type == ValueType::kInt64 &&
        program.code[inst.rhs].type == ValueType::kInt64) {
      const auto [lr, lok] = self(self, inst.lhs, mask, depth + 1U);
      const auto [rr, rok] = self(self, inst.rhs, mask, depth + 1U);
      const auto chk =
          inst.op == BinaryOperation::kAdd
              ? IntRange::Add(lr, rr)
              : (inst.op == BinaryOperation::kSubtract ? IntRange::Sub(lr, rr)
                                                       : IntRange::Mul(lr, rr));
      return {IntRange::FromChecked(chk), lok && rok && chk.overflow_free};
    }
    return {IntRange::Full(), false};
  };
  // True iff evaluating `id` on any row in `mask` cannot raise a new error
  // (strict-on-NULL integer ops also stay error-free when any input is NULL).
  auto safe_in_mask = [&](uint32_t id, uint32_t mask) -> bool {
    if (meta[id].HasFatal()) return false;
    if (!meta[id].MayError() || all_unchecked) return true;
    return range_in_mask(range_in_mask, id, mask, 0U).second;
  };

  // True iff every row of `mask` either lies in `arms` (already evaluates
  // `cur_id`) or satisfies `safe_in_mask(cur_id, submask)` without raising an
  // error it did not raise before.
  const auto covers_or_safe = [&](const auto& self, uint32_t cur_id,
                                  uint32_t mask,
                                  std::span<const uint32_t> arms) -> bool {
    if (std::ranges::find(arms, mask) != arms.end()) return true;
    if (safe_in_mask(cur_id, mask)) return true;
    for (uint32_t t = 0; t < n; ++t) {
      const Inst& ti = program.code[t];
      if (ti.kind != Kind::kMask || ti.GetMaskOp() != MaskOp::kIsTrue ||
          program.MaskOf(t) != mask || subtree_err[ti.lhs] != 0U ||
          !self(self, cur_id, t + 1U, arms)) {
        continue;
      }
      for (uint32_t f = 0; f < n; ++f) {
        const Inst& fi = program.code[f];
        if (fi.kind == Kind::kMask && fi.GetMaskOp() == MaskOp::kIsNotTrue &&
            program.MaskOf(f) == mask && fi.lhs == ti.lhs &&
            self(self, cur_id, f + 1U, arms)) {
          return true;
        }
      }
    }
    return false;
  };
  // Definition of value number `v` usable in `mask`, or `kInvalidId`.
  auto find_def = [&](uint32_t v, uint32_t mask) -> uint32_t {
    for (const uint32_t d : defs[v]) {
      if (ed.MaskDominates(ed.MaskAt(d), mask)) return d;
    }
    return ScalarEditor::kInvalidId;
  };

  size_t hoisted = 0;
  std::vector<uint32_t> arms;
  std::vector<uint32_t> group;
  for (uint32_t i = 0; i < n; ++i) {
    if (!is_movable(i) || defs[vn[i]].size() < 2U || ed.IsForwarded(i) ||
        program.MaskOf(i) == LambScalar::kRootMask) {
      continue;
    }
    const Inst& inst = program.code[i];
    const std::vector<uint32_t> dups = defs[vn[i]];
    uint32_t target = LambScalar::kRootMask;
    size_t target_size = 1;
    size_t prev_size = 1;
    for (uint32_t m = program.MaskOf(i); m != LambScalar::kRootMask;) {
      m = program.MaskOf(m - 1U);
      arms.clear();
      for (const uint32_t d : dups) {
        if (d < n && meta[d].IsLive() && !ed.IsForwarded(d) &&
            SafeMaskDominates(program, meta, m, program.MaskOf(d))) {
          arms.push_back(program.MaskOf(d));
        }
      }
      if (arms.size() == prev_size) continue;  // Not a common ancestor.
      prev_size = arms.size();
      bool ok = true;
      program.ForEachOperand(i, [&](uint32_t op, LambScalar::Mask) {
        ok = ok &&
             (is_leaf(op) || find_def(vn[op], m) != ScalarEditor::kInvalidId);
      });
      if (ok &&
          (safe_in_mask(i, m) || covers_or_safe(covers_or_safe, i, m, arms))) {
        target = m;
        target_size = arms.size();
      }
    }
    if (target_size < 2U) continue;

    group.clear();
    for (const uint32_t d : dups) {
      if (d < n && meta[d].IsLive() && !ed.IsForwarded(d) &&
          SafeMaskDominates(program, meta, target, program.MaskOf(d))) {
        group.push_back(d);
      }
    }
    std::vector<uint32_t> ops;
    program.ForEachOperand(i, [&](uint32_t op, LambScalar::Mask) {
      uint32_t def = find_def(vn[op], target);
      if (def == ScalarEditor::kInvalidId) {
        const Inst& leaf = program.code[op];
        def =
            leaf.kind == Kind::kImm
                ? ed.AddImmFixed(leaf.type, program.imm_words[leaf.lhs], target)
                : ed.Emit(leaf, {}, target);
        defs[vn[op]].push_back(def);
      }
      ops.push_back(def);
    });
    uint32_t hid = ScalarEditor::kInvalidId;
    if (inst.kind == Kind::kUnary) {
      hid = ed.AddUnary(inst.unary, ops[0], inst.type, target);
    } else if (inst.kind == Kind::kCast || inst.kind == Kind::kBinary) {
      Inst moved = inst;
      moved.lhs = ops[0];
      if (inst.kind == Kind::kBinary) moved.rhs = ops[1];
      hid = ed.Emit(moved, {}, target);
    } else if (inst.kind == Kind::kInRange) {
      hid = ed.AddInRange(ops[0], ops[1], ops[2], inst.InRangeFlags(), target);
    } else if (inst.kind == Kind::kCaseLut) {
      hid = ed.AddCaseLut(ops[0], program.DecodeCaseLut(inst), target);
    } else {
      hid = ed.AddCall(inst.builtin, ops, inst.type, target);
    }
    if (hid == ScalarEditor::kInvalidId) continue;
    defs[vn[i]].push_back(hid);
    for (const uint32_t g : group) {
      if (ed.ReplaceAllUsesWith(g, hid)) {
        ++hoisted;
        if (required_slot_eqs != nullptr && !canon_of_slot.empty()) {
          const auto collect_eqs = [&](const auto& self,
                                       uint32_t node) -> void {
            if (node >= n) return;
            const Inst& ni = program.code[node];
            if (ni.kind == Kind::kFrameSlot) {
              if (const auto it = canon_of_slot.find(ni.lhs);
                  it != canon_of_slot.end()) {
                required_slot_eqs->emplace_back(std::min(it->second, ni.lhs),
                                                std::max(it->second, ni.lhs));
              }
              return;
            }
            program.ForEachOperand(
                node, [&](uint32_t op, LambScalar::Mask) { self(self, op); });
          };
          collect_eqs(collect_eqs, g);
        }
      }
    }
  }
  if (hoisted == 0) {
    if (required_slot_eqs != nullptr) required_slot_eqs->clear();
    return;
  }
  if (auto cand = ed.Commit()) {
    program = std::move(*cand);
    stats.masks_hoisted += hoisted;
    stats.gvn_eliminated += ed.HashConsHits();
    stats.dce_eliminated += ed.LastDceEliminated();
    if (required_slot_eqs != nullptr && !required_slot_eqs->empty()) {
      std::ranges::sort(*required_slot_eqs);
      const auto dup = std::ranges::unique(*required_slot_eqs);
      required_slot_eqs->erase(dup.begin(), dup.end());
    }
  } else if (required_slot_eqs != nullptr) {
    required_slot_eqs->clear();
  }
}

[[nodiscard]] bool IsQueryInvariantScalar(const LambScalar& program,
                                          std::span<const InstMeta> meta,
                                          uint32_t id) noexcept {
  const Inst& inst = program.code[id];
  if (inst.kind == Kind::kImm || inst.kind == Kind::kFrameSlot) return true;
  return FreqScope::Rank(meta[id].value_scope) <=
         FreqScope::Rank(FreqScopeTag::kQuery);
}

struct ExtractedBound {
  uint32_t value_id{};
  uint32_t bound_id{};
  bool is_lower{false};
  bool inclusive{true};
};

[[nodiscard]] bool SameRangeValue(const LambScalar& program,
                                  std::span<const size_t> input_columns,
                                  uint32_t a, uint32_t b) noexcept {
  if (a == b) return true;
  const Inst& ia = program.code[a];
  const Inst& ib = program.code[b];
  if (ia.kind != Kind::kInput || ib.kind != Kind::kInput ||
      ia.type != ib.type || ia.predicate_result || ib.predicate_result)
    return false;
  if (ia.lhs == ib.lhs) return true;
  return ia.lhs < input_columns.size() && ib.lhs < input_columns.size() &&
         input_columns[ia.lhs] == input_columns[ib.lhs];
}

[[nodiscard]] std::optional<ExtractedBound> ExtractRangeBound(
    const LambScalar& program, std::span<const InstMeta> meta, uint32_t id,
    bool require_literal_leaf, bool inclusive_only) noexcept {
  const Inst& inst = program.code[id];
  if (inst.kind != Kind::kBinary) return {};
  using enum BinaryOperation;
  const bool is_inc =
      inst.op == kGreaterThanEquals || inst.op == kLessThanEquals;
  const bool is_strict = inst.op == kGreaterThan || inst.op == kLessThan;
  if (!is_inc && (inclusive_only || !is_strict)) return {};
  const Inst& li = program.code[inst.lhs];
  const Inst& ri = program.code[inst.rhs];
  if (li.type != ri.type || !IsIntegerLike(li.type) ||
      LambScalar::Predicate(li) || LambScalar::Predicate(ri))
    return {};
  const bool lhs_inv = require_literal_leaf
                           ? LambScalar::IsLiteralLeaf(li.kind)
                           : IsQueryInvariantScalar(program, meta, inst.lhs);
  const bool rhs_inv = require_literal_leaf
                           ? LambScalar::IsLiteralLeaf(ri.kind)
                           : IsQueryInvariantScalar(program, meta, inst.rhs);
  if (rhs_inv && !lhs_inv) {
    return ExtractedBound{
        inst.lhs, inst.rhs,
        inst.op == kGreaterThanEquals || inst.op == kGreaterThan, is_inc};
  }
  if (lhs_inv && !rhs_inv) {
    return ExtractedBound{inst.rhs, inst.lhs,
                          inst.op == kLessThanEquals || inst.op == kLessThan,
                          is_inc};
  }
  return {};
}

// E7a: matches a pure simple CASE chain (2..16 arms, span <= 16) on a
// non-predicate INT64 key rooted at `root_id`, inserting inner `kSelect` links
// into `inner_links` when non-null.
[[nodiscard]] std::optional<std::pair<uint32_t, LambScalar::CaseLutView>>
TryMatchCaseLut(const LambScalar& program, std::span<const InstMeta> meta,
                uint32_t root_id, std::unordered_set<uint32_t>* inner_links) {
  const Inst& root = program.code[root_id];
  if (root.kind != Kind::kSelect || root.type != ValueType::kInt64 ||
      LambScalar::Predicate(root))
    return std::nullopt;
  auto parse_case_eq = [&](uint32_t cmp_id, uint32_t* key_out,
                           int64_t* imm_out) noexcept -> bool {
    const Inst& ci = program.code[cmp_id];
    if (ci.kind != Kind::kBinary || ci.op != BinaryOperation::kEquals)
      return false;
    const Inst& li = program.code[ci.lhs];
    const Inst& ri = program.code[ci.rhs];
    if (li.type != ValueType::kInt64 || ri.type != ValueType::kInt64 ||
        LambScalar::Predicate(li) || LambScalar::Predicate(ri))
      return false;
    if (ri.kind == Kind::kImm && li.kind != Kind::kImm) {
      *key_out = ci.lhs;
      *imm_out = program.imm_words[ri.lhs];
      return true;
    }
    if (li.kind == Kind::kImm && ri.kind != Kind::kImm) {
      *key_out = ci.rhs;
      *imm_out = program.imm_words[li.lhs];
      return true;
    }
    return false;
  };
  auto parse_pure_int_leaf = [&](uint32_t leaf_id, int64_t* val_out,
                                 bool* null_out) noexcept -> bool {
    const Inst& li = program.code[leaf_id];
    if (li.type != ValueType::kInt64 || LambScalar::Predicate(li)) return false;
    if (li.kind == Kind::kNull) {
      *val_out = 0;
      *null_out = true;
      return true;
    }
    if (li.kind == Kind::kImm) {
      *val_out = program.imm_words[li.lhs];
      *null_out = false;
      return true;
    }
    return false;
  };
  struct CaseArm {
    int64_t key{};
    int64_t val{};
    bool is_null{};
  };
  std::array<CaseArm, LambScalar::kCaseLutMaxSpan> arms{};
  std::array<uint32_t, LambScalar::kCaseLutMaxSpan> seen_links{};
  size_t arm_count = 0;
  size_t link_count = 0;
  uint32_t key_id = UINT32_MAX;
  uint32_t cur = root_id;
  int64_t else_val = 0;
  bool else_is_null = false;
  int64_t min_k = 0;
  int64_t max_k = 0;
  while (true) {
    if (arm_count >= LambScalar::kCaseLutMaxSpan) return std::nullopt;
    const Inst& si = program.code[cur];
    if (si.kind != Kind::kSelect || si.type != ValueType::kInt64 ||
        LambScalar::Predicate(si))
      return std::nullopt;
    uint32_t this_key = 0;
    int64_t k_val = 0;
    int64_t then_val = 0;
    bool then_null = false;
    if (!parse_case_eq(si.lhs, &this_key, &k_val) ||
        !parse_pure_int_leaf(program.SelectThen(cur), &then_val, &then_null))
      return std::nullopt;
    if (arm_count == 0) {
      key_id = this_key;
      min_k = max_k = k_val;
    } else {
      if (this_key != key_id) return std::nullopt;
      min_k = std::min(min_k, k_val);
      max_k = std::max(max_k, k_val);
      if (static_cast<platform::UInt128>(max_k) -
              static_cast<platform::UInt128>(min_k) >=
          LambScalar::kCaseLutMaxSpan)
        return std::nullopt;
    }
    arms[arm_count++] = CaseArm{k_val, then_val, then_null};
    const uint32_t el = program.SelectElse(cur);
    if (parse_pure_int_leaf(el, &else_val, &else_is_null)) break;
    if (program.code[el].kind == Kind::kSelect) {
      if (link_count < seen_links.size()) seen_links[link_count++] = el;
      cur = el;
      continue;
    }
    return std::nullopt;
  }
  if (arm_count < 2) return std::nullopt;
  if (!SafeMaskDominates(program, meta, program.MaskOf(key_id),
                         program.MaskOf(root_id)))
    return std::nullopt;
  if (inner_links != nullptr) {
    for (size_t k = 0; k < link_count; ++k) inner_links->insert(seen_links[k]);
  }
  LambScalar::CaseLutView lut;
  lut.base = min_k;
  lut.span = static_cast<uint8_t>(static_cast<uint64_t>(max_k) -
                                  static_cast<uint64_t>(min_k) + 1U);
  lut.else_val = else_val;
  lut.else_is_null = else_is_null;
  lut.values.fill(else_val);
  lut.null_mask = 0;
  uint16_t seen = 0;
  for (size_t a = 0; a < arm_count; ++a) {
    const auto slot = static_cast<uint8_t>(static_cast<uint64_t>(arms[a].key) -
                                           static_cast<uint64_t>(min_k));
    const auto bit = static_cast<uint16_t>(uint16_t{1} << slot);
    if ((seen & bit) != 0) continue;  // First match wins.
    seen |= bit;
    lut.values[slot] = arms[a].val;
    if (arms[a].is_null) lut.null_mask |= bit;
  }
  if (else_is_null) {
    for (uint8_t s = 0; s < lut.span; ++s) {
      const auto bit = static_cast<uint16_t>(uint16_t{1} << s);
      if ((seen & bit) == 0) lut.null_mask |= bit;
    }
  }
  bool all_byte = else_is_null || (else_val >= 0 && else_val <= 255);
  for (uint8_t s = 0; s < lut.span && all_byte; ++s) {
    if ((lut.null_mask & (uint16_t{1} << s)) != 0) continue;
    all_byte = lut.values[s] >= 0 && lut.values[s] <= 255;
  }
  lut.all_byte_values = all_byte;
  return std::pair{key_id, lut};
}

StageOptResult AnalyzeImpl(const LambScalar& program,
                           const StageOptOptions& options,
                           const StageInputGuards& guards,
                           StageOptStats stats) {
  StageOptResult result;
  result.stats = stats;
  if (!program.Valid()) return result;

  const size_t n = program.code.size();
  const auto meta = program.Analyze();
  result.facts.resize(n);
  // G2 (U4c): track strictly-proven and guarded INT64 KnownBits separately so
  // e.g. `x & 1` stays `kProven` even when `x` carries a ZoneMap guard, while
  // guarded bits can never be laundered into `kProven`.
  std::vector<KnownBits> kb_proven(n, KnownBits::Unknown());
  std::vector<Fact<KnownBits>> kb_best(
      n, Fact<KnownBits>{KnownBits::Unknown(), FactStrength::kProven});

  auto set_null = [](ScalarInstFacts& f, NullState ns,
                     FactStrength s) noexcept {
    f.null_state = ns;
    f.null_strength = ns == NullState::kMayNull ? FactStrength::kNone : s;
  };
  auto set_err = [](ScalarInstFacts& f, ErrorState es,
                    FactStrength s) noexcept {
    f.error_state = es;
    f.error_strength = es == ErrorState::kNever ? s : FactStrength::kNone;
  };
  auto set_bool_range = [](ScalarInstFacts& f) noexcept {
    if (f.null_state == NullState::kAlwaysNull) {
      f.int_range = IntRange::Empty();
      f.range_strength = f.null_strength;
    } else {
      f.int_range = IntRange::Bounded(0, 1);
      f.range_strength = FactStrength::kProven;
    }
  };
  auto set_checked_err = [&](ScalarInstFacts& f, ErrorState child_err,
                             FactStrength child_err_s,
                             FactStrength own_unchecked) noexcept {
    if (own_unchecked != FactStrength::kNone) {
      set_err(f, child_err, MeetFactStrength(child_err_s, own_unchecked));
    } else {
      set_err(f, JoinErrorState(child_err, ErrorState::kMaySqlError),
              FactStrength::kNone);
    }
  };

  // E14: bounded-depth path-sensitive IntRange / NullState / != refinements
  // along `kMask` edges. Strictly per-mask (never leaks across joins) and
  // tracks per-refinement FactStrength so kGuarded facts are never laundered
  // into kProven.
  struct MaskRefine {
    uint32_t ssa_id{UINT32_MAX};
    IntRange ir{IntRange::Full()};
    FactStrength ir_s{FactStrength::kNone};
    DoubleRange dr{DoubleRange::Full()};
    FactStrength dr_s{FactStrength::kNone};
    NullState ns{NullState::kMayNull};
    FactStrength ns_s{FactStrength::kNone};
    int64_t ne_val{0};
    FactStrength ne_s{FactStrength::kNone};
  };
  struct MaskRefineList {
    std::array<MaskRefine, 2> items{};
    uint8_t count{0};
  };
  std::vector<MaskRefineList> mask_refines;
  if (!program.masks.empty()) mask_refines.resize(n);
  bool any_mask_refine = false;

  auto fact_at = [&](uint32_t id, uint32_t m,
                     FactStrength* nonzero_s_out = nullptr) -> ScalarInstFacts {
    if (nonzero_s_out != nullptr) *nonzero_s_out = FactStrength::kNone;
    ScalarInstFacts out = result.facts[id];
    if (!any_mask_refine || m == LambScalar::kRootMask) return out;
    constexpr unsigned kMaxRefineDepth = 16;
    uint32_t cur = m;
    for (unsigned depth = 0;
         cur != LambScalar::kRootMask && depth < kMaxRefineDepth; ++depth) {
      const MaskRefineList& list = mask_refines[cur - 1U];
      for (uint8_t k = 0; k < list.count; ++k) {
        const MaskRefine& r = list.items[k];
        if (r.ssa_id != id) continue;
        if (r.ns_s != FactStrength::kNone && r.ns != NullState::kMayNull) {
          if (out.null_state == NullState::kMayNull) {
            set_null(out, r.ns, r.ns_s);
          } else if (out.null_state == r.ns) {
            out.null_strength = JoinFactStrength(out.null_strength, r.ns_s);
          } else {
            out.int_range = IntRange::Empty();
            out.range_strength = MeetFactStrength(out.null_strength, r.ns_s);
          }
        }
        if (r.ir_s != FactStrength::kNone) {
          const IntRange inter = IntRange::Intersect(out.int_range, r.ir);
          const FactStrength met = MeetFactStrength(out.range_strength, r.ir_s);
          if (inter == r.ir && inter == out.int_range) {
            out.range_strength = JoinFactStrength(out.range_strength, r.ir_s);
          } else if (inter == r.ir) {
            out.range_strength = JoinFactStrength(met, r.ir_s);
          } else if (inter != out.int_range) {
            out.range_strength = met;
          }
          out.int_range = inter;
        }
        if (r.dr_s != FactStrength::kNone &&
            program.code[id].type == ValueType::kDouble) {
          const DoubleRange inter =
              IntersectDoubleRange(out.double_range, r.dr);
          const FactStrength met = MeetFactStrength(out.range_strength, r.dr_s);
          if (inter == r.dr && inter == out.double_range) {
            out.range_strength = JoinFactStrength(out.range_strength, r.dr_s);
          } else if (inter == r.dr) {
            out.range_strength = JoinFactStrength(met, r.dr_s);
          } else if (inter != out.double_range) {
            out.range_strength = met;
          }
          out.double_range = inter;
        }
        if (r.ne_s != FactStrength::kNone) {
          if (r.ne_val == 0 && nonzero_s_out != nullptr) {
            *nonzero_s_out = JoinFactStrength(*nonzero_s_out, r.ne_s);
          }
          if (!out.int_range.is_empty) {
            if (out.int_range.lo == r.ne_val && out.int_range.hi == r.ne_val) {
              out.int_range = IntRange::Empty();
              out.range_strength = MeetFactStrength(out.range_strength, r.ne_s);
            } else if (out.int_range.lo == r.ne_val) {
              out.int_range = IntRange::Bounded(r.ne_val + 1, out.int_range.hi);
              out.range_strength = MeetFactStrength(out.range_strength, r.ne_s);
            } else if (out.int_range.hi == r.ne_val) {
              out.int_range = IntRange::Bounded(out.int_range.lo, r.ne_val - 1);
              out.range_strength = MeetFactStrength(out.range_strength, r.ne_s);
            }
          }
        }
      }
      cur = program.MaskOf(cur - 1U);
    }
    if (out.null_state == NullState::kAlwaysNull) {
      if (!out.int_range.is_empty) {
        out.int_range = IntRange::Empty();
        out.range_strength = out.null_strength;
      }
      if (!out.double_range.is_empty) {
        out.double_range = DoubleRange::Empty();
        out.range_strength = out.null_strength;
      }
    }
    if (program.code[id].type == ValueType::kInt64 && !out.int_range.is_empty &&
        out.int_range.IsBoolCanonical()) {
      out.bool_canonical =
          JoinFactStrength(out.bool_canonical, out.range_strength);
    }
    return out;
  };
  auto record_mask_refine = [&](size_t mask_idx, const Inst& minst) {
    if (mask_refines.empty()) return;
    MaskRefineList& dst = mask_refines[mask_idx];
    auto push = [&](const MaskRefine& mr) {
      if (dst.count >= dst.items.size()) return;
      if (LambScalar::IsLiteralLeaf(program.code[mr.ssa_id].kind)) return;
      if (mr.ir_s == FactStrength::kNone && mr.dr_s == FactStrength::kNone &&
          mr.ns_s == FactStrength::kNone && mr.ne_s == FactStrength::kNone) {
        return;
      }
      dst.items[dst.count++] = mr;
      any_mask_refine = true;
    };
    const MaskOp mop = minst.GetMaskOp();
    const uint32_t parent_m = program.MaskOf(mask_idx);
    if (mop == MaskOp::kIsNull) {
      MaskRefine mr;
      mr.ssa_id = minst.lhs;
      mr.ns = NullState::kAlwaysNull;
      mr.ns_s = FactStrength::kProven;
      mr.ir = IntRange::Empty();
      mr.ir_s = FactStrength::kProven;
      if (program.code[minst.lhs].type == ValueType::kDouble) {
        mr.dr = DoubleRange::Empty();
        mr.dr_s = FactStrength::kProven;
      }
      push(mr);
      return;
    }
    bool want_true = false;
    bool allow_null = false;
    if (mop == MaskOp::kIsTrue) {
      want_true = true;
      allow_null = false;
    } else if (mop == MaskOp::kAndRight) {
      want_true = true;
      allow_null = true;
    } else if (mop == MaskOp::kIsNotTrue || mop == MaskOp::kOrRight) {
      want_true = false;
      allow_null = true;
    } else {
      return;
    }
    uint32_t pid = minst.lhs;
    while (program.code[pid].kind == Kind::kUnary &&
           program.code[pid].unary == UnaryOperation::kNot) {
      want_true = !want_true;
      pid = program.code[pid].lhs;
    }
    const Inst& pi = program.code[pid];
    if (pi.kind == Kind::kUnary && (pi.unary == UnaryOperation::kIsNull ||
                                    pi.unary == UnaryOperation::kIsNotNull)) {
      // IS [NOT] NULL is never NULL, so nullability holds even when allow_null.
      const bool is_null_res =
          (pi.unary == UnaryOperation::kIsNull) == want_true;
      MaskRefine mr;
      mr.ssa_id = pi.lhs;
      mr.ns = is_null_res ? NullState::kAlwaysNull : NullState::kNotNull;
      mr.ns_s = FactStrength::kProven;
      if (is_null_res) {
        mr.ir = IntRange::Empty();
        mr.ir_s = FactStrength::kProven;
        if (program.code[pi.lhs].type == ValueType::kDouble) {
          mr.dr = DoubleRange::Empty();
          mr.dr_s = FactStrength::kProven;
        }
      }
      push(mr);
      return;
    }
    if (!want_true && pi.kind == Kind::kCallBuiltin && pi.arity == 1 &&
        (pi.builtin == ScalarFunctionId::kIsNan ||
         pi.builtin == ScalarFunctionId::kIsInf) &&
        program.code[pi.lhs].type == ValueType::kDouble) {
      MaskRefine mr;
      mr.ssa_id = pi.lhs;
      if (!allow_null) {
        mr.ns = NullState::kNotNull;
        mr.ns_s = FactStrength::kProven;
      }
      if (pi.builtin == ScalarFunctionId::kIsNan) {
        mr.dr = {-DoubleRange::kInf, DoubleRange::kInf, false, false};
        mr.dr_s = FactStrength::kProven;
      } else {
        const double mx = std::numeric_limits<double>::max();
        mr.dr = {-mx, mx, true, false};
        mr.dr_s = FactStrength::kProven;
      }
      push(mr);
      return;
    }
    if (pi.kind == Kind::kInRange && want_true) {
      MaskRefine mr;
      mr.ssa_id = pi.lhs;
      if (!allow_null) {
        mr.ns = NullState::kNotNull;
        mr.ns_s = FactStrength::kProven;
      }
      IntRange r = IntRange::Full();
      const uint8_t flags = pi.InRangeFlags();
      const Inst& li = program.code[program.InRangeLo(pid)];
      const Inst& hi = program.code[program.InRangeHi(pid)];
      if (li.kind == Kind::kImm) {
        const int64_t lv = program.imm_words[li.lhs];
        if ((flags & LambScalar::kInRangeLoInclusive) != 0) {
          r = IntRange::Intersect(r, IntRange::Bounded(lv, IntRange::kMax));
        } else {
          r = lv == IntRange::kMax
                  ? IntRange::Empty()
                  : IntRange::Intersect(
                        r, IntRange::Bounded(lv + 1, IntRange::kMax));
        }
      }
      if (hi.kind == Kind::kImm) {
        const int64_t hv = program.imm_words[hi.lhs];
        if ((flags & LambScalar::kInRangeHiInclusive) != 0) {
          r = IntRange::Intersect(r, IntRange::Bounded(IntRange::kMin, hv));
        } else {
          r = hv == IntRange::kMin
                  ? IntRange::Empty()
                  : IntRange::Intersect(
                        r, IntRange::Bounded(IntRange::kMin, hv - 1));
        }
      }
      if (!r.IsFull()) {
        mr.ir = r;
        mr.ir_s = FactStrength::kProven;
      }
      push(mr);
      return;
    }
    if (pi.kind != Kind::kBinary || !IsComparison(pi.op)) return;
    const Inst& ai = program.code[pi.lhs];
    const Inst& bi = program.code[pi.rhs];
    auto flip_cmp = [](BinaryOperation op) noexcept {
      using enum BinaryOperation;
      switch (op) {
        case kLessThan:
          return kGreaterThan;
        case kLessThanEquals:
          return kGreaterThanEquals;
        case kGreaterThan:
          return kLessThan;
        case kGreaterThanEquals:
          return kLessThanEquals;
        default:
          return op;
      }
    };
    if (ai.type == ValueType::kDouble && bi.type == ValueType::kDouble &&
        !LambScalar::Predicate(ai) && !LambScalar::Predicate(bi)) {
      using enum BinaryOperation;
      const bool eff_eq_from_ne = !want_true && pi.op == kNotEquals;
      if ((!want_true && !eff_eq_from_ne) ||
          (want_true && pi.op == kNotEquals) || LambScalar::IsDistinct(pi.op)) {
        return;
      }
      const bool same_self = (pi.lhs == pi.rhs);
      auto emit_dbl_side = [&](uint32_t x, uint32_t y, BinaryOperation cmp_op) {
        const ScalarInstFacts yf = fact_at(y, parent_m);
        MaskRefine mr;
        mr.ssa_id = x;
        if (!allow_null) {
          mr.ns = NullState::kNotNull;
          mr.ns_s = FactStrength::kProven;
        }
        const bool y_non_null_ok =
            !allow_null || yf.null_state == NullState::kNotNull;
        const FactStrength nan_free_s =
            !allow_null ? FactStrength::kProven
                        : (same_self ? FactStrength::kProven
                                     : (y_non_null_ok ? yf.null_strength
                                                      : FactStrength::kNone));
        const FactStrength base_s =
            !allow_null
                ? yf.range_strength
                : (y_non_null_ok
                       ? MeetFactStrength(yf.range_strength, yf.null_strength)
                       : FactStrength::kNone);
        const BinaryOperation eff = eff_eq_from_ne ? kEquals : cmp_op;
        const DoubleRange& yr = yf.double_range;
        const double dbl_max = std::numeric_limits<double>::max();
        if (base_s != FactStrength::kNone && !yr.may_be_nan &&
            !std::isnan(yr.lo) && !std::isnan(yr.hi)) {
          if (yr.is_empty) {
            mr.dr = DoubleRange::Empty();
            mr.dr_s = base_s;
          } else if (eff == kEquals) {
            mr.dr = {WidenZeroLo(yr.lo), WidenZeroHi(yr.hi), false, false};
            mr.dr_s = base_s;
          } else if (eff == kLessThan || eff == kLessThanEquals) {
            const double hi = (eff == kLessThan && yr.hi == DoubleRange::kInf)
                                  ? dbl_max
                                  : WidenZeroHi(yr.hi);
            mr.dr = {-DoubleRange::kInf, hi, false, false};
            mr.dr_s = base_s;
          } else if (eff == kGreaterThan || eff == kGreaterThanEquals) {
            const double lo =
                (eff == kGreaterThan && yr.lo == -DoubleRange::kInf)
                    ? -dbl_max
                    : WidenZeroLo(yr.lo);
            mr.dr = {lo, DoubleRange::kInf, false, false};
            mr.dr_s = base_s;
          }
        } else if (nan_free_s != FactStrength::kNone &&
                   (eff == kEquals || eff == kLessThan ||
                    eff == kLessThanEquals || eff == kGreaterThan ||
                    eff == kGreaterThanEquals)) {
          // IEEE-754 ordered comparisons evaluate FALSE on NaN; entering the
          // true branch proves x is not NaN even when y's bounds are unknown.
          mr.dr = {-DoubleRange::kInf, DoubleRange::kInf, false, false};
          mr.dr_s = nan_free_s;
        }
        push(mr);
      };
      emit_dbl_side(pi.lhs, pi.rhs, pi.op);
      if (!same_self) emit_dbl_side(pi.rhs, pi.lhs, flip_cmp(pi.op));
      return;
    }
    if (ai.type != bi.type || !IsIntegerLike(ai.type) ||
        LambScalar::Predicate(ai) || LambScalar::Predicate(bi)) {
      return;
    }
    auto negate_cmp = [](BinaryOperation op) noexcept {
      using enum BinaryOperation;
      switch (op) {
        case kEquals:
          return kNotEquals;
        case kNotEquals:
          return kEquals;
        case kLessThan:
          return kGreaterThanEquals;
        case kLessThanEquals:
          return kGreaterThan;
        case kGreaterThan:
          return kLessThanEquals;
        case kGreaterThanEquals:
          return kLessThan;
        default:
          return op;
      }
    };
    auto emit_side = [&](uint32_t x, uint32_t y, BinaryOperation cmp_op) {
      const ScalarInstFacts yf = fact_at(y, parent_m);
      MaskRefine mr;
      mr.ssa_id = x;
      if (!allow_null) {
        mr.ns = NullState::kNotNull;
        mr.ns_s = FactStrength::kProven;
      }
      // When the mask allows NULL predicates (kAndRight/kOrRight/kIsNotTrue),
      // `x cmp y` only constrains non-NULL `x` if `y` is guaranteed non-NULL.
      FactStrength base_s = FactStrength::kNone;
      if (!allow_null) {
        base_s = yf.range_strength;
      } else if (yf.null_state == NullState::kNotNull) {
        base_s = MeetFactStrength(yf.range_strength, yf.null_strength);
      }
      if (base_s != FactStrength::kNone) {
        const BinaryOperation eff = want_true ? cmp_op : negate_cmp(cmp_op);
        const IntRange& yr = yf.int_range;
        using enum BinaryOperation;
        if (eff == kEquals) {
          if (!yr.IsFull()) {
            mr.ir = yr;
            mr.ir_s = base_s;
          }
        } else if (eff == kNotEquals) {
          if (!yr.is_empty && yr.lo == yr.hi) {
            mr.ne_val = yr.lo;
            mr.ne_s = base_s;
          }
        } else if (eff == kLessThan) {
          mr.ir = (yr.is_empty || yr.hi == IntRange::kMin)
                      ? IntRange::Empty()
                      : IntRange::Bounded(IntRange::kMin, yr.hi - 1);
          mr.ir_s = base_s;
        } else if (eff == kLessThanEquals) {
          if (yr.is_empty || yr.hi < IntRange::kMax) {
            mr.ir = yr.is_empty ? IntRange::Empty()
                                : IntRange::Bounded(IntRange::kMin, yr.hi);
            mr.ir_s = base_s;
          }
        } else if (eff == kGreaterThan) {
          mr.ir = (yr.is_empty || yr.lo == IntRange::kMax)
                      ? IntRange::Empty()
                      : IntRange::Bounded(yr.lo + 1, IntRange::kMax);
          mr.ir_s = base_s;
        } else if (eff == kGreaterThanEquals) {
          if (yr.is_empty || yr.lo > IntRange::kMin) {
            mr.ir = yr.is_empty ? IntRange::Empty()
                                : IntRange::Bounded(yr.lo, IntRange::kMax);
            mr.ir_s = base_s;
          }
        }
      }
      push(mr);
    };
    emit_side(pi.lhs, pi.rhs, pi.op);
    emit_side(pi.rhs, pi.lhs, flip_cmp(pi.op));
  };
  auto div_nonzero_strength =
      [](const ScalarInstFacts& lf, const ScalarInstFacts& rf,
         FactStrength rf_nz_s) noexcept -> FactStrength {
    if (rf_nz_s == FactStrength::kNone) return FactStrength::kNone;
    if (lf.int_range.is_empty) return lf.range_strength;
    if (lf.int_range.lo > IntRange::kMin) {
      return MeetFactStrength(rf_nz_s, lf.range_strength);
    }
    if (!rf.int_range.Contains(-1)) {
      return MeetFactStrength(rf_nz_s, rf.range_strength);
    }
    return FactStrength::kNone;
  };

  // Forward pass: E1 bool_canonical, E2a-b interval & ZoneMap guard
  // propagation, E3 (val, null, err) dataflow, E4 narrowing / InRange / pow2,
  // E14 path-sensitive kMask edge refinement.
  for (size_t i = 0; i < n; ++i) {
    const Inst& inst = program.code[i];
    const uint32_t cur_m = program.MaskOf(i);
    ScalarInstFacts& f = result.facts[i];
    KnownBits cur_kb_p = KnownBits::Unknown();
    KnownBits cur_kb_g = KnownBits::Unknown();
    f.int_range = IntRange::Full();
    f.double_range = DoubleRange::Full();
    f.range_strength = FactStrength::kProven;
    set_null(f, NullState::kMayNull, FactStrength::kNone);
    set_err(f,
            meta[i].HasFatal() ? ErrorState::kMayFatal
                               : (meta[i].MayError() ? ErrorState::kMaySqlError
                                                     : ErrorState::kNever),
            FactStrength::kProven);

    switch (inst.kind) {
      case Kind::kDerivedFrame:
      case Kind::kMask:
        set_null(f, NullState::kNotNull, FactStrength::kProven);
        f.unchecked = FactStrength::kProven;
        set_err(f, ErrorState::kNever, FactStrength::kProven);
        if (inst.kind == Kind::kMask) record_mask_refine(i, inst);
        break;
      case Kind::kNull:
        set_null(f, NullState::kAlwaysNull, FactStrength::kProven);
        set_err(f, ErrorState::kNever, FactStrength::kProven);
        f.unchecked = FactStrength::kProven;
        f.int_range = IntRange::Empty();
        f.double_range = DoubleRange::Empty();
        f.range_strength = FactStrength::kProven;
        if (inst.type == ValueType::kDate) {
          f.date_range_check_free = FactStrength::kProven;
          f.date_clamp_redundant = FactStrength::kProven;
        }
        break;
      case Kind::kImm: {
        set_null(f, NullState::kNotNull, FactStrength::kProven);
        set_err(f,
                meta[i].HasFatal() ? ErrorState::kMayFatal : ErrorState::kNever,
                FactStrength::kProven);
        f.unchecked =
            meta[i].HasFatal() ? FactStrength::kNone : FactStrength::kProven;
        f.range_strength = FactStrength::kProven;
        if (IsIntegerLike(inst.type)) {
          const int64_t v = program.imm_words[inst.lhs];
          f.int_range = IntRange::Singleton(v);
          if (inst.type == ValueType::kInt64) {
            cur_kb_p = KnownBits::Constant(v);
            cur_kb_g = cur_kb_p;
            if (f.int_range.IsBoolCanonical())
              f.bool_canonical = FactStrength::kProven;
          }
          if (inst.type == ValueType::kDate && v >= kDateMinDays &&
              v <= kDateMaxDays) {
            f.date_range_check_free = FactStrength::kProven;
            f.date_clamp_redundant = FactStrength::kProven;
          }
        } else if (inst.type == ValueType::kDouble) {
          const double d = std::bit_cast<double>(program.imm_words[inst.lhs]);
          f.double_range = DoubleRange::Singleton(d);
        }
        break;
      }
      case Kind::kFrameSlot:
        set_null(f, NullState::kNotNull, FactStrength::kProven);
        set_err(f,
                meta[i].HasFatal() ? ErrorState::kMayFatal : ErrorState::kNever,
                FactStrength::kProven);
        f.unchecked =
            meta[i].HasFatal() ? FactStrength::kNone : FactStrength::kProven;
        if (inst.lhs < guards.frame_literals.size()) {
          const int64_t w = guards.frame_literals[inst.lhs];
          if (IsIntegerLike(inst.type)) {
            f.int_range = IntRange::Singleton(w);
            f.range_strength = FactStrength::kGuarded;
            result.used_zone_map_guard = true;
            if (inst.type == ValueType::kInt64) {
              cur_kb_g = KnownBits::Constant(w);
              if (f.int_range.IsBoolCanonical()) {
                f.bool_canonical = FactStrength::kGuarded;
              }
            }
            if (inst.type == ValueType::kDate && w >= kDateMinDays &&
                w <= kDateMaxDays) {
              f.date_range_check_free = FactStrength::kGuarded;
              f.date_clamp_redundant = FactStrength::kGuarded;
            }
          } else if (inst.type == ValueType::kDouble) {
            const double d = std::bit_cast<double>(w);
            f.double_range = DoubleRange::Singleton(d);
            if (f.double_range.IsFiniteNoNan()) {
              f.range_strength = FactStrength::kGuarded;
              result.used_zone_map_guard = true;
            }
          }
        }
        break;
      case Kind::kInput: {
        const uint32_t slot = inst.lhs;
        set_err(f,
                meta[i].HasFatal() ? ErrorState::kMayFatal : ErrorState::kNever,
                FactStrength::kProven);
        f.unchecked =
            meta[i].HasFatal() ? FactStrength::kNone : FactStrength::kProven;
        if (slot < guards.not_null.size() && guards.not_null[slot].value)
          set_null(f, NullState::kNotNull, FactStrength::kProven);
        if (inst.type == ValueType::kInt64 &&
            slot < guards.bool_canonical.size() &&
            guards.bool_canonical[slot].value) {
          f.bool_canonical = FactStrength::kProven;
          f.int_range = IntRange::Bounded(0, 1);
          f.range_strength = FactStrength::kProven;
        }
        if (slot < guards.zone_maps.size()) {
          const ZoneMap* zm = guards.zone_maps[slot].value;
          if (zm != nullptr && zm->EnvelopeTrusted()) {
            if (zm->NullCount() == 0 && f.null_state != NullState::kNotNull) {
              set_null(f, NullState::kNotNull, FactStrength::kGuarded);
              result.used_zone_map_guard = true;
            }
            if (zm->ValueCount() == 0) {
              set_null(f, NullState::kAlwaysNull, FactStrength::kGuarded);
              f.int_range = IntRange::Empty();
              f.double_range = DoubleRange::Empty();
              f.range_strength = FactStrength::kGuarded;
              result.used_zone_map_guard = true;
              if (inst.type == ValueType::kDate) {
                f.date_range_check_free = FactStrength::kGuarded;
                f.date_clamp_redundant = FactStrength::kGuarded;
              }
            } else if (IsIntegerLike(inst.type) && zm->Minimum() &&
                       zm->Maximum() && zm->Minimum()->type == inst.type &&
                       zm->Maximum()->type == inst.type &&
                       !zm->Minimum()->IsUnsigned() &&
                       !zm->Maximum()->IsUnsigned()) {
              const int64_t lo = zm->Minimum()->value.int_value;
              const int64_t hi = zm->Maximum()->value.int_value;
              if (lo <= hi) {
                const IntRange zm_range = IntRange::Bounded(lo, hi);
                if (f.bool_canonical == FactStrength::kProven) {
                  // Intersect with proven [0, 1]; never widen to e.g. [1, 5].
                  const IntRange inter =
                      IntRange::Intersect(f.int_range, zm_range);
                  if (inter != f.int_range) {
                    f.int_range = inter;
                    f.range_strength = FactStrength::kGuarded;
                    result.used_zone_map_guard = true;
                  }
                } else {
                  f.int_range = zm_range;
                  f.range_strength = FactStrength::kGuarded;
                  result.used_zone_map_guard = true;
                }
                if (inst.type == ValueType::kInt64 &&
                    zm_range.IsBoolCanonical()) {
                  f.bool_canonical = JoinFactStrength(f.bool_canonical,
                                                      FactStrength::kGuarded);
                }
                if (inst.type == ValueType::kDate && lo >= kDateMinDays &&
                    hi <= kDateMaxDays) {
                  f.date_range_check_free = FactStrength::kGuarded;
                  f.date_clamp_redundant = FactStrength::kGuarded;
                }
              }
            } else if (inst.type == ValueType::kDouble && !zm->HasNan() &&
                       zm->Minimum() && zm->Maximum() &&
                       zm->Minimum()->type == ValueType::kDouble &&
                       zm->Maximum()->type == ValueType::kDouble) {
              const double raw_lo = zm->Minimum()->value.double_value;
              const double raw_hi = zm->Maximum()->value.double_value;
              if (std::isfinite(raw_lo) && std::isfinite(raw_hi) &&
                  raw_lo <= raw_hi) {
                // ZoneMap compares doubles with IEEE `<`/`>`, so widen zero
                // endpoints to [-0.0, +0.0] to preserve signed-zero soundness.
                const double lo = raw_lo == 0.0 ? -0.0 : raw_lo;
                const double hi = raw_hi == 0.0 ? 0.0 : raw_hi;
                f.double_range = DoubleRange::Finite(lo, hi);
                f.range_strength = FactStrength::kGuarded;
                result.used_zone_map_guard = true;
              }
            }
          }
        }
        break;
      }
      case Kind::kCheckBool: {
        const ScalarInstFacts lf = fact_at(inst.lhs, cur_m);
        set_null(f, lf.null_state, lf.null_strength);
        f.bool_canonical = FactStrength::kProven;
        set_bool_range(f);
        f.unchecked = lf.null_state == NullState::kAlwaysNull
                          ? lf.null_strength
                          : lf.bool_canonical;
        set_checked_err(f, lf.error_state, lf.error_strength, f.unchecked);
        break;
      }
      case Kind::kUnary: {
        const ScalarInstFacts lf = fact_at(inst.lhs, cur_m);
        using enum UnaryOperation;
        if (inst.unary == kIsNull || inst.unary == kIsNotNull) {
          set_null(f, NullState::kNotNull, FactStrength::kProven);
          f.bool_canonical = FactStrength::kProven;
          f.int_range = IntRange::Bounded(0, 1);
          f.range_strength = FactStrength::kProven;
          f.unchecked = FactStrength::kProven;
          set_err(f, lf.error_state, lf.error_strength);
        } else if (inst.unary == kIsTrue || inst.unary == kIsNotTrue ||
                   inst.unary == kIsFalse || inst.unary == kIsNotFalse ||
                   inst.unary == kNot) {
          if (inst.unary == kNot) {
            set_null(f, lf.null_state, lf.null_strength);
          } else {
            set_null(f, NullState::kNotNull, FactStrength::kProven);
          }
          f.bool_canonical = FactStrength::kProven;
          set_bool_range(f);
          // A raw kInput/kFrameSlot with predicate_result=true may hold a
          // non-canonical payload (e.g. 2) unless guarded by bool_canonical or
          // a [0, 1] ZoneMap; rely strictly on `lf.bool_canonical`.
          f.unchecked = lf.bool_canonical;
          set_checked_err(f, lf.error_state, lf.error_strength, f.unchecked);
        } else if (inst.unary == kBitwiseNot) {
          set_null(f, lf.null_state, lf.null_strength);
          f.unchecked = FactStrength::kProven;
          set_err(f, lf.error_state, lf.error_strength);
          f.int_range =
              lf.int_range.is_empty
                  ? IntRange::Empty()
                  : IntRange::Bounded(~lf.int_range.hi, ~lf.int_range.lo);
          f.range_strength = lf.range_strength;
          cur_kb_p = KnownBits::Not(kb_proven[inst.lhs]);
          cur_kb_g = KnownBits::Not(kb_best[inst.lhs].value);
        } else if (inst.unary == kMinus) {
          set_null(f, lf.null_state, lf.null_strength);
          if (inst.type == ValueType::kInt64) {
            const auto checked = IntRange::Neg(lf.int_range);
            f.int_range = IntRange::FromChecked(checked);
            f.range_strength = f.int_range.IsFull() ? FactStrength::kProven
                                                    : lf.range_strength;
            if (checked.overflow_free) {
              f.unchecked = lf.range_strength;
            }
            set_checked_err(f, lf.error_state, lf.error_strength, f.unchecked);
          } else if (inst.type == ValueType::kDouble) {
            f.double_range = DoubleRange::Neg(lf.double_range);
            f.range_strength = f.double_range == DoubleRange::Full()
                                   ? FactStrength::kProven
                                   : lf.range_strength;
            f.unchecked = FactStrength::kProven;
            set_err(f, lf.error_state, lf.error_strength);
          } else {
            set_err(f, JoinErrorState(lf.error_state, ErrorState::kMayFatal),
                    FactStrength::kNone);
          }
        }
        break;
      }
      case Kind::kBinary: {
        FactStrength rf_nz_s = FactStrength::kNone;
        const ScalarInstFacts lf = fact_at(inst.lhs, cur_m);
        const ScalarInstFacts rf = fact_at(inst.rhs, cur_m, &rf_nz_s);
        const Inst& li = program.code[inst.lhs];
        const Inst& ri = program.code[inst.rhs];
        const auto [child_err, child_err_s] =
            JoinErrorWithStrength(lf.error_state, lf.error_strength,
                                  rf.error_state, rf.error_strength);
        auto apply_strict_null = [&]() noexcept {
          const auto [ns, s] = StrictNullWithStrength(
              lf.null_state, lf.null_strength, rf.null_state, rf.null_strength);
          set_null(f, ns, s);
        };

        if (LambScalar::IsComparisonPredicate(inst.op)) {
          f.bool_canonical = FactStrength::kProven;
          if (LambScalar::IsDistinct(inst.op)) {
            set_null(f, NullState::kNotNull, FactStrength::kProven);
          } else {
            apply_strict_null();
          }
          set_bool_range(f);
          f.unchecked =
              meta[i].HasFatal() ? FactStrength::kNone : FactStrength::kProven;
          if (meta[i].HasFatal()) {
            set_err(f, ErrorState::kMayFatal, FactStrength::kNone);
          } else {
            set_err(f, child_err, child_err_s);
          }
        } else if (LambScalar::IsLogical(inst.op)) {
          f.bool_canonical = FactStrength::kProven;
          const auto [ns, ns_s] = JoinNullWithStrength(
              lf.null_state, lf.null_strength, rf.null_state, rf.null_strength);
          set_null(f, ns, ns_s);
          set_bool_range(f);
          // Logical AND/OR validate non-bool payloads on raw kInput/kFrameSlot
          // operands when not proved/guarded canonical {0, 1}.
          if (lf.bool_canonical != FactStrength::kNone &&
              rf.bool_canonical != FactStrength::kNone) {
            f.unchecked =
                MeetFactStrength(lf.bool_canonical, rf.bool_canonical);
          }
          set_checked_err(f, child_err, child_err_s, f.unchecked);
          // Count unlowered `x >= lo && x <= hi` pairs for EXPLAIN/planner
          // stats (execution lowers directly to `kInRange`).
          if (inst.op == BinaryOperation::kAnd) {
            const auto lb = ExtractRangeBound(program, meta, inst.lhs,
                                              /*require_literal_leaf=*/false,
                                              /*inclusive_only=*/true);
            const auto rb = ExtractRangeBound(program, meta, inst.rhs,
                                              /*require_literal_leaf=*/false,
                                              /*inclusive_only=*/true);
            if (lb && rb &&
                SameRangeValue(program, options.input_columns, lb->value_id,
                               rb->value_id) &&
                lb->is_lower != rb->is_lower) {
              ++result.stats.in_range_detected;
            }
          }
        } else if (inst.op == BinaryOperation::kXor) {
          f.bool_canonical = FactStrength::kProven;
          apply_strict_null();
          set_bool_range(f);
          if (lf.bool_canonical != FactStrength::kNone &&
              rf.bool_canonical != FactStrength::kNone) {
            f.unchecked =
                MeetFactStrength(lf.bool_canonical, rf.bool_canonical);
          }
          set_checked_err(f, child_err, child_err_s, f.unchecked);
        } else if (inst.type == ValueType::kDate &&
                   (inst.op == BinaryOperation::kAdd ||
                    inst.op == BinaryOperation::kSubtract)) {
          apply_strict_null();
          const auto checked = inst.op == BinaryOperation::kAdd
                                   ? IntRange::Add(lf.int_range, rf.int_range)
                                   : IntRange::Sub(lf.int_range, rf.int_range);
          f.int_range = IntRange::FromChecked(checked);
          const FactStrength s = BinaryEmptyAwareStrength(
              lf.int_range.is_empty, lf.range_strength, rf.int_range.is_empty,
              rf.range_strength);
          f.range_strength = f.int_range.IsFull() ? FactStrength::kProven : s;
          // Preserve `outside` DATE error detection unless both i64 overflow
          // AND [kDateMinDays, kDateMaxDays] bounds are proven/guarded.
          if (checked.overflow_free &&
              f.int_range.Within(kDateMinDays, kDateMaxDays)) {
            f.unchecked = s;
            f.date_range_check_free = s;
            f.date_clamp_redundant = s;
          }
          set_checked_err(f, child_err, child_err_s, f.unchecked);
        } else if (inst.type == ValueType::kInt64 && IsIntegerLike(li.type) &&
                   IsIntegerLike(ri.type) &&
                   (inst.op == BinaryOperation::kAdd ||
                    inst.op == BinaryOperation::kSubtract ||
                    inst.op == BinaryOperation::kMultiply ||
                    inst.op == BinaryOperation::kModulo ||
                    inst.op == BinaryOperation::kShiftLeft ||
                    inst.op == BinaryOperation::kShiftRight)) {
          apply_strict_null();
          if (inst.op == BinaryOperation::kShiftLeft ||
              inst.op == BinaryOperation::kShiftRight) {
            const bool is_shl = inst.op == BinaryOperation::kShiftLeft;
            const auto rv = Int64ImmValue(program, inst.rhs);
            if (rv && *rv >= 0) {
              const auto sh = static_cast<uint64_t>(*rv);
              cur_kb_p = is_shl ? KnownBits::Shl(kb_proven[inst.lhs], sh)
                                : KnownBits::Lshr(kb_proven[inst.lhs], sh);
              cur_kb_g = is_shl ? KnownBits::Shl(kb_best[inst.lhs].value, sh)
                                : KnownBits::Lshr(kb_best[inst.lhs].value, sh);
            } else if (rf.range_strength != FactStrength::kNone &&
                       !rf.int_range.is_empty &&
                       rf.int_range.lo == rf.int_range.hi &&
                       rf.int_range.lo >= 0) {
              const auto sh = static_cast<uint64_t>(rf.int_range.lo);
              cur_kb_g = is_shl ? KnownBits::Shl(kb_best[inst.lhs].value, sh)
                                : KnownBits::Lshr(kb_best[inst.lhs].value, sh);
              if (rf.range_strength == FactStrength::kProven) {
                cur_kb_p = is_shl ? KnownBits::Shl(kb_proven[inst.lhs], sh)
                                  : KnownBits::Lshr(kb_proven[inst.lhs], sh);
              }
            }
            if (rv && *rv >= 0 && *rv < 64) {
              f.unchecked = FactStrength::kProven;
              set_err(f, child_err, child_err_s);
            } else if (rf.range_strength != FactStrength::kNone &&
                       rf.int_range.Within(0, 63)) {
              f.unchecked = rf.range_strength;
              set_checked_err(f, child_err, child_err_s, f.unchecked);
            } else {
              set_err(f, JoinErrorState(child_err, ErrorState::kMaySqlError),
                      FactStrength::kNone);
            }
            break;
          }
          CheckedIntRange checked;
          if (inst.op == BinaryOperation::kAdd) {
            checked = IntRange::Add(lf.int_range, rf.int_range);
          } else if (inst.op == BinaryOperation::kSubtract) {
            checked = IntRange::Sub(lf.int_range, rf.int_range);
          } else if (inst.op == BinaryOperation::kMultiply) {
            checked = IntRange::Mul(lf.int_range, rf.int_range);
          } else {
            checked = IntRange::Mod(lf.int_range, rf.int_range);
          }
          if (li.type == ValueType::kInt64 && ri.type == ValueType::kInt64) {
            if (inst.op == BinaryOperation::kAdd) {
              cur_kb_p = KnownBitsAdd(kb_proven[inst.lhs], kb_proven[inst.rhs]);
              cur_kb_g = KnownBitsAdd(kb_best[inst.lhs].value,
                                      kb_best[inst.rhs].value);
            } else if (inst.op == BinaryOperation::kSubtract) {
              cur_kb_p = KnownBitsSub(kb_proven[inst.lhs], kb_proven[inst.rhs]);
              cur_kb_g = KnownBitsSub(kb_best[inst.lhs].value,
                                      kb_best[inst.rhs].value);
            } else if (inst.op == BinaryOperation::kMultiply) {
              cur_kb_p = KnownBitsMul(kb_proven[inst.lhs], kb_proven[inst.rhs]);
              cur_kb_g = KnownBitsMul(kb_best[inst.lhs].value,
                                      kb_best[inst.rhs].value);
            }
          }
          f.int_range = IntRange::FromChecked(checked);
          const FactStrength s = BinaryEmptyAwareStrength(
              lf.int_range.is_empty, lf.range_strength, rf.int_range.is_empty,
              rf.range_strength);
          f.range_strength = f.int_range.IsFull() ? FactStrength::kProven : s;
          if (checked.overflow_free) {
            f.unchecked = s;
          } else if (inst.op == BinaryOperation::kModulo) {
            f.unchecked = div_nonzero_strength(lf, rf, rf_nz_s);
          }
          set_checked_err(f, child_err, child_err_s, f.unchecked);
          if (li.type == ValueType::kInt64 && ri.type == ValueType::kInt64) {
            auto singleton_int =
                [&](uint32_t id,
                    const ScalarInstFacts& sf) -> std::optional<int64_t> {
              if (auto iv = Int64ImmValue(program, id)) return iv;
              if (sf.range_strength != FactStrength::kNone &&
                  !sf.int_range.is_empty &&
                  sf.int_range.lo == sf.int_range.hi) {
                return sf.int_range.lo;
              }
              return std::nullopt;
            };
            if (inst.op == BinaryOperation::kMultiply) {
              if (auto rv = singleton_int(inst.rhs, rf))
                f.pow2_shift = PositivePow2Shift(*rv);
              if (f.pow2_shift == ScalarInstFacts::kNoPow2Shift) {
                if (auto lv = singleton_int(inst.lhs, lf)) {
                  f.pow2_shift = PositivePow2Shift(*lv);
                  f.pow2_from_lhs =
                      f.pow2_shift != ScalarInstFacts::kNoPow2Shift;
                }
              }
            } else if (inst.op == BinaryOperation::kModulo) {
              if (auto rv = singleton_int(inst.rhs, rf)) {
                f.pow2_shift = PositivePow2Shift(*rv);
              }
            }
          }
        } else if (inst.type == ValueType::kDouble &&
                   (li.type == ValueType::kDouble ||
                    li.type == ValueType::kInt64) &&
                   (ri.type == ValueType::kDouble ||
                    ri.type == ValueType::kInt64) &&
                   (inst.op == BinaryOperation::kAdd ||
                    inst.op == BinaryOperation::kSubtract ||
                    inst.op == BinaryOperation::kMultiply ||
                    inst.op == BinaryOperation::kDivide)) {
          apply_strict_null();
          const DoubleRange lr = li.type == ValueType::kDouble
                                     ? lf.double_range
                                     : DoubleRange::FromIntRange(lf.int_range);
          const DoubleRange rr = ri.type == ValueType::kDouble
                                     ? rf.double_range
                                     : DoubleRange::FromIntRange(rf.int_range);
          CheckedDoubleRange checked;
          if (inst.op == BinaryOperation::kAdd) {
            checked = DoubleRange::Add(lr, rr);
          } else if (inst.op == BinaryOperation::kSubtract) {
            checked = DoubleRange::Sub(lr, rr);
          } else if (inst.op == BinaryOperation::kMultiply) {
            checked = DoubleRange::Mul(lr, rr);
          } else {
            checked = DoubleRange::Div(lr, rr);
          }
          f.double_range = DoubleRange::FromChecked(checked);
          const FactStrength s = BinaryEmptyAwareStrength(
              lr.is_empty, lf.range_strength, rr.is_empty, rf.range_strength);
          f.range_strength =
              f.double_range == DoubleRange::Full() ? FactStrength::kProven : s;
          if (checked.overflow_free) {
            f.unchecked = s;
          }
          set_checked_err(f, child_err, child_err_s, f.unchecked);
        } else {
          apply_strict_null();
          set_err(f,
                  meta[i].HasFatal()
                      ? ErrorState::kMayFatal
                      : JoinErrorState(child_err, ErrorState::kMaySqlError),
                  FactStrength::kNone);
        }
        break;
      }
      case Kind::kCallBuiltin: {
        ErrorState child_err = ErrorState::kNever;
        FactStrength child_err_s = FactStrength::kProven;
        for (uint8_t a = 0; a < inst.arity; ++a) {
          const auto& af = result.facts[program.CallArg(i, a)];
          std::tie(child_err, child_err_s) = JoinErrorWithStrength(
              child_err, child_err_s, af.error_state, af.error_strength);
        }
        if (LambScalar::Predicate(inst)) {
          f.bool_canonical = FactStrength::kProven;
          f.int_range = IntRange::Bounded(0, 1);
          f.range_strength = FactStrength::kProven;
        }
        // G6: propagate strict nullability from the canonical OpTraits table.
        // `null_strict && !non_null_on_non_null` (e.g. SAFE_*) may only
        // propagate kAlwaysNull, never kNotNull.
        const OpTraits traits = GetScalarFunctionTraits(inst.builtin);
        if (traits.null_strict && inst.arity >= 1) {
          const ScalarInstFacts f0 = fact_at(program.CallArg(i, 0), cur_m);
          NullState ns = f0.null_state;
          FactStrength ns_s = f0.null_strength;
          for (uint8_t a = 1; a < inst.arity; ++a) {
            const ScalarInstFacts af = fact_at(program.CallArg(i, a), cur_m);
            std::tie(ns, ns_s) = StrictNullWithStrength(ns, ns_s, af.null_state,
                                                        af.null_strength);
          }
          if (traits.non_null_on_non_null || ns == NullState::kAlwaysNull) {
            set_null(f, ns, ns_s);
          }
        }
        using enum ScalarFunctionId;
        const bool is_safe_arith =
            inst.builtin == kSafeAdd || inst.builtin == kSafeSubtract ||
            inst.builtin == kSafeMultiply || inst.builtin == kSafeDivide ||
            inst.builtin == kSafeNegate;
        if (is_safe_arith && !meta[i].HasFatal()) {
          f.error_suppressed = true;
          f.unchecked = FactStrength::kProven;
          set_err(f, child_err, child_err_s);
          ++result.stats.errors_suppressed;
          break;
        }
        if (inst.builtin == kBitCount && inst.arity == 1 &&
            inst.type == ValueType::kInt64 &&
            program.code[inst.lhs].type == ValueType::kInt64) {
          const ScalarInstFacts lf = fact_at(inst.lhs, cur_m);
          set_null(f, lf.null_state, lf.null_strength);
          if (lf.null_state == NullState::kAlwaysNull) {
            f.int_range = IntRange::Empty();
            f.range_strength = lf.null_strength;
          } else {
            f.int_range = IntRange::Bounded(0, 64);
            f.range_strength = FactStrength::kProven;
          }
          f.unchecked = FactStrength::kProven;
          set_err(f, child_err, child_err_s);
          break;
        }
        if (inst.builtin == kAbs && inst.arity == 1) {
          const ScalarInstFacts lf = fact_at(inst.lhs, cur_m);
          set_null(f, lf.null_state, lf.null_strength);
          if (inst.type == ValueType::kInt64) {
            const auto checked = IntRange::Abs(lf.int_range);
            f.int_range = IntRange::FromChecked(checked);
            f.range_strength = f.int_range.IsFull() ? FactStrength::kProven
                                                    : lf.range_strength;
            if (checked.overflow_free) {
              f.unchecked = lf.range_strength;
            }
            set_checked_err(f, child_err, child_err_s, f.unchecked);
            break;
          }
          if (inst.type == ValueType::kDouble) {
            f.double_range = DoubleRange::Abs(lf.double_range);
            f.range_strength = f.double_range == DoubleRange::Full()
                                   ? FactStrength::kProven
                                   : lf.range_strength;
            f.unchecked = FactStrength::kProven;
            set_err(f, lf.error_state, lf.error_strength);
            break;
          }
        }
        if (inst.builtin == kSqrt && inst.arity == 1 &&
            inst.type == ValueType::kDouble &&
            (program.code[inst.lhs].type == ValueType::kDouble ||
             program.code[inst.lhs].type == ValueType::kInt64)) {
          const ScalarInstFacts lf = fact_at(inst.lhs, cur_m);
          const DoubleRange arg_r =
              program.code[inst.lhs].type == ValueType::kDouble
                  ? lf.double_range
                  : DoubleRange::FromIntRange(lf.int_range);
          if (arg_r.is_empty) {
            f.double_range = DoubleRange::Empty();
            f.range_strength = lf.range_strength;
            f.unchecked = lf.range_strength;
            set_checked_err(f, child_err, child_err_s, f.unchecked);
            break;
          }
          if (!arg_r.may_be_nan && !std::isnan(arg_r.lo) &&
              !std::isnan(arg_r.hi) && arg_r.lo >= 0.0) {
            f.double_range = {std::sqrt(arg_r.lo), std::sqrt(arg_r.hi), false,
                              false};
            f.range_strength = lf.range_strength;
            f.unchecked = lf.range_strength;
            set_checked_err(f, child_err, child_err_s, f.unchecked);
            break;
          }
        }
        if ((inst.builtin == kFloor || inst.builtin == kCeil ||
             inst.builtin == kCeiling || inst.builtin == kTrunc ||
             inst.builtin == kTruncate || inst.builtin == kRound) &&
            inst.arity == 1 && inst.type == ValueType::kDouble &&
            program.code[inst.lhs].type == ValueType::kDouble) {
          const ScalarInstFacts lf = fact_at(inst.lhs, cur_m);
          const DoubleRange& arg_r = lf.double_range;
          if (arg_r.is_empty) {
            f.double_range = DoubleRange::Empty();
            f.range_strength = lf.range_strength;
          } else if (!std::isnan(arg_r.lo) && !std::isnan(arg_r.hi)) {
            auto apply_round = [&](double v) noexcept {
              if (inst.builtin == kFloor) return std::floor(v);
              if (inst.builtin == kCeil || inst.builtin == kCeiling)
                return std::ceil(v);
              if (inst.builtin == kRound) return std::round(v);
              return std::trunc(v);
            };
            f.double_range = {apply_round(arg_r.lo), apply_round(arg_r.hi),
                              arg_r.may_be_nan, false};
            f.range_strength = f.double_range == DoubleRange::Full()
                                   ? FactStrength::kProven
                                   : lf.range_strength;
          }
        }
        if (inst.builtin == kIeeeDivide && inst.arity == 2 &&
            inst.type == ValueType::kDouble &&
            (program.code[inst.lhs].type == ValueType::kDouble ||
             program.code[inst.lhs].type == ValueType::kInt64) &&
            (program.code[inst.rhs].type == ValueType::kDouble ||
             program.code[inst.rhs].type == ValueType::kInt64)) {
          const ScalarInstFacts lf = fact_at(inst.lhs, cur_m);
          const ScalarInstFacts rf = fact_at(inst.rhs, cur_m);
          const DoubleRange lr =
              program.code[inst.lhs].type == ValueType::kDouble
                  ? lf.double_range
                  : DoubleRange::FromIntRange(lf.int_range);
          const DoubleRange rr =
              program.code[inst.rhs].type == ValueType::kDouble
                  ? rf.double_range
                  : DoubleRange::FromIntRange(rf.int_range);
          f.double_range = DoubleRange::FromChecked(DoubleRange::Div(lr, rr));
          const FactStrength s = BinaryEmptyAwareStrength(
              lr.is_empty, lf.range_strength, rr.is_empty, rf.range_strength);
          f.range_strength =
              f.double_range == DoubleRange::Full() ? FactStrength::kProven : s;
        }
        if ((inst.builtin == kDiv || inst.builtin == kMod) && inst.arity == 2 &&
            inst.type == ValueType::kInt64) {
          FactStrength rf_nz_s = FactStrength::kNone;
          const ScalarInstFacts lf = fact_at(inst.lhs, cur_m);
          const ScalarInstFacts rf = fact_at(inst.rhs, cur_m, &rf_nz_s);
          const auto [ns, ns_s] = StrictNullWithStrength(
              lf.null_state, lf.null_strength, rf.null_state, rf.null_strength);
          set_null(f, ns, ns_s);
          const auto checked = inst.builtin == kDiv
                                   ? IntRange::Div(lf.int_range, rf.int_range)
                                   : IntRange::Mod(lf.int_range, rf.int_range);
          f.int_range = IntRange::FromChecked(checked);
          const FactStrength s = BinaryEmptyAwareStrength(
              lf.int_range.is_empty, lf.range_strength, rf.int_range.is_empty,
              rf.range_strength);
          f.range_strength = f.int_range.IsFull() ? FactStrength::kProven : s;
          if (checked.overflow_free) {
            f.unchecked = s;
          } else {
            f.unchecked = div_nonzero_strength(lf, rf, rf_nz_s);
          }
          set_checked_err(f, child_err, child_err_s, f.unchecked);
          if (auto rv = Int64ImmValue(program, inst.rhs)) {
            f.pow2_shift = PositivePow2Shift(*rv);
          } else if (rf.range_strength != FactStrength::kNone &&
                     !rf.int_range.is_empty &&
                     rf.int_range.lo == rf.int_range.hi) {
            f.pow2_shift = PositivePow2Shift(rf.int_range.lo);
          }
          break;
        }
        if ((inst.builtin == kInternalShiftLeft ||
             inst.builtin == kInternalShiftRight) &&
            inst.arity == 2 && inst.type == ValueType::kInt64) {
          const ScalarInstFacts rf = fact_at(inst.rhs, cur_m);
          const bool is_shl = inst.builtin == kInternalShiftLeft;
          const auto rv = Int64ImmValue(program, inst.rhs);
          if (rv && *rv >= 0) {
            const auto sh = static_cast<uint64_t>(*rv);
            cur_kb_p = is_shl ? KnownBits::Shl(kb_proven[inst.lhs], sh)
                              : KnownBits::Lshr(kb_proven[inst.lhs], sh);
            cur_kb_g = is_shl ? KnownBits::Shl(kb_best[inst.lhs].value, sh)
                              : KnownBits::Lshr(kb_best[inst.lhs].value, sh);
          } else if (rf.range_strength != FactStrength::kNone &&
                     !rf.int_range.is_empty &&
                     rf.int_range.lo == rf.int_range.hi &&
                     rf.int_range.lo >= 0) {
            const auto sh = static_cast<uint64_t>(rf.int_range.lo);
            cur_kb_g = is_shl ? KnownBits::Shl(kb_best[inst.lhs].value, sh)
                              : KnownBits::Lshr(kb_best[inst.lhs].value, sh);
            if (rf.range_strength == FactStrength::kProven) {
              cur_kb_p = is_shl ? KnownBits::Shl(kb_proven[inst.lhs], sh)
                                : KnownBits::Lshr(kb_proven[inst.lhs], sh);
            }
          }
          if (rv && *rv >= 0 && *rv < 64) {
            f.unchecked = FactStrength::kProven;
            set_err(f, child_err, child_err_s);
          } else if (rf.range_strength != FactStrength::kNone &&
                     rf.int_range.Within(0, 63)) {
            f.unchecked = rf.range_strength;
            set_checked_err(f, child_err, child_err_s, f.unchecked);
          } else {
            set_err(f, JoinErrorState(child_err, ErrorState::kMaySqlError),
                    FactStrength::kNone);
          }
          break;
        }
        if (inst.arity == 2 && inst.type == ValueType::kInt64 &&
            program.code[inst.lhs].type == ValueType::kInt64 &&
            program.code[inst.rhs].type == ValueType::kInt64) {
          if (inst.builtin == kInternalBitAnd) {
            cur_kb_p = KnownBits::And(kb_proven[inst.lhs], kb_proven[inst.rhs]);
            cur_kb_g = KnownBits::And(kb_best[inst.lhs].value,
                                      kb_best[inst.rhs].value);
          } else if (inst.builtin == kInternalBitOr) {
            cur_kb_p = KnownBits::Or(kb_proven[inst.lhs], kb_proven[inst.rhs]);
            cur_kb_g =
                KnownBits::Or(kb_best[inst.lhs].value, kb_best[inst.rhs].value);
          } else if (inst.builtin == kInternalBitXor) {
            cur_kb_p = KnownBits::Xor(kb_proven[inst.lhs], kb_proven[inst.rhs]);
            cur_kb_g = KnownBits::Xor(kb_best[inst.lhs].value,
                                      kb_best[inst.rhs].value);
          }
        }
        if (meta[i].HasFatal()) {
          set_err(f, ErrorState::kMayFatal, FactStrength::kNone);
        } else if (!meta[i].MayError()) {
          f.unchecked = FactStrength::kProven;
          set_err(f, child_err, child_err_s);
        } else {
          set_err(f, JoinErrorState(child_err, ErrorState::kMaySqlError),
                  FactStrength::kNone);
        }
        break;
      }
      case Kind::kIsError: {
        const auto& lf = result.facts[inst.lhs];
        set_null(f, NullState::kNotNull, FactStrength::kProven);
        f.bool_canonical = FactStrength::kProven;
        f.int_range = IntRange::Bounded(0, 1);
        f.range_strength = FactStrength::kProven;
        f.unchecked = FactStrength::kProven;
        if (lf.error_state == ErrorState::kMaySqlError) {
          f.error_suppressed = true;
          ++result.stats.errors_suppressed;
        }
        // Fatal errors are never caught by ISERROR; catchable SQL errors are
        // suppressed statically (kProven).
        set_err(f,
                lf.error_state == ErrorState::kMayFatal ? ErrorState::kMayFatal
                                                        : ErrorState::kNever,
                FactStrength::kProven);
        break;
      }
      case Kind::kNullIfError: {
        const auto& lf = result.facts[inst.lhs];
        f.unchecked = FactStrength::kProven;
        f.int_range = lf.int_range;
        f.double_range = lf.double_range;
        f.bool_canonical = lf.bool_canonical;
        f.date_range_check_free = lf.date_range_check_free;
        f.date_clamp_redundant = lf.date_clamp_redundant;
        f.range_strength = lf.range_strength;
        if (lf.error_state == ErrorState::kNever) {
          set_null(f, lf.null_state,
                   MeetFactStrength(lf.null_strength, lf.error_strength));
        } else {
          set_null(f, NullState::kMayNull, FactStrength::kNone);
        }
        if (lf.error_state == ErrorState::kMaySqlError) {
          f.error_suppressed = true;
          ++result.stats.errors_suppressed;
        }
        set_err(f,
                lf.error_state == ErrorState::kMayFatal ? ErrorState::kMayFatal
                                                        : ErrorState::kNever,
                FactStrength::kProven);
        break;
      }
      case Kind::kIfError: {
        const auto& lf = result.facts[inst.lhs];
        const auto& rf = result.facts[inst.rhs];
        f.unchecked = FactStrength::kProven;
        if (lf.error_state == ErrorState::kNever) {
          // Dropping the recovery arm depends on `lf.error_strength`; meet it
          // into every narrowed fact so a guarded proof cannot be laundered to
          // kProven.
          const FactStrength guard_s = lf.error_strength;
          set_null(f, lf.null_state,
                   MeetFactStrength(lf.null_strength, guard_s));
          f.int_range = lf.int_range;
          f.double_range = lf.double_range;
          f.bool_canonical = MeetFactStrength(lf.bool_canonical, guard_s);
          f.date_clamp_redundant =
              MeetFactStrength(lf.date_clamp_redundant, guard_s);
          f.range_strength = MeetFactStrength(lf.range_strength, guard_s);
          cur_kb_g = guard_s != FactStrength::kNone
                         ? kb_best[inst.lhs].value
                         : KnownBits::Union(kb_best[inst.lhs].value,
                                            kb_best[inst.rhs].value);
          cur_kb_p =
              guard_s == FactStrength::kProven
                  ? kb_proven[inst.lhs]
                  : KnownBits::Union(kb_proven[inst.lhs], kb_proven[inst.rhs]);
          // Keep `error_state != kMayFatal` strictly kProven so downstream
          // kIsError/kNullIfError/kIfError cannot launder a guarded-away fatal
          // recovery arm into (kNever, kProven).
          if (guard_s != FactStrength::kProven &&
              rf.error_state == ErrorState::kMayFatal) {
            set_err(f, ErrorState::kMayFatal, FactStrength::kNone);
          } else {
            set_err(f, ErrorState::kNever, guard_s);
          }
        } else {
          const auto [ns, ns_s] = JoinNullWithStrength(
              lf.null_state, lf.null_strength, rf.null_state, rf.null_strength);
          set_null(f, ns, ns_s);
          f.int_range = IntRange::Union(lf.int_range, rf.int_range);
          f.double_range = DoubleRange::Union(lf.double_range, rf.double_range);
          f.bool_canonical =
              MeetFactStrength(lf.bool_canonical, rf.bool_canonical);
          f.date_clamp_redundant = MeetFactStrength(lf.date_clamp_redundant,
                                                    rf.date_clamp_redundant);
          f.range_strength =
              MeetFactStrength(lf.range_strength, rf.range_strength);
          cur_kb_p = KnownBits::Union(kb_proven[inst.lhs], kb_proven[inst.rhs]);
          cur_kb_g = KnownBits::Union(kb_best[inst.lhs].value,
                                      kb_best[inst.rhs].value);
          if (lf.error_state == ErrorState::kMaySqlError) {
            f.error_suppressed = true;
            ++result.stats.errors_suppressed;
            set_err(f, rf.error_state, rf.error_strength);
          } else {
            set_err(f, ErrorState::kMayFatal, FactStrength::kNone);
          }
        }
        break;
      }
      case Kind::kSafeCast: {
        const auto& lf = result.facts[inst.lhs];
        if (!meta[i].HasFatal()) {
          f.error_suppressed = true;
          f.unchecked = FactStrength::kProven;
          set_err(f, lf.error_state, lf.error_strength);
          ++result.stats.errors_suppressed;
        } else {
          set_err(f, ErrorState::kMayFatal, FactStrength::kNone);
        }
        if (inst.predicate_result) {
          f.bool_canonical = FactStrength::kProven;
          f.int_range = IntRange::Bounded(0, 1);
          f.range_strength = FactStrength::kProven;
        }
        break;
      }
      case Kind::kCast:
      case Kind::kPromoteNumeric: {
        const ScalarInstFacts lf = fact_at(inst.lhs, cur_m);
        const Inst& li = program.code[inst.lhs];
        set_null(f, lf.null_state, lf.null_strength);
        if (meta[i].HasFatal()) {
          set_err(f, ErrorState::kMayFatal, FactStrength::kNone);
        } else if (li.type == ValueType::kDate &&
                   inst.type == ValueType::kInt64) {
          f.int_range = lf.int_range;
          f.range_strength = lf.range_strength;
          f.unchecked = FactStrength::kProven;
          set_err(f, lf.error_state, lf.error_strength);
        } else if (li.type == ValueType::kInt64 &&
                   inst.type == ValueType::kDouble) {
          f.double_range = DoubleRange::FromIntRange(lf.int_range);
          f.range_strength = lf.range_strength;
          f.unchecked = FactStrength::kProven;
          set_err(f, lf.error_state, lf.error_strength);
        } else if (li.type == ValueType::kInt64 &&
                   inst.type == ValueType::kDate && !inst.predicate_result) {
          f.int_range = lf.int_range;
          f.range_strength = lf.range_strength;
          if (lf.int_range.Within(kCastDateMinDays, kDateMaxDays)) {
            f.unchecked = lf.range_strength;
            f.date_range_check_free = lf.range_strength;
            f.date_clamp_redundant = lf.range_strength;
          }
          set_checked_err(f, lf.error_state, lf.error_strength, f.unchecked);
        } else if (inst.predicate_result && !meta[i].MayError()) {
          f.bool_canonical = FactStrength::kProven;
          set_bool_range(f);
          f.unchecked = FactStrength::kProven;
          set_err(f, lf.error_state, lf.error_strength);
        } else if (LambScalar::Predicate(li) &&
                   inst.type == ValueType::kInt64) {
          if (lf.bool_canonical != FactStrength::kNone) {
            f.bool_canonical = lf.bool_canonical;
            f.int_range = IntRange::Bounded(0, 1);
            f.range_strength = lf.bool_canonical;
          }
          f.unchecked = FactStrength::kProven;
          set_err(f, lf.error_state, lf.error_strength);
        } else {
          set_err(f, JoinErrorState(lf.error_state, ErrorState::kMaySqlError),
                  FactStrength::kNone);
        }
        break;
      }
      case Kind::kSelect: {
        const auto& cf = result.facts[inst.lhs];
        const uint32_t ti = program.SelectThen(i);
        const uint32_t ei = program.SelectElse(i);
        const auto& tf = result.facts[ti];
        const auto& ef = result.facts[ei];
        const auto [ns, ns_s] = JoinNullWithStrength(
            tf.null_state, tf.null_strength, ef.null_state, ef.null_strength);
        set_null(f, ns, ns_s);
        f.int_range = IntRange::Union(tf.int_range, ef.int_range);
        f.double_range = DoubleRange::Union(tf.double_range, ef.double_range);
        f.bool_canonical =
            MeetFactStrength(tf.bool_canonical, ef.bool_canonical);
        f.date_clamp_redundant =
            MeetFactStrength(tf.date_clamp_redundant, ef.date_clamp_redundant);
        f.range_strength =
            MeetFactStrength(tf.range_strength, ef.range_strength);
        cur_kb_p = KnownBits::Union(kb_proven[ti], kb_proven[ei]);
        cur_kb_g = KnownBits::Union(kb_best[ti].value, kb_best[ei].value);
        f.unchecked = FactStrength::kProven;
        const auto [arm_e, arm_es] =
            JoinErrorWithStrength(tf.error_state, tf.error_strength,
                                  ef.error_state, ef.error_strength);
        const auto [all_e, all_es] = JoinErrorWithStrength(
            cf.error_state, cf.error_strength, arm_e, arm_es);
        set_err(f, all_e, all_es);
        break;
      }
      case Kind::kCoalesce: {
        const auto& lf = result.facts[inst.lhs];
        const auto& rf = result.facts[inst.rhs];
        f.unchecked = FactStrength::kProven;
        if (lf.null_state == NullState::kNotNull) {
          // Dropping the fallback arm depends on `lf.null_strength`; meet it
          // into every narrowed fact to prevent kGuarded -> kProven laundering.
          const FactStrength guard_s = lf.null_strength;
          set_null(f, NullState::kNotNull, guard_s);
          f.int_range = lf.int_range;
          f.double_range = lf.double_range;
          f.bool_canonical = MeetFactStrength(lf.bool_canonical, guard_s);
          f.date_clamp_redundant =
              MeetFactStrength(lf.date_clamp_redundant, guard_s);
          f.range_strength = MeetFactStrength(lf.range_strength, guard_s);
          cur_kb_g = guard_s != FactStrength::kNone
                         ? kb_best[inst.lhs].value
                         : KnownBits::Union(kb_best[inst.lhs].value,
                                            kb_best[inst.rhs].value);
          cur_kb_p =
              guard_s == FactStrength::kProven
                  ? kb_proven[inst.lhs]
                  : KnownBits::Union(kb_proven[inst.lhs], kb_proven[inst.rhs]);
          // Keep `error_state != kMayFatal` strictly kProven so downstream
          // kIsError/kNullIfError/kIfError cannot launder a guarded-away fatal
          // fallback arm into (kNever, kProven).
          if (guard_s != FactStrength::kProven &&
              rf.error_state == ErrorState::kMayFatal) {
            set_err(f, ErrorState::kMayFatal, FactStrength::kNone);
          } else {
            set_err(f, lf.error_state,
                    MeetFactStrength(lf.error_strength, guard_s));
          }
        } else {
          if (rf.null_state == NullState::kNotNull) {
            set_null(f, NullState::kNotNull, rf.null_strength);
          } else {
            const auto [ns, ns_s] =
                JoinNullWithStrength(lf.null_state, lf.null_strength,
                                     rf.null_state, rf.null_strength);
            set_null(f, ns, ns_s);
          }
          f.int_range = IntRange::Union(lf.int_range, rf.int_range);
          f.double_range = DoubleRange::Union(lf.double_range, rf.double_range);
          f.bool_canonical =
              MeetFactStrength(lf.bool_canonical, rf.bool_canonical);
          f.date_clamp_redundant = MeetFactStrength(lf.date_clamp_redundant,
                                                    rf.date_clamp_redundant);
          f.range_strength =
              MeetFactStrength(lf.range_strength, rf.range_strength);
          cur_kb_p = KnownBits::Union(kb_proven[inst.lhs], kb_proven[inst.rhs]);
          cur_kb_g = KnownBits::Union(kb_best[inst.lhs].value,
                                      kb_best[inst.rhs].value);
          const auto [ce, ces] =
              JoinErrorWithStrength(lf.error_state, lf.error_strength,
                                    rf.error_state, rf.error_strength);
          set_err(f, ce, ces);
        }
        break;
      }
      case Kind::kNullIf: {
        const ScalarInstFacts lf = fact_at(inst.lhs, cur_m);
        const ScalarInstFacts rf = fact_at(inst.rhs, cur_m);
        if (lf.null_state == NullState::kAlwaysNull) {
          set_null(f, NullState::kAlwaysNull, lf.null_strength);
        } else {
          set_null(f, NullState::kMayNull, FactStrength::kNone);
        }
        f.int_range = lf.int_range;
        f.double_range = lf.double_range;
        f.bool_canonical = lf.bool_canonical;
        f.date_clamp_redundant = lf.date_clamp_redundant;
        f.range_strength = lf.range_strength;
        cur_kb_p = kb_proven[inst.lhs];
        cur_kb_g = kb_best[inst.lhs].value;
        f.unchecked =
            meta[i].HasFatal() ? FactStrength::kNone : FactStrength::kProven;
        if (meta[i].HasFatal()) {
          set_err(f, ErrorState::kMayFatal, FactStrength::kNone);
        } else {
          const auto [ce, ces] =
              JoinErrorWithStrength(lf.error_state, lf.error_strength,
                                    rf.error_state, rf.error_strength);
          set_err(f, ce, ces);
        }
        break;
      }
      case Kind::kEmptyIn: {
        const auto& lf = result.facts[inst.lhs];
        set_null(f, NullState::kNotNull, FactStrength::kProven);
        f.bool_canonical = FactStrength::kProven;
        f.int_range = IntRange::Singleton(0);
        f.range_strength = FactStrength::kProven;
        f.unchecked = FactStrength::kProven;
        set_err(f, lf.error_state, lf.error_strength);
        break;
      }
      case Kind::kInSet: {
        f.bool_canonical = FactStrength::kProven;
        f.int_range = IntRange::Bounded(0, 1);
        f.range_strength = FactStrength::kProven;
        f.unchecked = FactStrength::kNone;
        set_err(f, ErrorState::kMayFatal, FactStrength::kNone);
        break;
      }
      case Kind::kInRange: {
        const ScalarInstFacts lf = fact_at(inst.lhs, cur_m);
        set_null(f, lf.null_state, lf.null_strength);
        f.bool_canonical = FactStrength::kProven;
        set_bool_range(f);
        f.unchecked = FactStrength::kProven;
        set_err(f, lf.error_state, lf.error_strength);
        ++result.stats.in_range_detected;
        break;
      }
      case Kind::kCaseLut: {
        const auto& lf = result.facts[inst.lhs];
        const auto lut = program.DecodeCaseLut(inst);
        const uint32_t full_mask = (uint32_t{1} << lut.span) - 1U;
        if (!lut.else_is_null && lut.null_mask == 0) {
          set_null(f, NullState::kNotNull, FactStrength::kProven);
        } else if (lut.else_is_null && lut.null_mask == full_mask) {
          set_null(f, NullState::kAlwaysNull, FactStrength::kProven);
        } else {
          set_null(f, NullState::kMayNull, FactStrength::kNone);
        }
        IntRange r = lut.else_is_null ? IntRange::Empty()
                                      : IntRange::Singleton(lut.else_val);
        for (uint8_t s = 0; s < lut.span; ++s) {
          if ((lut.null_mask & (uint16_t{1} << s)) != 0) continue;
          r = IntRange::Union(r, IntRange::Singleton(lut.values[s]));
        }
        f.int_range = r;
        f.range_strength = FactStrength::kProven;
        f.unchecked = FactStrength::kProven;
        set_err(f, lf.error_state, lf.error_strength);
        ++result.stats.case_luts_detected;
        break;
      }
    }

    if (LambScalar::IsValueKind(inst.kind) && inst.type == ValueType::kInt64 &&
        !f.int_range.is_empty) {
      constexpr KnownBits kBoolBits{~uint64_t{1}, 0};
      if (f.range_strength == FactStrength::kProven) {
        cur_kb_p = KnownBits::Intersect(cur_kb_p,
                                        KnownBits::FromIntRange(f.int_range));
      }
      if (f.range_strength != FactStrength::kNone) {
        cur_kb_g = KnownBits::Intersect(cur_kb_g,
                                        KnownBits::FromIntRange(f.int_range));
      }
      if (f.bool_canonical == FactStrength::kProven) {
        cur_kb_p = KnownBits::Intersect(cur_kb_p, kBoolBits);
      } else if (f.bool_canonical == FactStrength::kGuarded) {
        cur_kb_g = KnownBits::Intersect(cur_kb_g, kBoolBits);
      }
      cur_kb_g = KnownBits::Intersect(cur_kb_g, cur_kb_p);

      const IntRange pr = cur_kb_p.ToIntRange();
      const IntRange inter_p = IntRange::Intersect(f.int_range, pr);
      if (inter_p != f.int_range) {
        f.int_range = inter_p;
      }
      if (f.int_range == pr) {
        f.range_strength = FactStrength::kProven;
      }
      const IntRange gr = cur_kb_g.ToIntRange();
      const IntRange inter_g = IntRange::Intersect(f.int_range, gr);
      if (inter_g != f.int_range) {
        f.int_range = inter_g;
        f.range_strength =
            MeetFactStrength(f.range_strength, FactStrength::kGuarded);
      }
      kb_proven[i] = cur_kb_p;
      kb_best[i] = Fact<KnownBits>{cur_kb_g, cur_kb_g == cur_kb_p
                                                 ? FactStrength::kProven
                                                 : FactStrength::kGuarded};
      if (pr.IsBoolCanonical()) {
        f.bool_canonical = FactStrength::kProven;
      } else if (f.int_range.IsBoolCanonical()) {
        f.bool_canonical = JoinFactStrength(f.bool_canonical, f.range_strength);
      }
    }

    if (IsIntegerLike(inst.type)) {
      f.narrow_signed_bits = f.int_range.MinSignedBits();
      if (f.narrow_signed_bits > 0 && f.narrow_signed_bits < 64)
        ++result.stats.narrowed_ints;
    }
    if (f.pow2_shift != ScalarInstFacts::kNoPow2Shift)
      ++result.stats.pow2_hints;
    if (f.bool_canonical != FactStrength::kNone)
      ++result.stats.bool_canonical_marked;
    if (f.date_clamp_redundant != FactStrength::kNone)
      ++result.stats.date_clamps_redundant;
    if (meta[i].MayError() ||
        (inst.kind == Kind::kBinary && inst.type == ValueType::kDate)) {
      if (f.unchecked == FactStrength::kProven)
        ++result.stats.unchecked_proven;
      else if (f.unchecked == FactStrength::kGuarded)
        ++result.stats.unchecked_guarded;
    }
  }

  // Track whether any instruction guarded by mask node `m` can raise an error
  // (needed so `kAndRight` only stays TRUE-only when the guarded RHS is pure).
  std::vector<uint8_t> mask_has_error(n + 1, 0);
  if (!program.masks.empty()) {
    for (size_t i = n; i-- > 0;) {
      if (!meta[i].IsLive()) continue;
      const uint32_t m = program.MaskOf(i);
      if (result.facts[i].error_state != ErrorState::kNever)
        mask_has_error[m] = 1;
      if (program.code[i].kind == Kind::kMask && mask_has_error[i + 1] != 0)
        mask_has_error[m] = 1;
    }
  }

  // Backward pass: E1 TRUE-only demand. An instruction is marked `true_only`
  // iff every live consumer observes only `!null && bits != 0`.
  std::vector<uint8_t> has_use(n, 0);
  std::vector<uint8_t> needs_3vl(n, 0);
  if (program.outputs.empty()) {
    has_use[n - 1] = 1;
    if (!(options.root_true_only && program.IsPredicate()))
      needs_3vl[n - 1] = 1;
  } else {
    for (const uint32_t root : program.outputs) {
      has_use[root] = 1;
      needs_3vl[root] = 1;
    }
  }
  for (size_t i = n; i-- > 0;) {
    if (!meta[i].IsLive()) continue;
    const Inst& inst = program.code[i];
    const bool i_true_only =
        has_use[i] != 0 && needs_3vl[i] == 0 && LambScalar::Predicate(inst);
    if (i_true_only) {
      result.facts[i].true_only = true;
      ++result.stats.true_only_marked;
    }
    switch (inst.kind) {
      case Kind::kMask: {
        has_use[inst.lhs] = 1;
        const MaskOp mop = inst.GetMaskOp();
        if (mop == MaskOp::kIsTrue || mop == MaskOp::kIsNotTrue ||
            mop == MaskOp::kOrRight || mop == MaskOp::kOnOk ||
            mop == MaskOp::kOnError) {
          break;
        }
        if (mop == MaskOp::kAndRight && mask_has_error[i + 1] == 0) break;
        needs_3vl[inst.lhs] = 1;
        break;
      }
      case Kind::kSelect: {
        has_use[inst.lhs] = 1;
        const uint32_t ti = program.SelectThen(i);
        const uint32_t ei = program.SelectElse(i);
        has_use[ti] = 1;
        has_use[ei] = 1;
        if (!i_true_only) {
          needs_3vl[ti] = 1;
          needs_3vl[ei] = 1;
        }
        break;
      }
      case Kind::kUnary:
        has_use[inst.lhs] = 1;
        if (inst.unary != UnaryOperation::kIsTrue &&
            inst.unary != UnaryOperation::kIsNotTrue) {
          needs_3vl[inst.lhs] = 1;
        }
        break;
      case Kind::kBinary:
        has_use[inst.lhs] = 1;
        has_use[inst.rhs] = 1;
        if (i_true_only && inst.op == BinaryOperation::kAnd) {
          if (result.facts[inst.rhs].error_state != ErrorState::kNever)
            needs_3vl[inst.lhs] = 1;
        } else if (!(i_true_only && inst.op == BinaryOperation::kOr)) {
          needs_3vl[inst.lhs] = 1;
          needs_3vl[inst.rhs] = 1;
        }
        break;
      default:
        program.ForEachOperand(static_cast<uint32_t>(i),
                               [&](uint32_t child, LambScalar::Mask) {
                                 has_use[child] = 1;
                                 needs_3vl[child] = 1;
                               });
        break;
    }
  }

  // E7a: count unlowered simple CASE chains for stats (execution lowers
  // directly to `kCaseLut` in `LowerLambScalarForExec`).
  std::unordered_set<uint32_t> inner_case_links;
  for (size_t i = n; i-- > 0;) {
    if (!meta[i].IsLive()) continue;
    const auto id = static_cast<uint32_t>(i);
    if (program.code[i].kind != Kind::kSelect || inner_case_links.contains(id))
      continue;
    if (TryMatchCaseLut(program, meta, id, &inner_case_links)) {
      ++result.stats.case_luts_detected;
    }
  }

  bool all_ok = true;
  for (size_t i = 0; i < n; ++i) {
    if (!meta[i].IsLive()) continue;
    const Inst& inst = program.code[i];
    if (meta[i].HasFatal() ||
        (meta[i].MayError() &&
         result.facts[i].unchecked == FactStrength::kNone) ||
        (inst.kind == Kind::kBinary && inst.type == ValueType::kDate &&
         result.facts[i].date_range_check_free == FactStrength::kNone)) {
      all_ok = false;
      break;
    }
  }
  result.all_unchecked = all_ok;
  return result;
}

bool ProveOverflowFree(const LambScalar& program,
                       const StageInputGuards& guards, ErrorRegime regime) {
  StageOptOptions opts;
  opts.regime = regime;
  return AnalyzeImpl(program, opts, guards, StageOptStats{}).all_unchecked;
}

}  // namespace

StageOptResult AnalyzeLambScalar(const LambScalar& program,
                                 const StageOptOptions& options,
                                 const StageInputGuards& guards) {
  return AnalyzeImpl(program, options, guards, StageOptStats{});
}

StageOptStats RewriteLambScalar(LambScalar& program,
                                const StageOptOptions& options) {
  StageOptStats stats;
  if (!program.Valid()) return stats;
  stats.commuted = CanonicalizeCommutative(program);
  RunMaskedGvnAndDce(program, options, stats);
  return stats;
}

StageOptStats LowerLambScalarForExec(
    LambScalar& program, const StageOptOptions& options,
    const StageInputGuards* guards, bool all_unchecked,
    std::vector<std::pair<uint32_t, uint32_t>>* required_slot_eqs,
    std::span<const int64_t> eq_frame_literals) {
  StageOptStats stats;
  if (!program.Valid()) return stats;
  const LambScalar original = program;

  stats.commuted += CanonicalizeCommutative(program);
  stats.commuted += CanonicalizeConstRhs(program);

  const ScalarEditor::Options ed_opts{
      .input_columns = options.input_columns,
      .domain_id = options.domain_id,
      .regime = options.regime,
      .collation = options.collation,
      .hash_cons = true,
      .canonicalize_builtin_binary = true,
      .preserve_explicit_outputs = false,
      .trust_frame_slot_eq_group = false,
  };
  auto run_gvn = [&]() -> bool {
    auto ed = ScalarEditor::FromProgram(program, ed_opts,
                                        /*preserve_implicit_root_inst=*/false);
    if (!ed) return false;
    if (ed->HashConsHits() == 0 && ed->LastDceEliminated() == 0 &&
        ed->CanonicalizedCount() == 0) {
      return false;
    }
    auto cand = ed->Commit();
    if (!cand) return false;
    program = std::move(*cand);
    stats.gvn_eliminated += ed->HashConsHits();
    stats.dce_eliminated += ed->LastDceEliminated();
    return true;
  };
  (void)run_gvn();

  // Bounded shrinking loop (E15 scalar algebra, direct kInRange, E7a direct
  // kCaseLut, and E6 GVN/DCE). Uses strictly kProven facts (no runtime guards).
  constexpr size_t kMaxIter = 6;
  for (size_t iter = 0; iter < kMaxIter; ++iter) {
    const size_t n = program.code.size();
    const auto meta = program.Analyze();
    const StageOptResult opt = AnalyzeLambScalar(program, options);
    if (opt.facts.size() != n) break;

    auto ed_opt = ScalarEditor::FromProgram(
        program, ed_opts, /*preserve_implicit_root_inst=*/false);
    if (!ed_opt) break;
    // Guarantee 1:1 node IDs between `program.code` and `ed` before RAUW.
    if (ed_opt->NodeCount() != n || ed_opt->HashConsHits() != 0 ||
        ed_opt->LastDceEliminated() != 0 || ed_opt->CanonicalizedCount() != 0) {
      auto cand = ed_opt->Commit();
      if (!cand) break;
      program = std::move(*cand);
      stats.gvn_eliminated += ed_opt->HashConsHits();
      stats.dce_eliminated += ed_opt->LastDceEliminated();
      continue;
    }
    ScalarEditor& ed = *ed_opt;

    std::vector<uint32_t> live_uses(n, 0);
    if (program.outputs.empty()) {
      ++live_uses[n - 1];
    } else {
      for (const uint32_t r : program.outputs) ++live_uses[r];
    }
    for (size_t i = 0; i < n; ++i) {
      if (!meta[i].IsLive()) continue;
      if (const uint32_t m = program.MaskOf(i); m != LambScalar::kRootMask) {
        ++live_uses[m - 1U];
      }
      program.ForEachOperand(
          static_cast<uint32_t>(i),
          [&](uint32_t c, LambScalar::Mask) { ++live_uses[c]; });
    }

    auto can_replace = [&](uint32_t old_id, uint32_t new_id) noexcept {
      if (old_id == new_id) return false;
      const Inst& oi = program.code[old_id];
      const Inst& ni = ed.InstAt(new_id);
      if (oi.type != ni.type) return false;
      if (LambScalar::Predicate(oi) != LambScalar::Predicate(ni)) return false;
      // Valid() forbids a bare predicate_result kInput as implicit single root.
      if (program.outputs.empty() && old_id + 1U == n &&
          ni.kind == Kind::kInput && ni.predicate_result) {
        return false;
      }
      return ed.MaskDominates(ed.MaskAt(new_id), program.MaskOf(old_id));
    };
    auto proven_nn_noerr = [&](uint32_t id) noexcept {
      const auto& f = opt.facts[id];
      return f.null_state == NullState::kNotNull &&
             f.null_strength == FactStrength::kProven &&
             f.error_state == ErrorState::kNever &&
             f.error_strength == FactStrength::kProven;
    };
    auto proven_noerr = [&](uint32_t id) noexcept {
      const auto& f = opt.facts[id];
      return !meta[id].HasFatal() && f.error_state == ErrorState::kNever &&
             f.error_strength == FactStrength::kProven;
    };

    // 1. E15 scalar algebra (strictly integer/bitwise/boolean/no-op cast;
    //    never DOUBLE reassociation).
    bool changed = false;
    for (uint32_t i = 0; i < n; ++i) {
      if (!meta[i].IsLive() || ed.IsForwarded(i)) continue;
      const Inst& inst = program.code[i];
      const uint32_t m = program.MaskOf(i);
      std::optional<uint32_t> repl;

      if (inst.kind == Kind::kBinary && inst.type == ValueType::kInt64 &&
          !LambScalar::Predicate(inst) &&
          program.code[inst.lhs].type == ValueType::kInt64 &&
          program.code[inst.rhs].type == ValueType::kInt64) {
        const auto lv = Int64ImmValue(program, inst.lhs);
        const auto rv = Int64ImmValue(program, inst.rhs);
        using enum BinaryOperation;
        if (inst.op == kAdd) {
          if (rv && *rv == 0) {
            repl = inst.lhs;
          } else if (lv && *lv == 0) {
            repl = inst.rhs;
          } else if (rv && live_uses[inst.lhs] == 1U &&
                     !ed.IsForwarded(inst.lhs)) {
            const Inst& inner = program.code[inst.lhs];
            if (inner.kind == Kind::kBinary && inner.op == kAdd &&
                inner.type == ValueType::kInt64 &&
                program.code[inner.lhs].type == ValueType::kInt64) {
              if (const auto c1 = Int64ImmValue(program, inner.rhs)) {
                const platform::Int128 sum =
                    platform::Int128{*c1} + platform::Int128{*rv};
                const bool same_sign =
                    (*c1 >= 0 && *rv >= 0) || (*c1 <= 0 && *rv <= 0);
                const bool both_proven =
                    opt.facts[inst.lhs].unchecked == FactStrength::kProven &&
                    opt.facts[i].unchecked == FactStrength::kProven;
                if (sum >= IntRange::kMin && sum <= IntRange::kMax &&
                    (same_sign || both_proven) &&
                    ed.MaskDominates(ed.MaskAt(inner.lhs), m)) {
                  const uint32_t cid = ed.AddImmFixed(
                      ValueType::kInt64, static_cast<int64_t>(sum), m);
                  repl =
                      ed.AddBinary(kAdd, inner.lhs, cid, ValueType::kInt64, m);
                }
              }
            }
          }
        } else if (inst.op == kSubtract) {
          if (rv && *rv == 0) {
            repl = inst.lhs;
          } else if (inst.lhs == inst.rhs && proven_nn_noerr(inst.lhs)) {
            repl = ed.AddImmFixed(ValueType::kInt64, 0, m);
          }
        } else if (inst.op == kMultiply) {
          if (rv && *rv == 1) {
            repl = inst.lhs;
          } else if (lv && *lv == 1) {
            repl = inst.rhs;
          } else if (rv && *rv == 0 && proven_nn_noerr(inst.lhs)) {
            repl = ed.AddImmFixed(ValueType::kInt64, 0, m);
          } else if (lv && *lv == 0 && proven_nn_noerr(inst.rhs)) {
            repl = ed.AddImmFixed(ValueType::kInt64, 0, m);
          }
        } else if (inst.op == kShiftLeft || inst.op == kShiftRight) {
          if (rv && *rv == 0) repl = inst.lhs;
        }
      } else if (inst.kind == Kind::kCallBuiltin && inst.arity == 2 &&
                 inst.type == ValueType::kInt64 &&
                 program.code[inst.lhs].type == ValueType::kInt64 &&
                 program.code[inst.rhs].type == ValueType::kInt64) {
        const auto lv = Int64ImmValue(program, inst.lhs);
        const auto rv = Int64ImmValue(program, inst.rhs);
        using enum ScalarFunctionId;
        if (inst.builtin == kInternalBitAnd) {
          if (rv && *rv == -1) {
            repl = inst.lhs;
          } else if (lv && *lv == -1) {
            repl = inst.rhs;
          } else if ((rv && *rv == 0 && proven_nn_noerr(inst.lhs)) ||
                     (lv && *lv == 0 && proven_nn_noerr(inst.rhs))) {
            repl = ed.AddImmFixed(ValueType::kInt64, 0, m);
          }
        } else if (inst.builtin == kInternalBitOr) {
          if (rv && *rv == 0) {
            repl = inst.lhs;
          } else if (lv && *lv == 0) {
            repl = inst.rhs;
          } else if ((rv && *rv == -1 && proven_nn_noerr(inst.lhs)) ||
                     (lv && *lv == -1 && proven_nn_noerr(inst.rhs))) {
            repl = ed.AddImmFixed(ValueType::kInt64, -1, m);
          }
        } else if (inst.builtin == kInternalBitXor) {
          if (rv && *rv == 0) {
            repl = inst.lhs;
          } else if (lv && *lv == 0) {
            repl = inst.rhs;
          } else if (inst.lhs == inst.rhs && proven_nn_noerr(inst.lhs)) {
            repl = ed.AddImmFixed(ValueType::kInt64, 0, m);
          }
        }
      } else if (inst.kind == Kind::kUnary) {
        const Inst& ci = program.code[inst.lhs];
        if (inst.unary == UnaryOperation::kBitwiseNot &&
            ci.kind == Kind::kUnary &&
            ci.unary == UnaryOperation::kBitwiseNot) {
          repl = ci.lhs;
        } else if (inst.unary == UnaryOperation::kNot &&
                   ci.kind == Kind::kUnary &&
                   ci.unary == UnaryOperation::kNot &&
                   LambScalar::Predicate(program.code[ci.lhs])) {
          repl = ci.lhs;
        }
      } else if ((inst.kind == Kind::kCast || inst.kind == Kind::kSafeCast) &&
                 !meta[i].MayError() && !meta[i].HasFatal()) {
        const Inst& src = program.code[inst.lhs];
        if (inst.type == src.type &&
            (inst.type == ValueType::kInt64 ||
             inst.type == ValueType::kDouble ||
             inst.type == ValueType::kTime) &&
            LambScalar::Predicate(inst) == LambScalar::Predicate(src)) {
          repl = inst.lhs;
        }
      }

      if (repl && can_replace(i, *repl) && ed.ReplaceAllUsesWith(i, *repl)) {
        changed = true;
      }
    }

    if (changed) {
      auto cand = ed.Commit();
      if (!cand) break;
      program = std::move(*cand);
      stats.gvn_eliminated += ed.HashConsHits();
      stats.dce_eliminated += ed.LastDceEliminated();
      continue;
    }

    // 2. E15 direct `kInRange` (all 4 open/closed bounds, incl. non-adjacent
    //    error-free AND chains) and E7a direct `kCaseLut`.
    auto hoist_lit_at = [&](uint32_t bid, uint32_t m) -> uint32_t {
      if (ed.MaskDominates(ed.MaskAt(bid), m)) return bid;
      const Inst& bi = program.code[bid];
      if (bi.kind == Kind::kImm) {
        return ed.AddImmFixed(bi.type, program.imm_words[bi.lhs], m);
      }
      return ed.AddFrameSlot(bi.lhs, bi.rhs, bi.type, m);
    };
    auto pick_value_at = [&](uint32_t a, uint32_t b,
                             uint32_t m) -> std::optional<uint32_t> {
      if (ed.MaskDominates(ed.MaskAt(a), m)) return a;
      if (ed.MaskDominates(ed.MaskAt(b), m)) return b;
      const Inst& ia = program.code[a];
      if (ia.kind == Kind::kInput && IsIntegerLike(ia.type) &&
          !ia.predicate_result) {
        return ed.AddInput(ia.lhs, ia.type, false, m);
      }
      return std::nullopt;
    };
    auto emit_range = [&](const ExtractedBound& lo_b,
                          const ExtractedBound& hi_b,
                          uint32_t m) -> std::optional<uint32_t> {
      const auto x_id = pick_value_at(lo_b.value_id, hi_b.value_id, m);
      if (!x_id) return std::nullopt;
      const uint32_t lo_id = hoist_lit_at(lo_b.bound_id, m);
      const uint32_t hi_id = hoist_lit_at(hi_b.bound_id, m);
      const uint8_t flags =
          (lo_b.inclusive ? LambScalar::kInRangeLoInclusive : 0U) |
          (hi_b.inclusive ? LambScalar::kInRangeHiInclusive : 0U);
      return ed.AddInRange(*x_id, lo_id, hi_id, flags, m);
    };

    std::unordered_set<uint32_t> skip_and;
    std::unordered_set<uint32_t> skip_case;
    std::vector<uint32_t> leaves;
    std::vector<uint32_t> inner_ands;
    std::vector<uint32_t> work;
    for (size_t idx = n; idx-- > 0;) {
      const auto i = static_cast<uint32_t>(idx);
      if (!meta[i].IsLive() || ed.IsForwarded(i)) continue;
      const Inst& inst = program.code[i];
      const uint32_t m = program.MaskOf(i);

      if (inst.kind == Kind::kSelect && !skip_case.contains(i)) {
        if (const auto matched =
                TryMatchCaseLut(program, meta, i, &skip_case)) {
          const uint32_t lut_id =
              ed.AddCaseLut(matched->first, matched->second, m);
          if (ed.ReplaceAllUsesWith(i, lut_id)) {
            ++stats.case_luts_detected;
            changed = true;
          }
        }
        continue;
      }

      if (inst.kind != Kind::kBinary || inst.op != BinaryOperation::kAnd ||
          skip_and.contains(i)) {
        continue;
      }

      // Case A: error-free AND tree (supports non-adjacent bounds such as
      // `x >= lo AND y = 1 AND x < hi` and multiple disjoint ranges).
      if (proven_noerr(i)) {
        leaves.clear();
        inner_ands.clear();
        work.clear();
        work.push_back(i);
        while (!work.empty()) {
          const uint32_t cur = work.back();
          work.pop_back();
          const Inst& ci = program.code[cur];
          if (ci.kind == Kind::kBinary && ci.op == BinaryOperation::kAnd &&
              !ed.IsForwarded(cur) && proven_noerr(cur)) {
            if (cur != i) inner_ands.push_back(cur);
            work.push_back(ci.rhs);
            work.push_back(ci.lhs);
          } else {
            leaves.push_back(cur);
          }
        }
        const size_t k = leaves.size();
        std::vector<std::optional<ExtractedBound>> bounds(k);
        for (size_t j = 0; j < k; ++j) {
          bounds[j] = ExtractRangeBound(program, meta, leaves[j],
                                        /*require_literal_leaf=*/true,
                                        /*inclusive_only=*/false);
        }
        std::vector<uint8_t> paired(k, 0);
        std::vector<std::pair<size_t, size_t>> pairs;
        for (size_t a = 0; a < k; ++a) {
          if (paired[a] || !bounds[a]) continue;
          for (size_t b = a + 1; b < k; ++b) {
            if (paired[b] || !bounds[b]) continue;
            if (bounds[a]->is_lower == bounds[b]->is_lower) continue;
            if (!SameRangeValue(program, options.input_columns,
                                bounds[a]->value_id, bounds[b]->value_id)) {
              continue;
            }
            if (!pick_value_at(bounds[a]->value_id, bounds[b]->value_id, m)) {
              continue;
            }
            paired[a] = 1;
            paired[b] = 1;
            pairs.emplace_back(a, b);
            break;
          }
        }
        bool unmatched_dom = !pairs.empty();
        for (size_t j = 0; j < k && unmatched_dom; ++j) {
          if (!paired[j] && !ed.MaskDominates(ed.MaskAt(leaves[j]), m)) {
            unmatched_dom = false;
          }
        }
        if (unmatched_dom) {
          std::vector<uint32_t> slot_repl(k, ScalarEditor::kInvalidId);
          std::vector<uint8_t> dropped(k, 0);
          bool ok = true;
          for (const auto& [a, b] : pairs) {
            const auto& lo_b = bounds[a]->is_lower ? *bounds[a] : *bounds[b];
            const auto& hi_b = bounds[a]->is_lower ? *bounds[b] : *bounds[a];
            const auto rid = emit_range(lo_b, hi_b, m);
            if (!rid) {
              ok = false;
              break;
            }
            slot_repl[a] = *rid;
            dropped[b] = 1;
          }
          if (ok) {
            uint32_t acc = ScalarEditor::kInvalidId;
            for (size_t j = 0; j < k; ++j) {
              if (dropped[j]) continue;
              const uint32_t term = slot_repl[j] != ScalarEditor::kInvalidId
                                        ? slot_repl[j]
                                        : leaves[j];
              acc = acc == ScalarEditor::kInvalidId
                        ? term
                        : ed.AddBinary(BinaryOperation::kAnd, acc, term,
                                       ValueType::kInt64, m);
            }
            if (acc != ScalarEditor::kInvalidId &&
                ed.ReplaceAllUsesWith(i, acc)) {
              stats.in_range_detected += pairs.size();
              for (const uint32_t ia : inner_ands) {
                if (live_uses[ia] == 1U) skip_and.insert(ia);
              }
              changed = true;
              continue;
            }
          }
        }
      }

      // Case B: adjacent `x >= lo AND x <= hi` (even if `x` itself may error,
      // e.g. `(a + b) >= lo AND (a + b) < hi`, since `x` is evaluated once
      // and dominates `m` via the LHS comparison).
      const auto lb = ExtractRangeBound(program, meta, inst.lhs,
                                        /*require_literal_leaf=*/true,
                                        /*inclusive_only=*/false);
      const auto rb = ExtractRangeBound(program, meta, inst.rhs,
                                        /*require_literal_leaf=*/true,
                                        /*inclusive_only=*/false);
      if (lb && rb && lb->is_lower != rb->is_lower &&
          SameRangeValue(program, options.input_columns, lb->value_id,
                         rb->value_id)) {
        const auto& lo_b = lb->is_lower ? *lb : *rb;
        const auto& hi_b = lb->is_lower ? *rb : *lb;
        if (const auto rid = emit_range(lo_b, hi_b, m);
            rid && ed.ReplaceAllUsesWith(i, *rid)) {
          ++stats.in_range_detected;
          changed = true;
        }
      }
    }

    if (!changed) break;
    auto cand = ed.Commit();
    if (!cand) break;
    program = std::move(*cand);
    stats.gvn_eliminated += ed.HashConsHits();
    stats.dce_eliminated += ed.LastDceEliminated();
  }

  // 3. E16: 1-shot, never mixed into the shrinking loop above.
  if (!program.masks.empty()) {
    HoistAcrossSiblingMasks(program, options, ed_opts, guards, all_unchecked,
                            stats, required_slot_eqs, eq_frame_literals);
  }
  if (!program.Valid()) {
    program = original;
    if (required_slot_eqs != nullptr) required_slot_eqs->clear();
    return StageOptStats{};
  }
  return stats;
}

namespace {

[[nodiscard]] IntRange ClampInt128Range(platform::Int128 lo,
                                        platform::Int128 hi) noexcept {
  const platform::Int128 kMin = IntRange::kMin;
  const platform::Int128 kMax = IntRange::kMax;
  if (lo > hi || lo > kMax || hi < kMin) return IntRange::Empty();
  const auto clo = static_cast<int64_t>(lo < kMin ? kMin : lo);
  const auto chi = static_cast<int64_t>(hi > kMax ? kMax : hi);
  return IntRange::Bounded(clo, chi);
}

// Exact floor/ceil division of Int128 `num` by strictly positive Int128 `den`.
[[nodiscard]] platform::Int128 FloorDivPos(platform::Int128 num,
                                           platform::Int128 den) noexcept {
  platform::Int128 q = num / den;
  const platform::Int128 r = num % den;
  if (r < 0) --q;
  return q;
}

[[nodiscard]] platform::Int128 CeilDivPos(platform::Int128 num,
                                          platform::Int128 den) noexcept {
  platform::Int128 q = num / den;
  const platform::Int128 r = num % den;
  if (r > 0) ++q;
  return q;
}

}  // namespace

bool StageWpGuard::SatisfiedBy(const StageInputGuards& guards) const noexcept {
  for (const WpSlotGuard& req : slots) {
    const bool need_int = !req.int_bounds.IsFull();
    const bool need_dbl =
        req.require_finite_no_nan || req.double_bounds.IsFiniteNoNan();
    const bool need_bool = req.require_bool_canonical;
    if (!need_int && !need_dbl && !need_bool) continue;
    if (need_int && req.int_bounds.is_empty) return false;
    if (need_dbl && req.double_bounds.is_empty) return false;

    const bool proven_bool = req.type == ValueType::kInt64 &&
                             req.slot < guards.bool_canonical.size() &&
                             guards.bool_canonical[req.slot].value;
    bool int_ok = !need_int || (proven_bool && req.int_bounds.lo <= 0 &&
                                req.int_bounds.hi >= 1);
    bool bool_ok = !need_bool || proven_bool;
    bool dbl_ok = !need_dbl;
    if (int_ok && bool_ok && dbl_ok) continue;

    const ZoneMap* zm = req.slot < guards.zone_maps.size()
                            ? guards.zone_maps[req.slot].value
                            : nullptr;
    if (zm == nullptr || !zm->EnvelopeTrusted()) return false;
    if (zm->ValueCount() == 0) {
      // All active values in this slot are SQL NULL (empty non-NULL domain).
      continue;
    }
    if (!int_ok || !bool_ok) {
      if (!IsIntegerLike(req.type) || !zm->Minimum() || !zm->Maximum() ||
          zm->Minimum()->type != req.type || zm->Maximum()->type != req.type ||
          zm->Minimum()->IsUnsigned() || zm->Maximum()->IsUnsigned()) {
        return false;
      }
      const int64_t lo = zm->Minimum()->value.int_value;
      const int64_t hi = zm->Maximum()->value.int_value;
      if (lo > hi) return false;
      if (!int_ok && !(lo >= req.int_bounds.lo && hi <= req.int_bounds.hi)) {
        return false;
      }
      if (!bool_ok && !IntRange::Bounded(lo, hi).IsBoolCanonical()) {
        return false;
      }
    }
    if (!dbl_ok) {
      if (req.type != ValueType::kDouble || zm->HasNan() || !zm->Minimum() ||
          !zm->Maximum() || zm->Minimum()->type != ValueType::kDouble ||
          zm->Maximum()->type != ValueType::kDouble) {
        return false;
      }
      const double lo = zm->Minimum()->value.double_value;
      const double hi = zm->Maximum()->value.double_value;
      if (!std::isfinite(lo) || !std::isfinite(hi) || lo > hi) return false;
      if (req.double_bounds.IsFiniteNoNan() &&
          !(lo >= req.double_bounds.lo && hi <= req.double_bounds.hi)) {
        return false;
      }
    }
  }
  for (const WpFrameSlotGuard& fg : frame_slots) {
    if (fg.frame_slot >= guards.frame_literals.size()) return false;
    const int64_t w = guards.frame_literals[fg.frame_slot];
    const bool need_int = !fg.int_bounds.IsFull() ||
                          fg.require_bool_canonical ||
                          (fg.require_nonzero && IsIntegerLike(fg.type));
    const bool need_dbl = fg.require_finite_no_nan ||
                          fg.double_bounds.IsFiniteNoNan() ||
                          (fg.require_nonzero && fg.type == ValueType::kDouble);
    if (need_int) {
      if (!IsIntegerLike(fg.type) || fg.int_bounds.is_empty ||
          !fg.int_bounds.Contains(w)) {
        return false;
      }
      if (fg.require_bool_canonical && w != 0 && w != 1) return false;
      if (fg.require_nonzero && w == 0) return false;
    }
    if (need_dbl) {
      if (fg.type != ValueType::kDouble || fg.double_bounds.is_empty) {
        return false;
      }
      const double d = std::bit_cast<double>(w);
      if (!std::isfinite(d)) return false;
      if (fg.require_nonzero && d == 0.0) return false;
      if (fg.double_bounds.IsFiniteNoNan() &&
          (d < fg.double_bounds.lo || d > fg.double_bounds.hi)) {
        return false;
      }
    }
  }
  auto read_int_zm = [&](uint32_t slot, ValueType ty,
                         IntRange* out_ir) noexcept -> bool {
    const ZoneMap* zm =
        slot < guards.zone_maps.size() ? guards.zone_maps[slot].value : nullptr;
    if (zm == nullptr || !zm->EnvelopeTrusted()) return false;
    if (zm->ValueCount() == 0) {
      *out_ir = IntRange::Empty();
      return true;
    }
    if (!IsIntegerLike(ty) || !zm->Minimum() || !zm->Maximum() ||
        zm->Minimum()->type != ty || zm->Maximum()->type != ty ||
        zm->Minimum()->IsUnsigned() || zm->Maximum()->IsUnsigned()) {
      return false;
    }
    const int64_t lo = zm->Minimum()->value.int_value;
    const int64_t hi = zm->Maximum()->value.int_value;
    if (lo > hi) return false;
    *out_ir = IntRange::Bounded(lo, hi);
    return true;
  };
  auto read_dbl_zm = [&](uint32_t slot, ValueType ty,
                         DoubleRange* out_dr) noexcept -> bool {
    if (ty == ValueType::kInt64) {
      IntRange ir;
      if (!read_int_zm(slot, ty, &ir)) return false;
      *out_dr = DoubleRange::FromIntRange(ir);
      return true;
    }
    const ZoneMap* zm =
        slot < guards.zone_maps.size() ? guards.zone_maps[slot].value : nullptr;
    if (zm == nullptr || !zm->EnvelopeTrusted()) return false;
    if (zm->ValueCount() == 0) {
      *out_dr = DoubleRange::Empty();
      return true;
    }
    if (ty != ValueType::kDouble || zm->HasNan() || !zm->Minimum() ||
        !zm->Maximum() || zm->Minimum()->type != ValueType::kDouble ||
        zm->Maximum()->type != ValueType::kDouble) {
      return false;
    }
    const double lo = zm->Minimum()->value.double_value;
    const double hi = zm->Maximum()->value.double_value;
    if (!std::isfinite(lo) || !std::isfinite(hi) || lo > hi) return false;
    *out_dr = DoubleRange::Finite(lo, hi);
    return true;
  };
  auto check_int_res = [](const CheckedIntRange& c,
                          const IntRange& target) noexcept -> bool {
    if (!c.overflow_free) return false;
    if (c.is_empty) return true;
    return !target.is_empty && c.lo >= target.lo && c.hi <= target.hi;
  };
  auto check_dbl_res = [](const CheckedDoubleRange& c,
                          double sym_bound) noexcept -> bool {
    if (!c.overflow_free) return false;
    if (c.is_empty) return true;
    return std::max(std::fabs(c.lo), std::fabs(c.hi)) <= sym_bound;
  };
  for (const WpParamGuard& pg : param_guards) {
    if (pg.op == WpParamOp::kDblMulSlots) {
      DoubleRange ar, br;
      if (!read_dbl_zm(pg.input_slot, pg.input_type, &ar) ||
          !read_dbl_zm(pg.rhs_slot, pg.rhs_type, &br)) {
        return false;
      }
      if (!check_dbl_res(DoubleRange::Mul(ar, br), pg.dbl_target)) return false;
      continue;
    }
    if (pg.rhs_slot >= guards.frame_literals.size()) return false;
    const int64_t w = guards.frame_literals[pg.rhs_slot];
    switch (pg.op) {
      case WpParamOp::kIntAdd:
      case WpParamOp::kIntSubRhs:
      case WpParamOp::kIntSubLhs:
      case WpParamOp::kIntMul: {
        IntRange xr;
        if (!read_int_zm(pg.input_slot, pg.input_type, &xr)) return false;
        const IntRange cr = IntRange::Singleton(w);
        const CheckedIntRange res =
            pg.op == WpParamOp::kIntAdd      ? IntRange::Add(xr, cr)
            : pg.op == WpParamOp::kIntSubRhs ? IntRange::Sub(xr, cr)
            : pg.op == WpParamOp::kIntSubLhs ? IntRange::Sub(cr, xr)
                                             : IntRange::Mul(xr, cr);
        if (!check_int_res(res, pg.int_target)) return false;
        break;
      }
      case WpParamOp::kIntDivMod: {
        if (w == 0) return false;
        IntRange xr;
        if (!read_int_zm(pg.input_slot, pg.input_type, &xr)) return false;
        if (!IntRange::Div(xr, IntRange::Singleton(w)).overflow_free) {
          return false;
        }
        break;
      }
      case WpParamOp::kDblAddSub:
      case WpParamOp::kDblMul:
      case WpParamOp::kDblDiv: {
        const double d = pg.rhs_type == ValueType::kDouble
                             ? std::bit_cast<double>(w)
                             : static_cast<double>(w);
        if (!std::isfinite(d)) return false;
        if (pg.op == WpParamOp::kDblDiv && d == 0.0) return false;
        DoubleRange xr;
        if (!read_dbl_zm(pg.input_slot, pg.input_type, &xr)) return false;
        const DoubleRange cr = DoubleRange::Singleton(d);
        if (pg.op == WpParamOp::kDblAddSub) {
          if (!check_dbl_res(DoubleRange::Add(xr, cr), pg.dbl_target) ||
              !check_dbl_res(DoubleRange::Sub(xr, cr), pg.dbl_target)) {
            return false;
          }
        } else if (pg.op == WpParamOp::kDblMul) {
          if (!check_dbl_res(DoubleRange::Mul(xr, cr), pg.dbl_target)) {
            return false;
          }
        } else {
          if (!check_dbl_res(DoubleRange::Div(xr, cr), pg.dbl_target)) {
            return false;
          }
        }
        break;
      }
      case WpParamOp::kDblMulSlots:
        break;
    }
  }
  return true;
}

StageWpGuard ComputeStageWpGuard(const LambScalar& program) {
  StageWpGuard out;
  if (!program.Valid()) return out;
  const size_t n = program.code.size();
  const auto meta = program.Analyze();
  using I128 = platform::Int128;
  constexpr int64_t kDateCastMinDays =
      std::chrono::sys_days{std::chrono::year{1} / std::chrono::January / 1}
          .time_since_epoch()
          .count();
  constexpr double kDblMax = std::numeric_limits<double>::max();
  constexpr double kDblToI64Bound = 9223372036854774784.0;  // < 2^63, exact.

  struct Req {
    IntRange ir{IntRange::Full()};
    DoubleRange dr{DoubleRange::Full()};
    bool need_finite{false};
    bool need_bool{false};
  };
  bool covered = true;
  std::vector<Req> reqs(n);
  auto tighten_int = [&](uint32_t id, IntRange r) {
    reqs[id].ir = IntRange::Intersect(reqs[id].ir, r);
  };
  auto tighten_dbl_range = [&](uint32_t id, const DoubleRange& r, bool fin) {
    if (!fin && !r.IsFiniteNoNan()) return;
    const ValueType t = program.code[id].type;
    if (t == ValueType::kNull) return;
    if (t != ValueType::kDouble) {
      if (t != ValueType::kInt64 ||
          (r.IsFiniteNoNan() &&
           (r.is_empty || r.lo > -0x1p63 || r.hi < 0x1p63))) {
        covered = false;
      }
      return;
    }
    reqs[id].need_finite = true;
    if (!r.IsFiniteNoNan()) return;
    if (r.is_empty) {
      reqs[id].dr = DoubleRange::Empty();
      return;
    }
    if (!reqs[id].dr.IsFiniteNoNan()) {
      reqs[id].dr = r;
    } else if (!reqs[id].dr.is_empty) {
      const double lo = std::max(reqs[id].dr.lo, r.lo);
      const double hi = std::min(reqs[id].dr.hi, r.hi);
      reqs[id].dr =
          lo > hi ? DoubleRange::Empty() : DoubleRange::Finite(lo, hi);
    }
  };
  auto tighten_dbl = [&](uint32_t id, double bound) {
    tighten_dbl_range(id, DoubleRange::Finite(-bound, bound), true);
  };

  std::vector<WpSlotGuard> by_slot(program.num_inputs);
  std::vector<uint8_t> slot_used(program.num_inputs, 0);
  std::vector<WpFrameSlotGuard> by_frame_slot(program.num_frame_slots);
  std::vector<uint8_t> frame_slot_used(program.num_frame_slots, 0);
  auto record_frame_nonzero = [&](uint32_t slot, ValueType ty) {
    if (slot >= by_frame_slot.size()) {
      covered = false;
      return;
    }
    WpFrameSlotGuard& fg = by_frame_slot[slot];
    fg.frame_slot = slot;
    fg.type = ty;
    fg.require_nonzero = true;
    if (ty == ValueType::kDouble) fg.require_finite_no_nan = true;
    frame_slot_used[slot] = 1;
  };

  for (size_t i = n; i-- > 0;) {
    if (!meta[i].IsLive()) continue;
    const Inst& inst = program.code[i];
    if (inst.kind == Kind::kDerivedFrame || inst.kind == Kind::kMask) continue;
    if (meta[i].HasFatal()) {
      covered = false;
      continue;
    }
    const Req& cur = reqs[i];
    const bool has_int_req = !cur.ir.IsFull() || cur.need_bool;
    const bool has_dbl_req = cur.need_finite || cur.dr.IsFiniteNoNan();
    const IntRange eff_ir =
        cur.need_bool ? IntRange::Intersect(cur.ir, IntRange::Bounded(0, 1))
                      : cur.ir;
    if ((has_int_req && eff_ir.is_empty) || (has_dbl_req && cur.dr.is_empty)) {
      covered = false;
      continue;
    }

    switch (inst.kind) {
      case Kind::kInput: {
        if (has_int_req || has_dbl_req) {
          WpSlotGuard& sg = by_slot[inst.lhs];
          sg.slot = inst.lhs;
          sg.type = inst.type;
          if (has_int_req) {
            sg.int_bounds = IntRange::Intersect(sg.int_bounds, eff_ir);
            sg.require_bool_canonical =
                sg.require_bool_canonical || cur.need_bool;
          }
          if (has_dbl_req) {
            sg.require_finite_no_nan = true;
            if (cur.dr.IsFiniteNoNan()) {
              if (!sg.double_bounds.IsFiniteNoNan()) {
                sg.double_bounds = cur.dr;
              } else if (!sg.double_bounds.is_empty) {
                const double lo = std::max(sg.double_bounds.lo, cur.dr.lo);
                const double hi = std::min(sg.double_bounds.hi, cur.dr.hi);
                sg.double_bounds = lo > hi ? DoubleRange::Empty()
                                           : DoubleRange::Finite(lo, hi);
              }
            }
          }
          slot_used[inst.lhs] = 1;
        }
        break;
      }
      case Kind::kImm: {
        if (has_int_req && IsIntegerLike(inst.type)) {
          if (!eff_ir.Contains(program.imm_words[inst.lhs])) covered = false;
        } else if (has_dbl_req && inst.type == ValueType::kDouble) {
          const double d = std::bit_cast<double>(program.imm_words[inst.lhs]);
          if (!std::isfinite(d) ||
              (cur.dr.IsFiniteNoNan() && (d < cur.dr.lo || d > cur.dr.hi))) {
            covered = false;
          }
        } else if (has_int_req || has_dbl_req) {
          covered = false;
        }
        break;
      }
      case Kind::kNull:
        break;
      case Kind::kFrameSlot: {
        if (has_int_req || has_dbl_req) {
          if (inst.lhs >= by_frame_slot.size()) {
            covered = false;
            break;
          }
          WpFrameSlotGuard& fg = by_frame_slot[inst.lhs];
          fg.frame_slot = inst.lhs;
          fg.type = inst.type;
          if (has_int_req) {
            if (!IsIntegerLike(inst.type)) {
              covered = false;
              break;
            }
            fg.int_bounds = IntRange::Intersect(fg.int_bounds, eff_ir);
            fg.require_bool_canonical =
                fg.require_bool_canonical || cur.need_bool;
            if (fg.int_bounds.is_empty) covered = false;
          }
          if (has_dbl_req) {
            if (inst.type != ValueType::kDouble) {
              covered = false;
              break;
            }
            fg.require_finite_no_nan = true;
            if (cur.dr.IsFiniteNoNan()) {
              if (!fg.double_bounds.IsFiniteNoNan()) {
                fg.double_bounds = cur.dr;
              } else if (!fg.double_bounds.is_empty) {
                const double lo = std::max(fg.double_bounds.lo, cur.dr.lo);
                const double hi = std::min(fg.double_bounds.hi, cur.dr.hi);
                fg.double_bounds = lo > hi ? DoubleRange::Empty()
                                           : DoubleRange::Finite(lo, hi);
              }
              if (fg.double_bounds.is_empty) covered = false;
            }
          }
          frame_slot_used[inst.lhs] = 1;
        }
        break;
      }
      case Kind::kCheckBool:
        reqs[inst.lhs].need_bool = true;
        tighten_int(inst.lhs,
                    IntRange::Intersect(eff_ir, IntRange::Bounded(0, 1)));
        break;
      case Kind::kUnary: {
        using enum UnaryOperation;
        if (inst.unary == kIsNull || inst.unary == kIsNotNull) {
          if (has_int_req && !(eff_ir.lo <= 0 && eff_ir.hi >= 1))
            covered = false;
        } else if (inst.unary == kIsTrue || inst.unary == kIsNotTrue ||
                   inst.unary == kIsFalse || inst.unary == kIsNotFalse ||
                   inst.unary == kNot) {
          if (!LambScalar::Predicate(program.code[inst.lhs]) ||
              program.code[inst.lhs].kind == Kind::kInput ||
              program.code[inst.lhs].kind == Kind::kFrameSlot) {
            reqs[inst.lhs].need_bool = true;
            tighten_int(inst.lhs, IntRange::Bounded(0, 1));
          }
          if (has_int_req && !(eff_ir.lo <= 0 && eff_ir.hi >= 1))
            covered = false;
        } else if (inst.unary == kMinus && inst.type == ValueType::kInt64) {
          const IntRange safe =
              IntRange::Bounded(IntRange::kMin + 1, IntRange::kMax);
          const IntRange inv =
              ClampInt128Range(-I128{eff_ir.hi}, -I128{eff_ir.lo});
          tighten_int(inst.lhs, IntRange::Intersect(safe, inv));
        } else if (inst.unary == kMinus && inst.type == ValueType::kDouble) {
          if (has_dbl_req) {
            tighten_dbl_range(
                inst.lhs,
                cur.dr.IsFiniteNoNan() ? DoubleRange::Neg(cur.dr) : cur.dr,
                true);
          }
        } else if (inst.unary == kBitwiseNot) {
          if (has_int_req) {
            tighten_int(inst.lhs, IntRange::Bounded(~eff_ir.hi, ~eff_ir.lo));
          }
        } else if (meta[i].MayError() || has_int_req || has_dbl_req) {
          covered = false;
        }
        break;
      }
      case Kind::kCast: {
        const Inst& src = program.code[inst.lhs];
        if (src.type == ValueType::kInt64 && inst.type == ValueType::kDate) {
          const IntRange want = IntRange::Intersect(
              eff_ir, IntRange::Bounded(kDateCastMinDays, kDateMaxDays));
          tighten_int(inst.lhs, want);
        } else if (src.type == ValueType::kDate &&
                   inst.type == ValueType::kInt64) {
          if (has_int_req) tighten_int(inst.lhs, eff_ir);
        } else if (src.type == ValueType::kDouble &&
                   inst.type == ValueType::kInt64 && !inst.predicate_result) {
          if (has_int_req) {
            covered = false;
          } else {
            tighten_dbl(inst.lhs, kDblToI64Bound);
          }
        } else if (src.type == ValueType::kInt64 &&
                   inst.type == ValueType::kDouble) {
          if (has_dbl_req && cur.dr.IsFiniteNoNan()) {
            // Exact INT64 fits in [-2^63, 2^63]; only accept if dr covers it.
            if (cur.dr.lo > -0x1p63 || cur.dr.hi < 0x1p63) covered = false;
          }
        } else if (!meta[i].MayError() && (inst.predicate_result ||
                                           (LambScalar::Predicate(src) &&
                                            inst.type == ValueType::kInt64))) {
          if (has_int_req && !(eff_ir.lo <= 0 && eff_ir.hi >= 1))
            covered = false;
        } else if (meta[i].MayError() || has_int_req || has_dbl_req) {
          covered = false;
        }
        break;
      }
      case Kind::kSafeCast:
        if (has_int_req || has_dbl_req) covered = false;
        break;
      case Kind::kBinary: {
        const Inst& li = program.code[inst.lhs];
        const Inst& ri = program.code[inst.rhs];
        using enum BinaryOperation;
        if (LambScalar::IsComparisonPredicate(inst.op) ||
            LambScalar::IsLogical(inst.op)) {
          if (meta[i].MayError()) {
            covered = false;
            break;
          }
          if (LambScalar::IsLogical(inst.op)) {
            if (!LambScalar::Predicate(li) || li.kind == Kind::kInput ||
                li.kind == Kind::kFrameSlot) {
              reqs[inst.lhs].need_bool = true;
              tighten_int(inst.lhs, IntRange::Bounded(0, 1));
            }
            if (!LambScalar::Predicate(ri) || ri.kind == Kind::kInput ||
                ri.kind == Kind::kFrameSlot) {
              reqs[inst.rhs].need_bool = true;
              tighten_int(inst.rhs, IntRange::Bounded(0, 1));
            }
          }
          if (has_int_req && !(eff_ir.lo <= 0 && eff_ir.hi >= 1))
            covered = false;
          break;
        }
        if (inst.op == kXor) {
          if (!LambScalar::Predicate(li) || li.kind == Kind::kInput ||
              li.kind == Kind::kFrameSlot) {
            reqs[inst.lhs].need_bool = true;
            tighten_int(inst.lhs, IntRange::Bounded(0, 1));
          }
          if (!LambScalar::Predicate(ri) || ri.kind == Kind::kInput ||
              ri.kind == Kind::kFrameSlot) {
            reqs[inst.rhs].need_bool = true;
            tighten_int(inst.rhs, IntRange::Bounded(0, 1));
          }
          if (has_int_req && !(eff_ir.lo <= 0 && eff_ir.hi >= 1))
            covered = false;
          break;
        }
        if ((inst.type == ValueType::kInt64 || inst.type == ValueType::kDate) &&
            IsIntegerLike(li.type) && IsIntegerLike(ri.type)) {
          const IntRange target =
              inst.type == ValueType::kDate
                  ? IntRange::Intersect(
                        eff_ir, IntRange::Bounded(kDateMinDays, kDateMaxDays))
                  : eff_ir;
          if (target.is_empty) {
            covered = false;
            break;
          }
          const auto lc = Int64ImmValue(program, inst.lhs);
          const auto rc = Int64ImmValue(program, inst.rhs);
          const bool l_in = li.kind == Kind::kInput;
          const bool r_in = ri.kind == Kind::kInput;
          const bool l_fs = li.kind == Kind::kFrameSlot;
          const bool r_fs = ri.kind == Kind::kFrameSlot;
          if (inst.op == kAdd) {
            if (rc) {
              tighten_int(inst.lhs, ClampInt128Range(I128{target.lo} - *rc,
                                                     I128{target.hi} - *rc));
            } else if (lc) {
              tighten_int(inst.rhs, ClampInt128Range(I128{target.lo} - *lc,
                                                     I128{target.hi} - *lc));
            } else if (l_in && r_fs) {
              out.param_guards.push_back(WpParamGuard{
                  .op = WpParamOp::kIntAdd,
                  .input_slot = li.lhs,
                  .rhs_slot = ri.lhs,
                  .input_type = li.type,
                  .rhs_type = ri.type,
                  .int_target = target,
              });
            } else if (l_fs && r_in) {
              out.param_guards.push_back(WpParamGuard{
                  .op = WpParamOp::kIntAdd,
                  .input_slot = ri.lhs,
                  .rhs_slot = li.lhs,
                  .input_type = ri.type,
                  .rhs_type = li.type,
                  .int_target = target,
              });
            } else {
              const I128 lh = CeilDivPos(I128{target.lo}, 2);
              const I128 hh = FloorDivPos(I128{target.hi}, 2);
              const IntRange half = ClampInt128Range(lh, hh);
              tighten_int(inst.lhs, half);
              tighten_int(inst.rhs, half);
            }
            break;
          }
          if (inst.op == kSubtract) {
            if (rc) {
              tighten_int(inst.lhs, ClampInt128Range(I128{target.lo} + *rc,
                                                     I128{target.hi} + *rc));
            } else if (lc) {
              tighten_int(inst.rhs, ClampInt128Range(I128{*lc} - target.hi,
                                                     I128{*lc} - target.lo));
            } else if (l_in && r_fs) {
              out.param_guards.push_back(WpParamGuard{
                  .op = WpParamOp::kIntSubRhs,
                  .input_slot = li.lhs,
                  .rhs_slot = ri.lhs,
                  .input_type = li.type,
                  .rhs_type = ri.type,
                  .int_target = target,
              });
            } else if (l_fs && r_in) {
              out.param_guards.push_back(WpParamGuard{
                  .op = WpParamOp::kIntSubLhs,
                  .input_slot = ri.lhs,
                  .rhs_slot = li.lhs,
                  .input_type = ri.type,
                  .rhs_type = li.type,
                  .int_target = target,
              });
            } else if (target.lo <= 0 && target.hi >= 0) {
              const I128 m =
                  std::min(-I128{target.lo}, I128{target.hi}) / I128{2};
              const IntRange half = ClampInt128Range(-m, m);
              tighten_int(inst.lhs, half);
              tighten_int(inst.rhs, half);
            } else {
              covered = false;
            }
            break;
          }
          if (inst.op == kMultiply && inst.type == ValueType::kInt64) {
            auto mul_const = [&](uint32_t var_id, int64_t c) {
              if (c == 0) {
                if (!target.Contains(0)) covered = false;
              } else if (c > 0) {
                tighten_int(var_id,
                            ClampInt128Range(CeilDivPos(I128{target.lo}, c),
                                             FloorDivPos(I128{target.hi}, c)));
              } else {
                const I128 ac = -I128{c};
                tighten_int(var_id, ClampInt128Range(
                                        CeilDivPos(-I128{target.hi}, ac),
                                        FloorDivPos(-I128{target.lo}, ac)));
              }
            };
            if (rc) {
              mul_const(inst.lhs, *rc);
            } else if (lc) {
              mul_const(inst.rhs, *lc);
            } else if (l_in && r_fs) {
              out.param_guards.push_back(WpParamGuard{
                  .op = WpParamOp::kIntMul,
                  .input_slot = li.lhs,
                  .rhs_slot = ri.lhs,
                  .input_type = li.type,
                  .rhs_type = ri.type,
                  .int_target = target,
              });
            } else if (l_fs && r_in) {
              out.param_guards.push_back(WpParamGuard{
                  .op = WpParamOp::kIntMul,
                  .input_slot = ri.lhs,
                  .rhs_slot = li.lhs,
                  .input_type = ri.type,
                  .rhs_type = li.type,
                  .int_target = target,
              });
            } else if (target.IsFull()) {
              const IntRange i32 =
                  IntRange::Bounded(std::numeric_limits<int32_t>::min(),
                                    std::numeric_limits<int32_t>::max());
              tighten_int(inst.lhs, i32);
              tighten_int(inst.rhs, i32);
            } else if (target.lo <= 0 && target.hi >= 0) {
              const I128 m = std::min(-I128{target.lo}, I128{target.hi});
              const double sd = std::floor(std::sqrt(static_cast<double>(m)));
              int64_t s = static_cast<int64_t>(std::min<double>(
                  sd,
                  static_cast<double>(std::numeric_limits<int32_t>::max())));
              while (s > 0 && I128{s} * I128{s} > m) --s;
              if (s >= 1) {
                const IntRange sr = IntRange::Bounded(-s, s);
                tighten_int(inst.lhs, sr);
                tighten_int(inst.rhs, sr);
              } else {
                covered = false;
              }
            } else {
              covered = false;
            }
            break;
          }
          if (inst.op == kModulo && inst.type == ValueType::kInt64 &&
              target.IsFull()) {
            if (rc && *rc != 0) {
              if (*rc == -1) {
                tighten_int(inst.lhs, IntRange::Bounded(IntRange::kMin + 1,
                                                        IntRange::kMax));
              }
              break;
            }
            if (r_fs && ri.type == ValueType::kInt64) {
              if (l_in) {
                out.param_guards.push_back(WpParamGuard{
                    .op = WpParamOp::kIntDivMod,
                    .input_slot = li.lhs,
                    .rhs_slot = ri.lhs,
                    .input_type = li.type,
                    .rhs_type = ri.type,
                });
              } else {
                record_frame_nonzero(ri.lhs, ri.type);
                tighten_int(inst.lhs, IntRange::Bounded(IntRange::kMin + 1,
                                                        IntRange::kMax));
              }
              break;
            }
          }
          if ((inst.op == kShiftLeft || inst.op == kShiftRight) &&
              inst.type == ValueType::kInt64 && !has_int_req) {
            tighten_int(inst.rhs, IntRange::Bounded(0, 63));
            break;
          }
        }
        if (inst.type == ValueType::kDouble &&
            (inst.op == kAdd || inst.op == kSubtract || inst.op == kMultiply ||
             inst.op == kDivide)) {
          double sym = kDblMax;
          if (cur.dr.IsFiniteNoNan()) {
            if (cur.dr.lo > 0.0 || cur.dr.hi < 0.0) {
              covered = false;
              break;
            }
            sym = std::min(-cur.dr.lo, cur.dr.hi);
          }
          auto push_dbl_op = [&](uint32_t op_id, double b) {
            const ValueType ot = program.code[op_id].type;
            if (ot == ValueType::kDouble) {
              tighten_dbl(op_id, b);
            } else if (ot != ValueType::kNull &&
                       (ot != ValueType::kInt64 || b < 0x1p63)) {
              covered = false;
            }
          };
          const bool l_num =
              li.type == ValueType::kDouble || li.type == ValueType::kInt64;
          const bool r_num =
              ri.type == ValueType::kDouble || ri.type == ValueType::kInt64;
          if (inst.op == kAdd || inst.op == kSubtract) {
            if (li.kind == Kind::kInput && ri.kind == Kind::kFrameSlot &&
                l_num && r_num) {
              out.param_guards.push_back(WpParamGuard{
                  .op = WpParamOp::kDblAddSub,
                  .input_slot = li.lhs,
                  .rhs_slot = ri.lhs,
                  .input_type = li.type,
                  .rhs_type = ri.type,
                  .dbl_target = sym,
              });
            } else if (li.kind == Kind::kFrameSlot && ri.kind == Kind::kInput &&
                       l_num && r_num) {
              out.param_guards.push_back(WpParamGuard{
                  .op = WpParamOp::kDblAddSub,
                  .input_slot = ri.lhs,
                  .rhs_slot = li.lhs,
                  .input_type = ri.type,
                  .rhs_type = li.type,
                  .dbl_target = sym,
              });
            } else {
              push_dbl_op(inst.lhs, sym * 0.5);
              push_dbl_op(inst.rhs, sym * 0.5);
            }
            break;
          }
          if (inst.op == kMultiply) {
            if (li.kind == Kind::kInput && ri.kind == Kind::kFrameSlot &&
                l_num && r_num) {
              out.param_guards.push_back(WpParamGuard{
                  .op = WpParamOp::kDblMul,
                  .input_slot = li.lhs,
                  .rhs_slot = ri.lhs,
                  .input_type = li.type,
                  .rhs_type = ri.type,
                  .dbl_target = sym,
              });
            } else if (li.kind == Kind::kFrameSlot && ri.kind == Kind::kInput &&
                       l_num && r_num) {
              out.param_guards.push_back(WpParamGuard{
                  .op = WpParamOp::kDblMul,
                  .input_slot = ri.lhs,
                  .rhs_slot = li.lhs,
                  .input_type = ri.type,
                  .rhs_type = li.type,
                  .dbl_target = sym,
              });
            } else if (li.kind == Kind::kInput && ri.kind == Kind::kInput &&
                       l_num && r_num) {
              out.param_guards.push_back(WpParamGuard{
                  .op = WpParamOp::kDblMulSlots,
                  .input_slot = li.lhs,
                  .rhs_slot = ri.lhs,
                  .input_type = li.type,
                  .rhs_type = ri.type,
                  .dbl_target = sym,
              });
            } else {
              const double b = std::sqrt(sym) * 0.5;
              push_dbl_op(inst.lhs, b);
              push_dbl_op(inst.rhs, b);
            }
            break;
          }
          if (inst.op == kDivide && ri.kind == Kind::kImm) {
            const double c =
                ri.type == ValueType::kDouble
                    ? std::bit_cast<double>(program.imm_words[ri.lhs])
                    : static_cast<double>(program.imm_words[ri.lhs]);
            const double ac = std::fabs(c);
            if (std::isfinite(ac) && ac > 0.0) {
              const double b = ac >= 1.0 ? sym : (sym * ac * 0.5);
              push_dbl_op(inst.lhs, b);
              break;
            }
          } else if (inst.op == kDivide && li.kind == Kind::kInput &&
                     ri.kind == Kind::kFrameSlot && l_num && r_num) {
            out.param_guards.push_back(WpParamGuard{
                .op = WpParamOp::kDblDiv,
                .input_slot = li.lhs,
                .rhs_slot = ri.lhs,
                .input_type = li.type,
                .rhs_type = ri.type,
                .dbl_target = sym,
            });
            break;
          }
        }
        if (meta[i].MayError() || has_int_req || has_dbl_req) covered = false;
        break;
      }
      case Kind::kCallBuiltin: {
        using enum ScalarFunctionId;
        if (inst.builtin == kAbs && inst.arity == 1 &&
            inst.type == ValueType::kInt64) {
          if (eff_ir.hi < 0) {
            covered = false;
          } else if (eff_ir.lo <= 0) {
            const int64_t b = eff_ir.hi;
            tighten_int(inst.lhs, IntRange::Bounded(-b, b));
          } else {
            covered = false;
          }
        } else if ((inst.builtin == kDiv || inst.builtin == kMod) &&
                   inst.arity == 2 && inst.type == ValueType::kInt64 &&
                   !has_int_req) {
          const auto rc = Int64ImmValue(program, inst.rhs);
          const Inst& li = program.code[inst.lhs];
          const Inst& ri = program.code[inst.rhs];
          if (rc && *rc != 0) {
            if (*rc == -1) {
              tighten_int(inst.lhs, IntRange::Bounded(IntRange::kMin + 1,
                                                      IntRange::kMax));
            }
          } else if (ri.kind == Kind::kFrameSlot &&
                     ri.type == ValueType::kInt64) {
            if (li.kind == Kind::kInput) {
              out.param_guards.push_back(WpParamGuard{
                  .op = WpParamOp::kIntDivMod,
                  .input_slot = li.lhs,
                  .rhs_slot = ri.lhs,
                  .input_type = li.type,
                  .rhs_type = ri.type,
              });
            } else {
              record_frame_nonzero(ri.lhs, ri.type);
              tighten_int(inst.lhs, IntRange::Bounded(IntRange::kMin + 1,
                                                      IntRange::kMax));
            }
          } else {
            covered = false;
          }
        } else if ((inst.builtin == kInternalShiftLeft ||
                    inst.builtin == kInternalShiftRight) &&
                   inst.arity == 2 && inst.type == ValueType::kInt64 &&
                   !has_int_req) {
          tighten_int(inst.rhs, IntRange::Bounded(0, 63));
        } else if (meta[i].MayError() || has_int_req || has_dbl_req) {
          covered = false;
        }
        break;
      }
      case Kind::kSelect: {
        if (!LambScalar::Predicate(program.code[inst.lhs]) ||
            program.code[inst.lhs].kind == Kind::kInput ||
            program.code[inst.lhs].kind == Kind::kFrameSlot) {
          reqs[inst.lhs].need_bool = true;
          tighten_int(inst.lhs, IntRange::Bounded(0, 1));
        }
        const uint32_t ti = program.SelectThen(i);
        const uint32_t ei = program.SelectElse(i);
        if (has_int_req) {
          tighten_int(ti, eff_ir);
          tighten_int(ei, eff_ir);
        }
        if (has_dbl_req) {
          tighten_dbl_range(ti, cur.dr, true);
          tighten_dbl_range(ei, cur.dr, true);
        }
        break;
      }
      case Kind::kCoalesce:
      case Kind::kIfError:
        if (has_int_req) {
          tighten_int(inst.lhs, eff_ir);
          tighten_int(inst.rhs, eff_ir);
        }
        if (has_dbl_req) {
          tighten_dbl_range(inst.lhs, cur.dr, true);
          tighten_dbl_range(inst.rhs, cur.dr, true);
        }
        break;
      case Kind::kNullIf:
      case Kind::kNullIfError:
        if (has_int_req) tighten_int(inst.lhs, eff_ir);
        if (has_dbl_req) tighten_dbl_range(inst.lhs, cur.dr, true);
        break;
      case Kind::kEmptyIn:
        if (has_int_req && !eff_ir.Contains(0)) covered = false;
        break;
      case Kind::kIsError:
      case Kind::kInRange:
        if (has_int_req && !(eff_ir.lo <= 0 && eff_ir.hi >= 1)) covered = false;
        break;
      case Kind::kCaseLut:
        if (has_dbl_req) {
          covered = false;
        } else if (has_int_req) {
          const auto lut = program.DecodeCaseLut(inst);
          if (!lut.else_is_null && !eff_ir.Contains(lut.else_val)) {
            covered = false;
          }
          for (uint8_t s = 0; s < lut.span && covered; ++s) {
            if ((lut.null_mask & (uint16_t{1} << s)) != 0) continue;
            if (!eff_ir.Contains(lut.values[s])) covered = false;
          }
        }
        break;
      case Kind::kInSet:
      case Kind::kPromoteNumeric:
      case Kind::kDerivedFrame:
      case Kind::kMask:
        covered = false;
        break;
    }
  }

  for (size_t s = 0; s < by_slot.size(); ++s) {
    if (slot_used[s] != 0) out.slots.push_back(by_slot[s]);
  }
  for (size_t s = 0; s < by_frame_slot.size(); ++s) {
    if (frame_slot_used[s] != 0) out.frame_slots.push_back(by_frame_slot[s]);
  }
  out.covers_all_checks = covered;
  return out;
}

std::optional<AffineAggFactor> TryFactorAffineSum(
    const LambScalar& program, const StageInputGuards& guards) {
  if (!program.Valid() || !program.outputs.empty()) return std::nullopt;
  const uint32_t root = static_cast<uint32_t>(program.code.size() - 1);
  if (program.code[root].type != ValueType::kInt64 ||
      LambScalar::Predicate(program.code[root]))
    return std::nullopt;

  auto match_mul = [&](uint32_t id, uint32_t* x_id, int64_t* a_out) -> bool {
    const Inst& inst = program.code[id];
    if (inst.kind != Kind::kBinary || inst.op != BinaryOperation::kMultiply ||
        inst.type != ValueType::kInt64)
      return false;
    const Inst& li = program.code[inst.lhs];
    const Inst& ri = program.code[inst.rhs];
    if (li.type != ValueType::kInt64 || ri.type != ValueType::kInt64 ||
        LambScalar::Predicate(li) || LambScalar::Predicate(ri))
      return false;
    if (li.kind == Kind::kInput && ri.kind == Kind::kImm) {
      *x_id = inst.lhs;
      *a_out = program.imm_words[ri.lhs];
      return true;
    }
    if (li.kind == Kind::kImm && ri.kind == Kind::kInput) {
      *x_id = inst.rhs;
      *a_out = program.imm_words[li.lhs];
      return true;
    }
    return false;
  };

  uint32_t x_id = 0;
  int64_t a = 1;
  int64_t c = 0;
  std::optional<uint32_t> mul_id;
  std::optional<uint32_t> add_id;
  const Inst& ri = program.code[root];
  if (match_mul(root, &x_id, &a)) {
    mul_id = root;
  } else if (ri.kind == Kind::kBinary &&
             (ri.op == BinaryOperation::kAdd ||
              ri.op == BinaryOperation::kSubtract)) {
    add_id = root;
    const bool is_sub = ri.op == BinaryOperation::kSubtract;
    uint32_t term_id = 0;
    if (auto rc = Int64ImmValue(program, ri.rhs)) {
      if (is_sub && *rc == std::numeric_limits<int64_t>::min())
        return std::nullopt;
      c = is_sub ? -*rc : *rc;
      term_id = ri.lhs;
    } else if (!is_sub) {
      if (auto lc = Int64ImmValue(program, ri.lhs)) {
        c = *lc;
        term_id = ri.rhs;
      } else {
        return std::nullopt;
      }
    } else {
      return std::nullopt;
    }
    if (program.code[term_id].kind == Kind::kInput &&
        program.code[term_id].type == ValueType::kInt64 &&
        !LambScalar::Predicate(program.code[term_id])) {
      x_id = term_id;
    } else if (match_mul(term_id, &x_id, &a)) {
      mul_id = term_id;
    } else {
      return std::nullopt;
    }
  } else {
    return std::nullopt;
  }

  const StageOptResult analysis = AnalyzeLambScalar(program, {}, guards);
  FactStrength proof = FactStrength::kProven;
  if (mul_id.has_value()) {
    proof = MeetFactStrength(proof, analysis.facts[*mul_id].unchecked);
  }
  if (add_id.has_value()) {
    proof = MeetFactStrength(proof, analysis.facts[*add_id].unchecked);
  }
  if (proof == FactStrength::kNone) return std::nullopt;
  return AffineAggFactor{
      .x_input_slot = program.code[x_id].lhs,
      .scale_a = a,
      .offset_c = c,
      .proof_strength = proof,
  };
}

StatusOr<std::optional<int64_t>> FinalizeAffineSum(
    const AffineAggFactor& factor, platform::Int128 sum_x, uint64_t count_x) {
  if (count_x == 0) return std::optional<int64_t>{std::nullopt};
  platform::Int128 scaled = 0;
  platform::Int128 bias = 0;
  platform::Int128 total = 0;
  if (__builtin_mul_overflow(static_cast<platform::Int128>(factor.scale_a),
                             sum_x, &scaled) ||
      __builtin_mul_overflow(static_cast<platform::Int128>(factor.offset_c),
                             static_cast<platform::Int128>(count_x), &bias) ||
      __builtin_add_overflow(scaled, bias, &total)) {
    return StatusError(StatusCode::kRuntimeError, "SUM overflow");
  }
  if (total <
          static_cast<platform::Int128>(std::numeric_limits<int64_t>::min()) ||
      total >
          static_cast<platform::Int128>(std::numeric_limits<int64_t>::max())) {
    return StatusError(StatusCode::kRuntimeError, "SUM overflow");
  }
  return std::optional<int64_t>{static_cast<int64_t>(total)};
}

std::optional<ConditionalAggMask> TryExtractConditionalAggMask(
    const LambScalar& program, ConditionalAggKind agg_kind) {
  if (!program.Valid() || !program.outputs.empty()) return std::nullopt;
  const uint32_t root = static_cast<uint32_t>(program.code.size() - 1);
  const Inst& inst = program.code[root];
  if (agg_kind == ConditionalAggKind::kCountIf) {
    if (!LambScalar::Predicate(inst)) return std::nullopt;
    return ConditionalAggMask{
        .pred_id = root,
        .value_id = 0,
        .has_value_expr = false,
        .is_count_one = true,
        .zero_on_false = true,
        .empty_is_zero = true,
    };
  }
  // Bare predicates are invalid here: COUNT(p) also counts FALSE, and SUM(p)
  // is not COUNTIF (and returns NULL on empty groups).
  if (LambScalar::Predicate(inst) || inst.kind != Kind::kSelect)
    return std::nullopt;
  const uint32_t pred_id = inst.lhs;
  if (!LambScalar::Predicate(program.code[pred_id])) return std::nullopt;
  const uint32_t then_id = program.SelectThen(root);
  const uint32_t else_id = program.SelectElse(root);
  const Inst& else_inst = program.code[else_id];
  bool else_is_zero = false;
  if (else_inst.kind == Kind::kNull) {
    else_is_zero = false;
  } else if (else_inst.kind == Kind::kImm &&
             else_inst.type == ValueType::kInt64 &&
             !LambScalar::Predicate(else_inst) &&
             program.imm_words[else_inst.lhs] == 0) {
    else_is_zero = true;
  } else {
    return std::nullopt;
  }
  const Inst& then_inst = program.code[then_id];
  const bool is_count_agg = agg_kind == ConditionalAggKind::kCount;
  if (then_inst.kind == Kind::kImm && then_inst.type == ValueType::kInt64 &&
      !LambScalar::Predicate(then_inst) &&
      program.imm_words[then_inst.lhs] == 1) {
    if (is_count_agg) {
      // COUNT(CASE WHEN p THEN 1 ELSE 0 END) counts 0s too.
      if (else_is_zero) return std::nullopt;
      return ConditionalAggMask{
          .pred_id = pred_id,
          .value_id = then_id,
          .has_value_expr = false,
          .is_count_one = true,
          .zero_on_false = true,
          .empty_is_zero = true,
      };
    }
    return ConditionalAggMask{
        .pred_id = pred_id,
        .value_id = then_id,
        .has_value_expr = false,
        .is_count_one = true,
        .zero_on_false = else_is_zero,
        .empty_is_zero = false,
    };
  }
  if (is_count_agg) return std::nullopt;
  if (then_inst.type != ValueType::kInt64 || LambScalar::Predicate(then_inst)) {
    return std::nullopt;
  }
  const StageOptResult analysis = AnalyzeLambScalar(program);
  if (then_id >= analysis.facts.size() ||
      analysis.facts[then_id].error_state != ErrorState::kNever) {
    return std::nullopt;
  }
  return ConditionalAggMask{
      .pred_id = pred_id,
      .value_id = then_id,
      .has_value_expr = true,
      .is_count_one = false,
      .zero_on_false = else_is_zero,
      .empty_is_zero = false,
  };
}

std::optional<int64_t> CombineConditionalAggResult(
    const ConditionalAggMask& mask, uint64_t group_rows, uint64_t matched_rows,
    std::optional<int64_t> agg_val) noexcept {
  if (group_rows == 0) {
    return mask.empty_is_zero ? std::optional<int64_t>{0} : std::nullopt;
  }
  if (matched_rows == 0) {
    return mask.zero_on_false ? std::optional<int64_t>{0} : std::nullopt;
  }
  if (agg_val.has_value()) return agg_val;
  if (mask.zero_on_false && matched_rows < group_rows) {
    return std::optional<int64_t>{0};
  }
  return std::nullopt;
}

namespace {

constexpr size_t kMaxTotalDiscriminantKeys = 1024;

[[nodiscard]] bool IsSupportedDiscriminantType(ValueType type) noexcept {
  return type == ValueType::kInt64 || type == ValueType::kDate ||
         type == ValueType::kTime || type == ValueType::kVarChar;
}

[[nodiscard]] bool DiscriminantKeysEqual(const DiscriminantDispatchKey& a,
                                         const DiscriminantDispatchKey& b,
                                         Collation collation) noexcept {
  if (a.type != b.type || a.is_unsigned != b.is_unsigned) return false;
  if (a.type == ValueType::kVarChar) {
    const bool ci = collation == Collation::kCaseInsensitive;
    return CompareFoldedVarChar(a.str_val, ci, b.str_val, ci) == 0;
  }
  return a.int_val == b.int_val;
}

[[nodiscard]] size_t HashDiscriminantKey(const DiscriminantDispatchKey& k,
                                         Collation collation) noexcept {
  uint64_t h =
      (static_cast<uint64_t>(k.type) << 1U) | (k.is_unsigned ? 1U : 0U);
  uint64_t payload = 0;
  if (k.type == ValueType::kVarChar) {
    payload =
        collation == Collation::kCaseInsensitive
            ? static_cast<uint64_t>(HashFoldedForCollation(k.str_val))
            : static_cast<uint64_t>(std::hash<std::string_view>{}(k.str_val));
  } else {
    payload = static_cast<uint64_t>(k.int_val);
  }
  return static_cast<size_t>(HashCombine64(SplitMix64Finalizer(h), payload));
}

struct DiscriminantKeyHash {
  Collation collation{Collation::kNone};
  [[nodiscard]] size_t operator()(
      const DiscriminantDispatchKey& k) const noexcept {
    return HashDiscriminantKey(k, collation);
  }
};

struct DiscriminantKeyEqual {
  Collation collation{Collation::kNone};
  [[nodiscard]] bool operator()(
      const DiscriminantDispatchKey& a,
      const DiscriminantDispatchKey& b) const noexcept {
    return DiscriminantKeysEqual(a, b, collation);
  }
};

[[nodiscard]] bool ReadInt64LiteralLeaf(const LambScalar& program, uint32_t id,
                                        std::span<const int64_t> frame_literals,
                                        int64_t* out) noexcept {
  const Inst& inst = program.code[id];
  if (inst.type != ValueType::kInt64 || LambScalar::Predicate(inst)) {
    return false;
  }
  if (inst.kind == Kind::kImm) {
    if (inst.lhs >= program.imm_words.size()) return false;
    *out = program.imm_words[inst.lhs];
    return true;
  }
  if (inst.kind == Kind::kFrameSlot) {
    if (inst.lhs >= frame_literals.size()) return false;
    *out = frame_literals[inst.lhs];
    return true;
  }
  return false;
}

[[nodiscard]] bool ReadZeroOrNullElse(const LambScalar& program, uint32_t id,
                                      std::span<const int64_t> frame_literals,
                                      bool* zero_on_false_out) noexcept {
  const Inst& inst = program.code[id];
  if (inst.kind == Kind::kNull) {
    *zero_on_false_out = false;
    return true;
  }
  if (LambScalar::Predicate(inst)) return false;
  if (inst.type == ValueType::kInt64) {
    int64_t v = 0;
    if (ReadInt64LiteralLeaf(program, id, frame_literals, &v) && v == 0) {
      *zero_on_false_out = true;
      return true;
    }
    return false;
  }
  if (inst.type == ValueType::kDouble) {
    uint64_t bits = 0;
    if (inst.kind == Kind::kImm && inst.lhs < program.imm_words.size()) {
      bits = std::bit_cast<uint64_t>(program.imm_words[inst.lhs]);
    } else if (inst.kind == Kind::kFrameSlot &&
               inst.lhs < frame_literals.size()) {
      bits = std::bit_cast<uint64_t>(frame_literals[inst.lhs]);
    } else {
      return false;
    }
    // Require exact +0.0 (reject -0.0 and all non-zero constants).
    if (bits == 0ULL) {
      *zero_on_false_out = true;
      return true;
    }
  }
  return false;
}

[[nodiscard]] bool ExtractDiscriminantKeyLiteral(
    const LambScalar& program, uint32_t id,
    std::span<const int64_t> frame_literals, bool is_unsigned,
    DiscriminantDispatchKey* out) {
  const Inst& inst = program.code[id];
  if (!IsSupportedDiscriminantType(inst.type) || LambScalar::Predicate(inst)) {
    return false;
  }
  if (inst.type == ValueType::kVarChar) {
    std::string_view sv;
    if (inst.kind == Kind::kImm) {
      if (inst.rhs > 0) {
        const size_t need_words = LambScalar::ImmWordCount(inst.type, inst.rhs);
        if (inst.lhs > program.imm_words.size() ||
            program.imm_words.size() - inst.lhs < need_words) {
          return false;
        }
      }
      sv = program.ImmText(inst);
    } else if (inst.kind == Kind::kFrameSlot) {
      if (inst.lhs >= frame_literals.size()) return false;
      const int64_t off_raw = frame_literals[inst.lhs];
      if (off_raw < 0) return false;
      const auto off = static_cast<size_t>(off_raw);
      if (off >= frame_literals.size()) return false;
      const int64_t len_raw = frame_literals[off];
      if (len_raw < 0) return false;
      const auto len = static_cast<size_t>(len_raw);
      const size_t avail_words = frame_literals.size() - off - 1U;
      if (len > avail_words * sizeof(int64_t)) return false;
      sv = LambScalar::LiteralText(frame_literals.data() + off);
    } else {
      return false;
    }
    *out = DiscriminantDispatchKey{
        .type = ValueType::kVarChar,
        .is_unsigned = false,
        .int_val = 0,
        .str_val = std::string(sv),
    };
    return true;
  }
  int64_t v = 0;
  if (inst.kind == Kind::kImm) {
    if (inst.lhs >= program.imm_words.size()) return false;
    v = program.imm_words[inst.lhs];
  } else if (inst.kind == Kind::kFrameSlot) {
    if (inst.lhs >= frame_literals.size()) return false;
    v = frame_literals[inst.lhs];
  } else {
    return false;
  }
  *out = DiscriminantDispatchKey{
      .type = inst.type,
      .is_unsigned = is_unsigned && inst.type == ValueType::kInt64,
      .int_val = v,
      .str_val = {},
  };
  return true;
}

[[nodiscard]] bool ExtractDiscriminantPredicate(
    const LambScalar& program, std::span<const InstMeta> meta, uint32_t pred_id,
    const DiscriminantArmCandidate& cand, size_t* disc_col_out,
    ValueType* disc_type_out, std::vector<DiscriminantDispatchKey>* keys_out) {
  if (program.MaskOf(pred_id) != LambScalar::kRootMask) return false;
  bool has_disc = false;
  size_t disc_col = 0;
  ValueType disc_type = ValueType::kNull;
  std::vector<uint32_t> stack;
  stack.push_back(pred_id);
  keys_out->clear();
  while (!stack.empty()) {
    const uint32_t cur = stack.back();
    stack.pop_back();
    if (cur >= program.code.size() || meta[cur].MayError() ||
        meta[cur].HasFatal()) {
      return false;
    }
    const Inst& inst = program.code[cur];
    if (inst.kind == Kind::kBinary && inst.op == BinaryOperation::kOr) {
      stack.push_back(inst.rhs);
      stack.push_back(inst.lhs);
      continue;
    }
    if (inst.kind != Kind::kBinary || inst.op != BinaryOperation::kEquals) {
      return false;
    }
    const Inst& li = program.code[inst.lhs];
    const Inst& ri = program.code[inst.rhs];
    if (li.type != ri.type || !IsSupportedDiscriminantType(li.type) ||
        LambScalar::Predicate(li) || LambScalar::Predicate(ri)) {
      return false;
    }
    uint32_t disc_id = 0;
    uint32_t lit_id = 0;
    if (li.kind == Kind::kInput && LambScalar::IsLiteralLeaf(ri.kind)) {
      disc_id = inst.lhs;
      lit_id = inst.rhs;
    } else if (ri.kind == Kind::kInput && LambScalar::IsLiteralLeaf(li.kind)) {
      disc_id = inst.rhs;
      lit_id = inst.lhs;
    } else {
      return false;
    }
    const Inst& di = program.code[disc_id];
    size_t col = di.lhs;
    if (!cand.input_columns.empty()) {
      if (di.lhs >= cand.input_columns.size()) return false;
      col = cand.input_columns[di.lhs];
    }
    if (!has_disc) {
      has_disc = true;
      disc_col = col;
      disc_type = di.type;
    } else if (col != disc_col || di.type != disc_type) {
      return false;
    }
    DiscriminantDispatchKey key;
    if (!ExtractDiscriminantKeyLiteral(program, lit_id, cand.frame_literals,
                                       cand.disc_is_unsigned, &key)) {
      return false;
    }
    bool dup_in_arm = false;
    for (const auto& existing : *keys_out) {
      if (DiscriminantKeysEqual(existing, key, cand.collation)) {
        dup_in_arm = true;
        break;
      }
    }
    if (!dup_in_arm) {
      if (keys_out->size() >= kMaxTotalDiscriminantKeys) return false;
      keys_out->push_back(std::move(key));
    }
  }
  if (!has_disc || keys_out->empty()) return false;
  *disc_col_out = disc_col;
  *disc_type_out = disc_type;
  return true;
}

[[nodiscard]] bool MatchDiscriminantValueFromDict(
    const DiscriminantDispatchGroup& group, const Value& v,
    DiscriminantDispatchKey* key_out) noexcept {
  if (v.IsNull() || v.type != group.disc_type) return false;
  if (group.disc_type == ValueType::kVarChar) {
    const Collation vc = CollationOf(v);
    if (vc != Collation::kNone && group.collation != Collation::kNone &&
        vc != group.collation) {
      return false;
    }
    if (vc == Collation::kCaseInsensitive &&
        group.collation == Collation::kNone) {
      return false;
    }
    return true;
  }
  if (group.disc_type == ValueType::kInt64) {
    if (v.IsUnsigned() != group.disc_is_unsigned) return false;
    key_out->type = ValueType::kInt64;
    key_out->is_unsigned = group.disc_is_unsigned;
    key_out->int_val = v.AsInt64();
    return true;
  }
  if (group.disc_type == ValueType::kDate) {
    key_out->type = ValueType::kDate;
    key_out->is_unsigned = false;
    key_out->int_val = v.AsDateDays();
    return true;
  }
  if (group.disc_type == ValueType::kTime) {
    key_out->type = ValueType::kTime;
    key_out->is_unsigned = false;
    key_out->int_val = v.AsTimeNanos();
    return true;
  }
  return false;
}

}  // namespace

std::vector<DiscriminantDispatchGroup> TryExtractDiscriminantDispatchGroups(
    std::span<const DiscriminantArmCandidate> candidates) {
  struct ExtractedArm {
    size_t disc_col{0};
    ValueType disc_type{ValueType::kNull};
    bool disc_is_unsigned{false};
    Collation collation{Collation::kNone};
    DiscriminantDispatchArm arm;
  };
  std::vector<size_t> group_order;
  std::unordered_map<size_t, std::vector<ExtractedArm>> by_col;
  for (const DiscriminantArmCandidate& cand : candidates) {
    if (cand.has_opaque_or_param || cand.program == nullptr) continue;
    const LambScalar& prog = *cand.program;
    if (!prog.Valid() || !prog.outputs.empty()) {
      continue;
    }
    bool bad_derived = false;
    for (const Inst& inst : prog.code) {
      if (inst.kind == Kind::kDerivedFrame &&
          inst.GetDerivedKind() != LambScalar::DerivedKind::kSliceHeader8) {
        bad_derived = true;
        break;
      }
    }
    if (bad_derived) continue;
    const auto meta = prog.Analyze();
    bool has_fatal = false;
    for (size_t i = 0; i < prog.code.size(); ++i) {
      if (meta[i].IsLive() && meta[i].HasFatal()) {
        has_fatal = true;
        break;
      }
    }
    if (has_fatal) continue;
    const uint32_t root_id = static_cast<uint32_t>(prog.code.size() - 1U);
    const Inst& root = prog.code[root_id];

    uint32_t pred_id = 0;
    DiscriminantDispatchArm arm;
    arm.agg_index = cand.agg_index;
    arm.agg_kind = cand.agg_kind;
    if (cand.agg_kind == ConditionalAggKind::kCountIf) {
      if (root.kind == Kind::kUnary && root.unary == UnaryOperation::kIsTrue &&
          LambScalar::Predicate(prog.code[root.lhs])) {
        pred_id = root.lhs;
      } else if (LambScalar::Predicate(root)) {
        pred_id = root_id;
      } else {
        continue;
      }
      arm.is_count_one = true;
      arm.zero_on_false = true;
      arm.empty_is_zero = true;
    } else if (cand.agg_kind == ConditionalAggKind::kSum &&
               root.kind == Kind::kUnary &&
               root.unary == UnaryOperation::kIsTrue &&
               root.type == ValueType::kInt64 &&
               LambScalar::Predicate(prog.code[root.lhs])) {
      // Matches `rewrite.cpp` fold of `CASE WHEN p THEN 1 ELSE 0 END`.
      pred_id = root.lhs;
      arm.is_count_one = true;
      arm.zero_on_false = true;
      arm.empty_is_zero = false;
    } else {
      if (LambScalar::Predicate(root) || root.kind != Kind::kSelect) continue;
      pred_id = root.lhs;
      if (!LambScalar::Predicate(prog.code[pred_id])) continue;
      const uint32_t then_id = prog.SelectThen(root_id);
      const uint32_t else_id = prog.SelectElse(root_id);
      bool else_is_zero = false;
      if (!ReadZeroOrNullElse(prog, else_id, cand.frame_literals,
                              &else_is_zero)) {
        continue;
      }
      int64_t then_imm = 0;
      const bool then_is_one =
          ReadInt64LiteralLeaf(prog, then_id, cand.frame_literals, &then_imm) &&
          then_imm == 1;
      if (then_is_one) {
        if (cand.agg_kind == ConditionalAggKind::kCount) {
          // COUNT(CASE WHEN p THEN 1 ELSE 0 END) counts 0s too.
          if (else_is_zero) continue;
          arm.is_count_one = true;
          arm.zero_on_false = true;
          arm.empty_is_zero = true;
        } else {
          arm.is_count_one = true;
          arm.zero_on_false = else_is_zero;
          arm.empty_is_zero = false;
        }
      } else {
        if (cand.agg_kind == ConditionalAggKind::kCount) continue;
        const Inst& then_inst = prog.code[then_id];
        if ((then_inst.type != ValueType::kInt64 &&
             then_inst.type != ValueType::kDouble) ||
            LambScalar::Predicate(then_inst)) {
          continue;
        }
        const StageOptResult analysis = AnalyzeLambScalar(prog);
        if (then_id >= analysis.facts.size() ||
            analysis.facts[then_id].error_state != ErrorState::kNever) {
          continue;
        }
        arm.value_id = then_id;
        arm.has_value_expr = true;
        arm.is_count_one = false;
        arm.zero_on_false = else_is_zero;
        arm.empty_is_zero = false;
      }
    }

    size_t disc_col = 0;
    ValueType disc_type = ValueType::kNull;
    if (!ExtractDiscriminantPredicate(prog, meta, pred_id, cand, &disc_col,
                                      &disc_type, &arm.keys)) {
      continue;
    }
    auto [it, inserted] = by_col.try_emplace(disc_col);
    if (inserted) group_order.push_back(disc_col);
    it->second.push_back(ExtractedArm{
        .disc_col = disc_col,
        .disc_type = disc_type,
        .disc_is_unsigned =
            cand.disc_is_unsigned && disc_type == ValueType::kInt64,
        .collation = disc_type == ValueType::kVarChar ? cand.collation
                                                      : Collation::kNone,
        .arm = std::move(arm),
    });
  }

  std::vector<DiscriminantDispatchGroup> groups;
  for (const size_t col : group_order) {
    auto& bucket = by_col[col];
    if (bucket.size() < 2 || bucket.size() > kMaxDiscriminantArms) continue;
    const ValueType disc_type = bucket[0].disc_type;
    const bool disc_unsigned = bucket[0].disc_is_unsigned;
    const Collation coll = bucket[0].collation;
    bool valid = true;
    size_t total_keys = 0;
    std::unordered_set<size_t> seen_aggs;
    seen_aggs.reserve(bucket.size());
    for (const auto& entry : bucket) {
      if (entry.disc_type != disc_type ||
          entry.disc_is_unsigned != disc_unsigned || entry.collation != coll ||
          !seen_aggs.insert(entry.arm.agg_index).second) {
        valid = false;
        break;
      }
      total_keys += entry.arm.keys.size();
      if (total_keys > kMaxTotalDiscriminantKeys) {
        valid = false;
        break;
      }
    }
    if (!valid) continue;

    // Verify mutual exclusivity across all arms under exact `coll`.
    std::unordered_set<DiscriminantDispatchKey, DiscriminantKeyHash,
                       DiscriminantKeyEqual>
        seen_keys(total_keys, DiscriminantKeyHash{coll},
                  DiscriminantKeyEqual{coll});
    for (const auto& entry : bucket) {
      for (const auto& k : entry.arm.keys) {
        if (!seen_keys.insert(k).second) {
          valid = false;
          break;
        }
      }
      if (!valid) break;
    }
    if (!valid) continue;

    DiscriminantDispatchGroup g;
    g.disc_column = col;
    g.disc_type = disc_type;
    g.disc_is_unsigned = disc_unsigned;
    g.collation = coll;
    g.arms.reserve(bucket.size());
    for (auto& entry : bucket) {
      g.arms.push_back(std::move(entry.arm));
    }
    groups.push_back(std::move(g));
  }
  return groups;
}

void BuildDiscriminantDictLut(const DiscriminantDispatchGroup& group,
                              std::span<const Value> dict_values,
                              std::span<int16_t> out_lut) noexcept {
  std::ranges::fill(out_lut, int16_t{-1});
  const size_t n_out = std::min(dict_values.size(), out_lut.size());
  if (n_out == 0 || group.arms.empty() ||
      group.arms.size() > kMaxDiscriminantArms ||
      !IsSupportedDiscriminantType(group.disc_type)) {
    return;
  }
  size_t total_keys = 0;
  for (const auto& arm : group.arms) {
    total_keys += arm.keys.size();
  }
  if (total_keys == 0) return;

  const bool ci = group.collation == Collation::kCaseInsensitive;
  auto lookup_linear = [&](const Value& v) noexcept -> int16_t {
    if (group.disc_type == ValueType::kVarChar) {
      DiscriminantDispatchKey dummy;
      if (!MatchDiscriminantValueFromDict(group, v, &dummy)) return -1;
      const std::string_view sv = v.AsStringView();
      for (size_t ai = 0; ai < group.arms.size(); ++ai) {
        for (const auto& k : group.arms[ai].keys) {
          if (k.type == ValueType::kVarChar &&
              CompareFoldedVarChar(sv, ci, k.str_val, ci) == 0) {
            return static_cast<int16_t>(ai);
          }
        }
      }
      return -1;
    }
    DiscriminantDispatchKey q;
    if (!MatchDiscriminantValueFromDict(group, v, &q)) return -1;
    for (size_t ai = 0; ai < group.arms.size(); ++ai) {
      for (const auto& k : group.arms[ai].keys) {
        if (DiscriminantKeysEqual(q, k, group.collation)) {
          return static_cast<int16_t>(ai);
        }
      }
    }
    return -1;
  };

  if (total_keys <= 32) {
    for (size_t i = 0; i < n_out; ++i) {
      out_lut[i] = lookup_linear(dict_values[i]);
    }
    return;
  }

  try {
    if (group.disc_type == ValueType::kVarChar) {
      struct SvHash {
        bool ci{false};
        [[nodiscard]] size_t operator()(std::string_view s) const noexcept {
          return ci ? HashFoldedForCollation(s)
                    : std::hash<std::string_view>{}(s);
        }
      };
      struct SvEq {
        bool ci{false};
        [[nodiscard]] bool operator()(std::string_view a,
                                      std::string_view b) const noexcept {
          return CompareFoldedVarChar(a, ci, b, ci) == 0;
        }
      };
      std::unordered_map<std::string_view, int16_t, SvHash, SvEq> map(
          total_keys, SvHash{ci}, SvEq{ci});
      for (size_t ai = 0; ai < group.arms.size(); ++ai) {
        for (const auto& k : group.arms[ai].keys) {
          if (k.type != ValueType::kVarChar) continue;
          if (!map.emplace(k.str_val, static_cast<int16_t>(ai)).second) {
            std::ranges::fill(out_lut, int16_t{-1});
            return;
          }
        }
      }
      DiscriminantDispatchKey dummy;
      for (size_t i = 0; i < n_out; ++i) {
        if (!MatchDiscriminantValueFromDict(group, dict_values[i], &dummy)) {
          continue;
        }
        const auto it = map.find(dict_values[i].AsStringView());
        if (it != map.end()) out_lut[i] = it->second;
      }
      return;
    }
    std::unordered_map<int64_t, int16_t> map;
    map.reserve(total_keys);
    for (size_t ai = 0; ai < group.arms.size(); ++ai) {
      for (const auto& k : group.arms[ai].keys) {
        if (k.type != group.disc_type ||
            k.is_unsigned != group.disc_is_unsigned) {
          continue;
        }
        if (!map.emplace(k.int_val, static_cast<int16_t>(ai)).second) {
          std::ranges::fill(out_lut, int16_t{-1});
          return;
        }
      }
    }
    DiscriminantDispatchKey q;
    for (size_t i = 0; i < n_out; ++i) {
      if (!MatchDiscriminantValueFromDict(group, dict_values[i], &q)) continue;
      const auto it = map.find(q.int_val);
      if (it != map.end()) out_lut[i] = it->second;
    }
  } catch (...) {
    // Zero-allocation fallback so OOM never caches an all-`-1` LUT.
    for (size_t i = 0; i < n_out; ++i) {
      out_lut[i] = lookup_linear(dict_values[i]);
    }
  }
}

uint32_t ComputeCacheAwareTileRows(const TileSizingOptions& options) noexcept {
  static_assert(TileSizingOptions::kMaxNarrowTileRows == kDefaultVectorSize);
  static_assert(TileSizingOptions::kMaxNarrowTileRows ==
                ExactF64Sum::Layout::carry);
  constexpr std::array<uint32_t, 7> kCandidates = {64,   128,  256, 512,
                                                   1024, 2048, 4096};
  const uint32_t max_tile =
      (options.has_k5b_window || !options.allow_wide_tiles)
          ? TileSizingOptions::kMaxNarrowTileRows
          : TileSizingOptions::kMaxWideTileRows;
  const size_t dop = std::max<size_t>(options.dop, 1);
  const size_t bpr = std::max<size_t>(options.bytes_per_row, 1);
  size_t budget = options.l2_per_core_bytes;
  if (options.grant_bytes > 0) {
    budget = std::min(budget, std::max<size_t>(options.grant_bytes / dop, 1));
  }
  const size_t usable =
      budget > options.state_bytes ? (budget - options.state_bytes) / 2 : 0;
  const size_t max_rows = usable / bpr;
  uint32_t chosen = TileSizingOptions::kTileAlignRows;
  for (const uint32_t cand : kCandidates) {
    if (cand > max_tile) break;
    if (static_cast<size_t>(cand) <= max_rows) chosen = cand;
  }
  return chosen;
}

namespace {

struct FrameCost {
  uint32_t gprs{0};
  uint32_t vecs{0};
  uint32_t icache_bytes{0};
  size_t input_cols{0};
  size_t row_bytes{0};  // L5a: distinct input columns + output roots.
  bool heavy{false};
  bool external{false};
  bool may_error{false};
};

// Cut 3 (Opaque / Call Escape Fission): classifies each output root of a
// projection `LambScalar` (up to 64 roots) as pure SIMD-eligible vs opaque
// call-escape (`REGEXP_CONTAINS`, non-SIMD builtins, arena/fatal ops, or
// escaping slice/numeric outputs) so a single opaque root never drags
// surrounding pure columns or filters into scalar Tier B.
[[nodiscard]] std::pair<uint64_t, uint64_t> ClassifyProjectCallEscapeRoots(
    const LambScalar& proj) {
  const size_t nr = proj.outputs.empty() ? 1U : proj.outputs.size();
  const size_t n = proj.code.size();
  if (n == 0 || nr == 0 || nr > 64U) return {0ULL, 0ULL};
  using SF = ScalarFunctionId;
  using VT = ValueType;
  auto is_simd_builtin = [&](size_t idx) noexcept -> bool {
    const Inst& inst = proj.code[idx];
    const SF b = inst.builtin;
    if (inst.arity == 1U && inst.lhs < n) {
      const VT st = proj.code[inst.lhs].type;
      if (!LambScalar::SliceInput(inst.type) && LambScalar::ByteLength(b, st)) {
        return true;
      }
      if (LambScalar::SliceInput(inst.type) &&
          (b == SF::kLower || b == SF::kUpper)) {
        return true;
      }
      if ((b == SF::kRound || b == SF::kFloor || b == SF::kCeil ||
           b == SF::kCeiling || b == SF::kTrunc || b == SF::kTruncate ||
           b == SF::kSqrt || b == SF::kBitCount || b == SF::kAbs ||
           b == SF::kSign || b == SF::kIsInf || b == SF::kIsNan ||
           b == SF::kSafeNegate || b == SF::kUnixDate ||
           b == SF::kDateFromUnixDate || b == SF::kExtractYear ||
           b == SF::kExtractMonth || b == SF::kExtractDay ||
           b == SF::kExtractDayofweek || b == SF::kExtractDayofyear ||
           b == SF::kExtractQuarter || b == SF::kExtractHour ||
           b == SF::kExtractMinute || b == SF::kExtractSecond ||
           b == SF::kExtractMillisecond || b == SF::kExtractMicrosecond)) {
        return true;
      }
    }
    if ((b == SF::kGreatest || b == SF::kLeast) && inst.arity >= 1U) {
      return true;
    }
    return b == SF::kIeeeDivide || b == SF::kDiv || b == SF::kMod ||
           b == SF::kSafeAdd || b == SF::kSafeSubtract ||
           b == SF::kSafeMultiply || b == SF::kSafeDivide ||
           b == SF::kInternalBitAnd || b == SF::kInternalBitOr ||
           b == SF::kInternalBitXor || b == SF::kInternalShiftLeft ||
           b == SF::kInternalShiftRight;
  };
  auto ok_fixed = [](VT t) noexcept {
    return t == VT::kInt64 || t == VT::kDate || t == VT::kTime ||
           t == VT::kDouble;
  };
  const auto meta = proj.Analyze();
  uint64_t pure_mask = 0ULL;
  uint64_t escape_mask = 0ULL;
  std::vector<uint8_t> seen(n, 0U);
  std::vector<uint32_t> stack;
  for (size_t ri = 0; ri < nr; ++ri) {
    const uint32_t rid =
        proj.outputs.empty() ? static_cast<uint32_t>(n - 1U) : proj.outputs[ri];
    if (rid >= n) {
      escape_mask |= (uint64_t{1} << ri);
      continue;
    }
    bool is_escape = !ok_fixed(proj.code[rid].type);
    if (!is_escape) {
      std::fill(seen.begin(), seen.end(), 0U);
      stack.clear();
      stack.push_back(rid);
      while (!stack.empty() && !is_escape) {
        const uint32_t cur = stack.back();
        stack.pop_back();
        if (seen[cur] != 0U) continue;
        seen[cur] = 1U;
        const Inst& inst = proj.code[cur];
        if (inst.kind == Kind::kCallBuiltin && !is_simd_builtin(cur)) {
          is_escape = true;
          break;
        }
        if (meta[cur].HasFatal() &&
            !(inst.kind == Kind::kCallBuiltin &&
              (inst.builtin == SF::kLower || inst.builtin == SF::kUpper)) &&
            inst.type != VT::kNumeric) {
          is_escape = true;
          break;
        }
        proj.ForEachOperand(cur, [&](uint32_t child, LambScalar::Mask) {
          if (child < n && seen[child] == 0U) stack.push_back(child);
        });
        if (const uint32_t m = proj.MaskOf(cur); m != LambScalar::kRootMask) {
          const uint32_t mid = m - 1U;
          if (mid < n && seen[mid] == 0U) stack.push_back(mid);
        }
      }
    }
    if (is_escape) {
      escape_mask |= (uint64_t{1} << ri);
    } else {
      pure_mask |= (uint64_t{1} << ri);
    }
  }
  return {pure_mask, escape_mask};
}

// Cut 6 (`L19` register-pressure vertical slicing): target L1/2 (16 KiB)
// clamped to a 64-row multiple in `[64, 256]` so vertically sliced wide
// projections reuse input columns hot in L1 without `llvm.licm.disable`.
[[nodiscard]] uint32_t ComputeL1VerticalTileRows(
    size_t bytes_per_row) noexcept {
  constexpr size_t kL1HalfBytes = size_t{16} << 10;
  const size_t bpr = std::max<size_t>(bytes_per_row, 16U);
  const size_t max_rows = kL1HalfBytes / bpr;
  if (max_rows >= 256U) return 256U;
  if (max_rows >= 128U) return 128U;
  return 64U;
}

// L5a: bytes one row of `frame` touches. A column costs its value plus one byte
// for its NULL state; an input slot read by several instructions counts once.
// A filter's output cell stands for its selection-vector entry.
[[nodiscard]] size_t EstimateFrameRowBytes(const LambScalar& frame) {
  auto width = [](ValueType t) noexcept -> size_t {
    if (t == ValueType::kNumeric) return sizeof(Value) + 1U;
    if (LambScalar::SliceInput(t)) return sizeof(StringSlice) + 1U;
    return sizeof(int64_t) + 1U;
  };
  std::vector<uint8_t> seen(frame.num_inputs, 0U);
  size_t bytes = 0;
  for (const Inst& inst : frame.code) {
    if (inst.kind != Kind::kInput || inst.lhs >= seen.size()) continue;
    if (std::exchange(seen[inst.lhs], uint8_t{1}) == 0U)
      bytes += width(inst.type);
  }
  if (frame.outputs.empty()) return bytes + width(frame.code.back().type);
  for (const uint32_t r : frame.outputs) bytes += width(frame.code[r].type);
  return bytes;
}

[[nodiscard]] FrameCost EstimateFrameCost(const LambScalar* frame,
                                          const StageInputGuards& guards,
                                          ErrorRegime regime,
                                          const StageOptResult* precomputed) {
  FrameCost cost;
  if (frame == nullptr || !frame->Valid()) return cost;
  cost.external = !frame->CanSinkErrors();
  cost.may_error = precomputed != nullptr
                       ? !precomputed->all_unchecked
                       : !ProveOverflowFree(*frame, guards, regime);
  cost.input_cols = frame->num_inputs;
  cost.row_bytes = EstimateFrameRowBytes(*frame);
  const size_t n = frame->code.size();
  std::vector<size_t> last_use(n, 0);
  for (size_t i = 0; i < n; ++i) {
    last_use[i] = i;
    frame->ForEachOperand(
        static_cast<uint32_t>(i),
        [&](uint32_t child, LambScalar::Mask) { last_use[child] = i; });
  }
  if (frame->outputs.empty()) {
    last_use[n - 1] = n;
  } else {
    for (const uint32_t r : frame->outputs) last_use[r] = n;
  }
  std::vector<uint32_t> expire_gpr(n + 1, 0);
  std::vector<uint32_t> expire_vec(n + 1, 0);
  for (size_t k = 0; k < n; ++k) {
    if (frame->code[k].kind == Kind::kDerivedFrame) continue;
    if (frame->code[k].type == ValueType::kDouble)
      ++expire_vec[last_use[k]];
    else
      ++expire_gpr[last_use[k]];
  }
  uint32_t live_gpr = 0;
  uint32_t live_vec = 0;
  uint32_t peak_gpr = 0;
  uint32_t peak_vec = 0;
  uint32_t bytes = 0;
  for (size_t i = 0; i < n; ++i) {
    const Inst& inst = frame->code[i];
    if (inst.kind == Kind::kDerivedFrame) continue;
    const bool is_vec = inst.type == ValueType::kDouble;
    if (is_vec) {
      peak_vec = std::max(peak_vec, ++live_vec);
    } else {
      peak_gpr = std::max(peak_gpr, ++live_gpr);
    }
    if (inst.kind == Kind::kInput || LambScalar::IsLiteralLeaf(inst.kind)) {
      bytes += 8;
    } else if (inst.kind == Kind::kCallBuiltin) {
      const bool inl = frame->IsInlineBuiltin(i);
      bytes += inl ? 48 : 96;
      if (!inl) cost.heavy = true;
    } else if (inst.kind == Kind::kBinary &&
               (inst.op == BinaryOperation::kDivide ||
                inst.op == BinaryOperation::kModulo ||
                LambScalar::IsLike(inst.op))) {
      bytes += 64;
      cost.heavy = true;
    } else if (inst.kind == Kind::kInSet || inst.type == ValueType::kNumeric ||
               LambScalar::SliceInput(inst.type)) {
      bytes += 64;
      cost.heavy = true;
    } else {
      bytes += 16;
    }
    live_vec -= expire_vec[i];
    live_gpr -= expire_gpr[i];
  }
  if (n >= 12) cost.heavy = true;
  cost.gprs = peak_gpr;
  cost.vecs = peak_vec;
  cost.icache_bytes = bytes;
  return cost;
}

}  // namespace

void PlanStageRegions(StageProgram& stage,
                      std::span<const LambScalar* const> frames,
                      const StagePlanOptions& options) {
  if (stage.rof_planned || !stage.Valid()) return;
  const size_t n = stage.ops.size();

  auto hint_at = [&](size_t idx) -> StageOpPlanHint {
    return idx < options.op_hints.size() ? options.op_hints[idx]
                                         : StageOpPlanHint{};
  };
  auto frame_at = [&](const StageProgram::Op& op) -> const LambScalar* {
    if (op.kind != StageProgram::OpKind::kFilter &&
        op.kind != StageProgram::OpKind::kProject)
      return nullptr;
    return op.scalar_id < frames.size() ? frames[op.scalar_id] : nullptr;
  };

  std::vector<FrameCost> costs(n);
  std::vector<uint64_t> proj_pure_masks(n, 0ULL);
  std::vector<uint64_t> proj_escape_masks(n, 0ULL);
  for (size_t i = 0; i < n; ++i) {
    const StageProgram::Op& op = stage.ops[i];
    if (StageProgram::FamilyOf(op.kind) == StageProgram::OpFamily::kCall) {
      costs[i].external = true;
      costs[i].may_error = true;
      costs[i].heavy = true;
      costs[i].icache_bytes += 96;
    } else if (op.kind == StageProgram::OpKind::kRfInsert ||
               op.kind == StageProgram::OpKind::kHtInsertBuild ||
               op.kind == StageProgram::OpKind::kHtUpsertHit ||
               op.kind == StageProgram::OpKind::kAggUpdate ||
               op.kind == StageProgram::OpKind::kTopnOffer ||
               op.kind == StageProgram::OpKind::kSwcScatter) {
      costs[i].external = true;
      costs[i].icache_bytes += 64;
    } else {
      const LambScalar* frame = frame_at(op);
      const StageOptResult* precomputed =
          (frame != nullptr && op.scalar_id < options.frame_analyses.size())
              ? &options.frame_analyses[op.scalar_id]
              : nullptr;
      costs[i] =
          EstimateFrameCost(frame, options.guards, op.regime, precomputed);
      if (op.kind == StageProgram::OpKind::kProject && frame != nullptr) {
        const auto [pm, em] = ClassifyProjectCallEscapeRoots(*frame);
        proj_pure_masks[i] = pm;
        proj_escape_masks[i] = em;
        // Cut 3: a mixed pure + opaque multi-root projection keeps its pure
        // SIMD roots fusible with an upstream filter and isolates the opaque
        // roots into a trailing CallEscape region instead of forcing the whole
        // projection to scalar.
        if (pm != 0ULL && em != 0ULL) {
          costs[i].external = false;
        }
      }
    }
    const StageOpPlanHint h = hint_at(i);
    costs[i].gprs += h.extra_live_gprs;
    costs[i].vecs += h.extra_live_vecs;
    costs[i].icache_bytes += h.extra_icache_bytes;
    costs[i].heavy = costs[i].heavy || h.heavy_compute;
    costs[i].external = costs[i].external || h.has_irreversible_state;
  }

  const bool can_sink_stage = stage.CanSinkErrors();
  std::vector<StageProgram::KernelRegion> regions;
  uint32_t reg_begin = 0;
  StageProgram::CutReason reg_entry = StageProgram::CutReason::kNone;
  bool reg_has_compute = false;
  bool reg_may_error = false;
  bool reg_uses_k5b = false;
  bool reg_seen_filter_or_project = false;
  bool reg_in_external_project = false;
  bool reg_has_wide_multiroot = false;
  bool prev_was_filter = false;
  uint64_t reg_root_mask = 0ULL;
  uint64_t reg_escape_root_mask = 0ULL;
  uint64_t pending_split_escape_mask = 0ULL;
  size_t reg_state_bytes = 0;
  size_t reg_row_bytes = 0;
  size_t prev_filter_cols = 0;
  uint32_t reg_gprs = 0;
  uint32_t reg_vecs = 0;
  uint32_t reg_icache = 0;

  auto flush_region = [&](uint32_t end) {
    TileSizingOptions t_opts;
    t_opts.bytes_per_row = options.bytes_per_row != 0
                               ? options.bytes_per_row
                               : std::max<size_t>(reg_row_bytes, 16U);
    t_opts.state_bytes = reg_state_bytes;
    t_opts.l2_per_core_bytes = options.l2_per_core_bytes;
    t_opts.dop = options.dop;
    t_opts.grant_bytes = options.grant_bytes;
    t_opts.has_k5b_window = reg_uses_k5b;
    t_opts.allow_wide_tiles = options.allow_wide_tiles;
    uint32_t tile_rows = ComputeCacheAwareTileRows(t_opts);
    // Cut 6 (L19): clamp wide multi-root projection regions that exceed live
    // register pressure to L1-tile-sized [64..256]-row vertical slices.
    if (reg_has_wide_multiroot &&
        (reg_gprs > options.max_live_gprs || reg_vecs > options.max_live_vecs ||
         std::popcount(reg_root_mask) >= 5)) {
      tile_rows =
          std::min(tile_rows, ComputeL1VerticalTileRows(t_opts.bytes_per_row));
    }
    regions.push_back(StageProgram::KernelRegion{
        .op_begin = reg_begin,
        .op_end = end,
        .domain_in = stage.ops[reg_begin].domain_in,
        .domain_out = stage.ops[end - 1].domain_out,
        .tile_rows = tile_rows,
        .entry_cut = reg_entry,
        .uses_k5b_window = reg_uses_k5b,
        .root_mask = reg_root_mask,
        .escape_root_mask = reg_escape_root_mask,
    });
  };

  for (size_t i = 0; i < n; ++i) {
    const StageProgram::Op& op = stage.ops[i];
    const StageOpPlanHint h = hint_at(i);
    const FrameCost& c = costs[i];
    const StageProgram::OpFamily fam = StageProgram::FamilyOf(op.kind);
    const bool is_compute = fam != StageProgram::OpFamily::kScanCol &&
                            fam != StageProgram::OpFamily::kConst &&
                            fam != StageProgram::OpFamily::kBarrier;

    // Never emit scan-only leading regions or split off the trailing barrier.
    if (reg_has_compute && is_compute) {
      using enum StageProgram::CutReason;
      StageProgram::CutReason cut = kNone;
      const DomainKind out_kind = stage.domains[op.domain_out].kind;
      // Cut 1: SIMD sequential -> random-access state exceeding L2 per core.
      if (h.random_state_bytes > options.l2_per_core_bytes) {
        cut = kRandomAccess;
      }
      // Cut 2: sharp selectivity drop (0.02 <= sigma < 0.25) with heavy or
      // wide downstream work. Ultra-low sigma (< 0.02) stays fused for L10
      // Word64 skip.
      if (cut == kNone && prev_was_filter &&
          options.filter_selectivity.has_value()) {
        const double sigma = options.filter_selectivity->value;
        if (std::isfinite(sigma) &&
            sigma >= StagePlanOptions::kSelectivityCutLow &&
            sigma < StagePlanOptions::kSelectivityCutHigh) {
          bool downstream_heavy = c.heavy;
          size_t extra_cols = h.extra_input_cols;
          if (stage.input_cols.size() > prev_filter_cols) {
            extra_cols = std::max(extra_cols,
                                  stage.input_cols.size() - prev_filter_cols);
          }
          for (size_t j = i; j < n; ++j) {
            if (stage.ops[j].kind != StageProgram::OpKind::kProject) continue;
            downstream_heavy = downstream_heavy || costs[j].heavy;
            if (costs[j].input_cols > prev_filter_cols) {
              extra_cols =
                  std::max(extra_cols, costs[j].input_cols - prev_filter_cols);
            }
          }
          if (downstream_heavy || extra_cols >= 2) cut = kSelectivityDrop;
        }
      }
      // Cut 3a: 1:N expansion / non-scalar domain transition.
      if (cut == kNone && (h.expands_rows || !CanFuseScalarDomain(out_kind))) {
        cut = kExpand;
      }
      // Cut 3b (Opaque / Call Escape Fission): split trailing kCallTile /
      // kCallRow ops of a mixed pure+opaque multi-root projection into a
      // dedicated CallEscape region so pure SIMD roots stay in Region 0.
      if (cut == kNone && pending_split_escape_mask != 0ULL &&
          (op.kind == StageProgram::OpKind::kCallTile ||
           op.kind == StageProgram::OpKind::kCallRow)) {
        cut = kExternalOrBarrier;
      }
      // Cut 4: external/arena call or irreversible sink after a may-error op,
      // or a non-sinkable barrier crossing into a projection. Keep each frame's
      // kCallTile ops grouped with their owning op: `[kCallTile..., kFilter]`
      // before any filter/project, and `[kProject, kCallTile...]` after an
      // all-external projection.
      const bool same_filter_call_tile =
          !reg_seen_filter_or_project &&
          (op.kind == StageProgram::OpKind::kCallTile ||
           op.kind == StageProgram::OpKind::kFilter);
      const bool same_project_call_tile =
          op.kind == StageProgram::OpKind::kCallTile && reg_in_external_project;
      const bool same_frame_call_tile =
          same_filter_call_tile || same_project_call_tile;
      const bool mixed_project = op.kind == StageProgram::OpKind::kProject &&
                                 proj_pure_masks[i] != 0ULL &&
                                 proj_escape_masks[i] != 0ULL;
      if (cut == kNone && reg_may_error && !same_frame_call_tile &&
          !mixed_project &&
          (c.external ||
           (!can_sink_stage && op.kind == StageProgram::OpKind::kProject))) {
        cut = kExternalOrBarrier;
      }
      // Cut 5: register or instruction-cache pressure.
      if (cut == kNone &&
          (reg_gprs + c.gprs > options.max_live_gprs ||
           reg_vecs + c.vecs > options.max_live_vecs ||
           reg_icache + c.icache_bytes > options.max_icache_bytes)) {
        cut = kRegisterOrIcachePressure;
      }
      // Cut 6: Wave D L11 hit/miss split hook.
      if (cut == kNone && h.splits_hit_miss) {
        cut = kHitMiss;
      }

      if (cut != kNone) {
        flush_region(static_cast<uint32_t>(i));
        reg_begin = static_cast<uint32_t>(i);
        reg_entry = cut;
        reg_has_compute = false;
        reg_may_error = false;
        reg_uses_k5b = false;
        reg_seen_filter_or_project = false;
        reg_in_external_project = false;
        reg_has_wide_multiroot = false;
        prev_was_filter = false;
        reg_root_mask = 0ULL;
        reg_escape_root_mask = 0ULL;
        reg_state_bytes = 0;
        reg_row_bytes = 0;
        prev_filter_cols = 0;
        reg_gprs = 0;
        reg_vecs = 0;
        reg_icache = 0;
        if (pending_split_escape_mask != 0ULL &&
            (op.kind == StageProgram::OpKind::kCallTile ||
             op.kind == StageProgram::OpKind::kCallRow)) {
          reg_escape_root_mask = pending_split_escape_mask;
          pending_split_escape_mask = 0ULL;
          reg_in_external_project = true;
        }
      }
    }

    if (is_compute) {
      reg_has_compute = true;
      reg_may_error = reg_may_error || c.may_error;
      reg_uses_k5b = reg_uses_k5b || h.uses_k5b_window;
      reg_state_bytes += h.random_state_bytes;
      reg_row_bytes += c.row_bytes + h.extra_input_cols * sizeof(int64_t);
      reg_gprs += c.gprs;
      reg_vecs += c.vecs;
      reg_icache += c.icache_bytes;
      prev_was_filter = op.kind == StageProgram::OpKind::kFilter;
      if (prev_was_filter) prev_filter_cols = c.input_cols;
      if (op.kind == StageProgram::OpKind::kFilter) {
        reg_seen_filter_or_project = true;
        reg_in_external_project = false;
      } else if (op.kind == StageProgram::OpKind::kProject) {
        reg_seen_filter_or_project = true;
        const uint64_t pm = proj_pure_masks[i];
        const uint64_t em = proj_escape_masks[i];
        if (pm != 0ULL && em != 0ULL) {
          reg_root_mask = pm;
          // Check whether a trailing kCallTile/kCallRow op follows before
          // kErrorBarrier so it can open an isolated CallEscape region.
          const bool has_trailing_call =
              (i + 1U < n) &&
              (stage.ops[i + 1U].kind == StageProgram::OpKind::kCallTile ||
               stage.ops[i + 1U].kind == StageProgram::OpKind::kCallRow);
          if (has_trailing_call) {
            pending_split_escape_mask = em;
          } else {
            reg_escape_root_mask = em;
          }
          reg_in_external_project = false;
          if (std::popcount(pm) >= 2) reg_has_wide_multiroot = true;
        } else if (em != 0ULL) {
          reg_escape_root_mask = em;
          reg_in_external_project = c.external;
        } else {
          if (pm != 0ULL) reg_root_mask = pm;
          reg_in_external_project = c.external;
          if (op.aux >= 2U) reg_has_wide_multiroot = true;
        }
      }
    }
  }
  flush_region(static_cast<uint32_t>(n));
  stage.regions = std::move(regions);
  stage.rof_planned = true;
}

bool CanFuseStageEdge(const FusionNodeDesc& producer,
                      const FusionNodeDesc& consumer) noexcept {
  const bool consumer_ok =
      (consumer.scalar_eligible && CanFuseScalarDomain(consumer.domain_kind)) ||
      (consumer.terminal_reduce_sink &&
       consumer.domain_kind == DomainKind::kGroup);
  const bool fanout_ok =
      producer.user_count == 1 ||
      (producer.allow_multi_consumer && producer.user_count >= 2);
  return producer.scalar_eligible &&
         CanFuseScalarDomain(producer.domain_kind) && consumer_ok &&
         (!producer.shared_cte || producer.allow_multi_consumer) &&
         !consumer.shared_cte && !producer.has_regions &&
         !consumer.has_regions && fanout_ok && consumer.covers_input;
}

std::vector<FusionSpan> PlanMaximalFusion(
    std::span<const FusionNodeDesc> nodes) {
  const size_t n = nodes.size();
  std::vector<uint32_t> span_begin(n, FusionNodeDesc::kNoProducer);
  std::vector<uint32_t> span_len(n, 0);
  std::vector<uint8_t> extended(n, 0);

  for (size_t i = 0; i < n; ++i) {
    const bool is_scalar =
        nodes[i].scalar_eligible && CanFuseScalarDomain(nodes[i].domain_kind);
    const bool is_terminal_reduce = nodes[i].terminal_reduce_sink &&
                                    nodes[i].domain_kind == DomainKind::kGroup;
    if (!is_scalar && !is_terminal_reduce) continue;
    const uint32_t p = nodes[i].producer;
    if (p < i && CanFuseStageEdge(nodes[p], nodes[i])) {
      span_begin[i] =
          span_begin[p] != FusionNodeDesc::kNoProducer ? span_begin[p] : p;
      span_len[i] = span_len[p] + 1U;
      extended[p] = 1;
    } else if (is_scalar) {
      span_begin[i] = static_cast<uint32_t>(i);
      span_len[i] = 1;
    }
  }

  std::vector<FusionSpan> spans;
  for (size_t i = 0; i < n; ++i) {
    if (extended[i] == 0 && span_len[i] >= 2) {
      spans.push_back(
          FusionSpan{span_begin[i], static_cast<uint32_t>(i), span_len[i]});
    }
  }
  return spans;
}

std::vector<FanoutGroup> PlanMultiConsumerFanout(
    std::span<const FusionNodeDesc> nodes) {
  const size_t n = nodes.size();
  std::vector<std::vector<uint32_t>> by_producer(n);
  for (size_t i = 0; i < n; ++i) {
    const uint32_t p = nodes[i].producer;
    if (p >= i) continue;
    const auto& prod = nodes[p];
    const auto& cons = nodes[i];
    if (!prod.allow_multi_consumer) continue;
    if (CanFuseStageEdge(prod, cons)) {
      by_producer[p].push_back(static_cast<uint32_t>(i));
    }
  }
  std::vector<FanoutGroup> groups;
  for (size_t p = 0; p < n; ++p) {
    if (by_producer[p].size() >= 2) {
      groups.push_back(FanoutGroup{.producer = static_cast<uint32_t>(p),
                                   .consumers = std::move(by_producer[p])});
    }
  }
  return groups;
}

namespace {

// O(N) forward topological tables for S1/S2 so shared diamond DAGs never
// trigger exponential recursion.
[[nodiscard]] std::vector<uint8_t> ComputePureCommutableTable(
    const LambScalar& program, std::span<const InstMeta> meta,
    uint32_t root_mask) {
  const size_t n = program.code.size();
  std::vector<uint8_t> pure(n, 0);
  for (size_t i = 0; i < n; ++i) {
    if (program.MaskOf(i) != root_mask || meta[i].MayError() ||
        meta[i].HasFatal()) {
      continue;
    }
    uint8_t ok = 1;
    program.ForEachOperand(static_cast<uint32_t>(i),
                           [&](uint32_t child, LambScalar::Mask) {
                             ok = static_cast<uint8_t>(ok & pure[child]);
                           });
    pure[i] = ok;
  }
  return pure;
}

[[nodiscard]] std::vector<double> ComputeConjunctCostTable(
    const LambScalar& program) {
  constexpr double kMaxCost = 1e12;
  const size_t n = program.code.size();
  std::vector<double> costs(n, 0.0);
  for (size_t i = 0; i < n; ++i) {
    const Inst& inst = program.code[i];
    if (inst.kind == Kind::kInput) {
      costs[i] =
          LambScalar::SliceInput(inst.type) || inst.type == ValueType::kNumeric
              ? 8.0
              : 1.0;
      continue;
    }
    double cost = 1.0;
    if (inst.kind == Kind::kCallBuiltin) {
      cost = program.IsInlineBuiltin(i) ? 3.0 : 25.0;
    } else if (inst.kind == Kind::kInSet || inst.type == ValueType::kNumeric ||
               (inst.kind == Kind::kBinary &&
                LambScalar::SliceInput(program.code[inst.lhs].type))) {
      cost = 16.0;
    }
    program.ForEachOperand(static_cast<uint32_t>(i),
                           [&](uint32_t child, LambScalar::Mask) {
                             cost = std::min(kMaxCost, cost + costs[child]);
                           });
    costs[i] = cost;
  }
  return costs;
}

void CollectAndConjuncts(const LambScalar& program,
                         std::span<const uint8_t> pure, uint32_t root_id,
                         uint32_t root_mask, std::vector<uint32_t>& out) {
  std::vector<uint8_t> visited(program.code.size(), 0);
  std::vector<uint32_t> stack;
  stack.push_back(root_id);
  while (!stack.empty()) {
    const uint32_t id = stack.back();
    stack.pop_back();
    if (visited[id] != 0) continue;
    visited[id] = 1;
    const Inst& inst = program.code[id];
    if (inst.kind == Kind::kBinary && inst.op == BinaryOperation::kAnd &&
        program.MaskOf(id) == root_mask && pure[id] != 0) {
      // Push RHS first so LHS is emitted first (preserves original order).
      stack.push_back(inst.rhs);
      stack.push_back(inst.lhs);
      continue;
    }
    out.push_back(id);
  }
}

[[nodiscard]] std::vector<uint8_t> ComputeCheapFixedPredicateTable(
    const LambScalar& program, const StageOptResult& analysis) {
  const size_t n = program.code.size();
  std::vector<uint8_t> cheap(n, 0);
  for (size_t i = 0; i < n; ++i) {
    const Inst& inst = program.code[i];
    if (i >= analysis.facts.size() ||
        analysis.facts[i].error_state != ErrorState::kNever)
      continue;
    if (inst.kind == Kind::kCallBuiltin || inst.kind == Kind::kInSet ||
        inst.type == ValueType::kNumeric)
      continue;
    if (inst.kind == Kind::kBinary &&
        (LambScalar::SliceInput(program.code[inst.lhs].type) ||
         LambScalar::SliceInput(program.code[inst.rhs].type) ||
         program.code[inst.lhs].type == ValueType::kNumeric ||
         program.code[inst.rhs].type == ValueType::kNumeric))
      continue;
    uint8_t ok = 1;
    program.ForEachOperand(static_cast<uint32_t>(i),
                           [&](uint32_t child, LambScalar::Mask) {
                             ok = static_cast<uint8_t>(ok & cheap[child]);
                           });
    cheap[i] = ok;
  }
  return cheap;
}

}  // namespace

std::vector<uint32_t> PlanConjunctOrder(
    const LambScalar& program, uint32_t root_and_id,
    std::span<const Estimate<double>> stop_probs) {
  if (!program.Valid() || root_and_id >= program.code.size()) return {};
  const auto meta = program.Analyze();
  const uint32_t root_mask = program.MaskOf(root_and_id);
  const auto pure = ComputePureCommutableTable(program, meta, root_mask);
  std::vector<uint32_t> leaves;
  CollectAndConjuncts(program, pure, root_and_id, root_mask, leaves);
  if (leaves.size() <= 1) return leaves;
  // Reorder only when every conjunct is pure and G4-commutable.
  for (const uint32_t id : leaves) {
    if (pure[id] == 0) return leaves;
  }
  const auto costs = ComputeConjunctCostTable(program);
  struct Scored {
    uint32_t id{};
    double key{};
    size_t orig{};
  };
  std::vector<Scored> scored;
  scored.reserve(leaves.size());
  for (size_t i = 0; i < leaves.size(); ++i) {
    const double cost = costs[leaves[i]];
    const double p =
        (i < stop_probs.size() && std::isfinite(stop_probs[i].value))
            ? std::clamp(stop_probs[i].value, 0.0, 1.0)
            : 0.5;
    // P(stop) == 0 is forced to the tail (infinite cost-per-stop ratio).
    const double key =
        p <= 0.0 ? std::numeric_limits<double>::infinity() : (cost / p);
    scored.push_back(Scored{leaves[i], key, i});
  }
  std::stable_sort(scored.begin(), scored.end(),
                   [](const Scored& a, const Scored& b) {
                     if (a.key != b.key) return a.key < b.key;
                     return a.orig < b.orig;
                   });
  std::vector<uint32_t> ordered;
  ordered.reserve(scored.size());
  for (const Scored& s : scored) ordered.push_back(s.id);
  return ordered;
}

PredicateClusterPlan PlanPredicateClusters(const LambScalar& program,
                                           const StageOptResult& analysis) {
  PredicateClusterPlan plan;
  if (!program.Valid() || !program.outputs.empty()) return plan;
  const auto meta = program.Analyze();
  const auto root = static_cast<uint32_t>(program.code.size() - 1);
  const uint32_t root_mask = program.MaskOf(root);
  const auto pure = ComputePureCommutableTable(program, meta, root_mask);
  const auto cheap = ComputeCheapFixedPredicateTable(program, analysis);
  std::vector<uint32_t> leaves;
  CollectAndConjuncts(program, pure, root, root_mask, leaves);
  for (const uint32_t id : leaves) {
    if (cheap[id] != 0) {
      plan.cheap_simd_ids.push_back(id);
    } else {
      plan.gated_heavy_ids.push_back(id);
    }
  }
  plan.emit_empty_mask_check =
      !plan.cheap_simd_ids.empty() && !plan.gated_heavy_ids.empty();
  return plan;
}

MaskRepr ChooseMaskRepr(uint32_t tile_rows, double selectivity,
                        bool contiguous_run, bool weighted) noexcept {
  if (selectivity <= 0.0) return MaskRepr::kEmpty;
  if (selectivity >= 1.0) return MaskRepr::kAll;
  if (weighted) return MaskRepr::kRunWeighted;
  if (contiguous_run) return MaskRepr::kRange;
  if (selectivity < 0.05) {
    return tile_rows <= 65536U ? MaskRepr::kRowListU16 : MaskRepr::kRowListU32;
  }
  return MaskRepr::kBitmask;
}

std::vector<uint32_t> PlanStageHashReuse(
    const StageProgram& stage,
    std::span<const std::optional<HashEquivKey>> op_hash_keys) {
  std::vector<uint32_t> reuse(stage.ops.size(), HashEquivMap::kNoHashValue);
  if (op_hash_keys.size() != stage.ops.size()) return reuse;
  auto domain_descends_from = [&](uint32_t dom, uint32_t ancestor) noexcept {
    if (dom == ancestor) return true;
    for (size_t steps = 0; steps < stage.domains.size(); ++steps) {
      if (dom >= stage.domains.size()) return false;
      const uint32_t parent = stage.domains[dom].parent;
      if (parent == dom) return false;
      dom = parent;
      if (dom == ancestor) return true;
    }
    return false;
  };
  HashEquivMap map;
  for (size_t i = 0; i < stage.ops.size(); ++i) {
    const auto& op = stage.ops[i];
    if (op.kind != StageProgram::OpKind::kHtProbe &&
        op.kind != StageProgram::OpKind::kHash) {
      continue;
    }
    if (!op_hash_keys[i].has_value()) continue;
    const HashEquivKey& key = *op_hash_keys[i];
    const uint32_t existing = map.Lookup(key);
    if (existing != HashEquivMap::kNoHashValue) {
      if (domain_descends_from(op.domain_in, stage.ops[existing].domain_in)) {
        reuse[i] = existing;
      }
      continue;
    }
    (void)map.Record(key, static_cast<uint32_t>(i));
  }
  return reuse;
}

BranchStrategy ChooseBranchStrategy(bool has_volatile_or_corr,
                                    bool pure_and_light,
                                    double active_density) noexcept {
  if (has_volatile_or_corr) return BranchStrategy::kActiveMaskSplit;
  if (active_density < 0.05) return BranchStrategy::kSparseRowList;
  if (pure_and_light) return BranchStrategy::kTrapFreeSelect;
  return BranchStrategy::kMaskedBranch;
}

LoadStrategy ChooseLoadStrategy(bool is_flat_initialized_inbounds,
                                uint32_t elem_bytes,
                                double active_density) noexcept {
  if (!is_flat_initialized_inbounds) return LoadStrategy::kScalarIndexed;
  const double elems_per_line = static_cast<double>(
      std::max<uint32_t>(1U, 64U / std::max(1U, elem_bytes)));
  return (active_density * elems_per_line >= 1.5)
             ? LoadStrategy::kContiguousBulk
             : LoadStrategy::kGather;
}

// --- Wave E.1-codec: C1-C7 two-stage codec boundary, GCM hoist/sink, L14 ---

CodecDesc BindPaxCodecDesc(PaxChunk::Scheme scheme, ValueType type,
                           BlockVisibility visibility, bool is_unsigned,
                           bool has_null, uint8_t width_bits, uint8_t collation,
                           uint64_t dict_id, uint64_t dict_gen,
                           uint32_t dict_size, int64_t for_base,
                           int64_t for_step) noexcept {
  static_assert(kPaxSchemeCount == 11);
  CodecDesc d;
  d.source_kind = CodecSourceKind::kPax;
  d.pax_scheme = scheme;
  d.value_type = type;
  d.visibility = visibility;
  d.is_unsigned = is_unsigned;
  d.has_null = has_null;
  d.width_bits = width_bits;
  d.collation = collation;
  d.dict_id = dict_id;
  d.dict_gen = dict_gen;
  d.dict_size = dict_size;
  d.for_base = for_base;
  d.for_step = for_step;
  switch (scheme) {
    case PaxChunk::Scheme::kConst:
      d.canonical_repr = CanonicalRepr::kConst;
      break;
    case PaxChunk::Scheme::kRle:
      d.canonical_repr = CanonicalRepr::kRle;
      break;
    case PaxChunk::Scheme::kForBp:
      d.canonical_repr = CanonicalRepr::kForBitPack;
      break;
    case PaxChunk::Scheme::kDict:
    case PaxChunk::Scheme::kOpDict:
      d.canonical_repr = CanonicalRepr::kDictCodes;
      d.dict_kind = TlcsDictKind::kCompleteNarrow;
      break;
    case PaxChunk::Scheme::kPlain:
    case PaxChunk::Scheme::kDeltaFp:
    case PaxChunk::Scheme::kBitWeave:
    case PaxChunk::Scheme::kFsst:
    case PaxChunk::Scheme::kAlp:
    case PaxChunk::Scheme::kChimp128:
      d.canonical_repr = CanonicalRepr::kFlat;
      break;
  }
  return d;
}

CodecDesc BindTlcsCodecDesc(TlcsColumnEncoding encoding, TlcsDictKind dict_kind,
                            ValueType type, BlockVisibility visibility,
                            bool is_unsigned, bool has_null, uint8_t width_bits,
                            uint8_t collation, uint64_t dict_id,
                            uint64_t dict_gen, uint32_t dict_size,
                            int64_t for_base, int64_t for_step,
                            bool bytewise_equality) noexcept {
  CodecDesc d;
  d.source_kind = CodecSourceKind::kTlcs;
  d.tlcs_encoding = encoding;
  d.dict_kind = dict_kind;
  d.value_type = type;
  d.visibility = visibility;
  d.is_unsigned = is_unsigned;
  d.has_null = has_null;
  d.bytewise_equality = bytewise_equality;
  d.width_bits = width_bits;
  d.collation = collation;
  d.dict_id = dict_id;
  d.dict_gen = dict_gen;
  d.dict_size = dict_size;
  d.for_base = for_base;
  d.for_step = for_step;
  switch (encoding) {
    case TlcsColumnEncoding::kConstNull:
      d.canonical_repr = CanonicalRepr::kConst;
      break;
    case TlcsColumnEncoding::kNarrowDict:
    case TlcsColumnEncoding::kVarCharFrontDict:
      // kPartialFrozen carries non-dictionary exception rows: keep canonical
      // repr as kFlat so Stage 2 never drops exception rows silently.
      d.canonical_repr = dict_kind == TlcsDictKind::kCompleteNarrow
                             ? CanonicalRepr::kDictCodes
                             : CanonicalRepr::kFlat;
      break;
    case TlcsColumnEncoding::kFor:
    case TlcsColumnEncoding::kBitPackedFor:
      d.canonical_repr = CanonicalRepr::kForBitPack;
      break;
    case TlcsColumnEncoding::kRawDouble:
    case TlcsColumnEncoding::kVarChar:
    case TlcsColumnEncoding::kTemporalText:
    case TlcsColumnEncoding::kXorDouble:
    case TlcsColumnEncoding::kVarCharPhraseTable:
    case TlcsColumnEncoding::kZstdVarChar:
    case TlcsColumnEncoding::kZstdNumeric:
    case TlcsColumnEncoding::kPaxNativeNumeric:
    case TlcsColumnEncoding::kPaxNativeVarChar:
      d.canonical_repr = CanonicalRepr::kFlat;
      break;
  }
  return d;
}

bool CodecBoundaryValid(const CodecDesc& desc) noexcept {
  if (desc.value_type == ValueType::kNull &&
      desc.canonical_repr != CanonicalRepr::kConst) {
    return false;
  }
  if (desc.width_bits == 0 || desc.width_bits > 64) return false;
  if (desc.collation > 2) return false;
  if (desc.source_kind == CodecSourceKind::kPax) {
    if (static_cast<size_t>(desc.pax_scheme) >= kPaxSchemeCount) return false;
  } else {
    if (static_cast<uint8_t>(desc.tlcs_encoding) >
        static_cast<uint8_t>(TlcsColumnEncoding::kPaxNativeVarChar)) {
      return false;
    }
  }
  if (desc.canonical_repr == CanonicalRepr::kDictCodes &&
      (desc.dict_size == 0 ||
       desc.dict_kind != TlcsDictKind::kCompleteNarrow)) {
    return false;
  }
  if (desc.canonical_repr == CanonicalRepr::kForBitPack && desc.for_step <= 0) {
    return false;
  }
  return true;
}

namespace {

[[nodiscard]] ScopeHoistPlan PlanScopeHoistImpl(
    const LambScalar& program, std::span<const CodecDesc> input_codecs) {
  ScopeHoistPlan plan;
  if (!program.Valid()) return plan;
  const size_t n = program.code.size();
  const auto meta = program.Analyze();
  plan.scopes.assign(n, FreqScope::Row());
  plan.observe_err_on_active_only.assign(n, 0);

  auto input_scope = [&](uint32_t slot) -> FreqScope {
    if (slot >= input_codecs.size()) return FreqScope::Row();
    const CodecDesc& cd = input_codecs[slot];
    switch (cd.canonical_repr) {
      case CanonicalRepr::kConst:
        return FreqScope::Uniform(TemporalRank::kSubRegion);
      case CanonicalRepr::kRle:
        return FreqScope::Run(slot, cd.rle_run_id, TemporalRank::kSubRegion);
      case CanonicalRepr::kDictCodes:
        return (cd.dict_id != 0 && cd.dict_gen != 0)
                   ? FreqScope::Dict(slot, cd.dict_id, cd.dict_gen,
                                     TemporalRank::kSubRegion)
                   : FreqScope::Row();
      case CanonicalRepr::kForBitPack:
      case CanonicalRepr::kFlat:
      case CanonicalRepr::kRowRef:
        return FreqScope::Row();
    }
    return FreqScope::Row();
  };

  for (size_t i = 0; i < n; ++i) {
    const Inst& inst = program.code[i];
    FreqScope sc = FreqScope::Uniform(TemporalRank::kStatic);
    switch (inst.kind) {
      case Kind::kImm:
      case Kind::kNull:
        sc = FreqScope::Uniform(TemporalRank::kStatic);
        break;
      case Kind::kFrameSlot:
      case Kind::kDerivedFrame:
        sc = FreqScope::Uniform(TemporalRank::kQuery);
        break;
      case Kind::kInput:
        sc = input_scope(inst.lhs);
        break;
      case Kind::kMask:
        sc = plan.scopes[inst.lhs];
        break;
      case Kind::kInSet:
        sc = FreqScope::Join(FreqScope::Uniform(TemporalRank::kQuery),
                             plan.scopes[inst.lhs]);
        break;
      default:
        program.ForEachOperand(static_cast<uint32_t>(i),
                               [&](uint32_t child, LambScalar::Mask) {
                                 sc = FreqScope::Join(sc, plan.scopes[child]);
                               });
        break;
    }
    if (const uint32_t m = program.MaskOf(i); m != LambScalar::kRootMask) {
      sc = FreqScope::Join(sc, plan.scopes[m - 1]);
    }
    if (meta[i].HasFatal()) {
      // Fatal/arena operations must never be hoisted above row execution or
      // speculated onto inactive/empty lanes.
      sc = FreqScope::Row();
    } else if (meta[i].MayError() && !sc.IsRowVarying()) {
      // C2: hoisted fallible ops precompute (val, err) and observe err only on
      // active lanes so empty inputs never introduce spurious errors.
      plan.observe_err_on_active_only[i] = 1;
    }
    plan.scopes[i] = sc;
  }
  return plan;
}

}  // namespace

CodecPredPlan CanPushCodecPredicate(const CodecDesc& desc,
                                    uint8_t required_collation,
                                    bool is_empty_check,
                                    bool has_exception_patch_path) noexcept {
  CodecPredPlan out;
  if (!CodecBoundaryValid(desc)) return out;
  if (desc.source_kind == CodecSourceKind::kPax &&
      desc.pax_scheme == PaxChunk::Scheme::kFsst) {
    // Non-canonical FSST coding: strictly empty-only (compressed length == 0).
    out.can_push = is_empty_check;
    out.empty_only = true;
    return out;
  }
  if (desc.source_kind == CodecSourceKind::kPax &&
      desc.pax_scheme == PaxChunk::Scheme::kAlp) {
    out.can_push = has_exception_patch_path;
    out.requires_exception_patches = true;
    return out;
  }
  switch (desc.canonical_repr) {
    case CanonicalRepr::kConst:
      out.can_push = true;
      return out;
    case CanonicalRepr::kRle:
      out.can_push = true;
      out.run_level = true;
      return out;
    case CanonicalRepr::kForBitPack:
      out.can_push = desc.value_type == ValueType::kInt64 ||
                     desc.value_type == ValueType::kDate ||
                     desc.value_type == ValueType::kTime;
      return out;
    case CanonicalRepr::kDictCodes:
      out.can_push = desc.dict_kind == TlcsDictKind::kCompleteNarrow &&
                     (desc.value_type != ValueType::kVarChar ||
                      desc.collation == required_collation);
      return out;
    case CanonicalRepr::kFlat:
    case CanonicalRepr::kRowRef:
      return out;
  }
  return out;
}

namespace {

[[nodiscard]] DictFunctorPlan PlanDictFunctorLutImpl(
    const CodecDesc& desc, bool injective, Monotonicity monotonicity) noexcept {
  DictFunctorPlan out;
  if (!CodecBoundaryValid(desc)) return out;
  const bool is_dict =
      desc.canonical_repr == CanonicalRepr::kDictCodes ||
      (desc.source_kind == CodecSourceKind::kTlcs &&
       (desc.tlcs_encoding == TlcsColumnEncoding::kNarrowDict ||
        desc.tlcs_encoding == TlcsColumnEncoding::kVarCharFrontDict));
  if (!is_dict || desc.dict_size == 0 || desc.dict_size > 256) return out;
  if (desc.dict_kind == TlcsDictKind::kPartialFrozen) {
    return out;
  }
  out.eligible = true;
  out.simd_shuffle_16 = (desc.dict_size <= 16);
  out.u256_bitset_pred = (desc.dict_size <= 256);
  out.invalidates_uniqueness = !injective;
  out.invalidates_order = (monotonicity != Monotonicity::kAsc);
  out.monotonicity = monotonicity;
  out.observe_err_on_referenced_only = true;
  return out;
}

}  // namespace

CodecAggPlan CanPushCodecAggregate(const CodecDesc& desc, CodecAggKind kind,
                                   bool pred_holds_all, size_t state_bytes,
                                   size_t l2_budget_bytes,
                                   size_t grant_bytes) noexcept {
  CodecAggPlan out;
  if (!CodecBoundaryValid(desc) ||
      desc.visibility != BlockVisibility::kAllVisible || !pred_holds_all) {
    return out;
  }
  const bool is_double_or_alp =
      desc.value_type == ValueType::kDouble ||
      (desc.source_kind == CodecSourceKind::kPax &&
       desc.pax_scheme == PaxChunk::Scheme::kAlp) ||
      (desc.source_kind == CodecSourceKind::kTlcs &&
       (desc.tlcs_encoding == TlcsColumnEncoding::kXorDouble ||
        desc.tlcs_encoding == TlcsColumnEncoding::kRawDouble));
  const bool is_signed_int64 =
      !desc.is_unsigned && desc.value_type == ValueType::kInt64;
  if (kind == CodecAggKind::kSum) {
    // C5: SUM summary pushdown is restricted to signed INT64; never substitute
    // integer sum for ALP/DOUBLE (ExactF64Sum required) or unsupported types.
    if (!is_signed_int64 || is_double_or_alp) return out;
  } else if (kind == CodecAggKind::kMinMax) {
    const bool min_max_type_ok =
        desc.value_type == ValueType::kInt64 ||
        desc.value_type == ValueType::kDate ||
        desc.value_type == ValueType::kTime ||
        desc.value_type == ValueType::kDouble ||
        desc.value_type == ValueType::kBytes ||
        (desc.value_type == ValueType::kVarChar && desc.collation != 2);
    if (!min_max_type_ok) return out;
  }
  out.can_push_summary = true;
  out.allow_int_sum = (kind == CodecAggKind::kSum && is_signed_int64);
  out.weighted_const_or_rle = (desc.canonical_repr == CanonicalRepr::kConst ||
                               desc.canonical_repr == CanonicalRepr::kRle);
  if (desc.canonical_repr == CanonicalRepr::kDictCodes && state_bytes > 0 &&
      grant_bytes > 0) {
    const bool fits_l2 = desc.dict_size <= l2_budget_bytes / state_bytes;
    const bool fits_grant = desc.dict_size <= grant_bytes / state_bytes;
    out.dict_two_stage_local = fits_l2 && fits_grant;
  }
  return out;
}

namespace {

[[nodiscard]] SinkPinPlan PlanSinkPinImpl(
    const LambScalar& program, std::span<const CodecDesc> input_codecs,
    bool sink_spills) noexcept {
  SinkPinPlan plan;
  if (!program.Valid()) return plan;
  for (size_t i = 0; i < input_codecs.size(); ++i) {
    const CodecDesc& cd = input_codecs[i];
    if (cd.source_kind == CodecSourceKind::kTlcs &&
        (LambScalar::SliceInput(cd.value_type) ||
         cd.canonical_repr == CanonicalRepr::kDictCodes)) {
      plan.requires_buffer_pin = true;
    }
  }
  if (!plan.requires_buffer_pin) return plan;
  if (sink_spills || program.NeedsArena()) {
    plan.owns_copy_before_spill = true;
    return plan;
  }
  // Zero-copy pin forwarding is sound iff the stage produces at least one
  // slice output and every slice output root reads directly from a pinned TLCS
  // slice input (never kImm/kFrameSlot/arena, and never retaining pins on
  // scalar-only / emit_dict_output projections).
  bool any_slice_output = false;
  auto is_direct_pinned_slice_input = [&](uint32_t rid) noexcept -> bool {
    const Inst& inst = program.code[rid];
    if (!LambScalar::SliceInput(inst.type)) return true;
    any_slice_output = true;
    if (inst.kind != Kind::kInput || inst.lhs >= input_codecs.size()) {
      return false;
    }
    const CodecDesc& cd = input_codecs[inst.lhs];
    return cd.source_kind == CodecSourceKind::kTlcs &&
           LambScalar::SliceInput(cd.value_type);
  };
  bool all_slice_direct = true;
  if (program.outputs.empty()) {
    all_slice_direct = is_direct_pinned_slice_input(
        static_cast<uint32_t>(program.code.size() - 1U));
  } else {
    for (uint32_t rid : program.outputs) {
      if (!is_direct_pinned_slice_input(rid)) {
        all_slice_direct = false;
        break;
      }
    }
  }
  plan.owns_copy_before_spill = !(any_slice_output && all_slice_direct);
  return plan;
}

}  // namespace

DictJoinPlan PlanDictCodeJoin(const CodecDesc& lhs, const CodecDesc& rhs,
                              uint64_t est_rows) noexcept {
  DictJoinPlan out;
  if (!CodecBoundaryValid(lhs) || !CodecBoundaryValid(rhs)) return out;
  if (lhs.canonical_repr != CanonicalRepr::kDictCodes ||
      rhs.canonical_repr != CanonicalRepr::kDictCodes) {
    return out;
  }
  if (lhs.value_type != rhs.value_type || lhs.is_unsigned != rhs.is_unsigned ||
      lhs.value_type == ValueType::kDouble) {
    return out;
  }
  out.many_to_one = (lhs.collation == 2 || rhs.collation == 2);
  out.check_partial_frozen_exceptions =
      lhs.dict_kind == TlcsDictKind::kPartialFrozen ||
      rhs.dict_kind == TlcsDictKind::kPartialFrozen;
  if (lhs.dict_id != 0 && lhs.dict_gen != 0 && lhs.dict_id == rhs.dict_id &&
      lhs.dict_gen == rhs.dict_gen && lhs.collation == rhs.collation &&
      lhs.bytewise_equality && rhs.bytewise_equality &&
      !out.check_partial_frozen_exceptions && !out.many_to_one) {
    out.strategy = DictJoinStrategy::kDirectCodeCompare;
    return out;
  }
  if (!out.many_to_one &&
      (lhs.value_type == ValueType::kVarChar ||
       lhs.value_type == ValueType::kBytes) &&
      (!lhs.bytewise_equality || !rhs.bytewise_equality)) {
    return out;
  }
  const uint32_t small_dict = std::min(lhs.dict_size, rhs.dict_size);
  const uint32_t large_dict = std::max(lhs.dict_size, rhs.dict_size);
  if (small_dict > 0 && large_dict <= 4096 &&
      static_cast<uint64_t>(small_dict) * 8ULL < est_rows) {
    out.strategy = DictJoinStrategy::kBuildCodeRemap;
  }
  return out;
}

bool ShouldRematAcrossCut(bool can_duplicate, bool error_free,
                          bool proven_ok_upstream, double eval_cost,
                          double scratch_write_cost, double scratch_read_cost,
                          double l1_pressure_cost) noexcept {
  if (!can_duplicate || (!error_free && !proven_ok_upstream)) return false;
  if (!std::isfinite(eval_cost) || !std::isfinite(scratch_write_cost) ||
      !std::isfinite(scratch_read_cost) || !std::isfinite(l1_pressure_cost)) {
    return false;
  }
  return eval_cost < scratch_write_cost + scratch_read_cost + l1_pressure_cost;
}

namespace {

[[nodiscard]] constexpr Monotonicity ComposeMonotonicity(
    Monotonicity inner, Monotonicity outer) noexcept {
  if (inner == Monotonicity::kNone || outer == Monotonicity::kNone) {
    return Monotonicity::kNone;
  }
  return inner == outer ? Monotonicity::kAsc : Monotonicity::kDesc;
}

[[nodiscard]] std::pair<bool, Monotonicity> AnalyzeDictFunctorTraits(
    const LambScalar& program, size_t input_slot) noexcept {
  if (!program.outputs.empty() || program.code.empty()) {
    return {false, Monotonicity::kNone};
  }
  uint32_t cur = static_cast<uint32_t>(program.code.size() - 1U);
  bool injective = true;
  Monotonicity mono = Monotonicity::kAsc;
  for (size_t hops = 0; hops <= program.code.size(); ++hops) {
    const Inst& inst = program.code[cur];
    if (inst.kind == Kind::kInput) {
      if (inst.lhs == input_slot) return {injective, mono};
      return {false, Monotonicity::kNone};
    }
    if (inst.kind == Kind::kUnary && inst.unary == UnaryOperation::kMinus &&
        inst.type == ValueType::kInt64 &&
        program.MaskOf(cur) == LambScalar::kRootMask) {
      mono = ComposeMonotonicity(mono, Monotonicity::kDesc);
      cur = inst.lhs;
      continue;
    }
    if (inst.kind == Kind::kCallBuiltin && inst.arity == 1U &&
        program.MaskOf(cur) == LambScalar::kRootMask) {
      const OpTraits tr = GetScalarFunctionTraits(inst.builtin);
      if (tr.volatility != Volatility::kImmutable) {
        return {false, Monotonicity::kNone};
      }
      injective = injective && tr.injective;
      mono = ComposeMonotonicity(mono, tr.monotonicity);
      cur = inst.lhs;
      continue;
    }
    return {false, Monotonicity::kNone};
  }
  return {false, Monotonicity::kNone};
}

}  // namespace

CodecStagePlan PlanCodecStage(const LambScalar& program,
                              std::span<const CodecDesc> input_codecs,
                              bool sink_spills) {
  CodecStagePlan out;
  out.boundary_ok = program.Valid();
  out.pred_plans.reserve(input_codecs.size());
  out.dict_functors.reserve(input_codecs.size());
  for (size_t idx = 0; idx < input_codecs.size(); ++idx) {
    const CodecDesc& cd = input_codecs[idx];
    out.boundary_ok = out.boundary_ok && CodecBoundaryValid(cd);
    out.pred_plans.push_back(CanPushCodecPredicate(cd, cd.collation));
    const auto [inj, mono] =
        out.boundary_ok
            ? AnalyzeDictFunctorTraits(program, idx)
            : std::pair<bool, Monotonicity>{false, Monotonicity::kNone};
    out.dict_functors.push_back(PlanDictFunctorLutImpl(cd, inj, mono));
  }
  if (!out.boundary_ok) return out;
  out.hoist = PlanScopeHoistImpl(program, input_codecs);
  out.pin_plan = PlanSinkPinImpl(program, input_codecs, sink_spills);
  const auto analysis = AnalyzeLambScalar(program);
  out.remat_recommended = ShouldRematAcrossCut(
      /*can_duplicate=*/program.code.size() <= 4,
      /*error_free=*/analysis.all_unchecked,
      /*proven_ok_upstream=*/false,
      /*eval_cost=*/static_cast<double>(program.code.size()),
      /*scratch_write_cost=*/2.0, /*scratch_read_cost=*/2.0,
      /*l1_pressure_cost=*/1.0);
  return out;
}

}  // namespace tinylamb
