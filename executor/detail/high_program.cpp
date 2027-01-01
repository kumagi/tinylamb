/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/high_program.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstring>
#include <queue>
#include <sstream>
#include <stdexcept>
#include <tuple>
#include <unordered_map>
#include <utility>

#include "common/join_kind.hpp"
#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/query_grant.hpp"
#include "common/string_util.hpp"
#include "executor/detail/high_access.hpp"
#include "executor/detail/high_utils.hpp"
#include "executor/detail/lowering_admission.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/window_eval.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/int64_bound.hpp"
#include "expression/interval_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/scalar_utils.hpp"
#include "expression/stage_opt.hpp"
#include "expression/statement.hpp"
#include "expression/tile_builtin.hpp"
#include "expression/unary_expression.hpp"
#include "table/table.hpp"
#include "type/row_block_codec.hpp"
namespace tinylamb {
std::optional<LambFilterStage> LambFilterStage::Match(
    const Expression& predicate, const Schema& input,
    LambLiteralFrame* literals) {
  LambLiteralFrame bound;
  auto item =
      LambProjectionStage::Match(std::nullopt, predicate, input, &bound);
  if (!item) return {};
  StageProgram sp = StageProgram::Build(&item->program, {}, item->inputs);
  if (literals) *literals = std::move(bound);
  return LambFilterStage{
      std::make_shared<const LambProjectionStage::Item>(std::move(*item)),
      std::move(sp)};
}

StageProgram LambProjectionStage::BuildStageProgram(
    const Item* filter,
    std::span<const StageProgram::Passthrough> passthrough) const {
  std::vector<const LambScalar*> programs;
  programs.reserve(items.size());
  std::vector<size_t> in_cols;
  auto add_cols = [&](std::span<const size_t> cols) {
    for (const size_t c : cols)
      if (std::ranges::find(in_cols, c) == in_cols.end()) in_cols.push_back(c);
  };
  if (filter) add_cols(filter->inputs);
  for (const auto& it : items) {
    programs.push_back(&it.program);
    add_cols(it.inputs);
  }
  for (const auto& tc : tile_calls) add_cols(tc.inputs);
  std::vector<size_t> out_slots;
  out_slots.reserve(OutputCount());
  for (size_t i = 0; i < OutputCount(); ++i) out_slots.push_back(OutputSlot(i));
  StageProgram sp =
      StageProgram::Build(filter ? &filter->program : nullptr, programs,
                          in_cols, out_slots, passthrough);
  if (!tile_calls.empty() && !sp.ops.empty() &&
      sp.ops.back().kind == StageProgram::OpKind::kErrorBarrier) {
    const uint32_t domain = sp.ops.back().domain_in;
    auto barrier = sp.ops.back();
    barrier.aux = static_cast<uint32_t>(StageProgram::BarrierMode::kPerLane);
    sp.ops.pop_back();
    for (const auto& tc : tile_calls) {
      sp.ops.push_back(StageProgram::Op{
          .kind = StageProgram::OpKind::kCallTile,
          .regime = ErrorRegime::kStrict,
          .domain_in = domain,
          .domain_out = domain,
          .scalar_id = static_cast<uint32_t>(tc.id),
          .aux = tc.arity,
      });
    }
    sp.ops.push_back(barrier);
  }
  return sp;
}

namespace {
using TextSlots = std::vector<std::pair<size_t, std::string_view>>;
using DecimalSlots = std::vector<std::pair<size_t, Numeric128>>;
void PackLiteralBodies(std::vector<int64_t>& literals, uint32_t num_derived,
                       const TextSlots& text, const DecimalSlots& decimals) {
  if (num_derived > 0) {
    literals.resize(literals.size() + static_cast<size_t>(num_derived) *
                                          LambScalar::kDerivedSlotWords,
                    0);
  }
  for (const auto& [slot, bytes] : text) {
    literals[slot] = static_cast<int64_t>(literals.size());
    literals.push_back(static_cast<int64_t>(bytes.size()));
    const size_t start = literals.size();
    literals.resize(start + bytes.size() / 8 + (bytes.size() % 8 != 0));
    if (!bytes.empty())
      std::memcpy(literals.data() + start, bytes.data(), bytes.size());
  }
  for (const auto& [slot, number] : decimals) {
    literals[slot] = static_cast<int64_t>(literals.size());
    literals.push_back(number.RawHi());
    literals.push_back(std::bit_cast<int64_t>(number.RawLo()));
    literals.push_back(number.Scale());
  }
}
}  // namespace

std::optional<LambProjectionStage::Item> LambProjectionStage::Match(
    std::optional<size_t> output, const Expression& expression,
    const Schema& schema, LambLiteralFrame* bound) {
  // Map and reduction consumers already bind passthrough columns. An
  // independent scalar consumer may still request a single input root.
  if (!expression) return {};
  Item item{output.value_or(0)};
  auto& code = item.program.code;
  auto& masks = item.program.masks;
  auto& extra = item.program.extra_operands;
  uint32_t cur_mask = LambScalar::kRootMask;
  std::vector<uint8_t> can_err;
  auto push_at = [&](LambScalar::Inst inst, uint32_t m) -> uint32_t {
    const auto id = static_cast<uint32_t>(code.size());
    if (m != LambScalar::kRootMask && masks.empty())
      masks.assign(code.size(), LambScalar::kRootMask);
    if (!masks.empty()) masks.push_back(m);
    code.push_back(inst);
    bool err = false;
    using enum LambScalar::Kind;
    if (inst.kind == kIsError || inst.kind == kNullIfError ||
        inst.kind == kMask || inst.kind == kDerivedFrame) {
      err = false;
    } else if (inst.kind == kIfError) {
      err = can_err[inst.lhs] && can_err[inst.rhs];
    } else {
      err = item.program.InstMayError(id);
      if (!err) {
        item.program.ForEachOperand(id, [&](uint32_t child, LambScalar::Mask) {
          err |= can_err[child] != 0;
        });
      }
    }
    can_err.push_back(err ? 1U : 0U);
    return id;
  };
  auto push = [&](LambScalar::Inst inst) -> uint32_t {
    return push_at(inst, cur_mask);
  };
  auto emit_mask = [&](LambScalar::MaskOp mop, uint32_t guard,
                       uint32_t parent) -> uint32_t {
    return push_at(LambScalar::Inst::MakeMask(mop, guard), parent) + 1U;
  };
  // Conservative pre-check: could lowering `e` emit an instruction that
  // allocates in LambStageArena or reports a fatal/replay failure? Used to
  // guard strict later operands with kOnOk only when an earlier operand can
  // fail, keeping pure arithmetic DAGs free of redundant kMask nodes.
  auto expr_may_have_fatal = [&](auto&& self, const Expression& e) -> bool {
    if (!e) return false;
    switch (e->Type()) {
      case TypeTag::kColumnValue: {
        auto slot = high_detail::ResolveColumnExprOffset(schema, e);
        return slot && *slot < schema.ColumnCount() &&
               schema.GetColumn(*slot).Type() == ValueType::kNumeric;
      }
      case TypeTag::kConstantValue:
        return e->AsConstantValue().GetValue().type == ValueType::kNumeric;
      case TypeTag::kFunctionCallExp:
      case TypeTag::kCastExp:
      case TypeTag::kInExp:
      case TypeTag::kCaseExp:
        return true;
      case TypeTag::kUnaryExp:
        return self(self, e->AsUnaryExpression().Child());
      case TypeTag::kBinaryExp: {
        const auto& b = e->AsBinaryExpression();
        if (LambScalar::IsLike(b.Op())) return true;
        return self(self, b.Left()) || self(self, b.Right());
      }
      default:
        return true;
    }
  };
  LambLiteralFrame frame;
  auto& literals = frame.words;
  TextSlots text;
  DecimalSlots decimals;
  std::vector<uint8_t> slice_fits_u32;
  uint32_t next_derived = 0;
  std::map<uint64_t, uint32_t> derived_emitted;
  std::map<std::string, uint32_t> literal_eq_groups;
  std::map<std::string, uint32_t> imm_pool;
  enum class LitCtx : uint8_t {
    kGeneral = 0,
    kArith = 1,
    kMul = 2,
    kShiftRhs = 3,
    kDivModRhs = 4,
    kSubstrArg = 5,
    kDatePartUnit = 6,
    kCaseConst = 7,
    kInList = 8,
  };
  LitCtx lit_ctx = LitCtx::kGeneral;
  uint32_t expr_depth = 0;
  auto push_imm_fixed = [&](ValueType type, int64_t bits) -> bool {
    if (code.size() >= UINT32_MAX - 1) return false;
    std::string key;
    key.reserve(1 + sizeof(bits));
    key.push_back(static_cast<char>(type));
    key.append(reinterpret_cast<const char*>(&bits), sizeof(bits));
    uint32_t off = 0;
    if (auto it = imm_pool.find(key); it != imm_pool.end()) {
      off = it->second;
    } else {
      if (item.program.imm_words.size() >= UINT32_MAX) return false;
      off = static_cast<uint32_t>(item.program.imm_words.size());
      item.program.imm_words.push_back(bits);
      imm_pool.emplace(std::move(key), off);
    }
    push({LambScalar::Kind::kImm, off, 0, {}, type});
    return true;
  };
  auto push_imm_slice = [&](ValueType type, std::string_view sv) -> bool {
    if (code.size() >= UINT32_MAX - 1 || sv.size() > UINT32_MAX) return false;
    const auto len = static_cast<uint32_t>(sv.size());
    if (len == 0) {
      push({LambScalar::Kind::kImm, 0, 0, {}, type});
      return true;
    }
    std::string key;
    key.reserve(1 + sv.size());
    key.push_back(static_cast<char>(type));
    key.append(sv);
    uint32_t off = 0;
    if (auto it = imm_pool.find(key); it != imm_pool.end()) {
      off = it->second;
    } else {
      const size_t wc = LambScalar::ImmWordCount(type, len);
      if (wc > UINT32_MAX - item.program.imm_words.size()) return false;
      off = static_cast<uint32_t>(item.program.imm_words.size());
      item.program.imm_words.resize(off + wc, 0);
      std::memcpy(item.program.imm_words.data() + off, sv.data(), len);
      imm_pool.emplace(std::move(key), off);
    }
    push({LambScalar::Kind::kImm, off, len, {}, type});
    return true;
  };
  auto is_structural_double_imm = [](double d) noexcept -> bool {
    const uint64_t b = std::bit_cast<uint64_t>(d);
    return b == std::bit_cast<uint64_t>(0.0) ||
           b == std::bit_cast<uint64_t>(-0.0) ||
           b == std::bit_cast<uint64_t>(1.0) ||
           b == std::bit_cast<uint64_t>(-1.0) ||
           b == std::bit_cast<uint64_t>(0.5) ||
           b == std::bit_cast<uint64_t>(2.0);
  };
  auto is_structural_int_imm = [](int64_t v, LitCtx ctx) noexcept -> bool {
    const bool unit = (v == 0 || v == 1 || v == -1);
    const bool pos_pow2 = v > 0 && (static_cast<uint64_t>(v) &
                                    (static_cast<uint64_t>(v) - 1U)) == 0U;
    const bool neg_pow2 =
        v < 0 && v != INT64_MIN &&
        (static_cast<uint64_t>(-v) & (static_cast<uint64_t>(-v) - 1U)) == 0U;
    switch (ctx) {
      case LitCtx::kShiftRhs:
        return v >= 0 && v <= 63;
      case LitCtx::kSubstrArg:
        return v >= -64 && v <= 1024;
      case LitCtx::kMul:
        return (v >= -64 && v <= 64) || pos_pow2 || neg_pow2;
      case LitCtx::kDivModRhs:
        return unit || pos_pow2 || neg_pow2;
      case LitCtx::kCaseConst:
        return v >= -64 && v <= 64;
      case LitCtx::kArith:
      case LitCtx::kGeneral:
      case LitCtx::kDatePartUnit:
        return unit;
      case LitCtx::kInList:
        return false;
    }
    return false;
  };
  auto assign_eq_group = [&](const Expression& e, uint32_t slot, ValueType type,
                             std::string_view payload) -> uint32_t {
    // ParameterSlots can be rebound independently across executions, so keep
    // each parameter in its own equivalence group.
    if (dynamic_cast<const ParameterSlot*>(e.get()) != nullptr) return slot;
    std::string key;
    key.reserve(2 + payload.size());
    key.push_back(static_cast<char>(type));
    key.push_back(static_cast<char>(Collation::kNone));
    key.append(payload);
    return literal_eq_groups.try_emplace(std::move(key), slot).first->second;
  };
  auto emit_derived = [&](LambScalar::DerivedKind dk, uint32_t src_slot,
                          ValueType domain) -> bool {
    const uint64_t key = LambScalar::DerivedUseKey(dk, src_slot);
    if (derived_emitted.contains(key)) return true;
    if (next_derived >= LambScalar::kMaxDerivedSlots ||
        code.size() >= UINT32_MAX - 1)
      return false;
    const uint32_t dslot = next_derived++;
    derived_emitted.emplace(key, dslot);
    push_at(LambScalar::Inst::MakeDerived(dk, dslot, src_slot, domain),
            LambScalar::kRootMask);
    return true;
  };
  auto emit_slice_hdr = [&](uint32_t operand) -> bool {
    const auto& src = code[operand];
    if (src.kind != LambScalar::Kind::kFrameSlot ||
        src.lhs >= slice_fits_u32.size() || !slice_fits_u32[src.lhs])
      return true;
    return emit_derived(LambScalar::DerivedKind::kSliceHeader8, src.lhs,
                        src.type);
  };
  auto boolean = [&](const LambScalar::Inst& value) {
    return LambScalar::Predicate(value) ||
           (value.kind == LambScalar::Kind::kInput &&
            schema.GetColumn(item.inputs[value.lhs]).IsBool());
  };
  // BOOL columns carry their predicate domain into branches and explicit
  // casts. Logical operands retain their own checks.
  auto predicate_arm = [&] {
    auto& arm = code.back();
    if (arm.kind == LambScalar::Kind::kInput)
      arm.predicate_result = boolean(arm);
    return LambScalar::Predicate(arm);
  };
  auto collated = [&](const LambScalar::Inst& operand) {
    return operand.type == ValueType::kVarChar &&
           operand.kind == LambScalar::Kind::kInput &&
           schema.GetColumn(item.inputs[operand.lhs]).GetCollation();
  };
  auto null_literal = [](const Expression& e) {
    return e && e->Type() == TypeTag::kConstantValue &&
           !dynamic_cast<const ParameterSlot*>(e.get()) &&
           e->AsConstantValue().GetValue().IsNull();
  };
  // Only selection and conditional arms use Value::Truthy. Keep the strict
  // SQL boolean checks on AND, OR, NOT and IS TRUE. UNKNOWN takes the same
  // path as false at these consumers, but must not swallow a child error.
  auto condition = [&](auto&& emit, const Expression& test) {
    using enum LambScalar::Kind;
    if (null_literal(test)) {
      if (code.size() >= UINT32_MAX - 1) return false;
      push({kNull});
    } else if (!emit(emit, test)) {
      return false;
    }
    if (LambScalar::Predicate(code.back())) return true;
    if (code.size() >= UINT32_MAX - 1) return false;
    const auto root = static_cast<uint32_t>(code.size() - 1);
    const auto type = code.back().type;
    if (type == ValueType::kDate || type == ValueType::kTime ||
        LambScalar::SliceInput(type)) {
      push(
          {kUnary, root, 0, {}, ValueType::kInt64, UnaryOperation::kIsNotNull});
      return true;
    }
    if ((type != ValueType::kInt64 && type != ValueType::kDouble &&
         type != ValueType::kNumeric) ||
        code.size() > UINT32_MAX - 3)
      return false;
    // NUMERIC compares exactly with integer zero. Floating inequality
    // accepts NaN and rejects both signs of zero. Emit as a static kImm so
    // synthetic truthiness checks never consume a rebindable frame slot.
    if (!push_imm_fixed(type == ValueType::kDouble ? type : ValueType::kInt64,
                        0))
      return false;
    push({kBinary, root, root + 1, BinaryOperation::kNotEquals});
    return true;
  };
  // Arithmetic promotes an untyped NULL like INT64. Comparisons and
  // NULLIF take the sibling domain. Always emit both operand subtrees.
  // A parameter that happens to be NULL must remain rebindable.
  auto binary = [&](auto&& emit, const Expression& left, BinaryOperation op,
                    const Expression& right, bool nullif) {
    using enum LambScalar::Kind;
    using MO = LambScalar::MaskOp;
    const bool compare = LambScalar::IsComparisonPredicate(op);
    const LitCtx saved_ctx = lit_ctx;
    LitCtx lhs_ctx = LitCtx::kGeneral;
    LitCtx rhs_ctx = LitCtx::kGeneral;
    if (!nullif) {
      using enum BinaryOperation;
      if (op == kMultiply) {
        lhs_ctx = rhs_ctx = LitCtx::kMul;
      } else if (op == kAdd || op == kSubtract) {
        lhs_ctx = rhs_ctx = LitCtx::kArith;
      } else if (op == kDivide || op == kModulo) {
        lhs_ctx = LitCtx::kArith;
        rhs_ctx = LitCtx::kDivModRhs;
      } else if (op == kShiftLeft || op == kShiftRight) {
        rhs_ctx = LitCtx::kShiftRhs;
      } else if (op == kEquals && saved_ctx == LitCtx::kCaseConst) {
        lhs_ctx = rhs_ctx = LitCtx::kCaseConst;
      }
    }
    auto operand = [&](const Expression& e, LitCtx child_ctx) {
      if (code.size() >= UINT32_MAX - 1) return false;
      const bool logical = LambScalar::IsLogical(op);
      const LitCtx prev = lit_ctx;
      lit_ctx = child_ctx;
      ++expr_depth;
      bool ok = true;
      if (null_literal(e))
        push({kNull});
      else
        ok = emit(emit, e);
      --expr_depth;
      lit_ctx = prev;
      if (!ok) return false;
      // AND/OR check the left value before entering the right subtree.
      // Keep this failure inside any enclosing recovery region.
      if (logical && !LambScalar::Predicate(code.back())) {
        if (code.size() >= UINT32_MAX - 1 ||
            code.back().type != ValueType::kInt64)
          return false;
        push({kCheckBool, static_cast<uint32_t>(code.size() - 1), 0, op});
      }
      return code.size() < UINT32_MAX - 1 && !collated(code.back()) &&
             !(nullif && boolean(code.back()));
    };
    const uint32_t outer_mask = cur_mask;
    if (!operand(left, lhs_ctx)) return false;
    const auto lhs = static_cast<uint32_t>(code.size() - 1);
    if (LambScalar::IsLogical(op)) {
      cur_mask =
          emit_mask(op == BinaryOperation::kAnd ? MO::kAndRight : MO::kOrRight,
                    lhs, outer_mask);
    } else if (can_err[lhs] &&
               expr_may_have_fatal(expr_may_have_fatal, right)) {
      cur_mask = emit_mask(MO::kOnOk, lhs, outer_mask);
    }
    if (!operand(right, rhs_ctx)) return false;
    const auto rhs = static_cast<uint32_t>(code.size() - 1);
    cur_mask = outer_mask;
    if (compare && null_literal(left)) code[lhs].type = code[rhs].type;
    if (compare && null_literal(right)) code[rhs].type = code[lhs].type;
    const auto type =
        LambScalar::BinaryResult(op, code[lhs].type, code[rhs].type);
    if (!type) return false;
    if (!nullif && LambScalar::IsLike(op) && code[rhs].kind == kFrameSlot &&
        code[rhs].type == ValueType::kVarChar) {
      if (!emit_derived(LambScalar::DerivedKind::kLikeDesc, code[rhs].lhs,
                        ValueType::kVarChar))
        return false;
    } else if (LambScalar::SliceInput(code[lhs].type) &&
               !LambScalar::IsLike(op)) {
      if (!emit_slice_hdr(lhs) || !emit_slice_hdr(rhs)) return false;
    } else if (!nullif && op == BinaryOperation::kModulo &&
               code[lhs].type == ValueType::kInt64 &&
               code[rhs].type == ValueType::kInt64 &&
               code[rhs].kind == kFrameSlot) {
      if (!emit_derived(LambScalar::DerivedKind::kDivMagicI64, code[rhs].lhs,
                        ValueType::kInt64))
        return false;
    }
    push({nullif ? kNullIf : kBinary, lhs, rhs, op,
          nullif ? code[lhs].type : *type});
    return true;
  };
  // Emit in SQL evaluation order. In particular, a NULL sibling cannot
  // suppress an earlier overflowing intermediate.
  auto emit = [&](auto&& self, const Expression& expr) -> bool {
    if (!expr || code.size() >= UINT32_MAX - 1) return false;
    if (expr->Type() == TypeTag::kColumnValue) {
      auto slot = high_detail::ResolveColumnExprOffset(schema, expr);
      if (!slot || *slot >= schema.ColumnCount()) return false;
      const auto& col = schema.GetColumn(*slot);
      if ((!LambScalar::FixedWidth(col.Type()) &&
           !LambScalar::SliceInput(col.Type()) &&
           col.Type() != ValueType::kNumeric) ||
          col.IsUnsigned() || col.IsVector())
        return false;
      push({LambScalar::Kind::kInput,
            static_cast<uint32_t>(item.inputs.size()),
            0,
            {},
            col.Type()});
      item.inputs.push_back(*slot);
    } else if (expr->Type() == TypeTag::kConstantValue) {
      const auto& literal = expr->AsConstantValue().GetValue();
      const bool is_param =
          dynamic_cast<const ParameterSlot*>(expr.get()) != nullptr;
      if (literal.type == ValueType::kNumeric && !literal.IsNull()) {
        const auto slot = static_cast<uint32_t>(literals.size());
        const Numeric128& nv = literal.AsNumeric();
        const int64_t hi = nv.RawHi();
        const uint64_t lo = nv.RawLo();
        const uint8_t sc = nv.Scale();
        char raw[sizeof(hi) + sizeof(lo) + sizeof(sc)];
        std::memcpy(raw, &hi, sizeof(hi));
        std::memcpy(raw + sizeof(hi), &lo, sizeof(lo));
        raw[sizeof(hi) + sizeof(lo)] = static_cast<char>(sc);
        const uint32_t eq = assign_eq_group(expr, slot, literal.type,
                                            std::string_view(raw, sizeof(raw)));
        push({LambScalar::Kind::kFrameSlot, slot, eq, {}, literal.type});
        if (bound) decimals.emplace_back(literals.size(), nv);
        literals.push_back(0);
        return true;
      }
      if (LambScalar::SliceInput(literal.type) && !literal.IsNull() &&
          !literal.IsJson() && !literal.IsVector() && !literal.Collation()) {
        const std::string_view sv = literal.value.varchar_value;
        // Tier 1 structural slice kImm: DATE_TRUNC unit strings (never
        // ParameterSlot). General string literals (including "" and LIKE
        // patterns) stay kFrameSlot and specialize via Tier 2 SliceLenClass /
        // LikeShape.
        if (!is_param && lit_ctx == LitCtx::kDatePartUnit && sv.size() <= 32U) {
          return push_imm_slice(literal.type, sv);
        }
        const auto slot = static_cast<uint32_t>(literals.size());
        const uint32_t eq = assign_eq_group(expr, slot, literal.type, sv);
        push({LambScalar::Kind::kFrameSlot, slot, eq, {}, literal.type});
        if (slice_fits_u32.size() <= slot) slice_fits_u32.resize(slot + 1, 0);
        slice_fits_u32[slot] = sv.size() <= UINT32_MAX ? 1U : 0U;
        if (bound) text.emplace_back(literals.size(), sv);
        literals.push_back(0);
        return true;
      }
      if (!LambScalar::FixedWidth(literal.type) || literal.IsUnsigned() ||
          literal.IsNull())
        return false;
      const int64_t bits =
          literal.type == ValueType::kDouble
              ? std::bit_cast<int64_t>(literal.value.double_value)
              : literal.value.int_value;
      // Tier 1 structural fixed-width kImm (never ParameterSlot; DATE/TIME
      // literals remain rebindable kFrameSlot).
      if (!is_param && lit_ctx != LitCtx::kInList &&
          ((literal.type == ValueType::kInt64 &&
            is_structural_int_imm(bits, lit_ctx)) ||
           (literal.type == ValueType::kDouble &&
            is_structural_double_imm(literal.value.double_value)))) {
        return push_imm_fixed(literal.type, bits);
      }
      const auto slot = static_cast<uint32_t>(literals.size());
      const uint32_t eq = assign_eq_group(
          expr, slot, literal.type,
          std::string_view(reinterpret_cast<const char*>(&bits), sizeof(bits)));
      push({LambScalar::Kind::kFrameSlot, slot, eq, {}, literal.type});
      literals.push_back(bits);
    } else if (expr->Type() == TypeTag::kInExp) {
      using enum LambScalar::Kind;
      using MO = LambScalar::MaskOp;
      const auto& in = expr->AsInExpression();
      const auto& set = in.CompiledSetPtr();
      if (InExpression::FastInDisabled()) return false;
      const uint32_t outer_mask = cur_mask;
      const bool static_null = null_literal(in.child_);
      if (static_null)
        push({kNull});
      else if (!self(self, in.child_) || boolean(code.back()))
        return false;
      if (code.size() >= UINT32_MAX - 1) return false;
      uint32_t probe = static_cast<uint32_t>(code.size() - 1);
      const auto domain = code.back().type;
      if (collated(code.back())) return false;
      if (set && set->ValidForSize(in.List().size()) &&
          domain == set->domain_type &&
          !LambScalar::IsLiteralLeaf(code.back().kind)) {
        const auto slot = static_cast<uint32_t>(literals.size());
        if (!emit_derived(LambScalar::DerivedKind::kInSetDesc, slot, domain))
          return false;
        push({kInSet, probe, slot});
        if (bound) frame.sets.emplace_back(expr, &in);
        literals.push_back(std::bit_cast<int64_t>(&in));
        return true;
      }
      const auto original = probe;
      if (in.List().empty()) {
        push({kEmptyIn, probe});
        return true;
      }
      // Reuse the dominating probe SSA ID directly under each kOrRight mask.
      // A NULL probe still demands every candidate up to the first error.
      for (size_t i = 0; i < in.List().size(); ++i) {
        if (code.size() > UINT32_MAX - 5) return false;
        const auto previous = static_cast<uint32_t>(code.size() - 1);
        uint32_t arm_mask = outer_mask;
        if (i) {
          arm_mask = emit_mask(MO::kOrRight, previous, outer_mask);
          cur_mask = arm_mask;
          probe = static_null ? push({kNull}) : original;
        }
        const auto& candidate = in.List()[i];
        if (!i && can_err[probe] &&
            expr_may_have_fatal(expr_may_have_fatal, candidate)) {
          cur_mask = emit_mask(MO::kOnOk, probe, arm_mask);
        }
        if (null_literal(candidate)) {
          push({kNull, 0, 0, {}, domain});
        } else {
          const LitCtx prev = lit_ctx;
          lit_ctx = LitCtx::kInList;
          ++expr_depth;
          const bool ok_cand = self(self, candidate);
          --expr_depth;
          lit_ctx = prev;
          if (!ok_cand || boolean(code.back()) || collated(code.back()))
            return false;
        }
        cur_mask = arm_mask;
        // A syntactic NULL has no evaluation to share. Give each use its
        // candidate's type, even after leading NULLs in the list.
        if (static_null) code[probe].type = code.back().type;
        if (code.size() > UINT32_MAX - 3 ||
            !LambScalar::BinaryResult(BinaryOperation::kEquals,
                                      code[probe].type, code.back().type))
          return false;
        const auto rhs = static_cast<uint32_t>(code.size() - 1);
        if (LambScalar::SliceInput(code[probe].type)) {
          if (!emit_slice_hdr(probe) || !emit_slice_hdr(rhs)) return false;
        }
        const auto eq = push({kBinary, probe, rhs, BinaryOperation::kEquals});
        cur_mask = outer_mask;
        if (i) push({kBinary, previous, eq, BinaryOperation::kOr});
      }
    } else if (expr->Type() == TypeTag::kCastExp) {
      using enum LambScalar::Kind;
      const auto& cast = expr->AsCastExpression();
      // TargetValueType alone also covers BOOL, narrow and unsigned
      // integer widths, and casts that round through FLOAT32.
      const auto target = AsciiToUpper(cast.TargetTypeName());
      const auto type = cast.TargetValueType();
      const bool predicate = target == "BOOL" || target == "BOOLEAN";
      // BIGINT/INTEGER/INT have no narrow check in
      // CastExpression::ValidateIntWidth. Guard DOUBLE PRECISION on type ==
      // kDouble because ParseType currently maps space-containing names to
      // kInt64.
      const bool integer64 = type == ValueType::kInt64 &&
                             (target == "INT64" || target == "BIGINT" ||
                              target == "INTEGER" || target == "INT");
      const bool float64 = type == ValueType::kDouble &&
                           (target == "DOUBLE" || target == "FLOAT64" ||
                            target == "DOUBLE PRECISION");
      const bool numeric = integer64 || float64 || type == ValueType::kNumeric;
      const bool plain_text = type == ValueType::kVarChar &&
                              (target == "STRING" || target == "VARCHAR");
      uint32_t params = 0;
      if (type == ValueType::kNumeric) {
        const auto spec = ResolveNumericCast(target);
        if (!spec.HasValue()) return false;
        params = spec.Value().Encode();
      }
      // Only a syntactic NULL has static lifetime. Keep temporal strings,
      // JSON and other semantic subtypes out of the plain slice ABI.
      if (null_literal(cast.Child()) &&
          (predicate || numeric || target == "DATE" || plain_text ||
           target == "BYTES")) {
        LambScalar::Inst inst{kNull, 0, 0, {}, type};
        inst.predicate_result = predicate;
        push(inst);
        return true;
      }
      if ((!predicate && !numeric && !plain_text && target != "DATE") ||
          !self(self, cast.Child()) || code.size() >= UINT32_MAX - 1)
        return false;
      // Only the full-width non-slice targets above preserve the operand
      // verbatim. NUMERIC may still round or overflow, and VARCHAR/BYTES casts
      // strip collation/JSON tags and must not elide into a bare slice kInput.
      const bool source_predicate = predicate_arm();
      if (!predicate && !source_predicate && type == code.back().type &&
          type != ValueType::kNumeric && !LambScalar::SliceInput(type))
        return true;
      if (!LambScalar::CanCast(code.back().type, type, predicate,
                               source_predicate))
        return false;
      LambScalar::Inst inst{cast.ReturnNullOnError() ? kSafeCast : kCast,
                            static_cast<uint32_t>(code.size() - 1),
                            params,
                            {},
                            type};
      inst.predicate_result = predicate;
      push(inst);
    } else if (expr->Type() == TypeTag::kUnaryExp) {
      const auto& unary = expr->AsUnaryExpression();
      if (!self(self, unary.Child())) return false;
      const auto type = LambScalar::UnaryResult(unary.Op(), code.back().type);
      if (!type) return false;
      push({LambScalar::Kind::kUnary,
            static_cast<uint32_t>(code.size() - 1),
            0,
            {},
            *type,
            unary.Op()});
    } else if (expr->Type() == TypeTag::kCaseExp ||
               expr->Type() == TypeTag::kFunctionCallExp) {
      using enum LambScalar::Kind;
      using MO = LambScalar::MaskOp;
      using F = ScalarFunctionId;
      const auto* call = expr->Type() == TypeTag::kFunctionCallExp
                             ? &expr->AsFunctionCallExpression()
                             : nullptr;
      const bool coalesce = call && (call->FuncId() == F::kCoalesce ||
                                     call->FuncId() == F::kIfnull);
      const bool if_error = call && call->FuncId() == F::kIferror;
      if (call && !coalesce && !if_error && call->FuncId() != F::kIf) {
        const auto& args = call->Args();
        if (call->FuncId() == F::kNullif)
          return args.size() == 2 &&
                 binary(self, args[0], BinaryOperation::kEquals, args[1], true);
        const bool extrema =
            call->FuncId() == F::kGreatest || call->FuncId() == F::kLeast;
        const bool variadic_concat = call->FuncId() == F::kConcat;
        const uint32_t outer_mask = cur_mask;
        if (args.empty() ||
            (!extrema &&
             args.size() > (variadic_concat ? UINT8_MAX : size_t{3})) ||
            !self(self, args.front()) || code.size() >= UINT32_MAX - 1)
          return false;
        const auto child = static_cast<uint32_t>(code.size() - 1);
        if (call->FuncId() == F::kIserror ||
            call->FuncId() == F::kNulliferror) {
          const auto type = code.back().type;
          if (args.size() != 1 ||
              (!LambScalar::FixedWidth(type) && !LambScalar::SliceInput(type) &&
               type != ValueType::kNumeric))
            return false;
          const bool test = call->FuncId() == F::kIserror;
          const bool returns_predicate = !test && predicate_arm();
          LambScalar::Inst inst{test ? kIsError : kNullIfError,
                                child,
                                0,
                                {},
                                test ? ValueType::kInt64 : type};
          inst.predicate_result = returns_predicate;
          push(inst);
          return true;
        }
        if (boolean(code[child])) return false;
        if (extrema && args.size() > 2) {
          // Left fold in argument order. Strict comparison keeps the first
          // equal value. NULL results never skip a later argument.
          for (size_t i = 1; i < args.size(); ++i) {
            const auto left = static_cast<uint32_t>(code.size() - 1);
            if (can_err[left] &&
                expr_may_have_fatal(expr_may_have_fatal, args[i])) {
              cur_mask = emit_mask(MO::kOnOk, left, outer_mask);
            }
            if (!self(self, args[i]) || code.size() >= UINT32_MAX - 1 ||
                boolean(code.back()))
              return false;
            cur_mask = outer_mask;
            const auto type = LambScalar::BuiltinResult(
                call->FuncId(), code[left].type, code.back().type);
            if (!type) return false;
            push({kCallBuiltin,
                  left,
                  static_cast<uint32_t>(code.size() - 1),
                  {},
                  *type,
                  {},
                  call->FuncId(),
                  2});
          }
          return true;
        }
        for (size_t i = 1; i < args.size(); ++i)
          if (IsRawDatePartTokenArg(call->FuncId(), i, args[i])) return false;
        const F fid = call->FuncId();
        auto builtin_arg_ctx = [&](size_t idx) noexcept -> LitCtx {
          if (idx == 1) {
            if (fid == F::kDiv || fid == F::kMod || fid == F::kSafeDivide)
              return LitCtx::kDivModRhs;
            if (fid == F::kInternalShiftLeft || fid == F::kInternalShiftRight)
              return LitCtx::kShiftRhs;
            if (fid == F::kSafeMultiply) return LitCtx::kMul;
            if (fid == F::kSafeAdd || fid == F::kSafeSubtract)
              return LitCtx::kArith;
            if (LambScalar::IsSubstring(fid) || fid == F::kLpad ||
                fid == F::kRpad)
              return LitCtx::kSubstrArg;
            if (fid == F::kDateTrunc) return LitCtx::kDatePartUnit;
          } else if (idx == 2) {
            if (LambScalar::IsSubstring(fid)) return LitCtx::kSubstrArg;
          }
          return LitCtx::kGeneral;
        };
        std::array<uint32_t, UINT8_MAX> arg_ids{};
        std::array<ValueType, UINT8_MAX> arg_types{};
        std::array<uint32_t, UINT8_MAX> ok_masks{};
        arg_ids[0] = child;
        arg_types[0] = code[child].type;
        for (size_t i = 1; i < args.size(); ++i) {
          if (expr_may_have_fatal(expr_may_have_fatal, args[i])) {
            uint32_t m = outer_mask;
            for (size_t j = 0; j < i; ++j) {
              if (!can_err[arg_ids[j]]) continue;
              if (!ok_masks[j]) {
                ok_masks[j] = emit_mask(MO::kOnOk, arg_ids[j], m);
              }
              m = ok_masks[j];
            }
            cur_mask = m;
          }
          const LitCtx prev = lit_ctx;
          lit_ctx = builtin_arg_ctx(i);
          ++expr_depth;
          const bool ok = self(self, args[i]);
          --expr_depth;
          lit_ctx = prev;
          if (!ok || code.size() >= UINT32_MAX - 1 || boolean(code.back()))
            return false;
          cur_mask = outer_mask;
          arg_ids[i] = static_cast<uint32_t>(code.size() - 1);
          arg_types[i] = code[arg_ids[i]].type;
        }
        const auto type = LambScalar::BuiltinResultN(
            call->FuncId(),
            std::span<const ValueType>(arg_types.data(), args.size()));
        if (!type) return false;
        uint32_t rhs = args.size() >= 2 ? arg_ids[1] : 0U;
        if (args.size() >= 3) {
          const size_t tail = args.size() - 1U;
          if (extra.size() > UINT32_MAX - tail) return false;
          rhs = static_cast<uint32_t>(extra.size());
          for (size_t i = 1; i < args.size(); ++i) extra.push_back(arg_ids[i]);
        }
        if (args.size() == 2 &&
            (call->FuncId() == ScalarFunctionId::kDiv ||
             call->FuncId() == ScalarFunctionId::kMod) &&
            code[child].type == ValueType::kInt64 &&
            code[arg_ids[1]].type == ValueType::kInt64 &&
            code[arg_ids[1]].kind == kFrameSlot) {
          if (!emit_derived(LambScalar::DerivedKind::kDivMagicI64,
                            code[arg_ids[1]].lhs, ValueType::kInt64))
            return false;
        }
        push({kCallBuiltin,
              child,
              rhs,
              {},
              *type,
              {},
              call->FuncId(),
              static_cast<uint8_t>(args.size())});
        return true;
      }
      // Fold multi-arm expressions from the right, keeping source evaluation
      // order without recursively constructing an auxiliary expression tree.
      const auto start = code.size();
      const uint32_t outer_mask = cur_mask;
      ValueType type = ValueType::kNull;
      // The result type depends on all arms, even those not selected.
      // Keep any conversion inside its arm, after checked arithmetic.
      TypeTag target;
      try {
        target = expr->ResultType(schema).GetType();
      } catch (const std::runtime_error&) {
        return false;
      }
      bool mixed = false, predicate = false;
      auto arm = [&](const Expression& e, LitCtx arm_ctx = LitCtx::kGeneral) {
        if (code.size() >= UINT32_MAX - 1) return false;
        if (!e || null_literal(e)) {
          push({kNull, 0, 0, {}, ValueType::kNull});
          return true;
        }
        const LitCtx prev = lit_ctx;
        lit_ctx = arm_ctx;
        ++expr_depth;
        const bool ok_arm = self(self, e);
        --expr_depth;
        lit_ctx = prev;
        if (!ok_arm) return false;
        const bool test = predicate_arm();
        if (type != ValueType::kNull && predicate != test) return false;
        predicate = test;
        if ((target == TypeTag::kNumeric &&
             code.back().type == ValueType::kInt64) ||
            (target == TypeTag::kDouble &&
             code.back().type == ValueType::kNumeric)) {
          if (code.size() >= UINT32_MAX - 1) return false;
          const bool decimal = target == TypeTag::kNumeric;
          push({decimal ? kPromoteNumeric : kCast,
                static_cast<uint32_t>(code.size() - 1),
                0,
                {},
                decimal ? ValueType::kNumeric : ValueType::kDouble});
        }
        const auto& value = code.back();
        if (type == ValueType::kNull) type = value.type;
        mixed |= type != value.type;
        const auto common = LambScalar::BranchResult(type, value.type);
        if (!common) return false;
        type = *common;
        return true;
      };
      auto last = [&] { return static_cast<uint32_t>(code.size() - 1); };
      struct PendingMerge {
        LambScalar::Kind kind;
        uint32_t lhs;
        uint32_t then_id;
        uint32_t mask;
      };
      std::vector<PendingMerge> merges;
      auto when = [&](const Expression& test, const Expression& value,
                      bool is_case_expr = false) {
        const uint32_t cond_mask = cur_mask;
        const LitCtx prev = lit_ctx;
        if (is_case_expr) lit_ctx = LitCtx::kCaseConst;
        ++expr_depth;
        const bool ok_cond = condition(self, test);
        --expr_depth;
        lit_ctx = prev;
        if (!ok_cond || code.size() >= UINT32_MAX - 2) return false;
        const auto pred = last();
        cur_mask = emit_mask(MO::kIsTrue, pred, cond_mask);
        if (!arm(value, is_case_expr ? LitCtx::kCaseConst : LitCtx::kGeneral) ||
            code.size() >= UINT32_MAX - 2)
          return false;
        merges.push_back({kSelect, pred, last(), cond_mask});
        cur_mask = emit_mask(MO::kIsNotTrue, pred, cond_mask);
        return true;
      };
      if (!call) {
        const auto& branch = expr->AsCaseExpression();
        if (branch.when_clauses_.empty()) return false;
        for (const auto& [test, value] : branch.when_clauses_)
          if (!when(test, value, /*is_case_expr=*/true)) return false;
        if (!arm(branch.else_clause_, LitCtx::kCaseConst)) return false;
      } else {
        const auto& args = call->Args();
        if (std::ranges::any_of(args, [](const auto& a) { return !a; }))
          return false;
        if (coalesce || if_error) {
          // IFERROR shares the two-arm layout with IFNULL.
          if (args.size() < 2 ||
              (call->FuncId() != F::kCoalesce && args.size() != 2))
            return false;
          for (size_t i = 0; i + 1 < args.size(); ++i) {
            const uint32_t arm_mask = cur_mask;
            if (!arm(args[i]) || code.size() >= UINT32_MAX - 2) return false;
            const auto lhs_id = last();
            merges.push_back(
                {if_error ? kIfError : kCoalesce, lhs_id, 0, arm_mask});
            cur_mask = emit_mask(if_error ? MO::kOnError : MO::kIsNull, lhs_id,
                                 arm_mask);
          }
        } else if (args.size() != 3 || !when(args[0], args[1]))
          return false;
        if (!arm(args.back())) return false;
      }
      cur_mask = outer_mask;
      if (type == ValueType::kNull || merges.size() >= UINT32_MAX - code.size())
        return false;
      if ((coalesce && target == TypeTag::kInvalid) ||
          (mixed && target != TypeTag::kDouble))
        return false;
      for (size_t i = start; i < code.size(); ++i)
        if (code[i].type == ValueType::kNull) code[i].type = type;
      for (auto it = merges.rbegin(); it != merges.rend(); ++it) {
        // A right-folded suffix can still be all INT64. Promote only at
        // the join with a DOUBLE arm, after checked integer evaluation.
        const auto arm_id = it->kind == kSelect ? it->then_id : it->lhs;
        const auto else_id = last();
        const auto result =
            LambScalar::BranchResult(code[arm_id].type, code[else_id].type);
        if (!result) return false;
        uint32_t rhs = else_id;
        if (it->kind == kSelect) {
          if (extra.size() > UINT32_MAX - 2) return false;
          rhs = static_cast<uint32_t>(extra.size());
          extra.push_back(it->then_id);
          extra.push_back(else_id);
        }
        LambScalar::Inst inst{it->kind, it->lhs, rhs, {}, *result};
        inst.predicate_result = predicate;
        push_at(inst, it->mask);
      }
    } else {
      if (expr->Type() != TypeTag::kBinaryExp) return false;
      const auto& b = expr->AsBinaryExpression();
      return binary(self, b.Left(), b.Op(), b.Right(), false);
    }
    return true;
  };
  if (!(output ? emit(emit, expression) : condition(emit, expression)))
    return {};
  // Deduplicate kInput slots per (physical column ordinal, predicate_result)
  // after emission so predicate_arm() flips never collide in Valid()'s slot
  // tag.
  if (item.inputs.size() > 1) {
    std::vector<size_t> dedup_inputs;
    dedup_inputs.reserve(item.inputs.size());
    std::vector<std::pair<size_t, bool>> seen;
    seen.reserve(item.inputs.size());
    for (auto& inst : code) {
      if (inst.kind != LambScalar::Kind::kInput) continue;
      const std::pair<size_t, bool> key{item.inputs[inst.lhs],
                                        inst.predicate_result};
      const auto it = std::ranges::find(seen, key);
      if (it == seen.end()) {
        inst.lhs = static_cast<uint32_t>(dedup_inputs.size());
        seen.push_back(key);
        dedup_inputs.push_back(key.first);
      } else {
        inst.lhs = static_cast<uint32_t>(it - seen.begin());
      }
    }
    item.inputs = std::move(dedup_inputs);
  }
  if (item.inputs.size() > LambScalar::kMaxInputSlots ||
      literals.size() > LambScalar::kMaxFrameSlots)
    return {};
  item.program.num_inputs = static_cast<uint32_t>(item.inputs.size());
  item.program.num_frame_slots = static_cast<uint32_t>(literals.size());
  item.program.num_derived = next_derived;
  if (!item.program.Valid()) return {};
  StageOptOptions opt;
  opt.root_true_only = !output.has_value();
  opt.input_columns = item.inputs;
  (void)RewriteLambScalar(item.program, opt);
  if (bound) {
    PackLiteralBodies(literals, next_derived, text, decimals);
    if (!PopulateLambDerivedFrame(item.program, literals)) return {};
    *bound = std::move(frame);
  }
  return item;
}

std::optional<LambProjectionStage::Bound> LambProjectionStage::Merge(
    std::span<const Bound* const> items, bool share_equal_literals) {
  if (items.size() < 2 || !items.front()) return {};
  Bound merged{};
  merged.stage.output = items.front()->stage.output;
  auto& program = merged.stage.program;
  program.outputs.reserve(items.size());
  TextSlots text;
  DecimalSlots decimals;
  // First-use order preserves the evaluation point of each operation.
  // Never commute operands, even for nominally commutative operations.
  using DefKey = std::tuple<LambScalar::Inst, uint32_t, uint32_t, uint32_t>;
  std::map<DefKey, uint32_t> definitions;
  using VarDefKey =
      std::tuple<LambScalar::Inst, uint32_t, std::vector<uint32_t>>;
  std::map<VarDefKey, uint32_t> variadic_defs;
  std::map<std::pair<size_t, bool>, std::pair<uint32_t, ValueType>> col_slots;
  std::map<std::tuple<size_t, bool, uint32_t>, uint32_t> col_defs;
  // Exact literal equivalence key: (ValueType, collation=0, raw payload).
  // Distinguishes -0.0 vs +0.0, NaN bit payloads, Numeric128 scale, and
  // kVarChar vs kBytes + full byte contents.
  std::map<std::string, std::pair<uint32_t, uint32_t>> eq_slots;
  std::map<std::pair<uint32_t, uint32_t>, uint32_t> lit_defs;
  std::map<std::string, uint32_t> imm_pool;
  // Deduplicated kDerivedFrame descriptors (keyed by (DerivedKind, dst_slot)),
  // prepended in canonical order after liveness compaction.
  std::map<uint64_t, std::pair<LambScalar::DerivedKind, ValueType>>
      derived_defs;
  std::vector<uint32_t> ids;
  auto append_inst = [&](const LambScalar::Inst& inst, uint32_t m) -> bool {
    if (program.code.size() >= UINT32_MAX - 1) return false;
    if (m != LambScalar::kRootMask && program.masks.empty())
      program.masks.assign(program.code.size(), LambScalar::kRootMask);
    if (!program.masks.empty()) program.masks.push_back(m);
    program.code.push_back(inst);
    return true;
  };
  for (const auto* item : items) {
    if (!item) return {};
    const auto& stage = item->stage;
    if (stage.guard != LambInputGuard{} || !stage.program.outputs.empty() ||
        !stage.program.Valid() ||
        stage.inputs.size() != stage.program.num_inputs)
      return {};
    for (const auto& set : item->literals.sets)
      merged.literals.sets.push_back(set);
    const auto& frame = item->literals.words;
    const size_t slots = stage.program.num_frame_slots;
    const size_t header = stage.program.FrameHeaderWords();
    if (header > frame.size()) return {};
    // Validate referenced slice and decimal bodies independently of ordinal
    // appearance order; distinct source slots must not overlap in the tail.
    std::vector<uint32_t> slot_map(slots, UINT32_MAX);
    std::vector<uint32_t> slot_eq(slots, UINT32_MAX);
    std::vector<std::pair<size_t, size_t>> body_spans;
    ids.clear();
    ids.reserve(stage.program.code.size());
    for (size_t src_id = 0; src_id < stage.program.code.size(); ++src_id) {
      auto inst = stage.program.code[src_id];
      using enum LambScalar::Kind;
      const uint32_t src_m = stage.program.MaskOf(src_id);
      uint32_t dst_m = src_m == LambScalar::kRootMask ? LambScalar::kRootMask
                                                      : ids[src_m - 1] + 1U;
      if (inst.kind == kDerivedFrame) {
        // Collected after this item's slot_map is complete (kInSetDesc may
        // precede its kInSet consumer).
        ids.push_back(UINT32_MAX);
        continue;
      }
      if (inst.kind == kInput) {
        const auto column = stage.inputs[inst.lhs];
        auto [sit, sfresh] = col_slots.try_emplace(
            std::pair{column, inst.predicate_result},
            std::pair{static_cast<uint32_t>(merged.stage.inputs.size()),
                      inst.type});
        if (!sfresh && sit->second.second != inst.type) return {};
        if (sfresh) merged.stage.inputs.push_back(column);
        // Non-NUMERIC inputs are pure and can live at kRootMask; boxed NUMERIC
        // inputs stay under their mask unless already loaded at kRootMask.
        if (inst.type != ValueType::kNumeric) dst_m = LambScalar::kRootMask;
        if (auto rit = col_defs.find(
                {column, inst.predicate_result, LambScalar::kRootMask});
            rit != col_defs.end()) {
          ids.push_back(rit->second);
          continue;
        }
        auto [dit, dfresh] =
            col_defs.try_emplace({column, inst.predicate_result, dst_m},
                                 static_cast<uint32_t>(program.code.size()));
        if (!dfresh) {
          ids.push_back(dit->second);
          continue;
        }
        inst.lhs = sit->second.first;
      } else if (inst.kind == kFrameSlot) {
        const uint32_t src_slot = inst.lhs;
        if (slot_map[src_slot] == UINT32_MAX) {
          std::string_view slice_bytes;
          std::optional<Numeric128> dec_val;
          // Validate and read source body before any eq_group deduplication so
          // malformed rebound frames always fail closed.
          if (LambScalar::SliceInput(inst.type)) {
            const int64_t off = frame[src_slot];
            if (off < 0 || static_cast<size_t>(off) < header ||
                static_cast<size_t>(off) >= frame.size())
              return {};
            const auto uoff = static_cast<size_t>(off);
            if (frame[uoff] < 0) return {};
            const auto length = static_cast<size_t>(frame[uoff]);
            const size_t payload = length / 8 + (length % 8 != 0);
            if (payload > frame.size() - uoff - 1) return {};
            body_spans.emplace_back(uoff, uoff + 1 + payload);
            slice_bytes = LambScalar::LiteralText(frame.data() + uoff);
          } else if (inst.type == ValueType::kNumeric) {
            const int64_t off = frame[src_slot];
            if (off < 0 || static_cast<size_t>(off) < header ||
                static_cast<size_t>(off) > frame.size() ||
                frame.size() - static_cast<size_t>(off) < 3)
              return {};
            const auto uoff = static_cast<size_t>(off);
            if (frame[uoff + 2] < 0 || frame[uoff + 2] > Numeric128::kMaxScale)
              return {};
            body_spans.emplace_back(uoff, uoff + 3);
            dec_val = Numeric128::FromRaw(
                frame[uoff], std::bit_cast<uint64_t>(frame[uoff + 1]),
                static_cast<uint8_t>(frame[uoff + 2]));
          }
          auto alloc_slot = [&]() -> uint32_t {
            const auto dst =
                static_cast<uint32_t>(merged.literals.words.size());
            if (LambScalar::SliceInput(inst.type))
              text.emplace_back(dst, slice_bytes);
            else if (dec_val)
              decimals.emplace_back(dst, *dec_val);
            merged.literals.words.push_back(frame[src_slot]);
            return dst;
          };
          if (share_equal_literals) {
            std::string eq_key;
            eq_key.push_back(static_cast<char>(inst.type));
            eq_key.push_back(static_cast<char>(Collation::kNone));
            if (LambScalar::SliceInput(inst.type)) {
              eq_key.append(slice_bytes);
            } else if (dec_val) {
              const int64_t hi = dec_val->RawHi();
              const uint64_t lo = dec_val->RawLo();
              const uint8_t sc = dec_val->Scale();
              eq_key.append(reinterpret_cast<const char*>(&hi), sizeof(hi));
              eq_key.append(reinterpret_cast<const char*>(&lo), sizeof(lo));
              eq_key.push_back(static_cast<char>(sc));
            } else {
              const int64_t bits = frame[src_slot];
              eq_key.append(reinterpret_cast<const char*>(&bits), sizeof(bits));
            }
            if (auto eit = eq_slots.find(eq_key); eit != eq_slots.end()) {
              slot_eq[src_slot] = eit->second.first;
              slot_map[src_slot] = eit->second.second;
            } else {
              const auto grp = static_cast<uint32_t>(eq_slots.size());
              const auto dst = alloc_slot();
              eq_slots.emplace(std::move(eq_key), std::pair{grp, dst});
              slot_eq[src_slot] = grp;
              slot_map[src_slot] = dst;
            }
          } else {
            const auto dst = alloc_slot();
            slot_map[src_slot] = dst;
            slot_eq[src_slot] = dst;
          }
        }
        inst.lhs = slot_map[src_slot];
        inst.rhs = slot_eq[src_slot];
        // Fixed-width frame slots are pure and safe at kRootMask; keep NUMERIC
        // and slice slots under their mask (a slice slot reused from kRootMask
        // into a conditional branch could force eager arena materialization).
        if (LambScalar::FixedWidth(inst.type)) dst_m = LambScalar::kRootMask;
        if (inst.type == ValueType::kNumeric &&
            dst_m != LambScalar::kRootMask) {
          if (auto rit = lit_defs.find({inst.lhs, LambScalar::kRootMask});
              rit != lit_defs.end()) {
            ids.push_back(rit->second);
            continue;
          }
        }
        auto [lit_it, lit_fresh] = lit_defs.try_emplace(
            {inst.lhs, dst_m}, static_cast<uint32_t>(program.code.size()));
        if (!lit_fresh) {
          ids.push_back(lit_it->second);
          continue;
        }
      } else if (inst.kind == kImm) {
        const size_t wc = LambScalar::ImmWordCount(inst.type, inst.rhs);
        std::string ikey;
        ikey.push_back(static_cast<char>(inst.type));
        if (LambScalar::SliceInput(inst.type)) {
          ikey.append(stage.program.ImmText(inst));
        } else {
          ikey.append(reinterpret_cast<const char*>(
                          stage.program.imm_words.data() + inst.lhs),
                      wc * sizeof(int64_t));
        }
        if (auto iit = imm_pool.find(ikey); iit != imm_pool.end()) {
          inst.lhs = iit->second;
        } else {
          if (wc > UINT32_MAX - program.imm_words.size()) return {};
          const auto off = static_cast<uint32_t>(program.imm_words.size());
          for (size_t w = 0; w < wc; ++w)
            program.imm_words.push_back(stage.program.imm_words[inst.lhs + w]);
          imm_pool.emplace(std::move(ikey), off);
          inst.lhs = off;
        }
        if (!LambScalar::SliceInput(inst.type)) dst_m = LambScalar::kRootMask;
        auto [it, fresh] =
            definitions.try_emplace(DefKey{inst, dst_m, UINT32_MAX, UINT32_MAX},
                                    static_cast<uint32_t>(program.code.size()));
        if (!fresh) {
          ids.push_back(it->second);
          continue;
        }
      } else {
        uint32_t e0 = UINT32_MAX, e1 = UINT32_MAX;
        bool has_extra = false;
        std::vector<uint32_t> var_extra;
        if (inst.kind == kNull) {
          dst_m = LambScalar::kRootMask;
        } else if (inst.kind == kInSet) {
          inst.lhs = ids[inst.lhs];
          const uint32_t src_slot = inst.rhs;
          if (slot_map[src_slot] == UINT32_MAX) {
            slot_map[src_slot] =
                static_cast<uint32_t>(merged.literals.words.size());
            merged.literals.words.push_back(frame[src_slot]);
          }
          inst.rhs = slot_map[src_slot];
        } else if (inst.kind == kSelect) {
          inst.lhs = ids[inst.lhs];
          e0 = ids[stage.program.SelectThen(src_id)];
          e1 = ids[stage.program.SelectElse(src_id)];
          inst.rhs = 0;
          has_extra = true;
        } else if (inst.kind == kCallBuiltin && inst.arity == 3) {
          inst.lhs = ids[inst.lhs];
          e0 = ids[stage.program.CallArg(src_id, 1)];
          e1 = ids[stage.program.CallArg(src_id, 2)];
          inst.rhs = 0;
          has_extra = true;
        } else if (inst.kind == kCallBuiltin && inst.arity >= 4) {
          inst.lhs = ids[inst.lhs];
          var_extra.reserve(static_cast<size_t>(inst.arity) - 1U);
          for (uint8_t k = 1; k < inst.arity; ++k)
            var_extra.push_back(ids[stage.program.CallArg(src_id, k)]);
          inst.rhs = 0;
        } else {
          inst.lhs = ids[inst.lhs];
          if (inst.kind == kBinary || inst.kind == kNullIf ||
              inst.kind == kCoalesce || inst.kind == kIfError ||
              (inst.kind == kCallBuiltin && inst.arity == 2)) {
            inst.rhs = ids[inst.rhs];
          }
        }
        // A kMask refines dst_m (`dst_m & cond(lhs)`), so never reuse a
        // root-level kMask and widen a nested guard out of dst_m.
        if (!var_extra.empty()) {
          if (dst_m != LambScalar::kRootMask) {
            if (auto rit = variadic_defs.find(
                    VarDefKey{inst, LambScalar::kRootMask, var_extra});
                rit != variadic_defs.end()) {
              ids.push_back(rit->second);
              continue;
            }
          }
          auto [it, fresh] = variadic_defs.try_emplace(
              VarDefKey{inst, dst_m, var_extra},
              static_cast<uint32_t>(program.code.size()));
          if (!fresh) {
            ids.push_back(it->second);
            continue;
          }
          if (program.extra_operands.size() > UINT32_MAX - var_extra.size())
            return {};
          inst.rhs = static_cast<uint32_t>(program.extra_operands.size());
          program.extra_operands.insert(program.extra_operands.end(),
                                        var_extra.begin(), var_extra.end());
        } else {
          if (dst_m != LambScalar::kRootMask && inst.kind != kMask) {
            if (auto rit = definitions.find(
                    DefKey{inst, LambScalar::kRootMask, e0, e1});
                rit != definitions.end()) {
              ids.push_back(rit->second);
              continue;
            }
          }
          auto [it, fresh] = definitions.try_emplace(
              DefKey{inst, dst_m, e0, e1},
              static_cast<uint32_t>(program.code.size()));
          if (!fresh) {
            ids.push_back(it->second);
            continue;
          }
          if (has_extra) {
            if (program.extra_operands.size() > UINT32_MAX - 2) return {};
            inst.rhs = static_cast<uint32_t>(program.extra_operands.size());
            program.extra_operands.push_back(e0);
            program.extra_operands.push_back(e1);
          }
        }
      }
      ids.push_back(static_cast<uint32_t>(program.code.size()));
      if (!append_inst(inst, dst_m)) return {};
    }
    std::sort(body_spans.begin(), body_spans.end());
    for (size_t s = 1; s < body_spans.size(); ++s)
      if (body_spans[s].first < body_spans[s - 1].second) return {};
    if (stage.program.num_derived > 0) {
      for (const auto& inst : stage.program.code) {
        if (inst.kind != LambScalar::Kind::kDerivedFrame) continue;
        const uint32_t dst_slot = slot_map[inst.rhs];
        if (dst_slot == UINT32_MAX) continue;
        const auto dk = inst.GetDerivedKind();
        derived_defs.try_emplace(LambScalar::DerivedUseKey(dk, dst_slot),
                                 std::pair{dk, inst.type});
      }
    }
    program.outputs.push_back(ids.back());
  }
  // Hoisting pure leaves or reusing kRootMask definitions can leave a kMask
  // (or dead single-root pure leaf) unreachable; compact before Valid().
  {
    const size_t n = program.code.size();
    std::vector<uint8_t> live(n, 0);
    for (const uint32_t root : program.outputs) live[root] = 1;
    size_t live_count = 0;
    for (size_t i = n; i-- > 0;) {
      if (!live[i]) continue;
      ++live_count;
      if (const uint32_t m = program.MaskOf(i); m != LambScalar::kRootMask)
        live[m - 1] = 1;
      program.ForEachOperand(
          static_cast<uint32_t>(i),
          [&](uint32_t child, LambScalar::Mask) { live[child] = 1; });
    }
    std::vector<LambScalar::Inst> live_derived;
    if (!derived_defs.empty()) {
      std::vector<uint64_t> used;
      for (uint32_t i = 0; i < n; ++i) {
        if (!live[i]) continue;
        program.ForEachDerivedUse(
            i, [&](LambScalar::DerivedKind dk, uint32_t src) {
              used.push_back(LambScalar::DerivedUseKey(dk, src));
            });
      }
      std::sort(used.begin(), used.end());
      for (const auto& [key, info] : derived_defs) {
        if (!std::binary_search(used.begin(), used.end(), key)) continue;
        const auto src_slot = static_cast<uint32_t>(key & 0xFFFFFFFFULL);
        const auto dslot = static_cast<uint32_t>(live_derived.size());
        live_derived.push_back(LambScalar::Inst::MakeDerived(
            info.first, dslot, src_slot, info.second));
      }
      if (live_derived.size() > LambScalar::kMaxDerivedSlots ||
          live_derived.size() >= UINT32_MAX - live_count)
        return {};
      program.num_derived = static_cast<uint32_t>(live_derived.size());
    }
    if (live_count < n || !live_derived.empty()) {
      std::vector<uint32_t> remap(n, UINT32_MAX);
      std::vector<LambScalar::Inst> new_code;
      std::vector<uint32_t> new_masks;
      std::vector<uint32_t> new_extra;
      const size_t total = live_derived.size() + live_count;
      new_code.reserve(total);
      bool any_masked = false;
      if (!program.masks.empty()) {
        new_masks.reserve(total);
        new_masks.assign(live_derived.size(), LambScalar::kRootMask);
      }
      for (const auto& d : live_derived) new_code.push_back(d);
      for (size_t i = 0; i < n; ++i) {
        if (!live[i]) continue;
        remap[i] = static_cast<uint32_t>(new_code.size());
        auto inst = program.code[i];
        using enum LambScalar::Kind;
        if (inst.kind == kSelect) {
          inst.lhs = remap[inst.lhs];
          const auto off = static_cast<uint32_t>(new_extra.size());
          new_extra.push_back(remap[program.SelectThen(i)]);
          new_extra.push_back(remap[program.SelectElse(i)]);
          inst.rhs = off;
        } else if (inst.kind == kCallBuiltin && inst.arity >= 3) {
          inst.lhs = remap[inst.lhs];
          const auto off = static_cast<uint32_t>(new_extra.size());
          for (uint8_t k = 1; k < inst.arity; ++k)
            new_extra.push_back(remap[program.CallArg(i, k)]);
          inst.rhs = off;
        } else if (inst.kind != kInput &&
                   !LambScalar::IsLiteralLeaf(inst.kind) &&
                   inst.kind != kNull) {
          inst.lhs = remap[inst.lhs];
          if (inst.kind == kBinary || inst.kind == kNullIf ||
              inst.kind == kCoalesce || inst.kind == kIfError ||
              (inst.kind == kCallBuiltin && inst.arity == 2)) {
            inst.rhs = remap[inst.rhs];
          }
        }
        if (!program.masks.empty()) {
          const uint32_t m = program.masks[i];
          const uint32_t nm = m == LambScalar::kRootMask ? LambScalar::kRootMask
                                                         : remap[m - 1] + 1U;
          any_masked |= nm != LambScalar::kRootMask;
          new_masks.push_back(nm);
        }
        new_code.push_back(inst);
      }
      for (uint32_t& root : program.outputs) root = remap[root];
      program.code = std::move(new_code);
      program.masks =
          any_masked ? std::move(new_masks) : std::vector<uint32_t>{};
      program.extra_operands = std::move(new_extra);
    }
  }
  if (merged.stage.inputs.size() > LambScalar::kMaxInputSlots ||
      merged.literals.words.size() > LambScalar::kMaxFrameSlots)
    return {};
  program.num_inputs = static_cast<uint32_t>(merged.stage.inputs.size());
  program.num_frame_slots = static_cast<uint32_t>(merged.literals.words.size());
  if (!program.Valid()) return {};
  (void)RewriteLambScalar(program);
  PackLiteralBodies(merged.literals.words, program.num_derived, text, decimals);
  if (!PopulateLambDerivedFrame(program, merged.literals.words)) return {};
  return merged;
}

std::optional<LambTileCall> LambProjectionStage::MatchTileCall(
    std::optional<size_t> output, const Expression& expression,
    const Schema& schema) {
  if (!expression || expression->Type() != TypeTag::kFunctionCallExp)
    return std::nullopt;
  const auto& call = expression->AsFunctionCallExpression();
  const ScalarFunctionId id = call.FuncId();
  const TileBuiltinInfo info = DescribeTileBuiltin(id);
  if (info.kind == TileBuiltinKind::kUnsupported ||
      info.kind == TileBuiltinKind::kDedicatedControl ||
      info.kind == TileBuiltinKind::kNeedsRowSchema || info.short_circuits_rhs)
    return std::nullopt;

  const auto& args = call.Args();
  LambTileCall tc;
  tc.output = output.value_or(0);
  tc.id = id;
  auto add_input = [&](size_t col) {
    if (std::ranges::find(tc.inputs, col) == tc.inputs.end())
      tc.inputs.push_back(col);
  };
  auto accept_arg = [&](const Expression& arg) -> bool {
    if (!arg || ContainsParameterSlot(arg)) return false;
    if (arg->Type() == TypeTag::kColumnValue) {
      const auto slot = high_detail::ResolveColumnExprOffset(schema, arg);
      if (!slot || *slot >= schema.ColumnCount()) return false;
      add_input(*slot);
      return true;
    }
    return arg->Type() == TypeTag::kConstantValue ||
           arg->Type() == TypeTag::kIntervalExp;
  };

  if (info.kind == TileBuiltinKind::kNeedsFunctionName) {
    if (call.FuncName().empty() ||
        LookupScalarFunctionId(AsciiToLower(call.FuncName())) != id ||
        args.size() > UINT8_MAX)
      return std::nullopt;
    for (size_t i = 0; i < args.size(); ++i) {
      if (i >= 1 && IsRawDatePartTokenArg(id, i, args[i])) return std::nullopt;
      if (!accept_arg(args[i])) return std::nullopt;
    }
    tc.function_name = call.FuncName();
    tc.arity = static_cast<uint32_t>(args.size());
    return tc;
  }

  if (info.kind == TileBuiltinKind::kNeedsIntervalArg) {
    const bool is_bucket = id == ScalarFunctionId::kDateBucket ||
                           id == ScalarFunctionId::kDatetimeBucket ||
                           id == ScalarFunctionId::kTimestampBucket;
    if (args.size() < 2 || args.size() > (is_bucket ? 3U : 2U) || !args[1] ||
        args[1]->Type() != TypeTag::kIntervalExp)
      return std::nullopt;
    const auto& iv = args[1]->AsIntervalExpression();
    if (iv.Unit().empty() || !accept_arg(args[0])) return std::nullopt;
    if (args.size() == 3 && !accept_arg(args[2])) return std::nullopt;
    tc.const_interval = true;
    tc.interval_unit = iv.Unit();
    if (!iv.RawAmount().empty()) {
      tc.has_interval_raw_amount = true;
      tc.interval_raw_amount = iv.RawAmount();
    } else {
      tc.interval_amount = iv.Amount();
    }
    tc.arity = static_cast<uint32_t>(args.size() - 1U);
    return tc;
  }

  if (args.size() > UINT8_MAX) return std::nullopt;
  for (size_t i = 0; i < args.size(); ++i) {
    if (i >= 1 && IsRawDatePartTokenArg(id, i, args[i])) return std::nullopt;
    if (!accept_arg(args[i])) return std::nullopt;
  }
  tc.arity = static_cast<uint32_t>(args.size());
  return tc;
}

namespace {
LambProjectionStage MatchProjection(
    std::span<const NamedExpression> columns, const Schema& schema,
    const LambOp* logical = nullptr,
    std::vector<std::optional<LambLiteralFrame>>* out_frames = nullptr) {
  LambProjectionStage stage;
  std::vector<LambProjectionStage::Bound> bindings;
  for (size_t i = 0; i < columns.size(); ++i) {
    if (logical && !logical->RetainMapOutput(i, schema)) continue;
    const auto& expr = columns[i].expression;
    if (expr && expr->Type() == TypeTag::kColumnValue) continue;
    LambLiteralFrame frame;
    if (auto item = LambProjectionStage::Match(i, expr, schema, &frame)) {
      bindings.push_back({std::move(*item), std::move(frame), {}});
    } else if (auto tc = LambProjectionStage::MatchTileCall(i, expr, schema)) {
      stage.tile_calls.push_back(std::move(*tc));
    }
  }
  // Merge the matched subset into one multi-root DAG even when a sibling
  // output failed Match. Callers requiring all-or-nothing coverage (such as
  // filter-projection fusion) check CoversProjection() or OutputCount().
  if (bindings.size() > 1) {
    std::vector<const LambProjectionStage::Bound*> maps;
    maps.reserve(bindings.size());
    for (const auto& binding : bindings) maps.push_back(&binding);
    if (auto dag = LambProjectionStage::Merge(maps)) {
      stage.items.push_back(std::move(dag->stage));
      if (out_frames) out_frames->push_back(std::move(dag->literals));
      for (const auto& binding : bindings)
        stage.result_slots.push_back(binding.stage.output);
      stage.stage_program = stage.BuildStageProgram();
      return stage;
    }
  }
  for (auto& binding : bindings) {
    stage.items.push_back(std::move(binding.stage));
    if (out_frames) out_frames->push_back(std::move(binding.literals));
  }
  if (!stage.items.empty() || !stage.tile_calls.empty())
    stage.stage_program = stage.BuildStageProgram();
  return stage;
}

// Transparent pass-through nodes that LowerBatch/TryStage can step across when
// fusing a FilterOp into a downstream ProjectOp: kAlias lowers to RenameOp and
// enforced or constant-true kFilter lowers to nothing or an always_true
// pass-through FilterOp.
bool IsTransparentFusionNode(const LambOp& op, size_t width) {
  if (op.inputs.size() != 1 || op.shared_cte != 0 || !op.regions.empty() ||
      op.schema.ColumnCount() != width) {
    return false;
  }
  if (op.op == HighOp::kAlias) return true;
  if (op.op != HighOp::kFilter) return false;
  if (op.predicate_enforced) return true;
  if (!op.predicate || op.predicate->Type() != TypeTag::kConstantValue) {
    return false;
  }
  const Value& v = op.predicate->AsConstantValue().GetValue();
  return !v.IsNull() && v.Truthy();
}

size_t SkipTransparentFusionProducers(std::span<const LambOp> code, size_t src,
                                      size_t width) {
  while (src < code.size() && IsTransparentFusionNode(code[src], width)) {
    const size_t next = code[src].inputs.front().producer;
    if (next >= src || code[next].schema.ColumnCount() != width) break;
    src = next;
  }
  return src;
}

// The kernel produces every computed value. Only direct references can
// be gathered from its logical selection without evaluating more SQL.
bool CoversProjection(const LambProjectionStage& stage, const LambOp& map,
                      const Schema& input) {
  if (!stage.tile_calls.empty()) return false;
  size_t item = 0;
  const auto& required = map.inputs.front().required;
  for (size_t i = 0; i < map.columns.size(); ++i) {
    if (!map.RetainMapOutput(i, input)) continue;
    if (item < stage.OutputCount() && stage.OutputSlot(item) == i) {
      ++item;
      continue;
    }
    auto slot =
        high_detail::ResolveColumnExprOffset(input, map.columns[i].expression);
    if (!slot || *slot >= required.size() || !required[*slot]) return false;
  }
  return item != 0 && item == stage.OutputCount();
}

std::vector<LambProjectionStage::Item> MatchReductionKeys(
    const LambReduction& reduce, const Schema& input) {
  std::vector<LambProjectionStage::Item> keys;
  if (reduce.child_stages.empty()) return keys;
  const auto& groups = reduce.spec->groups;
  for (size_t k = 0; k < groups.size(); ++k) {
    if (groups[k].expression &&
        groups[k].expression->Type() == TypeTag::kColumnValue)
      continue;
    auto key = LambProjectionStage::Match(k, groups[k].expression, input);
    if (key && std::ranges::any_of(reduce.child_stages, [&](const auto& child) {
          return child.SameDefinition(*key);
        }))
      keys.push_back(std::move(*key));
  }
  return keys;
}

std::optional<LambProjectionStage::Item> MatchAggregateChild(
    size_t ordinal, const AggregateExpression& agg, const Schema& input) {
  if (!LambAggregateTraits::SimpleRawInput(agg) ||
      (agg.Child() && agg.Child()->Type() == TypeTag::kColumnValue))
    return {};
  return LambProjectionStage::Match(ordinal, agg.Child(), input);
}

// COUNT/MIN/MAX(DISTINCT col) over one fixed-width scalar column only compare
// values of a single type, so dropping a whole group can hide nothing but a
// count overflow, which the caller bounds exactly as it does for COUNT.
bool DistinctGroupElision(const AggregateExpression& agg, const Schema& input) {
  using A = AggregationType;
  const auto kind = agg.GetType();
  if (!agg.Distinct() || agg.HasWhereFilter() || agg.NeedsGroupContext() ||
      agg.HasInnerGroupBy() || agg.GetPartialMode() != PartialAggMode::kNone ||
      (kind != A::kCount && kind != A::kMin && kind != A::kMax))
    return false;
  const auto col = high_detail::ResolveColumnExprOffset(input, agg.Child());
  if (!col || *col >= input.ColumnCount()) return false;
  switch (input.GetColumn(*col).Type()) {
    case ValueType::kInt64:
    case ValueType::kDouble:
    case ValueType::kDate:
    case ValueType::kTime:
    case ValueType::kTimestamp:
    case ValueType::kDatetime:
    case ValueType::kNumeric:
      return true;
    default:
      return false;
  }
}
}  // namespace

bool LambAggregateTraits::CountStar(const AggregateExpression& agg) {
  return agg.GetType() == AggregationType::kCount &&
         (!agg.Child() ||
          (agg.Child()->Type() == TypeTag::kColumnValue &&
           agg.Child()->AsColumnValue().GetColumnName().name == "*"));
}

LambAggregateTraits LambAggregateTraits::Analyze(const AggregateExpression& agg,
                                                 const Schema& input,
                                                 std::optional<size_t> column) {
  using A = AggregationType;
  LambAggregateTraits out;
  const auto kind = agg.GetType();
  const auto* direct = column && *column < input.ColumnCount()
                           ? &input.GetColumn(*column)
                           : nullptr;
  const bool floating = direct && direct->Type() == ValueType::kDouble;
  // COUNT, floating AVG, and kPartial SUM/AVG can overflow their signed count
  // at merge (kPartial serializes exact count for downstream AVG/empty checks).
  const bool partial_no_throw =
      agg.GetPartialMode() == PartialAggMode::kPartial &&
      (kind == A::kSum || kind == A::kAvg) && direct != nullptr &&
      (floating || (direct->Type() == ValueType::kInt64 && !direct->IsBool()));
  out.needs_count_bound = kind == A::kCount || (kind == A::kAvg && floating) ||
                          agg.GetPartialMode() == PartialAggMode::kPartial;
  if (!SimpleRawInput(agg)) return out;
  const bool extreme = kind == A::kMin || kind == A::kMax;
  out.group_elision = extreme || kind == A::kCount ||
                      (kind == A::kAvg && floating) || partial_no_throw;
  if (direct && CompactKind(kind)) {
    const bool integer = direct->Type() == ValueType::kInt64 &&
                         !direct->IsUnsigned() && !direct->IsBool();
    out.exact_input =
        (floating || integer) && (kind == A::kSum || kind == A::kAvg);
    out.shared_transition = out.exact_input ? A::kSum : kind;
  }
  if (kind == A::kAvg || kind == A::kVarPop || kind == A::kVarSamp ||
      kind == A::kStddevPop || kind == A::kStddevSamp)
    return out;
  if (!direct && !CountStar(agg))
    out.use = Use::kEvaluatedRuns;
  else if (extreme || kind == A::kAnyValue || kind == A::kCount ||
           (kind == A::kSum && direct && direct->Type() == ValueType::kInt64 &&
            !direct->IsUnsigned() && !direct->IsBool()))
    out.use = Use::kRuns;
  return out;
}

LambEvaluation LambEvaluation::Scalar(const Expression& expr,
                                      const Schema& input) {
  if (!expr) return {.unknown = true};
  if (SafeToReduceEvaluationCountWithSchema(expr, input)) return {};
  const ScopedActiveRewriteSchema scope(&input);
  const bool raises = !ExpressionCannotThrowForPlanner(expr);
  const bool unstable = ContainsVolatileCall(expr);
  return {.may_raise = raises,
          .volatile_call = unstable,
          .unknown = !raises && !unstable};
}

std::optional<BinaryOperation> LambProjectionStage::MatchCall(
    const Expression& expr, const Schema& input) {
  if (!expr || expr->Type() != TypeTag::kBinaryExp) return {};
  const auto& binary = expr->AsBinaryExpression();
  if ((binary.Op() != BinaryOperation::kAnd &&
       binary.Op() != BinaryOperation::kOr) ||
      !binary.Right() || binary.Right()->Type() != TypeTag::kQueryExp ||
      !LambEvaluation::Scalar(binary.Left(), input)
           .CanDiscard(LambEvaluation::Scope::kRow))
    return {};
  return binary.Op();
}

std::optional<BinaryOperation> LambOp::MatchMaskedCall(
    const Schema& input) const {
  if (op != HighOp::kMap || !projection.empty() || columns.size() != 1 ||
      regions.size() != 1)
    return {};
  const auto& region = regions.front();
  const auto& expr = columns.front().expression;
  if (region.kind != HighRegion::Kind::kSubquery || !region.error.ok() ||
      region.captures.empty() || !region.statement)
    return {};
  auto matched = LambProjectionStage::MatchCall(expr, input);
  if (!matched ||
      expr->AsBinaryExpression().Right()->AsQueryExpression().Query() !=
          region.statement)
    return {};
  return matched;
}

LambEvaluation LambOp::Evaluation(const Schema& input) const {
  LambEvaluation result;
  if (shared_cte || !regions.empty()) return {.unknown = true};
  auto include = [&](const Expression& expr) {
    const auto e = LambEvaluation::Scalar(expr, input);
    result.may_raise |= e.may_raise;
    result.volatile_call |= e.volatile_call;
    result.unknown |= e.unknown;
  };
  switch (op) {
    case HighOp::kScan:
    case HighOp::kIndexScan:
    case HighOp::kIndexOnlyScan: {
      const auto& scan = Scan();
      if (!scan || scan->lock_rows) return {.unknown = true};
      if (scan->where) include(scan->where);
      for (const auto& col : scan->select) include(col.expression);
      break;
    }
    case HighOp::kAlias:
    case HighOp::kFilter:
      if (predicate) include(predicate);
      break;
    case HighOp::kMap:
      for (const auto& col : columns) include(col.expression);
      break;
    case HighOp::kReduce: {
      result.scope = LambEvaluation::Scope::kWholeGroup;
      const auto r = Reduction();
      // A key predicate removes every member or none. Even a discarded
      // group can fail during an update or finalization (e.g. SUM overflow).
      if (!r || !r->spec || r->spec->groups.empty() || r->spec->having ||
          !r->finalizers.empty() || r->final_filter) {
        result.unknown = true;
        break;
      }
      for (const auto& key : r->spec->groups) include(key.expression);
      for (const auto& t : r->transitions) {
        if (!t.aggregate || t.aggregate->Type() != TypeTag::kAggregateExp) {
          result.unknown = true;
          break;
        }
        const auto& agg = t.aggregate->AsAggregateExpression();
        const auto traits = LambAggregateTraits::Analyze(
            agg, input,
            high_detail::ResolveColumnExprOffset(input, agg.Child()));
        if (!traits.group_elision && !DistinctGroupElision(agg, input)) {
          result.unknown = true;
          result.may_raise = true;
        }
        result.needs_count_bound |= traits.needs_count_bound;
        if (!LambAggregateTraits::CountStar(agg)) include(agg.Child());
      }
      break;
    }
    default:
      result.unknown = true;
  }
  return result;
}

// Only live output values make a payload observable. Required input columns
// also include lookup keys, which by themselves do not need a payload.
std::optional<HighRepeat> LambOp::Repeat() const {
  if (op != HighOp::kJoin || !Join() || inputs.size() != 2 || predicate ||
      !Join()->safe_key_guards.empty() ||
      (Join()->kind != JoinKind::kInner &&
       Join()->kind != JoinKind::kLeftOuter &&
       Join()->kind != JoinKind::kRightOuter &&
       Join()->kind != JoinKind::kFullOuter))
    return std::nullopt;
  const size_t split = inputs[0].required.size();
  if (split > live.size() || inputs[1].required.size() != live.size() - split)
    return std::nullopt;
  const auto mask = std::span(live);
  const auto observed = [](auto x) { return x != 0; };
  const bool left = std::ranges::any_of(mask.first(split), observed);
  const bool right = std::ranges::any_of(mask.subspan(split), observed);
  if (left == right) return std::nullopt;
  const size_t axis = left ? 0 : 1;
  return HighRepeat{inputs[axis].Rows(),
                    inputs[1 - axis].Multiplicity(HighMultiplicity::Use::kRuns),
                    axis};
}

bool LambMarkIsNullAware(const LambOp& op) noexcept {
  return op.Join() && op.Join()->kind == JoinKind::kMark &&
         op.schema.ColumnCount() > 0 &&
         !op.schema.GetColumn(op.schema.ColumnCount() - 1).IsNotNull();
}

bool LambOp::HasHashBuild() const {
  const auto& join = Join();
  return op == HighOp::kJoin && inputs.size() == 2 && join && !join->lookup &&
         ((Join()->kind != JoinKind::kSingle &&
           !(Join()->kind == JoinKind::kMark && LambMarkIsNullAware(*this))) ||
          !join->build_left) &&
         !inputs[0].keys.empty();
}

bool LambOp::HasProbeFilter() const {
  if (!HasHashBuild() || !Join()->dynamic_filter ||
      inputs[0].keys.size() != inputs[1].keys.size() ||
      std::ranges::any_of(Join()->null_safe, [](bool safe) { return safe; })) {
    return false;
  }
  const JoinKind k = Join()->kind;
  const bool build_left = Join()->build_left;
  return k == JoinKind::kInner || k == JoinKind::kSemi ||
         (k == JoinKind::kMark && build_left && !LambMarkIsNullAware(*this)) ||
         (k == JoinKind::kLeftOuter && build_left) ||
         (k == JoinKind::kRightOuter && !build_left);
}

StatusOr<LambOp> MakePublishedInput(
    std::string label, std::shared_ptr<const OocSharedCteState> state) {
  if (!state || !state->published.load(std::memory_order_acquire))
    return Status::kInvalidArgument;
  if (!std::in_range<size_t>(state->total_rows)) return Status::kTooBigData;
  LambOp leaf;
  leaf.op = HighOp::kPublishedInput;
  leaf.label = std::move(label);
  leaf.schema = state->schema;
  leaf.input_rows = state->total_rows;
  leaf.attrs = std::move(state);
  return leaf;
}

bool LambOp::HasReadyInput() const {
  const auto& published = Published();
  return op == HighOp::kPublishedInput && published &&
         published->published.load(std::memory_order_acquire) &&
         published->total_rows == input_rows && published->schema == schema;
}

bool LambOp::ContainsParameterSlots() const {
  auto has_slot = [](const auto& item) {
    return ContainsParameterSlot(item.expression);
  };
  if (ContainsParameterSlot(predicate) ||
      (reduced_filter && ContainsParameterSlot(reduced_filter->original)) ||
      (Distinct() &&
       std::ranges::any_of(Distinct()->Readers(), ContainsParameterSlot)))
    return true;
  if (auto* w = Window();
      w && w->spec && std::ranges::any_of(w->spec->outputs, has_slot))
    return true;
  if (auto r = Reduction()) {
    if (ContainsParameterSlot(r->final_filter) ||
        std::ranges::any_of(r->transitions, ContainsParameterSlot,
                            &LambReduction::Transition::aggregate) ||
        std::ranges::any_of(r->finalizers, has_slot))
      return true;
  }
  if (auto spec = ReduceSpec();
      spec && (ContainsParameterSlot(spec->having) ||
               std::ranges::any_of(spec->outputs, has_slot) ||
               std::ranges::any_of(spec->groups, has_slot)))
    return true;
  if (const auto& j = Join();
      j && std::ranges::any_of(j->safe_key_guards, [](const auto& g) {
        return ContainsParameterSlot(g.orig_side_expr);
      }))
    return true;
  if (std::ranges::any_of(columns, has_slot)) return true;
  if (std::ranges::any_of(OrderKeys(), has_slot) ||
      std::ranges::any_of(SuffixKeys(), has_slot))
    return true;
  const auto& scan = Scan();
  const auto& source = Source();
  if (scan && (ContainsParameterSlot(scan->where) ||
               std::ranges::any_of(scan->select, has_slot)))
    return true;
  if (!source || !source->sample) return false;
  const auto& sample = *source->sample;
  return ContainsParameterSlot(sample.size) ||
         (sample.repeatable_seed &&
          ContainsParameterSlot(*sample.repeatable_seed)) ||
         std::ranges::any_of(sample.partition_by, ContainsParameterSlot);
}

bool HighQuery::CanRetain() const {
  // Published data and recursive feedback belong to a particular activation.
  // A region may carry a plan proven against the current snapshot.
  return program.Valid() &&
         std::ranges::none_of(program.Instructions(), [](const auto& n) {
           return n.Published() || n.Loop() || n.op == HighOp::kDelta ||
                  !n.regions.empty();
         });
}

size_t HighQuery::EstimatedBytes() const noexcept {
  using namespace high_detail;
  size_t total = sizeof(*this);
  const auto add = [&](size_t count, size_t width = 1) {
    total = SaturatingAdd(total, SaturatingMul(count, width));
  };
  add(program.Instructions().size(), sizeof(LambOp) + sizeof(LambCardinality));
  for (const auto& n : program.Instructions()) {
    add(n.schema.ColumnCount(), sizeof(Column) + sizeof(size_t));
    add(n.inputs.capacity(), sizeof(HighInput));
    for (const auto& edge : n.inputs) {
      add(edge.keys.capacity(), sizeof(slot_t));
      add(edge.required.capacity());
    }
    add(n.label.capacity());
    add(n.live.capacity());
    add(n.projection.capacity(), sizeof(size_t));
    add(n.columns.capacity(), sizeof(NamedExpression) + 96);
    if (const auto* distinct = n.Distinct()) {
      add(distinct->KeySlots().capacity(), sizeof(slot_t));
      add(distinct->Readers().capacity(), sizeof(Expression) + 96);
    }
    add(size_t(bool(n.predicate)), sizeof(Expression) + 96);
    if (n.reduced_filter) add(1, sizeof(LambOp::FilterReduction) + 96);
    add(n.OrderKeyCapacity(), sizeof(HighOrderKey) + 96);
    auto account_scalar = [&](const LambProjectionStage::Item& item) {
      add(item.inputs.capacity(), sizeof(size_t));
      add(item.program.code.capacity(), sizeof(LambScalar::Inst));
      add(item.program.outputs.capacity(), sizeof(uint32_t));
      add(item.program.masks.capacity(), sizeof(uint32_t));
      add(item.program.extra_operands.capacity(), sizeof(uint32_t));
      add(item.program.imm_words.capacity(), sizeof(int64_t));
    };
    auto account_stage_program = [&](const StageProgram& sp) {
      add(sp.domains.capacity(), sizeof(StageProgram::Domain));
      add(sp.ops.capacity(), sizeof(StageProgram::Op));
      add(sp.input_cols.capacity(), sizeof(size_t));
      add(sp.output_slots.capacity(), sizeof(size_t));
      add(sp.passthrough.capacity(), sizeof(StageProgram::Passthrough));
      add(sp.regions.capacity(), sizeof(StageProgram::KernelRegion));
    };
    if (auto f = n.FilterStage(); f && f->predicate) {
      add(1, sizeof(LambProjectionStage::Item));
      account_scalar(*f->predicate);
      account_stage_program(f->stage_program);
    }
    if (auto map = n.ProjectionStage()) {
      add(1, sizeof(LambProjectionStage));
      add(map->items.capacity(), sizeof(LambProjectionStage::Item));
      add(map->tile_calls.capacity(), sizeof(LambTileCall));
      for (const auto& tc : map->tile_calls) {
        add(tc.inputs.capacity(), sizeof(size_t));
        add(tc.function_name.capacity());
        add(tc.interval_unit.capacity());
        add(tc.interval_raw_amount.capacity());
      }
      add(map->result_slots.capacity(), sizeof(size_t));
      for (const auto& item : map->items) account_scalar(item);
      account_stage_program(map->stage_program);
    }
    if (const auto* w = n.Window(); w && w->spec) {
      add(1, sizeof(LambWindow::Spec));
      add(w->spec->outputs.capacity(), sizeof(NamedExpression) + 96);
    }
    add(n.provided_order.capacity(), sizeof(LambOrderKey));
    if (n.partition_chain)
      add(n.partition_chain->spec.keys.capacity(), sizeof(LambHashKey));
    if (auto r = n.Reduction()) {
      add(1, sizeof(LambReduction));
      if (r->spec) {
        add(1, sizeof(LambReduceSpec));
        add(r->spec->explain.capacity());
        add(r->spec->groups.capacity() + r->spec->outputs.capacity(),
            sizeof(NamedExpression) + 96);
        add(size_t(bool(r->spec->having)), sizeof(Expression) + 96);
      }
      if (r->topk_hint) {
        add(1, sizeof(HighTopKHint));
        add(r->topk_hint->keys.capacity(), sizeof(HighTopKHint::Key));
      }
      add(r->transitions.capacity(), sizeof(LambReduction::Transition));
      add(r->child_stages.capacity(), sizeof(LambProjectionStage::Item));
      for (const auto& item : r->child_stages) account_scalar(item);
      add(r->key_stages.capacity(), sizeof(LambProjectionStage::Item));
      for (const auto& item : r->key_stages) account_scalar(item);
      add(r->finalizers.capacity(), sizeof(NamedExpression) + 96);
      if (r->bindings) {
        const auto& b = *r->bindings;
        add(1, sizeof(StateBindings));
        add(b.states.capacity() + b.updates.capacity(), sizeof(size_t));
        add(b.exact_input.capacity() / 8);
      }
    }
    if (n.Scan()) {
      add(1, sizeof(HighScan));
      add(n.Scan()->schema.ColumnCount(), sizeof(Column));
      if (n.Scan()->projection)
        add(n.Scan()->projection->capacity(), sizeof(slot_t));
      add(n.Scan()->column_ndv.capacity(), sizeof(size_t));
      auto values = [&](const auto& keys) {
        for (const auto& value : keys) add(EstimateValueMemoryBytes(value));
      };
      values(n.Scan()->begin);
      values(n.Scan()->end);
      for (const auto& pair : n.Scan()->points) {
        values(pair.first);
        values(pair.second);
      }
      for (const auto& range : n.Scan()->ranges) {
        values(range.begin_key);
        values(range.end_key);
      }
    }
    if (const auto& join = n.Join()) {
      add(1, sizeof(HighJoin));
      for (const auto* keys : {&join->left_keys, &join->right_keys}) {
        add(keys->capacity(), sizeof(ColumnName));
        for (const auto& key : *keys) {
          add(key.schema.capacity());
          add(key.name.capacity());
        }
      }
    }
    if (const auto& fj = n.FreeJoin()) {
      add(1, sizeof(HighFreeJoin));
      add(fj->atoms.capacity(), sizeof(HighFreeJoin::Atom));
      add(fj->levels.capacity(), sizeof(HighFreeJoin::Level));
      add(fj->output_map.capacity(), sizeof(HighFreeJoin::OutputRef));
    }
    if (n.Source()) add(1, sizeof(HighSource));
    if (n.Apply()) {
      add(1, sizeof(LambApply));
      add(n.Apply()->alias.capacity());
    }
    if (n.Loop()) {
      add(1, sizeof(LambLoop));
      add(n.Loop()->work.ColumnCount(), sizeof(Column));
    }
    if (n.Values())
      for (const auto& row : *n.Values()) add(EstimateRowMemoryBytes(row));
  }
  add(transfers.capacity(), sizeof(HighTransfer));
  for (const auto& t : transfers)
    add(t.key_types.size(), sizeof(ValueType) + 2 * sizeof(slot_t));
  return total;
}

namespace {
using Mask = HighProgram::Mask;
// True when a small (<= 16) join build estimate may come from unknown,
// unmeasured, or stale scan statistics, or from a fixed-multiplier operator
// (recursive CTE, UNNEST, APPLY, DELTA), rather than a fresh measurement.
bool IsFreshMeasuredEmptyScan(const LambOp& op) {
  if (op.op != HighOp::kScan) return false;
  const auto& scan = op.Scan();
  return scan && scan->table && scan->stats_measured && scan->stats_rows == 0 &&
         scan->generation != 0 &&
         scan->generation == scan->table->LayoutGeneration();
}

bool HasUnreliableBuildCardinality(const HighProgram& high, size_t root) {
  using Basis = LambCardinality::Basis;
  const auto code = high.Instructions();
  std::vector<uint8_t> visited(code.size(), 0);
  std::vector<size_t> stack{root};
  visited[root] = 1;
  while (!stack.empty()) {
    const size_t cur = stack.back();
    stack.pop_back();
    const auto& c = high.Cardinality(cur);
    if (c.basis == Basis::kExact || (c.upper_bound && *c.upper_bound <= 16))
      continue;
    const auto& op = code[cur];
    if (IsFreshMeasuredEmptyScan(op)) continue;
    // A 1-input filter (e.g. HAVING with a scalar subquery), map, or alias
    // cannot emit more rows than its input; inspect the input instead of
    // escalating unknown selectivity to the 64 MiB unknown-card floor.
    const bool non_expanding_unary =
        (op.op == HighOp::kFilter || op.op == HighOp::kMap ||
         op.op == HighOp::kAlias) &&
        op.inputs.size() == 1;
    if ((c.basis == Basis::kUnknown || !c.rows) && !non_expanding_unary) {
      return true;
    }
    switch (op.op) {
      case HighOp::kDelta:
      case HighOp::kRecursiveCte:
      case HighOp::kApply:
      case HighOp::kUnnest:
        return true;
      case HighOp::kScan: {
        const auto& scan = op.Scan();
        if (!scan || !scan->table || !scan->stats_measured ||
            scan->generation == 0 ||
            scan->generation != scan->table->LayoutGeneration()) {
          return true;
        }
        break;
      }
      case HighOp::kIndexScan:
      case HighOp::kIndexOnlyScan: {
        // Derived index-range stats intentionally zero layout_generation_;
        // require measured stats and check generation only when preserved.
        const auto& scan = op.Scan();
        if (!scan || !scan->table || !scan->stats_measured ||
            (scan->generation != 0 &&
             scan->generation != scan->table->LayoutGeneration())) {
          return true;
        }
        break;
      }
      default:
        break;
    }
    for (const auto& edge : op.inputs) {
      if (!visited[edge.producer]) {
        visited[edge.producer] = 1;
        stack.push_back(edge.producer);
      }
    }
  }
  return false;
}

// Every producer owns its blocking state once. Per-input buffers (e.g.
// INTERSECT's two inputs) are charged to the consuming instruction.
size_t WorkingSet(const HighProgram& high, size_t id) {
  using namespace high_detail;
  const auto code = high.Instructions();
  const auto& n = code[id];
  const auto& out = high.Cardinality(id);
  auto bytes = [&](size_t i, size_t extra = 0) {
    return EstimateRowSetMemoryBytes(high.Cardinality(i).rows.value_or(0),
                                     code[i].schema.ColumnCount(), extra);
  };
  auto floor = [&](size_t i, size_t estimate) {
    const auto& c = high.Cardinality(i);
    if (!c.KnownEmpty() && (!c.rows || !estimate))
      return std::max(estimate, kUnknownCardinalityGrantFloor);
    return estimate;
  };
  if (n.op == HighOp::kSet) {
    size_t total = 0;
    if (n.Set()->operation != SetOperationKind::kUnionAll)
      for (const auto& e : n.inputs)
        total = SaturatingAdd(total, floor(e.producer, bytes(e.producer, 32)));
    return total;
  }
  if (n.op == HighOp::kRecursiveCte) return floor(id, bytes(id, 32));
  if (n.op == HighOp::kBitmapScan || n.op == HighOp::kMultiIndexCoveringScan) {
    // OocBitmapScanSource divides OperatorBudgetBytes() evenly across
    // ranges.size() ExternalSorters, each storing 3-column encoded
    // RowPosition keys (plus covered payload columns for covering scans).
    // Size from the sum of scanned index rows (access_rows), not output-only.
    const size_t scanned =
        std::max(out.rows.value_or(0), out.access_rows.value_or(0));
    const size_t range_count =
        n.Scan() ? std::clamp<size_t>(n.Scan()->ranges.size(), 1, 16) : 1;
    const size_t entry_cols = n.op == HighOp::kMultiIndexCoveringScan
                                  ? SaturatingAdd(3, n.schema.ColumnCount())
                                  : 3;
    const size_t base = EstimateRowSetMemoryBytes(scanned, entry_cols);
    return SaturatingMul(base, SaturatingMul(range_count, 2));
  }
  if (n.op == HighOp::kApply)
    return n.inputs.empty() ? floor(id, bytes(id))
                            : floor(n.inputs.front().producer, bytes(id));
  if (n.inputs.empty()) return 0;
  const size_t src = n.inputs.front().producer;
  const auto& in = high.Cardinality(src);
  const size_t cols = std::max<size_t>(1, code[src].schema.ColumnCount());
  const size_t rows = in.rows.value_or(0);
  switch (n.op) {
    case HighOp::kOrder:
    case HighOp::kIncrementalSort:
      return floor(src, bytes(src));
    case HighOp::kWindow: {
      // OocWindowSink spills at B_op / 2 and buffers input plus window output
      // columns (with sort/materialization and chained-stage headroom).
      const size_t win_cols = std::max<size_t>(cols, n.schema.ColumnCount());
      const size_t base = EstimateRowSetMemoryBytes(rows, win_cols, 64);
      return floor(src, SaturatingMul(base, 4));
    }
    case HighOp::kTopN: {
      const auto& top = *n.TopN();
      if (top.with_ties) return floor(src, bytes(src));
      const size_t cap = SaturatingAdd(top.limit, top.offset);
      size_t count = std::min(cap, in.rows.value_or(cap));
      if (in.upper_bound) count = std::min(count, *in.upper_bound);
      size_t est = EstimateRowSetMemoryBytes(count, cols);
      return in.rows ? est : std::max(est, size_t{4} << 20);
    }
    case HighOp::kDistinct:
      return floor(src, std::max(bytes(id, 32), bytes(src, 32)));
    case HighOp::kSample:
      return n.Source()->sample->method == TableSampleMethod::kReservoir
                 ? floor(src, bytes(id, 32))
                 : 0;
    case HighOp::kJoin: {
      if (n.inputs.size() != 2) return 0;
      const bool equi = !n.inputs[0].keys.empty();
      const size_t side =
          equi && n.Join()->build_left ? src : n.inputs[1].producer;
      const auto& build = high.Cardinality(side);
      const size_t extra = equi ? 32 : 0;
      const size_t schema_cols = code[side].schema.ColumnCount();
      // PipelineLowering prunes dead build columns via liveness; fall back to
      // schema width when liveness has not populated `side` yet (e.g. inside
      // BindRegions before AnalyzeLiveness runs).
      const size_t live_cols = code[side].live.size() == schema_cols
                                   ? LambColumnDemand::Count(code[side].live)
                                   : 0;
      const size_t build_cols = live_cols > 0 ? live_cols : schema_cols;
      const bool reliable_build =
          !build.KnownEmpty() &&
          build.basis != LambCardinality::Basis::kUnknown &&
          build.rows.has_value() && !HasUnreliableBuildCardinality(high, side);
      const bool small_bounded =
          build.upper_bound.has_value() && *build.upper_bound <= 16;
      size_t total = 0;
      if (IsFreshMeasuredEmptyScan(code[side])) {
        total = 0;
      } else if (small_bounded) {
        const size_t est =
            EstimateRowSetMemoryBytes(*build.upper_bound, build_cols, extra);
        total = SaturatingMul(est, 2);
      } else if (!build.KnownEmpty() &&
                 (build.basis == LambCardinality::Basis::kUnknown ||
                  (!reliable_build && build.rows.value_or(0) <= 16))) {
        // With TryGrow (MB-3) in place, start unknown/unreliable builds at a
        // bounded initial floor instead of 64 MiB * 4/16 (R1-1).
        total = size_t{4} << 20;
      } else {
        const size_t raw = EstimateRowSetMemoryBytes(build.rows.value_or(0),
                                                     build_cols, extra);
        const size_t est = floor(side, raw);
        // 2x covers OocHashBuildSink's B_op / 2 spill threshold; TryGrow (MB-3)
        // expands from idle headroom on multi-join cardinality underestimates,
        // avoiding the stale 16x/4x pre-reservation.
        total = SaturatingMul(est, 2);
      }
      // Each resident hash build holds an ActiveConsumerGuard (dividing the
      // query grant across concurrent consumers) and needs >= 2 MiB of
      // OperatorBudgetBytes() for the fast build index; match kReduce's 4 MiB
      // minimum floor on non-empty builds instead of 64 MiB * 4/16.
      return build.KnownEmpty() ? total : std::max(total, size_t{4} << 20);
    }
    case HighOp::kBandJoin: {
      if (n.inputs.size() != 2 || !n.Join()) {
        return 0;
      }
      if (n.Join()->ie_left_expr2 == nullptr) {
        // Plain OocBandJoinSource buffers the right input plus an optional
        // matched bitset for RIGHT/FULL outer joins.
        const size_t right = n.inputs[1].producer;
        const size_t right_rows = high.Cardinality(right).rows.value_or(0);
        const bool track_right = n.Join()->kind == JoinKind::kRightOuter ||
                                 n.Join()->kind == JoinKind::kFullOuter;
        const size_t bitset_bytes =
            track_right ? (right_rows / 8 + (right_rows % 8 != 0 ? 1 : 0)) : 0;
        return SaturatingAdd(SaturatingMul(floor(right, bytes(right, 16)), 2),
                             bitset_bytes);
      }
      // OocIEJoinSource splits OperatorBudgetBytes() across left/right
      // ExternalSorters and the in-memory right block bitset.
      const size_t total = SaturatingAdd(
          floor(src, bytes(src, 32)),
          floor(n.inputs[1].producer, bytes(n.inputs[1].producer, 32)));
      return SaturatingMul(total, 4);
    }
    case HighOp::kFreeJoin: {
      if (!n.FreeJoin() || n.inputs.size() < 3) return 0;
      size_t total = 0;
      for (const auto& edge : n.inputs) {
        total = SaturatingAdd(total,
                              floor(edge.producer, bytes(edge.producer, 32)));
      }
      return std::max(SaturatingMul(total, 4), size_t{4} << 20);
    }
    case HighOp::kReduce: {
      const auto& spec = *n.ReduceSpec();
      const Schema& in_schema = code[src].schema;
      bool has_collection_retain = false;
      bool has_distinct_retain = false;
      for (const auto& col : spec.outputs) {
        if (!col.expression || col.expression->Type() != TypeTag::kAggregateExp)
          continue;
        const auto& agg = col.expression->AsAggregateExpression();
        if (OocGroupAggSink::IsBoundedAggregate(agg, in_schema)) continue;
        const auto t = agg.GetType();
        if (agg.Distinct() && !agg.HasInnerGroupBy() &&
            !agg.NeedsGroupContext() &&
            (t == AggregationType::kCount || t == AggregationType::kSum ||
             t == AggregationType::kAvg)) {
          has_distinct_retain = true;
        } else {
          has_collection_retain = true;
        }
      }
      const bool retain = has_collection_retain || has_distinct_retain;
      if (spec.groups.empty() && !retain) return 0;
      const size_t width = n.schema.ColumnCount();
      const size_t access = in.access_rows.value_or(0);
      constexpr size_t kMinReduceFloor = size_t{4} << 20;
      constexpr size_t kPerWorkerFloor = size_t{2} << 20;
      const size_t groups = out.rows.value_or(0);
      size_t est = EstimateRowSetMemoryBytes(groups, width, 64);
      const bool unreliable_src = HasUnreliableBuildCardinality(high, src);
      const bool reliable_groups =
          !in.KnownEmpty() && out.rows.has_value() &&
          out.basis != LambCardinality::Basis::kUnknown && !unreliable_src;
      const size_t groups_upper =
          reliable_groups
              ? std::max<size_t>(
                    1, rows > 0
                           ? std::min(std::max(groups, spec.group_domain), rows)
                           : std::max(groups, spec.group_domain))
              : std::max(groups, std::max(rows, access));
      size_t group_table_est = est;
      // Worker-local buffers and merging still need space when the expected
      // number of distinct keys is very small, without reserving O(input_rows)
      // for low-NDV GROUP BY (MA-10, XC-09b).
      if (!in.KnownEmpty()) {
        const size_t row_bytes =
            EstimateRowSetMemoryBytes(1, std::max<size_t>(1, width), 64);
        const size_t dop = std::max<size_t>(
            1, ParallelWorkerCount(std::max<size_t>(1, rows / 4096)));
        if (reliable_groups) {
          // Each parallel worker maintains its own partial group table bounded
          // by both the group domain and its share of input rows. Skip scaling
          // ungrouped, DISTINCT, and collection aggregates so their working
          // sets stay bounded by their dedicated estimators below.
          size_t table_groups = groups_upper;
          if (!spec.groups.empty() && !has_distinct_retain &&
              !has_collection_retain && dop > 1) {
            const size_t per_worker_groups =
                rows > 0 ? std::min(groups_upper, 1 + (rows - 1) / dop)
                         : groups_upper;
            table_groups = SaturatingMul(per_worker_groups, dop);
          }
          group_table_est =
              std::max(group_table_est, SaturatingMul(table_groups, row_bytes));
        } else {
          // Avoid 4-19x over-reservation on unreliable cardinality (NA-3);
          // TryGrow expands from this initial estimate if needed.
          group_table_est =
              std::max(group_table_est,
                       EstimateRowSetMemoryBytes(groups_upper, width, 24));
        }
        est = std::max(
            group_table_est,
            std::max(kMinReduceFloor, SaturatingMul(dop, kPerWorkerFloor)));
      }
      if (has_collection_retain) {
        est = std::max(est, SaturatingMul(bytes(src, 128), 4));
        est = std::max(est, SaturatingMul(std::max(rows, access / 2),
                                          SaturatingMul(cols, 128)));
      } else if (has_distinct_retain && !in.KnownEmpty()) {
        // Size pure DISTINCT aggregates from their actual distinct-input
        // columns and estimated NDV (instead of all scan columns * access/2),
        // keeping 4x headroom for B_op/2 spill thresholds and worker merge.
        const bool reliable_input =
            in.rows.has_value() &&
            in.basis != LambCardinality::Basis::kUnknown && !unreliable_src;
        const size_t row_upper = reliable_input ? rows : std::max(rows, access);
        auto resolve_scan_ndv = [&](size_t slot) -> std::optional<size_t> {
          size_t cur = src;
          while (true) {
            const auto& op = code[cur];
            if (op.op == HighOp::kFilter) {
              if (op.inputs.empty()) return std::nullopt;
              cur = op.inputs.front().producer;
              continue;
            }
            if (op.op == HighOp::kAlias) {
              if (op.inputs.empty()) return std::nullopt;
              const size_t parent = op.inputs.front().producer;
              if (code[parent].schema.ColumnCount() != op.schema.ColumnCount())
                return std::nullopt;
              cur = parent;
              continue;
            }
            if (op.op == HighOp::kMap) {
              if (op.inputs.empty() || slot >= op.columns.size())
                return std::nullopt;
              const size_t parent = op.inputs.front().producer;
              auto mapped = high_detail::ResolveColumnExprOffset(
                  code[parent].schema, op.columns[slot].expression);
              if (!mapped) return std::nullopt;
              slot = *mapped;
              cur = parent;
              continue;
            }
            if ((op.op == HighOp::kScan || op.op == HighOp::kIndexScan ||
                 op.op == HighOp::kIndexOnlyScan) &&
                op.Scan() && op.Scan()->stats_measured &&
                slot < op.Scan()->column_ndv.size() &&
                op.Scan()->column_ndv[slot] > 0) {
              return op.Scan()->column_ndv[slot];
            }
            return std::nullopt;
          }
        };
        auto distinct_entry_bytes = [](const Column& c) -> size_t {
          if (c.Type() == ValueType::kDouble) return 32;
          if ((c.Type() == ValueType::kInt64 && !c.IsUnsigned()) ||
              c.Type() == ValueType::kDate || c.Type() == ValueType::kTime) {
            return 40;
          }
          return EstimateRowSetMemoryBytes(1, 1, 64);
        };
        size_t distinct_bytes = 0;
        for (const auto& col : spec.outputs) {
          if (!col.expression ||
              col.expression->Type() != TypeTag::kAggregateExp)
            continue;
          const auto& agg = col.expression->AsAggregateExpression();
          if (!agg.Distinct() ||
              OocGroupAggSink::IsBoundedAggregate(agg, in_schema))
            continue;
          const auto slot =
              high_detail::ResolveColumnExprOffset(in_schema, agg.Child());
          const size_t entry_bytes =
              slot ? distinct_entry_bytes(in_schema.GetColumn(*slot))
                   : EstimateRowSetMemoryBytes(1, 1, 64);
          size_t items = row_upper;
          if (slot && reliable_input) {
            if (const auto ndv = resolve_scan_ndv(*slot)) {
              if (spec.groups.empty()) {
                items = std::min(items, *ndv);
              } else if (reliable_groups) {
                items = std::min(items, SaturatingMul(groups_upper, *ndv));
              }
            }
          }
          distinct_bytes =
              SaturatingAdd(distinct_bytes, SaturatingMul(items, entry_bytes));
        }
        est = std::max(est, SaturatingAdd(group_table_est,
                                          SaturatingMul(distinct_bytes, 4)));
      } else if (spec.having && rows) {
        // HAVING filters after construction of the group table.
        est = std::max(est, EstimateRowSetMemoryBytes(
                                std::max<size_t>(1, rows / 4), width, 64));
      }
      for (size_t k = 0; k < std::min(spec.groups.size(), width); ++k) {
        if (n.schema.GetColumn(k).Type() != ValueType::kVarChar) continue;
        const size_t row_bytes = std::max<size_t>(128, SaturatingMul(cols, 48));
        const size_t est_groups = std::max(groups, spec.group_domain);
        const bool reliable_ndv =
            out.basis != LambCardinality::Basis::kUnknown && est_groups > 0 &&
            rows > 0 && !HasUnreliableBuildCardinality(high, src);
        if (reliable_ndv) {
          const size_t row_cap = std::max(rows, access);
          const size_t bounded_groups =
              row_cap > 0 ? std::min(est_groups, row_cap) : est_groups;
          // 4x covers string arena, hash table load factor, and B_op / 2 spill
          // headroom without reserving 256 MiB for low-NDV VARCHAR keys.
          est = std::max(
              est, SaturatingMul(bounded_groups, SaturatingMul(row_bytes, 4)));
        } else {
          est = std::max(est, SaturatingMul(access, row_bytes));
          if (!in.KnownEmpty() && (!access || !rows || access >= 4096))
            est = std::max(est, kMinReduceFloor);
        }
        break;
      }
      if (!in.KnownEmpty() && (out.basis == LambCardinality::Basis::kUnknown ||
                               in.basis == LambCardinality::Basis::kUnknown)) {
        return std::max(est, kMinReduceFloor);
      }
      return floor(src, est);
    }
    default:
      return 0;
  }
}

const char* OpName(HighOp op) {
  switch (op) {
    case HighOp::kCommand:
      return "command";
    case HighOp::kVectorScan:
      return "vector_scan";
    case HighOp::kInvalid:
      return "invalid";
    case HighOp::kScan:
      return "scan";
    case HighOp::kIndexScan:
      return "indexscan";
    case HighOp::kIndexOnlyScan:
      return "indexonlyscan";
    case HighOp::kBitmapScan:
      return "bitmapscan";
    case HighOp::kMultiIndexCoveringScan:
      return "multiindexcoveringscan";
    case HighOp::kMinMaxIndex:
      return "minmaxindex";
    case HighOp::kDelta:
      return "delta";
    case HighOp::kPublishedInput:
      return "published_input";
    case HighOp::kValues:
      return "values";
    case HighOp::kDummyScan:
      return "dummyscan";
    case HighOp::kEmpty:
      return "empty";
    case HighOp::kFilter:
      return "filter";
    case HighOp::kMap:
      return "map";
    case HighOp::kAlias:
      return "alias";
    case HighOp::kSlice:
      return "slice";
    case HighOp::kOrder:
      return "order";
    case HighOp::kIncrementalSort:
      return "incrementalsort";
    case HighOp::kTopN:
      return "topn";
    case HighOp::kDistinct:
      return "distinct";
    case HighOp::kUniqueAdjacent:
      return "uniqueadjacent";
    case HighOp::kSkipScanDistinct:
      return "skipscandistinct";
    case HighOp::kReduce:
      return "reduce";
    case HighOp::kWindow:
      return "window";
    case HighOp::kJoin:
      return "join";
    case HighOp::kMergeJoin:
      return "mergejoin";
    case HighOp::kBandJoin:
      return "bandjoin";
    case HighOp::kLateMaterializationJoin:
      return "latematerializationjoin";
    case HighOp::kFreeJoin:
      return "freejoin";
    case HighOp::kSet:
      return "set";
    case HighOp::kSample:
      return "sample";
    case HighOp::kUnnest:
      return "unnest";
    case HighOp::kApply:
      return "apply";
    case HighOp::kRecursiveCte:
      return "recursivecte";
  }
  return "invalid";
}
void All(Mask& mask) {
  for (auto& col : mask) col |= LambColumnDemand::kValue;
}

bool Opaque(const Expression& e, bool bound) {
  return e &&
         ((!bound && e->Type() == TypeTag::kQueryExp) ||
          e->Type() == TypeTag::kLambdaExp ||
          std::ranges::any_of(ExpressionChildren(e), [bound](const auto& kid) {
            return Opaque(kid, bound);
          }));
}

void Require(Mask& mask, const Schema& schema, const ColumnName& name,
             uint8_t demand) {
  const int offset = schema.Offset(name);
  if (offset < 0 || std::cmp_greater_equal(offset, mask.size())) {
    All(mask);
  } else {
    mask[static_cast<size_t>(offset)] |= demand;
  }
}

// Propagate observations to each operand independently. The computation
// and its guards stay in place, including calls which can report errors.
void ReadScalar(Mask& mask, const Schema& schema, const Expression& e) {
  if (!e) return;
  const auto direct = [](const Expression& child) {
    return child && child->Type() == TypeTag::kColumnValue;
  };
  auto observe = [&](const Expression& col, uint8_t demand) {
    Require(mask, schema, col->AsColumnValue().GetColumnName(), demand);
  };
  using D = LambColumnDemand;
  using enum TypeTag;
  if (direct(e)) return observe(e, D::kValue);
  if (e->Type() == kUnaryExp) {
    const auto& op = e->AsUnaryExpression();
    if ((op.Op() == UnaryOperation::kIsNull ||
         op.Op() == UnaryOperation::kIsNotNull) &&
        direct(op.Child()))
      return observe(op.Child(), D::kNull);
    return ReadScalar(mask, schema, op.Child());
  }
  if (e->Type() == kBinaryExp || e->Type() == kCaseExp ||
      e->Type() == kCastExp || e->Type() == kInExp) {
    for (const auto& child : ExpressionChildren(e))
      ReadScalar(mask, schema, child);
    return;
  }
  if (e->Type() == kFunctionCallExp) {
    const auto& call = e->AsFunctionCallExpression();
    const auto& args = call.Args();
    if (args.size() == 1 && direct(args.front())) {
      const auto slot =
          schema.Offset(args.front()->AsColumnValue().GetColumnName());
      if (slot >= 0) {
        const auto type = schema.GetColumn(slot).Type();
        if (LambScalar::SliceInput(type) &&
            LambScalar::ByteLength(call.FuncId(), type))
          return observe(args.front(), D::kByteLength | D::kNull);
      }
    }
    // Other functions can have non-value operands such as date parts.
    // Keep their declared dependency set unless all arguments are values.
    using F = ScalarFunctionId;
    switch (call.FuncId()) {
      case F::kIf:
      case F::kCoalesce:
      case F::kIfnull:
      case F::kNullif:
      case F::kIferror:
      case F::kNulliferror:
      case F::kIserror:
        for (const auto& arg : args) ReadScalar(mask, schema, arg);
        return;
      default:
        break;
    }
  }
  // COUNT(*) consumes the row domain, not a column called "*". Keep
  // dependencies of modifiers (FILTER, inner ORDER BY, etc.) and captures.
  const auto* aggregate =
      e->Type() == kAggregateExp ? &e->AsAggregateExpression() : nullptr;
  const bool star = aggregate && LambAggregateTraits::CountStar(*aggregate);
  if (aggregate && !star && aggregate->GetType() == AggregationType::kCount &&
      LambAggregateTraits::Simple(*aggregate) && direct(aggregate->Child()))
    return observe(aggregate->Child(), D::kNull);
  for (const auto& col : e->TouchedColumns()) {
    if (!star || col.name != "*") Require(mask, schema, col, D::kValue);
  }
}

void Read(Mask& mask, const Schema& schema, const Expression& e,
          const LambOp& node) {
  if (!e) return;
  if (Opaque(e, !node.regions.empty())) {
    All(mask);
    return;
  }
  ReadScalar(mask, schema, e);
  for (const auto& r : node.regions) {
    for (auto slot : r.captures) {
      if (slot >= mask.size()) {
        All(mask);
        return;
      }
      mask[slot] |= LambColumnDemand::kValue;
    }
  }
}

// Removing a blocking operator also removes its obligation to drain the
// input before the first output. Even a downstream LIMIT 0 must not hide
// an error or an effect. Recheck the structural witness on public IR too.
bool CanForwardSingleton(std::span<const LambOp> code, const LambOp& node) {
  using enum HighOp;
  if (node.inputs.size() != 1 || !node.regions.empty() || node.shared_cte ||
      node.ContainsParameterSlots())
    return false;
  if (node.op == kOrder || node.op == kTopN) {
    if (node.Bounds().offset || node.OrderKeys().empty() ||
        (node.TopN() && (!node.TopN()->limit || node.TopN()->with_ties)))
      return false;
    for (const auto& key : node.OrderKeys())
      if (!key.column_slot) return false;
  } else if ((node.op != kDistinct && node.op != kUniqueAdjacent) ||
             !node.Distinct()->Readers().empty()) {
    return false;
  }
  size_t id = node.inputs.front().producer;
  if (node.schema != code[id].schema) return false;
  bool bounded = false;
  for (;;) {
    const auto& src = code[id];
    if (src.shared_cte || !src.regions.empty() || src.ContainsParameterSlots())
      return false;
    if (src.op == kDummyScan || src.op == kEmpty) return true;
    if (src.op == kValues) return bounded || src.Values()->size() <= 1;
    if (src.inputs.size() != 1) return false;
    id = src.inputs.front().producer;
    if (src.singleton_identity) return true;
    if (src.op == kSlice) {
      bounded |= src.Bounds().limit.value_or(SIZE_MAX) <= 1;
    } else if ((src.op != kAlias && src.op != kMap && src.op != kFilter) ||
               !src.Evaluation(code[id].schema)
                    .CanDiscard(LambEvaluation::Scope::kRow)) {
      return false;
    }
  }
}

bool ProvidesPrefix(const LambOp& input, std::span<const HighOrderKey> prefix) {
  if (prefix.empty() || prefix.size() > input.provided_order.size())
    return false;
  for (size_t i = 0; i < prefix.size(); ++i) {
    const auto& have = input.provided_order[i];
    const auto& need = prefix[i];
    if (need.column_slot != have.slot || need.ascending != have.ascending ||
        need.nulls_first.value_or(need.ascending) !=
            have.nulls_first.value_or(have.ascending) ||
        need.collation != have.collation)
      return false;
  }
  return true;
}

bool IncrementalSortPrefixProven(const LambOp& node, const LambOp& input) {
  if (ProvidesPrefix(input, node.OrderKeys())) return true;
  const auto* inc = std::get_if<LambIncrementalSort>(&node.attrs);
  if (!inc || !inc->planner_prefix_proven || node.shared_cte ||
      input.shared_cte || node.OrderKeys().empty()) {
    return false;
  }
  return std::ranges::all_of(node.OrderKeys(), [&](const HighOrderKey& term) {
    return term.column_slot && *term.column_slot < input.schema.ColumnCount();
  });
}

bool CoversPartition(const LambOp& window, const LambOp& input);
std::optional<LambDistinct::Slots> AdjacentKeys(const LambOp& op,
                                                const LambOp& input);

bool ValidOperands(const LambOp& n) {
  const auto arity = n.inputs.size();
  const bool plain = std::holds_alternative<std::monostate>(n.attrs);
  if (n.Join() && n.Join()->kind > JoinKind::kSingle) return false;
  switch (n.op) {
    case HighOp::kCommand: {
      if (arity || !n.Command() || n.schema.ColumnCount()) return false;
      const auto [op, mode] = *n.Command();
      if (StatementTypeName(op) == "Unknown") return false;
      const bool write = op == StatementType::kInsert ||
                         op == StatementType::kUpdate ||
                         op == StatementType::kDelete;
      switch (mode) {
        case HighCommand::Mode::kStatement:
        case HighCommand::Mode::kExplain:
          // The SQL binder reports unsupported EXPLAIN targets without
          // performing their effects.
          return true;
        case HighCommand::Mode::kReplay:
          return write || op == StatementType::kSelect;
      }
      return false;
    }
    case HighOp::kVectorScan:
      return !arity && n.Scan() && n.Scan()->table && n.Scan()->vector_search &&
             n.Scan()->vector_search->query.IsVector() &&
             !n.Scan()->vector_search->index_name.empty() &&
             n.Scan()->vector_search->top_k;
    case HighOp::kIndexScan:
    case HighOp::kIndexOnlyScan:
    case HighOp::kSkipScanDistinct:
      if (!n.Scan() || !n.Scan()->index) return false;
      [[fallthrough]];
    case HighOp::kScan:
    case HighOp::kBitmapScan:
    case HighOp::kMultiIndexCoveringScan:
      return !arity && n.Scan() && n.Scan()->table &&
             std::ranges::all_of(n.Scan()->ranges, [](const auto& r) {
               return r.index != nullptr;
             });
    case HighOp::kPublishedInput:
      return !arity && n.ResultType(1) == LambType::kReady;
    case HighOp::kValues:
      return !arity && n.Values();
    case HighOp::kInvalid:
      return false;
    case HighOp::kDelta:
      return (plain || n.Feedback()) && !arity && !n.label.empty();
    case HighOp::kDummyScan:
    case HighOp::kEmpty:
      return plain && !arity;
    case HighOp::kJoin:
      return n.Join() && (arity == 2 || (arity == 1 && n.Join()->table));
    case HighOp::kMergeJoin:
    case HighOp::kBandJoin:
      return arity == 2 && n.Join();
    case HighOp::kLateMaterializationJoin:
      return arity == 1 && n.Join() && n.Join()->kind == JoinKind::kInner;
    case HighOp::kFreeJoin:
      return arity >= 3 && n.FreeJoin() &&
             n.FreeJoin()->atoms.size() == arity &&
             !n.FreeJoin()->levels.empty();
    case HighOp::kAlias:
      return arity == 1 && n.Source();
    case HighOp::kSample:
      return arity == 1 && n.Source() && n.Source()->sample;
    case HighOp::kUnnest:
      return arity <= 1 && n.Source();
    case HighOp::kApply:
      return n.Apply() && n.Apply()->kind <= JoinKind::kSingle &&
             arity == size_t(n.Apply()->has_outer) + n.Apply()->has_inner;
    case HighOp::kRecursiveCte:
      return n.Loop() && arity <= 2;
    case HighOp::kSet:
      return n.Set() && n.Set()->operation <= SetOperationKind::kExceptAll;
    case HighOp::kOrder:
      return arity == 1 && n.Ordering();
    case HighOp::kTopN:
      return arity == 1 && n.TopN() &&
             (!n.TopN()->with_ties || !n.OrderKeys().empty());
    case HighOp::kIncrementalSort:
      return arity == 1 && std::holds_alternative<LambIncrementalSort>(n.attrs);
    case HighOp::kSlice:
      return arity == 1 && std::holds_alternative<LambSlice>(n.attrs);
    case HighOp::kMinMaxIndex:
      return arity == 1 && std::holds_alternative<LambMinMax>(n.attrs);
    case HighOp::kDistinct:
    case HighOp::kUniqueAdjacent:
      return arity == 1 && n.Distinct();
    case HighOp::kWindow:
      return arity == 1 && n.Window() && n.Window()->spec;
    case HighOp::kReduce:
      return arity == 1 && n.ReduceSpec();
    case HighOp::kFilter:
      return arity == 1 && (plain || n.FilterStage());
    case HighOp::kMap:
      return arity == 1 && (plain || n.ProjectionStage());
    default:
      return plain && arity == 1;
  }
}
Status InvalidInstruction(size_t index, HighOp op, const std::string& reason) {
  return StatusError(
      StatusCode::kInvalidArgument,
      "HighIR %" + std::to_string(index) + " " + OpName(op) + ": " + reason);
}

bool HasJoinKeys(const LambOp& n) {
  return n.inputs.size() == 2 &&
         (n.op == HighOp::kJoin || n.op == HighOp::kMergeJoin ||
          n.op == HighOp::kBandJoin);
}

Status VerifyShape(std::span<const LambOp> code, size_t index) {
  const auto& n = code[index];
  auto invalid = [&](const std::string& why) {
    return InvalidInstruction(index, n.op, why);
  };
  for (const auto& key : n.provided_order)
    if (key.slot >= n.schema.ColumnCount())
      return invalid("provided order outside output");
  const auto& input = n.inputs.empty() || n.op == HighOp::kSet
                          ? n.schema
                          : code[n.inputs[0].producer].schema;
  if (const auto* minmax = std::get_if<LambMinMax>(&n.attrs);
      minmax && minmax->value_slot >= input.ColumnCount())
    return invalid("min/max value slot outside input");
  if (n.op == HighOp::kSet || n.op == HighOp::kAlias) {
    for (const auto& edge : n.inputs)
      if (code[edge.producer].schema.ColumnCount() != n.schema.ColumnCount())
        return invalid("input width differs from output");
  }
  for (auto terms : {n.OrderKeys(), n.SuffixKeys()}) {
    for (const auto& term : terms) {
      if (term.column_slot && *term.column_slot >= input.ColumnCount())
        return invalid("order slot outside input");
      if (!term.column_slot && !term.expression)
        return invalid("missing order operand");
    }
  }
  if (const auto* distinct = n.Distinct()) {
    for (auto slot : distinct->KeySlots())
      if (slot >= input.ColumnCount())
        return invalid("distinct slot outside input");
    for (const auto& e : distinct->Readers())
      if (!e) return invalid("missing distinct expression");
  }
  if (HasJoinKeys(n)) {
    if (n.Join()->left_keys.size() != n.Join()->right_keys.size())
      return invalid("different join key counts");
    if (n.op == HighOp::kBandJoin && n.Join()->left_keys.size() != 1)
      return invalid("band join needs one key");
    if (n.op == HighOp::kBandJoin) {
      const bool has_cmp2 = n.Join()->comparison2 != BinaryOperation{};
      const bool has_l2 = n.Join()->ie_left_expr2 != nullptr;
      const bool has_r2 = n.Join()->ie_right_expr2 != nullptr;
      if (has_cmp2 != has_l2 || has_l2 != has_r2) {
        return invalid("incomplete IEJoin secondary inequality");
      }
      if (has_cmp2) {
        const BinaryOperation op2 = n.Join()->comparison2;
        if (op2 != BinaryOperation::kLessThan &&
            op2 != BinaryOperation::kLessThanEquals &&
            op2 != BinaryOperation::kGreaterThan &&
            op2 != BinaryOperation::kGreaterThanEquals) {
          return invalid("IEJoin secondary comparison must be ordered");
        }
      }
    }
  }
  if (n.op == HighOp::kFreeJoin) {
    const auto& fj = n.FreeJoin();
    if (!fj) return invalid("missing free join metadata");
    const size_t arity = n.inputs.size();
    if (fj->atoms.size() != arity)
      return invalid("free join atom count differs from inputs");
    for (const auto& lvl : fj->levels) {
      if (lvl.vars.empty() || lvl.cover_atom >= arity)
        return invalid("invalid free join level");
      for (size_t pa : lvl.probe_atoms) {
        if (pa >= arity) return invalid("free join probe atom out of range");
      }
    }
    if (fj->output_map.size() != n.schema.ColumnCount())
      return invalid("free join output width mismatch");
    for (const auto& ref : fj->output_map) {
      if (ref.atom >= arity ||
          ref.col >= code[n.inputs[ref.atom].producer].schema.ColumnCount()) {
        return invalid("free join output reference out of range");
      }
    }
  }
  if (n.op == HighOp::kWindow) {
    if (n.schema.ColumnCount() !=
        input.ColumnCount() + n.Window()->spec->outputs.size())
      return invalid("window output width mismatch");
    for (const auto& item : n.Window()->spec->outputs) {
      if (!item.expression ||
          item.expression->Type() != TypeTag::kWindowFunctionExp)
        return invalid("window output is not a window call");
      auto st = relational_detail::ValidateWindowFunctionCall(
          item.expression->AsWindowFunctionCallExpression());
      if (!st.ok()) return invalid(st.GetMessage());
    }
  }
  return Status::kSuccess;
}

void BindGroupKeys(StateBindings& bindings, const LambOp& op,
                   const Schema& input) {
  for (const auto& group : op.ReduceSpec()->groups) {
    if (!high_detail::ResolveColumnExprOffset(input, group.expression))
      bindings.use = HighMultiplicity::Use::kEvaluatedRuns;
  }
}

void BindAggregate(StateBindings& bindings, const AggregateExpression& agg,
                   const Schema& input) {
  bindings.Define(&agg, input,
                  high_detail::ResolveColumnExprOffset(input, agg.Child()));
}

Status VerifyInput(std::span<const LambOp> code) {
  for (size_t i = 0; i < code.size(); ++i) {
    const auto& n = code[i];
    if (!n.regions.empty() || n.Feedback() || (n.Loop() && n.Loop()->terms))
      return InvalidInstruction(i, n.op,
                                "region edges must be bound by the program");
    if (n.op == HighOp::kCommand && code.size() != 1)
      return InvalidInstruction(
          i, n.op, "a statement effect must be the entire program");
    if (!ValidOperands(n))
      return InvalidInstruction(i, n.op,
                                "invalid input count or missing binding");
    for (const auto& edge : n.inputs) {
      if (edge.producer >= i)
        return InvalidInstruction(i, n.op, "input does not precede its use");
      if (edge.result != 0)
        return InvalidInstruction(i, n.op, "expected relation input");
    }
    RETURN_IF_FAIL(VerifyShape(code, i));
  }
  return Status::kSuccess;
}

}  // namespace

size_t LambCardinality::WorkRows() const {
  const auto est = EstimatedRows();
  return std::max(est ? est->value : size_t{0}, access_rows.value_or(0));
}

size_t LambCardinality::RequestedDop(size_t minimum) const {
  const auto& budget = ProcessMemoryBudget::Global();
  if (budget.AlwaysSpillEnabled() || KnownEmpty()) return 1;
  const auto work = WorkRows();
  constexpr size_t kMinRowsPerWorker = 16384;
  const auto tasks = work ? std::max<size_t>(1, work / kMinRowsPerWorker)
                          : high_detail::kMaxSizeT;
  size_t requested = ParallelWorkerCount(tasks);
  if (const auto bytes = budget.OpMemoryOverrideBytes(); bytes > 0)
    requested =
        QueryMemoryGrant::ComputeEffectiveDop(requested, bytes, minimum);
  return std::max<size_t>(1, requested);
}

namespace {
struct PartitionKeyInfo {
  LambHashSpec spec;
  std::vector<size_t> in_slots;
  std::vector<size_t> out_slots;
  // For kInner joins, right-side join key output slots are value-equivalent
  // to left-side join key output slots (neither can be NULL when !null_safe).
  std::vector<size_t> alt_out_slots;

  [[nodiscard]] bool MatchesOutSlots(
      std::span<const size_t> mapped) const noexcept {
    if (out_slots.size() != mapped.size()) return false;
    bool exact = true;
    for (size_t k = 0; k < mapped.size(); ++k) {
      if (out_slots[k] != mapped[k]) {
        exact = false;
        break;
      }
    }
    if (exact) return true;
    if (alt_out_slots.size() != mapped.size()) return false;
    for (size_t k = 0; k < mapped.size(); ++k) {
      if (mapped[k] != out_slots[k] && mapped[k] != alt_out_slots[k]) {
        return false;
      }
    }
    return true;
  }
};

[[nodiscard]] bool RequiresOrderPreservation(const LambOp& n) noexcept {
  switch (n.op) {
    case HighOp::kUniqueAdjacent:
    case HighOp::kSkipScanDistinct:
    case HighOp::kIncrementalSort:
    case HighOp::kMergeJoin:
    case HighOp::kBandJoin:
    case HighOp::kFreeJoin:
    case HighOp::kSlice:
      return true;
    case HighOp::kReduce: {
      const auto r = n.Reduction();
      return r && r->spec && (r->spec->ordered || r->spec->stream_aggregate);
    }
    case HighOp::kWindow: {
      const auto* w = n.Window();
      return w && w->partition_ordered;
    }
    default:
      return false;
  }
}

[[nodiscard]] std::optional<PartitionKeyInfo> ExtractPartitionKeys(
    std::span<const LambOp> code, size_t idx) {
  const auto& n = code[idx];
  if (n.shared_cte != 0 || !n.regions.empty() || n.singleton_identity ||
      !n.Completion(idx).has_value() || n.inputs.empty() ||
      !n.provided_order.empty() || RequiresOrderPreservation(n)) {
    return std::nullopt;
  }
  const auto& in_schema = code[n.inputs[0].producer].schema;
  auto push_key = [&](PartitionKeyInfo& info, size_t in_slot, size_t out_slot,
                      bool force_ci) -> bool {
    if (in_slot >= in_schema.ColumnCount() ||
        out_slot >= n.schema.ColumnCount())
      return false;
    const auto& in_col = in_schema.GetColumn(in_slot);
    const auto& out_col = n.schema.GetColumn(out_slot);
    if (in_col.Type() != out_col.Type() ||
        in_col.IsUnsigned() != out_col.IsUnsigned())
      return false;
    const Collation in_coll = static_cast<Collation>(in_col.GetCollation());
    const Collation out_coll = static_cast<Collation>(out_col.GetCollation());
    const Collation eff_coll =
        (force_ci || in_coll == Collation::kCaseInsensitive ||
         out_coll == Collation::kCaseInsensitive)
            ? Collation::kCaseInsensitive
            : in_coll;
    info.spec.keys.push_back(
        LambHashKey{in_slot, in_col.Type(), in_col.IsUnsigned(), eff_coll});
    info.in_slots.push_back(in_slot);
    info.out_slots.push_back(out_slot);
    return true;
  };

  PartitionKeyInfo info;
  if (n.op == HighOp::kReduce) {
    const auto r = n.Reduction();
    // LambReduceSpec::outputs holds only aggregate outputs; lowered kReduce
    // schemas lay out [groups[0..ng-1], outputs[0..no-1]] so group key k lives
    // at output slot k.
    if (!r || !r->spec || r->spec->groups.empty() ||
        r->spec->groups.size() + r->spec->outputs.size() !=
            n.schema.ColumnCount())
      return std::nullopt;
    for (size_t k = 0; k < r->spec->groups.size(); ++k) {
      const auto& expr = r->spec->groups[k].expression;
      if (!expr || expr->Type() != TypeTag::kColumnValue ||
          ContainsParameterSlot(expr))
        return std::nullopt;
      const auto in_slot =
          high_detail::ResolveColumnExprOffset(in_schema, expr);
      if (!in_slot) return std::nullopt;
      const bool ci =
          r->spec->case_insensitive ||
          CollationOfExpression(expr) == Collation::kCaseInsensitive;
      if (!push_key(info, *in_slot, k, ci)) return std::nullopt;
    }
    return info;
  }
  if (n.op == HighOp::kWindow) {
    const auto* w = n.Window();
    if (!w || !w->spec || w->spec->outputs.empty()) return std::nullopt;
    std::vector<const WindowFunctionCallExpression*> calls;
    calls.reserve(w->spec->outputs.size());
    for (const auto& col : w->spec->outputs) {
      if (!col.expression ||
          col.expression->Type() != TypeTag::kWindowFunctionExp)
        return std::nullopt;
      calls.push_back(&col.expression->AsWindowFunctionCallExpression());
    }
    const auto* parts = relational_detail::FindSharedPartitionKey(calls);
    if (!parts || parts->empty()) return std::nullopt;
    for (const auto& expr : *parts) {
      if (!expr || expr->Type() != TypeTag::kColumnValue ||
          ContainsParameterSlot(expr))
        return std::nullopt;
      const auto in_slot =
          high_detail::ResolveColumnExprOffset(in_schema, expr);
      if (!in_slot) return std::nullopt;
      const bool ci =
          CollationOfExpression(expr) == Collation::kCaseInsensitive;
      if (!push_key(info, *in_slot, *in_slot, ci)) return std::nullopt;
    }
    return info;
  }
  if (n.op == HighOp::kDistinct) {
    const auto* d = n.Distinct();
    if (!d || d->ordered) return std::nullopt;
    const auto& slots = d->KeySlots();
    if (slots.empty()) return std::nullopt;
    for (const slot_t s : slots) {
      if (!push_key(info, s, s, false)) return std::nullopt;
    }
    return info;
  }
  if (n.op == HighOp::kJoin) {
    const auto& j = n.Join();
    if (!j || j->lookup || j->nested_loop || j->semi_reduction ||
        !j->projection.empty() || n.inputs.size() != 2U ||
        n.inputs[0].keys.empty() ||
        n.inputs[0].keys.size() != n.inputs[1].keys.size() ||
        std::ranges::any_of(j->null_safe, [](bool s) { return s; })) {
      return std::nullopt;
    }
    if (j->kind != JoinKind::kInner && j->kind != JoinKind::kLeftOuter &&
        j->kind != JoinKind::kSemi && j->kind != JoinKind::kAnti) {
      return std::nullopt;
    }
    const Schema& right_schema = code[n.inputs[1].producer].schema;
    const size_t left_cols = in_schema.ColumnCount();
    const bool track_alt =
        j->kind == JoinKind::kInner &&
        left_cols + right_schema.ColumnCount() == n.schema.ColumnCount();
    for (size_t k = 0; k < n.inputs[0].keys.size(); ++k) {
      const size_t lk = n.inputs[0].keys[k];
      const size_t rk = n.inputs[1].keys[k];
      if (lk >= left_cols || lk >= n.schema.ColumnCount() ||
          rk >= right_schema.ColumnCount()) {
        return std::nullopt;
      }
      const Column& lc = in_schema.GetColumn(lk);
      const Column& rc = right_schema.GetColumn(rk);
      if (lc.Type() != rc.Type() || lc.IsUnsigned() != rc.IsUnsigned() ||
          lc.GetCollation() != rc.GetCollation() ||
          lc.GetCollation() != n.schema.GetColumn(lk).GetCollation()) {
        return std::nullopt;
      }
      if (!push_key(info, lk, lk, false)) return std::nullopt;
      if (track_alt) {
        const size_t alt_slot = left_cols + rk;
        if (alt_slot >= n.schema.ColumnCount()) return std::nullopt;
        const Column& alt_col = n.schema.GetColumn(alt_slot);
        if (alt_col.Type() != lc.Type() ||
            alt_col.IsUnsigned() != lc.IsUnsigned() ||
            alt_col.GetCollation() != lc.GetCollation()) {
          return std::nullopt;
        }
        info.alt_out_slots.push_back(alt_slot);
      }
    }
    return info;
  }
  return std::nullopt;
}

struct PartitionChainLink {
  size_t producer{0};
  std::vector<size_t> mapped_in_slots;
};

// Walks backward from blocking node `idx` across zero or more single-user,
// side-effect-free `kAlias` or pure column-reference `kMap` nodes, translating
// `in_slots` into the predecessor blocking node's output schema.
[[nodiscard]] std::optional<PartitionChainLink> FindPartitionChainPrev(
    std::span<const LambOp> code, size_t idx,
    const std::function<size_t(size_t)>& user_count,
    std::span<const size_t> in_slots) {
  if (idx >= code.size() || code[idx].inputs.empty()) return std::nullopt;
  std::vector<size_t> slots(in_slots.begin(), in_slots.end());
  size_t cur = code[idx].inputs[0].producer;
  while (cur < idx) {
    if (user_count(cur) != 1U) return std::nullopt;
    const LambOp& node = code[cur];
    if (node.shared_cte != 0 || !node.regions.empty() ||
        node.ContainsParameterSlots()) {
      return std::nullopt;
    }
    if (node.op == HighOp::kAlias && node.inputs.size() == 1U) {
      const size_t next = node.inputs[0].producer;
      if (next >= cur ||
          code[next].schema.ColumnCount() != node.schema.ColumnCount()) {
        return std::nullopt;
      }
      cur = next;
      continue;
    }
    if (node.op == HighOp::kMap && node.inputs.size() == 1U) {
      const size_t next = node.inputs[0].producer;
      if (next >= cur) return std::nullopt;
      if (std::ranges::any_of(node.columns, [](const NamedExpression& col) {
            return col.expression && ContainsVolatileCall(col.expression);
          })) {
        return std::nullopt;
      }
      const Schema& child_schema = code[next].schema;
      for (size_t& s : slots) {
        if (s >= node.columns.size() || s >= node.schema.ColumnCount()) {
          return std::nullopt;
        }
        const Expression& expr = node.columns[s].expression;
        if (!expr || expr->Type() != TypeTag::kColumnValue ||
            ContainsParameterSlot(expr)) {
          return std::nullopt;
        }
        const auto resolved =
            high_detail::ResolveColumnExprOffset(child_schema, expr);
        if (!resolved || *resolved >= child_schema.ColumnCount()) {
          return std::nullopt;
        }
        const Column& src_col = child_schema.GetColumn(*resolved);
        const Column& dst_col = node.schema.GetColumn(s);
        if (src_col.Type() != dst_col.Type() ||
            src_col.IsUnsigned() != dst_col.IsUnsigned() ||
            src_col.GetCollation() != dst_col.GetCollation()) {
          return std::nullopt;
        }
        s = *resolved;
      }
      cur = next;
      continue;
    }
    return PartitionChainLink{cur, std::move(slots)};
  }
  return std::nullopt;
}

[[nodiscard]] bool HasPartitionChainOnInput(std::span<const LambOp> code,
                                            size_t idx) noexcept {
  size_t cur = idx;
  while (cur < code.size()) {
    const LambOp& node = code[cur];
    if (node.partition_chain.has_value()) return true;
    if ((node.op == HighOp::kAlias || node.op == HighOp::kMap) &&
        node.inputs.size() == 1U && node.inputs[0].producer < cur) {
      cur = node.inputs[0].producer;
      continue;
    }
    return false;
  }
  return false;
}

[[nodiscard]] bool CanJoinConsumePartitionChain(std::span<const LambOp> code,
                                                size_t idx) noexcept {
  const LambOp& n = code[idx];
  if (n.op != HighOp::kJoin) return true;
  const auto& j = n.Join();
  if (!j || j->build_left || n.inputs.size() != 2U ||
      n.inputs[0].producer == n.inputs[1].producer) {
    return false;
  }
  return !HasPartitionChainOnInput(code, n.inputs[1].producer);
}
}  // namespace

Status VerifyLamb(std::span<const LambOp> code, const HighInput& output) {
  if (code.empty()) return Status::kSuccess;
  if (output.producer >= code.size() ||
      code[output.producer].ResultType(output.result) != LambType::kRelation ||
      output.required.size() != code[output.producer].schema.ColumnCount())
    return StatusError(StatusCode::kInvalidArgument, "invalid HighIR output");
  // Region bodies are appended after their caller. Duplicate calls may
  // reference the same body, but an ordinary operand cannot cross scopes.
  std::vector<const HighRegion*> owner;
  if (output.producer + 1 < code.size()) owner.resize(code.size());
  std::unordered_map<uint32_t, std::pair<uint32_t, std::vector<uint32_t>>>
      chain_seen;
  for (size_t i = 0; i < code.size(); ++i) {
    const auto& n = code[i];
    auto invalid = [&](const std::string& reason) {
      return InvalidInstruction(i, n.op, reason);
    };
    if (!ValidOperands(n) ||
        (n.op == HighOp::kCommand && (i || output.producer)))
      return invalid("invalid bound operands");
    if (i > output.producer && !owner[i]) return invalid("unowned region");
    const auto* scope = owner.empty() ? nullptr : owner[i];
    if (n.Stage()) {
      if (n.inputs.size() != 1 || n.inputs.front().producer >= i ||
          n.Stage()->domain != n.inputs.front().Rows())
        return invalid("stage row domain does not match input");
      const auto& input = code[n.Stage()->domain.producer].schema;
      const auto& required = n.inputs.front().required;
      auto reads = [&](size_t column) {
        return column < required.size() && required[column] != 0;
      };
      if (auto filter = n.FilterStage()) {
        if (n.op != HighOp::kFilter || n.predicate_enforced ||
            !filter->predicate ||
            !filter->stage_program.ValidFor(&filter->predicate->program, {}) ||
            !std::ranges::all_of(filter->predicate->inputs, reads) ||
            filter != LambFilterStage::Match(n.predicate, input))
          return invalid("filter stage does not match input");
      } else if (std::holds_alternative<LambStage::Reduce>(n.Stage()->attrs)) {
        if (n.op != HighOp::kReduce || !n.Reduction())
          return invalid("invalid reduction stage");
      } else {
        auto map = n.ProjectionStage();
        if (n.op != HighOp::kMap || !n.projection.empty() || !map ||
            (map->items.empty() && map->tile_calls.empty() &&
             !map->masked_call))
          return invalid("invalid projection stage");
        if (map->masked_call &&
            (!map->items.empty() || !map->tile_calls.empty() ||
             map->HasFusedFilter() ||
             map->masked_call != n.MatchMaskedCall(input)))
          return invalid("invalid masked call");
        const bool fused_filter = map->HasFusedFilter();
        const size_t fused_src =
            fused_filter
                ? SkipTransparentFusionProducers(
                      code, n.inputs.front().producer, input.ColumnCount())
                : 0;
        if (fused_filter) {
          const auto& src = code[fused_src];
          if (!src.FilterStage() || !CoversProjection(*map, n, input) ||
              n.shared_cte || src.shared_cte || !src.regions.empty() ||
              !n.regions.empty())
            return invalid("invalid selection for projection");
        }
        const auto expected = MatchProjection(n.columns, input, &n);
        if (map->items != expected.items ||
            map->result_slots != expected.result_slots ||
            map->tile_calls != expected.tile_calls)
          return invalid("projection stage does not match output");
        if (!map->items.empty() || !map->tile_calls.empty()) {
          std::vector<const LambScalar*> projs;
          projs.reserve(map->items.size());
          for (const auto& item : map->items) projs.push_back(&item.program);
          const LambScalar* fp =
              fused_filter ? &code[fused_src].FilterStage()->predicate->program
                           : nullptr;
          if (!map->stage_program.ValidFor(fp, projs))
            return invalid("invalid projection stage program");
          if (!map->tile_calls.empty()) {
            if (map->stage_program.CanSinkErrors())
              return invalid("tile call stage must use per-lane barrier");
            std::vector<std::pair<uint32_t, uint32_t>> want_tiles;
            auto append_frame_tiles = [&](const LambScalar& frame) {
              for (size_t k = 0; k < frame.code.size(); ++k) {
                const auto& inst = frame.code[k];
                if (inst.kind == LambScalar::Kind::kCallBuiltin &&
                    !frame.IsInlineBuiltin(k) &&
                    SupportsTileBuiltin(inst.builtin))
                  want_tiles.emplace_back(static_cast<uint32_t>(inst.builtin),
                                          inst.arity);
              }
            };
            if (fp) append_frame_tiles(*fp);
            for (const auto* proj : projs) append_frame_tiles(*proj);
            for (const auto& tc : map->tile_calls)
              want_tiles.emplace_back(static_cast<uint32_t>(tc.id), tc.arity);
            std::vector<std::pair<uint32_t, uint32_t>> got_tiles;
            for (const auto& op : map->stage_program.ops)
              if (op.kind == StageProgram::OpKind::kCallTile)
                got_tiles.emplace_back(op.scalar_id, op.aux);
            if (got_tiles != want_tiles)
              return invalid("projection stage kCallTile ops do not match");
          }
        }
        for (const auto& item : map->items)
          if (!std::ranges::all_of(item.inputs, reads))
            return invalid("projection input is not live");
        for (const auto& tc : map->tile_calls)
          if (!std::ranges::all_of(tc.inputs, reads))
            return invalid("tile call input is not live");
      }
    }
    if (n.live.size() != n.schema.ColumnCount())
      return invalid("invalid live columns");
    for (const auto& edge : n.inputs) {
      if (edge.producer >= i ||
          (!owner.empty() && owner[edge.producer] != scope))
        return invalid("invalid producer scope");
      const auto value = edge.ValueRef();
      if (code[value.producer].ResultType(value.result) != LambType::kRelation)
        return invalid("expected relation input");
      const auto width = code[value.producer].schema.ColumnCount();
      if (edge.required.size() != width)
        return invalid("invalid input mask width");
      for (auto key : edge.keys)
        if (key >= width) return invalid("key outside producer");
    }
    RETURN_IF_FAIL(VerifyShape(code, i));
    if (n.singleton_identity &&
        (!CanForwardSingleton(code, n) || n.working_set_bytes != 0))
      return invalid("unproven singleton identity");
    if (n.op == HighOp::kIncrementalSort &&
        !IncrementalSortPrefixProven(n, code[n.inputs.front().producer]))
      return invalid("unproven incremental sort prefix");
    if (n.op == HighOp::kUniqueAdjacent) {
      const auto& edge = n.inputs.front();
      if (AdjacentKeys(n, code[edge.producer]) != edge.keys)
        return invalid("unproven adjacent distinct keys");
    }
    if (HasJoinKeys(n)) {
      for (size_t side = 0; side < 2; ++side) {
        const auto& edge = n.inputs[side];
        const auto& cols =
            side == 0 ? n.Join()->left_keys : n.Join()->right_keys;
        if (edge.keys.size() != cols.size())
          return invalid("missing bound join key");
        for (size_t k = 0; k < cols.size(); ++k)
          if (high_detail::ResolveColumnOffset(code[edge.producer].schema,
                                               cols[k]) != edge.keys[k])
            return invalid("stale bound join key");
      }
    }
    if (!n.projection.empty()) {
      if (n.op != HighOp::kMap || n.projection.size() != n.live.size())
        return invalid("invalid projection width");
      for (auto slot : n.projection)
        if (slot >= n.inputs.front().required.size())
          return invalid("projection outside producer");
    }
    if (auto* window = n.Window()) {
      if (window->ranking_limit &&
          !HighRankingLimit::Supports(window->spec->outputs,
                                      window->ranking_limit->slot,
                                      window->ranking_limit->limit,
                                      &code[n.inputs.front().producer].schema))
        return invalid("unsupported window ranking limit");
      if (window->partition_ordered &&
          !CoversPartition(n, code[n.inputs.front().producer]))
        return invalid("unproven window partition order");
    }
    if (auto r = n.Reduction(); r && r->topk_hint) {
      if (n.op != HighOp::kReduce || r->spec->groups.empty() ||
          r->topk_hint->keys.empty())
        return invalid("invalid aggregate top-k hint");
      for (const auto& key : r->topk_hint->keys)
        if (key.agg_output_slot >= n.schema.ColumnCount())
          return invalid("top-k key outside aggregate");
    }
    if (n.vector_range &&
        (n.op != HighOp::kScan || !n.Scan() ||
         n.vector_range->schema_col >= n.schema.ColumnCount() ||
         (n.Scan()->projection &&
          n.vector_range->schema_col >= n.Scan()->projection->size())))
      return invalid("vector range outside scan");
    if (n.partition_chain) {
      const auto& pc = *n.partition_chain;
      const auto info = ExtractPartitionKeys(code, i);
      if (pc.chain_length < 2 || pc.stage_index >= pc.chain_length || !info ||
          info->spec != pc.spec)
        return invalid("invalid L12 partition chain node");
      auto& entry = chain_seen[pc.chain_id];
      if (entry.second.empty()) {
        entry.first = pc.chain_length;
      } else if (entry.first != pc.chain_length) {
        return invalid("inconsistent L12 partition chain length");
      }
      if (std::ranges::find(entry.second, pc.stage_index) != entry.second.end())
        return invalid("duplicate L12 partition chain stage_index");
      entry.second.push_back(pc.stage_index);
      if (pc.stage_index > 0) {
        if (n.op == HighOp::kJoin && !CanJoinConsumePartitionChain(code, i))
          return invalid("kJoin cannot follow another L12 chain stage");
        auto count_uses = [&](size_t target) {
          size_t uses = output.producer == target ? 1U : 0U;
          for (const auto& consumer : code) {
            for (const auto& edge : consumer.inputs) {
              if (edge.producer == target) ++uses;
            }
            for (const auto& call : consumer.regions) {
              if (call.error.ok() && call.root == target) ++uses;
            }
          }
          return uses;
        };
        const auto link =
            FindPartitionChainPrev(code, i, count_uses, info->in_slots);
        if (!link) return invalid("L12 partition chain producer invalid");
        const auto& prev = code[link->producer];
        const auto prev_info = ExtractPartitionKeys(code, link->producer);
        if (!prev.partition_chain ||
            prev.partition_chain->chain_id != pc.chain_id ||
            prev.partition_chain->chain_length != pc.chain_length ||
            prev.partition_chain->stage_index + 1U != pc.stage_index ||
            !prev_info || !prev_info->spec.CompatibleWith(info->spec) ||
            !prev_info->MatchesOutSlots(link->mapped_in_slots))
          return invalid("invalid L12 partition chain link");
      }
    }
    if (n.op == HighOp::kReduce) {
      const auto reduce = n.Reduction();
      if (!reduce || !reduce->bindings ||
          reduce->transitions.size() != reduce->bindings->states.size())
        return invalid("invalid state bindings");
      const auto& b = *reduce->bindings;
      // Consistent slot numbers alone do not prove that the updates may
      // share an accumulator or consume multiplicities from the input.
      const auto& input = code[n.inputs.front().producer].schema;
      StateBindings expected;
      BindGroupKeys(expected, n, input);
      size_t child = 0;
      for (const auto& t : reduce->transitions) {
        if (!t.aggregate || t.aggregate->Type() != TypeTag::kAggregateExp)
          return invalid("invalid transition");
        const auto& agg = t.aggregate->AsAggregateExpression();
        if (auto item =
                MatchAggregateChild(expected.states.size(), agg, input)) {
          if (child >= reduce->child_stages.size() ||
              reduce->child_stages[child++] != *item)
            return invalid("invalid transition operand");
        }
        BindAggregate(expected, agg, input);
        if (t.state != LambValue::State(i, expected.states.back()))
          return invalid("invalid transition");
      }
      if (child != reduce->child_stages.size())
        return invalid("extraneous transition operand");
      if (!reduce->spec ||
          reduce->key_stages != MatchReductionKeys(*reduce, input))
        return invalid("invalid aggregate key operand");
      if (b.states != expected.states || b.updates != expected.updates ||
          b.exact_input != expected.exact_input || b.use != expected.use)
        return invalid("incompatible aggregate state bindings");
    }
    for (const auto& r : n.regions) {
      if (!r.error.ok()) continue;
      if (!r.statement || r.caller != i ||
          r.begin <= std::max(i, output.producer) || r.root < r.begin ||
          r.root >= code.size())
        return invalid("invalid region range");
      for (auto slot : r.captures)
        if (slot >= r.outer.ColumnCount())
          return invalid("capture outside caller");
      if (const auto* prev = owner[r.begin]) {
        if (prev->begin != r.begin || prev->root != r.root ||
            prev->caller != i || prev->kind != r.kind)
          return invalid("overlapping regions");
        continue;
      }
      for (size_t k = r.begin; k <= r.root; ++k) {
        if (owner[k]) return invalid("overlapping regions");
        owner[k] = &r;
      }
    }
    if (const auto* feedback = n.Feedback()) {
      if (feedback->loop >= i || !code[feedback->loop].Loop())
        return invalid("invalid feedback producer");
      const auto& loop = *code[feedback->loop].Loop();
      if (!loop.terms || loop.name != n.label || loop.work != n.schema)
        return invalid("incompatible recursive input");
      while (scope && scope->caller != feedback->loop)
        scope = owner[scope->caller];
      if (!scope || scope->kind != HighRegion::Kind::kStep ||
          scope->work_table != n.label)
        return invalid("feedback outside recursive step");
    } else if (n.op == HighOp::kDelta && scope)
      return invalid("unbound feedback");
  }
  for (const auto& [cid, entry] : chain_seen) {
    if (entry.second.size() != entry.first)
      return InvalidInstruction(
          output.producer, code[output.producer].op,
          "incomplete L12 partition chain " + std::to_string(cid));
  }
  // Reconstruct the union from consumers without mutating the program.
  // A forged last use can move a column out from under another DAG edge.
  // Validate indices and region ownership above before reading these masks.
  std::vector<size_t> offsets(code.size() + 1);
  for (size_t i = 0; i < code.size(); ++i)
    offsets[i + 1] = offsets[i] + code[i].live.size();
  Mask seen(offsets.back(), 0);
  auto publish = [&](size_t producer) {
    std::fill_n(seen.begin() + offsets[producer], code[producer].live.size(),
                uint8_t{1});
  };
  publish(output.producer);
  for (const auto& n : code)
    for (const auto& region : n.regions)
      if (region.error.ok()) publish(region.root);
  for (size_t i = code.size(); i-- > 0;) {
    const auto& n = code[i];
    if (!std::equal(n.live.begin(), n.live.end(), seen.begin() + offsets[i]))
      return InvalidInstruction(i, n.op,
                                "live columns disagree with consumers");
    if (i == output.producer && output.required != n.live)
      return InvalidInstruction(i, n.op, "invalid output column use");
    for (const auto& edge : n.inputs) {
      for (size_t col = 0; col < edge.required.size(); ++col) {
        auto& used = seen[offsets[edge.producer] + col];
        if ((edge.required[col] & ~LambColumnDemand::kKnown) != 0)
          return InvalidInstruction(i, n.op, "invalid column demand");
        used |= edge.required[col];
      }
    }
  }
  return Status::kSuccess;
}

void StateBindings::Define(const AggregateExpression* agg, const Schema& schema,
                           std::optional<size_t> column) {
  const size_t output = states.size();
  size_t state = updates.size();
  exact_input.push_back(false);
  const auto traits = agg ? LambAggregateTraits::Analyze(*agg, schema, column)
                          : LambAggregateTraits{};
  // The strictest use wins, including requirements from computed group keys.
  use = std::min(use, traits.use);
  if (traits.shared_transition) {
    const auto [it, inserted] =
        keys_.try_emplace(std::pair{*column, *traits.shared_transition}, state);
    state = it->second;
    if (!inserted && traits.exact_input) exact_input[updates[state]] = true;
  }
  if (state == updates.size()) updates.push_back(output);
  states.push_back(state);
}

namespace {
void ClearStage(LambOp& node) {
  if (!node.Stage()) return;
  if (node.op == HighOp::kReduce) {
    if (auto spec = node.ReduceSpec()) node.attrs = std::move(spec);
    return;
  }
  node.attrs = std::monostate{};
}

template <class T>
std::vector<T> GatherSlots(std::span<const T> values,
                           std::span<const size_t> kept) {
  std::vector<T> out;
  out.reserve(kept.size());
  for (size_t slot : kept) out.push_back(values[slot]);
  return out;
}

Status RemapRegionCaptures(std::vector<HighRegion>& regions,
                           const Schema& old_schema, const Schema& new_schema,
                           std::span<const size_t> old_to_new) {
  for (auto& region : regions) {
    if (!(region.outer == old_schema)) continue;
    for (slot_t& cap : region.captures) {
      if (cap >= old_to_new.size() ||
          old_to_new[cap] == LambEditor::kInvalidSlot ||
          !std::in_range<slot_t>(old_to_new[cap])) {
        return Status::kInvalidArgument;
      }
      cap = static_cast<slot_t>(old_to_new[cap]);
    }
    region.outer = new_schema;
  }
  return Status::kSuccess;
}
}  // namespace

LambEditor::LambEditor(HighProgram::Tail code, FilterInputs filters,
                       LambBinding binding)
    : nodes_(std::move(code)),
      filter_inputs_(std::move(filters)),
      binding_(binding),
      status_(VerifyInput(nodes_)) {
  if (!status_.ok()) return;
  alive_.assign(nodes_.size(), 1);
  root_ = nodes_.empty() ? kInvalidSlot : nodes_.size() - 1;
  next_origin_ = nodes_.size();
  users_.resize(nodes_.size());
  for (size_t i = 0; i < nodes_.size(); ++i) {
    nodes_[i].origin = {0, i};
    auto& node = nodes_[i];
    if (auto prior = std::move(node.reduced_filter);
        prior && node.op == HighOp::kFilter) {
      // An explicitly replaced predicate supersedes the old reduction.
      if (node.predicate == prior->residual) node.predicate = prior->original;
      node.predicate_enforced = false;
    }
    if (auto* top = std::get_if<LambTopN>(&node.attrs); top && top->demand) {
      if (top->demand->original_limit) {
        top->limit = *top->demand->original_limit;
        top->demand.reset();
      } else {
        node.op = HighOp::kOrder;
        node.attrs = LambOrdering{std::move(top->keys), top->offset};
      }
    }
    node.singleton_identity = false;
    // Adjacency is a result of order analysis for this revision only.
    if (node.op == HighOp::kUniqueAdjacent) node.op = HighOp::kDistinct;
    const auto& inputs = nodes_[i].inputs;
    for (size_t j = 0; j < inputs.size(); ++j)
      users_[inputs[j].producer].push_back({i, j});
  }
}

bool LambEditor::DependsOn(NodeId node, NodeId ancestor) const {
  if (node == ancestor) return true;
  if (!IsAlive(node) || !IsAlive(ancestor)) return false;
  std::vector<uint8_t> visited(nodes_.size(), 0);
  std::vector<NodeId> stack{node};
  visited[node] = 1;
  while (!stack.empty()) {
    const NodeId cur = stack.back();
    stack.pop_back();
    for (const auto& edge : nodes_[cur].inputs) {
      const NodeId pred = edge.producer;
      if (pred == ancestor) return true;
      if (IsAlive(pred) && !visited[pred]) {
        visited[pred] = 1;
        stack.push_back(pred);
      }
    }
  }
  return false;
}

std::vector<LambEditor::NodeId> LambEditor::TopoOrder() const {
  std::vector<NodeId> order;
  if (!needs_compact_) {
    order.reserve(nodes_.size());
    for (NodeId i = 0; i < nodes_.size(); ++i) order.push_back(i);
    return order;
  }
  std::vector<size_t> in_deg(nodes_.size(), 0);
  std::priority_queue<NodeId, std::vector<NodeId>, std::greater<NodeId>> ready;
  size_t alive_count = 0;
  for (NodeId i = 0; i < nodes_.size(); ++i) {
    if (!IsAlive(i)) continue;
    ++alive_count;
    in_deg[i] = nodes_[i].inputs.size();
    if (in_deg[i] == 0) ready.push(i);
  }
  order.reserve(alive_count);
  while (!ready.empty()) {
    const NodeId u = ready.top();
    ready.pop();
    order.push_back(u);
    for (const Use& use : users_[u]) {
      if (!IsAlive(use.user)) continue;
      if (--in_deg[use.user] == 0) ready.push(use.user);
    }
  }
  return order;
}

StatusOr<LambEditor::NodeId> LambEditor::AppendValidated(LambOp op) {
  const NodeId id = nodes_.size();
  if (!op.regions.empty() || op.Feedback() || (op.Loop() && op.Loop()->terms))
    return InvalidInstruction(id, op.op,
                              "region edges must be bound by the program");
  const bool any_alive =
      std::ranges::any_of(alive_, [](uint8_t a) { return a != 0; });
  if ((op.op == HighOp::kCommand && any_alive) ||
      (any_alive && IsAlive(root_) && nodes_[root_].op == HighOp::kCommand))
    return InvalidInstruction(id, op.op,
                              "a statement effect must be the entire program");
  if (!ValidOperands(op))
    return InvalidInstruction(id, op.op,
                              "invalid input count or missing binding");
  for (const auto& edge : op.inputs) {
    if (!IsAlive(edge.producer))
      return InvalidInstruction(id, op.op, "input producer is not alive");
    if (edge.result != 0)
      return InvalidInstruction(id, op.op, "expected relation input");
  }
  op.singleton_identity = false;
  if (op.op == HighOp::kUniqueAdjacent) op.op = HighOp::kDistinct;
  nodes_.push_back(std::move(op));
  if (Status st = VerifyShape(nodes_, id); !st.ok()) {
    nodes_.pop_back();
    return st;
  }
  nodes_[id].origin = {0, next_origin_++};
  alive_.push_back(1);
  users_.emplace_back();
  return id;
}

StatusOr<LambEditor::NodeId> LambEditor::Insert(LambOp op) {
  RETURN_IF_FAIL(status_);
  if (active_narrow_) return Status::kInvalidArgument;
  ASSIGN_OR_RETURN(NodeId, id, AppendValidated(std::move(op)));
  for (size_t j = 0; j < nodes_[id].inputs.size(); ++j) {
    auto& pu = users_[nodes_[id].inputs[j].producer];
    const Use use{id, j};
    pu.insert(std::ranges::lower_bound(pu, use), use);
  }
  if (root_ == kInvalidSlot) {
    root_ = id;
    if (id != 0) needs_compact_ = true;
  } else {
    needs_compact_ = true;
  }
  std::vector<uint8_t> changed(nodes_.size(), Impact::kNone);
  changed[id] =
      Impact::kRows | Impact::kOrder | Impact::kEffects | Impact::kDemand;
  Changed(std::move(changed));
  return id;
}

StatusOr<LambEditor::NodeId> LambEditor::InsertOnEdge(Use use, LambOp unary) {
  RETURN_IF_FAIL(status_);
  if (active_narrow_) return Status::kInvalidArgument;
  if (!IsAlive(use.user) || use.operand >= nodes_[use.user].inputs.size())
    return Status::kInvalidArgument;
  const NodeId old_producer = nodes_[use.user].inputs[use.operand].producer;
  if (!IsAlive(old_producer)) return Status::kInvalidArgument;
  if (unary.inputs.size() > 1) return Status::kInvalidArgument;
  if (unary.inputs.size() == 1 && (unary.inputs[0].producer != old_producer ||
                                   unary.inputs[0].result != 0)) {
    return Status::kInvalidArgument;
  }
  if (unary.schema != nodes_[old_producer].schema)
    return InvalidInstruction(use.user, nodes_[use.user].op,
                              "input schema mismatch");
  {
    const auto& old_users = users_[old_producer];
    const auto it = std::ranges::lower_bound(old_users, use);
    if (it == old_users.end() || *it != use) return Status::kInvalidArgument;
  }
  unary.inputs = {{old_producer, {}, {}}};
  ASSIGN_OR_RETURN(NodeId, id, AppendValidated(std::move(unary)));
  auto& old_users = users_[old_producer];
  old_users.erase(std::ranges::lower_bound(old_users, use));
  const Use new_in{id, 0};
  old_users.insert(std::ranges::lower_bound(old_users, new_in), new_in);
  users_[id].push_back(use);
  nodes_[use.user].inputs[use.operand] = {id, {}, {}};
  ClearStage(nodes_[use.user]);
  needs_compact_ = true;
  std::vector<uint8_t> changed(nodes_.size(), Impact::kNone);
  changed[id] =
      Impact::kRows | Impact::kOrder | Impact::kEffects | Impact::kDemand;
  changed[use.user] = Impact::kForward;
  Changed(std::move(changed));
  return id;
}

Status LambEditor::Erase(NodeId id) {
  RETURN_IF_FAIL(status_);
  if (active_narrow_) return Status::kInvalidArgument;
  if (!IsAlive(id) || id == root_ || !users_[id].empty())
    return Status::kInvalidArgument;
  for (NodeId i = 0; i < nodes_.size(); ++i) {
    if (!IsAlive(i)) continue;
    const auto& n = nodes_[i];
    if (const auto* fb = n.Feedback(); fb && fb->loop == id)
      return Status::kInvalidArgument;
    for (const auto& r : n.regions) {
      if (r.caller == id || (r.error.ok() && id >= r.begin && id <= r.root))
        return Status::kInvalidArgument;
    }
  }
  std::vector<uint8_t> changed(nodes_.size(), Impact::kNone);
  for (size_t j = 0; j < nodes_[id].inputs.size(); ++j) {
    const NodeId pred = nodes_[id].inputs[j].producer;
    auto& pu = users_[pred];
    const Use use{id, j};
    if (auto it = std::ranges::lower_bound(pu, use);
        it != pu.end() && *it == use) {
      pu.erase(it);
    }
    changed[pred] |= Impact::kDemand;
  }
  nodes_[id].inputs.clear();
  alive_[id] = 0;
  needs_compact_ = true;
  filter_inputs_.erase(id);
  if (analyses_.cardinality) {
    if (id < analyses_.cardinality->size()) (*analyses_.cardinality)[id] = {};
    if (id < analyses_.stale.size()) analyses_.stale[id] = false;
    analyses_.refreshed.erase(id);
  }
  if (id < analyses_.demand_stale.size()) analyses_.demand_stale[id] = false;
  Changed(std::move(changed));
  return Status::kSuccess;
}

Status LambEditor::ReplaceOperand(Use use, size_t producer) {
  RETURN_IF_FAIL(status_);
  if (active_narrow_) return Status::kInvalidArgument;
  if (!IsAlive(use.user) || !IsAlive(producer) ||
      use.operand >= nodes_[use.user].inputs.size())
    return Status::kInvalidArgument;
  auto& edge = nodes_[use.user].inputs[use.operand];
  if (edge.producer == producer) return Status::kSuccess;
  if (DependsOn(producer, use.user)) return Status::kInvalidArgument;
  if (nodes_[edge.producer].schema != nodes_[producer].schema)
    return InvalidInstruction(use.user, nodes_[use.user].op,
                              "input schema mismatch");
  const NodeId old_producer = edge.producer;
  auto& old = users_[old_producer];
  auto& next = users_[producer];
  auto it = std::ranges::lower_bound(old, use);
  if (it == old.end() || *it != use) return Status::kInvalidArgument;
  next.insert(std::ranges::lower_bound(next, use), use);
  old.erase(it);
  edge = {producer, {}, {}};
  ClearStage(nodes_[use.user]);
  if (producer > use.user) needs_compact_ = true;
  std::vector<uint8_t> changed(nodes_.size(), Impact::kNone);
  changed[use.user] = Impact::kForward;
  changed[old_producer] |= Impact::kDemand;
  changed[producer] |= Impact::kDemand;
  Changed(std::move(changed));
  return Status::kSuccess;
}

Status LambEditor::ReplaceAllUsesWith(NodeId from, NodeId to) {
  return ReplaceAllUsesWithImpl(from, to, /*preserve_distribution=*/false);
}

Status LambEditor::ReplaceAllUsesWithImpl(NodeId from, NodeId to,
                                          bool preserve_distribution) {
  RETURN_IF_FAIL(status_);
  if (active_narrow_) return Status::kInvalidArgument;
  if (!IsAlive(from) || !IsAlive(to)) return Status::kInvalidArgument;
  if (from == to) return Status::kSuccess;
  if (DependsOn(to, from))
    return InvalidInstruction(from, nodes_[from].op,
                              "replacement would introduce a cycle");
  if (nodes_[from].schema != nodes_[to].schema)
    return InvalidInstruction(from, nodes_[from].op,
                              "replacement schema mismatch");
  const bool moved_root = root_ == from;
  if (users_[from].empty() && !moved_root) return Status::kSuccess;
  std::vector<Use> uses = std::move(users_[from]);
  users_[from].clear();
  auto& dst_users = users_[to];
  const uint8_t user_impact =
      preserve_distribution
          ? static_cast<uint8_t>(Impact::kRows | Impact::kOrder |
                                 Impact::kEffects)
          : Impact::kForward;
  std::vector<uint8_t> changed(nodes_.size(), Impact::kNone);
  for (const Use& use : uses) {
    nodes_[use.user].inputs[use.operand] = {to, {}, {}};
    ClearStage(nodes_[use.user]);
    dst_users.insert(std::ranges::lower_bound(dst_users, use), use);
    changed[use.user] |= user_impact;
    if (to > use.user) needs_compact_ = true;
  }
  if (moved_root) {
    root_ = to;
    needs_compact_ = true;
  }
  changed[from] |= Impact::kDemand;
  changed[to] |= Impact::kDemand;
  Changed(std::move(changed));
  return Status::kSuccess;
}

Status LambEditor::NarrowSchema(NodeId id, std::span<const size_t> kept_slots,
                                const UserSlotRewriter& rewrite_user) {
  RETURN_IF_FAIL(status_);
  auto fail_early = [&]() -> Status {
    if (active_narrow_ && active_narrow_->error.ok())
      active_narrow_->error = Status::kInvalidArgument;
    return Status::kInvalidArgument;
  };
  if (!IsAlive(id)) return fail_early();
  const size_t old_width = nodes_[id].schema.ColumnCount();
  std::vector<size_t> old_to_new(old_width, kInvalidSlot);
  bool identity = kept_slots.size() == old_width;
  for (size_t new_slot = 0; new_slot < kept_slots.size(); ++new_slot) {
    const size_t old_slot = kept_slots[new_slot];
    if (old_slot >= old_width || old_to_new[old_slot] != kInvalidSlot)
      return fail_early();
    old_to_new[old_slot] = new_slot;
    identity &= old_slot == new_slot;
  }
  if (identity) return Status::kSuccess;
  if (nodes_[id].op == HighOp::kCommand ||
      nodes_[id].op == HighOp::kPublishedInput ||
      nodes_[id].op == HighOp::kReduce) {
    return fail_early();
  }

  std::optional<NarrowUndo> owned_undo;
  const bool outermost = active_narrow_ == nullptr;
  if (outermost) {
    owned_undo.emplace();
    owned_undo->seen.assign(nodes_.size(), 0);
    owned_undo->changed.assign(nodes_.size(), Impact::kNone);
    active_narrow_ = &*owned_undo;
  }
  NarrowUndo& undo = *active_narrow_;
  auto save = [&](NodeId nid) {
    if (!undo.seen[nid]) {
      undo.seen[nid] = 1;
      undo.saved.emplace_back(nid, nodes_[nid]);
    }
  };
  auto finish = [&](Status st) -> Status {
    if (!st.ok() && undo.error.ok()) undo.error = st;
    if (!outermost) return st;
    if (st.ok() && !undo.error.ok()) st = undo.error;
    if (st.ok()) {
      for (const auto& entry : undo.saved) {
        if (Status shape = VerifyShape(nodes_, entry.first); !shape.ok()) {
          st = std::move(shape);
          break;
        }
      }
    }
    active_narrow_ = nullptr;
    if (!st.ok()) {
      for (auto& [nid, prior] : undo.saved) nodes_[nid] = std::move(prior);
      return st;
    }
    Changed(std::move(undo.changed));
    return Status::kSuccess;
  };

  save(id);
  const Schema old_schema = nodes_[id].schema;
  std::vector<Column> new_cols;
  new_cols.reserve(kept_slots.size());
  for (size_t slot : kept_slots) new_cols.push_back(old_schema.GetColumn(slot));
  const uint16_t old_key = old_schema.KeyColumnIndex();
  const uint16_t new_key =
      old_key < old_width && old_to_new[old_key] != kInvalidSlot
          ? static_cast<uint16_t>(old_to_new[old_key])
          : 0;
  const Schema new_schema(old_schema.Name(), std::move(new_cols), new_key,
                          old_schema.SchemaVersion());

  {
    auto& n = nodes_[id];
    if (!n.columns.empty()) {
      if (n.columns.size() != old_width)
        return finish(Status::kInvalidArgument);
      n.columns = GatherSlots<NamedExpression>(n.columns, kept_slots);
    }
    if (!n.projection.empty()) {
      if (n.projection.size() != old_width)
        return finish(Status::kInvalidArgument);
      n.projection = GatherSlots<size_t>(n.projection, kept_slots);
    }
    if (!n.live.empty()) {
      if (n.live.size() == old_width)
        n.live = GatherSlots<uint8_t>(n.live, kept_slots);
      else
        n.live.clear();
    }
    if (!n.provided_order.empty()) {
      std::vector<LambOrderKey> remapped;
      remapped.reserve(n.provided_order.size());
      for (auto key : n.provided_order) {
        if (key.slot >= old_width || old_to_new[key.slot] == kInvalidSlot)
          break;
        key.slot = old_to_new[key.slot];
        remapped.push_back(key);
      }
      n.provided_order = std::move(remapped);
    }
    if (n.op == HighOp::kSet) {
      bool ok = true;
      n.VisitOrderKeys([&](HighOrderKey& term) {
        if (!term.column_slot) return;
        if (*term.column_slot >= old_width ||
            old_to_new[*term.column_slot] == kInvalidSlot) {
          ok = false;
          return;
        }
        *term.column_slot = old_to_new[*term.column_slot];
      });
      if (!ok) return finish(Status::kInvalidArgument);
    }
    if (auto* w = n.Window(); w && w->spec && n.inputs.size() == 1) {
      const size_t win_w = w->spec->outputs.size();
      const Schema& in_schema = nodes_[n.inputs[0].producer].schema;
      const size_t new_in_w = in_schema.ColumnCount();
      if (old_width < win_w || kept_slots.size() < new_in_w)
        return finish(Status::kInvalidArgument);
      const size_t old_in_w = old_width - win_w;
      for (size_t i = 0; i < new_in_w; ++i) {
        if (kept_slots[i] >= old_in_w ||
            !(old_schema.GetColumn(kept_slots[i]) == in_schema.GetColumn(i)) ||
            old_schema.GetColumn(kept_slots[i]).Scale() !=
                in_schema.GetColumn(i).Scale()) {
          return finish(Status::kInvalidArgument);
        }
      }
      auto spec = std::make_shared<LambWindow::Spec>(*w->spec);
      spec->outputs.clear();
      spec->outputs.reserve(kept_slots.size() - new_in_w);
      for (size_t i = new_in_w; i < kept_slots.size(); ++i) {
        if (kept_slots[i] < old_in_w) return finish(Status::kInvalidArgument);
        spec->outputs.push_back(w->spec->outputs[kept_slots[i] - old_in_w]);
      }
      if (w->ranking_limit) {
        if (w->ranking_limit->slot >= win_w)
          return finish(Status::kInvalidArgument);
        const size_t old_col = old_in_w + w->ranking_limit->slot;
        if (old_col >= old_width || old_to_new[old_col] == kInvalidSlot ||
            old_to_new[old_col] < new_in_w) {
          return finish(Status::kInvalidArgument);
        }
        w->ranking_limit->slot = old_to_new[old_col] - new_in_w;
      }
      w->spec = std::move(spec);
    }
    if (n.vector_range) {
      using ColT = decltype(n.vector_range->schema_col);
      if (n.vector_range->schema_col >= old_width ||
          old_to_new[n.vector_range->schema_col] == kInvalidSlot ||
          !std::in_range<ColT>(old_to_new[n.vector_range->schema_col])) {
        return finish(Status::kInvalidArgument);
      }
      auto local = std::make_shared<CosineRangeFilter>(*n.vector_range);
      local->schema_col = static_cast<ColT>(old_to_new[local->schema_col]);
      n.vector_range = std::move(local);
    }
    if (const auto& scan = n.Scan()) {
      if (n.op != HighOp::kScan || !scan->select.empty() || kept_slots.empty())
        return finish(Status::kInvalidArgument);
      std::vector<slot_t> proj;
      if (scan->projection) {
        if (scan->projection->size() != old_width)
          return finish(Status::kInvalidArgument);
        proj = GatherSlots<slot_t>(*scan->projection, kept_slots);
      } else {
        if (scan->schema.ColumnCount() != 0 &&
            scan->schema.ColumnCount() != old_width) {
          return finish(Status::kInvalidArgument);
        }
        proj.reserve(kept_slots.size());
        for (size_t slot : kept_slots) {
          if (!std::in_range<slot_t>(slot))
            return finish(Status::kInvalidArgument);
          proj.push_back(static_cast<slot_t>(slot));
        }
      }
      for (size_t i = 1; i < proj.size(); ++i)
        if (proj[i] <= proj[i - 1]) return finish(Status::kInvalidArgument);
      std::vector<size_t> ndv;
      if (!scan->column_ndv.empty()) {
        if (scan->column_ndv.size() != old_width)
          return finish(Status::kInvalidArgument);
        ndv = GatherSlots<size_t>(scan->column_ndv, kept_slots);
      }
      auto local = std::make_shared<HighScan>(*scan);
      local->projection = std::move(proj);
      if (!scan->column_ndv.empty()) local->column_ndv = std::move(ndv);
      n.attrs = std::move(local);
    }
    if (const auto& vals = n.Values()) {
      auto narrowed = std::make_shared<std::vector<Row>>();
      narrowed->reserve(vals->size());
      for (const Row& row : *vals) {
        std::vector<Value> cells;
        cells.reserve(kept_slots.size());
        for (size_t slot : kept_slots) {
          if (slot >= row.Count()) return finish(Status::kInvalidArgument);
          cells.push_back(row[slot]);
        }
        narrowed->emplace_back(std::move(cells));
      }
      n.attrs = std::shared_ptr<const std::vector<Row>>(std::move(narrowed));
    }
    if (Status st =
            RemapRegionCaptures(n.regions, old_schema, new_schema, old_to_new);
        !st.ok()) {
      return finish(std::move(st));
    }
    n.schema = new_schema;
  }

  // users_[id] is sorted by (user, operand). Copy it so recursive NarrowSchema
  // calls cannot surprise iteration, and process each unique user once.
  const std::vector<Use> uses = users_[id];
  for (size_t pos = 0; pos < uses.size();) {
    const NodeId uid = uses[pos].user;
    size_t end = pos + 1;
    while (end < uses.size() && uses[end].user == uid) ++end;
    save(uid);
    if (rewrite_user) {
      if (Status st = rewrite_user(uid, old_to_new); !st.ok())
        return finish(std::move(st));
    }
    auto& u = nodes_[uid];
    bool uses_first_operand = false;
    for (size_t k = pos; k < end; ++k) {
      const size_t operand = uses[k].operand;
      if (operand == 0) uses_first_operand = true;
      auto& edge = u.inputs[operand];
      for (slot_t& key : edge.keys) {
        if (key >= old_width || old_to_new[key] == kInvalidSlot ||
            !std::in_range<slot_t>(old_to_new[key])) {
          return finish(Status::kInvalidArgument);
        }
        key = static_cast<slot_t>(old_to_new[key]);
      }
      if (!edge.required.empty()) {
        if (edge.required.size() == old_width)
          edge.required = GatherSlots<uint8_t>(edge.required, kept_slots);
        else
          edge.required.clear();
      }
    }
    if (uses_first_operand && u.op != HighOp::kSet) {
      for (size_t& slot : u.projection) {
        if (slot >= old_width || old_to_new[slot] == kInvalidSlot)
          return finish(Status::kInvalidArgument);
        slot = old_to_new[slot];
      }
      bool ok = true;
      u.VisitOrderKeys([&](HighOrderKey& term) {
        if (!term.column_slot) return;
        if (*term.column_slot >= old_width ||
            old_to_new[*term.column_slot] == kInvalidSlot) {
          ok = false;
          return;
        }
        *term.column_slot = old_to_new[*term.column_slot];
      });
      if (!ok) return finish(Status::kInvalidArgument);
      if (auto* distinct = u.Distinct()) {
        if (auto* slots = std::get_if<LambDistinct::Slots>(&distinct->keys)) {
          for (slot_t& slot : *slots) {
            if (slot >= old_width || old_to_new[slot] == kInvalidSlot ||
                !std::in_range<slot_t>(old_to_new[slot])) {
              return finish(Status::kInvalidArgument);
            }
            slot = static_cast<slot_t>(old_to_new[slot]);
          }
        }
      }
      if (auto* mm = std::get_if<LambMinMax>(&u.attrs)) {
        if (mm->value_slot >= old_width ||
            old_to_new[mm->value_slot] == kInvalidSlot) {
          return finish(Status::kInvalidArgument);
        }
        mm->value_slot = old_to_new[mm->value_slot];
      }
    }
    if (Status st =
            RemapRegionCaptures(u.regions, old_schema, new_schema, old_to_new);
        !st.ok()) {
      return finish(std::move(st));
    }
    pos = end;
  }

  undo.changed[id] |= Impact::kSchema | Impact::kRows | Impact::kFilterInput |
                      Impact::kOrder | Impact::kEffects | Impact::kDemand;
  return finish(Status::kSuccess);
}

Status LambEditor::Compact() {
  RETURN_IF_FAIL(status_);
  if (active_narrow_) return Status::kInvalidArgument;
  if (nodes_.empty()) {
    needs_compact_ = false;
    return Status::kSuccess;
  }
  if (!IsAlive(root_)) return Status::kInvalidArgument;

  std::vector<uint8_t> in_main(nodes_.size(), 0);
  std::vector<NodeId> stack{root_};
  in_main[root_] = 1;
  size_t main_count = 0;
  while (!stack.empty()) {
    const NodeId cur = stack.back();
    stack.pop_back();
    ++main_count;
    for (const auto& edge : nodes_[cur].inputs) {
      if (!IsAlive(edge.producer)) return Status::kInvalidArgument;
      if (!in_main[edge.producer]) {
        in_main[edge.producer] = 1;
        stack.push_back(edge.producer);
      }
    }
  }

  // Min-heap Kahn keeps existing relative order whenever already topological.
  // Every other node in in_main reaches root_, so root_ is always emitted last.
  std::vector<size_t> in_deg(nodes_.size(), 0);
  std::priority_queue<NodeId, std::vector<NodeId>, std::greater<NodeId>> ready;
  for (NodeId i = 0; i < nodes_.size(); ++i) {
    if (!in_main[i]) continue;
    in_deg[i] = nodes_[i].inputs.size();
    if (in_deg[i] == 0) ready.push(i);
  }
  std::vector<NodeId> order;
  order.reserve(main_count);
  while (!ready.empty()) {
    const NodeId u = ready.top();
    ready.pop();
    order.push_back(u);
    for (const Use& use : users_[u]) {
      if (!in_main[use.user]) continue;
      if (--in_deg[use.user] == 0) ready.push(use.user);
    }
  }
  if (order.size() != main_count) return Status::kInvalidArgument;

  struct RegionSpan {
    size_t old_begin, old_root, new_begin, new_root;
  };
  std::vector<RegionSpan> region_spans;
  std::vector<uint8_t> claimed = std::move(in_main);
  for (size_t pos = 0; pos < order.size(); ++pos) {
    const NodeId caller = order[pos];
    for (const auto& r : nodes_[caller].regions) {
      if (!r.error.ok()) continue;
      if (r.caller != caller || r.root < r.begin || r.root >= nodes_.size())
        return Status::kInvalidArgument;
      const auto dup = std::ranges::find_if(region_spans, [&](const auto& s) {
        return s.old_begin == r.begin && s.old_root == r.root;
      });
      if (dup != region_spans.end()) continue;
      const size_t new_begin = order.size();
      for (size_t k = r.begin; k <= r.root; ++k) {
        if (!IsAlive(k) || claimed[k]) return Status::kInvalidArgument;
        claimed[k] = 1;
        order.push_back(k);
      }
      region_spans.push_back({r.begin, r.root, new_begin, order.size() - 1});
    }
  }

  const size_t new_size = order.size();
  std::vector<size_t> old_to_new(nodes_.size(), kInvalidSlot);
  bool identity = new_size == nodes_.size();
  for (size_t new_i = 0; new_i < new_size; ++new_i) {
    old_to_new[order[new_i]] = new_i;
    identity &= order[new_i] == new_i;
  }
  for (size_t new_i = 0; new_i < new_size; ++new_i) {
    const auto& n = nodes_[order[new_i]];
    for (const auto& edge : n.inputs) {
      if (edge.producer >= old_to_new.size() ||
          old_to_new[edge.producer] >= new_i) {
        return Status::kInvalidArgument;
      }
    }
    if (const auto* fb = n.Feedback();
        fb && (fb->loop >= old_to_new.size() || old_to_new[fb->loop] >= new_i))
      return Status::kInvalidArgument;
  }
  if (identity) {
    needs_compact_ = false;
    return Status::kSuccess;
  }

  HighProgram::Tail new_nodes;
  new_nodes.reserve(new_size);
  std::vector<std::vector<Use>> new_users(new_size);
  for (size_t new_i = 0; new_i < new_size; ++new_i) {
    LambOp n = std::move(nodes_[order[new_i]]);
    for (size_t j = 0; j < n.inputs.size(); ++j) {
      n.inputs[j].producer = old_to_new[n.inputs[j].producer];
      new_users[n.inputs[j].producer].push_back({new_i, j});
    }
    if (n.Stage()) {
      const size_t dp = n.Stage()->domain.producer;
      if (dp < old_to_new.size() && old_to_new[dp] != kInvalidSlot) {
        n.Stage()->domain.producer = old_to_new[dp];
        if (auto prior = n.Reduction(); prior && !prior->transitions.empty()) {
          auto local = std::make_shared<LambReduction>(*prior);
          bool valid = true;
          for (auto& t : local->transitions) {
            if (t.state.producer >= old_to_new.size() ||
                old_to_new[t.state.producer] == kInvalidSlot) {
              valid = false;
              break;
            }
            t.state.producer = old_to_new[t.state.producer];
          }
          if (valid)
            n.Stage()->attrs = std::move(local);
          else
            ClearStage(n);
        }
      } else {
        ClearStage(n);
      }
    }
    if (auto* fb = std::get_if<LambFeedback>(&n.attrs))
      fb->loop = old_to_new[fb->loop];
    for (auto& r : n.regions) {
      r.caller = new_i;
      if (!r.error.ok()) continue;
      const auto it = std::ranges::find_if(region_spans, [&](const auto& s) {
        return s.old_begin == r.begin && s.old_root == r.root;
      });
      r.begin = it->new_begin;
      r.root = it->new_root;
    }
    new_nodes.push_back(std::move(n));
  }

  auto remap_filters = [&](FilterInputs& src) {
    if (src.empty()) return;
    FilterInputs dst;
    for (auto& [k, v] : src) {
      if (k < old_to_new.size() && old_to_new[k] != kInvalidSlot)
        dst.emplace(old_to_new[k], std::move(v));
    }
    src = std::move(dst);
  };
  remap_filters(filter_inputs_);
  remap_filters(analyses_.refreshed);

  if (analyses_.cardinality) {
    std::vector<LambCardinality> next_card(new_size);
    for (size_t new_i = 0; new_i < new_size; ++new_i) {
      const NodeId old_i = order[new_i];
      if (old_i >= analyses_.cardinality->size()) continue;
      next_card[new_i] = (*analyses_.cardinality)[old_i];
      if (next_card[new_i].snapshot_source) {
        const size_t sp = next_card[new_i].snapshot_source->producer;
        if (sp < old_to_new.size() && old_to_new[sp] != kInvalidSlot)
          next_card[new_i].snapshot_source->producer = old_to_new[sp];
        else
          next_card[new_i].snapshot_source.reset();
      }
    }
    *analyses_.cardinality = std::move(next_card);
  }
  auto remap_flags = [&](std::vector<bool>& flags) {
    if (flags.empty()) return;
    std::vector<bool> next(new_size, false);
    bool any = false;
    for (size_t new_i = 0; new_i < new_size; ++new_i) {
      const NodeId old_i = order[new_i];
      if (old_i < flags.size() && flags[old_i]) {
        next[new_i] = true;
        any = true;
      }
    }
    flags = any ? std::move(next) : std::vector<bool>{};
  };
  remap_flags(analyses_.stale);
  remap_flags(analyses_.demand_stale);

  root_ = old_to_new[root_];
  nodes_ = std::move(new_nodes);
  users_ = std::move(new_users);
  alive_.assign(new_size, 1);
  needs_compact_ = false;
  return Status::kSuccess;
}

namespace {
bool HasOpaqueExpr(const LambOp& n) {
  const auto opaque = [](const Expression& e) {
    return Opaque(e, /*bound=*/false);
  };
  const auto opaque_named = [&](const NamedExpression& item) {
    return opaque(item.expression);
  };
  if (opaque(n.predicate)) return true;
  if (std::ranges::any_of(n.columns, opaque_named)) return true;
  for (auto terms : {n.OrderKeys(), n.SuffixKeys()}) {
    for (const auto& term : terms)
      if (opaque(term.expression)) return true;
  }
  if (const auto* d = n.Distinct();
      d && std::ranges::any_of(d->Readers(), opaque))
    return true;
  if (const auto* w = n.Window();
      w && w->spec && std::ranges::any_of(w->spec->outputs, opaque_named))
    return true;
  if (const auto spec = n.ReduceSpec();
      spec && (opaque(spec->having) ||
               std::ranges::any_of(spec->groups, opaque_named) ||
               std::ranges::any_of(spec->outputs, opaque_named)))
    return true;
  if (const auto& scan = n.Scan();
      scan &&
      (opaque(scan->where) || std::ranges::any_of(scan->select, opaque_named)))
    return true;
  if (const auto& source = n.Source(); source && source->sample) {
    const auto& s = *source->sample;
    if (opaque(s.size) || (s.repeatable_seed && opaque(*s.repeatable_seed)) ||
        std::ranges::any_of(s.partition_by, opaque))
      return true;
  }
  return false;
}

bool IsIdentityMap(const LambOp& n, const LambOp& src) {
  if (n.op != HighOp::kMap || n.inputs.size() != 1 || n.shared_cte ||
      !n.regions.empty() || n.predicate) {
    return false;
  }
  if (const auto stage = n.ProjectionStage(); stage && stage->masked_call)
    return false;
  const size_t width = n.schema.ColumnCount();
  if (width == 0 || n.columns.size() != width || !(n.schema == src.schema))
    return false;
  for (size_t i = 0; i < width; ++i) {
    const auto& col = n.columns[i];
    if (col.star_modifiers || !col.expression ||
        col.expression->Type() != TypeTag::kColumnValue) {
      return false;
    }
    const auto& src_col = src.schema.GetColumn(i);
    if (n.schema.GetColumn(i).Scale() != src_col.Scale()) return false;
    if (!col.name.empty() && col.name != src_col.Name().name) return false;
    const auto& ref = col.expression->AsColumnValue().GetColumnName();
    if (ref.schema == "__tinylamb_param") return false;
    const auto slot = high_detail::ResolveColumnOffset(src.schema, ref);
    if (!slot || *slot != i) return false;
  }
  return true;
}

bool JoinKeysResolve(const LambOp& n, std::span<const LambOp> code) {
  if (!HasJoinKeys(n)) return true;
  std::vector<slot_t> slots;
  return high_detail::ResolveKeyOffsets(code[n.inputs[0].producer].schema,
                                        n.Join()->left_keys, &slots) &&
         high_detail::ResolveKeyOffsets(code[n.inputs[1].producer].schema,
                                        n.Join()->right_keys, &slots);
}

bool SameSetBranchDomain(const Schema& in, const Schema& out) {
  if (in.ColumnCount() != out.ColumnCount()) return false;
  for (size_t c = 0; c < in.ColumnCount(); ++c) {
    if (!high_detail::SameSetDomain(in.GetColumn(c), out.GetColumn(c)))
      return false;
  }
  return true;
}

EffectFlags OrderKeysEffects(std::span<const HighOrderKey> terms,
                             const Schema& schema) {
  EffectFlags flags = EffectFlags::Pure();
  for (const auto& term : terms) {
    if (!term.expression) {
      if (!term.column_slot) return EffectFlags::Conservative();
      continue;
    }
    flags = flags.Meet(LambEvaluation::Scalar(term.expression, schema)
                           .ToEffectFlags(LambEvaluation::Scope::kRow));
  }
  return flags;
}

// Conservative G4 effects of `n` itself when executed on a possibly non-empty
// input. Callers verify shared_cte, regions, ParameterSlots, and opaque
// subqueries/lambdas separately.
EffectFlags NodeOwnEffects(const LambOp& n, std::span<const LambOp> code) {
  using Scope = LambEvaluation::Scope;
  switch (n.op) {
    case HighOp::kEmpty:
    case HighOp::kDummyScan:
    case HighOp::kValues:
      return EffectFlags::Pure();
    case HighOp::kScan:
    case HighOp::kIndexScan:
    case HighOp::kIndexOnlyScan: {
      const auto& scan = n.Scan();
      if (!scan || scan->lock_rows) return EffectFlags::Conservative();
      const Schema& sc = scan->schema.ColumnCount() ? scan->schema : n.schema;
      return n.Evaluation(sc).ToEffectFlags(Scope::kRow);
    }
    case HighOp::kAlias:
    case HighOp::kMap:
      if (n.inputs.size() != 1) return EffectFlags::Conservative();
      return n.Evaluation(code[n.inputs[0].producer].schema)
          .ToEffectFlags(Scope::kRow);
    case HighOp::kFilter: {
      if (n.inputs.size() != 1) return EffectFlags::Conservative();
      const Schema& in = code[n.inputs[0].producer].schema;
      EffectFlags flags = n.Evaluation(in).ToEffectFlags(Scope::kRow);
      if (n.reduced_filter && n.reduced_filter->original) {
        flags =
            flags.Meet(LambEvaluation::Scalar(n.reduced_filter->original, in)
                           .ToEffectFlags(Scope::kRow));
      }
      return flags;
    }
    case HighOp::kSlice:
      return n.inputs.size() == 1 ? EffectFlags::Pure()
                                  : EffectFlags::Conservative();
    case HighOp::kOrder:
    case HighOp::kIncrementalSort:
    case HighOp::kTopN: {
      if (n.inputs.size() != 1) return EffectFlags::Conservative();
      const Schema& in = code[n.inputs[0].producer].schema;
      return OrderKeysEffects(n.OrderKeys(), in)
          .Meet(OrderKeysEffects(n.SuffixKeys(), in));
    }
    case HighOp::kDistinct:
    case HighOp::kUniqueAdjacent: {
      const auto* d = n.Distinct();
      if (n.inputs.size() != 1 || !d) return EffectFlags::Conservative();
      const Schema& in = code[n.inputs[0].producer].schema;
      EffectFlags flags = EffectFlags::Pure();
      for (const auto& e : d->Readers()) {
        flags = flags.Meet(
            LambEvaluation::Scalar(e, in).ToEffectFlags(Scope::kRow));
      }
      return flags;
    }
    case HighOp::kJoin:
    case HighOp::kMergeJoin:
    case HighOp::kBandJoin: {
      // kSingle may raise a cardinality error when multiple right rows match.
      if (n.inputs.size() != 2 || !n.Join() ||
          n.Join()->kind == JoinKind::kSingle || !JoinKeysResolve(n, code)) {
        return EffectFlags::Conservative();
      }
      if (!n.predicate) return EffectFlags::Pure();
      const Schema joined =
          code[n.inputs[0].producer].schema + code[n.inputs[1].producer].schema;
      return LambEvaluation::Scalar(n.predicate, joined)
          .ToEffectFlags(Scope::kRow);
    }
    case HighOp::kSet: {
      if (n.inputs.empty() || !n.Set()) return EffectFlags::Conservative();
      for (const auto& edge : n.inputs) {
        if (!SameSetBranchDomain(code[edge.producer].schema, n.schema))
          return EffectFlags::Conservative();
      }
      return OrderKeysEffects(n.OrderKeys(), n.schema);
    }
    default:
      return EffectFlags::Conservative();
  }
}
}  // namespace

Status LambEditor::EraseDeadSubtree(NodeId start) {
  std::vector<NodeId> work{start};
  while (!work.empty()) {
    const NodeId id = work.back();
    work.pop_back();
    if (!IsAlive(id) || id == root_ || !users_[id].empty()) continue;
    std::vector<NodeId> preds;
    preds.reserve(nodes_[id].inputs.size());
    for (const auto& edge : nodes_[id].inputs) preds.push_back(edge.producer);
    if (!Erase(id).ok()) continue;
    for (NodeId pred : preds) work.push_back(pred);
  }
  return Status::kSuccess;
}

StatusOr<size_t> LambEditor::EliminateIdentityMaps() {
  RETURN_IF_FAIL(status_);
  if (nodes_.empty() || !IsAlive(root_)) return size_t{0};
  const auto topo = TopoOrder();
  size_t removed = 0;
  for (const NodeId i : topo) {
    if (!IsAlive(i)) continue;
    if (i != root_ && users_[i].empty()) continue;
    const auto& n = nodes_[i];
    if (n.op != HighOp::kMap || n.inputs.size() != 1) continue;
    const NodeId src = n.inputs[0].producer;
    if (!IsAlive(src) || !IsIdentityMap(n, nodes_[src])) continue;
    RETURN_IF_FAIL(
        ReplaceAllUsesWithImpl(i, src, /*preserve_distribution=*/true));
    RETURN_IF_FAIL(Erase(i));
    ++removed;
  }
  return removed;
}

StatusOr<size_t> LambEditor::FoldEmptyBranches() {
  RETURN_IF_FAIL(status_);
  if (nodes_.empty() || !IsAlive(root_)) return size_t{0};
  const auto cards = Cardinalities();
  std::vector<uint8_t> was_proven_empty(nodes_.size(), 0);
  bool any_candidate = false;
  for (NodeId i = 0; i < nodes_.size(); ++i) {
    if (!IsAlive(i)) continue;
    const auto upper = cards[i].ProvenUpperBound();
    if (upper && upper->value == 0) {
      was_proven_empty[i] = 1;
      if (nodes_[i].op != HighOp::kEmpty && nodes_[i].op != HighOp::kValues)
        any_candidate = true;
    }
  }
  if (!any_candidate) return size_t{0};

  const auto topo = TopoOrder();
  std::vector<uint8_t> can_drop(nodes_.size(), 0);
  // is_empty[x] == 1 implies x is proven 0-row AND its subtree is discardable.
  std::vector<uint8_t> is_empty(nodes_.size(), 0);
  size_t folded = 0;
  for (const NodeId i : topo) {
    if (!IsAlive(i)) continue;
    const auto& n = nodes_[i];
    if (n.shared_cte || !n.regions.empty() || n.ContainsParameterSlots() ||
        HasOpaqueExpr(n)) {
      continue;
    }
    if (n.op == HighOp::kEmpty) {
      can_drop[i] = 1;
      is_empty[i] = 1;
      continue;
    }
    if (n.op == HighOp::kValues) {
      can_drop[i] = 1;
      is_empty[i] = (n.Values() && n.Values()->empty()) ? 1 : 0;
      continue;
    }
    const bool all_inputs_droppable = std::ranges::all_of(
        n.inputs,
        [&](const HighInput& edge) { return can_drop[edge.producer] != 0; });
    if (!all_inputs_droppable) continue;

    bool fold = false;
    if (was_proven_empty[i] && (i == root_ || !users_[i].empty())) {
      switch (n.op) {
        case HighOp::kAlias:
        case HighOp::kFilter:
        case HighOp::kMap:
        case HighOp::kSlice:
        case HighOp::kOrder:
        case HighOp::kIncrementalSort:
        case HighOp::kTopN:
        case HighOp::kDistinct:
        case HighOp::kUniqueAdjacent:
          if (n.inputs.size() == 1) {
            fold = is_empty[n.inputs[0].producer] != 0 ||
                   NodeOwnEffects(n, nodes_).can_drop;
          }
          break;
        case HighOp::kWindow:
        case HighOp::kUnnest:
          fold = n.inputs.size() == 1 && is_empty[n.inputs[0].producer] != 0;
          break;
        case HighOp::kReduce: {
          // An ungrouped global aggregate returns 1 row on empty input.
          const auto spec = n.ReduceSpec();
          fold = n.inputs.size() == 1 && is_empty[n.inputs[0].producer] != 0 &&
                 spec && !spec->groups.empty() &&
                 std::ranges::all_of(spec->outputs, [](const auto& col) {
                   return col.expression != nullptr;
                 });
          break;
        }
        case HighOp::kJoin:
        case HighOp::kMergeJoin:
        case HighOp::kBandJoin: {
          if (n.inputs.size() != 2 || !n.Join() || !JoinKeysResolve(n, nodes_))
            break;
          const bool le = is_empty[n.inputs[0].producer] != 0;
          const bool re = is_empty[n.inputs[1].producer] != 0;
          switch (n.Join()->kind) {
            case JoinKind::kInner:
            case JoinKind::kSemi:
              fold = le || re;
              break;
            case JoinKind::kLeftOuter:
            case JoinKind::kAnti:
            case JoinKind::kNullAwareAnti:
            case JoinKind::kMark:
            case JoinKind::kSingle:
              fold = le;
              break;
            case JoinKind::kRightOuter:
              fold = re;
              break;
            case JoinKind::kFullOuter:
              fold = le && re;
              break;
          }
          break;
        }
        case HighOp::kFreeJoin: {
          fold = std::ranges::any_of(n.inputs, [&](const auto& in) {
            return is_empty[in.producer] != 0;
          });
          break;
        }
        case HighOp::kSet: {
          const auto* set = n.Set();
          if (!set || n.inputs.empty()) break;
          const bool coercions_safe =
              std::ranges::all_of(n.inputs, [&](const HighInput& edge) {
                return is_empty[edge.producer] != 0 ||
                       SameSetBranchDomain(nodes_[edge.producer].schema,
                                           n.schema);
              });
          if (!coercions_safe) break;
          switch (set->operation) {
            case SetOperationKind::kUnion:
            case SetOperationKind::kUnionAll:
              fold = std::ranges::all_of(n.inputs, [&](const HighInput& edge) {
                return is_empty[edge.producer] != 0;
              });
              break;
            case SetOperationKind::kIntersect:
            case SetOperationKind::kIntersectAll:
              fold = std::ranges::any_of(n.inputs, [&](const HighInput& edge) {
                return is_empty[edge.producer] != 0;
              });
              break;
            case SetOperationKind::kExcept:
            case SetOperationKind::kExceptAll:
              fold = is_empty[n.inputs.front().producer] != 0;
              break;
          }
          break;
        }
        default:
          break;
      }
    }

    if (fold) {
      LambOp empty;
      empty.op = HighOp::kEmpty;
      empty.schema = n.schema;
      empty.label = "Empty";
      // Insert may reallocate nodes_; do not read `n` past this point.
      ASSIGN_OR_RETURN(NodeId, empty_id, Insert(std::move(empty)));
      RETURN_IF_FAIL(ReplaceAllUsesWith(i, empty_id));
      RETURN_IF_FAIL(EraseDeadSubtree(i));
      can_drop.resize(nodes_.size(), 0);
      is_empty.resize(nodes_.size(), 0);
      can_drop[empty_id] = 1;
      is_empty[empty_id] = 1;
      ++folded;
      continue;
    }

    if (NodeOwnEffects(n, nodes_).can_drop) can_drop[i] = 1;
  }
  return folded;
}

namespace {
std::vector<Expression> SplitOrBranches(const Expression& expr,
                                        size_t max_branches) {
  std::vector<Expression> out;
  std::vector<Expression> stack{expr};
  while (!stack.empty()) {
    Expression cur = std::move(stack.back());
    stack.pop_back();
    if (!cur) return {};
    if (cur->Type() == TypeTag::kBinaryExp) {
      const auto& bin = cur->AsBinaryExpression();
      if (bin.Op() == BinaryOperation::kOr) {
        stack.push_back(bin.Right());
        stack.push_back(bin.Left());
        continue;
      }
    }
    if (out.size() >= max_branches) return {};
    out.push_back(std::move(cur));
  }
  return out;
}

bool HasDisjointUniqueColumns(const Schema& left, const Schema& right) {
  for (size_t i = 0; i < left.ColumnCount(); ++i) {
    const auto& name = left.GetColumn(i).Name();
    if (left.Offset(name) != static_cast<int>(i) || right.Offset(name) >= 0) {
      return false;
    }
  }
  for (size_t i = 0; i < right.ColumnCount(); ++i) {
    const auto& name = right.GetColumn(i).Name();
    if (right.Offset(name) != static_cast<int>(i) || left.Offset(name) >= 0) {
      return false;
    }
  }
  return true;
}

enum class SideRef : uint8_t {
  kInvalid = 0,
  kNone = 1,
  kLeft = 2,
  kRight = 3,
  kBoth = 4,
};

SideRef ClassifyConjunctSides(const Expression& expr, const Schema& left,
                              const Schema& right) {
  bool saw_left = false;
  bool saw_right = false;
  std::vector<Expression> stack{expr};
  while (!stack.empty()) {
    Expression cur = std::move(stack.back());
    stack.pop_back();
    if (!cur) return SideRef::kInvalid;
    switch (cur->Type()) {
      case TypeTag::kQueryExp:
      case TypeTag::kAggregateExp:
      case TypeTag::kWindowFunctionExp:
      case TypeTag::kLambdaExp:
        return SideRef::kInvalid;
      case TypeTag::kConstantValue:
        if (const auto* param = dynamic_cast<const ParameterSlot*>(cur.get());
            param && param->UsesPreparedValues()) {
          return SideRef::kInvalid;
        }
        break;
      case TypeTag::kColumnValue: {
        const auto l_off = high_detail::ResolveColumnExprOffset(left, cur);
        const auto r_off = high_detail::ResolveColumnExprOffset(right, cur);
        if (l_off.has_value() == r_off.has_value()) return SideRef::kInvalid;
        if (l_off) saw_left = true;
        if (r_off) saw_right = true;
        break;
      }
      default: {
        auto kids = ExpressionChildren(cur);
        for (auto& kid : kids) stack.push_back(std::move(kid));
        break;
      }
    }
  }
  if (saw_left && saw_right) return SideRef::kBoth;
  if (saw_left) return SideRef::kLeft;
  if (saw_right) return SideRef::kRight;
  return SideRef::kNone;
}

Expression CombineExprs(std::vector<Expression> parts, BinaryOperation op) {
  Expression result;
  for (auto& part : parts) {
    result = result
                 ? BinaryExpressionExp(std::move(result), op, std::move(part))
                 : std::move(part);
  }
  return result;
}
}  // namespace

// R11 (DisjunctiveBranchMask, k <= 64): precompute per-side bitmasks over
// total (no-throw, non-volatile) single-side conjuncts in pure branches of
// Inner/LeftOuter ON predicates. Inner joins pre-reject mask == 0 on both
// sides; LeftOuter joins pre-reject r_mask == 0 on the right side only so left
// rows with l_mask == 0 remain in the stream and are NULL-padded. Pure
// cross-side residuals remain guarded by their branch bit via CASE, while
// non-total branches stay intact and flush preceding pure mask runs in branch
// order to preserve OR/AND short-circuit and error semantics.
StatusOr<size_t> LambEditor::ApplyDisjunctiveBranchMasks() {
  RETURN_IF_FAIL(status_);
  if (nodes_.empty() || !IsAlive(root_)) return size_t{0};
  const auto topo = TopoOrder();
  size_t rewritten = 0;

  auto remove_use = [&](NodeId prod, Use use) {
    auto& pu = users_[prod];
    if (auto it = std::ranges::lower_bound(pu, use);
        it != pu.end() && *it == use) {
      pu.erase(it);
    }
  };
  auto add_use = [&](NodeId prod, Use use) {
    auto& pu = users_[prod];
    pu.insert(std::ranges::lower_bound(pu, use), use);
  };

  for (const NodeId id : topo) {
    if (!IsAlive(id)) continue;
    const auto& n = nodes_[id];
    const auto join = n.Join();
    if (n.op != HighOp::kJoin || n.inputs.size() != 2 || !join ||
        join->lookup.has_value() || join->semi_reduction ||
        join->table != nullptr || join->index != nullptr ||
        !join->projection.empty() || !join->safe_key_guards.empty() ||
        join->comparison != BinaryOperation{} ||
        (join->kind != JoinKind::kInner &&
         join->kind != JoinKind::kLeftOuter) ||
        !n.predicate || !n.regions.empty() || n.ContainsParameterSlots() ||
        ContainsParameterSlot(n.predicate)) {
      continue;
    }

    const NodeId l_id = n.inputs[0].producer;
    const NodeId r_id = n.inputs[1].producer;
    if (!IsAlive(l_id) || !IsAlive(r_id)) continue;
    const Schema lschema = nodes_[l_id].schema;
    const Schema rschema = nodes_[r_id].schema;
    const Schema orig_schema = n.schema;
    const size_t lw = lschema.ColumnCount();
    const size_t rw = rschema.ColumnCount();
    if (orig_schema.ColumnCount() != lw + rw ||
        !HasDisjointUniqueColumns(lschema, rschema)) {
      continue;
    }
    bool schema_matches = true;
    for (size_t c = 0; c < lw && schema_matches; ++c) {
      schema_matches =
          orig_schema.GetColumn(c).Name() == lschema.GetColumn(c).Name() &&
          orig_schema.GetColumn(c).Type() == lschema.GetColumn(c).Type();
    }
    for (size_t c = 0; c < rw && schema_matches; ++c) {
      schema_matches =
          orig_schema.GetColumn(lw + c).Name() == rschema.GetColumn(c).Name() &&
          orig_schema.GetColumn(lw + c).Type() == rschema.GetColumn(c).Type();
    }
    if (!schema_matches) continue;

    // Compact() inside the shrink fixpoint loop can renumber `id`, so skip any
    // join whose inputs already carry an R11 mask column (DisjunctiveUnmask
    // strips mask columns from the join output, leaving parent joins eligible).
    auto has_r11_mask = [](const Schema& sc) {
      for (size_t c = 0; c < sc.ColumnCount(); ++c) {
        const std::string_view cname = sc.GetColumn(c).Name().name;
        if (cname.starts_with("__r11_lmask_") ||
            cname.starts_with("__r11_rmask_")) {
          return true;
        }
      }
      return false;
    };
    if (has_r11_mask(lschema) || has_r11_mask(rschema)) {
      continue;
    }
    const std::string lmask_name = "__r11_lmask_" + std::to_string(id);
    const std::string rmask_name = "__r11_rmask_" + std::to_string(id);

    const auto branches = SplitOrBranches(n.predicate, 64);
    if (branches.size() < 2) continue;

    bool eligible = true;
    uint64_t always_l = 0;
    uint64_t always_r = 0;
    uint64_t pure_mask = 0;
    std::vector<Expression> l_terms(branches.size());
    std::vector<Expression> r_terms(branches.size());
    std::vector<Expression> residuals(branches.size());
    for (size_t i = 0; i < branches.size() && eligible; ++i) {
      const uint64_t bit = uint64_t{1} << i;
      std::vector<Expression> l_parts;
      std::vector<Expression> r_parts;
      std::vector<Expression> c_parts;
      bool branch_pure = true;
      for (auto& conj : SplitConjuncts(branches[i])) {
        const SideRef side = ClassifyConjunctSides(conj, lschema, rschema);
        if (side == SideRef::kInvalid) {
          eligible = false;
          break;
        }
        if (side == SideRef::kLeft &&
            LambEvaluation::Scalar(conj, lschema)
                .CanDiscard(LambEvaluation::Scope::kRow)) {
          l_parts.push_back(std::move(conj));
        } else if (side == SideRef::kRight &&
                   LambEvaluation::Scalar(conj, rschema)
                       .CanDiscard(LambEvaluation::Scope::kRow)) {
          r_parts.push_back(std::move(conj));
        } else {
          if ((side != SideRef::kBoth && side != SideRef::kNone) ||
              !LambEvaluation::Scalar(conj, orig_schema)
                   .CanDiscard(LambEvaluation::Scope::kRow)) {
            branch_pure = false;
          }
          c_parts.push_back(std::move(conj));
        }
      }
      if (!eligible) break;
      if (!branch_pure) {
        always_l |= bit;
        always_r |= bit;
        residuals[i] = branches[i];
        continue;
      }
      if (!l_parts.empty()) {
        l_terms[i] = CombineExprs(std::move(l_parts), BinaryOperation::kAnd);
      } else {
        always_l |= bit;
      }
      if (!r_parts.empty()) {
        r_terms[i] = CombineExprs(std::move(r_parts), BinaryOperation::kAnd);
      } else {
        always_r |= bit;
      }
      if (!c_parts.empty()) {
        residuals[i] = CombineExprs(std::move(c_parts), BinaryOperation::kAnd);
      } else {
        pure_mask |= bit;
      }
    }
    if (!eligible) continue;

    const uint64_t all_mask = branches.size() == 64
                                  ? ~uint64_t{0}
                                  : (uint64_t{1} << branches.size()) - 1;
    const bool need_l = always_l != all_mask;
    const bool need_r = always_r != all_mask;
    if (!need_l && !need_r) continue;

    const auto zero_i64 = ConstantValueExp(Value(int64_t{0}));
    const auto false_lit = ConstantValueExp(Value(false));
    auto make_mask_expr = [&](const std::vector<Expression>& terms,
                              uint64_t always_bits) -> Expression {
      Expression mask_expr;
      if (always_bits != 0) {
        mask_expr = ConstantValueExp(Value(static_cast<int64_t>(always_bits)));
      }
      for (size_t i = 0; i < terms.size(); ++i) {
        if (!terms[i]) continue;
        const auto bit_lit =
            ConstantValueExp(Value(static_cast<int64_t>(uint64_t{1} << i)));
        Expression contrib = CaseExpressionExp({{terms[i], bit_lit}}, zero_i64);
        mask_expr = mask_expr
                        ? FunctionCallExp("__bit_or", {mask_expr, contrib})
                        : std::move(contrib);
      }
      return mask_expr;
    };

    auto make_mask_map = [&](NodeId src_id, const Schema& src_schema,
                             const std::string& mask_name, Expression mask_expr,
                             const char* label) {
      LambOp map;
      map.op = HighOp::kMap;
      map.label = label;
      std::vector<Column> cols;
      cols.reserve(src_schema.ColumnCount() + 1);
      map.columns.reserve(src_schema.ColumnCount() + 1);
      for (size_t c = 0; c < src_schema.ColumnCount(); ++c) {
        const auto& col = src_schema.GetColumn(c);
        cols.push_back(col);
        map.columns.emplace_back(col.Name().name, ColumnValueExp(col.Name()));
      }
      const ColumnName mask_col("", mask_name);
      cols.emplace_back(mask_col, ValueType::kInt64);
      map.columns.emplace_back(mask_name, std::move(mask_expr));
      map.schema = Schema(src_schema.Name(), std::move(cols));
      map.inputs = {{src_id, {}, {}}};
      return map;
    };

    const auto cards = Cardinalities();
    const size_t l_est_rows =
        l_id < cards.size() ? cards[l_id].rows.value_or(0) : 0;
    const size_t l_access_rows =
        l_id < cards.size() ? cards[l_id].access_rows.value_or(0) : 0;
    const size_t r_est_rows =
        r_id < cards.size() ? cards[r_id].rows.value_or(0) : 0;
    const size_t r_access_rows =
        r_id < cards.size() ? cards[r_id].access_rows.value_or(0) : 0;

    auto make_nonzero_filter = [&](NodeId src_id, const Schema& src_schema,
                                   const std::string& mask_name,
                                   const char* label, size_t est_rows,
                                   size_t access_rows) {
      LambOp filter;
      filter.op = HighOp::kFilter;
      filter.label = label;
      filter.schema = src_schema;
      filter.predicate =
          BinaryExpressionExp(ColumnValueExp(ColumnName("", mask_name)),
                              BinaryOperation::kNotEquals, zero_i64);
      filter.inputs = {{src_id, {}, {}}};
      // Conservative sizing estimate: the pre-filter only drops rows failing
      // every branch's single-side predicate (never sets a hard upper_bound).
      // Leaving planned_rows zero would turn the build side into unknown
      // cardinality and trigger the 64 MiB * 4/16 grant floor.
      filter.planned_rows = est_rows;
      filter.access_rows = access_rows;
      return filter;
    };

    // Build residual predicate before mutating the graph.
    const Expression lmask_col = ColumnValueExp(ColumnName("", lmask_name));
    const Expression rmask_col = ColumnValueExp(ColumnName("", rmask_name));
    const Expression base_mask =
        (need_l && need_r)
            ? FunctionCallExp("__bit_and", {lmask_col, rmask_col})
            : (need_l ? lmask_col : rmask_col);
    Expression new_pred;
    if (pure_mask == all_mask) {
      new_pred =
          BinaryExpressionExp(base_mask, BinaryOperation::kNotEquals, zero_i64);
    } else {
      std::vector<Expression> pred_terms;
      uint64_t pending_pure_mask = 0;
      auto flush_pure = [&]() {
        if (pending_pure_mask == 0) return;
        pred_terms.push_back(BinaryExpressionExp(
            FunctionCallExp(
                "__bit_and",
                {base_mask, ConstantValueExp(Value(
                                static_cast<int64_t>(pending_pure_mask)))}),
            BinaryOperation::kNotEquals, zero_i64));
        pending_pure_mask = 0;
      };
      for (size_t i = 0; i < residuals.size(); ++i) {
        const uint64_t bit = uint64_t{1} << i;
        if (!residuals[i]) {
          pending_pure_mask |= bit;
          continue;
        }
        flush_pure();
        if ((always_l & always_r & bit) != 0) {
          pred_terms.push_back(residuals[i]);
          continue;
        }
        Expression bit_test = BinaryExpressionExp(
            FunctionCallExp("__bit_and",
                            {base_mask, ConstantValueExp(
                                            Value(static_cast<int64_t>(bit)))}),
            BinaryOperation::kNotEquals, zero_i64);
        pred_terms.push_back(CaseExpressionExp(
            {{std::move(bit_test), residuals[i]}}, false_lit));
      }
      flush_pure();
      new_pred = CombineExprs(std::move(pred_terms), BinaryOperation::kOr);
    }

    const bool is_inner = join->kind == JoinKind::kInner;
    const std::vector<Use> old_uses = users_[id];
    const bool was_root = (root_ == id);

    LambOp out_map;
    out_map.op = HighOp::kMap;
    out_map.label = "DisjunctiveUnmask";
    out_map.schema = orig_schema;
    out_map.columns.reserve(orig_schema.ColumnCount());
    for (size_t c = 0; c < orig_schema.ColumnCount(); ++c) {
      const auto& col_name = orig_schema.GetColumn(c).Name();
      out_map.columns.emplace_back(col_name.name, ColumnValueExp(col_name));
    }
    out_map.inputs = {{id, {}, {}}};
    ASSIGN_OR_RETURN(NodeId, out_map_id, Insert(std::move(out_map)));
    for (const Use& use : old_uses) {
      remove_use(id, use);
      add_use(out_map_id, use);
      nodes_[use.user].inputs[use.operand].producer = out_map_id;
    }
    if (was_root) root_ = out_map_id;

    NodeId new_l = l_id;
    Schema new_lschema = lschema;
    if (need_l) {
      LambOp l_map =
          make_mask_map(l_id, lschema, lmask_name,
                        make_mask_expr(l_terms, always_l), "DisjunctiveMaskL");
      new_lschema = l_map.schema;
      ASSIGN_OR_RETURN(NodeId, l_map_id, Insert(std::move(l_map)));
      new_l = l_map_id;
      if (is_inner && always_l == 0) {
        ASSIGN_OR_RETURN(
            NodeId, l_filter_id,
            Insert(make_nonzero_filter(new_l, new_lschema, lmask_name,
                                       "DisjunctivePreFilterL", l_est_rows,
                                       l_access_rows)));
        new_l = l_filter_id;
      }
      remove_use(l_id, Use{id, 0});
      add_use(new_l, Use{id, 0});
      // Mask column is appended at the end, so existing equi-join key slots
      // stay valid; clear stale liveness vectors for reanalysis.
      nodes_[id].inputs[0].producer = new_l;
      nodes_[id].inputs[0].required.clear();
      nodes_[id].inputs[0].result = 0;
    }

    NodeId new_r = r_id;
    Schema new_rschema = rschema;
    if (need_r) {
      LambOp r_map =
          make_mask_map(r_id, rschema, rmask_name,
                        make_mask_expr(r_terms, always_r), "DisjunctiveMaskR");
      new_rschema = r_map.schema;
      ASSIGN_OR_RETURN(NodeId, r_map_id, Insert(std::move(r_map)));
      new_r = r_map_id;
      if (always_r == 0) {
        ASSIGN_OR_RETURN(
            NodeId, r_filter_id,
            Insert(make_nonzero_filter(new_r, new_rschema, rmask_name,
                                       "DisjunctivePreFilterR", r_est_rows,
                                       r_access_rows)));
        new_r = r_filter_id;
      }
      remove_use(r_id, Use{id, 1});
      add_use(new_r, Use{id, 1});
      nodes_[id].inputs[1].producer = new_r;
      nodes_[id].inputs[1].required.clear();
      nodes_[id].inputs[1].result = 0;
    }

    ClearStage(nodes_[id]);
    nodes_[id].schema = new_lschema + new_rschema;
    nodes_[id].predicate = std::move(new_pred);
    needs_compact_ = true;
    // R11 is an equivalent rewrite of the join predicate: id and out_map_id
    // emit the exact same row multiset, so preserve planned_rows, access_rows,
    // and downstream distributions (omit Impact::kDistribution).
    std::vector<uint8_t> changed(nodes_.size(), Impact::kNone);
    changed[id] = Impact::kSchema | Impact::kRows | Impact::kFilterInput |
                  Impact::kOrder | Impact::kEffects | Impact::kDemand;
    changed[out_map_id] = Impact::kRows | Impact::kOrder | Impact::kEffects;
    Changed(std::move(changed));
    ++rewritten;
  }
  return rewritten;
}

HighProgram LambEditor::Finish() && {
  HighProgram result;
  result.RunLambPipeline(std::move(*this));
  return result;
}

HighProgram::HighProgram(std::vector<LambOp> instructions) {
  RunLambPipeline(LambEditor(std::move(instructions)));
}

void HighProgram::RunLambPipeline(LambEditor&& edit) {
  status_ = edit.GetStatus();
  if (Valid() && !edit.nodes_.empty()) {
    // Bounded fixpoint over R1 (identity maps), R3/R7 (redundant filters &
    // bounded sorts), R4a (empty branches), R2 (const cols), and R11
    // (disjunctive branch masks) so later rewrites unlock earlier ones.
    constexpr size_t kMaxShrinkPasses = 4;
    for (size_t iter = 0;
         iter < kMaxShrinkPasses && Valid() && !edit.nodes_.empty(); ++iter) {
      size_t iter_edits = 0;
      if (auto removed = edit.EliminateIdentityMaps(); removed.HasValue()) {
        passes_.removed_identity_maps += removed.Value();
        iter_edits += removed.Value();
      } else {
        status_ = removed.GetStatus();
        break;
      }
      // R3 consumes guaranteed predicates forward. R7 propagates demand
      // backward through the residual predicates of that same revision.
      // A bounded sort preserves every guarantee of the unbounded sort,
      // so R7 never invalidates R3's evidence.
      LambEditor::ShrinkPlan plan{edit.Revision(), {}, {}};
      edit.AnalyzeFilters(plan);
      edit.AnalyzeSortDemand(plan);
      const size_t redundant_count = plan.redundant.size();
      const size_t bounded_count = plan.sorts.size();
      passes_.rewritten_filters += redundant_count;
      passes_.bounded_sorts += bounded_count;
      iter_edits += redundant_count + bounded_count;
      status_ = edit.ApplyShrink(std::move(plan));
      if (!Valid()) break;
      // R4a (minimal): fold proven-empty branches on statement-bound programs.
      // Reusable imports preserve logical operators for subsequent edits.
      if (edit.binding_ == LambBinding::kStatement) {
        if (auto folded = edit.FoldEmptyBranches(); folded.HasValue()) {
          passes_.folded_empty += folded.Value();
          iter_edits += folded.Value();
        } else {
          status_ = folded.GetStatus();
          break;
        }
        if (auto elided = edit.ElideConstantColumns(); elided.HasValue()) {
          passes_.elided_const_cols += elided.Value();
          iter_edits += elided.Value();
        } else {
          status_ = elided.GetStatus();
          break;
        }
        if (auto masked = edit.ApplyDisjunctiveBranchMasks();
            masked.HasValue()) {
          passes_.disjunctive_masks += masked.Value();
          iter_edits += masked.Value();
        } else {
          status_ = masked.GetStatus();
          break;
        }
      }
      if (edit.needs_compact_) {
        status_ = edit.Compact();
        if (!Valid()) break;
      }
      if (iter_edits == 0) break;
    }
    passes_.revision = edit.Revision();
    if (Valid()) {
      (void)edit.Cardinalities();
      passes_.reanalyzed = edit.analyses_.reanalyzed;
      cardinality_ = std::move(*edit.analyses_.cardinality);
    }
  }
  const size_t root = edit.root_;
  nodes_ = std::move(edit.nodes_);
  if (!Valid() || nodes_.empty()) return;
  BindInstructions();
  if (!Valid()) return;
  output_.producer = root;
  AnalyzeLiveness();
  AnalyzeOrder();
  PlanConsumerHints(edit);
  BindScalarStages(&edit);
  BindBlockingStages();
  BindPartitionChains();
  status_ = VerifyLamb(nodes_, output_);
}

void HighProgram::BindPartitionChains() {
  passes_.partition_chains = 0;
  if (nodes_.size() < 2) return;
  std::vector<size_t> users(nodes_.size(), 0);
  for (const auto& n : nodes_) {
    for (const auto& edge : n.inputs) {
      if (edge.producer < users.size()) ++users[edge.producer];
    }
    for (const auto& call : n.regions) {
      if (call.error.ok() && call.root < users.size()) ++users[call.root];
    }
  }
  if (output_.producer < users.size()) ++users[output_.producer];

  std::vector<std::optional<PartitionKeyInfo>> key_info(nodes_.size());
  std::vector<std::vector<size_t>> chains;
  auto user_count = [&](size_t idx) { return users[idx]; };
  for (size_t i = 0; i < nodes_.size(); ++i) {
    nodes_[i].partition_chain.reset();
    key_info[i] = ExtractPartitionKeys(nodes_, i);
    if (!key_info[i] || nodes_[i].inputs.empty() ||
        !CanJoinConsumePartitionChain(nodes_, i))
      continue;
    const auto link =
        FindPartitionChainPrev(nodes_, i, user_count, key_info[i]->in_slots);
    if (!link) continue;
    const size_t prev = link->producer;
    if (prev >= i || !key_info[prev]) continue;
    if (!key_info[prev]->spec.CompatibleWith(key_info[i]->spec) ||
        !key_info[prev]->MatchesOutSlots(link->mapped_in_slots))
      continue;
    if (!nodes_[prev].partition_chain) {
      const auto cid = static_cast<uint32_t>(chains.size());
      chains.push_back({prev, i});
      nodes_[prev].partition_chain =
          LambPartitionChain{cid, 0U, 2U, key_info[prev]->spec};
      nodes_[i].partition_chain =
          LambPartitionChain{cid, 1U, 2U, key_info[i]->spec};
    } else {
      const auto cid = nodes_[prev].partition_chain->chain_id;
      const auto stage_idx =
          static_cast<uint32_t>(nodes_[prev].partition_chain->stage_index + 1U);
      chains[cid].push_back(i);
      nodes_[i].partition_chain =
          LambPartitionChain{cid, stage_idx, stage_idx + 1U, key_info[i]->spec};
    }
  }
  for (const auto& members : chains) {
    const auto len = static_cast<uint32_t>(members.size());
    for (const size_t idx : members) {
      nodes_[idx].partition_chain->chain_length = len;
    }
  }
  passes_.partition_chains = chains.size();
}

void HighProgram::BindBlockingStages() {
  for (size_t i = 0; i < nodes_.size(); ++i) {
    auto& node = nodes_[i];
    node.singleton_identity = node.inputs.size() == 1 &&
                              Cardinality(node.inputs.front().producer)
                                      .upper_bound.value_or(SIZE_MAX) <= 1 &&
                              CanForwardSingleton(nodes_, node);
    node.working_set_bytes = node.singleton_identity ? 0 : WorkingSet(*this, i);
  }
  if (std::ranges::any_of(nodes_,
                          [](const LambOp& n) { return !n.regions.empty(); })) {
    BindPartitionChains();
  }
}

namespace {
// Exact, non-estimate per-column facts derived strictly from schema constraints
// (base scans), immutable kValues, and proven row-filtering predicates (never
// TableStatistics or ParameterSlots).
struct ExactColFact {
  bool not_null{false};
  bool has_int{false};
  ValueType int_type{ValueType::kInt64};
  int64_t int_lo{INT64_MIN};
  int64_t int_hi{INT64_MAX};
  bool has_dbl_lo{false};
  bool has_dbl_hi{false};
  double dbl_lo{0.0};
  double dbl_hi{0.0};

  [[nodiscard]] bool HasDoubleRange() const noexcept {
    return has_dbl_lo && has_dbl_hi && std::isfinite(dbl_lo) &&
           std::isfinite(dbl_hi) && dbl_lo <= dbl_hi;
  }

  void IntersectInt(ValueType type, int64_t lo, int64_t hi) noexcept {
    if (!has_int) {
      has_int = true;
      int_type = type;
      int_lo = lo;
      int_hi = hi;
      return;
    }
    if (int_type != type) return;
    int_lo = std::max(int_lo, lo);
    int_hi = std::min(int_hi, hi);
  }

  void IntersectDoubleLo(double v) noexcept {
    if (!std::isfinite(v)) return;
    // SQL treats -0.0 == +0.0; widen zero endpoints to preserve signed zero.
    const double lo = v == 0.0 ? -0.0 : v;
    if (!has_dbl_lo || lo > dbl_lo) {
      has_dbl_lo = true;
      dbl_lo = lo;
    }
  }

  void IntersectDoubleHi(double v) noexcept {
    if (!std::isfinite(v)) return;
    const double hi = v == 0.0 ? 0.0 : v;
    if (!has_dbl_hi || hi < dbl_hi) {
      has_dbl_hi = true;
      dbl_hi = hi;
    }
  }

  void ClearBounds() noexcept {
    has_int = false;
    int_lo = INT64_MIN;
    int_hi = INT64_MAX;
    has_dbl_lo = false;
    has_dbl_hi = false;
    dbl_lo = 0.0;
    dbl_hi = 0.0;
  }
};

[[nodiscard]] bool AcceptsExactIntBound(const Column& col) noexcept {
  const ValueType t = col.Type();
  return (t == ValueType::kInt64 && !col.IsUnsigned() && !col.IsBool()) ||
         t == ValueType::kDate;
}

[[nodiscard]] bool IsStrictNullComparison(BinaryOperation op) noexcept {
  switch (op) {
    case BinaryOperation::kEquals:
    case BinaryOperation::kNotEquals:
    case BinaryOperation::kLessThan:
    case BinaryOperation::kLessThanEquals:
    case BinaryOperation::kGreaterThan:
    case BinaryOperation::kGreaterThanEquals:
      return true;
    default:
      return false;
  }
}

void ApplyPredicateExactFacts(const Expression& pred, const Schema& schema,
                              std::vector<ExactColFact>& facts) {
  if (!pred || facts.size() != schema.ColumnCount()) return;
  for (const Expression& c : SplitConjuncts(pred)) {
    if (!c) continue;
    if (c->Type() == TypeTag::kUnaryExp) {
      const auto& un = c->AsUnaryExpression();
      if (un.Op() == UnaryOperation::kIsNotNull) {
        if (const auto slot =
                high_detail::ResolveColumnExprOffset(schema, un.Child());
            slot && *slot < facts.size()) {
          facts[*slot].not_null = true;
        }
      }
      continue;
    }
    if (c->Type() != TypeTag::kBinaryExp) continue;
    const auto& bin = c->AsBinaryExpression();
    if (!IsStrictNullComparison(bin.Op())) continue;
    if (const auto lslot =
            high_detail::ResolveColumnExprOffset(schema, bin.Left());
        lslot && *lslot < facts.size()) {
      facts[*lslot].not_null = true;
    }
    if (const auto rslot =
            high_detail::ResolveColumnExprOffset(schema, bin.Right());
        rslot && *rslot < facts.size()) {
      facts[*rslot].not_null = true;
    }
    // ParameterSlots can be rebound across executions; never bake their bounds.
    if (ContainsParameterSlot(c)) continue;
    const bool reversed =
        bin.Left() && bin.Left()->Type() == TypeTag::kConstantValue;
    const auto& col_e = reversed ? bin.Right() : bin.Left();
    const auto& lit_e = reversed ? bin.Left() : bin.Right();
    if (!col_e || col_e->Type() != TypeTag::kColumnValue || !lit_e ||
        lit_e->Type() != TypeTag::kConstantValue) {
      continue;
    }
    const auto slot = high_detail::ResolveColumnExprOffset(schema, col_e);
    if (!slot || *slot >= facts.size()) continue;
    const Column& col = schema.GetColumn(*slot);
    const Value& val = lit_e->AsConstantValue().GetValue();
    if (val.IsNull() || col.Type() != val.type ||
        col.IsUnsigned() != val.IsUnsigned()) {
      continue;
    }
    BinaryOperation op = bin.Op();
    if (reversed) {
      if (op == BinaryOperation::kGreaterThan)
        op = BinaryOperation::kLessThan;
      else if (op == BinaryOperation::kGreaterThanEquals)
        op = BinaryOperation::kLessThanEquals;
      else if (op == BinaryOperation::kLessThan)
        op = BinaryOperation::kGreaterThan;
      else if (op == BinaryOperation::kLessThanEquals)
        op = BinaryOperation::kGreaterThanEquals;
    }
    if (AcceptsExactIntBound(col)) {
      const int64_t v = val.value.int_value;
      switch (op) {
        case BinaryOperation::kEquals:
          facts[*slot].IntersectInt(col.Type(), v, v);
          break;
        case BinaryOperation::kGreaterThan:
          if (v < INT64_MAX)
            facts[*slot].IntersectInt(col.Type(), v + 1, INT64_MAX);
          break;
        case BinaryOperation::kGreaterThanEquals:
          facts[*slot].IntersectInt(col.Type(), v, INT64_MAX);
          break;
        case BinaryOperation::kLessThan:
          if (v > INT64_MIN)
            facts[*slot].IntersectInt(col.Type(), INT64_MIN, v - 1);
          break;
        case BinaryOperation::kLessThanEquals:
          facts[*slot].IntersectInt(col.Type(), INT64_MIN, v);
          break;
        default:
          break;
      }
    } else if (col.Type() == ValueType::kDouble &&
               std::isfinite(val.value.double_value)) {
      const double d = val.value.double_value;
      switch (op) {
        case BinaryOperation::kEquals:
          facts[*slot].IntersectDoubleLo(d);
          facts[*slot].IntersectDoubleHi(d);
          break;
        case BinaryOperation::kGreaterThan:
        case BinaryOperation::kGreaterThanEquals:
          facts[*slot].IntersectDoubleLo(d);
          break;
        case BinaryOperation::kLessThan:
        case BinaryOperation::kLessThanEquals:
          facts[*slot].IntersectDoubleHi(d);
          break;
        default:
          break;
      }
    }
  }
}

[[nodiscard]] bool ExprSafeForFrameLiterals(const Expression& expr,
                                            const Schema& schema) {
  if (!expr || ContainsParameterSlot(expr)) return false;
  return !ExpressionMayProduceCollation(
      expr, Collation::kCaseInsensitive, [&](const ColumnName& cn) {
        const auto off = high_detail::ResolveColumnOffset(schema, cn);
        return !off || schema.GetColumn(*off).GetCollation() != 0;
      });
}

[[nodiscard]] std::span<const int64_t> SafeFrameLiterals(
    const LambScalar& prog, const LambLiteralFrame& frame) noexcept {
  if (prog.num_frame_slots == 0 || frame.words.size() < prog.num_frame_slots) {
    return {};
  }
  for (const auto& inst : prog.code) {
    if (inst.kind != LambScalar::Kind::kFrameSlot) continue;
    if (inst.lhs >= prog.num_frame_slots) return {};
    if (inst.type == ValueType::kDouble) {
      const double d = std::bit_cast<double>(frame.words[inst.lhs]);
      if (!std::isfinite(d) || (d == 0.0 && std::signbit(d))) return {};
    }
  }
  return std::span<const int64_t>(frame.words.data(), prog.num_frame_slots);
}

[[nodiscard]] std::vector<std::vector<ExactColFact>> PropagateExactColFacts(
    std::span<const LambOp> nodes) {
  std::vector<std::vector<ExactColFact>> facts(nodes.size());
  auto copy_with_compat = [](const Schema& dst_schema, size_t dst_c,
                             const Schema& src_schema, size_t src_c,
                             const ExactColFact& src_fact) -> ExactColFact {
    ExactColFact out = src_fact;
    if (dst_schema.GetColumn(dst_c).Type() !=
            src_schema.GetColumn(src_c).Type() ||
        dst_schema.GetColumn(dst_c).IsUnsigned() !=
            src_schema.GetColumn(src_c).IsUnsigned() ||
        dst_schema.GetColumn(dst_c).IsBool() !=
            src_schema.GetColumn(src_c).IsBool()) {
      out.ClearBounds();
    }
    return out;
  };
  auto copy_projection = [&](size_t dst_idx, size_t src_idx,
                             const LambOp& node) {
    const auto& src_facts = facts[src_idx];
    const auto& src_schema = nodes[src_idx].schema;
    auto& cur = facts[dst_idx];
    if (!node.projection.empty() &&
        node.projection.size() == node.schema.ColumnCount()) {
      for (size_t c = 0; c < node.projection.size(); ++c) {
        const size_t src_c = node.projection[c];
        if (src_c < src_facts.size() && src_c < src_schema.ColumnCount()) {
          cur[c] = copy_with_compat(node.schema, c, src_schema, src_c,
                                    src_facts[src_c]);
        }
      }
      return true;
    }
    if (node.schema.ColumnCount() == src_facts.size() &&
        node.schema.ColumnCount() == src_schema.ColumnCount()) {
      for (size_t c = 0; c < src_facts.size(); ++c) {
        cur[c] = copy_with_compat(node.schema, c, src_schema, c, src_facts[c]);
      }
      return true;
    }
    return false;
  };

  for (size_t i = 0; i < nodes.size(); ++i) {
    const auto& n = nodes[i];
    auto& cur = facts[i];
    cur.resize(n.schema.ColumnCount());
    switch (n.op) {
      case HighOp::kScan:
      case HighOp::kVectorScan:
      case HighOp::kIndexScan:
      case HighOp::kIndexOnlyScan: {
        for (size_t c = 0; c < n.schema.ColumnCount(); ++c) {
          cur[c].not_null = n.schema.GetColumn(c).IsNotNull();
        }
        if (n.op == HighOp::kIndexScan || n.op == HighOp::kIndexOnlyScan) {
          const auto& scan = n.Scan();
          if (scan && scan->where && !scan->lock_rows && !scan->projection &&
              scan->select.empty() && scan->schema == n.schema) {
            ApplyPredicateExactFacts(scan->where, n.schema, cur);
          }
        }
        break;
      }
      case HighOp::kValues: {
        const auto vals = n.Values();
        if (!vals || vals->empty()) break;
        const size_t width = n.schema.ColumnCount();
        bool shape_ok = true;
        for (const auto& row : *vals) {
          if (row.Count() != width) {
            shape_ok = false;
            break;
          }
        }
        if (!shape_ok) break;
        for (size_t c = 0; c < width; ++c) {
          const Column& col = n.schema.GetColumn(c);
          bool any_null = false;
          bool saw_non_null = false;
          bool int_ok = AcceptsExactIntBound(col);
          bool dbl_ok = col.Type() == ValueType::kDouble;
          int64_t int_lo = INT64_MAX;
          int64_t int_hi = INT64_MIN;
          double dbl_lo = 0.0;
          double dbl_hi = 0.0;
          for (const auto& row : *vals) {
            const Value& v = row[c];
            if (v.IsNull()) {
              any_null = true;
              continue;
            }
            if (int_ok && (v.type != col.Type() || v.IsUnsigned())) {
              int_ok = false;
            }
            if (dbl_ok && (v.type != ValueType::kDouble ||
                           !std::isfinite(v.value.double_value))) {
              dbl_ok = false;
            }
            if (int_ok) {
              int_lo = std::min(int_lo, v.value.int_value);
              int_hi = std::max(int_hi, v.value.int_value);
            } else if (dbl_ok) {
              const double d = v.value.double_value;
              const double lo = d == 0.0 ? -0.0 : d;
              const double hi = d == 0.0 ? 0.0 : d;
              if (!saw_non_null || lo < dbl_lo) dbl_lo = lo;
              if (!saw_non_null || hi > dbl_hi) dbl_hi = hi;
            }
            saw_non_null = true;
          }
          cur[c].not_null = !any_null;
          if (saw_non_null && int_ok && int_lo <= int_hi) {
            cur[c].IntersectInt(col.Type(), int_lo, int_hi);
          } else if (saw_non_null && dbl_ok && dbl_lo <= dbl_hi) {
            cur[c].has_dbl_lo = true;
            cur[c].has_dbl_hi = true;
            cur[c].dbl_lo = dbl_lo;
            cur[c].dbl_hi = dbl_hi;
          }
        }
        break;
      }
      case HighOp::kFilter: {
        if (n.inputs.size() != 1 || n.inputs[0].producer >= i) break;
        const size_t src = n.inputs[0].producer;
        if (nodes[src].schema.ColumnCount() == n.schema.ColumnCount()) {
          for (size_t c = 0; c < n.schema.ColumnCount(); ++c) {
            cur[c] = copy_with_compat(n.schema, c, nodes[src].schema, c,
                                      facts[src][c]);
          }
        }
        if (n.predicate) {
          ApplyPredicateExactFacts(n.predicate, n.schema, cur);
        }
        break;
      }
      case HighOp::kMap: {
        if (n.inputs.size() != 1 || n.inputs[0].producer >= i) break;
        const size_t src = n.inputs[0].producer;
        if (!n.projection.empty() &&
            n.projection.size() == n.schema.ColumnCount()) {
          (void)copy_projection(i, src, n);
          break;
        }
        if (n.columns.size() != n.schema.ColumnCount()) break;
        const auto& src_facts = facts[src];
        const auto& src_schema = nodes[src].schema;
        for (size_t c = 0; c < n.columns.size(); ++c) {
          const Expression& expr = n.columns[c].expression;
          if (!expr) continue;
          if (expr->Type() == TypeTag::kColumnValue) {
            if (const auto slot =
                    high_detail::ResolveColumnExprOffset(src_schema, expr);
                slot && *slot < src_facts.size() &&
                *slot < src_schema.ColumnCount()) {
              cur[c] = copy_with_compat(n.schema, c, src_schema, *slot,
                                        src_facts[*slot]);
            }
          } else if (expr->Type() == TypeTag::kConstantValue) {
            if (dynamic_cast<const ParameterSlot*>(expr.get()) != nullptr) {
              continue;
            }
            const Value& v = expr->AsConstantValue().GetValue();
            if (v.IsNull()) continue;
            cur[c].not_null = true;
            const Column& out_col = n.schema.GetColumn(c);
            if (AcceptsExactIntBound(out_col) && v.type == out_col.Type() &&
                !v.IsUnsigned()) {
              cur[c].IntersectInt(out_col.Type(), v.value.int_value,
                                  v.value.int_value);
            } else if (out_col.Type() == ValueType::kDouble &&
                       v.type == ValueType::kDouble &&
                       std::isfinite(v.value.double_value)) {
              cur[c].IntersectDoubleLo(v.value.double_value);
              cur[c].IntersectDoubleHi(v.value.double_value);
            }
          } else if (expr->Type() == TypeTag::kUnaryExp) {
            const UnaryOperation op = expr->AsUnaryExpression().Op();
            if (op == UnaryOperation::kIsNull ||
                op == UnaryOperation::kIsNotNull ||
                op == UnaryOperation::kIsTrue ||
                op == UnaryOperation::kIsNotTrue ||
                op == UnaryOperation::kIsFalse ||
                op == UnaryOperation::kIsNotFalse) {
              cur[c].not_null = true;
            }
          } else if (expr->Type() == TypeTag::kBinaryExp) {
            const BinaryOperation op = expr->AsBinaryExpression().Op();
            if (op == BinaryOperation::kIsDistinctFrom ||
                op == BinaryOperation::kIsNotDistinctFrom) {
              cur[c].not_null = true;
            }
          }
        }
        break;
      }
      case HighOp::kAlias:
      case HighOp::kSlice:
      case HighOp::kOrder:
      case HighOp::kIncrementalSort:
      case HighOp::kTopN:
      case HighOp::kDistinct:
      case HighOp::kUniqueAdjacent:
      case HighOp::kSkipScanDistinct: {
        if (n.inputs.size() == 1 && n.inputs[0].producer < i) {
          (void)copy_projection(i, n.inputs[0].producer, n);
        }
        break;
      }
      case HighOp::kReduce: {
        if (n.inputs.size() != 1 || n.inputs[0].producer >= i) break;
        const auto reduce = n.ReduceSpec();
        if (!reduce || reduce->case_insensitive ||
            reduce->groups.size() + reduce->outputs.size() !=
                n.schema.ColumnCount()) {
          break;
        }
        const size_t src = n.inputs[0].producer;
        const auto& src_facts = facts[src];
        const auto& src_schema = nodes[src].schema;
        for (size_t c = 0; c < reduce->groups.size(); ++c) {
          if (const auto slot = high_detail::ResolveColumnExprOffset(
                  src_schema, reduce->groups[c].expression);
              slot && *slot < src_facts.size() &&
              *slot < src_schema.ColumnCount()) {
            cur[c] = copy_with_compat(n.schema, c, src_schema, *slot,
                                      src_facts[*slot]);
          }
        }
        break;
      }
      case HighOp::kSet: {
        if (n.inputs.empty() || !n.Set()) break;
        using enum SetOperationKind;
        const SetOperationKind kind = n.Set()->operation;
        for (size_t slot = 0; slot < n.schema.ColumnCount(); ++slot) {
          const Column& out_col = n.schema.GetColumn(slot);
          bool domain_ok = true;
          for (const auto& edge : n.inputs) {
            if (edge.producer >= i ||
                slot >= nodes[edge.producer].schema.ColumnCount() ||
                !high_detail::SameSetDomain(
                    nodes[edge.producer].schema.GetColumn(slot), out_col)) {
              domain_ok = false;
              break;
            }
          }
          if (!domain_ok) continue;
          if (kind == kExcept || kind == kExceptAll) {
            cur[slot] = facts[n.inputs[0].producer][slot];
            continue;
          }
          const bool is_union = (kind == kUnion || kind == kUnionAll);
          bool merged_not_null = is_union;
          bool int_ok = true;
          bool has_int = false;
          ValueType int_type = ValueType::kInt64;
          int64_t int_lo = 0;
          int64_t int_hi = 0;
          bool dbl_ok = true;
          bool has_dbl = false;
          double dbl_lo = 0.0;
          double dbl_hi = 0.0;
          for (const auto& edge : n.inputs) {
            const ExactColFact& sf = facts[edge.producer][slot];
            merged_not_null = is_union ? (merged_not_null && sf.not_null)
                                       : (merged_not_null || sf.not_null);
            if (!sf.has_int) {
              if (is_union) int_ok = false;
            } else if (!has_int) {
              has_int = true;
              int_type = sf.int_type;
              int_lo = sf.int_lo;
              int_hi = sf.int_hi;
            } else if (int_type != sf.int_type) {
              int_ok = false;
            } else if (is_union) {
              int_lo = std::min(int_lo, sf.int_lo);
              int_hi = std::max(int_hi, sf.int_hi);
            } else {
              int_lo = std::max(int_lo, sf.int_lo);
              int_hi = std::min(int_hi, sf.int_hi);
            }
            if (!sf.HasDoubleRange()) {
              if (is_union) dbl_ok = false;
            } else if (!has_dbl) {
              has_dbl = true;
              dbl_lo = sf.dbl_lo;
              dbl_hi = sf.dbl_hi;
            } else if (is_union) {
              dbl_lo = std::min(dbl_lo, sf.dbl_lo);
              dbl_hi = std::max(dbl_hi, sf.dbl_hi);
            } else {
              dbl_lo = std::max(dbl_lo, sf.dbl_lo);
              dbl_hi = std::min(dbl_hi, sf.dbl_hi);
            }
          }
          cur[slot].not_null = merged_not_null;
          if (int_ok && has_int && int_lo <= int_hi) {
            cur[slot].IntersectInt(int_type, int_lo, int_hi);
          }
          if (dbl_ok && has_dbl && dbl_lo <= dbl_hi) {
            cur[slot].has_dbl_lo = true;
            cur[slot].has_dbl_hi = true;
            cur[slot].dbl_lo = dbl_lo;
            cur[slot].dbl_hi = dbl_hi;
          }
        }
        break;
      }
      case HighOp::kJoin:
      case HighOp::kMergeJoin:
      case HighOp::kBandJoin:
      case HighOp::kLateMaterializationJoin: {
        if (n.inputs.size() != 2 || !n.Join()) break;
        const size_t lsrc = n.inputs[0].producer;
        const size_t rsrc = n.inputs[1].producer;
        if (lsrc >= i || rsrc >= i) break;
        const size_t lwidth = nodes[lsrc].schema.ColumnCount();
        const size_t rwidth = nodes[rsrc].schema.ColumnCount();
        if (n.Join()->OutputsLeftOnly()) {
          if (n.schema.ColumnCount() == lwidth) cur = facts[lsrc];
          break;
        }
        if (n.Join()->kind == JoinKind::kMark) {
          if (n.schema.ColumnCount() == lwidth + 1) {
            std::copy_n(facts[lsrc].begin(), lwidth, cur.begin());
          }
          break;
        }
        if (n.schema.ColumnCount() != lwidth + rwidth) break;
        const JoinKind kind = n.Join()->kind;
        if (kind == JoinKind::kInner || kind == JoinKind::kLeftOuter ||
            kind == JoinKind::kSingle) {
          std::copy_n(facts[lsrc].begin(), lwidth, cur.begin());
        }
        if (kind == JoinKind::kInner || kind == JoinKind::kRightOuter) {
          std::copy_n(facts[rsrc].begin(), rwidth,
                      cur.begin() + static_cast<std::ptrdiff_t>(lwidth));
        }
        if (kind == JoinKind::kInner && n.predicate) {
          ApplyPredicateExactFacts(n.predicate, n.schema, cur);
        }
        break;
      }
      default:
        break;
    }
  }
  return facts;
}
}  // namespace

void HighProgram::BindScalarStages(const LambEditor* edit) {
  passes_.stage_opt_regions = 0;
  passes_.stage_opt_fused_spans = 0;
  passes_.stage_opt_fanout_groups = 0;
  passes_.stage_opt_fanout_branches = 0;
  passes_.stage_opt_unchecked = 0;
  passes_.stage_opt_in_range = 0;

  auto approx_row_bytes = [](const Schema& schema, std::span<const size_t> cols,
                             size_t extra_outputs) noexcept {
    size_t bytes = extra_outputs * 9U;
    for (const size_t c : cols) {
      if (c >= schema.ColumnCount()) continue;
      const ValueType vt = schema.GetColumn(c).Type();
      bytes += (vt == ValueType::kVarChar || vt == ValueType::kBytes ||
                vt == ValueType::kNumeric)
                   ? 17U
                   : 9U;
    }
    return std::max<size_t>(bytes, 16U);
  };
  auto filter_selectivity =
      [&](size_t filter_idx) noexcept -> std::optional<Estimate<double>> {
    if (filter_idx >= cardinality_.size() || nodes_[filter_idx].inputs.empty())
      return {};
    const size_t parent_idx = nodes_[filter_idx].inputs.front().producer;
    if (parent_idx >= cardinality_.size()) return {};
    const auto out_rows = cardinality_[filter_idx].rows;
    const auto in_rows = cardinality_[parent_idx].rows;
    if (!out_rows || !in_rows || *in_rows == 0) return {};
    const double ratio =
        static_cast<double>(*out_rows) / static_cast<double>(*in_rows);
    return Estimate<double>(std::clamp(ratio, 0.0, 1.0));
  };
  const std::vector<std::vector<ExactColFact>> node_facts =
      PropagateExactColFacts(nodes_);
  std::vector<std::optional<LambLiteralFrame>> filter_frames(nodes_.size());
  auto plan_stage =
      [&](StageProgram& sp, const LambProjectionStage::Item* filter_item,
          const LambLiteralFrame* filter_frame,
          std::span<const LambProjectionStage::Item> proj_items,
          std::span<const std::optional<LambLiteralFrame>> proj_frames,
          const Schema& schema, size_t schema_node_idx,
          std::optional<size_t> filter_node_idx, size_t out_count) {
        const std::span<const ExactColFact> proj_src_facts =
            schema_node_idx < node_facts.size()
                ? node_facts[schema_node_idx]
                : std::span<const ExactColFact>{};
        std::span<const ExactColFact> filter_src_facts{};
        if (filter_node_idx && *filter_node_idx < nodes_.size() &&
            nodes_[*filter_node_idx].inputs.size() == 1) {
          const size_t pre_filter_idx =
              nodes_[*filter_node_idx].inputs.front().producer;
          if (pre_filter_idx < node_facts.size() &&
              node_facts[pre_filter_idx].size() == schema.ColumnCount()) {
            filter_src_facts = node_facts[pre_filter_idx];
          }
        }
        std::vector<const LambScalar*> frames;
        frames.reserve((filter_item ? 1U : 0U) + proj_items.size());
        if (filter_item) frames.push_back(&filter_item->program);
        for (const auto& it : proj_items) frames.push_back(&it.program);
        std::vector<StageOptResult> analyses;
        analyses.reserve(frames.size());
        std::vector<Proven<bool>> not_null_guards;
        std::vector<ZoneMap> zm_storage;
        std::vector<Guard<const ZoneMap*>> zm_guards;
        for (size_t fi = 0; fi < frames.size(); ++fi) {
          const bool is_filter = filter_item != nullptr && fi == 0;
          const std::span<const ExactColFact> src_facts =
              is_filter ? filter_src_facts : proj_src_facts;
          const size_t pi = fi - (filter_item != nullptr ? 1U : 0U);
          const auto& item = is_filter ? *filter_item : proj_items[pi];
          StageOptOptions opt;
          opt.root_true_only = is_filter;
          opt.input_columns = item.inputs;
          StageInputGuards guards;
          if (!item.inputs.empty()) {
            not_null_guards.clear();
            zm_storage.clear();
            zm_guards.clear();
            not_null_guards.reserve(item.inputs.size());
            zm_storage.reserve(item.inputs.size());
            zm_guards.reserve(item.inputs.size());
            bool any_zm = false;
            for (const size_t col : item.inputs) {
              const ExactColFact fact =
                  col < src_facts.size() ? src_facts[col] : ExactColFact{};
              not_null_guards.emplace_back(fact.not_null);
              if (fact.has_int && fact.int_lo <= fact.int_hi) {
                ZoneMap zm;
                if (fact.int_type == ValueType::kDate) {
                  zm.AddDateRange(fact.int_lo, fact.int_hi, 1);
                } else {
                  zm.AddIntRange(fact.int_lo, fact.int_hi, 1);
                }
                if (!fact.not_null) zm.AddNull();
                zm_storage.push_back(std::move(zm));
                zm_guards.emplace_back(&zm_storage.back());
                any_zm = true;
              } else if (fact.HasDoubleRange()) {
                ZoneMap zm;
                zm.AddDoubleRange(fact.dbl_lo, fact.dbl_hi, true, false, 1);
                if (!fact.not_null) zm.AddNull();
                zm_storage.push_back(std::move(zm));
                zm_guards.emplace_back(&zm_storage.back());
                any_zm = true;
              } else {
                zm_guards.emplace_back(nullptr);
              }
            }
            guards.not_null = not_null_guards;
            if (any_zm) guards.zone_maps = zm_guards;
          }
          const LambLiteralFrame* frame_ptr =
              is_filter ? filter_frame
                        : (pi < proj_frames.size() && proj_frames[pi]
                               ? &*proj_frames[pi]
                               : nullptr);
          if (frame_ptr != nullptr) {
            guards.frame_literals = SafeFrameLiterals(*frames[fi], *frame_ptr);
          }
          analyses.push_back(AnalyzeLambScalar(*frames[fi], opt, guards));
          passes_.stage_opt_unchecked += analyses.back().stats.unchecked_proven;
          passes_.stage_opt_in_range += analyses.back().stats.in_range_detected;
        }
        StagePlanOptions plan_opts;
        plan_opts.bytes_per_row =
            approx_row_bytes(schema, sp.input_cols, out_count);
        if (filter_node_idx)
          plan_opts.filter_selectivity = filter_selectivity(*filter_node_idx);
        plan_opts.frame_analyses = analyses;
        PlanStageRegions(sp, frames, plan_opts);
        passes_.stage_opt_regions += sp.regions.size();
      };

  for (size_t node_idx = 0; node_idx < nodes_.size(); ++node_idx) {
    auto& node = nodes_[node_idx];
    if (node.op == HighOp::kMap && node.inputs.size() == 1 &&
        node.projection.empty()) {
      const auto prior = node.ProjectionStage();
      if (prior && prior->masked_call) continue;
      if (prior) node.attrs = std::monostate{};
      const auto& schema = nodes_[node.inputs.front().producer].schema;
      std::vector<std::optional<LambLiteralFrame>> proj_frames;
      auto projection =
          MatchProjection(node.columns, schema, &node, &proj_frames);
      if (!projection.items.empty() || !projection.tile_calls.empty()) {
        auto stage =
            std::make_shared<LambProjectionStage>(std::move(projection));
        for (size_t ii = 0; ii < stage->items.size() && ii < proj_frames.size();
             ++ii) {
          bool safe = true;
          if (!stage->result_slots.empty()) {
            for (const size_t s : stage->result_slots) {
              if (s >= node.columns.size() ||
                  !ExprSafeForFrameLiterals(node.columns[s].expression,
                                            schema)) {
                safe = false;
                break;
              }
            }
          } else {
            const size_t s = stage->items[ii].output;
            safe = s < node.columns.size() &&
                   ExprSafeForFrameLiterals(node.columns[s].expression, schema);
          }
          if (!safe) proj_frames[ii].reset();
        }
        size_t src = node.inputs.front().producer;
        bool chain_single = true;
        while (src < nodes_.size() &&
               IsTransparentFusionNode(nodes_[src], schema.ColumnCount())) {
          if (edit && edit->Users(src).size() != 1) {
            chain_single = false;
            break;
          }
          const size_t next_src = nodes_[src].inputs.front().producer;
          if (next_src >= src ||
              nodes_[next_src].schema.ColumnCount() != schema.ColumnCount()) {
            break;
          }
          src = next_src;
        }
        const auto& filter = nodes_[src];
        // Region binding preserves the data-flow edges. Only a previously
        // proved single-use selection can remain fused after rebinding.
        const bool single = edit
                                ? (chain_single && edit->Users(src).size() == 1)
                                : (prior && prior->HasFusedFilter());
        const FusionNodeDesc prod_desc{
            .domain_kind = DomainKind::kSubset,
            .producer = FusionNodeDesc::kNoProducer,
            .user_count = single ? 1U : 2U,
            .scalar_eligible = filter.FilterStage().has_value(),
            .shared_cte = filter.shared_cte != 0,
            .has_regions = !filter.regions.empty(),
            .covers_input = true,
        };
        const FusionNodeDesc cons_desc{
            .domain_kind = DomainKind::kSubset,
            .producer = static_cast<uint32_t>(src),
            .user_count = 1U,
            .scalar_eligible = true,
            .shared_cte = node.shared_cte != 0,
            .has_regions = !node.regions.empty(),
            .covers_input = CoversProjection(*stage, node, schema),
        };
        const LambProjectionStage::Item* fused_filter = nullptr;
        const LambLiteralFrame* fused_filter_frame = nullptr;
        std::optional<size_t> fused_filter_idx;
        if (CanFuseStageEdge(prod_desc, cons_desc)) {
          fused_filter = filter.FilterStage()->predicate.get();
          fused_filter_idx = src;
          if (src < filter_frames.size() && filter_frames[src]) {
            fused_filter_frame = &*filter_frames[src];
          }
        }
        std::vector<StageProgram::Passthrough> passthrough;
        size_t next_out = 0;
        for (size_t c = 0; c < node.columns.size(); ++c) {
          if (!node.RetainMapOutput(c, schema)) continue;
          if (next_out < stage->OutputCount() &&
              stage->OutputSlot(next_out) == c) {
            ++next_out;
            continue;
          }
          if (auto slot = high_detail::ResolveColumnExprOffset(
                  schema, node.columns[c].expression)) {
            passthrough.push_back({*slot, c});
          }
        }
        stage->stage_program =
            stage->BuildStageProgram(fused_filter, passthrough);
        plan_stage(stage->stage_program, fused_filter, fused_filter_frame,
                   stage->items, proj_frames, schema,
                   node.inputs.front().producer, fused_filter_idx,
                   stage->OutputCount());
        node.attrs = LambStage{node.inputs.front().Rows(), std::move(stage)};
      }
    }
    if (edit && node.op == HighOp::kFilter && !node.predicate_enforced &&
        node.inputs.size() == 1) {
      const auto& schema = nodes_[node.inputs.front().producer].schema;
      LambLiteralFrame ff;
      if (auto filter = LambFilterStage::Match(node.predicate, schema, &ff)) {
        const LambLiteralFrame* ff_ptr = nullptr;
        if (ExprSafeForFrameLiterals(node.predicate, schema)) {
          filter_frames[node_idx] = std::move(ff);
          ff_ptr = &*filter_frames[node_idx];
        }
        plan_stage(filter->stage_program, filter->predicate.get(), ff_ptr, {},
                   {}, schema, node.inputs.front().producer, node_idx, 1U);
        node.attrs = LambStage{node.inputs.front().Rows(), std::move(*filter)};
      }
    }
  }

  if (edit != nullptr && nodes_.size() >= 2) {
    std::vector<FusionNodeDesc> descs;
    descs.reserve(nodes_.size());
    for (size_t i = 0; i < nodes_.size(); ++i) {
      const auto& n = nodes_[i];
      DomainKind dk = DomainKind::kBase;
      bool eligible = false;
      bool terminal_reduce = false;
      if (n.op == HighOp::kScan || n.op == HighOp::kVectorScan ||
          n.op == HighOp::kIndexScan || n.op == HighOp::kIndexOnlyScan) {
        eligible = true;
      } else if (n.op == HighOp::kAlias && n.shared_cte != 0) {
        eligible = true;
      } else if (n.op == HighOp::kFilter && n.FilterStage()) {
        dk = DomainKind::kSubset;
        eligible = true;
      } else if (n.op == HighOp::kMap && n.ProjectionStage() &&
                 !n.ProjectionStage()->items.empty()) {
        dk = DomainKind::kBase;
        eligible = true;
      } else if (n.op == HighOp::kReduce) {
        // Bare Scan -> Reduce stays an unfused blocking boundary, while a
        // Filter/Map/SharedCTE -> Reduce chain closes a fused span / fanout.
        dk = DomainKind::kGroup;
        if (n.Reduction() && n.inputs.size() == 1 &&
            n.inputs.front().producer < i) {
          const auto& prod = nodes_[n.inputs.front().producer];
          terminal_reduce =
              (prod.op == HighOp::kFilter && prod.FilterStage()) ||
              (prod.op == HighOp::kMap && prod.ProjectionStage() &&
               !prod.ProjectionStage()->items.empty()) ||
              (prod.op == HighOp::kAlias && prod.shared_cte != 0) ||
              (edit->Users(n.inputs.front().producer).size() >= 2 &&
               (prod.op == HighOp::kScan || prod.op == HighOp::kIndexScan ||
                prod.op == HighOp::kIndexOnlyScan));
        }
      } else if (n.op == HighOp::kUnnest) {
        dk = DomainKind::kExpand;
      }
      const auto ucnt = static_cast<uint32_t>(edit->Users(i).size());
      descs.push_back(FusionNodeDesc{
          .domain_kind = dk,
          .producer = n.inputs.size() == 1
                          ? static_cast<uint32_t>(n.inputs.front().producer)
                          : FusionNodeDesc::kNoProducer,
          .user_count = ucnt,
          .scalar_eligible = eligible,
          .shared_cte = n.shared_cte != 0,
          .has_regions = !n.regions.empty(),
          .covers_input = true,
          .terminal_reduce_sink = terminal_reduce,
          .allow_multi_consumer = eligible && ucnt >= 2 && n.regions.empty(),
      });
    }
    passes_.stage_opt_fused_spans = PlanMaximalFusion(descs).size();
    for (const FanoutGroup& fg : PlanMultiConsumerFanout(descs)) {
      if (fg.producer < nodes_.size() && fg.consumers.size() >= 2) {
        ++passes_.stage_opt_fanout_groups;
        passes_.stage_opt_fanout_branches += fg.consumers.size();
      }
    }
  }
}

LambEvaluation HighProgram::Effects(size_t id) const {
  const auto& op = nodes_.at(id);
  // Lexical regions can be attached after the statement has been bound.
  if (!op.regions.empty() || op.shared_cte) return {.unknown = true};
  return op.bound_effects;
}

LambEvaluation HighProgram::Effects(size_t id, const LambOp& instance,
                                    const Schema& input) const {
  const auto& op = nodes_.at(id);
  // Lowering can substitute parameters or prune/reorder the input schema.
  // Such facts live only for this call, never in the reusable program.
  if (&op != &instance || op.inputs.size() != 1 ||
      !(input == nodes_[op.inputs.front().producer].schema))
    return instance.Evaluation(input);
  return Effects(id);
}

void HighProgram::BindInstructions() {
  size_t index = 0;
  for (auto& n : nodes_) {
    passes_.uses += n.inputs.size();
    auto fail = [&](const std::string& reason) {
      status_ = InvalidInstruction(index, n.op, reason);
    };
    n.projection.clear();
    n.live.assign(n.schema.ColumnCount(), 0);
    for (auto& edge : n.inputs) {
      edge.keys.clear();
      edge.required.assign(nodes_[edge.producer].schema.ColumnCount(), 0);
    }
    if (auto st = BindOperands(n); !st.ok()) {
      fail(st.GetMessage());
      return;
    }
    if (n.Stage() && n.op != HighOp::kReduce) n.attrs = std::monostate{};
    if (n.op == HighOp::kReduce) {
      const auto& rows = cardinality_[n.inputs.front().producer];
      auto bindings = std::make_shared<StateBindings>();
      const auto& input = nodes_[n.inputs.front().producer].schema;
      BindGroupKeys(*bindings, n, input);
      auto reduce = std::make_shared<LambReduction>();
      reduce->spec = n.ReduceSpec();
      // A refreshed group estimate is local to this binding. Other consumers
      // may share the imported spec and its pre-filter allocation hint.
      const auto& groups = cardinality_[index];
      if (groups.basis == LambCardinality::Basis::kDerived && groups.rows &&
          *groups.rows > reduce->spec->group_domain) {
        auto local = std::make_shared<LambReduceSpec>(*reduce->spec);
        local->group_domain = *groups.rows;
        reduce->spec = std::move(local);
      }
      reduce->input_rows = rows.rows.value_or(0);
      const auto& spec = *reduce->spec;
      const bool compound =
          std::ranges::any_of(spec.outputs, [](const auto& col) {
            return !col.expression ||
                   col.expression->Type() != TypeTag::kAggregateExp;
          });
      // Bind each aggregate occurrence once, before lowering. The final
      // expression reads its own result even when the transition is shared.
      auto bind = [&](auto&& self, const Expression& e) -> Expression {
        if (!e || e->Type() == TypeTag::kQueryExp) return e;
        if (e->Type() == TypeTag::kAggregateExp) {
          const auto& agg = e->AsAggregateExpression();
          BindAggregate(*bindings, agg, input);
          const auto result = reduce->transitions.size();
          if (auto item = MatchAggregateChild(result, agg, input))
            reduce->child_stages.push_back(std::move(*item));
          reduce->transitions.push_back(
              {LambValue::State(index, bindings->states.back()), e});
          if (!compound) return e;
          return ColumnValueExp(
              ColumnName("", "__agg_" + std::to_string(result)));
        }
        auto kids = ExpressionChildren(e);
        if (kids.empty()) return e;
        for (auto& child : kids) child = self(self, child);
        return WithExpressionChildren(e, std::move(kids));
      };
      for (const auto& col : spec.outputs) {
        if (!col.expression) {
          fail("missing aggregate expression");
          return;
        }
        auto result = bind(bind, col.expression);
        if (compound)
          reduce->finalizers.emplace_back(col.name, std::move(result));
      }
      if (compound) reduce->final_filter = bind(bind, spec.having);
      reduce->key_stages = MatchReductionKeys(*reduce, input);
      bindings->Seal();
      reduce->bindings = std::move(bindings);
      n.attrs = LambStage{n.inputs.front().Rows(), std::move(reduce)};
    }
    // The reducer's transitions and finalizers are known only after binding.
    const auto& input_schema = n.inputs.size() == 1
                                   ? nodes_[n.inputs.front().producer].schema
                                   : n.schema;
    n.bound_effects = n.Evaluation(input_schema);
    ++index;
  }
  output_.producer = nodes_.size() - 1;
}

namespace {

Expression CanonicalizeSlotExpr(  // NOLINT(misc-no-recursion)
    const Expression& expr, const Schema& schema) {
  if (!expr) {
    return nullptr;
  }
  switch (expr->Type()) {
    case TypeTag::kQueryExp:
    case TypeTag::kAggregateExp:
    case TypeTag::kWindowFunctionExp:
      return nullptr;
    case TypeTag::kColumnValue: {
      if (expr->AsColumnValue().GetColumnName().schema == "__tinylamb_param") {
        return nullptr;
      }
      const auto slot = high_detail::ResolveColumnExprOffset(schema, expr);
      if (!slot || *slot >= schema.ColumnCount()) {
        return nullptr;
      }
      return ColumnValueExp(ColumnName("", "#" + std::to_string(*slot)));
    }
    default:
      break;
  }
  auto kids = ExpressionChildren(expr);
  if (kids.empty()) {
    return expr;
  }
  for (Expression& kid : kids) {
    kid = CanonicalizeSlotExpr(kid, schema);
    if (!kid) {
      return nullptr;
    }
  }
  return WithExpressionChildren(expr, std::move(kids));
}

// Check effects in the original schema before canonicalization. The stable
// ordinal form also proves that all column references bind to this input.
// A parameter's current value is not a proof across executions.
Expression ReusableSlotExpr(const Expression& expr, const Schema& schema) {
  if (!expr || ContainsParameterSlot(expr) ||
      !LambEvaluation::Scalar(expr, schema)
           .CanDiscard(LambEvaluation::Scope::kRow))
    return nullptr;
  return CanonicalizeSlotExpr(expr, schema);
}

Expression ShiftSlotExpr(  // NOLINT(misc-no-recursion)
    const Expression& expr, size_t offset) {
  if (!expr || offset == 0) {
    return expr;
  }
  if (expr->Type() == TypeTag::kColumnValue) {
    const auto& col = expr->AsColumnValue().GetColumnName();
    if (!col.name.empty() && col.name[0] == '#') {
      const size_t slot = std::stoull(col.name.substr(1));
      return ColumnValueExp(
          ColumnName("", "#" + std::to_string(slot + offset)));
    }
    return expr;
  }
  auto kids = ExpressionChildren(expr);
  if (kids.empty()) {
    return expr;
  }
  for (Expression& kid : kids) {
    kid = ShiftSlotExpr(kid, offset);
  }
  return WithExpressionChildren(expr, std::move(kids));
}

}  // namespace

void LambEditor::AnalyzeFilters(ShrinkPlan& plan) {
  using Op = BinaryOperation;
  enum class Rel { kUnknown, kImplied, kDisjoint };

  struct Interval {
    ValueType type{ValueType::kInt64};
    int64_t lo = INT64_MIN, hi = INT64_MAX;
    static bool Accepts(const Column& col) {
      const ValueType t = col.Type();
      return (t == ValueType::kInt64 && !col.IsUnsigned() && !col.IsBool()) ||
             t == ValueType::kDate || t == ValueType::kTime;
    }
    void Intersect(int64_t v, bool lower) {
      if (lower)
        lo = std::max(lo, v);
      else
        hi = std::min(hi, v);
    }
    Rel Check(int64_t v, bool lower) const {
      if (lower ? lo >= v : hi <= v) return Rel::kImplied;
      if (lower ? hi < v : lo > v) return Rel::kDisjoint;
      return Rel::kUnknown;
    }
  };

  struct ValueInterval {
    ValueType type{ValueType::kDouble};
    bool has_lo{false}, lo_inc{false};
    bool has_hi{false}, hi_inc{false};
    Value lo{}, hi{};
    static bool Accepts(const Column& col) {
      const ValueType t = col.Type();
      return t == ValueType::kDouble || t == ValueType::kTimestamp ||
             t == ValueType::kDatetime || t == ValueType::kNumeric;
    }
    static int Compare(const Value& a, const Value& b) {
      if (a.type == ValueType::kNumeric) {
        return Numeric128::Compare(a.value.numeric_value,
                                   b.value.numeric_value);
      }
      if (a.type == ValueType::kDouble) {
        if (a.value.double_value < b.value.double_value) return -1;
        if (a.value.double_value > b.value.double_value) return 1;
        return 0;
      }
      if (a.value.timestamp_value < b.value.timestamp_value) return -1;
      if (b.value.timestamp_value < a.value.timestamp_value) return 1;
      return 0;
    }
    void IntersectBound(const Value& v, bool lower, bool inc) {
      if (lower) {
        if (!has_lo || Compare(v, lo) > 0 ||
            (Compare(v, lo) == 0 && !inc && lo_inc)) {
          has_lo = true;
          lo = v;
          lo_inc = inc;
        }
      } else {
        if (!has_hi || Compare(v, hi) < 0 ||
            (Compare(v, hi) == 0 && !inc && hi_inc)) {
          has_hi = true;
          hi = v;
          hi_inc = inc;
        }
      }
    }
    Rel CheckBound(const Value& v, bool lower, bool inc) const {
      if (lower) {
        if (has_lo) {
          const int cmp = Compare(lo, v);
          if (cmp > 0 || (cmp == 0 && (!lo_inc || inc))) return Rel::kImplied;
        }
        if (has_hi) {
          const int cmp = Compare(hi, v);
          if (cmp < 0 || (cmp == 0 && (!hi_inc || !inc))) return Rel::kDisjoint;
        }
      } else {
        if (has_hi) {
          const int cmp = Compare(hi, v);
          if (cmp < 0 || (cmp == 0 && (!hi_inc || inc))) return Rel::kImplied;
        }
        if (has_lo) {
          const int cmp = Compare(lo, v);
          if (cmp > 0 || (cmp == 0 && (!lo_inc || !inc))) return Rel::kDisjoint;
        }
      }
      return Rel::kUnknown;
    }
  };

  struct LenKey {
    size_t slot{};
    uint8_t kind{};  // 0 = byte_length, 1 = char_length
    bool operator==(const LenKey&) const = default;
  };
  struct LenKeyHash {
    size_t operator()(const LenKey& k) const noexcept {
      return (k.slot << 1) | k.kind;
    }
  };

  auto extract_col_lit_cmp = [](const Expression& expr, ColumnName* col_out,
                                Op* op_out, Value* val_out) -> bool {
    if (!expr || expr->Type() != TypeTag::kBinaryExp ||
        ContainsParameterSlot(expr))
      return false;
    const auto& bin = expr->AsBinaryExpression();
    const bool reversed =
        bin.Left() && bin.Left()->Type() == TypeTag::kConstantValue;
    const auto& col = reversed ? bin.Right() : bin.Left();
    const auto& lit = reversed ? bin.Left() : bin.Right();
    if (!col || col->Type() != TypeTag::kColumnValue || !lit ||
        lit->Type() != TypeTag::kConstantValue)
      return false;
    Op op = bin.Op();
    if (op != Op::kGreaterThan && op != Op::kGreaterThanEquals &&
        op != Op::kLessThan && op != Op::kLessThanEquals && op != Op::kEquals &&
        op != Op::kNotEquals)
      return false;
    if (reversed) {
      if (op == Op::kGreaterThan)
        op = Op::kLessThan;
      else if (op == Op::kGreaterThanEquals)
        op = Op::kLessThanEquals;
      else if (op == Op::kLessThan)
        op = Op::kGreaterThan;
      else if (op == Op::kLessThanEquals)
        op = Op::kGreaterThanEquals;
    }
    Value v = lit->AsConstantValue().GetValue();
    if (v.IsNull()) return false;
    if (v.type == ValueType::kDouble) {
      if (!std::isfinite(v.value.double_value)) return false;
      // SQL treats -0.0 == +0.0.
      if (v.value.double_value == 0.0) v = Value(0.0);
    }
    *col_out = col->AsColumnValue().GetColumnName();
    *op_out = op;
    *val_out = std::move(v);
    return true;
  };

  auto extract_len_cmp = [](const Expression& expr, const Schema& schema,
                            size_t* slot_out, uint8_t* kind_out, Op* op_out,
                            int64_t* val_out) -> bool {
    if (!expr || expr->Type() != TypeTag::kBinaryExp ||
        ContainsParameterSlot(expr))
      return false;
    const auto& bin = expr->AsBinaryExpression();
    const bool reversed =
        bin.Left() && bin.Left()->Type() == TypeTag::kConstantValue;
    const auto& fn_expr = reversed ? bin.Right() : bin.Left();
    const auto& lit = reversed ? bin.Left() : bin.Right();
    if (!fn_expr || fn_expr->Type() != TypeTag::kFunctionCallExp || !lit ||
        lit->Type() != TypeTag::kConstantValue)
      return false;
    const auto& v = lit->AsConstantValue().GetValue();
    if (v.IsNull() || v.IsUnsigned() || v.type != ValueType::kInt64)
      return false;
    const auto& call = fn_expr->AsFunctionCallExpression();
    if (call.Args().size() != 1 || !call.Args()[0] ||
        call.Args()[0]->Type() != TypeTag::kColumnValue)
      return false;
    const auto slot =
        high_detail::ResolveColumnExprOffset(schema, call.Args()[0]);
    if (!slot || *slot >= schema.ColumnCount()) return false;
    const ValueType col_t = schema.GetColumn(*slot).Type();
    if (col_t != ValueType::kVarChar && col_t != ValueType::kBytes)
      return false;
    const ScalarFunctionId fid = LookupScalarFunctionId(call.FuncName());
    uint8_t kind = 0;
    if (fid == ScalarFunctionId::kByteLength ||
        fid == ScalarFunctionId::kOctetLength) {
      kind = 0;
    } else if (fid == ScalarFunctionId::kCharLength ||
               fid == ScalarFunctionId::kCharacterLength) {
      if (col_t != ValueType::kVarChar) return false;
      kind = 1;
    } else if (fid == ScalarFunctionId::kLength) {
      kind = (col_t == ValueType::kBytes) ? 0 : 1;
    } else {
      return false;
    }
    Op op = bin.Op();
    if (op != Op::kGreaterThan && op != Op::kGreaterThanEquals &&
        op != Op::kLessThan && op != Op::kLessThanEquals && op != Op::kEquals &&
        op != Op::kNotEquals)
      return false;
    if (reversed) {
      if (op == Op::kGreaterThan)
        op = Op::kLessThan;
      else if (op == Op::kGreaterThanEquals)
        op = Op::kLessThanEquals;
      else if (op == Op::kLessThan)
        op = Op::kGreaterThan;
      else if (op == Op::kLessThanEquals)
        op = Op::kGreaterThanEquals;
    }
    *slot_out = *slot;
    *kind_out = kind;
    *op_out = op;
    *val_out = v.value.int_value;
    return true;
  };

  struct PredMap {
    static Rel CombineRel(Rel a, Rel b) {
      if (a == Rel::kDisjoint || b == Rel::kDisjoint) return Rel::kDisjoint;
      if (a == Rel::kImplied && b == Rel::kImplied) return Rel::kImplied;
      return Rel::kUnknown;
    }
    std::unordered_map<std::string, Expression> predicates;
    std::unordered_map<size_t, Interval> ranges;
    std::unordered_map<size_t, ValueInterval> value_ranges;
    // true = guaranteed NULL, false = guaranteed NOT NULL.
    std::unordered_map<size_t, bool> nullness;
    std::unordered_map<LenKey, Interval, LenKeyHash> len_ranges;

    Rel ConstrainNullness(size_t slot, bool is_null, const PredMap* prior) {
      Rel rel = Rel::kUnknown;
      if (prior) {
        if (auto it = prior->nullness.find(slot); it != prior->nullness.end())
          rel = (it->second == is_null) ? Rel::kImplied : Rel::kDisjoint;
      }
      nullness.try_emplace(slot, is_null);
      return rel;
    }

    Rel ConstrainIntOp(std::unordered_map<size_t, Interval>& map, size_t slot,
                       ValueType type, Op op, int64_t val,
                       const std::unordered_map<size_t, Interval>* prior_map,
                       int64_t default_lo) {
      auto check_one = [&](int64_t bound, bool lower) {
        if (!prior_map) return Rel::kUnknown;
        auto it = prior_map->find(slot);
        if (it == prior_map->end() || it->second.type != type)
          return Rel::kUnknown;
        return it->second.Check(bound, lower);
      };
      auto& iv = map.try_emplace(slot, Interval{type, default_lo, INT64_MAX})
                     .first->second;
      if (iv.type != type) return Rel::kUnknown;
      if (op == Op::kEquals) {
        const Rel r = CombineRel(check_one(val, true), check_one(val, false));
        iv.Intersect(val, true);
        iv.Intersect(val, false);
        return r;
      }
      if (op == Op::kNotEquals) {
        if (!prior_map) return Rel::kUnknown;
        auto it = prior_map->find(slot);
        if (it == prior_map->end() || it->second.type != type)
          return Rel::kUnknown;
        if (it->second.lo == val && it->second.hi == val) return Rel::kDisjoint;
        if (it->second.hi < val || it->second.lo > val) return Rel::kImplied;
        return Rel::kUnknown;
      }
      const bool lower =
          (op == Op::kGreaterThan || op == Op::kGreaterThanEquals);
      int64_t closed = val;
      if (op == Op::kGreaterThan || op == Op::kLessThan) {
        if (closed == (lower ? INT64_MAX : INT64_MIN)) return Rel::kUnknown;
        closed += lower ? 1 : -1;
      }
      const Rel r = check_one(closed, lower);
      iv.Intersect(closed, lower);
      return r;
    }

    Rel Constrain(const Schema& schema, const Expression& c,
                  const PredMap* prior,
                  const decltype(extract_col_lit_cmp)& col_cmp,
                  const decltype(extract_len_cmp)& len_cmp) {
      if (c && c->Type() == TypeTag::kUnaryExp) {
        const auto& un = c->AsUnaryExpression();
        if ((un.Op() == UnaryOperation::kIsNull ||
             un.Op() == UnaryOperation::kIsNotNull) &&
            un.Child() && un.Child()->Type() == TypeTag::kColumnValue) {
          const auto slot =
              high_detail::ResolveColumnExprOffset(schema, un.Child());
          if (!slot || *slot >= schema.ColumnCount()) return Rel::kUnknown;
          return ConstrainNullness(*slot, un.Op() == UnaryOperation::kIsNull,
                                   prior);
        }
      }

      size_t len_slot = 0;
      uint8_t len_kind = 0;
      Op len_op = Op::kEquals;
      int64_t len_val = 0;
      if (len_cmp(c, schema, &len_slot, &len_kind, &len_op, &len_val)) {
        const Rel null_rel = ConstrainNullness(len_slot, false, prior);
        if (null_rel == Rel::kDisjoint) return Rel::kDisjoint;
        const LenKey key{len_slot, len_kind};
        auto& iv =
            len_ranges
                .try_emplace(key, Interval{ValueType::kInt64, 0, INT64_MAX})
                .first->second;
        auto check_one = [&](int64_t bound, bool lower) {
          if (!prior) return Rel::kUnknown;
          auto it = prior->len_ranges.find(key);
          if (it == prior->len_ranges.end()) return Rel::kUnknown;
          return it->second.Check(bound, lower);
        };
        if (len_op == Op::kEquals) {
          if (len_val < 0) return Rel::kDisjoint;
          const Rel r =
              CombineRel(check_one(len_val, true), check_one(len_val, false));
          iv.Intersect(len_val, true);
          iv.Intersect(len_val, false);
          return r;
        }
        if (len_op == Op::kNotEquals) {
          if (len_val < 0)
            return null_rel == Rel::kImplied ? Rel::kImplied : Rel::kUnknown;
          if (!prior) return Rel::kUnknown;
          auto it = prior->len_ranges.find(key);
          if (it == prior->len_ranges.end()) return Rel::kUnknown;
          if (it->second.lo == len_val && it->second.hi == len_val)
            return Rel::kDisjoint;
          if (it->second.hi < len_val || it->second.lo > len_val)
            return Rel::kImplied;
          return Rel::kUnknown;
        }
        const bool lower =
            (len_op == Op::kGreaterThan || len_op == Op::kGreaterThanEquals);
        int64_t closed = len_val;
        if (len_op == Op::kGreaterThan || len_op == Op::kLessThan) {
          if (closed == (lower ? INT64_MAX : INT64_MIN)) return Rel::kUnknown;
          closed += lower ? 1 : -1;
        }
        if (!lower && closed < 0) return Rel::kDisjoint;
        const Rel r = check_one(closed, lower);
        iv.Intersect(closed, lower);
        return r;
      }

      ColumnName col_name;
      Op op = Op::kEquals;
      Value val;
      if (!col_cmp(c, &col_name, &op, &val)) return Rel::kUnknown;
      const auto slot = high_detail::ResolveColumnOffset(schema, col_name);
      if (!slot || *slot >= schema.ColumnCount()) return Rel::kUnknown;
      const Column& col = schema.GetColumn(*slot);
      if (col.Type() != val.type || col.IsUnsigned() != val.IsUnsigned())
        return Rel::kUnknown;

      const Rel null_rel = ConstrainNullness(*slot, false, prior);
      if (null_rel == Rel::kDisjoint) return Rel::kDisjoint;

      if (Interval::Accepts(col)) {
        return ConstrainIntOp(ranges, *slot, col.Type(), op,
                              val.value.int_value,
                              prior ? &prior->ranges : nullptr, INT64_MIN);
      }
      if (!ValueInterval::Accepts(col)) return Rel::kUnknown;
      auto& iv = value_ranges.try_emplace(*slot, ValueInterval{col.Type()})
                     .first->second;
      if (iv.type != col.Type()) return Rel::kUnknown;
      auto check_val = [&](bool lower, bool inc) {
        if (!prior) return Rel::kUnknown;
        auto it = prior->value_ranges.find(*slot);
        if (it == prior->value_ranges.end() || it->second.type != col.Type())
          return Rel::kUnknown;
        return it->second.CheckBound(val, lower, inc);
      };
      if (op == Op::kEquals) {
        const Rel r = CombineRel(check_val(true, true), check_val(false, true));
        iv.IntersectBound(val, true, true);
        iv.IntersectBound(val, false, true);
        return r;
      }
      if (op == Op::kNotEquals) {
        if (!prior) return Rel::kUnknown;
        auto it = prior->value_ranges.find(*slot);
        if (it == prior->value_ranges.end() || it->second.type != col.Type())
          return Rel::kUnknown;
        const auto& p = it->second;
        if (p.has_lo && p.has_hi && p.lo_inc && p.hi_inc &&
            ValueInterval::Compare(p.lo, val) == 0 &&
            ValueInterval::Compare(p.hi, val) == 0)
          return Rel::kDisjoint;
        if ((p.has_hi &&
             (ValueInterval::Compare(p.hi, val) < 0 ||
              (ValueInterval::Compare(p.hi, val) == 0 && !p.hi_inc))) ||
            (p.has_lo &&
             (ValueInterval::Compare(p.lo, val) > 0 ||
              (ValueInterval::Compare(p.lo, val) == 0 && !p.lo_inc))))
          return Rel::kImplied;
        return Rel::kUnknown;
      }
      const bool lower =
          (op == Op::kGreaterThan || op == Op::kGreaterThanEquals);
      const bool inc =
          (op == Op::kGreaterThanEquals || op == Op::kLessThanEquals);
      const Rel r = check_val(lower, inc);
      iv.IntersectBound(val, lower, inc);
      return r;
    }
  };
  std::vector<PredMap> guaranteed(nodes_.size());

  enum class Fact { kUnproven, kNew, kDuplicate };
  auto add_pred = [](PredMap& dst, const Expression& slot_expr) {
    if (!slot_expr) return Fact::kUnproven;
    auto key = ScalarExpressionCacheKey({slot_expr}, Schema{});
    if (!key) return Fact::kUnproven;
    return dst.predicates.try_emplace(std::move(*key), slot_expr).second
               ? Fact::kNew
               : Fact::kDuplicate;
  };

  const auto topo = TopoOrder();
  std::vector<size_t> remaining_uses(nodes_.size(), 0);
  for (NodeId id : topo) remaining_uses[id] = users_[id].size();
  for (const NodeId i : topo) {
    const auto& n = nodes_[i];
    nodes_[i].unproven_conjunct = false;
    PredMap& cur = guaranteed[i];
    switch (n.op) {
      case HighOp::kIndexScan:
      case HighOp::kIndexOnlyScan: {
        // Both the index cursor and the stale-index fallback apply WHERE.
        // Endpoints and estimates alone say nothing about emitted rows.
        const auto& scan = n.Scan();
        if (!scan || !scan->where || scan->lock_rows || scan->projection ||
            !scan->select.empty() || scan->schema != n.schema)
          break;
        for (const auto& c : SplitConjuncts(scan->where)) {
          if (ReusableSlotExpr(c, n.schema))
            cur.Constrain(n.schema, c, nullptr, extract_col_lit_cmp,
                          extract_len_cmp);
        }
        break;
      }
      case HighOp::kFilter: {
        if (n.inputs.empty()) {
          break;
        }
        const size_t src = n.inputs[0].producer;
        if (nodes_[src].schema.ColumnCount() != n.schema.ColumnCount()) {
          break;
        }
        cur = guaranteed[src];
        if (!n.predicate) {
          break;
        }
        // Strictly left-to-right within AND: only proven total/non-volatile
        // conjuncts populate `prior` for subsequent `kImplied` drops and
        // `kDisjoint` contradictions (including same-AND sibling
        // contradictions, folded to FALSE only when `whole_safe` holds).
        auto safe_filter_conjunct = [&](const Expression& c) -> Expression {
          if (auto e = ReusableSlotExpr(c, n.schema)) return e;
          if (!c || ContainsParameterSlot(c)) return nullptr;
          ColumnName col_name;
          Op op = Op::kEquals;
          Value val;
          if (!extract_col_lit_cmp(c, &col_name, &op, &val)) return nullptr;
          const auto slot =
              high_detail::ResolveColumnOffset(n.schema, col_name);
          if (!slot || *slot >= n.schema.ColumnCount()) return nullptr;
          const Column& col = n.schema.GetColumn(*slot);
          if (col.Type() != val.type || col.IsUnsigned() != val.IsUnsigned() ||
              !ValueInterval::Accepts(col))
            return nullptr;
          return CanonicalizeSlotExpr(c, n.schema);
        };
        PredMap prior = guaranteed[src];
        std::vector<Expression> conjuncts = SplitConjuncts(n.predicate);
        std::vector<Expression> kept;
        kept.reserve(conjuncts.size());
        // Only rows that passed an earlier WHERE prove non-NULL. Never
        // assume that a sibling conjunct was TRUE (NULL AND error).
        bool dropped_any = false, contradiction = false;
        for (const Expression& c : conjuncts) {
          if (!c) {
            continue;
          }
          const auto canonical = safe_filter_conjunct(c);
          const auto fact = add_pred(cur, canonical);
          if (fact == Fact::kUnproven) nodes_[i].unproven_conjunct = true;
          if (fact == Fact::kDuplicate && !n.predicate_enforced) {
            dropped_any = true;
            continue;
          }
          if (fact == Fact::kNew && !n.predicate_enforced) {
            const auto rel_prior = cur.Constrain(
                n.schema, c, &prior, extract_col_lit_cmp, extract_len_cmp);
            prior.Constrain(n.schema, c, nullptr, extract_col_lit_cmp,
                            extract_len_cmp);
            if (rel_prior == Rel::kImplied) {
              dropped_any = true;
              continue;
            }
            // whole_safe below guarantees no throwing or volatile sibling
            // conjunct can be suppressed when folding a same-AND contradiction
            // to FALSE.
            contradiction |= rel_prior == Rel::kDisjoint;
          }
          kept.push_back(c);
        }
        bool whole_safe = ReusableSlotExpr(n.predicate, n.schema) != nullptr;
        if (!whole_safe && contradiction) {
          whole_safe = std::ranges::all_of(conjuncts, [&](const Expression& c) {
            return !c || safe_filter_conjunct(c) != nullptr;
          });
        }
        if (contradiction && whole_safe) {
          plan.redundant.push_back({i, ConstantValueExp(Value(false)), true});
        } else if (dropped_any && !n.predicate_enforced) {
          plan.redundant.push_back(
              {i, kept.empty() ? nullptr : CombineConjuncts(std::move(kept))});
        }
        break;
      }
      case HighOp::kMap:
      case HighOp::kReduce: {
        if (n.inputs.size() != 1) break;
        const auto src = n.inputs.front().producer;
        const auto& src_map = guaranteed[src];
        if (src_map.ranges.empty() && src_map.value_ranges.empty() &&
            src_map.nullness.empty() && src_map.len_ranges.empty())
          break;
        const auto& input = nodes_[src].schema;
        // Use logical expressions: projection still belongs to the
        // previous binding here. A global aggregate has no direct keys.
        const auto reduce = n.op == HighOp::kReduce ? n.ReduceSpec() : nullptr;
        if (n.op == HighOp::kReduce &&
            (!reduce || reduce->case_insensitive ||
             reduce->groups.size() + reduce->outputs.size() !=
                 n.schema.ColumnCount()))
          break;
        const auto& keys = reduce ? reduce->groups : n.columns;
        for (size_t output = 0; output < keys.size(); ++output) {
          auto slot = high_detail::ResolveColumnExprOffset(
              input, keys[output].expression);
          if (!slot || output >= n.schema.ColumnCount()) continue;
          const auto& col = n.schema.GetColumn(output);
          if (Interval::Accepts(col)) {
            if (auto prior = src_map.ranges.find(*slot);
                prior != src_map.ranges.end() &&
                prior->second.type == col.Type())
              cur.ranges.emplace(output, prior->second);
          }
          if (ValueInterval::Accepts(col)) {
            if (auto prior = src_map.value_ranges.find(*slot);
                prior != src_map.value_ranges.end() &&
                prior->second.type == col.Type())
              cur.value_ranges.emplace(output, prior->second);
          }
          if (auto prior = src_map.nullness.find(*slot);
              prior != src_map.nullness.end())
            cur.nullness.emplace(output, prior->second);
          if (col.Type() == input.GetColumn(*slot).Type() &&
              (col.Type() == ValueType::kVarChar ||
               col.Type() == ValueType::kBytes)) {
            for (uint8_t k : {uint8_t{0}, uint8_t{1}}) {
              if (auto prior = src_map.len_ranges.find({*slot, k});
                  prior != src_map.len_ranges.end())
                cur.len_ranges.emplace(LenKey{output, k}, prior->second);
            }
          }
        }
        break;
      }
      case HighOp::kSet: {
        if (n.inputs.empty()) break;
        // Only a non-NULL value kept in the same domain supports a
        // downstream comparison. Multiplicity changes neither bound.
        using enum SetOperationKind;
        const auto kind = n.Set()->operation;
        auto merge_int = [&](std::optional<Interval>& merged,
                             const Interval& r) {
          if (!merged) {
            merged = r;
          } else if (kind == kUnion || kind == kUnionAll) {
            merged->lo = std::min(merged->lo, r.lo);
            merged->hi = std::max(merged->hi, r.hi);
          } else {
            merged->lo = std::max(merged->lo, r.lo);
            merged->hi = std::min(merged->hi, r.hi);
          }
        };
        for (size_t slot = 0; slot < n.schema.ColumnCount(); ++slot) {
          const Column& out_col = n.schema.GetColumn(slot);
          if (Interval::Accepts(out_col)) {
            std::optional<Interval> merged;
            for (const auto& edge : n.inputs) {
              const auto& input = nodes_[edge.producer].schema;
              if (slot >= input.ColumnCount() ||
                  !high_detail::SameSetDomain(input.GetColumn(slot), out_col)) {
                merged.reset();
                break;
              }
              if (merged && (kind == kExcept || kind == kExceptAll)) continue;
              const auto& ranges = guaranteed[edge.producer].ranges;
              const auto fact = ranges.find(slot);
              if (fact == ranges.end() || fact->second.type != out_col.Type()) {
                if (kind == kIntersect || kind == kIntersectAll) continue;
                merged.reset();
                break;
              }
              merge_int(merged, fact->second);
            }
            if (merged) cur.ranges.emplace(slot, *merged);
          }
          if (ValueInterval::Accepts(out_col)) {
            std::optional<ValueInterval> merged;
            for (const auto& edge : n.inputs) {
              const auto& input = nodes_[edge.producer].schema;
              if (slot >= input.ColumnCount() ||
                  !high_detail::SameSetDomain(input.GetColumn(slot), out_col)) {
                merged.reset();
                break;
              }
              if (merged && (kind == kExcept || kind == kExceptAll)) continue;
              const auto& vranges = guaranteed[edge.producer].value_ranges;
              const auto fact = vranges.find(slot);
              if (fact == vranges.end() ||
                  fact->second.type != out_col.Type()) {
                if (kind == kIntersect || kind == kIntersectAll) continue;
                merged.reset();
                break;
              }
              const auto& r = fact->second;
              if (!merged) {
                merged = r;
              } else if (kind == kUnion || kind == kUnionAll) {
                if (!r.has_lo) {
                  merged->has_lo = false;
                } else if (merged->has_lo) {
                  const int cmp = ValueInterval::Compare(r.lo, merged->lo);
                  if (cmp < 0 || (cmp == 0 && r.lo_inc && !merged->lo_inc)) {
                    merged->lo = r.lo;
                    merged->lo_inc = r.lo_inc;
                  }
                }
                if (!r.has_hi) {
                  merged->has_hi = false;
                } else if (merged->has_hi) {
                  const int cmp = ValueInterval::Compare(r.hi, merged->hi);
                  if (cmp > 0 || (cmp == 0 && r.hi_inc && !merged->hi_inc)) {
                    merged->hi = r.hi;
                    merged->hi_inc = r.hi_inc;
                  }
                }
              } else {
                if (r.has_lo) merged->IntersectBound(r.lo, true, r.lo_inc);
                if (r.has_hi) merged->IntersectBound(r.hi, false, r.hi_inc);
              }
            }
            if (merged && (merged->has_lo || merged->has_hi))
              cur.value_ranges.emplace(slot, *merged);
          }
          {
            std::optional<bool> merged_null;
            bool ok = true;
            for (const auto& edge : n.inputs) {
              const auto& input = nodes_[edge.producer].schema;
              if (slot >= input.ColumnCount() ||
                  !high_detail::SameSetDomain(input.GetColumn(slot), out_col)) {
                ok = false;
                break;
              }
              if (merged_null && (kind == kExcept || kind == kExceptAll))
                continue;
              const auto& nm = guaranteed[edge.producer].nullness;
              const auto fact = nm.find(slot);
              if (fact == nm.end()) {
                if (kind == kIntersect || kind == kIntersectAll) continue;
                ok = false;
                break;
              }
              if (!merged_null) {
                merged_null = fact->second;
              } else if (*merged_null != fact->second) {
                ok = false;
                break;
              }
            }
            if (ok && merged_null) cur.nullness.emplace(slot, *merged_null);
          }
          if (out_col.Type() == ValueType::kVarChar ||
              out_col.Type() == ValueType::kBytes) {
            for (uint8_t lk : {uint8_t{0}, uint8_t{1}}) {
              std::optional<Interval> merged;
              for (const auto& edge : n.inputs) {
                const auto& input = nodes_[edge.producer].schema;
                if (slot >= input.ColumnCount() ||
                    !high_detail::SameSetDomain(input.GetColumn(slot),
                                                out_col)) {
                  merged.reset();
                  break;
                }
                if (merged && (kind == kExcept || kind == kExceptAll)) continue;
                const auto& lr = guaranteed[edge.producer].len_ranges;
                const auto fact = lr.find({slot, lk});
                if (fact == lr.end()) {
                  if (kind == kIntersect || kind == kIntersectAll) continue;
                  merged.reset();
                  break;
                }
                merge_int(merged, fact->second);
              }
              if (merged) cur.len_ranges.emplace(LenKey{slot, lk}, *merged);
            }
          }
        }
        break;
      }
      case HighOp::kJoin:
      case HighOp::kMergeJoin:
      case HighOp::kBandJoin:
      case HighOp::kLateMaterializationJoin: {
        if (n.inputs.size() != 2) {
          break;
        }
        const size_t lsrc = n.inputs[0].producer;
        const size_t rsrc = n.inputs[1].producer;
        const size_t lwidth = nodes_[lsrc].schema.ColumnCount();
        const size_t rwidth = nodes_[rsrc].schema.ColumnCount();
        if (n.Join()->OutputsLeftOnly()) {
          if (n.schema.ColumnCount() == lwidth) {
            cur = guaranteed[lsrc];
          }
          break;
        }
        if (n.Join()->kind == JoinKind::kMark) {
          if (n.schema.ColumnCount() == lwidth + 1) {
            cur = guaranteed[lsrc];
          }
          break;
        }
        if (n.schema.ColumnCount() != lwidth + rwidth) {
          break;
        }
        if (n.Join()->kind == JoinKind::kInner ||
            n.Join()->kind == JoinKind::kLeftOuter ||
            n.Join()->kind == JoinKind::kSingle) {
          cur = guaranteed[lsrc];
        }
        if (n.Join()->kind == JoinKind::kInner ||
            n.Join()->kind == JoinKind::kRightOuter) {
          for (const auto& [slot, interval] : guaranteed[rsrc].ranges)
            cur.ranges.emplace(slot + lwidth, interval);
          for (const auto& [slot, interval] : guaranteed[rsrc].value_ranges)
            cur.value_ranges.emplace(slot + lwidth, interval);
          for (const auto& [slot, is_null] : guaranteed[rsrc].nullness)
            cur.nullness.emplace(slot + lwidth, is_null);
          for (const auto& [key, interval] : guaranteed[rsrc].len_ranges)
            cur.len_ranges.emplace(LenKey{key.slot + lwidth, key.kind},
                                   interval);
          for (const auto& [k, e] : guaranteed[rsrc].predicates) {
            add_pred(cur, ShiftSlotExpr(e, lwidth));
          }
        }
        if (n.predicate && n.Join()->kind == JoinKind::kInner) {
          for (const Expression& c : SplitConjuncts(n.predicate)) {
            if (ReusableSlotExpr(c, n.schema)) {
              add_pred(cur, ReusableSlotExpr(c, n.schema));
              cur.Constrain(n.schema, c, nullptr, extract_col_lit_cmp,
                            extract_len_cmp);
            }
          }
        }
        break;
      }
      case HighOp::kAlias:
      case HighOp::kSlice:
      case HighOp::kOrder:
      case HighOp::kIncrementalSort:
      case HighOp::kTopN:
      case HighOp::kDistinct:
      case HighOp::kUniqueAdjacent: {
        if (!n.inputs.empty() &&
            nodes_[n.inputs[0].producer].schema.ColumnCount() ==
                n.schema.ColumnCount()) {
          cur = guaranteed[n.inputs[0].producer];
        }
        break;
      }
      default:
        break;
    }
    // Release facts only after the last consumer in topological order,
    // including both sides of a self join. Each consumer has already copied
    // the guarantees it retains.
    for (size_t j = 0; j < n.inputs.size(); ++j) {
      const size_t source = n.inputs[j].producer;
      if (remaining_uses[source] > 0 && --remaining_uses[source] == 0)
        guaranteed[source] = PredMap{};
    }
  }
  std::ranges::sort(plan.redundant, {}, &FilterEdit::id);
}

namespace {
bool IsElidableConstType(const Column& col, const Value& v) {
  if (v.IsNull()) return false;
  const ValueType t = col.Type();
  if (t != v.type || col.IsUnsigned() != v.IsUnsigned()) return false;
  return (t == ValueType::kInt64 && !col.IsBool()) || t == ValueType::kDate ||
         t == ValueType::kTime;
}

Expression ReplaceConstCols(  // NOLINT(misc-no-recursion)
    const Expression& expr, const Schema& schema,
    const std::unordered_map<size_t, Value>& consts, bool* changed) {
  if (!expr) return expr;
  if (expr->Type() == TypeTag::kQueryExp ||
      expr->Type() == TypeTag::kAggregateExp ||
      expr->Type() == TypeTag::kWindowFunctionExp ||
      expr->Type() == TypeTag::kLambdaExp) {
    return expr;
  }
  if (expr->Type() == TypeTag::kColumnValue) {
    const auto slot = high_detail::ResolveColumnExprOffset(schema, expr);
    if (!slot || *slot >= schema.ColumnCount()) return expr;
    auto it = consts.find(*slot);
    if (it == consts.end() ||
        !IsElidableConstType(schema.GetColumn(*slot), it->second))
      return expr;
    *changed = true;
    return ConstantValueExp(it->second);
  }
  auto kids = ExpressionChildren(expr);
  if (kids.empty()) return expr;
  bool any = false;
  for (Expression& kid : kids) {
    bool child_changed = false;
    kid = ReplaceConstCols(kid, schema, consts, &child_changed);
    any |= child_changed;
  }
  if (!any) return expr;
  *changed = true;
  return WithExpressionChildren(expr, std::move(kids));
}

void RecordExactColConsts(const Expression& pred, const Schema& schema,
                          std::unordered_map<size_t, Value>& out) {
  if (!pred) return;
  for (const Expression& c : SplitConjuncts(pred)) {
    if (!c || ContainsParameterSlot(c) || !ReusableSlotExpr(c, schema))
      continue;
    if (c->Type() != TypeTag::kBinaryExp) continue;
    const auto& bin = c->AsBinaryExpression();
    if (bin.Op() != BinaryOperation::kEquals) continue;
    const bool reversed =
        bin.Left() && bin.Left()->Type() == TypeTag::kConstantValue;
    const auto& col_e = reversed ? bin.Right() : bin.Left();
    const auto& lit_e = reversed ? bin.Left() : bin.Right();
    if (!col_e || col_e->Type() != TypeTag::kColumnValue || !lit_e ||
        lit_e->Type() != TypeTag::kConstantValue)
      continue;
    const auto slot = high_detail::ResolveColumnExprOffset(schema, col_e);
    if (!slot || *slot >= schema.ColumnCount()) continue;
    const Value& v = lit_e->AsConstantValue().GetValue();
    if (!IsElidableConstType(schema.GetColumn(*slot), v)) continue;
    out.try_emplace(*slot, v);
  }
}
}  // namespace

// R2 (ConstAndEquivColElide): propagate exact non-NULL INT64/DATE/TIME
// equality constants (excluding DOUBLE -0.0/+0.0, NUMERIC scale, and collated
// VARCHAR) into strictly downstream pure kMap expressions so liveness drops
// the redundant upstream column from transport/HT/decode.
StatusOr<size_t> LambEditor::ElideConstantColumns() {
  RETURN_IF_FAIL(status_);
  if (nodes_.empty() || !IsAlive(root_)) return size_t{0};
  const auto topo = TopoOrder();
  std::vector<std::unordered_map<size_t, Value>> consts(nodes_.size());
  std::vector<uint8_t> changed(nodes_.size(), Impact::kNone);
  size_t rewritten = 0;

  for (const NodeId i : topo) {
    if (!IsAlive(i)) continue;
    auto& n = nodes_[i];
    auto& cur = consts[i];
    switch (n.op) {
      case HighOp::kIndexScan:
      case HighOp::kIndexOnlyScan: {
        const auto& scan = n.Scan();
        if (!scan || !scan->where || scan->lock_rows || scan->projection ||
            !scan->select.empty() || scan->schema != n.schema)
          break;
        RecordExactColConsts(scan->where, n.schema, cur);
        break;
      }
      case HighOp::kFilter: {
        if (n.inputs.empty()) break;
        const size_t src = n.inputs[0].producer;
        if (nodes_[src].schema.ColumnCount() == n.schema.ColumnCount())
          cur = consts[src];
        if (n.predicate) RecordExactColConsts(n.predicate, n.schema, cur);
        break;
      }
      case HighOp::kMap: {
        if (n.inputs.size() != 1 || n.columns.empty()) break;
        const size_t src = n.inputs[0].producer;
        const auto& src_consts = consts[src];
        const Schema& src_schema = nodes_[src].schema;
        if (!n.shared_cte && n.regions.empty() && !src_consts.empty()) {
          bool map_changed = false;
          for (auto& col : n.columns) {
            if (!col.expression || ContainsParameterSlot(col.expression) ||
                ContainsVolatileCall(col.expression))
              continue;
            bool col_changed = false;
            Expression next = ReplaceConstCols(col.expression, src_schema,
                                               src_consts, &col_changed);
            if (col_changed) {
              col.expression = std::move(next);
              map_changed = true;
            }
          }
          if (map_changed) {
            ClearStage(n);
            // Replacing a column with its proven-equal constant is
            // value-preserving on every row, so row counts, distributions,
            // downstream filter_inputs_, and provided_order stay valid.
            changed[i] |= Impact::kEffects | Impact::kDemand;
            ++rewritten;
          }
        }
        for (size_t out_c = 0;
             out_c < n.columns.size() && out_c < n.schema.ColumnCount();
             ++out_c) {
          const auto& expr = n.columns[out_c].expression;
          if (!expr || ContainsParameterSlot(expr)) continue;
          if (expr->Type() == TypeTag::kConstantValue) {
            const Value& v = expr->AsConstantValue().GetValue();
            if (IsElidableConstType(n.schema.GetColumn(out_c), v))
              cur.try_emplace(out_c, v);
          } else if (expr->Type() == TypeTag::kColumnValue) {
            const auto slot =
                high_detail::ResolveColumnExprOffset(src_schema, expr);
            if (slot) {
              if (auto it = src_consts.find(*slot);
                  it != src_consts.end() &&
                  IsElidableConstType(n.schema.GetColumn(out_c), it->second))
                cur.try_emplace(out_c, it->second);
            }
          }
        }
        break;
      }
      case HighOp::kReduce: {
        if (n.inputs.size() != 1) break;
        const auto reduce = n.ReduceSpec();
        if (!reduce || reduce->case_insensitive ||
            reduce->groups.size() + reduce->outputs.size() !=
                n.schema.ColumnCount())
          break;
        const size_t src = n.inputs[0].producer;
        const auto& src_consts = consts[src];
        if (src_consts.empty()) break;
        const Schema& src_schema = nodes_[src].schema;
        for (size_t out_c = 0; out_c < reduce->groups.size(); ++out_c) {
          const auto slot = high_detail::ResolveColumnExprOffset(
              src_schema, reduce->groups[out_c].expression);
          if (!slot) continue;
          if (auto it = src_consts.find(*slot);
              it != src_consts.end() &&
              IsElidableConstType(n.schema.GetColumn(out_c), it->second))
            cur.try_emplace(out_c, it->second);
        }
        break;
      }
      case HighOp::kSet: {
        if (n.inputs.empty()) break;
        using enum SetOperationKind;
        const auto kind = n.Set()->operation;
        for (size_t slot = 0; slot < n.schema.ColumnCount(); ++slot) {
          const Column& out_col = n.schema.GetColumn(slot);
          std::optional<Value> merged;
          bool ok = true;
          for (const auto& edge : n.inputs) {
            const auto& input = nodes_[edge.producer].schema;
            if (slot >= input.ColumnCount() ||
                !high_detail::SameSetDomain(input.GetColumn(slot), out_col)) {
              ok = false;
              break;
            }
            if (merged && (kind == kExcept || kind == kExceptAll)) continue;
            const auto& src_c = consts[edge.producer];
            auto it = src_c.find(slot);
            if (it == src_c.end() ||
                !IsElidableConstType(out_col, it->second)) {
              if (kind == kIntersect || kind == kIntersectAll) continue;
              ok = false;
              break;
            }
            if (!merged) {
              merged = it->second;
            } else if (merged->type != it->second.type ||
                       merged->IsUnsigned() != it->second.IsUnsigned() ||
                       merged->value.int_value != it->second.value.int_value) {
              ok = false;
              break;
            }
          }
          if (ok && merged) cur.emplace(slot, *merged);
        }
        break;
      }
      case HighOp::kJoin:
      case HighOp::kMergeJoin:
      case HighOp::kBandJoin:
      case HighOp::kLateMaterializationJoin: {
        if (n.inputs.size() != 2 || !n.Join()) break;
        const size_t lsrc = n.inputs[0].producer;
        const size_t rsrc = n.inputs[1].producer;
        const size_t lwidth = nodes_[lsrc].schema.ColumnCount();
        const size_t rwidth = nodes_[rsrc].schema.ColumnCount();
        if (n.Join()->OutputsLeftOnly()) {
          if (n.schema.ColumnCount() == lwidth) cur = consts[lsrc];
          break;
        }
        if (n.Join()->kind == JoinKind::kMark) {
          if (n.schema.ColumnCount() == lwidth + 1) cur = consts[lsrc];
          break;
        }
        if (n.schema.ColumnCount() != lwidth + rwidth) break;
        if (n.Join()->kind == JoinKind::kInner ||
            n.Join()->kind == JoinKind::kLeftOuter ||
            n.Join()->kind == JoinKind::kSingle) {
          cur = consts[lsrc];
        }
        if (n.Join()->kind == JoinKind::kInner ||
            n.Join()->kind == JoinKind::kRightOuter) {
          for (const auto& [slot, v] : consts[rsrc])
            cur.try_emplace(slot + lwidth, v);
        }
        if (n.predicate && n.Join()->kind == JoinKind::kInner) {
          RecordExactColConsts(n.predicate, n.schema, cur);
        }
        break;
      }
      case HighOp::kAlias:
      case HighOp::kSlice:
      case HighOp::kOrder:
      case HighOp::kIncrementalSort:
      case HighOp::kTopN:
      case HighOp::kDistinct:
      case HighOp::kUniqueAdjacent: {
        if (!n.inputs.empty() &&
            nodes_[n.inputs[0].producer].schema.ColumnCount() ==
                n.schema.ColumnCount())
          cur = consts[n.inputs[0].producer];
        break;
      }
      default:
        break;
    }
  }
  if (rewritten > 0) Changed(std::move(changed));
  return rewritten;
}

Status LambEditor::ApplyShrink(ShrinkPlan plan) {
  if (plan.revision != revision_) return Status::kInvalidArgument;
  if (plan.redundant.empty() && plan.sorts.empty()) return Status::kSuccess;
  // Validate the complete batch before the first write. Each filter loses
  // a conjunct or becomes FALSE. Each sort gains a finite or stricter limit.
  for (const auto& change : plan.redundant) {
    if (!IsAlive(change.id)) return Status::kInvalidArgument;
    const auto& node = nodes_[change.id];
    if (node.op != HighOp::kFilter || !node.predicate ||
        node.predicate_enforced)
      return Status::kInvalidArgument;
  }
  for (const auto& change : plan.sorts) {
    if (!IsAlive(change.id)) return Status::kInvalidArgument;
    const auto& node = nodes_[change.id];
    if ((!node.Ordering() && !node.TopN()) || change.limit == SIZE_MAX ||
        (node.TopN() &&
         (node.TopN()->with_ties || node.TopN()->limit <= change.limit)))
      return Status::kInvalidArgument;
  }
  std::vector<uint8_t> changed(nodes_.size(), Impact::kNone);
  for (const auto& change : plan.sorts) {
    auto& node = nodes_[change.id];
    changed[change.id] |= Impact::kRows;
    if (auto* top = std::get_if<LambTopN>(&node.attrs)) {
      top->demand = LambTopN::Demand{top->limit};
      top->limit = change.limit;
    } else {
      auto& order = *node.Ordering();
      node.attrs = LambTopN{std::move(order.keys), change.limit, order.offset,
                            false, LambTopN::Demand{}};
      node.op = HighOp::kTopN;
    }
  }
  // A later selection's statistics may include a removed predicate.
  for (auto& change : plan.redundant) {
    auto& node = nodes_[change.id];
    node.reduced_filter = std::make_shared<const LambOp::FilterReduction>(
        node.predicate, change.predicate, change.contradiction);
    node.predicate = std::move(change.predicate);
    node.predicate_enforced = !node.predicate;
    changed[change.id] |= Impact::kRows | Impact::kEffects;
    for (auto use : Users(change.id)) changed[use.user] |= Impact::kFilterInput;
  }
  Changed(std::move(changed));
  return Status::kSuccess;
}

namespace {
bool TotalMapColumn(const Expression& e, const Schema& source) {
  if (high_detail::ResolveColumnExprOffset(source, e)) return true;
  if (e && e->Type() == TypeTag::kConstantValue) {
    const auto* param = dynamic_cast<const ParameterSlot*>(e.get());
    return !param || !param->UsesPreparedValues();
  }
  return ReusableSlotExpr(e, source) != nullptr;
}

// Discarding a suffix must not hide errors in a computed projection. This
// proof also works before liveness has constructed the ordinal mapping.
bool TotalMap(const LambOp& map, const Schema& source) {
  if (map.columns.empty() || map.columns.size() != map.schema.ColumnCount())
    return false;
  return std::ranges::all_of(map.columns, [&](const NamedExpression& col) {
    return TotalMapColumn(col.expression, source);
  });
}

// Only plain concatenation preserves both column domains and occurrence
// order. A merge or a coercion can inspect rows beyond a requested prefix.
bool CanForwardConcatDemand(const LambOp& node, std::span<const LambOp> code) {
  const auto* set = node.Set();
  if (!set || set->operation != SetOperationKind::kUnionAll ||
      !node.OrderKeys().empty())
    return false;
  for (const auto& edge : node.inputs) {
    const auto& src = code[edge.producer].schema;
    if (src.ColumnCount() != node.schema.ColumnCount()) return false;
    for (size_t i = 0; i < src.ColumnCount(); ++i) {
      const auto& col = src.GetColumn(i);
      if (!high_detail::SameSetDomain(col, node.schema.GetColumn(i)) ||
          src.Offset(col.Name()) != static_cast<int>(i))
        return false;
    }
  }
  return true;
}
}  // namespace

bool LambOp::RetainMapOutput(size_t slot, const Schema& input) const {
  if (slot >= columns.size() || columns.size() != live.size() || live[slot])
    return true;
  if (!projection.empty()) return false;
  // A region can capture other columns and execute under a per-call mask.
  return !regions.empty() || shared_cte ||
         !TotalMapColumn(columns[slot].expression, input);
}

LambStage::Project LambOp::RebindProjection(
    std::span<const NamedExpression> retained, const Schema& input) const {
  const auto stage = ProjectionStage();
  if (!stage || retained.empty()) return stage;
  auto bound = MatchProjection(retained, input);
  if (bound.items.empty() && bound.tile_calls.empty()) return {};
  if (stage->HasFusedFilter()) {
    if (bound.items == stage->items &&
        bound.result_slots == stage->result_slots &&
        bound.tile_calls == stage->tile_calls) {
      bound.stage_program = stage->stage_program;
    } else {
      bound.stage_program = bound.BuildStageProgram();
    }
  }
  return std::make_shared<LambProjectionStage>(std::move(bound));
}

void LambEditor::AnalyzeSortDemand(ShrinkPlan& plan) {
  using namespace high_detail;
  using Stop = LambOp::PrefixStop;
  // Keep each slice at its original position. A stop belongs to the
  // instruction that blocked a finite request, not to every upstream sort.
  std::vector<size_t> demand;
  const auto topo = TopoOrder();
  for (auto topo_it = topo.rbegin(); topo_it != topo.rend(); ++topo_it) {
    const size_t i = *topo_it;
    auto& node = nodes_[i];
    node.prefix_stop = Stop::kNone;
    // A consumer forwards the same prefix to every operand. All users
    // have been visited by now, including repeated uses by one UNION ALL.
    // The program root always demands all of its rows, even if an
    // unreachable alive node still references it prior to Compact().
    const auto users = Users(i);
    size_t need = kMaxSizeT;
    if (!demand.empty() && !users.empty() && i != root_) {
      need = 0;
      for (auto use : users) need = std::max(need, demand[use.user]);
      if (need == kMaxSizeT && users.size() > 1) {
        for (auto use : users)
          if (demand[use.user] != kMaxSizeT)
            nodes_[use.user].prefix_stop = Stop::kShared;
      }
    }
    if (node.op == HighOp::kSlice)
      need = std::min(need, node.Bounds().limit.value_or(kMaxSizeT));
    if (need == kMaxSizeT) continue;
    if (node.shared_cte) {
      node.prefix_stop = Stop::kShared;
      continue;
    }
    if (!node.regions.empty()) {
      node.prefix_stop = Stop::kRegion;
      continue;
    }
    if (node.op == HighOp::kSet) {
      if (!CanForwardConcatDemand(node, nodes_)) {
        node.prefix_stop = Stop::kBarrier;
        continue;
      }
      // Never subtract estimated rows of earlier inputs. A short or empty
      // branch can leave the entire request for any subsequent branch.
      if (demand.empty()) demand.resize(nodes_.size(), kMaxSizeT);
      demand[i] = need;
      continue;
    }
    if (node.inputs.size() != 1) {
      node.prefix_stop = Stop::kBarrier;
      continue;
    }
    const size_t src = node.inputs.front().producer;
    if (node.op == HighOp::kSlice) {
      if (!need) {
        node.prefix_stop = Stop::kZero;
        continue;
      }
      need = SaturatingAdd(need, node.Bounds().offset);
      if (need == kMaxSizeT) {
        node.prefix_stop = Stop::kOverflow;
        continue;
      }
    } else if (node.op == HighOp::kOrder || node.op == HighOp::kTopN) {
      const auto* top = node.TopN();
      if (node.OrderKeys().empty())
        node.prefix_stop = Stop::kNoKeys;
      else if (SaturatingAdd(need, node.Bounds().offset) == kMaxSizeT)
        node.prefix_stop = Stop::kOverflow;
      else if (top && top->with_ties)
        node.prefix_stop = Stop::kTies;
      else if (top && top->limit <= need)
        node.prefix_stop = Stop::kAlreadyBounded;
      // Leave room for a sequence column after payload and computed keys.
      else if (!top && SaturatingAdd(nodes_[src].schema.ColumnCount(),
                                     node.OrderKeys().size()) >
                           std::numeric_limits<slot_t>::max())
        node.prefix_stop = Stop::kWidth;
      else
        plan.sorts.push_back({i, need});
      continue;
    } else if (node.op == HighOp::kFilter) {
      // Only a fully discharged filter preserves the requested prefix.
      const auto it =
          std::ranges::lower_bound(plan.redundant, i, {}, &FilterEdit::id);
      if (it == plan.redundant.end() || it->id != i || it->predicate) {
        node.prefix_stop = Stop::kResidual;
        continue;
      }
    } else if (node.op == HighOp::kMap) {
      if (!TotalMap(node, nodes_[src].schema)) {
        node.prefix_stop = Stop::kUnsafeMap;
        continue;
      }
    } else if (node.op != HighOp::kAlias) {
      node.prefix_stop = Stop::kBarrier;
      continue;
    }
    if (demand.empty()) demand.resize(nodes_.size(), kMaxSizeT);
    demand[i] = need;
  }
}

void LambEditor::Changed(std::vector<uint8_t> changed) {
  ++revision_;
  if (changed.size() < nodes_.size())
    changed.resize(nodes_.size(), Impact::kNone);
  if (analyses_.cardinality && analyses_.cardinality->size() < nodes_.size())
    analyses_.cardinality->resize(nodes_.size());
  // Visit alive nodes in topological order so out-of-order NodeIds still merge
  // simultaneous edits before reaching any shared descendant.
  const auto topo = TopoOrder();
  constexpr uint8_t kCardMask = Impact::kRows | Impact::kFilterInput |
                                Impact::kDistribution | Impact::kSchema;
  constexpr uint8_t kFilterMask =
      Impact::kFilterInput | Impact::kDistribution | Impact::kSchema;
  for (const NodeId i : topo) {
    const uint8_t fwd = changed[i] & (Impact::kForward | Impact::kSchema);
    if (fwd == Impact::kNone) continue;
    if (analyses_.cardinality && (fwd & kCardMask)) {
      if (analyses_.stale.size() < nodes_.size())
        analyses_.stale.resize(nodes_.size(), false);
      analyses_.stale[i] = true;
      analyses_.refreshed.erase(i);
    }
    if (fwd & kFilterMask) filter_inputs_.erase(i);
    auto& n = nodes_[i];
    if (fwd & Impact::kDistribution) {
      n.planned_rows = n.access_rows = 0;
      if (auto spec = n.ReduceSpec();
          spec && (spec->group_domain || spec->planner_order_proven)) {
        auto local = std::make_shared<LambReduceSpec>(*spec);
        local->group_domain = 0;
        if (local->planner_order_proven) {
          local->planner_order_proven = false;
          local->stream_aggregate = false;
          n.downgrade = "StreamAgg:order_unproven";
        }
        n.attrs = std::move(local);
      }
      if (auto* distinct = n.Distinct();
          distinct && distinct->planner_order_proven) {
        distinct->planner_order_proven = false;
        if (n.op == HighOp::kUniqueAdjacent) n.op = HighOp::kDistinct;
      }
      if (auto* inc = std::get_if<LambIncrementalSort>(&n.attrs);
          inc && inc->planner_prefix_proven) {
        inc->planner_prefix_proven = false;
      }
    }
    if ((fwd & Impact::kOrder) && !n.inputs.empty()) n.provided_order.clear();
    if (fwd & (Impact::kEffects | Impact::kSchema))
      n.bound_effects = {.unknown = true};
    uint8_t prop = fwd & Impact::kForward;
    if (fwd & Impact::kSchema) {
      ClearStage(n);
      for (const Use& use : users_[i]) {
        ClearStage(nodes_[use.user]);
        filter_inputs_.erase(use.user);
        nodes_[use.user].bound_effects = {.unknown = true};
      }
      prop |= Impact::kRows | Impact::kFilterInput | Impact::kOrder |
              Impact::kEffects;
    }
    for (const Use& use : users_[i]) changed[use.user] |= prop;
  }
  // Backward pass for demand invalidation (G3 demand, SortDemand).
  for (auto it = topo.rbegin(); it != topo.rend(); ++it) {
    const NodeId i = *it;
    if (!(changed[i] & Impact::kDemand)) continue;
    if (analyses_.demand_stale.size() < nodes_.size())
      analyses_.demand_stale.resize(nodes_.size(), false);
    analyses_.demand_stale[i] = true;
    nodes_[i].prefix_stop = LambOp::PrefixStop::kNone;
    for (auto& edge : nodes_[i].inputs) {
      if (IsAlive(edge.producer)) changed[edge.producer] |= Impact::kDemand;
    }
  }
}

namespace {
// Follow only direct key references to a distribution refreshed in this
// revision. Trace each consumer independently, including permuted projections.
std::optional<size_t> RefinedGroups(const HighProgram::Tail& nodes,
                                    const LambEditor::FilterInputs& refreshed,
                                    const LambOp& reduce) {
  const auto spec = reduce.ReduceSpec();
  if (refreshed.empty() || spec->having || spec->case_insensitive) return {};
  size_t source = reduce.inputs.front().producer;
  std::vector<size_t> keys;
  for (const auto& group : spec->groups) {
    auto slot = high_detail::ResolveColumnExprOffset(nodes[source].schema,
                                                     group.expression);
    if (!slot) return {};
    keys.push_back(*slot);
  }
  while (true) {
    const auto& n = nodes[source];
    if (n.op != HighOp::kMap && n.op != HighOp::kAlias) break;
    source = n.inputs.front().producer;
    const auto& input = nodes[source].schema;
    if (n.op == HighOp::kAlias) {
      if (input.ColumnCount() != n.schema.ColumnCount()) return {};
      continue;
    }
    for (auto& key : keys) {
      if (key >= n.columns.size()) return {};
      auto slot = high_detail::ResolveColumnExprOffset(
          input, n.columns[key].expression);
      if (!slot) return {};
      key = *slot;
    }
  }
  auto it = refreshed.find(source);
  if (it == refreshed.end()) return {};
  const auto& stats = it->second;
  for (size_t key : keys) {
    const auto& c = stats.Column(key);
    if (c.Unmeasured() || (c.NonNullCount() && !c.Distinct())) return {};
  }
  const double groups = std::ceil(stats.EstimateDistinctRows(keys));
  if (!std::isfinite(groups) || groups <= 0) return {};
  return groups >= static_cast<double>(stats.Rows())
             ? stats.Rows()
             : static_cast<size_t>(groups);
}
}  // namespace

std::span<const LambCardinality> LambEditor::Cardinalities() {
  if (!status_.ok()) return {};
  const bool incremental = analyses_.cardinality.has_value();
  if (incremental && analyses_.stale.empty()) return *analyses_.cardinality;
  if (!incremental) analyses_.cardinality.emplace(nodes_.size());
  auto& facts = *analyses_.cardinality;
  auto& refreshed = analyses_.refreshed;
  using Basis = LambCardinality::Basis;
  for (const NodeId i : TopoOrder()) {
    if (incremental) {
      if (i >= analyses_.stale.size() || !analyses_.stale[i]) continue;
      facts[i] = {};
      ++analyses_.reanalyzed;
    }
    const auto& n = nodes_[i];
    auto& out = facts[i];
    if (n.access_rows) out.access_rows = n.access_rows;
    if (n.planned_rows) {
      out.rows = n.planned_rows;
      out.basis = Basis::kStatistics;
    }
    auto exact = [&](size_t count) {
      out.basis = Basis::kExact;
      out.rows = out.upper_bound = count;
    };
    auto preserve = [&](const LambCardinality& in) {
      out.upper_bound = in.upper_bound;
      if (in.rows) {
        out.rows = in.rows;
        out.basis = in.basis == Basis::kExact ? Basis::kExact : Basis::kDerived;
      }
    };
    if (n.op == HighOp::kScan) {
      out.snapshot_source = HighRows{i};
    } else if (n.op == HighOp::kPublishedInput) {
      // The verifier has matched the immutable publication, including zero.
      exact(n.input_rows);
      out.access_rows = n.input_rows;
    } else if (n.op == HighOp::kValues) {
      exact(n.Values()->size());
      out.access_rows = n.Values()->size();
    } else if (n.op == HighOp::kEmpty) {
      exact(0);
      out.access_rows = 0;
    } else if (n.op == HighOp::kDummyScan) {
      exact(1);
    } else if (const auto* set = n.Set(); set && !n.inputs.empty()) {
      if (!out.access_rows) {
        size_t total_access = 0;
        bool all_access = true;
        for (const auto& edge : n.inputs) {
          const auto& in = facts[edge.producer];
          if (!in.access_rows) {
            all_access = false;
            break;
          }
          total_access =
              high_detail::SaturatingAdd(total_access, *in.access_rows);
        }
        if (all_access) out.access_rows = total_access;
      }
      using enum SetOperationKind;
      const auto kind = set->operation;
      if (kind == kUnion || kind == kUnionAll) {
        size_t total = 0;
        bool complete = true, known = kind == kUnionAll;
        // Count operand occurrences, including repeated uses of a producer.
        // Saturation could turn an unrepresentable count into an exact one.
        for (const auto& edge : n.inputs) {
          const auto& in = facts[edge.producer];
          if (!in.upper_bound || *in.upper_bound > SIZE_MAX - total) {
            complete = false;
            break;
          }
          total += *in.upper_bound;
          known &= in.basis == Basis::kExact;
        }
        if (complete) {
          if (known)
            exact(total);
          else
            out.upper_bound = total;
        }
      } else {
        // Per-key multiplicity cannot exceed the first input for EXCEPT,
        // or any input for INTERSECT. No alignment of column identities
        // or distinctness assumptions are needed for these row bounds.
        for (const auto& edge : n.inputs) {
          const auto& in = facts[edge.producer];
          if (!out.snapshot_source) out.snapshot_source = in.snapshot_source;
          if (in.upper_bound &&
              (!out.upper_bound || *in.upper_bound < *out.upper_bound))
            out.upper_bound = in.upper_bound;
          if (kind == kExcept || kind == kExceptAll) break;
        }
      }
    } else if (const auto& join = n.Join(); join && n.inputs.size() == 2) {
      const auto& left = facts[n.inputs.front().producer];
      const auto& right = facts[n.inputs.back().producer];
      if (!out.access_rows && left.access_rows && right.access_rows) {
        out.access_rows =
            high_detail::SaturatingAdd(*left.access_rows, *right.access_rows);
      }
      using enum JoinKind;
      const auto kind = join->kind;
      if (join->OutputsLeftOnly() || kind == kMark || kind == kSingle) {
        out.upper_bound = left.upper_bound;
        out.snapshot_source = left.snapshot_source;
        if (kind == kSemi && right.KnownEmpty()) exact(0);
      } else if (left.KnownEmpty() || right.KnownEmpty()) {
        if (kind == kInner) {
          exact(0);
        } else {
          // A full join with one empty side preserves the other side.
          const auto& kept =
              kind == kLeftOuter || (kind == kFullOuter && right.KnownEmpty())
                  ? left
                  : right;
          preserve(kept);
          out.snapshot_source = kept.snapshot_source;
        }
      } else if (left.upper_bound && right.upper_bound) {
        // Both bounds are positive. With at least one matched pair even
        // null-extended rows fit in L*R. With none FULL may emit L+R.
        const size_t l = *left.upper_bound, r = *right.upper_bound;
        if (l <= SIZE_MAX / r) {
          if (kind != kFullOuter)
            out.upper_bound = l * r;
          else if (l <= SIZE_MAX - r)
            out.upper_bound = std::max(l * r, l + r);
        }
      }
      // A refreshed input estimate can exceed the one used by the physical
      // planner. An outer join still emits each preserved row at least once.
      // This adjusts sizing only and never establishes a hard bound.
      for (size_t side = 0; out.rows && side < n.inputs.size(); ++side) {
        if (join->kind != JoinKind::kFullOuter &&
            join->kind !=
                (side == 0 ? JoinKind::kLeftOuter : JoinKind::kRightOuter))
          continue;
        const auto preserved = facts[n.inputs[side].producer].rows;
        if (preserved && *preserved > *out.rows) {
          out.rows = preserved;
          out.basis = Basis::kDerived;
        }
      }
    } else if (n.inputs.size() == 1) {
      const auto& in = facts[n.inputs[0].producer];
      if (!out.access_rows) out.access_rows = in.access_rows;
      switch (n.op) {
        case HighOp::kAlias:
        case HighOp::kMap:
          out.snapshot_source = in.snapshot_source;
          preserve(in);
          break;
        case HighOp::kWindow:
        case HighOp::kIncrementalSort:
          preserve(in);
          break;
        case HighOp::kSlice:
        case HighOp::kOrder:
        case HighOp::kTopN: {
          const auto bounds = n.Bounds();
          if (in.upper_bound)
            out.upper_bound = bounds.Apply(*in.upper_bound);
          else if (bounds.limit)
            out.upper_bound = bounds.limit;
          if (in.rows && !(n.TopN() && n.TopN()->with_ties)) {
            if (in.basis == Basis::kExact)
              exact(bounds.Apply(*in.rows));
            else {
              out.rows = bounds.Apply(*in.rows);
              out.basis = Basis::kDerived;
            }
          }
          break;
        }
        case HighOp::kFilter:
          out.snapshot_source = in.snapshot_source;
          out.upper_bound = in.upper_bound;
          if (n.reduced_filter && n.reduced_filter->contradiction) {
            exact(0);
          } else if (n.reduced_filter) {
            // A residual conjunction no longer has the original selectivity.
            // Never reuse its old coefficient for a different predicate.
            out.rows.reset();
            out.basis = Basis::kUnknown;
            if (!n.predicate) preserve(in);
            if (auto it = filter_inputs_.find(i);
                it != filter_inputs_.end() && in.rows && *in.rows &&
                *in.rows == it->second.Rows() &&
                n.schema.ColumnCount() == it->second.Columns()) {
              auto stats = n.predicate
                               ? it->second.Filter(n.schema, n.predicate)
                               : it->second;
              if (stats.Rows()) {
                if (n.predicate) {
                  out.rows = stats.Rows();
                  out.basis = Basis::kDerived;
                }
                refreshed.emplace(i, std::move(stats));
              }
            }
          }
          break;
        case HighOp::kReduce:
          if (n.ReduceSpec()->groups.empty()) {
            out.upper_bound = 1;
            if (!n.ReduceSpec()->having) exact(1);
          } else {
            out.upper_bound = in.upper_bound;
            out.snapshot_source = in.snapshot_source;
            if (auto groups = RefinedGroups(nodes_, refreshed, n)) {
              out.rows = groups;
              out.basis = Basis::kDerived;
            }
          }
          break;
        case HighOp::kUnnest:
          if (in.KnownEmpty()) exact(0);
          break;
        case HighOp::kDistinct:
        case HighOp::kUniqueAdjacent:
          out.snapshot_source = in.snapshot_source;
          [[fallthrough]];
        case HighOp::kSample:
          out.upper_bound = in.upper_bound;
          break;
        default:
          break;
      }
    }
    if (out.KnownEmpty()) exact(0);
    if (out.rows && out.upper_bound)
      out.rows = std::min(*out.rows, *out.upper_bound);
  }
  analyses_.stale.clear();
  return facts;
}

namespace {
// A computed sibling does not change a direct column's identity. Keep
// partial lineage separate from the proof that an expression can be dropped.
std::optional<size_t> MapInputSlot(const LambOp& map, const Schema& input,
                                   size_t output) {
  if (!map.projection.empty()) {
    if (output >= map.projection.size()) return {};
    return map.projection[output];
  }
  if (output >= map.columns.size()) return {};
  return high_detail::ResolveColumnExprOffset(input,
                                              map.columns[output].expression);
}

// A permutation of the distinct key must be the entire leading prefix.
// Later sort terms choose the first payload within each contiguous run.
std::optional<LambDistinct::Slots> AdjacentKeys(const LambOp& op,
                                                const LambOp& input) {
  const auto& schema = input.schema;
  const auto& distinct = *op.Distinct();
  const auto& keys = input.provided_order;
  if (op.shared_cte || input.shared_cte ||
      op.schema.ColumnCount() != schema.ColumnCount())
    return {};
  if (distinct.planner_order_proven && distinct.KeySlots().empty() &&
      distinct.Readers().empty() && schema.ColumnCount() > 0) {
    bool ok = true;
    for (size_t i = 0; i < schema.ColumnCount(); ++i) {
      const auto& column = schema.GetColumn(i);
      if (!lowering_admission::CanLowerSortDistinctColumn(
              column, CollationOf(column.GetCollation()))) {
        ok = false;
        break;
      }
    }
    if (ok) return LambDistinct::Slots{};
  }
  if (keys.empty()) return {};
  LambDistinct::Slots slots = distinct.KeySlots();
  for (const auto& expr : distinct.Readers()) {
    auto slot = high_detail::ResolveColumnExprOffset(schema, expr);
    if (!slot || !std::in_range<slot_t>(*slot) ||
        CollationOfExpression(expr) == Collation::kCaseInsensitive)
      return {};
    slots.push_back(static_cast<slot_t>(*slot));
  }
  const size_t width = slots.empty() ? schema.ColumnCount() : slots.size();
  if (!width || keys.size() < width) return {};
  std::vector<bool> remaining(schema.ColumnCount(), slots.empty());
  for (auto slot : slots) {
    if (slot >= remaining.size() || remaining[slot]) return {};
    remaining[slot] = true;
  }
  for (const auto& key : std::span(keys).first(width)) {
    if (key.slot >= remaining.size() || !remaining[key.slot]) return {};
    const auto& column = schema.GetColumn(key.slot);
    if (!lowering_admission::CanLowerSortDistinctColumn(column, key.collation))
      return {};
    remaining[key.slot] = false;
  }
  return slots;
}

bool CoversPartition(const LambOp& window, const LambOp& input) {
  if (window.Window()->spec->outputs.empty() || input.provided_order.empty())
    return false;
  std::vector<const WindowFunctionCallExpression*> calls;
  for (const auto& column : window.Window()->spec->outputs)
    calls.push_back(&column.expression->AsWindowFunctionCallExpression());
  const auto* parts = relational_detail::FindSharedPartitionKey(calls);
  if (!parts || parts->empty() || parts->size() > input.provided_order.size())
    return false;
  std::vector<size_t> slots;
  for (const auto& expr : *parts) {
    const auto slot = high_detail::ResolveColumnExprOffset(input.schema, expr);
    if (!slot || std::ranges::find(slots, *slot) != slots.end()) return false;
    slots.push_back(*slot);
  }
  for (const auto& term :
       std::span(input.provided_order).first(parts->size())) {
    const auto found = std::ranges::find(slots, term.slot);
    if (found == slots.end()) return false;
    const auto& col = input.schema.GetColumn(term.slot);
    const bool ci = static_cast<Collation>(col.GetCollation()) ==
                        Collation::kCaseInsensitive ||
                    CollationOfExpression((*parts)[found - slots.begin()]) ==
                        Collation::kCaseInsensitive;
    if (ci != (term.collation == Collation::kCaseInsensitive)) return false;
    *found = high_detail::kMaxSizeT;
  }
  return true;
}
}  // namespace

bool SortedSetOpLowerable(const LambOp& node, std::span<const LambOp> code) {
  const auto* set = node.Set();
  if (!set || set->operation == SetOperationKind::kUnionAll ||
      node.shared_cte || node.inputs.empty()) {
    return false;
  }
  const auto terms = node.OrderKeys();
  const size_t width = node.schema.ColumnCount();
  if (width == 0 || terms.size() != width) {
    return false;
  }
  std::vector<bool> seen(width, false);
  for (const auto& term : terms) {
    if (!term.column_slot || *term.column_slot >= width ||
        seen[*term.column_slot]) {
      return false;
    }
    seen[*term.column_slot] = true;
  }
  for (const auto& edge : node.inputs) {
    if (edge.producer >= code.size()) {
      return false;
    }
    const LambOp& child = code[edge.producer];
    if (child.shared_cte || child.schema.ColumnCount() != width) {
      return false;
    }
    for (size_t c = 0; c < width; ++c) {
      if (!high_detail::SameSetDomain(child.schema.GetColumn(c),
                                      node.schema.GetColumn(c))) {
        return false;
      }
    }
    if (!ProvidesPrefix(child, terms)) {
      return false;
    }
  }
  return true;
}

void HighProgram::AnalyzeOrder() {
  // Tracks ordering from nodes whose Plan::IsOrderedBy can elide an outer
  // SortPlan even when provided_order cannot capture all keys (e.g. expression
  // keys like ORDER BY a + 1 without a column_slot).
  std::vector<bool> opaque_order(nodes_.size(), false);
  for (size_t i = 0; i < nodes_.size(); ++i) {
    auto& n = nodes_[i];
    if (n.inputs.empty()) continue;
    const size_t prod = n.inputs[0].producer;
    const auto& input = nodes_[prod];
    const auto& keys = input.provided_order;
    const bool input_opaque = opaque_order[prod];
    // Rebinding a producer, even behind a projection, can split a run.
    // Restore the full sort before advertising order to later consumers.
    if (n.op == HighOp::kIncrementalSort &&
        !IncrementalSortPrefixProven(n, input)) {
      auto& terms = std::get<LambIncrementalSort>(n.attrs);
      for (auto& key : terms.suffix) terms.keys.push_back(std::move(key));
      n.attrs = LambOrdering{std::move(terms.keys)};
      n.op = HighOp::kOrder;
      n.label = "Sort";
      n.downgrade = "IncrementalSort:prefix_order_unproven";
    }
    auto& order = n.provided_order;
    order.clear();
    auto append = [&](std::span<const HighOrderKey> terms) {
      for (const auto& term : terms) {
        if (!term.column_slot) return false;
        order.push_back({*term.column_slot, term.ascending, term.nulls_first,
                         term.collation});
      }
      return true;
    };
    switch (n.op) {
      case HighOp::kOrder:
      case HighOp::kTopN:
      case HighOp::kIncrementalSort:
        if (!append(n.OrderKeys()) || !append(n.SuffixKeys())) {
          if (!n.OrderKeys().empty() || !n.SuffixKeys().empty()) {
            opaque_order[i] = true;
          }
        }
        break;
      case HighOp::kAlias:
      case HighOp::kFilter:
      case HighOp::kSlice:
        if (!n.shared_cte) {
          order = keys;
          opaque_order[i] = input_opaque;
        }
        break;
      case HighOp::kSample:
        if (!n.shared_cte && n.Source() && n.Source()->sample.has_value() &&
            n.Source()->sample->method != TableSampleMethod::kReservoir &&
            n.Source()->sample->method != TableSampleMethod::kSystem) {
          order = keys;
          opaque_order[i] = input_opaque;
        }
        break;
      case HighOp::kMap:
        for (auto key : keys) {
          size_t pos = 0;
          while (pos < n.schema.ColumnCount() &&
                 MapInputSlot(n, input.schema, pos) != key.slot)
            ++pos;
          // Losing a leading key invalidates the whole remaining suffix.
          if (pos == n.schema.ColumnCount()) break;
          key.slot = pos;
          order.push_back(key);
        }
        if (!n.shared_cte && !input.shared_cte) {
          if (input_opaque) {
            opaque_order[i] = true;
          } else if (!keys.empty()) {
            // ProjectionPlan::IsOrderedBy can drop a pinned leading index
            // column (via IndexPinnedSkip) or translate order-preserving
            // expressions (e.g. k * 1) back to an underlying ordered column.
            // Check n.projection (populated by AnalyzeLiveness for bare-column
            // maps) against the unmapped suffix of keys. For computed maps
            // (n.projection empty), check bare mappings against the unmapped
            // suffix and computed expressions against every slot in keys so a
            // stacked map that keeps `a` while computing `a * 1 AS expr_a`
            // still propagates opaque_order when a parent drops `a`.
            const auto unmapped = std::span(keys).subspan(order.size());
            auto matches_span = [&](std::span<const LambOrderKey> target,
                                    size_t slot) noexcept {
              return std::ranges::any_of(target, [&](const LambOrderKey& key) {
                return key.slot == slot;
              });
            };
            if (!n.projection.empty()) {
              for (const size_t src_slot : n.projection) {
                if (matches_span(unmapped, src_slot)) {
                  opaque_order[i] = true;
                  break;
                }
              }
            } else {
              for (size_t ci = 0; ci < n.columns.size(); ++ci) {
                const auto& col = n.columns[ci];
                if (!col.expression) continue;
                if (ci < n.schema.ColumnCount()) {
                  if (const auto mapped = MapInputSlot(n, input.schema, ci)) {
                    if (matches_span(unmapped, *mapped)) {
                      opaque_order[i] = true;
                      break;
                    }
                    continue;
                  }
                }
                bool touches_key = false;
                for (const ColumnName& cn : col.expression->TouchedColumns()) {
                  const auto slot =
                      high_detail::ResolveColumnOffset(input.schema, cn);
                  if (slot && matches_span(keys, *slot)) {
                    touches_key = true;
                    break;
                  }
                }
                if (touches_key) {
                  opaque_order[i] = true;
                  break;
                }
              }
            }
          }
        }
        break;
      case HighOp::kDistinct: {
        auto& distinct = *n.Distinct();
        distinct.ordered = !keys.empty() || input_opaque;
        if (auto slots = AdjacentKeys(n, input)) {
          n.op = HighOp::kUniqueAdjacent;
          n.inputs.front().keys = std::move(*slots);
          n.downgrade.clear();
          ++passes_.unique_adjacent;
        } else if (distinct.from_sort_distinct) {
          n.downgrade = "SortDistinct:order_unproven";
        }
        // Both adjacent elimination and the ordered OOC sink emit a
        // subsequence of the input, including after spill and replay.
        if (distinct.ordered && !n.shared_cte && !input.shared_cte) {
          order = keys;
          opaque_order[i] = input_opaque;
        }
        break;
      }
      case HighOp::kWindow:
        n.Window()->ordered =
            !n.Window()->spec->spill_capable && (!keys.empty() || input_opaque);
        n.Window()->partition_ordered = CoversPartition(n, input);
        if (n.Window()->ordered) {
          order = keys;
          opaque_order[i] = input_opaque;
        }
        break;
      case HighOp::kMergeJoin:
      case HighOp::kBandJoin: {
        // Both OocMergeJoinSource and OocBandJoinSource are serial and emit
        // all matches (and unmatched left rows) for each left row in exact
        // left arrival order, including when the right run/cache spills.
        // RIGHT/FULL outer joins interleave or append NULL-padded left rows,
        // breaking left order. IEJoin re-sorts both inputs by key1.
        const auto& join = n.Join();
        if (!join || n.shared_cte || input.shared_cte ||
            (n.op == HighOp::kBandJoin && join->ie_left_expr2 != nullptr))
          break;
        const JoinKind kind = join->kind;
        if (kind == JoinKind::kRightOuter || kind == JoinKind::kFullOuter) {
          break;
        }
        for (const auto& key : keys) {
          if (key.slot >= input.schema.ColumnCount() ||
              key.slot >= n.schema.ColumnCount()) {
            break;
          }
          order.push_back(key);
        }
        opaque_order[i] = input_opaque;
        break;
      }
      case HighOp::kJoin: {
        // LookupJoin is serial and emits matches (and unmatched left rows) in
        // exact left arrival order; its lowering-time and Open()-time
        // stale-index hash fallbacks set preserve_probe_order=true for these
        // shapes (and DHJ cannot wrap a preserve_probe_order probe stream).
        const auto& join = n.Join();
        if (!join || n.shared_cte || input.shared_cte || n.HasHashBuild() ||
            n.inputs.size() != 1 || join->table == nullptr ||
            join->index == nullptr || !join->lookup.has_value() ||
            join->nested_loop || join->left_keys.empty() ||
            join->left_keys.size() != join->right_keys.size() ||
            std::ranges::any_of(join->null_safe, [](bool s) { return s; })) {
          break;
        }
        const JoinKind kind = join->kind;
        if (kind != JoinKind::kInner && kind != JoinKind::kLeftOuter &&
            kind != JoinKind::kSemi && kind != JoinKind::kAnti) {
          break;
        }
        for (const auto& key : keys) {
          if (key.slot >= input.schema.ColumnCount() ||
              key.slot >= n.schema.ColumnCount()) {
            break;
          }
          order.push_back(key);
        }
        opaque_order[i] = input_opaque;
        break;
      }
      case HighOp::kLateMaterializationJoin: {
        // kRowId and equi-key/unique-winner modes preserve left arrival order:
        // LateMaterializationJoin is serial, its stale-index hash fallback sets
        // preserve_probe_order=true, and BuildLateMatCrossFallback creates a
        // serial outer-left OocLazyCrossJoinSource (kInner).
        const auto& join = n.Join();
        const bool equi_key_ok =
            join != nullptr && join->table != nullptr &&
            join->kind == JoinKind::kInner && !join->left_keys.empty() &&
            join->left_keys.size() == join->right_keys.size();
        if (!join || n.shared_cte || input.shared_cte ||
            (join->identity != LateMaterializationIdentity::kRowId &&
             !equi_key_ok)) {
          break;
        }
        for (const auto& key : keys) {
          if (key.slot >= input.schema.ColumnCount() ||
              key.slot >= n.schema.ColumnCount()) {
            break;
          }
          order.push_back(key);
        }
        opaque_order[i] = input_opaque;
        break;
      }
      case HighOp::kReduce: {
        const auto spec = n.ReduceSpec();
        if (!spec || !spec->ordered || spec->groups.empty() || n.shared_cte ||
            spec->groups.size() > n.schema.ColumnCount()) {
          break;
        }
        // Non-streaming ordered reductions unconditionally append OocSortSink
        // (ASC, NULLS FIRST, output-column collation) on slots 0..groups-1.
        // Streaming reductions may use OocStreamGroupAggSource (emitting in
        // input order) or fall back to that same OocSortSink, so propagate
        // only the prefix proven by the input with matching ASC/NULLS FIRST
        // and collation (also guarding against producer rebinding).
        for (size_t gi = 0; gi < spec->groups.size(); ++gi) {
          const Collation col_collation =
              CollationOf(n.schema.GetColumn(gi).GetCollation());
          if (spec->stream_aggregate) {
            if (input.shared_cte) break;
            if (!spec->planner_order_proven) {
              if (gi >= keys.size()) break;
              const auto& expr = spec->groups[gi].expression;
              const auto slot =
                  high_detail::ResolveColumnExprOffset(input.schema, expr);
              const auto& have = keys[gi];
              if (!slot || have.slot != *slot || !have.ascending ||
                  !have.nulls_first.value_or(true) ||
                  have.collation != col_collation ||
                  CollationOf(input.schema.GetColumn(*slot).GetCollation()) !=
                      col_collation ||
                  (CollationOfExpression(expr) == Collation::kCaseInsensitive &&
                   col_collation != Collation::kCaseInsensitive)) {
                break;
              }
            }
          }
          order.push_back({gi, true, true, col_collation});
        }
        if (spec->ordered && !n.shared_cte && !input.shared_cte &&
            order.size() < spec->groups.size()) {
          opaque_order[i] = true;
        }
        break;
      }
      case HighOp::kSet: {
        // Non-UNION-ALL kSet takes OocMergeAppendSource when
        // SortedSetOpLowerable holds, and otherwise falls back to
        // OocSetOpCoordinator followed by OocSortSink(keys) whenever
        // OrderKeys is non-empty. Either path delivers the full OrderKeys
        // order (while retaining SortedSetOpLowerable for merge lowering).
        const auto* set = n.Set();
        if (!set || set->keys.empty() || n.shared_cte) {
          break;
        }
        const auto terms = n.OrderKeys();
        if (set->operation != SetOperationKind::kUnionAll) {
          const bool valid_slots =
              std::ranges::all_of(terms, [&](const HighOrderKey& term) {
                return term.column_slot &&
                       *term.column_slot < n.schema.ColumnCount();
              });
          if (valid_slots) {
            for (const auto& term : terms) {
              order.push_back({*term.column_slot, term.ascending,
                               term.nulls_first, term.collation});
            }
          } else {
            opaque_order[i] = true;
          }
          break;
        }
        // UNION ALL with OrderKeys lowers to serial OocMergeAppendSource.
        // Its min-heap preserves a leading key prefix only when every branch
        // is already ordered by that prefix without order-changing coercion.
        for (size_t ti = 0; ti < terms.size(); ++ti) {
          const auto& term = terms[ti];
          if (!term.column_slot ||
              *term.column_slot >= n.schema.ColumnCount()) {
            break;
          }
          const size_t slot = *term.column_slot;
          const Column& dst = n.schema.GetColumn(slot);
          const auto prefix = terms.first(ti + 1);
          const bool all_ordered =
              std::ranges::all_of(n.inputs, [&](const HighInput& edge) {
                const auto& child = nodes_[edge.producer];
                return !child.shared_cte && slot < child.schema.ColumnCount() &&
                       high_detail::SameSetDomain(child.schema.GetColumn(slot),
                                                  dst) &&
                       ProvidesPrefix(child, prefix);
              });
          if (!all_ordered) break;
          order.push_back(
              {slot, term.ascending, term.nulls_first, term.collation});
        }
        // EmptyPlan / DummyScanPlan branches unconditionally satisfy
        // IsOrderedBy without populating provided_order in AnalyzeOrder.
        if (order.size() < terms.size()) {
          opaque_order[i] = true;
        }
        break;
      }
      default:
        break;
    }
  }
}

namespace {
// Schemas of computed outputs are best-effort: unknown builtins default to
// VARCHAR, a branch expression reports only one of its arms, and a CAST reports
// VARCHAR for STRUCT targets. A declared type is proven only when the output
// traces to a stored column, a literal, or an integer counter.
bool OutputTypeProven(std::span<const LambOp> code, size_t id, size_t slot) {
  for (;;) {
    const LambOp& op = code[id];
    if (slot >= op.schema.ColumnCount()) return false;
    const Column& declared = op.schema.GetColumn(slot);
    const auto literal_type_proven = [&](const Expression& e) {
      if (!e || e->Type() != TypeTag::kConstantValue ||
          ContainsParameterSlot(e))
        return false;
      const Value& v = e->AsConstantValue().GetValue();
      return !v.IsJson() && !v.IsVector() && v.type == declared.Type();
    };
    const auto counter_output = [&](const Expression& e) {
      if (!e || declared.Type() != ValueType::kInt64) return false;
      if (e->Type() == TypeTag::kAggregateExp)
        return e->AsAggregateExpression().GetType() ==
                   AggregationType::kCount &&
               e->AsAggregateExpression().GetPartialMode() ==
                   PartialAggMode::kNone;
      if (e->Type() != TypeTag::kWindowFunctionExp) return false;
      const auto& fn = e->AsWindowFunctionCallExpression().function;
      return fn == "ROW_NUMBER" || fn == "RANK" || fn == "DENSE_RANK" ||
             fn == "COUNT";
    };
    std::optional<std::pair<size_t, size_t>> next;
    switch (op.op) {
      case HighOp::kScan:
      case HighOp::kIndexScan:
      case HighOp::kIndexOnlyScan:
      case HighOp::kBitmapScan:
      case HighOp::kMultiIndexCoveringScan: {
        const auto scan = op.Scan();
        if (!scan || !scan->table || scan->vector_search) return false;
        if (scan->select.empty()) return true;
        if (scan->select.size() != op.schema.ColumnCount()) return false;
        const auto& e = scan->select[slot].expression;
        if (!e || e->Type() != TypeTag::kColumnValue) {
          return literal_type_proven(e);
        }
        // One table, so the bare name identifies the stored column.
        const auto& stored = scan->table->GetSchema();
        const auto from = high_detail::ResolveColumnOffset(
            stored, ColumnName("", e->AsColumnValue().GetColumnName().name));
        return from && stored.GetColumn(*from).Type() == declared.Type();
      }
      case HighOp::kFilter:
      case HighOp::kAlias:
      case HighOp::kSlice:
      case HighOp::kOrder:
      case HighOp::kIncrementalSort:
      case HighOp::kTopN:
      case HighOp::kDistinct:
      case HighOp::kUniqueAdjacent:
        if (code[op.inputs[0].producer].schema.ColumnCount() !=
            op.schema.ColumnCount())
          return false;
        next.emplace(op.inputs[0].producer, slot);
        break;
      case HighOp::kMap: {
        const size_t source = op.inputs[0].producer;
        const auto from = MapInputSlot(op, code[source].schema, slot);
        if (!from) {
          return slot < op.columns.size() &&
                 literal_type_proven(op.columns[slot].expression);
        }
        next.emplace(source, *from);
        break;
      }
      case HighOp::kWindow: {
        const size_t source = op.inputs[0].producer;
        const size_t width = code[source].schema.ColumnCount();
        if (slot >= width) {
          const auto* window = op.Window();
          return window && window->spec &&
                 slot - width < window->spec->outputs.size() &&
                 counter_output(window->spec->outputs[slot - width].expression);
        }
        next.emplace(source, slot);
        break;
      }
      case HighOp::kReduce: {
        const auto spec = op.ReduceSpec();
        const auto reduction = op.Reduction();
        if (!spec || (reduction && !reduction->finalizers.empty()) ||
            spec->groups.size() + spec->outputs.size() !=
                op.schema.ColumnCount())
          return false;
        const bool group = slot < spec->groups.size();
        Expression source =
            group ? spec->groups[slot].expression
                  : spec->outputs[slot - spec->groups.size()].expression;
        if (!group) {
          if (counter_output(source)) return true;
          if (!source || source->Type() != TypeTag::kAggregateExp) return false;
          const auto& agg = source->AsAggregateExpression();
          const auto type = agg.GetType();
          if (agg.GetPartialMode() != PartialAggMode::kNone ||
              (type != AggregationType::kMin && type != AggregationType::kMax &&
               type != AggregationType::kAnyValue))
            return false;
          source = agg.Child();  // These return one of their inputs.
        }
        const auto from = high_detail::ResolveColumnExprOffset(
            code[op.inputs[0].producer].schema, source);
        if (!from) return literal_type_proven(source);
        next.emplace(op.inputs[0].producer, *from);
        break;
      }
      case HighOp::kJoin:
      case HighOp::kMergeJoin:
      case HighOp::kBandJoin: {
        if (op.inputs.size() != 2) return false;
        const size_t left = op.inputs[0].producer;
        const size_t right = op.inputs[1].producer;
        const size_t left_width = code[left].schema.ColumnCount();
        if (slot < left_width) {
          next.emplace(left, slot);
        } else if (op.schema.ColumnCount() ==
                   left_width + code[right].schema.ColumnCount()) {
          next.emplace(right, slot - left_width);
        } else {
          return false;
        }
        // Positional only when the output really is a concatenation.
        if (code[next->first].schema.GetColumn(next->second).Name() !=
            declared.Name())
          return false;
        break;
      }
      default:
        return false;
    }
    if (next->second >= code[next->first].schema.ColumnCount() ||
        code[next->first].schema.GetColumn(next->second).Type() !=
            declared.Type())
      return false;
    std::tie(id, slot) = *next;
  }
}

// The producer's schema with every unproven output type reset to unknown.
Schema ProvenTypeSchema(std::span<const LambOp> code, size_t id) {
  const Schema& schema = code[id].schema;
  std::vector<Column> columns;
  columns.reserve(schema.ColumnCount());
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    columns.push_back(schema.GetColumn(i));
    if (!OutputTypeProven(code, id, i))
      columns.back().SetType(ValueType::kNull);
  }
  return {schema.Name(), std::move(columns)};
}
}  // namespace

void HighProgram::DiscardStatementHints() {
  for (auto& node : nodes_) {
    if (auto* window = node.Window(); window && window->ranking_limit &&
                                      window->ranking_limit->from_consumer) {
      window->ranking_limit.reset();
    }
    node.vector_range.reset();
  }
}

// A consumer may constrain only producers on a private chain. A shared CTE
// can have readers in another lexical region even with one local use.
void HighProgram::PlanConsumerHints(const LambEditor& edit) {
  using namespace high_detail;
  DiscardStatementHints();
  // Preserve pre-imported (`!from_consumer`) ranking limits only when the
  // window sits on a private single-user chain and still passes `Supports`.
  for (size_t i = 0; i < nodes_.size(); ++i) {
    if (auto* window = nodes_[i].Window(); window && window->ranking_limit) {
      if (edit.Users(i).size() != 1 || nodes_[i].shared_cte || !window->spec) {
        window->ranking_limit.reset();
        continue;
      }
      const Schema proven =
          ProvenTypeSchema(nodes_, nodes_[i].inputs.front().producer);
      if (!HighRankingLimit::Supports(window->spec->outputs,
                                      window->ranking_limit->slot,
                                      window->ranking_limit->limit, &proven)) {
        window->ranking_limit.reset();
      }
    }
  }
  for (const auto& n : nodes_) {
    if (n.op != HighOp::kFilter && n.op != HighOp::kTopN) continue;
    if (n.op == HighOp::kFilter && (!n.predicate || n.predicate_enforced ||
                                    (edit.binding_ == LambBinding::kReusable &&
                                     ContainsParameterSlot(n.predicate))))
      continue;
    size_t id = n.inputs.front().producer;
    std::vector<const LambOp*> maps;
    // Pruning skips every output of intervening maps. Non-key expressions
    // must be discardable. The key itself still needs an ordinal tracing
    // all the way to the group, checked separately below.
    auto canTraceMap = [&](const LambOp& map) {
      if (!map.projection.empty()) return true;
      return n.op == HighOp::kTopN &&
             TotalMap(map, nodes_[map.inputs.front().producer].schema);
    };
    while (edit.Users(id).size() == 1 && !nodes_[id].shared_cte) {
      const auto& step = nodes_[id];
      if (step.op == HighOp::kMap && canTraceMap(step))
        maps.push_back(&step);
      else if (step.op != HighOp::kAlias)
        break;
      id = step.inputs.front().producer;
    }
    auto& target = nodes_[id];
    if (edit.Users(id).size() != 1 || target.shared_cte) continue;
    const auto& input = nodes_[n.inputs.front().producer].schema;
    auto trace = [&](std::optional<size_t> slot) -> std::optional<size_t> {
      if (!slot) return {};
      for (const auto* map : maps) {
        slot = MapInputSlot(*map, nodes_[map->inputs.front().producer].schema,
                            *slot);
        if (!slot) return {};
      }
      if (*slot >= target.schema.ColumnCount()) return {};
      return slot;
    };

    if (n.op == HighOp::kTopN) {
      const auto reduce = target.Reduction();
      if (!reduce || n.TopN()->with_ties || n.OrderKeys().empty() ||
          reduce->spec->ordered || reduce->spec->having ||
          reduce->spec->groups.empty() || !reduce->finalizers.empty() ||
          reduce->spec->groups.size() + reduce->spec->outputs.size() !=
              target.schema.ColumnCount())
        continue;
      auto hint = std::make_shared<HighTopKHint>();
      hint->keep_count = SaturatingAdd(n.TopN()->limit, n.TopN()->offset);
      for (const auto& key : n.OrderKeys()) {
        const auto slot = trace(key.column_slot);
        if (!slot) break;
        hint->keys.push_back({*slot, key.ascending,
                              key.nulls_first.value_or(key.ascending),
                              key.collation});
      }
      if (hint->keys.size() == n.OrderKeys().size()) {
        auto local = std::make_shared<LambReduction>(*reduce);
        local->topk_hint = std::move(hint);
        target.Stage()->attrs = std::move(local);
      }
      continue;
    }
    if (target.op == HighOp::kWindow) {
      const auto width = nodes_[target.inputs[0].producer].schema.ColumnCount();
      const Schema proven = ProvenTypeSchema(nodes_, target.inputs[0].producer);
      std::optional<HighRankingLimit> best_limit;
      const auto conjuncts = SplitConjuncts(n.predicate);
      for (size_t ci = 0; ci < conjuncts.size(); ++ci) {
        const Expression& conj = conjuncts[ci];
        if (conj && conj->Type() == TypeTag::kBinaryExp) {
          const auto& bin = conj->AsBinaryExpression();
          const bool flipped =
              bin.Left() && bin.Left()->Type() == TypeTag::kConstantValue;
          const auto& literal = flipped ? bin.Left() : bin.Right();
          if (literal && literal->Type() == TypeTag::kConstantValue) {
            const auto& v = literal->AsConstantValue().GetValue();
            using Op = BinaryOperation;
            const auto op = bin.Op();
            const bool strict =
                op == (flipped ? Op::kGreaterThan : Op::kLessThan);
            const bool cmp_ok =
                strict || op == Op::kEquals ||
                op == (flipped ? Op::kGreaterThanEquals : Op::kLessThanEquals);
            if (cmp_ok && v.type == ValueType::kInt64 && !v.IsUnsigned() &&
                !v.IsNull()) {
              auto slot = trace(ResolveColumnExprOffset(
                  input, flipped ? bin.Right() : bin.Left()));
              const auto bound = v.value.int_value;
              const auto cap =
                  bound <= 0 ? 0 : static_cast<size_t>(bound) - size_t(strict);
              if (slot && *slot >= width &&
                  HighRankingLimit::Supports(target.Window()->spec->outputs,
                                             *slot - width, cap, &proven)) {
                if (!best_limit || cap < best_limit->limit) {
                  best_limit = HighRankingLimit{*slot - width, cap};
                }
              }
            }
          }
        }
        // Only inspect later conjuncts if this conjunct cannot throw (so
        // skipping rows with rank > cap cannot suppress an earlier error).
        if (!SafeToReduceEvaluationCountWithSchema(conj, input)) {
          break;
        }
      }
      if (best_limit) {
        best_limit->from_consumer = true;
        auto& cur = target.Window()->ranking_limit;
        if (!cur || cur->from_consumer) {
          if (!cur || best_limit->limit < cur->limit) cur = *best_limit;
        } else if (cur->slot == best_limit->slot &&
                   best_limit->limit < cur->limit) {
          cur->limit = best_limit->limit;
        }
      }
      continue;
    }
    if (target.op != HighOp::kScan || !maps.empty() || !target.Scan() ||
        !target.Scan()->table || target.Scan()->lock_rows ||
        target.Scan()->max_rows != kMaxSizeT ||
        platform::EnvTruthy("TINYLAMB_DISABLE_SPLIT_VECTOR_SCAN") ||
        ContainsVolatileCall(n.predicate))
      continue;
    CosineRangeFilter range;
    if (!TryExtractCosineRangeFilter(n.predicate, input, &range)) continue;
    if (const auto& projection = target.Scan()->projection;
        projection && range.schema_col >= projection->size())
      continue;
    target.vector_range = std::make_shared<CosineRangeFilter>(std::move(range));
  }
}

void HighProgram::AnalyzeLiveness() {
  passes_.live_slots = 0;
  for (auto& n : nodes_) {
    n.projection.clear();
    std::ranges::fill(n.live, uint8_t{0});
    for (auto& e : n.inputs) std::ranges::fill(e.required, uint8_t{0});
  }
  auto& live_out = nodes_[output_.producer].live;
  All(live_out);
  output_.required = live_out;
  // A call returns a relation. Its caller may inspect arity and every field.
  for (const auto& n : nodes_)
    for (const auto& r : n.regions)
      if (r.error.ok()) All(nodes_[r.root].live);
  // Postorder IDs guarantee every consumer has contributed before a shared
  // producer is visited, including uses on different branches of the DAG.
  for (auto it = nodes_.rbegin(); it != nodes_.rend(); ++it) {
    Propagate(*it);
    passes_.live_slots += LambColumnDemand::Count(it->live);
    for (auto& edge : it->inputs) {
      auto& live = nodes_[edge.producer].live;
      for (size_t i = 0; i < live.size(); ++i) {
        live[i] |= edge.required[i];
      }
    }
  }
}

Status HighProgram::BindOperands(LambOp& n) {
  const auto& input = n.inputs.empty() || n.op == HighOp::kSet
                          ? n.schema
                          : nodes_[n.inputs[0].producer].schema;
  n.VisitOrderKeys([&](HighOrderKey& term) {
    if (!term.column_slot)
      term.column_slot =
          high_detail::ResolveColumnExprOffset(input, term.expression);
  });
  if (HasJoinKeys(n)) {
    for (size_t i = 0; i < 2; ++i) {
      auto& edge = n.inputs[i];
      if (!high_detail::ResolveKeyOffsets(
              nodes_[edge.producer].schema,
              i == 0 ? n.Join()->left_keys : n.Join()->right_keys, &edge.keys))
        return StatusError(StatusCode::kInvalidArgument,
                           "unbound join key on input " + std::to_string(i));
    }
  }
  return Status::kSuccess;
}

void HighProgram::Propagate(LambOp& node) {
  if (node.inputs.empty()) return;

  auto& in = node.inputs.front().required;
  const Schema& schema = nodes_[node.inputs.front().producer].schema;
  auto read_all = [&](const auto& expressions) {
    for (const auto& e : expressions) Read(in, schema, e.expression, node);
  };
  switch (node.op) {
    case HighOp::kMap: {
      const auto& cols = node.columns;
      // A total ordinal mapping also preserves the exact observation mask.
      // For a mixed map keep all potentially observable evaluations.
      for (const auto& col : cols) {
        const auto& e = col.expression;
        if (!e || e->Type() != TypeTag::kColumnValue) break;
        const int i = schema.Offset(e->AsColumnValue().GetColumnName());
        if (i < 0 || std::cmp_greater_equal(i, in.size())) break;
        node.projection.push_back(static_cast<size_t>(i));
      }
      if (node.projection.size() != cols.size() ||
          cols.size() != node.live.size()) {
        node.projection.clear();
        for (size_t i = 0; i < cols.size(); ++i) {
          if (!node.RetainMapOutput(i, schema)) continue;
          const auto& e = cols[i].expression;
          if (auto slot = high_detail::ResolveColumnExprOffset(schema, e);
              slot && *slot < in.size() && i < node.live.size() &&
              node.live[i] && node.regions.empty()) {
            in[*slot] |= node.live[i];
          } else {
            Read(in, schema, e, node);
          }
        }
      } else {
        for (size_t i = 0; i < cols.size(); ++i)
          in[node.projection[i]] |= node.live[i];
      }
      return;
    }
    case HighOp::kWindow: {
      if (node.live.size() < in.size()) break;
      std::copy_n(node.live.begin(), in.size(), in.begin());
      read_all(node.Window()->spec->outputs);
      return;
    }
    case HighOp::kSet:
      if (!CanForwardConcatDemand(node, nodes_) ||
          std::ranges::any_of(node.inputs, [&](const auto& edge) {
            return edge.required.size() != node.live.size();
          }))
        break;
      for (auto& edge : node.inputs) edge.required = node.live;
      return;
    case HighOp::kReduce: {
      const auto& spec = *node.ReduceSpec();
      read_all(spec.groups);
      read_all(spec.outputs);
      if (spec.having) {
        All(in);
      } else if (!in.empty() &&
                 std::ranges::none_of(in, [](uint8_t v) { return v; })) {
        // A column-free reduction needs only the row domain. DataChunk
        // currently requires one physical column to carry it.
        // Prefer an existing slot so a discarded expression does not
        // become live solely because it happens to be first.
        size_t carrier = 0;
        const auto& src = nodes_[node.inputs.front().producer];
        if (src.op == HighOp::kMap && src.inputs.size() == 1) {
          const auto& input = nodes_[src.inputs.front().producer].schema;
          for (size_t i = 0; i < in.size(); ++i) {
            if (MapInputSlot(src, input, i)) {
              carrier = i;
              break;
            }
          }
        }
        in[carrier] = LambColumnDemand::kExistence;
      }
      return;
    }
    case HighOp::kJoin: {
      auto mark_guard_srcs = [&](size_t side, std::vector<uint8_t>& req_mask) {
        const Schema& side_sc = nodes_[node.inputs[side].producer].schema;
        for (const auto& g : node.Join()->safe_key_guards) {
          if ((side == 0) != g.on_left) continue;
          for (const ColumnName& cn : g.src_cols) {
            if (const auto off = high_detail::ResolveColumnOffset(side_sc, cn);
                off && *off < req_mask.size()) {
              req_mask[*off] |= LambColumnDemand::kValue;
            }
          }
        }
      };
      if (node.HasHashBuild() && node.Join()->OutputsLeftOnly()) {
        const auto& right = node.inputs[1];
        if (node.predicate || !node.regions.empty() ||
            node.live.size() != in.size() ||
            node.inputs.front().keys.size() != right.keys.size())
          break;
        // The left input retains its positional ABI regardless of build
        // direction. The right contributes only existence and NULL evidence.
        All(in);
        for (auto key : right.keys)
          node.inputs[1].required[key] |= LambColumnDemand::kValue;
        mark_guard_srcs(1, node.inputs[1].required);
        return;
      }
      if (node.inputs.size() != 2 ||
          (node.Join()->kind != JoinKind::kInner &&
           node.Join()->kind != JoinKind::kLeftOuter &&
           node.Join()->kind != JoinKind::kRightOuter &&
           node.Join()->kind != JoinKind::kFullOuter))
        break;
      auto& right = node.inputs[1].required;
      if (node.live.size() != in.size() + right.size()) break;
      if (node.predicate) {
        // Keyed joins may evaluate the residual on a separately bound
        // schema. The nested loop binds its predicate on the two streams.
        if (!node.Join() || node.Join()->lookup ||
            !node.Join()->left_keys.empty() ||
            !node.Join()->right_keys.empty() || !node.regions.empty())
          break;
        auto needed = node.live;
        Read(needed, schema + nodes_[node.inputs[1].producer].schema,
             node.predicate, node);
        std::copy_n(needed.begin(), in.size(), in.begin());
        std::copy_n(needed.begin() + static_cast<ptrdiff_t>(in.size()),
                    right.size(), right.begin());
        return;
      }
      std::copy_n(node.live.begin(), in.size(), in.begin());
      std::copy_n(node.live.begin() + static_cast<ptrdiff_t>(in.size()),
                  right.size(), right.begin());
      for (auto& edge : node.inputs)
        for (auto key : edge.keys)
          edge.required[key] |= LambColumnDemand::kValue;
      mark_guard_srcs(0, in);
      mark_guard_srcs(1, right);
      return;
    }
    case HighOp::kFilter:
    case HighOp::kAlias:
    case HighOp::kSlice:
    case HighOp::kSample:
    case HighOp::kOrder:
    case HighOp::kIncrementalSort:
    case HighOp::kTopN:
      if (node.live.size() != in.size()) break;
      in = node.live;
      Read(in, schema, node.predicate, node);
      for (auto terms : {node.OrderKeys(), node.SuffixKeys()})
        for (const auto& term : terms) {
          if (term.column_slot)
            in[*term.column_slot] |= LambColumnDemand::kValue;
          else
            Read(in, schema, term.expression, node);
        }
      return;
    default:
      break;
  }
  // Opaque or multiplicity-sensitive boundary, e.g. DISTINCT and set ops.
  for (auto& edge : node.inputs) All(edge.required);
}

Status HighProgram::AppendRegion(size_t caller, Region region,
                                 HighProgram body) {
  RETURN_IF_FAIL(body.GetStatus());
  if (!region.statement || caller >= nodes_.size() || body.nodes_.empty() ||
      body.nodes_.front().op == HighOp::kCommand)
    return Status::kInvalidArgument;
  for (auto slot : region.captures)
    if (slot >= region.outer.ColumnCount()) return Status::kInvalidArgument;
  region.caller = caller;
  region.begin = nodes_.size();
  region.root = region.begin + body.output_.producer;
  const size_t region_base = region_count_;
  region_count_ += body.region_count_;
  uint32_t chain_base = static_cast<uint32_t>(passes_.partition_chains);
  for (const auto& existing : nodes_) {
    if (existing.partition_chain) {
      chain_base =
          std::max(chain_base, existing.partition_chain->chain_id + 1U);
    }
  }
  for (auto& fact : body.cardinality_) {
    if (fact.snapshot_source) fact.snapshot_source->producer += region.begin;
  }
  cardinality_.insert(cardinality_.end(), body.cardinality_.begin(),
                      body.cardinality_.end());
  for (auto& n : body.nodes_) {
    n.origin.region += region_base;
    if (n.partition_chain) n.partition_chain->chain_id += chain_base;
    if (n.Stage()) n.Stage()->domain.producer += region.begin;
    for (auto& edge : n.inputs) edge.producer += region.begin;
    if (auto prior = n.Reduction(); prior && !prior->transitions.empty()) {
      auto local = std::make_shared<LambReduction>(*prior);
      for (auto& t : local->transitions) t.state.producer += region.begin;
      n.Stage()->attrs = std::move(local);
    }
    if (auto* feedback = std::get_if<LambFeedback>(&n.attrs))
      feedback->loop += region.begin;
    for (auto& call : n.regions) {
      call.caller += region.begin;
      if (!call.error.ok()) continue;
      call.begin += region.begin;
      call.root += region.begin;
    }
    nodes_.push_back(std::move(n));
  }
  passes_.uses += body.passes_.uses;
  passes_.reanalyzed += body.passes_.reanalyzed;
  passes_.rewritten_filters += body.passes_.rewritten_filters;
  passes_.bounded_sorts += body.passes_.bounded_sorts;
  passes_.live_slots += body.passes_.live_slots;
  passes_.removed_identity_maps += body.passes_.removed_identity_maps;
  passes_.folded_empty += body.passes_.folded_empty;
  passes_.stage_opt_regions += body.passes_.stage_opt_regions;
  passes_.stage_opt_fused_spans += body.passes_.stage_opt_fused_spans;
  passes_.stage_opt_fanout_groups += body.passes_.stage_opt_fanout_groups;
  passes_.stage_opt_fanout_branches += body.passes_.stage_opt_fanout_branches;
  passes_.stage_opt_unchecked += body.passes_.stage_opt_unchecked;
  passes_.stage_opt_in_range += body.passes_.stage_opt_in_range;
  passes_.partition_chains += body.passes_.partition_chains;
  nodes_[caller].regions.push_back(std::move(region));
  BindPartitionChains();
  return Status::kSuccess;
}

std::string HighProgram::Explain() const {
  if (!Valid()) return status_.GetMessage() + "\n";
  std::ostringstream out;
  for (size_t i = 0; i < nodes_.size(); ++i) {
    const auto& n = nodes_[i];
    out << "HighIR %" << i << " live=" << LambColumnDemand::Count(n.live) << "/"
        << n.live.size();
    for (const auto& e : n.inputs) {
      out << " %" << e.producer << "[";
      bool first = true;
      for (size_t j = 0; j < e.required.size(); ++j)
        if (e.required[j]) {
          if (!first) out << ",";
          out << j;
          const auto demand = e.required[j];
          if (demand & LambColumnDemand::kExistence) out << "+rows";
          if (demand & LambColumnDemand::kNull) out << "+null";
          if (demand & LambColumnDemand::kByteLength) out << "+bytes";
          if ((demand & LambColumnDemand::kValue) &&
              demand != LambColumnDemand::kValue)
            out << "+value";
          first = false;
        }
      out << "]";
    }
    out << " op=" << OpName(n.op);
    if (const auto* top = n.TopN(); top && top->demand)
      out << " demand=" << top->limit;
    if (auto repeat = n.Repeat())
      out << " repeat(rows=%" << repeat->rows.producer << ",matches=%"
          << repeat->matches.producer << ")";
    if (auto reduce = n.Reduction(); reduce && reduce->bindings) {
      const auto& input = n.inputs.front();
      out << " rows=%" << input.Rows().producer << " multiplicity=%"
          << input.Multiplicity().producer;
      switch (reduce->bindings->use) {
        case HighMultiplicity::Use::kRuns:
          out << " accepts=representatives";
          break;
        case HighMultiplicity::Use::kEvaluatedRuns:
          out << " accepts=evaluated_runs";
          break;
        case HighMultiplicity::Use::kOrdered:
          out << " accepts=ordered";
          break;
      }
      if (!reduce->key_stages.empty())
        out << " lamb_agg_key_candidates=" << reduce->key_stages.size();
      if (!reduce->child_stages.empty()) {
        out << " lamb_agg_exprs=" << reduce->child_stages.size();
        std::vector<const LambScalar*> projs;
        std::vector<size_t> in_cols;
        projs.reserve(reduce->child_stages.size());
        for (const auto& cs : reduce->child_stages) {
          projs.push_back(&cs.program);
          for (const size_t c : cs.inputs)
            if (std::ranges::find(in_cols, c) == in_cols.end())
              in_cols.push_back(c);
        }
        out << " " << StageProgram::Build(nullptr, projs, in_cols).Explain();
      }
      for (const auto& t : reduce->transitions)
        out << " state=%" << t.state.producer << "." << t.state.result;
    }
    if (n.HasHashBuild()) {
      const LambHashBuild build{i};
      out << " state=%" << i << "." << build.State().result;
    }
    if (n.singleton_identity) out << " singleton_identity";
    if (auto done = n.Completion(i)) {
      auto ready = LambValue::ReadyAfter(done);
      out << " ready=%" << ready->producer << "." << ready->result << " done=%"
          << done->producer << "." << done->result;
    }
    if (auto map = n.ProjectionStage(); map && map->masked_call)
      out << " masked_call=%" << i << ".1";
    if (auto map = n.ProjectionStage(); map && map->HasFusedFilter()) {
      const size_t raw_src = n.inputs.front().producer;
      const size_t fused_src = SkipTransparentFusionProducers(
          nodes_, raw_src, nodes_[raw_src].schema.ColumnCount());
      out << " select_project=%" << fused_src << ".1";
    }
    bool floating = false;
    auto describe_domain = [&](const LambScalar& program) {
      const auto meta = program.Analyze();
      size_t row = 0, query = 0, guarded = 0;
      for (const auto& inst : meta) {
        row += inst.safe_scope == FreqScopeTag::kRow;
        query += inst.safe_scope == FreqScopeTag::kQuery;
        guarded += inst.mask_id != LambScalar::kRootMask;
      }
      out << " scalar_scope(static=" << meta.size() - row - query
          << ",query=" << query << ",row=" << row << ",guarded=" << guarded
          << ",meta_bytes=" << meta.capacity() * sizeof(LambScalar::InstMeta)
          << ")";
    };
    auto scalar = [&](const auto& item, bool predicate, size_t slot,
                      size_t root) {
      floating |= std::ranges::any_of(item.program.code, [](const auto& inst) {
        return inst.type == ValueType::kDouble;
      });
      const auto result = item.program.code[root].type;
      out << (predicate ? " select_" : " project_")
          << (result == ValueType::kDouble    ? "f64"
              : result == ValueType::kVarChar ? "string"
              : result == ValueType::kBytes   ? "bytes"
                                              : "i64")
          << "=%" << i << "." << slot + 1;
      if (!item.inputs.empty()) out << " column=" << item.inputs.front();
      if (item.program.outputs.empty()) {
        out << " instructions=" << item.program.code.size();
        describe_domain(item.program);
      } else
        out << " root=" << root;
    };
    if (auto map = n.ProjectionStage()) {
      if (!map->result_slots.empty()) {
        const auto& dag = map->items.front();
        out << " dag_instructions=" << dag.program.code.size();
        describe_domain(dag.program);
        for (size_t j = 0; j < map->OutputCount(); ++j)
          scalar(dag, false, map->OutputSlot(j), dag.program.outputs[j]);
      } else {
        for (const auto& item : map->items)
          scalar(item, false, item.output, item.program.code.size() - 1);
      }
    }
    if (auto filter = n.FilterStage()) {
      const auto& item = *filter->predicate;
      scalar(item, true, item.output, item.program.code.size() - 1);
    }
    if (n.Stage()) out << " domain=%" << n.Stage()->domain.producer;
    if (n.FilterStage() ||
        (n.ProjectionStage() && !n.ProjectionStage()->items.empty()))
      out << (floating ? " guard=flat_numeric" : " guard=flat_i64");
    if (auto filter = n.FilterStage();
        filter && !filter->stage_program.ops.empty()) {
      out << " " << filter->stage_program.Explain();
      if (!filter->stage_program.regions.empty())
        out << " " << filter->stage_program.ExplainRegions();
    }
    if (auto map = n.ProjectionStage();
        map && !map->stage_program.ops.empty()) {
      out << " " << map->stage_program.Explain();
      if (!map->stage_program.regions.empty())
        out << " " << map->stage_program.ExplainRegions();
    }
    if (n.op == HighOp::kPublishedInput) out << " ready=%" << i << ".1";
    if (n.Command()) {
      out << " " << StatementTypeName(n.Command()->opcode);
      if (n.Command()->mode == HighCommand::Mode::kReplay) out << " replay";
      if (n.Command()->mode == HighCommand::Mode::kExplain) out << " explain";
    }
    if (n.Feedback()) out << " feedback=%" << n.Feedback()->loop;
    for (const auto& region : n.regions) {
      if (!region.error.ok()) {
        out << " deferred_error";
        continue;
      }
      out << (region.kind == Region::Kind::kAnchor ? " anchor=%"
              : region.kind == Region::Kind::kStep ? " step=%"
                                                   : " call=%")
          << region.root;
      if (!region.captures.empty()) {
        out << " capture=[";
        for (size_t j = 0; j < region.captures.size(); ++j) {
          if (j) out << ",";
          out << region.captures[j];
        }
        out << "]";
      }
    }
    const auto& estimate = cardinality_[i];
    out << " origin=" << n.origin.region << "." << n.origin.operation;
    if (n.reduced_filter && n.reduced_filter->contradiction)
      out << " R3=contradiction";
    else if (n.reduced_filter)
      out << (n.predicate ? " filter_residual R3=partial"
                          : " filter_redundant R3=removed");
    else if (n.op == HighOp::kFilter && n.predicate && !n.predicate_enforced)
      out << (n.unproven_conjunct ? " R3=unproven" : " R3=no_duplicate");
    if (const auto* top = n.TopN(); top && top->demand) out << " R7b=bounded";
    if (n.prefix_stop != LambOp::PrefixStop::kNone) {
      static constexpr const char* reasons[] = {
          "",         "shared",   "region",     "zero",
          "overflow", "no_keys",  "ties",       "already_bounded",
          "width",    "residual", "unsafe_map", "barrier"};
      const auto reason = static_cast<size_t>(n.prefix_stop);
      out << " R7b=stop("
          << (reason < std::size(reasons) ? reasons[reason] : "unknown") << ")";
    }
    out << " rows_est=";
    if (estimate.rows)
      out << *estimate.rows;
    else
      out << "unknown";
    if (!n.provided_order.empty()) {
      out << " order=[";
      for (const auto& key : n.provided_order) {
        if (&key != &n.provided_order.front()) out << ",";
        out << key.slot << (key.ascending ? "+" : "-");
      }
      out << "]";
    }
    if (auto* window = n.Window(); window && window->ranking_limit)
      out << " ranking_limit(slot=" << window->ranking_limit->slot
          << ",limit=" << window->ranking_limit->limit << ")";
    if (auto r = n.Reduction(); r && r->topk_hint)
      out << " topk_keep=" << r->topk_hint->keep_count;
    if (n.partition_chain)
      out << " l12_chain=" << n.partition_chain->chain_id << "["
          << n.partition_chain->stage_index << "/"
          << n.partition_chain->chain_length
          << "](keys=" << n.partition_chain->spec.keys.size() << ")";
    if (n.vector_range)
      out << " vector_range_slot=" << n.vector_range->schema_col;
    if (!n.downgrade.empty()) out << " downgrade=" << n.downgrade;
    if (n.working_set_bytes)
      out << " working_set_bytes=" << n.working_set_bytes;
    if (estimate.upper_bound) out << " rows_max=" << *estimate.upper_bound;
    if (estimate.access_rows) out << " access_rows=" << *estimate.access_rows;
    switch (estimate.basis) {
      case LambCardinality::Basis::kExact:
        out << " basis=exact";
        break;
      case LambCardinality::Basis::kDerived:
        out << " basis=derived";
        break;
      case LambCardinality::Basis::kStatistics:
        out << " basis=statistics";
        break;
      case LambCardinality::Basis::kUnknown:
        break;
    }
    out << "\n";
  }
  if (!nodes_.empty()) {
    out << "LambIR revision=" << passes_.revision << " uses=" << passes_.uses
        << " filter_facts redundant_filter(rewritten="
        << passes_.rewritten_filters
        << ") bounded_sort(rewritten=" << passes_.bounded_sorts
        << ") liveness(live_slots=" << passes_.live_slots
        << ") rows_reanalyzed=" << passes_.reanalyzed;
    if (passes_.removed_identity_maps)
      out << " identity_map(removed=" << passes_.removed_identity_maps << ")";
    if (passes_.folded_empty)
      out << " empty_fold(rewritten=" << passes_.folded_empty << ")";
    if (passes_.stage_opt_regions || passes_.stage_opt_fused_spans ||
        passes_.stage_opt_fanout_groups) {
      out << " stage_opt(regions=" << passes_.stage_opt_regions
          << ",fused=" << passes_.stage_opt_fused_spans;
      if (passes_.stage_opt_fanout_groups)
        out << ",fanout=" << passes_.stage_opt_fanout_groups << "/"
            << passes_.stage_opt_fanout_branches;
      out << ",unchecked=" << passes_.stage_opt_unchecked
          << ",in_range=" << passes_.stage_opt_in_range << ")";
    }
    out << "\n";
    const std::pair<const char*, size_t> fired[] = {
        {"R1", passes_.removed_identity_maps},
        {"R2", passes_.elided_const_cols},
        {"R3", passes_.rewritten_filters},
        {"R4a", passes_.folded_empty},
        {"R5", passes_.unique_adjacent},
        {"R7b", passes_.bounded_sorts},
        {"R11", passes_.disjunctive_masks},
    };
    bool any_fired = false;
    for (const auto& [name, cnt] : fired) {
      if (cnt == 0) continue;
      out << (any_fired ? "," : "Rules fired: ") << "lamb:" << name << "="
          << cnt;
      any_fired = true;
    }
    if (any_fired) out << "\n";
  }
  return out.str();
}
}  // namespace tinylamb
