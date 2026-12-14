/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "common/string_util.hpp"
#include "executor/detail/fused_grouped_join_internal.hpp"
#include "executor/detail/planning_columnar_keys.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"

namespace tinylamb::relational_detail {
namespace {

bool IsSignedNumber(ValueType t, bool is_unsigned) {
  return !is_unsigned && (t == ValueType::kDouble || t == ValueType::kInt64);
}

bool IsZeroNumber(const Value& v) {
  return !v.IsNull() && !v.IsUnsigned() &&
         ((v.type == ValueType::kDouble && v.value.double_value == 0.0) ||
          (v.type == ValueType::kInt64 && v.value.int_value == 0));
}

std::optional<size_t> ColumnSlot(const Schema& schema, const Expression& expr) {
  return (expr && expr->Type() == TypeTag::kColumnValue)
             ? LocalColumnOffset(schema, expr->AsColumnValue().GetColumnName())
             : std::nullopt;
}

std::optional<double> MatchOneMinusPrefix(const BytecodeProgram& program,
                                          size_t exact_size) {
  const auto& insts = program.Instructions();
  if (insts.size() != exact_size ||
      insts[0].opcode != BytecodeOp::kLoadColumn ||
      insts[1].opcode != BytecodeOp::kLoadConstant ||
      insts[2].opcode != BytecodeOp::kLoadColumn ||
      insts[3].opcode != BytecodeOp::kBinaryDouble ||
      insts[3].binary != BinaryOperation::kSubtract ||
      insts[4].opcode != BytecodeOp::kBinaryDouble ||
      insts[4].binary != BinaryOperation::kMultiply) {
    return std::nullopt;
  }
  const Value& k = program.Constants()[insts[1].operand];
  if (k.IsNull() || !IsSignedNumber(k.type, k.IsUnsigned())) {
    return std::nullopt;
  }
  return k.type == ValueType::kDouble ? k.value.double_value
                                      : static_cast<double>(k.value.int_value);
}

bool IsDoubleArithBytecode(const BytecodeProgram& prog, const Schema& schema) {
  if (prog.ResultType() != ValueType::kDouble) {
    return false;
  }
  size_t depth = 0;
  for (const BytecodeInstruction& inst : prog.Instructions()) {
    bool ok = false;
    if (inst.opcode == BytecodeOp::kLoadColumn &&
        inst.operand < schema.ColumnCount()) {
      const Column& c = schema.GetColumn(inst.operand);
      ok = IsSignedNumber(c.Type(), c.IsUnsigned());
      ++depth;
    } else if (inst.opcode == BytecodeOp::kLoadConstant &&
               inst.operand < prog.Constants().size()) {
      const Value& v = prog.Constants()[inst.operand];
      ok = !v.IsNull() && IsSignedNumber(v.type, v.IsUnsigned());
      ++depth;
    } else if (depth >= 2 && ((inst.opcode == BytecodeOp::kBinaryDouble &&
                               (inst.binary == BinaryOperation::kAdd ||
                                inst.binary == BinaryOperation::kSubtract ||
                                inst.binary == BinaryOperation::kMultiply ||
                                inst.binary == BinaryOperation::kDivide)) ||
                              (inst.opcode == BytecodeOp::kBinaryInt64 &&
                               inst.binary == BinaryOperation::kDivide))) {
      ok = true;
      --depth;
    } else if (depth >= 1 &&
               ((inst.opcode == BytecodeOp::kUnaryDouble &&
                 inst.unary == UnaryOperation::kMinus) ||
                (inst.opcode == BytecodeOp::kCast &&
                 inst.operand < prog.Casts().size() &&
                 prog.Casts()[inst.operand].target_value_type ==
                     ValueType::kDouble &&
                 (IdentifierEquals(prog.Casts()[inst.operand].target_type_name,
                                   "DOUBLE") ||
                  IdentifierEquals(prog.Casts()[inst.operand].target_type_name,
                                   "FLOAT64"))))) {
      ok = true;
    }
    if (!ok || depth > 16) {
      return false;
    }
  }
  return depth == 1;
}

}  // namespace

ProgramShape ClassifyProgram(const BytecodeProgram& program,
                             const Expression& expr, const Schema* schema) {
  ProgramShape shape;
  shape.fast = program.FastInterpretable();
  const std::vector<BytecodeInstruction>& instructions = program.Instructions();
  if (instructions.size() == 1 &&
      instructions[0].opcode == BytecodeOp::kLoadColumn) {
    shape.direct_column = instructions[0].operand;
  } else if (instructions.size() == 2 &&
             instructions[0].opcode == BytecodeOp::kLoadColumn &&
             instructions[1].opcode == BytecodeOp::kExtractDatePart) {
    shape.extract_date_col = static_cast<int32_t>(instructions[0].operand);
    shape.extract_date_part = instructions[1].operand;
  } else if (instructions.size() == 3 &&
             instructions[0].opcode == BytecodeOp::kLoadColumn &&
             instructions[1].opcode == BytecodeOp::kLoadColumn &&
             instructions[2].opcode == BytecodeOp::kBinaryDouble &&
             instructions[2].binary == BinaryOperation::kMultiply) {
    shape.mul_col0 = static_cast<int32_t>(instructions[0].operand);
    shape.mul_col1 = static_cast<int32_t>(instructions[1].operand);
  } else if (const auto om_k = MatchOneMinusPrefix(program, 5)) {
    shape.mul_one_minus_col0 = static_cast<int32_t>(instructions[0].operand);
    shape.mul_one_minus_col1 = static_cast<int32_t>(instructions[2].operand);
    shape.mul_one_minus_const = *om_k;
  } else if (const auto profit_k = MatchOneMinusPrefix(program, 9);
             profit_k && instructions[5].opcode == BytecodeOp::kLoadColumn &&
             instructions[6].opcode == BytecodeOp::kLoadColumn &&
             instructions[7].opcode == BytecodeOp::kBinaryDouble &&
             instructions[7].binary == BinaryOperation::kMultiply &&
             instructions[8].opcode == BytecodeOp::kBinaryDouble &&
             instructions[8].binary == BinaryOperation::kSubtract) {
    shape.profit_col0 = static_cast<int32_t>(instructions[0].operand);
    shape.profit_col1 = static_cast<int32_t>(instructions[2].operand);
    shape.profit_col2 = static_cast<int32_t>(instructions[5].operand);
    shape.profit_col3 = static_cast<int32_t>(instructions[6].operand);
    shape.profit_const = *profit_k;
  }
  if (instructions.size() == 3 &&
      instructions[2].opcode == BytecodeOp::kBinaryVarchar &&
      (instructions[2].binary == BinaryOperation::kLike ||
       instructions[2].binary == BinaryOperation::kNotLike) &&
      instructions[0].opcode == BytecodeOp::kLoadColumn &&
      instructions[1].opcode == BytecodeOp::kLoadConstant) {
    // The stack pops right then left, so the constant is the pattern only
    // when it was pushed second.  A collated pattern never reaches the fast
    // interpreter (ProgramIsFastInterpretable keeps such programs canonical);
    // mirror that gate so both paths agree.
    const Value& pattern = program.Constants()[instructions[1].operand];
    if (pattern.type == ValueType::kVarChar && pattern.Collation() == 0) {
      shape.like_column = static_cast<int32_t>(instructions[0].operand);
      shape.like_pattern = pattern.value.varchar_value;
      shape.like_negated = instructions[2].binary == BinaryOperation::kNotLike;
    }
  }
  if (expr && schema != nullptr && expr->Type() == TypeTag::kFunctionCallExp &&
      !shape.HasPairDirect()) {
    const FunctionCallExpression& call = expr->AsFunctionCallExpression();
    if ((call.FuncName() == "coalesce" || call.FuncName() == "ifnull") &&
        call.Args().size() == 2) {
      auto unwrap_double_cast = [](Expression e, bool* saw_cast) -> Expression {
        if (e && e->Type() == TypeTag::kCastExp &&
            e->AsCastExpression().TargetValueType() == ValueType::kDouble &&
            e->AsCastExpression().Child() != nullptr) {
          if (saw_cast) *saw_cast = true;
          return e->AsCastExpression().Child();
        }
        return e;
      };
      const Expression a0 = unwrap_double_cast(call.Args()[0], nullptr);
      const Expression a1 = unwrap_double_cast(call.Args()[1], nullptr);
      const bool zero_ok = a1 && a1->Type() == TypeTag::kConstantValue &&
                           IsZeroNumber(a1->AsConstantValue().GetValue());
      if (zero_ok && a0 && a0->Type() == TypeTag::kBinaryExp &&
          a0->AsBinaryExpression().Op() == BinaryOperation::kMultiply) {
        const BinaryExpression& mb = a0->AsBinaryExpression();
        bool saw_cast = false;
        const auto off0 =
            ColumnSlot(*schema, unwrap_double_cast(mb.Left(), &saw_cast));
        const auto off1 =
            ColumnSlot(*schema, unwrap_double_cast(mb.Right(), &saw_cast));
        if (off0 && off1) {
          const Column& c0 = schema->GetColumn(*off0);
          const Column& c1 = schema->GetColumn(*off1);
          if (IsSignedNumber(c0.Type(), c0.IsUnsigned()) &&
              IsSignedNumber(c1.Type(), c1.IsUnsigned()) &&
              (saw_cast || c0.Type() == ValueType::kDouble ||
               c1.Type() == ValueType::kDouble)) {
            shape.coalesce_mul_col0 = static_cast<int32_t>(*off0);
            shape.coalesce_mul_col1 = static_cast<int32_t>(*off1);
          }
        }
      }
    }
  }
  if (expr && schema != nullptr && expr->Type() == TypeTag::kCaseExp &&
      !shape.HasPairDirect()) {
    const CaseExpression& ce = expr->AsCaseExpression();
    if (ce.when_clauses_.size() == 1 &&
        (!ce.else_clause_ ||
         ce.else_clause_->Type() == TypeTag::kConstantValue)) {
      const Value null_else;
      const Value& ev = ce.else_clause_
                            ? ce.else_clause_->AsConstantValue().GetValue()
                            : null_else;
      const bool else_zero = IsZeroNumber(ev);
      const bool else_zero_int = else_zero && ev.type == ValueType::kInt64;
      const bool else_zero_double = else_zero && ev.type == ValueType::kDouble;
      if (else_zero || ev.IsNull()) {
        const Expression& cond = ce.when_clauses_[0].first;
        const Expression& val = ce.when_clauses_[0].second;
        ProgramShape::CaseCondKind ck = ProgramShape::CaseCondKind::kNone;
        int32_t ccol = -1;
        int64_t cint = 0;
        std::string_view cstr0;
        std::string_view cstr1;
        if (cond && cond->Type() == TypeTag::kBinaryExp) {
          const BinaryExpression& cb = cond->AsBinaryExpression();
          const auto plain_str = [](const Value& v) {
            return !v.IsNull() && v.type == ValueType::kVarChar &&
                   v.Collation() == 0 && !v.IsCaseInsensitive();
          };
          const auto match_col_const = [&](const Expression& e,
                                           BinaryOperation want_op)
              -> std::optional<std::pair<size_t, const Value*>> {
            if (!e || e->Type() != TypeTag::kBinaryExp) {
              return std::nullopt;
            }
            const BinaryExpression& bin = e->AsBinaryExpression();
            if (bin.Op() != want_op || !bin.Left() || !bin.Right()) {
              return std::nullopt;
            }
            const bool swapped =
                (want_op == BinaryOperation::kEquals ||
                 want_op == BinaryOperation::kNotEquals) &&
                bin.Left()->Type() == TypeTag::kConstantValue &&
                bin.Right()->Type() == TypeTag::kColumnValue;
            const auto off =
                ColumnSlot(*schema, swapped ? bin.Right() : bin.Left());
            const Expression& cst_e = swapped ? bin.Left() : bin.Right();
            if (!off || cst_e->Type() != TypeTag::kConstantValue) {
              return std::nullopt;
            }
            const Value& v = cst_e->AsConstantValue().GetValue();
            if (v.IsNull()) {
              return std::nullopt;
            }
            return std::pair{*off, &v};
          };
          if (const auto m = match_col_const(cond, BinaryOperation::kEquals)) {
            const Column& sc = schema->GetColumn(m->first);
            if (sc.Type() == ValueType::kInt64 && !sc.IsUnsigned() &&
                m->second->type == ValueType::kInt64 &&
                !m->second->IsUnsigned()) {
              ck = ProgramShape::CaseCondKind::kColEqInt;
              ccol = static_cast<int32_t>(m->first);
              cint = m->second->value.int_value;
            } else if (sc.Type() == ValueType::kVarChar &&
                       plain_str(*m->second)) {
              ck = ProgramShape::CaseCondKind::kColEqStr;
              ccol = static_cast<int32_t>(m->first);
              cstr0 = m->second->value.varchar_value;
            }
          } else if (const auto mlike =
                         match_col_const(cond, BinaryOperation::kLike)) {
            if (schema->GetColumn(mlike->first).Type() == ValueType::kVarChar &&
                plain_str(*mlike->second)) {
              const std::string_view pat = mlike->second->value.varchar_value;
              if (pat.size() >= 2 && pat.back() == '%' &&
                  pat.substr(0, pat.size() - 1).find_first_of("%_") ==
                      std::string_view::npos) {
                ck = ProgramShape::CaseCondKind::kColLikePrefix;
                ccol = static_cast<int32_t>(mlike->first);
                cstr0 = pat.substr(0, pat.size() - 1);
              }
            }
          } else if (cb.Op() == BinaryOperation::kOr ||
                     cb.Op() == BinaryOperation::kAnd) {
            const BinaryOperation exp_op = cb.Op() == BinaryOperation::kOr
                                               ? BinaryOperation::kEquals
                                               : BinaryOperation::kNotEquals;
            const auto m0 = match_col_const(cb.Left(), exp_op);
            const auto m1 = match_col_const(cb.Right(), exp_op);
            if (m0 && m1 && m0->first == m1->first &&
                schema->GetColumn(m0->first).Type() == ValueType::kVarChar &&
                plain_str(*m0->second) && plain_str(*m1->second)) {
              ck = cb.Op() == BinaryOperation::kOr
                       ? ProgramShape::CaseCondKind::kColEq2StrOr
                       : ProgramShape::CaseCondKind::kColNe2StrAnd;
              ccol = static_cast<int32_t>(m0->first);
              cstr0 = m0->second->value.varchar_value;
              cstr1 = m1->second->value.varchar_value;
            }
          }
        }
        if (ck == ProgramShape::CaseCondKind::kNone && cond) {
          const auto terms = SplitConjuncts(cond);
          bool valid = !terms.empty() && terms.size() <= 2;
          for (const auto& term : terms) {
            if (!valid || term->Type() != TypeTag::kBinaryExp) {
              valid = false;
              break;
            }
            const auto& comparison = term->AsBinaryExpression();
            const auto op = comparison.Op();
            if (op != BinaryOperation::kEquals &&
                op != BinaryOperation::kLessThan &&
                op != BinaryOperation::kLessThanEquals &&
                op != BinaryOperation::kGreaterThan &&
                op != BinaryOperation::kGreaterThanEquals) {
              valid = false;
              break;
            }
            auto constant =
                comparison.Right() &&
                        comparison.Right()->Type() == TypeTag::kConstantValue
                    ? std::optional<Value>(
                          comparison.Right()->AsConstantValue().GetValue())
                    : TryDecideConstantConjunct(comparison.Right());
            const bool is_date_cmp =
                constant && constant->type == ValueType::kDate;
            if (!constant ||
                (!is_date_cmp && (constant->type != ValueType::kInt64 ||
                                  constant->IsUnsigned()))) {
              valid = false;
              break;
            }
            Expression lhs = comparison.Left(), rhs;
            if (is_date_cmp && lhs && lhs->Type() == TypeTag::kCastExp &&
                lhs->AsCastExpression().TargetValueType() == ValueType::kDate) {
              lhs = lhs->AsCastExpression().Child();
            }
            if (!is_date_cmp && lhs && lhs->Type() == TypeTag::kBinaryExp &&
                lhs->AsBinaryExpression().Op() == BinaryOperation::kSubtract) {
              rhs = lhs->AsBinaryExpression().Right();
              lhs = lhs->AsBinaryExpression().Left();
            }
            const auto column = [&](const Expression& e) -> int32_t {
              const auto offset = ColumnSlot(*schema, e);
              if (!offset) return -1;
              const Column& sc = schema->GetColumn(*offset);
              return (is_date_cmp ? sc.Type() == ValueType::kDate
                                  : (sc.Type() == ValueType::kInt64 &&
                                     !sc.IsUnsigned()))
                         ? static_cast<int32_t>(*offset)
                         : -1;
            };
            const int32_t left_col = column(lhs);
            const int32_t right_col = column(rhs);
            if (left_col < 0 || (rhs && right_col < 0)) {
              valid = false;
              break;
            }
            shape.case_int_comparisons.push_back({left_col, right_col, op,
                                                  constant->value.int_value,
                                                  is_date_cmp});
          }
          if (valid) {
            ck = ProgramShape::CaseCondKind::kIntComparisons;
          } else {
            shape.case_int_comparisons.clear();
          }
        }
        ProgramShape::CaseValKind vk = ProgramShape::CaseValKind::kNone;
        int32_t vcol0 = -1;
        int32_t vcol1 = -1;
        double vconst = 1.0;
        std::shared_ptr<const BytecodeProgram> vprog_shared;
        if (ck != ProgramShape::CaseCondKind::kNone && val) {
          // Lean proof: lean/TinylambOpt/PredicateAndRelationalLowering.lean
          //   (count_case_one_else_null_sound)
          if ((else_zero_int || ev.IsNull()) &&
              val->Type() == TypeTag::kConstantValue) {
            const Value& tv = val->AsConstantValue().GetValue();
            if (!tv.IsNull() && tv.type == ValueType::kInt64 &&
                !tv.IsUnsigned() && tv.value.int_value == 1) {
              vk = ProgramShape::CaseValKind::kIntConst1;
            }
          } else if (const auto voff = ColumnSlot(*schema, val)) {
            const Column& vc = schema->GetColumn(*voff);
            if (vc.Type() == ValueType::kDouble ||
                (else_zero_double && vc.Type() == ValueType::kInt64 &&
                 !vc.IsUnsigned())) {
              vk = ProgramShape::CaseValKind::kDirectDoubleCol;
              vcol0 = static_cast<int32_t>(*voff);
            } else if ((else_zero_int || ev.IsNull()) &&
                       vc.Type() == ValueType::kInt64 && !vc.IsUnsigned()) {
              vk = ProgramShape::CaseValKind::kDirectInt64Col;
              vcol0 = static_cast<int32_t>(*voff);
            }
          } else if (val->Type() == TypeTag::kBinaryExp ||
                     val->Type() == TypeTag::kCastExp ||
                     val->Type() == TypeTag::kUnaryExp ||
                     val->Type() == TypeTag::kConstantValue) {
            if (auto vprog = BytecodeCompiler::CompileRowCached(
                    val, *schema, BytecodeCompiler::Context::kValue)) {
              const ProgramShape vs = ClassifyProgram(*vprog);
              if (vs.mul_one_minus_col0 >= 0) {
                vk = ProgramShape::CaseValKind::kMulOneMinus;
                vcol0 = vs.mul_one_minus_col0;
                vcol1 = vs.mul_one_minus_col1;
                vconst = vs.mul_one_minus_const;
              } else if (IsDoubleArithBytecode(*vprog, *schema)) {
                vk = ProgramShape::CaseValKind::kDoubleArith;
                vprog_shared =
                    std::make_shared<BytecodeProgram>(std::move(*vprog));
              }
            }
          }
        }
        if (ck != ProgramShape::CaseCondKind::kNone &&
            vk != ProgramShape::CaseValKind::kNone) {
          shape.case_cond = ck;
          shape.case_val = vk;
          shape.case_else_null = ev.IsNull();
          shape.case_cond_col = ccol;
          shape.case_cond_int = cint;
          shape.case_cond_str0 = cstr0;
          shape.case_cond_str1 = cstr1;
          shape.case_val_col0 = vcol0;
          shape.case_val_col1 = vcol1;
          shape.case_val_const = vconst;
          shape.case_val_program = std::move(vprog_shared);
        }
      }
    }
  }
  return shape;
}

// Column cells referenced by a program's loads (the scratch-mask copy set).
void CollectLoadCells(const BytecodeProgram& program,
                      std::vector<slot_t>* cells) {
  for (const BytecodeInstruction& instruction : program.Instructions()) {
    if (instruction.opcode == BytecodeOp::kLoadColumn) {
      cells->push_back(instruction.operand);
    }
  }
}

StatusOr<Value> EvaluateProgramValue(const BytecodeProgram& program,
                                     const ProgramShape& shape,
                                     const Row& scratch) {
  if (shape.direct_column >= 0) {
    return scratch[static_cast<slot_t>(shape.direct_column)];
  }
  if (shape.like_column >= 0) {
    const Value& cell = scratch[static_cast<slot_t>(shape.like_column)];
    // Collated operands keep the canonical verdict (case folding and the
    // '_' collation raise live in the evaluator); NULL propagates as the
    // comparison NULL it is, so both fall through to the program.
    if (!cell.IsNull() && cell.type == ValueType::kVarChar &&
        cell.Collation() == 0 && !cell.IsCaseInsensitive()) {
      const bool matched = Like(cell.value.varchar_value, shape.like_pattern);
      return Value(shape.like_negated ? !matched : matched);
    }
  }
  if (shape.fast) {
    Value out;
    Status error{Status::kSuccess};
    switch (program.TryEvaluateRowFast(scratch, &out, &error)) {
      case BytecodeProgram::FastEval::kDone:
        return out;
      case BytecodeProgram::FastEval::kError:
        return error;
      case BytecodeProgram::FastEval::kUnsupported:
        break;
    }
  }
  return program.TryEvaluateRow(scratch);
}

// A scalar aggregate over NULL tests depends on a small nullness signature,
// not on the joined payload. Count signatures during a FULL join, preserving
// duplicate matches and each unmatched build/probe row. Only nonnegative
// integer SUM inputs qualify, so folding repeated inputs cannot hide overflow.
StatusOr<std::optional<Relation>> TryNullSignatureFullAggregate(
    TransactionContext& context, const Relation& left, const Relation& right,
    const std::vector<Expression>& predicates, const Scope* outer,
    const CteMap& ctes, const GroupedJoinFusionSpec& fusion) {
  const auto right_rows = right.InMemoryRows();
  if (!fusion.group_keys.empty() || fusion.having ||
      fusion.post_having_active || fusion.rollup_count_distribution ||
      left.HasSpill() || right.HasSpill() || left.using_columns ||
      right.using_columns || right_rows.size() >= UINT32_MAX) {
    return std::optional<Relation>{};
  }
  const Schema schema = left.schema + right.schema;
  const auto keys = EqualityKeys(left.schema, right.schema, predicates);
  if (keys.empty() || keys.size() > CompositeIntKey::kMaxParts ||
      HasMixedKeySignednessOrType(left, right, keys) ||
      !ResidualJoinPredicates(left.schema, right.schema, predicates).empty()) {
    return std::optional<Relation>{};
  }
  std::vector<slot_t> left_keys, right_keys;
  right_keys.reserve(keys.size());
  for (const auto& key : keys) {
    const auto type = left.schema.GetColumn(key.left).Type();
    if (key.null_safe || key.left_offset != 0 || key.right_offset != 0 ||
        type != right.schema.GetColumn(key.right).Type() ||
        (type != ValueType::kInt64 && type != ValueType::kDate)) {
      return std::optional<Relation>{};
    }
    left_keys.push_back(static_cast<slot_t>(key.left));
    right_keys.push_back(static_cast<slot_t>(key.right));
  }
  std::vector<slot_t> null_columns;
  const auto null_expression = [&](const auto& self,
                                   const Expression& expression) -> bool {
    if (!expression || ContainsParameterSlot(expression)) {
      return false;
    }
    if (expression->Type() == TypeTag::kConstantValue) {
      const auto& value = expression->AsConstantValue().GetValue();
      return value.IsNull() ||
             (value.type == ValueType::kInt64 && !value.IsUnsigned() &&
              value.value.int_value >= 0);
    }
    if (expression->Type() == TypeTag::kUnaryExp) {
      const auto& unary = expression->AsUnaryExpression();
      if (unary.Op() == UnaryOperation::kNot) {
        return self(self, unary.Child());
      }
      if ((unary.Op() != UnaryOperation::kIsNull &&
           unary.Op() != UnaryOperation::kIsNotNull) ||
          !unary.Child() || unary.Child()->Type() != TypeTag::kColumnValue) {
        return false;
      }
      const auto slot = LocalColumnOffset(
          schema, unary.Child()->AsColumnValue().GetColumnName());
      if (!slot) {
        return false;
      }
      if (std::ranges::find(null_columns, *slot) == null_columns.end()) {
        null_columns.push_back(static_cast<slot_t>(*slot));
      }
      return null_columns.size() <= 8;
    }
    if (expression->Type() == TypeTag::kBinaryExp) {
      const auto& binary = expression->AsBinaryExpression();
      return (binary.Op() == BinaryOperation::kAnd ||
              binary.Op() == BinaryOperation::kOr) &&
             self(self, binary.Left()) && self(self, binary.Right());
    }
    if (expression->Type() == TypeTag::kCaseExp) {
      const auto& branch = expression->AsCaseExpression();
      for (const auto& [condition, value] : branch.when_clauses_) {
        if (!self(self, condition) || !self(self, value)) {
          return false;
        }
      }
      return !branch.else_clause_ || self(self, branch.else_clause_);
    }
    return false;
  };
  for (size_t i = 0; i < fusion.aggregates.size(); ++i) {
    const auto* aggregate = fusion.aggregates[i];
    if (aggregate->GetType() != AggregationType::kSum &&
        aggregate->GetType() != AggregationType::kCount &&
        aggregate->GetType() != AggregationType::kAnyValue) {
      return std::optional<Relation>{};
    }
    if (aggregate->Distinct() || aggregate->WhereFilter() ||
        aggregate->NeedsGroupContext() ||
        (!fusion.count_star[i] &&
         !null_expression(null_expression, aggregate->Child()))) {
      return std::optional<Relation>{};
    }
  }
  // The ordinary grouped emitter can evaluate scalar expressions of the
  // finished aggregates; no input column may escape the aggregate boundary.
  const size_t signature_count = size_t{1} << null_columns.size();
  const size_t bytes = (right_rows.size() * 128) + (signature_count * 16);
  if (!QueryMemoryBudget::Global().CanReserve(bytes)) {
    return std::optional<Relation>{};
  }
  QueryMemoryCharge charge(bytes);
  const auto started = std::chrono::steady_clock::now();
  const size_t left_width = left.schema.ColumnCount();
  const auto signature = [&](const Row* lhs, const Row* rhs) {
    size_t mask = 0;
    for (size_t i = 0; i < null_columns.size(); ++i) {
      const size_t column = null_columns[i];
      const bool is_null =
          column < left_width
              ? lhs == nullptr || (*lhs)[column].IsNull()
              : rhs == nullptr || (*rhs)[column - left_width].IsNull();
      mask |= static_cast<size_t>(is_null) << i;
    }
    return mask;
  };
  FlatJoinBuckets<CompositeIntKey, CompositeIntKeyHash> buckets;
  buckets.reserve(right_rows.size());
  for (const Row& row : right_rows) {
    if (!HasNullKey(row, right_keys)) {
      buckets.emplace(EncodeCompositeIntKey(row, right_keys), &row);
    }
  }
  std::vector<uint64_t> counts(signature_count, 0);
  std::vector<uint8_t> matched(right_rows.size(), 0);
  uint64_t comparisons = 0;
  for (const Row& row : left.InMemoryRows()) {
    bool found = false;
    if (!HasNullKey(row, left_keys)) {
      const auto [begin, end] =
          buckets.equal_range(EncodeCompositeIntKey(row, left_keys));
      for (auto iter = begin; iter != end; ++iter) {
        ++comparisons;
        ++counts[signature(&row, iter->second)];
        matched[static_cast<size_t>(iter->second - right_rows.data())] = 1;
        found = true;
      }
    }
    if (!found) {
      ++counts[signature(&row, nullptr)];
    }
  }
  for (size_t i = 0; i < right_rows.size(); ++i) {
    if (matched[i] == 0) {
      ++counts[signature(nullptr, &right_rows[i])];
    }
  }
  Row representative(std::vector<Value>(schema.ColumnCount(), Value(1)));
  Scope scope{.row = &representative, .schema = &schema, .outer = outer};
  AggregateResultMap finished;
  for (size_t i = 0; i < fusion.aggregates.size(); ++i) {
    const auto* aggregate = fusion.aggregates[i];
    const bool is_count = aggregate->GetType() == AggregationType::kCount;
    const bool is_any = aggregate->GetType() == AggregationType::kAnyValue;
    int64_t sum = 0;
    Value any_val;
    bool any = false;
    for (size_t mask = 0; mask < signature_count; ++mask) {
      if (counts[mask] == 0) {
        continue;
      }
      for (size_t c = 0; c < null_columns.size(); ++c) {
        representative.values_[null_columns[c]] =
            (mask & (size_t{1} << c)) != 0 ? Value() : Value(1);
      }
      ASSIGN_OR_RETURN(
          Value, value,
          fusion.count_star[i]
              ? StatusOr<Value>(Value(1))
              : TryEvaluate(aggregate->Child(), scope, nullptr, context, ctes));
      if (!value.IsNull() && is_any) {
        if (!any) {
          any_val = std::move(value);
          any = true;
        }
      } else if (!value.IsNull()) {
        const int64_t contribution = is_count ? 1 : value.value.int_value;
        int64_t increment = 0;
        if (counts[mask] > static_cast<uint64_t>(INT64_MAX) ||
            __builtin_mul_overflow(
                contribution, static_cast<int64_t>(counts[mask]), &increment) ||
            __builtin_add_overflow(sum, increment, &sum)) {
          return StatusError(StatusCode::kIsInfinity,
                             "integer overflow in aggregate");
        }
        any = true;
      }
    }
    finished.emplace(aggregate, is_any
                                    ? (any ? std::move(any_val) : Value())
                                    : (any || is_count ? Value(sum) : Value()));
  }
  Row output;
  std::vector<Column> columns;
  columns.reserve(fusion.select_items.size());
  for (size_t i = 0; i < fusion.select_items.size(); ++i) {
    ASSIGN_OR_RETURN(
        Value, value,
        TryEvaluate(fusion.select_items[i], scope, &finished, context, ctes));
    columns.emplace_back(fusion.select_names[i], ValueTypeOf(value));
    columns.back().SetUnsigned(value.IsUnsigned());
    output.values_.push_back(std::move(value));
  }
  Relation result(context.execution_runtime());
  result.schema = Schema("", std::move(columns));
  result.hash_joins = left.hash_joins + right.hash_joins + 1;
  result.in_memory_hash_joins =
      left.in_memory_hash_joins + right.in_memory_hash_joins + 1;
  result.hybrid_hash_joins = left.hybrid_hash_joins + right.hybrid_hash_joins;
  result.nested_loop_joins = left.nested_loop_joins + right.nested_loop_joins;
  result.join_comparisons =
      left.join_comparisons + right.join_comparisons + comparisons;
  result.peak_intermediate_rows =
      std::max(left.peak_intermediate_rows, right.peak_intermediate_rows);
  result.AddRow(std::move(output));
  RETURN_IF_FAIL(result.FinishSpill());
  RETURN_IF_FAIL(result.GetStatus());
  if (auto* runtime = context.execution_runtime()) {
    ++runtime->grouped_join_fusions;
    runtime->join_ms += ElapsedMs(started);
  }
  return std::optional<Relation>(std::move(result));
}

}  // namespace tinylamb::relational_detail
