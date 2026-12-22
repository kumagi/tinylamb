/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_CHECK_CONSTRAINT_CODEC_HPP
#define TINYLAMB_EXECUTOR_DETAIL_CHECK_CONSTRAINT_CODEC_HPP

#include <cstddef>
#include <cstdint>
#include <istream>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/decoder.hpp"
#include "common/encoder.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "expression/array_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/op_traits.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "table/table.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {

struct CheckConstraintCheck {
  std::string name;
  std::string expr_sql;
  Expression expr;
};

namespace check_codec_detail {

inline constexpr uint64_t kCheckExprMagicV1 =
    0x544C43484B415354ULL;  // TLCHKAST
inline constexpr uint8_t kCheckExprVersionV1 = 1;
inline constexpr uint32_t kMaxExprDepth = 32;
inline constexpr uint32_t kMaxExprNodes = 1024;
inline constexpr uint32_t kMaxListItems = 1024;
inline constexpr uint32_t kMaxCaseWhens = 64;
inline constexpr uint32_t kMaxFuncArgs = 64;
inline constexpr size_t kMaxIdentBytes = 256;

enum class NodeTag : uint8_t {
  kConstant = 1,
  kColumnSlot = 2,
  kUnary = 3,
  kBinary = 4,
  kIn = 5,
  kCase = 6,
  kCast = 7,
  kFunctionCall = 8,
  kArray = 9,
};

inline Status EncodeNode(const Expression& expr,  // NOLINT(misc-no-recursion)
                         const Schema& schema, Encoder& enc, uint32_t depth,
                         uint32_t* nodes) {
  if (!expr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "CHECK constraint contains null expression");
  }
  if (depth > kMaxExprDepth) {
    return StatusError(StatusCode::kInvalidArgument,
                       "CHECK constraint expression exceeds maximum depth");
  }
  if (++(*nodes) > kMaxExprNodes) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "CHECK constraint expression exceeds maximum node count");
  }
  switch (expr->NodeKind()) {
    case TypeTag::kConstantValue: {
      const Value& v = expr->AsConstantValue().GetValue();
      RETURN_IF_FAIL(v.CheckSerializable());
      enc << static_cast<uint8_t>(NodeTag::kConstant) << v;
      return enc.GetStatus();
    }
    case TypeTag::kColumnValue: {
      const ColumnName& cn = expr->AsColumnValue().GetColumnName();
      if (!cn.schema.empty() && !IdentifierEquals(cn.schema, schema.Name())) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "CHECK constraint cannot reference table " + cn.schema);
      }
      for (slot_t i = 0; i < schema.ColumnCount(); ++i) {
        if (IdentifierEquals(schema.GetColumn(i).Name().name, cn.name)) {
          enc << static_cast<uint8_t>(NodeTag::kColumnSlot) << i;
          return enc.GetStatus();
        }
      }
      return StatusError(
          StatusCode::kInvalidArgument,
          "CHECK constraint references unknown column " + cn.name);
    }
    case TypeTag::kUnaryExp: {
      const UnaryExpression& u = expr->AsUnaryExpression();
      enc << static_cast<uint8_t>(NodeTag::kUnary)
          << static_cast<uint8_t>(u.Op());
      RETURN_IF_FAIL(enc.GetStatus());
      return EncodeNode(u.Child(), schema, enc, depth + 1, nodes);
    }
    case TypeTag::kBinaryExp: {
      const BinaryExpression& b = expr->AsBinaryExpression();
      enc << static_cast<uint8_t>(NodeTag::kBinary)
          << static_cast<uint8_t>(b.Op());
      RETURN_IF_FAIL(enc.GetStatus());
      RETURN_IF_FAIL(EncodeNode(b.Left(), schema, enc, depth + 1, nodes));
      return EncodeNode(b.Right(), schema, enc, depth + 1, nodes);
    }
    case TypeTag::kInExp: {
      const InExpression& in = expr->AsInExpression();
      if (in.list_.size() > kMaxListItems) {
        return StatusError(StatusCode::kInvalidArgument,
                           "CHECK constraint IN list exceeds maximum size");
      }
      enc << static_cast<uint8_t>(NodeTag::kIn)
          << static_cast<uint32_t>(in.list_.size());
      RETURN_IF_FAIL(enc.GetStatus());
      RETURN_IF_FAIL(EncodeNode(in.child_, schema, enc, depth + 1, nodes));
      for (const Expression& item : in.list_) {
        RETURN_IF_FAIL(EncodeNode(item, schema, enc, depth + 1, nodes));
      }
      return Status::kSuccess;
    }
    case TypeTag::kCaseExp: {
      const CaseExpression& cs = expr->AsCaseExpression();
      if (cs.when_clauses_.size() > kMaxCaseWhens) {
        return StatusError(StatusCode::kInvalidArgument,
                           "CHECK constraint CASE exceeds maximum branches");
      }
      const uint8_t has_else = cs.else_clause_ ? uint8_t{1} : uint8_t{0};
      const uint8_t from_if = cs.from_if_ ? uint8_t{1} : uint8_t{0};
      enc << static_cast<uint8_t>(NodeTag::kCase)
          << static_cast<uint32_t>(cs.when_clauses_.size()) << has_else
          << from_if;
      RETURN_IF_FAIL(enc.GetStatus());
      for (const auto& [cond, res] : cs.when_clauses_) {
        RETURN_IF_FAIL(EncodeNode(cond, schema, enc, depth + 1, nodes));
        RETURN_IF_FAIL(EncodeNode(res, schema, enc, depth + 1, nodes));
      }
      if (cs.else_clause_) {
        RETURN_IF_FAIL(
            EncodeNode(cs.else_clause_, schema, enc, depth + 1, nodes));
      }
      return Status::kSuccess;
    }
    case TypeTag::kCastExp: {
      const CastExpression& ca = expr->AsCastExpression();
      if (ca.TargetTypeName().empty() ||
          ca.TargetTypeName().size() > kMaxIdentBytes) {
        return StatusError(StatusCode::kInvalidArgument,
                           "CHECK constraint CAST has invalid target type");
      }
      const uint8_t safe = ca.ReturnNullOnError() ? uint8_t{1} : uint8_t{0};
      enc << static_cast<uint8_t>(NodeTag::kCast)
          << std::string_view(ca.TargetTypeName()) << safe;
      RETURN_IF_FAIL(enc.GetStatus());
      return EncodeNode(ca.Child(), schema, enc, depth + 1, nodes);
    }
    case TypeTag::kFunctionCallExp: {
      const FunctionCallExpression& fn = expr->AsFunctionCallExpression();
      if (fn.FuncName().empty() || fn.FuncName().size() > kMaxIdentBytes ||
          fn.Args().size() > kMaxFuncArgs) {
        return StatusError(StatusCode::kInvalidArgument,
                           "CHECK constraint function call exceeds limits");
      }
      if (GetFunctionVolatility(fn.FuncName()) != Volatility::kImmutable) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "CHECK constraint function must be deterministic and immutable: " +
                fn.FuncName());
      }
      enc << static_cast<uint8_t>(NodeTag::kFunctionCall)
          << std::string_view(fn.FuncName())
          << static_cast<uint32_t>(fn.Args().size());
      RETURN_IF_FAIL(enc.GetStatus());
      for (const Expression& arg : fn.Args()) {
        RETURN_IF_FAIL(EncodeNode(arg, schema, enc, depth + 1, nodes));
      }
      return Status::kSuccess;
    }
    case TypeTag::kArrayExp: {
      const ArrayExpression& arr = expr->AsArrayExpression();
      if (arr.Elements().size() > kMaxListItems ||
          arr.ElementSqlType().size() > kMaxIdentBytes) {
        return StatusError(StatusCode::kInvalidArgument,
                           "CHECK constraint ARRAY exceeds limits");
      }
      enc << static_cast<uint8_t>(NodeTag::kArray)
          << std::string_view(arr.ElementSqlType())
          << static_cast<uint32_t>(arr.Elements().size());
      RETURN_IF_FAIL(enc.GetStatus());
      for (const Expression& elem : arr.Elements()) {
        RETURN_IF_FAIL(EncodeNode(elem, schema, enc, depth + 1, nodes));
      }
      return Status::kSuccess;
    }
    case TypeTag::kQueryExp:
      return StatusError(StatusCode::kInvalidArgument,
                         "CHECK constraint cannot contain subqueries");
    case TypeTag::kAggregateExp:
      return StatusError(StatusCode::kInvalidArgument,
                         "CHECK constraint cannot contain aggregates");
    case TypeTag::kWindowFunctionExp:
      return StatusError(StatusCode::kInvalidArgument,
                         "CHECK constraint cannot contain window functions");
    default:
      return StatusError(StatusCode::kInvalidArgument,
                         "unsupported expression in CHECK constraint");
  }
}

inline StatusOr<Expression> DecodeNode(  // NOLINT(misc-no-recursion)
    std::istream& ss, Decoder& dec, const Schema& schema, uint32_t depth,
    uint32_t* nodes) {
  if (depth > kMaxExprDepth || ++(*nodes) > kMaxExprNodes) {
    return StatusError(StatusCode::kCorrupt,
                       "corrupt TLCHKAST expression exceeds nesting limits");
  }
  uint8_t raw_tag = 0;
  dec >> raw_tag;
  if (ss.fail() || dec.Failed()) {
    return StatusError(StatusCode::kCorrupt, "truncated TLCHKAST node tag");
  }
  switch (static_cast<NodeTag>(raw_tag)) {
    case NodeTag::kConstant: {
      Value v;
      dec >> v;
      if (ss.fail() || dec.Failed()) {
        return StatusError(StatusCode::kCorrupt, "corrupt TLCHKAST constant");
      }
      return ConstantValueExp(std::move(v));
    }
    case NodeTag::kColumnSlot: {
      slot_t slot = 0;
      dec >> slot;
      if (ss.fail() || dec.Failed() || slot >= schema.ColumnCount()) {
        return StatusError(StatusCode::kCorrupt,
                           "corrupt TLCHKAST column slot out of range");
      }
      return ColumnValueExp(schema.GetColumn(slot).Name());
    }
    case NodeTag::kUnary: {
      uint8_t raw_op = 0;
      dec >> raw_op;
      if (ss.fail() || dec.Failed() ||
          raw_op > static_cast<uint8_t>(UnaryOperation::kBitwiseNot)) {
        return StatusError(StatusCode::kCorrupt, "corrupt TLCHKAST unary op");
      }
      ASSIGN_OR_RETURN(Expression, child,
                       DecodeNode(ss, dec, schema, depth + 1, nodes));
      return UnaryExpressionExp(std::move(child),
                                static_cast<UnaryOperation>(raw_op));
    }
    case NodeTag::kBinary: {
      uint8_t raw_op = 0;
      dec >> raw_op;
      if (ss.fail() || dec.Failed() ||
          raw_op > static_cast<uint8_t>(BinaryOperation::kXor)) {
        return StatusError(StatusCode::kCorrupt, "corrupt TLCHKAST binary op");
      }
      ASSIGN_OR_RETURN(Expression, left,
                       DecodeNode(ss, dec, schema, depth + 1, nodes));
      ASSIGN_OR_RETURN(Expression, right,
                       DecodeNode(ss, dec, schema, depth + 1, nodes));
      return BinaryExpressionExp(std::move(left),
                                 static_cast<BinaryOperation>(raw_op),
                                 std::move(right));
    }
    case NodeTag::kIn: {
      uint32_t count = 0;
      dec >> count;
      if (ss.fail() || dec.Failed() || count > kMaxListItems) {
        return StatusError(StatusCode::kCorrupt, "corrupt TLCHKAST IN count");
      }
      ASSIGN_OR_RETURN(Expression, child,
                       DecodeNode(ss, dec, schema, depth + 1, nodes));
      std::vector<Expression> list;
      list.reserve(count);
      for (uint32_t i = 0; i < count; ++i) {
        ASSIGN_OR_RETURN(Expression, item,
                         DecodeNode(ss, dec, schema, depth + 1, nodes));
        list.push_back(std::move(item));
      }
      return InExpressionExp(std::move(child), std::move(list));
    }
    case NodeTag::kCase: {
      uint32_t count = 0;
      uint8_t has_else = 0;
      uint8_t from_if = 0;
      dec >> count >> has_else >> from_if;
      if (ss.fail() || dec.Failed() || count > kMaxCaseWhens || has_else > 1 ||
          from_if > 1) {
        return StatusError(StatusCode::kCorrupt,
                           "corrupt TLCHKAST CASE header");
      }
      std::vector<std::pair<Expression, Expression>> whens;
      whens.reserve(count);
      for (uint32_t i = 0; i < count; ++i) {
        ASSIGN_OR_RETURN(Expression, cond,
                         DecodeNode(ss, dec, schema, depth + 1, nodes));
        ASSIGN_OR_RETURN(Expression, res,
                         DecodeNode(ss, dec, schema, depth + 1, nodes));
        whens.emplace_back(std::move(cond), std::move(res));
      }
      Expression else_c;
      if (has_else == 1) {
        ASSIGN_OR_RETURN(Expression, parsed_else,
                         DecodeNode(ss, dec, schema, depth + 1, nodes));
        else_c = std::move(parsed_else);
      }
      return std::make_shared<CaseExpression>(std::move(whens),
                                              std::move(else_c), from_if == 1);
    }
    case NodeTag::kCast: {
      std::string target_type;
      uint8_t safe = 0;
      dec >> target_type >> safe;
      if (ss.fail() || dec.Failed() || target_type.empty() ||
          target_type.size() > kMaxIdentBytes || safe > 1) {
        return StatusError(StatusCode::kCorrupt,
                           "corrupt TLCHKAST CAST header");
      }
      ASSIGN_OR_RETURN(Expression, child,
                       DecodeNode(ss, dec, schema, depth + 1, nodes));
      return CastExpressionExp(std::move(child), std::move(target_type),
                               safe == 1);
    }
    case NodeTag::kFunctionCall: {
      std::string name;
      uint32_t argc = 0;
      dec >> name >> argc;
      if (ss.fail() || dec.Failed() || name.empty() ||
          name.size() > kMaxIdentBytes || argc > kMaxFuncArgs) {
        return StatusError(StatusCode::kCorrupt,
                           "corrupt TLCHKAST function call header");
      }
      std::vector<Expression> args;
      args.reserve(argc);
      for (uint32_t i = 0; i < argc; ++i) {
        ASSIGN_OR_RETURN(Expression, arg,
                         DecodeNode(ss, dec, schema, depth + 1, nodes));
        args.push_back(std::move(arg));
      }
      return FunctionCallExp(std::move(name), std::move(args));
    }
    case NodeTag::kArray: {
      std::string elem_type;
      uint32_t count = 0;
      dec >> elem_type >> count;
      if (ss.fail() || dec.Failed() || elem_type.size() > kMaxIdentBytes ||
          count > kMaxListItems) {
        return StatusError(StatusCode::kCorrupt,
                           "corrupt TLCHKAST ARRAY header");
      }
      std::vector<Expression> elems;
      elems.reserve(count);
      for (uint32_t i = 0; i < count; ++i) {
        ASSIGN_OR_RETURN(Expression, elem,
                         DecodeNode(ss, dec, schema, depth + 1, nodes));
        elems.push_back(std::move(elem));
      }
      return ArrayExpressionExp(std::move(elems), std::move(elem_type));
    }
  }
  return StatusError(StatusCode::kCorrupt, "unknown TLCHKAST node tag");
}

}  // namespace check_codec_detail

[[nodiscard]] inline StatusOr<std::string> EncodeCheckExpression(
    const Expression& expr, const Schema& schema) {
  std::string out;
  Encoder enc(out);
  enc << check_codec_detail::kCheckExprMagicV1
      << check_codec_detail::kCheckExprVersionV1;
  RETURN_IF_FAIL(enc.GetStatus());
  uint32_t nodes = 0;
  RETURN_IF_FAIL(check_codec_detail::EncodeNode(expr, schema, enc, 0, &nodes));
  if (out.size() > kMaxCheckConstraintBlobBytes) {
    return StatusError(StatusCode::kInvalidArgument,
                       "encoded CHECK constraint exceeds maximum byte size");
  }
  return out;
}

[[nodiscard]] inline StatusOr<Expression> DecodeCheckExpression(
    std::string_view blob, const Schema& schema) {
  if (blob.empty() || blob.size() > kMaxCheckConstraintBlobBytes) {
    return StatusError(StatusCode::kCorrupt,
                       "corrupt TLCHKAST expression size");
  }
  try {
    detail::StringViewBuffer buf(blob);
    std::istream ss(&buf);
    Decoder dec(ss);
    uint64_t magic = 0;
    uint8_t version = 0;
    dec >> magic >> version;
    if (ss.fail() || dec.Failed() ||
        magic != check_codec_detail::kCheckExprMagicV1 ||
        version != check_codec_detail::kCheckExprVersionV1) {
      return StatusError(StatusCode::kCorrupt, "corrupt TLCHKAST header");
    }
    uint32_t nodes = 0;
    ASSIGN_OR_RETURN(
        Expression, expr,
        check_codec_detail::DecodeNode(ss, dec, schema, 0, &nodes));
    if (ss.fail() || dec.Failed() || !dec.AtEnd()) {
      return StatusError(StatusCode::kCorrupt,
                         "TLCHKAST trailing or truncated bytes");
    }
    return expr;
  } catch (...) {
    return StatusError(StatusCode::kCorrupt, "DecodeCheckExpression failed");
  }
}

[[nodiscard]] inline StatusOr<std::vector<CheckConstraintCheck>>
DecodeTableCheckConstraints(const Table& table) {
  const std::vector<TableCheckConstraint>& raw =
      table.EnforcedCheckConstraints();
  if (raw.empty()) {
    return std::vector<CheckConstraintCheck>{};
  }
  if (raw.size() > kMaxCheckConstraintsPerTable) {
    return StatusError(StatusCode::kCorrupt,
                       "table CHECK constraint count exceeds limit");
  }
  std::vector<CheckConstraintCheck> out;
  out.reserve(raw.size());
  const Schema& schema = table.GetSchema();
  for (const TableCheckConstraint& ck : raw) {
    ASSIGN_OR_RETURN(Expression, expr,
                     DecodeCheckExpression(ck.expr_blob, schema));
    out.push_back(CheckConstraintCheck{
        .name = ck.name,
        .expr_sql = ck.expr_sql,
        .expr = std::move(expr),
    });
  }
  return out;
}

[[nodiscard]] inline Status EvaluateCheckConstraints(
    std::span<const CheckConstraintCheck> checks, const Row& row,
    const Schema& schema, std::string_view table_name) {
  for (const CheckConstraintCheck& ck : checks) {
    if (!ck.expr) {
      return StatusError(StatusCode::kCorrupt,
                         "null compiled CHECK constraint expression");
    }
    ASSIGN_OR_RETURN(Value, val, ck.expr->TryEvaluate(row, schema));
    if (val.IsNull()) {
      // SQL CHECK treats UNKNOWN (NULL) as satisfied.
      continue;
    }
    if (!val.Truthy()) {
      std::string msg = "CHECK constraint violated on table ";
      msg.append(table_name);
      if (!ck.name.empty()) {
        msg.append(" (");
        msg.append(ck.name);
        msg.push_back(')');
      } else if (!ck.expr_sql.empty()) {
        msg.append(" (");
        msg.append(ck.expr_sql);
        msg.push_back(')');
      }
      return StatusError(StatusCode::kConflicts, std::move(msg));
    }
  }
  return Status::kSuccess;
}

}  // namespace tinylamb

#endif  // TINYLAMB_EXECUTOR_DETAIL_CHECK_CONSTRAINT_CODEC_HPP
