/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

// Recognizes the WHERE conjuncts a search index (IndexMode::kSearchBigram)
// can answer. Shared by the scan source that reads the index and by the
// statement router that must send such statements to it.

#ifndef TINYLAMB_EXECUTOR_DETAIL_SEARCH_PREDICATE_HPP
#define TINYLAMB_EXECUTOR_DETAIL_SEARCH_PREDICATE_HPP

#include <optional>
#include <string>

#include "common/constants.hpp"
#include "common/fulltext_analyzer.hpp"
#include "common/string_util.hpp"
#include "expression/binary_expression.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "type/column_name.hpp"
#include "type/value.hpp"

namespace tinylamb::relational_detail {

struct SearchIndexPredicate {
  // The column the conjunct constrains.
  ColumnName column;
  // A SEARCH_SUBSTRING query; every row the conjunct accepts matches it.
  std::string query;
  // True when the conjunct is exactly SEARCH_SUBSTRING(column, query), so a
  // candidate check against `query` decides it; a LIKE only narrows.
  bool exact = false;
};

// `SEARCH_SUBSTRING(column, 'literal')`, or a case-sensitive
// `column LIKE 'pattern'` whose literal fragments pin down at least one
// term (fulltext::LikePatternSearchQuery). With `shape_only`, a LIKE whose
// pattern gives no term still matches (with an empty query): the statement
// router uses that, so one plan-cache template (`body LIKE ?`) takes the
// same route whatever pattern is bound to it.
inline std::optional<SearchIndexPredicate> MatchSearchIndexPredicate(
    const Expression& predicate, bool shape_only = false) {
  if (!predicate) {
    return std::nullopt;
  }
  const Expression* column_arg = nullptr;
  const Expression* literal_arg = nullptr;
  bool is_search = false;
  bool is_raw_literal = false;
  if (predicate->Type() == TypeTag::kFunctionCallExp) {
    const auto& call = predicate->AsFunctionCallExpression();
    const std::string low = AsciiToLower(call.FuncName());
    if (call.Args().size() != 2 ||
        (low != "search_substring" && low != "ends_with")) {
      return std::nullopt;
    }
    column_arg = call.Args().data();
    literal_arg = &call.Args()[1];
    is_search = (low == "search_substring");
    is_raw_literal = (low == "ends_with");
  } else if (predicate->Type() == TypeTag::kBinaryExp) {
    const auto& binary = predicate->AsBinaryExpression();
    if (binary.Op() == BinaryOperation::kLike) {
      column_arg = &binary.Left();
      literal_arg = &binary.Right();
    } else if (binary.Op() == BinaryOperation::kGreaterThan ||
               binary.Op() == BinaryOperation::kLessThan) {
      // Match STRPOS(col, 'lit') > 0 or 0 < STRPOS(col, 'lit').
      const Expression* fn_side = binary.Op() == BinaryOperation::kGreaterThan
                                      ? &binary.Left()
                                      : &binary.Right();
      const Expression* zero_side = binary.Op() == BinaryOperation::kGreaterThan
                                        ? &binary.Right()
                                        : &binary.Left();
      if (!*fn_side || !*zero_side ||
          (*fn_side)->Type() != TypeTag::kFunctionCallExp ||
          (*zero_side)->Type() != TypeTag::kConstantValue) {
        return std::nullopt;
      }
      const Value& zv = (*zero_side)->AsConstantValue().GetValue();
      if (zv.IsNull() || zv.type != ValueType::kInt64 ||
          zv.value.int_value != 0) {
        return std::nullopt;
      }
      const auto& call = (*fn_side)->AsFunctionCallExpression();
      if (AsciiToLower(call.FuncName()) != "strpos" ||
          call.Args().size() != 2) {
        return std::nullopt;
      }
      column_arg = call.Args().data();
      literal_arg = &call.Args()[1];
      is_raw_literal = true;
    } else {
      return std::nullopt;
    }
  } else {
    return std::nullopt;
  }
  if (!*column_arg || !*literal_arg ||
      (*column_arg)->Type() != TypeTag::kColumnValue ||
      (*literal_arg)->Type() != TypeTag::kConstantValue) {
    return std::nullopt;
  }
  const Value& literal = (*literal_arg)->AsConstantValue().GetValue();
  // A collated pattern folds case beyond ASCII and rejects `_`; the
  // superset argument below assumes the default, byte-wise LIKE.
  if (literal.type != ValueType::kVarChar ||
      (!is_search && literal.Collation() != 0)) {
    return std::nullopt;
  }
  SearchIndexPredicate result{
      .column = (*column_arg)->AsColumnValue().GetColumnName(),
      .query = {},
      .exact = is_search};
  if (is_search) {
    result.query = literal.value.varchar_value;
  } else if (is_raw_literal) {
    if (!literal.value.varchar_value.empty()) {
      result.query = literal.value.varchar_value;
    } else if (!shape_only) {
      return std::nullopt;
    }
  } else {
    std::optional<std::string> query =
        fulltext::LikePatternSearchQuery(literal.value.varchar_value);
    if (query) {
      result.query = std::move(*query);
    } else if (!shape_only) {
      return std::nullopt;  // e.g. '%' or '_x': no term narrows the rows
    }
  }
  return result;
}

}  // namespace tinylamb::relational_detail

#endif  // TINYLAMB_EXECUTOR_DETAIL_SEARCH_PREDICATE_HPP
