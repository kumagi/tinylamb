/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/aggregation_plan.hpp"

#include <algorithm>
#include <array>
#include <cmath>
#include <cstddef>
#include <limits>
#include <ostream>
#include <string>
#include <utility>

#include "common/string_util.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/parameter_slot.hpp"
#include "plan/output_statistics.hpp"

namespace tinylamb {
namespace {

using Exprs = std::vector<Expression>;
using Bools = std::vector<bool>;
using OptBools = std::vector<std::optional<bool>>;

ValueType ExprValueType(const Expression& expr, const Schema& input,
                        ValueType fallback) {
  static constexpr auto kMap = std::to_array<std::pair<TypeTag, ValueType>>({
      {TypeTag::kInteger, ValueType::kInt64},
      {TypeTag::kBigInt, ValueType::kInt64},
      {TypeTag::kDouble, ValueType::kDouble},
      {TypeTag::kNumeric, ValueType::kNumeric},
      {TypeTag::kVarChar, ValueType::kVarChar},
      {TypeTag::kBytes, ValueType::kBytes},
      {TypeTag::kDate, ValueType::kDate},
      {TypeTag::kTimestamp, ValueType::kTimestamp},
      {TypeTag::kDatetime, ValueType::kDatetime},
      {TypeTag::kTime, ValueType::kTime},
      {TypeTag::kInterval, ValueType::kInterval},
      {TypeTag::kArray, ValueType::kArray},
  });
  try {
    const TypeTag tag = expr->ResultType(input).GetType();
    for (const auto& [k, v] : kMap) {
      if (k == tag) {
        return v;
      }
    }
  } catch (...) {
    return fallback;
  }
  return fallback;
}

ValueType KeyValueType(const Expression& expr, const Schema& input) {
  if (!expr) {
    return ValueType::kNull;
  }
  if (expr->Type() == TypeTag::kColumnValue) {
    const int off = input.Offset(expr->AsColumnValue().GetColumnName());
    if (off >= 0 && std::cmp_less(off, input.ColumnCount())) {
      return input.GetColumn(static_cast<size_t>(off)).Type();
    }
  }
  return ExprValueType(expr, input, ValueType::kVarChar);
}

bool SameOrderKey(const Expression& key, const Expression& req,
                  const Schema& out_sc, size_t slot) {
  if (req->Type() != TypeTag::kColumnValue) {
    return key == req ||
           (key->ToString() == req->ToString() &&
            CollationOfExpression(key) == CollationOfExpression(req));
  }
  const ColumnName& col = req->AsColumnValue().GetColumnName();
  const int res = out_sc.Offset(col);
  if (res < 0 || std::cmp_not_equal(res, slot)) {
    return false;
  }
  if (col.schema.empty()) {
    for (size_t i = 0; i < out_sc.ColumnCount(); ++i) {
      if (i != slot &&
          IdentifierEquals(out_sc.GetColumn(i).Name().name, col.name)) {
        return false;
      }
    }
  }
  return true;
}

bool DeliversAscendingNullsFirst(const std::vector<NamedExpression>& keys,
                                 const Schema& out_sc, const Exprs& exprs,
                                 const Bools& asc, const OptBools* nf) {
  if (keys.empty() || exprs.empty() || exprs.size() > keys.size() ||
      asc.size() != exprs.size()) {
    return false;
  }
  for (size_t i = 0; i < exprs.size(); ++i) {
    if ((nf != nullptr && i < nf->size() && !(*nf)[i].value_or(true)) ||
        !asc[i] || !keys[i].expression || !exprs[i] ||
        !SameOrderKey(keys[i].expression, exprs[i], out_sc, i)) {
      return false;
    }
  }
  return true;
}

}  // namespace

AggregationPlan::AggregationPlan(Plan child,
                                 std::vector<NamedExpression> aggregates,
                                 AggregationStrategy strategy)
    : AggregationPlan(std::move(child),
                      AggregatePayload{.aggregates = std::move(aggregates)},
                      strategy) {}

AggregationPlan::AggregationPlan(Plan child, AggregatePayload payload,
                                 AggregationStrategy strategy)
    : child_(std::move(child)),
      group_keys_(std::move(payload.group_keys)),
      aggregates_(std::move(payload.aggregates)),
      having_(std::move(payload.having)),
      strategy_(strategy),
      memory_(payload.memory),
      estimated_groups_(payload.estimated_groups),
      schema_(GenerateSchema()),
      output_stats_(GenerateOutputStats()) {}

const Schema& AggregationPlan::GetSchema() const { return schema_; }
const Table* AggregationPlan::ScanSource() const {
  return child_->ScanSource();
}
const TableStatistics& AggregationPlan::GetStats() const {
  return output_stats_;
}
size_t AggregationPlan::AccessRowCount() const {
  return child_->AccessRowCount();
}
size_t AggregationPlan::EmitRowCount() const { return output_stats_.Rows(); }

TableStatistics AggregationPlan::GenerateOutputStats() const {
  const size_t in_rows = child_->EmitRowCount();
  size_t rows = 0;
  if (estimated_groups_ > 0.0) {
    const double cap = in_rows == 0 ? estimated_groups_
                                    : std::min(estimated_groups_,
                                               static_cast<double>(in_rows));
    constexpr auto kMax =
        static_cast<double>(std::numeric_limits<size_t>::max());
    rows = (!std::isfinite(cap) || cap >= kMax)
               ? std::numeric_limits<size_t>::max()
               : static_cast<size_t>(cap);
  }
  const size_t out_rows = (rows == 0 && group_keys_.empty()) ? 1 : rows;
  TableStatistics grouped = plan_detail::GroupedStats(
      child_->GetStats(), child_->GetSchema(), group_keys_, schema_, out_rows);
  if (having_ != nullptr && grouped.Rows() > 0) {
    grouped = grouped.Filter(schema_, having_);
  }
  return grouped;
}

TableStatistics plan_detail::GroupedStats(
    const TableStatistics& in_stats, const Schema& in_sc,
    const std::vector<NamedExpression>& keys, const Schema& output,
    size_t out_rows) {
  const auto reset_bounds = [](const std::vector<ValueFrequency>& src,
                               size_t cap, bool unit) {
    if (cap == 0 || src.empty()) {
      return std::vector<ValueFrequency>{};
    }
    std::vector<ValueFrequency> out = src;
    for (ValueFrequency& vf : out) {
      // Preserve count == 0 (synthetic value-only bound with unknown frequency)
      // on multi-key GROUP BY instead of inflating it to an exact count of 1.
      vf.count = unit ? 1 : (vf.count == 0 ? 0 : std::min(vf.count, cap));
    }
    return out;
  };
  std::vector<ColumnStats> cols;
  cols.reserve(output.ColumnCount());
  const bool single_key = keys.size() == 1;
  for (size_t i = 0; i < output.ColumnCount(); ++i) {
    const ValueType vt = output.GetColumn(i).Type();
    if (i < keys.size() && out_rows > 0) {
      const ColumnStats* child_col = nullptr;
      if (keys[i].expression &&
          keys[i].expression->Type() == TypeTag::kColumnValue) {
        const int off =
            in_sc.Offset(keys[i].expression->AsColumnValue().GetColumnName());
        if (off >= 0 && std::cmp_less(off, in_stats.Columns()) &&
            !in_stats.Column(static_cast<size_t>(off)).Unmeasured()) {
          child_col = &in_stats.Column(static_cast<size_t>(off));
        }
      }
      if (single_key) {
        const size_t null_cnt =
            (child_col != nullptr && child_col->NullCount() > 0)
                ? (child_col->NonNullCount() == 0 ? out_rows : size_t{1})
                : 0;
        const size_t nn_cnt = out_rows > null_cnt ? out_rows - null_cnt : 0;
        const double linf = nn_cnt > 0 ? 1.0 : 0.0;
        const double l2 = std::sqrt(static_cast<double>(nn_cnt));
        const double avg_w =
            child_col != nullptr ? child_col->AvgWidthBytes() : 0.0;
        const uint8_t coll = child_col != nullptr
                                 ? child_col->CollationId()
                                 : output.GetColumn(i).GetCollation();
        const size_t base_ndv =
            child_col != nullptr ? child_col->BaseDomainNdv() : 0;
        auto hll = child_col != nullptr ? child_col->HllPtr() : nullptr;
        const bool trunc =
            child_col != nullptr && child_col->HasTruncatedValues();
        const size_t bcap = nn_cnt > 0 ? 1 : 0;
        cols.push_back(ColumnStats::FromRawParts(
            vt, nn_cnt, null_cnt, nn_cnt, {},
            child_col ? reset_bounds(child_col->LowestValues(), bcap, true)
                      : std::vector<ValueFrequency>{},
            child_col ? reset_bounds(child_col->HighestValues(), bcap, true)
                      : std::vector<ValueFrequency>{},
            {}, 0.0, l2, linf, avg_w, coll, /*norms_exact_upper=*/true,
            /*is_measured=*/true, /*is_non_decreasing=*/false, base_ndv,
            std::move(hll), trunc));
        continue;
      }
      if (child_col != nullptr) {
        const size_t null_cnt =
            child_col->NullCount() > 0
                ? (child_col->NonNullCount() == 0 ? out_rows : size_t{1})
                : 0;
        const size_t nn_cnt = out_rows > null_cnt ? out_rows - null_cnt : 0;
        const size_t ndv =
            nn_cnt == 0 ? 0 : std::min(child_col->Distinct(), nn_cnt);
        const size_t bcap = ndv == 0 ? 0 : std::max<size_t>(1, out_rows / ndv);
        cols.push_back(ColumnStats::FromRawParts(
            vt, nn_cnt, null_cnt, ndv, {},
            reset_bounds(child_col->LowestValues(), bcap, false),
            reset_bounds(child_col->HighestValues(), bcap, false), {}, 0.0, 0.0,
            0.0, child_col->AvgWidthBytes(), child_col->CollationId(),
            /*norms_exact_upper=*/false, /*is_measured=*/true,
            /*is_non_decreasing=*/false, child_col->BaseDomainNdv(),
            child_col->HllPtr(), child_col->HasTruncatedValues()));
        continue;
      }
    }
    cols.emplace_back(vt);
  }
  TableStatistics stats(output);
  stats.Assign(
      out_rows, std::move(cols), /*layout_generation=*/0,
      in_stats.IsMeasured() ? std::optional<bool>(true) : std::nullopt);
  return stats;
}

std::string AggregationPlan::StrategyName() const {
  return strategy_ == AggregationStrategy::kStream ? "StreamAggregate"
                                                   : "HashAggregate";
}

std::string AggregationPlan::GroupKeysToString() const {
  std::string s;
  for (size_t i = 0; i < group_keys_.size(); ++i) {
    s += (i > 0 ? ", " : "") + (group_keys_[i].expression
                                    ? group_keys_[i].expression->ToString()
                                    : std::string("?"));
  }
  return s;
}

std::string AggregationPlan::MemorySuffix() const { return {}; }

std::string AggregationPlan::ToString() const {
  std::string s = StrategyName();
  if (!group_keys_.empty()) {
    s += ": [" + GroupKeysToString() + "]";
  }
  s += " {";
  for (size_t i = 0; i < aggregates_.size(); ++i) {
    const auto& a = aggregates_[i];
    s += (i > 0 ? ", " : "") + a.name + ": " +
         (a.expression ? a.expression->ToString() : std::string("?"));
  }
  return s + "}" + MemorySuffix();
}

void AggregationPlan::Dump(std::ostream& o, int indent) const {
  o << Indent(static_cast<size_t>(indent)) << ToString() << "\n";
  DumpChild(o, *child_, indent + 2);
}

Schema AggregationPlan::GenerateSchema() const {
  const Schema& in = child_->GetSchema();
  std::vector<Column> cols;
  cols.reserve(group_keys_.size() + aggregates_.size());
  for (const auto& k : group_keys_) {
    ColumnName cn("", k.name);
    int src_off = -1;
    if (k.expression && k.expression->Type() == TypeTag::kColumnValue) {
      const ColumnName& ec = k.expression->AsColumnValue().GetColumnName();
      if (!ec.schema.empty() && k.name == ec.name) {
        cn = ec;
      }
      src_off = in.Offset(ec);
    }
    if (src_off >= 0 && std::cmp_less(src_off, in.ColumnCount())) {
      Column out_col = in.GetColumn(static_cast<size_t>(src_off));
      out_col.Name() = cn;
      cols.push_back(std::move(out_col));
    } else {
      cols.emplace_back(cn, KeyValueType(k.expression, in));
    }
  }
  for (const auto& a : aggregates_) {
    ValueType t = ValueType::kInt64;
    if (a.expression && a.expression->Type() != TypeTag::kAggregateExp) {
      t = ExprValueType(a.expression, in, ValueType::kInt64);
    } else if (a.expression) {
      const auto& e = a.expression->AsAggregateExpression();
      if (e.GetPartialMode() == PartialAggMode::kPartial ||
          e.GetPartialMode() == PartialAggMode::kCombine) {
        cols.emplace_back(a.name, ValueType::kBytes);
        continue;
      }
      if (e.GetPartialMode() == PartialAggMode::kFinal) {
        const std::string& elem = e.ArrayElementSqlType();
        const bool is_numeric = elem == "NUMERIC" || elem == "BIGNUMERIC";
        if (e.GetType() == AggregationType::kSum) {
          if (elem == "FLOAT64" || elem == "DOUBLE") {
            cols.emplace_back(a.name, ValueType::kDouble);
          } else if (is_numeric) {
            cols.emplace_back(a.name, ValueType::kNumeric);
          } else {
            Column col(a.name, ValueType::kInt64);
            if (elem == "UINT64") {
              col.SetUnsigned(true);
            }
            cols.push_back(std::move(col));
          }
          continue;
        }
        if (e.GetType() == AggregationType::kAvg) {
          cols.emplace_back(
              a.name, is_numeric ? ValueType::kNumeric : ValueType::kDouble);
          continue;
        }
      }
      if (e.GetType() == AggregationType::kAnyValue && e.Child() &&
          e.Child()->Type() == TypeTag::kColumnValue) {
        const int src_off =
            in.Offset(e.Child()->AsColumnValue().GetColumnName());
        if (src_off >= 0 && std::cmp_less(src_off, in.ColumnCount())) {
          // Preserve collation, signedness, bool, interval, and text-domain
          // metadata (e.g. for FD-dropped GROUP BY columns wrapped in
          // ANY_VALUE), while stripping source constraints, NOT NULL, DEFAULT,
          // and access hints because a global ANY_VALUE over an empty input
          // produces NULL.
          cols.push_back(in.GetColumn(static_cast<size_t>(src_off))
                             .Projected(ColumnName("", a.name)));
          continue;
        }
      }
      if (e.GetType() == AggregationType::kAvg && e.Child() &&
          ExprValueType(e.Child(), in, ValueType::kNull) ==
              ValueType::kNumeric) {
        t = ValueType::kNumeric;
      } else if (const auto k = CanonicalAggregateResultKind(e.GetType())) {
        t = *k;
      } else if (e.Child()) {
        t = ExprValueType(e.Child(), in, ValueType::kInt64);
        if (e.GetType() == AggregationType::kSum && t == ValueType::kInt64) {
          bool is_unsigned = (e.ArrayElementSqlType() == "UINT64");
          if (!is_unsigned && e.Child()->Type() == TypeTag::kColumnValue) {
            const int src_off =
                in.Offset(e.Child()->AsColumnValue().GetColumnName());
            is_unsigned =
                src_off >= 0 && std::cmp_less(src_off, in.ColumnCount()) &&
                in.GetColumn(static_cast<size_t>(src_off)).IsUnsigned();
          } else if (!is_unsigned && e.Child()->Type() == TypeTag::kCastExp) {
            is_unsigned =
                AsciiToUpper(e.Child()->AsCastExpression().TargetTypeName()) ==
                "UINT64";
          } else if (!is_unsigned &&
                     e.Child()->Type() == TypeTag::kConstantValue) {
            is_unsigned = e.Child()->AsConstantValue().GetValue().IsUnsigned();
          }
          if (is_unsigned) {
            Column col(a.name, t);
            col.SetUnsigned(true);
            cols.push_back(std::move(col));
            continue;
          }
        }
      }
    }
    cols.emplace_back(a.name, t);
  }
  return {"", cols};
}

bool AggregationPlan::ContainsParameterSlots() const {
  const auto has = [](const NamedExpression& x) {
    return ContainsParameterSlot(x.expression);
  };
  return child_->ContainsParameterSlots() ||
         (having_ && ContainsParameterSlot(having_)) ||
         std::ranges::any_of(group_keys_, has) ||
         std::ranges::any_of(aggregates_, has);
}

bool AggregationPlan::InstallParameterSlots(
    const std::vector<Value>& parameters, size_t* cursor, Exprs* slots) {
  const auto col = [&](NamedExpression& x) {
    return CollectParameterSlots(&x.expression, slots);
  };
  return child_->InstallParameterSlots(parameters, cursor, slots) &&
         std::ranges::all_of(group_keys_, col) &&
         std::ranges::all_of(aggregates_, col) &&
         (!having_ || CollectParameterSlots(&having_, slots));
}

Collation AggregationPlan::OrderCollation() const {
  Collation res = Collation::kNone;
  if (strategy_ != AggregationStrategy::kHash) {
    const Schema& in_sc = child_->GetSchema();
    for (const auto& k : group_keys_) {
      res = ResolveCollation(res, CollationOfExpression(k.expression, in_sc));
    }
  }
  return res;
}

Collation AggregationPlan::OrderCollationAt(size_t key_index) const {
  if (strategy_ == AggregationStrategy::kHash ||
      key_index >= group_keys_.size()) {
    return Collation::kNone;
  }
  const Schema& in_sc = child_->GetSchema();
  return CollationOfExpression(group_keys_[key_index].expression, in_sc);
}

std::string HashAggregatePlan::MemorySuffix() const {
  return " (hash table, budget=" +
         std::to_string(Memory().memory_budget_bytes) +
         "B, groups=" + std::to_string(RowCapacity()) + ")";
}

std::string StreamAggregatePlan::MemorySuffix() const {
  return " (streaming, groups=1)";
}
bool StreamAggregatePlan::IsOrderedBy(const Exprs& expressions,
                                      const Bools& ascending) const {
  return DeliversAscendingNullsFirst(GroupKeys(), GetSchema(), expressions,
                                     ascending, nullptr);
}
bool StreamAggregatePlan::IsOrderedBy(const Exprs& expressions,
                                      const Bools& ascending,
                                      const OptBools& nulls_first) const {
  return DeliversAscendingNullsFirst(GroupKeys(), GetSchema(), expressions,
                                     ascending, &nulls_first);
}

}  // namespace tinylamb
