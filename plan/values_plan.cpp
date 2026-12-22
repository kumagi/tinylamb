/** Copyright 2026 KUMAZAKI Hiroki. Licensed under the Apache-2.0 license. */
#include "values_plan.hpp"

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <ostream>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "expression/expression.hpp"
#include "table/table_statistics.hpp"
#include "type/collation.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"

namespace tinylamb {
namespace {

constexpr size_t kExactValuesStatsMaxRows = 4096;
constexpr size_t kSampledValuesStatsRows = 2048;

bool IsEligibleColumnType(const Column& col) noexcept {
  const ValueType vt = col.Type();
  return vt != ValueType::kNull && vt != ValueType::kArray &&
         vt != ValueType::kStruct && !col.IsVector();
}

size_t SampleRowIndex(size_t sample_pos, size_t total_rows,
                      bool sampled) noexcept {
  if (!sampled) {
    return sample_pos;
  }
  return static_cast<size_t>(
      (static_cast<unsigned __int128>(sample_pos) * total_rows) /
      kSampledValuesStatsRows);
}

struct SampleFreqSummary {
  size_t distinct{0};
  size_t singletons{0};
  size_t exact_repeats{0};
};

SampleFreqSummary SummarizeSampleColumn(const std::vector<Row>& rows,
                                        size_t sample_n, size_t col_idx,
                                        Collation coll) {
  const size_t total = rows.size();
  std::vector<const Value*> vals;
  vals.reserve(sample_n);
  for (size_t s = 0; s < sample_n; ++s) {
    const Value& v = rows[SampleRowIndex(s, total, true)].values_[col_idx];
    if (!v.IsNull()) {
      vals.push_back(&v);
    }
  }
  if (vals.empty()) {
    return {};
  }
  std::ranges::sort(vals, [&](const Value* a, const Value* b) {
    return CompareUnderCollation(*a, *b, coll) < 0;
  });
  SampleFreqSummary out;
  size_t i = 0;
  while (i < vals.size()) {
    size_t j = i + 1;
    while (j < vals.size() &&
           CompareUnderCollation(*vals[i], *vals[j], coll) == 0) {
      ++j;
    }
    ++out.distinct;
    if (j - i == 1) {
      ++out.singletons;
    } else {
      ++out.exact_repeats;
    }
    i = j;
  }
  return out;
}

TableStatistics MakeStats(const Schema& schema, const std::vector<Row>& rows) {
  TableStatistics stats(schema);
  const size_t ncols = schema.ColumnCount();
  const size_t total = rows.size();
  if (total == 0) {
    std::vector<ColumnStats> columns;
    columns.reserve(ncols);
    for (size_t i = 0; i < ncols; ++i) {
      const Column& col = schema.GetColumn(i);
      columns.push_back(ColumnStats::FromRawParts(
          col.Type(), 0, 0, 0, {}, {}, {}, {}, 0.0, 0.0, 0.0, 0.0,
          col.GetCollation(), /*norms_exact_upper=*/true,
          /*is_measured=*/true));
    }
    stats.Assign(0, std::move(columns), /*layout_generation=*/0,
                 /*is_measured=*/true);
    return stats;
  }
  if (ncols == 0) {
    stats.Assign(total, {}, /*layout_generation=*/0, /*is_measured=*/true);
    return stats;
  }

  const bool sampled = total > kExactValuesStatsMaxRows;
  const size_t sample_n = sampled ? kSampledValuesStatsRows : total;
  std::vector<uint8_t> eligible(ncols, 0);
  std::vector<uint8_t> all_null(ncols, 1);
  for (size_t i = 0; i < ncols; ++i) {
    eligible[i] = IsEligibleColumnType(schema.GetColumn(i)) ? 1 : 0;
  }
  for (size_t s = 0; s < sample_n; ++s) {
    const Row& row = rows[SampleRowIndex(s, total, sampled)];
    for (size_t i = 0; i < ncols; ++i) {
      const Value& v = row.values_[i];
      if (v.IsNull()) {
        continue;
      }
      all_null[i] = 0;
      if (eligible[i] != 0 && v.type != schema.GetColumn(i).Type()) {
        eligible[i] = 0;
      }
    }
  }

  std::vector<size_t> collect_cols;
  collect_cols.reserve(ncols);
  for (size_t i = 0; i < ncols; ++i) {
    if (eligible[i] != 0 && all_null[i] == 0) {
      collect_cols.push_back(i);
    }
  }

  std::vector<ColumnStats> collected;
  bool collected_ok = false;
  if (!collect_cols.empty()) {
    const bool all_cols = collect_cols.size() == ncols;
    Schema sub_schema = schema;
    if (!all_cols) {
      std::vector<Column> sub_cols;
      sub_cols.reserve(collect_cols.size());
      for (const size_t ci : collect_cols) {
        sub_cols.push_back(schema.GetColumn(ci));
      }
      sub_schema = Schema(schema.Name(), std::move(sub_cols));
    }
    StreamingStatsCollector collector(sub_schema);
    std::vector<Value> scratch;
    if (!all_cols) {
      scratch.resize(collect_cols.size());
    }
    for (size_t s = 0; s < sample_n; ++s) {
      const Row& row = rows[SampleRowIndex(s, total, sampled)];
      if (all_cols) {
        collector.AddRow(row);
      } else {
        for (size_t k = 0; k < collect_cols.size(); ++k) {
          scratch[k] = row.values_[collect_cols[k]];
        }
        collector.AddRow(Row(scratch));
      }
      if (collector.BudgetExceeded()) {
        break;
      }
    }
    if (!collector.BudgetExceeded()) {
      collected = collector.FinishStats();
      collected_ok = collected.size() == collect_cols.size();
    }
  }

  std::vector<ColumnStats> columns;
  columns.reserve(ncols);
  for (size_t i = 0; i < ncols; ++i) {
    const Column& col = schema.GetColumn(i);
    if (all_null[i] != 0 && !sampled) {
      columns.push_back(ColumnStats::FromRawParts(
          col.Type(), 0, total, 0, {}, {}, {}, {}, 0.0, 0.0, 0.0, 0.0,
          col.GetCollation(), /*norms_exact_upper=*/true,
          /*is_measured=*/true));
    } else if (all_null[i] != 0 && sampled && eligible[i] != 0) {
      columns.push_back(ColumnStats::FromRawParts(
          col.Type(), 0, total, 0, {}, {}, {}, {}, 0.0, 0.0, 0.0, 0.0,
          col.GetCollation(), /*norms_exact_upper=*/false,
          /*is_measured=*/true));
    } else {
      columns.emplace_back(col.Type());
    }
  }

  if (collected_ok) {
    const double pop_scale =
        static_cast<double>(total) / static_cast<double>(sample_n);
    for (size_t k = 0; k < collect_cols.size(); ++k) {
      const size_t ci = collect_cols[k];
      ColumnStats cs = std::move(collected[k]);
      if (sampled) {
        const size_t scanned_nn = cs.NonNullCount();
        const size_t pop_nn =
            std::min(total, static_cast<size_t>(std::llround(
                                static_cast<double>(scanned_nn) * pop_scale)));
        const size_t pop_null = total - pop_nn;
        const SampleFreqSummary freq = SummarizeSampleColumn(
            rows, sample_n, ci,
            CollationOf(schema.GetColumn(ci).GetCollation()));
        const size_t hll_est =
            cs.Hll() != nullptr ? cs.Hll()->Estimate() : freq.distinct;
        const size_t gee_ndv = EstimateBlockSampledGeeNdv(
            scanned_nn, pop_nn, pop_scale, hll_est, scanned_nn, freq.distinct,
            freq.singletons, freq.exact_repeats);
        cs *= pop_scale;
        cs.SetCounts(pop_nn, pop_null,
                     pop_nn == 0 ? 0 : std::clamp<size_t>(gee_ndv, 1, pop_nn));
        cs.SetHll(nullptr);
        cs.ClearLayoutProofs();
      }
      columns[ci] = std::move(cs);
    }
  }

  const bool any_measured =
      std::ranges::any_of(columns, &ColumnStats::IsMeasured);
  stats.Assign(total, std::move(columns), /*layout_generation=*/0,
               any_measured);
  return stats;
}

}  // namespace

ValuesPlan::ValuesPlan(Schema schema, std::vector<Row> rows)
    : ValuesPlan(std::move(schema),
                 std::make_shared<const std::vector<Row>>(std::move(rows))) {}

ValuesPlan::ValuesPlan(Schema schema,
                       std::shared_ptr<const std::vector<Row>> rows)
    : schema_(std::move(schema)),
      rows_(rows ? std::move(rows)
                 : std::make_shared<const std::vector<Row>>()),
      stats_(schema_) {
  for (const Row& row : *rows_) {
    if (row.values_.size() != schema_.ColumnCount()) {
      CHECK_MSG(false, "ValuesPlan row/schema width mismatch: row=" +
                           std::to_string(row.values_.size()) +
                           " schema=" + std::to_string(schema_.ColumnCount()));
    }
  }
  stats_ = MakeStats(schema_, *rows_);
}

bool ValuesPlan::IsOrderedBy(const std::vector<Expression>& expressions,
                             const std::vector<bool>& ascending) const {
  return expressions.empty() && ascending.empty();
}

void ValuesPlan::Dump(std::ostream& output, int indent) const {
  output << Indent(static_cast<size_t>(indent))
         << "Values (rows=" << Rows().size() << ")";
}

std::string ValuesPlan::ToString() const {
  return "Values (rows=" + std::to_string(Rows().size()) + ")";
}

DummyScanPlan::DummyScanPlan() : schema_("", {}), stats_(schema_) {
  stats_.Assign(1, {}, /*layout_generation=*/0, /*is_measured=*/true);
}

void DummyScanPlan::Dump(std::ostream& output, int indent) const {
  output << Indent(static_cast<size_t>(indent)) << "DummyScan (one row)";
}

std::string DummyScanPlan::ToString() const { return "DummyScan (one row)"; }

}  // namespace tinylamb
