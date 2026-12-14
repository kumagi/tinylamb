/**
 * Copyright 2023 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#ifndef TINYLAMB_INDEX_SCAN_PLAN_HPP
#define TINYLAMB_INDEX_SCAN_PLAN_HPP

#include <cstddef>
#include <limits>
#include <utility>
#include <vector>

#include "plan/plan.hpp"
#include "table/table_statistics.hpp"
#include "type/column_name.hpp"
#include "type/row.hpp"

namespace tinylamb {
class Index;
class Table;

class IndexScanPlan final : public PlanBase {
 public:
  IndexScanPlan(const Table& table, const Index& index,
                const TableStatistics& ts, std::vector<Value> begin_key,
                std::vector<Value> end_key, bool ascending, Expression where,
                std::vector<ColumnName> provided_order = {},
                bool lock_rows = false, bool wait_for_write_intent = true,
                size_t limit_hint = std::numeric_limits<size_t>::max());
  // Point-union access for constant IN lists: one [begin,end] pair per
  // distinct value.  Ranges are sorted and disjoint, so scanning them in
  // sequence preserves the advertised global key order.
  IndexScanPlan(
      const Table& table, const Index& index, const TableStatistics& ts,
      std::vector<std::pair<std::vector<Value>, std::vector<Value>>> ranges,
      bool ascending, Expression where,
      std::vector<ColumnName> provided_order = {}, bool lock_rows = false,
      bool wait_for_write_intent = true);
  IndexScanPlan(const IndexScanPlan&) = delete;
  IndexScanPlan(IndexScanPlan&&) = delete;
  IndexScanPlan& operator=(const IndexScanPlan&) = delete;
  IndexScanPlan& operator=(IndexScanPlan&&) = delete;
  ~IndexScanPlan() override = default;

  [[nodiscard]] PlanKind NodeKind() const noexcept override {
    return PlanKind::kIndexScan;
  }
  Executor EmitExecutor(TransactionContext& txn) const override;

  [[nodiscard]] const Table* ScanSource() const override { return &table_; }
  [[nodiscard]] const Index& GetIndex() const { return index_; }
  [[nodiscard]] const Expression& ScanPredicate() const { return where_; }
  // A downstream LIMIT expects a short prefix. This is a scheduling hint,
  // never a cap on visited rows: residual predicates can reject any prefix.
  [[nodiscard]] size_t LimitHint() const { return limit_hint_; }
  [[nodiscard]] const Schema& GetSchema() const override;
  [[nodiscard]] const TableStatistics& GetStats() const override {
    return stats_;
  }

  // NaN is encoded as the largest memcomparable DOUBLE key, while ORDER BY
  // places it before every number. An index order on a DOUBLE key is only
  // reusable when the seek bounds prove NaN cannot be visited.
  [[nodiscard]] bool DoubleKeyOrderIsSound() const noexcept;
  // Binary VARCHAR ORDER BY ranks compliance ENUM spellings by EnumRank when
  // compliance ENUM ordering is registered, while memcomparable index keys
  // store raw bytes. When active, an index order on a non-CI, non-INTERVAL
  // VARCHAR key is reusable only when seek bounds exclude that ENUM band.
  [[nodiscard]] bool VarCharKeyOrderIsSound(size_t expr_count) const noexcept;

  [[nodiscard]] size_t AccessRowCount() const override;
  [[nodiscard]] size_t EmitRowCount() const override;
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending) const override;
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending,
      const std::vector<std::optional<bool>>& nulls_first) const override;
  [[nodiscard]] Collation OrderCollation() const override;
  void Dump(std::ostream& o, int indent) const override;
  [[nodiscard]] std::string ToString() const override;
  [[nodiscard]] bool ContainsParameterSlots() const override;
  bool InstallParameterSlots(const std::vector<Value>& parameters,
                             size_t* cursor,
                             std::vector<Expression>* slots) override;

 private:
  const Table& table_;
  const Index& index_;
  TableStatistics stats_;
  std::vector<Value> begin_key_;
  std::vector<Value> end_key_;
  std::vector<std::pair<std::vector<Value>, std::vector<Value>>> point_ranges_;
  bool ascending_;
  bool lock_rows_;
  bool wait_for_write_intent_;
  size_t limit_hint_{std::numeric_limits<size_t>::max()};
  Expression where_;
  std::vector<ColumnName> provided_order_;
};

// Seek keys rebuilt from a predicate after ParameterSlot::Bind. `want_points`
// asks for the IN-list / disjunction shape the original plan used; otherwise
// a single begin/end range is built. Empty keys mean the caller should scan
// without a seek and let the residual predicate filter.
struct ReboundIndexKeys {
  std::vector<Value> begin_key;
  std::vector<Value> end_key;
  std::vector<std::pair<std::vector<Value>, std::vector<Value>>> point_ranges;
};

[[nodiscard]] ReboundIndexKeys ReboundIndexKeysFromPredicate(
    const Expression& predicate, const Schema& schema, const Index& index,
    bool want_points);

}  // namespace tinylamb

#endif  // TINYLAMB_INDEX_SCAN_PLAN_HPP
