/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_CONSTANT_EXECUTOR_HPP
#define TINYLAMB_CONSTANT_EXECUTOR_HPP

#include <vector>

#include "executor/executor_base.hpp"
#include "type/row.hpp"

namespace tinylamb {

// Single-pass source for constant rows. Explain only describes the source.
class ConstantExecutor : public ExecutorBase {
 public:
  explicit ConstantExecutor(Row row) : rows_({std::move(row)}) {}
  explicit ConstantExecutor(std::vector<Row> rows) : rows_(std::move(rows)) {}
  size_t NextBatch(DataChunk* destination,
                   size_t max_rows = kDefaultVectorSize) override;
  void Dump(std::ostream& o, int indent) const override;

 private:
  std::vector<Row> rows_;
  // Schema inferred from the first row (if any) so an empty batch still
  // carries the relation's column types.
  Schema schema_;
  size_t offset_{0};
};

// Explicit zero-row source used by EmptyPlan. Keeping a distinct EXPLAIN name
// makes contradiction elimination observable without opening the discarded
// scan child.
class EmptyResultExecutor final : public ConstantExecutor {
 public:
  EmptyResultExecutor() : ConstantExecutor(std::vector<Row>{}) {}
  void Dump(std::ostream& o, int indent) const override;
};

}  // namespace tinylamb

#endif  // TINYLAMB_CONSTANT_EXECUTOR_HPP
