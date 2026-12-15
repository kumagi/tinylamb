/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "executor/constant_executor.hpp"

#include <cstddef>
#include <ostream>
#include <utility>

#include "expression/data_chunk.hpp"
#include "page/row_position.hpp"
#include "type/row.hpp"

namespace tinylamb {

size_t ConstantExecutor::NextBatch(DataChunk* destination, size_t max_rows) {
  if (schema_.ColumnCount() == 0 && !rows_.empty()) {
    std::vector<Column> cols;
    cols.reserve(rows_.front().values_.size());
    for (const Value& v : rows_.front().values_) {
      Column col("", v.type);
      // Keep the row-level type tags the values actually carry.
      col.SetUnsigned(v.IsUnsigned());
      col.SetInterval(v.IsInterval());
      cols.push_back(std::move(col));
    }
    // Same contract as ValuesExecutor: a mismatched row width would break
    // the DataChunk invariant checked by Append.
    for (const Row& row : rows_) {
      if (row.values_.size() != cols.size()) {
        FailWith(StatusError(StatusCode::kInvalidArgument,
                             "constant row width mismatch"));
        return 0;
      }
    }
    schema_ = Schema("", std::move(cols));
  }
  destination->Reset(schema_);
  while (offset_ < rows_.size() && destination->Size() < max_rows) {
    destination->Append(std::move(rows_[offset_++]));
  }
  return destination->Size();
}

void ConstantExecutor::Dump(std::ostream& o, int /*indent*/) const {
  o << "ConstantExecutor";
}

void EmptyResultExecutor::Dump(std::ostream& o, int /*indent*/) const {
  o << "EmptyResult";
}

}  // namespace tinylamb
