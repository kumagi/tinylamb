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

#include "cross_join.hpp"

#include <cstddef>
#include <ostream>
#include <utility>

#include "common/constants.hpp"
#include "executor_base.hpp"
#include "page/row_position.hpp"
#include "transaction/transaction.hpp"

namespace tinylamb {
CrossJoin::CrossJoin(Executor left, Executor right)
    : left_(std::move(left)), right_(std::move(right)) {}

size_t CrossJoin::NextBatch(DataChunk* destination, size_t max_rows) {
  destination->Reset();
  if (max_rows == 0) {
    return 0;
  }
  if (!table_constructed_) {
    TableConstruct();
  }
  if (GetStatus() != Status::kSuccess) {
    return 0;
  }
  // An empty right side produces zero rows; without this guard the iterator
  // below would dereference end().
  if (right_table_.empty()) {
    return 0;
  }
  DataChunk left_batch;
  while (destination->Size() < max_rows) {
    if (const Status ts = Transaction::CheckThreadStatementTimeout();
        ts != Status::kSuccess) {
      FailWith(ts);
      return 0;
    }
    if (right_iter_ == right_table_.end()) {
      if (left_pos_ >= left_rows_.size()) {
        // Pull a full batch instead of paying the virtual-dispatch and
        // DataChunk setup cost once per left row.
        const size_t got = left_->NextBatch(&left_batch, kDefaultVectorSize);
        if (got == 0) {
          FailWithChildOf(*left_);
          break;
        }
        left_rows_.clear();
        left_rows_.reserve(got);
        for (size_t i = 0; i < got; ++i) {
          left_rows_.push_back(left_batch.RowAt(i));
        }
        left_pos_ = 0;
      }
      // Ownership transfer, not a copy: left_pos_ only ever increases until
      // the whole left batch is consumed and left_rows_ is rebuilt, so this
      // slot is read exactly once. The moved-from shell left behind is never
      // observed by the join itself (and is cleared on the next refill).
      hold_left_ = std::move(left_rows_[left_pos_++]);
      right_iter_ = right_table_.begin();
    }
    destination->Append(hold_left_ + *right_iter_++);
  }
  return destination->Size();
}

void CrossJoin::TableConstruct() {
  DataChunk batch;
  while (true) {
    batch.Reset();
    if (right_->NextBatch(&batch) == 0) {
      break;
    }
    if (const Status ts = Transaction::CheckThreadStatementTimeout();
        ts != Status::kSuccess) {
      FailWith(ts);
      right_iter_ = right_table_.end();
      table_constructed_ = true;
      return;
    }
    // No reserve here: reserve(size()+batch) allocates exactly the requested
    // size, so capacity is exhausted every batch and the whole vector is
    // reallocated+copied each iteration. push_back's geometric growth is
    // already amortized O(1).
    size_t batch_bytes = batch.Size() * sizeof(Row);
    for (size_t i = 0; i < batch.Size(); ++i) {
      Row row = batch.RowAt(i);
      batch_bytes += row.Size();
      right_table_.push_back(std::move(row));
    }
    if (!right_charge_.TryAdd(batch_bytes)) {
      right_table_.clear();
      right_table_.shrink_to_fit();
      right_charge_.ReleaseAll();
      FailWith(StatusError(StatusCode::kMemoryLimitExceeded,
                           "CrossJoin right side exceeded memory budget"));
      right_iter_ = right_table_.end();
      table_constructed_ = true;
      return;
    }
  }
  FailWithChildOf(*right_);
  right_iter_ = right_table_.end();
  table_constructed_ = true;
}

void CrossJoin::Dump(std::ostream& o, int indent) const {
  o << "CrossJoin: \n" << Indent(static_cast<size_t>(indent) + 2);
  left_->Dump(o, indent + 2);
  o << "\n" << Indent(static_cast<size_t>(indent) + 2);
  right_->Dump(o, indent + 2);
}
}  // namespace tinylamb
