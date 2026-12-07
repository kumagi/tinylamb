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

//
// Created by kumagi on 22/05/11.
//

#ifndef TINYLAMB_INSERT_HPP
#define TINYLAMB_INSERT_HPP

#include <cstdint>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "executor/executor_base.hpp"
#include "executor/foreign_key.hpp"
#include "expression/expression.hpp"
#include "expression/named_expression.hpp"

namespace tinylamb {
class Table;
class Transaction;
class TransactionContext;

// Mirror of the SQL-level insert modes; kept local so this layer does not
// depend on the statement layer.
enum class InsertExecutionMode : uint8_t {
  kDefault = 0,
  kIgnore = 1,
  kUpsert = 2,
  kReplace = 3,
};

enum class OnConflictExecAction : uint8_t {
  kNone = 0,
  kDoNothing = 1,
  kDoUpdate = 2,
};

struct OnConflictConfig {
  OnConflictExecAction action{OnConflictExecAction::kNone};
  // Column offsets of the conflict target constraint. Empty for
  // ON CONFLICT DO NOTHING without an explicit target (matches any PK or
  // UNIQUE constraint/index on the target table).
  std::vector<size_t> target_offsets;
  // True when target_offsets is the table's PRIMARY KEY (as opposed to a
  // secondary UNIQUE constraint or index, where SQL NULLs do not conflict).
  bool target_is_primary_key{false};
  // For kDoUpdate: (target column offset, value expression) pairs.
  std::vector<std::pair<size_t, Expression>> updates;
  // Optional WHERE predicate for kDoUpdate.
  Expression where_clause;
  // Evaluation context for DO UPDATE expressions and RETURNING projections.
  TransactionContext* eval_ctx{nullptr};
};

class Insert : public ExecutorBase {
 public:
  // Non-copyable by design: instances are owned by smart pointers and
  // referenced by raw pointers throughout the executor/graph object web.
  Insert(const Insert&) = delete;
  Insert& operator=(const Insert&) = delete;
  Insert(Insert&&) = delete;
  Insert& operator=(Insert&&) = delete;
  explicit Insert(Transaction& txn, Table* target, Executor src)
      : txn_(&txn), target_(target), src_(std::move(src)) {}

  Insert(Transaction& txn, Table* target, Executor src,
         InsertExecutionMode mode, bool enforce_primary_key,
         std::vector<size_t> upsert_offsets, int64_t assert_rows_modified,
         std::vector<ForeignKeyCheck> fk_checks = {},
         std::vector<ReferencedByCheck> ref_checks = {},
         OnConflictConfig on_conflict = {},
         std::vector<NamedExpression> returning_projections = {})
      : txn_(&txn),
        target_(target),
        src_(std::move(src)),
        mode_(mode),
        enforce_primary_key_(enforce_primary_key),
        upsert_offsets_(std::move(upsert_offsets)),
        assert_rows_modified_(assert_rows_modified),
        fk_checks_(std::move(fk_checks)),
        ref_checks_(std::move(ref_checks)),
        on_conflict_(std::move(on_conflict)),
        returning_projections_(std::move(returning_projections)) {}
  ~Insert() override = default;
  size_t NextBatch(DataChunk* destination,
                   size_t max_rows = kDefaultVectorSize) override;
  void Dump(std::ostream& o, int indent) const override;

 private:
  bool Execute(Row* dst, RowPosition* rp);
  Transaction* txn_;
  Table* target_;
  Executor src_;
  InsertExecutionMode mode_{InsertExecutionMode::kDefault};
  bool enforce_primary_key_{false};
  // Destination offsets of explicitly listed columns; used by UPSERT to
  // overwrite only those columns of the conflicting row.
  std::vector<size_t> upsert_offsets_;
  int64_t assert_rows_modified_{-1};
  std::vector<ForeignKeyCheck> fk_checks_;
  std::vector<ReferencedByCheck> ref_checks_;
  OnConflictConfig on_conflict_;
  std::vector<NamedExpression> returning_projections_;
  std::vector<Row> returning_rows_;
  size_t returning_cursor_{0};
  bool finished_{false};
};

}  // namespace tinylamb

#endif  // TINYLAMB_INSERT_HPP
