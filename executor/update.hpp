/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_UPDATE_HPP
#define TINYLAMB_UPDATE_HPP

#include "executor/detail/check_constraint_codec.hpp"
#include "executor_base.hpp"
#include "foreign_key.hpp"

namespace tinylamb {
class Transaction;
class Table;

class Update : public ExecutorBase {
 public:
  explicit Update(Transaction& txn, Table* target, Executor src)
      : txn_(&txn), target_(target), src_(std::move(src)) {}

  Update(Transaction& txn, Table* target, Executor src,
         int64_t assert_rows_modified)
      : txn_(&txn),
        target_(target),
        src_(std::move(src)),
        assert_rows_modified_(assert_rows_modified) {}

  // Compliance primary-key emulation: when enabled, an UPDATE that assigns
  // the first column must keep keys non-duplicated across the table.
  Update(Transaction& txn, Table* target, Executor src,
         int64_t assert_rows_modified, bool enforce_primary_key,
         std::vector<ForeignKeyCheck> fk_checks = {},
         std::vector<ReferencedByCheck> ref_checks = {},
         std::vector<CheckConstraintCheck> check_constraints = {})
      : txn_(&txn),
        target_(target),
        src_(std::move(src)),
        assert_rows_modified_(assert_rows_modified),
        enforce_primary_key_(enforce_primary_key),
        fk_checks_(std::move(fk_checks)),
        ref_checks_(std::move(ref_checks)),
        check_constraints_(std::move(check_constraints)) {}

  size_t NextBatch(DataChunk* destination,
                   size_t max_rows = kDefaultVectorSize) override;
  void Dump(std::ostream& o, int indent) const override;

 private:
  bool Execute(Row* dst, RowPosition* rp);
  Transaction* txn_;
  Table* target_;
  Executor src_;
  int64_t assert_rows_modified_{-1};
  bool enforce_primary_key_{false};
  std::vector<ForeignKeyCheck> fk_checks_;
  std::vector<ReferencedByCheck> ref_checks_;
  std::vector<CheckConstraintCheck> check_constraints_;
  bool finished_{false};
};
}  // namespace tinylamb

#endif  // TINYLAMB_UPDATE_HPP
