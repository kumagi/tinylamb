// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#pragma once

#include <optional>
#include <string>
#include <vector>

#include "common/constants.hpp"
#include "common/join_hash.hpp"
#include "common/platform/hash.hpp"
#include "common/status_or.hpp"
#include "database/database.hpp"

namespace tinylamb::flock {

inline Status CreateInput(Database& db, const Schema& schema) {
  auto ctx = db.BeginContext();
  RETURN_IF_FAIL(db.CreateTable(ctx, schema).GetStatus());
  return ctx.PreCommit();
}

template <class Next>
inline Status LoadRows(Database& db, const std::string& name, Next next) {
  auto ctx = db.BeginContext();
  ASSIGN_OR_RETURN(Table, target, db.GetTable(ctx, name));
  Row row;
  size_t count = 0;
  for (;;) {
    ASSIGN_OR_RETURN(bool, has_row, next(row));
    if (!has_row) {
      break;
    }
    RETURN_IF_FAIL(target.Insert(ctx.txn_, row).GetStatus());
    if (++count % 10000 == 0) {
      RETURN_IF_FAIL(ctx.PreCommit());
      ctx = db.BeginContext();
      ASSIGN_OR_RETURN(Table, next_target, db.GetTable(ctx, name));
      target = std::move(next_target);
    }
  }
  RETURN_IF_FAIL(ctx.PreCommit());
  auto compact = db.BeginContext();
  RETURN_IF_FAIL(db.CompactTableToTlcs(compact, name, false, true));
  return compact.PreCommit();
}

inline StatusOr<size_t> GroupOwner(const Value& key, size_t partitions) {
  if (partitions == 0) {
    return StatusError(StatusCode::kInvalidArgument,
                       "partition count must be positive");
  }
  if (key.IsNull()) {
    return size_t{0};
  }
  if (key.type == ValueType::kInt64) {
    return MixJoinHash(static_cast<uint64_t>(key.value.int_value)) % partitions;
  }
  if (key.type == ValueType::kVarChar && (key.Collation() == 0U) &&
      !key.IsInterval()) {
    return platform::StableHashBytes(key.AsStringView()) % partitions;
  }
  return StatusError(StatusCode::kInvalidArgument,
                     "unsupported shuffle grouping key");
}

// Each image is a private clone of one quiescent snapshot. Partition the
// stable base scan before applying any predicates or duplicating join rows.
inline Status AddShard(Database& db, Database& source, const std::string& name,
                       size_t rank, size_t peers, const std::string& key = {}) {
  if (peers == 0 || rank >= peers) {
    return StatusError(StatusCode::kInvalidArgument, "invalid rank");
  }
  auto read = source.BeginReadOnlyContext();
  ASSIGN_OR_RETURN(Table, table, source.GetTable(read, name));
  std::vector<Column> cols;
  cols.reserve(table.GetSchema().ColumnCount());
  for (size_t i = 0; i < table.GetSchema().ColumnCount(); ++i) {
    cols.push_back(table.GetSchema().GetColumn(i).WithConstraint({}));
  }
  size_t key_slot = 0;
  auto target = "tlflock_shard_" + name;
  if (!key.empty()) {
    while (key_slot < cols.size() && cols[key_slot].Name().name != key) {
      ++key_slot;
    }
    if (key_slot == cols.size() || cols[key_slot].Type() != ValueType::kInt64 ||
        cols[key_slot].IsUnsigned()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "expected signed integer partition key");
    }
    target =
        "tlflock_owned_" + std::to_string(name.size()) + "_" + name + "_" + key;
  }
  RETURN_IF_FAIL(
      CreateInput(db, Schema(name, std::move(cols)).WithName(target)));
  auto it = table.BeginFullScan(read.txn_);
  uint64_t ordinal = 0;
  RETURN_IF_FAIL(LoadRows(db, target, [&](Row& row) -> StatusOr<bool> {
    while (it.IsValid()) {
      size_t owner = 0;
      if (key.empty()) {
        owner = ordinal++ % peers;
      } else {
        ASSIGN_OR_RETURN(size_t, computed, GroupOwner((*it)[key_slot], peers));
        owner = computed;
      }
      const bool owns = owner == rank;
      if (owns) {
        row = *it;
      }
      ++it;
      if (owns) {
        return true;
      }
    }
    RETURN_IF_FAIL(it.GetStatus());
    return false;
  }));
  return read.PreCommit();
}

}  // namespace tinylamb::flock
