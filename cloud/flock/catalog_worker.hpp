// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#pragma once

#include "common/join_hash.hpp"
#include "common/platform/hash.hpp"
#include "database/database.hpp"
#include "query/sql_engine.hpp"
#include "type/row_block_codec.hpp"

namespace tinylamb::flock {

inline void Check(const Status& status) {
  if (!status.ok()) {
    throw std::runtime_error(ToString(status));
  }
}

template <class T>
T Take(StatusOr<T> result) {
  Check(result.GetStatus());
  return result.MoveValue();
}

inline void CreateInput(Database& db, const Schema& schema) {
  auto ctx = db.BeginContext();
  Take(db.CreateTable(ctx, schema));
  Check(ctx.PreCommit());
}

template <class Next>
inline void LoadRows(Database& db, const std::string& name, Next next) {
  auto ctx = db.BeginContext();
  auto target = Take(db.GetTable(ctx, name));
  Row row;
  size_t count = 0;
  while (Take(next(row))) {
    Take(target.Insert(ctx.txn_, row));
    if (++count % 10000 == 0) {
      Check(ctx.PreCommit());
      ctx = db.BeginContext();
      target = Take(db.GetTable(ctx, name));
    }
  }
  Check(ctx.PreCommit());
  auto compact = db.BeginContext();
  Check(db.CompactTableToTlcs(compact, name, false, true));
  Check(compact.PreCommit());
}

inline size_t GroupOwner(const Value& key, size_t partitions) {
  if (key.IsNull()) {
    return 0;
  }
  if (key.type == ValueType::kInt64) {
    return MixJoinHash(static_cast<uint64_t>(key.value.int_value)) % partitions;
  }
  if (key.type == ValueType::kVarChar && (key.Collation() == 0U) &&
      !key.IsInterval()) {
    return platform::StableHashBytes(key.AsStringView()) % partitions;
  }
  throw std::runtime_error("unsupported shuffle grouping key");
}

// Each image is a private clone of one quiescent snapshot. Partition the
// stable base scan before applying any predicates or duplicating join rows.
inline void AddShard(Database& db, Database& source, const std::string& name,
                     size_t rank, size_t peers, const std::string& key = {}) {
  if (peers == 0 || rank >= peers) {
    throw std::runtime_error("invalid rank");
  }
  auto read = source.BeginReadOnlyContext();
  auto table = Take(source.GetTable(read, name));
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
      throw std::runtime_error("expected signed integer partition key");
    }
    target =
        "tlflock_owned_" + std::to_string(name.size()) + "_" + name + "_" + key;
  }
  CreateInput(db, Schema(name, std::move(cols)).WithName(target));
  auto it = table.BeginFullScan(read.txn_);
  uint64_t ordinal = 0;
  LoadRows(db, target, [&](Row& row) -> StatusOr<bool> {
    while (it.IsValid()) {
      const size_t owner =
          key.empty() ? ordinal++ % peers : GroupOwner((*it)[key_slot], peers);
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
  });
  Check(read.PreCommit());
}

}  // namespace tinylamb::flock
