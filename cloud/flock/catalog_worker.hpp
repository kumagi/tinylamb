// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#pragma once

#include <string>
#include <vector>

#include "common/constants.hpp"
#include "common/join_hash.hpp"
#include "common/platform/hash.hpp"
#include "common/status_or.hpp"
#include "database/database.hpp"

namespace tinylamb::flock {

inline StatusOr<size_t> GroupOwner(const Value& key, size_t partitions) {
  if (partitions == 0) {
    return StatusError(StatusCode::kInvalidArgument, "partitions==0");
  }
  if (key.IsNull()) {
    return size_t{0};
  }
  if (key.type == ValueType::kInt64) {
    return MixJoinHash(static_cast<uint64_t>(key.value.int_value)) % partitions;
  }
  if (key.type == ValueType::kVarChar && key.Collation() == 0U &&
      !key.IsInterval()) {
    return platform::StableHashBytes(key.AsStringView()) % partitions;
  }
  return StatusError(StatusCode::kInvalidArgument, "unsupported shuffle key");
}

inline std::string ShardName(const std::string& name,
                             const std::string& key = {}) {
  return key.empty() ? "tlflock_shard_" + name
                     : "tlflock_owned_" + std::to_string(name.size()) + "_" +
                           name + "_" + key;
}

inline Status AddShard(Database& db, Database& source, const std::string& name,
                       size_t rank, size_t peers, const std::string& key = {}) {
  if (peers == 0 || rank >= peers) {
    return StatusError(StatusCode::kInvalidArgument, "bad rank");
  }
  auto read = source.BeginReadOnlyContext();
  ASSIGN_OR_RETURN(Table, table, source.GetTable(read, name));
  const auto& sc = table.GetSchema();
  std::vector<Column> cols;
  cols.reserve(sc.ColumnCount());
  size_t key_slot = sc.ColumnCount();
  for (size_t i = 0; i < sc.ColumnCount(); ++i) {
    cols.push_back(sc.GetColumn(i).WithConstraint({}));
    if (!key.empty() && cols.back().Name().name == key) {
      key_slot = i;
    }
  }
  if (!key.empty() &&
      (key_slot == cols.size() || cols[key_slot].Type() != ValueType::kInt64 ||
       cols[key_slot].IsUnsigned())) {
    return StatusError(StatusCode::kInvalidArgument,
                       "expected signed INT64 key");
  }
  // With a single owner the copied base table is already the partition.
  if (peers == 1) return read.PreCommit();
  const std::string target = ShardName(name, key);
  auto ctx = db.BeginContext();
  RETURN_IF_FAIL(
      db.CreateTable(ctx, Schema(name, std::move(cols)).WithName(target))
          .GetStatus());
  ASSIGN_OR_RETURN(Table, dst, db.GetTable(ctx, target));
  auto it = table.BeginFullScan(read.txn_);
  size_t ord = 0, inserted = 0;
  for (; it.IsValid(); ++it) {
    size_t owner = ord++ % peers;
    if (!key.empty()) {
      ASSIGN_OR_RETURN(size_t, c, GroupOwner((*it)[key_slot], peers));
      owner = c;
    }
    if (owner == rank) {
      RETURN_IF_FAIL(dst.Insert(ctx.txn_, *it).GetStatus());
      if (++inserted % 10000 == 0) {
        RETURN_IF_FAIL(ctx.PreCommit());
        ctx = db.BeginContext();
        ASSIGN_OR_RETURN(Table, nt, db.GetTable(ctx, target));
        dst = std::move(nt);
      }
    }
  }
  RETURN_IF_FAIL(it.GetStatus());
  RETURN_IF_FAIL(ctx.PreCommit());
  auto compact = db.BeginContext();
  RETURN_IF_FAIL(db.CompactTableToTlcs(compact, target, false, true));
  RETURN_IF_FAIL(compact.PreCommit());
  return read.PreCommit();
}

}  // namespace tinylamb::flock
