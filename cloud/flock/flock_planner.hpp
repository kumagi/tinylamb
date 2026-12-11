// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#pragma once

#include <cstdint>
#include <filesystem>
#include <string>
#include <unordered_map>
#include <vector>

#include "cloud/flock/proto/flock.pb.h"
#include "database/database.hpp"
#include "query/statement.hpp"

namespace tinylamb::flock {

struct PlannerOptions {
  bool group_shuffle{false};
  bool count_threshold{false};
  uint32_t world_size{2};
  std::string transfer_mode{"both"};  // "off", "forward", "both"
  uint64_t broadcast_budget_bytes{64ULL << 20};
};

// Pure C++ distributed SQL planner replacing sqlglot-based catalog_snapshot.py,
// aggregate_plan.py, exchange_plan.py, union_plan.py, group_traffic.py,
// transfer_plan.py, and join.py. Uses tinylamb's native GoogleSqlFrontend +
// SelectStatement AST.
class FlockPlanner {
 public:
  using TableMap = std::unordered_map<std::string, proto::TableMeta>;

  static TableMap BuildTableMap(const std::vector<proto::TableMeta>& metas);

  static std::shared_ptr<SelectStatement> ParseSelect(const std::string& sql);

  // Compile a general SELECT query into a distributed QueryPlan.
  static proto::QueryPlan CompileCatalogPlan(const std::string& sql,
                                             const TableMap& tables,
                                             const PlannerOptions& options = {});

  // Compile a 2-table equijoin query into a shards-join QueryPlan
  // (automatically selecting "broadcast" or "shuffle").
  static proto::QueryPlan CompileJoinPlan(const std::string& sql,
                                          const TableMap& tables,
                                          const PlannerOptions& options = {});

  // Compile an INT64 equijoin tree query with COUNT/SUM aggregates into a
  // sharded-transfer QueryPlan (predicate transfer with Bloom/Exact filters).
  static proto::QueryPlan CompileTransferPlan(
      const std::string& sql, const TableMap& tables,
      const PlannerOptions& options = {});

  // Create a private per-rank sharded database from a quiescent source DB
  // completely in-process (zero subprocess spawning).
  static void BuildShardedDatabase(
      const std::filesystem::path& source_prefix,
      const std::filesystem::path& target_prefix, uint32_t rank,
      uint32_t world_size, const std::vector<std::string>& shard_tables,
      const std::vector<std::pair<std::string, std::string>>& key_shards = {});
};

}  // namespace tinylamb::flock
