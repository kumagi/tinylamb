// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#pragma once

#include <cstdint>
#include <filesystem>
#include <memory>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "cloud/flock/flock_grpc_includes.hpp"
#include "common/status_or.hpp"
#include "database/database.hpp"
#include "expression/statement.hpp"

namespace tinylamb::flock {

struct PlannerOptions {
  bool group_shuffle{false}, count_threshold{false};
  uint32_t world_size{2};
  std::string transfer_mode{"auto"};
  uint64_t broadcast_budget_bytes{64ULL << 20};
};

class FlockPlanner {
 public:
  using TableMap = std::unordered_map<std::string, proto::TableMeta>;

  static TableMap BuildTableMap(const std::vector<proto::TableMeta>& metas);
  static StatusOr<std::shared_ptr<SelectStatement>> ParseSelect(
      const std::string& sql);
  static StatusOr<proto::QueryPlan> CompileCatalogPlan(
      const std::string& sql, const TableMap& tables,
      const PlannerOptions& options = {});
  static StatusOr<proto::QueryPlan> CompileJoinPlan(
      const std::string& sql, const TableMap& tables,
      const PlannerOptions& options = {});
  static StatusOr<proto::QueryPlan> CompileTransferPlan(
      const std::string& sql, const TableMap& tables,
      const PlannerOptions& options = {});
  static StatusOr<std::unique_ptr<Database>> BuildShardedDatabase(
      const std::filesystem::path& source_prefix,
      const std::filesystem::path& target_prefix, uint32_t rank,
      uint32_t world_size, const std::vector<std::string>& shard_tables,
      const std::vector<std::pair<std::string, std::string>>& key_shards = {});
};

}  // namespace tinylamb::flock
