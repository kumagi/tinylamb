// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "cloud/flock/flock_planner.hpp"
#include "cloud/flock/flock_tls.hpp"
#include "cloud/flock/proto/flock.grpc.pb.h"
#include "common/status_or.hpp"
#include "type/row.hpp"

namespace tinylamb::flock {

struct QueryResult {
  std::string strategy;
  std::vector<Row> rows;
  uint64_t wall_us{0};
  std::vector<proto::ExecutionStats> worker_stats;
};

// Pure C++ gRPC coordinator replacing coordinator.py.
// Connects to N persistent FlockNode gRPC endpoints, installs sharded
// databases, compiles SQL queries via FlockPlanner, dispatches ExecuteQuery
// concurrently across all ranks, and verifies shuffle conservation.
class FlockCoordinator {
 public:
  explicit FlockCoordinator(std::vector<std::string> endpoints,
                            FlockTlsOptions tls_options = {});

  // Load or build sharded databases on all ranks and establish the peer mesh.
  Status PrepareCluster(
      const std::string& source_db_prefix, const std::string& work_dir,
      const std::vector<std::string>& shard_tables,
      const std::vector<std::pair<std::string, std::string>>& key_shards = {});

  // Load pre-built per-rank DB prefixes and establish the peer mesh.
  Status AttachDatabases(const std::vector<std::string>& rank_db_prefixes);

  [[nodiscard]] const FlockPlanner::TableMap& Tables() const { return tables_; }
  [[nodiscard]] uint32_t WorldSize() const {
    return static_cast<uint32_t>(endpoints_.size());
  }

  // Execute a precompiled QueryPlan across all ranks.
  StatusOr<QueryResult> ExecutePlan(
      const proto::QueryPlan& plan,
      const std::string& transfer_mode_override = {});

  // Compile and execute a catalog SELECT query.
  StatusOr<QueryResult> ExecuteSql(const std::string& sql,
                                   const PlannerOptions& options = {});

  // Compile and execute a 2-table sharded JOIN query.
  StatusOr<QueryResult> ExecuteJoinSql(const std::string& sql,
                                       const PlannerOptions& options = {});

  // Compile and execute a predicate-transfer INT64 join tree query.
  StatusOr<QueryResult> ExecuteTransferSql(const std::string& sql,
                                           const PlannerOptions& options = {});

  // Gracefully shut down all connected nodes.
  void ShutdownAll();

 private:
  Status ValidateCluster() const;
  Status ConnectTopology();

  std::vector<std::string> endpoints_;
  FlockTlsOptions tls_options_;
  Status init_status_{Status::kSuccess};
  std::vector<std::unique_ptr<proto::FlockNode::Stub>> stubs_;
  FlockPlanner::TableMap tables_;
  std::atomic<uint64_t> next_attempt_{1};
};

}  // namespace tinylamb::flock
