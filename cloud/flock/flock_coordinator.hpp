// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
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

class FlockCoordinator {
 public:
  explicit FlockCoordinator(std::vector<std::string> endpoints,
                            FlockTlsOptions tls_options = {});

  Status PrepareCluster(
      const std::string& source_db_prefix, const std::string& work_dir,
      const std::vector<std::string>& shard_tables,
      const std::vector<std::pair<std::string, std::string>>& key_shards = {});
  Status AttachDatabases(const std::vector<std::string>& rank_db_prefixes);
  [[nodiscard]] const FlockPlanner::TableMap& Tables() const { return tables_; }
  [[nodiscard]] uint32_t WorldSize() const {
    return static_cast<uint32_t>(endpoints_.size());
  }
  StatusOr<QueryResult> ExecutePlan(
      const proto::QueryPlan& plan,
      const std::string& transfer_mode_override = {});
  StatusOr<QueryResult> ExecuteSql(const std::string& sql,
                                   const PlannerOptions& options = {});
  StatusOr<QueryResult> ExecuteJoinSql(const std::string& sql,
                                       const PlannerOptions& options = {});
  StatusOr<QueryResult> ExecuteTransferSql(const std::string& sql,
                                           const PlannerOptions& options = {});
  void ShutdownAll();

 private:
  Status ValidateCluster() const;
  Status ConnectTopology();
  Status LoadClusterRanks(
      std::string_view op, bool seq,
      const std::function<void(uint32_t, proto::LoadDatabaseRequest*)>& fill);
  using CompileFn = StatusOr<proto::QueryPlan> (*)(
      const std::string&, const FlockPlanner::TableMap&, const PlannerOptions&);
  StatusOr<QueryResult> CompileAndExecute(const std::string& sql,
                                          const PlannerOptions& opt,
                                          CompileFn fn, bool pass_mode = false);

  std::vector<std::string> endpoints_;
  FlockTlsOptions tls_options_;
  Status init_status_{Status::kSuccess};
  std::vector<std::unique_ptr<proto::FlockNode::Stub>> stubs_;
  FlockPlanner::TableMap tables_;
  std::atomic<uint64_t> next_attempt_{1};
};

}  // namespace tinylamb::flock
