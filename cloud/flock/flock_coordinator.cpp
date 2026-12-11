// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#include "cloud/flock/flock_coordinator.hpp"

#include <grpcpp/grpcpp.h>

#include <chrono>
#include <filesystem>
#include <future>
#include <stdexcept>

#include "cloud/flock/flock_proto_util.hpp"

namespace tinylamb::flock {

namespace {
using Clock = std::chrono::steady_clock;
constexpr int kMaxGrpcMessageBytes = 64 * 1024 * 1024;
}  // namespace

FlockCoordinator::FlockCoordinator(std::vector<std::string> endpoints)
    : endpoints_(std::move(endpoints)) {
  if (endpoints_.empty() || endpoints_.size() > 64) {
    throw std::runtime_error("cluster size must be between 1 and 64");
  }
  grpc::ChannelArguments args;
  args.SetMaxReceiveMessageSize(kMaxGrpcMessageBytes);
  args.SetMaxSendMessageSize(kMaxGrpcMessageBytes);
  stubs_.reserve(endpoints_.size());
  for (const auto& ep : endpoints_) {
    auto ch = grpc::CreateCustomChannel(
        ep, grpc::InsecureChannelCredentials(), args);
    stubs_.push_back(proto::FlockNode::NewStub(ch));
  }
}

void FlockCoordinator::ConnectTopology() {
  const uint32_t n = WorldSize();
  std::vector<std::future<void>> futs;
  futs.reserve(n);
  for (uint32_t r = 0; r < n; ++r) {
    futs.push_back(std::async(std::launch::async, [this, r]() {
      grpc::ClientContext ctx;
      proto::SetTopologyRequest req;
      req.set_rank(r);
      for (const auto& ep : endpoints_) {
        req.add_endpoints(ep);
      }
      proto::SetTopologyResponse resp;
      grpc::Status st = stubs_[r]->SetTopology(&ctx, req, &resp);
      if (!st.ok() || !resp.ok()) {
        throw std::runtime_error("SetTopology failed on rank " +
                                 std::to_string(r) + ": " +
                                 st.error_message() + " " + resp.error());
      }
    }));
  }
  for (auto& f : futs) {
    f.get();
  }
}

void FlockCoordinator::PrepareCluster(
    const std::string& source_db_prefix, const std::string& work_dir,
    const std::vector<std::string>& shard_tables,
    const std::vector<std::pair<std::string, std::string>>& key_shards) {
  const uint32_t n = WorldSize();
  auto load_rank = [&](uint32_t r) -> std::vector<proto::TableMeta> {
    grpc::ClientContext ctx;
    proto::LoadDatabaseRequest req;
    req.set_rank(r);
    req.set_world_size(n);
    std::filesystem::path rank_dir =
        std::filesystem::path(work_dir) / ("rank-" + std::to_string(r));
    req.set_db_prefix((rank_dir / "data").string());
    req.set_source_db_prefix(source_db_prefix);
    for (const auto& t : shard_tables) {
      req.add_shard_tables(t);
    }
    for (const auto& [t, k] : key_shards) {
      auto* ks = req.add_key_shards();
      ks->set_table(t);
      ks->set_key_column(k);
    }
    proto::LoadDatabaseResponse resp;
    grpc::Status st = stubs_[r]->LoadDatabase(&ctx, req, &resp);
    if (!st.ok() || !resp.ok()) {
      throw std::runtime_error("LoadDatabase failed on rank " +
                               std::to_string(r) + ": " + st.error_message() +
                               " " + resp.error());
    }
    return std::vector<proto::TableMeta>(resp.tables().begin(),
                                         resp.tables().end());
  };

  std::vector<proto::TableMeta> metas;
  if (!source_db_prefix.empty()) {
    // Serialize when sharding from a shared source DB prefix because tinylamb
    // holds an exclusive lock on an open database file.
    for (uint32_t r = 0; r < n; ++r) {
      auto m = load_rank(r);
      if (r == 0) {
        metas = std::move(m);
      }
    }
  } else {
    std::vector<std::future<std::vector<proto::TableMeta>>> futs;
    futs.reserve(n);
    for (uint32_t r = 0; r < n; ++r) {
      futs.push_back(std::async(std::launch::async, load_rank, r));
    }
    for (uint32_t r = 0; r < n; ++r) {
      auto m = futs[r].get();
      if (r == 0) {
        metas = std::move(m);
      }
    }
  }
  tables_ = FlockPlanner::BuildTableMap(metas);
  ConnectTopology();
}

void FlockCoordinator::AttachDatabases(
    const std::vector<std::string>& rank_db_prefixes) {
  const uint32_t n = WorldSize();
  if (rank_db_prefixes.size() != n) {
    throw std::runtime_error("rank_db_prefixes size must match cluster size");
  }
  std::vector<std::future<std::vector<proto::TableMeta>>> futs;
  futs.reserve(n);
  for (uint32_t r = 0; r < n; ++r) {
    futs.push_back(std::async(std::launch::async, [&, r]() {
      grpc::ClientContext ctx;
      proto::LoadDatabaseRequest req;
      req.set_rank(r);
      req.set_world_size(n);
      req.set_db_prefix(rank_db_prefixes[r]);
      proto::LoadDatabaseResponse resp;
      grpc::Status st = stubs_[r]->LoadDatabase(&ctx, req, &resp);
      if (!st.ok() || !resp.ok()) {
        throw std::runtime_error("AttachDatabases failed on rank " +
                                 std::to_string(r) + ": " +
                                 st.error_message() + " " + resp.error());
      }
      return std::vector<proto::TableMeta>(resp.tables().begin(),
                                           resp.tables().end());
    }));
  }
  std::vector<proto::TableMeta> metas;
  for (uint32_t r = 0; r < n; ++r) {
    auto m = futs[r].get();
    if (r == 0) {
      metas = std::move(m);
    }
  }
  tables_ = FlockPlanner::BuildTableMap(metas);
  ConnectTopology();
}

QueryResult FlockCoordinator::ExecutePlan(
    const proto::QueryPlan& plan, const std::string& transfer_mode_override) {
  const auto t0 = Clock::now();
  const uint64_t attempt = next_attempt_++;
  const uint32_t n = WorldSize();

  std::vector<std::future<proto::ExecuteQueryResponse>> futs;
  futs.reserve(n);
  for (uint32_t r = 0; r < n; ++r) {
    futs.push_back(std::async(std::launch::async, [&, r]() {
      grpc::ClientContext ctx;
      proto::ExecuteQueryRequest req;
      req.set_attempt(attempt);
      *req.mutable_plan() = plan;
      if (!transfer_mode_override.empty()) {
        req.set_transfer_mode_override(transfer_mode_override);
      }
      proto::ExecuteQueryResponse resp;
      grpc::Status st = stubs_[r]->ExecuteQuery(&ctx, req, &resp);
      if (!st.ok() || !resp.ok()) {
        throw std::runtime_error("ExecuteQuery failed on rank " +
                                 std::to_string(r) + ": " +
                                 st.error_message() + " " + resp.error());
      }
      return resp;
    }));
  }

  QueryResult out;
  int64_t total_mapped = 0;
  int64_t total_received = 0;
  int64_t total_bytes_sent = 0;
  int64_t total_bytes_received = 0;
  int64_t join_count_sum = 0;
  const bool join_count_only =
      (plan.strategy() == "shards-join" && plan.join_plan().count_only());

  for (uint32_t r = 0; r < n; ++r) {
    auto resp = futs[r].get();
    const auto& st = resp.stats();
    if (st.mapped_rows() != st.cross_rows() + st.local_rows()) {
      throw std::runtime_error("inconsistent shuffle counters on rank " +
                               std::to_string(r));
    }
    total_mapped += static_cast<int64_t>(st.mapped_rows());
    total_received += static_cast<int64_t>(st.received_rows());
    total_bytes_sent += static_cast<int64_t>(st.peer_bytes_sent());
    total_bytes_received += static_cast<int64_t>(st.peer_bytes_received());
    if (r == 0) {
      out.strategy = st.effective_strategy().empty() ? plan.strategy()
                                                     : st.effective_strategy();
    }
    out.worker_stats.push_back(st);

    if (join_count_only) {
      if (resp.rows_size() != 1 || resp.rows(0).values_size() != 1) {
        throw std::runtime_error("missing local JOIN count");
      }
      join_count_sum += resp.rows(0).values(0).int_value();
    } else {
      for (const auto& pr : resp.rows()) {
        out.rows.push_back(ProtoToRow(pr));
      }
    }
  }

  if (total_mapped != total_received) {
    throw std::runtime_error("incomplete shuffle: mapped=" +
                             std::to_string(total_mapped) +
                             " received=" + std::to_string(total_received));
  }
  if (total_bytes_sent != total_bytes_received) {
    throw std::runtime_error(
        "inconsistent shuffle byte counts: sent=" +
        std::to_string(total_bytes_sent) +
        " received=" + std::to_string(total_bytes_received));
  }
  if (join_count_only) {
    out.rows.push_back(Row({Value(join_count_sum)}));
  }
  out.wall_us = static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - t0)
          .count());
  return out;
}

QueryResult FlockCoordinator::ExecuteSql(const std::string& sql,
                                         const PlannerOptions& options) {
  PlannerOptions opt = options;
  opt.world_size = WorldSize();
  auto plan = FlockPlanner::CompileCatalogPlan(sql, tables_, opt);
  return ExecutePlan(plan);
}

QueryResult FlockCoordinator::ExecuteJoinSql(const std::string& sql,
                                             const PlannerOptions& options) {
  PlannerOptions opt = options;
  opt.world_size = WorldSize();
  auto plan = FlockPlanner::CompileJoinPlan(sql, tables_, opt);
  return ExecutePlan(plan);
}

QueryResult FlockCoordinator::ExecuteTransferSql(
    const std::string& sql, const PlannerOptions& options) {
  PlannerOptions opt = options;
  opt.world_size = WorldSize();
  auto plan = FlockPlanner::CompileTransferPlan(sql, tables_, opt);
  return ExecutePlan(plan, opt.transfer_mode);
}

void FlockCoordinator::ShutdownAll() {
  for (uint32_t r = 0; r < stubs_.size(); ++r) {
    grpc::ClientContext ctx;
    proto::ShutdownRequest req;
    proto::ShutdownResponse resp;
    stubs_[r]->Shutdown(&ctx, req, &resp);
  }
}

}  // namespace tinylamb::flock
