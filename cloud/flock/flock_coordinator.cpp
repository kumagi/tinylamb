// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#include "cloud/flock/flock_coordinator.hpp"

#include <grpcpp/grpcpp.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <filesystem>

#include "cloud/flock/flock_proto_util.hpp"
#include "common/constants.hpp"
#include "common/log_message.hpp"
#include "common/parallel_work.hpp"

namespace tinylamb::flock {

namespace {
using Clock = std::chrono::steady_clock;
constexpr int kMaxGrpcMessageBytes = 64 * 1024 * 1024;
constexpr std::chrono::seconds kCoordRpcTimeout{300};

void SetRpcDeadline(grpc::ClientContext* ctx) {
  ctx->set_deadline(std::chrono::system_clock::now() + kCoordRpcTimeout);
}

StatusCode MapGrpcErrorCode(const grpc::Status& st, StatusCode fallback) {
  switch (st.error_code()) {
    case grpc::StatusCode::INVALID_ARGUMENT:
    case grpc::StatusCode::OUT_OF_RANGE:
      return StatusCode::kInvalidArgument;
    case grpc::StatusCode::NOT_FOUND:
      return StatusCode::kNotExists;
    case grpc::StatusCode::ALREADY_EXISTS:
      return StatusCode::kAlreadyExists;
    case grpc::StatusCode::UNIMPLEMENTED:
      return StatusCode::kNotImplemented;
    case grpc::StatusCode::RESOURCE_EXHAUSTED:
      return StatusCode::kMemoryLimitExceeded;
    case grpc::StatusCode::ABORTED:
    case grpc::StatusCode::FAILED_PRECONDITION:
      return StatusCode::kConflicts;
    case grpc::StatusCode::CANCELLED:
    case grpc::StatusCode::DEADLINE_EXCEEDED:
      return StatusCode::kQueryCanceled;
    case grpc::StatusCode::DATA_LOSS:
      return StatusCode::kCorrupt;
    case grpc::StatusCode::UNAVAILABLE:
      return StatusCode::kIOError;
    default:
      return fallback;
  }
}

Status MakeFlockRpcError(std::string_view op, uint32_t rank,
                         const grpc::Status& st, std::string_view app_err,
                         StatusCode fallback) {
  const StatusCode code = !st.ok()
                              ? MapGrpcErrorCode(st, fallback)
                              : InferStatusCodeFromMessage(app_err, fallback);
  std::string msg = std::string(op) + " failed on rank " + std::to_string(rank);
  if (!st.error_message().empty()) {
    msg += ": ";
    msg += st.error_message();
  }
  if (!app_err.empty()) {
    msg += st.error_message().empty() ? ": " : " ";
    msg += app_err;
  }
  return StatusError(code, std::move(msg));
}
}  // namespace

FlockCoordinator::FlockCoordinator(std::vector<std::string> endpoints,
                                   FlockTlsOptions tls_options)
    : endpoints_(std::move(endpoints)), tls_options_(std::move(tls_options)) {
  if (endpoints_.empty() || endpoints_.size() > 64) {
    init_status_ = StatusError(StatusCode::kInvalidArgument,
                               "cluster size must be between 1 and 64");
    return;
  }
  grpc::ChannelArguments base_args;
  base_args.SetMaxReceiveMessageSize(kMaxGrpcMessageBytes);
  base_args.SetMaxSendMessageSize(kMaxGrpcMessageBytes);
  stubs_.reserve(endpoints_.size());
  for (const auto& ep : endpoints_) {
    grpc::ChannelArguments ep_args = base_args;
    auto creds_or = BuildFlockChannelCredentials(ep, tls_options_, &ep_args);
    if (!creds_or.HasValue()) {
      init_status_ = creds_or.GetStatus();
      stubs_.clear();
      return;
    }
    auto ch = grpc::CreateCustomChannel(ep, creds_or.MoveValue(), ep_args);
    stubs_.push_back(proto::FlockNode::NewStub(ch));
  }
}

Status FlockCoordinator::ValidateCluster() const {
  RETURN_IF_FAIL(init_status_);
  if (endpoints_.empty() || endpoints_.size() > 64 ||
      stubs_.size() != endpoints_.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "cluster size must be between 1 and 64");
  }
  return Status::kSuccess;
}

Status FlockCoordinator::ConnectTopology() {
  RETURN_IF_FAIL(ValidateCluster());
  const uint32_t n = WorldSize();
  std::vector<Status> statuses(n, Status::kSuccess);
  RETURN_IF_FAIL(RunParallelTasks(n, [&](size_t idx) {
    const auto r = static_cast<uint32_t>(idx);
    grpc::ClientContext ctx;
    SetRpcDeadline(&ctx);
    proto::SetTopologyRequest req;
    req.set_rank(r);
    for (const auto& ep : endpoints_) {
      req.add_endpoints(ep);
    }
    proto::SetTopologyResponse resp;
    grpc::Status st = stubs_[r]->SetTopology(&ctx, req, &resp);
    if (!st.ok() || !resp.ok()) {
      statuses[r] = MakeFlockRpcError("SetTopology", r, st, resp.error(),
                                      StatusCode::kIOError);
    }
  }));
  for (const Status& st : statuses) {
    RETURN_IF_FAIL(st);
  }
  return Status::kSuccess;
}

Status FlockCoordinator::PrepareCluster(
    const std::string& source_db_prefix, const std::string& work_dir,
    const std::vector<std::string>& shard_tables,
    const std::vector<std::pair<std::string, std::string>>& key_shards) {
  RETURN_IF_FAIL(ValidateCluster());
  const uint32_t n = WorldSize();
  auto load_rank = [&](uint32_t r) -> StatusOr<std::vector<proto::TableMeta>> {
    grpc::ClientContext ctx;
    SetRpcDeadline(&ctx);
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
      return MakeFlockRpcError("LoadDatabase", r, st, resp.error(),
                               StatusCode::kIOError);
    }
    return std::vector<proto::TableMeta>{resp.tables().begin(),
                                         resp.tables().end()};
  };

  std::vector<proto::TableMeta> metas;
  if (!source_db_prefix.empty()) {
    // Serialize when sharding from a shared source DB prefix because tinylamb
    // holds an exclusive lock on an open database file.
    for (uint32_t r = 0; r < n; ++r) {
      ASSIGN_OR_RETURN(std::vector<proto::TableMeta>, m, load_rank(r));
      if (r == 0) {
        metas = std::move(m);
      }
    }
  } else {
    std::vector<StatusOr<std::vector<proto::TableMeta>>> results;
    results.reserve(n);
    for (uint32_t r = 0; r < n; ++r) {
      results.emplace_back(Status::kUnknown);
    }
    RETURN_IF_FAIL(RunParallelTasks(n, [&](size_t idx) {
      results[idx] = load_rank(static_cast<uint32_t>(idx));
    }));
    for (uint32_t r = 0; r < n; ++r) {
      if (!results[r].HasValue()) {
        return results[r].GetStatus();
      }
      if (r == 0) {
        metas = std::move(results[r]).MoveValue();
      }
    }
  }
  tables_ = FlockPlanner::BuildTableMap(metas);
  return ConnectTopology();
}

Status FlockCoordinator::AttachDatabases(
    const std::vector<std::string>& rank_db_prefixes) {
  RETURN_IF_FAIL(ValidateCluster());
  const uint32_t n = WorldSize();
  if (rank_db_prefixes.size() != n) {
    return StatusError(StatusCode::kInvalidArgument,
                       "rank_db_prefixes size must match cluster size");
  }
  std::vector<StatusOr<std::vector<proto::TableMeta>>> results;
  results.reserve(n);
  for (uint32_t r = 0; r < n; ++r) {
    results.emplace_back(Status::kUnknown);
  }
  RETURN_IF_FAIL(RunParallelTasks(n, [&](size_t idx) {
    const auto r = static_cast<uint32_t>(idx);
    grpc::ClientContext ctx;
    SetRpcDeadline(&ctx);
    proto::LoadDatabaseRequest req;
    req.set_rank(r);
    req.set_world_size(n);
    req.set_db_prefix(rank_db_prefixes[r]);
    proto::LoadDatabaseResponse resp;
    grpc::Status st = stubs_[r]->LoadDatabase(&ctx, req, &resp);
    if (!st.ok() || !resp.ok()) {
      results[r] = MakeFlockRpcError("AttachDatabases", r, st, resp.error(),
                                     StatusCode::kIOError);
      return;
    }
    results[r] = std::vector<proto::TableMeta>{resp.tables().begin(),
                                               resp.tables().end()};
  }));
  std::vector<proto::TableMeta> metas;
  for (uint32_t r = 0; r < n; ++r) {
    if (!results[r].HasValue()) {
      return results[r].GetStatus();
    }
    if (r == 0) {
      metas = std::move(results[r]).MoveValue();
    }
  }
  tables_ = FlockPlanner::BuildTableMap(metas);
  return ConnectTopology();
}

StatusOr<QueryResult> FlockCoordinator::ExecutePlan(
    const proto::QueryPlan& plan, const std::string& transfer_mode_override) {
  RETURN_IF_FAIL(ValidateCluster());
  const auto t0 = Clock::now();
  const uint64_t attempt =
      next_attempt_.fetch_add(1, std::memory_order_relaxed);
  const uint32_t n = WorldSize();

  // All ranks participate in collective FlockExchange barriers concurrently, so
  // dispatch every ExecuteQuery RPC asynchronously on one CompletionQueue
  // instead of a bounded thread pool (which can deadlock if pool < world_size).
  struct PendingExecuteRpc {
    grpc::ClientContext ctx;
    proto::ExecuteQueryRequest req;
    proto::ExecuteQueryResponse resp;
    grpc::Status grpc_status;
    std::unique_ptr<
        grpc::ClientAsyncResponseReader<proto::ExecuteQueryResponse>>
        reader;
    std::atomic<bool> done{false};
  };
  grpc::CompletionQueue cq;
  std::vector<PendingExecuteRpc> rpcs(n);
  for (uint32_t r = 0; r < n; ++r) {
    SetRpcDeadline(&rpcs[r].ctx);
    rpcs[r].req.set_attempt(attempt);
    *rpcs[r].req.mutable_plan() = plan;
    if (!transfer_mode_override.empty()) {
      rpcs[r].req.set_transfer_mode_override(transfer_mode_override);
    }
    rpcs[r].reader =
        stubs_[r]->PrepareAsyncExecuteQuery(&rpcs[r].ctx, rpcs[r].req, &cq);
    rpcs[r].reader->StartCall();
    rpcs[r].reader->Finish(
        &rpcs[r].resp, &rpcs[r].grpc_status,
        reinterpret_cast<void*>(static_cast<uintptr_t>(r) + 1));
  }

  Status first_failure = Status::kSuccess;
  uint32_t completed = 0;
  void* tag = nullptr;
  bool cq_ok = false;
  while (completed < n && cq.Next(&tag, &cq_ok)) {
    const auto idx =
        static_cast<uint32_t>(reinterpret_cast<uintptr_t>(tag) - 1);
    ++completed;
    if (idx < n) {
      rpcs[idx].done.store(true, std::memory_order_release);
      if (first_failure.ok() &&
          (!rpcs[idx].grpc_status.ok() || !rpcs[idx].resp.ok())) {
        first_failure = MakeFlockRpcError(
            "ExecuteQuery", idx, rpcs[idx].grpc_status, rpcs[idx].resp.error(),
            StatusCode::kRuntimeError);
        for (uint32_t other = 0; other < n; ++other) {
          if (other != idx &&
              !rpcs[other].done.load(std::memory_order_acquire)) {
            rpcs[other].ctx.TryCancel();
          }
        }
      }
    }
  }
  cq.Shutdown();
  while (cq.Next(&tag, &cq_ok)) {
  }
  RETURN_IF_FAIL(first_failure);

  QueryResult out;
  int64_t total_mapped = 0;
  int64_t total_received = 0;
  int64_t total_bytes_sent = 0;
  int64_t total_bytes_received = 0;
  int64_t join_count_sum = 0;
  const bool join_count_only =
      (plan.strategy() == "shards-join" && plan.join_plan().count_only());

  if (!join_count_only) {
    size_t total_rows = 0;
    for (uint32_t r = 0; r < n; ++r) {
      total_rows += static_cast<size_t>(rpcs[r].resp.rows_size());
    }
    out.rows.reserve(total_rows);
  }
  out.worker_stats.reserve(n);

  for (uint32_t r = 0; r < n; ++r) {
    const auto& resp = rpcs[r].resp;
    const auto& st = resp.stats();
    if (st.mapped_rows() != st.cross_rows() + st.local_rows()) {
      return StatusError(
          StatusCode::kCorrupt,
          "inconsistent shuffle counters on rank " + std::to_string(r));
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
        return StatusError(StatusCode::kCorrupt, "missing local JOIN count");
      }
      join_count_sum += resp.rows(0).values(0).int_value();
    } else {
      for (const auto& pr : resp.rows()) {
        out.rows.push_back(ProtoToRow(pr));
      }
    }
  }

  if (total_mapped != total_received) {
    return StatusError(
        StatusCode::kCorrupt,
        "incomplete shuffle: mapped=" + std::to_string(total_mapped) +
            " received=" + std::to_string(total_received));
  }
  if (total_bytes_sent != total_bytes_received) {
    return StatusError(StatusCode::kCorrupt,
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

StatusOr<QueryResult> FlockCoordinator::ExecuteSql(
    const std::string& sql, const PlannerOptions& options) {
  RETURN_IF_FAIL(ValidateCluster());
  PlannerOptions opt = options;
  opt.world_size = WorldSize();
  ASSIGN_OR_RETURN(proto::QueryPlan, plan,
                   FlockPlanner::CompileCatalogPlan(sql, tables_, opt));
  return ExecutePlan(plan);
}

StatusOr<QueryResult> FlockCoordinator::ExecuteJoinSql(
    const std::string& sql, const PlannerOptions& options) {
  RETURN_IF_FAIL(ValidateCluster());
  PlannerOptions opt = options;
  opt.world_size = WorldSize();
  ASSIGN_OR_RETURN(proto::QueryPlan, plan,
                   FlockPlanner::CompileJoinPlan(sql, tables_, opt));
  return ExecutePlan(plan);
}

StatusOr<QueryResult> FlockCoordinator::ExecuteTransferSql(
    const std::string& sql, const PlannerOptions& options) {
  RETURN_IF_FAIL(ValidateCluster());
  PlannerOptions opt = options;
  opt.world_size = WorldSize();
  ASSIGN_OR_RETURN(proto::QueryPlan, plan,
                   FlockPlanner::CompileTransferPlan(sql, tables_, opt));
  return ExecutePlan(plan, opt.transfer_mode);
}

void FlockCoordinator::ShutdownAll() {
  for (size_t r = 0; r < stubs_.size(); ++r) {
    grpc::ClientContext ctx;
    SetRpcDeadline(&ctx);
    proto::ShutdownRequest req;
    proto::ShutdownResponse resp;
    const grpc::Status st = stubs_[r]->Shutdown(&ctx, req, &resp);
    if (!st.ok() || !resp.ok()) {
      LOG(WARN) << "FlockCoordinator::ShutdownAll failed on rank " << r << ": "
                << st.error_message();
    }
  }
}

}  // namespace tinylamb::flock
