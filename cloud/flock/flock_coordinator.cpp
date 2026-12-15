// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#include "cloud/flock/flock_coordinator.hpp"

#include <chrono>
#include <cstdint>
#include <filesystem>

#include "cloud/flock/flock_grpc_includes.hpp"
#include "cloud/flock/flock_proto_util.hpp"
#include "common/constants.hpp"
#include "common/log_message.hpp"

namespace tinylamb::flock {

namespace {
using Clock = std::chrono::steady_clock;

template <typename Req, typename Resp, typename RpcFn>
Status CallRankRpc(proto::FlockNode::Stub* stub, std::string_view op,
                   uint32_t r, const Req& req, Resp* resp, RpcFn rpc_fn) {
  grpc::ClientContext ctx;
  SetRpcDeadline(&ctx);
  grpc::Status st = (stub->*rpc_fn)(&ctx, req, resp);
  if (st.ok() && resp->ok()) {
    return Status::kSuccess;
  }
  std::string_view err;
  if constexpr (requires { resp->error(); }) {
    err = resp->error();
  }
  return MakeFlockRpcError(op, r, st, err, StatusCode::kIOError);
}
}  // namespace

FlockCoordinator::FlockCoordinator(std::vector<std::string> endpoints,
                                   FlockTlsOptions tls_options)
    : endpoints_(std::move(endpoints)), tls_options_(std::move(tls_options)) {
  if (endpoints_.empty() || endpoints_.size() > 64) {
    init_status_ = Inv("cluster size 1..64");
    return;
  }
  stubs_.reserve(endpoints_.size());
  for (const auto& ep : endpoints_) {
    auto s = NewFlockStub(ep, tls_options_);
    if (!s.HasValue()) {
      init_status_ = s.GetStatus();
      stubs_.clear();
      return;
    }
    stubs_.push_back(s.MoveValue());
  }
}

Status FlockCoordinator::ValidateCluster() const {
  RETURN_IF_FAIL(init_status_);
  return Require(!endpoints_.empty() && endpoints_.size() <= 64 &&
                     stubs_.size() == endpoints_.size(),
                 "cluster size 1..64");
}

Status FlockCoordinator::ConnectTopology() {
  RETURN_IF_FAIL(ValidateCluster());
  return RunAllRanksParallel(WorldSize(), [&](uint32_t r) {
    proto::SetTopologyRequest req;
    req.set_rank(r);
    for (const auto& ep : endpoints_) {
      req.add_endpoints(ep);
    }
    proto::SetTopologyResponse resp;
    return CallRankRpc(stubs_[r].get(), "SetTopology", r, req, &resp,
                       &proto::FlockNode::Stub::SetTopology);
  });
}

Status FlockCoordinator::LoadClusterRanks(
    std::string_view op, bool seq,
    const std::function<void(uint32_t, proto::LoadDatabaseRequest*)>& fill) {
  RETURN_IF_FAIL(ValidateCluster());
  const uint32_t n = WorldSize();
  std::vector<proto::TableMeta> rank0_metas;
  auto load_one = [&](uint32_t r) -> Status {
    proto::LoadDatabaseRequest req;
    req.set_rank(r);
    req.set_world_size(n);
    fill(r, &req);
    proto::LoadDatabaseResponse resp;
    RETURN_IF_FAIL(CallRankRpc(stubs_[r].get(), op, r, req, &resp,
                               &proto::FlockNode::Stub::LoadDatabase));
    if (r == 0) {
      rank0_metas.assign(resp.tables().begin(), resp.tables().end());
    }
    return Status::kSuccess;
  };
  if (seq) {
    // Serialize when sharding from a shared source DB (exclusive DB lock).
    for (uint32_t r = 0; r < n; ++r) {
      RETURN_IF_FAIL(load_one(r));
    }
  } else {
    RETURN_IF_FAIL(RunAllRanksParallel(n, load_one));
  }
  tables_ = FlockPlanner::BuildTableMap(rank0_metas);
  return ConnectTopology();
}

Status FlockCoordinator::PrepareCluster(
    const std::string& source_db_prefix, const std::string& work_dir,
    const std::vector<std::string>& shard_tables,
    const std::vector<std::pair<std::string, std::string>>& key_shards) {
  return LoadClusterRanks(
      "LoadDatabase", !source_db_prefix.empty(),
      [&](uint32_t r, proto::LoadDatabaseRequest* req) {
        req->set_db_prefix((std::filesystem::path(work_dir) /
                            ("rank-" + std::to_string(r)) / "data")
                               .string());
        req->set_source_db_prefix(source_db_prefix);
        for (const auto& t : shard_tables) {
          req->add_shard_tables(t);
        }
        for (const auto& [t, k] : key_shards) {
          auto* ks = req->add_key_shards();
          ks->set_table(t);
          ks->set_key_column(k);
        }
      });
}

Status FlockCoordinator::AttachDatabases(
    const std::vector<std::string>& rank_db_prefixes) {
  RETURN_IF_FAIL(ValidateCluster());
  RETURN_IF_FAIL(Require(rank_db_prefixes.size() == WorldSize(),
                         "rank_db_prefixes mismatch"));
  return LoadClusterRanks("AttachDatabases", false,
                          [&](uint32_t r, proto::LoadDatabaseRequest* req) {
                            req->set_db_prefix(rank_db_prefixes[r]);
                          });
}

StatusOr<QueryResult> FlockCoordinator::ExecutePlan(
    const proto::QueryPlan& plan, const std::string& transfer_mode_override) {
  RETURN_IF_FAIL(ValidateCluster());
  const auto t0 = Clock::now();
  const uint64_t attempt =
      next_attempt_.fetch_add(1, std::memory_order_relaxed);
  const uint32_t n = WorldSize();

  struct PendingRpc {
    using Reader = grpc::ClientAsyncResponseReader<proto::ExecuteQueryResponse>;
    grpc::ClientContext ctx;
    proto::ExecuteQueryRequest req;
    proto::ExecuteQueryResponse resp;
    grpc::Status grpc_st;
    std::unique_ptr<Reader> rdr;
    bool done{false};
  };
  grpc::CompletionQueue cq;
  std::vector<PendingRpc> rpcs(n);
  for (uint32_t r = 0; r < n; ++r) {
    SetRpcDeadline(&rpcs[r].ctx);
    rpcs[r].req.set_attempt(attempt);
    *rpcs[r].req.mutable_plan() = plan;
    if (!transfer_mode_override.empty()) {
      rpcs[r].req.set_transfer_mode_override(transfer_mode_override);
    }
    rpcs[r].rdr =
        stubs_[r]->PrepareAsyncExecuteQuery(&rpcs[r].ctx, rpcs[r].req, &cq);
    rpcs[r].rdr->StartCall();
    rpcs[r].rdr->Finish(&rpcs[r].resp, &rpcs[r].grpc_st,
                        reinterpret_cast<void*>(static_cast<uintptr_t>(r) + 1));
  }

  Status first_err = Status::kSuccess;
  void* tag = nullptr;
  bool cq_ok = false;
  for (uint32_t done = 0; done < n && cq.Next(&tag, &cq_ok); ++done) {
    const auto idx =
        static_cast<uint32_t>(reinterpret_cast<uintptr_t>(tag) - 1);
    if (idx >= n) {
      continue;
    }
    rpcs[idx].done = true;
    if (first_err.ok() && (!rpcs[idx].grpc_st.ok() || !rpcs[idx].resp.ok())) {
      first_err =
          MakeFlockRpcError("ExecuteQuery", idx, rpcs[idx].grpc_st,
                            rpcs[idx].resp.error(), StatusCode::kRuntimeError);
      for (uint32_t o = 0; o < n; ++o) {
        if (o != idx && !rpcs[o].done) {
          rpcs[o].ctx.TryCancel();
        }
      }
    }
  }
  cq.Shutdown();
  while (cq.Next(&tag, &cq_ok)) {
  }
  RETURN_IF_FAIL(first_err);

  QueryResult out;
  int64_t mapped = 0, received = 0, sent_b = 0, recv_b = 0, count_sum = 0;
  const bool join_cnt =
      plan.strategy() == "shards-join" && plan.join_plan().count_only();
  out.worker_stats.reserve(n);
  for (uint32_t r = 0; r < n; ++r) {
    const auto& resp = rpcs[r].resp;
    const auto& st = resp.stats();
    if (st.mapped_rows() != st.cross_rows() + st.local_rows()) {
      return StatusError(StatusCode::kCorrupt, "bad shuffle counters");
    }
    mapped += static_cast<int64_t>(st.mapped_rows());
    received += static_cast<int64_t>(st.received_rows());
    sent_b += static_cast<int64_t>(st.peer_bytes_sent());
    recv_b += static_cast<int64_t>(st.peer_bytes_received());
    if (r == 0) {
      out.strategy = st.effective_strategy().empty() ? plan.strategy()
                                                     : st.effective_strategy();
    }
    out.worker_stats.push_back(st);
    if (join_cnt) {
      if (resp.rows_size() != 1 || resp.rows(0).values_size() != 1) {
        return StatusError(StatusCode::kCorrupt, "missing JOIN count");
      }
      count_sum += resp.rows(0).values(0).int_value();
    } else {
      for (const auto& pr : resp.rows()) {
        out.rows.push_back(ProtoToRow(pr));
      }
    }
  }
  if (mapped != received || sent_b != recv_b) {
    return StatusError(StatusCode::kCorrupt, "shuffle conservation mismatch");
  }
  if (join_cnt) {
    out.rows.push_back(Row({Value(count_sum)}));
  }
  out.wall_us = ElapsedUs(t0);
  return out;
}

StatusOr<QueryResult> FlockCoordinator::CompileAndExecute(
    const std::string& sql, const PlannerOptions& opt, CompileFn fn,
    bool pass_mode) {
  RETURN_IF_FAIL(ValidateCluster());
  PlannerOptions o = opt;
  o.world_size = WorldSize();
  ASSIGN_OR_RETURN(proto::QueryPlan, plan, fn(sql, tables_, o));
  return ExecutePlan(plan, pass_mode ? o.transfer_mode : "");
}

StatusOr<QueryResult> FlockCoordinator::ExecuteSql(const std::string& sql,
                                                   const PlannerOptions& opt) {
  return CompileAndExecute(sql, opt, FlockPlanner::CompileCatalogPlan);
}
StatusOr<QueryResult> FlockCoordinator::ExecuteJoinSql(
    const std::string& sql, const PlannerOptions& opt) {
  return CompileAndExecute(sql, opt, FlockPlanner::CompileJoinPlan);
}
StatusOr<QueryResult> FlockCoordinator::ExecuteTransferSql(
    const std::string& sql, const PlannerOptions& opt) {
  return CompileAndExecute(sql, opt, FlockPlanner::CompileTransferPlan, true);
}

void FlockCoordinator::ShutdownAll() {
  for (size_t r = 0; r < stubs_.size(); ++r) {
    proto::ShutdownResponse resp;
    if (auto st = CallRankRpc(
            stubs_[r].get(), "Shutdown", static_cast<uint32_t>(r),
            proto::ShutdownRequest{}, &resp, &proto::FlockNode::Stub::Shutdown);
        !st.ok()) {
      LOG(WARN) << ToString(st);
    }
  }
}

}  // namespace tinylamb::flock
