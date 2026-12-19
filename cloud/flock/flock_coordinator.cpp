// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#include "cloud/flock/flock_coordinator.hpp"

#include <chrono>
#include <cstdint>
#include <filesystem>

#include "cloud/flock/flock_exchange.hpp"
#include "cloud/flock/flock_grpc_includes.hpp"
#include "cloud/flock/flock_proto_util.hpp"
#include "common/constants.hpp"
#include "common/log_message.hpp"
#include "executor/detail/ooc/alloc_safe.hpp"
#include "executor/detail/ooc/chunk_codec.hpp"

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
  tables_.clear();
  std::vector<FlockPlanner::TableMap> catalogs(n);
  auto load_one = [&](uint32_t r) -> Status {
    proto::LoadDatabaseRequest req;
    req.set_rank(r);
    req.set_world_size(n);
    fill(r, &req);
    proto::LoadDatabaseResponse resp;
    RETURN_IF_FAIL(CallRankRpc(stubs_[r].get(), op, r, req, &resp,
                               &proto::FlockNode::Stub::LoadDatabase));
    if (resp.rank() != r) return Inv("unexpected catalog rank");
    catalogs[r] = FlockPlanner::BuildTableMap(
        {resp.tables().begin(), resp.tables().end()});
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
  for (auto& [name, meta] : catalogs.front()) {
    uint64_t rows = 0;
    for (const auto& catalog : catalogs) {
      const auto it = catalog.find(name);
      if (it == catalog.end()) return Inv("missing table on rank: " + name);
      const auto& peer = it->second;
      if (peer.full_snapshot() != meta.full_snapshot() ||
          peer.sharded() != meta.sharded() ||
          peer.replicated() != meta.replicated() ||
          !std::ranges::equal(peer.hash_keys(), meta.hash_keys()) ||
          !std::ranges::equal(peer.columns(), meta.columns()) ||
          !std::ranges::equal(peer.shuffle_key_columns(),
                              meta.shuffle_key_columns()))
        return Inv("inconsistent rank placement or columns: " + name);
      for (const auto& col : meta.columns())
        if (!peer.value_types().contains(col) ||
            !meta.value_types().contains(col) ||
            peer.value_types().at(col) != meta.value_types().at(col) ||
            !peer.column_types().contains(col) ||
            peer.column_types().at(col) != meta.column_types().at(col))
          return Inv("inconsistent rank types: " + name);
      if (__builtin_add_overflow(rows, peer.shard_rows(), &rows))
        return Inv("shard row count overflow");
    }
    if (rows) meta.set_rows(rows);
  }
  RETURN_IF_FAIL(ConnectTopology());
  tables_ = std::move(catalogs.front());
  return Status::kSuccess;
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
    using Reader = grpc::ClientAsyncReader<proto::ExecuteQueryResponse>;
    grpc::ClientContext ctx;
    proto::ExecuteQueryRequest req;
    proto::ExecuteQueryResponse resp;
    grpc::Status grpc_st;
    std::unique_ptr<Reader> rdr;
    enum class Phase { Start, Read, Finish, Done } phase{Phase::Start};
    std::vector<Row> rows;
    proto::ExecutionStats stats;
    bool terminal{false};
    size_t received_bytes{0};
    ExchangeBufferCharge charge;

    Status Consume(uint32_t rank, uint64_t attempt) {
      if (resp.attempt() != attempt || terminal)
        return StatusError(StatusCode::kCorrupt, "unexpected result frame");
      if (!resp.ok())
        return MakeFlockRpcError("ExecuteQuery", rank, grpc_st, resp.error(),
                                 StatusCode::kRuntimeError);
      if (!resp.has_result_chunks() ||
          (!resp.has_stats() && resp.result_chunks().empty()))
        return StatusError(StatusCode::kCorrupt, "invalid result stream");
      std::string_view bytes = resp.result_chunks();
      // Keep the previous per-rank result limit across all frames.
      if (bytes.size() > kMaxGrpcMessageBytes - received_bytes)
        return Status::kMemoryLimitExceeded;
      received_bytes += bytes.size();
      while (!bytes.empty()) {
        QueryMemoryCharge scratch;
        DataChunk chunk;
        RETURN_IF_FAIL(
            DecodeDataChunk(&bytes, &chunk,
                            {.max_decoded_bytes = kMaxGrpcMessageBytes,
                             .populate_zone_maps = false,
                             .charge = &scratch}));
        if (!chunk.Size())
          return StatusError(StatusCode::kCorrupt, "empty result chunk");
        for (size_t i = 0; i < chunk.Size(); i++) {
          Row row = chunk.RowAt(i);
          if (req.plan().has_leading_constant())
            row.values_.insert(row.values_.begin(),
                               ProtoToValue(req.plan().leading_constant()));
          if (!charge.TryAdd(EstimateRowBytesFast(row)))
            return Status::kMemoryLimitExceeded;
          rows.push_back(std::move(row));
        }
      }
      if (resp.has_stats()) {
        terminal = true;
        stats.Swap(resp.mutable_stats());
      }
      return Status::kSuccess;
    }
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
    rpcs[r].rdr = stubs_[r]->PrepareAsyncExecuteQueryStream(&rpcs[r].ctx,
                                                            rpcs[r].req, &cq);
    rpcs[r].rdr->StartCall(&rpcs[r]);
  }

  // One outstanding operation per rank. Drain every Finish, including
  // cancelled peers, before destroying contexts or publishing any rows.
  using Phase = PendingRpc::Phase;
  Status first_err = Status::kSuccess;
  void* tag = nullptr;
  bool cq_ok = false;
  for (uint32_t done = 0; done < n && cq.Next(&tag, &cq_ok);) {
    auto& rpc = *static_cast<PendingRpc*>(tag);
    const auto idx = static_cast<uint32_t>(&rpc - rpcs.data());
    Status status = Status::kSuccess;
    if (rpc.phase == Phase::Finish) {
      rpc.phase = Phase::Done;
      ++done;
      if (!cq_ok || !rpc.grpc_st.ok())
        status = MakeFlockRpcError("ExecuteQuery", idx, rpc.grpc_st, {},
                                   StatusCode::kRuntimeError);
      else if (!rpc.terminal)
        status = StatusError(StatusCode::kCorrupt, "missing result trailer");
    } else if (!cq_ok) {
      rpc.phase = Phase::Finish;
      rpc.rdr->Finish(&rpc.grpc_st, tag);
    } else {
      if (rpc.phase == Phase::Read && first_err.ok())
        status = RunExceptionSafe([&] { return rpc.Consume(idx, attempt); });
      rpc.phase = Phase::Read;
      rpc.rdr->Read(&rpc.resp, tag);
    }
    if (first_err.ok() && !status.ok()) {
      first_err = std::move(status);
      for (auto& peer : rpcs)
        if (peer.phase != Phase::Done) peer.ctx.TryCancel();
    }
  }
  cq.Shutdown();
  while (cq.Next(&tag, &cq_ok)) {
  }
  RETURN_IF_FAIL(first_err);

  QueryResult out;
  if (plan.has_group_exchange()) out.exchanges.push_back(plan.group_exchange());
  if (plan.has_join_plan())
    out.exchanges.push_back(plan.join_plan().exchange());
  for (auto index : plan.transfer_plan().join_order())
    out.exchanges.push_back(plan.transfer_plan().edges(index).exchange());
  int64_t mapped = 0, received = 0, sent_b = 0, recv_b = 0;
  out.worker_stats.reserve(n);
  for (uint32_t r = 0; r < n; ++r) {
    const auto& st = rpcs[r].stats;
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
    const size_t start = out.rows.size();
    auto& rows = rpcs[r].rows;
    if (out.rows.empty()) {
      out.rows = std::move(rows);
    } else if (!rows.empty()) {
      RETURN_IF_FAIL(RunAllocSafe([&] {
        out.rows.insert(out.rows.end(), std::make_move_iterator(rows.begin()),
                        std::make_move_iterator(rows.end()));
      }));
    }
    // Only rank zero may return the reduced count.
    if (plan.strategy() == "shards-join" && plan.join_plan().count_only()) {
      const size_t slot = plan.has_leading_constant() ? 1 : 0;
      if (out.rows.size() - start != (r == 0 ? 1U : 0U) ||
          (r == 0 && (out.rows[start].Count() != slot + 1 ||
                      out.rows[start][slot].type != ValueType::kInt64)))
        return StatusError(StatusCode::kCorrupt, "invalid reduced JOIN count");
    }
    out.worker_stats.push_back(st);
  }
  if (mapped != received || sent_b != recv_b) {
    return StatusError(StatusCode::kCorrupt, "shuffle conservation mismatch");
  }
  out.wall_us = ElapsedUs(t0);
  return out;
}

StatusOr<QueryResult> FlockCoordinator::CompileAndExecute(
    const std::string& sql, const PlannerOptions& opt, CompileFn fn) {
  RETURN_IF_FAIL(ValidateCluster());
  PlannerOptions o = opt;
  o.world_size = WorldSize();
  ASSIGN_OR_RETURN(proto::QueryPlan, plan, fn(sql, tables_, o));
  return ExecutePlan(plan);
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
  return CompileAndExecute(sql, opt, FlockPlanner::CompileTransferPlan);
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
