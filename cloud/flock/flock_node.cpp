// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#include "cloud/flock/flock_node.hpp"

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <limits>
#include <optional>
#include <thread>

#include "cloud/flock/catalog_worker.hpp"
#include "cloud/flock/flock_planner.hpp"
#include "cloud/flock/flock_proto_util.hpp"
#include "cloud/flock/flock_tls.hpp"
#include "common/flat_hash_map.hpp"
#include "common/log_message.hpp"
#include "executor/detail/relation.hpp"
#include "executor/query_memory.hpp"
#include "executor/relational.hpp"
#include "query/sql_engine.hpp"

namespace tinylamb::flock {

namespace {

using Clock = std::chrono::steady_clock;

uint64_t ElapsedUs(Clock::time_point start) {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() -
                                                            start)
          .count());
}

void CopyCounters(const ExchangeCounters& c, proto::ExecutionStats* s) {
  s->set_mapped_rows(c.mapped_rows);
  s->set_cross_rows(c.cross_rows);
  s->set_local_rows(c.local_rows);
  s->set_received_rows(c.received_rows);
  s->set_peer_bytes_sent(c.peer_bytes_sent);
  s->set_peer_bytes_received(c.peer_bytes_received);
}

Status AddCountOrSum(int64_t& sum, int64_t value) {
  if (__builtin_add_overflow(sum, value, &sum)) {
    return StatusError(StatusCode::kIsInfinity, "INT64 aggregate overflow");
  }
  return Status::kSuccess;
}

Status RequireColumns(const Row& row, size_t count) {
  if (row.Count() < count) {
    return StatusError(StatusCode::kInvalidArgument,
                       "Flock row has too few columns");
  }
  return Status::kSuccess;
}

struct MemoryChargeTracker {
  QueryMemoryCharge charge;
  size_t overhead_charged{0};

  Status ChargePayload(size_t bytes) {
    if (bytes > 0 && !charge.TryAdd(bytes)) {
      return StatusError(StatusCode::kMemoryLimitExceeded,
                         "flock query buffer exceeded QueryMemoryBudget");
    }
    return Status::kSuccess;
  }

  Status SyncOverhead(size_t current_overhead_bytes) {
    if (current_overhead_bytes > overhead_charged) {
      const size_t delta = current_overhead_bytes - overhead_charged;
      if (!charge.TryAdd(delta)) {
        return StatusError(StatusCode::kMemoryLimitExceeded,
                           "flock query hash table exceeded QueryMemoryBudget");
      }
      overhead_charged = current_overhead_bytes;
    } else if (current_overhead_bytes < overhead_charged) {
      charge.Release(overhead_charged - current_overhead_bytes);
      overhead_charged = current_overhead_bytes;
    }
    return Status::kSuccess;
  }
};

struct FlockBuildHashTable {
  struct Bucket {
    int32_t head{-1};
    int32_t tail{-1};
    int64_t count{0};
  };

  FlatHashMap<Value, Bucket> buckets;
  std::vector<Row> rows;
  std::vector<int32_t> next;
  MemoryChargeTracker memory;

  Status Insert(Row&& row) {
    if (rows.size() >=
        static_cast<size_t>(std::numeric_limits<int32_t>::max())) {
      return StatusError(StatusCode::kMemoryLimitExceeded,
                         "flock hash join build side exceeded row limit");
    }
    const size_t row_bytes = EstimateRowBytesFast(row);
    auto it = buckets.find(row[0]);
    const size_t key_bytes =
        it == buckets.end() ? EstimateValueBytes(row[0]) : 0;
    RETURN_IF_FAIL(memory.ChargePayload(row_bytes + key_bytes));

    const auto idx = static_cast<int32_t>(rows.size());
    next.push_back(-1);
    if (it == buckets.end()) {
      buckets.emplace(row[0], Bucket{idx, idx, 1});
    } else {
      next[static_cast<size_t>(it->second.tail)] = idx;
      it->second.tail = idx;
      it->second.count++;
    }
    rows.push_back(std::move(row));
    return memory.SyncOverhead(buckets.MemoryBytes() +
                               rows.capacity() * sizeof(Row) +
                               next.capacity() * sizeof(int32_t));
  }
};

}  // namespace

FlockNodeService::NodeState FlockNodeService::SnapshotState() {
  std::scoped_lock lk(state_mu_);
  return NodeState{
      .rank = rank_,
      .world_size = world_size_,
      .db = db_,
      .exchange = exchange_,
  };
}

grpc::Status FlockNodeService::LoadDatabase(
    grpc::ServerContext* /*context*/, const proto::LoadDatabaseRequest* request,
    proto::LoadDatabaseResponse* response) {
  std::shared_ptr<FlockExchange> prev_exchange;
  const Status status = [&]() -> Status {
    const uint32_t rank = request->rank();
    const uint32_t world_size = std::max<uint32_t>(1, request->world_size());
    FlockTlsOptions tls_options;
    {
      std::scoped_lock lk(state_mu_);
      prev_exchange = std::move(exchange_);
      tls_options = tls_options_;
      db_.reset();
    }
    if (prev_exchange) {
      prev_exchange->Shutdown();
      prev_exchange.reset();
    }
    if (!request->source_db_prefix().empty()) {
      std::vector<std::string> shard_tables(request->shard_tables().begin(),
                                            request->shard_tables().end());
      std::vector<std::pair<std::string, std::string>> key_shards;
      key_shards.reserve(static_cast<size_t>(request->key_shards_size()));
      for (const auto& ks : request->key_shards()) {
        key_shards.emplace_back(ks.table(), ks.key_column());
      }
      RETURN_IF_FAIL(FlockPlanner::BuildShardedDatabase(
          request->source_db_prefix(), request->db_prefix(), rank, world_size,
          shard_tables, key_shards));
    }
    ASSIGN_OR_RETURN(std::unique_ptr<Database>, opened,
                     Database::Create(request->db_prefix()));
    std::shared_ptr<Database> shared_db(std::move(opened));
    auto shared_exchange = std::make_shared<FlockExchange>(
        rank, world_size, std::move(tls_options));

    ASSIGN_OR_RETURN(std::vector<proto::TableMeta>, metas,
                     InspectDatabaseMeta(*shared_db));
    {
      std::scoped_lock lk(state_mu_);
      rank_ = rank;
      world_size_ = world_size;
      db_ = std::move(shared_db);
      exchange_ = std::move(shared_exchange);
    }
    for (auto& m : metas) {
      *response->add_tables() = std::move(m);
    }
    response->set_rank(rank);
    return Status::kSuccess;
  }();
  if (!status.ok()) {
    response->set_ok(false);
    response->set_error(ToString(status));
    return grpc::Status::OK;
  }
  response->set_ok(true);
  return grpc::Status::OK;
}

grpc::Status FlockNodeService::SetTopology(
    grpc::ServerContext* /*context*/, const proto::SetTopologyRequest* request,
    proto::SetTopologyResponse* response) {
  std::shared_ptr<FlockExchange> exchange;
  {
    std::scoped_lock lk(state_mu_);
    exchange = exchange_;
  }
  if (!exchange) {
    response->set_ok(false);
    response->set_error("LoadDatabase must be called before SetTopology");
    return grpc::Status::OK;
  }
  std::vector<std::string> endpoints(request->endpoints().begin(),
                                     request->endpoints().end());
  const Status status = exchange->SetTopology(endpoints);
  if (!status.ok()) {
    response->set_ok(false);
    response->set_error(ToString(status));
    return grpc::Status::OK;
  }
  response->set_ok(true);
  return grpc::Status::OK;
}

grpc::Status FlockNodeService::ExchangeStream(
    grpc::ServerContext* /*context*/,
    grpc::ServerReader<proto::ExchangePacket>* reader,
    proto::ExchangeAck* response) {
  std::shared_ptr<FlockExchange> exchange;
  {
    std::scoped_lock lk(state_mu_);
    exchange = exchange_;
  }
  if (!exchange) {
    response->set_ok(false);
    response->set_error("exchange not initialized");
    return grpc::Status::OK;
  }

  proto::ExchangePacket pkt;
  uint64_t count = 0;
  bool has_stream = false;
  uint64_t attempt = 0;
  std::string channel;
  bool saw_end = false;
  while (reader->Read(&pkt)) {
    if (!has_stream) {
      has_stream = true;
      attempt = pkt.attempt();
      channel = pkt.channel();
    }
    if (pkt.is_end()) {
      saw_end = true;
    }
    const Status st = exchange->OnIncomingPacket(std::move(pkt));
    if (!st.ok()) {
      exchange->FailBox(attempt, channel, ToString(st));
      response->set_ok(false);
      response->set_error(ToString(st));
      return grpc::Status::OK;
    }
    ++count;
  }
  if (has_stream && !saw_end) {
    const std::string err = "peer exchange stream closed before end marker";
    exchange->FailBox(attempt, channel, err);
    response->set_ok(false);
    response->set_error(err);
    return grpc::Status::OK;
  }
  response->set_ok(true);
  response->set_received_packets(count);
  return grpc::Status::OK;
}

grpc::Status FlockNodeService::Shutdown(grpc::ServerContext* /*context*/,
                                        const proto::ShutdownRequest* /*req*/,
                                        proto::ShutdownResponse* response) {
  response->set_ok(true);
  std::function<void()> cb;
  {
    std::scoped_lock lk(state_mu_);
    cb = shutdown_cb_;
  }
  if (cb) {
    cb();
  }
  return grpc::Status::OK;
}

StatusOr<std::vector<Row>> FlockNodeService::RunReduceOnRelation(
    Database& db, const std::string& reduce_sql,
    std::shared_ptr<relational_detail::Relation> input) {
  ASSIGN_OR_RETURN(std::shared_ptr<SelectStatement>, select,
                   FlockPlanner::ParseSelect(reduce_sql));
  auto ctx = db.BeginReadOnlyContext();
  RelationalExecutor exec(ctx, select, "tlflock_exchange", std::move(input));
  std::vector<Row> out;
  Row row;
  while (exec.Next(&row)) {
    out.push_back(std::move(row));
  }
  RETURN_IF_FAIL(exec.GetStatus());
  RETURN_IF_FAIL(ctx.PreCommit());
  return out;
}

Status FlockNodeService::ExecuteGatherPlan(const NodeState& state,
                                           uint64_t attempt,
                                           const proto::QueryPlan& plan,
                                           std::vector<Row>* out_rows,
                                           proto::ExecutionStats* stats) {
  const auto t0 = Clock::now();
  auto rel = std::make_shared<relational_detail::Relation>();
  if (state.rank == 0) {
    ASSIGN_OR_RETURN(Schema, ex_schema,
                     BuildExchangeSchema(*state.db, plan.fields()));
    rel->schema = std::move(ex_schema);
  }

  auto ctx = state.db->BeginReadOnlyContext();
  SqlEngine engine(*state.db);
  ASSIGN_OR_RETURN(QueryResult, result, engine.Execute(ctx, plan.map_sql()));

  const auto t_ex = Clock::now();
  ASSIGN_OR_RETURN(ExchangeCounters, counters,
                   state.exchange->GatherBlocks(
                       attempt, "gather",
                       [&](Row& row) -> StatusOr<bool> {
                         if (result.Next(&row)) {
                           return true;
                         }
                         RETURN_IF_FAIL(result.GetStatus());
                         return false;
                       },
                       [&](Row&& row) -> Status {
                         rel->AddRow(std::move(row));
                         return rel->GetStatus();
                       }));
  RETURN_IF_FAIL(result.GetStatus());
  RETURN_IF_FAIL(ctx.PreCommit());
  const uint64_t ex_us = ElapsedUs(t_ex);

  uint64_t finish_us = 0;
  if (state.rank == 0) {
    const auto t_fin = Clock::now();
    RETURN_IF_FAIL(rel->FinishSpill());
    ASSIGN_OR_RETURN(
        std::vector<Row>, reduced,
        RunReduceOnRelation(*state.db, plan.reduce_sql(), std::move(rel)));
    *out_rows = std::move(reduced);
    finish_us = ElapsedUs(t_fin);
  }
  CopyCounters(counters, stats);
  stats->set_map_us(ex_us);
  stats->set_exchange_us(ex_us);
  stats->set_finish_us(finish_us);
  stats->set_total_us(ElapsedUs(t0));
  stats->set_effective_strategy(plan.strategy());
  return Status::kSuccess;
}

Status FlockNodeService::ExecuteHashShuffleTopK(const NodeState& state,
                                                uint64_t attempt,
                                                const proto::QueryPlan& plan,
                                                std::vector<Row>* out_rows,
                                                proto::ExecutionStats* stats) {
  const auto t0 = Clock::now();
  auto rel = std::make_shared<relational_detail::Relation>();
  ASSIGN_OR_RETURN(Schema, ex_schema,
                   BuildExchangeSchema(*state.db, plan.fields()));
  rel->schema = std::move(ex_schema);

  auto ctx = state.db->BeginReadOnlyContext();
  SqlEngine engine(*state.db);
  ASSIGN_OR_RETURN(QueryResult, result, engine.Execute(ctx, plan.map_sql()));

  const auto t_ex = Clock::now();
  ASSIGN_OR_RETURN(ExchangeCounters, counters,
                   state.exchange->ScatterBlocksByKey(
                       attempt, "group_shuffle", 0,
                       [&](Row& row) -> StatusOr<bool> {
                         if (result.Next(&row)) {
                           return true;
                         }
                         RETURN_IF_FAIL(result.GetStatus());
                         return false;
                       },
                       [&](Row&& row) -> Status {
                         rel->AddRow(std::move(row));
                         return rel->GetStatus();
                       }));
  RETURN_IF_FAIL(result.GetStatus());
  RETURN_IF_FAIL(ctx.PreCommit());
  const uint64_t ex_us = ElapsedUs(t_ex);

  const auto t_fin = Clock::now();
  RETURN_IF_FAIL(rel->FinishSpill());
  ASSIGN_OR_RETURN(
      std::vector<Row>, local_top,
      RunReduceOnRelation(*state.db, plan.reduce_sql(), std::move(rel)));

  ExchangeCounters gather_c;
  ASSIGN_OR_RETURN(std::vector<Row>, gathered,
                   state.exchange->GatherRows(attempt, "group_winners",
                                              local_top, &gather_c));
  counters.Add(gather_c);

  if (state.rank == 0) {
    for (const Row& winner : gathered) {
      RETURN_IF_FAIL(RequireColumns(winner, 2));
    }
    std::sort(gathered.begin(), gathered.end(), [](const Row& a, const Row& b) {
      return a[1].AsInt64() > b[1].AsInt64();
    });
    const size_t limit = plan.group_shuffle_limit();
    if (gathered.size() > limit) {
      gathered.resize(limit);
    }
    *out_rows = std::move(gathered);
  }
  CopyCounters(counters, stats);
  stats->set_exchange_us(ex_us);
  stats->set_finish_us(ElapsedUs(t_fin));
  stats->set_total_us(ElapsedUs(t0));
  stats->set_effective_strategy("hash-shuffle-top-k");
  return Status::kSuccess;
}

Status FlockNodeService::ExecuteCountThresholdTopK(
    const NodeState& state, uint64_t attempt, const proto::QueryPlan& plan,
    std::vector<Row>* out_rows, proto::ExecutionStats* stats) {
  const auto t0 = Clock::now();
  const uint32_t limit = plan.count_threshold_limit();

  if (limit == 0) {
    return StatusError(StatusCode::kInvalidArgument,
                       "count_threshold_limit must be positive");
  }

  // Execute local grouped count once into memory.
  auto ctx = state.db->BeginReadOnlyContext();
  SqlEngine engine(*state.db);
  ASSIGN_OR_RETURN(QueryResult, result, engine.Execute(ctx, plan.map_sql()));
  struct Entry {
    Value key;
    int64_t count;
  };
  MemoryChargeTracker topk_mem;
  std::vector<Entry> local_entries;
  FlatHashMap<Value, int64_t> local_map;
  Row row;
  while (result.Next(&row)) {
    RETURN_IF_FAIL(RequireColumns(row, 2));
    const int64_t cnt = row[1].AsInt64();
    RETURN_IF_FAIL(topk_mem.ChargePayload((EstimateValueBytes(row[0]) * 2) +
                                          sizeof(Entry)));
    local_map.insert_or_assign(row[0], cnt);
    local_entries.push_back({row[0], cnt});
    RETURN_IF_FAIL(topk_mem.SyncOverhead(
        local_map.MemoryBytes() + local_entries.capacity() * sizeof(Entry)));
  }
  RETURN_IF_FAIL(result.GetStatus());
  RETURN_IF_FAIL(ctx.PreCommit());
  const uint64_t map_us = ElapsedUs(t0);

  std::sort(local_entries.begin(), local_entries.end(),
            [](const Entry& a, const Entry& b) { return a.count > b.count; });
  const int64_t local_kth =
      (local_entries.size() >= limit) ? local_entries[limit - 1].count : 0;

  ExchangeCounters counters;
  const auto t_ex = Clock::now();
  // Round 1: Broadcast local kth bound.
  ASSIGN_OR_RETURN(
      std::vector<Row>, kth_rows,
      state.exchange->BroadcastRows(attempt, "threshold_kth",
                                    {Row({Value(local_kth)})}, &counters));
  int64_t max_kth = 0;
  for (const auto& r : kth_rows) {
    RETURN_IF_FAIL(RequireColumns(r, 1));
    max_kth = std::max(max_kth, r[0].AsInt64());
  }
  const int64_t cutoff = std::max<int64_t>(
      1, (max_kth / state.world_size) +
             static_cast<int64_t>(max_kth % state.world_size != 0));

  // Round 2: Broadcast candidate keys with local count >= cutoff.
  std::vector<Row> local_cands;
  for (const auto& e : local_entries) {
    if (e.count < cutoff) {
      break;
    }
    local_cands.push_back(Row({e.key}));
  }
  ASSIGN_OR_RETURN(std::vector<Row>, all_cands,
                   state.exchange->BroadcastRows(attempt, "threshold_cands",
                                                 local_cands, &counters));

  // Deduplicate candidate keys in identical deterministic order on all ranks.
  FlatHashMap<Value, uint8_t> seen_cands;
  std::vector<Value> unique_cands;
  for (const auto& r : all_cands) {
    RETURN_IF_FAIL(RequireColumns(r, 1));
    auto [_, inserted] = seen_cands.try_emplace(r[0], 1);
    if (inserted) {
      RETURN_IF_FAIL(topk_mem.ChargePayload(EstimateValueBytes(r[0]) * 2));
      unique_cands.push_back(r[0]);
    }
  }
  RETURN_IF_FAIL(topk_mem.SyncOverhead(
      local_map.MemoryBytes() + (local_entries.capacity() * sizeof(Entry)) +
      seen_cands.MemoryBytes() + (unique_cands.capacity() * sizeof(Value))));
  std::sort(unique_cands.begin(), unique_cands.end(),
            [](const Value& a, const Value& b) {
              return CompareForOrderBy(a, b) < 0;
            });

  if (unique_cands.size() > 2048) {
    // Fallback to full gather when too many candidate keys qualify.
    stats->set_count_fallback(true);
    auto rel = std::make_shared<relational_detail::Relation>();
    if (state.rank == 0) {
      ASSIGN_OR_RETURN(Schema, ex_schema,
                       BuildExchangeSchema(*state.db, plan.fields()));
      rel->schema = std::move(ex_schema);
    }
    size_t idx = 0;
    ASSIGN_OR_RETURN(ExchangeCounters, fb,
                     state.exchange->GatherBlocks(
                         attempt, "threshold_fallback",
                         [&](Row& out) -> StatusOr<bool> {
                           if (idx >= local_entries.size()) {
                             return false;
                           }
                           out = Row({local_entries[idx].key,
                                      Value(local_entries[idx].count)});
                           ++idx;
                           return true;
                         },
                         [&](Row&& gathered_row) -> Status {
                           rel->AddRow(std::move(gathered_row));
                           return rel->GetStatus();
                         }));
    counters.Add(fb);
    if (state.rank == 0) {
      RETURN_IF_FAIL(rel->FinishSpill());
      ASSIGN_OR_RETURN(
          std::vector<Row>, reduced,
          RunReduceOnRelation(*state.db, plan.reduce_sql(), std::move(rel)));
      *out_rows = std::move(reduced);
    }
    CopyCounters(counters, stats);
    stats->set_map_us(map_us);
    stats->set_exchange_us(ElapsedUs(t_ex));
    stats->set_total_us(ElapsedUs(t0));
    stats->set_effective_strategy("count-threshold-gather-fallback");
    return Status::kSuccess;
  }

  // Round 3: Gather exact local counts for all candidate keys to rank 0.
  std::vector<Value> exact_vec;
  exact_vec.reserve(unique_cands.size());
  for (const Value& kid : unique_cands) {
    auto it = local_map.find(kid);
    exact_vec.emplace_back(it != local_map.end() ? it->second : int64_t{0});
  }
  ASSIGN_OR_RETURN(
      std::vector<Row>, gathered,
      state.exchange->GatherRows(attempt, "threshold_exact",
                                 {Row(std::move(exact_vec))}, &counters));

  const auto t_fin = Clock::now();
  if (state.rank == 0) {
    std::vector<std::pair<Value, int64_t>> totals;
    totals.reserve(unique_cands.size());
    size_t col = 0;
    for (const Value& val : unique_cands) {
      int64_t sum = 0;
      for (const auto& r : gathered) {
        RETURN_IF_FAIL(RequireColumns(r, col + 1));
        RETURN_IF_FAIL(AddCountOrSum(sum, r[col].AsInt64()));
      }
      totals.emplace_back(val, sum);
      ++col;
    }
    std::sort(totals.begin(), totals.end(),
              [](const auto& a, const auto& b) { return a.second > b.second; });
    if (totals.size() > limit) {
      totals.resize(limit);
    }
    out_rows->reserve(totals.size());
    for (auto& [k, cnt] : totals) {
      out_rows->push_back(Row({std::move(k), Value(cnt)}));
    }
  }
  CopyCounters(counters, stats);
  stats->set_map_us(map_us);
  stats->set_exchange_us(ElapsedUs(t_ex));
  stats->set_finish_us(ElapsedUs(t_fin));
  stats->set_total_us(ElapsedUs(t0));
  stats->set_effective_strategy("count-threshold-top-k");
  return Status::kSuccess;
}

Status FlockNodeService::ExecuteShardsJoin(const NodeState& state,
                                           uint64_t attempt,
                                           const proto::QueryPlan& plan,
                                           std::vector<Row>* out_rows,
                                           proto::ExecutionStats* stats) {
  const auto t0 = Clock::now();
  const auto& jp = plan.join_plan();
  const bool is_broadcast = (jp.strategy() == "broadcast");

  // Share one read-only snapshot across build and probe phases.
  auto ctx = state.db->BeginReadOnlyContext();
  SqlEngine engine(*state.db);

  // Phase 1: Exchange build side and construct in-memory hash table on key col
  // 0.
  FlockBuildHashTable build_ht;
  auto ingest_build_row = [&](Row&& r) -> Status {
    RETURN_IF_FAIL(RequireColumns(r, 1));
    if (r[0].IsNull()) {
      return Status::kSuccess;
    }
    return build_ht.Insert(std::move(r));
  };

  ExchangeCounters counters;
  {
    ASSIGN_OR_RETURN(QueryResult, res, engine.Execute(ctx, jp.build_sql()));
    auto producer = [&](Row& r) -> StatusOr<bool> {
      if (res.Next(&r)) {
        return true;
      }
      RETURN_IF_FAIL(res.GetStatus());
      return false;
    };
    ASSIGN_OR_RETURN(
        ExchangeCounters, c,
        is_broadcast
            ? state.exchange->BroadcastBlocks(attempt, "join_build", producer,
                                              ingest_build_row)
            : state.exchange->ScatterBlocksByKey(attempt, "join_build", 0,
                                                 producer, ingest_build_row));
    RETURN_IF_FAIL(res.GetStatus());
    counters.Add(c);
  }

  // Phase 2: Stream probe side and emit matched rows (or accumulate count).
  int64_t match_count = 0;
  std::vector<uint32_t> proj(jp.projection().begin(), jp.projection().end());
  MemoryChargeTracker output_memory;
  auto probe_row = [&](const Row& probe) -> Status {
    RETURN_IF_FAIL(RequireColumns(probe, 1));
    if (probe[0].IsNull()) {
      return Status::kSuccess;
    }
    auto it = build_ht.buckets.find(probe[0]);
    if (it == build_ht.buckets.end()) {
      return Status::kSuccess;
    }
    if (jp.count_only()) {
      return AddCountOrSum(match_count, it->second.count);
    }
    const size_t p_cols = probe.Count();
    for (int32_t b_idx = it->second.head; b_idx != -1;
         b_idx = build_ht.next[static_cast<size_t>(b_idx)]) {
      const Row& build = build_ht.rows[static_cast<size_t>(b_idx)];
      std::vector<Value> vals;
      vals.reserve(proj.size());
      for (uint32_t slot : proj) {
        if (slot >= p_cols && slot - p_cols >= build.Count()) {
          return StatusError(StatusCode::kInvalidArgument,
                             "join projection slot out of range");
        }
        vals.push_back(slot < p_cols ? probe[slot] : build[slot - p_cols]);
      }
      Row matched(std::move(vals));
      RETURN_IF_FAIL(
          output_memory.ChargePayload(EstimateRowBytesFast(matched)));
      out_rows->push_back(std::move(matched));
      RETURN_IF_FAIL(
          output_memory.SyncOverhead(out_rows->capacity() * sizeof(Row)));
    }
    return Status::kSuccess;
  };

  {
    ASSIGN_OR_RETURN(QueryResult, res, engine.Execute(ctx, jp.probe_sql()));
    if (is_broadcast) {
      Row r;
      while (res.Next(&r)) {
        counters.mapped_rows++;
        counters.local_rows++;
        counters.received_rows++;
        RETURN_IF_FAIL(probe_row(r));
      }
    } else {
      ASSIGN_OR_RETURN(ExchangeCounters, c,
                       state.exchange->ScatterBlocksByKey(
                           attempt, "join_probe", 0,
                           [&](Row& r) -> StatusOr<bool> {
                             if (res.Next(&r)) {
                               return true;
                             }
                             RETURN_IF_FAIL(res.GetStatus());
                             return false;
                           },
                           [&](Row&& r) -> Status { return probe_row(r); }));
      counters.Add(c);
    }
    RETURN_IF_FAIL(res.GetStatus());
  }
  RETURN_IF_FAIL(ctx.PreCommit());

  if (jp.count_only()) {
    out_rows->push_back(Row({Value(match_count)}));
  }
  CopyCounters(counters, stats);
  stats->set_total_us(ElapsedUs(t0));
  stats->set_effective_strategy("shards-join-" + jp.strategy());
  return Status::kSuccess;
}

Status FlockNodeService::ExecuteShardedTransfer(
    const NodeState& state, uint64_t attempt, const proto::QueryPlan& plan,
    const std::string& mode_override, std::vector<Row>* out_rows,
    proto::ExecutionStats* stats) {
  const auto t0 = Clock::now();
  const auto& tp = plan.transfer_plan();
  const std::string mode = mode_override.empty() ? tp.mode() : mode_override;

  struct ColKey {
    std::string alias;
    std::string col;
    bool operator==(const ColKey& o) const {
      return alias == o.alias && col == o.col;
    }
  };
  // Only a NULL join key excludes a row. Preserve NULL measures through
  // exchange so each SUM can ignore them independently of COUNT(*).
  using IntRow = std::vector<std::optional<int64_t>>;
  struct IntRelation {
    std::vector<ColKey> cols;
    std::vector<IntRow> rows;

    [[nodiscard]] StatusOr<size_t> IndexOf(const std::string& alias,
                                           const std::string& col) const {
      for (size_t i = 0; i < cols.size(); ++i) {
        if (cols[i].alias == alias && cols[i].col == col) {
          return i;
        }
      }
      return StatusError(StatusCode::kInvalidArgument,
                         "missing transfer column: " + alias + "." + col);
    }
  };

  auto read_row = [](const Row& r, size_t width) -> StatusOr<IntRow> {
    if (r.Count() != width) {
      return StatusError(StatusCode::kInvalidArgument,
                         "transfer row width mismatch");
    }
    IntRow result(width);
    for (size_t j = 0; j < width; ++j) {
      if (!r[j].IsNull()) {
        result[j] = r[j].AsInt64();
      }
    }
    return result;
  };

  // Phase 1: Scan each shard table into compact int64 arrays (in-process!).
  auto int_row_bytes = [](const IntRow& row) noexcept -> size_t {
    return sizeof(IntRow) + (row.capacity() * sizeof(std::optional<int64_t>));
  };
  MemoryChargeTracker rels_mem;
  FlatHashMap<std::string, IntRelation> rels;
  {
    auto ctx = state.db->BeginReadOnlyContext();
    SqlEngine engine(*state.db);
    for (const auto& [alias, sql] : tp.scans()) {
      IntRelation rel;
      auto col_it = tp.columns().find(alias);
      if (col_it == tp.columns().end()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "missing transfer columns for alias: " + alias);
      }
      for (const auto& c : col_it->second.items()) {
        rel.cols.push_back({alias, c});
      }
      ASSIGN_OR_RETURN(QueryResult, res, engine.Execute(ctx, sql));
      Row row;
      while (res.Next(&row)) {
        ASSIGN_OR_RETURN(IntRow, int_row, read_row(row, rel.cols.size()));
        RETURN_IF_FAIL(rels_mem.ChargePayload(int_row_bytes(int_row)));
        rel.rows.push_back(std::move(int_row));
      }
      RETURN_IF_FAIL(res.GetStatus());
      rels[alias] = std::move(rel);
      RETURN_IF_FAIL(rels_mem.SyncOverhead(rels.MemoryBytes()));
    }
    RETURN_IF_FAIL(ctx.PreCommit());
  }
  const uint64_t map_us = ElapsedUs(t0);

  // Phase 2: Predicate transfer (forward / both) with native C++ Bloom/Exact
  // filters over binary Protobuf gRPC.
  ExchangeCounters counters;
  auto do_transfer =
      [&](const std::string& src_alias, const std::string& src_col,
          const std::string& dst_alias, const std::string& dst_col,
          const std::string& dir) -> Status {
    auto src_it = rels.find(src_alias);
    auto dst_it = rels.find(dst_alias);
    if (src_it == rels.end() || dst_it == rels.end()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "missing transfer alias");
    }
    const auto& src = src_it->second;
    auto& dst = dst_it->second;
    ASSIGN_OR_RETURN(size_t, src_pos, src.IndexOf(src_alias, src_col));
    FlockDomainFilter local_dom;
    for (const auto& r : src.rows) {
      if (r[src_pos]) {
        local_dom.Add(*r[src_pos]);
      }
    }
    const std::string chan = "xfer/" + dir + "/" + src_alias + "." + src_col +
                             "->" + dst_alias + "." + dst_col;
    ASSIGN_OR_RETURN(FlockDomainFilter, global_dom,
                     state.exchange->BroadcastDomainFilter(
                         attempt, chan, local_dom, &counters));
    ASSIGN_OR_RETURN(size_t, dst_pos, dst.IndexOf(dst_alias, dst_col));
    std::vector<IntRow> kept;
    kept.reserve(dst.rows.size());
    for (auto& r : dst.rows) {
      if (r[dst_pos] && global_dom.Contains(*r[dst_pos])) {
        kept.push_back(std::move(r));
      }
    }
    dst.rows = std::move(kept);
    return Status::kSuccess;
  };

  if (mode != "off") {
    for (int i = tp.edges_size() - 1; i >= 0; --i) {
      const auto& e = tp.edges(i);
      RETURN_IF_FAIL(do_transfer(e.child_alias(), e.child_col(),
                                 e.parent_alias(), e.parent_col(), "forward"));
    }
  }
  if (mode == "both") {
    for (int i = 0; i < tp.edges_size(); ++i) {
      const auto& e = tp.edges(i);
      RETURN_IF_FAIL(do_transfer(e.parent_alias(), e.parent_col(),
                                 e.child_alias(), e.child_col(), "reverse"));
    }
  }

  auto next_keyed_row = [](const IntRelation& rel, size_t key, size_t& idx,
                           Row& out) {
    while (idx < rel.rows.size() && !rel.rows[idx][key]) {
      ++idx;
    }
    if (idx >= rel.rows.size()) {
      return false;
    }
    std::vector<Value> v;
    v.reserve(rel.cols.size());
    for (const auto& x : rel.rows[idx++]) {
      v.push_back(x ? Value(*x) : Value());
    }
    out = Row(std::move(v));
    return true;
  };
  // Phase 3: Sharded hash joins along join tree edges.
  auto root_it = rels.find(tp.root_alias());
  if (root_it == rels.end()) {
    return StatusError(StatusCode::kInvalidArgument, "missing root alias");
  }
  IntRelation current = std::move(root_it->second);
  MemoryChargeTracker current_mem;
  for (int i = 0; i < tp.edges_size(); ++i) {
    const auto& e = tp.edges(i);
    auto child_it = rels.find(e.child_alias());
    if (child_it == rels.end()) {
      return StatusError(StatusCode::kInvalidArgument, "missing child alias");
    }
    IntRelation child = std::move(child_it->second);

    ASSIGN_OR_RETURN(size_t, p_key,
                     current.IndexOf(e.parent_alias(), e.parent_col()));
    ASSIGN_OR_RETURN(size_t, c_key,
                     child.IndexOf(e.child_alias(), e.child_col()));

    // Scatter child (build) on c_key.
    struct IntBucket {
      int32_t head{-1};
      int32_t tail{-1};
    };
    FlatHashMap<int64_t, IntBucket> build_ht;
    std::vector<IntRow> build_rows;
    std::vector<int32_t> build_next;
    MemoryChargeTracker edge_mem;
    {
      size_t idx = 0;
      ASSIGN_OR_RETURN(
          ExchangeCounters, c,
          state.exchange->ScatterBlocksByKey(
              attempt, "xfer_join_build_" + std::to_string(i), c_key,
              [&](Row& out) -> StatusOr<bool> {
                return next_keyed_row(child, c_key, idx, out);
              },
              [&](Row&& r) -> Status {
                ASSIGN_OR_RETURN(IntRow, row_v, read_row(r, child.cols.size()));
                if (!row_v[c_key]) {
                  return Status::kSuccess;
                }
                if (build_rows.size() >=
                    static_cast<size_t>(std::numeric_limits<int32_t>::max())) {
                  return StatusError(StatusCode::kMemoryLimitExceeded,
                                     "transfer hash join exceeded row limit");
                }
                RETURN_IF_FAIL(edge_mem.ChargePayload(int_row_bytes(row_v)));
                const int64_t k = *row_v[c_key];
                const auto r_idx = static_cast<int32_t>(build_rows.size());
                build_next.push_back(-1);
                auto it = build_ht.find(k);
                if (it == build_ht.end()) {
                  build_ht.emplace(k, IntBucket{r_idx, r_idx});
                } else {
                  build_next[static_cast<size_t>(it->second.tail)] = r_idx;
                  it->second.tail = r_idx;
                }
                build_rows.push_back(std::move(row_v));
                return edge_mem.SyncOverhead(
                    build_ht.MemoryBytes() +
                    (build_rows.capacity() * sizeof(IntRow)) +
                    (build_next.capacity() * sizeof(int32_t)));
              }));
      counters.Add(c);
    }

    // Scatter current (probe) on p_key and join.
    IntRelation next_rel;
    next_rel.cols = current.cols;
    next_rel.cols.insert(next_rel.cols.end(), child.cols.begin(),
                         child.cols.end());
    MemoryChargeTracker probe_mem;
    {
      size_t idx = 0;
      ASSIGN_OR_RETURN(
          ExchangeCounters, c,
          state.exchange->ScatterBlocksByKey(
              attempt, "xfer_join_probe_" + std::to_string(i), p_key,
              [&](Row& out) -> StatusOr<bool> {
                return next_keyed_row(current, p_key, idx, out);
              },
              [&](Row&& r) -> Status {
                ASSIGN_OR_RETURN(IntRow, p_vals,
                                 read_row(r, current.cols.size()));
                if (!p_vals[p_key]) {
                  return Status::kSuccess;
                }
                auto it = build_ht.find(*p_vals[p_key]);
                if (it == build_ht.end()) {
                  return Status::kSuccess;
                }
                for (int32_t b_idx = it->second.head; b_idx != -1;
                     b_idx = build_next[static_cast<size_t>(b_idx)]) {
                  const IntRow& b_vals = build_rows[static_cast<size_t>(b_idx)];
                  IntRow combined = p_vals;
                  combined.insert(combined.end(), b_vals.begin(), b_vals.end());
                  RETURN_IF_FAIL(
                      probe_mem.ChargePayload(int_row_bytes(combined)));
                  next_rel.rows.push_back(std::move(combined));
                  RETURN_IF_FAIL(probe_mem.SyncOverhead(
                      next_rel.rows.capacity() * sizeof(IntRow)));
                }
                return Status::kSuccess;
              }));
      counters.Add(c);
    }
    current = std::move(next_rel);
    current_mem = std::move(probe_mem);
  }

  // Phase 4: Local partial aggregates + gather to rank 0.
  std::vector<Value> pv{Value(static_cast<int64_t>(current.rows.size()))};
  for (const auto& agg : tp.aggregates()) {
    if (agg.kind() == "count") {
      pv.emplace_back(static_cast<int64_t>(current.rows.size()));
    } else {
      ASSIGN_OR_RETURN(size_t, pos, current.IndexOf(agg.alias(), agg.column()));
      int64_t sum = 0;
      bool any = false;
      for (const auto& r : current.rows) {
        if (const auto& value = r[pos]; value.has_value()) {
          if (__builtin_add_overflow(sum, *value, &sum)) {
            pv.front() = Value(int64_t{-1});
            break;
          }
          any = true;
        }
      }
      pv.push_back(any ? Value(sum) : Value());
    }
  }
  ASSIGN_OR_RETURN(std::vector<Row>, gathered,
                   state.exchange->GatherRows(attempt, "xfer_final",
                                              {Row(std::move(pv))}, &counters));
  if (state.rank == 0) {
    std::vector<Value> final_vals(static_cast<size_t>(tp.aggregates_size()));
    for (const auto& r : gathered) {
      RETURN_IF_FAIL(RequireColumns(r, final_vals.size() + 1));
      if (r[0].AsInt64() < 0) {
        return StatusError(StatusCode::kIsInfinity, "INT64 aggregate overflow");
      }
      for (size_t i = 0; i < final_vals.size(); ++i) {
        if (r[i + 1].IsNull()) {
          continue;
        }
        int64_t sum = final_vals[i].IsNull() ? 0 : final_vals[i].AsInt64();
        RETURN_IF_FAIL(AddCountOrSum(sum, r[i + 1].AsInt64()));
        final_vals[i] = Value(sum);
      }
    }
    out_rows->emplace_back(std::move(final_vals));
  }

  CopyCounters(counters, stats);
  stats->set_map_us(map_us);
  stats->set_total_us(ElapsedUs(t0));
  stats->set_effective_strategy("sharded-transfer-" + mode);
  return Status::kSuccess;
}

grpc::Status FlockNodeService::ExecuteQuery(
    grpc::ServerContext* /*context*/, const proto::ExecuteQueryRequest* request,
    proto::ExecuteQueryResponse* response) {
  response->set_attempt(request->attempt());
  const NodeState state = SnapshotState();
  if (!state.db || !state.exchange) {
    response->set_ok(false);
    response->set_error("node database/exchange not initialized");
    return grpc::Status::OK;
  }

  const auto& plan = request->plan();
  std::vector<Row> rows;
  auto* stats = response->mutable_stats();
  Status status = Status::kSuccess;
  if (plan.strategy() == "hash-shuffle-top-k" && state.world_size > 1) {
    status =
        ExecuteHashShuffleTopK(state, request->attempt(), plan, &rows, stats);
  } else if (plan.strategy() == "count-threshold-top-k" &&
             state.world_size > 1) {
    status = ExecuteCountThresholdTopK(state, request->attempt(), plan, &rows,
                                       stats);
  } else if (plan.strategy() == "shards-join") {
    status = ExecuteShardsJoin(state, request->attempt(), plan, &rows, stats);
  } else if (plan.strategy() == "sharded-transfer") {
    status =
        ExecuteShardedTransfer(state, request->attempt(), plan,
                               request->transfer_mode_override(), &rows, stats);
  } else {
    status = ExecuteGatherPlan(state, request->attempt(), plan, &rows, stats);
  }

  if (status.ok()) {
    for (const auto& r : rows) {
      if (plan.has_leading_constant()) {
        auto* out_r = response->add_rows();
        *out_r->add_values() = plan.leading_constant();
        for (size_t i = 0; i < r.Count(); ++i) {
          status = ValueToProto(r[i], out_r->add_values());
          if (!status.ok()) {
            break;
          }
        }
      } else {
        status = RowToProto(r, response->add_rows());
      }
      if (!status.ok()) {
        break;
      }
    }
  }
  if (!status.ok()) {
    response->clear_rows();
    response->set_ok(false);
    response->set_error(ToString(status));
    return grpc::Status::OK;
  }
  response->set_ok(true);
  return grpc::Status::OK;
}

struct FlockNodeServer::ShutdownWorker {
  explicit ShutdownWorker(std::function<void()> fn) : thread(std::move(fn)) {}
  std::thread thread;
};

FlockNodeServer::FlockNodeServer() = default;

FlockNodeServer::FlockNodeServer(FlockTlsOptions tls_options)
    : tls_options_(std::move(tls_options)) {}

FlockNodeServer::~FlockNodeServer() { Stop(); }

void FlockNodeServer::RequestShutdown() {
  {
    std::scoped_lock lk(shutdown_mu_);
    shutdown_requested_ = true;
  }
  shutdown_cv_.notify_one();
}

std::string FlockNodeServer::Start(const std::string& listen_addr) {
  Stop();
  last_error_.clear();
  auto creds_or = BuildFlockServerCredentials(listen_addr, tls_options_);
  if (!creds_or.HasValue()) {
    last_error_ = ToString(creds_or.GetStatus());
    LOG(ERROR) << "failed to start FlockNodeServer on " << listen_addr << ": "
               << last_error_;
    return {};
  }
  service_ = std::make_unique<FlockNodeService>(tls_options_);
  {
    std::scoped_lock lk(shutdown_mu_);
    shutdown_requested_ = false;
    shutdown_thread_exit_ = false;
  }
  stopped_.store(false);
  grpc::ServerBuilder builder;
  builder.SetMaxReceiveMessageSize(64 * 1024 * 1024);
  builder.SetMaxSendMessageSize(64 * 1024 * 1024);
  int selected_port = 0;
  builder.AddListeningPort(listen_addr, creds_or.MoveValue(), &selected_port);
  builder.RegisterService(service_.get());
  server_ = builder.BuildAndStart();
  if (!server_ || selected_port == 0) {
    last_error_ = "gRPC BuildAndStart failed on " + listen_addr;
    LOG(ERROR) << "failed to start FlockNodeServer on " << listen_addr;
    return {};
  }
  shutdown_worker_ = std::make_unique<ShutdownWorker>([this]() {
    {
      std::unique_lock<std::mutex> lk(shutdown_mu_);
      shutdown_cv_.wait(lk, [this]() {
        return shutdown_requested_ || shutdown_thread_exit_;
      });
      if (shutdown_thread_exit_) {
        return;
      }
    }
    if (!stopped_.exchange(true) && server_) {
      server_->Shutdown();
    }
  });
  service_->SetShutdownCallback([this]() { RequestShutdown(); });
  auto colon = listen_addr.rfind(':');
  std::string host =
      (colon == std::string::npos) ? "127.0.0.1" : listen_addr.substr(0, colon);
  if (host == "0.0.0.0" || host.empty()) {
    host = "127.0.0.1";
  }
  bound_addr_ = host + ":" + std::to_string(selected_port);
  return bound_addr_;
}

void FlockNodeServer::Wait() {
  if (server_) {
    server_->Wait();
  }
}

void FlockNodeServer::Stop() {
  {
    std::scoped_lock lk(shutdown_mu_);
    shutdown_thread_exit_ = true;
  }
  shutdown_cv_.notify_all();
  if (!stopped_.exchange(true) && server_) {
    server_->Shutdown();
  }
  if (shutdown_worker_ && shutdown_worker_->thread.joinable()) {
    shutdown_worker_->thread.join();
  }
  shutdown_worker_.reset();
}

}  // namespace tinylamb::flock
