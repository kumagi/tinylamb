// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#include "cloud/flock/flock_node.hpp"

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <optional>
#include <stdexcept>
#include <thread>
#include <unordered_map>

#include "cloud/flock/catalog_worker.hpp"
#include "cloud/flock/flock_planner.hpp"
#include "cloud/flock/flock_proto_util.hpp"
#include "executor/detail/relation.hpp"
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

void AddCountOrSum(int64_t& sum, int64_t value) {
  if (__builtin_add_overflow(sum, value, &sum)) {
    throw std::overflow_error("INT64 aggregate overflow");
  }
}

void RequireColumns(const Row& row, size_t count) {
  if (row.Count() < count) {
    throw std::runtime_error("Flock row has too few columns");
  }
}

std::string ValueKeyString(const Value& v) {
  if (v.IsNull()) {
    return "N:";
  }
  if (v.type == ValueType::kInt64) {
    return "I:" + std::to_string(v.AsInt64());
  }
  if (v.type == ValueType::kVarChar) {
    return "S:" + std::string(v.AsStringView());
  }
  return "O:" + v.AsString();
}

}  // namespace

grpc::Status FlockNodeService::LoadDatabase(
    grpc::ServerContext* /*context*/,
    const proto::LoadDatabaseRequest* request,
    proto::LoadDatabaseResponse* response) {
  try {
    std::scoped_lock lk(state_mu_);
    db_.reset();
    rank_ = request->rank();
    world_size_ = std::max<uint32_t>(1, request->world_size());
    if (!request->source_db_prefix().empty()) {
      std::vector<std::string> shard_tables(request->shard_tables().begin(),
                                            request->shard_tables().end());
      std::vector<std::pair<std::string, std::string>> key_shards;
      for (const auto& ks : request->key_shards()) {
        key_shards.emplace_back(ks.table(), ks.key_column());
      }
      FlockPlanner::BuildShardedDatabase(request->source_db_prefix(),
                                         request->db_prefix(), rank_,
                                         world_size_, shard_tables, key_shards);
    }
    db_ = Take(Database::Create(request->db_prefix()));
    exchange_ = std::make_unique<FlockExchange>(rank_, world_size_);

    auto metas = InspectDatabaseMeta(*db_);
    for (auto& m : metas) {
      *response->add_tables() = std::move(m);
    }
    response->set_ok(true);
    response->set_rank(rank_);
  } catch (const std::exception& e) {
    response->set_ok(false);
    response->set_error(e.what());
  }
  return grpc::Status::OK;
}

grpc::Status FlockNodeService::SetTopology(
    grpc::ServerContext* /*context*/, const proto::SetTopologyRequest* request,
    proto::SetTopologyResponse* response) {
  try {
    std::scoped_lock lk(state_mu_);
    if (!exchange_) {
      throw std::runtime_error("LoadDatabase must be called before SetTopology");
    }
    std::vector<std::string> endpoints(request->endpoints().begin(),
                                       request->endpoints().end());
    exchange_->SetTopology(endpoints);
    response->set_ok(true);
  } catch (const std::exception& e) {
    response->set_ok(false);
    response->set_error(e.what());
  }
  return grpc::Status::OK;
}

grpc::Status FlockNodeService::ExchangeStream(
    grpc::ServerContext* /*context*/,
    grpc::ServerReader<proto::ExchangePacket>* reader,
    proto::ExchangeAck* response) {
  try {
    proto::ExchangePacket pkt;
    uint64_t count = 0;
    while (reader->Read(&pkt)) {
      if (!exchange_) {
        response->set_ok(false);
        response->set_error("exchange not initialized");
        return grpc::Status::OK;
      }
      exchange_->OnIncomingPacket(pkt);
      ++count;
    }
    response->set_ok(true);
    response->set_received_packets(count);
  } catch (const std::exception& e) {
    response->set_ok(false);
    response->set_error(e.what());
  }
  return grpc::Status::OK;
}

grpc::Status FlockNodeService::Shutdown(grpc::ServerContext* /*context*/,
                                        const proto::ShutdownRequest* /*req*/,
                                        proto::ShutdownResponse* response) {
  response->set_ok(true);
  if (shutdown_cb_) {
    std::thread([cb = shutdown_cb_]() { cb(); }).detach();
  }
  return grpc::Status::OK;
}

std::vector<Row> FlockNodeService::RunReduceOnRelation(
    const std::string& reduce_sql,
    std::shared_ptr<relational_detail::Relation> input) {
  auto select = FlockPlanner::ParseSelect(reduce_sql);
  auto ctx = db_->BeginReadOnlyContext();
  RelationalExecutor exec(ctx, select, "tlflock_exchange", std::move(input));
  std::vector<Row> out;
  Row row;
  while (exec.Next(&row)) {
    out.push_back(std::move(row));
  }
  Check(exec.GetStatus());
  Check(ctx.PreCommit());
  return out;
}

void FlockNodeService::ExecuteGatherPlan(uint64_t attempt,
                                         const proto::QueryPlan& plan,
                                         std::vector<Row>* out_rows,
                                         proto::ExecutionStats* stats) {
  const auto t0 = Clock::now();
  auto rel = std::make_shared<relational_detail::Relation>();
  if (rank_ == 0) {
    rel->schema = BuildExchangeSchema(*db_, plan.fields());
  }

  auto ctx = db_->BeginReadOnlyContext();
  SqlEngine engine(*db_);
  auto result = Take(engine.Execute(ctx, plan.map_sql()));

  const auto t_ex = Clock::now();
  ExchangeCounters counters = exchange_->GatherBlocks(
      attempt, "gather",
      [&](Row& row) -> bool { return result.Next(&row); },
      [&](Row&& row) {
        rel->AddRow(std::move(row));
        Check(rel->GetStatus());
      });
  Check(result.GetStatus());
  Check(ctx.PreCommit());
  const uint64_t ex_us = ElapsedUs(t_ex);

  uint64_t finish_us = 0;
  if (rank_ == 0) {
    const auto t_fin = Clock::now();
    Check(rel->FinishSpill());
    *out_rows = RunReduceOnRelation(plan.reduce_sql(), std::move(rel));
    finish_us = ElapsedUs(t_fin);
  }
  CopyCounters(counters, stats);
  stats->set_map_us(ex_us);
  stats->set_exchange_us(ex_us);
  stats->set_finish_us(finish_us);
  stats->set_total_us(ElapsedUs(t0));
  stats->set_effective_strategy(plan.strategy());
}

void FlockNodeService::ExecuteHashShuffleTopK(uint64_t attempt,
                                              const proto::QueryPlan& plan,
                                              std::vector<Row>* out_rows,
                                              proto::ExecutionStats* stats) {
  const auto t0 = Clock::now();
  auto rel = std::make_shared<relational_detail::Relation>();
  rel->schema = BuildExchangeSchema(*db_, plan.fields());

  auto ctx = db_->BeginReadOnlyContext();
  SqlEngine engine(*db_);
  auto result = Take(engine.Execute(ctx, plan.map_sql()));

  const auto t_ex = Clock::now();
  ExchangeCounters counters = exchange_->ScatterBlocksByKey(
      attempt, "group_shuffle", 0,
      [&](Row& row) -> bool { return result.Next(&row); },
      [&](Row&& row) {
        rel->AddRow(std::move(row));
        Check(rel->GetStatus());
      });
  Check(result.GetStatus());
  Check(ctx.PreCommit());
  const uint64_t ex_us = ElapsedUs(t_ex);

  const auto t_fin = Clock::now();
  Check(rel->FinishSpill());
  std::vector<Row> local_top =
      RunReduceOnRelation(plan.reduce_sql(), std::move(rel));

  ExchangeCounters gather_c;
  std::vector<Row> gathered =
      exchange_->GatherRows(attempt, "group_winners", local_top, &gather_c);
  counters.Add(gather_c);

  if (rank_ == 0) {
    for (const Row& winner : gathered) {
      RequireColumns(winner, 2);
    }
    std::sort(gathered.begin(), gathered.end(),
              [](const Row& a, const Row& b) {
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
}

void FlockNodeService::ExecuteCountThresholdTopK(uint64_t attempt,
                                                 const proto::QueryPlan& plan,
                                                 std::vector<Row>* out_rows,
                                                 proto::ExecutionStats* stats) {
  const auto t0 = Clock::now();
  const uint32_t limit = plan.count_threshold_limit();

  if (limit == 0) {
    throw std::invalid_argument("count_threshold_limit must be positive");
  }

  // Execute local grouped count once into memory.
  auto ctx = db_->BeginReadOnlyContext();
  SqlEngine engine(*db_);
  auto result = Take(engine.Execute(ctx, plan.map_sql()));
  struct Entry {
    Value key;
    std::string key_id;
    int64_t count;
  };
  std::vector<Entry> local_entries;
  std::unordered_map<std::string, int64_t> local_map;
  std::unordered_map<std::string, Value> key_values;
  Row row;
  while (result.Next(&row)) {
    RequireColumns(row, 2);
    const int64_t cnt = row[1].AsInt64();
    std::string kid = ValueKeyString(row[0]);
    local_map[kid] = cnt;
    key_values[kid] = row[0];
    local_entries.push_back({row[0], std::move(kid), cnt});
  }
  Check(result.GetStatus());
  Check(ctx.PreCommit());
  const uint64_t map_us = ElapsedUs(t0);

  std::sort(local_entries.begin(), local_entries.end(),
            [](const Entry& a, const Entry& b) { return a.count > b.count; });
  const int64_t local_kth =
      (local_entries.size() >= limit) ? local_entries[limit - 1].count : 0;

  ExchangeCounters counters;
  const auto t_ex = Clock::now();
  // Round 1: Broadcast local kth bound.
  std::vector<Row> kth_rows = exchange_->BroadcastRows(
      attempt, "threshold_kth", {Row({Value(local_kth)})}, &counters);
  int64_t max_kth = 0;
  for (const auto& r : kth_rows) {
    RequireColumns(r, 1);
    max_kth = std::max(max_kth, r[0].AsInt64());
  }
  const int64_t cutoff = std::max<int64_t>(
      1, (max_kth / world_size_) +
             static_cast<int64_t>(max_kth % world_size_ != 0));

  // Round 2: Broadcast candidate keys with local count >= cutoff.
  std::vector<Row> local_cands;
  for (const auto& e : local_entries) {
    if (e.count < cutoff) {
      break;
    }
    local_cands.push_back(Row({e.key}));
  }
  std::vector<Row> all_cands = exchange_->BroadcastRows(
      attempt, "threshold_cands", local_cands, &counters);

  // Deduplicate candidate keys in identical deterministic order on all ranks.
  std::map<std::string, Value> unique_cands;
  for (const auto& r : all_cands) {
    RequireColumns(r, 1);
    unique_cands.emplace(ValueKeyString(r[0]), r[0]);
  }

  if (unique_cands.size() > 2048) {
    // Fallback to full gather when too many candidate keys qualify.
    stats->set_count_fallback(true);
    auto rel = std::make_shared<relational_detail::Relation>();
    if (rank_ == 0) {
      rel->schema = BuildExchangeSchema(*db_, plan.fields());
    }
    size_t idx = 0;
    ExchangeCounters fb = exchange_->GatherBlocks(
        attempt, "threshold_fallback",
        [&](Row& out) -> bool {
          if (idx >= local_entries.size()) {
            return false;
          }
          out = Row({local_entries[idx].key, Value(local_entries[idx].count)});
          ++idx;
          return true;
        },
        [&](Row&& gathered_row) {
          rel->AddRow(std::move(gathered_row));
          Check(rel->GetStatus());
        });
    counters.Add(fb);
    if (rank_ == 0) {
      Check(rel->FinishSpill());
      *out_rows = RunReduceOnRelation(plan.reduce_sql(), std::move(rel));
    }
    CopyCounters(counters, stats);
    stats->set_map_us(map_us);
    stats->set_exchange_us(ElapsedUs(t_ex));
    stats->set_total_us(ElapsedUs(t0));
    stats->set_effective_strategy("count-threshold-gather-fallback");
    return;
  }

  // Round 3: Gather exact local counts for all candidate keys to rank 0.
  std::vector<Value> exact_vec;
  exact_vec.reserve(unique_cands.size());
  for (const auto& [kid, _] : unique_cands) {
    auto it = local_map.find(kid);
    exact_vec.emplace_back(it != local_map.end() ? it->second : int64_t{0});
  }
  std::vector<Row> gathered = exchange_->GatherRows(
      attempt, "threshold_exact", {Row(std::move(exact_vec))}, &counters);

  const auto t_fin = Clock::now();
  if (rank_ == 0) {
    std::vector<std::pair<Value, int64_t>> totals;
    totals.reserve(unique_cands.size());
    size_t col = 0;
    for (const auto& [_, val] : unique_cands) {
      int64_t sum = 0;
      for (const auto& r : gathered) {
        RequireColumns(r, col + 1);
        AddCountOrSum(sum, r[col].AsInt64());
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
}

void FlockNodeService::ExecuteShardsJoin(uint64_t attempt,
                                         const proto::QueryPlan& plan,
                                         std::vector<Row>* out_rows,
                                         proto::ExecutionStats* stats) {
  const auto t0 = Clock::now();
  const auto& jp = plan.join_plan();
  const bool is_broadcast = (jp.strategy() == "broadcast");

  // Phase 1: Exchange build side and construct in-memory hash table on key col 0.
  std::unordered_map<std::string, std::vector<Row>> build_ht;
  auto ingest_build_row = [&](Row&& r) {
    RequireColumns(r, 1);
    if (r[0].IsNull()) {
      return;
    }
    build_ht[ValueKeyString(r[0])].push_back(std::move(r));
  };

  ExchangeCounters counters;
  {
    auto ctx = db_->BeginReadOnlyContext();
    SqlEngine engine(*db_);
    auto res = Take(engine.Execute(ctx, jp.build_sql()));
    auto producer = [&](Row& r) -> bool { return res.Next(&r); };
    ExchangeCounters c =
        is_broadcast
            ? exchange_->BroadcastBlocks(attempt, "join_build", producer,
                                         ingest_build_row)
            : exchange_->ScatterBlocksByKey(attempt, "join_build", 0, producer,
                                            ingest_build_row);
    Check(res.GetStatus());
    Check(ctx.PreCommit());
    counters.Add(c);
  }

  // Phase 2: Stream probe side and emit matched rows (or accumulate count).
  int64_t match_count = 0;
  std::vector<uint32_t> proj(jp.projection().begin(), jp.projection().end());
  auto probe_row = [&](const Row& probe) {
    RequireColumns(probe, 1);
    if (probe[0].IsNull()) {
      return;
    }
    auto it = build_ht.find(ValueKeyString(probe[0]));
    if (it == build_ht.end()) {
      return;
    }
    if (jp.count_only()) {
      AddCountOrSum(match_count, static_cast<int64_t>(it->second.size()));
      return;
    }
    const size_t p_cols = probe.Count();
    for (const auto& build : it->second) {
      std::vector<Value> vals;
      vals.reserve(proj.size());
      for (uint32_t slot : proj) {
        if (slot >= p_cols && slot - p_cols >= build.Count()) {
          throw std::invalid_argument("join projection slot out of range");
        }
        vals.push_back(slot < p_cols ? probe[slot] : build[slot - p_cols]);
      }
      out_rows->emplace_back(std::move(vals));
    }
  };

  {
    auto ctx = db_->BeginReadOnlyContext();
    SqlEngine engine(*db_);
    auto res = Take(engine.Execute(ctx, jp.probe_sql()));
    if (is_broadcast) {
      Row r;
      while (res.Next(&r)) {
        counters.mapped_rows++;
        counters.local_rows++;
        counters.received_rows++;
        probe_row(r);
      }
    } else {
      ExchangeCounters c = exchange_->ScatterBlocksByKey(
          attempt, "join_probe", 0,
          [&](Row& r) -> bool { return res.Next(&r); },
          [&](Row&& r) { probe_row(r); });
      counters.Add(c);
    }
    Check(res.GetStatus());
    Check(ctx.PreCommit());
  }

  if (jp.count_only()) {
    out_rows->push_back(Row({Value(match_count)}));
  }
  CopyCounters(counters, stats);
  stats->set_total_us(ElapsedUs(t0));
  stats->set_effective_strategy("shards-join-" + jp.strategy());
}

void FlockNodeService::ExecuteShardedTransfer(uint64_t attempt,
                                              const proto::QueryPlan& plan,
                                              const std::string& mode_override,
                                              std::vector<Row>* out_rows,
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

    [[nodiscard]] size_t IndexOf(const std::string& alias,
                                 const std::string& col) const {
      for (size_t i = 0; i < cols.size(); ++i) {
        if (cols[i].alias == alias && cols[i].col == col) {
          return i;
        }
      }
      throw std::runtime_error("missing transfer column: " + alias + "." + col);
    }
  };

  auto read_row = [](const Row& r, size_t width) {
    if (r.Count() != width) {
      throw std::runtime_error("transfer row width mismatch");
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
  std::unordered_map<std::string, IntRelation> rels;
  {
    auto ctx = db_->BeginReadOnlyContext();
    SqlEngine engine(*db_);
    for (const auto& [alias, sql] : tp.scans()) {
      IntRelation rel;
      const auto& col_list = tp.columns().at(alias);
      for (const auto& c : col_list.items()) {
        rel.cols.push_back({alias, c});
      }
      auto res = Take(engine.Execute(ctx, sql));
      Row row;
      while (res.Next(&row)) {
        rel.rows.push_back(read_row(row, rel.cols.size()));
      }
      Check(res.GetStatus());
      rels[alias] = std::move(rel);
    }
    Check(ctx.PreCommit());
  }
  const uint64_t map_us = ElapsedUs(t0);

  // Phase 2: Predicate transfer (forward / both) with native C++ Bloom/Exact
  // filters over binary Protobuf gRPC.
  ExchangeCounters counters;
  auto do_transfer = [&](const std::string& src_alias,
                         const std::string& src_col,
                         const std::string& dst_alias,
                         const std::string& dst_col,
                         const std::string& dir) {
    const auto& src = rels.at(src_alias);
    auto& dst = rels.at(dst_alias);
    const size_t src_pos = src.IndexOf(src_alias, src_col);
    FlockDomainFilter local_dom;
    for (const auto& r : src.rows) {
      if (r[src_pos]) {
        local_dom.Add(*r[src_pos]);
      }
    }
    const std::string chan =
        "xfer/" + dir + "/" + src_alias + "." + src_col + "->" + dst_alias +
        "." + dst_col;
    FlockDomainFilter global_dom =
        exchange_->BroadcastDomainFilter(attempt, chan, local_dom, &counters);
    const size_t dst_pos = dst.IndexOf(dst_alias, dst_col);
    std::vector<IntRow> kept;
    kept.reserve(dst.rows.size());
    for (auto& r : dst.rows) {
      if (r[dst_pos] && global_dom.Contains(*r[dst_pos])) {
        kept.push_back(std::move(r));
      }
    }
    dst.rows = std::move(kept);
  };

  if (mode != "off") {
    for (int i = tp.edges_size() - 1; i >= 0; --i) {
      const auto& e = tp.edges(i);
      do_transfer(e.child_alias(), e.child_col(), e.parent_alias(),
                  e.parent_col(), "forward");
    }
  }
  if (mode == "both") {
    for (int i = 0; i < tp.edges_size(); ++i) {
      const auto& e = tp.edges(i);
      do_transfer(e.parent_alias(), e.parent_col(), e.child_alias(),
                  e.child_col(), "reverse");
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
  IntRelation current = std::move(rels.at(tp.root_alias()));
  for (int i = 0; i < tp.edges_size(); ++i) {
    const auto& e = tp.edges(i);
    IntRelation child = std::move(rels.at(e.child_alias()));

    const size_t p_key = current.IndexOf(e.parent_alias(), e.parent_col());
    const size_t c_key = child.IndexOf(e.child_alias(), e.child_col());

    // Scatter child (build) on c_key.
    std::unordered_map<int64_t, std::vector<IntRow>> build_ht;
    {
      size_t idx = 0;
      ExchangeCounters c = exchange_->ScatterBlocksByKey(
          attempt, "xfer_join_build_" + std::to_string(i), c_key,
          [&](Row& out) -> bool {
            return next_keyed_row(child, c_key, idx, out);
          },
          [&](Row&& r) {
            auto row_v = read_row(r, child.cols.size());
            if (!row_v[c_key]) {
              return;
            }
            const int64_t k = *row_v[c_key];
            build_ht[k].push_back(std::move(row_v));
          });
      counters.Add(c);
    }

    // Scatter current (probe) on p_key and join.
    IntRelation next_rel;
    next_rel.cols = current.cols;
    next_rel.cols.insert(next_rel.cols.end(), child.cols.begin(),
                         child.cols.end());
    {
      size_t idx = 0;
      ExchangeCounters c = exchange_->ScatterBlocksByKey(
          attempt, "xfer_join_probe_" + std::to_string(i), p_key,
          [&](Row& out) -> bool {
            return next_keyed_row(current, p_key, idx, out);
          },
          [&](Row&& r) {
            auto p_vals = read_row(r, current.cols.size());
            if (!p_vals[p_key]) {
              return;
            }
            auto it = build_ht.find(*p_vals[p_key]);
            if (it == build_ht.end()) {
              return;
            }
            for (const auto& b_vals : it->second) {
              IntRow combined = p_vals;
              combined.insert(combined.end(), b_vals.begin(), b_vals.end());
              next_rel.rows.push_back(std::move(combined));
            }
          });
      counters.Add(c);
    }
    current = std::move(next_rel);
  }

  // Phase 4: Local partial aggregates + gather to rank 0.
  // Preserve the leading row count. Signal local overflow in that slot
  // so every worker still participates in the final gather.
  std::vector<Value> pv{Value(static_cast<int64_t>(current.rows.size()))};
  for (const auto& agg : tp.aggregates()) {
    if (agg.kind() == "count") {
      pv.emplace_back(static_cast<int64_t>(current.rows.size()));
    } else {
      const size_t pos = current.IndexOf(agg.alias(), agg.column());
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
  std::vector<Row> gathered = exchange_->GatherRows(
      attempt, "xfer_final", {Row(std::move(pv))}, &counters);
  if (rank_ == 0) {
    std::vector<Value> final_vals(static_cast<size_t>(tp.aggregates_size()));
    for (const auto& r : gathered) {
      RequireColumns(r, final_vals.size() + 1);
      if (r[0].AsInt64() < 0) {
        throw std::overflow_error("INT64 aggregate overflow");
      }
      for (size_t i = 0; i < final_vals.size(); ++i) {
        if (r[i + 1].IsNull()) {
          continue;
        }
        int64_t sum = final_vals[i].IsNull() ? 0 : final_vals[i].AsInt64();
        AddCountOrSum(sum, r[i + 1].AsInt64());
        final_vals[i] = Value(sum);
      }
    }
    out_rows->emplace_back(std::move(final_vals));
  }

  CopyCounters(counters, stats);
  stats->set_map_us(map_us);
  stats->set_total_us(ElapsedUs(t0));
  stats->set_effective_strategy("sharded-transfer-" + mode);
}

grpc::Status FlockNodeService::ExecuteQuery(
    grpc::ServerContext* /*context*/,
    const proto::ExecuteQueryRequest* request,
    proto::ExecuteQueryResponse* response) {
  response->set_attempt(request->attempt());
  try {
    if (!db_ || !exchange_) {
      throw std::runtime_error("node database/exchange not initialized");
    }
    const auto& plan = request->plan();
    std::vector<Row> rows;
    auto* stats = response->mutable_stats();
    if (plan.strategy() == "hash-shuffle-top-k" && world_size_ > 1) {
      ExecuteHashShuffleTopK(request->attempt(), plan, &rows, stats);
    } else if (plan.strategy() == "count-threshold-top-k" && world_size_ > 1) {
      ExecuteCountThresholdTopK(request->attempt(), plan, &rows, stats);
    } else if (plan.strategy() == "shards-join") {
      ExecuteShardsJoin(request->attempt(), plan, &rows, stats);
    } else if (plan.strategy() == "sharded-transfer") {
      ExecuteShardedTransfer(request->attempt(), plan,
                             request->transfer_mode_override(), &rows, stats);
    } else {
      ExecuteGatherPlan(request->attempt(), plan, &rows, stats);
    }
    for (const auto& r : rows) {
      if (plan.has_leading_constant()) {
        auto* out_r = response->add_rows();
        *out_r->add_values() = plan.leading_constant();
        for (size_t i = 0; i < r.Count(); ++i) {
          ValueToProto(r[i], out_r->add_values());
        }
      } else {
        RowToProto(r, response->add_rows());
      }
    }
    response->set_ok(true);
  } catch (const std::exception& e) {
    response->set_ok(false);
    response->set_error(e.what());
  }
  return grpc::Status::OK;
}

FlockNodeServer::~FlockNodeServer() { Stop(); }

std::string FlockNodeServer::Start(const std::string& listen_addr) {
  service_ = std::make_unique<FlockNodeService>();
  service_->SetShutdownCallback([this]() { Stop(); });
  grpc::ServerBuilder builder;
  builder.SetMaxReceiveMessageSize(64 * 1024 * 1024);
  builder.SetMaxSendMessageSize(64 * 1024 * 1024);
  int selected_port = 0;
  builder.AddListeningPort(listen_addr, grpc::InsecureServerCredentials(),
                           &selected_port);
  builder.RegisterService(service_.get());
  server_ = builder.BuildAndStart();
  if (!server_ || selected_port == 0) {
    throw std::runtime_error("failed to start FlockNodeServer on " +
                             listen_addr);
  }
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
  if (!stopped_.exchange(true) && server_) {
    server_->Shutdown();
  }
}

}  // namespace tinylamb::flock
