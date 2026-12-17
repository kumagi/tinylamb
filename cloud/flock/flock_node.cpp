// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#include "cloud/flock/flock_node.hpp"

#include <algorithm>
#include <chrono>
#include <limits>
#include <string_view>
#include <thread>

#include "cloud/flock/flock_planner.hpp"
#include "cloud/flock/flock_proto_util.hpp"
#include "common/flat_hash_map.hpp"
#include "common/log_message.hpp"
#include "executor/detail/query_memory.hpp"
#include "executor/detail/relation.hpp"
#include "query/sql_engine.hpp"

namespace tinylamb::flock {

namespace {
using Clock = std::chrono::steady_clock;
using State = FlockNodeService::NodeState;
using Rows = std::vector<Row>;
using Cnt = ExchangeCounters;

void RecordStats(proto::ExecutionStats* s, const ExchangeCounters& c,
                 Clock::time_point t0, std::string_view strat,
                 uint64_t map_us = 0, uint64_t ex_us = 0, uint64_t fin_us = 0) {
  s->set_mapped_rows(c.mapped_rows);
  s->set_cross_rows(c.cross_rows);
  s->set_local_rows(c.local_rows);
  s->set_received_rows(c.received_rows);
  s->set_peer_bytes_sent(c.peer_bytes_sent);
  s->set_peer_bytes_received(c.peer_bytes_received);
  s->set_map_us(map_us);
  s->set_exchange_us(ex_us);
  s->set_finish_us(fin_us);
  s->set_total_us(ElapsedUs(t0));
  s->set_effective_strategy(std::string(strat));
}

Status AddChecked(int64_t& sum, int64_t v) {
  return __builtin_add_overflow(sum, v, &sum)
             ? StatusError(StatusCode::kIsInfinity, "INT64 aggregate overflow")
             : Status::kSuccess;
}

Status RequireCols(const Row& row, size_t count) {
  return row.Count() < count ? Inv("Flock row has too few columns")
                             : Status::kSuccess;
}

struct MemTracker {
  QueryMemoryCharge q;
  size_t ovh{0};
  Status Add(size_t payload, size_t cur) {
    if ((payload > 0 && !q.TryAdd(payload)) ||
        (cur > ovh && !q.TryAdd(cur - ovh))) {
      return StatusError(StatusCode::kMemoryLimitExceeded, "budget exceeded");
    }
    if (cur < ovh) {
      q.Release(ovh - cur);
    }
    ovh = cur;
    return Status::kSuccess;
  }
  Status PushRow(std::vector<Row>& rows, Row&& r) {
    const size_t b = EstimateRowBytesFast(r);
    rows.push_back(std::move(r));
    return Add(b, rows.capacity() * sizeof(Row));
  }
};

template <typename Fn>
Status RunRoSql(Database& db, const std::string& sql, Fn&& fn) {
  auto ctx = db.BeginReadOnlyContext();
  SqlEngine engine(db);
  ASSIGN_OR_RETURN(QueryResult, res, engine.Execute(ctx, sql));
  RETURN_IF_FAIL(fn(res));
  RETURN_IF_FAIL(res.GetStatus());
  return ctx.PreCommit();
}

struct HashJoinIndex {
  struct Bucket {
    int32_t head{-1}, tail{-1};
    int64_t count{0};
  };
  HashJoinIndex() = default;
  explicit HashJoinIndex(size_t k) : key_col(k) {}
  size_t key_col{0};
  FlatHashMap<Value, Bucket> buckets;
  std::vector<Row> rows;
  std::vector<int32_t> next;
  MemTracker mem;

  Status Insert(Row&& row) {
    if (rows.size() >=
        static_cast<size_t>(std::numeric_limits<int32_t>::max())) {
      return StatusError(StatusCode::kMemoryLimitExceeded, "hash overflow");
    }
    auto it = buckets.find(row[key_col]);
    const size_t pb =
        EstimateRowBytesFast(row) +
        (it == buckets.end() ? EstimateValueBytes(row[key_col]) : 0);
    const auto idx = static_cast<int32_t>(rows.size());
    next.push_back(-1);
    if (it == buckets.end()) {
      buckets.emplace(row[key_col],
                      Bucket{.head = idx, .tail = idx, .count = 1});
    } else {
      next[static_cast<size_t>(it->second.tail)] = idx;
      it->second.tail = idx;
      it->second.count++;
    }
    rows.push_back(std::move(row));
    return mem.Add(pb, buckets.MemoryBytes() + (rows.capacity() * sizeof(Row)) +
                           (next.capacity() * sizeof(int32_t)));
  }
};

Status ProbeHashRow(const HashJoinIndex& ht, const Row& p, size_t probe_key,
                    const std::vector<uint32_t>* proj, int64_t* match_cnt,
                    std::vector<Row>* out, MemTracker* out_mem) {
  RETURN_IF_FAIL(RequireCols(p, probe_key + 1));
  if (p[probe_key].IsNull()) {
    return Status::kSuccess;
  }
  auto it = ht.buckets.find(p[probe_key]);
  if (it == ht.buckets.end()) {
    return Status::kSuccess;
  }
  if (match_cnt != nullptr) {
    return AddChecked(*match_cnt, it->second.count);
  }
  const size_t pc = p.Count();
  for (int32_t bi = it->second.head; bi != -1;
       bi = ht.next[static_cast<size_t>(bi)]) {
    const Row& b = ht.rows[static_cast<size_t>(bi)];
    std::vector<Value> vals;
    if (proj != nullptr) {
      vals.reserve(proj->size());
      for (uint32_t slot : *proj) {
        if (slot >= pc && slot - pc >= b.Count()) {
          return Inv("bad proj slot");
        }
        vals.push_back(slot < pc ? p[slot] : b[slot - pc]);
      }
    } else {
      vals = p.values_;
      vals.insert(vals.end(), b.values_.begin(), b.values_.end());
    }
    RETURN_IF_FAIL(out_mem->PushRow(*out, Row(std::move(vals))));
  }
  return Status::kSuccess;
}

Status ExchangeAndReduce(const State& st, uint64_t attempt,
                         const std::string& chan, const proto::QueryPlan& plan,
                         bool scatter, const FlockExchange::RowProducer& prod,
                         std::vector<Row>* out, ExchangeCounters* c_out,
                         uint64_t* ex_us) {
  auto rel = std::make_shared<relational_detail::Relation>();
  if (scatter || st.rank == 0) {
    RETURN_IF_FAIL(
        TakeInto(BuildExchangeSchema(*st.db, plan.fields()), rel->schema));
  }
  const auto t_ex = Clock::now();
  RETURN_IF_FAIL(
      TakeInto(st.exchange->ExchangeBlocks(
                   attempt, chan, !scatter,
                   scatter ? std::optional<size_t>(0) : std::nullopt, prod,
                   [&](Row&& row) {
                     rel->AddRow(std::move(row));
                     return rel->GetStatus();
                   }),
               *c_out));
  *ex_us = ElapsedUs(t_ex);
  if (scatter || st.rank == 0) {
    RETURN_IF_FAIL(rel->FinishSpill());
    std::vector<Row> exchange_rows;
    if (!rel->HasSpill()) {
      exchange_rows = std::move(rel->rows);
    } else {
      RETURN_IF_FAIL(
          rel->ForEachRow([&](const Row& r) { exchange_rows.push_back(r); }));
    }
    auto ctx = st.db->BeginReadOnlyContext();
    SqlEngine engine(*st.db);
    engine.RegisterPrebuiltCte("tlflock_exchange", std::move(exchange_rows),
                               rel->schema);
    ASSIGN_OR_RETURN(Executor, exec, engine.Prepare(ctx, plan.reduce_sql()));
    for (Row r; exec->Next(&r);) {
      out->push_back(std::move(r));
    }
    RETURN_IF_FAIL(exec->GetStatus());
    RETURN_IF_FAIL(ctx.PreCommit());
  }
  return Status::kSuccess;
}

Status RunMapExchange(const State& st, uint64_t att, const char* chan,
                      const proto::QueryPlan& plan, bool scatter,
                      std::vector<Row>* out, ExchangeCounters* c,
                      uint64_t* ex_us) {
  return RunRoSql(*st.db, plan.map_sql(), [&](QueryResult& res) {
    return ExchangeAndReduce(st, att, chan, plan, scatter, MakeRowProducer(res),
                             out, c, ex_us);
  });
}

Status ExecGather(const State& st, uint64_t att, const proto::QueryPlan& plan,
                  std::vector<Row>* out, proto::ExecutionStats* stats) {
  const auto t0 = Clock::now();
  ExchangeCounters c;
  uint64_t ex_us = 0;
  RETURN_IF_FAIL(
      RunMapExchange(st, att, "gather", plan, false, out, &c, &ex_us));
  RecordStats(stats, c, t0, plan.strategy(), ex_us, ex_us,
              st.rank == 0 ? ElapsedUs(t0) - ex_us : 0);
  return Status::kSuccess;
}

Status ExecHashShuffleTopK(const State& st, uint64_t att,
                           const proto::QueryPlan& plan, std::vector<Row>* out,
                           proto::ExecutionStats* stats) {
  const auto t0 = Clock::now();
  ExchangeCounters c, gc;
  uint64_t ex_us = 0;
  std::vector<Row> local_top;
  RETURN_IF_FAIL(RunMapExchange(st, att, "group_shuffle", plan, true,
                                &local_top, &c, &ex_us));
  const auto t_fin = Clock::now();
  ASSIGN_OR_RETURN(
      Rows, g,
      st.exchange->ExchangeRows(att, "group_winners", true, local_top, &gc));
  c.Add(gc);
  if (st.rank == 0) {
    for (const Row& w : g) {
      RETURN_IF_FAIL(RequireCols(w, 2));
    }
    std::sort(g.begin(), g.end(), [](const Row& a, const Row& b) {
      return a[1].AsInt64() > b[1].AsInt64();
    });
    if (g.size() > plan.group_shuffle_limit()) {
      g.resize(plan.group_shuffle_limit());
    }
    *out = std::move(g);
  }
  RecordStats(stats, c, t0, "hash-shuffle-top-k", 0, ex_us, ElapsedUs(t_fin));
  return Status::kSuccess;
}

Status ExecCountThresholdTopK(const State& st, uint64_t att,
                              const proto::QueryPlan& plan,
                              std::vector<Row>* out,
                              proto::ExecutionStats* stats) {
  const auto t0 = Clock::now();
  const uint32_t limit = plan.count_threshold_limit();
  RETURN_IF_FAIL(Require(limit > 0, "count_threshold_limit must be positive"));
  MemTracker mem;
  FlatHashMap<Value, int64_t> lmap;
  RETURN_IF_FAIL(
      RunRoSql(*st.db, plan.map_sql(), [&](QueryResult& res) -> Status {
        for (Row r; res.Next(&r);) {
          RETURN_IF_FAIL(RequireCols(r, 2));
          lmap.insert_or_assign(r[0], r[1].AsInt64());
          RETURN_IF_FAIL(
              mem.Add((EstimateValueBytes(r[0]) * 2) + 24, lmap.MemoryBytes()));
        }
        return Status::kSuccess;
      }));
  const uint64_t map_us = ElapsedUs(t0);

  int64_t lkth = 0;
  if (lmap.size() >= limit) {
    std::vector<int64_t> counts;
    counts.reserve(lmap.size());
    for (const auto& [_, cnt] : lmap) {
      counts.push_back(cnt);
    }
    std::nth_element(counts.begin(), counts.begin() + (limit - 1), counts.end(),
                     std::greater<>{});
    lkth = counts[limit - 1];
  }

  ExchangeCounters c;
  const auto t_ex = Clock::now();
  ASSIGN_OR_RETURN(Rows, kths,
                   st.exchange->ExchangeRows(att, "threshold_kth", false,
                                             {Row({Value(lkth)})}, &c));
  int64_t max_kth = 0;
  for (const auto& r : kths) {
    RETURN_IF_FAIL(RequireCols(r, 1));
    max_kth = std::max(max_kth, r[0].AsInt64());
  }
  const int64_t cutoff = std::max<int64_t>(
      1, (max_kth / st.world_size) +
             static_cast<int64_t>(max_kth % st.world_size != 0));
  std::vector<Row> lcands;
  for (const auto& [k, cnt] : lmap) {
    if (cnt >= cutoff) {
      lcands.push_back(Row({k}));
    }
  }
  ASSIGN_OR_RETURN(
      Rows, acands,
      st.exchange->ExchangeRows(att, "threshold_cands", false, lcands, &c));

  FlatHashMap<Value, uint8_t> seen;
  std::vector<Value> cands;
  for (const auto& r : acands) {
    RETURN_IF_FAIL(RequireCols(r, 1));
    if (seen.try_emplace(r[0], 1).second) {
      cands.push_back(r[0]);
      RETURN_IF_FAIL(mem.Add(EstimateValueBytes(r[0]) * 2,
                             lmap.MemoryBytes() + seen.MemoryBytes() +
                                 (cands.capacity() * sizeof(Value))));
    }
  }
  std::sort(cands.begin(), cands.end(), [](const Value& a, const Value& b) {
    return CompareForOrderBy(a, b) < 0;
  });

  if (cands.size() > 2048) {
    stats->set_count_fallback(true);
    auto it = lmap.begin();
    ExchangeCounters fb;
    uint64_t fb_us = 0;
    RETURN_IF_FAIL(ExchangeAndReduce(
        st, att, "threshold_fallback", plan, false,
        [&](Row& r) -> StatusOr<bool> {
          if (it == lmap.end()) {
            return false;
          }
          r = Row({it->first, Value(it->second)});
          return ++it, true;
        },
        out, &fb, &fb_us));
    c.Add(fb);
    RecordStats(stats, c, t0, "count-threshold-gather-fallback", map_us,
                ElapsedUs(t_ex));
    return Status::kSuccess;
  }

  std::vector<Value> exact;
  exact.reserve(cands.size());
  for (const Value& k : cands) {
    auto it = lmap.find(k);
    exact.emplace_back(it != lmap.end() ? it->second : int64_t{0});
  }
  ASSIGN_OR_RETURN(Rows, g,
                   st.exchange->ExchangeRows(att, "threshold_exact", true,
                                             {Row(std::move(exact))}, &c));
  const auto t_fin = Clock::now();
  if (st.rank == 0) {
    std::vector<std::pair<Value, int64_t>> totals;
    totals.reserve(cands.size());
    for (size_t col = 0; col < cands.size(); ++col) {
      int64_t sum = 0;
      for (const auto& r : g) {
        RETURN_IF_FAIL(RequireCols(r, col + 1));
        RETURN_IF_FAIL(AddChecked(sum, r[col].AsInt64()));
      }
      totals.emplace_back(cands[col], sum);
    }
    std::sort(totals.begin(), totals.end(),
              [](const auto& a, const auto& b) { return a.second > b.second; });
    if (totals.size() > limit) {
      totals.resize(limit);
    }
    out->reserve(totals.size());
    for (auto& [k, cnt] : totals) {
      out->push_back(Row({std::move(k), Value(cnt)}));
    }
  }
  RecordStats(stats, c, t0, "count-threshold-top-k", map_us, ElapsedUs(t_ex),
              ElapsedUs(t_fin));
  return Status::kSuccess;
}

Status ExecShardsJoin(const State& st, uint64_t att,
                      const proto::QueryPlan& plan, std::vector<Row>* out,
                      proto::ExecutionStats* stats) {
  const auto t0 = Clock::now();
  const auto& jp = plan.join_plan();
  const bool bcast = (jp.strategy() == "broadcast");
  auto ctx = st.db->BeginReadOnlyContext();
  SqlEngine engine(*st.db);
  HashJoinIndex ht{0};
  ExchangeCounters c;
  {
    ASSIGN_OR_RETURN(QueryResult, res, engine.Execute(ctx, jp.build_sql()));
    ASSIGN_OR_RETURN(Cnt, bc,
                     st.exchange->ExchangeBlocks(
                         att, "join_build", false,
                         bcast ? std::nullopt : std::optional<size_t>(0),
                         MakeRowProducer(res), [&](Row&& r) -> Status {
                           RETURN_IF_FAIL(RequireCols(r, 1));
                           return r[0].IsNull() ? Status::kSuccess
                                                : ht.Insert(std::move(r));
                         }));
    RETURN_IF_FAIL(res.GetStatus());
    c.Add(bc);
  }
  int64_t match_cnt = 0;
  std::vector<uint32_t> proj(jp.projection().begin(), jp.projection().end());
  MemTracker out_mem;
  {
    ASSIGN_OR_RETURN(QueryResult, res, engine.Execute(ctx, jp.probe_sql()));
    auto probe = [&](const Row& r) {
      return ProbeHashRow(ht, r, 0, &proj,
                          jp.count_only() ? &match_cnt : nullptr, out,
                          &out_mem);
    };
    if (bcast) {
      for (Row r; res.Next(&r);) {
        c.mapped_rows++;
        c.local_rows++;
        c.received_rows++;
        RETURN_IF_FAIL(probe(r));
      }
    } else {
      ASSIGN_OR_RETURN(Cnt, pc,
                       st.exchange->ExchangeBlocks(
                           att, "join_probe", false, 0, MakeRowProducer(res),
                           [&](Row&& r) { return probe(r); }));
      c.Add(pc);
    }
    RETURN_IF_FAIL(res.GetStatus());
  }
  RETURN_IF_FAIL(ctx.PreCommit());
  if (jp.count_only()) {
    out->push_back(Row({Value(match_cnt)}));
  }
  RecordStats(stats, c, t0, "shards-join-" + jp.strategy());
  return Status::kSuccess;
}

Status ExecShardedTransfer(const State& st, uint64_t att,
                           const proto::QueryPlan& plan,
                           const std::string& mode_override,
                           std::vector<Row>* out,
                           proto::ExecutionStats* stats) {
  const auto t0 = Clock::now();
  const auto& tp = plan.transfer_plan();
  const std::string mode = mode_override.empty() ? tp.mode() : mode_override;
  struct Rel {
    std::vector<std::string> keys;
    std::vector<Row> rows;
    MemTracker mem;
  };
  auto col_idx = [](const Rel& rel, const std::string& k) -> StatusOr<size_t> {
    auto it = std::ranges::find(rel.keys, k);
    return it == rel.keys.end()
               ? StatusOr<size_t>(Inv("missing: " + k))
               : StatusOr<size_t>(static_cast<size_t>(it - rel.keys.begin()));
  };
  FlatHashMap<std::string, Rel> rels;
  {
    auto ctx = st.db->BeginReadOnlyContext();
    SqlEngine engine(*st.db);
    for (const auto& [alias, sql] : tp.scans()) {
      auto cit = tp.columns().find(alias);
      RETURN_IF_FAIL(Require(cit != tp.columns().end(), "no cols"));
      Rel rel;
      for (const auto& col : cit->second.items()) {
        std::string key = alias;
        key += '.';
        key += col;
        rel.keys.push_back(std::move(key));
      }
      ASSIGN_OR_RETURN(QueryResult, res, engine.Execute(ctx, sql));
      for (Row r; res.Next(&r);) {
        RETURN_IF_FAIL(Require(r.Count() == rel.keys.size(), "width"));
        RETURN_IF_FAIL(rel.mem.PushRow(rel.rows, std::move(r)));
      }
      RETURN_IF_FAIL(res.GetStatus());
      rels[alias] = std::move(rel);
    }
    RETURN_IF_FAIL(ctx.PreCommit());
  }
  const uint64_t map_us = ElapsedUs(t0);

  ExchangeCounters c;
  const int passes = (mode == "both") ? 2 : (mode == "off" ? 0 : 1);
  for (int pass = 0; pass < passes; ++pass) {
    for (int j = 0; j < tp.edges_size(); ++j) {
      const auto& e = tp.edges(pass == 0 ? tp.edges_size() - 1 - j : j);
      const auto& sa = pass == 0 ? e.child_alias() : e.parent_alias();
      const auto& sc = pass == 0 ? e.child_col() : e.parent_col();
      const auto& da = pass == 0 ? e.parent_alias() : e.child_alias();
      const auto& dc = pass == 0 ? e.parent_col() : e.child_col();
      auto sit = rels.find(sa), dit = rels.find(da);
      RETURN_IF_FAIL(Require(sit != rels.end() && dit != rels.end(), "alias"));
      std::string src_key = sa;
      src_key += '.';
      src_key += sc;
      ASSIGN_OR_RETURN(size_t, sp, col_idx(sit->second, src_key));
      FlockDomainFilter local_dom;
      for (const auto& r : sit->second.rows) {
        if (!r[sp].IsNull()) {
          local_dom.Add(r[sp].AsInt64());
        }
      }
      std::string dst_key = da;
      dst_key += '.';
      dst_key += dc;
      std::string chan = "xfer/";
      chan += (pass == 0 ? "forward" : "reverse");
      chan += '/';
      chan += src_key;
      chan += "->";
      chan += dst_key;
      ASSIGN_OR_RETURN(
          FlockDomainFilter, gdom,
          st.exchange->BroadcastDomainFilter(att, chan, local_dom, &c));
      auto& dst = dit->second;
      ASSIGN_OR_RETURN(size_t, dp, col_idx(dst, dst_key));
      std::erase_if(dst.rows, [&](const Row& r) {
        return r[dp].IsNull() || !gdom.Contains(r[dp].AsInt64());
      });
    }
  }

  auto rit = rels.find(tp.root_alias());
  RETURN_IF_FAIL(Require(rit != rels.end(), "no root"));
  Rel cur = std::move(rit->second);
  auto scatter_rel = [&](const std::string& ch, const Rel& rel, size_t k,
                         const FlockExchange::RowConsumer& on_row) -> Status {
    size_t idx = 0;
    ASSIGN_OR_RETURN(
        Cnt, sc,
        st.exchange->ExchangeBlocks(
            att, ch, false, k,
            [&](Row& r) -> StatusOr<bool> {
              while (idx < rel.rows.size() && rel.rows[idx][k].IsNull()) {
                ++idx;
              }
              if (idx >= rel.rows.size()) {
                return false;
              }
              return (r = rel.rows[idx++]), true;
            },
            [&](Row&& r) -> Status {
              RETURN_IF_FAIL(Require(r.Count() == rel.keys.size(), "width"));
              return r[k].IsNull() ? Status::kSuccess : on_row(std::move(r));
            }));
    c.Add(sc);
    return Status::kSuccess;
  };

  for (int i = 0; i < tp.edges_size(); ++i) {
    const auto& e = tp.edges(i);
    auto cit = rels.find(e.child_alias());
    RETURN_IF_FAIL(Require(cit != rels.end(), "no child"));
    Rel child = std::move(cit->second);
    ASSIGN_OR_RETURN(size_t, pk,
                     col_idx(cur, e.parent_alias() + "." + e.parent_col()));
    ASSIGN_OR_RETURN(size_t, ck,
                     col_idx(child, e.child_alias() + "." + e.child_col()));
    HashJoinIndex ht{ck};
    RETURN_IF_FAIL(
        scatter_rel("xfer_join_build_" + std::to_string(i), child, ck,
                    [&](Row&& r) { return ht.Insert(std::move(r)); }));
    Rel next;
    next.keys = cur.keys;
    next.keys.insert(next.keys.end(), child.keys.begin(), child.keys.end());
    RETURN_IF_FAIL(scatter_rel(
        "xfer_join_probe_" + std::to_string(i), cur, pk, [&](Row&& pv) {
          return ProbeHashRow(ht, pv, pk, nullptr, nullptr, &next.rows,
                              &next.mem);
        }));
    cur = std::move(next);
  }

  std::vector<Value> pv{Value(static_cast<int64_t>(cur.rows.size()))};
  for (const auto& agg : tp.aggregates()) {
    if (agg.kind() == "count") {
      pv.emplace_back(static_cast<int64_t>(cur.rows.size()));
      continue;
    }
    ASSIGN_OR_RETURN(size_t, pos,
                     col_idx(cur, agg.alias() + "." + agg.column()));
    int64_t sum = 0;
    bool any = false;
    for (const auto& r : cur.rows) {
      if (!r[pos].IsNull()) {
        if (!AddChecked(sum, r[pos].AsInt64()).ok()) {
          pv.front() = Value(int64_t{-1});
          break;
        }
        any = true;
      }
    }
    pv.push_back(any ? Value(sum) : Value());
  }
  ASSIGN_OR_RETURN(Rows, g,
                   st.exchange->ExchangeRows(att, "xfer_final", true,
                                             {Row(std::move(pv))}, &c));
  if (st.rank == 0) {
    std::vector<Value> finals(static_cast<size_t>(tp.aggregates_size()));
    for (const auto& r : g) {
      RETURN_IF_FAIL(RequireCols(r, finals.size() + 1));
      if (r[0].AsInt64() < 0) {
        return StatusError(StatusCode::kIsInfinity, "INT64 aggregate overflow");
      }
      for (size_t i = 0; i < finals.size(); ++i) {
        if (!r[i + 1].IsNull()) {
          int64_t sum = finals[i].IsNull() ? 0 : finals[i].AsInt64();
          RETURN_IF_FAIL(AddChecked(sum, r[i + 1].AsInt64()));
          finals[i] = Value(sum);
        }
      }
    }
    out->emplace_back(std::move(finals));
  }
  RecordStats(stats, c, t0, "sharded-transfer-" + mode, map_us);
  return Status::kSuccess;
}
}  // namespace

FlockNodeService::NodeState FlockNodeService::SnapshotState() {
  std::scoped_lock lk(state_mu_);
  return NodeState{.rank = rank_,
                   .world_size = world_size_,
                   .db = db_,
                   .exchange = exchange_};
}

grpc::Status FlockNodeService::LoadDatabase(
    [[maybe_unused]] grpc::ServerContext* context,
    const proto::LoadDatabaseRequest* request,
    proto::LoadDatabaseResponse* response) {
  std::shared_ptr<FlockExchange> prev_ex;
  const Status st = [&]() -> Status {
    const uint32_t rank = request->rank(),
                   ws = std::max<uint32_t>(1, request->world_size());
    FlockTlsOptions tls;
    {
      std::scoped_lock lk(state_mu_);
      prev_ex = std::move(exchange_);
      tls = tls_options_;
      db_.reset();
    }
    if (prev_ex) {
      prev_ex->Shutdown();
      prev_ex.reset();
    }
    if (!request->source_db_prefix().empty()) {
      std::vector<std::pair<std::string, std::string>> kshards;
      for (const auto& ks : request->key_shards()) {
        kshards.emplace_back(ks.table(), ks.key_column());
      }
      RETURN_IF_FAIL(FlockPlanner::BuildShardedDatabase(
          request->source_db_prefix(), request->db_prefix(), rank, ws,
          {request->shard_tables().begin(), request->shard_tables().end()},
          kshards));
    }
    ASSIGN_OR_RETURN(std::unique_ptr<Database>, opened,
                     Database::Create(request->db_prefix()));
    auto sdb = std::shared_ptr<Database>(std::move(opened));
    auto sex = std::make_shared<FlockExchange>(rank, ws, std::move(tls));
    ASSIGN_OR_RETURN(std::vector<proto::TableMeta>, metas,
                     InspectDatabaseMeta(*sdb));
    {
      std::scoped_lock lk(state_mu_);
      rank_ = rank;
      world_size_ = ws;
      db_ = std::move(sdb);
      exchange_ = std::move(sex);
    }
    for (auto& m : metas) {
      *response->add_tables() = std::move(m);
    }
    response->set_rank(rank);
    return Status::kSuccess;
  }();
  return FinishFlockResponse(st, response);
}

grpc::Status FlockNodeService::SetTopology(
    [[maybe_unused]] grpc::ServerContext* context,
    const proto::SetTopologyRequest* request,
    proto::SetTopologyResponse* response) {
  auto ex = SnapshotState().exchange;
  return FinishFlockResponse(ex ? ex->SetTopology({request->endpoints().begin(),
                                                   request->endpoints().end()})
                                : IoErr("no DB"),
                             response);
}

grpc::Status FlockNodeService::ExchangeStream(
    [[maybe_unused]] grpc::ServerContext* context,
    grpc::ServerReader<proto::ExchangePacket>* reader,
    proto::ExchangeAck* response) {
  auto ex = SnapshotState().exchange;
  if (!ex) {
    return FinishFlockResponse(IoErr("no ex"), response);
  }
  uint64_t count = 0, attempt = 0;
  bool has_stream = false, saw_end = false;
  std::string chan;
  for (;;) {
    proto::ExchangePacket pkt;
    if (!reader->Read(&pkt)) {
      break;
    }
    if (!has_stream) {
      has_stream = true;
      attempt = pkt.attempt();
      chan = pkt.channel();
    }
    saw_end |= pkt.is_end();
    if (const Status st = ex->OnIncomingPacket(std::move(pkt)); !st.ok()) {
      ex->FailBox(attempt, chan, ToString(st));
      return FinishFlockResponse(st, response);
    }
    ++count;
  }
  if (has_stream && !saw_end) {
    const std::string err = "exchange stream closed before end";
    ex->FailBox(attempt, chan, err);
    return FinishFlockResponse(IoErr(err), response);
  }
  response->set_received_packets(count);
  return FinishFlockResponse(Status::kSuccess, response);
}

grpc::Status FlockNodeService::Shutdown(
    [[maybe_unused]] grpc::ServerContext* context,
    [[maybe_unused]] const proto::ShutdownRequest* request,
    proto::ShutdownResponse* response) {
  response->set_ok(true);
  if (auto cb = [&] {
        std::scoped_lock lk(state_mu_);
        return shutdown_cb_;
      }()) {
    cb();
  }
  return grpc::Status::OK;
}

grpc::Status FlockNodeService::ExecuteQuery(
    [[maybe_unused]] grpc::ServerContext* context,
    const proto::ExecuteQueryRequest* request,
    proto::ExecuteQueryResponse* response) {
  response->set_attempt(request->attempt());
  const NodeState st = SnapshotState();
  if (!st.db || !st.exchange) {
    return FinishFlockResponse(
        StatusError(StatusCode::kRuntimeError, "node not ready"), response);
  }
  const auto& plan = request->plan();
  std::vector<Row> rows;
  auto* stats = response->mutable_stats();
  const auto& strat = plan.strategy();
  Status status =
      (strat == "hash-shuffle-top-k" && st.world_size > 1)
          ? ExecHashShuffleTopK(st, request->attempt(), plan, &rows, stats)
      : (strat == "count-threshold-top-k" && st.world_size > 1)
          ? ExecCountThresholdTopK(st, request->attempt(), plan, &rows, stats)
      : (strat == "shards-join")
          ? ExecShardsJoin(st, request->attempt(), plan, &rows, stats)
      : (strat == "sharded-transfer")
          ? ExecShardedTransfer(st, request->attempt(), plan,
                                request->transfer_mode_override(), &rows, stats)
          : ExecGather(st, request->attempt(), plan, &rows, stats);
  for (size_t i = 0; i < rows.size() && status.ok(); ++i) {
    auto* dst = response->add_rows();
    if (plan.has_leading_constant()) {
      *dst->add_values() = plan.leading_constant();
    }
    status = RowToProto(rows[i], dst);
  }
  if (!status.ok()) {
    response->clear_rows();
  }
  return FinishFlockResponse(status, response);
}

struct FlockNodeServer::ShutdownWorker {
  explicit ShutdownWorker(std::function<void()> fn) : thread(std::move(fn)) {}
  std::thread thread;
};

FlockNodeServer::FlockNodeServer() = default;
FlockNodeServer::FlockNodeServer(FlockTlsOptions tls_options)
    : tls_options_(std::move(tls_options)) {}
FlockNodeServer::~FlockNodeServer() { Stop(); }

std::string FlockNodeServer::Start(const std::string& listen_addr) {
  Stop();
  last_error_.clear();
  auto creds = BuildFlockServerCredentials(listen_addr, tls_options_);
  if (!creds.HasValue()) {
    last_error_ = ToString(creds.GetStatus());
    LOG(ERROR) << "FlockNodeServer start failed: " << last_error_;
    return {};
  }
  service_ = std::make_unique<FlockNodeService>(tls_options_);
  {
    std::scoped_lock lk(shutdown_mu_);
    shutdown_requested_ = shutdown_thread_exit_ = false;
  }
  stopped_.store(false);
  grpc::ServerBuilder b;
  b.SetMaxReceiveMessageSize(kMaxGrpcMessageBytes);
  b.SetMaxSendMessageSize(kMaxGrpcMessageBytes);
  int port = 0;
  b.AddListeningPort(listen_addr, creds.MoveValue(), &port);
  b.RegisterService(service_.get());
  server_ = b.BuildAndStart();
  if (!server_ || port == 0) {
    last_error_ = "gRPC BuildAndStart failed on " + listen_addr;
    LOG(ERROR) << last_error_;
    return {};
  }
  shutdown_worker_ = std::make_unique<ShutdownWorker>([this]() {
    std::unique_lock<std::mutex> lk(shutdown_mu_);
    shutdown_cv_.wait(
        lk, [this]() { return shutdown_requested_ || shutdown_thread_exit_; });
    if (!shutdown_thread_exit_ && !stopped_.exchange(true) && server_) {
      lk.unlock();
      server_->Shutdown();
    }
  });
  service_->SetShutdownCallback([this]() {
    {
      std::scoped_lock lk(shutdown_mu_);
      shutdown_requested_ = true;
    }
    shutdown_cv_.notify_one();
  });
  const auto colon = listen_addr.rfind(':');
  std::string host =
      colon == std::string::npos ? "127.0.0.1" : listen_addr.substr(0, colon);
  if (host == "0.0.0.0" || host.empty()) {
    host = "127.0.0.1";
  }
  return bound_addr_ = host + ":" + std::to_string(port);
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
