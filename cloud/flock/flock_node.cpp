// Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0.
#include "cloud/flock/flock_node.hpp"

#include <algorithm>
#include <chrono>
#include <functional>
#include <span>
#include <string_view>
#include <thread>
#include <unordered_map>

#include "cloud/flock/flock_planner.hpp"
#include "cloud/flock/flock_proto_util.hpp"
#include "common/log_message.hpp"
#include "common/statement_deadline.hpp"
#include "executor/detail/ooc/alloc_safe.hpp"
#include "executor/detail/ooc/chunk_codec.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "executor/detail/pipeline/tile_view_adapter.hpp"
#include "executor/detail/query_memory.hpp"
#include "query/plan_cache.hpp"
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

using Input = std::shared_ptr<const OocSharedCteState>;
using BatchConsumer = std::function<Status(const DataChunk&)>;
using Consumer = FlockExchange::RowConsumer;
class SqlSource final : public PipelineSource {
 public:
  SqlSource(std::shared_ptr<SqlEngine> engine, QueryResult result,
            uint64_t* map_us)
      : engine_(std::move(engine)),
        result_(std::move(result)),
        map_us_(map_us) {}
  [[nodiscard]] bool IsTileNative() const noexcept override { return true; }
  StatusOr<bool> NextTile(PipelineContext*, TileArena& arena, TileView* out,
                          size_t max_rows) override {
    out->Reset();
    if (!has_pending_) {
      const auto begin = Clock::now();
      const auto n = result_.NextBatch(&scratch_, max_rows);
      if (map_us_) *map_us_ += ElapsedUs(begin);
      RETURN_IF_FAIL(result_.GetStatus());
      if (n == 0) return false;
      has_pending_ = true;
    }
    RETURN_IF_FAIL(TileViewFromDataChunk(scratch_, arena, out));
    has_pending_ = false;
    scratch_.Reset();
    return true;
  }
  std::string Describe() const override { return "ExchangeInput"; }

 private:
  std::shared_ptr<SqlEngine> engine_;
  QueryResult result_;
  uint64_t* map_us_;
  DataChunk scratch_;
  bool has_pending_{false};
};
struct Stream {
  Schema schema;
  std::shared_ptr<PipelineSource> source;
};

Stream Read(const Input& input) {
  return {input->schema,
          std::make_shared<OocSharedCteSource>(input, "ExchangeSource")};
}

// Preserve columnar batches through the terminal pipeline sink. Consumers
// that need individual rows (partitioning, local publication) adapt in Drain.
class ExchangeSink final : public PipelineSink {
 public:
  explicit ExchangeSink(BatchConsumer emit) : emit_(std::move(emit)) {}
  [[nodiscard]] bool IsTileNative() const noexcept override { return true; }
  Status Init(PipelineContext*, size_t) override { return Status::kSuccess; }
  Status ConsumeTile(PipelineContext* ctx, size_t,
                     const TileView& batch) override {
    RETURN_IF_FAIL(ctx->CheckCancelled());
    RETURN_IF_FAIL(MaterializeTileToDataChunk(batch, &scratch_, nullptr,
                                              /*populate_zone_maps=*/false));
    const Status st = emit_(scratch_);
    scratch_.Reset();
    return st;
  }
  StatusOr<std::shared_ptr<PipelineSource>> Finalize(
      PipelineContext*) override {
    return std::make_shared<EmptyPipelineSource>();
  }
  std::string Describe() const override { return "ExchangeSink"; }

 private:
  BatchConsumer emit_;
  DataChunk scratch_;
};

// The aliased state keeps the grant and its spill store alive across nested
// SQL statements. Destruction releases spill segments before the context.
struct Publication {
  Publication(QueryMemoryGrant grant, Schema schema)
      : context(nullptr, std::move(grant)), state(std::move(schema)) {}
  PipelineContext context;
  OocSharedCteState state;
};

std::string Col(size_t i) { return "c" + std::to_string(i); }
void AppendSql(std::string& list, const std::string& term) {
  if (!list.empty()) list += ", ";
  list += term;
}

struct Execution {
  const State& st;
  uint64_t attempt;
  TransactionContext& tx;
  proto::ExecuteQueryResponse* response;
  proto::ExecutionStats* stats;
  ExchangeBufferCharge& charge;
  grpc::ServerContext* rpc;
  grpc::ServerWriter<proto::ExecuteQueryResponse>* writer;
  uint64_t map_us{};
  ExchangeCounters counters{};
  uint64_t exchange_us{};

  StatusOr<Stream> Sql(const std::string& sql, Input left = {},
                       Input right = {}) {
    const auto begin = Clock::now();
    auto engine = std::make_shared<SqlEngine>(*st.db);
    engine->RestrictToSelect();
    if (left)
      RETURN_IF_FAIL(engine->RegisterPrebuiltCte("tlflock_exchange", left));
    if (right)
      RETURN_IF_FAIL(engine->RegisterPrebuiltCte("tlflock_build", right));
    ASSIGN_OR_RETURN(QueryResult, result, engine->Execute(tx, sql));
    if (!left) map_us += ElapsedUs(begin);
    auto cols = result.Columns();
    if (cols.empty()) {
      for (auto type : result.ColumnTypes())
        cols.emplace_back(Col(cols.size()), type);
    }
    return Stream{
        Schema("input", std::move(cols)),
        std::make_shared<SqlSource>(std::move(engine), std::move(result),
                                    left ? nullptr : &map_us)};
  }

  Status Drain(const Stream& stream, const Consumer& emit) {
    return DrainBatches(stream, [&](const DataChunk& batch) -> Status {
      for (size_t i = 0; i < batch.Size(); ++i)
        RETURN_IF_FAIL(emit(batch.RowAt(i)));
      return Status::kSuccess;
    });
  }
  Status DrainBatches(const Stream& stream, const BatchConsumer& emit) {
    PipelineGraph graph;
    graph.capture_explain = false;
    graph.stages.push_back(
        PipelineStage{.id = 0,
                      .name = "Exchange",
                      .source = stream.source,
                      .operators = {},
                      .sink = std::make_shared<ExchangeSink>(emit),
                      .output_binding = nullptr});
    PipelineExecutor exec(&tx, std::move(graph));
    DataChunk empty;
    exec.NextBatch(&empty);
    return exec.GetStatus();
  }

  Status Output(const Stream& stream) {
    auto* bytes = response->mutable_result_chunks();
    return DrainBatches(stream, [&](const DataChunk& batch) -> Status {
      if (batch.Size() == 0) return Status::kSuccess;
      if (!charge.TryAdd(EstimateChunkMemoryBytes(batch)))
        return Status::kMemoryLimitExceeded;
      DataChunk dense;
      if (batch.HasSelection()) dense.AppendSlice(batch, 0, batch.Size());
      RETURN_IF_FAIL(
          EncodeDataChunk(batch.HasSelection() ? dense : batch, bytes));
      if (bytes->capacity() > charge.Bytes() &&
          !charge.TryAdd(bytes->capacity() - charge.Bytes()))
        return Status::kMemoryLimitExceeded;
      // Keep chunks intact. Synchronous writes propagate backpressure and
      // let the receiver decode while the next batch is still executing.
      if (bytes->size() >= (64U << 10)) {
        if (!writer->Write(*response))
          return StatusError(StatusCode::kRuntimeError, "result stream closed");
        bytes->clear();
        charge.ReleaseAll();
        if (!charge.TryAdd(bytes->capacity()))
          return Status::kMemoryLimitExceeded;
      }
      return Status::kSuccess;
    });
  }

  // Empty channel publishes locally. Otherwise all ranks participate even
  // when a later LIMIT or an empty join would avoid reading the input.
  StatusOr<Input> Publish(const Stream& stream, const std::string& channel = {},
                          bool gather = false, std::optional<size_t> key = {},
                          const Schema* layout = nullptr,
                          const std::function<bool(const Row&)>& keep = {},
                          std::span<const size_t> factors = {}) {
    std::vector<Column> cols;
    if (!layout) {
      for (size_t i = 0; i < stream.schema.ColumnCount(); ++i) {
        auto col = stream.schema.GetColumn(i).WithConstraint({});
        col.Name() = ColumnName("tlflock_exchange", Col(i));
        cols.push_back(std::move(col));
      }
    }
    auto& coordinator = QueryMemoryCoordinator::Global();
    const auto ceiling = coordinator.MaxGrantFromEnv();
    const size_t preferred =
        ceiling ? std::min<size_t>(ceiling, 4U << 20) : 4U << 20;
    ASSIGN_OR_RETURN(QueryMemoryGrant, grant,
                     coordinator.AcquireGrant(
                         preferred, std::min<size_t>(preferred, 64U << 10), 0));
    auto owner = std::make_shared<Publication>(
        std::move(grant),
        layout ? *layout : Schema("tlflock_exchange", std::move(cols)));
    auto state = std::shared_ptr<OocSharedCteState>(owner, &owner->state);
    auto* ctx = &owner->context;
    OocSharedCteSink sink(state, "ExchangeReceive");
    RETURN_IF_FAIL(sink.Init(ctx, 1));
    DataChunk chunk;
    ExchangeBufferCharge staging;
    auto flush = [&]() -> Status {
      if (chunk.Empty()) return Status::kSuccess;
      RETURN_IF_FAIL(ctx->CheckCancelled());
      if (ctx->grant.SpillRequested() ||
          ProcessMemoryBudget::Global().AlwaysSpillEnabled())
        RETURN_IF_FAIL(ctx->Reclaim(sink));
      TileArena wire(nullptr, TileArenaBilling::kExternallyAccounted);
      TileView tile;
      RETURN_IF_FAIL(TileViewFromDataChunk(chunk, wire, &tile));
      RETURN_IF_FAIL(sink.ConsumeTile(ctx, 0, tile));
      chunk.Reset();
      staging.ReleaseAll();
      return Status::kSuccess;
    };
    auto receive = [&](Row&& r) -> Status {
      if (r.Count() != state->schema.ColumnCount())
        return Inv("exchange width mismatch");
      int64_t copies = 1;
      for (auto slot : factors) {
        if (slot >= r.Count() || r[slot].type != ValueType::kInt64 ||
            r[slot].AsInt64() <= 0)
          return Inv("invalid row multiplicity");
        if (__builtin_mul_overflow(copies, r[slot].AsInt64(), &copies))
          return Status::kTooBigData;
      }
      auto bytes = EstimateRowBytesFast(r);
      for (; copies > 0; --copies) {
        if (!staging.TryAdd(bytes)) {
          RETURN_IF_FAIL(flush());
          if (!staging.TryAdd(bytes)) return Status::kMemoryLimitExceeded;
        }
        if (copies == 1)
          chunk.Append(std::move(r));
        else
          chunk.Append(r);
        if (chunk.Size() >= kDefaultVectorSize ||
            staging.Bytes() >= (128U << 10))
          RETURN_IF_FAIL(flush());
      }
      return Status::kSuccess;
    };
    auto pump = [&](const Consumer& send) {
      return Drain(stream, [&](Row&& r) {
        return !keep || keep(r) ? send(std::move(r)) : Status(Status::kSuccess);
      });
    };
    if (channel.empty()) {
      RETURN_IF_FAIL(pump(receive));
    } else {
      const auto begin = Clock::now();
      ASSIGN_OR_RETURN(Cnt, c,
                       st.exchange->ExchangeBlocks(attempt, channel, gather,
                                                   key, pump, receive, rpc));
      counters.Add(c);
      exchange_us += ElapsedUs(begin);
    }
    RETURN_IF_FAIL(flush());
    RETURN_IF_FAIL(sink.Combine(ctx));
    RETURN_IF_FAIL(sink.Finalize(ctx).GetStatus());
    if (!state->spill_segments.empty() || !state->total_rows)
      ctx->grant.ReleaseGrant();
    return Input(state);
  }

  Status Reduce(const Stream& partial, const std::string& sql,
                const Schema* layout = nullptr) {
    ASSIGN_OR_RETURN(Input, data, Publish(partial, "gather", true, {}, layout));
    if (st.rank != 0) return Status::kSuccess;
    ASSIGN_OR_RETURN(Stream, result, Sql(sql, data));
    return Output(result);
  }

  Status Catalog(const proto::QueryPlan& plan) {
    if (plan.strategy() == "snapshot-local") {
      if (st.rank != 0) return Status::kSuccess;
      ASSIGN_OR_RETURN(Stream, result, Sql(plan.sql()));
      return Output(result);
    }
    ASSIGN_OR_RETURN(Stream, map, Sql(plan.map_sql()));
    if (plan.strategy() == "count-threshold-top-k") {
      RETURN_IF_FAIL(Require(plan.count_threshold_limit() > 0,
                             "count_threshold_limit must be positive"));
      RETURN_IF_FAIL(Require(map.schema.ColumnCount() >= 2,
                             "Flock row has too few columns"));
    }
    // Preserve actual map output types (e.g. COUNT(string) is INT64).
    RETURN_IF_FAIL(Require(
        map.schema.ColumnCount() == static_cast<size_t>(plan.fields_size()),
        "map width mismatch"));
    std::vector<Column> columns;
    for (int i = 0; i < plan.fields_size(); ++i) {
      auto col = map.schema.GetColumn(i).WithConstraint({});
      col.Name() = ColumnName("tlflock_exchange", plan.fields(i).label());
      columns.push_back(std::move(col));
    }
    Schema schema("tlflock_exchange", std::move(columns));
    if (plan.has_group_exchange() &&
        plan.group_exchange().probe() != proto::GATHER) {
      const auto slot = plan.group_key_slot();
      RETURN_IF_FAIL(
          Require(slot < schema.ColumnCount(), "invalid group key slot"));
      if (plan.group_exchange().probe() == proto::LOCAL) {
        if (plan.strategy() == "colocated-top-k")
          return Reduce(map, plan.reduce_sql(), &schema);
        return Output(map);
      }
      RETURN_IF_FAIL(Require(plan.group_exchange().probe() == proto::SHUFFLE,
                             "invalid group exchange"));
      ASSIGN_OR_RETURN(Input, parts,
                       Publish(map, "group_shuffle", false, slot, &schema));
      const bool merge = !plan.local_reduce_sql().empty();
      ASSIGN_OR_RETURN(
          Stream, reduced,
          Sql(merge ? plan.local_reduce_sql() : plan.reduce_sql(), parts));
      return merge ? Reduce(reduced, plan.reduce_sql(), &schema)
                   : Output(reduced);
    }
    if (st.world_size > 1 && plan.strategy() == "count-threshold-top-k") {
      return Threshold(plan, map, schema);
    }
    return Reduce(map, plan.reduce_sql(), &schema);
  }

  Status Threshold(const proto::QueryPlan& plan, const Stream& map,
                   const Schema& schema) {
    ASSIGN_OR_RETURN(Input, local, Publish(map));
    ASSIGN_OR_RETURN(
        Stream, kth,
        Sql("SELECT c1 FROM tlflock_exchange ORDER BY c1 DESC LIMIT 1 OFFSET " +
                std::to_string(plan.count_threshold_limit() - 1),
            local));
    int64_t value = 0;
    RETURN_IF_FAIL(Drain(kth, [&](Row&& row) -> Status {
      value = row[0].AsInt64();
      return Status::kSuccess;
    }));
    ASSIGN_OR_RETURN(
        Rows, bounds,
        st.exchange->ExchangeRows(attempt, "threshold_kth", false,
                                  {Row({Value(value)})}, &counters, rpc));
    for (const Row& r : bounds) {
      RETURN_IF_FAIL(Require(r.Count() == 1, "invalid threshold"));
      value = std::max(value, r[0].AsInt64());
    }
    const auto cutoff = std::max<int64_t>(
        1, value / st.world_size + (value % st.world_size != 0));
    ASSIGN_OR_RETURN(Stream, candidates,
                     Sql("SELECT c0 FROM tlflock_exchange WHERE c1 >= " +
                             std::to_string(cutoff) + " LIMIT 2049",
                         local));
    ASSIGN_OR_RETURN(Input, keys, Publish(candidates, "threshold_candidates"));
    if (keys->total_rows > 2048) {
      stats->set_count_fallback(true);
      return Reduce(Read(local), plan.reduce_sql(), &schema);
    }
    ASSIGN_OR_RETURN(Stream, exact,
                     Sql("SELECT a.c0, a.c1 FROM tlflock_exchange AS a JOIN "
                         "(SELECT DISTINCT c0 FROM tlflock_build) AS b ON a.c0 "
                         "IS NOT DISTINCT FROM b.c0",
                         local, keys));
    return Reduce(exact, plan.reduce_sql(), &schema);
  }

  StatusOr<Input> Move(const Stream& input, const std::string& channel,
                       proto::Motion motion, size_t key, bool single,
                       const std::function<bool(const Row&)>& keep = {}) {
    if (motion == proto::LOCAL) {
      ASSIGN_OR_RETURN(
          Input, data,
          Publish(input, "", false, {}, nullptr, [&](const Row& row) {
            return (!single || st.rank == 0) && (!keep || keep(row));
          }));
      counters.mapped_rows += data->total_rows;
      counters.local_rows += data->total_rows;
      counters.received_rows += data->total_rows;
      return data;
    }
    RETURN_IF_FAIL(Require(motion == proto::BROADCAST ||
                               motion == proto::GATHER ||
                               motion == proto::SHUFFLE,
                           "invalid exchange motion"));
    return Publish(
        input, channel, motion == proto::GATHER,
        motion == proto::SHUFFLE ? std::optional<size_t>(key) : std::nullopt,
        nullptr, keep);
  }

  Status Join(const proto::JoinPlanSpec& jp) {
    const auto& ex = jp.exchange();
    const bool single = ex.single_rank();
    ASSIGN_OR_RETURN(Stream, build, Sql(jp.build_sql()));
    ASSIGN_OR_RETURN(Input, b,
                     Move(build, "join_build", ex.build(), 0, single));
    ASSIGN_OR_RETURN(Stream, probe, Sql(jp.probe_sql()));
    ASSIGN_OR_RETURN(Input, p,
                     Move(probe, "join_probe", ex.probe(), 0, single));
    if (single && st.rank != 0) return Status::kSuccess;
    std::string list;
    const auto n = p->schema.ColumnCount();
    if (jp.count_only())
      list = "COUNT(*)";
    else
      for (auto slot : jp.projection()) {
        RETURN_IF_FAIL(
            Require(slot < n + b->schema.ColumnCount(), "bad projection"));
        AppendSql(list, slot < n ? "a." + Col(slot) : "b." + Col(slot - n));
      }
    ASSIGN_OR_RETURN(Stream, joined,
                     Sql("SELECT " + list +
                             " FROM tlflock_exchange AS a JOIN tlflock_build "
                             "AS b ON a.c0=b.c0",
                         p, b));
    if (jp.count_only() && !single)
      return Reduce(joined, "SELECT SUM(c0) FROM tlflock_exchange");
    return Output(joined);
  }
  Status Transfer(const proto::TransferPlanSpec& tp, const std::string& mode) {
    struct Rel {
      Input data;
      std::vector<std::string> names;
      std::vector<std::pair<size_t, FlockDomainFilter>> filters;
      StatusOr<size_t> Slot(const std::string& name) const {
        auto it = std::ranges::find(names, name);
        if (it == names.end()) return Inv("missing: " + name);
        return static_cast<size_t>(it - names.begin());
      }
      bool Keep(const Row& row) const {
        for (const auto& [slot, f] : filters)
          if (row[slot].IsNull() || !f.Contains(row[slot].AsInt64()))
            return false;
        return true;
      }
    };
    std::unordered_map<std::string, Rel> rels;
    for (const auto& [alias, sql] : tp.scans()) {
      auto it = tp.columns().find(alias);
      RETURN_IF_FAIL(
          Require(it != tp.columns().end(), "missing transfer columns"));
      auto& rel = rels[alias];
      for (const auto& col : it->second.items())
        rel.names.push_back(alias + "." + col);
      ASSIGN_OR_RETURN(Stream, scan, Sql(sql));
      RETURN_IF_FAIL(Require(scan.schema.ColumnCount() == rel.names.size(),
                             "transfer width mismatch"));
      RETURN_IF_FAIL(TakeInto(Publish(scan), rel.data));
    }
    const int passes = mode == "both" ? 2 : mode == "off" ? 0 : 1;
    for (int pass = 0; pass < passes; ++pass) {
      for (int j = 0; j < tp.edges_size(); ++j) {
        const auto& e = tp.edges(pass == 0 ? tp.edges_size() - 1 - j : j);
        const auto& sa = pass == 0 ? e.child_alias() : e.parent_alias();
        const auto& da = pass == 0 ? e.parent_alias() : e.child_alias();
        auto& src = rels[sa];
        auto& dst = rels[da];
        ASSIGN_OR_RETURN(
            size_t, sk,
            src.Slot(sa + "." + (pass == 0 ? e.child_col() : e.parent_col())));
        ASSIGN_OR_RETURN(
            size_t, dk,
            dst.Slot(da + "." + (pass == 0 ? e.parent_col() : e.child_col())));
        FlockDomainFilter dom;
        RETURN_IF_FAIL(Drain(Read(src.data), [&](Row&& row) -> Status {
          if (src.Keep(row) && !row[sk].IsNull()) dom.Add(row[sk].AsInt64());
          return Status::kSuccess;
        }));
        ASSIGN_OR_RETURN(
            FlockDomainFilter, merged,
            st.exchange->BroadcastDomainFilter(
                attempt,
                "domain/" + std::to_string(pass) + "/" + std::to_string(j), dom,
                &counters, rpc));
        dst.filters.emplace_back(dk, std::move(merged));
      }
    }
    RETURN_IF_FAIL(
        Require(tp.join_order_size() == tp.edges_size() &&
                    rels.size() == static_cast<size_t>(tp.edges_size()) + 1 &&
                    rels.contains(tp.root_alias()),
                "invalid transfer tree"));
    // Each live component is owned by one alias. The two endpoint aliases
    // locate both inputs even when each is itself a joined subtree.
    std::unordered_map<std::string, std::string> owners;
    for (const auto& [alias, rel] : rels) owners.emplace(alias, alias);
    auto group = [&](Rel& rel, const proto::PartialGroup& spec) -> Status {
      if (spec.keys().empty()) return Status::kSuccess;
      // Domain filters refer to original slots. Apply them before discarding
      // dead keys. Subsequent axes are internal and have no SQL alias.
      if (!rel.filters.empty()) {
        auto filtered = Publish(Read(rel.data), "", false, {}, nullptr,
                                [&](const Row& row) { return rel.Keep(row); });
        RETURN_IF_FAIL(TakeInto(std::move(filtered), rel.data));
        rel.filters.clear();
      }
      std::string list;
      std::vector<std::string> names;
      for (const auto& key : spec.keys()) {
        ASSIGN_OR_RETURN(size_t, slot, rel.Slot(key));
        AppendSql(list, Col(slot));
        names.push_back(key);
      }
      for (size_t i = 0; i < rel.names.size(); ++i)
        if (rel.names[i].empty()) {
          AppendSql(list, Col(i));
          names.emplace_back();
        }
      auto projection = list;
      auto fold = [&](const auto& columns, const std::string& fn) -> Status {
        for (const auto& col : columns) {
          ASSIGN_OR_RETURN(size_t, slot, rel.Slot(col));
          AppendSql(projection, fn + "(" + Col(slot) + ")");
          names.push_back(col);
        }
        return Status::kSuccess;
      };
      RETURN_IF_FAIL(fold(spec.minima(), "MIN"));
      RETURN_IF_FAIL(fold(spec.maxima(), "MAX"));
      ASSIGN_OR_RETURN(
          Stream, grouped,
          Sql("SELECT " + projection +
                  ", COUNT(*) FROM tlflock_exchange GROUP BY " + list,
              rel.data));
      RETURN_IF_FAIL(TakeInto(Publish(grouped), rel.data));
      names.emplace_back();
      rel.names = std::move(names);
      return Status::kSuccess;
    };
    Rel cur;
    if (tp.edges_size() == 0) cur = std::move(rels[tp.root_alias()]);
    std::string from = " FROM tlflock_exchange";
    Input last_build;
    for (int i = 0; i < tp.edges_size(); ++i) {
      auto index = tp.join_order(i);
      RETURN_IF_FAIL(Require(index < static_cast<uint32_t>(tp.edges_size()),
                             "invalid transfer edge"));
      const auto& e = tp.edges(index);
      RETURN_IF_FAIL(Require(
          owners.contains(e.parent_alias()) && owners.contains(e.child_alias()),
          "unknown transfer alias"));
      const auto left = owners.at(e.parent_alias()),
                 right = owners.at(e.child_alias());
      RETURN_IF_FAIL(Require(left != right, "cyclic transfer order"));
      cur = std::move(rels[left]);
      Rel child = std::move(rels[right]);
      const auto& ex = e.exchange();
      RETURN_IF_FAIL(group(cur, ex.probe_group()));
      RETURN_IF_FAIL(group(child, ex.build_group()));
      ASSIGN_OR_RETURN(size_t, pk,
                       cur.Slot(e.parent_alias() + "." + e.parent_col()));
      ASSIGN_OR_RETURN(size_t, ck,
                       child.Slot(e.child_alias() + "." + e.child_col()));
      auto move = [&](const Rel& rel, size_t key, proto::Motion motion,
                      const std::string& channel) {
        return Move(Read(rel.data), channel + std::to_string(i), motion, key,
                    ex.single_rank(), [&](const Row& row) {
                      return !row[key].IsNull() && rel.Keep(row);
                    });
      };
      ASSIGN_OR_RETURN(Input, b, move(child, ck, ex.build(), "build/"));
      ASSIGN_OR_RETURN(Input, p, move(cur, pk, ex.probe(), "probe/"));
      cur.names.insert(cur.names.end(), child.names.begin(), child.names.end());
      cur.filters.clear();
      cur.data.reset();
      child.data.reset();
      auto join = " FROM tlflock_exchange AS a JOIN tlflock_build AS b ON a." +
                  Col(pk) + "=b." + Col(ck);
      if (i + 1 == tp.edges_size()) {
        cur.data = std::move(p);
        last_build = std::move(b);
        from = std::move(join);
        break;
      }
      ASSIGN_OR_RETURN(Stream, joined, Sql("SELECT a.*, b.*" + join, p, b));
      RETURN_IF_FAIL(TakeInto(Publish(joined), cur.data));
      rels[left] = std::move(cur);
      for (auto& [alias, owner] : owners)
        if (owner == right) owner = left;
    }
    const auto* root =
        tp.join_order().empty()
            ? nullptr
            : &tp.edges(tp.join_order(tp.join_order_size() - 1)).exchange();
    const bool gather_rows = root && !root->single_rank() &&
                             root->reduction() == proto::FINAL_AGGREGATE;
    if (root && root->single_rank() && st.rank != 0) return Status::kSuccess;
    std::vector<size_t> factors;
    for (size_t i = 0; i < cur.names.size(); ++i)
      if (cur.names[i].empty()) factors.push_back(i);
    // SUM must see the original values, including NULL. Scaling the argument
    // in SQL can overflow even if the running sum fits. Replay matched
    // representatives only at the final consumer, after the last exchange.
    bool replay = !factors.empty() &&
                  std::ranges::any_of(tp.aggregates(), [](const auto& a) {
                    return a.kind() == "sum";
                  });
    if (replay) {
      ASSIGN_OR_RETURN(Stream, joined,
                       Sql("SELECT a.*, b.*" + from, cur.data, last_build));
      RETURN_IF_FAIL(TakeInto(Publish(joined, gather_rows ? "gather" : "",
                                      gather_rows, {}, nullptr, {}, factors),
                              cur.data));
      if (gather_rows && st.rank != 0) return Status::kSuccess;
      last_build.reset();
      from = " FROM tlflock_exchange";
      factors.clear();
    }
    auto ref = [&](size_t slot) {
      const auto left = cur.data->schema.ColumnCount();
      return gather_rows || !last_build ? Col(slot)
             : slot < left              ? "a." + Col(slot)
                                        : "b." + Col(slot - left);
    };
    std::string weight;
    for (auto slot : factors) {
      if (!weight.empty()) weight += " * ";
      weight += ref(slot);
    }
    std::string partial, final;
    size_t ordinal = 0;
    for (const auto& agg : tp.aggregates()) {
      std::string arg = "*";
      if (!agg.column().empty()) {
        ASSIGN_OR_RETURN(size_t, slot,
                         cur.Slot(agg.alias() + "." + agg.column()));
        arg = ref(slot);
      }
      auto fn = agg.kind() == "min"   ? "MIN"
                : agg.kind() == "max" ? "MAX"
                                      : "SUM";
      AppendSql(final, std::string(fn) + "(" + Col(ordinal++) + ")");
      if (agg.kind() == "count") {
        if (weight.empty())
          AppendSql(partial, "COUNT(" + arg + ")");
        else {
          auto increment = arg == "*"
                               ? weight
                               : "CASE WHEN " + arg + " IS NULL THEN 0 ELSE " +
                                     weight + " END";
          AppendSql(partial, "COALESCE(SUM(" + increment + "), 0)");
        }
      } else {
        RETURN_IF_FAIL(
            Require(arg != "*" && (agg.kind() == "sum" || agg.kind() == "min" ||
                                   agg.kind() == "max"),
                    "invalid transfer aggregate"));
        AppendSql(partial, std::string(fn) + "(" + arg + ")");
      }
    }
    if (gather_rows && !replay) {
      ASSIGN_OR_RETURN(Stream, joined,
                       Sql("SELECT a.*, b.*" + from, cur.data, last_build));
      return Reduce(joined, "SELECT " + partial + " FROM tlflock_exchange");
    }
    ASSIGN_OR_RETURN(Stream, part,
                     Sql("SELECT " + partial + from, cur.data, last_build));
    if (root && (root->single_rank() || gather_rows)) return Output(part);

    return Reduce(part, "SELECT " + final + " FROM tlflock_exchange");
  }
};
}  // namespace

struct FlockNodeService::Session {
  std::mutex mutex;
  PreparedPlanSessionCache plans;
};

FlockNodeService::NodeState FlockNodeService::SnapshotState() {
  std::scoped_lock lk(state_mu_);
  return NodeState{.rank = rank_,
                   .world_size = world_size_,
                   .db = db_,
                   .exchange = exchange_,
                   .session = session_};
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
      session_.reset();
      db_.reset();
    }
    if (prev_ex) {
      prev_ex->Shutdown();
      prev_ex.reset();
    }
    auto open = [&]() -> StatusOr<std::unique_ptr<Database>> {
      if (request->source_db_prefix().empty())
        return Database::Create(request->db_prefix());
      std::vector<std::pair<std::string, std::string>> kshards;
      for (const auto& ks : request->key_shards()) {
        kshards.emplace_back(ks.table(), ks.key_column());
      }
      return FlockPlanner::BuildShardedDatabase(
          request->source_db_prefix(), request->db_prefix(), rank, ws,
          {request->shard_tables().begin(), request->shard_tables().end()},
          kshards);
    };
    ASSIGN_OR_RETURN(std::unique_ptr<Database>, opened, open());
    auto sdb = std::shared_ptr<Database>(std::move(opened));
    auto sex = std::make_shared<FlockExchange>(rank, ws, std::move(tls));
    ASSIGN_OR_RETURN(std::vector<proto::TableMeta>, metas,
                     InspectDatabaseMeta(*sdb, request));
    {
      std::scoped_lock lk(state_mu_);
      rank_ = rank;
      world_size_ = ws;
      db_ = std::move(sdb);
      session_ = std::make_shared<Session>();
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

grpc::Status FlockNodeService::ExecuteQueryStream(
    grpc::ServerContext* context, const proto::ExecuteQueryRequest* request,
    grpc::ServerWriter<proto::ExecuteQueryResponse>* writer) {
  ExchangeBufferCharge charge;
  proto::ExecuteQueryResponse response;
  auto finish = [&](const Status& status) {
    FinishFlockResponse(status, &response);
    return writer->Write(response, grpc::WriteOptions().set_last_message())
               ? grpc::Status::OK
               : grpc::Status::CANCELLED;
  };
  response.set_ok(true);
  response.set_attempt(request->attempt());
  response.set_result_chunks("");
  const NodeState st = SnapshotState();
  if (!st.db || !st.exchange) {
    return finish(StatusError(StatusCode::kRuntimeError, "node not ready"));
  }
  const auto& plan = request->plan();
  const auto t0 = Clock::now();
  proto::ExecutionStats stats;
  OocQueryMetrics metrics;
  OocQueryScope scope(&metrics);
  auto tx = st.db->BeginReadOnlyContext();
  const auto remaining =
      context ? std::min(context->deadline(),
                         std::chrono::system_clock::now() + kFlockRpcTimeout) -
                    std::chrono::system_clock::now()
              : kFlockRpcTimeout;
  ScopedStatementDeadline deadline(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          (Clock::now() + remaining).time_since_epoch())
          .count());
  // gRPC may dispatch consecutive requests on different threads. Mutable
  // plans are exclusive to one execution. Never queue concurrent RPCs behind
  // a peer exchange: use the engine's thread cache on contention.
  std::unique_lock lease(st.session->mutex, std::try_to_lock);
  ScopedPreparedPlanSession session(lease ? &st.session->plans : nullptr);
  Execution run{
      st, request->attempt(), tx, &response, &stats, charge, context, writer};
  std::string strategy = plan.strategy();
  Status status = RunExceptionSafe(
      [&]() -> Status {
        if (strategy == "shards-join") {
          strategy += "-" + plan.join_plan().exchange().strategy();
          RETURN_IF_FAIL(run.Join(plan.join_plan()));
        } else if (strategy == "sharded-transfer") {
          const auto& mode = request->transfer_mode_override().empty()
                                 ? plan.transfer_plan().mode()
                                 : request->transfer_mode_override();
          strategy += "-" + mode;
          RETURN_IF_FAIL(run.Transfer(plan.transfer_plan(), mode));
        } else {
          RETURN_IF_FAIL(run.Catalog(plan));
          if (stats.count_fallback())
            strategy = "count-threshold-gather-fallback";
        }
        return tx.PreCommit();
      },
      "Flock pipeline failed");
  RecordStats(&stats, run.counters, t0, strategy, run.map_us, run.exchange_us,
              ElapsedUs(t0) - run.exchange_us);
  stats.set_spill_bytes(metrics.Snapshot().spill_bytes);
  if (!status.ok()) {
    response.clear_result_chunks();
  } else {
    response.mutable_stats()->Swap(&stats);
  }
  return finish(status);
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
