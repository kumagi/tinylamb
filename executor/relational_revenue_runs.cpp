/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/relational_revenue_runs.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <numeric>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/query_grant.hpp"
#include "common/runtime_filter.hpp"
#include "common/spill/spill_store.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/columnar_tlcs_fast_path.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/flat_int_key_map.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/relational_fast_paths.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/detail/window_eval.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
#include "table/lstable_bridge.hpp"
#include "table/table.hpp"
#include "table/tlcs_file.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb::relational_detail {

namespace {

// Exact membership for qualifying rows. Repeated build keys require the
// general join (which preserves multiplicity), even across worker boundaries.
struct RevenueKeys {
  uint64_t base;
  uint64_t span;
  std::vector<uint64_t> bits;

  explicit RevenueKeys(const TlcsFile::ColumnSynopsis& column)
      : base(static_cast<uint64_t>(column.min_int)),
        span(static_cast<uint64_t>(column.max_int) - base) {}

  [[nodiscard]] size_t Bytes() const {
    return (span / 64 + 1) * sizeof(uint64_t);
  }

  bool Insert(int64_t key) {
    const uint64_t k = static_cast<uint64_t>(key) - base;
    if (k > span) {
      return false;
    }
    const uint64_t mask = uint64_t{1} << (k % 64);
    const auto previous =
        std::atomic_ref(bits[k / 64]).fetch_or(mask, std::memory_order_relaxed);
    return (previous & mask) == 0;
  }
  // Readers start only after all insertion tasks have joined.
  [[nodiscard]] bool Contains(int64_t key) const {
    const uint64_t k = static_cast<uint64_t>(key) - base;
    return k <= span && (bits[k / 64] & (uint64_t{1} << (k % 64))) != 0;
  }
};

// A writer belongs to one scan worker and one hash partition. Its order
// records precede the line records. The writer retains ownership until the
// reduction finishes, including on cancellation or a failed append.
struct RevenuePartition {
  SpillSegmentWriter writer;
  uint64_t orders_end{0};
  explicit RevenuePartition(SpillStore& store, size_t buffer_bytes)
      : writer(&store, buffer_bytes) {}
};
struct RevenueOrder {
  uint32_t key;
  int32_t date;
  int64_t priority;
};
struct RevenueLine {
  uint32_t key;
  uint32_t valid;
  double amount;
};
struct RevenueSum {
  uint32_t key;
  bool used;
  bool valid;
  double amount;
};

template <class Record, class Visit>
Status ReadRevenueRecords(PipelineContext& ctx, SpillSegmentId id, uint64_t pos,
                          uint64_t end, Visit visit) {
  std::array<Record, 4096> batch{};
  while (pos < end) {
    RETURN_IF_FAIL(ctx.txn->txn_.CheckStatementTimeout());
    const size_t n = std::min<uint64_t>(sizeof(batch), end - pos);
    RETURN_IF_FAIL(ctx.spill_store.Read(id, pos, batch.data(), n));
    for (size_t i = 0; i < n / sizeof(Record); ++i) {
      visit(batch[i]);
    }
    pos += n;
  }
  return Status::kSuccess;
}

struct RevenueInput {
  std::shared_ptr<Table> table;
  std::shared_ptr<const TlcsFile> file;
  std::vector<slot_t> cols;
};

constexpr size_t kPartitions = 64;
constexpr size_t kWriterBuffer = 4096;
// Four fixed-width chunks of up to 32K cells, decode scratch and one
// bounded staging buffer per partition. The bitmap is shared by all workers.
constexpr size_t kWorkerBytes =
    (2U << 20) + (kPartitions * (kWriterBuffer + sizeof(RevenuePartition)));

// A bounded external join for unordered keys. Scan fixed block ranges so
// contributions are reduced in input order regardless of task scheduling.
StatusOr<std::shared_ptr<PipelineSource>> PartitionRevenue(
    PipelineContext& ctx, const RevenueInput& customer,
    const RevenueInput& orders, const RevenueInput& lines,
    std::string_view segment, int64_t date_hi, int64_t ship_lo, size_t limit) {
  // Admission can wait. Only use the clean generation that was planned.
  if (ctx.txn->txn_.RequiresHistoricalRead()) {
    return nullptr;
  }
  for (const auto* source : {&customer, &orders, &lines}) {
    if (ResolveCleanBackingTlcs(*source->table, *ctx.txn) != source->file) {
      return nullptr;
    }
  }
  RevenueKeys customers(customer.file->ColumnSynopses()[customer.cols[0]]);
  RevenueKeys eligible(orders.file->ColumnSynopses()[orders.cols[0]]);

  auto active = ctx.grant.TrackActiveConsumer();
  const size_t budget =
      ctx.grant.Unlimited()
          ? ctx.OperatorBudgetBytes()
          : std::min(ctx.OperatorBudgetBytes(), ctx.grant.GrantedBytes());
  const size_t index_bytes = customers.Bytes() + eligible.Bytes();
  if (budget <= index_bytes) {
    return nullptr;
  }
  const size_t workers = std::min(
      {ctx.permitted_dop, ParallelWorkerCount(lines.file->BlockCount()),
       (budget - index_bytes) / kWorkerBytes});
  if (workers == 0U) {
    return nullptr;
  }
  const size_t scan_bytes = index_bytes + (workers * kWorkerBytes);
  QueryMemoryGrant::LocalBatchCache grant(&ctx.grant);
  if (!grant.Reserve(scan_bytes)) {
    return nullptr;
  }
  ctx.effective_dop = std::max(ctx.effective_dop, workers);
  std::vector<RevenuePartition> files;
  files.reserve(workers * kPartitions);
  for (size_t i = 0; i < workers * kPartitions; ++i) {
    files.emplace_back(ctx.spill_store, kWriterBuffer);
  }
  // Low hash bits select the spill partition, higher bits index its local
  // table.
  const auto hash = [](uint32_t key) {
    return BlockedBloomRuntimeFilter::MixKey(key);
  };
  const auto output = [&](size_t worker, uint32_t key) -> RevenuePartition& {
    return files[(worker * kPartitions) + (hash(key) % kPartitions)];
  };
  std::atomic<bool> unsupported{false};
  auto run = [&](size_t count, auto task) -> Status {
    std::vector<Status> statuses(count, Status::kSuccess);
    RETURN_IF_FAIL(RunParallelTasks(count, [&](size_t w) {
      statuses[w] = task(w);
      if (!statuses[w].ok()) {
        unsupported.store(true);
      }
    }));
    for (const auto& status : statuses) {
      RETURN_IF_FAIL(status);
    }
    return Status::kSuccess;
  };
  auto scan = [&](const RevenueInput& source, auto consume) -> Status {
    const size_t blocks = source.file->BlockCount();
    return run(workers, [&](size_t w) -> Status {
      TlcsFile::DecodedBlock block;
      std::vector<uint8_t> io;
      for (size_t b = blocks * w / workers;
           b < blocks * (w + 1) / workers && !unsupported.load(); ++b) {
        RETURN_IF_FAIL(ctx.txn->txn_.CheckStatementTimeout());
        RETURN_IF_FAIL(source.file->DecodeBlockColumnsWithOptions(
            static_cast<uint32_t>(b), source.cols, source.table->GetSchema(),
            &block, true, &io, {}, true));
        if (block.row_count == 0) {
          continue;
        }
        for (const auto& col : block.columns) {
          if (col.type != ValueType::kVarChar &&
              col.int_cells.size() != block.row_count) {
            return StatusError(StatusCode::kCorrupt, "short revenue column");
          }
        }
        RETURN_IF_FAIL(consume(w, block));
      }
      return Status::kSuccess;
    });
  };

  customers.bits.resize(customers.Bytes() / 8);
  RETURN_IF_FAIL(scan(
      customer, [&](size_t, const TlcsFile::DecodedBlock& block) -> Status {
        const auto& key = block.columns[0];
        const auto& value = block.columns[1];
        for (uint32_t r = 0; r < block.row_count; ++r) {
          if (!key.IsNull(r) && !value.IsNull(r) &&
              value.VarcharAt(r) == segment &&
              !customers.Insert(key.int_cells[r])) {
            unsupported.store(true);
            break;
          }
        }
        return Status::kSuccess;
      }));
  if (unsupported.load()) {
    return nullptr;
  }

  eligible.bits.resize(eligible.Bytes() / 8);
  RETURN_IF_FAIL(scan(
      orders, [&](size_t w, const TlcsFile::DecodedBlock& block) -> Status {
        const auto& key = block.columns[0];
        const auto& fk = block.columns[1];
        const auto& date = block.columns[2];
        const auto& priority = block.columns[3];
        for (uint32_t r = 0; r < block.row_count; ++r) {
          if (date.IsNull(r) || date.int_cells[r] > date_hi || key.IsNull(r) ||
              fk.IsNull(r) || !customers.Contains(fk.int_cells[r])) {
            continue;
          }
          if (priority.IsNull(r) ||
              !std::in_range<int32_t>(date.int_cells[r]) ||
              !eligible.Insert(key.int_cells[r])) {
            unsupported.store(true);
            break;
          }
          const auto off = static_cast<uint32_t>(
              static_cast<uint64_t>(key.int_cells[r]) - eligible.base);
          RETURN_IF_FAIL(output(w, off).writer.WritePod(
              RevenueOrder{off, static_cast<int32_t>(date.int_cells[r]),
                           priority.int_cells[r]}));
        }
        return Status::kSuccess;
      }));
  if (unsupported.load()) {
    return nullptr;
  }
  std::vector<uint64_t>().swap(customers.bits);
  for (auto& file : files) {
    file.orders_end = file.writer.BytesWritten();
  }

  RETURN_IF_FAIL(
      scan(lines, [&](size_t w, const TlcsFile::DecodedBlock& block) -> Status {
        const auto& key = block.columns[0];
        const auto& date = block.columns[1];
        const auto& price = block.columns[2];
        const auto& disc = block.columns[3];
        for (uint32_t r = 0; r < block.row_count; ++r) {
          if (date.IsNull(r) || date.int_cells[r] < ship_lo || key.IsNull(r) ||
              !eligible.Contains(key.int_cells[r])) {
            continue;
          }
          const auto off = static_cast<uint32_t>(
              static_cast<uint64_t>(key.int_cells[r]) - eligible.base);
          const bool valid = !price.IsNull(r) && !disc.IsNull(r);
          const double amount =
              valid ? std::bit_cast<double>(price.int_cells[r]) *
                          (1.0 - std::bit_cast<double>(disc.int_cells[r]))
                    : 0;
          if (!std::isfinite(amount)) {
            unsupported.store(true);
            break;
          }
          RETURN_IF_FAIL(
              output(w, off).writer.WritePod(RevenueLine{off, valid, amount}));
        }
        return Status::kSuccess;
      }));
  if (unsupported.load()) {
    return nullptr;
  }
  std::vector<uint64_t>().swap(eligible.bits);
  RETURN_IF_FAIL(run(workers, [&](size_t w) -> Status {
    for (size_t p = 0; p < kPartitions; ++p) {
      RETURN_IF_FAIL(files[(w * kPartitions) + p].writer.Flush());
    }
    return Status::kSuccess;
  }));

  // Size the hash table from each partition's actual line count, including
  // repeated keys. Throttle concurrent reducers under skew.
  const size_t retained =
      files.size() * (kWriterBuffer + sizeof(RevenuePartition));
  grant.Release(scan_bytes - retained);
  std::array<size_t, kPartitions> sizes{};
  for (size_t i = 0; i < files.size(); ++i) {
    sizes[i % kPartitions] +=
        (files[i].writer.BytesWritten() - files[i].orders_end) /
        sizeof(RevenueLine);
  }
  const size_t largest = *std::ranges::max_element(sizes);
  if (largest == 0U) {
    return std::make_shared<RowVectorSource>(std::vector<Row>{},
                                             "PartitionedRevenueTopN");
  }
  if (largest > (budget - retained) / sizeof(RevenueSum) / 2) {
    return nullptr;
  }
  struct Candidate {
    RevenueOrder order;
    double sum;
    bool valid;
  };
  const size_t per_worker = (std::bit_ceil(2 * largest) * sizeof(RevenueSum)) +
                            (128U << 10) + (limit * sizeof(Candidate));
  const size_t reducers =
      std::min({workers, kPartitions, (budget - retained) / per_worker});
  if (reducers == 0U || !grant.Reserve(reducers * per_worker)) {
    return nullptr;
  }
  const auto better = [](const Candidate& a, const Candidate& b) {
    if (a.valid != b.valid) {
      return a.valid;
    }
    if (a.sum != b.sum) {
      return a.sum > b.sum;
    }
    if (a.order.date != b.order.date) {
      return a.order.date < b.order.date;
    }
    return a.order.key < b.order.key;
  };
  auto offer = [&](std::vector<Candidate>& heap, const Candidate& row) {
    if (heap.size() == limit) {
      if (!better(row, heap.front())) {
        return;
      }
      std::pop_heap(heap.begin(), heap.end(), better);
      heap.pop_back();
    }
    heap.push_back(row);
    std::push_heap(heap.begin(), heap.end(), better);
  };
  std::vector<std::vector<Candidate>> heaps(reducers);
  RETURN_IF_FAIL(run(reducers, [&](size_t w) -> Status {
    auto& heap = heaps[w];
    heap.reserve(limit);
    for (size_t p = w; p < kPartitions; p += reducers) {
      if (!sizes[p]) {
        continue;
      }
      std::vector<RevenueSum> sums(std::bit_ceil(2 * sizes[p]));
      // At most one entry per input line. At least half the slots stay free.
      const auto find = [&](uint32_t key) -> RevenueSum& {
        size_t pos = (hash(key) / kPartitions) & (sums.size() - 1);
        while (sums[pos].used && sums[pos].key != key) {
          pos = (pos + 1) & (sums.size() - 1);
        }
        return sums[pos];
      };
      for (size_t i = p; i < files.size(); i += kPartitions) {
        const auto& part = files[i];
        RETURN_IF_FAIL(ReadRevenueRecords<RevenueLine>(
            ctx, part.writer.SegmentId(), part.orders_end,
            part.writer.BytesWritten(), [&](const RevenueLine& row) {
              auto& sum = find(row.key);
              sum.key = row.key;
              sum.used = true;
              sum.valid |= row.valid != 0;
              sum.amount += row.amount;
              if (!std::isfinite(sum.amount)) {
                unsupported.store(true);
              }
            }));
      }
      for (size_t i = p; i < files.size(); i += kPartitions) {
        const auto& part = files[i];
        RETURN_IF_FAIL(ReadRevenueRecords<RevenueOrder>(
            ctx, part.writer.SegmentId(), 0, part.orders_end,
            [&](const RevenueOrder& row) {
              const auto& sum = find(row.key);
              if (sum.used) {
                offer(heap, {row, sum.amount, sum.valid});
              }
            }));
      }
    }
    return Status::kSuccess;
  }));
  if (unsupported.load()) {
    return nullptr;
  }
  for (size_t i = 1; i < heaps.size(); ++i) {
    for (const auto& row : heaps[i]) {
      offer(heaps.front(), row);
    }
  }
  std::ranges::sort(heaps.front(), better);
  std::vector<Row> result;
  result.reserve(heaps.front().size());
  for (const auto& row : heaps.front()) {
    const auto id = static_cast<int64_t>(eligible.base + row.order.key);
    result.push_back(
        Row({Value(id), row.valid ? Value(row.sum) : Value(),
             Value::DateFromDays(row.order.date), Value(row.order.priority)}));
  }
  return std::make_shared<RowVectorSource>(std::move(result),
                                           "PartitionedRevenueTopN");
}

struct RevenueQuery {
  std::shared_ptr<Table> customer, orders, lines;
  slot_t c_pk_slot, c_flt_slot, o_pk_slot, o_ck_slot, o_dt_slot, o_sp_slot,
      l_ok_slot, l_sd_slot, l_pr_slot, l_ds_slot;
  std::string c_flt_val;
  int64_t o_dt_hi, l_sd_lo;
  size_t limit;
  Schema output;
  StatusOr<std::optional<Relation>> Contiguous(
      TransactionContext& context) const;
  void PlanPartitioned(TransactionContext& context, PipelineGraph& graph) const;
};

// Lean-backed (AnalyticalOperators/RevenueAggregatesAndJoinWitnesses.lean:
// RevenueRuns_sound) fast path for 3-table shipping-priority revenue Top-K
// queries (TPC-H Q3):
//   SELECT l_orderkey, SUM(l_extendedprice * (1 - l_discount)) AS revenue,
//          o_orderdate, o_shippriority
//   FROM customer, orders, lineitem
//   WHERE c_mktsegment = 'X' AND c_custkey = o_custkey
//     AND l_orderkey = o_orderkey AND o_orderdate < d1 AND l_shipdate > d2
//   GROUP BY l_orderkey, o_orderdate, o_shippriority
//   ORDER BY revenue DESC, o_orderdate ASC LIMIT K
//
// Exploits contiguous l_orderkey runs per morsel (zero hash-table lookups for
// interior runs!) + exact `mergeBoundary` across morsels (RevenueRuns_sound).
StatusOr<std::optional<RevenueQuery>> MatchRevenueQuery(
    TransactionContext& context, const SelectStatement& statement,
    const CteMap& ctes) {
  if (::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_REVENUE_RUNS") !=
      nullptr) {
    return std::optional<RevenueQuery>{};
  }
  if (statement.Qualify() || statement.HasDistinctOn() ||
      statement.IsGroupByAll() || statement.ForUpdate() ||
      !statement.WithQueries().empty() || !statement.UnionAll().empty() ||
      statement.GetSetOperationTree() != nullptr || statement.Distinct() ||
      statement.Having() || !statement.HasLimit() || statement.Limit() == 0 ||
      statement.Limit() > 4096 || statement.Offset() > 0 ||
      statement.WithTies() || HasWindowFunctions(statement) ||
      !statement.WhereClause() || statement.Sources().size() != 3 ||
      statement.GroupBy().size() != 3 || statement.SelectList().size() != 4) {
    return std::optional<RevenueQuery>{};
  }
  const auto& sources = statement.Sources();
  for (size_t i = 0; i < 3; ++i) {
    const auto& s = sources[i];
    if (s.query != nullptr || s.unnest != nullptr || s.is_lateral ||
        s.sample.has_value() || s.vector_search || !s.using_columns.empty() ||
        s.table.empty() || ctes.contains(AsciiToLower(s.table)) ||
        (i > 0 && s.join_type != JoinType::kInner &&
         s.join_type != JoinType::kCross)) {
      return std::optional<RevenueQuery>{};
    }
  }
  std::vector<std::shared_ptr<Table>> tables(3);
  std::vector<Schema> schemas(3);
  std::vector<std::string> aliases(3);
  for (size_t i = 0; i < 3; ++i) {
    ASSIGN_OR_RETURN(std::shared_ptr<Table>, tbl,
                     context.GetTable(sources[i].table));
    if (!tbl) {
      return std::optional<RevenueQuery>{};
    }
    tables[i] = std::move(tbl);
    schemas[i] = tables[i]->GetSchema();
    aliases[i] = AsciiToLower(sources[i].alias.empty() ? sources[i].table
                                                       : sources[i].alias);
  }
  auto resolve_col =
      [&](const ColumnName& cn) -> std::optional<std::pair<size_t, slot_t>> {
    const std::string wn = AsciiToLower(cn.name);
    const std::string ws = AsciiToLower(cn.schema);
    std::optional<std::pair<size_t, slot_t>> found;
    for (size_t i = 0; i < 3; ++i) {
      if (!ws.empty() && aliases[i] != ws &&
          AsciiToLower(sources[i].table) != ws) {
        continue;
      }
      for (slot_t c = 0; c < schemas[i].ColumnCount(); ++c) {
        if (AsciiToLower(schemas[i].GetColumn(c).Name().name) == wn) {
          if (found.has_value()) {
            return std::nullopt;
          }
          found = {i, c};
        }
      }
    }
    return found;
  };

  // Match SELECT: (l_orderkey, SUM(price*(1-disc)), o_orderdate,
  // o_shippriority).
  if (!statement.SelectList()[0].expression ||
      statement.SelectList()[0].expression->Type() != TypeTag::kColumnValue ||
      !statement.SelectList()[1].expression ||
      statement.SelectList()[1].expression->Type() != TypeTag::kAggregateExp ||
      !statement.SelectList()[2].expression ||
      statement.SelectList()[2].expression->Type() != TypeTag::kColumnValue ||
      !statement.SelectList()[3].expression ||
      statement.SelectList()[3].expression->Type() != TypeTag::kColumnValue) {
    return std::optional<RevenueQuery>{};
  }
  auto s0_r = resolve_col(
      statement.SelectList()[0].expression->AsColumnValue().GetColumnName());
  auto s2_r = resolve_col(
      statement.SelectList()[2].expression->AsColumnValue().GetColumnName());
  auto s3_r = resolve_col(
      statement.SelectList()[3].expression->AsColumnValue().GetColumnName());
  if (!s0_r || !s2_r || !s3_r || s2_r->first != s3_r->first ||
      s0_r->first == s2_r->first) {
    return std::optional<RevenueQuery>{};
  }
  const size_t line_idx = s0_r->first;
  const slot_t l_ok_slot = s0_r->second;
  const size_t ord_idx = s2_r->first;
  const slot_t o_dt_slot = s2_r->second;
  const slot_t o_sp_slot = s3_r->second;
  const size_t cust_idx = 3 - line_idx - ord_idx;
  if (schemas[line_idx].GetColumn(l_ok_slot).Type() != ValueType::kInt64 ||
      schemas[ord_idx].GetColumn(o_dt_slot).Type() != ValueType::kDate ||
      schemas[ord_idx].GetColumn(o_sp_slot).Type() != ValueType::kInt64) {
    return std::optional<RevenueQuery>{};
  }

  // Verify GROUP BY matches (l_orderkey, o_orderdate, o_shippriority).
  std::array<bool, 3> gb_ok{false, false, false};
  for (const Expression& g : statement.GroupBy()) {
    if (!g || g->Type() != TypeTag::kColumnValue) {
      return std::optional<RevenueQuery>{};
    }
    auto gr = resolve_col(g->AsColumnValue().GetColumnName());
    if (gr && *gr == *s0_r) {
      gb_ok[0] = true;
    } else if (gr && *gr == *s2_r) {
      gb_ok[1] = true;
    } else if (gr && *gr == *s3_r) {
      gb_ok[2] = true;
    } else {
      return std::optional<RevenueQuery>{};
    }
  }
  if (!gb_ok[0] || !gb_ok[1] || !gb_ok[2]) {
    return std::optional<RevenueQuery>{};
  }

  // Match SUM(l_extendedprice * (1 - l_discount)).
  const auto& agg =
      statement.SelectList()[1].expression->AsAggregateExpression();
  if (agg.GetType() != AggregationType::kSum || agg.Distinct() ||
      agg.WhereFilter() || agg.HavingCondition() ||
      !agg.InnerOrderBy().empty() || agg.InnerLimit() || agg.RespectNulls() ||
      !agg.Child() || agg.Child()->Type() != TypeTag::kBinaryExp ||
      agg.Child()->AsBinaryExpression().Op() != BinaryOperation::kMultiply) {
    return std::optional<RevenueQuery>{};
  }
  auto match_one_minus =
      [&](const Expression& sub) -> std::optional<std::pair<size_t, slot_t>> {
    if (!sub || sub->Type() != TypeTag::kBinaryExp ||
        sub->AsBinaryExpression().Op() != BinaryOperation::kSubtract) {
      return std::nullopt;
    }
    const Expression& l = sub->AsBinaryExpression().Left();
    const Expression& r = sub->AsBinaryExpression().Right();
    if (!l || !r || l->Type() != TypeTag::kConstantValue ||
        r->Type() != TypeTag::kColumnValue) {
      return std::nullopt;
    }
    const Value& lv = l->AsConstantValue().GetValue();
    if ((lv.type != ValueType::kInt64 || lv.value.int_value != 1) &&
        (lv.type != ValueType::kDouble || lv.value.double_value != 1.0)) {
      return std::nullopt;
    }
    return resolve_col(r->AsColumnValue().GetColumnName());
  };
  const auto& mul = agg.Child()->AsBinaryExpression();
  std::optional<std::pair<size_t, slot_t>> pr;
  std::optional<std::pair<size_t, slot_t>> dr;
  if (mul.Left()->Type() == TypeTag::kColumnValue) {
    dr = match_one_minus(mul.Right());
    if (dr.has_value()) {
      pr = resolve_col(mul.Left()->AsColumnValue().GetColumnName());
    }
  }
  if (!pr && mul.Right()->Type() == TypeTag::kColumnValue) {
    dr = match_one_minus(mul.Left());
    if (dr.has_value()) {
      pr = resolve_col(mul.Right()->AsColumnValue().GetColumnName());
    }
  }
  if (!pr || !dr || pr->first != line_idx || dr->first != line_idx) {
    return std::optional<RevenueQuery>{};
  }
  const slot_t l_pr_slot = pr->second;
  const slot_t l_ds_slot = dr->second;

  // Check ORDER BY: (revenue DESC [NULLS LAST], o_orderdate ASC [NULLS FIRST]).
  if (statement.OrderBy().size() != 2 || statement.OrderBy()[0].ascending ||
      statement.OrderBy()[0].nulls_first.value_or(false) ||
      !statement.OrderBy()[1].ascending ||
      !statement.OrderBy()[1].nulls_first.value_or(true)) {
    return std::optional<RevenueQuery>{};
  }
  const std::string rev_name = ProjectionName(statement.SelectList()[1], 1);
  const std::string dt_name = ProjectionName(statement.SelectList()[2], 2);
  if (!statement.OrderBy()[0].expression ||
      statement.OrderBy()[0].expression->Type() != TypeTag::kColumnValue ||
      !statement.OrderBy()[0]
           .expression->AsColumnValue()
           .GetColumnName()
           .schema.empty() ||
      !IdentifierEquals(statement.OrderBy()[0]
                            .expression->AsColumnValue()
                            .GetColumnName()
                            .name,
                        rev_name)) {
    return std::optional<RevenueQuery>{};
  }
  if (!statement.OrderBy()[1].expression ||
      statement.OrderBy()[1].expression->Type() != TypeTag::kColumnValue) {
    return std::optional<RevenueQuery>{};
  }
  {
    const auto& cn =
        statement.OrderBy()[1].expression->AsColumnValue().GetColumnName();
    auto r = resolve_col(cn);
    if (r ? *r != *s2_r : !IdentifierEquals(cn.name, dt_name)) {
      return std::optional<RevenueQuery>{};
    }
  }

  // Parse WHERE + ON conjuncts:
  //   c_custkey = o_custkey, l_orderkey = o_orderkey,
  //   c_mktsegment = 'X', o_orderdate < d1, l_shipdate > d2.
  std::optional<slot_t> c_pk_slot;
  std::optional<slot_t> o_ck_slot;
  std::optional<slot_t> o_pk_slot;
  std::optional<slot_t> c_flt_slot;
  std::string c_flt_val;
  int64_t o_dt_hi = std::numeric_limits<int64_t>::max();
  std::optional<slot_t> l_sd_slot;
  int64_t l_sd_lo = std::numeric_limits<int64_t>::min();

  std::vector<Expression> all_conj = SplitConjuncts(statement.WhereClause());
  for (const auto& s : sources) {
    if (s.join_condition) {
      auto jc = SplitConjuncts(s.join_condition);
      all_conj.insert(all_conj.end(), jc.begin(), jc.end());
    }
  }
  for (const Expression& conj : all_conj) {
    if (!conj || conj->Type() != TypeTag::kBinaryExp) {
      return std::optional<RevenueQuery>{};
    }
    const auto& be = conj->AsBinaryExpression();
    if (be.Op() == BinaryOperation::kEquals &&
        be.Left()->Type() == TypeTag::kColumnValue &&
        be.Right()->Type() == TypeTag::kColumnValue) {
      auto l = resolve_col(be.Left()->AsColumnValue().GetColumnName());
      auto r = resolve_col(be.Right()->AsColumnValue().GetColumnName());
      if (!l || !r || l->first == r->first) {
        return std::optional<RevenueQuery>{};
      }
      if ((l->first == cust_idx && r->first == ord_idx) ||
          (r->first == cust_idx && l->first == ord_idx)) {
        if (r->first == cust_idx) {
          std::swap(l, r);
        }
        if (c_pk_slot) {
          return std::optional<RevenueQuery>{};
        }
        c_pk_slot = l->second;
        o_ck_slot = r->second;
        continue;
      }
      if ((l->first == line_idx && r->first == ord_idx) ||
          (r->first == line_idx && l->first == ord_idx)) {
        if (r->first == line_idx) {
          std::swap(l, r);
        }
        if (l->second != l_ok_slot) {
          return std::optional<RevenueQuery>{};
        }
        if (o_pk_slot) {
          return std::optional<RevenueQuery>{};
        }
        o_pk_slot = r->second;
        continue;
      }
      return std::optional<RevenueQuery>{};
    }
    Expression ce;
    Expression le;
    BinaryOperation op = be.Op();
    if (be.Left()->Type() == TypeTag::kColumnValue &&
        be.Right()->Type() == TypeTag::kConstantValue) {
      ce = be.Left();
      le = be.Right();
    } else if (be.Right()->Type() == TypeTag::kColumnValue &&
               be.Left()->Type() == TypeTag::kConstantValue) {
      ce = be.Right();
      le = be.Left();
      if (op == BinaryOperation::kLessThan) {
        op = BinaryOperation::kGreaterThan;
      } else if (op == BinaryOperation::kGreaterThan) {
        op = BinaryOperation::kLessThan;
      } else if (op == BinaryOperation::kLessThanEquals) {
        op = BinaryOperation::kGreaterThanEquals;
      } else if (op == BinaryOperation::kGreaterThanEquals) {
        op = BinaryOperation::kLessThanEquals;
      }
    } else {
      return std::optional<RevenueQuery>{};
    }
    auto cr = resolve_col(ce->AsColumnValue().GetColumnName());
    const Value& lv = le->AsConstantValue().GetValue();
    if (!cr || lv.IsNull()) {
      return std::optional<RevenueQuery>{};
    }
    if (cr->first == cust_idx && op == BinaryOperation::kEquals &&
        lv.type == ValueType::kVarChar && !c_flt_slot) {
      c_flt_slot = cr->second;
      c_flt_val = std::string(lv.value.varchar_value);
      continue;
    }
    if (lv.type == ValueType::kDate && ((op == BinaryOperation::kLessThan &&
                                         lv.value.int_value == INT64_MIN) ||
                                        (op == BinaryOperation::kGreaterThan &&
                                         lv.value.int_value == INT64_MAX))) {
      return std::optional<RevenueQuery>{};
    }
    if (cr->first == ord_idx && cr->second == o_dt_slot &&
        lv.type == ValueType::kDate &&
        (op == BinaryOperation::kLessThan ||
         op == BinaryOperation::kLessThanEquals)) {
      o_dt_hi = std::min(o_dt_hi, op == BinaryOperation::kLessThan
                                      ? (lv.value.int_value - 1)
                                      : lv.value.int_value);
      continue;
    }
    if (cr->first == line_idx &&
        schemas[line_idx].GetColumn(cr->second).Type() == ValueType::kDate &&
        lv.type == ValueType::kDate &&
        (op == BinaryOperation::kGreaterThan ||
         op == BinaryOperation::kGreaterThanEquals)) {
      if (l_sd_slot && *l_sd_slot != cr->second) {
        return std::optional<RevenueQuery>{};
      }
      l_sd_slot = cr->second;
      l_sd_lo = std::max(l_sd_lo, op == BinaryOperation::kGreaterThan
                                      ? (lv.value.int_value + 1)
                                      : lv.value.int_value);
      continue;
    }
    return std::optional<RevenueQuery>{};
  }
  if (!c_pk_slot || !o_ck_slot || !o_pk_slot || !c_flt_slot || !l_sd_slot) {
    return std::optional<RevenueQuery>{};
  }

  return std::optional<RevenueQuery>(RevenueQuery{
      .customer = tables[cust_idx],
      .orders = tables[ord_idx],
      .lines = tables[line_idx],
      .c_pk_slot = *c_pk_slot,
      .c_flt_slot = *c_flt_slot,
      .o_pk_slot = *o_pk_slot,
      .o_ck_slot = *o_ck_slot,
      .o_dt_slot = o_dt_slot,
      .o_sp_slot = o_sp_slot,
      .l_ok_slot = l_ok_slot,
      .l_sd_slot = *l_sd_slot,
      .l_pr_slot = l_pr_slot,
      .l_ds_slot = l_ds_slot,
      .c_flt_val = std::move(c_flt_val),
      .o_dt_hi = o_dt_hi,
      .l_sd_lo = l_sd_lo,
      .limit = statement.Limit(),
      .output = Schema("", {Column(ProjectionName(statement.SelectList()[0], 0),
                                   ValueType::kInt64),
                            Column(rev_name, ValueType::kDouble),
                            Column(dt_name, ValueType::kDate),
                            Column(ProjectionName(statement.SelectList()[3], 3),
                                   ValueType::kInt64)})});
}

void RevenueQuery::PlanPartitioned(TransactionContext& context,
                                   PipelineGraph& graph) const {
  if (context.txn_.RequiresHistoricalRead()) {
    return;
  }
  const auto plain_int = [](const Table& table, slot_t id) {
    const auto& col = table.GetSchema().GetColumn(id);
    return col.Type() == ValueType::kInt64 && !col.IsUnsigned() &&
           !col.IsInterval();
  };
  const auto& flt = customer->GetSchema().GetColumn(c_flt_slot);
  const auto& price = lines->GetSchema().GetColumn(l_pr_slot);
  const auto& disc = lines->GetSchema().GetColumn(l_ds_slot);
  if (!plain_int(*customer, c_pk_slot) || !plain_int(*orders, o_ck_slot) ||
      !plain_int(*orders, o_pk_slot) || !plain_int(*orders, o_sp_slot) ||
      !plain_int(*lines, l_ok_slot) || flt.Type() != ValueType::kVarChar ||
      flt.GetCollation() > 1 || price.Type() != ValueType::kDouble ||
      disc.Type() != ValueType::kDouble || price.IsNumericColumn() ||
      disc.IsNumericColumn()) {
    return;
  }

  RevenueInput c{.table = customer,
                 .file = customer->GetBackingTlcsStore(),
                 .cols = {c_pk_slot, c_flt_slot}};
  RevenueInput o{.table = orders,
                 .file = orders->GetBackingTlcsStore(),
                 .cols = {o_pk_slot, o_ck_slot, o_dt_slot, o_sp_slot}};
  RevenueInput l{.table = lines,
                 .file = lines->GetBackingTlcsStore(),
                 .cols = {l_ok_slot, l_sd_slot, l_pr_slot, l_ds_slot}};
  if (!c.file || !o.file || !l.file || !c.file->HasColumnSynopses() ||
      !o.file->HasColumnSynopses() ||
      c_pk_slot >= c.file->ColumnSynopses().size() ||
      o_pk_slot >= o.file->ColumnSynopses().size() ||
      c.file->BlockCount() == 0U || o.file->BlockCount() == 0U ||
      l.file->BlockCount() == 0U) {
    return;
  }
  const RevenueKeys cust(c.file->ColumnSynopses()[c_pk_slot]);
  const RevenueKeys ord(o.file->ColumnSynopses()[o_pk_slot]);
  if (cust.span > UINT32_MAX || ord.span > UINT32_MAX) {
    return;
  }
  // A larger key domain than the entire operator allowance cannot benefit.
  const size_t cap = ProcessMemoryBudget::Global().OpMemoryOverrideBytes();
  if (cap != 0U && cust.Bytes() + ord.Bytes() + kWorkerBytes > cap) {
    return;
  }
  // Grouped output estimates miss the membership indexes for the input joins.
  const size_t workers = ParallelWorkerCount(l.file->BlockCount());
  const size_t estimate = cust.Bytes() + ord.Bytes() + (workers * kWorkerBytes);
  graph.estimated_grant_bytes = std::max(graph.estimated_grant_bytes,
                                         PipelineGrantRequestBytes(estimate));
  graph.requested_dop = std::max(graph.requested_dop, workers);
  graph.try_fused_root =
      [c = std::move(c), o = std::move(o), l = std::move(l), seg = c_flt_val,
       hi = o_dt_hi, lo = l_sd_lo, k = limit](
          PipelineContext& ctx) -> StatusOr<std::shared_ptr<PipelineSource>> {
    return PartitionRevenue(ctx, c, o, l, seg, hi, lo, k);
  };
}

StatusOr<std::optional<Relation>> RevenueQuery::Contiguous(
    TransactionContext& context) const {
  auto make_empty = [&]() -> Relation {
    Relation out(context.execution_runtime());
    out.schema = output;
    return out;
  };
  // Step 1: Parallel scan of customer -> dense cust_mult[c_custkey - c_min].
  std::vector<slot_t> ccols{c_pk_slot, c_flt_slot};
  std::ranges::sort(ccols);
  ccols.erase(std::ranges::unique(ccols).begin(), ccols.end());
  auto c_store =
      GetOrBuildLSTableStore(context.txn_, *customer, true, &ccols, false);
  if (!c_store || !c_store->HasColumn(c_pk_slot) ||
      !c_store->HasColumn(c_flt_slot)) {
    return std::optional<Relation>{};
  }
  int64_t c_min = std::numeric_limits<int64_t>::max();
  int64_t c_max = std::numeric_limits<int64_t>::min();
  for (const LSTablePageBlock& blk : c_store->blocks) {
    if (blk.row_count == 0) {
      continue;
    }
    const auto& c_pk = blk.columns[c_pk_slot];
    if (!c_pk.has_min_max) {
      return std::optional<Relation>{};
    }
    c_min = std::min(c_min, c_pk.min_int);
    c_max = std::max(c_max, c_pk.max_int);
  }
  if (c_min > c_max || (static_cast<uint64_t>(c_max) -
                        static_cast<uint64_t>(c_min)) >= 20000000ULL) {
    return std::optional<Relation>{};
  }
  const size_t c_span = static_cast<size_t>(static_cast<uint64_t>(c_max) -
                                            static_cast<uint64_t>(c_min)) +
                        1;
  std::vector<std::atomic<uint32_t>> c_cnt(c_span);
  for (auto& a : c_cnt) {
    a.store(0, std::memory_order_relaxed);
  }
  std::atomic<size_t> c_matched{0};
  std::atomic<bool> c_timed_out{false};
  const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
  const size_t cb = c_store->blocks.size();
  const size_t cw = std::max<size_t>(1, ParallelWorkerCount(cb));
  auto scan_c = [&](size_t w) {
    Transaction::ScopedThreadStatementDeadline deadline_guard(deadline_ns);
    size_t lcnt = 0;
    for (size_t b = w; b < cb; b += cw) {
      if (c_timed_out.load(std::memory_order_relaxed)) {
        return;
      }
      if (Transaction::CheckThreadStatementTimeout() != Status::kSuccess) {
        c_timed_out.store(true, std::memory_order_relaxed);
        return;
      }
      const LSTablePageBlock& blk = c_store->blocks[b];
      const auto& c_pk = blk.columns[c_pk_slot];
      const auto& c_fl = blk.columns[c_flt_slot];
      if (c_fl.dict != nullptr && c_fl.dict->active &&
          !c_fl.dict_codes.empty()) {
        uint32_t wc = UINT32_MAX;
        for (size_t i = 0; i < c_fl.dict->StringEntryCount(); ++i) {
          if (c_fl.dict->StringEntryAt(i) == c_flt_val) {
            wc = static_cast<uint32_t>(i);
            break;
          }
        }
        if (wc == UINT32_MAX) {
          continue;
        }
        const auto target = static_cast<uint8_t>(wc);
        const uint8_t* codes = c_fl.dict_codes.data();
        for (uint32_t r = 0; r < blk.row_count; ++r) {
          if ((c_fl.has_null && c_fl.IsNull(r)) || codes[r] != target ||
              (c_pk.has_null && c_pk.IsNull(r))) {
            continue;
          }
          c_cnt[static_cast<size_t>(c_pk.IntAt(r) - c_min)].fetch_add(
              1U, std::memory_order_relaxed);
          ++lcnt;
        }
      } else {
        for (uint32_t r = 0; r < blk.row_count; ++r) {
          if ((c_fl.has_null && c_fl.IsNull(r)) ||
              (c_pk.has_null && c_pk.IsNull(r)) ||
              c_fl.VarcharAt(r) != c_flt_val) {
            continue;
          }
          c_cnt[static_cast<size_t>(c_pk.IntAt(r) - c_min)].fetch_add(
              1U, std::memory_order_relaxed);
          ++lcnt;
        }
      }
    }
    c_matched.fetch_add(lcnt, std::memory_order_relaxed);
  };
  if (RunParallelTasks(cw, scan_c) != Status::kSuccess) {
    return std::optional<Relation>{};
  }
  if (c_timed_out.load(std::memory_order_relaxed)) {
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
  }
  if (c_matched.load(std::memory_order_relaxed) == 0) {
    return std::optional<Relation>(make_empty());
  }
  std::vector<uint32_t> cust_mult(c_span);
  for (size_t i = 0; i < c_span; ++i) {
    cust_mult[i] = c_cnt[i].load(std::memory_order_relaxed);
  }

  // Step 2: Parallel scan of orders with o_orderdate zone-map pruning ->
  // qualifying orders map `ord_info[o_orderkey]`.
  // Prefer direct TLCS block streaming (avoiding multi-GiB ColumnarCache
  // expansion on cold SF=30+ runs) when a clean backing TLCS exists.
  std::vector<slot_t> ocols{o_pk_slot, o_ck_slot, o_dt_slot, o_sp_slot};
  std::ranges::sort(ocols);
  ocols.erase(std::ranges::unique(ocols).begin(), ocols.end());
  auto o_tlcs = ResolveCleanBackingTlcs(*orders, context);
  std::shared_ptr<const LSTableStore> o_store;
  if (o_tlcs != nullptr) {
    o_store = o_tlcs->ResidentStore();
    if (o_store &&
        (!o_store->HasColumn(o_pk_slot) || !o_store->HasColumn(o_ck_slot) ||
         !o_store->HasColumn(o_dt_slot) || !o_store->HasColumn(o_sp_slot))) {
      o_store.reset();
    }
  }
  if (!o_store && !o_tlcs) {
    o_store =
        GetOrBuildLSTableStore(context.txn_, *orders, true, &ocols, false);
    if (!o_store || !o_store->HasColumn(o_pk_slot) ||
        !o_store->HasColumn(o_ck_slot) || !o_store->HasColumn(o_dt_slot) ||
        !o_store->HasColumn(o_sp_slot)) {
      return std::optional<Relation>{};
    }
  }
  struct OrdInfo {
    int64_t orderdate{0};
    int64_t shipprio{0};
    uint32_t mult{0};  // 0 = absent
    bool shipprio_null{false};
  };
  struct QualOrd {
    int64_t ok{0};
    int64_t dt{0};
    int64_t sp{0};
    uint32_t mult{0};
    bool sp_null{false};
  };
  const size_t ob = o_store ? o_store->blocks.size()
                            : static_cast<size_t>(o_tlcs->BlockCount());
  const size_t ow = std::max<size_t>(1, ParallelWorkerCount(ob));
  std::vector<std::vector<QualOrd>> w_ords(ow);
  std::atomic<bool> o_timed_out{false};
  if (o_store) {
    auto scan_o = [&](size_t w) {
      Transaction::ScopedThreadStatementDeadline deadline_guard(deadline_ns);
      auto& out = w_ords[w];
      for (size_t b = w; b < ob; b += ow) {
        if (o_timed_out.load(std::memory_order_relaxed)) {
          return;
        }
        if (Transaction::CheckThreadStatementTimeout() != Status::kSuccess) {
          o_timed_out.store(true, std::memory_order_relaxed);
          return;
        }
        const LSTablePageBlock& blk = o_store->blocks[b];
        const uint32_t nr = blk.row_count;
        if (nr == 0) {
          continue;
        }
        const auto& c_dt = blk.columns[o_dt_slot];
        if (c_dt.has_min_max && c_dt.min_int > o_dt_hi) {
          continue;
        }
        const auto& c_ok = blk.columns[o_pk_slot];
        const auto& c_ck = blk.columns[o_ck_slot];
        const auto& c_sp = blk.columns[o_sp_slot];
        for (uint32_t r = 0; r < nr; ++r) {
          if ((c_dt.has_null && c_dt.IsNull(r)) ||
              (c_ok.has_null && c_ok.IsNull(r)) ||
              (c_ck.has_null && c_ck.IsNull(r))) {
            continue;
          }
          const int64_t dt = c_dt.IntAt(r);
          if (dt > o_dt_hi) {
            continue;
          }
          const int64_t ck = c_ck.IntAt(r);
          if (ck < c_min || ck > c_max) {
            continue;
          }
          const uint32_t cm = cust_mult[static_cast<size_t>(ck - c_min)];
          if (cm == 0) {
            continue;
          }
          const bool sp_null = c_sp.has_null && c_sp.IsNull(r);
          out.push_back(QualOrd{.ok = c_ok.IntAt(r),
                                .dt = dt,
                                .sp = sp_null ? 0 : c_sp.IntAt(r),
                                .mult = cm,
                                .sp_null = sp_null});
        }
      }
    };
    if (RunParallelTasks(ow, scan_o) != Status::kSuccess) {
      return std::optional<Relation>{};
    }
    if (o_timed_out.load(std::memory_order_relaxed)) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    }
  } else {
    const auto find_opos = [&](slot_t s) -> size_t {
      return static_cast<size_t>(
          std::distance(ocols.begin(), std::ranges::find(ocols, s)));
    };
    const size_t pos_pk = find_opos(o_pk_slot);
    const size_t pos_ck = find_opos(o_ck_slot);
    const size_t pos_dt = find_opos(o_dt_slot);
    const size_t pos_sp = find_opos(o_sp_slot);
    const Schema& o_schema = orders->GetSchema();
    std::atomic<bool> o_decode_failed{false};
    auto scan_o_tlcs = [&](size_t w) {
      Transaction::ScopedThreadStatementDeadline deadline_guard(deadline_ns);
      auto& out = w_ords[w];
      TlcsFile::DecodedBlock decoded;
      std::vector<uint8_t> io_scratch;
      for (size_t b = w; b < ob; b += ow) {
        if (o_decode_failed.load(std::memory_order_relaxed) ||
            o_timed_out.load(std::memory_order_relaxed)) {
          return;
        }
        if (Transaction::CheckThreadStatementTimeout() != Status::kSuccess) {
          o_timed_out.store(true, std::memory_order_relaxed);
          return;
        }
        const auto bi = static_cast<uint32_t>(b);
        int64_t dt_min = 0;
        int64_t dt_max = 0;
        if (o_tlcs->BlockIntBounds(bi, o_dt_slot, &dt_min, &dt_max) &&
            dt_min > o_dt_hi) {
          continue;
        }
        if (o_tlcs->DecodeBlockColumns(bi, ocols, o_schema, &decoded, true,
                                       &io_scratch) != Status::kSuccess) {
          o_decode_failed.store(true, std::memory_order_relaxed);
          return;
        }
        const uint32_t nr = decoded.row_count;
        if (nr == 0) {
          continue;
        }
        const auto& c_ok = decoded.columns[pos_pk];
        const auto& c_ck = decoded.columns[pos_ck];
        const auto& c_dt = decoded.columns[pos_dt];
        const auto& c_sp = decoded.columns[pos_sp];
        if (c_ok.int_cells.size() < nr || c_ck.int_cells.size() < nr ||
            c_dt.int_cells.size() < nr || c_sp.int_cells.size() < nr) {
          o_decode_failed.store(true, std::memory_order_relaxed);
          return;
        }
        const int64_t* ok_p = c_ok.int_cells.data();
        const int64_t* ck_p = c_ck.int_cells.data();
        const int64_t* dt_p = c_dt.int_cells.data();
        const int64_t* sp_p = c_sp.int_cells.data();
        for (uint32_t r = 0; r < nr; ++r) {
          if (c_dt.IsNull(r) || c_ok.IsNull(r) || c_ck.IsNull(r)) {
            continue;
          }
          const int64_t dt = dt_p[r];
          if (dt > o_dt_hi) {
            continue;
          }
          const int64_t ck = ck_p[r];
          if (ck < c_min || ck > c_max) {
            continue;
          }
          const uint32_t cm = cust_mult[static_cast<size_t>(ck - c_min)];
          if (cm == 0) {
            continue;
          }
          const bool sp_null = c_sp.IsNull(r);
          out.push_back(QualOrd{.ok = ok_p[r],
                                .dt = dt,
                                .sp = sp_null ? 0 : sp_p[r],
                                .mult = cm,
                                .sp_null = sp_null});
        }
      }
    };
    if (RunParallelTasks(ow, scan_o_tlcs) != Status::kSuccess ||
        o_decode_failed.load(std::memory_order_relaxed)) {
      return std::optional<Relation>{};
    }
    if (o_timed_out.load(std::memory_order_relaxed)) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    }
  }
  size_t tot_o = 0;
  int64_t o_min = std::numeric_limits<int64_t>::max();
  int64_t o_max = std::numeric_limits<int64_t>::min();
  for (const auto& v : w_ords) {
    tot_o += v.size();
    for (const QualOrd& q : v) {
      o_min = std::min(o_min, q.ok);
      o_max = std::max(o_max, q.ok);
    }
  }
  if (tot_o == 0) {
    return std::optional<Relation>(make_empty());
  }
  const uint64_t o_diff =
      static_cast<uint64_t>(o_max) - static_cast<uint64_t>(o_min);
  const bool o_span_overflow = (o_diff == std::numeric_limits<uint64_t>::max());
  const uint64_t o_span = o_span_overflow ? 0 : (o_diff + 1);
  const bool dense_ord =
      (o_span != 0 && o_span <= 500000 && o_span <= tot_o * 4);
  if (!dense_ord && tot_o > 32000000) {
    // Extremely large sparse order set: defer cleanly to canonical join.
    return std::optional<Relation>{};
  }
  uint64_t o_stride = 0;
  if (!dense_ord) {
    for (const auto& v : w_ords) {
      for (const QualOrd& q : v) {
        const uint64_t d =
            static_cast<uint64_t>(q.ok) - static_cast<uint64_t>(o_min);
        if (d != 0) {
          o_stride = o_stride == 0 ? d : std::gcd(o_stride, d);
          if (o_stride == 1) {
            break;
          }
        }
      }
      if (o_stride == 1) {
        break;
      }
    }
  }
  if (o_stride == 0) {
    o_stride = 1;
  }
  const bool o_stride_pow2 = (o_stride & (o_stride - 1)) == 0;
  const unsigned o_stride_shift =
      o_stride_pow2 ? static_cast<unsigned>(std::countr_zero(o_stride)) : 0U;
  const uint64_t o_stride_mask = o_stride - 1ULL;
  const uint64_t o_scaled_span =
      o_span_overflow ? 0 : ((o_diff / o_stride) + 1ULL);
  auto ord_key_to_slot = [&](int64_t ok, size_t* out_slot) noexcept -> bool {
    const uint64_t d = static_cast<uint64_t>(ok) - static_cast<uint64_t>(o_min);
    if (o_stride == 1) {
      *out_slot = static_cast<size_t>(d);
      return true;
    }
    if (o_stride_pow2) {
      if ((d & o_stride_mask) != 0) {
        return false;
      }
      *out_slot = static_cast<size_t>(d >> o_stride_shift);
      return true;
    }
    if ((d % o_stride) != 0) {
      return false;
    }
    *out_slot = static_cast<size_t>(d / o_stride);
    return true;
  };
  std::vector<OrdInfo> ord_arr;
  std::vector<uint64_t> ord_bits;
  FlatIntKeyMap<OrdInfo> ord_map;
  if (dense_ord) {
    ord_arr.assign(static_cast<size_t>(o_span), OrdInfo{});
    for (const auto& v : w_ords) {
      for (const QualOrd& q : v) {
        const auto off = static_cast<size_t>(static_cast<uint64_t>(q.ok) -
                                             static_cast<uint64_t>(o_min));
        OrdInfo& dst = ord_arr[off];
        if (dst.mult != 0) {
          // Duplicate o_orderkey with possibly different date/priority -> fall
          // back cleanly.
          return std::optional<Relation>{};
        }
        dst = OrdInfo{.orderdate = q.dt,
                      .shipprio = q.sp,
                      .mult = q.mult,
                      .shipprio_null = q.sp_null};
      }
    }
  } else {
    ord_map.Reserve(tot_o);
    // Strided dense bitset pre-filter
    // (SF30ScalingAndJoinCliffs::StridedDenseBitsetSound).
    if (o_scaled_span != 0 && o_scaled_span <= 1024000000ULL) {
      ord_bits.assign(static_cast<size_t>((o_scaled_span + 63) >> 6), 0);
    }
    for (const auto& v : w_ords) {
      for (const QualOrd& q : v) {
        if (!ord_bits.empty()) {
          size_t off = 0;
          ord_key_to_slot(q.ok, &off);
          ord_bits[off >> 6] |= (uint64_t{1} << (off & 63));
        }
        bool emp = false;
        OrdInfo* sl = ord_map.TryEmplace(q.ok, &emp);
        if (!emp) {
          return std::optional<Relation>{};
        }
        *sl = OrdInfo{.orderdate = q.dt,
                      .shipprio = q.sp,
                      .mult = q.mult,
                      .shipprio_null = q.sp_null};
      }
    }
  }
  auto lookup_ord = [&](int64_t ok) noexcept -> const OrdInfo* {
    if (ok < o_min || ok > o_max) {
      return nullptr;
    }
    if (dense_ord) {
      const auto off = static_cast<size_t>(static_cast<uint64_t>(ok) -
                                           static_cast<uint64_t>(o_min));
      const OrdInfo& oi = ord_arr[off];
      return oi.mult != 0 ? &oi : nullptr;
    }
    if (!ord_bits.empty()) {
      size_t off = 0;
      if (!ord_key_to_slot(ok, &off) ||
          (ord_bits[off >> 6] & (uint64_t{1} << (off & 63))) == 0) {
        return nullptr;
      }
    }
    return ord_map.Find(ok);
  };

  // Step 3: Parallel scan of lineitem exploiting contiguous l_orderkey runs
  // (`RevenueRuns_sound`) + exact boundary merge (`mergeBoundary`)!
  // Prefer direct 2-stage TLCS block streaming (ZoneMap prune -> Stage 1
  // {l_orderkey, l_shipdate} -> Stage 2 gather {l_extendedprice, l_discount}
  // only for qualifying rows) when lineitem is not already resident in RAM.
  std::vector<slot_t> lcols{l_ok_slot, l_sd_slot, l_pr_slot, l_ds_slot};
  std::ranges::sort(lcols);
  lcols.erase(std::ranges::unique(lcols).begin(), lcols.end());
  std::shared_ptr<const TlcsFile> l_tlcs =
      ResolveCleanBackingTlcs(*lines, context);
  std::shared_ptr<const LSTableStore> l_store =
      l_tlcs ? l_tlcs->ResidentStore() : nullptr;
  const bool l_use_tlcs =
      (l_tlcs != nullptr && l_store == nullptr && l_tlcs->BlockCount() > 0);
  if (!l_use_tlcs && !l_store) {
    l_store = GetOrBuildLSTableStore(context.txn_, *lines, true, &lcols, false);
  }
  if (!l_use_tlcs &&
      (!l_store || !l_store->HasColumn(l_ok_slot) ||
       !l_store->HasColumn(l_sd_slot) || !l_store->HasColumn(l_pr_slot) ||
       !l_store->HasColumn(l_ds_slot))) {
    return std::optional<Relation>{};
  }
  const bool pr_dbl =
      lines->GetSchema().GetColumn(l_pr_slot).Type() == ValueType::kDouble;
  const bool ds_dbl =
      lines->GetSchema().GetColumn(l_ds_slot).Type() == ValueType::kDouble;
  auto dbl_at = [](const LSTableColumnBlock& col, uint32_t r,
                   bool is_d) noexcept -> double {
    const int64_t bits = col.IntAt(r);
    if (!is_d) {
      return static_cast<double>(bits);
    }
    double d = 0.0;
    std::memcpy(&d, &bits, sizeof(d));
    return d;
  };

  struct RunEntry {
    int64_t ok{0};
    double rev{0.0};
    uint64_t non_null{0};
    int64_t orderdate{0};
    int64_t shipprio{0};
    bool shipprio_null{false};
  };
  const size_t K = limit;
  auto entry_better = [](const RunEntry& a,
                         const RunEntry& b) noexcept -> bool {
    const bool an = (a.non_null == 0);
    const bool bn = (b.non_null == 0);
    if (an != bn) {
      return !an;  // DESC: non-null before null (default NULLS LAST on DESC)
    }
    if (!an && a.rev != b.rev) {
      return a.rev > b.rev;
    }
    if (a.orderdate != b.orderdate) {
      return a.orderdate < b.orderdate;
    }
    return a.ok < b.ok;
  };

  // Partition lineitem blocks into contiguous worker slices (not strided!) so
  // each worker sees a contiguous range of l_orderkey runs for
  // `RevenueRuns_sound` + `mergeBoundary`.
  const size_t lb = l_use_tlcs ? l_tlcs->BlockCount() : l_store->blocks.size();
  const size_t lw = std::max<size_t>(1, ParallelWorkerCount(lb));
  struct WorkerRuns {
    bool monotonic{true};
    bool has_first{false};
    RunEntry first_run;
    bool has_last{false};
    RunEntry last_run;
    std::vector<RunEntry> topk;
  };
  std::vector<WorkerRuns> w_runs(lw);
  std::atomic<bool> any_non_mono{false};

  auto push_topk = [&](std::vector<RunEntry>& hp, const RunEntry& e) {
    if (hp.size() < K) {
      hp.push_back(e);
      std::push_heap(hp.begin(), hp.end(), entry_better);
    } else if (entry_better(e, hp.front())) {
      std::pop_heap(hp.begin(), hp.end(), entry_better);
      hp.back() = e;
      std::push_heap(hp.begin(), hp.end(), entry_better);
    }
  };

  auto scan_l_runs = [&](size_t w) {
    const size_t b_begin = (lb * w) / lw;
    const size_t b_end = (lb * (w + 1)) / lw;
    WorkerRuns& wr = w_runs[w];
    wr.topk.reserve(K + 1);
    bool have_cur = false;
    RunEntry cur;
    int64_t prev_seen_ok = std::numeric_limits<int64_t>::min();

    auto emit_row = [&](int64_t ok, const OrdInfo* oi, bool vn, double vol) {
      if (!have_cur) {
        cur = RunEntry{.ok = ok,
                       .rev = vol,
                       .non_null = vn ? 0U : static_cast<uint64_t>(oi->mult),
                       .orderdate = oi->orderdate,
                       .shipprio = oi->shipprio,
                       .shipprio_null = oi->shipprio_null};
        have_cur = true;
      } else if (cur.ok == ok) {
        if (!vn) {
          cur.rev += vol;
          cur.non_null += oi->mult;
        }
      } else {
        // Run ended: first run goes to `first_run` (may straddle left
        // boundary); all interior runs go directly to `wr.topk`!
        if (!wr.has_first) {
          wr.first_run = cur;
          wr.has_first = true;
        } else {
          push_topk(wr.topk, cur);
        }
        cur = RunEntry{.ok = ok,
                       .rev = vol,
                       .non_null = vn ? 0U : static_cast<uint64_t>(oi->mult),
                       .orderdate = oi->orderdate,
                       .shipprio = oi->shipprio,
                       .shipprio_null = oi->shipprio_null};
      }
    };

    if (l_use_tlcs) {
      const std::array<slot_t, 2> s1_cols{l_ok_slot, l_sd_slot};
      const std::array<slot_t, 2> s2_cols{l_pr_slot, l_ds_slot};
      auto dbl_at_chunk = [](const TlcsFile::DecodedColumnChunk& col,
                             uint32_t r, bool is_d) noexcept -> double {
        const int64_t bits = col.int_cells[r];
        if (!is_d) {
          return static_cast<double>(bits);
        }
        double d = 0.0;
        std::memcpy(&d, &bits, sizeof(d));
        return d;
      };
      std::vector<uint8_t> io_scratch;
      TlcsFile::DecodedBlock blk_s1;
      TlcsFile::DecodedBlock blk_s2;
      std::vector<uint32_t> hit_rows;
      std::vector<int64_t> hit_oks;
      std::vector<const OrdInfo*> hit_ois;
      Transaction::ScopedThreadStatementDeadline deadline_guard(deadline_ns);
      for (size_t b = b_begin; b < b_end; ++b) {
        if (any_non_mono.load(std::memory_order_relaxed) ||
            o_timed_out.load(std::memory_order_relaxed)) {
          return;
        }
        if (Transaction::CheckThreadStatementTimeout() != Status::kSuccess) {
          o_timed_out.store(true, std::memory_order_relaxed);
          return;
        }
        int64_t sd_min = 0;
        int64_t sd_max = 0;
        if (l_tlcs->BlockIntBounds(static_cast<uint32_t>(b), l_sd_slot, &sd_min,
                                   &sd_max) &&
            sd_max < l_sd_lo) {
          continue;
        }
        int64_t ok_min = 0;
        int64_t ok_max = 0;
        if (l_tlcs->BlockIntBounds(static_cast<uint32_t>(b), l_ok_slot, &ok_min,
                                   &ok_max) &&
            (ok_max < o_min || ok_min > o_max)) {
          continue;
        }
        if (!l_tlcs
                 ->DecodeBlockColumns(static_cast<uint32_t>(b), s1_cols,
                                      lines->GetSchema(), &blk_s1,
                                      /*materialize_dict_ints=*/true,
                                      &io_scratch,
                                      /*allow_zero_copy_cache=*/true)
                 .ok()) {
          wr.monotonic = false;
          any_non_mono.store(true, std::memory_order_relaxed);
          return;
        }
        const uint32_t nr = blk_s1.row_count;
        if (nr == 0) {
          continue;
        }
        const auto& c_ok = blk_s1.Column(0);
        const auto& c_sd = blk_s1.Column(1);
        hit_rows.clear();
        hit_oks.clear();
        hit_ois.clear();
        for (uint32_t r = 0; r < nr; ++r) {
          if ((c_sd.has_null && c_sd.IsNull(r)) ||
              (c_ok.has_null && c_ok.IsNull(r))) {
            continue;
          }
          const int64_t ok = c_ok.int_cells[r];
          if (ok < prev_seen_ok) {
            wr.monotonic = false;
            any_non_mono.store(true, std::memory_order_relaxed);
            return;
          }
          prev_seen_ok = ok;
          if (c_sd.int_cells[r] < l_sd_lo) {
            continue;
          }
          const OrdInfo* oi = lookup_ord(ok);
          if (oi == nullptr) {
            continue;
          }
          hit_rows.push_back(r);
          hit_oks.push_back(ok);
          hit_ois.push_back(oi);
        }
        if (hit_rows.empty()) {
          continue;
        }
        const bool gathered = hit_rows.size() * 4 <= nr &&
                              l_tlcs->TryGatherMmapFixedColumns(
                                  static_cast<uint32_t>(b), s2_cols, hit_rows,
                                  lines->GetSchema(), &blk_s2);
        if (!gathered &&
            !l_tlcs
                 ->DecodeBlockColumns(
                     static_cast<uint32_t>(b), s2_cols, lines->GetSchema(),
                     &blk_s2, /*materialize_dict_ints=*/true, &io_scratch,
                     /*allow_zero_copy_cache=*/true)
                 .ok()) {
          wr.monotonic = false;
          any_non_mono.store(true, std::memory_order_relaxed);
          return;
        }
        const auto& c_pr = blk_s2.Column(0);
        const auto& c_ds = blk_s2.Column(1);
        for (size_t i = 0; i < hit_rows.size(); ++i) {
          const uint32_t rr = gathered ? static_cast<uint32_t>(i) : hit_rows[i];
          const bool vn = (c_pr.has_null && c_pr.IsNull(rr)) ||
                          (c_ds.has_null && c_ds.IsNull(rr));
          const double vol = vn ? 0.0
                                : dbl_at_chunk(c_pr, rr, pr_dbl) *
                                      (1.0 - dbl_at_chunk(c_ds, rr, ds_dbl)) *
                                      static_cast<double>(hit_ois[i]->mult);
          emit_row(hit_oks[i], hit_ois[i], vn, vol);
        }
      }
    } else {
      Transaction::ScopedThreadStatementDeadline deadline_guard(deadline_ns);
      for (size_t b = b_begin; b < b_end; ++b) {
        if (any_non_mono.load(std::memory_order_relaxed) ||
            o_timed_out.load(std::memory_order_relaxed)) {
          return;
        }
        if (Transaction::CheckThreadStatementTimeout() != Status::kSuccess) {
          o_timed_out.store(true, std::memory_order_relaxed);
          return;
        }
        const LSTablePageBlock& blk = l_store->blocks[b];
        const uint32_t nr = blk.row_count;
        if (nr == 0) {
          continue;
        }
        const auto& c_sd = blk.columns[l_sd_slot];
        if (c_sd.has_min_max && c_sd.max_int < l_sd_lo) {
          continue;
        }
        const auto& c_ok = blk.columns[l_ok_slot];
        if (c_ok.has_min_max &&
            (c_ok.max_int < o_min || c_ok.min_int > o_max)) {
          continue;
        }
        const auto& c_pr = blk.columns[l_pr_slot];
        const auto& c_ds = blk.columns[l_ds_slot];
        for (uint32_t r = 0; r < nr; ++r) {
          if ((c_sd.has_null && c_sd.IsNull(r)) ||
              (c_ok.has_null && c_ok.IsNull(r))) {
            continue;
          }
          const int64_t ok = c_ok.IntAt(r);
          if (ok < prev_seen_ok) {
            wr.monotonic = false;
            any_non_mono.store(true, std::memory_order_relaxed);
            return;
          }
          prev_seen_ok = ok;
          if (c_sd.IntAt(r) < l_sd_lo) {
            continue;
          }
          const OrdInfo* oi = lookup_ord(ok);
          if (oi == nullptr) {
            continue;
          }
          const bool vn = (c_pr.has_null && c_pr.IsNull(r)) ||
                          (c_ds.has_null && c_ds.IsNull(r));
          const double vol = vn ? 0.0
                                : dbl_at(c_pr, r, pr_dbl) *
                                      (1.0 - dbl_at(c_ds, r, ds_dbl)) *
                                      static_cast<double>(oi->mult);
          emit_row(ok, oi, vn, vol);
        }
      }
    }
    if (have_cur) {
      if (!wr.has_first) {
        wr.first_run = cur;
        wr.has_first = true;
      } else {
        wr.last_run = cur;
        wr.has_last = true;
      }
    }
  };
  if (RunParallelTasks(lw, scan_l_runs) != Status::kSuccess) {
    return std::optional<Relation>{};
  }
  if (o_timed_out.load(std::memory_order_relaxed)) {
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
  }
  if (any_non_mono.load(std::memory_order_relaxed)) {
    // Non-contiguous l_orderkey: fall back cleanly to canonical executor.
    return std::optional<Relation>{};
  }

  // Step 4: Verify global monotonicity across worker boundaries and apply
  // `mergeBoundary` (`RevenueRuns_sound`) + merge Top-K heaps.
  std::vector<RunEntry> global_topk;
  global_topk.reserve(K + 1);
  bool has_pending = false;
  RunEntry pending;
  for (size_t w = 0; w < lw; ++w) {
    const WorkerRuns& wr = w_runs[w];
    if (!wr.has_first) {
      continue;
    }
    if (has_pending) {
      if (wr.first_run.ok < pending.ok) {
        return std::optional<Relation>{};
      }
      if (wr.first_run.ok == pending.ok) {
        pending.rev += wr.first_run.rev;
        pending.non_null += wr.first_run.non_null;
        if (wr.has_last) {
          push_topk(global_topk, pending);
          pending = wr.last_run;
        }
      } else {
        push_topk(global_topk, pending);
        if (wr.has_last) {
          push_topk(global_topk, wr.first_run);
          pending = wr.last_run;
        } else {
          pending = wr.first_run;
        }
      }
    } else {
      if (wr.has_last) {
        push_topk(global_topk, wr.first_run);
        pending = wr.last_run;
        has_pending = true;
      } else {
        pending = wr.first_run;
        has_pending = true;
      }
    }
    for (const RunEntry& e : wr.topk) {
      push_topk(global_topk, e);
    }
  }
  if (has_pending) {
    push_topk(global_topk, pending);
  }
  std::ranges::sort(global_topk, entry_better);

  Relation out = make_empty();
  out.rows.reserve(global_topk.size());
  for (const RunEntry& e : global_topk) {
    out.AddRow(Row({Value(e.ok), e.non_null > 0 ? Value(e.rev) : Value(),
                    Value::DateFromDays(e.orderdate),
                    e.shipprio_null ? Value() : Value(e.shipprio)}));
  }
  RETURN_IF_FAIL(out.GetStatus());
  return std::optional<Relation>(std::move(out));
}

}  // namespace

StatusOr<std::optional<Relation>> TryExecuteContiguousRevenueRuns(
    TransactionContext& context, const SelectStatement& statement,
    const CteMap& ctes) {
  ASSIGN_OR_RETURN(std::optional<RevenueQuery>, query,
                   MatchRevenueQuery(context, statement, ctes));
  if (!query) {
    return std::optional<Relation>{};
  }
  return query->Contiguous(context);
}

void PlanPartitionedRevenueTopN(TransactionContext& context,
                                const SelectStatement& statement,
                                PipelineGraph& graph) {
  auto query = MatchRevenueQuery(context, statement, {});
  if (!query.HasValue()) {
    return;
  }
  const auto& matched = query.Value();
  if (matched.has_value()) {
    matched->PlanPartitioned(context, graph);
  }
}

}  // namespace tinylamb::relational_detail
