/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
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
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/columnar_tlcs_fast_path.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/flat_int_key_map.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/relational_fast_paths.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/detail/window_eval.hpp"
#include "executor/relational_order_domain.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "table/lstable_bridge.hpp"
#include "table/table.hpp"
#include "table/tlcs_file.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb::relational_detail {

// Lean-backed (AnalyticalOperators/RevenueAggregatesAndJoinWitnesses.lean:
// LateSlack_sound, RetireWitness_sound) fast path for single-table grouped
// COUNT(*) with correlated EXISTS on a paired inequality `l_commitdate <
// l_receiptdate` (TPC-H Q4):
//   SELECT o_orderpriority, COUNT(*) FROM orders
//   WHERE o_orderdate >= lo AND o_orderdate < hi
//     AND EXISTS (SELECT * FROM lineitem
//                 WHERE l_orderkey = o_orderkey AND l_commitdate <
//                 l_receiptdate)
//   GROUP BY o_orderpriority [ORDER BY o_orderpriority]
StatusOr<std::optional<Relation>> TryExecuteRetireWitnessExists(
    TransactionContext& context, const SelectStatement& statement,
    const CteMap& ctes) {
  if (::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_RETIRE_WITNESS") !=
      nullptr) {
    return std::optional<Relation>{};
  }
  if (!statement.WithQueries().empty() || !statement.UnionAll().empty() ||
      statement.GetSetOperationTree() != nullptr || statement.Distinct() ||
      statement.Having() || statement.HasLimit() || statement.Offset() > 0 ||
      HasWindowFunctions(statement) || !statement.WhereClause() ||
      statement.Sources().size() != 1 || statement.GroupBy().size() != 1 ||
      statement.SelectList().size() != 2) {
    return std::optional<Relation>{};
  }
  const SelectSource& osrc = statement.Sources()[0];
  if (osrc.query != nullptr || osrc.unnest != nullptr || osrc.is_lateral ||
      osrc.sample.has_value() || !osrc.using_columns.empty() ||
      osrc.table.empty() || ctes.contains(AsciiToLower(osrc.table))) {
    return std::optional<Relation>{};
  }
  ASSIGN_OR_RETURN(std::shared_ptr<Table>, o_tbl, context.GetTable(osrc.table));
  if (!o_tbl) {
    return std::optional<Relation>{};
  }
  const Schema o_schema = o_tbl->GetSchema();
  const std::string o_alias =
      AsciiToLower(osrc.alias.empty() ? osrc.table : osrc.alias);
  const std::string o_tbl_lc = AsciiToLower(osrc.table);
  auto resolve_o = [&](const ColumnName& cn) -> std::optional<slot_t> {
    if (!cn.schema.empty()) {
      const std::string sc = AsciiToLower(cn.schema);
      if (sc != o_alias && sc != o_tbl_lc) {
        return std::nullopt;
      }
    }
    const std::string nm = AsciiToLower(cn.name);
    for (slot_t c = 0; c < o_schema.ColumnCount(); ++c) {
      if (AsciiToLower(o_schema.GetColumn(c).Name().name) == nm) {
        return c;
      }
    }
    return std::nullopt;
  };

  // Match GROUP BY[0] and SELECT[0] = prio_slot (kVarChar), SELECT[1] =
  // COUNT(*).
  if (!statement.GroupBy()[0] ||
      statement.GroupBy()[0]->Type() != TypeTag::kColumnValue ||
      !statement.SelectList()[0].expression ||
      statement.SelectList()[0].expression->Type() != TypeTag::kColumnValue ||
      !statement.SelectList()[1].expression ||
      statement.SelectList()[1].expression->Type() != TypeTag::kAggregateExp) {
    return std::optional<Relation>{};
  }
  auto gb_slot =
      resolve_o(statement.GroupBy()[0]->AsColumnValue().GetColumnName());
  auto sel0_slot = resolve_o(
      statement.SelectList()[0].expression->AsColumnValue().GetColumnName());
  if (!gb_slot || !sel0_slot || *gb_slot != *sel0_slot ||
      o_schema.GetColumn(*gb_slot).Type() != ValueType::kVarChar) {
    return std::optional<Relation>{};
  }
  const slot_t prio_slot = *gb_slot;
  const auto& cagg =
      statement.SelectList()[1].expression->AsAggregateExpression();
  if (cagg.GetType() != AggregationType::kCount || cagg.Distinct() ||
      cagg.WhereFilter() ||
      (cagg.Child() &&
       (cagg.Child()->Type() != TypeTag::kConstantValue ||
        cagg.Child()->AsConstantValue().GetValue().IsNull()) &&
       (cagg.Child()->Type() != TypeTag::kColumnValue ||
        cagg.Child()->AsColumnValue().GetColumnName().name != "*"))) {
    return std::optional<Relation>{};
  }

  // Check ORDER BY: empty or ORDER BY prio_slot [ASC|DESC] [NULLS FIRST|LAST].
  bool ord_desc = false;
  bool ord_nulls_first = true;
  if (!statement.OrderBy().empty()) {
    if (statement.OrderBy().size() != 1) {
      return std::optional<Relation>{};
    }
    const auto& ob = statement.OrderBy()[0];
    if (!ob.expression || ob.expression->Type() != TypeTag::kColumnValue) {
      return std::optional<Relation>{};
    }
    const auto& cn = ob.expression->AsColumnValue().GetColumnName();
    auto r = resolve_o(cn);
    const std::string p0 = ProjectionName(statement.SelectList()[0], 0);
    if ((!r || *r != prio_slot) && !IdentifierEquals(cn.name, p0)) {
      return std::optional<Relation>{};
    }
    ord_desc = !ob.ascending;
    ord_nulls_first = ob.nulls_first.value_or(ob.ascending);
  }

  // Parse WHERE conjuncts: date bounds on one outer DATE column + 1 EXISTS
  // subquery.
  std::optional<slot_t> date_slot;
  int64_t date_lo = std::numeric_limits<int64_t>::min();
  int64_t date_hi = std::numeric_limits<int64_t>::max();
  const SelectStatement* exists_sub = nullptr;

  auto eval_const_date = [&](const Expression& e) -> std::optional<int64_t> {
    if (!e) {
      return std::nullopt;
    }
    if (e->Type() == TypeTag::kConstantValue) {
      const Value& v = e->AsConstantValue().GetValue();
      if (!v.IsNull() && v.type == ValueType::kDate) {
        return v.value.int_value;
      }
      return std::nullopt;
    }
    // Support constant expressions like date_add(DATE '1997-06-01', INTERVAL 3
    // month).
    Row empty_row;
    Schema empty_schema;
    auto ev = e->TryEvaluate(empty_row, empty_schema);
    if (ev.HasValue() && !ev.Value().IsNull() &&
        ev.Value().type == ValueType::kDate) {
      return ev.Value().value.int_value;
    }
    return std::nullopt;
  };

  for (const Expression& conj : SplitConjuncts(statement.WhereClause())) {
    if (!conj) {
      return std::optional<Relation>{};
    }
    if (conj->Type() == TypeTag::kQueryExp) {
      const auto& qe = conj->AsQueryExpression();
      if (!qe.Exists() || qe.Negated() || !qe.Query() ||
          exists_sub != nullptr) {
        return std::optional<Relation>{};
      }
      exists_sub = qe.Query().get();
      continue;
    }
    if (conj->Type() != TypeTag::kBinaryExp) {
      return std::optional<Relation>{};
    }
    const auto& be = conj->AsBinaryExpression();
    auto try_bound = [&](const Expression& ce, const Expression& ve,
                         BinaryOperation op) -> bool {
      if (!ce || ce->Type() != TypeTag::kColumnValue) {
        return false;
      }
      auto sl = resolve_o(ce->AsColumnValue().GetColumnName());
      if (!sl || o_schema.GetColumn(*sl).Type() != ValueType::kDate) {
        return false;
      }
      auto dv = eval_const_date(ve);
      if (!dv) {
        return false;
      }
      if (date_slot && *date_slot != *sl) {
        return false;
      }
      date_slot = sl;
      switch (op) {
        case BinaryOperation::kGreaterThanEquals:
          date_lo = std::max(date_lo, *dv);
          return true;
        case BinaryOperation::kGreaterThan:
          date_lo = std::max(date_lo, *dv + 1);
          return true;
        case BinaryOperation::kLessThanEquals:
          date_hi = std::min(date_hi, *dv);
          return true;
        case BinaryOperation::kLessThan:
          date_hi = std::min(date_hi, *dv - 1);
          return true;
        case BinaryOperation::kEquals:
          date_lo = std::max(date_lo, *dv);
          date_hi = std::min(date_hi, *dv);
          return true;
        default:
          return false;
      }
    };
    auto flip = [](BinaryOperation op) -> BinaryOperation {
      switch (op) {
        case BinaryOperation::kLessThan:
          return BinaryOperation::kGreaterThan;
        case BinaryOperation::kLessThanEquals:
          return BinaryOperation::kGreaterThanEquals;
        case BinaryOperation::kGreaterThan:
          return BinaryOperation::kLessThan;
        case BinaryOperation::kGreaterThanEquals:
          return BinaryOperation::kLessThanEquals;
        default:
          return op;
      }
    };
    if (!try_bound(be.Left(), be.Right(), be.Op()) &&
        !try_bound(be.Right(), be.Left(), flip(be.Op()))) {
      return std::optional<Relation>{};
    }
  }
  if (exists_sub == nullptr || !date_slot) {
    return std::optional<Relation>{};
  }

  // Inspect EXISTS subquery: single base table `lineitem`, WHERE
  // `l_orderkey = o_orderkey AND l_commitdate < l_receiptdate`.
  if (!exists_sub->WithQueries().empty() || !exists_sub->UnionAll().empty() ||
      exists_sub->GetSetOperationTree() != nullptr ||
      !exists_sub->GroupBy().empty() || exists_sub->Having() ||
      !exists_sub->WhereClause() || exists_sub->Sources().size() != 1 ||
      exists_sub->HasLimit() || exists_sub->Offset() != 0 ||
      exists_sub->Qualify() || exists_sub->AsStruct() ||
      exists_sub->ForUpdate() || HasWindowFunctions(*exists_sub)) {
    return std::optional<Relation>{};
  }
  const SelectSource& lsrc = exists_sub->Sources()[0];
  if (lsrc.query != nullptr || lsrc.unnest != nullptr || lsrc.is_lateral ||
      lsrc.sample.has_value() || !lsrc.using_columns.empty() ||
      lsrc.table.empty() || ctes.contains(AsciiToLower(lsrc.table))) {
    return std::optional<Relation>{};
  }
  ASSIGN_OR_RETURN(std::shared_ptr<Table>, l_tbl, context.GetTable(lsrc.table));
  if (!l_tbl) {
    return std::optional<Relation>{};
  }
  const Schema l_schema = l_tbl->GetSchema();
  const std::string l_alias =
      AsciiToLower(lsrc.alias.empty() ? lsrc.table : lsrc.alias);
  const std::string l_tbl_lc = AsciiToLower(lsrc.table);
  auto resolve_l = [&](const ColumnName& cn) -> std::optional<slot_t> {
    if (!cn.schema.empty()) {
      const std::string sc = AsciiToLower(cn.schema);
      if (sc != l_alias && sc != l_tbl_lc) {
        return std::nullopt;
      }
    }
    const std::string nm = AsciiToLower(cn.name);
    for (slot_t c = 0; c < l_schema.ColumnCount(); ++c) {
      if (AsciiToLower(l_schema.GetColumn(c).Name().name) == nm) {
        return c;
      }
    }
    return std::nullopt;
  };

  std::optional<slot_t> o_key_slot;
  std::optional<slot_t> l_key_slot;
  std::optional<slot_t> l_lo_slot;  // l_commitdate (< l_hi_slot)
  std::optional<slot_t> l_hi_slot;  // l_receiptdate
  for (const Expression& conj : SplitConjuncts(exists_sub->WhereClause())) {
    if (!conj || conj->Type() != TypeTag::kBinaryExp) {
      return std::optional<Relation>{};
    }
    const auto& be = conj->AsBinaryExpression();
    if (!be.Left() || !be.Right() ||
        be.Left()->Type() != TypeTag::kColumnValue ||
        be.Right()->Type() != TypeTag::kColumnValue) {
      return std::optional<Relation>{};
    }
    const ColumnName& ln = be.Left()->AsColumnValue().GetColumnName();
    const ColumnName& rn = be.Right()->AsColumnValue().GetColumnName();
    if (be.Op() == BinaryOperation::kEquals && !o_key_slot) {
      auto lk = resolve_l(ln);
      auto ok = resolve_o(rn);
      if (!lk || !ok) {
        lk = resolve_l(rn);
        ok = resolve_o(ln);
      }
      if (!lk || !ok || l_schema.GetColumn(*lk).Type() != ValueType::kInt64 ||
          o_schema.GetColumn(*ok).Type() != ValueType::kInt64) {
        return std::optional<Relation>{};
      }
      l_key_slot = lk;
      o_key_slot = ok;
      continue;
    }
    if ((be.Op() == BinaryOperation::kLessThan ||
         be.Op() == BinaryOperation::kGreaterThan) &&
        !l_lo_slot) {
      auto c1 = resolve_l(ln);
      auto c2 = resolve_l(rn);
      if (!c1 || !c2) {
        return std::optional<Relation>{};
      }
      const ValueType t1 = l_schema.GetColumn(*c1).Type();
      const ValueType t2 = l_schema.GetColumn(*c2).Type();
      if ((t1 != ValueType::kDate && t1 != ValueType::kInt64) || t1 != t2) {
        return std::optional<Relation>{};
      }
      if (be.Op() == BinaryOperation::kLessThan) {
        l_lo_slot = c1;
        l_hi_slot = c2;
      } else {
        l_lo_slot = c2;
        l_hi_slot = c1;
      }
      continue;
    }
    return std::optional<Relation>{};
  }
  if (!o_key_slot || !l_key_slot || !l_lo_slot || !l_hi_slot) {
    return std::optional<Relation>{};
  }

  auto make_empty = [&]() -> Relation {
    Relation out(context.execution_runtime());
    out.schema =
        Schema("", {Column(ProjectionName(statement.SelectList()[0], 0),
                           ValueType::kVarChar),
                    Column(ProjectionName(statement.SelectList()[1], 1),
                           ValueType::kInt64)});
    return out;
  };

  // Step 1: Parallel scan of orders with o_orderdate zone-map pruning.
  // Prefer direct TLCS block streaming when orders is not already resident.
  std::vector<slot_t> ocols{*o_key_slot, *date_slot, prio_slot};
  std::ranges::sort(ocols);
  ocols.erase(std::ranges::unique(ocols).begin(), ocols.end());
  std::shared_ptr<const TlcsFile> o_tlcs =
      ResolveCleanBackingTlcs(*o_tbl, context);
  std::shared_ptr<const LSTableStore> o_store =
      o_tlcs ? o_tlcs->ResidentStore() : nullptr;
  const bool o_use_tlcs =
      (o_tlcs != nullptr && o_store == nullptr && o_tlcs->BlockCount() > 0);
  if (!o_use_tlcs && !o_store) {
    o_store = GetOrBuildLSTableStore(context.txn_, *o_tbl, true, &ocols, false);
  }
  if (!o_use_tlcs &&
      (!o_store || !o_store->HasColumn(*o_key_slot) ||
       !o_store->HasColumn(*date_slot) || !o_store->HasColumn(prio_slot))) {
    return std::optional<Relation>{};
  }
  struct QualOrder {
    int64_t key{0};
    uint32_t bi{0};  // block index (o_store) or worker-local prio id (o_tlcs)
    uint32_t ri{0};
  };
  constexpr uint32_t kNullPrioId = std::numeric_limits<uint32_t>::max();
  const size_t o_blocks =
      o_use_tlcs ? o_tlcs->BlockCount() : o_store->blocks.size();
  const size_t o_workers = std::max<size_t>(1, ParallelWorkerCount(o_blocks));
  std::vector<std::vector<QualOrder>> w_orders(o_workers);
  std::vector<std::vector<std::string>> w_prio_dict(o_workers);
  std::atomic<bool> o_decode_failed{false};
  std::atomic<bool> o_timed_out{false};
  const int64_t o_deadline_ns = Transaction::ThreadStatementDeadlineNs();
  auto scan_o = [&](size_t w) {
    Transaction::ScopedThreadStatementDeadline deadline_guard(o_deadline_ns);
    auto& out = w_orders[w];
    if (o_use_tlcs) {
      const std::array<slot_t, 3> o_cols{*o_key_slot, *date_slot, prio_slot};
      std::vector<uint8_t> io_scratch;
      TlcsFile::DecodedBlock blk;
      std::unordered_map<std::string, uint32_t> prio_to_id;
      auto& dict = w_prio_dict[w];
      for (size_t b = w; b < o_blocks; b += o_workers) {
        if (o_decode_failed.load(std::memory_order_relaxed) ||
            o_timed_out.load(std::memory_order_relaxed)) {
          return;
        }
        if (Transaction::CheckThreadStatementTimeout() != Status::kSuccess) {
          o_timed_out.store(true, std::memory_order_relaxed);
          return;
        }
        int64_t dt_min = 0;
        int64_t dt_max = 0;
        if (o_tlcs->BlockIntBounds(static_cast<uint32_t>(b), *date_slot,
                                   &dt_min, &dt_max) &&
            (dt_max < date_lo || dt_min > date_hi)) {
          continue;
        }
        if (!o_tlcs
                 ->DecodeBlockColumns(
                     static_cast<uint32_t>(b), o_cols, o_schema, &blk,
                     /*materialize_dict_ints=*/true, &io_scratch)
                 .ok()) {
          o_decode_failed.store(true, std::memory_order_relaxed);
          return;
        }
        const uint32_t nr = blk.row_count;
        if (nr == 0) {
          continue;
        }
        const auto& c_ok = blk.columns[0];
        const auto& c_dt = blk.columns[1];
        const auto& c_pr = blk.columns[2];
        for (uint32_t r = 0; r < nr; ++r) {
          if ((c_dt.has_null && c_dt.IsNull(r)) ||
              (c_ok.has_null && c_ok.IsNull(r))) {
            continue;
          }
          const int64_t dt = c_dt.int_cells[r];
          if (dt < date_lo || dt > date_hi) {
            continue;
          }
          uint32_t pid = kNullPrioId;
          if (!(c_pr.has_null && c_pr.IsNull(r))) {
            std::string sv(c_pr.VarcharAt(r));
            auto [it, ins] = prio_to_id.emplace(
                std::move(sv), static_cast<uint32_t>(dict.size()));
            if (ins) {
              dict.push_back(it->first);
            }
            pid = it->second;
          }
          out.push_back(
              QualOrder{.key = c_ok.int_cells[r], .bi = pid, .ri = 0});
        }
      }
      return;
    }
    for (size_t b = w; b < o_blocks; b += o_workers) {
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
      const auto& c_dt = blk.columns[*date_slot];
      if (c_dt.has_min_max &&
          (c_dt.max_int < date_lo || c_dt.min_int > date_hi)) {
        continue;
      }
      const auto& c_ok = blk.columns[*o_key_slot];
      for (uint32_t r = 0; r < nr; ++r) {
        if ((c_dt.has_null && c_dt.IsNull(r)) ||
            (c_ok.has_null && c_ok.IsNull(r))) {
          continue;
        }
        const int64_t dt = c_dt.IntAt(r);
        if (dt < date_lo || dt > date_hi) {
          continue;
        }
        out.push_back(QualOrder{
            .key = c_ok.IntAt(r), .bi = static_cast<uint32_t>(b), .ri = r});
      }
    }
  };
  if (RunParallelTasks(o_workers, scan_o) != Status::kSuccess ||
      o_decode_failed.load(std::memory_order_relaxed)) {
    return std::optional<Relation>{};
  }
  if (o_timed_out.load(std::memory_order_relaxed)) {
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
  }
  size_t tot_o = 0;
  int64_t ok_min = std::numeric_limits<int64_t>::max();
  int64_t ok_max = std::numeric_limits<int64_t>::min();
  for (const auto& v : w_orders) {
    tot_o += v.size();
    for (const QualOrder& q : v) {
      ok_min = std::min(ok_min, q.key);
      ok_max = std::max(ok_max, q.key);
    }
  }
  if (tot_o == 0) {
    return std::optional<Relation>(make_empty());
  }

  // Build compact strided bit-packed demand set `pending_bits` + `retired_bits`
  // instead of falling back to FlatIntKeyMap on wide strided key domains such
  // as SF=30 TPC-H `o_orderkey` (180M raw span, stride 4 -> 45M slots = 5.6 MB)
  // (Lean proofs: RetireWitness_sound,
  // SF30ScalingAndJoinCliffs::StridedDenseBitsetSound).
  const uint64_t ok_diff =
      static_cast<uint64_t>(ok_max) - static_cast<uint64_t>(ok_min);
  uint64_t ok_stride = 0;
  for (const auto& v : w_orders) {
    for (const QualOrder& q : v) {
      const uint64_t d =
          static_cast<uint64_t>(q.key) - static_cast<uint64_t>(ok_min);
      if (d != 0) {
        ok_stride = ok_stride == 0 ? d : std::gcd(ok_stride, d);
        if (ok_stride == 1) {
          break;
        }
      }
    }
    if (ok_stride == 1) {
      break;
    }
  }
  if (ok_stride == 0) {
    ok_stride = 1;
  }
  const bool stride_pow2 = (ok_stride & (ok_stride - 1)) == 0;
  const unsigned stride_shift =
      stride_pow2 ? static_cast<unsigned>(std::countr_zero(ok_stride)) : 0U;
  const uint64_t stride_mask = ok_stride - 1ULL;
  const uint64_t ok_scaled_diff = ok_diff / ok_stride;
  const bool use_bitset = (ok_scaled_diff < 1024000000ULL);
  const uint64_t ok_span = use_bitset ? (ok_scaled_diff + 1ULL) : 0ULL;
  auto key_to_slot = [&](int64_t key, size_t* out_slot) noexcept -> bool {
    const uint64_t d =
        static_cast<uint64_t>(key) - static_cast<uint64_t>(ok_min);
    if (ok_stride == 1) {
      *out_slot = static_cast<size_t>(d);
      return true;
    }
    if (stride_pow2) {
      if ((d & stride_mask) != 0) {
        return false;
      }
      *out_slot = static_cast<size_t>(d >> stride_shift);
      return true;
    }
    if ((d % ok_stride) != 0) {
      return false;
    }
    *out_slot = static_cast<size_t>(d / ok_stride);
    return true;
  };
  std::vector<uint64_t> pending_bits;
  std::vector<std::atomic<uint64_t>> retired_bits;
  FlatIntKeyMap<uint8_t> pending_map;
  if (use_bitset) {
    const auto nwords = static_cast<size_t>((ok_span + 63) >> 6);
    pending_bits.assign(nwords, 0);
    retired_bits = std::vector<std::atomic<uint64_t>>(nwords);
    for (auto& a : retired_bits) {
      a.store(0, std::memory_order_relaxed);
    }
    for (const auto& v : w_orders) {
      for (const QualOrder& q : v) {
        size_t off = 0;
        key_to_slot(q.key, &off);
        pending_bits[off >> 6] |= (uint64_t{1} << (off & 63));
      }
    }
  } else {
    pending_map.Reserve(tot_o);
    for (const auto& v : w_orders) {
      for (const QualOrder& q : v) {
        bool emp = false;
        uint8_t* sl = pending_map.TryEmplace(q.key, &emp);
        *sl = 1;
      }
    }
  }

  // Step 2: Parallel scan of lineitem with l_orderkey zone-map pruning.
  // Retire each pending key on its first late line (`l_lo < l_hi`,
  // LateSlack_sound + RetireWitness_sound). Prefer 2-stage TLCS streaming
  // when lineitem is not already resident in RAM.
  std::vector<slot_t> lcols{*l_key_slot, *l_lo_slot, *l_hi_slot};
  std::ranges::sort(lcols);
  lcols.erase(std::ranges::unique(lcols).begin(), lcols.end());
  std::shared_ptr<const TlcsFile> l_tlcs =
      ResolveCleanBackingTlcs(*l_tbl, context);
  std::shared_ptr<const LSTableStore> l_store =
      l_tlcs ? l_tlcs->ResidentStore() : nullptr;
  const bool l_use_tlcs =
      (l_tlcs != nullptr && l_store == nullptr && l_tlcs->BlockCount() > 0);
  if (!l_use_tlcs && !l_store) {
    l_store = GetOrBuildLSTableStore(context.txn_, *l_tbl, true, &lcols, false);
  }
  if (!l_use_tlcs &&
      (!l_store || !l_store->HasColumn(*l_key_slot) ||
       !l_store->HasColumn(*l_lo_slot) || !l_store->HasColumn(*l_hi_slot))) {
    return std::optional<Relation>{};
  }
  const size_t l_blocks =
      l_use_tlcs ? l_tlcs->BlockCount() : l_store->blocks.size();
  const size_t l_workers = std::max<size_t>(1, ParallelWorkerCount(l_blocks));
  std::vector<std::vector<int64_t>> w_retired(l_workers);
  std::atomic<bool> l_decode_failed{false};
  std::atomic<bool> l_timed_out{false};
  const int64_t l_deadline_ns = Transaction::ThreadStatementDeadlineNs();
  auto scan_l = [&](size_t w) {
    Transaction::ScopedThreadStatementDeadline deadline_guard(l_deadline_ns);
    auto& retired = w_retired[w];
    if (l_use_tlcs) {
      const std::array<slot_t, 1> s1_cols{*l_key_slot};
      const std::array<slot_t, 2> s2_cols{*l_lo_slot, *l_hi_slot};
      std::vector<uint8_t> io_scratch;
      TlcsFile::DecodedBlock blk_s1;
      TlcsFile::DecodedBlock blk_s2;
      std::vector<uint32_t> hit_rows;
      std::vector<int64_t> hit_keys;
      for (size_t b = w; b < l_blocks; b += l_workers) {
        if (l_decode_failed.load(std::memory_order_relaxed) ||
            l_timed_out.load(std::memory_order_relaxed)) {
          return;
        }
        if (Transaction::CheckThreadStatementTimeout() != Status::kSuccess) {
          l_timed_out.store(true, std::memory_order_relaxed);
          return;
        }
        int64_t b_min = 0;
        int64_t b_max = 0;
        if (l_tlcs->BlockIntBounds(static_cast<uint32_t>(b), *l_key_slot,
                                   &b_min, &b_max) &&
            (b_max < ok_min || b_min > ok_max)) {
          continue;
        }
        if (!l_tlcs
                 ->DecodeBlockColumns(
                     static_cast<uint32_t>(b), s1_cols, l_schema, &blk_s1,
                     /*materialize_dict_ints=*/true, &io_scratch)
                 .ok()) {
          l_decode_failed.store(true, std::memory_order_relaxed);
          return;
        }
        const uint32_t nr = blk_s1.row_count;
        if (nr == 0) {
          continue;
        }
        const auto& c_ok = blk_s1.columns[0];
        hit_rows.clear();
        hit_keys.clear();
        for (uint32_t r = 0; r < nr; ++r) {
          if (c_ok.has_null && c_ok.IsNull(r)) {
            continue;
          }
          const int64_t k = c_ok.int_cells[r];
          if (k < ok_min || k > ok_max) {
            continue;
          }
          if (use_bitset) {
            size_t off = 0;
            if (!key_to_slot(k, &off)) {
              continue;
            }
            const size_t wi = off >> 6;
            const uint64_t mask = uint64_t{1} << (off & 63);
            if ((pending_bits[wi] & mask) == 0 ||
                (retired_bits[wi].load(std::memory_order_relaxed) & mask) !=
                    0) {
              continue;
            }
          } else if (pending_map.Find(k) == nullptr) {
            continue;
          }
          hit_rows.push_back(r);
          hit_keys.push_back(k);
        }
        if (hit_rows.empty()) {
          continue;
        }
        const bool gathered =
            hit_rows.size() * 4 <= nr &&
            l_tlcs->TryGatherMmapFixedColumns(static_cast<uint32_t>(b), s2_cols,
                                              hit_rows, l_schema, &blk_s2);
        if (!gathered &&
            !l_tlcs
                 ->DecodeBlockColumns(
                     static_cast<uint32_t>(b), s2_cols, l_schema, &blk_s2,
                     /*materialize_dict_ints=*/true, &io_scratch)
                 .ok()) {
          l_decode_failed.store(true, std::memory_order_relaxed);
          return;
        }
        const auto& c_lo = blk_s2.columns[0];
        const auto& c_hi = blk_s2.columns[1];
        for (size_t i = 0; i < hit_rows.size(); ++i) {
          const uint32_t rr = gathered ? static_cast<uint32_t>(i) : hit_rows[i];
          if ((c_lo.has_null && c_lo.IsNull(rr)) ||
              (c_hi.has_null && c_hi.IsNull(rr))) {
            continue;
          }
          if (c_lo.int_cells[rr] >= c_hi.int_cells[rr]) {
            continue;
          }
          const int64_t k = hit_keys[i];
          if (use_bitset) {
            size_t off = 0;
            key_to_slot(k, &off);
            const size_t wi = off >> 6;
            const uint64_t mask = uint64_t{1} << (off & 63);
            if ((retired_bits[wi].load(std::memory_order_relaxed) & mask) ==
                0) {
              retired_bits[wi].fetch_or(mask, std::memory_order_relaxed);
            }
          } else {
            retired.push_back(k);
          }
        }
      }
      return;
    }
    for (size_t b = w; b < l_blocks; b += l_workers) {
      if (l_timed_out.load(std::memory_order_relaxed)) {
        return;
      }
      if (Transaction::CheckThreadStatementTimeout() != Status::kSuccess) {
        l_timed_out.store(true, std::memory_order_relaxed);
        return;
      }
      const LSTablePageBlock& blk = l_store->blocks[b];
      const uint32_t nr = blk.row_count;
      if (nr == 0) {
        continue;
      }
      const auto& c_ok = blk.columns[*l_key_slot];
      if (c_ok.has_min_max &&
          (c_ok.max_int < ok_min || c_ok.min_int > ok_max)) {
        continue;
      }
      const auto& c_lo = blk.columns[*l_lo_slot];
      const auto& c_hi = blk.columns[*l_hi_slot];
      for (uint32_t r = 0; r < nr; ++r) {
        if ((c_ok.has_null && c_ok.IsNull(r)) ||
            (c_lo.has_null && c_lo.IsNull(r)) ||
            (c_hi.has_null && c_hi.IsNull(r))) {
          continue;
        }
        const int64_t k = c_ok.IntAt(r);
        if (k < ok_min || k > ok_max) {
          continue;
        }
        if (use_bitset) {
          size_t off = 0;
          if (!key_to_slot(k, &off)) {
            continue;
          }
          const size_t wi = off >> 6;
          const uint64_t mask = uint64_t{1} << (off & 63);
          if ((pending_bits[wi] & mask) == 0 ||
              (retired_bits[wi].load(std::memory_order_relaxed) & mask) != 0) {
            continue;
          }
          if (c_lo.IntAt(r) >= c_hi.IntAt(r)) {
            continue;
          }
          retired_bits[wi].fetch_or(mask, std::memory_order_relaxed);
        } else {
          if (pending_map.Find(k) == nullptr) {
            continue;
          }
          if (c_lo.IntAt(r) >= c_hi.IntAt(r)) {
            continue;
          }
          retired.push_back(k);
        }
      }
    }
  };
  if (RunParallelTasks(l_workers, scan_l) != Status::kSuccess ||
      l_decode_failed.load(std::memory_order_relaxed)) {
    return std::optional<Relation>{};
  }
  if (l_timed_out.load(std::memory_order_relaxed)) {
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
  }
  if (!use_bitset) {
    for (const auto& v : w_retired) {
      for (int64_t k : v) {
        if (const uint8_t* p = pending_map.Find(k)) {
          *const_cast<uint8_t*>(p) = 2;
        }
      }
    }
  }

  // Step 3: Tally full outer multiplicities in parallel across o_workers
  // (decoding o_orderpriority ONLY for retired orders!).
  std::vector<std::unordered_map<std::string, int64_t>> w_prio_counts(
      o_workers);
  std::vector<int64_t> w_null_cnt(o_workers, 0);
  auto tally_o = [&](size_t w) {
    auto& local = w_prio_counts[w];
    int64_t lnull = 0;
    for (const QualOrder& q : w_orders[w]) {
      bool is_retired = false;
      if (use_bitset) {
        size_t off = 0;
        key_to_slot(q.key, &off);
        is_retired = (retired_bits[off >> 6].load(std::memory_order_relaxed) &
                      (uint64_t{1} << (off & 63))) != 0;
      } else {
        const uint8_t* p = pending_map.Find(q.key);
        is_retired = (p != nullptr && *p == 2);
      }
      if (!is_retired) {
        continue;
      }
      if (o_use_tlcs) {
        if (q.bi == kNullPrioId) {
          ++lnull;
        } else {
          ++local[w_prio_dict[w][q.bi]];
        }
        continue;
      }
      const auto& c_pr = o_store->blocks[q.bi].columns[prio_slot];
      if (c_pr.has_null && c_pr.IsNull(q.ri)) {
        ++lnull;
      } else {
        const std::string_view sv = c_pr.VarcharAt(q.ri);
        auto it = local.find(std::string(sv));
        if (it == local.end()) {
          local.emplace(std::string(sv), 1);
        } else {
          ++it->second;
        }
      }
    }
    w_null_cnt[w] = lnull;
  };
  if (RunParallelTasks(o_workers, tally_o) != Status::kSuccess) {
    return std::optional<Relation>{};
  }
  std::unordered_map<std::string, int64_t> prio_counts;
  int64_t null_prio_cnt = 0;
  for (size_t w = 0; w < o_workers; ++w) {
    null_prio_cnt += w_null_cnt[w];
    for (const auto& [k, cnt] : w_prio_counts[w]) {
      prio_counts[k] += cnt;
    }
  }

  std::vector<std::pair<Value, int64_t>> out_pairs;
  out_pairs.reserve(prio_counts.size() + (null_prio_cnt > 0 ? 1 : 0));
  if (null_prio_cnt > 0) {
    out_pairs.emplace_back(Value(), null_prio_cnt);
  }
  for (auto& [k, cnt] : prio_counts) {
    out_pairs.emplace_back(Value(std::string(k)), cnt);
  }
  std::ranges::sort(out_pairs, [&](const auto& a, const auto& b) {
    if (a.first.IsNull() != b.first.IsNull()) {
      return ord_nulls_first ? a.first.IsNull() : !a.first.IsNull();
    }
    if (a.first.IsNull()) {
      return false;
    }
    return ord_desc
               ? (a.first.value.varchar_value > b.first.value.varchar_value)
               : (a.first.value.varchar_value < b.first.value.varchar_value);
  });
  Relation out = make_empty();
  out.rows.reserve(out_pairs.size());
  for (auto& [pv, cnt] : out_pairs) {
    out.AddRow(Row({std::move(pv), Value(cnt)}));
  }
  RETURN_IF_FAIL(out.GetStatus());
  return std::optional<Relation>(std::move(out));
}

// Lean-backed (AnalyticalOperators/RevenueAggregatesAndJoinWitnesses.lean:
// RebucketOrders_sound) fast path for LEFT OUTER JOIN order-count distribution
// histograms (TPC-H Q13):
//   SELECT c_count, COUNT(*) AS custdist
//   FROM (SELECT c_custkey, COUNT(o_orderkey) AS c_count
//         FROM customer LEFT OUTER JOIN orders
//           ON c_custkey = o_custkey AND o_comment NOT LIKE '%pat1%pat2%'
//         GROUP BY c_custkey) c_orders
//   GROUP BY c_count ORDER BY custdist DESC, c_count DESC
StatusOr<std::optional<Relation>> TryExecuteRebucketLeftJoinHist(
    TransactionContext& context, const SelectStatement& statement,
    const CteMap& ctes) {
  if (::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_REBUCKET_ORDERS") !=
      nullptr) {
    return std::optional<Relation>{};
  }
  if (!statement.WithQueries().empty() || !statement.UnionAll().empty() ||
      statement.GetSetOperationTree() != nullptr || statement.WhereClause() ||
      statement.Having() || statement.Distinct() || statement.HasDistinctOn() ||
      statement.HasLimit() || statement.Offset() > 0 ||
      HasWindowFunctions(statement) || statement.Sources().size() != 1 ||
      statement.GroupBy().size() != 1 || statement.SelectList().size() != 2) {
    return std::optional<Relation>{};
  }
  const SelectSource& outer_src = statement.Sources()[0];
  if (!outer_src.query || outer_src.unnest || outer_src.is_lateral ||
      outer_src.sample.has_value() || !outer_src.using_columns.empty()) {
    return std::optional<Relation>{};
  }
  // Outer SELECT must be (c_count, COUNT(*)) GROUP BY c_count.
  if (!statement.GroupBy()[0] ||
      statement.GroupBy()[0]->Type() != TypeTag::kColumnValue ||
      !statement.SelectList()[0].expression ||
      statement.SelectList()[0].expression->Type() != TypeTag::kColumnValue ||
      !statement.SelectList()[1].expression ||
      statement.SelectList()[1].expression->Type() != TypeTag::kAggregateExp) {
    return std::optional<Relation>{};
  }
  const std::string outer_cnt_col =
      statement.GroupBy()[0]->AsColumnValue().GetColumnName().name;
  if (!IdentifierEquals(statement.SelectList()[0]
                            .expression->AsColumnValue()
                            .GetColumnName()
                            .name,
                        outer_cnt_col)) {
    return std::optional<Relation>{};
  }
  const auto& outer_agg =
      statement.SelectList()[1].expression->AsAggregateExpression();
  if (outer_agg.GetType() != AggregationType::kCount || outer_agg.Distinct() ||
      outer_agg.WhereFilter() ||
      (outer_agg.Child() &&
       (outer_agg.Child()->Type() != TypeTag::kConstantValue ||
        outer_agg.Child()->AsConstantValue().GetValue().IsNull()) &&
       (outer_agg.Child()->Type() != TypeTag::kColumnValue ||
        outer_agg.Child()->AsColumnValue().GetColumnName().name != "*"))) {
    return std::optional<Relation>{};
  }

  // Inner derived query: customer LEFT OUTER JOIN orders ON ... GROUP BY
  // c_custkey.
  const SelectStatement& inner = *outer_src.query;
  if (!inner.WithQueries().empty() || !inner.UnionAll().empty() ||
      inner.GetSetOperationTree() != nullptr || inner.WhereClause() ||
      inner.Having() || inner.Distinct() || inner.HasLimit() ||
      inner.Offset() != 0 || HasWindowFunctions(inner) ||
      inner.Sources().size() != 2 || inner.GroupBy().size() != 1 ||
      inner.SelectList().size() != 2) {
    return std::optional<Relation>{};
  }
  const SelectSource& csrc = inner.Sources()[0];
  const SelectSource& osrc = inner.Sources()[1];
  if (csrc.query || osrc.query || csrc.unnest || osrc.unnest ||
      csrc.is_lateral || osrc.is_lateral || csrc.table.empty() ||
      osrc.table.empty() || ctes.contains(AsciiToLower(csrc.table)) ||
      ctes.contains(AsciiToLower(osrc.table)) ||
      osrc.join_type != JoinType::kLeft || !osrc.join_condition) {
    return std::optional<Relation>{};
  }
  ASSIGN_OR_RETURN(std::shared_ptr<Table>, c_tbl, context.GetTable(csrc.table));
  ASSIGN_OR_RETURN(std::shared_ptr<Table>, o_tbl, context.GetTable(osrc.table));
  if (!c_tbl || !o_tbl) {
    return std::optional<Relation>{};
  }
  const Schema c_schema = c_tbl->GetSchema();
  const Schema o_schema = o_tbl->GetSchema();
  const std::string c_alias =
      AsciiToLower(csrc.alias.empty() ? csrc.table : csrc.alias);
  const std::string o_alias =
      AsciiToLower(osrc.alias.empty() ? osrc.table : osrc.alias);
  const std::string c_tbl_lc = AsciiToLower(csrc.table);
  const std::string o_tbl_lc = AsciiToLower(osrc.table);

  auto resolve_in =
      [&](const ColumnName& cn) -> std::optional<std::pair<size_t, slot_t>> {
    const std::string wn = AsciiToLower(cn.name);
    const std::string ws = AsciiToLower(cn.schema);
    std::optional<std::pair<size_t, slot_t>> found;
    auto scan_sc = [&](size_t idx, const Schema& sc, const std::string& al,
                       const std::string& tn) -> bool {
      if (!ws.empty() && al != ws && tn != ws) {
        return true;
      }
      for (slot_t c = 0; c < sc.ColumnCount(); ++c) {
        if (AsciiToLower(sc.GetColumn(c).Name().name) == wn) {
          if (found.has_value()) {
            return false;
          }
          found = {idx, c};
        }
      }
      return true;
    };
    if (!scan_sc(0, c_schema, c_alias, c_tbl_lc) ||
        !scan_sc(1, o_schema, o_alias, o_tbl_lc)) {
      return std::nullopt;
    }
    return found;
  };

  // Check inner GROUP BY[0] = c_custkey (kInt64) and inner SELECT has
  // COUNT(o_orderkey) aliased to outer_cnt_col.
  if (!inner.GroupBy()[0] ||
      inner.GroupBy()[0]->Type() != TypeTag::kColumnValue) {
    return std::optional<Relation>{};
  }
  auto gb_r = resolve_in(inner.GroupBy()[0]->AsColumnValue().GetColumnName());
  if (!gb_r || gb_r->first != 0 ||
      c_schema.GetColumn(gb_r->second).Type() != ValueType::kInt64) {
    return std::optional<Relation>{};
  }
  const slot_t c_pk_slot = gb_r->second;

  std::optional<slot_t> o_cnt_slot;
  for (size_t k = 0; k < 2; ++k) {
    const NamedExpression& ne = inner.SelectList()[k];
    if (!ne.expression) {
      return std::optional<Relation>{};
    }
    if (IdentifierEquals(ProjectionName(ne, k), outer_cnt_col)) {
      if (ne.expression->Type() != TypeTag::kAggregateExp) {
        return std::optional<Relation>{};
      }
      const auto& a = ne.expression->AsAggregateExpression();
      if (a.GetType() != AggregationType::kCount || a.Distinct() ||
          a.WhereFilter() || !a.Child() ||
          a.Child()->Type() != TypeTag::kColumnValue) {
        return std::optional<Relation>{};
      }
      auto cr = resolve_in(a.Child()->AsColumnValue().GetColumnName());
      if (!cr || cr->first != 1) {
        return std::optional<Relation>{};
      }
      o_cnt_slot = cr->second;
    }
  }
  if (!o_cnt_slot) {
    return std::optional<Relation>{};
  }

  // Parse LEFT JOIN ON conjuncts: `c_custkey = o_custkey` + optional
  // `o_comment NOT LIKE '%p1%p2%'` (or `NOT (o_comment LIKE '...')`).
  std::optional<slot_t> o_fk_slot;
  std::optional<slot_t> o_cmt_slot;
  std::vector<std::string> not_like_parts;
  for (const Expression& conj : SplitConjuncts(osrc.join_condition)) {
    if (!conj) {
      return std::optional<Relation>{};
    }
    if (conj->Type() == TypeTag::kBinaryExp &&
        conj->AsBinaryExpression().Op() == BinaryOperation::kEquals &&
        conj->AsBinaryExpression().Left()->Type() == TypeTag::kColumnValue &&
        conj->AsBinaryExpression().Right()->Type() == TypeTag::kColumnValue &&
        !o_fk_slot) {
      auto l = resolve_in(
          conj->AsBinaryExpression().Left()->AsColumnValue().GetColumnName());
      auto r = resolve_in(
          conj->AsBinaryExpression().Right()->AsColumnValue().GetColumnName());
      if (!l || !r) {
        return std::optional<Relation>{};
      }
      if (r->first == 0) {
        std::swap(l, r);
      }
      if (l->first != 0 || l->second != c_pk_slot || r->first != 1 ||
          o_schema.GetColumn(r->second).Type() != ValueType::kInt64) {
        return std::optional<Relation>{};
      }
      o_fk_slot = r->second;
      continue;
    }
    // Match `col NOT LIKE '%a%b%'` or `NOT (col LIKE '%a%b%')`.
    const Expression* like_node = nullptr;
    if (conj->Type() == TypeTag::kBinaryExp &&
        conj->AsBinaryExpression().Op() == BinaryOperation::kNotLike) {
      like_node = &conj;
    } else if (conj->Type() == TypeTag::kUnaryExp &&
               conj->AsUnaryExpression().Op() == UnaryOperation::kNot &&
               conj->AsUnaryExpression().Child() &&
               conj->AsUnaryExpression().Child()->Type() ==
                   TypeTag::kBinaryExp &&
               conj->AsUnaryExpression().Child()->AsBinaryExpression().Op() ==
                   BinaryOperation::kLike) {
      like_node = &conj->AsUnaryExpression().Child();
    }
    if (like_node != nullptr && !o_cmt_slot) {
      const auto& be = (*like_node)->AsBinaryExpression();
      if (be.Left()->Type() != TypeTag::kColumnValue ||
          be.Right()->Type() != TypeTag::kConstantValue) {
        return std::optional<Relation>{};
      }
      auto cr = resolve_in(be.Left()->AsColumnValue().GetColumnName());
      const Value& pv = be.Right()->AsConstantValue().GetValue();
      if (!cr || cr->first != 1 ||
          o_schema.GetColumn(cr->second).Type() != ValueType::kVarChar ||
          pv.IsNull() || pv.type != ValueType::kVarChar) {
        return std::optional<Relation>{};
      }
      const std::string_view pat = pv.value.varchar_value;
      if (pat.size() < 2 || pat.front() != '%' || pat.back() != '%' ||
          pat.find('_') != std::string_view::npos ||
          pat.find('\\') != std::string_view::npos) {
        return std::optional<Relation>{};
      }
      // Split pat on '%' into non-empty literal segments (e.g.
      // "%special%requests%" -> {"special", "requests"}).
      size_t pos = 0;
      while (pos < pat.size()) {
        size_t next = pat.find('%', pos);
        if (next == std::string_view::npos) {
          next = pat.size();
        }
        if (next > pos) {
          not_like_parts.emplace_back(pat.substr(pos, next - pos));
        }
        pos = next + 1;
      }
      if (not_like_parts.empty() || not_like_parts.size() > 3) {
        return std::optional<Relation>{};
      }
      o_cmt_slot = cr->second;
      continue;
    }
    return std::optional<Relation>{};
  }
  if (!o_fk_slot) {
    return std::optional<Relation>{};
  }

  // Check ORDER BY: empty or (custdist DESC/ASC, c_count DESC/ASC).
  struct OrdTerm {
    size_t col{0};  // 0: c_count, 1: custdist
    bool asc{true};
  };
  std::vector<OrdTerm> ord_terms;
  const std::string p0 = ProjectionName(statement.SelectList()[0], 0);
  const std::string p1 = ProjectionName(statement.SelectList()[1], 1);
  for (const auto& ob : statement.OrderBy()) {
    if (!ob.expression || ob.expression->Type() != TypeTag::kColumnValue) {
      return std::optional<Relation>{};
    }
    const std::string nm = ob.expression->AsColumnValue().GetColumnName().name;
    if (IdentifierEquals(nm, p0)) {
      ord_terms.push_back(OrdTerm{.col = 0, .asc = ob.ascending});
    } else if (IdentifierEquals(nm, p1)) {
      ord_terms.push_back(OrdTerm{.col = 1, .asc = ob.ascending});
    } else {
      return std::optional<Relation>{};
    }
  }

  // Step 1: Load customer keys into a dense presence/multiplicity array.
  std::vector<slot_t> ccols{c_pk_slot};
  auto c_store =
      GetOrBuildLSTableStore(context.txn_, *c_tbl, true, &ccols, false);
  if (!c_store || !c_store->HasColumn(c_pk_slot)) {
    return std::optional<Relation>{};
  }
  int64_t c_min = std::numeric_limits<int64_t>::max();
  int64_t c_max = std::numeric_limits<int64_t>::min();
  bool has_null_cust = false;
  for (const LSTablePageBlock& blk : c_store->blocks) {
    if (blk.row_count == 0) {
      continue;
    }
    const auto& c_pk = blk.columns[c_pk_slot];
    if (c_pk.has_null) {
      has_null_cust = true;
    }
    if (!c_pk.has_min_max) {
      return std::optional<Relation>{};
    }
    c_min = std::min(c_min, c_pk.min_int);
    c_max = std::max(c_max, c_pk.max_int);
  }
  const uint64_t c_diff =
      static_cast<uint64_t>(c_max) - static_cast<uint64_t>(c_min);
  if (has_null_cust || c_min > c_max || c_diff >= 20000000ULL) {
    return std::optional<Relation>{};
  }
  const size_t span = static_cast<size_t>(c_diff) + 1;
  std::vector<uint8_t> cust_present(span, 0);
  // Note: GROUP BY c_custkey collapses duplicate c_custkey rows into 1 group
  // (with COUNT(o_orderkey) multiplied by customer multiplicity if duplicated).
  // Require unique c_custkey for exact COUNT(o_orderkey); fall back on
  // duplicate c_custkey.
  std::vector<std::atomic<uint8_t>> seen_c(span);
  for (auto& a : seen_c) {
    a.store(0, std::memory_order_relaxed);
  }
  std::atomic<bool> dup_c{false};
  std::atomic<bool> c_timed_out{false};
  const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
  const size_t cb = c_store->blocks.size();
  const size_t cw = std::max<size_t>(1, ParallelWorkerCount(cb));
  auto scan_c = [&](size_t w) {
    Transaction::ScopedThreadStatementDeadline deadline_guard(deadline_ns);
    for (size_t b = w; b < cb; b += cw) {
      if (dup_c.load(std::memory_order_relaxed) ||
          c_timed_out.load(std::memory_order_relaxed)) {
        return;
      }
      if (Transaction::CheckThreadStatementTimeout() != Status::kSuccess) {
        c_timed_out.store(true, std::memory_order_relaxed);
        return;
      }
      const LSTablePageBlock& blk = c_store->blocks[b];
      const auto& c_pk = blk.columns[c_pk_slot];
      for (uint32_t r = 0; r < blk.row_count; ++r) {
        const auto off =
            static_cast<size_t>(static_cast<uint64_t>(c_pk.IntAt(r)) -
                                static_cast<uint64_t>(c_min));
        if (seen_c[off].exchange(1, std::memory_order_relaxed) != 0) {
          dup_c.store(true, std::memory_order_relaxed);
          return;
        }
        cust_present[off] = 1;
      }
    }
  };
  if (RunParallelTasks(cw, scan_c) != Status::kSuccess ||
      dup_c.load(std::memory_order_relaxed)) {
    return std::optional<Relation>{};
  }
  if (c_timed_out.load(std::memory_order_relaxed)) {
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
  }

  // Step 2: Parallel scan of orders counting qualifying non-excluded orders per
  // customer (RebucketOrders_sound).
  std::vector<slot_t> ocols{*o_fk_slot, *o_cnt_slot};
  if (o_cmt_slot) {
    ocols.push_back(*o_cmt_slot);
  }
  std::ranges::sort(ocols);
  ocols.erase(std::ranges::unique(ocols).begin(), ocols.end());
  auto o_store =
      GetOrBuildLSTableStore(context.txn_, *o_tbl, true, &ocols, false);
  if (!o_store || !o_store->HasColumn(*o_fk_slot) ||
      !o_store->HasColumn(*o_cnt_slot) ||
      (o_cmt_slot && !o_store->HasColumn(*o_cmt_slot))) {
    return std::optional<Relation>{};
  }
  std::vector<std::atomic<uint32_t>> ord_cnt(span);
  for (auto& a : ord_cnt) {
    a.store(0, std::memory_order_relaxed);
  }
  auto matches_like = [&](std::string_view sv) noexcept -> bool {
    size_t pos = 0;
    for (const std::string& seg : not_like_parts) {
      const size_t found = sv.find(seg, pos);
      if (found == std::string_view::npos) {
        return false;
      }
      pos = found + seg.size();
    }
    return true;
  };
  const size_t ob = o_store->blocks.size();
  const size_t ow = std::max<size_t>(1, ParallelWorkerCount(ob));
  std::atomic<bool> o_timed_out{false};
  auto scan_o = [&](size_t w) {
    Transaction::ScopedThreadStatementDeadline deadline_guard(deadline_ns);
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
      const auto& c_fk = blk.columns[*o_fk_slot];
      if (c_fk.has_min_max && (c_fk.max_int < c_min || c_fk.min_int > c_max)) {
        continue;
      }
      const auto& c_ok = blk.columns[*o_cnt_slot];
      const LSTableColumnBlock* c_cm =
          o_cmt_slot ? &blk.columns[*o_cmt_slot] : nullptr;
      for (uint32_t r = 0; r < nr; ++r) {
        if ((c_fk.has_null && c_fk.IsNull(r)) ||
            (c_ok.has_null && c_ok.IsNull(r))) {
          continue;
        }
        const int64_t ck = c_fk.IntAt(r);
        if (ck < c_min || ck > c_max) {
          continue;
        }
        const auto off = static_cast<size_t>(ck - c_min);
        if (cust_present[off] == 0) {
          continue;
        }
        if (c_cm != nullptr) {
          if (c_cm->has_null && c_cm->IsNull(r)) {
            continue;
          }
          if (matches_like(c_cm->VarcharAt(r))) {
            continue;
          }
        }
        ord_cnt[off].fetch_add(1U, std::memory_order_relaxed);
      }
    }
  };
  if (RunParallelTasks(ow, scan_o) != Status::kSuccess) {
    return std::optional<Relation>{};
  }
  if (o_timed_out.load(std::memory_order_relaxed)) {
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
  }

  // Step 3: Build bucket histogram (preserving c_count == 0 customers).
  std::unordered_map<int64_t, int64_t> hist;
  for (size_t i = 0; i < span; ++i) {
    if (cust_present[i] != 0) {
      ++hist[static_cast<int64_t>(ord_cnt[i].load(std::memory_order_relaxed))];
    }
  }
  std::vector<std::pair<int64_t, int64_t>> out_rows(hist.begin(), hist.end());
  if (!ord_terms.empty()) {
    std::ranges::sort(out_rows, [&](const auto& a, const auto& b) {
      for (const OrdTerm& t : ord_terms) {
        const int64_t va = (t.col == 0) ? a.first : a.second;
        const int64_t vb = (t.col == 0) ? b.first : b.second;
        if (va != vb) {
          return t.asc ? (va < vb) : (va > vb);
        }
      }
      return false;
    });
  }
  Relation out(context.execution_runtime());
  out.schema = Schema(
      "", {Column(p0, ValueType::kInt64), Column(p1, ValueType::kInt64)});
  out.rows.reserve(out_rows.size());
  for (const auto& [cnt, dist] : out_rows) {
    out.AddRow(Row({Value(cnt), Value(dist)}));
  }
  RETURN_IF_FAIL(out.GetStatus());
  return std::optional<Relation>(std::move(out));
}

// Single-pass contiguous-run fast path for distinct-witness pair count queries
// (TPC-H Q21):
//   SELECT s_name, COUNT(*) AS numwait
//   FROM supplier, lineitem l1, orders, nation,
//        (SELECT l_orderkey FROM lineitem GROUP BY l_orderkey
//         HAVING COUNT(DISTINCT l_suppkey) > 1) multi,
//        (SELECT l_orderkey FROM lineitem WHERE l_receiptdate > l_commitdate
//         GROUP BY l_orderkey HAVING COUNT(DISTINCT l_suppkey) = 1) only_late
//   WHERE s_suppkey = l1.l_suppkey AND o_orderkey = l1.l_orderkey
//     AND l1.l_orderkey = multi.l_orderkey
//     AND l1.l_orderkey = only_late.l_orderkey
//     AND o_orderstatus = 'F' AND l1.l_receiptdate > l1.l_commitdate
//     AND s_nationkey = n_nationkey AND n_name = 'PERU'
//   GROUP BY s_name ORDER BY numwait DESC, s_name LIMIT 100
//
// Accepts both raw `COUNT(DISTINCT v) > 1 / = 1` and the rewritten
// `MIN(v) < MAX(v) / MIN(v) = MAX(v)` HAVING forms. Scans `lineitem` ONCE in
// parallel contiguous slices (exploiting l_orderkey monotonicity + Strided
// Dense Bitset on qualifying orders + exact cross-worker boundary merge).
StatusOr<std::optional<Relation>> TryExecuteDistinctWitnessPairCount(
    TransactionContext& context, const SelectStatement& statement,
    const CteMap& ctes) {
  if (::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_DISTINCT_WITNESS_PAIR") !=
      nullptr) {
    return std::optional<Relation>{};
  }
  if (!statement.WithQueries().empty() || !statement.UnionAll().empty() ||
      statement.GetSetOperationTree() != nullptr || statement.Distinct() ||
      statement.HasDistinctOn() || statement.Having() || statement.WithTies() ||
      HasWindowFunctions(statement) || !statement.WhereClause() ||
      statement.Sources().size() != 6 || statement.GroupBy().size() != 1 ||
      statement.SelectList().size() != 2) {
    return std::optional<Relation>{};
  }
  const auto& sources = statement.Sources();
  std::vector<size_t> base_indices;
  std::vector<size_t> derived_indices;
  for (size_t i = 0; i < 6; ++i) {
    const SelectSource& s = sources[i];
    if (s.unnest != nullptr || s.is_lateral || s.sample.has_value() ||
        !s.using_columns.empty() ||
        (i > 0 && s.join_type != JoinType::kInner &&
         s.join_type != JoinType::kCross)) {
      return std::optional<Relation>{};
    }
    if (s.query != nullptr) {
      derived_indices.push_back(i);
    } else if (!s.table.empty() && !ctes.contains(AsciiToLower(s.table))) {
      base_indices.push_back(i);
    } else {
      return std::optional<Relation>{};
    }
  }
  if (base_indices.size() != 4 || derived_indices.size() != 2) {
    return std::optional<Relation>{};
  }

  // Match SELECT[0] = col (== GROUP BY[0]) and SELECT[1] = COUNT(*).
  if (!statement.GroupBy()[0] ||
      statement.GroupBy()[0]->Type() != TypeTag::kColumnValue ||
      !statement.SelectList()[0].expression ||
      statement.SelectList()[0].expression->Type() != TypeTag::kColumnValue ||
      !statement.SelectList()[1].expression ||
      statement.SelectList()[1].expression->Type() != TypeTag::kAggregateExp) {
    return std::optional<Relation>{};
  }
  const auto& cnt_agg =
      statement.SelectList()[1].expression->AsAggregateExpression();
  if (cnt_agg.GetType() != AggregationType::kCount || cnt_agg.Distinct() ||
      cnt_agg.WhereFilter() ||
      (cnt_agg.Child() &&
       (cnt_agg.Child()->Type() != TypeTag::kConstantValue ||
        cnt_agg.Child()->AsConstantValue().GetValue().IsNull()) &&
       (cnt_agg.Child()->Type() != TypeTag::kColumnValue ||
        cnt_agg.Child()->AsColumnValue().GetColumnName().name != "*"))) {
    return std::optional<Relation>{};
  }

  // Parse the two derived tables (d_multi and d_only) over the same fact table.
  struct DerivedMatch {
    size_t src_idx{0};
    std::string alias_lc;
    std::string out_col_lc;
    std::string fact_table_lc;
    slot_t k_slot{0};
    slot_t v_slot{0};
    bool is_multi{false};  // true: >1, false: =1
    bool has_late_pred{false};
    slot_t f_lo_slot{0};
    slot_t f_hi_slot{0};
  };
  auto is_int_or_date = [](ValueType t) {
    return t == ValueType::kInt64 || t == ValueType::kDate;
  };
  auto parse_derived =
      [&](size_t idx) -> StatusOr<std::optional<DerivedMatch>> {
    const SelectSource& src = sources[idx];
    const SelectStatement& q = *src.query;
    if (!q.WithQueries().empty() || !q.UnionAll().empty() ||
        q.GetSetOperationTree() != nullptr || q.Distinct() ||
        q.HasDistinctOn() || q.HasLimit() || q.Offset() > 0 || !q.Having() ||
        HasWindowFunctions(q) || q.Sources().size() != 1 ||
        q.GroupBy().size() != 1 || q.SelectList().size() != 1) {
      return std::optional<DerivedMatch>{};
    }
    const SelectSource& fsrc = q.Sources()[0];
    if (fsrc.query != nullptr || fsrc.unnest != nullptr || fsrc.is_lateral ||
        fsrc.sample.has_value() || !fsrc.using_columns.empty() ||
        fsrc.table.empty() || ctes.contains(AsciiToLower(fsrc.table))) {
      return std::optional<DerivedMatch>{};
    }
    ASSIGN_OR_RETURN(std::shared_ptr<Table>, ftbl,
                     context.GetTable(fsrc.table));
    if (!ftbl) {
      return std::optional<DerivedMatch>{};
    }
    const Schema fschema = ftbl->GetSchema();
    const std::string falias =
        AsciiToLower(fsrc.alias.empty() ? fsrc.table : fsrc.alias);
    const std::string ftbl_lc = AsciiToLower(fsrc.table);
    auto resolve_f = [&](const ColumnName& cn) -> std::optional<slot_t> {
      if (!cn.schema.empty()) {
        const std::string sc = AsciiToLower(cn.schema);
        if (sc != falias && sc != ftbl_lc) {
          return std::nullopt;
        }
      }
      const std::string nm = AsciiToLower(cn.name);
      for (slot_t c = 0; c < fschema.ColumnCount(); ++c) {
        if (AsciiToLower(fschema.GetColumn(c).Name().name) == nm) {
          return c;
        }
      }
      return std::nullopt;
    };
    if (!q.GroupBy()[0] || q.GroupBy()[0]->Type() != TypeTag::kColumnValue ||
        !q.SelectList()[0].expression ||
        q.SelectList()[0].expression->Type() != TypeTag::kColumnValue) {
      return std::optional<DerivedMatch>{};
    }
    auto gb_k = resolve_f(q.GroupBy()[0]->AsColumnValue().GetColumnName());
    auto sel_k = resolve_f(
        q.SelectList()[0].expression->AsColumnValue().GetColumnName());
    if (!gb_k || !sel_k || *gb_k != *sel_k ||
        fschema.GetColumn(*gb_k).Type() != ValueType::kInt64) {
      return std::optional<DerivedMatch>{};
    }

    // Match HAVING: COUNT(DISTINCT v) > 1 / >= 2 / = 1 OR MIN(v) < MAX(v) / =.
    if (q.Having()->Type() != TypeTag::kBinaryExp) {
      return std::optional<DerivedMatch>{};
    }
    const auto& hb = q.Having()->AsBinaryExpression();
    std::optional<slot_t> v_slot;
    std::optional<bool> is_multi;
    auto extract_count_dist =
        [&](const Expression& e) -> std::optional<slot_t> {
      if (!e || e->Type() != TypeTag::kAggregateExp) {
        return std::nullopt;
      }
      const auto& a = e->AsAggregateExpression();
      if (a.GetType() != AggregationType::kCount || !a.Distinct() ||
          a.WhereFilter() || !a.Child() ||
          a.Child()->Type() != TypeTag::kColumnValue) {
        return std::nullopt;
      }
      return resolve_f(a.Child()->AsColumnValue().GetColumnName());
    };
    auto extract_minmax = [&](const Expression& e,
                              AggregationType want) -> std::optional<slot_t> {
      if (!e || e->Type() != TypeTag::kAggregateExp) {
        return std::nullopt;
      }
      const auto& a = e->AsAggregateExpression();
      if (a.GetType() != want || a.WhereFilter() || !a.Child() ||
          a.Child()->Type() != TypeTag::kColumnValue) {
        return std::nullopt;
      }
      return resolve_f(a.Child()->AsColumnValue().GetColumnName());
    };
    if (auto cd = extract_count_dist(hb.Left());
        cd && hb.Right() && hb.Right()->Type() == TypeTag::kConstantValue) {
      const Value& cv = hb.Right()->AsConstantValue().GetValue();
      if (!cv.IsNull() && cv.type == ValueType::kInt64) {
        const int64_t n = cv.value.int_value;
        if ((hb.Op() == BinaryOperation::kGreaterThan && n == 1) ||
            (hb.Op() == BinaryOperation::kGreaterThanEquals && n == 2)) {
          v_slot = cd;
          is_multi = true;
        } else if (hb.Op() == BinaryOperation::kEquals && n == 1) {
          v_slot = cd;
          is_multi = false;
        }
      }
    } else if (auto cd_r = extract_count_dist(hb.Right());
               cd_r && hb.Left() &&
               hb.Left()->Type() == TypeTag::kConstantValue) {
      const Value& cv = hb.Left()->AsConstantValue().GetValue();
      if (!cv.IsNull() && cv.type == ValueType::kInt64) {
        const int64_t n = cv.value.int_value;
        if ((hb.Op() == BinaryOperation::kLessThan && n == 1) ||
            (hb.Op() == BinaryOperation::kLessThanEquals && n == 2)) {
          v_slot = cd_r;
          is_multi = true;
        } else if (hb.Op() == BinaryOperation::kEquals && n == 1) {
          v_slot = cd_r;
          is_multi = false;
        }
      }
    } else {
      auto lmin = extract_minmax(hb.Left(), AggregationType::kMin);
      auto rmax = extract_minmax(hb.Right(), AggregationType::kMax);
      auto lmax = extract_minmax(hb.Left(), AggregationType::kMax);
      auto rmin = extract_minmax(hb.Right(), AggregationType::kMin);
      if (lmin && rmax && *lmin == *rmax) {
        if (hb.Op() == BinaryOperation::kLessThan) {
          v_slot = lmin;
          is_multi = true;
        } else if (hb.Op() == BinaryOperation::kEquals) {
          v_slot = lmin;
          is_multi = false;
        }
      } else if (lmax && rmin && *lmax == *rmin) {
        if (hb.Op() == BinaryOperation::kGreaterThan) {
          v_slot = lmax;
          is_multi = true;
        } else if (hb.Op() == BinaryOperation::kEquals) {
          v_slot = lmax;
          is_multi = false;
        }
      }
    }
    if (!v_slot || !is_multi ||
        fschema.GetColumn(*v_slot).Type() != ValueType::kInt64) {
      return std::optional<DerivedMatch>{};
    }

    DerivedMatch dm;
    dm.src_idx = idx;
    dm.alias_lc = AsciiToLower(src.alias);
    dm.out_col_lc = AsciiToLower(ProjectionName(q.SelectList()[0], 0));
    dm.fact_table_lc = ftbl_lc;
    dm.k_slot = *gb_k;
    dm.v_slot = *v_slot;
    dm.is_multi = *is_multi;

    if (q.WhereClause()) {
      if (q.WhereClause()->Type() != TypeTag::kBinaryExp) {
        return std::optional<DerivedMatch>{};
      }
      const auto& wb = q.WhereClause()->AsBinaryExpression();
      if (!wb.Left() || !wb.Right() ||
          wb.Left()->Type() != TypeTag::kColumnValue ||
          wb.Right()->Type() != TypeTag::kColumnValue) {
        return std::optional<DerivedMatch>{};
      }
      auto wl = resolve_f(wb.Left()->AsColumnValue().GetColumnName());
      auto wr = resolve_f(wb.Right()->AsColumnValue().GetColumnName());
      if (!wl || !wr || !is_int_or_date(fschema.GetColumn(*wl).Type()) ||
          !is_int_or_date(fschema.GetColumn(*wr).Type())) {
        return std::optional<DerivedMatch>{};
      }
      if (wb.Op() == BinaryOperation::kGreaterThan) {
        dm.has_late_pred = true;
        dm.f_hi_slot = *wl;
        dm.f_lo_slot = *wr;
      } else if (wb.Op() == BinaryOperation::kLessThan) {
        dm.has_late_pred = true;
        dm.f_lo_slot = *wl;
        dm.f_hi_slot = *wr;
      } else {
        return std::optional<DerivedMatch>{};
      }
    }
    return std::optional<DerivedMatch>(std::move(dm));
  };

  ASSIGN_OR_RETURN(std::optional<DerivedMatch>, dm0,
                   parse_derived(derived_indices[0]));
  ASSIGN_OR_RETURN(std::optional<DerivedMatch>, dm1,
                   parse_derived(derived_indices[1]));
  if (!dm0 || !dm1) {
    return std::optional<Relation>{};
  }
  const DerivedMatch* d_multi = nullptr;
  const DerivedMatch* d_only = nullptr;
  if (dm0->is_multi && !dm0->has_late_pred && !dm1->is_multi &&
      dm1->has_late_pred) {
    d_multi = &(*dm0);
    d_only = &(*dm1);
  } else if (dm1->is_multi && !dm1->has_late_pred && !dm0->is_multi &&
             dm0->has_late_pred) {
    d_multi = &(*dm1);
    d_only = &(*dm0);
  } else {
    return std::optional<Relation>{};
  }
  if (d_multi->fact_table_lc != d_only->fact_table_lc ||
      d_multi->k_slot != d_only->k_slot || d_multi->v_slot != d_only->v_slot) {
    return std::optional<Relation>{};
  }
  const slot_t f_k_slot = d_multi->k_slot;
  const slot_t f_v_slot = d_multi->v_slot;
  const slot_t f_lo_slot = d_only->f_lo_slot;
  const slot_t f_hi_slot = d_only->f_hi_slot;

  // Load the 4 base tables and resolve outer column references across all 6
  // sources.
  std::vector<std::shared_ptr<Table>> base_tables(6);
  std::vector<Schema> base_schemas(6);
  std::vector<std::string> src_aliases(6);
  for (size_t i = 0; i < 6; ++i) {
    src_aliases[i] = AsciiToLower(sources[i].alias.empty() ? sources[i].table
                                                           : sources[i].alias);
  }
  for (size_t bi : base_indices) {
    ASSIGN_OR_RETURN(std::shared_ptr<Table>, tbl,
                     context.GetTable(sources[bi].table));
    if (!tbl) {
      return std::optional<Relation>{};
    }
    base_tables[bi] = std::move(tbl);
    base_schemas[bi] = base_tables[bi]->GetSchema();
  }
  auto resolve_outer =
      [&](const ColumnName& cn) -> std::optional<std::pair<size_t, slot_t>> {
    const std::string wn = AsciiToLower(cn.name);
    const std::string ws = AsciiToLower(cn.schema);
    std::optional<std::pair<size_t, slot_t>> found;
    for (size_t i = 0; i < 6; ++i) {
      if (!ws.empty() && src_aliases[i] != ws &&
          (sources[i].query != nullptr ||
           AsciiToLower(sources[i].table) != ws)) {
        continue;
      }
      if (sources[i].query != nullptr) {
        const DerivedMatch* dm = (i == d_multi->src_idx) ? d_multi : d_only;
        if (wn == dm->out_col_lc) {
          if (found.has_value()) {
            return std::nullopt;
          }
          found = {i, slot_t{0}};
        }
      } else {
        for (slot_t c = 0; c < base_schemas[i].ColumnCount(); ++c) {
          if (AsciiToLower(base_schemas[i].GetColumn(c).Name().name) == wn) {
            if (found.has_value()) {
              return std::nullopt;
            }
            found = {i, c};
          }
        }
      }
    }
    return found;
  };

  // Resolve GROUP BY / SELECT[0] -> S_idx and s_name_slot.
  auto gb_ref =
      resolve_outer(statement.GroupBy()[0]->AsColumnValue().GetColumnName());
  auto sel0_ref = resolve_outer(
      statement.SelectList()[0].expression->AsColumnValue().GetColumnName());
  if (!gb_ref || !sel0_ref || *gb_ref != *sel0_ref ||
      sources[gb_ref->first].query != nullptr ||
      base_schemas[gb_ref->first].GetColumn(gb_ref->second).Type() !=
          ValueType::kVarChar) {
    return std::optional<Relation>{};
  }
  const size_t s_idx = gb_ref->first;
  const slot_t s_name_slot = gb_ref->second;

  // Flatten outer WHERE + join conditions into AND conjuncts.
  std::vector<Expression> conjs;
  auto push_and = [&](const Expression& root) {
    if (!root) {
      return;
    }
    std::vector<Expression> st{root};
    while (!st.empty()) {
      Expression cur = std::move(st.back());
      st.pop_back();
      if (cur && cur->Type() == TypeTag::kBinaryExp &&
          cur->AsBinaryExpression().Op() == BinaryOperation::kAnd) {
        st.push_back(cur->AsBinaryExpression().Right());
        st.push_back(cur->AsBinaryExpression().Left());
      } else if (cur) {
        conjs.push_back(std::move(cur));
      }
    }
  };
  push_and(statement.WhereClause());
  for (const auto& src : sources) {
    push_and(src.join_condition);
  }

  // Classify every conjunct:
  //   - col = col equi-joins
  //   - col = string_const filters
  //   - col > col (or col < col) late predicate on F
  struct JoinEdge {
    size_t a_src{0};
    slot_t a_slot{0};
    size_t b_src{0};
    slot_t b_slot{0};
  };
  struct EqConstFilter {
    size_t src{0};
    slot_t slot{0};
    std::string val;
  };
  std::vector<JoinEdge> edges;
  std::vector<EqConstFilter> const_filters;
  std::optional<size_t> f_idx;
  bool seen_outer_late = false;
  for (const Expression& c : conjs) {
    if (!c || c->Type() != TypeTag::kBinaryExp) {
      return std::optional<Relation>{};
    }
    const auto& be = c->AsBinaryExpression();
    if (!be.Left() || !be.Right()) {
      return std::optional<Relation>{};
    }
    if (be.Op() == BinaryOperation::kEquals) {
      if (be.Left()->Type() == TypeTag::kColumnValue &&
          be.Right()->Type() == TypeTag::kColumnValue) {
        auto lr = resolve_outer(be.Left()->AsColumnValue().GetColumnName());
        auto rr = resolve_outer(be.Right()->AsColumnValue().GetColumnName());
        if (!lr || !rr || lr->first == rr->first) {
          return std::optional<Relation>{};
        }
        edges.push_back(JoinEdge{.a_src = lr->first,
                                 .a_slot = lr->second,
                                 .b_src = rr->first,
                                 .b_slot = rr->second});
        continue;
      }
      if ((be.Left()->Type() == TypeTag::kColumnValue &&
           be.Right()->Type() == TypeTag::kConstantValue) ||
          (be.Right()->Type() == TypeTag::kColumnValue &&
           be.Left()->Type() == TypeTag::kConstantValue)) {
        const bool lhs_col = be.Left()->Type() == TypeTag::kColumnValue;
        auto cr = resolve_outer((lhs_col ? be.Left() : be.Right())
                                    ->AsColumnValue()
                                    .GetColumnName());
        const Value& cv =
            (lhs_col ? be.Right() : be.Left())->AsConstantValue().GetValue();
        if (!cr || sources[cr->first].query != nullptr || cv.IsNull() ||
            cv.type != ValueType::kVarChar ||
            base_schemas[cr->first].GetColumn(cr->second).Type() !=
                ValueType::kVarChar) {
          return std::optional<Relation>{};
        }
        const_filters.push_back(
            EqConstFilter{.src = cr->first,
                          .slot = cr->second,
                          .val = std::string(cv.value.varchar_value)});
        continue;
      }
      return std::optional<Relation>{};
    }
    if ((be.Op() == BinaryOperation::kGreaterThan ||
         be.Op() == BinaryOperation::kLessThan) &&
        be.Left()->Type() == TypeTag::kColumnValue &&
        be.Right()->Type() == TypeTag::kColumnValue) {
      auto lr = resolve_outer(be.Left()->AsColumnValue().GetColumnName());
      auto rr = resolve_outer(be.Right()->AsColumnValue().GetColumnName());
      if (!lr || !rr || lr->first != rr->first ||
          sources[lr->first].query != nullptr ||
          AsciiToLower(sources[lr->first].table) != d_multi->fact_table_lc) {
        return std::optional<Relation>{};
      }
      const slot_t hi =
          (be.Op() == BinaryOperation::kGreaterThan) ? lr->second : rr->second;
      const slot_t lo =
          (be.Op() == BinaryOperation::kGreaterThan) ? rr->second : lr->second;
      if (hi != f_hi_slot || lo != f_lo_slot) {
        return std::optional<Relation>{};
      }
      f_idx = lr->first;
      seen_outer_late = true;
      continue;
    }
    return std::optional<Relation>{};
  }
  if (!seen_outer_late || !f_idx || *f_idx == s_idx) {
    return std::optional<Relation>{};
  }

  // Verify the 5 join edges:
  //   F.k = d_multi.0, F.k = d_only.0, F.k = O.o_pk, F.v = S.s_pk, S.s_fk =
  //   N.n_pk
  // (also allow d_multi/d_only to join via O.o_pk transitively).
  std::optional<slot_t> s_pk_slot;
  std::optional<size_t> o_idx;
  std::optional<slot_t> o_pk_slot;
  std::optional<size_t> n_idx;
  std::optional<slot_t> s_fk_slot;
  std::optional<slot_t> n_pk_slot;
  bool linked_multi = false;
  bool linked_only = false;

  // First pass: identify S.s_pk, O.o_pk, N.n_pk from base-to-base edges.
  for (const JoinEdge& e : edges) {
    if (sources[e.a_src].query != nullptr ||
        sources[e.b_src].query != nullptr) {
      continue;
    }
    auto match_pair = [&](size_t s1, slot_t c1, size_t s2, slot_t c2) -> bool {
      if (s1 == *f_idx && c1 == f_v_slot && s2 == s_idx) {
        if (s_pk_slot && *s_pk_slot != c2) {
          return false;
        }
        s_pk_slot = c2;
        return true;
      }
      if (s1 == *f_idx && c1 == f_k_slot && s2 != s_idx && s2 != *f_idx) {
        if (o_idx && (*o_idx != s2 || *o_pk_slot != c2)) {
          return false;
        }
        o_idx = s2;
        o_pk_slot = c2;
        return true;
      }
      if (s1 == s_idx && s2 != *f_idx && s2 != s_idx) {
        if (n_idx && (*n_idx != s2 || *s_fk_slot != c1 || *n_pk_slot != c2)) {
          return false;
        }
        n_idx = s2;
        s_fk_slot = c1;
        n_pk_slot = c2;
        return true;
      }
      return false;
    };
    if (!match_pair(e.a_src, e.a_slot, e.b_src, e.b_slot) &&
        !match_pair(e.b_src, e.b_slot, e.a_src, e.a_slot)) {
      return std::optional<Relation>{};
    }
  }
  if (!s_pk_slot || !o_idx || !o_pk_slot || !n_idx || !s_fk_slot ||
      !n_pk_slot || *o_idx == *n_idx) {
    return std::optional<Relation>{};
  }
  if (base_schemas[s_idx].GetColumn(*s_pk_slot).Type() != ValueType::kInt64 ||
      base_schemas[s_idx].GetColumn(*s_fk_slot).Type() != ValueType::kInt64 ||
      base_schemas[*o_idx].GetColumn(*o_pk_slot).Type() != ValueType::kInt64 ||
      base_schemas[*n_idx].GetColumn(*n_pk_slot).Type() != ValueType::kInt64) {
    return std::optional<Relation>{};
  }

  // Second pass: verify derived-table edges link d_multi and d_only to the
  // {F.k_slot, O.o_pk_slot} equivalence class.
  for (const JoinEdge& e : edges) {
    if (sources[e.a_src].query == nullptr &&
        sources[e.b_src].query == nullptr) {
      continue;
    }
    auto check_der = [&](size_t d_src, size_t other_src,
                         slot_t other_slot) -> bool {
      const bool on_k = (other_src == *f_idx && other_slot == f_k_slot) ||
                        (other_src == *o_idx && other_slot == *o_pk_slot);
      if (!on_k) {
        return false;
      }
      if (d_src == d_multi->src_idx) {
        linked_multi = true;
        return true;
      }
      if (d_src == d_only->src_idx) {
        linked_only = true;
        return true;
      }
      return false;
    };
    if (!check_der(e.a_src, e.b_src, e.b_slot) &&
        !check_der(e.b_src, e.a_src, e.a_slot)) {
      return std::optional<Relation>{};
    }
  }
  if (!linked_multi || !linked_only) {
    return std::optional<Relation>{};
  }

  // Match the two constant filters: one on O, one on N.
  std::optional<slot_t> o_stat_slot;
  std::string o_stat_val;
  std::optional<slot_t> n_filt_slot;
  std::string n_filt_val;
  for (const EqConstFilter& cf : const_filters) {
    if (cf.src == *o_idx && !o_stat_slot) {
      o_stat_slot = cf.slot;
      o_stat_val = cf.val;
    } else if (cf.src == *n_idx && !n_filt_slot) {
      n_filt_slot = cf.slot;
      n_filt_val = cf.val;
    } else {
      return std::optional<Relation>{};
    }
  }
  if (!o_stat_slot || !n_filt_slot) {
    return std::optional<Relation>{};
  }

  // Parse ORDER BY terms (supports column names, aliases, and 1-based
  // ordinals).
  struct OrdTerm {
    size_t col{0};  // 0: s_name, 1: numwait
    bool asc{true};
    bool nulls_first{false};
  };
  std::vector<OrdTerm> ord_terms;
  const std::string p0 = ProjectionName(statement.SelectList()[0], 0);
  const std::string p1 = ProjectionName(statement.SelectList()[1], 1);
  const std::string s_name_col =
      base_schemas[s_idx].GetColumn(s_name_slot).Name().name;
  for (const auto& ob : statement.OrderBy()) {
    if (!ob.expression) {
      return std::optional<Relation>{};
    }
    const bool nf = ob.nulls_first.has_value() ? *ob.nulls_first : ob.ascending;
    if (ob.expression->Type() == TypeTag::kColumnValue) {
      const std::string nm =
          ob.expression->AsColumnValue().GetColumnName().name;
      if (IdentifierEquals(nm, p0) || IdentifierEquals(nm, s_name_col)) {
        ord_terms.push_back(
            OrdTerm{.col = 0, .asc = ob.ascending, .nulls_first = nf});
      } else if (IdentifierEquals(nm, p1)) {
        ord_terms.push_back(
            OrdTerm{.col = 1, .asc = ob.ascending, .nulls_first = nf});
      } else {
        return std::optional<Relation>{};
      }
    } else if (ob.expression->Type() == TypeTag::kConstantValue) {
      const Value& cv = ob.expression->AsConstantValue().GetValue();
      if (cv.IsNull() || cv.type != ValueType::kInt64 ||
          (cv.value.int_value != 1 && cv.value.int_value != 2)) {
        return std::optional<Relation>{};
      }
      ord_terms.push_back(
          OrdTerm{.col = static_cast<size_t>(cv.value.int_value - 1),
                  .asc = ob.ascending,
                  .nulls_first = nf});
    } else {
      return std::optional<Relation>{};
    }
  }

  auto make_empty = [&]() {
    Relation out(context.execution_runtime());
    out.schema = Schema(
        "", {Column(p0, ValueType::kVarChar), Column(p1, ValueType::kInt64)});
    return out;
  };

  // Step 1: Scan N and S to build qualifying supplier map (s_pk -> group_id).
  std::vector<slot_t> ncols{*n_pk_slot, *n_filt_slot};
  std::ranges::sort(ncols);
  ncols.erase(std::ranges::unique(ncols).begin(), ncols.end());
  auto n_store = GetOrBuildLSTableStore(context.txn_, *base_tables[*n_idx],
                                        true, &ncols, false);
  if (!n_store || !n_store->HasColumn(*n_pk_slot) ||
      !n_store->HasColumn(*n_filt_slot)) {
    return std::optional<Relation>{};
  }
  FlatIntKeyMap<uint8_t> qual_nations;
  for (const LSTablePageBlock& blk : n_store->blocks) {
    const auto& c_pk = blk.columns[*n_pk_slot];
    const auto& c_nm = blk.columns[*n_filt_slot];
    for (uint32_t r = 0; r < blk.row_count; ++r) {
      if ((c_pk.has_null && c_pk.IsNull(r)) ||
          (c_nm.has_null && c_nm.IsNull(r))) {
        continue;
      }
      if (c_nm.VarcharAt(r) != n_filt_val) {
        continue;
      }
      bool emp = false;
      uint8_t* sl = qual_nations.TryEmplace(c_pk.IntAt(r), &emp);
      if (!emp) {
        return std::optional<Relation>{};  // Duplicate nation PK -> fallback.
      }
      *sl = 1;
    }
  }
  if (qual_nations.Size() == 0) {
    return std::optional<Relation>(make_empty());
  }

  std::vector<slot_t> scols{*s_pk_slot, *s_fk_slot, s_name_slot};
  std::ranges::sort(scols);
  scols.erase(std::ranges::unique(scols).begin(), scols.end());
  auto s_store = GetOrBuildLSTableStore(context.txn_, *base_tables[s_idx], true,
                                        &scols, false);
  if (!s_store || !s_store->HasColumn(*s_pk_slot) ||
      !s_store->HasColumn(*s_fk_slot) || !s_store->HasColumn(s_name_slot)) {
    return std::optional<Relation>{};
  }
  FlatIntKeyMap<uint32_t> supp_to_grp;
  std::unordered_map<std::string, uint32_t> name_to_grp;
  std::vector<std::string> grp_names;
  std::vector<uint8_t> grp_is_null;
  std::optional<uint32_t> null_grp_id;
  for (const LSTablePageBlock& blk : s_store->blocks) {
    const auto& c_pk = blk.columns[*s_pk_slot];
    const auto& c_fk = blk.columns[*s_fk_slot];
    const auto& c_nm = blk.columns[s_name_slot];
    for (uint32_t r = 0; r < blk.row_count; ++r) {
      if ((c_pk.has_null && c_pk.IsNull(r)) ||
          (c_fk.has_null && c_fk.IsNull(r))) {
        continue;
      }
      if (qual_nations.Find(c_fk.IntAt(r)) == nullptr) {
        continue;
      }
      uint32_t gid = 0;
      if (c_nm.has_null && c_nm.IsNull(r)) {
        if (!null_grp_id) {
          null_grp_id = static_cast<uint32_t>(grp_names.size());
          grp_names.emplace_back();
          grp_is_null.push_back(1);
        }
        gid = *null_grp_id;
      } else {
        std::string nm(c_nm.VarcharAt(r));
        auto [it, ins] = name_to_grp.emplace(
            std::move(nm), static_cast<uint32_t>(grp_names.size()));
        if (ins) {
          grp_names.push_back(it->first);
          grp_is_null.push_back(0);
        }
        gid = it->second;
      }
      bool emp = false;
      uint32_t* sl = supp_to_grp.TryEmplace(c_pk.IntAt(r), &emp);
      if (!emp) {
        return std::optional<Relation>{};  // Duplicate supplier PK -> fallback.
      }
      *sl = gid;
    }
  }
  const size_t num_grps = grp_names.size();
  if (num_grps == 0) {
    return std::optional<Relation>(make_empty());
  }

  // Step 2: Parallel scan of O (`orders`) to build strided dense bitset of
  // qualifying `o_orderkey` (`o_orderstatus = 'F'`). Prefer direct TLCS
  // streaming when `orders` is not already resident in RAM.
  std::vector<slot_t> ocols{*o_pk_slot, *o_stat_slot};
  std::ranges::sort(ocols);
  ocols.erase(std::ranges::unique(ocols).begin(), ocols.end());
  std::shared_ptr<const TlcsFile> o_tlcs =
      ResolveCleanBackingTlcs(*base_tables[*o_idx], context);
  std::shared_ptr<const LSTableStore> o_store =
      o_tlcs ? o_tlcs->ResidentStore() : nullptr;
  const bool o_use_tlcs =
      (o_tlcs != nullptr && o_store == nullptr && o_tlcs->BlockCount() > 0);
  if (!o_use_tlcs && !o_store) {
    o_store = GetOrBuildLSTableStore(context.txn_, *base_tables[*o_idx], true,
                                     &ocols, false);
  }
  if (!o_use_tlcs && (!o_store || !o_store->HasColumn(*o_pk_slot) ||
                      !o_store->HasColumn(*o_stat_slot))) {
    return std::optional<Relation>{};
  }
  const size_t ob = o_use_tlcs ? o_tlcs->BlockCount() : o_store->blocks.size();
  const size_t ow = std::max<size_t>(1, ParallelWorkerCount(ob));
  // Retaining every qualifying key can dwarf the bitmap. First measure
  // the domain, then replay the same clean snapshot into the charged index.
  std::vector<OrderKeyDomain> ranges(ow);
  std::atomic<bool> o_decode_failed{false};
  std::atomic<bool> o_timed_out{false};
  const int64_t o_deadline_ns = Transaction::ThreadStatementDeadlineNs();
  auto scan_o = [&](size_t w, auto&& emit) {
    Transaction::ScopedThreadStatementDeadline deadline_guard(o_deadline_ns);
    if (o_use_tlcs) {
      const std::array<slot_t, 2> o_cols{*o_pk_slot, *o_stat_slot};
      std::vector<uint8_t> io_scratch;
      TlcsFile::DecodedBlock blk;
      for (size_t b = w; b < ob; b += ow) {
        if (o_decode_failed.load(std::memory_order_relaxed) ||
            o_timed_out.load(std::memory_order_relaxed)) {
          return;
        }
        if (Transaction::CheckThreadStatementTimeout() != Status::kSuccess) {
          o_timed_out.store(true, std::memory_order_relaxed);
          return;
        }
        if (!o_tlcs
                 ->DecodeBlockColumns(static_cast<uint32_t>(b), o_cols,
                                      base_schemas[*o_idx], &blk,
                                      /*materialize_dict_ints=*/true,
                                      &io_scratch,
                                      /*allow_zero_copy_cache=*/true)
                 .ok()) {
          o_decode_failed.store(true, std::memory_order_relaxed);
          return;
        }
        const uint32_t nr = blk.row_count;
        if (nr == 0) {
          continue;
        }
        const auto& c_pk = blk.Column(0);
        const auto& c_st = blk.Column(1);
        for (uint32_t r = 0; r < nr; ++r) {
          if ((c_pk.has_null && c_pk.IsNull(r)) ||
              (c_st.has_null && c_st.IsNull(r))) {
            continue;
          }
          if (c_st.VarcharAt(r) != o_stat_val) {
            continue;
          }
          emit(c_pk.int_cells[r]);
        }
      }
      return;
    }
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
      const auto& c_pk = blk.columns[*o_pk_slot];
      const auto& c_st = blk.columns[*o_stat_slot];
      for (uint32_t r = 0; r < nr; ++r) {
        if ((c_pk.has_null && c_pk.IsNull(r)) ||
            (c_st.has_null && c_st.IsNull(r))) {
          continue;
        }
        if (c_st.VarcharAt(r) != o_stat_val) {
          continue;
        }
        emit(c_pk.IntAt(r));
      }
    }
  };
  if (RunParallelTasks(ow,
                       [&](size_t w) {
                         OrderKeyDomain local;
                         scan_o(w, [&](int64_t key) { local.Observe(key); });
                         ranges[w] = local;
                       }) != Status::kSuccess ||
      o_decode_failed.load(std::memory_order_relaxed)) {
    return std::optional<Relation>{};
  }
  if (o_timed_out.load(std::memory_order_relaxed)) {
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
  }
  OrderKeyDomain domain;
  for (const auto& range : ranges) {
    domain.Merge(range);
  }
  if (domain.count == 0) {
    return std::optional<Relation>(make_empty());
  }
  const int64_t o_min = domain.low;
  const int64_t o_max = domain.high;
  const uint64_t o_stride = std::max<uint64_t>(1, domain.stride);
  const bool o_stride_pow2 = (o_stride & (o_stride - 1)) == 0;
  const unsigned o_stride_shift =
      o_stride_pow2 ? static_cast<unsigned>(std::countr_zero(o_stride)) : 0U;
  const uint64_t o_stride_mask = o_stride - 1ULL;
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
  const uint64_t words = domain.Words();
  // A sorted vector is cheaper on sparse domains. Both choices cost
  // eight bytes per slot and must fit the current query grant.
  const bool use_bitset = words <= domain.count;
  const size_t slots = use_bitset ? static_cast<size_t>(words) : domain.count;
  if (slots > std::numeric_limits<size_t>::max() / sizeof(uint64_t)) {
    return std::optional<Relation>{};
  }
  auto index_charge = TryReserveQueryMemory(slots * sizeof(uint64_t));
  if (!index_charge) {
    return std::optional<Relation>{};
  }
  std::vector<uint64_t> o_bits;
  std::vector<int64_t> sparse;
  if (use_bitset) {
    o_bits.resize(slots);
  } else {
    sparse.resize(slots);
  }
  std::vector<size_t> offsets(ow + 1);
  for (size_t w = 0; w < ow; ++w) {
    offsets[w + 1] = offsets[w] + ranges[w].count;
  }
  if (RunParallelTasks(
          ow,
          [&](size_t w) {
            size_t cursor = offsets[w];
            scan_o(w, [&](int64_t key) {
              const size_t position = cursor;
              if (position >= offsets[w + 1] || key < o_min || key > o_max) {
                o_decode_failed.store(true, std::memory_order_relaxed);
                return;
              }
              cursor = position + 1;
              if (!use_bitset) {
                sparse[position] = key;
                return;
              }
              size_t off = 0;
              if (!ord_key_to_slot(key, &off)) {
                o_decode_failed.store(true, std::memory_order_relaxed);
                return;
              }
              const uint64_t mask = uint64_t{1} << (off & 63);
              // Blocks can share a word, and duplicates across workers must
              // decline the optimization just like duplicates within a block.
              if ((std::atomic_ref<uint64_t>(o_bits[off >> 6])
                       .fetch_or(mask, std::memory_order_relaxed) &
                   mask) != 0) {
                o_decode_failed.store(true, std::memory_order_relaxed);
              }
            });
            if (cursor != offsets[w + 1] &&
                !o_timed_out.load(std::memory_order_relaxed)) {
              o_decode_failed.store(true, std::memory_order_relaxed);
            }
          }) != Status::kSuccess ||
      o_decode_failed.load(std::memory_order_relaxed)) {
    return std::optional<Relation>{};
  }
  if (o_timed_out.load(std::memory_order_relaxed)) {
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
  }
  if (!use_bitset) {
    std::ranges::sort(sparse);
    if (std::ranges::adjacent_find(sparse) != sparse.end()) {
      return std::optional<Relation>{};
    }
  }
  auto lookup_ord = [&](int64_t ok) noexcept -> bool {
    if (ok < o_min || ok > o_max) {
      return false;
    }
    if (use_bitset) {
      size_t off = 0;
      if (!ord_key_to_slot(ok, &off)) {
        return false;
      }
      return (o_bits[off >> 6] & (uint64_t{1} << (off & 63))) != 0;
    }
    return std::ranges::binary_search(sparse, ok);
  };

  // Step 3: Single-pass parallel scan of F (`lineitem`) in contiguous worker
  // slices, verifying `l_orderkey` monotonicity and tracking per-order
  // (all_min, all_max, late_min, late_max, qual_late_cnt) in registers!
  // Prefer direct TLCS streaming when `lineitem` is not already resident.
  std::vector<slot_t> fcols{f_k_slot, f_v_slot, f_lo_slot, f_hi_slot};
  std::ranges::sort(fcols);
  fcols.erase(std::ranges::unique(fcols).begin(), fcols.end());
  std::shared_ptr<const TlcsFile> f_tlcs =
      ResolveCleanBackingTlcs(*base_tables[*f_idx], context);
  std::shared_ptr<const LSTableStore> f_store =
      f_tlcs ? f_tlcs->ResidentStore() : nullptr;
  const bool f_use_tlcs =
      (f_tlcs != nullptr && f_store == nullptr && f_tlcs->BlockCount() > 0);
  if (!f_use_tlcs && !f_store) {
    f_store = GetOrBuildLSTableStore(context.txn_, *base_tables[*f_idx], true,
                                     &fcols, false);
  }
  if (!f_use_tlcs &&
      (!f_store || !f_store->HasColumn(f_k_slot) ||
       !f_store->HasColumn(f_v_slot) || !f_store->HasColumn(f_lo_slot) ||
       !f_store->HasColumn(f_hi_slot))) {
    return std::optional<Relation>{};
  }

  struct KeyState {
    int64_t key{0};
    int64_t all_min{std::numeric_limits<int64_t>::max()};
    int64_t all_max{std::numeric_limits<int64_t>::min()};
    int64_t late_min{std::numeric_limits<int64_t>::max()};
    int64_t late_max{std::numeric_limits<int64_t>::min()};
    int64_t qual_late_cnt{0};
    bool has_all{false};
    bool has_late{false};
  };
  auto merge_state = [](KeyState& dst, const KeyState& src) noexcept {
    if (src.has_all) {
      if (!dst.has_all) {
        dst.all_min = src.all_min;
        dst.all_max = src.all_max;
        dst.has_all = true;
      } else {
        dst.all_min = std::min(dst.all_min, src.all_min);
        dst.all_max = std::max(dst.all_max, src.all_max);
      }
    }
    if (src.has_late) {
      if (!dst.has_late) {
        dst.late_min = src.late_min;
        dst.late_max = src.late_max;
        dst.has_late = true;
      } else {
        dst.late_min = std::min(dst.late_min, src.late_min);
        dst.late_max = std::max(dst.late_max, src.late_max);
      }
    }
    dst.qual_late_cnt += src.qual_late_cnt;
  };
  auto eval_state = [&](const KeyState& st,
                        std::vector<int64_t>& counts) noexcept {
    if (st.qual_late_cnt > 0 && st.has_all && st.all_min < st.all_max &&
        st.has_late && st.late_min == st.late_max) {
      if (const uint32_t* gid = supp_to_grp.Find(st.late_min)) {
        counts[*gid] += static_cast<int64_t>(st.qual_late_cnt);
      }
    }
  };

  const size_t fb = f_use_tlcs ? f_tlcs->BlockCount() : f_store->blocks.size();
  const size_t fw = std::max<size_t>(1, ParallelWorkerCount(fb));
  struct WorkerState {
    bool monotonic{true};
    bool saw_any_key{false};
    int64_t first_seen_ok{0};
    int64_t last_seen_ok{0};
    bool has_first{false};
    KeyState first_state;
    bool has_last{false};
    KeyState last_state;
    std::vector<int64_t> counts;
  };
  std::vector<WorkerState> w_states(fw);
  std::atomic<bool> any_non_mono{false};
  std::atomic<bool> scan_failed{false};
  std::vector<size_t> rank;
  std::vector<OrderWitness> unordered;

  auto scan_f = [&](size_t w) {
    const size_t b_begin = (fb * w) / fw;
    const size_t b_end = (fb * (w + 1)) / fw;
    WorkerState& ws = w_states[w];
    ws.counts.assign(num_grps, 0);
    bool have_cur = false;
    KeyState cur;
    bool have_skip = false;
    int64_t skip_ok = 0;
    int64_t prev_seen_ok = std::numeric_limits<int64_t>::min();

    auto flush_cur = [&]() noexcept {
      if (!unordered.empty()) {
        have_cur = false;
        if (!cur.has_all) {
          return;
        }
        size_t off = 0;
        if (!ord_key_to_slot(cur.key, &off)) {
          scan_failed.store(true, std::memory_order_relaxed);
          return;
        }
        const uint64_t below = (uint64_t{1} << (off & 63)) - 1;
        const size_t slot =
            rank[off >> 6] +
            static_cast<size_t>(std::popcount(o_bits[off >> 6] & below));
        if (slot >= unordered.size() ||
            !unordered[slot].MergeRun(
                cur.has_late ? cur.late_min : cur.all_min,
                static_cast<uint64_t>(cur.qual_late_cnt),
                cur.all_min != cur.all_max,
                cur.has_late && cur.late_min != cur.late_max)) {
          scan_failed.store(true, std::memory_order_relaxed);
        }
        return;
      }
      if (!ws.has_first) {
        ws.first_state = cur;
        ws.has_first = true;
      } else {
        eval_state(cur, ws.counts);
      }
      have_cur = false;
    };

    auto process_block = [&](const auto& c_ok, const auto& c_v,
                             const auto& c_lo, const auto& c_hi, uint32_t nr,
                             auto int_at) -> bool {
      for (uint32_t r = 0; r < nr; ++r) {
        if (c_ok.has_null && c_ok.IsNull(r)) {
          continue;
        }
        const int64_t ok = int_at(c_ok, r);
        if (!ws.saw_any_key) {
          ws.saw_any_key = true;
          ws.first_seen_ok = ok;
        } else if (unordered.empty() && ok < prev_seen_ok) {
          ws.monotonic = false;
          any_non_mono.store(true, std::memory_order_relaxed);
          return false;
        }
        prev_seen_ok = ok;
        if (have_skip && ok == skip_ok) {
          continue;
        }
        if (!have_cur || ok != cur.key) {
          if (have_cur) {
            flush_cur();
          }
          if (!lookup_ord(ok)) {
            have_skip = true;
            skip_ok = ok;
            continue;
          }
          have_skip = false;
          cur = KeyState{};
          cur.key = ok;
          have_cur = true;
        }
        if (c_v.has_null && c_v.IsNull(r)) {
          continue;
        }
        const int64_t v = int_at(c_v, r);
        if (!cur.has_all) {
          cur.all_min = v;
          cur.all_max = v;
          cur.has_all = true;
        } else {
          cur.all_min = std::min(cur.all_min, v);
          cur.all_max = std::max(cur.all_max, v);
        }
        if (!(c_lo.has_null && c_lo.IsNull(r)) &&
            !(c_hi.has_null && c_hi.IsNull(r)) &&
            int_at(c_hi, r) > int_at(c_lo, r)) {
          if (!cur.has_late) {
            cur.late_min = v;
            cur.late_max = v;
            cur.has_late = true;
          } else {
            cur.late_min = std::min(cur.late_min, v);
            cur.late_max = std::max(cur.late_max, v);
          }
          ++cur.qual_late_cnt;
        }
      }
      return true;
    };

    Transaction::ScopedThreadStatementDeadline deadline_guard(o_deadline_ns);
    if (f_use_tlcs) {
      const std::array<slot_t, 4> f_cols{f_k_slot, f_v_slot, f_lo_slot,
                                         f_hi_slot};
      std::vector<uint8_t> io_scratch;
      TlcsFile::DecodedBlock blk;
      auto chunk_int = [](const TlcsFile::DecodedColumnChunk& col,
                          uint32_t r) noexcept -> int64_t {
        return col.int_cells[r];
      };
      for (size_t b = b_begin; b < b_end; ++b) {
        if (any_non_mono.load(std::memory_order_relaxed) ||
            scan_failed.load(std::memory_order_relaxed) ||
            o_timed_out.load(std::memory_order_relaxed)) {
          return;
        }
        if (Transaction::CheckThreadStatementTimeout() != Status::kSuccess) {
          o_timed_out.store(true, std::memory_order_relaxed);
          return;
        }
        if (!f_tlcs
                 ->DecodeBlockColumns(static_cast<uint32_t>(b), f_cols,
                                      base_schemas[*f_idx], &blk,
                                      /*materialize_dict_ints=*/true,
                                      &io_scratch,
                                      /*allow_zero_copy_cache=*/true)
                 .ok()) {
          scan_failed.store(true, std::memory_order_relaxed);
          return;
        }
        if (blk.row_count == 0) {
          continue;
        }
        if (!process_block(blk.Column(0), blk.Column(1), blk.Column(2),
                           blk.Column(3), blk.row_count, chunk_int)) {
          return;
        }
      }
    } else {
      auto block_int = [](const LSTableColumnBlock& col,
                          uint32_t r) noexcept -> int64_t {
        return col.IntAt(r);
      };
      for (size_t b = b_begin; b < b_end; ++b) {
        if (any_non_mono.load(std::memory_order_relaxed) ||
            scan_failed.load(std::memory_order_relaxed) ||
            o_timed_out.load(std::memory_order_relaxed)) {
          return;
        }
        if (Transaction::CheckThreadStatementTimeout() != Status::kSuccess) {
          o_timed_out.store(true, std::memory_order_relaxed);
          return;
        }
        const LSTablePageBlock& blk = f_store->blocks[b];
        if (blk.row_count == 0) {
          continue;
        }
        if (!process_block(blk.columns[f_k_slot], blk.columns[f_v_slot],
                           blk.columns[f_lo_slot], blk.columns[f_hi_slot],
                           blk.row_count, block_int)) {
          return;
        }
      }
    }
    if (!unordered.empty()) {
      if (have_cur) {
        flush_cur();
      }
      return;
    }
    ws.last_seen_ok = prev_seen_ok;
    if (have_cur) {
      if (!ws.has_first) {
        ws.first_state = cur;
        ws.has_first = true;
      } else {
        ws.last_state = cur;
        ws.has_last = true;
      }
    }
  };
  if (RunParallelTasks(fw, scan_f) != Status::kSuccess || scan_failed.load()) {
    return std::optional<Relation>{};
  }
  if (o_timed_out.load(std::memory_order_relaxed)) {
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
  }
  bool sorted = !any_non_mono.load();
  int64_t prev_w_last = std::numeric_limits<int64_t>::min();
  for (const auto& ws : w_states) {
    if (!ws.saw_any_key) {
      continue;
    }
    if (!ws.monotonic || ws.first_seen_ok < prev_w_last) {
      sorted = false;
    }
    prev_w_last = ws.last_seen_ok;
  }

  std::vector<int64_t> total_counts(num_grps, 0);
  if (!sorted) {
    // A bulk import may interleave sorted runs. Rank the set bits of
    // qualifying orders so the replay costs one word per qualifying order,
    // not per possible key. Discard all speculative ordered counts.
    if (!use_bitset || domain.count > (std::numeric_limits<size_t>::max() -
                                       o_bits.size() * sizeof(size_t)) /
                                          sizeof(OrderWitness)) {
      return std::optional<Relation>{};
    }
    auto replay_charge =
        TryReserveQueryMemory((o_bits.size() * sizeof(size_t)) +
                              (domain.count * sizeof(OrderWitness)));
    if (!replay_charge) {
      return std::optional<Relation>{};
    }
    rank.resize(o_bits.size());
    size_t keys = 0;
    for (size_t i = 0; i < o_bits.size(); ++i) {
      rank[i] = keys;
      keys += static_cast<size_t>(std::popcount(o_bits[i]));
    }
    if (keys != domain.count) {
      return std::optional<Relation>{};
    }
    unordered.resize(keys);
    any_non_mono.store(false);
    if (RunParallelTasks(fw, scan_f) != Status::kSuccess ||
        scan_failed.load()) {
      return std::optional<Relation>{};
    }
    if (o_timed_out.load(std::memory_order_relaxed)) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    }
    for (const auto& item : unordered) {
      if (!item.Qualifies()) {
        continue;
      }
      if (const auto* gid = supp_to_grp.Find(item.Supplier())) {
        total_counts[*gid] += static_cast<int64_t>(item.LateCount());
      }
    }
    decltype(unordered){}.swap(unordered);
    decltype(rank){}.swap(rank);
  } else {
    // Merge interior worker counts and boundary runs across workers.

    bool have_boundary = false;
    KeyState boundary;
    auto push_boundary = [&](const KeyState& st) noexcept {
      if (!have_boundary) {
        boundary = st;
        have_boundary = true;
      } else if (st.key == boundary.key) {
        merge_state(boundary, st);
      } else {
        eval_state(boundary, total_counts);
        boundary = st;
      }
    };
    for (size_t w = 0; w < fw; ++w) {
      const WorkerState& ws = w_states[w];
      for (size_t g = 0; g < num_grps; ++g) {
        total_counts[g] += ws.counts[g];
      }
      if (ws.has_first) {
        push_boundary(ws.first_state);
      }
      if (ws.has_last) {
        push_boundary(ws.last_state);
      }
    }
    if (have_boundary) {
      eval_state(boundary, total_counts);
    }
  }
  // Step 4: Build output rows, apply ORDER BY + OFFSET/LIMIT.
  struct OutRow {
    size_t grp{0};
    int64_t cnt{0};
  };
  std::vector<OutRow> out_rows;
  out_rows.reserve(num_grps);
  for (size_t g = 0; g < num_grps; ++g) {
    if (total_counts[g] > 0) {
      out_rows.push_back(OutRow{.grp = g, .cnt = total_counts[g]});
    }
  }
  if (!ord_terms.empty()) {
    std::ranges::sort(out_rows, [&](const OutRow& a, const OutRow& b) {
      for (const OrdTerm& t : ord_terms) {
        if (t.col == 1) {
          if (a.cnt != b.cnt) {
            return t.asc ? (a.cnt < b.cnt) : (a.cnt > b.cnt);
          }
        } else {
          const bool an = grp_is_null[a.grp] != 0;
          const bool bn = grp_is_null[b.grp] != 0;
          if (an != bn) {
            return t.nulls_first ? an : !an;
          }
          if (!an && grp_names[a.grp] != grp_names[b.grp]) {
            return t.asc ? (grp_names[a.grp] < grp_names[b.grp])
                         : (grp_names[a.grp] > grp_names[b.grp]);
          }
        }
      }
      return false;
    });
  }
  const size_t begin_idx = std::min(statement.Offset(), out_rows.size());
  const size_t remaining = out_rows.size() - begin_idx;
  const size_t take =
      statement.HasLimit() ? std::min(remaining, statement.Limit()) : remaining;
  const size_t end_idx = begin_idx + take;
  Relation out = make_empty();
  out.rows.reserve(take);
  for (size_t i = begin_idx; i < end_idx; ++i) {
    const OutRow& r = out_rows[i];
    Value name_val = (grp_is_null[r.grp] != 0)
                         ? Value()
                         : Value(std::string(grp_names[r.grp]));
    out.AddRow(Row({std::move(name_val), Value(r.cnt)}));
  }
  RETURN_IF_FAIL(out.GetStatus());
  return std::optional<Relation>(std::move(out));
}

}  // namespace tinylamb::relational_detail
