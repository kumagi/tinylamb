/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/relational_sort_limit.hpp"

#include <array>
#include <bit>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <unordered_map>

#include "common/platform/process.hpp"
#include "common/string_util.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/radix_pack_helpers.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/work_table_index.hpp"
#include "expression/cast_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "query/statement.hpp"
#include "transaction/transaction.hpp"

namespace tinylamb::relational_detail {

namespace {

using Clock = std::chrono::steady_clock;
using TopNStat = std::optional<std::pair<size_t, size_t>>;
using TT = TypeTag;
using VT = ValueType;
using AT = AggregationType;
using ClockPt = Clock::time_point;

bool IsVarChar(const Value& v) noexcept {
  return !v.IsNull() && v.type == VT::kVarChar;
}
void InternVarChar(ChunkStringArena& arena, Value& v) {
  v.value.varchar_value = arena.Store(v.value.varchar_value);
  v.owned_data.clear();
}
size_t SatAdd(size_t a, size_t b) noexcept {
  constexpr size_t kMax = std::numeric_limits<size_t>::max();
  return a > kMax - b ? kMax : a + b;
}
std::optional<slot_t> DirectColOffset(const Expression& e, const Schema& s) {
  if (e && e->Type() == TT::kColumnValue) {
    if (const auto off =
            LocalColumnOffset(s, e->AsColumnValue().GetColumnName())) {
      return static_cast<slot_t>(*off);
    }
  }
  return std::nullopt;
}
StatusOr<Value> EvalInScope(TransactionContext* ctx, const CteMap* ctes,
                            const Scope* outer, const Schema& schema,
                            const Row& row, const Expression& e) {
  Scope sc{.row = &row, .schema = &schema, .outer = outer};
  return ctx != nullptr && ctes != nullptr
             ? TryEvaluate(e, sc, nullptr, *ctx, *ctes)
             : e->TryEvaluate(row, schema);
}
bool AdjustChargeDelta(QueryMemoryCharge& chg, size_t* tracked, size_t old_b,
                       size_t new_b) {
  if (new_b > old_b) {
    if (!chg.TryAdd(new_b - old_b)) {
      return false;
    }
    *tracked += new_b - old_b;
  } else if (old_b > new_b) {
    const size_t diff = old_b - new_b;
    chg.Release(diff);
    *tracked -= std::min(*tracked, diff);
  }
  return true;
}
template <typename Slot>
void ReadColOrCoalesce(const ColumnarChunk& ch, size_t row, const Slot& s,
                       Value* out) {
  ch.columns[s.col].WriteValueInto(row, out);
  if (s.is_coalesce && out->IsNull()) {
    ch.columns[s.fallback_col].WriteValueInto(row, out);
  }
}
Status FlushKeyedSliceToRuns(std::span<KeyedRow> slice,
                             std::vector<SpillFile>* runs) {
  SpillFile run;
  for (KeyedRow& item : slice) {
    RETURN_IF_FAIL(run.Append(EncodeKeyedRunRow(std::move(item))));
  }
  RETURN_IF_FAIL(run.FinishWriting());
  runs->push_back(std::move(run));
  return Status::kSuccess;
}
bool TryParseU64(std::string_view sv, uint64_t* out) noexcept {
  sv = TrimAsciiWhitespace(sv);
  const auto [ptr, ec] =
      std::from_chars(sv.data(), sv.data() + sv.size(), *out);
  return !sv.empty() && ec == std::errc{} && ptr == sv.data() + sv.size();
}
std::optional<slot_t> TryResolveOrdinalSlot(const Expression& expr,
                                            size_t col_count,
                                            bool* invalid_out_of_range) {
  *invalid_out_of_range = false;
  std::optional<int64_t> ord;
  if (expr) {
    if (const auto col = AsCollatedOrdinal(expr)) {
      ord = col->ordinal;
    } else if (expr->Type() == TT::kConstantValue &&
               dynamic_cast<const ParameterSlot*>(expr.get()) == nullptr) {
      const Value& v = expr->AsConstantValue().GetValue();
      if (v.type == VT::kInt64 && !v.IsNull()) {
        ord = v.value.int_value;
      }
    }
  }
  if (!ord) {
    return std::nullopt;
  }
  if (*ord < 1 || std::cmp_greater(*ord, col_count)) {
    *invalid_out_of_range = true;
    return std::nullopt;
  }
  return static_cast<slot_t>(*ord - 1);
}

int CompareKeyVectors(std::span<const SortKeyOrder> specs,
                      std::span<const Value> left,
                      std::span<const Value> right) {
  for (size_t k = 0; k < specs.size(); ++k) {
    if (const int cmp = specs[k].Compare(left[k], right[k]); cmp != 0) {
      return cmp;
    }
  }
  return 0;
}

int CompareDirectRows(std::span<const SortKeyOrder> specs,
                      std::span<const std::optional<slot_t>> cols, const Row& a,
                      const Row& b, size_t start = 0) {
  for (size_t i = start; i < specs.size(); ++i) {
    if (const std::optional<slot_t> c = cols[i]) {
      if (const int cmp = specs[i].Compare(a[*c], b[*c]); cmp != 0) {
        return cmp;
      }
    }
  }
  return 0;
}

Status EvaluateOrderKeysForRow(
    const Row& row, const Schema& schema, const Scope* outer,
    TransactionContext& context, const CteMap& ctes,
    std::span<const Expression> key_expressions,
    std::span<const std::optional<slot_t>> direct_cols,
    std::vector<Value>* out_keys) {
  Scope scope{.row = &row, .schema = &schema, .outer = outer};
  for (size_t k = 0; k < key_expressions.size(); ++k) {
    if (const std::optional<slot_t> c = direct_cols[k]) {
      (*out_keys)[k] = row[*c];
    } else {
      ASSIGN_OR_RETURN(
          Value, kv,
          (TryEvaluate(key_expressions[k], scope, nullptr, context, ctes)));
      (*out_keys)[k] = std::move(kv);
    }
  }
  return Status::kSuccess;
}

void RecordSortStats(TransactionContext& ctx, ClockPt begin, TopNStat topn = {},
                     bool record_time = true) {
  if (auto* rt = ctx.execution_runtime()) {
    if (topn) {
      ++rt->topn_finish_uses;
      rt->topn_finish_capacity = topn->first;
      rt->topn_finish_input_rows = topn->second;
    }
    if (record_time) {
      rt->sort_ms += ElapsedMs(begin);
    }
  }
}

template <typename Uint>
Uint EncodeSortableKeyPrefix(const Value& v, const SortKeyOrder& spec,
                             bool* all_exact, bool* bail_out) noexcept {
  constexpr size_t kBytes = sizeof(Uint);
  constexpr Uint kMsb = Uint{1} << ((kBytes * 8) - 1);
  if (v.IsNull()) {
    return spec.NullsFirst() ? Uint{0} : ~Uint{0};
  }
  auto bail = [&]() noexcept -> Uint {
    *bail_out = true;
    *all_exact = false;
    return kMsb;
  };
  auto clamp = [&](Uint u) noexcept -> Uint {
    if (!spec.Ascending()) {
      u = ~u;
    }
    if (u == Uint{0} || u == ~Uint{0}) {
      *all_exact = false;
      u = (u == Uint{0}) ? Uint{1} : (~Uint{0} - Uint{1});
    }
    return u;
  };
  if (v.type == VT::kInt64 || v.type == VT::kDate) {
    if (v.IsUnsigned()) {
      return bail();
    }
    if constexpr (kBytes == 4) {
      if (v.value.int_value < -2147483647LL ||
          v.value.int_value > 2147483646LL) {
        return bail();
      }
      const Uint u =
          static_cast<Uint>(static_cast<int32_t>(v.value.int_value)) ^ kMsb;
      return spec.Ascending() ? u : ~u;
    } else {
      return clamp(static_cast<uint64_t>(v.value.int_value) ^ kMsb);
    }
  }
  if constexpr (kBytes == 8) {
    if (v.type == VT::kDouble) {
      double d = v.value.double_value;
      if (std::isnan(d)) {
        return bail();
      }
      const auto bits = std::bit_cast<uint64_t>(d == 0.0 ? 0.0 : d);
      return clamp((bits & kMsb) != 0 ? ~bits : (bits | kMsb));
    }
  }
  if (v.type == VT::kVarChar && !v.IsCaseInsensitive() && !v.IsInterval()) {
    const std::string_view sv = v.value.varchar_value;
    if (MayBeComplianceEnumSpelling(sv)) [[unlikely]] {
      return bail();
    }
    Uint pfx = 0;
    for (size_t b = 0; b < std::min(sv.size(), kBytes); ++b) {
      const auto ch = static_cast<uint8_t>(sv[b]);
      *all_exact &= (ch != 0);
      pfx |= static_cast<Uint>(ch) << ((kBytes - 1 - b) * 8);
    }
    *all_exact &= (sv.size() <= kBytes);
    return clamp(pfx);
  }
  return bail();
}

template <typename IdxFn>
Status FinishSortedOutput(Relation* output, size_t keep, IdxFn&& idx_at,
                          TransactionContext& ctx, ClockPt begin,
                          TopNStat topn = {}) {
  std::vector<Row> old_rows;
  old_rows.swap(output->rows);
  output->ResetContents();
  output->rows.reserve(keep);
  for (size_t i = 0; i < keep; ++i) {
    output->AddRow(std::move(old_rows[idx_at(i)]));
  }
  RETURN_IF_FAIL(output->FinishSpill());
  RecordSortStats(ctx, begin, topn);
  return Status::kSuccess;
}

Status RunKWaySpillMergePass(
    std::span<SpillFile> run_slice, size_t key_count,
    const std::vector<SortKeyOrder>& order_specs,
    std::optional<size_t> max_emit,
    const std::function<StatusOr<bool>(KeyedRow&&)>& emit_entry) {
  struct HeapItem {
    KeyedRow entry;
    size_t ridx{0};
  };
  const auto greater = [&](const HeapItem& a, const HeapItem& b) {
    return KeyedRowPrecedes(order_specs, b.entry, a.entry);
  };
  std::vector<SpillFile::RowReader> readers;
  std::vector<HeapItem> heap;
  readers.reserve(run_slice.size());
  heap.reserve(run_slice.size());
  auto push_next = [&](size_t ridx, bool heapify) -> Status {
    Row raw;
    bool has_row = false;
    RETURN_IF_FAIL(readers[ridx].Next(&raw, &has_row));
    if (has_row) {
      ASSIGN_OR_RETURN(KeyedRow, dec,
                       DecodeKeyedRunRow(std::move(raw), key_count));
      heap.push_back(HeapItem{.entry = std::move(dec), .ridx = ridx});
      if (heapify) {
        std::push_heap(heap.begin(), heap.end(), greater);
      }
    }
    return Status::kSuccess;
  };
  for (SpillFile& run : run_slice) {
    ASSIGN_OR_RETURN(SpillFile::RowReader, reader, run.OpenRowReader());
    readers.push_back(std::move(reader));
    RETURN_IF_FAIL(push_next(readers.size() - 1, false));
  }
  std::make_heap(heap.begin(), heap.end(), greater);
  size_t written = 0;
  while (!heap.empty() && (!max_emit || written < *max_emit)) {
    std::pop_heap(heap.begin(), heap.end(), greater);
    HeapItem top = std::move(heap.back());
    heap.pop_back();
    ASSIGN_OR_RETURN(bool, keep_going, (emit_entry(std::move(top.entry))));
    if (!keep_going || (max_emit && ++written >= *max_emit)) {
      break;
    }
    RETURN_IF_FAIL(push_next(top.ridx, true));
  }
  return Status::kSuccess;
}

}  // namespace

Column ProjectionDomainColumn(std::string_view name, const Column& source) {
  Column r(name, source.Type());
  r.SetUnsigned(source.IsUnsigned());
  r.SetIntegerBits(source.IntegerBits());
  r.SetInterval(source.IsInterval());
  r.SetTextDomain(source.GetTextDomain());
  r.SetCollation(source.GetCollation());
  r.SetDeclaredNumericKind(source.GetDeclaredNumericKind());
  r.SetNumericParameters(source.NumericPrecision(), source.NumericScale());
  r.SetMaxLength(source.MaxLength());
  if (source.IsVector()) {
    r.SetVectorDimension(source.VectorDimension());
  }
  r.SetScale(source.Scale());
  return r;
}

Column ProjectionExpressionColumn(std::string_view name,
                                  const Expression& expression,
                                  const Schema& schema) {
  if (expression->Type() == TT::kColumnValue) {
    if (const int off =
            schema.Offset(expression->AsColumnValue().GetColumnName());
        off >= 0) {
      return ProjectionDomainColumn(name,
                                    schema.GetColumn(static_cast<size_t>(off)));
    }
  } else if (expression->Type() == TT::kCastExp) {
    const auto& cast = expression->AsCastExpression();
    Column r(name, cast.TargetValueType());
    const std::string target = AsciiToLower(cast.TargetTypeName());
    std::string_view base = TrimAsciiWhitespace(target), params;
    if (const size_t open = base.find('('), close = base.rfind(')');
        open != std::string_view::npos && close != std::string_view::npos &&
        close > open) {
      params = TrimAsciiWhitespace(base.substr(open + 1, close - open - 1));
      base = TrimAsciiWhitespace(base.substr(0, open));
    }
    const bool is_str = base == "string" || base == "varchar" || base == "char";
    r.SetInterval(base == "interval");
    r.SetUnsigned(base.starts_with("uint"));
    if (base == "timestamp" || is_str) {
      r.SetTextDomain(base == "timestamp" ? TextDomain::kTimestamp
                                          : TextDomain::kString);
    }
    constexpr std::array<std::pair<std::string_view, uint8_t>, 6> kIntBits = {
        {{"int8", 8},
         {"uint8", 8},
         {"int16", 16},
         {"uint16", 16},
         {"int32", 32},
         {"uint32", 32}}};
    if (const auto* const it = std::ranges::find_if(
            kIntBits, [&](auto kv) { return kv.first == base; });
        it != kIntBits.end()) {
      r.SetIntegerBits(it->second);
    } else if (base == "float32" || base == "float" || base == "real") {
      r.SetDeclaredNumericKind(DeclaredNumericKind::kFloat32);
    } else if (base == "numeric" || base == "decimal" || base == "bignumeric") {
      const bool big = base == "bignumeric";
      r.SetDeclaredNumericKind(big ? DeclaredNumericKind::kBigNumeric
                                   : DeclaredNumericKind::kNumeric);
      if (!params.empty()) {
        const size_t comma = params.find(',');
        const bool has_s = comma != std::string_view::npos;
        const auto p_sv =
            TrimAsciiWhitespace(has_s ? params.substr(0, comma) : params);
        const bool p_max = p_sv == "max";
        uint64_t p = 0, s = 0;
        if (((p_max && big && has_s) ||
             (!p_max && TryParseU64(p_sv, &p) && p >= 1 && p <= 76)) &&
            (!has_s ||
             (TryParseU64(params.substr(comma + 1), &s) && s <= 38))) {
          r.SetNumericParameters(p_max ? 0 : static_cast<uint8_t>(p),
                                 static_cast<uint8_t>(has_s ? s : 0));
        }
      }
    }
    uint64_t n = 0;
    if ((is_str || base == "bytes") && !params.empty() && params != "max" &&
        TryParseU64(params, &n) && n > 0) {
      r.SetMaxLength(n);
    }
    return r;
  } else if (expression->Type() == TT::kConstantValue) {
    const Value& c = expression->AsConstantValue().GetValue();
    if (!c.IsNull()) {
      Column r(name, c.type);
      r.SetUnsigned(c.IsUnsigned());
      r.SetInterval(c.IsInterval());
      r.SetTextDomain(expression->AsConstantValue().GetTextDomain());
      return r;
    }
  } else if (expression->Type() == TT::kAggregateExp) {
    const auto& agg = expression->AsAggregateExpression();
    const AT t = agg.GetType();
    constexpr std::array<AT, 8> kIntAggs = {
        AT::kCount, AT::kCountIf, AT::kApproxCountDistinct, AT::kBitAnd,
        AT::kBitOr, AT::kBitXor,  AT::kLogicalAnd,          AT::kLogicalOr};
    if (std::ranges::find(kIntAggs, t) != kIntAggs.end()) {
      return Column(name, VT::kInt64);
    }
    if (t == AT::kStringAgg || t == AT::kArrayAgg) {
      return Column(name, t == AT::kStringAgg ? VT::kVarChar : VT::kArray);
    }
    if (agg.Child() && (t == AT::kMin || t == AT::kMax || t == AT::kAnyValue ||
                        t == AT::kSum || t == AT::kAvg)) {
      Column cc = ProjectionExpressionColumn(name, agg.Child(), schema);
      if (t == AT::kMin || t == AT::kMax || t == AT::kAnyValue ||
          cc.Type() == VT::kNumeric ||
          (t == AT::kSum &&
           (cc.Type() == VT::kInt64 || cc.Type() == VT::kDouble))) {
        return cc;
      }
    }
    if (t == AT::kAvg) {
      return Column(name, VT::kDouble);
    }
  }
  return Column(name, VT::kNull);
}

bool IsScalarBytecodeCompilable(const Expression& node) {
  if (!node) {
    return true;
  }
  if (node->Type() == TT::kFunctionCallExp) {
    constexpr std::array<std::string_view, 8> kFns = {
        "coalesce",  "ifnull",      "round",  "substr",
        "substring", "byte_length", "length", "char_length"};
    const auto& fn = node->AsFunctionCallExpression().FuncName();
    if (!std::ranges::any_of(kFns, [&](std::string_view k) {
          return IdentifierEquals(fn, k);
        })) {
      return false;
    }
  }
  return std::ranges::all_of(ExpressionChildren(node),
                             IsScalarBytecodeCompilable);
}

StatusOr<ColumnarTopNResult> TryColumnarBoundedTopN(
    const ColumnarTable& src_table, const Schema& src_schema,
    const Schema& out_schema, std::span<const TopNOutputSlot> output_slots,
    std::span<const ColumnarTopNKey> keys,
    std::span<const SortKeyOrder> order_specs, size_t topn_capacity) {
  if (keys.empty() || keys.size() != order_specs.size()) {
    return ColumnarTopNResult(std::nullopt);
  }
  const size_t capacity = std::min(topn_capacity, src_table.total_rows);
  const size_t n_keys = keys.size();
  const size_t out_width =
      output_slots.empty() ? out_schema.ColumnCount() : output_slots.size();
  const bool has_progs = std::ranges::any_of(
      keys, [](const auto& k) { return k.program.has_value(); });
  if (capacity == 0 && !has_progs) {
    return ColumnarTopNResult(
        std::pair{std::make_shared<ColumnarTable>(), false});
  }
  struct Entry {
    uint32_t ci{0}, ri{0};
    size_t seq{0};
    std::vector<Value> keys;
  };
  decltype(TryReserveQueryMemory(size_t{0})) charge;
  if (capacity > 0) {
    charge = TryReserveQueryMemory(capacity *
                                   (sizeof(Entry) + n_keys * sizeof(Value)));
    if (!charge) {
      return ColumnarTopNResult(std::nullopt);
    }
  }
  std::vector<uint8_t> needed;
  if (has_progs) {
    needed.assign(src_schema.ColumnCount(), 0);
    for (const auto& k : keys) {
      if (k.program) {
        for (const auto& inst : k.program->Instructions()) {
          if (inst.opcode == BytecodeOp::kLoadColumn) {
            if (inst.operand >= needed.size()) {
              return ColumnarTopNResult(std::nullopt);
            }
            needed[inst.operand] = 1;
          }
        }
      }
    }
  }
  std::shared_ptr<ChunkStringArena> key_arena;
  size_t live_bytes = 0, arena_charged = 0, seq = 0;
  std::vector<Entry> heap;
  heap.reserve(capacity);
  auto intern_entry = [&](Entry* e) -> bool {
    for (Value& kv : e->keys) {
      if (IsVarChar(kv)) {
        if (!key_arena) {
          key_arena = std::make_shared<ChunkStringArena>();
        }
        InternVarChar(*key_arena, kv);
        live_bytes += kv.value.varchar_value.size();
      }
    }
    if (!key_arena) {
      return true;
    }
    const size_t thr = std::max<size_t>(ChunkStringArena::kDefaultSlabBytes * 4,
                                        live_bytes * 4);
    if (key_arena->allocated_bytes > thr) {
      auto fresh = std::make_shared<ChunkStringArena>();
      for (Entry& item : heap) {
        for (Value& kv : item.keys) {
          if (IsVarChar(kv)) {
            InternVarChar(*fresh, kv);
          }
        }
      }
      key_arena = std::move(fresh);
    }
    return AdjustChargeDelta(*charge, &arena_charged, arena_charged,
                             key_arena->allocated_bytes);
  };
  auto before = [&](const Entry& a, const Entry& b) {
    const int c = CompareKeyVectors(order_specs, a.keys, b.keys);
    return c != 0 ? (c < 0) : (a.seq < b.seq);
  };
  std::vector<ColumnarColumn> eval_cols(has_progs ? n_keys : 0), scratches;
  std::vector<BytecodeColumnView> views;
  std::vector<Value> cand(n_keys);
  std::vector<SortKeyOrder> observed(order_specs.begin(), order_specs.end());
  for (size_t ci = 0; ci < src_table.chunks.size(); ++ci) {
    if ((ci & 15U) == 0U) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    }
    const auto& ch = src_table.chunks[ci];
    if (ch.rows == 0) {
      continue;
    }
    if (has_progs) {
      if (ch.columns.size() < needed.size()) {
        return ColumnarTopNResult(std::nullopt);
      }
      views.resize(ch.columns.size());
      scratches.resize(ch.columns.size());
      for (size_t c = 0; c < ch.columns.size(); ++c) {
        views[c] =
            c < needed.size() && needed[c] != 0U
                ? ch.columns[c].ToBytecodeView(ch.rows, &scratches[c], nullptr)
                : BytecodeColumnView{};
      }
      for (size_t k = 0; k < n_keys; ++k) {
        const auto& prog = keys[k].program;
        if (!prog) {
          continue;
        }
        eval_cols[k].Init(keys[k].result_type, keys[k].result_unsigned,
                          keys[k].result_interval, ch.rows);
        auto sink = eval_cols[k].AsBytecodeSink(0);
        Status err{Status::kSuccess};
        const auto st = prog->TryEvaluateColumnarBatch(views, nullptr, ch.rows,
                                                       &sink, &err);
        if (st != BytecodeProgram::FastEval::kDone) {
          return st == BytecodeProgram::FastEval::kError
                     ? StatusOr<ColumnarTopNResult>(err)
                     : StatusOr<ColumnarTopNResult>(ColumnarTopNResult{});
        }
        eval_cols[k].SyncFromBytecodeSink(sink, nullptr, ch.rows);
      }
    }
    for (size_t r = 0; capacity > 0 && r < ch.rows; ++r, ++seq) {
      for (size_t k = 0; k < n_keys; ++k) {
        if (keys[k].program) {
          eval_cols[k].WriteValueInto(r, &cand[k]);
        } else {
          ReadColOrCoalesce(ch, r, keys[k], &cand[k]);
        }
      }
      RETURN_IF_FAIL(ObserveSortKeys(observed, cand));
      const bool grow = heap.size() < capacity;
      if (!grow &&
          CompareKeyVectors(order_specs, cand, heap.front().keys) >= 0) {
        continue;
      }
      if (grow) {
        heap.push_back(Entry{.ci = static_cast<uint32_t>(ci),
                             .ri = static_cast<uint32_t>(r),
                             .seq = seq,
                             .keys = cand});
      } else {
        std::pop_heap(heap.begin(), heap.end(), before);
        Entry& dst = heap.back();
        for (const Value& kv : dst.keys) {
          live_bytes -= IsVarChar(kv) ? kv.value.varchar_value.size() : 0;
        }
        dst.ci = static_cast<uint32_t>(ci);
        dst.ri = static_cast<uint32_t>(r);
        dst.seq = seq;
        dst.keys.assign(cand.begin(), cand.end());
      }
      if (!intern_entry(&heap.back())) {
        return ColumnarTopNResult(std::nullopt);
      }
      std::push_heap(heap.begin(), heap.end(), before);
    }
  }
  auto out_table = std::make_shared<ColumnarTable>();
  if (heap.empty()) {
    return ColumnarTopNResult(std::pair{std::move(out_table), false});
  }
  std::ranges::sort(heap, before);
  ColumnarChunk dst;
  dst.rows = heap.size();
  dst.columns.resize(out_width);
  for (size_t c = 0; c < out_width; ++c) {
    const Column& sc = out_schema.GetColumn(c);
    dst.columns[c].Init(sc.Type(), sc.IsUnsigned(), sc.IsInterval(),
                        heap.size());
  }
  ChunkStringArena* arena = nullptr;
  Value cell;
  Row src_row;
  for (size_t orow = 0; orow < heap.size(); ++orow) {
    const Entry& e = heap[orow];
    const auto& sch = src_table.chunks[e.ci];
    bool row_ready = false;
    for (size_t c = 0; c < out_width; ++c) {
      if (output_slots.empty()) {
        sch.columns[c].WriteValueInto(e.ri, &cell);
      } else if (output_slots[c].program != nullptr) {
        if (!row_ready) {
          sch.MaterializeRowInto(e.ri, &src_row);
          row_ready = true;
        }
        ASSIGN_OR_RETURN(Value, ev,
                         TryEvaluateRowAuto(*output_slots[c].program, src_row));
        cell = std::move(ev);
      } else {
        ReadColOrCoalesce(sch, e.ri, output_slots[c], &cell);
      }
      auto& dc = dst.columns[c];
      if (IsVarChar(cell)) {
        if (arena == nullptr) {
          arena = dst.EnsureArena();
        }
        if (!dc.is_uniform) {
          cell.value.varchar_value = arena->Store(cell.value.varchar_value);
        }
      }
      dc.AppendValue(cell, arena, orow);
    }
  }
  const bool all_uniform = std::ranges::all_of(
      dst.columns, [](const auto& c) { return c.is_uniform; });
  RETURN_IF_FAIL(out_table->TryAppendChunkStatus(std::move(dst)));
  return ColumnarTopNResult(std::pair{std::move(out_table), all_uniform});
}

size_t EstimateKeyedRowBytes(const KeyedRow& keyed) {
  size_t bytes = sizeof(KeyedRow) + (keyed.keys.capacity() * 40) +
                 EstimateRowBytesFast(keyed.row);
  for (const Value& k : keyed.keys) {
    bytes += k.type == VT::kVarChar ? k.value.varchar_value.size() : 0;
  }
  return bytes;
}

bool KeyedRowPrecedes(const std::vector<SortKeyOrder>& order_specs,
                      const KeyedRow& left, const KeyedRow& right) {
  const int cmp = CompareKeyVectors(order_specs, left.keys, right.keys);
  return cmp != 0 ? (cmp < 0) : (left.sequence < right.sequence);
}

Row EncodeKeyedRunRow(KeyedRow&& keyed) {
  std::vector<Value> combined;
  combined.reserve(keyed.keys.size() + 1 + keyed.row.values_.size());
  for (Value& k : keyed.keys) {
    combined.push_back(std::move(k));
  }
  combined.emplace_back(static_cast<int64_t>(keyed.sequence));
  for (Value& c : keyed.row.values_) {
    combined.push_back(std::move(c));
  }
  return Row(std::move(combined));
}

StatusOr<KeyedRow> DecodeKeyedRunRow(Row&& encoded, size_t key_count) {
  if (key_count >= encoded.values_.size()) {
    return StatusError(StatusCode::kCorrupt, "missing spilled sort sequence");
  }
  const Value& seq = encoded.values_[key_count];
  if (seq.type != VT::kInt64 || seq.IsUnsigned() || seq.value.int_value < 0) {
    return StatusError(StatusCode::kCorrupt, "invalid spilled sort sequence");
  }
  KeyedRow keyed;
  keyed.sequence = static_cast<size_t>(seq.value.int_value);
  keyed.keys.assign(
      std::make_move_iterator(encoded.values_.begin()),
      std::make_move_iterator(encoded.values_.begin() +
                              static_cast<std::ptrdiff_t>(key_count)));
  keyed.row.values_.assign(
      std::make_move_iterator(encoded.values_.begin() +
                              static_cast<std::ptrdiff_t>(key_count + 1)),
      std::make_move_iterator(encoded.values_.end()));
  return keyed;
}

Status MergeKeyedSpillRunsImpl(
    const std::vector<SortKeyOrder>& order_specs, std::vector<SpillFile>* runs,
    std::optional<size_t> max_emit,
    const std::function<StatusOr<bool>(KeyedRow&&)>& emit_entry) {
  constexpr size_t kFanIn = 32;
  const size_t kc = order_specs.size();
  while (runs->size() > kFanIn) {
    std::vector<SpillFile> next;
    next.reserve((runs->size() + kFanIn - 1) / kFanIn);
    for (size_t s = 0; s < runs->size(); s += kFanIn) {
      const size_t e = std::min(runs->size(), s + kFanIn);
      SpillFile merged;
      RETURN_IF_FAIL(RunKWaySpillMergePass(
          std::span(runs->data() + s, e - s), kc, order_specs, max_emit,
          [&](KeyedRow&& entry) -> StatusOr<bool> {
            RETURN_IF_FAIL(merged.Append(EncodeKeyedRunRow(std::move(entry))));
            return true;
          }));
      for (size_t i = s; i < e; ++i) {
        (*runs)[i] = SpillFile{};
      }
      RETURN_IF_FAIL(merged.FinishWriting());
      next.push_back(std::move(merged));
    }
    *runs = std::move(next);
  }
  if (!runs->empty()) {
    RETURN_IF_FAIL(
        RunKWaySpillMergePass(*runs, kc, order_specs, max_emit, emit_entry));
    runs->clear();
  }
  return Status::kSuccess;
}

ExternalKeyedSorter::ExternalKeyedSorter(std::vector<SortKeyOrder> order_specs,
                                         bool bounded_requested,
                                         size_t topn_capacity,
                                         bool top1_with_ties)
    : order_specs_(std::move(order_specs)),
      bounded_requested_(bounded_requested),
      top1_with_ties_(top1_with_ties && !order_specs_.empty()),
      topn_capacity_(topn_capacity) {
  use_bounded_heap_ =
      !top1_with_ties_ && bounded_requested && topn_capacity <= 1000000 &&
      (topn_capacity <= 4096 ||
       QueryMemoryBudget::Global().CanReserve(topn_capacity * 160));
}

Status ExternalKeyedSorter::Add(KeyedRow keyed) {
  if (keyed.keys.size() != order_specs_.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "keyed row key count does not match sort keys");
  }
  RETURN_IF_FAIL(ObserveSortKeys(order_specs_, keyed.keys));
  keyed.sequence = next_sequence_++;
  const size_t eb = EstimateKeyedRowBytes(keyed);
  auto& budget = QueryMemoryBudget::Global();
  auto append_mem = [&] {
    buffered_bytes_ += eb;
    sortable_.push_back(std::move(keyed));
  };
  auto drop_mode = [&](bool* flag) {
    *flag = false;
    return FlushRun();
  };
  if (top1_with_ties_) {
    if (!sortable_.empty()) {
      const int cmp =
          CompareKeyVectors(order_specs_, keyed.keys, sortable_.front().keys);
      if (cmp > 0) {
        return Status::kSuccess;
      }
      if (cmp < 0) {
        ClearInMemory();
      }
    }
    if ((budget.Unlimited() || !sortable_.empty() || budget.CanReserve(eb)) &&
        charge_.TryAdd(eb)) {
      append_mem();
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(drop_mode(&top1_with_ties_));
  }
  if (use_bounded_heap_) {
    const auto prec = [&](const KeyedRow& a, const KeyedRow& b) {
      return KeyedRowPrecedes(order_specs_, a, b);
    };
    if (sortable_.size() < topn_capacity_) {
      if (charge_.TryAdd(eb)) {
        append_mem();
        std::push_heap(sortable_.begin(), sortable_.end(), prec);
        return Status::kSuccess;
      }
      RETURN_IF_FAIL(drop_mode(&use_bounded_heap_));
    } else if (topn_capacity_ != 0 && prec(keyed, sortable_.front())) {
      if (AdjustChargeDelta(charge_, &buffered_bytes_,
                            EstimateKeyedRowBytes(sortable_.front()), eb)) {
        std::pop_heap(sortable_.begin(), sortable_.end(), prec);
        sortable_.back() = std::move(keyed);
        std::push_heap(sortable_.begin(), sortable_.end(), prec);
        return Status::kSuccess;
      }
      RETURN_IF_FAIL(drop_mode(&use_bounded_heap_));
    } else {
      return Status::kSuccess;
    }
  }
  if (!sortable_.empty()) {
    const size_t target =
        budget.Unlimited()
            ? std::numeric_limits<size_t>::max()
            : std::max<size_t>(size_t{4} << 20, budget.Limit() / 4);
    if (buffered_bytes_ + eb > target ||
        (!budget.Unlimited() &&
         !budget.CanReserve(eb + (buffered_bytes_ / 4)))) {
      RETURN_IF_FAIL(FlushRun());
    }
  }
  if (!charge_.TryAdd(eb)) {
    RETURN_IF_FAIL(FlushRun());
    if (!charge_.TryAdd(eb)) {
      return FlushKeyedSliceToRuns(std::span(&keyed, 1), &sorted_runs_);
    }
  }
  append_mem();
  return Status::kSuccess;
}

void ExternalKeyedSorter::SortInMemory() {
  if (top1_with_ties_) {
    return;
  }
  const auto prec = [&](const KeyedRow& a, const KeyedRow& b) {
    return KeyedRowPrecedes(order_specs_, a, b);
  };
  if (use_bounded_heap_) {
    std::ranges::sort(sortable_, prec);
  } else {
    std::ranges::stable_sort(sortable_, prec);
  }
}

void ExternalKeyedSorter::ClearInMemory() {
  std::vector<KeyedRow>().swap(sortable_);
  buffered_bytes_ = 0;
  charge_.ReleaseAll();
}

Status ExternalKeyedSorter::FlushRun() {
  if (sortable_.empty()) {
    return Status::kSuccess;
  }
  std::ranges::stable_sort(sortable_,
                           [&](const KeyedRow& a, const KeyedRow& b) {
                             return KeyedRowPrecedes(order_specs_, a, b);
                           });
  const size_t lim = bounded_requested_
                         ? std::min(sortable_.size(), topn_capacity_)
                         : sortable_.size();
  RETURN_IF_FAIL(
      FlushKeyedSliceToRuns(std::span(sortable_.data(), lim), &sorted_runs_));
  ClearInMemory();
  return Status::kSuccess;
}

Status ExternalKeyedSorter::EmitSortedWithTiesImpl(
    size_t offset, size_t limit, bool has_limit,
    const std::function<Status(Row&&)>& emit_row) {
  const size_t end =
      has_limit ? SatAdd(offset, limit) : std::numeric_limits<size_t>::max();
  size_t seen = 0;
  std::vector<Value> boundary;
  bool has_boundary = false;
  auto accept = [&](KeyedRow&& entry) -> StatusOr<bool> {
    const size_t idx = seen++;
    if (idx < offset) {
      return true;
    }
    if (has_limit && idx >= end) {
      if (!has_boundary ||
          !KeyedRowKeysEqual(order_specs_, boundary, entry.keys)) {
        return false;
      }
    } else if (has_limit && idx == end - 1) {
      boundary = std::move(entry.keys);
      has_boundary = true;
    }
    RETURN_IF_FAIL(emit_row(std::move(entry.row)));
    return true;
  };
  if (sorted_runs_.empty()) {
    SortInMemory();
    for (KeyedRow& entry : sortable_) {
      ASSIGN_OR_RETURN(bool, keep, (accept(std::move(entry))));
      if (!keep) {
        break;
      }
    }
    ClearInMemory();
    return Status::kSuccess;
  }
  RETURN_IF_FAIL(FlushRun());
  return MergeKeyedSpillRunsWithEntries(order_specs_, &sorted_runs_,
                                        std::nullopt, accept);
}

StatusOr<Relation> DistinctOf(Relation input,
                              const std::vector<Expression>& distinct_on,
                              TransactionContext* ctx, const Scope* outer,
                              const CteMap* ctes) {
  WorkTableIndex seen;
  Relation out;
  out.schema = input.schema;
  CopyExecutionStats(&out, input);
  RETURN_IF_FAIL(input.FinishSpill());
  Status err = Status::kSuccess;
  size_t steps = 0;
  const Status iter = input.ForEachRow([&](const Row& row) {
    if (err != Status::kSuccess) {
      return;
    }
    if ((steps++ & 4095U) == 0U) {
      err = Transaction::CheckThreadStatementTimeout();
      if (err != Status::kSuccess) {
        return;
      }
    }
    if (distinct_on.empty()) {
      Row canon = row;
      for (Value& v : canon.values_) {
        v = CanonicalDistinctValue(v);
      }
      if (seen.Insert(canon)) {
        out.AddRow(std::move(canon));
      }
      return;
    }
    std::vector<Value> keys;
    keys.reserve(distinct_on.size());
    for (const auto& expr : distinct_on) {
      auto v = EvalInScope(ctx, ctes, outer, input.schema, row, expr);
      if (!v.HasValue()) {
        err = v.GetStatus();
        return;
      }
      keys.push_back(CanonicalDistinctValue(v.MoveValue()));
    }
    if (seen.Insert(Row(std::move(keys)))) {
      out.AddRow(row);
    }
  });
  RETURN_IF_FAIL(err != Status::kSuccess ? err : iter);
  RETURN_IF_FAIL(out.FinishSpill());
  return out;
}

namespace {
struct ResolvedOrderByKeys {
  std::vector<Expression> exprs;
  std::vector<SortKeyOrder> specs;
  std::vector<std::optional<slot_t>> direct;
  bool all_direct{false};
};

StatusOr<ResolvedOrderByKeys> ResolveOrderByKeys(const SelectStatement& stmt,
                                                 const Schema& schema) {
  const auto& ob = stmt.OrderBy();
  ResolvedOrderByKeys res;
  res.exprs.reserve(ob.size());
  res.specs.reserve(ob.size());
  res.direct.reserve(ob.size());
  res.all_direct = !ob.empty();
  for (const auto& term : ob) {
    std::optional<slot_t> col;
    if (!term.ordinal_resolved) {
      bool invalid = false;
      col = TryResolveOrdinalSlot(term.expression, schema.ColumnCount(),
                                  &invalid);
      if (invalid) {
        return StatusError(StatusCode::kInvalidArgument,
                           "ORDER BY ordinal out of range");
      }
    }
    if (!col) {
      col = DirectColOffset(term.expression, schema);
    }
    res.all_direct &= col.has_value();
    res.exprs.push_back(term.expression);
    res.specs.emplace_back(term.ascending, term.nulls_first,
                           CollationOfExpression(term.expression));
    res.direct.push_back(col);
  }
  return res;
}

StatusOr<bool> TryMaterializeIfFits(Relation* r) {
  if (r->HasSpill() ||
      (r->HasColumnarOnly() &&
       !QueryMemoryBudget::Global().CanReserve(r->TotalRows() * 160))) {
    return false;
  }
  RETURN_IF_FAIL(r->EnsureRowsMaterializedChecked());
  return !r->HasSpill() && !r->HasColumnarOnly();
}

std::optional<std::vector<ColumnarTopNKey>> BuildColumnarTopNKeys(
    const ResolvedOrderByKeys& res, const Schema& schema, const Scope* outer) {
  std::vector<ColumnarTopNKey> out;
  out.reserve(res.specs.size());
  for (size_t i = 0; i < res.exprs.size(); ++i) {
    if (const std::optional<slot_t> d = res.direct[i]) {
      out.push_back(ColumnarTopNKey::Direct(*d));
      continue;
    }
    const Expression& key = res.exprs[i];
    if (outer != nullptr || !key || ContainsQuery(key) ||
        ContainsAggregate(key) || ContainsParameterSlot(key) ||
        !BytecodeEnabled() || !IsScalarBytecodeCompilable(key)) {
      return std::nullopt;
    }
    const bool cols_ok =
        std::ranges::all_of(key->TouchedColumns(), [&](const ColumnName& cn) {
          const auto off = LocalColumnOffset(schema, cn);
          return off && cn.name != "*" &&
                 cn.name.find('.') == std::string::npos &&
                 cn.schema.find('.') == std::string::npos &&
                 IdentifierEquals(schema.GetColumn(*off).Name().name, cn.name);
        });
    if (!cols_ok) {
      return std::nullopt;
    }
    auto prog = BytecodeCompiler::CompileRowCached(
        key, schema, BytecodeCompiler::Context::kValue);
    if (!prog || !prog->FastInterpretable()) {
      return std::nullopt;
    }
    out.push_back(ColumnarTopNKey::Computed(
        std::move(*prog), ProjectionExpressionColumn("", key, schema)));
  }
  return out;
}

StatusOr<bool> TryEncodedDirectSort(const ResolvedOrderByKeys& res,
                                    Relation* output, size_t keep,
                                    bool col_bounded, TransactionContext& ctx,
                                    ClockPt begin) {
  const auto& rows = output->rows;
  const size_t n = rows.size(), nk = res.specs.size();
  if (n < 256 || nk == 0) {
    return false;
  }
  auto can_enc = [&](size_t oi) noexcept {
    if (oi >= nk || !res.direct[oi] ||
        res.specs[oi].KeyCollation() == Collation::kCaseInsensitive ||
        *res.direct[oi] >= output->schema.ColumnCount()) {
      return false;
    }
    const Column& c = output->schema.GetColumn(*res.direct[oi]);
    return !c.IsUnsigned() && (oi != 2 || c.Type() != VT::kDouble) &&
           (c.Type() == VT::kInt64 || c.Type() == VT::kDate ||
            c.Type() == VT::kDouble || c.Type() == VT::kVarChar);
  };
  if (!can_enc(0)) {
    return false;
  }
  const size_t enc_n = can_enc(1) ? (can_enc(2) ? 3 : 2) : 1;
  const std::array<slot_t, 3> cols = {
      res.direct[0].value_or(0),
      enc_n >= 2 ? res.direct[1].value_or(0) : slot_t{0},
      enc_n == 3 ? res.direct[2].value_or(0) : slot_t{0}};
  std::array<bool, 3> ex = {true, enc_n >= 2 || nk == 1, nk <= enc_n};
  bool bail = false;
  struct SortEntry {
    uint64_t k0, k1;
    uint32_t idx, k2;
  };
  std::vector<SortEntry> entries(n);
  for (size_t i = 0; i < n; ++i) {
    const Row& r = rows[i];
    entries[i] = SortEntry{
        .k0 = EncodeSortableKeyPrefix<uint64_t>(r[cols[0]], res.specs[0],
                                                ex.data(), &bail),
        .k1 = enc_n >= 2 ? EncodeSortableKeyPrefix<uint64_t>(
                               r[cols[1]], res.specs[1], &ex[1], &bail)
                         : 0ULL,
        .idx = static_cast<uint32_t>(i),
        .k2 = enc_n == 3 ? EncodeSortableKeyPrefix<uint32_t>(
                               r[cols[2]], res.specs[2], &ex[2], &bail)
                         : 0U};
    if (bail) [[unlikely]] {
      return false;
    }
  }
  const bool full = ex[0] && ex[1] && ex[2] && nk <= enc_n;
  const size_t start_i = !ex[0] ? 0 : (!ex[1] ? 1 : (!ex[2] ? 2 : 3));
  auto prec = [&](const SortEntry& a, const SortEntry& b) {
    if (a.k0 != b.k0) {
      return a.k0 < b.k0;
    }
    if (ex[0] && a.k1 != b.k1) {
      return a.k1 < b.k1;
    }
    if (ex[0] && ex[1] && a.k2 != b.k2) {
      return a.k2 < b.k2;
    }
    if (!full) {
      if (const int c = CompareDirectRows(res.specs, res.direct, rows[a.idx],
                                          rows[b.idx], start_i);
          c != 0) {
        return c < 0;
      }
    }
    return a.idx < b.idx;
  };
  if (col_bounded && keep < n) {
    std::partial_sort(entries.begin(),
                      entries.begin() + static_cast<std::ptrdiff_t>(keep),
                      entries.end(), prec);
  } else if (!platform::EnvTruthy("TINYLAMB_DISABLE_RADIX_SORT") && n >= 1024 &&
             ex[0]) {
    auto kfn = [](const SortEntry& e) noexcept { return e.k0; };
    if (!full || nk > 1) {
      StableRadixSortByUint64KeyAndTieBreak(entries, kfn, prec);
    } else {
      StableRadixSortByUint64Key(entries, kfn);
    }
  } else {
    std::sort(entries.begin(), entries.end(), prec);
  }
  RETURN_IF_FAIL(FinishSortedOutput(
      output, keep, [&](size_t i) { return entries[i].idx; }, ctx, begin,
      col_bounded ? TopNStat{std::pair{keep, n}} : std::nullopt));
  return true;
}
}  // namespace

StatusOr<bool> TryDistinctOnOrderedWinners(TransactionContext& context,
                                           const SelectStatement& statement,
                                           Relation* output, const Scope* outer,
                                           const CteMap& ctes) {
  if (platform::EnvTruthy("TINYLAMB_DISABLE_DISTINCT_ON_TOP1") ||
      output == nullptr || statement.OrderBy().empty() ||
      statement.DistinctOn().empty()) {
    return false;
  }
  RETURN_IF_FAIL(output->FinishSpill());
  ASSIGN_OR_RETURN(bool, ready, TryMaterializeIfFits(output));
  if (!ready) {
    return false;
  }
  const auto begin = Clock::now();
  ASSIGN_OR_RETURN(ResolvedOrderByKeys, res,
                   ResolveOrderByKeys(statement, output->schema));
  const size_t n = output->rows.size();
  if (n == 0) {
    return true;
  }
  const auto& dist = statement.DistinctOn();
  std::vector<std::optional<slot_t>> dist_cols;
  dist_cols.reserve(dist.size());
  for (const Expression& e : dist) {
    dist_cols.push_back(DirectColOffset(e, output->schema));
  }
  struct Winner {
    std::vector<Value> keys;
    size_t idx{0};
  };
  std::unordered_map<Row, Winner, WorkTableRowHash, WorkTableRowEqual> winners;
  winners.reserve(std::min<size_t>(n, 4096));
  std::vector<Value> ok(res.exprs.size()), dk(dist.size());
  for (size_t ri = 0; ri < n; ++ri) {
    const Row& row = output->rows[ri];
    RETURN_IF_FAIL(EvaluateOrderKeysForRow(row, output->schema, outer, context,
                                           ctes, res.exprs, res.direct, &ok));
    RETURN_IF_FAIL(ObserveSortKeys(res.specs, ok));
    RETURN_IF_FAIL(EvaluateOrderKeysForRow(row, output->schema, outer, context,
                                           ctes, dist, dist_cols, &dk));
    for (Value& v : dk) {
      v = CanonicalDistinctValue(v);
    }
    auto [it, ins] =
        winners.try_emplace(Row(dk), Winner{.keys = ok, .idx = ri});
    if (!ins && CompareKeyVectors(res.specs, ok, it->second.keys) < 0) {
      it->second = Winner{.keys = ok, .idx = ri};
    }
  }
  std::vector<Winner> ordered;
  ordered.reserve(winners.size());
  for (auto& [_, w] : winners) {
    ordered.push_back(std::move(w));
  }
  winners.clear();
  std::ranges::sort(ordered, [&](const Winner& a, const Winner& b) {
    const int c = CompareKeyVectors(res.specs, a.keys, b.keys);
    return c != 0 ? (c < 0) : (a.idx < b.idx);
  });
  RETURN_IF_FAIL(FinishSortedOutput(
      output, ordered.size(), [&](size_t i) { return ordered[i].idx; }, context,
      begin));
  return true;
}

Status ApplyOrderBy(TransactionContext& context,
                    const SelectStatement& statement, Relation* output,
                    const Scope* outer, const CteMap& ctes,
                    bool allow_bounded) {
  const auto begin = Clock::now();
  ASSIGN_OR_RETURN(ResolvedOrderByKeys, res,
                   ResolveOrderByKeys(statement, output->schema));
  RETURN_IF_FAIL(output->FinishSpill());
  const bool col_bounded =
      allow_bounded && statement.HasLimit() && !statement.WithTies() &&
      statement.Offset() <=
          std::numeric_limits<size_t>::max() - statement.Limit();
  const size_t raw_keep =
      col_bounded ? statement.Offset() + statement.Limit() : 0;
  if (!output->HasSpill() && output->HasColumnarOnly() && col_bounded &&
      !res.specs.empty()) {
    if (auto ckeys = BuildColumnarTopNKeys(res, output->schema, outer)) {
      const size_t total_in = output->columnar->total_rows;
      ASSIGN_OR_RETURN(ColumnarTopNResult, topn,
                       TryColumnarBoundedTopN(*output->columnar, output->schema,
                                              output->schema, {}, *ckeys,
                                              res.specs, raw_keep));
      if (topn) {
        output->SetColumnarTable(std::move(topn->first), topn->second);
        RecordSortStats(context, begin,
                        std::pair{std::min(total_in, raw_keep), total_in},
                        total_in > 0);
        return Status::kSuccess;
      }
    }
  }
  ASSIGN_OR_RETURN(bool, materialized, TryMaterializeIfFits(output));
  if (materialized && allow_bounded && statement.HasLimit() &&
      statement.Limit() == 1 && statement.Offset() == 0 &&
      statement.WithTies() && output->rows.size() > 1 && !res.specs.empty()) {
    std::vector<Value> best, cur(res.exprs.size());
    std::vector<size_t> winners;
    const size_t n = output->rows.size();
    winners.reserve(n);
    for (size_t ri = 0; ri < n; ++ri) {
      if ((ri & 4095U) == 0U) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      RETURN_IF_FAIL(EvaluateOrderKeysForRow(output->rows[ri], output->schema,
                                             outer, context, ctes, res.exprs,
                                             res.direct, &cur));
      RETURN_IF_FAIL(ObserveSortKeys(res.specs, cur));
      const int cmp =
          winners.empty() ? -1 : CompareKeyVectors(res.specs, cur, best);
      if (cmp < 0) {
        best = cur;
        winners.assign(1, ri);
      } else if (cmp == 0) {
        winners.push_back(ri);
      }
    }
    return FinishSortedOutput(
        output, winners.size(), [&](size_t i) { return winners[i]; }, context,
        begin, std::pair{size_t{1}, n});
  }
  if (materialized && res.all_direct &&
      output->rows.size() <= std::numeric_limits<uint32_t>::max()) {
    const size_t n = output->rows.size();
    const size_t keep = col_bounded ? std::min(n, raw_keep) : n;
    for (size_t k = 0; k < res.specs.size(); ++k) {
      const std::optional<slot_t> col = res.direct[k];
      if (!col) {
        return StatusError(StatusCode::kRuntimeError,
                           "direct sort key column is missing");
      }
      for (const Row& row : output->rows) {
        RETURN_IF_FAIL(res.specs[k].Observe(row[*col]));
      }
    }
    ASSIGN_OR_RETURN(
        bool, done,
        TryEncodedDirectSort(res, output, keep, col_bounded, context, begin));
    if (done) {
      return Status::kSuccess;
    }
    std::vector<uint32_t> order(n);
    for (size_t i = 0; i < n; ++i) {
      order[i] = static_cast<uint32_t>(i);
    }
    auto prec = [&](uint32_t a, uint32_t b) {
      const int c = CompareDirectRows(res.specs, res.direct, output->rows[a],
                                      output->rows[b]);
      return c != 0 ? (c < 0) : (a < b);
    };
    if (col_bounded && keep < n) {
      std::partial_sort(order.begin(),
                        order.begin() + static_cast<std::ptrdiff_t>(keep),
                        order.end(), prec);
    } else {
      std::ranges::stable_sort(order, prec);
    }
    return FinishSortedOutput(
        output, keep, [&](size_t i) { return order[i]; }, context, begin,
        col_bounded ? TopNStat{std::pair{keep, n}} : std::nullopt);
  }
  ExternalKeyedSorter sorter(res.specs, col_bounded, raw_keep);
  Status err{Status::kSuccess};
  const Status iter = output->ForEachRow([&](const Row& row) {
    if (err != Status::kSuccess) {
      return;
    }
    std::vector<Value> keys(res.exprs.size());
    err = EvaluateOrderKeysForRow(row, output->schema, outer, context, ctes,
                                  res.exprs, res.direct, &keys);
    if (err == Status::kSuccess) {
      err = sorter.Add(KeyedRow{.keys = std::move(keys), .row = row});
    }
  });
  RETURN_IF_FAIL(err != Status::kSuccess ? err : iter);
  output->ResetContents();
  RETURN_IF_FAIL(sorter.EmitSorted([&](Row&& row) {
    output->AddRow(std::move(row));
    return Status::kSuccess;
  }));
  RETURN_IF_FAIL(output->FinishSpill());
  RecordSortStats(
      context, begin,
      sorter.UsedBoundedHeap()
          ? TopNStat{std::pair{std::min(sorter.TotalInputRows(), raw_keep),
                               sorter.TotalInputRows()}}
          : std::nullopt);
  return Status::kSuccess;
}

StatusOr<Relation> LimitedRows(const SelectStatement& statement,
                               Relation&& input, TransactionContext* context,
                               const Scope* outer, const CteMap* ctes) {
  Relation limited;
  limited.schema = input.schema;
  CopyExecutionStats(&limited, input);
  RETURN_IF_FAIL(input.FinishSpill());
  const size_t total = input.TotalRows();
  const size_t begin = std::min(statement.Offset(), total);
  const size_t avail = total - begin;
  const size_t count = (statement.Limit() == 0 && !statement.HasLimit())
                           ? avail
                           : std::min(statement.Limit(), avail);
  if (count > 0 && (!statement.WithTies() || statement.OrderBy().empty() ||
                    count == avail)) {
    if (!input.HasSpill()) {
      if (begin == 0 && count >= total) {
        return std::move(input);
      }
      if (input.HasColumnarOnly()) {
        ASSIGN_OR_RETURN(std::shared_ptr<ColumnarTable>, sliced,
                         TrySliceColumnarTable(*input.columnar, begin, count));
        limited.SetColumnarTable(std::move(sliced), input.uniform_cell_types);
        return limited;
      }
      if (input.HasSharedRowsOnly()) {
        const auto rows = input.InMemoryRows();
        for (size_t i = 0; i < count; ++i) {
          limited.AddRow(rows[begin + i]);
        }
      } else if (begin == 0) {
        input.rows.resize(count);
        return std::move(input);
      } else {
        input.ReleaseCharge();
        for (size_t i = 0; i < count; ++i) {
          limited.AddRow(std::move(input.rows[begin + i]));
        }
      }
    } else {
      size_t seen = 0;
      RETURN_IF_FAIL(input.ForEachRowBounded(begin + count, [&](const Row& r) {
        if (seen++ >= begin) {
          limited.AddRow(r);
        }
      }));
    }
    RETURN_IF_FAIL(limited.FinishSpill());
    return limited;
  }
  if (count == 0) {
    RETURN_IF_FAIL(limited.FinishSpill());
    return limited;
  }

  struct TieKey {
    std::optional<size_t> col;
    Collation coll{Collation::kNone};
    bool has_coll{false};
    Expression expr;
  };
  const auto& sl = statement.SelectList();
  const size_t ncols = input.schema.ColumnCount();
  auto is_star = [](const NamedExpression& it) {
    return it.expression && it.expression->Type() == TT::kColumnValue &&
           it.expression->AsColumnValue().GetColumnName().name == "*";
  };
  std::vector<std::optional<size_t>> out_pos(sl.size());
  size_t first_star = 0;
  while (first_star < sl.size() && !is_star(sl[first_star])) {
    if (first_star < ncols) {
      out_pos[first_star] = first_star;
    }
    ++first_star;
  }
  for (size_t i = sl.size(), sfx = 0;
       i > first_star + 1 && !is_star(sl[i - 1]) && sfx < ncols; --i) {
    out_pos[i - 1] = ncols - 1 - sfx++;
  }
  auto find_pos = [&](auto&& pred) -> std::optional<size_t> {
    for (size_t i = 0; i < sl.size(); ++i) {
      if (out_pos[i] && pred(sl[i])) {
        return out_pos[i];
      }
    }
    return std::nullopt;
  };
  std::vector<TieKey> tie_keys;
  tie_keys.reserve(statement.OrderBy().size());
  for (const auto& term : statement.OrderBy()) {
    TieKey spec;
    spec.expr = term.expression;
    bool ignored = false;
    if (!term.ordinal_resolved && term.expression) {
      if (const auto ord =
              TryResolveOrdinalSlot(term.expression, ncols, &ignored)) {
        spec.col = *ord;
        if (const auto col = AsCollatedOrdinal(term.expression)) {
          spec.has_coll = true;
          spec.coll = CollationOfSpec(col->spec).value_or(Collation::kNone);
        }
        tie_keys.push_back(std::move(spec));
        continue;
      }
    }
    if (term.expression) {
      Expression unwrapped = term.expression;
      Collation exp_col = Collation::kNone;
      if (unwrapped->Type() == TT::kFunctionCallExp) {
        const auto& call = unwrapped->AsFunctionCallExpression();
        if (call.FuncName() == "collate" && call.Args().size() == 2 &&
            call.Args()[0]) {
          if (const Collation sc = CollationOfExpression(term.expression);
              sc != Collation::kNone) {
            unwrapped = call.Args()[0];
            exp_col = sc;
          }
        }
      }
      if (!term.ordinal_resolved && unwrapped->Type() == TT::kColumnValue &&
          unwrapped->AsColumnValue().GetColumnName().schema.empty()) {
        const auto& nm = unwrapped->AsColumnValue().GetColumnName().name;
        spec.col = find_pos([&](const NamedExpression& it) {
          return !it.name.empty() && IdentifierEquals(it.name, nm);
        });
      }
      if (!spec.col) {
        const std::string ustr = unwrapped->ToString();
        spec.col = find_pos([&](const NamedExpression& it) {
          return it.expression && it.expression->ToString() == ustr;
        });
      }
      if (spec.col && exp_col != Collation::kNone) {
        spec.has_coll = true;
        spec.coll = exp_col;
      }
    }
    tie_keys.push_back(std::move(spec));
  }
  const size_t end = begin + count;
  size_t seen = 0;
  Row boundary;
  Status err{Status::kSuccess};
  const Status read = input.ForEachRowBounded(total, [&](const Row& row) {
    const size_t idx = seen++;
    if (idx < begin) {
      return true;
    }
    if (idx >= end) {
      for (const TieKey& k : tie_keys) {
        if (k.col && *k.col < boundary.values_.size() &&
            *k.col < row.values_.size()) {
          const Value &a = boundary.values_[*k.col], &b = row.values_[*k.col];
          if (k.has_coll ? (CompareUnderCollation(a, b, k.coll) != 0)
                         : !EqualUnderCollation(a, b)) {
            return false;
          }
          continue;
        }
        auto v0 =
            EvalInScope(context, ctes, outer, input.schema, boundary, k.expr);
        auto v1 = EvalInScope(context, ctes, outer, input.schema, row, k.expr);
        if (!v0.HasValue() || !v1.HasValue()) {
          err = !v0.HasValue() ? v0.GetStatus() : v1.GetStatus();
          return false;
        }
        if (!EqualUnderCollation(v0.Value(), v1.Value())) {
          return false;
        }
      }
    } else if (idx == end - 1) {
      boundary = row;
    }
    limited.AddRow(row);
    return limited.GetStatus().ok();
  });
  RETURN_IF_FAIL(err != Status::kSuccess ? err : read);
  RETURN_IF_FAIL(limited.FinishSpill());
  return limited;
}

}  // namespace tinylamb::relational_detail
