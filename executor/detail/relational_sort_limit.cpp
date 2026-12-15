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

namespace rg = std::ranges;
using Clock = std::chrono::steady_clock;
using TopNStat = std::optional<std::pair<size_t, size_t>>;
using TT = TypeTag;
using VT = ValueType;
using AT = AggregationType;
using ClockPt = Clock::time_point;
using Expr = Expression;
using Stmt = SelectStatement;
template <typename T>
using Opt = std::optional<T>;
constexpr size_t kMaxSize = std::numeric_limits<size_t>::max();

struct KeyedLess {
  const std::vector<SortKeyOrder>& specs;
  bool operator()(const KeyedRow& a, const KeyedRow& b) const {
    return KeyedRowPrecedes(specs, a, b);
  }
};

size_t SatAdd(size_t a, size_t b) noexcept {
  return a > kMaxSize - b ? kMaxSize : a + b;
}
Opt<slot_t> DirectCol(const Expr& e, const Schema& s) {
  if (e && e->Type() == TT::kColumnValue) {
    if (const auto off =
            LocalColumnOffset(s, e->AsColumnValue().GetColumnName())) {
      return static_cast<slot_t>(*off);
    }
  }
  return std::nullopt;
}
StatusOr<Value> EvalInScope(TransactionContext* ctx, const CteMap* ctes,
                            const Scope* outer, const Schema& s, const Row& r,
                            const Expr& e) {
  Scope sc{.row = &r, .schema = &s, .outer = outer};
  return ctx != nullptr && ctes != nullptr
             ? TryEvaluate(e, sc, nullptr, *ctx, *ctes)
             : e->TryEvaluate(r, s);
}
bool AdjustChargeDelta(QueryMemoryCharge& chg, size_t* tracked, size_t old_b,
                       size_t new_b) {
  if (new_b > old_b) {
    if (!chg.TryAdd(new_b - old_b)) {
      return false;
    }
    *tracked += new_b - old_b;
  } else if (old_b > new_b) {
    chg.Release(old_b - new_b);
    *tracked -= std::min(*tracked, old_b - new_b);
  }
  return true;
}
Status FlushSlice(std::span<KeyedRow> slice, std::vector<SpillFile>* runs) {
  SpillFile run;
  for (KeyedRow& item : slice) {
    RETURN_IF_FAIL(run.Append(EncodeKeyedRunRow(std::move(item))));
  }
  RETURN_IF_FAIL(run.FinishWriting());
  runs->push_back(std::move(run));
  return Status::kSuccess;
}
bool ParseU64(std::string_view sv, uint64_t* out) noexcept {
  sv = TrimAsciiWhitespace(sv);
  const auto [ptr, ec] =
      std::from_chars(sv.data(), sv.data() + sv.size(), *out);
  return !sv.empty() && ec == std::errc{} && ptr == sv.data() + sv.size();
}
Opt<slot_t> OrdinalSlot(const Expr& e, size_t ncols, bool* oor) {
  *oor = false;
  Opt<int64_t> ord;
  if (e) {
    if (const auto col = AsCollatedOrdinal(e)) {
      ord = col->ordinal;
    } else if (e->Type() == TT::kConstantValue &&
               dynamic_cast<const ParameterSlot*>(e.get()) == nullptr) {
      if (const Value& v = e->AsConstantValue().GetValue();
          v.type == VT::kInt64 && !v.IsNull()) {
        ord = v.value.int_value;
      }
    }
  }
  if (!ord) {
    return std::nullopt;
  }
  if (*ord < 1 || std::cmp_greater(*ord, ncols)) {
    *oor = true;
    return std::nullopt;
  }
  return static_cast<slot_t>(*ord - 1);
}

int CmpKeys(std::span<const SortKeyOrder> specs, std::span<const Value> l,
            std::span<const Value> r) {
  for (size_t k = 0; k < specs.size(); ++k) {
    if (const int c = specs[k].Compare(l[k], r[k]); c != 0) {
      return c;
    }
  }
  return 0;
}

int CmpDirect(std::span<const SortKeyOrder> specs,
              std::span<const Opt<slot_t>> cols, const Row& a, const Row& b,
              size_t start = 0) {
  for (size_t i = start; i < specs.size(); ++i) {
    if (const Opt<slot_t> c = cols[i]) {
      if (const int cmp = specs[i].Compare(a[*c], b[*c]); cmp != 0) {
        return cmp;
      }
    }
  }
  return 0;
}

Status EvalRowKeys(const Row& row, const Schema& s, const Scope* outer,
                   TransactionContext& ctx, const CteMap& ctes,
                   std::span<const Expr> exprs,
                   std::span<const Opt<slot_t>> cols, std::vector<Value>* out) {
  Scope sc{.row = &row, .schema = &s, .outer = outer};
  for (size_t k = 0; k < exprs.size(); ++k) {
    if (const Opt<slot_t> c = cols[k]) {
      (*out)[k] = row[*c];
    } else {
      ASSIGN_OR_RETURN(Value, kv,
                       TryEvaluate(exprs[k], sc, nullptr, ctx, ctes));
      (*out)[k] = std::move(kv);
    }
  }
  return Status::kSuccess;
}

void RecordSortStats(TransactionContext& ctx, ClockPt begin,
                     TopNStat topn = {}) {
  if (auto* rt = ctx.execution_runtime()) {
    if (topn) {
      ++rt->topn_finish_uses;
      rt->topn_finish_capacity = topn->first;
      rt->topn_finish_input_rows = topn->second;
    }
    rt->sort_ms += ElapsedMs(begin);
  }
}

template <typename Uint>
Uint EncKeyPfx(const Value& v, const SortKeyOrder& spec, bool* exact,
               bool* bail_out) noexcept {
  constexpr size_t kB = sizeof(Uint);
  constexpr Uint kMsb = Uint{1} << ((kB * 8) - 1);
  if (v.IsNull()) {
    return spec.NullsFirst() ? Uint{0} : ~Uint{0};
  }
  auto bail = [&]() noexcept -> Uint {
    *bail_out = true;
    *exact = false;
    return kMsb;
  };
  auto clamp = [&](Uint u) noexcept -> Uint {
    u = spec.Ascending() ? u : ~u;
    if (u == Uint{0} || u == ~Uint{0}) {
      *exact = false;
      u = u == Uint{0} ? Uint{1} : (~Uint{0} - Uint{1});
    }
    return u;
  };
  if (v.type == VT::kInt64 || v.type == VT::kDate) {
    if (v.IsUnsigned()) {
      return bail();
    }
    if constexpr (kB == 4) {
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
  if constexpr (kB == 8) {
    if (v.type == VT::kDouble) {
      const double d = v.value.double_value;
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
    for (size_t b = 0; b < std::min(sv.size(), kB); ++b) {
      const auto ch = static_cast<uint8_t>(sv[b]);
      *exact &= (ch != 0);
      pfx |= static_cast<Uint>(ch) << ((kB - 1 - b) * 8);
    }
    *exact &= (sv.size() <= kB);
    return clamp(pfx);
  }
  return bail();
}

template <typename IdxFn>
Status FinishSorted(Relation* out, size_t keep, IdxFn&& idx_at,
                    TransactionContext& ctx, ClockPt begin,
                    TopNStat topn = {}) {
  std::vector<Row> old;
  old.swap(out->rows);
  out->ResetContents();
  out->rows.reserve(keep);
  for (size_t i = 0; i < keep; ++i) {
    out->AddRow(std::move(old[idx_at(i)]));
  }
  RETURN_IF_FAIL(out->FinishSpill());
  RecordSortStats(ctx, begin, topn);
  return Status::kSuccess;
}

Status RunMergePass(std::span<SpillFile> runs, size_t kc,
                    const std::vector<SortKeyOrder>& specs, Opt<size_t> max_n,
                    const std::function<StatusOr<bool>(KeyedRow&&)>& emit) {
  struct Item {
    KeyedRow entry;
    size_t ridx{0};
  };
  auto gt = [&](const Item& a, const Item& b) {
    return KeyedRowPrecedes(specs, b.entry, a.entry);
  };
  std::vector<SpillFile::RowReader> readers;
  std::vector<Item> heap;
  readers.reserve(runs.size());
  heap.reserve(runs.size());
  auto push = [&](size_t ridx, bool heapify) -> Status {
    Row raw;
    bool has = false;
    RETURN_IF_FAIL(readers[ridx].Next(&raw, &has));
    if (has) {
      ASSIGN_OR_RETURN(KeyedRow, dec, DecodeKeyedRunRow(std::move(raw), kc));
      heap.push_back({std::move(dec), ridx});
      if (heapify) {
        std::push_heap(heap.begin(), heap.end(), gt);
      }
    }
    return Status::kSuccess;
  };
  for (SpillFile& r : runs) {
    ASSIGN_OR_RETURN(SpillFile::RowReader, rd, r.OpenRowReader());
    readers.push_back(std::move(rd));
    RETURN_IF_FAIL(push(readers.size() - 1, false));
  }
  std::make_heap(heap.begin(), heap.end(), gt);
  for (size_t n = 0; !heap.empty() && (!max_n || n < *max_n);) {
    std::pop_heap(heap.begin(), heap.end(), gt);
    Item top = std::move(heap.back());
    heap.pop_back();
    ASSIGN_OR_RETURN(bool, keep, emit(std::move(top.entry)));
    if (!keep || (max_n && ++n >= *max_n)) {
      break;
    }
    RETURN_IF_FAIL(push(top.ridx, true));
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

Column ProjectionExpressionColumn(std::string_view name, const Expr& expr,
                                  const Schema& schema) {
  if (expr->Type() == TT::kColumnValue) {
    if (const int off = schema.Offset(expr->AsColumnValue().GetColumnName());
        off >= 0) {
      return ProjectionDomainColumn(name,
                                    schema.GetColumn(static_cast<size_t>(off)));
    }
    return Column(name, VT::kNull);
  }
  if (expr->Type() == TT::kCastExp) {
    const auto& cast = expr->AsCastExpression();
    Column r(name, cast.TargetValueType());
    const std::string tgt = AsciiToLower(cast.TargetTypeName());
    std::string_view b = TrimAsciiWhitespace(tgt), params;
    if (const size_t op = b.find('('), cl = b.rfind(')');
        op != std::string_view::npos && cl != std::string_view::npos &&
        cl > op) {
      params = TrimAsciiWhitespace(b.substr(op + 1, cl - op - 1));
      b = TrimAsciiWhitespace(b.substr(0, op));
    }
    const bool is_str = b == "string" || b == "varchar" || b == "char";
    r.SetInterval(b == "interval");
    r.SetUnsigned(b.starts_with("uint"));
    if (b == "timestamp" || is_str) {
      r.SetTextDomain(b == "timestamp" ? TextDomain::kTimestamp
                                       : TextDomain::kString);
    }
    constexpr std::array<std::pair<std::string_view, uint8_t>, 6> kBits = {
        {{"int8", 8},
         {"uint8", 8},
         {"int16", 16},
         {"uint16", 16},
         {"int32", 32},
         {"uint32", 32}}};
    if (const auto* it =
            rg::find_if(kBits, [&](auto kv) { return kv.first == b; });
        it != kBits.end()) {
      r.SetIntegerBits(it->second);
    } else if (b == "float32" || b == "float" || b == "real") {
      r.SetDeclaredNumericKind(DeclaredNumericKind::kFloat32);
    } else if (b == "numeric" || b == "decimal" || b == "bignumeric") {
      const bool big = b == "bignumeric";
      r.SetDeclaredNumericKind(big ? DeclaredNumericKind::kBigNumeric
                                   : DeclaredNumericKind::kNumeric);
      if (!params.empty()) {
        const size_t cm = params.find(',');
        const bool hs = cm != std::string_view::npos;
        const auto p_sv =
            TrimAsciiWhitespace(hs ? params.substr(0, cm) : params);
        const bool p_max = p_sv == "max";
        uint64_t p = 0, s = 0;
        if (((p_max && big && hs) ||
             (!p_max && ParseU64(p_sv, &p) && p >= 1 && p <= 76)) &&
            (!hs || (ParseU64(params.substr(cm + 1), &s) && s <= 38))) {
          r.SetNumericParameters(p_max ? 0 : static_cast<uint8_t>(p),
                                 static_cast<uint8_t>(hs ? s : 0));
        }
      }
    }
    uint64_t n = 0;
    if ((is_str || b == "bytes") && !params.empty() && params != "max" &&
        ParseU64(params, &n) && n > 0) {
      r.SetMaxLength(n);
    }
    return r;
  }
  if (expr->Type() == TT::kConstantValue) {
    if (const Value& c = expr->AsConstantValue().GetValue(); !c.IsNull()) {
      Column r(name, c.type);
      r.SetUnsigned(c.IsUnsigned());
      r.SetInterval(c.IsInterval());
      r.SetTextDomain(expr->AsConstantValue().GetTextDomain());
      return r;
    }
    return Column(name, VT::kNull);
  }
  if (expr->Type() == TT::kAggregateExp) {
    const auto& agg = expr->AsAggregateExpression();
    const AT t = agg.GetType();
    constexpr std::array<AT, 8> kInt = {
        AT::kCount, AT::kCountIf, AT::kApproxCountDistinct, AT::kBitAnd,
        AT::kBitOr, AT::kBitXor,  AT::kLogicalAnd,          AT::kLogicalOr};
    if (rg::find(kInt, t) != kInt.end()) {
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

bool IsScalarBytecodeCompilable(const Expr& node) {
  if (!node) {
    return true;
  }
  if (node->Type() == TT::kFunctionCallExp) {
    constexpr std::array<std::string_view, 8> kFns = {
        "coalesce",  "ifnull",      "round",  "substr",
        "substring", "byte_length", "length", "char_length"};
    const auto& fn = node->AsFunctionCallExpression().FuncName();
    if (!rg::any_of(kFns, [&](std::string_view k) {
          return IdentifierEquals(fn, k);
        })) {
      return false;
    }
  }
  return rg::all_of(ExpressionChildren(node), IsScalarBytecodeCompilable);
}

size_t EstimateKeyedRowBytes(const KeyedRow& keyed) {
  size_t b = sizeof(KeyedRow) + (keyed.keys.capacity() * 40) +
             EstimateRowBytesFast(keyed.row);
  for (const Value& k : keyed.keys) {
    b += k.type == VT::kVarChar ? k.value.varchar_value.size() : 0;
  }
  return b;
}

bool KeyedRowPrecedes(const std::vector<SortKeyOrder>& specs, const KeyedRow& l,
                      const KeyedRow& r) {
  const int c = CmpKeys(specs, l.keys, r.keys);
  return c != 0 ? (c < 0) : (l.sequence < r.sequence);
}

Row EncodeKeyedRunRow(KeyedRow&& keyed) {
  std::vector<Value> v;
  v.reserve(keyed.keys.size() + 1 + keyed.row.values_.size());
  v.insert(v.end(), std::make_move_iterator(keyed.keys.begin()),
           std::make_move_iterator(keyed.keys.end()));
  v.emplace_back(static_cast<int64_t>(keyed.sequence));
  v.insert(v.end(), std::make_move_iterator(keyed.row.values_.begin()),
           std::make_move_iterator(keyed.row.values_.end()));
  return Row(std::move(v));
}

StatusOr<KeyedRow> DecodeKeyedRunRow(Row&& enc, size_t key_count) {
  if (key_count >= enc.values_.size()) {
    return StatusError(StatusCode::kCorrupt, "missing spilled sort sequence");
  }
  const Value& seq = enc.values_[key_count];
  if (seq.type != VT::kInt64 || seq.IsUnsigned() || seq.value.int_value < 0) {
    return StatusError(StatusCode::kCorrupt, "invalid spilled sort sequence");
  }
  KeyedRow k;
  k.sequence = static_cast<size_t>(seq.value.int_value);
  const auto mid = enc.values_.begin() + static_cast<std::ptrdiff_t>(key_count);
  k.keys.assign(std::make_move_iterator(enc.values_.begin()),
                std::make_move_iterator(mid));
  k.row.values_.assign(std::make_move_iterator(mid + 1),
                       std::make_move_iterator(enc.values_.end()));
  return k;
}

Status MergeKeyedSpillRunsImpl(
    const std::vector<SortKeyOrder>& specs, std::vector<SpillFile>* runs,
    Opt<size_t> max_emit,
    const std::function<StatusOr<bool>(KeyedRow&&)>& emit) {
  constexpr size_t kFan = 32;
  const size_t kc = specs.size();
  while (runs->size() > kFan) {
    std::vector<SpillFile> next;
    next.reserve((runs->size() + kFan - 1) / kFan);
    for (size_t s = 0; s < runs->size(); s += kFan) {
      const size_t e = std::min(runs->size(), s + kFan);
      SpillFile merged;
      RETURN_IF_FAIL(RunMergePass(
          std::span(runs->data() + s, e - s), kc, specs, max_emit,
          [&](KeyedRow&& entry) -> StatusOr<bool> {
            RETURN_IF_FAIL(merged.Append(EncodeKeyedRunRow(std::move(entry))));
            return true;
          }));
      for (size_t i = s; i < e; ++i) {
        (*runs)[i] = {};
      }
      RETURN_IF_FAIL(merged.FinishWriting());
      next.push_back(std::move(merged));
    }
    *runs = std::move(next);
  }
  if (!runs->empty()) {
    RETURN_IF_FAIL(RunMergePass(*runs, kc, specs, max_emit, emit));
    runs->clear();
  }
  return Status::kSuccess;
}

ExternalKeyedSorter::ExternalKeyedSorter(std::vector<SortKeyOrder> specs,
                                         bool bounded_requested,
                                         size_t topn_capacity, bool ties)
    : order_specs_(std::move(specs)),
      bounded_requested_(bounded_requested),
      top1_with_ties_(ties && !order_specs_.empty()),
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
  auto& bgt = QueryMemoryBudget::Global();
  auto append = [&] {
    buffered_bytes_ += eb;
    sortable_.push_back(std::move(keyed));
  };
  auto drop = [&](bool* flag) {
    *flag = false;
    return FlushRun();
  };
  if (top1_with_ties_) {
    if (!sortable_.empty()) {
      const int c = CmpKeys(order_specs_, keyed.keys, sortable_.front().keys);
      if (c > 0) {
        return Status::kSuccess;
      }
      if (c < 0) {
        ClearInMemory();
      }
    }
    if ((bgt.Unlimited() || !sortable_.empty() || bgt.CanReserve(eb)) &&
        charge_.TryAdd(eb)) {
      append();
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(drop(&top1_with_ties_));
  }
  if (use_bounded_heap_) {
    const KeyedLess prec{order_specs_};
    if (sortable_.size() < topn_capacity_) {
      if (charge_.TryAdd(eb)) {
        append();
        std::push_heap(sortable_.begin(), sortable_.end(), prec);
        return Status::kSuccess;
      }
      RETURN_IF_FAIL(drop(&use_bounded_heap_));
    } else if (topn_capacity_ != 0 && prec(keyed, sortable_.front())) {
      if (AdjustChargeDelta(charge_, &buffered_bytes_,
                            EstimateKeyedRowBytes(sortable_.front()), eb)) {
        std::pop_heap(sortable_.begin(), sortable_.end(), prec);
        sortable_.back() = std::move(keyed);
        std::push_heap(sortable_.begin(), sortable_.end(), prec);
        return Status::kSuccess;
      }
      RETURN_IF_FAIL(drop(&use_bounded_heap_));
    } else {
      return Status::kSuccess;
    }
  }
  if (!sortable_.empty()) {
    const size_t tgt = bgt.Unlimited()
                           ? kMaxSize
                           : std::max<size_t>(size_t{4} << 20, bgt.Limit() / 4);
    if (buffered_bytes_ + eb > tgt ||
        (!bgt.Unlimited() && !bgt.CanReserve(eb + (buffered_bytes_ / 4)))) {
      RETURN_IF_FAIL(FlushRun());
    }
  }
  if (!charge_.TryAdd(eb)) {
    RETURN_IF_FAIL(FlushRun());
    if (!charge_.TryAdd(eb)) {
      return FlushSlice(std::span(&keyed, 1), &sorted_runs_);
    }
  }
  append();
  return Status::kSuccess;
}

void ExternalKeyedSorter::SortInMemory() {
  if (top1_with_ties_) {
    return;
  }
  if (use_bounded_heap_) {
    rg::sort(sortable_, KeyedLess{order_specs_});
  } else {
    rg::stable_sort(sortable_, KeyedLess{order_specs_});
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
  rg::stable_sort(sortable_, KeyedLess{order_specs_});
  const size_t lim = bounded_requested_
                         ? std::min(sortable_.size(), topn_capacity_)
                         : sortable_.size();
  RETURN_IF_FAIL(FlushSlice(std::span(sortable_.data(), lim), &sorted_runs_));
  ClearInMemory();
  return Status::kSuccess;
}

Status ExternalKeyedSorter::EmitSortedWithTiesImpl(
    size_t off, size_t lim, bool has_lim,
    const std::function<Status(Row&&)>& emit) {
  const size_t end = has_lim ? SatAdd(off, lim) : kMaxSize;
  size_t seen = 0;
  std::vector<Value> bnd;
  bool has_bnd = false;
  auto accept = [&](KeyedRow&& e) -> StatusOr<bool> {
    const size_t idx = seen++;
    if (idx < off) {
      return true;
    }
    if (has_lim && idx >= end) {
      if (!has_bnd || !KeyedRowKeysEqual(order_specs_, bnd, e.keys)) {
        return false;
      }
    } else if (has_lim && idx == end - 1) {
      bnd = std::move(e.keys);
      has_bnd = true;
    }
    RETURN_IF_FAIL(emit(std::move(e.row)));
    return true;
  };
  if (sorted_runs_.empty()) {
    SortInMemory();
    for (KeyedRow& e : sortable_) {
      ASSIGN_OR_RETURN(bool, keep, accept(std::move(e)));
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
                              const std::vector<Expr>& distinct_on,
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
    if (!err.ok()) {
      return;
    }
    if ((steps++ & 4095U) == 0U) {
      err = Transaction::CheckThreadStatementTimeout();
      if (!err.ok()) {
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
  RETURN_IF_FAIL(err.ok() ? iter : err);
  RETURN_IF_FAIL(out.FinishSpill());
  return out;
}

namespace {
struct ResolvedOrder {
  std::vector<Expr> exprs;
  std::vector<SortKeyOrder> specs;
  std::vector<Opt<slot_t>> direct;
  bool all_direct{false};
};

StatusOr<ResolvedOrder> ResolveOrder(const Stmt& st, const Schema& s) {
  const auto& ob = st.OrderBy();
  ResolvedOrder r;
  r.exprs.reserve(ob.size());
  r.specs.reserve(ob.size());
  r.direct.reserve(ob.size());
  r.all_direct = !ob.empty();
  for (const auto& t : ob) {
    Opt<slot_t> col;
    if (!t.ordinal_resolved) {
      bool inv = false;
      col = OrdinalSlot(t.expression, s.ColumnCount(), &inv);
      if (inv) {
        return StatusError(StatusCode::kInvalidArgument,
                           "ORDER BY ordinal out of range");
      }
    }
    if (!col) {
      col = DirectCol(t.expression, s);
    }
    r.all_direct &= col.has_value();
    r.exprs.push_back(t.expression);
    r.specs.emplace_back(t.ascending, t.nulls_first,
                         CollationOfExpression(t.expression));
    r.direct.push_back(col);
  }
  return r;
}

StatusOr<bool> TryMaterialize(Relation* r) {
  if (r->HasSpill() || r->HasVirtualNullRowsOnly()) {
    return false;
  }
  RETURN_IF_FAIL(r->EnsureRowsMaterializedChecked());
  return !r->HasSpill();
}

StatusOr<bool> TryEncodedDirectSort(const ResolvedOrder& rk, Relation* out,
                                    size_t keep, bool bnd,
                                    TransactionContext& ctx, ClockPt begin) {
  const auto& rows = out->rows;
  const size_t n = rows.size(), nk = rk.specs.size();
  if (n < 256 || nk == 0) {
    return false;
  }
  auto ok = [&](size_t oi) noexcept {
    if (oi >= nk || !rk.direct[oi] ||
        rk.specs[oi].KeyCollation() == Collation::kCaseInsensitive ||
        *rk.direct[oi] >= out->schema.ColumnCount()) {
      return false;
    }
    const Column& c = out->schema.GetColumn(*rk.direct[oi]);
    return !c.IsUnsigned() && (oi != 2 || c.Type() != VT::kDouble) &&
           (c.Type() == VT::kInt64 || c.Type() == VT::kDate ||
            c.Type() == VT::kDouble || c.Type() == VT::kVarChar);
  };
  if (!ok(0)) {
    return false;
  }
  const size_t enc_n = ok(1) ? (ok(2) ? 3 : 2) : 1;
  const std::array<slot_t, 3> cols = {
      rk.direct[0].value_or(0),
      enc_n >= 2 ? rk.direct[1].value_or(0) : slot_t{0},
      enc_n == 3 ? rk.direct[2].value_or(0) : slot_t{0}};
  std::array<bool, 3> ex = {true, enc_n >= 2 || nk == 1, nk <= enc_n};
  bool bail = false;
  struct E {
    uint64_t k0, k1;
    uint32_t idx, k2;
  };
  std::vector<E> es(n);
  for (size_t i = 0; i < n; ++i) {
    const Row& r = rows[i];
    es[i] = E{
        .k0 = EncKeyPfx<uint64_t>(r[cols[0]], rk.specs[0], ex.data(), &bail),
        .k1 = enc_n >= 2
                  ? EncKeyPfx<uint64_t>(r[cols[1]], rk.specs[1], &ex[1], &bail)
                  : 0ULL,
        .idx = static_cast<uint32_t>(i),
        .k2 = enc_n == 3
                  ? EncKeyPfx<uint32_t>(r[cols[2]], rk.specs[2], &ex[2], &bail)
                  : 0U};
    if (bail) [[unlikely]] {
      return false;
    }
  }
  const bool full = ex[0] && ex[1] && ex[2] && nk <= enc_n;
  const size_t si = !ex[0] ? 0 : (!ex[1] ? 1 : (!ex[2] ? 2 : 3));
  auto prec = [&](const E& a, const E& b) {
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
      if (const int c =
              CmpDirect(rk.specs, rk.direct, rows[a.idx], rows[b.idx], si);
          c != 0) {
        return c < 0;
      }
    }
    return a.idx < b.idx;
  };
  if (bnd && keep < n) {
    std::partial_sort(es.begin(),
                      es.begin() + static_cast<std::ptrdiff_t>(keep), es.end(),
                      prec);
  } else if (!platform::EnvTruthy("TINYLAMB_DISABLE_RADIX_SORT") && n >= 1024 &&
             ex[0]) {
    auto kfn = [](const E& e) noexcept { return e.k0; };
    if (!full || nk > 1) {
      StableRadixSortByUint64KeyAndTieBreak(es, kfn, prec);
    } else {
      StableRadixSortByUint64Key(es, kfn);
    }
  } else {
    rg::sort(es, prec);
  }
  RETURN_IF_FAIL(FinishSorted(
      out, keep, [&](size_t i) { return es[i].idx; }, ctx, begin,
      bnd ? TopNStat{std::pair{keep, n}} : std::nullopt));
  return true;
}
}  // namespace

StatusOr<bool> TryDistinctOnOrderedWinners(TransactionContext& context,
                                           const Stmt& st, Relation* out,
                                           const Scope* outer,
                                           const CteMap& ctes) {
  if (platform::EnvTruthy("TINYLAMB_DISABLE_DISTINCT_ON_TOP1") ||
      out == nullptr || st.OrderBy().empty() || st.DistinctOn().empty()) {
    return false;
  }
  RETURN_IF_FAIL(out->FinishSpill());
  ASSIGN_OR_RETURN(bool, ready, TryMaterialize(out));
  if (!ready) {
    return false;
  }
  const auto begin = Clock::now();
  ASSIGN_OR_RETURN(ResolvedOrder, rk, ResolveOrder(st, out->schema));
  const size_t n = out->rows.size();
  if (n == 0) {
    return true;
  }
  const auto& dist = st.DistinctOn();
  std::vector<Opt<slot_t>> dcols;
  dcols.reserve(dist.size());
  for (const Expr& e : dist) {
    dcols.push_back(DirectCol(e, out->schema));
  }
  struct Win {
    std::vector<Value> keys;
    size_t idx{0};
  };
  std::unordered_map<Row, Win, WorkTableRowHash, WorkTableRowEqual> win;
  win.reserve(std::min<size_t>(n, 4096));
  std::vector<Value> ok(rk.exprs.size()), dk(dist.size());
  for (size_t ri = 0; ri < n; ++ri) {
    const Row& row = out->rows[ri];
    RETURN_IF_FAIL(EvalRowKeys(row, out->schema, outer, context, ctes, rk.exprs,
                               rk.direct, &ok));
    RETURN_IF_FAIL(ObserveSortKeys(rk.specs, ok));
    RETURN_IF_FAIL(
        EvalRowKeys(row, out->schema, outer, context, ctes, dist, dcols, &dk));
    for (Value& v : dk) {
      v = CanonicalDistinctValue(v);
    }
    auto [it, ins] = win.try_emplace(Row(dk), Win{.keys = ok, .idx = ri});
    if (!ins && CmpKeys(rk.specs, ok, it->second.keys) < 0) {
      it->second = Win{.keys = ok, .idx = ri};
    }
  }
  std::vector<Win> ord;
  ord.reserve(win.size());
  for (auto& [_, w] : win) {
    ord.push_back(std::move(w));
  }
  win.clear();
  rg::sort(ord, [&](const Win& a, const Win& b) {
    const int c = CmpKeys(rk.specs, a.keys, b.keys);
    return c != 0 ? (c < 0) : (a.idx < b.idx);
  });
  RETURN_IF_FAIL(FinishSorted(
      out, ord.size(), [&](size_t i) { return ord[i].idx; }, context, begin));
  return true;
}

Status ApplyOrderBy(TransactionContext& context, const Stmt& st, Relation* out,
                    const Scope* outer, const CteMap& ctes,
                    bool allow_bounded) {
  const auto begin = Clock::now();
  ASSIGN_OR_RETURN(ResolvedOrder, rk, ResolveOrder(st, out->schema));
  RETURN_IF_FAIL(out->FinishSpill());
  const bool bnd = allow_bounded && st.HasLimit() && !st.WithTies() &&
                   st.Offset() <= kMaxSize - st.Limit();
  const size_t raw_keep = bnd ? st.Offset() + st.Limit() : 0;
  ASSIGN_OR_RETURN(bool, mat, TryMaterialize(out));
  if (mat && allow_bounded && st.HasLimit() && st.Limit() == 1 &&
      st.Offset() == 0 && st.WithTies() && out->rows.size() > 1 &&
      !rk.specs.empty()) {
    std::vector<Value> best, cur(rk.exprs.size());
    std::vector<size_t> win;
    const size_t n = out->rows.size();
    win.reserve(n);
    for (size_t ri = 0; ri < n; ++ri) {
      if ((ri & 4095U) == 0U) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      RETURN_IF_FAIL(EvalRowKeys(out->rows[ri], out->schema, outer, context,
                                 ctes, rk.exprs, rk.direct, &cur));
      RETURN_IF_FAIL(ObserveSortKeys(rk.specs, cur));
      const int c = win.empty() ? -1 : CmpKeys(rk.specs, cur, best);
      if (c < 0) {
        best = cur;
        win.assign(1, ri);
      } else if (c == 0) {
        win.push_back(ri);
      }
    }
    return FinishSorted(
        out, win.size(), [&](size_t i) { return win[i]; }, context, begin,
        std::pair{size_t{1}, n});
  }
  if (mat && rk.all_direct &&
      out->rows.size() <= std::numeric_limits<uint32_t>::max()) {
    const size_t n = out->rows.size(), keep = bnd ? std::min(n, raw_keep) : n;
    for (size_t k = 0; k < rk.specs.size(); ++k) {
      const Opt<slot_t> col = rk.direct[k];
      if (!col) {
        return StatusError(StatusCode::kRuntimeError,
                           "direct sort key column is missing");
      }
      for (const Row& r : out->rows) {
        RETURN_IF_FAIL(rk.specs[k].Observe(r[*col]));
      }
    }
    ASSIGN_OR_RETURN(bool, done,
                     TryEncodedDirectSort(rk, out, keep, bnd, context, begin));
    if (done) {
      return Status::kSuccess;
    }
    std::vector<uint32_t> ord(n);
    for (size_t i = 0; i < n; ++i) {
      ord[i] = static_cast<uint32_t>(i);
    }
    auto prec = [&](uint32_t a, uint32_t b) {
      const int c = CmpDirect(rk.specs, rk.direct, out->rows[a], out->rows[b]);
      return c != 0 ? (c < 0) : (a < b);
    };
    if (bnd && keep < n) {
      std::partial_sort(ord.begin(),
                        ord.begin() + static_cast<std::ptrdiff_t>(keep),
                        ord.end(), prec);
    } else {
      rg::stable_sort(ord, prec);
    }
    return FinishSorted(
        out, keep, [&](size_t i) { return ord[i]; }, context, begin,
        bnd ? TopNStat{std::pair{keep, n}} : std::nullopt);
  }
  ExternalKeyedSorter sorter(rk.specs, bnd, raw_keep);
  Status err{Status::kSuccess};
  const Status iter = out->ForEachRow([&](const Row& r) {
    if (!err.ok()) {
      return;
    }
    std::vector<Value> keys(rk.exprs.size());
    err = EvalRowKeys(r, out->schema, outer, context, ctes, rk.exprs, rk.direct,
                      &keys);
    if (err.ok()) {
      err = sorter.Add(KeyedRow{.keys = std::move(keys), .row = r});
    }
  });
  RETURN_IF_FAIL(err.ok() ? iter : err);
  out->ResetContents();
  RETURN_IF_FAIL(sorter.EmitSorted([&](Row&& r) {
    out->AddRow(std::move(r));
    return Status::kSuccess;
  }));
  RETURN_IF_FAIL(out->FinishSpill());
  RecordSortStats(
      context, begin,
      sorter.UsedBoundedHeap()
          ? TopNStat{std::pair{std::min(sorter.TotalInputRows(), raw_keep),
                               sorter.TotalInputRows()}}
          : std::nullopt);
  return Status::kSuccess;
}

StatusOr<Relation> LimitedRows(const Stmt& st, Relation&& in,
                               TransactionContext* context, const Scope* outer,
                               const CteMap* ctes) {
  Relation lim;
  lim.schema = in.schema;
  CopyExecutionStats(&lim, in);
  RETURN_IF_FAIL(in.FinishSpill());
  const size_t tot = in.TotalRows(), beg = std::min(st.Offset(), tot),
               avail = tot - beg;
  const size_t cnt =
      (st.Limit() == 0 && !st.HasLimit()) ? avail : std::min(st.Limit(), avail);
  if (cnt == 0) {
    RETURN_IF_FAIL(lim.FinishSpill());
    return lim;
  }
  if (!st.WithTies() || st.OrderBy().empty() || cnt == avail) {
    if (!in.HasSpill()) {
      if (beg == 0 && cnt >= tot) {
        return std::move(in);
      }
      if (in.HasVirtualNullRowsOnly()) {
        lim.SetVirtualNullRows(cnt);
        return lim;
      }
      if (!in.HasSharedRowsOnly() && beg == 0) {
        in.rows.resize(cnt);
        return std::move(in);
      }
      if (in.HasSharedRowsOnly()) {
        const auto rows = in.InMemoryRows();
        for (size_t i = 0; i < cnt; ++i) {
          lim.AddRow(rows[beg + i]);
        }
      } else {
        in.ReleaseCharge();
        for (size_t i = 0; i < cnt; ++i) {
          lim.AddRow(std::move(in.rows[beg + i]));
        }
      }
    } else {
      size_t seen = 0;
      RETURN_IF_FAIL(in.ForEachRowBounded(beg + cnt, [&](const Row& r) {
        if (seen++ >= beg) {
          lim.AddRow(r);
        }
      }));
    }
    RETURN_IF_FAIL(lim.FinishSpill());
    return lim;
  }
  struct TieKey {
    Opt<size_t> col;
    Collation coll{Collation::kNone};
    bool has_coll{false};
    Expr expr;
  };
  const auto& sl = st.SelectList();
  const size_t ncols = in.schema.ColumnCount();
  auto is_star = [](const NamedExpression& it) {
    return it.expression && it.expression->Type() == TT::kColumnValue &&
           it.expression->AsColumnValue().GetColumnName().name == "*";
  };
  std::vector<Opt<size_t>> out_pos(sl.size());
  size_t fstar = 0;
  while (fstar < sl.size() && !is_star(sl[fstar])) {
    if (fstar < ncols) {
      out_pos[fstar] = fstar;
    }
    ++fstar;
  }
  for (size_t i = sl.size(), sfx = 0;
       i > fstar + 1 && !is_star(sl[i - 1]) && sfx < ncols; --i) {
    out_pos[i - 1] = ncols - 1 - sfx++;
  }
  auto find_pos = [&](auto&& pred) -> Opt<size_t> {
    for (size_t i = 0; i < sl.size(); ++i) {
      if (out_pos[i] && pred(sl[i])) {
        return out_pos[i];
      }
    }
    return std::nullopt;
  };
  std::vector<TieKey> tks;
  tks.reserve(st.OrderBy().size());
  for (const auto& t : st.OrderBy()) {
    TieKey tk;
    tk.expr = t.expression;
    bool ign = false;
    if (!t.ordinal_resolved && t.expression) {
      if (const auto ord = OrdinalSlot(t.expression, ncols, &ign)) {
        tk.col = *ord;
        if (const auto c = AsCollatedOrdinal(t.expression)) {
          tk.has_coll = true;
          tk.coll = CollationOfSpec(c->spec).value_or(Collation::kNone);
        }
        tks.push_back(std::move(tk));
        continue;
      }
    }
    if (t.expression) {
      Expr un = t.expression;
      Collation ec = Collation::kNone;
      if (un->Type() == TT::kFunctionCallExp) {
        const auto& call = un->AsFunctionCallExpression();
        if (call.FuncName() == "collate" && call.Args().size() == 2 &&
            call.Args()[0]) {
          if (const Collation sc = CollationOfExpression(t.expression);
              sc != Collation::kNone) {
            un = call.Args()[0];
            ec = sc;
          }
        }
      }
      if (!t.ordinal_resolved && un->Type() == TT::kColumnValue &&
          un->AsColumnValue().GetColumnName().schema.empty()) {
        const auto& nm = un->AsColumnValue().GetColumnName().name;
        tk.col = find_pos([&](const NamedExpression& it) {
          return !it.name.empty() && IdentifierEquals(it.name, nm);
        });
      }
      if (!tk.col) {
        const std::string us = un->ToString();
        tk.col = find_pos([&](const NamedExpression& it) {
          return it.expression && it.expression->ToString() == us;
        });
      }
      if (tk.col && ec != Collation::kNone) {
        tk.has_coll = true;
        tk.coll = ec;
      }
    }
    tks.push_back(std::move(tk));
  }
  const size_t end = beg + cnt;
  size_t seen = 0;
  Row bnd;
  Status err{Status::kSuccess};
  const Status read = in.ForEachRowBounded(tot, [&](const Row& r) {
    const size_t idx = seen++;
    if (idx < beg) {
      return true;
    }
    if (idx >= end) {
      for (const TieKey& k : tks) {
        if (k.col && *k.col < bnd.values_.size() && *k.col < r.values_.size()) {
          const Value &a = bnd.values_[*k.col], &b = r.values_[*k.col];
          if (k.has_coll ? (CompareUnderCollation(a, b, k.coll) != 0)
                         : !EqualUnderCollation(a, b)) {
            return false;
          }
          continue;
        }
        auto v0 = EvalInScope(context, ctes, outer, in.schema, bnd, k.expr);
        auto v1 = EvalInScope(context, ctes, outer, in.schema, r, k.expr);
        if (!v0.HasValue() || !v1.HasValue()) {
          err = !v0.HasValue() ? v0.GetStatus() : v1.GetStatus();
          return false;
        }
        if (!EqualUnderCollation(v0.Value(), v1.Value())) {
          return false;
        }
      }
    } else if (idx == end - 1) {
      bnd = r;
    }
    lim.AddRow(r);
    return lim.GetStatus().ok();
  });
  RETURN_IF_FAIL(err.ok() ? read : err);
  RETURN_IF_FAIL(lim.FinishSpill());
  return lim;
}

}  // namespace tinylamb::relational_detail
