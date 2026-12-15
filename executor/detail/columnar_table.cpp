/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/columnar_table.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <numeric>
#include <span>
#include <string_view>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

#include "common/parallel_work.hpp"
#include "common/string_util.hpp"
#include "expression/case_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/unary_expression.hpp"

namespace tinylamb::relational_detail {

namespace {

using Enc = ColumnarColumn::Encoding;
using Proj = CompiledColumnarProjection;

bool IsIntLike(ValueType vt) noexcept {
  return vt == ValueType::kInt64 || vt == ValueType::kDate;
}

bool IsUniformScalarType(ValueType vt) noexcept {
  return vt != ValueType::kArray && vt != ValueType::kStruct &&
         vt != ValueType::kNumeric && vt != ValueType::kNull;
}

auto MetaOf(const ColumnarColumn& c) noexcept {
  return std::tuple{c.type, c.is_unsigned, c.is_interval};
}
auto MetaOf(const Column& c) noexcept {
  return std::tuple{c.Type(), c.IsUnsigned(), c.IsInterval()};
}
auto MetaOf(const Value& v) noexcept {
  return std::tuple{v.type, v.IsUnsigned(), v.IsInterval()};
}
template <typename A, typename B>
bool SameMeta(const A& a, const B& b) noexcept {
  return MetaOf(a) == MetaOf(b);
}

std::string_view MaybeStore(std::string_view sv, ChunkStringArena* arena) {
  return arena != nullptr ? arena->Store(sv) : sv;
}

template <typename Col, typename Fn>
bool VisitFlat(Col& c, Fn&& fn) {
  if (IsIntLike(c.type)) {
    fn(c.ints);
  } else if (c.type == ValueType::kDouble) {
    fn(c.doubles);
  } else if (c.type == ValueType::kVarChar) {
    fn(c.strings);
  } else {
    return false;
  }
  return true;
}

template <typename T>
T ReadCol(const ColumnarColumn& c, size_t r) noexcept {
  if constexpr (std::is_same_v<T, int64_t>) {
    return c.IntAt(r);
  } else if constexpr (std::is_same_v<T, double>) {
    return c.DoubleAt(r);
  } else {
    return c.StringAt(r);
  }
}

template <typename T>
bool TryReadCol(const ColumnarColumn& c, size_t r, T* out) noexcept {
  if constexpr (std::is_same_v<T, int64_t>) {
    return c.TryReadNonNullInt(r, out);
  } else {
    return c.TryReadNonNullDouble(r, out);
  }
}

template <typename T>
const std::vector<T>& FlatVec(const ColumnarColumn& c) noexcept {
  if constexpr (std::is_same_v<T, int64_t>) {
    return c.ints;
  } else if constexpr (std::is_same_v<T, double>) {
    return c.doubles;
  } else {
    return c.strings;
  }
}

void SetNullRun(ColumnarColumn& c, size_t prev_rows, size_t count) {
  c.EnsureNullBitmap(prev_rows);
  c.nulls.resize(prev_rows + count, 1);
  VisitFlat(c, [&](auto& v) { v.resize(prev_rows + count); });
}

bool AppendTypedRepeat(ColumnarColumn& c, const Value& val, size_t count,
                       ChunkStringArena* arena, size_t prev_rows) {
  return VisitFlat(c, [&](auto& v) {
    using T = typename std::decay_t<decltype(v)>::value_type;
    T elem{};
    if constexpr (std::is_same_v<T, int64_t>) {
      elem = val.value.int_value;
    } else if constexpr (std::is_same_v<T, double>) {
      elem = val.value.double_value;
    } else {
      ChunkStringArena* target =
          arena != nullptr ? arena : c.EnsureLocalArena();
      elem = target->Store(val.value.varchar_value);
    }
    if (count == 1) {
      v.push_back(elem);
    } else {
      v.resize(prev_rows + count, elem);
    }
  });
}

std::optional<size_t> FindColumnOffset(const Schema& schema,
                                       const ColumnName& name,
                                       bool allow_whole_row_alias) {
  auto scan = [&](auto pred) -> std::optional<size_t> {
    std::optional<size_t> match;
    for (size_t i = 0; i < schema.ColumnCount(); ++i) {
      if (!pred(schema.GetColumn(i).Name())) {
        continue;
      }
      if (match) {
        return std::nullopt;
      }
      match = i;
    }
    return match;
  };
  if (auto hit = scan([&](const ColumnName& c) {
        return IdentifierEquals(c.name, name.name) &&
               (name.schema.empty() || IdentifierEquals(c.schema, name.schema));
      })) {
    return hit;
  }
  if (allow_whole_row_alias && name.schema.empty()) {
    return scan([&](const ColumnName& c) {
      return IdentifierEquals(c.schema, name.name);
    });
  }
  return std::nullopt;
}

bool CanBeUniformScalarValue(const Value& v) noexcept {
  if (v.IsNull()) {
    return true;
  }
  if (!IsUniformScalarType(v.type)) {
    return false;
  }
  return v.Collation() == 0 ||
         (v.type == ValueType::kInt64 && v.IsUnsigned()) ||
         (v.type == ValueType::kVarChar && v.IsInterval());
}

bool IsValueCompatibleWithColumn(const ColumnarColumn& col,
                                 const Value& v) noexcept {
  if (!IsUniformScalarType(v.type) || v.type != col.type) {
    return false;
  }
  if (v.type == ValueType::kInt64) {
    return (col.is_unsigned && v.IsUnsigned()) ||
           (!col.is_unsigned && !v.IsUnsigned() && v.Collation() == 0);
  }
  if (v.type == ValueType::kVarChar) {
    return (col.is_interval && v.IsInterval()) ||
           (!col.is_interval && !v.IsInterval() && v.Collation() == 0);
  }
  return v.Collation() == 0;
}

bool MatchesConstantColumn(const ColumnarColumn& col, const Value& v) noexcept {
  if (v.IsNull()) {
    return col.const_is_null || col.type == ValueType::kNull;
  }
  if (col.const_is_null || !SameMeta(v, col) || v.Collation() != 0) {
    return false;
  }
  if (IsIntLike(col.type)) {
    return v.value.int_value == col.const_int;
  }
  if (col.type == ValueType::kDouble) {
    return std::bit_cast<uint64_t>(v.value.double_value) ==
           std::bit_cast<uint64_t>(col.const_double);
  }
  return col.type == ValueType::kVarChar &&
         v.value.varchar_value == col.const_string;
}

BytecodeColumnView OffsetBytecodeView(BytecodeColumnView v,
                                      size_t row_off) noexcept {
  if (row_off == 0) {
    return v;
  }
  auto adv = [row_off](auto*& ptr) {
    if (ptr != nullptr) {
      ptr += row_off;
    }
  };
  adv(v.nulls);
  adv(v.ints);
  adv(v.doubles);
  adv(v.strings);
  adv(v.fallback);
  return v;
}

template <typename AddFn>
void ForEachColumnOwner(const ColumnarColumn& src, AddFn&& add) {
  if (src.encoding_owner != nullptr) {
    add(src.encoding_owner);
  }
  for (const auto& owner : src.extra_owners) {
    add(owner);
  }
  if (src.local_arena != nullptr) {
    add(src.local_arena);
  }
  if (src.gather_index != nullptr) {
    add(src.gather_index);
  }
}

void AppendUniqueSharedPtr(std::vector<std::shared_ptr<const void>>& dest,
                           std::shared_ptr<const void> owner) {
  if (owner == nullptr || std::ranges::any_of(dest, [&](const auto& e) {
        return e.get() == owner.get();
      })) {
    return;
  }
  dest.push_back(std::move(owner));
}

void CopyDictCodes(std::vector<uint32_t>& dst, const ColumnarColumn& src,
                   const uint32_t* sel, size_t count, size_t base) {
  dst.resize(base + count);
  if (sel == nullptr && src.borrowed_dict_u8 == nullptr) {
    std::memcpy(dst.data() + base, src.dict_codes.data(),
                count * sizeof(uint32_t));
    return;
  }
  for (size_t i = 0; i < count; ++i) {
    dst[base + i] = src.DictCodeAt(sel != nullptr ? sel[i] : i);
  }
}

bool ExtendConstantRun(ColumnarColumn& col, const Value& v, size_t prev_rows,
                       size_t count) {
  if (!MatchesConstantColumn(col, v)) {
    return false;
  }
  col.const_rows = std::max(col.const_rows, prev_rows) + count;
  if (v.IsNull() && col.type != ValueType::kNull) {
    col.has_null = true;
  }
  return true;
}

bool ReserveTableCharge(std::shared_ptr<QueryMemoryCharge>& charge,
                        size_t bytes) {
  if (bytes == 0) {
    return true;
  }
  auto target =
      charge != nullptr ? charge : std::make_shared<QueryMemoryCharge>();
  if (!target->TryAdd(bytes)) {
    return false;
  }
  charge = std::move(target);
  return true;
}

template <typename Fn>
Status RunParallelRanges(size_t workers, size_t n, Fn&& fn) {
  if (workers <= 1) {
    for (size_t i = 0; i < n; ++i) {
      fn(i);
    }
    return Status::kSuccess;
  }
  return RunParallelTasks(workers, [&](size_t w) {
    const size_t hi = (n * (w + 1)) / workers;
    for (size_t i = (n * w) / workers; i < hi; ++i) {
      fn(i);
    }
  });
}

size_t ChunkWorkers(size_t total_rows, size_t nchunks) {
  return total_rows >= 8192
             ? ParallelWorkerCount(std::min<size_t>(nchunks, total_rows / 4096))
             : 1;
}

template <typename T>
T UnwrapOrBadAlloc(StatusOr<T> res) {
  if (!res.HasValue()) {
    throw std::bad_alloc();
  }
  return res.MoveValue();
}

template <typename T>
bool MaterializeGatheredNumeric(const ColumnarColumn& src, size_t n,
                                ColumnarColumn* dst, std::vector<T>& out_vec) {
  const auto* gi = src.gather_index.get();
  if (n == 0 || gi == nullptr || gi->source_table == nullptr ||
      gi->src_chunks.size() < n || gi->src_rows.size() < n ||
      gi->source_table->chunks.empty()) {
    return false;
  }
  const auto& chunks = gi->source_table->chunks;
  const size_t nch = chunks.size();
  struct Leaf {
    const T* data{nullptr};
    const uint8_t* nulls{nullptr};
    size_t rows{0};
  };
  std::vector<Leaf> leaves(nch);
  bool all_nonnull = !src.has_null && !gi->has_null;
  for (size_t ci = 0; ci < nch; ++ci) {
    if (src.gather_col >= chunks[ci].columns.size()) {
      return false;
    }
    const ColumnarColumn& sc = chunks[ci].columns[src.gather_col];
    const auto& vec = FlatVec<T>(sc);
    if (!sc.IsFlat() || !sc.is_uniform || !SameMeta(sc, src) ||
        vec.size() < chunks[ci].rows) {
      return false;
    }
    leaves[ci].data = vec.data();
    leaves[ci].rows = chunks[ci].rows;
    if (sc.has_null && !sc.nulls.empty()) {
      if (sc.nulls.size() < chunks[ci].rows) {
        return false;
      }
      leaves[ci].nulls = sc.nulls.data();
      all_nonnull = false;
    }
  }
  const uint32_t* __restrict scs = gi->src_chunks.data();
  const uint32_t* __restrict srs = gi->src_rows.data();
  T* __restrict out = out_vec.data();
  uint8_t* __restrict dn = src.has_null ? dst->nulls.data() : nullptr;
  if (all_nonnull) {
    for (size_t r = 0; r < n; ++r) {
      const uint32_t sc = scs[r], lr = srs[r];
      if (sc < nch && lr != ChunkGatherIndex::kNullRow && lr < leaves[sc].rows)
          [[likely]] {
        out[r] = leaves[sc].data[lr];
      }
    }
    return true;
  }
  for (size_t r = 0; r < n; ++r) {
    const uint32_t sc = scs[r], lr = srs[r];
    const bool null =
        lr == ChunkGatherIndex::kNullRow || sc >= nch ||
        lr >= leaves[sc].rows ||
        (leaves[sc].nulls != nullptr && leaves[sc].nulls[lr] != 0);
    if (dn != nullptr) {
      dn[r] = null ? 1 : 0;
    }
    if (!null) [[likely]] {
      out[r] = leaves[sc].data[lr];
    }
  }
  return true;
}

template <typename T>
bool EvalSubCoalesce(size_t row_off, size_t row_cnt, const ColumnarColumn& c0,
                     const ColumnarColumn& c1, bool c1_null, T def_v,
                     std::vector<T>& out, std::vector<uint8_t>& out_nulls,
                     bool* any_null, Status* err_out) {
  out.resize(row_cnt);
  T* __restrict dst = out.data();
  for (size_t i = 0; i < row_cnt; ++i) {
    const size_t r = row_off + i;
    T a{};
    if (!TryReadCol<T>(c0, r, &a)) [[unlikely]] {
      dst[i] = T{};
      out_nulls[i] = 1;
      *any_null = true;
      continue;
    }
    T b{};
    const T rhs = (!c1_null && TryReadCol<T>(c1, r, &b)) ? b : def_v;
    if constexpr (std::is_same_v<T, int64_t>) {
      if (__builtin_sub_overflow(a, rhs, &dst[i])) [[unlikely]] {
        *err_out = StatusError(StatusCode::kIsInfinity,
                               "integer overflow in subtraction");
        return false;
      }
    } else {
      dst[i] = a - rhs;
    }
  }
  (void)err_out;
  return true;
}

bool IsUtf8Cont(char c) noexcept {
  return (static_cast<unsigned char>(c) & 0xC0U) == 0x80U;
}

size_t AdvanceUtf8Cps(std::string_view s, size_t pos, size_t count) noexcept {
  for (size_t cp = 0; cp < count && pos < s.size(); ++cp) {
    for (++pos; pos < s.size() && IsUtf8Cont(s[pos]); ++pos) {
    }
  }
  return pos;
}

void CopyFlatSubrange(ColumnarColumn& dst, const ColumnarColumn& sc,
                      size_t row_off, size_t row_cnt) {
  dst.Init(sc.type, sc.is_unsigned, sc.is_interval, row_cnt);
  if (!sc.IsFlat()) {
    bool sub_null = false;
    std::vector<uint8_t> out_nulls(sc.has_null ? row_cnt : 0, 0);
    VisitFlat(dst, [&](auto& vec) {
      using T = typename std::decay_t<decltype(vec)>::value_type;
      vec.resize(row_cnt);
      for (size_t i = 0; i < row_cnt; ++i) {
        if (sc.IsNull(row_off + i)) {
          if (!out_nulls.empty()) {
            out_nulls[i] = 1;
          }
          sub_null = true;
        } else {
          vec[i] = ReadCol<T>(sc, row_off + i);
        }
      }
    });
    if (sub_null) {
      dst.has_null = true;
      dst.nulls = std::move(out_nulls);
    }
    return;
  }
  if (sc.has_null && !sc.nulls.empty()) {
    const auto ns = std::span(sc.nulls).subspan(row_off, row_cnt);
    if (std::ranges::any_of(ns, [](uint8_t b) { return b != 0; })) {
      dst.has_null = true;
      dst.nulls.assign(ns.begin(), ns.end());
    }
  }
  VisitFlat(dst, [&](auto& vec) {
    using T = typename std::decay_t<decltype(vec)>::value_type;
    const T* p = FlatVec<T>(sc).data() + row_off;
    vec.assign(p, p + row_cnt);
  });
}

bool IsCoalesceFn(std::string_view name) noexcept {
  return IdentifierEquals(name, "coalesce") || IdentifierEquals(name, "ifnull");
}

Proj::Item CompileProjectionItem(const Expression& expr,
                                 const Schema& input_schema) {
  Proj::Item item;
  if (!expr) {
    return item;
  }
  auto resolve_col = [&](const Expression& e) -> std::optional<slot_t> {
    if (!e || e->Type() != TypeTag::kColumnValue) {
      return std::nullopt;
    }
    const auto off = ResolveScalarColumnOffset(
        input_schema, e->AsColumnValue().GetColumnName());
    return (off && *off < input_schema.ColumnCount())
               ? std::optional<slot_t>(static_cast<slot_t>(*off))
               : std::nullopt;
  };
  auto const_val = [](const Expression& e) -> const Value* {
    return (e && e->Type() == TypeTag::kConstantValue)
               ? &e->AsConstantValue().GetValue()
               : nullptr;
  };
  auto is_signed_int = [](const Value& v) {
    return !v.IsNull() && v.type == ValueType::kInt64 && !v.IsUnsigned();
  };
  auto make_coalesce = [&](const Expression& p,
                           const Expression& f) -> std::optional<Proj::Item> {
    const auto o0 = resolve_col(p), o1 = resolve_col(f);
    if (!o0 || !o1 ||
        !SameMeta(input_schema.GetColumn(*o0), input_schema.GetColumn(*o1)) ||
        !IsUniformScalarType(input_schema.GetColumn(*o0).Type())) {
      return std::nullopt;
    }
    Proj::Item out;
    out.kind = Proj::Kind::kNullCoalesce;
    out.src_col = *o0;
    out.alt_col = *o1;
    return out;
  };
  if (expr->Type() == TypeTag::kColumnValue) {
    if (const auto off = resolve_col(expr)) {
      item.kind = Proj::Kind::kPassThrough;
      item.src_col = *off;
    }
    return item;
  }
  if (const Value* cv = const_val(expr)) {
    item.kind = Proj::Kind::kConstant;
    item.constant = *cv;
    return item;
  }
  if (expr->Type() == TypeTag::kBinaryExp &&
      expr->AsBinaryExpression().Op() == BinaryOperation::kSubtract) {
    const auto& bin = expr->AsBinaryExpression();
    const auto o0 = resolve_col(bin.Left());
    if (o0 && bin.Right() && bin.Right()->Type() == TypeTag::kFunctionCallExp) {
      const auto& fn = bin.Right()->AsFunctionCallExpression();
      const auto o1 = (IsCoalesceFn(fn.FuncName()) && fn.Args().size() == 2)
                          ? resolve_col(fn.Args()[0])
                          : std::nullopt;
      const Value* cv = o1 ? const_val(fn.Args()[1]) : nullptr;
      if (cv != nullptr && !cv->IsNull() && !cv->IsUnsigned() &&
          !cv->IsInterval()) {
        const Column& c0 = input_schema.GetColumn(*o0);
        if (!c0.IsUnsigned() && !c0.IsInterval() &&
            SameMeta(c0, input_schema.GetColumn(*o1)) &&
            ((c0.Type() == ValueType::kInt64 &&
              cv->type == ValueType::kInt64) ||
             (c0.Type() == ValueType::kDouble &&
              (cv->type == ValueType::kDouble ||
               cv->type == ValueType::kInt64)))) {
          item.kind = Proj::Kind::kSubCoalesceConst;
          item.src_col = *o0;
          item.alt_col = *o1;
          item.constant =
              (c0.Type() == ValueType::kDouble && cv->type == ValueType::kInt64)
                  ? Value(static_cast<double>(cv->value.int_value))
                  : *cv;
          return item;
        }
      }
    }
  }
  if (expr->Type() == TypeTag::kCaseExp) {
    const auto& ce = expr->AsCaseExpression();
    if (ce.when_clauses_.size() == 1 && ce.else_clause_ &&
        ce.when_clauses_[0].first &&
        ce.when_clauses_[0].first->Type() == TypeTag::kUnaryExp) {
      const auto& u = ce.when_clauses_[0].first->AsUnaryExpression();
      const auto cond_off = resolve_col(u.Child());
      const Expression& then_e = ce.when_clauses_[0].second;
      const bool is_nn = u.Op() == UnaryOperation::kIsNotNull;
      const Expression& pri = is_nn ? then_e : ce.else_clause_;
      const Expression& alt = is_nn ? ce.else_clause_ : then_e;
      if (cond_off && (is_nn || u.Op() == UnaryOperation::kIsNull) &&
          resolve_col(pri) == cond_off) {
        if (auto c = make_coalesce(pri, alt)) {
          return *c;
        }
      }
    }
  }
  if (expr->Type() == TypeTag::kFunctionCallExp) {
    const auto& fn = expr->AsFunctionCallExpression();
    if (IsCoalesceFn(fn.FuncName()) && fn.Args().size() == 2) {
      if (auto c = make_coalesce(fn.Args()[0], fn.Args()[1])) {
        return *c;
      }
    }
    if ((fn.FuncName() == "substr" || fn.FuncName() == "substring") &&
        (fn.Args().size() == 2 || fn.Args().size() == 3)) {
      const auto off = resolve_col(fn.Args()[0]);
      const Value* v1 = const_val(fn.Args()[1]);
      const bool has_len = fn.Args().size() == 3;
      const Value* v2 = has_len ? const_val(fn.Args()[2]) : nullptr;
      if (off && input_schema.GetColumn(*off).Type() == ValueType::kVarChar &&
          !input_schema.GetColumn(*off).IsInterval() && v1 != nullptr &&
          is_signed_int(*v1) &&
          (!has_len ||
           (v2 != nullptr && is_signed_int(*v2) && v2->value.int_value >= 0))) {
        item.kind = Proj::Kind::kSubstring;
        item.src_col = *off;
        item.substr_start = v1->value.int_value;
        item.substr_length = has_len ? v2->value.int_value : 0;
        item.substr_has_length = has_len;
        return item;
      }
    }
  }
  if (BytecodeEnabled()) {
    if (auto compiled = BytecodeCompiler::CompileRowCached(
            expr, input_schema, BytecodeCompiler::Context::kValue);
        compiled.has_value() && compiled->FastInterpretable()) {
      item.kind = Proj::Kind::kBytecode;
      item.bytecode = std::move(*compiled);
      return item;
    }
  }
  return item;
}

}  // namespace

std::string_view ChunkStringArena::Store(std::string_view text) {
  if (text.empty()) {
    return {""};
  }
  if (slabs.empty() || tail_used + text.size() > slabs.back().capacity) {
    const size_t cap = std::max(kDefaultSlabBytes, text.size());
    // NOLINTNEXTLINE(modernize-avoid-c-arrays) dynamically sized slab
    slabs.push_back(Slab{.data = std::make_unique_for_overwrite<char[]>(cap),
                         .capacity = cap});
    allocated_bytes += cap;
    tail_used = 0;
  }
  char* dst = slabs.back().data.get() + tail_used;
  std::memcpy(dst, text.data(), text.size());
  tail_used += text.size();
  return {dst, text.size()};
}

void ColumnarColumn::ResetEncodingState() noexcept {
  encoding = Enc::kFlat;
  encoding_owner.reset();
  extra_owners.clear();
  local_arena.reset();
  dict_codes.clear();
  gather_index.reset();
  const_rows = borrowed_count = gather_col = 0;
  const_is_null = true;
  const_int = for_base = 0;
  const_double = 0.0;
  const_string = {};
  dict = nullptr;
  borrowed_dict_u8 = borrowed_nulls = for_bytes = nullptr;
  for_width = 0;
}

void ColumnarColumn::ClearFlatVectors() noexcept {
  nulls.clear();
  ints.clear();
  doubles.clear();
  strings.clear();
  fallback.clear();
}

void ColumnarColumn::Init(ValueType value_type, bool unsigned_flag,
                          bool interval_flag, size_t reserve_rows) {
  type = value_type;
  is_unsigned = unsigned_flag;
  is_interval = interval_flag;
  has_null = false;
  ResetEncodingState();
  ClearFlatVectors();
  is_uniform =
      value_type == ValueType::kNull || IsUniformScalarType(value_type);
  if (!is_uniform) {
    fallback.reserve(reserve_rows);
  } else if (reserve_rows > 0) {
    VisitFlat(*this, [reserve_rows](auto& v) { v.reserve(reserve_rows); });
  }
}

void ColumnarColumn::InitEmptyLike(const ColumnarColumn& proto,
                                   size_t reserve_rows) {
  const size_t flat_reserve = proto.IsFlat() ? reserve_rows : 0;
  Init(proto.type, proto.is_unsigned, proto.is_interval, flat_reserve);
  if (!proto.is_uniform) {
    is_uniform = false;
    ClearFlatVectors();
    if (flat_reserve > 0) {
      fallback.reserve(flat_reserve);
    }
  }
}

void ColumnarColumn::RetainOwner(std::shared_ptr<const void> owner) {
  if (owner == nullptr) {
    return;
  }
  if (encoding_owner == nullptr) {
    encoding_owner = std::move(owner);
    return;
  }
  if (encoding_owner.get() != owner.get()) {
    AppendUniqueSharedPtr(extra_owners, std::move(owner));
  }
}

void ColumnarColumn::RetainOwnersFrom(const ColumnarColumn& src) {
  if (this != &src) {
    ForEachColumnOwner(src, [&](const auto& o) { RetainOwner(o); });
  }
}

bool ColumnarColumn::UpgradeNullTo(ValueType value_type, bool unsigned_flag,
                                   bool interval_flag, size_t prev_rows) {
  if (type != ValueType::kNull || !IsUniformScalarType(value_type)) {
    return false;
  }
  if (encoding == Enc::kConstant && const_is_null) {
    type = value_type;
    is_unsigned = unsigned_flag;
    is_interval = interval_flag;
    has_null = (prev_rows > 0);
    return true;
  }
  if (!IsFlat() || !is_uniform) {
    return false;
  }
  Init(value_type, unsigned_flag, interval_flag, prev_rows + 1);
  if (prev_rows > 0) {
    SetNullRun(*this, 0, prev_rows);
  }
  return true;
}

void ColumnarColumn::AppendNull(size_t prev_rows) {
  if (encoding == Enc::kConstant &&
      ExtendConstantRun(*this, Value(), prev_rows, 1)) {
    return;
  }
  if (encoding == Enc::kDictionary) {
    if (borrowed_dict_u8 != nullptr) {
      MaterializeDictCodes(prev_rows);
    }
    has_null = true;
    dict_codes.push_back(kNullDictCode);
    return;
  }
  if (!IsFlat()) {
    MaterializeToFlat(prev_rows);
  }
  if (!is_uniform) {
    fallback.emplace_back();
    return;
  }
  if (type != ValueType::kNull) {
    EnsureNullBitmap(prev_rows);
    nulls.push_back(1);
    VisitFlat(*this, [](auto& v) { v.emplace_back(); });
  }
}

void ColumnarColumn::DemoteToFallback(size_t prev_rows) {
  if (!IsFlat()) {
    MaterializeToFlat(prev_rows);
  }
  if (!is_uniform) {
    return;
  }
  std::vector<Value> out;
  out.reserve(prev_rows);
  for (size_t r = 0; r < prev_rows; ++r) {
    Value v = ValueAt(r);
    EnsureFallbackValueOwned(v);
    out.push_back(std::move(v));
  }
  is_uniform = has_null = false;
  std::vector<uint8_t>().swap(nulls);
  std::vector<int64_t>().swap(ints);
  std::vector<double>().swap(doubles);
  std::vector<std::string_view>().swap(strings);
  fallback = std::move(out);
}

namespace {
void AppendRepeated(ColumnarColumn& c, const Value& v, size_t count,
                    ChunkStringArena* arena, size_t prev_rows,
                    bool upgrade_nonempty_null) {
  auto push_fb = [&]() {
    if (count == 1) {
      c.fallback.push_back(v);
    } else {
      c.fallback.resize(c.fallback.size() + count, v);
    }
  };
  if (c.encoding == Enc::kConstant &&
      ExtendConstantRun(c, v, prev_rows, count)) {
    return;
  }
  if (!c.IsFlat()) {
    c.MaterializeToFlat(prev_rows, arena);
  }
  if (!c.is_uniform) {
    push_fb();
    return;
  }
  if (v.IsNull()) {
    if (count == 1) {
      c.AppendNull(prev_rows);
    } else if (c.type != ValueType::kNull) {
      SetNullRun(c, prev_rows, count);
    }
    return;
  }
  if (c.type == ValueType::kNull && (prev_rows == 0 || upgrade_nonempty_null) &&
      CanBeUniformScalarValue(v)) {
    c.UpgradeNullTo(v.type, v.IsUnsigned(), v.IsInterval(), prev_rows);
  }
  if (!IsValueCompatibleWithColumn(c, v)) {
    c.DemoteToFallback(prev_rows);
    push_fb();
    return;
  }
  if (c.has_null) {
    c.nulls.resize(prev_rows + count, 0);
  }
  if (!AppendTypedRepeat(c, v, count, arena, prev_rows)) {
    c.DemoteToFallback(prev_rows);
    push_fb();
  }
}
}  // namespace

void ColumnarColumn::AppendValue(const Value& v, ChunkStringArena* arena,
                                 size_t prev_rows) {
  AppendRepeated(*this, v, 1, arena, prev_rows, true);
}

void ColumnarColumn::SyncFromBytecodeSink(const BytecodeColumnSink& sink,
                                          ChunkStringArena* arena,
                                          size_t added_rows) {
  type = sink.type;
  is_uniform = sink.is_uniform;
  has_null = sink.has_null;
  if (sink.may_borrow_constant_strings && is_uniform &&
      type == ValueType::kVarChar && arena != nullptr &&
      added_rows <= strings.size()) {
    for (size_t i = strings.size() - added_rows; i < strings.size(); ++i) {
      if (!has_null || nulls[i] == 0) {
        strings[i] = arena->Store(strings[i]);
      }
    }
  }
}

void ColumnarChunk::AppendKeepaliveUnique(std::shared_ptr<const void> owner) {
  AppendUniqueSharedPtr(keepalives, std::move(owner));
}

void ColumnarChunk::RetainColumnOwners(const ColumnarColumn& sc) {
  ForEachColumnOwner(sc, [&](const auto& o) { AppendKeepaliveUnique(o); });
}

void ColumnarChunk::InitFromSchema(const Schema& schema, size_t reserve_rows) {
  rows = 0;
  columns.resize(schema.ColumnCount());
  for (size_t c = 0; c < columns.size(); ++c) {
    const Column& col = schema.GetColumn(c);
    columns[c].Init(col.Type(), col.IsUnsigned(), col.IsInterval(),
                    reserve_rows);
  }
}

void ColumnarChunk::AppendRow(const Row& row) {
  ChunkStringArena* arena = string_arena.get();
  for (size_t c = 0; c < columns.size(); ++c) {
    if (c >= row.Count()) {
      columns[c].AppendNull(rows);
      continue;
    }
    const Value& v = row[c];
    if (arena == nullptr && v.type == ValueType::kVarChar &&
        columns[c].is_uniform &&
        (columns[c].type == ValueType::kVarChar ||
         columns[c].type == ValueType::kNull)) {
      arena = EnsureArena();
    }
    columns[c].AppendValue(v, arena, rows);
  }
  ++rows;
}

size_t ColumnarChunk::EstimatedBytes() const {
  size_t bytes = string_arena ? string_arena->allocated_bytes : 0;
  std::array<const ChunkGatherIndex*, 8> inline_gi{};
  size_t inline_count = 0;
  std::vector<const ChunkGatherIndex*> overflow_gi;
  for (const ColumnarColumn& col : columns) {
    bytes += col.EstimatedBytes();
    const ChunkGatherIndex* gi = col.gather_index.get();
    if (gi == nullptr ||
        std::ranges::find(inline_gi.begin(), inline_gi.begin() + inline_count,
                          gi) != inline_gi.begin() + inline_count ||
        std::ranges::find(overflow_gi, gi) != overflow_gi.end()) {
      continue;
    }
    if (inline_count < inline_gi.size()) {
      inline_gi[inline_count++] = gi;
    } else {
      overflow_gi.push_back(gi);
    }
    bytes += (gi->src_chunks.size() + gi->src_rows.size()) * sizeof(uint32_t);
  }
  return bytes;
}

bool ColumnarTable::TryAppendChunk(ColumnarChunk&& chunk) {
  if (chunk.rows == 0) {
    return true;
  }
  if (!ReserveTableCharge(memory_charge, chunk.EstimatedBytes())) {
    return false;
  }
  total_rows += chunk.rows;
  chunks.push_back(std::move(chunk));
  return true;
}

bool ColumnarTable::TryAppendTable(ColumnarTable&& other) {
  if (other.total_rows == 0 && other.chunks.empty()) {
    other.memory_charge.reset();
    return true;
  }
  const bool adopt_unique =
      other.memory_charge != nullptr && other.memory_charge.use_count() == 1;
  if (!adopt_unique &&
      !ReserveTableCharge(memory_charge, other.EstimatedBytes())) {
    return false;
  }
  for (auto& owner : other.keepalives) {
    AppendKeepalive(std::move(owner));
  }
  total_rows += std::exchange(other.total_rows, 0);
  ReserveGeometric(chunks, other.chunks.size());
  for (ColumnarChunk& chunk : other.chunks) {
    if (chunk.rows > 0) {
      chunks.push_back(std::move(chunk));
    }
  }
  if (adopt_unique && memory_charge == nullptr) {
    memory_charge = std::move(other.memory_charge);
  } else {
    if (adopt_unique) {
      memory_charge->Adopt(other.memory_charge->DetachBytes());
    }
    other.memory_charge.reset();
  }
  other.chunks.clear();
  return true;
}

size_t ColumnarTable::EstimatedBytes() const {
  size_t bytes = 0;
  for (const ColumnarChunk& chunk : chunks) {
    bytes += chunk.EstimatedBytes();
  }
  return bytes;
}

std::optional<size_t> LocalColumnOffset(const Schema& schema,
                                        const ColumnName& name) {
  return FindColumnOffset(schema, name, true);
}

std::optional<size_t> ResolveScalarColumnOffset(const Schema& schema,
                                                const ColumnName& name) {
  return FindColumnOffset(schema, name, false);
}

bool ColumnarColumn::AnyNonNull(size_t row_count) const noexcept {
  if (row_count == 0) {
    return false;
  }
  auto any_zero = [](const uint8_t* p, size_t n) {
    return p != nullptr && std::ranges::any_of(std::span(p, n), [](uint8_t b) {
             return b == 0;
           });
  };
  switch (encoding) {
    case Enc::kFlat:
      if (!is_uniform) {
        return std::ranges::any_of(
            std::span(fallback).first(std::min(row_count, fallback.size())),
            [](const Value& v) { return !v.IsNull(); });
      }
      if (type == ValueType::kNull) {
        return false;
      }
      return !has_null ||
             any_zero(nulls.data(), std::min(row_count, nulls.size()));
    case Enc::kConstant:
      return !const_is_null && type != ValueType::kNull;
    case Enc::kDictionary: {
      const size_t n =
          std::min(row_count, borrowed_dict_u8 != nullptr ? borrowed_count
                                                          : dict_codes.size());
      const size_t ec = DictEntryCount();
      for (size_t r = 0; r < n; ++r) {
        if (const uint32_t c = DictCodeAt(r); c != kNullDictCode && c < ec) {
          return true;
        }
      }
      return false;
    }
    case Enc::kFrameOfReference:
      return !has_null ? borrowed_count > 0
                       : any_zero(borrowed_nulls,
                                  std::min(row_count, borrowed_count));
    case Enc::kGathered: {
      if (gather_index == nullptr) {
        return false;
      }
      const size_t n = std::min(row_count, gather_index->src_rows.size());
      for (size_t r = 0; r < n; ++r) {
        const ColumnarColumn* leaf = nullptr;
        size_t lr = 0;
        if (ResolveLeaf(r, &leaf, &lr)) {
          return true;
        }
      }
      return false;
    }
  }
  return false;
}

void ColumnarColumn::MaterializeDictCodes(size_t prev_rows) {
  if (encoding != Enc::kDictionary || borrowed_dict_u8 == nullptr) {
    return;
  }
  const size_t n = std::min(prev_rows, borrowed_count);
  dict_codes.resize(n);
  for (size_t i = 0; i < n; ++i) {
    dict_codes[i] = DictCodeAt(i);
  }
  borrowed_dict_u8 = borrowed_nulls = nullptr;
  borrowed_count = 0;
}

void ColumnarColumn::MaterializeFlatInto(size_t row_count, ColumnarColumn* dst,
                                         ChunkStringArena* arena) const {
  const size_t n = row_count;
  dst->Init(type, is_unsigned, is_interval, n);
  if (IsFlat()) {
    *dst = *this;
    return;
  }
  if (!is_uniform) {
    dst->is_uniform = false;
    dst->ClearFlatVectors();
    dst->fallback.resize(n);
    for (size_t r = 0; r < n; ++r) {
      WriteValueInto(r, &dst->fallback[r]);
      EnsureFallbackValueOwned(dst->fallback[r]);
    }
    return;
  }
  if (encoding == Enc::kConstant) {
    if (const_is_null || type == ValueType::kNull) {
      if (type != ValueType::kNull) {
        SetNullRun(*dst, 0, n);
      }
      return;
    }
    VisitFlat(*dst, [&](auto& v) {
      using T = typename std::decay_t<decltype(v)>::value_type;
      if constexpr (std::is_same_v<T, int64_t>) {
        v.assign(n, const_int);
      } else if constexpr (std::is_same_v<T, double>) {
        v.assign(n, const_double);
      } else {
        v.assign(n, MaybeStore(const_string, arena));
      }
    });
    return;
  }
  if (encoding == Enc::kFrameOfReference) {
    if (has_null) {
      dst->has_null = true;
      dst->nulls.resize(n);
      if (borrowed_nulls != nullptr) {
        std::memcpy(dst->nulls.data(), borrowed_nulls, n);
      } else {
        std::memset(dst->nulls.data(), 0, n);
      }
    }
    dst->ints.resize(n);
    int64_t* __restrict di = dst->ints.data();
    if (for_width == 8) {
      std::memcpy(di, for_bytes, n * sizeof(int64_t));
    } else if (for_width > 4) {
      std::memset(di, 0, n * sizeof(int64_t));
    } else {
      for (size_t i = 0; i < n; ++i) {
        di[i] = ForIntAt(i);
      }
    }
    return;
  }
  if (encoding == Enc::kDictionary) {
    if (has_null) {
      dst->has_null = true;
      dst->nulls.resize(n);
    }
    const size_t ec = DictEntryCount();
    VisitFlat(*dst, [&](auto& out) {
      using T = typename std::decay_t<decltype(out)>::value_type;
      out.resize(n);
      for (size_t i = 0; i < n; ++i) {
        const uint32_t c = DictCodeAt(i);
        const bool null = (c == kNullDictCode || c >= ec);
        if (has_null) {
          dst->nulls[i] = null ? 1 : 0;
        }
        if (null) {
          out[i] = {};
        } else if constexpr (std::is_same_v<T, int64_t>) {
          out[i] = dict->IntEntryAt(c);
        } else if constexpr (std::is_same_v<T, double>) {
          out[i] = dict->DoubleEntries()[c];
        } else {
          out[i] = MaybeStore(dict->StringEntryAt(c), arena);
        }
      }
    });
    return;
  }
  if (encoding == Enc::kGathered && type != ValueType::kNull) {
    if (has_null) {
      dst->has_null = true;
      dst->nulls.resize(n);
    }
    VisitFlat(*dst, [n](auto& v) { v.resize(n); });
    if (IsIntLike(type) &&
        MaterializeGatheredNumeric(*this, n, dst, dst->ints)) {
      return;
    }
    if (type == ValueType::kDouble &&
        MaterializeGatheredNumeric(*this, n, dst, dst->doubles)) {
      return;
    }
    VisitFlat(*dst, [&](auto& out) {
      using T = typename std::decay_t<decltype(out)>::value_type;
      for (size_t r = 0; r < n; ++r) {
        const ColumnarColumn* leaf = nullptr;
        size_t lr = 0;
        if (!ResolveLeaf(r, &leaf, &lr)) {
          if (has_null) {
            dst->nulls[r] = 1;
          }
          continue;
        }
        if (has_null) {
          dst->nulls[r] = 0;
        }
        if constexpr (std::is_same_v<T, std::string_view>) {
          out[r] = MaybeStore(leaf->StringAt(lr), arena);
        } else {
          out[r] = ReadCol<T>(*leaf, lr);
        }
      }
    });
  }
}

void ColumnarColumn::MaterializeToFlat(size_t row_count,
                                       ChunkStringArena* arena) {
  if (IsFlat()) {
    return;
  }
  std::shared_ptr<ChunkStringArena> created;
  if (arena == nullptr && type == ValueType::kVarChar) {
    created = std::make_shared<ChunkStringArena>();
    arena = created.get();
  }
  ColumnarColumn flat;
  MaterializeFlatInto(row_count, &flat, arena);
  if (created != nullptr) {
    flat.local_arena = std::move(created);
  }
  *this = std::move(flat);
}

BytecodeColumnView ColumnarColumn::ToBytecodeViewSlice(
    size_t row_off, size_t row_cnt, ColumnarColumn* flat_scratch,
    ChunkStringArena* scratch_arena) const {
  if (IsFlat()) {
    return OffsetBytecodeView(AsBytecodeView(), row_off);
  }
  BytecodeColumnView v{.type = type,
                       .is_unsigned = is_unsigned,
                       .is_interval = is_interval,
                       .is_uniform = is_uniform,
                       .has_null = has_null};
  if (encoding == Enc::kConstant) {
    v.has_null = const_is_null || type == ValueType::kNull;
    v.encoding = BytecodeColumnView::Encoding::kConstant;
    v.const_is_null = const_is_null;
    v.const_int = const_int;
    v.const_double = const_double;
    v.const_string = const_string;
    return v;
  }
  if (encoding == Enc::kFrameOfReference && is_uniform && IsIntLike(type) &&
      (for_width == 0 || for_bytes != nullptr)) {
    v.nulls = (has_null && borrowed_nulls != nullptr)
                  ? (borrowed_nulls + row_off)
                  : nullptr;
    v.encoding = BytecodeColumnView::Encoding::kFrameOfReference;
    v.for_width = for_width;
    v.for_base = for_base;
    v.for_bytes = (for_bytes != nullptr && for_width != 0)
                      ? (for_bytes + (row_off * for_width))
                      : for_bytes;
    return v;
  }
  if (encoding == Enc::kDictionary && is_uniform && dict != nullptr &&
      (IsIntLike(type) || type == ValueType::kDouble ||
       type == ValueType::kVarChar)) {
    v.encoding = BytecodeColumnView::Encoding::kDictionary;
    if (borrowed_dict_u8 != nullptr && row_off < borrowed_count) {
      v.dict_codes_u8 = borrowed_dict_u8 + row_off;
      v.dict_code_count = borrowed_count - row_off;
      if (has_null && borrowed_nulls != nullptr) {
        v.nulls = borrowed_nulls + row_off;
      }
    } else if (borrowed_dict_u8 == nullptr && row_off < dict_codes.size()) {
      v.dict_codes_u32 = dict_codes.data() + row_off;
      v.dict_code_count = dict_codes.size() - row_off;
    }
    auto set_entries = [&](auto span, auto*& ptr) {
      ptr = span.data();
      v.dict_entry_count = span.size();
    };
    if (IsIntLike(type)) {
      set_entries(dict->IntEntries(), v.dict_ints);
    } else if (type == ValueType::kDouble) {
      set_entries(dict->DoubleEntries(), v.dict_doubles);
    } else if (!dict->flat_str_offsets.empty()) {
      v.dict_flat_str_offsets = dict->flat_str_offsets.data();
      v.dict_flat_str_bytes = dict->flat_str_bytes.data();
      v.dict_flat_str_bytes_size = dict->flat_str_bytes.size();
      v.dict_entry_count = dict->StringEntryCount();
    } else {
      set_entries(dict->entries, v.dict_strings);
    }
    return v;
  }
  MaterializeFlatInto(row_off + row_cnt, flat_scratch, scratch_arena);
  return OffsetBytecodeView(flat_scratch->AsBytecodeView(), row_off);
}

BytecodeColumnView ColumnarColumn::ToBytecodeView(
    size_t row_count, ColumnarColumn* flat_scratch,
    ChunkStringArena* scratch_arena) const {
  return ToBytecodeViewSlice(0, row_count, flat_scratch, scratch_arena);
}

void ColumnarColumn::AppendConstant(const Value& v, size_t count,
                                    ChunkStringArena* arena, size_t prev_rows) {
  if (count == 0) {
    return;
  }
  if (prev_rows == 0 && IsFlat() && is_uniform && CanBeUniformScalarValue(v)) {
    if (v.IsNull()) {
      SetConstantNull(type, is_unsigned, is_interval, count);
      return;
    }
    if (type == ValueType::kNull || SameMeta(v, *this)) {
      if (IsIntLike(v.type)) {
        SetConstantInt(v.type, v.IsUnsigned(), v.value.int_value, count);
        return;
      }
      if (v.type == ValueType::kDouble) {
        SetConstantDouble(v.value.double_value, count);
        return;
      }
      if (v.type == ValueType::kVarChar) {
        if (arena == nullptr && !v.value.varchar_value.empty()) {
          auto own = std::make_shared<ChunkStringArena>();
          SetConstantString(own->Store(v.value.varchar_value), v.IsInterval(),
                            count, own);
        } else {
          SetConstantString(MaybeStore(v.value.varchar_value, arena),
                            v.IsInterval(), count);
        }
        return;
      }
    }
  }
  AppendRepeated(*this, v, count, arena, prev_rows, false);
}

void ColumnarColumn::AppendSliceFrom(const ColumnarColumn& src,
                                     const uint32_t* sel, size_t count,
                                     ChunkStringArena* arena,
                                     size_t prev_rows) {
  if (count == 0) {
    return;
  }
  if (prev_rows == 0 && IsFlat() &&
      (type == ValueType::kNull || (src.is_uniform && SameMeta(src, *this)) ||
       (!is_uniform && !src.is_uniform))) {
    if (src.encoding == Enc::kConstant) {
      if (src.const_is_null || src.type == ValueType::kNull) {
        const bool keep = type != ValueType::kNull;
        SetConstantNull(keep ? type : src.type,
                        keep ? is_unsigned : src.is_unsigned,
                        keep ? is_interval : src.is_interval, count);
      } else if (src.type == ValueType::kVarChar) {
        SetConstantString(MaybeStore(src.const_string, arena), src.is_interval,
                          count,
                          arena == nullptr ? src.encoding_owner : nullptr);
        if (arena == nullptr) {
          RetainOwnersFrom(src);
        }
      } else if (src.type == ValueType::kDouble) {
        SetConstantDouble(src.const_double, count);
      } else {
        SetConstantInt(src.type, src.is_unsigned, src.const_int, count);
      }
      return;
    }
    if (src.encoding == Enc::kDictionary) {
      if (sel == nullptr && src.borrowed_dict_u8 != nullptr &&
          count <= src.borrowed_count) {
        SetBorrowedNarrowDict(src.dict, src.encoding_owner, src.type,
                              src.is_unsigned, src.is_interval, src.has_null,
                              src.borrowed_dict_u8, src.borrowed_nulls, count);
        RetainOwnersFrom(src);
        return;
      }
      Init(src.type, src.is_unsigned, src.is_interval, 0);
      encoding = Enc::kDictionary;
      encoding_owner = src.encoding_owner;
      extra_owners = src.extra_owners;
      dict = src.dict;
      has_null = src.has_null;
      CopyDictCodes(dict_codes, src, sel, count, 0);
      return;
    }
    if (src.encoding == Enc::kFrameOfReference && sel == nullptr &&
        count <= src.borrowed_count) {
      SetBorrowedFrameOfReference(src.encoding_owner, src.type, src.is_unsigned,
                                  src.for_width, src.for_base, src.for_bytes,
                                  src.has_null, src.borrowed_nulls, count);
      return;
    }
    if (src.encoding == Enc::kGathered && sel == nullptr &&
        src.gather_index != nullptr &&
        count == src.gather_index->src_rows.size() &&
        count == src.gather_index->src_chunks.size()) {
      SetGathered(src.gather_index, src.gather_col, src.type, src.is_unsigned,
                  src.is_interval, src.is_uniform, src.has_null);
      return;
    }
  }
  if (encoding == Enc::kDictionary && src.encoding == Enc::kDictionary &&
      dict == src.dict && SameMeta(src, *this)) {
    if (borrowed_dict_u8 != nullptr) {
      MaterializeDictCodes(prev_rows);
    }
    RetainOwnersFrom(src);
    has_null |= src.has_null;
    CopyDictCodes(dict_codes, src, sel, count, dict_codes.size());
    return;
  }
  if (!IsFlat()) {
    MaterializeToFlat(prev_rows, arena);
  }
  if (!is_uniform || !src.is_uniform || !SameMeta(src, *this)) {
    if (is_uniform && src.is_uniform && src.type == ValueType::kNull &&
        type != ValueType::kNull) {
      SetNullRun(*this, prev_rows, count);
      return;
    }
    if (!UpgradeNullTo(src.type, src.is_unsigned, src.is_interval, prev_rows)) {
      DemoteToFallback(prev_rows);
      ReserveGeometric(fallback, count);
      for (size_t i = 0; i < count; ++i) {
        Value v = src.ValueAt(sel != nullptr ? sel[i] : i);
        EnsureFallbackValueOwned(v);
        fallback.push_back(std::move(v));
      }
      return;
    }
  }
  if (type == ValueType::kNull) {
    return;
  }
  if (src.has_null && !has_null) {
    EnsureNullBitmap(prev_rows);
  }
  if (!src.IsFlat()) {
    if (has_null) {
      nulls.resize(prev_rows + count);
    }
    VisitFlat(*this, [&](auto& vec) {
      using T = typename std::decay_t<decltype(vec)>::value_type;
      vec.resize(prev_rows + count);
      T* __restrict dst = vec.data() + prev_rows;
      uint8_t* __restrict dn = has_null ? nulls.data() + prev_rows : nullptr;
      for (size_t i = 0; i < count; ++i) {
        const size_t r = sel != nullptr ? sel[i] : i;
        const bool null = src.IsNull(r);
        if (dn != nullptr) {
          dn[i] = null ? 1 : 0;
        }
        if constexpr (std::is_same_v<T, std::string_view>) {
          dst[i] =
              null ? std::string_view{} : MaybeStore(src.StringAt(r), arena);
        } else {
          dst[i] = null ? T{} : ReadCol<T>(src, r);
        }
      }
    });
    if (type == ValueType::kVarChar && arena == nullptr) {
      RetainOwnersFrom(src);
    }
    return;
  }
  const auto append_slice = [sel, count](auto& dest, const auto& source) {
    if (sel == nullptr) {
      dest.insert(dest.end(), source.data(), source.data() + count);
    } else {
      for (size_t i = 0; i < count; ++i) {
        dest.push_back(source[sel[i]]);
      }
    }
  };
  if (has_null) {
    if (src.has_null) {
      append_slice(nulls, src.nulls);
    } else {
      nulls.insert(nulls.end(), count, uint8_t{0});
    }
  }
  if (type == ValueType::kVarChar && arena != nullptr) {
    for (size_t i = 0; i < count; ++i) {
      const size_t row = sel != nullptr ? sel[i] : i;
      strings.push_back(src.has_null && src.nulls[row] != 0
                            ? std::string_view{}
                            : arena->Store(src.strings[row]));
    }
    return;
  }
  VisitFlat(*this, [&](auto& vec) {
    using T = typename std::decay_t<decltype(vec)>::value_type;
    append_slice(vec, FlatVec<T>(src));
  });
  if (type == ValueType::kVarChar) {
    RetainOwnersFrom(src);
  }
}

std::string_view SliceUtf8SubstringView(std::string_view s, int64_t start,
                                        int64_t length,
                                        bool has_length) noexcept {
  if (s.empty() || (has_length && length <= 0)) {
    return {};
  }
  size_t first_cp = 0;
  while (first_cp < s.size() && IsUtf8Cont(s[first_cp])) {
    ++first_cp;
  }
  if (first_cp >= s.size()) {
    return {};
  }
  size_t actual_start = 0;
  if (start > 0) {
    actual_start = static_cast<size_t>(start - 1);
  } else if (start < 0 && start != std::numeric_limits<int64_t>::min()) {
    const int64_t total = Utf8CodePointCountSwar(s.substr(first_cp));
    actual_start = total + start > 0 ? static_cast<size_t>(total + start) : 0;
  }
  if (actual_start >= s.size() - first_cp) {
    return {};
  }
  if (first_cp == 0 && actual_start == 0 && has_length) {
    const auto len_u = static_cast<size_t>(length);
    if (len_u <= s.size() &&
        std::ranges::all_of(s.substr(0, len_u),
                            [](char c) {
                              return (static_cast<unsigned char>(c) & 0x80U) ==
                                     0U;
                            }) &&
        (len_u == s.size() || !IsUtf8Cont(s[len_u]))) {
      return s.substr(0, len_u);
    }
  }
  const size_t byte_start = AdvanceUtf8Cps(s, first_cp, actual_start);
  if (byte_start >= s.size()) {
    return {};
  }
  if (!has_length) {
    return s.substr(byte_start);
  }
  return s.substr(
      byte_start,
      AdvanceUtf8Cps(s, byte_start, static_cast<size_t>(length)) - byte_start);
}

bool ColumnarColumn::AppendSubstringFrom(const ColumnarColumn& src,
                                         size_t src_offset, const uint32_t* sel,
                                         size_t count, int64_t start,
                                         int64_t length, bool has_length,
                                         size_t prev_rows) {
  if (count == 0) {
    return true;
  }
  auto row_at = [&](size_t i) {
    return sel != nullptr ? sel[i] : (src_offset + i);
  };
  auto slice = [&](std::string_view sv) {
    return SliceUtf8SubstringView(sv, start, length, has_length);
  };
  auto prep_flat = [&]() -> bool {
    if (!IsFlat()) {
      MaterializeToFlat(prev_rows, nullptr);
    }
    if (is_uniform && type == ValueType::kNull) {
      UpgradeNullTo(ValueType::kVarChar, false, false, prev_rows);
    }
    if (!is_uniform || type != ValueType::kVarChar || is_interval) {
      return false;
    }
    if (src.is_uniform && src.has_null && !has_null) {
      EnsureNullBitmap(prev_rows);
    }
    if (has_null) {
      nulls.resize(prev_rows + count, 0);
    }
    strings.resize(prev_rows + count);
    return true;
  };
  auto mark_null = [&](size_t i) {
    if (!has_null) {
      EnsureNullBitmap(prev_rows + count);
    }
    nulls[prev_rows + i] = 1;
  };
  const bool can_init_const =
      prev_rows == 0 && IsFlat() && !is_interval &&
      (type == ValueType::kNull || type == ValueType::kVarChar);
  if (!src.is_uniform) {
    for (size_t i = 0; i < count; ++i) {
      const Value v = src.ValueAt(row_at(i));
      if (!v.IsNull() && (v.type != ValueType::kVarChar || v.IsInterval())) {
        return false;
      }
    }
    if (!prep_flat()) {
      return false;
    }
    for (size_t i = 0; i < count; ++i) {
      if (const Value v = src.ValueAt(row_at(i)); v.IsNull()) {
        mark_null(i);
      } else {
        strings[prev_rows + i] =
            EnsureLocalArena()->Store(slice(v.AsStringView()));
      }
    }
    return true;
  }
  if (src.type != ValueType::kNull &&
      (src.type != ValueType::kVarChar || src.is_interval)) {
    return false;
  }
  if (src.type == ValueType::kNull ||
      (src.encoding == Enc::kConstant && src.const_is_null)) {
    if (can_init_const) {
      SetConstantNull(ValueType::kVarChar, false, false, count);
    } else {
      AppendConstant(Value(), count, nullptr, prev_rows);
    }
    return true;
  }
  if (src.encoding == Enc::kConstant) {
    const std::string_view sliced = slice(src.const_string);
    if (can_init_const) {
      SetConstantString(sliced, false, count, src.encoding_owner);
      RetainOwnersFrom(src);
      return true;
    }
    if (encoding == Enc::kConstant && type == ValueType::kVarChar &&
        !is_interval && !const_is_null && const_string == sliced) {
      const_rows = std::max(const_rows, prev_rows) + count;
      return true;
    }
    if (!prep_flat()) {
      return false;
    }
    std::fill_n(strings.data() + prev_rows, count, sliced);
    RetainOwnersFrom(src);
    return true;
  }
  if (!prep_flat()) {
    return false;
  }
  std::string_view* __restrict dst_s = strings.data() + prev_rows;
  if (src.encoding == Enc::kDictionary && src.dict != nullptr &&
      src.dict->StringEntryCount() <= 4096) {
    const size_t ec = src.dict->StringEntryCount();
    std::vector<std::string_view> dict_sliced(ec);
    for (size_t e = 0; e < ec; ++e) {
      dict_sliced[e] = slice(src.dict->StringEntryAt(e));
    }
    for (size_t i = 0; i < count; ++i) {
      const size_t r = row_at(i);
      const uint32_t code = src.DictCodeAt(r);
      if ((src.has_null && src.IsNull(r)) || code >= ec) {
        mark_null(i);
      } else {
        dst_s[i] = dict_sliced[code];
      }
    }
  } else if (src.IsFlat() && !src.has_null && sel == nullptr &&
             src_offset + count <= src.strings.size()) {
    const std::string_view* __restrict s = src.strings.data() + src_offset;
    for (size_t i = 0; i < count; ++i) {
      dst_s[i] = slice(s[i]);
    }
  } else {
    for (size_t i = 0; i < count; ++i) {
      if (const size_t r = row_at(i); src.IsNull(r)) {
        mark_null(i);
      } else {
        dst_s[i] = slice(src.StringAt(r));
      }
    }
  }
  RetainOwnersFrom(src);
  return true;
}

CompiledColumnarProjection CompiledColumnarProjection::Compile(
    const std::vector<Expression>& expressions, const Schema& input_schema,
    Schema out_schema) {
  CompiledColumnarProjection plan;
  plan.output_schema = std::move(out_schema);
  plan.items.reserve(expressions.size());
  plan.all_fast = true;
  for (const Expression& expr : expressions) {
    Item item = CompileProjectionItem(expr, input_schema);
    plan.all_fast &= (item.kind != Kind::kFallback);
    plan.items.push_back(std::move(item));
  }
  return plan;
}

namespace {

bool ProjectNullCoalesce(ColumnarColumn& col, const ColumnarColumn& c0,
                         const ColumnarColumn& c1, const Column& sc_out,
                         size_t row_off, size_t row_cnt, bool full_chunk) {
  if (!SameMeta(c0, sc_out) || !SameMeta(c1, sc_out)) {
    return false;
  }
  if (!c0.has_null && c0.type != ValueType::kNull) {
    if (full_chunk) {
      col.AppendSliceFrom(c0, nullptr, row_cnt, nullptr, 0);
    } else {
      CopyFlatSubrange(col, c0, row_off, row_cnt);
    }
    return true;
  }
  if (!c0.is_uniform || !c1.is_uniform) {
    return false;
  }
  col.Init(sc_out.Type(), sc_out.IsUnsigned(), sc_out.IsInterval(), row_cnt);
  bool any_null = false;
  std::vector<uint8_t> out_nulls(c1.has_null ? row_cnt : 0, 0);
  const bool ok = VisitFlat(col, [&](auto& out_vec) {
    using T = typename std::decay_t<decltype(out_vec)>::value_type;
    out_vec.resize(row_cnt);
    if (c0.IsFlat() && c1.IsFlat()) {
      const T* v0 = FlatVec<T>(c0).data() + row_off;
      const T* v1 = FlatVec<T>(c1).data() + row_off;
      const uint8_t* n0 =
          c0.nulls.empty() ? nullptr : c0.nulls.data() + row_off;
      const uint8_t* n1 = (c1.has_null && !c1.nulls.empty())
                              ? c1.nulls.data() + row_off
                              : nullptr;
      for (size_t i = 0; i < row_cnt; ++i) {
        const bool is_n0 = (n0 != nullptr && n0[i] != 0);
        out_vec[i] = is_n0 ? v1[i] : v0[i];
        if (is_n0 && n1 != nullptr && n1[i] != 0) {
          out_nulls[i] = 1;
          any_null = true;
        }
      }
      return;
    }
    for (size_t i = 0; i < row_cnt; ++i) {
      const size_t r = row_off + i;
      if (!c0.IsNull(r)) {
        out_vec[i] = ReadCol<T>(c0, r);
      } else if (!c1.IsNull(r)) {
        out_vec[i] = ReadCol<T>(c1, r);
      } else {
        if (out_nulls.empty()) {
          out_nulls.resize(row_cnt, 0);
        }
        out_nulls[i] = 1;
        any_null = true;
      }
    }
  });
  if (!ok) {
    return false;
  }
  if (any_null) {
    col.has_null = true;
    col.nulls = std::move(out_nulls);
  }
  return true;
}

// Returns 1=done, 0=err_out set, -1=unsupported.
int ProjectSubCoalesce(ColumnarColumn& col, const ColumnarColumn& c0,
                       const ColumnarColumn& c1, const Value& constant,
                       size_t row_off, size_t row_cnt, Status* err_out) {
  const ValueType vt = constant.type;
  const bool c0_null =
      c0.type == ValueType::kNull && c0.encoding != Enc::kGathered;
  const bool c1_null =
      c1.type == ValueType::kNull && c1.encoding != Enc::kGathered;
  auto valid = [&](const ColumnarColumn& c, bool all_null) {
    return all_null || (c.is_uniform && !c.is_unsigned && !c.is_interval &&
                        (c.encoding == Enc::kGathered || c.type == vt));
  };
  if (!valid(c0, c0_null) || !valid(c1, c1_null) ||
      (vt != ValueType::kInt64 && vt != ValueType::kDouble)) {
    return -1;
  }
  if (c0_null) {
    col.SetConstantNull(vt, false, false, row_cnt);
    return 1;
  }
  col.Init(vt, false, false, row_cnt);
  std::vector<uint8_t> out_nulls(row_cnt, 0);
  bool any_null = false;
  if (vt == ValueType::kInt64) {
    if (!EvalSubCoalesce(row_off, row_cnt, c0, c1, c1_null,
                         constant.value.int_value, col.ints, out_nulls,
                         &any_null, err_out)) {
      return 0;
    }
  } else {
    EvalSubCoalesce(row_off, row_cnt, c0, c1, c1_null,
                    constant.value.double_value, col.doubles, out_nulls,
                    &any_null, err_out);
  }
  if (any_null) {
    col.has_null = true;
    col.nulls = std::move(out_nulls);
  }
  return 1;
}

}  // namespace

StatusOr<std::optional<std::shared_ptr<ColumnarTable>>> TryProjectColumnarTable(
    const CompiledColumnarProjection& plan, const ColumnarTable& input,
    std::shared_ptr<const ColumnarTable>* mutable_input) {
  using OptTable = std::optional<std::shared_ptr<ColumnarTable>>;
  if (!plan.all_fast) {
    return OptTable(std::nullopt);
  }
  const size_t nitems = plan.items.size();
  if (mutable_input != nullptr && *mutable_input != nullptr &&
      mutable_input->get() == &input && mutable_input->use_count() == 1 &&
      !input.chunks.empty() &&
      std::ranges::all_of(plan.items, [](const auto& item) {
        return item.kind == Proj::Kind::kPassThrough;
      })) {
    auto& mut_in = *const_cast<ColumnarTable*>(mutable_input->get());
    auto out = std::make_shared<ColumnarTable>();
    out->keepalives = std::move(mut_in.keepalives);
    out->chunks.reserve(mut_in.chunks.size());
    std::vector<size_t> ref_counts;
    for (ColumnarChunk& src : mut_in.chunks) {
      if (src.rows == 0) {
        continue;
      }
      ref_counts.assign(src.columns.size(), 0);
      for (const auto& item : plan.items) {
        if (item.src_col < ref_counts.size()) {
          ++ref_counts[item.src_col];
        }
      }
      ColumnarChunk dst;
      dst.columns.resize(nitems);
      dst.string_arena = std::move(src.string_arena);
      dst.keepalives = std::move(src.keepalives);
      dst.rows = src.rows;
      for (size_t k = 0; k < nitems; ++k) {
        const auto& item = plan.items[k];
        if (item.src_col < src.columns.size()) {
          ColumnarColumn& sc = src.columns[item.src_col];
          dst.RetainColumnOwners(sc);
          dst.columns[k] =
              (--ref_counts[item.src_col] == 0) ? std::move(sc) : sc;
        } else {
          dst.columns[k].AppendConstant(Value(), src.rows, nullptr, 0);
        }
      }
      out->total_rows += dst.rows;
      out->chunks.push_back(std::move(dst));
    }
    mutable_input->reset();
    return OptTable(std::move(out));
  }

  auto out = std::make_shared<ColumnarTable>();
  out->keepalives = input.keepalives;
  if (input.total_rows == 0 || input.chunks.empty()) {
    return OptTable(std::move(out));
  }
  const size_t nchunks = input.chunks.size();
  size_t max_in_cols = 0;
  for (const ColumnarChunk& c : input.chunks) {
    max_in_cols = std::max(max_in_cols, c.columns.size());
  }
  std::vector<uint8_t> needed_col(max_in_cols, 0);
  for (const auto& item : plan.items) {
    if (item.kind == Proj::Kind::kBytecode && item.bytecode.has_value()) {
      for (const auto& inst : item.bytecode->Instructions()) {
        if (inst.opcode == BytecodeOp::kLoadColumn &&
            inst.operand < needed_col.size()) {
          needed_col[inst.operand] = 1;
        }
      }
    }
  }
  const size_t max_workers = input.total_rows >= 4096
                                 ? ParallelWorkerCount(input.total_rows / 2048)
                                 : 1;
  const bool slice_single =
      nchunks == 1 && max_workers > 1 && input.chunks[0].rows >= 16384 &&
      std::ranges::all_of(input.chunks[0].columns, [](const auto& sc) {
        return sc.is_uniform && (sc.IsFlat() || sc.encoding == Enc::kGathered);
      });
  std::vector<ColumnarChunk> out_chunks(slice_single ? max_workers : nchunks);
  std::atomic<bool> abort_flag{false};
  std::atomic<uint8_t> unsupported_flag{0};

  const auto eval_range = [&](size_t ci, size_t row_off, size_t row_cnt,
                              size_t out_idx, Status* err_out) {
    if (abort_flag.load(std::memory_order_relaxed) || row_cnt == 0) {
      return;
    }
    auto fail_unsupported = [&]() {
      unsupported_flag.store(1, std::memory_order_relaxed);
      abort_flag.store(true, std::memory_order_relaxed);
    };
    const ColumnarChunk& src = input.chunks[ci];
    ColumnarChunk& dst = out_chunks[out_idx];
    const bool full_chunk = (row_off == 0 && row_cnt == src.rows);
    auto copy_col = [&](ColumnarColumn& col, const ColumnarColumn& sc) {
      if (full_chunk) {
        col.AppendSliceFrom(sc, nullptr, row_cnt, nullptr, 0);
      } else {
        CopyFlatSubrange(col, sc, row_off, row_cnt);
      }
    };
    dst.InitFromSchema(plan.output_schema, 0);
    if (src.string_arena != nullptr) {
      dst.AppendKeepaliveUnique(src.string_arena);
    }
    for (const auto& k : src.keepalives) {
      dst.AppendKeepaliveUnique(k);
    }
    std::vector<BytecodeColumnView> views;
    std::vector<ColumnarColumn> view_scratches;
    for (size_t k = 0; k < nitems; ++k) {
      const auto& item = plan.items[k];
      ColumnarColumn& col = dst.columns[k];
      switch (item.kind) {
        case Proj::Kind::kPassThrough:
          if (item.src_col < src.columns.size()) {
            const ColumnarColumn& sc = src.columns[item.src_col];
            dst.RetainColumnOwners(sc);
            copy_col(col, sc);
          } else {
            col.AppendConstant(Value(), row_cnt, nullptr, 0);
          }
          break;
        case Proj::Kind::kConstant:
          col.AppendConstant(item.constant, row_cnt,
                             item.constant.type == ValueType::kVarChar
                                 ? dst.EnsureArena()
                                 : nullptr,
                             0);
          break;
        case Proj::Kind::kNullCoalesce:
        case Proj::Kind::kSubCoalesceConst: {
          if (item.src_col >= src.columns.size() ||
              item.alt_col >= src.columns.size()) {
            fail_unsupported();
            return;
          }
          const ColumnarColumn& c0 = src.columns[item.src_col];
          const ColumnarColumn& c1 = src.columns[item.alt_col];
          dst.RetainColumnOwners(c0);
          dst.RetainColumnOwners(c1);
          if (item.kind == Proj::Kind::kNullCoalesce) {
            if (!ProjectNullCoalesce(col, c0, c1,
                                     plan.output_schema.GetColumn(k), row_off,
                                     row_cnt, full_chunk)) {
              fail_unsupported();
              return;
            }
          } else {
            const int rc = ProjectSubCoalesce(col, c0, c1, item.constant,
                                              row_off, row_cnt, err_out);
            if (rc <= 0) {
              if (rc < 0) {
                fail_unsupported();
              } else {
                abort_flag.store(true, std::memory_order_relaxed);
              }
              return;
            }
          }
          break;
        }
        case Proj::Kind::kSubstring:
          if (item.src_col >= src.columns.size()) {
            col.AppendConstant(Value(), row_cnt, nullptr, 0);
          } else {
            const ColumnarColumn& sc = src.columns[item.src_col];
            dst.RetainColumnOwners(sc);
            if (!col.AppendSubstringFrom(sc, row_off, nullptr, row_cnt,
                                         item.substr_start, item.substr_length,
                                         item.substr_has_length, 0)) {
              fail_unsupported();
              return;
            }
          }
          break;
        case Proj::Kind::kBytecode: {
          if (views.empty()) {
            views.resize(src.columns.size());
            view_scratches.resize(src.columns.size());
            for (size_t c = 0; c < src.columns.size(); ++c) {
              if (c >= needed_col.size() || needed_col[c] == 0) {
                continue;
              }
              const ColumnarColumn& sc = src.columns[c];
              dst.RetainColumnOwners(sc);
              if (full_chunk) {
                views[c] =
                    sc.ToBytecodeView(src.rows, &view_scratches[c], nullptr);
              } else if (sc.encoding != Enc::kGathered) {
                views[c] = sc.ToBytecodeViewSlice(row_off, row_cnt,
                                                  &view_scratches[c], nullptr);
              } else {
                CopyFlatSubrange(view_scratches[c], sc, row_off, row_cnt);
                views[c] = view_scratches[c].AsBytecodeView();
              }
            }
          }
          const Column& sc_out = plan.output_schema.GetColumn(k);
          col.Init(sc_out.Type(), sc_out.IsUnsigned(), sc_out.IsInterval(),
                   row_cnt);
          BytecodeColumnSink sink = col.AsBytecodeSink(0);
          Status eval_err{Status::kSuccess};
          const auto st = item.bytecode->TryEvaluateColumnarBatch(
              views, nullptr, row_cnt, &sink, &eval_err);
          if (st == BytecodeProgram::FastEval::kDone) {
            col.SyncFromBytecodeSink(
                sink,
                sink.may_borrow_constant_strings ? dst.EnsureArena() : nullptr,
                row_cnt);
          } else if (st == BytecodeProgram::FastEval::kError) {
            *err_out = std::move(eval_err);
            abort_flag.store(true, std::memory_order_relaxed);
            return;
          } else {
            fail_unsupported();
            return;
          }
          break;
        }
        case Proj::Kind::kFallback:
          fail_unsupported();
          return;
      }
    }
    dst.rows = row_cnt;
  };

  const size_t workers =
      slice_single ? max_workers : std::min(max_workers, nchunks);
  std::vector<Status> errs(workers, Status::kSuccess);
  auto run_worker = [&](size_t w) {
    if (slice_single) {
      const size_t total = input.chunks[0].rows;
      const size_t lo = (total * w) / workers;
      eval_range(0, lo, ((total * (w + 1)) / workers) - lo, w, &errs[w]);
      return;
    }
    const size_t hi = (nchunks * (w + 1)) / workers;
    for (size_t ci = (nchunks * w) / workers;
         ci < hi && !abort_flag.load(std::memory_order_relaxed); ++ci) {
      eval_range(ci, 0, input.chunks[ci].rows, ci, &errs[w]);
      if (!errs[w].ok()) {
        break;
      }
    }
  };
  if (workers <= 1) {
    run_worker(0);
  } else {
    RETURN_IF_FAIL(RunParallelTasks(workers, run_worker));
  }
  for (const Status& st : errs) {
    RETURN_IF_FAIL(st);
  }
  if (unsupported_flag.load(std::memory_order_relaxed) != 0) {
    return OptTable(std::nullopt);
  }
  for (ColumnarChunk& c : out_chunks) {
    RETURN_IF_FAIL(out->TryAppendChunkStatus(std::move(c)));
  }
  return OptTable(std::move(out));
}

StatusOr<std::shared_ptr<ColumnarTable>> TrySliceColumnarTable(
    const ColumnarTable& input, size_t begin, size_t count) {
  auto out = std::make_shared<ColumnarTable>();
  out->keepalives = input.keepalives;
  if (count == 0 || begin >= input.total_rows) {
    return out;
  }
  const size_t end = std::min(input.total_rows, begin + count);
  size_t cursor = 0;
  for (const ColumnarChunk& src : input.chunks) {
    const size_t c_begin = cursor;
    cursor += src.rows;
    if (cursor <= begin || c_begin >= end || src.rows == 0) {
      continue;
    }
    const size_t lo = c_begin < begin ? begin - c_begin : 0;
    const size_t hi = std::min(src.rows, end - c_begin);
    if (lo == 0 && hi == src.rows) {
      RETURN_IF_FAIL(out->TryAppendChunkStatus(ColumnarChunk(src)));
      continue;
    }
    const size_t sub_count = hi - lo;
    ColumnarChunk sub;
    sub.rows = sub_count;
    sub.string_arena = src.string_arena;
    sub.keepalives = src.keepalives;
    sub.columns.resize(src.columns.size());
    std::vector<uint32_t> sel;
    std::vector<
        std::pair<const ChunkGatherIndex*, std::shared_ptr<ChunkGatherIndex>>>
        sliced_gathers;
    auto slice_gather = [&](const std::shared_ptr<const ChunkGatherIndex>& gi)
        -> std::shared_ptr<ChunkGatherIndex> {
      for (const auto& [k, v] : sliced_gathers) {
        if (k == gi.get()) {
          return v;
        }
      }
      auto sg = std::make_shared<ChunkGatherIndex>();
      sg->source_table = gi->source_table;
      const auto dlo = static_cast<std::ptrdiff_t>(lo);
      const auto dhi = static_cast<std::ptrdiff_t>(hi);
      sg->src_chunks.assign(gi->src_chunks.begin() + dlo,
                            gi->src_chunks.begin() + dhi);
      sg->src_rows.assign(gi->src_rows.begin() + dlo,
                          gi->src_rows.begin() + dhi);
      sg->has_null =
          gi->has_null && std::ranges::any_of(sg->src_rows, [](uint32_t sr) {
            return sr == ChunkGatherIndex::kNullRow;
          });
      sliced_gathers.emplace_back(gi.get(), sg);
      return sg;
    };
    for (size_t c = 0; c < src.columns.size(); ++c) {
      const ColumnarColumn& scol = src.columns[c];
      ColumnarColumn& dcol = sub.columns[c];
      const uint8_t* bn =
          scol.borrowed_nulls != nullptr ? scol.borrowed_nulls + lo : nullptr;
      if (scol.encoding == Enc::kConstant) {
        dcol.InitEmptyLike(scol, 0);
        dcol.AppendSliceFrom(scol, nullptr, sub_count, nullptr, 0);
      } else if (scol.encoding == Enc::kFrameOfReference &&
                 hi <= scol.borrowed_count) {
        dcol.SetBorrowedFrameOfReference(
            scol.encoding_owner, scol.type, scol.is_unsigned, scol.for_width,
            scol.for_base,
            scol.for_bytes != nullptr ? scol.for_bytes + (lo * scol.for_width)
                                      : nullptr,
            scol.has_null, bn, sub_count);
      } else if (scol.encoding == Enc::kDictionary &&
                 scol.borrowed_dict_u8 != nullptr &&
                 hi <= scol.borrowed_count) {
        dcol.SetBorrowedNarrowDict(scol.dict, scol.encoding_owner, scol.type,
                                   scol.is_unsigned, scol.is_interval,
                                   scol.has_null, scol.borrowed_dict_u8 + lo,
                                   bn, sub_count);
      } else if (scol.encoding == Enc::kGathered &&
                 scol.gather_index != nullptr &&
                 hi <= scol.gather_index->src_rows.size() &&
                 hi <= scol.gather_index->src_chunks.size()) {
        dcol.SetGathered(slice_gather(scol.gather_index), scol.gather_col,
                         scol.type, scol.is_unsigned, scol.is_interval,
                         scol.is_uniform, scol.has_null);
      } else if (scol.encoding == Enc::kGathered) {
        dcol.InitEmptyLike(scol, sub_count);
        for (size_t row = lo; row < hi; ++row) {
          dcol.AppendValue(scol.ValueAt(row), nullptr, row - lo);
        }
      } else {
        if (sel.empty()) {
          sel.resize(sub_count);
          std::iota(sel.begin(), sel.end(), static_cast<uint32_t>(lo));
        }
        dcol.InitEmptyLike(scol, sub_count);
        dcol.AppendSliceFrom(scol, sel.data(), sub_count, nullptr, 0);
      }
    }
    RETURN_IF_FAIL(out->TryAppendChunkStatus(std::move(sub)));
  }
  return out;
}

std::shared_ptr<ColumnarTable> SliceColumnarTable(const ColumnarTable& input,
                                                  size_t begin, size_t count) {
  return UnwrapOrBadAlloc(TrySliceColumnarTable(input, begin, count));
}

Status MaterializeColumnarTableToRows(const ColumnarTable& table,
                                      const Schema& schema,
                                      std::vector<Row>* out_rows,
                                      bool* uniform_ok) {
  out_rows->clear();
  if (uniform_ok != nullptr) {
    *uniform_ok = false;
  }
  if (table.total_rows == 0 || table.chunks.empty()) {
    return Status::kSuccess;
  }
  out_rows->resize(table.total_rows);
  std::vector<size_t> offsets(table.chunks.size(), 0);
  size_t running = 0;
  bool all_uniform = true;
  const size_t schema_cols = schema.ColumnCount();
  for (size_t ci = 0; ci < table.chunks.size(); ++ci) {
    offsets[ci] = std::exchange(running, running + table.chunks[ci].rows);
    all_uniform &= (table.chunks[ci].columns.size() == schema_cols);
    for (size_t c = 0; c < schema_cols && all_uniform; ++c) {
      const ColumnarColumn& col = table.chunks[ci].columns[c];
      all_uniform = col.is_uniform && col.type != ValueType::kNull &&
                    SameMeta(col, schema.GetColumn(c));
    }
  }
  if (uniform_ok != nullptr) {
    *uniform_ok = all_uniform;
  }
  const Status st =
      RunParallelRanges(ChunkWorkers(table.total_rows, table.chunks.size()),
                        table.chunks.size(), [&](size_t ci) {
                          const ColumnarChunk& chunk = table.chunks[ci];
                          Row* dst = out_rows->data() + offsets[ci];
                          for (size_t r = 0; r < chunk.rows; ++r) {
                            chunk.MaterializeRowInto(r, &dst[r]);
                          }
                        });
  if (!st.ok()) {
    out_rows->clear();
    if (uniform_ok != nullptr) {
      *uniform_ok = false;
    }
  }
  return st;
}

StatusOr<std::shared_ptr<ColumnarTable>> TryProjectColumnarTableBySlots(
    const ColumnarTable& input, std::span<const slot_t> slots,
    bool* all_uniform_out) {
  auto out = std::make_shared<ColumnarTable>();
  out->keepalives = input.keepalives;
  bool all_uniform = input.total_rows > 0;
  for (const ColumnarChunk& src : input.chunks) {
    if (src.rows == 0) {
      continue;
    }
    ColumnarChunk dst;
    dst.rows = src.rows;
    dst.string_arena = src.string_arena;
    dst.keepalives = src.keepalives;
    dst.columns.resize(slots.size());
    for (size_t k = 0; k < slots.size(); ++k) {
      if (slots[k] < src.columns.size()) {
        dst.columns[k] = src.columns[slots[k]];
      } else {
        dst.columns[k].SetConstantNull(ValueType::kNull, false, false,
                                       src.rows);
      }
      all_uniform &= dst.columns[k].is_uniform;
    }
    RETURN_IF_FAIL(out->TryAppendChunkStatus(std::move(dst)));
  }
  if (all_uniform_out != nullptr) {
    *all_uniform_out = all_uniform && out->total_rows > 0;
  }
  return out;
}

std::shared_ptr<ColumnarTable> ProjectColumnarTableBySlots(
    const ColumnarTable& input, std::span<const slot_t> slots,
    bool* all_uniform_out) {
  return UnwrapOrBadAlloc(
      TryProjectColumnarTableBySlots(input, slots, all_uniform_out));
}

StatusOr<std::shared_ptr<ColumnarTable>> BuildColumnarTableFromRows(
    const Schema& schema, std::span<const Row> rows) {
  auto table = std::make_shared<ColumnarTable>();
  if (rows.empty()) {
    return table;
  }
  const size_t total = rows.size();
  const size_t num_chunks =
      (total + kColumnarChunkRows - 1) / kColumnarChunkRows;
  table->chunks.resize(num_chunks);
  RETURN_IF_FAIL(RunParallelRanges(
      ChunkWorkers(total, num_chunks), num_chunks, [&](size_t ci) {
        const size_t lo = ci * kColumnarChunkRows;
        const size_t hi = std::min(total, lo + kColumnarChunkRows);
        ColumnarChunk& chunk = table->chunks[ci];
        chunk.InitFromSchema(schema, hi - lo);
        for (size_t r = lo; r < hi; ++r) {
          chunk.AppendRow(rows[r]);
        }
      }));
  table->total_rows = total;
  return table;
}

}  // namespace tinylamb::relational_detail
