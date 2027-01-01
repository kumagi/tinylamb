/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cctype>
#include <charconv>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <limits>
#include <memory>
#include <new>
#include <numeric>
#include <optional>
#include <ostream>
#include <span>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/container_util.hpp"
#include "common/flat_hash_map.hpp"
#include "common/hash.hpp"
#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/extended_float.hpp"
#include "common/platform/int128_conversion.hpp"
#include "common/scope_exit.hpp"
#include "common/spill/spill_store.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "common/value_type.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/ooc/alloc_safe.hpp"
#include "executor/detail/ooc/chunk_codec.hpp"
#include "executor/detail/ooc/external_sorter.hpp"
#include "executor/detail/ooc/spillable_store.hpp"
#include "executor/detail/ooc/tile_builder.hpp"
#include "executor/detail/ooc/tuple_row_layout.hpp"
#include "executor/detail/pipeline/ooc_common.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "executor/detail/relational_sort_limit.hpp"
#include "executor/detail/window_eval.hpp"
#include "executor/detail/window_eval_internal.hpp"
#include "expression/binary_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/collation.hpp"
#include "expression/constant_value.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/interval_expression.hpp"
#include "expression/jit.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/phys_type.hpp"
#include "expression/rewrite.hpp"
#include "expression/tier_c0.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "page/row_position.hpp"
#include "transaction/transaction.hpp"
#include "type/collation.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"
#include "type/numeric.hpp"
#include "type/row.hpp"
#include "type/row_block_codec.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

using VT = ValueType;
using SC = StatusCode;
using WFB = WindowFrameBoundType;
using WFU = WindowFrameUnit;
using WFE = WindowFrameExclusion;
using ExtF = platform::ExtendedFloat;

constexpr size_t kWindowBlockTargetBytes = 32768;
constexpr size_t kMinWindowMemBudget = 16384;
// Avoid 64 KiB TupleDataCollection block allocation for tiny streamed runs.
constexpr size_t kStreamTupleMinRows = 64;
// Planned sinks are depth 0; a partition child is one deeper.
constexpr uint32_t kMaxWindowPartitionDepth = 3;

void RecordPeakRows(std::atomic<size_t>& peak, size_t rows) {
  size_t previous = peak.load(std::memory_order_relaxed);
  while (previous < rows && !peak.compare_exchange_weak(
                                previous, rows, std::memory_order_relaxed)) {
  }
}

[[nodiscard]] Value EmptyWindowAggValue(const std::string& fn) {
  return (fn == "COUNT" || fn == "COUNTIF") ? Value(int64_t{0}) : Value();
}

[[nodiscard]] bool ParseStrictDouble(std::string_view sv,
                                     double* out) noexcept {
  while (!sv.empty() &&
         std::isspace(static_cast<unsigned char>(sv.front())) != 0) {
    sv.remove_prefix(1);
  }
  if (sv.empty()) {
    return false;
  }
  if (sv.front() == '+') {
    sv.remove_prefix(1);
    if (sv.empty() || sv.front() == '-') {
      return false;
    }
  }
  double val = 0.0;
  const auto [ptr, ec] = std::from_chars(sv.data(), sv.data() + sv.size(), val);
  if (ec != std::errc{} || ptr != sv.data() + sv.size()) {
    return false;
  }
  *out = val;
  return true;
}

// Frame offsets are int64_t while the running row counter is size_t. A very
// large PRECEDING offset can underflow a plain integer addition (UB), so
// clamp the sum to int64_t's bounds instead.
int64_t SaturatingFrameIndex(size_t k, int64_t delta) noexcept {
  const int64_t k_signed = std::cmp_greater(k, uint64_t{INT64_MAX})
                               ? INT64_MAX
                               : static_cast<int64_t>(k);
  int64_t result = 0;
  if (__builtin_add_overflow(k_signed, delta, &result)) {
    return delta < 0 ? INT64_MIN : INT64_MAX;
  }
  return result;
}

StatusOr<Value> EvalWindowExpr(const Expression& expr, const Row& row,
                               const Schema& schema, TransactionContext* txn) {
  if (!expr) {
    return Value();
  }
  if (txn != nullptr) {
    static const relational_detail::CteMap kEmptyCtes;
    relational_detail::Scope scope{.row = &row, .schema = &schema};
    return relational_detail::TryEvaluate(expr, scope, nullptr, *txn,
                                          kEmptyCtes);
  }
  if (expr->Type() == TypeTag::kColumnValue) {
    const ColumnName& col = expr->AsColumnValue().GetColumnName();
    const int offset = schema.Offset(col);
    if (offset >= 0 && static_cast<size_t>(offset) < row.Count()) {
      return row[static_cast<size_t>(offset)];
    }
    return StatusError(SC::kNotExists,
                       "column not found in EvalWindowExpr: " + col.ToString());
  }
  return expr->TryEvaluate(row, schema);
}

StatusOr<bool> PassesWindowWhereFilter(const Expression& where_filter,
                                       const Row& row, const Schema& schema,
                                       TransactionContext* txn) {
  if (where_filter == nullptr) {
    return true;
  }
  ASSIGN_OR_RETURN(Value, wf, EvalWindowExpr(where_filter, row, schema, txn));
  return relational_detail::Truthy(wf);
}

StatusOr<Value> EvalStaticWindowExpr(const Expression& expr,
                                     TransactionContext* txn) {
  if (expr->Type() == TypeTag::kConstantValue) {
    return expr->AsConstantValue().GetValue();
  }
  static const Schema kEmptySchema;
  static const Row kEmptyRow;
  return EvalWindowExpr(expr, kEmptyRow, kEmptySchema, txn);
}

// Peers fold each text by its own tag, as CanonicalDistinctValue does: untagged
// 'X' is not a peer of an und:ci 'x'.
bool SameKeyValue(const Value& a, const Value& b) noexcept {
  if (a.type == VT::kVarChar && b.type == VT::kVarChar &&
      a.IsCaseInsensitive() != b.IsCaseInsensitive()) {
    return CompareFoldedVarChar(a.value.varchar_value, a.IsCaseInsensitive(),
                                b.value.varchar_value,
                                b.IsCaseInsensitive()) == 0;
  }
  return EqualUnderCollation(a, b);
}

bool SamePartitionTuple(const std::vector<Value>& a,
                        const std::vector<Value>& b) noexcept {
  if (a.size() != b.size()) {
    return false;
  }
  for (size_t i = 0; i < a.size(); ++i) {
    if (!SameKeyValue(a[i], b[i])) {
      return false;
    }
  }
  return true;
}

Value KeyAt(const Row& row, slot_t slot) {
  return slot < row.Count() ? row[slot] : Value();
}

std::vector<Value> ExtractKeys(const Row& row, std::span<const slot_t> slots) {
  std::vector<Value> out;
  out.reserve(slots.size());
  for (const slot_t slot : slots) {
    out.push_back(KeyAt(row, slot));
  }
  return out;
}

Row TrimToWidth(Row&& full_row, size_t width) {
  if (full_row.values_.size() > width) {
    full_row.values_.resize(width);
  }
  return std::move(full_row);
}

bool IsRankingWindowFunction(std::string_view fn) {
  return fn == "ROW_NUMBER" || fn == "RANK" || fn == "DENSE_RANK";
}

// What a running aggregate over UNBOUNDED PRECEDING .. CURRENT ROW reads
// beyond the rows before it: nothing (ROWS) or its whole peer group
// (RANGE, or the default frame under ORDER BY). kNone for any other call.
enum class RunningFrame : uint8_t { kNone, kRows, kPeers };

RunningFrame ClassifyRunningAggregate(const WindowFunctionCallExpression& w) {
  const std::string_view fn = w.function;
  if ((fn != "SUM" && fn != "AVG" && fn != "MIN" && fn != "MAX" &&
       fn != "COUNT") ||
      w.order_by.empty() || w.where_filter != nullptr || w.distinct ||
      !w.inner_order_by.empty() || w.inner_limit.has_value() ||
      w.exclusion != WFE::kNone || w.ignore_nulls) {
    return RunningFrame::kNone;
  }
  if (!w.has_frame) {
    return RunningFrame::kPeers;
  }
  if (w.frame_start.type != WFB::kUnboundedPreceding ||
      w.frame_end.type != WFB::kCurrentRow || w.frame_start.offset ||
      w.frame_end.offset) {
    return RunningFrame::kNone;
  }
  if (w.frame_unit == WFU::kRows) {
    return RunningFrame::kRows;
  }
  return w.frame_unit == WFU::kGroups ? RunningFrame::kNone
                                      : RunningFrame::kPeers;
}

bool IsCountStarCall(const WindowFunctionCallExpression& window) {
  return window.function == "COUNT" &&
         (window.args.empty() ||
          (window.args.size() == 1 && window.args[0] != nullptr &&
           window.args[0]->Type() == TypeTag::kColumnValue &&
           window.args[0]->AsColumnValue().GetColumnName().name == "*"));
}

double NumericValueOf(const Value& value) noexcept {
  if (value.type == VT::kDouble) {
    return value.value.double_value;
  }
  if (value.type == VT::kNumeric) {
    return value.value.numeric_value.ToDouble();
  }
  if (value.type == VT::kInt64) {
    return value.IsUnsigned() ? static_cast<double>(static_cast<uint64_t>(
                                    value.value.int_value))
                              : static_cast<double>(value.value.int_value);
  }
  return std::numeric_limits<double>::quiet_NaN();
}

// Widen an INT64/UINT64 key without going through `double`, so 2^63-ish
// values keep their exact magnitude and ordering. Mirrors window_eval's
// FrameNumericOf (the canonical RANGE frame arithmetic).
ExtF FrameNumericOf(const Value& value) noexcept {
  if (value.type == VT::kInt64) {
    return value.IsUnsigned()
               ? static_cast<ExtF>(static_cast<uint64_t>(value.value.int_value))
               : static_cast<ExtF>(value.value.int_value);
  }
  return static_cast<ExtF>(NumericValueOf(value));
}

std::string WindowCollationTag(Collation c) {
  return c == Collation::kNone ? ""
                               : "@c" + std::to_string(static_cast<int>(c));
}

std::string WindowExprToken(const Expression& expr) {
  std::string tok = expr ? expr->ToString() : "";
  tok += WindowCollationTag(CollationOfExpression(expr));
  return tok;
}

std::string WindowCanonicalPartitionKey(
    const std::vector<Expression>& partition_by) {
  std::vector<std::string> tokens;
  tokens.reserve(partition_by.size());
  for (const Expression& expr : partition_by) {
    tokens.push_back(WindowExprToken(expr));
  }
  std::ranges::sort(tokens);
  std::string key;
  for (const std::string& tok : tokens) {
    key += std::to_string(tok.size());
    key.push_back(':');
    key += tok;
  }
  return key;
}

std::string WindowOrderTermToken(const WindowOrderTerm& t) {
  std::string tok = WindowExprToken(t.expression);
  tok += t.ascending ? ":A" : ":D";
  tok += t.nulls_first.value_or(t.ascending) ? ":NF" : ":NL";
  return tok;
}

std::vector<std::string> WindowOrderTokens(
    const std::vector<WindowOrderTerm>& order_by) {
  std::vector<std::string> tokens;
  tokens.reserve(order_by.size());
  for (const WindowOrderTerm& t : order_by) {
    tokens.push_back(WindowOrderTermToken(t));
  }
  return tokens;
}

bool IsOrderTokenPrefix(const std::vector<std::string>& shorter,
                        const std::vector<std::string>& longer) noexcept {
  if (shorter.size() > longer.size()) {
    return false;
  }
  for (size_t i = 0; i < shorter.size(); ++i) {
    if (shorter[i] != longer[i]) {
      return false;
    }
  }
  return true;
}

// Returns true when a window call's result is invariant to intra-peer row
// ordering, so it may safely share a sort pass with a longer compatible
// ORDER BY prefix without altering tie results even relative to input order.
bool IsPeerOrderInvariantWindowCall(const WindowFunctionCallExpression& call) {
  if (!call.inner_order_by.empty() || call.inner_limit.has_value()) {
    return false;
  }
  std::string fn = AsciiToUpper(call.function);
  if (fn == "RANK" || fn == "DENSE_RANK" || fn == "PERCENT_RANK" ||
      fn == "CUME_DIST") {
    return true;
  }
  const bool commutative_agg =
      fn == "COUNT" || fn == "COUNTIF" || fn == "SUM" || fn == "AVG" ||
      fn == "MIN" || fn == "MAX" || fn == "BIT_AND" || fn == "BIT_OR" ||
      fn == "BIT_XOR" || fn == "LOGICAL_AND" || fn == "LOGICAL_OR" ||
      fn == "BOOL_AND" || fn == "BOOL_OR" || fn == "EVERY" ||
      fn == "VARIANCE" || fn == "VAR_SAMP" || fn == "VAR_POP" ||
      fn == "STDDEV" || fn == "STDDEV_SAMP" || fn == "STDDEV_POP";
  if (!commutative_agg) {
    return false;
  }
  if (call.order_by.empty()) {
    if (!call.has_frame) {
      return true;
    }
    return call.frame_unit != WindowFrameUnit::kRows &&
           call.frame_start.type == WindowFrameBoundType::kUnboundedPreceding &&
           call.frame_end.type == WindowFrameBoundType::kUnboundedFollowing;
  }
  if (!call.has_frame) {
    return true;  // Default SQL frame with ORDER BY is RANGE.
  }
  return call.frame_unit == WindowFrameUnit::kRange ||
         call.frame_unit == WindowFrameUnit::kGroups;
}

std::string WindowOrderTermsKey(const std::vector<Expression>& partition_by,
                                const std::vector<WindowOrderTerm>& order_by) {
  std::string key;
  key += "P[";
  for (size_t i = 0; i < partition_by.size(); ++i) {
    if (i > 0) {
      key += ", ";
    }
    key += WindowExprToken(partition_by[i]);
  }
  key += "]O[";
  for (size_t i = 0; i < order_by.size(); ++i) {
    if (i > 0) {
      key += ", ";
    }
    const WindowOrderTerm& t = order_by[i];
    key += WindowExprToken(t.expression);
    key += t.ascending ? " ASC" : " DESC";
    key += t.nulls_first.value_or(t.ascending) ? " NF" : " NL";
  }
  key += "]";
  return key;
}

// Batched SpillSegmentWriter encoding Rows via `WriteRowBlock`.
class SegmentRowWriter {
 public:
  SegmentRowWriter(SpillStore* store,
                   size_t block_target_bytes = kWindowBlockTargetBytes,
                   QueryMemoryGrant* grant = nullptr)
      : writer_(store, SpillStore::kBlockSize),
        block_target_bytes_(std::max<size_t>(4096, block_target_bytes)) {
    if (grant != nullptr) {
      const size_t refill = std::min<size_t>(
          QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes,
          std::max<size_t>(16384, block_target_bytes_));
      cache_.emplace(grant, refill);
    }
  }

  SegmentRowWriter(const SegmentRowWriter&) = delete;
  SegmentRowWriter& operator=(const SegmentRowWriter&) = delete;
  SegmentRowWriter(SegmentRowWriter&&) = delete;
  SegmentRowWriter& operator=(SegmentRowWriter&&) = delete;
  ~SegmentRowWriter() {
    if (cache_.has_value()) {
      cache_->ReleaseAll();
    }
  }

  Status Append(const Row& row) { return AppendImpl(row); }
  Status Append(Row&& row) { return AppendImpl(std::move(row)); }

  StatusOr<SpillSegmentId> Finish() {
    RETURN_IF_FAIL(FlushBlock());
    return writer_.Finish(true);
  }

  void Abort() noexcept {
    std::vector<Row>().swap(pending_);
    std::string().swap(scratch_);
    pending_bytes_ = 0;
    pending_reserved_bytes_ = 0;
    if (cache_.has_value()) {
      cache_->ReleaseAll();
    }
    writer_.Abort();  // NOLINT(bugprone-unused-return-value): best-effort
                      // rollback preserves the primary error.
  }

 private:
  template <typename R>
  Status AppendImpl(R&& row) {
    const size_t row_bytes = EstimateRowMemoryBytes(row);
    bool reserved = false;
    RETURN_IF_FAIL(EnsureCapacityForRow(row_bytes, &reserved));
    Status st = RunAllocSafeWithRollback(
        [&]() -> Status {
          pending_.push_back(std::forward<R>(row));
          return Status::kSuccess;
        },
        [&]() {
          if (reserved && cache_.has_value()) {
            cache_->Release(row_bytes);
          }
        });
    if (!st.ok()) {
      return st;
    }
    pending_bytes_ += row_bytes;
    if (reserved) {
      pending_reserved_bytes_ += row_bytes;
    }
    if (pending_bytes_ >= block_target_bytes_ || pending_.size() >= 256) {
      return FlushBlock();
    }
    return Status::kSuccess;
  }

  Status EnsureCapacityForRow(size_t row_bytes, bool* reserved_out) {
    *reserved_out = false;
    if (!pending_.empty() &&
        WillAddExceed(pending_bytes_, row_bytes, block_target_bytes_)) {
      RETURN_IF_FAIL(FlushBlock());
    }
    if (cache_.has_value()) {
      if (cache_->Reserve(row_bytes)) {
        *reserved_out = true;
        return Status::kSuccess;
      }
      if (!pending_.empty()) {
        RETURN_IF_FAIL(FlushBlock());
        if (cache_.has_value()) {
          *reserved_out = cache_->Reserve(row_bytes);
        }
      }
    }
    return Status::kSuccess;
  }

  Status FlushBlock() {
    if (pending_.empty()) {
      return Status::kSuccess;
    }
    const Status st = RunAllocSafe([&]() -> Status {
      return WriteRowBlock(&writer_, pending_, &scratch_);
    });
    pending_.clear();
    if (cache_.has_value() && pending_reserved_bytes_ > 0) {
      cache_->Release(pending_reserved_bytes_);
    }
    pending_bytes_ = 0;
    pending_reserved_bytes_ = 0;
    const size_t trim_cap =
        std::max<size_t>(block_target_bytes_ * 4, size_t{256} << 10);
    if (scratch_.capacity() > trim_cap) {
      std::string().swap(scratch_);
    }
    return st;
  }

  SpillSegmentWriter writer_;
  size_t block_target_bytes_;
  std::optional<QueryMemoryGrant::LocalBatchCache> cache_;
  std::vector<Row> pending_;
  size_t pending_bytes_{0};
  size_t pending_reserved_bytes_{0};
  std::string scratch_;
};

// Sequential SpillSegmentReader streaming Rows via `RowBlockStreamReader`.
class SegmentRowReader {
 public:
  SegmentRowReader(const SpillStore* store, SpillSegmentId id,
                   size_t buffer_bytes = SpillStore::kBlockSize)
      : reader_(store, id, buffer_bytes), stream_(&reader_) {}

  Status Open() {
    stream_.Reset();
    return reader_.Open();
  }

  StatusOr<bool> Next(Row* out) { return stream_.NextRow(out); }

 private:
  SpillSegmentReader reader_;
  RowBlockStreamReader stream_;
};

// Block-indexed SpillSegmentReader allowing bounded-memory random row access
// by zero-based row index within a spilled sorted partition segment.
class SegmentIndexedReader {
 public:
  SegmentIndexedReader(const SpillStore* store, SpillSegmentId id,
                       size_t buffer_bytes = SpillStore::kBlockSize)
      : reader_(store, id, buffer_bytes) {}

  Status Open() {
    RETURN_IF_FAIL(reader_.Open());
    blocks_.clear();
    InvalidateCache();
    uint64_t next_row = 0;
    static constexpr size_t kMaxBlockEntries = 8192;
    size_t stride = 1;
    size_t block_idx = 0;
    RETURN_IF_FAIL(RunAllocSafeWithRollback(
        [&]() -> Status {
          blocks_.reserve(std::min<size_t>(kMaxBlockEntries, 64));
          while (!reader_.Eof()) {
            if ((block_idx & 4095U) == 0) {
              RETURN_IF_FAIL(CheckOocCancel(nullptr));
            }
            const uint64_t off = reader_.Offset();
            uint32_t row_count = 0;
            uint32_t payload_bytes = 0;
            RETURN_IF_FAIL(ReadBlockHeader(&row_count, &payload_bytes));
            if (block_idx % stride == 0) {
              if (blocks_.size() >= kMaxBlockEntries) {
                size_t write_idx = 0;
                for (size_t i = 0; i < blocks_.size(); i += 2) {
                  blocks_[write_idx++] = blocks_[i];
                }
                blocks_.resize(write_idx);
                stride *= 2;
              }
              if (block_idx % stride == 0) {
                blocks_.push_back(BlockEntry{.offset = off,
                                             .first_row = next_row,
                                             .row_count = row_count});
              }
            }
            ++block_idx;
            next_row += row_count;
            RETURN_IF_FAIL(
                reader_.Seek(off + (sizeof(uint32_t) * 2) + payload_bytes));
          }
          return Status::kSuccess;
        },
        [&]() { std::vector<BlockEntry>().swap(blocks_); }));
    total_rows_ = next_row;
    return Status::kSuccess;
  }

  Status ReadAt(uint64_t row_idx, Row* out) {
    if (row_idx >= total_rows_) {
      return StatusError(SC::kInvalidArgument,
                         "SegmentIndexedReader row index out of range");
    }
    if (cached_block_row_count_ > 0 && row_idx >= cached_block_first_row_ &&
        row_idx < cached_block_first_row_ + cached_block_row_count_) {
      *out =
          cached_rows_[static_cast<size_t>(row_idx - cached_block_first_row_)];
      return Status::kSuccess;
    }
    if (next_block_valid_ && row_idx == next_block_first_row_ &&
        reader_.Offset() == next_block_offset_) {
      return ReadBlockAt(next_block_first_row_, 0, out);
    }
    auto it = std::upper_bound(blocks_.begin(), blocks_.end(), row_idx,
                               [](uint64_t target, const BlockEntry& b) {
                                 return target < b.first_row;
                               });
    if (it == blocks_.begin()) {
      return StatusError(SC::kCorrupt,
                         "SegmentIndexedReader block directory lookup failed");
    }
    --it;
    uint64_t cur_first_row = it->first_row;
    next_block_valid_ = false;
    RETURN_IF_FAIL(reader_.Seek(it->offset));
    while (!reader_.Eof()) {
      const uint64_t cur_off = reader_.Offset();
      uint32_t row_count = 0;
      uint32_t payload_bytes = 0;
      RETURN_IF_FAIL(ReadBlockHeader(&row_count, &payload_bytes));
      if (row_idx < cur_first_row + row_count) {
        RETURN_IF_FAIL(reader_.Seek(cur_off));
        return ReadBlockAt(cur_first_row,
                           static_cast<size_t>(row_idx - cur_first_row), out);
      }
      cur_first_row += row_count;
      RETURN_IF_FAIL(
          reader_.Seek(cur_off + (sizeof(uint32_t) * 2) + payload_bytes));
    }
    return StatusError(SC::kCorrupt,
                       "SegmentIndexedReader failed to locate target block");
  }

  [[nodiscard]] uint64_t TotalRows() const noexcept { return total_rows_; }

 private:
  Status ReadBlockAt(uint64_t first_row, size_t local_idx, Row* out) {
    InvalidateCache();
    while (!reader_.Eof()) {
      ASSIGN_OR_RETURN(bool, got_block,
                       ReadRowBlock(&reader_, &cached_rows_, &scratch_));
      if (!got_block) {
        return StatusError(SC::kCorrupt,
                           "SegmentIndexedReader failed to read row block");
      }
      if (cached_rows_.empty()) {
        continue;
      }
      if (local_idx >= cached_rows_.size()) {
        return StatusError(SC::kCorrupt,
                           "SegmentIndexedReader block row count mismatch");
      }
      CommitCache(first_row);
      *out = cached_rows_[local_idx];
      return Status::kSuccess;
    }
    return StatusError(SC::kCorrupt, "SegmentIndexedReader block read hit EOF");
  }
  void InvalidateCache() noexcept {
    cached_rows_.clear();
    cached_block_first_row_ = std::numeric_limits<uint64_t>::max();
    cached_block_row_count_ = 0;
    next_block_valid_ = false;
  }

  void CommitCache(uint64_t first_row) noexcept {
    cached_block_first_row_ = first_row;
    cached_block_row_count_ = cached_rows_.size();
    next_block_first_row_ = first_row + cached_rows_.size();
    next_block_offset_ = reader_.Offset();
    next_block_valid_ = !reader_.Eof();
  }

  Status ReadBlockHeader(uint32_t* row_count, uint32_t* payload_bytes) {
    std::array<uint32_t, 2> header{0, 0};
    RETURN_IF_FAIL(reader_.ReadExact(header.data(), sizeof(header)));
    if (header[1] > reader_.Remaining() ||
        header[0] > header[1] / sizeof(uint32_t)) {
      return StatusError(SC::kCorrupt, "truncated row block payload");
    }
    *row_count = header[0];
    *payload_bytes = header[1];
    return Status::kSuccess;
  }
  struct BlockEntry {
    uint64_t offset{0};
    uint64_t first_row{0};
    uint64_t row_count{0};
  };

  SpillSegmentReader reader_;
  std::vector<BlockEntry> blocks_;
  std::vector<Row> cached_rows_;
  uint64_t cached_block_first_row_{std::numeric_limits<uint64_t>::max()};
  uint64_t cached_block_row_count_{0};
  uint64_t next_block_first_row_{std::numeric_limits<uint64_t>::max()};
  uint64_t next_block_offset_{0};
  bool next_block_valid_{false};
  uint64_t total_rows_{0};
  std::string scratch_;
};

// Returns true iff `expr` does not reference table columns or volatile
// subexpressions and therefore evaluates identically on every row.
bool IsStaticScalarExpr(const Expression& expr) {
  if (!expr) {
    return true;
  }
  if (!expr->TouchedColumns().empty()) {
    return false;
  }
  switch (expr->Type()) {
    case TypeTag::kConstantValue:
    case TypeTag::kIntervalExp:
      return true;
    case TypeTag::kQueryExp:
      return false;
    case TypeTag::kBinaryExp: {
      const auto& b = expr->AsBinaryExpression();
      return IsStaticScalarExpr(b.Left()) && IsStaticScalarExpr(b.Right());
    }
    case TypeTag::kUnaryExp:
      return IsStaticScalarExpr(expr->AsUnaryExpression().Child());
    case TypeTag::kCastExp:
      return IsStaticScalarExpr(expr->AsCastExpression().Child());
    case TypeTag::kFunctionCallExp: {
      const auto& fn = expr->AsFunctionCallExpression();
      if (fn.FuncName() == "RAND" || fn.FuncName() == "RANDOM" ||
          fn.FuncName() == "UUID" || fn.FuncName() == "GENERATE_UUID") {
        return false;
      }
      // NOLINTNEXTLINE(readability-use-anyofallof) explicit loop is clearer
      // here
      for (const Expression& arg :  // NOLINT(readability-use-anyofallof)
           fn.Args()) {             // NOLINT(readability-use-anyofallof)
        if (!IsStaticScalarExpr(arg)) {
          return false;
        }
      }
      return true;
    }
    default:
      return false;
  }
}

StatusOr<int64_t> ValidateIntOffsetValue(const Value& val,
                                         std::string_view err_null,
                                         std::string_view err_non_int,
                                         std::string_view err_negative,
                                         bool disallow_zero = false) {
  if (val.IsNull()) {
    return StatusError(SC::kInvalidArgument, std::string(err_null));
  }
  if (val.type != VT::kInt64) {
    return StatusError(SC::kInvalidArgument, std::string(err_non_int));
  }
  const int64_t off = val.value.int_value;
  if (disallow_zero ? off <= 0 : off < 0) {
    return StatusError(SC::kInvalidArgument, std::string(err_negative));
  }
  return off;
}

// Evaluates constant non-negative integer ROWS/LAG/LEAD offset arguments.
StatusOr<int64_t> ParseConstantIntOffset(const Expression& expr,
                                         TransactionContext* txn,
                                         std::string_view err_null,
                                         std::string_view err_non_int,
                                         std::string_view err_negative) {
  if (!expr ||
      (expr->Type() != TypeTag::kConstantValue && !IsStaticScalarExpr(expr))) {
    return StatusError(SC::kInvalidArgument, std::string(err_non_int));
  }
  ASSIGN_OR_RETURN(Value, v, EvalStaticWindowExpr(expr, txn));
  return ValidateIntOffsetValue(v, err_null, err_non_int, err_negative);
}

bool IsDynamicNthCall(const WindowFunctionCallExpression& call) {
  return call.function == "NTH_VALUE" && call.args.size() >= 2 &&
         !IsStaticScalarExpr(call.args[1]);
}

// True for a DOUBLE NaN.  NaN sorts before (ASC) / after (DESC) the finite
// run yet never satisfies a bound comparison, so it breaks the ordered
// scan's early-stop assumption: window_eval has no early stop (it scans
// every candidate), so a NaN candidate must be skipped, not treated as the
// end of the matching run.
bool IsNaNOrderKey(const Value& value) {
  return value.type == VT::kDouble && std::isnan(value.value.double_value);
}

Status ValidateNonNegativeFrameOffset(const Value& val, const char* type_err) {
  if (val.IsNull()) {
    return StatusError(
        SC::kInvalidArgument,
        "Window frame offset for PRECEDING or FOLLOWING cannot be NULL");
  }
  if (val.type != VT::kInt64 && val.type != VT::kDouble) {
    return StatusError(SC::kInvalidArgument, type_err);
  }
  const ExtF off = FrameNumericOf(val);
  if (platform::IsNaN(off)) {
    return StatusError(
        SC::kInvalidArgument,
        "Window frame offset for PRECEDING or FOLLOWING cannot be NaN");
  }
  if (off < static_cast<ExtF>(0)) {
    return StatusError(
        SC::kInvalidArgument,
        "Window frame offset for PRECEDING or FOLLOWING must be non-negative");
  }
  return Status::kSuccess;
}

class PeerGroupCursor {
 public:
  PeerGroupCursor(const SpillStore* store, SpillSegmentId id,
                  size_t buffer_bytes, std::span<const slot_t> order_slots)
      : reader_(store, id, buffer_bytes), order_slots_(order_slots) {}

  Status Open() {
    next_idx_ = 0;
    ahead_valid_ = false;
    eof_ = false;
    ahead_row_ = Row();
    ahead_keys_.clear();
    return reader_.Open();
  }

  template <typename OnRow>
  StatusOr<uint64_t> NextGroup(uint64_t* start_idx, uint64_t* end_idx,
                               OnRow&& on_row) {
    if (!ahead_valid_) {
      if (eof_) {
        return uint64_t{0};
      }
      ASSIGN_OR_RETURN(bool, got, reader_.Next(&ahead_row_));
      if (!got) {
        eof_ = true;
        return uint64_t{0};
      }
      ahead_idx_ = next_idx_++;
      ahead_keys_ = ExtractKeys(ahead_row_, order_slots_);
      ahead_valid_ = true;
    }
    const uint64_t g_start = ahead_idx_;
    uint64_t g_end = g_start;
    const std::vector<Value> group_keys = std::move(ahead_keys_);
    ahead_valid_ = false;
    RETURN_IF_FAIL(on_row(ahead_row_));
    uint64_t count = 1;
    while (!eof_) {
      Row nxt;
      ASSIGN_OR_RETURN(bool, got, reader_.Next(&nxt));
      if (!got) {
        eof_ = true;
        break;
      }
      const uint64_t cur_idx = next_idx_++;
      std::vector<Value> nxt_keys = ExtractKeys(nxt, order_slots_);
      if (SamePartitionTuple(group_keys, nxt_keys)) {
        g_end = cur_idx;
        RETURN_IF_FAIL(on_row(nxt));
        ++count;
      } else {
        ahead_row_ = std::move(nxt);
        ahead_keys_ = std::move(nxt_keys);
        ahead_idx_ = cur_idx;
        ahead_valid_ = true;
        break;
      }
    }
    if (start_idx != nullptr) {
      *start_idx = g_start;
    }
    if (end_idx != nullptr) {
      *end_idx = g_end;
    }
    return count;
  }

 private:
  SegmentRowReader reader_;
  std::span<const slot_t> order_slots_;
  uint64_t next_idx_{0};
  bool ahead_valid_{false};
  bool eof_{false};
  uint64_t ahead_idx_{0};
  Row ahead_row_;
  std::vector<Value> ahead_keys_;
};

struct RangeBoundSpec {
  WindowFrameBoundType type{WFB::kCurrentRow};
  bool is_interval{false};
  IntervalValue interval;
  ExtF numeric{0};
};

StatusOr<RangeBoundSpec> ParseRangeBoundSpec(const WindowFrameBound& bound,
                                             TransactionContext* txn) {
  RangeBoundSpec spec;
  spec.type = bound.type;
  if (bound.type != WFB::kOffsetPreceding &&
      bound.type != WFB::kOffsetFollowing) {
    return spec;
  }
  if (!bound.offset) {
    return StatusError(SC::kInvalidArgument, "RANGE offset must be numeric");
  }
  auto make_interval =
      [&](const IntervalValue& iv) -> StatusOr<RangeBoundSpec> {
    if (iv.months < 0 || iv.days < 0 || iv.nanos < 0) {
      return StatusError(SC::kInvalidArgument,
                         "Window frame interval offset for PRECEDING or "
                         "FOLLOWING must be non-negative");
    }
    spec.is_interval = true;
    spec.interval = iv;
    return spec;
  };
  if (bound.offset->Type() == TypeTag::kIntervalExp) {
    return make_interval(
        bound.offset->AsIntervalExpression().GetIntervalValue());
  }
  if (bound.offset->Type() != TypeTag::kConstantValue &&
      !IsStaticScalarExpr(bound.offset)) {
    return StatusError(SC::kInvalidArgument,
                       "RANGE offset must be constant numeric");
  }
  ASSIGN_OR_RETURN(Value, off_val, EvalStaticWindowExpr(bound.offset, txn));
  if (off_val.type == VT::kInterval) {
    return make_interval(off_val.AsInterval());
  }
  if (off_val.type == VT::kVarChar) {
    if (StatusOr<IntervalValue> interval =
            IntervalValue::TryParse(off_val.value.varchar_value);
        interval.HasValue()) {
      return make_interval(interval.Value());
    }
  }
  RETURN_IF_FAIL(
      ValidateNonNegativeFrameOffset(off_val, "RANGE offset must be numeric"));
  spec.numeric = FrameNumericOf(off_val);
  return spec;
}

StatusOr<int64_t> RangeIntervalBoundaryDays(const Value& key, int sign,
                                            const IntervalValue& interval) {
  if (key.type != VT::kDate) {
    return StatusError(SC::kInvalidArgument,
                       "RANGE INTERVAL offset requires a DATE order key");
  }
  if (interval.nanos != 0) {
    return StatusError(
        SC::kInvalidArgument,
        "RANGE INTERVAL offset must be day-aligned for DATE keys");
  }
  int64_t days = key.value.int_value;
  if (interval.months != 0) {
    ASSIGN_OR_RETURN(
        int64_t, shifted_months,
        TryAddDateIntervalDays(days, sign * interval.months, "month"));
    days = shifted_months;
  }
  if (interval.days != 0) {
    ASSIGN_OR_RETURN(int64_t, shifted_days,
                     TryAddDateIntervalDays(days, sign * interval.days, "day"));
    days = shifted_days;
  }
  return days;
}

// Resolves streaming monotonically moving `[lo, hi]` bounds for `RANGE` frames
// over a sorted spilled partition segment using bounded `SegmentRowReader`
// lookaheads.
// NOLINTNEXTLINE(clang-analyzer-optin.performance.Padding) intentional pattern
// in this code
class RangeFrameScanner {  // NOLINT(clang-analyzer-optin.performance.Padding)
 public:
  RangeFrameScanner(const SpillStore* store, SpillSegmentId seg_id,
                    uint64_t total_rows, std::span<const slot_t> order_slots,
                    bool ascending, bool nulls_first,
                    RangeBoundSpec start_bound, RangeBoundSpec end_bound,
                    size_t buffer_bytes)
      : total_rows_(total_rows),
        order_slots_(order_slots),
        ascending_(ascending),
        nulls_first_(nulls_first),
        start_bound_(start_bound),
        end_bound_(end_bound),
        store_(store),
        seg_id_(seg_id),
        buffer_bytes_(buffer_bytes),
        peer_cursor_(store, seg_id, buffer_bytes, order_slots),
        lo_lookahead_(store, seg_id, buffer_bytes),
        hi_lookahead_(store, seg_id, buffer_bytes) {}

  Status Open() {
    RETURN_IF_FAIL(peer_cursor_.Open());
    RETURN_IF_FAIL(lo_lookahead_.Open());
    RETURN_IF_FAIL(hi_lookahead_.Open());
    // Record NULL/NaN collapse runs so consumers keep the deque retirement
    // floor below any collapsed peer frame (see RestartFloor()).
    auto is_off = [](WindowFrameBoundType t) {
      return t == WFB::kOffsetPreceding || t == WFB::kOffsetFollowing;
    };
    if (order_slots_.size() == 1 &&
        (is_off(start_bound_.type) || is_off(end_bound_.type))) {
      SegmentRowReader scan(store_, seg_id_, buffer_bytes_);
      RETURN_IF_FAIL(scan.Open());
      uint64_t idx = 0;
      bool in_run = false;
      uint64_t run_start = 0;
      Row r;
      while (true) {
        ASSIGN_OR_RETURN(bool, got, scan.Next(&r));
        if (!got) {
          break;
        }
        const Value key = KeyAt(r, order_slots_.front());
        if (key.IsNull() || IsNaNOrderKey(key)) {
          if (!in_run) {
            in_run = true;
            run_start = idx;
          }
        } else if (in_run) {
          in_run = false;
          peer_collapse_runs_.emplace_back(run_start, idx - 1);
        }
        ++idx;
      }
      if (in_run) {
        peer_collapse_runs_.emplace_back(run_start, idx - 1);
      }
    }
    return Status::kSuccess;
  }

  [[nodiscard]] std::optional<uint64_t> RestartFloor(uint64_t k) const {
    for (const auto& g : peer_collapse_runs_) {
      if (g.second >= k) {
        return g.first;
      }
    }
    return std::nullopt;
  }

  Status ResolveForRow(uint64_t k, const Row& cur_row, bool* empty_out,
                       uint64_t* lo_out, uint64_t* hi_out) {
    if (total_rows_ == 0) {
      *empty_out = true;
      return Status::kSuccess;
    }
    while (!has_peer_ || k > peer_end_) {
      ASSIGN_OR_RETURN(
          uint64_t, cnt,
          peer_cursor_.NextGroup(&peer_start_, &peer_end_,
                                 [](const Row&) { return Status::kSuccess; }));
      if (cnt == 0) {
        peer_start_ = k;
        peer_end_ = k;
        break;
      }
      has_peer_ = true;
    }

    const Value key =
        order_slots_.empty() ? Value() : KeyAt(cur_row, order_slots_[0]);
    const bool collapse_offsets = order_slots_.empty() || key.IsNull();
    auto eff_type = [collapse_offsets](WindowFrameBoundType t) {
      if (collapse_offsets &&
          (t == WFB::kOffsetPreceding || t == WFB::kOffsetFollowing)) {
        return WFB::kCurrentRow;
      }
      return t;
    };

    const auto resolve_offset_limit = [&](const RangeBoundSpec& bound, int sign,
                                          std::optional<int64_t>* boundary,
                                          ExtF* limit,
                                          bool check_zero) -> StatusOr<bool> {
      if (bound.is_interval) {
        ASSIGN_OR_RETURN(int64_t, b,
                         RangeIntervalBoundaryDays(
                             key, ascending_ ? sign : -sign, bound.interval));
        *boundary = b;
        return check_zero && bound.interval.months == 0 &&
               bound.interval.days == 0 && bound.interval.nanos == 0;
      }
      if (key.type != VT::kInt64 && key.type != VT::kDouble) {
        return StatusError(SC::kInvalidArgument,
                           "RANGE numeric offset requires a numeric order key");
      }
      if ((check_zero && bound.numeric == static_cast<ExtF>(0)) ||
          IsNaNOrderKey(key)) {
        return true;
      }
      *limit = (ascending_ ? sign : -sign) > 0
                   ? FrameNumericOf(key) + bound.numeric
                   : FrameNumericOf(key) - bound.numeric;
      if (platform::IsNaN(*limit)) {
        return StatusError(SC::kInvalidArgument,
                           "RANGE offset arithmetic resulted in NaN");
      }
      return false;
    };

    std::optional<uint64_t> lo_idx;
    switch (eff_type(start_bound_.type)) {
      case WFB::kUnboundedPreceding:
        lo_idx = 0;
        break;
      case WFB::kUnboundedFollowing:
        lo_idx = total_rows_ - 1;
        break;
      case WFB::kCurrentRow:
        lo_idx = peer_start_;
        break;
      case WFB::kOffsetPreceding:
      case WFB::kOffsetFollowing: {
        const bool is_prec = start_bound_.type == WFB::kOffsetPreceding;
        std::optional<int64_t> boundary;
        ExtF limit{0};
        ASSIGN_OR_RETURN(bool, collapse,
                         resolve_offset_limit(start_bound_, is_prec ? -1 : 1,
                                              &boundary, &limit, false));
        if (collapse) {
          lo_idx = peer_start_;
          break;
        }
        while (true) {
          ASSIGN_OR_RETURN(bool, has, lo_lookahead_.Peek(order_slots_.front()));
          if (!has || (is_prec && lo_lookahead_.idx > k)) {
            if (is_prec) {
              lo_idx = k;
            }
            break;
          }
          if (CandidateWithinLimit(true, lo_lookahead_.key, boundary, limit)) {
            lo_idx = lo_lookahead_.idx;
            break;
          }
          if (is_prec && lo_lookahead_.idx == k) {
            lo_idx = k;
            break;
          }
          lo_lookahead_.valid = false;
        }
        break;
      }
    }

    std::optional<uint64_t> hi_idx;
    switch (eff_type(end_bound_.type)) {
      case WFB::kUnboundedFollowing:
        hi_idx = total_rows_ - 1;
        break;
      case WFB::kUnboundedPreceding:
        hi_idx = 0;
        break;
      case WFB::kCurrentRow:
        hi_idx = peer_end_;
        break;
      case WFB::kOffsetFollowing:
      case WFB::kOffsetPreceding: {
        const bool is_prec = end_bound_.type == WFB::kOffsetPreceding;
        std::optional<int64_t> boundary;
        ExtF limit{0};
        ASSIGN_OR_RETURN(bool, collapse,
                         resolve_offset_limit(end_bound_, is_prec ? -1 : 1,
                                              &boundary, &limit, is_prec));
        if (collapse) {
          hi_idx = peer_end_;
          break;
        }
        while (true) {
          ASSIGN_OR_RETURN(bool, has, hi_lookahead_.Peek(order_slots_.front()));
          if (!has) {
            break;
          }
          if (CandidateWithinLimit(false, hi_lookahead_.key, boundary, limit)) {
            hi_last_reached_ = hi_lookahead_.idx;
            hi_lookahead_.valid = false;
            continue;
          }
          break;
        }
        if (hi_last_reached_.has_value()) {
          // NOLINTNEXTLINE(bugprone-optional-value-conversion) deliberate
          hi_idx = *hi_last_reached_;
        }
        break;
      }
    }

    if (!lo_idx.has_value() || !hi_idx.has_value() || *lo_idx > *hi_idx) {
      *empty_out = true;
      *lo_out = lo_idx.value_or(total_rows_);
      *hi_out = hi_idx.value_or(total_rows_ > 0 ? total_rows_ - 1 : 0);
    } else {
      *empty_out = false;
      *lo_out = *lo_idx;
      *hi_out = *hi_idx;
    }
    return Status::kSuccess;
  }

 private:
  struct KeyLookaheadReader {
    KeyLookaheadReader(const SpillStore* store, SpillSegmentId id,
                       size_t buffer_bytes)
        : reader(store, id, buffer_bytes) {}
    Status Open() { return reader.Open(); }
    StatusOr<bool> Peek(slot_t slot) {
      if (!valid) {
        Row r;
        ASSIGN_OR_RETURN(bool, got, reader.Next(&r));
        if (!got) {
          return false;
        }
        key = KeyAt(r, slot);
        idx = next_idx++;
        valid = true;
      }
      return true;
    }
    SegmentRowReader reader;
    uint64_t next_idx{0};
    bool valid{false};
    uint64_t idx{0};
    Value key;
  };

  [[nodiscard]] bool CandidateWithinLimit(bool at_or_after,
                                          const Value& candidate,
                                          std::optional<int64_t> boundary,
                                          ExtF limit) const {
    if (candidate.IsNull()) {
      return at_or_after ? !nulls_first_ : nulls_first_;
    }
    if (boundary.has_value()) {
      return (at_or_after == ascending_)
                 ? candidate.value.int_value >= *boundary
                 : candidate.value.int_value <= *boundary;
    }
    if (IsNaNOrderKey(candidate)) {
      return at_or_after ? !ascending_ : ascending_;
    }
    const ExtF cand = FrameNumericOf(candidate);
    return (at_or_after == ascending_) ? cand >= limit : cand <= limit;
  }

  uint64_t total_rows_{0};
  std::span<const slot_t> order_slots_;
  bool ascending_{true};
  bool nulls_first_{true};
  RangeBoundSpec start_bound_;
  RangeBoundSpec end_bound_;

  const SpillStore* store_;
  SpillSegmentId seg_id_;
  size_t buffer_bytes_;

  std::vector<std::pair<uint64_t, uint64_t>> peer_collapse_runs_;
  PeerGroupCursor peer_cursor_;
  bool has_peer_{false};
  uint64_t peer_start_{0};
  uint64_t peer_end_{0};
  KeyLookaheadReader lo_lookahead_;
  KeyLookaheadReader hi_lookahead_;
  std::optional<uint64_t> hi_last_reached_;
};

struct GroupsBoundSpec {
  WindowFrameBoundType type{WFB::kCurrentRow};
  uint64_t offset{0};
};

StatusOr<GroupsBoundSpec> ParseGroupsBoundSpec(const WindowFrameBound& bound,
                                               TransactionContext* txn,
                                               uint64_t total_rows) {
  GroupsBoundSpec spec;
  spec.type = bound.type;
  if (bound.type != WFB::kOffsetPreceding &&
      bound.type != WFB::kOffsetFollowing) {
    return spec;
  }
  if (!bound.offset) {
    return StatusError(SC::kInvalidArgument,
                       "GROUPS offset requires a constant value");
  }
  ASSIGN_OR_RETURN(Value, val, EvalStaticWindowExpr(bound.offset, txn));
  RETURN_IF_FAIL(
      ValidateNonNegativeFrameOffset(val, "GROUPS offset must be numeric"));
  if (val.type == VT::kInt64) {
    spec.offset = static_cast<uint64_t>(val.value.int_value);
    return spec;
  }
  const double num = val.value.double_value;
  if (!std::isfinite(num) || num != std::floor(num)) {
    return StatusError(SC::kInvalidArgument,
                       "GROUPS offset must be an integer");
  }
  spec.offset = num >= static_cast<double>(total_rows)
                    ? total_rows
                    : static_cast<uint64_t>(num);
  return spec;
}

class GroupsFrameScanner {
 public:
  GroupsFrameScanner(const SpillStore* store, SpillSegmentId seg_id,
                     uint64_t total_rows, std::span<const slot_t> order_slots,
                     GroupsBoundSpec start_bound, GroupsBoundSpec end_bound,
                     size_t buffer_bytes)
      : total_rows_(total_rows),
        start_bound_(start_bound),
        end_bound_(end_bound),
        peer_cursor_(store, seg_id, buffer_bytes, order_slots) {}

  Status Open() { return peer_cursor_.Open(); }

  Status ResolveForRow(uint64_t k, bool* empty_out, uint64_t* lo_out,
                       uint64_t* hi_out) {
    auto set_empty = [&](uint64_t lo_val, uint64_t hi_val) {
      *empty_out = true;
      *lo_out = lo_val;
      *hi_out = hi_val;
      return Status::kSuccess;
    };
    if (total_rows_ == 0) {
      return set_empty(0, 0);
    }
    RETURN_IF_FAIL(EnsureGroupLoaded(cur_group_idx_));
    while (cur_group_idx_ < first_group_idx_ + groups_.size() &&
           k > groups_[cur_group_idx_ - first_group_idx_].second) {
      ++cur_group_idx_;
      RETURN_IF_FAIL(EnsureGroupLoaded(cur_group_idx_));
    }
    if (cur_group_idx_ >= first_group_idx_ + groups_.size()) {
      return set_empty(total_rows_, total_rows_);
    }

    std::optional<uint64_t> lo;
    switch (start_bound_.type) {
      case WFB::kUnboundedPreceding:
        lo = 0;
        break;
      case WFB::kOffsetPreceding: {
        const uint64_t sg = cur_group_idx_ > start_bound_.offset
                                ? cur_group_idx_ - start_bound_.offset
                                : 0;
        lo = groups_[sg - first_group_idx_].first;
        break;
      }
      case WFB::kCurrentRow:
        lo = groups_[cur_group_idx_ - first_group_idx_].first;
        break;
      case WFB::kOffsetFollowing:
        if (start_bound_.offset <=
            std::numeric_limits<uint64_t>::max() - cur_group_idx_) {
          const uint64_t sg = cur_group_idx_ + start_bound_.offset;
          RETURN_IF_FAIL(EnsureGroupLoaded(sg));
          if (sg < first_group_idx_ + groups_.size()) {
            lo = groups_[sg - first_group_idx_].first;
          }
        }
        break;
      case WFB::kUnboundedFollowing:
        return StatusError(SC::kInvalidArgument,
                           "Window frame start cannot be UNBOUNDED FOLLOWING");
    }

    std::optional<uint64_t> hi;
    switch (end_bound_.type) {
      case WFB::kUnboundedPreceding:
        return StatusError(SC::kInvalidArgument,
                           "Window frame end cannot be UNBOUNDED PRECEDING");
      case WFB::kOffsetPreceding:
        if (end_bound_.offset <= cur_group_idx_) {
          hi = groups_[(cur_group_idx_ - end_bound_.offset) - first_group_idx_]
                   .second;
        }
        break;
      case WFB::kCurrentRow:
        hi = groups_[cur_group_idx_ - first_group_idx_].second;
        break;
      case WFB::kOffsetFollowing:
        if (end_bound_.offset >
            std::numeric_limits<uint64_t>::max() - cur_group_idx_) {
          hi = total_rows_ - 1;
        } else {
          const uint64_t eg = cur_group_idx_ + end_bound_.offset;
          RETURN_IF_FAIL(EnsureGroupLoaded(eg));
          hi = (eg >= first_group_idx_ + groups_.size())
                   ? total_rows_ - 1
                   : groups_[eg - first_group_idx_].second;
        }
        break;
      case WFB::kUnboundedFollowing:
        hi = total_rows_ - 1;
        break;
    }

    uint64_t max_prec = 0;
    if (start_bound_.type == WFB::kOffsetPreceding) {
      max_prec = std::max(max_prec, start_bound_.offset);
    }
    if (end_bound_.type == WFB::kOffsetPreceding) {
      max_prec = std::max(max_prec, end_bound_.offset);
    }
    const uint64_t keep_g =
        cur_group_idx_ > max_prec ? cur_group_idx_ - max_prec : 0;
    while (!groups_.empty() && first_group_idx_ < keep_g) {
      groups_.pop_front();
      ++first_group_idx_;
    }

    if (!lo.has_value()) {
      return set_empty(total_rows_, total_rows_);
    }
    if (!hi.has_value()) {
      return set_empty(0, 0);
    }
    if (*lo > *hi) {
      return set_empty(*lo, *lo);
    }
    *empty_out = false;
    *lo_out = *lo;
    *hi_out = *hi;
    return Status::kSuccess;
  }

 private:
  Status EnsureGroupLoaded(uint64_t target_g) {
    while (first_group_idx_ + groups_.size() <= target_g) {
      uint64_t g_start = 0;
      uint64_t g_end = 0;
      ASSIGN_OR_RETURN(uint64_t, cnt,
                       peer_cursor_.NextGroup(&g_start, &g_end, [](const Row&) {
                         return Status::kSuccess;
                       }));
      if (cnt == 0) {
        break;
      }
      groups_.emplace_back(g_start, g_end);
    }
    return Status::kSuccess;
  }

  uint64_t total_rows_{0};
  GroupsBoundSpec start_bound_;
  GroupsBoundSpec end_bound_;
  PeerGroupCursor peer_cursor_;
  std::deque<std::pair<uint64_t, uint64_t>> groups_;
  uint64_t first_group_idx_{0};
  uint64_t cur_group_idx_{0};
};

struct BoundedGrantTracker {
  size_t max_bytes{0};
  size_t used_bytes{0};
  QueryMemoryGrant::LocalBatchCache* cache{nullptr};
  StatusCode err_code{SC::kMemoryLimitExceeded};
  const char* oom_msg{""};

  Status Reserve(size_t bytes) {
    if (bytes == 0) {
      return Status::kSuccess;
    }
    if (WillAddExceed(used_bytes, bytes, max_bytes) ||
        (cache != nullptr && !cache->Reserve(bytes))) {
      return StatusError(err_code, oom_msg);
    }
    used_bytes += bytes;
    return Status::kSuccess;
  }

  void Release(size_t bytes) noexcept {
    const size_t actual = std::min(used_bytes, bytes);
    used_bytes -= actual;
    if (cache != nullptr && actual > 0) {
      cache->Release(actual);
    }
  }

  Status Adjust(size_t old_bytes, size_t new_bytes) {
    if (new_bytes > old_bytes) {
      return Reserve(new_bytes - old_bytes);
    }
    Release(old_bytes - new_bytes);
    return Status::kSuccess;
  }

  void ReleaseAll() noexcept { Release(used_bytes); }

  template <typename Container, typename T>
  Status PushBack(Container* dst, T&& item, size_t bytes) {
    RETURN_IF_FAIL(Reserve(bytes));
    return RunAllocSafeWithRollback(
        [&]() -> Status {
          dst->push_back(std::forward<T>(item));
          return Status::kSuccess;
        },
        [&]() { Release(bytes); });
  }
};

// Streaming O(1) window accumulator covering the core relational window
// aggregates and value functions for large/skewed partitions.
class StreamingWindowAggState {
 public:
  StreamingWindowAggState(const WindowFunctionCallExpression& window,
                          const Schema& input_schema, TransactionContext* txn)
      : window_(window),
        input_schema_(input_schema),
        txn_(txn),
        fn_(window.function),
        count_star_(IsCountStarCall(window)) {}

  [[nodiscard]] static bool SupportsStreaming(
      const WindowFunctionCallExpression& window) {
    if (window.distinct) {
      return false;
    }
    const std::string& fn = window.function;
    return fn == "COUNT" || fn == "COUNTIF" || fn == "SUM" || fn == "AVG" ||
           fn == "MIN" || fn == "MAX" || fn == "BIT_AND" || fn == "BIT_OR" ||
           fn == "BIT_XOR" || fn == "LOGICAL_AND" || fn == "LOGICAL_OR" ||
           fn == "ANY_VALUE" || fn == "FIRST_VALUE" || fn == "LAST_VALUE" ||
           fn == "NTH_VALUE" || fn == "VAR_POP" || fn == "VAR_SAMP" ||
           fn == "VARIANCE" || fn == "STDDEV_POP" || fn == "STDDEV_SAMP" ||
           fn == "STDDEV";
  }

  Status InitNthConstant() {
    if (fn_ == "NTH_VALUE") {
      if (window_.args.size() < 2) {
        return StatusError(SC::kInvalidArgument,
                           "NTH_VALUE requires two arguments");
      }
      if (window_.args[1] != nullptr && IsStaticScalarExpr(window_.args[1])) {
        ASSIGN_OR_RETURN(Value, v, EvalStaticWindowExpr(window_.args[1], txn_));
        ASSIGN_OR_RETURN(
            int64_t, nth,
            ValidateIntOffsetValue(
                v, "The N value for the NthValue function must not be NULL",
                "The N value for the NthValue function must be an integer",
                "The N value for the NthValue function must be positive",
                /*disallow_zero=*/true));
        nth_target_ = static_cast<size_t>(nth);
      } else {
        return StatusError(SC::kNotImplemented,
                           "Dynamic NTH_VALUE target on skewed partition "
                           "requires indexed frame resolution");
      }
    }
    return Status::kSuccess;
  }

  void Reset() noexcept { s_ = AccState{}; }

  Status AddRow(const Row& row) {
    bool skip = false;
    Value v;
    RETURN_IF_FAIL(EvalFilteredArg0(row, &skip, &v));
    if (skip) {
      return Status::kSuccess;
    }
    ++s_.surviving_rows;
    if (count_star_ || window_.args.empty()) {
      return Status::kSuccess;
    }
    if (fn_ == "FIRST_VALUE" || fn_ == "LAST_VALUE" || fn_ == "NTH_VALUE") {
      if (window_.ignore_nulls && v.IsNull()) {
        return Status::kSuccess;
      }
      if (fn_ == "FIRST_VALUE" && !s_.has_first) {
        s_.first_val = std::move(v);
        s_.has_first = true;
      } else if (fn_ == "LAST_VALUE") {
        s_.last_val = std::move(v);
        s_.has_last = true;
      } else if (fn_ == "NTH_VALUE" && ++s_.nth_seen == nth_target_) {
        s_.nth_val = std::move(v);
        s_.has_nth = true;
      }
      return Status::kSuccess;
    }
    if (v.IsNull()) {
      return Status::kSuccess;
    }
    ++s_.non_null_count;
    ASSIGN_OR_RETURN(bool, handled, TryApplyInvertible(v, /*delta=*/1));
    if (handled) {
      return Status::kSuccess;
    }
    if (fn_ == "ANY_VALUE") {
      if (!s_.has_first) {
        s_.first_val = std::move(v);
        s_.has_first = true;
      }
      return Status::kSuccess;
    }
    if (fn_ == "SUM" || fn_ == "AVG") {
      return AddSumOrAvg(v);
    }
    if (fn_ == "MIN" || fn_ == "MAX") {
      if (v.IsArray()) {
        return StatusError(SC::kInvalidArgument,
                           fn_ + " does not support ARRAY arguments");
      }
      if (IsNaNOrderKey(v)) {
        s_.best_val = v;
        s_.has_best = true;
        s_.best_is_nan = true;
      } else if (!s_.best_is_nan) {
        bool take = !s_.has_best;
        if (!take) {
          ASSIGN_OR_RETURN(
              bool, lt,
              fn_ == "MIN" ? v.TryLess(s_.best_val) : s_.best_val.TryLess(v));
          take = lt;
        }
        if (take) {
          s_.best_val = std::move(v);
          s_.has_best = true;
        }
      }
      return Status::kSuccess;
    }
    if (IsVarOrStddev(fn_)) {
      if (v.type != VT::kDouble && v.type != VT::kInt64) {
        return StatusError(SC::kInvalidArgument,
                           fn_ + " requires numeric arguments");
      }
      const double dv = NumericValueOf(v);
      if (!std::isfinite(dv)) {
        s_.welford_non_finite = true;
      } else if (!s_.welford_non_finite) {
        const auto x = static_cast<ExtF>(dv);
        const ExtF delta = x - s_.welford_mean;
        s_.welford_mean += delta / static_cast<ExtF>(s_.non_null_count);
        s_.welford_m2 += delta * (x - s_.welford_mean);
      }
      return Status::kSuccess;
    }
    return StatusError(SC::kNotImplemented,
                       "Unsupported streaming window aggregate: " + fn_);
  }

  Status RemoveRow(const Row& row) {
    bool skip = false;
    Value v;
    RETURN_IF_FAIL(EvalFilteredArg0(row, &skip, &v));
    if (skip) {
      return Status::kSuccess;
    }
    --s_.surviving_rows;
    if (count_star_ || window_.args.empty() || v.IsNull()) {
      return Status::kSuccess;
    }
    --s_.non_null_count;
    if (fn_ == "SUM" || fn_ == "AVG") {
      // Only a sealed partition checked by CanSubtract reaches this case.
      // Widen before subtracting so that INT64_MIN never needs negation.
      if (s_.any_double || s_.any_numeric || s_.sum_is_uint64 ||
          v.type != VT::kInt64 || v.IsUnsigned())
        return Status::kCorrupt;
      s_.int_sum -= static_cast<platform::Int128>(v.value.int_value);
      return Status::kSuccess;
    }
    ASSIGN_OR_RETURN(bool, handled, TryApplyInvertible(v, /*delta=*/-1));
    if (handled) {
      return Status::kSuccess;
    }
    return StatusError(SC::kNotImplemented,
                       "Unsupported streaming window aggregate: " + fn_);
  }

  [[nodiscard]] StatusOr<Value> Result() const {
    if (fn_ == "COUNT") {
      return Value(count_star_ ? s_.surviving_rows : s_.non_null_count);
    }
    if (fn_ == "COUNTIF") {
      return Value(s_.trues);
    }
    if (s_.surviving_rows == 0) {
      return Value();
    }
    if (fn_ == "FIRST_VALUE" || fn_ == "ANY_VALUE") {
      return s_.has_first ? s_.first_val : Value();
    }
    if (fn_ == "LAST_VALUE") {
      return s_.has_last ? s_.last_val : Value();
    }
    if (fn_ == "NTH_VALUE") {
      return s_.has_nth ? s_.nth_val : Value();
    }
    if (s_.non_null_count == 0) {
      return Value();
    }
    if (fn_ == "LOGICAL_AND") {
      return Value(static_cast<int64_t>(s_.logical_falses == 0 ? 1 : 0));
    }
    if (fn_ == "LOGICAL_OR") {
      return Value(static_cast<int64_t>(s_.logical_trues > 0 ? 1 : 0));
    }
    if (fn_ == "SUM") {
      if (s_.any_numeric) {
        return Value::Numeric(s_.numeric_sum);
      }
      if (s_.sum_is_uint64 && !s_.any_double) {
        return Value(static_cast<int64_t>(s_.uint_sum)).WithUnsigned();
      }
      if (s_.any_double) {
        return Value(s_.sum_is_uint64 ? s_.double_sum.RoundWith(
                                            static_cast<double>(s_.uint_sum))
                                      : s_.double_sum.Round());
      }
      return relational_detail::FinalizeInt64Sum(s_.int_sum);
    }
    if (fn_ == "AVG") {
      if (s_.any_numeric) {
        auto avg = Numeric128::Divide(
            s_.numeric_sum, Numeric128::FromInt64(s_.non_null_count, 0));
        return avg.HasValue() ? Value::Numeric(avg.MoveValue())
                              : Value(s_.numeric_sum.ToDouble() /
                                      static_cast<double>(s_.non_null_count));
      }
      if (!s_.any_double)
        return Value(relational_detail::FinalizeInt128Avg(s_.int_sum,
                                                          s_.non_null_count));
      return Value(s_.double_sum.Round() /
                   static_cast<double>(s_.non_null_count));
    }
    if (fn_ == "MIN" || fn_ == "MAX") {
      return s_.has_best ? s_.best_val : Value();
    }
    if (fn_ == "BIT_AND" || fn_ == "BIT_OR" || fn_ == "BIT_XOR") {
      int64_t out_bits = s_.bit_acc;
      if (fn_ != "BIT_XOR") {
        uint64_t acc = 0;
        for (size_t b = 0; b < s_.bit_ones.size(); ++b) {
          const bool set = fn_ == "BIT_AND"
                               ? s_.bit_ones[b] == s_.non_null_count
                               : s_.bit_ones[b] > 0;
          acc |= static_cast<uint64_t>(set ? 1 : 0) << b;
        }
        out_bits = static_cast<int64_t>(acc);
      }
      Value res(out_bits);
      return s_.bit_unsigned_count > 0 ? res.WithUnsigned() : res;
    }
    if (IsVarOrStddev(fn_)) {
      const bool samp = (fn_ != "VAR_POP" && fn_ != "STDDEV_POP");
      const bool take_sqrt =
          (fn_ == "STDDEV_POP" || fn_ == "STDDEV_SAMP" || fn_ == "STDDEV");
      if (samp && s_.non_null_count < 2) {
        return Value();
      }
      if (s_.welford_non_finite) {
        return Value(std::numeric_limits<double>::quiet_NaN());
      }
      const auto denom =
          static_cast<ExtF>(samp ? (s_.non_null_count - 1) : s_.non_null_count);
      const ExtF variance = std::max<ExtF>(0, s_.welford_m2) / denom;
      return Value(
          static_cast<double>(take_sqrt ? platform::Sqrt(variance) : variance));
    }
    return Value();
  }

  [[nodiscard]] bool SawDouble() const noexcept { return s_.any_double; }

  [[nodiscard]] bool Done() const noexcept {
    if (fn_ == "FIRST_VALUE" || fn_ == "ANY_VALUE") {
      return s_.has_first;
    }
    return fn_ == "NTH_VALUE" && s_.has_nth;
  }

  [[nodiscard]] size_t NthTarget() const noexcept { return nth_target_; }

 private:
  struct AccState {
    int64_t surviving_rows{0};
    int64_t non_null_count{0};
    int64_t trues{0};
    platform::Int128 int_sum{0};
    uint64_t uint_sum{0};
    bool sum_is_uint64{false};
    ExactF64Sum double_sum;
    Numeric128 numeric_sum{Numeric128::Zero(0)};
    int64_t bit_acc{0};
    int64_t bit_unsigned_count{0};
    size_t nth_seen{0};
    Value best_val;
    Value first_val;
    Value last_val;
    Value nth_val;
    int64_t logical_trues{0};
    int64_t logical_falses{0};
    std::array<int32_t, 64> bit_ones{};
    ExtF welford_mean{0};
    ExtF welford_m2{0};
    bool welford_non_finite{false};
    bool any_double{false};
    bool any_numeric{false};
    bool has_best{false};
    bool best_is_nan{false};
    bool has_first{false};
    bool has_last{false};
    bool has_nth{false};
  };

  Status EvalFilteredArg0(const Row& row, bool* skip, Value* val_out) const {
    ASSIGN_OR_RETURN(bool, keep,
                     PassesWindowWhereFilter(window_.where_filter, row,
                                             input_schema_, txn_));
    if (!keep) {
      *skip = true;
      return Status::kSuccess;
    }
    *skip = false;
    if (count_star_ || window_.args.empty()) {
      return Status::kSuccess;
    }
    ASSIGN_OR_RETURN(Value, v,
                     EvalWindowExpr(window_.args[0], row, input_schema_, txn_));
    *val_out = std::move(v);
    return Status::kSuccess;
  }

  [[nodiscard]] static bool IsVarOrStddev(const std::string& fn) noexcept {
    return fn == "VAR_POP" || fn == "VAR_SAMP" || fn == "VARIANCE" ||
           fn == "STDDEV_POP" || fn == "STDDEV_SAMP" || fn == "STDDEV";
  }

  void PromoteIntSumToDouble() {
    if (!s_.any_double) {
      if (fn_ == "AVG") {
        if (s_.int_sum != 0) {
          relational_detail::AddInt128ToExactSum(s_.double_sum, s_.int_sum);
        } else if (!s_.any_numeric && s_.non_null_count > 1) {
          s_.double_sum.Add(0.0);
        }
      } else if (s_.uint_sum || s_.int_sum ||
                 (!s_.any_numeric && s_.non_null_count > 1)) {
        s_.double_sum.Add(s_.sum_is_uint64 ? static_cast<double>(s_.uint_sum)
                                           : static_cast<double>(s_.int_sum));
      }
      s_.int_sum = 0;
      s_.uint_sum = 0;
      s_.sum_is_uint64 = false;
      s_.any_double = true;
    }
  }

  Status AddNumericSum(const Numeric128& rhs) {
    ASSIGN_OR_RETURN(Numeric128, updated, Numeric128::Add(s_.numeric_sum, rhs));
    s_.numeric_sum = updated;
    return Status::kSuccess;
  }

  StatusOr<bool> TryApplyInvertible(const Value& v, int32_t delta) {
    if (fn_ == "COUNT") {
      return true;
    }
    if (fn_ == "COUNTIF") {
      if (relational_detail::Truthy(v)) {
        s_.trues += delta;
      }
      return true;
    }
    if (fn_ == "LOGICAL_AND" || fn_ == "LOGICAL_OR") {
      (relational_detail::Truthy(v) ? s_.logical_trues : s_.logical_falses) +=
          delta;
      return true;
    }
    if (fn_ == "BIT_AND" || fn_ == "BIT_OR" || fn_ == "BIT_XOR") {
      if (v.type != VT::kInt64) {
        return StatusError(SC::kInvalidArgument,
                           fn_ + " requires an integer argument");
      }
      if (v.IsUnsigned() && (delta > 0 || s_.bit_unsigned_count > 0)) {
        s_.bit_unsigned_count += delta;
      }
      if (fn_ == "BIT_XOR") {
        s_.bit_acc ^= v.value.int_value;
      } else {
        const auto bits = static_cast<uint64_t>(v.value.int_value);
        for (size_t b = 0; b < s_.bit_ones.size(); ++b) {
          s_.bit_ones[b] += delta * static_cast<int32_t>((bits >> b) & 1U);
        }
      }
      return true;
    }
    return false;
  }

  Status AddSumOrAvg(const Value& v) {
    if (v.type != VT::kInt64 && v.type != VT::kDouble &&
        v.type != VT::kNumeric) {
      return StatusError(SC::kInvalidArgument,
                         fn_ + " requires a numeric argument");
    }
    if (v.type == VT::kNumeric) {
      if (s_.any_double ||
          (fn_ == "AVG" && s_.non_null_count > 1 && !s_.any_numeric)) {
        PromoteIntSumToDouble();
        s_.double_sum.Add(v.value.numeric_value.ToDouble());
        return Status::kSuccess;
      }
      if (!s_.any_numeric) {
        s_.any_numeric = true;
        if (s_.non_null_count == 1) {
          s_.numeric_sum = v.value.numeric_value;
          return Status::kSuccess;
        }
        ASSIGN_OR_RETURN(
            Numeric128, prior,
            relational_detail::WindowInt128ToNumeric(
                s_.sum_is_uint64 ? static_cast<platform::Int128>(s_.uint_sum)
                                 : s_.int_sum));
        s_.numeric_sum = prior;
        s_.int_sum = 0;
        s_.uint_sum = 0;
        s_.sum_is_uint64 = false;
      }
      return AddNumericSum(v.value.numeric_value);
    }
    if (v.type == VT::kDouble) {
      if (s_.any_numeric) {
        s_.double_sum.Add(s_.numeric_sum.ToDouble());
        s_.numeric_sum = Numeric128::Zero(0);
        s_.any_numeric = false;
        s_.any_double = true;
      } else {
        PromoteIntSumToDouble();
      }
      s_.double_sum.Add(v.value.double_value);
      return Status::kSuccess;
    }
    if (s_.any_numeric) {
      return AddNumericSum(
          v.IsUnsigned() ? Numeric128::FromUint64(
                               static_cast<uint64_t>(v.value.int_value), 0)
                         : Numeric128::FromInt64(v.value.int_value, 0));
    }
    if (s_.any_double || (fn_ == "AVG" && v.IsUnsigned())) {
      PromoteIntSumToDouble();
      if (fn_ == "AVG" && !v.IsUnsigned()) {
        if (v.value.int_value != 0) {
          relational_detail::AddInt128ToExactSum(s_.double_sum,
                                                 v.value.int_value);
        } else {
          s_.double_sum.Add(0.0);
        }
      } else {
        s_.double_sum.Add(NumericValueOf(v));
      }
      return Status::kSuccess;
    }
    if (s_.sum_is_uint64 || v.IsUnsigned()) {
      const platform::Int128 prior =
          s_.sum_is_uint64 ? static_cast<platform::Int128>(s_.uint_sum)
                           : static_cast<platform::Int128>(s_.int_sum);
      const platform::Int128 input =
          v.IsUnsigned() ? static_cast<platform::Int128>(
                               static_cast<uint64_t>(v.value.int_value))
                         : static_cast<platform::Int128>(v.value.int_value);
      const platform::Int128 next = prior + input;
      constexpr auto kMaxU64 =
          static_cast<platform::Int128>(std::numeric_limits<uint64_t>::max());
      if (next < 0 || next > kMaxU64) {
        return StatusError(SC::kIsInfinity, "uint64 overflow in SUM");
      }
      s_.sum_is_uint64 = true;
      s_.uint_sum = static_cast<uint64_t>(next);
      s_.int_sum = 0;
      return Status::kSuccess;
    }
    s_.int_sum += v.value.int_value;
    return Status::kSuccess;
  }

  const WindowFunctionCallExpression& window_;
  const Schema& input_schema_;
  TransactionContext* txn_;
  const std::string& fn_;
  size_t nth_target_{1};
  bool count_star_{false};
  AccState s_;
};

// O(1)-amortized sliding MIN/MAX for ROWS/RANGE frames: a monotone deque of
// evaluated argument values (front = current best) plus a FIFO of NaN
// positions, since a NaN poisons the result only while inside the frame.
// Each frame row's argument is evaluated exactly once, on load.
class SlidingMinMax {
 public:
  SlidingMinMax(const WindowFunctionCallExpression& window,
                const Schema& input_schema, TransactionContext* txn,
                size_t max_bytes = 0,
                QueryMemoryGrant::LocalBatchCache* grant_cache = nullptr)
      : window_(window),
        input_schema_(input_schema),
        txn_(txn),
        is_min_(window.function == "MIN"),
        tracker_{
            .max_bytes = max_bytes,
            .cache = grant_cache,
            .err_code = SC::kMemoryLimitExceeded,
            .oom_msg =
                "Sliding window MIN/MAX state exceeds operator memory budget",
        } {}

  SlidingMinMax(const SlidingMinMax&) = delete;
  SlidingMinMax& operator=(const SlidingMinMax&) = delete;
  SlidingMinMax(SlidingMinMax&&) = delete;
  SlidingMinMax& operator=(SlidingMinMax&&) = delete;
  ~SlidingMinMax() { Reset(); }

  void Reset() noexcept {
    q_.clear();
    nans_.clear();
    tracker_.ReleaseAll();
  }

  Status Push(uint64_t pos, const Row& row) {
    ASSIGN_OR_RETURN(bool, keep,
                     PassesWindowWhereFilter(window_.where_filter, row,
                                             input_schema_, txn_));
    if (!keep || window_.args.empty()) {
      return Status::kSuccess;
    }
    ASSIGN_OR_RETURN(Value, v,
                     EvalWindowExpr(window_.args[0], row, input_schema_, txn_));
    if (v.IsNull()) {
      return Status::kSuccess;
    }
    if (v.IsArray()) {
      return StatusError(SC::kInvalidArgument,
                         std::string(is_min_ ? "MIN" : "MAX") +
                             " does not support ARRAY arguments");
    }
    if (IsNaNOrderKey(v)) {
      return PushEntry(nans_, pos, std::move(v));
    }
    while (!q_.empty()) {
      ASSIGN_OR_RETURN(
          bool, better,
          is_min_ ? v.TryLess(q_.back().v) : q_.back().v.TryLess(v));
      if (!better) {
        break;
      }
      tracker_.Release(q_.back().bytes);
      q_.pop_back();
    }
    return PushEntry(q_, pos, std::move(v));
  }

  void ExpireBefore(uint64_t lo) noexcept {
    auto expire = [&](std::deque<Entry>& dq) {
      while (!dq.empty() && dq.front().pos < lo) {
        tracker_.Release(dq.front().bytes);
        dq.pop_front();
      }
    };
    expire(q_);
    expire(nans_);
  }

  [[nodiscard]] Value Result() const {
    if (!nans_.empty()) {
      return nans_.front().v;
    }
    return q_.empty() ? Value() : q_.front().v;
  }

 private:
  struct Entry {
    uint64_t pos;
    Value v;
    size_t bytes{0};
  };

  Status PushEntry(std::deque<Entry>& dst, uint64_t pos, Value v) {
    const size_t eb = sizeof(Entry) + EstimateValueMemoryBytes(v);
    return tracker_.PushBack(
        &dst, Entry{.pos = pos, .v = std::move(v), .bytes = eb}, eb);
  }

  const WindowFunctionCallExpression& window_;
  const Schema& input_schema_;
  TransactionContext* txn_;
  bool is_min_;
  BoundedGrantTracker tracker_;
  std::deque<Entry> q_;
  std::deque<Entry> nans_;
};

[[nodiscard]] bool IsCollectionWindowAgg(
    const WindowFunctionCallExpression& window) noexcept {
  return window.function == "STRING_AGG" || window.function == "ARRAY_AGG";
}

[[nodiscard]] size_t SaturatingAddSize(size_t a, size_t b) noexcept {
  return a > std::numeric_limits<size_t>::max() - b
             ? std::numeric_limits<size_t>::max()
             : a + b;
}

[[nodiscard]] std::string ElementSqlTypeForWindowArray(const Value& value) {
  switch (value.type) {
    case VT::kInt64:
      return value.IsUnsigned() ? "UINT64" : "INT64";
    case VT::kVarChar:
      return "STRING";
    case VT::kArray:
      return "ARRAY<" + value.ArrayElementSqlType() + ">";
    default:
      return std::string(ElementSqlTypeName(value.type));
  }
}

[[nodiscard]] std::string InferWindowArrayElementType(
    const WindowFunctionCallExpression& window, const Schema& input_schema,
    std::span<const Value> values) {
  return relational_detail::ArrayAggElementSqlType(
      window.args.empty() ? Expression{} : window.args.front(), input_schema,
      values);
}

void AppendStringAggText(const Value& element, std::string* out) {
  if (element.IsNull()) {
    return;
  }
  if (element.type == VT::kVarChar) {
    out->append(element.value.varchar_value);
  } else {
    out->append(element.AsString());
  }
}

Status ValidateStringAggDelimiter(const Value& delim, bool has_secondary_arg,
                                  std::string* out) {
  if (!delim.IsNull()) {
    if (delim.type == VT::kVarChar) {
      *out = std::string(delim.value.varchar_value);
    } else {
      *out = delim.AsString();
    }
    return Status::kSuccess;
  }
  if (has_secondary_arg) {
    return StatusError(SC::kInvalidArgument,
                       "STRING_AGG delimiter must not be NULL");
  }
  *out = ",";
  return Status::kSuccess;
}

[[nodiscard]] size_t ArrayPushGrowthBytes(const std::vector<Value>& vec,
                                          const Value& val) noexcept {
  const size_t elem_bytes = EstimateValueMemoryBytes(val);
  const size_t old_cap = vec.capacity();
  if (vec.size() != old_cap) {
    return elem_bytes;
  }
  const size_t next_cap = old_cap == 0 ? 1 : old_cap * 2;
  return SaturatingAddSize(elem_bytes,
                           (next_cap - old_cap - 1) * sizeof(Value));
}

template <typename ChargeFn>
Status AppendStringAggPiece(const Value& val, const std::string& delim,
                            ChargeFn&& charge_bytes, std::string* out,
                            size_t* count) {
  std::string piece;
  if (val.type != VT::kVarChar) {
    piece = val.AsString();
  }
  const std::string_view text = val.type == VT::kVarChar
                                    ? val.value.varchar_value
                                    : std::string_view(piece);
  const size_t sep_bytes = *count > 0 ? delim.size() : 0;
  RETURN_IF_FAIL(charge_bytes(SaturatingAddSize(sep_bytes, text.size())));
  if (*count > 0) {
    out->append(delim);
  }
  out->append(text);
  ++(*count);
  return Status::kSuccess;
}

class CollectionWindowAggState {
 public:
  CollectionWindowAggState(const WindowFunctionCallExpression& window,
                           const Schema& input_schema, TransactionContext* txn,
                           size_t budget_bytes, QueryMemoryGrant* grant,
                           bool reverse_order = false)
      : window_(window),
        input_schema_(input_schema),
        txn_(txn),
        is_string_agg_(window.function == "STRING_AGG"),
        has_delimiter_arg_(is_string_agg_ && window.args.size() > 1 &&
                           window.args[1] != nullptr),
        has_limit_(window.inner_limit.has_value()),
        limit_(window.inner_limit.value_or(0)),
        has_order_by_(!window.inner_order_by.empty()),
        distinct_(window.distinct),
        ignore_nulls_(is_string_agg_ || window.ignore_nulls),
        reverse_order_(reverse_order),
        budget_bytes_(std::max<size_t>(kMinWindowMemBudget, budget_bytes)) {
    if (grant != nullptr) {
      grant_cache_.emplace(grant, ComputeOocGrantRefillBytes(budget_bytes_));
    }
    tracker_ = BoundedGrantTracker{
        .max_bytes = budget_bytes_,
        .cache = grant_cache_.has_value() ? &*grant_cache_ : nullptr,
        .err_code = SC::kTooBigData,
        .oom_msg =
            is_string_agg_
                ? "STRING_AGG window result exceeds operator memory budget"
                : "ARRAY_AGG window result exceeds operator memory budget",
    };
    inner_orders_.reserve(window_.inner_order_by.size());
    for (const WindowOrderTerm& term : window_.inner_order_by) {
      inner_orders_.emplace_back(term.ascending, term.nulls_first,
                                 CollationOfExpression(term.expression));
    }
    if (has_limit_ && !has_order_by_ && !distinct_) {
      storage_mode_ = StorageMode::kLimitedFifo;
    } else if (has_limit_ && !has_order_by_ && distinct_ && !reverse_order_) {
      storage_mode_ = StorageMode::kLimitedDistinctForward;
    } else if (has_limit_ && has_order_by_ && !distinct_) {
      storage_mode_ = StorageMode::kTopKHeap;
    } else if (!has_limit_ && !has_order_by_ && !distinct_ && is_string_agg_ &&
               !reverse_order_) {
      storage_mode_ = StorageMode::kDirectString;
    } else if (!has_limit_ && !has_order_by_ && !distinct_ && !is_string_agg_) {
      storage_mode_ = StorageMode::kDirectArray;
    } else {
      storage_mode_ = StorageMode::kGeneral;
    }
  }

  Status AddRow(const Row& row) { return AddRowWithSeq(row, next_seq_++); }

  Status AddRowWithSeq(const Row& row, uint64_t seq) {
    if (window_.args.empty() || window_.args[0] == nullptr) {
      return Status::kSuccess;
    }
    ASSIGN_OR_RETURN(bool, keep,
                     PassesWindowWhereFilter(window_.where_filter, row,
                                             input_schema_, txn_));
    if (!keep) {
      return Status::kSuccess;
    }
    ASSIGN_OR_RETURN(Value, val,
                     EvalWindowExpr(window_.args[0], row, input_schema_, txn_));
    Value delim;
    if (has_delimiter_arg_) {
      ASSIGN_OR_RETURN(
          Value, d, EvalWindowExpr(window_.args[1], row, input_schema_, txn_));
      delim = std::move(d);
    }
    std::vector<Value> keys;
    if (has_order_by_) {
      keys.reserve(window_.inner_order_by.size());
      for (const WindowOrderTerm& term : window_.inner_order_by) {
        ASSIGN_OR_RETURN(
            Value, k,
            EvalWindowExpr(term.expression, row, input_schema_, txn_));
        keys.push_back(std::move(k));
      }
      RETURN_IF_FAIL(ObserveSortKeys(inner_orders_, keys));
    }
    return AddPreEvaluated(std::move(val), std::move(delim), std::move(keys),
                           seq);
  }

  Status AddPreEvaluated(Value val, Value delim, std::vector<Value> keys,
                         uint64_t seq) {
    // Track STRING_AGG delimiter from the first surviving row in inner_order_by
    // order (or frame order when inner_order_by is empty), even if that row's
    // value argument is NULL.
    if (is_string_agg_) {
      if (has_order_by_) {
        if (!have_first_delim_ ||
            KeysPrecede(keys, seq, first_delim_keys_, first_delim_seq_)) {
          have_first_delim_ = true;
          first_delim_val_ = std::move(delim);
          first_delim_keys_ = keys;
          first_delim_seq_ = seq;
        }
      } else if (!reverse_order_) {
        if (!have_first_delim_) {
          have_first_delim_ = true;
          first_delim_val_ = std::move(delim);
          first_delim_seq_ = seq;
          if (storage_mode_ == StorageMode::kDirectString &&
              (!has_limit_ || limit_ != 0)) {
            RETURN_IF_FAIL(ValidateStringAggDelimiter(
                first_delim_val_, has_delimiter_arg_, &resolved_direct_delim_));
          }
        }
      } else {
        if (!have_first_delim_ || seq < first_delim_seq_) {
          have_first_delim_ = true;
          first_delim_val_ = std::move(delim);
          first_delim_seq_ = seq;
        }
      }
    }

    if (has_limit_ && limit_ == 0) {
      return Status::kSuccess;
    }
    if (ignore_nulls_ && val.IsNull()) {
      return Status::kSuccess;
    }

    switch (storage_mode_) {
      case StorageMode::kDirectString: {
        return AppendStringAggPiece(
            val, resolved_direct_delim_,
            [this](size_t bytes) { return ChargeDelta(bytes); }, &direct_str_,
            &direct_str_count_);
      }
      case StorageMode::kDirectArray: {
        RETURN_IF_FAIL(ChargeDelta(ArrayPushGrowthBytes(direct_arr_, val)));
        direct_arr_.push_back(std::move(val));
        return Status::kSuccess;
      }
      case StorageMode::kLimitedFifo: {
        if (!reverse_order_) {
          if (limited_vals_.size() >= limit_) {
            return Status::kSuccess;
          }
          RETURN_IF_FAIL(ChargeDelta(EstimateValueMemoryBytes(val)));
          limited_vals_.push_back(std::move(val));
        } else {
          const size_t add_bytes = EstimateValueMemoryBytes(val);
          if (limited_deque_.size() >= limit_) {
            RETURN_IF_FAIL(AdjustDelta(
                EstimateValueMemoryBytes(limited_deque_.back()), add_bytes));
            limited_deque_.pop_back();
          } else {
            RETURN_IF_FAIL(ChargeDelta(add_bytes));
          }
          limited_deque_.push_front(std::move(val));
        }
        return Status::kSuccess;
      }
      case StorageMode::kLimitedDistinctForward: {
        if (limited_vals_.size() >= limit_) {
          return Status::kSuccess;
        }
        Value canon = relational_detail::CanonicalDistinctValue(val);
        if (seen_distinct_.contains(canon)) {
          return Status::kSuccess;
        }
        const size_t add_bytes = SaturatingAddSize(
            EstimateValueMemoryBytes(val), EstimateValueMemoryBytes(canon));
        RETURN_IF_FAIL(ChargeDelta(add_bytes));
        seen_distinct_.insert(std::move(canon));
        limited_vals_.push_back(std::move(val));
        return Status::kSuccess;
      }
      case StorageMode::kTopKHeap: {
        OrderedEntry entry{
            .val = std::move(val), .keys = std::move(keys), .seq = seq};
        const size_t add_bytes = EstimateEntryBytes(entry);
        auto cmp = [&](const OrderedEntry& a, const OrderedEntry& b) {
          return EntryPrecedes(a, b);
        };
        if (heap_.size() < limit_) {
          RETURN_IF_FAIL(ChargeDelta(add_bytes));
          heap_.push_back(std::move(entry));
          std::push_heap(heap_.begin(), heap_.end(), cmp);
        } else if (EntryPrecedes(entry, heap_.front())) {
          RETURN_IF_FAIL(
              AdjustDelta(EstimateEntryBytes(heap_.front()), add_bytes));
          std::pop_heap(heap_.begin(), heap_.end(), cmp);
          heap_.back() = std::move(entry);
          std::push_heap(heap_.begin(), heap_.end(), cmp);
        }
        return Status::kSuccess;
      }
      case StorageMode::kGeneral: {
        OrderedEntry entry{
            .val = std::move(val), .keys = std::move(keys), .seq = seq};
        if (distinct_) {
          Value canon = relational_detail::CanonicalDistinctValue(entry.val);
          auto it = distinct_entries_.find(canon);
          if (it != distinct_entries_.end()) {
            // ARRAY_AGG deduplicates before inner ORDER BY (first-seen seq
            // wins). STRING_AGG applies inner ORDER BY before DISTINCT
            // (earliest in inner_order_by order wins).
            const bool new_wins = (is_string_agg_ && has_order_by_)
                                      ? EntryPrecedes(entry, it->second)
                                      : (entry.seq < it->second.seq);
            if (new_wins) {
              RETURN_IF_FAIL(AdjustDelta(EstimateEntryBytes(it->second),
                                         EstimateEntryBytes(entry)));
              it->second = std::move(entry);
            }
            return Status::kSuccess;
          }
          const size_t add_bytes = SaturatingAddSize(
              EstimateEntryBytes(entry), EstimateValueMemoryBytes(canon));
          RETURN_IF_FAIL(ChargeDelta(add_bytes));
          distinct_entries_.emplace(std::move(canon), std::move(entry));
        } else {
          RETURN_IF_FAIL(ChargeDelta(EstimateEntryBytes(entry)));
          general_entries_.push_back(std::move(entry));
        }
        return Status::kSuccess;
      }
    }
    return Status::kSuccess;
  }

  StatusOr<Value> Result() const {
    if (window_.args.empty() || window_.args[0] == nullptr) {
      return Value();
    }
    if (has_limit_ && limit_ == 0) {
      return Value();
    }
    std::string delim = ",";
    if (is_string_agg_ && have_first_delim_) {
      if (storage_mode_ == StorageMode::kDirectString) {
        delim = resolved_direct_delim_;
      } else {
        RETURN_IF_FAIL(ValidateStringAggDelimiter(first_delim_val_,
                                                  has_delimiter_arg_, &delim));
      }
    }

    switch (storage_mode_) {
      case StorageMode::kDirectString: {
        if (direct_str_count_ == 0) {
          return Value();
        }
        return Value(std::string(direct_str_));
      }
      case StorageMode::kDirectArray: {
        if (direct_arr_.empty()) {
          return Value();
        }
        std::vector<Value> elems;
        if (!reverse_order_) {
          elems = direct_arr_;
        } else {
          elems.assign(direct_arr_.rbegin(), direct_arr_.rend());
        }
        std::string elem_type =
            InferWindowArrayElementType(window_, input_schema_, elems);
        return Value::Array(std::move(elems), std::move(elem_type));
      }
      case StorageMode::kLimitedFifo: {
        if (!reverse_order_) {
          return FormatValues(limited_vals_, delim);
        }
        std::vector<Value> vals(limited_deque_.begin(), limited_deque_.end());
        return FormatValues(vals, delim);
      }
      case StorageMode::kLimitedDistinctForward: {
        return FormatValues(limited_vals_, delim);
      }
      case StorageMode::kTopKHeap:
      case StorageMode::kGeneral: {
        std::vector<const OrderedEntry*> ptrs;
        if (storage_mode_ == StorageMode::kTopKHeap) {
          ptrs.reserve(heap_.size());
          for (const OrderedEntry& e : heap_) {
            ptrs.push_back(&e);
          }
        } else if (distinct_) {
          ptrs.reserve(distinct_entries_.size());
          for (const auto& [_, entry] : distinct_entries_) {
            ptrs.push_back(&entry);
          }
        } else {
          ptrs.reserve(general_entries_.size());
          for (const OrderedEntry& entry : general_entries_) {
            ptrs.push_back(&entry);
          }
        }
        if (ptrs.empty()) {
          return Value();
        }
        std::sort(
            ptrs.begin(), ptrs.end(),
            [&](const OrderedEntry* a, const OrderedEntry* b) {
              return (storage_mode_ == StorageMode::kTopKHeap || has_order_by_)
                         ? EntryPrecedes(*a, *b)
                         : (a->seq < b->seq);
            });
        if (storage_mode_ == StorageMode::kGeneral && has_limit_ &&
            ptrs.size() > limit_) {
          ptrs.resize(limit_);
        }
        return FormatRange(
            ptrs, delim,
            [](const OrderedEntry* p) -> const Value& { return p->val; });
      }
    }
    return Value();
  }

 private:
  enum class StorageMode : uint8_t {
    kDirectString,
    kDirectArray,
    kLimitedFifo,
    kLimitedDistinctForward,
    kTopKHeap,
    kGeneral,
  };

  struct OrderedEntry {
    Value val;
    std::vector<Value> keys;
    uint64_t seq{0};
  };

  [[nodiscard]] bool KeysPrecede(const std::vector<Value>& a_keys,
                                 uint64_t a_seq,
                                 const std::vector<Value>& b_keys,
                                 uint64_t b_seq) const {
    for (size_t t = 0; t < inner_orders_.size(); ++t) {
      const int c = inner_orders_[t].Compare(a_keys[t], b_keys[t]);
      if (c != 0) {
        return c < 0;
      }
    }
    return a_seq < b_seq;
  }

  [[nodiscard]] bool EntryPrecedes(const OrderedEntry& a,
                                   const OrderedEntry& b) const {
    return KeysPrecede(a.keys, a.seq, b.keys, b.seq);
  }

  [[nodiscard]] static size_t EstimateEntryBytes(const OrderedEntry& e) {
    size_t bytes = SaturatingAddSize(sizeof(OrderedEntry),
                                     EstimateValueMemoryBytes(e.val));
    for (const Value& k : e.keys) {
      bytes = SaturatingAddSize(bytes, EstimateValueMemoryBytes(k));
    }
    return bytes;
  }

  Status ChargeDelta(size_t add_bytes) { return tracker_.Reserve(add_bytes); }

  Status AdjustDelta(size_t old_bytes, size_t new_bytes) {
    return tracker_.Adjust(old_bytes, new_bytes);
  }

  template <typename Range, typename GetVal>
  StatusOr<Value> FormatRange(const Range& items, const std::string& delim,
                              GetVal get_val) const {
    if (items.empty()) {
      return Value();
    }
    if (is_string_agg_) {
      std::string out;
      for (size_t i = 0; i < items.size(); ++i) {
        if (i != 0U) {
          out.append(delim);
        }
        AppendStringAggText(get_val(items[i]), &out);
        if (out.size() > budget_bytes_) {
          return StatusError(
              SC::kTooBigData,
              "STRING_AGG window result exceeds operator memory budget");
        }
      }
      return Value(std::move(out));
    }
    std::vector<Value> elems;
    elems.reserve(items.size());
    for (const auto& item : items) {
      elems.push_back(get_val(item));
    }
    std::string elem_type =
        InferWindowArrayElementType(window_, input_schema_, elems);
    return Value::Array(std::move(elems), std::move(elem_type));
  }

  [[nodiscard]] StatusOr<Value> FormatValues(const std::vector<Value>& vals,
                                             const std::string& delim) const {
    return FormatRange(vals, delim, std::identity{});
  }

  const WindowFunctionCallExpression& window_;
  const Schema& input_schema_;
  TransactionContext* txn_{nullptr};
  bool is_string_agg_{false};
  bool has_delimiter_arg_{false};
  bool has_limit_{false};
  size_t limit_{0};
  bool has_order_by_{false};
  bool distinct_{false};
  bool ignore_nulls_{false};
  bool reverse_order_{false};
  size_t budget_bytes_{0};
  std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache_;
  BoundedGrantTracker tracker_;
  StorageMode storage_mode_{StorageMode::kGeneral};
  std::vector<SortKeyOrder> inner_orders_;
  uint64_t next_seq_{0};

  // STRING_AGG delimiter state:
  bool have_first_delim_{false};
  Value first_delim_val_;
  std::vector<Value> first_delim_keys_;
  uint64_t first_delim_seq_{0};
  std::string resolved_direct_delim_{","};

  // Mode-specific accumulators:
  std::string direct_str_;
  size_t direct_str_count_{0};
  std::vector<Value> direct_arr_;
  std::vector<Value> limited_vals_;
  std::deque<Value> limited_deque_;
  relational_detail::DistinctValueSet seen_distinct_;
  std::vector<OrderedEntry> heap_;
  std::vector<OrderedEntry> general_entries_;
  std::unordered_map<Value, OrderedEntry, relational_detail::DistinctValueHash,
                     relational_detail::DistinctValueEqual>
      distinct_entries_;
};

// Flat 64-way segment tree over one immutable spilled column. Each level
// follows its children in the same segment. Two fixed blocks suffice for
// both construction and queries, independent of frame width.
class SpilledExtrema {
 public:
  SpilledExtrema(SpillStore* store, bool minimum, VT type)
      : store_(store), minimum_(minimum), type_(type) {}
  SpilledExtrema(const SpilledExtrema&) = delete;
  SpilledExtrema& operator=(const SpilledExtrema&) = delete;
  ~SpilledExtrema() {
    if (id_ != kInvalidSpillSegmentId) store_->DropSegment(id_);
  }

  Status Add(const Value& v) {
    if (id_ == kInvalidSpillSegmentId) {
      ASSIGN_OR_RETURN(SpillSegmentId, id, store_->AllocateSegment());
      id_ = id;
    }
    if (v.IsNull()) {
      return Push(false, false, 0);
    }
    if (type_ == VT::kDouble) {
      return Push(true, std::isnan(v.value.double_value),
                  std::bit_cast<int64_t>(v.value.double_value));
    }
    return Push(true, false, v.value.int_value);
  }

  Status Finish(uint64_t count) {
    RETURN_IF_FAIL(Flush());
    uint64_t start = 0;
    for (uint64_t blocks = Blocks(count); blocks > 1; blocks = Blocks(blocks)) {
      for (uint64_t i = 0; i < blocks; ++i) {
        if ((i & 63U) == 0) RETURN_IF_FAIL(CheckOocCancel(nullptr));
        ExtremaResult summary;
        RETURN_IF_FAIL(Fold(start + i, 0, 64, summary));
        RETURN_IF_FAIL(Push(summary.has, summary.is_nan, summary.word));
      }
      RETURN_IF_FAIL(Flush());
      start += blocks;
    }
    rows_ = count;
    return Status::kSuccess;
  }

  StatusOr<Value> Query(uint64_t lo, uint64_t stop, uint64_t first,
                        uint64_t after, uint64_t row, WFE exclusion) {
    if (stop > rows_ || lo > stop) return Status::kCorrupt;
    ExtremaResult result;
    for (auto [begin, end] : relational_detail::WindowFramePieces(
             lo, stop, first, after, row, exclusion))
      RETURN_IF_FAIL(FoldRange(begin, end, result));
    if (!result.has) return Value();
    if (type_ == VT::kDouble) return Value(std::bit_cast<double>(result.word));
    if (type_ == VT::kDate) return Value::DateFromDays(result.word);
    if (type_ == VT::kTime) return Value::TimeFromNanos(result.word);
    return Value(result.word);
  }

 private:
  struct ExtremaResult {
    bool has{false};
    bool is_nan{false};
    int64_t word{0};
  };
  struct Block {
    uint64_t valid{};
    uint64_t is_nan{};
    std::array<int64_t, 64> words{};
  };
  struct RightEdge {
    uint64_t block{};
    size_t hi{};
  };

  void MergeWord(bool val_is_nan, int64_t val_word,
                 ExtremaResult* dst) const noexcept {
    if (val_is_nan) {
      dst->has = true;
      dst->is_nan = true;
      dst->word = val_word;
      return;
    }
    if (dst->is_nan) {
      return;
    }
    if (!dst->has) {
      dst->has = true;
      dst->word = val_word;
      return;
    }
    bool take = false;
    if (type_ == VT::kDouble) {
      const double v = std::bit_cast<double>(val_word);
      const double cur = std::bit_cast<double>(dst->word);
      take = minimum_ ? (v < cur) : (v > cur);
    } else {
      take = minimum_ ? (val_word < dst->word) : (val_word > dst->word);
    }
    if (take) {
      dst->word = val_word;
    }
  }

  Status FoldRange(uint64_t lo, uint64_t hi, ExtremaResult& result) {
    uint64_t start = 0, width = rows_;
    std::array<RightEdge, 16> right_edges{};
    size_t right_count = 0;
    // Fold left partial edges, then the top block, then right edges in
    // ascending order so DOUBLE -0.0/+0.0 and NaN match left-to-right scan.
    while (lo < hi) {
      if (lo % 64) {
        const uint64_t end = std::min(hi, lo + 64 - lo % 64);
        RETURN_IF_FAIL(
            Fold(start + lo / 64, lo % 64, 1 + (end - 1) % 64, result));
        lo = end;
      }
      if (lo == hi) break;
      if (hi % 64) {
        if (right_count >= right_edges.size()) return Status::kCorrupt;
        right_edges[right_count++] = RightEdge{start + hi / 64, hi % 64};
        hi -= hi % 64;
      }
      if (lo == hi) break;
      if (width <= 64) {
        RETURN_IF_FAIL(Fold(start, 0, 64, result));
        break;
      }
      width = Blocks(width);
      start += width;
      lo /= 64;
      hi /= 64;
    }
    for (size_t i = right_count; i-- > 0;) {
      RETURN_IF_FAIL(Fold(right_edges[i].block, 0, right_edges[i].hi, result));
    }
    return Status::kSuccess;
  }

  static uint64_t Blocks(uint64_t n) { return n / 64 + (n % 64 != 0); }
  Status Push(bool valid, bool is_nan, int64_t word) {
    if (valid) {
      const uint64_t bit = uint64_t{1} << filled_;
      pending_.valid |= bit;
      if (is_nan) pending_.is_nan |= bit;
      pending_.words[filled_] = word;
    }
    if (++filled_ == 64) return Flush();
    return Status::kSuccess;
  }
  Status Flush() {
    if (filled_) {
      RETURN_IF_FAIL(store_->Append(id_, &pending_, sizeof(Block)));
      pending_ = {};
      filled_ = 0;
    }
    return Status::kSuccess;
  }
  Status Fold(uint64_t block, size_t lo, size_t hi, ExtremaResult& result) {
    if (block > (UINT64_MAX - sizeof(Block)) / sizeof(Block))
      return Status::kTooBigData;
    if (cached_ != block) {
      cached_ = UINT64_MAX;
      RETURN_IF_FAIL(
          store_->Read(id_, block * sizeof(Block), &input_, sizeof(Block)));
      cached_ = block;
    }
    for (size_t i = lo; i < hi; ++i) {
      const uint64_t bit = uint64_t{1} << i;
      if (!(input_.valid & bit)) continue;
      MergeWord((input_.is_nan & bit) != 0, input_.words[i], &result);
    }
    return Status::kSuccess;
  }

  SpillStore* store_;
  bool minimum_;
  VT type_;
  SpillSegmentId id_{kInvalidSpillSegmentId};
  uint64_t rows_{}, cached_{UINT64_MAX};
  size_t filled_{};
  Block pending_, input_;
};

// G6-trait kernel selection for spilled window evaluation. ExactF64Sum
// (DOUBLE SUM/AVG) never sets `can_subtract` without special-value counts,
// and EXCLUDE frames avoid invertible subtraction completely.
enum class SpilledWindowKernel : uint8_t {
  kConstantWhole,
  kConstantCollection,
  kApproxQuantiles,
  kPrefixCumulative,
  kSuffixInvertible,
  kSuffixCollection,
  kDynamicNthRows,
  kSlidingRows,
  kRangeOrGroups,
  kUnsupported,
};

struct WindowKernelTraits {
  bool is_whole_partition{false};
  bool is_prefix{false};
  bool is_suffix{false};
  bool has_frame{false};
  WFU frame_unit{WFU::kDefault};
  bool exclusion_none{true};
  bool distinct{false};
  bool dynamic_nth{false};
  bool streaming_supported{false};
  bool collection_agg{false};
  bool is_approx_quantiles{false};
  bool can_subtract{false};
  bool frame_always_empty{false};
};

SpilledWindowKernel SelectSpilledWindowKernel(const WindowKernelTraits& t) {
  if (t.is_whole_partition && t.exclusion_none && !t.distinct &&
      t.streaming_supported && !t.dynamic_nth) {
    return SpilledWindowKernel::kConstantWhole;
  }
  if (t.is_whole_partition && t.exclusion_none && t.collection_agg) {
    return SpilledWindowKernel::kConstantCollection;
  }
  if (t.is_whole_partition && t.exclusion_none && t.is_approx_quantiles) {
    return SpilledWindowKernel::kApproxQuantiles;
  }
  if (t.is_prefix && t.exclusion_none &&
      ((!t.distinct && t.streaming_supported && !t.dynamic_nth) ||
       t.collection_agg)) {
    return SpilledWindowKernel::kPrefixCumulative;
  }
  if (t.is_suffix && t.exclusion_none) {
    if (t.frame_unit == WFU::kRows && t.can_subtract) {
      return SpilledWindowKernel::kSuffixInvertible;
    }
    if (t.collection_agg) {
      return SpilledWindowKernel::kSuffixCollection;
    }
  }
  if (t.dynamic_nth && ((!t.has_frame && t.is_whole_partition) ||
                        (t.has_frame && t.frame_unit == WFU::kRows))) {
    return SpilledWindowKernel::kDynamicNthRows;
  }
  if (t.has_frame && t.frame_unit == WFU::kRows && !t.frame_always_empty) {
    return SpilledWindowKernel::kSlidingRows;
  }
  if (!t.has_frame || t.frame_unit == WFU::kRange ||
      t.frame_unit == WFU::kGroups) {
    return SpilledWindowKernel::kRangeOrGroups;
  }
  return SpilledWindowKernel::kUnsupported;
}

// Streaming evaluation over ONE single spilled, already-sorted partition
// segment `seg_id` of `total_rows` rows. Evaluates one
// `WindowFunctionCallExpression` in O(B) RAM without ever materializing the
// partition in memory.
class SkewCallStream {
 public:
  SkewCallStream(SpillStore* store, SpillSegmentId seg_id, uint64_t total_rows,
                 const WindowFunctionCallExpression& call,
                 const Schema& input_schema,
                 std::span<const slot_t> order_slots, TransactionContext* txn,
                 size_t budget_bytes, QueryMemoryGrant* grant = nullptr)
      : store_(store),
        seg_id_(seg_id),
        total_rows_(total_rows),
        call_(call),
        input_schema_(input_schema),
        order_slots_(order_slots),
        txn_(txn),
        budget_bytes_(std::max<size_t>(kMinWindowMemBudget, budget_bytes)),
        grant_(grant),
        cur_reader_(store_, seg_id_,
                    std::max<size_t>(4096, budget_bytes_ / 4)) {}

  SkewCallStream(const SkewCallStream&) = delete;
  SkewCallStream& operator=(const SkewCallStream&) = delete;
  SkewCallStream(SkewCallStream&&) = delete;
  SkewCallStream& operator=(SkewCallStream&&) = delete;

  ~SkewCallStream() {
    peer_group_cursor_.reset();
    extrema_.reset();
    minmax_.reset();
    ClearSliceRows();
    window_deque_.clear();
    deque_tracker_.ReleaseAll();
    if (deque_grant_cache_.has_value()) {
      deque_grant_cache_->ReleaseAll();
      deque_grant_cache_.reset();
    }
    suffix_results_reader_.reset();
    if (has_suffix_results_seg_ && store_ != nullptr) {
      store_->DropSegment(suffix_results_seg_);
      has_suffix_results_seg_ = false;
    }
  }

  Status Init() {
    RETURN_IF_FAIL(cur_reader_.Open());
    if (grant_ != nullptr) {
      deque_grant_cache_.emplace(grant_,
                                 ComputeOocGrantRefillBytes(budget_bytes_));
    }
    // `deque_tracker_` and `slice_tracker_` (or `minmax_`) are held
    // simultaneously inside SkewCallStream, so keep each capped at half of
    // `budget_bytes_` (even on unlimited grants with `OpMemoryOverrideBytes`).
    const size_t half_cap =
        std::max<size_t>(kMinWindowMemBudget, budget_bytes_ / 2);
    QueryMemoryGrant::LocalBatchCache* cache_ptr =
        deque_grant_cache_.has_value() ? &*deque_grant_cache_ : nullptr;
    deque_tracker_ = BoundedGrantTracker{
        .max_bytes = half_cap,
        .cache = cache_ptr,
        .err_code = SC::kMemoryLimitExceeded,
        .oom_msg = "Sliding window frame width exceeds operator memory budget",
    };
    slice_tracker_ = BoundedGrantTracker{
        .max_bytes = half_cap,
        .cache = cache_ptr,
        .err_code = SC::kMemoryLimitExceeded,
        .oom_msg = "Sliding window frame slice exceeds operator memory budget",
    };
    if (total_rows_ == 0) {
      return SetConstant(Value());
    }
    const std::string& fn = call_.function;

    if (fn == "PERCENTILE_CONT" || fn == "PERCENTILE_DISC") {
      return InitPercentile();
    }
    if (fn == "ROW_NUMBER") {
      mode_ = Mode::kRowNumber;
      return Status::kSuccess;
    }
    if (fn == "RANK" || fn == "DENSE_RANK" || fn == "PERCENT_RANK") {
      mode_ = Mode::kRankLike;
      return Status::kSuccess;
    }
    if (fn == "CUME_DIST") {
      if (order_slots_.empty()) {
        return SetConstant(Value(1.0));
      }
      mode_ = Mode::kCumeDist;
      return OpenPeerGroupCursor();
    }
    if (fn == "NTILE") {
      return InitNtile();
    }
    if (fn == "LAG" || fn == "LEAD") {
      return InitLagLead(fn == "LEAD");
    }

    const bool is_whole_partition =
        (!call_.has_frame && call_.order_by.empty()) ||
        (call_.has_frame &&
         call_.frame_start.type == WFB::kUnboundedPreceding &&
         call_.frame_end.type == WFB::kUnboundedFollowing);
    const bool dynamic_nth = IsDynamicNthCall(call_);
    const bool no_excl = (call_.exclusion == WFE::kNone);

    if (is_whole_partition && no_excl && !call_.distinct &&
        StreamingWindowAggState::SupportsStreaming(call_) && !dynamic_nth) {
      StreamingWindowAggState agg(call_, input_schema_, txn_);
      RETURN_IF_FAIL(agg.InitNthConstant());
      RETURN_IF_FAIL(ScanAllRows([&](const Row& r) { return agg.AddRow(r); }));
      ASSIGN_OR_RETURN(Value, result, agg.Result());
      return SetConstant(std::move(result));
    }
    if (is_whole_partition && no_excl && IsCollectionWindowAgg(call_)) {
      ASSIGN_OR_RETURN(Value, res, EvalWholePartitionCollectionAgg());
      return SetConstant(std::move(res));
    }
    if (is_whole_partition && no_excl && fn == "APPROX_QUANTILES") {
      return InitApproxQuantiles();
    }

    const bool is_default_range_prefix =
        !call_.has_frame && !call_.order_by.empty();
    const bool is_explicit_unbounded_start =
        call_.has_frame && call_.frame_start.type == WFB::kUnboundedPreceding;
    const bool use_streaming_prefix =
        !call_.distinct && StreamingWindowAggState::SupportsStreaming(call_) &&
        !dynamic_nth;
    const bool use_collection_prefix = IsCollectionWindowAgg(call_);
    const bool is_prefix =
        is_default_range_prefix || is_explicit_unbounded_start;
    const bool is_suffix =
        call_.has_frame && call_.frame_end.type == WFB::kUnboundedFollowing;
    const bool frame_always_empty =
        call_.has_frame &&
        (call_.frame_start.type == WFB::kUnboundedFollowing ||
         call_.frame_end.type == WFB::kUnboundedPreceding);

    if (is_prefix && no_excl &&
        (use_streaming_prefix || use_collection_prefix)) {
      ASSIGN_OR_RETURN(
          bool, handled_prefix,
          InitPrefixMode(is_default_range_prefix, use_collection_prefix));
      if (handled_prefix) {
        return Status::kSuccess;
      }
      prefix_agg_.reset();
      prefix_collection_agg_.reset();
    }

    if (no_excl && !call_.distinct) {
      ASSIGN_OR_RETURN(bool, invertible, CanSubtract());
      can_subtract_ = invertible;
    }
    WindowKernelTraits traits{
        .is_whole_partition = is_whole_partition,
        .is_prefix = false,  // already attempted above
        .is_suffix = is_suffix,
        .has_frame = call_.has_frame,
        .frame_unit = call_.frame_unit,
        .exclusion_none = no_excl,
        .distinct = call_.distinct,
        .dynamic_nth = dynamic_nth,
        .streaming_supported =
            StreamingWindowAggState::SupportsStreaming(call_),
        .collection_agg = use_collection_prefix,
        .is_approx_quantiles = (fn == "APPROX_QUANTILES"),
        .can_subtract = can_subtract_,
        .frame_always_empty = frame_always_empty,
    };
    const SpilledWindowKernel kernel = SelectSpilledWindowKernel(traits);
    if (kernel == SpilledWindowKernel::kSuffixInvertible ||
        kernel == SpilledWindowKernel::kSuffixCollection) {
      ASSIGN_OR_RETURN(bool, handled_suffix, InitSuffixMode());
      if (handled_suffix) {
        return Status::kSuccess;
      }
    }

    if (kernel == SpilledWindowKernel::kDynamicNthRows) {
      if (is_whole_partition) {
        sliding_start_delta_ = std::numeric_limits<int64_t>::min() / 2;
        sliding_end_delta_ = std::numeric_limits<int64_t>::max() / 2;
      } else {
        if (frame_always_empty) {
          return SetConstant(Value());
        }
        ASSIGN_OR_RETURN(int64_t, sd, ParseRowsDelta(call_.frame_start, true));
        ASSIGN_OR_RETURN(int64_t, ed, ParseRowsDelta(call_.frame_end, false));
        sliding_start_delta_ = sd;
        sliding_end_delta_ = ed;
      }
      RETURN_IF_FAIL(OpenIndexedReader(&indexed_reader_));
      dynamic_nth_use_range_ = false;
      mode_ = Mode::kDynamicNthRange;
      return Status::kSuccess;
    }

    if (kernel == SpilledWindowKernel::kSlidingRows) {
      ASSIGN_OR_RETURN(int64_t, sd, ParseRowsDelta(call_.frame_start, true));
      ASSIGN_OR_RETURN(int64_t, ed, ParseRowsDelta(call_.frame_end, false));
      sliding_start_delta_ = sd;
      sliding_end_delta_ = ed;
      ASSIGN_OR_RETURN(bool, ok,
                       InitSlidingMode(/*allow_dynamic_nth=*/false,
                                       /*is_range=*/false,
                                       /*require_streamable=*/false));
      if (ok) {
        return Status::kSuccess;
      }
    }

    if (kernel == SpilledWindowKernel::kRangeOrGroups ||
        (!call_.has_frame || call_.frame_unit == WFU::kRange ||
         call_.frame_unit == WFU::kGroups)) {
      ASSIGN_OR_RETURN(bool, ok, InitRangeOrGroupsMode(dynamic_nth));
      if (ok) {
        return Status::kSuccess;
      }
    }

    return StatusError(
        SC::kMemoryLimitExceeded,
        "Skewed single partition overflowed operator memory budget for "
        "non-streaming window function: " +
            call_.function);
  }

  StatusOr<bool> Next(Row* row_out, Value* val_out) {
    if (fatal_error_ != Status::kSuccess) {
      return fatal_error_;
    }
    StatusOr<bool> res = NextImpl(row_out, val_out);
    if (!res.HasValue()) {
      fatal_error_ = res.GetStatus();
      extrema_.reset();
      minmax_.reset();
      ClearSliceRows();
      window_deque_.clear();
      deque_tracker_.ReleaseAll();
    }
    return res;
  }

 private:
  StatusOr<bool> NextImpl(Row* row_out, Value* val_out) {
    if (k_ >= total_rows_) {
      ClearSliceRows();
      return false;
    }
    if (mode_ == Mode::kNtile && k_ == 0 && buffered_first_row_.has_value()) {
      *row_out = std::move(*buffered_first_row_);
      buffered_first_row_.reset();
    } else {
      ASSIGN_OR_RETURN(bool, got, cur_reader_.Next(row_out));
      if (!got) {
        return false;
      }
    }

    switch (mode_) {
      case Mode::kConstantValue:
        *val_out = const_val_;
        break;
      case Mode::kRowNumber:
        *val_out = Value(static_cast<int64_t>(k_ + 1));
        break;
      case Mode::kRankLike: {
        if (order_slots_.empty()) {
          peer_rank_ = 1;
          dense_rank_ = 1;
        } else {
          std::vector<Value> keys = ExtractKeys(*row_out, order_slots_);
          if (!has_prev_keys_ || !SamePartitionTuple(prev_keys_, keys)) {
            peer_rank_ = k_ + 1;
            ++dense_rank_;
            prev_keys_ = std::move(keys);
            has_prev_keys_ = true;
          }
        }
        if (call_.function == "RANK") {
          *val_out = Value(static_cast<int64_t>(peer_rank_));
        } else if (call_.function == "DENSE_RANK") {
          *val_out = Value(dense_rank_);
        } else {
          const double denom =
              total_rows_ > 1 ? static_cast<double>(total_rows_ - 1) : 1.0;
          *val_out = Value((static_cast<double>(peer_rank_) - 1.0) / denom);
        }
        break;
      }
      case Mode::kCumeDist:
      case Mode::kPrefixRangePeer: {
        const bool is_cume = (mode_ == Mode::kCumeDist);
        if (k_ >= peer_stop_) {
          ASSIGN_OR_RETURN(uint64_t, count_in_group,
                           peer_group_cursor_->NextGroup(
                               nullptr, nullptr, [&](const Row& pr) -> Status {
                                 return is_cume ? Status::kSuccess
                                                : AddPrefixRow(pr);
                               }));
          peer_stop_ = k_ + count_in_group;
          if (!is_cume) {
            ASSIGN_OR_RETURN(Value, res, PrefixResult());
            group_cached_val_ = std::move(res);
          }
        }
        *val_out = is_cume ? Value(static_cast<double>(peer_stop_) /
                                   static_cast<double>(total_rows_))
                           : group_cached_val_;
        break;
      }
      case Mode::kNtile: {
        while (ntile_left_in_bucket_ == 0) {
          ntile_left_in_bucket_ =
              ntile_base_ +
              (std::cmp_less(ntile_bucket_, ntile_extra_) ? 1 : 0);
          ++ntile_bucket_;
        }
        --ntile_left_in_bucket_;
        *val_out = Value(ntile_bucket_);
        break;
      }
      case Mode::kLag:
      case Mode::kLead:
        RETURN_IF_FAIL(StepLagLead(mode_ == Mode::kLead, *row_out, val_out));
        break;
      case Mode::kPrefixRowsCurrent: {
        RETURN_IF_FAIL(AddPrefixRow(*row_out));
        ASSIGN_OR_RETURN(Value, res, PrefixResult());
        *val_out = std::move(res);
        break;
      }
      case Mode::kPrefixRowsPreceding: {
        if (k_ < lag_lead_offset_) {
          *val_out = EmptyWindowAggValue(call_.function);
        } else {
          Row r;
          ASSIGN_OR_RETURN(bool, rok, peer_reader_->Next(&r));
          if (rok) {
            RETURN_IF_FAIL(AddPrefixRow(r));
          }
          ASSIGN_OR_RETURN(Value, res, PrefixResult());
          *val_out = std::move(res);
        }
        break;
      }
      case Mode::kPrefixRowsFollowing: {
        if (hi_pos_ < total_rows_) {
          Row r;
          ASSIGN_OR_RETURN(bool, rok, peer_reader_->Next(&r));
          if (rok) {
            RETURN_IF_FAIL(AddPrefixRow(r));
            ++hi_pos_;
          }
        }
        ASSIGN_OR_RETURN(Value, res, PrefixResult());
        *val_out = std::move(res);
        break;
      }
      case Mode::kSuffixMaterialized: {
        Row res_row;
        RETURN_IF_FAIL(
            suffix_results_reader_->ReadAt(total_rows_ - 1 - k_, &res_row));
        *val_out = res_row.values_.empty() ? Value() : std::move(res_row[0]);
        break;
      }
      case Mode::kSuffixInvertibleRows: {
        const int64_t target_lo_signed =
            SaturatingFrameIndex(k_, sliding_start_delta_);
        const uint64_t target_lo =
            target_lo_signed <= 0
                ? uint64_t{0}
                : std::min<uint64_t>(static_cast<uint64_t>(target_lo_signed),
                                     total_rows_);
        while (lo_pos_ < target_lo) {
          Row old_row;
          ASSIGN_OR_RETURN(bool, lok, peer_reader_->Next(&old_row));
          if (!lok) {
            break;
          }
          RETURN_IF_FAIL(prefix_agg_->RemoveRow(old_row));
          ++lo_pos_;
        }
        if (target_lo >= total_rows_)
          *val_out = EmptyWindowAggValue(call_.function);
        else {
          ASSIGN_OR_RETURN(Value, result, prefix_agg_->Result());
          *val_out = std::move(result);
        }
        break;
      }
      case Mode::kSlidingInvertibleRows:
      case Mode::kSlidingInvertibleRange: {
        bool empty_frame = false;
        uint64_t target_lo = 0;
        uint64_t target_hi = 0;
        if (mode_ == Mode::kSlidingInvertibleRows) {
          ResolveRowsFrame(&empty_frame, &target_lo, &target_hi);
        } else {
          RETURN_IF_FAIL(ResolveRangeOrGroupsFrame(k_, *row_out, &empty_frame,
                                                   &target_lo, &target_hi));
        }
        if (empty_frame) {
          *val_out = EmptyWindowAggValue(call_.function);
        } else {
          RETURN_IF_FAIL(
              StepSlidingInvertible(target_lo, target_hi + 1, val_out));
        }
        break;
      }
      case Mode::kSlidingDequeRows:
      case Mode::kSlidingDequeRange: {
        bool empty_frame = false;
        uint64_t target_lo = 0;
        uint64_t target_hi = 0;
        uint64_t eff_lo = 0;
        if (mode_ == Mode::kSlidingDequeRows) {
          ResolveRowsFrame(&empty_frame, &target_lo, &target_hi);
          if (empty_frame) {
            const int64_t raw_lo =
                SaturatingFrameIndex(k_, sliding_start_delta_);
            target_lo = static_cast<uint64_t>(std::max<int64_t>(0, raw_lo));
            target_hi = k_;
          }
          eff_lo = target_lo;
        } else {
          RETURN_IF_FAIL(ResolveRangeOrGroupsFrame(k_, *row_out, &empty_frame,
                                                   &target_lo, &target_hi));
          eff_lo = target_lo;
          if (auto floor = RangeOrGroupsRestartFloor(k_);
              floor.has_value() && *floor < eff_lo) {
            eff_lo = *floor;
          }
        }
        RETURN_IF_FAIL(StepSlidingDeque(empty_frame, target_lo, target_hi,
                                        eff_lo, empty_frame ? k_ : target_hi,
                                        val_out));
        break;
      }
      case Mode::kDynamicNthRange:
        RETURN_IF_FAIL(StepDynamicNth(*row_out, val_out));
        break;
    }
    ++k_;
    return true;
  }

  Status OpenPeerGroupCursor() {
    peer_group_cursor_ = std::make_unique<PeerGroupCursor>(
        store_, seg_id_, ReaderBufBytes(), order_slots_);
    return peer_group_cursor_->Open();
  }

  Status InitNtile() {
    if (call_.args.empty()) {
      return StatusError(SC::kInvalidArgument, "NTILE requires an argument");
    }
    Row first_row;
    ASSIGN_OR_RETURN(bool, got, cur_reader_.Next(&first_row));
    if (!got) {
      return Status::kSuccess;
    }
    ASSIGN_OR_RETURN(
        Value, bv,
        EvalWindowExpr(call_.args[0], first_row, input_schema_, txn_));
    ASSIGN_OR_RETURN(
        int64_t, buckets,
        ValidateIntOffsetValue(
            bv,
            "The N value (number of buckets) for the NTILE function must not "
            "be NULL",
            "NTILE requires an integer bucket count",
            "The N value (number of buckets) for the NTILE function must be "
            "positive",
            /*disallow_zero=*/true));
    ntile_base_ = total_rows_ / static_cast<uint64_t>(buckets);
    ntile_extra_ = total_rows_ % static_cast<uint64_t>(buckets);
    ntile_bucket_ = 0;
    ntile_left_in_bucket_ = 0;
    buffered_first_row_ = std::move(first_row);
    mode_ = Mode::kNtile;
    return Status::kSuccess;
  }

  Status InitLagLead(bool is_lead) {
    if (call_.args.empty()) {
      return StatusError(SC::kInvalidArgument,
                         call_.function + " requires at least one argument");
    }
    mode_ = is_lead ? Mode::kLead : Mode::kLag;
    if (call_.args.size() > 1 && !IsStaticScalarExpr(call_.args[1])) {
      lag_lead_dynamic_ = true;
      return OpenIndexedReader(&indexed_reader_);
    }
    int64_t off = 1;
    if (call_.args.size() > 1) {
      ASSIGN_OR_RETURN(int64_t, parsed_off,
                       ParseLagLeadOffset(call_.args[1], is_lead));
      off = parsed_off;
    }
    lag_lead_offset_ = static_cast<uint64_t>(off);
    if (lag_lead_offset_ < total_rows_ && (is_lead || lag_lead_offset_ > 0)) {
      RETURN_IF_FAIL(OpenRowReader(&peer_reader_));
      if (is_lead) {
        uint64_t skipped = 0;
        RETURN_IF_FAIL(
            AdvanceReaderTo(peer_reader_.get(), &skipped, lag_lead_offset_));
      }
    }
    return Status::kSuccess;
  }

  StatusOr<bool> InitPrefixMode(bool is_default_range_prefix,
                                bool use_collection_prefix) {
    if (use_collection_prefix) {
      prefix_collection_agg_ = std::make_unique<CollectionWindowAggState>(
          call_, input_schema_, txn_, budget_bytes_, grant_,
          /*reverse_order=*/false);
    } else {
      prefix_agg_ =
          std::make_unique<StreamingWindowAggState>(call_, input_schema_, txn_);
      RETURN_IF_FAIL(prefix_agg_->InitNthConstant());
    }
    if (is_default_range_prefix || ((call_.frame_unit == WFU::kRange ||
                                     call_.frame_unit == WFU::kGroups) &&
                                    call_.frame_end.type == WFB::kCurrentRow)) {
      if (call_.has_frame && call_.frame_unit == WFU::kGroups &&
          call_.order_by.empty()) {
        return StatusError(SC::kInvalidArgument,
                           "GROUPS frame requires an ORDER BY key");
      }
      if (order_slots_.empty()) {
        if (use_collection_prefix) {
          prefix_collection_agg_.reset();
          ASSIGN_OR_RETURN(Value, res, EvalWholePartitionCollectionAgg());
          RETURN_IF_FAIL(SetConstant(std::move(res)));
          return true;
        }
        RETURN_IF_FAIL(
            ScanAllRows([&](const Row& r) { return prefix_agg_->AddRow(r); }));
        ASSIGN_OR_RETURN(Value, result, prefix_agg_->Result());
        RETURN_IF_FAIL(SetConstant(std::move(result)));
        return true;
      }
      RETURN_IF_FAIL(OpenPeerGroupCursor());
      mode_ = Mode::kPrefixRangePeer;
      return true;
    }
    if (call_.frame_unit == WFU::kRows) {
      const WindowFrameBoundType end_t = call_.frame_end.type;
      if (end_t == WFB::kCurrentRow) {
        mode_ = Mode::kPrefixRowsCurrent;
        return true;
      }
      if (end_t == WFB::kOffsetPreceding || end_t == WFB::kOffsetFollowing) {
        ASSIGN_OR_RETURN(int64_t, off,
                         ParseRowsFrameOffset(call_.frame_end.offset));
        lag_lead_offset_ = static_cast<uint64_t>(off);
        RETURN_IF_FAIL(OpenRowReader(&peer_reader_));
        if (end_t == WFB::kOffsetFollowing) {
          Row ahead;
          for (uint64_t i = 0; i < lag_lead_offset_ && i < total_rows_; ++i) {
            ASSIGN_OR_RETURN(bool, got, peer_reader_->Next(&ahead));
            if (!got) {
              break;
            }
            RETURN_IF_FAIL(AddPrefixRow(ahead));
            ++hi_pos_;
          }
          mode_ = Mode::kPrefixRowsFollowing;
        } else {
          mode_ = Mode::kPrefixRowsPreceding;
        }
        return true;
      }
    }
    return false;
  }

  // Subtracting a DOUBLE cannot recover rounded bits, and unsigned SUM
  // checks overflow on each addition. Prove the actual argument domain on
  // this immutable segment before publishing a result. A schema alone does
  // not rule out mixed cells. Never pre-evaluate computed or filtered inputs.
  StatusOr<bool> CanSubtract() {
    const auto& fn = call_.function;
    if (fn != "SUM" && fn != "AVG")
      return fn == "COUNT" || fn == "COUNTIF" || fn == "BIT_XOR" ||
             fn == "BIT_AND" || fn == "BIT_OR" || fn == "LOGICAL_AND" ||
             fn == "LOGICAL_OR";
    return CheckWindowColumn(false);
  }

  StatusOr<bool> CheckWindowColumn(bool extrema) {
    if (call_.where_filter || call_.args.size() != 1 || !call_.args[0] ||
        call_.args[0]->Type() != TypeTag::kColumnValue ||
        total_rows_ > static_cast<uint64_t>(INT64_MAX))
      return false;
    const auto& name = call_.args[0]->AsColumnValue().GetColumnName();
    const int slot = input_schema_.Offset(name);
    if (slot < 0 || name.name == "*") return false;
    const auto& column = input_schema_.GetColumn(static_cast<size_t>(slot));
    const auto type = column.Type();
    if ((type != VT::kInt64 &&
         !(extrema &&
           (type == VT::kDate || type == VT::kTime || type == VT::kDouble))) ||
        column.IsUnsigned() || column.IsBool())
      return false;

    // The validation scan closes before an optional peer cursor opens.
    // Hold one reader reservation across that handoff, including the
    // cursor itself. No additional index is resident at higher levels.
    const size_t bytes =
        sizeof(SpilledExtrema) + sizeof(PeerGroupCursor) + ReaderBufBytes();
    std::unique_ptr<SpilledExtrema> tree;
    if (extrema) {
      if (!deque_tracker_.Reserve(bytes).ok()) return false;
      tree.reset(new (std::nothrow)
                     SpilledExtrema(store_, call_.function == "MIN", type));
      if (!tree) return Status::kMemoryLimitExceeded;
    }
    const ScopeExit release([&] {
      if (tree) {
        tree.reset();
        deque_tracker_.Release(bytes);
      }
    });
    SegmentRowReader scan(store_, seg_id_, ReaderBufBytes());
    RETURN_IF_FAIL(scan.Open());
    Row row;
    for (uint64_t i = 0; i < total_rows_; ++i) {
      if ((i & 4095U) == 0) RETURN_IF_FAIL(CheckOocCancel(nullptr));
      ASSIGN_OR_RETURN(bool, got, scan.Next(&row));
      if (!got) return Status::kCorrupt;
      const auto value =
          EvalWindowExpr(call_.args[0], row, input_schema_, txn_);
      if (!value.HasValue()) {
        // Lookup errors belong to the first frame that demands this row.
        const auto code = value.GetStatus().GetCode();
        if (code == SC::kInvalidArgument || code == SC::kNotExists)
          return false;
        return value.GetStatus();
      }
      const auto& v = value.Value();
      if (!v.IsNull() && (v.type != type || v.IsUnsigned())) return false;
      if (tree) RETURN_IF_FAIL(tree->Add(v));
    }
    if (tree) {
      RETURN_IF_FAIL(tree->Finish(total_rows_));
      extrema_ = std::move(tree);
    }
    return true;
  }

  StatusOr<bool> InitSuffixMode() {
    if (call_.frame_unit == WFU::kRows && can_subtract_) {
      ASSIGN_OR_RETURN(int64_t, start_delta,
                       ParseRowsDelta(call_.frame_start, /*is_start=*/true));
      if (call_.frame_start.type == WFB::kUnboundedPreceding) {
        start_delta = 0;
      }
      prefix_agg_ =
          std::make_unique<StreamingWindowAggState>(call_, input_schema_, txn_);
      SegmentRowReader scan(store_, seg_id_, ReaderBufBytes());
      RETURN_IF_FAIL(scan.Open());
      RETURN_IF_FAIL(OpenRowReader(&peer_reader_));
      const uint64_t skip_rows =
          start_delta > 0 ? std::min<uint64_t>(
                                static_cast<uint64_t>(start_delta), total_rows_)
                          : 0;
      Row r;
      for (uint64_t idx = 0; idx < skip_rows; ++idx) {
        if ((idx & 4095U) == 0) RETURN_IF_FAIL(CheckOocCancel(nullptr));
        ASSIGN_OR_RETURN(bool, got_scan, scan.Next(&r));
        if (!got_scan) {
          break;
        }
        ASSIGN_OR_RETURN(bool, got_peer, peer_reader_->Next(&r));
        if (!got_peer) {
          break;
        }
        ++lo_pos_;
      }
      for (uint64_t idx = skip_rows;; ++idx) {
        if ((idx & 4095U) == 0) RETURN_IF_FAIL(CheckOocCancel(nullptr));
        ASSIGN_OR_RETURN(bool, got, scan.Next(&r));
        if (!got) {
          break;
        }
        RETURN_IF_FAIL(prefix_agg_->AddRow(r));
      }
      sliding_start_delta_ = start_delta;
      mode_ = Mode::kSuffixInvertibleRows;
      return true;
    }
    if (IsCollectionWindowAgg(call_)) {
      if (call_.frame_unit == WFU::kRows &&
          call_.frame_start.type != WFB::kUnboundedFollowing) {
        ASSIGN_OR_RETURN(int64_t, start_delta,
                         ParseRowsDelta(call_.frame_start, /*is_start=*/true));
        RETURN_IF_FAIL(
            RunSuffixCollectionAgg(/*range_peer=*/false, start_delta));
        mode_ = Mode::kSuffixMaterialized;
        return true;
      }
      if ((call_.frame_unit == WFU::kRange ||
           call_.frame_unit == WFU::kGroups) &&
          call_.frame_start.type == WFB::kCurrentRow) {
        if (order_slots_.empty()) {
          ASSIGN_OR_RETURN(Value, res, EvalWholePartitionCollectionAgg());
          RETURN_IF_FAIL(SetConstant(std::move(res)));
          return true;
        }
        RETURN_IF_FAIL(RunSuffixCollectionAgg(/*range_peer=*/true, 0));
        mode_ = Mode::kSuffixMaterialized;
        return true;
      }
    }
    return false;
  }

  StatusOr<bool> InitRangeOrGroupsMode(bool dynamic_nth) {
    if (!call_.has_frame || call_.frame_unit == WFU::kRange) {
      const WindowFrameBound start_b =
          call_.has_frame ? call_.frame_start
                          : WindowFrameBound{.type = WFB::kUnboundedPreceding,
                                             .offset = nullptr};
      const WindowFrameBound end_b =
          call_.has_frame
              ? call_.frame_end
              : WindowFrameBound{.type = call_.order_by.empty()
                                             ? WFB::kUnboundedFollowing
                                             : WFB::kCurrentRow,
                                 .offset = nullptr};
      auto is_off = [](WindowFrameBoundType t) {
        return t == WFB::kOffsetPreceding || t == WFB::kOffsetFollowing;
      };
      if ((is_off(start_b.type) || is_off(end_b.type)) &&
          order_slots_.size() != 1) {
        return StatusError(
            SC::kInvalidArgument,
            "RANGE with offset requires a single ORDER BY expression");
      }
      ASSIGN_OR_RETURN(RangeBoundSpec, sspec,
                       ParseRangeBoundSpec(start_b, txn_));
      ASSIGN_OR_RETURN(RangeBoundSpec, espec, ParseRangeBoundSpec(end_b, txn_));
      const bool asc =
          call_.order_by.empty() ? true : call_.order_by[0].ascending;
      const bool nulls_first =
          call_.order_by.empty() ? asc
                                 : call_.order_by[0].nulls_first.value_or(asc);
      range_scanner_ = std::make_unique<RangeFrameScanner>(
          store_, seg_id_, total_rows_, order_slots_, asc, nulls_first, sspec,
          espec, ReaderBufBytes());
      RETURN_IF_FAIL(range_scanner_->Open());
      return InitSlidingMode(dynamic_nth, /*is_range=*/true,
                             /*require_streamable=*/true);
    }
    if (call_.order_by.empty()) {
      return StatusError(SC::kInvalidArgument,
                         "GROUPS frame requires an ORDER BY key");
    }
    if (call_.frame_start.type == WFB::kUnboundedFollowing) {
      return StatusError(SC::kInvalidArgument,
                         "Window frame start cannot be UNBOUNDED FOLLOWING");
    }
    if (call_.frame_end.type == WFB::kUnboundedPreceding) {
      return StatusError(SC::kInvalidArgument,
                         "Window frame end cannot be UNBOUNDED PRECEDING");
    }
    ASSIGN_OR_RETURN(
        GroupsBoundSpec, sspec,
        ParseGroupsBoundSpec(call_.frame_start, txn_, total_rows_));
    ASSIGN_OR_RETURN(GroupsBoundSpec, espec,
                     ParseGroupsBoundSpec(call_.frame_end, txn_, total_rows_));
    groups_scanner_ = std::make_unique<GroupsFrameScanner>(
        store_, seg_id_, total_rows_, order_slots_, sspec, espec,
        ReaderBufBytes());
    RETURN_IF_FAIL(groups_scanner_->Open());
    return InitSlidingMode(dynamic_nth, /*is_range=*/true,
                           /*require_streamable=*/true);
  }

  [[nodiscard]] size_t ReaderBufBytes() const noexcept {
    return std::max<size_t>(4096, budget_bytes_ / 4);
  }

  Status SetConstant(Value v) {
    mode_ = Mode::kConstantValue;
    const_val_ = std::move(v);
    return Status::kSuccess;
  }

  Status OpenRowReader(std::unique_ptr<SegmentRowReader>* out) const {
    *out =
        std::make_unique<SegmentRowReader>(store_, seg_id_, ReaderBufBytes());
    return (*out)->Open();
  }

  Status OpenIndexedReader(std::unique_ptr<SegmentIndexedReader>* out) const {
    *out = std::make_unique<SegmentIndexedReader>(store_, seg_id_,
                                                  ReaderBufBytes());
    return (*out)->Open();
  }

  [[nodiscard]] ExternalSorter MakeSorter(
      std::vector<OocSortKey> keys,
      std::optional<size_t> sort_limit = std::nullopt) const {
    return ExternalSorter(MakeOocSorterOptions(
        store_, budget_bytes_, grant_, std::move(keys), sort_limit,
        /*register_consumer_guard=*/false));
  }

  template <typename Fn>
  Status ScanAllRows(Fn&& fn) const {
    SegmentRowReader scan(store_, seg_id_, ReaderBufBytes());
    RETURN_IF_FAIL(scan.Open());
    Row r;
    while (true) {
      ASSIGN_OR_RETURN(bool, got, scan.Next(&r));
      if (!got) {
        return Status::kSuccess;
      }
      RETURN_IF_FAIL(fn(r));
    }
  }

  [[nodiscard]] StatusOr<int64_t> ParseRowsFrameOffset(
      const Expression& expr) const {
    return ParseConstantIntOffset(
        expr, txn_,
        "Window frame offset for PRECEDING or FOLLOWING cannot be NULL",
        "ROWS offset must be a constant integer",
        "Window frame offset for PRECEDING or FOLLOWING must be non-negative");
  }

  [[nodiscard]] StatusOr<int64_t> ParseRowsDelta(const WindowFrameBound& b,
                                                 bool is_start) const {
    switch (b.type) {
      case WFB::kCurrentRow:
        return int64_t{0};
      case WFB::kOffsetPreceding: {
        ASSIGN_OR_RETURN(int64_t, off, ParseRowsFrameOffset(b.offset));
        return -off;
      }
      case WFB::kOffsetFollowing:
        return ParseRowsFrameOffset(b.offset);
      case WFB::kUnboundedPreceding:
        return is_start ? std::numeric_limits<int64_t>::min() / 2 : 0;
      case WFB::kUnboundedFollowing:
        return is_start ? 0 : std::numeric_limits<int64_t>::max() / 2;
    }
    return int64_t{0};
  }

  [[nodiscard]] ExternalSorter MakeSingleAscSorter() const {
    return MakeSorter({OocSortKey{.column_index = 0,
                                  .ascending = true,
                                  .nulls_first = true,
                                  .collation = Collation::kNone}});
  }

  [[nodiscard]] static StatusOr<int64_t> ValidateLagLeadOffsetVal(
      const Value& ov, bool is_lead) {
    return ValidateIntOffsetValue(
        ov,
        is_lead ? "The offset to the function LEAD must not be null"
                : "The offset to the function LAG must not be null",
        is_lead ? "The offset to the function LEAD must be an integer"
                : "The offset to the function LAG must be an integer",
        is_lead ? "The offset to the function LEAD must not be negative"
                : "The offset to the function LAG must not be negative");
  }

  [[nodiscard]] StatusOr<int64_t> ParseLagLeadOffset(const Expression& expr,
                                                     bool is_lead) const {
    if (!expr || (expr->Type() != TypeTag::kConstantValue &&
                  !IsStaticScalarExpr(expr))) {
      return StatusError(
          SC::kInvalidArgument,
          is_lead ? "The offset to the function LEAD must be an integer"
                  : "The offset to the function LAG must be an integer");
    }
    ASSIGN_OR_RETURN(Value, v, EvalStaticWindowExpr(expr, txn_));
    return ValidateLagLeadOffsetVal(v, is_lead);
  }

  StatusOr<bool> InitSlidingMode(bool allow_dynamic_nth, bool is_range,
                                 bool require_streamable) {
    if (allow_dynamic_nth) {
      RETURN_IF_FAIL(OpenIndexedReader(&indexed_reader_));
      dynamic_nth_use_range_ = true;
      mode_ = Mode::kDynamicNthRange;
      return true;
    }
    if (can_subtract_) {
      prefix_agg_ =
          std::make_unique<StreamingWindowAggState>(call_, input_schema_, txn_);
      RETURN_IF_FAIL(OpenRowReader(&peer_reader_));
      RETURN_IF_FAIL(OpenRowReader(&lo_reader_));
      hi_pos_ = 0;
      lo_pos_ = 0;
      mode_ = is_range ? Mode::kSlidingInvertibleRange
                       : Mode::kSlidingInvertibleRows;
      return true;
    }
    if (!require_streamable ||
        StreamingWindowAggState::SupportsStreaming(call_) ||
        call_.frame_start.type != WFB::kUnboundedPreceding ||
        call_.frame_end.type != WFB::kUnboundedFollowing) {
      mode_ = is_range ? Mode::kSlidingDequeRange : Mode::kSlidingDequeRows;
      if ((call_.function == "MIN" || call_.function == "MAX") &&
          !call_.distinct && !call_.inner_limit &&
          call_.inner_order_by.empty()) {
        ASSIGN_OR_RETURN(bool, indexed, CheckWindowColumn(true));
        if (indexed) {
          if ((call_.exclusion == WFE::kGroup ||
               call_.exclusion == WFE::kTies) &&
              !order_slots_.empty())
            RETURN_IF_FAIL(OpenPeerGroupCursor());
          return true;
        }
      }
      RETURN_IF_FAIL(OpenRowReader(&peer_reader_));
      deque_lo_ = 0;
      deque_hi_loaded_ = 0;
      ClearSliceRows();
      return true;
    }
    return false;
  }

  Status InitPercentile() {
    if (call_.args.size() < 2) {
      return SetConstant(Value());
    }
    const bool is_disc = (call_.function == "PERCENTILE_DISC");
    ExternalSorter sorter = MakeSingleAscSorter();
    Row first_row;
    uint64_t null_count = 0;
    uint64_t non_null_count = 0;
    RETURN_IF_FAIL(ForEachQuantileInput(&first_row, [&](Value v) -> Status {
      if (v.IsNull()) {
        ++null_count;
        return Status::kSuccess;
      }
      std::optional<double> parsed;
      if (v.type == VT::kVarChar) {
        double candidate = 0.0;
        if (ParseStrictDouble(v.AsStringView(), &candidate)) {
          parsed = candidate;
        }
      }
      if (!is_disc && v.type != VT::kInt64 && v.type != VT::kDouble &&
          v.type != VT::kNumeric && !parsed.has_value()) {
        return StatusError(SC::kInvalidArgument, "numeric value required");
      }
      Value sort_key = parsed.has_value() ? Value(*parsed) : v;
      Value parsed_val = parsed.has_value() ? Value(*parsed) : Value();
      RETURN_IF_FAIL(sorter.AddRow(
          Row({std::move(sort_key), std::move(v), std::move(parsed_val)})));
      ++non_null_count;
      return Status::kSuccess;
    }));
    const uint64_t effective_nulls = call_.respect_nulls ? null_count : 0;
    const uint64_t total_frame_count = effective_nulls + non_null_count;
    if (total_frame_count == 0) {
      return SetConstant(Value());
    }
    ASSIGN_OR_RETURN(
        Value, p_value,
        EvalWindowExpr(call_.args[1], first_row, input_schema_, txn_));
    if (p_value.IsNull()) {
      return SetConstant(Value());
    }
    double p = 0.0;
    if (p_value.type == VT::kDouble || p_value.type == VT::kNumeric ||
        p_value.type == VT::kInt64) {
      p = NumericValueOf(p_value);
    } else if (p_value.type == VT::kVarChar) {
      if (!ParseStrictDouble(p_value.AsStringView(), &p)) {
        return SetConstant(Value());
      }
    } else {
      return StatusError(SC::kInvalidArgument,
                         "PERCENTILE argument must be numeric");
    }
    if (!std::isfinite(p) || p < 0.0 || p > 1.0) {
      return StatusError(SC::kInvalidArgument,
                         "PERCENTILE argument must be between 0 and 1");
    }
    double rank = 0.0;
    uint64_t lo_idx = 0;
    uint64_t hi_idx = 0;
    if (is_disc) {
      const double disc_pos =
          std::ceil(p * static_cast<double>(total_frame_count));
      hi_idx = disc_pos <= 1.0 ? 0
                               : std::min(static_cast<uint64_t>(disc_pos) - 1,
                                          total_frame_count - 1);
    } else {
      rank = p * static_cast<double>(total_frame_count - 1);
      lo_idx = static_cast<uint64_t>(std::floor(rank));
      hi_idx = static_cast<uint64_t>(std::ceil(rank));
    }
    Value lo_val;
    Value hi_val;
    std::optional<double> lo_parsed;
    std::optional<double> hi_parsed;
    const bool need_lo = !is_disc && (lo_idx >= effective_nulls);
    const bool need_hi = (hi_idx >= effective_nulls);
    if (need_lo || need_hi) {
      RETURN_IF_FAIL(sorter.Finish());
      const uint64_t lo_target = need_lo ? (lo_idx - effective_nulls) : 0;
      const uint64_t hi_target = need_hi ? (hi_idx - effective_nulls) : 0;
      const uint64_t stop_at = need_hi ? hi_target : lo_target;
      Row srow;
      for (uint64_t idx = 0; idx <= stop_at; ++idx) {
        ASSIGN_OR_RETURN(bool, got, sorter.NextRow(&srow));
        if (!got) {
          break;
        }
        auto capture = [&](bool cond, uint64_t target, Value* dst,
                           std::optional<double>* pdst) {
          if (cond && idx == target) {
            *dst = srow.values_[1];
            if (!srow.values_[2].IsNull()) {
              *pdst = srow.values_[2].value.double_value;
            }
          }
        };
        capture(need_lo, lo_target, &lo_val, &lo_parsed);
        capture(need_hi, hi_target, &hi_val, &hi_parsed);
      }
    }
    if (is_disc) {
      return SetConstant(std::move(hi_val));
    }
    if (lo_idx == hi_idx) {
      if (lo_val.IsNull()) {
        return SetConstant(Value());
      }
      if (lo_val.type == VT::kInt64 || lo_val.type == VT::kDouble ||
          lo_val.type == VT::kNumeric) {
        return SetConstant(Value(NumericValueOf(lo_val)));
      }
      return SetConstant(std::move(lo_val));
    }
    if (lo_val.IsNull() && hi_val.IsNull()) {
      return SetConstant(Value());
    }
    if (lo_val.IsNull()) {
      return SetConstant(Value(hi_parsed.value_or(NumericValueOf(hi_val))));
    }
    if (hi_val.IsNull()) {
      return SetConstant(Value(lo_parsed.value_or(NumericValueOf(lo_val))));
    }
    const double a = lo_parsed.value_or(NumericValueOf(lo_val));
    const double b = hi_parsed.value_or(NumericValueOf(hi_val));
    const double frac = rank - static_cast<double>(lo_idx);
    return SetConstant(Value((a * (1.0 - frac)) + (b * frac)));
  }

  Status InitApproxQuantiles() {
    if (call_.args.size() < 2) {
      return SetConstant(Value());
    }
    ExternalSorter::Options opts = MakeOocSorterOptions(
        store_, budget_bytes_, grant_,
        {OocSortKey{.column_index = 0, .ascending = true, .nulls_first = true}},
        std::nullopt, /*register_consumer_guard=*/false);
    opts.force_spill = false;
    ExternalSorter sorter(std::move(opts));
    Row first_row;
    uint64_t kept_count = 0;
    std::string elem_type = "INT64";
    bool have_elem_type = false;
    RETURN_IF_FAIL(ForEachQuantileInput(&first_row, [&](Value v) -> Status {
      if (!call_.respect_nulls && v.IsNull()) {
        return Status::kSuccess;
      }
      if (!have_elem_type && !v.IsNull()) {
        elem_type = ElementSqlTypeForWindowArray(v);
        have_elem_type = true;
      }
      RETURN_IF_FAIL(sorter.AddRow(Row({std::move(v)})));
      ++kept_count;
      return Status::kSuccess;
    }));
    if (kept_count == 0) {
      return SetConstant(Value());
    }
    ASSIGN_OR_RETURN(
        Value, n_value,
        EvalWindowExpr(call_.args[1], first_row, input_schema_, txn_));
    if (n_value.IsNull()) {
      return StatusError(SC::kInvalidArgument,
                         "Null number of quantiles is not supported");
    }
    int64_t num = -1;
    if (n_value.type == VT::kInt64) {
      num = n_value.value.int_value;
    } else if (n_value.type == VT::kDouble) {
      const double d = n_value.value.double_value;
      if (std::isnan(d) || d < 1.0 || d > 100000.0) {
        return StatusError(SC::kInvalidArgument, "Invalid number of quantiles");
      }
      num = static_cast<int64_t>(d);
    } else {
      return StatusError(SC::kInvalidArgument,
                         "APPROX_QUANTILES requires an integer count");
    }
    if (num <= 0 || num > 100000) {
      return StatusError(SC::kInvalidArgument, "Invalid number of quantiles");
    }
    RETURN_IF_FAIL(sorter.Finish());
    std::vector<uint64_t> targets;
    targets.reserve(static_cast<size_t>(num) + 1);
    for (int64_t i = 0; i <= num; ++i) {
      targets.push_back(
          static_cast<uint64_t>(static_cast<platform::Int128>(i) *
                                static_cast<platform::Int128>(kept_count - 1) /
                                static_cast<platform::Int128>(num)));
    }
    std::vector<Value> quantiles;
    quantiles.reserve(targets.size());
    size_t ti = 0;
    uint64_t pos = 0;
    Row sorted_row;
    while (ti < targets.size()) {
      ASSIGN_OR_RETURN(bool, got, sorter.NextRow(&sorted_row));
      if (!got) {
        break;
      }
      while (ti < targets.size() && targets[ti] == pos) {
        quantiles.push_back(sorted_row[0]);
        ++ti;
      }
      ++pos;
    }
    return SetConstant(Value::Array(std::move(quantiles), elem_type));
  }

  Status EvalDefaultOrNull(const Row& row, Value* val_out) const {
    if (call_.args.size() > 2) {
      ASSIGN_OR_RETURN(Value, defv,
                       EvalWindowExpr(call_.args[2], row, input_schema_, txn_));
      *val_out = std::move(defv);
    } else {
      *val_out = Value();
    }
    return Status::kSuccess;
  }

  Status StepLagLead(bool is_lead, const Row& cur_row, Value* val_out) {
    uint64_t off = lag_lead_offset_;
    if (lag_lead_dynamic_) {
      ASSIGN_OR_RETURN(
          Value, ov,
          EvalWindowExpr(call_.args[1], cur_row, input_schema_, txn_));
      ASSIGN_OR_RETURN(int64_t, off_signed,
                       ValidateLagLeadOffsetVal(ov, is_lead));
      off = static_cast<uint64_t>(off_signed);
    }
    if (off == 0) {
      ASSIGN_OR_RETURN(
          Value, v,
          EvalWindowExpr(call_.args[0], cur_row, input_schema_, txn_));
      *val_out = std::move(v);
      return Status::kSuccess;
    }
    const bool out_of_bounds =
        is_lead ? (off >= total_rows_ || k_ >= total_rows_ - off) : (off > k_);
    if (out_of_bounds) {
      return EvalDefaultOrNull(cur_row, val_out);
    }
    Row target;
    if (lag_lead_dynamic_) {
      RETURN_IF_FAIL(
          indexed_reader_->ReadAt(is_lead ? (k_ + off) : (k_ - off), &target));
    } else {
      ASSIGN_OR_RETURN(bool, ok, peer_reader_->Next(&target));
      if (!ok) {
        *val_out = Value();
        return Status::kSuccess;
      }
    }
    ASSIGN_OR_RETURN(
        Value, v, EvalWindowExpr(call_.args[0], target, input_schema_, txn_));
    *val_out = std::move(v);
    return Status::kSuccess;
  }

  void ResolveRowsFrame(bool* empty_out, uint64_t* lo_out,
                        uint64_t* hi_out) const noexcept {
    const int64_t raw_lo = SaturatingFrameIndex(k_, sliding_start_delta_);
    const int64_t raw_hi = SaturatingFrameIndex(k_, sliding_end_delta_);
    if (raw_hi < 0 || std::cmp_greater_equal(raw_lo, total_rows_) ||
        raw_lo > raw_hi) {
      *empty_out = true;
      return;
    }
    *empty_out = false;
    *lo_out = static_cast<uint64_t>(std::max<int64_t>(0, raw_lo));
    *hi_out =
        std::min<uint64_t>(static_cast<uint64_t>(raw_hi), total_rows_ - 1);
  }

  Status StepSlidingInvertible(uint64_t target_lo, uint64_t target_hi_excl,
                               Value* val_out) {
    RETURN_IF_FAIL(FastForwardSlidingInvertible(target_lo));
    // Evict leaving rows before adding the new frame's suffix.
    while (lo_pos_ < target_lo) {
      if ((lo_pos_ & 4095U) == 0) {
        RETURN_IF_FAIL(CheckOocCancel(nullptr));
      }
      Row r;
      ASSIGN_OR_RETURN(bool, lok, lo_reader_->Next(&r));
      if (!lok) {
        break;
      }
      RETURN_IF_FAIL(prefix_agg_->RemoveRow(r));
      ++lo_pos_;
    }
    while (hi_pos_ < target_hi_excl) {
      if ((hi_pos_ & 4095U) == 0) RETURN_IF_FAIL(CheckOocCancel(nullptr));
      Row r;
      ASSIGN_OR_RETURN(bool, rok, peer_reader_->Next(&r));
      if (!rok) {
        break;
      }
      RETURN_IF_FAIL(prefix_agg_->AddRow(r));
      ++hi_pos_;
    }
    ASSIGN_OR_RETURN(Value, result, prefix_agg_->Result());
    *val_out = std::move(result);
    return Status::kSuccess;
  }

  Status StepSlidingDeque(bool empty_frame, uint64_t target_lo,
                          uint64_t target_hi, uint64_t eff_lo, uint64_t eff_hi,
                          Value* val_out) {
    if (extrema_) {
      if (empty_frame) {
        *val_out = Value();
      } else {
        uint64_t first = k_, after = k_ + 1;
        if (call_.exclusion == WFE::kGroup || call_.exclusion == WFE::kTies) {
          if (peer_group_cursor_) {
            // Empty frames may have skipped one or more complete groups.
            while (k_ >= peer_stop_) {
              ASSIGN_OR_RETURN(uint64_t, count,
                               peer_group_cursor_->NextGroup(
                                   &peer_first_, nullptr, [](const Row&) {
                                     return CheckOocCancel(nullptr);
                                   }));
              if (!count || count > total_rows_ - peer_first_)
                return Status::kCorrupt;
              peer_stop_ = peer_first_ + count;
            }
            first = peer_first_;
            after = peer_stop_;
          } else {
            first = 0;
            after = total_rows_;
          }
        }
        ASSIGN_OR_RETURN(Value, value,
                         extrema_->Query(target_lo, target_hi + 1, first, after,
                                         k_, call_.exclusion));
        *val_out = std::move(value);
      }
      return Status::kSuccess;
    }
    const bool direct_streaming =
        call_.exclusion == WFE::kNone && !call_.distinct &&
        StreamingWindowAggState::SupportsStreaming(call_) &&
        !IsDynamicNthCall(call_);
    if (direct_streaming && !minmax_.has_value() &&
        (call_.function == "MIN" || call_.function == "MAX")) {
      minmax_.emplace(
          call_, input_schema_, txn_,
          std::max<size_t>(kMinWindowMemBudget, budget_bytes_ / 2),
          deque_grant_cache_.has_value() ? &*deque_grant_cache_ : nullptr);
    }
    const uint64_t keep_lo = direct_streaming ? eff_lo : std::min(k_, eff_lo);
    const uint64_t keep_hi = direct_streaming ? eff_hi : std::max(k_, eff_hi);
    RETURN_IF_FAIL(PrepareSlidingDequeWindow(keep_lo, keep_hi));
    if (empty_frame) {
      *val_out = EmptyWindowAggValue(call_.function);
      return Status::kSuccess;
    }
    if (!direct_streaming) {
      return EvalDequeFallbackFrame(target_lo, target_hi, val_out);
    }
    if (minmax_.has_value()) {
      return EvalMinMaxWindow(target_lo, target_hi, val_out);
    }
    ASSIGN_OR_RETURN(bool, positional,
                     TryPositionalValue(target_lo, target_hi, val_out));
    if (positional) {
      return Status::kSuccess;
    }
    const bool early_exit_ok =
        (call_.args.empty() ||
         (call_.args[0] != nullptr &&
          call_.args[0]->Type() == TypeTag::kColumnValue)) &&
        (call_.where_filter == nullptr ||
         call_.where_filter->Type() == TypeTag::kColumnValue);
    if (rebuild_agg_ == nullptr) {
      rebuild_agg_ =
          std::make_unique<StreamingWindowAggState>(call_, input_schema_, txn_);
      RETURN_IF_FAIL(rebuild_agg_->InitNthConstant());
    } else {
      rebuild_agg_->Reset();
    }
    StreamingWindowAggState& st = *rebuild_agg_;
    size_t frame_iter = 0;
    for (uint64_t idx = target_lo; idx <= target_hi; ++idx) {
      if ((frame_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(CheckOocCancel(nullptr));
      }
      const auto d = static_cast<size_t>(idx - deque_lo_);
      if (d < window_deque_.size()) {
        RETURN_IF_FAIL(st.AddRow(window_deque_[d]));
        if (early_exit_ok && st.Done()) {
          break;
        }
      }
    }
    ASSIGN_OR_RETURN(Value, result, st.Result());
    *val_out = std::move(result);
    return Status::kSuccess;
  }

  Status StepDynamicNth(const Row& cur_row, Value* val_out) {
    ASSIGN_OR_RETURN(
        Value, nth_val,
        EvalWindowExpr(call_.args[1], cur_row, input_schema_, txn_));
    ASSIGN_OR_RETURN(
        int64_t, nth_signed,
        ValidateIntOffsetValue(
            nth_val, "The N value for the NthValue function must not be NULL",
            "The N value for the NthValue function must be an integer",
            "The N value for the NthValue function must be positive",
            /*disallow_zero=*/true));
    const auto nth = static_cast<uint64_t>(nth_signed);
    bool empty_frame = false;
    uint64_t lo = 0;
    uint64_t hi = 0;
    if (dynamic_nth_use_range_) {
      RETURN_IF_FAIL(
          ResolveRangeOrGroupsFrame(k_, cur_row, &empty_frame, &lo, &hi));
    } else {
      ResolveRowsFrame(&empty_frame, &lo, &hi);
    }
    if (empty_frame) {
      *val_out = Value();
      return Status::kSuccess;
    }
    if (!call_.ignore_nulls && call_.where_filter == nullptr &&
        call_.exclusion == WFE::kNone) {
      if (nth - 1 <= hi - lo) {
        Row src;
        RETURN_IF_FAIL(indexed_reader_->ReadAt(lo + (nth - 1), &src));
        ASSIGN_OR_RETURN(
            Value, v, EvalWindowExpr(call_.args[0], src, input_schema_, txn_));
        *val_out = std::move(v);
      } else {
        *val_out = Value();
      }
      return Status::kSuccess;
    }
    uint64_t seen = 0;
    Value result;
    const std::vector<Value> cur_order_keys =
        call_.order_by.empty() ? std::vector<Value>{}
                               : ExtractKeys(cur_row, order_slots_);
    for (uint64_t p = lo; p <= hi; ++p) {
      Row cand;
      RETURN_IF_FAIL(indexed_reader_->ReadAt(p, &cand));
      if (call_.exclusion != WFE::kNone) {
        bool excluded = false;
        if (call_.exclusion == WFE::kCurrentRow) {
          excluded = (p == k_);
        } else {
          const bool peer = call_.order_by.empty() ||
                            SamePartitionTuple(cur_order_keys,
                                               ExtractKeys(cand, order_slots_));
          excluded =
              (call_.exclusion == WFE::kGroup) ? peer : (peer && p != k_);
        }
        if (excluded) {
          continue;
        }
      }
      ASSIGN_OR_RETURN(bool, keep,
                       PassesWindowWhereFilter(call_.where_filter, cand,
                                               input_schema_, txn_));
      if (!keep) {
        continue;
      }
      ASSIGN_OR_RETURN(
          Value, cv, EvalWindowExpr(call_.args[0], cand, input_schema_, txn_));
      if (call_.ignore_nulls && cv.IsNull()) {
        continue;
      }
      if (++seen == nth) {
        result = std::move(cv);
        break;
      }
    }
    *val_out = std::move(result);
    return Status::kSuccess;
  }

  template <typename Emit>
  Status ForEachQuantileInput(Row* first_row, Emit emit) {
    std::unique_ptr<ExternalSorter> distinct;
    if (call_.distinct) {
      distinct = std::make_unique<ExternalSorter>(MakeOocSorterOptions(
          store_, budget_bytes_, grant_,
          {
              OocSortKey{
                  .column_index = 0, .ascending = true, .nulls_first = true},
              OocSortKey{
                  .column_index = 1, .ascending = true, .nulls_first = true},
          },
          std::nullopt, /*register_consumer_guard=*/false));
    }
    bool first = true;
    int64_t seq = 0;
    RETURN_IF_FAIL(ScanAllRows([&](const Row& r) -> Status {
      if ((seq & 4095) == 0) {
        RETURN_IF_FAIL(CheckOocCancel(nullptr));
      }
      if (first) {
        *first_row = r;
        first = false;
      }
      ASSIGN_OR_RETURN(
          bool, keep,
          PassesWindowWhereFilter(call_.where_filter, r, input_schema_, txn_));
      if (!keep) {
        return Status::kSuccess;
      }
      ASSIGN_OR_RETURN(Value, val,
                       EvalWindowExpr(call_.args[0], r, input_schema_, txn_));
      if (!distinct) {
        return emit(std::move(val));
      }
      Value canon = relational_detail::CanonicalDistinctValue(val);
      return distinct->AddRow(
          Row({std::move(canon), Value(seq++), std::move(val)}));
    }));
    if (!distinct) {
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(distinct->Finish());
    return DedupSortedByCanon(distinct.get(),
                              [&](Row&& sr) { return emit(std::move(sr[2])); });
  }

  template <typename Emit>
  static Status DedupSortedByCanon(ExternalSorter* sorter, Emit&& emit) {
    bool have_prev = false;
    Value prev;
    Row sr;
    while (true) {
      ASSIGN_OR_RETURN(bool, got, sorter->NextRow(&sr));
      if (!got) {
        return Status::kSuccess;
      }
      if (!have_prev || !relational_detail::DistinctValueEqual{}(prev, sr[0])) {
        prev = sr[0];
        have_prev = true;
        RETURN_IF_FAIL(emit(std::move(sr)));
      }
    }
  }

  enum class Mode : uint8_t {
    kConstantValue,
    kRowNumber,
    kRankLike,
    kCumeDist,
    kNtile,
    kLag,
    kLead,
    kPrefixRowsCurrent,
    kPrefixRowsPreceding,
    kPrefixRowsFollowing,
    kPrefixRangePeer,
    kSuffixInvertibleRows,
    kSuffixMaterialized,
    kSlidingInvertibleRows,
    kSlidingDequeRows,
    kSlidingInvertibleRange,
    kSlidingDequeRange,
    kDynamicNthRange,
  };

  SpillStore* store_;
  SpillSegmentId seg_id_;
  uint64_t total_rows_{0};
  const WindowFunctionCallExpression& call_;
  const Schema& input_schema_;
  std::span<const slot_t> order_slots_;
  TransactionContext* txn_{nullptr};
  size_t budget_bytes_{0};
  QueryMemoryGrant* grant_{nullptr};
  std::optional<QueryMemoryGrant::LocalBatchCache> deque_grant_cache_;

  Mode mode_{Mode::kConstantValue};
  bool can_subtract_{false};
  Value const_val_;
  uint64_t k_{0};

  SegmentRowReader cur_reader_;
  std::unique_ptr<SegmentRowReader> peer_reader_;
  std::unique_ptr<SegmentRowReader> lo_reader_;
  std::unique_ptr<SegmentIndexedReader> indexed_reader_;
  Status ResolveRangeOrGroupsFrame(uint64_t k, const Row& row, bool* empty_out,
                                   uint64_t* lo_out, uint64_t* hi_out) {
    if (groups_scanner_ != nullptr) {
      return groups_scanner_->ResolveForRow(k, empty_out, lo_out, hi_out);
    }
    return range_scanner_->ResolveForRow(k, row, empty_out, lo_out, hi_out);
  }

  [[nodiscard]] std::optional<uint64_t> RangeOrGroupsRestartFloor(
      uint64_t k) const {
    if (groups_scanner_ != nullptr) {
      return std::nullopt;
    }
    return range_scanner_->RestartFloor(k);
  }

  std::unique_ptr<RangeFrameScanner> range_scanner_;
  std::unique_ptr<GroupsFrameScanner> groups_scanner_;
  bool lag_lead_dynamic_{false};
  bool dynamic_nth_use_range_{false};

  // Ranking state:
  bool has_prev_keys_{false};
  std::vector<Value> prev_keys_;
  uint64_t peer_rank_{0};
  int64_t dense_rank_{0};

  // Lookahead peer group state (CUME_DIST & prefix RANGE):
  std::unique_ptr<PeerGroupCursor> peer_group_cursor_;
  uint64_t peer_first_{0}, peer_stop_{0};
  Value group_cached_val_;

  // NTILE state:
  std::optional<Row> buffered_first_row_;
  uint64_t ntile_base_{0};
  uint64_t ntile_extra_{0};
  int64_t ntile_bucket_{0};
  uint64_t ntile_left_in_bucket_{0};

  // LAG / LEAD / Prefix / Sliding bounds:
  uint64_t lag_lead_offset_{1};
  std::unique_ptr<StreamingWindowAggState> prefix_agg_;
  std::unique_ptr<CollectionWindowAggState> prefix_collection_agg_;
  bool has_suffix_results_seg_{false};
  SpillSegmentId suffix_results_seg_{};
  std::unique_ptr<SegmentIndexedReader> suffix_results_reader_;
  // Sliding deque modes rebuild the frame aggregate for the handful of
  // functions without an O(1) sliding path. Reuse one accumulator (Reset()
  // between frames) instead of reconstructing it for every output row.
  std::unique_ptr<StreamingWindowAggState> rebuild_agg_;
  uint64_t hi_pos_{0};
  uint64_t lo_pos_{0};
  int64_t sliding_start_delta_{0};
  int64_t sliding_end_delta_{0};

  std::deque<Row> window_deque_;
  BoundedGrantTracker deque_tracker_;
  uint64_t deque_lo_{0};
  uint64_t deque_hi_loaded_{0};
  std::vector<Row> slice_rows_;
  size_t slice_head_{0};
  BoundedGrantTracker slice_tracker_;
  uint64_t slice_rows_lo_{0};
  uint64_t slice_rows_hi_{0};
  bool slice_rows_valid_{false};

  // O(1)-amortized sliding accumulators for the deque modes: a monotone
  // MIN/MAX queue, and a lazily-resolved NTH_VALUE static target for the
  // direct positional evaluation path.
  std::unique_ptr<SpilledExtrema> extrema_;
  std::optional<SlidingMinMax> minmax_;
  uint64_t minmax_hi_pushed_{0};
  std::optional<size_t> positional_nth_;
  Status fatal_error_{Status::kSuccess};

  Status AddPrefixRow(const Row& row) {
    if (prefix_collection_agg_ != nullptr) {
      return prefix_collection_agg_->AddRow(row);
    }
    return prefix_agg_->AddRow(row);
  }

  [[nodiscard]] StatusOr<Value> PrefixResult() const {
    if (prefix_collection_agg_ != nullptr) {
      return prefix_collection_agg_->Result();
    }
    return prefix_agg_->Result();
  }

  StatusOr<Value> EvalWholePartitionCollectionAgg() {
    if (call_.args.empty() || call_.args[0] == nullptr) {
      return Value();
    }
    const bool is_string_agg = (call_.function == "STRING_AGG");
    const bool has_delim_arg =
        is_string_agg && call_.args.size() > 1 && call_.args[1] != nullptr;
    const bool has_order = !call_.inner_order_by.empty();
    const bool has_limit = call_.inner_limit.has_value();
    const size_t limit = call_.inner_limit.value_or(0);

    if ((!call_.distinct && !has_order) ||
        (has_limit && (!call_.distinct || !has_order))) {
      CollectionWindowAggState agg(call_, input_schema_, txn_, budget_bytes_,
                                   grant_, /*reverse_order=*/false);
      RETURN_IF_FAIL(ScanAllRows([&](const Row& r) { return agg.AddRow(r); }));
      return agg.Result();
    }

    std::optional<QueryMemoryGrant::LocalBatchCache> out_cache;
    if (grant_ != nullptr) {
      out_cache.emplace(grant_, ComputeOocGrantRefillBytes(budget_bytes_));
    }
    BoundedGrantTracker out_tracker{
        .max_bytes = budget_bytes_,
        .cache = out_cache.has_value() ? &*out_cache : nullptr,
        .err_code = SC::kTooBigData,
        .oom_msg =
            is_string_agg
                ? "STRING_AGG window result exceeds operator memory budget"
                : "ARRAY_AGG window result exceeds operator memory budget",
    };

    auto make_inner_order_keys = [&](size_t first_key_col, size_t seq_col) {
      std::vector<OocSortKey> keys;
      keys.reserve(call_.inner_order_by.size() + 1);
      for (size_t i = 0; i < call_.inner_order_by.size(); ++i) {
        const WindowOrderTerm& term = call_.inner_order_by[i];
        keys.push_back(
            OocSortKey{.column_index = static_cast<slot_t>(first_key_col + i),
                       .ascending = term.ascending,
                       .nulls_first = term.nulls_first,
                       .collation = CollationOfExpression(term.expression)});
      }
      keys.push_back(OocSortKey{.column_index = static_cast<slot_t>(seq_col),
                                .ascending = true,
                                .nulls_first = true,
                                .collation = Collation::kNone});
      return keys;
    };
    const auto canon_seq_keys = [] {
      return std::vector<OocSortKey>{OocSortKey{.column_index = 0,
                                                .ascending = true,
                                                .nulls_first = true,
                                                .collation = Collation::kNone,
                                                .ignore_collation_tags = true},
                                     OocSortKey{.column_index = 1,
                                                .ascending = true,
                                                .nulls_first = true,
                                                .collation = Collation::kNone}};
    };
    auto append_order_keys = [&](const Row& r,
                                 std::vector<Value>* dst) -> Status {
      for (const WindowOrderTerm& term : call_.inner_order_by) {
        ASSIGN_OR_RETURN(
            Value, k, EvalWindowExpr(term.expression, r, input_schema_, txn_));
        dst->push_back(
            ApplyKeyCollation(k, CollationOfExpression(term.expression)));
      }
      return Status::kSuccess;
    };
    auto scan_filtered = [&](auto&& on_item) -> Status {
      return ScanAllRows([&](const Row& r) -> Status {
        ASSIGN_OR_RETURN(bool, keep,
                         PassesWindowWhereFilter(call_.where_filter, r,
                                                 input_schema_, txn_));
        if (!keep) {
          return Status::kSuccess;
        }
        ASSIGN_OR_RETURN(Value, val,
                         EvalWindowExpr(call_.args[0], r, input_schema_, txn_));
        Value delim;
        if (has_delim_arg) {
          ASSIGN_OR_RETURN(
              Value, d, EvalWindowExpr(call_.args[1], r, input_schema_, txn_));
          delim = std::move(d);
        }
        return on_item(r, std::move(val), std::move(delim));
      });
    };

    if (is_string_agg) {
      bool have_delim = false;
      std::string resolved_delim = ",";
      auto capture_delim = [&](const Value& delim) -> Status {
        if (have_delim) {
          return Status::kSuccess;
        }
        have_delim = true;
        return ValidateStringAggDelimiter(delim, has_delim_arg,
                                          &resolved_delim);
      };
      auto append_str = [&](const Value& v, std::string* out,
                            size_t* count) -> Status {
        return AppendStringAggPiece(
            v, resolved_delim,
            [&](size_t bytes) { return out_tracker.Reserve(bytes); }, out,
            count);
      };
      auto drain_dedup_restore_string =
          [&](ExternalSorter* canon_sorter) -> StatusOr<Value> {
        ExternalSorter restored = MakeSorter({OocSortKey{
            .column_index = 0, .ascending = true, .nulls_first = true}});
        RETURN_IF_FAIL(DedupSortedByCanon(canon_sorter, [&](Row&& sr) {
          return restored.AddRow(Row({std::move(sr[1]), std::move(sr[2])}));
        }));
        RETURN_IF_FAIL(restored.Finish());
        std::string out;
        size_t count = 0;
        Row sr;
        while (true) {
          ASSIGN_OR_RETURN(bool, got, restored.NextRow(&sr));
          if (!got) {
            break;
          }
          RETURN_IF_FAIL(append_str(sr[1], &out, &count));
        }
        return count == 0 ? Value() : Value(std::move(out));
      };

      int64_t seq = 0;
      if (!has_order) {
        ExternalSorter sorter1 = MakeSorter(canon_seq_keys());
        RETURN_IF_FAIL(scan_filtered(
            [&](const Row& /*r*/, Value val, const Value& delim) -> Status {
              RETURN_IF_FAIL(capture_delim(delim));
              const int64_t cur_seq = seq++;
              if (val.IsNull()) {
                return Status::kSuccess;
              }
              Value canon = relational_detail::CanonicalDistinctValue(val);
              return sorter1.AddRow(
                  Row({std::move(canon), Value(cur_seq), std::move(val)}));
            }));
        RETURN_IF_FAIL(sorter1.Finish());
        return drain_dedup_restore_string(&sorter1);
      }

      ExternalSorter sorter1 = MakeSorter(make_inner_order_keys(3, 2));
      RETURN_IF_FAIL(
          scan_filtered([&](const Row& r, Value val, Value delim) -> Status {
            std::vector<Value> row_vals;
            row_vals.reserve(3 + call_.inner_order_by.size());
            row_vals.push_back(std::move(val));
            row_vals.push_back(std::move(delim));
            row_vals.emplace_back(seq++);
            RETURN_IF_FAIL(append_order_keys(r, &row_vals));
            return sorter1.AddRow(Row(std::move(row_vals)));
          }));
      RETURN_IF_FAIL(sorter1.Finish());
      if (has_limit && limit == 0) {
        return Value();
      }
      if (!call_.distinct || has_limit) {
        std::string out;
        size_t count = 0;
        relational_detail::DistinctValueSet seen;
        Row sr;
        while (true) {
          ASSIGN_OR_RETURN(bool, got, sorter1.NextRow(&sr));
          if (!got) {
            break;
          }
          RETURN_IF_FAIL(capture_delim(sr[1]));
          if (sr[0].IsNull()) {
            continue;
          }
          if (call_.distinct) {
            Value canon = relational_detail::CanonicalDistinctValue(sr[0]);
            if (seen.contains(canon)) {
              continue;
            }
            RETURN_IF_FAIL(
                out_tracker.Reserve(EstimateValueMemoryBytes(canon)));
            seen.insert(std::move(canon));
          }
          RETURN_IF_FAIL(append_str(sr[0], &out, &count));
          if (has_limit && count >= limit) {
            break;
          }
        }
        return count == 0 ? Value() : Value(std::move(out));
      }
      ExternalSorter sorter2 = MakeSorter(canon_seq_keys());
      int64_t order_rank = 0;
      Row sr;
      while (true) {
        ASSIGN_OR_RETURN(bool, got, sorter1.NextRow(&sr));
        if (!got) {
          break;
        }
        RETURN_IF_FAIL(capture_delim(sr[1]));
        if (!sr[0].IsNull()) {
          Value canon = relational_detail::CanonicalDistinctValue(sr[0]);
          RETURN_IF_FAIL(sorter2.AddRow(
              Row({std::move(canon), Value(order_rank++), std::move(sr[0])})));
        }
      }
      RETURN_IF_FAIL(sorter2.Finish());
      return drain_dedup_restore_string(&sorter2);
    }

    auto drain_array_sorter = [&](ExternalSorter* sorter) -> StatusOr<Value> {
      std::vector<Value> elems;
      Row sr;
      while (true) {
        ASSIGN_OR_RETURN(bool, got, sorter->NextRow(&sr));
        if (!got) {
          break;
        }
        RETURN_IF_FAIL(out_tracker.Reserve(ArrayPushGrowthBytes(elems, sr[0])));
        elems.push_back(std::move(sr[0]));
      }
      if (elems.empty()) {
        return Value();
      }
      std::string elem_type =
          InferWindowArrayElementType(call_, input_schema_, elems);
      return Value::Array(std::move(elems), std::move(elem_type));
    };

    const bool distinct = call_.distinct;
    ExternalSorter sorter1 =
        MakeSorter(distinct ? canon_seq_keys() : make_inner_order_keys(2, 1));
    int64_t seq = 0;
    RETURN_IF_FAIL(scan_filtered(
        [&](const Row& r, Value val, const Value& /*delim*/) -> Status {
          if (call_.ignore_nulls && val.IsNull()) {
            return Status::kSuccess;
          }
          std::vector<Value> row_vals;
          row_vals.reserve((distinct ? 3 : 2) + call_.inner_order_by.size());
          if (distinct) {
            row_vals.push_back(relational_detail::CanonicalDistinctValue(val));
            row_vals.emplace_back(seq++);
            row_vals.push_back(std::move(val));
          } else {
            row_vals.push_back(std::move(val));
            row_vals.emplace_back(seq++);
          }
          RETURN_IF_FAIL(append_order_keys(r, &row_vals));
          return sorter1.AddRow(Row(std::move(row_vals)));
        }));
    RETURN_IF_FAIL(sorter1.Finish());
    if (!distinct) {
      return drain_array_sorter(&sorter1);
    }
    if (has_limit && limit == 0) {
      return Value();
    }
    ExternalSorter sorter2 =
        MakeSorter(make_inner_order_keys(2, 1), call_.inner_limit);
    RETURN_IF_FAIL(DedupSortedByCanon(&sorter1, [&](Row&& sr) {
      std::vector<Value> out_vals;
      out_vals.reserve(2 + call_.inner_order_by.size());
      out_vals.push_back(std::move(sr[2]));
      out_vals.push_back(std::move(sr[1]));
      for (size_t i = 0; i < call_.inner_order_by.size(); ++i) {
        out_vals.push_back(std::move(sr[3 + i]));
      }
      return sorter2.AddRow(Row(std::move(out_vals)));
    }));
    RETURN_IF_FAIL(sorter2.Finish());
    return drain_array_sorter(&sorter2);
  }

  Status RunSuffixCollectionAgg(bool range_peer, int64_t start_delta) {
    SegmentIndexedReader reader(store_, seg_id_, ReaderBufBytes());
    RETURN_IF_FAIL(reader.Open());
    CollectionWindowAggState agg(call_, input_schema_, txn_, budget_bytes_,
                                 grant_, /*reverse_order=*/true);
    SegmentRowWriter writer(
        store_, std::min(kWindowBlockTargetBytes, ReaderBufBytes()), grant_);
    bool committed = false;
    const ScopeExit abort_guard([&] {
      if (!committed) {
        writer.Abort();
      }
    });
    Row row;
    if (!range_peer) {
      uint64_t added_lo = total_rows_;
      for (uint64_t rev = 0; rev < total_rows_; ++rev) {
        const uint64_t k = total_rows_ - 1 - rev;
        const int64_t lo_signed = SaturatingFrameIndex(k, start_delta);
        const uint64_t lo =
            lo_signed <= 0 ? uint64_t{0}
                           : std::min<uint64_t>(
                                 static_cast<uint64_t>(lo_signed), total_rows_);
        while (added_lo > lo) {
          --added_lo;
          RETURN_IF_FAIL(reader.ReadAt(added_lo, &row));
          RETURN_IF_FAIL(agg.AddRowWithSeq(row, added_lo));
        }
        Value v;
        if (lo < total_rows_) {
          ASSIGN_OR_RETURN(Value, res, agg.Result());
          v = std::move(res);
        }
        RETURN_IF_FAIL(writer.Append(Row({std::move(v)})));
      }
    } else {
      uint64_t idx = total_rows_;
      while (idx > 0) {
        --idx;
        RETURN_IF_FAIL(reader.ReadAt(idx, &row));
        const std::vector<Value> group_keys = ExtractKeys(row, order_slots_);
        RETURN_IF_FAIL(agg.AddRowWithSeq(row, idx));
        uint64_t group_count = 1;
        while (idx > 0) {
          Row prev_row;
          RETURN_IF_FAIL(reader.ReadAt(idx - 1, &prev_row));
          if (!SamePartitionTuple(group_keys,
                                  ExtractKeys(prev_row, order_slots_))) {
            break;
          }
          --idx;
          RETURN_IF_FAIL(agg.AddRowWithSeq(prev_row, idx));
          ++group_count;
        }
        ASSIGN_OR_RETURN(Value, group_val, agg.Result());
        for (uint64_t g = 0; g < group_count; ++g) {
          RETURN_IF_FAIL(writer.Append(Row({group_val})));
        }
      }
    }
    ASSIGN_OR_RETURN(SpillSegmentId, seg, writer.Finish());
    committed = true;
    suffix_results_seg_ = seg;
    has_suffix_results_seg_ = true;
    suffix_results_reader_ = std::make_unique<SegmentIndexedReader>(
        store_, suffix_results_seg_, ReaderBufBytes());
    return suffix_results_reader_->Open();
  }

  static Status AdvanceReaderTo(SegmentRowReader* reader, uint64_t* pos,
                                uint64_t target, bool check_timeout = false) {
    Row skip;
    while (*pos < target) {
      if (check_timeout && (*pos & 4095U) == 0) {
        RETURN_IF_FAIL(CheckOocCancel(nullptr));
      }
      ASSIGN_OR_RETURN(bool, ok, reader->Next(&skip));
      if (!ok) {
        break;
      }
      ++(*pos);
    }
    return Status::kSuccess;
  }

  Status FastForwardSlidingInvertible(uint64_t target_lo) {
    if (target_lo < hi_pos_) {
      return Status::kSuccess;
    }
    prefix_agg_->Reset();
    RETURN_IF_FAIL(AdvanceReaderTo(lo_reader_.get(), &lo_pos_, target_lo));
    return AdvanceReaderTo(peer_reader_.get(), &hi_pos_, target_lo);
  }

  void ClearSliceRows() noexcept {
    std::vector<Row>().swap(slice_rows_);
    slice_tracker_.ReleaseAll();
    slice_head_ = 0;
    slice_rows_lo_ = 0;
    slice_rows_hi_ = 0;
    slice_rows_valid_ = false;
  }

  void TrimSliceFront(size_t drop_front) noexcept {
    if (!slice_rows_valid_ || drop_front == 0) {
      return;
    }
    const size_t avail = slice_rows_.size() - slice_head_;
    if (drop_front >= avail) {
      ClearSliceRows();
      return;
    }
    size_t freed = 0;
    for (size_t i = 0; i < drop_front; ++i) {
      Row& slot = slice_rows_[slice_head_ + i];
      freed += EstimateRowMemoryBytes(slot);
      slot = Row();
    }
    slice_tracker_.Release(freed);
    slice_head_ += drop_front;
    slice_rows_lo_ += drop_front;
    if (slice_head_ >= std::max<size_t>(64, slice_rows_.size() / 2)) {
      slice_rows_.erase(
          slice_rows_.begin(),
          slice_rows_.begin() + static_cast<std::ptrdiff_t>(slice_head_));
      slice_head_ = 0;
    }
  }

  void TruncateSliceBack(size_t new_len) noexcept {
    const size_t cur_len = slice_rows_.size() - slice_head_;
    if (new_len >= cur_len) {
      return;
    }
    size_t freed = 0;
    for (size_t i = slice_head_ + new_len; i < slice_rows_.size(); ++i) {
      freed += EstimateRowMemoryBytes(slice_rows_[i]);
    }
    slice_rows_.resize(slice_head_ + new_len);
    slice_tracker_.Release(freed);
  }

  Status PrepareSlidingDequeWindow(uint64_t keep_lo, uint64_t keep_hi) {
    while (deque_lo_ < keep_lo && !window_deque_.empty()) {
      deque_tracker_.Release(EstimateRowMemoryBytes(window_deque_.front()));
      window_deque_.pop_front();
      ++deque_lo_;
    }
    if (deque_lo_ < keep_lo) {
      RETURN_IF_FAIL(AdvanceReaderTo(peer_reader_.get(), &deque_hi_loaded_,
                                     keep_lo, /*check_timeout=*/true));
      deque_lo_ = keep_lo;
    }
    if (slice_rows_valid_) {
      if (slice_rows_hi_ < deque_lo_) {
        ClearSliceRows();
      } else if (slice_rows_lo_ < deque_lo_) {
        TrimSliceFront(static_cast<size_t>(deque_lo_ - slice_rows_lo_));
      }
    }
    minmax_hi_pushed_ = std::max(minmax_hi_pushed_, deque_lo_);
    size_t load_iter = 0;
    while (deque_hi_loaded_ <= keep_hi) {
      if ((load_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(CheckOocCancel(nullptr));
      }
      Row r;
      ASSIGN_OR_RETURN(bool, rok, peer_reader_->Next(&r));
      if (!rok) {
        break;
      }
      const size_t rb = EstimateRowMemoryBytes(r);
      RETURN_IF_FAIL(deque_tracker_.PushBack(&window_deque_, std::move(r), rb));
      ++deque_hi_loaded_;
    }
    return Status::kSuccess;
  }

  Status EvalMinMaxWindow(uint64_t target_lo, uint64_t target_hi,
                          Value* val_out) {
    if (!minmax_.has_value()) {
      return StatusError(SC::kRuntimeError,
                         "minmax window state uninitialized");
    }
    minmax_hi_pushed_ = std::max(minmax_hi_pushed_, target_lo);
    while (minmax_hi_pushed_ <= target_hi &&
           minmax_hi_pushed_ < deque_hi_loaded_) {
      const auto d = static_cast<size_t>(minmax_hi_pushed_ - deque_lo_);
      if (d < window_deque_.size()) {
        RETURN_IF_FAIL(minmax_->Push(minmax_hi_pushed_, window_deque_[d]));
      }
      ++minmax_hi_pushed_;
    }
    minmax_->ExpireBefore(target_lo);
    *val_out = minmax_->Result();
    return Status::kSuccess;
  }

  Status EvalDequeFallbackFrame(uint64_t target_lo, uint64_t target_hi,
                                Value* val_out) {
    if (k_ < deque_lo_ || k_ - deque_lo_ >= window_deque_.size() ||
        deque_hi_loaded_ == 0 || target_hi < target_lo) {
      ClearSliceRows();
      *val_out = EmptyWindowAggValue(call_.function);
      return Status::kSuccess;
    }
    const uint64_t max_loaded = deque_hi_loaded_ - 1;
    const uint64_t eff_target_hi = std::min(target_hi, max_loaded);
    const uint64_t slice_lo = std::max(deque_lo_, std::min(k_, target_lo));
    const uint64_t slice_hi = std::min(max_loaded, std::max(k_, eff_target_hi));
    if (slice_hi < slice_lo || target_lo > eff_target_hi) {
      ClearSliceRows();
      *val_out = EmptyWindowAggValue(call_.function);
      return Status::kSuccess;
    }
    const auto new_len = static_cast<size_t>(slice_hi - slice_lo + 1);
    auto reserve_slice = [&](size_t needed_total) -> Status {
      if (needed_total <= slice_rows_.capacity()) {
        return Status::kSuccess;
      }
      return RunAllocSafe([&]() -> Status {
        ReserveGeometric(slice_rows_, needed_total - slice_rows_.size());
        return Status::kSuccess;
      });
    };
    auto append_slice_range = [&](uint64_t start, uint64_t end,
                                  bool update_hi) -> Status {
      size_t slice_iter = 0;
      for (uint64_t idx = start; idx <= end; ++idx) {
        if ((slice_iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(CheckOocCancel(nullptr));
        }
        const Row& src = window_deque_[static_cast<size_t>(idx - deque_lo_)];
        RETURN_IF_FAIL(slice_tracker_.PushBack(&slice_rows_, src,
                                               EstimateRowMemoryBytes(src)));
        if (update_hi) {
          slice_rows_hi_ = idx;
        }
      }
      return Status::kSuccess;
    };
    if (slice_rows_valid_ && slice_lo >= slice_rows_lo_ &&
        slice_lo <= slice_rows_hi_) {
      if (slice_lo > slice_rows_lo_) {
        TrimSliceFront(static_cast<size_t>(slice_lo - slice_rows_lo_));
      }
      if (slice_hi < slice_rows_hi_) {
        TruncateSliceBack(new_len);
        slice_rows_hi_ = slice_hi;
        RETURN_IF_FAIL(CheckOocCancel(nullptr));
      } else if (slice_hi > slice_rows_hi_) {
        RETURN_IF_FAIL(reserve_slice(slice_head_ + new_len));
        RETURN_IF_FAIL(append_slice_range(slice_rows_hi_ + 1, slice_hi, true));
      } else {
        RETURN_IF_FAIL(CheckOocCancel(nullptr));
      }
    } else {
      ClearSliceRows();
      RETURN_IF_FAIL(reserve_slice(new_len));
      RETURN_IF_FAIL(append_slice_range(slice_lo, slice_hi, false));
      slice_rows_lo_ = slice_lo;
      slice_rows_hi_ = slice_hi;
      slice_rows_valid_ = true;
    }
    if ((call_.exclusion == WFE::kGroup || call_.exclusion == WFE::kTies) &&
        slice_head_ > 0) {
      slice_rows_.erase(
          slice_rows_.begin(),
          slice_rows_.begin() + static_cast<std::ptrdiff_t>(slice_head_));
      slice_head_ = 0;
    }
    ASSIGN_OR_RETURN(
        Value, res,
        relational_detail::ComputeWindowSingleRowFrame(
            *txn_, call_, slice_rows_, input_schema_,
            slice_head_ + static_cast<size_t>(target_lo - slice_lo),
            slice_head_ + static_cast<size_t>(eff_target_hi - slice_lo),
            slice_head_ + static_cast<size_t>(k_ - slice_lo)));
    *val_out = std::move(res);
    return Status::kSuccess;
  }

  // Evaluates FIRST_VALUE / LAST_VALUE / NTH_VALUE directly at the frame
  // position when no FILTER / IGNORE NULLS / DISTINCT forces a full scan.
  // Returns false when the function needs the generic per-frame rebuild.
  StatusOr<bool> TryPositionalValue(uint64_t lo, uint64_t hi, Value* out) {
    const std::string& fn = call_.function;
    // Only a bare column argument is eligible: the generic path evaluates the
    // argument on every frame row, so a fallible expression must keep running
    // to preserve its error surface. A column reference either fails for all
    // rows (schema lookup) or none.
    if (call_.where_filter != nullptr || call_.ignore_nulls || call_.distinct ||
        call_.args.empty() || call_.args[0] == nullptr ||
        call_.args[0]->Type() != TypeTag::kColumnValue) {
      return false;
    }
    uint64_t pos = 0;
    if (fn == "FIRST_VALUE") {
      pos = lo;
    } else if (fn == "LAST_VALUE") {
      pos = hi;
    } else if (fn == "NTH_VALUE") {
      if (!positional_nth_.has_value()) {
        StreamingWindowAggState st(call_, input_schema_, txn_);
        RETURN_IF_FAIL(st.InitNthConstant());
        positional_nth_ = st.NthTarget();
      }
      if (*positional_nth_ > hi - lo + 1) {
        *out = Value();
        return true;
      }
      pos = lo + *positional_nth_ - 1;
    } else {
      return false;
    }
    if (pos < deque_lo_ || pos - deque_lo_ >= window_deque_.size()) {
      // Frame position fell outside the retained slice: leave it to the
      // generic rebuild rather than guessing.
      return false;
    }
    ASSIGN_OR_RETURN(
        Value, v,
        EvalWindowExpr(call_.args[0], window_deque_[pos - deque_lo_],
                       input_schema_, txn_));
    *out = std::move(v);
    return true;
  }
};

// Write the base row, its original sequence, and keys that need evaluation.
Status AppendWindowKeys(TransactionContext* txn, const Schema& input_schema,
                        Row& base_row, size_t base_col_count, uint64_t seq,
                        const OocWindowSink::SpecGroup& group) {
  base_row.values_.resize(base_col_count);
  base_row.values_.emplace_back(static_cast<int64_t>(seq));
  for (const Expression& key : group.computed_keys) {
    ASSIGN_OR_RETURN(Value, value,
                     EvalWindowExpr(key, base_row, input_schema, txn));
    Value stored = ApplyKeyCollation(value, CollationOfExpression(key));
    const auto slot = static_cast<slot_t>(base_row.values_.size());
    if (std::ranges::find(group.partition_slots, slot) !=
        group.partition_slots.end()) {
      // Sorted by raw bytes; see MakeSorterKeysForGroup.
      stored = relational_detail::CanonicalDistinctValue(stored);
    }
    base_row.values_.push_back(std::move(stored));
  }
  return Status::kSuccess;
}

Status EncodeRowForGroup(TransactionContext* txn, const Schema& input_schema,
                         Row&& base_row, size_t base_col_count, uint64_t seq,
                         const OocWindowSink::SpecGroup& group,
                         ExternalSorter* sorter) {
  RETURN_IF_FAIL(AppendWindowKeys(txn, input_schema, base_row, base_col_count,
                                  seq, group));
  return sorter->AddRow(std::move(base_row));
}

uint32_t ClampWindowTileRows(size_t max_rows) noexcept {
  return static_cast<uint32_t>(
      std::min<size_t>(max_rows, TileBuilder::kMaxRows));
}

void ResetWindowTileBuilder(TileBuilder& builder, TileArena& arena,
                            const Schema& schema, size_t row_cols,
                            uint32_t max_rows, bool exact_capacity = false) {
  if (schema.ColumnCount() == row_cols) {
    builder.Reset(arena, schema, max_rows, /*keep_positions=*/false,
                  exact_capacity);
  } else {
    builder.ResetUntyped(arena, row_cols, max_rows, /*keep_positions=*/false,
                         exact_capacity);
  }
}

Status AppendTileRangeToSorter(PipelineContext* ctx, const Schema& input_schema,
                               size_t base_cols,
                               const OocWindowSink::SpecGroup& grp,
                               const TileView& input, uint32_t start_row,
                               uint64_t* next_seq, uint64_t seq_step,
                               ExternalSorter* sorter,
                               std::atomic<bool>& runtime_spilled,
                               bool* worker_spilled = nullptr) {
  for (uint32_t r = start_row; r < input.Size(); ++r) {
    if (((r - start_row) & 4095U) == 0) {
      RETURN_IF_FAIL(ctx->CheckCancelled());
    }
    const uint64_t seq = *next_seq;
    *next_seq += seq_step;
    RETURN_IF_FAIL(EncodeRowForGroup(ctx->txn, input_schema, input.RowAt(r),
                                     base_cols, seq, grp, sorter));
  }
  if (sorter->Spilled()) {
    if (worker_spilled != nullptr) {
      *worker_spilled = true;
    }
    runtime_spilled.store(true, std::memory_order_relaxed);
  }
  return Status::kSuccess;
}

Status AppendTuplesToSorter(
    PipelineContext* ctx, const Schema& input_schema, size_t base_cols,
    const OocWindowSink::SpecGroup& grp, const ooc::TupleDataCollection& tuples,
    uint64_t* next_seq, uint64_t seq_step, ExternalSorter* sorter,
    std::atomic<bool>& runtime_spilled, bool* worker_spilled = nullptr) {
  TileArena block_arena = MakePipelineWireArena();
  TileView tile;
  for (size_t b = 0; b < tuples.BlockCount(); ++b) {
    tile.Reset();
    block_arena.Reset();
    RETURN_IF_FAIL(tuples.ScatterBlockToTile(b, block_arena, &tile));
    RETURN_IF_FAIL(AppendTileRangeToSorter(ctx, input_schema, base_cols, grp,
                                           tile, 0, next_seq, seq_step, sorter,
                                           runtime_spilled, worker_spilled));
  }
  tile.Reset();
  block_arena.ReleaseAll();
  return Status::kSuccess;
}

Status AddTuplesToPartitioner(PipelineContext* ctx,
                              const ooc::TupleDataCollection& tuples,
                              RecursivePartitioner* partitioner) {
  TileArena block_arena = MakePipelineWireArena();
  TileView tile;
  for (size_t b = 0; b < tuples.BlockCount(); ++b) {
    RETURN_IF_FAIL(ctx->CheckCancelled());
    tile.Reset();
    block_arena.Reset();
    RETURN_IF_FAIL(tuples.ScatterBlockToTile(b, block_arena, &tile));
    RETURN_IF_FAIL(partitioner->AddTile(tile));
  }
  tile.Reset();
  block_arena.ReleaseAll();
  return Status::kSuccess;
}

// Reads every partition back as keyed rows (the row fallback of a partition
// spill), dropping each spill segment once it is in `sorter`.
Status DrainLeavesToSorter(PipelineContext* ctx, const Schema& input_schema,
                           size_t base_cols,
                           const OocWindowSink::SpecGroup& grp,
                           PartitionLeafSet* leaves, uint64_t* next_seq,
                           uint64_t seq_step, ExternalSorter* sorter,
                           std::atomic<bool>& runtime_spilled) {
  for (size_t i = 0; i < leaves->leaves.size(); ++i) {
    RETURN_IF_FAIL(RecursivePartitioner::ReadLeafTiles(
        &ctx->spill_store, leaves->leaves[i],
        [&](TileView&& tile) {
          return AppendTileRangeToSorter(ctx, input_schema, base_cols, grp,
                                         tile, 0, next_seq, seq_step, sorter,
                                         runtime_spilled);
        },
        SpillStore::kBlockSize, &ctx->grant));
    leaves->DropLeaf(i);
  }
  return Status::kSuccess;
}

// Leaves of one partitioner never share a key, and every partitioner of a
// sink uses the same root hash bits, so the leaves of one root bucket hold
// whole partitions. A leaf without a root bucket keeps everything together.
std::vector<std::vector<size_t>> GroupLeavesByRootBucket(
    const PartitionLeafSet& leaves) {
  std::vector<std::vector<size_t>> groups;
  const auto& all = leaves.leaves;
  if (all.empty()) {
    return groups;
  }
  if (!std::ranges::all_of(all, &PartitionLeaf::has_root_bucket)) {
    groups.emplace_back(all.size());
    std::iota(groups.back().begin(), groups.back().end(), size_t{0});
    return groups;
  }
  std::vector<size_t> order(all.size());
  std::iota(order.begin(), order.end(), size_t{0});
  std::ranges::stable_sort(
      order, {}, [&](size_t i) noexcept { return all[i].root_bucket; });
  for (const size_t i : order) {
    if (groups.empty() ||
        all[groups.back().front()].root_bucket != all[i].root_bucket) {
      groups.emplace_back();
    }
    groups.back().push_back(i);
  }
  return groups;
}

// Streams a window whose tuples spilled into hash partitions of the shared
// PARTITION BY columns. Each group of leaves feeds a fresh tuple-path child
// sink whose output drains before that lane loads another group; parallel
// pull gives each worker its own lane. A child may partition again on the
// next hash bits unless every row landed in one bucket (a hot key), where it
// falls back to keyed rows instead.
class WindowTuplePartitionSource final : public PipelineSource {
 public:
  using ChildFactory =
      std::function<std::shared_ptr<OocWindowSink>(bool allow_repartition)>;

  WindowTuplePartitionSource(
      PartitionLeafSet leaves, std::vector<std::vector<size_t>> groups,
      ChildFactory make_child, size_t num_outputs, bool parallel_safe,
      std::shared_ptr<std::atomic<uint64_t>> tuple_partitions)
      : leaves_(std::move(leaves)),
        groups_(std::move(groups)),
        make_child_(std::move(make_child)),
        num_outputs_(num_outputs),
        parallel_safe_(parallel_safe),
        tuple_partitions_(std::move(tuple_partitions)) {}

  Status Open(PipelineContext* /*ctx*/) override {
    return RunAllocSafe(
        [&]() { lanes_.resize(std::max<size_t>(1, lanes_.size())); },
        "window partition lane allocation failed", SC::kMemoryLimitExceeded);
  }
  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override {
    if (lanes_.empty()) {
      RETURN_IF_FAIL(Open(ctx));
    }
    return NextLaneTile(ctx, 0, arena, out, max_rows);
  }
  [[nodiscard]] bool SupportsParallelPull() const noexcept override {
    return parallel_safe_;
  }
  [[nodiscard]] std::optional<size_t> MaxParallelWorkers(
      PipelineContext* /*ctx*/) override {
    return std::max<size_t>(1, groups_.size());
  }
  Status OpenParallel(PipelineContext* /*ctx*/, size_t worker_count) override {
    return RunAllocSafe(
        [&]() { lanes_.resize(std::max<size_t>(1, worker_count)); },
        "window partition lane allocation failed", SC::kMemoryLimitExceeded);
  }
  StatusOr<bool> NextTileParallel(PipelineContext* ctx, size_t worker_id,
                                  TileArena& arena, TileView* out,
                                  size_t max_rows) override {
    if (worker_id >= lanes_.size()) {
      return StatusError(SC::kInvalidArgument,
                         "window partition worker_id out of range");
    }
    return NextLaneTile(ctx, worker_id, arena, out, max_rows);
  }
  void ReleaseParallelWorker(size_t worker_id) noexcept override {
    if (worker_id < lanes_.size()) {
      lanes_[worker_id].src.reset();
      lanes_[worker_id].sink.reset();
    }
  }

  [[nodiscard]] std::string Describe() const override { return "Window"; }
  void DumpExplain(std::ostream& out, int indent) const override {
    out << std::string(static_cast<size_t>(std::max(0, indent)), ' ')
        << "WindowExecutor(outputs=" << num_outputs_
        << ", spill=tuple-partitions, partitions=" << groups_.size() << ")\n";
  }

 private:
  struct Lane {
    std::shared_ptr<OocWindowSink> sink;
    std::shared_ptr<PipelineSource> src;
    std::optional<size_t> claimed;
  };

  // A lane releases its child as soon as the child is drained, including at
  // its own end of input.
  StatusOr<bool> NextLaneTile(PipelineContext* ctx, size_t lane_id,
                              TileArena& arena, TileView* out,
                              size_t max_rows) {
    out->Reset();
    RETURN_IF_FAIL(CheckOocCancel(ctx));
    if (max_rows == 0) {
      return false;
    }
    Lane& lane = lanes_[lane_id];
    while (true) {
      if (lane.src != nullptr) {
        ASSIGN_OR_RETURN(bool, got,
                         lane.src->NextTile(ctx, arena, out, max_rows));
        if (got) {
          return true;
        }
        lane.src.reset();
        lane.sink.reset();
      }
      if (!lane.claimed.has_value()) {
        const size_t g = next_group_.fetch_add(1, std::memory_order_relaxed);
        if (g >= groups_.size()) {
          return false;
        }
        lane.claimed = g;
      }
      RETURN_IF_FAIL(LoadGroup(ctx, *lane.claimed, &lane));
      lane.claimed.reset();
    }
  }

  // A failed load keeps the group's leaves and claim, so a retry rebuilds
  // the child.
  Status LoadGroup(PipelineContext* ctx, size_t g, Lane* lane) {
    const std::vector<size_t>& group = groups_[g];
    // Splitting again cannot help a hot key, nor when every buffer must spill
    // anyway.
    std::shared_ptr<OocWindowSink> child =
        make_child_(groups_.size() > 1 &&
                    !ProcessMemoryBudget::Global().AlwaysSpillEnabled() &&
                    !ctx->grant.SpillRequested());
    RETURN_IF_FAIL(child->Init(ctx, 1));
    for (const size_t li : group) {
      RETURN_IF_FAIL(RecursivePartitioner::ReadLeafTiles(
          &ctx->spill_store, leaves_.leaves[li],
          [&](TileView&& tile) { return child->ConsumeTile(ctx, 0, tile); },
          SpillStore::kBlockSize, &ctx->grant));
    }
    RETURN_IF_FAIL(child->Combine(ctx));
    ASSIGN_OR_RETURN(std::shared_ptr<PipelineSource>, src,
                     child->Finalize(ctx));
    RETURN_IF_FAIL(src->Open(ctx));
    for (const size_t li : group) {
      leaves_.DropLeaf(li);
    }
    tuple_partitions_->fetch_add(1, std::memory_order_relaxed);
    lane->sink = std::move(child);
    lane->src = std::move(src);
    return Status::kSuccess;
  }

  PartitionLeafSet leaves_;
  std::vector<std::vector<size_t>> groups_;
  ChildFactory make_child_;
  size_t num_outputs_{0};
  bool parallel_safe_{false};
  std::shared_ptr<std::atomic<uint64_t>> tuple_partitions_;
  std::atomic<size_t> next_group_{0};
  std::vector<Lane> lanes_;
};

// PARTITION BY only brings peers together, so unlike ORDER BY it accepts mixed
// collations and folds each value by its own tag. Computed keys are stored in
// canonical form and compare by bytes; a plain column is compared in place,
// folding only when its values can hold text.
StatusOr<std::vector<OocSortKey>> MakeSorterKeysForGroup(
    const Schema& input_schema, size_t seq_col,
    const OocWindowSink::SpecGroup& group) {
  std::vector<OocSortKey> keys;
  const size_t p_count = group.partition_by.size();
  const size_t o_count = group.order_by.size();
  if (seq_col > std::numeric_limits<slot_t>::max()) {
    return StatusError(SC::kInvalidArgument,
                       "sort key column index out of range");
  }
  keys.reserve(p_count + o_count + 1);
  for (size_t i = 0; i < p_count; ++i) {
    const slot_t slot = group.partition_slots[i];
    const bool computed = slot >= input_schema.ColumnCount();
    const VT type = computed ? VT::kNull : input_schema.GetColumn(slot).Type();
    keys.push_back(OocSortKey{
        .column_index = slot,
        .ascending = true,
        .nulls_first = true,
        .ignore_collation_tags = computed,
        .fold_ci_values =
            !computed && (type == VT::kVarChar || type == VT::kStruct ||
                          type == VT::kArray || type == VT::kNull)});
  }
  for (size_t i = 0; i < o_count; ++i) {
    const WindowOrderTerm& t = group.order_by[i];
    keys.push_back(
        OocSortKey{.column_index = group.order_slots[i],
                   .ascending = t.ascending,
                   .nulls_first = t.nulls_first,
                   .collation = CollationOfExpression(t.expression)});
  }
  keys.push_back(OocSortKey{.column_index = static_cast<slot_t>(seq_col),
                            .ascending = true,
                            .nulls_first = true,
                            .collation = Collation::kNone});
  return keys;
}

StatusOr<std::vector<std::vector<Value>>> ComputeWindowValues(
    TransactionContext& txn, const Schema& input_schema,
    const std::vector<const WindowFunctionCallExpression*>& calls,
    std::vector<Row>& rows) {
  static const relational_detail::CteMap kEmptyCtes;
  std::vector<std::vector<Value>> computed_cols;
  if (calls.size() == 1) {
    computed_cols.resize(1);
    RETURN_IF_FAIL(relational_detail::ComputeOneWindow(
        txn, *calls[0], rows, input_schema, nullptr, kEmptyCtes,
        computed_cols.data()));
  } else {
    RETURN_IF_FAIL(relational_detail::ComputeWindowColumns(
        txn, calls, rows, input_schema, nullptr, kEmptyCtes, &computed_cols));
    if (computed_cols.size() != calls.size()) {
      return StatusError(SC::kUnknown, "window output width mismatch");
    }
  }
  for (const auto& col : computed_cols) {
    if (col.size() != rows.size()) {
      return StatusError(SC::kUnknown, "window output width mismatch");
    }
  }
  return computed_cols;
}

Status EvalInMemoryPartitionGroup(TransactionContext* txn,
                                  const Schema& input_schema,
                                  size_t input_width,
                                  const OocWindowSink::SpecGroup& group,
                                  std::vector<Row>* part_rows) {
  if (part_rows->empty()) {
    return Status::kSuccess;
  }
  std::vector<const WindowFunctionCallExpression*> calls;
  calls.reserve(group.calls.size());
  for (const OocWindowSink::CallSpec& call : group.calls) {
    calls.push_back(call.expr.get());
  }
  ASSIGN_OR_RETURN(std::vector<std::vector<Value>>, computed_cols,
                   ComputeWindowValues(*txn, input_schema, calls, *part_rows));
  for (size_t c = 0; c < group.calls.size(); ++c) {
    const size_t target_slot = input_width + group.calls[c].output_idx;
    for (size_t r = 0; r < part_rows->size(); ++r) {
      (*part_rows)[r].values_[target_slot] = std::move(computed_cols[c][r]);
    }
  }
  return Status::kSuccess;
}

void DumpWindowExplainStats(
    std::ostream& out, int indent, size_t num_outputs, bool spilled,
    const std::shared_ptr<std::atomic<uint64_t>>& partitions = nullptr,
    const std::shared_ptr<std::atomic<size_t>>& peak_rows = nullptr) {
  out << std::string(static_cast<size_t>(std::max(0, indent)), ' ')
      << "WindowExecutor(outputs=" << num_outputs;
  if (spilled) {
    out << ", spill=OOC, partitions="
        << (partitions != nullptr ? partitions->load(std::memory_order_relaxed)
                                  : 0)
        << ", resident-rows="
        << (peak_rows != nullptr ? peak_rows->load(std::memory_order_relaxed)
                                 : 0);
  }
  out << ")\n";
}

std::unique_ptr<SpillableStore> MakeWindowSpillStore(PipelineContext* ctx,
                                                     size_t budget_bytes,
                                                     bool force_spill) {
  SpillableStore::Options sopts;
  sopts.spill_store = &ctx->spill_store;
  sopts.memory_budget_bytes = budget_bytes;
  sopts.grant = &ctx->grant;
  sopts.force_spill = force_spill;
  sopts.register_consumer_guard = false;
  return std::make_unique<SpillableStore>(sopts);
}

[[nodiscard]] bool CanScanStreamPartitionTile(
    const TileView& input, std::span<const slot_t> part_slots,
    size_t input_width) noexcept {
  if (part_slots.empty()) {
    return false;
  }
  const uint32_t phys_rows = input.PhysicalSize();
  for (const slot_t slot : part_slots) {
    if (slot >= input_width || slot >= input.ColumnCount()) {
      return false;
    }
    const TileColumnView& col = input.Col(slot);
    if (col.is_heterogeneous || col.encoding == TileEncoding::kRowRef ||
        col.phys_rows != phys_rows || col.has_mixed_collation || col.is_json) {
      return false;
    }
    if (col.logical_type == VT::kNull ||
        col.phys_type.kind == PhysTypeKind::kNull) {
      continue;
    }
    switch (col.logical_type) {
      case VT::kInt64:
      case VT::kDate:
      case VT::kTime:
        if (!tile_detail::IsIntLikePhysKind(col.phys_type.kind)) {
          return false;
        }
        break;
      case VT::kDouble:
        if (col.phys_type.kind != PhysTypeKind::kF64) {
          return false;
        }
        break;
      case VT::kTimestamp:
      case VT::kDatetime:
        if (col.phys_type.kind != PhysTypeKind::kTs128) {
          return false;
        }
        break;
      case VT::kNumeric:
        if (col.phys_type.kind != PhysTypeKind::kDec64 &&
            col.phys_type.kind != PhysTypeKind::kDec128) {
          return false;
        }
        break;
      case VT::kVarChar:
        if (col.phys_type.kind != PhysTypeKind::kSlice16 ||
            col.collation == Collation::kCaseInsensitive) {
          return false;
        }
        break;
      case VT::kBytes:
        if (col.phys_type.kind != PhysTypeKind::kSlice16) {
          return false;
        }
        break;
      default:
        return false;
    }
  }
  return true;
}

[[nodiscard]] bool TilePartitionKeyCellEqual(const TileColumnView& col,
                                             uint32_t pa,
                                             uint32_t pb) noexcept {
  const bool an = pa == kNullRowIndex || col.logical_type == VT::kNull ||
                  col.phys_type.kind == PhysTypeKind::kNull ||
                  col.IsNullPhysical(pa);
  const bool bn = pb == kNullRowIndex || col.logical_type == VT::kNull ||
                  col.phys_type.kind == PhysTypeKind::kNull ||
                  col.IsNullPhysical(pb);
  if (an || bn) {
    return an == bn;
  }
  switch (col.logical_type) {
    case VT::kNull:
      return true;
    case VT::kInt64:
    case VT::kDate:
    case VT::kTime:
      return tile_detail::ReadIntPhysical(col, pa) ==
             tile_detail::ReadIntPhysical(col, pb);
    case VT::kDouble: {
      const double da = tile_detail::ReadDoublePhysical(col, pa);
      const double db = tile_detail::ReadDoublePhysical(col, pb);
      return (std::isnan(da) && std::isnan(db)) || da == db;
    }
    case VT::kTimestamp:
    case VT::kDatetime: {
      const TimestampValue ta = tile_detail::ReadTimestampPhysical(col, pa);
      const TimestampValue tb = tile_detail::ReadTimestampPhysical(col, pb);
      return ta.seconds == tb.seconds && ta.nanos == tb.nanos;
    }
    case VT::kNumeric:
      return Numeric128::Compare(tile_detail::ReadNumericPhysical(col, pa),
                                 tile_detail::ReadNumericPhysical(col, pb)) ==
             0;
    case VT::kVarChar:
    case VT::kBytes:
      return tile_detail::ReadSlicePhysical(col, pa).View() ==
             tile_detail::ReadSlicePhysical(col, pb).View();
    default:
      return false;
  }
}

[[nodiscard]] size_t EstimateTileRangeRowBytes(const TileView& input,
                                               uint32_t start,
                                               uint32_t end) noexcept {
  if (end <= start) {
    return 0;
  }
  const uint32_t n = end - start;
  const size_t cols = input.ColumnCount();
  size_t total =
      static_cast<size_t>(n) * (sizeof(Row) + (cols * sizeof(Value)));
  for (size_t c = 0; c < cols; ++c) {
    const TileColumnView& cv = input.Col(c);
    if (cv.encoding == TileEncoding::kRowRef ||
        (cv.logical_type == VT::kNull && !cv.is_heterogeneous) ||
        cv.phys_type.kind == PhysTypeKind::kNull || cv.IsAllNull()) {
      continue;
    }
    if (cv.phys_type.kind == PhysTypeKind::kBoxedValue) {
      for (uint32_t r = start; r < end; ++r) {
        const uint32_t pr = input.MapRow(r);
        if (pr != kNullRowIndex && !cv.IsNullPhysical(pr)) {
          const size_t vb =
              EstimateValueMemoryBytes(tile_detail::ReadBoxedPhysical(cv, pr));
          if (vb > sizeof(Value)) {
            total += (vb - sizeof(Value));
          }
        }
      }
    } else if (cv.phys_type.kind == PhysTypeKind::kSlice16) {
      for (uint32_t r = start; r < end; ++r) {
        const uint32_t pr = input.MapRow(r);
        if (pr != kNullRowIndex && !cv.IsNullPhysical(pr)) {
          total += tile_detail::ReadSlicePhysical(cv, pr).length;
        }
      }
    }
  }
  return total;
}

StatusOr<std::unique_ptr<ExternalSorter>> MakeWindowGroupSorter(
    PipelineContext* ctx, const Schema& input_schema, size_t base_cols,
    const OocWindowSink::SpecGroup& group, size_t budget_bytes,
    bool force_spill, bool follow_grant_budget = false) {
  ASSIGN_OR_RETURN(std::vector<OocSortKey>, keys,
                   MakeSorterKeysForGroup(input_schema, base_cols, group));
  ExternalSorter::Options opts = MakeOocSorterOptions(
      &ctx->spill_store, budget_bytes, &ctx->grant, std::move(keys));
  opts.force_spill = force_spill;
  opts.follow_grant_budget = follow_grant_budget;
  opts.wave_stage_count = ctx->WaveStageCount();
  opts.wave_start_used = ctx->WaveStartUsedBytes();
  return std::make_unique<ExternalSorter>(std::move(opts));
}

StatusOr<std::unique_ptr<ExternalSorter>> MakeWindowRestoreSorter(
    PipelineContext* ctx, size_t base_cols, size_t budget_bytes,
    bool force_spill) {
  if (base_cols > std::numeric_limits<slot_t>::max()) {
    return StatusError(SC::kInvalidArgument,
                       "sort key column index out of range");
  }
  ExternalSorter::Options opts = MakeOocSorterOptions(
      &ctx->spill_store, budget_bytes, &ctx->grant,
      {OocSortKey{.column_index = static_cast<slot_t>(base_cols),
                  .ascending = true,
                  .nulls_first = true,
                  .collation = Collation::kNone}});
  opts.force_spill = force_spill;
  return std::make_unique<ExternalSorter>(std::move(opts));
}

// Evaluates calls `[0 .. group.calls.size() - 2]` (or ALL calls if `eval_all`
// is true) on a spilled sorted segment, producing a final segment ready to
// stream.
StatusOr<SpillSegmentId> EvalSpilledCallsMaterializingSegment(
    SpillStore* store, SpillSegmentId cur_seg, uint64_t total_rows,
    const Schema& input_schema, size_t input_width,
    const OocWindowSink::SpecGroup& group, bool eval_all,
    TransactionContext* txn, size_t budget_bytes, QueryMemoryGrant* grant) {
  const size_t limit = eval_all
                           ? group.calls.size()
                           : (group.calls.empty() ? 0 : group.calls.size() - 1);
  SpillSegmentId active_seg = cur_seg;
  auto drop_intermediate = [&]() noexcept {
    if (active_seg != cur_seg && active_seg != kInvalidSpillSegmentId) {
      store->DropSegment(active_seg);
      active_seg = kInvalidSpillSegmentId;
    }
  };
  for (size_t ci = 0; ci < limit; ++ci) {
    const OocWindowSink::CallSpec& call = group.calls[ci];
    if (call.expr->order_by.size() > group.order_slots.size()) {
      drop_intermediate();
      return StatusError(SC::kCorrupt,
                         "window call order key count exceeds group slots");
    }
    const std::span<const slot_t> call_order_slots =
        std::span<const slot_t>(group.order_slots)
            .first(call.expr->order_by.size());
    SkewCallStream stream(store, active_seg, total_rows, *call.expr,
                          input_schema, call_order_slots, txn, budget_bytes,
                          grant);
    if (const Status init_st = stream.Init(); init_st != Status::kSuccess) {
      drop_intermediate();
      return init_st;
    }

    SegmentRowWriter writer(store,
                            std::min(kWindowBlockTargetBytes,
                                     std::max<size_t>(4096, budget_bytes / 4)),
                            grant);
    const size_t target_slot = input_width + call.output_idx;
    Row r;
    Value v;
    while (true) {
      StatusOr<bool> got_or = stream.Next(&r, &v);
      if (!got_or.HasValue()) {
        writer.Abort();  // NOLINT(bugprone-unused-return-value)
        drop_intermediate();
        return got_or.GetStatus();
      }
      if (!got_or.Value()) {
        break;
      }
      if (target_slot < r.values_.size()) {
        r.values_[target_slot] = std::move(v);
      }
      Status st = writer.Append(std::move(r));
      if (st != Status::kSuccess) {
        writer.Abort();  // NOLINT(bugprone-unused-return-value): best-effort
                         // rollback preserves the primary error.
        drop_intermediate();
        return st;
      }
    }
    StatusOr<SpillSegmentId> next_seg = writer.Finish();
    drop_intermediate();
    ASSIGN_OR_RETURN(SpillSegmentId, finished_id, std::move(next_seg));
    active_seg = finished_id;
  }
  return active_seg;
}

// Emits already-computed buffered rows (from small inputs that fit inside B_op)
// freeing emitted slices progressively.
class WindowBufferedSource final : public PipelineSource {
 public:
  WindowBufferedSource(
      Schema output_schema, std::vector<Row> rows,
      std::optional<QueryMemoryGrant::ActiveConsumerGuard> guard,
      std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache,
      size_t num_outputs, std::string label)
      : output_schema_(std::move(output_schema)),
        rows_(std::move(rows)),
        guard_(std::move(guard)),
        grant_cache_(std::move(grant_cache)),
        num_outputs_(num_outputs),
        label_(std::move(label)) {}

  WindowBufferedSource(const WindowBufferedSource&) = delete;
  WindowBufferedSource& operator=(const WindowBufferedSource&) = delete;
  WindowBufferedSource(WindowBufferedSource&&) = delete;
  WindowBufferedSource& operator=(WindowBufferedSource&&) = delete;
  ~WindowBufferedSource() override {
    std::vector<Row>().swap(rows_);
    if (grant_cache_.has_value()) {
      grant_cache_->ReleaseAll();
      grant_cache_.reset();
    }
    guard_.reset();
  }

  [[nodiscard]] bool SupportsParallelPull() const noexcept override {
    return true;
  }

  Status OpenParallel(PipelineContext* /*ctx*/, size_t worker_count) override {
    const size_t wcount = std::max<size_t>(1, worker_count);
    const size_t total = rows_.size();
    const size_t start_idx = std::min(cursor_, total);
    const size_t rem = total - start_idx;
    worker_cursors_.assign(wcount, WorkerCursor{});
    for (size_t w = 0; w < wcount; ++w) {
      worker_cursors_[w] = WorkerCursor{
          .next_row = start_idx + ((rem * w) / wcount),
          .end_row = start_idx + ((rem * (w + 1)) / wcount),
      };
    }
    return Status::kSuccess;
  }

  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override {
    out->Reset();
    RETURN_IF_FAIL(CheckOocCancel(ctx));
    if (max_rows == 0) {
      return false;
    }
    if (cursor_ >= rows_.size()) {
      std::remove_reference_t<decltype(rows_)>().swap(rows_);
      prev_batch_bytes_ = 0;
      if (grant_cache_.has_value()) {
        grant_cache_->ReleaseAll();
        grant_cache_.reset();
      }
      guard_.reset();
      return false;
    }
    const auto count = static_cast<uint32_t>(std::min<size_t>(
        ClampWindowTileRows(max_rows), rows_.size() - cursor_));
    // The previous batch's copied rows were released by the caller's arena
    // reset; release their grant charge now while keeping the upcoming batch
    // charged until the next pull or source destruction.
    if (grant_cache_.has_value() && prev_batch_bytes_ > 0) {
      grant_cache_->Release(prev_batch_bytes_);
    }
    prev_batch_bytes_ = 0;
    TileBuilder builder;
    ResetWindowTileBuilder(builder, arena, output_schema_,
                           rows_[cursor_].Count(), count,
                           /*exact_capacity=*/true);
    ScopeExit abort_builder([&]() noexcept { builder.Abort(); });
    size_t batch_bytes = 0;
    for (uint32_t i = 0; i < count; ++i) {
      batch_bytes += EstimateRowMemoryBytes(rows_[cursor_ + i]);
      // Rows captured by RowAt() carry the source column's collation as a
      // per-value tag, and TileBuilder::AppendRow() observes that tag back
      // into the output TileColumnView. The buffered path therefore keeps
      // column collation just like the OOC path that applies ApplyKeyCollation
      // explicitly.
      RETURN_IF_FAIL(builder.AppendRow(rows_[cursor_ + i]));
    }
    RETURN_IF_FAIL(builder.Finish(out));
    abort_builder.Release();
    for (uint32_t i = 0; i < count; ++i) {
      rows_[cursor_ + i].values_.clear();
    }
    prev_batch_bytes_ = batch_bytes;
    cursor_ += count;
    if (cursor_ >= rows_.size()) {
      std::remove_reference_t<decltype(rows_)>().swap(rows_);
    }
    return true;
  }

  StatusOr<bool> NextTileParallel(PipelineContext* ctx, size_t worker_id,
                                  TileArena& arena, TileView* out,
                                  size_t max_rows) override {
    out->Reset();
    RETURN_IF_FAIL(CheckOocCancel(ctx));
    if (max_rows == 0) {
      return false;
    }
    if (worker_id >= worker_cursors_.size()) {
      return StatusError(SC::kInvalidArgument,
                         "WindowBufferedSource worker_id out of range");
    }
    WorkerCursor& wc = worker_cursors_[worker_id];
    if (wc.next_row >= wc.end_row) {
      return false;
    }
    const auto count = static_cast<uint32_t>(std::min<size_t>(
        ClampWindowTileRows(max_rows), wc.end_row - wc.next_row));
    TileBuilder builder;
    ResetWindowTileBuilder(builder, arena, output_schema_,
                           rows_[wc.next_row].Count(), count,
                           /*exact_capacity=*/true);
    ScopeExit abort_builder([&]() noexcept { builder.Abort(); });
    for (uint32_t i = 0; i < count; ++i) {
      RETURN_IF_FAIL(builder.AppendRow(rows_[wc.next_row + i]));
    }
    RETURN_IF_FAIL(builder.Finish(out));
    abort_builder.Release();
    for (uint32_t i = 0; i < count; ++i) {
      rows_[wc.next_row + i] = Row();
    }
    wc.next_row += count;
    return true;
  }

  void DumpExplain(std::ostream& out, int indent) const override {
    DumpWindowExplainStats(out, indent, num_outputs_, /*spilled=*/false);
  }

  [[nodiscard]] std::string Describe() const override { return label_; }

 private:
  struct alignas(64) WorkerCursor {
    size_t next_row{0};
    size_t end_row{0};
  };

  Schema output_schema_;
  std::vector<Row> rows_;
  size_t cursor_{0};
  std::vector<WorkerCursor> worker_cursors_;
  size_t prev_batch_bytes_{0};
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> guard_;
  std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache_;
  size_t num_outputs_{0};
  std::string label_;
};

// Passthrough source wrapping a finalized SpillableStore (used when outputs_ is
// empty but input exceeded in-mem budget or force_spill was active).
class WindowPassthroughSpillSource final : public PipelineSource {
 public:
  WindowPassthroughSpillSource(
      std::unique_ptr<SpillableStore> store,
      std::optional<QueryMemoryGrant::ActiveConsumerGuard> guard,
      size_t num_outputs = 0,
      std::shared_ptr<std::atomic<bool>> runtime_spilled = nullptr,
      std::shared_ptr<std::atomic<uint64_t>> runtime_partitions = nullptr,
      std::shared_ptr<std::atomic<size_t>> runtime_peak_resident_rows = nullptr)
      : store_(std::move(store)),
        guard_(std::move(guard)),
        num_outputs_(num_outputs),
        runtime_spilled_(std::move(runtime_spilled)),
        runtime_partitions_(std::move(runtime_partitions)),
        runtime_peak_resident_rows_(std::move(runtime_peak_resident_rows)) {}

  Status Open(PipelineContext* /*ctx*/) override {
    pending_.Reset();
    pending_arena_.ReleaseAll();
    pending_cursor_ = 0;
    eof_ = false;
    fatal_error_ = Status::kSuccess;
    return store_->ResetCursor();
  }

  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override {
    out->Reset();
    if (fatal_error_ != Status::kSuccess) {
      return fatal_error_;
    }
    RETURN_IF_FAIL(CheckOocCancel(ctx));
    if (max_rows == 0 || eof_) {
      return false;
    }
    while (pending_cursor_ >= pending_.Size()) {
      pending_.Reset();
      pending_cursor_ = 0;
      if (max_rows >= kDefaultVectorSize) {
        const TileArena::Watermark mark = arena.Mark();
        TileView fresh;
        ASSIGN_OR_RETURN(bool, got, store_->NextTile(arena, &fresh));
        if (!got) {
          arena.Rewind(mark);
          pending_arena_.ReleaseAll();
          eof_ = true;
          guard_.reset();
          return false;
        }
        if (fresh.Empty()) {
          arena.Rewind(mark);
          continue;
        }
        if (fresh.Size() <= max_rows) {
          *out = std::move(fresh);
          return true;
        }
        const Status clone_st = CloneTileToPinned(
            fresh, &pending_, nullptr, TileArenaBilling::kExternallyAccounted);
        arena.Rewind(mark);
        if (!clone_st.ok()) {
          fatal_error_ = clone_st;
          pending_.Reset();
          pending_arena_.ReleaseAll();
          return clone_st;
        }
      } else {
        if (ctx != nullptr && ctx->grant.SpillRequested()) {
          pending_arena_.ReleaseAll();
        } else {
          pending_arena_.Reset();
        }
        StatusOr<bool> got_or = store_->NextTile(pending_arena_, &pending_);
        if (!got_or.HasValue()) {
          pending_.Reset();
          pending_arena_.ReleaseAll();
          return got_or.GetStatus();
        }
        if (!got_or.Value()) {
          pending_.Reset();
          pending_arena_.ReleaseAll();
          eof_ = true;
          guard_.reset();
          return false;
        }
        if (pending_.Empty()) {
          continue;
        }
        StatusOr<BufferPin> pin_or = pending_arena_.FreezeToPin();
        if (!pin_or.HasValue()) {
          fatal_error_ = pin_or.GetStatus();
          pending_.Reset();
          pending_arena_.ReleaseAll();
          return pin_or.GetStatus();
        }
        if (pin_or.Value()) {
          pending_.AddPin(pin_or.MoveValue());
        }
      }
    }
    const uint32_t avail = pending_.Size() - pending_cursor_;
    if (pending_cursor_ == 0 && avail <= max_rows) {
      *out = std::move(pending_);
      pending_.Reset();
      return true;
    }
    const auto count = static_cast<uint32_t>(std::min<size_t>(max_rows, avail));
    TileView slice = pending_;
    RETURN_IF_FAIL(slice.SliceInPlace(pending_cursor_, count, arena));
    pending_cursor_ += count;
    if (pending_cursor_ >= pending_.Size()) {
      pending_.Reset();
      pending_cursor_ = 0;
    }
    *out = std::move(slice);
    return true;
  }

  void DumpExplain(std::ostream& out, int indent) const override {
    const bool spilled = runtime_spilled_ != nullptr &&
                         runtime_spilled_->load(std::memory_order_relaxed);
    DumpWindowExplainStats(out, indent, num_outputs_, spilled,
                           runtime_partitions_, runtime_peak_resident_rows_);
  }

  [[nodiscard]] std::string Describe() const override { return "Window"; }

 private:
  std::unique_ptr<SpillableStore> store_;
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> guard_;
  size_t num_outputs_{0};
  std::shared_ptr<std::atomic<bool>> runtime_spilled_;
  std::shared_ptr<std::atomic<uint64_t>> runtime_partitions_;
  std::shared_ptr<std::atomic<size_t>> runtime_peak_resident_rows_;
  TileArena pending_arena_{MakePipelineWireArena()};
  TileView pending_;
  uint32_t pending_cursor_{0};
  bool eof_{false};
  Status fatal_error_{Status::kSuccess};
};

struct SortedPartitionBatch {
  std::vector<Row> rows;
  SpillSegmentId skew_seg{kInvalidSpillSegmentId};
  uint64_t skew_rows{0};
};

StatusOr<bool> ReadNextSortedPartition(
    PipelineContext* ctx, ExternalSorter* sorter,
    std::span<const slot_t> partition_slots, size_t budget_bytes,
    size_t part_budget, QueryMemoryGrant::LocalBatchCache* part_cache,
    std::atomic<bool>& runtime_spilled, Row* lookahead_row, bool* has_lookahead,
    bool* sorter_eof, SortedPartitionBatch* out,
    SpillStore** skew_store_out = nullptr,
    SpillStore::LifetimeTokenHandle* skew_alive_out = nullptr) {
  out->rows.clear();
  out->skew_seg = kInvalidSpillSegmentId;
  out->skew_rows = 0;
  if (!*has_lookahead) {
    Row r;
    ASSIGN_OR_RETURN(bool, got, sorter->NextRow(&r));
    if (!got) {
      *sorter_eof = true;
      return false;
    }
    *lookahead_row = std::move(r);
    *has_lookahead = true;
  }
  const std::vector<Value> part_key =
      ExtractKeys(*lookahead_row, partition_slots);
  size_t part_bytes = 0;
  std::unique_ptr<SegmentRowWriter> skew_writer;
  const ScopeExit abort_writer([&]() noexcept {
    if (skew_writer != nullptr) {
      skew_writer->Abort();
    }
  });
  auto push_row = [&](Row&& row) -> Status {
    const size_t rb = EstimateRowMemoryBytes(row);
    if (skew_writer == nullptr &&
        (WillAddExceed(part_bytes, rb, part_budget) ||
         ProcessMemoryBudget::Global().AlwaysSpillEnabled() ||
         (part_cache != nullptr && !part_cache->Reserve(rb)))) {
      runtime_spilled.store(true, std::memory_order_relaxed);
      if (skew_store_out != nullptr) {
        *skew_store_out = &ctx->spill_store;
      }
      if (skew_alive_out != nullptr) {
        *skew_alive_out = ctx->spill_store.LifetimeToken();
      }
      skew_writer = std::make_unique<SegmentRowWriter>(
          &ctx->spill_store,
          std::min(kWindowBlockTargetBytes,
                   std::max<size_t>(4096, budget_bytes / 4)),
          ctx != nullptr ? &ctx->grant : nullptr);
      for (Row& prev : out->rows) {
        RETURN_IF_FAIL(skew_writer->Append(std::move(prev)));
        ++out->skew_rows;
      }
      std::vector<Row>().swap(out->rows);
      part_bytes = 0;
      if (part_cache != nullptr) {
        part_cache->ReleaseAll();
      }
    }
    if (skew_writer != nullptr) {
      RETURN_IF_FAIL(skew_writer->Append(std::move(row)));
      ++out->skew_rows;
    } else {
      part_bytes += rb;
      out->rows.push_back(std::move(row));
    }
    return Status::kSuccess;
  };
  Row first_row = std::move(*lookahead_row);
  *lookahead_row = Row();
  *has_lookahead = false;
  RETURN_IF_FAIL(push_row(std::move(first_row)));
  size_t iter = 0;
  while (true) {
    if ((iter++ & 4095U) == 0) {
      RETURN_IF_FAIL(CheckOocCancel(ctx));
    }
    Row nxt;
    ASSIGN_OR_RETURN(bool, got, sorter->NextRow(&nxt));
    if (!got) {
      *sorter_eof = true;
      break;
    }
    if (!partition_slots.empty() &&
        !SamePartitionTuple(part_key, ExtractKeys(nxt, partition_slots))) {
      *lookahead_row = std::move(nxt);
      *has_lookahead = true;
      break;
    }
    RETURN_IF_FAIL(push_row(std::move(nxt)));
  }
  if (skew_writer != nullptr) {
    ASSIGN_OR_RETURN(SpillSegmentId, seg_id, skew_writer->Finish());
    skew_writer.reset();
    out->skew_seg = seg_id;
  }
  return true;
}

StatusOr<std::unique_ptr<SkewCallStream>> OpenSkewLastCallStream(
    PipelineContext* ctx, SpillSegmentId raw_seg, uint64_t skew_rows,
    const Schema& input_schema, size_t input_width,
    const OocWindowSink::SpecGroup& group, size_t budget_bytes,
    SpillSegmentId* active_seg_out) {
  *active_seg_out = raw_seg;
  if (ctx == nullptr) {
    return StatusError(SC::kInvalidArgument,
                       "missing pipeline context in skew");
  }
  QueryMemoryGrant* grant_ptr = &ctx->grant;
  if (group.calls.empty()) {
    return StatusError(SC::kUnknown, "empty spec group in skew");
  }
  if (group.calls.size() > 1) {
    ASSIGN_OR_RETURN(
        SpillSegmentId, pre_seg,
        EvalSpilledCallsMaterializingSegment(
            &ctx->spill_store, raw_seg, skew_rows, input_schema, input_width,
            group, /*eval_all=*/false, ctx->txn, budget_bytes, grant_ptr));
    if (pre_seg != raw_seg) {
      ctx->spill_store.DropSegment(raw_seg);
    }
    *active_seg_out = pre_seg;
  }
  const WindowFunctionCallExpression& last_call = *group.calls.back().expr;
  if (last_call.order_by.size() > group.order_slots.size()) {
    return StatusError(SC::kCorrupt,
                       "window call order key count exceeds group slots");
  }
  const std::span<const slot_t> last_order_slots =
      std::span<const slot_t>(group.order_slots)
          .first(last_call.order_by.size());
  auto stream = std::make_unique<SkewCallStream>(
      &ctx->spill_store, *active_seg_out, skew_rows, last_call, input_schema,
      last_order_slots, ctx->txn, budget_bytes, grant_ptr);
  RETURN_IF_FAIL(stream->Init());
  return stream;
}

class OocWindowStreamSource final : public PipelineSource {
 public:
  OocWindowStreamSource(
      Schema input_schema, Schema output_schema, size_t num_outputs,
      std::unique_ptr<ExternalSorter> sorter, OocWindowSink::SpecGroup group,
      size_t budget_bytes,
      std::optional<QueryMemoryGrant::ActiveConsumerGuard> guard,
      std::shared_ptr<std::atomic<bool>> runtime_spilled,
      std::shared_ptr<std::atomic<uint64_t>> runtime_partitions,
      std::shared_ptr<std::atomic<size_t>> runtime_peak_resident_rows)
      : input_schema_(std::move(input_schema)),
        output_schema_(std::move(output_schema)),
        num_outputs_(num_outputs),
        input_width_(input_schema_.ColumnCount()),
        base_width_(input_width_ + num_outputs_),
        sorter_(std::move(sorter)),
        group_(std::move(group)),
        budget_bytes_(std::max<size_t>(kMinWindowMemBudget, budget_bytes)),
        part_budget_(std::max<size_t>(kMinWindowMemBudget, budget_bytes / 2)),
        guard_(std::move(guard)),
        runtime_spilled_(std::move(runtime_spilled)),
        runtime_partitions_(std::move(runtime_partitions)),
        runtime_peak_resident_rows_(std::move(runtime_peak_resident_rows)) {}

  OocWindowStreamSource(const OocWindowStreamSource&) = delete;
  OocWindowStreamSource& operator=(const OocWindowStreamSource&) = delete;
  OocWindowStreamSource(OocWindowStreamSource&&) = delete;
  OocWindowStreamSource& operator=(OocWindowStreamSource&&) = delete;
  ~OocWindowStreamSource() override { CleanupActiveSkew(); }

  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override {
    out->Reset();
    if (fatal_error_ != Status::kSuccess) {
      return fatal_error_;
    }
    if (max_rows == 0) {
      return false;
    }
    if (!pending_out_.Empty()) {
      ASSIGN_OR_RETURN(
          size_t, committed,
          pending_out_.Flush(arena, out, max_rows, &output_schema_));
      return committed > 0;
    }
    const uint32_t cap = ClampWindowTileRows(max_rows);
    while (true) {
      // 1. Drain current in-memory partition rows if any.
      if (mem_cursor_ < active_mem_rows_.size()) {
        const auto count = static_cast<uint32_t>(
            std::min<size_t>(cap, active_mem_rows_.size() - mem_cursor_));
        TileBuilder builder;
        ScopeExit abort_builder([&]() noexcept { builder.Abort(); });
        for (uint32_t i = 0; i < count; ++i) {
          Row& r = active_mem_rows_[mem_cursor_ + i];
          r = TrimToWidth(std::move(r), base_width_);
          if (!builder.Active()) {
            ResetWindowTileBuilder(builder, arena, output_schema_, r.Count(),
                                   count, /*exact_capacity=*/true);
          }
          RETURN_IF_FAIL(builder.AppendRow(r));
        }
        RETURN_IF_FAIL(builder.Finish(out));
        abort_builder.Release();
        for (uint32_t i = 0; i < count; ++i) {
          active_mem_rows_[mem_cursor_ + i] = Row();
        }
        mem_cursor_ += count;
        if (mem_cursor_ >= active_mem_rows_.size()) {
          std::remove_reference_t<decltype(active_mem_rows_)>().swap(
              active_mem_rows_);
          mem_cursor_ = 0;
          if (part_grant_cache_.has_value()) {
            part_grant_cache_->ReleaseAll();
          }
        }
        return true;
      }

      // 2. Drain current skew partition stream if open.
      if (active_skew_stream_ != nullptr) {
        if (const Status rst = pending_out_.Reserve(cap); !rst.ok()) {
          if (rst.GetCode() == SC::kMemoryLimitExceeded) {
            return rst;
          }
          return FailStream(rst);
        }
        const auto& last_call = group_.calls.back();
        const size_t target_slot = input_width_ + last_call.output_idx;
        while (pending_out_.Size() < cap) {
          if ((pending_out_.Size() & 4095U) == 0) {
            if (const Status cst = CheckOocCancel(ctx); !cst.ok()) {
              return FailStream(cst);
            }
          }
          Row r;
          Value v;
          StatusOr<bool> got_res = active_skew_stream_->Next(&r, &v);
          if (!got_res.HasValue()) {
            // SkewCallStream::Next advances internal spill readers and sliding
            // frame state before returning errors (including
            // kMemoryLimitExceeded), so retrying a failed skew pull would skip
            // rows and corrupt window frames. Fail closed; pending_out_.Flush
            // remains retry-safe for output-arena OOM.
            return FailStream(got_res.GetStatus());
          }
          if (!got_res.Value()) {
            CleanupActiveSkew();
            break;
          }
          if (target_slot < r.values_.size()) {
            r.values_[target_slot] = std::move(v);
          }
          if (const Status st =
                  pending_out_.Push(TrimToWidth(std::move(r), base_width_));
              !st.ok()) {
            return FailStream(st);
          }
        }
        if (!pending_out_.Empty()) {
          ASSIGN_OR_RETURN(
              size_t, committed,
              pending_out_.Flush(arena, out, max_rows, &output_schema_));
          return committed > 0;
        }
      }

      if (sorter_eof_) {
        ReleaseSorterAndGrant();
        return false;
      }

      StatusOr<bool> loaded_res = LoadNextPartition(ctx);
      if (!loaded_res.HasValue()) {
        return FailStream(loaded_res.GetStatus());
      }
      if (!loaded_res.Value()) {
        ReleaseSorterAndGrant();
        return false;
      }
    }
  }

  void DumpExplain(std::ostream& out, int indent) const override {
    DumpWindowExplainStats(out, indent, num_outputs_,
                           runtime_spilled_->load(std::memory_order_relaxed),
                           runtime_partitions_, runtime_peak_resident_rows_);
  }

  [[nodiscard]] std::string Describe() const override { return "Window"; }

 private:
  void ReleaseSorterAndGrant() noexcept {
    sorter_.reset();
    if (part_grant_cache_.has_value()) {
      part_grant_cache_->ReleaseAll();
      part_grant_cache_.reset();
    }
    guard_.reset();
  }

  Status FailStream(Status st) {
    fatal_error_ = st;
    has_lookahead_ = false;
    lookahead_row_ = Row();
    active_mem_rows_.clear();
    mem_cursor_ = 0;
    pending_out_.Release();
    CleanupActiveSkew();
    ReleaseSorterAndGrant();
    return st;
  }

  void CleanupActiveSkew() noexcept {
    active_skew_stream_.reset();
    if (skew_store_ != nullptr) {
      SpillStore::DropSegmentIfAlive(skew_store_, skew_store_alive_,
                                     active_skew_seg_);
      active_skew_seg_ = kInvalidSpillSegmentId;
    }
  }

  StatusOr<bool> LoadNextPartition(PipelineContext* ctx) {
    active_mem_rows_.clear();
    mem_cursor_ = 0;
    if (!part_grant_cache_.has_value() && ctx != nullptr) {
      part_grant_cache_.emplace(&ctx->grant,
                                ComputeOocGrantRefillBytes(budget_bytes_));
    }
    SortedPartitionBatch batch;
    ASSIGN_OR_RETURN(
        bool, got,
        ReadNextSortedPartition(
            ctx, sorter_.get(), group_.partition_slots, budget_bytes_,
            part_budget_,
            part_grant_cache_.has_value() ? &*part_grant_cache_ : nullptr,
            *runtime_spilled_, &lookahead_row_, &has_lookahead_, &sorter_eof_,
            &batch, &skew_store_, &skew_store_alive_));
    if (!got) {
      return false;
    }
    runtime_partitions_->fetch_add(1, std::memory_order_relaxed);
    if (batch.skew_seg == kInvalidSpillSegmentId) {
      RecordPeakRows(*runtime_peak_resident_rows_, batch.rows.size());
      RETURN_IF_FAIL(EvalInMemoryPartitionGroup(
          ctx->txn, input_schema_, input_width_, group_, &batch.rows));
      active_mem_rows_ = std::move(batch.rows);
      return true;
    }
    auto stream_or = OpenSkewLastCallStream(
        ctx, batch.skew_seg, batch.skew_rows, input_schema_, input_width_,
        group_, budget_bytes_, &active_skew_seg_);
    if (!stream_or.HasValue()) {
      CleanupActiveSkew();
      return stream_or.GetStatus();
    }
    active_skew_stream_ = stream_or.MoveValue();
    return true;
  }

  Schema input_schema_;
  Schema output_schema_;
  size_t num_outputs_{0};
  size_t input_width_{0};
  size_t base_width_{0};
  std::unique_ptr<ExternalSorter> sorter_;
  OocWindowSink::SpecGroup group_;
  size_t budget_bytes_{0};
  size_t part_budget_{0};
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> guard_;
  std::optional<QueryMemoryGrant::LocalBatchCache> part_grant_cache_;

  std::shared_ptr<std::atomic<bool>> runtime_spilled_;
  std::shared_ptr<std::atomic<uint64_t>> runtime_partitions_;
  std::shared_ptr<std::atomic<size_t>> runtime_peak_resident_rows_;

  bool sorter_eof_{false};
  bool has_lookahead_{false};
  Row lookahead_row_;
  Status fatal_error_{Status::kSuccess};

  std::vector<Row> active_mem_rows_;
  size_t mem_cursor_{0};

  SpillStore* skew_store_{nullptr};
  SpillStore::LifetimeTokenHandle skew_store_alive_;
  SpillSegmentId active_skew_seg_{kInvalidSpillSegmentId};
  std::unique_ptr<SkewCallStream> active_skew_stream_;
  StagedRowTileBuffer pending_out_;
};

// Strips trailing `[seq, keys...]` columns when emitting from a restore-order
// `ExternalSorter` (used when `preserve_input_order` is true and rows were
// reordered by PARTITION BY / ORDER BY in OOC mode).
class WindowRestoredOrderSource final : public PipelineSource {
 public:
  WindowRestoredOrderSource(
      Schema output_schema, size_t num_outputs,
      std::unique_ptr<ExternalSorter> sorter,
      std::optional<QueryMemoryGrant::ActiveConsumerGuard> guard,
      std::shared_ptr<std::atomic<bool>> runtime_spilled,
      std::shared_ptr<std::atomic<uint64_t>> runtime_partitions,
      std::shared_ptr<std::atomic<size_t>> runtime_peak_resident_rows)
      : output_schema_(std::move(output_schema)),
        num_outputs_(num_outputs),
        base_width_(output_schema_.ColumnCount()),
        sorter_(std::move(sorter)),
        guard_(std::move(guard)),
        runtime_spilled_(std::move(runtime_spilled)),
        runtime_partitions_(std::move(runtime_partitions)),
        runtime_peak_resident_rows_(std::move(runtime_peak_resident_rows)) {}

  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override {
    out->Reset();
    if (max_rows == 0) {
      return false;
    }
    if (!pending_out_.Empty()) {
      ASSIGN_OR_RETURN(
          size_t, committed,
          pending_out_.Flush(arena, out, max_rows, &output_schema_));
      return committed > 0;
    }
    if (eof_) {
      pending_out_.Release();
      return false;
    }
    const uint32_t cap = ClampWindowTileRows(max_rows);
    RETURN_IF_FAIL(pending_out_.Reserve(cap));
    while (pending_out_.Size() < cap) {
      if ((pending_out_.Size() & 4095U) == 0) {
        RETURN_IF_FAIL(CheckOocCancel(ctx));
      }
      Row r;
      ASSIGN_OR_RETURN(bool, got, sorter_->NextRow(&r));
      if (!got) {
        eof_ = true;
        sorter_.reset();
        guard_.reset();
        break;
      }
      RETURN_IF_FAIL(pending_out_.Push(TrimToWidth(std::move(r), base_width_)));
    }
    if (pending_out_.Empty()) {
      pending_out_.Release();
      return false;
    }
    ASSIGN_OR_RETURN(size_t, committed,
                     pending_out_.Flush(arena, out, max_rows, &output_schema_));
    return committed > 0;
  }

  void DumpExplain(std::ostream& out, int indent) const override {
    DumpWindowExplainStats(out, indent, num_outputs_,
                           runtime_spilled_->load(std::memory_order_relaxed),
                           runtime_partitions_, runtime_peak_resident_rows_);
  }

  [[nodiscard]] std::string Describe() const override { return "Window"; }

 private:
  Schema output_schema_;
  size_t num_outputs_{0};
  size_t base_width_{0};
  std::unique_ptr<ExternalSorter> sorter_;
  bool eof_{false};
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> guard_;
  std::shared_ptr<std::atomic<bool>> runtime_spilled_;
  std::shared_ptr<std::atomic<uint64_t>> runtime_partitions_;
  std::shared_ptr<std::atomic<size_t>> runtime_peak_resident_rows_;
  StagedRowTileBuffer pending_out_;
};

// Drains ONE completed sorted group `g` (using OocWindowStreamSource internally
// for partition splitting & skew handling) into a downstream ExternalSorter
// (either group `g + 1` or the final `orig_seq` restore sorter).
Status DrainSortedGroupIntoSorter(
    PipelineContext& ctx, const Schema& input_schema, size_t input_width,
    size_t base_width, ExternalSorter* src_sorter,
    const OocWindowSink::SpecGroup& cur_group, size_t budget_bytes,
    const std::shared_ptr<std::atomic<bool>>& runtime_spilled,
    const std::shared_ptr<std::atomic<uint64_t>>& runtime_partitions,
    const std::shared_ptr<std::atomic<size_t>>& runtime_peak_resident_rows,
    const std::optional<OocWindowSink::SpecGroup>& next_group,
    ExternalSorter* dst_sorter) {
  Row next_row;
  bool have_next = false;
  bool eof = false;
  const size_t part_budget =
      std::max<size_t>(kMinWindowMemBudget, budget_bytes / 2);

  auto forward_row = [&](Row&& full_row) -> Status {
    const auto seq =
        static_cast<uint64_t>(full_row[base_width].value.int_value);
    if (next_group.has_value()) {
      return EncodeRowForGroup(ctx.txn, input_schema, std::move(full_row),
                               base_width, seq, *next_group, dst_sorter);
    }
    // Restoring original order by `base_width` (seq):
    full_row.values_.resize(base_width + 1);
    return dst_sorter->AddRow(std::move(full_row));
  };

  while (!eof) {
    RETURN_IF_FAIL(ctx.CheckCancelled());
    QueryMemoryGrant::LocalBatchCache part_cache(
        &ctx.grant, ComputeOocGrantRefillBytes(budget_bytes));
    SortedPartitionBatch batch;
    ASSIGN_OR_RETURN(
        bool, got_part,
        ReadNextSortedPartition(&ctx, src_sorter, cur_group.partition_slots,
                                budget_bytes, part_budget, &part_cache,
                                *runtime_spilled, &next_row, &have_next, &eof,
                                &batch));
    if (!got_part) {
      break;
    }
    runtime_partitions->fetch_add(1, std::memory_order_relaxed);
    if (batch.skew_seg == kInvalidSpillSegmentId) {
      RecordPeakRows(*runtime_peak_resident_rows, batch.rows.size());
      RETURN_IF_FAIL(EvalInMemoryPartitionGroup(
          ctx.txn, input_schema, input_width, cur_group, &batch.rows));
      for (Row& r : batch.rows) {
        RETURN_IF_FAIL(forward_row(std::move(r)));
      }
      part_cache.ReleaseAll();
      continue;
    }
    part_cache.ReleaseAll();
    SpillSegmentId active_seg = kInvalidSpillSegmentId;
    const ScopeExit drop_active([&]() noexcept {
      if (active_seg != kInvalidSpillSegmentId) {
        ctx.spill_store.DropSegment(active_seg);
      }
    });
    ASSIGN_OR_RETURN(std::unique_ptr<SkewCallStream>, stream,
                     OpenSkewLastCallStream(
                         &ctx, batch.skew_seg, batch.skew_rows, input_schema,
                         input_width, cur_group, budget_bytes, &active_seg));
    const size_t target_slot = input_width + cur_group.calls.back().output_idx;
    Row r;
    Value v;
    size_t emit_iter = 0;
    while (true) {
      if ((emit_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(ctx.CheckCancelled());
      }
      ASSIGN_OR_RETURN(bool, has, stream->Next(&r, &v));
      if (!has) {
        break;
      }
      if (target_slot < r.values_.size()) {
        r.values_[target_slot] = std::move(v);
      }
      RETURN_IF_FAIL(forward_row(std::move(r)));
    }
  }
  return Status::kSuccess;
}

bool CanReusePartitionPrefix(const OocWindowSink::SpecGroup& prev,
                             const OocWindowSink::SpecGroup& next,
                             size_t input_width) noexcept {
  if (!next.order_by.empty() || !next.computed_keys.empty() ||
      next.partition_slots.size() > prev.partition_slots.size()) {
    return false;
  }
  for (size_t i = 0; i < next.partition_slots.size(); ++i) {
    if (next.partition_slots[i] >= input_width ||
        next.partition_slots[i] != prev.partition_slots[i]) {
      return false;
    }
  }
  return std::ranges::all_of(next.calls, [](const auto& cs) {
    return IsPeerOrderInvariantWindowCall(*cs.expr);
  });
}

// R17: Evaluates `cur_group` and an immediately-following unordered
// partition-prefix `reused_group` in a single pass over `src_sorter`'s sorted
// stream, avoiding an intermediate ExternalSorter when each outer partition
// fits in `part_budget`.
Status DrainPrefixReusedPairIntoSorter(
    PipelineContext& ctx, const Schema& input_schema, size_t input_width,
    size_t base_width, ExternalSorter* src_sorter,
    const OocWindowSink::SpecGroup& cur_group,
    const OocWindowSink::SpecGroup& reused_group, size_t budget_bytes,
    const std::shared_ptr<std::atomic<bool>>& runtime_spilled,
    const std::shared_ptr<std::atomic<uint64_t>>& runtime_partitions,
    const std::shared_ptr<std::atomic<size_t>>& runtime_peak_resident_rows,
    const std::optional<OocWindowSink::SpecGroup>& next_group,
    ExternalSorter* dst_sorter) {
  Row next_row;
  bool have_next = false;
  bool eof = false;
  const size_t part_budget =
      std::max<size_t>(kMinWindowMemBudget, budget_bytes / 2);
  const bool always_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();

  auto forward_row = [&](Row&& full_row) -> Status {
    const auto seq =
        static_cast<uint64_t>(full_row[base_width].value.int_value);
    if (next_group.has_value()) {
      return EncodeRowForGroup(ctx.txn, input_schema, std::move(full_row),
                               base_width, seq, *next_group, dst_sorter);
    }
    full_row.values_.resize(base_width + 1);
    return dst_sorter->AddRow(std::move(full_row));
  };

  std::vector<Value> outer_key;
  bool have_outer_key = false;
  std::vector<Row> outer_rows;
  size_t outer_bytes = 0;
  std::unique_ptr<ExternalSorter> outer_fallback;
  QueryMemoryGrant::LocalBatchCache outer_cache(
      &ctx.grant, ComputeOocGrantRefillBytes(budget_bytes));

  auto flush_outer = [&]() -> Status {
    if (outer_fallback != nullptr) {
      RETURN_IF_FAIL(outer_fallback->Finish());
      if (outer_fallback->Spilled()) {
        runtime_spilled->store(true, std::memory_order_relaxed);
      }
      RETURN_IF_FAIL(DrainSortedGroupIntoSorter(
          ctx, input_schema, input_width, base_width, outer_fallback.get(),
          reused_group, budget_bytes, runtime_spilled, runtime_partitions,
          runtime_peak_resident_rows, next_group, dst_sorter));
      outer_fallback.reset();
    } else if (!outer_rows.empty()) {
      RecordPeakRows(*runtime_peak_resident_rows, outer_rows.size());
      runtime_partitions->fetch_add(1, std::memory_order_relaxed);
      RETURN_IF_FAIL(EvalInMemoryPartitionGroup(
          ctx.txn, input_schema, input_width, reused_group, &outer_rows));
      size_t emit_outer_iter = 0;
      for (Row& r : outer_rows) {
        if ((emit_outer_iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(ctx.CheckCancelled());
        }
        RETURN_IF_FAIL(forward_row(std::move(r)));
      }
      std::vector<Row>().swap(outer_rows);
    }
    outer_bytes = 0;
    outer_cache.ReleaseAll();
    have_outer_key = false;
    return Status::kSuccess;
  };

  auto push_outer_row = [&](Row&& r) -> Status {
    std::vector<Value> key = ExtractKeys(r, reused_group.partition_slots);
    if (have_outer_key && !SamePartitionTuple(outer_key, key)) {
      RETURN_IF_FAIL(flush_outer());
    }
    if (!have_outer_key) {
      outer_key = std::move(key);
      have_outer_key = true;
    }
    if (outer_fallback == nullptr) {
      const size_t rb = EstimateRowMemoryBytes(r);
      const bool fits = !always_spill &&
                        !WillAddExceed(outer_bytes, rb, part_budget) &&
                        outer_cache.Reserve(rb);
      if (fits) {
        RETURN_IF_FAIL(RunAllocSafeWithRollback(
            [&]() -> Status {
              outer_rows.push_back(std::move(r));
              outer_bytes += rb;
              return Status::kSuccess;
            },
            [&]() noexcept { outer_cache.Release(rb); },
            "OocWindowSink outer_rows out of memory",
            SC::kMemoryLimitExceeded));
        return Status::kSuccess;
      }
      ASSIGN_OR_RETURN(
          std::unique_ptr<ExternalSorter>, fb,
          MakeWindowGroupSorter(&ctx, input_schema, base_width, reused_group,
                                budget_bytes, always_spill));
      outer_fallback = std::move(fb);
      size_t spill_outer_iter = 0;
      for (Row& prev : outer_rows) {
        if ((spill_outer_iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(ctx.CheckCancelled());
        }
        const auto seq =
            static_cast<uint64_t>(prev[base_width].value.int_value);
        RETURN_IF_FAIL(EncodeRowForGroup(ctx.txn, input_schema, std::move(prev),
                                         base_width, seq, reused_group,
                                         outer_fallback.get()));
      }
      std::vector<Row>().swap(outer_rows);
      outer_bytes = 0;
      outer_cache.ReleaseAll();
    }
    const auto seq = static_cast<uint64_t>(r[base_width].value.int_value);
    return EncodeRowForGroup(ctx.txn, input_schema, std::move(r), base_width,
                             seq, reused_group, outer_fallback.get());
  };

  while (!eof) {
    RETURN_IF_FAIL(ctx.CheckCancelled());
    QueryMemoryGrant::LocalBatchCache part_cache(
        &ctx.grant, ComputeOocGrantRefillBytes(budget_bytes));
    SortedPartitionBatch batch;
    ASSIGN_OR_RETURN(
        bool, got_part,
        ReadNextSortedPartition(&ctx, src_sorter, cur_group.partition_slots,
                                budget_bytes, part_budget, &part_cache,
                                *runtime_spilled, &next_row, &have_next, &eof,
                                &batch));
    if (!got_part) {
      break;
    }
    runtime_partitions->fetch_add(1, std::memory_order_relaxed);
    if (batch.skew_seg == kInvalidSpillSegmentId) {
      RecordPeakRows(*runtime_peak_resident_rows, batch.rows.size());
      RETURN_IF_FAIL(EvalInMemoryPartitionGroup(
          ctx.txn, input_schema, input_width, cur_group, &batch.rows));
      part_cache.ReleaseAll();
      size_t push_iter = 0;
      for (Row& r : batch.rows) {
        if ((push_iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(ctx.CheckCancelled());
        }
        RETURN_IF_FAIL(push_outer_row(std::move(r)));
      }
      continue;
    }
    part_cache.ReleaseAll();
    SpillSegmentId active_seg = kInvalidSpillSegmentId;
    const ScopeExit drop_active([&]() noexcept {
      if (active_seg != kInvalidSpillSegmentId) {
        ctx.spill_store.DropSegment(active_seg);
      }
    });
    ASSIGN_OR_RETURN(std::unique_ptr<SkewCallStream>, stream,
                     OpenSkewLastCallStream(
                         &ctx, batch.skew_seg, batch.skew_rows, input_schema,
                         input_width, cur_group, budget_bytes, &active_seg));
    const size_t target_slot = input_width + cur_group.calls.back().output_idx;
    Row r;
    Value v;
    size_t emit_iter = 0;
    while (true) {
      if ((emit_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(ctx.CheckCancelled());
      }
      ASSIGN_OR_RETURN(bool, has, stream->Next(&r, &v));
      if (!has) {
        break;
      }
      if (target_slot < r.values_.size()) {
        r.values_[target_slot] = std::move(v);
      }
      RETURN_IF_FAIL(push_outer_row(std::move(r)));
    }
  }
  return flush_outer();
}

Status AdvanceWindowGroupChain(
    PipelineContext* ctx, const Schema& input_schema, size_t input_width,
    size_t base_cols, const std::vector<OocWindowSink::SpecGroup>& groups,
    size_t half_budget, bool always_spill,
    const std::shared_ptr<std::atomic<bool>>& runtime_spilled,
    const std::shared_ptr<std::atomic<uint64_t>>& runtime_partitions,
    const std::shared_ptr<std::atomic<size_t>>& runtime_peak_resident_rows,
    std::unique_ptr<ExternalSorter>* cur_sorter, bool* restore_on_exit,
    ExternalSorter* final_restore_sorter = nullptr,
    bool* last_group_evaluated = nullptr) {
  if (last_group_evaluated != nullptr) {
    *last_group_evaluated = false;
  }
  for (size_t g = 0; g + 1 < groups.size(); ++g) {
    RETURN_IF_FAIL(ctx->CheckCancelled());
    if (CanReusePartitionPrefix(groups[g], groups[g + 1], input_width)) {
      if (g + 2 < groups.size()) {
        ASSIGN_OR_RETURN(
            std::unique_ptr<ExternalSorter>, next_sorter,
            MakeWindowGroupSorter(ctx, input_schema, base_cols, groups[g + 2],
                                  half_budget, always_spill));
        *restore_on_exit = false;
        RETURN_IF_FAIL(DrainPrefixReusedPairIntoSorter(
            *ctx, input_schema, input_width, base_cols, cur_sorter->get(),
            groups[g], groups[g + 1], half_budget, runtime_spilled,
            runtime_partitions, runtime_peak_resident_rows, groups[g + 2],
            next_sorter.get()));
        cur_sorter->reset();
        RETURN_IF_FAIL(next_sorter->Finish());
        if (next_sorter->Spilled()) {
          runtime_spilled->store(true, std::memory_order_relaxed);
        }
        *cur_sorter = std::move(next_sorter);
        ++g;
        continue;
      }
      if (final_restore_sorter != nullptr) {
        *restore_on_exit = false;
        RETURN_IF_FAIL(DrainPrefixReusedPairIntoSorter(
            *ctx, input_schema, input_width, base_cols, cur_sorter->get(),
            groups[g], groups[g + 1], half_budget, runtime_spilled,
            runtime_partitions, runtime_peak_resident_rows, std::nullopt,
            final_restore_sorter));
        cur_sorter->reset();
        if (last_group_evaluated != nullptr) {
          *last_group_evaluated = true;
        }
        return Status::kSuccess;
      }
    }
    ASSIGN_OR_RETURN(
        std::unique_ptr<ExternalSorter>, next_sorter,
        MakeWindowGroupSorter(ctx, input_schema, base_cols, groups[g + 1],
                              half_budget, always_spill));
    *restore_on_exit = false;
    RETURN_IF_FAIL(DrainSortedGroupIntoSorter(
        *ctx, input_schema, input_width, base_cols, cur_sorter->get(),
        groups[g], half_budget, runtime_spilled, runtime_partitions,
        runtime_peak_resident_rows, groups[g + 1], next_sorter.get()));
    cur_sorter->reset();
    RETURN_IF_FAIL(next_sorter->Finish());
    if (next_sorter->Spilled()) {
      runtime_spilled->store(true, std::memory_order_relaxed);
    }
    *cur_sorter = std::move(next_sorter);
  }
  return Status::kSuccess;
}

template <typename TopKState>
Status DrainTopKStateToSorter(
    PipelineContext* ctx, const Schema& input_schema, size_t num_outputs,
    const OocWindowSink::SpecGroup& group, size_t budget_bytes,
    std::unique_ptr<TopKState>* topk_state,
    std::unique_ptr<ExternalSorter>* sorter_out, size_t* buffered_bytes,
    std::optional<QueryMemoryGrant::LocalBatchCache>* grant_cache,
    bool* ooc_mode, bool* worker_spilled, std::atomic<bool>* runtime_spilled) {
  if (*ooc_mode) {
    return Status::kSuccess;
  }
  const size_t base_cols = input_schema.ColumnCount() + num_outputs;
  ASSIGN_OR_RETURN(std::unique_ptr<ExternalSorter>, local_sorter,
                   MakeWindowGroupSorter(
                       ctx, input_schema, base_cols, group, budget_bytes,
                       ProcessMemoryBudget::Global().AlwaysSpillEnabled()));
  if (*topk_state != nullptr) {
    (*topk_state)->ReleaseDensePart(buffered_bytes, grant_cache);
    RETURN_IF_FAIL(local_sorter->MergeKeyOrders((*topk_state)->order_specs,
                                                group.partition_by.size()));
    RETURN_IF_FAIL((*topk_state)->DrainToSorter(ctx, local_sorter.get()));
    topk_state->reset();
  }
  if (local_sorter->Spilled()) {
    if (worker_spilled != nullptr) {
      *worker_spilled = true;
    }
    if (runtime_spilled != nullptr) {
      runtime_spilled->store(true, std::memory_order_relaxed);
    }
  }
  *sorter_out = std::move(local_sorter);
  *buffered_bytes = 0;
  if (grant_cache->has_value()) {
    (*grant_cache)->ReleaseAll();
  }
  *ooc_mode = true;
  return Status::kSuccess;
}

Status EvaluateWindowOutputsOnRows(
    TransactionContext& txn, const Schema& input_schema,
    const std::vector<NamedExpression>& outputs, std::vector<Row>* rows,
    const std::function<bool(size_t)>& charge_output_bytes = {},
    bool* exceeded_budget = nullptr) {
  if (exceeded_budget != nullptr) {
    *exceeded_budget = false;
  }
  if (rows->empty() || outputs.empty()) {
    return Status::kSuccess;
  }
  std::vector<const WindowFunctionCallExpression*> calls;
  calls.reserve(outputs.size());
  for (const NamedExpression& item : outputs) {
    calls.push_back(&item.expression->AsWindowFunctionCallExpression());
  }
  ASSIGN_OR_RETURN(std::vector<std::vector<Value>>, computed_cols,
                   ComputeWindowValues(txn, input_schema, calls, *rows));
  if (charge_output_bytes) {
    size_t added_bytes = 0;
    for (const auto& col : computed_cols) {
      for (const Value& v : col) {
        added_bytes =
            SaturatingAddSize(added_bytes, EstimateValueMemoryBytes(v));
      }
    }
    if (!charge_output_bytes(added_bytes)) {
      if (exceeded_budget != nullptr) {
        *exceeded_budget = true;
      }
      return Status::kSuccess;
    }
  }
  const size_t target_width = input_schema.ColumnCount() + outputs.size();
  for (size_t i = 0; i < rows->size(); ++i) {
    if (outputs.size() > 1) {
      (*rows)[i].values_.reserve(target_width);
    }
    for (auto& col : computed_cols) {
      (*rows)[i].values_.push_back(std::move(col[i]));
    }
  }
  return Status::kSuccess;
}

Status EvaluateWindowOutputsWithinBudget(
    TransactionContext& txn, const Schema& input_schema,
    const std::vector<NamedExpression>& outputs, std::vector<Row>* rows,
    size_t* bytes_counter, size_t budget_bytes,
    std::optional<QueryMemoryGrant::LocalBatchCache>* grant_cache,
    bool* exceeded) {
  auto charge_outputs = [&](size_t added_bytes) -> bool {
    if (WillAddExceed(*bytes_counter, added_bytes, budget_bytes)) {
      return false;
    }
    if (grant_cache->has_value() && !(*grant_cache)->Reserve(added_bytes)) {
      return false;
    }
    *bytes_counter += added_bytes;
    return true;
  };
  return EvaluateWindowOutputsOnRows(txn, input_schema, outputs, rows,
                                     charge_outputs, exceeded);
}

Status PackRowSliceToPinnedTile(const Schema& output_schema,
                                std::span<const Row> slice, TileView* out) {
  out->Reset();
  const size_t est =
      slice.size() * std::max<size_t>(1, output_schema.ColumnCount()) * 16;
  const size_t init_slab =
      std::clamp<size_t>(est, kTileAlignBytes, TileArena::kMaxGrowthSlabBytes);
  TileArena owned(nullptr, TileArenaBilling::kExternallyAccounted, init_slab);
  TileView tile;
  RETURN_IF_FAIL(PackRowSpanToTile(output_schema, slice, owned, &tile));
  ASSIGN_OR_RETURN(BufferPin, pin, owned.FreezeToPin());
  if (pin) {
    tile.AddPin(std::move(pin));
  }
  *out = std::move(tile);
  return Status::kSuccess;
}

}  // namespace

struct OocWindowSink::RankingTopKState {
  static constexpr uint64_t kMinDensePartSpan = 256;
  static constexpr uint64_t kDefaultDensePartSpan = 4096;
  static constexpr uint64_t kHardMaxDensePartSpan = 32768;
  // Dense mode starts with at most the NULL heap and assigns one ID per
  // in-range key. Only this bounded directory may narrow a heap position.
  using DenseId = uint16_t;
  static constexpr DenseId kEmptyPart = std::numeric_limits<DenseId>::max();
  static_assert(kHardMaxDensePartSpan < kEmptyPart);

  [[nodiscard]] static constexpr size_t ChooseDensePartSpan(
      size_t in_mem_budget) noexcept {
    if (in_mem_budget == 0) {
      return static_cast<size_t>(kDefaultDensePartSpan);
    }
    const uint64_t max_slots =
        static_cast<uint64_t>(in_mem_budget / 8U) / sizeof(DenseId);
    if (max_slots < kMinDensePartSpan) {
      return 0;
    }
    const uint64_t capped =
        std::min<uint64_t>(max_slots, kHardMaxDensePartSpan);
    return static_cast<size_t>(std::bit_floor(capped));
  }

  enum class FastKey0Kind : uint8_t {
    kNone = 0,
    kNull = 1,
    kInt64 = 2,
    kDate = 3,
    kDouble = 4,
    kTime = 5,
  };

  struct Entry {
    Row full_row;
    uint32_t col_slot{0};
    uint64_t seq{0};
    size_t row_bytes{0};
    int64_t fast_i64{0};
    double fast_f64{0.0};
    FastKey0Kind fast_kind{FastKey0Kind::kNone};
  };
  struct PartHeap {
    std::vector<Entry> rows;
    // Dense mode: rows are appended unordered; after a compaction the entry
    // at `dense_boundary` carries the limit-th distinct key.
    size_t dense_boundary{kNoBoundary};
    size_t dense_compact_at{0};
  };

  struct ColumnBuf {
    ValueType type{VT::kNull};
    bool is_unsigned{false};
    Collation collation{Collation::kNone};
    DecimalLayout dec_layout{DecimalLayout::kNone};
    uint8_t dec_precision{0};
    uint8_t dec_scale{0};
    size_t elem_bytes{0};
    std::vector<uint8_t> is_null;
    std::vector<int64_t> i64;
    std::vector<double> f64;
    std::vector<TimestampValue> ts;
    std::vector<IntervalValue> iv;
    std::vector<Numeric128> num;
    std::vector<StringSlice> slices;
  };

  // Grant-billed, slot-reusable columnar buffer for RankingTopKState entries.
  // Eliminates `TileView::RowAt()` on accepted candidates and emits `TileView`s
  // directly from SoA columns during `FinalizeRankingTopK`.
  struct ColumnStore {
    std::vector<ColumnBuf> cols;
    std::vector<uint32_t> free_slots;
    StringArena str_arena;
    uint32_t slot_count{0};
    size_t fixed_row_bytes{0};
    size_t live_str_bytes{0};
    size_t arena_charged_bytes{0};
    bool has_varlen{false};

    bool InitFromSchema(const Schema& schema) {
      cols.clear();
      cols.reserve(schema.ColumnCount());
      fixed_row_bytes = sizeof(Entry);
      has_varlen = false;
      for (size_t c = 0; c < schema.ColumnCount(); ++c) {
        const Column& sc = schema.GetColumn(c);
        ColumnBuf cb;
        cb.type = sc.Type();
        cb.is_unsigned = sc.IsUnsigned();
        cb.collation = static_cast<Collation>(sc.GetCollation());
        switch (cb.type) {
          case VT::kNull:
            cb.elem_bytes = 0;
            break;
          case VT::kInt64:
          case VT::kDate:
          case VT::kTime:
            cb.elem_bytes = sizeof(int64_t);
            break;
          case VT::kDouble:
            cb.elem_bytes = sizeof(double);
            break;
          case VT::kTimestamp:
          case VT::kDatetime:
            cb.elem_bytes = sizeof(TimestampValue);
            break;
          case VT::kInterval:
            cb.elem_bytes = sizeof(IntervalValue);
            break;
          case VT::kVarChar:
          case VT::kBytes:
            if (sc.IsVector()) return false;
            cb.elem_bytes = sizeof(StringSlice);
            has_varlen = true;
            break;
          case VT::kNumeric: {
            uint8_t s = 0;
            const DecimalLayout dl = DeclaredDecimalLayout(sc, &s);
            if (dl == DecimalLayout::kNone) return false;
            cb.dec_layout = dl;
            cb.dec_precision = sc.NumericPrecision();
            cb.dec_scale = s;
            cb.elem_bytes = sizeof(Numeric128);
            break;
          }
          default:
            return false;
        }
        fixed_row_bytes += 1 + cb.elem_bytes;
        cols.push_back(std::move(cb));
      }
      return true;
    }

    [[nodiscard]] bool CanConsumeTile(const TileView& input) const noexcept {
      if (input.ColumnCount() != cols.size()) return false;
      const uint32_t pr_n = input.PhysicalSize();
      for (size_t c = 0; c < cols.size(); ++c) {
        const ColumnBuf& cb = cols[c];
        const TileColumnView& cv = input.Col(c);
        if (cv.phys_rows != pr_n || cv.is_heterogeneous ||
            cv.encoding == TileEncoding::kRowRef || cv.has_mixed_collation ||
            cv.is_json || cv.is_bool) {
          return false;
        }
        if (cv.logical_type == VT::kNull ||
            cv.phys_type.kind == PhysTypeKind::kNull) {
          continue;
        }
        if (cv.logical_type != cb.type) return false;
        switch (cb.type) {
          case VT::kNull:
            return false;
          case VT::kInt64:
            if (cv.IsUnsigned() != cb.is_unsigned ||
                !tile_detail::IsIntLikePhysKind(cv.phys_type.kind)) {
              return false;
            }
            break;
          case VT::kDate:
          case VT::kTime:
            if (!tile_detail::IsIntLikePhysKind(cv.phys_type.kind)) {
              return false;
            }
            break;
          case VT::kDouble:
            if (cv.phys_type.kind != PhysTypeKind::kF64) return false;
            break;
          case VT::kTimestamp:
          case VT::kDatetime:
            if (cv.phys_type.kind != PhysTypeKind::kTs128) return false;
            break;
          case VT::kInterval:
            if (cv.phys_type.kind != PhysTypeKind::kInterval24) return false;
            break;
          case VT::kVarChar:
          case VT::kBytes:
            if (cv.phys_type.kind != PhysTypeKind::kSlice16 ||
                cv.collation != cb.collation) {
              return false;
            }
            break;
          case VT::kNumeric:
            if (cb.dec_layout == DecimalLayout::kDec64 &&
                cv.phys_type.kind == PhysTypeKind::kDec64 &&
                cv.phys_type.scale == cb.dec_scale) {
              break;
            }
            if (cb.dec_layout == DecimalLayout::kDec128 &&
                cv.phys_type.kind == PhysTypeKind::kDec128 &&
                cv.phys_type.scale == cb.dec_scale) {
              break;
            }
            return false;
          default:
            return false;
        }
      }
      return true;
    }

    [[nodiscard]] size_t ChargedTotalBytes() const noexcept {
      return (static_cast<size_t>(slot_count) * fixed_row_bytes) +
             arena_charged_bytes;
    }

    [[nodiscard]] bool CanCompactArena() const noexcept {
      return has_varlen && arena_charged_bytes > 65536 &&
             arena_charged_bytes > (live_str_bytes * 4) + 65536;
    }

    void ReleaseSlot(uint32_t slot, size_t str_bytes) noexcept {
      free_slots.push_back(slot);
      live_str_bytes =
          live_str_bytes > str_bytes ? (live_str_bytes - str_bytes) : 0;
    }

    void Clear() noexcept {
      cols.clear();
      std::vector<uint32_t>().swap(free_slots);
      str_arena.Clear();
      slot_count = 0;
      live_str_bytes = 0;
      arena_charged_bytes = 0;
    }

    StringSlice StoreSliceBytes(std::string_view sv) {
      if (sv.size() <= StringSlice::kInlineLimit) {
        return StringSlice::MakeInline(sv);
      }
      const char* ptr = str_arena.Store(sv);
      return StringSlice::MakePointer(ptr, static_cast<uint32_t>(sv.size()));
    }

    bool WriteTileRow(const TileView& input, uint32_t phys_r,
                      std::optional<uint32_t> reuse_slot, uint32_t* out_slot,
                      size_t* out_str_bytes, size_t* buffered_bytes,
                      size_t in_mem_budget,
                      std::optional<QueryMemoryGrant::LocalBatchCache>* cache) {
      const bool reusing = reuse_slot.has_value() || !free_slots.empty();
      const size_t slot_delta = reusing ? 0 : fixed_row_bytes;
      size_t str_delta = 0;
      size_t entry_str_bytes = 0;
      if (has_varlen && phys_r != kNullRowIndex) {
        StringArena::AppendCursor cur = str_arena.Cursor();
        for (size_t c = 0; c < cols.size(); ++c) {
          const ColumnBuf& cb = cols[c];
          if (cb.type != VT::kVarChar && cb.type != VT::kBytes) continue;
          const TileColumnView& cv = input.Col(c);
          if (cv.logical_type == VT::kNull ||
              cv.phys_type.kind == PhysTypeKind::kNull ||
              cv.IsNullPhysical(phys_r)) {
            continue;
          }
          const uint32_t len =
              tile_detail::ReadSlicePhysical(cv, phys_r).length;
          if (len > StringSlice::kInlineLimit) {
            entry_str_bytes += len;
            str_delta = SaturatingAddSize(str_delta, cur.Consume(len));
          }
        }
      }
      const size_t total_delta = SaturatingAddSize(slot_delta, str_delta);
      if (total_delta > 0 &&
          (WillAddExceed(*buffered_bytes, total_delta, in_mem_budget) ||
           (cache->has_value() && !(*cache)->Reserve(total_delta)))) {
        return false;
      }
      uint32_t slot = 0;
      bool append = false;
      if (reuse_slot.has_value()) {
        slot = *reuse_slot;
      } else if (!free_slots.empty()) {
        slot = free_slots.back();
        free_slots.pop_back();
      } else {
        slot = slot_count++;
        append = true;
      }
      for (size_t c = 0; c < cols.size(); ++c) {
        ColumnBuf& cb = cols[c];
        const TileColumnView& cv = input.Col(c);
        const bool is_null = phys_r == kNullRowIndex ||
                             cv.logical_type == VT::kNull ||
                             cv.phys_type.kind == PhysTypeKind::kNull ||
                             cv.IsNullPhysical(phys_r);
        if (append) {
          cb.is_null.push_back(is_null ? 1 : 0);
          switch (cb.type) {
            case VT::kNull:
              break;
            case VT::kInt64:
            case VT::kDate:
            case VT::kTime:
              cb.i64.push_back(
                  is_null ? 0 : tile_detail::ReadIntPhysical(cv, phys_r));
              break;
            case VT::kDouble:
              cb.f64.push_back(
                  is_null ? 0.0 : tile_detail::ReadDoublePhysical(cv, phys_r));
              break;
            case VT::kTimestamp:
            case VT::kDatetime:
              cb.ts.push_back(
                  is_null ? TimestampValue{}
                          : tile_detail::ReadTimestampPhysical(cv, phys_r));
              break;
            case VT::kInterval:
              cb.iv.push_back(
                  is_null ? IntervalValue{}
                          : tile_detail::ReadIntervalPhysical(cv, phys_r));
              break;
            case VT::kNumeric:
              cb.num.push_back(
                  is_null ? Numeric128{}
                          : tile_detail::ReadNumericPhysical(cv, phys_r));
              break;
            case VT::kVarChar:
            case VT::kBytes:
              cb.slices.push_back(
                  is_null
                      ? StringSlice{}
                      : StoreSliceBytes(
                            tile_detail::ReadSlicePhysical(cv, phys_r).View()));
              break;
            default:
              break;
          }
        } else {
          cb.is_null[slot] = is_null ? 1 : 0;
          if (!is_null) {
            switch (cb.type) {
              case VT::kNull:
                break;
              case VT::kInt64:
              case VT::kDate:
              case VT::kTime:
                cb.i64[slot] = tile_detail::ReadIntPhysical(cv, phys_r);
                break;
              case VT::kDouble:
                cb.f64[slot] = tile_detail::ReadDoublePhysical(cv, phys_r);
                break;
              case VT::kTimestamp:
              case VT::kDatetime:
                cb.ts[slot] = tile_detail::ReadTimestampPhysical(cv, phys_r);
                break;
              case VT::kInterval:
                cb.iv[slot] = tile_detail::ReadIntervalPhysical(cv, phys_r);
                break;
              case VT::kNumeric:
                cb.num[slot] = tile_detail::ReadNumericPhysical(cv, phys_r);
                break;
              case VT::kVarChar:
              case VT::kBytes:
                cb.slices[slot] = StoreSliceBytes(
                    tile_detail::ReadSlicePhysical(cv, phys_r).View());
                break;
              default:
                break;
            }
          }
        }
      }
      *buffered_bytes += total_delta;
      arena_charged_bytes += str_delta;
      live_str_bytes += entry_str_bytes;
      *out_slot = slot;
      *out_str_bytes = entry_str_bytes;
      return true;
    }

    bool CopySlotFrom(const ColumnStore& src, uint32_t src_slot,
                      uint32_t* out_slot, size_t* out_str_bytes,
                      size_t* buffered_bytes, size_t in_mem_budget,
                      std::optional<QueryMemoryGrant::LocalBatchCache>* cache) {
      const bool reusing = !free_slots.empty();
      const size_t slot_delta = reusing ? 0 : fixed_row_bytes;
      size_t str_delta = 0;
      size_t entry_str_bytes = 0;
      if (has_varlen) {
        StringArena::AppendCursor cur = str_arena.Cursor();
        for (size_t c = 0; c < cols.size(); ++c) {
          const ColumnBuf& sc = src.cols[c];
          if ((sc.type != VT::kVarChar && sc.type != VT::kBytes) ||
              sc.is_null[src_slot] != 0) {
            continue;
          }
          const uint32_t len = sc.slices[src_slot].length;
          if (len > StringSlice::kInlineLimit) {
            entry_str_bytes += len;
            str_delta = SaturatingAddSize(str_delta, cur.Consume(len));
          }
        }
      }
      const size_t total_delta = SaturatingAddSize(slot_delta, str_delta);
      if (total_delta > 0 &&
          (WillAddExceed(*buffered_bytes, total_delta, in_mem_budget) ||
           (cache->has_value() && !(*cache)->Reserve(total_delta)))) {
        return false;
      }
      uint32_t slot = 0;
      bool append = false;
      if (reusing) {
        slot = free_slots.back();
        free_slots.pop_back();
      } else {
        slot = slot_count++;
        append = true;
      }
      for (size_t c = 0; c < cols.size(); ++c) {
        ColumnBuf& dst_c = cols[c];
        const ColumnBuf& src_c = src.cols[c];
        const uint8_t nbit = src_c.is_null[src_slot];
        if (append) {
          dst_c.is_null.push_back(nbit);
          switch (dst_c.type) {
            case VT::kNull:
              break;
            case VT::kInt64:
            case VT::kDate:
            case VT::kTime:
              dst_c.i64.push_back(src_c.i64[src_slot]);
              break;
            case VT::kDouble:
              dst_c.f64.push_back(src_c.f64[src_slot]);
              break;
            case VT::kTimestamp:
            case VT::kDatetime:
              dst_c.ts.push_back(src_c.ts[src_slot]);
              break;
            case VT::kInterval:
              dst_c.iv.push_back(src_c.iv[src_slot]);
              break;
            case VT::kNumeric:
              dst_c.num.push_back(src_c.num[src_slot]);
              break;
            case VT::kVarChar:
            case VT::kBytes:
              dst_c.slices.push_back(
                  nbit != 0 ? StringSlice{}
                            : StoreSliceBytes(src_c.slices[src_slot].View()));
              break;
            default:
              break;
          }
        } else {
          dst_c.is_null[slot] = nbit;
          if (nbit == 0) {
            switch (dst_c.type) {
              case VT::kNull:
                break;
              case VT::kInt64:
              case VT::kDate:
              case VT::kTime:
                dst_c.i64[slot] = src_c.i64[src_slot];
                break;
              case VT::kDouble:
                dst_c.f64[slot] = src_c.f64[src_slot];
                break;
              case VT::kTimestamp:
              case VT::kDatetime:
                dst_c.ts[slot] = src_c.ts[src_slot];
                break;
              case VT::kInterval:
                dst_c.iv[slot] = src_c.iv[src_slot];
                break;
              case VT::kNumeric:
                dst_c.num[slot] = src_c.num[src_slot];
                break;
              case VT::kVarChar:
              case VT::kBytes:
                dst_c.slices[slot] =
                    StoreSliceBytes(src_c.slices[src_slot].View());
                break;
              default:
                break;
            }
          }
        }
      }
      *buffered_bytes += total_delta;
      arena_charged_bytes += str_delta;
      live_str_bytes += entry_str_bytes;
      *out_slot = slot;
      *out_str_bytes = entry_str_bytes;
      return true;
    }

    [[nodiscard]] Value ReadValue(uint32_t slot, size_t c) const {
      if (c >= cols.size()) return Value();
      const ColumnBuf& cb = cols[c];
      if (cb.is_null[slot] != 0) return Value();
      switch (cb.type) {
        case VT::kNull:
          return Value();
        case VT::kInt64: {
          Value v(cb.i64[slot]);
          if (cb.is_unsigned) v.SetUnsigned();
          return v;
        }
        case VT::kDate:
          return Value::DateFromDays(cb.i64[slot]);
        case VT::kTime:
          return Value::TimeFromNanos(cb.i64[slot]);
        case VT::kDouble:
          return Value(cb.f64[slot]);
        case VT::kTimestamp:
          return Value::Timestamp(cb.ts[slot]);
        case VT::kDatetime:
          return Value::Datetime(cb.ts[slot]);
        case VT::kInterval:
          return Value::Interval(cb.iv[slot]);
        case VT::kNumeric:
          return Value::Numeric(cb.num[slot]);
        case VT::kVarChar: {
          Value v(std::string(cb.slices[slot].View()));
          if (cb.collation != Collation::kNone) {
            v.SetCollation(static_cast<uint8_t>(cb.collation));
          }
          return v;
        }
        case VT::kBytes:
          return Value::Bytes(cb.slices[slot].View());
        default:
          return Value();
      }
    }

    [[nodiscard]] Row MaterializeInputRow(uint32_t slot) const {
      std::vector<Value> vals;
      vals.reserve(cols.size());
      for (size_t c = 0; c < cols.size(); ++c) {
        vals.push_back(ReadValue(slot, c));
      }
      return Row(std::move(vals));
    }

    [[nodiscard]] Row MaterializeKeyedRow(uint32_t slot, size_t base_cols,
                                          uint64_t seq) const {
      std::vector<Value> vals;
      vals.reserve(base_cols + 1);
      for (size_t c = 0; c < cols.size(); ++c) {
        vals.push_back(ReadValue(slot, c));
      }
      vals.resize(base_cols);
      vals.emplace_back(static_cast<int64_t>(seq));
      return Row(std::move(vals));
    }

    [[nodiscard]] static int CompareRawDouble(double a, double b,
                                              bool asc) noexcept {
      const bool an = std::isnan(a);
      const bool bn = std::isnan(b);
      const int raw = (an || bn) ? ((an && bn) ? 0 : (an ? -1 : 1))
                                 : ((a < b) ? -1 : (a > b ? 1 : 0));
      return asc ? raw : -raw;
    }

    [[nodiscard]] static int CompareSlotsAcross(const ColumnStore& sa,
                                                uint32_t slot_a,
                                                const ColumnStore& sb,
                                                uint32_t slot_b, size_t c,
                                                const SortKeyOrder& ord) {
      if (c >= sa.cols.size() || c >= sb.cols.size()) return 0;
      const ColumnBuf& ca = sa.cols[c];
      const ColumnBuf& cb = sb.cols[c];
      const bool an = ca.is_null[slot_a] != 0;
      const bool bn = cb.is_null[slot_b] != 0;
      if (an || bn) {
        if (an == bn) return 0;
        return (an == ord.NullsFirst()) ? -1 : 1;
      }
      const bool asc = ord.Ascending();
      switch (ca.type) {
        case VT::kNull:
          return 0;
        case VT::kInt64:
          if (ca.is_unsigned) {
            const auto ua = static_cast<uint64_t>(ca.i64[slot_a]);
            const auto ub = static_cast<uint64_t>(cb.i64[slot_b]);
            const int raw = (ua < ub) ? -1 : (ua > ub ? 1 : 0);
            return asc ? raw : -raw;
          }
          [[fallthrough]];
        case VT::kDate:
        case VT::kTime: {
          const int64_t la = ca.i64[slot_a];
          const int64_t rb = cb.i64[slot_b];
          const int raw = (la < rb) ? -1 : (la > rb ? 1 : 0);
          return asc ? raw : -raw;
        }
        case VT::kDouble:
          return CompareRawDouble(ca.f64[slot_a], cb.f64[slot_b], asc);
        case VT::kTimestamp:
        case VT::kDatetime: {
          const TimestampValue& ta = ca.ts[slot_a];
          const TimestampValue& tb = cb.ts[slot_b];
          const int raw =
              (ta.seconds != tb.seconds)
                  ? (ta.seconds < tb.seconds ? -1 : 1)
                  : (ta.nanos < tb.nanos ? -1 : (ta.nanos > tb.nanos ? 1 : 0));
          return asc ? raw : -raw;
        }
        case VT::kNumeric: {
          const int raw = Numeric128::Compare(ca.num[slot_a], cb.num[slot_b]);
          return asc ? raw : -raw;
        }
        case VT::kBytes: {
          const int raw =
              ca.slices[slot_a].View().compare(cb.slices[slot_b].View());
          const int sgn = raw < 0 ? -1 : (raw > 0 ? 1 : 0);
          return asc ? sgn : -sgn;
        }
        case VT::kVarChar:
          if (ord.KeyCollation() == Collation::kNone &&
              ca.collation == Collation::kNone &&
              cb.collation == Collation::kNone && !HasComplianceEnumRanks()) {
            const int raw =
                ca.slices[slot_a].View().compare(cb.slices[slot_b].View());
            const int sgn = raw < 0 ? -1 : (raw > 0 ? 1 : 0);
            return asc ? sgn : -sgn;
          }
          return ord.Compare(sa.ReadValue(slot_a, c), sb.ReadValue(slot_b, c));
        default:
          return ord.Compare(sa.ReadValue(slot_a, c), sb.ReadValue(slot_b, c));
      }
    }

    [[nodiscard]] int CompareTileCellToSlot(const TileColumnView& cv,
                                            uint32_t phys_r, uint32_t rhs_slot,
                                            size_t c,
                                            const SortKeyOrder& ord) const {
      const ColumnBuf& cb = cols[c];
      const bool an = phys_r == kNullRowIndex || cv.logical_type == VT::kNull ||
                      cv.phys_type.kind == PhysTypeKind::kNull ||
                      cv.IsNullPhysical(phys_r);
      const bool bn = cb.is_null[rhs_slot] != 0;
      if (an || bn) {
        if (an == bn) return 0;
        return (an == ord.NullsFirst()) ? -1 : 1;
      }
      const bool asc = ord.Ascending();
      switch (cb.type) {
        case VT::kNull:
          return 0;
        case VT::kInt64:
          if (cb.is_unsigned) {
            const auto ua =
                static_cast<uint64_t>(tile_detail::ReadIntPhysical(cv, phys_r));
            const auto ub = static_cast<uint64_t>(cb.i64[rhs_slot]);
            const int raw = (ua < ub) ? -1 : (ua > ub ? 1 : 0);
            return asc ? raw : -raw;
          }
          [[fallthrough]];
        case VT::kDate:
        case VT::kTime: {
          const int64_t la = tile_detail::ReadIntPhysical(cv, phys_r);
          const int64_t rb = cb.i64[rhs_slot];
          const int raw = (la < rb) ? -1 : (la > rb ? 1 : 0);
          return asc ? raw : -raw;
        }
        case VT::kDouble:
          return CompareRawDouble(tile_detail::ReadDoublePhysical(cv, phys_r),
                                  cb.f64[rhs_slot], asc);
        case VT::kTimestamp:
        case VT::kDatetime: {
          const TimestampValue ta =
              tile_detail::ReadTimestampPhysical(cv, phys_r);
          const TimestampValue& tb = cb.ts[rhs_slot];
          const int raw =
              (ta.seconds != tb.seconds)
                  ? (ta.seconds < tb.seconds ? -1 : 1)
                  : (ta.nanos < tb.nanos ? -1 : (ta.nanos > tb.nanos ? 1 : 0));
          return asc ? raw : -raw;
        }
        case VT::kNumeric: {
          const int raw = Numeric128::Compare(
              tile_detail::ReadNumericPhysical(cv, phys_r), cb.num[rhs_slot]);
          return asc ? raw : -raw;
        }
        case VT::kBytes: {
          const int raw = tile_detail::ReadSlicePhysical(cv, phys_r)
                              .View()
                              .compare(cb.slices[rhs_slot].View());
          const int sgn = raw < 0 ? -1 : (raw > 0 ? 1 : 0);
          return asc ? sgn : -sgn;
        }
        case VT::kVarChar:
          if (ord.KeyCollation() == Collation::kNone &&
              cb.collation == Collation::kNone &&
              cv.collation == Collation::kNone && !HasComplianceEnumRanks()) {
            const int raw = tile_detail::ReadSlicePhysical(cv, phys_r)
                                .View()
                                .compare(cb.slices[rhs_slot].View());
            const int sgn = raw < 0 ? -1 : (raw > 0 ? 1 : 0);
            return asc ? sgn : -sgn;
          }
          return ord.Compare(cv.ValueAtPhysical(phys_r),
                             ReadValue(rhs_slot, c));
        default:
          return ord.Compare(cv.ValueAtPhysical(phys_r),
                             ReadValue(rhs_slot, c));
      }
    }

    Status EmitPinnedTile(std::span<const uint32_t> slots,
                          std::span<const int64_t> row_nums,
                          std::span<const int64_t> ranks,
                          std::span<const int64_t> dense_ranks,
                          const SpecGroup& grp, size_t num_outputs,
                          const Schema& output_schema, TileView* out) const {
      out->Reset();
      const auto count = static_cast<uint32_t>(slots.size());
      if (count == 0) return Status::kSuccess;
      size_t est = static_cast<size_t>(count) *
                   std::max<size_t>(1, cols.size() + num_outputs) * 16;
      if (has_varlen) {
        for (size_t c = 0; c < cols.size(); ++c) {
          const ColumnBuf& cb = cols[c];
          if (cb.type != VT::kVarChar && cb.type != VT::kBytes) continue;
          for (uint32_t i = 0; i < count; ++i) {
            const uint32_t s = slots[i];
            if (cb.is_null[s] == 0 &&
                cb.slices[s].length > StringSlice::kInlineLimit) {
              est = SaturatingAddSize(est, cb.slices[s].length);
            }
          }
        }
      }
      const size_t init_slab = std::clamp<size_t>(
          est, kTileAlignBytes, TileArena::kMaxGrowthSlabBytes);
      TileArena owned(nullptr, TileArenaBilling::kExternallyAccounted,
                      init_slab);
      std::vector<TileColumnView> out_cols;
      out_cols.reserve(cols.size() + num_outputs);
      for (size_t c = 0; c < cols.size(); ++c) {
        const ColumnBuf& cb = cols[c];
        const Column& sc = output_schema.GetColumn(c);
        TileColumnWriter::Options wopts;
        wopts.collation = cb.collation;
        wopts.precision =
            cb.dec_precision != 0 ? cb.dec_precision : sc.NumericPrecision();
        wopts.zero_null_bitmap = true;
        const PhysType pt = PhysType::FromLogical(cb.type, cb.is_unsigned,
                                                  cb.dec_layout, cb.dec_scale);
        bool any_null = (cb.type == VT::kNull);
        for (uint32_t i = 0; !any_null && i < count; ++i) {
          any_null = (cb.is_null[slots[i]] != 0);
        }
        ASSIGN_OR_RETURN(TileColumnWriter, w,
                         TileColumnWriter::BeginFlat(owned, cb.type, pt, count,
                                                     any_null, wopts));
        uint64_t* nbm = w.NullBitmap();
        uint32_t null_cnt = 0;
        switch (cb.type) {
          case VT::kNull:
            if (nbm != nullptr) {
              tile_detail::SetNullBitRange(nbm, 0, count);
            }
            null_cnt = count;
            break;
          case VT::kInt64:
          case VT::kDate:
          case VT::kTime: {
            auto* dst = w.DataAs<int64_t>();
            for (uint32_t i = 0; i < count; ++i) {
              const uint32_t s = slots[i];
              if (cb.is_null[s] != 0) {
                tile_detail::SetNullBit(nbm, i);
                dst[i] = 0;
                ++null_cnt;
              } else {
                dst[i] = cb.i64[s];
              }
            }
            break;
          }
          case VT::kDouble: {
            auto* dst = w.DataAs<double>();
            for (uint32_t i = 0; i < count; ++i) {
              const uint32_t s = slots[i];
              if (cb.is_null[s] != 0) {
                tile_detail::SetNullBit(nbm, i);
                dst[i] = 0.0;
                ++null_cnt;
              } else {
                dst[i] = cb.f64[s];
              }
            }
            break;
          }
          case VT::kTimestamp:
          case VT::kDatetime: {
            auto* dst = w.DataAs<TimestampValue>();
            for (uint32_t i = 0; i < count; ++i) {
              const uint32_t s = slots[i];
              if (cb.is_null[s] != 0) {
                tile_detail::SetNullBit(nbm, i);
                dst[i] = TimestampValue{};
                ++null_cnt;
              } else {
                dst[i] = cb.ts[s];
              }
            }
            break;
          }
          case VT::kInterval: {
            auto* dst = w.DataAs<IntervalValue>();
            for (uint32_t i = 0; i < count; ++i) {
              const uint32_t s = slots[i];
              if (cb.is_null[s] != 0) {
                tile_detail::SetNullBit(nbm, i);
                dst[i] = IntervalValue{};
                ++null_cnt;
              } else {
                dst[i] = cb.iv[s];
              }
            }
            break;
          }
          case VT::kNumeric: {
            if (cb.dec_layout == DecimalLayout::kDec64) {
              auto* dst = w.DataAs<int64_t>();
              for (uint32_t i = 0; i < count; ++i) {
                const uint32_t s = slots[i];
                if (cb.is_null[s] != 0) {
                  tile_detail::SetNullBit(nbm, i);
                  dst[i] = 0;
                  ++null_cnt;
                } else {
                  int64_t unscaled = 0;
                  (void)FitsDecimal64(cb.num[s], &unscaled);
                  dst[i] = unscaled;
                }
              }
            } else {
              auto* dst = w.DataAs<Decimal128Bits>();
              for (uint32_t i = 0; i < count; ++i) {
                const uint32_t s = slots[i];
                if (cb.is_null[s] != 0) {
                  tile_detail::SetNullBit(nbm, i);
                  dst[i] = Decimal128Bits{};
                  ++null_cnt;
                } else {
                  dst[i] = Decimal128Bits::FromNumeric(cb.num[s]);
                }
              }
            }
            break;
          }
          case VT::kVarChar:
          case VT::kBytes: {
            auto* dst = w.DataAs<StringSlice>();
            for (uint32_t i = 0; i < count; ++i) {
              const uint32_t s = slots[i];
              if (cb.is_null[s] != 0) {
                tile_detail::SetNullBit(nbm, i);
                dst[i] = StringSlice{};
                ++null_cnt;
              } else {
                const StringSlice& sl = cb.slices[s];
                if (sl.IsInlined()) {
                  dst[i] = sl;
                } else {
                  ASSIGN_OR_RETURN(StringSlice, copied,
                                   owned.StoreSlice(sl.View()));
                  dst[i] = copied;
                }
              }
            }
            break;
          }
          default:
            break;
        }
        out_cols.push_back(w.Commit(count, null_cnt));
      }
      // Window ranking outputs (aligned to `output_idx`).
      std::vector<const int64_t*> win_srcs(num_outputs, nullptr);
      for (const CallSpec& cs : grp.calls) {
        const std::string_view fn = cs.expr->function;
        win_srcs[cs.output_idx] = fn == "ROW_NUMBER" ? row_nums.data()
                                  : fn == "RANK"     ? ranks.data()
                                                     : dense_ranks.data();
      }
      for (size_t o = 0; o < num_outputs; ++o) {
        ASSIGN_OR_RETURN(
            TileColumnWriter, w,
            TileColumnWriter::BeginFlat(owned, VT::kInt64,
                                        PhysType{.kind = PhysTypeKind::kI64},
                                        count, /*may_have_nulls=*/false));
        auto* dst = w.DataAs<int64_t>();
        if (win_srcs[o] != nullptr) {
          std::memcpy(dst, win_srcs[o],
                      static_cast<size_t>(count) * sizeof(int64_t));
        } else {
          std::memset(dst, 0, static_cast<size_t>(count) * sizeof(int64_t));
        }
        out_cols.push_back(w.Commit(count, uint32_t{0}));
      }
      TileView tile;
      tile.SetColumns(count, std::move(out_cols));
      ASSIGN_OR_RETURN(BufferPin, pin, owned.FreezeToPin());
      if (pin) tile.AddPin(std::move(pin));
      *out = std::move(tile);
      return Status::kSuccess;
    }
  };
  static constexpr size_t kNoBoundary = std::numeric_limits<size_t>::max();
  size_t limit{0};
  bool with_ties{false};
  // DENSE_RANK: `limit` counts distinct order keys, each kept whole.
  bool dense{false};
  // Every output is ROW_NUMBER/RANK/DENSE_RANK, computed in the final pass.
  bool rank_only{true};
  size_t input_width{0};
  size_t base_cols{0};
  const SpecGroup* group{nullptr};
  std::optional<slot_t> fast_key0_slot;
  std::vector<SortKeyOrder> order_specs;
  bool unpartitioned{false};
  bool single_int_part{false};
  bool single_varchar_part{false};
  ValueType int_part_type{VT::kNull};
  bool int_part_unsigned{false};
  PartHeap global_heap;
  bool dense_part_active{false};
  int64_t dense_part_base{0};
  size_t dense_part_span{0};
  size_t dense_part_bytes{0};
  size_t part_meta_bytes{0};
  size_t varchar_part_arena_bytes{0};
  size_t generic_map_entries_bytes{0};
  size_t part_heap_reserved_bytes{0};
  std::vector<DenseId> dense_part_gids;
  FlatHashMap<int64_t, size_t> flat_int_part_map;
  StringArena varchar_part_arena;
  FlatHashMap<std::string_view, size_t> flat_varchar_part_map;
  std::optional<size_t> null_part_idx;
  relational_detail::GroupKeyMap generic_part_map;
  std::vector<PartHeap> part_heaps;
  std::vector<Value> part_key_scratch;
  size_t peak_kept_rows{0};
  bool use_columnar{false};
  ColumnStore store;

  void CompactArenaIfNeeded(
      size_t* buffered_bytes,
      std::optional<QueryMemoryGrant::LocalBatchCache>* cache) {
    if (!use_columnar || !store.CanCompactArena()) return;
    StringArena fresh;
    size_t fresh_bytes = 0;
    StringArena::AppendCursor cur;
    std::vector<std::pair<StringSlice*, StringSlice>> updates;
    auto copy_heap = [&](PartHeap& ph) {
      for (const Entry& e : ph.rows) {
        const uint32_t s = e.col_slot;
        for (size_t c = 0; c < store.cols.size(); ++c) {
          ColumnBuf& cb = store.cols[c];
          if ((cb.type != VT::kVarChar && cb.type != VT::kBytes) ||
              cb.is_null[s] != 0 || cb.slices[s].IsInlined()) {
            continue;
          }
          const std::string_view sv = cb.slices[s].View();
          fresh_bytes = SaturatingAddSize(fresh_bytes, cur.Consume(sv.size()));
          const char* ptr = fresh.Store(sv);
          updates.emplace_back(
              &cb.slices[s],
              StringSlice::MakePointer(ptr, static_cast<uint32_t>(sv.size())));
        }
      }
    };
    const Status st = RunAllocSafe(
        [&] {
          if (unpartitioned) {
            copy_heap(global_heap);
          } else {
            for (auto& ph : part_heaps) copy_heap(ph);
          }
        },
        "ranking topk arena compact failed");
    if (!st.ok() || fresh_bytes >= store.arena_charged_bytes) return;
    for (const auto& [dst, slice] : updates) *dst = slice;
    const size_t old_bytes = store.arena_charged_bytes;
    store.str_arena = std::move(fresh);
    store.arena_charged_bytes = fresh_bytes;
    const size_t freed = old_bytes - fresh_bytes;
    *buffered_bytes = *buffered_bytes > freed ? (*buffered_bytes - freed) : 0;
    if (cache->has_value()) (*cache)->Release(freed);
  }

  void StampFastKey0FromSlot(Entry* e) const noexcept {
    if (!fast_key0_slot.has_value() || *fast_key0_slot >= store.cols.size()) {
      e->fast_kind = FastKey0Kind::kNone;
      return;
    }
    const ColumnBuf& cb = store.cols[*fast_key0_slot];
    const uint32_t s = e->col_slot;
    if (cb.is_null[s] != 0) {
      e->fast_kind = FastKey0Kind::kNull;
    } else if (cb.type == VT::kInt64 && !cb.is_unsigned) {
      e->fast_kind = FastKey0Kind::kInt64;
      e->fast_i64 = cb.i64[s];
    } else if (cb.type == VT::kDate) {
      e->fast_kind = FastKey0Kind::kDate;
      e->fast_i64 = cb.i64[s];
    } else if (cb.type == VT::kTime) {
      e->fast_kind = FastKey0Kind::kTime;
      e->fast_i64 = cb.i64[s];
    } else if (cb.type == VT::kDouble) {
      e->fast_kind = FastKey0Kind::kDouble;
      e->fast_f64 = cb.f64[s];
    } else {
      e->fast_kind = FastKey0Kind::kNone;
    }
  }

  bool DemoteColumnarToRow(
      size_t* buffered_bytes, size_t in_mem_budget,
      std::optional<QueryMemoryGrant::LocalBatchCache>* cache) {
    if (!use_columnar) return true;
    const size_t old_charged = store.ChargedTotalBytes();
    size_t new_charged = 0;
    auto convert_heap = [&](PartHeap& ph) {
      for (Entry& e : ph.rows) {
        e.full_row = store.MaterializeKeyedRow(e.col_slot, base_cols, e.seq);
        e.row_bytes =
            EstimateRowMemoryBytes(e.full_row) + sizeof(Entry) - sizeof(Row);
        new_charged = SaturatingAddSize(new_charged, e.row_bytes);
      }
    };
    if (unpartitioned) {
      convert_heap(global_heap);
    } else {
      for (auto& ph : part_heaps) convert_heap(ph);
    }
    if (new_charged > old_charged) {
      const size_t delta = new_charged - old_charged;
      if (WillAddExceed(*buffered_bytes, delta, in_mem_budget) ||
          (cache->has_value() && !(*cache)->Reserve(delta))) {
        return false;
      }
      *buffered_bytes += delta;
    } else if (old_charged > new_charged) {
      const size_t freed = old_charged - new_charged;
      *buffered_bytes = *buffered_bytes > freed ? (*buffered_bytes - freed) : 0;
      if (cache->has_value()) (*cache)->Release(freed);
    }
    store.Clear();
    use_columnar = false;
    return true;
  }

  void StampFastKey0(Entry* e) const noexcept {
    if (!fast_key0_slot.has_value() || *fast_key0_slot >= e->full_row.Count()) {
      e->fast_kind = FastKey0Kind::kNone;
      return;
    }
    const Value& kv = e->full_row[*fast_key0_slot];
    if (kv.IsNull()) {
      e->fast_kind = FastKey0Kind::kNull;
    } else if (kv.type == VT::kInt64 && !kv.IsUnsigned()) {
      e->fast_kind = FastKey0Kind::kInt64;
      e->fast_i64 = kv.value.int_value;
    } else if (kv.type == VT::kDate) {
      e->fast_kind = FastKey0Kind::kDate;
      e->fast_i64 = kv.value.int_value;
    } else if (kv.type == VT::kTime) {
      e->fast_kind = FastKey0Kind::kTime;
      e->fast_i64 = kv.value.int_value;
    } else if (kv.type == VT::kDouble) {
      e->fast_kind = FastKey0Kind::kDouble;
      e->fast_f64 = kv.value.double_value;
    } else {
      e->fast_kind = FastKey0Kind::kNone;
    }
  }

  [[nodiscard]] bool EntryPrecedes(const Entry& a, const Entry& b,
                                   bool break_ties = true) const {
    if (!order_specs.empty()) {
      size_t start_t = 0;
      if (a.fast_kind != FastKey0Kind::kNone &&
          b.fast_kind != FastKey0Kind::kNone) {
        const bool a_null = (a.fast_kind == FastKey0Kind::kNull);
        const bool b_null = (b.fast_kind == FastKey0Kind::kNull);
        if (a_null || b_null) {
          if (a_null != b_null) {
            return order_specs[0].NullsFirst() ? a_null : !a_null;
          }
          start_t = 1;
        } else if (a.fast_kind == b.fast_kind &&
                   (a.fast_kind == FastKey0Kind::kInt64 ||
                    a.fast_kind == FastKey0Kind::kDate ||
                    a.fast_kind == FastKey0Kind::kTime)) {
          if (a.fast_i64 != b.fast_i64) {
            const bool lt = a.fast_i64 < b.fast_i64;
            return order_specs[0].Ascending() ? lt : !lt;
          }
          start_t = 1;
        } else if (a.fast_kind == FastKey0Kind::kDouble &&
                   b.fast_kind == FastKey0Kind::kDouble) {
          const bool anan = std::isnan(a.fast_f64);
          const bool bnan = std::isnan(b.fast_f64);
          if (anan || bnan) {
            if (anan != bnan) {
              return order_specs[0].Ascending() ? anan : !anan;
            }
            start_t = 1;
          } else if (a.fast_f64 != b.fast_f64) {
            const bool lt = a.fast_f64 < b.fast_f64;
            return order_specs[0].Ascending() ? lt : !lt;
          } else {
            start_t = 1;
          }
        }
      }
      for (size_t t = start_t; t < order_specs.size(); ++t) {
        const slot_t slot = group->order_slots[t];
        const int c =
            use_columnar ? ColumnStore::CompareSlotsAcross(store, a.col_slot,
                                                           store, b.col_slot,
                                                           slot, order_specs[t])
                         : order_specs[t].Compare(KeyAt(a.full_row, slot),
                                                  KeyAt(b.full_row, slot));
        if (c != 0) {
          return c < 0;
        }
      }
    }
    return break_ties && a.seq < b.seq;
  }

  static constexpr size_t kGenericPartNodeOverhead = 48;

  static bool TryReserveBudget(
      size_t add, size_t in_mem_budget, size_t* buffered_bytes,
      std::optional<QueryMemoryGrant::LocalBatchCache>* cache) noexcept {
    if (add == 0) return true;
    if (buffered_bytes != nullptr && in_mem_budget != 0 &&
        WillAddExceed(*buffered_bytes, add, in_mem_budget)) {
      return false;
    }
    if (cache != nullptr && cache->has_value() && !(*cache)->Reserve(add)) {
      return false;
    }
    if (buffered_bytes != nullptr) {
      *buffered_bytes += add;
    }
    return true;
  }

  static void ReleaseBudget(
      size_t rel, size_t* buffered_bytes,
      std::optional<QueryMemoryGrant::LocalBatchCache>* cache) noexcept {
    if (rel == 0) return;
    if (buffered_bytes != nullptr) {
      *buffered_bytes = *buffered_bytes > rel ? (*buffered_bytes - rel) : 0;
    }
    if (cache != nullptr && cache->has_value()) {
      (*cache)->Release(std::min(rel, (*cache)->HeldBytes()));
    }
  }

  template <typename Map>
  [[nodiscard]] static size_t PredictFlatMapAddBytes(
      const Map& map, size_t target_count) noexcept {
    const size_t cap = map.capacity();
    if (cap > 0 && target_count <= (cap / 4) * 3) {
      return 0;
    }
    constexpr size_t kMinCap = 16;
    constexpr size_t kMaxCap = size_t{1} << (sizeof(size_t) * 8 - 1);
    const size_t slot_bytes = cap > 0 ? (map.MemoryBytes() / cap)
                                      : (1 + sizeof(typename Map::value_type));
    size_t next_cap = cap == 0 ? kMinCap : cap;
    while (next_cap < kMaxCap && target_count > (next_cap / 4) * 3) {
      next_cap <<= 1;
    }
    if (next_cap <= cap) {
      return 0;
    }
    if (slot_bytes == 0 || next_cap > SIZE_MAX / slot_bytes) {
      return SIZE_MAX;
    }
    const size_t next_bytes = next_cap * slot_bytes;
    const size_t cur_bytes = map.MemoryBytes();
    return next_bytes > cur_bytes ? (next_bytes - cur_bytes) : 0;
  }

  [[nodiscard]] size_t PredictGenericMapBucketAddBytes(
      size_t target_entries) const noexcept {
    const size_t cur_buckets = generic_part_map.bucket_count();
    if (cur_buckets > 0 && target_entries <= cur_buckets) {
      return 0;
    }
    size_t next_buckets = cur_buckets == 0 ? size_t{13} : cur_buckets;
    while (next_buckets < target_entries) {
      if (next_buckets > (SIZE_MAX - 256U) / 2U) {
        return SIZE_MAX;
      }
      next_buckets = next_buckets * 2U + 256U;
    }
    if (next_buckets > SIZE_MAX / sizeof(void*)) {
      return SIZE_MAX;
    }
    const size_t cur_bytes = cur_buckets * sizeof(void*);
    const size_t next_bytes = next_buckets * sizeof(void*);
    return next_bytes > cur_bytes ? (next_bytes - cur_bytes) : 0;
  }

  [[nodiscard]] size_t PredictPartHeapAddBytes() const noexcept {
    size_t add = 0;
    if (part_heaps.size() == part_heaps.capacity()) {
      const size_t cur_cap = part_heaps.capacity();
      const size_t next_cap = cur_cap == 0 ? size_t{1} : cur_cap * 2;
      if (next_cap < cur_cap || next_cap > SIZE_MAX / sizeof(PartHeap)) {
        return SIZE_MAX;
      }
      add = (next_cap - cur_cap) * sizeof(PartHeap);
    }
    const size_t init_cap = std::min<size_t>(limit, 16);
    if (init_cap > 0) {
      if (init_cap > SIZE_MAX / sizeof(Entry)) return SIZE_MAX;
      add = SaturatingAddSize(add, init_cap * sizeof(Entry));
    }
    return add;
  }

  [[nodiscard]] size_t CurrentPartMetaBytes() const noexcept {
    size_t total = flat_int_part_map.MemoryBytes();
    total = SaturatingAddSize(total, flat_varchar_part_map.MemoryBytes());
    total = SaturatingAddSize(total, varchar_part_arena_bytes);
    total = SaturatingAddSize(total, generic_map_entries_bytes);
    total = SaturatingAddSize(total,
                              generic_part_map.bucket_count() * sizeof(void*));
    total = SaturatingAddSize(total, part_heaps.capacity() * sizeof(PartHeap));
    total = SaturatingAddSize(total, part_heap_reserved_bytes);
    return total;
  }

  void ReconcilePartMeta(
      size_t reserved_add, size_t* buffered_bytes,
      std::optional<QueryMemoryGrant::LocalBatchCache>* cache) noexcept {
    const size_t new_total = CurrentPartMetaBytes();
    const size_t charged_now = SaturatingAddSize(part_meta_bytes, reserved_add);
    if (charged_now > new_total) {
      ReleaseBudget(charged_now - new_total, buffered_bytes, cache);
      part_meta_bytes = new_total;
    } else if (new_total > charged_now) {
      const size_t extra = new_total - charged_now;
      if (cache == nullptr || !cache->has_value() || (*cache)->Reserve(extra)) {
        if (buffered_bytes != nullptr) {
          *buffered_bytes = SaturatingAddSize(*buffered_bytes, extra);
        }
        part_meta_bytes = new_total;
      } else {
        part_meta_bytes = charged_now;
      }
    } else {
      part_meta_bytes = new_total;
    }
  }

  size_t AllocatePartHeapRaw() {
    const size_t idx = part_heaps.size();
    part_heaps.emplace_back();
    if (limit > 0) {
      part_heaps.back().rows.reserve(std::min<size_t>(limit, 16));
    }
    return idx;
  }

  std::optional<size_t> TryAllocatePartHeap(
      size_t in_mem_budget, size_t* buffered_bytes,
      std::optional<QueryMemoryGrant::LocalBatchCache>* cache) {
    const size_t add = PredictPartHeapAddBytes();
    if (!TryReserveBudget(add, in_mem_budget, buffered_bytes, cache)) {
      return std::nullopt;
    }
    const size_t old_heaps = part_heaps.size();
    size_t new_idx = old_heaps;
    const Status st = RunAllocSafeWithRollback(
        [&]() -> Status {
          new_idx = AllocatePartHeapRaw();
          return Status::kSuccess;
        },
        [&]() noexcept {
          if (part_heaps.size() > old_heaps) {
            part_heaps.resize(old_heaps);
          }
          ReleaseBudget(add, buffered_bytes, cache);
        });
    if (!st.ok()) {
      return std::nullopt;
    }
    part_heap_reserved_bytes =
        SaturatingAddSize(part_heap_reserved_bytes,
                          part_heaps[new_idx].rows.capacity() * sizeof(Entry));
    ReconcilePartMeta(add, buffered_bytes, cache);
    return new_idx;
  }

  PartHeap* LookupOrCreateNullPart(
      size_t in_mem_budget = 0, size_t* buffered_bytes = nullptr,
      std::optional<QueryMemoryGrant::LocalBatchCache>* cache = nullptr) {
    if (!null_part_idx.has_value()) {
      const auto idx =
          TryAllocatePartHeap(in_mem_budget, buffered_bytes, cache);
      if (!idx.has_value()) {
        return nullptr;
      }
      null_part_idx = *idx;
    }
    return &part_heaps[*null_part_idx];
  }

  PartHeap* LookupOrCreateGenericPart(
      size_t in_mem_budget = 0, size_t* buffered_bytes = nullptr,
      std::optional<QueryMemoryGrant::LocalBatchCache>* cache = nullptr) {
    auto found = generic_part_map.find(part_key_scratch);
    if (found != generic_part_map.end()) {
      return &part_heaps[found->second];
    }
    size_t key_est = sizeof(Row);
    for (const Value& v : part_key_scratch) {
      key_est = SaturatingAddSize(key_est, EstimateValueMemoryBytes(v));
    }
    const size_t entry_est =
        SaturatingAddSize(kGenericPartNodeOverhead, key_est);
    const size_t bucket_add =
        PredictGenericMapBucketAddBytes(generic_part_map.size() + 1);
    const size_t heap_add = PredictPartHeapAddBytes();
    const size_t total_add =
        SaturatingAddSize(SaturatingAddSize(entry_est, bucket_add), heap_add);
    if (!TryReserveBudget(total_add, in_mem_budget, buffered_bytes, cache)) {
      return nullptr;
    }
    const size_t old_heaps = part_heaps.size();
    size_t new_idx = old_heaps;
    size_t actual_entry_bytes = 0;
    const Status st = RunAllocSafeWithRollback(
        [&]() -> Status {
          Row key_row(part_key_scratch);
          actual_entry_bytes = SaturatingAddSize(
              kGenericPartNodeOverhead, EstimateRowMemoryBytes(key_row));
          new_idx = AllocatePartHeapRaw();
          generic_part_map.emplace(std::move(key_row), new_idx);
          return Status::kSuccess;
        },
        [&]() noexcept {
          if (part_heaps.size() > old_heaps) {
            part_heaps.resize(old_heaps);
          }
          ReleaseBudget(total_add, buffered_bytes, cache);
        });
    if (!st.ok()) {
      return nullptr;
    }
    generic_map_entries_bytes =
        SaturatingAddSize(generic_map_entries_bytes, actual_entry_bytes);
    part_heap_reserved_bytes =
        SaturatingAddSize(part_heap_reserved_bytes,
                          part_heaps[new_idx].rows.capacity() * sizeof(Entry));
    ReconcilePartMeta(total_add, buffered_bytes, cache);
    return &part_heaps[new_idx];
  }

  template <typename Fn>
  Status ForEachHeap(Fn&& fn) {
    if (unpartitioned) {
      return fn(global_heap);
    }
    for (auto& ph : part_heaps) {
      RETURN_IF_FAIL(fn(ph));
    }
    return Status::kSuccess;
  }

  Status DrainToSorter(PipelineContext* ctx, ExternalSorter* dst) {
    return ForEachHeap([&](PartHeap& ph) -> Status {
      for (auto& e : ph.rows) {
        RETURN_IF_FAIL(ctx->CheckCancelled());
        Row row = use_columnar
                      ? store.MaterializeKeyedRow(e.col_slot, base_cols, e.seq)
                      : std::move(e.full_row);
        RETURN_IF_FAIL(dst->AddRow(std::move(row)));
      }
      std::vector<Entry>().swap(ph.rows);
      return Status::kSuccess;
    });
  }

  // Charges the `ph->rows` capacity growth that one more push_back needs into
  // `part_heap_reserved_bytes` before reallocating, so heaps past their
  // initial min(limit, 16) entries stay accounted. Returns false, charging
  // nothing, when the budget/grant (or the allocation) cannot cover it.
  bool TryReserveHeapSlot(
      PartHeap* ph, size_t* buffered_bytes, size_t in_mem_budget,
      std::optional<QueryMemoryGrant::LocalBatchCache>* cache) {
    auto& rows = ph->rows;
    const size_t cur_cap = rows.capacity();
    if (rows.size() < cur_cap) {
      return true;
    }
    const size_t max_cap = rows.max_size();
    const size_t next_cap =
        cur_cap == 0 ? size_t{1}
                     : (cur_cap > max_cap / 2 ? max_cap : cur_cap * 2);
    if (next_cap <= cur_cap || next_cap > SIZE_MAX / sizeof(Entry)) {
      return false;
    }
    const size_t add = (next_cap - cur_cap) * sizeof(Entry);
    if (!TryReserveBudget(add, in_mem_budget, buffered_bytes, cache)) {
      return false;
    }
    const Status st = RunAllocSafe(
        [&]() -> Status {
          rows.reserve(next_cap);
          return Status::kSuccess;
        },
        "ranking topk heap growth failed", SC::kMemoryLimitExceeded);
    if (!st.ok()) {
      ReleaseBudget(add, buffered_bytes, cache);
      return false;
    }
    part_heap_reserved_bytes = SaturatingAddSize(
        part_heap_reserved_bytes, (rows.capacity() - cur_cap) * sizeof(Entry));
    ReconcilePartMeta(add, buffered_bytes, cache);
    return true;
  }

  // Shrinks `ph->rows` and returns the freed capacity to the budget/grant.
  void ShrinkHeapRows(
      PartHeap* ph, size_t* buffered_bytes,
      std::optional<QueryMemoryGrant::LocalBatchCache>* cache) noexcept {
    auto& rows = ph->rows;
    const size_t old_cap = rows.capacity();
    rows.shrink_to_fit();
    const size_t new_cap = rows.capacity();
    if (new_cap >= old_cap) {
      return;
    }
    const size_t freed = (old_cap - new_cap) * sizeof(Entry);
    part_heap_reserved_bytes =
        part_heap_reserved_bytes > freed ? part_heap_reserved_bytes - freed : 0;
    ReconcilePartMeta(0, buffered_bytes, cache);
  }

  // Returns false only when inserting/growing `cand` overflows budget/grant
  // (leaving `cand` intact for the caller to spill).
  bool TryPushCandidate(
      PartHeap* ph, Entry* cand, size_t* buffered_bytes, size_t in_mem_budget,
      std::optional<QueryMemoryGrant::LocalBatchCache>* cache) {
    if (dense) {
      return TryPushDense(ph, cand, buffered_bytes, in_mem_budget, cache);
    }
    auto entry_less = [this](const Entry& a, const Entry& b) {
      return EntryPrecedes(a, b);
    };
    const size_t rb = cand->row_bytes;
    auto& rows = ph->rows;
    const bool full = rows.size() >= limit;
    bool keep_boundary = false;
    bool peer = false;
    if (full) {
      if (!with_ties) {
        if (!entry_less(*cand, rows.front())) {
          if (use_columnar) store.ReleaseSlot(cand->col_slot, cand->row_bytes);
          return true;
        }
      } else {
        // The first K entries form a max heap. The suffix holds every
        // additional peer of the root. A second copy of the boundary key
        // in the heap must occur at one of the root's children.
        if (EntryPrecedes(rows.front(), *cand, false)) {
          if (use_columnar) store.ReleaseSlot(cand->col_slot, cand->row_bytes);
          return true;
        }
        peer = !EntryPrecedes(*cand, rows.front(), false);
        keep_boundary =
            peer ||
            (limit > 1 && !EntryPrecedes(rows[1], rows.front(), false)) ||
            (limit > 2 && !EntryPrecedes(rows[2], rows.front(), false));
      }
    }
    if (!full || keep_boundary) {
      if (!TryReserveHeapSlot(ph, buffered_bytes, in_mem_budget, cache)) {
        return false;
      }
      if (!use_columnar) {
        if (WillAddExceed(*buffered_bytes, rb, in_mem_budget) ||
            (cache->has_value() && !(*cache)->Reserve(rb))) {
          return false;
        }
        *buffered_bytes += rb;
      }
      rows.push_back(std::move(*cand));
      if (!full) {
        std::push_heap(rows.begin(), rows.end(), entry_less);
      } else if (!peer) {
        auto end = rows.begin() + limit;
        std::pop_heap(rows.begin(), end, entry_less);
        std::swap(rows[limit - 1], rows.back());
        std::push_heap(rows.begin(), end, entry_less);
      }
      ++peak_kept_rows;
      return true;
    }
    if (!use_columnar) {
      size_t old_rb = rows.front().row_bytes;
      for (size_t i = limit; i < rows.size(); ++i) old_rb += rows[i].row_bytes;
      if (rb > old_rb) {
        const size_t delta = rb - old_rb;
        if (WillAddExceed(*buffered_bytes, delta, in_mem_budget) ||
            (cache->has_value() && !(*cache)->Reserve(delta))) {
          return false;
        }
        *buffered_bytes += delta;
      } else if (old_rb > rb) {
        const size_t delta = old_rb - rb;
        *buffered_bytes = *buffered_bytes > delta ? *buffered_bytes - delta : 0;
        if (cache->has_value()) {
          (*cache)->Release(delta);
        }
      }
    } else {
      store.ReleaseSlot(rows.front().col_slot, rows.front().row_bytes);
      for (size_t i = limit; i < rows.size(); ++i) {
        store.ReleaseSlot(rows[i].col_slot, rows[i].row_bytes);
      }
    }
    if (rows.size() > limit) {
      rows.resize(limit);
      if (rows.capacity() / 2 > limit) {
        ShrinkHeapRows(ph, buffered_bytes, cache);
      }
    }
    std::pop_heap(rows.begin(), rows.end(), entry_less);
    rows.back() = std::move(*cand);
    std::push_heap(rows.begin(), rows.end(), entry_less);
    return true;
  }

  // An entry no kept row can follow: a candidate strictly after it (or, when
  // ties are not kept, not before it) is dropped. Null while still filling.
  [[nodiscard]] const Entry* RejectBound(const PartHeap& ph) const noexcept {
    if (dense) {
      return ph.dense_boundary < ph.rows.size() ? &ph.rows[ph.dense_boundary]
                                                : nullptr;
    }
    return (limit > 0 && ph.rows.size() >= limit) ? &ph.rows.front() : nullptr;
  }

  // Sorts `ph` and keeps its first `limit` peer groups, releasing the rest.
  void CompactDense(PartHeap* ph, size_t* buffered_bytes,
                    std::optional<QueryMemoryGrant::LocalBatchCache>* cache) {
    auto& rows = ph->rows;
    std::sort(rows.begin(), rows.end(), [this](const Entry& a, const Entry& b) {
      return EntryPrecedes(a, b);
    });
    size_t groups = 0;
    size_t keep = rows.size();
    for (size_t i = 0; i < rows.size(); ++i) {
      if (i == 0 || EntryPrecedes(rows[i - 1], rows[i], false)) {
        if (groups == limit) {
          keep = i;
          break;
        }
        ++groups;
      }
    }
    if (use_columnar) {
      for (size_t i = keep; i < rows.size(); ++i) {
        store.ReleaseSlot(rows[i].col_slot, rows[i].row_bytes);
      }
      rows.erase(rows.begin() + static_cast<std::ptrdiff_t>(keep), rows.end());
      CompactArenaIfNeeded(buffered_bytes, cache);
    } else {
      size_t freed = 0;
      for (size_t i = keep; i < rows.size(); ++i) freed += rows[i].row_bytes;
      rows.erase(rows.begin() + static_cast<std::ptrdiff_t>(keep), rows.end());
      *buffered_bytes = *buffered_bytes > freed ? *buffered_bytes - freed : 0;
      if (freed > 0 && cache->has_value()) (*cache)->Release(freed);
    }
    ph->dense_boundary =
        (groups == limit && !rows.empty()) ? rows.size() - 1 : kNoBoundary;
    const size_t floor = limit > SIZE_MAX / 2 ? SIZE_MAX : limit * 2;
    const size_t grown =
        rows.size() > SIZE_MAX / 2 ? SIZE_MAX : rows.size() * 2;
    ph->dense_compact_at = std::max(floor, grown);
  }

  bool TryPushDense(PartHeap* ph, Entry* cand, size_t* buffered_bytes,
                    size_t in_mem_budget,
                    std::optional<QueryMemoryGrant::LocalBatchCache>* cache) {
    if (const Entry* bound = RejectBound(*ph);
        bound != nullptr && EntryPrecedes(*bound, *cand, false)) {
      if (use_columnar) store.ReleaseSlot(cand->col_slot, cand->row_bytes);
      return true;
    }
    if (!TryReserveHeapSlot(ph, buffered_bytes, in_mem_budget, cache)) {
      return false;
    }
    if (!use_columnar) {
      const size_t rb = cand->row_bytes;
      if (WillAddExceed(*buffered_bytes, rb, in_mem_budget) ||
          (cache->has_value() && !(*cache)->Reserve(rb))) {
        return false;
      }
      *buffered_bytes += rb;
    }
    ph->rows.push_back(std::move(*cand));
    ++peak_kept_rows;
    const size_t floor = limit > SIZE_MAX / 2 ? SIZE_MAX : limit * 2;
    if (ph->rows.size() >= std::max(ph->dense_compact_at, floor)) {
      CompactDense(ph, buffered_bytes, cache);
    }
    return true;
  }

  void ReleaseDensePart(size_t* buffered_bytes = nullptr,
                        std::optional<QueryMemoryGrant::LocalBatchCache>*
                            cache = nullptr) noexcept {
    std::vector<DenseId>().swap(dense_part_gids);
    dense_part_active = false;
    dense_part_base = 0;
    dense_part_span = 0;
    const size_t rel = std::exchange(dense_part_bytes, 0);
    if (rel > 0) {
      if (buffered_bytes != nullptr) {
        *buffered_bytes = *buffered_bytes > rel ? (*buffered_bytes - rel) : 0;
      }
      if (cache != nullptr && cache->has_value()) {
        (*cache)->Release(std::min(rel, (*cache)->HeldBytes()));
      }
    }
  }

  PartHeap* LookupOrCreateIntPart(
      int64_t kv, bool allow_dense, size_t in_mem_budget = 0,
      size_t* buffered_bytes = nullptr,
      std::optional<QueryMemoryGrant::LocalBatchCache>* cache = nullptr) {
    if (allow_dense && !dense_part_active && part_heaps.size() <= 1 &&
        flat_int_part_map.empty()) {
      const size_t span = ChooseDensePartSpan(in_mem_budget);
      const size_t bytes = span * sizeof(DenseId);
      const bool budget_ok =
          span >= kMinDensePartSpan &&
          (buffered_bytes == nullptr || in_mem_budget == 0 ||
           !WillAddExceed(*buffered_bytes, bytes, in_mem_budget));
      const bool reserved =
          budget_ok &&
          (cache == nullptr || !cache->has_value() || (*cache)->Reserve(bytes));
      if (reserved) {
        const Status st = RunAllocSafeWithRollback(
            [&]() -> Status {
              dense_part_gids.assign(span, kEmptyPart);
              return Status::kSuccess;
            },
            [&]() noexcept {
              std::vector<DenseId>().swap(dense_part_gids);
              if (cache != nullptr && cache->has_value()) {
                (*cache)->Release(std::min(bytes, (*cache)->HeldBytes()));
              }
            });
        if (st.ok()) {
          if (kv >= 0 && std::cmp_less(kv, span)) {
            dense_part_base = 0;
          } else {
            const auto kQuarter = static_cast<int64_t>(span / 4);
            dense_part_base =
                (kv >= std::numeric_limits<int64_t>::min() + kQuarter)
                    ? (kv - kQuarter)
                    : kv;
          }
          dense_part_span = span;
          dense_part_bytes = bytes;
          dense_part_active = true;
          if (buffered_bytes != nullptr) {
            *buffered_bytes += bytes;
          }
        }
      }
    }
    if (dense_part_active) {
      if (kv >= dense_part_base) {
        const uint64_t off =
            static_cast<uint64_t>(kv) - static_cast<uint64_t>(dense_part_base);
        if (off < dense_part_span) {
          auto& slot = dense_part_gids[static_cast<size_t>(off)];
          if (slot != kEmptyPart) {
            return &part_heaps[slot];
          }
          if (part_heaps.size() < kEmptyPart) {
            const auto idx =
                TryAllocatePartHeap(in_mem_budget, buffered_bytes, cache);
            if (!idx.has_value()) {
              return nullptr;
            }
            slot = static_cast<DenseId>(*idx);
            return &part_heaps[slot];
          }
        }
      }
      const size_t existing_non_null =
          part_heaps.size() - (null_part_idx.has_value() ? 1U : 0U);
      const size_t target_entries = existing_non_null + 1U;
      const size_t map_add =
          PredictFlatMapAddBytes(flat_int_part_map, target_entries);
      const size_t heap_add = PredictPartHeapAddBytes();
      const size_t total_add = SaturatingAddSize(map_add, heap_add);
      if (!TryReserveBudget(total_add, in_mem_budget, buffered_bytes, cache)) {
        return nullptr;
      }
      const size_t old_heaps = part_heaps.size();
      size_t new_idx = old_heaps;
      const Status st = RunAllocSafeWithRollback(
          [&]() -> Status {
            flat_int_part_map.reserve(target_entries);
            for (size_t i = 0; i < dense_part_gids.size(); ++i) {
              if (dense_part_gids[i] != kEmptyPart) {
                const int64_t dk = static_cast<int64_t>(
                    static_cast<uint64_t>(dense_part_base) +
                    static_cast<uint64_t>(i));
                flat_int_part_map.try_emplace(dk, dense_part_gids[i]);
              }
            }
            new_idx = AllocatePartHeapRaw();
            flat_int_part_map.emplace(kv, new_idx);
            return Status::kSuccess;
          },
          [&]() noexcept {
            if (part_heaps.size() > old_heaps) {
              part_heaps.resize(old_heaps);
            }
            flat_int_part_map = {};
            ReleaseBudget(total_add, buffered_bytes, cache);
          });
      if (!st.ok()) {
        return nullptr;
      }
      ReleaseDensePart(buffered_bytes, cache);
      part_heap_reserved_bytes = SaturatingAddSize(
          part_heap_reserved_bytes,
          part_heaps[new_idx].rows.capacity() * sizeof(Entry));
      ReconcilePartMeta(total_add, buffered_bytes, cache);
      return &part_heaps[new_idx];
    }
    if (auto it = flat_int_part_map.find(kv); it != flat_int_part_map.end()) {
      return &part_heaps[it->second];
    }
    const size_t map_add =
        PredictFlatMapAddBytes(flat_int_part_map, flat_int_part_map.size() + 1);
    const size_t heap_add = PredictPartHeapAddBytes();
    const size_t total_add = SaturatingAddSize(map_add, heap_add);
    if (!TryReserveBudget(total_add, in_mem_budget, buffered_bytes, cache)) {
      return nullptr;
    }
    const size_t old_heaps = part_heaps.size();
    size_t new_idx = old_heaps;
    const Status st = RunAllocSafeWithRollback(
        [&]() -> Status {
          // Allocate the PartHeap before inserting into the map so a failed
          // allocation never leaves an out-of-bounds index behind.
          new_idx = AllocatePartHeapRaw();
          flat_int_part_map.emplace(kv, new_idx);
          return Status::kSuccess;
        },
        [&]() noexcept {
          if (part_heaps.size() > old_heaps) {
            part_heaps.resize(old_heaps);
          }
          ReleaseBudget(total_add, buffered_bytes, cache);
        });
    if (!st.ok()) {
      return nullptr;
    }
    part_heap_reserved_bytes =
        SaturatingAddSize(part_heap_reserved_bytes,
                          part_heaps[new_idx].rows.capacity() * sizeof(Entry));
    ReconcilePartMeta(total_add, buffered_bytes, cache);
    return &part_heaps[new_idx];
  }

  PartHeap* LookupOrCreateVarCharPart(
      std::string_view sv, size_t in_mem_budget = 0,
      size_t* buffered_bytes = nullptr,
      std::optional<QueryMemoryGrant::LocalBatchCache>* cache = nullptr) {
    if (auto it = flat_varchar_part_map.find(sv);
        it != flat_varchar_part_map.end()) {
      return &part_heaps[it->second];
    }
    const size_t arena_add =
        sv.empty() ? size_t{0} : varchar_part_arena.Cursor().Consume(sv.size());
    const size_t map_add = PredictFlatMapAddBytes(
        flat_varchar_part_map, flat_varchar_part_map.size() + 1);
    const size_t heap_add = PredictPartHeapAddBytes();
    const size_t total_add =
        SaturatingAddSize(SaturatingAddSize(arena_add, map_add), heap_add);
    if (!TryReserveBudget(total_add, in_mem_budget, buffered_bytes, cache)) {
      return nullptr;
    }
    const size_t old_heaps = part_heaps.size();
    const StringArena::Watermark mark = varchar_part_arena.Mark();
    size_t new_idx = old_heaps;
    const Status st = RunAllocSafeWithRollback(
        [&]() -> Status {
          new_idx = AllocatePartHeapRaw();
          const char* ptr = sv.empty() ? "" : varchar_part_arena.Store(sv);
          flat_varchar_part_map.emplace(std::string_view(ptr, sv.size()),
                                        new_idx);
          return Status::kSuccess;
        },
        [&]() noexcept {
          if (part_heaps.size() > old_heaps) {
            part_heaps.resize(old_heaps);
          }
          varchar_part_arena.Rewind(mark);
          ReleaseBudget(total_add, buffered_bytes, cache);
        });
    if (!st.ok()) {
      return nullptr;
    }
    varchar_part_arena_bytes =
        SaturatingAddSize(varchar_part_arena_bytes, arena_add);
    part_heap_reserved_bytes =
        SaturatingAddSize(part_heap_reserved_bytes,
                          part_heaps[new_idx].rows.capacity() * sizeof(Entry));
    ReconcilePartMeta(total_add, buffered_bytes, cache);
    return &part_heaps[new_idx];
  }

  bool DemoteSingleVarCharToGeneric(
      size_t in_mem_budget = 0, size_t* buffered_bytes = nullptr,
      std::optional<QueryMemoryGrant::LocalBatchCache>* cache = nullptr) {
    if (!single_varchar_part) {
      return true;
    }
    const size_t target_entries =
        flat_varchar_part_map.size() + (null_part_idx.has_value() ? 1U : 0U);
    size_t entries_est = 0;
    const size_t per_scalar =
        kGenericPartNodeOverhead + sizeof(Row) + sizeof(Value);
    for (const auto& [sv, id] : flat_varchar_part_map) {
      (void)id;
      entries_est = SaturatingAddSize(entries_est,
                                      SaturatingAddSize(per_scalar, sv.size()));
    }
    if (null_part_idx.has_value()) {
      entries_est = SaturatingAddSize(entries_est, per_scalar);
    }
    const size_t bucket_add = PredictGenericMapBucketAddBytes(
        generic_part_map.size() + target_entries);
    const size_t total_add = SaturatingAddSize(entries_est, bucket_add);
    if (!TryReserveBudget(total_add, in_mem_budget, buffered_bytes, cache)) {
      return false;
    }
    size_t actual_entries_bytes = 0;
    const Status st = RunAllocSafeWithRollback(
        [&]() -> Status {
          for (const auto& [sv, id] : flat_varchar_part_map) {
            Row key_row({Value(std::string(sv))});
            actual_entries_bytes = SaturatingAddSize(
                actual_entries_bytes,
                SaturatingAddSize(kGenericPartNodeOverhead,
                                  EstimateRowMemoryBytes(key_row)));
            generic_part_map.emplace(std::move(key_row), id);
          }
          if (null_part_idx.has_value()) {
            Row key_row({Value()});
            actual_entries_bytes = SaturatingAddSize(
                actual_entries_bytes,
                SaturatingAddSize(kGenericPartNodeOverhead,
                                  EstimateRowMemoryBytes(key_row)));
            generic_part_map.emplace(std::move(key_row), *null_part_idx);
          }
          return Status::kSuccess;
        },
        [&]() noexcept {
          relational_detail::GroupKeyMap().swap(generic_part_map);
          ReleaseBudget(total_add, buffered_bytes, cache);
        });
    if (!st.ok()) {
      return false;
    }
    flat_varchar_part_map = {};
    varchar_part_arena.Clear();
    varchar_part_arena_bytes = 0;
    null_part_idx.reset();
    generic_map_entries_bytes =
        SaturatingAddSize(generic_map_entries_bytes, actual_entries_bytes);
    single_varchar_part = false;
    ReconcilePartMeta(total_add, buffered_bytes, cache);
    return true;
  }

  PartHeap* ResolvePartForRow(
      const Row& row, bool allow_dense_part, size_t in_mem_budget = 0,
      size_t* buffered_bytes = nullptr,
      std::optional<QueryMemoryGrant::LocalBatchCache>* cache = nullptr) {
    if (unpartitioned) {
      return &global_heap;
    }
    if (single_int_part) {
      const Value& pv = KeyAt(row, group->partition_slots[0]);
      if (pv.IsNull()) {
        return LookupOrCreateNullPart(in_mem_budget, buffered_bytes, cache);
      }
      if (((pv.type == VT::kInt64 && !pv.IsUnsigned()) ||
           pv.type == VT::kDate || pv.type == VT::kTime) &&
          (int_part_type == VT::kNull || int_part_type == pv.type)) {
        if (int_part_type == VT::kNull) {
          int_part_type = pv.type;
          int_part_unsigned = false;
        }
        return LookupOrCreateIntPart(pv.value.int_value, allow_dense_part,
                                     in_mem_budget, buffered_bytes, cache);
      }
      if (!DemoteSingleIntToGeneric(in_mem_budget, buffered_bytes, cache)) {
        return nullptr;
      }
    } else if (single_varchar_part) {
      const Value& pv = KeyAt(row, group->partition_slots[0]);
      if (pv.IsNull()) {
        return LookupOrCreateNullPart(in_mem_budget, buffered_bytes, cache);
      }
      if (pv.type == VT::kVarChar && !pv.IsJson() && pv.Collation() == 0) {
        return LookupOrCreateVarCharPart(pv.RawBytesView(), in_mem_budget,
                                         buffered_bytes, cache);
      }
      if (!DemoteSingleVarCharToGeneric(in_mem_budget, buffered_bytes, cache)) {
        return nullptr;
      }
    }
    for (size_t i = 0; i < group->partition_by.size(); ++i) {
      part_key_scratch[i] = relational_detail::CanonicalDistinctValue(
          KeyAt(row, group->partition_slots[i]));
    }
    return LookupOrCreateGenericPart(in_mem_budget, buffered_bytes, cache);
  }

  PartHeap* ResolvePartForStore(
      const ColumnStore& src, uint32_t slot, bool allow_dense_part,
      size_t in_mem_budget = 0, size_t* buffered_bytes = nullptr,
      std::optional<QueryMemoryGrant::LocalBatchCache>* cache = nullptr) {
    if (unpartitioned) {
      return &global_heap;
    }
    if (single_int_part) {
      const slot_t pslot = group->partition_slots[0];
      if (pslot < src.cols.size()) {
        const ColumnBuf& cb = src.cols[pslot];
        if (cb.is_null[slot] != 0) {
          return LookupOrCreateNullPart(in_mem_budget, buffered_bytes, cache);
        }
        if (((cb.type == VT::kInt64 && !cb.is_unsigned) ||
             cb.type == VT::kDate || cb.type == VT::kTime) &&
            (int_part_type == VT::kNull || int_part_type == cb.type)) {
          if (int_part_type == VT::kNull) {
            int_part_type = cb.type;
            int_part_unsigned = false;
          }
          return LookupOrCreateIntPart(cb.i64[slot], allow_dense_part,
                                       in_mem_budget, buffered_bytes, cache);
        }
      }
      if (!DemoteSingleIntToGeneric(in_mem_budget, buffered_bytes, cache)) {
        return nullptr;
      }
    } else if (single_varchar_part) {
      const slot_t pslot = group->partition_slots[0];
      if (pslot < src.cols.size()) {
        const ColumnBuf& cb = src.cols[pslot];
        if (cb.is_null[slot] != 0) {
          return LookupOrCreateNullPart(in_mem_budget, buffered_bytes, cache);
        }
        if (cb.type == VT::kVarChar && cb.collation == Collation::kNone) {
          return LookupOrCreateVarCharPart(
              cb.slices[slot].View(), in_mem_budget, buffered_bytes, cache);
        }
      }
      if (!DemoteSingleVarCharToGeneric(in_mem_budget, buffered_bytes, cache)) {
        return nullptr;
      }
    }
    for (size_t i = 0; i < group->partition_by.size(); ++i) {
      part_key_scratch[i] = relational_detail::CanonicalDistinctValue(
          src.ReadValue(slot, group->partition_slots[i]));
    }
    return LookupOrCreateGenericPart(in_mem_budget, buffered_bytes, cache);
  }

  bool DemoteSingleIntToGeneric(
      size_t in_mem_budget = 0, size_t* buffered_bytes = nullptr,
      std::optional<QueryMemoryGrant::LocalBatchCache>* cache = nullptr) {
    if (!single_int_part) {
      return true;
    }
    auto box_part = [this](int64_t kv) {
      if (int_part_type == VT::kDate) return Value::DateFromDays(kv);
      if (int_part_type == VT::kTime) return Value::TimeFromNanos(kv);
      return Value(kv);
    };
    const size_t target_entries = dense_part_active
                                      ? (part_heaps.size())
                                      : (flat_int_part_map.size() +
                                         (null_part_idx.has_value() ? 1U : 0U));
    const size_t per_scalar =
        kGenericPartNodeOverhead + sizeof(Row) + sizeof(Value);
    const size_t entries_est = target_entries > SIZE_MAX / per_scalar
                                   ? SIZE_MAX
                                   : target_entries * per_scalar;
    const size_t bucket_add = PredictGenericMapBucketAddBytes(
        generic_part_map.size() + target_entries);
    const size_t total_add = SaturatingAddSize(entries_est, bucket_add);
    if (!TryReserveBudget(total_add, in_mem_budget, buffered_bytes, cache)) {
      return false;
    }
    size_t actual_entries_bytes = 0;
    const Status st = RunAllocSafeWithRollback(
        [&]() -> Status {
          auto insert_entry = [&](Row&& key_row, size_t id) {
            actual_entries_bytes = SaturatingAddSize(
                actual_entries_bytes,
                SaturatingAddSize(kGenericPartNodeOverhead,
                                  EstimateRowMemoryBytes(key_row)));
            generic_part_map.emplace(std::move(key_row), id);
          };
          if (dense_part_active) {
            for (size_t i = 0; i < dense_part_gids.size(); ++i) {
              if (dense_part_gids[i] != kEmptyPart) {
                const int64_t kv = static_cast<int64_t>(
                    static_cast<uint64_t>(dense_part_base) +
                    static_cast<uint64_t>(i));
                insert_entry(Row({box_part(kv)}), dense_part_gids[i]);
              }
            }
          }
          for (const auto& [key, id] : flat_int_part_map) {
            insert_entry(Row({box_part(key)}), id);
          }
          if (null_part_idx.has_value()) {
            insert_entry(Row({Value()}), *null_part_idx);
          }
          return Status::kSuccess;
        },
        [&]() noexcept {
          relational_detail::GroupKeyMap().swap(generic_part_map);
          ReleaseBudget(total_add, buffered_bytes, cache);
        });
    if (!st.ok()) {
      return false;
    }
    if (dense_part_active) {
      ReleaseDensePart(buffered_bytes, cache);
    }
    flat_int_part_map = {};
    null_part_idx.reset();
    generic_map_entries_bytes =
        SaturatingAddSize(generic_map_entries_bytes, actual_entries_bytes);
    single_int_part = false;
    ReconcilePartMeta(total_add, buffered_bytes, cache);
    return true;
  }

  // Const-safe final sort (and DENSE_RANK trim to `limit` distinct peer
  // groups) without mutating `store`, `buffered_bytes`, or `grant_cache`.
  void SortPartHeapForFinalize(PartHeap* ph) const {
    if (ph->rows.empty()) {
      return;
    }
    auto entry_less = [this](const Entry& a, const Entry& b) {
      return EntryPrecedes(a, b);
    };
    if (dense) {
      std::sort(ph->rows.begin(), ph->rows.end(), entry_less);
      size_t groups = 0;
      size_t keep = ph->rows.size();
      for (size_t i = 0; i < ph->rows.size(); ++i) {
        if (i == 0 || EntryPrecedes(ph->rows[i - 1], ph->rows[i], false)) {
          if (groups == limit) {
            keep = i;
            break;
          }
          ++groups;
        }
      }
      ph->rows.resize(keep);
    } else {
      // Every entry beyond the heap is tied with its last sorted entry.
      const size_t prefix = std::min(ph->rows.size(), limit);
      std::sort(ph->rows.begin(), ph->rows.begin() + prefix, entry_less);
    }
  }

  [[nodiscard]] bool PassesRejectBoundFrom(const RankingTopKState& src,
                                           const Entry& cand,
                                           const Entry& bound) const {
    bool keep = with_ties;
    bool tied = true;
    if (!order_specs.empty()) {
      size_t start_t = 0;
      if (cand.fast_kind != FastKey0Kind::kNone &&
          bound.fast_kind != FastKey0Kind::kNone) {
        const bool an = cand.fast_kind == FastKey0Kind::kNull;
        const bool bn = bound.fast_kind == FastKey0Kind::kNull;
        if (an || bn) {
          if (an != bn) {
            return order_specs[0].NullsFirst() ? an : !an;
          }
          start_t = 1;
        } else if (cand.fast_kind == bound.fast_kind &&
                   (cand.fast_kind == FastKey0Kind::kInt64 ||
                    cand.fast_kind == FastKey0Kind::kDate ||
                    cand.fast_kind == FastKey0Kind::kTime)) {
          if (cand.fast_i64 != bound.fast_i64) {
            const bool lt = cand.fast_i64 < bound.fast_i64;
            return order_specs[0].Ascending() ? lt : !lt;
          }
          start_t = 1;
        } else if (cand.fast_kind == FastKey0Kind::kDouble &&
                   bound.fast_kind == FastKey0Kind::kDouble) {
          const int c = ColumnStore::CompareRawDouble(
              cand.fast_f64, bound.fast_f64, order_specs[0].Ascending());
          if (c != 0) {
            return c < 0;
          }
          start_t = 1;
        }
      }
      for (size_t t = start_t; t < order_specs.size(); ++t) {
        const slot_t slot = group->order_slots[t];
        const SortKeyOrder& ord = order_specs[t];
        int c = 0;
        if (src.use_columnar && use_columnar) {
          c = ColumnStore::CompareSlotsAcross(src.store, cand.col_slot, store,
                                              bound.col_slot, slot, ord);
        } else if (src.use_columnar) {
          c = ord.Compare(src.store.ReadValue(cand.col_slot, slot),
                          KeyAt(bound.full_row, slot));
        } else {
          c = ord.Compare(KeyAt(cand.full_row, slot),
                          use_columnar ? store.ReadValue(bound.col_slot, slot)
                                       : KeyAt(bound.full_row, slot));
        }
        if (c != 0) {
          keep = (c < 0);
          tied = false;
          break;
        }
      }
    }
    if (tied && !with_ties) {
      keep = cand.seq < bound.seq;
    }
    return keep;
  }
};

struct OocWindowSink::RankingTopKWorker {
  std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache;
  size_t budget_bytes{0};
  size_t in_mem_budget{0};
  uint64_t next_seq{0};
  uint64_t seq_step{1};
  uint64_t input_rows{0};
  size_t buffered_bytes{0};
  bool ooc_mode{false};
  bool spilled{false};
  std::unique_ptr<RankingTopKState> topk_state;
  std::unique_ptr<ExternalSorter> stage0_sorter;
};

// Buffers released before the grant cache that charges them.
struct OocWindowSink::WindowConsumeWorker {
  std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache;
  std::optional<ooc::TupleDataCollection> tuples;
  std::unique_ptr<ExternalSorter> sorter;
  std::unique_ptr<RecursivePartitioner> partitioner;
  size_t buffered_bytes{0};
  uint64_t input_rows{0};
  uint64_t next_seq{0};
  bool spilled{false};
};

OocWindowSink::OocWindowSink(Schema input_schema, Schema output_schema,
                             std::vector<NamedExpression> outputs,
                             bool preserve_input_order, bool spill_capable_plan,
                             size_t plan_memory_budget_bytes,
                             bool input_partition_ordered)
    : input_schema_(std::move(input_schema)),
      output_schema_(std::move(output_schema)),
      outputs_(std::move(outputs)),
      preserve_input_order_(preserve_input_order),
      spill_capable_plan_(spill_capable_plan),
      plan_memory_budget_bytes_(plan_memory_budget_bytes),
      input_partition_ordered_(input_partition_ordered) {}

OocWindowSink::~OocWindowSink() = default;

bool HighRankingLimit::Supports(std::span<const NamedExpression> outputs,
                                size_t win_idx, size_t /*limit*/,
                                const Schema* input_schema) {
  if (win_idx >= outputs.size() || !outputs[win_idx].expression ||
      outputs[win_idx].expression->Type() != TypeTag::kWindowFunctionExp) {
    return false;
  }
  const auto& limiting =
      outputs[win_idx].expression->AsWindowFunctionCallExpression();
  if (!IsRankingWindowFunction(limiting.function)) {
    return false;
  }
  const auto is_safe_expr = [](const Expression& expr) {
    if (!expr) return true;
    const EffectSummary eff = SummarizeEffects(expr);
    return eff.IsPure() && !eff.may_throw && !eff.has_param_slot;
  };
  const auto is_unit_signed_int64_const = [](const Expression& expr) {
    if (!expr || expr->Type() != TypeTag::kConstantValue ||
        SummarizeEffects(expr).has_param_slot) {
      return false;
    }
    const Value& v = expr->AsConstantValue().GetValue();
    return !v.IsNull() && v.type == VT::kInt64 && !v.IsUnsigned() &&
           v.value.int_value >= -1 && v.value.int_value <= 1;
  };
  // MIN/MAX raise on ARRAY inputs and on incomparable STRUCT contents, so the
  // argument must have a statically known scalar domain. Computed expressions
  // stay out: their static type is best-effort (unknown builtins default to
  // VARCHAR even when they return an ARRAY, and so do CASTs to STRUCT).
  const auto is_safe_extremum_arg = [input_schema](const Expression& arg) {
    if (!arg) return false;
    VT type = VT::kNull;
    if (arg->Type() == TypeTag::kConstantValue) {
      const Value& v = arg->AsConstantValue().GetValue();
      if (!v.IsJson() && !v.IsVector()) type = v.type;
    } else if (arg->Type() == TypeTag::kColumnValue &&
               input_schema != nullptr) {
      const int offset =
          input_schema->Offset(arg->AsColumnValue().GetColumnName());
      if (offset >= 0) {
        const Column& column =
            input_schema->GetColumn(static_cast<size_t>(offset));
        if (!column.IsVector()) type = column.Type();
      }
    }
    switch (type) {
      case VT::kInt64:
      case VT::kVarChar:
      case VT::kDouble:
      case VT::kDate:
      case VT::kBytes:
      case VT::kNumeric:
      case VT::kTimestamp:
      case VT::kDatetime:
      case VT::kTime:
      case VT::kInterval:
        return true;
      case VT::kNull:
      case VT::kArray:
      case VT::kStruct:
        return false;
    }
    return false;
  };
  // ROW_NUMBER may cut a peer group; RANK and DENSE_RANK keep it whole.
  const bool keeps_peers = limiting.function != "ROW_NUMBER";
  const std::string expected_key =
      WindowOrderTermsKey(limiting.partition_by, limiting.order_by);
  for (const NamedExpression& output : outputs) {
    const Expression& expr = output.expression;
    if (!expr || expr->Type() != TypeTag::kWindowFunctionExp) {
      return false;
    }
    const auto& call = expr->AsWindowFunctionCallExpression();
    if (WindowOrderTermsKey(call.partition_by, call.order_by) != expected_key ||
        !call.inner_order_by.empty() || call.inner_limit.has_value() ||
        call.exclusion != WFE::kNone || !is_safe_expr(call.where_filter) ||
        !std::ranges::all_of(call.args, is_safe_expr) ||
        !std::ranges::all_of(call.partition_by, is_safe_expr) ||
        !std::ranges::all_of(call.order_by, [&](const WindowOrderTerm& term) {
          return is_safe_expr(term.expression);
        })) {
      return false;
    }
    if (IsRankingWindowFunction(call.function)) {
      if ((call.function != "ROW_NUMBER" && call.order_by.empty()) ||
          !call.args.empty() || call.has_frame ||
          call.where_filter != nullptr || call.distinct || call.ignore_nulls) {
        return false;
      }
      continue;
    }
    const RunningFrame frame = ClassifyRunningAggregate(call);
    if (frame == RunningFrame::kNone ||
        (frame == RunningFrame::kPeers && !keeps_peers)) {
      return false;
    }
    // Without schema/range proofs, SUM/AVG can overflow (INT64/UINT64/NUMERIC)
    // or fail numeric type checks on truncated rows. Stay aligned with
    // WindowTargetSafeToDrop: admit COUNT, MIN and MAX over proven scalars, and
    // SUM of unit INT64 literals {-1, 0, 1}.
    const std::string_view fn = call.function;
    const bool safe_agg =
        (fn == "COUNT" && call.args.size() <= 1) ||
        ((fn == "MIN" || fn == "MAX") && call.args.size() == 1 &&
         is_safe_extremum_arg(call.args[0])) ||
        (fn == "SUM" && call.args.size() == 1 &&
         is_unit_signed_int64_const(call.args[0]));
    if (!safe_agg) {
      return false;
    }
  }
  return true;
}

bool OocWindowSink::TryEnableRankingLimit(size_t win_idx, size_t limit) {
  if (!HighRankingLimit::Supports(outputs_, win_idx, limit, &input_schema_)) {
    return false;
  }
  const std::string& fn =
      outputs_[win_idx].expression->AsWindowFunctionCallExpression().function;
  if (ranking_limit_.has_value() && fn != ranking_function_) return false;
  ranking_function_ = fn;
  ranking_limit_ =
      ranking_limit_.has_value() ? std::min(*ranking_limit_, limit) : limit;
  return true;
}

Status OocWindowSink::BuildGroups() {
  groups_.clear();
  const size_t base_width = input_schema_.ColumnCount() + outputs_.size();
  std::vector<std::string> group_keys;
  group_keys.reserve(outputs_.size());
  for (size_t i = 0; i < outputs_.size(); ++i) {
    const NamedExpression& item = outputs_[i];
    if (item.expression == nullptr ||
        item.expression->Type() != TypeTag::kWindowFunctionExp) {
      return StatusError(SC::kUnknown, "window output is not a window call");
    }
    const WindowFunctionCallExpression& call =
        item.expression->AsWindowFunctionCallExpression();
    RETURN_IF_FAIL(relational_detail::ValidateWindowFunctionCall(call));
    CallSpec spec{.output_idx = i, .expr = {item.expression, &call}};
    const std::string group_key =
        WindowOrderTermsKey(call.partition_by, call.order_by);
    auto it = std::find(group_keys.begin(), group_keys.end(), group_key);
    if (it == group_keys.end()) {
      group_keys.push_back(group_key);
      SpecGroup grp;
      grp.partition_by = call.partition_by;
      grp.order_by = call.order_by;
      const auto bind_key = [&](const Expression& key,
                                std::vector<slot_t>& slots) -> Status {
        // A plain column is already in the row. Reuse it so repeated wide
        // keys do not turn an otherwise admissible row into an oversized one.
        if (key && key->Type() == TypeTag::kColumnValue &&
            CollationOfExpression(key) == Collation::kNone) {
          const int slot =
              input_schema_.Offset(key->AsColumnValue().GetColumnName());
          if (slot >= 0 &&
              std::cmp_less_equal(slot, std::numeric_limits<slot_t>::max())) {
            slots.push_back(static_cast<slot_t>(slot));
            return Status::kSuccess;
          }
        }
        const size_t slot = base_width + 1 + grp.computed_keys.size();
        if (slot > std::numeric_limits<slot_t>::max()) {
          return StatusError(SC::kInvalidArgument,
                             "sort key column index out of range");
        }
        slots.push_back(static_cast<slot_t>(slot));
        grp.computed_keys.push_back(key);
        return Status::kSuccess;
      };
      for (const Expression& key : grp.partition_by) {
        RETURN_IF_FAIL(bind_key(key, grp.partition_slots));
      }
      for (const auto& term : grp.order_by) {
        RETURN_IF_FAIL(bind_key(term.expression, grp.order_slots));
      }
      grp.calls.push_back(std::move(spec));
      groups_.push_back(std::move(grp));
    } else {
      const size_t gidx = static_cast<size_t>(it - group_keys.begin());
      groups_[gidx].calls.push_back(std::move(spec));
    }
  }
  // R8a: Share compatible sort and partition-boundary passes across window
  // groups. Exact matches (after normalizing default NULLS FIRST/LAST) are
  // already merged above; here merge permuted identical PARTITION BY multisets
  // and shorter peer-order-invariant ORDER BY prefixes (including unordered
  // whole-partition aggregates) into the longest compatible SpecGroup.
  if (!ranking_limit_.has_value() && groups_.size() > 1) {
    struct GroupMeta {
      std::string part_key;
      std::vector<std::string> order_tokens;
      bool all_peer_invariant{false};
    };
    std::vector<GroupMeta> metas(groups_.size());
    std::vector<size_t> order(groups_.size());
    for (size_t g = 0; g < groups_.size(); ++g) {
      metas[g].part_key = WindowCanonicalPartitionKey(groups_[g].partition_by);
      metas[g].order_tokens = WindowOrderTokens(groups_[g].order_by);
      metas[g].all_peer_invariant =
          std::ranges::all_of(groups_[g].calls, [](const CallSpec& cs) {
            return IsPeerOrderInvariantWindowCall(*cs.expr);
          });
      order[g] = g;
    }
    std::ranges::stable_sort(order, [&](size_t a, size_t b) {
      return metas[a].order_tokens.size() > metas[b].order_tokens.size();
    });
    std::vector<SpecGroup> merged;
    std::vector<size_t> rep_indices;
    merged.reserve(groups_.size());
    rep_indices.reserve(groups_.size());
    for (const size_t gi : order) {
      size_t target = merged.size();
      for (size_t mi = 0; mi < merged.size(); ++mi) {
        const GroupMeta& rep = metas[rep_indices[mi]];
        if (metas[gi].part_key != rep.part_key ||
            !IsOrderTokenPrefix(metas[gi].order_tokens, rep.order_tokens)) {
          continue;
        }
        const bool same_order_len =
            metas[gi].order_tokens.size() == rep.order_tokens.size();
        if (same_order_len || metas[gi].all_peer_invariant) {
          target = mi;
          break;
        }
      }
      if (target < merged.size()) {
        for (CallSpec& cs : groups_[gi].calls) {
          merged[target].calls.push_back(std::move(cs));
        }
      } else {
        rep_indices.push_back(gi);
        merged.push_back(std::move(groups_[gi]));
      }
    }
    groups_ = std::move(merged);
  }
  // R17: Order distinct PARTITION BY sets into a greedy minimum-sort prefix
  // chain and permute each group's unordered (partition_by, partition_slots)
  // pair so subset successors match a leading prefix of their predecessor.
  if (!ranking_limit_.has_value() && groups_.size() > 1) {
    struct PartSet {
      std::vector<std::string> tokens;
      bool unordered_peer_inv{false};
      bool direct_cols_only{true};
    };
    const size_t ng = groups_.size();
    std::vector<PartSet> psets(ng);
    for (size_t g = 0; g < ng; ++g) {
      psets[g].tokens.reserve(groups_[g].partition_by.size());
      for (const Expression& expr : groups_[g].partition_by) {
        psets[g].tokens.push_back(WindowExprToken(expr));
      }
      std::ranges::sort(psets[g].tokens);
      psets[g].tokens.erase(
          std::unique(psets[g].tokens.begin(), psets[g].tokens.end()),
          psets[g].tokens.end());
      psets[g].direct_cols_only = groups_[g].computed_keys.empty();
      psets[g].unordered_peer_inv =
          groups_[g].order_by.empty() &&
          std::ranges::all_of(groups_[g].calls, [](const CallSpec& cs) {
            return IsPeerOrderInvariantWindowCall(*cs.expr);
          });
    }
    auto is_subset = [](const PartSet& sub, const PartSet& sup) noexcept {
      if (sub.tokens.size() > sup.tokens.size()) return false;
      return std::ranges::includes(sup.tokens, sub.tokens);
    };
    auto overlap = [](const PartSet& a, const PartSet& b) noexcept {
      size_t i = 0, j = 0, n = 0;
      while (i < a.tokens.size() && j < b.tokens.size()) {
        if (a.tokens[i] == b.tokens[j]) {
          ++n;
          ++i;
          ++j;
        } else if (a.tokens[i] < b.tokens[j]) {
          ++i;
        } else {
          ++j;
        }
      }
      return n;
    };
    std::vector<bool> used(ng, false);
    std::vector<size_t> chain;
    chain.reserve(ng);
    size_t first = 0;
    for (size_t g = 1; g < ng; ++g) {
      const bool better =
          psets[g].tokens.size() != psets[first].tokens.size()
              ? psets[g].tokens.size() > psets[first].tokens.size()
              : (!groups_[g].order_by.empty() &&
                 groups_[first].order_by.empty());
      if (better) first = g;
    }
    used[first] = true;
    chain.push_back(first);
    while (chain.size() < ng) {
      const size_t cur = chain.back();
      size_t best = ng;
      int best_tier = -1;
      size_t best_score = 0;
      size_t best_size = 0;
      for (size_t cand = 0; cand < ng; ++cand) {
        if (used[cand]) continue;
        const bool sub = is_subset(psets[cand], psets[cur]);
        const int tier = (sub && psets[cand].unordered_peer_inv &&
                          psets[cand].direct_cols_only)
                             ? 2
                             : (sub ? 1 : 0);
        const size_t score = overlap(psets[cur], psets[cand]);
        const size_t csz = psets[cand].tokens.size();
        if (best == ng || tier > best_tier ||
            (tier == best_tier && (score > best_score ||
                                   (score == best_score && csz > best_size)))) {
          best = cand;
          best_tier = tier;
          best_score = score;
          best_size = csz;
        }
      }
      used[best] = true;
      chain.push_back(best);
    }
    std::vector<SpecGroup> reordered;
    reordered.reserve(ng);
    for (const size_t idx : chain) {
      reordered.push_back(std::move(groups_[idx]));
    }
    groups_ = std::move(reordered);
    // Align each predecessor's unordered PARTITION BY order so its subset
    // successor matches as a leading prefix (move from back to front so a
    // chain [a,b,c] -> [a,b] -> [a] stays prefix-aligned across all steps).
    for (size_t g = ng - 1; g > 0; --g) {
      const SpecGroup& sub = groups_[g];
      SpecGroup& sup = groups_[g - 1];
      std::vector<std::string> sub_toks;
      sub_toks.reserve(sub.partition_by.size());
      for (const Expression& e : sub.partition_by) {
        sub_toks.push_back(WindowExprToken(e));
      }
      std::vector<std::string> sup_toks;
      sup_toks.reserve(sup.partition_by.size());
      for (const Expression& e : sup.partition_by) {
        sup_toks.push_back(WindowExprToken(e));
      }
      std::vector<size_t> perm;
      perm.reserve(sup.partition_by.size());
      std::vector<bool> taken(sup.partition_by.size(), false);
      bool all_found = true;
      for (const std::string& tok : sub_toks) {
        size_t pos = sup_toks.size();
        for (size_t j = 0; j < sup_toks.size(); ++j) {
          if (!taken[j] && sup_toks[j] == tok) {
            pos = j;
            break;
          }
        }
        if (pos == sup_toks.size()) {
          all_found = false;
          break;
        }
        taken[pos] = true;
        perm.push_back(pos);
      }
      if (!all_found) continue;
      for (size_t j = 0; j < sup_toks.size(); ++j) {
        if (!taken[j]) perm.push_back(j);
      }
      std::vector<Expression> new_pb;
      std::vector<slot_t> new_ps;
      new_pb.reserve(perm.size());
      new_ps.reserve(perm.size());
      for (const size_t j : perm) {
        new_pb.push_back(std::move(sup.partition_by[j]));
        new_ps.push_back(sup.partition_slots[j]);
      }
      sup.partition_by = std::move(new_pb);
      sup.partition_slots = std::move(new_ps);
    }
  }
  return Status::kSuccess;
}

bool OocWindowSink::SupportsParallelConsume() const noexcept {
  if (!ranking_limit_.has_value()) {
    return SupportsParallelPartitionConsume();
  }
  if (preserve_input_order_) {
    return false;
  }
  for (const NamedExpression& item : outputs_) {
    if (item.expression == nullptr ||
        item.expression->Type() != TypeTag::kWindowFunctionExp) {
      return false;
    }
    const auto& call = item.expression->AsWindowFunctionCallExpression();
    for (const Expression& p : call.partition_by) {
      if (relational_detail::ContainsQuery(p)) {
        return false;
      }
    }
    for (const WindowOrderTerm& o : call.order_by) {
      if (relational_detail::ContainsQuery(o.expression)) {
        return false;
      }
    }
  }
  return true;
}

bool OocWindowSink::SupportsParallelPartitionConsume() const noexcept {
  // Workers only append raw input tuples; window values are computed after
  // Combine. Both partitioned and unpartitioned windows are eligible because
  // unpartitioned windows leave `partition_spill_ok_` false (spilling to
  // `ExternalSorter` via `CombineWindowWorkers`) and finalize after `Combine`
  // via `TryFinalizeTupleWindow` or the OOC sorter chain. Arrival order across
  // workers is arbitrary, so only `preserve_input_order_` forces serial
  // consume (matching `Finalize()`'s `restore_order`,
  // `FlushCurrentStreamPartition()`'s `need_restore`,
  // `SupportsParallelConsume()`, and `HighProgram::AnalyzeOrder`). When
  // `input_partition_ordered_` is set without `preserve_input_order_`, `Init()`
  // picks parallel tuple consumption for `worker_count > 1` (not relying on
  // arrival partition clustering) and keeps `partition_stream_mode_` for
  // `worker_count == 1`. A worker that leaves the tuple path evaluates computed
  // PARTITION BY / ORDER BY keys on its own thread, so those must be pure (no
  // subquery needs the caller's evaluation context).
  if (preserve_input_order_ || ranking_limit_.has_value() || outputs_.empty() ||
      !ooc::TupleRowLayout::CanRepresent(input_schema_)) {
    return false;
  }
  try {
    const auto pure_key = [](const Expression& expr) {
      return expr != nullptr && SummarizeEffects(expr).IsPure();
    };
    for (const NamedExpression& item : outputs_) {
      if (item.expression == nullptr ||
          item.expression->Type() != TypeTag::kWindowFunctionExp ||
          relational_detail::ContainsQuery(item.expression)) {
        return false;
      }
      const auto& call = item.expression->AsWindowFunctionCallExpression();
      if (!std::ranges::all_of(call.partition_by, pure_key) ||
          !std::ranges::all_of(call.order_by, [&](const WindowOrderTerm& t) {
            return pure_key(t.expression);
          })) {
        return false;
      }
    }
  } catch (...) {
    return false;
  }
  return true;
}

size_t OocWindowSink::LiveBudgetBytes(
    const PipelineContext& ctx) const noexcept {
  size_t b = ctx.OperatorBudgetBytes();
  if (plan_memory_budget_bytes_ > 0 &&
      !plan_cap_lifted_.load(std::memory_order_relaxed)) {
    b = b > 0 ? std::min(b, plan_memory_budget_bytes_)
              : plan_memory_budget_bytes_;
  }
  return b;
}

bool OocWindowSink::TryReserveWindowBytes(
    PipelineContext* ctx, size_t current, size_t add,
    QueryMemoryGrant::LocalBatchCache* cache) const {
  const auto in_mem_budget = [&]() noexcept -> size_t {
    const size_t b = LiveBudgetBytes(*ctx);
    return b > 0 ? std::max<size_t>(b, kMinWindowMemBudget) : 0;
  };
  if (WillAddExceed(current, add, in_mem_budget())) {
    // A grant that can grow past the planner's estimate lifts the plan cap.
    const size_t sat_need = current > std::numeric_limits<size_t>::max() - add
                                ? std::numeric_limits<size_t>::max()
                                : current + add;
    if (ctx->TryGrowOperatorBudget(sat_need, 0) &&
        plan_memory_budget_bytes_ > 0) {
      plan_cap_lifted_.store(true, std::memory_order_relaxed);
    }
  }
  if (WillAddExceed(current, add, in_mem_budget())) {
    return false;
  }
  if (cache == nullptr || cache->Reserve(add)) {
    return true;
  }
  if (!ctx->TryGrowOperatorBudget(0, add)) {
    return false;
  }
  return !WillAddExceed(current, add, in_mem_budget()) && cache->Reserve(add);
}

Status OocWindowSink::ConsumeParallelWindowTile(PipelineContext* ctx,
                                                size_t worker_id,
                                                const TileView& input,
                                                bool always_spill) {
  if (worker_id >= window_workers_.size() ||
      window_workers_[worker_id] == nullptr) {
    return StatusError(SC::kInvalidArgument, "window worker_id out of range");
  }
  WindowConsumeWorker* w = window_workers_[worker_id].get();
  w->input_rows += input.Size();
  // The shared total is charged before the budget check so concurrent
  // workers never overshoot the sink's budget together.
  auto reserve = [&](size_t bytes) -> bool {
    const size_t prev =
        parallel_buffered_bytes_.fetch_add(bytes, std::memory_order_relaxed);
    ScopeExit rollback([&]() noexcept {
      parallel_buffered_bytes_.fetch_sub(bytes, std::memory_order_relaxed);
    });
    if (TryReserveWindowBytes(ctx, prev, bytes, &*w->grant_cache)) {
      rollback.Release();
      return true;
    }
    return false;
  };
  if (w->sorter == nullptr && w->partitioner == nullptr &&
      w->tuples.has_value()) {
    const size_t est = input.Size() * w->tuples->Layout().RowWidth();
    bool representable = true;
    if (!always_spill && reserve(est)) {
      const size_t before_bytes = w->tuples->MemoryBytes();
      const StatusOr<bool> appended = RunAllocSafeWithRollback(
          [&]() -> StatusOr<bool> { return w->tuples->AppendTile(input); },
          [&]() {
            w->tuples->Clear();
            w->grant_cache->ReleaseAll();
            parallel_buffered_bytes_.fetch_sub(w->buffered_bytes + est,
                                               std::memory_order_relaxed);
            w->buffered_bytes = 0;
          },
          "window worker tuple append allocation failed",
          SC::kMemoryLimitExceeded);
      if (!appended.HasValue()) {
        return appended.GetStatus();
      }
      if (appended.Value()) {
        const size_t after_bytes = w->tuples->MemoryBytes();
        const size_t actual =
            after_bytes >= before_bytes ? after_bytes - before_bytes : 0;
        if (actual > est && !reserve(actual - est)) {
          w->buffered_bytes += est;
          return TransitionWindowWorkerToOoc(ctx, w, /*allow_partitions=*/true);
        }
        if (est > actual) {
          w->grant_cache->Release(est - actual);
          parallel_buffered_bytes_.fetch_sub(est - actual,
                                             std::memory_order_relaxed);
        }
        w->buffered_bytes += actual;
        return Status::kSuccess;
      }
      w->grant_cache->Release(est);
      parallel_buffered_bytes_.fetch_sub(est, std::memory_order_relaxed);
      representable = false;
    }
    RETURN_IF_FAIL(TransitionWindowWorkerToOoc(ctx, w, representable));
  }
  if (w->partitioner != nullptr) {
    if (ooc::TupleRowLayout::CanRepresent(input)) {
      return w->partitioner->AddTile(input);
    }
    RETURN_IF_FAIL(WorkerPartitionsToSorter(ctx, w));
  }
  return AppendTileRangeToSorter(
      ctx, input_schema_, input_schema_.ColumnCount() + outputs_.size(),
      groups_[0], input, 0, &w->next_seq, worker_count_, w->sorter.get(),
      *runtime_spilled_, &w->spilled);
}

Status OocWindowSink::TransitionWindowWorkerToOoc(PipelineContext* ctx,
                                                  WindowConsumeWorker* w,
                                                  bool allow_partitions) {
  if (w->sorter != nullptr || w->partitioner != nullptr) {
    return Status::kSuccess;
  }
  const size_t live = LiveBudgetBytes(*ctx);
  const size_t worker_budget =
      std::max<size_t>(kMinWindowMemBudget, live / worker_count_);
  if (allow_partitions && partition_spill_ok_) {
    std::unique_ptr<RecursivePartitioner> partitioner =
        MakeTuplePartitioner(ctx, worker_budget);
    if (w->tuples.has_value()) {
      RETURN_IF_FAIL(
          AddTuplesToPartitioner(ctx, *w->tuples, partitioner.get()));
      w->tuples.reset();
    }
    parallel_buffered_bytes_.fetch_sub(w->buffered_bytes,
                                       std::memory_order_relaxed);
    w->buffered_bytes = 0;
    w->grant_cache->ReleaseAll();
    w->spilled = true;
    runtime_spilled_->store(true, std::memory_order_relaxed);
    w->partitioner = std::move(partitioner);
    return Status::kSuccess;
  }
  const size_t base_cols = input_schema_.ColumnCount() + outputs_.size();
  ASSIGN_OR_RETURN(std::unique_ptr<ExternalSorter>, sorter,
                   MakeWindowGroupSorter(
                       ctx, input_schema_, base_cols, groups_[0], worker_budget,
                       ProcessMemoryBudget::Global().AlwaysSpillEnabled()));
  if (w->tuples.has_value()) {
    if (!w->tuples->Empty()) {
      runtime_row_fallbacks_->fetch_add(1, std::memory_order_relaxed);
    }
    RETURN_IF_FAIL(AppendTuplesToSorter(
        ctx, input_schema_, base_cols, groups_[0], *w->tuples, &w->next_seq,
        worker_count_, sorter.get(), *runtime_spilled_, &w->spilled));
    w->tuples.reset();
  }
  parallel_buffered_bytes_.fetch_sub(w->buffered_bytes,
                                     std::memory_order_relaxed);
  w->buffered_bytes = 0;
  w->grant_cache->ReleaseAll();
  w->sorter = std::move(sorter);
  return Status::kSuccess;
}

Status OocWindowSink::WorkerPartitionsToSorter(PipelineContext* ctx,
                                               WindowConsumeWorker* w) {
  PartitionLeafSet leaves(&ctx->spill_store);
  RETURN_IF_FAIL(w->partitioner->Finalize(&leaves));
  w->partitioner.reset();
  const size_t worker_budget = std::max<size_t>(
      kMinWindowMemBudget, LiveBudgetBytes(*ctx) / worker_count_);
  const size_t base_cols = input_schema_.ColumnCount() + outputs_.size();
  ASSIGN_OR_RETURN(std::unique_ptr<ExternalSorter>, sorter,
                   MakeWindowGroupSorter(
                       ctx, input_schema_, base_cols, groups_[0], worker_budget,
                       ProcessMemoryBudget::Global().AlwaysSpillEnabled()));
  RETURN_IF_FAIL(DrainLeavesToSorter(ctx, input_schema_, base_cols, groups_[0],
                                     &leaves, &w->next_seq, worker_count_,
                                     sorter.get(), *runtime_spilled_));
  runtime_row_fallbacks_->fetch_add(1, std::memory_order_relaxed);
  w->sorter = std::move(sorter);
  return Status::kSuccess;
}

std::unique_ptr<RecursivePartitioner> OocWindowSink::MakeTuplePartitioner(
    PipelineContext* ctx, size_t budget_bytes) const {
  // Every partitioner of this sink writes straight to the same root hash
  // bits, so the leaves of one root bucket from any worker form whole
  // partitions; oversized buckets stay leaves for a child to split.
  RecursivePartitioner::Options opts;
  opts.spill_store = &ctx->spill_store;
  opts.memory_budget_bytes = std::max(budget_bytes, kMinWindowMemBudget);
  opts.grant = &ctx->grant;
  opts.max_depth = 0;
  opts.force_spill = true;
  opts.fixed_root_fanout_bits = partition_fanout_bits_;
  opts.initial_bit_offset = partition_bit_offset_;
  return std::make_unique<RecursivePartitioner>(
      opts,
      RecursivePartitioner::TileHashFn(
          [cols = partition_key_cols_](const TileView& tile, uint64_t* hashes) {
            ooc::HashTupleKeys(tile, cols, hashes);
          }));
}

Status OocWindowSink::StartPartitionSpill(PipelineContext* ctx) {
  std::unique_ptr<RecursivePartitioner> partitioner =
      MakeTuplePartitioner(ctx, budget_bytes_);
  if (in_mem_tuples_.has_value()) {
    RETURN_IF_FAIL(
        AddTuplesToPartitioner(ctx, *in_mem_tuples_, partitioner.get()));
    in_mem_tuples_.reset();
  }
  buffered_bytes_ = 0;
  if (grant_cache_.has_value()) {
    grant_cache_->ReleaseAll();
  }
  runtime_spilled_->store(true, std::memory_order_relaxed);
  tuple_partitioner_ = std::move(partitioner);
  return Status::kSuccess;
}

Status OocWindowSink::PartitionBufferedTuples(PipelineContext* ctx,
                                              PartitionLeafSet* leaves) {
  // Tasks scatter disjoint blocks into their own partitioners; all of them
  // use the same root bits, so their leaves group by root bucket.
  const ooc::TupleDataCollection& tuples = *in_mem_tuples_;
  const size_t blocks = tuples.BlockCount();
  const size_t tasks = std::max<size_t>(
      1, ParallelWorkerCount(std::min(std::max<size_t>(1, ctx->permitted_dop),
                                      std::max<size_t>(1, blocks / 4))));
  std::vector<std::unique_ptr<RecursivePartitioner>> partitioners;
  RETURN_IF_FAIL(RunAllocSafe(
      [&]() {
        partitioners.resize(tasks);
        for (auto& partitioner : partitioners) {
          partitioner = MakeTuplePartitioner(ctx, budget_bytes_ / tasks);
        }
      },
      "window partition allocation failed", SC::kMemoryLimitExceeded));
  std::vector<Status> statuses(tasks, Status::kSuccess);
  RETURN_IF_FAIL(RunParallelTasks(tasks, [&](size_t t) {
    TileArena block_arena = MakePipelineWireArena();
    TileView tile;
    for (size_t b = t; b < blocks; b += tasks) {
      tile.Reset();
      block_arena.Reset();
      Status st = tuples.ScatterBlockToTile(b, block_arena, &tile);
      if (st.ok()) {
        st = partitioners[t]->AddTile(tile);
      }
      if (!st.ok()) {
        statuses[t] = st;
        return;
      }
    }
  }));
  for (const Status& st : statuses) {
    RETURN_IF_FAIL(st);
  }
  // Staged tiles of later partitioners share ctx->grant, so write them all
  // out before the first Finalize needs split headroom.
  for (auto& partitioner : partitioners) {
    RETURN_IF_FAIL(partitioner->FlushStagedTiles());
  }
  for (auto& partitioner : partitioners) {
    PartitionLeafSet part_leaves(&ctx->spill_store);
    RETURN_IF_FAIL(partitioner->Finalize(&part_leaves));
    partitioner.reset();
    RETURN_IF_FAIL(leaves->AdoptFrom(std::move(part_leaves)));
  }
  in_mem_tuples_.reset();
  buffered_bytes_ = 0;
  if (grant_cache_.has_value()) {
    grant_cache_->ReleaseAll();
  }
  runtime_spilled_->store(true, std::memory_order_relaxed);
  return Status::kSuccess;
}

Status OocWindowSink::SpillBufferedTuples(PipelineContext* ctx) {
  if (partition_spill_ok_ && in_mem_tuples_.has_value()) {
    return StartPartitionSpill(ctx);
  }
  return TransitionToOoc(ctx);
}

Status OocWindowSink::AbandonPartitionSpill(PipelineContext* ctx) {
  PartitionLeafSet leaves(&ctx->spill_store);
  RETURN_IF_FAIL(tuple_partitioner_->Finalize(&leaves));
  tuple_partitioner_.reset();
  const size_t base_cols = input_schema_.ColumnCount() + outputs_.size();
  ASSIGN_OR_RETURN(
      std::unique_ptr<ExternalSorter>, sorter,
      MakeWindowGroupSorter(
          ctx, input_schema_, base_cols, groups_[0], LiveBudgetBytes(*ctx),
          ProcessMemoryBudget::Global().AlwaysSpillEnabled()));
  RETURN_IF_FAIL(DrainLeavesToSorter(ctx, input_schema_, base_cols, groups_[0],
                                     &leaves, &next_seq_, 1, sorter.get(),
                                     *runtime_spilled_));
  runtime_row_fallbacks_->fetch_add(1, std::memory_order_relaxed);
  stage0_sorter_ = std::move(sorter);
  ooc_mode_ = true;
  return Status::kSuccess;
}

StatusOr<std::shared_ptr<PipelineSource>> OocWindowSink::MakePartitionSource(
    PipelineContext* ctx, PartitionLeafSet leaves) {
  grant_cache_.reset();
  runtime_spilled_->store(true, std::memory_order_relaxed);
  std::vector<std::vector<size_t>> groups;
  RETURN_IF_FAIL(RunAllocSafe(
      [&]() { groups = GroupLeavesByRootBucket(leaves); },
      "window partition grouping allocation failed", SC::kMemoryLimitExceeded));
  runtime_partitions_->store(groups.size(), std::memory_order_relaxed);
  auto make_child =
      [in_schema = input_schema_, out_schema = output_schema_,
       outputs = outputs_, spill_capable = spill_capable_plan_,
       plan_budget = plan_memory_budget_bytes_, depth = partition_spill_depth_,
       offset = partition_bit_offset_ + partition_fanout_bits_,
       tuple_partitions = runtime_tuple_partitions_,
       row_fallbacks = runtime_row_fallbacks_](bool allow_repartition) {
        auto child = std::make_shared<OocWindowSink>(
            in_schema, out_schema, outputs, /*preserve_input_order=*/false,
            spill_capable, plan_budget, /*input_partition_ordered=*/false);
        child->partition_spill_depth_ =
            allow_repartition ? depth + 1 : kMaxWindowPartitionDepth;
        child->partition_bit_offset_ = offset;
        child->runtime_tuple_partitions_ = tuple_partitions;
        child->runtime_row_fallbacks_ = row_fallbacks;
        return child;
      };
  // Children evaluate on pull workers only when no execution runtime tracks
  // non-atomic layout timers and no expression needs the caller's evaluation
  // context.
  bool parallel_safe = ctx == nullptr || ctx->txn == nullptr ||
                       ctx->txn->execution_runtime() == nullptr;
  if (parallel_safe) {
    try {
      const auto pure = [](const Expression& expr) {
        return expr == nullptr || SummarizeEffects(expr).IsPure();
      };
      for (const NamedExpression& item : outputs_) {
        parallel_safe =
            parallel_safe && item.expression != nullptr &&
            item.expression->Type() == TypeTag::kWindowFunctionExp &&
            !ExpressionContainsQuery(item.expression) &&
            std::ranges::all_of(ExpressionChildren(item.expression), pure);
      }
    } catch (...) {
      parallel_safe = false;
    }
  }
  // The partitions sit in the spill store; each child registers its own
  // consumer while it holds a partition.
  consumer_guard_.reset();
  return std::shared_ptr<PipelineSource>(
      std::make_shared<WindowTuplePartitionSource>(
          std::move(leaves), std::move(groups), std::move(make_child),
          outputs_.size(), parallel_safe, runtime_tuple_partitions_));
}

Status OocWindowSink::CombineWindowWorkers(PipelineContext* ctx) {
  std::vector<std::unique_ptr<WindowConsumeWorker>> workers =
      std::move(window_workers_);
  window_workers_.clear();
  parallel_window_mode_ = false;
  parallel_buffered_bytes_.store(0, std::memory_order_relaxed);
  bool any_ooc = false;
  bool any_partitions = false;
  for (const auto& w : workers) {
    input_rows_ += w->input_rows;
    any_ooc = any_ooc || w->sorter != nullptr;
    any_partitions = any_partitions || w->partitioner != nullptr;
  }
  budget_bytes_ = LiveBudgetBytes(*ctx);
  in_mem_budget_ = budget_bytes_ > 0
                       ? std::max<size_t>(budget_bytes_, kMinWindowMemBudget)
                       : 0;
  // Worker partitioners are finalized one at a time below; staged tiles of the
  // others would otherwise hold ctx->grant while each one splits.
  for (const auto& w : workers) {
    if (w->partitioner != nullptr) {
      RETURN_IF_FAIL(w->partitioner->FlushStagedTiles());
    }
  }
  if (!any_ooc && !any_partitions) {
    // Zero-copy: the worker blocks and their grant charges move over.
    for (auto& w : workers) {
      RETURN_IF_FAIL(RunAllocSafe(
          [&]() { in_mem_tuples_->AdoptFrom(std::move(*w->tuples)); },
          "window worker tuple merge allocation failed",
          SC::kMemoryLimitExceeded));
      buffered_bytes_ += w->buffered_bytes;
      grant_cache_->Absorb(std::move(*w->grant_cache));
      w.reset();
    }
    return Status::kSuccess;
  }
  if (!any_ooc) {
    // Some worker spilled partitions: the rest join them on the same root
    // bits, and Finalize streams the partitions through tuple child sinks.
    PartitionLeafSet all(&ctx->spill_store);
    // Finalize the spilled workers before building `rest`, so no split runs
    // while `rest` holds staged or in-memory tiles on ctx->grant.
    for (auto& w : workers) {
      if (w->partitioner != nullptr) {
        PartitionLeafSet leaves(&ctx->spill_store);
        RETURN_IF_FAIL(w->partitioner->Finalize(&leaves));
        RETURN_IF_FAIL(all.AdoptFrom(std::move(leaves)));
        w.reset();
      }
    }
    std::unique_ptr<RecursivePartitioner> rest;
    for (auto& w : workers) {
      if (w == nullptr) {
        continue;
      }
      if (w->tuples.has_value() && !w->tuples->Empty()) {
        if (rest == nullptr) {
          rest = MakeTuplePartitioner(ctx, budget_bytes_);
        }
        RETURN_IF_FAIL(AddTuplesToPartitioner(ctx, *w->tuples, rest.get()));
      }
      w.reset();
    }
    if (rest != nullptr) {
      PartitionLeafSet leaves(&ctx->spill_store);
      RETURN_IF_FAIL(rest->Finalize(&leaves));
      RETURN_IF_FAIL(all.AdoptFrom(std::move(leaves)));
    }
    in_mem_tuples_.reset();
    buffered_bytes_ = 0;
    partition_leaves_.emplace(std::move(all));
    return Status::kSuccess;
  }

  // A worker left the tuple path: every worker feeds one keyed-row sorter so
  // Finalize runs the regular OOC chain.
  const bool always_spill =
      ProcessMemoryBudget::Global().AlwaysSpillEnabled() ||
      ctx->grant.SpillRequested();
  const SpecGroup& grp = groups_[0];
  const size_t p_count = grp.partition_by.size();
  const size_t o_count = grp.order_by.size();
  std::vector<SortKeyOrder> merged_order_specs;
  merged_order_specs.reserve(o_count);
  for (const WindowOrderTerm& t : grp.order_by) {
    merged_order_specs.emplace_back(t.ascending, t.nulls_first,
                                    CollationOfExpression(t.expression));
  }
  for (const auto& w : workers) {
    if (w->sorter == nullptr) {
      continue;
    }
    const std::span<const SortKeyOrder> sk = w->sorter->KeyOrders();
    if (sk.size() < p_count + o_count) {
      return StatusError(SC::kCorrupt,
                         "window sorter key count smaller than group");
    }
    for (size_t t = 0; t < o_count; ++t) {
      RETURN_IF_FAIL(merged_order_specs[t].Merge(sk[p_count + t]));
    }
  }
  const size_t base_cols = input_schema_.ColumnCount() + outputs_.size();
  ASSIGN_OR_RETURN(std::unique_ptr<ExternalSorter>, merged,
                   MakeWindowGroupSorter(ctx, input_schema_, base_cols, grp,
                                         budget_bytes_, always_spill));
  RETURN_IF_FAIL(merged->MergeKeyOrders(merged_order_specs, p_count));
  for (auto& w : workers) {
    if (w->partitioner != nullptr) {
      PartitionLeafSet leaves(&ctx->spill_store);
      RETURN_IF_FAIL(w->partitioner->Finalize(&leaves));
      w->partitioner.reset();
      RETURN_IF_FAIL(DrainLeavesToSorter(ctx, input_schema_, base_cols, grp,
                                         &leaves, &w->next_seq, worker_count_,
                                         merged.get(), *runtime_spilled_));
      runtime_row_fallbacks_->fetch_add(1, std::memory_order_relaxed);
    }
    if (w->sorter != nullptr) {
      RETURN_IF_FAIL(w->sorter->Finish());
      if (w->sorter->Spilled()) {
        runtime_spilled_->store(true, std::memory_order_relaxed);
      }
      Row r;
      size_t iter = 0;
      while (true) {
        if ((iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(ctx->CheckCancelled());
        }
        ASSIGN_OR_RETURN(bool, got, w->sorter->NextRow(&r));
        if (!got) {
          break;
        }
        RETURN_IF_FAIL(merged->AddRow(std::move(r)));
      }
      w->sorter.reset();
    }
    if (w->tuples.has_value()) {
      if (!w->tuples->Empty()) {
        runtime_row_fallbacks_->fetch_add(1, std::memory_order_relaxed);
      }
      RETURN_IF_FAIL(AppendTuplesToSorter(
          ctx, input_schema_, base_cols, grp, *w->tuples, &w->next_seq,
          worker_count_, merged.get(), *runtime_spilled_));
    }
    w.reset();
  }
  if (merged->Spilled()) {
    runtime_spilled_->store(true, std::memory_order_relaxed);
  }
  in_mem_tuples_.reset();
  buffered_bytes_ = 0;
  stage0_sorter_ = std::move(merged);
  ooc_mode_ = true;
  return Status::kSuccess;
}

std::unique_ptr<OocWindowSink::RankingTopKState>
OocWindowSink::MakeRankingTopKState() const {
  auto st = std::make_unique<RankingTopKState>();
  st->limit = *ranking_limit_;
  const std::string_view fn = ranking_function_;
  st->with_ties = (fn == "RANK" || fn == "DENSE_RANK");
  st->dense = fn == "DENSE_RANK";
  st->rank_only = std::ranges::all_of(groups_[0].calls, [](const auto& cs) {
    return IsRankingWindowFunction(cs.expr->function);
  });
  st->input_width = input_schema_.ColumnCount();
  st->base_cols = st->input_width + outputs_.size();
  st->group = groups_.data();
  st->order_specs.reserve(groups_[0].order_by.size());
  for (const WindowOrderTerm& t : groups_[0].order_by) {
    st->order_specs.emplace_back(t.ascending, t.nulls_first,
                                 CollationOfExpression(t.expression));
  }
  if (!groups_[0].order_slots.empty() &&
      groups_[0].order_slots[0] < st->input_width && !st->order_specs.empty() &&
      st->order_specs[0].KeyCollation() == Collation::kNone) {
    st->fast_key0_slot = groups_[0].order_slots[0];
  }
  st->part_key_scratch.resize(groups_[0].partition_by.size());
  st->unpartitioned = groups_[0].partition_by.empty();
  if (!st->unpartitioned && groups_[0].partition_by.size() == 1 &&
      groups_[0].partition_slots[0] < st->input_width) {
    const Column& pcol = input_schema_.GetColumn(groups_[0].partition_slots[0]);
    if (pcol.Type() == VT::kVarChar && pcol.GetCollation() == 0 &&
        !pcol.IsVector()) {
      st->single_varchar_part = true;
    } else {
      st->single_int_part = true;
    }
  }
  if (groups_[0].computed_keys.empty() &&
      st->store.InitFromSchema(input_schema_)) {
    st->use_columnar = true;
  }
  return st;
}

Status OocWindowSink::Init(PipelineContext* ctx, size_t worker_count) {
  worker_count_ = std::max<size_t>(1, worker_count);
  topk_workers_.clear();
  topk_shards_.clear();
  parallel_topk_mode_ = false;
  window_workers_.clear();
  parallel_window_mode_ = false;
  parallel_buffered_bytes_.store(0, std::memory_order_relaxed);
  plan_cap_lifted_.store(false, std::memory_order_relaxed);
  tuple_partitioner_.reset();
  partition_leaves_.reset();
  tuple_finalize_needs_memory_ = false;
  combined_ = false;
  consumer_guard_.emplace(&ctx->grant);
  budget_bytes_ = LiveBudgetBytes(*ctx);
  in_mem_budget_ = budget_bytes_ > 0
                       ? std::max<size_t>(budget_bytes_, kMinWindowMemBudget)
                       : 0;
  grant_cache_.emplace(&ctx->grant, ComputeOocGrantRefillBytes(budget_bytes_));
  RETURN_IF_FAIL(BuildGroups());
  bool all_share_partition =
      !groups_.empty() && !groups_[0].partition_by.empty();
  if (all_share_partition && groups_.size() > 1) {
    const std::string p0 = WindowCanonicalPartitionKey(groups_[0].partition_by);
    for (size_t g = 1; g < groups_.size(); ++g) {
      if (WindowCanonicalPartitionKey(groups_[g].partition_by) != p0) {
        all_share_partition = false;
        break;
      }
    }
  }
  const bool want_parallel_window =
      worker_count_ > 1 && SupportsParallelPartitionConsume();
  partition_stream_mode_ = input_partition_ordered_ && all_share_partition &&
                           !ranking_limit_.has_value() && !want_parallel_window;
  ranking_topk_active_ = false;
  topk_state_.reset();
  if (ranking_limit_.has_value() && groups_.size() == 1 && !outputs_.empty()) {
    // TryEnableRankingLimit validated every output and the shared ordering.
    ranking_topk_active_ = true;
    if (worker_count_ > 1 && SupportsParallelConsume()) {
      parallel_topk_mode_ = true;
      const size_t per_worker_budget =
          budget_bytes_ > 0 ? std::max<size_t>(size_t{16} << 10,
                                               budget_bytes_ / worker_count_)
                            : 0;
      const size_t per_worker_in_mem =
          per_worker_budget > 0
              ? std::max<size_t>(per_worker_budget / 2, size_t{8} << 10)
              : 0;
      const size_t per_worker_refill =
          ComputeOocGrantRefillBytes(per_worker_budget, size_t{16} << 10);
      topk_workers_.resize(worker_count_);
      for (size_t wi = 0; wi < worker_count_; ++wi) {
        auto w = std::make_unique<RankingTopKWorker>();
        w->budget_bytes = per_worker_budget;
        w->in_mem_budget = per_worker_in_mem;
        w->next_seq = wi;
        w->seq_step = worker_count_;
        w->topk_state = MakeRankingTopKState();
        w->grant_cache.emplace(&ctx->grant, per_worker_refill);
        topk_workers_[wi] = std::move(w);
      }
    } else {
      topk_state_ = MakeRankingTopKState();
    }
  }
  ooc_mode_ = false;
  next_seq_ = 0;
  input_rows_ = 0;
  buffered_bytes_ = 0;
  in_mem_tuples_.reset();
  in_mem_rows_.clear();
  if (!partition_stream_mode_ && !ranking_topk_active_ &&
      ooc::TupleRowLayout::CanRepresent(input_schema_)) {
    ooc::TupleRowLayout layout;
    if (layout.Initialize(input_schema_)) {
      in_mem_tuples_.emplace(std::move(layout));
    }
  }
  if (worker_count_ > 1 && in_mem_tuples_.has_value() &&
      SupportsParallelPartitionConsume()) {
    // Each worker appends to its own tuple buffer; Combine adopts the blocks.
    parallel_window_mode_ = true;
    const size_t per_worker_refill = ComputeOocGrantRefillBytes(
        budget_bytes_ / worker_count_, size_t{16} << 10);
    window_workers_.resize(worker_count_);
    for (size_t wi = 0; wi < worker_count_; ++wi) {
      auto w = std::make_unique<WindowConsumeWorker>();
      w->grant_cache.emplace(&ctx->grant, per_worker_refill);
      w->tuples.emplace(in_mem_tuples_->Layout());
      w->next_seq = wi;
      window_workers_[wi] = std::move(w);
    }
  }
  partition_spill_ok_ = false;
  partition_key_cols_.clear();
  if (in_mem_tuples_.has_value() && spill_capable_plan_ &&
      !preserve_input_order_ &&
      partition_spill_depth_ < kMaxWindowPartitionDepth) {
    // Hash partitions must keep equal keys together: plain columns whose
    // tuple bytes decide equality (binary text, no interval normalization).
    std::vector<const WindowFunctionCallExpression*> calls;
    calls.reserve(outputs_.size());
    for (const NamedExpression& item : outputs_) {
      if (item.expression == nullptr ||
          item.expression->Type() != TypeTag::kWindowFunctionExp) {
        calls.clear();
        break;
      }
      calls.push_back(&item.expression->AsWindowFunctionCallExpression());
    }
    const std::vector<Expression>* parts =
        calls.empty() ? nullptr
                      : relational_detail::FindSharedPartitionKey(calls);
    bool ok = parts != nullptr && !parts->empty();
    for (size_t i = 0; ok && i < parts->size(); ++i) {
      const Expression& expr = (*parts)[i];
      ok = expr != nullptr && expr->Type() == TypeTag::kColumnValue &&
           !ContainsParameterSlot(expr) &&
           CollationOfExpression(expr) != Collation::kCaseInsensitive;
      const int off =
          ok ? input_schema_.Offset(expr->AsColumnValue().GetColumnName()) : -1;
      ok = ok && off >= 0 && std::cmp_less(off, input_schema_.ColumnCount());
      if (!ok) {
        break;
      }
      const Column& col = input_schema_.GetColumn(static_cast<size_t>(off));
      switch (col.Type()) {
        case VT::kInt64:
        case VT::kDate:
        case VT::kTime:
        case VT::kTimestamp:
        case VT::kDatetime:
        case VT::kDouble:
        case VT::kVarChar:
        case VT::kBytes:
        case VT::kNumeric:
          ok = !col.IsVector() && col.GetCollation() == 0;
          break;
        default:
          ok = false;
          break;
      }
      if (ok) {
        partition_key_cols_.push_back(static_cast<size_t>(off));
      }
    }
    partition_spill_ok_ = ok;
    if (!ok) {
      partition_key_cols_.clear();
    }
    size_t writer_buf = 0;
    partition_fanout_bits_ = RecursivePartitioner::ComputeFanoutBits(
        std::max<size_t>(1, budget_bytes_ / worker_count_), &writer_buf);
  }
  stage0_sorter_.reset();
  passthrough_store_.reset();
  have_cur_part_key_ = false;
  cur_part_key_.clear();
  cur_part_rows_.clear();
  cur_part_tuples_.reset();
  cur_part_bytes_ = 0;
  cur_part_sorter_.reset();
  streamed_output_store_.reset();
  stream_flush_failure_ = Status::kSuccess;
  runtime_spilled_->store(false, std::memory_order_relaxed);
  runtime_partitions_->store(0, std::memory_order_relaxed);
  runtime_peak_resident_rows_->store(0, std::memory_order_relaxed);
  runtime_streamed_partitions_->store(0, std::memory_order_relaxed);
  return Status::kSuccess;
}

Status OocWindowSink::FlushCurrentStreamPartition(PipelineContext* ctx) {
  if (ctx == nullptr || ctx->txn == nullptr) {
    return StatusError(SC::kInvalidArgument,
                       "OocWindowSink requires non-null TransactionContext");
  }
  if (stream_flush_failure_ != Status::kSuccess) {
    return stream_flush_failure_;
  }
  if (cur_part_sorter_ == nullptr && cur_part_rows_.empty() &&
      (!cur_part_tuples_.has_value() || cur_part_tuples_->Empty())) {
    return Status::kSuccess;
  }
  auto fail_stream_flush = [&](const Status& st) -> Status {
    stream_flush_failure_ = st;
    return st;
  };
  const bool always_spill =
      ProcessMemoryBudget::Global().AlwaysSpillEnabled() ||
      (ctx != nullptr && ctx->grant.SpillRequested());
  if (streamed_output_store_ == nullptr) {
    streamed_output_store_ =
        MakeWindowSpillStore(ctx, budget_bytes_, always_spill);
  }

  if (cur_part_sorter_ == nullptr && cur_part_tuples_.has_value()) {
    const uint64_t prev_parts =
        runtime_partitions_->load(std::memory_order_relaxed);
    in_mem_tuples_ = std::move(cur_part_tuples_);
    cur_part_tuples_.reset();
    buffered_bytes_ = cur_part_bytes_;
    cur_part_bytes_ = 0;
    bool handled = false;
    auto tuple_res = TryFinalizeTupleWindow(ctx, &handled);
    if (!tuple_res.HasValue()) {
      if (in_mem_tuples_.has_value()) {
        cur_part_tuples_ = std::move(in_mem_tuples_);
        in_mem_tuples_.reset();
        cur_part_bytes_ = buffered_bytes_;
        buffered_bytes_ = 0;
      }
      if (!consumer_guard_.has_value()) {
        consumer_guard_.emplace(&ctx->grant);
      }
      if (!grant_cache_.has_value()) {
        grant_cache_.emplace(&ctx->grant,
                             ComputeOocGrantRefillBytes(budget_bytes_));
      }
      runtime_partitions_->store(prev_parts, std::memory_order_relaxed);
      return tuple_res.GetStatus();
    }
    if (handled) {
      std::shared_ptr<PipelineSource> part_src = tuple_res.MoveValue();
      Status drain_st = part_src->Open(ctx);
      if (drain_st.ok()) {
        TileArena batch_arena = MakePipelineWireArena();
        TileView batch;
        while (true) {
          batch.Reset();
          if (ctx->grant.SpillRequested()) {
            batch_arena.ReleaseAll();
          } else {
            batch_arena.Reset();
          }
          StatusOr<bool> got_res =
              part_src->NextTile(ctx, batch_arena, &batch, kDefaultVectorSize);
          if (!got_res.HasValue()) {
            drain_st = got_res.GetStatus();
            break;
          }
          if (!got_res.Value()) {
            break;
          }
          drain_st = streamed_output_store_->AppendTile(batch);
          if (!drain_st.ok()) {
            break;
          }
        }
        batch.Reset();
        batch_arena.ReleaseAll();
      }
      // Restore consumer guard before dropping `part_src` so the grant's
      // active consumer count never drops to zero, without inflating it during
      // `TryFinalizeTupleWindow`.
      consumer_guard_.emplace(&ctx->grant);
      part_src.reset();
      buffered_bytes_ = 0;
      in_mem_tuples_.reset();
      grant_cache_.emplace(&ctx->grant,
                           ComputeOocGrantRefillBytes(budget_bytes_));
      if (!drain_st.ok()) {
        return fail_stream_flush(drain_st);
      }
      runtime_partitions_->store(prev_parts + 1, std::memory_order_relaxed);
      runtime_streamed_partitions_->fetch_add(1, std::memory_order_relaxed);
      if (streamed_output_store_->Spilled()) {
        runtime_spilled_->store(true, std::memory_order_relaxed);
      }
      return Status::kSuccess;
    }
    cur_part_tuples_ = std::move(in_mem_tuples_);
    in_mem_tuples_.reset();
    cur_part_bytes_ = buffered_bytes_;
    buffered_bytes_ = 0;
    RETURN_IF_FAIL(TransitionStreamTuplesToSorter(
        ctx, tuple_finalize_needs_memory_ || always_spill));
  }

  if (cur_part_sorter_ == nullptr) {
    bool output_exceeded_budget = false;
    RETURN_IF_FAIL(EvaluateWindowOutputsWithinBudget(
        *ctx->txn, input_schema_, outputs_, &cur_part_rows_, &cur_part_bytes_,
        budget_bytes_, &grant_cache_, &output_exceeded_budget));
    auto reset_cur_part = [&]() noexcept {
      std::vector<Row>().swap(cur_part_rows_);
      if (grant_cache_.has_value()) {
        grant_cache_->ReleaseAll();
      }
      cur_part_bytes_ = 0;
    };
    if (!output_exceeded_budget) {
      RecordPeakRows(*runtime_peak_resident_rows_, cur_part_rows_.size());
      size_t append_iter = 0;
      for (Row& r : cur_part_rows_) {
        if ((append_iter++ & 4095U) == 0) {
          if (const Status cst = ctx->CheckCancelled(); !cst.ok()) {
            reset_cur_part();
            return fail_stream_flush(cst);
          }
        }
        if (const Status append_st = streamed_output_store_->AppendRow(r);
            append_st != Status::kSuccess) {
          // streamed_output_store_ may hold a prefix; poison the stream state
          // so retries cannot re-evaluate or duplicate rows.
          reset_cur_part();
          return fail_stream_flush(append_st);
        }
        r = Row();
      }
      reset_cur_part();
      runtime_partitions_->fetch_add(1, std::memory_order_relaxed);
      runtime_streamed_partitions_->fetch_add(1, std::memory_order_relaxed);
      if (streamed_output_store_->Spilled()) {
        runtime_spilled_->store(true, std::memory_order_relaxed);
      }
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(StartSorterFromBufferedRows(
        ctx, budget_bytes_, /*force_spill=*/true, &cur_part_rows_,
        &cur_part_bytes_, &cur_part_sorter_));
  }

  RETURN_IF_FAIL(cur_part_sorter_->Finish());
  std::unique_ptr<ExternalSorter> cur_sorter = std::move(cur_part_sorter_);
  // Keep cur_sorter in cur_part_sorter_ if an error aborts before draining
  // starts; once draining starts, disarm and poison stream_flush_failure_.
  bool restore_cur_part_on_exit = true;
  const ScopeExit cur_part_guard([&]() noexcept {
    if (restore_cur_part_on_exit && cur_sorter != nullptr &&
        cur_part_sorter_ == nullptr) {
      cur_part_sorter_ = std::move(cur_sorter);
    }
  });
  if (cur_sorter->Spilled()) {
    runtime_spilled_->store(true, std::memory_order_relaxed);
  }
  const size_t input_width = input_schema_.ColumnCount();
  const size_t base_cols = input_width + outputs_.size();
  const size_t half_budget =
      std::max<size_t>(kMinWindowMemBudget, budget_bytes_ / 2);

  const SpecGroup& last_group = groups_.back();
  const bool need_restore =
      preserve_input_order_ &&
      (groups_.size() > 1 || !last_group.order_by.empty());
  std::unique_ptr<ExternalSorter> pre_restore_sorter;
  if (need_restore && groups_.size() >= 2 &&
      CanReusePartitionPrefix(groups_[groups_.size() - 2], last_group,
                              input_width)) {
    auto restore_or =
        MakeWindowRestoreSorter(ctx, base_cols, half_budget, always_spill);
    if (!restore_or.HasValue()) {
      return restore_or.GetStatus();
    }
    pre_restore_sorter = restore_or.MoveValue();
  }
  bool last_evaluated = false;
  if (const Status chain_st = AdvanceWindowGroupChain(
          ctx, input_schema_, input_width, base_cols, groups_, half_budget,
          always_spill, runtime_spilled_, runtime_partitions_,
          runtime_peak_resident_rows_, &cur_sorter, &restore_cur_part_on_exit,
          pre_restore_sorter.get(), &last_evaluated);
      chain_st != Status::kSuccess) {
    return restore_cur_part_on_exit ? chain_st : fail_stream_flush(chain_st);
  }

  if (need_restore) {
    std::unique_ptr<ExternalSorter> restore_sorter =
        std::move(pre_restore_sorter);
    if (!last_evaluated) {
      if (restore_sorter == nullptr) {
        auto restore_or =
            MakeWindowRestoreSorter(ctx, base_cols, half_budget, always_spill);
        if (!restore_or.HasValue()) {
          return restore_cur_part_on_exit
                     ? restore_or.GetStatus()
                     : fail_stream_flush(restore_or.GetStatus());
        }
        restore_sorter = restore_or.MoveValue();
      }
      restore_cur_part_on_exit = false;
      if (const Status st = DrainSortedGroupIntoSorter(
              *ctx, input_schema_, input_width, base_cols, cur_sorter.get(),
              last_group, half_budget, runtime_spilled_, runtime_partitions_,
              runtime_peak_resident_rows_, std::nullopt, restore_sorter.get());
          st != Status::kSuccess) {
        return fail_stream_flush(st);
      }
      cur_sorter.reset();
    }
    if (const Status st = restore_sorter->Finish(); st != Status::kSuccess) {
      return fail_stream_flush(st);
    }
    if (restore_sorter->Spilled()) {
      runtime_spilled_->store(true, std::memory_order_relaxed);
    }
    Row r;
    size_t restore_iter = 0;
    while (true) {
      if ((restore_iter++ & 4095U) == 0) {
        if (const Status cst = ctx->CheckCancelled(); !cst.ok()) {
          return fail_stream_flush(cst);
        }
      }
      StatusOr<bool> got_res = restore_sorter->NextRow(&r);
      if (!got_res.HasValue()) {
        return fail_stream_flush(got_res.GetStatus());
      }
      if (!got_res.Value()) {
        break;
      }
      if (const Status st = streamed_output_store_->AppendRow(
              TrimToWidth(std::move(r), base_cols));
          st != Status::kSuccess) {
        return fail_stream_flush(st);
      }
    }
  } else {
    restore_cur_part_on_exit = false;
    OocWindowStreamSource part_source(
        input_schema_, output_schema_, outputs_.size(), std::move(cur_sorter),
        last_group, half_budget, std::nullopt, runtime_spilled_,
        runtime_partitions_, runtime_peak_resident_rows_);
    TileArena batch_arena = MakePipelineWireArena();
    TileView batch;
    while (true) {
      batch.Reset();
      if (ctx != nullptr && ctx->grant.SpillRequested()) {
        batch_arena.ReleaseAll();
      } else {
        batch_arena.Reset();
      }
      StatusOr<bool> got_res =
          part_source.NextTile(ctx, batch_arena, &batch, kDefaultVectorSize);
      if (!got_res.HasValue()) {
        return fail_stream_flush(got_res.GetStatus());
      }
      if (!got_res.Value()) {
        break;
      }
      if (const Status st = streamed_output_store_->AppendTile(batch);
          st != Status::kSuccess) {
        return fail_stream_flush(st);
      }
    }
    batch.Reset();
    batch_arena.ReleaseAll();
  }

  runtime_streamed_partitions_->fetch_add(1, std::memory_order_relaxed);
  if (streamed_output_store_->Spilled()) {
    runtime_spilled_->store(true, std::memory_order_relaxed);
  }
  return Status::kSuccess;
}

Status OocWindowSink::AppendKeyedRow(PipelineContext* ctx, Row&& base_row,
                                     uint64_t seq, const SpecGroup& group,
                                     ExternalSorter* sorter) const {
  const size_t base_cols = input_schema_.ColumnCount() + outputs_.size();
  return EncodeRowForGroup(ctx->txn, input_schema_, std::move(base_row),
                           base_cols, seq, group, sorter);
}

Status OocWindowSink::StartSorterFromBufferedRows(
    PipelineContext* ctx, size_t budget_bytes, bool force_spill,
    std::vector<Row>* rows, size_t* bytes_counter,
    std::unique_ptr<ExternalSorter>* sorter_out) {
  const size_t base_cols = input_schema_.ColumnCount() + outputs_.size();
  const bool follow_grant =
      !force_spill && plan_memory_budget_bytes_ == 0 &&
      !ctx->grant.Unlimited() &&
      ProcessMemoryBudget::Global().OpMemoryOverrideBytes() == 0 &&
      !ctx->HasWaveMemoryOverride();
  ASSIGN_OR_RETURN(
      std::unique_ptr<ExternalSorter>, local_sorter,
      MakeWindowGroupSorter(ctx, input_schema_, base_cols, groups_[0],
                            budget_bytes, force_spill, follow_grant));
  uint64_t seq = next_seq_;
  size_t spill_iter = 0;
  for (Row& prev : *rows) {
    if ((spill_iter++ & 4095U) == 0) {
      RETURN_IF_FAIL(ctx->CheckCancelled());
    }
    RETURN_IF_FAIL(AppendKeyedRow(ctx, std::move(prev), seq++, groups_[0],
                                  local_sorter.get()));
  }
  next_seq_ = seq;
  *sorter_out = std::move(local_sorter);
  std::vector<Row>().swap(*rows);
  *bytes_counter = 0;
  if (grant_cache_.has_value()) {
    grant_cache_->ReleaseAll();
  }
  return Status::kSuccess;
}

Status OocWindowSink::TransitionStreamTuplesToSorter(PipelineContext* ctx,
                                                     bool force_spill) {
  if (cur_part_sorter_ != nullptr) {
    return Status::kSuccess;
  }
  const size_t base_cols = input_schema_.ColumnCount() + outputs_.size();
  const bool follow_grant =
      !force_spill && plan_memory_budget_bytes_ == 0 &&
      !ctx->grant.Unlimited() &&
      ProcessMemoryBudget::Global().OpMemoryOverrideBytes() == 0 &&
      !ctx->HasWaveMemoryOverride();
  ASSIGN_OR_RETURN(
      std::unique_ptr<ExternalSorter>, local_sorter,
      MakeWindowGroupSorter(ctx, input_schema_, base_cols, groups_[0],
                            budget_bytes_, force_spill, follow_grant));
  if (cur_part_tuples_.has_value()) {
    if (!cur_part_tuples_->Empty()) {
      runtime_row_fallbacks_->fetch_add(1, std::memory_order_relaxed);
    }
    RETURN_IF_FAIL(AppendTuplesToSorter(
        ctx, input_schema_, base_cols, groups_[0], *cur_part_tuples_,
        &next_seq_, /*seq_step=*/1, local_sorter.get(), *runtime_spilled_));
    cur_part_tuples_.reset();
  }
  cur_part_bytes_ = 0;
  if (grant_cache_.has_value()) {
    grant_cache_->ReleaseAll();
  }
  if (local_sorter->Spilled()) {
    runtime_spilled_->store(true, std::memory_order_relaxed);
  }
  cur_part_sorter_ = std::move(local_sorter);
  return Status::kSuccess;
}

Status OocWindowSink::TransitionTopKToOoc(PipelineContext* ctx) {
  if (ooc_mode_) {
    return Status::kSuccess;
  }
  if (!topk_shards_.empty()) {
    const size_t base_cols = input_schema_.ColumnCount() + outputs_.size();
    ASSIGN_OR_RETURN(
        std::unique_ptr<ExternalSorter>, local_sorter,
        MakeWindowGroupSorter(
            ctx, input_schema_, base_cols, groups_[0], budget_bytes_,
            ProcessMemoryBudget::Global().AlwaysSpillEnabled()));
    for (auto& shard : topk_shards_) {
      if (shard == nullptr || shard->topk_state == nullptr) {
        shard.reset();
        continue;
      }
      shard->topk_state->ReleaseDensePart(&buffered_bytes_, &grant_cache_);
      RETURN_IF_FAIL(local_sorter->MergeKeyOrders(
          shard->topk_state->order_specs, groups_[0].partition_by.size()));
      RETURN_IF_FAIL(shard->topk_state->DrainToSorter(ctx, local_sorter.get()));
      shard->topk_state.reset();
      shard.reset();
    }
    topk_shards_.clear();
    if (local_sorter->Spilled()) {
      runtime_spilled_->store(true, std::memory_order_relaxed);
    }
    stage0_sorter_ = std::move(local_sorter);
    buffered_bytes_ = 0;
    if (grant_cache_.has_value()) {
      grant_cache_->ReleaseAll();
    }
    ooc_mode_ = true;
    ranking_topk_active_ = false;
    return Status::kSuccess;
  }
  RETURN_IF_FAIL(DrainTopKStateToSorter(
      ctx, input_schema_, outputs_.size(), groups_[0], budget_bytes_,
      &topk_state_, &stage0_sorter_, &buffered_bytes_, &grant_cache_,
      &ooc_mode_, nullptr, nullptr));
  ranking_topk_active_ = false;
  return Status::kSuccess;
}

Status OocWindowSink::TransitionTopKWorkerToOoc(
    PipelineContext* ctx, const Schema& input_schema, size_t num_outputs,
    const SpecGroup& group, RankingTopKWorker* w,
    const std::shared_ptr<std::atomic<bool>>& runtime_spilled) {
  return DrainTopKStateToSorter(
      ctx, input_schema, num_outputs, group, w->budget_bytes, &w->topk_state,
      &w->stage0_sorter, &w->buffered_bytes, &w->grant_cache, &w->ooc_mode,
      &w->spilled, runtime_spilled.get());
}

Status OocWindowSink::ConsumeRankingTopKState(
    PipelineContext* ctx, const Schema& input_schema, size_t num_outputs,
    const SpecGroup& grp, const TileView& input, bool always_spill,
    RankingTopKState* st, uint64_t* next_seq, uint64_t seq_step,
    size_t* buffered_bytes, size_t in_mem_budget,
    std::optional<QueryMemoryGrant::LocalBatchCache>* grant_cache,
    const std::function<Status()>& transition_to_ooc,
    const std::function<ExternalSorter*()>& get_sorter,
    const std::shared_ptr<std::atomic<bool>>& runtime_spilled,
    bool* worker_spilled) {
  const size_t base_cols = input_schema.ColumnCount() + num_outputs;
  if (always_spill) {
    RETURN_IF_FAIL(transition_to_ooc());
    return AppendTileRangeToSorter(ctx, input_schema, base_cols, grp, input, 0,
                                   next_seq, seq_step, get_sorter(),
                                   *runtime_spilled, worker_spilled);
  }

  if (st->use_columnar && !st->store.CanConsumeTile(input)) {
    if (!st->DemoteColumnarToRow(buffered_bytes, in_mem_budget, grant_cache)) {
      RETURN_IF_FAIL(transition_to_ooc());
      return AppendTileRangeToSorter(ctx, input_schema, base_cols, grp, input,
                                     0, next_seq, seq_step, get_sorter(),
                                     *runtime_spilled, worker_spilled);
    }
  }
  const uint32_t n = input.Size();
  if (st->use_columnar) {
    for (size_t t = 0; t < st->order_specs.size(); ++t) {
      const slot_t oslot = grp.order_slots[t];
      if (oslot >= input.ColumnCount()) {
        continue;
      }
      const auto& cb = st->store.cols[oslot];
      if (cb.type != VT::kVarChar) {
        continue;
      }
      const TileColumnView& cv = input.Col(oslot);
      if (cv.logical_type != VT::kVarChar || cv.IsAllNull()) {
        continue;
      }
      // CanConsumeTile guaranteed uniform non-JSON collation across `cv`.
      for (uint32_t r = 0; r < n; ++r) {
        const uint32_t pr = input.MapRow(r);
        if (pr != kNullRowIndex && !cv.IsNullPhysical(pr)) {
          RETURN_IF_FAIL(st->order_specs[t].Observe(cv.ValueAtPhysical(pr)));
          break;
        }
      }
    }
  }
  const TileColumnView* fast_part_col = nullptr;
  const int64_t* fast_part_flat_i64 = nullptr;
  bool fast_part_all_null = false;
  bool fast_part_has_nulls = false;
  auto spill_whole_tile = [&]() -> Status {
    RETURN_IF_FAIL(transition_to_ooc());
    return AppendTileRangeToSorter(ctx, input_schema, base_cols, grp, input, 0,
                                   next_seq, seq_step, get_sorter(),
                                   *runtime_spilled, worker_spilled);
  };
  auto spill_from_row = [&](uint32_t row_idx, uint64_t seq) -> Status {
    Row spill_row = input.RowAt(row_idx);
    RETURN_IF_FAIL(transition_to_ooc());
    ExternalSorter* sorter = get_sorter();
    RETURN_IF_FAIL(EncodeRowForGroup(ctx->txn, input_schema,
                                     std::move(spill_row), base_cols, seq, grp,
                                     sorter));
    return AppendTileRangeToSorter(ctx, input_schema, base_cols, grp, input,
                                   row_idx + 1, next_seq, seq_step, sorter,
                                   *runtime_spilled, worker_spilled);
  };
  if (st->single_int_part) {
    const slot_t pslot = grp.partition_slots[0];
    if (pslot >= input.ColumnCount()) {
      if (!st->DemoteSingleIntToGeneric(in_mem_budget, buffered_bytes,
                                        grant_cache)) {
        return spill_whole_tile();
      }
    } else {
      const TileColumnView& col = input.Col(pslot);
      const ValueType vt = col.logical_type;
      const bool int_like =
          ((vt == VT::kInt64 && !col.IsUnsigned()) || vt == VT::kDate ||
           vt == VT::kTime) &&
          (tile_detail::IsIntLikePhysKind(col.phys_type.kind) ||
           col.phys_type.kind == PhysTypeKind::kNull);
      const bool usable_col = !col.is_heterogeneous &&
                              col.encoding != TileEncoding::kRowRef &&
                              col.phys_rows == input.PhysicalSize();
      if (usable_col && vt == VT::kNull) {
        fast_part_col = &col;
        fast_part_all_null = true;
        fast_part_has_nulls = true;
      } else if (usable_col && int_like &&
                 (st->int_part_type == VT::kNull || st->int_part_type == vt)) {
        if (st->int_part_type == VT::kNull) {
          st->int_part_type = vt;
          st->int_part_unsigned = false;
        }
        fast_part_col = &col;
        fast_part_all_null = col.IsAllNull();
        fast_part_has_nulls = col.HasNulls();
        if (col.encoding == TileEncoding::kFlat &&
            col.phys_type.kind == PhysTypeKind::kI64) {
          fast_part_flat_i64 = col.As<int64_t>();
        }
      } else {
        if (!st->DemoteSingleIntToGeneric(in_mem_budget, buffered_bytes,
                                          grant_cache)) {
          return spill_whole_tile();
        }
      }
    }
  } else if (st->single_varchar_part) {
    const slot_t pslot = grp.partition_slots[0];
    if (pslot >= input.ColumnCount()) {
      if (!st->DemoteSingleVarCharToGeneric(in_mem_budget, buffered_bytes,
                                            grant_cache)) {
        return spill_whole_tile();
      }
    } else {
      const TileColumnView& col = input.Col(pslot);
      const bool usable_col = !col.is_heterogeneous && !col.is_json &&
                              !col.has_mixed_collation &&
                              col.encoding != TileEncoding::kRowRef &&
                              col.phys_rows == input.PhysicalSize();
      if (usable_col && (col.logical_type == VT::kNull ||
                         col.phys_type.kind == PhysTypeKind::kNull)) {
        fast_part_col = &col;
        fast_part_all_null = true;
        fast_part_has_nulls = true;
      } else if (usable_col && col.logical_type == VT::kVarChar &&
                 col.phys_type.kind == PhysTypeKind::kSlice16 &&
                 col.collation == Collation::kNone) {
        fast_part_col = &col;
        fast_part_all_null = col.IsAllNull();
        fast_part_has_nulls = col.HasNulls();
      } else {
        if (!st->DemoteSingleVarCharToGeneric(in_mem_budget, buffered_bytes,
                                              grant_cache)) {
          return spill_whole_tile();
        }
      }
    }
  }

  bool chunk_fast_order_compare =
      st->limit > 0 && grp.computed_keys.empty() && !grp.order_slots.empty();
  for (size_t t = 0; chunk_fast_order_compare && t < grp.order_slots.size();
       ++t) {
    const slot_t oslot = grp.order_slots[t];
    if (oslot >= input.ColumnCount()) {
      chunk_fast_order_compare = false;
      break;
    }
    const TileColumnView& ocol = input.Col(oslot);
    if (ocol.phys_rows != input.PhysicalSize() || ocol.is_heterogeneous ||
        ocol.encoding == TileEncoding::kRowRef ||
        (!st->use_columnar && (ocol.logical_type == VT::kVarChar ||
                               ocol.logical_type == VT::kStruct ||
                               ocol.logical_type == VT::kArray))) {
      chunk_fast_order_compare = false;
      break;
    }
  }

  auto compare_col_cell_to_entry =
      [&](const TileColumnView& col, uint32_t phys_r, size_t t_idx,
          const RankingTopKState::Entry& rhs_entry) -> int {
    const SortKeyOrder& ord = st->order_specs[t_idx];
    const bool lhs_null = phys_r == kNullRowIndex ||
                          col.logical_type == VT::kNull ||
                          col.IsNullPhysical(phys_r);
    auto cmp_i64 = [&](int64_t lv, int64_t rv) -> int {
      const int raw = (lv < rv) ? -1 : (lv > rv ? 1 : 0);
      return ord.Ascending() ? raw : -raw;
    };
    auto cmp_f64 = [&](double lv, double rv) -> int {
      const bool lnan = std::isnan(lv);
      const bool rnan = std::isnan(rv);
      const int raw = (lnan || rnan) ? ((lnan && rnan) ? 0 : (lnan ? -1 : 1))
                                     : ((lv < rv) ? -1 : (lv > rv ? 1 : 0));
      return ord.Ascending() ? raw : -raw;
    };
    auto cmp_null = [&](bool rhs_null) -> int {
      if (lhs_null && rhs_null) {
        return 0;
      }
      return (lhs_null == ord.NullsFirst()) ? -1 : 1;
    };
    const bool is_int_phys = tile_detail::IsIntLikePhysKind(col.phys_type.kind);
    const bool is_f64_phys = col.phys_type.kind == PhysTypeKind::kF64;
    if (t_idx == 0 &&
        rhs_entry.fast_kind != RankingTopKState::FastKey0Kind::kNone) {
      const bool rhs_null =
          rhs_entry.fast_kind == RankingTopKState::FastKey0Kind::kNull;
      if (lhs_null || rhs_null) {
        return cmp_null(rhs_null);
      }
      if (is_int_phys &&
          ((col.logical_type == VT::kInt64 && !col.IsUnsigned() &&
            rhs_entry.fast_kind == RankingTopKState::FastKey0Kind::kInt64) ||
           (col.logical_type == VT::kDate &&
            rhs_entry.fast_kind == RankingTopKState::FastKey0Kind::kDate) ||
           (col.logical_type == VT::kTime &&
            rhs_entry.fast_kind == RankingTopKState::FastKey0Kind::kTime))) {
        return cmp_i64(tile_detail::ReadIntPhysical(col, phys_r),
                       rhs_entry.fast_i64);
      }
      if (is_f64_phys && col.logical_type == VT::kDouble &&
          rhs_entry.fast_kind == RankingTopKState::FastKey0Kind::kDouble) {
        return cmp_f64(tile_detail::ReadDoublePhysical(col, phys_r),
                       rhs_entry.fast_f64);
      }
    }
    if (st->use_columnar) {
      return st->store.CompareTileCellToSlot(col, phys_r, rhs_entry.col_slot,
                                             grp.order_slots[t_idx], ord);
    }
    const Value& rhs = KeyAt(rhs_entry.full_row, grp.order_slots[t_idx]);
    if (lhs_null || rhs.IsNull()) {
      return cmp_null(rhs.IsNull());
    }
    if (is_int_phys &&
        ((col.logical_type == VT::kInt64 && !col.IsUnsigned() &&
          rhs.type == VT::kInt64 && !rhs.IsUnsigned()) ||
         (col.logical_type == VT::kDate && rhs.type == VT::kDate) ||
         (col.logical_type == VT::kTime && rhs.type == VT::kTime))) {
      return cmp_i64(tile_detail::ReadIntPhysical(col, phys_r),
                     rhs.value.int_value);
    }
    if (is_f64_phys && col.logical_type == VT::kDouble &&
        rhs.type == VT::kDouble) {
      return cmp_f64(tile_detail::ReadDoublePhysical(col, phys_r),
                     rhs.value.double_value);
    }
    return ord.Compare(col.ValueAtPhysical(phys_r), rhs);
  };

  const bool allow_dense_part =
      RankingTopKState::ChooseDensePartSpan(in_mem_budget) > 0;

  for (uint32_t r = 0; r < n; ++r) {
    if ((r & 4095U) == 0) {
      RETURN_IF_FAIL(ctx->CheckCancelled());
    }
    const uint32_t phys_r = input.MapRow(r);
    const uint64_t seq = *next_seq;
    *next_seq += seq_step;

    RankingTopKState::PartHeap* ph = nullptr;
    if (st->unpartitioned) {
      ph = &st->global_heap;
    } else if (st->single_int_part && fast_part_col != nullptr) {
      const bool is_null =
          phys_r == kNullRowIndex || fast_part_all_null ||
          (fast_part_has_nulls && fast_part_col->IsNullPhysical(phys_r));
      if (is_null) {
        ph = st->LookupOrCreateNullPart(in_mem_budget, buffered_bytes,
                                        grant_cache);
      } else {
        const int64_t pv =
            fast_part_flat_i64 != nullptr
                ? fast_part_flat_i64[phys_r]
                : tile_detail::ReadIntPhysical(*fast_part_col, phys_r);
        ph = st->LookupOrCreateIntPart(pv, allow_dense_part, in_mem_budget,
                                       buffered_bytes, grant_cache);
      }
      if (ph == nullptr) {
        return spill_from_row(r, seq);
      }
    } else if (st->single_varchar_part && fast_part_col != nullptr) {
      const bool is_null =
          phys_r == kNullRowIndex || fast_part_all_null ||
          (fast_part_has_nulls && fast_part_col->IsNullPhysical(phys_r));
      if (is_null) {
        ph = st->LookupOrCreateNullPart(in_mem_budget, buffered_bytes,
                                        grant_cache);
      } else {
        ph = st->LookupOrCreateVarCharPart(
            tile_detail::ReadSlicePhysical(*fast_part_col, phys_r).View(),
            in_mem_budget, buffered_bytes, grant_cache);
      }
      if (ph == nullptr) {
        return spill_from_row(r, seq);
      }
    } else if (chunk_fast_order_compare || st->use_columnar) {
      // Direct slots can reject rows before copying the payload. Computed
      // keys are evaluated once below and reused for merging and spilling.
      for (size_t i = 0; i < grp.partition_slots.size(); ++i) {
        st->part_key_scratch[i] = relational_detail::CanonicalDistinctValue(
            input.ValueAt(grp.partition_slots[i], r));
      }
      ph = st->LookupOrCreateGenericPart(in_mem_budget, buffered_bytes,
                                         grant_cache);
      if (ph == nullptr) {
        return spill_from_row(r, seq);
      }
    }

    if (const RankingTopKState::Entry* bound =
            chunk_fast_order_compare ? st->RejectBound(*ph) : nullptr;
        bound != nullptr) {
      const RankingTopKState::Entry& worst = *bound;
      bool keep = st->with_ties;
      for (size_t t = 0; t < grp.order_slots.size(); ++t) {
        const int c = compare_col_cell_to_entry(input.Col(grp.order_slots[t]),
                                                phys_r, t, worst);
        if (c != 0) {
          keep = (c < 0);
          break;
        }
      }
      if (!keep) {
        continue;
      }
    }

    if (st->use_columnar) {
      if (st->limit == 0) {
        continue;
      }
      // If the heap is full without ties and `RejectBound` already accepted
      // this row, overwrite the root slot in place (after popping the heap so
      // `pop_heap` never inspects the overwritten slot).
      const bool overwrite_root = chunk_fast_order_compare && !st->dense &&
                                  !st->with_ties &&
                                  ph->rows.size() >= st->limit;
      std::optional<uint32_t> reuse_slot;
      size_t evicted_str_bytes = 0;
      auto entry_less = [st](const RankingTopKState::Entry& a,
                             const RankingTopKState::Entry& b) {
        return st->EntryPrecedes(a, b);
      };
      if (overwrite_root) {
        reuse_slot = ph->rows.front().col_slot;
        evicted_str_bytes = ph->rows.front().row_bytes;
        std::pop_heap(ph->rows.begin(), ph->rows.end(), entry_less);
      }
      uint32_t slot = 0;
      size_t str_bytes = 0;
      bool stored =
          st->store.WriteTileRow(input, phys_r, reuse_slot, &slot, &str_bytes,
                                 buffered_bytes, in_mem_budget, grant_cache);
      if (!stored && st->store.CanCompactArena()) {
        st->CompactArenaIfNeeded(buffered_bytes, grant_cache);
        stored =
            st->store.WriteTileRow(input, phys_r, reuse_slot, &slot, &str_bytes,
                                   buffered_bytes, in_mem_budget, grant_cache);
      }
      if (!stored) {
        Row spill_row = input.RowAt(r);
        RETURN_IF_FAIL(transition_to_ooc());
        ExternalSorter* sorter = get_sorter();
        RETURN_IF_FAIL(EncodeRowForGroup(ctx->txn, input_schema,
                                         std::move(spill_row), base_cols, seq,
                                         grp, sorter));
        return AppendTileRangeToSorter(ctx, input_schema, base_cols, grp, input,
                                       r + 1, next_seq, seq_step, sorter,
                                       *runtime_spilled, worker_spilled);
      }
      RankingTopKState::Entry cand{
          .col_slot = slot, .seq = seq, .row_bytes = str_bytes};
      st->StampFastKey0FromSlot(&cand);
      if (overwrite_root) {
        st->store.live_str_bytes =
            st->store.live_str_bytes > evicted_str_bytes
                ? (st->store.live_str_bytes - evicted_str_bytes)
                : 0;
        ph->rows.back() = std::move(cand);
        std::push_heap(ph->rows.begin(), ph->rows.end(), entry_less);
        st->CompactArenaIfNeeded(buffered_bytes, grant_cache);
      } else {
        if (!st->TryPushCandidate(ph, &cand, buffered_bytes, in_mem_budget,
                                  grant_cache)) {
          // The heap could not grow: drop the stored slot and spill the row.
          st->store.ReleaseSlot(cand.col_slot, cand.row_bytes);
          Row spill_row = input.RowAt(r);
          RETURN_IF_FAIL(transition_to_ooc());
          ExternalSorter* sorter = get_sorter();
          RETURN_IF_FAIL(EncodeRowForGroup(ctx->txn, input_schema,
                                           std::move(spill_row), base_cols, seq,
                                           grp, sorter));
          return AppendTileRangeToSorter(
              ctx, input_schema, base_cols, grp, input, r + 1, next_seq,
              seq_step, sorter, *runtime_spilled, worker_spilled);
        }
        st->CompactArenaIfNeeded(buffered_bytes, grant_cache);
      }
      continue;
    }

    Row full_row = input.RowAt(r);
    RETURN_IF_FAIL(AppendWindowKeys(ctx->txn, input_schema, full_row,
                                    st->base_cols, seq, grp));
    if (!ph) {
      ph = st->ResolvePartForRow(full_row, allow_dense_part, in_mem_budget,
                                 buffered_bytes, grant_cache);
      if (ph == nullptr) {
        RETURN_IF_FAIL(transition_to_ooc());
        ExternalSorter* sorter = get_sorter();
        RETURN_IF_FAIL(sorter->AddRow(std::move(full_row)));
        return AppendTileRangeToSorter(ctx, input_schema, base_cols, grp, input,
                                       r + 1, next_seq, seq_step, sorter,
                                       *runtime_spilled, worker_spilled);
      }
    }
    for (size_t t = 0; t < st->order_specs.size(); ++t) {
      RETURN_IF_FAIL(
          st->order_specs[t].Observe(KeyAt(full_row, grp.order_slots[t])));
    }
    if (st->limit == 0) {
      continue;
    }

    const size_t rb = EstimateRowMemoryBytes(full_row) +
                      sizeof(RankingTopKState::Entry) - sizeof(Row);
    RankingTopKState::Entry cand{
        .full_row = std::move(full_row), .seq = seq, .row_bytes = rb};
    st->StampFastKey0(&cand);

    if (!st->TryPushCandidate(ph, &cand, buffered_bytes, in_mem_budget,
                              grant_cache)) {
      RETURN_IF_FAIL(transition_to_ooc());
      ExternalSorter* sorter = get_sorter();
      RETURN_IF_FAIL(sorter->AddRow(std::move(cand.full_row)));
      return AppendTileRangeToSorter(ctx, input_schema, base_cols, grp, input,
                                     r + 1, next_seq, seq_step, sorter,
                                     *runtime_spilled, worker_spilled);
    }
  }
  return Status::kSuccess;
}

Status OocWindowSink::ConsumeRankingTopK(PipelineContext* ctx,
                                         const TileView& input,
                                         bool always_spill) {
  return ConsumeRankingTopKState(
      ctx, input_schema_, outputs_.size(), groups_[0], input, always_spill,
      topk_state_.get(), &next_seq_, /*seq_step=*/1, &buffered_bytes_,
      in_mem_budget_, &grant_cache_,
      [this, ctx]() { return TransitionTopKToOoc(ctx); },
      [this]() { return stage0_sorter_.get(); }, runtime_spilled_, nullptr);
}

StatusOr<std::shared_ptr<PipelineSource>> OocWindowSink::FinalizeRankingTopK(
    PipelineContext* ctx) {
  auto release_topk_states = [&]() noexcept {
    if (topk_state_ != nullptr) {
      topk_state_->ReleaseDensePart(&buffered_bytes_, &grant_cache_);
      topk_state_.reset();
    }
    for (auto& shard : topk_shards_) {
      if (shard != nullptr && shard->topk_state != nullptr) {
        shard->topk_state->ReleaseDensePart(&buffered_bytes_, &grant_cache_);
        shard->topk_state.reset();
      }
      shard.reset();
    }
    topk_shards_.clear();
    ranking_topk_active_ = false;
    buffered_bytes_ = 0;
  };
  auto make_empty_output = [&]() -> std::shared_ptr<PipelineSource> {
    release_topk_states();
    if (grant_cache_.has_value()) {
      grant_cache_->ReleaseAll();
    }
    return std::make_shared<TileVectorSource>(
        std::vector<TileView>{}, "WindowOutput", std::move(consumer_guard_),
        std::move(grant_cache_));
  };
  std::vector<RankingTopKState*> states;
  states.reserve(topk_shards_.size() + (topk_state_ != nullptr ? 1U : 0U));
  if (topk_state_ != nullptr) {
    states.push_back(topk_state_.get());
  }
  for (const auto& shard : topk_shards_) {
    if (shard != nullptr && shard->topk_state != nullptr) {
      states.push_back(shard->topk_state.get());
    }
  }
  if (states.empty() || states[0]->limit == 0) {
    return make_empty_output();
  }

  const RankingTopKState* lead = states[0];
  const bool unpartitioned = lead->unpartitioned;
  const bool rank_only = lead->rank_only;
  const size_t base_cols = lead->base_cols;
  const size_t input_width = lead->input_width;
  const SpecGroup* group = lead->group;
  bool all_columnar = true;
  size_t total_rows = 0;
  size_t active_parts = 0;
  size_t peak_kept = 0;
  std::vector<size_t> state_offsets;
  state_offsets.reserve(states.size() + 1);
  state_offsets.push_back(0);
  for (const RankingTopKState* st : states) {
    all_columnar = all_columnar && st->use_columnar;
    peak_kept = SaturatingAddSize(peak_kept, st->peak_kept_rows);
    if (unpartitioned) {
      total_rows += st->global_heap.rows.size();
      if (!st->global_heap.rows.empty()) {
        ++active_parts;
      }
      state_offsets.push_back(state_offsets.back() + 1);
    } else {
      for (const auto& ph : st->part_heaps) {
        if (!ph.rows.empty()) {
          total_rows += ph.rows.size();
          ++active_parts;
        }
      }
      state_offsets.push_back(state_offsets.back() + st->part_heaps.size());
    }
  }
  RecordPeakRows(*runtime_peak_resident_rows_, std::max(peak_kept, total_rows));
  runtime_partitions_->store(active_parts, std::memory_order_relaxed);
  if (total_rows == 0) {
    return make_empty_output();
  }

  auto settle_grant_cache = [&](size_t retained_bytes) {
    if (!grant_cache_.has_value()) {
      return;
    }
    const size_t held = grant_cache_->HeldBytes();
    if (held > retained_bytes) {
      grant_cache_->Release(held - retained_bytes);
    } else if (retained_bytes > held) {
      (void)grant_cache_->Reserve(retained_bytes - held);
    }
    grant_cache_->FlushUnusedCache();
  };
  const bool emit_tiles = (output_schema_.ColumnCount() == base_cols);
  const size_t dop_cap =
      ctx != nullptr ? std::max<size_t>(1, ctx->permitted_dop) : size_t{1};
  const size_t fin_work =
      std::max(active_parts / 16U, total_rows / kDefaultVectorSize);
  const size_t finalize_workers =
      (ctx != nullptr && !unpartitioned && !preserve_input_order_ &&
       rank_only && emit_tiles && active_parts >= 32 &&
       (active_parts >= 64 || total_rows >= kDefaultVectorSize * 2U))
          ? ParallelWorkerCount(std::min({dop_cap, fin_work, active_parts}))
          : size_t{1};
  auto finish_tile_output =
      [&](std::vector<TileView> out_tiles) -> std::shared_ptr<PipelineSource> {
    release_topk_states();
    size_t retained_bytes = 0;
    for (const TileView& t : out_tiles) {
      retained_bytes = SaturatingAddSize(retained_bytes, t.EstimateBytes());
    }
    settle_grant_cache(retained_bytes);
    return std::make_shared<TileVectorSource>(
        std::move(out_tiles), "WindowOutput", std::move(consumer_guard_),
        std::move(grant_cache_));
  };

  if (all_columnar && rank_only && emit_tiles &&
      (!preserve_input_order_ || states.size() == 1)) {
    struct EmittedSlot {
      uint32_t slot;
      uint64_t seq;
      int64_t rn;
      int64_t rk;
      int64_t dr;
    };
    auto flush_emitted_for =
        [&](const RankingTopKState& st, std::vector<EmittedSlot>* emitted,
            std::vector<uint32_t>* batch_slots, std::vector<int64_t>* batch_rn,
            std::vector<int64_t>* batch_rk, std::vector<int64_t>* batch_dr,
            std::vector<TileView>* dst_tiles) -> Status {
      if (emitted->empty()) {
        return Status::kSuccess;
      }
      const size_t n_emit = emitted->size();
      for (size_t base = 0; base < n_emit; base += kDefaultVectorSize) {
        const size_t cnt = std::min(kDefaultVectorSize, n_emit - base);
        batch_slots->resize(cnt);
        batch_rn->resize(cnt);
        batch_rk->resize(cnt);
        batch_dr->resize(cnt);
        for (size_t i = 0; i < cnt; ++i) {
          (*batch_slots)[i] = (*emitted)[base + i].slot;
          (*batch_rn)[i] = (*emitted)[base + i].rn;
          (*batch_rk)[i] = (*emitted)[base + i].rk;
          (*batch_dr)[i] = (*emitted)[base + i].dr;
        }
        TileView tile;
        RETURN_IF_FAIL(st.store.EmitPinnedTile(
            *batch_slots, *batch_rn, *batch_rk, *batch_dr, *group,
            outputs_.size(), output_schema_, &tile));
        dst_tiles->push_back(std::move(tile));
      }
      emitted->clear();
      return Status::kSuccess;
    };
    if (finalize_workers >= 2) {
      const size_t total_slots = state_offsets.back();
      std::vector<std::vector<TileView>> worker_tiles(finalize_workers);
      std::vector<Status> worker_statuses(finalize_workers, Status::kSuccess);
      std::atomic<bool> cancelled{false};
      auto slot_bound = [&](size_t t) noexcept {
        return (total_slots / finalize_workers) * t +
               std::min(t, total_slots % finalize_workers);
      };
      RETURN_IF_FAIL(RunParallelTasks(finalize_workers, [&](size_t t) {
        OocQueryScope worker_scope(&ctx->ooc_metrics, &ctx->grant);
        const size_t lo = slot_bound(t);
        const size_t hi = slot_bound(t + 1);
        if (lo >= hi || cancelled.load(std::memory_order_relaxed)) {
          return;
        }
        worker_statuses[t] = RunAllocSafe(
            [&]() -> Status {
              std::vector<EmittedSlot> emitted;
              emitted.reserve(kDefaultVectorSize);
              std::vector<uint32_t> batch_slots;
              std::vector<int64_t> batch_rn;
              std::vector<int64_t> batch_rk;
              std::vector<int64_t> batch_dr;
              size_t si = static_cast<size_t>(
                              std::upper_bound(state_offsets.begin(),
                                               state_offsets.end(), lo) -
                              state_offsets.begin()) -
                          1;
              size_t pi = lo - state_offsets[si];
              const RankingTopKState* cur_st = nullptr;
              for (size_t s = lo; s < hi; ++s) {
                while (pi >= states[si]->part_heaps.size()) {
                  ++si;
                  pi = 0;
                }
                RankingTopKState* st = states[si];
                RankingTopKState::PartHeap& ph = st->part_heaps[pi++];
                if (ph.rows.empty()) {
                  continue;
                }
                if (cancelled.load(std::memory_order_relaxed)) {
                  return Status::kSuccess;
                }
                if (const Status cst = ctx->CheckCancelled(); !cst.ok()) {
                  cancelled.store(true, std::memory_order_relaxed);
                  return cst;
                }
                if (cur_st != nullptr && cur_st != st) {
                  RETURN_IF_FAIL(flush_emitted_for(
                      *cur_st, &emitted, &batch_slots, &batch_rn, &batch_rk,
                      &batch_dr, &worker_tiles[t]));
                }
                cur_st = st;
                st->SortPartHeapForFinalize(&ph);
                size_t rank = 0;
                size_t dense_rank = 0;
                for (size_t i = 0; i < ph.rows.size(); ++i) {
                  if ((i & 1023U) == 0) {
                    if (cancelled.load(std::memory_order_relaxed)) {
                      return Status::kSuccess;
                    }
                    if (const Status cst = ctx->CheckCancelled(); !cst.ok()) {
                      cancelled.store(true, std::memory_order_relaxed);
                      return cst;
                    }
                  }
                  if (i == 0 ||
                      st->EntryPrecedes(ph.rows[i - 1], ph.rows[i], false)) {
                    rank = i + 1;
                    ++dense_rank;
                  }
                  emitted.push_back(
                      EmittedSlot{.slot = ph.rows[i].col_slot,
                                  .seq = ph.rows[i].seq,
                                  .rn = static_cast<int64_t>(i + 1),
                                  .rk = static_cast<int64_t>(rank),
                                  .dr = static_cast<int64_t>(dense_rank)});
                  if (emitted.size() == kDefaultVectorSize) {
                    RETURN_IF_FAIL(flush_emitted_for(
                        *cur_st, &emitted, &batch_slots, &batch_rn, &batch_rk,
                        &batch_dr, &worker_tiles[t]));
                  }
                }
                std::vector<RankingTopKState::Entry>().swap(ph.rows);
              }
              if (cur_st != nullptr) {
                RETURN_IF_FAIL(flush_emitted_for(
                    *cur_st, &emitted, &batch_slots, &batch_rn, &batch_rk,
                    &batch_dr, &worker_tiles[t]));
              }
              return Status::kSuccess;
            },
            "ranking topk finalize allocation failed",
            SC::kMemoryLimitExceeded);
        if (!worker_statuses[t].ok()) {
          cancelled.store(true, std::memory_order_relaxed);
        }
      }));
      for (const Status& st : worker_statuses) {
        RETURN_IF_FAIL(st);
      }
      size_t total_tiles = 0;
      for (const auto& wt : worker_tiles) {
        total_tiles += wt.size();
      }
      std::vector<TileView> out_tiles;
      out_tiles.reserve(total_tiles);
      for (auto& wt : worker_tiles) {
        for (TileView& tile : wt) {
          out_tiles.push_back(std::move(tile));
        }
      }
      return finish_tile_output(std::move(out_tiles));
    }
    std::vector<TileView> out_tiles;
    out_tiles.reserve((total_rows + kDefaultVectorSize - 1) /
                      kDefaultVectorSize);
    std::vector<EmittedSlot> emitted;
    emitted.reserve(preserve_input_order_
                        ? total_rows
                        : std::min(total_rows, kDefaultVectorSize));
    std::vector<uint32_t> batch_slots;
    std::vector<int64_t> batch_rn;
    std::vector<int64_t> batch_rk;
    std::vector<int64_t> batch_dr;
    auto collect_part = [&](RankingTopKState& st,
                            RankingTopKState::PartHeap& ph) -> Status {
      if (ph.rows.empty()) {
        return Status::kSuccess;
      }
      RETURN_IF_FAIL(ctx->CheckCancelled());
      st.SortPartHeapForFinalize(&ph);
      size_t rank = 0;
      size_t dense_rank = 0;
      for (size_t i = 0; i < ph.rows.size(); ++i) {
        if ((i & 1023U) == 0) RETURN_IF_FAIL(ctx->CheckCancelled());
        if (i == 0 || st.EntryPrecedes(ph.rows[i - 1], ph.rows[i], false)) {
          rank = i + 1;
          ++dense_rank;
        }
        emitted.push_back(EmittedSlot{.slot = ph.rows[i].col_slot,
                                      .seq = ph.rows[i].seq,
                                      .rn = static_cast<int64_t>(i + 1),
                                      .rk = static_cast<int64_t>(rank),
                                      .dr = static_cast<int64_t>(dense_rank)});
        if (!preserve_input_order_ && emitted.size() == kDefaultVectorSize) {
          RETURN_IF_FAIL(flush_emitted_for(st, &emitted, &batch_slots,
                                           &batch_rn, &batch_rk, &batch_dr,
                                           &out_tiles));
        }
      }
      std::vector<RankingTopKState::Entry>().swap(ph.rows);
      return Status::kSuccess;
    };
    for (RankingTopKState* st : states) {
      if (unpartitioned) {
        RETURN_IF_FAIL(collect_part(*st, st->global_heap));
      } else {
        for (auto& ph : st->part_heaps) {
          RETURN_IF_FAIL(collect_part(*st, ph));
        }
      }
      if (!preserve_input_order_) {
        RETURN_IF_FAIL(flush_emitted_for(*st, &emitted, &batch_slots, &batch_rn,
                                         &batch_rk, &batch_dr, &out_tiles));
      }
    }
    if (preserve_input_order_ && !emitted.empty()) {
      std::sort(emitted.begin(), emitted.end(),
                [](const EmittedSlot& a, const EmittedSlot& b) {
                  return a.seq < b.seq;
                });
      RETURN_IF_FAIL(flush_emitted_for(*states[0], &emitted, &batch_slots,
                                       &batch_rn, &batch_rk, &batch_dr,
                                       &out_tiles));
    }
    std::vector<EmittedSlot>().swap(emitted);
    return finish_tile_output(std::move(out_tiles));
  }

  auto build_ranked_row = [&](RankingTopKState& st,
                              RankingTopKState::Entry& entry, size_t rn,
                              size_t rank, size_t dense_rank) -> Row {
    Row out_row = st.use_columnar ? st.store.MaterializeKeyedRow(
                                        entry.col_slot, base_cols, entry.seq)
                                  : std::move(entry.full_row);
    for (const CallSpec& cs : group->calls) {
      const std::string_view fn = cs.expr->function;
      const size_t v = fn == "ROW_NUMBER" ? rn
                       : fn == "RANK"     ? rank
                                          : dense_rank;
      out_row.values_[input_width + cs.output_idx] =
          Value(static_cast<int64_t>(v));
    }
    return TrimToWidth(std::move(out_row), base_cols);
  };

  if (rank_only && emit_tiles && !preserve_input_order_ &&
      finalize_workers >= 2) {
    const size_t total_slots = state_offsets.back();
    std::vector<std::vector<TileView>> worker_tiles(finalize_workers);
    std::vector<Status> worker_statuses(finalize_workers, Status::kSuccess);
    std::atomic<bool> cancelled{false};
    auto slot_bound = [&](size_t t) noexcept {
      return (total_slots / finalize_workers) * t +
             std::min(t, total_slots % finalize_workers);
    };
    RETURN_IF_FAIL(RunParallelTasks(finalize_workers, [&](size_t t) {
      OocQueryScope worker_scope(&ctx->ooc_metrics, &ctx->grant);
      const size_t lo = slot_bound(t);
      const size_t hi = slot_bound(t + 1);
      if (lo >= hi || cancelled.load(std::memory_order_relaxed)) {
        return;
      }
      worker_statuses[t] = RunAllocSafe(
          [&]() -> Status {
            std::vector<Row> tile_row_buf;
            tile_row_buf.reserve(kDefaultVectorSize);
            auto flush_buf = [&]() -> Status {
              if (tile_row_buf.empty()) {
                return Status::kSuccess;
              }
              TileView tile;
              RETURN_IF_FAIL(PackRowSliceToPinnedTile(output_schema_,
                                                      tile_row_buf, &tile));
              worker_tiles[t].push_back(std::move(tile));
              tile_row_buf.clear();
              return Status::kSuccess;
            };
            size_t si =
                static_cast<size_t>(std::upper_bound(state_offsets.begin(),
                                                     state_offsets.end(), lo) -
                                    state_offsets.begin()) -
                1;
            size_t pi = lo - state_offsets[si];
            for (size_t s = lo; s < hi; ++s) {
              while (pi >= states[si]->part_heaps.size()) {
                ++si;
                pi = 0;
              }
              RankingTopKState* st = states[si];
              RankingTopKState::PartHeap& ph = st->part_heaps[pi++];
              if (ph.rows.empty()) {
                continue;
              }
              if (cancelled.load(std::memory_order_relaxed)) {
                return Status::kSuccess;
              }
              if (const Status cst = ctx->CheckCancelled(); !cst.ok()) {
                cancelled.store(true, std::memory_order_relaxed);
                return cst;
              }
              st->SortPartHeapForFinalize(&ph);
              size_t rank = 0;
              size_t dense_rank = 0;
              for (size_t i = 0; i < ph.rows.size(); ++i) {
                if ((i & 1023U) == 0) {
                  if (cancelled.load(std::memory_order_relaxed)) {
                    return Status::kSuccess;
                  }
                  if (const Status cst = ctx->CheckCancelled(); !cst.ok()) {
                    cancelled.store(true, std::memory_order_relaxed);
                    return cst;
                  }
                }
                if (i == 0 ||
                    st->EntryPrecedes(ph.rows[i - 1], ph.rows[i], false)) {
                  rank = i + 1;
                  ++dense_rank;
                }
                tile_row_buf.push_back(
                    build_ranked_row(*st, ph.rows[i], i + 1, rank, dense_rank));
                if (tile_row_buf.size() == kDefaultVectorSize) {
                  RETURN_IF_FAIL(flush_buf());
                }
              }
              std::vector<RankingTopKState::Entry>().swap(ph.rows);
            }
            return flush_buf();
          },
          "ranking topk finalize allocation failed", SC::kMemoryLimitExceeded);
      if (!worker_statuses[t].ok()) {
        cancelled.store(true, std::memory_order_relaxed);
      }
    }));
    for (const Status& st : worker_statuses) {
      RETURN_IF_FAIL(st);
    }
    size_t total_tiles = 0;
    for (const auto& wt : worker_tiles) {
      total_tiles += wt.size();
    }
    std::vector<TileView> out_tiles;
    out_tiles.reserve(total_tiles);
    for (auto& wt : worker_tiles) {
      for (TileView& tile : wt) {
        out_tiles.push_back(std::move(tile));
      }
    }
    return finish_tile_output(std::move(out_tiles));
  }

  std::vector<TileView> out_tiles;
  std::vector<Row> tile_row_buf;
  if (emit_tiles && !preserve_input_order_) {
    out_tiles.reserve((total_rows + kDefaultVectorSize - 1) /
                      kDefaultVectorSize);
    tile_row_buf.reserve(std::min(total_rows, kDefaultVectorSize));
  }
  auto flush_tile_buf = [&]() -> Status {
    if (tile_row_buf.empty()) {
      return Status::kSuccess;
    }
    TileView tile;
    RETURN_IF_FAIL(
        PackRowSliceToPinnedTile(output_schema_, tile_row_buf, &tile));
    out_tiles.push_back(std::move(tile));
    tile_row_buf.clear();
    return Status::kSuccess;
  };

  std::vector<Row> out_rows;
  struct SequencedRow {
    uint64_t seq;
    Row row;
  };
  std::vector<SequencedRow> seq_rows;
  if (preserve_input_order_) {
    seq_rows.reserve(total_rows);
  } else if (!emit_tiles) {
    out_rows.reserve(total_rows);
  }

  auto emit_direct_row = [&](Row&& row) -> Status {
    if (emit_tiles) {
      tile_row_buf.push_back(std::move(row));
      if (tile_row_buf.size() == kDefaultVectorSize) {
        return flush_tile_buf();
      }
    } else {
      out_rows.push_back(std::move(row));
    }
    return Status::kSuccess;
  };

  // Rows kept for a running aggregate go through the general evaluator,
  // which sees exactly the per-partition prefix the limit preserves.
  std::vector<SequencedRow> generic_rows;
  auto emit_part = [&](RankingTopKState& st,
                       RankingTopKState::PartHeap& ph) -> Status {
    if (ph.rows.empty()) {
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(ctx->CheckCancelled());
    st.SortPartHeapForFinalize(&ph);
    size_t rank = 0;
    size_t dense_rank = 0;
    for (size_t i = 0; i < ph.rows.size(); ++i) {
      if ((i & 1023U) == 0) RETURN_IF_FAIL(ctx->CheckCancelled());
      if (i == 0 || st.EntryPrecedes(ph.rows[i - 1], ph.rows[i], false)) {
        rank = i + 1;
        ++dense_rank;
      }
      if (!rank_only) {
        Row in_row =
            st.use_columnar
                ? st.store.MaterializeInputRow(ph.rows[i].col_slot)
                : TrimToWidth(std::move(ph.rows[i].full_row), input_width);
        generic_rows.push_back(
            SequencedRow{.seq = ph.rows[i].seq, .row = std::move(in_row)});
        continue;
      }
      Row trimmed = build_ranked_row(st, ph.rows[i], i + 1, rank, dense_rank);
      if (preserve_input_order_) {
        seq_rows.push_back(
            SequencedRow{.seq = ph.rows[i].seq, .row = std::move(trimmed)});
      } else {
        RETURN_IF_FAIL(emit_direct_row(std::move(trimmed)));
      }
    }
    std::vector<RankingTopKState::Entry>().swap(ph.rows);
    return Status::kSuccess;
  };

  for (RankingTopKState* st : states) {
    if (unpartitioned) {
      RETURN_IF_FAIL(emit_part(*st, st->global_heap));
    } else {
      for (auto& ph : st->part_heaps) {
        RETURN_IF_FAIL(emit_part(*st, ph));
      }
    }
  }
  if (!rank_only) {
    std::sort(generic_rows.begin(), generic_rows.end(),
              [](const SequencedRow& a, const SequencedRow& b) {
                return a.seq < b.seq;
              });
    in_mem_rows_.clear();
    in_mem_rows_.reserve(generic_rows.size());
    size_t retained_bytes = 0;
    for (auto& sr : generic_rows) {
      retained_bytes =
          SaturatingAddSize(retained_bytes, EstimateRowMemoryBytes(sr.row));
      in_mem_rows_.push_back(std::move(sr.row));
    }
    std::vector<SequencedRow>().swap(generic_rows);
    release_topk_states();
    buffered_bytes_ = retained_bytes;
    settle_grant_cache(retained_bytes);
    return Finalize(ctx);
  }
  if (preserve_input_order_ && !seq_rows.empty()) {
    std::sort(seq_rows.begin(), seq_rows.end(),
              [](const SequencedRow& a, const SequencedRow& b) {
                return a.seq < b.seq;
              });
    if (emit_tiles) {
      out_tiles.reserve((seq_rows.size() + kDefaultVectorSize - 1) /
                        kDefaultVectorSize);
      tile_row_buf.reserve(std::min(seq_rows.size(), kDefaultVectorSize));
    } else {
      out_rows.reserve(seq_rows.size());
    }
    for (auto& sr : seq_rows) {
      RETURN_IF_FAIL(emit_direct_row(std::move(sr.row)));
    }
    std::vector<SequencedRow>().swap(seq_rows);
  }
  if (emit_tiles) {
    RETURN_IF_FAIL(flush_tile_buf());
    std::vector<Row>().swap(tile_row_buf);
    return finish_tile_output(std::move(out_tiles));
  }
  release_topk_states();
  size_t retained_bytes = 0;
  for (const Row& r : out_rows) {
    retained_bytes =
        SaturatingAddSize(retained_bytes, EstimateRowMemoryBytes(r));
  }
  settle_grant_cache(retained_bytes);
  return std::make_shared<WindowBufferedSource>(
      output_schema_, std::move(out_rows), std::move(consumer_guard_),
      std::move(grant_cache_), outputs_.size(), "Window");
}

Status OocWindowSink::MaterializeTuplesToRows() {
  if (!in_mem_tuples_.has_value()) {
    return Status::kSuccess;
  }
  const size_t total = in_mem_tuples_->RowCount();
  if (total > 0) {
    runtime_row_fallbacks_->fetch_add(1, std::memory_order_relaxed);
  }
  const size_t prev_size = in_mem_rows_.size();
  RETURN_IF_FAIL(RunAllocSafe([&]() { ReserveGeometric(in_mem_rows_, total); },
                              "window tuple materialization allocation failed",
                              SC::kTooBigData));
  TileArena block_arena = MakePipelineWireArena();
  TileView tile;
  for (size_t b = 0; b < in_mem_tuples_->BlockCount(); ++b) {
    tile.Reset();
    block_arena.Reset();
    if (const Status st =
            in_mem_tuples_->ScatterBlockToTile(b, block_arena, &tile);
        !st.ok()) {
      in_mem_rows_.resize(prev_size);
      return st;
    }
    if (const Status st = RunAllocSafe(
            [&]() {
              for (uint32_t r = 0; r < tile.Size(); ++r) {
                in_mem_rows_.push_back(tile.RowAt(r));
              }
            },
            "window tuple materialization allocation failed", SC::kTooBigData);
        !st.ok()) {
      in_mem_rows_.resize(prev_size);
      return st;
    }
  }
  tile.Reset();
  block_arena.ReleaseAll();
  in_mem_tuples_.reset();
  return Status::kSuccess;
}

StatusOr<std::shared_ptr<PipelineSource>> OocWindowSink::TryFinalizeTupleWindow(
    PipelineContext* ctx, bool* handled) {
  *handled = false;
  tuple_finalize_needs_memory_ = false;
  if (!in_mem_tuples_.has_value()) {
    return std::shared_ptr<PipelineSource>{};
  }
  const size_t n = in_mem_tuples_->RowCount();
  if (n == 0) {
    ooc::TupleRowLayout out_layout;
    if (!out_layout.Initialize(output_schema_)) {
      return std::shared_ptr<PipelineSource>{};
    }
    in_mem_tuples_.reset();
    grant_cache_.reset();
    consumer_guard_.reset();
    *handled = true;
    auto empty_col = std::make_shared<ooc::TupleDataCollection>(out_layout);
    return std::make_shared<TupleCollectionSource>(std::move(empty_col),
                                                   "Window");
  }
  if (groups_.empty()) {
    RecordPeakRows(*runtime_peak_resident_rows_, n);
    runtime_partitions_->store(1, std::memory_order_relaxed);
    auto col =
        std::make_shared<ooc::TupleDataCollection>(std::move(*in_mem_tuples_));
    in_mem_tuples_.reset();
    *handled = true;
    return std::make_shared<TupleCollectionSource>(std::move(col), "Window",
                                                   std::move(consumer_guard_),
                                                   std::move(grant_cache_));
  }
  if (ProcessMemoryBudget::Global().AlwaysSpillEnabled() ||
      (ctx != nullptr && ctx->grant.SpillRequested())) {
    tuple_finalize_needs_memory_ = true;
    return std::shared_ptr<PipelineSource>{};
  }
  if (ctx != nullptr) {
    RETURN_IF_FAIL(ctx->CheckCancelled());
  }
  if (output_schema_.ColumnCount() !=
          input_schema_.ColumnCount() + outputs_.size() ||
      !ooc::TupleRowLayout::CanRepresent(output_schema_)) {
    return std::shared_ptr<PipelineSource>{};
  }

  const ooc::TupleRowLayout& in_layout = in_mem_tuples_->Layout();
  auto resolve_key_col = [&](const Expression& expr, size_t* out_col) -> bool {
    if (expr == nullptr || expr->Type() != TypeTag::kColumnValue) {
      return false;
    }
    const int off = input_schema_.Offset(expr->AsColumnValue().GetColumnName());
    if (off < 0 || static_cast<size_t>(off) >= in_layout.ColumnCount()) {
      return false;
    }
    const auto col_idx = static_cast<size_t>(off);
    const ValueType vt = in_layout.TypeAt(col_idx);
    if (vt == ValueType::kVarChar) {
      if (input_schema_.GetColumn(col_idx).GetCollation() != 0) {
        return false;
      }
    } else if (vt == ValueType::kNumeric) {
      if (in_layout.DecimalLayoutAt(col_idx) != DecimalLayout::kDec64) {
        return false;
      }
    } else if (vt != ValueType::kInt64 && vt != ValueType::kDate &&
               vt != ValueType::kTime && vt != ValueType::kTimestamp &&
               vt != ValueType::kDatetime && vt != ValueType::kInterval &&
               vt != ValueType::kDouble) {
      return false;
    }
    *out_col = col_idx;
    return true;
  };

  enum class TupleWinKind : uint8_t {
    kRowNumber,
    kRank,
    kDenseRank,
    kLag,
    kLead,
    kCountStar,
    kCountCol,
    kSumInt,
    kSumDouble,
    kAvgInt,
    kAvgDouble,
    kMinInt,
    kMaxInt,
    kMinDouble,
    kMaxDouble,
    kSumDec64,
    kSumDec128,
    kSumNumeric,
    kAvgDec64,
    kAvgDec128,
    kAvgNumeric,
    kMinDec64,
    kMaxDec64,
    kMinDec128,
    kMaxDec128,
    kMinNumeric,
    kMaxNumeric,
  };
  enum class TupleFrameKind : uint8_t {
    kWholePartition,
    kRowsUnboundedToCurrent,
    kRangeUnboundedToCurrent,
    kRowsBounded,
    kGroupsBounded,
  };
  struct TupleWinCall {
    size_t output_idx{0};
    TupleWinKind kind{TupleWinKind::kRowNumber};
    TupleFrameKind frame{TupleFrameKind::kWholePartition};
    WindowFrameExclusion exclusion{WindowFrameExclusion::kNone};
    size_t arg_col{0};
    ValueType out_type{ValueType::kInt64};
    DecimalLayout in_dec_layout{DecimalLayout::kNone};
    uint8_t in_dec_scale{kUnspecifiedDecimalScale};
    DecimalLayout out_dec_layout{DecimalLayout::kNone};
    uint8_t out_dec_scale{kUnspecifiedDecimalScale};
    bool start_unbounded_prec{false};
    bool end_unbounded_foll{false};
    int64_t start_delta{0};
    int64_t end_delta{0};
    size_t nav_offset{1};
    bool default_null{true};
    int64_t default_int{0};
    double default_dbl{0.0};
    Numeric128 default_num{Numeric128::Zero(0)};
  };
  auto parse_tuple_bound = [&](const WindowFrameBound& bound, bool is_start,
                               bool* unbounded, int64_t* delta) -> bool {
    *unbounded = false;
    *delta = 0;
    switch (bound.type) {
      case WindowFrameBoundType::kUnboundedPreceding:
        if (!is_start) {
          return false;
        }
        *unbounded = true;
        return true;
      case WindowFrameBoundType::kUnboundedFollowing:
        if (is_start) {
          return false;
        }
        *unbounded = true;
        return true;
      case WindowFrameBoundType::kCurrentRow:
        return bound.offset == nullptr;
      case WindowFrameBoundType::kOffsetPreceding:
      case WindowFrameBoundType::kOffsetFollowing: {
        if (ctx == nullptr || ctx->txn == nullptr || bound.offset == nullptr ||
            bound.offset->Type() != TypeTag::kConstantValue) {
          return false;
        }
        const auto val = EvalStaticWindowExpr(bound.offset, ctx->txn);
        if (!val.HasValue()) {
          return false;
        }
        const auto off = ValidateIntOffsetValue(val.Value(), "", "", "");
        if (!off.HasValue()) {
          return false;
        }
        *delta = bound.type == WindowFrameBoundType::kOffsetPreceding
                     ? -off.Value()
                     : off.Value();
        return true;
      }
    }
    return false;
  };

  auto parse_tuple_call = [&](size_t oi, const WindowFunctionCallExpression& wf,
                              bool order_empty,
                              TupleWinCall* out_call) -> bool {
    if (wf.distinct || wf.where_filter != nullptr ||
        !wf.inner_order_by.empty() || wf.inner_limit.has_value() ||
        wf.ignore_nulls) {
      return false;
    }
    std::string fn = wf.function;
    for (char& ch : fn) {
      ch = static_cast<char>(std::toupper(static_cast<unsigned char>(ch)));
    }

    TupleWinCall call;
    call.output_idx = oi;
    call.exclusion = wf.exclusion;
    call.out_type =
        output_schema_.GetColumn(input_schema_.ColumnCount() + oi).Type();
    if (fn == "ROW_NUMBER") {
      if (wf.exclusion != WindowFrameExclusion::kNone || !wf.args.empty() ||
          call.out_type != ValueType::kInt64) {
        return false;
      }
      call.kind = TupleWinKind::kRowNumber;
      call.frame = TupleFrameKind::kRowsUnboundedToCurrent;
    } else if (fn == "RANK") {
      if (wf.exclusion != WindowFrameExclusion::kNone || !wf.args.empty() ||
          call.out_type != ValueType::kInt64) {
        return false;
      }
      call.kind = TupleWinKind::kRank;
      call.frame = TupleFrameKind::kRangeUnboundedToCurrent;
    } else if (fn == "DENSE_RANK") {
      if (wf.exclusion != WindowFrameExclusion::kNone || !wf.args.empty() ||
          call.out_type != ValueType::kInt64) {
        return false;
      }
      call.kind = TupleWinKind::kDenseRank;
      call.frame = TupleFrameKind::kRangeUnboundedToCurrent;
    } else if (fn == "LAG" || fn == "LEAD") {
      if (order_empty || wf.has_frame ||
          wf.exclusion != WindowFrameExclusion::kNone || wf.args.empty() ||
          wf.args.size() > 3 || wf.args[0] == nullptr ||
          wf.args[0]->Type() != TypeTag::kColumnValue) {
        return false;
      }
      const int off =
          input_schema_.Offset(wf.args[0]->AsColumnValue().GetColumnName());
      if (off < 0 || static_cast<size_t>(off) >= in_layout.ColumnCount()) {
        return false;
      }
      call.arg_col = static_cast<size_t>(off);
      const ValueType avt = in_layout.TypeAt(call.arg_col);
      if (in_layout.IsUnsignedAt(call.arg_col) ||
          (call.out_type != ValueType::kNull && avt != call.out_type) ||
          (avt != ValueType::kInt64 && avt != ValueType::kDate &&
           avt != ValueType::kTime && avt != ValueType::kDouble &&
           avt != ValueType::kNumeric)) {
        return false;
      }
      call.out_type = avt;
      if (avt == ValueType::kNumeric) {
        const DecimalLayout dl = in_layout.DecimalLayoutAt(call.arg_col);
        const uint8_t sc = in_layout.DecimalScaleAt(call.arg_col);
        if ((dl == DecimalLayout::kDec64 || dl == DecimalLayout::kDec128) &&
            sc > Numeric128::kMaxNumericScale) {
          return false;
        }
        call.in_dec_layout = dl;
        call.in_dec_scale = sc;
        call.out_dec_layout = dl;
        call.out_dec_scale = sc;
      }
      if (wf.args.size() >= 2) {
        if (ctx == nullptr || ctx->txn == nullptr || wf.args[1] == nullptr ||
            !IsStaticScalarExpr(wf.args[1])) {
          return false;
        }
        const auto ov = EvalStaticWindowExpr(wf.args[1], ctx->txn);
        if (!ov.HasValue()) {
          return false;
        }
        const auto nav = ValidateIntOffsetValue(ov.Value(), "", "", "");
        if (!nav.HasValue()) {
          return false;
        }
        call.nav_offset = static_cast<size_t>(nav.Value());
      }
      if (wf.args.size() == 3) {
        if (ctx == nullptr || ctx->txn == nullptr || wf.args[2] == nullptr ||
            !IsStaticScalarExpr(wf.args[2])) {
          return false;
        }
        const auto dv = EvalStaticWindowExpr(wf.args[2], ctx->txn);
        if (!dv.HasValue()) {
          return false;
        }
        if (dv.Value().IsNull()) {
          call.default_null = true;
        } else if (dv.Value().IsUnsigned() ||
                   dv.Value().type != call.out_type) {
          return false;
        } else {
          call.default_null = false;
          if (call.out_type == ValueType::kDouble) {
            call.default_dbl = dv.Value().value.double_value;
          } else if (call.out_type == ValueType::kNumeric) {
            const Numeric128 dn = dv.Value().value.numeric_value;
            if (call.in_dec_layout == DecimalLayout::kDec64) {
              if (dn.Scale() != call.in_dec_scale ||
                  !FitsDecimal64(dn, &call.default_int)) {
                return false;
              }
            } else if (call.in_dec_layout == DecimalLayout::kDec128) {
              if (dn.Scale() != call.in_dec_scale ||
                  !IsValidDecimal128Bits(Decimal128Bits::FromNumeric(dn))) {
                return false;
              }
              call.default_num = dn;
            } else {
              call.default_num = dn;
            }
          } else {
            call.default_int = dv.Value().value.int_value;
          }
        }
      }
      call.kind = fn == "LAG" ? TupleWinKind::kLag : TupleWinKind::kLead;
      call.frame = TupleFrameKind::kWholePartition;
    } else if (fn == "COUNT" || fn == "SUM" || fn == "AVG" || fn == "MIN" ||
               fn == "MAX") {
      if (fn == "COUNT" && call.out_type != ValueType::kInt64) {
        return false;
      }
      if (!wf.has_frame) {
        call.frame = order_empty ? TupleFrameKind::kWholePartition
                                 : TupleFrameKind::kRangeUnboundedToCurrent;
      } else if (wf.frame_unit == WindowFrameUnit::kGroups && order_empty) {
        return false;
      } else if (wf.frame_start.type ==
                     WindowFrameBoundType::kUnboundedPreceding &&
                 wf.frame_end.type ==
                     WindowFrameBoundType::kUnboundedFollowing) {
        call.frame = TupleFrameKind::kWholePartition;
      } else if (wf.frame_start.type ==
                     WindowFrameBoundType::kUnboundedPreceding &&
                 wf.frame_end.type == WindowFrameBoundType::kCurrentRow &&
                 wf.frame_unit != WindowFrameUnit::kGroups) {
        if (wf.frame_unit == WindowFrameUnit::kRows) {
          call.frame = TupleFrameKind::kRowsUnboundedToCurrent;
        } else if (wf.frame_unit == WindowFrameUnit::kRange ||
                   wf.frame_unit == WindowFrameUnit::kDefault) {
          call.frame = TupleFrameKind::kRangeUnboundedToCurrent;
        } else {
          return false;
        }
      } else if (wf.frame_unit == WindowFrameUnit::kRows ||
                 wf.frame_unit == WindowFrameUnit::kGroups) {
        if (!parse_tuple_bound(wf.frame_start, /*is_start=*/true,
                               &call.start_unbounded_prec, &call.start_delta) ||
            !parse_tuple_bound(wf.frame_end, /*is_start=*/false,
                               &call.end_unbounded_foll, &call.end_delta)) {
          return false;
        }
        call.frame = wf.frame_unit == WindowFrameUnit::kRows
                         ? TupleFrameKind::kRowsBounded
                         : TupleFrameKind::kGroupsBounded;
      } else {
        return false;
      }
      if (fn == "COUNT" && wf.args.empty()) {
        call.kind = TupleWinKind::kCountStar;
      } else {
        if (wf.args.size() != 1 || wf.args[0] == nullptr ||
            wf.args[0]->Type() != TypeTag::kColumnValue) {
          return false;
        }
        const int off =
            input_schema_.Offset(wf.args[0]->AsColumnValue().GetColumnName());
        if (off < 0 || static_cast<size_t>(off) >= in_layout.ColumnCount()) {
          return false;
        }
        call.arg_col = static_cast<size_t>(off);
        const ValueType avt = in_layout.TypeAt(call.arg_col);
        if (in_layout.IsUnsignedAt(call.arg_col)) {
          return false;
        }
        if (fn == "COUNT") {
          call.kind = TupleWinKind::kCountCol;
        } else if (avt == ValueType::kNumeric &&
                   (call.out_type == ValueType::kNumeric ||
                    call.out_type == ValueType::kNull)) {
          const DecimalLayout dl = in_layout.DecimalLayoutAt(call.arg_col);
          const uint8_t sc = in_layout.DecimalScaleAt(call.arg_col);
          if ((dl == DecimalLayout::kDec64 || dl == DecimalLayout::kDec128) &&
              sc > Numeric128::kMaxNumericScale) {
            return false;
          }
          call.out_type = ValueType::kNumeric;
          call.in_dec_layout = dl;
          call.in_dec_scale = sc;
          if (fn == "SUM" || fn == "AVG") {
            const bool is_avg = fn == "AVG";
            if (dl == DecimalLayout::kDec64) {
              call.kind =
                  is_avg ? TupleWinKind::kAvgDec64 : TupleWinKind::kSumDec64;
              call.out_dec_layout = DecimalLayout::kDec128;
              call.out_dec_scale = is_avg ? Numeric128::kMaxNumericScale : sc;
            } else if (dl == DecimalLayout::kDec128) {
              call.kind =
                  is_avg ? TupleWinKind::kAvgDec128 : TupleWinKind::kSumDec128;
              call.out_dec_layout = DecimalLayout::kDec128;
              call.out_dec_scale = is_avg ? Numeric128::kMaxNumericScale : sc;
            } else {
              call.kind = is_avg ? TupleWinKind::kAvgNumeric
                                 : TupleWinKind::kSumNumeric;
              call.out_dec_layout = DecimalLayout::kNone;
              call.out_dec_scale = kUnspecifiedDecimalScale;
            }
          } else {
            const bool is_min = fn == "MIN";
            call.out_dec_layout = dl;
            call.out_dec_scale = sc;
            if (dl == DecimalLayout::kDec64) {
              call.kind =
                  is_min ? TupleWinKind::kMinDec64 : TupleWinKind::kMaxDec64;
            } else if (dl == DecimalLayout::kDec128) {
              call.kind =
                  is_min ? TupleWinKind::kMinDec128 : TupleWinKind::kMaxDec128;
            } else {
              call.kind = is_min ? TupleWinKind::kMinNumeric
                                 : TupleWinKind::kMaxNumeric;
            }
          }
        } else if (fn == "SUM") {
          if (avt == ValueType::kInt64 && (call.out_type == ValueType::kInt64 ||
                                           call.out_type == ValueType::kNull)) {
            call.out_type = ValueType::kInt64;
            call.kind = TupleWinKind::kSumInt;
          } else if (avt == ValueType::kDouble &&
                     (call.out_type == ValueType::kDouble ||
                      call.out_type == ValueType::kNull)) {
            call.out_type = ValueType::kDouble;
            call.kind = TupleWinKind::kSumDouble;
          } else {
            return false;
          }
        } else if (fn == "AVG") {
          if (avt == ValueType::kInt64 &&
              (call.out_type == ValueType::kDouble ||
               call.out_type == ValueType::kNull)) {
            call.out_type = ValueType::kDouble;
            call.kind = TupleWinKind::kAvgInt;
          } else if (avt == ValueType::kDouble &&
                     (call.out_type == ValueType::kDouble ||
                      call.out_type == ValueType::kNull)) {
            call.out_type = ValueType::kDouble;
            call.kind = TupleWinKind::kAvgDouble;
          } else {
            return false;
          }
        } else if (fn == "MIN") {
          if ((avt == ValueType::kInt64 || avt == ValueType::kDate ||
               avt == ValueType::kTime) &&
              (call.out_type == avt || call.out_type == ValueType::kNull)) {
            call.out_type = avt;
            call.kind = TupleWinKind::kMinInt;
          } else if (avt == ValueType::kDouble &&
                     (call.out_type == ValueType::kDouble ||
                      call.out_type == ValueType::kNull)) {
            call.out_type = ValueType::kDouble;
            call.kind = TupleWinKind::kMinDouble;
          } else {
            return false;
          }
        } else if (fn == "MAX") {
          if ((avt == ValueType::kInt64 || avt == ValueType::kDate ||
               avt == ValueType::kTime) &&
              (call.out_type == avt || call.out_type == ValueType::kNull)) {
            call.out_type = avt;
            call.kind = TupleWinKind::kMaxInt;
          } else if (avt == ValueType::kDouble &&
                     (call.out_type == ValueType::kDouble ||
                      call.out_type == ValueType::kNull)) {
            call.out_type = ValueType::kDouble;
            call.kind = TupleWinKind::kMaxDouble;
          } else {
            return false;
          }
        }
      }
    } else {
      return false;
    }
    *out_call = call;
    return true;
  };

  struct TupleGroup {
    std::vector<size_t> part_cols;
    std::vector<size_t> sorted_part_cols;
    std::vector<ooc::RadixSortKeySpec> order_specs;
    std::vector<TupleWinCall> calls;
    bool all_peer_invariant{true};
    size_t min_output_idx{SIZE_MAX};
  };
  std::vector<TupleGroup> tuple_groups;
  tuple_groups.reserve(groups_.size());
  struct OutColSpec {
    ValueType type{ValueType::kNull};
    DecimalLayout dec_layout{DecimalLayout::kNone};
    uint8_t dec_scale{kUnspecifiedDecimalScale};
    [[nodiscard]] size_t ElemBytes() const noexcept {
      if (type == ValueType::kNumeric) {
        if (dec_layout == DecimalLayout::kDec128) return sizeof(Decimal128Bits);
        if (dec_layout == DecimalLayout::kNone) return sizeof(Numeric128);
      }
      return sizeof(int64_t);
    }
  };
  static_assert(sizeof(double) == sizeof(int64_t));
  std::vector<OutColSpec> out_specs(outputs_.size());
  std::vector<bool> seen_output(outputs_.size(), false);
  size_t seen_count = 0;

  for (const SpecGroup& grp : groups_) {
    if (grp.calls.empty()) {
      continue;
    }
    std::vector<size_t> part_cols;
    part_cols.reserve(grp.partition_by.size());
    for (const Expression& pe : grp.partition_by) {
      size_t col_idx = 0;
      if (!resolve_key_col(pe, &col_idx)) {
        return std::shared_ptr<PipelineSource>{};
      }
      if (std::ranges::find(part_cols, col_idx) == part_cols.end()) {
        part_cols.push_back(col_idx);
      }
    }
    std::vector<size_t> sorted_part_cols = part_cols;
    std::ranges::sort(sorted_part_cols);

    std::vector<ooc::RadixSortKeySpec> grp_order_specs;
    grp_order_specs.reserve(grp.order_by.size());
    for (const WindowOrderTerm& ot : grp.order_by) {
      size_t col_idx = 0;
      if (!resolve_key_col(ot.expression, &col_idx)) {
        return std::shared_ptr<PipelineSource>{};
      }
      const bool nf = ot.nulls_first.value_or(ot.ascending);
      grp_order_specs.push_back(ooc::RadixSortKeySpec{
          .col_idx = col_idx, .ascending = ot.ascending, .nulls_first = nf});
    }

    // R8a may merge shorter peer-order-invariant ORDER BY prefixes into one
    // SpecGroup; bucket by each call's exact order_by length so every
    // TupleGroup gets the right peer/frame semantics while sharing one sort.
    const size_t base_tg = tuple_groups.size();
    for (const CallSpec& cs : grp.calls) {
      if (cs.expr == nullptr || cs.output_idx >= outputs_.size() ||
          seen_output[cs.output_idx] ||
          cs.expr->order_by.size() > grp_order_specs.size()) {
        return std::shared_ptr<PipelineSource>{};
      }
      const size_t olen = cs.expr->order_by.size();
      if (olen < grp_order_specs.size()) {
        if (!IsPeerOrderInvariantWindowCall(*cs.expr)) {
          return std::shared_ptr<PipelineSource>{};
        }
        for (size_t k = 0; k < olen; ++k) {
          size_t col_idx = 0;
          if (!resolve_key_col(cs.expr->order_by[k].expression, &col_idx)) {
            return std::shared_ptr<PipelineSource>{};
          }
          const bool nf = cs.expr->order_by[k].nulls_first.value_or(
              cs.expr->order_by[k].ascending);
          const auto& ref = grp_order_specs[k];
          if (col_idx != ref.col_idx ||
              cs.expr->order_by[k].ascending != ref.ascending ||
              nf != ref.nulls_first) {
            return std::shared_ptr<PipelineSource>{};
          }
        }
      }
      TupleWinCall call;
      if (!parse_tuple_call(cs.output_idx, *cs.expr, olen == 0, &call)) {
        return std::shared_ptr<PipelineSource>{};
      }
      seen_output[cs.output_idx] = true;
      ++seen_count;
      out_specs[cs.output_idx] = OutColSpec{.type = call.out_type,
                                            .dec_layout = call.out_dec_layout,
                                            .dec_scale = call.out_dec_scale};

      size_t target = tuple_groups.size();
      for (size_t ti = base_tg; ti < tuple_groups.size(); ++ti) {
        if (tuple_groups[ti].order_specs.size() == olen) {
          target = ti;
          break;
        }
      }
      if (target == tuple_groups.size()) {
        TupleGroup tg;
        tg.part_cols = part_cols;
        tg.sorted_part_cols = sorted_part_cols;
        tg.order_specs.assign(
            grp_order_specs.begin(),
            grp_order_specs.begin() + static_cast<ptrdiff_t>(olen));
        tuple_groups.push_back(std::move(tg));
      }
      TupleGroup& dst = tuple_groups[target];
      dst.all_peer_invariant &= IsPeerOrderInvariantWindowCall(*cs.expr);
      dst.min_output_idx = std::min(dst.min_output_idx, cs.output_idx);
      dst.calls.push_back(call);
    }
  }
  if (seen_count != outputs_.size() || tuple_groups.empty()) {
    return std::shared_ptr<PipelineSource>{};
  }
  size_t max_group_calls = 0;
  for (TupleGroup& tg : tuple_groups) {
    std::ranges::sort(tg.calls, {}, &TupleWinCall::output_idx);
    max_group_calls = std::max(max_group_calls, tg.calls.size());
  }

  struct SortMember {
    size_t group_idx{0};
    size_t part_key_count{0};
    size_t full_key_count{0};
  };
  struct SortPlan {
    std::vector<ooc::RadixSortKeySpec> key_specs;
    std::vector<size_t> locked_part_lens;
    size_t leader_part_count{0};
    std::vector<size_t> leader_sorted_part_cols;
    bool all_members_match_leader_part{true};
    std::vector<JitSortKeySpec> jit_keys;
    SortKeyLayout sort_layout{};
    bool any_varchar_key{false};
    std::vector<SortMember> members;
    size_t min_output_idx{SIZE_MAX};
  };
  std::vector<SortPlan> sort_plans;
  auto make_sort_plan = [&](size_t gi) -> SortPlan {
    const TupleGroup& tg = tuple_groups[gi];
    SortPlan sp;
    sp.key_specs.reserve(tg.part_cols.size() + tg.order_specs.size());
    for (size_t c : tg.part_cols) {
      sp.key_specs.push_back(ooc::RadixSortKeySpec{
          .col_idx = c, .ascending = true, .nulls_first = true});
    }
    for (const auto& os : tg.order_specs) {
      sp.key_specs.push_back(os);
    }
    sp.leader_part_count = tg.part_cols.size();
    sp.leader_sorted_part_cols = tg.sorted_part_cols;
    sp.locked_part_lens.push_back(0);
    if (sp.leader_part_count > 0) {
      sp.locked_part_lens.push_back(sp.leader_part_count);
    }
    sp.members.push_back(SortMember{.group_idx = gi,
                                    .part_key_count = tg.part_cols.size(),
                                    .full_key_count = sp.key_specs.size()});
    sp.min_output_idx = tg.min_output_idx;
    return sp;
  };
  if (tuple_groups.size() == 1) {
    sort_plans.push_back(make_sort_plan(0));
  } else {
    std::vector<size_t> tg_order(tuple_groups.size());
    std::iota(tg_order.begin(), tg_order.end(), size_t{0});
    // Place longer / ordered groups first so they become sort-plan leaders and
    // absorb compatible shorter unordered or prefix-ordered groups in one sort.
    std::ranges::stable_sort(tg_order, [&](size_t a, size_t b) {
      const auto& ga = tuple_groups[a];
      const auto& gb = tuple_groups[b];
      const size_t la = ga.part_cols.size() + ga.order_specs.size();
      const size_t lb = gb.part_cols.size() + gb.order_specs.size();
      if (la != lb) return la > lb;
      return ga.order_specs.size() > gb.order_specs.size();
    });
    auto prefix_col_set_matches = [](const SortPlan& sp, size_t prefix_len,
                                     const std::vector<size_t>& sorted_cols,
                                     bool exact_unique) -> bool {
      if (prefix_len > sp.key_specs.size()) return false;
      if (exact_unique && prefix_len != sorted_cols.size()) return false;
      std::vector<size_t> pcols;
      pcols.reserve(prefix_len);
      for (size_t k = 0; k < prefix_len; ++k) {
        pcols.push_back(sp.key_specs[k].col_idx);
      }
      std::ranges::sort(pcols);
      pcols.erase(std::unique(pcols.begin(), pcols.end()), pcols.end());
      return pcols == sorted_cols;
    };
    auto try_attach = [&](SortPlan& sp, size_t gi) -> bool {
      const TupleGroup& tg = tuple_groups[gi];
      const size_t m = sp.key_specs.size();
      const size_t p_sz = tg.sorted_part_cols.size();
      const size_t o_sz = tg.order_specs.size();
      if (p_sz == 0 && o_sz == 0) {
        if (!tg.all_peer_invariant && m != 0) return false;
        sp.members.push_back(SortMember{gi, 0, 0});
        sp.all_members_match_leader_part &= (sp.leader_part_count == 0);
        sp.min_output_idx = std::min(sp.min_output_idx, tg.min_output_idx);
        return true;
      }
      if (o_sz > m) return false;
      // Check if an existing prefix of sp.key_specs matches tg's partition set
      // followed immediately by tg's exact order_specs.
      size_t matched_part_l = SIZE_MAX;
      if (p_sz == 0) {
        matched_part_l = 0;
      } else {
        // Also allow a permutation within a still-flexible locked partition
        // interval of the leader's leading partition_by keys when o_sz == 0.
        if (p_sz < sp.leader_part_count && o_sz == 0 && tg.all_peer_invariant &&
            std::ranges::includes(sp.leader_sorted_part_cols,
                                  tg.sorted_part_cols)) {
          for (size_t li = 0; li + 1 < sp.locked_part_lens.size(); ++li) {
            const size_t lo = sp.locked_part_lens[li];
            const size_t hi = sp.locked_part_lens[li + 1];
            if (p_sz > lo && p_sz < hi) {
              bool lo_sub = true;
              for (size_t k = 0; k < lo; ++k) {
                if (!std::ranges::binary_search(tg.sorted_part_cols,
                                                sp.key_specs[k].col_idx)) {
                  lo_sub = false;
                  break;
                }
              }
              if (lo_sub) {
                size_t in_hi = 0;
                for (size_t k = lo; k < hi; ++k) {
                  if (std::ranges::binary_search(tg.sorted_part_cols,
                                                 sp.key_specs[k].col_idx)) {
                    ++in_hi;
                  }
                }
                if (lo + in_hi == p_sz) {
                  std::stable_partition(
                      sp.key_specs.begin() + static_cast<ptrdiff_t>(lo),
                      sp.key_specs.begin() + static_cast<ptrdiff_t>(hi),
                      [&](const ooc::RadixSortKeySpec& ks) {
                        return std::ranges::binary_search(tg.sorted_part_cols,
                                                          ks.col_idx);
                      });
                  sp.locked_part_lens.insert(sp.locked_part_lens.begin() +
                                                 static_cast<ptrdiff_t>(li + 1),
                                             p_sz);
                  matched_part_l = p_sz;
                }
              }
              break;
            }
          }
        }
        if (matched_part_l == SIZE_MAX) {
          for (size_t cand = p_sz; cand + o_sz <= m; ++cand) {
            // Do not split a previously locked partition-prefix bucket.
            const bool inside_locked =
                cand < sp.leader_part_count &&
                !std::ranges::binary_search(sp.locked_part_lens, cand);
            if (inside_locked) continue;
            if (prefix_col_set_matches(sp, cand, tg.sorted_part_cols,
                                       cand <= sp.leader_part_count)) {
              matched_part_l = cand;
              break;
            }
          }
        }
      }
      if (matched_part_l == SIZE_MAX || matched_part_l + o_sz > m) return false;
      const size_t full_l = matched_part_l + o_sz;
      if (full_l < m && !tg.all_peer_invariant) return false;
      for (size_t k = 0; k < o_sz; ++k) {
        const auto& sk = sp.key_specs[matched_part_l + k];
        const auto& ok = tg.order_specs[k];
        if (sk.col_idx != ok.col_idx || sk.ascending != ok.ascending ||
            sk.nulls_first != ok.nulls_first) {
          return false;
        }
      }
      if (o_sz > 0 && matched_part_l < sp.leader_part_count) {
        const size_t lock_end = std::min(full_l, sp.leader_part_count);
        for (size_t lk = matched_part_l + 1; lk <= lock_end; ++lk) {
          auto it = std::ranges::lower_bound(sp.locked_part_lens, lk);
          if (it == sp.locked_part_lens.end() || *it != lk) {
            sp.locked_part_lens.insert(it, lk);
          }
        }
      }
      sp.members.push_back(SortMember{gi, matched_part_l, full_l});
      sp.all_members_match_leader_part &=
          (matched_part_l == sp.leader_part_count);
      sp.min_output_idx = std::min(sp.min_output_idx, tg.min_output_idx);
      return true;
    };
    for (size_t gi : tg_order) {
      bool attached = false;
      for (SortPlan& sp : sort_plans) {
        if (try_attach(sp, gi)) {
          attached = true;
          break;
        }
      }
      if (!attached) {
        sort_plans.push_back(make_sort_plan(gi));
      }
    }
    for (SortPlan& sp : sort_plans) {
      std::ranges::sort(sp.members,
                        [&](const SortMember& a, const SortMember& b) {
                          return tuple_groups[a.group_idx].min_output_idx <
                                 tuple_groups[b.group_idx].min_output_idx;
                        });
    }
    std::ranges::sort(sort_plans, {}, &SortPlan::min_output_idx);
  }

  size_t max_key_width = 0;
  for (SortPlan& sp : sort_plans) {
    if (sp.key_specs.empty()) continue;
    sp.any_varchar_key =
        std::ranges::any_of(sp.key_specs, [&](const ooc::RadixSortKeySpec& ks) {
          return in_layout.TypeAt(ks.col_idx) == ValueType::kVarChar;
        });
    if (!ooc::BuildJitSortKeySpecs(in_layout, sp.key_specs, &sp.jit_keys)) {
      return std::shared_ptr<PipelineSource>{};
    }
    sp.sort_layout = SortKeyLayout::Build(sp.jit_keys);
    if (!sp.sort_layout.Valid()) {
      return std::shared_ptr<PipelineSource>{};
    }
    max_key_width = std::max(max_key_width, sp.sort_layout.key_width);
  }

  // Input and result vectors survive publication. Index and radix workspace
  // are released before the next stage starts pulling.
  using WindowColumns = TupleCollectionSource::WindowColumns;
  using OutBuffer = WindowColumns::Column;
  const size_t mask_words = (n + 63U) / 64U;
  const size_t mask_word_bytes = mask_words * sizeof(uint64_t);
  const size_t per_row =
      sizeof(const uint8_t*) + max_key_width + 2 * sizeof(uint32_t);
  if (n > UINT32_MAX || n > SIZE_MAX / per_row || !ctx)
    return std::shared_ptr<PipelineSource>{};
  size_t result_bytes = 0;
  for (const OutColSpec& spec : out_specs) {
    const size_t elem_bytes = spec.ElemBytes();
    if (sizeof(OutBuffer) > SIZE_MAX - mask_word_bytes ||
        n > (SIZE_MAX - sizeof(OutBuffer) - mask_word_bytes) / elem_bytes) {
      return std::shared_ptr<PipelineSource>{};
    }
    const size_t col_bytes =
        sizeof(OutBuffer) + n * elem_bytes + mask_word_bytes;
    if (col_bytes > SIZE_MAX - result_bytes) {
      return std::shared_ptr<PipelineSource>{};
    }
    result_bytes += col_bytes;
  }
  if (max_group_calls > SIZE_MAX / std::max<size_t>(mask_word_bytes, 1U))
    return std::shared_ptr<PipelineSource>{};
  const size_t sorted_null_bytes = max_group_calls * mask_word_bytes;
  const size_t base_scratch_bytes = n * per_row;
  if (base_scratch_bytes > SIZE_MAX - sorted_null_bytes)
    return std::shared_ptr<PipelineSource>{};
  const size_t scratch_bytes = base_scratch_bytes + sorted_null_bytes;
  if (scratch_bytes > SIZE_MAX - result_bytes)
    return std::shared_ptr<PipelineSource>{};
  QueryMemoryGrant::LocalBatchCache scratch(&ctx->grant, 0);
  WindowColumns window{QueryMemoryGrant::LocalBatchCache(&ctx->grant, 0), {}};
  if (grant_cache_) grant_cache_->FlushUnusedCache();
  const size_t finalize_bytes = scratch_bytes + result_bytes;
  if (WillAddExceed(buffered_bytes_, finalize_bytes, budget_bytes_) &&
      TryReserveWindowBytes(ctx, buffered_bytes_, finalize_bytes, nullptr)) {
    budget_bytes_ = LiveBudgetBytes(*ctx);
  }
  const auto reserve = [&](QueryMemoryGrant::LocalBatchCache& cache,
                           size_t bytes) {
    return cache.Reserve(bytes) ||
           (ctx->TryGrowOperatorBudget(0, bytes) && cache.Reserve(bytes));
  };
  if (WillAddExceed(buffered_bytes_, finalize_bytes, budget_bytes_) ||
      !reserve(scratch, scratch_bytes) ||
      !reserve(window.charge, result_bytes)) {
    tuple_finalize_needs_memory_ = true;
    return std::shared_ptr<PipelineSource>{};
  }

  std::vector<const uint8_t*> row_ptrs;
  RETURN_IF_FAIL(RunAllocSafe(
      [&]() { in_mem_tuples_->BuildRowIndex(&row_ptrs); },
      "window row index allocation failed", SC::kMemoryLimitExceeded));
  std::vector<uint8_t> norm_keys;
  std::vector<uint8_t> diff_mask;
  std::vector<uint32_t> order;
  auto& out_bufs = window.columns;
  std::vector<std::vector<uint64_t>> sorted_nulls;
  RETURN_IF_FAIL(RunAllocSafe(
      [&]() {
        out_bufs.resize(outputs_.size());
        for (size_t oi = 0; oi < outputs_.size(); ++oi) {
          out_bufs[oi].type = out_specs[oi].type;
          out_bufs[oi].decimal_layout = out_specs[oi].dec_layout;
          out_bufs[oi].decimal_scale = out_specs[oi].dec_scale;
          if (out_specs[oi].type == ValueType::kDouble) {
            out_bufs[oi].dbls.resize(n, 0.0);
          } else if (out_specs[oi].type == ValueType::kNumeric &&
                     out_specs[oi].dec_layout == DecimalLayout::kDec128) {
            out_bufs[oi].decs128.resize(n, Decimal128Bits{});
          } else if (out_specs[oi].type == ValueType::kNumeric &&
                     out_specs[oi].dec_layout == DecimalLayout::kNone) {
            out_bufs[oi].nums.resize(n, Numeric128::Zero(0));
          } else {
            out_bufs[oi].ints.resize(n, 0);
          }
          out_bufs[oi].nulls.resize(mask_words, 0);
        }
        sorted_nulls.resize(max_group_calls);
        for (size_t ci = 0; ci < max_group_calls; ++ci) {
          sorted_nulls[ci].resize(mask_words, 0);
        }
      },
      "window output buffer allocation failed", SC::kMemoryLimitExceeded));

  auto bm_get = [](const uint64_t* bm, size_t i) noexcept {
    return ((bm[i >> 6U] >> (i & 63U)) & 1ULL) != 0ULL;
  };
  auto bm_set = [](uint64_t* bm, size_t i) noexcept {
    bm[i >> 6U] |= (uint64_t{1} << (i & 63U));
  };

  const bool stage_disabled = platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT");
  const auto win_jit = stage_disabled ? std::optional<JitWindowStage>{}
                                      : JitWindowStage::Acquire();
  // One-shot finalize: reuse cached kernels via Lookup and compile only for
  // very large sorts (matching OocSortSink's kOneShotSortJitMinRows).
  constexpr size_t kOneShotSortJitMinRows = 1ULL << 20;
  const size_t sort_threshold =
      stage_disabled ? SIZE_MAX : JitDefaultThresholdRows();
  const bool allow_compile =
      sort_threshold != SIZE_MAX && n >= kOneShotSortJitMinRows;
  const size_t workers = ParallelWorkerCount(std::min(
      ctx->permitted_dop, std::max<size_t>(1, n / kDefaultVectorSize)));

  auto encode_sort_keys = [&](const std::vector<JitSortKeySpec>& keys,
                              size_t key_width, const JitInt64Kernels* sort_jit,
                              bool compute_diff_mask,
                              uint8_t* needs_tb_out) -> StatusOr<bool> {
    RETURN_IF_FAIL(RunAllocSafe([&]() { norm_keys.resize(n * key_width); },
                                "window normalized key allocation failed",
                                SC::kMemoryLimitExceeded));
    if (compute_diff_mask) {
      diff_mask.assign(key_width, 0);
    }
    const size_t enc_workers =
        n >= kDefaultVectorSize * 2U
            ? ParallelWorkerCount(
                  std::min(ctx->permitted_dop, n / kDefaultVectorSize))
            : size_t{1};
    if (enc_workers <= 1) {
      const SortRowArgs args{
          .row_ptrs = row_ptrs.data(),
          .count = n,
          .out_keys = norm_keys.data(),
          .out_diff_mask = compute_diff_mask ? diff_mask.data() : nullptr,
          .out_needs_tiebreak = needs_tb_out,
      };
      return sort_jit != nullptr ? sort_jit->EncodeSortKeysRows(args)
                                 : EncodeSortKeysRowsTierC0(keys, args);
    }
    std::vector<uint8_t> worker_diffs;
    if (compute_diff_mask) {
      RETURN_IF_FAIL(RunAllocSafe(
          [&]() { worker_diffs.assign(enc_workers * key_width, 0); },
          "window sort diff mask allocation failed", SC::kMemoryLimitExceeded));
    }
    std::vector<uint8_t> worker_ok(enc_workers, 0);
    std::vector<uint8_t> worker_tb(enc_workers, 0);
    std::vector<Status> worker_st(enc_workers, Status::kSuccess);
    auto slice_bound = [&](size_t t) noexcept {
      return (n / enc_workers) * t + std::min(t, n % enc_workers);
    };
    RETURN_IF_FAIL(RunParallelTasks(enc_workers, [&](size_t t) {
      OocQueryScope worker_scope(&ctx->ooc_metrics, &ctx->grant);
      const size_t lo = slice_bound(t);
      const size_t hi = slice_bound(t + 1);
      if (lo >= hi) {
        worker_ok[t] = 1;
        return;
      }
      if (Status st = ctx->CheckCancelled(); !st.ok()) {
        worker_st[t] = std::move(st);
        return;
      }
      uint8_t local_tb = 0;
      const SortRowArgs sargs{
          .row_ptrs = row_ptrs.data() + lo,
          .count = hi - lo,
          .out_keys = norm_keys.data() + lo * key_width,
          .out_diff_mask = compute_diff_mask
                               ? (worker_diffs.data() + t * key_width)
                               : nullptr,
          .out_needs_tiebreak = needs_tb_out != nullptr ? &local_tb : nullptr,
      };
      const bool ok = sort_jit != nullptr
                          ? sort_jit->EncodeSortKeysRows(sargs)
                          : EncodeSortKeysRowsTierC0(keys, sargs);
      worker_ok[t] = ok ? 1 : 0;
      worker_tb[t] = local_tb;
    }));
    for (size_t t = 0; t < enc_workers; ++t) {
      RETURN_IF_FAIL(worker_st[t]);
      if (worker_ok[t] == 0) return false;
    }
    uint8_t any_tb = 0;
    const uint8_t* first_key = norm_keys.data();
    for (size_t t = 0; t < enc_workers; ++t) {
      const size_t lo = slice_bound(t);
      if (lo >= slice_bound(t + 1)) continue;
      any_tb |= worker_tb[t];
      if (compute_diff_mask) {
        const uint8_t* ld = worker_diffs.data() + t * key_width;
        const uint8_t* sk = norm_keys.data() + lo * key_width;
        for (size_t b = 0; b < key_width; ++b) {
          diff_mask[b] |= static_cast<uint8_t>(ld[b] | (first_key[b] ^ sk[b]));
        }
      }
    }
    if (needs_tb_out != nullptr) *needs_tb_out = any_tb;
    return true;
  };

  auto need_saved_part_after = [&](size_t spi) noexcept -> bool {
    const SortPlan& cur = sort_plans[spi];
    if (cur.leader_part_count == 0) return false;
    for (size_t next = spi + 1; next < sort_plans.size(); ++next) {
      const SortPlan& np = sort_plans[next];
      if (np.leader_part_count == cur.leader_part_count &&
          np.key_specs.size() > np.leader_part_count &&
          np.all_members_match_leader_part &&
          np.leader_sorted_part_cols == cur.leader_sorted_part_cols) {
        return true;
      }
      break;
    }
    return false;
  };

  std::vector<uint64_t> saved_part_boundary;
  std::vector<size_t> saved_part_cols;
  size_t saved_part_reserved = 0;
  bool saved_part_subsort_ok = false;
  const ScopeExit release_saved_part([&]() noexcept {
    if (saved_part_reserved > 0) scratch.Release(saved_part_reserved);
  });

  uint64_t total_part_count = 0;
  bool first_group_eval = true;

  for (size_t spi = 0; spi < sort_plans.size(); ++spi) {
    RETURN_IF_FAIL(ctx->CheckCancelled());
    const SortPlan& sp = sort_plans[spi];
    const auto& key_specs = sp.key_specs;
    const auto& jit_keys = sp.jit_keys;
    const SortKeyLayout& sort_layout = sp.sort_layout;
    const bool any_varchar_key = sp.any_varchar_key;
    const size_t full_sort_width = sort_layout.key_width;
    const size_t leader_part_count = sp.leader_part_count;

    bool reused_part_boundary = false;
    size_t sort_stride = full_sort_width;
    uint8_t needs_tiebreak = any_varchar_key ? 1 : 0;
    std::vector<JitSortKeySpec> ord_jit_keys;
    SortKeyLayout ord_sort_layout{};
    bool ord_any_varchar = false;

    const bool can_subsort =
        saved_part_subsort_ok && !saved_part_boundary.empty() &&
        leader_part_count > 0 && key_specs.size() > leader_part_count &&
        sp.all_members_match_leader_part &&
        saved_part_cols == sp.leader_sorted_part_cols;
    if (can_subsort) {
      std::span<const ooc::RadixSortKeySpec> ord_span(
          key_specs.data() + leader_part_count,
          key_specs.size() - leader_part_count);
      if (ooc::BuildJitSortKeySpecs(in_layout, ord_span, &ord_jit_keys)) {
        ord_sort_layout = SortKeyLayout::Build(ord_jit_keys);
        if (ord_sort_layout.Valid() &&
            ord_sort_layout.key_width <= max_key_width) {
          reused_part_boundary = true;
          sort_stride = ord_sort_layout.key_width;
          ord_any_varchar =
              std::ranges::any_of(ord_jit_keys, [](const JitSortKeySpec& ks) {
                return ks.kind == JitSortKeyKind::kVarChar;
              });
        }
      }
    }

    if (reused_part_boundary) {
      R4bSlot<JitInt64Kernels> ord_jit_slot;
      const JitInt64Kernels* ord_jit = R4bGate::ResolveWithDecision(
          allow_compile, ord_jit_slot, n, sort_threshold,
          [&] { return JitInt64Kernels::LookupSortStage(ord_jit_keys); },
          [&] { return JitInt64Kernels::CompileSortStage(ord_jit_keys); },
          ctx->JitSink());
      if (ord_jit != nullptr && ord_jit->SortLayout() != ord_sort_layout) {
        ord_jit = nullptr;
      }
      needs_tiebreak = ord_any_varchar ? 1 : 0;
      ASSIGN_OR_RETURN(
          bool, enc_ok,
          encode_sort_keys(ord_jit_keys, sort_stride, ord_jit,
                           /*compute_diff_mask=*/false, &needs_tiebreak));
      if (!enc_ok) return std::shared_ptr<PipelineSource>{};
      const bool ord_tb = ord_any_varchar && needs_tiebreak != 0;
      size_t cmp_prefix_width = sort_stride;
      if (ord_tb) {
        for (size_t k = 0; k < ord_jit_keys.size(); ++k) {
          if (ord_jit_keys[k].kind == JitSortKeyKind::kVarChar) {
            cmp_prefix_width = k + 1 == ord_jit_keys.size()
                                   ? sort_stride
                                   : ord_sort_layout.offsets[k + 1];
            break;
          }
        }
      }
      auto cmp_ord = [&](uint32_t ia, uint32_t ib) noexcept -> bool {
        const int mc = std::memcmp(
            norm_keys.data() + static_cast<size_t>(ia) * sort_stride,
            norm_keys.data() + static_cast<size_t>(ib) * sort_stride,
            cmp_prefix_width);
        if (mc != 0) return mc < 0;
        if (ord_tb) {
          const int32_t c =
              ord_jit != nullptr
                  ? ord_jit->CompareSortRows(row_ptrs[ia], row_ptrs[ib])
                  : CompareSortRowsTierC0(ord_jit_keys, row_ptrs[ia],
                                          row_ptrs[ib]);
          if (c != 0) return c < 0;
        }
        return ia < ib;
      };
      const uint64_t* part_bm = saved_part_boundary.data();
      auto subsort_range = [&](size_t lo, size_t hi) -> Status {
        while (lo > 0 && lo < hi && !bm_get(part_bm, lo)) ++lo;
        size_t p_cnt = 0;
        while (lo < hi) {
          if ((p_cnt++ & 63U) == 0) RETURN_IF_FAIL(ctx->CheckCancelled());
          size_t p_end = lo + 1;
          while (p_end < n && !bm_get(part_bm, p_end)) ++p_end;
          if (p_end - lo > 1) {
            std::sort(order.begin() + static_cast<ptrdiff_t>(lo),
                      order.begin() + static_cast<ptrdiff_t>(p_end), cmp_ord);
          }
          lo = p_end;
        }
        return Status::kSuccess;
      };
      if (workers <= 1) {
        RETURN_IF_FAIL(subsort_range(0, n));
      } else {
        std::vector<Status> w_st(workers, Status::kSuccess);
        auto bnd = [&](size_t t) noexcept {
          return (n / workers) * t + std::min(t, n % workers);
        };
        RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t t) {
          OocQueryScope worker_scope(&ctx->ooc_metrics, &ctx->grant);
          w_st[t] = subsort_range(bnd(t), bnd(t + 1));
        }));
        for (const Status& st : w_st) RETURN_IF_FAIL(st);
      }
    } else {
      if (saved_part_reserved > 0) {
        saved_part_boundary.clear();
        saved_part_cols.clear();
        saved_part_subsort_ok = false;
        scratch.Release(saved_part_reserved);
        saved_part_reserved = 0;
      }
      if (full_sort_width > 0) {
        R4bSlot<JitInt64Kernels> local_sort_jit_slot;
        R4bSlot<JitInt64Kernels>& jit_slot =
            spi == 0 ? sort_jit_slot_ : local_sort_jit_slot;
        const JitInt64Kernels* sort_jit = R4bGate::ResolveWithDecision(
            allow_compile, jit_slot, n, sort_threshold,
            [&] { return JitInt64Kernels::LookupSortStage(jit_keys); },
            [&] { return JitInt64Kernels::CompileSortStage(jit_keys); },
            ctx->JitSink());
        if (sort_jit != nullptr && sort_jit->SortLayout() != sort_layout) {
          sort_jit = nullptr;
        }
        ASSIGN_OR_RETURN(
            bool, enc_ok,
            encode_sort_keys(jit_keys, full_sort_width, sort_jit,
                             /*compute_diff_mask=*/true, &needs_tiebreak));
        if (!enc_ok) return std::shared_ptr<PipelineSource>{};
        RETURN_IF_FAIL(RunAllocSafe(
            [&]() {
              ooc::RadixSortRowIndices(norm_keys.data(), n, full_sort_width,
                                       &order, diff_mask.data());
            },
            "window radix sort allocation failed", SC::kMemoryLimitExceeded));
        if (any_varchar_key && needs_tiebreak != 0 && n > 1) {
          // Exact tie-breaking for colliding 12-byte VARCHAR key prefixes.
          // Any keys before the first VARCHAR key are exact fixed-width keys,
          // so runs are delimited by the normalized prefix up to and including
          // the first VARCHAR key; within a run that contains any string > 12B
          // or embedded '\0', compare full rows via K15 CompareSortRows.
          size_t first_varchar_idx = jit_keys.size();
          for (size_t k = 0; k < jit_keys.size(); ++k) {
            if (jit_keys[k].kind == JitSortKeyKind::kVarChar) {
              first_varchar_idx = k;
              break;
            }
          }
          const size_t tie_prefix_width =
              first_varchar_idx + 1 == jit_keys.size()
                  ? full_sort_width
                  : sort_layout.offsets[first_varchar_idx + 1];
          auto cmp_from_first_varchar = [&](uint32_t ia,
                                            uint32_t ib) noexcept -> bool {
            const uint8_t* ra = row_ptrs[ia];
            const uint8_t* rb = row_ptrs[ib];
            const int32_t c = sort_jit != nullptr
                                  ? sort_jit->CompareSortRows(ra, rb)
                                  : CompareSortRowsTierC0(jit_keys, ra, rb);
            return c < 0;
          };
          size_t run_lo = 0;
          while (run_lo + 1 < n) {
            if ((run_lo & 4095U) == 0) RETURN_IF_FAIL(ctx->CheckCancelled());
            size_t run_hi = run_lo + 1;
            while (run_hi < n &&
                   std::memcmp(
                       norm_keys.data() +
                           static_cast<size_t>(order[run_lo]) * full_sort_width,
                       norm_keys.data() +
                           static_cast<size_t>(order[run_hi]) * full_sort_width,
                       tie_prefix_width) == 0) {
              ++run_hi;
            }
            if (run_hi - run_lo > 1) {
              bool needs_exact_sort = false;
              for (size_t r = run_lo; r < run_hi && !needs_exact_sort; ++r) {
                const uint8_t* rp = row_ptrs[order[r]];
                for (size_t k = first_varchar_idx; k < key_specs.size(); ++k) {
                  const size_t col_idx = key_specs[k].col_idx;
                  if (in_layout.TypeAt(col_idx) == ValueType::kVarChar &&
                      !ooc::TupleRowLayout::IsNullBit(rp, col_idx)) {
                    StringSlice sl;
                    std::memcpy(&sl, rp + in_layout.OffsetAt(col_idx),
                                sizeof(StringSlice));
                    if (sl.View().size() > 12 ||
                        sl.View().find('\0') != std::string_view::npos) {
                      needs_exact_sort = true;
                      break;
                    }
                  }
                }
              }
              if (needs_exact_sort) {
                std::stable_sort(order.begin() + static_cast<ptrdiff_t>(run_lo),
                                 order.begin() + static_cast<ptrdiff_t>(run_hi),
                                 cmp_from_first_varchar);
              }
            }
            run_lo = run_hi;
          }
        }
      } else {
        RETURN_IF_FAIL(RunAllocSafe(
            [&]() {
              order.resize(n);
              std::iota(order.begin(), order.end(), uint32_t{0});
            },
            "window identity order allocation failed",
            SC::kMemoryLimitExceeded));
      }
    }

    auto varchar_range_equal = [&](size_t a, size_t b, size_t k_lo,
                                   size_t k_hi) noexcept -> bool {
      const uint8_t* ra = row_ptrs[order[a]];
      const uint8_t* rb = row_ptrs[order[b]];
      for (size_t k = k_lo; k < k_hi; ++k) {
        const size_t col_idx = key_specs[k].col_idx;
        if (in_layout.TypeAt(col_idx) != ValueType::kVarChar) {
          continue;
        }
        const bool na = ooc::TupleRowLayout::IsNullBit(ra, col_idx);
        const bool nb = ooc::TupleRowLayout::IsNullBit(rb, col_idx);
        if (na != nb) {
          return false;
        }
        if (!na) {
          const size_t off = in_layout.OffsetAt(col_idx);
          StringSlice sa, sb;
          std::memcpy(&sa, ra + off, sizeof(StringSlice));
          std::memcpy(&sb, rb + off, sizeof(StringSlice));
          if (sa.View() != sb.View()) {
            return false;
          }
        }
      }
      return true;
    };

    const bool want_save_part =
        !reused_part_boundary && need_saved_part_after(spi);

    for (const SortMember& member : sp.members) {
      RETURN_IF_FAIL(ctx->CheckCancelled());
      const TupleGroup& tg = tuple_groups[member.group_idx];
      const auto& calls = tg.calls;
      const size_t part_key_count = member.part_key_count;
      const size_t full_key_count = member.full_key_count;
      const bool has_order_keys = full_key_count > part_key_count;
      const size_t part_key_width =
          (reused_part_boundary || part_key_count == 0)
              ? 0
              : (part_key_count == jit_keys.size()
                     ? full_sort_width
                     : sort_layout.offsets[part_key_count]);
      const size_t member_full_width = [&]() noexcept -> size_t {
        if (full_key_count == 0) return 0;
        if (reused_part_boundary) {
          const size_t oc = full_key_count - leader_part_count;
          if (oc == 0) return 0;
          return oc == ord_jit_keys.size() ? sort_stride
                                           : ord_sort_layout.offsets[oc];
        }
        return full_key_count == jit_keys.size()
                   ? full_sort_width
                   : sort_layout.offsets[full_key_count];
      }();
      const bool needs_varchar_tiebreak =
          (reused_part_boundary ? ord_any_varchar : any_varchar_key) &&
          needs_tiebreak != 0;

      if (!first_group_eval) {
        for (size_t ci = 0; ci < calls.size(); ++ci) {
          std::fill(sorted_nulls[ci].begin(), sorted_nulls[ci].end(),
                    uint64_t{0});
        }
      }
      first_group_eval = false;

      auto same_partition = [&](size_t a, size_t b) noexcept -> bool {
        if (reused_part_boundary) {
          return false;
        }
        if (part_key_width == 0) {
          return true;
        }
        if (std::memcmp(
                norm_keys.data() + static_cast<size_t>(order[a]) * sort_stride,
                norm_keys.data() + static_cast<size_t>(order[b]) * sort_stride,
                part_key_width) != 0) {
          return false;
        }
        return !needs_varchar_tiebreak ||
               varchar_range_equal(a, b, 0, part_key_count);
      };
      auto same_peer = [&](size_t a, size_t b) noexcept -> bool {
        if (!has_order_keys) {
          return true;
        }
        const size_t ord_off = reused_part_boundary ? 0 : part_key_width;
        const size_t ord_w = member_full_width - ord_off;
        if (std::memcmp(
                norm_keys.data() + static_cast<size_t>(order[a]) * sort_stride +
                    ord_off,
                norm_keys.data() + static_cast<size_t>(order[b]) * sort_stride +
                    ord_off,
                ord_w) != 0) {
          return false;
        }
        return !needs_varchar_tiebreak ||
               varchar_range_equal(a, b, part_key_count, full_key_count);
      };

      const bool single = !reused_part_boundary &&
                          (part_key_count == 0 || same_partition(0, n - 1));
      const bool needs_peer_boundary =
          std::ranges::any_of(calls, [](const auto& c) {
            return c.kind == TupleWinKind::kRank ||
                   c.kind == TupleWinKind::kDenseRank ||
                   c.frame == TupleFrameKind::kRangeUnboundedToCurrent ||
                   c.frame == TupleFrameKind::kGroupsBounded ||
                   c.exclusion == WindowFrameExclusion::kGroup ||
                   c.exclusion == WindowFrameExclusion::kTies;
          });
      const bool need_part_mask =
          !reused_part_boundary && !single && n > 1 && part_key_width > 0;
      const bool need_peer_mask =
          needs_peer_boundary && n > 1 && has_order_keys;
      const size_t mask_bytes = (need_part_mask ? mask_word_bytes : 0) +
                                (need_peer_mask ? mask_word_bytes : 0);
      std::vector<uint64_t> local_part_boundary;
      std::vector<uint64_t> peer_boundary;
      auto compute_bmask_cpp = [&](size_t cmp_w, uint64_t* dst) noexcept {
        if (cmp_w == 0) {
          dst[0] = 1ULL;
          std::fill_n(dst + 1, mask_words - 1U, uint64_t{0});
          return;
        }
        const uint8_t* prev =
            norm_keys.data() + static_cast<size_t>(order[0]) * sort_stride;
        for (size_t wb = 0; wb < n; wb += 64U) {
          const size_t wlen = std::min<size_t>(64U, n - wb);
          uint64_t w = (wb == 0U) ? 1ULL : 0ULL;
          for (size_t b = (wb == 0U ? 1U : 0U); b < wlen; ++b) {
            const uint8_t* cur =
                norm_keys.data() +
                static_cast<size_t>(order[wb + b]) * sort_stride;
            if (std::memcmp(prev, cur, cmp_w) != 0) w |= (uint64_t{1} << b);
            prev = cur;
          }
          dst[wb >> 6U] = w;
        }
      };
      size_t reserved_mask_bytes = 0;
      if (mask_bytes > 0 &&
          !WillAddExceed(
              buffered_bytes_,
              scratch_bytes + result_bytes + saved_part_reserved + mask_bytes,
              budget_bytes_) &&
          scratch.Reserve(mask_bytes)) {
        reserved_mask_bytes = mask_bytes;
        if (need_part_mask) {
          RETURN_IF_FAIL(
              RunAllocSafe([&]() { local_part_boundary.resize(mask_words); },
                           "window partition boundary allocation failed",
                           SC::kMemoryLimitExceeded));
          if (win_jit) {
            win_jit->ComputeBoundaryMask(norm_keys.data(), order.data(), n,
                                         sort_stride, part_key_width,
                                         local_part_boundary.data());
          } else {
            compute_bmask_cpp(part_key_width, local_part_boundary.data());
          }
          if (needs_varchar_tiebreak) {
            for (size_t i = 1; i < n; ++i) {
              if ((i & 4095U) == 0) RETURN_IF_FAIL(ctx->CheckCancelled());
              if (!bm_get(local_part_boundary.data(), i) &&
                  !varchar_range_equal(i - 1, i, 0, part_key_count)) {
                bm_set(local_part_boundary.data(), i);
              }
            }
          }
        }
        const std::vector<uint64_t>& cur_part_bm =
            reused_part_boundary ? saved_part_boundary : local_part_boundary;
        if (need_peer_mask) {
          RETURN_IF_FAIL(
              RunAllocSafe([&]() { peer_boundary.resize(mask_words); },
                           "window peer boundary allocation failed",
                           SC::kMemoryLimitExceeded));
          if (win_jit) {
            win_jit->ComputeBoundaryMask(norm_keys.data(), order.data(), n,
                                         sort_stride, member_full_width,
                                         peer_boundary.data());
          } else {
            compute_bmask_cpp(member_full_width, peer_boundary.data());
          }
          if (reused_part_boundary) {
            for (size_t wi = 0; wi < mask_words; ++wi) {
              peer_boundary[wi] |= cur_part_bm[wi];
            }
          }
          if (needs_varchar_tiebreak) {
            const size_t k_lo =
                (single || reused_part_boundary) ? part_key_count : 0;
            for (size_t i = 1; i < n; ++i) {
              if ((i & 4095U) == 0) RETURN_IF_FAIL(ctx->CheckCancelled());
              if (!bm_get(peer_boundary.data(), i)) {
                if ((!cur_part_bm.empty() && bm_get(cur_part_bm.data(), i)) ||
                    !varchar_range_equal(i - 1, i, k_lo, full_key_count)) {
                  bm_set(peer_boundary.data(), i);
                }
              }
            }
          }
        }
      }
      const ScopeExit release_masks([&]() noexcept {
        if (reserved_mask_bytes > 0) {
          scratch.Release(reserved_mask_bytes);
        }
      });
      const std::vector<uint64_t>& part_boundary =
          reused_part_boundary ? saved_part_boundary : local_part_boundary;
      auto is_part_start = [&](size_t i) noexcept -> bool {
        if (i == 0) {
          return true;
        }
        return !part_boundary.empty() ? bm_get(part_boundary.data(), i)
                                      : !same_partition(i - 1, i);
      };
      auto is_peer_start = [&](size_t i) noexcept -> bool {
        if (i == 0) {
          return true;
        }
        if (!has_order_keys) {
          return is_part_start(i);
        }
        if (!peer_boundary.empty()) {
          return bm_get(peer_boundary.data(), i);
        }
        if (!single && is_part_start(i)) {
          return true;
        }
        return !same_peer(i - 1, i);
      };
      // These calls depend only on sorted ordinals and peer boundaries. Calls
      // sharing an accumulator still need a complete partition.
      const bool split =
          single && std::ranges::all_of(calls, [](const auto& c) {
            return c.kind == TupleWinKind::kRowNumber ||
                   c.kind == TupleWinKind::kRank ||
                   c.kind == TupleWinKind::kDenseRank ||
                   c.kind == TupleWinKind::kLag ||
                   c.kind == TupleWinKind::kLead ||
                   (c.kind == TupleWinKind::kCountStar &&
                    c.exclusion == WindowFrameExclusion::kNone &&
                    c.frame != TupleFrameKind::kRowsBounded &&
                    c.frame != TupleFrameKind::kGroupsBounded);
          });
      const bool simple_frames = std::ranges::all_of(calls, [](const auto& c) {
        return c.exclusion == WindowFrameExclusion::kNone &&
               (c.frame == TupleFrameKind::kWholePartition ||
                c.frame == TupleFrameKind::kRowsUnboundedToCurrent ||
                c.frame == TupleFrameKind::kRangeUnboundedToCurrent);
      });
      const size_t fixed_bytes = buffered_bytes_ + scratch_bytes +
                                 result_bytes + saved_part_reserved +
                                 reserved_mask_bytes;
      const bool single_threaded_eval =
          workers <= 1 || (single && !split && !simple_frames);
      auto or_null_word = [&](size_t ci, size_t wi, uint64_t bits) noexcept {
        if (bits == 0ULL) return;
        uint64_t& slot = sorted_nulls[ci][wi];
        if (single_threaded_eval) {
          slot |= bits;
        } else {
          std::atomic_ref<uint64_t>(slot).fetch_or(bits,
                                                   std::memory_order_relaxed);
        }
      };
      auto and_not_null_word = [&](size_t ci, size_t wi,
                                   uint64_t bits) noexcept {
        if (bits == 0ULL) return;
        uint64_t& slot = sorted_nulls[ci][wi];
        if (single_threaded_eval) {
          slot &= ~bits;
        } else {
          std::atomic_ref<uint64_t>(slot).fetch_and(~bits,
                                                    std::memory_order_relaxed);
        }
      };
      auto mark_null_range = [&](size_t ci, size_t lo, size_t hi) noexcept {
        size_t i = lo;
        while (i < hi) {
          const size_t wi = i >> 6U;
          const unsigned off = static_cast<unsigned>(i & 63U);
          const unsigned take =
              static_cast<unsigned>(std::min<size_t>(64U - off, hi - i));
          const uint64_t m =
              (take == 64U ? ~uint64_t{0} : ((uint64_t{1} << take) - 1ULL))
              << off;
          or_null_word(ci, wi, m);
          i += take;
        }
      };
      auto clear_null_range = [&](size_t ci, size_t lo, size_t hi) noexcept {
        size_t i = lo;
        while (i < hi) {
          const size_t wi = i >> 6U;
          const unsigned off = static_cast<unsigned>(i & 63U);
          const unsigned take =
              static_cast<unsigned>(std::min<size_t>(64U - off, hi - i));
          const uint64_t m =
              (take == 64U ? ~uint64_t{0} : ((uint64_t{1} << take) - 1ULL))
              << off;
          and_not_null_word(ci, wi, m);
          i += take;
        }
      };
      auto set_chunk_nulls = [&](size_t ci, size_t pos, size_t len,
                                 const uint64_t* src) noexcept {
        const size_t nw = (len + 63U) / 64U;
        const unsigned shift = static_cast<unsigned>(pos & 63U);
        const size_t base_w = pos >> 6U;
        for (size_t k = 0; k < nw; ++k) {
          uint64_t w = src[k];
          const size_t rem = len - (k << 6U);
          if (rem < 64U) w &= (uint64_t{1} << rem) - 1ULL;
          if (w == 0ULL) continue;
          if (shift == 0U) {
            or_null_word(ci, base_w + k, w);
          } else {
            or_null_word(ci, base_w + k, w << shift);
            const uint64_t hi_w = w >> (64U - shift);
            if (hi_w != 0ULL) or_null_word(ci, base_w + k + 1U, hi_w);
          }
        }
      };
      const size_t double_sum_calls = static_cast<size_t>(
          std::ranges::count_if(calls, [](const TupleWinCall& c) {
            return c.kind == TupleWinKind::kSumDouble ||
                   c.kind == TupleWinKind::kAvgDouble;
          }));
      // Reserve headroom (without double-charging ctx->grant) for lazy
      // ExactF64Sum::Wide allocations (~656 B each) when wide exponents occur.
      constexpr size_t kExactSumWideHeadroomBytes = 1024;
      const size_t wide_headroom_per_worker =
          double_sum_calls <= SIZE_MAX / kExactSumWideHeadroomBytes
              ? double_sum_calls * kExactSumWideHeadroomBytes
              : SIZE_MAX;
      const size_t raw_extra_per_worker =
          budget_bytes_ > fixed_bytes
              ? (budget_bytes_ - fixed_bytes) /
                    (single_threaded_eval ? size_t{1} : workers)
              : 0;
      const size_t extra_budget_per_worker =
          raw_extra_per_worker > wide_headroom_per_worker
              ? raw_extra_per_worker - wide_headroom_per_worker
              : 0;
      static_assert(static_cast<platform::UInt128>(UINT32_MAX) *
                        static_cast<platform::UInt128>(kDecimal64MaxUnscaled) <
                    relational_detail::kWindowNumericMaxBound);
      struct TupleCallAgg {
        int64_t cnt{0};
        platform::Int128 sum_i{0};
        platform::UInt128 num_abs{0};
        ExactF64Sum sum_d;
        int64_t ext_i{0};
        double ext_d{0.0};
        uint8_t num_scale{0};
        bool has_val{false};
        bool num_overflow{false};
      };
      // Track sum(|v|) alongside the signed sum so any associative grouping
      // (segment tree, two-stack queue, suffix scan, or parallel chunk merge)
      // proves no intermediate step of left-to-right Numeric128::Add overflows.
      auto add_numeric_sum = [](platform::Int128* dst_sum,
                                platform::UInt128* dst_abs, uint8_t* dst_scale,
                                bool* dst_has, bool* dst_overflow,
                                platform::Int128 rhs_sum,
                                platform::UInt128 rhs_abs, uint8_t rhs_scale,
                                bool* bad_alloc_out) noexcept {
        if (*dst_overflow) return;
        if (rhs_abs >= relational_detail::kWindowNumericMaxBound) {
          *dst_overflow = true;
          return;
        }
        if (!*dst_has) {
          *dst_sum = rhs_sum;
          *dst_abs = rhs_abs;
          *dst_scale = rhs_scale;
          *dst_has = true;
          return;
        }
        if (*dst_scale == rhs_scale) {
          if (rhs_abs >= relational_detail::kWindowNumericMaxBound - *dst_abs) {
            *dst_overflow = true;
            return;
          }
          *dst_abs += rhs_abs;
          *dst_sum += rhs_sum;
          return;
        }
        try {
          const auto sum_or = Numeric128::Add(
              relational_detail::NumericFromInt128(*dst_sum, *dst_scale),
              relational_detail::NumericFromInt128(rhs_sum, rhs_scale));
          const auto abs_or = Numeric128::Add(
              relational_detail::NumericFromNonNegUInt128(*dst_abs, *dst_scale),
              relational_detail::NumericFromNonNegUInt128(rhs_abs, rhs_scale));
          if (!sum_or.HasValue() || !abs_or.HasValue()) {
            *dst_overflow = true;
            return;
          }
          *dst_sum = relational_detail::NumericToInt128(sum_or.Value());
          *dst_abs = relational_detail::NumericAbsUInt128(
              abs_or.Value().RawHi(), abs_or.Value().RawLo());
          *dst_scale = sum_or.Value().Scale();
        } catch (const std::bad_alloc&) {
          *bad_alloc_out = true;
        }
      };
      auto step_agg = [&](const TupleWinCall& call, size_t col_off, size_t pos,
                          TupleCallAgg* acc,
                          bool prefer_new = false) -> StatusOr<bool> {
        const uint8_t* rp = row_ptrs[order[pos]];
        if (ooc::TupleRowLayout::IsNullBit(rp, call.arg_col)) {
          return true;
        }
        switch (call.kind) {
          case TupleWinKind::kCountCol:
            ++acc->cnt;
            return true;
          case TupleWinKind::kSumInt:
          case TupleWinKind::kAvgInt:
          case TupleWinKind::kSumDec64:
          case TupleWinKind::kAvgDec64: {
            int64_t v = 0;
            std::memcpy(&v, rp + col_off, sizeof(int64_t));
            acc->sum_i += v;
            ++acc->cnt;
            acc->has_val = true;
            return true;
          }
          case TupleWinKind::kSumDec128:
          case TupleWinKind::kAvgDec128: {
            Decimal128Bits raw_b{};
            std::memcpy(&raw_b, rp + col_off, sizeof(raw_b));
            const platform::UInt128 mag =
                relational_detail::NumericAbsUInt128(raw_b.hi, raw_b.lo);
            if (acc->num_overflow ||
                mag >=
                    relational_detail::kWindowNumericMaxBound - acc->num_abs) {
              acc->num_overflow = true;
              return false;
            }
            acc->num_abs += mag;
            acc->sum_i += static_cast<platform::Int128>(
                relational_detail::NumericRawBits(raw_b.hi, raw_b.lo));
            ++acc->cnt;
            acc->has_val = true;
            return true;
          }
          case TupleWinKind::kSumNumeric:
          case TupleWinKind::kAvgNumeric: {
            Numeric128 nv;
            std::memcpy(&nv, rp + col_off, sizeof(nv));
            bool oom = false;
            add_numeric_sum(
                &acc->sum_i, &acc->num_abs, &acc->num_scale, &acc->has_val,
                &acc->num_overflow, relational_detail::NumericToInt128(nv),
                relational_detail::NumericAbsUInt128(nv.RawHi(), nv.RawLo()),
                nv.Scale(), &oom);
            if (oom) return Status::kMemoryLimitExceeded;
            if (acc->num_overflow) return false;
            ++acc->cnt;
            return true;
          }
          case TupleWinKind::kSumDouble:
          case TupleWinKind::kAvgDouble: {
            double v = 0.0;
            std::memcpy(&v, rp + col_off, sizeof(double));
            if (!ExactF64Sum::TryAddBits(&acc->sum_d,
                                         std::bit_cast<uint64_t>(v), 1)) {
              return Status::kMemoryLimitExceeded;
            }
            ++acc->cnt;
            acc->has_val = true;
            return true;
          }
          case TupleWinKind::kMinInt:
          case TupleWinKind::kMaxInt:
          case TupleWinKind::kMinDec64:
          case TupleWinKind::kMaxDec64: {
            int64_t v = 0;
            std::memcpy(&v, rp + col_off, sizeof(int64_t));
            const bool is_min_op = call.kind == TupleWinKind::kMinInt ||
                                   call.kind == TupleWinKind::kMinDec64;
            if (!acc->has_val ||
                (is_min_op ? (v < acc->ext_i) : (v > acc->ext_i))) {
              acc->ext_i = v;
              acc->has_val = true;
            }
            return true;
          }
          case TupleWinKind::kMinDec128:
          case TupleWinKind::kMaxDec128: {
            Decimal128Bits raw_b{};
            std::memcpy(&raw_b, rp + col_off, sizeof(raw_b));
            const auto v = static_cast<platform::Int128>(
                relational_detail::NumericRawBits(raw_b.hi, raw_b.lo));
            if (!acc->has_val ||
                (call.kind == TupleWinKind::kMinDec128 ? (v < acc->sum_i)
                                                       : (v > acc->sum_i))) {
              acc->sum_i = v;
              acc->has_val = true;
            }
            return true;
          }
          case TupleWinKind::kMinNumeric:
          case TupleWinKind::kMaxNumeric: {
            Numeric128 nv;
            std::memcpy(&nv, rp + col_off, sizeof(nv));
            if (!acc->has_val) {
              acc->sum_i = relational_detail::NumericToInt128(nv);
              acc->num_scale = nv.Scale();
              acc->has_val = true;
            } else {
              const Numeric128 cur = relational_detail::NumericFromInt128(
                  acc->sum_i, acc->num_scale);
              const int cmp = relational_detail::CompareNumericFast(nv, cur);
              const bool better = call.kind == TupleWinKind::kMinNumeric
                                      ? (prefer_new ? (cmp <= 0) : (cmp < 0))
                                      : (prefer_new ? (cmp >= 0) : (cmp > 0));
              if (better) {
                acc->sum_i = relational_detail::NumericToInt128(nv);
                acc->num_scale = nv.Scale();
              }
            }
            return true;
          }
          case TupleWinKind::kMinDouble:
          case TupleWinKind::kMaxDouble: {
            double v = 0.0;
            std::memcpy(&v, rp + col_off, sizeof(double));
            if (std::isnan(v)) {
              return false;
            }
            if (!acc->has_val ||
                (call.kind == TupleWinKind::kMinDouble
                     ? (prefer_new ? (v <= acc->ext_d) : (v < acc->ext_d))
                     : (prefer_new ? (v >= acc->ext_d) : (v > acc->ext_d)))) {
              acc->ext_d = v;
              acc->has_val = true;
            }
            return true;
          }
          default:
            return false;
        }
      };
      auto merge_agg = [&](TupleWinKind kind, TupleCallAgg* dst,
                           const TupleCallAgg& src) -> Status {
        switch (kind) {
          case TupleWinKind::kCountCol:
            dst->cnt += src.cnt;
            return Status::kSuccess;
          case TupleWinKind::kSumInt:
          case TupleWinKind::kAvgInt:
          case TupleWinKind::kSumDec64:
          case TupleWinKind::kAvgDec64:
            dst->sum_i += src.sum_i;
            dst->cnt += src.cnt;
            dst->has_val |= src.has_val;
            return Status::kSuccess;
          case TupleWinKind::kSumDec128:
          case TupleWinKind::kAvgDec128:
            if (dst->num_overflow || src.num_overflow ||
                src.num_abs >=
                    relational_detail::kWindowNumericMaxBound - dst->num_abs) {
              dst->num_overflow = true;
              dst->has_val |= src.has_val;
              return Status::kSuccess;
            }
            dst->num_abs += src.num_abs;
            dst->sum_i += src.sum_i;
            dst->cnt += src.cnt;
            dst->has_val |= src.has_val;
            return Status::kSuccess;
          case TupleWinKind::kSumNumeric:
          case TupleWinKind::kAvgNumeric: {
            if (dst->num_overflow || src.num_overflow) {
              dst->num_overflow = true;
              dst->has_val |= src.has_val;
              return Status::kSuccess;
            }
            if (!src.has_val) {
              return Status::kSuccess;
            }
            bool oom = false;
            add_numeric_sum(&dst->sum_i, &dst->num_abs, &dst->num_scale,
                            &dst->has_val, &dst->num_overflow, src.sum_i,
                            src.num_abs, src.num_scale, &oom);
            if (oom) return Status::kMemoryLimitExceeded;
            dst->cnt += src.cnt;
            return Status::kSuccess;
          }
          case TupleWinKind::kSumDouble:
          case TupleWinKind::kAvgDouble:
            try {
              dst->sum_d.Merge(src.sum_d);
            } catch (const std::bad_alloc&) {
              return Status::kMemoryLimitExceeded;
            }
            dst->cnt += src.cnt;
            dst->has_val |= src.has_val;
            return Status::kSuccess;
          case TupleWinKind::kMinInt:
          case TupleWinKind::kMaxInt:
          case TupleWinKind::kMinDec64:
          case TupleWinKind::kMaxDec64: {
            const bool is_min_op = kind == TupleWinKind::kMinInt ||
                                   kind == TupleWinKind::kMinDec64;
            if (src.has_val &&
                (!dst->has_val || (is_min_op ? (src.ext_i < dst->ext_i)
                                             : (src.ext_i > dst->ext_i)))) {
              dst->ext_i = src.ext_i;
              dst->has_val = true;
            }
            return Status::kSuccess;
          }
          case TupleWinKind::kMinDec128:
          case TupleWinKind::kMaxDec128:
            if (src.has_val &&
                (!dst->has_val || (kind == TupleWinKind::kMinDec128
                                       ? (src.sum_i < dst->sum_i)
                                       : (src.sum_i > dst->sum_i)))) {
              dst->sum_i = src.sum_i;
              dst->has_val = true;
            }
            return Status::kSuccess;
          case TupleWinKind::kMinNumeric:
          case TupleWinKind::kMaxNumeric:
            if (src.has_val) {
              if (!dst->has_val) {
                dst->sum_i = src.sum_i;
                dst->num_scale = src.num_scale;
                dst->has_val = true;
              } else {
                const int cmp = relational_detail::CompareNumericFast(
                    relational_detail::NumericFromInt128(src.sum_i,
                                                         src.num_scale),
                    relational_detail::NumericFromInt128(dst->sum_i,
                                                         dst->num_scale));
                if (kind == TupleWinKind::kMinNumeric ? (cmp < 0) : (cmp > 0)) {
                  dst->sum_i = src.sum_i;
                  dst->num_scale = src.num_scale;
                }
              }
            }
            return Status::kSuccess;
          case TupleWinKind::kMinDouble:
          case TupleWinKind::kMaxDouble:
            if (src.has_val &&
                (!dst->has_val || (kind == TupleWinKind::kMinDouble
                                       ? (src.ext_d < dst->ext_d)
                                       : (src.ext_d > dst->ext_d)))) {
              dst->ext_d = src.ext_d;
              dst->has_val = true;
            }
            return Status::kSuccess;
          default:
            return Status::kSuccess;
        }
      };
      auto try_div_numeric = [](const Numeric128& num, int64_t denom,
                                Numeric128* avg_out) noexcept -> bool {
        try {
          auto avg_or =
              Numeric128::Divide(num, Numeric128::FromInt64(denom, 0));
          if (!avg_or.HasValue()) return false;
          *avg_out = avg_or.Value();
          return true;
        } catch (const std::bad_alloc&) {
          return false;
        }
      };
      auto emit_agg = [&](size_t ci, const TupleWinCall& call, OutBuffer& ob,
                          const TupleCallAgg& acc, size_t lo,
                          size_t hi) noexcept -> bool {
        switch (call.kind) {
          case TupleWinKind::kCountCol:
            for (size_t j = lo; j < hi; ++j) {
              ob.ints[order[j]] = acc.cnt;
            }
            return true;
          case TupleWinKind::kSumInt:
            if (!acc.has_val) {
              mark_null_range(ci, lo, hi);
              return true;
            }
            if (acc.sum_i < std::numeric_limits<int64_t>::min() ||
                acc.sum_i > std::numeric_limits<int64_t>::max()) {
              return false;
            }
            for (size_t j = lo; j < hi; ++j) {
              ob.ints[order[j]] = static_cast<int64_t>(acc.sum_i);
            }
            return true;
          case TupleWinKind::kSumDec64:
          case TupleWinKind::kSumDec128: {
            if (acc.num_overflow) {
              return false;
            }
            if (!acc.has_val) {
              mark_null_range(ci, lo, hi);
              return true;
            }
            const Decimal128Bits raw_b =
                relational_detail::Decimal128BitsFromInt128(acc.sum_i);
            if (!IsValidDecimal128Bits(raw_b)) {
              return false;
            }
            for (size_t j = lo; j < hi; ++j) {
              ob.decs128[order[j]] = raw_b;
            }
            return true;
          }
          case TupleWinKind::kSumNumeric: {
            if (acc.num_overflow) {
              return false;
            }
            if (!acc.has_val) {
              mark_null_range(ci, lo, hi);
              return true;
            }
            const Numeric128 nv =
                relational_detail::NumericFromInt128(acc.sum_i, acc.num_scale);
            for (size_t j = lo; j < hi; ++j) {
              ob.nums[order[j]] = nv;
            }
            return true;
          }
          case TupleWinKind::kSumDouble:
            if (!acc.has_val) {
              mark_null_range(ci, lo, hi);
              return true;
            }
            {
              const double r = acc.sum_d.Round();
              for (size_t j = lo; j < hi; ++j) {
                ob.dbls[order[j]] = r;
              }
            }
            return true;
          case TupleWinKind::kAvgInt: {
            if (acc.cnt == 0) {
              mark_null_range(ci, lo, hi);
              return true;
            }
            const double avg =
                relational_detail::FinalizeInt128Avg(acc.sum_i, acc.cnt);
            for (size_t j = lo; j < hi; ++j) {
              ob.dbls[order[j]] = avg;
            }
            return true;
          }
          case TupleWinKind::kAvgDec64:
          case TupleWinKind::kAvgDec128: {
            if (acc.num_overflow) {
              return false;
            }
            if (acc.cnt == 0) {
              mark_null_range(ci, lo, hi);
              return true;
            }
            const Decimal128Bits sum_b =
                relational_detail::Decimal128BitsFromInt128(acc.sum_i);
            if (!IsValidDecimal128Bits(sum_b)) {
              return false;
            }
            Numeric128 avg_n;
            if (!try_div_numeric(sum_b.ToNumeric(call.in_dec_scale), acc.cnt,
                                 &avg_n) ||
                avg_n.Scale() != call.out_dec_scale) {
              return false;
            }
            const Decimal128Bits avg_b = Decimal128Bits::FromNumeric(avg_n);
            for (size_t j = lo; j < hi; ++j) {
              ob.decs128[order[j]] = avg_b;
            }
            return true;
          }
          case TupleWinKind::kAvgNumeric: {
            if (acc.num_overflow) {
              return false;
            }
            if (acc.cnt == 0) {
              mark_null_range(ci, lo, hi);
              return true;
            }
            Numeric128 avg_n;
            if (!try_div_numeric(relational_detail::NumericFromInt128(
                                     acc.sum_i, acc.num_scale),
                                 acc.cnt, &avg_n)) {
              return false;
            }
            for (size_t j = lo; j < hi; ++j) {
              ob.nums[order[j]] = avg_n;
            }
            return true;
          }
          case TupleWinKind::kAvgDouble:
            if (acc.cnt == 0) {
              mark_null_range(ci, lo, hi);
              return true;
            }
            {
              const double avg =
                  acc.sum_d.Round() / static_cast<double>(acc.cnt);
              for (size_t j = lo; j < hi; ++j) {
                ob.dbls[order[j]] = avg;
              }
            }
            return true;
          case TupleWinKind::kMinInt:
          case TupleWinKind::kMaxInt:
          case TupleWinKind::kMinDec64:
          case TupleWinKind::kMaxDec64:
            if (!acc.has_val) {
              mark_null_range(ci, lo, hi);
              return true;
            }
            for (size_t j = lo; j < hi; ++j) {
              ob.ints[order[j]] = acc.ext_i;
            }
            return true;
          case TupleWinKind::kMinDec128:
          case TupleWinKind::kMaxDec128: {
            if (!acc.has_val) {
              mark_null_range(ci, lo, hi);
              return true;
            }
            const Decimal128Bits raw_b =
                relational_detail::Decimal128BitsFromInt128(acc.sum_i);
            for (size_t j = lo; j < hi; ++j) {
              ob.decs128[order[j]] = raw_b;
            }
            return true;
          }
          case TupleWinKind::kMinNumeric:
          case TupleWinKind::kMaxNumeric: {
            if (!acc.has_val) {
              mark_null_range(ci, lo, hi);
              return true;
            }
            const Numeric128 nv =
                relational_detail::NumericFromInt128(acc.sum_i, acc.num_scale);
            for (size_t j = lo; j < hi; ++j) {
              ob.nums[order[j]] = nv;
            }
            return true;
          }
          case TupleWinKind::kMinDouble:
          case TupleWinKind::kMaxDouble:
            if (!acc.has_val) {
              mark_null_range(ci, lo, hi);
              return true;
            }
            for (size_t j = lo; j < hi; ++j) {
              ob.dbls[order[j]] = acc.ext_d;
            }
            return true;
          default:
            return false;
        }
      };
      auto emit_nav_range = [&](size_t ci, const TupleWinCall& call,
                                OutBuffer& ob, size_t col_off, size_t base,
                                size_t part_end, size_t lo,
                                size_t hi) -> Status {
        const bool is_lag = call.kind == TupleWinKind::kLag;
        constexpr size_t kNavChunk = 4096;
        std::array<uint64_t, kNavChunk / 64U> chunk_nulls;
        if (call.out_type == ValueType::kNumeric &&
            call.out_dec_layout != DecimalLayout::kDec64) {
          auto emit_nav_wide = [&]<typename T>(T* dst, const T& def_val,
                                               const T& zero_val) -> Status {
            for (size_t c = lo; c < hi; c += kNavChunk) {
              RETURN_IF_FAIL(ctx->CheckCancelled());
              const size_t c_end = std::min(c + kNavChunk, hi);
              const size_t len = c_end - c;
              for (size_t wb = 0; wb < len; wb += 64U) {
                const size_t wlen = std::min<size_t>(64U, len - wb);
                uint64_t w = 0;
                for (size_t b = 0; b < wlen; ++b) {
                  const size_t i = c + wb + b;
                  const bool in_def = is_lag
                                          ? (i - base < call.nav_offset)
                                          : (part_end - i <= call.nav_offset);
                  bool nl = false;
                  T val = zero_val;
                  if (in_def) {
                    nl = call.default_null;
                    if (!nl) val = def_val;
                  } else {
                    const size_t si =
                        is_lag ? (i - call.nav_offset) : (i + call.nav_offset);
                    const uint8_t* rp = row_ptrs[order[si]];
                    nl = ooc::TupleRowLayout::IsNullBit(rp, call.arg_col);
                    if (!nl) std::memcpy(&val, rp + col_off, sizeof(T));
                  }
                  dst[order[i]] = val;
                  if (nl) w |= (uint64_t{1} << b);
                }
                chunk_nulls[wb >> 6U] = w;
              }
              set_chunk_nulls(ci, c, len, chunk_nulls.data());
            }
            return Status::kSuccess;
          };
          if (call.out_dec_layout == DecimalLayout::kDec128) {
            const Decimal128Bits def_b =
                Decimal128Bits::FromNumeric(call.default_num);
            return emit_nav_wide(ob.decs128.data(), def_b, Decimal128Bits{});
          }
          return emit_nav_wide(ob.nums.data(), call.default_num,
                               Numeric128::Zero(0));
        }
        const bool is_dbl = call.out_type == ValueType::kDouble;
        auto* out_bits = is_dbl ? reinterpret_cast<uint64_t*>(ob.dbls.data())
                                : reinterpret_cast<uint64_t*>(ob.ints.data());
        const uint64_t def_bits =
            call.default_null
                ? uint64_t{0}
                : (is_dbl ? std::bit_cast<uint64_t>(call.default_dbl)
                          : static_cast<uint64_t>(call.default_int));
        for (size_t c = lo; c < hi; c += kNavChunk) {
          RETURN_IF_FAIL(ctx->CheckCancelled());
          const size_t c_end = std::min(c + kNavChunk, hi);
          if (win_jit) {
            win_jit->EvalNav(row_ptrs.data(), order.data(), col_off,
                             call.arg_col, base, part_end, c, c_end,
                             call.nav_offset, is_lag, def_bits,
                             call.default_null, out_bits, chunk_nulls.data());
          } else {
            const size_t len = c_end - c;
            for (size_t wb = 0; wb < len; wb += 64U) {
              const size_t wlen = std::min<size_t>(64U, len - wb);
              uint64_t w = 0;
              for (size_t b = 0; b < wlen; ++b) {
                const size_t i = c + wb + b;
                const bool in_def = is_lag ? (i - base < call.nav_offset)
                                           : (part_end - i <= call.nav_offset);
                uint64_t bits = 0;
                bool nl = false;
                if (in_def) {
                  nl = call.default_null;
                  bits = nl ? 0ULL : def_bits;
                } else {
                  const size_t si =
                      is_lag ? (i - call.nav_offset) : (i + call.nav_offset);
                  const uint8_t* rp = row_ptrs[order[si]];
                  nl = ooc::TupleRowLayout::IsNullBit(rp, call.arg_col);
                  if (!nl) std::memcpy(&bits, rp + col_off, sizeof(bits));
                }
                out_bits[order[i]] = bits;
                if (nl) w |= (uint64_t{1} << b);
              }
              chunk_nulls[wb >> 6U] = w;
            }
          }
          set_chunk_nulls(ci, c, c_end - c, chunk_nulls.data());
        }
        return Status::kSuccess;
      };
      auto clamp_bound = [](size_t idx, int64_t delta, size_t limit,
                            int64_t extra_hi) noexcept -> size_t {
        const platform::Int128 v =
            static_cast<platform::Int128>(idx) + delta + extra_hi;
        if (v <= 0) {
          return 0;
        }
        if (v >= static_cast<platform::Int128>(limit)) {
          return limit;
        }
        return static_cast<size_t>(v);
      };
      auto piece_row_count = [](size_t lo, size_t hi, size_t first,
                                size_t after, size_t row,
                                WindowFrameExclusion excl) noexcept -> int64_t {
        const auto pieces = relational_detail::WindowFramePieces(
            lo, hi, first, after, row, excl);
        int64_t total = 0;
        for (const auto& [pb, pe] : pieces) {
          if (pb < pe) {
            total += static_cast<int64_t>(pe - pb);
          }
        }
        return total;
      };
      auto copy_agg = [](TupleCallAgg* dst, const TupleCallAgg& src) -> Status {
        try {
          *dst = src;
        } catch (const std::bad_alloc&) {
          return Status::kMemoryLimitExceeded;
        }
        return Status::kSuccess;
      };
      auto is_ordinal_call = [](const TupleWinCall& c) noexcept {
        return c.kind == TupleWinKind::kRowNumber ||
               c.kind == TupleWinKind::kRank ||
               c.kind == TupleWinKind::kDenseRank ||
               c.kind == TupleWinKind::kLag || c.kind == TupleWinKind::kLead ||
               (c.kind == TupleWinKind::kCountStar &&
                c.exclusion == WindowFrameExclusion::kNone &&
                c.frame != TupleFrameKind::kRowsBounded &&
                c.frame != TupleFrameKind::kGroupsBounded);
      };
      auto is_jit_ext_kind = [](TupleWinKind kind) noexcept {
        return kind == TupleWinKind::kMinInt || kind == TupleWinKind::kMaxInt ||
               kind == TupleWinKind::kMinDec64 ||
               kind == TupleWinKind::kMaxDec64 ||
               kind == TupleWinKind::kMinDouble ||
               kind == TupleWinKind::kMaxDouble;
      };
      auto to_jit_ext_kind = [](TupleWinKind kind) noexcept {
        return (kind == TupleWinKind::kMinInt ||
                kind == TupleWinKind::kMinDec64)
                   ? WindowExtremumKind::kMinInt
               : (kind == TupleWinKind::kMaxInt ||
                  kind == TupleWinKind::kMaxDec64)
                   ? WindowExtremumKind::kMaxInt
               : kind == TupleWinKind::kMinDouble
                   ? WindowExtremumKind::kMinDouble
                   : WindowExtremumKind::kMaxDouble;
      };
      struct Range {
        uint64_t count{0};
        StatusOr<bool> result{false};
        size_t first{}, last{}, starts{};
        size_t preceding_start{}, following_start{}, preceding_groups{};
      };
      // With multiple partitions the range owning the first row owns the whole
      // partition. With one splittable partition every range owns just its
      // rows.
      auto evaluate = [&](size_t p_start, size_t end,
                          Range& range) -> StatusOr<bool> {
        QueryMemoryGrant::LocalBatchCache worker_scratch(&ctx->grant, 0);
        while (!single && p_start && p_start < end && !is_part_start(p_start)) {
          if ((p_start & 4095U) == 0) RETURN_IF_FAIL(ctx->CheckCancelled());
          ++p_start;
        }
        std::vector<bool> call_hoisted(calls.size(), false);
        if (!single && !part_boundary.empty() && p_start < end) {
          size_t range_end = end;
          while (range_end < n && !is_part_start(range_end)) {
            if ((range_end & 4095U) == 0) RETURN_IF_FAIL(ctx->CheckCancelled());
            ++range_end;
          }
          // Hoist multi-partition ranking (`ROW_NUMBER`/`RANK`/`DENSE_RANK`)
          // and `kWholePartition` JIT scans out of the per-partition loop so
          // thousands of small partitions run in O(rows / chunk) calls instead
          // of O(parts).
          constexpr size_t kSweepChunk = 4096;
          const uint64_t* part_bm = part_boundary.data();
          std::vector<uint64_t> sweep_vals;
          std::vector<uint64_t> sweep_nulls;
          size_t sweep_bytes = 0;
          const ScopeExit release_sweep([&]() noexcept {
            if (sweep_bytes > 0) worker_scratch.Release(sweep_bytes);
          });
          auto ensure_sweep_buf = [&](size_t len) -> bool {
            const size_t nw = (len + 63U) / 64U;
            const size_t need = (len + nw) * sizeof(uint64_t);
            if (sweep_bytes >= need) return true;
            if (sweep_bytes > 0) {
              worker_scratch.Release(sweep_bytes);
              sweep_bytes = 0;
            }
            if (need > extra_budget_per_worker ||
                !worker_scratch.Reserve(need)) {
              return false;
            }
            const Status st = RunAllocSafe(
                [&]() {
                  sweep_vals.resize(len);
                  sweep_nulls.resize(nw);
                },
                "window multi-partition sweep buffer allocation failed",
                SC::kMemoryLimitExceeded);
            if (!st.ok()) {
              worker_scratch.Release(need);
              return false;
            }
            sweep_bytes = need;
            return true;
          };
          for (size_t ci = 0; ci < calls.size(); ++ci) {
            const TupleWinCall& call = calls[ci];
            OutBuffer& ob = out_bufs[call.output_idx];
            if (call.kind == TupleWinKind::kRowNumber ||
                ((call.kind == TupleWinKind::kRank ||
                  call.kind == TupleWinKind::kDenseRank) &&
                 (!has_order_keys || !peer_boundary.empty()))) {
              const WindowRankMode rmode = call.kind == TupleWinKind::kRowNumber
                                               ? WindowRankMode::kRowNumber
                                           : call.kind == TupleWinKind::kRank
                                               ? WindowRankMode::kRank
                                               : WindowRankMode::kDenseRank;
              const uint64_t* pmask =
                  (call.kind == TupleWinKind::kRowNumber || !has_order_keys)
                      ? nullptr
                      : peer_boundary.data();
              WindowRankState rstate{.base = static_cast<uint64_t>(p_start),
                                     .head = static_cast<uint64_t>(p_start),
                                     .dense = 1,
                                     .whole_val = 0};
              for (size_t c = p_start; c < range_end; c += kSweepChunk) {
                RETURN_IF_FAIL(ctx->CheckCancelled());
                const size_t c_end = std::min(c + kSweepChunk, range_end);
                if (win_jit) {
                  win_jit->EvalRank(
                      rmode, order.data(), part_bm, pmask, c, c_end,
                      /*first_preinit=*/false, &rstate, ob.ints.data());
                } else {
                  uint64_t rb = rstate.base;
                  uint64_t rh = rstate.head;
                  uint64_t rd = rstate.dense;
                  for (size_t i = c; i < c_end; ++i) {
                    if (bm_get(part_bm, i)) {
                      rb = i;
                      rh = i;
                      rd = 1;
                    } else if (pmask != nullptr && bm_get(pmask, i)) {
                      rh = i;
                      ++rd;
                    }
                    const uint64_t v =
                        rmode == WindowRankMode::kRowNumber ? (i - rb + 1U)
                        : rmode == WindowRankMode::kRank    ? (rh - rb + 1U)
                                                            : rd;
                    ob.ints[order[i]] = static_cast<int64_t>(v);
                  }
                  rstate.base = rb;
                  rstate.head = rh;
                  rstate.dense = rd;
                }
              }
              call_hoisted[ci] = true;
              continue;
            }
            const bool is_dbl_win = call.kind == TupleWinKind::kSumDouble ||
                                    call.kind == TupleWinKind::kAvgDouble;
            const bool is_ext_win = is_jit_ext_kind(call.kind);
            const bool whole_no_excl =
                call.exclusion == WindowFrameExclusion::kNone &&
                (call.frame == TupleFrameKind::kWholePartition ||
                 (call.frame == TupleFrameKind::kRangeUnboundedToCurrent &&
                  !has_order_keys));
            if (win_jit && (is_dbl_win || is_ext_win) && whole_no_excl) {
              const size_t col_off = call.arg_col < in_layout.ColumnCount()
                                         ? in_layout.OffsetAt(call.arg_col)
                                         : 0;
              const bool is_dbl_out = call.out_type == ValueType::kDouble;
              auto* out_bits =
                  is_dbl_out ? reinterpret_cast<uint64_t*>(ob.dbls.data())
                             : reinterpret_cast<uint64_t*>(ob.ints.data());
              const WindowExtremumKind ek = to_jit_ext_kind(call.kind);
              std::array<uint64_t, kSweepChunk / 64U> cnull_out;
              bool ok_j = true;
              bool oom_j = false;
              size_t c_lo = p_start;
              while (c_lo < range_end && ok_j) {
                RETURN_IF_FAIL(ctx->CheckCancelled());
                size_t c_hi = std::min(c_lo + kSweepChunk, range_end);
                if (c_hi < range_end) {
                  while (c_hi > c_lo && !is_part_start(c_hi)) --c_hi;
                  if (c_hi == c_lo) {
                    // Partition exceeds `kSweepChunk`; fall back to
                    // per-partition.
                    ok_j = false;
                    break;
                  }
                }
                const size_t cm = c_hi - c_lo;
                if (!ensure_sweep_buf(cm)) {
                  ok_j = false;
                  break;
                }
                bool any_null = false;
                for (size_t wb = 0; wb < cm; wb += 64U) {
                  const size_t wlen = std::min<size_t>(64U, cm - wb);
                  uint64_t nw = 0;
                  for (size_t b = 0; b < wlen; ++b) {
                    const uint8_t* rp = row_ptrs[order[c_lo + wb + b]];
                    if (ooc::TupleRowLayout::IsNullBit(rp, call.arg_col)) {
                      nw |= (uint64_t{1} << b);
                      sweep_vals[wb + b] = 0;
                    } else {
                      uint64_t v = 0;
                      std::memcpy(&v, rp + col_off, sizeof(v));
                      sweep_vals[wb + b] = v;
                    }
                  }
                  sweep_nulls[wb >> 6U] = nw;
                  any_null |= (nw != 0ULL);
                }
                const uint64_t* cnulls =
                    any_null ? sweep_nulls.data() : nullptr;
                WindowDoubleState dst;
                WindowDabaState est;
                ok_j =
                    is_dbl_win
                        ? win_jit->EvalDoubleScan(
                              WindowFrameMode::kWholePartition,
                              call.kind == TupleWinKind::kAvgDouble,
                              sweep_vals.data(), cnulls, order.data() + c_lo,
                              part_bm, c_lo, cm, 0, 0, 0, cm, nullptr, nullptr,
                              &dst, out_bits, cnull_out.data(), &oom_j)
                        : win_jit->EvalDabaExtremum(
                              ek, WindowFrameMode::kWholePartition,
                              sweep_vals.data(), cnulls, order.data() + c_lo,
                              part_bm, c_lo, cm, 0, 0, 0, cm, nullptr, nullptr,
                              &est, out_bits, cnull_out.data());
                if (!ok_j) break;
                set_chunk_nulls(ci, c_lo, cm, cnull_out.data());
                c_lo = c_hi;
              }
              if (oom_j) return Status::kMemoryLimitExceeded;
              if (ok_j) {
                call_hoisted[ci] = true;
              } else {
                clear_null_range(ci, p_start, range_end);
              }
            }
          }
          if (std::ranges::all_of(call_hoisted, std::identity{})) {
            uint64_t pc = 0;
            size_t idx = p_start;
            while (idx < range_end && (idx & 63U) != 0U) {
              pc += bm_get(part_bm, idx) ? 1U : 0U;
              ++idx;
            }
            while (idx + 64U <= range_end) {
              pc += static_cast<uint64_t>(std::popcount(part_bm[idx >> 6U]));
              idx += 64U;
            }
            while (idx < range_end) {
              pc += bm_get(part_bm, idx) ? 1U : 0U;
              ++idx;
            }
            range.count += pc;
            return true;
          }
        }
        while (p_start < end) {
          if ((range.count & 63U) == 0) {
            RETURN_IF_FAIL(ctx->CheckCancelled());
          }
          const size_t base = single ? 0 : p_start;
          size_t p_end = single ? end : p_start + 1;
          while (!single && p_end < n && !is_part_start(p_end)) {
            if ((p_end & 4095U) == 0) RETURN_IF_FAIL(ctx->CheckCancelled());
            ++p_end;
          }
          if (p_start == base) ++range.count;
          const size_t pm = p_end - p_start;
          const size_t p_words = (pm + 63U) / 64U;
          size_t part_col_idx = SIZE_MAX;
          bool part_col_has_vals = false;
          bool part_col_has_null = false;
          size_t part_col_bytes = 0;
          std::vector<uint64_t> part_col_vals;
          std::vector<uint64_t> part_col_nulls;
          const ScopeExit release_part_col([&]() noexcept {
            if (part_col_bytes > 0) worker_scratch.Release(part_col_bytes);
          });
          auto ensure_part_col = [&](size_t arg_col, size_t col_off,
                                     bool need_vals) -> bool {
            if (part_col_idx == arg_col && (!need_vals || part_col_has_vals)) {
              return true;
            }
            const size_t need_b =
                (need_vals ? pm * sizeof(uint64_t) : size_t{0}) +
                p_words * sizeof(uint64_t);
            if (part_col_bytes > 0) {
              worker_scratch.Release(part_col_bytes);
              part_col_bytes = 0;
              part_col_idx = SIZE_MAX;
              part_col_has_vals = false;
            }
            if (need_b > extra_budget_per_worker ||
                !worker_scratch.Reserve(need_b)) {
              return false;
            }
            const Status st = RunAllocSafe(
                [&]() {
                  if (need_vals) part_col_vals.resize(pm);
                  part_col_nulls.resize(p_words);
                },
                "window columnar extract allocation failed",
                SC::kMemoryLimitExceeded);
            if (!st.ok()) {
              worker_scratch.Release(need_b);
              return false;
            }
            part_col_bytes = need_b;
            bool any_null = false;
            for (size_t wb = 0; wb < pm; wb += 64U) {
              const size_t wlen = std::min<size_t>(64U, pm - wb);
              uint64_t nw = 0;
              for (size_t b = 0; b < wlen; ++b) {
                const uint8_t* rp = row_ptrs[order[p_start + wb + b]];
                if (ooc::TupleRowLayout::IsNullBit(rp, arg_col)) {
                  nw |= (uint64_t{1} << b);
                  if (need_vals) part_col_vals[wb + b] = 0;
                } else if (need_vals) {
                  uint64_t v = 0;
                  std::memcpy(&v, rp + col_off, sizeof(v));
                  part_col_vals[wb + b] = v;
                }
              }
              part_col_nulls[wb >> 6U] = nw;
              any_null |= (nw != 0ULL);
            }
            part_col_idx = arg_col;
            part_col_has_vals = need_vals;
            part_col_has_null = any_null;
            return true;
          };
          auto eval_rank_cpp = [&](WindowRankMode rmode, const uint64_t* pmask,
                                   size_t lo, size_t hi, bool first_pre,
                                   WindowRankState* rs, int64_t* dst) noexcept {
            uint64_t rb = rs->base;
            uint64_t rh = rs->head;
            uint64_t rd = rs->dense;
            for (size_t i = lo; i < hi; ++i) {
              if (!(first_pre && i == lo) && pmask != nullptr &&
                  bm_get(pmask, i)) {
                rh = i;
                ++rd;
              }
              const uint64_t v =
                  rmode == WindowRankMode::kRowNumber   ? (i - rb + 1U)
                  : rmode == WindowRankMode::kRank      ? (rh - rb + 1U)
                  : rmode == WindowRankMode::kDenseRank ? rd
                                                        : rs->whole_val;
              dst[order[i]] = static_cast<int64_t>(v);
            }
            rs->base = rb;
            rs->head = rh;
            rs->dense = rd;
          };

          for (size_t ci = 0; ci < calls.size(); ++ci) {
            if (call_hoisted[ci]) continue;
            const TupleWinCall& call = calls[ci];
            OutBuffer& ob = out_bufs[call.output_idx];
            // Argument-free calls can operate on a zero-column input.
            const size_t col_off = call.arg_col < in_layout.ColumnCount()
                                       ? in_layout.OffsetAt(call.arg_col)
                                       : 0;
            if (call.kind == TupleWinKind::kLag ||
                call.kind == TupleWinKind::kLead) {
              RETURN_IF_FAIL(emit_nav_range(ci, call, ob, col_off, base,
                                            single ? n : p_end, p_start,
                                            p_end));
              continue;
            }
            if (call.kind == TupleWinKind::kRowNumber ||
                (call.kind == TupleWinKind::kCountStar &&
                 call.exclusion == WindowFrameExclusion::kNone &&
                 call.frame != TupleFrameKind::kRowsBounded &&
                 call.frame != TupleFrameKind::kGroupsBounded &&
                 call.frame != TupleFrameKind::kRangeUnboundedToCurrent)) {
              const bool whole = call.frame == TupleFrameKind::kWholePartition;
              const WindowRankMode rmode = whole
                                               ? WindowRankMode::kWholeCountStar
                                               : WindowRankMode::kRowNumber;
              WindowRankState rstate{.base = static_cast<uint64_t>(base),
                                     .head = static_cast<uint64_t>(base),
                                     .dense = 1,
                                     .whole_val = static_cast<uint64_t>(
                                         (single ? n : p_end) - base)};
              constexpr size_t kRankChunk = 4096;
              for (size_t c = p_start; c < p_end; c += kRankChunk) {
                RETURN_IF_FAIL(ctx->CheckCancelled());
                const size_t c_end = std::min(c + kRankChunk, p_end);
                if (win_jit) {
                  win_jit->EvalRank(
                      rmode, order.data(), nullptr, nullptr, c, c_end,
                      /*first_preinit=*/false, &rstate, ob.ints.data());
                } else {
                  eval_rank_cpp(rmode, nullptr, c, c_end, false, &rstate,
                                ob.ints.data());
                }
              }
              continue;
            }
            if ((call.kind == TupleWinKind::kRank ||
                 call.kind == TupleWinKind::kDenseRank) &&
                (!has_order_keys || !peer_boundary.empty())) {
              const bool continuation =
                  single && p_start > 0 && !is_peer_start(p_start);
              WindowRankState rstate{
                  .base = static_cast<uint64_t>(base),
                  .head = static_cast<uint64_t>(
                      continuation ? range.preceding_start : p_start),
                  .dense = static_cast<uint64_t>(
                      range.preceding_groups +
                      (continuation ? size_t{0} : size_t{1})),
                  .whole_val = 0};
              const WindowRankMode rmode = call.kind == TupleWinKind::kRank
                                               ? WindowRankMode::kRank
                                               : WindowRankMode::kDenseRank;
              const uint64_t* pmask =
                  !has_order_keys ? nullptr : peer_boundary.data();
              constexpr size_t kRankChunk = 4096;
              for (size_t c = p_start; c < p_end; c += kRankChunk) {
                RETURN_IF_FAIL(ctx->CheckCancelled());
                const size_t c_end = std::min(c + kRankChunk, p_end);
                const bool first_pre = (c == p_start);
                if (win_jit) {
                  win_jit->EvalRank(rmode, order.data(), nullptr, pmask, c,
                                    c_end, first_pre, &rstate, ob.ints.data());
                } else {
                  eval_rank_cpp(rmode, pmask, c, c_end, first_pre, &rstate,
                                ob.ints.data());
                }
              }
              continue;
            }
            if (call.kind == TupleWinKind::kRank ||
                call.kind == TupleWinKind::kDenseRank ||
                (call.kind == TupleWinKind::kCountStar &&
                 call.exclusion == WindowFrameExclusion::kNone &&
                 call.frame == TupleFrameKind::kRangeUnboundedToCurrent)) {
              size_t dense = range.preceding_groups;
              size_t pos = p_start;
              while (pos < p_end) {
                const bool continuation =
                    single && pos == p_start && pos && !is_peer_start(pos);
                if (!continuation) ++dense;
                const size_t head = continuation ? range.preceding_start : pos;
                size_t peer_end = pos + 1;
                while (peer_end < p_end && !is_peer_start(peer_end)) {
                  if ((peer_end & 4095U) == 0)
                    RETURN_IF_FAIL(ctx->CheckCancelled());
                  ++peer_end;
                }
                const size_t tail = single && peer_end == p_end && p_end < n
                                        ? range.following_start
                                        : peer_end;
                const size_t value =
                    call.kind == TupleWinKind::kRank        ? head - base + 1
                    : call.kind == TupleWinKind::kDenseRank ? dense
                                                            : tail - base;
                for (size_t j = pos; j < peer_end; ++j) {
                  if ((j & 4095U) == 0) RETURN_IF_FAIL(ctx->CheckCancelled());
                  ob.ints[order[j]] = static_cast<int64_t>(value);
                }
                pos = peer_end;
              }
              continue;
            }

            const size_t m = p_end - p_start;
            // Fast O(1)-RAM kCountStar for bounded ROWS/GROUPS and EXCLUDE
            // frames.
            if (call.kind == TupleWinKind::kCountStar) {
              auto step_group_end = [&](size_t idx) -> StatusOr<size_t> {
                size_t end_rel = idx + 1;
                while (end_rel < m && !is_peer_start(p_start + end_rel)) {
                  if ((end_rel & 4095U) == 0) {
                    RETURN_IF_FAIL(ctx->CheckCancelled());
                  }
                  ++end_rel;
                }
                return end_rel;
              };
              if (call.frame == TupleFrameKind::kGroupsBounded) {
                size_t peer_lo = 0;
                size_t lo_idx = 0;
                size_t hi_idx = 0;
                size_t lo_g = 0;
                size_t hi_g = 0;
                size_t g = 0;
                while (peer_lo < m) {
                  ASSIGN_OR_RETURN(size_t, peer_hi, step_group_end(peer_lo));
                  if (call.start_unbounded_prec) {
                    lo_idx = 0;
                  } else {
                    const platform::Int128 target_lo =
                        static_cast<platform::Int128>(g) + call.start_delta;
                    while (lo_idx < m &&
                           static_cast<platform::Int128>(lo_g) < target_lo) {
                      ASSIGN_OR_RETURN(size_t, next_lo, step_group_end(lo_idx));
                      lo_idx = next_lo;
                      ++lo_g;
                    }
                  }
                  if (call.end_unbounded_foll) {
                    hi_idx = m;
                  } else {
                    const platform::Int128 target_hi =
                        static_cast<platform::Int128>(g) + call.end_delta + 1;
                    while (hi_idx < m &&
                           static_cast<platform::Int128>(hi_g) < target_hi) {
                      ASSIGN_OR_RETURN(size_t, next_hi, step_group_end(hi_idx));
                      hi_idx = next_hi;
                      ++hi_g;
                    }
                  }
                  const size_t lo = lo_idx < hi_idx ? lo_idx : 0;
                  const size_t hi = lo_idx < hi_idx ? hi_idx : 0;
                  for (size_t rel = peer_lo; rel < peer_hi; ++rel) {
                    if ((rel & 4095U) == 0)
                      RETURN_IF_FAIL(ctx->CheckCancelled());
                    const size_t first =
                        call.exclusion == WindowFrameExclusion::kCurrentRow
                            ? rel
                            : peer_lo;
                    const size_t after =
                        call.exclusion == WindowFrameExclusion::kCurrentRow
                            ? rel + 1
                            : peer_hi;
                    ob.ints[order[p_start + rel]] = piece_row_count(
                        lo, hi, first, after, rel, call.exclusion);
                  }
                  peer_lo = peer_hi;
                  ++g;
                }
              } else {
                size_t peer_lo = 0;
                size_t peer_hi = 0;
                for (size_t rel = 0; rel < m; ++rel) {
                  if ((rel & 4095U) == 0) RETURN_IF_FAIL(ctx->CheckCancelled());
                  if (rel >= peer_hi) {
                    peer_lo = rel;
                    ASSIGN_OR_RETURN(size_t, next_hi, step_group_end(rel));
                    peer_hi = next_hi;
                  }
                  size_t lo = 0;
                  size_t hi = m;
                  if (call.frame == TupleFrameKind::kRowsUnboundedToCurrent) {
                    hi = rel + 1;
                  } else if (call.frame ==
                             TupleFrameKind::kRangeUnboundedToCurrent) {
                    hi = peer_hi;
                  } else if (call.frame == TupleFrameKind::kRowsBounded) {
                    lo = call.start_unbounded_prec
                             ? 0
                             : clamp_bound(rel, call.start_delta, m, 0);
                    hi = call.end_unbounded_foll
                             ? m
                             : clamp_bound(rel, call.end_delta, m, 1);
                    if (lo > hi) {
                      lo = hi = 0;
                    }
                  }
                  const size_t first =
                      call.exclusion == WindowFrameExclusion::kCurrentRow
                          ? rel
                          : peer_lo;
                  const size_t after =
                      call.exclusion == WindowFrameExclusion::kCurrentRow
                          ? rel + 1
                          : peer_hi;
                  ob.ints[order[p_start + rel]] = piece_row_count(
                      lo, hi, first, after, rel, call.exclusion);
                }
              }
              continue;
            }

            // K6: Flat binary segment tree for EXCLUDE or GROUPS frames so
            // non-invertible monoids (MIN/MAX/ExactF64Sum) never fall back to
            // Row.
            if (call.exclusion != WindowFrameExclusion::kNone ||
                call.frame == TupleFrameKind::kGroupsBounded) {
              if (m > (SIZE_MAX / 2) / sizeof(TupleCallAgg)) {
                return false;
              }
              const size_t tree_base = std::bit_ceil(m);
              const size_t slot_wide_bytes =
                  (call.kind == TupleWinKind::kSumDouble ||
                   call.kind == TupleWinKind::kAvgDouble)
                      ? kExactSumWideHeadroomBytes
                      : size_t{0};
              const size_t slot_budget = sizeof(TupleCallAgg) + slot_wide_bytes;
              if (tree_base > (SIZE_MAX / 2) / slot_budget) {
                return false;
              }
              const size_t seg_bytes = 2 * tree_base * sizeof(TupleCallAgg);
              const size_t seg_budget_bytes = 2 * tree_base * slot_budget;
              const bool need_groups =
                  call.frame == TupleFrameKind::kGroupsBounded;
              if (need_groups && m >= SIZE_MAX / sizeof(size_t)) {
                return false;
              }
              const size_t g_bytes = need_groups ? (m + 1) * sizeof(size_t) : 0;
              if (g_bytes > SIZE_MAX - seg_budget_bytes ||
                  seg_budget_bytes + g_bytes > extra_budget_per_worker ||
                  !worker_scratch.Reserve(seg_bytes + g_bytes)) {
                return false;
              }
              const ScopeExit release_seg([&]() noexcept {
                worker_scratch.Release(seg_bytes + g_bytes);
              });
              auto fallback_if_oom = [](const Status& st) -> StatusOr<bool> {
                return st.GetCode() == SC::kMemoryLimitExceeded
                           ? StatusOr<bool>(false)
                           : StatusOr<bool>(st);
              };
              std::vector<size_t> g_starts;
              if (need_groups) {
                if (const Status st =
                        RunAllocSafe([&]() { g_starts.reserve(m + 1); },
                                     "window groups boundary allocation failed",
                                     SC::kMemoryLimitExceeded);
                    !st.ok()) {
                  return fallback_if_oom(st);
                }
                g_starts.push_back(0);
                for (size_t rel = 1; rel < m; ++rel) {
                  if ((rel & 4095U) == 0) RETURN_IF_FAIL(ctx->CheckCancelled());
                  if (is_peer_start(p_start + rel)) {
                    g_starts.push_back(rel);
                  }
                }
                g_starts.push_back(m);
              }
              std::vector<TupleCallAgg> tree;
              if (const Status st =
                      RunAllocSafe([&]() { tree.resize(2 * tree_base); },
                                   "window segment tree allocation failed",
                                   SC::kMemoryLimitExceeded);
                  !st.ok()) {
                return fallback_if_oom(st);
              }
              for (size_t rel = 0; rel < m; ++rel) {
                if ((rel & 4095U) == 0) RETURN_IF_FAIL(ctx->CheckCancelled());
                const auto ok_or = step_agg(call, col_off, p_start + rel,
                                            &tree[tree_base + rel]);
                if (!ok_or.HasValue()) {
                  return fallback_if_oom(ok_or.GetStatus());
                }
                if (!ok_or.Value()) {
                  return false;
                }
              }
              for (size_t idx = tree_base - 1; idx >= 1; --idx) {
                if ((idx & 4095U) == 0) RETURN_IF_FAIL(ctx->CheckCancelled());
                if (const Status st = copy_agg(&tree[idx], tree[2 * idx]);
                    !st.ok()) {
                  return fallback_if_oom(st);
                }
                if (const Status st =
                        merge_agg(call.kind, &tree[idx], tree[2 * idx + 1]);
                    !st.ok()) {
                  return fallback_if_oom(st);
                }
              }
              const bool commutative_dbl =
                  call.kind == TupleWinKind::kSumDouble ||
                  call.kind == TupleWinKind::kAvgDouble;
              auto query_seg = [&](size_t l,
                                   size_t r) -> StatusOr<TupleCallAgg> {
                l += tree_base;
                r += tree_base;
                TupleCallAgg left_acc;
                TupleCallAgg right_acc;
                bool has_left = false;
                bool has_right = false;
                while (l < r) {
                  if (l & 1U) {
                    if (!has_left) {
                      RETURN_IF_FAIL(copy_agg(&left_acc, tree[l]));
                      has_left = true;
                    } else {
                      RETURN_IF_FAIL(merge_agg(call.kind, &left_acc, tree[l]));
                    }
                    ++l;
                  }
                  if (r & 1U) {
                    --r;
                    if (!has_right) {
                      RETURN_IF_FAIL(copy_agg(&right_acc, tree[r]));
                      has_right = true;
                    } else if (commutative_dbl) {
                      RETURN_IF_FAIL(merge_agg(call.kind, &right_acc, tree[r]));
                    } else {
                      TupleCallAgg combined;
                      RETURN_IF_FAIL(copy_agg(&combined, tree[r]));
                      RETURN_IF_FAIL(
                          merge_agg(call.kind, &combined, right_acc));
                      right_acc = std::move(combined);
                    }
                  }
                  l >>= 1U;
                  r >>= 1U;
                }
                if (!has_left) {
                  return right_acc;
                }
                if (!has_right) {
                  return left_acc;
                }
                RETURN_IF_FAIL(merge_agg(call.kind, &left_acc, right_acc));
                return left_acc;
              };
              auto eval_pieces = [&](size_t lo, size_t hi, size_t first,
                                     size_t after, size_t rel, size_t out_lo,
                                     size_t out_hi) -> StatusOr<bool> {
                const auto pieces = relational_detail::WindowFramePieces(
                    lo, hi, first, after, rel, call.exclusion);
                TupleCallAgg acc;
                bool has_acc = false;
                // Visit pieces in left-to-right order so -0.0/+0.0 ties match.
                const std::array<size_t, 3> order_idx{0, 2, 1};
                for (size_t pi : order_idx) {
                  const auto [pb, pe] = pieces[pi];
                  if (pb >= pe) {
                    continue;
                  }
                  auto seg_acc_or = query_seg(pb, pe);
                  if (!seg_acc_or.HasValue()) {
                    return fallback_if_oom(seg_acc_or.GetStatus());
                  }
                  if (!has_acc) {
                    acc = seg_acc_or.MoveValue();
                    has_acc = true;
                  } else if (const Status st =
                                 merge_agg(call.kind, &acc, seg_acc_or.Value());
                             !st.ok()) {
                    return fallback_if_oom(st);
                  }
                }
                return emit_agg(ci, call, ob, acc, out_lo, out_hi);
              };

              if (call.frame == TupleFrameKind::kGroupsBounded) {
                const size_t ng = g_starts.size() - 1;
                const bool peer_uniform =
                    call.exclusion == WindowFrameExclusion::kNone ||
                    call.exclusion == WindowFrameExclusion::kGroup;
                for (size_t g = 0; g < ng; ++g) {
                  if ((g & 4095U) == 0) RETURN_IF_FAIL(ctx->CheckCancelled());
                  const size_t peer_lo = g_starts[g];
                  const size_t peer_hi = g_starts[g + 1];
                  const size_t g_lo =
                      call.start_unbounded_prec
                          ? 0
                          : clamp_bound(g, call.start_delta, ng, 0);
                  const size_t g_hi =
                      call.end_unbounded_foll
                          ? ng
                          : clamp_bound(g, call.end_delta, ng, 1);
                  const size_t lo = g_lo < g_hi ? g_starts[g_lo] : 0;
                  const size_t hi = g_lo < g_hi ? g_starts[g_hi] : 0;
                  if (peer_uniform) {
                    ASSIGN_OR_RETURN(
                        bool, ok,
                        eval_pieces(lo, hi, peer_lo, peer_hi, peer_lo,
                                    p_start + peer_lo, p_start + peer_hi));
                    if (!ok) {
                      return false;
                    }
                  } else {
                    for (size_t rel = peer_lo; rel < peer_hi; ++rel) {
                      if ((rel & 4095U) == 0)
                        RETURN_IF_FAIL(ctx->CheckCancelled());
                      const size_t first =
                          call.exclusion == WindowFrameExclusion::kCurrentRow
                              ? rel
                              : peer_lo;
                      const size_t after =
                          call.exclusion == WindowFrameExclusion::kCurrentRow
                              ? rel + 1
                              : peer_hi;
                      ASSIGN_OR_RETURN(
                          bool, ok,
                          eval_pieces(lo, hi, first, after, rel, p_start + rel,
                                      p_start + rel + 1));
                      if (!ok) {
                        return false;
                      }
                    }
                  }
                }
              } else {
                size_t peer_lo = 0;
                size_t peer_hi = 0;
                for (size_t rel = 0; rel < m; ++rel) {
                  if ((rel & 4095U) == 0) RETURN_IF_FAIL(ctx->CheckCancelled());
                  if (rel >= peer_hi) {
                    peer_lo = rel;
                    peer_hi = rel + 1;
                    while (peer_hi < m && !is_peer_start(p_start + peer_hi)) {
                      if ((peer_hi & 4095U) == 0) {
                        RETURN_IF_FAIL(ctx->CheckCancelled());
                      }
                      ++peer_hi;
                    }
                  }
                  size_t lo = 0;
                  size_t hi = m;
                  if (call.frame == TupleFrameKind::kRowsUnboundedToCurrent) {
                    hi = rel + 1;
                  } else if (call.frame ==
                             TupleFrameKind::kRangeUnboundedToCurrent) {
                    hi = peer_hi;
                  } else if (call.frame == TupleFrameKind::kRowsBounded) {
                    lo = call.start_unbounded_prec
                             ? 0
                             : clamp_bound(rel, call.start_delta, m, 0);
                    hi = call.end_unbounded_foll
                             ? m
                             : clamp_bound(rel, call.end_delta, m, 1);
                    if (lo > hi) {
                      lo = hi = 0;
                    }
                  }
                  const size_t first =
                      call.exclusion == WindowFrameExclusion::kCurrentRow
                          ? rel
                          : peer_lo;
                  const size_t after =
                      call.exclusion == WindowFrameExclusion::kCurrentRow
                          ? rel + 1
                          : peer_hi;
                  ASSIGN_OR_RETURN(
                      bool, ok,
                      eval_pieces(lo, hi, first, after, rel, p_start + rel,
                                  p_start + rel + 1));
                  if (!ok) {
                    return false;
                  }
                }
              }
              continue;
            }

            // K6: Bounded ROWS frame with exclusion == kNone:
            // prefix/suffix scan in O(1) RAM when one bound is unbounded, else
            // classic two-stack queue (amortized O(1) per row) over associative
            // monoids (zero subtraction -> safe for MIN/MAX and ExactF64Sum).
            if (call.frame == TupleFrameKind::kRowsBounded) {
              TupleCallAgg empty_acc;
              if (call.start_unbounded_prec) {
                TupleCallAgg acc;
                size_t win_hi = 0;
                for (size_t rel = 0; rel < m; ++rel) {
                  if ((rel & 4095U) == 0) RETURN_IF_FAIL(ctx->CheckCancelled());
                  const size_t hi = clamp_bound(rel, call.end_delta, m, 1);
                  while (win_hi < hi) {
                    ASSIGN_OR_RETURN(
                        bool, ok,
                        step_agg(call, col_off, p_start + win_hi, &acc));
                    if (!ok) {
                      return false;
                    }
                    ++win_hi;
                  }
                  if (!emit_agg(ci, call, ob, hi == 0 ? empty_acc : acc,
                                p_start + rel, p_start + rel + 1)) {
                    return false;
                  }
                }
              } else if (call.end_unbounded_foll) {
                TupleCallAgg acc;
                size_t win_lo = m;
                for (size_t rel = m; rel-- > 0;) {
                  if ((rel & 4095U) == 0) RETURN_IF_FAIL(ctx->CheckCancelled());
                  const size_t lo = clamp_bound(rel, call.start_delta, m, 0);
                  while (win_lo > lo) {
                    --win_lo;
                    ASSIGN_OR_RETURN(
                        bool, ok,
                        step_agg(call, col_off, p_start + win_lo, &acc,
                                 /*prefer_new=*/true));
                    if (!ok) {
                      return false;
                    }
                  }
                  if (!emit_agg(ci, call, ob, lo >= m ? empty_acc : acc,
                                p_start + rel, p_start + rel + 1)) {
                    return false;
                  }
                }
              } else if (call.start_delta > call.end_delta) {
                if (!emit_agg(ci, call, ob, empty_acc, p_start, p_end)) {
                  return false;
                }
              } else {
                // F5/K6: Fixed ROWS invertible aggregates (`COUNT(col)`,
                // `SUM(INT64)`, `AVG(INT64)`) use compiled O(1) circular-buffer
                // add/sub in exact i128 (with O(1)-RAM fallback when span > 64K
                // or tight budget). Non-invertible frames (`MIN`, `MAX`,
                // `ExactF64Sum`, `AVG(DOUBLE)`) stay on the DABA two-stack
                // queue.
                const bool invertible = call.kind == TupleWinKind::kCountCol ||
                                        call.kind == TupleWinKind::kSumInt ||
                                        call.kind == TupleWinKind::kAvgInt;
                bool handled_invertible = false;
                if (invertible) {
                  const WindowFixedRowsKind fkind =
                      call.kind == TupleWinKind::kCountCol
                          ? WindowFixedRowsKind::kCountCol
                          : (call.kind == TupleWinKind::kSumInt
                                 ? WindowFixedRowsKind::kSumInt
                                 : WindowFixedRowsKind::kAvgInt);
                  const bool need_vals =
                      fkind != WindowFixedRowsKind::kCountCol;
                  auto* out_bits =
                      call.kind == TupleWinKind::kAvgInt
                          ? reinterpret_cast<uint64_t*>(ob.dbls.data())
                          : reinterpret_cast<uint64_t*>(ob.ints.data());
                  constexpr size_t kRowsChunk = 4096;
                  WindowFixedRowsState fstate;
                  bool ok_inv = true;
                  bool ran_inv = false;
                  if (ensure_part_col(call.arg_col, col_off, need_vals)) {
                    ran_inv = true;
                    const uint64_t* cvals =
                        need_vals ? part_col_vals.data() : nullptr;
                    const uint64_t* cnulls =
                        part_col_has_null ? part_col_nulls.data() : nullptr;
                    std::array<uint64_t, kRowsChunk / 64U> chunk_nulls;
                    for (size_t r = 0; r < m; r += kRowsChunk) {
                      RETURN_IF_FAIL(ctx->CheckCancelled());
                      const size_t r_end = std::min(r + kRowsChunk, m);
                      if (win_jit) {
                        ok_inv = win_jit->EvalFixedRowsInvertible(
                            fkind, cvals, cnulls, order.data() + p_start, m,
                            call.start_delta, call.end_delta, r, r_end, &fstate,
                            out_bits, chunk_nulls.data());
                      } else {
                        const int64_t lim = static_cast<int64_t>(m) + 1;
                        const int64_t sd =
                            std::clamp(call.start_delta, -lim, lim);
                        const int64_t ed =
                            std::clamp(call.end_delta, -lim, lim);
                        size_t clo = static_cast<size_t>(fstate.win_lo);
                        size_t chi = static_cast<size_t>(fstate.win_hi);
                        int64_t cnt = fstate.cnt;
                        platform::Int128 sum = static_cast<platform::Int128>(
                            static_cast<platform::UInt128>(fstate.sum_lo) |
                            (static_cast<platform::UInt128>(fstate.sum_hi)
                             << 64U));
                        const size_t len = r_end - r;
                        for (size_t wb = 0; wb < len && ok_inv; wb += 64U) {
                          const size_t wlen = std::min<size_t>(64U, len - wb);
                          uint64_t nw = 0;
                          for (size_t b = 0; b < wlen; ++b) {
                            const size_t rel = r + wb + b;
                            const size_t wlo = clamp_bound(rel, sd, m, 0);
                            const size_t whi = clamp_bound(rel, ed, m, 1);
                            uint64_t bits = 0;
                            bool nl = need_vals;
                            if (wlo < whi) {
                              if (chi < wlo) {
                                clo = chi = wlo;
                                cnt = 0;
                                sum = 0;
                              }
                              while (chi < whi) {
                                if (cnulls == nullptr || !bm_get(cnulls, chi)) {
                                  ++cnt;
                                  if (need_vals)
                                    sum += static_cast<int64_t>(cvals[chi]);
                                }
                                ++chi;
                              }
                              while (clo < wlo) {
                                if (cnulls == nullptr || !bm_get(cnulls, clo)) {
                                  --cnt;
                                  if (need_vals)
                                    sum -= static_cast<int64_t>(cvals[clo]);
                                }
                                ++clo;
                              }
                              nl = need_vals && cnt == 0;
                              if (!need_vals) {
                                bits = static_cast<uint64_t>(cnt);
                              } else if (!nl) {
                                if (fkind == WindowFixedRowsKind::kSumInt) {
                                  if (sum < INT64_MIN || sum > INT64_MAX) {
                                    ok_inv = false;
                                    break;
                                  }
                                  bits = static_cast<uint64_t>(
                                      static_cast<int64_t>(sum));
                                } else {
                                  if (sum < -(int64_t{1} << 53) ||
                                      sum > (int64_t{1} << 53)) {
                                    ok_inv = false;
                                    break;
                                  }
                                  bits = std::bit_cast<uint64_t>(
                                      static_cast<double>(
                                          static_cast<int64_t>(sum)) /
                                      static_cast<double>(cnt));
                                }
                              }
                            }
                            out_bits[order[p_start + rel]] = bits;
                            if (nl) nw |= (uint64_t{1} << b);
                          }
                          chunk_nulls[wb >> 6U] = nw;
                        }
                        fstate.win_lo = clo;
                        fstate.win_hi = chi;
                        fstate.cnt = cnt;
                        const auto us = static_cast<platform::UInt128>(sum);
                        fstate.sum_lo = static_cast<uint64_t>(us);
                        fstate.sum_hi = static_cast<uint64_t>(us >> 64U);
                      }
                      if (!ok_inv) break;
                      set_chunk_nulls(ci, p_start + r, r_end - r,
                                      chunk_nulls.data());
                    }
                  } else if (n <= extra_budget_per_worker &&
                             worker_scratch.Reserve(n)) {
                    const ScopeExit rel_tn(
                        [&]() noexcept { worker_scratch.Release(n); });
                    std::vector<uint8_t> tmp_nulls;
                    if (RunAllocSafe([&]() { tmp_nulls.assign(n, 1U); },
                                     "window fixed-rows fallback nulls failed",
                                     SC::kMemoryLimitExceeded)
                            .ok()) {
                      ran_inv = true;
                      for (size_t r = 0; r < m; r += kRowsChunk) {
                        RETURN_IF_FAIL(ctx->CheckCancelled());
                        const size_t r_end = std::min(r + kRowsChunk, m);
                        ok_inv = EvalWindowFixedRowsInvertibleTierC0(
                            fkind, row_ptrs.data(), order.data(), p_start, m,
                            col_off, call.arg_col, call.start_delta,
                            call.end_delta, r, r_end, nullptr, 0, &fstate,
                            out_bits, tmp_nulls.data());
                        if (!ok_inv) break;
                      }
                      if (ok_inv) {
                        for (size_t j = p_start; j < p_end; ++j) {
                          if (tmp_nulls[order[j]] != 0U) {
                            or_null_word(ci, j >> 6U, uint64_t{1} << (j & 63U));
                          }
                        }
                      }
                    }
                  }
                  if (ran_inv && ok_inv) {
                    handled_invertible = true;
                  } else if (ran_inv && call.kind == TupleWinKind::kSumInt) {
                    return false;
                  } else if (ran_inv) {
                    clear_null_range(ci, p_start, p_end);
                  }
                }
                if (handled_invertible) {
                  continue;
                }
                const bool is_dbl_win = call.kind == TupleWinKind::kSumDouble ||
                                        call.kind == TupleWinKind::kAvgDouble;
                const bool is_ext_win = is_jit_ext_kind(call.kind);
                if (win_jit && (is_dbl_win || is_ext_win) &&
                    ensure_part_col(call.arg_col, col_off,
                                    /*need_vals=*/true)) {
                  const platform::Int128 s128 =
                      static_cast<platform::Int128>(call.end_delta) -
                      call.start_delta + 1;
                  const size_t mlive = std::min<size_t>(
                      m, s128 >= static_cast<platform::Int128>(m)
                             ? m
                             : static_cast<size_t>(s128) + 1);
                  const size_t db =
                      mlive <= (SIZE_MAX / 2U) / sizeof(WindowRingSlot)
                          ? 2U * mlive * sizeof(WindowRingSlot)
                          : SIZE_MAX;
                  if (db <= extra_budget_per_worker - part_col_bytes &&
                      worker_scratch.Reserve(db)) {
                    const ScopeExit rel_db(
                        [&]() noexcept { worker_scratch.Release(db); });
                    std::vector<WindowRingSlot> front, back;
                    if (RunAllocSafe(
                            [&]() {
                              front.resize(mlive);
                              back.resize(mlive);
                            },
                            "window jit DABA stack allocation failed",
                            SC::kMemoryLimitExceeded)
                            .ok()) {
                      const bool is_dbl_out =
                          call.out_type == ValueType::kDouble;
                      auto* out_bits =
                          is_dbl_out
                              ? reinterpret_cast<uint64_t*>(ob.dbls.data())
                              : reinterpret_cast<uint64_t*>(ob.ints.data());
                      const uint64_t* cvals = part_col_vals.data();
                      const uint64_t* cnulls =
                          part_col_has_null ? part_col_nulls.data() : nullptr;
                      constexpr size_t kChunk = 4096;
                      std::array<uint64_t, kChunk / 64U> cnull_out;
                      bool ok_j = true;
                      bool oom_j = false;
                      if (is_dbl_win) {
                        WindowDoubleState dst;
                        for (size_t r = 0; r < m; r += kChunk) {
                          RETURN_IF_FAIL(ctx->CheckCancelled());
                          const size_t r_end = std::min(r + kChunk, m);
                          ok_j = win_jit->EvalDoubleScan(
                              WindowFrameMode::kRowsBounded,
                              call.kind == TupleWinKind::kAvgDouble, cvals,
                              cnulls, order.data() + p_start, nullptr, 0, m,
                              call.start_delta, call.end_delta, r, r_end,
                              front.data(), back.data(), &dst, out_bits,
                              cnull_out.data(), &oom_j);
                          if (!ok_j) break;
                          set_chunk_nulls(ci, p_start + r, r_end - r,
                                          cnull_out.data());
                        }
                        if (oom_j) return Status::kMemoryLimitExceeded;
                        if (ok_j) continue;
                        clear_null_range(ci, p_start, p_end);
                      } else {
                        const WindowExtremumKind ek =
                            to_jit_ext_kind(call.kind);
                        WindowDabaState est;
                        for (size_t r = 0; r < m; r += kChunk) {
                          RETURN_IF_FAIL(ctx->CheckCancelled());
                          const size_t r_end = std::min(r + kChunk, m);
                          ok_j = win_jit->EvalDabaExtremum(
                              ek, WindowFrameMode::kRowsBounded, cvals, cnulls,
                              order.data() + p_start, nullptr, 0, m,
                              call.start_delta, call.end_delta, r, r_end,
                              front.data(), back.data(), &est, out_bits,
                              cnull_out.data());
                          if (!ok_j) break;
                          set_chunk_nulls(ci, p_start + r, r_end - r,
                                          cnull_out.data());
                        }
                        if (ok_j) continue;
                        return false;
                      }
                    }
                  }
                }
                if (part_col_bytes > 0) {
                  worker_scratch.Release(part_col_bytes);
                  part_col_bytes = 0;
                  part_col_idx = SIZE_MAX;
                  part_col_has_vals = false;
                }
                const platform::Int128 span128 =
                    static_cast<platform::Int128>(call.end_delta) -
                    call.start_delta + 1;
                const size_t max_live = std::min<size_t>(
                    m, span128 >= static_cast<platform::Int128>(m)
                           ? m
                           : static_cast<size_t>(span128) + 1);
                const size_t slot_wide_bytes =
                    (call.kind == TupleWinKind::kSumDouble ||
                     call.kind == TupleWinKind::kAvgDouble)
                        ? kExactSumWideHeadroomBytes
                        : size_t{0};
                const size_t slot_budget =
                    sizeof(TupleCallAgg) + slot_wide_bytes;
                if (max_live > (SIZE_MAX / 2) / slot_budget) {
                  return false;
                }
                const size_t queue_bytes = 2 * max_live * sizeof(TupleCallAgg);
                const size_t queue_budget_bytes = 2 * max_live * slot_budget;
                if (queue_budget_bytes > extra_budget_per_worker ||
                    !worker_scratch.Reserve(queue_bytes)) {
                  return false;
                }
                const ScopeExit release_queue(
                    [&]() noexcept { worker_scratch.Release(queue_bytes); });
                auto fallback_if_oom = [](const Status& st) -> StatusOr<bool> {
                  return st.GetCode() == SC::kMemoryLimitExceeded
                             ? StatusOr<bool>(false)
                             : StatusOr<bool>(st);
                };
                std::vector<TupleCallAgg> front_aggs;
                std::vector<TupleCallAgg> back_vals;
                if (const Status st = RunAllocSafe(
                        [&]() {
                          front_aggs.reserve(max_live);
                          back_vals.reserve(max_live);
                        },
                        "window two-stack allocation failed",
                        SC::kMemoryLimitExceeded);
                    !st.ok()) {
                  return fallback_if_oom(st);
                }
                TupleCallAgg back_agg;
                bool has_back = false;
                size_t win_lo = 0;
                size_t win_hi = 0;
                for (size_t rel = 0; rel < m; ++rel) {
                  if ((rel & 4095U) == 0) RETURN_IF_FAIL(ctx->CheckCancelled());
                  const size_t lo = clamp_bound(rel, call.start_delta, m, 0);
                  const size_t hi = clamp_bound(rel, call.end_delta, m, 1);
                  if (lo >= hi) {
                    if (!emit_agg(ci, call, ob, empty_acc, p_start + rel,
                                  p_start + rel + 1)) {
                      return false;
                    }
                    continue;
                  }
                  if (win_hi < lo) {
                    front_aggs.clear();
                    back_vals.clear();
                    back_agg = TupleCallAgg{};
                    has_back = false;
                    win_lo = win_hi = lo;
                  }
                  while (win_hi < hi) {
                    TupleCallAgg elem;
                    const auto ok_or =
                        step_agg(call, col_off, p_start + win_hi, &elem);
                    if (!ok_or.HasValue()) {
                      return fallback_if_oom(ok_or.GetStatus());
                    }
                    if (!ok_or.Value()) {
                      return false;
                    }
                    if (!has_back) {
                      if (const Status st = copy_agg(&back_agg, elem);
                          !st.ok()) {
                        return fallback_if_oom(st);
                      }
                      has_back = true;
                    } else if (const Status st =
                                   merge_agg(call.kind, &back_agg, elem);
                               !st.ok()) {
                      return fallback_if_oom(st);
                    }
                    back_vals.push_back(std::move(elem));
                    ++win_hi;
                  }
                  while (win_lo < lo) {
                    if (front_aggs.empty()) {
                      while (!back_vals.empty()) {
                        TupleCallAgg cur = std::move(back_vals.back());
                        back_vals.pop_back();
                        if (!front_aggs.empty()) {
                          if (const Status st =
                                  merge_agg(call.kind, &cur, front_aggs.back());
                              !st.ok()) {
                            return fallback_if_oom(st);
                          }
                        }
                        front_aggs.push_back(std::move(cur));
                      }
                      back_agg = TupleCallAgg{};
                      has_back = false;
                    }
                    front_aggs.pop_back();
                    ++win_lo;
                  }
                  if (front_aggs.empty()) {
                    if (!emit_agg(ci, call, ob, back_agg, p_start + rel,
                                  p_start + rel + 1)) {
                      return false;
                    }
                  } else if (!has_back) {
                    if (!emit_agg(ci, call, ob, front_aggs.back(),
                                  p_start + rel, p_start + rel + 1)) {
                      return false;
                    }
                  } else {
                    TupleCallAgg combined;
                    if (const Status st =
                            copy_agg(&combined, front_aggs.back());
                        !st.ok()) {
                      return fallback_if_oom(st);
                    }
                    if (const Status st =
                            merge_agg(call.kind, &combined, back_agg);
                        !st.ok()) {
                      return fallback_if_oom(st);
                    }
                    if (!emit_agg(ci, call, ob, combined, p_start + rel,
                                  p_start + rel + 1)) {
                      return false;
                    }
                  }
                }
              }
              continue;
            }

            // Accumulator state for whole-partition and unbounded-preceding
            // calls.
            const bool is_dbl_win = call.kind == TupleWinKind::kSumDouble ||
                                    call.kind == TupleWinKind::kAvgDouble;
            const bool is_ext_win = is_jit_ext_kind(call.kind);
            const bool all_peers = !has_order_keys;
            const bool can_range_jit = all_peers || !peer_boundary.empty();
            if (win_jit && (is_dbl_win || is_ext_win) &&
                (call.frame != TupleFrameKind::kRangeUnboundedToCurrent ||
                 can_range_jit) &&
                ensure_part_col(call.arg_col, col_off, /*need_vals=*/true)) {
              const WindowFrameMode fm =
                  (call.frame == TupleFrameKind::kWholePartition ||
                   (call.frame == TupleFrameKind::kRangeUnboundedToCurrent &&
                    all_peers))
                      ? WindowFrameMode::kWholePartition
                  : call.frame == TupleFrameKind::kRowsUnboundedToCurrent
                      ? WindowFrameMode::kRowsUnbounded
                      : WindowFrameMode::kRangeUnbounded;
              const bool is_dbl_out = call.out_type == ValueType::kDouble;
              auto* out_bits =
                  is_dbl_out ? reinterpret_cast<uint64_t*>(ob.dbls.data())
                             : reinterpret_cast<uint64_t*>(ob.ints.data());
              const uint64_t* cvals = part_col_vals.data();
              const uint64_t* cnulls =
                  part_col_has_null ? part_col_nulls.data() : nullptr;
              const uint64_t* pmask = fm == WindowFrameMode::kRangeUnbounded
                                          ? peer_boundary.data()
                                          : nullptr;
              constexpr size_t kChunk = 4096;
              std::array<uint64_t, kChunk / 64U> cnull_out;
              ExactF64Sum exact_acc;
              WindowDoubleState dst;
              dst.exact_sum = &exact_acc;
              WindowDabaState est;
              const WindowExtremumKind ek = to_jit_ext_kind(call.kind);
              bool oom_j = false;
              auto run_chunk = [&](size_t r0, size_t r1, uint64_t* obp,
                                   uint64_t* onp) noexcept -> bool {
                return is_dbl_win
                           ? win_jit->EvalDoubleScan(
                                 fm, call.kind == TupleWinKind::kAvgDouble,
                                 cvals, cnulls, order.data() + p_start, pmask,
                                 p_start, m, 0, 0, r0, r1, nullptr, nullptr,
                                 &dst, obp, onp, &oom_j)
                           : win_jit->EvalDabaExtremum(
                                 ek, fm, cvals, cnulls, order.data() + p_start,
                                 pmask, p_start, m, 0, 0, r0, r1, nullptr,
                                 nullptr, &est, obp, onp);
              };
              bool ok_j = true;
              bool range_oversized_peer = false;
              if (fm == WindowFrameMode::kWholePartition) {
                if (m > kChunk) {
                  for (size_t r = 0; r < m && ok_j; r += kChunk) {
                    RETURN_IF_FAIL(ctx->CheckCancelled());
                    ok_j =
                        run_chunk(r, std::min(r + kChunk, m), nullptr, nullptr);
                  }
                }
                for (size_t r = 0; r < m && ok_j; r += kChunk) {
                  RETURN_IF_FAIL(ctx->CheckCancelled());
                  const size_t r1 = std::min(r + kChunk, m);
                  ok_j = run_chunk(r, r1, out_bits, cnull_out.data());
                  if (ok_j)
                    set_chunk_nulls(ci, p_start + r, r1 - r, cnull_out.data());
                }
              } else if (fm == WindowFrameMode::kRowsUnbounded) {
                for (size_t r = 0; r < m && ok_j; r += kChunk) {
                  RETURN_IF_FAIL(ctx->CheckCancelled());
                  const size_t r1 = std::min(r + kChunk, m);
                  ok_j = run_chunk(r, r1, out_bits, cnull_out.data());
                  if (ok_j)
                    set_chunk_nulls(ci, p_start + r, r1 - r, cnull_out.data());
                }
              } else {
                // Peer-aligned chunks capped at `kChunk` (if a single peer
                // group exceeds `kChunk`, fall back to the C++ scan below to
                // avoid an unbilled temporary bitmap).
                size_t r = 0;
                while (r < m && ok_j) {
                  RETURN_IF_FAIL(ctx->CheckCancelled());
                  size_t r1 = std::min(r + kChunk, m);
                  if (r1 < m) {
                    size_t back_r = r1;
                    while (back_r > r && !is_peer_start(p_start + back_r))
                      --back_r;
                    if (back_r == r) {
                      range_oversized_peer = true;
                      break;
                    }
                    r1 = back_r;
                  }
                  ok_j = run_chunk(r, r1, out_bits, cnull_out.data());
                  if (ok_j)
                    set_chunk_nulls(ci, p_start + r, r1 - r, cnull_out.data());
                  r = r1;
                }
              }
              if (oom_j) return Status::kMemoryLimitExceeded;
              if (!range_oversized_peer) {
                if (ok_j) continue;
                return false;
              }
              clear_null_range(ci, p_start, p_end);
            }
            TupleCallAgg acc;
            if (call.frame == TupleFrameKind::kWholePartition) {
              for (size_t i = p_start; i < p_end; ++i) {
                ASSIGN_OR_RETURN(bool, ok, step_agg(call, col_off, i, &acc));
                if (!ok) {
                  return false;
                }
              }
              if (!emit_agg(ci, call, ob, acc, p_start, p_end)) {
                return false;
              }
            } else if (call.frame == TupleFrameKind::kRowsUnboundedToCurrent) {
              for (size_t i = p_start; i < p_end; ++i) {
                ASSIGN_OR_RETURN(bool, ok, step_agg(call, col_off, i, &acc));
                if (!ok || !emit_agg(ci, call, ob, acc, i, i + 1)) {
                  return false;
                }
              }
            } else {
              size_t pos = p_start;
              while (pos < p_end) {
                size_t peer_end = pos + 1;
                while (peer_end < p_end && !is_peer_start(peer_end)) {
                  ++peer_end;
                }
                for (size_t j = pos; j < peer_end; ++j) {
                  ASSIGN_OR_RETURN(bool, ok, step_agg(call, col_off, j, &acc));
                  if (!ok) {
                    return false;
                  }
                }
                if (!emit_agg(ci, call, ob, acc, pos, peer_end)) {
                  return false;
                }
                pos = peer_end;
              }
            }
          }
          p_start = p_end;
        }

        return true;
      };
      uint64_t part_count = 0;
      auto run_single_huge_parallel = [&]() -> StatusOr<bool> {
        struct ChunkRange {
          size_t start{0};
          size_t end{0};
          size_t peer_groups{0};
          size_t preceding_rows{0};
          size_t preceding_groups{0};
          StatusOr<bool> result{false};
          std::vector<TupleCallAgg> summary;
          std::vector<TupleCallAgg> prefix;
        };

        const bool needs_peer_alignment =
            std::ranges::any_of(calls, [](const auto& c) {
              return c.frame == TupleFrameKind::kRangeUnboundedToCurrent ||
                     c.kind == TupleWinKind::kRank ||
                     c.kind == TupleWinKind::kDenseRank;
            });
        std::vector<ChunkRange> chunks;
        chunks.reserve(workers);
        size_t prev_end = 0;
        for (size_t i = 0; i < workers && prev_end < n; ++i) {
          size_t target = (i + 1 == workers) ? n
                                             : (n / workers) * (i + 1) +
                                                   std::min(i + 1, n % workers);
          if (target <= prev_end) {
            continue;
          }
          if (needs_peer_alignment) {
            while (target < n && !is_peer_start(target)) {
              if ((target & 4095U) == 0) {
                RETURN_IF_FAIL(ctx->CheckCancelled());
              }
              ++target;
            }
          }
          ChunkRange chunk;
          chunk.start = prev_end;
          chunk.end = target;
          chunks.push_back(std::move(chunk));
          prev_end = target;
        }
        const size_t nchunks = chunks.size();
        const size_t per_chunk =
            sizeof(ChunkRange) + 2 * calls.size() * sizeof(TupleCallAgg);
        const size_t wide_headroom_per_chunk =
            wide_headroom_per_worker <= SIZE_MAX / 2
                ? 2 * wide_headroom_per_worker
                : SIZE_MAX;
        const size_t per_chunk_budget =
            per_chunk <= SIZE_MAX - wide_headroom_per_chunk
                ? per_chunk + wide_headroom_per_chunk
                : SIZE_MAX;
        const bool has_budget =
            nchunks > 1 && nchunks <= SIZE_MAX / per_chunk_budget &&
            !WillAddExceed(fixed_bytes, nchunks * per_chunk_budget,
                           budget_bytes_) &&
            scratch.Reserve(nchunks * per_chunk);
        if (!has_budget) {
          Range range;
          ASSIGN_OR_RETURN(bool, ok, evaluate(0, n, range));
          part_count = range.count;
          return ok;
        }
        const ScopeExit release_summary(
            [&]() noexcept { scratch.Release(nchunks * per_chunk); });

        for (auto& ch : chunks) {
          ch.summary.resize(calls.size());
          ch.prefix.resize(calls.size());
        }

        // Phase 1: summarize each peer-aligned chunk in parallel.
        RETURN_IF_FAIL(RunParallelTasks(nchunks, [&](size_t ci) {
          OocQueryScope worker_scope(&ctx->ooc_metrics, &ctx->grant);
          ChunkRange& ch = chunks[ci];
          ch.result = [&]() -> StatusOr<bool> {
            if (needs_peer_alignment) {
              for (size_t pos = ch.start; pos < ch.end; ++pos) {
                if ((pos & 4095U) == 0) {
                  RETURN_IF_FAIL(ctx->CheckCancelled());
                }
                if (pos == ch.start || is_peer_start(pos)) {
                  ++ch.peer_groups;
                }
              }
            }
            for (size_t wi = 0; wi < calls.size(); ++wi) {
              const TupleWinCall& call = calls[wi];
              if (is_ordinal_call(call)) {
                continue;
              }
              const size_t col_off = call.arg_col < in_layout.ColumnCount()
                                         ? in_layout.OffsetAt(call.arg_col)
                                         : 0;
              TupleCallAgg& acc = ch.summary[wi];
              for (size_t pos = ch.start; pos < ch.end; ++pos) {
                if ((pos & 4095U) == 0) {
                  RETURN_IF_FAIL(ctx->CheckCancelled());
                }
                ASSIGN_OR_RETURN(bool, ok, step_agg(call, col_off, pos, &acc));
                if (!ok) {
                  return false;
                }
              }
            }
            return true;
          }();
        }));
        bool supported = true;
        for (const auto& ch : chunks) {
          if (!ch.result.HasValue()) {
            return ch.result.GetStatus();
          }
          supported &= ch.result.Value();
        }
        if (!supported) {
          return false;
        }

        // Phase 2: sequential exclusive prefix scan and whole-partition total.
        std::vector<TupleCallAgg> total_summary(calls.size());
        size_t running_rows = 0;
        size_t running_groups = 0;
        for (size_t ci = 0; ci < nchunks; ++ci) {
          ChunkRange& ch = chunks[ci];
          ch.preceding_rows = running_rows;
          ch.preceding_groups = running_groups;
          for (size_t wi = 0; wi < calls.size(); ++wi) {
            if (is_ordinal_call(calls[wi])) {
              continue;
            }
            try {
              ch.prefix[wi] = total_summary[wi];
            } catch (const std::bad_alloc&) {
              return Status::kMemoryLimitExceeded;
            }
            RETURN_IF_FAIL(
                merge_agg(calls[wi].kind, &total_summary[wi], ch.summary[wi]));
          }
          running_rows += ch.end - ch.start;
          running_groups += ch.peer_groups;
        }
        for (size_t wi = 0; wi < calls.size(); ++wi) {
          if (total_summary[wi].num_overflow) {
            return false;
          }
          if (calls[wi].frame == TupleFrameKind::kWholePartition &&
              calls[wi].kind == TupleWinKind::kSumInt &&
              total_summary[wi].has_val &&
              (total_summary[wi].sum_i < std::numeric_limits<int64_t>::min() ||
               total_summary[wi].sum_i > std::numeric_limits<int64_t>::max())) {
            return false;
          }
        }

        // Phase 3: evaluate each chunk in parallel into disjoint output slots.
        RETURN_IF_FAIL(RunParallelTasks(nchunks, [&](size_t ci) {
          OocQueryScope worker_scope(&ctx->ooc_metrics, &ctx->grant);
          ChunkRange& ch = chunks[ci];
          ch.result = [&]() -> StatusOr<bool> {
            for (size_t wi = 0; wi < calls.size(); ++wi) {
              const TupleWinCall& call = calls[wi];
              OutBuffer& ob = out_bufs[call.output_idx];
              if (call.kind == TupleWinKind::kLag ||
                  call.kind == TupleWinKind::kLead) {
                const size_t col_off = call.arg_col < in_layout.ColumnCount()
                                           ? in_layout.OffsetAt(call.arg_col)
                                           : 0;
                RETURN_IF_FAIL(emit_nav_range(wi, call, ob, col_off, 0, n,
                                              ch.start, ch.end));
                continue;
              }
              if (call.kind == TupleWinKind::kRowNumber ||
                  (call.kind == TupleWinKind::kCountStar &&
                   call.frame != TupleFrameKind::kRangeUnboundedToCurrent)) {
                const bool whole =
                    call.frame == TupleFrameKind::kWholePartition;
                for (size_t pos = ch.start; pos < ch.end; ++pos) {
                  if ((pos & 4095U) == 0) {
                    RETURN_IF_FAIL(ctx->CheckCancelled());
                  }
                  ob.ints[order[pos]] =
                      static_cast<int64_t>(whole ? n : pos + 1);
                }
                continue;
              }
              if (call.kind == TupleWinKind::kRank ||
                  call.kind == TupleWinKind::kDenseRank ||
                  call.kind == TupleWinKind::kCountStar) {
                size_t dense = ch.preceding_groups;
                size_t pos = ch.start;
                while (pos < ch.end) {
                  ++dense;
                  size_t peer_end = pos + 1;
                  while (peer_end < ch.end && !is_peer_start(peer_end)) {
                    if ((peer_end & 4095U) == 0) {
                      RETURN_IF_FAIL(ctx->CheckCancelled());
                    }
                    ++peer_end;
                  }
                  const size_t value =
                      call.kind == TupleWinKind::kRank        ? pos + 1
                      : call.kind == TupleWinKind::kDenseRank ? dense
                                                              : peer_end;
                  for (size_t j = pos; j < peer_end; ++j) {
                    if ((j & 4095U) == 0) {
                      RETURN_IF_FAIL(ctx->CheckCancelled());
                    }
                    ob.ints[order[j]] = static_cast<int64_t>(value);
                  }
                  pos = peer_end;
                }
                continue;
              }
              if (call.frame == TupleFrameKind::kWholePartition) {
                if (!emit_agg(wi, call, ob, total_summary[wi], ch.start,
                              ch.end)) {
                  return false;
                }
                continue;
              }
              const size_t col_off = call.arg_col < in_layout.ColumnCount()
                                         ? in_layout.OffsetAt(call.arg_col)
                                         : 0;
              TupleCallAgg acc = std::move(ch.prefix[wi]);
              if (call.frame == TupleFrameKind::kRowsUnboundedToCurrent) {
                for (size_t pos = ch.start; pos < ch.end; ++pos) {
                  if ((pos & 4095U) == 0) {
                    RETURN_IF_FAIL(ctx->CheckCancelled());
                  }
                  ASSIGN_OR_RETURN(bool, ok,
                                   step_agg(call, col_off, pos, &acc));
                  if (!ok || !emit_agg(wi, call, ob, acc, pos, pos + 1)) {
                    return false;
                  }
                }
              } else {
                size_t pos = ch.start;
                while (pos < ch.end) {
                  size_t peer_end = pos + 1;
                  while (peer_end < ch.end && !is_peer_start(peer_end)) {
                    if ((peer_end & 4095U) == 0) {
                      RETURN_IF_FAIL(ctx->CheckCancelled());
                    }
                    ++peer_end;
                  }
                  for (size_t j = pos; j < peer_end; ++j) {
                    ASSIGN_OR_RETURN(bool, ok,
                                     step_agg(call, col_off, j, &acc));
                    if (!ok) {
                      return false;
                    }
                  }
                  if (!emit_agg(wi, call, ob, acc, pos, peer_end)) {
                    return false;
                  }
                  pos = peer_end;
                }
              }
            }
            return true;
          }();
        }));
        for (const auto& ch : chunks) {
          if (!ch.result.HasValue()) {
            return ch.result.GetStatus();
          }
          supported &= ch.result.Value();
        }
        part_count = 1;
        return supported;
      };
      if (workers <= 1) {
        Range range;
        ASSIGN_OR_RETURN(bool, ok, evaluate(0, n, range));
        if (!ok) return std::shared_ptr<PipelineSource>{};
        part_count = range.count;
      } else if (single && !split && simple_frames) {
        ASSIGN_OR_RETURN(bool, ok, run_single_huge_parallel());
        if (!ok) return std::shared_ptr<PipelineSource>{};
      } else if (single && !split) {
        Range range;
        ASSIGN_OR_RETURN(bool, ok, evaluate(0, n, range));
        if (!ok) return std::shared_ptr<PipelineSource>{};
        part_count = range.count;
      } else {
        // Reuse the radix sort's now-dead temporary index reservation.
        static_assert(sizeof(Range) <= kDefaultVectorSize * sizeof(uint32_t));
        std::vector<Range> ranges(workers);
        auto boundary = [&](size_t i) {
          return (n / workers) * i + std::min(i, n % workers);
        };
        if (single && std::ranges::any_of(calls, [](const auto& c) {
              return c.frame == TupleFrameKind::kRangeUnboundedToCurrent;
            })) {
          // Count peer starts, not peer fragments. An arbitrarily long peer
          // can cover entire ranges with no starts. The two exclusive scans
          // supply its true rank and RANGE end without crossing worker writes.
          RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t i) {
            auto& r = ranges[i];
            const size_t end = boundary(i + 1);
            for (size_t j = boundary(i); j < end; ++j) {
              if ((j & 4095U) == 0) {
                if (auto st = ctx->CheckCancelled(); !st.ok()) {
                  r.result = std::move(st);
                  return;
                }
              }
              if (j && !is_peer_start(j)) continue;
              if (!r.starts) r.first = j;
              r.last = j;
              ++r.starts;
            }
          }));
          size_t previous = 0, groups = 0, next = n;
          for (auto& r : ranges) {
            if (!r.result.HasValue()) return r.result.GetStatus();
            r.preceding_start = previous;
            r.preceding_groups = groups;
            if (r.starts) previous = r.last;
            groups += r.starts;
          }
          for (size_t i = workers; i-- > 0;) {
            auto& r = ranges[i];
            r.following_start = next;
            if (r.starts) next = r.first;
          }
        }
        RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t i) {
          OocQueryScope worker_scope(&ctx->ooc_metrics, &ctx->grant);
          auto& range = ranges[i];
          range.result = evaluate(boundary(i), boundary(i + 1), range);
        }));
        bool supported = true;
        for (const auto& range : ranges) {
          if (!range.result.HasValue()) return range.result.GetStatus();
          supported &= range.result.Value();
          part_count += range.count;
        }
        if (!supported) return std::shared_ptr<PipelineSource>{};
      }

      RETURN_IF_FAIL(ctx->CheckCancelled());
      for (size_t ci = 0; ci < calls.size(); ++ci) {
        uint64_t* dst = out_bufs[calls[ci].output_idx].nulls.data();
        const uint64_t* src = sorted_nulls[ci].data();
        for (size_t wi = 0; wi < mask_words; ++wi) {
          uint64_t w = src[wi];
          while (w != 0ULL) {
            const unsigned b = static_cast<unsigned>(std::countr_zero(w));
            w &= w - 1ULL;
            const size_t orig = order[(wi << 6U) + b];
            dst[orig >> 6U] |= (uint64_t{1} << (orig & 63U));
          }
        }
      }
      total_part_count += part_count;
      if (want_save_part && saved_part_boundary.empty() &&
          part_key_count == leader_part_count && !single &&
          !local_part_boundary.empty() && part_count >= 2 &&
          reserved_mask_bytes >= mask_word_bytes) {
        // Check skew via O(N/64) bitmap scan before keeping the boundary mask
        // for in-partition sub-sorting in a subsequent SortPlan.
        size_t max_part_len = 0;
        size_t prev_pos = 0;
        for (size_t wi = 0; wi < mask_words; ++wi) {
          uint64_t w = local_part_boundary[wi];
          if (wi == 0) w &= ~uint64_t{1};
          while (w != 0ULL) {
            const size_t pos =
                (wi << 6U) + static_cast<unsigned>(std::countr_zero(w));
            w &= w - 1ULL;
            if (pos >= n) break;
            max_part_len = std::max(max_part_len, pos - prev_pos);
            prev_pos = pos;
          }
        }
        max_part_len = std::max(max_part_len, n - prev_pos);
        const size_t skew_cap =
            std::max<size_t>(8192, (n / std::max<size_t>(1, workers)) * 2U);
        if (max_part_len <= skew_cap) {
          saved_part_boundary = std::move(local_part_boundary);
          saved_part_cols = sp.leader_sorted_part_cols;
          saved_part_reserved = mask_word_bytes;
          reserved_mask_bytes -= mask_word_bytes;
          saved_part_subsort_ok = true;
        }
      }
    }
  }
  RecordPeakRows(*runtime_peak_resident_rows_, n);
  runtime_partitions_->store(total_part_count, std::memory_order_relaxed);
  auto input =
      std::make_shared<ooc::TupleDataCollection>(std::move(*in_mem_tuples_));
  in_mem_tuples_.reset();
  *handled = true;
  return std::make_shared<TupleCollectionSource>(
      std::move(input), "Window", std::move(consumer_guard_),
      std::move(grant_cache_), std::move(window));
}

Status OocWindowSink::TransitionToOoc(PipelineContext* ctx) {
  if (ooc_mode_) {
    return Status::kSuccess;
  }
  if (topk_state_ != nullptr || !topk_shards_.empty()) {
    return TransitionTopKToOoc(ctx);
  }
  if (in_mem_tuples_.has_value()) {
    RETURN_IF_FAIL(MaterializeTuplesToRows());
  }
  if (groups_.empty()) {
    auto local_store = MakeWindowSpillStore(
        ctx, budget_bytes_, ProcessMemoryBudget::Global().AlwaysSpillEnabled());
    size_t spill_iter = 0;
    for (const Row& r : in_mem_rows_) {
      if ((spill_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(ctx->CheckCancelled());
      }
      RETURN_IF_FAIL(local_store->AppendRow(r));
    }
    passthrough_store_ = std::move(local_store);
    if (grant_cache_.has_value()) {
      grant_cache_->ReleaseAll();
    }
    std::remove_reference_t<decltype(in_mem_rows_)>().swap(in_mem_rows_);
    buffered_bytes_ = 0;
    ooc_mode_ = true;
    return Status::kSuccess;
  }

  RETURN_IF_FAIL(StartSorterFromBufferedRows(
      ctx, budget_bytes_, ProcessMemoryBudget::Global().AlwaysSpillEnabled(),
      &in_mem_rows_, &buffered_bytes_, &stage0_sorter_));
  ooc_mode_ = true;
  return Status::kSuccess;
}

Status OocWindowSink::OnSpillRequested(PipelineContext* ctx, size_t worker_id) {
  if (parallel_window_mode_ && worker_id < window_workers_.size()) {
    WindowConsumeWorker* w = window_workers_[worker_id].get();
    if (w != nullptr) {
      if (w->sorter == nullptr && w->tuples.has_value() &&
          !w->tuples->Empty()) {
        RETURN_IF_FAIL(TransitionWindowWorkerToOoc(ctx, w, true));
      }
      if (w->sorter != nullptr) {
        RETURN_IF_FAIL(w->sorter->ForceSpillCurrentRun());
      }
      if (w->partitioner != nullptr) {
        RETURN_IF_FAIL(w->partitioner->FlushStagedTiles());
      }
      w->grant_cache->FlushUnusedCache();
    }
    return Status::kSuccess;
  }
  if (parallel_topk_mode_ && worker_id < topk_workers_.size()) {
    RankingTopKWorker* w = topk_workers_[worker_id].get();
    if (w != nullptr) {
      if (!w->ooc_mode && w->topk_state != nullptr) {
        RETURN_IF_FAIL(TransitionTopKWorkerToOoc(ctx, input_schema_,
                                                 outputs_.size(), groups_[0], w,
                                                 runtime_spilled_));
      }
      if (w->stage0_sorter != nullptr) {
        RETURN_IF_FAIL(w->stage0_sorter->ForceSpillCurrentRun());
      }
      if (w->grant_cache.has_value()) {
        w->grant_cache->FlushUnusedCache();
      }
    }
    return Status::kSuccess;
  }
  return OnSpillRequested(ctx);
}

Status OocWindowSink::OnSpillRequested(PipelineContext* ctx) {
  if (parallel_window_mode_) {
    for (size_t wi = 0; wi < window_workers_.size(); ++wi) {
      RETURN_IF_FAIL(OnSpillRequested(ctx, wi));
    }
    return Status::kSuccess;
  }
  if (parallel_topk_mode_) {
    for (size_t wi = 0; wi < topk_workers_.size(); ++wi) {
      RETURN_IF_FAIL(OnSpillRequested(ctx, wi));
    }
    return Status::kSuccess;
  }
  if (partition_stream_mode_) {
    if (cur_part_sorter_ == nullptr && cur_part_tuples_.has_value()) {
      if (cur_part_tuples_->Empty()) {
        cur_part_tuples_.reset();
      } else {
        RETURN_IF_FAIL(
            TransitionStreamTuplesToSorter(ctx, /*force_spill=*/true));
      }
    }
    if (cur_part_sorter_ != nullptr) {
      RETURN_IF_FAIL(cur_part_sorter_->ForceSpillCurrentRun());
    }
    if (streamed_output_store_ != nullptr) {
      RETURN_IF_FAIL(streamed_output_store_->ForceSpill());
    }
    if (grant_cache_.has_value()) {
      grant_cache_->FlushUnusedCache();
    }
    return Status::kSuccess;
  }
  if (tuple_partitioner_ == nullptr && !ooc_mode_ && partition_spill_ok_ &&
      in_mem_tuples_.has_value() && !in_mem_tuples_->Empty()) {
    RETURN_IF_FAIL(StartPartitionSpill(ctx));
  }
  if (!ooc_mode_ && tuple_partitioner_ == nullptr &&
      (!in_mem_rows_.empty() ||
       (in_mem_tuples_.has_value() && !in_mem_tuples_->Empty()) ||
       topk_state_ != nullptr || !topk_shards_.empty())) {
    RETURN_IF_FAIL(TransitionToOoc(ctx));
  }
  if (tuple_partitioner_ != nullptr) {
    RETURN_IF_FAIL(tuple_partitioner_->FlushStagedTiles());
  }
  if (stage0_sorter_ != nullptr) {
    RETURN_IF_FAIL(stage0_sorter_->ForceSpillCurrentRun());
  }
  if (passthrough_store_ != nullptr) {
    RETURN_IF_FAIL(passthrough_store_->ForceSpill());
  }
  if (grant_cache_.has_value()) {
    grant_cache_->FlushUnusedCache();
  }
  return Status::kSuccess;
}

Status OocWindowSink::Combine(PipelineContext* ctx) {
  if (combined_) {
    return Status::kSuccess;
  }
  combined_ = true;
  if (parallel_window_mode_) {
    return CombineWindowWorkers(ctx);
  }
  if (!parallel_topk_mode_ || topk_workers_.empty()) {
    return Status::kSuccess;
  }
  const bool always_spill =
      ProcessMemoryBudget::Global().AlwaysSpillEnabled() ||
      (ctx != nullptr && ctx->grant.SpillRequested());
  bool any_ooc = always_spill;
  size_t max_worker_rows = 0;
  size_t largest_wi = 0;
  for (size_t wi = 0; wi < topk_workers_.size(); ++wi) {
    const auto& w = topk_workers_[wi];
    if (w == nullptr) {
      continue;
    }
    input_rows_ += w->input_rows;
    if (w->spilled || w->ooc_mode || w->stage0_sorter != nullptr) {
      any_ooc = true;
      if (w->spilled) {
        runtime_spilled_->store(true, std::memory_order_relaxed);
      }
    } else if (w->topk_state != nullptr) {
      size_t rows = w->topk_state->unpartitioned
                        ? w->topk_state->global_heap.rows.size()
                        : 0;
      if (!w->topk_state->unpartitioned) {
        for (const auto& ph : w->topk_state->part_heaps) {
          rows += ph.rows.size();
        }
      }
      if (rows >= max_worker_rows) {
        max_worker_rows = rows;
        largest_wi = wi;
      }
    }
  }

  const size_t p_count = groups_[0].partition_by.size();
  const size_t o_count = groups_[0].order_by.size();
  std::vector<SortKeyOrder> merged_order_specs;
  merged_order_specs.reserve(o_count);
  for (const WindowOrderTerm& t : groups_[0].order_by) {
    merged_order_specs.emplace_back(t.ascending, t.nulls_first,
                                    CollationOfExpression(t.expression));
  }
  for (const auto& w : topk_workers_) {
    if (w == nullptr) {
      continue;
    }
    if (w->stage0_sorter != nullptr) {
      const std::span<const SortKeyOrder> sk = w->stage0_sorter->KeyOrders();
      if (sk.size() < p_count + o_count) {
        return StatusError(SC::kCorrupt,
                           "window sorter key count smaller than group");
      }
      for (size_t t = 0; t < o_count; ++t) {
        RETURN_IF_FAIL(merged_order_specs[t].Merge(sk[p_count + t]));
      }
    }
    if (w->topk_state != nullptr &&
        w->topk_state->order_specs.size() == o_count) {
      for (size_t t = 0; t < o_count; ++t) {
        RETURN_IF_FAIL(
            merged_order_specs[t].Merge(w->topk_state->order_specs[t]));
      }
    }
  }

  auto drain_worker_into_sorter = [&](RankingTopKWorker* w,
                                      ExternalSorter* dst) -> Status {
    if (w == nullptr) {
      return Status::kSuccess;
    }
    if (w->stage0_sorter != nullptr) {
      RETURN_IF_FAIL(w->stage0_sorter->Finish());
      if (w->stage0_sorter->Spilled()) {
        runtime_spilled_->store(true, std::memory_order_relaxed);
      }
      Row r;
      size_t iter = 0;
      while (true) {
        if ((iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(ctx->CheckCancelled());
        }
        ASSIGN_OR_RETURN(bool, got, w->stage0_sorter->NextRow(&r));
        if (!got) {
          break;
        }
        RETURN_IF_FAIL(dst->AddRow(std::move(r)));
      }
      w->stage0_sorter.reset();
    }
    if (w->topk_state != nullptr) {
      RETURN_IF_FAIL(w->topk_state->DrainToSorter(ctx, dst));
      w->topk_state.reset();
    }
    if (w->grant_cache.has_value()) {
      w->grant_cache->ReleaseAll();
    }
    return Status::kSuccess;
  };

  if (any_ooc) {
    const size_t base_cols = input_schema_.ColumnCount() + outputs_.size();
    ASSIGN_OR_RETURN(
        std::unique_ptr<ExternalSorter>, merged_sorter,
        MakeWindowGroupSorter(ctx, input_schema_, base_cols, groups_[0],
                              budget_bytes_, always_spill));
    RETURN_IF_FAIL(merged_sorter->MergeKeyOrders(merged_order_specs, p_count));
    for (auto& w : topk_workers_) {
      RETURN_IF_FAIL(drain_worker_into_sorter(w.get(), merged_sorter.get()));
      w.reset();
    }
    topk_workers_.clear();
    if (merged_sorter->Spilled()) {
      runtime_spilled_->store(true, std::memory_order_relaxed);
    }
    stage0_sorter_ = std::move(merged_sorter);
    ranking_topk_active_ = false;
    topk_state_.reset();
    buffered_bytes_ = 0;
    ooc_mode_ = true;
    parallel_topk_mode_ = false;
    return Status::kSuccess;
  }

  // Release unused per-worker grant cache before attempting parallel merge.
  for (auto& w : topk_workers_) {
    if (w != nullptr && w->grant_cache.has_value()) {
      w->grant_cache->FlushUnusedCache();
    }
  }

  // Parallel radix-partitioned merge across disjoint partition-key shards.
  // Source workers stay read-only so any OOM/budget miss destroys the temporary
  // shards and falls back cleanly to the in-place serial merge below.
  if (ctx != nullptr) {
    const RankingTopKState* first_st = nullptr;
    std::vector<size_t> active_wis;
    active_wis.reserve(topk_workers_.size());
    size_t total_part_heaps = 0;
    size_t total_entries = 0;
    size_t total_part_slots = 0;
    size_t max_part_heaps_len = 0;
    bool all_columnar = true;
    bool all_single_int = true;
    bool all_single_varchar = true;
    ValueType common_int_type = VT::kNull;
    for (size_t wi = 0; wi < topk_workers_.size(); ++wi) {
      const auto& w = topk_workers_[wi];
      if (w == nullptr || w->topk_state == nullptr) {
        continue;
      }
      const RankingTopKState& wst = *w->topk_state;
      if (first_st == nullptr) {
        first_st = &wst;
      }
      all_columnar = all_columnar && wst.use_columnar;
      if (!wst.single_int_part) {
        all_single_int = false;
      } else if (wst.int_part_type != VT::kNull) {
        if (common_int_type == VT::kNull) {
          common_int_type = wst.int_part_type;
        } else if (common_int_type != wst.int_part_type) {
          all_single_int = false;
        }
      }
      if (!wst.single_varchar_part) {
        all_single_varchar = false;
      }
      if (!wst.unpartitioned) {
        size_t wp = 0;
        size_t we = 0;
        for (const auto& ph : wst.part_heaps) {
          if (!ph.rows.empty()) {
            ++wp;
            we += ph.rows.size();
          }
        }
        if (wp > 0) {
          active_wis.push_back(wi);
          total_part_heaps += wp;
          total_entries += we;
          total_part_slots += wst.part_heaps.size();
          max_part_heaps_len =
              std::max(max_part_heaps_len, wst.part_heaps.size());
        }
      }
    }
    constexpr size_t kMaxShards = 32768;
    const size_t dop_cap = std::max<size_t>(1, ctx->permitted_dop);
    const size_t work_units =
        std::max(total_part_heaps / 16U, total_entries / 512U);
    const size_t raw_shards =
        (first_st != nullptr && !first_st->unpartitioned &&
         first_st->limit > 0 && active_wis.size() >= 2 &&
         total_part_heaps >= 32 && max_part_heaps_len <= UINT32_MAX)
            ? ParallelWorkerCount(
                  std::min({dop_cap, work_units, total_part_heaps, kMaxShards}))
            : size_t{1};
    const size_t num_shards =
        raw_shards >= 2 ? std::bit_floor(raw_shards) : size_t{1};
    if (num_shards >= 2) {
      enum class ShardMode : uint8_t {
        kSingleInt,
        kSingleVarChar,
        kGeneric,
      };
      const ShardMode shard_mode = all_single_int ? ShardMode::kSingleInt
                                   : all_single_varchar
                                       ? ShardMode::kSingleVarChar
                                       : ShardMode::kGeneric;
      constexpr uint64_t kNullPartHash = 0x9E3779B97F4A7C15ULL;
      constexpr uint16_t kNoShard = std::numeric_limits<uint16_t>::max();
      const size_t mask = num_shards - 1;
      const size_t num_active = active_wis.size();
      const size_t offsets_count = num_active <= SIZE_MAX / (num_shards + 1)
                                       ? num_active * (num_shards + 1)
                                       : SIZE_MAX;
      const size_t offsets_bytes = offsets_count <= SIZE_MAX / sizeof(size_t)
                                       ? offsets_count * sizeof(size_t)
                                       : SIZE_MAX;
      const size_t parts_bytes = total_part_heaps <= SIZE_MAX / sizeof(uint32_t)
                                     ? total_part_heaps * sizeof(uint32_t)
                                     : SIZE_MAX;
      const size_t scratch_bytes =
          total_part_slots <= SIZE_MAX / sizeof(uint16_t)
              ? total_part_slots * sizeof(uint16_t)
              : SIZE_MAX;
      const size_t csr_bytes = SaturatingAddSize(
          SaturatingAddSize(offsets_bytes, parts_bytes), scratch_bytes);
      const bool csr_fits =
          csr_bytes != SIZE_MAX &&
          (in_mem_budget_ == 0 || csr_bytes <= in_mem_budget_);
      if (csr_fits) {
        QueryMemoryGrant::LocalBatchCache csr_cache(
            &ctx->grant,
            std::max<size_t>(size_t{16} << 10,
                             std::min<size_t>(csr_bytes, size_t{256} << 10)));
        if (csr_cache.Reserve(csr_bytes)) {
          std::vector<std::vector<size_t>> worker_offsets;
          std::vector<std::vector<uint32_t>> worker_parts;
          bool parallel_oom = false;
          const Status csr_alloc_st = RunAllocSafe(
              [&]() {
                worker_offsets.resize(num_active);
                worker_parts.resize(num_active);
              },
              "ranking topk shard index allocation failed",
              SC::kMemoryLimitExceeded);
          if (!csr_alloc_st.ok()) {
            parallel_oom = true;
          }
          const SpecGroup& grp = groups_[0];
          const slot_t pslot =
              grp.partition_slots.empty() ? 0 : grp.partition_slots[0];
          if (!parallel_oom) {
            std::vector<Status> p1_statuses(num_active, Status::kSuccess);
            std::vector<uint8_t> p1_oom(num_active, 0);
            RETURN_IF_FAIL(RunParallelTasks(num_active, [&](size_t aw) {
              OocQueryScope worker_scope(&ctx->ooc_metrics, &ctx->grant);
              const RankingTopKState& src_st =
                  *topk_workers_[active_wis[aw]]->topk_state;
              const size_t np = src_st.part_heaps.size();
              const Status st = RunAllocSafe(
                  [&]() -> Status {
                    std::vector<uint16_t> part_shard(np, kNoShard);
                    std::vector<size_t> counts(num_shards, 0);
                    if (shard_mode == ShardMode::kSingleInt) {
                      for (size_t pi = 0; pi < np; ++pi) {
                        if ((pi & 4095U) == 0) {
                          RETURN_IF_FAIL(ctx->CheckCancelled());
                        }
                        const auto& rows = src_st.part_heaps[pi].rows;
                        if (rows.empty()) {
                          continue;
                        }
                        uint64_t h = kNullPartHash;
                        if (src_st.use_columnar) {
                          const auto& cb = src_st.store.cols[pslot];
                          const uint32_t s = rows[0].col_slot;
                          if (cb.is_null[s] == 0) {
                            h = HashInt64(cb.i64[s]);
                          }
                        } else {
                          const Value& pv = KeyAt(rows[0].full_row, pslot);
                          if (!pv.IsNull()) {
                            h = HashInt64(pv.value.int_value);
                          }
                        }
                        const auto sh = static_cast<uint16_t>(h & mask);
                        part_shard[pi] = sh;
                        ++counts[sh];
                      }
                    } else if (shard_mode == ShardMode::kSingleVarChar) {
                      for (size_t pi = 0; pi < np; ++pi) {
                        if ((pi & 4095U) == 0) {
                          RETURN_IF_FAIL(ctx->CheckCancelled());
                        }
                        const auto& rows = src_st.part_heaps[pi].rows;
                        if (rows.empty()) {
                          continue;
                        }
                        uint64_t h = kNullPartHash;
                        if (src_st.use_columnar) {
                          const auto& cb = src_st.store.cols[pslot];
                          const uint32_t s = rows[0].col_slot;
                          if (cb.is_null[s] == 0) {
                            h = HashBytes64(cb.slices[s].View());
                          }
                        } else {
                          const Value& pv = KeyAt(rows[0].full_row, pslot);
                          if (!pv.IsNull()) {
                            h = HashBytes64(pv.RawBytesView());
                          }
                        }
                        const auto sh = static_cast<uint16_t>(h & mask);
                        part_shard[pi] = sh;
                        ++counts[sh];
                      }
                    } else {
                      const relational_detail::GroupKeyTransparentHash hasher;
                      if (!src_st.single_int_part &&
                          !src_st.single_varchar_part) {
                        size_t iter = 0;
                        for (const auto& [key_row, pi] :
                             src_st.generic_part_map) {
                          if ((iter++ & 4095U) == 0) {
                            RETURN_IF_FAIL(ctx->CheckCancelled());
                          }
                          if (pi >= np || src_st.part_heaps[pi].rows.empty()) {
                            continue;
                          }
                          const uint64_t h =
                              SplitMix64Finalizer(hasher(key_row.values_));
                          const auto sh = static_cast<uint16_t>(h & mask);
                          part_shard[pi] = sh;
                          ++counts[sh];
                        }
                      } else {
                        std::vector<Value> key_scratch(1);
                        for (size_t pi = 0; pi < np; ++pi) {
                          if ((pi & 4095U) == 0) {
                            RETURN_IF_FAIL(ctx->CheckCancelled());
                          }
                          const auto& rows = src_st.part_heaps[pi].rows;
                          if (rows.empty()) {
                            continue;
                          }
                          Value pv = src_st.use_columnar
                                         ? src_st.store.ReadValue(
                                               rows[0].col_slot, pslot)
                                         : KeyAt(rows[0].full_row, pslot);
                          key_scratch[0] =
                              relational_detail::CanonicalDistinctValue(
                                  std::move(pv));
                          const uint64_t h =
                              SplitMix64Finalizer(hasher(key_scratch));
                          const auto sh = static_cast<uint16_t>(h & mask);
                          part_shard[pi] = sh;
                          ++counts[sh];
                        }
                      }
                    }
                    auto& offs = worker_offsets[aw];
                    offs.resize(num_shards + 1);
                    size_t sum = 0;
                    for (size_t s = 0; s < num_shards; ++s) {
                      offs[s] = sum;
                      sum += counts[s];
                    }
                    offs[num_shards] = sum;
                    auto& parts = worker_parts[aw];
                    parts.resize(sum);
                    std::vector<size_t> cursor(offs.begin(),
                                               offs.begin() + num_shards);
                    for (size_t pi = 0; pi < np; ++pi) {
                      const uint16_t sh = part_shard[pi];
                      if (sh != kNoShard) {
                        parts[cursor[sh]++] = static_cast<uint32_t>(pi);
                      }
                    }
                    return Status::kSuccess;
                  },
                  "ranking topk shard scatter allocation failed",
                  SC::kMemoryLimitExceeded);
              if (!st.ok()) {
                if (st.GetCode() == SC::kMemoryLimitExceeded) {
                  p1_oom[aw] = 1;
                } else {
                  p1_statuses[aw] = st;
                }
              }
            }));
            for (const Status& st : p1_statuses) {
              if (!st.ok()) {
                worker_parts.clear();
                worker_offsets.clear();
                csr_cache.ReleaseAll();
                return st;
              }
            }
            for (uint8_t oom : p1_oom) {
              parallel_oom = parallel_oom || (oom != 0);
            }
          }

          if (!parallel_oom) {
            std::vector<std::unique_ptr<RankingTopKWorker>> shards;
            std::vector<Status> p2_statuses;
            std::vector<uint8_t> p2_oom;
            const Status sh_alloc_st = RunAllocSafe(
                [&]() {
                  shards.resize(num_shards);
                  p2_statuses.assign(num_shards, Status::kSuccess);
                  p2_oom.assign(num_shards, 0);
                },
                "ranking topk shard vector allocation failed",
                SC::kMemoryLimitExceeded);
            if (!sh_alloc_st.ok()) {
              parallel_oom = true;
            } else {
              std::atomic<bool> cancel_merge{false};
              const size_t per_shard_refill = ComputeOocGrantRefillBytes(
                  in_mem_budget_ / num_shards, size_t{16} << 10);
              RETURN_IF_FAIL(RunParallelTasks(num_shards, [&](size_t s) {
                OocQueryScope worker_scope(&ctx->ooc_metrics, &ctx->grant);
                if (cancel_merge.load(std::memory_order_relaxed)) {
                  return;
                }
                size_t shard_parts = 0;
                for (size_t aw = 0; aw < num_active; ++aw) {
                  shard_parts +=
                      worker_offsets[aw][s + 1] - worker_offsets[aw][s];
                }
                if (shard_parts == 0) {
                  return;
                }
                std::unique_ptr<RankingTopKWorker> shard;
                const Status st = RunAllocSafe(
                    [&]() -> Status {
                      shard = std::make_unique<RankingTopKWorker>();
                      shard->budget_bytes = budget_bytes_;
                      shard->in_mem_budget = in_mem_budget_;
                      shard->grant_cache.emplace(&ctx->grant, per_shard_refill);
                      shard->topk_state = MakeRankingTopKState();
                      RankingTopKState& dst = *shard->topk_state;
                      dst.order_specs = merged_order_specs;
                      if (!all_columnar) {
                        dst.store.Clear();
                        dst.use_columnar = false;
                      }
                      if (shard_mode == ShardMode::kSingleInt) {
                        dst.single_int_part = true;
                        dst.single_varchar_part = false;
                        dst.int_part_type = common_int_type;
                        dst.int_part_unsigned = false;
                      } else if (shard_mode == ShardMode::kSingleVarChar) {
                        dst.single_int_part = false;
                        dst.single_varchar_part = true;
                      } else {
                        dst.single_int_part = false;
                        dst.single_varchar_part = false;
                      }
                      size_t part_iter = 0;
                      for (size_t aw = 0; aw < num_active; ++aw) {
                        const size_t lo = worker_offsets[aw][s];
                        const size_t hi = worker_offsets[aw][s + 1];
                        if (lo == hi) {
                          continue;
                        }
                        const RankingTopKState& src_st =
                            *topk_workers_[active_wis[aw]]->topk_state;
                        for (size_t idx = lo; idx < hi; ++idx) {
                          if (cancel_merge.load(std::memory_order_relaxed)) {
                            return Status::kSuccess;
                          }
                          if ((part_iter++ & 255U) == 0) {
                            if (const Status cst = ctx->CheckCancelled();
                                !cst.ok()) {
                              cancel_merge.store(true,
                                                 std::memory_order_relaxed);
                              return cst;
                            }
                          }
                          const RankingTopKState::PartHeap& src_ph =
                              src_st.part_heaps[worker_parts[aw][idx]];
                          if (src_ph.rows.empty()) {
                            continue;
                          }
                          const RankingTopKState::Entry& rep = src_ph.rows[0];
                          RankingTopKState::PartHeap* dst_ph =
                              src_st.use_columnar
                                  ? dst.ResolvePartForStore(
                                        src_st.store, rep.col_slot,
                                        /*allow_dense_part=*/false,
                                        shard->in_mem_budget,
                                        &shard->buffered_bytes,
                                        &shard->grant_cache)
                                  : dst.ResolvePartForRow(
                                        rep.full_row,
                                        /*allow_dense_part=*/false,
                                        shard->in_mem_budget,
                                        &shard->buffered_bytes,
                                        &shard->grant_cache);
                          if (dst_ph == nullptr) {
                            p2_oom[s] = 1;
                            cancel_merge.store(true, std::memory_order_relaxed);
                            return Status::kSuccess;
                          }
                          for (size_t ei = 0; ei < src_ph.rows.size(); ++ei) {
                            if ((ei & 1023U) == 0) {
                              if (cancel_merge.load(
                                      std::memory_order_relaxed)) {
                                return Status::kSuccess;
                              }
                              if (const Status cst = ctx->CheckCancelled();
                                  !cst.ok()) {
                                cancel_merge.store(true,
                                                   std::memory_order_relaxed);
                                return cst;
                              }
                            }
                            const RankingTopKState::Entry& cand =
                                src_ph.rows[ei];
                            if (const RankingTopKState::Entry* bound =
                                    dst.RejectBound(*dst_ph);
                                bound != nullptr && !dst.PassesRejectBoundFrom(
                                                        src_st, cand, *bound)) {
                              continue;
                            }
                            if (dst.use_columnar) {
                              uint32_t new_slot = 0;
                              size_t new_str_bytes = 0;
                              bool copied = dst.store.CopySlotFrom(
                                  src_st.store, cand.col_slot, &new_slot,
                                  &new_str_bytes, &shard->buffered_bytes,
                                  shard->in_mem_budget, &shard->grant_cache);
                              if (!copied && dst.store.CanCompactArena()) {
                                dst.CompactArenaIfNeeded(&shard->buffered_bytes,
                                                         &shard->grant_cache);
                                copied = dst.store.CopySlotFrom(
                                    src_st.store, cand.col_slot, &new_slot,
                                    &new_str_bytes, &shard->buffered_bytes,
                                    shard->in_mem_budget, &shard->grant_cache);
                              }
                              if (!copied) {
                                p2_oom[s] = 1;
                                cancel_merge.store(true,
                                                   std::memory_order_relaxed);
                                return Status::kSuccess;
                              }
                              RankingTopKState::Entry dst_cand{
                                  .col_slot = new_slot,
                                  .seq = cand.seq,
                                  .row_bytes = new_str_bytes,
                                  .fast_i64 = cand.fast_i64,
                                  .fast_f64 = cand.fast_f64,
                                  .fast_kind = cand.fast_kind};
                              if (!dst.TryPushCandidate(dst_ph, &dst_cand,
                                                        &shard->buffered_bytes,
                                                        shard->in_mem_budget,
                                                        &shard->grant_cache)) {
                                dst.store.ReleaseSlot(dst_cand.col_slot,
                                                      dst_cand.row_bytes);
                                p2_oom[s] = 1;
                                cancel_merge.store(true,
                                                   std::memory_order_relaxed);
                                return Status::kSuccess;
                              }
                              dst.CompactArenaIfNeeded(&shard->buffered_bytes,
                                                       &shard->grant_cache);
                            } else {
                              RankingTopKState::Entry dst_cand;
                              dst_cand.seq = cand.seq;
                              dst_cand.full_row =
                                  src_st.use_columnar
                                      ? src_st.store.MaterializeKeyedRow(
                                            cand.col_slot, dst.base_cols,
                                            cand.seq)
                                      : cand.full_row;
                              dst_cand.row_bytes =
                                  EstimateRowMemoryBytes(dst_cand.full_row) +
                                  sizeof(RankingTopKState::Entry) - sizeof(Row);
                              dst.StampFastKey0(&dst_cand);
                              if (!dst.TryPushCandidate(dst_ph, &dst_cand,
                                                        &shard->buffered_bytes,
                                                        shard->in_mem_budget,
                                                        &shard->grant_cache)) {
                                p2_oom[s] = 1;
                                cancel_merge.store(true,
                                                   std::memory_order_relaxed);
                                return Status::kSuccess;
                              }
                            }
                          }
                        }
                      }
                      return Status::kSuccess;
                    },
                    "ranking topk shard merge allocation failed",
                    SC::kMemoryLimitExceeded);
                if (!st.ok()) {
                  if (st.GetCode() == SC::kMemoryLimitExceeded) {
                    p2_oom[s] = 1;
                  } else {
                    p2_statuses[s] = st;
                  }
                  cancel_merge.store(true, std::memory_order_relaxed);
                  return;
                }
                if (p2_oom[s] != 0) {
                  return;
                }
                shards[s] = std::move(shard);
              }));
              worker_parts.clear();
              worker_offsets.clear();
              csr_cache.ReleaseAll();
              for (const Status& st : p2_statuses) {
                if (!st.ok()) {
                  shards.clear();
                  return st;
                }
              }
              size_t total_merged_bytes = 0;
              for (size_t s = 0; s < num_shards; ++s) {
                if (p2_oom[s] != 0) {
                  parallel_oom = true;
                  break;
                }
                if (shards[s] != nullptr) {
                  total_merged_bytes = SaturatingAddSize(
                      total_merged_bytes, shards[s]->buffered_bytes);
                }
              }
              if (!parallel_oom && in_mem_budget_ > 0 &&
                  total_merged_bytes > in_mem_budget_) {
                parallel_oom = true;
              }
              if (parallel_oom) {
                // Free every shard state before its grant cache releases, then
                // fall through to the in-place serial merge on intact workers.
                shards.clear();
              } else {
                if (grant_cache_.has_value()) {
                  grant_cache_->ReleaseAll();
                }
                buffered_bytes_ = 0;
                topk_shards_.clear();
                topk_shards_.reserve(num_shards);
                for (auto& shard : shards) {
                  if (shard == nullptr || shard->topk_state == nullptr) {
                    shard.reset();
                    continue;
                  }
                  bool has_rows = false;
                  for (const auto& ph : shard->topk_state->part_heaps) {
                    if (!ph.rows.empty()) {
                      has_rows = true;
                      break;
                    }
                  }
                  if (!has_rows) {
                    shard->topk_state->ReleaseDensePart(&shard->buffered_bytes,
                                                        &shard->grant_cache);
                    shard->topk_state.reset();
                    shard.reset();
                    continue;
                  }
                  buffered_bytes_ =
                      SaturatingAddSize(buffered_bytes_, shard->buffered_bytes);
                  if (grant_cache_.has_value() &&
                      shard->grant_cache.has_value()) {
                    shard->grant_cache->FlushUnusedCache();
                    grant_cache_->Absorb(std::move(*shard->grant_cache));
                  }
                  shard->grant_cache.reset();
                  topk_shards_.push_back(std::move(shard));
                }
                if (topk_shards_.size() == 1) {
                  topk_state_ = std::move(topk_shards_[0]->topk_state);
                  topk_shards_.clear();
                }
                for (auto& w : topk_workers_) {
                  w.reset();
                }
                topk_workers_.clear();
                parallel_topk_mode_ = false;
                return Status::kSuccess;
              }
            }
          }
          worker_parts.clear();
          worker_offsets.clear();
          csr_cache.ReleaseAll();
        }
      }
    }
  }

  // Adopt largest active worker state as base, then merge remaining workers.
  auto& base = topk_workers_[largest_wi];
  topk_state_ = std::move(base->topk_state);
  buffered_bytes_ = base->buffered_bytes;
  if (grant_cache_.has_value()) {
    grant_cache_->ReleaseAll();
  }
  grant_cache_ = std::move(base->grant_cache);
  base.reset();

  if (topk_state_ != nullptr) {
    RankingTopKState* st = topk_state_.get();
    st->order_specs = std::move(merged_order_specs);
    const SpecGroup& grp = *st->group;
    const bool allow_dense_part =
        RankingTopKState::ChooseDensePartSpan(in_mem_budget_) > 0;

    for (auto& w : topk_workers_) {
      if (w != nullptr && w->grant_cache.has_value()) {
        w->grant_cache->FlushUnusedCache();
      }
    }

    for (size_t wi = 0; wi < topk_workers_.size(); ++wi) {
      auto& w = topk_workers_[wi];
      if (w == nullptr || w->topk_state == nullptr) {
        if (w != nullptr && w->grant_cache.has_value()) {
          w->grant_cache->ReleaseAll();
        }
        w.reset();
        continue;
      }
      if (st->limit == 0) {
        w->topk_state.reset();
        if (w->grant_cache.has_value()) {
          w->grant_cache->ReleaseAll();
        }
        w.reset();
        continue;
      }
      if (st->use_columnar && !w->topk_state->use_columnar) {
        if (!st->DemoteColumnarToRow(&buffered_bytes_, in_mem_budget_,
                                     &grant_cache_)) {
          RETURN_IF_FAIL(TransitionTopKToOoc(ctx));
          for (size_t rem_wi = wi; rem_wi < topk_workers_.size(); ++rem_wi) {
            RETURN_IF_FAIL(drain_worker_into_sorter(topk_workers_[rem_wi].get(),
                                                    stage0_sorter_.get()));
            topk_workers_[rem_wi].reset();
          }
          topk_workers_.clear();
          if (stage0_sorter_->Spilled()) {
            runtime_spilled_->store(true, std::memory_order_relaxed);
          }
          parallel_topk_mode_ = false;
          return Status::kSuccess;
        }
      }
      RankingTopKState* src_st = w->topk_state.get();
      auto merge_part_heap = [&](RankingTopKState::PartHeap& src_ph,
                                 size_t remaining_start_wi) -> Status {
        auto spill_remaining = [&](size_t from_ei, Row* extra_row) -> Status {
          const size_t saved_base_cols = st->base_cols;
          RETURN_IF_FAIL(TransitionTopKToOoc(ctx));
          if (extra_row != nullptr) {
            RETURN_IF_FAIL(stage0_sorter_->AddRow(std::move(*extra_row)));
          }
          for (size_t r_ei = from_ei; r_ei < src_ph.rows.size(); ++r_ei) {
            RETURN_IF_FAIL(ctx->CheckCancelled());
            Row r = src_st->use_columnar
                        ? src_st->store.MaterializeKeyedRow(
                              src_ph.rows[r_ei].col_slot, saved_base_cols,
                              src_ph.rows[r_ei].seq)
                        : std::move(src_ph.rows[r_ei].full_row);
            RETURN_IF_FAIL(stage0_sorter_->AddRow(std::move(r)));
          }
          std::vector<RankingTopKState::Entry>().swap(src_ph.rows);
          for (size_t rem_wi = remaining_start_wi;
               rem_wi < topk_workers_.size(); ++rem_wi) {
            RETURN_IF_FAIL(drain_worker_into_sorter(topk_workers_[rem_wi].get(),
                                                    stage0_sorter_.get()));
            topk_workers_[rem_wi].reset();
          }
          topk_workers_.clear();
          if (stage0_sorter_->Spilled()) {
            runtime_spilled_->store(true, std::memory_order_relaxed);
          }
          parallel_topk_mode_ = false;
          return Status::kSuccess;
        };
        for (size_t ei = 0; ei < src_ph.rows.size(); ++ei) {
          if ((ei & 1023U) == 0) {
            RETURN_IF_FAIL(ctx->CheckCancelled());
          }
          RankingTopKState::Entry& cand = src_ph.rows[ei];
          if (st->use_columnar && src_st->use_columnar) {
            RankingTopKState::PartHeap* dst_ph = st->ResolvePartForStore(
                src_st->store, cand.col_slot, allow_dense_part, in_mem_budget_,
                &buffered_bytes_, &grant_cache_);
            if (dst_ph == nullptr) {
              return spill_remaining(ei, nullptr);
            }
            if (const RankingTopKState::Entry* bound = st->RejectBound(*dst_ph);
                bound != nullptr) {
              bool keep = st->with_ties;
              bool tied = true;
              for (size_t t = 0; t < st->order_specs.size(); ++t) {
                const int c = RankingTopKState::ColumnStore::CompareSlotsAcross(
                    src_st->store, cand.col_slot, st->store, bound->col_slot,
                    grp.order_slots[t], st->order_specs[t]);
                if (c != 0) {
                  keep = (c < 0);
                  tied = false;
                  break;
                }
              }
              if (tied && !st->with_ties) {
                keep = cand.seq < bound->seq;
              }
              if (!keep) {
                continue;
              }
            }
            uint32_t new_slot = 0;
            size_t new_str_bytes = 0;
            bool copied = st->store.CopySlotFrom(
                src_st->store, cand.col_slot, &new_slot, &new_str_bytes,
                &buffered_bytes_, in_mem_budget_, &grant_cache_);
            if (!copied && st->store.CanCompactArena()) {
              st->CompactArenaIfNeeded(&buffered_bytes_, &grant_cache_);
              copied = st->store.CopySlotFrom(
                  src_st->store, cand.col_slot, &new_slot, &new_str_bytes,
                  &buffered_bytes_, in_mem_budget_, &grant_cache_);
            }
            if (!copied) {
              return spill_remaining(ei, nullptr);
            }
            RankingTopKState::Entry dst_cand{.col_slot = new_slot,
                                             .seq = cand.seq,
                                             .row_bytes = new_str_bytes,
                                             .fast_i64 = cand.fast_i64,
                                             .fast_f64 = cand.fast_f64,
                                             .fast_kind = cand.fast_kind};
            if (!st->TryPushCandidate(dst_ph, &dst_cand, &buffered_bytes_,
                                      in_mem_budget_, &grant_cache_)) {
              // The source slot still holds this row; spill it from there.
              st->store.ReleaseSlot(dst_cand.col_slot, dst_cand.row_bytes);
              return spill_remaining(ei, nullptr);
            }
            st->CompactArenaIfNeeded(&buffered_bytes_, &grant_cache_);
            continue;
          }
          if (!st->use_columnar && src_st->use_columnar) {
            cand.full_row = src_st->store.MaterializeKeyedRow(
                cand.col_slot, st->base_cols, cand.seq);
            cand.row_bytes = EstimateRowMemoryBytes(cand.full_row) +
                             sizeof(RankingTopKState::Entry) - sizeof(Row);
            st->StampFastKey0(&cand);
          }
          RankingTopKState::PartHeap* dst_ph = st->ResolvePartForRow(
              cand.full_row, allow_dense_part, in_mem_budget_, &buffered_bytes_,
              &grant_cache_);
          if (dst_ph == nullptr ||
              !st->TryPushCandidate(dst_ph, &cand, &buffered_bytes_,
                                    in_mem_budget_, &grant_cache_)) {
            return spill_remaining(ei + 1, &cand.full_row);
          }
        }
        std::vector<RankingTopKState::Entry>().swap(src_ph.rows);
        return Status::kSuccess;
      };

      if (w->topk_state->unpartitioned) {
        RETURN_IF_FAIL(merge_part_heap(w->topk_state->global_heap, wi));
        if (ooc_mode_) {
          return Status::kSuccess;
        }
      } else {
        for (auto& src_ph : w->topk_state->part_heaps) {
          RETURN_IF_FAIL(merge_part_heap(src_ph, wi));
          if (ooc_mode_) {
            return Status::kSuccess;
          }
        }
      }
      w->topk_state.reset();
      if (w->grant_cache.has_value()) {
        w->grant_cache->ReleaseAll();
      }
      w.reset();
    }
  }
  topk_workers_.clear();
  parallel_topk_mode_ = false;
  return Status::kSuccess;
}

Status OocWindowSink::ConsumeTile(PipelineContext* ctx, size_t worker_id,
                                  const TileView& input) {
  if (input.Empty()) {
    return Status::kSuccess;
  }
  const bool always_spill =
      ProcessMemoryBudget::Global().AlwaysSpillEnabled() ||
      (ctx != nullptr && ctx->grant.SpillRequested());

  if (parallel_topk_mode_) {
    if (worker_id >= topk_workers_.size()) {
      return StatusError(SC::kInvalidArgument,
                         "window topk worker_id out of range");
    }
    RankingTopKWorker* w = topk_workers_[worker_id].get();
    w->input_rows += input.Size();
    if (!w->ooc_mode && w->topk_state != nullptr) {
      return ConsumeRankingTopKState(
          ctx, input_schema_, outputs_.size(), groups_[0], input, always_spill,
          w->topk_state.get(), &w->next_seq, w->seq_step, &w->buffered_bytes,
          w->in_mem_budget, &w->grant_cache,
          [this, ctx, w]() {
            return TransitionTopKWorkerToOoc(ctx, input_schema_,
                                             outputs_.size(), groups_[0], w,
                                             runtime_spilled_);
          },
          [w]() { return w->stage0_sorter.get(); }, runtime_spilled_,
          &w->spilled);
    }
    return AppendTileRangeToSorter(
        ctx, input_schema_, input_schema_.ColumnCount() + outputs_.size(),
        groups_[0], input, 0, &w->next_seq, w->seq_step, w->stage0_sorter.get(),
        *runtime_spilled_, &w->spilled);
  }
  if (parallel_window_mode_) {
    return ConsumeParallelWindowTile(ctx, worker_id, input, always_spill);
  }

  input_rows_ += input.Size();

  if (!ooc_mode_ && ranking_topk_active_ && topk_state_ != nullptr) {
    return ConsumeRankingTopK(ctx, input, always_spill);
  }

  auto refresh_budget = [&]() noexcept {
    budget_bytes_ = LiveBudgetBytes(*ctx);
    in_mem_budget_ = budget_bytes_ > 0
                         ? std::max<size_t>(budget_bytes_, kMinWindowMemBudget)
                         : 0;
  };
  auto try_grow_for = [&](size_t current, size_t add,
                          bool check_grant_cache) -> bool {
    if (always_spill) {
      return false;
    }
    const bool fits = TryReserveWindowBytes(
        ctx, current, add,
        check_grant_cache && grant_cache_.has_value() ? &*grant_cache_
                                                      : nullptr);
    refresh_budget();
    return fits;
  };

  if (partition_stream_mode_) {
    if (stream_flush_failure_ != Status::kSuccess) {
      return stream_flush_failure_;
    }
    if (ctx == nullptr || ctx->txn == nullptr) {
      return StatusError(SC::kInvalidArgument,
                         "OocWindowSink requires non-null TransactionContext");
    }
    const SpecGroup& grp = groups_[0];
    const size_t input_width = input_schema_.ColumnCount();
    std::vector<Value> row_part_key;
    row_part_key.reserve(grp.partition_by.size());
    if (CanScanStreamPartitionTile(input, grp.partition_slots, input_width)) {
      const uint32_t n = input.Size();
      std::optional<TileArena> slice_arena;
      auto same_tile_part_row = [&](uint32_t ra, uint32_t rb) noexcept -> bool {
        const uint32_t pa = input.MapRow(ra);
        const uint32_t pb = input.MapRow(rb);
        if (pa == pb) {
          return true;
        }
        for (const slot_t slot : grp.partition_slots) {
          if (!TilePartitionKeyCellEqual(input.Col(slot), pa, pb)) {
            return false;
          }
        }
        return true;
      };
      auto extract_tile_part_key = [&](uint32_t r) {
        row_part_key.clear();
        for (const slot_t slot : grp.partition_slots) {
          row_part_key.push_back(input.ValueAt(slot, r));
        }
      };
      const bool can_use_tuples =
          ooc::TupleRowLayout::CanRepresent(input_schema_) &&
          ooc::TupleRowLayout::CanRepresent(input);
      uint32_t run_start = 0;
      while (run_start < n) {
        RETURN_IF_FAIL(ctx->CheckCancelled());
        uint32_t run_end = run_start + 1;
        while (run_end < n && same_tile_part_row(run_start, run_end)) {
          ++run_end;
        }
        const uint32_t run_len = run_end - run_start;
        if (run_start == 0) {
          extract_tile_part_key(0);
          if (have_cur_part_key_ &&
              !SamePartitionTuple(cur_part_key_, row_part_key)) {
            RETURN_IF_FAIL(FlushCurrentStreamPartition(ctx));
            have_cur_part_key_ = false;
          }
          if (!have_cur_part_key_) {
            cur_part_key_ = row_part_key;
            have_cur_part_key_ = true;
          }
        } else {
          RETURN_IF_FAIL(FlushCurrentStreamPartition(ctx));
          extract_tile_part_key(run_start);
          cur_part_key_ = row_part_key;
          have_cur_part_key_ = true;
        }
        if (cur_part_sorter_ == nullptr && cur_part_tuples_.has_value() &&
            (always_spill || !can_use_tuples)) {
          RETURN_IF_FAIL(TransitionStreamTuplesToSorter(ctx, always_spill));
        }
        bool try_tuples =
            cur_part_sorter_ == nullptr && !always_spill && can_use_tuples &&
            (cur_part_tuples_.has_value() ||
             (cur_part_rows_.empty() && run_len >= kStreamTupleMinRows));
        if (try_tuples && !cur_part_tuples_.has_value()) {
          ooc::TupleRowLayout layout;
          if (layout.Initialize(input_schema_)) {
            cur_part_tuples_.emplace(std::move(layout));
          } else {
            try_tuples = false;
          }
        }
        if (try_tuples) {
          const size_t est = static_cast<size_t>(run_len) *
                             cur_part_tuples_->Layout().RowWidth();
          if (!try_grow_for(cur_part_bytes_, est, true)) {
            RETURN_IF_FAIL(TransitionStreamTuplesToSorter(ctx, always_spill));
          } else {
            TileView run_tile = input;
            if (run_start != 0 || run_end != n) {
              if (!slice_arena.has_value()) {
                slice_arena.emplace(nullptr,
                                    TileArenaBilling::kExternallyAccounted,
                                    size_t{8} << 10);
              } else {
                slice_arena->Reset();
              }
              RETURN_IF_FAIL(
                  run_tile.SliceInPlace(run_start, run_len, *slice_arena));
            }
            const size_t before_bytes = cur_part_tuples_->MemoryBytes();
            const StatusOr<bool> appended = RunAllocSafeWithRollback(
                [&]() -> StatusOr<bool> {
                  return cur_part_tuples_->AppendTile(run_tile);
                },
                [&]() noexcept {
                  cur_part_tuples_->Clear();
                  cur_part_bytes_ = 0;
                  if (grant_cache_.has_value()) {
                    grant_cache_->ReleaseAll();
                  }
                },
                "window stream partition tuple append allocation failed",
                SC::kMemoryLimitExceeded);
            if (!appended.HasValue()) {
              return appended.GetStatus();
            }
            if (appended.Value()) {
              const size_t after_bytes = cur_part_tuples_->MemoryBytes();
              const size_t actual = after_bytes >= before_bytes
                                        ? (after_bytes - before_bytes)
                                        : 0;
              if (grant_cache_.has_value()) {
                if (actual > est) {
                  const size_t extra = actual - est;
                  if (!grant_cache_->Reserve(extra) &&
                      !(ctx->TryGrowOperatorBudget(0, extra) &&
                        (refresh_budget(), grant_cache_->Reserve(extra)))) {
                    cur_part_bytes_ += est;
                    RETURN_IF_FAIL(
                        TransitionStreamTuplesToSorter(ctx, always_spill));
                    run_start = run_end;
                    continue;
                  }
                } else if (est > actual) {
                  grant_cache_->Release(est - actual);
                }
              }
              cur_part_bytes_ += actual;
              refresh_budget();
              if (in_mem_budget_ > 0 && cur_part_bytes_ > in_mem_budget_ &&
                  !try_grow_for(cur_part_bytes_, 0, false)) {
                RETURN_IF_FAIL(
                    TransitionStreamTuplesToSorter(ctx, always_spill));
              }
              run_start = run_end;
              continue;
            }
            if (grant_cache_.has_value()) {
              grant_cache_->Release(est);
            }
            RETURN_IF_FAIL(TransitionStreamTuplesToSorter(ctx, always_spill));
          }
        }
        if (cur_part_sorter_ == nullptr) {
          const size_t run_bytes =
              EstimateTileRangeRowBytes(input, run_start, run_end);
          if (always_spill || !try_grow_for(cur_part_bytes_, run_bytes, true)) {
            RETURN_IF_FAIL(StartSorterFromBufferedRows(
                ctx, budget_bytes_, always_spill, &cur_part_rows_,
                &cur_part_bytes_, &cur_part_sorter_));
          } else {
            const size_t prev_size = cur_part_rows_.size();
            RETURN_IF_FAIL(RunAllocSafeWithRollback(
                [&]() -> Status {
                  ReserveGeometric(cur_part_rows_, run_len);
                  for (uint32_t r = run_start; r < run_end; ++r) {
                    cur_part_rows_.push_back(input.RowAt(r));
                  }
                  return Status::kSuccess;
                },
                [&]() noexcept {
                  cur_part_rows_.resize(prev_size);
                  if (grant_cache_.has_value()) {
                    grant_cache_->Release(run_bytes);
                  }
                },
                "window stream partition row allocation failed",
                SC::kMemoryLimitExceeded,
                "window stream partition row buffer is too large"));
            cur_part_bytes_ += run_bytes;
            run_start = run_end;
            continue;
          }
        }
        for (uint32_t r = run_start; r < run_end; ++r) {
          if (((r - run_start) & 4095U) == 0) {
            RETURN_IF_FAIL(ctx->CheckCancelled());
          }
          RETURN_IF_FAIL(AppendKeyedRow(ctx, input.RowAt(r), next_seq_++, grp,
                                        cur_part_sorter_.get()));
        }
        if (cur_part_sorter_->Spilled()) {
          runtime_spilled_->store(true, std::memory_order_relaxed);
        }
        run_start = run_end;
      }
      return Status::kSuccess;
    }
    if (cur_part_sorter_ == nullptr && cur_part_tuples_.has_value()) {
      RETURN_IF_FAIL(TransitionStreamTuplesToSorter(ctx, always_spill));
    }
    for (uint32_t r = 0; r < input.Size(); ++r) {
      if ((r & 4095U) == 0) {
        RETURN_IF_FAIL(ctx->CheckCancelled());
      }
      Row row = input.RowAt(r);
      row_part_key.clear();
      for (size_t i = 0; i < grp.partition_by.size(); ++i) {
        const slot_t slot = grp.partition_slots[i];
        if (slot < input_width && slot < row.Count()) {
          row_part_key.push_back(row[slot]);
        } else {
          ASSIGN_OR_RETURN(Value, kv,
                           EvalWindowExpr(grp.partition_by[i], row,
                                          input_schema_, ctx->txn));
          row_part_key.push_back(std::move(kv));
        }
      }
      if (have_cur_part_key_ &&
          !SamePartitionTuple(cur_part_key_, row_part_key)) {
        RETURN_IF_FAIL(FlushCurrentStreamPartition(ctx));
        have_cur_part_key_ = false;
      }
      if (!have_cur_part_key_) {
        cur_part_key_ = row_part_key;
        have_cur_part_key_ = true;
      }
      const size_t rb = EstimateRowMemoryBytes(row);
      if (cur_part_sorter_ == nullptr &&
          (always_spill || !try_grow_for(cur_part_bytes_, rb, true))) {
        RETURN_IF_FAIL(StartSorterFromBufferedRows(
            ctx, budget_bytes_, always_spill, &cur_part_rows_, &cur_part_bytes_,
            &cur_part_sorter_));
      }
      if (cur_part_sorter_ != nullptr) {
        RETURN_IF_FAIL(AppendKeyedRow(ctx, std::move(row), next_seq_++, grp,
                                      cur_part_sorter_.get()));
        if (cur_part_sorter_->Spilled()) {
          runtime_spilled_->store(true, std::memory_order_relaxed);
        }
      } else {
        cur_part_rows_.push_back(std::move(row));
        cur_part_bytes_ += rb;
      }
    }
    return Status::kSuccess;
  }

  if (!ooc_mode_ && tuple_partitioner_ == nullptr &&
      in_mem_tuples_.has_value()) {
    const size_t est_bytes = input.Size() * in_mem_tuples_->Layout().RowWidth();
    if (always_spill || !try_grow_for(buffered_bytes_, est_bytes, true)) {
      // The partition or row path below takes this tile.
      RETURN_IF_FAIL(SpillBufferedTuples(ctx));
    } else {
      const size_t before_bytes = in_mem_tuples_->MemoryBytes();
      // A throwing append leaves partial rows behind, so drop the buffered
      // tuples and every charge they hold (as the parallel path does).
      const StatusOr<bool> appended = RunAllocSafeWithRollback(
          [&]() -> StatusOr<bool> { return in_mem_tuples_->AppendTile(input); },
          [&]() noexcept {
            in_mem_tuples_->Clear();
            buffered_bytes_ = 0;
            if (grant_cache_.has_value()) {
              grant_cache_->ReleaseAll();
            }
          },
          "window tuple append allocation failed", SC::kMemoryLimitExceeded);
      if (!appended.HasValue()) {
        return appended.GetStatus();
      }
      if (appended.Value()) {
        const size_t actual_delta =
            in_mem_tuples_->MemoryBytes() >= before_bytes
                ? (in_mem_tuples_->MemoryBytes() - before_bytes)
                : 0;
        if (grant_cache_.has_value()) {
          if (actual_delta > est_bytes) {
            const size_t extra = actual_delta - est_bytes;
            if (!grant_cache_->Reserve(extra) &&
                !(ctx->TryGrowOperatorBudget(0, extra) &&
                  (refresh_budget(), grant_cache_->Reserve(extra)))) {
              buffered_bytes_ += est_bytes;
              RETURN_IF_FAIL(SpillBufferedTuples(ctx));
              return Status::kSuccess;
            }
          } else if (est_bytes > actual_delta) {
            grant_cache_->Release(est_bytes - actual_delta);
          }
        }
        buffered_bytes_ += actual_delta;
        refresh_budget();
        if (buffered_bytes_ > in_mem_budget_ &&
            !try_grow_for(buffered_bytes_, 0, false)) {
          RETURN_IF_FAIL(SpillBufferedTuples(ctx));
        }
        return Status::kSuccess;
      }
      if (grant_cache_.has_value()) {
        grant_cache_->Release(est_bytes);
      }
      RETURN_IF_FAIL(MaterializeTuplesToRows());
    }
  }
  if (tuple_partitioner_ != nullptr) {
    if (ooc::TupleRowLayout::CanRepresent(input)) {
      return tuple_partitioner_->AddTile(input);
    }
    RETURN_IF_FAIL(AbandonPartitionSpill(ctx));
  }

  // OocWindowSink buffers materialized `Row` objects in `in_mem_rows_`, which
  // are 4-8x larger than packed columnar `TileView` storage; charge the
  // materialized row footprint so tight grants trigger `TransitionToOoc`
  // before over-allocating.
  const size_t chunk_bytes = EstimateTileRangeRowBytes(input, 0, input.Size());
  if (!ooc_mode_ &&
      (always_spill || !try_grow_for(buffered_bytes_, chunk_bytes, true))) {
    RETURN_IF_FAIL(TransitionToOoc(ctx));
  }

  if (!ooc_mode_) {
    const size_t prev_size = in_mem_rows_.size();
    RETURN_IF_FAIL(RunAllocSafeWithRollback(
        [&]() -> Status {
          if (in_mem_rows_.capacity() == 0) {
            in_mem_rows_.reserve(input.Size());
          }
          for (uint32_t r = 0; r < input.Size(); ++r) {
            in_mem_rows_.push_back(input.RowAt(r));
          }
          return Status::kSuccess;
        },
        [&]() {
          in_mem_rows_.resize(prev_size);
          if (grant_cache_.has_value()) {
            grant_cache_->Release(chunk_bytes);
          }
        },
        "window in-memory input allocation failed", SC::kMemoryLimitExceeded,
        "window in-memory input is too large"));
    buffered_bytes_ += chunk_bytes;
    return Status::kSuccess;
  }

  if (groups_.empty()) {
    return passthrough_store_->AppendTile(input);
  }

  return AppendTileRangeToSorter(
      ctx, input_schema_, input_schema_.ColumnCount() + outputs_.size(),
      groups_[0], input, 0, &next_seq_, /*seq_step=*/1, stage0_sorter_.get(),
      *runtime_spilled_);
}

StatusOr<std::shared_ptr<PipelineSource>> OocWindowSink::Finalize(
    PipelineContext* ctx) {
  if ((parallel_topk_mode_ || parallel_window_mode_) && !combined_) {
    RETURN_IF_FAIL(Combine(ctx));
  }
  if (partition_stream_mode_) {
    if (stream_flush_failure_ != Status::kSuccess) {
      return stream_flush_failure_;
    }
    if (have_cur_part_key_) {
      RETURN_IF_FAIL(FlushCurrentStreamPartition(ctx));
      have_cur_part_key_ = false;
    }
    grant_cache_.reset();
    if (streamed_output_store_ == nullptr) {
      return std::make_shared<WindowBufferedSource>(
          output_schema_, std::vector<Row>{}, std::move(consumer_guard_),
          std::nullopt, outputs_.size(), "Window");
    }
    RETURN_IF_FAIL(streamed_output_store_->Seal());
    if (streamed_output_store_->Spilled()) {
      runtime_spilled_->store(true, std::memory_order_relaxed);
    }
    return std::make_shared<WindowPassthroughSpillSource>(
        std::move(streamed_output_store_), std::move(consumer_guard_),
        outputs_.size(), runtime_spilled_, runtime_partitions_,
        runtime_peak_resident_rows_);
  }
  if (partition_leaves_.has_value()) {
    PartitionLeafSet leaves = std::move(*partition_leaves_);
    partition_leaves_.reset();
    return MakePartitionSource(ctx, std::move(leaves));
  }
  if (tuple_partitioner_ != nullptr) {
    PartitionLeafSet leaves(&ctx->spill_store);
    RETURN_IF_FAIL(tuple_partitioner_->Finalize(&leaves));
    tuple_partitioner_.reset();
    return MakePartitionSource(ctx, std::move(leaves));
  }

  // Fast in-memory path when all input stayed well within B_op / 2.
  if (!ooc_mode_) {
    if (ranking_topk_active_ &&
        (topk_state_ != nullptr || !topk_shards_.empty())) {
      return FinalizeRankingTopK(ctx);
    }
    if (in_mem_tuples_.has_value()) {
      bool handled = false;
      ASSIGN_OR_RETURN(std::shared_ptr<PipelineSource>, tuple_src,
                       TryFinalizeTupleWindow(ctx, &handled));
      if (handled) {
        return tuple_src;
      }
      // Too large to finalize in memory: finish each hash partition on the
      // tuple path instead of sorting every row.
      if (partition_spill_ok_ && tuple_finalize_needs_memory_ &&
          !in_mem_tuples_->Empty()) {
        PartitionLeafSet leaves(&ctx->spill_store);
        RETURN_IF_FAIL(PartitionBufferedTuples(ctx, &leaves));
        return MakePartitionSource(ctx, std::move(leaves));
      }
      RETURN_IF_FAIL(MaterializeTuplesToRows());
    }
    bool output_exceeded_budget = false;
    if (!in_mem_rows_.empty() && !groups_.empty()) {
      if (ctx == nullptr || ctx->txn == nullptr) {
        return StatusError(
            SC::kInvalidArgument,
            "OocWindowSink requires non-null TransactionContext");
      }
      RETURN_IF_FAIL(EvaluateWindowOutputsWithinBudget(
          *ctx->txn, input_schema_, outputs_, &in_mem_rows_, &buffered_bytes_,
          budget_bytes_, &grant_cache_, &output_exceeded_budget));
    }
    if (!output_exceeded_budget) {
      RecordPeakRows(*runtime_peak_resident_rows_, in_mem_rows_.size());
      if (!in_mem_rows_.empty()) {
        runtime_partitions_->store(1, std::memory_order_relaxed);
      }
      return std::make_shared<WindowBufferedSource>(
          output_schema_, std::move(in_mem_rows_), std::move(consumer_guard_),
          std::move(grant_cache_), outputs_.size(), "Window");
    }
    RETURN_IF_FAIL(TransitionToOoc(ctx));
  }

  if (groups_.empty()) {
    grant_cache_.reset();
    RETURN_IF_FAIL(passthrough_store_->Seal());
    if (passthrough_store_->Spilled()) {
      runtime_spilled_->store(true, std::memory_order_relaxed);
    }
    return std::make_shared<WindowPassthroughSpillSource>(
        std::move(passthrough_store_), std::move(consumer_guard_));
  }

  // OOC streaming multi-pass window execution.
  if (ctx == nullptr || ctx->txn == nullptr) {
    return StatusError(SC::kInvalidArgument,
                       "OocWindowSink requires a TransactionContext");
  }
  if (!stage0_sorter_) {
    return StatusError(SC::kInvalidArgument,
                       "window input sorter already consumed");
  }
  RETURN_IF_FAIL(stage0_sorter_->Finish());
  std::unique_ptr<ExternalSorter> cur_sorter = std::move(stage0_sorter_);
  // Keep cur_sorter alive in stage0_sorter_ if a transient error aborts pass 0
  // before cur_sorter is replaced by a downstream sorter, so a retry does not
  // lose the input sorter.
  bool restore_stage0_on_exit = true;
  const ScopeExit stage0_guard([&]() noexcept {
    if (restore_stage0_on_exit && cur_sorter != nullptr &&
        stage0_sorter_ == nullptr) {
      stage0_sorter_ = std::move(cur_sorter);
    }
  });
  if (cur_sorter->Spilled()) {
    runtime_spilled_->store(true, std::memory_order_relaxed);
  }

  const size_t input_width = input_schema_.ColumnCount();
  const size_t base_cols = input_width + outputs_.size();
  const size_t half_budget =
      std::max<size_t>(kMinWindowMemBudget, budget_bytes_ / 2);

  const SpecGroup& last_group = groups_.back();
  const bool maybe_reordered = groups_.size() > 1 ||
                               !last_group.partition_by.empty() ||
                               !last_group.order_by.empty();
  const bool restore_order = preserve_input_order_ && maybe_reordered;
  std::unique_ptr<ExternalSorter> pre_restore_sorter;
  if (restore_order && groups_.size() >= 2 &&
      CanReusePartitionPrefix(groups_[groups_.size() - 2], last_group,
                              input_width)) {
    ASSIGN_OR_RETURN(std::unique_ptr<ExternalSorter>, r,
                     MakeWindowRestoreSorter(
                         ctx, base_cols, half_budget,
                         ProcessMemoryBudget::Global().AlwaysSpillEnabled()));
    pre_restore_sorter = std::move(r);
  }
  bool last_evaluated = false;
  RETURN_IF_FAIL(AdvanceWindowGroupChain(
      ctx, input_schema_, input_width, base_cols, groups_, half_budget,
      ProcessMemoryBudget::Global().AlwaysSpillEnabled(), runtime_spilled_,
      runtime_partitions_, runtime_peak_resident_rows_, &cur_sorter,
      &restore_stage0_on_exit, pre_restore_sorter.get(), &last_evaluated));

  if (restore_order) {
    std::unique_ptr<ExternalSorter> restore_sorter =
        std::move(pre_restore_sorter);
    if (!last_evaluated) {
      if (restore_sorter == nullptr) {
        ASSIGN_OR_RETURN(
            std::unique_ptr<ExternalSorter>, r,
            MakeWindowRestoreSorter(
                ctx, base_cols, half_budget,
                ProcessMemoryBudget::Global().AlwaysSpillEnabled()));
        restore_sorter = std::move(r);
      }
      restore_stage0_on_exit = false;
      RETURN_IF_FAIL(DrainSortedGroupIntoSorter(
          *ctx, input_schema_, input_width, base_cols, cur_sorter.get(),
          last_group, half_budget, runtime_spilled_, runtime_partitions_,
          runtime_peak_resident_rows_, std::nullopt, restore_sorter.get()));
      cur_sorter.reset();
    }
    RETURN_IF_FAIL(restore_sorter->Finish());
    if (restore_sorter->Spilled()) {
      runtime_spilled_->store(true, std::memory_order_relaxed);
    }
    return std::make_shared<WindowRestoredOrderSource>(
        output_schema_, outputs_.size(), std::move(restore_sorter),
        std::move(consumer_guard_), runtime_spilled_, runtime_partitions_,
        runtime_peak_resident_rows_);
  }

  return std::make_shared<OocWindowStreamSource>(
      input_schema_, output_schema_, outputs_.size(), std::move(cur_sorter),
      last_group, budget_bytes_, std::move(consumer_guard_), runtime_spilled_,
      runtime_partitions_, runtime_peak_resident_rows_);
}

std::optional<PartitionChainParticipant>
OocWindowSink::DescribePartitionChainParticipant(
    const OocHashJoinContext* /*absorbed_join_ctx*/) const {
  if (preserve_input_order_ || input_partition_ordered_ || outputs_.empty() ||
      input_schema_.ColumnCount() == 0 ||
      input_schema_.ColumnCount() + outputs_.size() !=
          output_schema_.ColumnCount()) {
    return std::nullopt;
  }
  std::vector<const WindowFunctionCallExpression*> calls;
  calls.reserve(outputs_.size());
  for (const NamedExpression& item : outputs_) {
    if (!item.expression ||
        item.expression->Type() != TypeTag::kWindowFunctionExp) {
      return std::nullopt;
    }
    calls.push_back(&item.expression->AsWindowFunctionCallExpression());
  }
  const std::vector<Expression>* parts =
      relational_detail::FindSharedPartitionKey(calls);
  if (parts == nullptr || parts->empty()) {
    return std::nullopt;
  }
  for (const WindowFunctionCallExpression* call : calls) {
    if (call->partition_by.size() != parts->size()) {
      return std::nullopt;
    }
    for (size_t k = 0; k < parts->size(); ++k) {
      if (CollationOfExpression(call->partition_by[k]) !=
          CollationOfExpression((*parts)[k])) {
        return std::nullopt;
      }
    }
  }
  std::optional<size_t> ranking_limit_idx;
  if (ranking_limit_.has_value()) {
    for (size_t i = 0; i < calls.size(); ++i) {
      if (calls[i]->function == ranking_function_ &&
          HighRankingLimit::Supports(outputs_, i, *ranking_limit_,
                                     &input_schema_)) {
        ranking_limit_idx = i;
        break;
      }
    }
    if (!ranking_limit_idx.has_value()) {
      return std::nullopt;
    }
  }

  PartitionChainParticipant part;
  part.input_schema = input_schema_;
  part.in_keys.reserve(parts->size());
  part.out_keys.reserve(parts->size());
  for (const Expression& expr : *parts) {
    if (!expr || expr->Type() != TypeTag::kColumnValue ||
        ContainsParameterSlot(expr)) {
      return std::nullopt;
    }
    const int off = input_schema_.Offset(expr->AsColumnValue().GetColumnName());
    if (off < 0 || std::cmp_greater_equal(off, input_schema_.ColumnCount()) ||
        std::cmp_greater_equal(off, output_schema_.ColumnCount())) {
      return std::nullopt;
    }
    const auto slot = static_cast<slot_t>(off);
    const Column& in_col = input_schema_.GetColumn(slot);
    const Column& out_col = output_schema_.GetColumn(slot);
    if (in_col.Type() == ValueType::kNull || in_col.IsVector() ||
        in_col.Type() != out_col.Type() ||
        in_col.IsUnsigned() != out_col.IsUnsigned()) {
      return std::nullopt;
    }
    const Collation expr_coll = CollationOfExpression(expr);
    const Collation in_coll = static_cast<Collation>(in_col.GetCollation());
    const Collation out_coll = static_cast<Collation>(out_col.GetCollation());
    const bool any_ci = expr_coll == Collation::kCaseInsensitive ||
                        in_coll == Collation::kCaseInsensitive ||
                        out_coll == Collation::kCaseInsensitive;
    const bool any_bin = expr_coll == Collation::kBinary ||
                         in_coll == Collation::kBinary ||
                         out_coll == Collation::kBinary;
    if (any_ci && any_bin) {
      return std::nullopt;
    }
    const Collation eff_coll = any_ci    ? Collation::kCaseInsensitive
                               : any_bin ? Collation::kBinary
                                         : in_coll;
    const PartitionKeyColumn pk{
        .slot = slot,
        .type = in_col.Type(),
        .is_unsigned = in_col.IsUnsigned(),
        .collation = eff_coll,
    };
    part.in_keys.push_back(pk);
    part.out_keys.push_back(pk);
  }

  part.estimated_working_set_bytes =
      std::max<size_t>(size_t{256} << 10, PreferredGrantBytes(1));
  Schema in_schema = input_schema_;
  Schema out_schema = output_schema_;
  std::vector<NamedExpression> outputs = outputs_;
  const bool spill_capable = spill_capable_plan_;
  const size_t plan_budget = plan_memory_budget_bytes_;
  const std::optional<size_t> rank_limit = ranking_limit_;
  part.factory =
      [in_schema = std::move(in_schema), out_schema = std::move(out_schema),
       outputs = std::move(outputs), spill_capable, plan_budget,
       ranking_limit_idx, rank_limit](
          PipelineContext* /*ctx*/, size_t /*partition_id*/,
          bool /*skew_fallback*/) -> StatusOr<std::shared_ptr<PipelineSink>> {
    auto s = std::make_shared<OocWindowSink>(
        in_schema, out_schema, outputs, /*preserve_input_order=*/false,
        spill_capable, plan_budget, /*input_partition_ordered=*/false);
    if (rank_limit.has_value() && ranking_limit_idx.has_value() &&
        !s->TryEnableRankingLimit(*ranking_limit_idx, *rank_limit)) {
      return StatusError(SC::kInvalidArgument,
                         "failed to enable ranking limit on L12 window sink");
    }
    return std::shared_ptr<PipelineSink>(std::move(s));
  };
  return part;
}

bool OocWindowSink::Spilled() const noexcept {
  if (runtime_spilled_->load(std::memory_order_relaxed) ||
      (stage0_sorter_ != nullptr && stage0_sorter_->Spilled()) ||
      (cur_part_sorter_ != nullptr && cur_part_sorter_->Spilled()) ||
      (streamed_output_store_ != nullptr &&
       streamed_output_store_->Spilled())) {
    return true;
  }
  for (const auto& w : topk_workers_) {
    if (w != nullptr && (w->spilled || (w->stage0_sorter != nullptr &&
                                        w->stage0_sorter->Spilled()))) {
      return true;
    }
  }
  for (const auto& w : window_workers_) {
    if (w != nullptr &&
        (w->spilled || (w->sorter != nullptr && w->sorter->Spilled()))) {
      return true;
    }
  }
  return false;
}

std::string OocWindowSink::Describe() const {
  return "WindowExecutor(outputs=" + std::to_string(outputs_.size()) + ")";
}

void OocWindowSink::Explain(std::ostream& out, int indent) const {
  DumpExplain(out, indent);
}

void OocWindowSink::DumpExplain(std::ostream& out, int indent) const {
  DumpWindowExplainStats(out, indent, outputs_.size(), Spilled(),
                         runtime_partitions_, runtime_peak_resident_rows_);
  const uint64_t tuple_partitions =
      runtime_tuple_partitions_->load(std::memory_order_relaxed);
  if (tuple_partitions > 0) {
    out << std::string(static_cast<size_t>(std::max(0, indent)) + 2, ' ')
        << "TuplePartitionSpill(partitions=" << tuple_partitions
        << ", row_fallbacks="
        << runtime_row_fallbacks_->load(std::memory_order_relaxed) << ")\n";
  }
}

}  // namespace tinylamb
