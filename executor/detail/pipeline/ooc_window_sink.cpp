/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <array>
#include <atomic>
#include <cctype>
#include <charconv>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <limits>
#include <memory>
#include <new>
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
#include "common/hash.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/extended_float.hpp"
#include "common/platform/int128_conversion.hpp"
#include "common/spill/spill_store.hpp"
#include "common/status_or.hpp"
#include "database/transaction_context.hpp"
#include "executor/data_chunk.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/ooc/alloc_safe.hpp"
#include "executor/detail/ooc/chunk_codec.hpp"
#include "executor/detail/ooc/external_sorter.hpp"
#include "executor/detail/ooc/spillable_store.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "executor/detail/relational_sort_limit.hpp"
#include "executor/detail/window_eval.hpp"
#include "expression/binary_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/collation.hpp"
#include "expression/constant_value.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/interval_expression.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "page/row_position.hpp"
#include "transaction/transaction.hpp"
#include "type/collation.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"
#include "type/row.hpp"
#include "type/row_block_codec.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
namespace {

constexpr size_t kWindowBlockTargetBytes = 32768;
constexpr size_t kMinWindowMemBudget = 16384;

void RecordPeakRows(std::atomic<size_t>& peak, size_t rows) {
  size_t previous = peak.load(std::memory_order_relaxed);
  while (previous < rows && !peak.compare_exchange_weak(
                                previous, rows, std::memory_order_relaxed)) {
  }
}

[[nodiscard]] constexpr bool WillAddExceed(size_t a, size_t b,
                                           size_t limit) noexcept {
  return limit > 0 && (a > limit || b > limit - a);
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
    return StatusError(StatusCode::kNotExists,
                       "column not found in EvalWindowExpr: " + col.ToString());
  }
  return expr->TryEvaluate(row, schema);
}

bool SamePartitionTuple(const std::vector<Value>& a,
                        const std::vector<Value>& b) noexcept {
  if (a.size() != b.size()) {
    return false;
  }
  for (size_t i = 0; i < a.size(); ++i) {
    if (!EqualUnderCollation(a[i], b[i])) {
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

bool IsCountStarCall(const WindowFunctionCallExpression& window) {
  return window.function == "COUNT" && window.args.size() == 1 &&
         window.args[0] != nullptr &&
         window.args[0]->Type() == TypeTag::kColumnValue &&
         window.args[0]->AsColumnValue().GetColumnName().name == "*";
}

double NumericValueOf(const Value& value) noexcept {
  if (value.type == ValueType::kDouble) {
    return value.value.double_value;
  }
  if (value.type == ValueType::kNumeric) {
    return value.value.numeric_value.ToDouble();
  }
  if (value.type == ValueType::kInt64) {
    return value.IsUnsigned() ? static_cast<double>(static_cast<uint64_t>(
                                    value.value.int_value))
                              : static_cast<double>(value.value.int_value);
  }
  return std::numeric_limits<double>::quiet_NaN();
}

// Widen an INT64/UINT64 key without going through `double`, so 2^63-ish
// values keep their exact magnitude and ordering. Mirrors window_eval's
// FrameNumericOf (the canonical RANGE frame arithmetic).
platform::ExtendedFloat FrameNumericOf(const Value& value) noexcept {
  if (value.type == ValueType::kInt64) {
    return value.IsUnsigned()
               ? static_cast<platform::ExtendedFloat>(
                     static_cast<uint64_t>(value.value.int_value))
               : static_cast<platform::ExtendedFloat>(value.value.int_value);
  }
  return static_cast<platform::ExtendedFloat>(NumericValueOf(value));
}

std::string WindowOrderTermsKey(const std::vector<Expression>& partition_by,
                                const std::vector<WindowOrderTerm>& order_by) {
  auto collation_tag = [](Collation c) -> const char* {
    return c == Collation::kCaseInsensitive ? "@ci" : "";
  };
  std::string key;
  key += "P[";
  for (size_t i = 0; i < partition_by.size(); ++i) {
    if (i > 0) {
      key += ", ";
    }
    key += partition_by[i] ? partition_by[i]->ToString() : "";
    key += collation_tag(CollationOfExpression(partition_by[i]));
  }
  key += "]O[";
  for (size_t i = 0; i < order_by.size(); ++i) {
    if (i > 0) {
      key += ", ";
    }
    const WindowOrderTerm& t = order_by[i];
    key += t.expression ? t.expression->ToString() : "";
    key += collation_tag(CollationOfExpression(t.expression));
    key += t.ascending ? " ASC" : " DESC";
    if (t.nulls_first.has_value()) {
      key += *t.nulls_first ? " NF" : " NL";
    }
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

  ~SegmentRowWriter() {
    if (cache_.has_value()) {
      cache_->ReleaseAll();
    }
  }

  Status Append(const Row& row) {
    const size_t row_bytes = EstimateRowMemoryBytes(row);
    bool reserved = false;
    RETURN_IF_FAIL(EnsureCapacityForRow(row_bytes, &reserved));
    const Status st = RunAllocSafeWithRollback(
        [&]() -> Status {
          pending_.push_back(row);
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

  Status Append(Row&& row) {
    const size_t row_bytes = EstimateRowMemoryBytes(row);
    bool reserved = false;
    RETURN_IF_FAIL(EnsureCapacityForRow(row_bytes, &reserved));
    const Status st = RunAllocSafeWithRollback(
        [&]() -> Status {
          pending_.push_back(std::move(row));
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
        *reserved_out = cache_->Reserve(row_bytes);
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
    cached_rows_.clear();
    cached_block_first_row_ = std::numeric_limits<uint64_t>::max();
    cached_block_row_count_ = 0;
    next_block_first_row_ = std::numeric_limits<uint64_t>::max();
    next_block_offset_ = 0;
    next_block_valid_ = false;
    uint64_t next_row = 0;
    // Build a bounded sparse block directory from row-block headers only.
    // Capping at 8192 entries (~192 KiB max) keeps memory strictly O(1) while
    // eliminating stride-doubling on partitions up to millions of rows, and
    // ReadAt streams sequential next blocks in O(1) with zero seeks (`OOC-11`).
    static constexpr size_t kMaxBlockEntries = 8192;
    size_t stride = 1;
    size_t block_idx = 0;
    std::array<uint32_t, 2> header{0, 0};
    RETURN_IF_FAIL(RunAllocSafeWithRollback(
        [&]() -> Status {
          blocks_.reserve(std::min<size_t>(kMaxBlockEntries, 64));
          while (!reader_.Eof()) {
            if ((block_idx & 4095U) == 0) {
              RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
            }
            const uint64_t off = reader_.Offset();
            RETURN_IF_FAIL(reader_.ReadExact(header.data(), sizeof(header)));
            const uint32_t row_count = header[0];
            const uint32_t payload_bytes = header[1];
            if (payload_bytes > reader_.Remaining() ||
                row_count > payload_bytes / sizeof(uint32_t)) {
              return StatusError(StatusCode::kCorrupt,
                                 "truncated row block payload");
            }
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
            RETURN_IF_FAIL(reader_.Seek(off + sizeof(header) + payload_bytes));
          }
          return Status::kSuccess;
        },
        [&]() { std::vector<BlockEntry>().swap(blocks_); }));
    total_rows_ = next_row;
    return Status::kSuccess;
  }

  Status ReadAt(uint64_t row_idx, Row* out) {
    if (row_idx >= total_rows_) {
      return StatusError(StatusCode::kInvalidArgument,
                         "SegmentIndexedReader row index out of range");
    }
    if (cached_block_row_count_ > 0 && row_idx >= cached_block_first_row_ &&
        row_idx < cached_block_first_row_ + cached_block_row_count_) {
      *out =
          cached_rows_[static_cast<size_t>(row_idx - cached_block_first_row_)];
      return Status::kSuccess;
    }
    // O(1) zero-seek sequential advance: when the caller steps from the end of
    // block K straight into block K+1, `reader_` is already parked at the start
    // of block K+1 so we stream it directly without seeking or re-scanning.
    if (next_block_valid_ && row_idx == next_block_first_row_ &&
        reader_.Offset() == next_block_offset_) {
      uint64_t cur_first_row = next_block_first_row_;
      cached_rows_.clear();
      cached_block_first_row_ = std::numeric_limits<uint64_t>::max();
      cached_block_row_count_ = 0;
      next_block_valid_ = false;
      while (!reader_.Eof()) {
        ASSIGN_OR_RETURN(bool, got_block,
                         ReadRowBlock(&reader_, &cached_rows_, &scratch_));
        if (!got_block) {
          return StatusError(
              StatusCode::kCorrupt,
              "SegmentIndexedReader failed to read sequential block");
        }
        if (cached_rows_.empty()) {
          continue;
        }
        cached_block_first_row_ = cur_first_row;
        cached_block_row_count_ = cached_rows_.size();
        next_block_first_row_ = cur_first_row + cached_rows_.size();
        next_block_offset_ = reader_.Offset();
        next_block_valid_ = !reader_.Eof();
        *out = cached_rows_[0];
        return Status::kSuccess;
      }
      return StatusError(StatusCode::kCorrupt,
                         "SegmentIndexedReader sequential advance hit EOF");
    }
    auto it = std::upper_bound(blocks_.begin(), blocks_.end(), row_idx,
                               [](uint64_t target, const BlockEntry& b) {
                                 return target < b.first_row;
                               });
    if (it == blocks_.begin()) {
      return StatusError(StatusCode::kCorrupt,
                         "SegmentIndexedReader block directory lookup failed");
    }
    --it;
    uint64_t cur_off = it->offset;
    uint64_t cur_first_row = it->first_row;
    next_block_valid_ = false;
    RETURN_IF_FAIL(reader_.Seek(cur_off));
    // Advance past intermediate blocks (header-only) until the block
    // containing `row_idx` is reached.
    std::array<uint32_t, 2> header{0, 0};
    while (!reader_.Eof()) {
      cur_off = reader_.Offset();
      RETURN_IF_FAIL(reader_.ReadExact(header.data(), sizeof(header)));
      const uint32_t row_count = header[0];
      const uint32_t payload_bytes = header[1];
      if (payload_bytes > reader_.Remaining() ||
          row_count > payload_bytes / sizeof(uint32_t)) {
        return StatusError(StatusCode::kCorrupt, "truncated row block payload");
      }
      if (row_idx < cur_first_row + row_count) {
        RETURN_IF_FAIL(reader_.Seek(cur_off));
        cached_rows_.clear();
        cached_block_first_row_ = std::numeric_limits<uint64_t>::max();
        cached_block_row_count_ = 0;
        ASSIGN_OR_RETURN(bool, got_block,
                         ReadRowBlock(&reader_, &cached_rows_, &scratch_));
        if (!got_block) {
          return StatusError(
              StatusCode::kCorrupt,
              "SegmentIndexedReader failed to read indexed block");
        }
        const auto local_idx = static_cast<size_t>(row_idx - cur_first_row);
        if (local_idx >= cached_rows_.size()) {
          return StatusError(StatusCode::kCorrupt,
                             "SegmentIndexedReader block row count mismatch");
        }
        cached_block_first_row_ = cur_first_row;
        cached_block_row_count_ = cached_rows_.size();
        next_block_first_row_ = cur_first_row + cached_rows_.size();
        next_block_offset_ = reader_.Offset();
        next_block_valid_ = !reader_.Eof();
        *out = cached_rows_[local_idx];
        return Status::kSuccess;
      }
      cur_first_row += row_count;
      RETURN_IF_FAIL(reader_.Seek(cur_off + sizeof(header) + payload_bytes));
    }
    return StatusError(StatusCode::kCorrupt,
                       "SegmentIndexedReader failed to locate target block");
  }

  [[nodiscard]] uint64_t TotalRows() const noexcept { return total_rows_; }

 private:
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
    return StatusError(StatusCode::kInvalidArgument, std::string(err_null));
  }
  if (val.type != ValueType::kInt64) {
    return StatusError(StatusCode::kInvalidArgument, std::string(err_non_int));
  }
  const int64_t off = val.value.int_value;
  if (disallow_zero ? off <= 0 : off < 0) {
    return StatusError(StatusCode::kInvalidArgument, std::string(err_negative));
  }
  return off;
}

// Evaluates constant non-negative integer ROWS/LAG/LEAD offset arguments.
StatusOr<int64_t> ParseConstantIntOffset(const Expression& expr,
                                         TransactionContext* txn,
                                         std::string_view err_null,
                                         std::string_view err_non_int,
                                         std::string_view err_negative) {
  if (!expr) {
    return StatusError(StatusCode::kInvalidArgument, std::string(err_non_int));
  }
  if (expr->Type() == TypeTag::kConstantValue) {
    return ValidateIntOffsetValue(expr->AsConstantValue().GetValue(), err_null,
                                  err_non_int, err_negative);
  }
  if (!IsStaticScalarExpr(expr)) {
    return StatusError(StatusCode::kInvalidArgument, std::string(err_non_int));
  }
  static const Schema kEmptySchema;
  static const Row kEmptyRow;
  ASSIGN_OR_RETURN(Value, v,
                   EvalWindowExpr(expr, kEmptyRow, kEmptySchema, txn));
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
  return value.type == ValueType::kDouble &&
         std::isnan(value.value.double_value);
}

struct RangeBoundSpec {
  WindowFrameBoundType type{WindowFrameBoundType::kCurrentRow};
  bool is_interval{false};
  IntervalValue interval;
  platform::ExtendedFloat numeric{0};
};

StatusOr<RangeBoundSpec> ParseRangeBoundSpec(const WindowFrameBound& bound,
                                             TransactionContext* txn) {
  RangeBoundSpec spec;
  spec.type = bound.type;
  if (bound.type != WindowFrameBoundType::kOffsetPreceding &&
      bound.type != WindowFrameBoundType::kOffsetFollowing) {
    return spec;
  }
  if (!bound.offset) {
    return StatusError(StatusCode::kInvalidArgument,
                       "RANGE offset must be numeric");
  }
  if (bound.offset->Type() == TypeTag::kIntervalExp) {
    const IntervalValue& iv =
        bound.offset->AsIntervalExpression().GetIntervalValue();
    spec.is_interval = true;
    spec.interval = iv;
    return spec;
  }
  Value off_val;
  if (bound.offset->Type() == TypeTag::kConstantValue) {
    off_val = bound.offset->AsConstantValue().GetValue();
  } else if (IsStaticScalarExpr(bound.offset)) {
    static const Schema kEmptySchema;
    static const Row kEmptyRow;
    ASSIGN_OR_RETURN(
        Value, eval_val,
        EvalWindowExpr(bound.offset, kEmptyRow, kEmptySchema, txn));
    off_val = std::move(eval_val);
  } else {
    return StatusError(StatusCode::kInvalidArgument,
                       "RANGE offset must be constant numeric");
  }
  if (off_val.IsNull()) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "Window frame offset for PRECEDING or FOLLOWING cannot be NULL");
  }
  if (off_val.type == ValueType::kVarChar) {
    if (StatusOr<IntervalValue> interval =
            IntervalValue::TryParse(off_val.value.varchar_value);
        interval.HasValue()) {
      spec.is_interval = true;
      spec.interval = interval.MoveValue();
      return spec;
    }
  }
  if (off_val.type != ValueType::kInt64 && off_val.type != ValueType::kDouble) {
    return StatusError(StatusCode::kInvalidArgument,
                       "RANGE offset must be numeric");
  }
  const platform::ExtendedFloat off = FrameNumericOf(off_val);
  if (platform::IsNaN(off)) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "Window frame offset for PRECEDING or FOLLOWING cannot be NaN");
  }
  if (off < static_cast<platform::ExtendedFloat>(0)) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "Window frame offset for PRECEDING or FOLLOWING must be non-negative");
  }
  spec.numeric = off;
  return spec;
}

StatusOr<int64_t> RangeIntervalBoundaryDays(const Value& key, int sign,
                                            const IntervalValue& interval) {
  if (key.type != ValueType::kDate) {
    return StatusError(StatusCode::kInvalidArgument,
                       "RANGE INTERVAL offset requires a DATE order key");
  }
  if (interval.nanos != 0) {
    return StatusError(
        StatusCode::kInvalidArgument,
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
        peer_reader_(store, seg_id, buffer_bytes),
        lo_reader_(store, seg_id, buffer_bytes),
        hi_reader_(store, seg_id, buffer_bytes) {}

  Status Open() {
    RETURN_IF_FAIL(peer_reader_.Open());
    RETURN_IF_FAIL(lo_reader_.Open());
    RETURN_IF_FAIL(hi_reader_.Open());
    // NULL and NaN keys collapse offset bounds to their own peer group (see
    // ResolveForRow), and both sort runs sit at one end of the partition.
    // That lets a frame's lower bound restart at a LOWER position after
    // finite rows -- and empty frames -- have already pushed it past it (DESC
    // puts NULL/NaN last, so `15 FOLLOWING` frames of the finite run end
    // below the NULL/NaN runs while those rows' own collapsed frames sit on
    // top of them).  Consumers retire deque rows at a monotone floor, so
    // record where each collapse run starts; RestartFloor() tells them the
    // lowest position a later frame can still read.  One sequential key pass
    // over the segment, O(1) extra memory.
    if (order_slots_.size() == 1 &&
        (start_bound_.type == WindowFrameBoundType::kOffsetPreceding ||
         start_bound_.type == WindowFrameBoundType::kOffsetFollowing ||
         end_bound_.type == WindowFrameBoundType::kOffsetPreceding ||
         end_bound_.type == WindowFrameBoundType::kOffsetFollowing)) {
      SegmentRowReader scan(store_, seg_id_, buffer_bytes_);
      RETURN_IF_FAIL(scan.Open());
      uint64_t idx = 0;
      bool in_run = false;
      uint64_t run_start = 0;
      while (true) {
        Row r;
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

  // Lowest frame lower bound any row at index >= k can resolve to, or
  // nullopt when no NULL/NaN peer-collapse run can restart the scan from
  // below.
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
    const std::vector<Value> cur_keys = ExtractKeys(cur_row, order_slots_);
    if (!has_peer_ || k > peer_end_) {
      peer_start_ = k;
      peer_keys_ = cur_keys;
      peer_end_ = k;
      if (peer_next_idx_ <= k) {
        while (peer_next_idx_ <= k) {
          Row discard;
          ASSIGN_OR_RETURN(bool, got, peer_reader_.Next(&discard));
          if (!got) {
            break;
          }
          ++peer_next_idx_;
        }
      }
      while (true) {
        if (!peer_ahead_valid_) {
          Row nxt;
          ASSIGN_OR_RETURN(bool, got, peer_reader_.Next(&nxt));
          if (!got) {
            break;
          }
          peer_ahead_keys_ = ExtractKeys(nxt, order_slots_);
          peer_ahead_idx_ = peer_next_idx_++;
          peer_ahead_valid_ = true;
        }
        if (SamePartitionTuple(peer_keys_, peer_ahead_keys_)) {
          peer_end_ = peer_ahead_idx_;
          peer_ahead_valid_ = false;
        } else {
          break;
        }
      }
      has_peer_ = true;
    }

    const bool key_is_null =
        order_slots_.size() == 1 && !cur_keys.empty() && cur_keys[0].IsNull();
    if (order_slots_.empty() || key_is_null ||
        (start_bound_.type != WindowFrameBoundType::kOffsetPreceding &&
         start_bound_.type != WindowFrameBoundType::kOffsetFollowing &&
         end_bound_.type != WindowFrameBoundType::kOffsetPreceding &&
         end_bound_.type != WindowFrameBoundType::kOffsetFollowing)) {
      const uint64_t lo =
          start_bound_.type == WindowFrameBoundType::kUnboundedPreceding
              ? uint64_t{0}
              : (start_bound_.type == WindowFrameBoundType::kUnboundedFollowing
                     ? total_rows_ - 1
                     : peer_start_);
      const uint64_t hi =
          end_bound_.type == WindowFrameBoundType::kUnboundedFollowing
              ? total_rows_ - 1
              : (end_bound_.type == WindowFrameBoundType::kUnboundedPreceding
                     ? uint64_t{0}
                     : peer_end_);
      if (lo > hi) {
        *empty_out = true;
        // Publish the bounds even when the frame is empty: the deque-based
        // window modes use `lo` as the row-retirement floor, and an empty
        // frame whose bounds are dropped silently forces the floor to k_,
        // which retires rows a later (non-empty) frame still reads.
        *lo_out = lo;
        *hi_out = hi;
      } else {
        *empty_out = false;
        *lo_out = lo;
        *hi_out = hi;
      }
      return Status::kSuccess;
    }

    const Value& key = cur_keys[0];
    std::optional<uint64_t> lo_idx;
    switch (start_bound_.type) {
      case WindowFrameBoundType::kUnboundedPreceding:
        lo_idx = 0;
        break;
      case WindowFrameBoundType::kUnboundedFollowing:
        lo_idx = total_rows_ - 1;
        break;
      case WindowFrameBoundType::kCurrentRow:
        lo_idx = peer_start_;
        break;
      case WindowFrameBoundType::kOffsetPreceding: {
        if (!start_bound_.is_interval && key.type != ValueType::kInt64 &&
            key.type != ValueType::kDouble) {
          return StatusError(
              StatusCode::kInvalidArgument,
              "RANGE numeric offset requires a numeric order key");
        }
        if (IsNaNOrderKey(key)) {
          // NaNs form one peer group and every NaN comparison is false, so
          // no candidate can ever satisfy the bound: window_eval collapses
          // the start bound to the peer-group head.  Without this the scan
          // consumes rows it can never return and misplaces the frame start.
          lo_idx = peer_start_;
          break;
        }
        std::optional<int64_t> boundary;
        platform::ExtendedFloat limit{0};
        if (start_bound_.is_interval) {
          ASSIGN_OR_RETURN(int64_t, b,
                           RangeIntervalBoundaryDays(key, ascending_ ? -1 : 1,
                                                     start_bound_.interval));
          boundary = b;
        } else {
          limit = ascending_ ? FrameNumericOf(key) - start_bound_.numeric
                             : FrameNumericOf(key) + start_bound_.numeric;
          if (platform::IsNaN(limit)) {
            return StatusError(StatusCode::kInvalidArgument,
                               "RANGE offset arithmetic resulted in NaN");
          }
        }
        while (true) {
          if (!lo_ahead_valid_) {
            Row r;
            ASSIGN_OR_RETURN(bool, got, lo_reader_.Next(&r));
            if (!got) {
              lo_idx = k;
              break;
            }
            lo_ahead_key_ = KeyAt(r, order_slots_.front());
            lo_ahead_idx_ = lo_next_idx_++;
            lo_ahead_valid_ = true;
          }
          if (lo_ahead_idx_ > k) {
            lo_idx = k;
            break;
          }
          const bool ok = boundary.has_value()
                              ? DateAtOrAfterLimit(lo_ahead_key_, *boundary)
                              : AtOrAfterLimit(lo_ahead_key_, limit);
          if (ok) {
            lo_idx = lo_ahead_idx_;
            break;
          }
          if (lo_ahead_idx_ == k) {
            lo_idx = k;
            break;
          }
          lo_ahead_valid_ = false;
        }
        break;
      }
      case WindowFrameBoundType::kOffsetFollowing: {
        if (!start_bound_.is_interval && key.type != ValueType::kInt64 &&
            key.type != ValueType::kDouble) {
          return StatusError(
              StatusCode::kInvalidArgument,
              "RANGE numeric offset requires a numeric order key");
        }
        if (IsNaNOrderKey(key)) {
          // Same NaN collapse as the PRECEDING arm (window_eval: the offset
          // bound cannot distinguish NaNs, so it opens at the peer-group
          // head).  Critically, the scan must not run: it would drain the
          // shared sequential lo_reader_ to EOF for a bound that can never
          // be satisfied, leaving every later row's frame empty.
          lo_idx = peer_start_;
          break;
        }
        std::optional<int64_t> boundary;
        platform::ExtendedFloat limit{0};
        if (start_bound_.is_interval) {
          ASSIGN_OR_RETURN(int64_t, b,
                           RangeIntervalBoundaryDays(key, ascending_ ? 1 : -1,
                                                     start_bound_.interval));
          boundary = b;
        } else {
          limit = ascending_ ? FrameNumericOf(key) + start_bound_.numeric
                             : FrameNumericOf(key) - start_bound_.numeric;
          if (platform::IsNaN(limit)) {
            return StatusError(StatusCode::kInvalidArgument,
                               "RANGE offset arithmetic resulted in NaN");
          }
        }
        while (true) {
          if (!lo_ahead_valid_) {
            Row r;
            ASSIGN_OR_RETURN(bool, got, lo_reader_.Next(&r));
            if (!got) {
              break;
            }
            lo_ahead_key_ = KeyAt(r, order_slots_.front());
            lo_ahead_idx_ = lo_next_idx_++;
            lo_ahead_valid_ = true;
          }
          const bool ok = boundary.has_value()
                              ? DateAtOrAfterLimit(lo_ahead_key_, *boundary)
                              : AtOrAfterLimit(lo_ahead_key_, limit);
          if (ok) {
            lo_idx = lo_ahead_idx_;
            break;
          }
          lo_ahead_valid_ = false;
        }
        break;
      }
    }

    std::optional<uint64_t> hi_idx;
    switch (end_bound_.type) {
      case WindowFrameBoundType::kUnboundedFollowing:
        hi_idx = total_rows_ - 1;
        break;
      case WindowFrameBoundType::kUnboundedPreceding:
        hi_idx = 0;
        break;
      case WindowFrameBoundType::kCurrentRow:
        hi_idx = peer_end_;
        break;
      case WindowFrameBoundType::kOffsetFollowing: {
        std::optional<int64_t> boundary;
        platform::ExtendedFloat limit{0};
        if (end_bound_.is_interval) {
          ASSIGN_OR_RETURN(int64_t, b,
                           RangeIntervalBoundaryDays(key, ascending_ ? 1 : -1,
                                                     end_bound_.interval));
          boundary = b;
        } else if (key.type != ValueType::kInt64 &&
                   key.type != ValueType::kDouble) {
          return StatusError(
              StatusCode::kInvalidArgument,
              "RANGE numeric offset requires a numeric order key");
        }
        if (!boundary.has_value() && IsNaNOrderKey(key)) {
          // NaN key: no candidate compares, so window_eval's end bound is
          // peer_end. Skip the scan and any stale hi_last_reached_ carry-over.
          hi_idx = peer_end_;
          break;
        }
        if (!boundary.has_value()) {
          limit = ascending_ ? FrameNumericOf(key) + end_bound_.numeric
                             : FrameNumericOf(key) - end_bound_.numeric;
          if (platform::IsNaN(limit)) {
            return StatusError(StatusCode::kInvalidArgument,
                               "RANGE offset arithmetic resulted in NaN");
          }
        }
        while (true) {
          if (!hi_ahead_valid_) {
            Row r;
            ASSIGN_OR_RETURN(bool, got, hi_reader_.Next(&r));
            if (!got) {
              break;
            }
            hi_ahead_key_ = KeyAt(r, order_slots_.front());
            hi_ahead_idx_ = hi_next_idx_++;
            hi_ahead_valid_ = true;
          }
          const bool ok = boundary.has_value()
                              ? DateAtOrBeforeLimit(hi_ahead_key_, *boundary)
                              : AtOrBeforeLimit(hi_ahead_key_, limit);
          if (ok) {
            hi_last_reached_ = hi_ahead_idx_;
            hi_ahead_valid_ = false;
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
      case WindowFrameBoundType::kOffsetPreceding: {
        std::optional<int64_t> boundary;
        platform::ExtendedFloat limit{0};
        if (end_bound_.is_interval) {
          ASSIGN_OR_RETURN(int64_t, b,
                           RangeIntervalBoundaryDays(key, ascending_ ? -1 : 1,
                                                     end_bound_.interval));
          boundary = b;
          if (end_bound_.interval.months == 0 &&
              end_bound_.interval.days == 0 && end_bound_.interval.nanos == 0) {
            hi_idx = peer_end_;
            break;
          }
        } else {
          if (key.type != ValueType::kInt64 && key.type != ValueType::kDouble) {
            return StatusError(
                StatusCode::kInvalidArgument,
                "RANGE numeric offset requires a numeric order key");
          }
          if (end_bound_.numeric == static_cast<platform::ExtendedFloat>(0)) {
            hi_idx = peer_end_;
            break;
          }
        }
        if (!boundary.has_value() && IsNaNOrderKey(key)) {
          // NaNs form one peer group: the offset bound collapses to the
          // peer group tail, matching window_eval and GoogleSQL RANGE
          // semantics (analytic_window_frames.test:2435-2449).
          hi_idx = peer_end_;
          break;
        }
        if (!boundary.has_value()) {
          limit = ascending_ ? FrameNumericOf(key) - end_bound_.numeric
                             : FrameNumericOf(key) + end_bound_.numeric;
          if (platform::IsNaN(limit)) {
            return StatusError(StatusCode::kInvalidArgument,
                               "RANGE offset arithmetic resulted in NaN");
          }
        }
        while (true) {
          if (!hi_ahead_valid_) {
            Row r;
            ASSIGN_OR_RETURN(bool, got, hi_reader_.Next(&r));
            if (!got) {
              break;
            }
            hi_ahead_key_ = KeyAt(r, order_slots_.front());
            hi_ahead_idx_ = hi_next_idx_++;
            hi_ahead_valid_ = true;
          }
          const bool ok = boundary.has_value()
                              ? DateAtOrBeforeLimit(hi_ahead_key_, *boundary)
                              : AtOrBeforeLimit(hi_ahead_key_, limit);
          if (ok) {
            hi_last_reached_ = hi_ahead_idx_;
            hi_ahead_valid_ = false;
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
      // Same contract as the peer-scan branch above: publish the bound the
      // caller may retire the deque to. A bound the scan could not find sits
      // at (or past) the last row, so retiring everything is safe there.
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
  [[nodiscard]] bool AtOrAfterLimit(const Value& candidate,
                                    platform::ExtendedFloat limit) const {
    if (candidate.IsNull()) {
      return !nulls_first_;
    }
    if (IsNaNOrderKey(candidate)) {
      return !ascending_;
    }
    const platform::ExtendedFloat cand = FrameNumericOf(candidate);
    return ascending_ ? cand >= limit : cand <= limit;
  }

  [[nodiscard]] bool AtOrBeforeLimit(const Value& candidate,
                                     platform::ExtendedFloat limit) const {
    if (candidate.IsNull()) {
      return nulls_first_;
    }
    if (IsNaNOrderKey(candidate)) {
      return ascending_;
    }
    const platform::ExtendedFloat cand = FrameNumericOf(candidate);
    return ascending_ ? cand <= limit : cand >= limit;
  }

  [[nodiscard]] bool DateAtOrAfterLimit(const Value& candidate,
                                        int64_t boundary) const {
    if (candidate.IsNull()) {
      return !nulls_first_;
    }
    return ascending_ ? candidate.value.int_value >= boundary
                      : candidate.value.int_value <= boundary;
  }

  [[nodiscard]] bool DateAtOrBeforeLimit(const Value& candidate,
                                         int64_t boundary) const {
    if (candidate.IsNull()) {
      return nulls_first_;
    }
    return ascending_ ? candidate.value.int_value <= boundary
                      : candidate.value.int_value >= boundary;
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

  // Sorted, disjoint [first,last] index runs of NULL / NaN order keys,
  // whose offset frames peer-collapse (see Open()).
  std::vector<std::pair<uint64_t, uint64_t>> peer_collapse_runs_;

  SegmentRowReader peer_reader_;
  bool has_peer_{false};
  uint64_t peer_start_{0};
  uint64_t peer_end_{0};
  std::vector<Value> peer_keys_;
  uint64_t peer_next_idx_{0};
  bool peer_ahead_valid_{false};
  uint64_t peer_ahead_idx_{0};
  std::vector<Value> peer_ahead_keys_;

  SegmentRowReader lo_reader_;
  uint64_t lo_next_idx_{0};
  bool lo_ahead_valid_{false};
  uint64_t lo_ahead_idx_{0};
  Value lo_ahead_key_;

  SegmentRowReader hi_reader_;
  uint64_t hi_next_idx_{0};
  bool hi_ahead_valid_{false};
  uint64_t hi_ahead_idx_{0};
  Value hi_ahead_key_;
  std::optional<uint64_t> hi_last_reached_;
};

struct GroupsBoundSpec {
  WindowFrameBoundType type{WindowFrameBoundType::kCurrentRow};
  uint64_t offset{0};
};

StatusOr<GroupsBoundSpec> ParseGroupsBoundSpec(const WindowFrameBound& bound,
                                               TransactionContext* txn,
                                               uint64_t total_rows) {
  GroupsBoundSpec spec;
  spec.type = bound.type;
  if (bound.type != WindowFrameBoundType::kOffsetPreceding &&
      bound.type != WindowFrameBoundType::kOffsetFollowing) {
    return spec;
  }
  if (!bound.offset) {
    return StatusError(StatusCode::kInvalidArgument,
                       "GROUPS offset requires a constant value");
  }
  Value val;
  if (bound.offset->Type() == TypeTag::kConstantValue) {
    val = bound.offset->AsConstantValue().GetValue();
  } else {
    static const Schema kEmptySchema("groups_off", {});
    static const Row kEmptyRow;
    ASSIGN_OR_RETURN(
        Value, eval,
        EvalWindowExpr(bound.offset, kEmptyRow, kEmptySchema, txn));
    val = std::move(eval);
  }
  if (val.IsNull()) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "Window frame offset for PRECEDING or FOLLOWING cannot be NULL");
  }
  if (val.type != ValueType::kInt64 && val.type != ValueType::kDouble) {
    return StatusError(StatusCode::kInvalidArgument,
                       "GROUPS offset must be numeric");
  }
  const double num = NumericValueOf(val);
  if (std::isnan(num)) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "Window frame offset for PRECEDING or FOLLOWING cannot be NaN");
  }
  if (num < 0) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "Window frame offset for PRECEDING or FOLLOWING must be non-negative");
  }
  if (val.type == ValueType::kInt64) {
    spec.offset = static_cast<uint64_t>(val.value.int_value);
    return spec;
  }
  if (!std::isfinite(num) || num != std::floor(num)) {
    return StatusError(StatusCode::kInvalidArgument,
                       "GROUPS offset must be an integer");
  }
  spec.offset = num >= static_cast<double>(total_rows)
                    ? total_rows
                    : static_cast<uint64_t>(num);
  return spec;
}

// Streaming peer-group frame resolver for `GROUPS` frames on skewed partitions.
// Discovers peer-group boundaries sequentially in one forward pass and retires
// group descriptors once they fall behind the maximum preceding offset.
class GroupsFrameScanner {
 public:
  GroupsFrameScanner(const SpillStore* store, SpillSegmentId seg_id,
                     uint64_t total_rows, std::span<const slot_t> order_slots,
                     GroupsBoundSpec start_bound, GroupsBoundSpec end_bound,
                     size_t buffer_bytes)
      : total_rows_(total_rows),
        order_slots_(order_slots),
        start_bound_(start_bound),
        end_bound_(end_bound),
        scan_reader_(store, seg_id, buffer_bytes) {}

  Status Open() { return scan_reader_.Open(); }

  Status ResolveForRow(uint64_t k, bool* empty_out, uint64_t* lo_out,
                       uint64_t* hi_out) {
    if (total_rows_ == 0) {
      *empty_out = true;
      *lo_out = 0;
      *hi_out = 0;
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(EnsureGroupLoaded(cur_group_idx_));
    while (cur_group_idx_ < first_group_idx_ + groups_.size() &&
           k > groups_[cur_group_idx_ - first_group_idx_].second) {
      ++cur_group_idx_;
      RETURN_IF_FAIL(EnsureGroupLoaded(cur_group_idx_));
    }
    if (cur_group_idx_ >= first_group_idx_ + groups_.size()) {
      *empty_out = true;
      *lo_out = total_rows_;
      *hi_out = total_rows_;
      return Status::kSuccess;
    }

    std::optional<uint64_t> lo;
    switch (start_bound_.type) {
      case WindowFrameBoundType::kUnboundedPreceding:
        lo = 0;
        break;
      case WindowFrameBoundType::kOffsetPreceding: {
        const uint64_t sg = cur_group_idx_ > start_bound_.offset
                                ? cur_group_idx_ - start_bound_.offset
                                : 0;
        lo = groups_[sg - first_group_idx_].first;
        break;
      }
      case WindowFrameBoundType::kCurrentRow:
        lo = groups_[cur_group_idx_ - first_group_idx_].first;
        break;
      case WindowFrameBoundType::kOffsetFollowing: {
        if (start_bound_.offset <=
            std::numeric_limits<uint64_t>::max() - cur_group_idx_) {
          const uint64_t sg = cur_group_idx_ + start_bound_.offset;
          RETURN_IF_FAIL(EnsureGroupLoaded(sg));
          if (sg < first_group_idx_ + groups_.size()) {
            lo = groups_[sg - first_group_idx_].first;
          }
        }
        break;
      }
      case WindowFrameBoundType::kUnboundedFollowing:
        return StatusError(StatusCode::kInvalidArgument,
                           "Window frame start cannot be UNBOUNDED FOLLOWING");
    }

    std::optional<uint64_t> hi;
    switch (end_bound_.type) {
      case WindowFrameBoundType::kUnboundedPreceding:
        return StatusError(StatusCode::kInvalidArgument,
                           "Window frame end cannot be UNBOUNDED PRECEDING");
      case WindowFrameBoundType::kOffsetPreceding: {
        if (end_bound_.offset <= cur_group_idx_) {
          const uint64_t eg = cur_group_idx_ - end_bound_.offset;
          hi = groups_[eg - first_group_idx_].second;
        }
        break;
      }
      case WindowFrameBoundType::kCurrentRow:
        hi = groups_[cur_group_idx_ - first_group_idx_].second;
        break;
      case WindowFrameBoundType::kOffsetFollowing: {
        if (end_bound_.offset >
            std::numeric_limits<uint64_t>::max() - cur_group_idx_) {
          hi = total_rows_ - 1;
        } else {
          const uint64_t eg = cur_group_idx_ + end_bound_.offset;
          RETURN_IF_FAIL(EnsureGroupLoaded(eg));
          if (eg >= first_group_idx_ + groups_.size()) {
            hi = total_rows_ - 1;
          } else {
            hi = groups_[eg - first_group_idx_].second;
          }
        }
        break;
      }
      case WindowFrameBoundType::kUnboundedFollowing:
        hi = total_rows_ - 1;
        break;
    }

    uint64_t max_prec = 0;
    if (start_bound_.type == WindowFrameBoundType::kOffsetPreceding) {
      max_prec = std::max(max_prec, start_bound_.offset);
    }
    if (end_bound_.type == WindowFrameBoundType::kOffsetPreceding) {
      max_prec = std::max(max_prec, end_bound_.offset);
    }
    const uint64_t keep_g =
        cur_group_idx_ > max_prec ? cur_group_idx_ - max_prec : 0;
    while (!groups_.empty() && first_group_idx_ < keep_g) {
      groups_.pop_front();
      ++first_group_idx_;
    }

    if (!lo.has_value()) {
      *empty_out = true;
      *lo_out = total_rows_;
      *hi_out = total_rows_;
      return Status::kSuccess;
    }
    if (!hi.has_value()) {
      *empty_out = true;
      *lo_out = 0;
      *hi_out = 0;
      return Status::kSuccess;
    }
    if (*lo > *hi) {
      *empty_out = true;
      *lo_out = *lo;
      *hi_out = *lo;
      return Status::kSuccess;
    }
    *empty_out = false;
    *lo_out = *lo;
    *hi_out = *hi;
    return Status::kSuccess;
  }

 private:
  Status EnsureGroupLoaded(uint64_t target_g) {
    while (!scan_eof_ && first_group_idx_ + groups_.size() <= target_g) {
      uint64_t g_start = 0;
      std::vector<Value> g_keys;
      if (!scan_ahead_valid_) {
        Row r;
        ASSIGN_OR_RETURN(bool, got, scan_reader_.Next(&r));
        if (!got) {
          scan_eof_ = true;
          break;
        }
        g_start = scan_next_idx_++;
        g_keys = ExtractKeys(r, order_slots_);
      } else {
        g_start = scan_next_idx_ - 1;
        g_keys = std::move(scan_ahead_keys_);
        scan_ahead_valid_ = false;
      }
      uint64_t g_end = g_start;
      while (true) {
        Row nxt;
        ASSIGN_OR_RETURN(bool, got, scan_reader_.Next(&nxt));
        if (!got) {
          scan_eof_ = true;
          break;
        }
        std::vector<Value> nxt_keys = ExtractKeys(nxt, order_slots_);
        if (SamePartitionTuple(g_keys, nxt_keys)) {
          g_end = scan_next_idx_++;
          continue;
        }
        scan_ahead_keys_ = std::move(nxt_keys);
        scan_ahead_valid_ = true;
        ++scan_next_idx_;
        break;
      }
      groups_.emplace_back(g_start, g_end);
    }
    return Status::kSuccess;
  }

  uint64_t total_rows_{0};
  std::span<const slot_t> order_slots_;
  GroupsBoundSpec start_bound_;
  GroupsBoundSpec end_bound_;
  SegmentRowReader scan_reader_;
  uint64_t scan_next_idx_{0};
  bool scan_ahead_valid_{false};
  std::vector<Value> scan_ahead_keys_;
  bool scan_eof_{false};
  std::deque<std::pair<uint64_t, uint64_t>> groups_;
  uint64_t first_group_idx_{0};
  uint64_t cur_group_idx_{0};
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

  [[nodiscard]] static bool SupportsInvertibleSubtract(
      const WindowFunctionCallExpression& window) {
    if (window.distinct) {
      return false;
    }
    const std::string& fn = window.function;
    // SUM/AVG recompute each sliding or suffix frame because subtracting
    // departing doubles cannot restore low bits lost during addition. The
    // other aggregates below can remove a row through their counters.
    return fn == "COUNT" || fn == "COUNTIF" || fn == "BIT_XOR" ||
           fn == "BIT_AND" || fn == "BIT_OR" || fn == "LOGICAL_AND" ||
           fn == "LOGICAL_OR";
  }

  Status InitNthConstant() {
    if (fn_ == "NTH_VALUE") {
      if (window_.args.size() < 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "NTH_VALUE requires two arguments");
      }
      if (window_.args[1] != nullptr && IsStaticScalarExpr(window_.args[1])) {
        Value v;
        if (window_.args[1]->Type() == TypeTag::kConstantValue) {
          v = window_.args[1]->AsConstantValue().GetValue();
        } else {
          static const Schema kEmptySchema;
          static const Row kEmptyRow;
          ASSIGN_OR_RETURN(
              Value, ev,
              EvalWindowExpr(window_.args[1], kEmptyRow, kEmptySchema, txn_));
          v = std::move(ev);
        }
        ASSIGN_OR_RETURN(
            int64_t, nth,
            ValidateIntOffsetValue(
                v, "The N value for the NthValue function must not be NULL",
                "The N value for the NthValue function must be an integer",
                "The N value for the NthValue function must be positive",
                /*disallow_zero=*/true));
        nth_target_ = static_cast<size_t>(nth);
      } else {
        return StatusError(StatusCode::kNotImplemented,
                           "Dynamic NTH_VALUE target on skewed partition "
                           "requires indexed frame resolution");
      }
    }
    return Status::kSuccess;
  }

  void Reset() noexcept {
    surviving_rows_ = 0;
    non_null_count_ = 0;
    trues_ = 0;
    int_sum_ = 0;
    uint_sum_ = 0;
    sum_is_uint64_ = false;
    double_sum_ = 0.0;
    numeric_sum_ = Numeric128::Zero(0);
    any_numeric_ = false;
    bit_acc_ = 0;
    bit_unsigned_count_ = 0;
    nth_seen_ = 0;
    best_val_ = Value();
    first_val_ = Value();
    last_val_ = Value();
    nth_val_ = Value();
    logical_trues_ = 0;
    logical_falses_ = 0;
    bit_ones_.fill(0);
    welford_mean_ = 0;
    welford_m2_ = 0;
    welford_non_finite_ = false;
    any_double_ = false;
    has_best_ = false;
    best_is_nan_ = false;
    has_first_ = false;
    has_last_ = false;
    has_nth_ = false;
  }

  Status AddRow(const Row& row) {
    if (window_.where_filter != nullptr) {
      ASSIGN_OR_RETURN(
          Value, wf,
          EvalWindowExpr(window_.where_filter, row, input_schema_, txn_));
      if (!relational_detail::Truthy(wf)) {
        return Status::kSuccess;
      }
    }
    ++surviving_rows_;
    if (count_star_) {
      return Status::kSuccess;
    }
    if (window_.args.empty()) {
      return Status::kSuccess;
    }
    ASSIGN_OR_RETURN(Value, v,
                     EvalWindowExpr(window_.args[0], row, input_schema_, txn_));
    if (fn_ == "FIRST_VALUE") {
      if (window_.ignore_nulls && v.IsNull()) {
        return Status::kSuccess;
      }
      if (!has_first_) {
        first_val_ = std::move(v);
        has_first_ = true;
      }
      return Status::kSuccess;
    }
    if (fn_ == "LAST_VALUE") {
      if (window_.ignore_nulls && v.IsNull()) {
        return Status::kSuccess;
      }
      last_val_ = std::move(v);
      has_last_ = true;
      return Status::kSuccess;
    }
    if (fn_ == "NTH_VALUE") {
      if (window_.ignore_nulls && v.IsNull()) {
        return Status::kSuccess;
      }
      ++nth_seen_;
      if (nth_seen_ == nth_target_) {
        nth_val_ = std::move(v);
        has_nth_ = true;
      }
      return Status::kSuccess;
    }
    if (v.IsNull()) {
      return Status::kSuccess;
    }
    ++non_null_count_;
    if (fn_ == "COUNT") {
      return Status::kSuccess;
    }
    if (fn_ == "ANY_VALUE") {
      if (!has_first_) {
        first_val_ = std::move(v);
        has_first_ = true;
      }
      return Status::kSuccess;
    }
    if (fn_ == "COUNTIF") {
      if (relational_detail::Truthy(v)) {
        ++trues_;
      }
      return Status::kSuccess;
    }
    if (fn_ == "LOGICAL_AND" || fn_ == "LOGICAL_OR") {
      if (relational_detail::Truthy(v)) {
        ++logical_trues_;
      } else {
        ++logical_falses_;
      }
      return Status::kSuccess;
    }
    if (fn_ == "SUM" || fn_ == "AVG") {
      if (v.type != ValueType::kInt64 && v.type != ValueType::kDouble &&
          v.type != ValueType::kNumeric) {
        return StatusError(StatusCode::kInvalidArgument,
                           fn_ + " requires a numeric argument");
      }
      if (v.type == ValueType::kNumeric) {
        if (any_double_ ||
            (fn_ == "AVG" && non_null_count_ > 1 && !any_numeric_)) {
          double_sum_ += v.value.numeric_value.ToDouble();
          any_double_ = true;
        } else if (!any_numeric_) {
          if (non_null_count_ > 1) {
            numeric_sum_ = sum_is_uint64_ ? Numeric128::FromUint64(uint_sum_, 0)
                                          : Numeric128::FromInt64(int_sum_, 0);
            int_sum_ = 0;
            uint_sum_ = 0;
            sum_is_uint64_ = false;
            ASSIGN_OR_RETURN(
                Numeric128, updated,
                Numeric128::Add(numeric_sum_, v.value.numeric_value));
            numeric_sum_ = updated;
          } else {
            numeric_sum_ = v.value.numeric_value;
          }
          any_numeric_ = true;
        } else {
          ASSIGN_OR_RETURN(
              Numeric128, updated,
              Numeric128::Add(numeric_sum_, v.value.numeric_value));
          numeric_sum_ = updated;
        }
      } else if (v.type == ValueType::kDouble) {
        if (any_numeric_) {
          double_sum_ += numeric_sum_.ToDouble();
          numeric_sum_ = Numeric128::Zero(0);
          any_numeric_ = false;
          any_double_ = true;
        } else if (!any_double_) {
          double_sum_ = sum_is_uint64_ ? static_cast<double>(uint_sum_)
                                       : static_cast<double>(int_sum_);
          int_sum_ = 0;
          uint_sum_ = 0;
          sum_is_uint64_ = false;
          any_double_ = true;
        }
        double_sum_ += v.value.double_value;
      } else if (any_numeric_) {
        const Numeric128 input_num =
            v.IsUnsigned() ? Numeric128::FromUint64(
                                 static_cast<uint64_t>(v.value.int_value), 0)
                           : Numeric128::FromInt64(v.value.int_value, 0);
        ASSIGN_OR_RETURN(Numeric128, updated,
                         Numeric128::Add(numeric_sum_, input_num));
        numeric_sum_ = updated;
      } else if (fn_ == "AVG") {
        // AVG sums through a double intermediate (AggregateAccumulator
        // ground truth): per-value tag-respecting cast, never an overflow
        // error. The exact int/uint totals stay untouched for the SUM arm.
        if (!any_double_) {
          double_sum_ = sum_is_uint64_ ? static_cast<double>(uint_sum_)
                                       : static_cast<double>(int_sum_);
          int_sum_ = 0;
          uint_sum_ = 0;
          sum_is_uint64_ = false;
          any_double_ = true;
        }
        double_sum_ +=
            v.IsUnsigned()
                ? static_cast<double>(static_cast<uint64_t>(v.value.int_value))
                : static_cast<double>(v.value.int_value);
      } else if (any_double_) {
        double_sum_ +=
            v.IsUnsigned()
                ? static_cast<double>(static_cast<uint64_t>(v.value.int_value))
                : static_cast<double>(v.value.int_value);
      } else if (sum_is_uint64_ || v.IsUnsigned()) {
        // Mirror AggregateAccumulator's SUM: any UINT64 input switches the
        // total to an exact Int128 accumulation bounded to the uint64 range
        // and the result carries the UINT64 tag; a plain signed wrap would
        // make the streamed window disagree with the grouped SUM.
        const platform::Int128 prior =
            sum_is_uint64_ ? static_cast<platform::Int128>(uint_sum_)
                           : static_cast<platform::Int128>(int_sum_);
        const platform::Int128 input =
            v.IsUnsigned() ? static_cast<platform::Int128>(
                                 static_cast<uint64_t>(v.value.int_value))
                           : static_cast<platform::Int128>(v.value.int_value);
        const platform::Int128 next = prior + input;
        constexpr platform::Int128 max_uint64 =
            std::numeric_limits<uint64_t>::max();
        if (next < 0 || next > max_uint64) {
          return StatusError(StatusCode::kIsInfinity, "uint64 overflow in SUM");
        }
        sum_is_uint64_ = true;
        uint_sum_ = static_cast<uint64_t>(next);
        int_sum_ = 0;
      } else {
        if (__builtin_add_overflow(int_sum_, v.value.int_value, &int_sum_)) {
          return StatusError(StatusCode::kIsInfinity,
                             "integer overflow in " + fn_);
        }
      }
      return Status::kSuccess;
    }
    if (fn_ == "MIN" || fn_ == "MAX") {
      if (v.IsArray()) {
        return StatusError(StatusCode::kInvalidArgument,
                           fn_ + " does not support ARRAY arguments");
      }
      if (v.type == ValueType::kDouble && std::isnan(v.value.double_value)) {
        best_val_ = v;
        has_best_ = true;
        best_is_nan_ = true;
        return Status::kSuccess;
      }
      if (best_is_nan_) {
        return Status::kSuccess;
      }
      if (!has_best_) {
        best_val_ = std::move(v);
        has_best_ = true;
        return Status::kSuccess;
      }
      ASSIGN_OR_RETURN(
          bool, lt, fn_ == "MIN" ? v.TryLess(best_val_) : best_val_.TryLess(v));
      if (lt) {
        best_val_ = std::move(v);
      }
      return Status::kSuccess;
    }
    if (fn_ == "BIT_AND" || fn_ == "BIT_OR") {
      if (v.type != ValueType::kInt64) {
        return StatusError(StatusCode::kInvalidArgument,
                           fn_ + " requires an integer argument");
      }
      if (v.IsUnsigned()) {
        ++bit_unsigned_count_;
      }
      // Per-bit population counters make the aggregate O(1) removable: bit b
      // of BIT_AND is set iff every non-null argument has it, i.e.
      // bit_ones_[b] == non_null_count_; BIT_OR iff bit_ones_[b] > 0.
      const auto bits = static_cast<uint64_t>(v.value.int_value);
      for (size_t b = 0; b < bit_ones_.size(); ++b) {
        bit_ones_[b] += static_cast<int32_t>((bits >> b) & 1U);
      }
      return Status::kSuccess;
    }
    if (fn_ == "BIT_XOR") {
      if (v.type != ValueType::kInt64) {
        return StatusError(StatusCode::kInvalidArgument,
                           fn_ + " requires an integer argument");
      }
      if (v.IsUnsigned()) {
        ++bit_unsigned_count_;
      }
      bit_acc_ ^= v.value.int_value;
      return Status::kSuccess;
    }
    if (fn_ == "VAR_POP" || fn_ == "VAR_SAMP" || fn_ == "VARIANCE" ||
        fn_ == "STDDEV_POP" || fn_ == "STDDEV_SAMP" || fn_ == "STDDEV") {
      double dv = 0.0;
      if (v.type == ValueType::kDouble) {
        dv = v.value.double_value;
      } else if (v.type == ValueType::kInt64) {
        dv = v.IsUnsigned()
                 ? static_cast<double>(static_cast<uint64_t>(v.value.int_value))
                 : static_cast<double>(v.value.int_value);
      } else {
        return StatusError(StatusCode::kInvalidArgument,
                           fn_ + " requires numeric arguments");
      }
      if (std::isnan(dv) || std::isinf(dv)) {
        welford_non_finite_ = true;
      } else if (!welford_non_finite_) {
        const auto x = static_cast<platform::ExtendedFloat>(dv);
        const platform::ExtendedFloat delta = x - welford_mean_;
        welford_mean_ +=
            delta / static_cast<platform::ExtendedFloat>(non_null_count_);
        const platform::ExtendedFloat delta2 = x - welford_mean_;
        welford_m2_ += delta * delta2;
      }
      return Status::kSuccess;
    }
    // T2131: "this aggregate has no streaming implementation" is a
    // capability gap (SQLSTATE 0A000 via kNotImplemented), not a resource
    // failure -- 53200 here made clients retry with more memory forever.
    return StatusError(StatusCode::kNotImplemented,
                       "Unsupported streaming window aggregate: " + fn_);
  }

  Status RemoveRow(const Row& row) {
    if (window_.where_filter != nullptr) {
      ASSIGN_OR_RETURN(
          Value, wf,
          EvalWindowExpr(window_.where_filter, row, input_schema_, txn_));
      if (!relational_detail::Truthy(wf)) {
        return Status::kSuccess;
      }
    }
    --surviving_rows_;
    if (count_star_) {
      return Status::kSuccess;
    }
    if (window_.args.empty()) {
      return Status::kSuccess;
    }
    ASSIGN_OR_RETURN(Value, v,
                     EvalWindowExpr(window_.args[0], row, input_schema_, txn_));
    if (v.IsNull()) {
      return Status::kSuccess;
    }
    --non_null_count_;
    if (fn_ == "COUNT") {
      return Status::kSuccess;
    }
    if (fn_ == "COUNTIF") {
      if (relational_detail::Truthy(v)) {
        --trues_;
      }
      return Status::kSuccess;
    }
    if (fn_ == "LOGICAL_AND" || fn_ == "LOGICAL_OR") {
      if (relational_detail::Truthy(v)) {
        --logical_trues_;
      } else {
        --logical_falses_;
      }
      return Status::kSuccess;
    }
    if (fn_ == "BIT_XOR") {
      if (v.type != ValueType::kInt64) {
        return StatusError(StatusCode::kInvalidArgument,
                           fn_ + " requires an integer argument");
      }
      if (v.IsUnsigned() && bit_unsigned_count_ > 0) {
        --bit_unsigned_count_;
      }
      bit_acc_ ^= v.value.int_value;
      return Status::kSuccess;
    }
    if (fn_ == "BIT_AND" || fn_ == "BIT_OR") {
      if (v.type != ValueType::kInt64) {
        return StatusError(StatusCode::kInvalidArgument,
                           fn_ + " requires an integer argument");
      }
      if (v.IsUnsigned() && bit_unsigned_count_ > 0) {
        --bit_unsigned_count_;
      }
      const auto bits = static_cast<uint64_t>(v.value.int_value);
      for (size_t b = 0; b < bit_ones_.size(); ++b) {
        bit_ones_[b] -= static_cast<int32_t>((bits >> b) & 1U);
      }
      return Status::kSuccess;
    }
    // Same capability gap as AddRow's tail: a non-invertible aggregate has
    // no streaming RemoveRow implementation. kMemoryLimitExceeded would make
    // clients retry forever with more memory (T2131).
    return StatusError(StatusCode::kNotImplemented,
                       "Unsupported streaming window aggregate: " + fn_);
  }

  [[nodiscard]] Value Result() const {
    if (fn_ == "COUNT") {
      return Value(count_star_ ? surviving_rows_ : non_null_count_);
    }
    if (fn_ == "COUNTIF") {
      return Value(trues_);
    }
    if (surviving_rows_ == 0) {
      return {};
    }
    if (fn_ == "FIRST_VALUE" || fn_ == "ANY_VALUE") {
      return has_first_ ? first_val_ : Value();
    }
    if (fn_ == "LAST_VALUE") {
      return has_last_ ? last_val_ : Value();
    }
    if (fn_ == "NTH_VALUE") {
      return has_nth_ ? nth_val_ : Value();
    }
    if (non_null_count_ == 0) {
      return {};
    }
    if (fn_ == "LOGICAL_AND") {
      return Value(static_cast<int64_t>(logical_falses_ == 0 ? 1 : 0));
    }
    if (fn_ == "LOGICAL_OR") {
      return Value(static_cast<int64_t>(logical_trues_ > 0 ? 1 : 0));
    }
    if (fn_ == "SUM") {
      if (any_numeric_) {
        return Value::Numeric(numeric_sum_);
      }
      if (sum_is_uint64_ && !any_double_) {
        return Value(static_cast<int64_t>(uint_sum_)).WithUnsigned();
      }
      if (any_double_) {
        // Doubles kept their own running total; the exact integer part
        // (signed or uint64) folds in once, as in AggregateAccumulator.
        return Value(double_sum_ +
                     (sum_is_uint64_ ? static_cast<double>(uint_sum_) : 0.0));
      }
      return Value(int_sum_);
    }
    if (fn_ == "AVG") {
      if (any_numeric_) {
        auto avg = Numeric128::Divide(
            numeric_sum_, Numeric128::FromInt64(non_null_count_, 0));
        return avg.HasValue() ? Value::Numeric(avg.MoveValue())
                              : Value(numeric_sum_.ToDouble() /
                                      static_cast<double>(non_null_count_));
      }
      const double sum =
          any_double_ ? double_sum_ : static_cast<double>(int_sum_);
      return Value(sum / static_cast<double>(non_null_count_));
    }
    if (fn_ == "MIN" || fn_ == "MAX") {
      return has_best_ ? best_val_ : Value();
    }
    if (fn_ == "BIT_AND" || fn_ == "BIT_OR") {
      uint64_t acc = 0;
      for (size_t b = 0; b < bit_ones_.size(); ++b) {
        const bool set = fn_ == "BIT_AND" ? bit_ones_[b] == non_null_count_
                                          : bit_ones_[b] > 0;
        acc |= static_cast<uint64_t>(set ? 1 : 0) << b;
      }
      Value res(static_cast<int64_t>(acc));
      return bit_unsigned_count_ > 0 ? res.WithUnsigned() : res;
    }
    if (fn_ == "BIT_XOR") {
      if (non_null_count_ <= 0) {
        return {};
      }
      Value res(bit_acc_);
      return bit_unsigned_count_ > 0 ? res.WithUnsigned() : res;
    }
    if (fn_ == "VAR_POP" || fn_ == "VAR_SAMP" || fn_ == "VARIANCE" ||
        fn_ == "STDDEV_POP" || fn_ == "STDDEV_SAMP" || fn_ == "STDDEV") {
      const bool samp = (fn_ != "VAR_POP" && fn_ != "STDDEV_POP");
      const bool take_sqrt =
          (fn_ == "STDDEV_POP" || fn_ == "STDDEV_SAMP" || fn_ == "STDDEV");
      if (samp && non_null_count_ < 2) {
        return {};
      }
      if (welford_non_finite_) {
        return Value(std::numeric_limits<double>::quiet_NaN());
      }
      const auto denom = static_cast<platform::ExtendedFloat>(
          samp ? (non_null_count_ - 1) : non_null_count_);
      const platform::ExtendedFloat variance =
          std::max<platform::ExtendedFloat>(0, welford_m2_) / denom;
      return Value(
          static_cast<double>(take_sqrt ? platform::Sqrt(variance) : variance));
    }
    return {};
  }

  [[nodiscard]] bool SawDouble() const noexcept { return any_double_; }

  // True once further AddRow calls cannot change Result(): positional
  // accumulators can stop scanning the frame early.
  [[nodiscard]] bool Done() const noexcept {
    if (fn_ == "FIRST_VALUE" || fn_ == "ANY_VALUE") {
      return has_first_;
    }
    if (fn_ == "NTH_VALUE") {
      return has_nth_;
    }
    return false;
  }

  [[nodiscard]] size_t NthTarget() const noexcept { return nth_target_; }

 private:
  const WindowFunctionCallExpression& window_;
  const Schema& input_schema_;
  TransactionContext* txn_;
  const std::string& fn_;

  int64_t surviving_rows_{0};
  int64_t non_null_count_{0};
  int64_t trues_{0};
  int64_t int_sum_{0};
  uint64_t uint_sum_{0};
  bool sum_is_uint64_{false};
  double double_sum_{0.0};
  Numeric128 numeric_sum_{Numeric128::Zero(0)};
  int64_t bit_acc_{0};
  int64_t bit_unsigned_count_{0};
  size_t nth_target_{1};
  size_t nth_seen_{0};
  Value best_val_;
  Value first_val_;
  Value last_val_;
  Value nth_val_;
  int64_t logical_trues_{0};
  int64_t logical_falses_{0};
  std::array<int32_t, 64> bit_ones_{};
  platform::ExtendedFloat welford_mean_{0};
  platform::ExtendedFloat welford_m2_{0};
  bool welford_non_finite_{false};
  bool count_star_{false};
  bool any_double_{false};
  bool any_numeric_{false};
  bool has_best_{false};
  bool best_is_nan_{false};
  bool has_first_{false};
  bool has_last_{false};
  bool has_nth_{false};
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
        max_bytes_(max_bytes),
        grant_cache_(grant_cache) {}

  ~SlidingMinMax() { Reset(); }

  void Reset() noexcept {
    q_.clear();
    nans_.clear();
    if (grant_cache_ != nullptr && mem_bytes_ > 0) {
      grant_cache_->Release(mem_bytes_);
    }
    mem_bytes_ = 0;
  }

  // Feeds the frame row at absolute index `pos`, mirroring
  // StreamingWindowAggState::AddRow's filter / NULL / NaN handling.
  Status Push(uint64_t pos, const Row& row) {
    if (window_.where_filter != nullptr) {
      ASSIGN_OR_RETURN(
          Value, wf,
          EvalWindowExpr(window_.where_filter, row, input_schema_, txn_));
      if (!relational_detail::Truthy(wf)) {
        return Status::kSuccess;
      }
    }
    if (window_.args.empty()) {
      return Status::kSuccess;
    }
    ASSIGN_OR_RETURN(Value, v,
                     EvalWindowExpr(window_.args[0], row, input_schema_, txn_));
    if (v.IsNull()) {
      return Status::kSuccess;
    }
    if (v.IsArray()) {
      return StatusError(StatusCode::kInvalidArgument,
                         std::string(is_min_ ? "MIN" : "MAX") +
                             " does not support ARRAY arguments");
    }
    if (v.type == ValueType::kDouble && std::isnan(v.value.double_value)) {
      const size_t eb = sizeof(Entry) + EstimateValueMemoryBytes(v);
      RETURN_IF_FAIL(ReserveBytes(eb));
      RETURN_IF_FAIL(RunAllocSafeWithRollback(
          [&]() -> Status {
            nans_.push_back(Entry{.pos = pos, .v = std::move(v), .bytes = eb});
            return Status::kSuccess;
          },
          [&]() { ReleaseBytes(eb); }));
      return Status::kSuccess;
    }
    while (!q_.empty()) {
      ASSIGN_OR_RETURN(
          bool, better,
          is_min_ ? v.TryLess(q_.back().v) : q_.back().v.TryLess(v));
      if (!better) {
        break;
      }
      ReleaseBytes(q_.back().bytes);
      q_.pop_back();
    }
    const size_t eb = sizeof(Entry) + EstimateValueMemoryBytes(v);
    RETURN_IF_FAIL(ReserveBytes(eb));
    RETURN_IF_FAIL(RunAllocSafeWithRollback(
        [&]() -> Status {
          q_.push_back(Entry{.pos = pos, .v = std::move(v), .bytes = eb});
          return Status::kSuccess;
        },
        [&]() { ReleaseBytes(eb); }));
    return Status::kSuccess;
  }

  void ExpireBefore(uint64_t lo) noexcept {
    while (!q_.empty() && q_.front().pos < lo) {
      ReleaseBytes(q_.front().bytes);
      q_.pop_front();
    }
    while (!nans_.empty() && nans_.front().pos < lo) {
      ReleaseBytes(nans_.front().bytes);
      nans_.pop_front();
    }
  }

  // Matches StreamingWindowAggState::Result() for MIN/MAX: the FIRST NaN in
  // the frame wins (a later NaN never replaces an existing best NaN), then
  // the best value, then NULL for an all-NULL/empty frame.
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

  Status ReserveBytes(size_t eb) {
    if (WillAddExceed(mem_bytes_, eb, max_bytes_) ||
        (grant_cache_ != nullptr && !grant_cache_->Reserve(eb))) {
      return StatusError(
          StatusCode::kMemoryLimitExceeded,
          "Sliding window MIN/MAX state exceeds operator memory budget");
    }
    mem_bytes_ += eb;
    return Status::kSuccess;
  }

  void ReleaseBytes(size_t eb) noexcept {
    const size_t actual = std::min(mem_bytes_, eb);
    mem_bytes_ -= actual;
    if (grant_cache_ != nullptr && actual > 0) {
      grant_cache_->Release(actual);
    }
  }

  const WindowFunctionCallExpression& window_;
  const Schema& input_schema_;
  TransactionContext* txn_;
  bool is_min_;
  size_t max_bytes_{0};
  QueryMemoryGrant::LocalBatchCache* grant_cache_{nullptr};
  size_t mem_bytes_{0};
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
    case ValueType::kInt64:
      return value.IsUnsigned() ? "UINT64" : "INT64";
    case ValueType::kVarChar:
      return value.IsInterval() ? "INTERVAL" : "STRING";
    case ValueType::kArray:
      return "ARRAY<" + value.ArrayElementSqlType() + ">";
    default:
      return std::string(ElementSqlTypeName(value.type));
  }
}

[[nodiscard]] std::string InferWindowArrayElementType(
    const WindowFunctionCallExpression& window, const Schema& input_schema,
    std::span<const Value> values) {
  for (const Value& value : values) {
    if (!value.IsNull()) {
      std::string t = ElementSqlTypeForWindowArray(value);
      if (!t.empty()) {
        return t;
      }
      break;
    }
  }
  if (!window.args.empty() && window.args[0] != nullptr) {
    if (window.args[0]->Type() == TypeTag::kCastExp) {
      std::string target = window.args[0]->AsCastExpression().TargetTypeName();
      if (!target.empty()) {
        return target;
      }
    } else {
      const Column col = relational_detail::ProjectionExpressionColumn(
          "", window.args[0], input_schema);
      switch (col.Type()) {
        case ValueType::kInt64:
          return col.IsUnsigned() ? "UINT64" : "INT64";
        case ValueType::kDouble:
          return "FLOAT64";
        case ValueType::kVarChar:
          if (col.IsInterval()) {
            return "INTERVAL";
          }
          if (col.GetTextDomain() == TextDomain::kTimestamp) {
            return "TIMESTAMP";
          }
          return "STRING";
        case ValueType::kDate:
          return "DATE";
        case ValueType::kBytes:
          return "BYTES";
        case ValueType::kStruct:
          return "STRUCT";
        case ValueType::kNumeric:
          return "NUMERIC";
        case ValueType::kArray:
          return "ARRAY<INT64>";
        default: {
          const std::string_view sql_name = ElementSqlTypeName(col.Type());
          if (!sql_name.empty()) {
            return std::string(sql_name);
          }
          break;
        }
      }
    }
  }
  return "INT64";
}

void AppendStringAggText(const Value& element, std::string* out) {
  if (element.IsNull()) {
    return;
  }
  if (element.type == ValueType::kVarChar) {
    out->append(element.value.varchar_value);
  } else {
    out->append(element.AsString());
  }
}

Status ValidateStringAggDelimiter(const Value& delim, bool has_secondary_arg,
                                  std::string* out) {
  if (!delim.IsNull()) {
    if (delim.type == ValueType::kVarChar) {
      *out = std::string(delim.value.varchar_value);
    } else {
      *out = delim.AsString();
    }
    return Status::kSuccess;
  }
  if (has_secondary_arg) {
    return StatusError(StatusCode::kInvalidArgument,
                       "STRING_AGG delimiter must not be NULL");
  }
  *out = ",";
  return Status::kSuccess;
}

// Streaming / bounded Top-K accumulator for STRING_AGG and ARRAY_AGG over
// skewed partitions (prefix, suffix, and Top-K whole-partition windows).
// Keeps memory O(K) when LIMIT K is present, or O(resulting value size)
// charged against `QueryMemoryGrant` and `budget_bytes_`, returning
// `kTooBigData` only when the single resulting string/array state itself
// exceeds the operator budget.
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
      const size_t refill = std::min<size_t>(
          QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes,
          std::max<size_t>(65536, budget_bytes_ / 4));
      grant_cache_.emplace(grant, refill);
    }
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
    if (window_.where_filter != nullptr) {
      ASSIGN_OR_RETURN(
          Value, wf,
          EvalWindowExpr(window_.where_filter, row, input_schema_, txn_));
      if (!relational_detail::Truthy(wf)) {
        return Status::kSuccess;
      }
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
        std::string piece;
        if (val.type != ValueType::kVarChar) {
          piece = val.AsString();
        }
        const std::string_view text = val.type == ValueType::kVarChar
                                          ? val.value.varchar_value
                                          : std::string_view(piece);
        const size_t sep_bytes =
            direct_str_count_ > 0 ? resolved_direct_delim_.size() : 0;
        RETURN_IF_FAIL(ChargeDelta(SaturatingAddSize(sep_bytes, text.size())));
        if (direct_str_count_ > 0) {
          direct_str_.append(resolved_direct_delim_);
        }
        direct_str_.append(text);
        ++direct_str_count_;
        return Status::kSuccess;
      }
      case StorageMode::kDirectArray: {
        const size_t old_cap = direct_arr_.capacity();
        const size_t elem_bytes = EstimateValueMemoryBytes(val);
        size_t growth_bytes = elem_bytes;
        if (direct_arr_.size() == old_cap) {
          const size_t next_cap = old_cap == 0 ? 1 : old_cap * 2;
          growth_bytes = SaturatingAddSize(
              elem_bytes, (next_cap - old_cap - 1) * sizeof(Value));
        }
        RETURN_IF_FAIL(ChargeDelta(growth_bytes));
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
            const size_t old_bytes =
                EstimateValueMemoryBytes(limited_deque_.back());
            if (add_bytes > old_bytes) {
              RETURN_IF_FAIL(ChargeDelta(add_bytes - old_bytes));
            } else {
              ReleaseDelta(old_bytes - add_bytes);
            }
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
          const size_t old_bytes = EstimateEntryBytes(heap_.front());
          if (add_bytes > old_bytes) {
            RETURN_IF_FAIL(ChargeDelta(add_bytes - old_bytes));
          } else {
            ReleaseDelta(old_bytes - add_bytes);
          }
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
              const size_t old_bytes = EstimateEntryBytes(it->second);
              const size_t new_bytes = EstimateEntryBytes(entry);
              if (new_bytes > old_bytes) {
                RETURN_IF_FAIL(ChargeDelta(new_bytes - old_bytes));
              } else {
                ReleaseDelta(old_bytes - new_bytes);
              }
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
      case StorageMode::kTopKHeap: {
        if (heap_.empty()) {
          return Value();
        }
        std::vector<const OrderedEntry*> ptrs;
        ptrs.reserve(heap_.size());
        for (const OrderedEntry& e : heap_) {
          ptrs.push_back(&e);
        }
        std::sort(ptrs.begin(), ptrs.end(),
                  [&](const OrderedEntry* a, const OrderedEntry* b) {
                    return EntryPrecedes(*a, *b);
                  });
        return FormatEntryPtrs(ptrs, delim);
      }
      case StorageMode::kGeneral: {
        std::vector<const OrderedEntry*> ptrs;
        if (distinct_) {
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
        std::sort(ptrs.begin(), ptrs.end(),
                  [&](const OrderedEntry* a, const OrderedEntry* b) {
                    return has_order_by_ ? EntryPrecedes(*a, *b)
                                         : (a->seq < b->seq);
                  });
        if (has_limit_ && ptrs.size() > limit_) {
          ptrs.resize(limit_);
        }
        return FormatEntryPtrs(ptrs, delim);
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

  Status ChargeDelta(size_t add_bytes) {
    if (add_bytes == 0) {
      return Status::kSuccess;
    }
    const size_t next = SaturatingAddSize(charged_bytes_, add_bytes);
    if (next > budget_bytes_ ||
        (grant_cache_.has_value() && !grant_cache_->Reserve(add_bytes))) {
      return StatusError(StatusCode::kTooBigData,
                         is_string_agg_
                             ? "STRING_AGG window result exceeds operator "
                               "memory budget"
                             : "ARRAY_AGG window result exceeds operator "
                               "memory budget");
    }
    charged_bytes_ = next;
    return Status::kSuccess;
  }

  void ReleaseDelta(size_t sub_bytes) noexcept {
    const size_t rel = std::min(sub_bytes, charged_bytes_);
    charged_bytes_ -= rel;
    if (grant_cache_.has_value() && rel > 0) {
      grant_cache_->Release(rel);
    }
  }

  StatusOr<Value> FormatValues(const std::vector<Value>& vals,
                               const std::string& delim) const {
    if (vals.empty()) {
      return Value();
    }
    if (is_string_agg_) {
      std::string out;
      for (size_t i = 0; i < vals.size(); ++i) {
        if (i != 0U) {
          out.append(delim);
        }
        AppendStringAggText(vals[i], &out);
      }
      if (out.size() > budget_bytes_) {
        return StatusError(
            StatusCode::kTooBigData,
            "STRING_AGG window result exceeds operator memory budget");
      }
      return Value(std::move(out));
    }
    std::string elem_type =
        InferWindowArrayElementType(window_, input_schema_, vals);
    return Value::Array(vals, std::move(elem_type));
  }

  StatusOr<Value> FormatEntryPtrs(const std::vector<const OrderedEntry*>& ptrs,
                                  const std::string& delim) const {
    if (ptrs.empty()) {
      return Value();
    }
    if (is_string_agg_) {
      std::string out;
      for (size_t i = 0; i < ptrs.size(); ++i) {
        if (i != 0U) {
          out.append(delim);
        }
        AppendStringAggText(ptrs[i]->val, &out);
        if (out.size() > budget_bytes_) {
          return StatusError(
              StatusCode::kTooBigData,
              "STRING_AGG window result exceeds operator memory budget");
        }
      }
      return Value(std::move(out));
    }
    std::vector<Value> elems;
    elems.reserve(ptrs.size());
    for (const OrderedEntry* p : ptrs) {
      elems.push_back(p->val);
    }
    std::string elem_type =
        InferWindowArrayElementType(window_, input_schema_, elems);
    return Value::Array(std::move(elems), std::move(elem_type));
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
  size_t charged_bytes_{0};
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
    minmax_.reset();
    ClearSliceRows();
    window_deque_.clear();
    deque_bytes_ = 0;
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
      const size_t refill = std::min<size_t>(
          QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes,
          std::max<size_t>(65536, budget_bytes_ / 4));
      deque_grant_cache_.emplace(grant_, refill);
    }
    if (total_rows_ == 0) {
      mode_ = Mode::kConstantValue;
      const_val_ = Value();
      return Status::kSuccess;
    }
    const std::string& fn = call_.function;

    if (fn == "PERCENTILE_CONT" || fn == "PERCENTILE_DISC") {
      if (call_.args.size() < 2) {
        mode_ = Mode::kConstantValue;
        const_val_ = Value();
        return Status::kSuccess;
      }
      ExternalSorter::Options opts;
      opts.spill_store = store_;
      opts.memory_budget_bytes = budget_bytes_;
      opts.grant = grant_;
      opts.keys = {OocSortKey{.column_index = 0,
                              .ascending = true,
                              .nulls_first = true,
                              .collation = Collation::kNone}};
      opts.force_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
      opts.register_consumer_guard = false;
      ExternalSorter sorter(std::move(opts));

      Row first_row;
      uint64_t null_count = 0;
      uint64_t non_null_count = 0;
      RETURN_IF_FAIL(ForEachQuantileInput(&first_row, [&](Value v) -> Status {
        if (v.IsNull()) {
          ++null_count;
          return Status::kSuccess;
        }
        std::optional<double> parsed;
        if (v.type == ValueType::kVarChar && !v.IsInterval()) {
          double candidate = 0.0;
          if (ParseStrictDouble(v.AsStringView(), &candidate)) {
            parsed = candidate;
          }
        }
        if (fn == "PERCENTILE_CONT" && v.type != ValueType::kInt64 &&
            v.type != ValueType::kDouble && v.type != ValueType::kNumeric &&
            !parsed.has_value()) {
          return StatusError(StatusCode::kInvalidArgument,
                             "numeric value required");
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
        mode_ = Mode::kConstantValue;
        const_val_ = Value();
        return Status::kSuccess;
      }

      ASSIGN_OR_RETURN(
          Value, p_value,
          EvalWindowExpr(call_.args[1], first_row, input_schema_, txn_));
      if (p_value.IsNull()) {
        mode_ = Mode::kConstantValue;
        const_val_ = Value();
        return Status::kSuccess;
      }
      double p = 0.0;
      if (p_value.type == ValueType::kDouble) {
        p = p_value.value.double_value;
      } else if (p_value.type == ValueType::kNumeric) {
        p = p_value.value.numeric_value.ToDouble();
      } else if (p_value.type == ValueType::kInt64) {
        p = NumericValueOf(p_value);
      } else if (p_value.type == ValueType::kVarChar) {
        if (!ParseStrictDouble(p_value.AsStringView(), &p)) {
          mode_ = Mode::kConstantValue;
          const_val_ = Value();
          return Status::kSuccess;
        }
      } else {
        return StatusError(StatusCode::kInvalidArgument,
                           "PERCENTILE argument must be numeric");
      }
      if (!std::isfinite(p) || p < 0.0 || p > 1.0) {
        return StatusError(StatusCode::kInvalidArgument,
                           "PERCENTILE argument must be between 0 and 1");
      }

      double rank = 0.0;
      uint64_t lo_idx = 0;
      uint64_t hi_idx = 0;
      if (fn == "PERCENTILE_DISC") {
        // GoogleSQL PERCENTILE_DISC returns the first value with
        // cume_dist >= p, i.e. 0-based index max(1, ceil(p * n)) - 1.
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
      std::optional<double> lo_parsed;
      Value hi_val;
      std::optional<double> hi_parsed;
      const bool need_lo =
          (fn == "PERCENTILE_CONT") && (lo_idx >= effective_nulls);
      const bool need_hi = (hi_idx >= effective_nulls);
      if (need_lo || need_hi) {
        RETURN_IF_FAIL(sorter.Finish());
        const uint64_t lo_target = need_lo ? (lo_idx - effective_nulls) : 0;
        const uint64_t hi_target = need_hi ? (hi_idx - effective_nulls) : 0;
        const uint64_t stop_at = need_hi ? hi_target : lo_target;
        Row srow;
        uint64_t idx = 0;
        while (idx <= stop_at) {
          ASSIGN_OR_RETURN(bool, got, sorter.NextRow(&srow));
          if (!got) {
            break;
          }
          if (need_lo && idx == lo_target) {
            lo_val = srow.values_[1];
            if (!srow.values_[2].IsNull()) {
              lo_parsed = srow.values_[2].value.double_value;
            }
          }
          if (need_hi && idx == hi_target) {
            hi_val = srow.values_[1];
            if (!srow.values_[2].IsNull()) {
              hi_parsed = srow.values_[2].value.double_value;
            }
          }
          ++idx;
        }
      }

      mode_ = Mode::kConstantValue;
      if (fn == "PERCENTILE_DISC") {
        const_val_ = std::move(hi_val);
        return Status::kSuccess;
      }
      if (lo_idx == hi_idx) {
        if (lo_val.IsNull()) {
          const_val_ = Value();
        } else if (lo_val.type == ValueType::kInt64 ||
                   lo_val.type == ValueType::kDouble ||
                   lo_val.type == ValueType::kNumeric) {
          const_val_ = Value(NumericValueOf(lo_val));
        } else {
          const_val_ = std::move(lo_val);
        }
        return Status::kSuccess;
      }
      if (lo_val.IsNull() && hi_val.IsNull()) {
        const_val_ = Value();
        return Status::kSuccess;
      }
      if (lo_val.IsNull()) {
        const_val_ = Value(hi_parsed.value_or(NumericValueOf(hi_val)));
        return Status::kSuccess;
      }
      if (hi_val.IsNull()) {
        const_val_ = Value(lo_parsed.value_or(NumericValueOf(lo_val)));
        return Status::kSuccess;
      }
      const double a = lo_parsed.value_or(NumericValueOf(lo_val));
      const double b = hi_parsed.value_or(NumericValueOf(hi_val));
      const double frac = rank - static_cast<double>(lo_idx);
      const_val_ = Value((a * (1.0 - frac)) + (b * frac));
      return Status::kSuccess;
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
        mode_ = Mode::kConstantValue;
        const_val_ = Value(1.0);
        return Status::kSuccess;
      }
      mode_ = Mode::kCumeDist;
      peer_reader_ = std::make_unique<SegmentRowReader>(
          store_, seg_id_, std::max<size_t>(4096, budget_bytes_ / 4));
      return peer_reader_->Open();
    }
    if (fn == "NTILE") {
      if (call_.args.empty()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "NTILE requires an argument");
      }
      Row first_row;
      ASSIGN_OR_RETURN(bool, got, cur_reader_.Next(&first_row));
      if (!got) {
        return Status::kSuccess;
      }
      ASSIGN_OR_RETURN(
          Value, bv,
          EvalWindowExpr(call_.args[0], first_row, input_schema_, txn_));
      if (bv.IsNull()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "The N value (number of buckets) for the NTILE "
                           "function must not be NULL");
      }
      if (bv.type != ValueType::kInt64) {
        return StatusError(StatusCode::kInvalidArgument,
                           "NTILE requires an integer bucket count");
      }
      const int64_t buckets = bv.value.int_value;
      if (buckets <= 0) {
        return StatusError(StatusCode::kInvalidArgument,
                           "The N value (number of buckets) for the NTILE "
                           "function must be positive");
      }
      ntile_base_ = total_rows_ / static_cast<uint64_t>(buckets);
      ntile_extra_ = total_rows_ % static_cast<uint64_t>(buckets);
      ntile_bucket_ = 0;
      ntile_left_in_bucket_ = 0;
      buffered_first_row_ = std::move(first_row);
      mode_ = Mode::kNtile;
      return Status::kSuccess;
    }
    if (fn == "LAG" || fn == "LEAD") {
      if (call_.args.empty()) {
        return StatusError(StatusCode::kInvalidArgument,
                           fn + " requires at least one argument");
      }
      if (call_.args.size() > 1 && !IsStaticScalarExpr(call_.args[1])) {
        lag_lead_dynamic_ = true;
        indexed_reader_ = std::make_unique<SegmentIndexedReader>(
            store_, seg_id_, std::max<size_t>(4096, budget_bytes_ / 4));
        RETURN_IF_FAIL(indexed_reader_->Open());
        mode_ = (fn == "LAG") ? Mode::kLag : Mode::kLead;
        return Status::kSuccess;
      }
      int64_t off = 1;
      if (call_.args.size() > 1) {
        ASSIGN_OR_RETURN(
            int64_t, parsed_off,
            ParseConstantIntOffset(
                call_.args[1], txn_,
                fn == "LAG"
                    ? "The offset to the function LAG must not be null"
                    : "The offset to the function LEAD must not be null",
                fn == "LAG"
                    ? "The offset to the function LAG must be an integer"
                    : "The offset to the function LEAD must be an integer",
                fn == "LAG"
                    ? "The offset to the function LAG must not be negative"
                    : "The offset to the function LEAD must not be negative"));
        off = parsed_off;
      }
      lag_lead_offset_ = static_cast<uint64_t>(off);
      if (fn == "LAG") {
        mode_ = Mode::kLag;
        if (lag_lead_offset_ > 0 && lag_lead_offset_ < total_rows_) {
          peer_reader_ = std::make_unique<SegmentRowReader>(
              store_, seg_id_, std::max<size_t>(4096, budget_bytes_ / 4));
          RETURN_IF_FAIL(peer_reader_->Open());
        }
      } else {
        mode_ = Mode::kLead;
        if (lag_lead_offset_ < total_rows_) {
          peer_reader_ = std::make_unique<SegmentRowReader>(
              store_, seg_id_, std::max<size_t>(4096, budget_bytes_ / 4));
          RETURN_IF_FAIL(peer_reader_->Open());
          Row discard;
          for (uint64_t i = 0; i < lag_lead_offset_; ++i) {
            ASSIGN_OR_RETURN(bool, ok, peer_reader_->Next(&discard));
            if (!ok) {
              break;
            }
          }
        }
      }
      return Status::kSuccess;
    }

    // Aggregates / Value functions over frames.
    const bool is_whole_partition =
        (!call_.has_frame && call_.order_by.empty()) ||
        (call_.has_frame &&
         call_.frame_start.type == WindowFrameBoundType::kUnboundedPreceding &&
         call_.frame_end.type == WindowFrameBoundType::kUnboundedFollowing);

    const bool dynamic_nth = IsDynamicNthCall(call_);

    if (is_whole_partition && call_.exclusion == WindowFrameExclusion::kNone &&
        !call_.distinct && StreamingWindowAggState::SupportsStreaming(call_) &&
        !dynamic_nth) {
      StreamingWindowAggState agg(call_, input_schema_, txn_);
      RETURN_IF_FAIL(agg.InitNthConstant());
      SegmentRowReader scan(store_, seg_id_,
                            std::max<size_t>(4096, budget_bytes_ / 4));
      RETURN_IF_FAIL(scan.Open());
      Row r;
      while (true) {
        ASSIGN_OR_RETURN(bool, got, scan.Next(&r));
        if (!got) {
          break;
        }
        RETURN_IF_FAIL(agg.AddRow(r));
      }
      const_val_ = agg.Result();
      mode_ = Mode::kConstantValue;
      return Status::kSuccess;
    }

    if (is_whole_partition && call_.exclusion == WindowFrameExclusion::kNone &&
        IsCollectionWindowAgg(call_)) {
      ASSIGN_OR_RETURN(Value, res, EvalWholePartitionCollectionAgg());
      const_val_ = std::move(res);
      mode_ = Mode::kConstantValue;
      return Status::kSuccess;
    }

    if (is_whole_partition && call_.exclusion == WindowFrameExclusion::kNone &&
        fn == "APPROX_QUANTILES") {
      if (call_.args.size() < 2) {
        mode_ = Mode::kConstantValue;
        const_val_ = Value();
        return Status::kSuccess;
      }
      ExternalSorter::Options opts;
      opts.spill_store = store_;
      opts.memory_budget_bytes = budget_bytes_;
      opts.grant = grant_;
      opts.keys = {OocSortKey{
          .column_index = 0, .ascending = true, .nulls_first = true}};
      opts.register_consumer_guard = false;
      ExternalSorter sorter(opts);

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
        mode_ = Mode::kConstantValue;
        const_val_ = Value();
        return Status::kSuccess;
      }
      ASSIGN_OR_RETURN(
          Value, n_value,
          EvalWindowExpr(call_.args[1], first_row, input_schema_, txn_));
      if (n_value.IsNull()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "Null number of quantiles is not supported");
      }
      int64_t num = -1;
      if (n_value.type == ValueType::kInt64) {
        num = n_value.value.int_value;
      } else if (n_value.type == ValueType::kDouble) {
        const double d = n_value.value.double_value;
        if (std::isnan(d) || d < 1.0 || d > 100000.0) {
          return StatusError(StatusCode::kInvalidArgument,
                             "Invalid number of quantiles");
        }
        num = static_cast<int64_t>(d);
      } else {
        return StatusError(StatusCode::kInvalidArgument,
                           "APPROX_QUANTILES requires an integer count");
      }
      if (num <= 0 || num > 100000) {
        return StatusError(StatusCode::kInvalidArgument,
                           "Invalid number of quantiles");
      }
      RETURN_IF_FAIL(sorter.Finish());
      std::vector<uint64_t> targets;
      targets.reserve(static_cast<size_t>(num) + 1);
      for (int64_t i = 0; i <= num; ++i) {
        const platform::Int128 idx128 =
            static_cast<platform::Int128>(i) *
            static_cast<platform::Int128>(kept_count - 1) /
            static_cast<platform::Int128>(num);
        targets.push_back(static_cast<uint64_t>(idx128));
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
      const_val_ = Value::Array(std::move(quantiles), elem_type);
      mode_ = Mode::kConstantValue;
      return Status::kSuccess;
    }

    // Standard single-pass or monotonic prefix frames:
    //   1. Default with ORDER BY: RANGE UNBOUNDED PRECEDING .. CURRENT ROW
    //   2. ROWS UNBOUNDED PRECEDING .. CURRENT ROW / k PRECEDING / k FOLLOWING
    //   3. RANGE UNBOUNDED PRECEDING .. CURRENT ROW
    const bool is_default_range_prefix =
        !call_.has_frame && !call_.order_by.empty();
    const bool is_explicit_unbounded_start =
        call_.has_frame &&
        call_.frame_start.type == WindowFrameBoundType::kUnboundedPreceding;
    const bool use_streaming_prefix =
        !call_.distinct && StreamingWindowAggState::SupportsStreaming(call_) &&
        !dynamic_nth;
    const bool use_collection_prefix = IsCollectionWindowAgg(call_);
    if ((is_default_range_prefix || is_explicit_unbounded_start) &&
        call_.exclusion == WindowFrameExclusion::kNone &&
        (use_streaming_prefix || use_collection_prefix)) {
      if (use_collection_prefix) {
        prefix_collection_agg_ = std::make_unique<CollectionWindowAggState>(
            call_, input_schema_, txn_, budget_bytes_, grant_,
            /*reverse_order=*/false);
      } else {
        prefix_agg_ = std::make_unique<StreamingWindowAggState>(
            call_, input_schema_, txn_);
        RETURN_IF_FAIL(prefix_agg_->InitNthConstant());
      }

      if (is_default_range_prefix ||
          ((call_.frame_unit == WindowFrameUnit::kRange ||
            call_.frame_unit == WindowFrameUnit::kGroups) &&
           call_.frame_end.type == WindowFrameBoundType::kCurrentRow)) {
        if (call_.has_frame && call_.frame_unit == WindowFrameUnit::kGroups &&
            call_.order_by.empty()) {
          return StatusError(StatusCode::kInvalidArgument,
                             "GROUPS frame requires an ORDER BY key");
        }
        if (order_slots_.empty()) {
          // Every row in the partition is a peer -> same as whole partition.
          if (use_collection_prefix) {
            prefix_collection_agg_.reset();
            ASSIGN_OR_RETURN(Value, res, EvalWholePartitionCollectionAgg());
            const_val_ = std::move(res);
            mode_ = Mode::kConstantValue;
            return Status::kSuccess;
          }
          SegmentRowReader scan(store_, seg_id_,
                                std::max<size_t>(4096, budget_bytes_ / 4));
          RETURN_IF_FAIL(scan.Open());
          Row r;
          while (true) {
            ASSIGN_OR_RETURN(bool, got, scan.Next(&r));
            if (!got) {
              break;
            }
            RETURN_IF_FAIL(prefix_agg_->AddRow(r));
          }
          const_val_ = prefix_agg_->Result();
          mode_ = Mode::kConstantValue;
          return Status::kSuccess;
        }
        peer_reader_ = std::make_unique<SegmentRowReader>(
            store_, seg_id_, std::max<size_t>(4096, budget_bytes_ / 4));
        RETURN_IF_FAIL(peer_reader_->Open());
        mode_ = Mode::kPrefixRangePeer;
        return Status::kSuccess;
      }

      if (call_.frame_unit == WindowFrameUnit::kRows) {
        if (call_.frame_end.type == WindowFrameBoundType::kCurrentRow) {
          mode_ = Mode::kPrefixRowsCurrent;
          return Status::kSuccess;
        }
        if (call_.frame_end.type == WindowFrameBoundType::kOffsetPreceding) {
          ASSIGN_OR_RETURN(
              int64_t, off,
              ParseConstantIntOffset(call_.frame_end.offset, txn_,
                                     "Window frame offset for PRECEDING or "
                                     "FOLLOWING cannot be NULL",
                                     "ROWS offset must be a constant integer",
                                     "Window frame offset for PRECEDING or "
                                     "FOLLOWING must be non-negative"));
          lag_lead_offset_ = static_cast<uint64_t>(off);
          peer_reader_ = std::make_unique<SegmentRowReader>(
              store_, seg_id_, std::max<size_t>(4096, budget_bytes_ / 4));
          RETURN_IF_FAIL(peer_reader_->Open());
          mode_ = Mode::kPrefixRowsPreceding;
          return Status::kSuccess;
        }
        if (call_.frame_end.type == WindowFrameBoundType::kOffsetFollowing) {
          ASSIGN_OR_RETURN(
              int64_t, off,
              ParseConstantIntOffset(call_.frame_end.offset, txn_,
                                     "Window frame offset for PRECEDING or "
                                     "FOLLOWING cannot be NULL",
                                     "ROWS offset must be a constant integer",
                                     "Window frame offset for PRECEDING or "
                                     "FOLLOWING must be non-negative"));
          lag_lead_offset_ = static_cast<uint64_t>(off);
          peer_reader_ = std::make_unique<SegmentRowReader>(
              store_, seg_id_, std::max<size_t>(4096, budget_bytes_ / 4));
          RETURN_IF_FAIL(peer_reader_->Open());
          // Pre-advance `off` rows into prefix_agg_ (rows 0..min(total_rows_-1,
          // off)).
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
          return Status::kSuccess;
        }
      }
      // Unhandled prefix shape (e.g. RANGE with offset end): release unused
      // prefix accumulator before falling through to general frame handling.
      prefix_agg_.reset();
      prefix_collection_agg_.reset();
    }

    // Invertible suffix `ROWS ... CURRENT ROW / k PRECEDING / k FOLLOWING ..
    // UNBOUNDED FOLLOWING`:
    if (call_.has_frame &&
        call_.frame_end.type == WindowFrameBoundType::kUnboundedFollowing &&
        call_.frame_unit == WindowFrameUnit::kRows &&
        call_.exclusion == WindowFrameExclusion::kNone &&
        StreamingWindowAggState::SupportsInvertibleSubtract(call_)) {
      int64_t start_delta = 0;  // lo = clamp(k + start_delta)
      bool clamped_empty_on_huge = false;
      if (call_.frame_start.type == WindowFrameBoundType::kOffsetPreceding) {
        ASSIGN_OR_RETURN(
            int64_t, off,
            ParseConstantIntOffset(
                call_.frame_start.offset, txn_,
                "Window frame offset for PRECEDING or FOLLOWING cannot be NULL",
                "ROWS offset must be a constant integer",
                "Window frame offset for PRECEDING or FOLLOWING must be "
                "non-negative"));
        start_delta = -off;
      } else if (call_.frame_start.type ==
                 WindowFrameBoundType::kOffsetFollowing) {
        ASSIGN_OR_RETURN(
            int64_t, off,
            ParseConstantIntOffset(
                call_.frame_start.offset, txn_,
                "Window frame offset for PRECEDING or FOLLOWING cannot be NULL",
                "ROWS offset must be a constant integer",
                "Window frame offset for PRECEDING or FOLLOWING must be "
                "non-negative"));
        start_delta = off;
        clamped_empty_on_huge = true;
      }
      prefix_agg_ =
          std::make_unique<StreamingWindowAggState>(call_, input_schema_, txn_);
      SegmentRowReader scan(store_, seg_id_,
                            std::max<size_t>(4096, budget_bytes_ / 4));
      RETURN_IF_FAIL(scan.Open());
      peer_reader_ = std::make_unique<SegmentRowReader>(
          store_, seg_id_, std::max<size_t>(4096, budget_bytes_ / 4));
      RETURN_IF_FAIL(peer_reader_->Open());
      const uint64_t skip_rows =
          start_delta > 0 ? std::min<uint64_t>(
                                static_cast<uint64_t>(start_delta), total_rows_)
                          : 0;
      Row r;
      for (uint64_t idx = 0; idx < skip_rows; ++idx) {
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
      while (true) {
        ASSIGN_OR_RETURN(bool, got, scan.Next(&r));
        if (!got) {
          break;
        }
        RETURN_IF_FAIL(prefix_agg_->AddRow(r));
      }
      if (clamped_empty_on_huge && start_delta > 0) {
        // start_delta rows already skipped before initial accumulation.
      }
      sliding_start_delta_ = start_delta;
      mode_ = Mode::kSuffixInvertibleRows;
      return Status::kSuccess;
    }

    // Suffix frames (`ROWS CURRENT ROW / k PRECEDING / k FOLLOWING ..
    // UNBOUNDED FOLLOWING` and `RANGE CURRENT ROW .. UNBOUNDED FOLLOWING`)
    // for STRING_AGG / ARRAY_AGG: evaluate via a reverse pass over `seg_id_`
    // using `CollectionWindowAggState` (O(K) with LIMIT K, or O(result size))
    // and stream the per-row results back from a temporary spill segment.
    if (call_.has_frame &&
        call_.frame_end.type == WindowFrameBoundType::kUnboundedFollowing &&
        call_.exclusion == WindowFrameExclusion::kNone &&
        IsCollectionWindowAgg(call_)) {
      if (call_.frame_unit == WindowFrameUnit::kRows &&
          call_.frame_start.type != WindowFrameBoundType::kUnboundedFollowing) {
        int64_t start_delta = 0;
        if (call_.frame_start.type == WindowFrameBoundType::kOffsetPreceding) {
          ASSIGN_OR_RETURN(
              int64_t, off,
              ParseConstantIntOffset(
                  call_.frame_start.offset, txn_,
                  "Window frame offset for PRECEDING or FOLLOWING cannot be "
                  "NULL",
                  "ROWS offset must be a constant integer",
                  "Window frame offset for PRECEDING or FOLLOWING must be "
                  "non-negative"));
          start_delta = -off;
        } else if (call_.frame_start.type ==
                   WindowFrameBoundType::kOffsetFollowing) {
          ASSIGN_OR_RETURN(
              int64_t, off,
              ParseConstantIntOffset(
                  call_.frame_start.offset, txn_,
                  "Window frame offset for PRECEDING or FOLLOWING cannot be "
                  "NULL",
                  "ROWS offset must be a constant integer",
                  "Window frame offset for PRECEDING or FOLLOWING must be "
                  "non-negative"));
          start_delta = off;
        }
        RETURN_IF_FAIL(EvalSuffixRowsCollectionAgg(start_delta));
        mode_ = Mode::kSuffixMaterialized;
        return Status::kSuccess;
      }
      if ((call_.frame_unit == WindowFrameUnit::kRange ||
           call_.frame_unit == WindowFrameUnit::kGroups) &&
          call_.frame_start.type == WindowFrameBoundType::kCurrentRow) {
        if (order_slots_.empty()) {
          ASSIGN_OR_RETURN(Value, res, EvalWholePartitionCollectionAgg());
          const_val_ = std::move(res);
          mode_ = Mode::kConstantValue;
          return Status::kSuccess;
        }
        RETURN_IF_FAIL(EvalSuffixRangePeerCollectionAgg());
        mode_ = Mode::kSuffixMaterialized;
        return Status::kSuccess;
      }
    }

    auto parse_rows_delta = [&](const WindowFrameBound& b,
                                bool is_start) -> StatusOr<int64_t> {
      switch (b.type) {
        case WindowFrameBoundType::kCurrentRow:
          return int64_t{0};
        case WindowFrameBoundType::kOffsetPreceding: {
          ASSIGN_OR_RETURN(
              int64_t, off,
              ParseConstantIntOffset(b.offset, txn_,
                                     "Window frame offset for PRECEDING or "
                                     "FOLLOWING cannot be NULL",
                                     "ROWS offset must be a constant integer",
                                     "Window frame offset for PRECEDING or "
                                     "FOLLOWING must be non-negative"));
          return -off;
        }
        case WindowFrameBoundType::kOffsetFollowing: {
          ASSIGN_OR_RETURN(
              int64_t, off,
              ParseConstantIntOffset(b.offset, txn_,
                                     "Window frame offset for PRECEDING or "
                                     "FOLLOWING cannot be NULL",
                                     "ROWS offset must be a constant integer",
                                     "Window frame offset for PRECEDING or "
                                     "FOLLOWING must be non-negative"));
          return off;
        }
        case WindowFrameBoundType::kUnboundedPreceding:
          return is_start ? std::numeric_limits<int64_t>::min() / 2 : 0;
        case WindowFrameBoundType::kUnboundedFollowing:
          return is_start ? 0 : std::numeric_limits<int64_t>::max() / 2;
      }
      return int64_t{0};
    };

    // Dynamic `NTH_VALUE(expr, dynamic_n)` over whole-partition or explicit
    // ROWS frames (unframed ORDER BY defaults to RANGE .. CURRENT ROW below):
    if (dynamic_nth &&
        ((!call_.has_frame && is_whole_partition) ||
         (call_.has_frame && call_.frame_unit == WindowFrameUnit::kRows))) {
      if (is_whole_partition) {
        sliding_start_delta_ = std::numeric_limits<int64_t>::min() / 2;
        sliding_end_delta_ = std::numeric_limits<int64_t>::max() / 2;
      } else {
        if (call_.frame_start.type ==
                WindowFrameBoundType::kUnboundedFollowing ||
            call_.frame_end.type == WindowFrameBoundType::kUnboundedPreceding) {
          mode_ = Mode::kConstantValue;
          const_val_ = Value();
          return Status::kSuccess;
        }
        ASSIGN_OR_RETURN(int64_t, sd,
                         parse_rows_delta(call_.frame_start, true));
        sliding_start_delta_ = sd;
        ASSIGN_OR_RETURN(int64_t, ed, parse_rows_delta(call_.frame_end, false));
        sliding_end_delta_ = ed;
      }
      indexed_reader_ = std::make_unique<SegmentIndexedReader>(
          store_, seg_id_, std::max<size_t>(4096, budget_bytes_ / 4));
      RETURN_IF_FAIL(indexed_reader_->Open());
      dynamic_nth_use_range_ = false;
      mode_ = Mode::kDynamicNthRange;
      return Status::kSuccess;
    }

    // Finite sliding ROWS frame `[k + start_delta, k + end_delta]`:
    if (call_.has_frame && call_.frame_unit == WindowFrameUnit::kRows &&
        call_.frame_start.type != WindowFrameBoundType::kUnboundedFollowing &&
        call_.frame_end.type != WindowFrameBoundType::kUnboundedPreceding) {
      ASSIGN_OR_RETURN(int64_t, start_delta_val,
                       parse_rows_delta(call_.frame_start, true));
      sliding_start_delta_ = start_delta_val;
      ASSIGN_OR_RETURN(int64_t, end_delta_val,
                       parse_rows_delta(call_.frame_end, false));
      sliding_end_delta_ = end_delta_val;

      // Prefer O(1) two-cursor invertible mode whenever valid & clean!
      if (call_.exclusion == WindowFrameExclusion::kNone && !call_.distinct &&
          StreamingWindowAggState::SupportsInvertibleSubtract(call_)) {
        prefix_agg_ = std::make_unique<StreamingWindowAggState>(
            call_, input_schema_, txn_);
        peer_reader_ = std::make_unique<SegmentRowReader>(
            store_, seg_id_, std::max<size_t>(4096, budget_bytes_ / 4));
        RETURN_IF_FAIL(peer_reader_->Open());
        lo_reader_ = std::make_unique<SegmentRowReader>(
            store_, seg_id_, std::max<size_t>(4096, budget_bytes_ / 4));
        RETURN_IF_FAIL(lo_reader_->Open());
        hi_pos_ = 0;
        lo_pos_ = 0;
        mode_ = Mode::kSlidingInvertibleRows;
        return Status::kSuccess;
      }

      // Bounded deque sliding window with a reader buffer sized at
      // max(4 KiB, `budget_bytes_ / 4`):
      peer_reader_ = std::make_unique<SegmentRowReader>(
          store_, seg_id_, std::max<size_t>(4096, budget_bytes_ / 4));
      RETURN_IF_FAIL(peer_reader_->Open());
      deque_lo_ = 0;
      deque_hi_loaded_ = 0;
      ClearSliceRows();
      mode_ = Mode::kSlidingDequeRows;
      return Status::kSuccess;
    }

    // Streaming RANGE frames (`RANGE BETWEEN ... AND ...`), including numeric
    // & DATE/INTERVAL offset frames over single ORDER BY key and peer-only
    // RANGE frames (`CURRENT ROW .. CURRENT ROW / UNBOUNDED FOLLOWING`):
    if (!call_.has_frame || call_.frame_unit == WindowFrameUnit::kRange) {
      const WindowFrameBound start_b =
          call_.has_frame
              ? call_.frame_start
              : WindowFrameBound{
                    .type = WindowFrameBoundType::kUnboundedPreceding,
                    .offset = nullptr};
      const WindowFrameBound end_b =
          call_.has_frame
              ? call_.frame_end
              : (call_.order_by.empty()
                     ? WindowFrameBound{.type = WindowFrameBoundType::
                                            kUnboundedFollowing,
                                        .offset = nullptr}
                     : WindowFrameBound{
                           .type = WindowFrameBoundType::kCurrentRow,
                           .offset = nullptr});
      const bool has_offset =
          start_b.type == WindowFrameBoundType::kOffsetPreceding ||
          start_b.type == WindowFrameBoundType::kOffsetFollowing ||
          end_b.type == WindowFrameBoundType::kOffsetPreceding ||
          end_b.type == WindowFrameBoundType::kOffsetFollowing;
      if (has_offset && order_slots_.size() != 1) {
        return StatusError(
            StatusCode::kInvalidArgument,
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
          espec, std::max<size_t>(4096, budget_bytes_ / 4));
      RETURN_IF_FAIL(range_scanner_->Open());

      if (dynamic_nth) {
        indexed_reader_ = std::make_unique<SegmentIndexedReader>(
            store_, seg_id_, std::max<size_t>(4096, budget_bytes_ / 4));
        RETURN_IF_FAIL(indexed_reader_->Open());
        dynamic_nth_use_range_ = true;
        mode_ = Mode::kDynamicNthRange;
        return Status::kSuccess;
      }

      if (call_.exclusion == WindowFrameExclusion::kNone && !call_.distinct &&
          StreamingWindowAggState::SupportsInvertibleSubtract(call_)) {
        prefix_agg_ = std::make_unique<StreamingWindowAggState>(
            call_, input_schema_, txn_);
        peer_reader_ = std::make_unique<SegmentRowReader>(
            store_, seg_id_, std::max<size_t>(4096, budget_bytes_ / 4));
        RETURN_IF_FAIL(peer_reader_->Open());
        lo_reader_ = std::make_unique<SegmentRowReader>(
            store_, seg_id_, std::max<size_t>(4096, budget_bytes_ / 4));
        RETURN_IF_FAIL(lo_reader_->Open());
        hi_pos_ = 0;
        lo_pos_ = 0;
        mode_ = Mode::kSlidingInvertibleRange;
        return Status::kSuccess;
      }

      if (StreamingWindowAggState::SupportsStreaming(call_) ||
          call_.frame_start.type != WindowFrameBoundType::kUnboundedPreceding ||
          call_.frame_end.type != WindowFrameBoundType::kUnboundedFollowing) {
        peer_reader_ = std::make_unique<SegmentRowReader>(
            store_, seg_id_, std::max<size_t>(4096, budget_bytes_ / 4));
        RETURN_IF_FAIL(peer_reader_->Open());
        deque_lo_ = 0;
        deque_hi_loaded_ = 0;
        ClearSliceRows();
        mode_ = Mode::kSlidingDequeRange;
        return Status::kSuccess;
      }
    }

    if (call_.has_frame && call_.frame_unit == WindowFrameUnit::kGroups) {
      if (call_.order_by.empty()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "GROUPS frame requires an ORDER BY key");
      }
      const WindowFrameBound start_b = call_.frame_start;
      const WindowFrameBound end_b = call_.frame_end;
      if (start_b.type == WindowFrameBoundType::kUnboundedFollowing) {
        return StatusError(StatusCode::kInvalidArgument,
                           "Window frame start cannot be UNBOUNDED FOLLOWING");
      }
      if (end_b.type == WindowFrameBoundType::kUnboundedPreceding) {
        return StatusError(StatusCode::kInvalidArgument,
                           "Window frame end cannot be UNBOUNDED PRECEDING");
      }
      ASSIGN_OR_RETURN(GroupsBoundSpec, sspec,
                       ParseGroupsBoundSpec(start_b, txn_, total_rows_));
      ASSIGN_OR_RETURN(GroupsBoundSpec, espec,
                       ParseGroupsBoundSpec(end_b, txn_, total_rows_));
      groups_scanner_ = std::make_unique<GroupsFrameScanner>(
          store_, seg_id_, total_rows_, order_slots_, sspec, espec,
          std::max<size_t>(4096, budget_bytes_ / 4));
      RETURN_IF_FAIL(groups_scanner_->Open());

      if (dynamic_nth) {
        indexed_reader_ = std::make_unique<SegmentIndexedReader>(
            store_, seg_id_, std::max<size_t>(4096, budget_bytes_ / 4));
        RETURN_IF_FAIL(indexed_reader_->Open());
        dynamic_nth_use_range_ = true;
        mode_ = Mode::kDynamicNthRange;
        return Status::kSuccess;
      }

      if (call_.exclusion == WindowFrameExclusion::kNone && !call_.distinct &&
          StreamingWindowAggState::SupportsInvertibleSubtract(call_)) {
        prefix_agg_ = std::make_unique<StreamingWindowAggState>(
            call_, input_schema_, txn_);
        peer_reader_ = std::make_unique<SegmentRowReader>(
            store_, seg_id_, std::max<size_t>(4096, budget_bytes_ / 4));
        RETURN_IF_FAIL(peer_reader_->Open());
        lo_reader_ = std::make_unique<SegmentRowReader>(
            store_, seg_id_, std::max<size_t>(4096, budget_bytes_ / 4));
        RETURN_IF_FAIL(lo_reader_->Open());
        hi_pos_ = 0;
        lo_pos_ = 0;
        mode_ = Mode::kSlidingInvertibleRange;
        return Status::kSuccess;
      }

      if (StreamingWindowAggState::SupportsStreaming(call_) ||
          call_.frame_start.type != WindowFrameBoundType::kUnboundedPreceding ||
          call_.frame_end.type != WindowFrameBoundType::kUnboundedFollowing) {
        peer_reader_ = std::make_unique<SegmentRowReader>(
            store_, seg_id_, std::max<size_t>(4096, budget_bytes_ / 4));
        RETURN_IF_FAIL(peer_reader_->Open());
        deque_lo_ = 0;
        deque_hi_loaded_ = 0;
        ClearSliceRows();
        mode_ = Mode::kSlidingDequeRange;
        return Status::kSuccess;
      }
    }

    // Small fallback check: non-streaming functions (e.g., ARRAY_AGG,
    // APPROX_*, STRING_AGG, COUNT(DISTINCT ...)) whose partition overflowed
    // `budget_bytes_` report clean OOM (`kMemoryLimitExceeded`).
    return StatusError(
        StatusCode::kMemoryLimitExceeded,
        "Skewed single partition overflowed operator memory budget for "
        "non-streaming window function: " +
            call_.function);
  }

  StatusOr<bool> Next(Row* row_out, Value* val_out) {
    if (k_ >= total_rows_) {
      ClearSliceRows();
      return false;
    }

    switch (mode_) {
      case Mode::kConstantValue: {
        ASSIGN_OR_RETURN(bool, got, cur_reader_.Next(row_out));
        if (!got) {
          return false;
        }
        *val_out = const_val_;
        ++k_;
        return true;
      }
      case Mode::kRowNumber: {
        ASSIGN_OR_RETURN(bool, got, cur_reader_.Next(row_out));
        if (!got) {
          return false;
        }
        *val_out = Value(static_cast<int64_t>(++k_));
        return true;
      }
      case Mode::kRankLike: {
        ASSIGN_OR_RETURN(bool, got, cur_reader_.Next(row_out));
        if (!got) {
          return false;
        }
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
        ++k_;
        return true;
      }
      case Mode::kCumeDist: {
        ASSIGN_OR_RETURN(bool, got, cur_reader_.Next(row_out));
        if (!got) {
          return false;
        }
        if (k_ >= cume_peer_end_rows_read_) {
          // Advance peer_reader_ through the next peer group starting at k_.
          if (!peer_lookahead_valid_) {
            ASSIGN_OR_RETURN(bool, pok,
                             peer_reader_->Next(&peer_lookahead_row_));
            if (pok) {
              peer_lookahead_keys_ =
                  ExtractKeys(peer_lookahead_row_, order_slots_);
              peer_lookahead_valid_ = true;
            }
          }
          uint64_t count_in_group = 0;
          if (peer_lookahead_valid_) {
            const std::vector<Value> group_keys = peer_lookahead_keys_;
            count_in_group = 1;
            peer_lookahead_valid_ = false;
            while (true) {
              Row nxt;
              ASSIGN_OR_RETURN(bool, pok, peer_reader_->Next(&nxt));
              if (!pok) {
                break;
              }
              std::vector<Value> nxt_keys = ExtractKeys(nxt, order_slots_);
              if (SamePartitionTuple(group_keys, nxt_keys)) {
                ++count_in_group;
              } else {
                peer_lookahead_row_ = std::move(nxt);
                peer_lookahead_keys_ = std::move(nxt_keys);
                peer_lookahead_valid_ = true;
                break;
              }
            }
          }
          cume_peer_end_rows_read_ = k_ + count_in_group;
        }
        *val_out = Value(static_cast<double>(cume_peer_end_rows_read_) /
                         static_cast<double>(total_rows_));
        ++k_;
        return true;
      }
      case Mode::kNtile: {
        if (k_ == 0 && buffered_first_row_.has_value()) {
          *row_out = std::move(*buffered_first_row_);
          buffered_first_row_.reset();
        } else {
          ASSIGN_OR_RETURN(bool, got, cur_reader_.Next(row_out));
          if (!got) {
            return false;
          }
        }
        while (ntile_left_in_bucket_ == 0) {
          ntile_left_in_bucket_ =
              ntile_base_ +
              (std::cmp_less(ntile_bucket_, ntile_extra_) ? 1 : 0);
          ++ntile_bucket_;
        }
        --ntile_left_in_bucket_;
        *val_out = Value(ntile_bucket_);
        ++k_;
        return true;
      }
      case Mode::kLag: {
        ASSIGN_OR_RETURN(bool, got, cur_reader_.Next(row_out));
        if (!got) {
          return false;
        }
        if (lag_lead_dynamic_) {
          ASSIGN_OR_RETURN(
              Value, ov,
              EvalWindowExpr(call_.args[1], *row_out, input_schema_, txn_));
          ASSIGN_OR_RETURN(
              int64_t, off_signed,
              ValidateIntOffsetValue(
                  ov, "The offset to the function LAG must not be null",
                  "The offset to the function LAG must be an integer",
                  "The offset to the function LAG must not be negative"));
          const auto off = static_cast<uint64_t>(off_signed);
          if (off == 0) {
            ASSIGN_OR_RETURN(
                Value, v,
                EvalWindowExpr(call_.args[0], *row_out, input_schema_, txn_));
            *val_out = std::move(v);
          } else if (off > k_) {
            if (call_.args.size() > 2) {
              ASSIGN_OR_RETURN(
                  Value, defv,
                  EvalWindowExpr(call_.args[2], *row_out, input_schema_, txn_));
              *val_out = std::move(defv);
            } else {
              *val_out = Value();
            }
          } else {
            Row src;
            RETURN_IF_FAIL(indexed_reader_->ReadAt(k_ - off, &src));
            ASSIGN_OR_RETURN(
                Value, v,
                EvalWindowExpr(call_.args[0], src, input_schema_, txn_));
            *val_out = std::move(v);
          }
          ++k_;
          return true;
        }
        if (k_ < lag_lead_offset_) {
          if (call_.args.size() > 2) {
            ASSIGN_OR_RETURN(
                Value, defv,
                EvalWindowExpr(call_.args[2], *row_out, input_schema_, txn_));
            *val_out = std::move(defv);
          } else {
            *val_out = Value();
          }
        } else if (lag_lead_offset_ == 0) {
          ASSIGN_OR_RETURN(
              Value, v,
              EvalWindowExpr(call_.args[0], *row_out, input_schema_, txn_));
          *val_out = std::move(v);
        } else {
          Row src;
          ASSIGN_OR_RETURN(bool, lok, peer_reader_->Next(&src));
          if (!lok) {
            *val_out = Value();
          } else {
            ASSIGN_OR_RETURN(
                Value, v,
                EvalWindowExpr(call_.args[0], src, input_schema_, txn_));
            *val_out = std::move(v);
          }
        }
        ++k_;
        return true;
      }
      case Mode::kLead: {
        ASSIGN_OR_RETURN(bool, got, cur_reader_.Next(row_out));
        if (!got) {
          return false;
        }
        if (lag_lead_dynamic_) {
          ASSIGN_OR_RETURN(
              Value, ov,
              EvalWindowExpr(call_.args[1], *row_out, input_schema_, txn_));
          ASSIGN_OR_RETURN(
              int64_t, off_signed,
              ValidateIntOffsetValue(
                  ov, "The offset to the function LEAD must not be null",
                  "The offset to the function LEAD must be an integer",
                  "The offset to the function LEAD must not be negative"));
          const auto off = static_cast<uint64_t>(off_signed);
          if (off == 0) {
            ASSIGN_OR_RETURN(
                Value, v,
                EvalWindowExpr(call_.args[0], *row_out, input_schema_, txn_));
            *val_out = std::move(v);
          } else if (off >= total_rows_ || k_ >= total_rows_ - off) {
            if (call_.args.size() > 2) {
              ASSIGN_OR_RETURN(
                  Value, defv,
                  EvalWindowExpr(call_.args[2], *row_out, input_schema_, txn_));
              *val_out = std::move(defv);
            } else {
              *val_out = Value();
            }
          } else {
            Row dst;
            RETURN_IF_FAIL(indexed_reader_->ReadAt(k_ + off, &dst));
            ASSIGN_OR_RETURN(
                Value, v,
                EvalWindowExpr(call_.args[0], dst, input_schema_, txn_));
            *val_out = std::move(v);
          }
          ++k_;
          return true;
        }
        if (k_ + lag_lead_offset_ >= total_rows_) {
          if (call_.args.size() > 2) {
            ASSIGN_OR_RETURN(
                Value, defv,
                EvalWindowExpr(call_.args[2], *row_out, input_schema_, txn_));
            *val_out = std::move(defv);
          } else {
            *val_out = Value();
          }
        } else if (lag_lead_offset_ == 0) {
          ASSIGN_OR_RETURN(
              Value, v,
              EvalWindowExpr(call_.args[0], *row_out, input_schema_, txn_));
          *val_out = std::move(v);
        } else {
          Row dst;
          ASSIGN_OR_RETURN(bool, dok, peer_reader_->Next(&dst));
          if (!dok) {
            *val_out = Value();
          } else {
            ASSIGN_OR_RETURN(
                Value, v,
                EvalWindowExpr(call_.args[0], dst, input_schema_, txn_));
            *val_out = std::move(v);
          }
        }
        ++k_;
        return true;
      }
      case Mode::kPrefixRowsCurrent: {
        ASSIGN_OR_RETURN(bool, got, cur_reader_.Next(row_out));
        if (!got) {
          return false;
        }
        RETURN_IF_FAIL(AddPrefixRow(*row_out));
        ASSIGN_OR_RETURN(Value, res, PrefixResult());
        *val_out = std::move(res);
        ++k_;
        return true;
      }
      case Mode::kPrefixRowsPreceding: {
        ASSIGN_OR_RETURN(bool, got, cur_reader_.Next(row_out));
        if (!got) {
          return false;
        }
        if (k_ < lag_lead_offset_) {
          *val_out = (call_.function == "COUNT" || call_.function == "COUNTIF")
                         ? Value(int64_t{0})
                         : Value();
        } else {
          Row r;
          ASSIGN_OR_RETURN(bool, rok, peer_reader_->Next(&r));
          if (rok) {
            RETURN_IF_FAIL(AddPrefixRow(r));
          }
          ASSIGN_OR_RETURN(Value, res, PrefixResult());
          *val_out = std::move(res);
        }
        ++k_;
        return true;
      }
      case Mode::kPrefixRowsFollowing: {
        ASSIGN_OR_RETURN(bool, got, cur_reader_.Next(row_out));
        if (!got) {
          return false;
        }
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
        ++k_;
        return true;
      }
      case Mode::kPrefixRangePeer: {
        ASSIGN_OR_RETURN(bool, got, cur_reader_.Next(row_out));
        if (!got) {
          return false;
        }
        if (k_ >= cume_peer_end_rows_read_) {
          if (!peer_lookahead_valid_) {
            ASSIGN_OR_RETURN(bool, pok,
                             peer_reader_->Next(&peer_lookahead_row_));
            if (pok) {
              peer_lookahead_keys_ =
                  ExtractKeys(peer_lookahead_row_, order_slots_);
              peer_lookahead_valid_ = true;
            }
          }
          uint64_t count_in_group = 0;
          if (peer_lookahead_valid_) {
            const std::vector<Value> group_keys = peer_lookahead_keys_;
            RETURN_IF_FAIL(AddPrefixRow(peer_lookahead_row_));
            count_in_group = 1;
            peer_lookahead_valid_ = false;
            while (true) {
              Row nxt;
              ASSIGN_OR_RETURN(bool, pok, peer_reader_->Next(&nxt));
              if (!pok) {
                break;
              }
              std::vector<Value> nxt_keys = ExtractKeys(nxt, order_slots_);
              if (SamePartitionTuple(group_keys, nxt_keys)) {
                RETURN_IF_FAIL(AddPrefixRow(nxt));
                ++count_in_group;
              } else {
                peer_lookahead_row_ = std::move(nxt);
                peer_lookahead_keys_ = std::move(nxt_keys);
                peer_lookahead_valid_ = true;
                break;
              }
            }
          }
          cume_peer_end_rows_read_ = k_ + count_in_group;
          ASSIGN_OR_RETURN(Value, res, PrefixResult());
          group_cached_val_ = std::move(res);
        }
        *val_out = group_cached_val_;
        ++k_;
        return true;
      }
      case Mode::kSuffixMaterialized: {
        ASSIGN_OR_RETURN(bool, got, cur_reader_.Next(row_out));
        if (!got) {
          return false;
        }
        Row res_row;
        RETURN_IF_FAIL(
            suffix_results_reader_->ReadAt(total_rows_ - 1 - k_, &res_row));
        *val_out = res_row.values_.empty() ? Value() : std::move(res_row[0]);
        ++k_;
        return true;
      }
      case Mode::kSuffixInvertibleRows: {
        ASSIGN_OR_RETURN(bool, got, cur_reader_.Next(row_out));
        if (!got) {
          return false;
        }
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
        *val_out =
            target_lo >= total_rows_
                ? ((call_.function == "COUNT" || call_.function == "COUNTIF")
                       ? Value(int64_t{0})
                       : Value())
                : prefix_agg_->Result();
        ++k_;
        return true;
      }
      case Mode::kSlidingInvertibleRows: {
        ASSIGN_OR_RETURN(bool, got, cur_reader_.Next(row_out));
        if (!got) {
          return false;
        }
        const int64_t raw_lo = SaturatingFrameIndex(k_, sliding_start_delta_);
        const int64_t raw_hi = SaturatingFrameIndex(k_, sliding_end_delta_);
        if (raw_hi < 0 || std::cmp_greater_equal(raw_lo, total_rows_) ||
            raw_lo > raw_hi) {
          *val_out = (call_.function == "COUNT" || call_.function == "COUNTIF")
                         ? Value(int64_t{0})
                         : Value();
          ++k_;
          return true;
        }
        const uint64_t target_lo =
            raw_lo < 0 ? 0 : static_cast<uint64_t>(raw_lo);
        const uint64_t target_hi =
            std::min<uint64_t>(static_cast<uint64_t>(raw_hi), total_rows_ - 1);
        RETURN_IF_FAIL(FastForwardSlidingInvertible(target_lo));
        // Remove leaving rows BEFORE adding entering rows. The intermediate
        // execution sum is then always a subset of the next frame, so an
        // INT64 overflow raised here is a real frame overflow (matching the
        // canonical row-wise evaluator), not a transient from holding both.
        while (lo_pos_ < target_lo) {
          if ((lo_pos_ & 4095U) == 0) {
            RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
          }
          Row r;
          ASSIGN_OR_RETURN(bool, lok, lo_reader_->Next(&r));
          if (!lok) {
            break;
          }
          RETURN_IF_FAIL(prefix_agg_->RemoveRow(r));
          ++lo_pos_;
        }
        while (hi_pos_ <= target_hi) {
          Row r;
          ASSIGN_OR_RETURN(bool, rok, peer_reader_->Next(&r));
          if (!rok) {
            break;
          }
          RETURN_IF_FAIL(prefix_agg_->AddRow(r));
          ++hi_pos_;
        }
        *val_out = prefix_agg_->Result();
        ++k_;
        return true;
      }
      case Mode::kSlidingDequeRows: {
        ASSIGN_OR_RETURN(bool, got, cur_reader_.Next(row_out));
        if (!got) {
          return false;
        }
        const int64_t raw_lo = SaturatingFrameIndex(k_, sliding_start_delta_);
        const int64_t raw_hi = SaturatingFrameIndex(k_, sliding_end_delta_);
        const bool empty_frame =
            (raw_hi < 0 || std::cmp_greater_equal(raw_lo, total_rows_) ||
             raw_lo > raw_hi);
        const bool direct_streaming =
            call_.exclusion == WindowFrameExclusion::kNone && !call_.distinct &&
            StreamingWindowAggState::SupportsStreaming(call_) &&
            !IsDynamicNthCall(call_);
        if (direct_streaming && !minmax_.has_value() &&
            (call_.function == "MIN" || call_.function == "MAX")) {
          minmax_.emplace(
              call_, input_schema_, txn_,
              std::max<size_t>(kMinWindowMemBudget, budget_bytes_ / 2),
              deque_grant_cache_.has_value() ? &*deque_grant_cache_ : nullptr);
        }

        // target_lo doubles as the deque-retirement floor, so it must never
        // jump ahead of what a LATER frame can still ask for. raw_lo = k_ +
        // sliding_start_delta_ is non-decreasing in k_, so max(0, raw_lo) is a
        // monotone floor: an empty frame (ROWS BETWEEN 3 PRECEDING AND 1
        // PRECEDING is empty for k_ = 0..2 and then reads rows 0..2) used to
        // park the floor at k_, retiring rows the first non-empty frame still
        // needs. Once the window runs off the end (raw_lo >= total_rows_)
        // every later frame is empty too, and retiring everything is safe
        // there. target_hi keeps the empty-frame clamp because raw_hi can be
        // negative and would otherwise wrap.
        const uint64_t target_lo =
            static_cast<uint64_t>(std::max<int64_t>(0, raw_lo));
        const uint64_t target_hi =
            empty_frame ? k_
                        : std::min<uint64_t>(static_cast<uint64_t>(raw_hi),
                                             total_rows_ - 1);
        // The deque floor must only advance to the minimum frame start that
        // ANY future row can need. When the current frame is empty, clamping
        // to k_ discards rows that later (non-empty) frames still reference;
        // target_lo is already clamped to the never-decreasing raw bound.
        const uint64_t keep_lo =
            direct_streaming ? target_lo : std::min(k_, target_lo);
        const uint64_t keep_hi =
            direct_streaming ? target_hi : std::max(k_, target_hi);
        RETURN_IF_FAIL(PrepareSlidingDequeWindow(keep_lo, keep_hi));

        if (empty_frame) {
          *val_out = (call_.function == "COUNT" || call_.function == "COUNTIF")
                         ? Value(int64_t{0})
                         : Value();
          ++k_;
          return true;
        }

        if (direct_streaming) {
          if (minmax_.has_value()) {
            RETURN_IF_FAIL(EvalMinMaxWindow(target_lo, target_hi, val_out));
          } else {
            ASSIGN_OR_RETURN(bool, positional,
                             TryPositionalValue(target_lo, target_hi, val_out));
            if (!positional) {
              // The rebuild evaluates arg+filter on every frame row; only
              // column references cannot error mid-frame, so only those may
              // stop scanning once Result() is fixed.
              const bool early_exit_ok =
                  (call_.args.empty() ||
                   (call_.args[0] != nullptr &&
                    call_.args[0]->Type() == TypeTag::kColumnValue)) &&
                  (call_.where_filter == nullptr ||
                   call_.where_filter->Type() == TypeTag::kColumnValue);
              if (rebuild_agg_ == nullptr) {
                rebuild_agg_ = std::make_unique<StreamingWindowAggState>(
                    call_, input_schema_, txn_);
                RETURN_IF_FAIL(rebuild_agg_->InitNthConstant());
              } else {
                rebuild_agg_->Reset();
              }
              StreamingWindowAggState& st = *rebuild_agg_;
              size_t frame_iter = 0;
              for (uint64_t idx = target_lo; idx <= target_hi; ++idx) {
                if ((frame_iter++ & 4095U) == 0) {
                  RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
                }
                const auto d = static_cast<size_t>(idx - deque_lo_);
                if (d < window_deque_.size()) {
                  RETURN_IF_FAIL(st.AddRow(window_deque_[d]));
                  if (early_exit_ok && st.Done()) {
                    break;
                  }
                }
              }
              *val_out = st.Result();
            }
          }
        } else {
          RETURN_IF_FAIL(EvalDequeFallbackFrame(target_lo, target_hi, val_out));
        }
        ++k_;
        return true;
      }
      case Mode::kSlidingInvertibleRange: {
        ASSIGN_OR_RETURN(bool, got, cur_reader_.Next(row_out));
        if (!got) {
          return false;
        }
        bool empty_frame = false;
        uint64_t target_lo = 0;
        uint64_t target_hi = 0;
        RETURN_IF_FAIL(ResolveRangeOrGroupsFrame(k_, *row_out, &empty_frame,
                                                 &target_lo, &target_hi));
        if (empty_frame) {
          *val_out = (call_.function == "COUNT" || call_.function == "COUNTIF")
                         ? Value(int64_t{0})
                         : Value();
          ++k_;
          return true;
        }
        const uint64_t target_hi_excl = target_hi + 1;
        RETURN_IF_FAIL(FastForwardSlidingInvertible(target_lo));
        // Same remove-first ordering as the ROWS sliding mode: keep every
        // intermediate sum inside the real frame to avoid transient overflow.
        while (lo_pos_ < target_lo) {
          if ((lo_pos_ & 4095U) == 0) {
            RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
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
          Row r;
          ASSIGN_OR_RETURN(bool, rok, peer_reader_->Next(&r));
          if (!rok) {
            break;
          }
          RETURN_IF_FAIL(prefix_agg_->AddRow(r));
          ++hi_pos_;
        }
        *val_out = prefix_agg_->Result();
        ++k_;
        return true;
      }
      case Mode::kSlidingDequeRange: {
        ASSIGN_OR_RETURN(bool, got, cur_reader_.Next(row_out));
        if (!got) {
          return false;
        }
        bool empty_frame = false;
        uint64_t target_lo = 0;
        uint64_t target_hi = 0;
        RETURN_IF_FAIL(ResolveRangeOrGroupsFrame(k_, *row_out, &empty_frame,
                                                 &target_lo, &target_hi));
        const bool direct_streaming =
            call_.exclusion == WindowFrameExclusion::kNone && !call_.distinct &&
            StreamingWindowAggState::SupportsStreaming(call_) &&
            !IsDynamicNthCall(call_);
        if (direct_streaming && !minmax_.has_value() &&
            (call_.function == "MIN" || call_.function == "MAX")) {
          minmax_.emplace(
              call_, input_schema_, txn_,
              std::max<size_t>(kMinWindowMemBudget, budget_bytes_ / 2),
              deque_grant_cache_.has_value() ? &*deque_grant_cache_ : nullptr);
        }
        // Same monotone-floor rule as the ROWS mode: an empty RANGE frame must
        // not retire deque rows below what a later frame reads. ResolveForRow
        // now publishes lo/hi for empty frames too, so target_lo is that
        // frame's own lower bound (non-decreasing in k_) rather than the
        // caller's placeholder zero -- the floor stays tight enough to keep the
        // deque bounded. eff_hi keeps the k_ clamp so an empty frame does not
        // try to load rows the resolver never resolved.
        //
        // One bound kind still breaks monotonicity: NULL and NaN order keys
        // collapse their offset bounds to their own peer group, which sorts
        // at the far end of the partition (last under DESC). A finite row's
        // frame -- or its empty-frame placeholder -- can therefore sit past
        // the NULL/NaN run that the trailing rows' frames restart at. Clamp
        // the retirement floor to the next collapse run's start while such a
        // run can still be read, so the deque keeps the rows those frames
        // need.
        uint64_t eff_lo = target_lo;
        if (auto floor = RangeOrGroupsRestartFloor(k_);
            floor.has_value() && *floor < eff_lo) {
          eff_lo = *floor;
        }
        const uint64_t eff_hi = empty_frame ? k_ : target_hi;
        // eff_lo already carries the monotonically non-decreasing future
        // floor (RestartFloor); never clamp it up to k_ on an empty frame.
        const uint64_t keep_lo =
            direct_streaming ? eff_lo : std::min(k_, eff_lo);
        const uint64_t keep_hi =
            direct_streaming ? eff_hi : std::max(k_, eff_hi);
        RETURN_IF_FAIL(PrepareSlidingDequeWindow(keep_lo, keep_hi));
        if (empty_frame) {
          *val_out = (call_.function == "COUNT" || call_.function == "COUNTIF")
                         ? Value(int64_t{0})
                         : Value();
          ++k_;
          return true;
        }
        if (direct_streaming) {
          if (minmax_.has_value()) {
            RETURN_IF_FAIL(EvalMinMaxWindow(target_lo, target_hi, val_out));
          } else {
            ASSIGN_OR_RETURN(bool, positional,
                             TryPositionalValue(target_lo, target_hi, val_out));
            if (!positional) {
              // The rebuild evaluates arg+filter on every frame row; only
              // column references cannot error mid-frame, so only those may
              // stop scanning once Result() is fixed.
              const bool early_exit_ok =
                  (call_.args.empty() ||
                   (call_.args[0] != nullptr &&
                    call_.args[0]->Type() == TypeTag::kColumnValue)) &&
                  (call_.where_filter == nullptr ||
                   call_.where_filter->Type() == TypeTag::kColumnValue);
              if (rebuild_agg_ == nullptr) {
                rebuild_agg_ = std::make_unique<StreamingWindowAggState>(
                    call_, input_schema_, txn_);
                RETURN_IF_FAIL(rebuild_agg_->InitNthConstant());
              } else {
                rebuild_agg_->Reset();
              }
              StreamingWindowAggState& st = *rebuild_agg_;
              size_t frame_iter = 0;
              for (uint64_t idx = target_lo; idx <= target_hi; ++idx) {
                if ((frame_iter++ & 4095U) == 0) {
                  RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
                }
                const auto d = static_cast<size_t>(idx - deque_lo_);
                if (d < window_deque_.size()) {
                  RETURN_IF_FAIL(st.AddRow(window_deque_[d]));
                  if (early_exit_ok && st.Done()) {
                    break;
                  }
                }
              }
              *val_out = st.Result();
            }
          }
        } else {
          RETURN_IF_FAIL(EvalDequeFallbackFrame(target_lo, target_hi, val_out));
        }
        ++k_;
        return true;
      }
      case Mode::kDynamicNthRange: {
        ASSIGN_OR_RETURN(bool, got, cur_reader_.Next(row_out));
        if (!got) {
          return false;
        }
        ASSIGN_OR_RETURN(
            Value, nth_val,
            EvalWindowExpr(call_.args[1], *row_out, input_schema_, txn_));
        ASSIGN_OR_RETURN(
            int64_t, nth_signed,
            ValidateIntOffsetValue(
                nth_val,
                "The N value for the NthValue function must not be NULL",
                "The N value for the NthValue function must be an integer",
                "The N value for the NthValue function must be positive",
                /*disallow_zero=*/true));
        const auto nth = static_cast<uint64_t>(nth_signed);
        bool empty_frame = false;
        uint64_t lo = 0;
        uint64_t hi = 0;
        if (dynamic_nth_use_range_) {
          RETURN_IF_FAIL(
              ResolveRangeOrGroupsFrame(k_, *row_out, &empty_frame, &lo, &hi));
        } else {
          const int64_t raw_lo = SaturatingFrameIndex(k_, sliding_start_delta_);
          const int64_t raw_hi = SaturatingFrameIndex(k_, sliding_end_delta_);
          if (raw_hi < 0 || std::cmp_greater_equal(raw_lo, total_rows_) ||
              raw_lo > raw_hi) {
            empty_frame = true;
          } else {
            lo = static_cast<uint64_t>(std::max<int64_t>(0, raw_lo));
            hi = std::min<uint64_t>(static_cast<uint64_t>(raw_hi),
                                    total_rows_ - 1);
          }
        }
        if (empty_frame) {
          *val_out = Value();
          ++k_;
          return true;
        }
        if (!call_.ignore_nulls && call_.where_filter == nullptr &&
            call_.exclusion == WindowFrameExclusion::kNone) {
          if (nth - 1 <= hi - lo) {
            Row src;
            RETURN_IF_FAIL(indexed_reader_->ReadAt(lo + (nth - 1), &src));
            ASSIGN_OR_RETURN(
                Value, v,
                EvalWindowExpr(call_.args[0], src, input_schema_, txn_));
            *val_out = std::move(v);
          } else {
            *val_out = Value();
          }
        } else {
          uint64_t seen = 0;
          Value result;
          const std::vector<Value> cur_order_keys =
              call_.order_by.empty() ? std::vector<Value>{}
                                     : ExtractKeys(*row_out, order_slots_);
          for (uint64_t p = lo; p <= hi; ++p) {
            Row cand;
            RETURN_IF_FAIL(indexed_reader_->ReadAt(p, &cand));
            if (call_.exclusion != WindowFrameExclusion::kNone) {
              bool excluded = false;
              if (call_.exclusion == WindowFrameExclusion::kCurrentRow) {
                excluded = (p == k_);
              } else {
                const bool peer =
                    call_.order_by.empty() ||
                    SamePartitionTuple(cur_order_keys,
                                       ExtractKeys(cand, order_slots_));
                excluded = (call_.exclusion == WindowFrameExclusion::kGroup)
                               ? peer
                               : (peer && p != k_);
              }
              if (excluded) {
                continue;
              }
            }
            if (call_.where_filter != nullptr) {
              ASSIGN_OR_RETURN(Value, wf,
                               EvalWindowExpr(call_.where_filter, cand,
                                              input_schema_, txn_));
              if (!relational_detail::Truthy(wf)) {
                continue;
              }
            }
            ASSIGN_OR_RETURN(
                Value, cv,
                EvalWindowExpr(call_.args[0], cand, input_schema_, txn_));
            if (call_.ignore_nulls && cv.IsNull()) {
              continue;
            }
            ++seen;
            if (seen == nth) {
              result = std::move(cv);
              break;
            }
          }
          *val_out = std::move(result);
        }
        ++k_;
        return true;
      }
    }
    return Status::kSuccess;
  }

 private:
  // Match the in-memory window evaluator: filter first, then keep the first
  // original value for each canonical key. A skewed partition can exceed RAM,
  // so use a spillable sort instead of keeping all distinct keys in a set.
  template <typename Emit>
  Status ForEachQuantileInput(Row* first_row, Emit emit) {
    SegmentRowReader scan(store_, seg_id_,
                          std::max<size_t>(4096, budget_bytes_ / 4));
    RETURN_IF_FAIL(scan.Open());
    std::unique_ptr<ExternalSorter> distinct;
    if (call_.distinct) {
      ExternalSorter::Options opts;
      opts.spill_store = store_;
      opts.memory_budget_bytes = budget_bytes_;
      opts.grant = grant_;
      opts.keys = {
          OocSortKey{.column_index = 0, .ascending = true, .nulls_first = true},
          OocSortKey{
              .column_index = 1, .ascending = true, .nulls_first = true}};
      opts.force_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
      opts.register_consumer_guard = false;
      distinct = std::make_unique<ExternalSorter>(std::move(opts));
    }
    Row r;
    bool first = true;
    int64_t seq = 0;
    while (true) {
      if ((seq & 4095) == 0) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      ASSIGN_OR_RETURN(bool, got, scan.Next(&r));
      if (!got) {
        break;
      }
      if (first) {
        *first_row = r;
        first = false;
      }
      if (call_.where_filter != nullptr) {
        ASSIGN_OR_RETURN(
            Value, wf,
            EvalWindowExpr(call_.where_filter, r, input_schema_, txn_));
        if (!relational_detail::Truthy(wf)) {
          continue;
        }
      }
      ASSIGN_OR_RETURN(Value, val,
                       EvalWindowExpr(call_.args[0], r, input_schema_, txn_));
      if (!distinct) {
        RETURN_IF_FAIL(emit(std::move(val)));
      } else {
        Value canon = relational_detail::CanonicalDistinctValue(val);
        RETURN_IF_FAIL(distinct->AddRow(
            Row({std::move(canon), Value(seq++), std::move(val)})));
      }
    }
    if (!distinct) {
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(distinct->Finish());
    std::optional<Value> previous;
    while (true) {
      ASSIGN_OR_RETURN(bool, got, distinct->NextRow(&r));
      if (!got) {
        break;
      }
      if (previous &&
          relational_detail::DistinctValueEqual{}(*previous, r[0])) {
        continue;
      }
      previous = r[0];
      RETURN_IF_FAIL(emit(std::move(r[2])));
    }
    return Status::kSuccess;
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
  bool peer_lookahead_valid_{false};
  Row peer_lookahead_row_;
  std::vector<Value> peer_lookahead_keys_;
  uint64_t cume_peer_end_rows_read_{0};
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
  size_t deque_bytes_{0};
  uint64_t deque_lo_{0};
  uint64_t deque_hi_loaded_{0};
  std::vector<Row> slice_rows_;
  size_t slice_head_{0};
  size_t slice_bytes_{0};
  uint64_t slice_rows_lo_{0};
  uint64_t slice_rows_hi_{0};
  bool slice_rows_valid_{false};

  // O(1)-amortized sliding accumulators for the deque modes: a monotone
  // MIN/MAX queue, and a lazily-resolved NTH_VALUE static target for the
  // direct positional evaluation path.
  std::optional<SlidingMinMax> minmax_;
  uint64_t minmax_hi_pushed_{0};
  std::optional<size_t> positional_nth_;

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

    // Fast single-pass path (no ExternalSorter needed):
    //   1. No DISTINCT and no inner ORDER BY (direct streaming or O(K) FIFO)
    //   2. LIMIT K with no DISTINCT (O(K) Top-K heap)
    //   3. LIMIT K with DISTINCT and no inner ORDER BY (O(K) distinct set)
    if ((!call_.distinct && !has_order) ||
        (has_limit && (!call_.distinct || !has_order))) {
      CollectionWindowAggState agg(call_, input_schema_, txn_, budget_bytes_,
                                   grant_, /*reverse_order=*/false);
      SegmentRowReader scan(store_, seg_id_,
                            std::max<size_t>(4096, budget_bytes_ / 4));
      RETURN_IF_FAIL(scan.Open());
      Row r;
      while (true) {
        ASSIGN_OR_RETURN(bool, got, scan.Next(&r));
        if (!got) {
          break;
        }
        RETURN_IF_FAIL(agg.AddRow(r));
      }
      return agg.Result();
    }

    // ExternalSorter-backed path for skewed whole-partition STRING_AGG /
    // ARRAY_AGG with inner ORDER BY and/or DISTINCT.
    auto make_sorter = [&](std::vector<OocSortKey> keys,
                           std::optional<size_t> sort_limit = std::nullopt) {
      ExternalSorter::Options opts;
      opts.spill_store = store_;
      opts.memory_budget_bytes = budget_bytes_;
      opts.grant = grant_;
      opts.keys = std::move(keys);
      opts.limit = sort_limit;
      opts.force_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
      opts.register_consumer_guard = false;
      return ExternalSorter(std::move(opts));
    };

    const size_t refill =
        std::min<size_t>(QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes,
                         std::max<size_t>(65536, budget_bytes_ / 4));
    std::optional<QueryMemoryGrant::LocalBatchCache> out_cache;
    if (grant_ != nullptr) {
      out_cache.emplace(grant_, refill);
    }
    size_t out_charged = 0;
    auto charge_out = [&](size_t add_bytes) -> Status {
      if (add_bytes == 0) {
        return Status::kSuccess;
      }
      const size_t next = SaturatingAddSize(out_charged, add_bytes);
      if (next > budget_bytes_ ||
          (out_cache.has_value() && !out_cache->Reserve(add_bytes))) {
        return StatusError(StatusCode::kTooBigData,
                           is_string_agg
                               ? "STRING_AGG window result exceeds operator "
                                 "memory budget"
                               : "ARRAY_AGG window result exceeds operator "
                                 "memory budget");
      }
      out_charged = next;
      return Status::kSuccess;
    };

    auto make_inner_order_keys =
        [&](size_t first_key_col, size_t seq_col) -> std::vector<OocSortKey> {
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

    SegmentRowReader scan(store_, seg_id_,
                          std::max<size_t>(4096, budget_bytes_ / 4));
    RETURN_IF_FAIL(scan.Open());

    if (is_string_agg) {
      if (has_order) {
        // Row layout: [val, delim, seq, folded_key_0, ...]
        ExternalSorter sorter1 = make_sorter(make_inner_order_keys(3, 2));
        Row r;
        int64_t seq = 0;
        while (true) {
          ASSIGN_OR_RETURN(bool, got, scan.Next(&r));
          if (!got) {
            break;
          }
          if (call_.where_filter != nullptr) {
            ASSIGN_OR_RETURN(
                Value, wf,
                EvalWindowExpr(call_.where_filter, r, input_schema_, txn_));
            if (!relational_detail::Truthy(wf)) {
              continue;
            }
          }
          ASSIGN_OR_RETURN(
              Value, val,
              EvalWindowExpr(call_.args[0], r, input_schema_, txn_));
          Value delim;
          if (has_delim_arg) {
            ASSIGN_OR_RETURN(
                Value, d,
                EvalWindowExpr(call_.args[1], r, input_schema_, txn_));
            delim = std::move(d);
          }
          std::vector<Value> row_vals;
          row_vals.reserve(3 + call_.inner_order_by.size());
          row_vals.push_back(std::move(val));
          row_vals.push_back(std::move(delim));
          row_vals.emplace_back(seq++);
          for (const WindowOrderTerm& term : call_.inner_order_by) {
            ASSIGN_OR_RETURN(
                Value, k,
                EvalWindowExpr(term.expression, r, input_schema_, txn_));
            row_vals.push_back(
                ApplyKeyCollation(k, CollationOfExpression(term.expression)));
          }
          RETURN_IF_FAIL(sorter1.AddRow(Row(std::move(row_vals))));
        }
        RETURN_IF_FAIL(sorter1.Finish());

        if (has_limit && limit == 0) {
          return Value();
        }
        bool have_delim = false;
        std::string resolved_delim = ",";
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
            if (!have_delim) {
              have_delim = true;
              RETURN_IF_FAIL(ValidateStringAggDelimiter(sr[1], has_delim_arg,
                                                        &resolved_delim));
            }
            if (sr[0].IsNull()) {
              continue;
            }
            if (call_.distinct) {
              Value canon = relational_detail::CanonicalDistinctValue(sr[0]);
              if (seen.contains(canon)) {
                continue;
              }
              RETURN_IF_FAIL(charge_out(EstimateValueMemoryBytes(canon)));
              seen.insert(std::move(canon));
            }
            std::string piece;
            if (sr[0].type != ValueType::kVarChar) {
              piece = sr[0].AsString();
            }
            const std::string_view text = sr[0].type == ValueType::kVarChar
                                              ? sr[0].value.varchar_value
                                              : std::string_view(piece);
            const size_t sep_bytes = count > 0 ? resolved_delim.size() : 0;
            RETURN_IF_FAIL(
                charge_out(SaturatingAddSize(sep_bytes, text.size())));
            if (count > 0) {
              out.append(resolved_delim);
            }
            out.append(text);
            ++count;
            if (has_limit && count >= limit) {
              break;
            }
          }
          return count == 0 ? Value() : Value(std::move(out));
        }

        // Unbounded STRING_AGG(DISTINCT ... ORDER BY ...):
        // Pass 2: dedup via ExternalSorter on (canon, order_rank)
        // Pass 3: restore order_rank via ExternalSorter
        ExternalSorter sorter2 =
            make_sorter({OocSortKey{.column_index = 0,
                                    .ascending = true,
                                    .nulls_first = true,
                                    .collation = Collation::kNone,
                                    .ignore_collation_tags = true},
                         OocSortKey{.column_index = 1,
                                    .ascending = true,
                                    .nulls_first = true,
                                    .collation = Collation::kNone}});
        int64_t order_rank = 0;
        Row sr;
        while (true) {
          ASSIGN_OR_RETURN(bool, got, sorter1.NextRow(&sr));
          if (!got) {
            break;
          }
          if (!have_delim) {
            have_delim = true;
            RETURN_IF_FAIL(ValidateStringAggDelimiter(sr[1], has_delim_arg,
                                                      &resolved_delim));
          }
          if (sr[0].IsNull()) {
            continue;
          }
          Value canon = relational_detail::CanonicalDistinctValue(sr[0]);
          RETURN_IF_FAIL(sorter2.AddRow(
              Row({std::move(canon), Value(order_rank++), std::move(sr[0])})));
        }
        RETURN_IF_FAIL(sorter2.Finish());

        ExternalSorter sorter3 =
            make_sorter({OocSortKey{.column_index = 0,
                                    .ascending = true,
                                    .nulls_first = true,
                                    .collation = Collation::kNone}});
        bool have_prev_canon = false;
        Value prev_canon;
        while (true) {
          ASSIGN_OR_RETURN(bool, got, sorter2.NextRow(&sr));
          if (!got) {
            break;
          }
          if (!have_prev_canon ||
              !relational_detail::DistinctValueEqual{}(prev_canon, sr[0])) {
            prev_canon = sr[0];
            have_prev_canon = true;
            RETURN_IF_FAIL(
                sorter3.AddRow(Row({std::move(sr[1]), std::move(sr[2])})));
          }
        }
        RETURN_IF_FAIL(sorter3.Finish());

        std::string out;
        size_t count = 0;
        while (true) {
          ASSIGN_OR_RETURN(bool, got, sorter3.NextRow(&sr));
          if (!got) {
            break;
          }
          std::string piece;
          if (sr[1].type != ValueType::kVarChar) {
            piece = sr[1].AsString();
          }
          const std::string_view text = sr[1].type == ValueType::kVarChar
                                            ? sr[1].value.varchar_value
                                            : std::string_view(piece);
          const size_t sep_bytes = count > 0 ? resolved_delim.size() : 0;
          RETURN_IF_FAIL(charge_out(SaturatingAddSize(sep_bytes, text.size())));
          if (count > 0) {
            out.append(resolved_delim);
          }
          out.append(text);
          ++count;
        }
        return count == 0 ? Value() : Value(std::move(out));
      }

      // Unbounded STRING_AGG(DISTINCT x) without inner ORDER BY:
      // Pass 1: dedup via ExternalSorter on (canon, seq)
      // Pass 2: restore first-seen seq order via ExternalSorter
      ExternalSorter sorter1 =
          make_sorter({OocSortKey{.column_index = 0,
                                  .ascending = true,
                                  .nulls_first = true,
                                  .collation = Collation::kNone,
                                  .ignore_collation_tags = true},
                       OocSortKey{.column_index = 1,
                                  .ascending = true,
                                  .nulls_first = true,
                                  .collation = Collation::kNone}});
      bool have_delim = false;
      std::string resolved_delim = ",";
      Row r;
      int64_t seq = 0;
      while (true) {
        ASSIGN_OR_RETURN(bool, got, scan.Next(&r));
        if (!got) {
          break;
        }
        if (call_.where_filter != nullptr) {
          ASSIGN_OR_RETURN(
              Value, wf,
              EvalWindowExpr(call_.where_filter, r, input_schema_, txn_));
          if (!relational_detail::Truthy(wf)) {
            continue;
          }
        }
        ASSIGN_OR_RETURN(Value, val,
                         EvalWindowExpr(call_.args[0], r, input_schema_, txn_));
        Value delim;
        if (has_delim_arg) {
          ASSIGN_OR_RETURN(
              Value, d, EvalWindowExpr(call_.args[1], r, input_schema_, txn_));
          delim = std::move(d);
        }
        if (!have_delim) {
          have_delim = true;
          RETURN_IF_FAIL(ValidateStringAggDelimiter(delim, has_delim_arg,
                                                    &resolved_delim));
        }
        if (val.IsNull()) {
          ++seq;
          continue;
        }
        Value canon = relational_detail::CanonicalDistinctValue(val);
        RETURN_IF_FAIL(sorter1.AddRow(
            Row({std::move(canon), Value(seq++), std::move(val)})));
      }
      RETURN_IF_FAIL(sorter1.Finish());

      ExternalSorter sorter2 =
          make_sorter({OocSortKey{.column_index = 0,
                                  .ascending = true,
                                  .nulls_first = true,
                                  .collation = Collation::kNone}});
      bool have_prev_canon = false;
      Value prev_canon;
      Row sr;
      while (true) {
        ASSIGN_OR_RETURN(bool, got, sorter1.NextRow(&sr));
        if (!got) {
          break;
        }
        if (!have_prev_canon ||
            !relational_detail::DistinctValueEqual{}(prev_canon, sr[0])) {
          prev_canon = sr[0];
          have_prev_canon = true;
          RETURN_IF_FAIL(
              sorter2.AddRow(Row({std::move(sr[1]), std::move(sr[2])})));
        }
      }
      RETURN_IF_FAIL(sorter2.Finish());

      std::string out;
      size_t count = 0;
      while (true) {
        ASSIGN_OR_RETURN(bool, got, sorter2.NextRow(&sr));
        if (!got) {
          break;
        }
        std::string piece;
        if (sr[1].type != ValueType::kVarChar) {
          piece = sr[1].AsString();
        }
        const std::string_view text = sr[1].type == ValueType::kVarChar
                                          ? sr[1].value.varchar_value
                                          : std::string_view(piece);
        const size_t sep_bytes = count > 0 ? resolved_delim.size() : 0;
        RETURN_IF_FAIL(charge_out(SaturatingAddSize(sep_bytes, text.size())));
        if (count > 0) {
          out.append(resolved_delim);
        }
        out.append(text);
        ++count;
      }
      return count == 0 ? Value() : Value(std::move(out));
    }

    // ARRAY_AGG via ExternalSorter:
    auto drain_array_sorter = [&](ExternalSorter* sorter,
                                  size_t val_col) -> StatusOr<Value> {
      std::vector<Value> elems;
      Row sr;
      while (true) {
        ASSIGN_OR_RETURN(bool, got, sorter->NextRow(&sr));
        if (!got) {
          break;
        }
        const size_t old_cap = elems.capacity();
        const size_t elem_bytes = EstimateValueMemoryBytes(sr[val_col]);
        size_t growth_bytes = elem_bytes;
        if (elems.size() == old_cap) {
          const size_t next_cap = old_cap == 0 ? 1 : old_cap * 2;
          growth_bytes = SaturatingAddSize(
              elem_bytes, (next_cap - old_cap - 1) * sizeof(Value));
        }
        RETURN_IF_FAIL(charge_out(growth_bytes));
        elems.push_back(std::move(sr[val_col]));
      }
      if (elems.empty()) {
        return Value();
      }
      std::string elem_type =
          InferWindowArrayElementType(call_, input_schema_, elems);
      return Value::Array(std::move(elems), std::move(elem_type));
    };

    if (call_.distinct) {
      // Pass 1: dedup on (canon, seq) keeping first-seen value + inner keys.
      // Row layout: [canon, seq, orig_val, folded_key_0, ...]
      ExternalSorter sorter1 =
          make_sorter({OocSortKey{.column_index = 0,
                                  .ascending = true,
                                  .nulls_first = true,
                                  .collation = Collation::kNone,
                                  .ignore_collation_tags = true},
                       OocSortKey{.column_index = 1,
                                  .ascending = true,
                                  .nulls_first = true,
                                  .collation = Collation::kNone}});
      Row r;
      int64_t seq = 0;
      while (true) {
        ASSIGN_OR_RETURN(bool, got, scan.Next(&r));
        if (!got) {
          break;
        }
        if (call_.where_filter != nullptr) {
          ASSIGN_OR_RETURN(
              Value, wf,
              EvalWindowExpr(call_.where_filter, r, input_schema_, txn_));
          if (!relational_detail::Truthy(wf)) {
            continue;
          }
        }
        ASSIGN_OR_RETURN(Value, val,
                         EvalWindowExpr(call_.args[0], r, input_schema_, txn_));
        std::vector<Value> row_vals;
        row_vals.reserve(3 + call_.inner_order_by.size());
        Value canon = relational_detail::CanonicalDistinctValue(val);
        row_vals.push_back(std::move(canon));
        row_vals.emplace_back(seq++);
        row_vals.push_back(std::move(val));
        for (const WindowOrderTerm& term : call_.inner_order_by) {
          ASSIGN_OR_RETURN(
              Value, k,
              EvalWindowExpr(term.expression, r, input_schema_, txn_));
          row_vals.push_back(
              ApplyKeyCollation(k, CollationOfExpression(term.expression)));
        }
        if (call_.ignore_nulls && row_vals[2].IsNull()) {
          continue;
        }
        RETURN_IF_FAIL(sorter1.AddRow(Row(std::move(row_vals))));
      }
      RETURN_IF_FAIL(sorter1.Finish());

      if (has_limit && limit == 0) {
        return Value();
      }
      // Pass 2: order unique rows by (inner_order_by..., seq) with optional
      // bounded Top-N limit. Row layout: [orig_val, seq, folded_key_0, ...]
      ExternalSorter sorter2 =
          make_sorter(make_inner_order_keys(2, 1), call_.inner_limit);
      bool have_prev_canon = false;
      Value prev_canon;
      Row sr;
      while (true) {
        ASSIGN_OR_RETURN(bool, got, sorter1.NextRow(&sr));
        if (!got) {
          break;
        }
        if (!have_prev_canon ||
            !relational_detail::DistinctValueEqual{}(prev_canon, sr[0])) {
          prev_canon = sr[0];
          have_prev_canon = true;
          std::vector<Value> out_vals;
          out_vals.reserve(2 + call_.inner_order_by.size());
          out_vals.push_back(std::move(sr[2]));
          out_vals.push_back(std::move(sr[1]));
          for (size_t i = 0; i < call_.inner_order_by.size(); ++i) {
            out_vals.push_back(std::move(sr[3 + i]));
          }
          RETURN_IF_FAIL(sorter2.AddRow(Row(std::move(out_vals))));
        }
      }
      RETURN_IF_FAIL(sorter2.Finish());
      return drain_array_sorter(&sorter2, 0);
    }

    // Unbounded ARRAY_AGG(... ORDER BY ...) without DISTINCT:
    // Row layout: [orig_val, seq, folded_key_0, ...]
    ExternalSorter sorter1 = make_sorter(make_inner_order_keys(2, 1));
    Row r;
    int64_t seq = 0;
    while (true) {
      ASSIGN_OR_RETURN(bool, got, scan.Next(&r));
      if (!got) {
        break;
      }
      if (call_.where_filter != nullptr) {
        ASSIGN_OR_RETURN(
            Value, wf,
            EvalWindowExpr(call_.where_filter, r, input_schema_, txn_));
        if (!relational_detail::Truthy(wf)) {
          continue;
        }
      }
      ASSIGN_OR_RETURN(Value, val,
                       EvalWindowExpr(call_.args[0], r, input_schema_, txn_));
      std::vector<Value> row_vals;
      row_vals.reserve(2 + call_.inner_order_by.size());
      row_vals.push_back(std::move(val));
      row_vals.emplace_back(seq++);
      for (const WindowOrderTerm& term : call_.inner_order_by) {
        ASSIGN_OR_RETURN(
            Value, k, EvalWindowExpr(term.expression, r, input_schema_, txn_));
        row_vals.push_back(
            ApplyKeyCollation(k, CollationOfExpression(term.expression)));
      }
      if (call_.ignore_nulls && row_vals[0].IsNull()) {
        continue;
      }
      RETURN_IF_FAIL(sorter1.AddRow(Row(std::move(row_vals))));
    }
    RETURN_IF_FAIL(sorter1.Finish());
    return drain_array_sorter(&sorter1, 0);
  }

  Status EvalSuffixRowsCollectionAgg(int64_t start_delta) {
    SegmentIndexedReader reader(store_, seg_id_,
                                std::max<size_t>(4096, budget_bytes_ / 4));
    RETURN_IF_FAIL(reader.Open());
    CollectionWindowAggState agg(call_, input_schema_, txn_, budget_bytes_,
                                 grant_, /*reverse_order=*/true);
    SegmentRowWriter writer(store_,
                            std::min(kWindowBlockTargetBytes,
                                     std::max<size_t>(4096, budget_bytes_ / 4)),
                            grant_);
    uint64_t added_lo = total_rows_;
    Row row;
    for (uint64_t rev = 0; rev < total_rows_; ++rev) {
      const uint64_t k = total_rows_ - 1 - rev;
      const int64_t lo_signed = SaturatingFrameIndex(k, start_delta);
      const uint64_t lo =
          lo_signed <= 0 ? uint64_t{0}
                         : std::min<uint64_t>(static_cast<uint64_t>(lo_signed),
                                              total_rows_);
      while (added_lo > lo) {
        --added_lo;
        Status st = reader.ReadAt(added_lo, &row);
        if (st != Status::kSuccess) {
          writer.Abort();
          return st;
        }
        st = agg.AddRowWithSeq(row, added_lo);
        if (st != Status::kSuccess) {
          writer.Abort();
          return st;
        }
      }
      Value v;
      if (lo < total_rows_) {
        StatusOr<Value> res = agg.Result();
        if (!res.HasValue()) {
          writer.Abort();
          return res.GetStatus();
        }
        v = res.MoveValue();
      }
      Status wst = writer.Append(Row({std::move(v)}));
      if (wst != Status::kSuccess) {
        writer.Abort();
        return wst;
      }
    }
    ASSIGN_OR_RETURN(SpillSegmentId, seg, writer.Finish());
    suffix_results_seg_ = seg;
    has_suffix_results_seg_ = true;
    suffix_results_reader_ = std::make_unique<SegmentIndexedReader>(
        store_, suffix_results_seg_, std::max<size_t>(4096, budget_bytes_ / 4));
    return suffix_results_reader_->Open();
  }

  Status EvalSuffixRangePeerCollectionAgg() {
    SegmentIndexedReader reader(store_, seg_id_,
                                std::max<size_t>(4096, budget_bytes_ / 4));
    RETURN_IF_FAIL(reader.Open());
    CollectionWindowAggState agg(call_, input_schema_, txn_, budget_bytes_,
                                 grant_, /*reverse_order=*/true);
    SegmentRowWriter writer(store_,
                            std::min(kWindowBlockTargetBytes,
                                     std::max<size_t>(4096, budget_bytes_ / 4)),
                            grant_);
    uint64_t idx = total_rows_;
    Row row;
    while (idx > 0) {
      --idx;
      Status st = reader.ReadAt(idx, &row);
      if (st != Status::kSuccess) {
        writer.Abort();
        return st;
      }
      const std::vector<Value> group_keys = ExtractKeys(row, order_slots_);
      st = agg.AddRowWithSeq(row, idx);
      if (st != Status::kSuccess) {
        writer.Abort();
        return st;
      }
      uint64_t group_count = 1;
      while (idx > 0) {
        Row prev_row;
        st = reader.ReadAt(idx - 1, &prev_row);
        if (st != Status::kSuccess) {
          writer.Abort();
          return st;
        }
        if (!SamePartitionTuple(group_keys,
                                ExtractKeys(prev_row, order_slots_))) {
          break;
        }
        --idx;
        st = agg.AddRowWithSeq(prev_row, idx);
        if (st != Status::kSuccess) {
          writer.Abort();
          return st;
        }
        ++group_count;
      }
      StatusOr<Value> res = agg.Result();
      if (!res.HasValue()) {
        writer.Abort();
        return res.GetStatus();
      }
      const Value group_val = res.MoveValue();
      for (uint64_t g = 0; g < group_count; ++g) {
        Status wst = writer.Append(Row({group_val}));
        if (wst != Status::kSuccess) {
          writer.Abort();
          return wst;
        }
      }
    }
    ASSIGN_OR_RETURN(SpillSegmentId, seg, writer.Finish());
    suffix_results_seg_ = seg;
    has_suffix_results_seg_ = true;
    suffix_results_reader_ = std::make_unique<SegmentIndexedReader>(
        store_, suffix_results_seg_, std::max<size_t>(4096, budget_bytes_ / 4));
    return suffix_results_reader_->Open();
  }

  Status FastForwardSlidingInvertible(uint64_t target_lo) {
    if (target_lo < hi_pos_) {
      return Status::kSuccess;
    }
    prefix_agg_->Reset();
    while (lo_pos_ < target_lo) {
      Row skip;
      ASSIGN_OR_RETURN(bool, ok, lo_reader_->Next(&skip));
      if (!ok) {
        break;
      }
      ++lo_pos_;
    }
    while (hi_pos_ < target_lo) {
      Row skip;
      ASSIGN_OR_RETURN(bool, ok, peer_reader_->Next(&skip));
      if (!ok) {
        break;
      }
      ++hi_pos_;
    }
    return Status::kSuccess;
  }

  void ClearSliceRows() noexcept {
    std::vector<Row>().swap(slice_rows_);
    if (deque_grant_cache_.has_value() && slice_bytes_ > 0) {
      deque_grant_cache_->Release(slice_bytes_);
    }
    slice_bytes_ = 0;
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
    const size_t actual_freed = std::min(slice_bytes_, freed);
    slice_bytes_ -= actual_freed;
    if (deque_grant_cache_.has_value() && actual_freed > 0) {
      deque_grant_cache_->Release(actual_freed);
    }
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
    const size_t actual_freed = std::min(slice_bytes_, freed);
    slice_bytes_ -= actual_freed;
    if (deque_grant_cache_.has_value() && actual_freed > 0) {
      deque_grant_cache_->Release(actual_freed);
    }
  }

  Status PushSliceRow(const Row& row, size_t max_slice_bytes) {
    const size_t rb = EstimateRowMemoryBytes(row);
    if (WillAddExceed(slice_bytes_, rb, max_slice_bytes) ||
        (deque_grant_cache_.has_value() && !deque_grant_cache_->Reserve(rb))) {
      return StatusError(
          StatusCode::kMemoryLimitExceeded,
          "Sliding window frame slice exceeds operator memory budget");
    }
    RETURN_IF_FAIL(RunAllocSafeWithRollback(
        [&]() -> Status {
          slice_rows_.push_back(row);
          return Status::kSuccess;
        },
        [&]() {
          if (deque_grant_cache_.has_value()) {
            deque_grant_cache_->Release(rb);
          }
        }));
    slice_bytes_ += rb;
    return Status::kSuccess;
  }

  Status PrepareSlidingDequeWindow(uint64_t keep_lo, uint64_t keep_hi) {
    size_t skip_iter = 0;
    while (deque_lo_ < keep_lo && !window_deque_.empty()) {
      const size_t fb = EstimateRowMemoryBytes(window_deque_.front());
      const size_t actual = std::min(deque_bytes_, fb);
      deque_bytes_ -= actual;
      if (deque_grant_cache_.has_value() && actual > 0) {
        deque_grant_cache_->Release(actual);
      }
      window_deque_.pop_front();
      ++deque_lo_;
    }
    if (deque_lo_ < keep_lo) {
      while (deque_hi_loaded_ < keep_lo) {
        if ((skip_iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        }
        Row skip;
        ASSIGN_OR_RETURN(bool, sk, peer_reader_->Next(&skip));
        if (!sk) {
          break;
        }
        ++deque_hi_loaded_;
      }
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
    const size_t max_deque_bytes =
        std::max<size_t>(kMinWindowMemBudget, budget_bytes_ / 2);
    size_t load_iter = 0;
    while (deque_hi_loaded_ <= keep_hi) {
      if ((load_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      Row r;
      ASSIGN_OR_RETURN(bool, rok, peer_reader_->Next(&r));
      if (!rok) {
        break;
      }
      const size_t rb = EstimateRowMemoryBytes(r);
      if (WillAddExceed(deque_bytes_, rb, max_deque_bytes) ||
          (deque_grant_cache_.has_value() &&
           !deque_grant_cache_->Reserve(rb))) {
        return StatusError(
            StatusCode::kMemoryLimitExceeded,
            "Sliding window frame width exceeds operator memory budget");
      }
      RETURN_IF_FAIL(RunAllocSafeWithRollback(
          [&]() -> Status {
            window_deque_.push_back(std::move(r));
            return Status::kSuccess;
          },
          [&]() {
            if (deque_grant_cache_.has_value()) {
              deque_grant_cache_->Release(rb);
            }
          }));
      deque_bytes_ += rb;
      ++deque_hi_loaded_;
    }
    return Status::kSuccess;
  }

  Status EvalMinMaxWindow(uint64_t target_lo, uint64_t target_hi,
                          Value* val_out) {
    if (!minmax_.has_value()) {
      return StatusError(StatusCode::kRuntimeError,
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
      *val_out = (call_.function == "COUNT" || call_.function == "COUNTIF")
                     ? Value(int64_t{0})
                     : Value();
      return Status::kSuccess;
    }
    const uint64_t max_loaded = deque_hi_loaded_ - 1;
    const uint64_t eff_target_hi = std::min(target_hi, max_loaded);
    const uint64_t slice_lo = std::max(deque_lo_, std::min(k_, target_lo));
    const uint64_t slice_hi = std::min(max_loaded, std::max(k_, eff_target_hi));
    if (slice_hi < slice_lo || target_lo > eff_target_hi) {
      ClearSliceRows();
      *val_out = (call_.function == "COUNT" || call_.function == "COUNTIF")
                     ? Value(int64_t{0})
                     : Value();
      return Status::kSuccess;
    }
    const auto new_len = static_cast<size_t>(slice_hi - slice_lo + 1);
    const size_t max_slice_bytes =
        std::max<size_t>(kMinWindowMemBudget, budget_bytes_ / 2);
    auto reserve_slice = [&](size_t needed_total) -> Status {
      if (needed_total <= slice_rows_.capacity()) {
        return Status::kSuccess;
      }
      return RunAllocSafe([&]() -> Status {
        ReserveGeometric(slice_rows_, needed_total - slice_rows_.size());
        return Status::kSuccess;
      });
    };
    if (slice_rows_valid_ && slice_lo >= slice_rows_lo_ &&
        slice_lo <= slice_rows_hi_) {
      if (slice_lo > slice_rows_lo_) {
        TrimSliceFront(static_cast<size_t>(slice_lo - slice_rows_lo_));
      }
      if (slice_hi < slice_rows_hi_) {
        TruncateSliceBack(new_len);
        slice_rows_hi_ = slice_hi;
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      } else if (slice_hi > slice_rows_hi_) {
        const uint64_t append_start = slice_rows_hi_ + 1;
        RETURN_IF_FAIL(reserve_slice(slice_head_ + new_len));
        size_t slice_iter = 0;
        for (uint64_t idx = append_start; idx <= slice_hi; ++idx) {
          if ((slice_iter++ & 4095U) == 0) {
            RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
          }
          RETURN_IF_FAIL(
              PushSliceRow(window_deque_[static_cast<size_t>(idx - deque_lo_)],
                           max_slice_bytes));
          slice_rows_hi_ = idx;
        }
      } else {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
    } else {
      ClearSliceRows();
      RETURN_IF_FAIL(reserve_slice(new_len));
      size_t slice_iter = 0;
      for (uint64_t idx = slice_lo; idx <= slice_hi; ++idx) {
        if ((slice_iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        }
        RETURN_IF_FAIL(
            PushSliceRow(window_deque_[static_cast<size_t>(idx - deque_lo_)],
                         max_slice_bytes));
      }
      slice_rows_lo_ = slice_lo;
      slice_rows_hi_ = slice_hi;
      slice_rows_valid_ = true;
    }
    if ((call_.exclusion == WindowFrameExclusion::kGroup ||
         call_.exclusion == WindowFrameExclusion::kTies) &&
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
Status EncodeRowForGroup(TransactionContext* txn, const Schema& input_schema,
                         Row&& base_row, size_t base_col_count, uint64_t seq,
                         const OocWindowSink::SpecGroup& group,
                         ExternalSorter* sorter) {
  base_row.values_.resize(base_col_count);
  base_row.values_.emplace_back(static_cast<int64_t>(seq));
  for (const Expression& key : group.computed_keys) {
    ASSIGN_OR_RETURN(Value, value,
                     EvalWindowExpr(key, base_row, input_schema, txn));
    base_row.values_.push_back(
        ApplyKeyCollation(value, CollationOfExpression(key)));
  }
  return sorter->AddRow(std::move(base_row));
}

StatusOr<std::vector<OocSortKey>> MakeSorterKeysForGroup(
    size_t seq_col, const OocWindowSink::SpecGroup& group) {
  std::vector<OocSortKey> keys;
  const size_t p_count = group.partition_by.size();
  const size_t o_count = group.order_by.size();
  if (seq_col > std::numeric_limits<slot_t>::max()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "sort key column index out of range");
  }
  keys.reserve(p_count + o_count + 1);
  for (size_t i = 0; i < p_count; ++i) {
    keys.push_back(
        OocSortKey{.column_index = group.partition_slots[i],
                   .ascending = true,
                   .nulls_first = true,
                   .collation = CollationOfExpression(group.partition_by[i])});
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

// Evaluates all calls in `group` on an in-memory partition `part_rows` (which
// contains the base row, sequence number and computed keys), storing
// the computed values into `part_rows[r][input_width + call.output_idx]`.
Status EvalInMemoryPartitionGroup(TransactionContext* txn,
                                  const Schema& input_schema,
                                  size_t input_width,
                                  const OocWindowSink::SpecGroup& group,
                                  std::vector<Row>* part_rows) {
  if (part_rows->empty()) {
    return Status::kSuccess;
  }
  // The evaluator resolves every column through `input_schema` (the first
  // `input_width` cells). Passing the resident rows directly avoids a second
  // full-row copy of the whole partition just to strip the trailing
  // sequence/partition/order prefix columns.
  static const relational_detail::CteMap kEmptyCtes;
  if (group.calls.size() == 1) {
    std::vector<Value> out_vals;
    RETURN_IF_FAIL(relational_detail::ComputeOneWindow(
        *txn, *group.calls[0].expr, *part_rows, input_schema, nullptr,
        kEmptyCtes, &out_vals));
    if (out_vals.size() != part_rows->size()) {
      return StatusError(StatusCode::kUnknown, "window output width mismatch");
    }
    const size_t target_slot = input_width + group.calls[0].output_idx;
    for (size_t r = 0; r < part_rows->size(); ++r) {
      (*part_rows)[r].values_[target_slot] = std::move(out_vals[r]);
    }
    return Status::kSuccess;
  }
  std::vector<const WindowFunctionCallExpression*> calls;
  calls.reserve(group.calls.size());
  for (const OocWindowSink::CallSpec& call : group.calls) {
    calls.push_back(call.expr);
  }
  std::vector<std::vector<Value>> computed_cols;
  RETURN_IF_FAIL(relational_detail::ComputeWindowColumns(
      *txn, calls, *part_rows, input_schema, nullptr, kEmptyCtes,
      &computed_cols));
  if (computed_cols.size() != group.calls.size()) {
    return StatusError(StatusCode::kUnknown, "window output width mismatch");
  }
  for (size_t c = 0; c < group.calls.size(); ++c) {
    if (computed_cols[c].size() != part_rows->size()) {
      return StatusError(StatusCode::kUnknown, "window output width mismatch");
    }
    const size_t target_slot = input_width + group.calls[c].output_idx;
    for (size_t r = 0; r < part_rows->size(); ++r) {
      (*part_rows)[r].values_[target_slot] = std::move(computed_cols[c][r]);
    }
  }
  return Status::kSuccess;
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
    SkewCallStream stream(store, active_seg, total_rows, *call.expr,
                          input_schema, group.order_slots, txn, budget_bytes,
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
          .next_row = start_idx + (rem * w) / wcount,
          .end_row = start_idx + (rem * (w + 1)) / wcount,
      };
    }
    return Status::kSuccess;
  }

  StatusOr<bool> NextBatch(PipelineContext* ctx, DataChunk* out,
                           size_t max_rows) override {
    if (ctx != nullptr) {
      RETURN_IF_FAIL(ctx->CheckCancelled());
    } else {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    }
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
    const size_t count = std::min(max_rows, rows_.size() - cursor_);
    out->Reset(output_schema_, count);
    // The previous batch's copied rows in `out` were just freed by Reset();
    // release their grant charge now while keeping the upcoming batch charged
    // until the next pull or source destruction.
    if (grant_cache_.has_value() && prev_batch_bytes_ > 0) {
      grant_cache_->Release(prev_batch_bytes_);
    }
    prev_batch_bytes_ = 0;
    size_t batch_bytes = 0;
    for (size_t i = 0; i < count; ++i) {
      batch_bytes += EstimateRowMemoryBytes(rows_[cursor_ + i]);
      // Rows captured by RowAt() carry the source column's collation as a
      // per-value tag (ColumnVector::ValueAt stamps it from ColumnCollation()),
      // and Append() observes that tag back into the output ColumnVector. The
      // buffered path therefore keeps column collation just like the OOC path
      // that applies ApplyKeyCollation explicitly.
      out->Append(rows_[cursor_ + i], RowPosition());
      rows_[cursor_ + i].values_.clear();
    }
    prev_batch_bytes_ = batch_bytes;
    cursor_ += count;
    if (cursor_ >= rows_.size()) {
      std::remove_reference_t<decltype(rows_)>().swap(rows_);
    }
    return true;
  }

  StatusOr<bool> NextBatchParallel(PipelineContext* ctx, size_t worker_id,
                                   DataChunk* out, size_t max_rows) override {
    if (ctx != nullptr) {
      RETURN_IF_FAIL(ctx->CheckCancelled());
    } else {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    }
    out->Reset();
    if (max_rows == 0) {
      return false;
    }
    if (worker_id >= worker_cursors_.size()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "WindowBufferedSource worker_id out of range");
    }
    WorkerCursor& wc = worker_cursors_[worker_id];
    if (wc.next_row >= wc.end_row) {
      return false;
    }
    const size_t end = std::min(wc.end_row, wc.next_row + max_rows);
    out->Reset(output_schema_, end - wc.next_row);
    for (size_t i = wc.next_row; i < end; ++i) {
      out->Append(std::move(rows_[i]), RowPosition());
    }
    wc.next_row = end;
    return true;
  }

  void DumpExplain(std::ostream& out, int indent) const override {
    out << std::string(static_cast<size_t>(std::max(0, indent)), ' ')
        << "WindowExecutor(outputs=" << num_outputs_ << ")\n";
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
      Schema output_schema, std::unique_ptr<SpillableStore> store,
      std::optional<QueryMemoryGrant::ActiveConsumerGuard> guard,
      size_t num_outputs = 0,
      std::shared_ptr<std::atomic<bool>> runtime_spilled = nullptr,
      std::shared_ptr<std::atomic<uint64_t>> runtime_partitions = nullptr,
      std::shared_ptr<std::atomic<size_t>> runtime_peak_resident_rows = nullptr)
      : output_schema_(std::move(output_schema)),
        store_(std::move(store)),
        guard_(std::move(guard)),
        num_outputs_(num_outputs),
        runtime_spilled_(std::move(runtime_spilled)),
        runtime_partitions_(std::move(runtime_partitions)),
        runtime_peak_resident_rows_(std::move(runtime_peak_resident_rows)) {}

  Status Open(PipelineContext* /*ctx*/) override {
    pending_.Reset();
    pending_cursor_ = 0;
    eof_ = false;
    return store_->ResetCursor();
  }

  StatusOr<bool> NextBatch(PipelineContext* ctx, DataChunk* out,
                           size_t max_rows) override {
    if (ctx != nullptr) {
      RETURN_IF_FAIL(ctx->CheckCancelled());
    } else {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    }
    if (max_rows == 0) {
      out->Reset(output_schema_, 0);
      return false;
    }
    if (eof_) {
      return false;
    }
    if (pending_cursor_ >= pending_.Size()) {
      pending_.Reset();
      pending_cursor_ = 0;
      ASSIGN_OR_RETURN(bool, got, store_->NextChunk(&pending_));
      if (!got) {
        eof_ = true;
        guard_.reset();
        return false;
      }
    }
    const size_t avail = pending_.Size() - pending_cursor_;
    if (pending_cursor_ == 0 && avail <= max_rows) {
      *out = std::move(pending_);
      pending_.Reset();
      return true;
    }
    const size_t count = std::min(max_rows, avail);
    out->Reset(output_schema_, count);
    for (size_t i = 0; i < count; ++i) {
      out->Append(pending_.RowAt(pending_cursor_ + i),
                  pending_.PositionAt(pending_cursor_ + i));
    }
    pending_cursor_ += count;
    if (pending_cursor_ >= pending_.Size()) {
      pending_.Reset();
      pending_cursor_ = 0;
    }
    return true;
  }

  void DumpExplain(std::ostream& out, int indent) const override {
    out << std::string(static_cast<size_t>(std::max(0, indent)), ' ')
        << "WindowExecutor(outputs=" << num_outputs_;
    if (runtime_spilled_ != nullptr &&
        runtime_spilled_->load(std::memory_order_relaxed)) {
      out << ", spill=OOC, partitions="
          << (runtime_partitions_ != nullptr
                  ? runtime_partitions_->load(std::memory_order_relaxed)
                  : 0)
          << ", resident-rows="
          << (runtime_peak_resident_rows_ != nullptr
                  ? runtime_peak_resident_rows_->load(std::memory_order_relaxed)
                  : 0);
    }
    out << ")\n";
  }

  [[nodiscard]] std::string Describe() const override { return "Window"; }

 private:
  Schema output_schema_;
  std::unique_ptr<SpillableStore> store_;
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> guard_;
  size_t num_outputs_{0};
  std::shared_ptr<std::atomic<bool>> runtime_spilled_;
  std::shared_ptr<std::atomic<uint64_t>> runtime_partitions_;
  std::shared_ptr<std::atomic<size_t>> runtime_peak_resident_rows_;
  DataChunk pending_;
  size_t pending_cursor_{0};
  bool eof_{false};
};

// Streaming output source evaluating the LAST SpecGroup partition-by-partition
// directly from `sorter`, emitting small partitions after ComputeOneWindow and
// large overflowing skew partitions streamingly via `SkewCallStream`!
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

  StatusOr<bool> NextBatch(PipelineContext* ctx, DataChunk* out,
                           size_t max_rows) override {
    if (fatal_error_ != Status::kSuccess) {
      return fatal_error_;
    }
    if (max_rows == 0) {
      out->Reset(output_schema_, 0);
      return false;
    }
    while (true) {
      // 1. Drain current in-memory partition rows if any.
      if (mem_cursor_ < active_mem_rows_.size()) {
        const size_t count =
            std::min(max_rows, active_mem_rows_.size() - mem_cursor_);
        out->Reset(output_schema_, count);
        for (size_t i = 0; i < count; ++i) {
          out->Append(TrimToWidth(std::move(active_mem_rows_[mem_cursor_ + i]),
                                  base_width_),
                      RowPosition());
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
        out->Reset(output_schema_, max_rows);
        const auto& last_call = group_.calls.back();
        const size_t target_slot = input_width_ + last_call.output_idx;
        size_t emitted = 0;
        while (emitted < max_rows) {
          if ((emitted & 4095U) == 0) {
            if (ctx != nullptr) {
              RETURN_IF_FAIL(ctx->CheckCancelled());
            } else {
              RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
            }
          }
          Row r;
          Value v;
          StatusOr<bool> got_res = active_skew_stream_->Next(&r, &v);
          if (!got_res.HasValue()) {
            return FailStream(got_res.GetStatus());
          }
          if (!got_res.Value()) {
            CleanupActiveSkew();
            break;
          }
          if (target_slot < r.values_.size()) {
            r.values_[target_slot] = std::move(v);
          }
          out->Append(TrimToWidth(std::move(r), base_width_), RowPosition());
          ++emitted;
        }
        if (emitted > 0) {
          return true;
        }
      }

      if (sorter_eof_) {
        sorter_.reset();
        if (part_grant_cache_.has_value()) {
          part_grant_cache_->ReleaseAll();
          part_grant_cache_.reset();
        }
        guard_.reset();
        return false;
      }

      // 3. Read next partition from `sorter_`.
      StatusOr<bool> loaded_res = LoadNextPartition(ctx);
      if (!loaded_res.HasValue()) {
        return FailStream(loaded_res.GetStatus());
      }
      if (!loaded_res.Value()) {
        sorter_.reset();
        if (part_grant_cache_.has_value()) {
          part_grant_cache_->ReleaseAll();
          part_grant_cache_.reset();
        }
        guard_.reset();
        return false;
      }
    }
  }

  void DumpExplain(std::ostream& out, int indent) const override {
    out << std::string(static_cast<size_t>(std::max(0, indent)), ' ')
        << "WindowExecutor(outputs=" << num_outputs_;
    if (runtime_spilled_->load(std::memory_order_relaxed)) {
      out << ", spill=OOC, partitions="
          << runtime_partitions_->load(std::memory_order_relaxed)
          << ", resident-rows="
          << runtime_peak_resident_rows_->load(std::memory_order_relaxed);
    }
    out << ")\n";
  }

  [[nodiscard]] std::string Describe() const override { return "Window"; }

 private:
  Status FailStream(Status st) {
    fatal_error_ = st;
    has_lookahead_ = false;
    lookahead_row_ = Row();
    active_mem_rows_.clear();
    mem_cursor_ = 0;
    CleanupActiveSkew();
    sorter_.reset();
    if (part_grant_cache_.has_value()) {
      part_grant_cache_->ReleaseAll();
      part_grant_cache_.reset();
    }
    guard_.reset();
    return st;
  }

  void CleanupActiveSkew() noexcept {
    active_skew_stream_.reset();
    if (skew_store_ != nullptr) {
      SpillStore::DropSegmentIfAlive(skew_store_, skew_store_alive_,
                                     active_skew_seg_);
      active_skew_seg_ = kInvalidSpillSegmentId;
      SpillStore::DropSegmentIfAlive(skew_store_, skew_store_alive_,
                                     raw_skew_seg_);
      raw_skew_seg_ = kInvalidSpillSegmentId;
    }
  }

  StatusOr<bool> LoadNextPartition(PipelineContext* ctx) {
    active_mem_rows_.clear();
    mem_cursor_ = 0;
    if (!part_grant_cache_.has_value() && ctx != nullptr) {
      const size_t refill = std::min<size_t>(
          QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes,
          std::max<size_t>(65536, budget_bytes_ / 4));
      part_grant_cache_.emplace(&ctx->grant, refill);
    }

    if (!has_lookahead_) {
      Row r;
      ASSIGN_OR_RETURN(bool, got, sorter_->NextRow(&r));
      if (!got) {
        sorter_eof_ = true;
        return false;
      }
      lookahead_row_ = std::move(r);
      has_lookahead_ = true;
    }

    const std::vector<Value> part_key =
        ExtractKeys(lookahead_row_, group_.partition_slots);

    std::vector<Row> part_rows;
    size_t part_bytes = 0;
    std::unique_ptr<SegmentRowWriter> skew_writer;
    uint64_t skew_rows = 0;

    auto push_row = [&](Row&& row) -> Status {
      const size_t rb = EstimateRowMemoryBytes(row);
      if (skew_writer == nullptr &&
          (WillAddExceed(part_bytes, rb, part_budget_) ||
           ProcessMemoryBudget::Global().AlwaysSpillEnabled() ||
           (part_grant_cache_.has_value() &&
            !part_grant_cache_->Reserve(rb)))) {
        // Partition exceeds its budget (max(B_op / 2, 16 KiB)) -> transition
        // this single partition to a
        // spill segment in exact sorted order (`ExternalSorter` output order).
        runtime_spilled_->store(true, std::memory_order_relaxed);
        skew_store_ = &ctx->spill_store;
        skew_store_alive_ = ctx->spill_store.LifetimeToken();
        skew_writer = std::make_unique<SegmentRowWriter>(
            &ctx->spill_store,
            std::min(kWindowBlockTargetBytes,
                     std::max<size_t>(4096, budget_bytes_ / 4)),
            ctx != nullptr ? &ctx->grant : nullptr);
        for (Row& prev : part_rows) {
          RETURN_IF_FAIL(skew_writer->Append(std::move(prev)));
          ++skew_rows;
        }
        std::vector<Row>().swap(part_rows);
        part_bytes = 0;
        if (part_grant_cache_.has_value()) {
          part_grant_cache_->ReleaseAll();
        }
      }
      if (skew_writer != nullptr) {
        RETURN_IF_FAIL(skew_writer->Append(std::move(row)));
        ++skew_rows;
      } else {
        part_bytes += rb;
        part_rows.push_back(std::move(row));
      }
      return Status::kSuccess;
    };

    Row first_row = std::move(lookahead_row_);
    has_lookahead_ = false;
    RETURN_IF_FAIL(push_row(std::move(first_row)));

    size_t read_iter = 0;
    while (true) {
      if ((read_iter++ & 4095U) == 0) {
        if (ctx != nullptr) {
          RETURN_IF_FAIL(ctx->CheckCancelled());
        } else {
          RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        }
      }
      Row nxt;
      ASSIGN_OR_RETURN(bool, got, sorter_->NextRow(&nxt));
      if (!got) {
        sorter_eof_ = true;
        break;
      }
      if (!group_.partition_slots.empty() &&
          !SamePartitionTuple(part_key,
                              ExtractKeys(nxt, group_.partition_slots))) {
        lookahead_row_ = std::move(nxt);
        has_lookahead_ = true;
        break;
      }
      RETURN_IF_FAIL(push_row(std::move(nxt)));
    }

    runtime_partitions_->fetch_add(1, std::memory_order_relaxed);

    if (skew_writer == nullptr) {
      RecordPeakRows(*runtime_peak_resident_rows_, part_rows.size());
      RETURN_IF_FAIL(EvalInMemoryPartitionGroup(
          ctx->txn, input_schema_, input_width_, group_, &part_rows));
      active_mem_rows_ = std::move(part_rows);
      return true;
    }

    // Skewed partition finished spilling cleanly.
    ASSIGN_OR_RETURN(SpillSegmentId, seg_id, skew_writer->Finish());
    skew_writer.reset();
    raw_skew_seg_ = seg_id;

    QueryMemoryGrant* grant_ptr = ctx != nullptr ? &ctx->grant : nullptr;
    if (group_.calls.empty()) {
      return StatusError(StatusCode::kUnknown, "empty spec group in skew");
    }
    if (group_.calls.size() > 1) {
      ASSIGN_OR_RETURN(
          SpillSegmentId, pre_seg,
          EvalSpilledCallsMaterializingSegment(
              &ctx->spill_store, raw_skew_seg_, skew_rows, input_schema_,
              input_width_, group_, /*eval_all=*/false, ctx->txn, budget_bytes_,
              grant_ptr));
      active_skew_seg_ = pre_seg;
      if (pre_seg != raw_skew_seg_) {
        ctx->spill_store.DropSegment(raw_skew_seg_);
        raw_skew_seg_ = kInvalidSpillSegmentId;
      }
    } else {
      active_skew_seg_ = raw_skew_seg_;
      raw_skew_seg_ = kInvalidSpillSegmentId;
    }

    const auto& last_call = group_.calls.back();
    active_skew_stream_ = std::make_unique<SkewCallStream>(
        &ctx->spill_store, active_skew_seg_, skew_rows, *last_call.expr,
        input_schema_, group_.order_slots, ctx->txn, budget_bytes_, grant_ptr);
    Status init_st = active_skew_stream_->Init();
    if (init_st != Status::kSuccess) {
      CleanupActiveSkew();
      return init_st;
    }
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
  SpillSegmentId raw_skew_seg_{kInvalidSpillSegmentId};
  SpillSegmentId active_skew_seg_{kInvalidSpillSegmentId};
  std::unique_ptr<SkewCallStream> active_skew_stream_;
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

  StatusOr<bool> NextBatch(PipelineContext* ctx, DataChunk* out,
                           size_t max_rows) override {
    if (eof_) {
      return false;
    }
    out->Reset(output_schema_, max_rows);
    size_t count = 0;
    while (count < max_rows) {
      if ((count & 4095U) == 0) {
        if (ctx != nullptr) {
          RETURN_IF_FAIL(ctx->CheckCancelled());
        } else {
          RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        }
      }
      Row r;
      ASSIGN_OR_RETURN(bool, got, sorter_->NextRow(&r));
      if (!got) {
        eof_ = true;
        sorter_.reset();
        guard_.reset();
        break;
      }
      out->Append(TrimToWidth(std::move(r), base_width_), RowPosition());
      ++count;
    }
    return count > 0;
  }

  void DumpExplain(std::ostream& out, int indent) const override {
    out << std::string(static_cast<size_t>(std::max(0, indent)), ' ')
        << "WindowExecutor(outputs=" << num_outputs_;
    if (runtime_spilled_->load(std::memory_order_relaxed)) {
      out << ", spill=OOC, partitions="
          << runtime_partitions_->load(std::memory_order_relaxed)
          << ", resident-rows="
          << runtime_peak_resident_rows_->load(std::memory_order_relaxed);
    }
    out << ")\n";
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
};

// Drains ONE completed sorted group `g` (using OocWindowStreamSource internally
// for partition splitting & skew handling) into a downstream ExternalSorter
// (either group `g + 1` or the final `orig_seq` restore sorter).
Status DrainSortedGroupIntoSorter(
    PipelineContext& ctx, const Schema& input_schema, size_t input_width,
    size_t base_width, ExternalSorter* src_sorter,
    const OocWindowSink::SpecGroup& cur_group, size_t budget_bytes,
    std::shared_ptr<std::atomic<bool>> runtime_spilled,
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
    Row first_row;
    if (have_next) {
      first_row = std::move(next_row);
      next_row = Row();
      have_next = false;
    } else {
      ASSIGN_OR_RETURN(bool, got, src_sorter->NextRow(&first_row));
      if (!got) {
        break;
      }
    }

    const std::vector<Value> part_key =
        ExtractKeys(first_row, cur_group.partition_slots);
    std::vector<Row> part_rows;
    size_t part_bytes = 0;
    const size_t refill =
        std::min<size_t>(QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes,
                         std::max<size_t>(65536, budget_bytes / 4));
    QueryMemoryGrant::LocalBatchCache part_cache(&ctx.grant, refill);
    std::unique_ptr<SegmentRowWriter> skew_writer;
    uint64_t skew_rows = 0;

    auto push = [&](Row&& r) -> Status {
      const size_t rb = EstimateRowMemoryBytes(r);
      if (skew_writer == nullptr &&
          (WillAddExceed(part_bytes, rb, part_budget) ||
           ProcessMemoryBudget::Global().AlwaysSpillEnabled() ||
           !part_cache.Reserve(rb))) {
        runtime_spilled->store(true, std::memory_order_relaxed);
        skew_writer = std::make_unique<SegmentRowWriter>(
            &ctx.spill_store,
            std::min(kWindowBlockTargetBytes,
                     std::max<size_t>(4096, budget_bytes / 4)),
            &ctx.grant);
        for (Row& prev : part_rows) {
          RETURN_IF_FAIL(skew_writer->Append(std::move(prev)));
          ++skew_rows;
        }
        std::vector<Row>().swap(part_rows);
        part_bytes = 0;
        // Only the in-memory rows are charged to the grant. Releasing here
        // pairs with the reservations above before rows move to the spill
        // writer; later skew_writer appends are disk rows and stay uncharged.
        part_cache.ReleaseAll();
      }
      if (skew_writer != nullptr) {
        RETURN_IF_FAIL(skew_writer->Append(std::move(r)));
        ++skew_rows;
      } else {
        part_bytes += rb;
        part_rows.push_back(std::move(r));
      }
      return Status::kSuccess;
    };

    RETURN_IF_FAIL(push(std::move(first_row)));

    size_t drain_iter = 0;
    while (true) {
      if ((drain_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(ctx.CheckCancelled());
      }
      Row nxt;
      ASSIGN_OR_RETURN(bool, got, src_sorter->NextRow(&nxt));
      if (!got) {
        eof = true;
        break;
      }
      if (!cur_group.partition_slots.empty() &&
          !SamePartitionTuple(part_key,
                              ExtractKeys(nxt, cur_group.partition_slots))) {
        next_row = std::move(nxt);
        have_next = true;
        break;
      }
      RETURN_IF_FAIL(push(std::move(nxt)));
    }

    runtime_partitions->fetch_add(1, std::memory_order_relaxed);

    if (skew_writer == nullptr) {
      RecordPeakRows(*runtime_peak_resident_rows, part_rows.size());
      RETURN_IF_FAIL(EvalInMemoryPartitionGroup(
          ctx.txn, input_schema, input_width, cur_group, &part_rows));
      for (Row& r : part_rows) {
        RETURN_IF_FAIL(forward_row(std::move(r)));
      }
      part_cache.ReleaseAll();
      continue;
    }
    part_cache.ReleaseAll();

    ASSIGN_OR_RETURN(SpillSegmentId, raw_seg, skew_writer->Finish());
    skew_writer.reset();

    QueryMemoryGrant* grant_ptr = &ctx.grant;
    StatusOr<SpillSegmentId> eval_seg_or = EvalSpilledCallsMaterializingSegment(
        &ctx.spill_store, raw_seg, skew_rows, input_schema, input_width,
        cur_group, /*eval_all=*/false, ctx.txn, budget_bytes, grant_ptr);
    if (!eval_seg_or.HasValue()) {
      ctx.spill_store.DropSegment(raw_seg);
      return eval_seg_or.GetStatus();
    }
    const SpillSegmentId active_seg = eval_seg_or.Value();
    if (active_seg != raw_seg) {
      ctx.spill_store.DropSegment(raw_seg);
    }

    const auto& last_call = cur_group.calls.back();
    SkewCallStream stream(&ctx.spill_store, active_seg, skew_rows,
                          *last_call.expr, input_schema, cur_group.order_slots,
                          ctx.txn, budget_bytes, grant_ptr);
    Status st = stream.Init();
    if (st != Status::kSuccess) {
      ctx.spill_store.DropSegment(active_seg);
      return st;
    }
    const size_t target_slot = input_width + last_call.output_idx;
    Row r;
    Value v;
    size_t emit_iter = 0;
    while (true) {
      if ((emit_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(ctx.CheckCancelled());
      }
      StatusOr<bool> next_or = stream.Next(&r, &v);
      if (!next_or.HasValue()) {
        ctx.spill_store.DropSegment(active_seg);
        return next_or.GetStatus();
      }
      if (!next_or.Value()) {
        break;
      }
      if (target_slot < r.values_.size()) {
        r.values_[target_slot] = std::move(v);
      }
      Status fwd_st = forward_row(std::move(r));
      if (fwd_st != Status::kSuccess) {
        ctx.spill_store.DropSegment(active_seg);
        return fwd_st;
      }
    }
    ctx.spill_store.DropSegment(active_seg);
  }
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
  static const relational_detail::CteMap kEmptyCtes;
  if (outputs.size() == 1) {
    const WindowFunctionCallExpression& call =
        outputs[0].expression->AsWindowFunctionCallExpression();
    std::vector<Value> computed;
    RETURN_IF_FAIL(relational_detail::ComputeOneWindow(
        txn, call, *rows, input_schema, nullptr, kEmptyCtes, &computed));
    if (computed.size() != rows->size()) {
      return StatusError(StatusCode::kUnknown, "window output width mismatch");
    }
    if (charge_output_bytes) {
      size_t added_bytes = 0;
      for (const Value& v : computed) {
        added_bytes =
            SaturatingAddSize(added_bytes, EstimateValueMemoryBytes(v));
      }
      if (!charge_output_bytes(added_bytes)) {
        if (exceeded_budget != nullptr) {
          *exceeded_budget = true;
        }
        return Status::kSuccess;
      }
    }
    for (size_t i = 0; i < rows->size(); ++i) {
      (*rows)[i].values_.push_back(std::move(computed[i]));
    }
    return Status::kSuccess;
  }
  std::vector<const WindowFunctionCallExpression*> calls;
  calls.reserve(outputs.size());
  for (const NamedExpression& item : outputs) {
    calls.push_back(&item.expression->AsWindowFunctionCallExpression());
  }
  std::vector<std::vector<Value>> computed_cols;
  RETURN_IF_FAIL(relational_detail::ComputeWindowColumns(
      txn, calls, *rows, input_schema, nullptr, kEmptyCtes, &computed_cols));
  if (computed_cols.size() != outputs.size()) {
    return StatusError(StatusCode::kUnknown, "window output width mismatch");
  }
  for (const auto& col : computed_cols) {
    if (col.size() != rows->size()) {
      return StatusError(StatusCode::kUnknown, "window output width mismatch");
    }
  }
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
    (*rows)[i].values_.reserve(target_width);
    for (auto& col : computed_cols) {
      (*rows)[i].values_.push_back(std::move(col[i]));
    }
  }
  return Status::kSuccess;
}

void PackRowSliceToDataChunk(const Schema& output_schema, std::span<Row> slice,
                             DataChunk* out) {
  const size_t count = slice.size();
  out->Initialize(output_schema, count);
  std::array<int64_t, kDefaultVectorSize> int_buf{};
  std::array<double, kDefaultVectorSize> dbl_buf{};
  std::array<uint8_t, kDefaultVectorSize> null_buf{};
  const size_t ncols = output_schema.ColumnCount();
  for (size_t c = 0; c < ncols; ++c) {
    ColumnVector& dst = out->ColumnAt(c);
    ZoneMap* zm = out->MutableZoneMapAt(c);
    const ValueType dst_t = dst.Type();
    if ((dst_t == ValueType::kInt64 && !dst.IsUnsigned()) ||
        dst_t == ValueType::kDate) {
      bool all_match = true;
      bool any_valid = false;
      bool any_null = false;
      for (size_t i = 0; i < count; ++i) {
        const Value& v = slice[i][c];
        if (v.IsNull()) {
          null_buf[i] = 1U;
          int_buf[i] = 0;
          any_null = true;
        } else if (v.type == dst_t && !v.IsUnsigned()) {
          null_buf[i] = 0U;
          int_buf[i] = v.value.int_value;
          any_valid = true;
        } else {
          all_match = false;
          break;
        }
      }
      if (all_match) {
        if (!any_valid) {
          dst.AppendNullBatch(count, zm);
        } else {
          dst.AppendIntBatch(dst_t, false, int_buf.data(),
                             any_null ? null_buf.data() : nullptr, count, zm);
        }
        continue;
      }
    } else if (dst_t == ValueType::kDouble) {
      bool all_match = true;
      bool any_valid = false;
      bool any_null = false;
      for (size_t i = 0; i < count; ++i) {
        const Value& v = slice[i][c];
        if (v.IsNull()) {
          null_buf[i] = 1U;
          dbl_buf[i] = 0.0;
          any_null = true;
        } else if (v.type == ValueType::kDouble) {
          null_buf[i] = 0U;
          dbl_buf[i] = v.value.double_value;
          any_valid = true;
        } else {
          all_match = false;
          break;
        }
      }
      if (all_match) {
        if (!any_valid) {
          dst.AppendNullBatch(count, zm);
        } else {
          dst.AppendDoubleBatch(
              dbl_buf.data(), any_null ? null_buf.data() : nullptr, count, zm);
        }
        continue;
      }
    }
    for (size_t i = 0; i < count; ++i) {
      const Value& v = slice[i][c];
      if (v.IsNull()) {
        zm->AddNull();
      } else {
        zm->Add(v);
      }
      dst.Append(std::move(slice[i].values_[c]));
    }
  }
  out->CommitBatchAppend(count);
}

}  // namespace

struct OocWindowSink::RowNumberTopKState {
  static constexpr uint64_t kDensePartSpan = 4096;
  static constexpr uint32_t kEmptyPart = std::numeric_limits<uint32_t>::max();

  enum class FastKey0Kind : uint8_t {
    kNone = 0,
    kNull = 1,
    kInt64 = 2,
    kDate = 3,
    kDouble = 4,
  };

  struct Entry {
    Row full_row;
    uint64_t seq{0};
    size_t row_bytes{0};
    int64_t fast_i64{0};
    double fast_f64{0.0};
    FastKey0Kind fast_kind{FastKey0Kind::kNone};
  };
  struct PartHeap {
    std::vector<Entry> rows;
  };
  struct FlatInt64PartMap {
    struct Entry {
      int64_t key{0};
      uint32_t part_idx{kEmptyPart};
    };

    [[nodiscard]] static uint64_t Mix(int64_t k) noexcept {
      return SplitMix64Finalizer(static_cast<uint64_t>(k));
    }

    void Clear() noexcept {
      std::vector<Entry>().swap(table);
      count = 0;
    }

    void Reserve(size_t expected) {
      size_t cap = 16;
      const size_t target = (expected * 10) / 7 + 8;
      while (cap < target) {
        cap <<= 1;
      }
      if (cap > table.size()) {
        Rehash(cap);
      }
    }

    void Rehash(size_t new_cap) {
      std::vector<Entry> next(new_cap);
      const size_t mask = new_cap - 1;
      for (const Entry& e : table) {
        if (e.part_idx == kEmptyPart) {
          continue;
        }
        size_t idx = static_cast<size_t>(Mix(e.key)) & mask;
        while (next[idx].part_idx != kEmptyPart) {
          idx = (idx + 1) & mask;
        }
        next[idx] = e;
      }
      table.swap(next);
    }

    [[nodiscard]] uint32_t FindOrInsert(int64_t key, uint32_t new_idx,
                                        bool* inserted) {
      if ((count + 1) * 10 >= table.size() * 7) {
        Rehash(table.empty() ? 16 : table.size() * 2);
      }
      const size_t mask = table.size() - 1;
      size_t idx = static_cast<size_t>(Mix(key)) & mask;
      while (table[idx].part_idx != kEmptyPart) {
        if (table[idx].key == key) {
          *inserted = false;
          return table[idx].part_idx;
        }
        idx = (idx + 1) & mask;
      }
      table[idx] = Entry{.key = key, .part_idx = new_idx};
      ++count;
      *inserted = true;
      return new_idx;
    }

    std::vector<Entry> table;
    size_t count{0};
  };

  size_t limit{0};
  size_t input_width{0};
  size_t base_cols{0};
  const SpecGroup* group{nullptr};
  std::optional<slot_t> fast_key0_slot;
  std::vector<SortKeyOrder> order_specs;
  std::vector<Collation> part_collations;
  std::vector<uint8_t> part_direct_col;
  bool unpartitioned{false};
  bool single_int_part{false};
  ValueType int_part_type{ValueType::kNull};
  bool int_part_unsigned{false};
  PartHeap global_heap;
  bool dense_part_active{false};
  int64_t dense_part_base{0};
  std::vector<uint32_t> dense_part_gids;
  FlatInt64PartMap flat_int_part_map;
  std::optional<size_t> null_part_idx;
  relational_detail::GroupKeyMap generic_part_map;
  std::vector<PartHeap> part_heaps;
  std::vector<Value> part_key_scratch;
  size_t peak_kept_rows{0};

  void StampFastKey0(Entry* e) const noexcept {
    if (!fast_key0_slot.has_value() || *fast_key0_slot >= e->full_row.Count()) {
      e->fast_kind = FastKey0Kind::kNone;
      return;
    }
    const Value& kv = e->full_row[*fast_key0_slot];
    if (kv.IsNull()) {
      e->fast_kind = FastKey0Kind::kNull;
    } else if (kv.type == ValueType::kInt64 && !kv.IsUnsigned()) {
      e->fast_kind = FastKey0Kind::kInt64;
      e->fast_i64 = kv.value.int_value;
    } else if (kv.type == ValueType::kDate) {
      e->fast_kind = FastKey0Kind::kDate;
      e->fast_i64 = kv.value.int_value;
    } else if (kv.type == ValueType::kDouble) {
      e->fast_kind = FastKey0Kind::kDouble;
      e->fast_f64 = kv.value.double_value;
    } else {
      e->fast_kind = FastKey0Kind::kNone;
    }
  }

  [[nodiscard]] bool EntryPrecedes(const Entry& a, const Entry& b) const {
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
                    a.fast_kind == FastKey0Kind::kDate)) {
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
        const int c = order_specs[t].Compare(KeyAt(a.full_row, slot),
                                             KeyAt(b.full_row, slot));
        if (c != 0) {
          return c < 0;
        }
      }
    }
    return a.seq < b.seq;
  }

  PartHeap* LookupOrCreateIntPart(int64_t kv, bool allow_dense) {
    if (allow_dense && !dense_part_active && flat_int_part_map.count == 0) {
      if (kv >= 0 && static_cast<uint64_t>(kv) < kDensePartSpan) {
        dense_part_base = 0;
      } else {
        constexpr int64_t kQuarter = static_cast<int64_t>(kDensePartSpan / 4);
        dense_part_base = (kv >= std::numeric_limits<int64_t>::min() + kQuarter)
                              ? (kv - kQuarter)
                              : kv;
      }
      dense_part_gids.assign(kDensePartSpan, kEmptyPart);
      dense_part_active = true;
    }
    if (dense_part_active) {
      if (kv >= dense_part_base) {
        const uint64_t off =
            static_cast<uint64_t>(kv) - static_cast<uint64_t>(dense_part_base);
        if (off < kDensePartSpan) {
          uint32_t& slot = dense_part_gids[static_cast<size_t>(off)];
          if (slot == kEmptyPart) {
            slot = static_cast<uint32_t>(part_heaps.size());
            part_heaps.emplace_back();
            if (limit > 0) {
              part_heaps.back().rows.reserve(std::min<size_t>(limit, 16));
            }
          }
          return &part_heaps[slot];
        }
      }
      flat_int_part_map.Reserve(part_heaps.size() + 1);
      bool dummy_inserted = false;
      for (size_t i = 0; i < dense_part_gids.size(); ++i) {
        if (dense_part_gids[i] != kEmptyPart) {
          (void)flat_int_part_map.FindOrInsert(
              dense_part_base + static_cast<int64_t>(i), dense_part_gids[i],
              &dummy_inserted);
        }
      }
      std::vector<uint32_t>().swap(dense_part_gids);
      dense_part_active = false;
      dense_part_base = 0;
    }
    bool inserted = false;
    const uint32_t p_idx = flat_int_part_map.FindOrInsert(
        kv, static_cast<uint32_t>(part_heaps.size()), &inserted);
    if (inserted) {
      part_heaps.emplace_back();
      if (limit > 0) {
        part_heaps.back().rows.reserve(std::min<size_t>(limit, 16));
      }
    }
    return &part_heaps[p_idx];
  }

  void DemoteSingleIntToGeneric() {
    if (!single_int_part) {
      return;
    }
    if (dense_part_active) {
      for (size_t i = 0; i < dense_part_gids.size(); ++i) {
        if (dense_part_gids[i] != kEmptyPart) {
          const int64_t kv = dense_part_base + static_cast<int64_t>(i);
          Value v = (int_part_type == ValueType::kDate)
                        ? Value::DateFromDays(kv)
                        : Value(kv);
          generic_part_map.emplace(Row({std::move(v)}), dense_part_gids[i]);
        }
      }
      std::vector<uint32_t>().swap(dense_part_gids);
      dense_part_active = false;
      dense_part_base = 0;
    }
    for (const auto& e : flat_int_part_map.table) {
      if (e.part_idx == kEmptyPart) {
        continue;
      }
      Value v = (int_part_type == ValueType::kDate) ? Value::DateFromDays(e.key)
                                                    : Value(e.key);
      generic_part_map.emplace(Row({std::move(v)}), e.part_idx);
    }
    flat_int_part_map.Clear();
    if (null_part_idx.has_value()) {
      generic_part_map.emplace(Row({Value()}), *null_part_idx);
      null_part_idx.reset();
    }
    single_int_part = false;
  }
};

struct OocWindowSink::RowNumberTopKWorker {
  std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache;
  size_t budget_bytes{0};
  size_t in_mem_budget{0};
  uint64_t next_seq{0};
  uint64_t seq_step{1};
  uint64_t input_rows{0};
  size_t buffered_bytes{0};
  bool ooc_mode{false};
  bool spilled{false};
  std::unique_ptr<RowNumberTopKState> topk_state;
  std::unique_ptr<ExternalSorter> stage0_sorter;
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

bool OocWindowSink::TryEnableRowNumberLimit(size_t win_idx, size_t limit) {
  if (win_idx >= outputs_.size() || outputs_.empty()) {
    return false;
  }
  std::string expected_key;
  for (size_t i = 0; i < outputs_.size(); ++i) {
    const Expression& expr = outputs_[i].expression;
    if (!expr || expr->Type() != TypeTag::kWindowFunctionExp) {
      return false;
    }
    const auto& call = expr->AsWindowFunctionCallExpression();
    if (call.function != "ROW_NUMBER" || call.where_filter != nullptr ||
        call.distinct || call.ignore_nulls) {
      return false;
    }
    const std::string key =
        WindowOrderTermsKey(call.partition_by, call.order_by);
    if (i == 0) {
      expected_key = key;
    } else if (key != expected_key) {
      return false;
    }
  }
  row_number_limit_ = row_number_limit_.has_value()
                          ? std::min(*row_number_limit_, limit)
                          : limit;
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
      return StatusError(StatusCode::kUnknown,
                         "window output is not a window call");
    }
    const WindowFunctionCallExpression& call =
        item.expression->AsWindowFunctionCallExpression();
    RETURN_IF_FAIL(relational_detail::ValidateWindowFunctionCall(call));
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
          return StatusError(StatusCode::kInvalidArgument,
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
      grp.calls.push_back(CallSpec{.output_idx = i, .expr = &call});
      groups_.push_back(std::move(grp));
    } else {
      const size_t gidx = static_cast<size_t>(it - group_keys.begin());
      groups_[gidx].calls.push_back(CallSpec{.output_idx = i, .expr = &call});
    }
  }
  return Status::kSuccess;
}

bool OocWindowSink::SupportsParallelConsume() const noexcept {
  if (!row_number_limit_.has_value() || preserve_input_order_) {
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

Status OocWindowSink::Init(PipelineContext* ctx, size_t worker_count) {
  worker_count_ = std::max<size_t>(1, worker_count);
  topk_workers_.clear();
  parallel_topk_mode_ = false;
  combined_ = false;
  consumer_guard_.emplace(&ctx->grant);
  budget_bytes_ = ctx->OperatorBudgetBytes();
  if (plan_memory_budget_bytes_ > 0) {
    budget_bytes_ = budget_bytes_ > 0
                        ? std::min(budget_bytes_, plan_memory_budget_bytes_)
                        : plan_memory_budget_bytes_;
  }
  in_mem_budget_ = budget_bytes_ > 0 ? std::max<size_t>(budget_bytes_ / 2,
                                                        kMinWindowMemBudget)
                                     : 0;
  const size_t refill =
      budget_bytes_ > 0
          ? std::min<size_t>(
                QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes,
                std::max<size_t>(65536, budget_bytes_ / 4))
          : QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes;
  grant_cache_.emplace(&ctx->grant, refill);
  RETURN_IF_FAIL(BuildGroups());
  bool all_share_partition =
      !groups_.empty() && !groups_[0].partition_by.empty();
  if (all_share_partition && groups_.size() > 1) {
    const std::string p0 = WindowOrderTermsKey(groups_[0].partition_by, {});
    for (size_t g = 1; g < groups_.size(); ++g) {
      if (WindowOrderTermsKey(groups_[g].partition_by, {}) != p0) {
        all_share_partition = false;
        break;
      }
    }
  }
  partition_stream_mode_ = input_partition_ordered_ && all_share_partition &&
                           !row_number_limit_.has_value();
  row_number_topk_active_ = false;
  topk_state_.reset();
  auto make_topk_state = [&]() -> std::unique_ptr<RowNumberTopKState> {
    auto st = std::make_unique<RowNumberTopKState>();
    st->limit = *row_number_limit_;
    st->input_width = input_schema_.ColumnCount();
    st->base_cols = st->input_width + outputs_.size();
    st->group = &groups_[0];
    st->order_specs.reserve(groups_[0].order_by.size());
    for (const WindowOrderTerm& t : groups_[0].order_by) {
      st->order_specs.emplace_back(t.ascending, t.nulls_first,
                                   CollationOfExpression(t.expression));
    }
    if (!groups_[0].order_slots.empty() &&
        groups_[0].order_slots[0] < st->input_width &&
        !st->order_specs.empty() &&
        st->order_specs[0].KeyCollation() == Collation::kNone) {
      st->fast_key0_slot = groups_[0].order_slots[0];
    }
    st->part_collations.reserve(groups_[0].partition_by.size());
    st->part_direct_col.reserve(groups_[0].partition_by.size());
    for (size_t i = 0; i < groups_[0].partition_by.size(); ++i) {
      st->part_collations.push_back(
          CollationOfExpression(groups_[0].partition_by[i]));
      st->part_direct_col.push_back(
          groups_[0].partition_slots[i] < st->input_width ? 1U : 0U);
    }
    st->part_key_scratch.resize(groups_[0].partition_by.size());
    st->unpartitioned = groups_[0].partition_by.empty();
    st->single_int_part = !st->unpartitioned &&
                          groups_[0].partition_by.size() == 1 &&
                          st->part_direct_col[0] != 0 &&
                          st->part_collations[0] == Collation::kNone;
    return st;
  };
  if (row_number_limit_.has_value() && groups_.size() == 1 &&
      !outputs_.empty()) {
    bool all_row_number = true;
    for (const CallSpec& cs : groups_[0].calls) {
      if (cs.expr == nullptr || cs.expr->function != "ROW_NUMBER" ||
          cs.expr->where_filter != nullptr || cs.expr->distinct ||
          cs.expr->ignore_nulls) {
        all_row_number = false;
        break;
      }
    }
    if (all_row_number) {
      row_number_topk_active_ = true;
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
            per_worker_budget > 0
                ? std::min<size_t>(
                      QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes,
                      std::max<size_t>(size_t{16} << 10, per_worker_budget / 4))
                : QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes;
        topk_workers_.resize(worker_count_);
        for (size_t wi = 0; wi < worker_count_; ++wi) {
          auto w = std::make_unique<RowNumberTopKWorker>();
          w->budget_bytes = per_worker_budget;
          w->in_mem_budget = per_worker_in_mem;
          w->next_seq = wi;
          w->seq_step = worker_count_;
          w->topk_state = make_topk_state();
          w->grant_cache.emplace(&ctx->grant, per_worker_refill);
          topk_workers_[wi] = std::move(w);
        }
      } else {
        topk_state_ = make_topk_state();
      }
    }
  }
  ooc_mode_ = false;
  next_seq_ = 0;
  input_rows_ = 0;
  buffered_bytes_ = 0;
  in_mem_rows_.clear();
  stage0_sorter_.reset();
  passthrough_store_.reset();
  have_cur_part_key_ = false;
  cur_part_key_.clear();
  cur_part_rows_.clear();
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
    return StatusError(StatusCode::kInvalidArgument,
                       "OocWindowSink requires non-null TransactionContext");
  }
  if (stream_flush_failure_ != Status::kSuccess) {
    return stream_flush_failure_;
  }
  if (cur_part_sorter_ == nullptr && cur_part_rows_.empty()) {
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
    SpillableStore::Options sopts;
    sopts.spill_store = &ctx->spill_store;
    sopts.memory_budget_bytes = budget_bytes_;
    sopts.grant = &ctx->grant;
    sopts.force_spill = always_spill;
    sopts.register_consumer_guard = false;
    streamed_output_store_ = std::make_unique<SpillableStore>(sopts);
  }

  if (cur_part_sorter_ == nullptr) {
    bool output_exceeded_budget = false;
    auto charge_outputs = [&](size_t added_bytes) -> bool {
      if (WillAddExceed(cur_part_bytes_, added_bytes, budget_bytes_)) {
        return false;
      }
      if (grant_cache_.has_value() && !grant_cache_->Reserve(added_bytes)) {
        return false;
      }
      cur_part_bytes_ += added_bytes;
      return true;
    };
    RETURN_IF_FAIL(EvaluateWindowOutputsOnRows(
        *ctx->txn, input_schema_, outputs_, &cur_part_rows_, charge_outputs,
        &output_exceeded_budget));
    if (!output_exceeded_budget) {
      RecordPeakRows(*runtime_peak_resident_rows_, cur_part_rows_.size());
      size_t append_iter = 0;
      for (Row& r : cur_part_rows_) {
        if ((append_iter++ & 4095U) == 0) {
          if (const Status cst = ctx->CheckCancelled(); !cst.ok()) {
            std::vector<Row>().swap(cur_part_rows_);
            if (grant_cache_.has_value()) {
              grant_cache_->ReleaseAll();
            }
            cur_part_bytes_ = 0;
            return fail_stream_flush(cst);
          }
        }
        const Status append_st = streamed_output_store_->AppendRow(r);
        if (append_st != Status::kSuccess) {
          // streamed_output_store_ may already hold a prefix of this partition
          // and cur_part_rows_ is partially drained; release resident memory
          // and poison the stream state so a retry cannot re-evaluate or
          // duplicate rows.
          std::vector<Row>().swap(cur_part_rows_);
          if (grant_cache_.has_value()) {
            grant_cache_->ReleaseAll();
          }
          cur_part_bytes_ = 0;
          return fail_stream_flush(append_st);
        }
        r = Row();
      }
      std::vector<Row>().swap(cur_part_rows_);
      if (grant_cache_.has_value()) {
        grant_cache_->ReleaseAll();
      }
      cur_part_bytes_ = 0;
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
  // Keep cur_sorter alive in cur_part_sorter_ if an error aborts before
  // cur_sorter starts being drained, so a retry does not silently drop this
  // partition. Once draining starts, disarm the guard and record any failure
  // in stream_flush_failure_ so retries cannot silently succeed with a missing
  // or partial partition.
  bool restore_cur_part_on_exit = true;
  struct StreamSorterRestoreGuard {
    std::unique_ptr<ExternalSorter>* dst{nullptr};
    std::unique_ptr<ExternalSorter>* cur{nullptr};
    bool* active{nullptr};
    StreamSorterRestoreGuard(std::unique_ptr<ExternalSorter>* d,
                             std::unique_ptr<ExternalSorter>* c, bool* a)
        : dst(d), cur(c), active(a) {}
    StreamSorterRestoreGuard(const StreamSorterRestoreGuard&) = delete;
    StreamSorterRestoreGuard& operator=(const StreamSorterRestoreGuard&) =
        delete;
    StreamSorterRestoreGuard(StreamSorterRestoreGuard&&) = delete;
    StreamSorterRestoreGuard& operator=(StreamSorterRestoreGuard&&) = delete;
    ~StreamSorterRestoreGuard() {
      if (*active && *cur != nullptr && *dst == nullptr) {
        *dst = std::move(*cur);
      }
    }
  } cur_part_guard(&cur_part_sorter_, &cur_sorter, &restore_cur_part_on_exit);
  if (cur_sorter->Spilled()) {
    runtime_spilled_->store(true, std::memory_order_relaxed);
  }
  const size_t input_width = input_schema_.ColumnCount();
  const size_t base_cols = input_width + outputs_.size();
  const size_t half_budget =
      std::max<size_t>(kMinWindowMemBudget, budget_bytes_ / 2);

  for (size_t g = 0; g + 1 < groups_.size(); ++g) {
    RETURN_IF_FAIL(ctx->CheckCancelled());
    ExternalSorter::Options next_opts;
    next_opts.spill_store = &ctx->spill_store;
    next_opts.memory_budget_bytes = half_budget;
    next_opts.grant = &ctx->grant;
    StatusOr<std::vector<OocSortKey>> next_keys =
        MakeSorterKeysForGroup(base_cols, groups_[g + 1]);
    if (!next_keys.HasValue()) {
      return restore_cur_part_on_exit
                 ? next_keys.GetStatus()
                 : fail_stream_flush(next_keys.GetStatus());
    }
    next_opts.keys = next_keys.MoveValue();
    next_opts.force_spill = always_spill;
    next_opts.register_consumer_guard = false;
    auto next_sorter = std::make_unique<ExternalSorter>(std::move(next_opts));
    restore_cur_part_on_exit = false;
    if (const Status st = DrainSortedGroupIntoSorter(
            *ctx, input_schema_, input_width, base_cols, cur_sorter.get(),
            groups_[g], half_budget, runtime_spilled_, runtime_partitions_,
            runtime_peak_resident_rows_, groups_[g + 1], next_sorter.get());
        st != Status::kSuccess) {
      return fail_stream_flush(st);
    }
    cur_sorter.reset();
    if (const Status st = next_sorter->Finish(); st != Status::kSuccess) {
      return fail_stream_flush(st);
    }
    if (next_sorter->Spilled()) {
      runtime_spilled_->store(true, std::memory_order_relaxed);
    }
    cur_sorter = std::move(next_sorter);
  }

  const SpecGroup& last_group = groups_.back();
  const bool need_restore =
      (preserve_input_order_ || !spill_capable_plan_) &&
      (groups_.size() > 1 || !last_group.order_by.empty());
  if (need_restore) {
    if (base_cols > std::numeric_limits<slot_t>::max()) {
      const Status st = StatusError(StatusCode::kInvalidArgument,
                                    "sort key column index out of range");
      return restore_cur_part_on_exit ? st : fail_stream_flush(st);
    }
    ExternalSorter::Options restore_opts;
    restore_opts.spill_store = &ctx->spill_store;
    restore_opts.memory_budget_bytes = half_budget;
    restore_opts.grant = &ctx->grant;
    restore_opts.keys = {
        OocSortKey{.column_index = static_cast<slot_t>(base_cols),
                   .ascending = true,
                   .nulls_first = true,
                   .collation = Collation::kNone}};
    restore_opts.force_spill = always_spill;
    restore_opts.register_consumer_guard = false;
    auto restore_sorter =
        std::make_unique<ExternalSorter>(std::move(restore_opts));
    restore_cur_part_on_exit = false;
    if (const Status st = DrainSortedGroupIntoSorter(
            *ctx, input_schema_, input_width, base_cols, cur_sorter.get(),
            last_group, half_budget, runtime_spilled_, runtime_partitions_,
            runtime_peak_resident_rows_, std::nullopt, restore_sorter.get());
        st != Status::kSuccess) {
      return fail_stream_flush(st);
    }
    cur_sorter.reset();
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
    DataChunk batch;
    while (true) {
      StatusOr<bool> got_res =
          part_source.NextBatch(ctx, &batch, kDefaultVectorSize);
      if (!got_res.HasValue()) {
        return fail_stream_flush(got_res.GetStatus());
      }
      if (!got_res.Value()) {
        break;
      }
      if (const Status st = streamed_output_store_->AppendChunk(batch);
          st != Status::kSuccess) {
        return fail_stream_flush(st);
      }
    }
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
  ExternalSorter::Options opts;
  opts.spill_store = &ctx->spill_store;
  opts.memory_budget_bytes = budget_bytes;
  opts.grant = &ctx->grant;
  ASSIGN_OR_RETURN(std::vector<OocSortKey>, stage0_keys,
                   MakeSorterKeysForGroup(base_cols, groups_[0]));
  opts.keys = std::move(stage0_keys);
  opts.force_spill = force_spill;
  opts.register_consumer_guard = false;
  auto local_sorter = std::make_unique<ExternalSorter>(std::move(opts));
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

Status OocWindowSink::TransitionTopKToOoc(PipelineContext* ctx) {
  if (ooc_mode_) {
    return Status::kSuccess;
  }
  const size_t base_cols = input_schema_.ColumnCount() + outputs_.size();
  ExternalSorter::Options opts;
  opts.spill_store = &ctx->spill_store;
  opts.memory_budget_bytes = budget_bytes_;
  opts.grant = &ctx->grant;
  ASSIGN_OR_RETURN(std::vector<OocSortKey>, stage0_keys,
                   MakeSorterKeysForGroup(base_cols, groups_[0]));
  opts.keys = std::move(stage0_keys);
  opts.force_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
  opts.register_consumer_guard = false;
  auto local_sorter = std::make_unique<ExternalSorter>(std::move(opts));
  if (topk_state_ != nullptr) {
    auto drain_heap = [&](RowNumberTopKState::PartHeap& ph) -> Status {
      for (auto& e : ph.rows) {
        RETURN_IF_FAIL(ctx->CheckCancelled());
        RETURN_IF_FAIL(local_sorter->AddRow(std::move(e.full_row)));
      }
      std::vector<RowNumberTopKState::Entry>().swap(ph.rows);
      return Status::kSuccess;
    };
    if (topk_state_->unpartitioned) {
      RETURN_IF_FAIL(drain_heap(topk_state_->global_heap));
    } else {
      for (auto& ph : topk_state_->part_heaps) {
        RETURN_IF_FAIL(drain_heap(ph));
      }
    }
    topk_state_.reset();
  }
  row_number_topk_active_ = false;
  stage0_sorter_ = std::move(local_sorter);
  buffered_bytes_ = 0;
  if (grant_cache_.has_value()) {
    grant_cache_->ReleaseAll();
  }
  ooc_mode_ = true;
  return Status::kSuccess;
}

Status OocWindowSink::TransitionTopKWorkerToOoc(
    PipelineContext* ctx, const Schema& input_schema, size_t num_outputs,
    const SpecGroup& group, RowNumberTopKWorker* w,
    const std::shared_ptr<std::atomic<bool>>& runtime_spilled) {
  if (w->ooc_mode) {
    return Status::kSuccess;
  }
  const size_t base_cols = input_schema.ColumnCount() + num_outputs;
  ExternalSorter::Options opts;
  opts.spill_store = &ctx->spill_store;
  opts.memory_budget_bytes = w->budget_bytes;
  opts.grant = &ctx->grant;
  ASSIGN_OR_RETURN(std::vector<OocSortKey>, stage0_keys,
                   MakeSorterKeysForGroup(base_cols, group));
  opts.keys = std::move(stage0_keys);
  opts.force_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
  opts.register_consumer_guard = false;
  auto local_sorter = std::make_unique<ExternalSorter>(std::move(opts));
  if (w->topk_state != nullptr) {
    auto drain_heap = [&](RowNumberTopKState::PartHeap& ph) -> Status {
      for (auto& e : ph.rows) {
        RETURN_IF_FAIL(ctx->CheckCancelled());
        RETURN_IF_FAIL(local_sorter->AddRow(std::move(e.full_row)));
      }
      std::vector<RowNumberTopKState::Entry>().swap(ph.rows);
      return Status::kSuccess;
    };
    if (w->topk_state->unpartitioned) {
      RETURN_IF_FAIL(drain_heap(w->topk_state->global_heap));
    } else {
      for (auto& ph : w->topk_state->part_heaps) {
        RETURN_IF_FAIL(drain_heap(ph));
      }
    }
    w->topk_state.reset();
  }
  if (local_sorter->Spilled()) {
    w->spilled = true;
    runtime_spilled->store(true, std::memory_order_relaxed);
  }
  w->stage0_sorter = std::move(local_sorter);
  w->buffered_bytes = 0;
  if (w->grant_cache.has_value()) {
    w->grant_cache->ReleaseAll();
  }
  w->ooc_mode = true;
  return Status::kSuccess;
}

Status OocWindowSink::ConsumeRowNumberTopKState(
    PipelineContext* ctx, const Schema& input_schema, size_t num_outputs,
    const SpecGroup& grp, const DataChunk& input, bool always_spill,
    RowNumberTopKState* st, uint64_t* next_seq, uint64_t seq_step,
    size_t* buffered_bytes, size_t in_mem_budget,
    std::optional<QueryMemoryGrant::LocalBatchCache>* grant_cache,
    const std::function<Status()>& transition_to_ooc,
    const std::function<ExternalSorter*()>& get_sorter,
    const std::shared_ptr<std::atomic<bool>>& runtime_spilled,
    bool* worker_spilled) {
  auto append_keyed = [&](Row&& base_row, uint64_t seq,
                          ExternalSorter* sorter) -> Status {
    const size_t base_cols = input_schema.ColumnCount() + num_outputs;
    return EncodeRowForGroup(ctx->txn, input_schema, std::move(base_row),
                             base_cols, seq, grp, sorter);
  };
  if (always_spill) {
    RETURN_IF_FAIL(transition_to_ooc());
    ExternalSorter* sorter = get_sorter();
    for (size_t r = 0; r < input.Size(); ++r) {
      if ((r & 4095U) == 0) {
        RETURN_IF_FAIL(ctx->CheckCancelled());
      }
      const uint64_t seq = *next_seq;
      *next_seq += seq_step;
      RETURN_IF_FAIL(append_keyed(input.RowAt(r), seq, sorter));
    }
    if (sorter->Spilled()) {
      if (worker_spilled != nullptr) {
        *worker_spilled = true;
      }
      runtime_spilled->store(true, std::memory_order_relaxed);
    }
    return Status::kSuccess;
  }

  const size_t n = input.Size();
  const ColumnVector* fast_part_col = nullptr;
  bool fast_part_all_null = false;
  bool fast_part_has_nulls = false;
  if (st->single_int_part) {
    const slot_t pslot = grp.partition_slots[0];
    if (pslot >= input.ColumnCount()) {
      st->DemoteSingleIntToGeneric();
    } else {
      const ColumnVector& col = input.ColumnAt(pslot);
      const ValueType vt = col.Type();
      const bool int_like = ((vt == ValueType::kInt64 && !col.IsUnsigned()) ||
                             vt == ValueType::kDate);
      if (col.IsHeterogeneous() || col.Size() != input.PhysicalSize()) {
        st->DemoteSingleIntToGeneric();
      } else if (vt == ValueType::kNull) {
        fast_part_col = &col;
        fast_part_all_null = true;
        fast_part_has_nulls = true;
      } else if (int_like && (st->int_part_type == ValueType::kNull ||
                              st->int_part_type == vt)) {
        if (st->int_part_type == ValueType::kNull) {
          st->int_part_type = vt;
          st->int_part_unsigned = false;
        }
        fast_part_col = &col;
        const auto& nbm = col.NullBitmap();
        fast_part_has_nulls =
            !nbm.empty() && std::any_of(nbm.begin(), nbm.end(),
                                        [](uint64_t w) { return w != 0ULL; });
      } else {
        st->DemoteSingleIntToGeneric();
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
    const ColumnVector& ocol = input.ColumnAt(oslot);
    if (ocol.Size() != input.PhysicalSize() || ocol.IsHeterogeneous() ||
        ocol.Type() == ValueType::kVarChar) {
      chunk_fast_order_compare = false;
      break;
    }
  }

  auto compare_col_cell_to_entry =
      [&](const ColumnVector& col, size_t phys_r, size_t t_idx,
          const RowNumberTopKState::Entry& rhs_entry) -> int {
    const SortKeyOrder& ord = st->order_specs[t_idx];
    const bool lhs_null =
        (col.Type() == ValueType::kNull) || col.IsNull(phys_r);
    if (t_idx == 0 &&
        rhs_entry.fast_kind != RowNumberTopKState::FastKey0Kind::kNone) {
      const bool rhs_null =
          rhs_entry.fast_kind == RowNumberTopKState::FastKey0Kind::kNull;
      if (lhs_null || rhs_null) {
        if (lhs_null && rhs_null) {
          return 0;
        }
        if (lhs_null) {
          return ord.NullsFirst() ? -1 : 1;
        }
        return ord.NullsFirst() ? 1 : -1;
      }
      if ((col.Type() == ValueType::kInt64 && !col.IsUnsigned() &&
           rhs_entry.fast_kind == RowNumberTopKState::FastKey0Kind::kInt64) ||
          (col.Type() == ValueType::kDate &&
           rhs_entry.fast_kind == RowNumberTopKState::FastKey0Kind::kDate)) {
        const int64_t lv = col.IntegerData()[phys_r];
        const int64_t rv = rhs_entry.fast_i64;
        const int raw = (lv < rv) ? -1 : (lv > rv ? 1 : 0);
        return ord.Ascending() ? raw : -raw;
      }
      if (col.Type() == ValueType::kDouble &&
          rhs_entry.fast_kind == RowNumberTopKState::FastKey0Kind::kDouble) {
        const double lv = col.DoubleData()[phys_r];
        const double rv = rhs_entry.fast_f64;
        const bool lnan = std::isnan(lv);
        const bool rnan = std::isnan(rv);
        int raw = 0;
        if (lnan || rnan) {
          raw = (lnan && rnan) ? 0 : (lnan ? -1 : 1);
        } else {
          raw = (lv < rv) ? -1 : (lv > rv ? 1 : 0);
        }
        return ord.Ascending() ? raw : -raw;
      }
    }
    const Value& rhs = KeyAt(rhs_entry.full_row, grp.order_slots[t_idx]);
    const bool rhs_null = rhs.IsNull();
    if (lhs_null || rhs_null) {
      if (lhs_null && rhs_null) {
        return 0;
      }
      if (lhs_null) {
        return ord.NullsFirst() ? -1 : 1;
      }
      return ord.NullsFirst() ? 1 : -1;
    }
    if ((col.Type() == ValueType::kInt64 && !col.IsUnsigned() &&
         rhs.type == ValueType::kInt64 && !rhs.IsUnsigned()) ||
        (col.Type() == ValueType::kDate && rhs.type == ValueType::kDate)) {
      const int64_t lv = col.IntegerData()[phys_r];
      const int64_t rv = rhs.value.int_value;
      const int raw = (lv < rv) ? -1 : (lv > rv ? 1 : 0);
      return ord.Ascending() ? raw : -raw;
    }
    if (col.Type() == ValueType::kDouble && rhs.type == ValueType::kDouble) {
      const double lv = col.DoubleData()[phys_r];
      const double rv = rhs.value.double_value;
      const bool lnan = std::isnan(lv);
      const bool rnan = std::isnan(rv);
      int raw = 0;
      if (lnan || rnan) {
        raw = (lnan && rnan) ? 0 : (lnan ? -1 : 1);
      } else {
        raw = (lv < rv) ? -1 : (lv > rv ? 1 : 0);
      }
      return ord.Ascending() ? raw : -raw;
    }
    return ord.Compare(col.ValueAt(phys_r), rhs);
  };

  auto entry_less = [st](const RowNumberTopKState::Entry& a,
                         const RowNumberTopKState::Entry& b) {
    return st->EntryPrecedes(a, b);
  };
  const bool allow_dense_part =
      (in_mem_budget == 0 || in_mem_budget >= (size_t{64} << 10));

  for (size_t r = 0; r < n; ++r) {
    if ((r & 4095U) == 0) {
      RETURN_IF_FAIL(ctx->CheckCancelled());
    }
    const size_t phys_r = input.MapRowIndex(r);
    const uint64_t seq = *next_seq;
    *next_seq += seq_step;

    RowNumberTopKState::PartHeap* ph = nullptr;
    if (st->unpartitioned) {
      ph = &st->global_heap;
    } else if (st->single_int_part && fast_part_col != nullptr) {
      const bool is_null =
          fast_part_all_null ||
          (fast_part_has_nulls && fast_part_col->IsNull(phys_r));
      if (is_null) {
        if (!st->null_part_idx.has_value()) {
          st->null_part_idx = st->part_heaps.size();
          st->part_heaps.emplace_back();
          if (st->limit > 0) {
            st->part_heaps.back().rows.reserve(std::min<size_t>(st->limit, 16));
          }
        }
        ph = &st->part_heaps[*st->null_part_idx];
      } else {
        ph = st->LookupOrCreateIntPart(fast_part_col->IntegerData()[phys_r],
                                       allow_dense_part);
      }
    } else {
      std::optional<Row> eval_row_cache;
      for (size_t i = 0; i < grp.partition_by.size(); ++i) {
        Value pv;
        if (st->part_direct_col[i] != 0 &&
            grp.partition_slots[i] < input.ColumnCount()) {
          pv = input.ColumnAt(grp.partition_slots[i]).ValueAt(phys_r);
        } else {
          if (!eval_row_cache.has_value()) {
            eval_row_cache = input.RowAt(r);
          }
          ASSIGN_OR_RETURN(Value, ev,
                           EvalWindowExpr(grp.partition_by[i], *eval_row_cache,
                                          input_schema, ctx->txn));
          pv = std::move(ev);
        }
        st->part_key_scratch[i] = relational_detail::CanonicalDistinctValue(
            ApplyKeyCollation(pv, st->part_collations[i]));
      }
      auto found = st->generic_part_map.find(st->part_key_scratch);
      if (found == st->generic_part_map.end()) {
        const size_t idx = st->part_heaps.size();
        st->generic_part_map.emplace(Row(st->part_key_scratch), idx);
        st->part_heaps.emplace_back();
        if (st->limit > 0) {
          st->part_heaps.back().rows.reserve(std::min<size_t>(st->limit, 16));
        }
        ph = &st->part_heaps[idx];
      } else {
        ph = &st->part_heaps[found->second];
      }
    }

    if (chunk_fast_order_compare && ph->rows.size() == st->limit) {
      const RowNumberTopKState::Entry& worst = ph->rows.front();
      bool beats = false;
      for (size_t t = 0; t < grp.order_slots.size(); ++t) {
        const int c = compare_col_cell_to_entry(
            input.ColumnAt(grp.order_slots[t]), phys_r, t, worst);
        if (c != 0) {
          beats = (c < 0);
          break;
        }
      }
      if (!beats) {
        continue;
      }
    }

    Row full_row = input.RowAt(r);
    full_row.values_.resize(st->base_cols);
    full_row.values_.emplace_back(static_cast<int64_t>(seq));
    for (const Expression& key : grp.computed_keys) {
      ASSIGN_OR_RETURN(Value, value,
                       EvalWindowExpr(key, full_row, input_schema, ctx->txn));
      full_row.values_.push_back(
          ApplyKeyCollation(value, CollationOfExpression(key)));
    }
    for (size_t t = 0; t < st->order_specs.size(); ++t) {
      RETURN_IF_FAIL(
          st->order_specs[t].Observe(KeyAt(full_row, grp.order_slots[t])));
    }
    if (st->limit == 0) {
      continue;
    }

    const size_t rb = EstimateRowMemoryBytes(full_row);
    RowNumberTopKState::Entry cand{
        .full_row = std::move(full_row), .seq = seq, .row_bytes = rb};
    st->StampFastKey0(&cand);

    auto spill_remaining = [&]() -> Status {
      RETURN_IF_FAIL(transition_to_ooc());
      ExternalSorter* sorter = get_sorter();
      RETURN_IF_FAIL(sorter->AddRow(std::move(cand.full_row)));
      for (size_t rr = r + 1; rr < n; ++rr) {
        if (((rr - r) & 4095U) == 0) {
          RETURN_IF_FAIL(ctx->CheckCancelled());
        }
        const uint64_t rseq = *next_seq;
        *next_seq += seq_step;
        RETURN_IF_FAIL(append_keyed(input.RowAt(rr), rseq, sorter));
      }
      if (sorter->Spilled()) {
        if (worker_spilled != nullptr) {
          *worker_spilled = true;
        }
        runtime_spilled->store(true, std::memory_order_relaxed);
      }
      return Status::kSuccess;
    };

    if (ph->rows.size() < st->limit) {
      const bool over =
          WillAddExceed(*buffered_bytes, rb, in_mem_budget) ||
          (grant_cache->has_value() && !(*grant_cache)->Reserve(rb));
      if (over) {
        return spill_remaining();
      }
      *buffered_bytes += rb;
      ph->rows.push_back(std::move(cand));
      std::push_heap(ph->rows.begin(), ph->rows.end(), entry_less);
      ++st->peak_kept_rows;
      continue;
    }

    const RowNumberTopKState::Entry& worst = ph->rows.front();
    if (!st->EntryPrecedes(cand, worst)) {
      continue;
    }
    const size_t old_rb = worst.row_bytes;
    if (rb > old_rb) {
      const size_t delta = rb - old_rb;
      const bool over =
          WillAddExceed(*buffered_bytes, delta, in_mem_budget) ||
          (grant_cache->has_value() && !(*grant_cache)->Reserve(delta));
      if (over) {
        return spill_remaining();
      }
      *buffered_bytes += delta;
    } else if (old_rb > rb) {
      const size_t delta = old_rb - rb;
      *buffered_bytes = *buffered_bytes > delta ? *buffered_bytes - delta : 0;
      if (grant_cache->has_value()) {
        (*grant_cache)->Release(delta);
      }
    }
    std::pop_heap(ph->rows.begin(), ph->rows.end(), entry_less);
    ph->rows.back() = std::move(cand);
    std::push_heap(ph->rows.begin(), ph->rows.end(), entry_less);
  }
  return Status::kSuccess;
}

Status OocWindowSink::ConsumeRowNumberTopK(PipelineContext* ctx,
                                           const DataChunk& input,
                                           bool always_spill) {
  return ConsumeRowNumberTopKState(
      ctx, input_schema_, outputs_.size(), groups_[0], input, always_spill,
      topk_state_.get(), &next_seq_, /*seq_step=*/1, &buffered_bytes_,
      in_mem_budget_, &grant_cache_,
      [this, ctx]() { return TransitionTopKToOoc(ctx); },
      [this]() { return stage0_sorter_.get(); }, runtime_spilled_, nullptr);
}

StatusOr<std::shared_ptr<PipelineSource>> OocWindowSink::FinalizeRowNumberTopK(
    PipelineContext* ctx) {
  RowNumberTopKState* st = topk_state_.get();
  if (st == nullptr || st->limit == 0) {
    topk_state_.reset();
    row_number_topk_active_ = false;
    buffered_bytes_ = 0;
    if (grant_cache_.has_value()) {
      grant_cache_->ReleaseAll();
    }
    return std::make_shared<ChunkVectorSource>(
        std::vector<DataChunk>{}, "WindowOutput", std::move(consumer_guard_),
        std::move(grant_cache_));
  }

  auto entry_less = [st](const RowNumberTopKState::Entry& a,
                         const RowNumberTopKState::Entry& b) {
    return st->EntryPrecedes(a, b);
  };
  size_t total_rows = 0;
  size_t active_parts = 0;
  if (st->unpartitioned) {
    total_rows = st->global_heap.rows.size();
    active_parts = total_rows > 0 ? 1 : 0;
  } else {
    for (const auto& ph : st->part_heaps) {
      if (!ph.rows.empty()) {
        total_rows += ph.rows.size();
        ++active_parts;
      }
    }
  }
  RecordPeakRows(*runtime_peak_resident_rows_,
                 std::max(st->peak_kept_rows, total_rows));
  runtime_partitions_->store(active_parts, std::memory_order_relaxed);
  if (total_rows == 0) {
    topk_state_.reset();
    row_number_topk_active_ = false;
    buffered_bytes_ = 0;
    if (grant_cache_.has_value()) {
      grant_cache_->ReleaseAll();
    }
    return std::make_shared<ChunkVectorSource>(
        std::vector<DataChunk>{}, "WindowOutput", std::move(consumer_guard_),
        std::move(grant_cache_));
  }

  const bool emit_chunks = (output_schema_.ColumnCount() == st->base_cols);
  std::vector<DataChunk> out_chunks;
  std::vector<Row> chunk_row_buf;
  if (emit_chunks && !preserve_input_order_) {
    out_chunks.reserve((total_rows + kDefaultVectorSize - 1) /
                       kDefaultVectorSize);
    chunk_row_buf.reserve(std::min(total_rows, kDefaultVectorSize));
  }
  auto flush_chunk_buf = [&]() {
    if (chunk_row_buf.empty()) {
      return;
    }
    DataChunk dc;
    PackRowSliceToDataChunk(output_schema_, chunk_row_buf, &dc);
    out_chunks.push_back(std::move(dc));
    chunk_row_buf.clear();
  };

  std::vector<Row> out_rows;
  struct SequencedRow {
    uint64_t seq;
    Row row;
  };
  std::vector<SequencedRow> seq_rows;
  if (preserve_input_order_) {
    seq_rows.reserve(total_rows);
  } else if (!emit_chunks) {
    out_rows.reserve(total_rows);
  }

  auto emit_part = [&](RowNumberTopKState::PartHeap& ph) -> Status {
    if (ph.rows.empty()) {
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(ctx->CheckCancelled());
    std::sort(ph.rows.begin(), ph.rows.end(), entry_less);
    for (size_t i = 0; i < ph.rows.size(); ++i) {
      const Value rn(static_cast<int64_t>(i + 1));
      for (const CallSpec& cs : st->group->calls) {
        ph.rows[i].full_row.values_[st->input_width + cs.output_idx] = rn;
      }
      Row trimmed = TrimToWidth(std::move(ph.rows[i].full_row), st->base_cols);
      if (preserve_input_order_) {
        seq_rows.push_back(
            SequencedRow{.seq = ph.rows[i].seq, .row = std::move(trimmed)});
      } else if (emit_chunks) {
        chunk_row_buf.push_back(std::move(trimmed));
        if (chunk_row_buf.size() == kDefaultVectorSize) {
          flush_chunk_buf();
        }
      } else {
        out_rows.push_back(std::move(trimmed));
      }
    }
    std::vector<RowNumberTopKState::Entry>().swap(ph.rows);
    return Status::kSuccess;
  };

  if (st->unpartitioned) {
    RETURN_IF_FAIL(emit_part(st->global_heap));
  } else {
    for (auto& ph : st->part_heaps) {
      RETURN_IF_FAIL(emit_part(ph));
    }
  }
  if (preserve_input_order_ && !seq_rows.empty()) {
    std::sort(seq_rows.begin(), seq_rows.end(),
              [](const SequencedRow& a, const SequencedRow& b) {
                return a.seq < b.seq;
              });
    if (emit_chunks) {
      out_chunks.reserve((seq_rows.size() + kDefaultVectorSize - 1) /
                         kDefaultVectorSize);
      chunk_row_buf.reserve(std::min(seq_rows.size(), kDefaultVectorSize));
      for (auto& sr : seq_rows) {
        chunk_row_buf.push_back(std::move(sr.row));
        if (chunk_row_buf.size() == kDefaultVectorSize) {
          flush_chunk_buf();
        }
      }
    } else {
      out_rows.reserve(seq_rows.size());
      for (auto& sr : seq_rows) {
        out_rows.push_back(std::move(sr.row));
      }
    }
  }
  topk_state_.reset();
  row_number_topk_active_ = false;
  buffered_bytes_ = 0;
  if (emit_chunks) {
    flush_chunk_buf();
    return std::make_shared<ChunkVectorSource>(
        std::move(out_chunks), "WindowOutput", std::move(consumer_guard_),
        std::move(grant_cache_));
  }
  return std::make_shared<WindowBufferedSource>(
      output_schema_, std::move(out_rows), std::move(consumer_guard_),
      std::move(grant_cache_), outputs_.size(), "Window");
}

Status OocWindowSink::TransitionToOoc(PipelineContext* ctx) {
  if (ooc_mode_) {
    return Status::kSuccess;
  }
  if (topk_state_ != nullptr) {
    return TransitionTopKToOoc(ctx);
  }
  if (groups_.empty()) {
    SpillableStore::Options sopts;
    sopts.spill_store = &ctx->spill_store;
    sopts.memory_budget_bytes = budget_bytes_;
    sopts.grant = &ctx->grant;
    sopts.force_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
    sopts.register_consumer_guard = false;
    auto local_store = std::make_unique<SpillableStore>(sopts);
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
  if (parallel_topk_mode_ && worker_id < topk_workers_.size()) {
    RowNumberTopKWorker* w = topk_workers_[worker_id].get();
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
  if (parallel_topk_mode_) {
    for (size_t wi = 0; wi < topk_workers_.size(); ++wi) {
      RETURN_IF_FAIL(OnSpillRequested(ctx, wi));
    }
    return Status::kSuccess;
  }
  if (partition_stream_mode_) {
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
  if (!ooc_mode_ && (!in_mem_rows_.empty() || topk_state_ != nullptr)) {
    RETURN_IF_FAIL(TransitionToOoc(ctx));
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

  auto drain_worker_into_sorter = [&](RowNumberTopKWorker* w,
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
      auto drain_ph = [&](RowNumberTopKState::PartHeap& ph) -> Status {
        for (auto& e : ph.rows) {
          RETURN_IF_FAIL(ctx->CheckCancelled());
          RETURN_IF_FAIL(dst->AddRow(std::move(e.full_row)));
        }
        std::vector<RowNumberTopKState::Entry>().swap(ph.rows);
        return Status::kSuccess;
      };
      if (w->topk_state->unpartitioned) {
        RETURN_IF_FAIL(drain_ph(w->topk_state->global_heap));
      } else {
        for (auto& ph : w->topk_state->part_heaps) {
          RETURN_IF_FAIL(drain_ph(ph));
        }
      }
      w->topk_state.reset();
    }
    if (w->grant_cache.has_value()) {
      w->grant_cache->ReleaseAll();
    }
    return Status::kSuccess;
  };

  if (any_ooc) {
    const size_t base_cols = input_schema_.ColumnCount() + outputs_.size();
    ExternalSorter::Options opts;
    opts.spill_store = &ctx->spill_store;
    opts.memory_budget_bytes = budget_bytes_;
    opts.grant = &ctx->grant;
    ASSIGN_OR_RETURN(std::vector<OocSortKey>, stage0_keys,
                     MakeSorterKeysForGroup(base_cols, groups_[0]));
    opts.keys = std::move(stage0_keys);
    opts.force_spill = always_spill;
    opts.register_consumer_guard = false;
    auto merged_sorter = std::make_unique<ExternalSorter>(std::move(opts));
    for (auto& w : topk_workers_) {
      RETURN_IF_FAIL(drain_worker_into_sorter(w.get(), merged_sorter.get()));
      w.reset();
    }
    topk_workers_.clear();
    if (merged_sorter->Spilled()) {
      runtime_spilled_->store(true, std::memory_order_relaxed);
    }
    stage0_sorter_ = std::move(merged_sorter);
    row_number_topk_active_ = false;
    topk_state_.reset();
    buffered_bytes_ = 0;
    ooc_mode_ = true;
    parallel_topk_mode_ = false;
    return Status::kSuccess;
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
    RowNumberTopKState* st = topk_state_.get();
    const SpecGroup& grp = *st->group;
    const bool allow_dense_part =
        (in_mem_budget_ == 0 || in_mem_budget_ >= (size_t{64} << 10));
    auto entry_less = [st](const RowNumberTopKState::Entry& a,
                           const RowNumberTopKState::Entry& b) {
      return st->EntryPrecedes(a, b);
    };

    for (size_t wi = 0; wi < topk_workers_.size(); ++wi) {
      auto& w = topk_workers_[wi];
      if (w == nullptr || w->topk_state == nullptr) {
        continue;
      }
      if (w->grant_cache.has_value()) {
        w->grant_cache->ReleaseAll();
      }
      if (st->limit == 0) {
        w->topk_state.reset();
        w.reset();
        continue;
      }
      auto merge_part_heap = [&](RowNumberTopKState::PartHeap& src_ph,
                                 size_t remaining_start_wi) -> Status {
        for (size_t ei = 0; ei < src_ph.rows.size(); ++ei) {
          if ((ei & 1023U) == 0) {
            RETURN_IF_FAIL(ctx->CheckCancelled());
          }
          RowNumberTopKState::Entry& cand = src_ph.rows[ei];
          for (size_t t = 0; t < st->order_specs.size(); ++t) {
            RETURN_IF_FAIL(st->order_specs[t].Observe(
                KeyAt(cand.full_row, grp.order_slots[t])));
          }
          RowNumberTopKState::PartHeap* dst_ph = nullptr;
          if (st->unpartitioned) {
            dst_ph = &st->global_heap;
          } else if (st->single_int_part) {
            const Value& pv = KeyAt(cand.full_row, grp.partition_slots[0]);
            if (pv.IsNull()) {
              if (!st->null_part_idx.has_value()) {
                st->null_part_idx = st->part_heaps.size();
                st->part_heaps.emplace_back();
                st->part_heaps.back().rows.reserve(
                    std::min<size_t>(st->limit, 16));
              }
              dst_ph = &st->part_heaps[*st->null_part_idx];
            } else if (((pv.type == ValueType::kInt64 && !pv.IsUnsigned()) ||
                        pv.type == ValueType::kDate) &&
                       (st->int_part_type == ValueType::kNull ||
                        st->int_part_type == pv.type)) {
              if (st->int_part_type == ValueType::kNull) {
                st->int_part_type = pv.type;
                st->int_part_unsigned = false;
              }
              dst_ph = st->LookupOrCreateIntPart(pv.value.int_value,
                                                 allow_dense_part);
            } else {
              st->DemoteSingleIntToGeneric();
            }
          }
          if (dst_ph == nullptr) {
            for (size_t i = 0; i < grp.partition_by.size(); ++i) {
              st->part_key_scratch[i] =
                  relational_detail::CanonicalDistinctValue(ApplyKeyCollation(
                      KeyAt(cand.full_row, grp.partition_slots[i]),
                      st->part_collations[i]));
            }
            auto found = st->generic_part_map.find(st->part_key_scratch);
            if (found == st->generic_part_map.end()) {
              const size_t idx = st->part_heaps.size();
              st->generic_part_map.emplace(Row(st->part_key_scratch), idx);
              st->part_heaps.emplace_back();
              st->part_heaps.back().rows.reserve(
                  std::min<size_t>(st->limit, 16));
              dst_ph = &st->part_heaps[idx];
            } else {
              dst_ph = &st->part_heaps[found->second];
            }
          }

          auto abort_to_ooc = [&]() -> Status {
            RETURN_IF_FAIL(TransitionTopKToOoc(ctx));
            RETURN_IF_FAIL(stage0_sorter_->AddRow(std::move(cand.full_row)));
            for (size_t r_ei = ei + 1; r_ei < src_ph.rows.size(); ++r_ei) {
              RETURN_IF_FAIL(ctx->CheckCancelled());
              RETURN_IF_FAIL(stage0_sorter_->AddRow(
                  std::move(src_ph.rows[r_ei].full_row)));
            }
            std::vector<RowNumberTopKState::Entry>().swap(src_ph.rows);
            for (size_t rem_wi = remaining_start_wi;
                 rem_wi < topk_workers_.size(); ++rem_wi) {
              RETURN_IF_FAIL(drain_worker_into_sorter(
                  topk_workers_[rem_wi].get(), stage0_sorter_.get()));
              topk_workers_[rem_wi].reset();
            }
            topk_workers_.clear();
            if (stage0_sorter_->Spilled()) {
              runtime_spilled_->store(true, std::memory_order_relaxed);
            }
            parallel_topk_mode_ = false;
            return Status::kSuccess;
          };

          const size_t rb = cand.row_bytes;
          if (dst_ph->rows.size() < st->limit) {
            const bool over =
                WillAddExceed(buffered_bytes_, rb, in_mem_budget_) ||
                (grant_cache_.has_value() && !grant_cache_->Reserve(rb));
            if (over) {
              return abort_to_ooc();
            }
            buffered_bytes_ += rb;
            dst_ph->rows.push_back(std::move(cand));
            std::push_heap(dst_ph->rows.begin(), dst_ph->rows.end(),
                           entry_less);
            ++st->peak_kept_rows;
            continue;
          }
          const RowNumberTopKState::Entry& worst = dst_ph->rows.front();
          if (!st->EntryPrecedes(cand, worst)) {
            continue;
          }
          const size_t old_rb = worst.row_bytes;
          if (rb > old_rb) {
            const size_t delta = rb - old_rb;
            const bool over =
                WillAddExceed(buffered_bytes_, delta, in_mem_budget_) ||
                (grant_cache_.has_value() && !grant_cache_->Reserve(delta));
            if (over) {
              return abort_to_ooc();
            }
            buffered_bytes_ += delta;
          } else if (old_rb > rb) {
            const size_t delta = old_rb - rb;
            buffered_bytes_ =
                buffered_bytes_ > delta ? buffered_bytes_ - delta : 0;
            if (grant_cache_.has_value()) {
              grant_cache_->Release(delta);
            }
          }
          std::pop_heap(dst_ph->rows.begin(), dst_ph->rows.end(), entry_less);
          dst_ph->rows.back() = std::move(cand);
          std::push_heap(dst_ph->rows.begin(), dst_ph->rows.end(), entry_less);
        }
        std::vector<RowNumberTopKState::Entry>().swap(src_ph.rows);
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
      w.reset();
    }
  }
  topk_workers_.clear();
  parallel_topk_mode_ = false;
  return Status::kSuccess;
}

Status OocWindowSink::Consume(PipelineContext* ctx, size_t worker_id,
                              const DataChunk& input) {
  if (input.Empty()) {
    return Status::kSuccess;
  }
  const bool always_spill =
      ProcessMemoryBudget::Global().AlwaysSpillEnabled() ||
      (ctx != nullptr && ctx->grant.SpillRequested());

  if (parallel_topk_mode_) {
    if (worker_id >= topk_workers_.size()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "window topk worker_id out of range");
    }
    RowNumberTopKWorker* w = topk_workers_[worker_id].get();
    w->input_rows += input.Size();
    if (!w->ooc_mode && w->topk_state != nullptr) {
      return ConsumeRowNumberTopKState(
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
    for (size_t r = 0; r < input.Size(); ++r) {
      if ((r & 4095U) == 0) {
        RETURN_IF_FAIL(ctx->CheckCancelled());
      }
      const uint64_t seq = w->next_seq;
      w->next_seq += w->seq_step;
      RETURN_IF_FAIL(AppendKeyedRow(ctx, input.RowAt(r), seq, groups_[0],
                                    w->stage0_sorter.get()));
    }
    if (w->stage0_sorter->Spilled()) {
      w->spilled = true;
      runtime_spilled_->store(true, std::memory_order_relaxed);
    }
    return Status::kSuccess;
  }

  input_rows_ += input.Size();

  if (!ooc_mode_ && row_number_topk_active_ && topk_state_ != nullptr) {
    return ConsumeRowNumberTopK(ctx, input, always_spill);
  }

  if (partition_stream_mode_) {
    if (stream_flush_failure_ != Status::kSuccess) {
      return stream_flush_failure_;
    }
    if (ctx == nullptr || ctx->txn == nullptr) {
      return StatusError(StatusCode::kInvalidArgument,
                         "OocWindowSink requires non-null TransactionContext");
    }
    const SpecGroup& grp = groups_[0];
    const size_t input_width = input_schema_.ColumnCount();
    std::vector<Value> row_part_key;
    row_part_key.reserve(grp.partition_by.size());
    for (size_t r = 0; r < input.Size(); ++r) {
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
          (always_spill || WillAddExceed(cur_part_bytes_, rb, in_mem_budget_) ||
           (grant_cache_.has_value() && !grant_cache_->Reserve(rb)))) {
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

  // OocWindowSink buffers materialized `Row` objects in `in_mem_rows_`, which
  // are 4-8x larger than packed columnar `DataChunk` storage; charge the
  // materialized row footprint so tight grants trigger `TransitionToOoc`
  // before over-allocating.
  const size_t chunk_bytes = [&input]() noexcept -> size_t {
    const size_t n = input.Size();
    if (n == 0) {
      return 0;
    }
    const size_t cols = input.ColumnCount();
    size_t total = n * (sizeof(Row) + (cols * sizeof(Value)));
    for (size_t c = 0; c < cols; ++c) {
      const ColumnVector& cv = input.ColumnAt(c);
      if (cv.IsHeterogeneous() || cv.Type() == ValueType::kArray ||
          cv.Type() == ValueType::kStruct || cv.Type() == ValueType::kNumeric) {
        for (size_t r = 0; r < n; ++r) {
          if (!cv.IsNull(r)) {
            const size_t vb = EstimateValueMemoryBytes(cv.ValueAt(r));
            if (vb > sizeof(Value)) {
              total += (vb - sizeof(Value));
            }
          }
        }
      } else if (cv.Type() == ValueType::kVarChar ||
                 cv.Type() == ValueType::kBytes) {
        const auto& strs = cv.StringData();
        const size_t lim = std::min(n, strs.size());
        for (size_t r = 0; r < lim; ++r) {
          total += strs[r].size();
        }
      }
    }
    return total;
  }();
  if (!ooc_mode_ &&
      (always_spill ||
       WillAddExceed(buffered_bytes_, chunk_bytes, in_mem_budget_) ||
       (grant_cache_.has_value() && !grant_cache_->Reserve(chunk_bytes)))) {
    RETURN_IF_FAIL(TransitionToOoc(ctx));
  }

  if (!ooc_mode_) {
    const size_t prev_size = in_mem_rows_.size();
    RETURN_IF_FAIL(RunAllocSafeWithRollback(
        [&]() -> Status {
          if (in_mem_rows_.capacity() == 0) {
            in_mem_rows_.reserve(input.Size());
          }
          for (size_t r = 0; r < input.Size(); ++r) {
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
        "window in-memory input allocation failed",
        StatusCode::kMemoryLimitExceeded,
        "window in-memory input is too large"));
    buffered_bytes_ += chunk_bytes;
    return Status::kSuccess;
  }

  if (groups_.empty()) {
    return passthrough_store_->AppendChunk(input);
  }

  for (size_t r = 0; r < input.Size(); ++r) {
    if ((r & 4095U) == 0) {
      RETURN_IF_FAIL(ctx->CheckCancelled());
    }
    Row row = input.RowAt(r);
    RETURN_IF_FAIL(AppendKeyedRow(ctx, std::move(row), next_seq_++, groups_[0],
                                  stage0_sorter_.get()));
  }
  if (stage0_sorter_->Spilled()) {
    runtime_spilled_->store(true, std::memory_order_relaxed);
  }
  return Status::kSuccess;
}

StatusOr<std::shared_ptr<PipelineSource>> OocWindowSink::Finalize(
    PipelineContext* ctx) {
  if (parallel_topk_mode_ && !combined_) {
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
        output_schema_, std::move(streamed_output_store_),
        std::move(consumer_guard_), outputs_.size(), runtime_spilled_,
        runtime_partitions_, runtime_peak_resident_rows_);
  }

  // Fast in-memory path when all input stayed well within B_op / 2.
  if (!ooc_mode_) {
    if (row_number_topk_active_ && topk_state_ != nullptr) {
      return FinalizeRowNumberTopK(ctx);
    }
    bool output_exceeded_budget = false;
    if (!in_mem_rows_.empty() && !groups_.empty()) {
      if (ctx == nullptr || ctx->txn == nullptr) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "OocWindowSink requires non-null TransactionContext");
      }
      auto charge_outputs = [&](size_t added_bytes) -> bool {
        if (WillAddExceed(buffered_bytes_, added_bytes, budget_bytes_)) {
          return false;
        }
        if (grant_cache_.has_value() && !grant_cache_->Reserve(added_bytes)) {
          return false;
        }
        buffered_bytes_ += added_bytes;
        return true;
      };
      RETURN_IF_FAIL(EvaluateWindowOutputsOnRows(
          *ctx->txn, input_schema_, outputs_, &in_mem_rows_, charge_outputs,
          &output_exceeded_budget));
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
        output_schema_, std::move(passthrough_store_),
        std::move(consumer_guard_));
  }

  // OOC streaming multi-pass window execution.
  if (ctx == nullptr || ctx->txn == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "OocWindowSink requires a TransactionContext");
  }
  if (!stage0_sorter_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "window input sorter already consumed");
  }
  RETURN_IF_FAIL(stage0_sorter_->Finish());
  std::unique_ptr<ExternalSorter> cur_sorter = std::move(stage0_sorter_);
  // Keep cur_sorter alive in stage0_sorter_ if a transient error aborts pass 0
  // before cur_sorter is replaced by a downstream sorter, so a retry does not
  // lose the input sorter.
  bool restore_stage0_on_exit = true;
  struct Stage0RestoreGuard {
    std::unique_ptr<ExternalSorter>* dst{nullptr};
    std::unique_ptr<ExternalSorter>* cur{nullptr};
    bool* active{nullptr};
    Stage0RestoreGuard(std::unique_ptr<ExternalSorter>* d,
                       std::unique_ptr<ExternalSorter>* c, bool* a)
        : dst(d), cur(c), active(a) {}
    Stage0RestoreGuard(const Stage0RestoreGuard&) = delete;
    Stage0RestoreGuard& operator=(const Stage0RestoreGuard&) = delete;
    Stage0RestoreGuard(Stage0RestoreGuard&&) = delete;
    Stage0RestoreGuard& operator=(Stage0RestoreGuard&&) = delete;
    ~Stage0RestoreGuard() {
      if (*active && *cur != nullptr && *dst == nullptr) {
        *dst = std::move(*cur);
      }
    }
  } stage0_guard(&stage0_sorter_, &cur_sorter, &restore_stage0_on_exit);
  if (cur_sorter->Spilled()) {
    runtime_spilled_->store(true, std::memory_order_relaxed);
  }

  const size_t input_width = input_schema_.ColumnCount();
  const size_t base_cols = input_width + outputs_.size();
  const size_t half_budget =
      std::max<size_t>(kMinWindowMemBudget, budget_bytes_ / 2);

  for (size_t g = 0; g + 1 < groups_.size(); ++g) {
    RETURN_IF_FAIL(ctx->CheckCancelled());
    ExternalSorter::Options next_opts;
    next_opts.spill_store = &ctx->spill_store;
    next_opts.memory_budget_bytes = half_budget;
    next_opts.grant = &ctx->grant;
    ASSIGN_OR_RETURN(std::vector<OocSortKey>, next_keys,
                     MakeSorterKeysForGroup(base_cols, groups_[g + 1]));
    next_opts.keys = std::move(next_keys);
    next_opts.force_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
    next_opts.register_consumer_guard = false;
    auto next_sorter = std::make_unique<ExternalSorter>(std::move(next_opts));

    // Once DrainSortedGroupIntoSorter starts consuming cur_sorter, its read
    // cursor cannot be rewound; disarm the restore guard BEFORE draining so a
    // retry cannot silently drop already-consumed leading rows.
    restore_stage0_on_exit = false;
    RETURN_IF_FAIL(DrainSortedGroupIntoSorter(
        *ctx, input_schema_, input_width, base_cols, cur_sorter.get(),
        groups_[g], half_budget, runtime_spilled_, runtime_partitions_,
        runtime_peak_resident_rows_, groups_[g + 1], next_sorter.get()));
    cur_sorter.reset();
    RETURN_IF_FAIL(next_sorter->Finish());
    if (next_sorter->Spilled()) {
      runtime_spilled_->store(true, std::memory_order_relaxed);
    }
    cur_sorter = std::move(next_sorter);
  }

  const SpecGroup& last_group = groups_.back();
  const bool maybe_reordered = groups_.size() > 1 ||
                               !last_group.partition_by.empty() ||
                               !last_group.order_by.empty();
  const bool restore_order =
      (preserve_input_order_ || !spill_capable_plan_) && maybe_reordered;
  if (restore_order) {
    // T4855: the seq column that restores input order is indexed through
    // the uint16 OocSortKey::column_index too; reject the wrap.
    if (base_cols > std::numeric_limits<slot_t>::max()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "sort key column index out of range");
    }
    ExternalSorter::Options restore_opts;
    restore_opts.spill_store = &ctx->spill_store;
    restore_opts.memory_budget_bytes = half_budget;
    restore_opts.grant = &ctx->grant;
    restore_opts.keys = {
        OocSortKey{.column_index = static_cast<slot_t>(base_cols),
                   .ascending = true,
                   .nulls_first = true,
                   .collation = Collation::kNone}};
    restore_opts.force_spill =
        ProcessMemoryBudget::Global().AlwaysSpillEnabled();
    restore_opts.register_consumer_guard = false;
    auto restore_sorter =
        std::make_unique<ExternalSorter>(std::move(restore_opts));

    restore_stage0_on_exit = false;
    RETURN_IF_FAIL(DrainSortedGroupIntoSorter(
        *ctx, input_schema_, input_width, base_cols, cur_sorter.get(),
        last_group, half_budget, runtime_spilled_, runtime_partitions_,
        runtime_peak_resident_rows_, std::nullopt, restore_sorter.get()));
    cur_sorter.reset();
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
  return false;
}

std::string OocWindowSink::Describe() const {
  return "WindowExecutor(outputs=" + std::to_string(outputs_.size()) + ")";
}

void OocWindowSink::Explain(std::ostream& out, int indent) const {
  DumpExplain(out, indent);
}

void OocWindowSink::DumpExplain(std::ostream& out, int indent) const {
  out << std::string(static_cast<size_t>(std::max(0, indent)), ' ')
      << "WindowExecutor(outputs=" << outputs_.size();
  if (Spilled()) {
    out << ", spill=OOC, partitions="
        << runtime_partitions_->load(std::memory_order_relaxed)
        << ", resident-rows="
        << runtime_peak_resident_rows_->load(std::memory_order_relaxed);
  }
  out << ")\n";
}

}  // namespace tinylamb
