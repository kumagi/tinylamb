/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <array>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <numeric>
#include <sstream>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/container_util.hpp"
#include "common/dynamic_flat_filter.hpp"
#include "common/hash.hpp"
#include "common/join_hash.hpp"
#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "executor/detail/ooc/alloc_safe.hpp"
#include "executor/detail/ooc/chunk_codec.hpp"
#include "executor/detail/ooc/recursive_partitioner.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "executor/detail/scan_filter.hpp"
#include "expression/binary_expression.hpp"
#include "expression/bytecode.hpp"
#include "expression/column_value.hpp"
#include "expression/unary_expression.hpp"
#include "transaction/transaction.hpp"
#include "type/collation.hpp"
#include "type/row_block_codec.hpp"

namespace tinylamb {
namespace {

constexpr size_t kGraceWriteBatchRows = 256;
constexpr size_t kGraceWriteBatchBytes = 16ULL << 10;
constexpr size_t kPeakReportStepBytes = size_t{64} << 10;
constexpr uint32_t kMaxGraceDepth = 8;
constexpr char kJoinNegativeIntTag = '\x7f';

Status CheckJoinCancel(const PipelineContext* ctx) noexcept {
  if (ctx != nullptr) {
    return ctx->CheckCancelled();
  }
  return Transaction::CheckThreadStatementTimeout();
}

[[nodiscard]] bool WillAddExceed(size_t cur, size_t add, size_t cap) noexcept {
  return add > cap || cur > cap - add;
}

[[nodiscard]] bool WillAdd2Exceed(size_t cur, size_t a, size_t b,
                                  size_t cap) noexcept {
  return a > cap || b > cap - a || cur > cap - a - b;
}

template <typename Vec>
size_t HashJoinVecGrowthBytes(const Vec& v) noexcept {
  if (v.size() < v.capacity()) {
    return 0;
  }
  const size_t cur = v.capacity();
  return (cur == 0 ? 1 : cur) * sizeof(typename Vec::value_type);
}

std::string FoldAsciiVarChar(std::string_view sv) {
  std::string out(sv);
  for (char& ch : out) {
    auto uch = static_cast<unsigned char>(ch);
    if (uch >= 'A' && uch <= 'Z') {
      ch = static_cast<char>(uch + ('a' - 'A'));
    }
  }
  return out;
}

void ObserveBatchedPeakMemory(size_t current_bytes,
                              size_t* last_reported) noexcept {
  if (current_bytes >= *last_reported + kPeakReportStepBytes) {
    *last_reported = current_bytes;
    ProcessMemoryBudget::Global().RecordOperatorPeakBytes(current_bytes);
  }
}

void FlushBatchedPeakMemory(size_t current_bytes,
                            size_t* last_reported) noexcept {
  if (current_bytes > *last_reported) {
    *last_reported = current_bytes;
    ProcessMemoryBudget::Global().RecordOperatorPeakBytes(current_bytes);
  }
}

uint64_t HashInt64Key(int64_t key) noexcept {
  return MixJoinHash(static_cast<uint64_t>(key));
}

uint64_t HashBytesKey(std::string_view key) noexcept {
  return MixJoinHash(Fnv1a64(key));
}

bool ContainsUnmatchableNaN(const Value& value) {
  if (value.type == ValueType::kDouble) {
    return std::isnan(value.value.double_value);
  }
  if (value.type != ValueType::kArray) {
    return false;
  }
  return std::ranges::any_of(value.ArrayElements(), ContainsUnmatchableNaN);
}

uint64_t BSwap64(uint64_t v) { return __builtin_bswap64(v); }

void AppendJoinComparableVarCharBytes(std::string_view s, std::string* out,
                                      bool force_ci) {
  std::string folded;
  if (force_ci) {
    folded = FoldCaseForCollation(s);
    s = folded;
  }
  out->push_back(static_cast<char>(ValueType::kVarChar));
  if (s.empty()) {
    out->append(9, '\0');
    return;
  }
  for (size_t i = 0;; i += 8) {
    if (9 <= s.size() - i) {
      out->append(s.substr(i, 8));
      out->push_back('\x09');
    } else {
      const size_t tail = s.size() - i;
      out->append(s.substr(i, tail));
      out->append(8 - tail, '\0');
      out->push_back(
          static_cast<char>((s.size() % 8) + (s.size() % 8 == 0 ? 8 : 0)));
      return;
    }
  }
}

[[nodiscard]] bool EvalSimpleIntCompare(int64_t lhs, BinaryOperation op,
                                        int64_t rhs) noexcept {
  switch (op) {
    case BinaryOperation::kEquals:
      return lhs == rhs;
    case BinaryOperation::kNotEquals:
      return lhs != rhs;
    case BinaryOperation::kLessThan:
      return lhs < rhs;
    case BinaryOperation::kLessThanEquals:
      return lhs <= rhs;
    case BinaryOperation::kGreaterThan:
      return lhs > rhs;
    case BinaryOperation::kGreaterThanEquals:
      return lhs >= rhs;
    default:
      return false;
  }
}

void AppendJoinComparableValue(const Value& v, std::string* out,
                               bool force_ci = false) {
  switch (v.type) {
    case ValueType::kInt64: {
      const bool negative = !v.IsUnsigned() && v.value.int_value < 0;
      out->push_back(negative ? kJoinNegativeIntTag
                              : static_cast<char>(ValueType::kInt64));
      const uint64_t be = BSwap64(static_cast<uint64_t>(v.value.int_value));
      std::array<char, 8> buf{};
      std::memcpy(buf.data(), &be, buf.size());
      out->append(buf.data(), buf.size());
      break;
    }
    case ValueType::kDate: {
      out->push_back(static_cast<char>(v.type));
      const uint64_t be = BSwap64(static_cast<uint64_t>(v.value.int_value));
      std::array<char, 8> buf{};
      std::memcpy(buf.data(), &be, buf.size());
      buf[0] ^= static_cast<char>(0x80);
      out->append(buf.data(), buf.size());
      break;
    }
    case ValueType::kVarChar: {
      const std::string_view s(v.value.varchar_value.data(),
                               v.value.varchar_value.size());
      AppendJoinComparableVarCharBytes(
          s, out, (force_ci || v.IsCaseInsensitive()) && !v.IsInterval());
      break;
    }
    case ValueType::kBytes: {
      const std::string_view s(v.value.varchar_value.data(),
                               v.value.varchar_value.size());
      out->push_back(static_cast<char>(8));  // kMemcomparableBytes
      if (s.empty()) {
        out->append(9, '\0');
        break;
      }
      for (size_t i = 0;; i += 8) {
        if (9 <= s.size() - i) {
          out->append(s.substr(i, 8));
          out->push_back('\x09');
        } else {
          const size_t tail = s.size() - i;
          out->append(s.substr(i, tail));
          out->append(8 - tail, '\0');
          out->push_back(
              static_cast<char>((s.size() % 8) + (s.size() % 8 == 0 ? 8 : 0)));
          break;
        }
      }
      break;
    }
    case ValueType::kDouble: {
      out->push_back(static_cast<char>(ValueType::kDouble));
      double d = v.value.double_value;
      if (std::isnan(d)) {
        d = std::numeric_limits<double>::quiet_NaN();
      } else if (d == 0.0) {
        d = 0.0;
      }
      uint64_t bits = 0;
      std::memcpy(&bits, &d, sizeof(bits));
      uint64_t be = BSwap64(bits);
      if (0 <= d) {
        be |= 0x80;
      } else {
        be = ~be;
      }
      std::array<char, 8> buf{};
      std::memcpy(buf.data(), &be, buf.size());
      out->append(buf.data(), buf.size());
      break;
    }
    case ValueType::kArray:
    case ValueType::kStruct:
    case ValueType::kNumeric:
      out->append(v.EncodeMemcomparableFormat());
      break;
    case ValueType::kNull:
      break;
  }
}

struct ExtractedJoinKey {
  bool valid{false};
  bool has_non_safe_null{false};
  uint64_t hash{0};
  int64_t int_key{0};
};

ExtractedJoinKey ExtractJoinKey(
    const Row& row, const std::vector<slot_t>& cols,
    PipelineJoinHashIndex::KeyMode mode, ValueType int_type,
    std::string* byte_out, const std::vector<bool>* null_safe,
    bool any_null_safe, const std::vector<uint8_t>* force_ci_cols = nullptr,
    bool force_all_varchar_ci = false) {
  ExtractedJoinKey res;
  if (mode == PipelineJoinHashIndex::KeyMode::kInt64 && !any_null_safe &&
      cols.size() == 1) {
    const slot_t col = cols[0];
    if (col >= row.Count() || row[col].IsNull()) {
      res.has_non_safe_null = true;
      return res;
    }
    const Value& v = row[col];
    if (v.type == int_type) {
      if (v.IsUnsigned() && v.value.int_value < 0) {
        // UINT64 >= 2^63 shares its raw bits with a negative INT64. In int
        // mode the build side never carries such values (mode selection
        // rejects them), so this probe key cannot match any of them.
        return res;
      }
      res.valid = true;
      res.int_key = v.value.int_value;
      res.hash = HashInt64Key(v.value.int_value);
      return res;
    }
    // In kInt64 mode the build index only holds uniform `int_type` keys and
    // compares by `int_key`; a cross-type probe key cannot match any build row.
    return res;
  }

  byte_out->clear();
  bool saw_non_safe_null = false;
  bool saw_unmatchable_nan = false;
  for (size_t i = 0; i < cols.size(); ++i) {
    const slot_t c = cols[i];
    const Value& v = (c < row.Count()) ? row[c] : Value();
    const bool safe =
        null_safe != nullptr && i < null_safe->size() && (*null_safe)[i];
    if (v.IsNull()) {
      if (!safe) {
        saw_non_safe_null = true;
        continue;
      }
      byte_out->push_back('\0');
      continue;
    }
    if (!safe && ContainsUnmatchableNaN(v)) {
      // Keep scanning so a later non-safe NULL still reaches the
      // null-aware anti-join decision. The NaN makes the key unmatchable,
      // but it must not erase null information from another key component.
      saw_unmatchable_nan = true;
      continue;
    }
    if (saw_non_safe_null) {
      continue;
    }
    if (any_null_safe) {
      byte_out->push_back('\1');
    }
    if (safe && v.type == ValueType::kDouble &&
        std::isnan(v.value.double_value)) {
      byte_out->append(Value(std::numeric_limits<double>::quiet_NaN())
                           .EncodeMemcomparableFormat());
    } else {
      const bool force_ci =
          force_all_varchar_ci ||
          (force_ci_cols != nullptr && i < force_ci_cols->size() &&
           (*force_ci_cols)[i] != 0U);
      AppendJoinComparableValue(v, byte_out, force_ci);
    }
  }
  if (saw_non_safe_null) {
    res.has_non_safe_null = true;
    return res;
  }
  if (saw_unmatchable_nan) {
    return res;
  }
  res.valid = true;
  res.hash = HashBytesKey(*byte_out);
  return res;
}

uint64_t PartitionHashForRow(const Row& row, const std::vector<slot_t>& cols,
                             const std::vector<bool>* null_safe,
                             bool any_null_safe, std::string* scratch,
                             bool* has_non_safe_null = nullptr) {
  const ExtractedJoinKey k =
      ExtractJoinKey(row, cols, PipelineJoinHashIndex::KeyMode::kBytes,
                     ValueType::kNull, scratch, null_safe, any_null_safe,
                     nullptr, /*force_all_varchar_ci=*/true);
  if (has_non_safe_null != nullptr && k.has_non_safe_null) {
    *has_non_safe_null = true;
  }
  return k.valid ? k.hash : 0ULL;
}

Row CombineRows(const Row& left, const Row& right) { return left + right; }

Row MakeNullRow(size_t width) { return Row(std::vector<Value>(width)); }

// Appends (left || right) directly into `out`'s columns without constructing an
// intermediate combined Row on rows after the first (the first row delegates to
// `DataChunk::Append` so inferred layout/unsigned/hetero setup stays
// identical).
void AppendCombinedRow(DataChunk* out, const Row& left, const Row& right,
                       const RowPosition& pos) {
  const size_t left_cols = left.Count();
  const size_t right_cols = right.Count();
  const size_t total_cols = left_cols + right_cols;
  if (out->Empty() || out->ColumnCount() != total_cols) {
    out->Append(CombineRows(left, right), pos);
    return;
  }
  const size_t row_idx = out->Size();
  for (size_t i = 0; i < left_cols; ++i) {
    const Value& v = left[i];
    out->ColumnAt(i).Append(v);
    out->MutableZoneMapAt(i)->Add(v);
  }
  for (size_t i = 0; i < right_cols; ++i) {
    const Value& v = right[i];
    out->ColumnAt(left_cols + i).Append(v);
    out->MutableZoneMapAt(left_cols + i)->Add(v);
  }
  out->CommitBatchAppend(1);
  out->SetPositionAt(row_idx, pos);
}

void AppendNullPaddedRow(DataChunk* out, const Row& present, size_t null_width,
                         bool null_on_left, const RowPosition& pos) {
  const size_t total_cols = present.Count() + null_width;
  if (out->Empty() || out->ColumnCount() != total_cols) {
    const Row nulls = MakeNullRow(null_width);
    if (null_on_left) {
      out->Append(CombineRows(nulls, present), pos);
    } else {
      out->Append(CombineRows(present, nulls), pos);
    }
    return;
  }
  const size_t row_idx = out->Size();
  const Value null_val;
  if (null_on_left) {
    for (size_t i = 0; i < null_width; ++i) {
      out->ColumnAt(i).Append(null_val);
      out->MutableZoneMapAt(i)->Add(null_val);
    }
    for (size_t i = 0; i < present.Count(); ++i) {
      const Value& v = present[i];
      out->ColumnAt(null_width + i).Append(v);
      out->MutableZoneMapAt(null_width + i)->Add(v);
    }
  } else {
    for (size_t i = 0; i < present.Count(); ++i) {
      const Value& v = present[i];
      out->ColumnAt(i).Append(v);
      out->MutableZoneMapAt(i)->Add(v);
    }
    for (size_t i = 0; i < null_width; ++i) {
      out->ColumnAt(present.Count() + i).Append(null_val);
      out->MutableZoneMapAt(present.Count() + i)->Add(null_val);
    }
  }
  out->CommitBatchAppend(1);
  out->SetPositionAt(row_idx, pos);
}

StatusOr<bool> EvalResidual(const OocHashJoinSpec& spec, const Row& left,
                            const Row& right, Row* combined_out = nullptr) {
  if (!spec.residual_predicate) {
    return true;
  }
  Row combined = CombineRows(left, right);
  const Schema& schema = spec.residual_schema.ColumnCount() == combined.Count()
                             ? spec.residual_schema
                             : Schema();
  ASSIGN_OR_RETURN(Value, v,
                   spec.residual_predicate->TryEvaluate(combined, schema));
  const bool pass = relational_detail::Truthy(v);
  if (pass && combined_out != nullptr) {
    *combined_out = std::move(combined);
  }
  return pass;
}

constexpr size_t kSmallBuildThreshold = 64;
constexpr size_t kNestedLoopProbeLimit = 4;
constexpr size_t kAdaptiveParallelProbeLimit = size_t{1} << 15;

bool IsSemiJoinKind(JoinKind kind) noexcept { return kind == JoinKind::kSemi; }
bool IsAntiJoinKind(JoinKind kind) noexcept { return kind == JoinKind::kAnti; }
bool IsNullAwareAntiJoinKind(JoinKind kind) noexcept {
  return kind == JoinKind::kNullAwareAnti;
}

void EmitJoinTuple(const OocHashJoinSpec& spec, const Row& left,
                   const RowPosition& left_pos, const Row& right,
                   DataChunk* out) {
  if (IsSemiJoinKind(spec.kind) || IsAntiJoinKind(spec.kind) ||
      IsNullAwareAntiJoinKind(spec.kind)) {
    out->Append(left, left_pos);
    return;
  }
  AppendCombinedRow(out, left, right, left_pos);
}

void EmitUnmatchedProbeTuple(const OocHashJoinSpec& spec, const Row& probe_row,
                             const RowPosition& probe_pos, DataChunk* out) {
  if (IsSemiJoinKind(spec.kind) || IsAntiJoinKind(spec.kind) ||
      IsNullAwareAntiJoinKind(spec.kind)) {
    out->Append(probe_row, probe_pos);
    return;
  }
  const size_t pad_w = spec.build_left ? spec.left_schema.ColumnCount()
                                       : spec.right_schema.ColumnCount();
  if (spec.build_left) {
    AppendNullPaddedRow(out, probe_row, pad_w, /*null_on_left=*/true,
                        RowPosition());
  } else {
    AppendNullPaddedRow(out, probe_row, pad_w, /*null_on_left=*/false,
                        probe_pos);
  }
}

bool ShouldKeepProbeOnlyUnmatched(JoinKind kind, bool build_left) noexcept {
  if (build_left) {
    return kind == JoinKind::kRightOuter || kind == JoinKind::kFullOuter;
  }
  return kind == JoinKind::kLeftOuter || kind == JoinKind::kFullOuter ||
         kind == JoinKind::kAnti || kind == JoinKind::kNullAwareAnti;
}

bool ShouldKeepBuildOnlyUnmatched(JoinKind kind, bool build_left) noexcept {
  if (build_left) {
    return kind == JoinKind::kLeftOuter || kind == JoinKind::kFullOuter;
  }
  return kind == JoinKind::kRightOuter || kind == JoinKind::kFullOuter;
}

void CaptureSourceDumpSnapshot(const std::weak_ptr<PipelineSource>& weak_src,
                               std::string* snapshot_out) {
  if (snapshot_out == nullptr) {
    return;
  }
  if (const std::shared_ptr<PipelineSource> src = weak_src.lock()) {
    std::ostringstream oss;
    src->DumpExplain(oss, 0);
    *snapshot_out = oss.str();
  }
}

void SnapshotOpsDumpExplain(
    std::vector<OocHashJoinContext::ExplainOperatorRef>* refs) {
  if (refs == nullptr) {
    return;
  }
  for (auto& ref : *refs) {
    if (const auto locked = ref.op.lock()) {
      std::ostringstream oss;
      locked->DumpExplain(oss, 0);
      ref.dump_fallback = oss.str();
    }
  }
}

void RenderOpRefList(
    std::ostream& out, int indent, bool is_dump,
    const std::vector<OocHashJoinContext::ExplainOperatorRef>& ops,
    int* cur_out) {
  int cur = indent;
  for (size_t i = ops.size(); i > 0; --i) {
    const auto& ref = ops[i - 1];
    if (const auto locked = ref.op.lock()) {
      if (is_dump) {
        locked->DumpExplain(out, cur);
      } else {
        locked->Explain(out, cur);
      }
    } else {
      const std::string& fb = is_dump && !ref.dump_fallback.empty()
                                  ? ref.dump_fallback
                                  : ref.explain_fallback;
      if (!fb.empty()) {
        const std::string prefix(static_cast<size_t>(std::max(0, cur)), ' ');
        std::istringstream iss(fb);
        std::string line;
        while (std::getline(iss, line)) {
          out << prefix << line << "\n";
        }
      }
    }
    cur += 2;
  }
  *cur_out = cur;
}

void RenderStreamTree(
    std::ostream& out, int indent, bool is_dump,
    const std::vector<OocHashJoinContext::ExplainOperatorRef>& ops,
    const std::weak_ptr<PipelineSource>& weak_src, const std::string& snapshot,
    const std::shared_ptr<PipelineSource>& direct_src) {
  int cur = indent;
  RenderOpRefList(out, indent, is_dump, ops, &cur);
  std::string text;
  const std::shared_ptr<PipelineSource> src =
      direct_src != nullptr ? direct_src : weak_src.lock();
  if (src != nullptr) {
    std::ostringstream oss;
    if (is_dump) {
      src->DumpExplain(oss, 0);
    } else {
      src->Explain(oss, 0);
    }
    text = oss.str();
  } else {
    text = snapshot;
  }
  if (!text.empty()) {
    const std::string prefix(static_cast<size_t>(std::max(0, cur)), ' ');
    std::istringstream iss(text);
    std::string line;
    while (std::getline(iss, line)) {
      out << prefix << line << "\n";
    }
  }
}

void RenderStreamTree(std::ostream& out, int indent, bool is_dump,
                      const std::vector<std::shared_ptr<PipelineOperator>>& ops,
                      const std::weak_ptr<PipelineSource>& weak_src,
                      const std::string& snapshot,
                      const std::shared_ptr<PipelineSource>& direct_src) {
  int cur = indent;
  for (size_t i = ops.size(); i > 0; --i) {
    if (is_dump) {
      ops[i - 1]->DumpExplain(out, cur);
    } else {
      ops[i - 1]->Explain(out, cur);
    }
    cur += 2;
  }
  std::string text;
  const std::shared_ptr<PipelineSource> src =
      direct_src != nullptr ? direct_src : weak_src.lock();
  if (src != nullptr) {
    std::ostringstream oss;
    if (is_dump) {
      src->DumpExplain(oss, 0);
    } else {
      src->Explain(oss, 0);
    }
    text = oss.str();
  } else {
    text = snapshot;
  }
  if (!text.empty()) {
    const std::string prefix(static_cast<size_t>(std::max(0, cur)), ' ');
    std::istringstream iss(text);
    std::string line;
    while (std::getline(iss, line)) {
      out << prefix << line << "\n";
    }
  }
}

Status MarkBit(std::vector<uint8_t>* bits, uint64_t idx) {
  if (bits == nullptr || bits->empty()) {
    return Status::kSuccess;
  }
  const uint64_t byte = idx >> 3;
  if (byte >= bits->size()) {
    return StatusError(StatusCode::kCorrupt,
                       "spill join probe row exceeds match bitmap");
  }
  (*bits)[static_cast<size_t>(byte)] |= static_cast<uint8_t>(1U << (idx & 7U));
  return Status::kSuccess;
}

[[nodiscard]] bool TestBit(const std::vector<uint8_t>* bits, uint64_t idx) {
  const uint64_t byte = idx >> 3;
  if (bits == nullptr || byte >= bits->size()) {
    return false;
  }
  return ((*bits)[static_cast<size_t>(byte)] &
          static_cast<uint8_t>(1U << (idx & 7U))) != 0;
}

Status StepActiveProbeRow(
    const OocHashJoinSpec& spec, const PipelineJoinHashIndex& index,
    const std::vector<Row>& build_rows,
    const std::vector<RowPosition>& build_positions,
    std::vector<uint8_t>* build_matched, bool chunked_skew_mode,
    uint64_t build_total_rows, std::vector<uint8_t>* probe_matched_bits,
    OocAdaptiveHashProbeSource::ActiveProbeRowState* state, DataChunk* out,
    size_t max_rows) {
  size_t chain_iter = 0;
  while (state->next_entry != PipelineJoinHashIndex::kNil &&
         out->Size() < max_rows) {
    if ((chain_iter++ & 4095U) == 0) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    }
    const size_t bi = index.RowIndex(state->next_entry);
    state->next_entry = index.ChainNext(state->next_entry);
    const Row& brow = build_rows[bi];
    const Row& left_r = spec.build_left ? brow : state->row;
    const Row& right_r = spec.build_left ? state->row : brow;
    Row residual_combined;
    const bool reuse_combined =
        spec.residual_predicate && !IsSemiJoinKind(spec.kind) &&
        !IsAntiJoinKind(spec.kind) && !IsNullAwareAntiJoinKind(spec.kind);
    ASSIGN_OR_RETURN(
        bool, pass,
        EvalResidual(spec, left_r, right_r,
                     reuse_combined ? &residual_combined : nullptr));
    if (!pass) {
      continue;
    }
    state->matched_any = true;
    if (build_matched != nullptr && !build_matched->empty()) {
      (*build_matched)[bi] = 1;
    }
    if (chunked_skew_mode) {
      if (spec.kind == JoinKind::kSemi) {
        if (!TestBit(probe_matched_bits, state->gidx)) {
          RETURN_IF_FAIL(MarkBit(probe_matched_bits, state->gidx));
          EmitJoinTuple(spec, state->row, state->pos, brow, out);
        }
        state->next_entry = PipelineJoinHashIndex::kNil;
        break;
      }
      RETURN_IF_FAIL(MarkBit(probe_matched_bits, state->gidx));
    }
    if (IsAntiJoinKind(spec.kind) || IsNullAwareAntiJoinKind(spec.kind)) {
      state->next_entry = PipelineJoinHashIndex::kNil;
      break;
    }
    if (spec.kind == JoinKind::kSemi) {
      EmitJoinTuple(spec, state->row, state->pos, brow, out);
      state->next_entry = PipelineJoinHashIndex::kNil;
      break;
    }
    const RowPosition emit_pos =
        spec.build_left ? build_positions[bi] : state->pos;
    if (reuse_combined) {
      out->Append(std::move(residual_combined), emit_pos);
    } else {
      AppendCombinedRow(out, left_r, right_r, emit_pos);
    }
  }

  if (state->next_entry != PipelineJoinHashIndex::kNil) {
    return Status::kSuccess;
  }

  if (!chunked_skew_mode && !state->matched_any &&
      ShouldKeepProbeOnlyUnmatched(spec.kind, spec.build_left)) {
    if (spec.kind != JoinKind::kNullAwareAnti || !state->has_non_safe_null ||
        build_total_rows == 0) {
      if (out->Size() >= max_rows) {
        return Status::kSuccess;
      }
      EmitUnmatchedProbeTuple(spec, state->row, state->pos, out);
    }
  }

  state->Reset();
  return Status::kSuccess;
}

bool CanProbeInt64Batch(const OocHashJoinContext& join_ctx,
                        const DataChunk& probe_chunk,
                        const DataChunk& out_chunk,
                        const std::vector<slot_t>& probe_cols) {
  if (!join_ctx.build_chunk.has_value() || join_ctx.build_chunk->Empty() ||
      join_ctx.build_chunk->HasSelection() ||
      join_ctx.key_mode != PipelineJoinHashIndex::KeyMode::kInt64 ||
      join_ctx.any_null_safe || join_ctx.spec.residual_predicate != nullptr) {
    return false;
  }
  const JoinKind kind = join_ctx.spec.kind;
  if (kind != JoinKind::kInner && kind != JoinKind::kSemi) {
    return false;
  }
  if (ShouldKeepBuildOnlyUnmatched(kind, join_ctx.spec.build_left) ||
      ShouldKeepProbeOnlyUnmatched(kind, join_ctx.spec.build_left)) {
    return false;
  }
  if (probe_cols.size() != 1 || probe_cols[0] >= probe_chunk.ColumnCount() ||
      probe_chunk.HasSelection()) {
    return false;
  }
  const ColumnVector& pk_col = probe_chunk.ColumnAt(probe_cols[0]);
  if (pk_col.Type() != join_ctx.int_key_type || pk_col.IsHeterogeneous() ||
      pk_col.IsUnsigned() || pk_col.IntegerData().size() < probe_chunk.Size()) {
    return false;
  }
  for (size_t c = 0; c < probe_chunk.ColumnCount(); ++c) {
    if (probe_chunk.ColumnAt(c).IsHeterogeneous()) {
      return false;
    }
  }
  if (out_chunk.ColumnCount() > 0 && !out_chunk.RebindsOnFirstRow()) {
    if (kind == JoinKind::kSemi) {
      if (out_chunk.ColumnCount() != probe_chunk.ColumnCount()) {
        return false;
      }
      for (size_t c = 0; c < probe_chunk.ColumnCount(); ++c) {
        if (out_chunk.ColumnAt(c).Type() != probe_chunk.ColumnAt(c).Type() ||
            out_chunk.ColumnAt(c).IsUnsigned() !=
                probe_chunk.ColumnAt(c).IsUnsigned()) {
          return false;
        }
      }
    } else {
      const DataChunk& left =
          join_ctx.spec.build_left ? *join_ctx.build_chunk : probe_chunk;
      const DataChunk& right =
          join_ctx.spec.build_left ? probe_chunk : *join_ctx.build_chunk;
      const size_t ln = left.ColumnCount();
      const size_t rn = right.ColumnCount();
      if (out_chunk.ColumnCount() != ln + rn) {
        return false;
      }
      for (size_t c = 0; c < ln; ++c) {
        if (out_chunk.ColumnAt(c).Type() != left.ColumnAt(c).Type() ||
            out_chunk.ColumnAt(c).IsUnsigned() !=
                left.ColumnAt(c).IsUnsigned()) {
          return false;
        }
      }
      for (size_t c = 0; c < rn; ++c) {
        if (out_chunk.ColumnAt(ln + c).Type() != right.ColumnAt(c).Type() ||
            out_chunk.ColumnAt(ln + c).IsUnsigned() !=
                right.ColumnAt(c).IsUnsigned()) {
          return false;
        }
      }
    }
  }
  return true;
}

void ProbeInt64Batch(
    const OocHashJoinSpec& spec, const PipelineJoinHashIndex& index,
    const DataChunk& build_chunk, const DataChunk& probe_chunk,
    slot_t probe_key_col_idx, size_t max_rows, bool check_runtime_filter,
    const RuntimeFilterGroup* runtime_filter, bool count_small_build_rf,
    size_t* probe_row_cursor, size_t* chain_cursor,
    std::vector<uint32_t>* probe_sel, std::vector<uint32_t>* build_sel,
    DataChunk* out, uint64_t* actual_probe_rows_out = nullptr,
    uint64_t* df_probe_rows_out = nullptr,
    uint64_t* df_null_rejected_out = nullptr,
    uint64_t* df_rejected_out = nullptr, uint64_t* join_matches_out = nullptr) {
  if (*probe_row_cursor >= probe_chunk.Size() || out->Size() >= max_rows) {
    return;
  }
  const size_t cap = max_rows - out->Size();
  probe_sel->clear();
  build_sel->clear();
  const size_t reserve_est =
      std::min(cap, probe_chunk.Size() - *probe_row_cursor);
  probe_sel->reserve(reserve_est);
  build_sel->reserve(reserve_est);

  const PipelineJoinHashIndex::Int64Slots slots = index.ViewInt64Slots();
  const ColumnVector& key_col = probe_chunk.ColumnAt(probe_key_col_idx);
  const int64_t* keys = key_col.IntegerData().data();
  const auto& nulls = key_col.NullBitmap();
  const bool has_nulls = !nulls.empty();
  const size_t n = probe_chunk.Size();
  const bool is_semi = (spec.kind == JoinKind::kSemi);

  uint64_t actual_probe = 0;
  uint64_t df_probe = 0;
  uint64_t df_null_rej = 0;
  uint64_t df_rej = 0;

  while (*probe_row_cursor < n && probe_sel->size() < cap) {
    const size_t r = *probe_row_cursor;
    size_t entry = *chain_cursor;
    if (entry == PipelineJoinHashIndex::kNil) {
      ++actual_probe;
      const size_t nw = r >> 6;
      const bool is_null = has_nulls && (nw < nulls.size() &&
                                         ((nulls[nw] >> (r & 63U)) & 1U) != 0U);
      if (check_runtime_filter) {
        ++df_probe;
        if (is_null) {
          ++df_null_rej;
          ++(*probe_row_cursor);
          continue;
        }
        if (runtime_filter->Reject(keys[r])) {
          ++df_rej;
          ++(*probe_row_cursor);
          continue;
        }
      }
      if (is_null) {
        if (count_small_build_rf) {
          ++df_null_rej;
        }
        ++(*probe_row_cursor);
        continue;
      }
      const int64_t k = keys[r];
      const uint64_t h = HashInt64Key(k);
      size_t bucket = static_cast<size_t>(h) & slots.mask;
      while (slots.heads[bucket] != PipelineJoinHashIndex::kNil &&
             slots.keys[bucket] != k) {
        bucket = (bucket + 1) & slots.mask;
      }
      entry = slots.heads[bucket];
      if (entry == PipelineJoinHashIndex::kNil) {
        if (count_small_build_rf) {
          ++df_rej;
        }
        ++(*probe_row_cursor);
        continue;
      }
    }

    if (is_semi) {
      probe_sel->push_back(static_cast<uint32_t>(r));
      build_sel->push_back(static_cast<uint32_t>(index.RowIndex(entry)));
      *chain_cursor = PipelineJoinHashIndex::kNil;
      ++(*probe_row_cursor);
      continue;
    }

    while (entry != PipelineJoinHashIndex::kNil && probe_sel->size() < cap) {
      probe_sel->push_back(static_cast<uint32_t>(r));
      build_sel->push_back(static_cast<uint32_t>(index.RowIndex(entry)));
      entry = index.ChainNext(entry);
    }
    if (entry == PipelineJoinHashIndex::kNil) {
      *chain_cursor = PipelineJoinHashIndex::kNil;
      ++(*probe_row_cursor);
    } else {
      *chain_cursor = entry;
      break;
    }
  }

  const size_t emitted = probe_sel->size();
  if (emitted > 0) {
    if (is_semi) {
      out->AppendGather(probe_chunk, probe_sel->data(), emitted);
    } else if (spec.build_left) {
      out->AppendJoinedGather(build_chunk, build_sel->data(), probe_chunk,
                              probe_sel->data(), emitted,
                              /*position_from_left=*/true);
    } else {
      out->AppendJoinedGather(probe_chunk, probe_sel->data(), build_chunk,
                              build_sel->data(), emitted,
                              /*position_from_left=*/true);
    }
  }

  if (actual_probe_rows_out != nullptr) {
    *actual_probe_rows_out += actual_probe;
  }
  if (df_probe_rows_out != nullptr) {
    *df_probe_rows_out += df_probe;
  }
  if (df_null_rejected_out != nullptr) {
    *df_null_rejected_out += df_null_rej;
  }
  if (df_rejected_out != nullptr) {
    *df_rejected_out += df_rej;
  }
  if (join_matches_out != nullptr) {
    *join_matches_out += emitted;
  }
}

size_t EstimateJoinHashIndexBytes(uint64_t row_count) noexcept {
  if (row_count == 0) {
    return 0;
  }
  size_t slots = 16;
  const uint64_t min_slots = row_count + (row_count / 2) + 8;
  while (slots < min_slots && slots < (size_t{1} << 60)) {
    slots <<= 1;
  }
  return (slots * sizeof(size_t)) + (static_cast<size_t>(row_count) * 32);
}

size_t GraceWriterBufferBytesFor(size_t budget, size_t fanout,
                                 size_t fallback) noexcept {
  if (budget == 0) {
    return fallback;
  }
  // GraceWriterBufferBytesFor's upper bound is `fallback`, which can be
  // smaller than 4096 with a tiny spill I/O buffer; std::clamp requires lo <=
  // hi, so lower the floor to `fallback` there instead of invoking UB.
  const size_t lo = std::min<size_t>(4096, fallback);
  return std::clamp<size_t>(budget / std::max<size_t>(2, fanout * 2), lo,
                            fallback);
}

size_t GraceSerialIoBufferBytesFor(size_t budget, size_t fallback) noexcept {
  if (budget == 0) {
    return fallback;
  }
  size_t io_buf = 0;
  (void)RecursivePartitioner::ComputeFanoutBits(budget, &io_buf);
  return std::min(fallback, io_buf);
}

size_t GraceWriteBatchBytesFor(size_t budget, size_t fanout) noexcept {
  if (budget == 0) {
    return kGraceWriteBatchBytes;
  }
  return std::clamp<size_t>(budget / std::max<size_t>(4, fanout * 4), 1024,
                            kGraceWriteBatchBytes);
}

size_t GraceTotalStagingCapFor(size_t budget) noexcept {
  if (budget == 0) {
    return kGraceWriteBatchBytes * 64;
  }
  return std::max<size_t>(4096, budget / 4);
}

Status FlushGraceBucket(
    size_t bucket, std::vector<std::unique_ptr<SpillSegmentWriter>>& writers,
    std::vector<DataChunk>& chunks, std::vector<size_t>& batch_bytes,
    size_t* total_batch_bytes, QueryMemoryGrant::LocalBatchCache* grant_cache,
    std::string* codec_scratch) {
  if (chunks[bucket].Empty()) {
    return Status::kSuccess;
  }
  RETURN_IF_FAIL(WriteDataChunk(writers[bucket].get(), chunks[bucket],
                                codec_scratch, kGraceWriteBatchBytes));
  chunks[bucket].Reset();
  const size_t flushed = batch_bytes[bucket];
  batch_bytes[bucket] = 0;
  *total_batch_bytes =
      *total_batch_bytes > flushed ? (*total_batch_bytes - flushed) : 0;
  if (grant_cache != nullptr && flushed > 0) {
    grant_cache->Release(flushed);
  }
  return Status::kSuccess;
}

Status AppendToGraceBuckets(
    std::vector<std::unique_ptr<SpillSegmentWriter>>& writers,
    std::vector<DataChunk>& chunks, std::vector<size_t>& batch_bytes,
    std::vector<uint64_t>& row_counts, std::vector<uint64_t>& est_bytes,
    size_t* total_batch_bytes, size_t batch_cap, size_t total_cap,
    QueryMemoryGrant::LocalBatchCache* grant_cache, size_t bucket, Row&& row,
    RowPosition pos, size_t rb, std::string* codec_scratch,
    bool already_resident = false) {
  if (total_cap > 0 && *total_batch_bytes + rb > total_cap) {
    // Drain every non-empty bucket, not just the largest one: when the largest
    // is empty (all buckets empty, i.e. this single row alone exceeds the cap)
    // skipping the flush left the staging cap as a soft limit. Flushing all
    // bounds the staged bytes to at most one oversized row, which the grant
    // check below still accounts for.
    for (size_t i = 0; i < chunks.size(); ++i) {
      if (!chunks[i].Empty()) {
        RETURN_IF_FAIL(FlushGraceBucket(i, writers, chunks, batch_bytes,
                                        total_batch_bytes, grant_cache,
                                        codec_scratch));
      }
    }
  }
  if (grant_cache != nullptr && !grant_cache->Reserve(rb)) {
    for (size_t i = 0; i < chunks.size(); ++i) {
      if (!chunks[i].Empty()) {
        RETURN_IF_FAIL(FlushGraceBucket(i, writers, chunks, batch_bytes,
                                        total_batch_bytes, grant_cache,
                                        codec_scratch));
      }
    }
    // Everything buffered was just flushed; return any unused refill slack back
    // to the shared QueryMemoryGrant so sibling parallel workers or concurrent
    // operators are not starved.
    grant_cache->ReleaseAll();
    if (!grant_cache->Reserve(rb)) {
      // No room to stage this row in memory (e.g., during spill migration,
      // sibling parallel workers holding grant bytes, or a single row larger
      // than remaining grant). Encode and write it directly without staging so
      // zero extra bytes remain resident.
      (void)already_resident;
      DataChunk single;
      single.Append(std::move(row), pos);
      RETURN_IF_FAIL(WriteDataChunk(writers[bucket].get(), single,
                                    codec_scratch, kGraceWriteBatchBytes));
      ++row_counts[bucket];
      est_bytes[bucket] += rb;
      return Status::kSuccess;
    }
  }
  chunks[bucket].Append(std::move(row), pos);
  batch_bytes[bucket] += rb;
  *total_batch_bytes += rb;
  ++row_counts[bucket];
  est_bytes[bucket] += rb;
  if (chunks[bucket].Size() >= kGraceWriteBatchRows ||
      batch_bytes[bucket] >= batch_cap) {
    RETURN_IF_FAIL(FlushGraceBucket(bucket, writers, chunks, batch_bytes,
                                    total_batch_bytes, grant_cache,
                                    codec_scratch));
  }
  return Status::kSuccess;
}

}  // namespace

size_t PipelineJoinHashIndex::AllocatedBytes() const {
  return (slots_.capacity() * sizeof(size_t)) +
         (slot_int_keys_.capacity() * sizeof(int64_t)) +
         (slot_byte_keys_.capacity() * sizeof(std::pair<size_t, size_t>)) +
         (entries_.capacity() * sizeof(Entry)) + arena_.capacity();
}

void PipelineJoinHashIndex::Init(KeyMode mode, size_t expected_entries) {
  mode_ = mode;
  entries_.clear();
  arena_.clear();
  size_t slots = 16;
  while (slots * 7 < expected_entries * 10) {
    slots <<= 1;
  }
  slots_.assign(slots, kNil);
  if (mode_ == KeyMode::kInt64) {
    slot_int_keys_.assign(slots, 0);
    slot_byte_keys_.clear();
    slot_byte_keys_.shrink_to_fit();
  } else {
    slot_int_keys_.clear();
    slot_int_keys_.shrink_to_fit();
    slot_byte_keys_.assign(slots, {0, 0});
  }
  mask_ = slots - 1;
  occupied_slots_ = 0;
  entries_.reserve(expected_entries);
}

uint64_t PipelineJoinHashIndex::HashInt64(int64_t key) {
  return HashInt64Key(key);
}

uint64_t PipelineJoinHashIndex::HashBytes(std::string_view key) {
  return HashBytesKey(key);
}

void PipelineJoinHashIndex::StoreSlotKey(size_t slot, int64_t int_key,
                                         std::string_view byte_key) {
  if (mode_ == KeyMode::kInt64) {
    slot_int_keys_[slot] = int_key;
    return;
  }
  const size_t off = arena_.size();
  arena_.append(byte_key);
  slot_byte_keys_[slot] = {off, byte_key.size()};
}

bool PipelineJoinHashIndex::SlotKeyEquals(size_t slot, int64_t int_key,
                                          std::string_view byte_key) const {
  if (mode_ == KeyMode::kInt64) {
    return slot_int_keys_[slot] == int_key;
  }
  const auto& span = slot_byte_keys_[slot];
  return std::string_view(arena_.data() + span.first, span.second) == byte_key;
}

void PipelineJoinHashIndex::Insert(uint64_t hash, int64_t int_key,
                                   std::string_view byte_key,
                                   size_t row_index) {
  if (occupied_slots_ * 10 >= slots_.size() * 7) {
    Grow();
  }
  size_t idx = hash & mask_;
  for (;;) {
    const size_t head = slots_[idx];
    if (head == kNil) {
      StoreSlotKey(idx, int_key, byte_key);
      ++occupied_slots_;
      slots_[idx] = entries_.size();
      entries_.push_back(Entry{.row = row_index, .next = kNil});
      return;
    }
    if (SlotKeyEquals(idx, int_key, byte_key)) {
      entries_.push_back(Entry{.row = row_index, .next = slots_[idx]});
      slots_[idx] = entries_.size() - 1;
      return;
    }
    idx = (idx + 1) & mask_;
  }
}

size_t PipelineJoinHashIndex::Find(uint64_t hash, int64_t int_key,
                                   std::string_view byte_key) const {
  size_t idx = hash & mask_;
#if defined(__GNUC__) || defined(__clang__)
  __builtin_prefetch(&slots_[(idx + 2) & mask_], 0, 1);
#endif
  for (;;) {
    const size_t head = slots_[idx];
    if (head == kNil) [[likely]] {
      return kNil;
    }
    if (SlotKeyEquals(idx, int_key, byte_key)) [[likely]] {
      return head;
    }
    idx = (idx + 1) & mask_;
  }
}

size_t PipelineJoinHashIndex::ChainNext(size_t entry) const {
  return entries_[entry].next;
}

size_t PipelineJoinHashIndex::RowIndex(size_t entry) const {
  return entries_[entry].row;
}

PipelineJoinHashIndex::Int64Slots PipelineJoinHashIndex::ViewInt64Slots()
    const {
  return {.heads = slots_.data(), .keys = slot_int_keys_.data(), .mask = mask_};
}

void PipelineJoinHashIndex::PrefetchInt64(uint64_t hash) const {
#if defined(__GNUC__) || defined(__clang__)
  const size_t slot = hash & mask_;
  __builtin_prefetch(&slots_[slot], 0, 1);
  __builtin_prefetch(&slot_int_keys_[slot], 0, 1);
#else
  (void)hash;
#endif
}

void PipelineJoinHashIndex::Grow() {
  const size_t new_count = slots_.size() * 2;
  const size_t new_mask = new_count - 1;
  std::vector<size_t> new_slots(new_count, kNil);
  std::vector<int64_t> new_int_keys;
  decltype(slot_byte_keys_) new_byte_keys;
  if (mode_ == KeyMode::kInt64) {
    new_int_keys.resize(new_count);
  } else {
    new_byte_keys.resize(new_count);
  }
  for (size_t old = 0; old <= mask_; ++old) {
    if (slots_[old] == kNil) {
      continue;
    }
    const uint64_t hash = mode_ == KeyMode::kInt64
                              ? HashInt64Key(slot_int_keys_[old])
                              : HashBytesKey(std::string_view(
                                    arena_.data() + slot_byte_keys_[old].first,
                                    slot_byte_keys_[old].second));
    size_t idx = hash & new_mask;
    while (new_slots[idx] != kNil) {
      idx = (idx + 1) & new_mask;
    }
    if (mode_ == KeyMode::kInt64) {
      new_int_keys[idx] = slot_int_keys_[old];
    } else {
      new_byte_keys[idx] = slot_byte_keys_[old];
    }
    new_slots[idx] = slots_[old];
  }
  slots_ = std::move(new_slots);
  slot_int_keys_ = std::move(new_int_keys);
  slot_byte_keys_ = std::move(new_byte_keys);
  mask_ = new_mask;
}

void OocHashJoinContext::SetBuildOpsExplain(
    const std::vector<std::shared_ptr<PipelineOperator>>& ops) {
  build_ops_explain.clear();
  build_ops_explain.reserve(ops.size());
  for (const auto& op : ops) {
    ExplainOperatorRef ref;
    ref.op = op;
    if (op != nullptr) {
      std::ostringstream oss;
      op->Explain(oss, 0);
      ref.explain_fallback = oss.str();
    }
    build_ops_explain.push_back(std::move(ref));
  }
}

void OocHashJoinContext::SetProbeOpsExplain(
    const std::vector<std::shared_ptr<PipelineOperator>>& ops) {
  probe_ops_explain.clear();
  probe_ops_explain.reserve(ops.size());
  for (const auto& op : ops) {
    ExplainOperatorRef ref;
    ref.op = op;
    if (op != nullptr) {
      std::ostringstream oss;
      op->Explain(oss, 0);
      ref.explain_fallback = oss.str();
    }
    probe_ops_explain.push_back(std::move(ref));
  }
}

void OocHashJoinContext::ReleaseResidentMemory() noexcept {
  // swap with empty containers releases capacity without an allocation:
  // shrink_to_fit() may allocate and is not noexcept.
  build_chunk.reset();
  std::vector<Row>().swap(build_rows);
  std::vector<RowPosition>().swap(build_positions);
  std::vector<uint8_t>().swap(build_matched);
  hash_index = PipelineJoinHashIndex();
  hybrid_p0_resident = false;
  resident_grant_cache.reset();
  resident_guard.reset();
  semi_probe_domain.reset();
  std::vector<uint8_t>().swap(semi_kept_ordinals);
  semi_domain_grant_cache.reset();
  semi_domain_guard.reset();
}

OocHashJoinContext::~OocHashJoinContext() {
  reduced_probe_store.reset();
  semi_probe_domain.reset();
  semi_kept_ordinals.clear();
  // Empty the member up front so the context holds no stale segment ids once
  // destruction finishes. DropSegmentIfAlive is noexcept and this destructor
  // has no separate cleanup path; the swap is only a cheap way to clear the
  // member (shrink_to_fit() could allocate), not an exception-safety scheme.
  std::vector<OocBuildSpillBucket> buckets;
  buckets.swap(build_buckets);
  for (const OocBuildSpillBucket& b : buckets) {
    for (const SpillSegmentId seg : b.segment_ids) {
      SpillStore::DropSegmentIfAlive(spill_store, spill_store_alive, seg);
    }
  }
  ReleaseResidentMemory();
}

// --- OocSemiProbeIntakeSink ---

OocSemiProbeIntakeSink::OocSemiProbeIntakeSink(
    std::shared_ptr<OocHashJoinContext> join_ctx, std::string label)
    : join_ctx_(std::move(join_ctx)), label_(std::move(label)) {}

OocSemiProbeIntakeSink::~OocSemiProbeIntakeSink() {
  grant_cache_.reset();
  consumer_guard_.reset();
}

Status OocSemiProbeIntakeSink::Init(PipelineContext* ctx,
                                    size_t /*worker_count*/) {
  join_ctx_->spill_store = &ctx->spill_store;
  join_ctx_->spill_store_alive = ctx->spill_store.LifetimeToken();
  join_ctx_->any_null_safe = std::ranges::any_of(
      join_ctx_->spec.key_null_safe, [](bool safe) { return safe; });
  consumer_guard_.emplace(&ctx->grant);
  budget_bytes_ = ctx->OperatorBudgetBytes();
  max_domain_keys_ =
      join_ctx_->spec.semi_reduction_max_domain_keys.value_or(size_t{1} << 20);
  const size_t refill =
      budget_bytes_ > 0
          ? std::min<size_t>(
                QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes,
                std::max<size_t>(16384, budget_bytes_ / 4))
          : QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes;
  grant_cache_.emplace(&ctx->grant, refill);

  if (join_ctx_->semi_probe_rescan) {
    join_ctx_->reduced_probe_store.reset();
  } else {
    SpillableStore::Options store_opts;
    store_opts.spill_store = &ctx->spill_store;
    store_opts.memory_budget_bytes =
        budget_bytes_ > 0 ? std::max<size_t>(budget_bytes_ / 2, 16384) : 0;
    store_opts.grant = &ctx->grant;
    store_opts.force_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
    join_ctx_->reduced_probe_store =
        std::make_unique<SpillableStore>(store_opts);
  }

  join_ctx_->semi_domain_grant_cache.reset();
  join_ctx_->semi_domain_guard.reset();
  domain_ = std::make_unique<PipelineJoinHashIndex>();
  domain_->Init(PipelineJoinHashIndex::KeyMode::kBytes, 0);
  domain_bytes_ = 0;
  domain_keys_ = 0;
  domain_capped_ = false;
  return Status::kSuccess;
}

Status OocSemiProbeIntakeSink::Consume(PipelineContext* ctx,
                                       size_t /*worker_id*/,
                                       const DataChunk& input) {
  if (input.Empty()) {
    return Status::kSuccess;
  }
  if (join_ctx_->reduced_probe_store != nullptr) {
    RETURN_IF_FAIL(join_ctx_->reduced_probe_store->AppendChunk(input));
  }
  if (domain_capped_ || domain_ == nullptr) {
    return Status::kSuccess;
  }
  const OocHashJoinSpec& spec = join_ctx_->spec;
  const std::vector<slot_t>& probe_cols =
      spec.build_left ? spec.right_cols : spec.left_cols;
  const std::vector<bool>* ns =
      join_ctx_->any_null_safe ? &spec.key_null_safe : nullptr;

  for (size_t r = 0; r < input.Size(); ++r) {
    if ((r & 4095U) == 0) {
      RETURN_IF_FAIL(CheckJoinCancel(ctx));
    }
    const Row row = input.RowAt(r);
    // Over-approximate VARCHAR keys via case folding so an uncollated build key
    // matching a CI probe key still hits semi_probe_domain.
    const ExtractedJoinKey k = ExtractJoinKey(
        row, probe_cols, PipelineJoinHashIndex::KeyMode::kBytes,
        ValueType::kInt64, &key_scratch_, ns, join_ctx_->any_null_safe, nullptr,
        /*force_all_varchar_ci=*/true);
    if (!k.valid) {
      continue;
    }
    if (domain_->Find(k.hash, 0, key_scratch_) != PipelineJoinHashIndex::kNil) {
      continue;
    }
    const size_t est = key_scratch_.size() + 48;
    const size_t domain_cap_bytes =
        budget_bytes_ > 0 ? std::max<size_t>(budget_bytes_ / 2, 32768)
                          : std::numeric_limits<size_t>::max();
    if (domain_keys_ >= max_domain_keys_ ||
        WillAddExceed(domain_bytes_, est, domain_cap_bytes) ||
        (grant_cache_.has_value() && !grant_cache_->Reserve(est))) {
      domain_capped_ = true;
      domain_.reset();
      domain_bytes_ = 0;
      if (grant_cache_.has_value()) {
        grant_cache_->ReleaseAll();
      }
      break;
    }
    domain_->Insert(k.hash, 0, key_scratch_, domain_keys_);
    ++domain_keys_;
    domain_bytes_ += est;
    ObserveBatchedPeakMemory(domain_bytes_, &last_reported_peak_bytes_);
  }
  return Status::kSuccess;
}

Status OocSemiProbeIntakeSink::OnSpillRequested(PipelineContext* /*ctx*/) {
  if (join_ctx_ != nullptr && join_ctx_->reduced_probe_store != nullptr) {
    RETURN_IF_FAIL(join_ctx_->reduced_probe_store->ForceSpill());
  }
  if (!domain_capped_ && domain_ != nullptr) {
    domain_capped_ = true;
    domain_.reset();
    domain_bytes_ = 0;
  }
  if (grant_cache_.has_value()) {
    grant_cache_->ReleaseAll();
  }
  return Status::kSuccess;
}

StatusOr<std::shared_ptr<PipelineSource>> OocSemiProbeIntakeSink::Finalize(
    PipelineContext* /*ctx*/) {
  FlushBatchedPeakMemory(domain_bytes_, &last_reported_peak_bytes_);
  CaptureSourceDumpSnapshot(join_ctx_->probe_source_weak,
                            &join_ctx_->probe_explain_snapshot);
  SnapshotOpsDumpExplain(&join_ctx_->probe_ops_explain);
  if (join_ctx_->reduced_probe_store != nullptr) {
    RETURN_IF_FAIL(join_ctx_->reduced_probe_store->Seal());
    RETURN_IF_FAIL(join_ctx_->reduced_probe_store->ResetCursor());
  }

  if (domain_capped_) {
    join_ctx_->semi_probe_domain.reset();
    join_ctx_->semi_kept_ordinals.clear();
    join_ctx_->semi_reduction_probe_keys = 0;
    join_ctx_->semi_reduction_description = "fallback=domain_cap";
    join_ctx_->semi_domain_grant_cache.reset();
    join_ctx_->semi_domain_guard.reset();
  } else {
    join_ctx_->semi_probe_domain = std::move(domain_);
    join_ctx_->semi_kept_ordinals.assign(domain_keys_, 0);
    join_ctx_->semi_reduction_probe_keys = domain_keys_;
    join_ctx_->semi_reduction_description =
        domain_keys_ == 0 ? "empty_probe_domain" : "probe_key_domain";
    if (domain_bytes_ > 0) {
      join_ctx_->semi_domain_grant_cache = std::move(grant_cache_);
      join_ctx_->semi_domain_guard = std::move(consumer_guard_);
    } else {
      join_ctx_->semi_domain_grant_cache.reset();
      join_ctx_->semi_domain_guard.reset();
    }
  }
  join_ctx_->semi_intake_completed = true;
  grant_cache_.reset();
  consumer_guard_.reset();
  return std::make_shared<ChunkVectorSource>(std::vector<DataChunk>{},
                                             "SemiProbeIntakeDone");
}

// --- OocHashBuildSink ---

OocHashBuildSink::OocHashBuildSink(std::shared_ptr<OocHashJoinContext> join_ctx,
                                   std::string label)
    : join_ctx_(std::move(join_ctx)), label_(std::move(label)) {}

OocHashBuildSink::~OocHashBuildSink() {
  for (WorkerState& ws : workers_) {
    for (auto& w : ws.bucket_writers) {
      if (w != nullptr) {
        w->Abort();  // NOLINT(bugprone-unused-return-value): best-effort
                     // rollback preserves the primary error.
      }
    }
    ws.bucket_writers.clear();
    ws.bucket_chunks.clear();
    if (ws.grant_cache != nullptr) {
      ws.grant_cache->ReleaseAll();
    }
  }
  workers_.clear();
  for (auto& w : bucket_writers_) {
    if (w != nullptr) {
      w->Abort();  // NOLINT(bugprone-unused-return-value): best-effort rollback
                   // preserves the primary error.
    }
  }
  bucket_writers_.clear();
  bucket_chunks_.clear();
  if (spill_grant_cache_ != nullptr) {
    spill_grant_cache_->ReleaseAll();
    spill_grant_cache_.reset();
  }
  if (join_ctx_ != nullptr && !join_ctx_->finalized) {
    join_ctx_->ReleaseResidentMemory();
  }
  consumer_guard_.reset();
}

Status OocHashBuildSink::Init(PipelineContext* ctx, size_t worker_count) {
  join_ctx_->spill_store = &ctx->spill_store;
  join_ctx_->spill_store_alive = ctx->spill_store.LifetimeToken();
  join_ctx_->any_null_safe = std::ranges::any_of(
      join_ctx_->spec.key_null_safe, [](bool safe) { return safe; });
  consumer_guard_.emplace(&ctx->grant);
  budget_bytes_ = join_ctx_->planned_budget_bytes > 0
                      ? join_ctx_->planned_budget_bytes
                      : ctx->OperatorBudgetBytes();
  const size_t refill =
      budget_bytes_ > 0
          ? std::min<size_t>(
                QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes,
                std::max<size_t>(16384, budget_bytes_ / 4))
          : QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes;
  join_ctx_->resident_grant_cache =
      std::make_unique<QueryMemoryGrant::LocalBatchCache>(&ctx->grant, refill);

  worker_count_ = std::max<size_t>(1, worker_count);
  const bool parallel_workers =
      worker_count_ > 1 && !join_ctx_->semi_intake_completed;
  const size_t per_worker_budget =
      parallel_workers
          ? std::max<size_t>(size_t{16} << 10, budget_bytes_ / worker_count_)
          : budget_bytes_;
  // Size root fanout from the sink grant budget, and scale parallel I/O buffers
  // down so `worker_count_ * fanout` concurrent buffers fit inside half of
  // `budget_bytes_`.
  size_t base_io_buf = 0;
  join_ctx_->root_fanout_bits =
      RecursivePartitioner::ComputeFanoutBits(budget_bytes_, &base_io_buf);
  const size_t fanout = size_t{1} << join_ctx_->root_fanout_bits;
  join_ctx_->serial_io_buf_bytes = base_io_buf;
  join_ctx_->io_buf_bytes =
      (parallel_workers && budget_bytes_ > 0)
          ? std::max<size_t>(
                2048, std::min(base_io_buf,
                               (budget_bytes_ / 2) / (worker_count_ * fanout)))
          : base_io_buf;
  workers_.clear();
  combined_ = false;
  hybrid_p0_active_ = false;
  hybrid_p0_budget_bytes_ = 0;
  spill_grant_cache_.reset();
  if (parallel_workers) {
    const size_t w_refill =
        per_worker_budget > 0
            ? std::min<size_t>(
                  {QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes,
                   per_worker_budget,
                   std::max<size_t>(4096, per_worker_budget / 4)})
            : QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes;
    workers_.resize(worker_count_);
    for (WorkerState& w : workers_) {
      w.budget_bytes = per_worker_budget;
      w.refill_bytes = w_refill;
      w.initialized = false;
    }
    if (join_ctx_->resident_grant_cache != nullptr) {
      join_ctx_->resident_grant_cache->FlushUnusedCache();
    }
    return Status::kSuccess;
  }
  worker_count_ = 1;
  semi_seen_capped_ = false;
  return Status::kSuccess;
}

void OocHashBuildSink::EnsureWorkerInitialized(PipelineContext* ctx,
                                               WorkerState* w) {
  if (w->initialized) {
    return;
  }
  w->initialized = true;
  const std::vector<slot_t>& build_cols = join_ctx_->spec.build_left
                                              ? join_ctx_->spec.left_cols
                                              : join_ctx_->spec.right_cols;
  w->build_key_ci.assign(build_cols.size(), 0);
  if (ctx != nullptr) {
    w->grant_cache = std::make_unique<QueryMemoryGrant::LocalBatchCache>(
        &ctx->grant, w->refill_bytes);
  }
}

Status OocHashBuildSink::SpillHybridPartitionZero(PipelineContext* ctx) {
  if (!hybrid_p0_active_) {
    return Status::kSuccess;
  }
  hybrid_p0_active_ = false;
  if (join_ctx_->build_rows.empty()) {
    mem_bytes_ = 0;
    if (join_ctx_->resident_grant_cache != nullptr) {
      join_ctx_->resident_grant_cache->ReleaseAll();
    }
    return Status::kSuccess;
  }
  const size_t fanout = bucket_writers_.size();
  const size_t active_budget =
      join_ctx_->planned_budget_bytes > 0
          ? join_ctx_->planned_budget_bytes
          : (ctx != nullptr ? ctx->OperatorBudgetBytes() : budget_bytes_);
  const size_t batch_cap = GraceWriteBatchBytesFor(active_budget, fanout);
  const size_t total_cap = GraceTotalStagingCapFor(active_budget);
  if (join_ctx_->resident_grant_cache != nullptr) {
    join_ctx_->resident_grant_cache->ReleaseAll();
  }
  for (size_t i = 0; i < join_ctx_->build_rows.size(); ++i) {
    if ((i & 4095U) == 0) {
      RETURN_IF_FAIL(CheckJoinCancel(ctx));
    }
    Row& row = join_ctx_->build_rows[i];
    const RowPosition pos = join_ctx_->build_positions[i];
    const size_t rb = EstimateRowMemoryBytes(row) + sizeof(RowPosition);
    join_ctx_->total_build_bytes += rb;
    RETURN_IF_FAIL(AppendToGraceBuckets(
        bucket_writers_, bucket_chunks_, bucket_batch_bytes_,
        bucket_row_counts_, bucket_est_bytes_, &bucket_total_batch_bytes_,
        batch_cap, total_cap, spill_grant_cache_.get(), /*bucket=*/0,
        std::move(row), pos, rb, &codec_scratch_, true));
  }
  std::vector<Row>().swap(join_ctx_->build_rows);
  std::vector<RowPosition>().swap(join_ctx_->build_positions);
  mem_bytes_ = 0;
  return Status::kSuccess;
}

Status OocHashBuildSink::TransitionToSpill(PipelineContext* ctx,
                                           bool allow_hybrid_p0) {
  if (spilled_) {
    if (!allow_hybrid_p0 && hybrid_p0_active_) {
      RETURN_IF_FAIL(SpillHybridPartitionZero(ctx));
    }
    return Status::kSuccess;
  }
  const size_t fanout = size_t{1} << join_ctx_->root_fanout_bits;
  const size_t active_budget =
      join_ctx_->planned_budget_bytes > 0
          ? join_ctx_->planned_budget_bytes
          : (ctx != nullptr ? ctx->OperatorBudgetBytes() : budget_bytes_);
  const size_t wbuf = GraceWriterBufferBytesFor(
      active_budget, fanout,
      GraceSerialIoBufferBytesFor(active_budget,
                                  join_ctx_->serial_io_buf_bytes));
  const size_t batch_cap = GraceWriteBatchBytesFor(active_budget, fanout);
  const size_t total_cap = GraceTotalStagingCapFor(active_budget);
  std::vector<std::unique_ptr<SpillSegmentWriter>> writers(fanout);
  std::vector<DataChunk> chunks(fanout);
  std::vector<size_t> batch_bytes(fanout);
  std::vector<uint64_t> row_counts(fanout), estimated_bytes(fanout);
  size_t total_batch_bytes = 0;
  auto staging =
      std::make_unique<QueryMemoryGrant::LocalBatchCache>(&ctx->grant, wbuf);
  for (auto& writer : writers) {
    writer = std::make_unique<SpillSegmentWriter>(&ctx->spill_store, wbuf);
  }

  const std::vector<slot_t>& build_cols = join_ctx_->spec.build_left
                                              ? join_ctx_->spec.left_cols
                                              : join_ctx_->spec.right_cols;
  const std::vector<bool>* ns =
      join_ctx_->any_null_safe ? &join_ctx_->spec.key_null_safe : nullptr;

  // Hybrid Hash Join (`OOC-08`): keep partition 0 resident in RAM up to half
  // the operator budget when not in always-spill or reclaim mode.
  const bool try_hybrid_p0 =
      allow_hybrid_p0 && !ProcessMemoryBudget::Global().AlwaysSpillEnabled() &&
      !join_ctx_->semi_intake_completed &&
      join_ctx_->spec.kind != JoinKind::kNullAwareAnti &&
      active_budget >= (size_t{256} << 10) &&
      (ctx == nullptr || !ctx->grant.SpillRequested());
  const size_t p0_budget = try_hybrid_p0 ? (active_budget / 2) : 0;
  bool keep_p0 = try_hybrid_p0;
  std::vector<size_t> p0_indices;
  size_t p0_mem_bytes = 0;
  size_t spilled_build_bytes = 0;
  std::unique_ptr<QueryMemoryGrant::LocalBatchCache> p0_grant;
  if (keep_p0 && ctx != nullptr) {
    const size_t refill =
        std::min<size_t>(QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes,
                         std::max<size_t>(65536, active_budget / 4));
    p0_grant = std::make_unique<QueryMemoryGrant::LocalBatchCache>(&ctx->grant,
                                                                   refill);
  }

  for (size_t i = 0; i < join_ctx_->build_rows.size(); ++i) {
    if ((i & 4095U) == 0) {
      RETURN_IF_FAIL(CheckJoinCancel(ctx));
    }
    const Row& row = join_ctx_->build_rows[i];
    const RowPosition& pos = join_ctx_->build_positions[i];
    const uint64_t h = PartitionHashForRow(
        row, build_cols, ns, join_ctx_->any_null_safe, &key_scratch_);
    const uint32_t bucket = RecursivePartitioner::RadixBucket(
        h, /*depth=*/0, join_ctx_->root_fanout_bits);
    const size_t rb = EstimateRowMemoryBytes(row) + sizeof(RowPosition);
    if (bucket == 0 && keep_p0) {
      const size_t next_p0_idx =
          EstimateJoinHashIndexBytes(p0_indices.size() + 1);
      if (!WillAdd2Exceed(p0_mem_bytes, rb, next_p0_idx, p0_budget) &&
          (p0_grant == nullptr || p0_grant->Reserve(rb))) {
        p0_indices.push_back(i);
        p0_mem_bytes += rb;
        continue;
      }
      // Partition 0 exceeded hybrid cap: flush buffered p0 rows to bucket 0.
      keep_p0 = false;
      if (p0_grant != nullptr) {
        p0_grant->ReleaseAll();
        p0_grant.reset();
      }
      size_t flush_iter = 0;
      for (const size_t pi : p0_indices) {
        if ((flush_iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(CheckJoinCancel(ctx));
        }
        const Row& prow = join_ctx_->build_rows[pi];
        const size_t prb = EstimateRowMemoryBytes(prow) + sizeof(RowPosition);
        RETURN_IF_FAIL(AppendToGraceBuckets(
            writers, chunks, batch_bytes, row_counts, estimated_bytes,
            &total_batch_bytes, batch_cap, total_cap, staging.get(), 0,
            Row(prow), join_ctx_->build_positions[pi], prb, &codec_scratch_,
            true));
        spilled_build_bytes += prb;
      }
      p0_indices.clear();
      p0_mem_bytes = 0;
    }
    RETURN_IF_FAIL(AppendToGraceBuckets(
        writers, chunks, batch_bytes, row_counts, estimated_bytes,
        &total_batch_bytes, batch_cap, total_cap, staging.get(), bucket,
        Row(row), pos, rb, &codec_scratch_, true));
    spilled_build_bytes += rb;
  }

  bucket_writers_ = std::move(writers);
  bucket_chunks_ = std::move(chunks);
  bucket_batch_bytes_ = std::move(batch_bytes);
  bucket_row_counts_ = std::move(row_counts);
  bucket_est_bytes_ = std::move(estimated_bytes);
  bucket_total_batch_bytes_ = total_batch_bytes;
  spill_grant_cache_ = std::move(staging);
  join_ctx_->total_build_bytes += spilled_build_bytes;
  if (keep_p0) {
    std::vector<Row> p0_rows;
    std::vector<RowPosition> p0_positions;
    p0_rows.reserve(p0_indices.size());
    p0_positions.reserve(p0_indices.size());
    size_t copy_iter = 0;
    for (const size_t pi : p0_indices) {
      if ((copy_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(CheckJoinCancel(ctx));
      }
      p0_rows.push_back(std::move(join_ctx_->build_rows[pi]));
      p0_positions.push_back(join_ctx_->build_positions[pi]);
    }
    join_ctx_->build_rows = std::move(p0_rows);
    join_ctx_->build_positions = std::move(p0_positions);
    if (join_ctx_->resident_grant_cache != nullptr) {
      join_ctx_->resident_grant_cache->ReleaseAll();
      if (p0_grant != nullptr) {
        *join_ctx_->resident_grant_cache = std::move(*p0_grant);
      }
    }
    mem_bytes_ = p0_mem_bytes;
    hybrid_p0_active_ = true;
    hybrid_p0_budget_bytes_ = p0_budget;
  } else {
    std::vector<Row>().swap(join_ctx_->build_rows);
    std::vector<RowPosition>().swap(join_ctx_->build_positions);
    mem_bytes_ = 0;
    hybrid_p0_active_ = false;
    hybrid_p0_budget_bytes_ = 0;
    if (join_ctx_->resident_grant_cache != nullptr) {
      join_ctx_->resident_grant_cache->ReleaseAll();
    }
  }
  spilled_ = true;
  return Status::kSuccess;
}

Status OocHashBuildSink::TransitionWorkerToSpill(PipelineContext* ctx,
                                                 WorkerState* w) {
  if (w->spilled) {
    return Status::kSuccess;
  }
  const size_t fanout = size_t{1} << join_ctx_->root_fanout_bits;
  const size_t active_budget = w->budget_bytes;
  const size_t wbuf =
      GraceWriterBufferBytesFor(active_budget, fanout, join_ctx_->io_buf_bytes);
  const size_t batch_cap = GraceWriteBatchBytesFor(active_budget, fanout);
  const size_t total_cap = GraceTotalStagingCapFor(active_budget);
  std::vector<std::unique_ptr<SpillSegmentWriter>> writers(fanout);
  std::vector<DataChunk> chunks(fanout);
  std::vector<size_t> batch_bytes(fanout);
  std::vector<uint64_t> row_counts(fanout), estimated_bytes(fanout);
  size_t total_batch_bytes = 0;
  QueryMemoryGrant::LocalBatchCache staging(&ctx->grant, wbuf);
  for (auto& writer : writers) {
    writer = std::make_unique<SpillSegmentWriter>(&ctx->spill_store, wbuf);
  }

  const std::vector<slot_t>& build_cols = join_ctx_->spec.build_left
                                              ? join_ctx_->spec.left_cols
                                              : join_ctx_->spec.right_cols;
  const std::vector<bool>* ns =
      join_ctx_->any_null_safe ? &join_ctx_->spec.key_null_safe : nullptr;

  for (size_t i = 0; i < w->build_rows.size(); ++i) {
    if ((i & 4095U) == 0) {
      RETURN_IF_FAIL(CheckJoinCancel(ctx));
    }
    const Row& row = w->build_rows[i];
    const RowPosition& pos = w->build_positions[i];
    const uint64_t h = PartitionHashForRow(
        row, build_cols, ns, join_ctx_->any_null_safe, &w->key_scratch);
    const uint32_t bucket = RecursivePartitioner::RadixBucket(
        h, /*depth=*/0, join_ctx_->root_fanout_bits);
    const size_t rb = EstimateRowMemoryBytes(row) + sizeof(RowPosition);
    RETURN_IF_FAIL(AppendToGraceBuckets(
        writers, chunks, batch_bytes, row_counts, estimated_bytes,
        &total_batch_bytes, batch_cap, total_cap, &staging, bucket, Row(row),
        pos, rb, &w->codec_scratch, true));
  }

  w->bucket_writers = std::move(writers);
  w->bucket_chunks = std::move(chunks);
  w->bucket_batch_bytes = std::move(batch_bytes);
  w->bucket_row_counts = std::move(row_counts);
  w->bucket_est_bytes = std::move(estimated_bytes);
  w->bucket_total_batch_bytes = total_batch_bytes;
  std::vector<Row>().swap(w->build_rows);
  std::vector<RowPosition>().swap(w->build_positions);
  if (w->grant_cache != nullptr) {
    w->grant_cache->ReleaseAll();
    *w->grant_cache = std::move(staging);
  }
  w->total_build_bytes += w->mem_bytes;
  w->mem_bytes = 0;
  w->spilled = true;
  return Status::kSuccess;
}

Status OocHashBuildSink::ConsumeWorker(PipelineContext* ctx, WorkerState* w,
                                       const DataChunk& input) {
  if (input.Empty()) {
    return Status::kSuccess;
  }
  EnsureWorkerInitialized(ctx, w);
  const std::vector<slot_t>& build_cols = join_ctx_->spec.build_left
                                              ? join_ctx_->spec.left_cols
                                              : join_ctx_->spec.right_cols;
  const std::vector<bool>* ns =
      join_ctx_->any_null_safe ? &join_ctx_->spec.key_null_safe : nullptr;
  const bool always_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
  if (!w->spilled && always_spill) {
    RETURN_IF_FAIL(TransitionWorkerToSpill(ctx, w));
  }

  for (size_t r = 0; r < input.Size(); ++r) {
    if ((w->build_total_rows & 4095U) == 0) {
      RETURN_IF_FAIL(CheckJoinCancel(ctx));
    }
    Row row = input.RowAt(r);
    const RowPosition pos = input.PositionAt(r);
    ++w->build_total_rows;
    for (size_t i = 0; i < build_cols.size(); ++i) {
      const slot_t c = build_cols[i];
      if (c < row.Count() && !row[c].IsNull() && row[c].IsCaseInsensitive()) {
        w->build_key_ci[i] = 1;
      }
    }

    if (!join_ctx_->any_null_safe && !w->build_has_null_key) {
      for (const slot_t c : build_cols) {
        if (c >= row.Count() || row[c].IsNull()) {
          w->build_has_null_key = true;
          break;
        }
      }
    }

    const size_t rb = EstimateRowMemoryBytes(row) + sizeof(RowPosition);
    const size_t fanout = w->bucket_writers.empty()
                              ? (size_t{1} << join_ctx_->root_fanout_bits)
                              : w->bucket_writers.size();
    const size_t active_budget = w->budget_bytes;
    const size_t batch_cap = GraceWriteBatchBytesFor(active_budget, fanout);
    const size_t total_cap = GraceTotalStagingCapFor(active_budget);
    auto spill_one_row = [&](Row&& srow) -> Status {
      const uint64_t h = PartitionHashForRow(
          srow, build_cols, ns, join_ctx_->any_null_safe, &w->key_scratch);
      const uint32_t bucket = RecursivePartitioner::RadixBucket(
          h, /*depth=*/0, join_ctx_->root_fanout_bits);
      w->total_build_bytes += rb;
      return AppendToGraceBuckets(w->bucket_writers, w->bucket_chunks,
                                  w->bucket_batch_bytes, w->bucket_row_counts,
                                  w->bucket_est_bytes,
                                  &w->bucket_total_batch_bytes, batch_cap,
                                  total_cap, w->grant_cache.get(), bucket,
                                  std::move(srow), pos, rb, &w->codec_scratch);
    };
    if (w->spilled) {
      RETURN_IF_FAIL(spill_one_row(std::move(row)));
      continue;
    }

    const size_t next_index_bytes =
        EstimateJoinHashIndexBytes(w->build_rows.size() + 1);
    if ((w->budget_bytes > 0 &&
         WillAdd2Exceed(w->mem_bytes, rb, next_index_bytes, w->budget_bytes)) ||
        (w->grant_cache != nullptr && !w->grant_cache->Reserve(rb))) {
      RETURN_IF_FAIL(TransitionWorkerToSpill(ctx, w));
      RETURN_IF_FAIL(spill_one_row(std::move(row)));
      continue;
    }

    w->build_rows.push_back(std::move(row));
    w->build_positions.push_back(pos);
    w->mem_bytes += rb;
    ObserveBatchedPeakMemory(w->mem_bytes + next_index_bytes,
                             &w->last_reported_peak_bytes);
  }
  return Status::kSuccess;
}

Status OocHashBuildSink::OnSpillRequested(PipelineContext* ctx) {
  if (!workers_.empty()) {
    for (size_t wi = 0; wi < workers_.size(); ++wi) {
      RETURN_IF_FAIL(OnSpillRequested(ctx, wi));
    }
    if (join_ctx_->resident_grant_cache != nullptr) {
      join_ctx_->resident_grant_cache->FlushUnusedCache();
    }
    return Status::kSuccess;
  }
  if (!spilled_) {
    if (!join_ctx_->build_rows.empty()) {
      RETURN_IF_FAIL(TransitionToSpill(ctx, /*allow_hybrid_p0=*/false));
    }
  } else if (hybrid_p0_active_) {
    RETURN_IF_FAIL(SpillHybridPartitionZero(ctx));
  }
  if (spilled_ && !bucket_writers_.empty()) {
    for (size_t b = 0; b < bucket_writers_.size(); ++b) {
      RETURN_IF_FAIL(
          FlushGraceBucket(b, bucket_writers_, bucket_chunks_,
                           bucket_batch_bytes_, &bucket_total_batch_bytes_,
                           spill_grant_cache_.get(), &codec_scratch_));
    }
    if (spill_grant_cache_ != nullptr) {
      spill_grant_cache_->FlushUnusedCache();
    }
  }
  if (join_ctx_->resident_grant_cache != nullptr) {
    join_ctx_->resident_grant_cache->FlushUnusedCache();
  }
  return Status::kSuccess;
}

Status OocHashBuildSink::OnSpillRequested(PipelineContext* ctx,
                                          size_t worker_id) {
  if (workers_.empty()) {
    return OnSpillRequested(ctx);
  }
  if (worker_id >= workers_.size()) {
    return Status::kSuccess;
  }
  WorkerState& w = workers_[worker_id];
  if (!w.initialized) {
    return Status::kSuccess;
  }
  if (!w.spilled && !w.build_rows.empty()) {
    RETURN_IF_FAIL(TransitionWorkerToSpill(ctx, &w));
  }
  if (w.spilled && !w.bucket_writers.empty()) {
    for (size_t b = 0; b < w.bucket_writers.size(); ++b) {
      RETURN_IF_FAIL(FlushGraceBucket(
          b, w.bucket_writers, w.bucket_chunks, w.bucket_batch_bytes,
          &w.bucket_total_batch_bytes, w.grant_cache.get(), &w.codec_scratch));
    }
  }
  if (w.grant_cache != nullptr) {
    w.grant_cache->FlushUnusedCache();
  }
  return Status::kSuccess;
}

Status OocHashBuildSink::Combine(PipelineContext* ctx) {
  if (combined_) {
    return Status::kSuccess;
  }
  combined_ = true;
  if (!workers_.empty()) {
    return MergeWorkersIntoContext(ctx);
  }
  return Status::kSuccess;
}

Status OocHashBuildSink::MergeWorkersIntoContext(PipelineContext* ctx) {
  for (WorkerState& w : workers_) {
    FlushBatchedPeakMemory(
        w.mem_bytes + EstimateJoinHashIndexBytes(w.build_rows.size()),
        &w.last_reported_peak_bytes);
  }
  const std::vector<slot_t>& build_cols = join_ctx_->spec.build_left
                                              ? join_ctx_->spec.left_cols
                                              : join_ctx_->spec.right_cols;
  if (join_ctx_->build_key_ci.size() != build_cols.size()) {
    join_ctx_->build_key_ci.assign(build_cols.size(), 0);
  }
  bool any_spilled = false;
  size_t total_in_mem_rows = 0;
  size_t total_in_mem_bytes = 0;
  std::vector<size_t> active_workers;
  active_workers.reserve(workers_.size());
  for (size_t wi = 0; wi < workers_.size(); ++wi) {
    const WorkerState& w = workers_[wi];
    join_ctx_->build_total_rows += w.build_total_rows;
    join_ctx_->build_has_null_key |= w.build_has_null_key;
    for (size_t i = 0; i < build_cols.size() && i < w.build_key_ci.size();
         ++i) {
      join_ctx_->build_key_ci[i] |= w.build_key_ci[i];
    }
    any_spilled |= w.spilled;
    total_in_mem_rows += w.build_rows.size();
    total_in_mem_bytes += w.mem_bytes;
    if (w.spilled || !w.build_rows.empty()) {
      active_workers.push_back(wi);
    }
  }

  if (active_workers.empty()) {
    for (WorkerState& w : workers_) {
      if (w.grant_cache != nullptr) {
        w.grant_cache->ReleaseAll();
        w.grant_cache.reset();
      }
      w.mem_bytes = 0;
    }
    mem_bytes_ = 0;
    workers_.clear();
    return Status::kSuccess;
  }

  const size_t est_index_bytes = EstimateJoinHashIndexBytes(total_in_mem_rows);
  const bool need_spill =
      any_spilled ||
      (budget_bytes_ > 0 &&
       WillAddExceed(total_in_mem_bytes, est_index_bytes, budget_bytes_));

  if (!need_spill) {
    if (active_workers.size() == 1) {
      WorkerState& only = workers_[active_workers[0]];
      if (only.grant_cache != nullptr) {
        join_ctx_->resident_grant_cache = std::move(only.grant_cache);
      }
      mem_bytes_ = only.mem_bytes;
      only.mem_bytes = 0;
      join_ctx_->build_rows = std::move(only.build_rows);
      join_ctx_->build_positions = std::move(only.build_positions);
      workers_.clear();
      return Status::kSuccess;
    }

    mem_bytes_ = total_in_mem_bytes;
    const size_t w0_idx = active_workers[0];
    size_t remaining_to_reserve = mem_bytes_;
    if (join_ctx_->resident_grant_cache != nullptr &&
        workers_[w0_idx].grant_cache != nullptr) {
      // Adopt worker 0's already-charged cache so its resident bytes stay
      // continuously reserved, then reserve remaining workers' bytes before
      // releasing their caches (`OOC-04`).
      join_ctx_->resident_grant_cache->ReleaseAll();
      join_ctx_->resident_grant_cache = std::move(workers_[w0_idx].grant_cache);
      remaining_to_reserve = mem_bytes_ >= workers_[w0_idx].mem_bytes
                                 ? (mem_bytes_ - workers_[w0_idx].mem_bytes)
                                 : 0;
    }
    bool reserved_ok =
        (join_ctx_->resident_grant_cache == nullptr ||
         remaining_to_reserve == 0 ||
         join_ctx_->resident_grant_cache->Reserve(remaining_to_reserve));
    for (WorkerState& w : workers_) {
      if (w.grant_cache != nullptr) {
        w.grant_cache->ReleaseAll();
        w.grant_cache.reset();
      }
      w.mem_bytes = 0;
    }
    if (!reserved_ok && join_ctx_->resident_grant_cache != nullptr &&
        remaining_to_reserve > 0) {
      reserved_ok =
          join_ctx_->resident_grant_cache->Reserve(remaining_to_reserve);
    }
    if (!reserved_ok) {
      RETURN_IF_FAIL(RunAllocSafe(
          [&]() {
            ReserveGeometric(join_ctx_->build_rows, total_in_mem_rows);
            ReserveGeometric(join_ctx_->build_positions, total_in_mem_rows);
          },
          "hash build merge spill allocation failed",
          StatusCode::kMemoryLimitExceeded,
          "hash build merge buffer is too large"));
      for (const size_t wi : active_workers) {
        WorkerState& w = workers_[wi];
        for (size_t i = 0; i < w.build_rows.size(); ++i) {
          join_ctx_->build_rows.push_back(std::move(w.build_rows[i]));
          join_ctx_->build_positions.push_back(w.build_positions[i]);
        }
        std::vector<Row>().swap(w.build_rows);
        std::vector<RowPosition>().swap(w.build_positions);
      }
      workers_.clear();
      return TransitionToSpill(ctx);
    }

    if (total_in_mem_rows >= 4096 && active_workers.size() >= 2) {
      // Parallel disjoint-slice row transfer (`PIPE-03`).
      std::vector<size_t> offsets(active_workers.size(), 0);
      size_t cursor = 0;
      for (size_t ai = 0; ai < active_workers.size(); ++ai) {
        offsets[ai] = cursor;
        cursor += workers_[active_workers[ai]].build_rows.size();
      }
      RETURN_IF_FAIL(RunAllocSafe(
          [&]() {
            join_ctx_->build_rows.resize(total_in_mem_rows);
            join_ctx_->build_positions.resize(total_in_mem_rows);
          },
          "hash build merge allocation failed",
          StatusCode::kMemoryLimitExceeded,
          "hash build merge buffer is too large"));
      const int64_t transfer_deadline_ns =
          Transaction::ThreadStatementDeadlineNs();
      Status transfer_err = Status::kSuccess;
      std::mutex transfer_mu;
      const Status par_st =
          RunParallelTasks(active_workers.size(), [&](size_t ai) {
            Transaction::ScopedThreadStatementDeadline deadline_guard(
                transfer_deadline_ns);
            WorkerState& w = workers_[active_workers[ai]];
            const size_t base = offsets[ai];
            const size_t n = w.build_rows.size();
            for (size_t i = 0; i < n; ++i) {
              if ((i & 4095U) == 0) {
                if (const Status ts = CheckJoinCancel(ctx);
                    ts != Status::kSuccess) {
                  std::scoped_lock lock(transfer_mu);
                  if (transfer_err == Status::kSuccess) {
                    transfer_err = ts;
                  }
                  return;
                }
              }
              join_ctx_->build_rows[base + i] = std::move(w.build_rows[i]);
              join_ctx_->build_positions[base + i] = w.build_positions[i];
            }
            std::vector<Row>().swap(w.build_rows);
            std::vector<RowPosition>().swap(w.build_positions);
          });
      RETURN_IF_FAIL(par_st);
      RETURN_IF_FAIL(transfer_err);
    } else {
      RETURN_IF_FAIL(RunAllocSafe(
          [&]() {
            ReserveGeometric(join_ctx_->build_rows, total_in_mem_rows);
            ReserveGeometric(join_ctx_->build_positions, total_in_mem_rows);
          },
          "hash build merge reservation failed",
          StatusCode::kMemoryLimitExceeded,
          "hash build merge buffer is too large"));
      size_t merge_iter = 0;
      for (const size_t wi : active_workers) {
        WorkerState& w = workers_[wi];
        for (size_t i = 0; i < w.build_rows.size(); ++i) {
          if ((merge_iter++ & 4095U) == 0) {
            RETURN_IF_FAIL(CheckJoinCancel(ctx));
          }
          join_ctx_->build_rows.push_back(std::move(w.build_rows[i]));
          join_ctx_->build_positions.push_back(w.build_positions[i]);
        }
        std::vector<Row>().swap(w.build_rows);
        std::vector<RowPosition>().swap(w.build_positions);
      }
    }
    workers_.clear();
    return Status::kSuccess;
  }

  // Spill any worker that stayed in memory and finish all worker spill writers
  // in parallel (`PIPE-03`), then collect per-bucket segment IDs directly
  // without any 16 KiB serial segment re-copy (`OOC-08`).
  const size_t fanout = size_t{1} << join_ctx_->root_fanout_bits;
  std::vector<std::vector<OocBuildSpillBucket>> worker_buckets(workers_.size());
  struct WorkerSegmentsGuard {
    SpillStore* store{nullptr};
    std::vector<std::vector<OocBuildSpillBucket>>* buckets{nullptr};
    WorkerSegmentsGuard(
        SpillStore& spill_store,
        std::vector<std::vector<OocBuildSpillBucket>>& worker_buckets)
        : store(&spill_store), buckets(&worker_buckets) {}
    WorkerSegmentsGuard(const WorkerSegmentsGuard&) = delete;
    WorkerSegmentsGuard& operator=(const WorkerSegmentsGuard&) = delete;
    WorkerSegmentsGuard(WorkerSegmentsGuard&&) = delete;
    WorkerSegmentsGuard& operator=(WorkerSegmentsGuard&&) = delete;
    ~WorkerSegmentsGuard() {
      if (store == nullptr || buckets == nullptr) {
        return;
      }
      for (auto& wb : *buckets) {
        for (OocBuildSpillBucket& b : wb) {
          for (const SpillSegmentId seg : b.segment_ids) {
            if (seg != kInvalidSpillSegmentId) {
              store->DropSegment(seg);
            }
          }
          b.segment_ids.clear();
        }
      }
    }
  } guard(ctx->spill_store, worker_buckets);

  const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
  std::vector<Status> flush_statuses(active_workers.size(), Status::kSuccess);
  auto flush_one_worker = [&](size_t ai) {
    Transaction::ScopedThreadStatementDeadline deadline_guard(deadline_ns);
    OocQueryScope ooc_scope(&ctx->ooc_metrics);
    const size_t wi = active_workers[ai];
    WorkerState& w = workers_[wi];
    Status st = Status::kSuccess;
    if (!w.spilled && !w.build_rows.empty()) {
      st = TransitionWorkerToSpill(ctx, &w);
    }
    worker_buckets[wi].resize(fanout);
    if (st.ok() && w.spilled) {
      for (size_t b = 0; b < fanout; ++b) {
        if ((b & 4095U) == 0) {
          st = CheckJoinCancel(ctx);
          if (!st.ok()) {
            break;
          }
        }
        st = FlushGraceBucket(b, w.bucket_writers, w.bucket_chunks,
                              w.bucket_batch_bytes, &w.bucket_total_batch_bytes,
                              w.grant_cache.get(), &w.codec_scratch);
        if (!st.ok()) {
          break;
        }
        if (w.bucket_row_counts[b] > 0) {
          auto seg_or = w.bucket_writers[b]->Finish(false);
          if (!seg_or.HasValue()) {
            st = seg_or.GetStatus();
            break;
          }
          OocBuildSpillBucket bucket;
          bucket.segment_ids.push_back(seg_or.Value());
          bucket.row_count = w.bucket_row_counts[b];
          bucket.estimated_bytes = w.bucket_est_bytes[b];
          worker_buckets[wi][b] = std::move(bucket);
        } else {
          w.bucket_writers[b]->Abort();
        }
      }
      w.bucket_writers.clear();
      w.bucket_chunks.clear();
    }
    if (w.grant_cache != nullptr) {
      w.grant_cache->ReleaseAll();
      w.grant_cache.reset();
    }
    flush_statuses[ai] = st;
  };
  if (active_workers.size() >= 2) {
    RETURN_IF_FAIL(RunParallelTasks(active_workers.size(), flush_one_worker));
  } else if (active_workers.size() == 1) {
    flush_one_worker(0);
  }
  for (const Status& st : flush_statuses) {
    RETURN_IF_FAIL(st);
  }
  for (const size_t wi : active_workers) {
    join_ctx_->total_build_bytes += workers_[wi].total_build_bytes;
  }
  workers_.clear();

  join_ctx_->build_buckets.assign(fanout, OocBuildSpillBucket{});
  for (size_t b = 0; b < fanout; ++b) {
    OocBuildSpillBucket& dst = join_ctx_->build_buckets[b];
    for (const size_t wi : active_workers) {
      OocBuildSpillBucket& wb = worker_buckets[wi][b];
      if (wb.row_count == 0 || wb.segment_ids.empty()) {
        continue;
      }
      for (const SpillSegmentId seg : wb.segment_ids) {
        if (seg != kInvalidSpillSegmentId) {
          dst.segment_ids.push_back(seg);
        }
      }
      dst.row_count += wb.row_count;
      dst.estimated_bytes += wb.estimated_bytes;
      wb.segment_ids.clear();
    }
  }

  spilled_ = true;
  return Status::kSuccess;
}

Status OocHashBuildSink::Consume(PipelineContext* ctx, size_t worker_id,
                                 const DataChunk& input) {
  if (!workers_.empty()) {
    if (worker_id >= workers_.size()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "hash build worker_id out of range");
    }
    return ConsumeWorker(ctx, &workers_[worker_id], input);
  }
  if (input.Empty()) {
    return Status::kSuccess;
  }
  const std::vector<slot_t>& build_cols = join_ctx_->spec.build_left
                                              ? join_ctx_->spec.left_cols
                                              : join_ctx_->spec.right_cols;
  const std::vector<bool>* ns =
      join_ctx_->any_null_safe ? &join_ctx_->spec.key_null_safe : nullptr;
  if (join_ctx_->build_key_ci.size() != build_cols.size()) {
    join_ctx_->build_key_ci.assign(build_cols.size(), 0);
  }
  const bool always_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
  if (!spilled_ && always_spill) {
    RETURN_IF_FAIL(TransitionToSpill(ctx));
  }

  for (size_t r = 0; r < input.Size(); ++r) {
    if ((join_ctx_->build_total_rows & 4095U) == 0) {
      RETURN_IF_FAIL(CheckJoinCancel(ctx));
    }
    Row row = input.RowAt(r);
    const RowPosition pos = input.PositionAt(r);
    ++join_ctx_->build_total_rows;
    for (size_t i = 0; i < build_cols.size(); ++i) {
      const slot_t c = build_cols[i];
      if (c < row.Count() && !row[c].IsNull() && row[c].IsCaseInsensitive()) {
        join_ctx_->build_key_ci[i] = 1;
      }
    }

    // Detect non-safe NULL build keys for NullAwareAnti (NOT IN) short-circuit.
    if (!join_ctx_->any_null_safe && !join_ctx_->build_has_null_key) {
      for (const slot_t c : build_cols) {
        if (c >= row.Count() || row[c].IsNull()) {
          join_ctx_->build_has_null_key = true;
          break;
        }
      }
    }

    if (join_ctx_->semi_intake_completed) {
      ++join_ctx_->semi_build_rows;
      bool dedup_exact = !join_ctx_->semi_probe_domain;
      if (join_ctx_->semi_probe_domain != nullptr) {
        const ExtractedJoinKey domain_sk = ExtractJoinKey(
            row, build_cols, PipelineJoinHashIndex::KeyMode::kBytes,
            ValueType::kInt64, &key_scratch_, ns, join_ctx_->any_null_safe,
            nullptr,
            /*force_all_varchar_ci=*/true);
        if (!domain_sk.valid) {
          continue;
        }
        const size_t entry =
            join_ctx_->semi_probe_domain->Find(domain_sk.hash, 0, key_scratch_);
        if (entry == PipelineJoinHashIndex::kNil) {
          continue;
        }
        // The folded domain is a conservative membership filter. A single
        // ordinal can cover multiple distinct binary strings ("a" and "A").
        dedup_exact = std::ranges::any_of(build_cols, [&](slot_t c) {
          return c < row.Count() && row[c].type == ValueType::kVarChar;
        });
        if (!dedup_exact) {
          const size_t ordinal = join_ctx_->semi_probe_domain->RowIndex(entry);
          if (join_ctx_->semi_kept_ordinals[ordinal] != 0U) {
            ++join_ctx_->semi_duplicate_keys_pruned;
            continue;
          }
          join_ctx_->semi_kept_ordinals[ordinal] = 1;
        }
      }
      if (dedup_exact && !semi_seen_capped_) {
        if (!semi_seen_keys_) {
          semi_seen_keys_ = std::make_unique<PipelineJoinHashIndex>();
          semi_seen_keys_->Init(PipelineJoinHashIndex::KeyMode::kBytes, 0);
        }
        const ExtractedJoinKey sk = ExtractJoinKey(
            row, build_cols, PipelineJoinHashIndex::KeyMode::kBytes,
            ValueType::kInt64, &key_scratch_, ns, join_ctx_->any_null_safe);
        if (!sk.valid) {
          continue;
        }
        if (semi_seen_keys_->Find(sk.hash, 0, key_scratch_) !=
            PipelineJoinHashIndex::kNil) {
          ++join_ctx_->semi_duplicate_keys_pruned;
          continue;
        }
        const size_t est = key_scratch_.size() + 48;
        const size_t cap = std::max<size_t>(budget_bytes_ / 2, 32768);
        if ((budget_bytes_ > 0 && WillAddExceed(semi_seen_bytes_, est, cap)) ||
            (join_ctx_->resident_grant_cache != nullptr &&
             !join_ctx_->resident_grant_cache->Reserve(est))) {
          if (join_ctx_->resident_grant_cache != nullptr &&
              semi_seen_bytes_ > 0) {
            join_ctx_->resident_grant_cache->Release(semi_seen_bytes_);
          }
          semi_seen_capped_ = true;
          semi_seen_keys_.reset();
          semi_seen_bytes_ = 0;
        } else {
          // Membership set. No caller reads the index payload.
          semi_seen_keys_->Insert(sk.hash, 0, key_scratch_, 0);
          semi_seen_bytes_ += est;
        }
      }
      ++join_ctx_->semi_build_rows_kept;
    }

    const size_t rb = EstimateRowMemoryBytes(row) + sizeof(RowPosition);
    const size_t fanout = bucket_writers_.empty()
                              ? (size_t{1} << join_ctx_->root_fanout_bits)
                              : bucket_writers_.size();
    const size_t active_budget =
        join_ctx_->planned_budget_bytes > 0
            ? join_ctx_->planned_budget_bytes
            : (ctx != nullptr ? ctx->OperatorBudgetBytes() : budget_bytes_);
    const size_t batch_cap = GraceWriteBatchBytesFor(active_budget, fanout);
    const size_t total_cap = GraceTotalStagingCapFor(active_budget);
    auto spill_one_row = [&](Row&& srow) -> Status {
      const uint64_t h = PartitionHashForRow(
          srow, build_cols, ns, join_ctx_->any_null_safe, &key_scratch_);
      const uint32_t bucket = RecursivePartitioner::RadixBucket(
          h, /*depth=*/0, join_ctx_->root_fanout_bits);
      if (bucket == 0 && hybrid_p0_active_) {
        const size_t next_p0_idx =
            EstimateJoinHashIndexBytes(join_ctx_->build_rows.size() + 1);
        if (!WillAdd2Exceed(mem_bytes_, rb, next_p0_idx,
                            hybrid_p0_budget_bytes_) &&
            (join_ctx_->resident_grant_cache == nullptr ||
             join_ctx_->resident_grant_cache->Reserve(rb))) {
          join_ctx_->build_rows.push_back(std::move(srow));
          join_ctx_->build_positions.push_back(pos);
          mem_bytes_ += rb;
          ObserveBatchedPeakMemory(mem_bytes_ + next_p0_idx,
                                   &last_reported_peak_bytes_);
          return Status::kSuccess;
        }
        RETURN_IF_FAIL(SpillHybridPartitionZero(ctx));
      }
      join_ctx_->total_build_bytes += rb;
      return AppendToGraceBuckets(
          bucket_writers_, bucket_chunks_, bucket_batch_bytes_,
          bucket_row_counts_, bucket_est_bytes_, &bucket_total_batch_bytes_,
          batch_cap, total_cap, spill_grant_cache_.get(), bucket,
          std::move(srow), pos, rb, &codec_scratch_);
    };
    if (spilled_) {
      RETURN_IF_FAIL(spill_one_row(std::move(row)));
      continue;
    }

    const size_t next_index_bytes =
        EstimateJoinHashIndexBytes(join_ctx_->build_rows.size() + 1);
    if ((budget_bytes_ > 0 &&
         WillAdd2Exceed(mem_bytes_, rb, next_index_bytes, budget_bytes_)) ||
        (join_ctx_->resident_grant_cache != nullptr &&
         !join_ctx_->resident_grant_cache->Reserve(rb))) {
      RETURN_IF_FAIL(TransitionToSpill(ctx));
      RETURN_IF_FAIL(spill_one_row(std::move(row)));
      continue;
    }

    join_ctx_->build_rows.push_back(std::move(row));
    join_ctx_->build_positions.push_back(pos);
    mem_bytes_ += rb;
    ObserveBatchedPeakMemory(mem_bytes_ + next_index_bytes,
                             &last_reported_peak_bytes_);
  }
  return Status::kSuccess;
}

StatusOr<std::shared_ptr<PipelineSource>> OocHashBuildSink::Finalize(
    PipelineContext* ctx) {
  FlushBatchedPeakMemory(
      mem_bytes_ + EstimateJoinHashIndexBytes(join_ctx_->build_rows.size()),
      &last_reported_peak_bytes_);
  if (!workers_.empty()) {
    RETURN_IF_FAIL(MergeWorkersIntoContext(ctx));
  }
  const OocHashJoinSpec& spec = join_ctx_->spec;
  const std::vector<slot_t>& build_cols =
      spec.build_left ? spec.left_cols : spec.right_cols;
  const std::vector<bool>* ns =
      join_ctx_->any_null_safe ? &spec.key_null_safe : nullptr;

  CaptureSourceDumpSnapshot(join_ctx_->build_source_weak,
                            &join_ctx_->build_explain_snapshot);
  SnapshotOpsDumpExplain(&join_ctx_->build_ops_explain);
  if (join_ctx_->semi_intake_completed) {
    join_ctx_->semi_probe_domain.reset();
    join_ctx_->semi_kept_ordinals.clear();
    join_ctx_->semi_domain_grant_cache.reset();
    join_ctx_->semi_domain_guard.reset();
    if (join_ctx_->resident_grant_cache != nullptr && semi_seen_bytes_ > 0) {
      join_ctx_->resident_grant_cache->Release(semi_seen_bytes_);
      semi_seen_bytes_ = 0;
    }
    semi_seen_keys_.reset();
    join_ctx_->semi_reduction_active = true;
  }

  if (!spilled_ && join_ctx_->resident_grant_cache != nullptr) {
    const size_t est_index_bytes =
        EstimateJoinHashIndexBytes(join_ctx_->build_rows.size());
    if (!join_ctx_->resident_grant_cache->Reserve(est_index_bytes)) {
      RETURN_IF_FAIL(TransitionToSpill(ctx));
    }
  }

  if (spilled_) {
    // Hybrid Hash Join (`OOC-08`): if partition 0 stayed resident, index it in
    // memory when its hash index also fits inside hybrid_p0_budget_bytes_ and
    // the query grant; otherwise spill partition 0 cleanly to bucket 0.
    bool keep_hybrid_p0 = false;
    if (hybrid_p0_active_) {
      if (join_ctx_->build_rows.empty()) {
        // Partition 0 has 0 build rows: no disk bucket needed for partition 0,
        // and no resident memory needed either.
        hybrid_p0_active_ = false;
        if (join_ctx_->resident_grant_cache != nullptr) {
          join_ctx_->resident_grant_cache->ReleaseAll();
        }
      } else {
        const size_t est_p0_idx =
            EstimateJoinHashIndexBytes(join_ctx_->build_rows.size());
        const bool fits_p0 =
            !WillAddExceed(mem_bytes_, est_p0_idx, hybrid_p0_budget_bytes_) &&
            (join_ctx_->resident_grant_cache == nullptr ||
             join_ctx_->resident_grant_cache->Reserve(est_p0_idx));
        if (fits_p0) {
          keep_hybrid_p0 = true;
        } else {
          RETURN_IF_FAIL(SpillHybridPartitionZero(ctx));
        }
      }
    }
    if (!bucket_writers_.empty()) {
      const size_t fanout = bucket_writers_.size();
      join_ctx_->build_buckets.resize(fanout);
      for (size_t b = 0; b < fanout; ++b) {
        RETURN_IF_FAIL(
            FlushGraceBucket(b, bucket_writers_, bucket_chunks_,
                             bucket_batch_bytes_, &bucket_total_batch_bytes_,
                             spill_grant_cache_.get(), &codec_scratch_));
        if (bucket_row_counts_[b] > 0) {
          ASSIGN_OR_RETURN(SpillSegmentId, seg,
                           bucket_writers_[b]->Finish(false));
          OocBuildSpillBucket bucket;
          bucket.segment_ids.push_back(seg);
          bucket.row_count = bucket_row_counts_[b];
          bucket.estimated_bytes = bucket_est_bytes_[b];
          join_ctx_->build_buckets[b] = std::move(bucket);
        } else {
          bucket_writers_[b]->Abort();
        }
      }
      bucket_writers_.clear();
      bucket_chunks_.clear();
    }
    if (spill_grant_cache_ != nullptr) {
      spill_grant_cache_->ReleaseAll();
      spill_grant_cache_.reset();
    }
    if (keep_hybrid_p0) {
      // Build resident hash index for partition 0.
      bool all_same_int = true;
      ValueType first_t = ValueType::kNull;
      if (build_cols.size() == 1 && !join_ctx_->any_null_safe) {
        size_t type_iter = 0;
        for (const Row& row : join_ctx_->build_rows) {
          if ((type_iter++ & 4095U) == 0) {
            RETURN_IF_FAIL(CheckJoinCancel(ctx));
          }
          const slot_t c = build_cols[0];
          if (c >= row.Count() || row[c].IsNull()) {
            continue;
          }
          const Value& v = row[c];
          if ((v.type != ValueType::kInt64 && v.type != ValueType::kDate) ||
              (v.IsUnsigned() && v.value.int_value < 0)) {
            all_same_int = false;
            break;
          }
          if (first_t == ValueType::kNull) {
            first_t = v.type;
          } else if (v.type != first_t) {
            all_same_int = false;
            break;
          }
        }
        if (all_same_int && first_t != ValueType::kNull) {
          join_ctx_->key_mode = PipelineJoinHashIndex::KeyMode::kInt64;
          join_ctx_->int_key_type = first_t;
        } else {
          join_ctx_->key_mode = PipelineJoinHashIndex::KeyMode::kBytes;
        }
      } else {
        join_ctx_->key_mode = PipelineJoinHashIndex::KeyMode::kBytes;
      }
      join_ctx_->hash_index.Init(join_ctx_->key_mode,
                                 join_ctx_->build_rows.size());
      const size_t p0_rows = join_ctx_->build_rows.size();
      for (size_t i = p0_rows; i > 0; --i) {
        if (((p0_rows - i) & 1023U) == 0) {
          RETURN_IF_FAIL(CheckJoinCancel(ctx));
        }
        const size_t idx = i - 1;
        const ExtractedJoinKey k = ExtractJoinKey(
            join_ctx_->build_rows[idx], build_cols, join_ctx_->key_mode,
            join_ctx_->int_key_type, &key_scratch_, ns,
            join_ctx_->any_null_safe, &join_ctx_->build_key_ci);
        if (k.valid) {
          join_ctx_->hash_index.Insert(k.hash, k.int_key, key_scratch_, idx);
        }
      }
      if (ShouldKeepBuildOnlyUnmatched(spec.kind, spec.build_left)) {
        join_ctx_->build_matched.assign(join_ctx_->build_rows.size(), 0);
      }
      join_ctx_->hybrid_p0_resident = true;
      join_ctx_->used_hybrid_p0 = true;
      join_ctx_->resident_guard = std::move(consumer_guard_);
      consumer_guard_.reset();
    } else {
      if (join_ctx_->resident_grant_cache != nullptr) {
        join_ctx_->resident_grant_cache->ReleaseAll();
      }
      join_ctx_->hybrid_p0_resident = false;
      consumer_guard_.reset();
    }
    join_ctx_->spilled = true;
    join_ctx_->finalized = true;
    if (spec.dynamic_filter) {
      join_ctx_->dynamic_filter_description = "skipped=build_spilled";
    }
    return std::make_shared<ChunkVectorSource>(std::vector<DataChunk>{},
                                               "BuildSpilled");
  }

  // In-memory fast path: index `join_ctx_->build_rows` directly using
  // `PipelineJoinHashIndex` and optionally publish a RuntimeFilterGroup.
  join_ctx_->spilled = false;
  bool all_same_int = true;
  ValueType first_t = ValueType::kNull;
  if (build_cols.size() == 1 && !join_ctx_->any_null_safe) {
    size_t type_iter = 0;
    for (const Row& row : join_ctx_->build_rows) {
      if ((type_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(CheckJoinCancel(ctx));
      }
      const slot_t c = build_cols[0];
      if (c >= row.Count() || row[c].IsNull()) {
        continue;
      }
      const Value& v = row[c];
      if (v.type != ValueType::kInt64 && v.type != ValueType::kDate) {
        all_same_int = false;
        break;
      }
      // An unsigned value >= 2^63 has the raw bits of a negative INT64 but
      // is a different number; the int-mode index would wrongly equate them.
      if (v.IsUnsigned() && v.value.int_value < 0) {
        all_same_int = false;
        break;
      }
      if (first_t == ValueType::kNull) {
        first_t = v.type;
      } else if (v.type != first_t) {
        all_same_int = false;
        break;
      }
    }
    if (!join_ctx_->build_rows.empty() && all_same_int &&
        first_t != ValueType::kNull) {
      join_ctx_->key_mode = PipelineJoinHashIndex::KeyMode::kInt64;
      join_ctx_->int_key_type = first_t;
    } else {
      join_ctx_->key_mode = PipelineJoinHashIndex::KeyMode::kBytes;
    }
  } else {
    all_same_int = false;
    join_ctx_->key_mode = PipelineJoinHashIndex::KeyMode::kBytes;
  }

  join_ctx_->hash_index.Init(join_ctx_->key_mode, join_ctx_->build_rows.size());
  RuntimeFilterBuilder rf_builder;
  if (IsDynamicFlatFilterEnabled()) {
    rf_builder.EnableDynamicFlatOnOverflow(true);
  }
  const std::vector<slot_t>& probe_cols =
      spec.build_left ? spec.right_cols : spec.left_cols;
  const bool rf_kind_ok = spec.kind == JoinKind::kInner ||
                          (spec.kind == JoinKind::kSemi && !spec.build_left);
  const bool collect_rf = spec.dynamic_filter && !join_ctx_->any_null_safe &&
                          rf_kind_ok && build_cols.size() == 1 &&
                          probe_cols.size() == 1 && all_same_int;
  if (collect_rf) {
    rf_builder.Reserve(join_ctx_->build_rows.size());
  }

  const bool small_build_rf =
      (spec.kind == JoinKind::kInner && !join_ctx_->any_null_safe &&
       !join_ctx_->build_rows.empty() &&
       join_ctx_->build_rows.size() <= kSmallBuildThreshold &&
       build_cols.size() == 1);
  size_t small_build_distinct_keys = 0;

  const size_t build_row_count = join_ctx_->build_rows.size();
  for (size_t i = build_row_count; i > 0; --i) {
    if (((build_row_count - i) & 1023U) == 0) {
      RETURN_IF_FAIL(CheckJoinCancel(ctx));
    }
    const size_t idx = i - 1;
    const Row& row = join_ctx_->build_rows[idx];
    const ExtractedJoinKey k = ExtractJoinKey(
        row, build_cols, join_ctx_->key_mode, join_ctx_->int_key_type,
        &key_scratch_, ns, join_ctx_->any_null_safe, &join_ctx_->build_key_ci);
    if (k.valid) {
      if (small_build_rf &&
          join_ctx_->hash_index.Find(k.hash, k.int_key, key_scratch_) ==
              PipelineJoinHashIndex::kNil) {
        ++small_build_distinct_keys;
      }
      join_ctx_->hash_index.Insert(k.hash, k.int_key, key_scratch_, idx);
      // Mirror ExtractJoinKey's guard: a build row may be narrower than the
      // schema (partial projection), so the key slot must be range-checked
      // before reading it for the runtime filter as well.
      if (collect_rf && build_cols[0] < row.Count() &&
          (row[build_cols[0]].type == ValueType::kInt64 ||
           row[build_cols[0]].type == ValueType::kDate)) {
        rf_builder.Observe(row[build_cols[0]].value.int_value);
      }
    } else if (collect_rf) {
      rf_builder.ObserveNull();
    }
  }
  join_ctx_->finalized = true;

  join_ctx_->small_build_runtime_filter = small_build_rf;
  join_ctx_->small_build_distinct_keys = small_build_distinct_keys;

  if (collect_rf) {
    const ValueType effective_type =
        first_t != ValueType::kNull ? first_t : spec.runtime_filter_probe_type;
    std::shared_ptr<const RuntimeFilterGroup> rf =
        rf_builder.Build(/*allow_reject_all=*/true);
    if (rf != nullptr && !rf->empty() &&
        (rf->RejectsAll() || effective_type == ValueType::kInt64 ||
         effective_type == ValueType::kDate)) {
      bool pushed = false;
      if (spec.runtime_filter_probe_target &&
          spec.runtime_filter_probe_col.has_value()) {
        pushed = spec.runtime_filter_probe_target->AttachRuntimeFilter(
            rf, *spec.runtime_filter_probe_col, effective_type);
      }
      for (const auto& binding : spec.runtime_filter_bindings) {
        if (binding.key_index != 0 || !binding.probe_target) {
          continue;
        }
        if (binding.probe_target == spec.runtime_filter_probe_target &&
            spec.runtime_filter_probe_col.has_value() &&
            binding.probe_leaf_col == *spec.runtime_filter_probe_col) {
          continue;
        }
        if (rf->RejectsAll() || binding.probe_type == effective_type) {
          if (binding.probe_target->AttachRuntimeFilter(
                  rf, binding.probe_leaf_col, effective_type)) {
            pushed = true;
          }
        }
      }
      join_ctx_->dynamic_filter_published = pushed;
      join_ctx_->dynamic_filter_keys = rf->DistinctKeys();
      join_ctx_->dynamic_filter_description = rf->Describe();
      if (!pushed) {
        join_ctx_->runtime_filter = std::move(rf);
      }
    } else {
      join_ctx_->dynamic_filter_description = "skipped=unusable_domain";
    }
  } else if (spec.dynamic_filter && !join_ctx_->any_null_safe &&
             (spec.kind == JoinKind::kInner || spec.kind == JoinKind::kSemi ||
              (spec.kind == JoinKind::kRightOuter && !spec.build_left) ||
              (spec.kind == JoinKind::kLeftOuter && spec.build_left)) &&
             build_cols.size() == 1 && spec.runtime_filter_probe_target &&
             spec.runtime_filter_probe_col.has_value() &&
             spec.runtime_filter_probe_type == ValueType::kVarChar) {
    const slot_t bcol = build_cols[0];
    // Probe-side values may carry runtime case-insensitive collation tags that
    // are only observed when rows reach the join (after the scan). Always fold
    // ASCII case in the pushed scan filter so it stays a sound superset and
    // never drops a valid CI match; exact collated equality stays in the join.
    StringRuntimeFilterBuilder str_builder(/*case_insensitive=*/true);
    bool str_compatible = true;
    size_t str_iter = 0;
    for (const Row& row : join_ctx_->build_rows) {
      if ((str_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(CheckJoinCancel(ctx));
      }
      if (bcol >= row.Count()) {
        str_compatible = false;
        break;
      }
      const Value& v = row[bcol];
      if (v.IsNull()) {
        str_builder.ObserveNull();
        continue;
      }
      if (v.type != ValueType::kVarChar || v.IsInterval()) {
        str_compatible = false;
        break;
      }
      str_builder.Observe(v.value.varchar_value);
    }
    if (str_compatible) {
      std::shared_ptr<const RuntimeFilterGroup> rf =
          str_builder.Build(/*allow_reject_all=*/true);
      if (rf != nullptr && !rf->empty()) {
        bool pushed = spec.runtime_filter_probe_target->AttachRuntimeFilter(
            rf, *spec.runtime_filter_probe_col, ValueType::kVarChar);
        for (const auto& binding : spec.runtime_filter_bindings) {
          if (binding.key_index != 0 || !binding.probe_target ||
              binding.probe_type != ValueType::kVarChar) {
            continue;
          }
          if (binding.probe_target == spec.runtime_filter_probe_target &&
              binding.probe_leaf_col == *spec.runtime_filter_probe_col) {
            continue;
          }
          if (binding.probe_target->AttachRuntimeFilter(
                  rf, binding.probe_leaf_col, ValueType::kVarChar)) {
            pushed = true;
          }
        }
        join_ctx_->dynamic_filter_published = pushed;
        join_ctx_->dynamic_filter_keys = rf->DistinctKeys();
        join_ctx_->dynamic_filter_description = rf->Describe();
      } else {
        join_ctx_->dynamic_filter_description = "skipped=unusable_domain";
      }
    } else {
      join_ctx_->dynamic_filter_description = "skipped=incompatible_key_type";
    }
  } else if (spec.dynamic_filter && !join_ctx_->any_null_safe && rf_kind_ok &&
             build_cols.size() > 1 && !spec.runtime_filter_bindings.empty()) {
    bool any_pushed = false;
    size_t total_keys = 0;
    std::string combined_desc;
    for (const auto& binding : spec.runtime_filter_bindings) {
      if (binding.key_index >= build_cols.size()) {
        continue;
      }
      const slot_t bcol = build_cols[binding.key_index];
      const auto& target = binding.probe_target
                               ? binding.probe_target
                               : spec.runtime_filter_probe_target;
      if (!target) {
        continue;
      }
      if (binding.probe_type == ValueType::kVarChar) {
        // Fold ASCII case so probe-only CI collation never causes false drops.
        StringRuntimeFilterBuilder str_builder(/*case_insensitive=*/true);
        bool str_compatible = true;
        size_t comp_str_iter = 0;
        for (const Row& row : join_ctx_->build_rows) {
          if ((comp_str_iter++ & 4095U) == 0) {
            RETURN_IF_FAIL(CheckJoinCancel(ctx));
          }
          if (bcol >= row.Count()) {
            str_compatible = false;
            break;
          }
          const Value& v = row[bcol];
          if (v.IsNull()) {
            str_builder.ObserveNull();
            continue;
          }
          if (v.type != ValueType::kVarChar || v.IsInterval()) {
            str_compatible = false;
            break;
          }
          str_builder.Observe(v.value.varchar_value);
        }
        if (!str_compatible) {
          continue;
        }
        std::shared_ptr<const RuntimeFilterGroup> rf =
            str_builder.Build(/*allow_reject_all=*/true);
        if (rf != nullptr && !rf->empty() &&
            target->AttachRuntimeFilter(rf, binding.probe_leaf_col,
                                        ValueType::kVarChar)) {
          any_pushed = true;
          total_keys += rf->DistinctKeys();
          if (!combined_desc.empty()) {
            combined_desc += "+";
          }
          combined_desc += rf->Describe();
        }
        continue;
      }
      RuntimeFilterBuilder comp_builder;
      if (IsDynamicFlatFilterEnabled()) {
        comp_builder.EnableDynamicFlatOnOverflow(true);
      }
      comp_builder.Reserve(join_ctx_->build_rows.size());
      ValueType comp_type = ValueType::kNull;
      bool comp_compatible = true;
      size_t comp_int_iter = 0;
      for (const Row& row : join_ctx_->build_rows) {
        if ((comp_int_iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(CheckJoinCancel(ctx));
        }
        if (bcol >= row.Count()) {
          comp_compatible = false;
          break;
        }
        const Value& v = row[bcol];
        if (v.IsNull()) {
          comp_builder.ObserveNull();
          continue;
        }
        if (v.IsUnsigned() ||
            (v.type != ValueType::kInt64 && v.type != ValueType::kDate)) {
          comp_compatible = false;
          break;
        }
        if (comp_type == ValueType::kNull) {
          comp_type = v.type;
        } else if (v.type != comp_type) {
          comp_compatible = false;
          break;
        }
        comp_builder.Observe(v.value.int_value);
      }
      if (!comp_compatible) {
        continue;
      }
      const ValueType effective_type =
          comp_type != ValueType::kNull ? comp_type : binding.probe_type;
      if (effective_type != binding.probe_type &&
          comp_type != ValueType::kNull) {
        continue;
      }
      std::shared_ptr<const RuntimeFilterGroup> rf =
          comp_builder.Build(/*allow_reject_all=*/true);
      if (rf != nullptr && !rf->empty() &&
          (rf->RejectsAll() || effective_type == ValueType::kInt64 ||
           effective_type == ValueType::kDate)) {
        if (target->AttachRuntimeFilter(rf, binding.probe_leaf_col,
                                        effective_type)) {
          any_pushed = true;
          total_keys += rf->DistinctKeys();
          if (!combined_desc.empty()) {
            combined_desc += "+";
          }
          combined_desc += rf->Describe();
        }
      }
    }
    // Tuple-level composite filter: eliminates cross-product false survivors
    // when multiple key columns targeting the SAME leaf scan are correlated.
    if (spec.runtime_filter_bindings.size() >= 2 &&
        join_ctx_->build_rows.size() <=
            StringRuntimeFilterBuilder::kMaxTrackedStringKeys) {
      const auto& primary_target =
          spec.runtime_filter_bindings[0].probe_target
              ? spec.runtime_filter_bindings[0].probe_target
              : spec.runtime_filter_probe_target;
      bool same_target = (primary_target != nullptr);
      for (const auto& b : spec.runtime_filter_bindings) {
        const auto& bt =
            b.probe_target ? b.probe_target : spec.runtime_filter_probe_target;
        if (bt != primary_target) {
          same_target = false;
          break;
        }
      }
      if (same_target) {
        std::vector<slot_t> t_probe_cols;
        std::vector<ValueType> t_probe_types;
        std::vector<bool> t_probe_ci;
        t_probe_cols.reserve(spec.runtime_filter_bindings.size());
        t_probe_types.reserve(spec.runtime_filter_bindings.size());
        t_probe_ci.reserve(spec.runtime_filter_bindings.size());
        for (const auto& b : spec.runtime_filter_bindings) {
          if (b.key_index >= build_cols.size()) {
            continue;
          }
          t_probe_cols.push_back(b.probe_leaf_col);
          t_probe_types.push_back(b.probe_type);
          t_probe_ci.push_back(b.probe_type == ValueType::kVarChar);
        }
        if (t_probe_cols.size() >= 2) {
          StringRuntimeFilterBuilder tuple_builder(/*case_insensitive=*/false);
          std::string tuple_buf;
          bool tuple_ok = true;
          size_t tuple_iter = 0;
          for (const Row& row : join_ctx_->build_rows) {
            if ((tuple_iter++ & 4095U) == 0) {
              RETURN_IF_FAIL(CheckJoinCancel(ctx));
            }
            tuple_buf.clear();
            bool any_null = false;
            for (const auto& b : spec.runtime_filter_bindings) {
              if (b.key_index >= build_cols.size()) {
                continue;
              }
              const slot_t bcol = build_cols[b.key_index];
              if (bcol >= row.Count()) {
                tuple_ok = false;
                break;
              }
              const Value& v = row[bcol];
              if (v.IsNull()) {
                any_null = true;
                break;
              }
              if (v.IsUnsigned()) {
                tuple_ok = false;
                break;
              }
              if ((b.probe_type == ValueType::kInt64 ||
                   b.probe_type == ValueType::kDate) &&
                  v.type == b.probe_type) {
                AppendTupleKeyInt64(&tuple_buf, v.value.int_value);
              } else if (b.probe_type == ValueType::kVarChar &&
                         v.type == ValueType::kVarChar && !v.IsInterval()) {
                AppendTupleKeyString(&tuple_buf, v.value.varchar_value,
                                     /*case_insensitive=*/true);
              } else {
                tuple_ok = false;
                break;
              }
            }
            if (!tuple_ok) {
              break;
            }
            if (any_null) {
              tuple_builder.ObserveNull();
            } else {
              tuple_builder.Observe(tuple_buf);
            }
          }
          if (tuple_ok) {
            std::shared_ptr<const RuntimeFilterGroup> tuple_rf =
                tuple_builder.Build(/*allow_reject_all=*/true);
            if (tuple_rf != nullptr && !tuple_rf->empty() &&
                primary_target->AttachCompositeRuntimeFilter(
                    tuple_rf, t_probe_cols, t_probe_types, t_probe_ci)) {
              any_pushed = true;
              total_keys += tuple_rf->DistinctKeys();
              if (!combined_desc.empty()) {
                combined_desc += "+";
              }
              combined_desc += "tuple(" + tuple_rf->Describe() + ")";
            }
          }
        }
      }
    }
    if (any_pushed) {
      join_ctx_->dynamic_filter_published = true;
      join_ctx_->dynamic_filter_keys = total_keys;
      join_ctx_->dynamic_filter_description = std::move(combined_desc);
    } else {
      join_ctx_->dynamic_filter_description = "skipped=attach_refused";
    }
  } else if (spec.dynamic_filter) {
    if (join_ctx_->any_null_safe) {
      join_ctx_->dynamic_filter_description = "skipped=null_safe_key";
    } else if (!spec.runtime_filter_probe_target &&
               spec.runtime_filter_bindings.empty()) {
      join_ctx_->dynamic_filter_description = "skipped=no_probe_target";
    } else if (spec.kind != JoinKind::kInner && spec.kind != JoinKind::kSemi &&
               (spec.kind != JoinKind::kRightOuter || spec.build_left) &&
               (spec.kind != JoinKind::kLeftOuter || !spec.build_left)) {
      join_ctx_->dynamic_filter_description = "skipped=unsupported_join_kind";
    } else {
      join_ctx_->dynamic_filter_description = "skipped=unsupported_key_type";
    }
  }

  if (ShouldKeepBuildOnlyUnmatched(spec.kind, spec.build_left)) {
    const size_t matched_bytes = join_ctx_->build_rows.size();
    if (matched_bytes > 0 && join_ctx_->resident_grant_cache != nullptr) {
      (void)join_ctx_->resident_grant_cache->Reserve(matched_bytes);
    }
    join_ctx_->build_matched.assign(join_ctx_->build_rows.size(), 0);
  }
  if (!join_ctx_->build_rows.empty() && join_ctx_->build_rows.size() <= 65536 &&
      !spec.residual_predicate &&
      (spec.kind == JoinKind::kInner || spec.kind == JoinKind::kSemi) &&
      (ctx == nullptr || ctx->OperatorBudgetBytes() >= (size_t{2} << 20))) {
    const Schema& bschema =
        spec.build_left ? spec.left_schema : spec.right_schema;
    const size_t ncols = bschema.ColumnCount();
    const size_t est_chunk_bytes = mem_bytes_;
    bool chunk_reserved =
        join_ctx_->resident_grant_cache == nullptr || est_chunk_bytes == 0 ||
        join_ctx_->resident_grant_cache->Reserve(est_chunk_bytes);
    bool uniform_build = ncols > 0 && chunk_reserved;
    if (uniform_build) {
      size_t chk_iter = 0;
      for (const Row& row : join_ctx_->build_rows) {
        if ((chk_iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(CheckJoinCancel(ctx));
        }
        if (row.Count() != ncols) {
          uniform_build = false;
          break;
        }
      }
    }
    if (uniform_build) {
      DataChunk bchunk(bschema, join_ctx_->build_rows.size());
      for (size_t i = 0; i < ncols; ++i) {
        bchunk.ColumnAt(i).SetAllowHeterogeneous(true);
      }
      for (size_t i = 0; i < join_ctx_->build_rows.size(); ++i) {
        if ((i & 4095U) == 0) {
          RETURN_IF_FAIL(CheckJoinCancel(ctx));
        }
        const RowPosition pos = i < join_ctx_->build_positions.size()
                                    ? join_ctx_->build_positions[i]
                                    : RowPosition();
        bchunk.Append(join_ctx_->build_rows[i], pos);
      }
      bool any_hetero = false;
      for (size_t i = 0; i < ncols; ++i) {
        if (bchunk.ColumnAt(i).IsHeterogeneous()) {
          any_hetero = true;
          break;
        }
      }
      if (!any_hetero) {
        join_ctx_->build_chunk = std::move(bchunk);
      } else if (join_ctx_->resident_grant_cache != nullptr &&
                 est_chunk_bytes > 0) {
        join_ctx_->resident_grant_cache->Release(est_chunk_bytes);
      }
    } else if (!uniform_build && chunk_reserved &&
               join_ctx_->resident_grant_cache != nullptr &&
               est_chunk_bytes > 0) {
      join_ctx_->resident_grant_cache->Release(est_chunk_bytes);
    }
  }
  join_ctx_->resident_guard = std::move(consumer_guard_);
  return std::make_shared<ChunkVectorSource>(std::vector<DataChunk>{},
                                             "BuildComplete");
}

// --- OocTransferFilterBuildSink ---

OocTransferFilterBuildSink::OocTransferFilterBuildSink(
    std::vector<slot_t> src_key_slots, std::vector<slot_t> dst_key_slots,
    std::vector<ValueType> key_types, std::string label)
    : src_key_slots_(std::move(src_key_slots)),
      dst_key_slots_(std::move(dst_key_slots)),
      key_types_(std::move(key_types)),
      label_(std::move(label)) {}

OocTransferFilterBuildSink::~OocTransferFilterBuildSink() {
  for (WorkerState& w : workers_) {
    SpillWorkerExactSets(&w);
    if (w.grant_cache.has_value()) {
      w.grant_cache->ReleaseAll();
      w.grant_cache.reset();
    }
  }
  workers_.clear();
  consumer_guard_.reset();
}

void OocTransferFilterBuildSink::AddTarget(
    std::shared_ptr<PipelineSource> target) {
  if (!target) {
    return;
  }
  for (const auto& existing : targets_) {
    if (existing == target) {
      return;
    }
  }
  targets_.push_back(std::move(target));
}

void OocTransferFilterBuildSink::EnsureWorkerInitialized(PipelineContext* ctx,
                                                         WorkerState* w) {
  if (w->initialized) {
    return;
  }
  w->initialized = true;
  w->columns.resize(column_metas_.size());
  for (size_t i = 0; i < column_metas_.size(); ++i) {
    w->columns[i].compatible = column_metas_[i].initial_compatible;
    w->columns[i].int_key_cap = std::max<size_t>(
        size_t{4096}, RuntimeFilterBuilder::kMaxTrackedKeys / worker_count_);
  }
  w->tuple_compatible = track_tuple_;
  if (ctx != nullptr) {
    w->grant_cache.emplace(&ctx->grant, w->refill_bytes);
  }
}

void OocTransferFilterBuildSink::SpillWorkerExactSets(WorkerState* w) noexcept {
  for (auto& col : w->columns) {
    if (!col.int_keys.empty()) {
      col.int_overflowed = true;
      std::vector<int64_t>().swap(col.int_keys);
    }
    if (!col.str_keys.empty()) {
      col.str_overflowed = true;
      std::unordered_set<std::string>().swap(col.str_keys);
    }
  }
  if (!w->tuple_keys.empty()) {
    w->tuple_overflowed = true;
    std::unordered_set<std::string>().swap(w->tuple_keys);
  }
  w->mem_bytes = 0;
  if (w->grant_cache.has_value()) {
    w->grant_cache->ReleaseAll();
  }
}

bool OocTransferFilterBuildSink::ReserveWorkerBytes(WorkerState* w,
                                                    size_t add_bytes) {
  if (add_bytes == 0) {
    return true;
  }
  if ((w->budget_bytes > 0 &&
       WillAddExceed(w->mem_bytes, add_bytes, w->budget_bytes)) ||
      (w->grant_cache.has_value() && !w->grant_cache->Reserve(add_bytes))) {
    return false;
  }
  w->mem_bytes += add_bytes;
  return true;
}

Status OocTransferFilterBuildSink::Init(PipelineContext* ctx,
                                        size_t worker_count) {
  const size_t n = std::min(
      {src_key_slots_.size(), dst_key_slots_.size(), key_types_.size()});
  column_metas_.clear();
  column_metas_.reserve(n);
  bool all_init_ok = n >= 2;
  for (size_t i = 0; i < n; ++i) {
    ColumnMeta cm;
    cm.src_slot = src_key_slots_[i];
    cm.dst_slot = dst_key_slots_[i];
    cm.type = key_types_[i];
    cm.initial_compatible =
        (cm.type == ValueType::kInt64 || cm.type == ValueType::kDate ||
         cm.type == ValueType::kVarChar);
    if (!cm.initial_compatible) {
      all_init_ok = false;
    }
    column_metas_.push_back(cm);
  }
  track_tuple_ = (n >= 2) && all_init_ok;
  combined_ = false;
  worker_count_ = std::max<size_t>(1, worker_count);
  budget_bytes_ = ctx != nullptr ? ctx->OperatorBudgetBytes() : 0;
  if (ctx != nullptr) {
    consumer_guard_.emplace(&ctx->grant);
  } else {
    consumer_guard_.reset();
  }
  const size_t per_worker_budget =
      worker_count_ > 1
          ? std::max<size_t>(size_t{16} << 10, budget_bytes_ / worker_count_)
          : budget_bytes_;
  const size_t refill =
      per_worker_budget > 0
          ? std::min<size_t>(
                QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes,
                std::max<size_t>(16384, per_worker_budget / 4))
          : QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes;
  workers_.clear();
  workers_.resize(worker_count_);
  for (WorkerState& w : workers_) {
    w.budget_bytes = per_worker_budget;
    w.refill_bytes = refill;
    w.initialized = false;
  }
  rows_consumed_ = 0;
  keys_published_ = 0;
  targets_attached_ = 0;
  filter_description_.clear();
  return Status::kSuccess;
}

Status OocTransferFilterBuildSink::OnSpillRequested(PipelineContext* /*ctx*/) {
  for (WorkerState& w : workers_) {
    if (w.initialized) {
      SpillWorkerExactSets(&w);
    }
  }
  return Status::kSuccess;
}

Status OocTransferFilterBuildSink::OnSpillRequested(PipelineContext* /*ctx*/,
                                                    size_t worker_id) {
  if (worker_id < workers_.size() && workers_[worker_id].initialized) {
    SpillWorkerExactSets(&workers_[worker_id]);
  }
  return Status::kSuccess;
}

Status OocTransferFilterBuildSink::Consume(PipelineContext* ctx,
                                           size_t worker_id,
                                           const DataChunk& input) {
  if (input.Empty() || column_metas_.empty()) {
    return Status::kSuccess;
  }
  if (worker_id >= workers_.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "transfer filter build worker_id out of range");
  }
  RETURN_IF_FAIL(CheckJoinCancel(ctx));
  WorkerState& w = workers_[worker_id];
  EnsureWorkerInitialized(ctx, &w);
  const size_t n_rows = input.Size();
  const size_t n_cols = input.ColumnCount();
  w.rows_consumed += n_rows;

  // Single-scan column pass (`PIPE-14` / `PAPER-30`): consume contiguous typed
  // vectors directly when homogeneous, falling back cleanly per-cell when
  // mixed.
  const size_t num_key_cols = column_metas_.size();
  std::vector<const ColumnVector*> col_vecs(num_key_cols, nullptr);
  std::vector<const int64_t*> int_ptrs(num_key_cols, nullptr);
  std::vector<const std::string*> str_ptrs(num_key_cols, nullptr);

  for (size_t ci = 0; ci < num_key_cols; ++ci) {
    const ColumnMeta& meta = column_metas_[ci];
    WorkerColumnState& col = w.columns[ci];
    if (!col.compatible) {
      continue;
    }
    if (meta.src_slot >= n_cols) {
      col.compatible = false;
      continue;
    }
    const ColumnVector& cv = input.ColumnAt(meta.src_slot);
    col_vecs[ci] = &cv;
    const bool is_int =
        (meta.type == ValueType::kInt64 || meta.type == ValueType::kDate);
    if (is_int && cv.Type() == meta.type && !cv.IsUnsigned() &&
        !cv.IsHeterogeneous() && cv.IntegerData().size() >= n_rows) {
      const int64_t* data = cv.IntegerData().data();
      int_ptrs[ci] = data;
      for (size_t r = 0; r < n_rows; ++r) {
        if (cv.IsNull(r)) {
          col.saw_null = true;
          continue;
        }
        const int64_t kv = data[r];
        if (!col.has_minmax) {
          col.has_minmax = true;
          col.lo = kv;
          col.hi = kv;
        } else {
          col.lo = std::min(col.lo, kv);
          col.hi = std::max(col.hi, kv);
        }
        if (!col.int_overflowed) {
          if (col.int_keys.size() >= col.int_key_cap) {
            col.int_overflowed = true;
            std::vector<int64_t>().swap(col.int_keys);
            continue;
          }
          const size_t delta = HashJoinVecGrowthBytes(col.int_keys);
          if (!ReserveWorkerBytes(&w, delta)) {
            SpillWorkerExactSets(&w);
          } else {
            col.int_keys.push_back(kv);
          }
        }
      }
      continue;
    }
    if (meta.type == ValueType::kVarChar && cv.Type() == ValueType::kVarChar &&
        !cv.IsHeterogeneous() && cv.StringData().size() >= n_rows) {
      const std::string* sdata = cv.StringData().data();
      str_ptrs[ci] = sdata;
      if (col.str_overflowed) {
        continue;
      }
      for (size_t r = 0; r < n_rows; ++r) {
        if (cv.IsNull(r)) {
          col.saw_null = true;
          continue;
        }
        if (col.str_keys.size() >=
            StringRuntimeFilterBuilder::kMaxTrackedStringKeys) {
          col.str_overflowed = true;
          std::unordered_set<std::string>().swap(col.str_keys);
          break;
        }
        std::string folded = FoldAsciiVarChar(sdata[r]);
        if (!col.str_keys.contains(folded)) {
          const size_t add = folded.capacity() + 48;
          if (!ReserveWorkerBytes(&w, add)) {
            SpillWorkerExactSets(&w);
            break;
          }
          col.str_keys.insert(std::move(folded));
        }
      }
      continue;
    }

    // Heterogeneous / fallback typed cell validation.
    for (size_t r = 0; r < n_rows; ++r) {
      const Value v = cv.ValueAt(r);
      if (v.IsNull()) {
        col.saw_null = true;
        continue;
      }
      if (is_int) {
        if (v.IsUnsigned() || v.type != meta.type) {
          col.compatible = false;
          break;
        }
        const int64_t kv = v.value.int_value;
        if (!col.has_minmax) {
          col.has_minmax = true;
          col.lo = kv;
          col.hi = kv;
        } else {
          col.lo = std::min(col.lo, kv);
          col.hi = std::max(col.hi, kv);
        }
        if (!col.int_overflowed) {
          if (col.int_keys.size() >= col.int_key_cap) {
            col.int_overflowed = true;
            std::vector<int64_t>().swap(col.int_keys);
          } else {
            const size_t delta = HashJoinVecGrowthBytes(col.int_keys);
            if (!ReserveWorkerBytes(&w, delta)) {
              SpillWorkerExactSets(&w);
            } else {
              col.int_keys.push_back(kv);
            }
          }
        }
      } else if (meta.type == ValueType::kVarChar) {
        if (v.type != ValueType::kVarChar || v.IsInterval()) {
          col.compatible = false;
          break;
        }
        if (!col.str_overflowed) {
          if (col.str_keys.size() >=
              StringRuntimeFilterBuilder::kMaxTrackedStringKeys) {
            col.str_overflowed = true;
            std::unordered_set<std::string>().swap(col.str_keys);
          } else {
            std::string folded = FoldAsciiVarChar(v.value.varchar_value);
            if (!col.str_keys.contains(folded)) {
              const size_t add = folded.capacity() + 48;
              if (!ReserveWorkerBytes(&w, add)) {
                SpillWorkerExactSets(&w);
              } else {
                col.str_keys.insert(std::move(folded));
              }
            }
          }
        }
      } else {
        col.compatible = false;
        break;
      }
    }
  }

  if (track_tuple_ && w.tuple_compatible && !w.tuple_overflowed) {
    for (size_t ci = 0; ci < num_key_cols; ++ci) {
      if (!w.columns[ci].compatible || col_vecs[ci] == nullptr) {
        w.tuple_compatible = false;
        std::unordered_set<std::string>().swap(w.tuple_keys);
        break;
      }
    }
    if (w.tuple_compatible) {
      for (size_t r = 0; r < n_rows; ++r) {
        if ((r & 4095U) == 0) {
          RETURN_IF_FAIL(CheckJoinCancel(ctx));
        }
        if (w.rows_consumed >
                StringRuntimeFilterBuilder::kMaxTrackedStringKeys ||
            w.tuple_keys.size() >=
                StringRuntimeFilterBuilder::kMaxTrackedStringKeys) {
          w.tuple_overflowed = true;
          std::unordered_set<std::string>().swap(w.tuple_keys);
          break;
        }
        w.tuple_scratch.clear();
        bool any_null = false;
        for (size_t ci = 0; ci < num_key_cols; ++ci) {
          const ColumnMeta& meta = column_metas_[ci];
          const ColumnVector* cv = col_vecs[ci];
          if (int_ptrs[ci] != nullptr) {
            if (cv->IsNull(r)) {
              any_null = true;
              break;
            }
            AppendTupleKeyInt64(&w.tuple_scratch, int_ptrs[ci][r]);
          } else if (str_ptrs[ci] != nullptr) {
            if (cv->IsNull(r)) {
              any_null = true;
              break;
            }
            AppendTupleKeyString(&w.tuple_scratch, str_ptrs[ci][r],
                                 /*case_insensitive=*/true);
          } else {
            const Value v = cv->ValueAt(r);
            if (v.IsNull()) {
              any_null = true;
              break;
            }
            if (v.IsUnsigned()) {
              w.tuple_compatible = false;
              break;
            }
            if ((meta.type == ValueType::kInt64 ||
                 meta.type == ValueType::kDate) &&
                v.type == meta.type) {
              AppendTupleKeyInt64(&w.tuple_scratch, v.value.int_value);
            } else if (meta.type == ValueType::kVarChar &&
                       v.type == ValueType::kVarChar && !v.IsInterval()) {
              AppendTupleKeyString(&w.tuple_scratch, v.value.varchar_value,
                                   /*case_insensitive=*/true);
            } else {
              w.tuple_compatible = false;
              break;
            }
          }
        }
        if (!w.tuple_compatible) {
          std::unordered_set<std::string>().swap(w.tuple_keys);
          break;
        }
        if (any_null) {
          w.tuple_saw_null = true;
        } else if (!w.tuple_keys.contains(w.tuple_scratch)) {
          const size_t add = w.tuple_scratch.size() + 48;
          if (!ReserveWorkerBytes(&w, add)) {
            w.tuple_overflowed = true;
            std::unordered_set<std::string>().swap(w.tuple_keys);
            break;
          }
          w.tuple_keys.insert(w.tuple_scratch);
        }
      }
    }
  }
  return Status::kSuccess;
}

Status OocTransferFilterBuildSink::Combine(PipelineContext* /*ctx*/) {
  if (combined_) {
    return Status::kSuccess;
  }
  combined_ = true;
  rows_consumed_ = 0;
  for (const WorkerState& w : workers_) {
    rows_consumed_ += w.rows_consumed;
  }
  return Status::kSuccess;
}

StatusOr<std::shared_ptr<PipelineSource>> OocTransferFilterBuildSink::Finalize(
    PipelineContext* ctx) {
  if (!combined_) {
    RETURN_IF_FAIL(Combine(ctx));
  }
  if (targets_.empty()) {
    for (WorkerState& w : workers_) {
      SpillWorkerExactSets(&w);
      if (w.grant_cache.has_value()) {
        w.grant_cache->ReleaseAll();
        w.grant_cache.reset();
      }
    }
    workers_.clear();
    consumer_guard_.reset();
    filter_description_ = "skipped=no_target";
    return std::make_shared<ChunkVectorSource>(std::vector<DataChunk>{},
                                               "RptTransferComplete");
  }

  std::string combined_desc;
  const bool enable_dynamic_bypass =
      !::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_RPT_DYNAMIC");

  for (size_t ci = 0; ci < column_metas_.size(); ++ci) {
    const ColumnMeta& meta = column_metas_[ci];
    bool col_compatible = meta.initial_compatible;
    bool col_saw_null = false;
    bool col_int_overflowed = false;
    bool col_str_overflowed = false;
    bool col_has_minmax = false;
    int64_t col_lo = 0;
    int64_t col_hi = 0;
    for (const WorkerState& w : workers_) {
      if (!w.initialized) {
        continue;
      }
      const WorkerColumnState& wcol = w.columns[ci];
      col_compatible &= wcol.compatible;
      col_saw_null |= wcol.saw_null;
      col_int_overflowed |= wcol.int_overflowed;
      col_str_overflowed |= wcol.str_overflowed;
      if (wcol.has_minmax) {
        if (!col_has_minmax) {
          col_has_minmax = true;
          col_lo = wcol.lo;
          col_hi = wcol.hi;
        } else {
          col_lo = std::min(col_lo, wcol.lo);
          col_hi = std::max(col_hi, wcol.hi);
        }
      }
    }
    if (!col_compatible) {
      continue;
    }

    std::shared_ptr<const RuntimeFilterGroup> rf;
    if (meta.type == ValueType::kInt64 || meta.type == ValueType::kDate) {
      if (col_int_overflowed) {
        RuntimeFilterBuilder minmax_builder(/*max_tracked_keys=*/1);
        if (col_saw_null) {
          minmax_builder.ObserveNull();
        }
        if (col_has_minmax) {
          // Two observations with max_tracked_keys=1 always force MinMax-only
          // enclosure without retaining keys, even when lo == hi.
          minmax_builder.Observe(col_lo);
          minmax_builder.Observe(col_hi);
        }
        rf = minmax_builder.Build(/*allow_reject_all=*/true);
      } else {
        RuntimeFilterBuilder int_builder;
        if (col_saw_null) {
          int_builder.ObserveNull();
        }
        for (WorkerState& w : workers_) {
          if (!w.initialized) {
            continue;
          }
          if (!w.columns[ci].int_keys.empty()) {
            int_builder.Observe(std::span<const int64_t>(
                w.columns[ci].int_keys.data(), w.columns[ci].int_keys.size()));
            std::vector<int64_t>().swap(w.columns[ci].int_keys);
          }
        }
        rf = int_builder.Build(/*allow_reject_all=*/true);
      }
    } else if (meta.type == ValueType::kVarChar && !col_str_overflowed) {
      // Case-insensitive flag is false because worker sets already folded
      // ASCII.
      StringRuntimeFilterBuilder str_builder(/*case_insensitive=*/false);
      if (col_saw_null) {
        str_builder.ObserveNull();
      }
      for (WorkerState& w : workers_) {
        if (!w.initialized) {
          continue;
        }
        for (const std::string& s : w.columns[ci].str_keys) {
          str_builder.Observe(s);
          if (str_builder.overflowed()) {
            break;
          }
        }
        std::unordered_set<std::string>().swap(w.columns[ci].str_keys);
        if (str_builder.overflowed()) {
          break;
        }
      }
      rf = str_builder.Build(/*allow_reject_all=*/true);
    }

    if (rf == nullptr || rf->empty()) {
      continue;
    }
    if ((meta.type == ValueType::kInt64 || meta.type == ValueType::kDate) &&
        !rf->RejectsAll() && enable_dynamic_bypass) {
      rf->EnableDynamicBypass();
    }
    bool any_attached = false;
    for (const auto& target : targets_) {
      if (target->AttachRuntimeFilter(rf, meta.dst_slot, meta.type)) {
        any_attached = true;
        ++targets_attached_;
      }
    }
    if (any_attached) {
      keys_published_ += rf->DistinctKeys();
      if (!combined_desc.empty()) {
        combined_desc += "+";
      }
      combined_desc += rf->Describe();
    }
  }

  if (track_tuple_ && column_metas_.size() >= 2) {
    bool tuple_ok = true;
    bool tuple_saw_null = false;
    bool tuple_overflowed = false;
    for (const WorkerState& w : workers_) {
      if (!w.initialized) {
        continue;
      }
      tuple_ok &= w.tuple_compatible;
      tuple_saw_null |= w.tuple_saw_null;
      tuple_overflowed |= w.tuple_overflowed;
    }
    if (tuple_ok && !tuple_overflowed) {
      StringRuntimeFilterBuilder tuple_builder(/*case_insensitive=*/false);
      if (tuple_saw_null) {
        tuple_builder.ObserveNull();
      }
      for (WorkerState& w : workers_) {
        if (!w.initialized) {
          continue;
        }
        for (const std::string& s : w.tuple_keys) {
          tuple_builder.Observe(s);
          if (tuple_builder.overflowed()) {
            break;
          }
        }
        std::unordered_set<std::string>().swap(w.tuple_keys);
        if (tuple_builder.overflowed()) {
          break;
        }
      }
      std::shared_ptr<const RuntimeFilterGroup> tuple_rf =
          tuple_builder.Build(/*allow_reject_all=*/true);
      if (tuple_rf != nullptr && !tuple_rf->empty()) {
        std::vector<bool> ci_flags;
        ci_flags.reserve(key_types_.size());
        for (const ValueType vt : key_types_) {
          ci_flags.push_back(vt == ValueType::kVarChar);
        }
        bool any_attached = false;
        for (const auto& target : targets_) {
          if (target->AttachCompositeRuntimeFilter(tuple_rf, dst_key_slots_,
                                                   key_types_, ci_flags)) {
            any_attached = true;
            ++targets_attached_;
          }
        }
        if (any_attached) {
          keys_published_ += tuple_rf->DistinctKeys();
          if (!combined_desc.empty()) {
            combined_desc += "+";
          }
          combined_desc += "tuple(" + tuple_rf->Describe() + ")";
        }
      }
    }
  }

  for (WorkerState& w : workers_) {
    SpillWorkerExactSets(&w);
    if (w.grant_cache.has_value()) {
      w.grant_cache->ReleaseAll();
      w.grant_cache.reset();
    }
  }
  workers_.clear();
  consumer_guard_.reset();
  filter_description_ =
      combined_desc.empty() ? "skipped=unusable_domain" : combined_desc;
  return std::make_shared<ChunkVectorSource>(std::vector<DataChunk>{},
                                             "RptTransferComplete");
}

void OocTransferFilterBuildSink::DumpExplain(std::ostream& out,
                                             int indent) const {
  out << std::string(static_cast<size_t>(std::max(0, indent)), ' ') << label_
      << " rows=" << rows_consumed_ << " keys=" << keys_published_
      << " targets=" << targets_attached_;
  if (!filter_description_.empty()) {
    out << " " << filter_description_;
  }
  out << "\n";
}

FilteredHashProbe::Mode FilteredHashProbe::ChooseMode(
    const PipelineJoinHashIndex& index, const int64_t* filter, size_t count,
    BinaryOperation op, int64_t constant) {
  const auto estimate = [&](auto compare) {
    // Read a few consecutive values from each quarter so we also see
    // whether the predicate changes between adjacent sampled rows.
    constexpr size_t kWindow = 16;
    constexpr size_t kWindows = 4;
    if (count < kWindow * kWindows) {
      return Mode::kDirect;
    }
    size_t passed = 0;
    size_t transitions = 0;
    for (size_t w = 0; w < kWindows; ++w) {
      const size_t base = (count * w) / kWindows;
      bool previous = compare(filter[base], constant);
      passed += previous;
      for (size_t i = 1; i < kWindow; ++i) {
        const bool current = compare(filter[base + i], constant);
        passed += current;
        transitions += previous != current;
        previous = current;
      }
    }
    // Two 8-byte arrays are touched by the probe. Small indexes have little
    // to gain from prefetch, even around 50% when sparse lanes are mixed.
    constexpr size_t kSmallSlotCount = 65536;
    const bool small = index.ViewInt64Slots().mask < kSmallSlotCount;
    if (passed <= (small ? 3U : 2U) ||
        (small && passed >= 24 && passed <= 40 && transitions >= 24)) {
      return Mode::kDirect;
    }
    return Mode::kCompact;
  };
  switch (op) {
    case BinaryOperation::kEquals:
      return estimate(std::equal_to<>{});
    case BinaryOperation::kNotEquals:
      return estimate(std::not_equal_to<>{});
    case BinaryOperation::kLessThan:
      return estimate(std::less<>{});
    case BinaryOperation::kLessThanEquals:
      return estimate(std::less_equal<>{});
    case BinaryOperation::kGreaterThan:
      return estimate(std::greater<>{});
    case BinaryOperation::kGreaterThanEquals:
      return estimate(std::greater_equal<>{});
    default:
      return Mode::kDirect;
  }
}

void FilteredHashProbe::Start(Mode mode, const JitInt64Kernels& kernel,
                              const PipelineJoinHashIndex& index,
                              const int64_t* filter, const int64_t* keys,
                              size_t count, int64_t constant) {
  mode_ = mode;
  kernel_ = &kernel;
  index_ = &index;
  slots_ = index.ViewInt64Slots();
  filter_ = filter;
  keys_ = keys;
  count_ = count;
  constant_ = constant;
  next_ = 0;
  if (mode == Mode::kDirect) {
    direct_cursor_ = 0;
    return;
  }
  mask_.resize(count);
  kernel.Filter(filter, mask_.data(), count, constant);
  candidates_.clear();
  for (size_t row = 0; row < count; ++row) {
    if (mask_[row] != 0) {
      candidates_.push_back({row, PipelineJoinHashIndex::HashInt64(keys[row])});
    }
  }
}

size_t FilteredHashProbe::Next(size_t* row, size_t* accepted) {
  if (mode_ == Mode::kDirect) {
    return kernel_->FilterHashProbe(filter_, keys_, count_, constant_,
                                    slots_.heads, slots_.keys, slots_.mask,
                                    &direct_cursor_, row, accepted);
  }
  *accepted = 0;
  while (next_ < candidates_.size()) {
    constexpr size_t kLookahead = 16;
    if (next_ + kLookahead < candidates_.size()) {
      index_->PrefetchInt64(candidates_[next_ + kLookahead].hash);
    }
    const Candidate& candidate = candidates_[next_++];
    ++*accepted;
    const size_t head = index_->Find(candidate.hash, keys_[candidate.row], {});
    if (head != PipelineJoinHashIndex::kNil) {
      *row = candidate.row;
      return head;
    }
  }
  *row = count_;
  return PipelineJoinHashIndex::kNil;
}

// --- OocAdaptiveHashProbeSource & Grace Partition Cursor ---

struct OocAdaptiveHashProbeSource::GracePartitionCursor {
  GracePartitionCursor() = default;
  GracePartitionCursor(const GracePartitionCursor&) = delete;
  GracePartitionCursor& operator=(const GracePartitionCursor&) = delete;
  GracePartitionCursor(GracePartitionCursor&&) = delete;
  GracePartitionCursor& operator=(GracePartitionCursor&&) = delete;

  SpillStore* spill_store{nullptr};
  SpillStore::LifetimeTokenHandle spill_store_alive;
  const OocHashJoinSpec* spec{nullptr};
  uint64_t build_total_rows{0};
  size_t budget_bytes{0};
  size_t io_buf_bytes{16384};

  std::vector<SpillSegmentId> build_segs;
  size_t next_build_seg_idx{0};
  size_t reader_seg_idx{std::numeric_limits<size_t>::max()};
  size_t pending_chunk_disk_seg_idx{0};
  SpillSegmentId probe_seg{kInvalidSpillSegmentId};
  uint64_t probe_row_count{0};

  // Mode 1: Single build hash index (`<= budget_bytes`).
  // Mode 2: Skew chunked BNL slices (per-slice cap is
  // `max(1024, budget_bytes / 2)` when budget > 0, checked per row).
  std::unique_ptr<SpillSegmentReader> build_slice_reader;
  std::unique_ptr<SpillSegmentReader> probe_reader;
  size_t probe_row_in_chunk{0};
  uint64_t probe_global_idx{0};
  size_t unmatched_build_cursor{0};

  std::vector<Row> slice_build_rows;
  std::vector<RowPosition> slice_build_positions;
  std::vector<uint8_t> slice_build_matched;
  std::vector<uint8_t> probe_matched_bits;
  std::vector<uint8_t> slice_key_ci;
  std::string key_scratch;
  std::string codec_scratch;
  // Multi-slice skew match tracking across probe rows:
  OocAdaptiveHashProbeSource::ActiveProbeRowState probe_state;
  DataChunk active_probe_chunk;
  DataChunk pending_build_chunk;
  size_t pending_build_row{0};
  uint64_t pending_chunk_disk_offset{0};
  size_t pending_chunk_disk_row{0};
  PipelineJoinHashIndex slice_index;
  QueryMemoryGrant::LocalBatchCache* grant_cache{nullptr};
  bool any_null_safe{false};
  bool build_has_null_key{false};
  bool chunked_skew_mode{false};
  bool build_eof{false};
  bool loading_build_slice{false};
  uint64_t next_build_offset{0};
  size_t pending_build_skip_rows{0};
  PipelineJoinHashIndex::KeyMode key_mode{
      PipelineJoinHashIndex::KeyMode::kBytes};
  ValueType int_key_type{ValueType::kInt64};
  bool probe_pass_eof{false};
  bool draining_unmatched_build{false};
  bool emitting_unmatched_probe_pass{false};
  bool finished{false};

  ~GracePartitionCursor() {
    probe_reader.reset();
    build_slice_reader.reset();
    slice_build_rows.clear();
    slice_build_positions.clear();
    slice_build_matched.clear();
    slice_index = PipelineJoinHashIndex();
    if (grant_cache != nullptr) {
      grant_cache->ReleaseAll();
    }
    for (const SpillSegmentId seg : build_segs) {
      SpillStore::DropSegmentIfAlive(spill_store, spill_store_alive, seg);
    }
    build_segs.clear();
    SpillStore::DropSegmentIfAlive(spill_store, spill_store_alive, probe_seg);
  }

  [[nodiscard]] bool IsProbeMatched(uint64_t idx) const {
    return TestBit(&probe_matched_bits, idx);
  }

  Status LoadNextBuildSlice() {
    std::vector<Row>().swap(slice_build_rows);
    std::vector<RowPosition>().swap(slice_build_positions);
    std::vector<uint8_t>().swap(slice_build_matched);
    slice_index = PipelineJoinHashIndex();
    if (grant_cache != nullptr) {
      grant_cache->ReleaseAll();
    }
    if (build_eof || build_segs.empty()) {
      build_eof = true;
      return Status::kSuccess;
    }
    loading_build_slice = true;
    size_t work_seg_idx = next_build_seg_idx;
    uint64_t work_seg_offset = next_build_offset;
    auto open_reader_at = [&](size_t seg_idx, uint64_t offset) -> Status {
      if (!build_slice_reader || reader_seg_idx != seg_idx) {
        build_slice_reader = std::make_unique<SpillSegmentReader>(
            spill_store, build_segs[seg_idx], io_buf_bytes);
        reader_seg_idx = seg_idx;
      }
      return build_slice_reader->Seek(offset);
    };
    while (work_seg_idx < build_segs.size() &&
           build_segs[work_seg_idx] == kInvalidSpillSegmentId) {
      ++work_seg_idx;
      work_seg_offset = 0;
    }
    if (work_seg_idx < build_segs.size()) {
      RETURN_IF_FAIL(open_reader_at(work_seg_idx, work_seg_offset));
    }
    bool reached_eof = (work_seg_idx >= build_segs.size());
    const size_t bitmap_bytes = probe_matched_bits.capacity();
    const size_t avail_for_slice =
        budget_bytes > bitmap_bytes ? (budget_bytes - bitmap_bytes) : 0;
    const size_t slice_cap =
        chunked_skew_mode
            ? (avail_for_slice > 0 ? std::max<size_t>(1024, avail_for_slice / 2)
                                   : size_t{1024})
            : std::numeric_limits<size_t>::max();
    size_t slice_bytes = 0;
    size_t reserved_slice_bytes = 0;
    // Stage chunk cursor in locals so a failed ReadDataChunk / Reserve / Open
    // leaves committed cursor state untouched for a clean retry.
    DataChunk work_chunk;
    size_t work_row = pending_build_row;
    size_t cur_chunk_disk_seg_idx = pending_chunk_disk_seg_idx;
    uint64_t cur_chunk_disk_offset = pending_chunk_disk_offset;
    size_t cur_chunk_disk_base_row = pending_chunk_disk_row;
    size_t skip_rows = pending_build_skip_rows;
    const bool using_saved_chunk = (work_row < pending_build_chunk.Size());
    if (using_saved_chunk) {
      for (size_t i = work_row; i < pending_build_chunk.Size(); ++i) {
        work_chunk.AppendFrom(pending_build_chunk, i);
      }
      cur_chunk_disk_base_row += work_row;
      work_row = 0;
    }
    while (true) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      if (work_row >= work_chunk.Size()) {
        bool got_chunk = false;
        while (work_seg_idx < build_segs.size()) {
          if (build_segs[work_seg_idx] == kInvalidSpillSegmentId) {
            ++work_seg_idx;
            continue;
          }
          if (!build_slice_reader || reader_seg_idx != work_seg_idx) {
            RETURN_IF_FAIL(open_reader_at(work_seg_idx, 0));
          }
          cur_chunk_disk_seg_idx = work_seg_idx;
          cur_chunk_disk_offset = build_slice_reader->Offset();
          cur_chunk_disk_base_row = 0;
          ASSIGN_OR_RETURN(bool, has,
                           ReadDataChunk(build_slice_reader.get(), &work_chunk,
                                         &codec_scratch));
          if (has) {
            work_row = std::min(skip_rows, work_chunk.Size());
            skip_rows = 0;
            got_chunk = true;
            break;
          }
          ++work_seg_idx;
          skip_rows = 0;
        }
        if (!got_chunk) {
          work_chunk.Reset();
          reached_eof = true;
          break;
        }
      }
      bool slice_full = false;
      while (work_row < work_chunk.Size()) {
        Row row = work_chunk.RowAt(work_row);
        const size_t rb = EstimateRowMemoryBytes(row) + sizeof(RowPosition);
        const size_t next_idx_bytes =
            EstimateJoinHashIndexBytes(slice_build_rows.size() + 1);
        const size_t vec_delta = HashJoinVecGrowthBytes(slice_build_rows) +
                                 HashJoinVecGrowthBytes(slice_build_positions);
        const size_t row_cap_needed =
            slice_bytes + rb + next_idx_bytes + vec_delta;
        if (chunked_skew_mode && !slice_build_rows.empty() &&
            (WillAdd2Exceed(slice_bytes, rb, next_idx_bytes, slice_cap) ||
             row_cap_needed > slice_cap)) {
          slice_full = true;
          break;
        }
        if (grant_cache != nullptr) {
          const size_t core_needed = row_cap_needed + bitmap_bytes;
          if (core_needed > reserved_slice_bytes) {
            const size_t delta = core_needed - reserved_slice_bytes;
            if (!grant_cache->Reserve(delta)) {
              if (chunked_skew_mode && !slice_build_rows.empty()) {
                slice_full = true;
                break;
              }
              return StatusError(StatusCode::kMemoryLimitExceeded,
                                 "OOC hash join: slice index grant exhausted");
            }
            reserved_slice_bytes += delta;
          }
        }
        RETURN_IF_FAIL(RunAllocSafe(
            [&]() {
              ReserveGeometric(slice_build_rows, 1);
              ReserveGeometric(slice_build_positions, 1);
              slice_build_rows.push_back(std::move(row));
              slice_build_positions.push_back(work_chunk.PositionAt(work_row));
            },
            "Grace hash join slice row allocation failed",
            StatusCode::kMemoryLimitExceeded,
            "Grace hash join slice buffer is too large"));
        slice_bytes += rb;
        ++work_row;
      }
      if (slice_full) {
        break;
      }
      if (chunked_skew_mode &&
          (WillAddExceed(slice_bytes,
                         EstimateJoinHashIndexBytes(slice_build_rows.size()),
                         slice_cap) ||
           slice_bytes + EstimateJoinHashIndexBytes(slice_build_rows.size()) >=
               slice_cap)) {
        break;
      }
    }
    size_t pending_bytes = 0;
    size_t commit_build_seg_idx = work_seg_idx;
    uint64_t commit_build_offset =
        (build_slice_reader != nullptr && reader_seg_idx == work_seg_idx)
            ? build_slice_reader->Offset()
            : 0;
    size_t commit_skip_rows = 0;
    size_t commit_chunk_disk_seg_idx = cur_chunk_disk_seg_idx;
    uint64_t commit_chunk_disk_offset = cur_chunk_disk_offset;
    size_t commit_chunk_disk_row = cur_chunk_disk_base_row + work_row;
    if (work_row >= work_chunk.Size()) {
      work_chunk.Reset();
      work_row = 0;
      commit_chunk_disk_row = 0;
    } else {
      if (work_row > 0) {
        DataChunk suffix;
        for (size_t i = work_row; i < work_chunk.Size(); ++i) {
          suffix.AppendFrom(work_chunk, i);
        }
        work_chunk = std::move(suffix);
        work_row = 0;
      }
      pending_bytes = EstimateChunkMemoryBytes(work_chunk);
    }
    if (grant_cache != nullptr && pending_bytes > 0) {
      if (!grant_cache->Reserve(pending_bytes)) {
        work_chunk.Reset();
        work_row = 0;
        pending_bytes = 0;
        commit_build_seg_idx = commit_chunk_disk_seg_idx;
        commit_build_offset = commit_chunk_disk_offset;
        commit_skip_rows = commit_chunk_disk_row;
        commit_chunk_disk_row = 0;
      }
    }

    if (slice_build_rows.empty()) {
      build_eof = reached_eof;
      loading_build_slice = false;
      return Status::kSuccess;
    }

    const std::vector<slot_t>& build_cols =
        spec->build_left ? spec->left_cols : spec->right_cols;
    const std::vector<bool>* ns =
        any_null_safe ? &spec->key_null_safe : nullptr;

    key_mode = PipelineJoinHashIndex::KeyMode::kBytes;
    if (build_cols.size() == 1 && !any_null_safe) {
      bool all_same = true;
      ValueType ft = ValueType::kNull;
      for (const Row& r : slice_build_rows) {
        if (build_cols[0] >= r.Count() || r[build_cols[0]].IsNull()) {
          continue;
        }
        const Value& v = r[build_cols[0]];
        const ValueType vt = v.type;
        if (vt != ValueType::kInt64 && vt != ValueType::kDate) {
          all_same = false;
          break;
        }
        if (v.IsUnsigned() && v.value.int_value < 0) {
          all_same = false;
          break;
        }
        if (ft == ValueType::kNull) {
          ft = vt;
        } else if (ft != vt) {
          all_same = false;
          break;
        }
      }
      if (all_same && ft != ValueType::kNull) {
        key_mode = PipelineJoinHashIndex::KeyMode::kInt64;
        int_key_type = ft;
      }
    }

    slice_key_ci.assign(build_cols.size(), 0);
    size_t ci_iter = 0;
    for (const Row& r : slice_build_rows) {
      if ((ci_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      for (size_t i = 0; i < build_cols.size(); ++i) {
        const slot_t c = build_cols[i];
        if (c < r.Count() && !r[c].IsNull() && r[c].IsCaseInsensitive()) {
          slice_key_ci[i] = 1;
        }
      }
    }
    slice_index.Init(key_mode, slice_build_rows.size());
    for (size_t i = slice_build_rows.size(); i > 0; --i) {
      if (((slice_build_rows.size() - i) & 4095U) == 0) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      const size_t idx = i - 1;
      const ExtractedJoinKey k = ExtractJoinKey(
          slice_build_rows[idx], build_cols, key_mode, int_key_type,
          &key_scratch, ns, any_null_safe, &slice_key_ci);
      if (k.valid) {
        slice_index.Insert(k.hash, k.int_key, key_scratch, idx);
      }
    }
    if (ShouldKeepBuildOnlyUnmatched(spec->kind, spec->build_left)) {
      slice_build_matched.assign(slice_build_rows.size(), 0);
    }

    // Rewind probe reader for this slice.
    probe_reader.reset();
    if (probe_seg != kInvalidSpillSegmentId) {
      probe_reader = std::make_unique<SpillSegmentReader>(
          spill_store, probe_seg, io_buf_bytes);
      RETURN_IF_FAIL(probe_reader->Open());
    }
    active_probe_chunk.Reset();
    probe_row_in_chunk = 0;
    probe_global_idx = 0;
    probe_pass_eof = (probe_seg == kInvalidSpillSegmentId);
    probe_state.Reset();
    unmatched_build_cursor = 0;
    draining_unmatched_build = false;
    pending_build_chunk = std::move(work_chunk);
    pending_build_row = work_row;
    pending_chunk_disk_seg_idx = commit_chunk_disk_seg_idx;
    pending_chunk_disk_offset = commit_chunk_disk_offset;
    pending_chunk_disk_row = commit_chunk_disk_row;
    next_build_seg_idx = commit_build_seg_idx;
    next_build_offset = commit_build_offset;
    pending_build_skip_rows = commit_skip_rows;
    build_eof = reached_eof &&
                (pending_build_row >= pending_build_chunk.Size()) &&
                pending_build_skip_rows == 0;
    loading_build_slice = false;
    return Status::kSuccess;
  }

  StatusOr<bool> ReadProbeFrame() {
    const auto offset = probe_reader->Offset();
    auto next =
        ReadDataChunk(probe_reader.get(), &active_probe_chunk, &codec_scratch);
    if (!next.HasValue()) {
      active_probe_chunk.Reset();
      probe_row_in_chunk = 0;
      RETURN_IF_FAIL(probe_reader->Seek(offset));
    }
    return next;
  }

  Status NextBatch(DataChunk* out, size_t max_rows) {
    if (loading_build_slice) {
      RETURN_IF_FAIL(LoadNextBuildSlice());
    }
    if (finished) {
      return Status::kSuccess;
    }
    const std::vector<slot_t>& probe_cols =
        spec->build_left ? spec->right_cols : spec->left_cols;
    const std::vector<bool>* ns =
        any_null_safe ? &spec->key_null_safe : nullptr;

    size_t slice_step_iter = 0;
    while (out->Size() < max_rows) {
      if ((slice_step_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      if (emitting_unmatched_probe_pass) {
        size_t probe_emit_iter = 0;
        while (out->Size() < max_rows) {
          if ((probe_emit_iter++ & 4095U) == 0) {
            RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
          }
          while (probe_row_in_chunk >= active_probe_chunk.Size()) {
            if (!probe_reader) {
              probe_pass_eof = true;
              break;
            }
            if (!out->Empty()) {
              return Status::kSuccess;
            }
            ASSIGN_OR_RETURN(bool, has, ReadProbeFrame());
            if (!has) {
              probe_pass_eof = true;
              break;
            }
            probe_row_in_chunk = 0;
          }
          if (probe_pass_eof) {
            finished = true;
            return Status::kSuccess;
          }
          if (probe_global_idx >= probe_row_count) {
            return StatusError(StatusCode::kCorrupt,
                               "spill join probe row count mismatch");
          }
          const Row prow = active_probe_chunk.RowAt(probe_row_in_chunk);
          const RowPosition ppos =
              active_probe_chunk.PositionAt(probe_row_in_chunk);
          const uint64_t gidx = probe_global_idx++;
          ++probe_row_in_chunk;
          if (!IsProbeMatched(gidx)) {
            if (spec->kind == JoinKind::kNullAwareAnti && !any_null_safe) {
              // NULL probe keys yield UNKNOWN under NOT IN when build != empty,
              // whereas unmatchable NaN yields false -> true -> emit row.
              const ExtractedJoinKey probe_key = ExtractJoinKey(
                  prow, probe_cols, PipelineJoinHashIndex::KeyMode::kBytes,
                  ValueType::kNull, &key_scratch, ns, any_null_safe);
              if (probe_key.has_non_safe_null && build_total_rows > 0) {
                continue;
              }
            }
            EmitUnmatchedProbeTuple(*spec, prow, ppos, out);
          }
        }
        continue;
      }

      if (draining_unmatched_build) {
        const size_t null_probe_w = spec->build_left
                                        ? spec->right_schema.ColumnCount()
                                        : spec->left_schema.ColumnCount();
        size_t drain_iter = 0;
        while (out->Size() < max_rows &&
               unmatched_build_cursor < slice_build_rows.size()) {
          if ((drain_iter++ & 4095U) == 0) {
            RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
          }
          const size_t bi = unmatched_build_cursor++;
          if (slice_build_matched[bi] == 0) {
            AppendNullPaddedRow(
                out, slice_build_rows[bi], null_probe_w,
                /*null_on_left=*/!spec->build_left,
                spec->build_left ? slice_build_positions[bi] : RowPosition());
          }
        }
        if (unmatched_build_cursor < slice_build_rows.size()) {
          return Status::kSuccess;
        }
        // Finished this build slice. Either load next slice or finish
        // partition!
        if (!build_eof) {
          if (!out->Empty()) {
            return Status::kSuccess;
          }
          RETURN_IF_FAIL(LoadNextBuildSlice());
          if (!slice_build_rows.empty()) {
            continue;
          }
        }
        // Check if unmatched probe rows need final pass (skew Left/Full/Anti).
        if (chunked_skew_mode &&
            ShouldKeepProbeOnlyUnmatched(spec->kind, spec->build_left) &&
            probe_seg != kInvalidSpillSegmentId) {
          probe_reader = std::make_unique<SpillSegmentReader>(
              spill_store, probe_seg, io_buf_bytes);
          RETURN_IF_FAIL(probe_reader->Open());
          active_probe_chunk.Reset();
          probe_row_in_chunk = 0;
          probe_global_idx = 0;
          probe_pass_eof = false;
          emitting_unmatched_probe_pass = true;
          continue;
        }
        finished = true;
        return Status::kSuccess;
      }

      // Probe pass against active `slice_build_rows`:
      size_t probe_iter = 0;
      while (out->Size() < max_rows) {
        if ((probe_iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        }
        if (!probe_state.active) {
          while (probe_row_in_chunk >= active_probe_chunk.Size()) {
            if (probe_pass_eof || !probe_reader) {
              probe_pass_eof = true;
              break;
            }
            if (!out->Empty()) {
              return Status::kSuccess;
            }
            ASSIGN_OR_RETURN(bool, has, ReadProbeFrame());
            if (!has) {
              probe_pass_eof = true;
              break;
            }
            probe_row_in_chunk = 0;
          }
          if (probe_pass_eof) {
            if (ShouldKeepBuildOnlyUnmatched(spec->kind, spec->build_left)) {
              draining_unmatched_build = true;
              break;
            }
            if (!build_eof) {
              if (!out->Empty()) {
                return Status::kSuccess;
              }
              RETURN_IF_FAIL(LoadNextBuildSlice());
              if (!slice_build_rows.empty()) {
                continue;
              }
            }
            if (chunked_skew_mode &&
                ShouldKeepProbeOnlyUnmatched(spec->kind, spec->build_left) &&
                probe_seg != kInvalidSpillSegmentId) {
              probe_reader = std::make_unique<SpillSegmentReader>(
                  spill_store, probe_seg, io_buf_bytes);
              RETURN_IF_FAIL(probe_reader->Open());
              active_probe_chunk.Reset();
              probe_row_in_chunk = 0;
              probe_global_idx = 0;
              probe_pass_eof = false;
              emitting_unmatched_probe_pass = true;
              break;
            }
            finished = true;
            return Status::kSuccess;
          }

          if (probe_global_idx >= probe_row_count) {
            return StatusError(StatusCode::kCorrupt,
                               "spill join probe row count mismatch");
          }
          probe_state.row = active_probe_chunk.RowAt(probe_row_in_chunk);
          probe_state.pos = active_probe_chunk.PositionAt(probe_row_in_chunk);
          probe_state.gidx = probe_global_idx++;
          ++probe_row_in_chunk;

          bool promoted_ci = false;
          for (size_t i = 0; i < probe_cols.size(); ++i) {
            const slot_t c = probe_cols[i];
            if (i < slice_key_ci.size() && slice_key_ci[i] == 0U &&
                c < probe_state.row.Count() && !probe_state.row[c].IsNull() &&
                probe_state.row[c].IsCaseInsensitive()) {
              slice_key_ci[i] = 1;
              promoted_ci = true;
            }
          }
          if (promoted_ci &&
              key_mode == PipelineJoinHashIndex::KeyMode::kBytes) {
            const std::vector<slot_t>& build_cols =
                spec->build_left ? spec->left_cols : spec->right_cols;
            slice_index.Init(key_mode, slice_build_rows.size());
            for (size_t i = slice_build_rows.size(); i > 0; --i) {
              if (((slice_build_rows.size() - i) & 4095U) == 0) {
                RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
              }
              const size_t idx = i - 1;
              const ExtractedJoinKey bk = ExtractJoinKey(
                  slice_build_rows[idx], build_cols, key_mode, int_key_type,
                  &key_scratch, ns, any_null_safe, &slice_key_ci);
              if (bk.valid) {
                slice_index.Insert(bk.hash, bk.int_key, key_scratch, idx);
              }
            }
          }

          const ExtractedJoinKey pk = ExtractJoinKey(
              probe_state.row, probe_cols, key_mode, int_key_type, &key_scratch,
              ns, any_null_safe, &slice_key_ci);
          probe_state.active = true;
          probe_state.matched_any = false;
          probe_state.has_non_safe_null = pk.has_non_safe_null;
          probe_state.next_entry =
              pk.valid ? slice_index.Find(pk.hash, pk.int_key, key_scratch)
                       : PipelineJoinHashIndex::kNil;
        }

        RETURN_IF_FAIL(StepActiveProbeRow(
            *spec, slice_index, slice_build_rows, slice_build_positions,
            &slice_build_matched, chunked_skew_mode, build_total_rows,
            &probe_matched_bits, &probe_state, out, max_rows));
      }
    }
    return Status::kSuccess;
  }
};

struct OocAdaptiveHashProbeSource::HybridGraceProbeState {
  std::vector<std::unique_ptr<SpillSegmentWriter>> p_writers;
  std::vector<DataChunk> p_chunks;
  std::vector<size_t> p_chunk_bytes;
  std::vector<uint64_t> p_row_counts;
  std::vector<uint64_t> p_est_bytes;
  size_t total_chunk_bytes{0};
  size_t batch_cap{kGraceWriteBatchBytes};
  size_t total_cap{kGraceWriteBatchBytes * 64};
  std::string codec_scratch;
  bool draining_p0_unmatched{false};
  size_t p0_unmatched_idx{0};

  ~HybridGraceProbeState() {
    for (auto& w : p_writers) {
      if (w != nullptr) {
        w->Abort();
      }
    }
    p_writers.clear();
    p_chunks.clear();
  }
};

struct alignas(64) OocAdaptiveHashProbeSource::ParallelProbeWorkerState {
  std::vector<std::shared_ptr<PipelineOperator>> probe_ops;
  DataChunk active_probe_chunk;
  DataChunk scratch_chunk;
  size_t active_probe_row{0};
  size_t batch_chain_cursor{PipelineJoinHashIndex::kNil};
  std::vector<uint32_t> probe_match_indices;
  std::vector<uint32_t> build_match_indices;
  bool probe_eof{false};
  ActiveProbeRowState probe_state;
  std::string key_scratch;
};

OocAdaptiveHashProbeSource::OocAdaptiveHashProbeSource(
    std::shared_ptr<OocHashJoinContext> join_ctx,
    std::shared_ptr<PipelineSource> probe_source,
    std::vector<std::shared_ptr<PipelineOperator>> probe_ops, std::string label)
    : join_ctx_(std::move(join_ctx)),
      probe_source_(std::move(probe_source)),
      probe_ops_(std::move(probe_ops)),
      label_(std::move(label)) {}

OocAdaptiveHashProbeSource::~OocAdaptiveHashProbeSource() {
  hybrid_state_.reset();
  parallel_workers_.clear();
  active_pair_cursor_.reset();
  CleanupGracePairs();
  if (grant_cache_.has_value()) {
    grant_cache_->ReleaseAll();
  }
  consumer_guard_.reset();
  if (join_ctx_ != nullptr) {
    join_ctx_->ReleaseResidentMemory();
  }
}

void OocAdaptiveHashProbeSource::CleanupGracePairs() noexcept {
  if (join_ctx_) {
    for (const PendingJoinPair& p : pending_pairs_) {
      for (const SpillSegmentId seg : p.build_segs) {
        SpillStore::DropSegmentIfAlive(join_ctx_->spill_store,
                                       join_ctx_->spill_store_alive, seg);
      }
      SpillStore::DropSegmentIfAlive(join_ctx_->spill_store,
                                     join_ctx_->spill_store_alive, p.probe_seg);
    }
  }
  pending_pairs_.clear();
}

Status OocAdaptiveHashProbeSource::PullNextProbeChunk(PipelineContext* ctx,
                                                      DataChunk* out) {
  out->Reset();
  filtered_probe_active_ = false;
  if (join_ctx_->semi_intake_completed &&
      join_ctx_->reduced_probe_store != nullptr) {
    size_t pull_iter = 0;
    while (!probe_eof_) {
      if ((pull_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(CheckJoinCancel(ctx));
      }
      DataChunk cur;
      ASSIGN_OR_RETURN(bool, has,
                       join_ctx_->reduced_probe_store->NextChunk(&cur));
      if (!has) {
        probe_eof_ = true;
        break;
      }
      if (!cur.Empty()) {
        *out = std::move(cur);
        return Status::kSuccess;
      }
    }
    return Status::kSuccess;
  }
  size_t pull_iter = 0;
  while (!probe_eof_) {
    if ((pull_iter++ & 4095U) == 0) {
      RETURN_IF_FAIL(CheckJoinCancel(ctx));
    }
    DataChunk raw;
    ASSIGN_OR_RETURN(bool, has, probe_source_->NextBatch(ctx, &raw));
    if (!has) {
      probe_eof_ = true;
      break;
    }
    DataChunk cur = std::move(raw);
    DataChunk next;
    for (size_t i = 0; i < probe_ops_.size(); ++i) {
      if (cur.Empty()) {
        break;
      }
      if (i == filtered_probe_filter_idx_ && StartFilteredProbe(cur)) {
        break;
      }
      if (probe_ops_[i]->IsPassThrough()) {
        continue;
      }
      next.Reset();
      bool op_exhausted = false;
      bool passed_through = false;
      RETURN_IF_FAIL(probe_ops_[i]->ProcessPassThrough(
          ctx, cur, &next, &op_exhausted, &passed_through));
      if (!passed_through) {
        // Swap so `next` keeps the consumed chunk's storage for the next
        // operator's `Reset` reuse path instead of moving into a husk.
        std::swap(cur, next);
      }
      if (op_exhausted) {
        probe_eof_ = true;
      }
    }
    if (!cur.Empty()) {
      *out = std::move(cur);
      return Status::kSuccess;
    }
  }
  return Status::kSuccess;
}

void OocAdaptiveHashProbeSource::EnableFilteredProbe() {
  const auto& state = *join_ctx_;
  const auto& spec = state.spec;
  const auto& schema = spec.build_left ? spec.right_schema : spec.left_schema;
  const auto& keys = spec.build_left ? spec.right_cols : spec.left_cols;
  const bool exact_filter =
      state.runtime_filter && state.runtime_filter->PartCount() == 1 &&
      state.runtime_filter->Has(RuntimeFilterKind::kExactSet);
  if (state.spilled || !state.finalized || spec.kind != JoinKind::kInner ||
      state.any_null_safe || spec.residual_predicate ||
      (state.runtime_filter && !exact_filter) ||
      state.small_build_runtime_filter || keys.size() != 1 ||
      keys.front() >= schema.ColumnCount() || probe_ops_.empty() ||
      !BytecodeEnabled()) {
    return;
  }
  const auto& key_col = schema.GetColumn(keys[0]);
  const bool int_or_date_key =
      state.key_mode == PipelineJoinHashIndex::KeyMode::kInt64 &&
      (state.int_key_type == ValueType::kInt64 ||
       state.int_key_type == ValueType::kDate) &&
      !key_col.IsUnsigned() && key_col.Type() == state.int_key_type;
  const bool varchar_key =
      state.key_mode == PipelineJoinHashIndex::KeyMode::kBytes &&
      key_col.Type() == ValueType::kVarChar && state.build_key_ci.size() == 1;
  if (!int_or_date_key && !varchar_key) {
    return;
  }
  const char* option =
      ::tinylamb::platform::GetEnv("TINYLAMB_FILTER_HASH_PROBE");
  const std::string_view mode = option != nullptr ? option : "auto";
  if (mode == "off" || mode == "0" || mode == "false") {
    return;
  }
  size_t filter_idx = probe_ops_.size();
  const FilterOp* filter = nullptr;
  std::vector<slot_t> raw_slots(schema.ColumnCount());
  std::iota(raw_slots.begin(), raw_slots.end(), slot_t{0});
  while (filter_idx > 0) {
    const auto* op = probe_ops_[--filter_idx].get();
    filter = dynamic_cast<const FilterOp*>(op);
    if (filter != nullptr) {
      break;
    }
    if (dynamic_cast<const RenameOp*>(op) != nullptr) {
      continue;
    }
    const auto* project = dynamic_cast<const ProjectOp*>(op);
    if (project == nullptr) {
      return;
    }
    std::vector<slot_t> project_slots;
    project_slots.reserve(project->Expressions().size());
    for (const auto& item : project->Expressions()) {
      if (!item.expression ||
          item.expression->Type() != TypeTag::kColumnValue) {
        return;
      }
      const auto offset = project->InputSchema().Offset(
          item.expression->AsColumnValue().GetColumnName());
      if (offset < 0) {
        return;
      }
      project_slots.push_back(static_cast<slot_t>(offset));
    }
    for (slot_t& slot : raw_slots) {
      if (slot >= project_slots.size()) {
        return;
      }
      slot = project_slots[slot];
    }
  }
  if (filter == nullptr) {
    return;
  }
  const auto& input = filter->InputSchema();
  for (size_t i = 0; i < raw_slots.size(); ++i) {
    if (raw_slots[i] >= input.ColumnCount() ||
        input.GetColumn(raw_slots[i]).Type() != schema.GetColumn(i).Type()) {
      return;
    }
  }
  const slot_t key = raw_slots[keys[0]];
  const auto& raw_key = input.GetColumn(key);
  if (int_or_date_key) {
    if (raw_key.IsUnsigned() || raw_key.Type() != state.int_key_type) {
      return;
    }
  } else if (raw_key.Type() != ValueType::kVarChar) {
    return;
  }
  Expression predicate = filter->Predicate();
  if (predicate && predicate->Type() == TypeTag::kBinaryExp &&
      predicate->AsBinaryExpression().Op() == BinaryOperation::kAnd) {
    const auto& parts = predicate->AsBinaryExpression();
    const auto key_not_null = [&](const Expression& expr) {
      return expr && expr->Type() == TypeTag::kUnaryExp &&
             expr->AsUnaryExpression().Op() == UnaryOperation::kIsNotNull &&
             expr->AsUnaryExpression().Child() &&
             expr->AsUnaryExpression().Child()->Type() ==
                 TypeTag::kColumnValue &&
             input.Offset(expr->AsUnaryExpression()
                              .Child()
                              ->AsColumnValue()
                              .GetColumnName()) == key;
    };
    if (key_not_null(parts.Left())) {
      predicate = parts.Right();
    } else if (key_not_null(parts.Right())) {
      predicate = parts.Left();
    }
  }
  const auto pred =
      relational_detail::TryCompileSimpleCompare(predicate, input);
  if (!pred || !pred->int_payload || pred->column_payload ||
      (pred->constant.type != ValueType::kInt64 &&
       pred->constant.type != ValueType::kDate) ||
      pred->constant.IsUnsigned() || !IsComparison(pred->op) ||
      input.GetColumn(pred->column).IsUnsigned() ||
      input.GetColumn(pred->column).Type() != pred->constant.type) {
    return;
  }
  filtered_probe_predicate_ = {.column = pred->column,
                               .key = key,
                               .operation = pred->op,
                               .constant = pred->int_constant};
  filtered_probe_input_ = &input;
  filtered_probe_filter_idx_ = filter_idx;
  filtered_probe_output_slots_ = std::move(raw_slots);
  filtered_probe_exact_runtime_filter_ = exact_filter;
  if (mode == "direct") {
    forced_probe_mode_ = FilteredHashProbe::Mode::kDirect;
  } else if (mode == "compact") {
    forced_probe_mode_ = FilteredHashProbe::Mode::kCompact;
  }
}

bool OocAdaptiveHashProbeSource::StartFilteredProbe(const DataChunk& batch) {
  if (!filtered_probe_predicate_ || batch.Size() > kDefaultVectorSize) {
    return false;
  }
  const auto& pred = *filtered_probe_predicate_;
  const ValueType filter_type =
      filtered_probe_input_->GetColumn(pred.column).Type();
  const auto valid_int_col = [&](slot_t slot, ValueType expected_type) {
    const auto& column = batch.ColumnAt(slot);
    const auto& zone = batch.ZoneMapAt(slot);
    return column.Type() == expected_type && !column.IsUnsigned() &&
           !column.IsHeterogeneous() && zone.Initialized() &&
           zone.NullCount() == 0;
  };
  const Value filter_const = filter_type == ValueType::kDate
                                 ? Value::DateFromDays(pred.constant)
                                 : Value(pred.constant);
  if (!batch.HasLayout(*filtered_probe_input_) ||
      !valid_int_col(pred.column, filter_type) ||
      !batch.ZoneMapAt(pred.column).MayMatch(pred.operation, filter_const)) {
    return false;
  }
  if (join_ctx_->key_mode == PipelineJoinHashIndex::KeyMode::kBytes) {
    const ColumnVector& key_col = batch.ColumnAt(pred.key);
    if (key_col.Type() != ValueType::kVarChar || key_col.IsHeterogeneous() ||
        key_col.HasMixedCollation() ||
        key_col.StringData().size() < batch.Size()) {
      return false;
    }
    if (key_col.ColumnCollation() == Collation::kCaseInsensitive &&
        (join_ctx_->build_key_ci.empty() || join_ctx_->build_key_ci[0] == 0U)) {
      return false;
    }
    constexpr size_t kCompileAfterRows = 65536;
    if (!forced_probe_mode_ && filtered_probe_rows_seen_ < kCompileAfterRows) {
      filtered_probe_rows_seen_ += batch.Size();
      return false;
    }
    filtered_probe_active_ = true;
    ++direct_probe_batches_;
    return true;
  }
  if (!valid_int_col(pred.key, join_ctx_->int_key_type)) {
    return false;
  }
  constexpr size_t kCompileAfterRows = 65536;
  if (!forced_probe_mode_ && filtered_probe_rows_seen_ < kCompileAfterRows) {
    filtered_probe_rows_seen_ += batch.Size();
    return false;
  }
  const auto* filter = batch.ColumnAt(pred.column).IntegerData().data();
  const auto* join_keys = batch.ColumnAt(pred.key).IntegerData().data();
  const auto& index = join_ctx_->hash_index;
  using Mode = FilteredHashProbe::Mode;
  const Mode mode = forced_probe_mode_ ? *forced_probe_mode_
                                       : FilteredHashProbe::ChooseMode(
                                             index, filter, batch.Size(),
                                             pred.operation, pred.constant);
  auto& kernel =
      mode == Mode::kDirect ? direct_probe_kernel_ : compact_probe_kernel_;
  if (!kernel) {
    kernel = mode == Mode::kDirect
                 ? JitInt64Kernels::CompileFilterHashProbe(pred.operation)
                 : JitInt64Kernels::CompileFilter(pred.operation);
    if (!kernel) {
      filtered_probe_predicate_.reset();
      return false;
    }
  }
  filtered_probe_.Start(mode, *kernel, index, filter, join_keys, batch.Size(),
                        pred.constant);
  filtered_probe_active_ = true;
  if (mode == Mode::kDirect) {
    ++direct_probe_batches_;
  } else {
    ++compact_probe_batches_;
  }
  return true;
}

Status OocAdaptiveHashProbeSource::OpenHybridGraceProbe(PipelineContext* ctx) {
  const size_t fanout = join_ctx_->build_buckets.size();
  const size_t active_budget = join_ctx_->planned_budget_bytes > 0
                                   ? join_ctx_->planned_budget_bytes
                                   : ctx->OperatorBudgetBytes();
  const size_t wbuf = GraceWriterBufferBytesFor(
      active_budget, fanout,
      GraceSerialIoBufferBytesFor(active_budget,
                                  join_ctx_->serial_io_buf_bytes));
  auto hs = std::make_unique<HybridGraceProbeState>();
  hs->batch_cap = GraceWriteBatchBytesFor(active_budget, fanout);
  hs->total_cap = GraceTotalStagingCapFor(active_budget);
  hs->p_writers.resize(fanout);
  hs->p_chunks.resize(fanout);
  hs->p_chunk_bytes.assign(fanout, 0);
  hs->p_row_counts.assign(fanout, 0);
  hs->p_est_bytes.assign(fanout, 0);
  for (size_t b = 1; b < fanout; ++b) {
    hs->p_writers[b] =
        std::make_unique<SpillSegmentWriter>(&ctx->spill_store, wbuf);
  }
  hybrid_state_ = std::move(hs);
  return Status::kSuccess;
}

Status OocAdaptiveHashProbeSource::FinishHybridGracePartitioning(
    PipelineContext* ctx) {
  if (hybrid_state_ == nullptr) {
    return Status::kSuccess;
  }
  const OocHashJoinSpec& spec = join_ctx_->spec;
  const size_t fanout = join_ctx_->build_buckets.size();
  QueryMemoryGrant::LocalBatchCache* cache_ptr =
      grant_cache_.has_value() ? &*grant_cache_ : nullptr;
  std::vector<SpillSegmentId> finished_probe_segs(fanout,
                                                  kInvalidSpillSegmentId);
  struct ProbeSegGuard {
    SpillStore* store{nullptr};
    std::vector<SpillSegmentId>* segs{nullptr};
    bool committed{false};
    ProbeSegGuard(SpillStore* s, std::vector<SpillSegmentId>* sg)
        : store(s), segs(sg) {}
    ProbeSegGuard(const ProbeSegGuard&) = delete;
    ProbeSegGuard& operator=(const ProbeSegGuard&) = delete;
    ProbeSegGuard(ProbeSegGuard&&) = delete;
    ProbeSegGuard& operator=(ProbeSegGuard&&) = delete;
    ~ProbeSegGuard() {
      if (!committed && store != nullptr && segs != nullptr) {
        for (SpillSegmentId seg : *segs) {
          if (seg != kInvalidSpillSegmentId) {
            store->DropSegment(seg);
          }
        }
      }
    }
  } probe_seg_guard(&ctx->spill_store, &finished_probe_segs);

  for (size_t b = 1; b < fanout; ++b) {
    RETURN_IF_FAIL(FlushGraceBucket(
        b, hybrid_state_->p_writers, hybrid_state_->p_chunks,
        hybrid_state_->p_chunk_bytes, &hybrid_state_->total_chunk_bytes,
        cache_ptr, &hybrid_state_->codec_scratch));
    const OocBuildSpillBucket& bb = join_ctx_->build_buckets[b];
    if (hybrid_state_->p_row_counts[b] == 0) {
      hybrid_state_->p_writers[b]->Abort();
      continue;
    }
    if (bb.row_count == 0 &&
        !ShouldKeepProbeOnlyUnmatched(spec.kind, spec.build_left)) {
      hybrid_state_->p_writers[b]->Abort();
      continue;
    }
    ASSIGN_OR_RETURN(SpillSegmentId, pseg,
                     hybrid_state_->p_writers[b]->Finish(false));
    finished_probe_segs[b] = pseg;
  }

  RETURN_IF_FAIL(
      RunAllocSafe([&]() { ReserveGeometric(pending_pairs_, fanout); },
                   "Grace hash join pending_pairs_ out of memory",
                   StatusCode::kMemoryLimitExceeded,
                   "Grace hash join pending_pairs_ buffer is too large"));
  for (size_t b = 1; b < fanout; ++b) {
    OocBuildSpillBucket& bb = join_ctx_->build_buckets[b];
    if (hybrid_state_->p_row_counts[b] == 0) {
      if (bb.row_count > 0 &&
          ShouldKeepBuildOnlyUnmatched(spec.kind, spec.build_left)) {
        pending_pairs_.push_back(PendingJoinPair{
            .build_segs = std::move(bb.segment_ids),
            .build_rows = bb.row_count,
            .build_bytes = bb.estimated_bytes,
            .build_parent_bytes = join_ctx_->total_build_bytes,
            .probe_seg = kInvalidSpillSegmentId,
            .probe_rows = 0,
            .probe_bytes = 0,
            .depth = 0,
            .bit_offset = join_ctx_->root_fanout_bits,
        });
        bb.segment_ids.clear();
      } else {
        for (const SpillSegmentId seg : bb.segment_ids) {
          if (seg != kInvalidSpillSegmentId) {
            ctx->spill_store.DropSegment(seg);
          }
        }
        bb.segment_ids.clear();
      }
      continue;
    }
    if (bb.row_count == 0) {
      if (ShouldKeepProbeOnlyUnmatched(spec.kind, spec.build_left)) {
        pending_pairs_.push_back(PendingJoinPair{
            .build_segs = {},
            .build_rows = 0,
            .build_bytes = 0,
            .build_parent_bytes = join_ctx_->total_build_bytes,
            .probe_seg = finished_probe_segs[b],
            .probe_rows = hybrid_state_->p_row_counts[b],
            .probe_bytes = hybrid_state_->p_est_bytes[b],
            .depth = 0,
            .bit_offset = join_ctx_->root_fanout_bits,
        });
        finished_probe_segs[b] = kInvalidSpillSegmentId;
      }
      continue;
    }
    pending_pairs_.push_back(PendingJoinPair{
        .build_segs = std::move(bb.segment_ids),
        .build_rows = bb.row_count,
        .build_bytes = bb.estimated_bytes,
        .build_parent_bytes = join_ctx_->total_build_bytes,
        .probe_seg = finished_probe_segs[b],
        .probe_rows = hybrid_state_->p_row_counts[b],
        .probe_bytes = hybrid_state_->p_est_bytes[b],
        .depth = 0,
        .bit_offset = join_ctx_->root_fanout_bits,
    });
    bb.segment_ids.clear();
    finished_probe_segs[b] = kInvalidSpillSegmentId;
  }
  probe_seg_guard.committed = true;
  hybrid_state_.reset();
  if (cache_ptr != nullptr) {
    cache_ptr->ReleaseAll();
  }
  // Free partition 0's resident memory BEFORE Grace partitions 1..F-1 load.
  join_ctx_->ReleaseResidentMemory();
  return Status::kSuccess;
}

Status OocAdaptiveHashProbeSource::PrepareGracePartitions(
    PipelineContext* ctx) {
  if (ctx == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "spilled hash join requires a pipeline context");
  }
  const OocHashJoinSpec& spec = join_ctx_->spec;
  if (spec.kind == JoinKind::kNullAwareAnti && join_ctx_->build_has_null_key) {
    // Drop all build buckets immediately: NOT IN with NULL returns 0 rows.
    for (OocBuildSpillBucket& b : join_ctx_->build_buckets) {
      for (const SpillSegmentId seg : b.segment_ids) {
        if (seg != kInvalidSpillSegmentId) {
          ctx->spill_store.DropSegment(seg);
        }
      }
      b.segment_ids.clear();
    }
    probe_eof_ = true;
    return Status::kSuccess;
  }

  const size_t fanout = join_ctx_->build_buckets.size();
  // OperatorBudgetBytes() already returns a capped per-operator slice (an
  // unlimited grant gets pool_max / (4 * active consumers), a limited grant
  // its fair share), never the whole query pool. GraceWriterBufferBytesFor
  // further divides by fanout before sizing each writer, so the fanout writer
  // buffers together stay within that slice -- do not substitute a raw pool
  // total here or N writers would each size off the entire pool.
  const size_t active_budget = join_ctx_->planned_budget_bytes > 0
                                   ? join_ctx_->planned_budget_bytes
                                   : ctx->OperatorBudgetBytes();
  const size_t wbuf = GraceWriterBufferBytesFor(
      active_budget, fanout,
      GraceSerialIoBufferBytesFor(active_budget,
                                  join_ctx_->serial_io_buf_bytes));
  const size_t batch_cap = GraceWriteBatchBytesFor(active_budget, fanout);
  const size_t total_cap = GraceTotalStagingCapFor(active_budget);
  QueryMemoryGrant::LocalBatchCache* cache_ptr =
      grant_cache_.has_value() ? &*grant_cache_ : nullptr;
  struct CacheReleaseGuard {
    QueryMemoryGrant::LocalBatchCache* cache{nullptr};
    explicit CacheReleaseGuard(QueryMemoryGrant::LocalBatchCache* c)
        : cache(c) {}
    CacheReleaseGuard(const CacheReleaseGuard&) = delete;
    CacheReleaseGuard& operator=(const CacheReleaseGuard&) = delete;
    CacheReleaseGuard(CacheReleaseGuard&&) = delete;
    CacheReleaseGuard& operator=(CacheReleaseGuard&&) = delete;
    ~CacheReleaseGuard() {
      if (cache != nullptr) {
        cache->ReleaseAll();
      }
    }
  } cache_release_guard(cache_ptr);
  std::vector<std::unique_ptr<SpillSegmentWriter>> p_writers(fanout);
  std::vector<DataChunk> p_chunks(fanout);
  std::vector<size_t> p_chunk_bytes(fanout, 0);
  std::vector<uint64_t> p_row_counts(fanout, 0);
  std::vector<uint64_t> p_est_bytes(fanout, 0);
  size_t total_chunk_bytes = 0;
  std::string scratch;

  for (size_t b = 0; b < fanout; ++b) {
    p_writers[b] =
        std::make_unique<SpillSegmentWriter>(&ctx->spill_store, wbuf);
  }

  const std::vector<slot_t>& probe_cols =
      spec.build_left ? spec.right_cols : spec.left_cols;
  const std::vector<bool>* ns =
      join_ctx_->any_null_safe ? &spec.key_null_safe : nullptr;

  DataChunk batch;
  while (true) {
    RETURN_IF_FAIL(ctx->CheckCancelled());
    RETURN_IF_FAIL(PullNextProbeChunk(ctx, &batch));
    if (batch.Empty()) {
      break;
    }
    for (size_t r = 0; r < batch.Size(); ++r) {
      if (r > 0 && (r & 4095U) == 0) {
        RETURN_IF_FAIL(CheckJoinCancel(ctx));
      }
      Row row = batch.RowAt(r);
      const RowPosition pos = batch.PositionAt(r);
      const uint64_t h = PartitionHashForRow(
          row, probe_cols, ns, join_ctx_->any_null_safe, &key_scratch_);
      const uint32_t bucket = RecursivePartitioner::RadixBucket(
          h, /*depth=*/0, join_ctx_->root_fanout_bits);
      const size_t rb = EstimateRowMemoryBytes(row) + sizeof(RowPosition);
      RETURN_IF_FAIL(AppendToGraceBuckets(
          p_writers, p_chunks, p_chunk_bytes, p_row_counts, p_est_bytes,
          &total_chunk_bytes, batch_cap, total_cap, cache_ptr, bucket,
          std::move(row), pos, rb, &scratch));
    }
  }

  std::vector<SpillSegmentId> finished_probe_segs(fanout,
                                                  kInvalidSpillSegmentId);
  struct ProbeSegGuard {
    SpillStore* store{nullptr};
    std::vector<SpillSegmentId>* segs{nullptr};
    bool committed{false};
    ProbeSegGuard(SpillStore* s, std::vector<SpillSegmentId>* sg)
        : store(s), segs(sg) {}
    ProbeSegGuard(const ProbeSegGuard&) = delete;
    ProbeSegGuard& operator=(const ProbeSegGuard&) = delete;
    ProbeSegGuard(ProbeSegGuard&&) = delete;
    ProbeSegGuard& operator=(ProbeSegGuard&&) = delete;
    ~ProbeSegGuard() {
      if (!committed && store != nullptr && segs != nullptr) {
        for (SpillSegmentId seg : *segs) {
          if (seg != kInvalidSpillSegmentId) {
            store->DropSegment(seg);
          }
        }
      }
    }
  } probe_seg_guard(&ctx->spill_store, &finished_probe_segs);

  for (size_t b = 0; b < fanout; ++b) {
    RETURN_IF_FAIL(FlushGraceBucket(b, p_writers, p_chunks, p_chunk_bytes,
                                    &total_chunk_bytes, cache_ptr, &scratch));
    const OocBuildSpillBucket& bb = join_ctx_->build_buckets[b];
    if (p_row_counts[b] == 0) {
      p_writers[b]->Abort();
      continue;
    }
    if (bb.row_count == 0 &&
        !ShouldKeepProbeOnlyUnmatched(spec.kind, spec.build_left)) {
      p_writers[b]->Abort();
      continue;
    }
    ASSIGN_OR_RETURN(SpillSegmentId, pseg, p_writers[b]->Finish(false));
    finished_probe_segs[b] = pseg;
  }

  RETURN_IF_FAIL(
      RunAllocSafe([&]() { ReserveGeometric(pending_pairs_, fanout); },
                   "Grace hash join pending_pairs_ out of memory",
                   StatusCode::kMemoryLimitExceeded,
                   "Grace hash join pending_pairs_ buffer is too large"));
  for (size_t b = 0; b < fanout; ++b) {
    OocBuildSpillBucket& bb = join_ctx_->build_buckets[b];
    if (p_row_counts[b] == 0) {
      if (bb.row_count > 0 &&
          ShouldKeepBuildOnlyUnmatched(spec.kind, spec.build_left)) {
        pending_pairs_.push_back(PendingJoinPair{
            .build_segs = std::move(bb.segment_ids),
            .build_rows = bb.row_count,
            .build_bytes = bb.estimated_bytes,
            .build_parent_bytes = join_ctx_->total_build_bytes,
            .probe_seg = kInvalidSpillSegmentId,
            .probe_rows = 0,
            .probe_bytes = 0,
            .depth = 0,
            .bit_offset = join_ctx_->root_fanout_bits,
        });
        bb.segment_ids.clear();
      } else {
        for (const SpillSegmentId seg : bb.segment_ids) {
          if (seg != kInvalidSpillSegmentId) {
            ctx->spill_store.DropSegment(seg);
          }
        }
        bb.segment_ids.clear();
      }
      continue;
    }
    if (bb.row_count == 0) {
      if (ShouldKeepProbeOnlyUnmatched(spec.kind, spec.build_left)) {
        pending_pairs_.push_back(PendingJoinPair{
            .build_segs = {},
            .build_rows = 0,
            .build_bytes = 0,
            .build_parent_bytes = join_ctx_->total_build_bytes,
            .probe_seg = finished_probe_segs[b],
            .probe_rows = p_row_counts[b],
            .probe_bytes = p_est_bytes[b],
            .depth = 0,
            .bit_offset = join_ctx_->root_fanout_bits,
        });
        finished_probe_segs[b] = kInvalidSpillSegmentId;
      }
      continue;
    }
    pending_pairs_.push_back(PendingJoinPair{
        .build_segs = std::move(bb.segment_ids),
        .build_rows = bb.row_count,
        .build_bytes = bb.estimated_bytes,
        .build_parent_bytes = join_ctx_->total_build_bytes,
        .probe_seg = finished_probe_segs[b],
        .probe_rows = p_row_counts[b],
        .probe_bytes = p_est_bytes[b],
        .depth = 0,
        .bit_offset = join_ctx_->root_fanout_bits,
    });
    bb.segment_ids.clear();
    finished_probe_segs[b] = kInvalidSpillSegmentId;
  }
  probe_seg_guard.committed = true;
  return Status::kSuccess;
}

Status OocAdaptiveHashProbeSource::OpenNextPartitionPair(PipelineContext* ctx,
                                                         PendingJoinPair pair) {
  QueryMemoryGrant::LocalBatchCache* cache_ptr =
      grant_cache_.has_value() ? &*grant_cache_ : nullptr;
  if (cache_ptr != nullptr) {
    cache_ptr->ReleaseAll();
  }
  const size_t operator_budget = join_ctx_->planned_budget_bytes > 0
                                     ? join_ctx_->planned_budget_bytes
                                     : ctx->OperatorBudgetBytes();
  size_t budget = operator_budget;
  const bool grant_limited = ctx->grant.GrantedBytes() > 0;
  if (grant_limited) {
    const size_t avail =
        ctx->grant.GrantedBytes() > ctx->grant.UsedBytes()
            ? (ctx->grant.GrantedBytes() - ctx->grant.UsedBytes())
            : 0;
    if (budget == 0 || avail < budget) {
      budget = avail;
    }
  }
  const size_t reader_io_buf_bytes = GraceSerialIoBufferBytesFor(
      operator_budget, join_ctx_->serial_io_buf_bytes);
  const bool has_budget = (budget > 0) || grant_limited;
  const OocHashJoinSpec& spec = join_ctx_->spec;
  const size_t est_index_bytes = EstimateJoinHashIndexBytes(pair.build_rows);
  const bool fits = !has_budget || (pair.build_rows == 0) ||
                    (pair.build_bytes + est_index_bytes <= budget);

  if (fits) {
    auto cur = std::make_unique<GracePartitionCursor>();
    cur->spill_store = &ctx->spill_store;
    cur->spec = &spec;
    cur->any_null_safe = join_ctx_->any_null_safe;
    cur->build_has_null_key = join_ctx_->build_has_null_key;
    cur->build_total_rows = join_ctx_->build_total_rows;
    cur->budget_bytes = budget;
    cur->io_buf_bytes = reader_io_buf_bytes;
    cur->build_segs = pair.build_segs;
    cur->probe_seg = pair.probe_seg;
    cur->probe_row_count = pair.probe_rows;
    cur->chunked_skew_mode = false;
    cur->grant_cache = cache_ptr;
    Status open_st = Status::kSuccess;
    if (pair.build_rows == 0) {
      cur->build_eof = true;
      cur->emitting_unmatched_probe_pass = true;
      cur->probe_reader = std::make_unique<SpillSegmentReader>(
          &ctx->spill_store, pair.probe_seg, cur->io_buf_bytes);
      open_st = cur->probe_reader->Open();
      cur->probe_pass_eof = false;
    } else {
      open_st = cur->LoadNextBuildSlice();
    }
    if (open_st.ok()) {
      // The pending pair owns its segments until the cursor is ready.
      cur->spill_store_alive = ctx->spill_store.LifetimeToken();
      pending_pairs_.pop_back();
      active_pair_cursor_ = std::move(cur);
      return Status::kSuccess;
    }
    if (open_st.GetCode() != StatusCode::kMemoryLimitExceeded ||
        pair.build_rows == 0) {
      cur->build_segs.clear();
      cur->probe_seg = kInvalidSpillSegmentId;
      return open_st;
    }
    // Actual slice+index bytes exceeded remaining grant (e.g., concurrent
    // consumer holding grant bytes). Release cursor memory without dropping
    // pair's segments and fall through to recursive split / chunked skew mode.
    cur->build_segs.clear();
    cur->probe_seg = kInvalidSpillSegmentId;
    cur.reset();
    if (cache_ptr != nullptr) {
      cache_ptr->ReleaseAll();
    }
  }

  // Recursive split vs skew fallback (`< 20%` shrink or max_depth):
  const bool insufficient_shrink =
      pair.build_parent_bytes > 0 &&
      pair.build_bytes >
          static_cast<uint64_t>(static_cast<double>(pair.build_parent_bytes) *
                                0.80);
  if (pair.depth >= kMaxGraceDepth || insufficient_shrink) {
    ProcessMemoryBudget::Global().RecordSkewFallback();
    auto cur = std::make_unique<GracePartitionCursor>();
    cur->spill_store = &ctx->spill_store;
    cur->spec = &spec;
    cur->any_null_safe = join_ctx_->any_null_safe;
    cur->build_has_null_key = join_ctx_->build_has_null_key;
    cur->build_total_rows = join_ctx_->build_total_rows;
    cur->budget_bytes = budget;
    cur->io_buf_bytes = reader_io_buf_bytes;
    cur->build_segs = pair.build_segs;
    cur->probe_seg = pair.probe_seg;
    cur->probe_row_count = pair.probe_rows;
    cur->chunked_skew_mode = true;
    cur->grant_cache = cache_ptr;
    if (ShouldKeepProbeOnlyUnmatched(spec.kind, spec.build_left) ||
        spec.kind == JoinKind::kSemi) {
      const uint64_t match_bytes =
          (pair.probe_rows / 8) +
          static_cast<uint64_t>(pair.probe_rows % 8 != 0);
      if (match_bytes > cur->probe_matched_bits.max_size()) {
        cur->build_segs.clear();
        cur->probe_seg = kInvalidSpillSegmentId;
        return StatusError(StatusCode::kTooBigData,
                           "spill join match bitmap is too large");
      }
      if (cache_ptr != nullptr && match_bytes > 0 &&
          !cache_ptr->Reserve(static_cast<size_t>(match_bytes))) {
        cur->build_segs.clear();
        cur->probe_seg = kInvalidSpillSegmentId;
        return StatusError(StatusCode::kMemoryLimitExceeded,
                           "OOC hash join: probe match bitmap grant exhausted");
      }
      cur->probe_matched_bits.assign(static_cast<size_t>(match_bytes), 0);
    }
    Status load_st = cur->LoadNextBuildSlice();
    if (!load_st.ok()) {
      cur->build_segs.clear();
      cur->probe_seg = kInvalidSpillSegmentId;
      return load_st;
    }
    // The pending pair owns its segments until the cursor is ready.
    cur->spill_store_alive = ctx->spill_store.LifetimeToken();
    pending_pairs_.pop_back();
    active_pair_cursor_ = std::move(cur);
    return Status::kSuccess;
  }

  // Recurse both build & probe partition using identical non-overlapping radix
  // bits at cumulative `pair.bit_offset`.
  const uint32_t next_depth = pair.depth + 1;
  ProcessMemoryBudget::Global().RecordPartitionDepth(next_depth);

  size_t wbuf = 16384;
  const uint32_t fbits = RecursivePartitioner::ComputeFanoutBits(budget, &wbuf);
  const size_t fanout = size_t{1} << fbits;
  const size_t batch_cap = GraceWriteBatchBytesFor(budget, fanout);
  const size_t total_cap = GraceTotalStagingCapFor(budget);

  auto partition_side = [&](std::span<const SpillSegmentId> src_segs,
                            const std::vector<slot_t>& cols,
                            std::vector<SpillSegmentId>* out_segs,
                            std::vector<uint64_t>* out_counts,
                            std::vector<uint64_t>* out_bytes) -> Status {
    return RunAllocSafeWithRollback(
        [&]() -> Status {
          out_segs->assign(fanout, kInvalidSpillSegmentId);
          out_counts->assign(fanout, 0);
          out_bytes->assign(fanout, 0);
          bool any_valid = false;
          for (const SpillSegmentId seg : src_segs) {
            if (seg != kInvalidSpillSegmentId) {
              any_valid = true;
              break;
            }
          }
          if (!any_valid) {
            return Status::kSuccess;
          }
          std::vector<std::unique_ptr<SpillSegmentWriter>> writers(fanout);
          std::vector<DataChunk> chunks(fanout);
          std::vector<size_t> cbytes(fanout, 0);
          size_t total_cbytes = 0;
          std::string scratch;
          for (size_t i = 0; i < fanout; ++i) {
            writers[i] =
                std::make_unique<SpillSegmentWriter>(&ctx->spill_store, wbuf);
          }
          const std::vector<bool>* ns =
              join_ctx_->any_null_safe ? &spec.key_null_safe : nullptr;
          DataChunk c;
          for (const SpillSegmentId src_seg : src_segs) {
            if (src_seg == kInvalidSpillSegmentId) {
              continue;
            }
            SpillSegmentReader reader(&ctx->spill_store, src_seg, wbuf);
            while (true) {
              RETURN_IF_FAIL(ctx->CheckCancelled());
              ASSIGN_OR_RETURN(bool, has, ReadDataChunk(&reader, &c, &scratch));
              if (!has) {
                break;
              }
              for (size_t r = 0; r < c.Size(); ++r) {
                if (r > 0 && (r & 4095U) == 0) {
                  RETURN_IF_FAIL(CheckJoinCancel(ctx));
                }
                Row row = c.RowAt(r);
                const RowPosition pos = c.PositionAt(r);
                const uint64_t h = PartitionHashForRow(
                    row, cols, ns, join_ctx_->any_null_safe, &key_scratch_);
                const uint32_t bk = RecursivePartitioner::RadixBucketAtOffset(
                    h, pair.bit_offset, fbits);
                const size_t rb =
                    EstimateRowMemoryBytes(row) + sizeof(RowPosition);
                RETURN_IF_FAIL(AppendToGraceBuckets(
                    writers, chunks, cbytes, *out_counts, *out_bytes,
                    &total_cbytes, batch_cap, total_cap, cache_ptr, bk,
                    std::move(row), pos, rb, &scratch));
              }
            }
          }
          for (size_t i = 0; i < fanout; ++i) {
            RETURN_IF_FAIL(FlushGraceBucket(i, writers, chunks, cbytes,
                                            &total_cbytes, cache_ptr,
                                            &scratch));
            if ((*out_counts)[i] > 0) {
              ASSIGN_OR_RETURN(SpillSegmentId, sid, writers[i]->Finish(false));
              (*out_segs)[i] = sid;
            } else {
              writers[i]->Abort();
            }
          }
          if (cache_ptr != nullptr) {
            cache_ptr->ReleaseAll();
          }
          return Status::kSuccess;
        },
        [&]() {
          if (cache_ptr != nullptr) {
            cache_ptr->ReleaseAll();
          }
        },
        "Grace hash join repartition out of memory", StatusCode::kTooBigData,
        "Grace hash join repartition buffer is too large");
  };

  const std::vector<slot_t>& bcols =
      spec.build_left ? spec.left_cols : spec.right_cols;
  const std::vector<slot_t>& pcols =
      spec.build_left ? spec.right_cols : spec.left_cols;

  std::vector<SpillSegmentId> b_segs, p_segs;
  std::vector<uint64_t> b_cnts, p_cnts, b_bytes, p_bytes;
  RETURN_IF_FAIL(
      RunAllocSafe([&]() { ReserveGeometric(pending_pairs_, fanout); },
                   "Grace hash join pending_pairs_ out of memory",
                   StatusCode::kMemoryLimitExceeded,
                   "Grace hash join pending_pairs_ buffer is too large"));
  Status st =
      partition_side(pair.build_segs, bcols, &b_segs, &b_cnts, &b_bytes);
  if (st == Status::kSuccess) {
    const std::array<SpillSegmentId, 1> probe_span{pair.probe_seg};
    st = partition_side(probe_span, pcols, &p_segs, &p_cnts, &p_bytes);
  }
  if (st != Status::kSuccess) {
    for (SpillSegmentId id : b_segs) {
      ctx->spill_store.DropSegment(id);
    }
    for (SpillSegmentId id : p_segs) {
      ctx->spill_store.DropSegment(id);
    }
    if (cache_ptr != nullptr) {
      cache_ptr->ReleaseAll();
    }
    return st;
  }
  pending_pairs_.pop_back();
  for (const SpillSegmentId seg : pair.build_segs) {
    if (seg != kInvalidSpillSegmentId) {
      ctx->spill_store.DropSegment(seg);
    }
  }
  ctx->spill_store.DropSegment(pair.probe_seg);

  for (size_t i = fanout; i > 0; --i) {
    const size_t b = i - 1;
    if (b_cnts[b] == 0 && p_cnts[b] == 0) {
      continue;
    }
    if (b_cnts[b] == 0 &&
        !ShouldKeepProbeOnlyUnmatched(spec.kind, spec.build_left)) {
      ctx->spill_store.DropSegment(p_segs[b]);
      continue;
    }
    if (p_cnts[b] == 0 &&
        !ShouldKeepBuildOnlyUnmatched(spec.kind, spec.build_left)) {
      ctx->spill_store.DropSegment(b_segs[b]);
      continue;
    }
    std::vector<SpillSegmentId> next_b_segs;
    if (b_segs[b] != kInvalidSpillSegmentId) {
      next_b_segs.push_back(b_segs[b]);
    }
    pending_pairs_.push_back(PendingJoinPair{
        .build_segs = std::move(next_b_segs),
        .build_rows = b_cnts[b],
        .build_bytes = b_bytes[b],
        .build_parent_bytes = pair.build_bytes,
        .probe_seg = p_segs[b],
        .probe_rows = p_cnts[b],
        .probe_bytes = p_bytes[b],
        .depth = next_depth,
        .bit_offset = pair.bit_offset + fbits,
    });
  }
  return Status::kSuccess;
}

Status OocAdaptiveHashProbeSource::Open(PipelineContext* ctx) {
  if (join_ctx_->spilled && ctx == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "spilled hash join requires a pipeline context");
  }
  if (opened_) {
    return Status::kSuccess;
  }
  probe_eof_ = false;
  if (!consumer_guard_.has_value()) {
    if (join_ctx_->resident_guard.has_value()) {
      consumer_guard_ = std::move(join_ctx_->resident_guard);
      join_ctx_->resident_guard.reset();
    } else if (ctx != nullptr) {
      consumer_guard_.emplace(&ctx->grant);
    }
  }
  if (join_ctx_->spec.kind == JoinKind::kInner && join_ctx_->finalized &&
      join_ctx_->build_total_rows == 0) {
    join_ctx_->probe_opened = false;
    probe_eof_ = true;
    join_ctx_->ReleaseResidentMemory();
    consumer_guard_.reset();
    opened_ = true;
    return Status::kSuccess;
  }
  join_ctx_->probe_opened = true;
  if (join_ctx_->spilled && ctx != nullptr) {
    const size_t op_budget = ctx->OperatorBudgetBytes();
    const size_t refill =
        op_budget > 0
            ? std::min<size_t>(
                  QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes,
                  std::max<size_t>(16384, op_budget / 4))
            : QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes;
    grant_cache_.emplace(&ctx->grant, refill);
  }
  if (join_ctx_->semi_intake_completed &&
      join_ctx_->reduced_probe_store != nullptr) {
    RETURN_IF_FAIL(join_ctx_->reduced_probe_store->ResetCursor());
  } else {
    const bool needs_reset =
        probe_stream_opened_ ||
        (join_ctx_->semi_intake_completed && join_ctx_->semi_probe_rescan);
    if (needs_reset) {
      if (probe_source_ == nullptr || !probe_source_->CanReset()) {
        return StatusError(
            StatusCode::kRuntimeError,
            probe_stream_opened_
                ? "cannot retry hash probe open: probe source is not resettable"
                : "semi-reduction rescan probe source is not resettable");
      }
      RETURN_IF_FAIL(probe_source_->Reset(ctx));
    }
    if (probe_source_) {
      probe_stream_opened_ = true;
      RETURN_IF_FAIL(probe_source_->Open(ctx));
    }
    for (const auto& op : probe_ops_) {
      RETURN_IF_FAIL(op->Open(ctx));
    }
  }
  if (join_ctx_->spilled) {
    if (join_ctx_->hybrid_p0_resident) {
      RETURN_IF_FAIL(OpenHybridGraceProbe(ctx));
    } else {
      RETURN_IF_FAIL(PrepareGracePartitions(ctx));
    }
  } else if (join_ctx_->spec.kind == JoinKind::kNullAwareAnti &&
             join_ctx_->build_has_null_key) {
    probe_eof_ = true;
    join_ctx_->ReleaseResidentMemory();
    consumer_guard_.reset();
  } else {
    EnableFilteredProbe();
  }
  opened_ = true;
  return Status::kSuccess;
}

bool OocAdaptiveHashProbeSource::SupportsParallelPull() const noexcept {
  if (join_ctx_ == nullptr || !join_ctx_->finalized || join_ctx_->spilled ||
      join_ctx_->semi_intake_completed || probe_source_ == nullptr ||
      !probe_source_->SupportsParallelPull()) {
    return false;
  }
  const OocHashJoinSpec& spec = join_ctx_->spec;
  if (ShouldKeepBuildOnlyUnmatched(spec.kind, spec.build_left)) {
    return false;
  }
  if (spec.residual_predicate &&
      relational_detail::ContainsQuery(spec.residual_predicate)) {
    return false;
  }
  if (!std::ranges::all_of(probe_ops_, [](const auto& op) {
        return op != nullptr && op->IsParallelSafe();
      })) {
    return false;
  }
  // If key_mode is kBytes and any probe key column could be a VARCHAR not yet
  // promoted to CI, keep serial so runtime CI rebuild stays single-threaded.
  if (join_ctx_->key_mode == PipelineJoinHashIndex::KeyMode::kBytes &&
      !join_ctx_->build_rows.empty()) {
    const Schema& pschema =
        spec.build_left ? spec.right_schema : spec.left_schema;
    const std::vector<slot_t>& pcols =
        spec.build_left ? spec.right_cols : spec.left_cols;
    for (size_t i = 0; i < pcols.size(); ++i) {
      if (i < join_ctx_->build_key_ci.size() &&
          join_ctx_->build_key_ci[i] != 0U) {
        continue;
      }
      if (pcols[i] >= pschema.ColumnCount() ||
          pschema.GetColumn(pcols[i]).Type() == ValueType::kVarChar) {
        return false;
      }
    }
  }
  return true;
}

std::optional<size_t> OocAdaptiveHashProbeSource::MaxParallelWorkers(
    PipelineContext* ctx) {
  if (!SupportsParallelPull()) {
    // Spilled Grace/Hybrid probes are serial and dynamically reserve grant
    // memory per partition slice; keep downstream blocking sinks serial when
    // a bounded grant is active so sibling worker caches cannot starve slice
    // allocation.
    if (join_ctx_ != nullptr && join_ctx_->spilled && ctx != nullptr &&
        ctx->grant.GrantedBytes() > 0 &&
        ctx->grant.GrantedBytes() < (size_t{4} << 20)) {
      return size_t{1};
    }
    return std::nullopt;
  }
  if (probe_source_ == nullptr) {
    return std::nullopt;
  }
  return probe_source_->MaxParallelWorkers(ctx);
}

Status OocAdaptiveHashProbeSource::OpenParallel(PipelineContext* ctx,
                                                size_t worker_count) {
  if (!SupportsParallelPull()) {
    return Open(ctx);
  }
  if (!consumer_guard_.has_value()) {
    if (join_ctx_->resident_guard.has_value()) {
      consumer_guard_ = std::move(join_ctx_->resident_guard);
      join_ctx_->resident_guard.reset();
    } else if (ctx != nullptr) {
      consumer_guard_.emplace(&ctx->grant);
    }
  }
  const size_t nworkers = std::max<size_t>(1, worker_count);
  parallel_workers_.clear();
  parallel_workers_.reserve(nworkers);
  for (size_t w = 0; w < nworkers; ++w) {
    parallel_workers_.push_back(std::make_unique<ParallelProbeWorkerState>());
  }
  if (join_ctx_->spec.kind == JoinKind::kInner && join_ctx_->finalized &&
      join_ctx_->build_total_rows == 0) {
    join_ctx_->probe_opened = false;
    for (auto& pw : parallel_workers_) {
      pw->probe_eof = true;
    }
    join_ctx_->ReleaseResidentMemory();
    consumer_guard_.reset();
    opened_ = true;
    return Status::kSuccess;
  }
  if (join_ctx_->spec.kind == JoinKind::kNullAwareAnti &&
      join_ctx_->build_has_null_key) {
    for (auto& pw : parallel_workers_) {
      pw->probe_eof = true;
    }
    join_ctx_->ReleaseResidentMemory();
    consumer_guard_.reset();
    opened_ = true;
    return Status::kSuccess;
  }
  join_ctx_->probe_opened = true;
  RETURN_IF_FAIL(probe_source_->OpenParallel(ctx, nworkers));
  for (const auto& op : probe_ops_) {
    bool opened_shared = false;
    for (size_t w = 0; w < nworkers; ++w) {
      if (std::unique_ptr<PipelineOperator> cloned = op->CloneForWorker();
          cloned != nullptr) {
        std::shared_ptr<PipelineOperator> shared_clone(std::move(cloned));
        RETURN_IF_FAIL(shared_clone->Open(ctx));
        parallel_workers_[w]->probe_ops.push_back(std::move(shared_clone));
      } else {
        if (!opened_shared) {
          RETURN_IF_FAIL(op->Open(ctx));
          opened_shared = true;
        }
        parallel_workers_[w]->probe_ops.push_back(op);
      }
    }
  }
  opened_ = true;
  return Status::kSuccess;
}

StatusOr<bool> OocAdaptiveHashProbeSource::NextBatchParallel(
    PipelineContext* ctx, size_t worker_id, DataChunk* out, size_t max_rows) {
  out->Reset();
  if (max_rows == 0) {
    return false;
  }
  if (worker_id >= parallel_workers_.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "hash probe worker_id out of range");
  }
  ParallelProbeWorkerState& pw = *parallel_workers_[worker_id];
  const OocHashJoinSpec& spec = join_ctx_->spec;
  const std::vector<slot_t>& probe_cols =
      spec.build_left ? spec.right_cols : spec.left_cols;
  const std::vector<bool>* ns =
      join_ctx_->any_null_safe ? &spec.key_null_safe : nullptr;

  while (out->Size() < max_rows) {
    RETURN_IF_FAIL(CheckJoinCancel(ctx));
    size_t probe_iter = 0;
    while (!pw.probe_state.active) {
      if (probe_iter > 0 && (probe_iter & 4095U) == 0) {
        RETURN_IF_FAIL(CheckJoinCancel(ctx));
      }
      ++probe_iter;
      while (pw.active_probe_row >= pw.active_probe_chunk.Size()) {
        if (pw.probe_eof) {
          break;
        }
        pw.active_probe_chunk.Reset();
        ASSIGN_OR_RETURN(bool, has,
                         probe_source_->NextBatchParallel(
                             ctx, worker_id, &pw.active_probe_chunk));
        if (!has) {
          pw.probe_eof = true;
          break;
        }
        for (const auto& op : pw.probe_ops) {
          if (pw.active_probe_chunk.Empty()) {
            break;
          }
          if (op->IsPassThrough()) {
            continue;
          }
          bool exhausted = false;
          bool passed_through = false;
          pw.scratch_chunk.Reset();
          RETURN_IF_FAIL(op->ProcessPassThrough(ctx, pw.active_probe_chunk,
                                                &pw.scratch_chunk, &exhausted,
                                                &passed_through));
          if (!passed_through) {
            std::swap(pw.active_probe_chunk, pw.scratch_chunk);
          }
          if (exhausted) {
            pw.probe_eof = true;
          }
        }
        pw.active_probe_row = 0;
        pw.batch_chain_cursor = PipelineJoinHashIndex::kNil;
      }
      if (pw.probe_eof && pw.active_probe_row >= pw.active_probe_chunk.Size()) {
        break;
      }
      if (!join_ctx_->build_rows.empty() &&
          CanProbeInt64Batch(*join_ctx_, pw.active_probe_chunk, *out,
                             probe_cols)) {
        ProbeInt64Batch(spec, join_ctx_->hash_index, *join_ctx_->build_chunk,
                        pw.active_probe_chunk, probe_cols[0], max_rows,
                        /*check_runtime_filter=*/false, nullptr,
                        /*count_small_build_rf=*/false, &pw.active_probe_row,
                        &pw.batch_chain_cursor, &pw.probe_match_indices,
                        &pw.build_match_indices, out);
        if (out->Size() >= max_rows) {
          break;
        }
        continue;
      }
      pw.probe_state.row = pw.active_probe_chunk.RowAt(pw.active_probe_row);
      pw.probe_state.pos =
          pw.active_probe_chunk.PositionAt(pw.active_probe_row);
      ++pw.active_probe_row;
      const ExtractedJoinKey pk =
          ExtractJoinKey(pw.probe_state.row, probe_cols, join_ctx_->key_mode,
                         join_ctx_->int_key_type, &pw.key_scratch, ns,
                         join_ctx_->any_null_safe, &join_ctx_->build_key_ci);
      pw.probe_state.active = true;
      pw.probe_state.matched_any = false;
      pw.probe_state.has_non_safe_null = pk.has_non_safe_null;
      pw.probe_state.next_entry =
          (pk.valid && !join_ctx_->build_rows.empty())
              ? join_ctx_->hash_index.Find(pk.hash, pk.int_key, pw.key_scratch)
              : PipelineJoinHashIndex::kNil;
    }
    if (!pw.probe_state.active) {
      break;
    }
    RETURN_IF_FAIL(StepActiveProbeRow(
        spec, join_ctx_->hash_index, join_ctx_->build_rows,
        join_ctx_->build_positions, /*build_matched=*/nullptr,
        /*chunked_skew_mode=*/false, join_ctx_->build_total_rows, nullptr,
        &pw.probe_state, out, max_rows));
  }
  return !out->Empty();
}

StatusOr<bool> OocAdaptiveHashProbeSource::NextBatch(PipelineContext* ctx,
                                                     DataChunk* out,
                                                     size_t max_rows) {
  out->Reset();
  // Keep the invalid-call guard ahead of the empty-request fast path, like
  // Open(): a spilled source with no pipeline context is an error even when
  // the caller asks for zero rows, not a silent EOF.
  if (join_ctx_->spilled && ctx == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "spilled hash join requires a pipeline context");
  }
  if (max_rows == 0) {
    return false;
  }
  if (!opened_) {
    RETURN_IF_FAIL(Open(ctx));
  }
  const OocHashJoinSpec& spec = join_ctx_->spec;

  if (join_ctx_->spilled) {
    const std::vector<slot_t>& probe_cols =
        spec.build_left ? spec.right_cols : spec.left_cols;
    const std::vector<bool>* ns =
        join_ctx_->any_null_safe ? &spec.key_null_safe : nullptr;
    while (out->Size() < max_rows) {
      RETURN_IF_FAIL(ctx->CheckCancelled());
      if (hybrid_state_ != nullptr) {
        // Hybrid Hash Join (`OOC-08`): probe partition 0 in-memory while
        // spilling partitions 1..fanout-1 to disk in a single probe pass.
        if (hybrid_state_->draining_p0_unmatched) {
          const size_t null_probe_w = spec.build_left
                                          ? spec.right_schema.ColumnCount()
                                          : spec.left_schema.ColumnCount();
          size_t p0_drain_iter = 0;
          while (out->Size() < max_rows && hybrid_state_->p0_unmatched_idx <
                                               join_ctx_->build_rows.size()) {
            if ((p0_drain_iter++ & 4095U) == 0) {
              RETURN_IF_FAIL(CheckJoinCancel(ctx));
            }
            const size_t bi = hybrid_state_->p0_unmatched_idx++;
            if (join_ctx_->build_matched[bi] == 0) {
              AppendNullPaddedRow(out, join_ctx_->build_rows[bi], null_probe_w,
                                  /*null_on_left=*/!spec.build_left,
                                  spec.build_left
                                      ? join_ctx_->build_positions[bi]
                                      : RowPosition());
            }
          }
          if (hybrid_state_->p0_unmatched_idx < join_ctx_->build_rows.size()) {
            break;
          }
          RETURN_IF_FAIL(FinishHybridGracePartitioning(ctx));
          if (!out->Empty()) {
            break;
          }
          continue;
        }
        size_t hybrid_probe_iter = 0;
        while (out->Size() < max_rows) {
          if ((hybrid_probe_iter++ & 4095U) == 0) {
            RETURN_IF_FAIL(CheckJoinCancel(ctx));
          }
          while (!active_probe_state_.active) {
            if (active_probe_row_ > 0 && (active_probe_row_ & 4095U) == 0) {
              RETURN_IF_FAIL(CheckJoinCancel(ctx));
            }
            while (active_probe_row_ >= active_probe_chunk_.Size()) {
              if (probe_eof_) {
                break;
              }
              RETURN_IF_FAIL(PullNextProbeChunk(ctx, &active_probe_chunk_));
              if (active_probe_chunk_.Empty()) {
                probe_eof_ = true;
                break;
              }
              active_probe_row_ = 0;
            }
            if (probe_eof_ && active_probe_row_ >= active_probe_chunk_.Size()) {
              break;
            }
            Row prow = active_probe_chunk_.RowAt(active_probe_row_);
            const RowPosition ppos =
                active_probe_chunk_.PositionAt(active_probe_row_);
            ++active_probe_row_;
            const uint64_t h = PartitionHashForRow(
                prow, probe_cols, ns, join_ctx_->any_null_safe, &key_scratch_);
            const uint32_t bucket = RecursivePartitioner::RadixBucket(
                h, /*depth=*/0, join_ctx_->root_fanout_bits);
            if (bucket == 0) {
              // Check CI promotion for partition 0's resident hash index.
              bool promoted_ci = false;
              for (size_t i = 0; i < probe_cols.size(); ++i) {
                const slot_t c = probe_cols[i];
                if (i < join_ctx_->build_key_ci.size() &&
                    join_ctx_->build_key_ci[i] == 0U && c < prow.Count() &&
                    !prow[c].IsNull() && prow[c].IsCaseInsensitive()) {
                  join_ctx_->build_key_ci[i] = 1;
                  promoted_ci = true;
                }
              }
              if (promoted_ci && join_ctx_->key_mode ==
                                     PipelineJoinHashIndex::KeyMode::kBytes) {
                const std::vector<slot_t>& build_cols =
                    spec.build_left ? spec.left_cols : spec.right_cols;
                join_ctx_->hash_index.Init(join_ctx_->key_mode,
                                           join_ctx_->build_rows.size());
                for (size_t i = join_ctx_->build_rows.size(); i > 0; --i) {
                  if (((join_ctx_->build_rows.size() - i) & 4095U) == 0) {
                    RETURN_IF_FAIL(CheckJoinCancel(ctx));
                  }
                  const size_t idx = i - 1;
                  const ExtractedJoinKey bk = ExtractJoinKey(
                      join_ctx_->build_rows[idx], build_cols,
                      join_ctx_->key_mode, join_ctx_->int_key_type,
                      &key_scratch_, ns, join_ctx_->any_null_safe,
                      &join_ctx_->build_key_ci);
                  if (bk.valid) {
                    join_ctx_->hash_index.Insert(bk.hash, bk.int_key,
                                                 key_scratch_, idx);
                  }
                }
              }
              active_probe_state_.row = std::move(prow);
              active_probe_state_.pos = ppos;
              const ExtractedJoinKey pk = ExtractJoinKey(
                  active_probe_state_.row, probe_cols, join_ctx_->key_mode,
                  join_ctx_->int_key_type, &key_scratch_, ns,
                  join_ctx_->any_null_safe, &join_ctx_->build_key_ci);
              active_probe_state_.active = true;
              active_probe_state_.matched_any = false;
              active_probe_state_.has_non_safe_null = pk.has_non_safe_null;
              active_probe_state_.next_entry =
                  (pk.valid && !join_ctx_->build_rows.empty())
                      ? join_ctx_->hash_index.Find(pk.hash, pk.int_key,
                                                   key_scratch_)
                      : PipelineJoinHashIndex::kNil;
              break;
            }
            const size_t rb =
                EstimateRowMemoryBytes(prow) + sizeof(RowPosition);
            QueryMemoryGrant::LocalBatchCache* cache_ptr =
                grant_cache_.has_value() ? &*grant_cache_ : nullptr;
            RETURN_IF_FAIL(AppendToGraceBuckets(
                hybrid_state_->p_writers, hybrid_state_->p_chunks,
                hybrid_state_->p_chunk_bytes, hybrid_state_->p_row_counts,
                hybrid_state_->p_est_bytes, &hybrid_state_->total_chunk_bytes,
                hybrid_state_->batch_cap, hybrid_state_->total_cap, cache_ptr,
                bucket, std::move(prow), ppos, rb,
                &hybrid_state_->codec_scratch));
          }
          if (!active_probe_state_.active) {
            if (ShouldKeepBuildOnlyUnmatched(spec.kind, spec.build_left)) {
              hybrid_state_->draining_p0_unmatched = true;
              hybrid_state_->p0_unmatched_idx = 0;
            } else {
              RETURN_IF_FAIL(FinishHybridGracePartitioning(ctx));
            }
            break;
          }
          RETURN_IF_FAIL(StepActiveProbeRow(
              spec, join_ctx_->hash_index, join_ctx_->build_rows,
              join_ctx_->build_positions, &join_ctx_->build_matched,
              /*chunked_skew_mode=*/false, join_ctx_->build_total_rows, nullptr,
              &active_probe_state_, out, max_rows));
        }
        if (!out->Empty()) {
          break;
        }
        continue;
      }
      if (active_pair_cursor_ != nullptr) {
        RETURN_IF_FAIL(active_pair_cursor_->NextBatch(out, max_rows));
        if (active_pair_cursor_->finished) {
          active_pair_cursor_.reset();
        }
        if (!out->Empty()) {
          break;
        }
        continue;
      }
      if (pending_pairs_.empty()) {
        break;
      }
      RETURN_IF_FAIL(OpenNextPartitionPair(ctx, pending_pairs_.back()));
    }
    if (out->Empty()) {
      CleanupGracePairs();
      grant_cache_.reset();
      consumer_guard_.reset();
      join_ctx_->ReleaseResidentMemory();
      return false;
    }
    return true;
  }

  // In-memory build streaming probe path (`O(1)` probe RAM + early LIMIT stop).
  const std::vector<slot_t>& probe_cols =
      spec.build_left ? spec.right_cols : spec.left_cols;
  const std::vector<bool>* ns =
      join_ctx_->any_null_safe ? &spec.key_null_safe : nullptr;

  while (out->Size() < max_rows) {
    RETURN_IF_FAIL(CheckJoinCancel(ctx));
    if (drain_unmatched_build_) {
      const size_t null_probe_w = spec.build_left
                                      ? spec.right_schema.ColumnCount()
                                      : spec.left_schema.ColumnCount();
      size_t drain_iter = 0;
      while (out->Size() < max_rows &&
             unmatched_build_idx_ < join_ctx_->build_rows.size()) {
        if ((drain_iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(CheckJoinCancel(ctx));
        }
        const size_t bi = unmatched_build_idx_++;
        if (join_ctx_->build_matched[bi] == 0) {
          AppendNullPaddedRow(
              out, join_ctx_->build_rows[bi], null_probe_w,
              /*null_on_left=*/!spec.build_left,
              spec.build_left ? join_ctx_->build_positions[bi] : RowPosition());
        }
      }
      if (unmatched_build_idx_ >= join_ctx_->build_rows.size()) {
        break;
      }
      continue;
    }

    size_t probe_iter = 0;
    while (!active_probe_state_.active) {
      if (probe_iter > 0 && (probe_iter & 4095U) == 0) {
        RETURN_IF_FAIL(CheckJoinCancel(ctx));
      }
      ++probe_iter;
      while (active_probe_row_ >= active_probe_chunk_.Size()) {
        if (probe_eof_) {
          break;
        }
        RETURN_IF_FAIL(PullNextProbeChunk(ctx, &active_probe_chunk_));
        if (active_probe_chunk_.Empty()) {
          probe_eof_ = true;
          break;
        }
        active_probe_row_ = 0;
        batch_chain_cursor_ = PipelineJoinHashIndex::kNil;
      }
      if (probe_eof_ && active_probe_row_ >= active_probe_chunk_.Size()) {
        if (ShouldKeepBuildOnlyUnmatched(spec.kind, spec.build_left)) {
          drain_unmatched_build_ = true;
          unmatched_build_idx_ = 0;
        }
        break;
      }

      if (filtered_probe_active_) {
        size_t row = 0;
        size_t accepted = 0;
        size_t head = PipelineJoinHashIndex::kNil;
        if (join_ctx_->key_mode == PipelineJoinHashIndex::KeyMode::kBytes) {
          const auto& pred = *filtered_probe_predicate_;
          const int64_t* filter_vals =
              active_probe_chunk_.ColumnAt(pred.column).IntegerData().data();
          const ColumnVector& key_col = active_probe_chunk_.ColumnAt(pred.key);
          const auto& key_strs = key_col.StringData();
          const bool force_ci = !join_ctx_->build_key_ci.empty() &&
                                join_ctx_->build_key_ci[0] != 0U;
          const bool key_has_nulls = !key_col.NullBitmap().empty();
          for (size_t r = active_probe_row_; r < active_probe_chunk_.Size();
               ++r) {
            if (((r - active_probe_row_) & 4095U) == 0) {
              RETURN_IF_FAIL(CheckJoinCancel(ctx));
            }
            if (!EvalSimpleIntCompare(filter_vals[r], pred.operation,
                                      pred.constant)) {
              continue;
            }
            ++accepted;
            if (key_has_nulls && key_col.IsNull(r)) {
              continue;
            }
            key_scratch_.clear();
            AppendJoinComparableVarCharBytes(key_strs[r], &key_scratch_,
                                             force_ci);
            const uint64_t h = HashBytesKey(key_scratch_);
            const size_t found = join_ctx_->hash_index.Find(h, 0, key_scratch_);
            if (found != PipelineJoinHashIndex::kNil) {
              row = r;
              head = found;
              break;
            }
          }
        } else {
          head = filtered_probe_.Next(&row, &accepted);
        }
        join_ctx_->actual_probe_rows += accepted;
        if (filtered_probe_exact_runtime_filter_) {
          // Both the exact filter and the resident index contain the same
          // valid build keys. An empty lookup is also a filter rejection.
          join_ctx_->dynamic_filter_probe_rows += accepted;
          join_ctx_->dynamic_filter_rejected +=
              accepted -
              static_cast<size_t>(head != PipelineJoinHashIndex::kNil);
        }
        if (head == PipelineJoinHashIndex::kNil) {
          active_probe_row_ = active_probe_chunk_.Size();
          continue;
        }
        active_probe_row_ = row + 1;
        std::vector<Value> values;
        values.reserve(filtered_probe_output_slots_.size());
        for (slot_t slot : filtered_probe_output_slots_) {
          values.push_back(active_probe_chunk_.ColumnAt(slot).ValueAt(row));
        }
        active_probe_state_.row = Row(std::move(values));
        active_probe_state_.pos = active_probe_chunk_.PositionAt(row);
        active_probe_state_.active = true;
        active_probe_state_.matched_any = false;
        active_probe_state_.has_non_safe_null = false;
        active_probe_state_.next_entry = head;
        continue;
      }

      if (!filtered_probe_active_ && !join_ctx_->build_rows.empty() &&
          CanProbeInt64Batch(*join_ctx_, active_probe_chunk_, *out,
                             probe_cols)) {
        const bool check_rf = join_ctx_->runtime_filter != nullptr &&
                              !join_ctx_->dynamic_filter_published &&
                              probe_cols.size() == 1;
        const bool count_small_rf = join_ctx_->small_build_runtime_filter &&
                                    !join_ctx_->dynamic_filter_published &&
                                    join_ctx_->runtime_filter == nullptr &&
                                    spec.kind == JoinKind::kInner;
        ProbeInt64Batch(spec, join_ctx_->hash_index, *join_ctx_->build_chunk,
                        active_probe_chunk_, probe_cols[0], max_rows, check_rf,
                        join_ctx_->runtime_filter.get(), count_small_rf,
                        &active_probe_row_, &batch_chain_cursor_,
                        &probe_match_indices_, &build_match_indices_, out,
                        &join_ctx_->actual_probe_rows,
                        &join_ctx_->dynamic_filter_probe_rows,
                        &join_ctx_->dynamic_filter_null_rejected,
                        &join_ctx_->dynamic_filter_rejected);
        if (out->Size() >= max_rows) {
          break;
        }
        continue;
      }

      if (join_ctx_->runtime_filter != nullptr &&
          !join_ctx_->dynamic_filter_published && probe_cols.size() == 1) {
        ++join_ctx_->actual_probe_rows;
        ++join_ctx_->dynamic_filter_probe_rows;
        // Read only the single key cell; a full Row copy here would be
        // immediately discarded (the retained copy is made below).
        if (probe_cols[0] >= active_probe_chunk_.ColumnCount()) {
          ++join_ctx_->dynamic_filter_null_rejected;
          ++active_probe_row_;
          continue;
        }
        const Value& key = active_probe_chunk_.ColumnAt(probe_cols[0])
                               .ValueAt(active_probe_row_);
        if (key.IsNull()) {
          ++join_ctx_->dynamic_filter_null_rejected;
          ++active_probe_row_;
          continue;
        }
        if ((key.type != ValueType::kInt64 && key.type != ValueType::kDate) ||
            join_ctx_->runtime_filter->Reject(key.value.int_value)) {
          ++join_ctx_->dynamic_filter_rejected;
          ++active_probe_row_;
          continue;
        }
      } else {
        ++join_ctx_->actual_probe_rows;
      }

      active_probe_state_.row = active_probe_chunk_.RowAt(active_probe_row_);
      active_probe_state_.pos =
          active_probe_chunk_.PositionAt(active_probe_row_);
      ++active_probe_row_;

      bool promoted_ci = false;
      for (size_t i = 0; i < probe_cols.size(); ++i) {
        const slot_t c = probe_cols[i];
        if (i < join_ctx_->build_key_ci.size() &&
            join_ctx_->build_key_ci[i] == 0U &&
            c < active_probe_state_.row.Count() &&
            !active_probe_state_.row[c].IsNull() &&
            active_probe_state_.row[c].IsCaseInsensitive()) {
          join_ctx_->build_key_ci[i] = 1;
          promoted_ci = true;
        }
      }
      if (promoted_ci &&
          join_ctx_->key_mode == PipelineJoinHashIndex::KeyMode::kBytes &&
          !join_ctx_->build_rows.empty()) {
        const std::vector<slot_t>& build_cols =
            spec.build_left ? spec.left_cols : spec.right_cols;
        join_ctx_->hash_index.Init(join_ctx_->key_mode,
                                   join_ctx_->build_rows.size());
        for (size_t i = join_ctx_->build_rows.size(); i > 0; --i) {
          if (((join_ctx_->build_rows.size() - i) & 4095U) == 0) {
            RETURN_IF_FAIL(CheckJoinCancel(ctx));
          }
          const size_t idx = i - 1;
          const ExtractedJoinKey bk = ExtractJoinKey(
              join_ctx_->build_rows[idx], build_cols, join_ctx_->key_mode,
              join_ctx_->int_key_type, &key_scratch_, ns,
              join_ctx_->any_null_safe, &join_ctx_->build_key_ci);
          if (bk.valid) {
            join_ctx_->hash_index.Insert(bk.hash, bk.int_key, key_scratch_,
                                         idx);
          }
        }
      }

      const ExtractedJoinKey pk = ExtractJoinKey(
          active_probe_state_.row, probe_cols, join_ctx_->key_mode,
          join_ctx_->int_key_type, &key_scratch_, ns, join_ctx_->any_null_safe,
          &join_ctx_->build_key_ci);
      active_probe_state_.active = true;
      active_probe_state_.matched_any = false;
      active_probe_state_.has_non_safe_null = pk.has_non_safe_null;
      active_probe_state_.next_entry =
          (pk.valid && !join_ctx_->build_rows.empty())
              ? join_ctx_->hash_index.Find(pk.hash, pk.int_key, key_scratch_)
              : PipelineJoinHashIndex::kNil;
      if (join_ctx_->small_build_runtime_filter &&
          !join_ctx_->dynamic_filter_published &&
          join_ctx_->runtime_filter == nullptr &&
          spec.kind == JoinKind::kInner &&
          active_probe_state_.next_entry == PipelineJoinHashIndex::kNil) {
        if (!pk.valid && pk.has_non_safe_null) {
          ++join_ctx_->dynamic_filter_null_rejected;
        } else if (!pk.valid || active_probe_state_.next_entry ==
                                    PipelineJoinHashIndex::kNil) {
          ++join_ctx_->dynamic_filter_rejected;
        }
      }
    }
    if (drain_unmatched_build_) {
      continue;
    }
    if (!active_probe_state_.active) {
      break;
    }

    const size_t before_out = out->Size();
    RETURN_IF_FAIL(StepActiveProbeRow(
        spec, join_ctx_->hash_index, join_ctx_->build_rows,
        join_ctx_->build_positions, &join_ctx_->build_matched,
        /*chunked_skew_mode=*/false, join_ctx_->build_total_rows, nullptr,
        &active_probe_state_, out, max_rows));
    join_ctx_->join_matches += (out->Size() - before_out);
  }
  if (out->Empty()) {
    join_ctx_->ReleaseResidentMemory();
    consumer_guard_.reset();
    return false;
  }
  return true;
}

void OocAdaptiveHashProbeSource::RenderTree(std::ostream& out, int indent,
                                            bool is_dump) const {
  const OocHashJoinSpec& spec = join_ctx_->spec;
  const std::string pad(static_cast<size_t>(std::max(0, indent)), ' ');
  const std::string child_pad(static_cast<size_t>(std::max(0, indent + 2)),
                              ' ');
  std::string_view kind_name = "PartitionedHashJoin";
  switch (spec.kind) {
    case JoinKind::kSemi:
      kind_name = "SemiHashJoin";
      break;
    case JoinKind::kAnti:
      kind_name = "AntiHashJoin";
      break;
    case JoinKind::kNullAwareAnti:
      kind_name = "NullAwareAntiHashJoin";
      break;
    case JoinKind::kLeftOuter:
      kind_name = "LeftHashJoin";
      break;
    case JoinKind::kRightOuter:
      kind_name = "RightHashJoin";
      break;
    case JoinKind::kFullOuter:
      kind_name = "FullHashJoin";
      break;
    case JoinKind::kInner:
    case JoinKind::kMark:
    case JoinKind::kSingle:
      kind_name = "PartitionedHashJoin";
      break;
  }
  out << pad << kind_name;
  if (join_ctx_->any_null_safe) {
    out << " null_safe=true";
  }
  if (spec.left_cols.size() != 1) {
    out << " keys=" << spec.left_cols.size();
  }
  if (spec.residual_predicate) {
    std::string text = spec.residual_predicate->ToString();
    if (text.size() >= 2 && text.front() == '(' && text.back() == ')') {
      text = text.substr(1, text.size() - 2);
    }
    out << " residual: " << text;
  }
  out << "\n";

  if (is_dump && join_ctx_->semi_reduction_active) {
    const size_t pruned =
        join_ctx_->semi_build_rows >= join_ctx_->semi_build_rows_kept
            ? (join_ctx_->semi_build_rows - join_ctx_->semi_build_rows_kept)
            : 0;
    out << child_pad << "SemiReduction "
        << join_ctx_->semi_reduction_description
        << " probe_keys=" << join_ctx_->semi_reduction_probe_keys
        << " build_rows=" << join_ctx_->semi_build_rows
        << " build_rows_kept=" << join_ctx_->semi_build_rows_kept
        << " build_rows_pruned=" << pruned
        << " duplicate_keys_pruned=" << join_ctx_->semi_duplicate_keys_pruned
        << "\n";
  }
  if (is_dump && !join_ctx_->dynamic_filter_description.empty()) {
    const bool skipped =
        join_ctx_->dynamic_filter_description.starts_with("skipped=");
    if (skipped) {
      out << child_pad
          << "DynamicFilter build_side=" << (spec.build_left ? "left" : "right")
          << " published=none " << join_ctx_->dynamic_filter_description
          << "\n";
    } else {
      out << child_pad
          << "DynamicFilter build_side=" << (spec.build_left ? "left" : "right")
          << " published="
          << (join_ctx_->dynamic_filter_published ? "scan" : "join");
      if (!join_ctx_->dynamic_filter_published) {
        out << " attach_reason="
            << (spec.runtime_filter_probe_target ? "target_refused"
                                                 : "no_probe_target");
      }
      out << " " << join_ctx_->dynamic_filter_description << "\n"
          << child_pad
          << "probe_rows_scanned=" << join_ctx_->dynamic_filter_probe_rows
          << " probe_rows_pruned=" << join_ctx_->dynamic_filter_rejected << "\n"
          << child_pad << "probe_rows_null_rejected="
          << join_ctx_->dynamic_filter_null_rejected << "\n";
    }
  }
  if (is_dump && join_ctx_->finalized && spec.kind == JoinKind::kInner) {
    if (direct_probe_batches_ != 0 || compact_probe_batches_ != 0) {
      out << child_pad
          << "FilteredHashProbe direct_batches=" << direct_probe_batches_
          << " compact_batches=" << compact_probe_batches_ << '\n';
    }
    out << child_pad
        << "HashJoin actual_build_rows=" << join_ctx_->build_total_rows
        << " actual_probe_rows=" << join_ctx_->actual_probe_rows
        << " join_matches=" << join_ctx_->join_matches << "\n";
    if (join_ctx_->build_total_rows == 0 && !join_ctx_->probe_opened) {
      out << child_pad << "EmptyBuildShortCircuit probe_opened=false\n";
    }
    if (join_ctx_->small_build_runtime_filter) {
      const size_t total_rejected = join_ctx_->dynamic_filter_rejected +
                                    join_ctx_->dynamic_filter_null_rejected;
      out << child_pad << "RuntimeFilter type=exact_set keys="
          << join_ctx_->small_build_distinct_keys << "\n"
          << child_pad << "probe_rows_rejected=" << total_rejected << "\n"
          << child_pad << "probe_rows_null_rejected="
          << join_ctx_->dynamic_filter_null_rejected << "\n";
    }
    if (!spec.dynamic_filter && !join_ctx_->spilled &&
        join_ctx_->small_build_runtime_filter &&
        join_ctx_->actual_probe_rows > kNestedLoopProbeLimit &&
        join_ctx_->actual_probe_rows < kAdaptiveParallelProbeLimit) {
      out << child_pad << "AdaptiveJoin initial=NestedLoop final=HashJoin\n"
          << child_pad << "switch_reason=outer_rows_exceeded_threshold\n";
    }
  }

  auto render_build = [&]() {
    RenderStreamTree(out, indent + 2, is_dump, join_ctx_->build_ops_explain,
                     join_ctx_->build_source_weak,
                     join_ctx_->build_explain_snapshot, nullptr);
  };
  auto render_probe = [&]() {
    if (join_ctx_->semi_intake_completed ||
        (spec.semi_reduction &&
         (spec.kind == JoinKind::kSemi || spec.kind == JoinKind::kAnti ||
          spec.kind == JoinKind::kNullAwareAnti))) {
      RenderStreamTree(out, indent + 2, is_dump, join_ctx_->probe_ops_explain,
                       join_ctx_->probe_source_weak,
                       join_ctx_->probe_explain_snapshot, nullptr);
    } else {
      RenderStreamTree(out, indent + 2, is_dump, probe_ops_, {}, {},
                       probe_source_);
    }
  };
  if (spec.build_left) {
    render_build();
    render_probe();
  } else {
    render_probe();
    render_build();
  }
}

void OocAdaptiveHashProbeSource::Explain(std::ostream& out, int indent) const {
  RenderTree(out, indent, /*is_dump=*/false);
}

void OocAdaptiveHashProbeSource::DumpExplain(std::ostream& out,
                                             int indent) const {
  RenderTree(out, indent, /*is_dump=*/true);
}

// --- OocFusedHashProbeAggSink ---

struct OocFusedHashProbeAggSink::SpilledGraceState {
  SpilledGraceState() = default;
  SpilledGraceState(const SpilledGraceState&) = delete;
  SpilledGraceState& operator=(const SpilledGraceState&) = delete;
  SpilledGraceState(SpilledGraceState&&) = delete;
  SpilledGraceState& operator=(SpilledGraceState&&) = delete;
  SpillStore* spill_store{nullptr};
  SpillStore::LifetimeTokenHandle spill_store_alive;
  std::vector<std::unique_ptr<SpillSegmentWriter>> p_writers;
  std::vector<DataChunk> p_chunks;
  std::vector<size_t> p_chunk_bytes;
  std::vector<uint64_t> p_row_counts;
  std::vector<uint64_t> p_est_bytes;
  size_t total_chunk_bytes{0};
  size_t batch_cap{kGraceWriteBatchBytes};
  size_t total_cap{kGraceWriteBatchBytes * 64};
  std::string codec_scratch;

  ~SpilledGraceState() {
    for (auto& w : p_writers) {
      if (w != nullptr) {
        w->Abort();
      }
    }
    p_writers.clear();
    p_chunks.clear();
  }
};

OocFusedHashProbeAggSink::OocFusedHashProbeAggSink(
    std::shared_ptr<OocHashJoinContext> join_ctx,
    std::vector<std::shared_ptr<PipelineOperator>> post_join_ops,
    std::shared_ptr<OocGroupAggSink> agg_sink, std::string label)
    : join_ctx_(std::move(join_ctx)),
      post_join_ops_(std::move(post_join_ops)),
      agg_sink_(std::move(agg_sink)),
      label_(std::move(label)) {}

OocFusedHashProbeAggSink::~OocFusedHashProbeAggSink() {
  spilled_state_.reset();
  workers_.clear();
  ReleaseChainCounts();
  if (grant_cache_.has_value()) {
    grant_cache_->ReleaseAll();
  }
  grant_cache_.reset();
  consumer_guard_.reset();
  if (join_ctx_ != nullptr) {
    join_ctx_->ReleaseResidentMemory();
  }
}

bool OocFusedHashProbeAggSink::SupportsParallelConsume() const noexcept {
  if (join_ctx_ == nullptr || agg_sink_ == nullptr || join_ctx_->spilled) {
    return false;
  }
  if (!agg_sink_->SupportsParallelConsume()) {
    return false;
  }
  if (join_ctx_->spec.residual_predicate &&
      relational_detail::ContainsQuery(join_ctx_->spec.residual_predicate)) {
    return false;
  }
  return std::ranges::all_of(post_join_ops_, [](const auto& op) {
    return op != nullptr && op->IsParallelSafe();
  });
}

Status OocFusedHashProbeAggSink::Init(PipelineContext* ctx,
                                      size_t worker_count) {
  if (join_ctx_ == nullptr || agg_sink_ == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "fused hash probe agg sink missing join or agg state");
  }
  if (join_ctx_->spilled && ctx == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "spilled fused hash probe agg requires a context");
  }
  spilled_build_ = join_ctx_->spilled;
  hybrid_p0_active_ = spilled_build_ && join_ctx_->hybrid_p0_resident;
  worker_count_ = spilled_build_ ? 1 : std::max<size_t>(1, worker_count);

  // OOC-09: determine statically whether any probe key column can ever trigger
  // runtime VARCHAR CI promotion so non-VARCHAR joins skip `ci_index_mu_`.
  has_possible_varchar_probe_key_ = false;
  bool all_vc_ci = true;
  {
    const OocHashJoinSpec& spec = join_ctx_->spec;
    const Schema& pschema =
        spec.build_left ? spec.right_schema : spec.left_schema;
    const std::vector<slot_t>& pcols =
        spec.build_left ? spec.right_cols : spec.left_cols;
    for (size_t i = 0; i < pcols.size(); ++i) {
      const slot_t c = pcols[i];
      if (c >= pschema.ColumnCount() ||
          pschema.GetColumn(c).Type() == ValueType::kVarChar) {
        has_possible_varchar_probe_key_ = true;
        if (i >= join_ctx_->build_key_ci.size() ||
            join_ctx_->build_key_ci[i] == 0U) {
          all_vc_ci = false;
        }
      }
    }
  }
  all_varchar_keys_ci_.store(!has_possible_varchar_probe_key_ || all_vc_ci,
                             std::memory_order_release);

  if (!consumer_guard_.has_value()) {
    if (join_ctx_->resident_guard.has_value()) {
      consumer_guard_ = std::move(join_ctx_->resident_guard);
      join_ctx_->resident_guard.reset();
    } else if (ctx != nullptr) {
      consumer_guard_.emplace(&ctx->grant);
    }
  }

  const OocHashJoinSpec& spec = join_ctx_->spec;
  skip_empty_build_ =
      !spilled_build_ && join_ctx_->finalized &&
      join_ctx_->build_total_rows == 0 &&
      (spec.kind == JoinKind::kInner || spec.kind == JoinKind::kSemi);
  if (skip_empty_build_) {
    RETURN_IF_FAIL(agg_sink_->Init(ctx, worker_count_));
    join_ctx_->probe_opened = false;
    join_ctx_->ReleaseResidentMemory();
    consumer_guard_.reset();
    return Status::kSuccess;
  }

  // Probe-only ungrouped scalar aggregate fast path: avoids O(M * N) joined
  // chunk materialization on many-to-many joins (e.g. STATS-CEB C4) when no
  // build-side column is referenced by post_join_ops_ or agg_sink_.
  probe_only_scalar_fast_path_ = false;
  fast_agg_specs_.clear();
  ReleaseChainCounts();
  if (ctx != nullptr && !grant_cache_.has_value()) {
    const size_t op_budget = ctx->OperatorBudgetBytes();
    const size_t refill =
        op_budget > 0
            ? std::min<size_t>(
                  QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes,
                  std::max<size_t>(16384, op_budget / 4))
            : QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes;
    grant_cache_.emplace(&ctx->grant, refill);
  }
  if (!spilled_build_ && join_ctx_->finalized && post_join_ops_.empty() &&
      !spec.residual_predicate && !spec.build_left &&
      (spec.kind == JoinKind::kInner || spec.kind == JoinKind::kLeftOuter) &&
      agg_sink_->GroupKeys().empty() && !agg_sink_->HavingPredicate() &&
      !agg_sink_->InputFilter() && !agg_sink_->OutputLimit().has_value() &&
      !agg_sink_->Aggregates().empty()) {
    const Schema& agg_in = agg_sink_->InputSchema();
    const size_t left_cols_count = spec.left_schema.ColumnCount();
    bool all_fast = true;
    std::vector<FastScalarAggSpec> specs;
    specs.reserve(agg_sink_->Aggregates().size());
    for (const AggregateExpression* ae : agg_sink_->Aggregates()) {
      if (ae == nullptr || ae->Distinct() || ae->HasWhereFilter() ||
          ae->NeedsGroupContext() || ae->HasInnerGroupBy() ||
          !ae->InnerOrderBy().empty()) {
        all_fast = false;
        break;
      }
      if (ae->GetType() == AggregationType::kCount &&
          (ae->Child() == nullptr ||
           (ae->Child()->Type() == TypeTag::kColumnValue &&
            ae->Child()->AsColumnValue().GetColumnName().name == "*"))) {
        specs.push_back(FastScalarAggSpec{
            .kind = FastScalarAggSpec::Kind::kCountStar, .probe_col = 0});
        continue;
      }
      if (ae->Child() == nullptr ||
          ae->Child()->Type() != TypeTag::kColumnValue) {
        all_fast = false;
        break;
      }
      const int off =
          agg_in.Offset(ae->Child()->AsColumnValue().GetColumnName());
      if (off < 0 || std::cmp_greater_equal(off, left_cols_count) ||
          std::cmp_greater(off, std::numeric_limits<slot_t>::max())) {
        all_fast = false;
        break;
      }
      const auto slot = static_cast<slot_t>(off);
      if (ae->GetType() == AggregationType::kCount) {
        specs.push_back(FastScalarAggSpec{
            .kind = FastScalarAggSpec::Kind::kCountCol, .probe_col = slot});
        continue;
      }
      if (ae->GetType() == AggregationType::kSum &&
          spec.left_schema.GetColumn(slot).Type() == ValueType::kInt64 &&
          !spec.left_schema.GetColumn(slot).IsUnsigned()) {
        specs.push_back(FastScalarAggSpec{
            .kind = FastScalarAggSpec::Kind::kSumInt64, .probe_col = slot});
        continue;
      }
      all_fast = false;
      break;
    }
    if (all_fast) {
      probe_only_scalar_fast_path_ = true;
      fast_agg_specs_ = std::move(specs);
      std::string init_scratch;
      if (!RebuildChainCounts(ctx, &init_scratch)) {
        probe_only_scalar_fast_path_ = false;
        fast_agg_specs_.clear();
      }
    }
  }

  if (!probe_only_scalar_fast_path_) {
    RETURN_IF_FAIL(agg_sink_->Init(ctx, worker_count_));
  }

  workers_.clear();
  workers_.resize(worker_count_);
  if (probe_only_scalar_fast_path_) {
    for (WorkerState& ws : workers_) {
      ws.fast_aggs.assign(fast_agg_specs_.size(), FastScalarAggState{});
    }
  }
  for (const auto& op : post_join_ops_) {
    if (op == nullptr) {
      continue;
    }
    if (worker_count_ == 1) {
      RETURN_IF_FAIL(op->Open(ctx));
      workers_[0].post_ops.push_back(op);
    } else {
      bool opened_shared = false;
      for (size_t w = 0; w < worker_count_; ++w) {
        if (std::unique_ptr<PipelineOperator> cloned = op->CloneForWorker();
            cloned != nullptr) {
          std::shared_ptr<PipelineOperator> shared_clone(std::move(cloned));
          RETURN_IF_FAIL(shared_clone->Open(ctx));
          workers_[w].post_ops.push_back(std::move(shared_clone));
        } else {
          if (!opened_shared) {
            RETURN_IF_FAIL(op->Open(ctx));
            opened_shared = true;
          }
          workers_[w].post_ops.push_back(op);
        }
      }
    }
  }

  join_ctx_->probe_opened = true;
  if (spilled_build_) {
    const size_t op_budget = ctx->OperatorBudgetBytes();
    const size_t refill =
        op_budget > 0
            ? std::min<size_t>(
                  QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes,
                  std::max<size_t>(16384, op_budget / 4))
            : QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes;
    grant_cache_.emplace(&ctx->grant, refill);

    const size_t fanout = join_ctx_->build_buckets.size();
    spilled_state_ = std::make_unique<SpilledGraceState>();
    spilled_state_->spill_store = &ctx->spill_store;
    spilled_state_->spill_store_alive = ctx->spill_store.LifetimeToken();
    if (fanout > 0) {
      const size_t wbuf = GraceWriterBufferBytesFor(
          op_budget, fanout,
          GraceSerialIoBufferBytesFor(op_budget,
                                      join_ctx_->serial_io_buf_bytes));
      spilled_state_->batch_cap = GraceWriteBatchBytesFor(op_budget, fanout);
      spilled_state_->total_cap = GraceTotalStagingCapFor(op_budget);
      spilled_state_->p_writers.resize(fanout);
      spilled_state_->p_chunks.resize(fanout);
      spilled_state_->p_chunk_bytes.assign(fanout, 0);
      spilled_state_->p_row_counts.assign(fanout, 0);
      spilled_state_->p_est_bytes.assign(fanout, 0);
      const size_t start_bucket = hybrid_p0_active_ ? 1 : 0;
      for (size_t b = start_bucket; b < fanout; ++b) {
        spilled_state_->p_writers[b] =
            std::make_unique<SpillSegmentWriter>(&ctx->spill_store, wbuf);
      }
    }
  }
  return Status::kSuccess;
}

void OocFusedHashProbeAggSink::ReleaseChainCounts() noexcept {
  std::vector<uint32_t>().swap(chain_len_by_head_row_);
  if (chain_len_bytes_ > 0 && grant_cache_.has_value()) {
    grant_cache_->Release(chain_len_bytes_);
  }
  chain_len_bytes_ = 0;
}

bool OocFusedHashProbeAggSink::RebuildChainCounts(PipelineContext* ctx,
                                                  std::string* key_scratch) {
  ReleaseChainCounts();
  const size_t n = join_ctx_->build_rows.size();
  if (n == 0) {
    return true;
  }
  const size_t bytes = n * sizeof(uint32_t);
  const size_t budget = ctx != nullptr ? ctx->OperatorBudgetBytes() : 0;
  if ((budget > 0 && bytes > budget) ||
      (grant_cache_.has_value() && !grant_cache_->Reserve(bytes))) {
    return false;
  }
  chain_len_bytes_ = bytes;
  const Status alloc_st = RunAllocSafeWithRollback(
      [&]() { chain_len_by_head_row_.assign(n, 0); },
      [&]() { ReleaseChainCounts(); },
      "fused hash probe chain counts allocation failed",
      StatusCode::kMemoryLimitExceeded,
      "fused hash probe chain counts buffer is too large");
  if (!alloc_st.ok()) {
    return false;
  }
  const OocHashJoinSpec& spec = join_ctx_->spec;
  const std::vector<slot_t>& build_cols =
      spec.build_left ? spec.left_cols : spec.right_cols;
  const std::vector<bool>* ns =
      join_ctx_->any_null_safe ? &spec.key_null_safe : nullptr;
  for (size_t idx = 0; idx < n; ++idx) {
    const ExtractedJoinKey bk = ExtractJoinKey(
        join_ctx_->build_rows[idx], build_cols, join_ctx_->key_mode,
        join_ctx_->int_key_type, key_scratch, ns, join_ctx_->any_null_safe,
        &join_ctx_->build_key_ci);
    if (!bk.valid) {
      continue;
    }
    const size_t head =
        join_ctx_->hash_index.Find(bk.hash, bk.int_key, *key_scratch);
    if (head != PipelineJoinHashIndex::kNil) {
      uint32_t& cnt =
          chain_len_by_head_row_[join_ctx_->hash_index.RowIndex(head)];
      if (cnt == std::numeric_limits<uint32_t>::max()) {
        ReleaseChainCounts();
        return false;
      }
      ++cnt;
    }
  }
  return true;
}

Status OocFusedHashProbeAggSink::ConsumeFastScalar(PipelineContext* ctx,
                                                   WorkerState* w,
                                                   const DataChunk& input) {
  const OocHashJoinSpec& spec = join_ctx_->spec;
  const std::vector<slot_t>& probe_cols = spec.left_cols;
  const std::vector<bool>* ns =
      join_ctx_->any_null_safe ? &spec.key_null_safe : nullptr;
  const bool is_left_outer = (spec.kind == JoinKind::kLeftOuter);
  const bool check_runtime_filter = join_ctx_->runtime_filter != nullptr &&
                                    !join_ctx_->dynamic_filter_published &&
                                    probe_cols.size() == 1;
  const bool single_col_direct = probe_cols.size() == 1 &&
                                 !join_ctx_->any_null_safe &&
                                 probe_cols[0] < input.ColumnCount();
  const ColumnVector* key_col =
      single_col_direct ? &input.ColumnAt(probe_cols[0]) : nullptr;
  const bool direct_varchar_key =
      single_col_direct &&
      join_ctx_->key_mode == PipelineJoinHashIndex::KeyMode::kBytes &&
      key_col->Type() == ValueType::kVarChar && !key_col->IsHeterogeneous() &&
      !key_col->HasMixedCollation() &&
      key_col->StringData().size() >= input.Size();
  const bool direct_varchar_ci =
      direct_varchar_key &&
      ((!join_ctx_->build_key_ci.empty() && join_ctx_->build_key_ci[0] != 0U) ||
       key_col->ColumnCollation() == Collation::kCaseInsensitive);
  const bool direct_int_key =
      single_col_direct &&
      join_ctx_->key_mode == PipelineJoinHashIndex::KeyMode::kInt64 &&
      key_col->Type() == join_ctx_->int_key_type && !key_col->IsUnsigned() &&
      !key_col->IsHeterogeneous() &&
      key_col->IntegerData().size() >= input.Size();

  for (size_t r = 0; r < input.Size(); ++r) {
    if ((w->actual_probe_rows & 4095U) == 0) {
      RETURN_IF_FAIL(CheckJoinCancel(ctx));
    }
    if (check_runtime_filter) {
      ++w->actual_probe_rows;
      ++w->dynamic_filter_probe_rows;
      if (probe_cols[0] >= input.ColumnCount()) {
        ++w->dynamic_filter_null_rejected;
        continue;
      }
      const Value key = input.ColumnAt(probe_cols[0]).ValueAt(r);
      if (key.IsNull()) {
        ++w->dynamic_filter_null_rejected;
        continue;
      }
      if ((key.type != ValueType::kInt64 && key.type != ValueType::kDate) ||
          join_ctx_->runtime_filter->Reject(key.value.int_value)) {
        ++w->dynamic_filter_rejected;
        continue;
      }
    } else {
      ++w->actual_probe_rows;
    }

    size_t head = PipelineJoinHashIndex::kNil;
    bool pk_valid = false;
    bool pk_null = false;
    if (!join_ctx_->build_rows.empty()) {
      if (direct_varchar_key) {
        if (key_col->IsNull(r)) {
          pk_null = true;
        } else {
          w->key_scratch.clear();
          AppendJoinComparableVarCharBytes(key_col->StringData()[r],
                                           &w->key_scratch, direct_varchar_ci);
          const uint64_t h = HashBytesKey(w->key_scratch);
          pk_valid = true;
          head = join_ctx_->hash_index.Find(h, 0, w->key_scratch);
        }
      } else if (direct_int_key) {
        if (key_col->IsNull(r)) {
          pk_null = true;
        } else {
          const int64_t kv = key_col->IntegerData()[r];
          pk_valid = true;
          head =
              join_ctx_->hash_index.Find(HashInt64Key(kv), kv, w->key_scratch);
        }
      } else {
        const Row row = input.RowAt(r);
        const ExtractedJoinKey pk =
            ExtractJoinKey(row, probe_cols, join_ctx_->key_mode,
                           join_ctx_->int_key_type, &w->key_scratch, ns,
                           join_ctx_->any_null_safe, &join_ctx_->build_key_ci);
        pk_valid = pk.valid;
        pk_null = pk.has_non_safe_null;
        if (pk.valid) {
          head =
              join_ctx_->hash_index.Find(pk.hash, pk.int_key, w->key_scratch);
        }
      }
    }
    if (join_ctx_->small_build_runtime_filter &&
        !join_ctx_->dynamic_filter_published &&
        join_ctx_->runtime_filter == nullptr && spec.kind == JoinKind::kInner &&
        head == PipelineJoinHashIndex::kNil) {
      if (!pk_valid && pk_null) {
        ++w->dynamic_filter_null_rejected;
      } else {
        ++w->dynamic_filter_rejected;
      }
    }

    uint64_t mult = 0;
    if (head != PipelineJoinHashIndex::kNil) {
      mult = chain_len_by_head_row_[join_ctx_->hash_index.RowIndex(head)];
    } else if (is_left_outer) {
      mult = 1;
    } else {
      continue;
    }
    w->join_matches += static_cast<size_t>(mult);

    for (size_t a = 0; a < fast_agg_specs_.size(); ++a) {
      const FastScalarAggSpec& aspec = fast_agg_specs_[a];
      FastScalarAggState& st = w->fast_aggs[a];
      if (aspec.kind == FastScalarAggSpec::Kind::kCountStar) {
        st.count += mult;
        continue;
      }
      if (aspec.probe_col >= input.ColumnCount()) {
        continue;
      }
      const ColumnVector& col = input.ColumnAt(aspec.probe_col);
      if ((col.Type() == ValueType::kNull && !col.IsHeterogeneous()) ||
          col.IsNull(r)) {
        continue;
      }
      if (aspec.kind == FastScalarAggSpec::Kind::kCountCol) {
        st.count += mult;
        continue;
      }
      int64_t val = 0;
      if (!col.IsHeterogeneous() && col.Type() == ValueType::kInt64 &&
          !col.IsUnsigned() && col.IntegerData().size() > r) {
        val = col.IntegerData()[r];
      } else {
        const Value v = col.ValueAt(r);
        if (v.IsNull()) {
          continue;
        }
        if (v.type != ValueType::kInt64 || v.IsUnsigned()) {
          return StatusError(StatusCode::kRuntimeError,
                             "unexpected non-INT64 value in fast scalar SUM");
        }
        val = v.value.int_value;
      }
      if (mult > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
        if (val != 0) {
          return StatusError(StatusCode::kIsInfinity,
                             "integer overflow in SUM");
        }
      } else {
        int64_t prod = 0;
        if (__builtin_mul_overflow(static_cast<int64_t>(mult), val, &prod) ||
            __builtin_add_overflow(st.int_sum, prod, &st.int_sum)) {
          return StatusError(StatusCode::kIsInfinity,
                             "integer overflow in SUM");
        }
      }
      st.count += mult;
    }
  }
  return Status::kSuccess;
}

Status OocFusedHashProbeAggSink::FlushJoinedChunk(PipelineContext* ctx,
                                                  size_t worker_id,
                                                  WorkerState* w) {
  if (w->joined_scratch.Empty()) {
    return Status::kSuccess;
  }
  DataChunk* target = &w->joined_scratch;
  if (!w->post_ops.empty()) {
    bool exhausted = false;
    for (const auto& op : w->post_ops) {
      if (target->Empty()) {
        break;
      }
      if (op->IsPassThrough()) {
        continue;
      }
      bool passed_through = false;
      w->post_scratch.Reset();
      RETURN_IF_FAIL(op->ProcessPassThrough(ctx, *target, &w->post_scratch,
                                            &exhausted, &passed_through));
      if (!passed_through) {
        std::swap(*target, w->post_scratch);
        w->post_scratch.Reset();
      }
    }
  }
  if (!target->Empty()) {
    RETURN_IF_FAIL(agg_sink_->Consume(ctx, worker_id, *target));
  }
  w->joined_scratch.Reset();
  return Status::kSuccess;
}

Status OocFusedHashProbeAggSink::ConsumeInMemory(PipelineContext* ctx,
                                                 size_t worker_id,
                                                 const DataChunk& input) {
  if (skip_empty_build_ || input.Empty()) {
    return Status::kSuccess;
  }
  if (worker_id >= workers_.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "fused hash probe agg worker_id out of range");
  }
  WorkerState* w = &workers_[worker_id];
  const OocHashJoinSpec& spec = join_ctx_->spec;
  const std::vector<slot_t>& probe_cols =
      spec.build_left ? spec.right_cols : spec.left_cols;
  const std::vector<bool>* ns =
      join_ctx_->any_null_safe ? &spec.key_null_safe : nullptr;

  // OOC-09: only acquire `ci_index_mu_` when a VARCHAR probe key can still
  // promote `join_ctx_->build_key_ci` at runtime.
  const bool may_promote_ci =
      join_ctx_->key_mode == PipelineJoinHashIndex::KeyMode::kBytes &&
      !join_ctx_->build_rows.empty() && has_possible_varchar_probe_key_ &&
      !all_varchar_keys_ci_.load(std::memory_order_acquire);
  const bool need_ci_lock = worker_count_ > 1 && may_promote_ci;
  std::shared_lock<std::shared_mutex> rlock(ci_index_mu_, std::defer_lock);
  if (need_ci_lock) {
    rlock.lock();
  }

  // Check if any probe key column introduces a case-insensitive VARCHAR that
  // was not yet reflected in `join_ctx_->build_key_ci`.
  if (may_promote_ci) {
    bool needs_promote = false;
    for (size_t i = 0; i < probe_cols.size() && !needs_promote; ++i) {
      const slot_t c = probe_cols[i];
      if (i >= join_ctx_->build_key_ci.size() ||
          join_ctx_->build_key_ci[i] != 0U || c >= input.ColumnCount()) {
        continue;
      }
      const ColumnVector& col = input.ColumnAt(c);
      if (col.Type() != ValueType::kVarChar && !col.IsHeterogeneous()) {
        continue;
      }
      if (col.ColumnCollation() == Collation::kCaseInsensitive &&
          !col.IsHeterogeneous() && !col.HasMixedCollation()) {
        // Check if at least one non-null value exists.
        for (size_t r = 0; r < input.Size(); ++r) {
          if (!col.IsNull(r)) {
            needs_promote = true;
            break;
          }
        }
      } else if (col.HasMixedCollation() || col.IsHeterogeneous()) {
        for (size_t r = 0; r < input.Size(); ++r) {
          const Value v = col.ValueAt(r);
          if (!v.IsNull() && v.IsCaseInsensitive()) {
            needs_promote = true;
            break;
          }
        }
      }
    }
    if (needs_promote) {
      if (need_ci_lock) {
        rlock.unlock();
      }
      std::unique_lock<std::shared_mutex> wlock(ci_index_mu_, std::defer_lock);
      if (need_ci_lock) {
        wlock.lock();
      }
      bool promoted_ci = false;
      for (size_t i = 0; i < probe_cols.size(); ++i) {
        const slot_t c = probe_cols[i];
        if (i >= join_ctx_->build_key_ci.size() ||
            join_ctx_->build_key_ci[i] != 0U || c >= input.ColumnCount()) {
          continue;
        }
        const ColumnVector& col = input.ColumnAt(c);
        for (size_t r = 0; r < input.Size(); ++r) {
          const Value v = col.ValueAt(r);
          if (!v.IsNull() && v.IsCaseInsensitive()) {
            join_ctx_->build_key_ci[i] = 1;
            promoted_ci = true;
            break;
          }
        }
      }
      if (promoted_ci) {
        const std::vector<slot_t>& build_cols =
            spec.build_left ? spec.left_cols : spec.right_cols;
        join_ctx_->hash_index.Init(join_ctx_->key_mode,
                                   join_ctx_->build_rows.size());
        for (size_t i = join_ctx_->build_rows.size(); i > 0; --i) {
          if (((join_ctx_->build_rows.size() - i) & 4095U) == 0) {
            RETURN_IF_FAIL(CheckJoinCancel(ctx));
          }
          const size_t idx = i - 1;
          const ExtractedJoinKey bk = ExtractJoinKey(
              join_ctx_->build_rows[idx], build_cols, join_ctx_->key_mode,
              join_ctx_->int_key_type, &w->key_scratch, ns,
              join_ctx_->any_null_safe, &join_ctx_->build_key_ci);
          if (bk.valid) {
            join_ctx_->hash_index.Insert(bk.hash, bk.int_key, w->key_scratch,
                                         idx);
          }
        }
        if (probe_only_scalar_fast_path_) {
          if (!RebuildChainCounts(ctx, &w->key_scratch)) {
            return StatusError(StatusCode::kMemoryLimitExceeded,
                               "fused hash probe chain counts grant exhausted");
          }
          RETURN_IF_FAIL(CheckJoinCancel(ctx));
        }
        // Check if every VARCHAR probe key is now promoted to CI so future
        // batches can skip `ci_index_mu_` entirely.
        const Schema& pschema =
            spec.build_left ? spec.right_schema : spec.left_schema;
        bool now_all_ci = true;
        for (size_t i = 0; i < probe_cols.size(); ++i) {
          const slot_t c = probe_cols[i];
          if ((c >= pschema.ColumnCount() ||
               pschema.GetColumn(c).Type() == ValueType::kVarChar) &&
              (i >= join_ctx_->build_key_ci.size() ||
               join_ctx_->build_key_ci[i] == 0U)) {
            now_all_ci = false;
            break;
          }
        }
        if (now_all_ci) {
          all_varchar_keys_ci_.store(true, std::memory_order_release);
        }
      }
      if (need_ci_lock) {
        wlock.unlock();
        rlock.lock();
      }
    }
  }

  if (probe_only_scalar_fast_path_) {
    return ConsumeFastScalar(ctx, w, input);
  }

  const bool check_runtime_filter = join_ctx_->runtime_filter != nullptr &&
                                    !join_ctx_->dynamic_filter_published &&
                                    probe_cols.size() == 1;

  if (!join_ctx_->build_rows.empty() &&
      CanProbeInt64Batch(*join_ctx_, input, w->joined_scratch, probe_cols)) {
    const bool count_small_rf = join_ctx_->small_build_runtime_filter &&
                                !join_ctx_->dynamic_filter_published &&
                                join_ctx_->runtime_filter == nullptr &&
                                spec.kind == JoinKind::kInner;
    size_t row_cursor = 0;
    size_t chain_cursor = PipelineJoinHashIndex::kNil;
    while (row_cursor < input.Size()) {
      RETURN_IF_FAIL(CheckJoinCancel(ctx));
      ProbeInt64Batch(
          spec, join_ctx_->hash_index, *join_ctx_->build_chunk, input,
          probe_cols[0], kDefaultVectorSize, check_runtime_filter,
          join_ctx_->runtime_filter.get(), count_small_rf, &row_cursor,
          &chain_cursor, &w->probe_match_indices, &w->build_match_indices,
          &w->joined_scratch, &w->actual_probe_rows,
          &w->dynamic_filter_probe_rows, &w->dynamic_filter_null_rejected,
          &w->dynamic_filter_rejected, &w->join_matches);
      if (w->joined_scratch.Size() >= kDefaultVectorSize) {
        RETURN_IF_FAIL(FlushJoinedChunk(ctx, worker_id, w));
      }
    }
    return FlushJoinedChunk(ctx, worker_id, w);
  }

  for (size_t r = 0; r < input.Size(); ++r) {
    if ((w->actual_probe_rows & 4095U) == 0) {
      RETURN_IF_FAIL(CheckJoinCancel(ctx));
    }
    if (check_runtime_filter) {
      ++w->actual_probe_rows;
      ++w->dynamic_filter_probe_rows;
      if (probe_cols[0] >= input.ColumnCount()) {
        ++w->dynamic_filter_null_rejected;
        continue;
      }
      const Value key = input.ColumnAt(probe_cols[0]).ValueAt(r);
      if (key.IsNull()) {
        ++w->dynamic_filter_null_rejected;
        continue;
      }
      if ((key.type != ValueType::kInt64 && key.type != ValueType::kDate) ||
          join_ctx_->runtime_filter->Reject(key.value.int_value)) {
        ++w->dynamic_filter_rejected;
        continue;
      }
    } else {
      ++w->actual_probe_rows;
    }

    w->probe_state.row = input.RowAt(r);
    w->probe_state.pos = input.PositionAt(r);
    const ExtractedJoinKey pk =
        ExtractJoinKey(w->probe_state.row, probe_cols, join_ctx_->key_mode,
                       join_ctx_->int_key_type, &w->key_scratch, ns,
                       join_ctx_->any_null_safe, &join_ctx_->build_key_ci);
    w->probe_state.active = true;
    w->probe_state.matched_any = false;
    w->probe_state.has_non_safe_null = pk.has_non_safe_null;
    w->probe_state.next_entry =
        (pk.valid && !join_ctx_->build_rows.empty())
            ? join_ctx_->hash_index.Find(pk.hash, pk.int_key, w->key_scratch)
            : PipelineJoinHashIndex::kNil;
    if (join_ctx_->small_build_runtime_filter &&
        !join_ctx_->dynamic_filter_published &&
        join_ctx_->runtime_filter == nullptr && spec.kind == JoinKind::kInner &&
        w->probe_state.next_entry == PipelineJoinHashIndex::kNil) {
      if (!pk.valid && pk.has_non_safe_null) {
        ++w->dynamic_filter_null_rejected;
      } else {
        ++w->dynamic_filter_rejected;
      }
    }

    while (w->probe_state.active) {
      const size_t before_out = w->joined_scratch.Size();
      RETURN_IF_FAIL(StepActiveProbeRow(
          spec, join_ctx_->hash_index, join_ctx_->build_rows,
          join_ctx_->build_positions, /*build_matched=*/nullptr,
          /*chunked_skew_mode=*/false, join_ctx_->build_total_rows, nullptr,
          &w->probe_state, &w->joined_scratch, kDefaultVectorSize));
      w->join_matches += (w->joined_scratch.Size() - before_out);
      if (w->joined_scratch.Size() >= kDefaultVectorSize) {
        RETURN_IF_FAIL(FlushJoinedChunk(ctx, worker_id, w));
      }
    }
  }
  return FlushJoinedChunk(ctx, worker_id, w);
}

Status OocFusedHashProbeAggSink::ConsumeSpilled(PipelineContext* ctx,
                                                const DataChunk& input) {
  if (input.Empty() || spilled_state_ == nullptr ||
      spilled_state_->p_writers.empty()) {
    return Status::kSuccess;
  }
  const OocHashJoinSpec& spec = join_ctx_->spec;
  const std::vector<slot_t>& probe_cols =
      spec.build_left ? spec.right_cols : spec.left_cols;
  const std::vector<bool>* ns =
      join_ctx_->any_null_safe ? &spec.key_null_safe : nullptr;
  QueryMemoryGrant::LocalBatchCache* cache_ptr =
      grant_cache_.has_value() ? &*grant_cache_ : nullptr;
  WorkerState* w = workers_.data();

  for (size_t r = 0; r < input.Size(); ++r) {
    if ((r & 4095U) == 0) {
      RETURN_IF_FAIL(CheckJoinCancel(ctx));
    }
    Row row = input.RowAt(r);
    const RowPosition pos = input.PositionAt(r);
    const uint64_t h = PartitionHashForRow(
        row, probe_cols, ns, join_ctx_->any_null_safe, &w->key_scratch);
    const uint32_t bucket = RecursivePartitioner::RadixBucket(
        h, /*depth=*/0, join_ctx_->root_fanout_bits);
    if (bucket == 0 && hybrid_p0_active_) {
      bool promoted_ci = false;
      for (size_t i = 0; i < probe_cols.size(); ++i) {
        const slot_t c = probe_cols[i];
        if (i < join_ctx_->build_key_ci.size() &&
            join_ctx_->build_key_ci[i] == 0U && c < row.Count() &&
            !row[c].IsNull() && row[c].IsCaseInsensitive()) {
          join_ctx_->build_key_ci[i] = 1;
          promoted_ci = true;
        }
      }
      if (promoted_ci &&
          join_ctx_->key_mode == PipelineJoinHashIndex::KeyMode::kBytes) {
        const std::vector<slot_t>& build_cols =
            spec.build_left ? spec.left_cols : spec.right_cols;
        join_ctx_->hash_index.Init(join_ctx_->key_mode,
                                   join_ctx_->build_rows.size());
        for (size_t i = join_ctx_->build_rows.size(); i > 0; --i) {
          if (((join_ctx_->build_rows.size() - i) & 4095U) == 0) {
            RETURN_IF_FAIL(CheckJoinCancel(ctx));
          }
          const size_t idx = i - 1;
          const ExtractedJoinKey bk = ExtractJoinKey(
              join_ctx_->build_rows[idx], build_cols, join_ctx_->key_mode,
              join_ctx_->int_key_type, &w->key_scratch, ns,
              join_ctx_->any_null_safe, &join_ctx_->build_key_ci);
          if (bk.valid) {
            join_ctx_->hash_index.Insert(bk.hash, bk.int_key, w->key_scratch,
                                         idx);
          }
        }
      }
      w->probe_state.row = std::move(row);
      w->probe_state.pos = pos;
      const ExtractedJoinKey pk =
          ExtractJoinKey(w->probe_state.row, probe_cols, join_ctx_->key_mode,
                         join_ctx_->int_key_type, &w->key_scratch, ns,
                         join_ctx_->any_null_safe, &join_ctx_->build_key_ci);
      w->probe_state.active = true;
      w->probe_state.matched_any = false;
      w->probe_state.has_non_safe_null = pk.has_non_safe_null;
      w->probe_state.next_entry =
          (pk.valid && !join_ctx_->build_rows.empty())
              ? join_ctx_->hash_index.Find(pk.hash, pk.int_key, w->key_scratch)
              : PipelineJoinHashIndex::kNil;
      while (w->probe_state.active) {
        RETURN_IF_FAIL(StepActiveProbeRow(
            spec, join_ctx_->hash_index, join_ctx_->build_rows,
            join_ctx_->build_positions, &join_ctx_->build_matched,
            /*chunked_skew_mode=*/false, join_ctx_->build_total_rows, nullptr,
            &w->probe_state, &w->joined_scratch, kDefaultVectorSize));
        if (w->joined_scratch.Size() >= kDefaultVectorSize) {
          RETURN_IF_FAIL(FlushJoinedChunk(ctx, 0, w));
        }
      }
      continue;
    }
    const size_t rb = EstimateRowMemoryBytes(row) + sizeof(RowPosition);
    RETURN_IF_FAIL(AppendToGraceBuckets(
        spilled_state_->p_writers, spilled_state_->p_chunks,
        spilled_state_->p_chunk_bytes, spilled_state_->p_row_counts,
        spilled_state_->p_est_bytes, &spilled_state_->total_chunk_bytes,
        spilled_state_->batch_cap, spilled_state_->total_cap, cache_ptr, bucket,
        std::move(row), pos, rb, &spilled_state_->codec_scratch));
  }
  if (hybrid_p0_active_) {
    RETURN_IF_FAIL(FlushJoinedChunk(ctx, 0, w));
  }
  return Status::kSuccess;
}

Status OocFusedHashProbeAggSink::Consume(PipelineContext* ctx, size_t worker_id,
                                         const DataChunk& input) {
  if (spilled_build_) {
    return ConsumeSpilled(ctx, input);
  }
  return ConsumeInMemory(ctx, worker_id, input);
}

Status OocFusedHashProbeAggSink::Combine(PipelineContext* ctx) {
  if (!spilled_build_ && !probe_only_scalar_fast_path_ &&
      agg_sink_ != nullptr) {
    return agg_sink_->Combine(ctx);
  }
  return Status::kSuccess;
}

Status OocFusedHashProbeAggSink::OnSpillRequested(PipelineContext* ctx) {
  if (spilled_build_ && spilled_state_ != nullptr) {
    QueryMemoryGrant::LocalBatchCache* cache_ptr =
        grant_cache_.has_value() ? &*grant_cache_ : nullptr;
    const size_t start_bucket = hybrid_p0_active_ ? 1 : 0;
    for (size_t b = start_bucket; b < spilled_state_->p_writers.size(); ++b) {
      if (spilled_state_->p_writers[b] != nullptr) {
        RETURN_IF_FAIL(FlushGraceBucket(
            b, spilled_state_->p_writers, spilled_state_->p_chunks,
            spilled_state_->p_chunk_bytes, &spilled_state_->total_chunk_bytes,
            cache_ptr, &spilled_state_->codec_scratch));
      }
    }
    if (cache_ptr != nullptr) {
      cache_ptr->FlushUnusedCache();
    }
  }
  if (agg_sink_ != nullptr) {
    return agg_sink_->OnSpillRequested(ctx);
  }
  return Status::kSuccess;
}

Status OocFusedHashProbeAggSink::OnSpillRequested(PipelineContext* ctx,
                                                  size_t worker_id) {
  if (spilled_build_) {
    return OnSpillRequested(ctx);
  }
  if (agg_sink_ != nullptr) {
    return agg_sink_->OnSpillRequested(ctx, worker_id);
  }
  return Status::kSuccess;
}

StatusOr<std::shared_ptr<PipelineSource>> OocFusedHashProbeAggSink::Finalize(
    PipelineContext* ctx) {
  if (spilled_build_) {
    if (ctx == nullptr) {
      return StatusError(StatusCode::kInvalidArgument,
                         "spilled fused hash probe agg requires a context");
    }
    const OocHashJoinSpec& spec = join_ctx_->spec;
    if (hybrid_p0_active_) {
      WorkerState* w = workers_.data();
      if (ShouldKeepBuildOnlyUnmatched(spec.kind, spec.build_left)) {
        const size_t null_probe_w = spec.build_left
                                        ? spec.right_schema.ColumnCount()
                                        : spec.left_schema.ColumnCount();
        for (size_t bi = 0; bi < join_ctx_->build_rows.size(); ++bi) {
          if ((bi & 4095U) == 0) {
            RETURN_IF_FAIL(CheckJoinCancel(ctx));
          }
          if (join_ctx_->build_matched[bi] == 0) {
            AppendNullPaddedRow(&w->joined_scratch, join_ctx_->build_rows[bi],
                                null_probe_w,
                                /*null_on_left=*/!spec.build_left,
                                spec.build_left ? join_ctx_->build_positions[bi]
                                                : RowPosition());
            if (w->joined_scratch.Size() >= kDefaultVectorSize) {
              RETURN_IF_FAIL(FlushJoinedChunk(ctx, 0, w));
            }
          }
        }
      }
      RETURN_IF_FAIL(FlushJoinedChunk(ctx, 0, w));
      join_ctx_->ReleaseResidentMemory();
      hybrid_p0_active_ = false;
    }
    const size_t fanout = join_ctx_->build_buckets.size();
    std::vector<OocAdaptiveHashProbeSource::PendingJoinPair> pairs;
    if (spilled_state_ != nullptr && fanout > 0) {
      QueryMemoryGrant::LocalBatchCache* cache_ptr =
          grant_cache_.has_value() ? &*grant_cache_ : nullptr;
      std::vector<SpillSegmentId> finished_probe_segs(fanout,
                                                      kInvalidSpillSegmentId);
      struct ProbeSegGuard {
        SpillStore* store{nullptr};
        std::vector<SpillSegmentId>* segs{nullptr};
        bool committed{false};
        ProbeSegGuard(SpillStore* s, std::vector<SpillSegmentId>* sg)
            : store(s), segs(sg) {}
        ProbeSegGuard(const ProbeSegGuard&) = delete;
        ProbeSegGuard& operator=(const ProbeSegGuard&) = delete;
        ProbeSegGuard(ProbeSegGuard&&) = delete;
        ProbeSegGuard& operator=(ProbeSegGuard&&) = delete;
        ~ProbeSegGuard() {
          if (!committed && store != nullptr && segs != nullptr) {
            for (SpillSegmentId seg : *segs) {
              if (seg != kInvalidSpillSegmentId) {
                store->DropSegment(seg);
              }
            }
          }
        }
      } probe_seg_guard(&ctx->spill_store, &finished_probe_segs);

      for (size_t b = 0; b < fanout; ++b) {
        if (spilled_state_->p_writers[b] == nullptr) {
          continue;
        }
        RETURN_IF_FAIL(FlushGraceBucket(
            b, spilled_state_->p_writers, spilled_state_->p_chunks,
            spilled_state_->p_chunk_bytes, &spilled_state_->total_chunk_bytes,
            cache_ptr, &spilled_state_->codec_scratch));
        const OocBuildSpillBucket& bb = join_ctx_->build_buckets[b];
        if (spilled_state_->p_row_counts[b] == 0) {
          spilled_state_->p_writers[b]->Abort();
          continue;
        }
        if (bb.row_count == 0 &&
            !ShouldKeepProbeOnlyUnmatched(spec.kind, spec.build_left)) {
          spilled_state_->p_writers[b]->Abort();
          continue;
        }
        ASSIGN_OR_RETURN(SpillSegmentId, pseg,
                         spilled_state_->p_writers[b]->Finish(false));
        finished_probe_segs[b] = pseg;
      }

      pairs.reserve(fanout);
      for (size_t b = 0; b < fanout; ++b) {
        OocBuildSpillBucket& bb = join_ctx_->build_buckets[b];
        if (spilled_state_->p_row_counts[b] == 0) {
          for (const SpillSegmentId seg : bb.segment_ids) {
            if (seg != kInvalidSpillSegmentId) {
              ctx->spill_store.DropSegment(seg);
            }
          }
          bb.segment_ids.clear();
          continue;
        }
        if (bb.row_count == 0) {
          if (ShouldKeepProbeOnlyUnmatched(spec.kind, spec.build_left)) {
            pairs.push_back(OocAdaptiveHashProbeSource::PendingJoinPair{
                .build_segs = {},
                .build_rows = 0,
                .build_bytes = 0,
                .build_parent_bytes = join_ctx_->total_build_bytes,
                .probe_seg = finished_probe_segs[b],
                .probe_rows = spilled_state_->p_row_counts[b],
                .probe_bytes = spilled_state_->p_est_bytes[b],
                .depth = 0,
                .bit_offset = join_ctx_->root_fanout_bits,
            });
            finished_probe_segs[b] = kInvalidSpillSegmentId;
          }
          continue;
        }
        pairs.push_back(OocAdaptiveHashProbeSource::PendingJoinPair{
            .build_segs = std::move(bb.segment_ids),
            .build_rows = bb.row_count,
            .build_bytes = bb.estimated_bytes,
            .build_parent_bytes = join_ctx_->total_build_bytes,
            .probe_seg = finished_probe_segs[b],
            .probe_rows = spilled_state_->p_row_counts[b],
            .probe_bytes = spilled_state_->p_est_bytes[b],
            .depth = 0,
            .bit_offset = join_ctx_->root_fanout_bits,
        });
        bb.segment_ids.clear();
        finished_probe_segs[b] = kInvalidSpillSegmentId;
      }
      probe_seg_guard.committed = true;
    }
    spilled_state_.reset();
    if (grant_cache_.has_value()) {
      grant_cache_->ReleaseAll();
    }

    OocAdaptiveHashProbeSource grace_probe(join_ctx_, nullptr, {},
                                           label_ + "GraceProbe");
    grace_probe.opened_ = true;
    grace_probe.pending_pairs_ = std::move(pairs);
    grace_probe.consumer_guard_ = std::move(consumer_guard_);
    consumer_guard_.reset();
    grace_probe.grant_cache_ = std::move(grant_cache_);
    grant_cache_.reset();

    WorkerState* w = workers_.data();
    while (true) {
      RETURN_IF_FAIL(ctx->CheckCancelled());
      w->joined_scratch.Reset();
      ASSIGN_OR_RETURN(
          bool, has,
          grace_probe.NextBatch(ctx, &w->joined_scratch, kDefaultVectorSize));
      if (!has) {
        break;
      }
      RETURN_IF_FAIL(FlushJoinedChunk(ctx, 0, w));
      if (ctx->grant.SpillRequested()) {
        RETURN_IF_FAIL(agg_sink_->OnSpillRequested(ctx));
        (void)ctx->grant.ReleaseUnusedGrantForReclaim();
      }
    }
    workers_.clear();
    join_ctx_->ReleaseResidentMemory();
    return agg_sink_->Finalize(ctx);
  }

  for (const WorkerState& w : workers_) {
    join_ctx_->actual_probe_rows += w.actual_probe_rows;
    join_ctx_->join_matches += w.join_matches;
    join_ctx_->dynamic_filter_probe_rows += w.dynamic_filter_probe_rows;
    join_ctx_->dynamic_filter_rejected += w.dynamic_filter_rejected;
    join_ctx_->dynamic_filter_null_rejected += w.dynamic_filter_null_rejected;
  }
  if (probe_only_scalar_fast_path_) {
    std::vector<FastScalarAggState> merged(fast_agg_specs_.size());
    for (const WorkerState& w : workers_) {
      for (size_t a = 0; a < fast_agg_specs_.size(); ++a) {
        merged[a].count += w.fast_aggs[a].count;
        if (fast_agg_specs_[a].kind == FastScalarAggSpec::Kind::kSumInt64) {
          if (__builtin_add_overflow(merged[a].int_sum, w.fast_aggs[a].int_sum,
                                     &merged[a].int_sum)) {
            return StatusError(StatusCode::kIsInfinity,
                               "integer overflow in SUM");
          }
        }
      }
    }
    std::vector<Value> row_vals;
    row_vals.reserve(fast_agg_specs_.size());
    for (size_t a = 0; a < fast_agg_specs_.size(); ++a) {
      if (fast_agg_specs_[a].kind == FastScalarAggSpec::Kind::kSumInt64) {
        if (merged[a].count == 0) {
          row_vals.emplace_back();
        } else {
          row_vals.emplace_back(merged[a].int_sum);
        }
      } else {
        row_vals.emplace_back(static_cast<int64_t>(merged[a].count));
      }
    }
    DataChunk out_chunk;
    out_chunk.Append(Row(std::move(row_vals)));
    workers_.clear();
    ReleaseChainCounts();
    if (grant_cache_.has_value()) {
      grant_cache_->ReleaseAll();
    }
    grant_cache_.reset();
    consumer_guard_.reset();
    join_ctx_->ReleaseResidentMemory();
    std::vector<DataChunk> chunks;
    chunks.push_back(std::move(out_chunk));
    return std::make_shared<ChunkVectorSource>(std::move(chunks), label_);
  }
  workers_.clear();
  if (grant_cache_.has_value()) {
    grant_cache_->ReleaseAll();
  }
  grant_cache_.reset();
  consumer_guard_.reset();
  join_ctx_->ReleaseResidentMemory();
  return agg_sink_->Finalize(ctx);
}

void OocFusedHashProbeAggSink::RenderTree(std::ostream& out, int indent,
                                          bool is_dump) const {
  const std::string pad(static_cast<size_t>(std::max(0, indent)), ' ');
  out << pad << label_;
  if (is_dump) {
    out << " (dop=" << worker_count_
        << ", spilled_build=" << (spilled_build_ ? "true" : "false") << ")";
  }
  out << "\n";
  if (agg_sink_ != nullptr) {
    if (is_dump) {
      agg_sink_->DumpExplain(out, indent + 2);
    } else {
      agg_sink_->Explain(out, indent + 2);
    }
  }
  for (size_t i = post_join_ops_.size(); i > 0; --i) {
    if (post_join_ops_[i - 1] != nullptr) {
      if (is_dump) {
        post_join_ops_[i - 1]->DumpExplain(out, indent + 2);
      } else {
        post_join_ops_[i - 1]->Explain(out, indent + 2);
      }
    }
  }
  if (join_ctx_ != nullptr) {
    const OocHashJoinSpec& spec = join_ctx_->spec;
    const std::string jpad(static_cast<size_t>(std::max(0, indent + 2)), ' ');
    const std::string child_pad(static_cast<size_t>(std::max(0, indent + 4)),
                                ' ');
    std::string_view kind_name = "PartitionedHashJoin";
    switch (spec.kind) {
      case JoinKind::kSemi:
        kind_name = "SemiHashJoin";
        break;
      case JoinKind::kAnti:
        kind_name = "AntiHashJoin";
        break;
      case JoinKind::kLeftOuter:
        kind_name = "LeftHashJoin";
        break;
      default:
        kind_name = "PartitionedHashJoin";
        break;
    }
    out << jpad << kind_name;
    if (join_ctx_->any_null_safe) {
      out << " null_safe=true";
    }
    if (spec.left_cols.size() != 1) {
      out << " keys=" << spec.left_cols.size();
    }
    if (spec.residual_predicate) {
      std::string text = spec.residual_predicate->ToString();
      if (text.size() >= 2 && text.front() == '(' && text.back() == ')') {
        text = text.substr(1, text.size() - 2);
      }
      out << " residual: " << text;
    }
    out << "\n";
    if (is_dump && !join_ctx_->dynamic_filter_description.empty()) {
      const bool skipped =
          join_ctx_->dynamic_filter_description.starts_with("skipped=");
      if (skipped) {
        out << child_pad << "DynamicFilter build_side="
            << (spec.build_left ? "left" : "right") << " published=none "
            << join_ctx_->dynamic_filter_description << "\n";
      } else {
        out << child_pad << "DynamicFilter build_side="
            << (spec.build_left ? "left" : "right") << " published="
            << (join_ctx_->dynamic_filter_published ? "scan" : "join");
        if (!join_ctx_->dynamic_filter_published) {
          out << " attach_reason="
              << (spec.runtime_filter_probe_target ? "target_refused"
                                                   : "no_probe_target");
        }
        out << " " << join_ctx_->dynamic_filter_description << "\n"
            << child_pad
            << "probe_rows_scanned=" << join_ctx_->dynamic_filter_probe_rows
            << " probe_rows_pruned=" << join_ctx_->dynamic_filter_rejected
            << "\n"
            << child_pad << "probe_rows_null_rejected="
            << join_ctx_->dynamic_filter_null_rejected << "\n";
      }
    }
    if (is_dump && join_ctx_->finalized && spec.kind == JoinKind::kInner) {
      out << child_pad
          << "HashJoin actual_build_rows=" << join_ctx_->build_total_rows
          << " actual_probe_rows=" << join_ctx_->actual_probe_rows
          << " join_matches=" << join_ctx_->join_matches << "\n";
      if (join_ctx_->build_total_rows == 0 && !join_ctx_->probe_opened) {
        out << child_pad << "EmptyBuildShortCircuit probe_opened=false\n";
      }
      if (join_ctx_->small_build_runtime_filter) {
        const size_t total_rejected = join_ctx_->dynamic_filter_rejected +
                                      join_ctx_->dynamic_filter_null_rejected;
        out << child_pad << "RuntimeFilter type=exact_set keys="
            << join_ctx_->small_build_distinct_keys << "\n"
            << child_pad << "probe_rows_rejected=" << total_rejected << "\n"
            << child_pad << "probe_rows_null_rejected="
            << join_ctx_->dynamic_filter_null_rejected << "\n";
      }
    }
    RenderStreamTree(out, indent + 4, is_dump, join_ctx_->build_ops_explain,
                     join_ctx_->build_source_weak,
                     join_ctx_->build_explain_snapshot, nullptr);
  }
}

void OocFusedHashProbeAggSink::Explain(std::ostream& out, int indent) const {
  RenderTree(out, indent, /*is_dump=*/false);
}

void OocFusedHashProbeAggSink::DumpExplain(std::ostream& out,
                                           int indent) const {
  RenderTree(out, indent, /*is_dump=*/true);
}

}  // namespace tinylamb
