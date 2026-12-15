/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <bit>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <mutex>
#include <new>
#include <optional>
#include <ostream>
#include <ranges>
#include <span>
#include <sstream>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/join_kind.hpp"
#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/set_operation.hpp"
#include "common/spill/spill_store.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "database/transaction_context.hpp"
#include "executor/data_chunk.hpp"
#include "executor/detail/disjunctive_join_branches.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/ooc/alloc_safe.hpp"
#include "executor/detail/ooc/chunk_codec.hpp"
#include "executor/detail/ooc/external_sorter.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/detail/work_table_index.hpp"
#include "expression/binary_expression.hpp"
#include "expression/expression.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
#include "page/row_position.hpp"
#include "query/statement.hpp"
#include "type/row.hpp"
#include "type/row_block_codec.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
namespace {

constexpr size_t kMinJoinMemBudget = 16384;

bool StatementReferencesCte(  // NOLINT(misc-no-recursion)
    const SelectStatement& stmt, std::string_view cte_name);

bool ExpressionReferencesCte(  // NOLINT(misc-no-recursion)
    const Expression& expr, std::string_view cte_name) {
  if (!expr) {
    return false;
  }
  if (expr->Type() == TypeTag::kQueryExp) {
    const QueryExpression& qe = expr->AsQueryExpression();
    if (qe.Query() != nullptr &&
        StatementReferencesCte(*qe.Query(), cte_name)) {
      return true;
    }
    return ExpressionReferencesCte(qe.Test(), cte_name);
  }
  return std::ranges::any_of(ExpressionChildren(expr),
                             [&](const Expression& child) {
                               return ExpressionReferencesCte(child, cte_name);
                             });
}

bool SetOpNodeReferencesCte(  // NOLINT(misc-no-recursion)
    const SetOperationTree* node, const SelectStatement* self,
    std::string_view cte_name) {
  if (node == nullptr) {
    return false;
  }
  if (node->first != nullptr && node->first.get() != self &&
      StatementReferencesCte(*node->first, cte_name)) {
    return true;
  }
  return std::ranges::any_of(node->branches, [&](const auto& branch) {
    return branch != nullptr && branch.get() != self &&
           StatementReferencesCte(*branch, cte_name);
  });
}

bool StatementReferencesCte(  // NOLINT(misc-no-recursion)
    const SelectStatement& stmt, std::string_view cte_name) {
  const auto check_with_entry =
      [&](const std::string& with_name,
          const std::shared_ptr<SelectStatement>& with_body)
      -> std::optional<bool> {
    const bool shadows_here = IdentifierEquals(with_name, cte_name);
    if (shadows_here && stmt.IsRecursiveWith(with_name)) {
      return false;
    }
    if (with_body != nullptr && StatementReferencesCte(*with_body, cte_name)) {
      return true;
    }
    if (shadows_here) {
      return false;
    }
    return std::nullopt;
  };
  if (!stmt.WithQueryOrder().empty()) {
    for (const std::string& with_name : stmt.WithQueryOrder()) {
      auto it = stmt.WithQueries().find(with_name);
      if (it == stmt.WithQueries().end()) {
        continue;
      }
      if (auto decided = check_with_entry(it->first, it->second)) {
        return *decided;
      }
    }
  } else {
    for (const auto& [with_name, with_body] : stmt.WithQueries()) {
      if (auto decided = check_with_entry(with_name, with_body)) {
        return *decided;
      }
    }
  }
  for (const SelectSource& src : stmt.Sources()) {
    if (src.query != nullptr) {
      if (StatementReferencesCte(*src.query, cte_name)) {
        return true;
      }
    } else if (!src.table.empty() && IdentifierEquals(src.table, cte_name)) {
      return true;
    }
    if (ExpressionReferencesCte(src.join_condition, cte_name) ||
        ExpressionReferencesCte(src.unnest, cte_name)) {
      return true;
    }
  }
  if (ExpressionReferencesCte(stmt.WhereClause(), cte_name) ||
      ExpressionReferencesCte(stmt.Having(), cte_name) ||
      ExpressionReferencesCte(stmt.Qualify(), cte_name)) {
    return true;
  }
  for (const NamedExpression& item : stmt.SelectList()) {
    if (ExpressionReferencesCte(item.expression, cte_name)) {
      return true;
    }
  }
  for (const Expression& expr : stmt.GroupBy()) {
    if (ExpressionReferencesCte(expr, cte_name)) {
      return true;
    }
  }
  for (const Expression& expr : stmt.DistinctOn()) {
    if (ExpressionReferencesCte(expr, cte_name)) {
      return true;
    }
  }
  for (const auto& term : stmt.OrderBy()) {
    if (ExpressionReferencesCte(term.expression, cte_name)) {
      return true;
    }
  }
  for (const auto& branch : stmt.UnionAll()) {
    if (branch != nullptr && StatementReferencesCte(*branch, cte_name)) {
      return true;
    }
  }
  return SetOpNodeReferencesCte(stmt.GetSetOperationTree().get(), &stmt,
                                cte_name);
}

Status CheckPipelineCancel(PipelineContext* ctx) noexcept {
  if (ctx != nullptr) {
    return ctx->CheckCancelled();
  }
  return Transaction::CheckThreadStatementTimeout();
}

StatusOr<bool> PullStreamChunk(
    PipelineContext* ctx, PipelineSource* src,
    const std::vector<std::shared_ptr<PipelineOperator>>& ops, DataChunk* out,
    size_t max_rows, bool* stream_eof) {
  out->Reset();
  if (*stream_eof || src == nullptr) {
    *stream_eof = true;
    return false;
  }
  while (true) {
    RETURN_IF_FAIL(CheckPipelineCancel(ctx));
    DataChunk batch;
    ASSIGN_OR_RETURN(bool, got, src->NextBatch(ctx, &batch, max_rows));
    if (!got || batch.Empty()) {
      *stream_eof = true;
      return false;
    }
    DataChunk cur = std::move(batch);
    DataChunk next;
    for (const auto& op : ops) {
      if (cur.Empty()) {
        break;
      }
      if (op->IsPassThrough()) {
        continue;
      }
      next.Reset();
      bool op_exhausted = false;
      bool passed_through = false;
      RETURN_IF_FAIL(op->ProcessPassThrough(ctx, cur, &next, &op_exhausted,
                                            &passed_through));
      if (!passed_through) {
        // Swap so `next` keeps the consumed chunk's storage for the next
        // operator's `Reset` reuse path instead of moving into a husk.
        std::swap(cur, next);
      }
      if (op_exhausted) {
        *stream_eof = true;
      }
    }
    if (!cur.Empty()) {
      *out = std::move(cur);
      return true;
    }
    if (*stream_eof) {
      return false;
    }
  }
}

void DumpStreamChain(
    std::ostream& out, int indent, bool is_dump,
    const std::shared_ptr<PipelineSource>& src,
    const std::vector<std::shared_ptr<PipelineOperator>>& ops) {
  for (const auto& op : std::views::reverse(ops)) {
    if (is_dump) {
      op->DumpExplain(out, indent);
    } else {
      op->Explain(out, indent);
    }
  }
  if (src != nullptr) {
    if (is_dump) {
      src->DumpExplain(out, indent);
    } else {
      src->Explain(out, indent);
    }
  }
}

[[nodiscard]] constexpr bool WillAddExceed(size_t current, size_t add,
                                           size_t budget) noexcept {
  return add > budget || current > budget - add;
}

void WriteIndentedLines(std::ostream& out, int indent,
                        const std::string& text) {
  if (text.empty()) {
    return;
  }
  const std::string prefix(static_cast<size_t>(std::max(0, indent)), ' ');
  std::istringstream iss(text);
  std::string line;
  while (std::getline(iss, line)) {
    out << prefix << line << "\n";
  }
}

void DumpExplainRefs(
    std::ostream& out, int indent,
    const OocCrossJoinContext::ExplainSourceRef& src_ref,
    const std::vector<OocCrossJoinContext::ExplainOperatorRef>& op_refs) {
  for (const auto& ref : std::views::reverse(op_refs)) {
    if (const auto locked = ref.op.lock()) {
      locked->DumpExplain(out, indent);
    } else {
      WriteIndentedLines(out, indent, ref.dump_snapshot);
    }
  }
  if (const auto locked = src_ref.source.lock()) {
    locked->DumpExplain(out, indent);
  } else {
    WriteIndentedLines(out, indent, src_ref.dump_snapshot);
  }
}

StatusOr<bool> PullWorkerStreamChunk(
    PipelineContext* ctx, PipelineSource* src,
    const std::vector<std::shared_ptr<PipelineOperator>>& ops, size_t worker_id,
    DataChunk* out, size_t max_rows, bool* stream_eof) {
  out->Reset();
  if (*stream_eof || src == nullptr) {
    *stream_eof = true;
    return false;
  }
  while (true) {
    RETURN_IF_FAIL(CheckPipelineCancel(ctx));
    DataChunk batch;
    ASSIGN_OR_RETURN(bool, got,
                     src->NextBatchParallel(ctx, worker_id, &batch, max_rows));
    if (!got || batch.Empty()) {
      *stream_eof = true;
      return false;
    }
    DataChunk cur = std::move(batch);
    DataChunk next;
    for (const auto& op : ops) {
      if (cur.Empty()) {
        break;
      }
      if (op->IsPassThrough()) {
        continue;
      }
      next.Reset();
      bool op_exhausted = false;
      bool passed_through = false;
      RETURN_IF_FAIL(op->ProcessPassThrough(ctx, cur, &next, &op_exhausted,
                                            &passed_through));
      if (!passed_through) {
        std::swap(cur, next);
      }
      if (op_exhausted) {
        *stream_eof = true;
      }
    }
    if (!cur.Empty()) {
      *out = std::move(cur);
      return true;
    }
    if (*stream_eof) {
      return false;
    }
  }
}

void ReleaseBitsetBudget(
    std::vector<uint64_t>* bits, size_t* charged_bytes,
    std::optional<QueryMemoryGrant::LocalBatchCache>* cache) noexcept {
  if (bits != nullptr) {
    std::vector<uint64_t>().swap(*bits);
  }
  if (charged_bytes != nullptr && *charged_bytes > 0 && cache != nullptr &&
      cache->has_value()) {
    (*cache)->Release(*charged_bytes);
  }
  if (charged_bytes != nullptr) {
    *charged_bytes = 0;
  }
}

Status ReserveAndAllocBitset(
    uint64_t row_count, std::vector<uint64_t>* bits, size_t* charged_bytes,
    std::optional<QueryMemoryGrant::LocalBatchCache>* cache,
    const char* err_msg) {
  ReleaseBitsetBudget(bits, charged_bytes, cache);
  if (row_count == 0) {
    return Status::kSuccess;
  }
  const uint64_t words_u64 = (row_count - 1) / 64 + 1;
  if (words_u64 > std::numeric_limits<size_t>::max() / sizeof(uint64_t)) {
    return StatusError(StatusCode::kMemoryLimitExceeded, err_msg);
  }
  const size_t words = static_cast<size_t>(words_u64);
  const size_t bytes = words * sizeof(uint64_t);
  if (cache != nullptr && cache->has_value() && bytes > 0 &&
      !(*cache)->Reserve(bytes)) {
    return StatusError(StatusCode::kMemoryLimitExceeded, err_msg);
  }
  *charged_bytes = bytes;
  return RunAllocSafeWithRollback(
      [&]() {
        bits->assign(words, 0);
        return Status::kSuccess;
      },
      [&]() { ReleaseBitsetBudget(bits, charged_bytes, cache); }, err_msg);
}

Status AddDeltaRelationRow(relational_detail::Relation* rel, const Row& row,
                           size_t* delta_bytes,
                           QueryMemoryGrant::LocalBatchCache* delta_cache,
                           size_t delta_budget) {
  const size_t row_bytes = EstimateRowMemoryBytes(row) + sizeof(Row);
  if (!rel->HasSpill()) {
    if (ProcessMemoryBudget::Global().AlwaysSpillEnabled() ||
        WillAddExceed(*delta_bytes, row_bytes, delta_budget) ||
        !delta_cache->Reserve(row_bytes)) {
      if (*delta_bytes > 0) {
        delta_cache->Release(*delta_bytes);
        *delta_bytes = 0;
      }
      rel->EnsureSpill();
      RETURN_IF_FAIL(rel->GetStatus());
    } else {
      *delta_bytes += row_bytes;
    }
  }
  return RunAllocSafeWithRollback(
      [&]() {
        rel->AddRow(row);
        return rel->GetStatus();
      },
      [&]() {
        if (*delta_bytes > 0) {
          delta_cache->Release(*delta_bytes);
          *delta_bytes = 0;
        }
      },
      "recursive CTE delta allocation failed");
}

void SetBit(std::vector<uint64_t>* bits, uint64_t idx) {
  const auto word = static_cast<size_t>(idx >> 6);
  if (word >= bits->size()) {
    bits->resize(word + 1, 0);
  }
  (*bits)[word] |= (uint64_t{1} << (idx & 63U));
}

bool GetBit(const std::vector<uint64_t>& bits, uint64_t idx) noexcept {
  const auto word = static_cast<size_t>(idx >> 6);
  if (word >= bits.size()) {
    return false;
  }
  return (bits[word] & (uint64_t{1} << (idx & 63U))) != 0;
}

bool JoinValueEqual(const Value& left, const Value& right) {
  if (left.IsNull() || right.IsNull()) {
    return false;
  }
  const auto result = TryEvaluateBinary(BinaryOperation::kEquals, left, right);
  return result.HasValue() && !result.Value().IsNull() &&
         result.Value().Truthy();
}

bool JoinValueUnmatchable(const Value& value) {
  return value.type == ValueType::kDouble &&
         std::isnan(value.value.double_value);
}

bool IdenticalValue(const Value& a, const Value& b);

bool EqualRowsExact(const Row& a, const Row& b) {
  if (a.Count() != b.Count()) {
    return false;
  }
  for (size_t i = 0; i < a.Count(); ++i) {
    if (!IdenticalValue(a[i], b[i])) {
      return false;
    }
  }
  return true;
}

// True bit-exact value equality for LRU cache keys: type, collation tag
// (unsigned / CI / interval) and payload must all agree.  Unlike
// Value::operator== this does not fold -0.0/+0.0 or NaN payloads, and unlike
// EqualUnderCollation it does not fold case-insensitive varchar pairs.
bool IdenticalValue(const Value& a, const Value& b) {
  if (a.type != b.type || a.Collation() != b.Collation()) {
    return false;
  }
  if (a.IsNull() || b.IsNull()) {
    return a.IsNull() && b.IsNull();
  }
  switch (a.type) {
    // NOLINTNEXTLINE(bugprone-branch-clone) distinct intent in each branch
    case ValueType::kInt64:
      return a.value.int_value == b.value.int_value;
    case ValueType::kDate:
      return a.value.int_value == b.value.int_value;
    case ValueType::kDouble:
      // Compare raw bits so -0.0 != +0.0 and distinct NaN payloads differ.
      return std::bit_cast<uint64_t>(a.value.double_value) ==
             std::bit_cast<uint64_t>(b.value.double_value);
    case ValueType::kVarChar:
      return a.value.varchar_value == b.value.varchar_value;
    default:
      return false;
  }
}

Row NullRow(size_t cols) { return Row(std::vector<Value>(cols)); }

}  // namespace

// --- 1. OocMergeJoinSource ---

OocMergeJoinSource::OocMergeJoinSource(
    OocSetOpInputStream left, OocSetOpInputStream right,
    std::vector<slot_t> left_cols, std::vector<slot_t> right_cols,
    JoinKind kind, size_t left_width, size_t right_width, Expression residual,
    Schema residual_schema, Schema output_schema)
    : left_cols_(std::move(left_cols)),
      right_cols_(std::move(right_cols)),
      kind_(kind),
      left_width_(left_width),
      right_width_(right_width),
      residual_(std::move(residual)),
      residual_conjuncts_(SplitConjuncts(residual_)),
      residual_schema_(std::move(residual_schema)),
      output_schema_(std::move(output_schema)) {
  left_.stream = std::move(left);
  right_.stream = std::move(right);
}

OocMergeJoinSource::~OocMergeJoinSource() {
  right_run_store_.reset();
  ReleaseBitsetBudget(&right_matched_bits_, &right_bits_charged_bytes_,
                      &grant_cache_);
  if (grant_cache_.has_value()) {
    grant_cache_->ReleaseAll();
    grant_cache_.reset();
  }
  consumer_guard_.reset();
}

Status OocMergeJoinSource::AdvanceCursor(PipelineContext* ctx, RowCursor* c) {
  while (c->idx >= c->chunk.Size()) {
    c->chunk.Reset();
    c->idx = 0;
    if (c->eof) {
      c->has_cur = false;
      return Status::kSuccess;
    }
    ASSIGN_OR_RETURN(
        bool, got,
        PullStreamChunk(ctx, c->stream.source.get(), c->stream.operators,
                        &c->chunk, kDefaultVectorSize, &c->eof));
    if (!got || c->chunk.Empty()) {
      c->eof = true;
      c->has_cur = false;
      return Status::kSuccess;
    }
  }
  c->cur = c->chunk.RowAt(c->idx);
  c->cur_pos = c->chunk.PositionAt(c->idx);
  ++c->idx;
  c->has_cur = true;
  return Status::kSuccess;
}

bool OocMergeJoinSource::KeyCannotMatch(const Row& row,
                                        const std::vector<slot_t>& cols) {
  return std::ranges::any_of(cols, [&](slot_t col) {
    return col >= row.Count() || row[col].IsNull() ||
           JoinValueUnmatchable(row[col]);
  });
}

int OocMergeJoinSource::CompareKeys(const Row& l, const Row& r) const {
  const Value kNull;
  for (size_t i = 0; i < left_cols_.size(); ++i) {
    const Value& lhs = left_cols_[i] < l.Count() ? l[left_cols_[i]] : kNull;
    const Value& rhs = right_cols_[i] < r.Count() ? r[right_cols_[i]] : kNull;
    if (JoinValueEqual(lhs, rhs)) {
      continue;
    }
    return CompareUnderCollation(lhs, rhs, ResolveCollation(lhs, rhs)) < 0 ? -1
                                                                           : 1;
  }
  return 0;
}

int OocMergeJoinSource::CompareLeftKeys(const Row& a, const Row& b) const {
  const Value kNull;
  for (const slot_t col : left_cols_) {
    const Value& lhs = col < a.Count() ? a[col] : kNull;
    const Value& rhs = col < b.Count() ? b[col] : kNull;
    if (JoinValueEqual(lhs, rhs)) {
      continue;
    }
    return CompareUnderCollation(lhs, rhs, ResolveCollation(lhs, rhs)) < 0 ? -1
                                                                           : 1;
  }
  return 0;
}

StatusOr<bool> OocMergeJoinSource::PairPasses(const Row& l,
                                              const Row& r) const {
  if (!residual_) {
    return true;
  }
  const Row combined = l + r;
  if (kind_ == JoinKind::kInner) {
    return relational_detail::EvaluateConjunctsTolerant(
        residual_conjuncts_, [&](const Expression& conjunct) {
          return conjunct->TryEvaluate(combined, residual_schema_);
        });
  }
  ASSIGN_OR_RETURN(Value, res,
                   residual_->TryEvaluate(combined, residual_schema_));
  return !res.IsNull() && res.Truthy();
}

Status OocMergeJoinSource::Open(PipelineContext* ctx) {
  budget_bytes_ =
      std::max<size_t>(kMinJoinMemBudget, ctx->OperatorBudgetBytes());
  auto reset_cursor = [](RowCursor* c) {
    c->chunk.Reset();
    c->idx = 0;
    c->eof = false;
    c->has_cur = false;
    c->cur = Row();
    c->cur_pos = RowPosition();
  };
  reset_cursor(&left_);
  reset_cursor(&right_);
  in_run_ = false;
  right_run_store_.reset();
  ReleaseBitsetBudget(&right_matched_bits_, &right_bits_charged_bytes_,
                      &grant_cache_);
  if (grant_cache_.has_value()) {
    grant_cache_->ReleaseAll();
  }
  consumer_guard_.emplace(&ctx->grant);
  const size_t refill =
      std::min<size_t>(QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes,
                       std::max<size_t>(65536, budget_bytes_ / 4));
  grant_cache_.emplace(&ctx->grant, refill);
  active_left_row_ = Row();
  active_left_pos_ = RowPosition();
  active_left_matched_ = false;
  scan_right_active_ = false;
  active_right_chunk_.Reset();
  active_right_idx_ = 0;
  active_right_global_idx_ = 0;
  draining_unmatched_right_ = false;
  unmatched_right_chunk_.Reset();
  unmatched_right_idx_ = 0;
  unmatched_right_global_idx_ = 0;
  if (left_.stream.source != nullptr) {
    RETURN_IF_FAIL(left_.stream.source->Open(ctx));
  }
  for (const auto& op : left_.stream.operators) {
    RETURN_IF_FAIL(op->Open(ctx));
  }
  if (right_.stream.source != nullptr) {
    RETURN_IF_FAIL(right_.stream.source->Open(ctx));
  }
  for (const auto& op : right_.stream.operators) {
    RETURN_IF_FAIL(op->Open(ctx));
  }
  RETURN_IF_FAIL(AdvanceCursor(ctx, &left_));
  RETURN_IF_FAIL(AdvanceCursor(ctx, &right_));
  return Status::kSuccess;
}

StatusOr<bool> OocMergeJoinSource::NextBatch(PipelineContext* ctx,
                                             DataChunk* out, size_t max_rows) {
  const bool semi = kind_ == JoinKind::kSemi;
  const bool anti = kind_ == JoinKind::kAnti;
  const bool left_outer =
      kind_ == JoinKind::kLeftOuter || kind_ == JoinKind::kFullOuter;
  const bool right_outer =
      kind_ == JoinKind::kRightOuter || kind_ == JoinKind::kFullOuter;
  const bool keep_pos = semi || anti;

  out->Reset(output_schema_, max_rows);

  while (out->Size() < max_rows) {
    // 1. Drain unmatched right rows collected for `kRightOuter`/`kFullOuter`.
    if (draining_unmatched_right_) {
      size_t drain_iter = 0;
      while (out->Size() < max_rows) {
        if ((drain_iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(CheckPipelineCancel(ctx));
        }
        if (unmatched_right_idx_ >= unmatched_right_chunk_.Size()) {
          unmatched_right_chunk_.Reset();
          unmatched_right_idx_ = 0;
          ASSIGN_OR_RETURN(
              bool, got, right_run_store_->NextChunk(&unmatched_right_chunk_));
          if (!got) {
            draining_unmatched_right_ = false;
            right_run_store_.reset();
            ReleaseBitsetBudget(&right_matched_bits_,
                                &right_bits_charged_bytes_, &grant_cache_);
            in_run_ = false;
            break;
          }
        }
        const Row r = unmatched_right_chunk_.RowAt(unmatched_right_idx_++);
        const uint64_t ridx = unmatched_right_global_idx_++;
        if (!GetBit(right_matched_bits_, ridx)) {
          out->Append(NullRow(left_width_) + r, RowPosition());
        }
      }
      continue;
    }

    // 2. Active probe of one left row across `right_run_store_`.
    if (scan_right_active_) {
      bool done_with_left_row = false;
      size_t probe_iter = 0;
      while (out->Size() < max_rows) {
        if ((probe_iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(CheckPipelineCancel(ctx));
        }
        if (active_right_idx_ >= active_right_chunk_.Size()) {
          active_right_chunk_.Reset();
          active_right_idx_ = 0;
          ASSIGN_OR_RETURN(bool, got,
                           right_run_store_->NextChunk(&active_right_chunk_));
          if (!got) {
            done_with_left_row = true;
            break;
          }
        }
        const Row r = active_right_chunk_.RowAt(active_right_idx_++);
        const uint64_t ridx = active_right_global_idx_++;
        ASSIGN_OR_RETURN(bool, ok, PairPasses(active_left_row_, r));
        if (!ok) {
          continue;
        }
        active_left_matched_ = true;
        if (right_outer) {
          SetBit(&right_matched_bits_, ridx);
        }
        if (semi) {
          out->Append(active_left_row_, active_left_pos_);
          done_with_left_row = true;
          break;
        }
        if (anti) {
          done_with_left_row = true;
          break;
        }
        out->Append(active_left_row_ + r, RowPosition());
      }
      if (done_with_left_row) {
        scan_right_active_ = false;
        active_right_chunk_.Reset();
        active_right_idx_ = 0;
        if (!active_left_matched_) {
          if (anti) {
            out->Append(active_left_row_, active_left_pos_);
          } else if (left_outer) {
            out->Append(active_left_row_ + NullRow(right_width_),
                        RowPosition());
          }
        }
      }
      continue;
    }

    // 3. Inside an equal-key run: pull next left row matching
    // `right_run_store_`.
    if (in_run_) {
      if (left_.has_cur && !KeyCannotMatch(left_.cur, left_cols_) &&
          CompareLeftKeys(left_.cur, active_left_row_) == 0) {
        active_left_row_ = std::move(left_.cur);
        active_left_pos_ = left_.cur_pos;
        RETURN_IF_FAIL(AdvanceCursor(ctx, &left_));

        if ((semi || anti) && !residual_) {
          if (semi) {
            out->Append(active_left_row_, active_left_pos_);
          }
          continue;
        }
        active_left_matched_ = false;
        RETURN_IF_FAIL(right_run_store_->ResetCursor());
        active_right_chunk_.Reset();
        active_right_idx_ = 0;
        active_right_global_idx_ = 0;
        scan_right_active_ = true;
        continue;
      }
      // Left run finished. Check unmatched right rows if `right_outer`.
      if (right_outer && right_run_store_ != nullptr) {
        RETURN_IF_FAIL(right_run_store_->ResetCursor());
        unmatched_right_chunk_.Reset();
        unmatched_right_idx_ = 0;
        unmatched_right_global_idx_ = 0;
        draining_unmatched_right_ = true;
        continue;
      }
      right_run_store_.reset();
      ReleaseBitsetBudget(&right_matched_bits_, &right_bits_charged_bytes_,
                          &grant_cache_);
      in_run_ = false;
      continue;
    }

    // 4. Advance cursor pair outside equal-key run.
    if (!left_.has_cur && !right_.has_cur) {
      break;
    }
    if (!left_.has_cur) {
      if (right_outer) {
        out->Append(NullRow(left_width_) + right_.cur, RowPosition());
      }
      RETURN_IF_FAIL(AdvanceCursor(ctx, &right_));
      continue;
    }
    if (!right_.has_cur) {
      if (anti) {
        out->Append(left_.cur, keep_pos ? left_.cur_pos : RowPosition());
      } else if (left_outer) {
        out->Append(left_.cur + NullRow(right_width_), RowPosition());
      }
      RETURN_IF_FAIL(AdvanceCursor(ctx, &left_));
      continue;
    }

    if (KeyCannotMatch(left_.cur, left_cols_)) {
      if (anti) {
        out->Append(left_.cur, left_.cur_pos);
      } else if (left_outer) {
        out->Append(left_.cur + NullRow(right_width_), RowPosition());
      }
      RETURN_IF_FAIL(AdvanceCursor(ctx, &left_));
      continue;
    }
    if (KeyCannotMatch(right_.cur, right_cols_)) {
      if (right_outer) {
        out->Append(NullRow(left_width_) + right_.cur, RowPosition());
      }
      RETURN_IF_FAIL(AdvanceCursor(ctx, &right_));
      continue;
    }

    const int cmp = CompareKeys(left_.cur, right_.cur);
    if (cmp < 0) {
      if (anti) {
        out->Append(left_.cur, left_.cur_pos);
      } else if (left_outer) {
        out->Append(left_.cur + NullRow(right_width_), RowPosition());
      }
      RETURN_IF_FAIL(AdvanceCursor(ctx, &left_));
      continue;
    }
    if (cmp > 0) {
      if (right_outer) {
        out->Append(NullRow(left_width_) + right_.cur, RowPosition());
      }
      RETURN_IF_FAIL(AdvanceCursor(ctx, &right_));
      continue;
    }

    // Equal keys: start an equal-key run (`right_run_store_` bounded to B_op).
    active_left_row_ = std::move(left_.cur);
    active_left_pos_ = left_.cur_pos;
    RETURN_IF_FAIL(AdvanceCursor(ctx, &left_));

    if ((semi || anti) && !residual_) {
      // Skip materializing duplicate right rows: consume matching right run.
      while (right_.has_cur && !KeyCannotMatch(right_.cur, right_cols_) &&
             CompareKeys(active_left_row_, right_.cur) == 0) {
        RETURN_IF_FAIL(AdvanceCursor(ctx, &right_));
      }
      in_run_ = true;
      if (semi) {
        out->Append(active_left_row_, active_left_pos_);
      }
      continue;
    }

    SpillableStore::Options sopts;
    sopts.spill_store = &ctx->spill_store;
    sopts.memory_budget_bytes = budget_bytes_;
    sopts.grant = &ctx->grant;
    sopts.register_consumer_guard = false;
    sopts.force_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
    right_run_store_ = std::make_unique<SpillableStore>(sopts);
    ReleaseBitsetBudget(&right_matched_bits_, &right_bits_charged_bytes_,
                        &grant_cache_);

    size_t run_iter = 0;
    while (right_.has_cur && !KeyCannotMatch(right_.cur, right_cols_) &&
           CompareKeys(active_left_row_, right_.cur) == 0) {
      if ((run_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(CheckPipelineCancel(ctx));
      }
      RETURN_IF_FAIL(right_run_store_->AppendRow(right_.cur, right_.cur_pos));
      RETURN_IF_FAIL(AdvanceCursor(ctx, &right_));
    }
    RETURN_IF_FAIL(right_run_store_->Seal());

    if (right_outer) {
      RETURN_IF_FAIL(ReserveAndAllocBitset(
          right_run_store_->RowCount(), &right_matched_bits_,
          &right_bits_charged_bytes_, &grant_cache_,
          "merge join bitmap exceeds operator grant"));
    }

    in_run_ = true;
    active_left_matched_ = false;
    RETURN_IF_FAIL(right_run_store_->ResetCursor());
    active_right_chunk_.Reset();
    active_right_idx_ = 0;
    active_right_global_idx_ = 0;
    scan_right_active_ = true;
  }

  return !out->Empty();
}

void OocMergeJoinSource::DumpExplain(std::ostream& out, int indent) const {
  const std::string pad(static_cast<size_t>(std::max(0, indent)), ' ');
  out << pad << "MergeJoin (sorted keys)\n";
  DumpStreamChain(out, indent + 2, /*is_dump=*/true, left_.stream.source,
                  left_.stream.operators);
  DumpStreamChain(out, indent + 2, /*is_dump=*/true, right_.stream.source,
                  right_.stream.operators);
}

// --- 2. OocAppendableChunkStore & OocBandJoinSource ---

struct OocAppendableChunkStore {
  struct Options {
    SpillStore* spill_store{nullptr};
    size_t memory_budget_bytes{16ULL << 20};
    QueryMemoryGrant* grant{nullptr};
    bool register_consumer_guard{true};
    size_t io_buffer_bytes{SpillStore::kBlockSize};
    bool force_spill{false};
  };

  struct ChunkMeta {
    uint64_t start_row{0};
    size_t row_count{0};
    bool has_non_null{false};
    int64_t min_key{0};
    int64_t max_key{0};
  };

  struct SegmentMeta {
    SpillSegmentId segment_id{kInvalidSpillSegmentId};
    uint64_t start_row{0};
    uint64_t row_count{0};
    bool has_non_null{false};
    int64_t min_key{0};
    int64_t max_key{0};
  };

  enum class BandDecision : uint8_t {
    kMatch = 0,
    kSkip = 1,
    kStopAll = 2,
  };

  explicit OocAppendableChunkStore(Options options)
      : options_(options),
        spill_store_alive_(options_.spill_store != nullptr
                               ? options_.spill_store->LifetimeToken()
                               : SpillStore::LifetimeTokenHandle{}) {
    if (options_.grant != nullptr) {
      if (options_.register_consumer_guard) {
        consumer_guard_.emplace(options_.grant);
      }
      const size_t refill =
          options_.memory_budget_bytes > 0
              ? std::min<size_t>(
                    QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes,
                    std::max<size_t>(65536, options_.memory_budget_bytes / 4))
              : QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes;
      grant_cache_.emplace(options_.grant, refill);
    }
  }

  ~OocAppendableChunkStore() { Reset(); }

  OocAppendableChunkStore(const OocAppendableChunkStore&) = delete;
  OocAppendableChunkStore& operator=(const OocAppendableChunkStore&) = delete;
  OocAppendableChunkStore(OocAppendableChunkStore&&) = delete;
  OocAppendableChunkStore& operator=(OocAppendableChunkStore&&) = delete;

  [[nodiscard]] size_t EffectiveBudgetBytes() const noexcept {
    size_t b = options_.memory_budget_bytes;
    if (options_.grant != nullptr) {
      const size_t grant_op = options_.grant->OperatorBudgetBytes();
      if (b == 0 || grant_op < b) {
        b = grant_op;
      }
    }
    return b;
  }

  [[nodiscard]] size_t EffectiveIoBufferBytes() const noexcept {
    const size_t budget = EffectiveBudgetBytes();
    if (budget > 0) {
      return std::min(options_.io_buffer_bytes,
                      std::max<size_t>(4096, budget / 4));
    }
    return options_.io_buffer_bytes;
  }

  [[nodiscard]] size_t StagingFlushBytes() const noexcept {
    const size_t budget = EffectiveBudgetBytes();
    if (budget == 0) {
      return 256ULL << 10;
    }
    return std::max<size_t>(4096, std::min<size_t>(budget / 4, 256ULL << 10));
  }

  [[nodiscard]] bool Spilled() const noexcept { return spilled_; }
  [[nodiscard]] bool WillSpillOnAppend() const noexcept {
    return spilled_ || options_.force_spill ||
           ProcessMemoryBudget::Global().AlwaysSpillEnabled() ||
           (options_.grant != nullptr && options_.grant->SpillRequested() &&
            options_.spill_store != nullptr);
  }
  [[nodiscard]] bool Empty() const noexcept {
    return total_rows_ == 0 && staging_chunk_.Empty();
  }
  [[nodiscard]] uint64_t RowCount() const noexcept {
    return total_rows_ + staging_chunk_.Size();
  }

  static BandDecision EvaluateBand(bool has_non_null, int64_t min_key,
                                   int64_t max_key, BinaryOperation op,
                                   int64_t lv) noexcept {
    if (!has_non_null) {
      return BandDecision::kSkip;
    }
    switch (op) {
      case BinaryOperation::kLessThan:
        return max_key <= lv ? BandDecision::kSkip : BandDecision::kMatch;
      case BinaryOperation::kLessThanEquals:
        return max_key < lv ? BandDecision::kSkip : BandDecision::kMatch;
      case BinaryOperation::kGreaterThan:
        return min_key >= lv ? BandDecision::kStopAll : BandDecision::kMatch;
      case BinaryOperation::kGreaterThanEquals:
        return min_key > lv ? BandDecision::kStopAll : BandDecision::kMatch;
      default:
        return BandDecision::kStopAll;
    }
  }

  void TrimCodecScratch() {
    const size_t threshold =
        std::max<size_t>(64ULL << 10, StagingFlushBytes() * 4);
    if (scratch_codec_.capacity() > threshold) {
      std::string empty;
      scratch_codec_.swap(empty);
    }
  }

  [[nodiscard]] Status TransitionToSpill() {
    if (spilled_) {
      return Status::kSuccess;
    }
    if (options_.spill_store == nullptr) {
      return StatusError(StatusCode::kMemoryLimitExceeded,
                         "OocAppendableChunkStore exceeded memory budget with "
                         "no SpillStore configured");
    }
    auto writer = std::make_unique<SpillSegmentWriter>(
        options_.spill_store, EffectiveIoBufferBytes());
    Status opened = writer->EnsureOpen();
    if (opened != Status::kSuccess) {
      writer->Abort();
      return opened;
    }
    uint64_t w_start = 0;
    uint64_t w_rows = 0;
    bool w_has_nn = false;
    int64_t w_min = 0;
    int64_t w_max = 0;
    if (!mem_meta_.empty()) {
      w_start = mem_meta_.front().start_row;
    } else {
      w_start = total_rows_;
    }
    for (size_t i = 0; i < mem_chunks_.size(); ++i) {
      const Status st = WriteDataChunk(writer.get(), mem_chunks_[i],
                                       &scratch_codec_, StagingFlushBytes());
      TrimCodecScratch();
      if (st != Status::kSuccess) {
        writer->Abort();
        return st;
      }
      w_rows += mem_meta_[i].row_count;
      if (mem_meta_[i].has_non_null) {
        if (!w_has_nn) {
          w_min = mem_meta_[i].min_key;
          w_max = mem_meta_[i].max_key;
          w_has_nn = true;
        } else {
          w_min = std::min(w_min, mem_meta_[i].min_key);
          w_max = std::max(w_max, mem_meta_[i].max_key);
        }
      }
    }
    Status flush = writer->Flush();
    if (flush != Status::kSuccess) {
      writer->Abort();
      return flush;
    }
    writer_ = std::move(writer);
    writer_start_row_ = w_start;
    writer_row_count_ = w_rows;
    writer_has_non_null_ = w_has_nn;
    writer_min_key_ = w_min;
    writer_max_key_ = w_max;
    std::vector<DataChunk>().swap(mem_chunks_);
    std::vector<ChunkMeta>().swap(mem_meta_);
    if (grant_cache_.has_value()) {
      if (staging_reserved_bytes_ == 0) {
        grant_cache_->ReleaseAll();
      } else {
        grant_cache_->Release(mem_bytes_);
      }
    }
    mem_bytes_ = 0;
    spilled_ = true;
    return Status::kSuccess;
  }

  [[nodiscard]] Status WriteChunkToWriter(const DataChunk& chunk,
                                          bool has_non_null, int64_t min_key,
                                          int64_t max_key) {
    if (options_.spill_store == nullptr) {
      return StatusError(StatusCode::kMemoryLimitExceeded,
                         "OocAppendableChunkStore missing SpillStore");
    }
    bool created_writer = false;
    if (writer_ == nullptr) {
      writer_ = std::make_unique<SpillSegmentWriter>(options_.spill_store,
                                                     EffectiveIoBufferBytes());
      Status opened = writer_->EnsureOpen();
      if (opened != Status::kSuccess) {
        writer_->Abort();
        writer_.reset();
        return opened;
      }
      writer_start_row_ = total_rows_;
      writer_row_count_ = 0;
      writer_has_non_null_ = false;
      writer_min_key_ = 0;
      writer_max_key_ = 0;
      created_writer = true;
    }
    Status st = WriteDataChunk(writer_.get(), chunk, &scratch_codec_,
                               StagingFlushBytes());
    TrimCodecScratch();
    if (st != Status::kSuccess) {
      writer_->Abort();
      writer_.reset();
      if (created_writer && segments_.empty()) {
        spilled_ = false;
      }
      return st;
    }
    writer_row_count_ += chunk.Size();
    if (has_non_null) {
      if (!writer_has_non_null_) {
        writer_min_key_ = min_key;
        writer_max_key_ = max_key;
        writer_has_non_null_ = true;
      } else {
        writer_min_key_ = std::min(writer_min_key_, min_key);
        writer_max_key_ = std::max(writer_max_key_, max_key);
      }
    }
    return Status::kSuccess;
  }

  [[nodiscard]] Status FlushStaging() {
    if (staging_chunk_.Empty()) {
      if (staging_reserved_bytes_ > 0 && grant_cache_.has_value()) {
        grant_cache_->Release(staging_reserved_bytes_);
        staging_reserved_bytes_ = 0;
      }
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(AppendReadyChunk(
        std::move(staging_chunk_), staging_reserved_bytes_,
        staging_has_non_null_, staging_min_key_, staging_max_key_));
    staging_chunk_.Reset();
    staging_bytes_ = 0;
    staging_reserved_bytes_ = 0;
    staging_has_non_null_ = false;
    staging_min_key_ = 0;
    staging_max_key_ = 0;
    return Status::kSuccess;
  }

  template <typename ChunkRef>
  [[nodiscard]] Status AppendReadyChunk(ChunkRef&& chunk, size_t reserved,
                                        bool has_non_null, int64_t min_key,
                                        int64_t max_key) {
    const size_t chunk_rows = chunk.Size();
    if (spilled_) {
      RETURN_IF_FAIL(WriteChunkToWriter(chunk, has_non_null, min_key, max_key));
      if (grant_cache_ && reserved > 0) {
        grant_cache_->Release(reserved);
      }
      total_rows_ += chunk_rows;
      return Status::kSuccess;
    }

    const size_t chunk_bytes = EstimateChunkMemoryBytes(chunk);
    const size_t budget = EffectiveBudgetBytes();
    const bool arbiter_spill = options_.grant != nullptr &&
                               options_.grant->SpillRequested() &&
                               options_.spill_store != nullptr;
    bool need_spill = options_.force_spill ||
                      ProcessMemoryBudget::Global().AlwaysSpillEnabled() ||
                      arbiter_spill;
    const size_t resident_limit =
        budget == 0 ? std::numeric_limits<size_t>::max() : budget;
    if (!need_spill &&
        chunk_bytes > resident_limit - std::min(mem_bytes_, resident_limit)) {
      need_spill = true;
    }
    const size_t extra = chunk_bytes - std::min(reserved, chunk_bytes);
    size_t extra_reserved = 0;
    if (!need_spill && grant_cache_.has_value()) {
      if (!grant_cache_->Reserve(extra)) {
        need_spill = true;
      } else {
        extra_reserved = extra;
      }
    }

    if (need_spill) {
      Status trans = TransitionToSpill();
      if (trans != Status::kSuccess) {
        if (grant_cache_ && extra_reserved > 0) {
          grant_cache_->Release(extra_reserved);
        }
        return trans;
      }
      Status wr = WriteChunkToWriter(chunk, has_non_null, min_key, max_key);
      if (wr != Status::kSuccess) {
        if (grant_cache_ && extra_reserved > 0) {
          grant_cache_->Release(extra_reserved);
        }
        return wr;
      }
      if (grant_cache_) {
        grant_cache_->Release(reserved + extra_reserved);
        grant_cache_->FlushUnusedCache();
      }
      if (arbiter_spill) {
        (void)options_.grant->ReleaseUnusedGrantForReclaim();
      }
      total_rows_ += chunk_rows;
      return Status::kSuccess;
    }

    RETURN_IF_FAIL(RunAllocSafeWithRollback(
        [&]() {
          mem_meta_.push_back(ChunkMeta{.start_row = total_rows_,
                                        .row_count = chunk_rows,
                                        .has_non_null = has_non_null,
                                        .min_key = min_key,
                                        .max_key = max_key});
          mem_chunks_.push_back(std::forward<ChunkRef>(chunk));
          return Status::kSuccess;
        },
        [&]() {
          if (mem_meta_.size() > mem_chunks_.size()) {
            mem_meta_.pop_back();
          }
          if (grant_cache_ && extra_reserved > 0) {
            grant_cache_->Release(extra_reserved);
          }
        },
        "appendable chunk store buffer allocation failed"));
    if (grant_cache_ && reserved > chunk_bytes) {
      grant_cache_->Release(reserved - chunk_bytes);
    }
    mem_bytes_ += chunk_bytes;
    total_rows_ += chunk_rows;
    return Status::kSuccess;
  }

  [[nodiscard]] Status AppendChunk(const DataChunk& chunk,
                                   bool has_non_null = false,
                                   int64_t min_key = 0, int64_t max_key = 0) {
    if (chunk.Empty()) {
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(FlushStaging());
    return AppendReadyChunk(chunk, 0, has_non_null, min_key, max_key);
  }

  [[nodiscard]] Status AppendChunk(DataChunk&& chunk, bool has_non_null = false,
                                   int64_t min_key = 0, int64_t max_key = 0) {
    if (chunk.Empty()) {
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(FlushStaging());
    return AppendReadyChunk(std::move(chunk), 0, has_non_null, min_key,
                            max_key);
  }

  [[nodiscard]] Status AppendRow(const Row& row, RowPosition pos,
                                 std::optional<int64_t> key = std::nullopt) {
    return RunAllocSafe(
        [&]() -> Status {
          const size_t row_bytes =
              EstimateRowMemoryBytes(row) + sizeof(RowPosition);
          size_t reserved_for_row = 0;
          if (grant_cache_.has_value()) {
            if (!grant_cache_->Reserve(row_bytes)) {
              if (!staging_chunk_.Empty()) {
                RETURN_IF_FAIL(FlushStaging());
              }
              if (!grant_cache_.has_value() ||
                  !grant_cache_->Reserve(row_bytes)) {
                if (!spilled_) {
                  RETURN_IF_FAIL(TransitionToSpill());
                }
                DataChunk single;
                single.Append(row, pos);
                RETURN_IF_FAIL(WriteChunkToWriter(
                    single, key.has_value(), key.value_or(0), key.value_or(0)));
                ++total_rows_;
                return Status::kSuccess;
              }
            }
            reserved_for_row = row_bytes;
          }
          staging_chunk_.Append(row, pos);
          staging_reserved_bytes_ += reserved_for_row;
          staging_bytes_ += row_bytes;
          if (key.has_value()) {
            if (!staging_has_non_null_) {
              staging_min_key_ = *key;
              staging_max_key_ = *key;
              staging_has_non_null_ = true;
            } else {
              staging_min_key_ = std::min(staging_min_key_, *key);
              staging_max_key_ = std::max(staging_max_key_, *key);
            }
          }
          const size_t budget = EffectiveBudgetBytes();
          const size_t cap = StagingFlushBytes();
          if (staging_chunk_.Size() >= kDefaultVectorSize ||
              staging_bytes_ >= cap ||
              (!spilled_ && budget > 0 &&
               staging_bytes_ >= budget - std::min(mem_bytes_, budget))) {
            RETURN_IF_FAIL(FlushStaging());
          }
          return Status::kSuccess;
        },
        "appendable chunk store row allocation failed",
        StatusCode::kMemoryLimitExceeded,
        "appendable chunk store row too large");
  }

  [[nodiscard]] Status SealActiveWriter() {
    RETURN_IF_FAIL(FlushStaging());
    if (writer_ != nullptr) {
      if (writer_row_count_ == 0) {
        writer_->Abort();
        writer_.reset();
      } else {
        StatusOr<SpillSegmentId> id_or = writer_->Finish(true);
        if (!id_or.HasValue()) {
          writer_->Abort();
          writer_.reset();
          return id_or.GetStatus();
        }
        segments_.push_back(SegmentMeta{.segment_id = id_or.Value(),
                                        .start_row = writer_start_row_,
                                        .row_count = writer_row_count_,
                                        .has_non_null = writer_has_non_null_,
                                        .min_key = writer_min_key_,
                                        .max_key = writer_max_key_});
        writer_.reset();
        writer_row_count_ = 0;
        writer_has_non_null_ = false;
        std::string().swap(scratch_codec_);
      }
    }
    if (grant_cache_.has_value()) {
      grant_cache_->FlushUnusedCache();
    }
    return Status::kSuccess;
  }

  [[nodiscard]] Status ResetCursor() {
    RETURN_IF_FAIL(SealActiveWriter());
    reader_.reset();
    read_seg_idx_ = 0;
    read_mem_idx_ = 0;
    read_gidx_ = 0;
    return Status::kSuccess;
  }

  [[nodiscard]] StatusOr<bool> NextChunk(
      DataChunk* out, uint64_t* chunk_start_row_out = nullptr) {
    return RunAllocSafe(
        [&]() -> StatusOr<bool> {
          while (read_seg_idx_ < segments_.size()) {
            if (reader_ == nullptr) {
              if (options_.spill_store == nullptr ||
                  spill_store_alive_.expired()) {
                return StatusError(
                    StatusCode::kInvalidArgument,
                    "SpillStore is no longer alive; cannot read spilled cache");
              }
              auto next_reader = std::make_unique<SpillSegmentReader>(
                  options_.spill_store, segments_[read_seg_idx_].segment_id,
                  EffectiveIoBufferBytes());
              RETURN_IF_FAIL(next_reader->Open());
              reader_ = std::move(next_reader);
              read_gidx_ = segments_[read_seg_idx_].start_row;
            }
            StatusOr<bool> got =
                ReadDataChunk(reader_.get(), out, &scratch_codec_);
            TrimCodecScratch();
            if (!got.HasValue()) {
              reader_.reset();
              return got.GetStatus();
            }
            if (got.Value()) {
              if (chunk_start_row_out != nullptr) {
                *chunk_start_row_out = read_gidx_;
              }
              read_gidx_ += out->Size();
              return true;
            }
            reader_.reset();
            ++read_seg_idx_;
          }
          if (read_mem_idx_ < mem_chunks_.size()) {
            *out = mem_chunks_[read_mem_idx_];
            if (chunk_start_row_out != nullptr) {
              *chunk_start_row_out = mem_meta_[read_mem_idx_].start_row;
            }
            read_gidx_ = mem_meta_[read_mem_idx_].start_row + out->Size();
            ++read_mem_idx_;
            return true;
          }
          out->Reset();
          return false;
        },
        "appendable chunk store read failed", StatusCode::kTooBigData);
  }

  [[nodiscard]] StatusOr<bool> NextChunkForBand(
      DataChunk* out, uint64_t* chunk_start_row_out, BinaryOperation comparison,
      int64_t left_key, bool* stopped_by_bound = nullptr) {
    return RunAllocSafe(
        [&]() -> StatusOr<bool> {
          if (stopped_by_bound != nullptr) {
            *stopped_by_bound = false;
          }
          while (read_seg_idx_ < segments_.size()) {
            const SegmentMeta& seg = segments_[read_seg_idx_];
            if (reader_ == nullptr) {
              const BandDecision dec =
                  EvaluateBand(seg.has_non_null, seg.min_key, seg.max_key,
                               comparison, left_key);
              if (dec == BandDecision::kSkip) {
                ++read_seg_idx_;
                continue;
              }
              if (dec == BandDecision::kStopAll) {
                read_seg_idx_ = segments_.size();
                read_mem_idx_ = mem_chunks_.size();
                if (stopped_by_bound != nullptr) {
                  *stopped_by_bound = true;
                }
                out->Reset();
                return false;
              }
              if (options_.spill_store == nullptr ||
                  spill_store_alive_.expired()) {
                return StatusError(
                    StatusCode::kInvalidArgument,
                    "SpillStore is no longer alive; cannot read spilled cache");
              }
              auto next_reader = std::make_unique<SpillSegmentReader>(
                  options_.spill_store, seg.segment_id,
                  EffectiveIoBufferBytes());
              RETURN_IF_FAIL(next_reader->Open());
              reader_ = std::move(next_reader);
              read_gidx_ = seg.start_row;
            }
            StatusOr<bool> got =
                ReadDataChunk(reader_.get(), out, &scratch_codec_);
            TrimCodecScratch();
            if (!got.HasValue()) {
              reader_.reset();
              return got.GetStatus();
            }
            if (got.Value()) {
              if (chunk_start_row_out != nullptr) {
                *chunk_start_row_out = read_gidx_;
              }
              read_gidx_ += out->Size();
              return true;
            }
            reader_.reset();
            ++read_seg_idx_;
          }
          while (read_mem_idx_ < mem_chunks_.size()) {
            const ChunkMeta& meta = mem_meta_[read_mem_idx_];
            const BandDecision dec =
                EvaluateBand(meta.has_non_null, meta.min_key, meta.max_key,
                             comparison, left_key);
            if (dec == BandDecision::kSkip) {
              ++read_mem_idx_;
              continue;
            }
            if (dec == BandDecision::kStopAll) {
              read_mem_idx_ = mem_chunks_.size();
              if (stopped_by_bound != nullptr) {
                *stopped_by_bound = true;
              }
              out->Reset();
              return false;
            }
            *out = mem_chunks_[read_mem_idx_];
            if (chunk_start_row_out != nullptr) {
              *chunk_start_row_out = meta.start_row;
            }
            read_gidx_ = meta.start_row + out->Size();
            ++read_mem_idx_;
            return true;
          }
          out->Reset();
          return false;
        },
        "appendable chunk store band read failed", StatusCode::kTooBigData);
  }

  [[nodiscard]] Status SeekToRow(uint64_t target_gidx, DataChunk* chunk_out,
                                 size_t* row_in_chunk_out,
                                 uint64_t* chunk_start_row_out) {
    RETURN_IF_FAIL(ResetCursor());
    while (read_seg_idx_ < segments_.size() &&
           segments_[read_seg_idx_].start_row +
                   segments_[read_seg_idx_].row_count <=
               target_gidx) {
      ++read_seg_idx_;
    }
    if (read_seg_idx_ >= segments_.size()) {
      while (read_mem_idx_ < mem_meta_.size() &&
             mem_meta_[read_mem_idx_].start_row +
                     mem_meta_[read_mem_idx_].row_count <=
                 target_gidx) {
        ++read_mem_idx_;
      }
    }
    while (true) {
      uint64_t start_row = 0;
      ASSIGN_OR_RETURN(bool, got, NextChunk(chunk_out, &start_row));
      if (!got) {
        *row_in_chunk_out = 0;
        if (chunk_start_row_out != nullptr) {
          *chunk_start_row_out = target_gidx;
        }
        return Status::kSuccess;
      }
      if (start_row + chunk_out->Size() > target_gidx) {
        *row_in_chunk_out = static_cast<size_t>(target_gidx - start_row);
        if (chunk_start_row_out != nullptr) {
          *chunk_start_row_out = start_row;
        }
        return Status::kSuccess;
      }
    }
  }

  void Reset() noexcept {
    reader_.reset();
    if (writer_ != nullptr) {
      writer_->Abort();
      writer_.reset();
    }
    for (const SegmentMeta& seg : segments_) {
      SpillStore::DropSegmentIfAlive(options_.spill_store, spill_store_alive_,
                                     seg.segment_id);
    }
    segments_.clear();
    std::vector<DataChunk>().swap(mem_chunks_);
    std::vector<ChunkMeta>().swap(mem_meta_);
    staging_chunk_.Reset();
    staging_bytes_ = 0;
    staging_reserved_bytes_ = 0;
    staging_has_non_null_ = false;
    staging_min_key_ = 0;
    staging_max_key_ = 0;
    mem_bytes_ = 0;
    total_rows_ = 0;
    spilled_ = false;
    writer_start_row_ = 0;
    writer_row_count_ = 0;
    writer_has_non_null_ = false;
    writer_min_key_ = 0;
    writer_max_key_ = 0;
    read_seg_idx_ = 0;
    read_mem_idx_ = 0;
    read_gidx_ = 0;
    std::string().swap(scratch_codec_);
    if (grant_cache_.has_value()) {
      grant_cache_->ReleaseAll();
    }
  }

  Options options_;
  SpillStore::LifetimeTokenHandle spill_store_alive_;
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> consumer_guard_;
  std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache_;

  std::vector<DataChunk> mem_chunks_;
  std::vector<ChunkMeta> mem_meta_;
  DataChunk staging_chunk_;
  size_t staging_bytes_{0};
  size_t staging_reserved_bytes_{0};
  bool staging_has_non_null_{false};
  int64_t staging_min_key_{0};
  int64_t staging_max_key_{0};
  size_t mem_bytes_{0};
  uint64_t total_rows_{0};
  bool spilled_{false};

  std::unique_ptr<SpillSegmentWriter> writer_;
  uint64_t writer_start_row_{0};
  uint64_t writer_row_count_{0};
  bool writer_has_non_null_{false};
  int64_t writer_min_key_{0};
  int64_t writer_max_key_{0};
  std::vector<SegmentMeta> segments_;
  std::string scratch_codec_;

  std::unique_ptr<SpillSegmentReader> reader_;
  size_t read_seg_idx_{0};
  size_t read_mem_idx_{0};
  uint64_t read_gidx_{0};
};

OocBandJoinSource::OocBandJoinSource(
    OocSetOpInputStream left, OocSetOpInputStream right, slot_t left_col,
    slot_t right_col, BinaryOperation comparison, Expression predicate,
    Schema residual_schema, JoinKind kind, size_t left_width,
    size_t right_width, Schema output_schema)
    : left_(std::move(left)),
      right_(std::move(right)),
      left_col_(left_col),
      right_col_(right_col),
      comparison_(comparison),
      predicate_(std::move(predicate)),
      predicate_conjuncts_(SplitConjuncts(predicate_)),
      residual_schema_(std::move(residual_schema)),
      kind_(kind),
      left_width_(left_width),
      right_width_(right_width),
      output_schema_(std::move(output_schema)),
      lazy_right_((comparison_ == BinaryOperation::kGreaterThan ||
                   comparison_ == BinaryOperation::kGreaterThanEquals) &&
                  kind_ != JoinKind::kRightOuter &&
                  kind_ != JoinKind::kFullOuter) {}

OocBandJoinSource::~OocBandJoinSource() {
  right_cache_.reset();
  right_matched_bits_.clear();
  if (grant_cache_.has_value()) {
    grant_cache_->ReleaseAll();
    grant_cache_.reset();
  }
  consumer_guard_.reset();
}

StatusOr<std::optional<int64_t>> OocBandJoinSource::ReadKey(const Row& r,
                                                            slot_t col) const {
  if (col >= r.Count()) {
    return StatusError(StatusCode::kCorrupt,
                       "BandJoin key column is outside the row");
  }
  const Value& v = r[col];
  if (v.IsNull()) {
    return std::optional<int64_t>{};
  }
  if ((v.type != ValueType::kInt64 && v.type != ValueType::kDate) ||
      v.IsUnsigned()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "BandJoin supports only signed INT64 and DATE keys");
  }
  if (key_type_.has_value() && *key_type_ != v.type) {
    return StatusError(StatusCode::kInvalidArgument,
                       "BandJoin key columns must have the same type");
  }
  return v.value.int_value;
}

StatusOr<bool> OocBandJoinSource::PairPasses(const Row& l, const Row& r) const {
  if (!predicate_) {
    return true;
  }
  const Row combined = l + r;
  if (kind_ == JoinKind::kInner) {
    return relational_detail::EvaluateConjunctsTolerant(
        predicate_conjuncts_, [&](const Expression& conjunct) {
          return conjunct->TryEvaluate(combined, residual_schema_);
        });
  }
  ASSIGN_OR_RETURN(Value, res,
                   predicate_->TryEvaluate(combined, residual_schema_));
  return !res.IsNull() && res.Truthy();
}

Status OocBandJoinSource::EnsureRightOpened(PipelineContext* ctx) {
  if (right_opened_) {
    return Status::kSuccess;
  }
  if (right_.source != nullptr) {
    RETURN_IF_FAIL(right_.source->Open(ctx));
  }
  for (const auto& op : right_.operators) {
    RETURN_IF_FAIL(op->Open(ctx));
  }
  right_opened_ = true;
  return Status::kSuccess;
}

Status OocBandJoinSource::Open(PipelineContext* ctx) {
  budget_bytes_ =
      std::max<size_t>(kMinJoinMemBudget, ctx->OperatorBudgetBytes());
  if (grant_cache_.has_value()) {
    grant_cache_->ReleaseAll();
  }
  right_bits_charged_bytes_ = 0;
  consumer_guard_.emplace(&ctx->grant);
  const size_t refill =
      std::min<size_t>(QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes,
                       std::max<size_t>(65536, budget_bytes_ / 4));
  grant_cache_.emplace(&ctx->grant, refill);

  OocAppendableChunkStore::Options sopts;
  sopts.spill_store = &ctx->spill_store;
  sopts.memory_budget_bytes = budget_bytes_ / 2;
  sopts.grant = &ctx->grant;
  sopts.register_consumer_guard = false;
  sopts.force_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
  right_cache_ = std::make_unique<OocAppendableChunkStore>(sopts);

  ReleaseBitsetBudget(&right_matched_bits_, &right_bits_charged_bytes_,
                      &grant_cache_);
  have_prev_left_key_ = false;
  prev_left_key_ = 0;
  have_prev_right_key_ = false;
  prev_right_key_ = 0;
  left_eof_ = false;
  in_left_chunk_.Reset();
  in_left_idx_ = 0;
  has_cur_left_ = false;
  cur_left_row_ = Row();
  cur_left_pos_ = RowPosition();
  cur_left_key_.reset();
  cur_left_matched_ = false;
  cur_left_matches_ = 0;
  right_opened_ = false;
  right_stream_eof_ = false;
  right_lookahead_chunk_.Reset();
  right_lookahead_idx_ = 0;
  right_lookahead_validated_idx_ = 0;
  right_phase_ = RightScanPhase::kIdle;
  cur_right_chunk_.Reset();
  cur_right_idx_ = 0;
  cur_right_chunk_start_gidx_ = 0;
  cur_right_global_idx_ = 0;
  right_cursor_needs_reseek_ = false;
  flushing_right_outer_ = false;
  right_outer_done_ = false;
  right_outer_global_idx_ = 0;
  // A source can be reopened (e.g. a prepared statement rerun) with a
  // different key type. Drop the type latched by the previous run so it is
  // inferred again from this run's rows instead of rejecting them all.
  key_type_.reset();

  if (!lazy_right_) {
    RETURN_IF_FAIL(EnsureRightOpened(ctx));
    while (!right_stream_eof_) {
      DataChunk chunk;
      ASSIGN_OR_RETURN(
          bool, got,
          PullStreamChunk(ctx, right_.source.get(), right_.operators, &chunk,
                          kDefaultVectorSize, &right_stream_eof_));
      if (!got || chunk.Empty()) {
        break;
      }
      bool has_nn = false;
      int64_t chunk_min = 0;
      int64_t chunk_max = 0;
      for (size_t i = 0; i < chunk.Size(); ++i) {
        const Row r = chunk.RowAt(i);
        ASSIGN_OR_RETURN(std::optional<int64_t>, k, ReadKey(r, right_col_));
        if (k.has_value()) {
          if (!key_type_.has_value()) {
            key_type_ = r[right_col_].type;
          }
          if (have_prev_right_key_ && *k < prev_right_key_) {
            return StatusError(StatusCode::kInvalidArgument,
                               "BandJoin right input is not ordered");
          }
          prev_right_key_ = *k;
          have_prev_right_key_ = true;
          if (!has_nn) {
            chunk_min = *k;
            chunk_max = *k;
            has_nn = true;
          } else {
            chunk_min = std::min(chunk_min, *k);
            chunk_max = std::max(chunk_max, *k);
          }
        }
      }
      RETURN_IF_FAIL(right_cache_->AppendChunk(std::move(chunk), has_nn,
                                               chunk_min, chunk_max));
    }
    RETURN_IF_FAIL(right_cache_->SealActiveWriter());

    if (kind_ == JoinKind::kRightOuter || kind_ == JoinKind::kFullOuter) {
      RETURN_IF_FAIL(
          ReserveAndAllocBitset(right_cache_->RowCount(), &right_matched_bits_,
                                &right_bits_charged_bytes_, &grant_cache_,
                                "BandJoin bitmap allocation exceeds grant"));
    }
  }

  if (left_.source != nullptr) {
    RETURN_IF_FAIL(left_.source->Open(ctx));
  }
  for (const auto& op : left_.operators) {
    RETURN_IF_FAIL(op->Open(ctx));
  }
  return Status::kSuccess;
}

Status OocBandJoinSource::PullNextLeftRow(PipelineContext* ctx) {
  while (in_left_idx_ >= in_left_chunk_.Size()) {
    in_left_chunk_.Reset();
    in_left_idx_ = 0;
    if (left_eof_) {
      has_cur_left_ = false;
      return Status::kSuccess;
    }
    ASSIGN_OR_RETURN(
        bool, got,
        PullStreamChunk(ctx, left_.source.get(), left_.operators,
                        &in_left_chunk_, kDefaultVectorSize, &left_eof_));
    if (!got || in_left_chunk_.Empty()) {
      left_eof_ = true;
      has_cur_left_ = false;
      return Status::kSuccess;
    }
  }
  Row r = in_left_chunk_.RowAt(in_left_idx_);
  const RowPosition pos = in_left_chunk_.PositionAt(in_left_idx_);
  ASSIGN_OR_RETURN(std::optional<int64_t>, k, ReadKey(r, left_col_));
  if (k.has_value()) {
    if (!key_type_.has_value()) {
      key_type_ = r[left_col_].type;
    }
    if (have_prev_left_key_ && *k < prev_left_key_) {
      return StatusError(StatusCode::kInvalidArgument,
                         "BandJoin left input is not ordered");
    }
    prev_left_key_ = *k;
    have_prev_left_key_ = true;
  }
  ++in_left_idx_;
  cur_left_row_ = std::move(r);
  cur_left_pos_ = pos;
  cur_left_key_ = k;
  cur_left_matched_ = false;
  cur_left_matches_ = 0;
  has_cur_left_ = true;
  return Status::kSuccess;
}

void OocBandJoinSource::EmitUnmatchedLeftRow(DataChunk* out) const {
  if (cur_left_matched_) {
    return;
  }
  if (kind_ == JoinKind::kAnti) {
    out->Append(cur_left_row_, cur_left_pos_);
  } else if (kind_ == JoinKind::kLeftOuter || kind_ == JoinKind::kFullOuter ||
             kind_ == JoinKind::kSingle) {
    out->Append(cur_left_row_ + NullRow(right_width_), cur_left_pos_);
  } else if (kind_ == JoinKind::kMark) {
    out->Append(cur_left_row_ + Row({Value(int64_t{0})}), cur_left_pos_);
  }
}

StatusOr<bool> OocBandJoinSource::NextBatch(PipelineContext* ctx,
                                            DataChunk* out, size_t max_rows) {
  const bool right_outer =
      kind_ == JoinKind::kRightOuter || kind_ == JoinKind::kFullOuter;
  const bool semi = kind_ == JoinKind::kSemi;
  const bool anti = kind_ == JoinKind::kAnti;
  const bool mark = kind_ == JoinKind::kMark;

  out->Reset(output_schema_, max_rows);

  while (out->Size() < max_rows) {
    // 1. Flush unmatched right rows for kRightOuter / kFullOuter.
    if (flushing_right_outer_) {
      if (right_cursor_needs_reseek_) {
        if (!out->Empty()) {
          return true;
        }
        RETURN_IF_FAIL(right_cache_->SeekToRow(
            right_outer_global_idx_, &cur_right_chunk_, &cur_right_idx_,
            &cur_right_chunk_start_gidx_));
        right_cursor_needs_reseek_ = false;
      }
      while (out->Size() < max_rows) {
        if (cur_right_idx_ >= cur_right_chunk_.Size()) {
          if (!out->Empty() && right_cache_->Spilled()) {
            return true;
          }
          cur_right_chunk_.Reset();
          cur_right_idx_ = 0;
          StatusOr<bool> got = right_cache_->NextChunk(
              &cur_right_chunk_, &cur_right_chunk_start_gidx_);
          if (!got.HasValue()) {
            right_cursor_needs_reseek_ = true;
            return got.GetStatus();
          }
          if (!got.Value()) {
            flushing_right_outer_ = false;
            right_outer_done_ = true;
            break;
          }
        }
        const Row rr = cur_right_chunk_.RowAt(cur_right_idx_);
        const RowPosition rpos = cur_right_chunk_.PositionAt(cur_right_idx_);
        ++cur_right_idx_;
        if (!GetBit(right_matched_bits_, right_outer_global_idx_++)) {
          out->Append(NullRow(left_width_) + rr, rpos);
        }
      }
      if (!flushing_right_outer_) {
        break;
      }
      continue;
    }

    // 2. Pull the next left row if none is active.
    if (!has_cur_left_) {
      RETURN_IF_FAIL(PullNextLeftRow(ctx));
      if (!has_cur_left_) {
        if (right_outer && !right_outer_done_ && !right_cache_->Empty()) {
          if (!out->Empty() && right_cache_->Spilled()) {
            return true;
          }
          Status rst = right_cache_->ResetCursor();
          if (rst != Status::kSuccess) {
            return rst;
          }
          cur_right_chunk_.Reset();
          cur_right_idx_ = 0;
          cur_right_chunk_start_gidx_ = 0;
          right_outer_global_idx_ = 0;
          right_cursor_needs_reseek_ = false;
          flushing_right_outer_ = true;
          continue;
        }
        break;
      }
      // NULL left key cannot satisfy any ordered band comparison.
      if (!cur_left_key_.has_value()) {
        EmitUnmatchedLeftRow(out);
        has_cur_left_ = false;
        continue;
      }
    }

    if (right_phase_ == RightScanPhase::kIdle) {
      // Decide whether to replay right_cache_, pull lazily, or finish.
      if (!right_cache_->Empty()) {
        if (!out->Empty() && right_cache_->WillSpillOnAppend()) {
          return true;
        }
        Status rst = right_cache_->ResetCursor();
        if (rst != Status::kSuccess) {
          return rst;
        }
        cur_right_chunk_.Reset();
        cur_right_idx_ = 0;
        cur_right_chunk_start_gidx_ = 0;
        cur_right_global_idx_ = 0;
        right_cursor_needs_reseek_ = false;
        right_phase_ = RightScanPhase::kReplayCache;
      } else if (lazy_right_ && !right_stream_eof_) {
        right_phase_ = RightScanPhase::kPullLazyRight;
      } else {
        EmitUnmatchedLeftRow(out);
        has_cur_left_ = false;
        continue;
      }
    }

    const int64_t lv = *cur_left_key_;

    // 3. Phase A: Replay cached right chunks with chunk-level key-range
    //    pruning.
    if (right_phase_ == RightScanPhase::kReplayCache) {
      if (right_cursor_needs_reseek_) {
        if (!out->Empty()) {
          return true;
        }
        RETURN_IF_FAIL(right_cache_->SeekToRow(
            cur_right_global_idx_, &cur_right_chunk_, &cur_right_idx_,
            &cur_right_chunk_start_gidx_));
        right_cursor_needs_reseek_ = false;
      }
      bool stop_right_scan = false;
      bool short_circuited = false;
      bool cache_exhausted = false;
      size_t replay_evals = 0;
      while (out->Size() < max_rows) {
        if ((++replay_evals & 1023U) == 0) {
          RETURN_IF_FAIL(CheckPipelineCancel(ctx));
        }
        if (cur_right_idx_ >= cur_right_chunk_.Size()) {
          if (!out->Empty() && right_cache_->Spilled()) {
            return true;
          }
          cur_right_chunk_.Reset();
          cur_right_idx_ = 0;
          bool stopped_by_bound = false;
          StatusOr<bool> got = right_cache_->NextChunkForBand(
              &cur_right_chunk_, &cur_right_chunk_start_gidx_, comparison_, lv,
              &stopped_by_bound);
          if (!got.HasValue()) {
            right_cursor_needs_reseek_ = true;
            return got.GetStatus();
          }
          if (!got.Value()) {
            if (stopped_by_bound) {
              stop_right_scan = true;
            } else {
              cache_exhausted = true;
            }
            break;
          }
          cur_right_global_idx_ = cur_right_chunk_start_gidx_;
        }
        const Row rr = cur_right_chunk_.RowAt(cur_right_idx_);
        const uint64_t ridx = cur_right_chunk_start_gidx_ + cur_right_idx_;
        ++cur_right_idx_;
        cur_right_global_idx_ = ridx + 1;

        ASSIGN_OR_RETURN(std::optional<int64_t>, rk, ReadKey(rr, right_col_));
        if (!rk.has_value()) {
          continue;
        }
        bool in_band = false;
        switch (comparison_) {
          case BinaryOperation::kLessThan:
            in_band = (lv < *rk);
            break;
          case BinaryOperation::kLessThanEquals:
            in_band = (lv <= *rk);
            break;
          case BinaryOperation::kGreaterThan:
            if (lv > *rk) {
              in_band = true;
            } else {
              stop_right_scan = true;
            }
            break;
          case BinaryOperation::kGreaterThanEquals:
            if (lv >= *rk) {
              in_band = true;
            } else {
              stop_right_scan = true;
            }
            break;
          default:
            stop_right_scan = true;
            break;
        }
        if (stop_right_scan) {
          break;
        }
        if (!in_band) {
          continue;
        }
        ASSIGN_OR_RETURN(bool, passes, PairPasses(cur_left_row_, rr));
        if (!passes) {
          continue;
        }
        if (kind_ == JoinKind::kSingle && cur_left_matches_ >= 1) {
          return StatusError(StatusCode::kInvalidArgument,
                             "BandJoin single join matched more than once");
        }
        cur_left_matched_ = true;
        ++cur_left_matches_;
        if (right_outer) {
          SetBit(&right_matched_bits_, ridx);
        }
        if (semi) {
          out->Append(cur_left_row_, cur_left_pos_);
          short_circuited = true;
          break;
        }
        if (anti) {
          short_circuited = true;
          break;
        }
        if (mark) {
          out->Append(cur_left_row_ + Row({Value(int64_t{1})}), cur_left_pos_);
          short_circuited = true;
          break;
        }
        out->Append(cur_left_row_ + rr, cur_left_pos_);
      }
      if (short_circuited) {
        has_cur_left_ = false;
        right_phase_ = RightScanPhase::kIdle;
      } else if (stop_right_scan) {
        EmitUnmatchedLeftRow(out);
        has_cur_left_ = false;
        right_phase_ = RightScanPhase::kIdle;
      } else if (cache_exhausted) {
        if (lazy_right_ && !right_stream_eof_) {
          right_phase_ = RightScanPhase::kPullLazyRight;
        } else {
          EmitUnmatchedLeftRow(out);
          has_cur_left_ = false;
          right_phase_ = RightScanPhase::kIdle;
        }
      }
      continue;
    }

    // 4. Phase B (lazy monotonic `>` / `>=`): pull right chunks on-demand only
    //    while `right_key < lv` (or `<= lv`).
    if (right_phase_ == RightScanPhase::kPullLazyRight) {
      RETURN_IF_FAIL(EnsureRightOpened(ctx));
      bool done_left_row = false;
      while (out->Size() < max_rows) {
        while (right_lookahead_idx_ >= right_lookahead_chunk_.Size()) {
          right_lookahead_chunk_.Reset();
          right_lookahead_idx_ = 0;
          right_lookahead_validated_idx_ = 0;
          if (right_stream_eof_) {
            done_left_row = true;
            break;
          }
          const size_t pull_cap = std::max<size_t>(
              1, std::min<size_t>(kDefaultVectorSize, max_rows));
          ASSIGN_OR_RETURN(
              bool, got,
              PullStreamChunk(ctx, right_.source.get(), right_.operators,
                              &right_lookahead_chunk_, pull_cap,
                              &right_stream_eof_));
          if (!got || right_lookahead_chunk_.Empty()) {
            right_stream_eof_ = true;
            done_left_row = true;
            break;
          }
        }
        if (done_left_row) {
          break;
        }
        const Row rr = right_lookahead_chunk_.RowAt(right_lookahead_idx_);
        const RowPosition rpos =
            right_lookahead_chunk_.PositionAt(right_lookahead_idx_);
        ASSIGN_OR_RETURN(std::optional<int64_t>, rk, ReadKey(rr, right_col_));
        if (right_lookahead_idx_ >= right_lookahead_validated_idx_) {
          if (rk.has_value()) {
            if (!key_type_.has_value()) {
              key_type_ = rr[right_col_].type;
            }
            if (have_prev_right_key_ && *rk < prev_right_key_) {
              return StatusError(StatusCode::kInvalidArgument,
                                 "BandJoin right input is not ordered");
            }
            prev_right_key_ = *rk;
            have_prev_right_key_ = true;
          }
          right_lookahead_validated_idx_ = right_lookahead_idx_ + 1;
        }
        if (!rk.has_value()) {
          ++right_lookahead_idx_;
          continue;
        }
        const bool in_band = (comparison_ == BinaryOperation::kGreaterThan)
                                 ? (lv > *rk)
                                 : (lv >= *rk);
        if (!in_band) {
          // Keep this row in right_lookahead_ for larger future left keys.
          done_left_row = true;
          break;
        }
        if (!out->Empty() && right_cache_->WillSpillOnAppend()) {
          return true;
        }
        RETURN_IF_FAIL(right_cache_->AppendRow(rr, rpos, rk));
        ++right_lookahead_idx_;

        ASSIGN_OR_RETURN(bool, passes, PairPasses(cur_left_row_, rr));
        if (!passes) {
          continue;
        }
        if (kind_ == JoinKind::kSingle && cur_left_matches_ >= 1) {
          return StatusError(StatusCode::kInvalidArgument,
                             "BandJoin single join matched more than once");
        }
        cur_left_matched_ = true;
        ++cur_left_matches_;
        if (semi) {
          out->Append(cur_left_row_, cur_left_pos_);
          done_left_row = true;
          break;
        }
        if (anti) {
          done_left_row = true;
          break;
        }
        if (mark) {
          out->Append(cur_left_row_ + Row({Value(int64_t{1})}), cur_left_pos_);
          done_left_row = true;
          break;
        }
        out->Append(cur_left_row_ + rr, cur_left_pos_);
      }
      if (done_left_row) {
        EmitUnmatchedLeftRow(out);
        has_cur_left_ = false;
        right_phase_ = RightScanPhase::kIdle;
      }
      continue;
    }
  }

  return !out->Empty();
}

void OocBandJoinSource::DumpExplain(std::ostream& out, int indent) const {
  const std::string pad(static_cast<size_t>(std::max(0, indent)), ' ');
  out << pad << "BandJoin (comparison=" << ToString(comparison_)
      << ", kind=" << static_cast<int>(kind_) << ")\n";
  DumpStreamChain(out, indent + 2, /*is_dump=*/true, left_.source,
                  left_.operators);
  DumpStreamChain(out, indent + 2, /*is_dump=*/true, right_.source,
                  right_.operators);
}

// --- 3. OocCrossJoinBuildSink & OocCrossJoinProbeSource ---

void OocCrossJoinContext::SetRightExplain(
    const std::shared_ptr<const PipelineSource>& source,
    const std::vector<std::shared_ptr<PipelineOperator>>& ops) {
  right_source_explain_ref.source = source;
  right_source_explain_ref.dump_snapshot.clear();
  if (source != nullptr) {
    std::ostringstream oss;
    source->DumpExplain(oss, 0);
    right_source_explain_ref.dump_snapshot = oss.str();
  }
  right_ops_explain_refs.clear();
  right_ops_explain_refs.reserve(ops.size());
  for (const auto& op : ops) {
    ExplainOperatorRef ref;
    ref.op = op;
    if (op != nullptr) {
      std::ostringstream oss;
      op->DumpExplain(oss, 0);
      ref.dump_snapshot = oss.str();
    }
    right_ops_explain_refs.push_back(std::move(ref));
  }
}

OocCrossJoinBuildSink::OocCrossJoinBuildSink(
    std::shared_ptr<OocCrossJoinContext> ctx)
    : cross_ctx_(std::move(ctx)) {}

Status OocCrossJoinBuildSink::Init(PipelineContext* pctx, size_t worker_count) {
  cross_ctx_->build_guard.emplace(&pctx->grant);
  cross_ctx_->budget_bytes =
      std::max<size_t>(kMinJoinMemBudget, pctx->OperatorBudgetBytes());
  worker_count_ = std::max<size_t>(1, worker_count);
  per_worker_budget_ = std::max<size_t>(
      kMinJoinMemBudget / 2, (cross_ctx_->budget_bytes / 2) / worker_count_);
  combined_ = false;
  cross_ctx_->right_store.reset();
  worker_stores_.clear();
  worker_stores_.reserve(worker_count_);
  const bool force_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
  for (size_t w = 0; w < worker_count_; ++w) {
    SpillableStore::Options sopts;
    sopts.spill_store = &pctx->spill_store;
    sopts.memory_budget_bytes = per_worker_budget_;
    sopts.grant = &pctx->grant;
    sopts.register_consumer_guard = false;
    sopts.force_spill = force_spill;
    worker_stores_.push_back(std::make_unique<SpillableStore>(sopts));
  }
  return Status::kSuccess;
}

Status OocCrossJoinBuildSink::Consume(PipelineContext* /*pctx*/,
                                      size_t worker_id,
                                      const DataChunk& input) {
  if (input.Empty()) {
    return Status::kSuccess;
  }
  if (worker_id >= worker_stores_.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "cross join build worker_id out of range");
  }
  return worker_stores_[worker_id]->AppendChunk(input);
}

Status OocCrossJoinBuildSink::OnSpillRequested(PipelineContext* /*pctx*/,
                                               size_t worker_id) {
  if (worker_id < worker_stores_.size() &&
      worker_stores_[worker_id] != nullptr) {
    return worker_stores_[worker_id]->ForceSpill();
  }
  return Status::kSuccess;
}

Status OocCrossJoinBuildSink::OnSpillRequested(PipelineContext* /*pctx*/) {
  for (const auto& store : worker_stores_) {
    if (store != nullptr) {
      RETURN_IF_FAIL(store->ForceSpill());
    }
  }
  if (cross_ctx_ != nullptr && cross_ctx_->right_store != nullptr) {
    return cross_ctx_->right_store->ForceSpill();
  }
  return Status::kSuccess;
}

Status OocCrossJoinBuildSink::Combine(PipelineContext* pctx) {
  if (combined_) {
    return Status::kSuccess;
  }
  std::unique_ptr<SpillableStore> single_store;
  size_t non_empty = 0;
  for (auto& store : worker_stores_) {
    if (store != nullptr && !store->Empty()) {
      ++non_empty;
      if (non_empty == 1) {
        single_store = std::move(store);
      }
    }
  }
  if (non_empty == 0) {
    SpillableStore::Options sopts;
    sopts.spill_store = &pctx->spill_store;
    sopts.memory_budget_bytes = cross_ctx_->budget_bytes / 2;
    sopts.grant = &pctx->grant;
    sopts.register_consumer_guard = false;
    sopts.force_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
    cross_ctx_->right_store = std::make_unique<SpillableStore>(sopts);
    worker_stores_.clear();
    combined_ = true;
    return Status::kSuccess;
  }
  if (non_empty == 1) {
    cross_ctx_->right_store = std::move(single_store);
    worker_stores_.clear();
    combined_ = true;
    return Status::kSuccess;
  }

  SpillableStore::Options sopts;
  sopts.spill_store = &pctx->spill_store;
  sopts.memory_budget_bytes = cross_ctx_->budget_bytes / 2;
  sopts.grant = &pctx->grant;
  sopts.register_consumer_guard = false;
  sopts.force_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
  auto merged = std::make_unique<SpillableStore>(sopts);

  auto append_store =
      [&](std::unique_ptr<SpillableStore>& src_store) -> Status {
    if (src_store == nullptr || src_store->Empty()) {
      src_store.reset();
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(src_store->Seal());
    RETURN_IF_FAIL(src_store->ResetCursor());
    DataChunk chunk;
    while (true) {
      RETURN_IF_FAIL(CheckPipelineCancel(pctx));
      chunk.Reset();
      ASSIGN_OR_RETURN(bool, got, src_store->NextChunk(&chunk));
      if (!got) {
        break;
      }
      if (!chunk.Empty()) {
        RETURN_IF_FAIL(merged->AppendChunk(std::move(chunk)));
      }
    }
    src_store.reset();
    return Status::kSuccess;
  };

  RETURN_IF_FAIL(append_store(single_store));
  for (auto& store : worker_stores_) {
    RETURN_IF_FAIL(append_store(store));
  }
  worker_stores_.clear();
  cross_ctx_->right_store = std::move(merged);
  combined_ = true;
  return Status::kSuccess;
}

StatusOr<std::shared_ptr<PipelineSource>> OocCrossJoinBuildSink::Finalize(
    PipelineContext* pctx) {
  if (!combined_) {
    RETURN_IF_FAIL(Combine(pctx));
  }
  RETURN_IF_FAIL(cross_ctx_->right_store->Seal());
  cross_ctx_->build_guard.reset();
  return std::make_shared<RowVectorSource>(std::vector<Row>{},
                                           "CrossJoinBuildDone");
}

std::string OocCrossJoinBuildSink::Describe() const {
  return cross_ctx_->prefer_bnl ? "BatchNestedLoopBuild" : "CrossJoinBuild";
}

void OocCrossJoinBuildSink::DumpExplain(std::ostream& out, int indent) const {
  DumpExplainRefs(out, indent, cross_ctx_->right_source_explain_ref,
                  cross_ctx_->right_ops_explain_refs);
}

struct OocCrossJoinProbeSource::DisjunctiveJoinIndex {
  std::vector<Row> right_rows;
  std::vector<relational_detail::DisjunctiveBranchBuckets> buckets;
  QueryMemoryGrant::LocalBatchCache mem_guard;
  Row combined_scratch;
  Row null_right;

  bool has_cur_left{false};
  Row cur_left_row;
  RowPosition cur_left_pos;
  bool cur_left_matched{false};
  size_t branch_idx{0};
  bool probe_initialized{false};
  bool linear_fallback{false};
  std::span<const uint32_t> candidates;
  size_t cand_idx{0};
};

OocCrossJoinProbeSource::OocCrossJoinProbeSource(
    std::shared_ptr<OocCrossJoinContext> cross_ctx,
    OocSetOpInputStream left_stream)
    : cross_ctx_(std::move(cross_ctx)), left_(std::move(left_stream)) {}

OocCrossJoinProbeSource::~OocCrossJoinProbeSource() {
  parallel_workers_.clear();
  left_block_.clear();
  ReleaseBitsetBudget(&right_matched_bits_, &right_bits_charged_bytes_,
                      &grant_cache_);
  if (grant_cache_.has_value() && right_cache_bytes_ > 0) {
    grant_cache_->Release(right_cache_bytes_);
    right_cache_bytes_ = 0;
  }
  right_cache_.clear();
  if (grant_cache_.has_value()) {
    grant_cache_->ReleaseAll();
    grant_cache_.reset();
  }
  consumer_guard_.reset();
}

Status OocCrossJoinProbeSource::InitRightState(PipelineContext* ctx) {
  if (cross_ctx_->kind == JoinKind::kRightOuter ||
      cross_ctx_->kind == JoinKind::kFullOuter) {
    RETURN_IF_FAIL(ReserveAndAllocBitset(
        cross_ctx_->right_store->RowCount(), &right_matched_bits_,
        &right_bits_charged_bytes_, &grant_cache_,
        "cross join bitmap exceeds operator grant"));
  }
  if (!cross_ctx_->right_store->Empty() &&
      !ProcessMemoryBudget::Global().AlwaysSpillEnabled()) {
    RETURN_IF_FAIL(cross_ctx_->right_store->ResetCursor());
    const size_t cache_cap =
        std::max<size_t>(kMinJoinMemBudget, cross_ctx_->budget_bytes / 4);
    bool fit = true;
    while (true) {
      RETURN_IF_FAIL(CheckPipelineCancel(ctx));
      DataChunk chunk;
      ASSIGN_OR_RETURN(bool, got, cross_ctx_->right_store->NextChunk(&chunk));
      if (!got || chunk.Empty()) {
        break;
      }
      const size_t cb = EstimateChunkMemoryBytes(chunk);
      if (WillAddExceed(right_cache_bytes_, cb, cache_cap) ||
          (grant_cache_.has_value() && !grant_cache_->Reserve(cb))) {
        fit = false;
        break;
      }
      right_cache_bytes_ += cb;
      RETURN_IF_FAIL(RunAllocSafeWithRollback(
          [&]() {
            right_cache_.push_back(std::move(chunk));
            return Status::kSuccess;
          },
          [&]() {
            if (grant_cache_.has_value() && right_cache_bytes_ > 0) {
              grant_cache_->Release(right_cache_bytes_);
            }
            right_cache_bytes_ = 0;
            right_cache_.clear();
          },
          "cross join right cache allocation failed"));
    }
    if (fit) {
      right_cached_ = true;
    } else {
      right_cache_.clear();
      if (grant_cache_.has_value() && right_cache_bytes_ > 0) {
        grant_cache_->Release(right_cache_bytes_);
      }
      right_cache_bytes_ = 0;
    }
    RETURN_IF_FAIL(cross_ctx_->right_store->ResetCursor());
  }
  right_outer_done_ = false;
  return Status::kSuccess;
}

Status OocCrossJoinProbeSource::Open(PipelineContext* ctx) {
  return RunExceptionSafe(
      [&]() -> Status {
        disj_index_.reset();
        parallel_workers_.clear();
        parallel_serial_fallback_ = false;
        left_eof_ = false;
        in_left_chunk_.Reset();
        in_left_idx_ = 0;
        left_block_.clear();
        ReleaseBitsetBudget(&right_matched_bits_, &right_bits_charged_bytes_,
                            &grant_cache_);
        if (grant_cache_.has_value() && right_cache_bytes_ > 0) {
          grant_cache_->Release(right_cache_bytes_);
        }
        right_cache_.clear();
        right_cache_bytes_ = 0;
        right_cached_ = false;
        right_cache_chunk_idx_ = 0;
        left_block_charged_bytes_ = 0;
        if (grant_cache_.has_value()) {
          grant_cache_->ReleaseAll();
        }
        consumer_guard_.emplace(&ctx->grant);
        const size_t refill = std::min<size_t>(
            QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes,
            std::max<size_t>(65536, ctx->OperatorBudgetBytes() / 4));
        grant_cache_.emplace(&ctx->grant, refill);
        scanning_right_ = false;
        cur_right_chunk_.Reset();
        cur_right_row_idx_ = 0;
        cur_right_global_idx_ = 0;
        left_scan_idx_ = 0;
        right_pass_at_start_ = false;
        flushing_left_unmatched_ = false;
        left_flush_idx_ = 0;
        flushing_right_unmatched_ = false;
        right_outer_done_ = false;
        right_flush_global_idx_ = 0;
        spilled_right_resets_ = 0;
        if (left_.source != nullptr) {
          RETURN_IF_FAIL(left_.source->Open(ctx));
        }
        for (const auto& op : left_.operators) {
          RETURN_IF_FAIL(op->Open(ctx));
        }
        if ((cross_ctx_->kind == JoinKind::kInner ||
             cross_ctx_->kind == JoinKind::kLeftOuter) &&
            !cross_ctx_->right_store->Spilled() &&
            !cross_ctx_->right_store->Empty() &&
            cross_ctx_->right_store->RowCount() <=
                std::numeric_limits<uint32_t>::max() &&
            !ProcessMemoryBudget::Global().AlwaysSpillEnabled()) {
          auto specs = relational_detail::ExtractDisjunctiveJoinBranches(
              cross_ctx_->residual, cross_ctx_->left_schema,
              cross_ctx_->right_schema, cross_ctx_->combined_schema);
          if (specs.has_value()) {
            const size_t rcount = cross_ctx_->right_store->RowCount();
            const size_t est_bytes =
                cross_ctx_->right_store->InMemoryBytes() +
                (rcount * (sizeof(Row) + specs->size() * size_t{48}));
            QueryMemoryGrant::LocalBatchCache guard(&ctx->grant, 4096);
            if (guard.Reserve(est_bytes)) {
              // Lean proof: lean/TinylambOpt/OuterOrBranches.lean
              //   (outer_or_branches_sound)
              auto idx = std::make_unique<DisjunctiveJoinIndex>();
              idx->mem_guard = std::move(guard);
              idx->null_right =
                  Row(std::vector<Value>(cross_ctx_->right_width));
              idx->right_rows.reserve(rcount);
              idx->buckets.reserve(specs->size());
              for (auto& spec : *specs) {
                idx->buckets.emplace_back(std::move(spec));
                idx->buckets.back().Reserve(rcount);
              }
              RETURN_IF_FAIL(cross_ctx_->right_store->ResetCursor());
              DataChunk rchunk;
              bool build_ok = true;
              while (true) {
                RETURN_IF_FAIL(CheckPipelineCancel(ctx));
                ASSIGN_OR_RETURN(bool, got,
                                 cross_ctx_->right_store->NextChunk(&rchunk));
                if (!got) {
                  break;
                }
                for (size_t i = 0; i < rchunk.Size(); ++i) {
                  const auto r_id =
                      static_cast<uint32_t>(idx->right_rows.size());
                  idx->right_rows.push_back(rchunk.RowAt(i));
                  const Row& stored = idx->right_rows.back();
                  for (auto& b : idx->buckets) {
                    if (!b.AddRightRow(r_id, stored)) {
                      build_ok = false;
                      break;
                    }
                  }
                  if (!build_ok) {
                    break;
                  }
                }
                if (!build_ok) {
                  break;
                }
              }
              RETURN_IF_FAIL(cross_ctx_->right_store->ResetCursor());
              if (build_ok) {
                disj_index_ = std::move(idx);
                return Status::kSuccess;
              }
            }
          }
        }
        return InitRightState(ctx);
      },
      "cross join probe source open failed unexpectedly");
}

bool OocCrossJoinProbeSource::SupportsParallelPull() const noexcept {
  if (cross_ctx_ == nullptr || cross_ctx_->right_store == nullptr ||
      cross_ctx_->right_store->Spilled() ||
      ProcessMemoryBudget::Global().AlwaysSpillEnabled() ||
      left_.source == nullptr || !left_.source->SupportsParallelPull()) {
    return false;
  }
  if (cross_ctx_->kind == JoinKind::kRightOuter ||
      cross_ctx_->kind == JoinKind::kFullOuter ||
      cross_ctx_->kind == JoinKind::kSingle) {
    return false;
  }
  if (cross_ctx_->residual &&
      relational_detail::ContainsQuery(cross_ctx_->residual)) {
    return false;
  }
  return std::ranges::all_of(left_.operators, [](const auto& op) {
    return op != nullptr && op->IsParallelSafe();
  });
}

Status OocCrossJoinProbeSource::OpenParallel(PipelineContext* ctx,
                                             size_t worker_count) {
  if (!SupportsParallelPull()) {
    parallel_serial_fallback_ = true;
    return Open(ctx);
  }
  return RunExceptionSafe(
      [&]() -> Status {
        disj_index_.reset();
        parallel_workers_.clear();
        parallel_serial_fallback_ = false;
        left_eof_ = false;
        in_left_chunk_.Reset();
        in_left_idx_ = 0;
        left_block_.clear();
        ReleaseBitsetBudget(&right_matched_bits_, &right_bits_charged_bytes_,
                            &grant_cache_);
        if (grant_cache_.has_value() && right_cache_bytes_ > 0) {
          grant_cache_->Release(right_cache_bytes_);
        }
        right_cache_.clear();
        right_cache_bytes_ = 0;
        right_cached_ = false;
        right_cache_chunk_idx_ = 0;
        left_block_charged_bytes_ = 0;
        if (grant_cache_.has_value()) {
          grant_cache_->ReleaseAll();
        }
        consumer_guard_.emplace(&ctx->grant);
        const size_t refill = std::min<size_t>(
            QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes,
            std::max<size_t>(65536, ctx->OperatorBudgetBytes() / 4));
        grant_cache_.emplace(&ctx->grant, refill);
        scanning_right_ = false;
        cur_right_chunk_.Reset();
        cur_right_row_idx_ = 0;
        cur_right_global_idx_ = 0;
        left_scan_idx_ = 0;
        right_pass_at_start_ = false;
        flushing_left_unmatched_ = false;
        left_flush_idx_ = 0;
        flushing_right_unmatched_ = false;
        right_outer_done_ = false;
        right_flush_global_idx_ = 0;
        spilled_right_resets_ = 0;

        RETURN_IF_FAIL(InitRightState(ctx));
        if (!right_cached_ && !cross_ctx_->right_store->Empty()) {
          parallel_serial_fallback_ = true;
          if (left_.source != nullptr) {
            RETURN_IF_FAIL(left_.source->Open(ctx));
          }
          for (const auto& op : left_.operators) {
            RETURN_IF_FAIL(op->Open(ctx));
          }
          return Status::kSuccess;
        }

        const size_t nworkers = std::max<size_t>(1, worker_count);
        parallel_workers_.reserve(nworkers);
        for (size_t w = 0; w < nworkers; ++w) {
          parallel_workers_.push_back(std::make_unique<ParallelWorkerState>());
        }
        RETURN_IF_FAIL(left_.source->OpenParallel(ctx, nworkers));
        for (const auto& op : left_.operators) {
          bool opened_shared = false;
          for (size_t w = 0; w < nworkers; ++w) {
            if (std::unique_ptr<PipelineOperator> cloned = op->CloneForWorker();
                cloned != nullptr) {
              std::shared_ptr<PipelineOperator> shared_clone(std::move(cloned));
              RETURN_IF_FAIL(shared_clone->Open(ctx));
              parallel_workers_[w]->ops.push_back(std::move(shared_clone));
            } else {
              if (!opened_shared) {
                RETURN_IF_FAIL(op->Open(ctx));
                opened_shared = true;
              }
              parallel_workers_[w]->ops.push_back(op);
            }
          }
        }
        return Status::kSuccess;
      },
      "cross join probe source open parallel failed unexpectedly");
}

StatusOr<bool> OocCrossJoinProbeSource::NextBatchParallel(PipelineContext* ctx,
                                                          size_t worker_id,
                                                          DataChunk* out,
                                                          size_t max_rows) {
  if (parallel_serial_fallback_) {
    std::lock_guard<std::mutex> lk(parallel_fallback_mu_);
    return NextBatch(ctx, out, max_rows);
  }
  out->Reset(cross_ctx_->output_schema, max_rows);
  if (max_rows == 0) {
    return false;
  }
  if (worker_id >= parallel_workers_.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "cross join probe worker_id out of range");
  }
  ParallelWorkerState& pw = *parallel_workers_[worker_id];
  const JoinKind kind = cross_ctx_->kind;
  const bool left_outer = kind == JoinKind::kLeftOuter;
  const bool semi = kind == JoinKind::kSemi;
  const bool anti = kind == JoinKind::kAnti;

  if (cross_ctx_->right_store->Empty()) {
    if (!left_outer && !anti) {
      pw.eof = true;
      return false;
    }
    while (out->Size() < max_rows) {
      RETURN_IF_FAIL(CheckPipelineCancel(ctx));
      while (pw.left_idx >= pw.left_chunk.Size()) {
        pw.left_chunk.Reset();
        pw.left_idx = 0;
        if (pw.eof) {
          return !out->Empty();
        }
        ASSIGN_OR_RETURN(
            bool, got,
            PullWorkerStreamChunk(ctx, left_.source.get(), pw.ops, worker_id,
                                  &pw.left_chunk, kDefaultVectorSize, &pw.eof));
        if (!got || pw.left_chunk.Empty()) {
          pw.eof = true;
          return !out->Empty();
        }
      }
      const Row lr = pw.left_chunk.RowAt(pw.left_idx);
      const RowPosition lpos = pw.left_chunk.PositionAt(pw.left_idx);
      ++pw.left_idx;
      if (anti) {
        out->Append(lr, lpos);
      } else {
        out->Append(lr + NullRow(cross_ctx_->right_width), lpos);
      }
    }
    return !out->Empty();
  }

  size_t pair_evals = 0;
  while (out->Size() < max_rows) {
    if (!pw.has_cur_left) {
      RETURN_IF_FAIL(CheckPipelineCancel(ctx));
      while (pw.left_idx >= pw.left_chunk.Size()) {
        pw.left_chunk.Reset();
        pw.left_idx = 0;
        if (pw.eof) {
          break;
        }
        ASSIGN_OR_RETURN(
            bool, got,
            PullWorkerStreamChunk(ctx, left_.source.get(), pw.ops, worker_id,
                                  &pw.left_chunk, kDefaultVectorSize, &pw.eof));
        if (!got || pw.left_chunk.Empty()) {
          pw.eof = true;
          break;
        }
      }
      if (pw.left_idx >= pw.left_chunk.Size()) {
        break;
      }
      pw.cur_left_row = pw.left_chunk.RowAt(pw.left_idx);
      pw.cur_left_pos = pw.left_chunk.PositionAt(pw.left_idx);
      ++pw.left_idx;
      pw.has_cur_left = true;
      pw.cur_left_matched = false;
      pw.right_chunk_idx = 0;
      pw.right_row_idx = 0;
    }

    while (pw.right_chunk_idx < right_cache_.size() &&
           pw.right_row_idx >= right_cache_[pw.right_chunk_idx].Size()) {
      ++pw.right_chunk_idx;
      pw.right_row_idx = 0;
    }
    if (pw.right_chunk_idx >= right_cache_.size()) {
      if (!pw.cur_left_matched) {
        if (anti) {
          out->Append(pw.cur_left_row, pw.cur_left_pos);
        } else if (left_outer) {
          out->Append(pw.cur_left_row + NullRow(cross_ctx_->right_width),
                      pw.cur_left_pos);
        }
      }
      pw.has_cur_left = false;
      continue;
    }

    if ((++pair_evals & 1023U) == 0) {
      RETURN_IF_FAIL(CheckPipelineCancel(ctx));
    }
    const Row rr = right_cache_[pw.right_chunk_idx].RowAt(pw.right_row_idx++);
    ASSIGN_OR_RETURN(bool, ok, PairPasses(pw.cur_left_row, rr));
    if (!ok) {
      continue;
    }
    pw.cur_left_matched = true;
    if (semi) {
      out->Append(pw.cur_left_row, pw.cur_left_pos);
      pw.has_cur_left = false;
      continue;
    }
    if (anti) {
      pw.has_cur_left = false;
      continue;
    }
    out->Append(pw.cur_left_row + rr, pw.cur_left_pos);
  }
  return !out->Empty();
}

StatusOr<bool> OocCrossJoinProbeSource::PairPasses(const Row& left_row,
                                                   const Row& right_row) const {
  if (!cross_ctx_->residual) {
    return true;
  }
  const Row combined = left_row + right_row;
  if (cross_ctx_->kind == JoinKind::kInner) {
    return relational_detail::EvaluateConjunctsTolerant(
        cross_ctx_->residual_conjuncts, [&](const Expression& conjunct) {
          return conjunct->TryEvaluate(combined, cross_ctx_->combined_schema);
        });
  }
  ASSIGN_OR_RETURN(
      Value, res,
      cross_ctx_->residual->TryEvaluate(combined, cross_ctx_->combined_schema));
  return !res.IsNull() && res.Truthy();
}

Status OocCrossJoinProbeSource::FillNextLeftBlock(PipelineContext* ctx) {
  return RunAllocSafeWithRollback(
      [&]() -> Status {
        left_block_.clear();
        if (grant_cache_.has_value() && left_block_charged_bytes_ > 0) {
          grant_cache_->Release(left_block_charged_bytes_);
          left_block_charged_bytes_ = 0;
        }
        const size_t max_bytes =
            std::max<size_t>(kMinJoinMemBudget, cross_ctx_->budget_bytes / 2);
        size_t cur_bytes = 0;

        while (cur_bytes < max_bytes) {
          if (in_left_idx_ >= in_left_chunk_.Size()) {
            in_left_chunk_.Reset();
            in_left_idx_ = 0;
            if (left_eof_) {
              break;
            }
            ASSIGN_OR_RETURN(bool, got,
                             PullStreamChunk(ctx, left_.source.get(),
                                             left_.operators, &in_left_chunk_,
                                             kDefaultVectorSize, &left_eof_));
            if (!got || in_left_chunk_.Empty()) {
              left_eof_ = true;
              break;
            }
          }
          if (left_block_.capacity() == 0) {
            left_block_.reserve(std::min(in_left_chunk_.Size() - in_left_idx_,
                                         max_bytes / sizeof(LeftEntry)));
          }
          Row r = in_left_chunk_.RowAt(in_left_idx_);
          const RowPosition pos = in_left_chunk_.PositionAt(in_left_idx_);
          const size_t add = EstimateRowMemoryBytes(r) + sizeof(LeftEntry);
          if (grant_cache_.has_value() && !grant_cache_->Reserve(add)) {
            if (!left_block_.empty()) {
              break;
            }
            return StatusError(StatusCode::kMemoryLimitExceeded,
                               "cross join left block allocation failed");
          }
          ++in_left_idx_;
          cur_bytes += add;
          left_block_charged_bytes_ += add;
          left_block_.push_back(LeftEntry{.row = std::move(r), .pos = pos});
        }
        return Status::kSuccess;
      },
      [&]() {
        left_block_.clear();
        if (grant_cache_.has_value() && left_block_charged_bytes_ > 0) {
          grant_cache_->Release(left_block_charged_bytes_);
          left_block_charged_bytes_ = 0;
        }
      },
      "cross join left block allocation failed",
      StatusCode::kMemoryLimitExceeded, "cross join left block is too large");
}

StatusOr<bool> OocCrossJoinProbeSource::NextDisjunctiveBatch(
    PipelineContext* ctx, DataChunk* out, size_t max_rows) {
  DisjunctiveJoinIndex& idx = *disj_index_;
  out->Reset(cross_ctx_->output_schema, max_rows);

  size_t disj_evals = 0;
  while (out->Size() < max_rows) {
    if ((disj_evals++ & 1023U) == 0) {
      RETURN_IF_FAIL(CheckPipelineCancel(ctx));
    }
    if (!idx.has_cur_left) {
      if (in_left_idx_ >= in_left_chunk_.Size()) {
        in_left_chunk_.Reset();
        in_left_idx_ = 0;
        if (left_eof_) {
          disj_index_.reset();
          break;
        }
        ASSIGN_OR_RETURN(
            bool, got,
            PullStreamChunk(ctx, left_.source.get(), left_.operators,
                            &in_left_chunk_, kDefaultVectorSize, &left_eof_));
        if (!got || in_left_chunk_.Empty()) {
          left_eof_ = true;
          disj_index_.reset();
          break;
        }
      }
      idx.cur_left_row = in_left_chunk_.RowAt(in_left_idx_);
      idx.cur_left_pos = in_left_chunk_.PositionAt(in_left_idx_);
      ++in_left_idx_;
      idx.has_cur_left = true;
      idx.cur_left_matched = false;
      idx.branch_idx = 0;
      idx.probe_initialized = false;
    }

    if (idx.branch_idx >= idx.buckets.size()) {
      if (!idx.cur_left_matched && cross_ctx_->kind == JoinKind::kLeftOuter) {
        out->Append(idx.cur_left_row + idx.null_right, idx.cur_left_pos);
      }
      idx.has_cur_left = false;
      continue;
    }

    if (!idx.probe_initialized) {
      idx.cand_idx = 0;
      idx.candidates = {};
      idx.linear_fallback =
          !idx.buckets[idx.branch_idx].Probe(idx.cur_left_row, &idx.candidates);
      idx.probe_initialized = true;
    }

    const size_t total_cands =
        idx.linear_fallback ? idx.right_rows.size() : idx.candidates.size();
    if (idx.cand_idx >= total_cands) {
      ++idx.branch_idx;
      idx.probe_initialized = false;
      continue;
    }

    const uint32_t r_idx = idx.linear_fallback
                               ? static_cast<uint32_t>(idx.cand_idx)
                               : idx.candidates[idx.cand_idx];
    ++idx.cand_idx;
    const Row& r_row = idx.right_rows[r_idx];
    idx.combined_scratch.values_.clear();
    idx.combined_scratch.values_.reserve(idx.cur_left_row.values_.size() +
                                         r_row.values_.size());
    idx.combined_scratch.values_.insert(idx.combined_scratch.values_.end(),
                                        idx.cur_left_row.values_.begin(),
                                        idx.cur_left_row.values_.end());
    idx.combined_scratch.values_.insert(idx.combined_scratch.values_.end(),
                                        r_row.values_.begin(),
                                        r_row.values_.end());

    ASSIGN_OR_RETURN(Value, res,
                     idx.buckets[idx.branch_idx].Spec().expr->TryEvaluate(
                         idx.combined_scratch, cross_ctx_->combined_schema));
    if (res.IsNull() || !res.Truthy()) {
      continue;
    }
    bool prior_matched = false;
    for (size_t j = 0; j < idx.branch_idx; ++j) {
      ASSIGN_OR_RETURN(Value, prev,
                       idx.buckets[j].Spec().expr->TryEvaluate(
                           idx.combined_scratch, cross_ctx_->combined_schema));
      if (!prev.IsNull() && prev.Truthy()) {
        prior_matched = true;
        break;
      }
    }
    if (prior_matched) {
      continue;
    }
    idx.cur_left_matched = true;
    out->Append(idx.combined_scratch, idx.cur_left_pos);
  }
  return !out->Empty();
}

StatusOr<bool> OocCrossJoinProbeSource::NextBatch(PipelineContext* ctx,
                                                  DataChunk* out,
                                                  size_t max_rows) {
  if (disj_index_ != nullptr) {
    return NextDisjunctiveBatch(ctx, out, max_rows);
  }
  const JoinKind kind = cross_ctx_->kind;
  const bool left_outer = kind == JoinKind::kLeftOuter ||
                          kind == JoinKind::kFullOuter ||
                          kind == JoinKind::kSingle;
  const bool right_outer =
      kind == JoinKind::kRightOuter || kind == JoinKind::kFullOuter;
  const bool semi = kind == JoinKind::kSemi;
  const bool anti = kind == JoinKind::kAnti;

  out->Reset(cross_ctx_->output_schema, max_rows);
  auto release_left_block = [&]() {
    left_block_.clear();
    if (grant_cache_.has_value() && left_block_charged_bytes_ > 0) {
      grant_cache_->Release(left_block_charged_bytes_);
      left_block_charged_bytes_ = 0;
    }
  };

  while (out->Size() < max_rows) {
    RETURN_IF_FAIL(CheckPipelineCancel(ctx));
    if (flushing_right_unmatched_) {
      while (out->Size() < max_rows) {
        if (cur_right_row_idx_ >= cur_right_chunk_.Size()) {
          cur_right_chunk_.Reset();
          cur_right_row_idx_ = 0;
          StatusOr<bool> got_or =
              cross_ctx_->right_store->NextChunk(&cur_right_chunk_);
          if (!got_or.HasValue()) {
            const Status reset_st = cross_ctx_->right_store->ResetCursor();
            (void)reset_st;
            cur_right_chunk_.Reset();
            cur_right_row_idx_ = 0;
            right_flush_global_idx_ = 0;
            return got_or.GetStatus();
          }
          if (!got_or.Value()) {
            flushing_right_unmatched_ = false;
            right_outer_done_ = true;
            break;
          }
        }
        const Row rr = cur_right_chunk_.RowAt(cur_right_row_idx_);
        const RowPosition rpos =
            cur_right_chunk_.PositionAt(cur_right_row_idx_);
        ++cur_right_row_idx_;
        if (!GetBit(right_matched_bits_, right_flush_global_idx_++)) {
          out->Append(NullRow(cross_ctx_->left_width) + rr, rpos);
        }
      }
      if (!flushing_right_unmatched_) {
        break;
      }
      continue;
    }

    if (flushing_left_unmatched_) {
      while (out->Size() < max_rows && left_flush_idx_ < left_block_.size()) {
        const LeftEntry& le = left_block_[left_flush_idx_++];
        if (le.matched) {
          if (semi) {
            out->Append(le.row, le.pos);
          }
        } else {
          if (anti) {
            out->Append(le.row, le.pos);
          } else if (left_outer) {
            out->Append(le.row + NullRow(cross_ctx_->right_width), le.pos);
          }
        }
      }
      if (left_flush_idx_ >= left_block_.size()) {
        flushing_left_unmatched_ = false;
        release_left_block();
      }
      continue;
    }

    if (scanning_right_) {
      size_t pair_evals = 0;
      if (right_cached_) {
        // In-memory cached right side: exact left-major order with zero I/O.
        while (out->Size() < max_rows) {
          if ((++pair_evals & 1023U) == 0) {
            RETURN_IF_FAIL(CheckPipelineCancel(ctx));
          }
          if (left_scan_idx_ >= left_block_.size()) {
            scanning_right_ = false;
            if (left_outer || semi || anti) {
              flushing_left_unmatched_ = true;
              left_flush_idx_ = 0;
            } else {
              release_left_block();
            }
            break;
          }
          if (!right_pass_at_start_) {
            right_cache_chunk_idx_ = 0;
            cur_right_row_idx_ = 0;
            cur_right_global_idx_ = 0;
            right_pass_at_start_ = true;
          }
          while (right_cache_chunk_idx_ < right_cache_.size() &&
                 cur_right_row_idx_ >=
                     right_cache_[right_cache_chunk_idx_].Size()) {
            ++right_cache_chunk_idx_;
            cur_right_row_idx_ = 0;
          }
          if (right_cache_chunk_idx_ >= right_cache_.size()) {
            ++left_scan_idx_;
            right_pass_at_start_ = false;
            continue;
          }
          const Row rr =
              right_cache_[right_cache_chunk_idx_].RowAt(cur_right_row_idx_++);
          const uint64_t right_gidx = cur_right_global_idx_++;
          LeftEntry& le = left_block_[left_scan_idx_];
          if ((semi || anti) && le.matched) {
            ++left_scan_idx_;
            right_pass_at_start_ = false;
            continue;
          }
          ASSIGN_OR_RETURN(bool, ok, PairPasses(le.row, rr));
          if (!ok) {
            continue;
          }
          if (kind == JoinKind::kSingle && ++le.matches > 1) {
            return StatusError(StatusCode::kInvalidArgument,
                               "single join matched more than once");
          }
          le.matched = true;
          if (right_outer) {
            SetBit(&right_matched_bits_, right_gidx);
          }
          if (!semi && !anti) {
            out->Append(le.row + rr, le.pos);
          }
        }
      } else {
        // True Block Nested Loop for spilled right side (`OOC-14`): scan
        // `right_store` ONCE per `left_block_` (O((|L|/|B_L|)*|R|) disk I/O
        // instead of O(|L|*|R|)), keeping left-major order within each
        // `(left_block_, cur_right_chunk_)` pair.
        while (out->Size() < max_rows) {
          if ((++pair_evals & 1023U) == 0) {
            RETURN_IF_FAIL(CheckPipelineCancel(ctx));
          }
          if (!right_pass_at_start_ || left_scan_idx_ >= left_block_.size()) {
            if (right_pass_at_start_) {
              cur_right_global_idx_ += cur_right_chunk_.Size();
            }
            cur_right_chunk_.Reset();
            cur_right_row_idx_ = 0;
            left_scan_idx_ = 0;
            ASSIGN_OR_RETURN(
                bool, got,
                cross_ctx_->right_store->NextChunk(&cur_right_chunk_));
            if (!got || cur_right_chunk_.Empty()) {
              scanning_right_ = false;
              right_pass_at_start_ = false;
              if (left_outer || semi || anti) {
                flushing_left_unmatched_ = true;
                left_flush_idx_ = 0;
              } else {
                release_left_block();
              }
              break;
            }
            right_pass_at_start_ = true;
          }
          LeftEntry& le = left_block_[left_scan_idx_];
          if (((semi || anti) && le.matched) ||
              cur_right_row_idx_ >= cur_right_chunk_.Size()) {
            ++left_scan_idx_;
            cur_right_row_idx_ = 0;
            continue;
          }
          const uint64_t right_gidx =
              cur_right_global_idx_ + cur_right_row_idx_;
          const Row rr = cur_right_chunk_.RowAt(cur_right_row_idx_++);
          ASSIGN_OR_RETURN(bool, ok, PairPasses(le.row, rr));
          if (!ok) {
            continue;
          }
          if (kind == JoinKind::kSingle && ++le.matches > 1) {
            return StatusError(StatusCode::kInvalidArgument,
                               "single join matched more than once");
          }
          le.matched = true;
          if (right_outer) {
            SetBit(&right_matched_bits_, right_gidx);
          }
          if (!semi && !anti) {
            out->Append(le.row + rr, le.pos);
          }
        }
      }
      continue;
    }

    RETURN_IF_FAIL(FillNextLeftBlock(ctx));
    if (left_block_.empty()) {
      if (right_outer && !right_outer_done_ &&
          !cross_ctx_->right_store->Empty()) {
        RETURN_IF_FAIL(cross_ctx_->right_store->ResetCursor());
        cur_right_chunk_.Reset();
        cur_right_row_idx_ = 0;
        right_flush_global_idx_ = 0;
        flushing_right_unmatched_ = true;
        continue;
      }
      break;
    }
    if (cross_ctx_->right_store->Empty()) {
      if (left_outer || anti) {
        flushing_left_unmatched_ = true;
        left_flush_idx_ = 0;
      } else {
        release_left_block();
        break;
      }
      continue;
    }
    if (!right_cached_) {
      RETURN_IF_FAIL(cross_ctx_->right_store->ResetCursor());
      ++spilled_right_resets_;
    }
    cur_right_chunk_.Reset();
    cur_right_row_idx_ = 0;
    cur_right_global_idx_ = 0;
    left_scan_idx_ = 0;
    right_pass_at_start_ = false;
    scanning_right_ = true;
  }

  return !out->Empty();
}

std::string OocCrossJoinProbeSource::Describe() const {
  if (!cross_ctx_->residual && cross_ctx_->kind == JoinKind::kInner &&
      !cross_ctx_->prefer_bnl) {
    return "CrossJoin";
  }
  return "BatchNestedLoopJoin";
}

void OocCrossJoinProbeSource::DumpExplain(std::ostream& out, int indent) const {
  const std::string pad(static_cast<size_t>(std::max(0, indent)), ' ');
  if (!cross_ctx_->residual && cross_ctx_->kind == JoinKind::kInner &&
      !cross_ctx_->prefer_bnl) {
    out << pad << "CrossJoin:\n";
  } else {
    out << pad
        << "BatchNestedLoopJoin(block_size=" << cross_ctx_->block_size_hint
        << ", kind=" << static_cast<int>(cross_ctx_->kind) << ")\n";
  }
  DumpStreamChain(out, indent + 2, /*is_dump=*/true, left_.source,
                  left_.operators);
  DumpExplainRefs(out, indent + 2, cross_ctx_->right_source_explain_ref,
                  cross_ctx_->right_ops_explain_refs);
}

// --- 3b. OocLazyCrossJoinSource ---

OocLazyCrossJoinSource::OocLazyCrossJoinSource(
    std::shared_ptr<OocCrossJoinContext> cross_ctx,
    OocSetOpInputStream left_stream, OocSetOpInputStream right_stream)
    : cross_ctx_(std::move(cross_ctx)),
      left_(std::move(left_stream)),
      right_(std::move(right_stream)) {}

OocLazyCrossJoinSource::~OocLazyCrossJoinSource() { right_cache_.reset(); }

Status OocLazyCrossJoinSource::Open(PipelineContext* ctx) {
  budget_bytes_ =
      std::max<size_t>(kMinJoinMemBudget, ctx->OperatorBudgetBytes());
  OocAppendableChunkStore::Options sopts;
  sopts.spill_store = &ctx->spill_store;
  sopts.memory_budget_bytes = budget_bytes_ / 2;
  sopts.grant = &ctx->grant;
  sopts.force_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
  right_cache_ = std::make_unique<OocAppendableChunkStore>(sopts);

  left_eof_ = false;
  in_left_chunk_.Reset();
  in_left_idx_ = 0;
  has_cur_left_ = false;
  cur_left_row_ = Row();
  cur_left_pos_ = RowPosition();
  cur_left_matched_ = false;
  cur_left_matches_ = 0;

  right_opened_ = false;
  right_stream_eof_ = false;
  right_phase_ = RightScanPhase::kIdle;
  cur_right_chunk_.Reset();
  cur_right_idx_ = 0;
  cur_right_gidx_ = 0;
  right_cursor_needs_reseek_ = false;

  if (left_.source != nullptr) {
    RETURN_IF_FAIL(left_.source->Open(ctx));
  }
  for (const auto& op : left_.operators) {
    RETURN_IF_FAIL(op->Open(ctx));
  }
  return Status::kSuccess;
}

StatusOr<bool> OocLazyCrossJoinSource::PairPasses(const Row& left_row,
                                                  const Row& right_row) const {
  if (!cross_ctx_->residual) {
    return true;
  }
  const Row combined = left_row + right_row;
  if (cross_ctx_->kind == JoinKind::kInner) {
    return relational_detail::EvaluateConjunctsTolerant(
        cross_ctx_->residual_conjuncts, [&](const Expression& conjunct) {
          return conjunct->TryEvaluate(combined, cross_ctx_->combined_schema);
        });
  }
  ASSIGN_OR_RETURN(
      Value, res,
      cross_ctx_->residual->TryEvaluate(combined, cross_ctx_->combined_schema));
  return !res.IsNull() && res.Truthy();
}

Status OocLazyCrossJoinSource::EnsureRightOpened(PipelineContext* ctx) {
  if (right_opened_) {
    return Status::kSuccess;
  }
  if (right_.source != nullptr) {
    RETURN_IF_FAIL(right_.source->Open(ctx));
  }
  for (const auto& op : right_.operators) {
    RETURN_IF_FAIL(op->Open(ctx));
  }
  right_opened_ = true;
  return Status::kSuccess;
}

Status OocLazyCrossJoinSource::PullNextLeftRow(PipelineContext* ctx) {
  while (in_left_idx_ >= in_left_chunk_.Size()) {
    in_left_chunk_.Reset();
    in_left_idx_ = 0;
    if (left_eof_) {
      has_cur_left_ = false;
      return Status::kSuccess;
    }
    ASSIGN_OR_RETURN(
        bool, got,
        PullStreamChunk(ctx, left_.source.get(), left_.operators,
                        &in_left_chunk_, kDefaultVectorSize, &left_eof_));
    if (!got || in_left_chunk_.Empty()) {
      left_eof_ = true;
      has_cur_left_ = false;
      return Status::kSuccess;
    }
  }
  cur_left_row_ = in_left_chunk_.RowAt(in_left_idx_);
  cur_left_pos_ = in_left_chunk_.PositionAt(in_left_idx_);
  ++in_left_idx_;
  cur_left_matched_ = false;
  cur_left_matches_ = 0;
  has_cur_left_ = true;
  return Status::kSuccess;
}

void OocLazyCrossJoinSource::EmitUnmatchedLeftRow(DataChunk* out) const {
  if (cur_left_matched_) {
    return;
  }
  const JoinKind kind = cross_ctx_->kind;
  if (kind == JoinKind::kAnti) {
    out->Append(cur_left_row_, cur_left_pos_);
  } else if (kind == JoinKind::kLeftOuter || kind == JoinKind::kSingle) {
    out->Append(cur_left_row_ + NullRow(cross_ctx_->right_width),
                cur_left_pos_);
  } else if (kind == JoinKind::kMark) {
    out->Append(cur_left_row_ + Row({Value(int64_t{0})}), cur_left_pos_);
  }
}

StatusOr<bool> OocLazyCrossJoinSource::NextBatch(PipelineContext* ctx,
                                                 DataChunk* out,
                                                 size_t max_rows) {
  const JoinKind kind = cross_ctx_->kind;
  const bool semi = kind == JoinKind::kSemi;
  const bool anti = kind == JoinKind::kAnti;
  const bool mark = kind == JoinKind::kMark;

  out->Reset(cross_ctx_->output_schema, max_rows);

  while (out->Size() < max_rows) {
    RETURN_IF_FAIL(CheckPipelineCancel(ctx));
    if (!has_cur_left_) {
      RETURN_IF_FAIL(PullNextLeftRow(ctx));
      if (!has_cur_left_) {
        break;
      }
    }

    if (right_phase_ == RightScanPhase::kIdle) {
      if (!right_cache_->Empty()) {
        if (!out->Empty() && right_cache_->WillSpillOnAppend()) {
          return true;
        }
        RETURN_IF_FAIL(right_cache_->ResetCursor());
        cur_right_chunk_.Reset();
        cur_right_idx_ = 0;
        cur_right_gidx_ = 0;
        right_cursor_needs_reseek_ = false;
        right_phase_ = RightScanPhase::kReplayCache;
      } else if (!right_stream_eof_) {
        cur_right_chunk_.Reset();
        cur_right_idx_ = 0;
        right_phase_ = RightScanPhase::kStreamRight;
      } else {
        EmitUnmatchedLeftRow(out);
        has_cur_left_ = false;
        continue;
      }
    }

    if (right_phase_ == RightScanPhase::kReplayCache) {
      if (right_cursor_needs_reseek_) {
        if (!out->Empty()) {
          return true;
        }
        RETURN_IF_FAIL(right_cache_->SeekToRow(
            cur_right_gidx_, &cur_right_chunk_, &cur_right_idx_, nullptr));
        right_cursor_needs_reseek_ = false;
      }
      bool short_circuited = false;
      bool cache_exhausted = false;
      size_t replay_evals = 0;
      while (out->Size() < max_rows) {
        if ((++replay_evals & 1023U) == 0) {
          RETURN_IF_FAIL(CheckPipelineCancel(ctx));
        }
        if (cur_right_idx_ >= cur_right_chunk_.Size()) {
          if (!out->Empty() && right_cache_->Spilled()) {
            return true;
          }
          cur_right_chunk_.Reset();
          cur_right_idx_ = 0;
          StatusOr<bool> got = right_cache_->NextChunk(&cur_right_chunk_);
          if (!got.HasValue()) {
            right_cursor_needs_reseek_ = true;
            return got.GetStatus();
          }
          if (!got.Value()) {
            cache_exhausted = true;
            break;
          }
        }
        const Row rr = cur_right_chunk_.RowAt(cur_right_idx_++);
        ++cur_right_gidx_;
        ASSIGN_OR_RETURN(bool, ok, PairPasses(cur_left_row_, rr));
        if (!ok) {
          continue;
        }
        if (kind == JoinKind::kSingle && ++cur_left_matches_ > 1) {
          return StatusError(StatusCode::kInvalidArgument,
                             "single join matched more than once");
        }
        cur_left_matched_ = true;
        if (semi) {
          out->Append(cur_left_row_, cur_left_pos_);
          short_circuited = true;
          break;
        }
        if (anti) {
          short_circuited = true;
          break;
        }
        if (mark) {
          out->Append(cur_left_row_ + Row({Value(int64_t{1})}), cur_left_pos_);
          short_circuited = true;
          break;
        }
        out->Append(cur_left_row_ + rr, cur_left_pos_);
      }
      if (short_circuited) {
        has_cur_left_ = false;
        right_phase_ = RightScanPhase::kIdle;
      } else if (cache_exhausted) {
        if (!right_stream_eof_) {
          cur_right_chunk_.Reset();
          cur_right_idx_ = 0;
          right_phase_ = RightScanPhase::kStreamRight;
        } else {
          EmitUnmatchedLeftRow(out);
          has_cur_left_ = false;
          right_phase_ = RightScanPhase::kIdle;
        }
      }
      continue;
    }

    if (right_phase_ == RightScanPhase::kStreamRight) {
      RETURN_IF_FAIL(EnsureRightOpened(ctx));
      bool done_left_row = false;
      size_t stream_evals = 0;
      while (out->Size() < max_rows) {
        if ((++stream_evals & 1023U) == 0) {
          RETURN_IF_FAIL(CheckPipelineCancel(ctx));
        }
        if (cur_right_idx_ >= cur_right_chunk_.Size()) {
          if (!out->Empty() && right_cache_->WillSpillOnAppend()) {
            return true;
          }
          cur_right_chunk_.Reset();
          cur_right_idx_ = 0;
          const size_t pull_cap =
              !cross_ctx_->residual
                  ? std::max<size_t>(1,
                                     std::min<size_t>(kDefaultVectorSize,
                                                      max_rows - out->Size()))
                  : kDefaultVectorSize;
          ASSIGN_OR_RETURN(
              bool, got,
              PullStreamChunk(ctx, right_.source.get(), right_.operators,
                              &cur_right_chunk_, pull_cap, &right_stream_eof_));
          if (!got || cur_right_chunk_.Empty()) {
            right_stream_eof_ = true;
            done_left_row = true;
            break;
          }
          // Cache this right chunk for any subsequent left rows. If we already
          // know left is at EOF with no buffered left rows remaining, skip
          // caching since no future left row will ever replay it.
          const bool last_left_row =
              left_eof_ && in_left_idx_ >= in_left_chunk_.Size();
          if (!last_left_row) {
            RETURN_IF_FAIL(right_cache_->AppendChunk(cur_right_chunk_));
          }
        }
        const Row rr = cur_right_chunk_.RowAt(cur_right_idx_++);
        ASSIGN_OR_RETURN(bool, ok, PairPasses(cur_left_row_, rr));
        if (!ok) {
          continue;
        }
        if (kind == JoinKind::kSingle && ++cur_left_matches_ > 1) {
          return StatusError(StatusCode::kInvalidArgument,
                             "single join matched more than once");
        }
        cur_left_matched_ = true;
        if (semi) {
          out->Append(cur_left_row_, cur_left_pos_);
          done_left_row = true;
          break;
        }
        if (anti) {
          done_left_row = true;
          break;
        }
        if (mark) {
          out->Append(cur_left_row_ + Row({Value(int64_t{1})}), cur_left_pos_);
          done_left_row = true;
          break;
        }
        out->Append(cur_left_row_ + rr, cur_left_pos_);
      }
      if (done_left_row) {
        EmitUnmatchedLeftRow(out);
        has_cur_left_ = false;
        right_phase_ = RightScanPhase::kIdle;
      }
      continue;
    }
  }

  return !out->Empty();
}

std::string OocLazyCrossJoinSource::Describe() const {
  if (!cross_ctx_->residual && cross_ctx_->kind == JoinKind::kInner &&
      !cross_ctx_->prefer_bnl) {
    return "CrossJoin";
  }
  return "BatchNestedLoopJoin";
}

void OocLazyCrossJoinSource::DumpExplain(std::ostream& out, int indent) const {
  const std::string pad(static_cast<size_t>(std::max(0, indent)), ' ');
  if (!cross_ctx_->residual && cross_ctx_->kind == JoinKind::kInner &&
      !cross_ctx_->prefer_bnl) {
    out << pad << "CrossJoin:\n";
  } else {
    out << pad
        << "BatchNestedLoopJoin(block_size=" << cross_ctx_->block_size_hint
        << ", kind=" << static_cast<int>(cross_ctx_->kind) << ")\n";
  }
  DumpStreamChain(out, indent + 2, /*is_dump=*/true, left_.source,
                  left_.operators);
  DumpStreamChain(out, indent + 2, /*is_dump=*/true, right_.source,
                  right_.operators);
}

// --- 4. OocRecursiveCteSource ---

namespace {

StatusOr<relational_detail::Relation> ExecuteSubqueryWithContext(
    PipelineContext* ctx, TransactionContext& txn,
    const SelectStatement& statement, const relational_detail::Scope* outer,
    const relational_detail::CteMap& inherited_ctes) {
  if (ctx != nullptr && ctx->subquery_executor) {
    return ctx->subquery_executor(txn, statement, outer, inherited_ctes);
  }
  return relational_detail::ExecuteQuery(txn, statement, outer, inherited_ctes);
}

}  // namespace

OocRecursiveCteSource::OocRecursiveCteSource(
    std::string cte_name, std::shared_ptr<const SelectStatement> body,
    std::optional<RecursiveDepthSpec> depth_spec, Schema output_schema)
    : cte_name_(std::move(cte_name)),
      body_(std::move(body)),
      depth_spec_(std::move(depth_spec)),
      output_schema_(std::move(output_schema)) {}

OocRecursiveCteSource::~OocRecursiveCteSource() {
  pending_chunk_.Reset();
  result_store_.reset();
}

Status OocRecursiveCteSource::Open(PipelineContext* ctx) {
  pending_chunk_.Reset();
  pending_offset_ = 0;
  if (initialized_ && result_store_ != nullptr) {
    return result_store_->ResetCursor();
  }
  initialized_ = false;
  const size_t budget =
      std::max<size_t>(kMinJoinMemBudget, ctx->OperatorBudgetBytes());
  SpillableStore::Options res_opts;
  res_opts.spill_store = &ctx->spill_store;
  res_opts.memory_budget_bytes = budget / 2;
  res_opts.grant = &ctx->grant;
  res_opts.force_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
  result_store_ = std::make_unique<SpillableStore>(res_opts);

  if (!body_) {
    RETURN_IF_FAIL(result_store_->Seal());
    initialized_ = true;
    return Status::kSuccess;
  }

  constexpr size_t kMaxIterations = 1024;
  constexpr size_t kMaxRows = 10'000'000;

  if (body_->UnionAll().empty() ||
      (!depth_spec_.has_value() &&
       !StatementReferencesCte(*body_, cte_name_))) {
    // An anchor without recursive terms is an ordinary finite query. Only
    // rows inserted into the recursive work table count toward kMaxRows.
    ASSIGN_OR_RETURN(
        relational_detail::Relation, executed,
        ExecuteSubqueryWithContext(ctx, *ctx->txn, *body_, nullptr, {}));
    Status store_st = Status::kSuccess;
    size_t row_iter = 0;
    RETURN_IF_FAIL(executed.ForEachRow([&](const Row& r) {
      if (store_st == Status::kSuccess) {
        if ((row_iter++ & 4095U) == 0) {
          store_st = CheckPipelineCancel(ctx);
          if (!store_st.ok()) {
            return;
          }
        }
        store_st = result_store_->AppendRow(r);
      }
    }));
    RETURN_IF_FAIL(store_st);
    RETURN_IF_FAIL(result_store_->Seal());
    RETURN_IF_FAIL(result_store_->ResetCursor());
    initialized_ = true;
    return Status::kSuccess;
  }

  const bool use_grouped_tree =
      body_->GetSetOperationTree() != nullptr &&
      body_->GetSetOperationTree()->grouped &&
      body_->GetSetOperationTree()->first != nullptr &&
      !StatementReferencesCte(*body_->GetSetOperationTree()->first, cte_name_);
  const std::vector<std::shared_ptr<SelectStatement>>& union_branches =
      use_grouped_tree ? body_->GetSetOperationTree()->branches
                       : body_->UnionAll();

  const std::vector<SetOperationKind>& raw_kinds =
      use_grouped_tree ? body_->GetSetOperationTree()->kinds
                       : body_->SetOperationKinds();
  const SetOperationKind default_kind = body_->UnionDistinct()
                                            ? SetOperationKind::kUnion
                                            : SetOperationKind::kUnionAll;
  bool any_union_distinct = body_->UnionDistinct();
  for (size_t i = 0; i < union_branches.size(); ++i) {
    const SetOperationKind kind =
        i < raw_kinds.size() ? raw_kinds[i] : default_kind;
    if (kind != SetOperationKind::kUnionAll &&
        kind != SetOperationKind::kUnion) {
      return StatusError(StatusCode::kInvalidArgument,
                         "recursive CTE " + cte_name_ +
                             " only supports UNION ALL and UNION DISTINCT");
    }
    if (kind == SetOperationKind::kUnion) {
      any_union_distinct = true;
    }
  }

  std::vector<SetOperationMatch> term_matches;
  term_matches.reserve(union_branches.size());
  for (size_t i = 0; i < union_branches.size(); ++i) {
    if (use_grouped_tree) {
      const auto& tree_matches = body_->GetSetOperationTree()->matches;
      if (i < tree_matches.size() &&
          (body_->HasExplicitMatches() || tree_matches[i].by_name ||
           tree_matches[i].corresponding || !tree_matches[i].columns.empty())) {
        term_matches.push_back(tree_matches[i]);
      } else {
        SetOperationMatch fallback;
        fallback.by_name = body_->UnionByName();
        term_matches.push_back(fallback);
      }
    } else {
      term_matches.push_back(body_->MatchFor(i));
    }
  }
  const bool any_name_matching = std::ranges::any_of(
      term_matches,
      [](const SetOperationMatch& m) { return m.by_name || m.corresponding; });
  if (any_name_matching) {
    // BY NAME / CORRESPONDING alignment: stream fixed-point result directly
    // into SpillableStore so output buffering still obeys O(B_op).
    const RecursiveDepthSpec* dspec =
        depth_spec_.has_value() ? &depth_spec_.value() : nullptr;
    ASSIGN_OR_RETURN(relational_detail::Relation, executed,
                     relational_detail::ExecuteRecursiveCte(
                         *ctx->txn, cte_name_, *body_, nullptr, {}, dspec));
    Status store_st = Status::kSuccess;
    size_t row_iter = 0;
    RETURN_IF_FAIL(executed.ForEachRow([&](const Row& r) {
      if (store_st == Status::kSuccess) {
        if ((row_iter++ & 4095U) == 0) {
          store_st = CheckPipelineCancel(ctx);
          if (!store_st.ok()) {
            return;
          }
        }
        store_st = result_store_->AppendRow(r);
      }
    }));
    RETURN_IF_FAIL(store_st);
    RETURN_IF_FAIL(result_store_->Seal());
    RETURN_IF_FAIL(result_store_->ResetCursor());
    initialized_ = true;
    return Status::kSuccess;
  }

  // Standard positional WITH RECURSIVE: keep OOC delta & sorted OOC reached
  // set!
  SelectStatement anchor =
      use_grouped_tree ? *body_->GetSetOperationTree()->first : *body_;
  if (!use_grouped_tree) {
    anchor.ClearUnionAll();
    anchor.SetOrderBy({});
    anchor.SetLimit(std::nullopt);
    anchor.SetOffset(0);
  }
  ASSIGN_OR_RETURN(
      relational_detail::Relation, anchor_res,
      ExecuteSubqueryWithContext(ctx, *ctx->txn, anchor, nullptr, {}));
  RETURN_IF_FAIL(anchor_res.FinishSpill());

  const bool track_depth = depth_spec_.has_value();
  const bool distinct = any_union_distinct;
  Schema work_schema = anchor_res.schema;
  if (track_depth) {
    work_schema = work_schema +
                  Schema("", {Column(depth_spec_->column, ValueType::kInt64)});
  }
  const size_t working_cols = anchor_res.schema.ColumnCount();
  std::vector<ValueType> column_types;
  column_types.reserve(working_cols);
  for (size_t i = 0; i < working_cols; ++i) {
    column_types.push_back(work_schema.GetColumn(i).Type());
  }
  auto adopt_column_type = [&](size_t col_idx, ValueType resolved) {
    column_types[col_idx] = resolved;
    std::vector<Column> cols;
    cols.reserve(work_schema.ColumnCount());
    for (size_t i = 0; i < work_schema.ColumnCount(); ++i) {
      Column col = work_schema.GetColumn(i);
      if (i == col_idx) {
        col.SetType(resolved);
      }
      cols.push_back(std::move(col));
    }
    work_schema = Schema(work_schema.Name(), std::move(cols));
    if (col_idx < output_schema_.ColumnCount() &&
        output_schema_.GetColumn(col_idx).Type() == ValueType::kNull) {
      std::vector<Column> out_cols;
      out_cols.reserve(output_schema_.ColumnCount());
      for (size_t i = 0; i < output_schema_.ColumnCount(); ++i) {
        Column col = output_schema_.GetColumn(i);
        if (i == col_idx) {
          col.SetType(resolved);
        }
        out_cols.push_back(std::move(col));
      }
      output_schema_ = Schema(output_schema_.Name(), std::move(out_cols));
    }
  };

  // Deduplication state: `WorkTableIndex` up to `seen_budget`, spilling into
  // sorted SpillSegmentId (`reached_seg`) + ExternalSorter anti-join merge.
  const size_t seen_budget = std::max<size_t>(kMinJoinMemBudget, budget / 2);
  const size_t seen_refill =
      std::min<size_t>(QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes,
                       std::max<size_t>(65536, seen_budget / 2));
  QueryMemoryGrant::LocalBatchCache seen_cache(&ctx->grant, seen_refill);
  QueryMemoryGrant::LocalBatchCache delta_cache(&ctx->grant, seen_refill);
  size_t cur_delta_bytes = 0;
  size_t next_delta_bytes = 0;
  bool spilled_seen = false;
  relational_detail::WorkTableIndex work_index(/*count_stats=*/true);
  size_t mem_seen_bytes = 0;
  SpillSegmentId reached_seg = kInvalidSpillSegmentId;
  std::vector<bool> col_has_ci(working_cols, false);
  if (distinct) {
    RETURN_IF_FAIL(anchor_res.ForEachRow([&](const Row& r) {
      for (size_t c = 0; c < working_cols && c < r.values_.size(); ++c) {
        if (!r.values_[c].IsNull() && r.values_[c].IsCaseInsensitive()) {
          col_has_ci[c] = true;
        }
      }
    }));
  }

  auto build_dedup_keys = [&]() -> StatusOr<std::vector<OocSortKey>> {
    std::vector<OocSortKey> keys;
    keys.reserve(working_cols);
    for (size_t c = 0; c < working_cols; ++c) {
      if (c > std::numeric_limits<slot_t>::max()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "sort key column index out of range");
      }
      keys.push_back(
          OocSortKey{.column_index = static_cast<slot_t>(c),
                     .collation = (c < col_has_ci.size() && col_has_ci[c])
                                      ? Collation::kCaseInsensitive
                                      : Collation::kNone});
    }
    return keys;
  };

  auto spill_reached_from_mem = [&]() -> Status {
    if (spilled_seen) {
      return Status::kSuccess;
    }
    spilled_seen = true;
    seen_cache.ReleaseAll();
    if (work_index.size() == 0) {
      work_index = relational_detail::WorkTableIndex(/*count_stats=*/true);
      mem_seen_bytes = 0;
      return Status::kSuccess;
    }
    ASSIGN_OR_RETURN(std::vector<OocSortKey>, keys, build_dedup_keys());
    ExternalSorter::Options sopts;
    sopts.spill_store = &ctx->spill_store;
    sopts.memory_budget_bytes = seen_budget;
    sopts.grant = &ctx->grant;
    sopts.register_consumer_guard = false;
    sopts.keys = std::move(keys);
    sopts.force_spill = true;
    ExternalSorter sorter(std::move(sopts));
    std::optional<Status> add_error;
    work_index.ForEachRow([&](const Row& r) {
      if (!add_error.has_value()) {
        Status st = sorter.AddRow(r);
        if (st != Status::kSuccess) {
          add_error = std::move(st);
        }
      }
    });
    if (add_error.has_value()) {
      return *add_error;
    }
    work_index = relational_detail::WorkTableIndex(/*count_stats=*/true);
    mem_seen_bytes = 0;
    RETURN_IF_FAIL(sorter.Finish());

    SpillSegmentWriter w(&ctx->spill_store, SpillStore::kBlockSize);
    std::vector<Row> blk;
    std::string scratch;
    Row row;
    size_t spill_iter = 0;
    while (true) {
      if ((spill_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(CheckPipelineCancel(ctx));
      }
      ASSIGN_OR_RETURN(bool, got, sorter.NextRow(&row));
      if (!got) {
        break;
      }
      blk.push_back(std::move(row));
      if (blk.size() >= 128) {
        RETURN_IF_FAIL(WriteRowBlock(&w, blk, &scratch));
        blk.clear();
      }
    }
    if (!blk.empty()) {
      RETURN_IF_FAIL(WriteRowBlock(&w, blk, &scratch));
    }
    ASSIGN_OR_RETURN(SpillSegmentId, id, w.Finish(true));
    reached_seg = id;
    return Status::kSuccess;
  };

  auto accept_mem_seen = [&](const Row& payload) -> StatusOr<bool> {
    if (!distinct) {
      return true;
    }
    if (!spilled_seen && ProcessMemoryBudget::Global().AlwaysSpillEnabled()) {
      RETURN_IF_FAIL(spill_reached_from_mem());
    }
    if (!spilled_seen) {
      // Dedup against the resident set first: a repeat row is rejected
      // without charging the budget.
      if (work_index.Contains(payload)) {
        return false;
      }
      const size_t add = EstimateRowMemoryBytes(payload) + 32;
      // Include the first row: a single large row can exceed the budget on
      // its own and must spill immediately rather than stay resident.
      // Decide the spill BEFORE inserting: `spill_reached_from_mem` writes
      // every resident row into `reached_seg`, and a row present in both
      // `reached_seg` and the candidate sorter is anti-joined out of the
      // output and the next delta by `merge_spilled_candidates`.
      if (WillAddExceed(mem_seen_bytes, add, seen_budget) ||
          !seen_cache.Reserve(add)) {
        RETURN_IF_FAIL(spill_reached_from_mem());
        return true;  // Deferred to ExternalSorter merge anti-join.
      }
      bool inserted = false;
      RETURN_IF_FAIL(RunAllocSafeWithRollback(
          [&]() {
            inserted = work_index.Insert(payload);
            return Status::kSuccess;
          },
          [&]() { seen_cache.Release(add); },
          "recursive CTE work index allocation failed"));
      if (!inserted) {
        seen_cache.Release(add);
        // Insert returns false when the index already held this peer; the
        // Contains check above normally catches that first.
        return false;
      }
      // Insert just stored a new row (with its own copy), so account for its
      // approximate footprint here.
      mem_seen_bytes += add;
      return true;
    }
    return true;  // Deferred to ExternalSorter merge anti-join when spilled.
  };

  size_t total_emitted = 0;
  auto count_work_row = [&]() -> Status {
    if (total_emitted == kMaxRows) {
      return StatusError(
          StatusCode::kInvalidArgument,
          "recursive CTE " + cte_name_ + " exceeded the row budget");
    }
    ++total_emitted;
    return Status::kSuccess;
  };

  auto merge_spilled_candidates =
      [&](ExternalSorter* cand_sorter, int64_t row_depth,
          relational_detail::Relation* next_delta, size_t* target_delta_bytes,
          uint64_t* next_count) -> Status {
    RETURN_IF_FAIL(cand_sorter->Finish());
    SpillSegmentWriter merged_w(&ctx->spill_store, SpillStore::kBlockSize);
    std::vector<Row> wblk;
    std::string wscratch;
    auto push_reached = [&](Row&& r) -> Status {
      wblk.push_back(std::move(r));
      if (wblk.size() >= 128) {
        RETURN_IF_FAIL(WriteRowBlock(&merged_w, wblk, &wscratch));
        wblk.clear();
      }
      return Status::kSuccess;
    };

    std::unique_ptr<SpillSegmentReader> rdr;
    std::optional<RowBlockStreamReader> rstream;
    bool r_valid = false;
    Row r_cur;
    auto adv_reached = [&]() -> Status {
      if (!rstream.has_value()) {
        r_valid = false;
        return Status::kSuccess;
      }
      ASSIGN_OR_RETURN(bool, got, rstream->NextRow(&r_cur));
      r_valid = got;
      return Status::kSuccess;
    };
    if (reached_seg != kInvalidSpillSegmentId) {
      rdr = std::make_unique<SpillSegmentReader>(&ctx->spill_store, reached_seg,
                                                 SpillStore::kBlockSize);
      RETURN_IF_FAIL(rdr->Open());
      rstream.emplace(rdr.get());
      RETURN_IF_FAIL(adv_reached());
    }

    auto cmp_rows = [&](const Row& a, const Row& b) {
      for (size_t c = 0; c < working_cols; ++c) {
        const Collation col = (c < col_has_ci.size() && col_has_ci[c])
                                  ? Collation::kCaseInsensitive
                                  : Collation::kNone;
        const SortKeyOrder ord(true, true, col);
        const int cm = ord.Compare(a[c], b[c]);
        if (cm != 0) {
          return cm;
        }
      }
      return 0;
    };

    Row cand;
    bool c_valid = false;
    Row prev_cand;
    bool have_prev_cand = false;
    auto adv_cand = [&]() -> Status {
      while (true) {
        ASSIGN_OR_RETURN(bool, got, cand_sorter->NextRow(&cand));
        if (!got) {
          c_valid = false;
          return Status::kSuccess;
        }
        if (have_prev_cand && cmp_rows(prev_cand, cand) == 0) {
          continue;
        }
        prev_cand = cand;
        have_prev_cand = true;
        c_valid = true;
        return Status::kSuccess;
      }
    };
    RETURN_IF_FAIL(adv_cand());

    size_t merge_iter = 0;
    while (c_valid && r_valid) {
      if ((merge_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(CheckPipelineCancel(ctx));
      }
      const int cm = cmp_rows(cand, r_cur);
      if (cm == 0) {
        RETURN_IF_FAIL(push_reached(std::move(r_cur)));
        r_cur = Row();
        RETURN_IF_FAIL(adv_reached());
        RETURN_IF_FAIL(adv_cand());
      } else if (cm < 0) {
        RETURN_IF_FAIL(count_work_row());
        Row stored = cand;
        if (track_depth) {
          stored.values_.emplace_back(row_depth);
        }
        RETURN_IF_FAIL(AddDeltaRelationRow(
            next_delta, stored, target_delta_bytes, &delta_cache, seen_budget));
        if (!track_depth || (row_depth >= depth_spec_->lower &&
                             row_depth <= depth_spec_->upper)) {
          RETURN_IF_FAIL(result_store_->AppendRow(stored));
        }
        ++(*next_count);
        RETURN_IF_FAIL(push_reached(std::move(cand)));
        cand = Row();
        RETURN_IF_FAIL(adv_cand());
      } else {
        RETURN_IF_FAIL(push_reached(std::move(r_cur)));
        r_cur = Row();
        RETURN_IF_FAIL(adv_reached());
      }
    }
    while (c_valid) {
      if ((merge_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(CheckPipelineCancel(ctx));
      }
      RETURN_IF_FAIL(count_work_row());
      Row stored = cand;
      if (track_depth) {
        stored.values_.emplace_back(row_depth);
      }
      RETURN_IF_FAIL(AddDeltaRelationRow(next_delta, stored, target_delta_bytes,
                                         &delta_cache, seen_budget));
      if (!track_depth || (row_depth >= depth_spec_->lower &&
                           row_depth <= depth_spec_->upper)) {
        RETURN_IF_FAIL(result_store_->AppendRow(stored));
      }
      ++(*next_count);
      RETURN_IF_FAIL(push_reached(std::move(cand)));
      cand = Row();
      RETURN_IF_FAIL(adv_cand());
    }
    while (r_valid) {
      if ((merge_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(CheckPipelineCancel(ctx));
      }
      RETURN_IF_FAIL(push_reached(std::move(r_cur)));
      r_cur = Row();
      RETURN_IF_FAIL(adv_reached());
    }
    if (!wblk.empty()) {
      RETURN_IF_FAIL(WriteRowBlock(&merged_w, wblk, &wscratch));
    }
    ASSIGN_OR_RETURN(SpillSegmentId, new_reached, merged_w.Finish(true));
    if (reached_seg != kInvalidSpillSegmentId) {
      ctx->spill_store.DropSegment(reached_seg);
    }
    reached_seg = new_reached;
    return Status::kSuccess;
  };

  auto cleanup_reached = [&]() {
    if (reached_seg != kInvalidSpillSegmentId) {
      ctx->spill_store.DropSegment(reached_seg);
      reached_seg = kInvalidSpillSegmentId;
    }
    delta_cache.ReleaseAll();
    seen_cache.ReleaseAll();
    cur_delta_bytes = 0;
    next_delta_bytes = 0;
  };

  auto delta = std::make_shared<relational_detail::Relation>(
      ctx->txn->execution_runtime());
  delta->schema = work_schema;
  std::unique_ptr<ExternalSorter> anchor_sorter;
  auto ensure_anchor_sorter = [&]() -> Status {
    if (anchor_sorter != nullptr) {
      return Status::kSuccess;
    }
    ASSIGN_OR_RETURN(std::vector<OocSortKey>, keys, build_dedup_keys());
    ExternalSorter::Options sopts;
    sopts.spill_store = &ctx->spill_store;
    sopts.memory_budget_bytes = seen_budget;
    sopts.grant = &ctx->grant;
    sopts.register_consumer_guard = false;
    sopts.keys = std::move(keys);
    sopts.force_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
    anchor_sorter = std::make_unique<ExternalSorter>(std::move(sopts));
    return Status::kSuccess;
  };

  Status anchor_st = Status::kSuccess;
  size_t anchor_row_iter = 0;
  Status anchor_iter_st = anchor_res.ForEachRow([&](const Row& r) {
    if (anchor_st != Status::kSuccess) {
      return;
    }
    anchor_st = [&]() -> Status {
      if ((anchor_row_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(CheckPipelineCancel(ctx));
      }
      for (size_t i = 0; i < column_types.size() && i < r.values_.size(); ++i) {
        if (column_types[i] == ValueType::kNull && !r.values_[i].IsNull()) {
          adopt_column_type(i, r.values_[i].type);
          delta->schema = work_schema;
        }
      }
      if (distinct) {
        if (!spilled_seen) {
          ASSIGN_OR_RETURN(bool, accepted, accept_mem_seen(r));
          if (!accepted) {
            return Status::kSuccess;
          }
          if (spilled_seen) {
            RETURN_IF_FAIL(ensure_anchor_sorter());
            return anchor_sorter->AddRow(r);
          }
        } else {
          RETURN_IF_FAIL(ensure_anchor_sorter());
          return anchor_sorter->AddRow(r);
        }
      }
      RETURN_IF_FAIL(count_work_row());
      Row stored = r;
      if (track_depth) {
        stored.values_.emplace_back(int64_t{0});
      }
      RETURN_IF_FAIL(AddDeltaRelationRow(delta.get(), stored, &cur_delta_bytes,
                                         &delta_cache, seen_budget));
      if (!track_depth ||
          (depth_spec_->lower <= 0 && 0 <= depth_spec_->upper)) {
        RETURN_IF_FAIL(result_store_->AppendRow(stored));
      }
      return Status::kSuccess;
    }();
  });
  if (anchor_st == Status::kSuccess) {
    anchor_st = anchor_iter_st;
  }

  std::vector<std::shared_ptr<SelectStatement>> anchor_branches;
  std::vector<std::shared_ptr<SelectStatement>> recursive_branches;
  for (const auto& branch_stmt : union_branches) {
    if (!branch_stmt) {
      continue;
    }
    if (StatementReferencesCte(*branch_stmt, cte_name_)) {
      recursive_branches.push_back(branch_stmt);
    } else {
      anchor_branches.push_back(branch_stmt);
    }
  }
  for (const auto& branch_stmt : anchor_branches) {
    if (anchor_st != Status::kSuccess) {
      break;
    }
    StatusOr<relational_detail::Relation> branch_or =
        ExecuteSubqueryWithContext(ctx, *ctx->txn, *branch_stmt, nullptr, {});
    if (!branch_or.HasValue()) {
      anchor_st = branch_or.GetStatus();
      break;
    }
    relational_detail::Relation branch = branch_or.MoveValue();
    Status br_iter_st = branch.ForEachRow([&](const Row& row) {
      if (anchor_st != Status::kSuccess) {
        return;
      }
      anchor_st = [&]() -> Status {
        if (row.Count() != working_cols) {
          return StatusError(StatusCode::kInvalidArgument,
                             "recursive CTE " + cte_name_ + " term produces " +
                                 std::to_string(row.Count()) +
                                 " columns but the working table reads " +
                                 std::to_string(working_cols));
        }
        Row coerced;
        coerced.values_.reserve(working_cols + (track_depth ? 1U : 0U));
        for (size_t out_col = 0; out_col < working_cols; ++out_col) {
          Value cell = row.values_[out_col];
          if (!cell.IsNull()) {
            const ValueType target_type = column_types[out_col];
            if (target_type == ValueType::kNull) {
              adopt_column_type(out_col, cell.type);
              delta->schema = work_schema;
            } else if (cell.type != target_type) {
              if (target_type == ValueType::kDouble &&
                  cell.type == ValueType::kInt64) {
                cell = Value(cell.IsUnsigned()
                                 ? static_cast<double>(static_cast<uint64_t>(
                                       cell.value.int_value))
                                 : static_cast<double>(cell.value.int_value));
              } else if (target_type == ValueType::kDate &&
                         cell.type == ValueType::kVarChar) {
                ASSIGN_OR_RETURN(Value, date_val,
                                 Value::TryDate(cell.value.varchar_value));
                cell = std::move(date_val);
              } else if (target_type == ValueType::kVarChar &&
                         (cell.type == ValueType::kInt64 ||
                          cell.type == ValueType::kDouble ||
                          cell.type == ValueType::kDate)) {
                cell = Value(cell.AsString());
              } else {
                return StatusError(
                    StatusCode::kInvalidArgument,
                    "recursive CTE " + cte_name_ + " column " +
                        work_schema.GetColumn(out_col).Name().name +
                        " type mismatch: cannot coerce recursive term value "
                        "to anchor type");
              }
            }
          }
          coerced.values_.push_back(std::move(cell));
        }
        if (distinct) {
          if (!spilled_seen) {
            ASSIGN_OR_RETURN(bool, accepted, accept_mem_seen(coerced));
            if (!accepted) {
              return Status::kSuccess;
            }
            if (spilled_seen) {
              RETURN_IF_FAIL(ensure_anchor_sorter());
              return anchor_sorter->AddRow(coerced);
            }
          } else {
            RETURN_IF_FAIL(ensure_anchor_sorter());
            return anchor_sorter->AddRow(coerced);
          }
        }
        RETURN_IF_FAIL(count_work_row());
        Row stored = std::move(coerced);
        if (track_depth) {
          stored.values_.emplace_back(int64_t{0});
        }
        RETURN_IF_FAIL(AddDeltaRelationRow(
            delta.get(), stored, &cur_delta_bytes, &delta_cache, seen_budget));
        if (!track_depth ||
            (depth_spec_->lower <= 0 && 0 <= depth_spec_->upper)) {
          RETURN_IF_FAIL(result_store_->AppendRow(stored));
        }
        return Status::kSuccess;
      }();
    });
    if (anchor_st == Status::kSuccess) {
      anchor_st = br_iter_st;
    }
  }
  if (anchor_st == Status::kSuccess && spilled_seen &&
      anchor_sorter != nullptr) {
    uint64_t anchor_merged = 0;
    anchor_st = merge_spilled_candidates(anchor_sorter.get(), 0, delta.get(),
                                         &cur_delta_bytes, &anchor_merged);
  }
  if (anchor_st != Status::kSuccess) {
    cleanup_reached();
    return anchor_st;
  }
  if (const Status status = delta->FinishSpill(); status != Status::kSuccess) {
    cleanup_reached();
    return status;
  }

  bool converged = recursive_branches.empty();
  for (size_t iteration = 0; !converged && iteration < kMaxIterations;
       ++iteration) {
    if (const Status cancel_st = CheckPipelineCancel(ctx); !cancel_st.ok()) {
      cleanup_reached();
      return cancel_st;
    }
    if (delta->TotalRows() == 0) {
      converged = true;
      break;
    }
    const int64_t row_depth = static_cast<int64_t>(iteration) + 1;
    if (track_depth && row_depth > depth_spec_->upper) {
      converged = true;
      break;
    }

    relational_detail::CteMap loop_ctes;
    loop_ctes[cte_name_] = delta;
    if (auto* runtime = ctx->txn->execution_runtime()) {
      runtime->uncorrelated_results.clear();
      runtime->uncorrelated_results_by_fingerprint.clear();
      runtime->cte_subquery_results.clear();
      runtime->uncorrelated_key_memo.clear();
      runtime->uncorrelated_membership_by_node.clear();
      runtime->uncorrelated_scalar_by_node.clear();
      runtime->shared_exists_builds.clear();
      runtime->shared_exists_retained_rows = 0;
      runtime->correlated_indexes.clear();
    }

    auto next_delta = std::make_shared<relational_detail::Relation>(
        ctx->txn->execution_runtime());
    next_delta->schema = work_schema;
    std::unique_ptr<ExternalSorter> cand_sorter;
    auto ensure_cand_sorter = [&]() -> Status {
      if (cand_sorter != nullptr) {
        return Status::kSuccess;
      }
      ASSIGN_OR_RETURN(std::vector<OocSortKey>, keys, build_dedup_keys());
      ExternalSorter::Options sopts;
      sopts.spill_store = &ctx->spill_store;
      sopts.memory_budget_bytes = seen_budget;
      sopts.grant = &ctx->grant;
      sopts.register_consumer_guard = false;
      sopts.keys = std::move(keys);
      sopts.force_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
      cand_sorter = std::make_unique<ExternalSorter>(std::move(sopts));
      return Status::kSuccess;
    };

    auto promote_ci_if_needed =
        [&](const relational_detail::Relation& rel) -> Status {
      if (!distinct) {
        return Status::kSuccess;
      }
      bool promoted = false;
      RETURN_IF_FAIL(rel.ForEachRow([&](const Row& r) {
        for (size_t c = 0; c < working_cols && c < r.values_.size(); ++c) {
          if (!col_has_ci[c] && !r.values_[c].IsNull() &&
              r.values_[c].IsCaseInsensitive()) {
            col_has_ci[c] = true;
            promoted = true;
          }
        }
      }));
      if (!promoted) {
        return Status::kSuccess;
      }
      if (cand_sorter != nullptr) {
        RETURN_IF_FAIL(cand_sorter->Finish());
        ASSIGN_OR_RETURN(std::vector<OocSortKey>, keys, build_dedup_keys());
        ExternalSorter::Options sopts;
        sopts.spill_store = &ctx->spill_store;
        sopts.memory_budget_bytes = seen_budget;
        sopts.grant = &ctx->grant;
        sopts.register_consumer_guard = false;
        sopts.keys = std::move(keys);
        sopts.force_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
        auto resorted = std::make_unique<ExternalSorter>(std::move(sopts));
        Row rr;
        size_t resort_iter = 0;
        while (true) {
          if ((resort_iter++ & 4095U) == 0) {
            RETURN_IF_FAIL(CheckPipelineCancel(ctx));
          }
          ASSIGN_OR_RETURN(bool, got, cand_sorter->NextRow(&rr));
          if (!got) {
            break;
          }
          RETURN_IF_FAIL(resorted->AddRow(std::move(rr)));
        }
        cand_sorter = std::move(resorted);
      }
      if (reached_seg != kInvalidSpillSegmentId) {
        ASSIGN_OR_RETURN(std::vector<OocSortKey>, keys, build_dedup_keys());
        ExternalSorter::Options sopts;
        sopts.spill_store = &ctx->spill_store;
        sopts.memory_budget_bytes = seen_budget;
        sopts.grant = &ctx->grant;
        sopts.register_consumer_guard = false;
        sopts.keys = std::move(keys);
        sopts.force_spill = true;
        ExternalSorter resort(std::move(sopts));
        {
          SpillSegmentReader rdr(&ctx->spill_store, reached_seg,
                                 SpillStore::kBlockSize);
          RETURN_IF_FAIL(rdr.Open());
          RowBlockStreamReader stream(&rdr);
          Row rr;
          size_t read_iter = 0;
          while (true) {
            if ((read_iter++ & 4095U) == 0) {
              RETURN_IF_FAIL(CheckPipelineCancel(ctx));
            }
            ASSIGN_OR_RETURN(bool, got, stream.NextRow(&rr));
            if (!got) {
              break;
            }
            RETURN_IF_FAIL(resort.AddRow(std::move(rr)));
          }
        }
        ctx->spill_store.DropSegment(reached_seg);
        reached_seg = kInvalidSpillSegmentId;
        RETURN_IF_FAIL(resort.Finish());
        SpillSegmentWriter w(&ctx->spill_store, SpillStore::kBlockSize);
        std::vector<Row> out_blk;
        std::string scratch;
        Row rr;
        size_t write_iter = 0;
        while (true) {
          if ((write_iter++ & 4095U) == 0) {
            RETURN_IF_FAIL(CheckPipelineCancel(ctx));
          }
          ASSIGN_OR_RETURN(bool, got, resort.NextRow(&rr));
          if (!got) {
            break;
          }
          out_blk.push_back(std::move(rr));
          if (out_blk.size() >= 128) {
            RETURN_IF_FAIL(WriteRowBlock(&w, out_blk, &scratch));
            out_blk.clear();
          }
        }
        if (!out_blk.empty()) {
          RETURN_IF_FAIL(WriteRowBlock(&w, out_blk, &scratch));
        }
        ASSIGN_OR_RETURN(SpillSegmentId, new_id, w.Finish(true));
        reached_seg = new_id;
      }
      return Status::kSuccess;
    };

    uint64_t added_this_round = 0;
    for (const auto& branch_stmt : recursive_branches) {
      if (!branch_stmt) {
        continue;
      }
      StatusOr<relational_detail::Relation> branch_or =
          ExecuteSubqueryWithContext(ctx, *ctx->txn, *branch_stmt, nullptr,
                                     loop_ctes);
      if (!branch_or.HasValue()) {
        cleanup_reached();
        return branch_or.GetStatus();
      }
      relational_detail::Relation branch = branch_or.MoveValue();
      if (const Status pst = promote_ci_if_needed(branch);
          pst != Status::kSuccess) {
        cleanup_reached();
        return pst;
      }
      Status br_st = Status::kSuccess;
      size_t br_row_iter = 0;
      Status br_iter_st = branch.ForEachRow([&](const Row& row) {
        if (br_st != Status::kSuccess) {
          return;
        }
        br_st = [&]() -> Status {
          if ((br_row_iter++ & 4095U) == 0) {
            RETURN_IF_FAIL(CheckPipelineCancel(ctx));
          }
          if (row.Count() != working_cols) {
            return StatusError(StatusCode::kInvalidArgument,
                               "recursive CTE " + cte_name_ +
                                   " term produces " +
                                   std::to_string(row.Count()) +
                                   " columns but the working table reads " +
                                   std::to_string(working_cols));
          }
          Row coerced;
          coerced.values_.reserve(working_cols + (track_depth ? 1U : 0U));
          for (size_t out_col = 0; out_col < working_cols; ++out_col) {
            Value cell = row.values_[out_col];
            if (!cell.IsNull()) {
              const ValueType target_type = column_types[out_col];
              if (target_type == ValueType::kNull) {
                adopt_column_type(out_col, cell.type);
                next_delta->schema = work_schema;
              } else if (cell.type != target_type) {
                if (target_type == ValueType::kDouble &&
                    cell.type == ValueType::kInt64) {
                  cell = Value(cell.IsUnsigned()
                                   ? static_cast<double>(static_cast<uint64_t>(
                                         cell.value.int_value))
                                   : static_cast<double>(cell.value.int_value));
                } else if (target_type == ValueType::kDate &&
                           cell.type == ValueType::kVarChar) {
                  ASSIGN_OR_RETURN(Value, date_val,
                                   Value::TryDate(cell.value.varchar_value));
                  cell = std::move(date_val);
                } else if (target_type == ValueType::kVarChar &&
                           (cell.type == ValueType::kInt64 ||
                            cell.type == ValueType::kDouble ||
                            cell.type == ValueType::kDate)) {
                  cell = Value(cell.AsString());
                } else {
                  return StatusError(
                      StatusCode::kInvalidArgument,
                      "recursive CTE " + cte_name_ + " column " +
                          work_schema.GetColumn(out_col).Name().name +
                          " type mismatch: cannot coerce recursive term value "
                          "to anchor type");
                }
              }
            }
            coerced.values_.push_back(std::move(cell));
          }
          if (distinct) {
            if (!spilled_seen) {
              ASSIGN_OR_RETURN(bool, accepted, accept_mem_seen(coerced));
              if (!accepted) {
                return Status::kSuccess;
              }
              if (spilled_seen) {
                RETURN_IF_FAIL(ensure_cand_sorter());
                return cand_sorter->AddRow(coerced);
              }
            } else {
              RETURN_IF_FAIL(ensure_cand_sorter());
              return cand_sorter->AddRow(coerced);
            }
          }
          RETURN_IF_FAIL(count_work_row());
          Row stored = std::move(coerced);
          if (track_depth) {
            stored.values_.emplace_back(row_depth);
          }
          RETURN_IF_FAIL(AddDeltaRelationRow(next_delta.get(), stored,
                                             &next_delta_bytes, &delta_cache,
                                             seen_budget));
          if (!track_depth || (row_depth >= depth_spec_->lower &&
                               row_depth <= depth_spec_->upper)) {
            RETURN_IF_FAIL(result_store_->AppendRow(stored));
          }
          ++added_this_round;
          return Status::kSuccess;
        }();
      });
      if (br_st == Status::kSuccess) {
        br_st = br_iter_st;
      }
      if (br_st != Status::kSuccess) {
        cleanup_reached();
        return br_st;
      }
    }

    if (spilled_seen && cand_sorter != nullptr) {
      Status mst = merge_spilled_candidates(cand_sorter.get(), row_depth,
                                            next_delta.get(), &next_delta_bytes,
                                            &added_this_round);
      if (mst != Status::kSuccess) {
        cleanup_reached();
        return mst;
      }
    }
    if (const Status status = next_delta->FinishSpill();
        status != Status::kSuccess) {
      cleanup_reached();
      return status;
    }
    if (added_this_round == 0 && next_delta->TotalRows() == 0) {
      converged = true;
      break;
    }
    if (cur_delta_bytes > 0) {
      delta_cache.Release(cur_delta_bytes);
    }
    cur_delta_bytes = next_delta_bytes;
    next_delta_bytes = 0;
    delta = std::move(next_delta);
    if (track_depth && row_depth >= depth_spec_->upper) {
      converged = true;
      break;
    }
  }

  cleanup_reached();
  delta.reset();
  if (!converged) {
    if (track_depth) {
      return StatusError(StatusCode::kInvalidArgument,
                         "recursive CTE " + cte_name_ +
                             " exceeded maximum iteration limit (" +
                             std::to_string(kMaxIterations) +
                             "); requested WITH DEPTH upper bound is " +
                             std::to_string(depth_spec_->upper));
    }
    return StatusError(StatusCode::kInvalidArgument,
                       "recursive CTE " + cte_name_ +
                           " exceeded maximum iteration limit (" +
                           std::to_string(kMaxIterations) + ")");
  }
  RETURN_IF_FAIL(result_store_->Seal());
  RETURN_IF_FAIL(result_store_->ResetCursor());
  initialized_ = true;
  return Status::kSuccess;
}

StatusOr<bool> OocRecursiveCteSource::NextBatch(PipelineContext* ctx,
                                                DataChunk* out,
                                                size_t max_rows) {
  if (!result_store_ || max_rows == 0) {
    return false;
  }
  RETURN_IF_FAIL(CheckPipelineCancel(ctx));
  if (pending_offset_ >= pending_chunk_.Size()) {
    pending_chunk_.Reset();
    pending_offset_ = 0;
    ASSIGN_OR_RETURN(bool, got, result_store_->NextChunk(&pending_chunk_));
    if (!got || pending_chunk_.Size() == 0) {
      result_store_.reset();
      return false;
    }
  }
  if (pending_offset_ == 0 && pending_chunk_.Size() <= max_rows) {
    *out = std::move(pending_chunk_);
    pending_chunk_.Reset();
    pending_offset_ = 0;
    return true;
  }
  const size_t avail = pending_chunk_.Size() - pending_offset_;
  const size_t take = std::min(avail, max_rows);
  out->Reset(output_schema_, take);
  for (size_t i = 0; i < take; ++i) {
    out->AppendFrom(pending_chunk_, pending_offset_ + i);
  }
  pending_offset_ += take;
  if (pending_offset_ >= pending_chunk_.Size()) {
    pending_chunk_.Reset();
    pending_offset_ = 0;
  }
  return true;
}

void OocRecursiveCteSource::DumpExplain(std::ostream& out, int indent) const {
  const std::string pad(static_cast<size_t>(std::max(0, indent)), ' ');
  out << pad << "RecursiveCteExecutor [" << cte_name_ << "]\n"
      << pad << "RecursiveUnion\n"
      << pad << "WorkTableScan [" << cte_name_ << "]\n";
}

// --- 5. OocApplySource ---

OocApplySource::OocApplySource(
    OocSetOpInputStream outer,
    std::optional<OocSetOpInputStream> inner_plan_stream, Schema outer_schema,
    std::shared_ptr<const SelectStatement> inner_query, std::string inner_alias,
    Expression predicate, JoinKind kind, Schema output_schema)
    : outer_(std::move(outer)),
      inner_plan_stream_(std::move(inner_plan_stream)),
      outer_schema_(std::move(outer_schema)),
      inner_query_(std::move(inner_query)),
      inner_alias_(std::move(inner_alias)),
      predicate_(std::move(predicate)),
      kind_(kind),
      output_schema_(std::move(output_schema)) {}

OocApplySource::~OocApplySource() {
  static_inner_store_.reset();
  active_inner_spill_.reset();
  active_inner_rows_.clear();
  active_inner_view_.reset();
  lru_index_.clear();
  lru_cache_.clear();
  if (grant_cache_.has_value()) {
    grant_cache_->ReleaseAll();
    grant_cache_.reset();
  }
  grant_guard_.reset();
}

Status OocApplySource::Open(PipelineContext* ctx) {
  txn_ = ctx->txn;
  budget_bytes_ =
      std::max<size_t>(kMinJoinMemBudget, ctx->OperatorBudgetBytes());
  cache_budget_bytes_ = std::max<size_t>(kMinJoinMemBudget, budget_bytes_ / 2);
  if (grant_cache_.has_value()) {
    grant_cache_->ReleaseAll();
  }
  if (!grant_guard_.has_value()) {
    grant_guard_.emplace(&ctx->grant);
  }
  const size_t cache_refill =
      std::min<size_t>(QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes,
                       std::max<size_t>(65536, cache_budget_bytes_ / 2));
  grant_cache_.emplace(&ctx->grant, cache_refill);
  lru_cache_.clear();
  lru_index_.clear();
  lru_bytes_ = 0;
  active_inner_res_bytes_ = 0;
  outer_chunk_.Reset();
  outer_idx_ = 0;
  outer_eof_ = false;
  has_outer_row_ = false;
  cur_outer_row_ = Row{};
  cur_outer_pos_ = RowPosition{};
  matched_any_ = false;
  active_inner_rows_.clear();
  active_inner_view_.reset();
  active_inner_spill_.reset();
  reading_inner_spill_ = false;
  active_inner_chunk_.Reset();
  active_inner_chunk_idx_ = 0;
  active_inner_idx_ = 0;
  if (outer_.source != nullptr) {
    RETURN_IF_FAIL(outer_.source->Open(ctx));
  }
  for (const auto& op : outer_.operators) {
    RETURN_IF_FAIL(op->Open(ctx));
  }
  allow_lru_cache_ =
      inner_query_ != nullptr && txn_ != nullptr &&
      !relational_detail::StatementContainsVolatileFunctionCached(
          txn_->execution_runtime(), *inner_query_);

  if (inner_query_ == nullptr && inner_plan_stream_.has_value() &&
      !static_inner_ready_) {
    SpillableStore::Options sopts;
    sopts.spill_store = &ctx->spill_store;
    sopts.memory_budget_bytes = cache_budget_bytes_;
    sopts.grant = &ctx->grant;
    sopts.register_consumer_guard = false;
    sopts.force_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
    static_inner_store_ = std::make_unique<SpillableStore>(sopts);

    if (inner_plan_stream_->source != nullptr) {
      RETURN_IF_FAIL(inner_plan_stream_->source->Open(ctx));
    }
    for (const auto& op : inner_plan_stream_->operators) {
      RETURN_IF_FAIL(op->Open(ctx));
    }
    bool ieof = false;
    while (!ieof) {
      RETURN_IF_FAIL(CheckPipelineCancel(ctx));
      DataChunk ichunk;
      ASSIGN_OR_RETURN(bool, got,
                       PullStreamChunk(ctx, inner_plan_stream_->source.get(),
                                       inner_plan_stream_->operators, &ichunk,
                                       kDefaultVectorSize, &ieof));
      if (!got || ichunk.Empty()) {
        break;
      }
      RETURN_IF_FAIL(static_inner_store_->AppendChunk(ichunk));
    }
    RETURN_IF_FAIL(static_inner_store_->Seal());
    inner_schema_ = inner_alias_.empty()
                        ? inner_plan_stream_->schema
                        : relational_detail::QualifySchema(
                              inner_plan_stream_->schema, inner_alias_);
    combined_schema_ = outer_schema_ + inner_schema_;
    static_inner_ready_ = true;
  }
  return Status::kSuccess;
}

StatusOr<bool> OocApplySource::NextBatch(PipelineContext* ctx, DataChunk* out,
                                         size_t max_rows) {
  out->Reset(output_schema_, max_rows);

  auto eval_pred = [&](const Row& combined) -> StatusOr<bool> {
    if (!predicate_) {
      return true;
    }
    ASSIGN_OR_RETURN(Value, v,
                     predicate_->TryEvaluate(combined, combined_schema_));
    return !v.IsNull() && v.Truthy();
  };

  while (out->Size() < max_rows) {
    RETURN_IF_FAIL(CheckPipelineCancel(ctx));
    if (!has_outer_row_) {
      if (outer_idx_ >= outer_chunk_.Size()) {
        outer_chunk_.Reset();
        outer_idx_ = 0;
        if (outer_eof_) {
          break;
        }
        ASSIGN_OR_RETURN(
            bool, got,
            PullStreamChunk(ctx, outer_.source.get(), outer_.operators,
                            &outer_chunk_, kDefaultVectorSize, &outer_eof_));
        if (!got || outer_chunk_.Empty()) {
          outer_eof_ = true;
          break;
        }
      }
      cur_outer_row_ = outer_chunk_.RowAt(outer_idx_);
      cur_outer_pos_ = outer_chunk_.PositionAt(outer_idx_);
      matched_any_ = false;
      if (active_inner_res_bytes_ > 0 && grant_cache_.has_value()) {
        grant_cache_->Release(active_inner_res_bytes_);
      }
      active_inner_res_bytes_ = 0;
      active_inner_rows_.clear();
      active_inner_view_.reset();
      active_inner_idx_ = 0;
      active_inner_spill_.reset();
      reading_inner_spill_ = false;
      active_inner_chunk_.Reset();
      active_inner_chunk_idx_ = 0;

      if (inner_query_ != nullptr) {
        bool cache_hit = false;
        const size_t probe_hash =
            allow_lru_cache_
                ? relational_detail::GroupKeyTransparentHash{}(cur_outer_row_)
                : 0;
        if (allow_lru_cache_) {
          auto [first, last] = lru_index_.equal_range(probe_hash);
          for (auto map_it = first; map_it != last; ++map_it) {
            auto list_it = map_it->second;
            if (EqualRowsExact(list_it->key, cur_outer_row_)) {
              active_inner_view_ = list_it->rows;
              if (std::next(list_it) != lru_cache_.end()) {
                lru_cache_.splice(lru_cache_.end(), lru_cache_, list_it);
              }
              cache_hit = true;
              break;
            }
          }
        }
        if (!cache_hit) {
          relational_detail::Scope scope{.row = &cur_outer_row_,
                                         .schema = &outer_schema_,
                                         .outer = nullptr};
          ASSIGN_OR_RETURN(relational_detail::Relation, rel,
                           ExecuteSubqueryWithContext(ctx, *txn_, *inner_query_,
                                                      &scope, {}));
          if (inner_schema_.ColumnCount() == 0) {
            inner_schema_ = inner_alias_.empty()
                                ? rel.schema
                                : relational_detail::QualifySchema(
                                      rel.schema, inner_alias_);
            combined_schema_ = outer_schema_ + inner_schema_;
          }

          size_t res_bytes = 0;
          bool overflowed = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
          if (overflowed) {
            SpillableStore::Options sopts;
            sopts.spill_store = &ctx->spill_store;
            sopts.memory_budget_bytes = cache_budget_bytes_;
            sopts.grant = &ctx->grant;
            sopts.register_consumer_guard = false;
            sopts.force_spill = true;
            active_inner_spill_ = std::make_unique<SpillableStore>(sopts);
          }
          Status inner_st = Status::kSuccess;
          size_t inner_row_iter = 0;
          Status inner_iter_st = rel.ForEachRow([&](const Row& r) {
            if (inner_st != Status::kSuccess) {
              return;
            }
            inner_st = [&]() -> Status {
              if ((inner_row_iter++ & 4095U) == 0) {
                RETURN_IF_FAIL(CheckPipelineCancel(ctx));
              }
              const size_t rb = EstimateRowMemoryBytes(r);
              if (active_inner_spill_ != nullptr) {
                return active_inner_spill_->AppendRow(r);
              }
              if (WillAddExceed(res_bytes, rb, cache_budget_bytes_) ||
                  (grant_cache_.has_value() && !grant_cache_->Reserve(rb))) {
                // A single row larger than the cache budget or query grant
                // must spill too; keeping it resident silently drops it from
                // the budget.
                if (grant_cache_.has_value() && res_bytes > 0) {
                  grant_cache_->Release(res_bytes);
                }
                SpillableStore::Options sopts;
                sopts.spill_store = &ctx->spill_store;
                sopts.memory_budget_bytes = cache_budget_bytes_;
                sopts.grant = &ctx->grant;
                sopts.register_consumer_guard = false;
                active_inner_spill_ = std::make_unique<SpillableStore>(sopts);
                for (Row& prev : active_inner_rows_) {
                  RETURN_IF_FAIL(CheckPipelineCancel(ctx));
                  RETURN_IF_FAIL(active_inner_spill_->AppendRow(prev));
                }
                std::remove_reference_t<decltype(active_inner_rows_)>().swap(
                    active_inner_rows_);
                res_bytes = 0;
                return active_inner_spill_->AppendRow(r);
              }
              RETURN_IF_FAIL(RunAllocSafeWithRollback(
                  [&]() {
                    active_inner_rows_.push_back(r);
                    return Status::kSuccess;
                  },
                  [&]() {
                    if (grant_cache_.has_value()) {
                      grant_cache_->Release(rb);
                    }
                  },
                  "apply inner row allocation failed"));
              res_bytes += rb;
              return Status::kSuccess;
            }();
          });
          if (inner_st != Status::kSuccess ||
              inner_iter_st != Status::kSuccess) {
            if (grant_cache_.has_value() && res_bytes > 0) {
              grant_cache_->Release(res_bytes);
            }
            active_inner_rows_.clear();
            active_inner_spill_.reset();
            RETURN_IF_FAIL(inner_st);
            RETURN_IF_FAIL(inner_iter_st);
          }

          if (active_inner_spill_ != nullptr) {
            RETURN_IF_FAIL(active_inner_spill_->Seal());
            RETURN_IF_FAIL(active_inner_spill_->ResetCursor());
            reading_inner_spill_ = true;
          } else if (!allow_lru_cache_) {
            active_inner_view_ = std::make_shared<const std::vector<Row>>(
                std::move(active_inner_rows_));
            active_inner_res_bytes_ = res_bytes;
          } else if (res_bytes <= cache_budget_bytes_) {
            const size_t extra_bytes =
                EstimateRowMemoryBytes(cur_outer_row_) + 64;
            const bool entry_exceeds =
                WillAddExceed(res_bytes, extra_bytes, cache_budget_bytes_);
            const size_t entry_bytes = entry_exceeds ? cache_budget_bytes_ + 1
                                                     : res_bytes + extra_bytes;
            while (!lru_cache_.empty() && WillAddExceed(lru_bytes_, entry_bytes,
                                                        cache_budget_bytes_)) {
              auto victim = lru_cache_.begin();
              const size_t evicted = victim->bytes;
              const size_t victim_hash = victim->key_hash;
              lru_bytes_ -= evicted;
              if (grant_cache_.has_value()) {
                grant_cache_->Release(evicted);
              }
              auto [vfirst, vlast] = lru_index_.equal_range(victim_hash);
              for (auto mit = vfirst; mit != vlast; ++mit) {
                if (mit->second == victim) {
                  lru_index_.erase(mit);
                  break;
                }
              }
              lru_cache_.pop_front();
            }
            // Move the freshly built rows into one immutable shared view:
            // both the LRU entry and the active reader own this same buffer.
            auto shared_rows = std::make_shared<const std::vector<Row>>(
                std::move(active_inner_rows_));
            active_inner_view_ = shared_rows;
            const size_t overhead = (!entry_exceeds && entry_bytes > res_bytes)
                                        ? entry_bytes - res_bytes
                                        : 0;
            bool cached_in_lru = false;
            if (!entry_exceeds && (!grant_cache_.has_value() ||
                                   grant_cache_->Reserve(overhead))) {
              const Status lru_st = RunAllocSafeWithRollback(
                  [&]() {
                    lru_cache_.push_back(LruEntry{.key = cur_outer_row_,
                                                  .rows = shared_rows,
                                                  .bytes = entry_bytes,
                                                  .key_hash = probe_hash});
                    lru_index_.emplace(probe_hash, std::prev(lru_cache_.end()));
                    return Status::kSuccess;
                  },
                  [&]() {
                    if (lru_cache_.size() > lru_index_.size()) {
                      lru_cache_.pop_back();
                    }
                    if (grant_cache_.has_value() && overhead > 0) {
                      grant_cache_->Release(overhead);
                    }
                  },
                  "apply lru cache allocation failed");
              if (lru_st == Status::kSuccess) {
                lru_bytes_ += entry_bytes;
                cached_in_lru = true;
              } else {
                if (grant_cache_.has_value() && res_bytes > 0) {
                  grant_cache_->Release(res_bytes);
                }
                active_inner_view_.reset();
                shared_rows.reset();
                return lru_st;
              }
            }
            if (!cached_in_lru) {
              if (grant_cache_.has_value() && res_bytes > 0) {
                grant_cache_->Release(res_bytes);
              }
              if (!shared_rows->empty()) {
                SpillableStore::Options sopts;
                sopts.spill_store = &ctx->spill_store;
                sopts.memory_budget_bytes = cache_budget_bytes_;
                sopts.grant = &ctx->grant;
                sopts.register_consumer_guard = false;
                sopts.force_spill = true;
                active_inner_spill_ = std::make_unique<SpillableStore>(sopts);
                for (const Row& prev : *shared_rows) {
                  RETURN_IF_FAIL(CheckPipelineCancel(ctx));
                  RETURN_IF_FAIL(active_inner_spill_->AppendRow(prev));
                }
                active_inner_view_.reset();
                shared_rows.reset();
                RETURN_IF_FAIL(active_inner_spill_->Seal());
                RETURN_IF_FAIL(active_inner_spill_->ResetCursor());
                reading_inner_spill_ = true;
              }
            }
          }
        }
      } else if (static_inner_ready_) {
        RETURN_IF_FAIL(static_inner_store_->ResetCursor());
        reading_inner_spill_ = true;
      }
      // Publish the outer row only after the inner side is completely loaded
      // so a transient inner-load/spill/Seal error leaves `has_outer_row_`
      // false and retries the same outer row instead of looking like an
      // exhausted inner stream (#39488).
      ++outer_idx_;
      has_outer_row_ = true;
    }

    auto consume_inner_row = [&](const Row& ir) -> StatusOr<bool> {
      Row combined = cur_outer_row_ + ir;
      ASSIGN_OR_RETURN(bool, match, eval_pred(combined));
      if (!match) {
        return false;
      }
      matched_any_ = true;
      if (kind_ == JoinKind::kSemi) {
        out->Append(cur_outer_row_, cur_outer_pos_);
        has_outer_row_ = false;
        return true;
      }
      if (kind_ == JoinKind::kAnti) {
        has_outer_row_ = false;
        return true;
      }
      out->Append(std::move(combined), cur_outer_pos_);
      return false;
    };

    if (reading_inner_spill_) {
      SpillableStore* store = active_inner_spill_ != nullptr
                                  ? active_inner_spill_.get()
                                  : static_inner_store_.get();
      bool stop_outer = false;
      size_t inner_iter = 0;
      while (out->Size() < max_rows) {
        if ((inner_iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(CheckPipelineCancel(ctx));
        }
        if (active_inner_chunk_idx_ >= active_inner_chunk_.Size()) {
          active_inner_chunk_.Reset();
          active_inner_chunk_idx_ = 0;
          ASSIGN_OR_RETURN(bool, got, store->NextChunk(&active_inner_chunk_));
          if (!got) {
            reading_inner_spill_ = false;
            break;
          }
        }
        const Row ir = active_inner_chunk_.RowAt(active_inner_chunk_idx_++);
        ASSIGN_OR_RETURN(bool, handled, consume_inner_row(ir));
        if (handled) {
          stop_outer = true;
          break;
        }
      }
      if (stop_outer) {
        continue;
      }
    } else {
      bool stop_outer = false;
      size_t inner_iter = 0;
      while (out->Size() < max_rows && active_inner_view_ != nullptr &&
             active_inner_idx_ < active_inner_view_->size()) {
        if ((inner_iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(CheckPipelineCancel(ctx));
        }
        const Row& ir = (*active_inner_view_)[active_inner_idx_++];
        ASSIGN_OR_RETURN(bool, handled, consume_inner_row(ir));
        if (handled) {
          stop_outer = true;
          break;
        }
      }
      if (stop_outer) {
        continue;
      }
    }

    const bool finished_inner =
        !reading_inner_spill_ &&
        (active_inner_view_ == nullptr ||
         active_inner_idx_ >= active_inner_view_->size());
    if (has_outer_row_ && finished_inner) {
      has_outer_row_ = false;
      if (!matched_any_) {
        if (kind_ == JoinKind::kLeftOuter) {
          size_t ic = inner_schema_.ColumnCount();
          if (ic == 0 &&
              output_schema_.ColumnCount() > cur_outer_row_.Count()) {
            ic = output_schema_.ColumnCount() - cur_outer_row_.Count();
          }
          out->Append(cur_outer_row_ + NullRow(ic), cur_outer_pos_);
        } else if (kind_ == JoinKind::kAnti) {
          out->Append(cur_outer_row_, cur_outer_pos_);
        }
      }
    }
  }

  return !out->Empty();
}

void OocApplySource::DumpExplain(std::ostream& out, int indent) const {
  const std::string pad(static_cast<size_t>(std::max(0, indent)), ' ');
  out << pad << "ApplyExecutor [kind: " << static_cast<int>(kind_)
      << ", alias: " << inner_alias_ << "]\n";
  DumpStreamChain(out, indent + 2, /*is_dump=*/true, outer_.source,
                  outer_.operators);
}

}  // namespace tinylamb
