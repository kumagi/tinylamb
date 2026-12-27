/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cassert>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <map>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/container_util.hpp"
#include "common/hash.hpp"
#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/scope_exit.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/ooc/alloc_safe.hpp"
#include "executor/detail/ooc/chunk_codec.hpp"
#include "executor/detail/ooc/external_sorter.hpp"
#include "executor/detail/ooc/swc_buffer.hpp"
#include "executor/detail/ooc/tile_builder.hpp"
#include "executor/detail/pipeline/ooc_common.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "executor/detail/scan_filter.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/exact_sum.hpp"
#include "expression/lamb_stage_arena.hpp"
#include "expression/rewrite.hpp"
#include "expression/scalar_utils.hpp"
#include "expression/stage_opt.hpp"
#include "table/fastlanes_bitpack.hpp"
#include "transaction/transaction.hpp"
#include "type/collation.hpp"
#include "type/row_block_codec.hpp"

namespace tinylamb {
namespace {

using VT = ValueType;
using AT = AggregationType;
using SC = StatusCode;
using AggAcc = relational_detail::AggregateAccumulator;

Status MergeAccumulatorDirect(AggAcc* dst, const AggAcc& src,
                              const AggAcc::Shape& shape,
                              std::string* fallback_blob) {
  if (dst->CanMerge() && src.CanMerge()) {
    return dst->Merge(src);
  }
  fallback_blob->clear();
  RETURN_IF_FAIL(src.SerializePartialState(fallback_blob));
  std::string_view sv(*fallback_blob);
  return dst->MergeSerializedPartialState(&sv, shape);
}

uint64_t HashGroupKeyForPartition(const Row& key) noexcept {
  uint64_t h = 0x9e3779b97f4a7c15ULL;
  for (size_t i = 0; i < key.Count(); ++i) {
    h = HashCombine64(h, std::hash<Value>{}(key[i]));
  }
  return SplitMix64Finalizer(h);
}

[[nodiscard]] int CompareTopKRows(const Row& a, const Row& b,
                                  const HighTopKHint& hint) {
  for (const auto& k : hint.keys) {
    const Value& va = a[k.agg_output_slot];
    const Value& vb = b[k.agg_output_slot];
    if (va.IsNull() || vb.IsNull()) {
      if (va.IsNull() == vb.IsNull()) continue;
      const bool a_first = va.IsNull() ? k.nulls_first : !k.nulls_first;
      return a_first ? -1 : 1;
    }
    const int c = CompareUnderCollation(va, vb, k.collation);
    if (c != 0) return k.ascending ? c : -c;
  }
  return 0;
}

[[nodiscard]] int64_t CanonicalDoubleBitsForHash(double d) noexcept {
  if (std::isnan(d)) {
    return static_cast<int64_t>(0x7ff8000000000000ULL);
  }
  if (d == 0.0) {
    return 0;
  }
  return std::bit_cast<int64_t>(d);
}

[[nodiscard]] uint64_t HashPackedKeyValue(const Value& v) {
  switch (v.type) {
    case VT::kNull:
      return 0x9e3779b97f4a7c15ULL;
    case VT::kInt64:
    case VT::kDate:
    case VT::kTime:
      return HashInt64(static_cast<uint64_t>(v.value.int_value));
    case VT::kDouble:
      return HashInt64(static_cast<uint64_t>(
          CanonicalDoubleBitsForHash(v.value.double_value)));
    case VT::kVarChar:
      if (!v.IsJson() && CollationOf(v) == Collation::kNone) {
        return HashBytes64(v.value.varchar_value);
      }
      return std::hash<Value>{}(relational_detail::CanonicalDistinctValue(v));
    default:
      return std::hash<Value>{}(relational_detail::CanonicalDistinctValue(v));
  }
}

[[nodiscard]] bool IsSupportedCompactTileEncoding(
    const TileColumnView& col) noexcept {
  if (col.is_heterogeneous) {
    return false;
  }
  switch (col.encoding) {
    case TileEncoding::kFlat:
      return col.phys_rows == 0 || col.data != nullptr;
    case TileEncoding::kConst:
      return col.const_is_null || col.phys_rows == 0 || col.data != nullptr;
    case TileEncoding::kDict:
      return col.meta.dict.values != nullptr && col.meta.dict.dict_size > 0 &&
             (col.meta.dict.code_bytes == 1 || col.meta.dict.code_bytes == 2 ||
              col.meta.dict.code_bytes == 4) &&
             (col.phys_rows == 0 || col.data != nullptr);
    case TileEncoding::kRle:
      return col.data != nullptr && col.meta.rle.run_ends != nullptr &&
             col.meta.rle.run_count > 0;
    default:
      return false;
  }
}

[[nodiscard]] inline bool ResolveCompactTileSlot(const TileColumnView& col,
                                                 uint32_t phys_row,
                                                 const void** values_out,
                                                 uint32_t* idx_out) noexcept {
  switch (col.encoding) {
    case TileEncoding::kFlat:
      *values_out = col.data;
      *idx_out = phys_row;
      return true;
    case TileEncoding::kConst:
      *values_out = col.data;
      *idx_out = 0;
      return true;
    case TileEncoding::kDict: {
      const uint32_t code = col.DictCodeAt(phys_row);
      if (code >= col.meta.dict.dict_size) {
        return false;
      }
      *values_out = col.meta.dict.values;
      *idx_out = code;
      return true;
    }
    case TileEncoding::kRle: {
      const uint32_t run = col.RleRunIndex(phys_row);
      if (run >= col.meta.rle.run_count) {
        return false;
      }
      *values_out = col.data;
      *idx_out = run;
      return true;
    }
    default:
      return false;
  }
}

RecursivePartitioner::TileHashFn MakePackedTilePartitionHash(size_t gcnt) {
  return [gcnt](const TileView& tile, uint64_t* out_hashes) {
    constexpr uint64_t kSeed = 0x9e3779b97f4a7c15ULL;
    const uint32_t n = tile.Size();
    std::fill_n(out_hashes, n, kSeed);
    const size_t cols = std::min(gcnt, tile.ColumnCount());
    const bool has_sel = tile.HasSelection();
    const uint32_t* sel = tile.SelectionData();
    for (size_t k = 0; k < cols; ++k) {
      const TileColumnView& col = tile.Col(k);
      const bool all_null =
          (col.encoding == TileEncoding::kConst && col.const_is_null) ||
          col.null_count == col.phys_rows;
      if (all_null) {
        for (uint32_t r = 0; r < n; ++r) {
          out_hashes[r] = HashCombine64(out_hashes[r], kSeed);
        }
        continue;
      }
      const VT vt = col.logical_type;
      const bool supported = IsSupportedCompactTileEncoding(col);
      const bool fast_int =
          supported &&
          (vt == VT::kInt64 || vt == VT::kDate || vt == VT::kTime) &&
          col.phys_type.kind == PhysTypeKind::kI64;
      const bool fast_dbl = supported && vt == VT::kDouble &&
                            col.phys_type.kind == PhysTypeKind::kF64;
      const bool fast_str = supported && vt == VT::kVarChar &&
                            col.phys_type.kind == PhysTypeKind::kSlice16 &&
                            !col.is_json && col.collation == Collation::kNone &&
                            !col.has_mixed_collation;
      if (col.encoding == TileEncoding::kConst && !has_sel &&
          (fast_int || fast_dbl || fast_str)) {
        uint64_t ch = kSeed;
        if (fast_int) {
          ch = HashInt64(
              static_cast<uint64_t>(*static_cast<const int64_t*>(col.data)));
        } else if (fast_dbl) {
          ch = HashInt64(static_cast<uint64_t>(CanonicalDoubleBitsForHash(
              *static_cast<const double*>(col.data))));
        } else {
          ch = HashBytes64(static_cast<const StringSlice*>(col.data)->View());
        }
        for (uint32_t r = 0; r < n; ++r) {
          out_hashes[r] = HashCombine64(out_hashes[r], ch);
        }
        continue;
      }
      if (fast_int || fast_dbl || fast_str) {
        const bool has_nulls = (col.null_count > 0) || has_sel;
        for (uint32_t r = 0; r < n; ++r) {
          if (has_nulls && tile.IsNull(k, r)) {
            out_hashes[r] = HashCombine64(out_hashes[r], kSeed);
            continue;
          }
          const uint32_t pr = has_sel ? sel[r] : r;
          const void* vals = nullptr;
          uint32_t idx = 0;
          if (!ResolveCompactTileSlot(col, pr, &vals, &idx)) {
            out_hashes[r] = HashCombine64(
                out_hashes[r], HashPackedKeyValue(tile.ValueAt(k, r)));
            continue;
          }
          uint64_t ch = kSeed;
          if (fast_int) {
            ch = HashInt64(
                static_cast<uint64_t>(static_cast<const int64_t*>(vals)[idx]));
          } else if (fast_dbl) {
            ch = HashInt64(static_cast<uint64_t>(CanonicalDoubleBitsForHash(
                static_cast<const double*>(vals)[idx])));
          } else {
            ch = HashBytes64(static_cast<const StringSlice*>(vals)[idx].View());
          }
          out_hashes[r] = HashCombine64(out_hashes[r], ch);
        }
      } else {
        for (uint32_t r = 0; r < n; ++r) {
          out_hashes[r] = HashCombine64(out_hashes[r],
                                        HashPackedKeyValue(tile.ValueAt(k, r)));
        }
      }
    }
    for (uint32_t r = 0; r < n; ++r) {
      out_hashes[r] = SplitMix64Finalizer(out_hashes[r]);
    }
  };
}

RecursivePartitioner::RowHashFn MakePackedPartitionHash(size_t gcnt) {
  return [gcnt](const Row& packed) -> uint64_t {
    uint64_t h = 0x9e3779b97f4a7c15ULL;
    for (size_t i = 0; i < gcnt && i < packed.Count(); ++i) {
      h = HashCombine64(h, HashPackedKeyValue(packed[i]));
    }
    return SplitMix64Finalizer(h);
  };
}

Status ForEachLeafRow(SpillStore* store, const PartitionLeaf& leaf,
                      PipelineContext* ctx,
                      const std::function<Status(Row&&)>& on_row) {
  if (!leaf.columnar) {
    return RecursivePartitioner::ReadLeafRows(store, leaf, on_row);
  }
  size_t row_iter = 0;
  return RecursivePartitioner::ReadLeafTiles(
      store, leaf,
      [&](TileView&& tile) -> Status {
        const uint32_t n = tile.Size();
        for (uint32_t r = 0; r < n; ++r) {
          if ((row_iter++ & 4095U) == 0) {
            RETURN_IF_FAIL(CheckOocCancel(ctx));
          }
          RETURN_IF_FAIL(on_row(tile.RowAt(r)));
        }
        return Status::kSuccess;
      },
      SpillStore::kBlockSize, ctx != nullptr ? &ctx->grant : nullptr);
}

uint64_t HashGroupKeyRow(const Row& key) { return std::hash<Row>{}(key); }

Value CanonicalGroupAggValue(const Value& value) {
  return relational_detail::CanonicalDistinctValue(value);
}

StatusOr<bool> EvaluateHavingOnRow(
    const Expression& having_predicate,
    const std::vector<Expression>& having_conjuncts,
    const Schema& output_schema, const Row& row) {
  if (!having_predicate) {
    return true;
  }
  if (having_conjuncts.size() >= 2) {
    return relational_detail::EvaluateConjunctsTolerant(
        having_conjuncts, [&](const Expression& conjunct) {
          return EvalRowExpression(conjunct, output_schema, row);
        });
  }
  ASSIGN_OR_RETURN(Value, verdict,
                   EvalRowExpression(having_predicate, output_schema, row));
  return relational_detail::Truthy(verdict);
}

Status FilterChunksByHaving(PipelineContext* ctx,
                            const Expression& having_predicate,
                            const std::vector<Expression>& having_conjuncts,
                            const Schema& output_schema,
                            std::optional<size_t> output_limit,
                            std::vector<TileView>* chunks, size_t* out_count) {
  if (chunks == nullptr || out_count == nullptr) {
    return Status::kSuccess;
  }
  std::optional<BatchExpression> pred;
  // Single-conjunct (or empty-conjunct) predicates use the vectorized batch
  // path; >=2 conjuncts keep EvaluateConjunctsTolerant error semantics.
  if (having_predicate && having_conjuncts.size() <= 1) {
    pred.emplace(having_predicate, output_schema);
  }
  size_t jit_batches = 0;
  size_t kept_total = 0;
  std::vector<TileView> out_chunks;
  out_chunks.reserve(chunks->size());
  std::vector<uint32_t> sel;
  for (TileView& chunk : *chunks) {
    RETURN_IF_FAIL(CheckOocCancel(ctx));
    if (output_limit.has_value() && kept_total >= *output_limit) {
      break;
    }
    const uint32_t n = chunk.Size();
    if (n == 0) continue;
    sel.clear();
    if (!having_predicate) {
      const size_t take = output_limit.has_value()
                              ? std::min<size_t>(n, *output_limit - kept_total)
                              : static_cast<size_t>(n);
      if (take == n) {
        kept_total += n;
        out_chunks.push_back(std::move(chunk));
        continue;
      }
      for (uint32_t r = 0; r < static_cast<uint32_t>(take); ++r) {
        sel.push_back(r);
      }
    } else {
      bool used_batch = false;
      if (pred.has_value() && !pred->Empty()) {
        auto cv_or = pred->Evaluate(chunk, output_schema, SIZE_MAX, SIZE_MAX,
                                    jit_batches,
                                    ctx ? ctx->JitSink() : JitCompileSink{});
        if (cv_or.HasValue()) {
          const ColumnVector& cv = cv_or.Value();
          if (cv.Size() == n && cv.Type() == VT::kInt64) {
            const auto& ints = cv.IntegerData();
            if (ints.size() >= n) {
              used_batch = true;
              for (uint32_t r = 0; r < n; ++r) {
                if (output_limit.has_value() &&
                    kept_total + sel.size() >= *output_limit) {
                  break;
                }
                if (!cv.IsNull(r) && ints[r] != 0) {
                  sel.push_back(r);
                }
              }
            }
          } else if (cv.Size() == n && cv.Type() == VT::kNull) {
            used_batch = true;
          }
        } else if (BatchExpression::MustAbort(cv_or.GetStatus())) {
          return cv_or.GetStatus();
        }
      }
      if (!used_batch) {
        for (uint32_t r = 0; r < n; ++r) {
          if (output_limit.has_value() &&
              kept_total + sel.size() >= *output_limit) {
            break;
          }
          ASSIGN_OR_RETURN(
              bool, keep,
              EvaluateHavingOnRow(having_predicate, having_conjuncts,
                                  output_schema, chunk.RowAt(r)));
          if (keep) sel.push_back(r);
        }
      }
    }
    if (sel.empty()) continue;
    if (sel.size() == n) {
      kept_total += n;
      out_chunks.push_back(std::move(chunk));
      continue;
    }
    auto sel_arena = std::make_shared<TileArena>(MakePipelineWireArena());
    ASSIGN_OR_RETURN(uint32_t*, dst_sel,
                     sel_arena->AllocTypedPadded<uint32_t>(sel.size(), false));
    std::memcpy(dst_sel, sel.data(), sel.size() * sizeof(uint32_t));
    if (chunk.HasSelection()) {
      const uint32_t* base_sel = chunk.SelectionData();
      for (size_t i = 0; i < sel.size(); ++i) {
        dst_sel[i] = base_sel[sel[i]];
      }
    }
    chunk.AddPin(BufferPin::Wrap(sel_arena));
    chunk.SetSelection(dst_sel, static_cast<uint32_t>(sel.size()));
    kept_total += sel.size();
    out_chunks.push_back(std::move(chunk));
  }
  *chunks = std::move(out_chunks);
  *out_count = kept_total;
  return Status::kSuccess;
}

uint32_t ClampAggTileRows(size_t max_rows) noexcept {
  return static_cast<uint32_t>(
      std::min<size_t>(max_rows, TileBuilder::kMaxRows));
}

bool HasUnresolvedRowRef(const TileView& tile) noexcept {
  return std::ranges::any_of(tile.Columns(), [](const TileColumnView& col) {
    return col.encoding == TileEncoding::kRowRef ||
           col.phys_type.kind == PhysTypeKind::kRowRef;
  });
}

bool SelectionHasNullRow(const TileView& tile) noexcept {
  return tile.HasSelection() &&
         std::ranges::any_of(tile.Selection(),
                             [](uint32_t r) { return r == kNullRowIndex; });
}

bool SelectionHasOutOfRangeRow(const TileView& tile) noexcept {
  if (!tile.HasSelection()) return false;
  const uint32_t phys_n = tile.PhysicalSize();
  return std::ranges::any_of(tile.Selection(), [phys_n](uint32_t r) {
    return r != kNullRowIndex && r >= phys_n;
  });
}

std::span<const uint64_t> TileNullSpan(const TileColumnView& col) noexcept {
  return col.null_bm != nullptr ? std::span<const uint64_t>(
                                      col.null_bm, TileNullWords(col.phys_rows))
                                : std::span<const uint64_t>{};
}

Status AccumulateDirectColumnCell(const AggregateExpression* agg, AggAcc* state,
                                  const TileColumnView& col, uint32_t r) {
  const AggregationType agg_type = agg->GetType();
  const bool is_null =
      r == kNullRowIndex ||
      (col.logical_type == VT::kNull && !col.is_heterogeneous) ||
      col.IsNullPhysical(r);
  if (is_null) {
    switch (agg_type) {
      case AT::kCount:
      case AT::kSum:
      case AT::kAvg:
      case AT::kMin:
      case AT::kMax:
      case AT::kAnyValue:
      case AT::kBitAnd:
      case AT::kBitOr:
      case AT::kBitXor:
      case AT::kLogicalAnd:
      case AT::kLogicalOr:
        return Status::kSuccess;
      default:
        return state->Add(Value());
    }
  }
  if (agg_type == AT::kCount) {
    state->count += 1;
    return Status::kSuccess;
  }
  if (!col.is_heterogeneous) {
    if (agg_type == AT::kSum || agg_type == AT::kAvg) {
      if (col.logical_type == VT::kInt64 && !col.IsUnsigned() &&
          !state->sum_is_uint64 && !state->total_is_double &&
          !state->total_is_numeric &&
          tile_detail::IsIntLikePhysKind(col.phys_type.kind)) {
        return state->AddSignedSum(tile_detail::ReadIntPhysical(col, r));
      }
      if (col.logical_type == VT::kDouble &&
          col.phys_type.kind == PhysTypeKind::kF64) {
        const double v = tile_detail::ReadDoublePhysical(col, r);
        if (agg_type == AT::kSum && std::isinf(v)) {
          state->sum_saw_infinite_input_ = true;
        }
        if (!state->total_is_double && !state->total_is_numeric &&
            state->count > 0 && state->int_total == 0) {
          state->Floating().Add(0.0);
        }
        state->Floating().Add(v);
        state->total_is_double = true;
        state->count += 1;
        return Status::kSuccess;
      }
    }
  }
  return state->Add(col.ValueAtPhysical(r));
}

// Matches ExternalSorter's ascending `ignore_collation_tags` OocSortKey
// ordering over canonicalized group keys (ExtractKeyFromRaw). Non-interval
// VARCHARs are already folded by CanonicalDistinctValue and compare by raw
// bytes regardless of collation tag so mixed CI/binary tags stay in one group,
// matching GroupKeyEqual / DistinctValueEqual.
int CompareCanonicalGroupKeys(const Row& lhs, const Row& rhs) {
  static const SortKeyOrder kDefaultOrder{};
  const size_t n = std::min(lhs.Count(), rhs.Count());
  for (size_t i = 0; i < n; ++i) {
    const bool lhs_null = lhs[i].IsNull();
    const bool rhs_null = rhs[i].IsNull();
    if (lhs_null || rhs_null) {
      if (lhs_null == rhs_null) {
        continue;
      }
      return kDefaultOrder.NullsFirst() ? (lhs_null ? -1 : 1)
                                        : (lhs_null ? 1 : -1);
    }
    int cmp = 0;
    if (lhs[i].type == VT::kVarChar && rhs[i].type == VT::kVarChar) {
      cmp = lhs[i].value.varchar_value.compare(rhs[i].value.varchar_value);
    } else {
      cmp = kDefaultOrder.Compare(lhs[i], rhs[i]);
    }
    if (cmp != 0) {
      return cmp;
    }
  }
  if (lhs.Count() != rhs.Count()) {
    return lhs.Count() < rhs.Count() ? -1 : 1;
  }
  return 0;
}

// Saturating add for per-group byte accounting: an extreme cardinality must
// not wrap accounted_bytes below the budget so that kTooBigData still fires.
constexpr size_t SaturatingAddBytes(size_t a, size_t b) noexcept {
  return b > std::numeric_limits<size_t>::max() - a
             ? std::numeric_limits<size_t>::max()
             : a + b;
}

template <typename OnWord>
void ForEachNullBitmapWord(std::span<const uint64_t> null_bitmap, size_t n,
                           OnWord&& on_word) noexcept {
  const size_t full_words = n / 64;
  const size_t covered_full = std::min(full_words, null_bitmap.size());
  for (size_t w = 0; w < covered_full; ++w) {
    on_word(null_bitmap[w]);
  }
  const size_t tail_bits = n % 64;
  if (tail_bits != 0 && full_words < null_bitmap.size()) {
    on_word(null_bitmap[full_words] & ((uint64_t{1} << tail_bits) - 1));
  }
}

size_t CountValidRows(const AggregateInputView& col) noexcept {
  const size_t n = col.size;
  if (n == 0 || col.col_type == VT::kNull) {
    return 0;
  }
  if (col.nulls.empty()) {
    return n;
  }
  size_t null_count = 0;
  ForEachNullBitmapWord(col.nulls, n, [&](uint64_t w) {
    null_count += static_cast<size_t>(std::popcount(w));
  });
  return n - null_count;
}

bool HasNullBits(std::span<const uint64_t> bits, size_t n) noexcept {
  uint64_t any = 0;
  ForEachNullBitmapWord(bits, n, [&](uint64_t w) { any |= w; });
  return any != 0;
}

bool HasAnyNullInColumn(const ColumnVector& col) noexcept {
  const size_t n = col.Size();
  if (n == 0) {
    return false;
  }
  if (col.Type() == VT::kNull && !col.IsHeterogeneous()) {
    return true;
  }
  return HasNullBits(col.NullBitmap(), n);
}

uint64_t ValidWordMask(std::span<const uint64_t> null_bitmap, size_t word_idx,
                       size_t n) noexcept {
  const size_t base = word_idx * 64;
  if (base >= n) {
    return 0;
  }
  const size_t rem = n - base;
  const uint64_t domain_mask =
      rem >= 64 ? ~uint64_t{0} : ((uint64_t{1} << rem) - 1);
  const uint64_t null_word =
      word_idx < null_bitmap.size() ? null_bitmap[word_idx] : uint64_t{0};
  return (~null_word) & domain_mask;
}

template <typename OnFullBlock, typename OnSparseIdx>
void ForEachValidWordRange(std::span<const uint64_t> null_bitmap, size_t n,
                           bool has_nulls, OnFullBlock&& on_full,
                           OnSparseIdx&& on_idx) {
  if (!has_nulls) {
    on_full(size_t{0}, n);
    return;
  }
  const size_t word_count = (n + 63) / 64;
  for (size_t w = 0; w < word_count; ++w) {
    uint64_t valid_mask = ValidWordMask(null_bitmap, w, n);
    if (valid_mask == 0) {
      continue;
    }
    const size_t base = w * 64;
    if (valid_mask == ~uint64_t{0}) {
      on_full(base, size_t{64});
    } else {
      while (valid_mask != 0) {
        const auto bit = static_cast<size_t>(std::countr_zero(valid_mask));
        valid_mask &= valid_mask - 1;
        on_idx(base + bit);
      }
    }
  }
}

template <typename T, typename Get, typename Pick>
T ReduceUnrolled4(size_t base, size_t len, T init, Get&& get,
                  Pick&& pick) noexcept {
  T m0 = init;
  T m1 = init;
  T m2 = init;
  T m3 = init;
  size_t i = 0;
  for (; i + 4 <= len; i += 4) {
    m0 = pick(m0, get(base + i));
    m1 = pick(m1, get(base + i + 1));
    m2 = pick(m2, get(base + i + 2));
    m3 = pick(m3, get(base + i + 3));
  }
  T res = pick(pick(m0, m1), pick(m2, m3));
  for (; i < len; ++i) {
    res = pick(res, get(base + i));
  }
  return res;
}

template <typename OnFullBlock, typename OnSparseIdx>
void ForEachActiveCell(const AggregateInputView& col, size_t n, bool has_nulls,
                       std::span<const uint32_t> selected,
                       OnFullBlock&& on_full, OnSparseIdx&& on_idx) {
  if (!selected.empty()) {
    for (const uint32_t r : selected) {
      if (!has_nulls || !col.IsNull(r)) {
        on_idx(r);
      }
    }
    return;
  }
  ForEachValidWordRange(col.nulls, n, has_nulls,
                        std::forward<OnFullBlock>(on_full),
                        std::forward<OnSparseIdx>(on_idx));
}

template <typename T, typename Get, typename MakeVal>
Status AccumulateExtremeInt(const AggregateInputView& col, size_t n,
                            bool has_nulls, std::span<const uint32_t> selected,
                            bool is_min, AggAcc* state, Get&& get,
                            MakeVal&& make_val) {
  auto pick = [is_min](T a, T b) noexcept -> T {
    return is_min ? (b < a ? b : a) : (a < b ? b : a);
  };
  T best{};
  int64_t valid = 0;
  ForEachActiveCell(
      col, n, has_nulls, selected,
      [&](size_t base, size_t len) {
        const T block_best = ReduceUnrolled4(base, len, get(base), get, pick);
        best = valid == 0 ? block_best : pick(best, block_best);
        valid += static_cast<int64_t>(len);
      },
      [&](size_t idx) {
        const T v = get(idx);
        best = valid == 0 ? v : pick(best, v);
        ++valid;
      });
  if (valid > 0) {
    RETURN_IF_FAIL(state->Add(make_val(best)));
    state->count += (valid - 1);
  }
  return Status::kSuccess;
}

constexpr int kDefaultK5bWindowBase = 31;

bool IsExactSumInline(const ExactF64Sum& sum) noexcept {
  const void* wide = nullptr;
  std::memcpy(&wide,
              reinterpret_cast<const char*>(&sum) + ExactF64Sum::Layout::wide,
              sizeof(wide));
  return wide == nullptr;
}

template <typename GetBits>
int InitialK5bWindowBase(const ExactF64Sum& sum, size_t len,
                         GetBits&& get_bits) noexcept {
  int8_t base = -1;
  std::memcpy(&base,
              reinterpret_cast<const char*>(&sum) + ExactF64Sum::Layout::base,
              sizeof(base));
  if (IsExactSumInline(sum)) {
    return (base >= ExactF64Sum::kMinWindowBase &&
            base <= ExactF64Sum::kMaxWindowBase)
               ? static_cast<int>(base)
               : kDefaultK5bWindowBase;
  }
  for (size_t i = 0; i < len; ++i) {
    const uint64_t bits = get_bits(i);
    const unsigned exp = static_cast<unsigned>((bits >> 52) & 0x7ffU);
    if (exp != 0 && exp != 0x7ffU) {
      return std::clamp(static_cast<int>((exp - 1U) / 32U),
                        ExactF64Sum::kMinWindowBase,
                        ExactF64Sum::kMaxWindowBase);
    }
  }
  return kDefaultK5bWindowBase;
}

// Accumulates a single non-empty tile (`count <= ExactF64Sum::kWindowMaxRows`)
// of IEEE-754 binary64 bit patterns into `dst` using strictly integer shifts
// and sums (no floating-point arithmetic, zero reassoc/contract). Uses
// unsigned logical shifts plus explicit negation (`neg ? -u_high : u_high`) so
// every lane's |high| <= 2^52 - 1, matching TryAddWindow3's kMaxL12 bound.
// Leaves `*dst` untouched on Status::kMemoryLimitExceeded.
template <typename GetBits>
Status AccumulateDoubleTileK5b(ExactF64Sum* dst, size_t count,
                               GetBits&& get_bits, int* window_base,
                               uint8_t* oow_streak) noexcept {
  assert(dst != nullptr);
  assert(count > 0 && count <= ExactF64Sum::kWindowMaxRows);
  const int w0 = *window_base;
  assert(w0 >= ExactF64Sum::kMinWindowBase &&
         w0 <= ExactF64Sum::kMaxWindowBase);
  const unsigned exp_base = static_cast<unsigned>(w0 * 32 + 1);
  constexpr uint64_t kMantissaMask = (uint64_t{1} << 52) - 1;
  constexpr uint64_t kImplicitBit = uint64_t{1} << 52;
  constexpr uint64_t kNegZeroBits = uint64_t{1} << 63;

  int64_t l0 = 0;
  int64_t l1 = 0;
  int64_t l2 = 0;
  bool any_non_neg_zero = false;
  bool any_oow = false;
  for (size_t i = 0; i < count; ++i) {
    const uint64_t bits = get_bits(i);
    const unsigned exp = static_cast<unsigned>((bits >> 52) & 0x7ffU);
    const unsigned rel = exp - exp_base;
    const bool in_win = rel <= 63U;
    const bool is_zero = (bits << 1) == 0;
    any_non_neg_zero = any_non_neg_zero || (bits != kNegZeroBits);
    any_oow = any_oow || (!is_zero && !in_win);
    const uint64_t m = (bits & kMantissaMask) | kImplicitBit;
    const unsigned off = rel & 31U;
    const bool is_hi = (rel & 32U) != 0U;
    const int64_t u_low = static_cast<int64_t>((m << off) & 0xffffffffULL);
    const int64_t u_high = static_cast<int64_t>(m >> (32U - off));
    const bool neg = (bits >> 63) != 0U;
    const int64_t s_low = neg ? -u_low : u_low;
    const int64_t s_high = neg ? -u_high : u_high;
    l0 += (in_win && !is_hi) ? s_low : int64_t{0};
    l1 += in_win ? (is_hi ? s_low : s_high) : int64_t{0};
    l2 += (in_win && is_hi) ? s_high : int64_t{0};
  }
  if (any_oow) [[unlikely]] {
    int first_oow_k = -1;
    for (size_t i = 0; i < count; ++i) {
      const uint64_t bits = get_bits(i);
      const unsigned exp = static_cast<unsigned>((bits >> 52) & 0x7ffU);
      if ((bits << 1) != 0 && (exp - exp_base) > 63U && exp != 0 &&
          exp != 0x7ffU) {
        first_oow_k = static_cast<int>((exp - 1U) / 32U);
        break;
      }
    }
    if (IsExactSumInline(*dst)) {
      // Inline copy stays on the stack (no Wide allocation), preserving `*dst`
      // bit-for-bit if a later row in the replayed tile hits Wide OOM.
      ExactF64Sum scratch;
      try {
        scratch = *dst;
      } catch (const std::bad_alloc&) {
        return Status::kMemoryLimitExceeded;
      }
      for (size_t i = 0; i < count; ++i) {
        if (ExactF64Sum::TryAddBits(&scratch, get_bits(i), 1) == 0) {
          return Status::kMemoryLimitExceeded;
        }
      }
      *dst = std::move(scratch);
    } else {
      for (size_t i = 0; i < count; ++i) {
        if (ExactF64Sum::TryAddBits(dst, get_bits(i), 1) == 0) {
          return Status::kMemoryLimitExceeded;
        }
      }
    }
    if (first_oow_k >= 0) {
      if (++(*oow_streak) >= 2) {
        *window_base = std::clamp(first_oow_k, ExactF64Sum::kMinWindowBase,
                                  ExactF64Sum::kMaxWindowBase);
        *oow_streak = 0;
      }
    }
    return Status::kSuccess;
  }
  *oow_streak = 0;
  const uint8_t flags = static_cast<uint8_t>(
      ExactF64Sum::kFlagSeen |
      (any_non_neg_zero ? ExactF64Sum::kFlagNonNegativeZero : uint8_t{0}));
  return ExactF64Sum::TryAddWindow3(dst, w0, l0, l1, l2, flags) != 0
             ? Status::kSuccess
             : Status::kMemoryLimitExceeded;
}

template <typename FlushTile>
Status ForEachDoubleTileK5b(const AggregateInputView& col, size_t n,
                            bool has_nulls, std::span<const uint32_t> selected,
                            FlushTile&& flush_tile) {
  constexpr size_t kMaxTile = ExactF64Sum::kWindowMaxRows;
  const auto* base_bytes = static_cast<const std::byte*>(col.f64);
  auto load_bits = [base_bytes](size_t idx) noexcept -> uint64_t {
    uint64_t bits = 0;
    std::memcpy(&bits, base_bytes + idx * sizeof(uint64_t), sizeof(bits));
    return bits;
  };
  if (selected.empty() && !has_nulls) {
    for (size_t pos = 0; pos < n; pos += kMaxTile) {
      const size_t len = std::min(kMaxTile, n - pos);
      RETURN_IF_FAIL(
          flush_tile(len, [base_bytes, pos](size_t i) noexcept -> uint64_t {
            uint64_t bits = 0;
            std::memcpy(&bits, base_bytes + (pos + i) * sizeof(uint64_t),
                        sizeof(bits));
            return bits;
          }));
    }
    return Status::kSuccess;
  }
  std::array<uint64_t, kMaxTile> buf;
  size_t buf_len = 0;
  auto flush_buf = [&]() -> Status {
    if (buf_len == 0) return Status::kSuccess;
    const size_t len = buf_len;
    buf_len = 0;
    return flush_tile(len, [&buf](size_t i) noexcept { return buf[i]; });
  };
  if (!selected.empty()) {
    for (const uint32_t r : selected) {
      if (!has_nulls || !col.IsNull(r)) {
        buf[buf_len++] = load_bits(r);
        if (buf_len == kMaxTile) {
          RETURN_IF_FAIL(flush_buf());
        }
      }
    }
    return flush_buf();
  }
  const size_t word_count = (n + 63) / 64;
  for (size_t w = 0; w < word_count; ++w) {
    uint64_t valid_mask = ValidWordMask(col.nulls, w, n);
    if (valid_mask == 0) continue;
    const size_t base = w * 64;
    if (valid_mask == ~uint64_t{0} && buf_len + 64 <= kMaxTile) {
      std::memcpy(buf.data() + buf_len, base_bytes + base * sizeof(uint64_t),
                  64 * sizeof(uint64_t));
      buf_len += 64;
      if (buf_len == kMaxTile) {
        RETURN_IF_FAIL(flush_buf());
      }
      continue;
    }
    while (valid_mask != 0) {
      const auto bit = static_cast<size_t>(std::countr_zero(valid_mask));
      valid_mask &= valid_mask - 1;
      buf[buf_len++] = load_bits(base + bit);
      if (buf_len == kMaxTile) {
        RETURN_IF_FAIL(flush_buf());
      }
    }
  }
  return flush_buf();
}

Status AccumulateFloating(const AggregateInputView& col, size_t n,
                          bool has_nulls, std::span<const uint32_t> selected,
                          AggAcc* state) {
  int window_base = kDefaultK5bWindowBase;
  uint8_t oow_streak = 0;
  bool window_initialized = false;
  return ForEachDoubleTileK5b(
      col, n, has_nulls, selected, [&](size_t len, auto&& get_bits) -> Status {
        RETURN_IF_FAIL(
            CheckAggregateCount(state->count, static_cast<uint32_t>(len)));
        const bool created = !state->total;
        if (created) {
          try {
            state->total = std::make_unique<ExactF64Sum>();
          } catch (const std::bad_alloc&) {
            return Status::kMemoryLimitExceeded;
          }
        }
        if (!window_initialized) {
          window_base = InitialK5bWindowBase(*state->total, len, get_bits);
          window_initialized = true;
        }
        const Status st = AccumulateDoubleTileK5b(
            state->total.get(), len, get_bits, &window_base, &oow_streak);
        if (!st.ok()) {
          if (created) {
            state->total.reset();
          }
          return st;
        }
        state->count += static_cast<int64_t>(len);
        return Status::kSuccess;
      });
}

std::optional<slot_t> ResolveColumnSlot(const Expression& expr,
                                        const Schema& schema) {
  if (!expr || expr->Type() != TypeTag::kColumnValue) {
    return std::nullopt;
  }
  const int off = schema.Offset(expr->AsColumnValue().GetColumnName());
  if (off >= 0 &&
      std::cmp_less_equal(off, std::numeric_limits<slot_t>::max())) {
    return static_cast<slot_t>(off);
  }
  return std::nullopt;
}

[[nodiscard]] bool ValueNeedsCasePreservation(const Value& v,
                                              size_t depth = 0) noexcept {
  if (v.IsNull() || depth >= Value::kMaxArrayNestingDepth) {
    return false;
  }
  if (v.type == VT::kVarChar) {
    if (v.IsJson() || CollationOf(v) != Collation::kCaseInsensitive) {
      return false;
    }
    return std::ranges::any_of(v.value.varchar_value, [](char c) noexcept {
      const auto uc = static_cast<unsigned char>(c);
      return (uc >= 'A' && uc <= 'Z') || uc >= 0x80U;
    });
  }
  if (v.type == VT::kStruct) {
    return std::ranges::any_of(v.StructFields(), [depth](const auto& kv) {
      return ValueNeedsCasePreservation(kv.second, depth + 1);
    });
  }
  if (v.type == VT::kArray) {
    return std::ranges::any_of(v.ArrayElements(), [depth](const Value& elem) {
      return ValueNeedsCasePreservation(elem, depth + 1);
    });
  }
  return false;
}

[[nodiscard]] Value CanonicalDisplayValue(const Value& v, size_t depth = 0) {
  if (v.IsNull() || depth >= Value::kMaxArrayNestingDepth) {
    return v;
  }
  if (v.type == VT::kDouble) {
    const double d = v.value.double_value;
    if (std::isnan(d)) {
      return Value(std::numeric_limits<double>::quiet_NaN());
    }
    if (d == 0.0) {
      return Value(0.0);
    }
    return v;
  }
  if (v.type == VT::kStruct) {
    const auto& fields = v.StructFields();
    std::vector<std::pair<std::string, Value>> out_fields;
    out_fields.reserve(fields.size());
    for (const auto& [name, field] : fields) {
      out_fields.emplace_back(name, CanonicalDisplayValue(field, depth + 1));
    }
    return Value::Struct(std::move(out_fields));
  }
  if (v.type == VT::kArray) {
    const auto& elems = v.ArrayElements();
    std::vector<Value> out_elems;
    out_elems.reserve(elems.size());
    for (const Value& elem : elems) {
      out_elems.push_back(CanonicalDisplayValue(elem, depth + 1));
    }
    return Value::Array(std::move(out_elems), v.ArrayElementSqlType());
  }
  return v;
}

// Appends the next group key column of `raw` to `canonical`, the only form
// PipelineGroupTable may hash and store. Once one column needs its source case,
// `display` (when non-null) receives the full output key.
void AppendCanonicalGroupKey(const Value& raw, size_t key_count,
                             std::vector<Value>* canonical,
                             std::vector<Value>* display, bool* has_display) {
  Value canon = CanonicalGroupAggValue(raw);
  if (display != nullptr) {
    const bool keep_orig = ValueNeedsCasePreservation(raw);
    if (keep_orig && !*has_display) {
      *has_display = true;
      display->reserve(key_count);
      display->assign(canonical->begin(), canonical->end());
    }
    if (*has_display) {
      display->push_back(keep_orig ? CanonicalDisplayValue(raw) : canon);
    }
  }
  canonical->push_back(std::move(canon));
}

// Bytes one group retains for its key: the canonical row, plus the display row
// and its map entry when the group keeps one.
[[nodiscard]] size_t GroupKeyMemoryBytes(const Row& canonical,
                                         const Row* display) noexcept {
  return EstimateRowMemoryBytes(canonical) +
         (display != nullptr ? EstimateRowMemoryBytes(*display) + 64 : 0);
}

[[nodiscard]] size_t GroupKeyMemoryBytes(const PipelineGroupTable& table,
                                         size_t gid) {
  return GroupKeyMemoryBytes(table.Key(gid), table.HasDisplayKey(gid)
                                                 ? &table.DisplayKey(gid)
                                                 : nullptr);
}

Status ExtractCanonicalKeysImpl(
    const Row& row, const Schema& schema,
    const std::vector<Expression>& group_keys,
    const std::vector<std::optional<slot_t>>& group_key_slots,
    Row* canonical_out, Row* display_out = nullptr,
    bool* has_display_diff_out = nullptr) {
  canonical_out->values_.clear();
  canonical_out->values_.reserve(group_keys.size());
  bool has_diff = false;
  if (display_out != nullptr) {
    display_out->values_.clear();
  }
  for (size_t i = 0; i < group_keys.size(); ++i) {
    Value v;
    const std::optional<slot_t> key_slot = group_key_slots[i];
    if (key_slot.has_value() && *key_slot < row.Count()) {
      v = row[*key_slot];
    } else {
      ASSIGN_OR_RETURN(Value, eval_val,
                       EvalRowExpression(group_keys[i], schema, row));
      v = std::move(eval_val);
    }
    AppendCanonicalGroupKey(
        v, group_keys.size(), &canonical_out->values_,
        display_out != nullptr ? &display_out->values_ : nullptr, &has_diff);
  }
  if (has_display_diff_out != nullptr) {
    *has_display_diff_out = has_diff;
  }
  return Status::kSuccess;
}

std::vector<OocSortKey> MakeIgnoreCollationSortKeys(size_t start_col,
                                                    size_t count) {
  std::vector<OocSortKey> keys;
  keys.reserve(count);
  for (size_t i = 0; i < count; ++i) {
    keys.push_back(
        OocSortKey{.column_index = static_cast<slot_t>(start_col + i),
                   .ignore_collation_tags = true});
  }
  return keys;
}

constexpr bool CanUseTileSpill(size_t budget_bytes) noexcept {
  // MakePartitionTileArena uses a >=256B slab billed to the query grant, and
  // aligned tile headers/padding require multiple KiB to spill/split cleanly.
  return budget_bytes == 0 || budget_bytes >= 4096;
}

size_t CompactPreAggCapBytes(size_t budget_bytes, bool spilled,
                             bool has_shared_counter) noexcept {
  if (has_shared_counter) {
    return spilled ? std::max<size_t>(size_t{8} << 10, budget_bytes)
                   : budget_bytes;
  }
  return spilled ? (budget_bytes > 0 ? std::max<size_t>(16384, budget_bytes / 4)
                                     : (2ULL << 20))
                 : budget_bytes;
}

bool WouldExceedGroupBudget(size_t group_count, size_t mem_bytes,
                            size_t budget_bytes, bool spilled,
                            bool has_shared_counter, size_t shared_mem_bytes,
                            size_t parent_budget_bytes,
                            size_t extra_delta) noexcept {
  if (group_count < 2) {
    return false;
  }
  if (has_shared_counter) {
    if (parent_budget_bytes == 0) {
      return false;
    }
    if (spilled) {
      return WillAddExceed(mem_bytes, extra_delta,
                           CompactPreAggCapBytes(budget_bytes, true, true));
    }
    const size_t min_worker_flush =
        std::max<size_t>(size_t{4} << 10, budget_bytes / 2);
    if (SaturatingAddBytes(mem_bytes, extra_delta) < min_worker_flush) {
      return false;
    }
    return WillAddExceed(shared_mem_bytes, extra_delta, parent_budget_bytes);
  }
  const size_t pre_agg_cap =
      CompactPreAggCapBytes(budget_bytes, spilled, false);
  return WillAddExceed(mem_bytes, extra_delta, pre_agg_cap);
}

[[nodiscard]] bool CanAutoGrowOperatorBudget(const PipelineContext* ctx,
                                             size_t current_budget) noexcept {
  return ctx != nullptr && current_budget > 0 && ctx->grant.AllowAutoGrow() &&
         !ctx->grant.Unlimited() && !ctx->grant.SpillRequested() &&
         !ctx->grant.IsBudgetUnderPressure() &&
         !ProcessMemoryBudget::Global().AlwaysSpillEnabled() &&
         ProcessMemoryBudget::Global().OpMemoryOverrideBytes() == 0 &&
         ctx->DopBudgetBytes() == ctx->OperatorBudgetBytes();
}

// Advances `*budget` up to `ctx->grant.OperatorBudgetBytes()` and, when needed,
// grows the query grant from idle pool headroom via `TryGrow`. When `geometric`
// is true (consume-side growth), requests at least `max(256 KiB, min(*budget/2,
// 64 MiB))` with a fallback to the exact deficit so growth stays amortized
// without failing near a cap.
[[nodiscard]] bool TryGrowOperatorBudget(PipelineContext* ctx, size_t* budget,
                                         size_t needed_peak,
                                         size_t want_bytes = 0,
                                         bool geometric = false) noexcept {
  if (budget == nullptr || *budget == 0) {
    return true;
  }
  if (!CanAutoGrowOperatorBudget(ctx, *budget)) {
    return false;
  }
  auto grant_deficit_for = [&](size_t req) noexcept -> size_t {
    const size_t granted = ctx->grant.GrantedBytes();
    const size_t used = ctx->grant.UsedBytes();
    const size_t avail = granted > used ? (granted - used) : 0;
    return req > avail ? (req - avail) : 0;
  };
  if (needed_peak > *budget) {
    const size_t grant_op = ctx->grant.OperatorBudgetBytes();
    if (grant_op >= needed_peak) {
      *budget = grant_op;
    } else {
      const size_t active =
          std::max<size_t>(1, ctx->grant.ActiveConsumerCount());
      const size_t op_deficit = needed_peak - grant_op;
      const size_t op_grow =
          (op_deficit > SIZE_MAX / active) ? SIZE_MAX : (op_deficit * active);
      const size_t min_grow = std::max(op_grow, grant_deficit_for(want_bytes));
      if (min_grow == 0 || min_grow == SIZE_MAX) {
        return false;
      }
      size_t grow = min_grow;
      if (geometric) {
        const size_t step = std::min<size_t>(
            std::max<size_t>(*budget / 2, size_t{256} << 10), size_t{64} << 20);
        grow = std::max(grow, step);
      }
      (void)(ctx->grant.TryGrow(grow) ||
             (grow > min_grow && ctx->grant.TryGrow(min_grow)));
      const size_t new_op = ctx->grant.OperatorBudgetBytes();
      if (new_op < needed_peak) {
        return false;
      }
      *budget = new_op;
    }
  }
  if (want_bytes > 0) {
    const size_t deficit = grant_deficit_for(want_bytes);
    if (deficit > 0) {
      if (!ctx->grant.TryGrow(deficit)) {
        return false;
      }
      *budget = std::max(*budget, ctx->grant.OperatorBudgetBytes());
    }
  }
  return true;
}

[[nodiscard]] bool TryGrowConsumeGroupBudget(
    PipelineContext* ctx, const ooc::PartitionAccount& partition,
    size_t worker_count, size_t* budget_bytes, size_t* parent_budget,
    size_t mem_bytes, size_t extra_delta) noexcept {
  if (partition.Partitioned() || budget_bytes == nullptr ||
      *budget_bytes == 0) {
    return false;
  }
  if (partition.Shared()) {
    if (parent_budget == nullptr || *parent_budget == 0) {
      return false;
    }
    const size_t needed =
        SaturatingAddBytes(partition.TotalWith(mem_bytes), extra_delta);
    if (!TryGrowOperatorBudget(ctx, parent_budget, needed, /*want_bytes=*/0,
                               /*geometric=*/true)) {
      return false;
    }
    *budget_bytes = std::max(*budget_bytes, PipelineContext::WorkerBudgetBytes(
                                                *parent_budget, worker_count));
    return true;
  }
  const size_t needed = SaturatingAddBytes(mem_bytes, extra_delta);
  return TryGrowOperatorBudget(ctx, budget_bytes, needed, /*want_bytes=*/0,
                               /*geometric=*/true);
}

StatusOr<Row> PackAggTableGroup(
    PipelineGroupTable* table, size_t g,
    const std::vector<const AggregateExpression*>& aggs, std::string* blob) {
  const Row& key = table->DisplayKey(g);
  std::vector<Value> packed;
  packed.reserve(key.values_.size() + aggs.size());
  for (const Value& kv : key.values_) {
    packed.push_back(kv);
  }
  for (size_t a = 0; a < aggs.size(); ++a) {
    if (aggs[a] == nullptr) {
      packed.emplace_back();
      continue;
    }
    blob->clear();
    ASSIGN_OR_RETURN(AggAcc*, state, table->StateFor(g, a));
    RETURN_IF_FAIL(state->SerializePartialState(blob));
    packed.emplace_back(std::move(*blob));
  }
  return Row(std::move(packed));
}

static_assert(sizeof(relational_detail::WideNumericSum) <= sizeof(ExactF64Sum));
constexpr size_t kSumStorageBytes = sizeof(ExactF64Sum) + 2 * sizeof(void*);

constexpr platform::UInt128 ComputePow10_38() noexcept {
  platform::UInt128 v = 1;
  for (int i = 0; i < Numeric128::kMaxPrecision; ++i) v *= 10;
  return v;
}
constexpr platform::UInt128 kNumericMaxUnscaledBound = ComputePow10_38();

// Reserve inline state for the group. Wider exponent ranges carry an
// additional memory charge for as long as they remain resident.
size_t SumStorage(const std::vector<const AggregateExpression*>& aggs,
                  std::span<const ValueType> types = {},
                  std::span<const size_t> updates = {}) noexcept {
  size_t bytes = 0;
  for (size_t index = 0;
       index < (updates.empty() ? aggs.size() : updates.size()); ++index) {
    const auto i = updates.empty() ? index : updates[index];
    if (!aggs[i]) continue;
    const auto op = aggs[i]->GetType();
    if ((op == AT::kAvg || op == AT::kSum) &&
        (types.empty() || types[i] != VT::kInt64))
      bytes += kSumStorageBytes;
  }
  return bytes;
}

[[nodiscard]] size_t EstimateAggGroupCost(
    size_t key_bytes, const std::vector<const AggregateExpression*>& aggs,
    size_t fixed_overhead) noexcept {
  return key_bytes + (aggs.size() * (sizeof(AggAcc) + 16)) + fixed_overhead +
         SumStorage(aggs);
}

[[nodiscard]] size_t GroupDistinctRetainedBytes(
    PipelineGroupTable* table, size_t gid,
    const std::vector<const AggregateExpression*>& aggs) {
  size_t total = 0;
  for (size_t a = 0; a < aggs.size(); ++a) {
    if (aggs[a] == nullptr || !aggs[a]->Distinct()) {
      continue;
    }
    auto st = table->StateFor(gid, a);
    if (st.HasValue() && st.Value()->DistinctMode()) {
      total = SaturatingAddBytes(total, st.Value()->DistinctRetainedBytes());
    }
  }
  return total;
}

[[nodiscard]] bool IsIntLikeType(ValueType t) noexcept {
  return t == VT::kInt64 || t == VT::kDate || t == VT::kTime;
}

[[nodiscard]] Value BoxIntLikeValue(ValueType t, int64_t v) {
  if (t == VT::kDate) return Value::DateFromDays(v);
  if (t == VT::kTime) return Value::TimeFromNanos(v);
  return Value(v);
}

[[nodiscard]] bool SchemaColMatchesIntOrNull(const Column& col,
                                             ValueType target) noexcept {
  return (col.Type() == target &&
          (target != VT::kInt64 || !col.IsUnsigned())) ||
         col.Type() == VT::kNull;
}

AggregateInputView BorrowFlatTileColumn(const TileColumnView& col) noexcept {
  AggregateInputView view{col.logical_type, col.phys_rows, TileNullSpan(col)};
  view.is_unsigned = col.IsUnsigned();
  view.heterogeneous = col.is_heterogeneous;
  if (col.encoding != TileEncoding::kFlat || col.is_heterogeneous ||
      col.phys_rows == 0) {
    return view;
  }
  if (IsIntLikeType(view.col_type) &&
      col.phys_type.kind == PhysTypeKind::kI64) {
    view.i64 = col.As<int64_t>();
  } else if (view.col_type == VT::kDouble &&
             col.phys_type.kind == PhysTypeKind::kF64) {
    view.f64 = col.data;
  } else if (view.col_type == VT::kNumeric) {
    if (col.phys_type.kind == PhysTypeKind::kDec64) {
      view.i64 = col.As<int64_t>();
      view.decimal_layout = DecimalLayout::kDec64;
      view.decimal_scale = col.phys_type.scale;
    } else if (col.phys_type.kind == PhysTypeKind::kDec128) {
      view.dec128 = col.As<Decimal128Bits>();
      view.decimal_layout = DecimalLayout::kDec128;
      view.decimal_scale = col.phys_type.scale;
    } else if (col.phys_type.kind == PhysTypeKind::kBoxedValue) {
      view.numeric = col.As<Value>();
    }
  } else if (view.col_type == VT::kBytes &&
             col.phys_type.kind == PhysTypeKind::kSlice16) {
    view.slices = col.As<StringSlice>();
  } else if (view.col_type == VT::kVarChar &&
             col.phys_type.kind == PhysTypeKind::kSlice16 &&
             col.collation == Collation::kNone && !col.has_mixed_collation &&
             !col.is_json) {
    view.slices = col.As<StringSlice>();
  }
  return view;
}

StatusOr<const int64_t*> WidenIntTileColumn(const TileColumnView& col,
                                            TileArena& arena) {
  const uint32_t n = col.phys_rows;
  ASSIGN_OR_RETURN(int64_t*, dst, arena.AllocTypedPadded<int64_t>(n, false));
  if (col.encoding == TileEncoding::kForBp &&
      col.phys_type.kind == PhysTypeKind::kI64 && n > 0U) {
    const auto& fb = col.meta.for_bp;
    bool unpacked = false;
    if (fb.bit_width == 0U) {
      std::fill_n(dst, n, fb.base);
      unpacked = true;
    } else if (fb.bit_width <= 64U && col.data != nullptr) {
      const auto* src = static_cast<const uint8_t*>(col.data);
      const auto base_u = static_cast<uint64_t>(fb.base);
      if (fb.fastlanes &&
          fb.packed_bytes >= fastlanes::TileByteSize(fb.bit_width) &&
          fb.first_row <= fastlanes::kTileSize &&
          n <= fastlanes::kTileSize - fb.first_row) {
        if (fb.first_row == 0U && n == fastlanes::kTileSize) {
          fastlanes::UnpackTile1024ForI64(src, fb.bit_width, base_u, fb.stride,
                                          dst);
        } else {
          int64_t tmp[fastlanes::kTileSize];
          fastlanes::UnpackTile1024ForI64(src, fb.bit_width, base_u, fb.stride,
                                          tmp);
          std::memcpy(dst, tmp + fb.first_row, n * sizeof(int64_t));
        }
        unpacked = true;
      } else if (!fb.fastlanes && !fb.msb_first && fb.first_row == 0U &&
                 fb.packed_bytes >=
                     fastlanes::PackedByteSize(n, fb.bit_width)) {
        fastlanes::UnpackLeBitsForI64(src, n, fb.bit_width, base_u, fb.stride,
                                      dst);
        unpacked = true;
      }
    }
    if (unpacked) {
      if (col.HasNulls()) {
        const uint32_t words = (n + 63U) / 64U;
        for (uint32_t w = 0; w < words; ++w) {
          uint64_t bits = col.null_bm[w];
          const uint32_t base_r = w * 64U;
          while (bits != 0ULL) {
            const uint32_t r =
                base_r + static_cast<uint32_t>(std::countr_zero(bits));
            if (r >= n) break;
            dst[r] = 0;
            bits &= bits - 1ULL;
          }
        }
      }
      return dst;
    }
  }
  if (!col.HasNulls()) {
    for (uint32_t r = 0; r < n; ++r) {
      dst[r] = tile_detail::ReadIntPhysical(col, r);
    }
  } else {
    for (uint32_t r = 0; r < n; ++r) {
      dst[r] = col.IsNullPhysical(r) ? 0 : tile_detail::ReadIntPhysical(col, r);
    }
  }
  return dst;
}

// Borrows a flat TileColumnView with zero copy; flattens/widens non-flat
// encodings (kConst/kDict/kRle/kForBp) and narrow integers (kI1..kI32) into
// `scratch` when `need_values` is true and the column is not all-NULL.
StatusOr<AggregateInputView> BorrowOrFlattenTileColumn(
    const TileColumnView& col, bool need_values, TileArena& scratch,
    bool* is_all_null_out = nullptr, bool flatten_varchar = false) {
  if (col.encoding == TileEncoding::kRowRef ||
      col.phys_type.kind == PhysTypeKind::kRowRef) {
    return StatusError(SC::kInvalidArgument,
                       "cannot aggregate unresolved kRowRef column");
  }
  const bool all_null = col.logical_type == VT::kNull ||
                        col.phys_type.kind == PhysTypeKind::kNull ||
                        col.IsAllNull();
  if (is_all_null_out != nullptr) {
    *is_all_null_out = all_null;
  }
  AggregateInputView view = BorrowFlatTileColumn(col);
  if (!need_values || all_null || col.is_heterogeneous || col.phys_rows == 0) {
    return view;
  }
  if (IsIntLikeType(col.logical_type) &&
      tile_detail::IsIntLikePhysKind(col.phys_type.kind)) {
    if (view.i64 == nullptr) {
      ASSIGN_OR_RETURN(const int64_t*, widened,
                       WidenIntTileColumn(col, scratch));
      view.i64 = widened;
    }
    return view;
  }
  if ((col.logical_type == VT::kDouble &&
       col.phys_type.kind == PhysTypeKind::kF64 && view.f64 == nullptr) ||
      (col.logical_type == VT::kNumeric &&
       (col.phys_type.kind == PhysTypeKind::kDec64 ||
        col.phys_type.kind == PhysTypeKind::kDec128 ||
        col.phys_type.kind == PhysTypeKind::kBoxedValue) &&
       view.i64 == nullptr && view.dec128 == nullptr &&
       view.numeric == nullptr) ||
      ((col.logical_type == VT::kBytes ||
        (flatten_varchar && col.logical_type == VT::kVarChar &&
         col.collation == Collation::kNone && !col.has_mixed_collation &&
         !col.is_json)) &&
       col.phys_type.kind == PhysTypeKind::kSlice16 &&
       view.slices == nullptr)) {
    ASSIGN_OR_RETURN(TileColumnView, flat,
                     TileView::FlattenColumn(col, nullptr, col.phys_rows,
                                             scratch, /*copy_strings=*/false));
    return BorrowFlatTileColumn(flat);
  }
  return view;
}

template <typename Fn>
Status RunParallelScoped(PipelineContext* ctx, size_t count, Fn&& fn) {
  const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
  std::vector<Status> statuses(count, Status::kSuccess);
  const Status par_st = RunParallelTasks(count, [&](size_t idx) {
    Transaction::ScopedThreadStatementDeadline deadline_guard(deadline_ns);
    OocQueryScope ooc_scope(&ctx->ooc_metrics, &ctx->grant);
    statuses[idx] = RunExceptionSafe([&]() -> Status { return fn(idx); });
  });
  RETURN_IF_FAIL(par_st);
  for (const Status& st : statuses) {
    RETURN_IF_FAIL(st);
  }
  return Status::kSuccess;
}

// Reports uncompressed in-memory output bytes to L1a wave-boundary observers
// when the underlying source omits out-of-line StringSlice payloads
// (TileVectorSource) or reports compressed on-disk bytes
// (SpillableStoreSource).
class SizedPipelineSource final : public PipelineSource {
 public:
  SizedPipelineSource(std::shared_ptr<PipelineSource> inner, uint64_t bytes)
      : inner_(std::move(inner)), bytes_(bytes) {}

  Status Open(PipelineContext* ctx) override { return inner_->Open(ctx); }
  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override {
    return inner_->NextTile(ctx, arena, out, max_rows);
  }
  bool CanReset() const noexcept override { return inner_->CanReset(); }
  Status Reset(PipelineContext* ctx) override { return inner_->Reset(ctx); }
  bool SupportsParallelPull() const noexcept override {
    return inner_->SupportsParallelPull();
  }
  bool SupportsParallelRoot() const noexcept override {
    return inner_->SupportsParallelRoot();
  }
  Status OpenParallel(PipelineContext* ctx, size_t worker_count) override {
    return inner_->OpenParallel(ctx, worker_count);
  }
  StatusOr<bool> NextTileParallel(PipelineContext* ctx, size_t worker_id,
                                  TileArena& arena, TileView* out,
                                  size_t max_rows) override {
    return inner_->NextTileParallel(ctx, worker_id, arena, out, max_rows);
  }
  void ReleaseParallelWorker(size_t worker_id) noexcept override {
    inner_->ReleaseParallelWorker(worker_id);
  }
  std::optional<uint64_t> EstimatedRowCount() const noexcept override {
    return inner_->EstimatedRowCount();
  }
  std::optional<uint64_t> ObservedStateBytes() const noexcept override {
    return bytes_;
  }
  std::optional<size_t> MaxParallelWorkers(PipelineContext* ctx) override {
    return inner_->MaxParallelWorkers(ctx);
  }
  std::string Describe() const override { return inner_->Describe(); }

 private:
  std::shared_ptr<PipelineSource> inner_;
  uint64_t bytes_{0};
};

std::shared_ptr<PipelineSource> WrapWithObservedBytes(
    std::shared_ptr<PipelineSource> inner, uint64_t bytes) {
  if (inner && inner->ObservedStateBytes().value_or(0) < bytes) {
    return std::make_shared<SizedPipelineSource>(std::move(inner), bytes);
  }
  return inner;
}

struct BufferedRowSpillSink {
  BufferedRowSpillSink(
      PipelineContext* ctx_in, size_t budget_in,
      std::optional<QueryMemoryGrant::LocalBatchCache>* cache_in)
      : ctx(ctx_in), budget_bytes(budget_in), grant_cache(cache_in) {}

  PipelineContext* ctx{nullptr};
  size_t budget_bytes{0};
  std::optional<QueryMemoryGrant::LocalBatchCache>* grant_cache{nullptr};
  std::vector<Row> out_rows;
  std::unique_ptr<SpillableStore> ready_store;
  size_t out_count{0};
  size_t out_rows_bytes{0};
  size_t total_row_bytes{0};

  Status ReserveHint(size_t reserve_groups) {
    if (reserve_groups == 0) {
      return Status::kSuccess;
    }
    const size_t cap_hint =
        budget_bytes > 0
            ? std::min<size_t>(reserve_groups,
                               std::max<size_t>(64, budget_bytes / 64))
            : reserve_groups;
    return RunAllocSafe([&]() -> Status {
      out_rows.reserve(cap_hint);
      return Status::kSuccess;
    });
  }

  Status Append(Row&& row) {
    const size_t out_rb = EstimateRowMemoryBytes(row);
    if (ready_store != nullptr) {
      RETURN_IF_FAIL(ready_store->AppendRow(row));
      total_row_bytes = SaturatingAddBytes(total_row_bytes, out_rb);
      ++out_count;
      return Status::kSuccess;
    }
    const bool over_budget =
        !out_rows.empty() &&
        WillAddExceed(out_rows_bytes, out_rb, budget_bytes);
    const bool grant_ok = !over_budget && (!grant_cache->has_value() ||
                                           (*grant_cache)->Reserve(out_rb));
    if ((over_budget || !grant_ok) && ctx != nullptr) {
      SpillableStore::Options sopts;
      sopts.spill_store = &ctx->spill_store;
      sopts.memory_budget_bytes = budget_bytes;
      sopts.grant = &ctx->grant;
      sopts.force_spill = true;
      ready_store = std::make_unique<SpillableStore>(sopts);
      size_t spill_iter = 0;
      for (const Row& rr : out_rows) {
        if ((spill_iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(CheckOocCancel(ctx));
        }
        RETURN_IF_FAIL(ready_store->AppendRow(rr));
      }
      std::vector<Row>().swap(out_rows);
      if (grant_cache->has_value() && out_rows_bytes > 0) {
        (*grant_cache)->Release(out_rows_bytes);
      }
      out_rows_bytes = 0;
      RETURN_IF_FAIL(ready_store->AppendRow(row));
      total_row_bytes = SaturatingAddBytes(total_row_bytes, out_rb);
      ++out_count;
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(RunAllocSafeWithRollback(
        [&]() -> Status {
          out_rows.push_back(std::move(row));
          return Status::kSuccess;
        },
        [&]() {
          if (grant_ok && grant_cache->has_value()) {
            (*grant_cache)->Release(out_rb);
          }
        }));
    out_rows_bytes = SaturatingAddBytes(out_rows_bytes, out_rb);
    total_row_bytes = SaturatingAddBytes(total_row_bytes, out_rb);
    ++out_count;
    return Status::kSuccess;
  }

  StatusOr<std::shared_ptr<PipelineSource>> Finish(
      const std::string& label, size_t release_live_bytes,
      std::optional<QueryMemoryGrant::ActiveConsumerGuard>* guard) {
    if (ready_store != nullptr) {
      RETURN_IF_FAIL(ready_store->Seal());
      RETURN_IF_FAIL(ready_store->ResetCursor());
      if (grant_cache->has_value()) {
        (*grant_cache)->ReleaseAll();
      }
      grant_cache->reset();
      guard->reset();
      return WrapWithObservedBytes(
          std::make_shared<SpillableStoreSource>(std::move(ready_store),
                                                 label + "Output"),
          total_row_bytes);
    }
    if (grant_cache->has_value() && release_live_bytes > 0) {
      (*grant_cache)->Release(release_live_bytes);
    }
    auto out_guard = std::move(*guard);
    guard->reset();
    auto out_cache = std::move(*grant_cache);
    grant_cache->reset();
    return std::make_shared<RowVectorSource>(
        std::move(out_rows), label + "Output", std::move(out_guard),
        std::move(out_cache));
  }
};

StatusOr<bool> TryBulkAccumulateColumn(
    const AggregateExpression* agg, AggAcc* state,
    const AggregateInputView& col, size_t n,
    std::span<const uint32_t> selected = {}) {
  if (agg == nullptr || state == nullptr) {
    return false;
  }
  if (state->IsDone()) {
    return true;
  }
  const bool is_simple_distinct_count =
      agg->Distinct() && agg->GetType() == AT::kCount &&
      !LambAggregateTraits::CountStar(*agg) && !agg->HasWhereFilter() &&
      !agg->NeedsGroupContext() && !agg->HasInnerGroupBy() &&
      agg->GetPartialMode() == PartialAggMode::kNone && state->DistinctMode();
  if (!LambAggregateTraits::SimpleRawInput(*agg) && !is_simple_distinct_count) {
    return false;
  }
  const AggregationType agg_type = agg->GetType();
  const size_t active_n = selected.empty() ? n : selected.size();
  if (active_n == 0) {
    return true;
  }
  if (LambAggregateTraits::CountStar(*agg)) {
    state->count += static_cast<int64_t>(active_n);
    return true;
  }
  if (col.heterogeneous || (selected.empty() && col.size != n)) {
    return false;
  }
  const bool is_all_null = (col.col_type == VT::kNull);
  const bool has_nulls = !is_all_null && HasNullBits(col.nulls, col.size);

  if (agg_type == AT::kCount) {
    if (is_all_null) {
      return true;
    }
    if (is_simple_distinct_count) {
      if (col.col_type == VT::kDouble && col.f64 != nullptr) {
        RETURN_IF_FAIL(RunAllocSafe(
            [&]() {
              state->AddDistinctDoubleBatch(col.f64, n, col.nulls, has_nulls,
                                            selected);
            },
            "distinct double set out of memory", SC::kMemoryLimitExceeded));
        return true;
      }
      if (IsIntLikeType(col.col_type) && !col.is_unsigned &&
          col.i64 != nullptr) {
        RETURN_IF_FAIL(RunAllocSafe(
            [&]() {
              state->AddDistinctIntBatch(col.i64, n, col.nulls, has_nulls,
                                         selected);
            },
            "distinct int set out of memory", SC::kMemoryLimitExceeded));
        return true;
      }
      return false;
    }
    if (selected.empty()) {
      state->count += static_cast<int64_t>(CountValidRows(col));
    } else if (!has_nulls) {
      state->count += static_cast<int64_t>(selected.size());
    } else {
      int64_t valid = 0;
      for (const uint32_t r : selected) {
        if (!col.IsNull(r)) {
          ++valid;
        }
      }
      state->count += valid;
    }
    return true;
  }
  if (is_all_null) {
    return agg_type == AT::kSum || agg_type == AT::kAvg ||
           agg_type == AT::kMin || agg_type == AT::kMax ||
           agg_type == AT::kAnyValue || agg_type == AT::kBitAnd ||
           agg_type == AT::kBitOr || agg_type == AT::kBitXor ||
           !selected.empty();
  }
  if (col.col_type == VT::kNumeric &&
      (agg_type == AT::kSum || agg_type == AT::kAvg || agg_type == AT::kMin ||
       agg_type == AT::kMax)) {
    const bool is_dec64 =
        col.decimal_layout == DecimalLayout::kDec64 && col.i64 != nullptr;
    const bool is_dec128 =
        col.decimal_layout == DecimalLayout::kDec128 && col.dec128 != nullptr;
    if (!is_dec64 && !is_dec128 && !col.numeric && !col.numeric_words)
      return false;
    // Ordered accumulator transitions retain decimal scale and checked
    // overflow. Never read a NULL lane's unspecified pointer word.
    for (size_t i = 0; i < active_n; ++i) {
      if (i && (i & 4095U) == 0) RETURN_IF_FAIL(CheckOocCancel(nullptr));
      const size_t r = selected.empty() ? i : selected[i];
      if (has_nulls && col.IsNull(r)) continue;
      if (is_dec64) {
        RETURN_IF_FAIL(state->Add(
            Value::Numeric(Decimal64ToNumeric(col.i64[r], col.decimal_scale))));
      } else if (is_dec128) {
        RETURN_IF_FAIL(state->Add(
            Value::Numeric(col.dec128[r].ToNumeric(col.decimal_scale))));
      } else if (col.numeric) {
        RETURN_IF_FAIL(state->Add(col.numeric[r]));
      } else {
        const auto* value =
            std::bit_cast<const Numeric128*>(col.numeric_words[r]);
        if (!value) return Status::kCorrupt;
        RETURN_IF_FAIL(state->Add(Value::Numeric(*value)));
      }
    }
    return true;
  }
  const auto& null_bitmap = col.nulls;

  switch (agg_type) {
    case AT::kSum:
    case AT::kAvg: {
      if (col.col_type == VT::kInt64 && !col.is_unsigned &&
          !state->sum_is_uint64 &&
          (agg_type == AT::kAvg || !state->total_is_double) &&
          !state->total_is_numeric) {
        if (!col.i64) {
          return false;
        }
        const int64_t* data = col.i64;
        platform::Int128 subtotal = 0;
        int64_t valid = 0;
        auto add_i64 = [&](size_t idx) {
          subtotal += data[idx];
          ++valid;
        };
        ForEachActiveCell(
            col, n, has_nulls, selected,
            [&](size_t base, size_t len) {
              for (size_t i = 0; i < len; ++i) {
                add_i64(base + i);
              }
            },
            add_i64);
        RETURN_IF_FAIL(state->AddSignedSum(subtotal, valid));
        if (valid > 0 && state->total_is_double && state->int_total == 0) {
          state->Floating().Add(0.0);
        }
        return true;
      }
      if (col.col_type == VT::kDouble) {
        if (!col.f64) {
          return false;
        }
        const int64_t before = state->count;
        const Status st =
            AccumulateFloating(col, n, has_nulls, selected, state);
        if (before != state->count) {
          if (!state->total_is_double && !state->total_is_numeric &&
              before > 0 && state->int_total == 0) {
            state->Floating().Add(0.0);
          }
          state->total_is_double = true;
          if (agg_type == AT::kSum)
            state->sum_saw_infinite_input_ = state->total->InfiniteInput();
        }
        RETURN_IF_FAIL(st);
        return true;
      }
      return false;
    }

    case AT::kMin:
    case AT::kMax: {
      const bool is_min = (agg_type == AT::kMin);
      if (IsIntLikeType(col.col_type)) {
        if (!col.i64) {
          return false;
        }
        const int64_t* data = col.i64;
        if (col.is_unsigned && col.col_type == VT::kInt64) {
          RETURN_IF_FAIL(AccumulateExtremeInt<uint64_t>(
              col, n, has_nulls, selected, is_min, state,
              [data](size_t i) { return static_cast<uint64_t>(data[i]); },
              [](uint64_t v) {
                return Value(static_cast<int64_t>(v)).WithUnsigned();
              }));
          return true;
        }
        const ValueType col_type = col.col_type;
        RETURN_IF_FAIL(AccumulateExtremeInt<int64_t>(
            col, n, has_nulls, selected, is_min, state,
            [data](size_t i) { return data[i]; },
            [col_type](int64_t v) { return BoxIntLikeValue(col_type, v); }));
        return true;
      }
      if (col.col_type == VT::kDouble) {
        if (!col.f64) {
          return false;
        }
        bool any_nan = false;
        RETURN_IF_FAIL(AccumulateExtremeInt<double>(
            col, n, has_nulls, selected, is_min, state,
            [&col, &any_nan](size_t i) {
              const double v = col.DoubleAt(i);
              any_nan |= std::isnan(v);
              return v;
            },
            [&any_nan](double v) {
              return Value(any_nan ? std::numeric_limits<double>::quiet_NaN()
                                   : v);
            }));
        return true;
      }
      return false;
    }

    case AT::kBitAnd:
    case AT::kBitOr:
    case AT::kBitXor: {
      if (!selected.empty() || col.col_type != VT::kInt64 || !col.i64) {
        return false;
      }
      const int64_t* data = col.i64;
      auto combine = [agg_type](uint64_t a, uint64_t b) noexcept -> uint64_t {
        if (agg_type == AT::kBitAnd) {
          return a & b;
        }
        return agg_type == AT::kBitOr ? (a | b) : (a ^ b);
      };
      const uint64_t identity =
          agg_type == AT::kBitAnd ? ~uint64_t{0} : uint64_t{0};
      uint64_t acc = identity;
      bool any_valid = false;
      ForEachValidWordRange(
          null_bitmap, n, has_nulls,
          [&](size_t base, size_t len) {
            any_valid = true;
            acc = combine(acc, ReduceUnrolled4(
                                   base, len, identity,
                                   [data](size_t i) {
                                     return static_cast<uint64_t>(data[i]);
                                   },
                                   combine));
          },
          [&](size_t idx) {
            any_valid = true;
            acc = combine(acc, static_cast<uint64_t>(data[idx]));
          });
      if (any_valid) {
        const auto folded = static_cast<int64_t>(acc);
        RETURN_IF_FAIL(state->Add(col.is_unsigned ? Value(folded).WithUnsigned()
                                                  : Value(folded)));
      }
      return true;
    }

    default:
      return false;
  }
}

struct RleRunLenCache {
  uint64_t run_id{0};
  uint32_t run_count{0};
  uint32_t phys_rows{0};
  const uint32_t* run_ends{nullptr};
  const uint64_t* run_null_bm{nullptr};
  uint64_t run_null_hash{0};
  uint64_t non_null_rows{0};
  std::vector<uint32_t> lens;
};

[[nodiscard]] uint64_t HashRunNullBitmap(const uint64_t* nbm,
                                         uint32_t rcnt) noexcept {
  if (nbm == nullptr || rcnt == 0) {
    return 0;
  }
  const size_t words = TileNullWords(rcnt);
  return HashBytes64(std::string_view(reinterpret_cast<const char*>(nbm),
                                      words * sizeof(uint64_t)));
}

StatusOr<bool> TryBulkAccumulateUngroupedRleInt(const AggregateExpression* agg,
                                                AggAcc* state,
                                                const TileColumnView& col,
                                                RleRunLenCache* rle_cache) {
  if (col.encoding != TileEncoding::kRle || col.meta.rle.run_count == 0 ||
      col.meta.rle.run_ends == nullptr ||
      col.phys_type.kind != PhysTypeKind::kI64 ||
      !IsIntLikeType(col.logical_type) || col.IsUnsigned()) {
    return false;
  }
  const AT agg_type = agg->GetType();
  if (agg_type != AT::kCount && agg_type != AT::kSum && agg_type != AT::kAvg &&
      agg_type != AT::kMin && agg_type != AT::kMax) {
    return false;
  }
  if (agg_type != AT::kCount && col.data == nullptr) {
    return false;
  }
  if ((agg_type == AT::kSum || agg_type == AT::kAvg) &&
      (col.logical_type != VT::kInt64 || state->sum_is_uint64 ||
       (agg_type == AT::kSum && state->total_is_double) ||
       state->total_is_numeric)) {
    return false;
  }
  const uint32_t rcnt = col.meta.rle.run_count;
  const uint64_t rid = col.meta.rle.run_id;
  const uint32_t* ends = col.meta.rle.run_ends;
  const uint64_t* nbm = col.meta.rle.run_null_bm;
  const uint64_t null_hash = HashRunNullBitmap(nbm, rcnt);
  const bool cache_hit =
      rle_cache != nullptr && rid != 0 && rle_cache->run_id == rid &&
      rle_cache->run_count == rcnt && rle_cache->phys_rows == col.phys_rows &&
      rle_cache->run_ends == ends && rle_cache->run_null_bm == nbm &&
      rle_cache->run_null_hash == null_hash && rle_cache->lens.size() == rcnt;
  std::vector<uint32_t> local_lens;
  std::vector<uint32_t>* lens = &local_lens;
  uint64_t non_null_rows = 0;
  if (cache_hit) {
    lens = &rle_cache->lens;
    non_null_rows = rle_cache->non_null_rows;
  } else {
    if (rle_cache != nullptr && rid != 0) {
      lens = &rle_cache->lens;
    }
    if (!RunAllocSafe([&]() { lens->resize(rcnt); },
                      "rle run-len cache alloc failed")
             .ok()) {
      if (rle_cache != nullptr && lens == &rle_cache->lens) {
        rle_cache->run_id = 0;
      }
      return false;
    }
    uint32_t prev = 0;
    for (uint32_t i = 0; i < rcnt; ++i) {
      const uint32_t e = ends[i];
      if (e <= prev || e > col.phys_rows) {
        if (rle_cache != nullptr && lens == &rle_cache->lens) {
          rle_cache->run_id = 0;
        }
        return Status::kCorrupt;
      }
      const uint32_t len = (nbm != nullptr && tile_detail::TestNullBit(nbm, i))
                               ? 0U
                               : (e - prev);
      (*lens)[i] = len;
      non_null_rows += len;
      prev = e;
    }
    if (prev != col.phys_rows) {
      if (rle_cache != nullptr && lens == &rle_cache->lens) {
        rle_cache->run_id = 0;
      }
      return Status::kCorrupt;
    }
    if (rle_cache != nullptr && rid != 0) {
      rle_cache->run_id = rid;
      rle_cache->run_count = rcnt;
      rle_cache->phys_rows = col.phys_rows;
      rle_cache->run_ends = ends;
      rle_cache->run_null_bm = nbm;
      rle_cache->run_null_hash = null_hash;
      rle_cache->non_null_rows = non_null_rows;
    }
  }
  if (agg_type == AT::kCount) {
    state->count += static_cast<int64_t>(non_null_rows);
    return true;
  }
  if (non_null_rows == 0) {
    return true;
  }
  const auto* vals = col.As<int64_t>();
  if (agg_type == AT::kSum || agg_type == AT::kAvg) {
    platform::Int128 subtotal = 0;
    for (uint32_t i = 0; i < rcnt; ++i) {
      const uint32_t len = (*lens)[i];
      if (len == 0) continue;
      subtotal += static_cast<platform::Int128>(vals[i]) *
                  static_cast<platform::Int128>(len);
    }
    RETURN_IF_FAIL(
        state->AddSignedSum(subtotal, static_cast<int64_t>(non_null_rows)));
    if (state->total_is_double && state->int_total == 0) {
      state->Floating().Add(0.0);
    }
    return true;
  }
  const bool is_min = (agg_type == AT::kMin);
  bool have = false;
  int64_t best = 0;
  for (uint32_t i = 0; i < rcnt; ++i) {
    if ((*lens)[i] == 0) continue;
    const int64_t v = vals[i];
    if (!have || (is_min ? (v < best) : (v > best))) {
      best = v;
      have = true;
    }
  }
  if (!have) {
    return true;
  }
  Value out_val =
      col.logical_type == VT::kDate
          ? Value::DateFromDays(best)
          : (col.logical_type == VT::kTime ? Value::TimeFromNanos(best)
                                           : Value(best));
  RETURN_IF_FAIL(state->Add(std::move(out_val)));
  return true;
}

StatusOr<bool> TryBulkAccumulateUngroupedColumn(
    const AggregateExpression* agg, AggAcc* state, const TileView& input,
    const Schema& input_schema, TileArena& scratch,
    std::span<const uint32_t> selected = {},
    RleRunLenCache* rle_cache = nullptr) {
  if (agg == nullptr || state == nullptr) {
    return false;
  }
  const bool is_simple_distinct_count =
      agg->Distinct() && agg->GetType() == AT::kCount &&
      !LambAggregateTraits::CountStar(*agg) && !agg->HasWhereFilter() &&
      !agg->NeedsGroupContext() && !agg->HasInnerGroupBy() &&
      agg->GetPartialMode() == PartialAggMode::kNone && state->DistinctMode();
  if (!LambAggregateTraits::SimpleRawInput(*agg) && !is_simple_distinct_count) {
    return false;
  }
  const size_t n = input.Size();
  if (state->IsDone() || (selected.empty() ? n : selected.size()) == 0) {
    return true;
  }
  if (LambAggregateTraits::CountStar(*agg)) {
    state->count +=
        static_cast<int64_t>(selected.empty() ? n : selected.size());
    return true;
  }
  const auto off = ResolveColumnSlot(agg->Child(), input_schema);
  if (!off.has_value() || static_cast<size_t>(*off) >= input.ColumnCount()) {
    return false;
  }
  const TileColumnView& col = input.Col(static_cast<size_t>(*off));
  if (input.HasSelection()) {
    if (!selected.empty()) {
      return false;
    }
    selected = input.Selection();
  }
  if (col.phys_rows != input.PhysicalSize() || col.is_heterogeneous ||
      col.encoding == TileEncoding::kRowRef) {
    return false;
  }
  if (col.logical_type == VT::kNull ||
      col.phys_type.kind == PhysTypeKind::kNull || col.IsAllNull()) {
    const AggregateInputView null_view{VT::kNull, col.phys_rows, {}};
    return TryBulkAccumulateColumn(agg, state, null_view, n, selected);
  }
  if (selected.empty() && !agg->Distinct() &&
      col.encoding == TileEncoding::kRle) {
    ASSIGN_OR_RETURN(
        bool, rle_done,
        TryBulkAccumulateUngroupedRleInt(agg, state, col, rle_cache));
    if (rle_done) {
      return true;
    }
  }
  scratch.Reset();
  ASSIGN_OR_RETURN(
      AggregateInputView, view,
      BorrowOrFlattenTileColumn(
          col, agg->GetType() != AT::kCount || agg->Distinct(), scratch));
  return TryBulkAccumulateColumn(agg, state, view, n, selected);
}

bool IsStrippableDistinctAgg(const AggregateExpression* agg) {
  const AggregationType t = agg->GetType();
  return !agg->HasWhereFilter() && !agg->NeedsGroupContext() &&
         !agg->HasInnerGroupBy() && agg->Child() != nullptr &&
         (t == AT::kCount || t == AT::kSum || t == AT::kAvg);
}

Status EvalDistinctChild(const Expression& child, std::optional<slot_t> slot,
                         size_t raw_width, const Schema& schema, const Row& raw,
                         Value* out) {
  if (slot.has_value() && *slot < raw_width && *slot < raw.Count()) {
    *out = raw[*slot];
    return Status::kSuccess;
  }
  ASSIGN_OR_RETURN(Value, ev, EvalRowExpression(child, schema, raw));
  *out = std::move(ev);
  return Status::kSuccess;
}

// Returns the indices of plain DISTINCT aggregates when `aggregates` contains
// one or more plain DISTINCT aggregates sharing the same child expression.
[[nodiscard]] std::vector<size_t> SharedStrippableDistinctAggregates(
    const std::vector<const AggregateExpression*>& aggregates,
    bool has_collection_agg) {
  if (has_collection_agg || aggregates.empty()) {
    return {};
  }
  std::vector<size_t> indices;
  std::string shared_child;
  for (size_t i = 0; i < aggregates.size(); ++i) {
    const AggregateExpression* agg = aggregates[i];
    if (agg == nullptr) {
      return {};
    }
    if (!agg->Distinct()) {
      continue;
    }
    if (!IsStrippableDistinctAgg(agg)) {
      return {};
    }
    const std::string child_str = agg->Child()->ToString();
    if (indices.empty()) {
      shared_child = child_str;
    } else if (child_str != shared_child) {
      return {};
    }
    indices.push_back(i);
  }
  return indices;
}

StatusOr<Row> FinishGroup(PipelineGroupTable& table, size_t group,
                          std::span<const AggregateExpression* const> outputs,
                          std::span<const size_t> slots) {
  const Row& key = table.DisplayKey(group);
  std::vector<Value> values;
  values.reserve(key.values_.size() + outputs.size());
  for (const Value& value : key.values_) {
    values.push_back(value);
  }
  for (size_t i = 0; i < outputs.size(); ++i) {
    if (outputs[i] == nullptr) {
      values.emplace_back();
      continue;
    }
    const size_t slot = slots.empty() ? i : slots[i];
    ASSIGN_OR_RETURN(AggAcc*, state, table.StateFor(group, slot));
    const auto kind = outputs[i]->GetType();
    const auto pmode = outputs[i]->GetPartialMode();
    Value finished;
    if ((pmode == PartialAggMode::kPartial ||
         pmode == PartialAggMode::kCombine) &&
        (kind == AT::kSum || kind == AT::kAvg)) {
      if (state->count > 0) {
        std::string bytes;
        RETURN_IF_FAIL(state->SerializePartialState(&bytes));
        finished = Value::Bytes(std::move(bytes));
      }
    } else if (!slots.empty() && (kind == AT::kSum || kind == AT::kAvg)) {
      ASSIGN_OR_RETURN(Value, total_val, state->TryFinishTotal(kind));
      finished = std::move(total_val);
    } else {
      ASSIGN_OR_RETURN(Value, fin_val, state->TryFinish());
      finished = std::move(fin_val);
    }
    values.push_back(std::move(finished));
  }
  return Row(std::move(values));
}

}  // namespace

struct CompactLeafMerger {
  virtual ~CompactLeafMerger() = default;
  virtual Status MergeTile(TileView&& tile,
                           QueryMemoryGrant::LocalBatchCache* grant_cache,
                           bool* fallback) = 0;
  [[nodiscard]] virtual bool Empty() const noexcept = 0;
  [[nodiscard]] virtual size_t Size() const noexcept = 0;
  virtual Status CheckAllSumOverflows(PipelineContext* ctx) const = 0;
  [[nodiscard]] virtual StatusOr<TileView> EmitChunk(PipelineContext* ctx,
                                                     TileArena& arena,
                                                     size_t base,
                                                     size_t count) const = 0;
  [[nodiscard]] virtual StatusOr<Row> BuildRow(size_t g) const = 0;
  virtual void Reset() noexcept = 0;
};

struct CompactLeafAccess {
  struct StateSlice {
    static constexpr uint32_t kContiguous =
        std::numeric_limits<uint32_t>::max();
    uint32_t state_idx{0};
    uint32_t base{0};
    uint32_t count{0};
    uint32_t gid_buf_idx{kContiguous};
  };

  static std::unique_ptr<CompactLeafMerger> TryMake(
      size_t ng, const Schema& output_schema,
      const std::vector<const AggregateExpression*>& physical_aggs,
      const std::vector<const AggregateExpression*>& outputs,
      const std::shared_ptr<const StateBindings>& layout, size_t budget_bytes,
      bool partial_mode, bool compact_only, bool has_collection_agg,
      bool has_distinct_state_agg);

  static std::shared_ptr<PipelineSource> MakeStreamingSource(
      std::shared_ptr<const StateBindings> compact_layout,
      std::unique_ptr<OocGroupAggSink::CompactState> compact,
      std::vector<Expression> aggregate_owners,
      std::vector<const AggregateExpression*> aggregates, Schema output_schema,
      size_t total_groups, uint64_t observed_bytes, std::string label,
      std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache,
      std::optional<QueryMemoryGrant::ActiveConsumerGuard> consumer_guard);

  static std::shared_ptr<PipelineSource> MakeStreamingMultiSource(
      std::shared_ptr<const StateBindings> compact_layout,
      std::vector<std::unique_ptr<OocGroupAggSink::CompactState>> states,
      std::vector<std::unique_ptr<uint32_t[]>> gid_buffers,
      std::vector<StateSlice> slices, std::vector<Expression> aggregate_owners,
      std::vector<const AggregateExpression*> aggregates, Schema output_schema,
      size_t total_groups, uint64_t observed_bytes, std::string label,
      std::vector<QueryMemoryGrant::LocalBatchCache> grant_caches,
      std::optional<QueryMemoryGrant::ActiveConsumerGuard> consumer_guard);
};

namespace {

// Streams finished aggregate rows lazily from PartitionLeafSet one leaf at a
// time so working memory stays <= B_op throughout Finalize -> NextBatch.
class
    GroupAggLeafSource final  // NOLINT(cppcoreguidelines-special-member-functions):
                              // scope-owned cleanup.
    : public PipelineSource {  // NOLINT(cppcoreguidelines-special-member-functions)

 public:
  GroupAggLeafSource(
      SpillStore* store, PartitionLeafSet leaves, Schema input_schema,
      Schema output_schema, std::vector<Expression> group_keys,
      std::vector<std::optional<slot_t>> group_key_slots,
      std::vector<Expression> aggregate_owners,
      std::vector<const AggregateExpression*> aggregates,
      Expression having_predicate, std::vector<Expression> having_conjuncts,
      std::optional<size_t> output_limit, std::optional<HighTopKHint> topk_hint,
      bool partial_mode, std::shared_ptr<const StateBindings> layout,
      bool compact_only, bool has_collection_agg,
      std::optional<slot_t> single_distinct_child_slot,
      std::vector<size_t> shared_distinct_agg_indices,
      std::vector<std::shared_ptr<AggregateExpression>> skew_strip_aggregates,
      size_t budget_bytes, QueryMemoryGrant* grant,
      std::optional<QueryMemoryGrant::ActiveConsumerGuard> consumer_guard,
      std::string label, std::shared_ptr<std::atomic<size_t>> output_groups)
      : store_(store),
        leaves_(std::move(leaves)),
        input_schema_(std::move(input_schema)),
        output_schema_(std::move(output_schema)),
        group_keys_(std::move(group_keys)),
        group_key_slots_(std::move(group_key_slots)),
        aggregate_owners_(std::move(aggregate_owners)),
        aggregates_(std::move(aggregates)),
        having_predicate_(std::move(having_predicate)),
        having_conjuncts_(std::move(having_conjuncts)),
        output_limit_(output_limit),
        topk_hint_(std::move(topk_hint)),
        partial_mode_(partial_mode),
        compact_only_(compact_only),
        layout_(std::move(layout)),
        has_collection_agg_(has_collection_agg),
        single_distinct_child_slot_(single_distinct_child_slot),
        shared_distinct_agg_indices_(std::move(shared_distinct_agg_indices)),
        skew_strip_aggregates_(std::move(skew_strip_aggregates)),
        budget_bytes_(budget_bytes),
        grant_(grant),
        consumer_guard_(std::move(consumer_guard)),
        label_(std::move(label)),
        output_groups_(std::move(output_groups)) {
    // Compact workers never promote a demoted table back to compact. When
    // every producer retained that layout, allocate, charge and merge one
    // accumulator per physical update. Mixed leaves need independent states.
    if (partial_mode_ && compact_only && layout_ &&
        layout_->updates.size() < aggregates_.size()) {
      outputs_ = std::move(aggregates_);
      aggregates_.clear();
      aggregates_.reserve(layout_->updates.size());
      for (size_t output : layout_->updates)
        aggregates_.push_back(outputs_[output]);
    }
    shapes_.resize(aggregates_.size());
    for (size_t a = 0; a < aggregates_.size(); ++a) {
      if (aggregates_[a] != nullptr) {
        shapes_[a] = AggAcc::AnalyzeShape(aggregates_[a], &input_schema_);
        if (shapes_[a].distinct_mode) {
          has_distinct_state_agg_ = true;
        }
      }
    }
    if (!skew_strip_aggregates_.empty() &&
        skew_strip_aggregates_.size() == shared_distinct_agg_indices_.size()) {
      // The skew table accumulates DISTINCT-stripped clones for every index in
      // shared_distinct_agg_indices_ instead of the originals: the sorter
      // already feeds each distinct value once, so the clones' plain states
      // stay O(1) per group while non-distinct siblings fold normally.
      skew_table_aggregates_ = aggregates_;
      shared_distinct_skip_mask_.assign(aggregates_.size(), 0);
      for (size_t k = 0; k < shared_distinct_agg_indices_.size(); ++k) {
        const size_t idx = shared_distinct_agg_indices_[k];
        if (idx < skew_table_aggregates_.size()) {
          skew_table_aggregates_[idx] = skew_strip_aggregates_[k].get();
          shared_distinct_skip_mask_[idx] = 1;
        }
      }
    }
    if (grant_ != nullptr) {
      leaf_grant_cache_.emplace(grant_,
                                ComputeOocGrantRefillBytes(budget_bytes_));
      topk_grant_cache_.emplace(grant_,
                                ComputeOocGrantRefillBytes(budget_bytes_));
    }
    use_leaf_topk_ =
        !output_limit_.has_value() && topk_hint_.has_value() &&
        !topk_hint_->keys.empty() && topk_hint_->keep_count <= 16384 &&
        std::ranges::all_of(topk_hint_->keys, [&](const auto& key) {
          return key.agg_output_slot < output_schema_.ColumnCount();
        });
  }

  ~GroupAggLeafSource() override { ReleaseResources(); }

  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override {
    out->Reset();
    if (max_rows == 0) {
      return false;
    }
    auto flush_pending = [&]() -> StatusOr<bool> {
      ASSIGN_OR_RETURN(
          size_t, committed,
          pending_out_.Flush(arena, out, max_rows, &output_schema_,
                             /*keep_positions=*/false,
                             ctx != nullptr ? &ctx->grant : nullptr));
      if (committed == 0) {
        return false;
      }
      emitted_groups_ += committed;
      if (output_groups_ != nullptr) {
        output_groups_->store(emitted_groups_, std::memory_order_relaxed);
      }
      return true;
    };
    if (!pending_out_.Empty()) {
      return flush_pending();
    }
    const uint32_t max_cap = ClampAggTileRows(max_rows);
    RETURN_IF_FAIL(pending_out_.Reserve(max_cap));
    size_t loop_iter = 0;
    while (pending_out_.Empty()) {
      if ((loop_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(CheckOocCancel(ctx));
      }
      if (LimitReached()) {
        ReleaseResources();
        return false;
      }
      if (multi_distinct_ready_row_.has_value()) {
        Row row = std::move(*multi_distinct_ready_row_);
        multi_distinct_ready_row_.reset();
        ASSIGN_OR_RETURN(bool, emitted, TryEmitGroupRow(std::move(row)));
        if (emitted && !pending_out_.Empty()) {
          return flush_pending();
        }
        continue;
      }
      if (active_compact_ != nullptr) {
        const size_t total_groups = active_compact_->Size();
        const size_t out_agg_count =
            outputs_.empty() ? aggregates_.size() : outputs_.size();
        const bool direct_chunks =
            !having_predicate_ && !use_leaf_topk_ &&
            !output_limit_.has_value() &&
            group_keys_.size() + out_agg_count == output_schema_.ColumnCount();
        if (direct_chunks && active_compact_cursor_ < total_groups) {
          const size_t take = std::min<size_t>(
              {static_cast<size_t>(max_cap), kDefaultVectorSize,
               total_groups - active_compact_cursor_});
          const auto mark = arena.Mark();
          auto chunk_or = active_compact_->EmitChunk(
              ctx, arena, active_compact_cursor_, take);
          if (!chunk_or.HasValue()) {
            arena.Rewind(mark);
            return chunk_or.GetStatus();
          }
          TileView chunk = chunk_or.MoveValue();
          const size_t emitted = chunk.Size();
          if (emitted == 0) {
            return StatusError(SC::kCorrupt,
                               "compact leaf emitted empty chunk");
          }
          active_compact_cursor_ += emitted;
          emitted_groups_ += emitted;
          if (output_groups_ != nullptr) {
            output_groups_->store(emitted_groups_, std::memory_order_relaxed);
          }
          if (active_compact_cursor_ >= total_groups) {
            active_compact_.reset();
            leaf_state_.PublishSpill();
            active_compact_cursor_ = 0;
            active_compact_overflow_checked_ = false;
            if (leaf_grant_cache_.has_value()) {
              leaf_grant_cache_->ReleaseAll();
            }
          }
          *out = std::move(chunk);
          return true;
        }
        const size_t remaining_limit = RemainingLimit();
        if (output_limit_.has_value() && !active_compact_overflow_checked_ &&
            remaining_limit < total_groups - active_compact_cursor_) {
          RETURN_IF_FAIL(active_compact_->CheckAllSumOverflows(ctx));
          active_compact_overflow_checked_ = true;
        }
        const auto cap =
            static_cast<uint32_t>(std::min<size_t>(max_cap, remaining_limit));
        size_t emit_iter = 0;
        while (active_compact_cursor_ < total_groups &&
               pending_out_.Size() < cap && !LimitReached()) {
          if ((emit_iter++ & 4095U) == 0) {
            RETURN_IF_FAIL(CheckOocCancel(ctx));
          }
          ASSIGN_OR_RETURN(Row, finished,
                           active_compact_->BuildRow(active_compact_cursor_++));
          RETURN_IF_FAIL(TryEmitGroupRow(std::move(finished)).GetStatus());
        }
        if (active_compact_cursor_ >= total_groups || LimitReached()) {
          active_compact_.reset();
          leaf_state_.PublishSpill();
          active_compact_cursor_ = 0;
          active_compact_overflow_checked_ = false;
          if (leaf_grant_cache_.has_value()) {
            leaf_grant_cache_->ReleaseAll();
          }
        }
        if (!pending_out_.Empty()) {
          return flush_pending();
        }
        continue;
      }

      if (active_table_ != nullptr) {
        const size_t remaining_limit = RemainingLimit();
        const auto cap =
            static_cast<uint32_t>(std::min<size_t>(max_cap, remaining_limit));
        size_t emit_iter = 0;
        while (active_table_cursor_ < active_table_->size() &&
               pending_out_.Size() < cap && !LimitReached()) {
          if ((emit_iter++ & 4095U) == 0) {
            RETURN_IF_FAIL(CheckOocCancel(ctx));
          }
          ASSIGN_OR_RETURN(Row, finished,
                           FinishLeaf(*active_table_, active_table_cursor_++));
          RETURN_IF_FAIL(TryEmitGroupRow(std::move(finished)).GetStatus());
        }
        if (active_table_cursor_ >= active_table_->size() || LimitReached()) {
          active_table_.reset();
          leaf_state_.PublishSpill();
          active_table_cursor_ = 0;
          if (leaf_grant_cache_.has_value()) {
            leaf_grant_cache_->ReleaseAll();
          }
        }
        if (!pending_out_.Empty()) {
          return flush_pending();
        }
        continue;
      }

      if (multi_distinct_grouped_ != nullptr) {
        RETURN_IF_FAIL(PumpMultiDistinctGrouped(ctx, max_cap));
        if (!pending_out_.Empty()) {
          return flush_pending();
        }
        continue;
      }

      if (skew_sorter_ != nullptr) {
        RETURN_IF_FAIL(PumpSkewSorter(ctx, max_cap));
        if (!pending_out_.Empty()) {
          return flush_pending();
        }
        continue;
      }

      if (leaf_idx_ >= leaves_.leaves.size()) {
        if (use_leaf_topk_ && !topk_emitted_) {
          topk_emitted_ = true;
          if (!topk_heap_.empty()) {
            std::sort(topk_heap_.begin(), topk_heap_.end(),
                      [&](const Row& a, const Row& b) {
                        return CompareTopKRows(a, b, *topk_hint_) < 0;
                      });
            for (Row& r : topk_heap_) {
              RETURN_IF_FAIL(pending_out_.Push(std::move(r)));
            }
            std::vector<Row>().swap(topk_heap_);
            topk_bytes_ = 0;
            if (topk_grant_cache_.has_value()) {
              topk_grant_cache_->ReleaseAll();
            }
            return flush_pending();
          }
        }
        ReleaseResources();
        return false;
      }

      const size_t current_leaf = leaf_idx_;
      size_t group_end = current_leaf + 1;
      if (leaves_.leaves[current_leaf].has_root_bucket) {
        const uint32_t rb = leaves_.leaves[current_leaf].root_bucket;
        const uint32_t p0 = leaves_.leaves[current_leaf].producer_id;
        bool multi_producer = false;
        while (group_end < leaves_.leaves.size() &&
               leaves_.leaves[group_end].has_root_bucket &&
               leaves_.leaves[group_end].root_bucket == rb) {
          if (leaves_.leaves[group_end].producer_id != p0) {
            multi_producer = true;
          }
          ++group_end;
        }
        // Children produced by a single RecursivePartitioner are already
        // key-disjoint; never regroup them back into an oversized bucket (R-1).
        if (!multi_producer) {
          group_end = current_leaf + 1;
        }
      }
      uint64_t group_rows = 0;
      uint64_t group_bytes = 0;
      bool any_skew = false;
      for (size_t li = current_leaf; li < group_end; ++li) {
        const PartitionLeaf& lf = leaves_.leaves[li];
        any_skew = any_skew || lf.skew_fallback;
        group_rows = SaturatingAddBytes(group_rows, lf.row_count);
        group_bytes = SaturatingAddBytes(group_bytes, lf.estimated_bytes);
      }
      const size_t op_budget = EffectiveLeafBudgetBytes();
      // A raw or packed row adds at most one key. Use the sorted, one-key
      // reducer if a leaf (or shared-radix bucket) cannot prove that all its
      // IDs fit. Partial COUNT(DISTINCT) sets expand ~5x from serialized disk
      // bytes (8B int -> 40B hash entry) when rebuilt in memory (NA-2).
      constexpr uint64_t kDistinctMemToDiskFactor = 5;
      const uint64_t admission_bytes =
          (partial_mode_ && has_distinct_state_agg_)
              ? (group_bytes > std::numeric_limits<uint64_t>::max() /
                                   kDistinctMemToDiskFactor
                     ? std::numeric_limits<uint64_t>::max()
                     : group_bytes * kDistinctMemToDiskFactor)
              : group_bytes;
      // When a multi-producer root-bucket union exceeds op_budget without a
      // genuine skew fallback, recursively re-partition past the root bits so
      // sub-buckets stay on hash/compact merge instead of external sort (R-1).
      if (partial_mode_ && group_end - current_leaf > 1 && !any_skew &&
          op_budget > 0 && admission_bytes > op_budget &&
          PipelineGroupTable::FitsGroupIds(0, group_rows)) {
        RecursivePartitioner::Options ropts;
        ropts.spill_store = store_;
        ropts.memory_budget_bytes = op_budget;
        ropts.grant = grant_;
        ropts.initial_bit_offset =
            leaves_.leaves[current_leaf].root_fanout_bits;
        ropts.fixed_root_fanout_bits = 0;
        RecursivePartitioner repart(
            ropts, MakePackedPartitionHash(group_keys_.size()));
        for (size_t li = current_leaf; li < group_end; ++li) {
          RETURN_IF_FAIL(ForEachLeafRow(
              store_, leaves_.leaves[li], ctx,
              [&](Row&& r) -> Status { return repart.AddRow(std::move(r)); }));
        }
        PartitionLeafSet repart_leaves(store_);
        RETURN_IF_FAIL(repart.Finalize(&repart_leaves));
        for (size_t li = current_leaf; li < group_end; ++li) {
          leaves_.DropLeaf(li);
        }
        RETURN_IF_FAIL(leaves_.AdoptFrom(std::move(repart_leaves)));
        leaf_idx_ = group_end;
        continue;
      }
      if (any_skew || !PipelineGroupTable::FitsGroupIds(0, group_rows) ||
          (op_budget > 0 && admission_bytes > op_budget)) {
        if (group_end - current_leaf == 1) {
          RETURN_IF_FAIL(StartSkewLeaf(ctx, current_leaf));
        } else {
          RETURN_IF_FAIL(StartSkewLeafRange(ctx, current_leaf, group_end));
        }
        leaf_idx_ = group_end;
        continue;
      }

      EnsureConsumerGuard();
      bool all_columnar = true;
      for (size_t li = current_leaf; li < group_end; ++li) {
        if (!leaves_.leaves[li].columnar) {
          all_columnar = false;
          break;
        }
      }
      if (all_columnar) {
        std::unique_ptr<CompactLeafMerger> merger = CompactLeafAccess::TryMake(
            group_keys_.size(), output_schema_, aggregates_, outputs_, layout_,
            op_budget, partial_mode_, compact_only_, has_collection_agg_,
            has_distinct_state_agg_);
        if (merger != nullptr) {
          ooc::PartitionState::Reload reload(leaf_state_, [&]() noexcept {
            merger.reset();
            if (leaf_grant_cache_) leaf_grant_cache_->ReleaseAll();
          });
          bool fallback_to_skew = false;
          Status read_st = Status::kSuccess;
          for (size_t li = current_leaf;
               li < group_end && read_st.ok() && !fallback_to_skew; ++li) {
            const PartitionLeaf& leaf = leaves_.leaves[li];
            read_st = RecursivePartitioner::ReadLeafTiles(
                store_, leaf,
                [&](TileView&& tile) -> Status {
                  if (fallback_to_skew) return Status::kSuccess;
                  RETURN_IF_FAIL(CheckOocCancel(ctx));
                  return merger->MergeTile(std::move(tile),
                                           leaf_grant_cache_.has_value()
                                               ? &*leaf_grant_cache_
                                               : nullptr,
                                           &fallback_to_skew);
                },
                SpillStore::kBlockSize, grant_);
          }
          if (fallback_to_skew) {
            reload.Rollback();
            if (group_end - current_leaf == 1) {
              RETURN_IF_FAIL(StartSkewLeaf(ctx, current_leaf));
            } else {
              RETURN_IF_FAIL(StartSkewLeafRange(ctx, current_leaf, group_end));
            }
            leaf_idx_ = group_end;
            continue;
          }
          RETURN_IF_FAIL(read_st);
          for (size_t li = current_leaf; li < group_end; ++li) {
            leaves_.DropLeaf(li);
          }
          leaf_idx_ = group_end;
          if (merger->Empty()) continue;
          active_compact_ = std::move(merger);
          reload.Commit();
          active_compact_cursor_ = 0;
          active_compact_overflow_checked_ = false;
          continue;
        }
      }
      // Partition fits cleanly in memory: hash-aggregate/merge this single
      // leaf (or shared-radix bucket run). If concurrent pressure exhausts
      // grant mid-leaf, fall back to external sorted aggregation without
      // dropping the leaf prematurely.
      auto table =
          std::make_unique<PipelineGroupTable>(&input_schema_, &aggregates_);
      ooc::PartitionState::Reload reload(leaf_state_, [&]() noexcept {
        table.reset();
        if (leaf_grant_cache_) leaf_grant_cache_->ReleaseAll();
      });
      bool fallback_to_skew = false;
      auto account_new_group = [&](const Row& key_row,
                                   const Row* display_row = nullptr) -> Status {
        if (!leaf_grant_cache_.has_value()) {
          return Status::kSuccess;
        }
        const size_t group_cost = EstimateAggGroupCost(
            GroupKeyMemoryBytes(key_row, display_row), aggregates_, 64);
        if (!leaf_grant_cache_->Reserve(group_cost)) {
          fallback_to_skew = true;
          return StatusError(
              SC::kMemoryLimitExceeded,
              "OOC group-agg leaf grant exhausted: cannot reserve " +
                  std::to_string(group_cost) +
                  " bytes for a distinct group (pool=query)");
        }
        return Status::kSuccess;
      };
      Status read_st = Status::kSuccess;
      size_t read_iter = 0;
      for (size_t li = current_leaf; li < group_end && read_st.ok(); ++li) {
        const PartitionLeaf& leaf = leaves_.leaves[li];
        if (partial_mode_) {
          read_st =
              ForEachLeafRow(store_, leaf, ctx, [&](Row&& packed) -> Status {
                if ((read_iter++ & 4095U) == 0) {
                  RETURN_IF_FAIL(CheckOocCancel(ctx));
                }
                const size_t before = table->size();
                size_t gid = 0;
                size_t distinct_before = 0;
                RETURN_IF_FAIL(MergePackedPartialRow(
                    table.get(), packed, &gid,
                    has_distinct_state_agg_ ? &distinct_before : nullptr));
                if (table->size() > before) {
                  RETURN_IF_FAIL(account_new_group(table->Key(gid),
                                                   table->HasDisplayKey(gid)
                                                       ? &table->DisplayKey(gid)
                                                       : nullptr));
                }
                if (has_distinct_state_agg_ && leaf_grant_cache_.has_value()) {
                  const size_t distinct_after =
                      GroupDistinctRetainedBytes(table.get(), gid, aggregates_);
                  if (distinct_after > distinct_before) {
                    const size_t delta = distinct_after - distinct_before;
                    if (!leaf_grant_cache_->Reserve(delta)) {
                      fallback_to_skew = true;
                      return StatusError(
                          SC::kMemoryLimitExceeded,
                          "OOC group-agg leaf grant exhausted: cannot "
                          "reserve " +
                              std::to_string(delta) +
                              " bytes for partial DISTINCT state (pool=query)");
                    }
                  }
                }
                return Status::kSuccess;
              });
        } else {
          read_st = ForEachLeafRow(store_, leaf, ctx, [&](Row&& raw) -> Status {
            if ((read_iter++ & 4095U) == 0) {
              RETURN_IF_FAIL(CheckOocCancel(ctx));
            }
            Row key;
            Row display;
            bool has_display = false;
            RETURN_IF_FAIL(ExtractCanonicalKeysImpl(
                raw, input_schema_, group_keys_, group_key_slots_, &key,
                &display, &has_display));
            const size_t before = table->size();
            ASSIGN_OR_RETURN(
                size_t, gid,
                table->FindOrCreateWithDisplay(
                    key.values_, has_display ? &display.values_ : nullptr));
            if (table->size() > before) {
              RETURN_IF_FAIL(
                  account_new_group(key, has_display ? &display : nullptr));
            }
            return table->Accumulate(gid, raw);
          });
        }
      }
      if (fallback_to_skew) {
        reload.Rollback();
        if (group_end - current_leaf == 1) {
          RETURN_IF_FAIL(StartSkewLeaf(ctx, current_leaf));
        } else {
          RETURN_IF_FAIL(StartSkewLeafRange(ctx, current_leaf, group_end));
        }
        leaf_idx_ = group_end;
        continue;
      }
      RETURN_IF_FAIL(read_st);
      for (size_t li = current_leaf; li < group_end; ++li) {
        leaves_.DropLeaf(li);
      }
      leaf_idx_ = group_end;

      if (table->empty()) continue;
      active_table_ = std::move(table);
      reload.Commit();
      active_table_cursor_ = 0;
    }
    return false;
  }

  [[nodiscard]] std::string Describe() const override {
    if (outputs_.empty()) return label_;
    return label_ + " [restore_states=" + std::to_string(aggregates_.size()) +
           "/" + std::to_string(outputs_.size()) + "]";
  }

 private:
  StatusOr<Row> FinishLeaf(PipelineGroupTable& table, size_t group) const {
    if (outputs_.empty()) return table.Finish(group);
    return FinishGroup(table, group, outputs_, layout_->states);
  }
  [[nodiscard]] bool LimitReached() const noexcept {
    return output_limit_.has_value() &&
           emitted_groups_ + pending_out_.Size() >= *output_limit_;
  }
  [[nodiscard]] size_t RemainingLimit() const noexcept {
    if (!output_limit_.has_value()) {
      return std::numeric_limits<size_t>::max();
    }
    const size_t total = emitted_groups_ + pending_out_.Size();
    return *output_limit_ > total ? *output_limit_ - total : 0;
  }
  StatusOr<bool> DisableTopKAndEmit(Row&& incoming) {
    use_leaf_topk_ = false;
    topk_emitted_ = true;
    for (Row& r : topk_heap_) {
      RETURN_IF_FAIL(pending_out_.Push(std::move(r)));
    }
    std::vector<Row>().swap(topk_heap_);
    topk_bytes_ = 0;
    if (topk_grant_cache_.has_value()) {
      topk_grant_cache_->ReleaseAll();
    }
    RETURN_IF_FAIL(pending_out_.Push(std::move(incoming)));
    return true;
  }
  [[nodiscard]] StatusOr<bool> TryEmitGroupRow(Row&& row) {
    if (LimitReached()) {
      return false;
    }
    if (having_predicate_) {
      ASSIGN_OR_RETURN(bool, keep,
                       EvaluateHavingOnRow(having_predicate_, having_conjuncts_,
                                           output_schema_, row));
      if (!keep) {
        return false;
      }
    }
    if (use_leaf_topk_) {
      const size_t keep = topk_hint_->keep_count;
      if (keep == 0) {
        return false;
      }
      auto heap_less = [&](const Row& a, const Row& b) {
        return CompareTopKRows(a, b, *topk_hint_) < 0;
      };
      if (topk_heap_.size() < keep) {
        const size_t rb = EstimateRowMemoryBytes(row);
        const size_t op_budget = EffectiveLeafBudgetBytes();
        const bool can_keep =
            (op_budget == 0 || !WillAddExceed(topk_bytes_, rb, op_budget)) &&
            (!topk_grant_cache_.has_value() || topk_grant_cache_->Reserve(rb));
        if (!can_keep) {
          return DisableTopKAndEmit(std::move(row));
        }
        const Status st = RunAllocSafeWithRollback(
            [&]() -> Status {
              topk_heap_.push_back(std::move(row));
              std::push_heap(topk_heap_.begin(), topk_heap_.end(), heap_less);
              return Status::kSuccess;
            },
            [&]() noexcept {
              if (topk_grant_cache_.has_value()) {
                topk_grant_cache_->Release(rb);
              }
            });
        RETURN_IF_FAIL(st);
        topk_bytes_ = SaturatingAddBytes(topk_bytes_, rb);
        return false;
      }
      if (heap_less(row, topk_heap_.front())) {
        const size_t old_bytes = EstimateRowMemoryBytes(topk_heap_.front());
        const size_t new_bytes = EstimateRowMemoryBytes(row);
        const size_t grow = new_bytes > old_bytes ? new_bytes - old_bytes : 0;
        const size_t op_budget = EffectiveLeafBudgetBytes();
        const bool can_keep =
            grow == 0 ||
            ((op_budget == 0 || !WillAddExceed(topk_bytes_, grow, op_budget)) &&
             (!topk_grant_cache_.has_value() ||
              topk_grant_cache_->Reserve(grow)));
        if (!can_keep) {
          return DisableTopKAndEmit(std::move(row));
        }
        const Status st = RunAllocSafeWithRollback(
            [&]() -> Status {
              std::pop_heap(topk_heap_.begin(), topk_heap_.end(), heap_less);
              topk_heap_.back() = std::move(row);
              std::push_heap(topk_heap_.begin(), topk_heap_.end(), heap_less);
              return Status::kSuccess;
            },
            [&]() noexcept {
              if (grow > 0 && topk_grant_cache_.has_value()) {
                topk_grant_cache_->Release(grow);
              }
            });
        RETURN_IF_FAIL(st);
        if (new_bytes >= old_bytes) {
          topk_bytes_ = SaturatingAddBytes(topk_bytes_, grow);
        } else {
          const size_t release = std::min(old_bytes - new_bytes, topk_bytes_);
          topk_bytes_ -= release;
          if (topk_grant_cache_.has_value() && release > 0) {
            topk_grant_cache_->Release(release);
          }
        }
        return false;
      }
      return false;
    }
    RETURN_IF_FAIL(pending_out_.Push(std::move(row)));
    return true;
  }

  [[nodiscard]] StatusOr<Row> ExtractKeyFromRaw(const Row& raw) const {
    Row out;
    RETURN_IF_FAIL(ExtractCanonicalKeysImpl(raw, input_schema_, group_keys_,
                                            group_key_slots_, &out));
    return out;
  }

  // A worker may demote after flushing compact groups. Generic partials
  // still carry one state per output. Equal widths imply an identity map
  // because StateBindings allocates slots in first-use order.
  [[nodiscard]] bool ValidPartialWidth(size_t width) const {
    return width == aggregates_.size() ||
           (layout_ && layout_->states.size() == aggregates_.size() &&
            width == layout_->updates.size());
  }

  Status MergePackedPartialRow(PipelineGroupTable* table, const Row& packed,
                               size_t* out_gid = nullptr,
                               size_t* out_distinct_before = nullptr) const {
    const size_t gcnt = group_keys_.size();
    if (packed.Count() < gcnt || !ValidPartialWidth(packed.Count() - gcnt)) {
      return StatusError(SC::kCorrupt, "corrupt packed partial aggregate row");
    }
    std::vector<Value> key_vals;
    key_vals.reserve(gcnt);
    std::vector<Value> display_vals;
    bool has_display = false;
    for (size_t i = 0; i < gcnt; ++i) {
      AppendCanonicalGroupKey(packed[i], gcnt, &key_vals, &display_vals,
                              &has_display);
    }
    ASSIGN_OR_RETURN(size_t, gid,
                     table->FindOrCreateWithDisplay(
                         key_vals, has_display ? &display_vals : nullptr));
    if (out_gid != nullptr) {
      *out_gid = gid;
    }
    if (out_distinct_before != nullptr) {
      *out_distinct_before =
          GroupDistinctRetainedBytes(table, gid, aggregates_);
    }
    return MergePackedPartialStates(table, gid, packed);
  }

  Status MergePackedPartialStates(PipelineGroupTable* table, size_t gid,
                                  const Row& packed) const {
    const size_t gcnt = group_keys_.size();
    const bool shared = packed.Count() - gcnt != aggregates_.size();
    for (size_t a = 0; a < aggregates_.size(); ++a) {
      if (aggregates_[a] == nullptr) {
        continue;
      }
      const size_t slot = shared ? layout_->states[a] : a;
      const Value& blob_val = packed[gcnt + slot];
      if (blob_val.type != VT::kVarChar) {
        return StatusError(SC::kCorrupt,
                           "invalid packed partial aggregate state");
      }
      std::string_view sv = blob_val.value.varchar_value;
      ASSIGN_OR_RETURN(AggAcc*, state, table->StateFor(gid, a));
      RETURN_IF_FAIL(state->MergeSerializedPartialState(&sv, shapes_[a]));
    }
    return Status::kSuccess;
  }

  [[nodiscard]] bool UseSingleCountDistinctSort() const noexcept {
    return !shared_distinct_agg_indices_.empty() &&
           !skew_strip_aggregates_.empty() && !partial_mode_;
  }

  void EnsureConsumerGuard() {
    if (grant_ != nullptr && !consumer_guard_.has_value()) {
      consumer_guard_.emplace(grant_);
    }
  }

  void ReleaseResources() noexcept {
    if (output_groups_ != nullptr &&
        (leaf_idx_ >= leaves_.leaves.size() || LimitReached())) {
      output_groups_->store(emitted_groups_, std::memory_order_relaxed);
    }
    active_compact_.reset();
    active_compact_cursor_ = 0;
    active_compact_overflow_checked_ = false;
    active_table_.reset();
    active_table_cursor_ = 0;
    multi_distinct_ready_row_.reset();
    multi_distinct_grouped_.reset();
    skew_table_.reset();
    skew_sorter_.reset();
    std::vector<Row>().swap(topk_heap_);
    topk_bytes_ = 0;
    if (topk_grant_cache_.has_value()) {
      topk_grant_cache_->ReleaseAll();
    }
    if (leaf_grant_cache_.has_value()) {
      leaf_grant_cache_->ReleaseAll();
    }
    consumer_guard_.reset();
    pending_out_.Release();
  }

  [[nodiscard]] size_t EffectiveLeafBudgetBytes() const noexcept {
    size_t b = budget_bytes_;
    if (grant_ != nullptr) {
      const size_t grant_op = grant_->OperatorBudgetBytes();
      if (b == 0 || grant_op < b) {
        b = grant_op;
      }
    }
    return b;
  }

  struct MultiDistinctGroupedState {
    std::vector<std::shared_ptr<AggregateExpression>> stripped_owners;
    std::vector<const AggregateExpression*> table_aggs;
    std::vector<uint8_t> distinct_skip_mask;
    std::vector<std::vector<size_t>> distinct_agg_indices;
    size_t raw_width{0};

    std::unique_ptr<ExternalSorter> non_distinct_sorter;
    Row non_distinct_head_row;
    Row non_distinct_head_key;
    bool non_distinct_has_head{false};
    bool non_distinct_needs_advance{false};

    // Single fused tagged ExternalSorter ordered by
    // (group_keys..., tag_u8, distinct_val) across all distinct children.
    std::unique_ptr<ExternalSorter> distinct_sorter;
    Row distinct_head_row;
    Row distinct_head_key;
    bool distinct_has_head{false};
    bool distinct_needs_advance{false};

    // Resumable in-progress group state so a transient error in Advance* or
    // TryEmitGroupRow does not drop the group on retry (#39491).
    bool has_active_group{false};
    Row active_key;
    std::unique_ptr<PipelineGroupTable> active_table;
    bool non_distinct_done{false};
    size_t active_distinct_tag{SIZE_MAX};
    bool distinct_have_prev{false};
    Value distinct_prev_val;
    std::optional<Row> pending_finished_row;
  };

  StatusOr<std::unique_ptr<ExternalSorter>> MakeLeafSorter(
      size_t budget, size_t start_col, size_t key_count,
      const char* overflow_msg = "sort key column index out of range") const {
    const size_t max_slot = std::numeric_limits<slot_t>::max();
    if (key_count != 0 &&
        (start_col > max_slot || key_count - 1 > max_slot - start_col)) {
      return StatusError(SC::kInvalidArgument, overflow_msg);
    }
    ExternalSorter::Options opts =
        MakeOocSorterOptions(store_, budget, grant_,
                             MakeIgnoreCollationSortKeys(start_col, key_count));
    opts.force_spill = false;
    return std::make_unique<ExternalSorter>(std::move(opts));
  }

  Status AdvanceSorterHead(std::unique_ptr<ExternalSorter>* sorter,
                           Row* head_row, Row* head_key, bool* has_head,
                           bool* needs_advance, size_t expected_cols,
                           size_t key_offset, bool resize_to_key_offset,
                           const char* err_msg) const {
    if (*sorter == nullptr) {
      *has_head = false;
      *needs_advance = false;
      return Status::kSuccess;
    }
    Row next_row;
    ASSIGN_OR_RETURN(bool, has, (*sorter)->NextRow(&next_row));
    if (!has) {
      *has_head = false;
      *needs_advance = false;
      sorter->reset();
      return Status::kSuccess;
    }
    const size_t gcnt = group_keys_.size();
    if (next_row.Count() != expected_cols) {
      return StatusError(SC::kCorrupt, err_msg);
    }
    auto begin = next_row.values_.begin() + static_cast<ptrdiff_t>(key_offset);
    head_key->values_.assign(begin, begin + static_cast<ptrdiff_t>(gcnt));
    if (resize_to_key_offset) {
      next_row.values_.resize(key_offset);
    }
    *head_row = std::move(next_row);
    *has_head = true;
    *needs_advance = false;
    return Status::kSuccess;
  }

  Status AdvanceMultiDistinctNonDistinct(MultiDistinctGroupedState* st) const {
    return AdvanceSorterHead(
        &st->non_distinct_sorter, &st->non_distinct_head_row,
        &st->non_distinct_head_key, &st->non_distinct_has_head,
        &st->non_distinct_needs_advance, st->raw_width + group_keys_.size(),
        st->raw_width,
        /*resize_to_key_offset=*/true,
        "multi-distinct grouped skew row width mismatch");
  }

  Status AdvanceMultiDistinctStream(MultiDistinctGroupedState* st) const {
    return AdvanceSorterHead(
        &st->distinct_sorter, &st->distinct_head_row, &st->distinct_head_key,
        &st->distinct_has_head, &st->distinct_needs_advance,
        2 * group_keys_.size() + 2, /*key_offset=*/0,
        /*resize_to_key_offset=*/false,
        "multi-distinct grouped distinct row width mismatch");
  }

  Status AddDistinctValueIfNew(PipelineGroupTable* table,
                               std::span<const size_t> agg_indices,
                               const Value& dval, bool* have_prev,
                               Value* prev_val,
                               size_t* tracked_bytes = nullptr) const {
    if (dval.IsNull() || (*have_prev && relational_detail::DistinctValueEqual{}(
                                            *prev_val, dval))) {
      return Status::kSuccess;
    }
    const size_t vbytes = EstimateValueMemoryBytes(dval);
    if (budget_bytes_ > 0 && vbytes > budget_bytes_) {
      return StatusError(
          SC::kTooBigData,
          "Single aggregate group exceeds operator memory budget");
    }
    if (tracked_bytes != nullptr) {
      *tracked_bytes = vbytes;
    }
    for (const size_t idx : agg_indices) {
      ASSIGN_OR_RETURN(AggAcc*, acc, table->StateFor(0, idx));
      RETURN_IF_FAIL(acc->Add(dval));
    }
    *prev_val = dval;
    *have_prev = true;
    return Status::kSuccess;
  }

  Status PumpMultiDistinctGrouped(PipelineContext* ctx, uint32_t max_rows) {
    MultiDistinctGroupedState* st = multi_distinct_grouped_.get();
    const size_t gcnt = group_keys_.size();
    size_t step_iter = 0;
    while (pending_out_.Size() < max_rows && !LimitReached()) {
      if ((step_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(CheckOocCancel(ctx));
      }
      if (!st->has_active_group) {
        const Row* min_key = nullptr;
        bool from_distinct = false;
        if (st->non_distinct_has_head) {
          min_key = &st->non_distinct_head_key;
        }
        if (st->distinct_has_head &&
            (min_key == nullptr ||
             CompareCanonicalGroupKeys(st->distinct_head_key, *min_key) < 0)) {
          min_key = &st->distinct_head_key;
          from_distinct = true;
        }
        if (min_key == nullptr) {
          multi_distinct_grouped_.reset();
          break;
        }

        auto table = std::make_unique<PipelineGroupTable>(&input_schema_,
                                                          &st->table_aggs);
        Row cur_key = *min_key;
        Row display_key;
        bool has_display = false;
        if (from_distinct) {
          const size_t disp_off = gcnt + 2;
          for (size_t i = 0; i < gcnt; ++i) {
            if (ValueNeedsCasePreservation(
                    st->distinct_head_row[disp_off + i])) {
              has_display = true;
              break;
            }
          }
          if (has_display) {
            display_key.values_.assign(
                st->distinct_head_row.values_.begin() +
                    static_cast<ptrdiff_t>(disp_off),
                st->distinct_head_row.values_.begin() +
                    static_cast<ptrdiff_t>(disp_off + gcnt));
          }
        } else {
          Row tmp_canon;
          RETURN_IF_FAIL(ExtractCanonicalKeysImpl(
              st->non_distinct_head_row, input_schema_, group_keys_,
              group_key_slots_, &tmp_canon, &display_key, &has_display));
        }
        ASSIGN_OR_RETURN(
            size_t, gid,
            table->FindOrCreateWithDisplay(
                cur_key.values_, has_display ? &display_key.values_ : nullptr));
        (void)gid;
        st->active_key = std::move(cur_key);
        st->active_table = std::move(table);
        st->non_distinct_done = false;
        st->active_distinct_tag = SIZE_MAX;
        st->distinct_have_prev = false;
        st->distinct_prev_val = Value();
        st->pending_finished_row.reset();
        st->has_active_group = true;
      }

      while (!st->non_distinct_done) {
        if ((step_iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(CheckOocCancel(ctx));
        }
        if (st->non_distinct_needs_advance) {
          RETURN_IF_FAIL(AdvanceMultiDistinctNonDistinct(st));
        }
        if (!st->non_distinct_has_head ||
            CompareCanonicalGroupKeys(st->non_distinct_head_key,
                                      st->active_key) != 0) {
          st->non_distinct_done = true;
          break;
        }
        RETURN_IF_FAIL(st->active_table->AccumulateExcludingMask(
            0, st->non_distinct_head_row, st->distinct_skip_mask));
        st->non_distinct_needs_advance = true;
        RETURN_IF_FAIL(AdvanceMultiDistinctNonDistinct(st));
      }

      while (true) {
        if ((step_iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(CheckOocCancel(ctx));
        }
        if (st->distinct_needs_advance) {
          RETURN_IF_FAIL(AdvanceMultiDistinctStream(st));
        }
        if (!st->distinct_has_head ||
            CompareCanonicalGroupKeys(st->distinct_head_key, st->active_key) !=
                0) {
          break;
        }
        const Value& tag_val = st->distinct_head_row[gcnt];
        if (tag_val.type != VT::kInt64 || tag_val.AsInt64() < 0) {
          return StatusError(SC::kCorrupt,
                             "multi-distinct grouped tag corrupt");
        }
        const size_t tag = static_cast<size_t>(tag_val.AsInt64());
        if (tag >= st->distinct_agg_indices.size()) {
          return StatusError(SC::kCorrupt,
                             "multi-distinct grouped tag out of range");
        }
        if (tag != st->active_distinct_tag) {
          st->active_distinct_tag = tag;
          st->distinct_have_prev = false;
          st->distinct_prev_val = Value();
        }
        RETURN_IF_FAIL(AddDistinctValueIfNew(
            st->active_table.get(), st->distinct_agg_indices[tag],
            st->distinct_head_row[gcnt + 1], &st->distinct_have_prev,
            &st->distinct_prev_val));
        st->distinct_needs_advance = true;
        RETURN_IF_FAIL(AdvanceMultiDistinctStream(st));
      }

      if (!st->pending_finished_row.has_value()) {
        ASSIGN_OR_RETURN(Row, finished, st->active_table->Finish(0));
        st->pending_finished_row.emplace(std::move(finished));
        st->active_table.reset();
      }
      Row candidate = *st->pending_finished_row;
      RETURN_IF_FAIL(TryEmitGroupRow(std::move(candidate)).GetStatus());
      st->pending_finished_row.reset();
      st->has_active_group = false;
    }
    if (LimitReached()) {
      multi_distinct_grouped_.reset();
    }
    return Status::kSuccess;
  }

  // O(1)-memory-per-group fallback for skew leaves that combine multiple
  // DISTINCT aggregates over DIFFERENT child expressions (e.g.
  // COUNT(DISTINCT a.t), SUM(DISTINCT a.v), plus arbitrary non-DISTINCT
  // non-collection siblings). Each distinct child group gets its own
  // ExternalSorter pass over the already-spilled leaf, so resident state stays
  // bounded by budget_bytes_ even when the distinct cardinality exceeds it.
  // For ungrouped (global) leaves, each sorter is built and consumed
  // sequentially; for grouped leaves, sorters are built sequentially sorted by
  // (group_keys_, [distinct_val]) and lock-step merged one group at a time.
  StatusOr<bool> TryStartMultiDistinctSkewLeaf(PipelineContext* ctx,
                                               size_t current_leaf) {
    const PartitionLeaf& leaf = leaves_.leaves[current_leaf];
    if (partial_mode_ || has_collection_agg_ || !has_distinct_state_agg_ ||
        UseSingleCountDistinctSort()) {
      return false;
    }
    struct DistinctChildGroup {
      std::string key;
      Expression child;
      std::optional<slot_t> slot;
      std::vector<size_t> agg_indices;
    };
    std::vector<DistinctChildGroup> distinct_groups;
    std::vector<uint8_t> distinct_skip_mask(aggregates_.size(), 0);
    std::vector<std::shared_ptr<AggregateExpression>> stripped_owners;
    std::vector<const AggregateExpression*> table_aggs = aggregates_;
    size_t non_distinct_count = 0;

    for (size_t i = 0; i < aggregates_.size(); ++i) {
      const AggregateExpression* agg = aggregates_[i];
      if (agg == nullptr) {
        return false;
      }
      if (!agg->Distinct()) {
        ++non_distinct_count;
        continue;
      }
      if (!IsStrippableDistinctAgg(agg)) {
        return false;
      }
      auto stripped = std::make_shared<AggregateExpression>(
          agg->GetType(), agg->Child(), false);
      stripped->SetNullHandling(agg->GetNullHandling());
      table_aggs[i] = stripped.get();
      stripped_owners.push_back(std::move(stripped));
      distinct_skip_mask[i] = 1;

      const std::string child_key = agg->Child()->ToString();
      auto it = std::ranges::find_if(
          distinct_groups,
          [&](const DistinctChildGroup& g) { return g.key == child_key; });
      if (it == distinct_groups.end()) {
        distinct_groups.push_back(DistinctChildGroup{
            .key = child_key,
            .child = agg->Child(),
            .slot = ResolveColumnSlot(agg->Child(), input_schema_),
            .agg_indices = {i},
        });
      } else {
        it->agg_indices.push_back(i);
      }
    }
    if (distinct_groups.empty()) {
      return false;
    }

    if (group_keys_.empty()) {
      // K10: Single-scan fused tagged dedup over the spilled leaf. Narrow-range
      // INT64 COUNT(DISTINCT x) children use a grant-charged 8 KiB bitset and
      // drain into the shared tagged ExternalSorter on range/type/budget miss.
      constexpr size_t kBitsetBits = 65536;
      constexpr size_t kBitsetWords = kBitsetBits / 64;
      constexpr size_t kBitsetBytes = kBitsetWords * sizeof(uint64_t);
      struct NarrowDistinctBitset {
        std::vector<uint64_t> words;
        int64_t base{0};
        int64_t count{0};
        bool eligible{false};
        bool active{false};
        bool spilled{false};
      };
      constexpr size_t kMaxTotalBitsetBytes = 64ULL << 10;
      const size_t max_bitset_bytes =
          budget_bytes_ > 0 ? std::min(kMaxTotalBitsetBytes, budget_bytes_ / 2)
                            : kMaxTotalBitsetBytes;

      std::vector<NarrowDistinctBitset> bitsets(distinct_groups.size());
      for (size_t d = 0; d < distinct_groups.size(); ++d) {
        bitsets[d].eligible = std::ranges::all_of(
            distinct_groups[d].agg_indices,
            [&](size_t a) { return aggregates_[a]->GetType() == AT::kCount; });
      }
      std::optional<QueryMemoryGrant::LocalBatchCache> bitset_charge;
      if (grant_ != nullptr) {
        bitset_charge.emplace(grant_, 0);
      }
      size_t active_bitset_bytes = 0;
      auto release_bitset = [&](NarrowDistinctBitset* bs) noexcept {
        if (!bs->active) return;
        std::vector<uint64_t>().swap(bs->words);
        bs->active = false;
        active_bitset_bytes -= std::min(active_bitset_bytes, kBitsetBytes);
        if (bitset_charge.has_value()) {
          bitset_charge->Release(kBitsetBytes);
        }
      };
      const ScopeExit release_all_bitsets([&]() noexcept {
        for (auto& bs : bitsets) release_bitset(&bs);
        if (bitset_charge.has_value()) bitset_charge->ReleaseAll();
      });

      auto table =
          std::make_unique<PipelineGroupTable>(&input_schema_, &table_aggs);
      std::unique_ptr<ExternalSorter> distinct_sorter;
      auto ensure_distinct_sorter = [&]() -> Status {
        if (distinct_sorter != nullptr) return Status::kSuccess;
        const size_t sorter_budget =
            budget_bytes_ > 0
                ? std::max<size_t>(
                      4096, budget_bytes_ -
                                std::min(budget_bytes_, active_bitset_bytes))
                : 0;
        ASSIGN_OR_RETURN(std::unique_ptr<ExternalSorter>, s,
                         MakeLeafSorter(sorter_budget, 0, 2));
        distinct_sorter = std::move(s);
        return Status::kSuccess;
      };
      auto emit_tagged = [&](size_t tag, Value v) -> Status {
        RETURN_IF_FAIL(ensure_distinct_sorter());
        Row tagged;
        tagged.values_.reserve(2);
        tagged.values_.push_back(Value(static_cast<int64_t>(tag)));
        tagged.values_.push_back(std::move(v));
        return distinct_sorter->AddRow(std::move(tagged));
      };
      auto try_insert_bitset = [&](size_t d, const Value& dv,
                                   bool* inserted_in_bitset) -> Status {
        *inserted_in_bitset = false;
        NarrowDistinctBitset& bs = bitsets[d];
        if (!bs.eligible || bs.spilled) return Status::kSuccess;
        const bool is_signed_i64 =
            dv.type == VT::kInt64 && !dv.IsUnsigned() && !dv.IsInterval();
        if (!bs.active) {
          if (!is_signed_i64 ||
              active_bitset_bytes + kBitsetBytes > max_bitset_bytes ||
              (bitset_charge.has_value() &&
               !bitset_charge->Reserve(kBitsetBytes))) {
            bs.spilled = true;
            return Status::kSuccess;
          }
          const int64_t v = dv.AsInt64();
          constexpr auto kQuarter = static_cast<int64_t>(kBitsetBits / 4);
          constexpr auto kSpanMinusOne = static_cast<int64_t>(kBitsetBits - 1);
          if (v >= 0 && std::cmp_less(v, kBitsetBits)) {
            bs.base = 0;
          } else if (v >= std::numeric_limits<int64_t>::min() + kQuarter) {
            bs.base = std::min<int64_t>(
                v - kQuarter,
                std::numeric_limits<int64_t>::max() - kSpanMinusOne);
          } else {
            bs.base = v;
          }
          RETURN_IF_FAIL(RunAllocSafeWithRollback(
              [&]() -> Status {
                bs.words.assign(kBitsetWords, 0);
                bs.active = true;
                active_bitset_bytes += kBitsetBytes;
                return Status::kSuccess;
              },
              [&]() {
                if (bitset_charge.has_value()) {
                  bitset_charge->Release(kBitsetBytes);
                }
              }));
        }
        if (is_signed_i64) {
          const int64_t v = dv.AsInt64();
          if (v >= bs.base) {
            const uint64_t off =
                static_cast<uint64_t>(v) - static_cast<uint64_t>(bs.base);
            if (off < kBitsetBits) {
              const size_t wi = static_cast<size_t>(off >> 6);
              const uint64_t mask = uint64_t{1} << (off & 63U);
              if ((bs.words[wi] & mask) == 0) {
                bs.words[wi] |= mask;
                ++bs.count;
              }
              *inserted_in_bitset = true;
              return Status::kSuccess;
            }
          }
        }
        // Range or type miss: drain exact set bits into the shared tagged
        // sorter before releasing the bitset so no value is lost or doubled.
        for (size_t wi = 0; wi < kBitsetWords; ++wi) {
          uint64_t w = bs.words[wi];
          while (w != 0) {
            const auto bit = static_cast<size_t>(std::countr_zero(w));
            w &= w - 1;
            const int64_t val = bs.base + static_cast<int64_t>(wi * 64 + bit);
            RETURN_IF_FAIL(emit_tagged(d, Value(val)));
          }
        }
        release_bitset(&bs);
        bs.spilled = true;
        return Status::kSuccess;
      };

      bool any_row = false;
      size_t read_iter = 0;
      RETURN_IF_FAIL(RecursivePartitioner::ReadLeafRows(
          store_, leaf, [&](Row&& raw) -> Status {
            if ((read_iter++ & 4095U) == 0) {
              RETURN_IF_FAIL(CheckOocCancel(ctx));
            }
            if (!any_row) {
              ASSIGN_OR_RETURN(size_t, gid, table->FindOrCreate(Row{}));
              (void)gid;
              any_row = true;
            }
            if (non_distinct_count > 0) {
              RETURN_IF_FAIL(
                  table->AccumulateExcludingMask(0, raw, distinct_skip_mask));
            }
            for (size_t d = 0; d < distinct_groups.size(); ++d) {
              const DistinctChildGroup& dg = distinct_groups[d];
              Value dv;
              RETURN_IF_FAIL(EvalDistinctChild(dg.child, dg.slot, raw.Count(),
                                               input_schema_, raw, &dv));
              if (dv.IsNull()) continue;
              bool inserted = false;
              RETURN_IF_FAIL(try_insert_bitset(d, dv, &inserted));
              if (!inserted) {
                RETURN_IF_FAIL(emit_tagged(d, CanonicalGroupAggValue(dv)));
              }
            }
            return Status::kSuccess;
          }));

      for (size_t d = 0; d < distinct_groups.size(); ++d) {
        if (!bitsets[d].active) continue;
        for (const size_t idx : distinct_groups[d].agg_indices) {
          ASSIGN_OR_RETURN(AggAcc*, acc, table->StateFor(0, idx));
          if (acc->count > INT64_MAX - bitsets[d].count) {
            return StatusError(SC::kIsInfinity, "aggregate count overflow");
          }
          acc->count += bitsets[d].count;
        }
        release_bitset(&bitsets[d]);
      }

      if (distinct_sorter != nullptr) {
        RETURN_IF_FAIL(distinct_sorter->Finish());
        bool have_tag = false;
        size_t cur_tag = 0;
        bool have_prev = false;
        Value prev_val;
        Row sorted_row;
        size_t sort_iter = 0;
        while (true) {
          if ((sort_iter++ & 4095U) == 0) {
            RETURN_IF_FAIL(CheckOocCancel(ctx));
          }
          ASSIGN_OR_RETURN(bool, has, distinct_sorter->NextRow(&sorted_row));
          if (!has) break;
          if (sorted_row.Count() != 2 || sorted_row[0].type != VT::kInt64 ||
              sorted_row[0].AsInt64() < 0) {
            return StatusError(SC::kCorrupt,
                               "multi-distinct skew spill row corrupt");
          }
          const size_t tag = static_cast<size_t>(sorted_row[0].AsInt64());
          if (tag >= distinct_groups.size()) {
            return StatusError(SC::kCorrupt,
                               "multi-distinct skew spill tag out of range");
          }
          if (!have_tag || tag != cur_tag) {
            cur_tag = tag;
            have_tag = true;
            have_prev = false;
            prev_val = Value();
          }
          RETURN_IF_FAIL(AddDistinctValueIfNew(
              table.get(), distinct_groups[tag].agg_indices, sorted_row[1],
              &have_prev, &prev_val));
        }
      }

      if (any_row) {
        ASSIGN_OR_RETURN(Row, finished, table->Finish(0));
        multi_distinct_ready_row_ = std::move(finished);
      }
      leaves_.DropLeaf(current_leaf);
      return true;
    }

    // K10: Grouped multi-distinct skew leaf. Single scan over the spilled leaf
    // populates at most 2 ExternalSorters: an optional non-distinct sorter
    // (sorted by group_keys_, keeping raw multiplicity) and ONE fused tagged
    // distinct sorter ordered by (group_keys..., tag_u8, distinct_val).
    const size_t gcnt = group_keys_.size();
    const size_t max_slot = std::numeric_limits<slot_t>::max();
    if (gcnt > max_slot || gcnt + 2 > max_slot) {
      return StatusError(SC::kInvalidArgument,
                         "multi-distinct sort key column index out of range");
    }
    const size_t num_sorters = 1 + static_cast<size_t>(non_distinct_count > 0);
    const size_t per_sorter_budget =
        budget_bytes_ > 0 ? std::max<size_t>(4096, budget_bytes_ / num_sorters)
                          : 0;

    auto state = std::make_unique<MultiDistinctGroupedState>();
    state->stripped_owners = std::move(stripped_owners);
    state->table_aggs = std::move(table_aggs);
    state->distinct_skip_mask = std::move(distinct_skip_mask);
    state->distinct_agg_indices.reserve(distinct_groups.size());
    for (const DistinctChildGroup& dg : distinct_groups) {
      state->distinct_agg_indices.push_back(dg.agg_indices);
    }
    state->raw_width = input_schema_.ColumnCount();
    if (non_distinct_count > 0) {
      ASSIGN_OR_RETURN(
          std::unique_ptr<ExternalSorter>, nd_sorter,
          MakeLeafSorter(per_sorter_budget, state->raw_width, gcnt));
      state->non_distinct_sorter = std::move(nd_sorter);
    }

    bool first_row = true;
    size_t read_iter = 0;
    RETURN_IF_FAIL(RecursivePartitioner::ReadLeafRows(
        store_, leaf, [&](Row&& raw) -> Status {
          if ((read_iter++ & 4095U) == 0) {
            RETURN_IF_FAIL(CheckOocCancel(ctx));
          }
          if (non_distinct_count > 0 && raw.Count() != state->raw_width) {
            if (!first_row) {
              return StatusError(SC::kCorrupt,
                                 "inconsistent raw aggregate spill row width");
            }
            state->raw_width = raw.Count();
            ASSIGN_OR_RETURN(
                std::unique_ptr<ExternalSorter>, nd_sorter,
                MakeLeafSorter(per_sorter_budget, state->raw_width, gcnt));
            state->non_distinct_sorter = std::move(nd_sorter);
          }
          first_row = false;
          Row key;
          Row display;
          bool has_display = false;
          RETURN_IF_FAIL(ExtractCanonicalKeysImpl(
              raw, input_schema_, group_keys_, group_key_slots_, &key, &display,
              &has_display));
          const Row& disp_src = has_display ? display : key;
          for (size_t d = 0; d < distinct_groups.size(); ++d) {
            const DistinctChildGroup& dg = distinct_groups[d];
            // When there is no non-distinct sorter, keep NULL distinct values
            // in the first distinct stream so groups whose distinct inputs are
            // all NULL are still emitted with COUNT=0 / SUM=NULL / AVG=NULL.
            const bool preserve_null_groups =
                (non_distinct_count == 0 && d == 0);
            Value dv;
            RETURN_IF_FAIL(EvalDistinctChild(dg.child, dg.slot, raw.Count(),
                                             input_schema_, raw, &dv));
            if (dv.IsNull() && !preserve_null_groups) {
              continue;
            }
            if (state->distinct_sorter == nullptr) {
              ASSIGN_OR_RETURN(std::unique_ptr<ExternalSorter>, ds,
                               MakeLeafSorter(per_sorter_budget, 0, gcnt + 2));
              state->distinct_sorter = std::move(ds);
            }
            Row tagged;
            tagged.values_.reserve(2 * gcnt + 2);
            for (const Value& kv : key.values_) {
              tagged.values_.push_back(kv);
            }
            tagged.values_.push_back(Value(static_cast<int64_t>(d)));
            tagged.values_.push_back(dv.IsNull() ? Value()
                                                 : CanonicalGroupAggValue(dv));
            for (const Value& dk : disp_src.values_) {
              tagged.values_.push_back(dk);
            }
            RETURN_IF_FAIL(state->distinct_sorter->AddRow(std::move(tagged)));
          }
          if (non_distinct_count > 0) {
            raw.values_.reserve(raw.Count() + gcnt);
            for (const Value& kv : key.values_) {
              raw.values_.push_back(kv);
            }
            RETURN_IF_FAIL(state->non_distinct_sorter->AddRow(std::move(raw)));
          }
          return Status::kSuccess;
        }));

    if (state->non_distinct_sorter != nullptr) {
      RETURN_IF_FAIL(state->non_distinct_sorter->Finish());
    }
    if (state->distinct_sorter != nullptr) {
      RETURN_IF_FAIL(state->distinct_sorter->Finish());
    }

    RETURN_IF_FAIL(AdvanceMultiDistinctNonDistinct(state.get()));
    RETURN_IF_FAIL(AdvanceMultiDistinctStream(state.get()));
    leaves_.DropLeaf(current_leaf);
    multi_distinct_grouped_ = std::move(state);
    return true;
  }

  Status BuildRawKeyedLeafSorter(PipelineContext* ctx,
                                 const PartitionLeaf& leaf,
                                 size_t sorter_budget, bool append_distinct,
                                 const Expression& distinct_child,
                                 std::optional<slot_t> distinct_slot,
                                 std::unique_ptr<ExternalSorter>* sorter_out,
                                 size_t* raw_width_out) {
    const size_t gcnt = group_keys_.size();
    const size_t key_count = gcnt + static_cast<size_t>(append_distinct);
    std::unique_ptr<ExternalSorter> local_sorter;
    size_t local_raw_width = input_schema_.ColumnCount();
    auto build_sorter = [&](size_t raw_width) -> Status {
      ASSIGN_OR_RETURN(std::unique_ptr<ExternalSorter>, s,
                       MakeLeafSorter(sorter_budget, raw_width, key_count));
      local_sorter = std::move(s);
      return Status::kSuccess;
    };
    RETURN_IF_FAIL(build_sorter(local_raw_width));
    bool first_row = true;
    size_t iter = 0;
    RETURN_IF_FAIL(RecursivePartitioner::ReadLeafRows(
        store_, leaf, [&](Row&& raw) -> Status {
          if ((iter++ & 4095U) == 0) {
            RETURN_IF_FAIL(CheckOocCancel(ctx));
          }
          if (raw.Count() != local_raw_width) {
            if (!first_row) {
              return StatusError(SC::kCorrupt,
                                 "inconsistent raw aggregate spill row width");
            }
            local_raw_width = raw.Count();
            RETURN_IF_FAIL(build_sorter(local_raw_width));
          }
          first_row = false;
          ASSIGN_OR_RETURN(Row, key, ExtractKeyFromRaw(raw));
          raw.values_.reserve(raw.Count() + key_count);
          for (const Value& kv : key.values_) {
            raw.values_.push_back(kv);
          }
          if (append_distinct) {
            Value dv;
            RETURN_IF_FAIL(EvalDistinctChild(distinct_child, distinct_slot,
                                             local_raw_width, input_schema_,
                                             raw, &dv));
            raw.values_.push_back(CanonicalGroupAggValue(dv));
          }
          return local_sorter->AddRow(std::move(raw));
        }));
    RETURN_IF_FAIL(local_sorter->Finish());
    *raw_width_out = local_raw_width;
    *sorter_out = std::move(local_sorter);
    return Status::kSuccess;
  }

  [[nodiscard]] StatusOr<Row> PrependCanonicalPartialKeys(Row&& r) const {
    const size_t gcnt = group_keys_.size();
    if (r.Count() < gcnt || !ValidPartialWidth(r.Count() - gcnt)) {
      return StatusError(SC::kCorrupt, "corrupt packed partial aggregate row");
    }
    if (gcnt == 0) {
      return std::move(r);
    }
    Row out;
    out.values_.reserve(gcnt + r.Count());
    for (size_t i = 0; i < gcnt; ++i) {
      out.values_.push_back(CanonicalGroupAggValue(r[i]));
    }
    for (Value& v : r.values_) {
      out.values_.push_back(std::move(v));
    }
    return out;
  }

  Status StartSkewLeafRange(PipelineContext* ctx, size_t begin, size_t end) {
    if (leaf_grant_cache_.has_value()) {
      leaf_grant_cache_->ReleaseAll();
    }
    const size_t gcnt = group_keys_.size();
    ASSIGN_OR_RETURN(
        std::unique_ptr<ExternalSorter>, local_sorter,
        MakeLeafSorter(budget_bytes_, 0, gcnt,
                       "partial aggregate key column index out of range"));
    size_t skew_iter = 0;
    for (size_t li = begin; li < end; ++li) {
      RETURN_IF_FAIL(ForEachLeafRow(
          store_, leaves_.leaves[li], ctx, [&](Row&& r) -> Status {
            if ((skew_iter++ & 4095U) == 0) {
              RETURN_IF_FAIL(CheckOocCancel(ctx));
            }
            ASSIGN_OR_RETURN(Row, keyed,
                             PrependCanonicalPartialKeys(std::move(r)));
            return local_sorter->AddRow(std::move(keyed));
          }));
    }
    RETURN_IF_FAIL(local_sorter->Finish());
    skew_raw_width_ = input_schema_.ColumnCount();
    skew_sorter_ = std::move(local_sorter);
    skew_table_.reset();
    have_active_skew_key_ = false;
    have_prev_distinct_ = false;
    skew_drop_begin_ = begin;
    skew_drop_end_ = end;
    return Status::kSuccess;
  }

  Status StartSkewLeaf(PipelineContext* ctx, size_t current_leaf) {
    const PartitionLeaf& leaf = leaves_.leaves[current_leaf];
    if (leaf_grant_cache_.has_value()) {
      leaf_grant_cache_->ReleaseAll();
    }
    ASSIGN_OR_RETURN(bool, handled_multi_distinct,
                     TryStartMultiDistinctSkewLeaf(ctx, current_leaf));
    if (handled_multi_distinct) {
      return Status::kSuccess;
    }
    // Keep ActiveConsumerGuard alive for the skew sorter; commit to
    // skew_sorter_ only after ReadLeafRows + Finish succeed so failures cannot
    // strand a partial sorter for retries.
    const size_t gcnt = group_keys_.size();
    std::unique_ptr<ExternalSorter> local_sorter;
    size_t local_raw_width = input_schema_.ColumnCount();
    if (partial_mode_) {
      ASSIGN_OR_RETURN(
          std::unique_ptr<ExternalSorter>, s,
          MakeLeafSorter(budget_bytes_, 0, gcnt,
                         "partial aggregate key column index out of range"));
      local_sorter = std::move(s);
      size_t skew_iter = 0;
      RETURN_IF_FAIL(ForEachLeafRow(store_, leaf, ctx, [&](Row&& r) -> Status {
        if ((skew_iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(CheckOocCancel(ctx));
        }
        ASSIGN_OR_RETURN(Row, keyed, PrependCanonicalPartialKeys(std::move(r)));
        return local_sorter->AddRow(std::move(keyed));
      }));
      RETURN_IF_FAIL(local_sorter->Finish());
    } else {
      const bool single_cd = UseSingleCountDistinctSort();
      const Expression distinct_child =
          single_cd ? aggregates_[shared_distinct_agg_indices_.front()]->Child()
                    : Expression{};
      RETURN_IF_FAIL(BuildRawKeyedLeafSorter(
          ctx, leaf, budget_bytes_, single_cd, distinct_child,
          single_distinct_child_slot_, &local_sorter, &local_raw_width));
    }
    skew_raw_width_ = local_raw_width;
    skew_sorter_ = std::move(local_sorter);
    skew_table_.reset();
    have_active_skew_key_ = false;
    have_prev_distinct_ = false;
    skew_drop_begin_ = current_leaf;
    skew_drop_end_ = current_leaf + 1;
    return Status::kSuccess;
  }

  Status PumpSkewSorter(PipelineContext* ctx, uint32_t max_rows) {
    const size_t gcnt = group_keys_.size();
    const bool single_cd = !partial_mode_ && UseSingleCountDistinctSort();
    const size_t key_start = partial_mode_ ? 0 : skew_raw_width_;
    Row sorted_row;
    size_t pump_iter = 0;
    while (pending_out_.Size() < max_rows && !LimitReached()) {
      if ((pump_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(CheckOocCancel(ctx));
      }
      ASSIGN_OR_RETURN(bool, has, skew_sorter_->NextRow(&sorted_row));
      if (!has) {
        if (skew_table_ != nullptr && !skew_table_->empty()) {
          ASSIGN_OR_RETURN(Row, fin, FinishLeaf(*skew_table_, 0));
          RETURN_IF_FAIL(TryEmitGroupRow(std::move(fin)).GetStatus());
        }
        skew_table_.reset();
        have_active_skew_key_ = false;
        skew_sorter_.reset();
        for (size_t li = skew_drop_begin_; li < skew_drop_end_; ++li) {
          leaves_.DropLeaf(li);
        }
        break;
      }

      const size_t total_columns = sorted_row.Count();
      if (partial_mode_ ? (total_columns < 2 * gcnt ||
                           !ValidPartialWidth(total_columns - 2 * gcnt))
                        : (key_start > total_columns ||
                           gcnt > total_columns - key_start ||
                           total_columns - key_start - gcnt !=
                               static_cast<size_t>(single_cd))) {
        return StatusError(SC::kCorrupt,
                           "skew aggregate spill row width mismatch");
      }
      Row cur_key;
      auto begin =
          sorted_row.values_.begin() + static_cast<ptrdiff_t>(key_start);
      cur_key.values_.assign(begin, begin + static_cast<ptrdiff_t>(gcnt));

      if (have_active_skew_key_ &&
          !relational_detail::GroupKeyEqual{}(active_skew_key_, cur_key)) {
        // Flush the finished group before starting the next -> at most one
        // group's state is resident regardless of partition skew. Per-group
        // bytes are O(1) on the stripped-distinct path and budget-guarded
        // (kTooBigData) for collection/distinct-state aggregates below.
        ASSIGN_OR_RETURN(Row, fin, FinishLeaf(*skew_table_, 0));
        RETURN_IF_FAIL(TryEmitGroupRow(std::move(fin)).GetStatus());
        skew_table_.reset();
        have_active_skew_key_ = false;
        have_prev_distinct_ = false;
        skew_group_bytes_ = 0;
        if (LimitReached()) {
          skew_sorter_.reset();
          for (size_t li = skew_drop_begin_; li < skew_drop_end_; ++li) {
            leaves_.DropLeaf(li);
          }
          break;
        }
      }

      if (!have_active_skew_key_) {
        active_skew_key_ = std::move(cur_key);
        // Only use the DISTINCT-stripped clones on the single_cd raw-sort path.
        // In partial_mode_, MergePackedPartialStates merges serialized DISTINCT
        // partial states using shapes_[a], so skew_table_ must hold the
        // original distinct_mode accumulators (otherwise Finish() returns
        // count_ == 0).
        skew_table_ = std::make_unique<PipelineGroupTable>(
            &input_schema_, single_cd ? &skew_table_aggregates_ : &aggregates_);
        Row display_key;
        bool has_display = false;
        if (partial_mode_) {
          for (size_t i = 0; i < gcnt; ++i) {
            if (ValueNeedsCasePreservation(sorted_row[gcnt + i])) {
              has_display = true;
              break;
            }
          }
          if (has_display) {
            display_key.values_.assign(
                sorted_row.values_.begin() + static_cast<ptrdiff_t>(gcnt),
                sorted_row.values_.begin() + static_cast<ptrdiff_t>(2 * gcnt));
          }
        } else {
          Row tmp_canon;
          RETURN_IF_FAIL(ExtractCanonicalKeysImpl(
              sorted_row, input_schema_, group_keys_, group_key_slots_,
              &tmp_canon, &display_key, &has_display));
        }
        ASSIGN_OR_RETURN(size_t, gid,
                         skew_table_->FindOrCreateWithDisplay(
                             active_skew_key_.values_,
                             has_display ? &display_key.values_ : nullptr));
        (void)gid;
        have_active_skew_key_ = true;
        skew_group_bytes_ = 0;
      }

      if (partial_mode_) {
        if (gcnt > 0) {
          sorted_row.values_.erase(
              sorted_row.values_.begin(),
              sorted_row.values_.begin() + static_cast<ptrdiff_t>(gcnt));
        }
        RETURN_IF_FAIL(
            MergePackedPartialStates(skew_table_.get(), 0, sorted_row));
      } else if (single_cd) {
        // Sorted by (group_key, distinct_val): fold non-distinct siblings on
        // every row, deduplicate adjacent equal distinct_vals, and feed each
        // once into the DISTINCT-stripped skew-table clone so the accumulator
        // keeps O(1) state per group instead of materializing a distinct set.
        const Value dval = sorted_row[skew_raw_width_ + gcnt];
        sorted_row.values_.resize(skew_raw_width_);
        if (aggregates_.size() > shared_distinct_agg_indices_.size()) {
          RETURN_IF_FAIL(skew_table_->AccumulateExcludingMask(
              0, sorted_row, shared_distinct_skip_mask_));
        }
        RETURN_IF_FAIL(AddDistinctValueIfNew(
            skew_table_.get(), shared_distinct_agg_indices_, dval,
            &have_prev_distinct_, &prev_distinct_val_, &skew_group_bytes_));
      } else {
        sorted_row.values_.resize(skew_raw_width_);
        RETURN_IF_FAIL(skew_table_->Accumulate(0, sorted_row));
        size_t accounted_bytes = 0;
        if (has_collection_agg_) {
          // Collection aggregates (ARRAY_AGG/STRING_AGG) buffer every input
          // row, so the raw-row byte estimate is the retained-state size.
          skew_group_bytes_ = SaturatingAddBytes(
              skew_group_bytes_, EstimateRowMemoryBytes(sorted_row));
          accounted_bytes =
              SaturatingAddBytes(accounted_bytes, skew_group_bytes_);
        }
        if (has_distinct_state_agg_) {
          // DISTINCT accumulators retain one set entry per distinct value,
          // not per row: charging raw row bytes would reject
          // duplicate-heavy inputs whose real footprint is tiny. Charge the
          // live sets' real retained bytes (VARCHAR payloads included) via
          // DistinctRetainedBytes, saturating on add so an extreme cardinality
          // cannot wrap past the budget check (a stripped single DISTINCT
          // aggregate never reaches this branch -- its clone is not
          // distinct_mode).
          size_t distinct_bytes = 0;
          for (size_t a = 0; a < aggregates_.size(); ++a) {
            if (aggregates_[a] == nullptr || !shapes_[a].distinct_mode) {
              continue;
            }
            ASSIGN_OR_RETURN(AggAcc*, st, skew_table_->StateFor(0, a));
            distinct_bytes =
                SaturatingAddBytes(distinct_bytes, st->DistinctRetainedBytes());
          }
          accounted_bytes = SaturatingAddBytes(accounted_bytes, distinct_bytes);
        }
        if ((has_collection_agg_ || has_distinct_state_agg_) &&
            budget_bytes_ > 0 && accounted_bytes > budget_bytes_) {
          return StatusError(
              SC::kTooBigData,
              "Single aggregate group exceeds operator memory budget");
        }
      }
    }
    return Status::kSuccess;
  }

  SpillStore* store_{nullptr};
  PartitionLeafSet leaves_;
  Schema input_schema_;
  Schema output_schema_;
  std::vector<Expression> group_keys_;
  std::vector<std::optional<slot_t>> group_key_slots_;
  std::vector<Expression> aggregate_owners_;
  std::vector<const AggregateExpression*> aggregates_, outputs_;
  Expression having_predicate_;
  std::vector<Expression> having_conjuncts_;
  std::optional<size_t> output_limit_;
  std::optional<HighTopKHint> topk_hint_;
  bool use_leaf_topk_{false};
  bool topk_emitted_{false};
  std::vector<Row> topk_heap_;
  size_t topk_bytes_{0};
  std::optional<QueryMemoryGrant::LocalBatchCache> topk_grant_cache_;
  size_t emitted_groups_{0};
  StagedRowTileBuffer pending_out_;
  // AnalyzeShape scans strings; compute once per aggregate rather than on
  // every spilled partial-state merge below.
  std::vector<AggAcc::Shape> shapes_;
  bool partial_mode_{false};
  bool compact_only_{false};
  std::unique_ptr<CompactLeafMerger> active_compact_;
  size_t active_compact_cursor_{0};
  bool active_compact_overflow_checked_{false};
  std::shared_ptr<const StateBindings> layout_;
  bool has_collection_agg_{false};
  std::optional<slot_t> single_distinct_child_slot_;
  std::vector<size_t> shared_distinct_agg_indices_;
  std::vector<uint8_t> shared_distinct_skip_mask_;
  // Owned DISTINCT-stripped clones used by the skew table when all DISTINCT
  // aggregates share one plain child expression (see
  // SharedStrippableDistinctAggregates). Non-empty implies the skew path is
  // the sorted distinct path, so its per-group state stays O(1).
  std::vector<std::shared_ptr<AggregateExpression>> skew_strip_aggregates_;
  std::vector<const AggregateExpression*> skew_table_aggregates_;
  bool has_distinct_state_agg_{false};
  size_t budget_bytes_{0};
  QueryMemoryGrant* grant_{nullptr};
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> consumer_guard_;
  std::optional<QueryMemoryGrant::LocalBatchCache> leaf_grant_cache_;
  std::string label_;

  ooc::PartitionState leaf_state_{ooc::PartitionState::Phase::kPartitioned};
  size_t leaf_idx_{0};
  std::unique_ptr<PipelineGroupTable> active_table_;
  size_t active_table_cursor_{0};
  std::optional<Row> multi_distinct_ready_row_;
  std::unique_ptr<MultiDistinctGroupedState> multi_distinct_grouped_;

  std::unique_ptr<ExternalSorter> skew_sorter_;
  std::unique_ptr<PipelineGroupTable> skew_table_;
  Row active_skew_key_;
  bool have_active_skew_key_{false};
  size_t skew_group_bytes_{0};
  size_t skew_raw_width_{0};
  size_t skew_drop_begin_{0};
  size_t skew_drop_end_{0};
  Value prev_distinct_val_;
  bool have_prev_distinct_{false};
  std::shared_ptr<std::atomic<size_t>> output_groups_;
};

}  // namespace

StatusOr<size_t> PipelineGroupTable::StateIndex(size_t group,
                                                size_t index) const {
  const size_t count = AggregateCount();
  if (group >= keys_.size() || index >= count || index >= aggregates_->size() ||
      group > (std::numeric_limits<size_t>::max() - index) / count) {
    return StatusError(SC::kInvalidArgument,
                       "aggregate state index out of range");
  }
  if ((*aggregates_)[index] == nullptr) {
    return StatusError(SC::kInvalidArgument, "empty aggregate slot");
  }
  const size_t flat = (group * count) + index;
  const size_t block = flat / kStateBlockElements;
  if (block >= states_.size() ||
      flat % kStateBlockElements >= states_[block]->size()) {
    return StatusError(SC::kCorrupt, "aggregate state block is incomplete");
  }
  return flat;
}

StatusOr<AggAcc*> PipelineGroupTable::StateFor(size_t group, size_t index) {
  ASSIGN_OR_RETURN(size_t, flat, StateIndex(group, index));
  return &(*states_[flat / kStateBlockElements])[flat % kStateBlockElements];
}

StatusOr<const AggAcc*> PipelineGroupTable::StateFor(size_t group,
                                                     size_t index) const {
  ASSIGN_OR_RETURN(size_t, flat, StateIndex(group, index));
  return &(*states_[flat / kStateBlockElements])[flat % kStateBlockElements];
}

Status PipelineGroupTable::CheckAggregateList() {
  const size_t count = aggregates_->size();
  if (keys_.empty()) {
    aggregate_count_ = count;
    return Status::kSuccess;
  }
  if (aggregate_count_ != count) {
    return StatusError(SC::kRuntimeError,
                       "aggregate list resized after the group table started");
  }
  return Status::kSuccess;
}

void PipelineGroupTable::AppendGroupStates() {
  for (size_t i = 0; i < AggregateCount(); ++i) {
    const AggregateExpression* aggregate = (*aggregates_)[i];
    EmplaceState(aggregate, input_schema_);
  }
}

void PipelineGroupTable::RehashTable(size_t min_capacity) {
  size_t cap = 16;
  while (cap < min_capacity) {
    cap <<= 1U;
  }
  std::vector<KeySlot> next(cap);
  const size_t mask = cap - 1;
  const relational_detail::GroupKeyTransparentHash hasher{};
  for (size_t gid = 0; gid < keys_.size(); ++gid) {
    const size_t h = hasher(keys_[gid]);
    const auto h32 = static_cast<uint32_t>(h >> 32);
    size_t slot = h & mask;
    while (next[slot].group_plus_1 != 0) {
      slot = (slot + 1) & mask;
    }
    next[slot] =
        KeySlot{.group_plus_1 = static_cast<uint32_t>(gid + 1), .hash32 = h32};
  }
  table_.swap(next);
}

StatusOr<size_t> PipelineGroupTable::FindOrCreate(
    const std::vector<Value>& canonical_key) {
  RETURN_IF_FAIL(CheckAggregateList());
  if ((keys_.size() + 1) * 10 >= table_.size() * 7) {
    RehashTable(std::max<size_t>(16, table_.size() * 2));
  }
  const relational_detail::GroupKeyTransparentHash hasher{};
  const relational_detail::GroupKeyTransparentEqual eq{};
  const size_t h = hasher(canonical_key);
  const auto h32 = static_cast<uint32_t>(h >> 32);
  const size_t mask = table_.size() - 1;
  size_t slot = h & mask;
  while (table_[slot].group_plus_1 != 0) {
    const size_t gid = static_cast<size_t>(table_[slot].group_plus_1 - 1);
    if (table_[slot].hash32 == h32 && eq(canonical_key, keys_[gid])) {
      return gid;
    }
    slot = (slot + 1) & mask;
  }
  const size_t group = keys_.size();
  if (!FitsGroupIds(group, 1)) return Status::kTooBigData;
  keys_.emplace_back(canonical_key);
  table_[slot] =
      KeySlot{.group_plus_1 = static_cast<uint32_t>(group + 1), .hash32 = h32};
  AppendGroupStates();
  return group;
}

StatusOr<size_t> PipelineGroupTable::FindOrCreateWithDisplay(
    const std::vector<Value>& canonical_key,
    const std::vector<Value>* display_key) {
  const size_t before = keys_.size();
  ASSIGN_OR_RETURN(size_t, group, FindOrCreate(canonical_key));
  if (group == before && display_key != nullptr) {
    display_keys_.emplace(static_cast<uint32_t>(group), Row(*display_key));
  }
  return group;
}

StatusOr<size_t> PipelineGroupTable::FindOrCreate(Row key) {
  RETURN_IF_FAIL(CheckAggregateList());
  if ((keys_.size() + 1) * 10 >= table_.size() * 7) {
    RehashTable(std::max<size_t>(16, table_.size() * 2));
  }
  const relational_detail::GroupKeyTransparentHash hasher{};
  const relational_detail::GroupKeyTransparentEqual eq{};
  const size_t h = hasher(key);
  const auto h32 = static_cast<uint32_t>(h >> 32);
  const size_t mask = table_.size() - 1;
  size_t slot = h & mask;
  while (table_[slot].group_plus_1 != 0) {
    const size_t gid = static_cast<size_t>(table_[slot].group_plus_1 - 1);
    if (table_[slot].hash32 == h32 && eq(key, keys_[gid])) {
      return gid;
    }
    slot = (slot + 1) & mask;
  }
  const size_t group = keys_.size();
  if (!FitsGroupIds(group, 1)) return Status::kTooBigData;
  keys_.push_back(std::move(key));
  table_[slot] =
      KeySlot{.group_plus_1 = static_cast<uint32_t>(group + 1), .hash32 = h32};
  AppendGroupStates();
  return group;
}

Status PipelineGroupTable::Accumulate(size_t group, const Row& row) {
  return AccumulateExcludingMask(group, row, {});
}

Status PipelineGroupTable::AccumulateExcludingMask(
    size_t group, const Row& row, const std::vector<uint8_t>& skip_mask) {
  RETURN_IF_FAIL(CheckAggregateList());
  if (group >= keys_.size()) {
    return StatusError(SC::kInvalidArgument,
                       "aggregate group index out of range");
  }
  for (size_t i = 0; i < AggregateCount(); ++i) {
    if (i < skip_mask.size() && skip_mask[i] != 0) {
      continue;
    }
    const AggregateExpression* aggregate = (*aggregates_)[i];
    if (aggregate == nullptr) {
      continue;
    }
    ASSIGN_OR_RETURN(AggAcc*, state, StateFor(group, i));
    if (state->IsDone()) {
      continue;
    }
    if (aggregate->WhereFilter()) {
      ASSIGN_OR_RETURN(
          Value, keep,
          (aggregate->WhereFilter()->TryEvaluate(row, *input_schema_)));
      if (!relational_detail::Truthy(keep)) {
        continue;
      }
    }
    relational_detail::AggregateInput input;
    if (LambAggregateTraits::CountStar(*aggregate)) {
      input.value = Value(1);
    } else if (aggregate->Child()) {
      ASSIGN_OR_RETURN(Value, value,
                       (aggregate->Child()->TryEvaluate(row, *input_schema_)));
      input.value = std::move(value);
    }
    if (aggregate->Having() != AggregateHavingModifier::kNone &&
        aggregate->HavingCondition()) {
      ASSIGN_OR_RETURN(
          Value, condition,
          (aggregate->HavingCondition()->TryEvaluate(row, *input_schema_)));
      input.condition = std::move(condition);
    }
    for (const auto& term : aggregate->InnerOrderBy()) {
      ASSIGN_OR_RETURN(Value, key,
                       (term.expression->TryEvaluate(row, *input_schema_)));
      input.order_keys.push_back(std::move(key));
    }
    if (aggregate->SecondaryArg()) {
      ASSIGN_OR_RETURN(
          Value, auxiliary,
          (aggregate->SecondaryArg()->TryEvaluate(row, *input_schema_)));
      input.auxiliary = std::move(auxiliary);
    }
    for (const Expression& extra : aggregate->TrailingArgs()) {
      if (!extra) {
        continue;
      }
      ASSIGN_OR_RETURN(Value, trailing,
                       (extra->TryEvaluate(row, *input_schema_)));
      input.trailing_values.push_back(std::move(trailing));
    }
    RETURN_IF_FAIL(state->Add(std::move(input)));
  }
  return Status::kSuccess;
}

StatusOr<Row> PipelineGroupTable::Finish(size_t group) {
  RETURN_IF_FAIL(CheckAggregateList());
  if (group >= keys_.size()) {
    return StatusError(SC::kInvalidArgument,
                       "aggregate group index out of range");
  }
  return FinishGroup(*this, group, *aggregates_, {});
}

void PipelineGroupTable::Clear() {
  table_.clear();
  keys_.clear();
  display_keys_.clear();
  if (states_.size() > 1) {
    states_.resize(1);
  }
  if (!states_.empty()) {
    states_[0]->clear();
  }
}

AggregateInputView AggregateInputView::Borrow(const ColumnVector& column) {
  AggregateInputView view{column.Type(), column.Size(), column.NullBitmap()};
  view.is_unsigned = column.IsUnsigned();
  view.heterogeneous = column.IsHeterogeneous();
  if (IsIntLikeType(view.col_type) && column.IntegerData().size() >= view.size)
    view.i64 = column.IntegerData().data();
  if (view.col_type == VT::kDouble && column.DoubleData().size() >= view.size)
    view.f64 = column.DoubleData().data();
  if (view.col_type == VT::kVarChar && !view.heterogeneous &&
      column.ColumnCollation() == Collation::kNone &&
      !column.HasMixedCollation() && !column.HasDictCodes() &&
      column.StringSlices().size() >= view.size)
    view.slices = column.StringSlices().data();
  if (view.col_type == VT::kNumeric && !view.heterogeneous) {
    const DecimalLayout dl = column.GetDecimalLayout();
    if (dl == DecimalLayout::kDec64 &&
        column.IntegerData().size() >= view.size) {
      view.i64 = column.IntegerData().data();
      view.decimal_layout = dl;
      view.decimal_scale = column.DecimalScale();
    } else if (dl == DecimalLayout::kDec128 &&
               column.Decimal128Data().size() >= view.size) {
      view.dec128 = column.Decimal128Data().data();
      view.decimal_layout = dl;
      view.decimal_scale = column.DecimalScale();
    } else if (column.NestedData().size() >= view.size) {
      view.numeric = column.NestedData().data();
    }
  }
  return view;
}

namespace {

// LambProjectionStage::Match emits SQL literals as kFrameSlot; materialize
// signed non-predicate INT64 frame slots into kImm so stage_opt pattern
// matchers (E7b/K9) can inspect bound constants without altering the shared
// execution program. Slots referenced by kDerivedFrame (e.g. kDivMagicI64)
// are left untouched.
std::optional<LambScalar> MaterializeInt64FrameSlots(
    const LambScalar& prog, std::span<const int64_t> literals) {
  if (!prog.Valid() || !prog.outputs.empty()) return std::nullopt;
  std::vector<uint8_t> derived_slot;
  for (const auto& inst : prog.code) {
    if (inst.kind == LambScalar::Kind::kDerivedFrame) {
      if (derived_slot.empty()) {
        derived_slot.assign(prog.num_frame_slots, 0);
      }
      if (inst.rhs < derived_slot.size()) derived_slot[inst.rhs] = 1;
    }
  }
  LambScalar copy = prog;
  for (auto& inst : copy.code) {
    if (inst.kind != LambScalar::Kind::kFrameSlot || inst.type != VT::kInt64 ||
        LambScalar::Predicate(inst) || inst.lhs >= literals.size() ||
        (!derived_slot.empty() && inst.lhs < derived_slot.size() &&
         derived_slot[inst.lhs] != 0)) {
      continue;
    }
    if (copy.imm_words.size() >= UINT32_MAX) return std::nullopt;
    const auto imm_idx = static_cast<uint32_t>(copy.imm_words.size());
    copy.imm_words.push_back(literals[inst.lhs]);
    inst.kind = LambScalar::Kind::kImm;
    inst.lhs = imm_idx;
    inst.rhs = 0;
    inst.op = BinaryOperation{};
  }
  if (!copy.Valid()) return std::nullopt;
  return copy;
}

// Cheap bind-time syntactic filter mirroring TryFactorAffineSum so non-affine
// expressions never pay per-tile ZoneMap/analysis work. Soundness is strictly
// proved by TryFactorAffineSum against Proven or real tile ZoneMap guards.
bool LooksAffineInt64(const LambScalar& prog, uint32_t* x_slot_out) noexcept {
  using Kind = LambScalar::Kind;
  if (prog.code.empty() || !prog.outputs.empty() || prog.code.size() > 16U) {
    return false;
  }
  auto is_i64_in = [&](uint32_t id) noexcept {
    const auto& in = prog.code[id];
    return in.kind == Kind::kInput && in.type == VT::kInt64 &&
           !LambScalar::Predicate(in);
  };
  auto is_i64_imm = [&](uint32_t id) noexcept {
    const auto& in = prog.code[id];
    return in.kind == Kind::kImm && in.type == VT::kInt64 &&
           !LambScalar::Predicate(in);
  };
  auto is_mul = [&](uint32_t id, uint32_t* x_id) noexcept {
    const auto& in = prog.code[id];
    if (in.kind != Kind::kBinary || in.op != BinaryOperation::kMultiply ||
        in.type != VT::kInt64) {
      return false;
    }
    if (is_i64_in(in.lhs) && is_i64_imm(in.rhs)) {
      *x_id = in.lhs;
      return true;
    }
    if (is_i64_imm(in.lhs) && is_i64_in(in.rhs)) {
      *x_id = in.rhs;
      return true;
    }
    return false;
  };
  const uint32_t root = static_cast<uint32_t>(prog.code.size() - 1);
  const auto& ri = prog.code[root];
  if (ri.type != VT::kInt64 || LambScalar::Predicate(ri)) return false;
  uint32_t x_id = 0;
  if (!is_mul(root, &x_id)) {
    if (ri.kind != Kind::kBinary || (ri.op != BinaryOperation::kAdd &&
                                     ri.op != BinaryOperation::kSubtract)) {
      return false;
    }
    uint32_t term_id = 0;
    if (is_i64_imm(ri.rhs)) {
      term_id = ri.lhs;
    } else if (ri.op == BinaryOperation::kAdd && is_i64_imm(ri.lhs)) {
      term_id = ri.rhs;
    } else {
      return false;
    }
    if (is_i64_in(term_id)) {
      x_id = term_id;
    } else if (!is_mul(term_id, &x_id)) {
      return false;
    }
  }
  *x_slot_out = prog.code[x_id].lhs;
  return true;
}

bool TryBorrowFlatSignedI64(const TileColumnView& col, size_t phys_n,
                            const int64_t** vals_out,
                            const uint64_t** nulls_out,
                            bool* all_null_out) noexcept {
  if (col.is_heterogeneous || col.is_json || col.is_bool || col.IsUnsigned()) {
    return false;
  }
  if (col.logical_type == VT::kNull ||
      col.phys_type.kind == PhysTypeKind::kNull || col.IsAllNull()) {
    *vals_out = nullptr;
    *nulls_out = nullptr;
    *all_null_out = true;
    return true;
  }
  if (col.logical_type != VT::kInt64 || col.encoding != TileEncoding::kFlat ||
      col.phys_type.kind != PhysTypeKind::kI64 || col.phys_rows != phys_n) {
    return false;
  }
  const int64_t* vals = col.As<int64_t>();
  if (vals == nullptr) return false;
  const bool has_nulls = col.HasNulls();
  if (has_nulls && col.null_bm == nullptr) return false;
  *vals_out = vals;
  *nulls_out = has_nulls ? col.null_bm : nullptr;
  *all_null_out = false;
  return true;
}

void SumFlatSignedI64(const int64_t* vals, const uint64_t* nulls,
                      const uint32_t* sel, size_t n, bool fits_i64_sum,
                      platform::Int128* sum_out, uint64_t* count_out) noexcept {
  if (fits_i64_sum) {
    int64_t s = 0;
    uint64_t cnt = 0;
    if (nulls == nullptr) {
      if (sel == nullptr) {
        for (size_t i = 0; i < n; ++i) s += vals[i];
      } else {
        for (size_t i = 0; i < n; ++i) s += vals[sel[i]];
      }
      cnt = static_cast<uint64_t>(n);
    } else {
      for (size_t i = 0; i < n; ++i) {
        const size_t pr = sel != nullptr ? sel[i] : i;
        if (((nulls[pr >> 6U] >> (pr & 63U)) & 1ULL) == 0ULL) {
          s += vals[pr];
          ++cnt;
        }
      }
    }
    *sum_out = static_cast<platform::Int128>(s);
    *count_out = cnt;
    return;
  }
  platform::Int128 s = 0;
  uint64_t cnt = 0;
  if (nulls == nullptr) {
    if (sel == nullptr) {
      for (size_t i = 0; i < n; ++i) s += vals[i];
    } else {
      for (size_t i = 0; i < n; ++i) s += vals[sel[i]];
    }
    cnt = static_cast<uint64_t>(n);
  } else {
    for (size_t i = 0; i < n; ++i) {
      const size_t pr = sel != nullptr ? sel[i] : i;
      if (((nulls[pr >> 6U] >> (pr & 63U)) & 1ULL) == 0ULL) {
        s += vals[pr];
        ++cnt;
      }
    }
  }
  *sum_out = s;
  *count_out = cnt;
}

}  // namespace

struct OocGroupAggSink::AffineGuardCache {
  struct Entry {
    bool valid{false};
    int64_t lo{0};
    int64_t hi{0};
    AffineAggFactor factor{};
  };
  std::vector<Entry> entries;
};

struct OocGroupAggSink::ChildStages {
  struct AffineAggPlan {
    LambScalar spec_prog;
    uint32_t x_input_slot{0};
    size_t x_col{0};
    std::optional<AffineAggFactor> proven_factor;
  };
  struct CondAggPlan {
    ConditionalAggMask mask{};
    Child pred_bound;
    StageProgram pred_stage_program;
    mutable LambSelectionKernel pred_kernel;
    bool value_is_imm{false};
    int64_t value_imm{0};
    size_t value_col{0};
  };
  bool fused{};
  bool has_numeric{};
  bool want_jit{};
  bool has_affine{};
  bool has_cond{};
  std::vector<Child> unique;
  std::optional<Child> dag;
  StageProgram stage_program;
  std::vector<size_t> keys;
  std::vector<size_t> outputs;
  std::vector<std::optional<AffineAggPlan>> affine_plans;
  std::vector<std::unique_ptr<CondAggPlan>> cond_plans;
  std::vector<LambScalar::DecimalInput> declared_decimals;
  std::vector<std::pair<size_t, size_t>> declared_decimal_ranges;
  struct GuardedGroupKeyEntry {
    Child bound;
    StageProgram stage_program;
    mutable std::atomic<size_t> rows_seen{0};
    mutable std::once_flag init_guarded;
    mutable std::atomic<bool> guarded_ready{false};
    mutable std::optional<GuardedStageKernel> guarded;
  };
  mutable std::atomic<size_t> rows_seen{0};
  mutable R4bSlot<JitInt64Kernels> kernel_slot;
  mutable std::once_flag init_guarded;
  mutable std::atomic<bool> guarded_ready{false};
  mutable std::optional<MultiFrameGuardedKernel> guarded_kernel;
  mutable std::once_flag init_decimal;
  mutable std::unique_ptr<LambDecimalKernelCache> decimal_kernels;
  mutable std::vector<std::unique_ptr<GuardedGroupKeyEntry>> group_keys;

  template <typename Fn>
  auto WithProgramsAndFrames(std::span<const LambScalar::DecimalInput> decimals,
                             std::span<const std::pair<size_t, size_t>> ranges,
                             Fn&& fn) const {
    std::vector<const LambScalar*> programs;
    if (dag)
      programs.push_back(&dag->stage.program);
    else
      for (const auto& child : unique) programs.push_back(&child.stage.program);
    std::vector<std::span<const LambScalar::DecimalInput>> frames;
    if (!decimals.empty() && !ranges.empty()) {
      frames.reserve(ranges.size());
      for (const auto& [begin, len] : ranges)
        frames.emplace_back(decimals.data() + begin, len);
    }
    return fn(programs, frames);
  }

  const JitInt64Kernels* EnsureKernel(const TileView& input, size_t rows,
                                      size_t threshold,
                                      JitCompileSink sink) const {
    if (!want_jit || !JitInt64Kernels::Available()) return nullptr;
    const bool reached = R4bGate::ObserveRows(rows_seen, rows, threshold);
    if (declared_decimals.empty() && TileHasZoneMaps(input) &&
        threshold != SIZE_MAX) {
      std::vector<const Child*> frames_vec;
      if (dag)
        frames_vec.push_back(&*dag);
      else
        for (const auto& child : unique) frames_vec.push_back(&child);
      if (!frames_vec.empty()) {
        std::vector<std::span<const size_t>> f_ins;
        std::vector<std::span<const int64_t>> f_lits;
        f_ins.reserve(frames_vec.size());
        f_lits.reserve(frames_vec.size());
        for (const auto* f : frames_vec) {
          f_ins.push_back(f->stage.inputs);
          f_lits.push_back(f->literals.words);
        }
        if (reached) {
          std::call_once(init_guarded, [&] {
            const size_t nf = frames_vec.size();
            std::vector<std::vector<ZoneMap>> zms(nf);
            std::vector<std::vector<Guard<const ZoneMap*>>> g_zms(nf);
            std::vector<GuardedStageKernel::FrameGuardSpec> specs(nf);
            std::vector<StageInputGuards> fg(nf);
            bool any_unlocked = false;
            for (size_t fi = 0; fi < nf; ++fi) {
              bool unlocked = false;
              (void)CollectFrameInputGuards(
                  input, *frames_vec[fi], /*is_selection=*/false, &zms[fi],
                  &g_zms[fi], &specs[fi], &fg[fi], &unlocked);
              any_unlocked |= unlocked;
            }
            if (!any_unlocked) return;
            auto gk = WithProgramsAndFrames(
                declared_decimals, declared_decimal_ranges,
                [&](const auto& programs, const auto& frames) {
                  return JitInt64Kernels::CompileStage(programs, nullptr, {},
                                                       frames, &stage_program,
                                                       nullptr, fg);
                });
            if (gk) {
              sink.RecordIfFresh(gk);
              guarded_kernel.emplace(
                  MultiFrameGuardedKernel{std::move(specs), std::move(*gk)});
              guarded_ready.store(true, std::memory_order_release);
            }
          });
        }
        if (guarded_ready.load(std::memory_order_acquire) && guarded_kernel &&
            BatchSatisfiesFrameGuards(input, f_ins, f_lits,
                                      guarded_kernel->frames)) {
          return &guarded_kernel->kernel;
        }
      }
    }
    return R4bGate::ResolveWithDecision(
        reached, kernel_slot, rows, threshold,
        [&] {
          return WithProgramsAndFrames(
              declared_decimals, declared_decimal_ranges,
              [&](const auto& programs, const auto& frames) {
                return JitInt64Kernels::LookupStage(programs, nullptr, {},
                                                    frames, &stage_program);
              });
        },
        [&] {
          return WithProgramsAndFrames(
              declared_decimals, declared_decimal_ranges,
              [&](const auto& programs, const auto& frames) {
                return JitInt64Kernels::CompileStage(programs, nullptr, {},
                                                     frames, &stage_program);
              });
        },
        sink);
  }
};

const OocGroupAggSink::Child* OocGroupAggSink::ChildStage(size_t i) const {
  if (!child_stages_ || child_stages_->outputs[i] == SIZE_MAX) return nullptr;
  return &child_stages_->unique[child_stages_->outputs[i]];
}

namespace {
std::shared_ptr<const StateBindings> ExtendStateBindings(
    const std::shared_ptr<const StateBindings>& base,
    const std::vector<const AggregateExpression*>& aggregates,
    const Schema& input_schema, const std::vector<size_t>* child_stage_outputs,
    std::span<const ValueType> child_stage_types) {
  if (!base || aggregates.size() <= 1 ||
      base->states.size() != aggregates.size() ||
      base->exact_input.size() != aggregates.size()) {
    return base;
  }
  const size_t n = aggregates.size();
  struct ExprCandidate {
    LambProjectionStage::Item stage;
    LambLiteralFrame literals;
    ValueType type{ValueType::kNull};
    size_t state_id{0};
    AggregationType group_kind{AggregationType::kCount};
  };
  auto share_kind = [](AggregationType t) -> std::optional<AggregationType> {
    if (t == AT::kSum || t == AT::kAvg) return AT::kSum;
    if (t == AT::kMin || t == AT::kMax) return t;
    return std::nullopt;
  };
  auto is_count_star_fn = [](const AggregateExpression* agg) {
    return agg != nullptr && LambAggregateTraits::Simple(*agg) &&
           LambAggregateTraits::CountStar(*agg);
  };
  auto is_non_null_count_fn = [&](const AggregateExpression* agg) {
    if (agg == nullptr || !LambAggregateTraits::Simple(*agg) ||
        agg->GetType() != AT::kCount) {
      return false;
    }
    if (LambAggregateTraits::CountStar(*agg)) return true;
    const auto slot = ResolveColumnSlot(agg->Child(), input_schema);
    return slot.has_value() && *slot < input_schema.ColumnCount() &&
           input_schema.GetColumn(*slot).IsNotNull();
  };

  std::vector<size_t> new_states(n, SIZE_MAX);
  std::vector<size_t> new_updates;
  new_updates.reserve(base->updates.size());
  std::vector<bool> new_exact = base->exact_input;
  std::unordered_map<size_t, size_t> base_state_to_new;
  base_state_to_new.reserve(base->updates.size());
  std::optional<size_t> non_null_count_state;
  std::map<std::pair<size_t, AggregationType>, size_t> stage_expr_states;
  std::map<std::pair<size_t, AggregationType>, size_t> partial_col_states;
  std::vector<ExprCandidate> inline_expr_states;
  bool changed = false;

  for (size_t a = 0; a < n; ++a) {
    const AggregateExpression* agg = aggregates[a];
    const size_t base_state = base->states[a];
    size_t target = SIZE_MAX;
    bool mark_exact = false;
    bool promote_count_star = false;
    bool promote_partial_combine = false;

    if (const auto it = base_state_to_new.find(base_state);
        it != base_state_to_new.end()) {
      target = it->second;
    }

    const bool non_null_cnt = is_non_null_count_fn(agg);
    const bool count_star = is_count_star_fn(agg);
    if (non_null_cnt) {
      if (non_null_count_state.has_value()) {
        if (target == SIZE_MAX) {
          target = *non_null_count_state;
          changed = true;
        }
        promote_count_star = count_star;
      } else if (target != SIZE_MAX) {
        non_null_count_state = target;
      }
    }

    std::optional<std::pair<size_t, AggregationType>> partial_col_key;
    if (agg != nullptr && LambAggregateTraits::IsPartialSumAvgInput(*agg)) {
      if (const auto slot = ResolveColumnSlot(agg->Child(), input_schema)) {
        partial_col_key = std::pair{*slot, agg->GetType()};
        if (const auto it = partial_col_states.find(*partial_col_key);
            it != partial_col_states.end()) {
          if (target == SIZE_MAX) {
            target = it->second;
            changed = true;
          }
          promote_partial_combine =
              agg->GetPartialMode() == PartialAggMode::kCombine;
        }
      }
    }

    std::optional<std::pair<size_t, AggregationType>> stage_key;
    std::optional<ExprCandidate> inline_cand;
    if (agg != nullptr && LambAggregateTraits::SimpleRawInput(*agg) &&
        agg->Child() != nullptr && !ContainsVolatileCall(agg->Child())) {
      if (const auto sk = share_kind(agg->GetType())) {
        const bool is_sum_avg = (*sk == AT::kSum);
        auto type_ok = [&](ValueType vt) {
          if (is_sum_avg) return vt == VT::kInt64 || vt == VT::kDouble;
          return vt == VT::kInt64 || vt == VT::kDouble || vt == VT::kDate ||
                 vt == VT::kTime;
        };
        const size_t stage_idx =
            (child_stage_outputs && a < child_stage_outputs->size())
                ? (*child_stage_outputs)[a]
                : SIZE_MAX;
        if (stage_idx != SIZE_MAX && stage_idx < child_stage_types.size() &&
            type_ok(child_stage_types[stage_idx])) {
          stage_key = std::pair{stage_idx, *sk};
          if (const auto it = stage_expr_states.find(*stage_key);
              it != stage_expr_states.end()) {
            if (target == SIZE_MAX) {
              target = it->second;
              changed = true;
            }
            mark_exact = is_sum_avg;
          }
        } else if (stage_idx == SIZE_MAX &&
                   !ResolveColumnSlot(agg->Child(), input_schema).has_value()) {
          LambLiteralFrame literals;
          if (auto matched = LambProjectionStage::Match(
                  a, agg->Child(), input_schema, &literals);
              matched.has_value() && !matched->program.code.empty()) {
            const ValueType vt = matched->program.code.back().type;
            if (type_ok(vt)) {
              const auto it = std::ranges::find_if(
                  inline_expr_states, [&](const ExprCandidate& c) {
                    return c.group_kind == *sk && c.type == vt &&
                           c.stage.SameDefinition(*matched) &&
                           c.literals == literals;
                  });
              if (it != inline_expr_states.end()) {
                if (target == SIZE_MAX) {
                  target = it->state_id;
                  changed = true;
                }
                mark_exact = is_sum_avg;
              } else {
                inline_cand = ExprCandidate{
                    .stage = std::move(*matched),
                    .literals = std::move(literals),
                    .type = vt,
                    .state_id = SIZE_MAX,
                    .group_kind = *sk,
                };
              }
            }
          }
        }
      }
    }

    if (target == SIZE_MAX) {
      target = new_updates.size();
      new_updates.push_back(a);
    } else if (promote_count_star &&
               !is_count_star_fn(aggregates[new_updates[target]])) {
      new_updates[target] = a;
      changed = true;
    } else if (promote_partial_combine &&
               aggregates[new_updates[target]] != nullptr &&
               aggregates[new_updates[target]]->GetPartialMode() !=
                   PartialAggMode::kCombine) {
      new_updates[target] = a;
      changed = true;
    }
    if (mark_exact) {
      new_exact[new_updates[target]] = true;
    }
    new_states[a] = target;
    base_state_to_new.try_emplace(base_state, target);
    if (non_null_cnt && !non_null_count_state.has_value()) {
      non_null_count_state = target;
    }
    if (partial_col_key.has_value()) {
      partial_col_states.try_emplace(*partial_col_key, target);
    }
    if (stage_key.has_value()) {
      stage_expr_states.try_emplace(*stage_key, target);
    }
    if (inline_cand.has_value()) {
      inline_cand->state_id = target;
      inline_expr_states.push_back(std::move(*inline_cand));
    }
  }

  if (!changed) {
    return base;
  }
  auto merged = std::make_shared<StateBindings>();
  merged->use = base->use;
  merged->states = std::move(new_states);
  merged->updates = std::move(new_updates);
  merged->exact_input = std::move(new_exact);
  merged->Seal();
  return merged;
}
}  // namespace

void OocGroupAggSink::BindReduction(
    HighRows rows, HighMultiplicity multiplicity,
    std::shared_ptr<const StateBindings> bindings,
    std::span<const LambProjectionStage::Item> children,
    std::span<const size_t> input_slots,
    std::span<const LambProjectionStage::Item> keys) {
  row_operand_ = rows;
  weight_operand_ = multiplicity;
  compact_layout_ = std::move(bindings);
  child_stages_.reset();
  affine_guard_cache_.reset();
  if (!children.empty() && StageEvalEnabled()) {
    auto stages = std::make_shared<ChildStages>();
    stages->outputs.resize(aggregates_.size(), SIZE_MAX);
    stages->keys.resize(aggregates_.size(), SIZE_MAX);
    // Rebind after pruning and check the retained logical column ordinals.
    auto rebind = [&](const LambProjectionStage::Item& item,
                      const Expression& expr) -> std::optional<Child> {
      LambLiteralFrame literals;
      auto bound = LambProjectionStage::Match(item.output, expr, input_schema_,
                                              &literals);
      if (!bound || bound->program != item.program ||
          bound->guard != item.guard ||
          !std::ranges::equal(
              bound->inputs, item.inputs, [&](size_t slot, size_t logical) {
                return input_slots.empty() ? slot == logical
                                           : slot < input_slots.size() &&
                                                 input_slots[slot] == logical;
              }))
        return {};
      return Child{std::move(*bound), std::move(literals), {}};
    };
    std::vector<Child> groups;
    for (const auto& key : keys)
      if (key.output < group_keys_.size())
        if (auto bound = rebind(key, group_keys_[key.output]))
          groups.push_back(std::move(*bound));
    size_t count = 0, shared = 0;
    for (const auto& item : children) {
      const size_t i = item.output;
      if (i >= aggregates_.size() || stages->outputs[i] != SIZE_MAX ||
          stages->keys[i] != SIZE_MAX || !aggregates_[i] ||
          !LambAggregateTraits::SimpleRawInput(*aggregates_[i]))
        continue;
      auto bound = rebind(item, aggregates_[i]->Child());
      if (!bound) continue;
      auto matches = [&](const Child& c) {
        return c.stage.SameDefinition(bound->stage) &&
               c.literals == bound->literals;
      };
      if (auto key = std::ranges::find_if(groups, matches);
          key != groups.end()) {
        stages->keys[i] = key->stage.output;
        ++shared;
        continue;
      }
      // One numeric result may feed several transitions. Output ordinals
      // differ, but physical inputs and execution-local literal bits must
      // match.
      const auto same = std::ranges::find_if(stages->unique, matches);
      stages->outputs[i] = static_cast<size_t>(same - stages->unique.begin());
      if (same == stages->unique.end())
        stages->unique.push_back(std::move(*bound));
      ++count;
    }
    if (count || shared) {
      stages->fused = count > 1;
      if (stages->unique.size() > 1) {
        std::vector<const Child*> roots;
        for (const auto& child : stages->unique) roots.push_back(&child);
        stages->dag = LambProjectionStage::Merge(roots);
      }
      if (stages->dag) {
        stages->has_numeric = HasNumericStageInput(stages->dag->stage.program);
      } else {
        stages->has_numeric =
            std::ranges::any_of(stages->unique, [](const Child& child) {
              return HasNumericStageInput(child.stage.program);
            });
      }
      if (count) {
        std::vector<const LambScalar*> programs;
        std::vector<size_t> in_cols;
        std::vector<LambScalar::DecimalInput> decimals;
        std::vector<std::pair<size_t, size_t>> ranges;
        bool packed = false;
        const bool want_jit =
            !platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT");
        auto add_frame = [&](const LambProjectionStage::Item& item) {
          programs.push_back(&item.program);
          for (const size_t c : item.inputs)
            if (std::ranges::find(in_cols, c) == in_cols.end())
              in_cols.push_back(c);
          if (want_jit && stages->has_numeric) {
            const size_t begin = decimals.size();
            packed |=
                AppendDeclaredStageDecimals(input_schema_, item, decimals);
            ranges.emplace_back(begin, decimals.size() - begin);
          }
        };
        if (stages->dag)
          add_frame(stages->dag->stage);
        else
          for (const auto& child : stages->unique) add_frame(child.stage);
        stages->stage_program = StageProgram::Build(nullptr, programs, in_cols);
        PlanStageRegions(stages->stage_program, programs);
        // Compile lazily on first actual execution so fused SUM(DOUBLE) does
        // not also compile an unused StageProgram kernel (and 0-row inputs
        // compile neither).
        stages->want_jit = want_jit;
        if (want_jit && packed) {
          stages->declared_decimals = std::move(decimals);
          stages->declared_decimal_ranges = std::move(ranges);
        }
        if (group_keys_.empty()) {
          for (size_t i = 0; i < aggregates_.size(); ++i) {
            if (stages->outputs[i] == SIZE_MAX || aggregates_[i] == nullptr) {
              continue;
            }
            const AggregateExpression& agg = *aggregates_[i];
            const AT at = agg.GetType();
            const bool is_sum_avg = (at == AT::kSum || at == AT::kAvg);
            if ((!is_sum_avg && at != AT::kCount && at != AT::kCountIf) ||
                !LambAggregateTraits::SimpleRawInput(agg) ||
                agg.Child() == nullptr || ContainsVolatileCall(agg.Child())) {
              continue;
            }
            const Child& child = stages->unique[stages->outputs[i]];
            auto spec = MaterializeInt64FrameSlots(child.stage.program,
                                                   child.literals.words);
            if (!spec.has_value()) continue;
            if (is_sum_avg) {
              uint32_t x_slot = 0;
              if (LooksAffineInt64(*spec, &x_slot) &&
                  x_slot < child.stage.inputs.size()) {
                const size_t x_col = child.stage.inputs[x_slot];
                if (x_col < input_schema_.ColumnCount()) {
                  const Column& col_meta = input_schema_.GetColumn(x_col);
                  if (col_meta.Type() == VT::kInt64 && !col_meta.IsUnsigned() &&
                      !col_meta.IsBool()) {
                    ChildStages::AffineAggPlan plan;
                    plan.x_input_slot = x_slot;
                    plan.x_col = x_col;
                    if (auto pf = TryFactorAffineSum(*spec);
                        pf.has_value() &&
                        pf->proof_strength == FactStrength::kProven &&
                        pf->x_input_slot == x_slot) {
                      plan.proven_factor = *pf;
                    }
                    plan.spec_prog = std::move(*spec);
                    if (stages->affine_plans.empty()) {
                      stages->affine_plans.resize(aggregates_.size());
                    }
                    stages->affine_plans[i] = std::move(plan);
                    stages->has_affine = true;
                  }
                }
                continue;
              }
            }
            const ConditionalAggKind ckind =
                is_sum_avg ? ConditionalAggKind::kSum
                           : (at == AT::kCount ? ConditionalAggKind::kCount
                                               : ConditionalAggKind::kCountIf);
            auto mask = TryExtractConditionalAggMask(*spec, ckind);
            if (!mask.has_value() && is_sum_avg && !spec->code.empty() &&
                spec->outputs.empty()) {
              // expression/rewrite.cpp folds `CASE WHEN p THEN 1 ELSE 0 END`
              // (and `0 ELSE 1`) into a total, never-NULL {0, 1} unary
              // predicate (IS [NOT] TRUE/FALSE/NULL) before ImportHigh.
              const auto& root = spec->code.back();
              const bool is_null_test =
                  root.unary == UnaryOperation::kIsNull ||
                  root.unary == UnaryOperation::kIsNotNull;
              const bool is_bool_test =
                  (root.unary == UnaryOperation::kIsTrue ||
                   root.unary == UnaryOperation::kIsNotTrue ||
                   root.unary == UnaryOperation::kIsFalse ||
                   root.unary == UnaryOperation::kIsNotFalse) &&
                  root.lhs < spec->code.size() &&
                  LambScalar::Predicate(spec->code[root.lhs]);
              if (root.kind == LambScalar::Kind::kUnary &&
                  root.type == VT::kInt64 && (is_null_test || is_bool_test)) {
                if (auto pm = TryExtractConditionalAggMask(
                        *spec, ConditionalAggKind::kCountIf)) {
                  pm->empty_is_zero = false;
                  if (root.unary == UnaryOperation::kIsTrue &&
                      spec->code[root.lhs].kind != LambScalar::Kind::kInput) {
                    pm->pred_id = root.lhs;
                  }
                  mask = *pm;
                }
              }
            }
            if (!mask.has_value() ||
                mask->pred_id >= child.stage.program.code.size() ||
                child.stage.program.MaskOf(mask->pred_id) !=
                    LambScalar::kRootMask) {
              continue;
            }
            // Refuse to truncate past any trailing kDerivedFrame descriptor
            // that the predicate may rely on (e.g. kDivMagicI64 / kInSetDesc).
            bool trailing_derived = false;
            for (size_t k = static_cast<size_t>(mask->pred_id) + 1;
                 k < child.stage.program.code.size(); ++k) {
              if (child.stage.program.code[k].kind ==
                  LambScalar::Kind::kDerivedFrame) {
                trailing_derived = true;
                break;
              }
            }
            if (trailing_derived) continue;
            bool value_is_imm = false;
            int64_t value_imm = 0;
            size_t value_col = 0;
            if (mask->has_value_expr) {
              if (mask->value_id >= spec->code.size()) continue;
              const auto& vi = spec->code[mask->value_id];
              if (vi.type != VT::kInt64 || LambScalar::Predicate(vi)) continue;
              if (vi.kind == LambScalar::Kind::kInput) {
                if (vi.lhs >= child.stage.inputs.size()) continue;
                value_col = child.stage.inputs[vi.lhs];
                if (value_col >= input_schema_.ColumnCount()) continue;
                const Column& cm = input_schema_.GetColumn(value_col);
                if (cm.Type() != VT::kInt64 || cm.IsUnsigned() || cm.IsBool()) {
                  continue;
                }
              } else if (vi.kind == LambScalar::Kind::kImm) {
                if (vi.lhs >= spec->imm_words.size()) continue;
                value_is_imm = true;
                value_imm = spec->imm_words[vi.lhs];
              } else {
                continue;
              }
            } else if (!mask->is_count_one) {
              continue;
            }
            // Slice the original kFrameSlot-parameterized program so
            // SelectStageRows continues to share cached JIT selection kernels.
            Child pred_bound;
            pred_bound.stage = child.stage;
            pred_bound.stage.program.code.resize(
                static_cast<size_t>(mask->pred_id) + 1);
            if (!pred_bound.stage.program.masks.empty()) {
              pred_bound.stage.program.masks.resize(
                  static_cast<size_t>(mask->pred_id) + 1);
            }
            pred_bound.stage.program.outputs.clear();
            if (!pred_bound.stage.program.Valid() ||
                !pred_bound.stage.program.IsPredicate()) {
              continue;
            }
            pred_bound.literals = child.literals;
            std::vector<size_t> pred_cols;
            pred_cols.reserve(pred_bound.stage.inputs.size());
            for (const size_t c : pred_bound.stage.inputs) {
              if (std::ranges::find(pred_cols, c) == pred_cols.end()) {
                pred_cols.push_back(c);
              }
            }
            auto cplan = std::make_unique<ChildStages::CondAggPlan>();
            cplan->mask = *mask;
            cplan->pred_bound = std::move(pred_bound);
            cplan->pred_stage_program = StageProgram::Build(
                &cplan->pred_bound.stage.program, {}, pred_cols);
            cplan->value_is_imm = value_is_imm;
            cplan->value_imm = value_imm;
            cplan->value_col = value_col;
            if (stages->cond_plans.empty()) {
              stages->cond_plans.resize(aggregates_.size());
            }
            stages->cond_plans[i] = std::move(cplan);
            stages->has_cond = true;
          }
        }
      }
      child_stages_ = std::move(stages);
    }
  }
  std::vector<ValueType> stage_types;
  if (child_stages_) {
    stage_types.reserve(child_stages_->unique.size());
    for (const auto& child : child_stages_->unique) {
      stage_types.push_back(child.stage.program.code.empty()
                                ? VT::kNull
                                : child.stage.program.code.back().type);
    }
  }
  compact_layout_ = ExtendStateBindings(
      compact_layout_, aggregates_, input_schema_,
      child_stages_ ? &child_stages_->outputs : nullptr, stage_types);
}

// Worker-resident scratch for fused aggregate child stages. Per-chunk state
// (arena, borrowed descriptors, ready flag) is cleared at the end of every
// Consume/TryConsumeWeighted call, while the grant-accounted value/null/
// descriptor buffers stay allocated across chunks until spill/reclaim,
// Combine, Finalize, re-Init, or destruction.
struct OocGroupAggSink::ChildBatch {
  QueryMemoryGrant::LocalBatchCache charge;
  std::weak_ptr<const QueryMemoryGrant::LifetimeAnchor> grant_token;
  std::optional<LambStageArena> arena;
  std::unique_ptr<int64_t[]> values_buf;
  std::unique_ptr<uint64_t[]> nulls_buf;
  size_t values_cap{0};
  size_t nulls_cap{0};
  std::vector<LambScalar::Input> views;
  std::vector<LambScalar::Output> outputs;
  std::vector<LambScalar::DecimalInput> out_decimals;
  size_t charged_bytes{0};
  bool prepared{}, attempted{}, ready{}, in_use{};

  [[nodiscard]] bool SameGrant(const QueryMemoryGrant& grant) const noexcept {
    const auto token = grant.LifetimeToken();
    return !grant_token.owner_before(token) && !token.owner_before(grant_token);
  }

  void ReleaseStorage() noexcept {
    arena.reset();
    values_buf.reset();
    nulls_buf.reset();
    values_cap = 0;
    nulls_cap = 0;
    std::vector<LambScalar::Input>().swap(views);
    std::vector<LambScalar::Output>().swap(outputs);
    std::vector<LambScalar::DecimalInput>().swap(out_decimals);
    charged_bytes = 0;
    charge.ReleaseAll();
    grant_token.reset();
    ready = false;
  }

  void Release() noexcept {
    if (in_use) return;
    ReleaseStorage();
    prepared = false;
    attempted = false;
  }

  void BeginChunk() noexcept {
    arena.reset();
    views.clear();
    outputs.clear();
    out_decimals.clear();
    prepared = false;
    attempted = false;
    ready = false;
    in_use = true;
  }

  void EndChunk(PipelineContext* ctx) noexcept {
    arena.reset();
    views.clear();
    outputs.clear();
    out_decimals.clear();
    prepared = false;
    attempted = false;
    ready = false;
    in_use = false;
    if (!ctx || ctx->grant.SpillRequested()) ReleaseStorage();
  }

  Status Prepare(PipelineContext* ctx, const TileView& input,
                 const Schema& schema, const ChildStages& stages,
                 size_t threshold) {
    prepared = true;
    attempted = false;
    ready = false;
    if (!ctx || ctx->grant.SpillRequested()) {
      ReleaseStorage();
      return Status::kSuccess;
    }
    const size_t n = input.Size(), width = stages.unique.size();
    if (!n || !width || n > kDefaultVectorSize || !TileHasLayout(input, schema))
      return Status::kSuccess;
    RETURN_IF_FAIL(CheckOocCancel(ctx));
    const size_t words = (n + 63) / 64;
    if (width > SIZE_MAX / n || width > SIZE_MAX / words)
      return Status::kSuccess;
    const size_t need_vals = width * n;
    const size_t need_nulls = width * words;
    const Child* dag = stages.dag ? &*stages.dag : nullptr;
    size_t slots = dag ? dag->stage.inputs.size() : 0;
    if (!dag) {
      for (const auto& child : stages.unique) {
        if (child.stage.inputs.size() > SIZE_MAX - slots)
          return Status::kSuccess;
        slots += child.stage.inputs.size();
      }
    }
    if (!SameGrant(ctx->grant)) {
      ReleaseStorage();
      charge = QueryMemoryGrant::LocalBatchCache(&ctx->grant, 0);
      grant_token = ctx->grant.LifetimeToken();
    }
    const size_t target_vals = std::max(values_cap, need_vals);
    const size_t target_nulls = std::max(nulls_cap, need_nulls);
    const size_t target_slots = std::max(views.capacity(), slots);
    const size_t target_outs = std::max(outputs.capacity(), width);
    constexpr size_t kValStride = sizeof(int64_t);
    if (target_vals > SIZE_MAX / kValStride) return Status::kSuccess;
    size_t target_bytes = target_vals * kValStride;
    if (target_nulls > (SIZE_MAX - target_bytes) / sizeof(uint64_t))
      return Status::kSuccess;
    target_bytes += target_nulls * sizeof(uint64_t);
    if (target_slots > (SIZE_MAX - target_bytes) / sizeof(LambScalar::Input))
      return Status::kSuccess;
    target_bytes += target_slots * sizeof(LambScalar::Input);
    if (target_outs > (SIZE_MAX - target_bytes) / sizeof(LambScalar::Output))
      return Status::kSuccess;
    target_bytes += target_outs * sizeof(LambScalar::Output);
    size_t delta = 0;
    if (target_bytes > charged_bytes) {
      delta = target_bytes - charged_bytes;
      if (!charge.Reserve(delta)) return Status::kSuccess;
    }
    constexpr size_t kInterpBytesPerDef =
        sizeof(Value) + sizeof(LambScalar::InstMeta) + 2 * sizeof(uint8_t) +
        sizeof(Status) + sizeof(uint8_t);
    QueryMemoryGrant::LocalBatchCache interp_charge;
    if (dag && !stages.want_jit) {
      const auto defs = dag->stage.program.code.size();
      if (defs > SIZE_MAX / kInterpBytesPerDef) {
        if (delta > 0) charge.Release(delta);
        return Status::kSuccess;
      }
      interp_charge = QueryMemoryGrant::LocalBatchCache(&ctx->grant, 0);
      if (!interp_charge.Reserve(defs * kInterpBytesPerDef)) {
        if (delta > 0) charge.Release(delta);
        return Status::kSuccess;
      }
    }
    return RunAllocSafeWithRollback(
        [&]() -> Status {
          if (need_vals > values_cap) {
            values_buf = std::make_unique_for_overwrite<int64_t[]>(need_vals);
            values_cap = need_vals;
          }
          if (need_nulls > nulls_cap) {
            nulls_buf = std::make_unique_for_overwrite<uint64_t[]>(need_nulls);
            nulls_cap = need_nulls;
          }
          views.clear();
          outputs.clear();
          out_decimals.clear();
          views.reserve(slots);
          outputs.reserve(width);
          charged_bytes += delta;
          delta = 0;
          std::vector<LambScalar::DecimalInput> decimals;
          std::vector<std::pair<size_t, size_t>> decimal_ranges;
          if (stages.has_numeric) {
            decimals.reserve(slots);
            decimal_ranges.reserve(dag ? 1 : width);
          }
          for (size_t i = 0; i < width; ++i) {
            // A multi-root DAG consumes one input and literal frame, but
            // retains one independent value/null pair per result.
            const Child* child = !dag     ? &stages.unique[i]
                                 : i == 0 ? dag
                                          : nullptr;
            const size_t begin = views.size();
            if (child) {
              if (!arena && child->stage.program.NeedsArena())
                arena.emplace(&ctx->grant);
              const size_t dec_begin = decimals.size();
              if (!BindStageInputs(input, child->stage, views,
                                   stages.has_numeric ? &decimals : nullptr))
                return Status::kSuccess;
              if (stages.has_numeric)
                decimal_ranges.emplace_back(dec_begin,
                                            decimals.size() - dec_begin);
            }
            outputs.push_back(
                {begin == views.size() ? nullptr : views.data() + begin,
                 child ? child->literals.data() : nullptr,
                 values_buf.get() + i * n, nulls_buf.get() + i * words});
          }
          const JitInt64Kernels* active_kernel = nullptr;
          bool has_dec64_out = false;
          if (stages.want_jit && JitInt64Kernels::Available() &&
              threshold != SIZE_MAX) {
            const JitCompileSink sink = ctx->JitSink();
            if (stages.has_numeric && !HasPackedDecimal(decimals)) {
              decimals.clear();
              decimal_ranges.clear();
            }
            if (stages.has_numeric && !decimals.empty()) {
              out_decimals.assign(width, LambScalar::DecimalInput{});
              for (size_t i = 0; i < width; ++i) {
                const Child& ch = dag ? *dag : stages.unique[i];
                const size_t ri = dag ? ch.stage.program.outputs[i]
                                      : ch.stage.program.code.size() - 1U;
                const auto [db, dl] = decimal_ranges[dag ? size_t{0} : i];
                const std::span<const LambScalar::DecimalInput> fdec(
                    decimals.data() + db, dl);
                if (const auto sc = JitInt64Kernels::InferDec64OutputScale(
                        ch.stage.program, ri, fdec, ch.literals.words)) {
                  out_decimals[i] = {DecimalLayout::kDec64, *sc};
                  has_dec64_out = true;
                }
              }
              if (!has_dec64_out) out_decimals.clear();
            }
            if (!has_dec64_out && decimals == stages.declared_decimals) {
              active_kernel = stages.EnsureKernel(input, n, threshold, sink);
            } else {
              std::vector<LambScalar::DecimalInput> cache_key = decimals;
              if (has_dec64_out) {
                cache_key.reserve(decimals.size() + 1U + out_decimals.size());
                cache_key.push_back(
                    LambScalar::DecimalInput{DecimalLayout::kNone, 0xFEU});
                cache_key.insert(cache_key.end(), out_decimals.begin(),
                                 out_decimals.end());
              }
              std::call_once(stages.init_decimal, [&] {
                stages.decimal_kernels =
                    std::make_unique<LambDecimalKernelCache>();
              });
              if (auto* slot = stages.decimal_kernels->FindOrClaim(cache_key)) {
                const std::span<const LambScalar::DecimalInput> odec =
                    out_decimals;
                active_kernel = R4bGate::Resolve(
                    stages.rows_seen, *slot, n, threshold,
                    [&] {
                      return stages.WithProgramsAndFrames(
                          decimals, decimal_ranges,
                          [&](const auto& programs, const auto& frames) {
                            return JitInt64Kernels::LookupStage(
                                programs, nullptr, {}, frames,
                                &stages.stage_program, nullptr, {}, odec);
                          });
                    },
                    [&] {
                      return stages.WithProgramsAndFrames(
                          decimals, decimal_ranges,
                          [&](const auto& programs, const auto& frames) {
                            return JitInt64Kernels::CompileStage(
                                programs, nullptr, {}, frames,
                                &stages.stage_program, nullptr, {}, odec);
                          });
                    },
                    sink);
              }
            }
          }
          size_t count = 0;
          if (active_kernel) {
            attempted = true;
            count = active_kernel->RunStage(
                outputs,
                input.HasSelection() ? input.Selection().data() : nullptr, n,
                nullptr, nullptr, nullptr, arena ? &*arena : nullptr);
          } else if (dag) {
            out_decimals.clear();
            if (stages.want_jit) {
              const auto defs = dag->stage.program.code.size();
              if (defs > SIZE_MAX / kInterpBytesPerDef) {
                arena.reset();
                return Status::kSuccess;
              }
              interp_charge = QueryMemoryGrant::LocalBatchCache(&ctx->grant, 0);
              if (!interp_charge.Reserve(defs * kInterpBytesPerDef)) {
                arena.reset();
                return Status::kSuccess;
              }
            }
            const auto status = InterpretNumericRoots(
                input, *dag, outputs, arena ? &*arena : nullptr);
            if (BatchExpression::MustAbort(status)) return status;
            if (status.ok()) count = n;
          }
          RETURN_IF_FAIL(CheckOocCancel(ctx));
          if (arena) RETURN_IF_FAIL(arena->GetStatus());
          if (count != n) {
            arena.reset();
            return Status::kSuccess;
          }
          // Ensure unused trailing bits in the last bitmap word stay zero.
          if (const size_t tail = n & 63U; tail != 0) {
            const uint64_t valid_mask = (uint64_t{1} << tail) - 1U;
            for (size_t i = 0; i < width; ++i)
              nulls_buf[i * words + words - 1] &= valid_mask;
          }
          ready = true;
          return Status::kSuccess;
        },
        [&]() { ReleaseStorage(); });
  }
};

StatusOr<AggregateInputView> OocGroupAggSink::EvaluateChild(
    PipelineContext* ctx, size_t i, const TileView& input, ChildBatch& batch,
    ColumnVector& scratch) {
  if (const auto* stage = ChildStage(i)) {
    if ((child_stages_->want_jit || child_stages_->dag) && !batch.prepared) {
      RETURN_IF_FAIL(batch.Prepare(ctx, input, input_schema_, *child_stages_,
                                   batch_threshold_));
      fused_child_batches_ += child_stages_->fused && batch.ready;
    }
    ++lamb_agg_batches_;
    // Preserve the existing per-child counters even for shared results.
    lamb_agg_jit_attempts_ += batch.attempted;
    if (batch.ready) {
      const size_t index = child_stages_->outputs[i], n = input.Size();
      const size_t words = (n + 63) / 64;
      AggregateInputView view{stage->stage.program.code.back().type,
                              n,
                              {batch.nulls_buf.get() + index * words, words}};
      const auto* data = batch.values_buf.get() + index * n;
      if (view.col_type == VT::kDouble)
        view.f64 = data;
      else if (view.col_type == VT::kNumeric) {
        if (index < batch.out_decimals.size() &&
            batch.out_decimals[index].layout == DecimalLayout::kDec64) {
          view.i64 = data;
          view.decimal_layout = DecimalLayout::kDec64;
          view.decimal_scale = batch.out_decimals[index].scale;
        } else {
          view.numeric_words = data;
        }
      } else if (IsIntLikeType(view.col_type))
        view.i64 = data;
      return view;
    }
    bool attempted = false;
    ASSIGN_OR_RETURN(ColumnVector, result,
                     stage->Evaluate(input, input_schema_, &attempted));
    scratch = std::move(result);
  } else {
    ASSIGN_OR_RETURN(
        ColumnVector, result,
        agg_child_programs_[i]->Evaluate(
            input, input_schema_, batch_threshold_, batch_early_threshold_,
            child_jit_batches_, ctx ? ctx->JitSink() : JitCompileSink{}));
    scratch = std::move(result);
  }
  return AggregateInputView::Borrow(scratch);
}

// Direct Pipeline IR clients have no HighProgram. Bind their physical
// operands with the same state allocator used for logical columns.
void OocGroupAggSink::BuildLayout() {
  auto plan = std::make_shared<StateBindings>();
  for (size_t a = 0; a < aggregates_.size(); ++a)
    plan->Define(aggregates_[a], input_schema_,
                 agg_direct_slots_[a].child_slot);
  plan->Seal();
  std::vector<ValueType> stage_types;
  if (child_stages_) {
    stage_types.reserve(child_stages_->unique.size());
    for (const auto& child : child_stages_->unique) {
      stage_types.push_back(child.stage.program.code.empty()
                                ? VT::kNull
                                : child.stage.program.code.back().type);
    }
  }
  compact_layout_ = ExtendStateBindings(
      plan, aggregates_, input_schema_,
      child_stages_ ? &child_stages_->outputs : nullptr, stage_types);
}

struct OocGroupAggSink::FusedMapPlan {
  std::once_flag init_once;
  bool eligible{false};
  bool has_exprs{false};
  bool has_numeric{false};
  std::atomic<bool> star_seen{false};
  std::optional<Child> merged_dag;
  std::vector<Child> exprs;
  std::vector<size_t> key_root;  // SIZE_MAX if direct
  std::vector<size_t> agg_root;  // indexed by state slot s, SIZE_MAX if direct
  std::mutex mu;
  std::vector<JitInt64Kernels::StageGroupKeyBinding> cached_keys;
  std::vector<StageAggBinding> cached_aggs;
  std::vector<std::vector<LambScalar::DecimalInput>> cached_decimals;
  std::vector<JitInt64Kernels::StarProbeStepSpec> cached_star_steps;
  std::vector<uint8_t> cached_expr_col_sources;
  std::vector<uint8_t> cached_direct_agg_sources;
  std::shared_ptr<JitInt64Kernels> kernel;
  bool attempted{false};
  bool lookup_done{false};
  std::shared_ptr<const MultiFrameGuardedKernel> guarded_kernel;
  bool guarded_attempted{false};
};

struct OocGroupAggSink::GuardedReduceCache {
  struct Entry {
    std::vector<StageAggBinding> bindings;
    std::optional<LambProjectionStage::Item> filter_stage;
    std::vector<int64_t> filter_literals;
    std::optional<MultiFrameGuardedKernel> guarded;
  };
  std::mutex mu;
  std::array<std::shared_ptr<const Entry>, 2> entries;
  std::array<bool, 2> attempted{};
};

struct OocGroupAggSink::CompactState {
  static constexpr uint32_t kEmptyBucket = std::numeric_limits<uint32_t>::max();
  static constexpr uint64_t kMinDenseSpan = 256;
  static constexpr uint64_t kMaxDenseSpan = 16384;
  static constexpr uint64_t kMaxDenseSpan2 = 65536;
  static_assert(PipelineGroupTable::FitsGroupIds(kMaxDenseSpan, 1));  // NULL
  static_assert(PipelineGroupTable::FitsGroupIds(kMaxDenseSpan2, 1));
  static constexpr size_t kDenseSlotBytes = sizeof(uint32_t);
  struct BucketEntry {
    uint32_t gid{kEmptyBucket};
    uint16_t salt{0};
    uint16_t pad{0};
  };
  static_assert(sizeof(BucketEntry) == 8);
  static constexpr size_t kBucketEntryBytes = sizeof(BucketEntry);
  static constexpr uint32_t kMissSplitBackoffTiles = 16;
  static constexpr size_t kMissSplitMinProbeRows = 64;
  static constexpr uint32_t kPreAggBypassSampleInterval = 16;
  static constexpr size_t kPreAggBypassMinProbeRows = 64;
  static constexpr size_t kSkewHotKeyMaxGroups = 64;
  static constexpr uint16_t kSkewHotKeyMinCount = 4;
  static constexpr uint8_t kKindMask = 0x0FU;
  static constexpr uint8_t kKindEmpty = 0U;
  static constexpr uint8_t kKindInt64 = 1U;
  static constexpr uint8_t kKindDate = 2U;
  static constexpr uint8_t kKindDouble = 3U;
  static constexpr uint8_t kKindNan = 4U;
  static constexpr uint8_t kKindExact = 5U;
  static constexpr uint8_t kKindTime = 6U;
  static constexpr uint8_t kKindDec64 = 7U;
  static constexpr uint8_t kKindDec128 = 8U;
  static constexpr uint8_t kKindUInt64 = 9U;
  static constexpr uint8_t kKindWideNumeric = 10U;
  static constexpr uint8_t kKindVarChar = 11U;
  static constexpr uint8_t kKindTimestamp = 12U;
  static constexpr uint8_t kKindDatetime = 13U;

  [[nodiscard]] static constexpr uint8_t IntExtremeKind(ValueType t) noexcept {
    if (t == VT::kDate) return kKindDate;
    if (t == VT::kTime) return kKindTime;
    return kKindInt64;
  }
  [[nodiscard]] static constexpr bool IsIntLikeKind(uint8_t kind) noexcept {
    return kind == kKindInt64 || kind == kKindDate || kind == kKindTime;
  }
  [[nodiscard]] static constexpr bool IsNumericKind(uint8_t kind) noexcept {
    return kind == kKindDec64 || kind == kKindDec128 ||
           kind == kKindWideNumeric;
  }
  // Pointers in state records borrow stable addresses until reset.
  std::deque<ExactF64Sum> sums;
  std::deque<relational_detail::WideNumericSum> wide_numerics;

  [[nodiscard]] static bool CompactAdmissibleChildType(AggregationType at,
                                                       VT ct) noexcept {
    if (at == AT::kAnyValue) {
      return ct == VT::kNull || ct == VT::kInt64 || ct == VT::kDouble ||
             ct == VT::kNumeric || ct == VT::kDate || ct == VT::kTime ||
             ct == VT::kTimestamp || ct == VT::kDatetime || ct == VT::kVarChar;
    }
    const bool is_min_max = (at == AT::kMin || at == AT::kMax);
    return ct == VT::kNull || ct == VT::kInt64 || ct == VT::kDouble ||
           ct == VT::kNumeric ||
           (is_min_max && (ct == VT::kDate || ct == VT::kTime));
  }

  static void StoreTimestampRaw(uint8_t* rec, const AggFieldLayout& f,
                                TimestampValue ts) noexcept {
    AggStateLayout::StoreI64(rec, f.value_offset, ts.seconds);
    AggStateLayout::StoreI64(
        rec, f.high_offset,
        static_cast<int64_t>(static_cast<uint32_t>(ts.nanos)));
  }

  [[nodiscard]] static TimestampValue LoadTimestampRaw(
      const uint8_t* rec, const AggFieldLayout& f) noexcept {
    TimestampValue ts;
    ts.seconds = AggStateLayout::LoadI64(rec, f.value_offset);
    ts.nanos = static_cast<int32_t>(
        static_cast<uint32_t>(AggStateLayout::LoadI64(rec, f.high_offset)));
    ts.reserved = 0;
    return ts;
  }

  [[nodiscard]] static bool HasReadableNumericStorage(
      const CompactAggInputView& av) noexcept {
    return (av.decimal_layout == DecimalLayout::kDec64 && av.i64 != nullptr) ||
           (av.decimal_layout == DecimalLayout::kDec128 &&
            av.dec128 != nullptr) ||
           av.numeric != nullptr || av.numeric_words != nullptr;
  }

  [[nodiscard]] static Status ReadNumericAt(const CompactAggInputView& av,
                                            size_t r,
                                            Numeric128* out) noexcept {
    if (av.decimal_layout == DecimalLayout::kDec64 && av.i64 != nullptr) {
      *out = Decimal64ToNumeric(av.i64[r], av.decimal_scale);
      return Status::kSuccess;
    }
    if (av.decimal_layout == DecimalLayout::kDec128 && av.dec128 != nullptr) {
      *out = av.dec128[r].ToNumeric(av.decimal_scale);
      return Status::kSuccess;
    }
    if (av.numeric != nullptr) {
      *out = av.numeric[r].value.numeric_value;
      return Status::kSuccess;
    }
    if (av.numeric_words != nullptr) {
      const auto* value = std::bit_cast<const Numeric128*>(av.numeric_words[r]);
      if (!value) return Status::kCorrupt;
      *out = *value;
      return Status::kSuccess;
    }
    return StatusError(SC::kInvalidArgument, "missing numeric column storage");
  }

  [[nodiscard]] static bool SameNumericCell(const CompactAggInputView& av,
                                            size_t l, size_t r) noexcept {
    if (av.decimal_layout == DecimalLayout::kDec64 && av.i64 != nullptr) {
      return av.i64[l] == av.i64[r];
    }
    Numeric128 nl;
    Numeric128 nr;
    if (ReadNumericAt(av, l, &nl) != Status::kSuccess ||
        ReadNumericAt(av, r, &nr) != Status::kSuccess) {
      return false;
    }
    return nl.RawHi() == nr.RawHi() && nl.RawLo() == nr.RawLo() &&
           nl.Scale() == nr.Scale();
  }

  [[nodiscard]] static int CompareWideNumeric(
      const relational_detail::WideNumericSum& orig_a,
      const relational_detail::WideNumericSum& orig_b) noexcept {
    relational_detail::WideNumericSum a = orig_a;
    relational_detail::WideNumericSum b = orig_b;
    if (a.IsZero()) a.neg = false;
    if (b.IsZero()) b.neg = false;
    if (a.neg != b.neg) return a.neg ? -1 : 1;
    const uint8_t target = std::max(a.scale, b.scale);
    if (!a.MulPow10(static_cast<uint8_t>(target - a.scale)) ||
        !b.MulPow10(static_cast<uint8_t>(target - b.scale))) {
      const double da = orig_a.ToDouble();
      const double db = orig_b.ToDouble();
      if (da == db) return 0;
      return da < db ? -1 : 1;
    }
    const int mag = relational_detail::WideNumericSum::CompareMag(a, b);
    return a.neg ? -mag : mag;
  }

  [[nodiscard]] static bool ExceedsNumericBound(platform::Int128 v) noexcept {
    const auto bits = static_cast<platform::UInt128>(v);
    const platform::UInt128 mag = v < 0 ? (platform::UInt128{0} - bits) : bits;
    return mag >= kNumericMaxUnscaledBound;
  }

  [[nodiscard]] static bool IsValidRawNumeric(int64_t hi, uint64_t lo,
                                              uint8_t scale) noexcept {
    if (scale > Numeric128::kMaxScale) return false;
    const platform::UInt128 bits =
        (static_cast<platform::UInt128>(static_cast<uint64_t>(hi)) << 64) |
        platform::UInt128{lo};
    const platform::UInt128 mag = hi < 0 ? (platform::UInt128{0} - bits) : bits;
    return mag < kNumericMaxUnscaledBound;
  }

  // O(1), zero-allocation validator matching `ExactF64Sum::Read`.
  [[nodiscard]] static bool ValidateExactF64SumBytes(
      std::string_view tail, bool require_inf_input) noexcept {
    if (tail.size() < 3) return false;
    const uint8_t flags = static_cast<uint8_t>(tail[0]);
    const int first = static_cast<int>(static_cast<uint8_t>(tail[1])) - 1;
    const int last = static_cast<int>(static_cast<uint8_t>(tail[2])) - 1;
    if (flags >= 128 || first > last || last > 63 ||
        (first == -1 && last != -1) ||
        (last - first > 1 && !(first == 0 && last == 63))) {
      return false;
    }
    if (require_inf_input && (flags & (2U | 4U)) == 0U) {
      return false;
    }
    if (first == -1) {
      return tail.size() == 3;
    }
    const bool is_wide = (last - first > 1);
    const size_t nlimbs = is_wide ? 72U : 5U;
    const size_t expected_size =
        3U + (nlimbs - 1U) * sizeof(uint32_t) + sizeof(int64_t);
    if (tail.size() != expected_size) {
      return false;
    }
    int64_t top = 0;
    std::memcpy(&top, tail.data() + expected_size - sizeof(int64_t),
                sizeof(int64_t));
    const int bits = is_wide ? 0 : (first == last ? 19 : 51);
    return (top >> bits) == 0 || (top >> bits) == -1;
  }

  enum class PartialBlobKind : uint8_t {
    kNone = 0,
    kSignedInt64 = 1,
    kUint64 = 2,
    kDoubleExact = 3,
    kNumeric128 = 4,
    kWideNumeric = 5,
    kMixed = 6,
  };

  static constexpr size_t kNumericTailBytes =
      sizeof(int64_t) + sizeof(uint64_t) + sizeof(uint8_t);
  static constexpr size_t kWideNumericTailBytes =
      6U * sizeof(uint64_t) + sizeof(uint8_t) + sizeof(uint8_t);

  // Validates one serialized SUM/AVG partial-state blob without allocating or
  // constructing `ExactF64Sum`/`AggAcc`, classifying its payload kind.
  [[nodiscard]] static bool ValidatePartialSumAvgBlob(
      std::string_view sv, bool is_avg, PartialBlobKind* kind_out) noexcept {
    PartialSumAvgHeader hdr;
    if (!TryDecodePartialSumAvgHeader(sv, &hdr)) return false;
    const uint8_t flags = hdr.flags;
    const bool is_uint64 = (flags & PartialSumAvgHeader::kFlagUint64) != 0U;
    const bool is_double = (flags & PartialSumAvgHeader::kFlagDouble) != 0U;
    const bool is_inf_in =
        (flags & PartialSumAvgHeader::kFlagInfiniteInput) != 0U;
    const bool is_numeric = (flags & PartialSumAvgHeader::kFlagNumeric) != 0U;
    const bool has_exact = (flags & PartialSumAvgHeader::kFlagHasExact) != 0U;
    const bool is_wide = (flags & PartialSumAvgHeader::kFlagWideNumeric) != 0U;
    if (is_wide && (!is_numeric || is_double)) return false;
    if (is_uint64 && (is_double || is_numeric || is_avg)) return false;
    if (is_double && is_numeric) return false;
    const platform::Int128 max_u = platform::Int128{UINT64_MAX} * hdr.count;
    if (is_uint64 ? (hdr.int_total < 0 || hdr.int_total > max_u)
                  : (hdr.int_total < platform::Int128{INT64_MIN} * hdr.count ||
                     hdr.int_total > platform::Int128{INT64_MAX} * hdr.count)) {
      return false;
    }
    if (flags == 0U) {
      if (!hdr.tail.empty()) return false;
      *kind_out = PartialBlobKind::kSignedInt64;
      return true;
    }
    if (flags == PartialSumAvgHeader::kFlagUint64) {
      if (!hdr.tail.empty()) return false;
      *kind_out = PartialBlobKind::kUint64;
      return true;
    }
    if (is_double) {
      if (!has_exact || hdr.int_total != 0 ||
          !ValidateExactF64SumBytes(hdr.tail, is_inf_in)) {
        return false;
      }
      *kind_out = PartialBlobKind::kDoubleExact;
      return true;
    }
    if (is_wide) {
      if (has_exact || is_inf_in || hdr.int_total != 0 ||
          hdr.tail.size() != kWideNumericTailBytes) {
        return false;
      }
      uint64_t limbs[6]{};
      std::memcpy(limbs, hdr.tail.data(), sizeof(limbs));
      const uint8_t scale = static_cast<uint8_t>(hdr.tail[sizeof(limbs)]);
      const uint8_t neg_byte =
          static_cast<uint8_t>(hdr.tail[sizeof(limbs) + 1]);
      if (scale > Numeric128::kMaxScale || neg_byte > 1U) return false;
      if (neg_byte == 1U && limbs[0] == 0 && limbs[1] == 0 && limbs[2] == 0 &&
          limbs[3] == 0 && limbs[4] == 0 && limbs[5] == 0) {
        return false;
      }
      *kind_out = PartialBlobKind::kWideNumeric;
      return true;
    }
    if (is_numeric) {
      if (has_exact || is_inf_in || hdr.int_total != 0 ||
          hdr.tail.size() != kNumericTailBytes) {
        return false;
      }
      int64_t hi = 0;
      uint64_t lo = 0;
      std::memcpy(&hi, hdr.tail.data(), sizeof(hi));
      std::memcpy(&lo, hdr.tail.data() + sizeof(hi), sizeof(lo));
      const uint8_t scale =
          static_cast<uint8_t>(hdr.tail[sizeof(hi) + sizeof(lo)]);
      if (!IsValidRawNumeric(hi, lo, scale)) return false;
      *kind_out = PartialBlobKind::kNumeric128;
      return true;
    }
    return false;
  }

  Status ApplyPartialSumAvgBlob(uint8_t* rec, const AggFieldLayout& f,
                                AT agg_type, std::string_view sv) {
    PartialSumAvgHeader hdr;
    if (!TryDecodePartialSumAvgHeader(sv, &hdr)) {
      return Status::kCorrupt;
    }
    if (hdr.count == 0) {
      return Status::kSuccess;
    }
    const uint8_t cur_k = GetKind(rec, f);
    auto ensure_exact = [&]() -> StatusOr<ExactF64Sum*> {
      if (cur_k == kKindExact) {
        return LoadExact(rec, f);
      }
      ExactF64Sum* dst = nullptr;
      try {
        dst = &sums.emplace_back();
      } catch (const std::bad_alloc&) {
        return Status::kMemoryLimitExceeded;
      }
      try {
        if (cur_k == kKindInt64) {
          const auto prior = AggStateLayout::LoadInt128(rec, f);
          if (agg_type == AT::kAvg) {
            relational_detail::AddInt128ToExactSum(*dst, prior);
          } else {
            dst->Add(static_cast<double>(prior));
          }
        } else if (cur_k == kKindDouble) {
          dst->Add(LoadDouble(rec, f));
        }
      } catch (const std::bad_alloc&) {
        sums.pop_back();
        return Status::kMemoryLimitExceeded;
      }
      StoreExact(rec, f, dst);
      SetKind(rec, f, kKindExact);
      return dst;
    };
    if (hdr.flags == 0U) {
      if (cur_k == kKindEmpty) {
        AggStateLayout::StoreInt128(rec, f, hdr.int_total);
        SetKind(rec, f, kKindInt64);
      } else if (cur_k == kKindInt64) {
        AggStateLayout::StoreInt128(
            rec, f, AggStateLayout::LoadInt128(rec, f) + hdr.int_total);
      } else if (IsNumericKind(cur_k)) {
        RETURN_IF_FAIL(AddWideNumericInto(
            rec, f, cur_k,
            relational_detail::WideNumericSum::FromInt128(hdr.int_total),
            /*allow_wide_defer=*/true));
      } else {
        ASSIGN_OR_RETURN(ExactF64Sum*, dst, ensure_exact());
        try {
          if (agg_type == AT::kAvg) {
            relational_detail::AddInt128ToExactSum(*dst, hdr.int_total);
          } else {
            dst->Add(static_cast<double>(hdr.int_total));
          }
        } catch (const std::bad_alloc&) {
          return Status::kMemoryLimitExceeded;
        }
      }
    } else if (hdr.flags == PartialSumAvgHeader::kFlagUint64) {
      const platform::UInt128 rhs =
          static_cast<platform::UInt128>(hdr.int_total);
      if (cur_k == kKindEmpty) {
        StoreUInt128(rec, f, rhs);
        SetKind(rec, f, kKindUInt64);
      } else if (cur_k == kKindUInt64) {
        StoreUInt128(rec, f, LoadUInt128(rec, f) + rhs);
      } else {
        return StatusError(SC::kInvalidArgument,
                           "mismatched uint64 partial state");
      }
    } else if ((hdr.flags & PartialSumAvgHeader::kFlagDouble) != 0U) {
      std::string_view rem = hdr.tail;
      if (cur_k == kKindEmpty) {
        ExactF64Sum* dst = nullptr;
        try {
          dst = &sums.emplace_back();
          if (!dst->Read(&rem) || !rem.empty()) {
            sums.pop_back();
            return Status::kCorrupt;
          }
        } catch (const std::bad_alloc&) {
          if (dst != nullptr) sums.pop_back();
          return Status::kMemoryLimitExceeded;
        }
        StoreExact(rec, f, dst);
        SetKind(rec, f, kKindExact);
      } else {
        ExactF64Sum tmp;
        try {
          if (!tmp.Read(&rem) || !rem.empty()) {
            return Status::kCorrupt;
          }
        } catch (const std::bad_alloc&) {
          return Status::kMemoryLimitExceeded;
        }
        ASSIGN_OR_RETURN(ExactF64Sum*, dst, ensure_exact());
        try {
          dst->Merge(tmp);
        } catch (const std::bad_alloc&) {
          return Status::kMemoryLimitExceeded;
        }
      }
    } else if ((hdr.flags & PartialSumAvgHeader::kFlagWideNumeric) != 0U) {
      relational_detail::WideNumericSum w;
      std::memcpy(w.limbs.data(), hdr.tail.data(), 6U * sizeof(uint64_t));
      w.scale = static_cast<uint8_t>(hdr.tail[6U * sizeof(uint64_t)]);
      w.neg = hdr.tail[6U * sizeof(uint64_t) + 1U] != 0;
      if (cur_k == kKindEmpty) {
        relational_detail::WideNumericSum* dst = nullptr;
        try {
          dst = &wide_numerics.emplace_back(w);
        } catch (const std::bad_alloc&) {
          return Status::kMemoryLimitExceeded;
        }
        StoreWideNumeric(rec, f, dst);
        SetKind(rec, f, kKindWideNumeric);
      } else {
        RETURN_IF_FAIL(
            AddWideNumericInto(rec, f, cur_k, w, /*allow_wide_defer=*/true));
      }
    } else if ((hdr.flags & PartialSumAvgHeader::kFlagNumeric) != 0U) {
      int64_t hi = 0;
      uint64_t lo = 0;
      std::memcpy(&hi, hdr.tail.data(), sizeof(hi));
      std::memcpy(&lo, hdr.tail.data() + sizeof(hi), sizeof(lo));
      const uint8_t scale =
          static_cast<uint8_t>(hdr.tail[sizeof(hi) + sizeof(lo)]);
      RETURN_IF_FAIL(AddNumericValue(rec, f, Numeric128::FromRaw(hi, lo, scale),
                                     /*allow_wide_defer=*/true));
    } else {
      return Status::kCorrupt;
    }
    AggStateLayout::StoreI64(
        rec, f.count_offset,
        AggStateLayout::LoadI64(rec, f.count_offset) + hdr.count);
    return Status::kSuccess;
  }

  [[nodiscard]] static uint8_t LoadScale(const uint8_t* rec,
                                         const AggFieldLayout& f) noexcept {
    return f.has_scale ? rec[f.scale_offset] : uint8_t{0};
  }
  static void StoreScale(uint8_t* rec, const AggFieldLayout& f,
                         uint8_t scale) noexcept {
    if (f.has_scale) rec[f.scale_offset] = scale;
  }
  [[nodiscard]] static platform::UInt128 LoadUInt128(
      const uint8_t* rec, const AggFieldLayout& f) noexcept {
    return static_cast<platform::UInt128>(AggStateLayout::LoadInt128(rec, f));
  }
  static void StoreUInt128(uint8_t* rec, const AggFieldLayout& f,
                           platform::UInt128 total) noexcept {
    AggStateLayout::StoreInt128(rec, f, static_cast<platform::Int128>(total));
  }
  static void StoreNumericRaw(uint8_t* rec, const AggFieldLayout& f,
                              const Numeric128& v) noexcept {
    AggStateLayout::StoreI64(rec, f.value_offset,
                             static_cast<int64_t>(v.RawLo()));
    AggStateLayout::StoreI64(rec, f.high_offset, v.RawHi());
    StoreScale(rec, f, v.Scale());
  }
  [[nodiscard]] static relational_detail::WideNumericSum* LoadWideNumeric(
      const uint8_t* rec, const AggFieldLayout& f) noexcept {
    static_assert(sizeof(relational_detail::WideNumericSum*) ==
                  sizeof(int64_t));
    return std::bit_cast<relational_detail::WideNumericSum*>(
        AggStateLayout::LoadI64(rec, f.value_offset));
  }
  static void StoreWideNumeric(uint8_t* rec, const AggFieldLayout& f,
                               relational_detail::WideNumericSum* p) noexcept {
    static_assert(sizeof(relational_detail::WideNumericSum*) ==
                  sizeof(int64_t));
    AggStateLayout::StoreI64(rec, f.value_offset, std::bit_cast<int64_t>(p));
  }
  [[nodiscard]] static relational_detail::WideNumericSum LoadAsWideNumeric(
      const uint8_t* rec, const AggFieldLayout& f, uint8_t kind) noexcept {
    if (kind == kKindWideNumeric) return *LoadWideNumeric(rec, f);
    const auto hi = AggStateLayout::LoadI64(rec, f.high_offset);
    const auto lo =
        static_cast<uint64_t>(AggStateLayout::LoadI64(rec, f.value_offset));
    return relational_detail::WideNumericSum::FromRaw(hi, lo,
                                                      LoadScale(rec, f));
  }
  [[nodiscard]] static StatusOr<Numeric128> LoadNumericValue(
      const uint8_t* rec, const AggFieldLayout& f, uint8_t kind) {
    if (kind == kKindDec128) {
      return Numeric128::FromRaw(
          AggStateLayout::LoadI64(rec, f.high_offset),
          static_cast<uint64_t>(AggStateLayout::LoadI64(rec, f.value_offset)),
          LoadScale(rec, f));
    }
    if (kind == kKindDec64) {
      return LoadAsWideNumeric(rec, f, kind).ToNumeric128();
    }
    return LoadWideNumeric(rec, f)->ToNumeric128();
  }
  Status AddWideNumericInto(uint8_t* rec, const AggFieldLayout& f,
                            uint8_t cur_k,
                            const relational_detail::WideNumericSum& rhs,
                            bool allow_wide_defer) {
    if (!allow_wide_defer) {
      relational_detail::WideNumericSum acc = LoadAsWideNumeric(rec, f, cur_k);
      RETURN_IF_FAIL(acc.Add(rhs));
      ASSIGN_OR_RETURN(Numeric128, narrow, acc.ToNumeric128());
      StoreNumericRaw(rec, f, narrow);
      SetKind(rec, f, kKindDec128);
      return Status::kSuccess;
    }
    if (cur_k == kKindWideNumeric) {
      return LoadWideNumeric(rec, f)->Add(rhs);
    }
    relational_detail::WideNumericSum acc = LoadAsWideNumeric(rec, f, cur_k);
    RETURN_IF_FAIL(acc.Add(rhs));
    relational_detail::WideNumericSum* slot = nullptr;
    try {
      slot = &wide_numerics.emplace_back(acc);
    } catch (const std::bad_alloc&) {
      return Status::kMemoryLimitExceeded;
    }
    StoreWideNumeric(rec, f, slot);
    SetKind(rec, f, kKindWideNumeric);
    return Status::kSuccess;
  }
  Status AddNumericValue(uint8_t* rec, const AggFieldLayout& f,
                         const Numeric128& nv, bool allow_wide_defer) {
    const uint8_t cur_k = GetKind(rec, f);
    if (cur_k == kKindEmpty) {
      StoreNumericRaw(rec, f, nv);
      SetKind(rec, f, kKindDec128);
      return Status::kSuccess;
    }
    if (cur_k == kKindDec128) {
      const Numeric128 cur = Numeric128::FromRaw(
          AggStateLayout::LoadI64(rec, f.high_offset),
          static_cast<uint64_t>(AggStateLayout::LoadI64(rec, f.value_offset)),
          LoadScale(rec, f));
      const auto sum = Numeric128::Add(cur, nv);
      if (sum.HasValue()) {
        StoreNumericRaw(rec, f, sum.Value());
        return Status::kSuccess;
      }
      if (!allow_wide_defer) return sum.GetStatus();
    }
    return AddWideNumericInto(
        rec, f, cur_k, relational_detail::WideNumericSum::FromNumeric(nv),
        allow_wide_defer);
  }
  Status AddDec64Value(uint8_t* rec, const AggFieldLayout& f, int64_t raw,
                       uint8_t scale, uint32_t weight, bool allow_wide_defer) {
    const uint8_t cur_k = GetKind(rec, f);
    const platform::Int128 rhs = static_cast<platform::Int128>(raw) * weight;
    if (cur_k == kKindEmpty) {
      AggStateLayout::StoreInt128(rec, f, rhs);
      StoreScale(rec, f, scale);
      SetKind(rec, f, kKindDec64);
      return Status::kSuccess;
    }
    if (cur_k == kKindDec64 && LoadScale(rec, f) == scale) {
      const platform::Int128 cur = AggStateLayout::LoadInt128(rec, f);
      platform::Int128 next = 0;
      if (!__builtin_add_overflow(cur, rhs, &next)) {
        if (!allow_wide_defer && ExceedsNumericBound(next)) {
          return StatusError(SC::kInvalidArgument,
                             "NUMERIC overflow in addition");
        }
        AggStateLayout::StoreInt128(rec, f, next);
        return Status::kSuccess;
      }
    }
    auto wrhs = relational_detail::WideNumericSum::FromInt128(rhs);
    wrhs.scale = scale;
    return AddWideNumericInto(rec, f, cur_k, wrhs, allow_wide_defer);
  }

  static AggStateLayout BuildStateLayout(
      const CompactLayout& bindings,
      const std::vector<const AggregateExpression*>& aggs,
      const Schema& input_schema,
      const std::vector<DirectAggSlot>& direct_slots,
      std::span<const ValueType> stage_types,
      const std::vector<size_t>* stage_outputs) {
    const size_t width = bindings.updates.size();
    std::vector<JitGroupAggSpec> specs(width);
    for (size_t i = 0; i < width; ++i) {
      const size_t rep = bindings.updates[i];
      const AggregateExpression* agg = rep < aggs.size() ? aggs[rep] : nullptr;
      bool needs_count = false;
      for (size_t a = 0; a < bindings.states.size(); ++a) {
        if (bindings.states[a] == i && a < aggs.size() && aggs[a] != nullptr &&
            (aggs[a]->GetType() == AT::kCount ||
             aggs[a]->GetType() == AT::kAvg ||
             aggs[a]->GetPartialMode() == PartialAggMode::kPartial ||
             aggs[a]->GetPartialMode() == PartialAggMode::kCombine)) {
          needs_count = true;
        }
      }
      if (agg == nullptr) {
        specs[i].polymorphic = true;
        continue;
      }
      const AggregationType at = agg->GetType();
      if (at == AT::kCount) {
        specs[i].kind =
            (rep < direct_slots.size() && direct_slots[rep].is_count_star)
                ? JitStageAggKind::kCountStar
                : JitStageAggKind::kCountExpr;
        specs[i].needs_count = true;
        continue;
      }
      ValueType static_type = VT::kNull;
      bool static_is_unsigned = false;
      if (rep < direct_slots.size() &&
          direct_slots[rep].child_slot.has_value() &&
          *direct_slots[rep].child_slot < input_schema.ColumnCount()) {
        const Column& col =
            input_schema.GetColumn(*direct_slots[rep].child_slot);
        static_type = col.Type();
        static_is_unsigned = (static_type == VT::kInt64 && col.IsUnsigned());
      } else if (stage_outputs != nullptr && rep < stage_outputs->size() &&
                 (*stage_outputs)[rep] < stage_types.size()) {
        static_type = stage_types[(*stage_outputs)[rep]];
      }
      const bool is_int_like = static_type == VT::kInt64 ||
                               static_type == VT::kDate ||
                               static_type == VT::kTime;
      if (at == AT::kSum || at == AT::kAvg) {
        if (static_type == VT::kInt64 && static_is_unsigned) {
          specs[i].kind = JitStageAggKind::kSumInt64;
          specs[i].meta_kind_byte = kKindUInt64;
          specs[i].needs_count = true;
        } else if (static_type == VT::kInt64) {
          specs[i].kind = JitStageAggKind::kSumInt64;
          specs[i].meta_kind_byte = kKindInt64;
          specs[i].needs_count = needs_count;
        } else if (static_type == VT::kDouble) {
          specs[i].kind = JitStageAggKind::kSumDouble;
          specs[i].meta_kind_byte = kKindDouble;
          specs[i].lazy_exact_f64 = true;
          specs[i].needs_count = needs_count;
        } else if (static_type == VT::kNumeric) {
          specs[i].polymorphic = true;
          specs[i].needs_scale = true;
          specs[i].meta_kind_byte = kKindDec128;
          specs[i].needs_count = true;
        } else if (LambAggregateTraits::IsPartialSumAvgInput(*agg)) {
          specs[i].polymorphic = true;
          specs[i].needs_scale = true;
          specs[i].needs_count = true;
        } else {
          specs[i].polymorphic = true;
        }
      } else if (at == AT::kMin || at == AT::kMax) {
        const bool is_min = (at == AT::kMin);
        if (static_type == VT::kInt64 && static_is_unsigned) {
          specs[i].kind =
              is_min ? JitStageAggKind::kMinInt64 : JitStageAggKind::kMaxInt64;
          specs[i].meta_kind_byte = kKindUInt64;
        } else if (is_int_like) {
          specs[i].kind =
              is_min ? JitStageAggKind::kMinInt64 : JitStageAggKind::kMaxInt64;
          specs[i].meta_kind_byte = IntExtremeKind(static_type);
        } else if (static_type == VT::kDouble) {
          specs[i].kind = is_min ? JitStageAggKind::kMinDouble
                                 : JitStageAggKind::kMaxDouble;
          specs[i].meta_kind_byte = kKindDouble;
        } else if (static_type == VT::kNumeric) {
          specs[i].polymorphic = true;
          specs[i].needs_scale = true;
          specs[i].meta_kind_byte = kKindDec128;
        } else {
          specs[i].polymorphic = true;
        }
      } else if (at == AT::kAnyValue) {
        if (static_type == VT::kInt64 && static_is_unsigned) {
          specs[i].kind = JitStageAggKind::kMinInt64;
          specs[i].meta_kind_byte = kKindUInt64;
        } else if (is_int_like) {
          specs[i].kind = JitStageAggKind::kMinInt64;
          specs[i].meta_kind_byte = IntExtremeKind(static_type);
        } else if (static_type == VT::kDouble) {
          specs[i].kind = JitStageAggKind::kMinInt64;
          specs[i].meta_kind_byte = kKindDouble;
        } else if (static_type == VT::kVarChar) {
          specs[i].kind = JitStageAggKind::kMinInt64;
          specs[i].meta_kind_byte = kKindVarChar;
        } else {
          specs[i].polymorphic = true;
          specs[i].needs_scale = true;
        }
      } else {
        specs[i].polymorphic = true;
      }
    }
    return AggStateLayout::Build(specs);
  }

  static bool MatchesStaticKind(const AggFieldLayout& f,
                                const CompactAggInputView& av) noexcept {
    if (f.has_tag) {
      if (av.agg_type == AT::kAnyValue) {
        if (av.col_type == VT::kNumeric) {
          return f.has_scale && HasReadableNumericStorage(av);
        }
        if (av.col_type == VT::kTimestamp || av.col_type == VT::kDatetime) {
          return f.has_high;
        }
        return true;
      }
      return f.has_scale ? (av.col_type == VT::kNumeric &&
                            HasReadableNumericStorage(av))
                         : (av.col_type != VT::kNumeric && !av.is_unsigned);
    }
    switch (f.static_kind) {
      case kKindInt64:
        return av.i64 != nullptr && av.col_type == VT::kInt64 &&
               !av.is_unsigned;
      case kKindUInt64:
        return av.i64 != nullptr && av.col_type == VT::kInt64 && av.is_unsigned;
      case kKindDate:
        return av.i64 != nullptr && av.col_type == VT::kDate;
      case kKindTime:
        return av.i64 != nullptr && av.col_type == VT::kTime;
      case kKindDouble:
        return av.f64 != nullptr && av.col_type == VT::kDouble;
      case kKindVarChar:
        return av.slices != nullptr && av.col_type == VT::kVarChar;
      default:
        return false;
    }
  }

  size_t SlotIndex(size_t output) const noexcept {
    return layout.states[output];
  }
  uint8_t* GroupPtr(size_t group) noexcept {
    return reinterpret_cast<uint8_t*>(state_words.data()) +
           group * state_layout.record_bytes;
  }
  const uint8_t* GroupPtr(size_t group) const noexcept {
    return reinterpret_cast<const uint8_t*>(state_words.data()) +
           group * state_layout.record_bytes;
  }
  void ResizeGroups(size_t count) {
    state_words.resize(count * (state_layout.record_bytes / sizeof(uint64_t)),
                       0);
  }

  uint8_t GetKind(const uint8_t* rec, const AggFieldLayout& f) const noexcept {
    if (f.has_tag) return rec[f.tag_offset] & kKindMask;
    if (f.kind == JitStageAggKind::kCountStar ||
        f.kind == JitStageAggKind::kCountExpr) {
      return kKindInt64;
    }
    const bool empty =
        f.needs_non_empty_bit
            ? !AggStateLayout::TestBit(rec, state_layout.non_empty_offset,
                                       f.non_empty_bit)
            : (f.has_count &&
               AggStateLayout::LoadI64(rec, f.count_offset) == 0);
    if (empty) return kKindEmpty;
    if (f.has_exact_bit &&
        AggStateLayout::TestBit(rec, state_layout.exact_offset, f.exact_bit)) {
      return kKindExact;
    }
    if (f.has_nan_bit &&
        AggStateLayout::TestBit(rec, state_layout.nan_offset, f.nan_bit)) {
      return kKindNan;
    }
    return f.static_kind;
  }

  void SetKind(uint8_t* rec, const AggFieldLayout& f, uint8_t kind) noexcept {
    if (f.has_tag) {
      rec[f.tag_offset] = kind;
      return;
    }
    if (kind == kKindEmpty) {
      if (f.needs_non_empty_bit) {
        AggStateLayout::ClearBit(rec, state_layout.non_empty_offset,
                                 f.non_empty_bit);
      }
      if (f.has_exact_bit) {
        AggStateLayout::ClearBit(rec, state_layout.exact_offset, f.exact_bit);
      }
      if (f.has_nan_bit) {
        AggStateLayout::ClearBit(rec, state_layout.nan_offset, f.nan_bit);
      }
      return;
    }
    if (f.needs_non_empty_bit) {
      AggStateLayout::SetBit(rec, state_layout.non_empty_offset,
                             f.non_empty_bit);
    }
    if (f.has_exact_bit) {
      if (kind == kKindExact) {
        AggStateLayout::SetBit(rec, state_layout.exact_offset, f.exact_bit);
      } else {
        AggStateLayout::ClearBit(rec, state_layout.exact_offset, f.exact_bit);
      }
    }
    if (f.has_nan_bit) {
      if (kind == kKindNan) {
        AggStateLayout::SetBit(rec, state_layout.nan_offset, f.nan_bit);
      } else {
        AggStateLayout::ClearBit(rec, state_layout.nan_offset, f.nan_bit);
      }
    }
  }

  int64_t GetEffectiveCount(const uint8_t* rec, const AggFieldLayout& f,
                            uint8_t kind) const noexcept {
    if (f.has_count) return AggStateLayout::LoadI64(rec, f.count_offset);
    if (kind == kKindEmpty) return 0;
    if (f.kind == JitStageAggKind::kSumInt64) {
      return AggStateLayout::MinCountForSignedInt128Sum(
          AggStateLayout::LoadInt128(rec, f));
    }
    return 1;
  }

  [[nodiscard]] static double LoadDouble(const uint8_t* rec,
                                         const AggFieldLayout& f) noexcept {
    return std::bit_cast<double>(AggStateLayout::LoadI64(rec, f.value_offset));
  }
  static void StoreDouble(uint8_t* rec, const AggFieldLayout& f,
                          double v) noexcept {
    AggStateLayout::StoreI64(rec, f.value_offset, std::bit_cast<int64_t>(v));
  }
  [[nodiscard]] static ExactF64Sum* LoadExact(
      const uint8_t* rec, const AggFieldLayout& f) noexcept {
    static_assert(sizeof(ExactF64Sum*) == sizeof(int64_t));
    return std::bit_cast<ExactF64Sum*>(
        AggStateLayout::LoadI64(rec, f.value_offset));
  }
  static void StoreExact(uint8_t* rec, const AggFieldLayout& f,
                         ExactF64Sum* p) noexcept {
    static_assert(sizeof(ExactF64Sum*) == sizeof(int64_t));
    AggStateLayout::StoreI64(rec, f.value_offset, std::bit_cast<int64_t>(p));
  }

  CompactState(size_t ng_in, const CompactLayout& bindings,
               AggStateLayout layout_in)
      : ng(ng_in),
        na(bindings.states.size()),
        layout(bindings),
        state_layout(std::move(layout_in)),
        key_types(ng_in, VT::kNull),
        agg_expected_types(na, VT::kNull),
        initialized_sums(layout.updates.size()) {}

  [[nodiscard]] bool Empty() const noexcept { return num_groups == 0; }
  [[nodiscard]] size_t Size() const noexcept { return num_groups; }
  static size_t GroupBytes(size_t keys, size_t record_bytes) noexcept {
    return keys * sizeof(int64_t) + sizeof(uint16_t) + sizeof(uint64_t) +
           record_bytes + sizeof(uint32_t);
  }
  [[nodiscard]] size_t GroupCostBytes() const noexcept {
    return GroupBytes(ng, state_layout.record_bytes);
  }

  // The caller adds the source arenas for non-inline key payloads.
  static platform::UInt128 ChunkOutputBytes(const Schema& schema, size_t groups,
                                            size_t writers) {
    using Wide = platform::UInt128;
    if (!groups) return 0;
    const Wide columns = schema.ColumnCount();
    // One partial chunk per independent writer, plus the temporary
    // chunk headers while moving partitions into the output source.
    const Wide chunks = groups / kDefaultVectorSize + writers;
    const Wide output =
        chunks * (2 * sizeof(TileView) +
                  columns * (sizeof(TileColumnView) +
                             2 * (kTileAlignBytes + kTileTailPadBytes)));
    Wide row_bytes = 0;
    for (size_t c = 0; c < schema.ColumnCount(); ++c) {
      const auto type = schema.GetColumn(c).Type();
      row_bytes += 1;  // validity
      if (type == VT::kVarChar || type == VT::kBytes)
        row_bytes += sizeof(StringSlice);
      else if (IsIntLikeType(type) || type == VT::kDouble)
        row_bytes += sizeof(int64_t);
      else if (type == VT::kTimestamp || type == VT::kDatetime)
        row_bytes += sizeof(TimestampValue);
      else
        row_bytes += sizeof(Value);
    }
    return output + row_bytes * groups;
  }

  static constexpr uint64_t kInlineStrFlag = uint64_t{1} << 63;
  static constexpr size_t kMaxInlineStrLen = 7;
  static constexpr size_t kMaxArenaStrLen = (size_t{1} << 23) - 1;
  static constexpr uint64_t kArenaOffsetMask = (uint64_t{1} << 40) - 1;

  [[nodiscard]] static int64_t PackInlineString(std::string_view sv) noexcept {
    const size_t n = sv.size();
    uint64_t w = kInlineStrFlag | (static_cast<uint64_t>(n) << 56);
    if (n == 1) {
      w |= static_cast<uint8_t>(sv[0]);
    } else if (n > 0) {
      std::memcpy(&w, sv.data(), n);
    }
    return static_cast<int64_t>(w);
  }

  [[nodiscard]] static bool IsInlineString(int64_t handle) noexcept {
    return (static_cast<uint64_t>(handle) & kInlineStrFlag) != 0ULL;
  }

  [[nodiscard]] static std::string_view UnpackInlineString(
      int64_t handle, std::array<char, 8>* buf) noexcept {
    const auto w = static_cast<uint64_t>(handle);
    const auto len = static_cast<size_t>((w >> 56) & 0x7ULL);
    std::memcpy(buf->data(), &w, 8);
    return {buf->data(), len};
  }

  [[nodiscard]] std::string_view UnpackArenaString(
      int64_t handle) const noexcept {
    const auto w = static_cast<uint64_t>(handle);
    const auto off = static_cast<size_t>(w & kArenaOffsetMask);
    const auto len = static_cast<size_t>((w >> 40) & kMaxArenaStrLen);
    return {str_arena.data() + off, len};
  }

  [[nodiscard]] std::string_view StoredStringView(
      int64_t handle, std::array<char, 8>* buf) const noexcept {
    return IsInlineString(handle) ? UnpackInlineString(handle, buf)
                                  : UnpackArenaString(handle);
  }

  int64_t InternString(std::string_view sv) {
    if (sv.size() <= kMaxInlineStrLen) {
      return PackInlineString(sv);
    }
    const uint64_t off = str_arena.size();
    str_arena.append(sv.data(), sv.size());
    return static_cast<int64_t>((static_cast<uint64_t>(sv.size()) << 40) |
                                (off & kArenaOffsetMask));
  }

  StatusOr<int64_t> InternAggStringChecked(std::string_view sv) {
    if (sv.size() <= kMaxInlineStrLen) {
      return PackInlineString(sv);
    }
    if (sv.size() > kMaxArenaStrLen ||
        str_arena.size() > kArenaOffsetMask - sv.size()) {
      return StatusError(SC::kTooBigData,
                         "compact aggregate string exceeds arena limit");
    }
    int64_t handle = 0;
    RETURN_IF_FAIL(RunAllocSafe(
        [&]() -> Status {
          handle = InternString(sv);
          return Status::kSuccess;
        },
        "compact aggregate string arena out of memory",
        SC::kMemoryLimitExceeded));
    has_varchar_agg = true;
    agg_str_arena_bytes = SaturatingAddBytes(agg_str_arena_bytes, sv.size());
    return handle;
  }

  [[nodiscard]] size_t GroupAggArenaBytes(
      size_t g,
      const std::vector<const AggregateExpression*>& aggs) const noexcept {
    if (!has_varchar_agg) return 0;
    size_t total = 0;
    const uint8_t* rec = GroupPtr(g);
    for (size_t i = 0; i < layout.updates.size(); ++i) {
      const AggregateExpression* agg = aggs[layout.updates[i]];
      if (agg == nullptr || agg->GetType() != AT::kAnyValue) continue;
      const AggFieldLayout& f = state_layout.fields[i];
      if (GetKind(rec, f) == kKindVarChar) {
        const int64_t h = AggStateLayout::LoadI64(rec, f.value_offset);
        if (!IsInlineString(h)) {
          total = SaturatingAddBytes(total, UnpackArenaString(h).size());
        }
      }
    }
    return total;
  }

  void ResetDense() noexcept {
    dense_active = false;
    dense_base = 0;
    dense_base1 = 0;
    dense_span = 0;
    dense_span0 = 0;
    dense_span1 = 0;
    dense_stride1 = 0;
    dense_null_gid = kEmptyBucket;
    std::vector<uint32_t>().swap(dense_gids);
  }

  void Reset() noexcept {
    num_groups = 0;
    ResetDense();
    has_varchar_key = false;
    has_varchar_agg = false;
    agg_str_arena_bytes = 0;
    charged_agg_str_arena_bytes = 0;
    dict1_id = 0;
    dict1_gen = 0;
    dict1_size = 0;
    dict1_valid = false;
    dict2_id0 = 0;
    dict2_gen0 = 0;
    dict2_size0 = 0;
    dict2_id1 = 0;
    dict2_gen1 = 0;
    dict2_size1 = 0;
    dict2_valid = false;
    std::vector<uint32_t>().swap(dict2_pair_to_gid);
    std::vector<int64_t>().swap(keys);
    std::vector<uint16_t>().swap(key_nulls);
    std::vector<uint64_t>().swap(key_hashes);
    std::vector<uint64_t>().swap(state_words);
    sums.clear();
    wide_numerics.clear();
    std::ranges::fill(initialized_sums, 0);
    std::vector<BucketEntry>().swap(buckets);
    std::string().swap(str_arena);
    std::fill(key_types.begin(), key_types.end(), VT::kNull);
    std::fill(agg_expected_types.begin(), agg_expected_types.end(), VT::kNull);
  }

  [[nodiscard]] static size_t ChooseDenseSpan(size_t budget_bytes,
                                              size_t used_bytes, bool shared,
                                              size_t shared_total,
                                              size_t shared_limit) noexcept {
    size_t span = kMaxDenseSpan;
    while (span >= kMinDenseSpan) {
      const size_t bytes = span * kDenseSlotBytes;
      const bool local_ok =
          budget_bytes == 0 || !WillAddExceed(used_bytes, bytes, budget_bytes);
      const bool shared_ok = !shared || shared_limit == 0 ||
                             !WillAddExceed(shared_total, bytes, shared_limit);
      if (local_ok && shared_ok) {
        return span;
      }
      span >>= 1;
    }
    return 0;
  }

  bool TryActivateDense(int64_t first_valid_key, size_t span = kMaxDenseSpan) {
    if (ng != 1 || num_groups != 0 || dense_active || !buckets.empty() ||
        span < kMinDenseSpan || span > kMaxDenseSpan) {
      return false;
    }
    if (first_valid_key >= 0 && std::cmp_less(first_valid_key, span)) {
      dense_base = 0;
    } else {
      const auto kQuarter = static_cast<int64_t>(span / 4);
      if (first_valid_key >= std::numeric_limits<int64_t>::min() + kQuarter) {
        dense_base = first_valid_key - kQuarter;
      } else {
        dense_base = first_valid_key;
      }
    }
    dense_gids.assign(span, kEmptyBucket);
    dense_base1 = 0;
    dense_span = span;
    dense_span0 = span;
    dense_span1 = 0;
    dense_stride1 = 0;
    dense_null_gid = kEmptyBucket;
    dense_active = true;
    return true;
  }

  // Plan bounded 2-key dense axes with one trailing NULL coordinate per axis
  // so `(s0 + 1) * (s1 + 1) <= min(max_slots, kMaxDenseSpan2)`.
  [[nodiscard]] static bool PlanDense2(int64_t lo0, int64_t hi0, int64_t lo1,
                                       int64_t hi1, size_t max_slots,
                                       int64_t* base0_out, size_t* span0_out,
                                       int64_t* base1_out,
                                       size_t* span1_out) noexcept {
    const size_t cap = std::min<size_t>(max_slots, kMaxDenseSpan2);
    if (cap < 4 || lo0 > hi0 || lo1 > hi1) {
      return false;
    }
    const uint64_t diff0 =
        static_cast<uint64_t>(hi0) - static_cast<uint64_t>(lo0);
    const uint64_t diff1 =
        static_cast<uint64_t>(hi1) - static_cast<uint64_t>(lo1);
    const uint64_t max_axis = static_cast<uint64_t>(cap / 2 - 1);
    if (diff0 >= max_axis || diff1 >= max_axis) {
      return false;
    }
    const size_t obs0 = static_cast<size_t>(diff0) + 1;
    const size_t obs1 = static_cast<size_t>(diff1) + 1;
    if (obs0 + 1 > cap / (obs1 + 1)) {
      return false;
    }
    size_t best0 = obs0;
    size_t best1 = obs1;
    constexpr std::array<std::pair<size_t, size_t>, 4> kPadRatios = {
        {{1, 2}, {1, 4}, {1, 8}, {0, 1}}};
    for (const auto [num, den] : kPadRatios) {
      const size_t pad0 =
          num == 0 ? size_t{0} : std::max<size_t>((obs0 * num) / den, 8);
      const size_t pad1 =
          num == 0 ? size_t{0} : std::max<size_t>((obs1 * num) / den, 8);
      const size_t s0 = obs0 + pad0;
      const size_t s1 = obs1 + pad1;
      if (s0 + 1 <= cap / (s1 + 1)) {
        best0 = s0;
        best1 = s1;
        break;
      }
    }
    auto anchor_axis = [](int64_t lo, int64_t hi, size_t obs,
                          size_t s) noexcept -> int64_t {
      if (lo >= 0 && std::cmp_less(hi, s)) {
        return int64_t{0};
      }
      const uint64_t pad_lo = static_cast<uint64_t>(s - obs) / 4;
      const uint64_t avail_below =
          static_cast<uint64_t>(lo) -
          static_cast<uint64_t>(std::numeric_limits<int64_t>::min());
      const uint64_t shift_lo = std::min(pad_lo, avail_below);
      return static_cast<int64_t>(static_cast<uint64_t>(lo) - shift_lo);
    };
    *base0_out = anchor_axis(lo0, hi0, obs0, best0);
    *span0_out = best0;
    *base1_out = anchor_axis(lo1, hi1, obs1, best1);
    *span1_out = best1;
    return true;
  }

  bool TryActivateDense2(int64_t base0, size_t span0, int64_t base1,
                         size_t span1) {
    if (ng != 2 || num_groups != 0 || dense_active || !buckets.empty() ||
        span0 == 0 || span1 == 0 || span0 >= kMaxDenseSpan2 ||
        span1 >= kMaxDenseSpan2 || (span0 + 1) > kMaxDenseSpan2 / (span1 + 1)) {
      return false;
    }
    const size_t stride1 = span1 + 1;
    const size_t total_span = (span0 + 1) * stride1;
    dense_gids.assign(total_span, kEmptyBucket);
    dense_base = base0;
    dense_base1 = base1;
    dense_span = total_span;
    dense_span0 = span0;
    dense_span1 = span1;
    dense_stride1 = stride1;
    dense_null_gid = kEmptyBucket;
    dense_active = true;
    return true;
  }

  [[nodiscard]] uint32_t DenseFind(const int64_t* kvals, uint16_t null_mask,
                                   bool* in_domain) const noexcept {
    if (ng == 1) {
      if (null_mask != 0U) {
        *in_domain = true;
        return dense_null_gid;
      }
      if (kvals[0] >= dense_base) {
        const uint64_t off =
            static_cast<uint64_t>(kvals[0]) - static_cast<uint64_t>(dense_base);
        if (off < dense_span) {
          *in_domain = true;
          return dense_gids[static_cast<size_t>(off)];
        }
      }
      *in_domain = false;
      return kEmptyBucket;
    }
    size_t i0 = dense_span0;
    if ((null_mask & 1U) == 0U) {
      if (kvals[0] < dense_base) {
        *in_domain = false;
        return kEmptyBucket;
      }
      const uint64_t off0 =
          static_cast<uint64_t>(kvals[0]) - static_cast<uint64_t>(dense_base);
      if (off0 >= dense_span0) {
        *in_domain = false;
        return kEmptyBucket;
      }
      i0 = static_cast<size_t>(off0);
    }
    size_t i1 = dense_span1;
    if ((null_mask & 2U) == 0U) {
      if (kvals[1] < dense_base1) {
        *in_domain = false;
        return kEmptyBucket;
      }
      const uint64_t off1 =
          static_cast<uint64_t>(kvals[1]) - static_cast<uint64_t>(dense_base1);
      if (off1 >= dense_span1) {
        *in_domain = false;
        return kEmptyBucket;
      }
      i1 = static_cast<size_t>(off1);
    }
    *in_domain = true;
    return dense_gids[i0 * dense_stride1 + i1];
  }

  uint32_t DenseInsertInDomain(const int64_t* kvals, uint16_t null_mask) {
    const auto gid = static_cast<uint32_t>(num_groups++);
    for (size_t i = 0; i < ng; ++i) {
      keys.push_back(kvals[i]);
    }
    key_nulls.push_back(null_mask);
    key_hashes.push_back(MixKey(kvals, null_mask, ng));
    ResizeGroups(num_groups);
    if (ng == 1) {
      if (null_mask != 0U) {
        dense_null_gid = gid;
      } else {
        const auto off = static_cast<size_t>(static_cast<uint64_t>(kvals[0]) -
                                             static_cast<uint64_t>(dense_base));
        dense_gids[off] = gid;
      }
    } else {
      const size_t i0 =
          (null_mask & 1U) != 0U
              ? dense_span0
              : static_cast<size_t>(static_cast<uint64_t>(kvals[0]) -
                                    static_cast<uint64_t>(dense_base));
      const size_t i1 =
          (null_mask & 2U) != 0U
              ? dense_span1
              : static_cast<size_t>(static_cast<uint64_t>(kvals[1]) -
                                    static_cast<uint64_t>(dense_base1));
      dense_gids[i0 * dense_stride1 + i1] = gid;
    }
    return gid;
  }

  size_t DemoteDenseToHash(size_t extra_reserve = 0) {
    if (!dense_active) {
      return 0;
    }
    const size_t freed = dense_gids.size() * kDenseSlotBytes;
    ResetDense();
    ReserveGroups(num_groups + extra_reserve);
    return freed;
  }

  [[nodiscard]] static size_t HashCapacityForGroups(size_t expected) noexcept {
    size_t cap = 16;
    const size_t target = ((expected * 10) / 7) + 8;
    while (cap < target) {
      cap <<= 1;
    }
    return cap;
  }

  [[nodiscard]] static uint64_t MixKey(const int64_t* kvals, uint16_t null_mask,
                                       size_t ng) noexcept {
    uint64_t h = 0x9e3779b97f4a7c15ULL ^ null_mask;
    for (size_t i = 0; i < ng; ++i) {
      h = HashCombine64(h, HashInt64(kvals[i]));
    }
    return HashUint64(h);
  }

  [[nodiscard]] static uint64_t MixKeyWithStrings(
      const int64_t* kvals, const std::string_view* strs, uint16_t null_mask,
      size_t ng, const ValueType* ktypes) noexcept {
    uint64_t h = 0x9e3779b97f4a7c15ULL ^ null_mask;
    for (size_t i = 0; i < ng; ++i) {
      uint64_t elem_h = 0;
      if ((null_mask & (1U << i)) == 0U && ktypes[i] == VT::kVarChar &&
          !IsInlineString(kvals[i])) {
        elem_h = HashBytes64(strs[i]);
      } else {
        elem_h = HashInt64(kvals[i]);
      }
      h = HashCombine64(h, elem_h);
    }
    return HashUint64(h);
  }

  [[nodiscard]] uint64_t MixStoredKey(size_t gid) const noexcept {
    const int64_t* kv = &keys[gid * ng];
    const uint16_t nm = key_nulls[gid];
    if (!has_varchar_key) {
      return MixKey(kv, nm, ng);
    }
    uint64_t h = 0x9e3779b97f4a7c15ULL ^ nm;
    for (size_t i = 0; i < ng; ++i) {
      uint64_t elem_h = 0;
      if ((nm & (1U << i)) == 0U && key_types[i] == VT::kVarChar &&
          !IsInlineString(kv[i])) {
        elem_h = HashBytes64(UnpackArenaString(kv[i]));
      } else {
        elem_h = HashInt64(kv[i]);
      }
      h = HashCombine64(h, elem_h);
    }
    return HashUint64(h);
  }

  [[nodiscard]] uint64_t HashGroupKeyForPartition(size_t g) const noexcept {
    return HashUint64(MixStoredKey(g));
  }

  void ReserveGroups(size_t expected) {
    if (expected > num_groups) {
      keys.reserve(expected * ng);
      key_nulls.reserve(expected);
      key_hashes.reserve(expected);
      state_words.reserve(expected *
                          (state_layout.record_bytes / sizeof(uint64_t)));
    }
    if (dense_active) {
      return;
    }
    const size_t cap = HashCapacityForGroups(expected);
    if (cap > buckets.size()) {
      Rehash(cap);
    }
  }

  [[nodiscard]] static constexpr uint16_t HashSalt(uint64_t hash) noexcept {
    return HashSpec::Salt16(hash);
  }

  void Rehash(size_t new_cap) {
    std::vector<BucketEntry> next(new_cap);
    const size_t mask = new_cap - 1;
    for (uint32_t gid = 0; gid < static_cast<uint32_t>(num_groups); ++gid) {
      const uint64_t h = key_hashes[gid];
      size_t idx = HashSpec::Bucket(h, mask);
      while (next[idx].gid != kEmptyBucket) {
        idx = (idx + 1) & mask;
      }
      next[idx] = BucketEntry{gid, HashSalt(h), 0};
    }
    buckets.swap(next);
  }

  [[nodiscard]] size_t ProbeBucketIndex(
      const int64_t* kvals, uint16_t null_mask, uint64_t hash,
      const std::string_view* strs = nullptr) const noexcept {
    const size_t mask = buckets.size() - 1;
    const uint16_t salt = HashSalt(hash);
    size_t idx = HashSpec::Bucket(hash, mask);
    while (buckets[idx].gid != kEmptyBucket &&
           (buckets[idx].salt != salt ||
            !KeysMatch(buckets[idx].gid, kvals, null_mask, strs))) {
      idx = (idx + 1) & mask;
    }
    return idx;
  }

  struct Lookup {
    size_t bucket;
    uint32_t gid;
  };

  [[nodiscard]] Lookup Locate(const int64_t* kvals, uint16_t null_mask,
                              uint64_t hash,
                              const std::string_view* strs) const noexcept {
    if (buckets.empty()) return {0, kEmptyBucket};
    const size_t idx = ProbeBucketIndex(kvals, null_mask, hash, strs);
    return {idx, buckets[idx].gid};
  }

  [[nodiscard]] size_t NextRehashDeltaBytes() const noexcept {
    if (dense_active) {
      return 0;
    }
    if ((num_groups + 1) * 10 < buckets.size() * 7) {
      return 0;
    }
    const size_t next_cap = buckets.empty() ? 16 : buckets.size() * 2;
    return (next_cap - buckets.size()) * kBucketEntryBytes;
  }

  [[nodiscard]] bool KeysMatch(
      uint32_t gid, const int64_t* kvals, uint16_t null_mask,
      const std::string_view* strs = nullptr) const noexcept {
    if (key_nulls[gid] != null_mask) {
      return false;
    }
    const int64_t* stored = &keys[gid * ng];
    if (!has_varchar_key) {
      if (ng == 1) {
        return stored[0] == kvals[0];
      }
      for (size_t i = 0; i < ng; ++i) {
        if (stored[i] != kvals[i]) {
          return false;
        }
      }
      return true;
    }
    for (size_t i = 0; i < ng; ++i) {
      if ((null_mask & (1U << i)) != 0U) {
        continue;
      }
      if (key_types[i] == VT::kVarChar) {
        const bool s_inl = IsInlineString(stored[i]);
        const bool p_inl = IsInlineString(kvals[i]);
        if (s_inl != p_inl) {
          return false;
        }
        if (s_inl) {
          if (stored[i] != kvals[i]) {
            return false;
          }
        } else if (UnpackArenaString(stored[i]) != strs[i]) {
          return false;
        }
      } else if (stored[i] != kvals[i]) {
        return false;
      }
    }
    return true;
  }

  uint32_t FindOrInsertWithHash(const int64_t* kvals, uint16_t null_mask,
                                uint64_t hash, bool* inserted,
                                const std::string_view* strs = nullptr) {
    const auto hit = Locate(kvals, null_mask, hash, strs);
    *inserted = hit.gid == kEmptyBucket;
    if (!*inserted) return hit.gid;
    return InsertMissing(hit.bucket, kvals, null_mask, hash, strs);
  }

  // The probe and publication are separated by the memory grant. Only
  // growth or a partition flush (which clears buckets) invalidates the
  // vacant position. After either, the key is still known to be absent.
  uint32_t InsertMissing(size_t idx, const int64_t* kvals, uint16_t null_mask,
                         uint64_t hash, const std::string_view* strs) {
    // Consume drains a full prefix and Finalize bounds all worker inputs.
    assert(PipelineGroupTable::FitsGroupIds(num_groups, 1));
    if ((num_groups + 1) * 10 >= buckets.size() * 7) {
      Rehash(buckets.empty() ? 16 : buckets.size() * 2);
      idx = ProbeBucketIndex(kvals, null_mask, hash, strs);
    }
    const auto gid = static_cast<uint32_t>(num_groups++);
    for (size_t i = 0; i < ng; ++i) {
      if (has_varchar_key && (null_mask & (1U << i)) == 0U &&
          key_types[i] == VT::kVarChar && !IsInlineString(kvals[i])) {
        keys.push_back(InternString(strs[i]));
      } else {
        keys.push_back(kvals[i]);
      }
    }
    key_nulls.push_back(null_mask);
    key_hashes.push_back(hash);
    ResizeGroups(num_groups);
    buckets[idx] = BucketEntry{gid, HashSalt(hash), 0};
    return gid;
  }

  uint32_t FindOrInsert(const int64_t* kvals, uint16_t null_mask,
                        bool* inserted,
                        const std::string_view* strs = nullptr) {
    if (dense_active) {
      bool in_domain = false;
      const uint32_t existing = DenseFind(kvals, null_mask, &in_domain);
      if (existing != kEmptyBucket) {
        *inserted = false;
        return existing;
      }
      if (in_domain) {
        *inserted = true;
        return DenseInsertInDomain(kvals, null_mask);
      }
      DemoteDenseToHash(/*extra_reserve=*/1);
    }
    const uint64_t h =
        has_varchar_key
            ? MixKeyWithStrings(kvals, strs, null_mask, ng, key_types.data())
            : MixKey(kvals, null_mask, ng);
    return FindOrInsertWithHash(kvals, null_mask, h, inserted, strs);
  }

  [[nodiscard]] static int64_t CanonicalDoubleKeyBits(double d) noexcept {
    if (std::isnan(d)) {
      return static_cast<int64_t>(0x7ff8000000000000ULL);
    }
    if (d == 0.0) {
      return 0;
    }
    return std::bit_cast<int64_t>(d);
  }

  [[nodiscard]] Value KeyValueAt(size_t g, size_t k) const {
    if ((key_nulls[g] & (1U << k)) != 0U) {
      return {};
    }
    const int64_t raw = keys[(g * ng) + k];
    if (key_types[k] == VT::kVarChar) {
      std::array<char, 8> buf{};
      return Value(std::string(StoredStringView(raw, &buf)));
    }
    if (key_types[k] == VT::kDouble) {
      return Value(std::bit_cast<double>(raw));
    }
    return BoxIntLikeValue(key_types[k], raw);
  }

  StatusOr<Value> FinishSlotValue(const AggregateExpression* agg,
                                  const uint8_t* rec,
                                  const AggFieldLayout& f) const {
    if (agg == nullptr) {
      return Value();
    }
    const uint8_t kind = GetKind(rec, f);
    const int64_t count = GetEffectiveCount(rec, f, kind);
    const PartialAggMode pmode = agg->GetPartialMode();
    if ((pmode == PartialAggMode::kPartial ||
         pmode == PartialAggMode::kCombine) &&
        (agg->GetType() == AT::kSum || agg->GetType() == AT::kAvg)) {
      if (count == 0 || kind == kKindEmpty) {
        return Value();
      }
      const platform::Int128 int_total =
          (kind == kKindInt64 || kind == kKindUInt64)
              ? AggStateLayout::LoadInt128(rec, f)
              : platform::Int128{0};
      const double f64 = kind == kKindDouble ? LoadDouble(rec, f) : 0.0;
      const ExactF64Sum* exact =
          kind == kKindExact ? LoadExact(rec, f) : nullptr;
      const relational_detail::WideNumericSum* wide_num =
          kind == kKindWideNumeric ? LoadWideNumeric(rec, f) : nullptr;
      relational_detail::WideNumericSum dec64_wide;
      uint8_t dec_kind = kind;
      Numeric128 dec_val = Numeric128::Zero(0);
      if (kind == kKindDec64) {
        auto num_or = LoadNumericValue(rec, f, kind);
        if (num_or.HasValue()) {
          dec_val = num_or.Value();
          dec_kind = kKindDec128;
        } else {
          dec64_wide = LoadAsWideNumeric(rec, f, kind);
          wide_num = &dec64_wide;
          dec_kind = kKindWideNumeric;
        }
      } else if (kind == kKindDec128) {
        dec_val = Numeric128::FromRaw(
            AggStateLayout::LoadI64(rec, f.high_offset),
            static_cast<uint64_t>(AggStateLayout::LoadI64(rec, f.value_offset)),
            LoadScale(rec, f));
      }
      std::string bytes;
      RETURN_IF_FAIL(SerializePartialFields(agg, dec_kind, count, int_total,
                                            f64, exact, &bytes, dec_val,
                                            wide_num));
      return Value::Bytes(std::move(bytes));
    }
    switch (agg->GetType()) {
      case AT::kCount:
        return Value(count);
      case AT::kAvg:
        if (count == 0) {
          return Value();
        }
        if (IsNumericKind(kind)) {
          ASSIGN_OR_RETURN(Numeric128, num, LoadNumericValue(rec, f, kind));
          ASSIGN_OR_RETURN(
              Numeric128, avg,
              Numeric128::Divide(num, Numeric128::FromInt64(count, 0)));
          return Value::Numeric(avg);
        }
        return Value(SlotAverage(rec, f, kind, count));
      case AT::kSum:
        if (count == 0 || kind == kKindEmpty) {
          return Value();
        }
        if (kind == kKindInt64) {
          return relational_detail::FinalizeInt64Sum(
              AggStateLayout::LoadInt128(rec, f));
        }
        if (kind == kKindUInt64) {
          const platform::UInt128 u = LoadUInt128(rec, f);
          if (u > platform::UInt128{UINT64_MAX}) {
            return StatusError(SC::kIsInfinity, "uint64 overflow in SUM");
          }
          return Value(static_cast<int64_t>(static_cast<uint64_t>(u)))
              .WithUnsigned();
        }
        if (IsNumericKind(kind)) {
          ASSIGN_OR_RETURN(Numeric128, num, LoadNumericValue(rec, f, kind));
          return Value::Numeric(num);
        }
        if (kind == kKindDouble) {
          return Value(LoadDouble(rec, f));
        }
        if (!LoadExact(rec, f)->InfiniteInput() &&
            std::isinf(LoadExact(rec, f)->Round())) {
          return StatusError(SC::kIsInfinity,
                             "SUM overflow: result is infinite");
        }
        return Value(LoadExact(rec, f)->Round());
      case AT::kAnyValue:
        if (kind == kKindEmpty) {
          return Value();
        }
        if (kind == kKindVarChar) {
          std::array<char, 8> sbuf{};
          return Value(std::string(StoredStringView(
              AggStateLayout::LoadI64(rec, f.value_offset), &sbuf)));
        }
        if (kind == kKindTimestamp) {
          return Value::Timestamp(LoadTimestampRaw(rec, f));
        }
        if (kind == kKindDatetime) {
          return Value::Datetime(LoadTimestampRaw(rec, f));
        }
        [[fallthrough]];
      case AT::kMin:
      case AT::kMax:
        if (kind == kKindNan) {
          return Value(std::numeric_limits<double>::quiet_NaN());
        }
        if (count == 0 || kind == kKindEmpty) {
          return Value();
        }
        if (kind == kKindDec128) {
          return Value::Numeric(
              Numeric128::FromRaw(AggStateLayout::LoadI64(rec, f.high_offset),
                                  static_cast<uint64_t>(AggStateLayout::LoadI64(
                                      rec, f.value_offset)),
                                  LoadScale(rec, f)));
        }
        if (kind == kKindUInt64) {
          return Value(AggStateLayout::LoadI64(rec, f.value_offset))
              .WithUnsigned();
        }
        if (kind == kKindDate) {
          return Value::DateFromDays(
              AggStateLayout::LoadI64(rec, f.value_offset));
        }
        if (kind == kKindTime) {
          return Value::TimeFromNanos(
              AggStateLayout::LoadI64(rec, f.value_offset));
        }
        if (kind == kKindInt64) {
          return Value(AggStateLayout::LoadI64(rec, f.value_offset));
        }
        return Value(LoadDouble(rec, f));
      default:
        return StatusError(SC::kInvalidArgument,
                           "unsupported compact aggregate finish");
    }
  }

  void AddDoubleExactLazy(uint8_t* rec, const AggFieldLayout& f, double x) {
    const uint8_t kind = GetKind(rec, f);
    if (kind == kKindEmpty) {
      if (std::isfinite(x)) {
        StoreDouble(rec, f, x);
        SetKind(rec, f, kKindDouble);
      } else {
        auto& sum = sums.emplace_back();
        sum.Add(x);
        StoreExact(rec, f, &sum);
        SetKind(rec, f, kKindExact);
      }
      if (f.has_count) AggStateLayout::StoreI64(rec, f.count_offset, 1);
      return;
    }
    if (kind == kKindDouble) {
      const double cur = LoadDouble(rec, f);
      double out = 0.0;
      if (ExactF64Sum::TryInlineAdd(cur, x, &out)) {
        StoreDouble(rec, f, out);
      } else {
        auto& sum = sums.emplace_back();
        sum.Add(cur);
        sum.Add(x);
        StoreExact(rec, f, &sum);
        SetKind(rec, f, kKindExact);
      }
      if (f.has_count) {
        AggStateLayout::StoreI64(
            rec, f.count_offset,
            AggStateLayout::LoadI64(rec, f.count_offset) + 1);
      }
      return;
    }
    LoadExact(rec, f)->Add(x);
    if (f.has_count) {
      AggStateLayout::StoreI64(
          rec, f.count_offset,
          AggStateLayout::LoadI64(rec, f.count_offset) + 1);
    }
  }

  Status StageDoubleWindowK5b(const AggregateInputView& col, size_t n,
                              bool has_nulls,
                              std::span<const uint32_t> selected,
                              const uint8_t* rec, const AggFieldLayout& f,
                              ExactF64Sum* local_out,
                              int64_t* added_len_out) const {
    int window_base = kDefaultK5bWindowBase;
    uint8_t oow_streak = 0;
    bool window_initialized = false;
    *added_len_out = 0;
    const int64_t prev_count =
        f.has_count ? AggStateLayout::LoadI64(rec, f.count_offset) : 0;
    return ForEachDoubleTileK5b(
        col, n, has_nulls, selected,
        [&](size_t len, auto&& get_bits) -> Status {
          if (f.has_count) {
            RETURN_IF_FAIL(CheckAggregateCount(prev_count + *added_len_out,
                                               static_cast<uint32_t>(len)));
          }
          if (!window_initialized) {
            window_base = InitialK5bWindowBase(*local_out, len, get_bits);
            window_initialized = true;
          }
          RETURN_IF_FAIL(AccumulateDoubleTileK5b(local_out, len, get_bits,
                                                 &window_base, &oow_streak));
          *added_len_out += static_cast<int64_t>(len);
          return Status::kSuccess;
        });
  }

  Status MergeSlot(const AggregateExpression* agg, uint8_t* dst_rec,
                   const AggFieldLayout& df, const CompactState& other,
                   const uint8_t* src_rec, const AggFieldLayout& sf) {
    if (agg == nullptr) {
      return Status::kSuccess;
    }
    const uint8_t sk = other.GetKind(src_rec, sf);
    const int64_t src_cnt = other.GetEffectiveCount(src_rec, sf, sk);
    const uint8_t dk = GetKind(dst_rec, df);
    const int64_t dst_cnt =
        df.has_count ? AggStateLayout::LoadI64(dst_rec, df.count_offset) : 0;
    if (df.has_count && (src_cnt < 0 || dst_cnt > INT64_MAX - src_cnt))
      return StatusError(SC::kIsInfinity, "aggregate count overflow");
    const AggregationType t = agg->GetType();
    if (t == AT::kCount) {
      AggStateLayout::StoreI64(dst_rec, df.count_offset, dst_cnt + src_cnt);
      return Status::kSuccess;
    }
    if (sk == kKindEmpty && src_cnt == 0) {
      return Status::kSuccess;
    }
    if (t == AT::kAnyValue) {
      if (sk == kKindEmpty || dk != kKindEmpty) {
        return Status::kSuccess;
      }
      if (sk == kKindVarChar) {
        const int64_t handle =
            AggStateLayout::LoadI64(src_rec, sf.value_offset);
        if (IsInlineString(handle)) {
          AggStateLayout::StoreI64(dst_rec, df.value_offset, handle);
        } else {
          ASSIGN_OR_RETURN(
              int64_t, dst_handle,
              InternAggStringChecked(other.UnpackArenaString(handle)));
          AggStateLayout::StoreI64(dst_rec, df.value_offset, dst_handle);
        }
      } else if (sk == kKindTimestamp || sk == kKindDatetime) {
        if (!df.has_high || !sf.has_high) return Status::kCorrupt;
        StoreTimestampRaw(dst_rec, df, LoadTimestampRaw(src_rec, sf));
      } else if (sk == kKindDec128) {
        if (!df.has_value || !sf.has_value || !df.has_high || !sf.has_high ||
            !df.has_scale || !sf.has_scale) {
          return Status::kCorrupt;
        }
        AggStateLayout::StoreI64(
            dst_rec, df.value_offset,
            AggStateLayout::LoadI64(src_rec, sf.value_offset));
        AggStateLayout::StoreI64(
            dst_rec, df.high_offset,
            AggStateLayout::LoadI64(src_rec, sf.high_offset));
        StoreScale(dst_rec, df, LoadScale(src_rec, sf));
      } else if (df.has_value && sf.has_value) {
        AggStateLayout::StoreI64(
            dst_rec, df.value_offset,
            AggStateLayout::LoadI64(src_rec, sf.value_offset));
      }
      SetKind(dst_rec, df, sk);
      if (df.has_count) {
        AggStateLayout::StoreI64(dst_rec, df.count_offset, 1);
      }
      return Status::kSuccess;
    }
    // Workers can latch different input types for a dynamically typed
    // column. Preserve the low integer bits until after cancellation.
    const bool mixed_avg =
        t == AT::kAvg && ((dk == kKindInt64 && sk == kKindDouble) ||
                          (sk == kKindInt64 && dk == kKindDouble));
    if (sk == kKindExact || dk == kKindExact || mixed_avg) {
      if (dk == kKindEmpty && sk == kKindExact) {
        auto& sum = sums.emplace_back(*LoadExact(src_rec, sf));
        StoreExact(dst_rec, df, &sum);
        SetKind(dst_rec, df, kKindExact);
        if (df.has_count) {
          AggStateLayout::StoreI64(dst_rec, df.count_offset, dst_cnt + src_cnt);
        }
        return Status::kSuccess;
      }
      ExactF64Sum* dst_exact = nullptr;
      if (dk != kKindExact) {
        dst_exact = &sums.emplace_back();
        if (dk == kKindInt64) {
          const auto total = AggStateLayout::LoadInt128(dst_rec, df);
          if (t == AT::kAvg)
            relational_detail::AddInt128ToExactSum(*dst_exact, total);
          else
            dst_exact->Add(static_cast<double>(total));
        } else if (dk == kKindDouble) {
          dst_exact->Add(LoadDouble(dst_rec, df));
        }
        StoreExact(dst_rec, df, dst_exact);
        SetKind(dst_rec, df, kKindExact);
      } else {
        dst_exact = LoadExact(dst_rec, df);
      }
      if (sk == kKindExact) {
        dst_exact->Merge(*LoadExact(src_rec, sf));
      } else if (sk == kKindDouble) {
        dst_exact->Add(LoadDouble(src_rec, sf));
      } else {
        const auto total = AggStateLayout::LoadInt128(src_rec, sf);
        if (t == AT::kAvg)
          relational_detail::AddInt128ToExactSum(*dst_exact, total);
        else
          dst_exact->Add(static_cast<double>(total));
      }
      if (df.has_count) {
        AggStateLayout::StoreI64(dst_rec, df.count_offset, dst_cnt + src_cnt);
      }
      return Status::kSuccess;
    }
    const bool allow_wide_defer =
        agg->GetPartialMode() != PartialAggMode::kNone;
    if (dk == kKindEmpty && dst_cnt == 0) {
      if (sk == kKindWideNumeric) {
        if (!allow_wide_defer) {
          ASSIGN_OR_RETURN(Numeric128, narrow,
                           LoadWideNumeric(src_rec, sf)->ToNumeric128());
          StoreNumericRaw(dst_rec, df, narrow);
          SetKind(dst_rec, df, kKindDec128);
          if (df.has_count) {
            AggStateLayout::StoreI64(dst_rec, df.count_offset, src_cnt);
          }
          return Status::kSuccess;
        }
        relational_detail::WideNumericSum* w = nullptr;
        try {
          w = &wide_numerics.emplace_back(*LoadWideNumeric(src_rec, sf));
        } catch (const std::bad_alloc&) {
          return Status::kMemoryLimitExceeded;
        }
        StoreWideNumeric(dst_rec, df, w);
      } else {
        if (df.has_value && sf.has_value) {
          AggStateLayout::StoreI64(
              dst_rec, df.value_offset,
              AggStateLayout::LoadI64(src_rec, sf.value_offset));
        }
        if (df.has_high && sf.has_high) {
          AggStateLayout::StoreI64(
              dst_rec, df.high_offset,
              AggStateLayout::LoadI64(src_rec, sf.high_offset));
        }
        if (df.has_scale && sf.has_scale) {
          StoreScale(dst_rec, df, LoadScale(src_rec, sf));
        }
      }
      if (df.has_count) {
        AggStateLayout::StoreI64(dst_rec, df.count_offset, src_cnt);
      }
      SetKind(dst_rec, df, sk);
      return Status::kSuccess;
    }
    switch (t) {
      case AT::kSum:
      case AT::kAvg:
        if (IsNumericKind(dk) || IsNumericKind(sk)) {
          if (dk == kKindDec64 && sk == kKindDec64 &&
              LoadScale(dst_rec, df) == LoadScale(src_rec, sf)) {
            const platform::Int128 a = AggStateLayout::LoadInt128(dst_rec, df);
            const platform::Int128 b = AggStateLayout::LoadInt128(src_rec, sf);
            platform::Int128 next = 0;
            if (!__builtin_add_overflow(a, b, &next)) {
              if (!allow_wide_defer && ExceedsNumericBound(next)) {
                return StatusError(SC::kInvalidArgument,
                                   "NUMERIC overflow in addition");
              }
              AggStateLayout::StoreInt128(dst_rec, df, next);
              if (df.has_count) {
                AggStateLayout::StoreI64(dst_rec, df.count_offset,
                                         dst_cnt + src_cnt);
              }
              return Status::kSuccess;
            }
          }
          if (dk == kKindDec128 && sk == kKindDec128) {
            const Numeric128 dn = Numeric128::FromRaw(
                AggStateLayout::LoadI64(dst_rec, df.high_offset),
                static_cast<uint64_t>(
                    AggStateLayout::LoadI64(dst_rec, df.value_offset)),
                LoadScale(dst_rec, df));
            const Numeric128 sn = Numeric128::FromRaw(
                AggStateLayout::LoadI64(src_rec, sf.high_offset),
                static_cast<uint64_t>(
                    AggStateLayout::LoadI64(src_rec, sf.value_offset)),
                LoadScale(src_rec, sf));
            const auto sum = Numeric128::Add(dn, sn);
            if (sum.HasValue()) {
              StoreNumericRaw(dst_rec, df, sum.Value());
              if (df.has_count) {
                AggStateLayout::StoreI64(dst_rec, df.count_offset,
                                         dst_cnt + src_cnt);
              }
              return Status::kSuccess;
            }
            if (!allow_wide_defer) return sum.GetStatus();
          }
          RETURN_IF_FAIL(AddWideNumericInto(dst_rec, df, dk,
                                            LoadAsWideNumeric(src_rec, sf, sk),
                                            allow_wide_defer));
          if (df.has_count) {
            AggStateLayout::StoreI64(dst_rec, df.count_offset,
                                     dst_cnt + src_cnt);
          }
          return Status::kSuccess;
        }
        if (dk == kKindUInt64 && sk == kKindUInt64) {
          const platform::UInt128 next =
              LoadUInt128(dst_rec, df) + LoadUInt128(src_rec, sf);
          const PartialAggMode pmode = agg->GetPartialMode();
          if (t == AT::kSum && pmode != PartialAggMode::kPartial &&
              pmode != PartialAggMode::kCombine &&
              next > platform::UInt128{UINT64_MAX}) {
            return StatusError(SC::kIsInfinity, "uint64 overflow in SUM");
          }
          StoreUInt128(dst_rec, df, next);
          if (df.has_count) {
            AggStateLayout::StoreI64(dst_rec, df.count_offset,
                                     dst_cnt + src_cnt);
          }
          return Status::kSuccess;
        }
        if (dk == kKindDouble || sk == kKindDouble) {
          const double dval =
              (dk == kKindDouble)
                  ? LoadDouble(dst_rec, df)
                  : static_cast<double>(
                        AggStateLayout::LoadInt128(dst_rec, df));
          const double sval =
              (sk == kKindDouble)
                  ? LoadDouble(src_rec, sf)
                  : static_cast<double>(
                        AggStateLayout::LoadInt128(src_rec, sf));
          double out = 0.0;
          if (ExactF64Sum::TryInlineAdd(dval, sval, &out)) {
            StoreDouble(dst_rec, df, out);
            SetKind(dst_rec, df, kKindDouble);
          } else {
            auto& sum = sums.emplace_back();
            sum.Add(dval);
            sum.Add(sval);
            StoreExact(dst_rec, df, &sum);
            SetKind(dst_rec, df, kKindExact);
          }
          if (df.has_count) {
            AggStateLayout::StoreI64(dst_rec, df.count_offset,
                                     dst_cnt + src_cnt);
          }
          return Status::kSuccess;
        }
        AggStateLayout::StoreInt128(
            dst_rec, df,
            AggStateLayout::LoadInt128(dst_rec, df) +
                AggStateLayout::LoadInt128(src_rec, sf));
        if (df.has_count) {
          AggStateLayout::StoreI64(dst_rec, df.count_offset, dst_cnt + src_cnt);
        }
        return Status::kSuccess;
      case AT::kMin:
      case AT::kMax: {
        const bool is_min = (t == AT::kMin);
        if (dk == kKindNan || sk == kKindNan) {
          SetKind(dst_rec, df, kKindNan);
          if (df.has_count) {
            AggStateLayout::StoreI64(dst_rec, df.count_offset,
                                     dst_cnt + src_cnt);
          }
          return Status::kSuccess;
        }
        if (dk == kKindDec128 && sk == kKindDec128) {
          const Numeric128 dn = Numeric128::FromRaw(
              AggStateLayout::LoadI64(dst_rec, df.high_offset),
              static_cast<uint64_t>(
                  AggStateLayout::LoadI64(dst_rec, df.value_offset)),
              LoadScale(dst_rec, df));
          const Numeric128 sn = Numeric128::FromRaw(
              AggStateLayout::LoadI64(src_rec, sf.high_offset),
              static_cast<uint64_t>(
                  AggStateLayout::LoadI64(src_rec, sf.value_offset)),
              LoadScale(src_rec, sf));
          const int cmp = Numeric128::Compare(sn, dn);
          if (is_min ? (cmp < 0) : (cmp > 0)) {
            StoreNumericRaw(dst_rec, df, sn);
          }
          if (df.has_count) {
            AggStateLayout::StoreI64(dst_rec, df.count_offset,
                                     dst_cnt + src_cnt);
          }
          return Status::kSuccess;
        }
        if (dk == kKindUInt64 && sk == kKindUInt64) {
          const auto dv = static_cast<uint64_t>(
              AggStateLayout::LoadI64(dst_rec, df.value_offset));
          const auto sv = static_cast<uint64_t>(
              AggStateLayout::LoadI64(src_rec, sf.value_offset));
          if (is_min ? (sv < dv) : (sv > dv)) {
            AggStateLayout::StoreI64(dst_rec, df.value_offset,
                                     static_cast<int64_t>(sv));
          }
          if (df.has_count) {
            AggStateLayout::StoreI64(dst_rec, df.count_offset,
                                     dst_cnt + src_cnt);
          }
          return Status::kSuccess;
        }
        if (IsIntLikeKind(dk) && dk == sk) {
          const int64_t dv = AggStateLayout::LoadI64(dst_rec, df.value_offset);
          const int64_t sv = AggStateLayout::LoadI64(src_rec, sf.value_offset);
          if (is_min ? (sv < dv) : (sv > dv)) {
            AggStateLayout::StoreI64(dst_rec, df.value_offset, sv);
          }
          if (df.has_count) {
            AggStateLayout::StoreI64(dst_rec, df.count_offset,
                                     dst_cnt + src_cnt);
          }
          return Status::kSuccess;
        }
        const double dval = (dk == kKindDouble)
                                ? LoadDouble(dst_rec, df)
                                : static_cast<double>(AggStateLayout::LoadI64(
                                      dst_rec, df.value_offset));
        const double sval = (sk == kKindDouble)
                                ? LoadDouble(src_rec, sf)
                                : static_cast<double>(AggStateLayout::LoadI64(
                                      src_rec, sf.value_offset));
        StoreDouble(dst_rec, df,
                    is_min ? std::min(dval, sval) : std::max(dval, sval));
        if (df.has_count) {
          AggStateLayout::StoreI64(dst_rec, df.count_offset, dst_cnt + src_cnt);
        }
        SetKind(dst_rec, df, kKindDouble);
        return Status::kSuccess;
      }
      default:
        return StatusError(SC::kInvalidArgument,
                           "unsupported compact aggregate merge");
    }
  }

  Status MergeGroupSlots(const CompactState& other, size_t src_gid,
                         uint32_t dst_gid,
                         const std::vector<const AggregateExpression*>& aggs) {
    const auto width = layout.updates.size();
    uint8_t* dst_rec = GroupPtr(dst_gid);
    const uint8_t* src_rec = other.GroupPtr(src_gid);
    for (size_t i = 0; i < width; ++i) {
      RETURN_IF_FAIL(MergeSlot(aggs[layout.updates[i]], dst_rec,
                               state_layout.fields[i], other, src_rec,
                               other.state_layout.fields[i]));
    }
    return Status::kSuccess;
  }

  void AdoptKeyTypes(const CompactState& other) noexcept {
    for (size_t k = 0; k < ng; ++k) {
      if (key_types[k] == VT::kNull) {
        key_types[k] = other.key_types[k];
      }
    }
    if (other.has_varchar_key) {
      has_varchar_key = true;
    }
  }

  static constexpr size_t kMaxCompactKeys = 16;

  void ExtractOtherStrings(
      const CompactState& other, size_t src_gid,
      std::array<std::string_view, kMaxCompactKeys>* out_strs) const noexcept {
    if (!other.has_varchar_key) {
      return;
    }
    const int64_t* kv = &other.keys[src_gid * ng];
    const uint16_t nm = other.key_nulls[src_gid];
    for (size_t k = 0; k < ng; ++k) {
      if ((nm & (1U << k)) == 0U && other.key_types[k] == VT::kVarChar &&
          !IsInlineString(kv[k])) {
        (*out_strs)[k] = other.UnpackArenaString(kv[k]);
      }
    }
  }

  // A refusal leaves this source group untouched for the spill suffix.
  // Parallel partitions have already reserved their entire working set.
  template <class Reserve>
  StatusOr<bool> TryMergeGroup(
      const CompactState& other, size_t src_gid,
      const std::vector<const AggregateExpression*>& aggs, Reserve reserve) {
    AdoptKeyTypes(other);
    std::array<std::string_view, kMaxCompactKeys> src_strs{};
    ExtractOtherStrings(other, src_gid, &src_strs);
    const auto* strings = has_varchar_key ? src_strs.data() : nullptr;
    const auto* key = &other.keys[src_gid * ng];
    const auto mask = other.key_nulls[src_gid];
    const auto hash = other.key_hashes[src_gid];
    bool in_domain = false;
    const auto hit = dense_active ? Lookup{0, DenseFind(key, mask, &in_domain)}
                                  : Locate(key, mask, hash, strings);
    uint32_t dst = hit.gid;
    if (dst == kEmptyBucket) {
      const bool demote = dense_active && !in_domain;
      size_t growth =
          demote ? HashCapacityForGroups(num_groups + 1) * kBucketEntryBytes
                 : NextRehashDeltaBytes();
      if (strings)
        for (size_t c = 0; c < ng; ++c) growth += strings[c].size();
      const size_t released = dense_gids.size() * kDenseSlotBytes;
      if (!reserve(growth, demote ? released : 0)) return false;
      if (in_domain) {
        dst = DenseInsertInDomain(key, mask);
      } else {
        size_t bucket = hit.bucket;
        if (demote) {
          DemoteDenseToHash(1);
          bucket = ProbeBucketIndex(key, mask, hash, strings);
        }
        dst = InsertMissing(bucket, key, mask, hash, strings);
      }
    }
    RETURN_IF_FAIL(MergeGroupSlots(other, src_gid, dst, aggs));
    return true;
  }

  static Status SerializePartialFields(
      const AggregateExpression* agg, uint8_t kind, int64_t count,
      platform::Int128 int_total, double f64, const ExactF64Sum* exact,
      std::string* dst, Numeric128 numeric_val = Numeric128::Zero(0),
      const relational_detail::WideNumericSum* wide_num = nullptr) {
    if (agg == nullptr) {
      return Status::kSuccess;
    }
    auto append_pod = [dst](const auto& pod) {
      dst->append(reinterpret_cast<const char*>(&pod), sizeof(pod));
    };
    switch (agg->GetType()) {
      case AT::kCount:
        append_pod(count);
        return Status::kSuccess;
      case AT::kSum:
      case AT::kAvg: {
        const bool is_avg = (agg->GetType() == AT::kAvg);
        if (count == 0 || kind == kKindEmpty) {
          const int64_t zcnt = 0;
          const platform::Int128 ztot = 0;
          const uint8_t zflags = 0;
          append_pod(zcnt);
          append_pod(ztot);
          append_pod(zflags);
          return Status::kSuccess;
        }
        if (kind == kKindInt64) {
          const uint8_t flags = 0;
          append_pod(count);
          append_pod(int_total);
          append_pod(flags);
          return Status::kSuccess;
        }
        if (kind == kKindUInt64) {
          if (is_avg) {
            ExactF64Sum ex;
            try {
              relational_detail::AddInt128ToExactSum(ex, int_total);
            } catch (const std::bad_alloc&) {
              return Status::kMemoryLimitExceeded;
            }
            const platform::Int128 ztot = 0;
            const uint8_t flags = PartialSumAvgHeader::kFlagDouble |
                                  PartialSumAvgHeader::kFlagHasExact;
            append_pod(count);
            append_pod(ztot);
            append_pod(flags);
            ex.Append(dst);
            return Status::kSuccess;
          }
          const PartialAggMode pmode = agg->GetPartialMode();
          if (pmode != PartialAggMode::kPartial &&
              pmode != PartialAggMode::kCombine &&
              (int_total < 0 || int_total > platform::Int128{UINT64_MAX})) {
            return StatusError(SC::kIsInfinity, "uint64 overflow in SUM");
          }
          const uint8_t flags = PartialSumAvgHeader::kFlagUint64;
          append_pod(count);
          append_pod(int_total);
          append_pod(flags);
          return Status::kSuccess;
        }
        if (kind == kKindDec128) {
          const platform::Int128 ztot = 0;
          const uint8_t flags = PartialSumAvgHeader::kFlagNumeric;
          append_pod(count);
          append_pod(ztot);
          append_pod(flags);
          const int64_t hi = numeric_val.RawHi();
          const uint64_t lo = numeric_val.RawLo();
          const uint8_t sc = numeric_val.Scale();
          append_pod(hi);
          append_pod(lo);
          append_pod(sc);
          return Status::kSuccess;
        }
        if (kind == kKindWideNumeric && wide_num != nullptr) {
          const platform::Int128 ztot = 0;
          const uint8_t flags = PartialSumAvgHeader::kFlagNumeric |
                                PartialSumAvgHeader::kFlagWideNumeric;
          append_pod(count);
          append_pod(ztot);
          append_pod(flags);
          for (const uint64_t limb : wide_num->limbs) append_pod(limb);
          append_pod(wide_num->scale);
          const uint8_t neg_b = wide_num->neg ? 1U : 0U;
          append_pod(neg_b);
          return Status::kSuccess;
        }
        if (kind == kKindDouble) {
          ExactF64Sum ex;
          try {
            ex.Add(f64);
          } catch (const std::bad_alloc&) {
            return Status::kMemoryLimitExceeded;
          }
          const platform::Int128 ztot = 0;
          const uint8_t flags = static_cast<uint8_t>(
              PartialSumAvgHeader::kFlagDouble |
              PartialSumAvgHeader::kFlagHasExact |
              (!is_avg && std::isinf(f64)
                   ? PartialSumAvgHeader::kFlagInfiniteInput
                   : 0U));
          append_pod(count);
          append_pod(ztot);
          append_pod(flags);
          ex.Append(dst);
          return Status::kSuccess;
        }
        if (kind == kKindExact && exact != nullptr) {
          const platform::Int128 ztot = 0;
          const uint8_t flags = static_cast<uint8_t>(
              PartialSumAvgHeader::kFlagDouble |
              PartialSumAvgHeader::kFlagHasExact |
              (!is_avg && exact->InfiniteInput()
                   ? PartialSumAvgHeader::kFlagInfiniteInput
                   : 0U));
          append_pod(count);
          append_pod(ztot);
          append_pod(flags);
          exact->Append(dst);
          return Status::kSuccess;
        }
        return StatusError(SC::kCorrupt, "invalid compact SUM/AVG state kind");
      }
      case AT::kMin:
      case AT::kMax: {
        append_pod(count);
        append_pod(static_cast<uint8_t>(kind == kKindNan ? 1U : 0U));
        Value extreme;
        if (kind == kKindNan) {
          extreme = Value(std::numeric_limits<double>::quiet_NaN());
        } else if (count > 0 && kind != kKindEmpty) {
          if (kind == kKindDec128) {
            extreme = Value::Numeric(numeric_val);
          } else if (kind == kKindUInt64) {
            extreme = Value(static_cast<int64_t>(int_total)).WithUnsigned();
          } else if (kind == kKindDate) {
            extreme = Value::DateFromDays(static_cast<int64_t>(int_total));
          } else if (kind == kKindTime) {
            extreme = Value::TimeFromNanos(static_cast<int64_t>(int_total));
          } else if (kind == kKindInt64) {
            extreme = Value(static_cast<int64_t>(int_total));
          } else {
            extreme = Value(f64);
          }
        }
        return EncodeSpillValue(extreme, dst);
      }
      default:
        return StatusError(SC::kInvalidArgument,
                           "unsupported compact partial serialization");
    }
  }

  Status SerializeSlotPartial(const AggregateExpression* agg,
                              const uint8_t* rec, const AggFieldLayout& f,
                              std::string* dst) const {
    const uint8_t kind = GetKind(rec, f);
    if (agg != nullptr && agg->GetType() == AT::kAnyValue) {
      const uint8_t saw = kind != kKindEmpty ? 1U : 0U;
      dst->push_back(static_cast<char>(saw));
      Value val;
      if (saw != 0U) {
        ASSIGN_OR_RETURN(Value, finished, FinishSlotValue(agg, rec, f));
        val = std::move(finished);
      }
      return EncodeSpillValue(val, dst);
    }
    const int64_t count = GetEffectiveCount(rec, f, kind);
    const platform::Int128 int_total =
        f.has_high
            ? AggStateLayout::LoadInt128(rec, f)
            : (f.has_value ? static_cast<platform::Int128>(
                                 AggStateLayout::LoadI64(rec, f.value_offset))
                           : platform::Int128{0});
    const double f64 =
        (kind == kKindDouble && f.has_value) ? LoadDouble(rec, f) : 0.0;
    const ExactF64Sum* exact =
        (kind == kKindExact && f.has_value) ? LoadExact(rec, f) : nullptr;
    const relational_detail::WideNumericSum* wide_num =
        (kind == kKindWideNumeric && f.has_value) ? LoadWideNumeric(rec, f)
                                                  : nullptr;
    relational_detail::WideNumericSum dec64_wide;
    uint8_t out_kind = kind;
    Numeric128 dec_val = Numeric128::Zero(0);
    if (kind == kKindDec64) {
      auto num_or = LoadNumericValue(rec, f, kind);
      if (num_or.HasValue()) {
        dec_val = num_or.Value();
        out_kind = kKindDec128;
      } else {
        dec64_wide = LoadAsWideNumeric(rec, f, kind);
        wide_num = &dec64_wide;
        out_kind = kKindWideNumeric;
      }
    } else if (kind == kKindDec128) {
      dec_val = Numeric128::FromRaw(
          AggStateLayout::LoadI64(rec, f.high_offset),
          static_cast<uint64_t>(AggStateLayout::LoadI64(rec, f.value_offset)),
          LoadScale(rec, f));
    }
    return SerializePartialFields(agg, out_kind, count, int_total, f64, exact,
                                  dst, dec_val, wide_num);
  }

  StatusOr<Row> PackGroupPartial(
      size_t g, const std::vector<const AggregateExpression*>& aggs,
      std::string* blob) const {
    std::vector<Value> packed;
    packed.reserve(ng + layout.updates.size());
    for (size_t k = 0; k < ng; ++k) {
      packed.push_back(KeyValueAt(g, k));
    }
    const uint8_t* rec = GroupPtr(g);
    for (size_t a : layout.updates) {
      if (aggs[a] == nullptr) {
        packed.emplace_back();
        continue;
      }
      blob->clear();
      RETURN_IF_FAIL(SerializeSlotPartial(
          aggs[a], rec, state_layout.fields[SlotIndex(a)], blob));
      packed.emplace_back(std::move(*blob));
    }
    return Row(std::move(packed));
  }

  // Columnar partial-row batch writer for R12 bypass and FlushCompactInto
  // (MA-5): writes key words and serialized partial blobs directly into
  // contiguous buffers + TileArena without allocating per-row heap Rows or
  // std::strings, feeding RecursivePartitioner::AddTile (SwcPartitionScatter).
  struct PartialTileBatch {
    struct SpanRef {
      uint32_t off{0};
      uint32_t len{0};
    };
    struct KeyColBuf {
      VT type{VT::kNull};
      std::vector<int64_t> i64;
      std::vector<double> f64;
      std::vector<SpanRef> str_refs;
      std::vector<uint8_t> nulls;
      uint32_t null_count{0};
    };
    struct BlobColBuf {
      bool active{false};
      std::vector<SpanRef> refs;
    };

    const CompactState& state;
    const std::vector<const AggregateExpression*>& aggs;
    std::vector<KeyColBuf> key_cols;
    std::vector<BlobColBuf> blob_cols;
    std::string key_payload;
    std::string blob_payload;
    std::string scratch_blob;
    std::vector<uint64_t> hashes;
    TileArena arena;
    uint32_t count{0};
    std::optional<ExactF64Sum> exact_tmp;

    PartialTileBatch(const CompactState& s,
                     const std::vector<const AggregateExpression*>& a)
        : state(s),
          aggs(a),
          key_cols(s.ng),
          blob_cols(s.layout.updates.size()),
          arena(MakePipelineWireArena()) {
      for (size_t k = 0; k < s.ng; ++k) {
        key_cols[k].type = s.key_types[k];
      }
      for (size_t i = 0; i < s.layout.updates.size(); ++i) {
        const size_t idx = s.layout.updates[i];
        blob_cols[i].active = (idx < a.size() && a[idx] != nullptr);
      }
    }

    [[nodiscard]] bool Empty() const noexcept { return count == 0; }

    [[nodiscard]] StatusOr<uint64_t> AppendKeyAndHash(
        const int64_t* kvals, const std::string_view* kstrs,
        uint16_t null_mask) {
      std::array<char, 8> inline_buf{};
      uint64_t h = 0x9e3779b97f4a7c15ULL;
      for (size_t k = 0; k < state.ng; ++k) {
        KeyColBuf& col = key_cols[k];
        if ((null_mask & (1U << k)) != 0U) {
          col.nulls.push_back(1U);
          ++col.null_count;
          if (col.type == VT::kDouble) {
            col.f64.push_back(0.0);
          } else if (col.type == VT::kVarChar) {
            col.str_refs.push_back({});
          } else {
            col.i64.push_back(0);
          }
          h = HashCombine64(h, 0x9e3779b97f4a7c15ULL);
          continue;
        }
        col.nulls.push_back(0U);
        if (col.type == VT::kVarChar) {
          const std::string_view sv =
              CompactState::IsInlineString(kvals[k])
                  ? CompactState::UnpackInlineString(kvals[k], &inline_buf)
                  : kstrs[k];
          if (key_payload.size() > UINT32_MAX ||
              sv.size() > UINT32_MAX - key_payload.size()) {
            return StatusError(SC::kTooBigData, "partial key tile overflow");
          }
          col.str_refs.push_back({static_cast<uint32_t>(key_payload.size()),
                                  static_cast<uint32_t>(sv.size())});
          key_payload.append(sv.data(), sv.size());
          h = HashCombine64(h, HashBytes64(sv));
        } else if (col.type == VT::kDouble) {
          const double d = std::bit_cast<double>(kvals[k]);
          col.f64.push_back(d);
          h = HashCombine64(
              h,
              HashInt64(static_cast<uint64_t>(CanonicalDoubleBitsForHash(d))));
        } else {
          col.i64.push_back(kvals[k]);
          h = HashCombine64(h, HashInt64(static_cast<uint64_t>(kvals[k])));
        }
      }
      return SplitMix64Finalizer(h);
    }

    Status AppendBlob(size_t i, std::string_view sv) {
      if (blob_payload.size() > UINT32_MAX ||
          sv.size() > UINT32_MAX - blob_payload.size()) {
        return StatusError(SC::kTooBigData, "partial blob tile overflow");
      }
      blob_cols[i].refs.push_back({static_cast<uint32_t>(blob_payload.size()),
                                   static_cast<uint32_t>(sv.size())});
      blob_payload.append(sv.data(), sv.size());
      return Status::kSuccess;
    }

    Status AppendGroupPartial(size_t g) {
      std::array<std::string_view, kMaxCompactKeys> kstrs{};
      const int64_t* kvals = state.ng > 0 ? &state.keys[g * state.ng] : nullptr;
      const uint16_t null_mask = (state.ng > 0 && g < state.key_nulls.size())
                                     ? state.key_nulls[g]
                                     : 0U;
      for (size_t k = 0; k < state.ng; ++k) {
        if ((null_mask & (1U << k)) == 0U &&
            state.key_types[k] == VT::kVarChar &&
            !CompactState::IsInlineString(kvals[k])) {
          kstrs[k] = state.UnpackArenaString(kvals[k]);
        }
      }
      ASSIGN_OR_RETURN(uint64_t, h,
                       AppendKeyAndHash(kvals, kstrs.data(), null_mask));
      hashes.push_back(h);
      const uint8_t* rec = state.GroupPtr(g);
      for (size_t i = 0; i < state.layout.updates.size(); ++i) {
        if (!blob_cols[i].active) continue;
        const size_t a = state.layout.updates[i];
        scratch_blob.clear();
        RETURN_IF_FAIL(state.SerializeSlotPartial(
            aggs[a], rec, state.state_layout.fields[state.SlotIndex(a)],
            &scratch_blob));
        RETURN_IF_FAIL(AppendBlob(i, scratch_blob));
      }
      ++count;
      return Status::kSuccess;
    }

    Status AppendSingleRowPartial(
        const int64_t* kvals, const std::string_view* kstrs, uint16_t null_mask,
        const std::vector<CompactAggInputView>& agg_views, RowMapping rows,
        size_t idx, const TimestampValue* const* ts_ptrs = nullptr) {
      ASSIGN_OR_RETURN(uint64_t, h, AppendKeyAndHash(kvals, kstrs, null_mask));
      hashes.push_back(h);
      for (size_t i = 0; i < state.layout.updates.size(); ++i) {
        if (!blob_cols[i].active) continue;
        const size_t a = state.layout.updates[i];
        scratch_blob.clear();
        RETURN_IF_FAIL(state.SerializeSingleRowPartialBlob(
            aggs[a], agg_views[a], rows, idx, &exact_tmp, &scratch_blob,
            ts_ptrs != nullptr ? ts_ptrs[a] : nullptr));
        RETURN_IF_FAIL(AppendBlob(i, scratch_blob));
      }
      ++count;
      return Status::kSuccess;
    }

    Status Flush(RecursivePartitioner* target) {
      if (count == 0) {
        return Status::kSuccess;
      }
      arena.Reset();
      std::vector<TileColumnView> cols;
      cols.reserve(state.ng + state.layout.updates.size());
      for (size_t k = 0; k < state.ng; ++k) {
        const KeyColBuf& kc = key_cols[k];
        if (kc.type == VT::kNull) {
          ASSIGN_OR_RETURN(
              TileColumnView, c,
              TileColumnView::MakeConstNull(
                  VT::kInt64, PhysType::FromLogical(VT::kInt64), count, arena));
          cols.push_back(std::move(c));
        } else if (kc.type == VT::kVarChar) {
          const PhysType pt = PhysType::FromLogical(VT::kVarChar);
          if (kc.null_count == count) {
            ASSIGN_OR_RETURN(
                TileColumnView, c,
                TileColumnView::MakeConstNull(VT::kVarChar, pt, count, arena));
            cols.push_back(std::move(c));
          } else {
            TileColumnWriter::Options opts;
            opts.zero_null_bitmap = (kc.null_count > 0);
            ASSIGN_OR_RETURN(
                TileColumnWriter, w,
                TileColumnWriter::BeginFlat(arena, VT::kVarChar, pt, count,
                                            kc.null_count > 0, opts));
            StringSlice* dst = w.DataAs<StringSlice>();
            uint64_t* bm = kc.null_count > 0 ? w.NullBitmap() : nullptr;
            for (uint32_t r = 0; r < count; ++r) {
              if (kc.nulls[r]) {
                tile_detail::SetNullBit(bm, r);
                dst[r] = StringSlice{};
              } else {
                const std::string_view sv(
                    key_payload.data() + kc.str_refs[r].off,
                    kc.str_refs[r].len);
                ASSIGN_OR_RETURN(StringSlice, sl, arena.StoreSlice(sv));
                dst[r] = sl;
              }
            }
            ASSIGN_OR_RETURN(TileColumnView, c, w.Commit(count, kc.null_count));
            cols.push_back(std::move(c));
          }
        } else if (kc.type == VT::kDouble) {
          ASSIGN_OR_RETURN(
              TileColumnView, c,
              EmitFlatDoubleCol(arena, kc.f64.data(),
                                kc.null_count > 0 ? kc.nulls.data() : nullptr,
                                count));
          cols.push_back(std::move(c));
        } else {
          ASSIGN_OR_RETURN(
              TileColumnView, c,
              EmitFlatIntCol(arena, kc.type, false, kc.i64.data(),
                             kc.null_count > 0 ? kc.nulls.data() : nullptr,
                             count));
          cols.push_back(std::move(c));
        }
      }
      const PhysType slice_pt = PhysType::FromLogical(VT::kVarChar);
      for (size_t i = 0; i < state.layout.updates.size(); ++i) {
        const BlobColBuf& bc = blob_cols[i];
        if (!bc.active) {
          ASSIGN_OR_RETURN(TileColumnView, c,
                           TileColumnView::MakeConstNull(VT::kVarChar, slice_pt,
                                                         count, arena));
          cols.push_back(std::move(c));
        } else {
          TileColumnWriter::Options opts;
          ASSIGN_OR_RETURN(
              TileColumnWriter, w,
              TileColumnWriter::BeginFlat(arena, VT::kVarChar, slice_pt, count,
                                          false, opts));
          StringSlice* dst = w.DataAs<StringSlice>();
          for (uint32_t r = 0; r < count; ++r) {
            const std::string_view sv(blob_payload.data() + bc.refs[r].off,
                                      bc.refs[r].len);
            ASSIGN_OR_RETURN(StringSlice, sl, arena.StoreSlice(sv));
            dst[r] = sl;
          }
          ASSIGN_OR_RETURN(TileColumnView, c, w.Commit(count, 0));
          cols.push_back(std::move(c));
        }
      }
      TileView tile;
      tile.SetColumns(count, std::move(cols));
      const Status st = target->AddTile(tile, hashes);
      Clear();
      return st;
    }

    void Clear() noexcept {
      count = 0;
      hashes.clear();
      key_payload.clear();
      blob_payload.clear();
      for (auto& kc : key_cols) {
        kc.i64.clear();
        kc.f64.clear();
        kc.str_refs.clear();
        kc.nulls.clear();
        kc.null_count = 0;
      }
      for (auto& bc : blob_cols) {
        bc.refs.clear();
      }
      arena.Reset();
    }
  };

  Status SerializeSingleRowPartialBlob(
      const AggregateExpression* agg, const CompactAggInputView& av,
      RowMapping rows, size_t idx, std::optional<ExactF64Sum>* exact_tmp,
      std::string* blob, const TimestampValue* ts_ptr = nullptr) const {
    const size_t r = av.RowAt(rows, idx);
    uint8_t kind = kKindEmpty;
    int64_t count = 0;
    platform::Int128 int_total = 0;
    double f64 = 0.0;
    const ExactF64Sum* exact = nullptr;
    Numeric128 dec_val = Numeric128::Zero(0);
    const bool is_null = av.all_null || (av.has_nulls && av.IsNull(r));
    if (agg != nullptr && agg->GetType() == AT::kAnyValue) {
      blob->push_back(static_cast<char>(is_null ? 0U : 1U));
      Value val;
      if (!is_null) {
        if (av.col_type == VT::kVarChar) {
          val = Value(std::string(av.slices[r].View()));
        } else if (av.col_type == VT::kTimestamp) {
          if (ts_ptr == nullptr) return Status::kCorrupt;
          val = Value::Timestamp(ts_ptr[r]);
        } else if (av.col_type == VT::kDatetime) {
          if (ts_ptr == nullptr) return Status::kCorrupt;
          val = Value::Datetime(ts_ptr[r]);
        } else if (av.col_type == VT::kNumeric) {
          Numeric128 nv;
          RETURN_IF_FAIL(ReadNumericAt(av, r, &nv));
          val = Value::Numeric(nv);
        } else if (av.i64 != nullptr && av.is_unsigned) {
          val = Value(av.i64[r]).WithUnsigned();
        } else if (av.i64 != nullptr) {
          val = BoxIntLikeValue(av.col_type, av.i64[r]);
        } else {
          val = Value(av.DoubleAt(r));
        }
      }
      return EncodeSpillValue(val, blob);
    }
    if (!is_null) {
      switch (av.agg_type) {
        case AT::kCount:
          count = 1;
          break;
        case AT::kSum:
        case AT::kAvg:
          if (av.is_partial_bytes) {
            const std::string_view sv = av.slices[r].View();
            blob->append(sv.data(), sv.size());
            return Status::kSuccess;
          } else if (av.col_type == VT::kNumeric) {
            RETURN_IF_FAIL(ReadNumericAt(av, r, &dec_val));
            kind = kKindDec128;
            count = 1;
          } else if (av.i64 != nullptr && av.is_unsigned) {
            int_total =
                static_cast<platform::Int128>(static_cast<uint64_t>(av.i64[r]));
            kind = kKindUInt64;
            count = 1;
          } else if (av.i64 != nullptr) {
            int_total = static_cast<platform::Int128>(av.i64[r]);
            kind = kKindInt64;
            count = 1;
          } else {
            const double val = av.DoubleAt(r);
            if (std::isfinite(val)) {
              f64 = val;
              kind = kKindDouble;
            } else {
              exact_tmp->emplace();
              (*exact_tmp)->Add(val);
              exact = &**exact_tmp;
              kind = kKindExact;
            }
            count = 1;
          }
          break;
        case AT::kMin:
        case AT::kMax:
          if (av.col_type == VT::kNumeric) {
            RETURN_IF_FAIL(ReadNumericAt(av, r, &dec_val));
            kind = kKindDec128;
            count = 1;
          } else if (av.i64 != nullptr && av.is_unsigned) {
            int_total =
                static_cast<platform::Int128>(static_cast<uint64_t>(av.i64[r]));
            kind = kKindUInt64;
            count = 1;
          } else if (av.i64 != nullptr) {
            int_total = static_cast<platform::Int128>(av.i64[r]);
            kind = IntExtremeKind(av.col_type);
            count = 1;
          } else {
            const double val = av.DoubleAt(r);
            if (std::isnan(val)) {
              kind = kKindNan;
            } else {
              f64 = val;
              kind = kKindDouble;
            }
            count = 1;
          }
          break;
        default:
          return StatusError(SC::kInvalidArgument,
                             "unsupported compact partial serialization");
      }
    }
    return SerializePartialFields(agg, kind, count, int_total, f64, exact, blob,
                                  dec_val);
  }

  StatusOr<Row> PackSingleRowPartial(
      const int64_t* kvals, const std::string_view* kstrs, uint16_t null_mask,
      const std::vector<const AggregateExpression*>& aggs,
      const std::vector<CompactAggInputView>& agg_views, RowMapping rows,
      size_t idx, std::string* blob,
      const TimestampValue* const* ts_ptrs = nullptr) const {
    std::vector<Value> packed;
    packed.reserve(ng + layout.updates.size());
    std::array<char, 8> inline_buf{};
    for (size_t k = 0; k < ng; ++k) {
      if ((null_mask & (1U << k)) != 0U) {
        packed.emplace_back();
      } else if (key_types[k] == VT::kVarChar) {
        if (IsInlineString(kvals[k])) {
          packed.emplace_back(
              std::string(UnpackInlineString(kvals[k], &inline_buf)));
        } else {
          packed.emplace_back(std::string(kstrs[k]));
        }
      } else if (key_types[k] == VT::kDouble) {
        packed.emplace_back(std::bit_cast<double>(kvals[k]));
      } else {
        packed.push_back(BoxIntLikeValue(key_types[k], kvals[k]));
      }
    }
    std::optional<ExactF64Sum> exact_tmp;
    for (size_t a : layout.updates) {
      const AggregateExpression* agg = aggs[a];
      if (agg == nullptr) {
        packed.emplace_back();
        continue;
      }
      blob->clear();
      RETURN_IF_FAIL(SerializeSingleRowPartialBlob(
          agg, agg_views[a], rows, idx, &exact_tmp, blob,
          ts_ptrs != nullptr ? ts_ptrs[a] : nullptr));
      packed.emplace_back(std::move(*blob));
    }
    return Row(std::move(packed));
  }

  [[nodiscard]] StatusOr<Row> BuildFinishedRow(
      size_t g, const std::vector<const AggregateExpression*>& aggs) const {
    std::vector<Value> vals;
    vals.reserve(ng + na);
    for (size_t k = 0; k < ng; ++k) {
      vals.push_back(KeyValueAt(g, k));
    }
    const uint8_t* rec = GroupPtr(g);
    for (size_t a = 0; a < na; ++a) {
      ASSIGN_OR_RETURN(
          Value, v,
          FinishSlotValue(aggs[a], rec, state_layout.fields[SlotIndex(a)]));
      vals.push_back(std::move(v));
    }
    return Row(std::move(vals));
  }

  Status FinishToRows(PipelineContext* ctx,
                      const std::vector<const AggregateExpression*>& aggs,
                      const Expression& having_predicate,
                      const std::vector<Expression>& having_conjuncts,
                      const Schema& output_schema,
                      std::optional<size_t> output_limit,
                      std::vector<Row>* out_rows) const {
    const size_t reserve_groups = output_limit.has_value()
                                      ? std::min(num_groups, *output_limit)
                                      : num_groups;
    if (out_rows->empty()) {
      out_rows->reserve(reserve_groups);
    } else {
      ReserveGeometric(*out_rows, reserve_groups);
    }
    for (size_t g = 0; g < num_groups; ++g) {
      if ((g & 4095U) == 0) {
        RETURN_IF_FAIL(CheckOocCancel(ctx));
      }
      if (output_limit.has_value() && out_rows->size() >= *output_limit) {
        break;
      }
      ASSIGN_OR_RETURN(Row, finished, BuildFinishedRow(g, aggs));
      if (having_predicate) {
        ASSIGN_OR_RETURN(bool, keep,
                         EvaluateHavingOnRow(having_predicate, having_conjuncts,
                                             output_schema, finished));
        if (!keep) {
          continue;
        }
      }
      out_rows->push_back(std::move(finished));
    }
    return Status::kSuccess;
  }

  static StatusOr<TileColumnView> MakeSchemaNullCol(const Column& sc,
                                                    uint32_t count,
                                                    TileArena& arena) {
    const bool is_u = sc.Type() == VT::kInt64 && sc.IsUnsigned();
    uint8_t scale = kUnspecifiedDecimalScale;
    const DecimalLayout dl = DeclaredDecimalLayout(sc, &scale);
    const PhysType pt = sc.IsVector()
                            ? PhysType{.kind = PhysTypeKind::kBoxedValue}
                            : PhysType::FromLogical(sc.Type(), is_u, dl, scale);
    ASSIGN_OR_RETURN(
        TileColumnView, col,
        TileColumnView::MakeConstNull(sc.Type(), pt, count, arena));
    if (sc.Type() == VT::kVarChar) {
      col.collation = static_cast<Collation>(sc.GetCollation());
    }
    col.precision = sc.NumericPrecision();
    col.is_bool = sc.IsBool();
    col.is_heterogeneous = sc.IsVector();
    return col;
  }

  static StatusOr<TileColumnView> EmitFlatIntCol(TileArena& arena, ValueType vt,
                                                 bool is_bool,
                                                 const int64_t* int_buf,
                                                 const uint8_t* null_buf,
                                                 uint32_t count) {
    uint32_t null_count = 0;
    if (null_buf != nullptr) {
      for (uint32_t i = 0; i < count; ++i) {
        null_count += static_cast<uint32_t>(null_buf[i] != 0);
      }
    }
    const PhysType pt = PhysType::FromLogical(vt, false);
    if (null_count == count) {
      ASSIGN_OR_RETURN(TileColumnView, col,
                       TileColumnView::MakeConstNull(vt, pt, count, arena));
      col.is_bool = is_bool;
      return col;
    }
    TileColumnWriter::Options opts;
    opts.is_bool = is_bool;
    opts.zero_null_bitmap = (null_count > 0);
    ASSIGN_OR_RETURN(TileColumnWriter, w,
                     TileColumnWriter::BeginFlat(arena, vt, pt, count,
                                                 null_count > 0, opts));
    std::memcpy(w.DataAs<int64_t>(), int_buf,
                static_cast<size_t>(count) * sizeof(int64_t));
    if (null_count > 0) {
      uint64_t* bm = w.NullBitmap();
      for (uint32_t i = 0; i < count; ++i) {
        if (null_buf[i] != 0) tile_detail::SetNullBit(bm, i);
      }
    }
    return w.Commit(count, null_count);
  }

  static StatusOr<TileColumnView> EmitFlatDoubleCol(TileArena& arena,
                                                    const double* dbl_buf,
                                                    const uint8_t* null_buf,
                                                    uint32_t count) {
    uint32_t null_count = 0;
    if (null_buf != nullptr) {
      for (uint32_t i = 0; i < count; ++i) {
        null_count += static_cast<uint32_t>(null_buf[i] != 0);
      }
    }
    const PhysType pt = PhysType::FromLogical(VT::kDouble);
    if (null_count == count) {
      return TileColumnView::MakeConstNull(VT::kDouble, pt, count, arena);
    }
    TileColumnWriter::Options opts;
    opts.zero_null_bitmap = (null_count > 0);
    ASSIGN_OR_RETURN(TileColumnWriter, w,
                     TileColumnWriter::BeginFlat(arena, VT::kDouble, pt, count,
                                                 null_count > 0, opts));
    std::memcpy(w.DataAs<double>(), dbl_buf,
                static_cast<size_t>(count) * sizeof(double));
    if (null_count > 0) {
      uint64_t* bm = w.NullBitmap();
      for (uint32_t i = 0; i < count; ++i) {
        if (null_buf[i] != 0) tile_detail::SetNullBit(bm, i);
      }
    }
    return w.Commit(count, null_count);
  }

  template <typename ValueAtFn>
  static StatusOr<TileColumnView> EmitValuesTileCol(TileArena& arena,
                                                    const Column& sc,
                                                    uint32_t count,
                                                    ValueAtFn&& value_at) {
    TileBuilder b;
    b.Reset(arena, Schema("", {sc}), count, /*keep_positions=*/false,
            /*exact_capacity=*/true);
    ScopeExit abort_b([&]() noexcept { b.Abort(); });
    Row one;
    one.values_.resize(1);
    for (uint32_t i = 0; i < count; ++i) {
      ASSIGN_OR_RETURN(Value, v, value_at(i));
      one.values_[0] = std::move(v);
      RETURN_IF_FAIL(b.AppendRow(one));
    }
    TileView tmp;
    RETURN_IF_FAIL(b.Finish(&tmp));
    abort_b.Release();
    return tmp.Col(0);
  }

  [[nodiscard]] static double SlotAsDouble(const uint8_t* rec,
                                           const AggFieldLayout& f,
                                           uint8_t kind) noexcept {
    if (kind == kKindNan) {
      return std::numeric_limits<double>::quiet_NaN();
    }
    if (kind == kKindExact) return LoadExact(rec, f)->Round();
    if (IsNumericKind(kind)) return LoadAsWideNumeric(rec, f, kind).ToDouble();
    if (kind == kKindUInt64) {
      return f.has_high ? static_cast<double>(LoadUInt128(rec, f))
                        : static_cast<double>(static_cast<uint64_t>(
                              AggStateLayout::LoadI64(rec, f.value_offset)));
    }
    return (kind == kKindDouble) ? LoadDouble(rec, f)
                                 : static_cast<double>(AggStateLayout::LoadI64(
                                       rec, f.value_offset));
  }

  [[nodiscard]] static double SlotAverage(const uint8_t* rec,
                                          const AggFieldLayout& f, uint8_t kind,
                                          int64_t count) noexcept {
    if (kind == kKindInt64)
      return relational_detail::FinalizeInt128Avg(
          AggStateLayout::LoadInt128(rec, f), count);
    if (kind == kKindUInt64)
      return static_cast<double>(LoadUInt128(rec, f)) /
             static_cast<double>(count);
    return SlotAsDouble(rec, f, kind) / static_cast<double>(count);
  }

  Status EmitChunkForGids(PipelineContext* ctx,
                          const std::vector<const AggregateExpression*>& aggs,
                          const Schema& output_schema,
                          std::span<const uint32_t> gids,
                          std::vector<TileView>* out_chunks,
                          TileArena* ext_arena = nullptr) const {
    if (gids.empty()) {
      return Status::kSuccess;
    }
    const size_t total = gids.size();
    ReserveGeometric(*out_chunks,
                     (total + kDefaultVectorSize - 1) / kDefaultVectorSize);
    std::array<int64_t, kDefaultVectorSize> int_buf{};
    std::array<double, kDefaultVectorSize> dbl_buf{};
    std::array<uint8_t, kDefaultVectorSize> null_buf{};
    const size_t ncols = ng + na;

    for (size_t base = 0; base < total; base += kDefaultVectorSize) {
      RETURN_IF_FAIL(CheckOocCancel(ctx));
      const auto count =
          static_cast<uint32_t>(std::min(kDefaultVectorSize, total - base));
      const auto chunk_est = ChunkOutputBytes(output_schema, count, 1);
      size_t est_bytes = static_cast<size_t>(std::min(
          chunk_est,
          static_cast<platform::UInt128>(TileArena::kMaxGrowthSlabBytes)));
      for (size_t k = 0; k < ng && est_bytes < TileArena::kMaxGrowthSlabBytes;
           ++k) {
        if (key_types[k] != VT::kVarChar) continue;
        const auto mask = static_cast<uint16_t>(1U << k);
        for (uint32_t i = 0; i < count; ++i) {
          const size_t g = gids[base + i];
          if ((key_nulls[g] & mask) != 0U) continue;
          std::array<char, 8> sbuf{};
          const size_t len = StoredStringView(keys[(g * ng) + k], &sbuf).size();
          if (len > StringSlice::kInlineLimit) {
            est_bytes = SaturatingAddBytes(est_bytes, len);
          }
        }
      }
      if (has_varchar_agg && est_bytes < TileArena::kMaxGrowthSlabBytes) {
        for (uint32_t i = 0;
             i < count && est_bytes < TileArena::kMaxGrowthSlabBytes; ++i) {
          est_bytes = SaturatingAddBytes(
              est_bytes, GroupAggArenaBytes(gids[base + i], aggs));
        }
      }
      const size_t init_slab = std::clamp<size_t>(
          est_bytes, kTileAlignBytes, TileArena::kMaxGrowthSlabBytes);
      // Caller owns the grant reservation (transferred to TileVectorSource)
      // unless an explicit caller-owned arena is supplied for direct emission.
      std::optional<TileArena> local_arena;
      if (ext_arena == nullptr) {
        local_arena.emplace(nullptr, TileArenaBilling::kExternallyAccounted,
                            init_slab);
      }
      TileArena& arena = ext_arena != nullptr ? *ext_arena : *local_arena;
      std::vector<TileColumnView> cols;
      cols.reserve(ncols);

      for (size_t k = 0; k < ng; ++k) {
        const Column& sc = output_schema.GetColumn(k);
        if (key_types[k] == VT::kNull) {
          ASSIGN_OR_RETURN(TileColumnView, cv,
                           MakeSchemaNullCol(sc, count, arena));
          cols.push_back(cv);
          continue;
        }
        if (key_types[k] == VT::kVarChar) {
          if ((sc.Type() == VT::kVarChar || sc.Type() == VT::kNull) &&
              !sc.IsVector() && sc.GetCollation() == 0) {
            TileColumnWriter::Options opts;
            opts.zero_null_bitmap = true;
            ASSIGN_OR_RETURN(
                TileColumnWriter, w,
                TileColumnWriter::BeginFlat(
                    arena, VT::kVarChar, PhysType::FromLogical(VT::kVarChar),
                    count, /*may_have_nulls=*/true, opts));
            StringSlice* slices = w.DataAs<StringSlice>();
            uint64_t* bm = w.NullBitmap();
            const auto mask = static_cast<uint16_t>(1U << k);
            uint32_t null_count = 0;
            for (uint32_t i = 0; i < count; ++i) {
              const size_t g = gids[base + i];
              if ((key_nulls[g] & mask) != 0U) {
                tile_detail::SetNullBit(bm, i);
                ++null_count;
              } else {
                std::array<char, 8> sbuf{};
                const std::string_view sv =
                    StoredStringView(keys[(g * ng) + k], &sbuf);
                if (sv.size() <= StringSlice::kInlineLimit) {
                  slices[i] = StringSlice::MakeInline(sv);
                } else {
                  ASSIGN_OR_RETURN(StringSlice, sl, arena.StoreSlice(sv));
                  slices[i] = sl;
                }
              }
            }
            if (null_count == count) {
              w.Abort();
              ASSIGN_OR_RETURN(TileColumnView, cv,
                               MakeSchemaNullCol(sc, count, arena));
              cols.push_back(cv);
            } else {
              cols.push_back(w.Commit(count, null_count));
            }
          } else {
            ASSIGN_OR_RETURN(
                TileColumnView, cv,
                EmitValuesTileCol(arena, sc, count,
                                  [&](uint32_t i) -> StatusOr<Value> {
                                    return KeyValueAt(gids[base + i], k);
                                  }));
            cols.push_back(cv);
          }
          continue;
        }
        if (key_types[k] == VT::kDouble) {
          bool any_valid = false;
          const auto mask = static_cast<uint16_t>(1U << k);
          for (uint32_t i = 0; i < count; ++i) {
            const size_t g = gids[base + i];
            const bool is_null = (key_nulls[g] & mask) != 0U;
            null_buf[i] = is_null ? 1U : 0U;
            dbl_buf[i] =
                is_null ? 0.0 : std::bit_cast<double>(keys[(g * ng) + k]);
            any_valid |= !is_null;
          }
          if (!any_valid) {
            ASSIGN_OR_RETURN(TileColumnView, cv,
                             MakeSchemaNullCol(sc, count, arena));
            cols.push_back(cv);
          } else if (sc.Type() == VT::kDouble || sc.Type() == VT::kNull) {
            ASSIGN_OR_RETURN(TileColumnView, cv,
                             EmitFlatDoubleCol(arena, dbl_buf.data(),
                                               null_buf.data(), count));
            cols.push_back(cv);
          } else {
            ASSIGN_OR_RETURN(
                TileColumnView, cv,
                EmitValuesTileCol(
                    arena, sc, count, [&](uint32_t i) -> StatusOr<Value> {
                      return null_buf[i] != 0 ? Value() : Value(dbl_buf[i]);
                    }));
            cols.push_back(cv);
          }
          continue;
        }
        bool any_valid = false;
        const auto mask = static_cast<uint16_t>(1U << k);
        for (uint32_t i = 0; i < count; ++i) {
          const size_t g = gids[base + i];
          const bool is_null = (key_nulls[g] & mask) != 0U;
          null_buf[i] = is_null ? 1U : 0U;
          int_buf[i] = is_null ? 0 : keys[(g * ng) + k];
          any_valid |= !is_null;
        }
        if (!any_valid) {
          ASSIGN_OR_RETURN(TileColumnView, cv,
                           MakeSchemaNullCol(sc, count, arena));
          cols.push_back(cv);
        } else if (SchemaColMatchesIntOrNull(sc, key_types[k])) {
          ASSIGN_OR_RETURN(
              TileColumnView, cv,
              EmitFlatIntCol(arena, key_types[k],
                             sc.Type() == VT::kInt64 && sc.IsBool(),
                             int_buf.data(), null_buf.data(), count));
          cols.push_back(cv);
        } else {
          ASSIGN_OR_RETURN(
              TileColumnView, cv,
              EmitValuesTileCol(arena, sc, count,
                                [&](uint32_t i) -> StatusOr<Value> {
                                  return KeyValueAt(gids[base + i], k);
                                }));
          cols.push_back(cv);
        }
      }

      for (size_t a = 0; a < na; ++a) {
        const size_t col_idx = ng + a;
        const Column& sc = output_schema.GetColumn(col_idx);
        const AggregateExpression* agg = aggs[a];
        if (agg == nullptr) {
          ASSIGN_OR_RETURN(TileColumnView, cv,
                           MakeSchemaNullCol(sc, count, arena));
          cols.push_back(cv);
          continue;
        }
        auto emit_finished_rows = [&]() -> StatusOr<TileColumnView> {
          const AggFieldLayout& f = state_layout.fields[SlotIndex(a)];
          return EmitValuesTileCol(
              arena, sc, count, [&](uint32_t i) -> StatusOr<Value> {
                return FinishSlotValue(agg, GroupPtr(gids[base + i]), f);
              });
        };
        if ((agg->GetPartialMode() == PartialAggMode::kPartial ||
             agg->GetPartialMode() == PartialAggMode::kCombine) &&
            (agg->GetType() == AT::kSum || agg->GetType() == AT::kAvg)) {
          if (sc.Type() == VT::kBytes || sc.Type() == VT::kNull) {
            const AggFieldLayout& f = state_layout.fields[SlotIndex(a)];
            const bool is_sum = (agg->GetType() == AT::kSum);
            uint32_t null_count = 0;
            bool all_fixed_25b = true;
            for (uint32_t i = 0; i < count; ++i) {
              const uint8_t* rec = GroupPtr(gids[base + i]);
              const uint8_t kind = GetKind(rec, f);
              const int64_t cnt = GetEffectiveCount(rec, f, kind);
              if (cnt == 0 || kind == kKindEmpty) {
                ++null_count;
                continue;
              }
              if (kind != kKindInt64 && !(is_sum && kind == kKindUInt64)) {
                all_fixed_25b = false;
              }
            }
            if (null_count == count) {
              ASSIGN_OR_RETURN(TileColumnView, cv,
                               MakeSchemaNullCol(sc, count, arena));
              cols.push_back(cv);
              continue;
            }
            const PhysType pt = PhysType::FromLogical(VT::kBytes, false);
            TileColumnWriter::Options opts;
            opts.zero_null_bitmap = (null_count > 0);
            ASSIGN_OR_RETURN(
                TileColumnWriter, w,
                TileColumnWriter::BeginFlat(arena, VT::kBytes, pt, count,
                                            null_count > 0, opts));
            StringSlice* dst = w.DataAs<StringSlice>();
            uint64_t* bm = w.NullBitmap();
            if (all_fixed_25b) {
              std::array<char, PartialSumAvgHeader::kByteSize> fixed{};
              for (uint32_t i = 0; i < count; ++i) {
                const uint8_t* rec = GroupPtr(gids[base + i]);
                const uint8_t kind = GetKind(rec, f);
                const int64_t cnt = GetEffectiveCount(rec, f, kind);
                if (cnt == 0 || kind == kKindEmpty) {
                  tile_detail::SetNullBit(bm, i);
                  dst[i] = {};
                  continue;
                }
                const platform::Int128 tot = AggStateLayout::LoadInt128(rec, f);
                const uint8_t flags =
                    kind == kKindUInt64 ? PartialSumAvgHeader::kFlagUint64 : 0U;
                std::memcpy(fixed.data(), &cnt, sizeof(cnt));
                std::memcpy(fixed.data() + sizeof(cnt), &tot, sizeof(tot));
                fixed[sizeof(cnt) + sizeof(tot)] = static_cast<char>(flags);
                ASSIGN_OR_RETURN(StringSlice, sl,
                                 arena.StoreSlice(std::string_view(
                                     fixed.data(), fixed.size())));
                dst[i] = sl;
              }
            } else {
              std::string scratch_blob;
              scratch_blob.reserve(64);
              for (uint32_t i = 0; i < count; ++i) {
                const uint8_t* rec = GroupPtr(gids[base + i]);
                const uint8_t kind = GetKind(rec, f);
                const int64_t cnt = GetEffectiveCount(rec, f, kind);
                if (cnt == 0 || kind == kKindEmpty) {
                  tile_detail::SetNullBit(bm, i);
                  dst[i] = {};
                  continue;
                }
                scratch_blob.clear();
                RETURN_IF_FAIL(
                    SerializeSlotPartial(agg, rec, f, &scratch_blob));
                ASSIGN_OR_RETURN(StringSlice, sl,
                                 arena.StoreSlice(scratch_blob));
                dst[i] = sl;
              }
            }
            ASSIGN_OR_RETURN(TileColumnView, cv, w.Commit(count, null_count));
            cols.push_back(cv);
            continue;
          }
          ASSIGN_OR_RETURN(TileColumnView, cv, emit_finished_rows());
          cols.push_back(cv);
          continue;
        }
        switch (agg->GetType()) {
          case AT::kCount: {
            const AggFieldLayout& f = state_layout.fields[SlotIndex(a)];
            for (uint32_t i = 0; i < count; ++i) {
              int_buf[i] = AggStateLayout::LoadI64(GroupPtr(gids[base + i]),
                                                   f.count_offset);
            }
            if (SchemaColMatchesIntOrNull(sc, VT::kInt64)) {
              ASSIGN_OR_RETURN(
                  TileColumnView, cv,
                  EmitFlatIntCol(arena, VT::kInt64, /*is_bool=*/false,
                                 int_buf.data(), nullptr, count));
              cols.push_back(cv);
            } else {
              ASSIGN_OR_RETURN(
                  TileColumnView, cv,
                  EmitValuesTileCol(arena, sc, count,
                                    [&](uint32_t i) -> StatusOr<Value> {
                                      return Value(int_buf[i]);
                                    }));
              cols.push_back(cv);
            }
            break;
          }
          case AT::kAvg: {
            bool any_valid = false;
            bool seen_numeric = false;
            const AggFieldLayout& f = state_layout.fields[SlotIndex(a)];
            for (uint32_t i = 0; i < count; ++i) {
              const uint8_t* rec = GroupPtr(gids[base + i]);
              const uint8_t kind = GetKind(rec, f);
              const int64_t cnt = GetEffectiveCount(rec, f, kind);
              if (IsNumericKind(kind) && cnt != 0) {
                seen_numeric = true;
                break;
              }
              null_buf[i] = cnt == 0 ? 1U : 0U;
              dbl_buf[i] = cnt == 0 ? 0.0 : SlotAverage(rec, f, kind, cnt);
              any_valid |= (cnt != 0);
            }
            if (seen_numeric) {
              ASSIGN_OR_RETURN(TileColumnView, cv, emit_finished_rows());
              cols.push_back(cv);
            } else if (!any_valid) {
              ASSIGN_OR_RETURN(TileColumnView, cv,
                               MakeSchemaNullCol(sc, count, arena));
              cols.push_back(cv);
            } else if (sc.Type() == VT::kDouble || sc.Type() == VT::kNull) {
              ASSIGN_OR_RETURN(TileColumnView, cv,
                               EmitFlatDoubleCol(arena, dbl_buf.data(),
                                                 null_buf.data(), count));
              cols.push_back(cv);
            } else {
              ASSIGN_OR_RETURN(
                  TileColumnView, cv,
                  EmitValuesTileCol(
                      arena, sc, count, [&](uint32_t i) -> StatusOr<Value> {
                        return null_buf[i] != 0 ? Value() : Value(dbl_buf[i]);
                      }));
              cols.push_back(cv);
            }
            break;
          }
          case AT::kAnyValue: {
            const AggFieldLayout& f = state_layout.fields[SlotIndex(a)];
            if (!f.has_tag && f.static_kind == kKindVarChar) {
              if ((sc.Type() == VT::kVarChar || sc.Type() == VT::kNull) &&
                  !sc.IsVector() && sc.GetCollation() == 0) {
                TileColumnWriter::Options opts;
                opts.zero_null_bitmap = true;
                ASSIGN_OR_RETURN(TileColumnWriter, w,
                                 TileColumnWriter::BeginFlat(
                                     arena, VT::kVarChar,
                                     PhysType::FromLogical(VT::kVarChar), count,
                                     /*may_have_nulls=*/true, opts));
                StringSlice* slices = w.DataAs<StringSlice>();
                uint64_t* bm = w.NullBitmap();
                uint32_t null_count = 0;
                for (uint32_t i = 0; i < count; ++i) {
                  const uint8_t* rec = GroupPtr(gids[base + i]);
                  if (GetKind(rec, f) == kKindEmpty) {
                    tile_detail::SetNullBit(bm, i);
                    ++null_count;
                  } else {
                    std::array<char, 8> sbuf{};
                    const std::string_view sv = StoredStringView(
                        AggStateLayout::LoadI64(rec, f.value_offset), &sbuf);
                    if (sv.size() <= StringSlice::kInlineLimit) {
                      slices[i] = StringSlice::MakeInline(sv);
                    } else {
                      ASSIGN_OR_RETURN(StringSlice, sl, arena.StoreSlice(sv));
                      slices[i] = sl;
                    }
                  }
                }
                if (null_count == count) {
                  w.Abort();
                  ASSIGN_OR_RETURN(TileColumnView, cv,
                                   MakeSchemaNullCol(sc, count, arena));
                  cols.push_back(cv);
                } else {
                  cols.push_back(w.Commit(count, null_count));
                }
              } else {
                ASSIGN_OR_RETURN(TileColumnView, cv, emit_finished_rows());
                cols.push_back(cv);
              }
              break;
            }
            [[fallthrough]];
          }
          case AT::kSum:
          case AT::kMin:
          case AT::kMax: {
            const bool is_sum = (agg->GetType() == AT::kSum);
            const bool is_any = (agg->GetType() == AT::kAnyValue);
            const AggFieldLayout& f = state_layout.fields[SlotIndex(a)];
            bool seen_int = false;
            bool seen_date = false;
            bool seen_time = false;
            bool seen_dbl = false;
            bool seen_other = false;
            for (uint32_t i = 0; i < count; ++i) {
              const uint8_t* rec = GroupPtr(gids[base + i]);
              const uint8_t kind = GetKind(rec, f);
              const int64_t cnt = GetEffectiveCount(rec, f, kind);
              if (!is_sum && kind == kKindNan) {
                seen_dbl = true;
                null_buf[i] = 0U;
                dbl_buf[i] = std::numeric_limits<double>::quiet_NaN();
                continue;
              }
              if (is_any ? (kind == kKindEmpty)
                         : (cnt == 0 || kind == kKindEmpty)) {
                null_buf[i] = 1U;
                continue;
              }
              if (IsNumericKind(kind) || kind == kKindUInt64 ||
                  kind == kKindVarChar || kind == kKindTimestamp ||
                  kind == kKindDatetime) {
                seen_other = true;
                break;
              }
              null_buf[i] = 0U;
              if (kind == kKindInt64) {
                seen_int = true;
                if (is_sum) {
                  ASSIGN_OR_RETURN(Value, signed_sum,
                                   relational_detail::FinalizeInt64Sum(
                                       AggStateLayout::LoadInt128(rec, f)));
                  int_buf[i] = signed_sum.value.int_value;
                } else
                  int_buf[i] = AggStateLayout::LoadI64(rec, f.value_offset);
              } else if (!is_sum && kind == kKindDate) {
                seen_date = true;
                int_buf[i] = AggStateLayout::LoadI64(rec, f.value_offset);
              } else if (!is_sum && kind == kKindTime) {
                seen_time = true;
                int_buf[i] = AggStateLayout::LoadI64(rec, f.value_offset);
              } else {
                const auto value = SlotAsDouble(rec, f, kind);
                if (is_sum && kind == kKindExact &&
                    !LoadExact(rec, f)->InfiniteInput() && std::isinf(value)) {
                  return StatusError(SC::kIsInfinity,
                                     "SUM overflow: result is infinite");
                }
                seen_dbl = true;
                dbl_buf[i] = value;
              }
            }
            const int modes =
                static_cast<int>(seen_int) + static_cast<int>(seen_date) +
                static_cast<int>(seen_time) + static_cast<int>(seen_dbl);
            if (seen_other) {
              ASSIGN_OR_RETURN(TileColumnView, cv, emit_finished_rows());
              cols.push_back(cv);
            } else if (modes == 0) {
              ASSIGN_OR_RETURN(TileColumnView, cv,
                               MakeSchemaNullCol(sc, count, arena));
              cols.push_back(cv);
            } else if (modes == 1 && (seen_int || seen_date || seen_time)) {
              const ValueType out_vt =
                  seen_int ? VT::kInt64 : (seen_date ? VT::kDate : VT::kTime);
              if (SchemaColMatchesIntOrNull(sc, out_vt)) {
                ASSIGN_OR_RETURN(
                    TileColumnView, cv,
                    EmitFlatIntCol(
                        arena, out_vt,
                        !is_sum && sc.Type() == VT::kInt64 && sc.IsBool(),
                        int_buf.data(), null_buf.data(), count));
                cols.push_back(cv);
              } else {
                ASSIGN_OR_RETURN(TileColumnView, cv, emit_finished_rows());
                cols.push_back(cv);
              }
            } else if (modes == 1 && seen_dbl &&
                       (sc.Type() == VT::kDouble || sc.Type() == VT::kNull)) {
              ASSIGN_OR_RETURN(TileColumnView, cv,
                               EmitFlatDoubleCol(arena, dbl_buf.data(),
                                                 null_buf.data(), count));
              cols.push_back(cv);
            } else {
              ASSIGN_OR_RETURN(TileColumnView, cv, emit_finished_rows());
              cols.push_back(cv);
            }
            break;
          }
          default: {
            ASSIGN_OR_RETURN(TileColumnView, cv, emit_finished_rows());
            cols.push_back(cv);
            break;
          }
        }
      }
      TileView tile;
      tile.SetColumns(count, std::move(cols));
      if (ext_arena == nullptr) {
        ASSIGN_OR_RETURN(BufferPin, pin, arena.FreezeToPin());
        if (pin) {
          tile.AddPin(std::move(pin));
        }
      }
      out_chunks->push_back(std::move(tile));
    }
    return Status::kSuccess;
  }

  [[nodiscard]] Status CheckGroupSumOverflowSlow(const uint8_t* rec,
                                                 const AggFieldLayout& f,
                                                 uint8_t kind) const {
    if (GetEffectiveCount(rec, f, kind) <= 0) return Status::kSuccess;
    if (kind == kKindInt64) {
      return relational_detail::FinalizeInt64Sum(
                 AggStateLayout::LoadInt128(rec, f))
          .GetStatus();
    }
    if (kind == kKindUInt64) {
      if (LoadUInt128(rec, f) > platform::UInt128{UINT64_MAX}) {
        return StatusError(SC::kIsInfinity, "uint64 overflow in SUM");
      }
    } else if (kind == kKindDec64 || kind == kKindWideNumeric) {
      auto num = LoadNumericValue(rec, f, kind);
      if (!num.HasValue()) return num.GetStatus();
    } else if (kind == kKindExact && !LoadExact(rec, f)->InfiniteInput() &&
               std::isinf(LoadExact(rec, f)->Round())) {
      return StatusError(SC::kIsInfinity, "SUM overflow: result is infinite");
    }
    return Status::kSuccess;
  }

  [[nodiscard]] inline Status CheckGroupSumOverflow(
      const uint8_t* rec, const AggFieldLayout& f) const {
    const uint8_t kind = GetKind(rec, f);
    if (kind == kKindInt64) {
      if (f.has_count && AggStateLayout::LoadI64(rec, f.count_offset) <= 0) {
        return Status::kSuccess;
      }
      const platform::Int128 v = AggStateLayout::LoadInt128(rec, f);
      if (v < platform::Int128{INT64_MIN} || v > platform::Int128{INT64_MAX})
          [[unlikely]] {
        return CheckGroupSumOverflowSlow(rec, f, kind);
      }
      return Status::kSuccess;
    }
    if (kind == kKindEmpty || kind == kKindDouble) return Status::kSuccess;
    return CheckGroupSumOverflowSlow(rec, f, kind);
  }

  [[nodiscard]] Status CheckGidsSumOverflows(
      PipelineContext* ctx, std::span<const uint32_t> gids,
      const std::vector<const AggregateExpression*>& aggs) const {
    for (size_t a = 0; a < na; ++a) {
      if (aggs[a] != nullptr && aggs[a]->GetType() == AT::kSum &&
          aggs[a]->GetPartialMode() != PartialAggMode::kPartial &&
          aggs[a]->GetPartialMode() != PartialAggMode::kCombine &&
          (agg_expected_types[a] == VT::kInt64 ||
           agg_expected_types[a] == VT::kDouble ||
           agg_expected_types[a] == VT::kNumeric ||
           agg_expected_types[a] == VT::kNull)) {
        const AggFieldLayout& f = state_layout.fields[SlotIndex(a)];
        for (size_t i = 0; i < gids.size(); ++i) {
          if ((i & 4095U) == 0) {
            RETURN_IF_FAIL(CheckOocCancel(ctx));
          }
          RETURN_IF_FAIL(CheckGroupSumOverflow(GroupPtr(gids[i]), f));
        }
      }
    }
    return Status::kSuccess;
  }

  // Check SUM overflow across all groups BEFORE pruning any group so
  // discarded groups never mask overflow errors.
  Status CheckAllGroupSumOverflows(
      PipelineContext* ctx,
      const std::vector<const AggregateExpression*>& aggs) const {
    for (size_t a = 0; a < na; ++a) {
      if (aggs[a] != nullptr && aggs[a]->GetType() == AT::kSum &&
          aggs[a]->GetPartialMode() != PartialAggMode::kPartial &&
          aggs[a]->GetPartialMode() != PartialAggMode::kCombine &&
          (agg_expected_types[a] == VT::kInt64 ||
           agg_expected_types[a] == VT::kDouble ||
           agg_expected_types[a] == VT::kNumeric ||
           agg_expected_types[a] == VT::kNull)) {
        const AggFieldLayout& f = state_layout.fields[SlotIndex(a)];
        for (size_t g = 0; g < num_groups; ++g) {
          if ((g & 4095U) == 0) {
            RETURN_IF_FAIL(CheckOocCancel(ctx));
          }
          RETURN_IF_FAIL(CheckGroupSumOverflow(GroupPtr(g), f));
        }
      }
    }
    return Status::kSuccess;
  }

  Status CopyFieldToAggAcc(const uint8_t* rec, size_t a,
                           const AggregateExpression* agg, AggAcc* dst) const {
    const AggFieldLayout& f = state_layout.fields[SlotIndex(a)];
    const uint8_t kind = GetKind(rec, f);
    dst->count = GetEffectiveCount(rec, f, kind);
    switch (agg->GetType()) {
      case AT::kCount:
        break;
      case AT::kSum:
      case AT::kAvg:
        if (kind == kKindInt64) {
          dst->int_total = AggStateLayout::LoadInt128(rec, f);
        } else if (kind == kKindUInt64) {
          const platform::UInt128 u = LoadUInt128(rec, f);
          if (agg->GetType() == AT::kAvg) {
            try {
              relational_detail::AddInt128ToExactSum(
                  dst->Floating(), static_cast<platform::Int128>(u));
            } catch (const std::bad_alloc&) {
              return Status::kMemoryLimitExceeded;
            }
            dst->total_is_double = true;
          } else {
            const PartialAggMode pmode = agg->GetPartialMode();
            if (pmode != PartialAggMode::kPartial &&
                pmode != PartialAggMode::kCombine &&
                u > platform::UInt128{UINT64_MAX}) {
              return StatusError(SC::kIsInfinity, "uint64 overflow in SUM");
            }
            dst->sum_is_uint64 = true;
            dst->int_total = static_cast<platform::Int128>(u);
          }
        } else if (kind == kKindDec128) {
          dst->total_is_numeric = true;
          dst->numeric_total =
              Numeric128::FromRaw(AggStateLayout::LoadI64(rec, f.high_offset),
                                  static_cast<uint64_t>(AggStateLayout::LoadI64(
                                      rec, f.value_offset)),
                                  LoadScale(rec, f));
        } else if (kind == kKindDec64 || kind == kKindWideNumeric) {
          auto num_or = LoadNumericValue(rec, f, kind);
          if (num_or.HasValue()) {
            dst->total_is_numeric = true;
            dst->numeric_total = num_or.Value();
          } else {
            dst->SetWideNumeric(LoadAsWideNumeric(rec, f, kind));
          }
        } else if (kind == kKindDouble) {
          dst->Floating().Add(LoadDouble(rec, f));
          dst->total_is_double = true;
        } else if (kind == kKindExact) {
          ExactF64Sum* ex = LoadExact(rec, f);
          dst->Floating() = *ex;
          dst->total_is_double = true;
          dst->sum_saw_infinite_input_ = ex->InfiniteInput();
        }
        break;
      case AT::kAnyValue:
        dst->count = 0;
        if (kind != kKindEmpty) {
          ASSIGN_OR_RETURN(Value, v, FinishSlotValue(agg, rec, f));
          RETURN_IF_FAIL(dst->Add(std::move(v)));
        }
        break;
      case AT::kMin:
      case AT::kMax:
        dst->saw_nan_ = (kind == kKindNan);
        if (kind == kKindDec128) {
          dst->extreme = Value::Numeric(
              Numeric128::FromRaw(AggStateLayout::LoadI64(rec, f.high_offset),
                                  static_cast<uint64_t>(AggStateLayout::LoadI64(
                                      rec, f.value_offset)),
                                  LoadScale(rec, f)));
        } else if (kind == kKindUInt64) {
          dst->extreme = Value(AggStateLayout::LoadI64(rec, f.value_offset))
                             .WithUnsigned();
        } else if (kind == kKindDate) {
          dst->extreme =
              Value::DateFromDays(AggStateLayout::LoadI64(rec, f.value_offset));
        } else if (kind == kKindTime) {
          dst->extreme = Value::TimeFromNanos(
              AggStateLayout::LoadI64(rec, f.value_offset));
        } else if (kind == kKindInt64) {
          dst->extreme = Value(AggStateLayout::LoadI64(rec, f.value_offset));
        } else if (kind == kKindDouble) {
          dst->extreme = Value(LoadDouble(rec, f));
        }
        break;
      default:
        return StatusError(SC::kInvalidArgument,
                           "unsupported compact aggregate demotion");
    }
    return Status::kSuccess;
  }

  Status FinishToChunks(PipelineContext* ctx,
                        const std::vector<const AggregateExpression*>& aggs,
                        const Schema& output_schema,
                        std::optional<size_t> output_limit,
                        std::vector<TileView>* out_chunks,
                        size_t* out_group_count) const {
    if (output_limit.has_value() && *output_limit < num_groups) {
      RETURN_IF_FAIL(CheckAllGroupSumOverflows(ctx, aggs));
    }
    const size_t total = output_limit.has_value()
                             ? std::min(num_groups, *output_limit)
                             : num_groups;
    *out_group_count = 0;
    if (total == 0) {
      return Status::kSuccess;
    }
    *out_group_count = total;
    const size_t nchunks =
        (total + kDefaultVectorSize - 1) / kDefaultVectorSize;
    ReserveGeometric(*out_chunks, nchunks);
    std::array<uint32_t, kDefaultVectorSize> gids_buf{};
    for (size_t base = 0; base < total; base += kDefaultVectorSize) {
      const size_t count = std::min(kDefaultVectorSize, total - base);
      for (size_t i = 0; i < count; ++i) {
        gids_buf[i] = static_cast<uint32_t>(base + i);
      }
      RETURN_IF_FAIL(EmitChunkForGids(
          ctx, aggs, output_schema,
          std::span<const uint32_t>(gids_buf.data(), count), out_chunks));
    }
    return Status::kSuccess;
  }

  Status FinishGidsToChunks(PipelineContext* ctx,
                            std::span<const uint32_t> gids,
                            const std::vector<const AggregateExpression*>& aggs,
                            const Schema& output_schema,
                            std::vector<TileView>* out_chunks,
                            size_t* out_group_count) const {
    *out_group_count = 0;
    const size_t total = gids.size();
    if (total == 0) {
      return Status::kSuccess;
    }
    *out_group_count = total;
    const size_t nchunks =
        (total + kDefaultVectorSize - 1) / kDefaultVectorSize;
    ReserveGeometric(*out_chunks, nchunks);
    for (size_t base = 0; base < total; base += kDefaultVectorSize) {
      const size_t count = std::min(kDefaultVectorSize, total - base);
      RETURN_IF_FAIL(EmitChunkForGids(ctx, aggs, output_schema,
                                      gids.subspan(base, count), out_chunks));
    }
    return Status::kSuccess;
  }

  [[nodiscard]] int CompareGroupSlots(
      uint32_t ga, uint32_t gb, const TopKHint& topk,
      const std::vector<const AggregateExpression*>& aggs) const {
    auto cmp_null = [](bool a_null, bool b_null, bool nulls_first) -> int {
      if (a_null == b_null) {
        return 0;
      }
      return nulls_first ? (a_null ? -1 : 1) : (a_null ? 1 : -1);
    };
    auto cmp_f64 = [](double a, double b, bool asc) -> int {
      const bool na_nan = std::isnan(a);
      const bool nb_nan = std::isnan(b);
      int c = 0;
      if (na_nan || nb_nan) {
        c = (na_nan && nb_nan) ? 0 : (na_nan ? -1 : 1);
      } else {
        c = (a < b) ? -1 : (a > b ? 1 : 0);
      }
      return asc ? c : -c;
    };
    auto cmp_i64 = [](int64_t a, int64_t b, bool asc) -> int {
      const int c = (a < b) ? -1 : (a > b ? 1 : 0);
      return asc ? c : -c;
    };

    for (const TopKHintKey& tk : topk.keys) {
      const size_t s = tk.agg_output_slot;
      if (s < ng) {
        const auto mask = static_cast<uint16_t>(1U << s);
        const bool a_null = (key_nulls[ga] & mask) != 0U;
        const bool b_null = (key_nulls[gb] & mask) != 0U;
        if (a_null || b_null) {
          if (const int nc = cmp_null(a_null, b_null, tk.nulls_first);
              nc != 0) {
            return nc;
          }
          continue;
        }
        if (key_types[s] == VT::kVarChar) {
          std::array<char, 8> ba{};
          std::array<char, 8> bb{};
          const std::string_view sa =
              StoredStringView(keys[(static_cast<size_t>(ga) * ng) + s], &ba);
          const std::string_view sb =
              StoredStringView(keys[(static_cast<size_t>(gb) * ng) + s], &bb);
          if (const int raw_c = sa.compare(sb); raw_c != 0) {
            const int c = raw_c < 0 ? -1 : 1;
            return tk.ascending ? c : -c;
          }
          continue;
        }
        if (key_types[s] == VT::kDouble) {
          const double da =
              std::bit_cast<double>(keys[(static_cast<size_t>(ga) * ng) + s]);
          const double db =
              std::bit_cast<double>(keys[(static_cast<size_t>(gb) * ng) + s]);
          if (const int c = cmp_f64(da, db, tk.ascending); c != 0) {
            return c;
          }
          continue;
        }
        if (const int c =
                cmp_i64(keys[(static_cast<size_t>(ga) * ng) + s],
                        keys[(static_cast<size_t>(gb) * ng) + s], tk.ascending);
            c != 0) {
          return c;
        }
        continue;
      }
      const size_t a = s - ng;
      const AggregateExpression* agg = aggs[a];
      if (agg == nullptr) {
        continue;
      }
      const uint8_t* ra = GroupPtr(ga);
      const uint8_t* rb = GroupPtr(gb);
      const AggFieldLayout& f = state_layout.fields[SlotIndex(a)];
      const uint8_t ka = GetKind(ra, f);
      const uint8_t kb = GetKind(rb, f);
      const int64_t ca = GetEffectiveCount(ra, f, ka);
      const int64_t cb = GetEffectiveCount(rb, f, kb);
      switch (agg->GetType()) {
        case AT::kCount:
          if (const int c = cmp_i64(ca, cb, tk.ascending); c != 0) {
            return c;
          }
          break;
        case AT::kAvg: {
          const bool a_null = (ca == 0);
          const bool b_null = (cb == 0);
          if (a_null || b_null) {
            if (const int nc = cmp_null(a_null, b_null, tk.nulls_first);
                nc != 0) {
              return nc;
            }
            break;
          }
          if (IsNumericKind(ka) && IsNumericKind(kb)) {
            const auto va = LoadNumericValue(ra, f, ka);
            const auto vb = LoadNumericValue(rb, f, kb);
            if (va.HasValue() && vb.HasValue()) {
              const auto aa =
                  Numeric128::Divide(va.Value(), Numeric128::FromInt64(ca, 0));
              const auto ab =
                  Numeric128::Divide(vb.Value(), Numeric128::FromInt64(cb, 0));
              if (aa.HasValue() && ab.HasValue()) {
                const int cmp = Numeric128::Compare(aa.Value(), ab.Value());
                if (cmp != 0) return tk.ascending ? cmp : -cmp;
                break;
              }
            }
          }
          const double va = SlotAverage(ra, f, ka, ca);
          const double vb = SlotAverage(rb, f, kb, cb);
          if (const int c = cmp_f64(va, vb, tk.ascending); c != 0) {
            return c;
          }
          break;
        }
        case AT::kAnyValue: {
          const bool a_null = (ka == kKindEmpty);
          const bool b_null = (kb == kKindEmpty);
          if (a_null || b_null) {
            if (const int nc = cmp_null(a_null, b_null, tk.nulls_first);
                nc != 0) {
              return nc;
            }
            break;
          }
          if (ka == kKindVarChar && kb == kKindVarChar) {
            std::array<char, 8> ba{};
            std::array<char, 8> bb{};
            const std::string_view sa = StoredStringView(
                AggStateLayout::LoadI64(ra, f.value_offset), &ba);
            const std::string_view sb = StoredStringView(
                AggStateLayout::LoadI64(rb, f.value_offset), &bb);
            if (const int raw_c = sa.compare(sb); raw_c != 0) {
              const int c = raw_c < 0 ? -1 : 1;
              return tk.ascending ? c : -c;
            }
            break;
          }
          if ((ka == kKindTimestamp || ka == kKindDatetime) && ka == kb) {
            const TimestampValue ta = LoadTimestampRaw(ra, f);
            const TimestampValue tb = LoadTimestampRaw(rb, f);
            if (const auto ord = ta <=> tb;
                ord != std::strong_ordering::equal) {
              const int c = ord < 0 ? -1 : 1;
              return tk.ascending ? c : -c;
            }
            break;
          }
          if (ka != kb && !(IsNumericKind(ka) && IsNumericKind(kb))) {
            const auto va = FinishSlotValue(agg, ra, f);
            const auto vb = FinishSlotValue(agg, rb, f);
            if (va.HasValue() && vb.HasValue()) {
              const int c = CompareForOrderBy(va.Value(), vb.Value());
              if (c != 0) return tk.ascending ? c : -c;
            }
            break;
          }
          [[fallthrough]];
        }
        case AT::kSum:
        case AT::kMin:
        case AT::kMax: {
          const bool a_null = (ka != kKindNan) && (ca == 0 || ka == kKindEmpty);
          const bool b_null = (kb != kKindNan) && (cb == 0 || kb == kKindEmpty);
          if (a_null || b_null) {
            if (const int nc = cmp_null(a_null, b_null, tk.nulls_first);
                nc != 0) {
              return nc;
            }
            break;
          }
          if (IsNumericKind(ka) && IsNumericKind(kb)) {
            const auto va = LoadNumericValue(ra, f, ka);
            const auto vb = LoadNumericValue(rb, f, kb);
            const int cmp =
                (va.HasValue() && vb.HasValue())
                    ? Numeric128::Compare(va.Value(), vb.Value())
                    : CompareWideNumeric(LoadAsWideNumeric(ra, f, ka),
                                         LoadAsWideNumeric(rb, f, kb));
            if (cmp != 0) return tk.ascending ? cmp : -cmp;
            break;
          }
          if (ka == kKindUInt64 && kb == kKindUInt64) {
            const auto ua =
                f.has_high ? LoadUInt128(ra, f)
                           : platform::UInt128{static_cast<uint64_t>(
                                 AggStateLayout::LoadI64(ra, f.value_offset))};
            const auto ub =
                f.has_high ? LoadUInt128(rb, f)
                           : platform::UInt128{static_cast<uint64_t>(
                                 AggStateLayout::LoadI64(rb, f.value_offset))};
            if (ua != ub) {
              const int c = ua < ub ? -1 : 1;
              return tk.ascending ? c : -c;
            }
            break;
          }
          if (IsIntLikeKind(ka) && ka == kb) {
            if (const int c = cmp_i64(
                    AggStateLayout::LoadI64(ra, f.value_offset),
                    AggStateLayout::LoadI64(rb, f.value_offset), tk.ascending);
                c != 0) {
              return c;
            }
            break;
          }
          if (const int c = cmp_f64(SlotAsDouble(ra, f, ka),
                                    SlotAsDouble(rb, f, kb), tk.ascending);
              c != 0) {
            return c;
          }
          break;
        }
        default:
          break;
      }
    }
    return 0;
  }

  // R16: leading-key TopN fence shared across disjoint partition merges.
  struct LeadKeyBound {
    bool valid{false};
    bool is_null{false};
    bool is_double{false};
    int64_t i64{0};
    double f64{0.0};
  };

  [[nodiscard]] static int CompareLeadKeyBound(const LeadKeyBound& a,
                                               const LeadKeyBound& b,
                                               const TopKHintKey& tk) noexcept {
    if (a.is_null || b.is_null) {
      if (a.is_null == b.is_null) return 0;
      return tk.nulls_first ? (a.is_null ? -1 : 1) : (a.is_null ? 1 : -1);
    }
    if (a.is_double) {
      const bool an = std::isnan(a.f64);
      const bool bn = std::isnan(b.f64);
      const int c = (an || bn) ? ((an && bn) ? 0 : (an ? -1 : 1))
                               : (a.f64 < b.f64 ? -1 : (a.f64 > b.f64 ? 1 : 0));
      return tk.ascending ? c : -c;
    }
    const int c = a.i64 < b.i64 ? -1 : (a.i64 > b.i64 ? 1 : 0);
    return tk.ascending ? c : -c;
  }

  class SharedLeadFence {
   public:
    explicit SharedLeadFence(TopKHintKey key_spec) noexcept
        : key_spec_(key_spec) {}
    [[nodiscard]] const TopKHintKey& KeySpec() const noexcept {
      return key_spec_;
    }
    [[nodiscard]] LeadKeyBound Snapshot() const {
      const std::lock_guard<std::mutex> lock(mu_);
      return bound_;
    }
    void Tighten(LeadKeyBound cand) {
      cand.valid = true;
      const std::lock_guard<std::mutex> lock(mu_);
      if (!bound_.valid || CompareLeadKeyBound(cand, bound_, key_spec_) < 0) {
        bound_ = cand;
      }
    }

   private:
    TopKHintKey key_spec_;
    mutable std::mutex mu_;
    LeadKeyBound bound_;
  };

  // R16: exact, exception-free scalar HAVING comparison pushed before
  // `EmitChunkForGids` (after `CheckAllGroupSumOverflows`).
  struct HavingBound {
    size_t slot{0};
    BinaryOperation op{BinaryOperation::kEquals};
    bool is_double{false};
    int64_t i64{0};
    double f64{0.0};
    ValueType slot_type{VT::kNull};
  };

  [[nodiscard]] static bool SupportsLeadKeyFence(
      const TopKHintKey& tk, size_t ng,
      const std::vector<const AggregateExpression*>& aggs,
      const Schema& output_schema) noexcept {
    if (tk.collation != Collation::kNone ||
        tk.agg_output_slot >= output_schema.ColumnCount() ||
        tk.agg_output_slot >= ng + aggs.size()) {
      return false;
    }
    const Column& sc = output_schema.GetColumn(tk.agg_output_slot);
    if (sc.GetCollation() != 0) return false;
    const VT vt = sc.Type();
    const bool scalar_ok = (vt == VT::kInt64 && !sc.IsUnsigned()) ||
                           vt == VT::kDate || vt == VT::kTime ||
                           vt == VT::kDouble;
    if (!scalar_ok) return false;
    if (tk.agg_output_slot < ng) return true;
    const AggregateExpression* agg = aggs[tk.agg_output_slot - ng];
    if (agg == nullptr) return false;
    const AT at = agg->GetType();
    if (at == AT::kCount) return vt == VT::kInt64;
    if (at == AT::kSum) {
      const PartialAggMode pm = agg->GetPartialMode();
      return pm != PartialAggMode::kPartial && pm != PartialAggMode::kCombine &&
             ((vt == VT::kInt64 && !sc.IsUnsigned()) || vt == VT::kDouble);
    }
    return at == AT::kMin || at == AT::kMax;
  }

  [[nodiscard]] bool ExtractLeadKeyBound(
      uint32_t g, const TopKHintKey& tk,
      const std::vector<const AggregateExpression*>& aggs,
      const Schema& output_schema, LeadKeyBound* out) const noexcept {
    const size_t s = tk.agg_output_slot;
    const Column& sc = output_schema.GetColumn(s);
    const bool expect_dbl = (sc.Type() == VT::kDouble);
    out->valid = false;
    out->is_double = expect_dbl;
    if (s < ng) {
      const auto mask = static_cast<uint16_t>(1U << s);
      if ((key_nulls[g] & mask) != 0U) {
        out->is_null = true;
        out->valid = true;
        return true;
      }
      if (expect_dbl) {
        if (key_types[s] != VT::kDouble) return false;
        out->is_null = false;
        out->f64 =
            std::bit_cast<double>(keys[(static_cast<size_t>(g) * ng) + s]);
        out->valid = true;
        return true;
      }
      if (key_types[s] != sc.Type()) return false;
      out->is_null = false;
      out->i64 = keys[(static_cast<size_t>(g) * ng) + s];
      out->valid = true;
      return true;
    }
    const size_t a = s - ng;
    const AggregateExpression* agg = aggs[a];
    if (agg == nullptr) return false;
    const uint8_t* rec = GroupPtr(g);
    const AggFieldLayout& f = state_layout.fields[SlotIndex(a)];
    const uint8_t kind = GetKind(rec, f);
    const int64_t cnt = GetEffectiveCount(rec, f, kind);
    if (agg->GetType() == AT::kCount) {
      if (expect_dbl) return false;
      out->is_null = false;
      out->i64 = cnt;
      out->valid = true;
      return true;
    }
    const bool is_null = (kind != kKindNan) && (cnt == 0 || kind == kKindEmpty);
    if (is_null) {
      out->is_null = true;
      out->valid = true;
      return true;
    }
    if (expect_dbl) {
      if (kind != kKindDouble && kind != kKindNan && kind != kKindExact) {
        return false;
      }
      out->is_null = false;
      out->f64 = SlotAsDouble(rec, f, kind);
      out->valid = true;
      return true;
    }
    if (!IsIntLikeKind(kind)) return false;
    out->is_null = false;
    out->i64 = AggStateLayout::LoadI64(rec, f.value_offset);
    out->valid = true;
    return true;
  }

  [[nodiscard]] bool MatchesHavingBounds(
      uint32_t g, std::span<const HavingBound> bounds,
      const std::vector<const AggregateExpression*>& aggs,
      bool* saw_unexpected) const noexcept {
    auto eval_i128 = [](platform::Int128 lv, int64_t rv,
                        BinaryOperation op) noexcept -> bool {
      const platform::Int128 r{rv};
      switch (op) {
        case BinaryOperation::kEquals:
          return lv == r;
        case BinaryOperation::kNotEquals:
          return lv != r;
        case BinaryOperation::kLessThan:
          return lv < r;
        case BinaryOperation::kLessThanEquals:
          return lv <= r;
        case BinaryOperation::kGreaterThan:
          return lv > r;
        case BinaryOperation::kGreaterThanEquals:
          return lv >= r;
        default:
          return true;
      }
    };
    auto eval_dbl = [](double lv, double rv,
                       BinaryOperation op) noexcept -> bool {
      switch (op) {
        case BinaryOperation::kEquals:
          return lv == rv;
        case BinaryOperation::kLessThan:
          return lv < rv;
        case BinaryOperation::kLessThanEquals:
          return lv <= rv;
        case BinaryOperation::kGreaterThan:
          return lv > rv;
        case BinaryOperation::kGreaterThanEquals:
          return lv >= rv;
        default:
          return true;
      }
    };
    for (const HavingBound& b : bounds) {
      const size_t s = b.slot;
      if (s < ng) {
        const auto mask = static_cast<uint16_t>(1U << s);
        if ((key_nulls[g] & mask) != 0U) return false;
        if (b.is_double) {
          if (key_types[s] != VT::kDouble) {
            *saw_unexpected = true;
            continue;
          }
          const double v =
              std::bit_cast<double>(keys[(static_cast<size_t>(g) * ng) + s]);
          if (!eval_dbl(v, b.f64, b.op)) return false;
        } else {
          if (key_types[s] != b.slot_type) {
            *saw_unexpected = true;
            continue;
          }
          if (!eval_i128(
                  platform::Int128{keys[(static_cast<size_t>(g) * ng) + s]},
                  b.i64, b.op)) {
            return false;
          }
        }
        continue;
      }
      const size_t a = s - ng;
      const AggregateExpression* agg = aggs[a];
      const uint8_t* rec = GroupPtr(g);
      const AggFieldLayout& f = state_layout.fields[SlotIndex(a)];
      const uint8_t kind = GetKind(rec, f);
      const int64_t cnt = GetEffectiveCount(rec, f, kind);
      if (agg->GetType() == AT::kCount) {
        if (!eval_i128(platform::Int128{cnt}, b.i64, b.op)) return false;
        continue;
      }
      const bool is_null =
          (kind != kKindNan) && (cnt == 0 || kind == kKindEmpty);
      if (is_null) return false;
      if (b.is_double) {
        if (kind != kKindDouble && kind != kKindNan && kind != kKindExact) {
          *saw_unexpected = true;
          continue;
        }
        if (!eval_dbl(SlotAsDouble(rec, f, kind), b.f64, b.op)) return false;
      } else if (agg->GetType() == AT::kSum) {
        if (kind != kKindInt64) {
          *saw_unexpected = true;
          continue;
        }
        if (!eval_i128(AggStateLayout::LoadInt128(rec, f), b.i64, b.op)) {
          return false;
        }
      } else {
        if (!IsIntLikeKind(kind)) {
          *saw_unexpected = true;
          continue;
        }
        if (!eval_i128(
                platform::Int128{AggStateLayout::LoadI64(rec, f.value_offset)},
                b.i64, b.op)) {
          return false;
        }
      }
    }
    return true;
  }

  static void ExtractHavingBounds(
      const Expression& having_pred, const std::vector<Expression>& conjuncts,
      const Schema& output_schema, size_t ng,
      const std::vector<const AggregateExpression*>& aggs,
      std::vector<HavingBound>* out, bool* all_exact) {
    out->clear();
    *all_exact = false;
    if (!having_pred) return;
    const size_t ncols = output_schema.ColumnCount();
    if (ncols != ng + aggs.size()) return;
    std::vector<Expression> single;
    const std::vector<Expression>* list = &conjuncts;
    if (conjuncts.empty()) {
      single.push_back(having_pred);
      list = &single;
    }
    for (const Expression& conj : *list) {
      if (!conj ||
          !SafeToReduceEvaluationCountWithSchema(conj, output_schema)) {
        out->clear();
        return;
      }
    }
    auto flip_op = [](BinaryOperation op) noexcept -> BinaryOperation {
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
    for (const Expression& conj : *list) {
      if (conj->Type() != TypeTag::kBinaryExp) continue;
      const auto& bin = conj->AsBinaryExpression();
      if (!bin.Left() || !bin.Right()) continue;
      BinaryOperation op = bin.Op();
      const bool is_cmp = op == BinaryOperation::kEquals ||
                          op == BinaryOperation::kNotEquals ||
                          op == BinaryOperation::kLessThan ||
                          op == BinaryOperation::kLessThanEquals ||
                          op == BinaryOperation::kGreaterThan ||
                          op == BinaryOperation::kGreaterThanEquals;
      if (!is_cmp) continue;
      const bool flipped = bin.Left()->Type() == TypeTag::kConstantValue &&
                           bin.Right()->Type() == TypeTag::kColumnValue;
      const bool normal = !flipped &&
                          bin.Left()->Type() == TypeTag::kColumnValue &&
                          bin.Right()->Type() == TypeTag::kConstantValue;
      if (!flipped && !normal) continue;
      if (flipped) op = flip_op(op);
      const Expression& col_e = flipped ? bin.Right() : bin.Left();
      const Expression& lit_e = flipped ? bin.Left() : bin.Right();
      if (ContainsParameterSlot(lit_e)) continue;
      const Value& v = lit_e->AsConstantValue().GetValue();
      if (v.IsNull()) continue;
      const int off =
          output_schema.Offset(col_e->AsColumnValue().GetColumnName());
      if (off < 0 || static_cast<size_t>(off) >= ncols) continue;
      const auto slot = static_cast<size_t>(off);
      const Column& sc = output_schema.GetColumn(slot);
      if (sc.GetCollation() != 0 || sc.IsUnsigned()) continue;
      const VT vt = sc.Type();
      if (slot >= ng) {
        const AggregateExpression* agg = aggs[slot - ng];
        if (agg == nullptr) continue;
        const AT at = agg->GetType();
        if (at == AT::kCount) {
          if (vt != VT::kInt64) continue;
        } else if (at == AT::kSum) {
          const PartialAggMode pm = agg->GetPartialMode();
          if (pm == PartialAggMode::kPartial ||
              pm == PartialAggMode::kCombine) {
            continue;
          }
          if (vt != VT::kInt64 && vt != VT::kDouble) continue;
        } else if (at != AT::kMin && at != AT::kMax) {
          continue;
        }
      }
      HavingBound b;
      b.slot = slot;
      b.op = op;
      b.slot_type = vt;
      if (vt == VT::kDouble) {
        if (op == BinaryOperation::kNotEquals || v.type != VT::kDouble ||
            std::isnan(v.value.double_value)) {
          continue;
        }
        b.is_double = true;
        b.f64 = v.value.double_value;
      } else if (vt == VT::kInt64 || vt == VT::kDate || vt == VT::kTime) {
        if (v.type != vt || v.IsUnsigned()) continue;
        b.is_double = false;
        b.i64 = v.value.int_value;
      } else {
        continue;
      }
      out->push_back(b);
    }
    *all_exact = !out->empty() && out->size() == list->size();
  }

  Status FinishTopKToChunks(PipelineContext* ctx,
                            const std::vector<const AggregateExpression*>& aggs,
                            const Schema& output_schema, const TopKHint& topk,
                            std::vector<TileView>* out_chunks,
                            size_t* out_group_count, bool sort_all = false,
                            size_t offset = 0,
                            SharedLeadFence* shared_fence = nullptr,
                            uint64_t* pruned_out = nullptr) const {
    if (topk.keys.empty()) {
      return FinishToChunks(ctx, aggs, output_schema, std::nullopt, out_chunks,
                            out_group_count);
    }
    for (const TopKHintKey& tk : topk.keys) {
      if (tk.agg_output_slot >= ng + na) {
        return FinishToChunks(ctx, aggs, output_schema, std::nullopt,
                              out_chunks, out_group_count);
      }
    }
    const size_t k = topk.keep_count;
    if (k == 0 || offset >= num_groups || offset >= k) {
      RETURN_IF_FAIL(CheckAllGroupSumOverflows(ctx, aggs));
      *out_group_count = 0;
      return Status::kSuccess;
    }
    // L-P1-7: fuse SUM overflow checks into the TopK scan pass so discarded
    // groups still report overflow without scanning all groups twice.
    std::array<const AggFieldLayout*, 32> sum_fields{};
    size_t num_sum_fields = 0;
    for (size_t a = 0; a < na; ++a) {
      if (aggs[a] != nullptr && aggs[a]->GetType() == AT::kSum &&
          aggs[a]->GetPartialMode() != PartialAggMode::kPartial &&
          aggs[a]->GetPartialMode() != PartialAggMode::kCombine &&
          (agg_expected_types[a] == VT::kInt64 ||
           agg_expected_types[a] == VT::kDouble ||
           agg_expected_types[a] == VT::kNumeric ||
           agg_expected_types[a] == VT::kNull)) {
        if (num_sum_fields == sum_fields.size()) {
          RETURN_IF_FAIL(CheckAllGroupSumOverflows(ctx, aggs));
          num_sum_fields = 0;
          break;
        }
        sum_fields[num_sum_fields++] = &state_layout.fields[SlotIndex(a)];
      }
    }
    auto may_overflow = [&](uint32_t g) noexcept -> bool {
      const uint8_t* rec = GroupPtr(g);
      for (size_t i = 0; i < num_sum_fields; ++i) {
        const AggFieldLayout& f = *sum_fields[i];
        const uint8_t kind = GetKind(rec, f);
        if (kind == kKindInt64) {
          if (f.has_count &&
              AggStateLayout::LoadI64(rec, f.count_offset) <= 0) {
            continue;
          }
          const platform::Int128 v = AggStateLayout::LoadInt128(rec, f);
          if (v < platform::Int128{INT64_MIN} ||
              v > platform::Int128{INT64_MAX}) [[unlikely]] {
            return true;
          }
        } else if (kind != kKindEmpty && kind != kKindDouble) [[unlikely]] {
          return true;
        }
      }
      return false;
    };
    auto verify_group_overflow = [&](uint32_t g) -> Status {
      const uint8_t* rec = GroupPtr(g);
      for (size_t i = 0; i < num_sum_fields; ++i) {
        const Status st = CheckGroupSumOverflow(rec, *sum_fields[i]);
        if (!st.ok()) return st;
      }
      return Status::kSuccess;
    };
    const bool use_fence =
        shared_fence != nullptr &&
        SupportsLeadKeyFence(shared_fence->KeySpec(), ng, aggs, output_schema);
    const LeadKeyBound snap =
        use_fence ? shared_fence->Snapshot() : LeadKeyBound{};
    auto strictly_worse_than_fence = [&](uint32_t g) noexcept -> bool {
      if (!snap.valid) return false;
      LeadKeyBound gb;
      return ExtractLeadKeyBound(g, shared_fence->KeySpec(), aggs,
                                 output_schema, &gb) &&
             CompareLeadKeyBound(gb, snap, shared_fence->KeySpec()) > 0;
    };
    if (num_groups <= k && !sort_all && offset == 0 && !snap.valid) {
      if (use_fence && num_groups == k && num_groups > 0) {
        auto heap_cmp = [this, &topk, &aggs](uint32_t lhs, uint32_t rhs) {
          const int c = CompareGroupSlots(lhs, rhs, topk, aggs);
          return c != 0 ? (c < 0) : (lhs < rhs);
        };
        if (num_sum_fields > 0 && may_overflow(0)) [[unlikely]] {
          RETURN_IF_FAIL(verify_group_overflow(0));
        }
        uint32_t worst = 0;
        for (uint32_t g = 1; g < static_cast<uint32_t>(num_groups); ++g) {
          if (num_sum_fields > 0 && may_overflow(g)) [[unlikely]] {
            RETURN_IF_FAIL(verify_group_overflow(g));
          }
          if (heap_cmp(worst, g)) worst = g;
        }
        LeadKeyBound wb;
        if (ExtractLeadKeyBound(worst, shared_fence->KeySpec(), aggs,
                                output_schema, &wb)) {
          shared_fence->Tighten(wb);
        }
      }
      return FinishToChunks(ctx, aggs, output_schema, std::nullopt, out_chunks,
                            out_group_count);
    }

    auto heap_cmp = [this, &topk, &aggs](uint32_t lhs, uint32_t rhs) {
      const int c = CompareGroupSlots(lhs, rhs, topk, aggs);
      return c != 0 ? (c < 0) : (lhs < rhs);
    };
    std::vector<uint32_t> heap;
    uint64_t pruned = 0;
    if (snap.valid) {
      heap.reserve(std::min(num_groups, k));
      for (uint32_t g = 0; g < static_cast<uint32_t>(num_groups); ++g) {
        if ((g & 4095U) == 0) RETURN_IF_FAIL(CheckOocCancel(ctx));
        if (num_sum_fields > 0 && may_overflow(g)) [[unlikely]] {
          RETURN_IF_FAIL(verify_group_overflow(g));
        }
        if (strictly_worse_than_fence(g)) {
          ++pruned;
          continue;
        }
        if (heap.size() < k) {
          heap.push_back(g);
          if (heap.size() == k) {
            std::make_heap(heap.begin(), heap.end(), heap_cmp);
          }
        } else if (heap_cmp(g, heap.front())) {
          std::pop_heap(heap.begin(), heap.end(), heap_cmp);
          heap.back() = g;
          std::push_heap(heap.begin(), heap.end(), heap_cmp);
        }
      }
      if (pruned_out != nullptr) *pruned_out += pruned;
      if (heap.size() == k) {
        LeadKeyBound wb;
        if (ExtractLeadKeyBound(heap.front(), shared_fence->KeySpec(), aggs,
                                output_schema, &wb)) {
          shared_fence->Tighten(wb);
        }
        std::sort_heap(heap.begin(), heap.end(), heap_cmp);
      } else if (sort_all || offset > 0) {
        std::sort(heap.begin(), heap.end(), heap_cmp);
      }
    } else if (num_groups <= k) {
      heap.resize(num_groups);
      for (uint32_t g = 0; g < static_cast<uint32_t>(num_groups); ++g) {
        if ((g & 4095U) == 0) RETURN_IF_FAIL(CheckOocCancel(ctx));
        if (num_sum_fields > 0 && may_overflow(g)) [[unlikely]] {
          RETURN_IF_FAIL(verify_group_overflow(g));
        }
        heap[g] = g;
      }
      std::sort(heap.begin(), heap.end(), heap_cmp);
      if (use_fence && heap.size() == k) {
        LeadKeyBound wb;
        if (ExtractLeadKeyBound(heap.back(), shared_fence->KeySpec(), aggs,
                                output_schema, &wb)) {
          shared_fence->Tighten(wb);
        }
      }
    } else {
      heap.reserve(k);
      for (uint32_t g = 0; g < static_cast<uint32_t>(k); ++g) {
        if ((g & 4095U) == 0) RETURN_IF_FAIL(CheckOocCancel(ctx));
        if (num_sum_fields > 0 && may_overflow(g)) [[unlikely]] {
          RETURN_IF_FAIL(verify_group_overflow(g));
        }
        heap.push_back(g);
      }
      std::make_heap(heap.begin(), heap.end(), heap_cmp);
      for (auto g = static_cast<uint32_t>(k);
           g < static_cast<uint32_t>(num_groups); ++g) {
        if ((g & 4095U) == 0) {
          RETURN_IF_FAIL(CheckOocCancel(ctx));
        }
        if (num_sum_fields > 0 && may_overflow(g)) [[unlikely]] {
          RETURN_IF_FAIL(verify_group_overflow(g));
        }
        if (heap_cmp(g, heap.front())) {
          std::pop_heap(heap.begin(), heap.end(), heap_cmp);
          heap.back() = g;
          std::push_heap(heap.begin(), heap.end(), heap_cmp);
        }
      }
      if (use_fence) {
        LeadKeyBound wb;
        if (ExtractLeadKeyBound(heap.front(), shared_fence->KeySpec(), aggs,
                                output_schema, &wb)) {
          shared_fence->Tighten(wb);
        }
      }
      std::sort_heap(heap.begin(), heap.end(), heap_cmp);
    }
    if (offset >= heap.size()) {
      *out_group_count = 0;
      return Status::kSuccess;
    }
    const size_t emit_len = heap.size() - offset;
    *out_group_count = emit_len;
    return EmitChunkForGids(
        ctx, aggs, output_schema,
        std::span<const uint32_t>(heap.data() + offset, emit_len), out_chunks);
  }

  size_t ng{0};
  size_t na{0};
  const CompactLayout& layout;
  AggStateLayout state_layout;
  size_t num_groups{0};
  bool dense_active{false};
  bool has_varchar_key{false};
  bool has_varchar_agg{false};
  size_t agg_str_arena_bytes{0};
  size_t charged_agg_str_arena_bytes{0};
  int64_t dense_base{0};
  int64_t dense_base1{0};
  size_t dense_span{0};
  size_t dense_span0{0};
  size_t dense_span1{0};
  size_t dense_stride1{0};
  uint32_t dense_null_gid{kEmptyBucket};
  std::vector<uint32_t> dense_gids;
  std::vector<int64_t> keys;
  std::vector<uint16_t> key_nulls;
  std::vector<uint64_t> key_hashes;
  std::vector<uint64_t> state_words;
  std::vector<BucketEntry> buckets;
  uint32_t miss_split_skip_tiles{0};
  uint32_t preagg_bypass_tiles_left{0};
  std::string str_arena;
  std::vector<ValueType> key_types;
  std::vector<ValueType> agg_expected_types;
  std::vector<size_t> initialized_sums;
  // C11: direct dictionary-code -> gid lookup tables for 1-key and 2-key
  // uncollated kDict GROUP BY. Invalidated on Reset()/FlushCompactInto.
  static constexpr uint32_t kMaxDictPairSlots = 2048;
  uint64_t dict1_id{0};
  uint64_t dict1_gen{0};
  uint32_t dict1_size{0};
  bool dict1_valid{false};
  std::array<uint32_t, 257> dict1_code_to_gid{};
  uint64_t dict2_id0{0};
  uint64_t dict2_gen0{0};
  uint32_t dict2_size0{0};
  uint64_t dict2_id1{0};
  uint64_t dict2_gen1{0};
  uint32_t dict2_size1{0};
  bool dict2_valid{false};
  std::vector<uint32_t> dict2_pair_to_gid;
};

namespace {

bool CanMergeCompactPartialAggs(
    const std::vector<const AggregateExpression*>& aggs) noexcept {
  for (const AggregateExpression* agg : aggs) {
    if (agg == nullptr) continue;
    const AT at = agg->GetType();
    if (at != AT::kCount && at != AT::kSum && at != AT::kAvg &&
        at != AT::kMin && at != AT::kMax && at != AT::kAnyValue) {
      return false;
    }
    if ((!LambAggregateTraits::SimpleRawInput(*agg) &&
         !LambAggregateTraits::IsPartialSumAvgInput(*agg)) ||
        agg->SecondaryArg() != nullptr || !agg->TrailingArgs().empty() ||
        agg->HavingCondition() != nullptr) {
      return false;
    }
  }
  return true;
}

template <typename T>
bool ReadPodLE(std::string_view* src, T* out) noexcept {
  if (src->size() < sizeof(T)) return false;
  std::memcpy(out, src->data(), sizeof(T));
  src->remove_prefix(sizeof(T));
  return true;
}

bool CanFeedDirectTopN(const OocSortSink& topn, const Schema& output_schema,
                       size_t ng,
                       const std::vector<const AggregateExpression*>& aggs,
                       HighTopKHint* out_hint, size_t* out_offset,
                       size_t* out_limit) {
  if (topn.WithTies() || !topn.Limit().has_value() || topn.Keys().empty()) {
    return false;
  }
  const size_t ncols = output_schema.ColumnCount();
  if (ncols != ng + aggs.size() || ncols == 0) {
    return false;
  }
  if (topn.HasOutputProjection()) {
    for (const slot_t s : *topn.OutputProjection()) {
      if (s >= ncols) return false;
    }
  }
  const size_t limit = *topn.Limit();
  const size_t offset = topn.Offset();
  if (offset > std::numeric_limits<size_t>::max() - limit ||
      limit + offset > 16384) {
    return false;
  }
  std::vector<HighTopKHint::Key> keys;
  keys.reserve(topn.Keys().size());
  for (const OocSortSink::KeySpec& k : topn.Keys()) {
    if (k.collation != Collation::kNone) return false;
    std::optional<size_t> slot = k.column_slot;
    if (!slot.has_value() && k.expression &&
        k.expression->Type() == TypeTag::kColumnValue) {
      if (const int off = output_schema.Offset(
              k.expression->AsColumnValue().GetColumnName());
          off >= 0) {
        slot = static_cast<size_t>(off);
      }
    }
    if (!slot.has_value() || *slot >= ncols) return false;
    const Column& sc = output_schema.GetColumn(*slot);
    if (sc.GetCollation() != 0 || sc.IsVector()) return false;
    const VT vt = sc.Type();
    if (*slot < ng) {
      if (vt == VT::kInt64) {
        if (sc.IsUnsigned()) return false;
      } else if (vt == VT::kVarChar) {
        if (UNLIKELY(HasComplianceEnumRanks())) return false;
      } else if (vt != VT::kDate && vt != VT::kTime && vt != VT::kDouble &&
                 vt != VT::kNull) {
        return false;
      }
    } else {
      const AggregateExpression* agg = aggs[*slot - ng];
      if (agg == nullptr) return false;
      const AT at = agg->GetType();
      if (at != AT::kCount && at != AT::kSum && at != AT::kAvg &&
          at != AT::kMin && at != AT::kMax) {
        return false;
      }
      const PartialAggMode pm = agg->GetPartialMode();
      if (pm == PartialAggMode::kPartial || pm == PartialAggMode::kCombine) {
        return false;
      }
      if (vt != VT::kInt64 && vt != VT::kDate && vt != VT::kTime &&
          vt != VT::kDouble && vt != VT::kNumeric && vt != VT::kNull) {
        return false;
      }
    }
    keys.push_back({.agg_output_slot = *slot,
                    .ascending = k.ascending,
                    .nulls_first = k.nulls_first.value_or(k.ascending),
                    .collation = Collation::kNone});
  }
  out_hint->keys = std::move(keys);
  out_hint->keep_count = limit + offset;
  *out_offset = offset;
  *out_limit = limit;
  return true;
}

void ApplyTopNProjection(const std::optional<std::vector<slot_t>>& proj,
                         std::vector<TileView>* chunks) {
  if (!proj.has_value() || chunks == nullptr) return;
  for (TileView& chunk : *chunks) {
    std::vector<TileColumnView> cols;
    cols.reserve(proj->size());
    for (const slot_t s : *proj) {
      cols.push_back(chunk.Col(s));
    }
    chunk.SetColumns(chunk.PhysicalSize(), std::move(cols));
  }
}

bool TileColumnSupportedForDirectTopN(const TileColumnView& cv) noexcept {
  if (cv.encoding == TileEncoding::kRowRef || cv.is_heterogeneous ||
      cv.has_mixed_collation || cv.is_json || cv.is_bool) {
    return false;
  }
  if (cv.logical_type == VT::kNull ||
      cv.phys_type.kind == PhysTypeKind::kNull) {
    return true;
  }
  switch (cv.logical_type) {
    case VT::kInt64:
    case VT::kDate:
    case VT::kTime:
      return tile_detail::IsIntLikePhysKind(cv.phys_type.kind);
    case VT::kDouble:
      return cv.phys_type.kind == PhysTypeKind::kF64;
    case VT::kTimestamp:
    case VT::kDatetime:
      return cv.phys_type.kind == PhysTypeKind::kTs128;
    case VT::kInterval:
      return cv.phys_type.kind == PhysTypeKind::kInterval24;
    case VT::kVarChar:
    case VT::kBytes:
      return cv.phys_type.kind == PhysTypeKind::kSlice16;
    case VT::kNumeric:
      return cv.phys_type.kind == PhysTypeKind::kDec64 ||
             cv.phys_type.kind == PhysTypeKind::kDec128;
    default:
      return false;
  }
}

int CompareTileTopKCells(const TileColumnView& ca, uint32_t pa,
                         const TileColumnView& cb, uint32_t pb,
                         const HighTopKHint::Key& tk) noexcept {
  const bool an = pa == kNullRowIndex || ca.logical_type == VT::kNull ||
                  ca.phys_type.kind == PhysTypeKind::kNull ||
                  ca.IsNullPhysical(pa);
  const bool bn = pb == kNullRowIndex || cb.logical_type == VT::kNull ||
                  cb.phys_type.kind == PhysTypeKind::kNull ||
                  cb.IsNullPhysical(pb);
  if (an || bn) {
    if (an == bn) return 0;
    return tk.nulls_first ? (an ? -1 : 1) : (an ? 1 : -1);
  }
  const bool asc = tk.ascending;
  switch (ca.logical_type) {
    case VT::kInt64:
      if (ca.IsUnsigned()) {
        const auto ua =
            static_cast<uint64_t>(tile_detail::ReadIntPhysical(ca, pa));
        const auto ub =
            static_cast<uint64_t>(tile_detail::ReadIntPhysical(cb, pb));
        const int c = ua < ub ? -1 : (ua > ub ? 1 : 0);
        return asc ? c : -c;
      }
      [[fallthrough]];
    case VT::kDate:
    case VT::kTime: {
      const int64_t la = tile_detail::ReadIntPhysical(ca, pa);
      const int64_t rb = tile_detail::ReadIntPhysical(cb, pb);
      const int c = la < rb ? -1 : (la > rb ? 1 : 0);
      return asc ? c : -c;
    }
    case VT::kDouble: {
      const double da = tile_detail::ReadDoublePhysical(ca, pa);
      const double db = tile_detail::ReadDoublePhysical(cb, pb);
      const bool na = std::isnan(da);
      const bool nb = std::isnan(db);
      const int c = (na || nb) ? ((na && nb) ? 0 : (na ? -1 : 1))
                               : (da < db ? -1 : (da > db ? 1 : 0));
      return asc ? c : -c;
    }
    case VT::kNumeric: {
      const int c =
          Numeric128::Compare(tile_detail::ReadNumericPhysical(ca, pa),
                              tile_detail::ReadNumericPhysical(cb, pb));
      return asc ? c : -c;
    }
    case VT::kVarChar:
    case VT::kBytes: {
      const int raw = tile_detail::ReadSlicePhysical(ca, pa).View().compare(
          tile_detail::ReadSlicePhysical(cb, pb).View());
      const int c = raw < 0 ? -1 : (raw > 0 ? 1 : 0);
      return asc ? c : -c;
    }
    default:
      return 0;
  }
}

Status MergeTopKFromTiles(PipelineContext* ctx,
                          std::span<const TileView> chunks,
                          const Schema& output_schema, const HighTopKHint& hint,
                          size_t offset, std::vector<TileView>* out_chunks,
                          size_t* out_count, bool* handled) {
  *handled = false;
  *out_count = 0;
  const size_t ncols = output_schema.ColumnCount();
  std::vector<const TileColumnView*> proto(ncols, nullptr);
  size_t total_rows = 0;
  for (const TileView& t : chunks) {
    if (t.Empty()) continue;
    if (t.ColumnCount() != ncols) return Status::kSuccess;
    for (size_t c = 0; c < ncols; ++c) {
      const TileColumnView& cv = t.Col(c);
      if (!TileColumnSupportedForDirectTopN(cv)) return Status::kSuccess;
      if (cv.logical_type != VT::kNull &&
          cv.phys_type.kind != PhysTypeKind::kNull) {
        if (proto[c] == nullptr) {
          proto[c] = &cv;
        } else if (proto[c]->logical_type != cv.logical_type ||
                   proto[c]->IsUnsigned() != cv.IsUnsigned() ||
                   proto[c]->collation != cv.collation ||
                   proto[c]->phys_type.kind != cv.phys_type.kind ||
                   proto[c]->phys_type.scale != cv.phys_type.scale) {
          return Status::kSuccess;
        }
      }
    }
    total_rows += t.Size();
  }
  const size_t keep = hint.keep_count;
  if (keep == 0 || total_rows == 0 || offset >= total_rows || offset >= keep) {
    *handled = true;
    return Status::kSuccess;
  }
  struct RowRef {
    uint32_t chunk;
    uint32_t phys;
    uint32_t seq;
  };
  auto less = [&](const RowRef& a, const RowRef& b) noexcept {
    const TileView& ta = chunks[a.chunk];
    const TileView& tb = chunks[b.chunk];
    for (const HighTopKHint::Key& tk : hint.keys) {
      const int c =
          CompareTileTopKCells(ta.Col(tk.agg_output_slot), a.phys,
                               tb.Col(tk.agg_output_slot), b.phys, tk);
      if (c != 0) return c < 0;
    }
    return a.seq < b.seq;
  };
  std::vector<RowRef> heap;
  heap.reserve(std::min(total_rows, keep));
  uint32_t seq = 0;
  for (uint32_t ci = 0; ci < chunks.size(); ++ci) {
    const TileView& t = chunks[ci];
    for (uint32_t r = 0; r < t.Size(); ++r) {
      if ((seq & 4095U) == 0) RETURN_IF_FAIL(CheckOocCancel(ctx));
      const RowRef ref{ci, t.MapRow(r), seq++};
      if (heap.size() < keep) {
        heap.push_back(ref);
        if (heap.size() == keep) {
          std::make_heap(heap.begin(), heap.end(), less);
        }
      } else if (less(ref, heap.front())) {
        std::pop_heap(heap.begin(), heap.end(), less);
        heap.back() = ref;
        std::push_heap(heap.begin(), heap.end(), less);
      }
    }
  }
  if (heap.size() == keep) {
    std::sort_heap(heap.begin(), heap.end(), less);
  } else {
    std::sort(heap.begin(), heap.end(), less);
  }
  if (offset >= heap.size()) {
    *handled = true;
    return Status::kSuccess;
  }
  const size_t emit_total = heap.size() - offset;
  ReserveGeometric(*out_chunks,
                   (emit_total + kDefaultVectorSize - 1) / kDefaultVectorSize);
  for (size_t base = offset; base < heap.size(); base += kDefaultVectorSize) {
    const auto count =
        static_cast<uint32_t>(std::min(kDefaultVectorSize, heap.size() - base));
    size_t est = static_cast<size_t>(count) * ncols * 16;
    const size_t init_slab = std::clamp<size_t>(est, kTileAlignBytes,
                                                TileArena::kMaxGrowthSlabBytes);
    TileArena owned(nullptr, TileArenaBilling::kExternallyAccounted, init_slab);
    std::vector<TileColumnView> cols;
    cols.reserve(ncols);
    for (size_t c = 0; c < ncols; ++c) {
      const Column& sc = output_schema.GetColumn(c);
      if (proto[c] == nullptr) {
        ASSIGN_OR_RETURN(
            TileColumnWriter, w,
            TileColumnWriter::BeginFlat(owned, sc.Type(),
                                        PhysType{.kind = PhysTypeKind::kNull},
                                        count, /*may_have_nulls=*/true));
        if (w.NullBitmap() != nullptr) {
          tile_detail::SetNullBitRange(w.NullBitmap(), 0, count);
        }
        cols.push_back(w.Commit(count, count));
        continue;
      }
      const TileColumnView& pc = *proto[c];
      TileColumnWriter::Options wopts;
      wopts.collation = pc.collation;
      wopts.precision = pc.precision;
      wopts.zero_null_bitmap = true;
      PhysType pt = pc.phys_type;
      if (tile_detail::IsIntLikePhysKind(pt.kind)) {
        pt = PhysType{.kind = PhysTypeKind::kI64,
                      .is_unsigned = pc.IsUnsigned()};
      }
      ASSIGN_OR_RETURN(
          TileColumnWriter, w,
          TileColumnWriter::BeginFlat(owned, pc.logical_type, pt, count,
                                      /*may_have_nulls=*/true, wopts));
      uint64_t* nbm = w.NullBitmap();
      uint32_t ncnt = 0;
      auto is_null_at = [&](const RowRef& rr) noexcept {
        const TileColumnView& cv = chunks[rr.chunk].Col(c);
        return rr.phys == kNullRowIndex || cv.logical_type == VT::kNull ||
               cv.phys_type.kind == PhysTypeKind::kNull ||
               cv.IsNullPhysical(rr.phys);
      };
      switch (pc.logical_type) {
        case VT::kInt64:
        case VT::kDate:
        case VT::kTime: {
          auto* dst = w.DataAs<int64_t>();
          for (uint32_t i = 0; i < count; ++i) {
            const RowRef& rr = heap[base + i];
            if (is_null_at(rr)) {
              tile_detail::SetNullBit(nbm, i);
              dst[i] = 0;
              ++ncnt;
            } else {
              dst[i] = tile_detail::ReadIntPhysical(chunks[rr.chunk].Col(c),
                                                    rr.phys);
            }
          }
          break;
        }
        case VT::kDouble: {
          auto* dst = w.DataAs<double>();
          for (uint32_t i = 0; i < count; ++i) {
            const RowRef& rr = heap[base + i];
            if (is_null_at(rr)) {
              tile_detail::SetNullBit(nbm, i);
              dst[i] = 0.0;
              ++ncnt;
            } else {
              dst[i] = tile_detail::ReadDoublePhysical(chunks[rr.chunk].Col(c),
                                                       rr.phys);
            }
          }
          break;
        }
        case VT::kTimestamp:
        case VT::kDatetime: {
          auto* dst = w.DataAs<TimestampValue>();
          for (uint32_t i = 0; i < count; ++i) {
            const RowRef& rr = heap[base + i];
            if (is_null_at(rr)) {
              tile_detail::SetNullBit(nbm, i);
              dst[i] = TimestampValue{};
              ++ncnt;
            } else {
              dst[i] = tile_detail::ReadTimestampPhysical(
                  chunks[rr.chunk].Col(c), rr.phys);
            }
          }
          break;
        }
        case VT::kInterval: {
          auto* dst = w.DataAs<IntervalValue>();
          for (uint32_t i = 0; i < count; ++i) {
            const RowRef& rr = heap[base + i];
            if (is_null_at(rr)) {
              tile_detail::SetNullBit(nbm, i);
              dst[i] = IntervalValue{};
              ++ncnt;
            } else {
              dst[i] = tile_detail::ReadIntervalPhysical(
                  chunks[rr.chunk].Col(c), rr.phys);
            }
          }
          break;
        }
        case VT::kNumeric: {
          if (pc.phys_type.kind == PhysTypeKind::kDec64) {
            auto* dst = w.DataAs<int64_t>();
            for (uint32_t i = 0; i < count; ++i) {
              const RowRef& rr = heap[base + i];
              if (is_null_at(rr)) {
                tile_detail::SetNullBit(nbm, i);
                dst[i] = 0;
                ++ncnt;
              } else {
                dst[i] = tile_detail::ReadIntPhysical(chunks[rr.chunk].Col(c),
                                                      rr.phys);
              }
            }
          } else {
            auto* dst = w.DataAs<Decimal128Bits>();
            for (uint32_t i = 0; i < count; ++i) {
              const RowRef& rr = heap[base + i];
              if (is_null_at(rr)) {
                tile_detail::SetNullBit(nbm, i);
                dst[i] = Decimal128Bits{};
                ++ncnt;
              } else {
                dst[i] = tile_detail::ReadDec128Physical(
                    chunks[rr.chunk].Col(c), rr.phys);
              }
            }
          }
          break;
        }
        case VT::kVarChar:
        case VT::kBytes: {
          auto* dst = w.DataAs<StringSlice>();
          for (uint32_t i = 0; i < count; ++i) {
            const RowRef& rr = heap[base + i];
            if (is_null_at(rr)) {
              tile_detail::SetNullBit(nbm, i);
              dst[i] = StringSlice{};
              ++ncnt;
            } else {
              const StringSlice& sl = tile_detail::ReadSlicePhysical(
                  chunks[rr.chunk].Col(c), rr.phys);
              if (sl.IsInlined()) {
                dst[i] = sl;
              } else {
                ASSIGN_OR_RETURN(StringSlice, cp, owned.StoreSlice(sl.View()));
                dst[i] = cp;
              }
            }
          }
          break;
        }
        default:
          return Status::kSuccess;
      }
      cols.push_back(w.Commit(count, ncnt));
    }
    TileView tile;
    tile.SetColumns(count, std::move(cols));
    ASSIGN_OR_RETURN(BufferPin, pin, owned.FreezeToPin());
    if (pin) tile.AddPin(std::move(pin));
    out_chunks->push_back(std::move(tile));
  }
  *out_count = emit_total;
  *handled = true;
  return Status::kSuccess;
}

}  // namespace

class CompactLeafMergerImpl final : public CompactLeafMerger {
 public:
  using CS = OocGroupAggSink::CompactState;

  CompactLeafMergerImpl(size_t ng, const Schema& output_schema,
                        const std::vector<const AggregateExpression*>& out_aggs,
                        const std::vector<const AggregateExpression*>& phys,
                        StateBindings bindings, AggStateLayout state_layout,
                        size_t budget_bytes)
      : bindings_(std::move(bindings)),
        state_(ng, bindings_, state_layout),
        tmp_state_(ng, bindings_, std::move(state_layout)),
        out_aggs_(out_aggs),
        phys_aggs_(phys),
        output_schema_(output_schema),
        budget_bytes_(budget_bytes) {
    tmp_state_.state_words.assign(
        tmp_state_.state_layout.record_bytes / sizeof(uint64_t), 0);
    for (size_t a = 0; a < out_aggs_.size(); ++a) {
      const size_t col = ng + a;
      if (col < output_schema_.ColumnCount()) {
        state_.agg_expected_types[a] = output_schema_.GetColumn(col).Type();
      }
    }
    std::vector<VT> phys_types(phys_aggs_.size(), VT::kNull);
    for (size_t a = 0; a < out_aggs_.size(); ++a) {
      const size_t s = a < bindings_.states.size() ? bindings_.states[a] : a;
      if (s < phys_types.size() && a < state_.agg_expected_types.size()) {
        phys_types[s] = state_.agg_expected_types[a];
      }
    }
    sum_storage_bytes_ = SumStorage(phys_aggs_, phys_types);
  }

  Status MergeTile(TileView&& tile,
                   QueryMemoryGrant::LocalBatchCache* grant_cache,
                   bool* fallback) override {
    const size_t ng = state_.ng;
    const size_t nphys = phys_aggs_.size();
    if (!tile.Valid() || tile.ColumnCount() != ng + nphys ||
        tile.HasSelection()) {
      *fallback = true;
      return Status::kSuccess;
    }
    const uint32_t n = tile.Size();
    if (n == 0) return Status::kSuccess;
    for (size_t k = 0; k < ng; ++k) {
      const TileColumnView& col = tile.Col(k);
      const bool all_null =
          (col.encoding == TileEncoding::kConst && tile.IsNull(k, 0)) ||
          col.null_count == n;
      if (all_null) continue;
      if (!IsSupportedCompactTileEncoding(col)) {
        *fallback = true;
        return Status::kSuccess;
      }
      const VT vt = col.logical_type;
      const bool valid_varchar =
          vt == VT::kVarChar && col.phys_type.kind == PhysTypeKind::kSlice16 &&
          !col.is_json && col.collation == Collation::kNone &&
          !col.has_mixed_collation;
      const bool valid_double =
          vt == VT::kDouble && col.phys_type.kind == PhysTypeKind::kF64;
      const bool valid_int = IsIntLikeType(vt) && !col.IsUnsigned() &&
                             col.phys_type.kind == PhysTypeKind::kI64;
      if (!valid_varchar && !valid_double && !valid_int) {
        *fallback = true;
        return Status::kSuccess;
      }
      if (state_.key_types[k] == VT::kNull) {
        state_.key_types[k] = vt;
        if (vt == VT::kVarChar) state_.has_varchar_key = true;
      } else if (state_.key_types[k] != vt) {
        *fallback = true;
        return Status::kSuccess;
      }
    }
    for (size_t i = 0; i < nphys; ++i) {
      if (phys_aggs_[i] == nullptr) continue;
      const TileColumnView& bc = tile.Col(ng + i);
      if (!IsSupportedCompactTileEncoding(bc) ||
          bc.logical_type != VT::kVarChar ||
          bc.phys_type.kind != PhysTypeKind::kSlice16 || bc.null_count > 0) {
        *fallback = true;
        return Status::kSuccess;
      }
    }

    const size_t group_cost =
        SaturatingAddBytes(state_.GroupCostBytes(), sum_storage_bytes_);
    const size_t sum_slots_per_group = sum_storage_bytes_ / kSumStorageBytes;
    auto trim_unused_sums = [&]() noexcept -> bool {
      if (sum_slots_per_group == 0) return false;
      const size_t actual = state_.sums.size() + state_.wide_numerics.size();
      if (charged_sum_slots_ <= actual) return false;
      size_t release_bytes = std::min(
          mem_bytes_, (charged_sum_slots_ - actual) * kSumStorageBytes);
      if (grant_cache != nullptr) {
        release_bytes = std::min(release_bytes, grant_cache->HeldBytes());
      }
      const size_t released_slots = release_bytes / kSumStorageBytes;
      if (released_slots == 0) return false;
      const size_t exact_bytes = released_slots * kSumStorageBytes;
      charged_sum_slots_ -= released_slots;
      mem_bytes_ -= exact_bytes;
      if (grant_cache != nullptr) {
        grant_cache->Release(exact_bytes);
        grant_cache->FlushUnusedCache();
      }
      return true;
    };
    std::array<int64_t, CS::kMaxCompactKeys> kvals{};
    std::array<std::string_view, CS::kMaxCompactKeys> kstrs{};
    for (uint32_t r = 0; r < n; ++r) {
      if ((r & 4095U) == 0) RETURN_IF_FAIL(CheckOocCancel(nullptr));
      uint16_t null_mask = 0;
      size_t extra_str_bytes = 0;
      for (size_t k = 0; k < ng; ++k) {
        const TileColumnView& col = tile.Col(k);
        if (tile.IsNull(k, r)) {
          null_mask |= static_cast<uint16_t>(1U << k);
          kvals[k] = 0;
          kstrs[k] = {};
          continue;
        }
        const void* vals = nullptr;
        uint32_t idx = 0;
        if (!ResolveCompactTileSlot(col, r, &vals, &idx)) {
          return StatusError(SC::kCorrupt,
                             "corrupt encoded key index in compact leaf tile");
        }
        const VT vt = state_.key_types[k];
        if (vt == VT::kVarChar) {
          const auto* slices = static_cast<const StringSlice*>(vals);
          const std::string_view sv = slices[idx].View();
          if (sv.size() > CS::kMaxArenaStrLen) {
            *fallback = true;
            return Status::kSuccess;
          }
          if (sv.size() <= CS::kMaxInlineStrLen) {
            kvals[k] = CS::PackInlineString(sv);
            kstrs[k] = {};
          } else {
            kvals[k] = 0;
            kstrs[k] = sv;
            extra_str_bytes = SaturatingAddBytes(extra_str_bytes, sv.size());
          }
        } else if (vt == VT::kDouble) {
          const auto* f64 = static_cast<const double*>(vals);
          kvals[k] = CS::CanonicalDoubleKeyBits(f64[idx]);
          kstrs[k] = {};
        } else {
          const auto* i64 = static_cast<const int64_t*>(vals);
          kvals[k] = i64[idx];
          kstrs[k] = {};
        }
      }
      const std::string_view* strs_ptr =
          state_.has_varchar_key ? kstrs.data() : nullptr;
      const uint64_t hash =
          state_.has_varchar_key
              ? CS::MixKeyWithStrings(kvals.data(), kstrs.data(), null_mask, ng,
                                      state_.key_types.data())
              : CS::MixKey(kvals.data(), null_mask, ng);
      const auto loc = state_.Locate(kvals.data(), null_mask, hash, strs_ptr);
      uint32_t gid = loc.gid;
      if (gid == CS::kEmptyBucket) {
        const size_t delta =
            SaturatingAddBytes(SaturatingAddBytes(group_cost, extra_str_bytes),
                               state_.NextRehashDeltaBytes());
        if (!PipelineGroupTable::FitsGroupIds(state_.Size(), 1)) {
          *fallback = true;
          return Status::kSuccess;
        }
        bool fits = budget_bytes_ == 0 ||
                    !WillAddExceed(mem_bytes_, delta, budget_bytes_);
        bool reserved =
            fits && (grant_cache == nullptr || grant_cache->Reserve(delta));
        if (!reserved && trim_unused_sums()) {
          fits = budget_bytes_ == 0 ||
                 !WillAddExceed(mem_bytes_, delta, budget_bytes_);
          reserved =
              fits && (grant_cache == nullptr || grant_cache->Reserve(delta));
        }
        if (!reserved) {
          *fallback = true;
          return Status::kSuccess;
        }
        const Status ins_st = RunAllocSafeWithRollback(
            [&]() -> Status {
              gid = state_.InsertMissing(loc.bucket, kvals.data(), null_mask,
                                         hash, strs_ptr);
              return Status::kSuccess;
            },
            [&]() noexcept {
              if (grant_cache != nullptr) grant_cache->Release(delta);
            });
        RETURN_IF_FAIL(ins_st);
        mem_bytes_ = SaturatingAddBytes(mem_bytes_, delta);
        charged_sum_slots_ += sum_slots_per_group;
      }

      uint8_t* dst_rec = state_.GroupPtr(gid);
      for (size_t i = 0; i < nphys; ++i) {
        const AggregateExpression* agg = phys_aggs_[i];
        if (agg == nullptr) continue;
        const TileColumnView& bc = tile.Col(ng + i);
        const void* vals = nullptr;
        uint32_t idx = 0;
        if (!ResolveCompactTileSlot(bc, r, &vals, &idx)) {
          return StatusError(SC::kCorrupt,
                             "corrupt encoded blob index in compact leaf tile");
        }
        const auto* slices = static_cast<const StringSlice*>(vals);
        std::string_view sv = slices[idx].View();
        RETURN_IF_FAIL(
            MergePartialBlob(agg, dst_rec, state_.state_layout.fields[i], &sv));
        if (!sv.empty()) {
          return StatusError(SC::kCorrupt,
                             "trailing bytes in compact partial blob");
        }
      }
      {
        const size_t actual = state_.sums.size() + state_.wide_numerics.size();
        const size_t sum_extra =
            actual > charged_sum_slots_
                ? (actual - charged_sum_slots_) * kSumStorageBytes
                : 0;
        const size_t str_extra =
            state_.agg_str_arena_bytes > state_.charged_agg_str_arena_bytes
                ? (state_.agg_str_arena_bytes -
                   state_.charged_agg_str_arena_bytes)
                : 0;
        const size_t extra = SaturatingAddBytes(sum_extra, str_extra);
        if (extra > 0) {
          if ((budget_bytes_ > 0 &&
               WillAddExceed(mem_bytes_, extra, budget_bytes_)) ||
              (grant_cache != nullptr && !grant_cache->Reserve(extra))) {
            *fallback = true;
            return Status::kSuccess;
          }
          mem_bytes_ = SaturatingAddBytes(mem_bytes_, extra);
          if (sum_extra > 0) charged_sum_slots_ = actual;
          if (str_extra > 0) {
            state_.charged_agg_str_arena_bytes = state_.agg_str_arena_bytes;
          }
        }
      }
    }
    return Status::kSuccess;
  }

  [[nodiscard]] bool Empty() const noexcept override { return state_.Empty(); }
  [[nodiscard]] size_t Size() const noexcept override { return state_.Size(); }

  Status CheckAllSumOverflows(PipelineContext* ctx) const override {
    return state_.CheckAllGroupSumOverflows(ctx, out_aggs_);
  }

  [[nodiscard]] StatusOr<TileView> EmitChunk(PipelineContext* ctx,
                                             TileArena& arena, size_t base,
                                             size_t count) const override {
    std::array<uint32_t, kDefaultVectorSize> gids{};
    const size_t n = std::min(count, gids.size());
    for (size_t i = 0; i < n; ++i) {
      gids[i] = static_cast<uint32_t>(base + i);
    }
    std::vector<TileView> chunks;
    RETURN_IF_FAIL(state_.EmitChunkForGids(
        ctx, out_aggs_, output_schema_,
        std::span<const uint32_t>(gids.data(), n), &chunks, &arena));
    if (chunks.empty()) {
      return StatusError(SC::kCorrupt, "compact leaf emitted empty chunk");
    }
    return std::move(chunks[0]);
  }

  [[nodiscard]] StatusOr<Row> BuildRow(size_t g) const override {
    return state_.BuildFinishedRow(g, out_aggs_);
  }

  void Reset() noexcept override {
    state_.Reset();
    mem_bytes_ = 0;
    charged_sum_slots_ = 0;
  }

 private:
  Status MergePartialBlob(const AggregateExpression* agg, uint8_t* dst_rec,
                          const AggFieldLayout& f, std::string_view* sv) {
    const AT at = agg->GetType();
    if (at == AT::kCount) {
      int64_t rhs_cnt = 0;
      if (!ReadPodLE(sv, &rhs_cnt) || rhs_cnt < 0) return Status::kCorrupt;
      AggStateLayout::StoreI64(
          dst_rec, f.count_offset,
          AggStateLayout::LoadI64(dst_rec, f.count_offset) + rhs_cnt);
      return Status::kSuccess;
    }
    uint8_t* tmp_rec = tmp_state_.GroupPtr(0);
    std::memset(tmp_rec, 0, tmp_state_.state_layout.record_bytes);
    tmp_state_.sums.clear();
    tmp_state_.wide_numerics.clear();
    if (at == AT::kSum || at == AT::kAvg) {
      int64_t rhs_cnt = 0;
      platform::Int128 int_total = 0;
      uint8_t flags = 0;
      if (!ReadPodLE(sv, &rhs_cnt) || !ReadPodLE(sv, &int_total) ||
          !ReadPodLE(sv, &flags) || rhs_cnt < 0 || flags >= 64U) {
        return Status::kCorrupt;
      }
      const bool is_uint64 = (flags & 1U) != 0U;
      const bool is_double = (flags & 2U) != 0U;
      const bool is_numeric = (flags & 8U) != 0U;
      const bool has_exact = (flags & 16U) != 0U;
      const bool is_wide = (flags & 32U) != 0U;
      if (is_wide && (!is_numeric || is_double)) return Status::kCorrupt;
      std::optional<ExactF64Sum> exact_val;
      if (has_exact) {
        try {
          exact_val.emplace();
          if (!exact_val->Read(sv)) return Status::kCorrupt;
        } catch (const std::bad_alloc&) {
          return Status::kMemoryLimitExceeded;
        }
      }
      const platform::Int128 max_u =
          agg->GetPartialMode() != PartialAggMode::kNone
              ? platform::Int128{UINT64_MAX} * rhs_cnt
              : platform::Int128{UINT64_MAX};
      if (is_uint64 ? (int_total < 0 || int_total > max_u)
                    : (int_total < platform::Int128{INT64_MIN} * rhs_cnt ||
                       int_total > platform::Int128{INT64_MAX} * rhs_cnt)) {
        return Status::kCorrupt;
      }
      if (is_wide) {
        relational_detail::WideNumericSum w;
        uint8_t neg_byte = 0;
        if (!ReadPodLE(sv, &w.limbs[0]) || !ReadPodLE(sv, &w.limbs[1]) ||
            !ReadPodLE(sv, &w.limbs[2]) || !ReadPodLE(sv, &w.limbs[3]) ||
            !ReadPodLE(sv, &w.limbs[4]) || !ReadPodLE(sv, &w.limbs[5]) ||
            !ReadPodLE(sv, &w.scale) || !ReadPodLE(sv, &neg_byte) ||
            neg_byte > 1U || w.scale > Numeric128::kMaxScale) {
          return Status::kCorrupt;
        }
        w.neg = (neg_byte != 0U);
        if (w.neg && w.IsZero()) return Status::kCorrupt;
        if (rhs_cnt > 0) {
          relational_detail::WideNumericSum* slot = nullptr;
          RETURN_IF_FAIL(RunAllocSafe(
              [&]() -> Status {
                slot = &tmp_state_.wide_numerics.emplace_back(w);
                return Status::kSuccess;
              },
              "compact leaf wide numeric sum out of memory",
              SC::kMemoryLimitExceeded));
          CS::StoreWideNumeric(tmp_rec, f, slot);
          tmp_state_.SetKind(tmp_rec, f, CS::kKindWideNumeric);
        }
      } else if (is_numeric) {
        int64_t hi = 0;
        uint64_t lo = 0;
        uint8_t scale = 0;
        if (!ReadPodLE(sv, &hi) || !ReadPodLE(sv, &lo) ||
            !ReadPodLE(sv, &scale) || !CS::IsValidRawNumeric(hi, lo, scale)) {
          return Status::kCorrupt;
        }
        if (rhs_cnt > 0) {
          CS::StoreNumericRaw(tmp_rec, f, Numeric128::FromRaw(hi, lo, scale));
          tmp_state_.SetKind(tmp_rec, f, CS::kKindDec128);
        }
      } else if (rhs_cnt > 0) {
        if (is_double) {
          if (has_exact) {
            ExactF64Sum* slot = nullptr;
            RETURN_IF_FAIL(RunAllocSafe(
                [&]() -> Status {
                  slot = &tmp_state_.sums.emplace_back(std::move(*exact_val));
                  return Status::kSuccess;
                },
                "compact leaf exact double sum out of memory",
                SC::kMemoryLimitExceeded));
            CS::StoreExact(tmp_rec, f, slot);
            tmp_state_.SetKind(tmp_rec, f, CS::kKindExact);
          } else {
            CS::StoreDouble(tmp_rec, f, 0.0);
            tmp_state_.SetKind(tmp_rec, f, CS::kKindDouble);
          }
        } else if (is_uint64 && at == AT::kAvg) {
          ExactF64Sum* slot = nullptr;
          RETURN_IF_FAIL(RunAllocSafe(
              [&]() -> Status {
                slot = &tmp_state_.sums.emplace_back();
                relational_detail::AddInt128ToExactSum(*slot, int_total);
                return Status::kSuccess;
              },
              "compact leaf uint64 avg out of memory",
              SC::kMemoryLimitExceeded));
          CS::StoreExact(tmp_rec, f, slot);
          tmp_state_.SetKind(tmp_rec, f, CS::kKindExact);
        } else {
          AggStateLayout::StoreInt128(tmp_rec, f, int_total);
          tmp_state_.SetKind(tmp_rec, f,
                             is_uint64 ? CS::kKindUInt64 : CS::kKindInt64);
        }
      }
      if (f.has_count) {
        AggStateLayout::StoreI64(tmp_rec, f.count_offset, rhs_cnt);
      }
      return state_.MergeSlot(agg, dst_rec, f, tmp_state_, tmp_rec, f);
    }
    if (at == AT::kAnyValue) {
      uint8_t saw = 0;
      if (!ReadPodLE(sv, &saw) || saw > 1U) {
        return Status::kCorrupt;
      }
      ASSIGN_OR_RETURN(Value, val, DecodeSpillValue(sv));
      if (saw != 0U && !val.IsNull()) {
        if (state_.GetKind(dst_rec, f) != CS::kKindEmpty) {
          return Status::kSuccess;
        }
        switch (val.type) {
          case VT::kVarChar: {
            if (val.IsJson() || val.Collation() != 0 ||
                val.value.varchar_value.size() > CS::kMaxArenaStrLen) {
              return Status::kCorrupt;
            }
            ASSIGN_OR_RETURN(
                int64_t, h,
                state_.InternAggStringChecked(val.value.varchar_value));
            AggStateLayout::StoreI64(dst_rec, f.value_offset, h);
            state_.SetKind(dst_rec, f, CS::kKindVarChar);
            if (f.has_count) {
              AggStateLayout::StoreI64(dst_rec, f.count_offset, 1);
            }
            return Status::kSuccess;
          }
          case VT::kTimestamp:
            CS::StoreTimestampRaw(tmp_rec, f, val.AsTimestamp());
            tmp_state_.SetKind(tmp_rec, f, CS::kKindTimestamp);
            break;
          case VT::kDatetime:
            CS::StoreTimestampRaw(tmp_rec, f, val.AsDatetime());
            tmp_state_.SetKind(tmp_rec, f, CS::kKindDatetime);
            break;
          case VT::kNumeric:
            CS::StoreNumericRaw(tmp_rec, f, val.value.numeric_value);
            tmp_state_.SetKind(tmp_rec, f, CS::kKindDec128);
            break;
          case VT::kInt64:
            AggStateLayout::StoreI64(tmp_rec, f.value_offset,
                                     val.value.int_value);
            tmp_state_.SetKind(
                tmp_rec, f,
                val.IsUnsigned() ? CS::kKindUInt64 : CS::kKindInt64);
            break;
          case VT::kDate:
            AggStateLayout::StoreI64(tmp_rec, f.value_offset,
                                     val.value.int_value);
            tmp_state_.SetKind(tmp_rec, f, CS::kKindDate);
            break;
          case VT::kTime:
            AggStateLayout::StoreI64(tmp_rec, f.value_offset,
                                     val.value.int_value);
            tmp_state_.SetKind(tmp_rec, f, CS::kKindTime);
            break;
          case VT::kDouble:
            CS::StoreDouble(tmp_rec, f, val.value.double_value);
            tmp_state_.SetKind(tmp_rec, f, CS::kKindDouble);
            break;
          default:
            return Status::kCorrupt;
        }
        if (f.has_count) {
          AggStateLayout::StoreI64(tmp_rec, f.count_offset, 1);
        }
        return state_.MergeSlot(agg, dst_rec, f, tmp_state_, tmp_rec, f);
      }
      return Status::kSuccess;
    }
    int64_t rhs_cnt = 0;
    uint8_t nan_flag = 0;
    if (!ReadPodLE(sv, &rhs_cnt) || !ReadPodLE(sv, &nan_flag) || rhs_cnt < 0 ||
        nan_flag > 1U) {
      return Status::kCorrupt;
    }
    ASSIGN_OR_RETURN(Value, ext, DecodeSpillValue(sv));
    if (nan_flag != 0U) {
      tmp_state_.SetKind(tmp_rec, f, CS::kKindNan);
    } else if (rhs_cnt > 0 && !ext.IsNull()) {
      switch (ext.type) {
        case VT::kNumeric:
          CS::StoreNumericRaw(tmp_rec, f, ext.value.numeric_value);
          tmp_state_.SetKind(tmp_rec, f, CS::kKindDec128);
          break;
        case VT::kInt64:
          AggStateLayout::StoreI64(tmp_rec, f.value_offset,
                                   ext.value.int_value);
          tmp_state_.SetKind(
              tmp_rec, f, ext.IsUnsigned() ? CS::kKindUInt64 : CS::kKindInt64);
          break;
        case VT::kDate:
          AggStateLayout::StoreI64(tmp_rec, f.value_offset,
                                   ext.value.int_value);
          tmp_state_.SetKind(tmp_rec, f, CS::kKindDate);
          break;
        case VT::kTime:
          AggStateLayout::StoreI64(tmp_rec, f.value_offset,
                                   ext.value.int_value);
          tmp_state_.SetKind(tmp_rec, f, CS::kKindTime);
          break;
        case VT::kDouble:
          CS::StoreDouble(tmp_rec, f, ext.value.double_value);
          tmp_state_.SetKind(tmp_rec, f, CS::kKindDouble);
          break;
        default:
          return Status::kCorrupt;
      }
    }
    if (f.has_count) {
      AggStateLayout::StoreI64(tmp_rec, f.count_offset, rhs_cnt);
    }
    return state_.MergeSlot(agg, dst_rec, f, tmp_state_, tmp_rec, f);
  }

  StateBindings bindings_;
  CS state_;
  CS tmp_state_;
  std::vector<const AggregateExpression*> out_aggs_;
  std::vector<const AggregateExpression*> phys_aggs_;
  Schema output_schema_;
  size_t sum_storage_bytes_{0};
  size_t budget_bytes_{0};
  size_t mem_bytes_{0};
  size_t charged_sum_slots_{0};
};

std::unique_ptr<CompactLeafMerger> CompactLeafAccess::TryMake(
    size_t ng, const Schema& output_schema,
    const std::vector<const AggregateExpression*>& physical_aggs,
    const std::vector<const AggregateExpression*>& outputs,
    const std::shared_ptr<const StateBindings>& layout, size_t budget_bytes,
    bool partial_mode, bool compact_only, bool has_collection_agg,
    bool has_distinct_state_agg) {
  using CS = OocGroupAggSink::CompactState;
  if (!partial_mode || !compact_only || has_collection_agg ||
      has_distinct_state_agg || ng == 0 || ng > CS::kMaxCompactKeys) {
    return nullptr;
  }
  const std::vector<const AggregateExpression*>& out_aggs =
      outputs.empty() ? physical_aggs : outputs;
  if (!CanMergeCompactPartialAggs(physical_aggs) ||
      !CanMergeCompactPartialAggs(out_aggs)) {
    return nullptr;
  }
  StateBindings bindings;
  if (outputs.empty()) {
    bindings.states.resize(physical_aggs.size());
    bindings.updates.resize(physical_aggs.size());
    for (size_t i = 0; i < physical_aggs.size(); ++i) {
      bindings.states[i] = i;
      bindings.updates[i] = i;
    }
  } else {
    if (layout == nullptr || layout->updates.size() != physical_aggs.size() ||
        layout->states.size() != outputs.size()) {
      return nullptr;
    }
    bindings = *layout;
  }
  std::vector<JitGroupAggSpec> specs(physical_aggs.size());
  for (size_t i = 0; i < physical_aggs.size(); ++i) {
    specs[i].polymorphic = true;
    if (physical_aggs[i] != nullptr) {
      const AT at = physical_aggs[i]->GetType();
      specs[i].needs_count = true;
      specs[i].needs_scale =
          (at == AT::kSum || at == AT::kAvg || at == AT::kMin ||
           at == AT::kMax || at == AT::kAnyValue);
    }
  }
  return std::make_unique<CompactLeafMergerImpl>(
      ng, output_schema, out_aggs, physical_aggs, std::move(bindings),
      AggStateLayout::Build(specs), budget_bytes);
}

std::shared_ptr<PipelineSource> CompactLeafAccess::MakeStreamingMultiSource(
    std::shared_ptr<const StateBindings> compact_layout,
    std::vector<std::unique_ptr<OocGroupAggSink::CompactState>> states,
    std::vector<std::unique_ptr<uint32_t[]>> gid_buffers,
    std::vector<StateSlice> slices, std::vector<Expression> aggregate_owners,
    std::vector<const AggregateExpression*> aggregates, Schema output_schema,
    size_t total_groups, uint64_t observed_bytes, std::string label,
    std::vector<QueryMemoryGrant::LocalBatchCache> grant_caches,
    std::optional<QueryMemoryGrant::ActiveConsumerGuard> consumer_guard) {
  class CompactStateSource final : public PipelineSource {
   public:
    using CS = OocGroupAggSink::CompactState;

    CompactStateSource(
        std::shared_ptr<const StateBindings> layout,
        std::vector<std::unique_ptr<CS>> states_in,
        std::vector<std::unique_ptr<uint32_t[]>> gid_bufs_in,
        std::vector<StateSlice> slices_in, std::vector<Expression> agg_owners,
        std::vector<const AggregateExpression*> aggs, Schema schema,
        size_t total, uint64_t observed, std::string lbl,
        std::vector<QueryMemoryGrant::LocalBatchCache> caches,
        std::optional<QueryMemoryGrant::ActiveConsumerGuard> guard)
        : compact_layout_(std::move(layout)),
          states_(std::move(states_in)),
          gid_buffers_(std::move(gid_bufs_in)),
          aggregate_owners_(std::move(agg_owners)),
          aggregates_(std::move(aggs)),
          output_schema_(std::move(schema)),
          total_groups_(total),
          observed_bytes_(observed),
          label_(std::move(lbl)),
          grant_caches_(std::move(caches)),
          consumer_guard_(std::move(guard)) {
      chunks_.reserve(slices_in.size());
      for (const StateSlice& s : slices_in) {
        if (s.count == 0 || s.state_idx >= states_.size() ||
            states_[s.state_idx] == nullptr) {
          continue;
        }
        for (uint32_t off = 0; off < s.count; off += kDefaultVectorSize) {
          const uint32_t take = static_cast<uint32_t>(
              std::min<uint32_t>(kDefaultVectorSize, s.count - off));
          chunks_.push_back(StateSlice{
              .state_idx = s.state_idx,
              .base = s.base + off,
              .count = take,
              .gid_buf_idx = s.gid_buf_idx,
          });
        }
      }
      if (chunks_.empty() || total_groups_ == 0) {
        total_groups_ = 0;
        ReleaseResources();
      }
    }

    ~CompactStateSource() override { ReleaseResources(); }

    StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena,
                            TileView* out, size_t max_rows) override {
      out->Reset();
      if (max_rows == 0) {
        return false;
      }
      if (chunk_idx_ >= chunks_.size()) {
        ReleaseResources();
        return false;
      }
      const StateSlice& slice = chunks_[chunk_idx_];
      const uint32_t take = static_cast<uint32_t>(
          std::min<size_t>({max_rows, kDefaultVectorSize,
                            static_cast<size_t>(slice.count - row_in_chunk_)}));
      RETURN_IF_FAIL(EmitSlice(ctx, arena, slice, row_in_chunk_, take, out));
      row_in_chunk_ += take;
      if (row_in_chunk_ >= slice.count) {
        ++chunk_idx_;
        row_in_chunk_ = 0;
        if (chunk_idx_ >= chunks_.size()) {
          ReleaseResources();
        }
      }
      return true;
    }

    [[nodiscard]] bool SupportsParallelPull() const noexcept override {
      return true;
    }

    Status OpenParallel(PipelineContext* /*ctx*/,
                        size_t worker_count) override {
      if (chunk_idx_ < chunks_.size() && row_in_chunk_ > 0) {
        chunks_[chunk_idx_].base += row_in_chunk_;
        chunks_[chunk_idx_].count -= row_in_chunk_;
        row_in_chunk_ = 0;
      }
      const size_t wcount = std::max<size_t>(1, worker_count);
      RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
        worker_cursors_.assign(wcount, WorkerCursor{});
        worker_finished_ = std::make_unique<std::atomic<uint8_t>[]>(wcount);
        return Status::kSuccess;
      }));
      for (size_t w = 0; w < wcount; ++w) {
        worker_finished_[w].store(0, std::memory_order_relaxed);
      }
      parallel_worker_count_ = wcount;
      finished_workers_.store(0, std::memory_order_relaxed);
      next_chunk_.store(chunk_idx_, std::memory_order_relaxed);
      return Status::kSuccess;
    }

    StatusOr<bool> NextTileParallel(PipelineContext* ctx, size_t worker_id,
                                    TileArena& arena, TileView* out,
                                    size_t max_rows) override {
      out->Reset();
      if (max_rows == 0) {
        return false;
      }
      if (worker_id >= parallel_worker_count_ || !worker_finished_) {
        return StatusError(SC::kInvalidArgument,
                           "CompactStateSource worker_id out of range");
      }
      if (worker_finished_[worker_id].load(std::memory_order_acquire) != 0) {
        return false;
      }
      WorkerCursor& wc = worker_cursors_[worker_id];
      if (wc.chunk_idx >= chunks_.size()) {
        if (next_chunk_.load(std::memory_order_relaxed) >= chunks_.size()) {
          ReleaseParallelWorker(worker_id);
          return false;
        }
        const size_t c = next_chunk_.fetch_add(1, std::memory_order_relaxed);
        if (c >= chunks_.size()) {
          ReleaseParallelWorker(worker_id);
          return false;
        }
        wc.chunk_idx = c;
        wc.row_in_chunk = 0;
      }
      const StateSlice& slice = chunks_[wc.chunk_idx];
      const uint32_t take = static_cast<uint32_t>(std::min<size_t>(
          {max_rows, kDefaultVectorSize,
           static_cast<size_t>(slice.count - wc.row_in_chunk)}));
      RETURN_IF_FAIL(EmitSlice(ctx, arena, slice, wc.row_in_chunk, take, out));
      wc.row_in_chunk += take;
      if (wc.row_in_chunk >= slice.count) {
        wc.chunk_idx = std::numeric_limits<size_t>::max();
        wc.row_in_chunk = 0;
      }
      return true;
    }

    void ReleaseParallelWorker(size_t worker_id) noexcept override {
      if (worker_id < parallel_worker_count_ && worker_finished_ &&
          worker_finished_[worker_id].exchange(1, std::memory_order_acq_rel) ==
              0) {
        if (finished_workers_.fetch_add(1, std::memory_order_acq_rel) + 1 >=
            parallel_worker_count_) {
          ReleaseResources();
        }
      }
    }

    [[nodiscard]] std::optional<uint64_t> EstimatedRowCount()
        const noexcept override {
      return total_groups_;
    }

    [[nodiscard]] std::optional<uint64_t> ObservedStateBytes()
        const noexcept override {
      return observed_bytes_;
    }

    [[nodiscard]] std::optional<size_t> MaxParallelWorkers(
        PipelineContext* /*ctx*/) override {
      return chunks_.empty() ? size_t{1} : chunks_.size();
    }

    [[nodiscard]] std::string Describe() const override { return label_; }

   private:
    struct alignas(64) WorkerCursor {
      size_t chunk_idx{std::numeric_limits<size_t>::max()};
      uint32_t row_in_chunk{0};
    };

    Status EmitSlice(PipelineContext* ctx, TileArena& arena,
                     const StateSlice& slice, uint32_t off, uint32_t take,
                     TileView* out) const {
      const CS& state = *states_[slice.state_idx];
      std::array<uint32_t, kDefaultVectorSize> gids_buf{};
      std::span<const uint32_t> gids;
      if (slice.gid_buf_idx == StateSlice::kContiguous) {
        const uint32_t start = slice.base + off;
        for (uint32_t i = 0; i < take; ++i) {
          gids_buf[i] = start + i;
        }
        gids = std::span<const uint32_t>(gids_buf.data(), take);
      } else {
        gids = std::span<const uint32_t>(
            gid_buffers_[slice.gid_buf_idx].get() + slice.base + off, take);
      }
      const auto mark = arena.Mark();
      std::vector<TileView> chunks;
      chunks.reserve(1);
      const Status st = state.EmitChunkForGids(ctx, aggregates_, output_schema_,
                                               gids, &chunks, &arena);
      if (!st.ok()) {
        arena.Rewind(mark);
        return st;
      }
      if (chunks.empty()) {
        arena.Rewind(mark);
        return StatusError(SC::kCorrupt, "compact source emitted empty chunk");
      }
      *out = std::move(chunks[0]);
      return Status::kSuccess;
    }

    void ReleaseResources() noexcept {
      chunks_.clear();
      gid_buffers_.clear();
      states_.clear();
      compact_layout_.reset();
      for (auto& cache : grant_caches_) {
        cache.ReleaseAll();
      }
      grant_caches_.clear();
      consumer_guard_.reset();
    }

    // `states_` entries hold references into `compact_layout_`; destroy
    // `states_` first.
    std::shared_ptr<const StateBindings> compact_layout_;
    std::vector<std::unique_ptr<CS>> states_;
    std::vector<std::unique_ptr<uint32_t[]>> gid_buffers_;
    std::vector<StateSlice> chunks_;
    std::vector<Expression> aggregate_owners_;
    std::vector<const AggregateExpression*> aggregates_;
    Schema output_schema_;
    size_t total_groups_{0};
    uint64_t observed_bytes_{0};
    std::string label_;
    std::vector<QueryMemoryGrant::LocalBatchCache> grant_caches_;
    std::optional<QueryMemoryGrant::ActiveConsumerGuard> consumer_guard_;
    size_t chunk_idx_{0};
    uint32_t row_in_chunk_{0};
    size_t parallel_worker_count_{0};
    std::vector<WorkerCursor> worker_cursors_;
    std::atomic<size_t> next_chunk_{0};
    std::atomic<size_t> finished_workers_{0};
    std::unique_ptr<std::atomic<uint8_t>[]> worker_finished_;
  };

  return std::make_shared<CompactStateSource>(
      std::move(compact_layout), std::move(states), std::move(gid_buffers),
      std::move(slices), std::move(aggregate_owners), std::move(aggregates),
      std::move(output_schema), total_groups, observed_bytes, std::move(label),
      std::move(grant_caches), std::move(consumer_guard));
}

std::shared_ptr<PipelineSource> CompactLeafAccess::MakeStreamingSource(
    std::shared_ptr<const StateBindings> compact_layout,
    std::unique_ptr<OocGroupAggSink::CompactState> compact,
    std::vector<Expression> aggregate_owners,
    std::vector<const AggregateExpression*> aggregates, Schema output_schema,
    size_t total_groups, uint64_t observed_bytes, std::string label,
    std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache,
    std::optional<QueryMemoryGrant::ActiveConsumerGuard> consumer_guard) {
  std::vector<std::unique_ptr<OocGroupAggSink::CompactState>> states;
  std::vector<StateSlice> slices;
  size_t count = 0;
  if (compact != nullptr) {
    count = std::min(total_groups, compact->Size());
    if (count > 0) {
      states.push_back(std::move(compact));
      slices.push_back(StateSlice{
          .state_idx = 0,
          .base = 0,
          .count = static_cast<uint32_t>(count),
          .gid_buf_idx = StateSlice::kContiguous,
      });
    }
  }
  std::vector<QueryMemoryGrant::LocalBatchCache> caches;
  if (grant_cache.has_value()) {
    caches.push_back(std::move(*grant_cache));
  }
  return MakeStreamingMultiSource(
      std::move(compact_layout), std::move(states), {}, std::move(slices),
      std::move(aggregate_owners), std::move(aggregates),
      std::move(output_schema), count, observed_bytes, std::move(label),
      std::move(caches), std::move(consumer_guard));
}

// --- OocGroupAggSink ---

OocGroupAggSink::OocGroupAggSink(
    Schema input_schema, std::vector<Expression> group_keys,
    std::vector<const AggregateExpression*> aggregates, Schema output_schema,
    std::string label)
    : input_schema_(std::move(input_schema)),
      group_keys_(std::move(group_keys)),
      aggregates_(std::move(aggregates)),
      output_schema_(std::move(output_schema)),
      label_(std::move(label)) {}

OocGroupAggSink::OocGroupAggSink(Schema input_schema,
                                 std::vector<Expression> group_keys,
                                 std::vector<Expression> agg_expressions,
                                 Schema output_schema, std::string label)
    : input_schema_(std::move(input_schema)),
      group_keys_(std::move(group_keys)),
      aggregate_owners_(std::move(agg_expressions)),
      output_schema_(std::move(output_schema)),
      label_(std::move(label)) {
  aggregates_.reserve(aggregate_owners_.size());
  for (const Expression& expr : aggregate_owners_) {
    if (expr && expr->Type() == TypeTag::kAggregateExp) {
      aggregates_.push_back(&expr->AsAggregateExpression());
    } else {
      aggregates_.push_back(nullptr);
    }
  }
}

std::optional<PartitionChainParticipant>
OocGroupAggSink::DescribePartitionChainParticipant(
    const OocHashJoinContext* absorbed_join_ctx) const {
  if (group_keys_.empty() || output_limit_.has_value() ||
      surrogate_join_ctx_ != nullptr ||
      (group_join_ctx_ != nullptr &&
       group_join_ctx_.get() != absorbed_join_ctx) ||
      input_schema_.ColumnCount() == 0 ||
      group_keys_.size() + aggregates_.size() != output_schema_.ColumnCount()) {
    return std::nullopt;
  }
  PartitionChainParticipant part;
  part.input_schema = input_schema_;
  part.in_keys.reserve(group_keys_.size());
  part.out_keys.reserve(group_keys_.size());
  for (size_t k = 0; k < group_keys_.size(); ++k) {
    const Expression& expr = group_keys_[k];
    if (!expr || expr->Type() != TypeTag::kColumnValue ||
        ContainsParameterSlot(expr)) {
      return std::nullopt;
    }
    const std::optional<slot_t> slot = ResolveColumnSlot(expr, input_schema_);
    if (!slot.has_value() || *slot >= input_schema_.ColumnCount()) {
      return std::nullopt;
    }
    const Column& in_col = input_schema_.GetColumn(*slot);
    const Column& out_col = output_schema_.GetColumn(k);
    if (in_col.Type() != out_col.Type() ||
        in_col.IsUnsigned() != out_col.IsUnsigned()) {
      return std::nullopt;
    }
    const Collation in_coll = static_cast<Collation>(in_col.GetCollation());
    const Collation out_coll = static_cast<Collation>(out_col.GetCollation());
    const Collation eff_coll =
        (CollationOfExpression(expr) == Collation::kCaseInsensitive ||
         in_coll == Collation::kCaseInsensitive ||
         out_coll == Collation::kCaseInsensitive)
            ? Collation::kCaseInsensitive
            : in_coll;
    part.in_keys.push_back(PartitionKeyColumn{
        .slot = *slot,
        .type = in_col.Type(),
        .is_unsigned = in_col.IsUnsigned(),
        .collation = eff_coll,
    });
    part.out_keys.push_back(PartitionKeyColumn{
        .slot = static_cast<slot_t>(k),
        .type = out_col.Type(),
        .is_unsigned = out_col.IsUnsigned(),
        .collation = eff_coll,
    });
  }
  part.estimated_working_set_bytes = PreferredGrantBytes(1);
  Schema in_schema = input_schema_;
  std::vector<Expression> gkeys = group_keys_;
  std::vector<Expression> agg_owners = aggregate_owners_;
  std::vector<const AggregateExpression*> agg_ptrs = aggregates_;
  Schema out_schema = output_schema_;
  std::string label = label_;
  Expression having = having_predicate_;
  std::string explain_hdr = explain_header_;
  part.factory =
      [in_schema = std::move(in_schema), gkeys = std::move(gkeys),
       agg_owners = std::move(agg_owners), agg_ptrs = std::move(agg_ptrs),
       out_schema = std::move(out_schema), label = std::move(label),
       having = std::move(having), explain_hdr = std::move(explain_hdr)](
          PipelineContext* /*ctx*/, size_t /*partition_id*/,
          bool /*skew_fallback*/) -> StatusOr<std::shared_ptr<PipelineSink>> {
    // Omit `topk_hint_` and `direct_topn_consumer_` on per-partition L12 chain
    // sinks so each partition emits its exact grouped output to downstream
    // stages (including TopN) while the original stage sink is bypassed.
    std::shared_ptr<OocGroupAggSink> sink =
        !agg_owners.empty()
            ? std::make_shared<OocGroupAggSink>(in_schema, gkeys, agg_owners,
                                                out_schema, label)
            : std::make_shared<OocGroupAggSink>(in_schema, gkeys, agg_ptrs,
                                                out_schema, label);
    if (having) {
      sink->SetHavingPredicate(having);
    }
    if (!explain_hdr.empty()) {
      sink->SetExplainHeader(explain_hdr);
    }
    return std::shared_ptr<PipelineSink>(std::move(sink));
  };
  return part;
}

void OocGroupAggSink::ReleaseCompactMissBuf() noexcept {
  if (compact_miss_buf_charged_bytes_ > 0 && grant_cache_.has_value()) {
    grant_cache_->Release(compact_miss_buf_charged_bytes_);
  }
  compact_miss_buf_charged_bytes_ = 0;
  std::vector<uint16_t>().swap(compact_miss_buf_);
}

OocGroupAggSink::~OocGroupAggSink() {
  workers_.clear();
  child_batch_.reset();
  partitioner_.reset();
  compact_.reset();
  agg_table_.reset();
  ResetInt64KeyIndex();
  ReleaseSurrogateState();
  ReleaseGroupJoinState();
  if (!group_join_is_worker_ && group_join_ctx_ != nullptr) {
    group_join_ctx_->ReleaseResidentMemory();
  }
  ResetAllMemBytes();
  ReleaseCompactMissBuf();
  raw_rows_.clear();
  if (grant_cache_.has_value()) {
    grant_cache_->ReleaseAll();
  }
}

void OocGroupAggSink::ChargeMemBytes(size_t delta) noexcept {
  mem_bytes_ = SaturatingAddBytes(mem_bytes_, delta);
  partition_.Observe(mem_bytes_);
}

void OocGroupAggSink::ReleaseMemBytes(size_t delta) noexcept {
  mem_bytes_ -= std::min(mem_bytes_, delta);
  partition_.Observe(mem_bytes_);
}

void OocGroupAggSink::ResetAllMemBytes() noexcept {
  // dict2_charged_bytes_ is folded into mem_bytes_ via ChargeMemBytes; callers
  // release mem_bytes_ directly from grant_cache_.
  dict2_charged_bytes_ = 0;
  charged_sum_slots_ = 0;
  mem_bytes_ = 0;
  partition_.Publish(0);
}

size_t OocGroupAggSink::TrimUnusedSumStorage() noexcept {
  if (!compact_active_ || compact_ == nullptr) return 0;
  const size_t actual = compact_->sums.size() + compact_->wide_numerics.size();
  if (charged_sum_slots_ <= actual) return 0;
  size_t release_bytes =
      std::min(mem_bytes_, (charged_sum_slots_ - actual) * kSumStorageBytes);
  if (grant_cache_.has_value()) {
    release_bytes = std::min(release_bytes, grant_cache_->HeldBytes());
  }
  const size_t released_slots = release_bytes / kSumStorageBytes;
  if (released_slots == 0) return 0;
  const size_t exact_bytes = released_slots * kSumStorageBytes;
  charged_sum_slots_ -= released_slots;
  ReleaseMemBytes(exact_bytes);
  if (grant_cache_.has_value()) {
    grant_cache_->Release(exact_bytes);
    grant_cache_->FlushUnusedCache();
  }
  return exact_bytes;
}

bool OocGroupAggSink::SyncCompactSumStorage() noexcept {
  if (!compact_active_ || compact_ == nullptr) return true;
  const size_t actual = compact_->sums.size() + compact_->wide_numerics.size();
  const size_t sum_delta =
      actual > charged_sum_slots_
          ? (actual - charged_sum_slots_) * kSumStorageBytes
          : 0;
  const size_t str_delta =
      compact_->agg_str_arena_bytes > compact_->charged_agg_str_arena_bytes
          ? (compact_->agg_str_arena_bytes -
             compact_->charged_agg_str_arena_bytes)
          : 0;
  const size_t delta = SaturatingAddBytes(sum_delta, str_delta);
  if (delta == 0) return true;
  if (grant_cache_.has_value() && !grant_cache_->Reserve(delta)) {
    return false;
  }
  ChargeMemBytes(delta);
  if (sum_delta > 0) charged_sum_slots_ = actual;
  if (str_delta > 0) {
    compact_->charged_agg_str_arena_bytes = compact_->agg_str_arena_bytes;
  }
  if (!partition_.Partitioned()) {
    ObserveOocPeakMemory(mem_bytes_, &last_reported_peak_bytes_);
  }
  return true;
}

bool OocGroupAggSink::HasPendingGroups() const noexcept {
  if (group_join_active_ && group_join_state_ != nullptr &&
      std::ranges::any_of(group_join_touched_,
                          [](uint8_t t) { return t != 0; })) {
    return true;
  }
  if (compact_active_ && compact_ != nullptr && !compact_->Empty()) {
    return true;
  }
  return agg_table_ != nullptr && !agg_table_->empty();
}

bool OocGroupAggSink::SupportsParallelConsume() const noexcept {
  bool ok = false;
  const Status st = RunExceptionSafe([&]() -> Status {
    ok = std::ranges::all_of(aggregates_, [&](const AggregateExpression* agg) {
      if (agg == nullptr) {
        return true;
      }
      if (agg->HasInnerGroupBy()) {
        return false;
      }
      const auto shape = AggAcc::AnalyzeShape(agg, &input_schema_);
      AggAcc probe(agg, shape);
      return probe.CanSerializePartial();
    });
    return Status::kSuccess;
  });
  return st.ok() && ok;
}

bool OocGroupAggSink::IsBoundedAggregate(const AggregateExpression& agg,
                                         const Schema& input_schema) noexcept {
  if (agg.Distinct() || agg.HasInnerGroupBy()) {
    return false;
  }
  bool ok = false;
  const Status st = RunExceptionSafe([&]() -> Status {
    const auto shape = AggAcc::AnalyzeShape(&agg, &input_schema);
    AggAcc probe(&agg, shape);
    ok = probe.CanSerializePartial();
    return Status::kSuccess;
  });
  return st.ok() && ok;
}

bool OocGroupAggSink::IsBoundedScalarAggregate() const noexcept {
  if (!group_keys_.empty()) {
    return false;
  }
  return std::ranges::all_of(
      aggregates_, [this](const AggregateExpression* agg) noexcept {
        return agg == nullptr || IsBoundedAggregate(*agg, input_schema_);
      });
}

void OocGroupAggSink::SetHavingPredicate(Expression predicate) {
  having_predicate_ = std::move(predicate);
  having_conjuncts_ = having_predicate_ ? SplitConjuncts(having_predicate_)
                                        : std::vector<Expression>{};
}

StatusOr<bool> OocGroupAggSink::KeepsGroupRow(const Row& group_row) const {
  return EvaluateHavingOnRow(having_predicate_, having_conjuncts_,
                             output_schema_, group_row);
}

void OocGroupAggSink::SetSurrogateDimSource(
    std::shared_ptr<OocHashJoinContext> join_ctx,
    std::shared_ptr<OocAdaptiveHashProbeSource> probe_src) {
  surrogate_join_ctx_ = std::move(join_ctx);
  surrogate_probe_src_ = std::move(probe_src);
  surrogate_checked_ = false;
  surrogate_active_ = false;
}

void OocGroupAggSink::ReleaseSurrogateState() noexcept {
  surrogate_active_ = false;
  std::vector<uint32_t>().swap(surrogate_slot_to_gid_);
  if (surrogate_slot_bytes_ > 0) {
    ReleaseMemBytes(surrogate_slot_bytes_);
    if (grant_cache_.has_value()) {
      grant_cache_->Release(surrogate_slot_bytes_);
    }
    surrogate_slot_bytes_ = 0;
  }
  surrogate_dim_holder_.reset();
}

void OocGroupAggSink::SetGroupJoinSource(
    std::shared_ptr<OocHashJoinContext> join_ctx,
    std::shared_ptr<OocAdaptiveHashProbeSource> probe_src,
    std::vector<slot_t> build_key_cols, bool is_inner, bool allow_null_pad) {
  surrogate_join_ctx_.reset();
  surrogate_probe_src_.reset();
  group_join_ctx_ = std::move(join_ctx);
  group_join_probe_src_ = std::move(probe_src);
  group_join_build_cols_ = std::move(build_key_cols);
  group_join_is_inner_ = is_inner;
  group_join_allow_null_pad_ = allow_null_pad;
  group_join_is_worker_ = false;
  group_join_checked_ = false;
  group_join_active_ = false;
}

void OocGroupAggSink::ReleaseGroupJoinState() noexcept {
  group_join_active_ = false;
  group_join_state_.reset();
  std::vector<uint8_t>().swap(group_join_touched_);
  if (group_join_bytes_ > 0) {
    ReleaseMemBytes(group_join_bytes_);
    if (grant_cache_.has_value()) {
      grant_cache_->Release(group_join_bytes_);
    }
    group_join_bytes_ = 0;
  }
}

Status OocGroupAggSink::TryActivateGroupJoin(PipelineContext* /*ctx*/,
                                             bool always_spill) {
  group_join_checked_ = true;
  if (group_join_ctx_ == nullptr || group_join_probe_src_ == nullptr) {
    return Status::kSuccess;
  }
  const bool safe_side_channel =
      group_join_probe_src_->HasParallelWorkers() || worker_count_ == 1;
  const auto& jc = *group_join_ctx_;
  const size_t bn = jc.BuildRowCount();
  if (!safe_side_channel || jc.spilled || partition_.Partitioned() ||
      always_spill || HasPendingGroups() || !compact_capable_ ||
      !all_combinable_ || compact_ == nullptr || group_keys_.empty() ||
      group_join_build_cols_.size() != group_keys_.size() ||
      !jc.HasUniqueBuildKeys() || bn == 0 ||
      bn >= std::numeric_limits<uint32_t>::max() ||
      (!group_join_is_inner_ && jc.build_has_null_key)) {
    return Status::kSuccess;
  }
  const size_t domain = bn + (group_join_allow_null_pad_ ? 1U : 0U);
  const size_t rec_bytes = compact_->state_layout.record_bytes;
  const size_t words_per_group = rec_bytes / sizeof(uint64_t);
  if (rec_bytes == 0 || words_per_group == 0 ||
      domain > std::numeric_limits<size_t>::max() / rec_bytes) {
    return Status::kSuccess;
  }
  const size_t state_bytes = SaturatingAddBytes(domain * rec_bytes, domain);
  if ((budget_bytes_ > 0 &&
       WillAddExceed(mem_bytes_, state_bytes, budget_bytes_)) ||
      (grant_cache_.has_value() && !grant_cache_->Reserve(state_bytes))) {
    return Status::kSuccess;
  }
  std::unique_ptr<CompactState> st;
  std::vector<uint8_t> touched;
  const Status alloc_st = RunAllocSafeWithRollback(
      [&]() -> Status {
        st = std::make_unique<CompactState>(
            group_keys_.size(), *compact_layout_, compact_->state_layout);
        st->state_words.assign(domain * words_per_group, 0);
        st->num_groups = domain;
        touched.assign(domain, 0);
        return Status::kSuccess;
      },
      [&]() {
        if (grant_cache_.has_value()) {
          grant_cache_->Release(state_bytes);
        }
      });
  if (!alloc_st.ok()) {
    return Status::kSuccess;
  }
  group_join_state_ = std::move(st);
  group_join_touched_ = std::move(touched);
  group_join_bytes_ = state_bytes;
  group_join_build_count_ = bn;
  group_join_has_null_pad_ = group_join_allow_null_pad_;
  group_join_active_ = true;
  compact_active_ = false;
  int64_key_index_active_ = false;
  compact_.reset();
  ChargeMemBytes(state_bytes);
  ObserveOocPeakMemory(mem_bytes_, &last_reported_peak_bytes_);
  return Status::kSuccess;
}

Status OocGroupAggSink::DemoteGroupJoinToAggTable() {
  if (!group_join_active_ || group_join_state_ == nullptr) {
    ReleaseGroupJoinState();
    return Status::kSuccess;
  }
  if (agg_table_ == nullptr) {
    agg_table_ =
        std::make_unique<PipelineGroupTable>(&input_schema_, &aggregates_);
  }
  ResetInt64KeyIndex();
  const size_t ng = group_keys_.size();
  const size_t na = aggregates_.size();
  size_t new_mem = 0;
  std::vector<Value> key_vals(ng);
  Row key;
  Row display_key;
  std::string merge_blob;
  for (size_t slot = 0; slot < group_join_touched_.size(); ++slot) {
    if (group_join_touched_[slot] == 0) continue;
    if ((slot & 4095U) == 0) {
      RETURN_IF_FAIL(CheckOocCancel(nullptr));
    }
    if (slot < group_join_build_count_) {
      if (group_join_ctx_ == nullptr ||
          !group_join_ctx_->ExtractBuildRowValues(slot, group_join_build_cols_,
                                                  &key_vals)) {
        return StatusError(SC::kCorrupt,
                           "failed to read build key during group-join demote");
      }
    } else {
      std::fill(key_vals.begin(), key_vals.end(), Value());
    }
    // Build cells keep their source bytes. Rows that arrive after this
    // demotion look groups up by the canonical key, so store that form.
    key.values_.clear();
    display_key.values_.clear();
    bool has_display = false;
    for (size_t k = 0; k < ng; ++k) {
      Value& raw = key_vals[k];
      if (raw.type == VT::kVarChar && raw.Collation() == 0 &&
          group_key_slots_[k].has_value() &&
          *group_key_slots_[k] < input_schema_.ColumnCount()) {
        // Join output tiles tag cells with the column collation.
        (void)raw.SetCollation(
            input_schema_.GetColumn(*group_key_slots_[k]).GetCollation());
      }
      AppendCanonicalGroupKey(raw, ng, &key.values_, &display_key.values_,
                              &has_display);
    }
    const size_t old_groups = agg_table_->size();
    ASSIGN_OR_RETURN(
        size_t, gid,
        agg_table_->FindOrCreateWithDisplay(
            key.values_, has_display ? &display_key.values_ : nullptr));
    const bool inserted = agg_table_->size() > old_groups;
    const uint8_t* rec = group_join_state_->GroupPtr(slot);
    for (size_t a = 0; a < na; ++a) {
      if (aggregates_[a] == nullptr) continue;
      ASSIGN_OR_RETURN(AggAcc*, dst, agg_table_->StateFor(gid, a));
      if (inserted) {
        RETURN_IF_FAIL(
            group_join_state_->CopyFieldToAggAcc(rec, a, aggregates_[a], dst));
        continue;
      }
      // Build keys the join index keeps apart can still be one group.
      AggAcc src(aggregates_[a], shapes_[a]);
      RETURN_IF_FAIL(
          group_join_state_->CopyFieldToAggAcc(rec, a, aggregates_[a], &src));
      RETURN_IF_FAIL(MergeAccumulatorDirect(dst, src, shapes_[a], &merge_blob));
    }
    if (inserted) {
      new_mem += EstimateAggGroupCost(GroupKeyMemoryBytes(*agg_table_, gid),
                                      aggregates_, 80);
    }
  }
  ReleaseGroupJoinState();
  if (grant_cache_.has_value() && new_mem > 0 &&
      !grant_cache_->Reserve(new_mem)) {
    return StatusError(SC::kMemoryLimitExceeded,
                       "OOC group-join demotion grant exhausted");
  }
  ChargeMemBytes(new_mem);
  return Status::kSuccess;
}

Status OocGroupAggSink::ConsumeGroupJoinBatch(PipelineContext* ctx,
                                              const TileView& input,
                                              size_t active_rows,
                                              ChildBatch& children,
                                              bool* handled) {
  *handled = false;
  if (!group_join_active_ || group_join_state_ == nullptr ||
      group_join_probe_src_ == nullptr) {
    return Status::kSuccess;
  }
  const std::span<const uint32_t> batch_ids =
      group_join_probe_src_->LastBatchSurrogateIds(group_join_worker_id_);
  if (batch_ids.size() != input.Size()) {
    RETURN_IF_FAIL(DemoteGroupJoinToAggTable());
    return Status::kSuccess;
  }
  const size_t domain = group_join_touched_.size();
  for (size_t idx = 0; idx < active_rows; ++idx) {
    if (batch_ids[idx] >= domain) {
      RETURN_IF_FAIL(DemoteGroupJoinToAggTable());
      return Status::kSuccess;
    }
  }
  const size_t n = input.Size();
  const size_t phys_n = input.PhysicalSize();
  const bool input_has_sel = input.HasSelection();
  if (input_has_sel) {
    for (size_t a = 0; a < aggregates_.size(); ++a) {
      const auto& slot = agg_direct_slots_[a];
      if (aggregates_[a] && !slot.is_count_star && !slot.child_slot &&
          slot.volatile_child) {
        RETURN_IF_FAIL(DemoteGroupJoinToAggTable());
        return Status::kSuccess;
      }
    }
  }
  const size_t na = group_join_state_->na;
  if (compact_eval_cols_.size() != na) {
    compact_eval_cols_.resize(na);
  }
  TileArena flatten_arena = MakePipelineWireArena();
  compact_agg_views_.assign(na, CompactAggInputView{});
  std::vector<const TimestampValue*> agg_ts_ptrs(na, nullptr);
  size_t tile_any_str_bytes = 0;
  for (size_t a = 0; a < na; ++a) {
    const AggregateExpression* agg = aggregates_[a];
    if (agg == nullptr) continue;
    CompactAggInputView& v = compact_agg_views_[a];
    v.agg_type = agg->GetType();
    v.is_partial_bytes = LambAggregateTraits::IsPartialSumAvgInput(*agg);
    if (agg_direct_slots_[a].is_count_star) {
      v.is_count_star = true;
      continue;
    }
    AggregateInputView& col = v;
    size_t expected_col_size = phys_n;
    bool direct_all_null = false;
    if (agg_direct_slots_[a].child_slot.has_value()) {
      const slot_t cslot = *agg_direct_slots_[a].child_slot;
      if (cslot >= input.ColumnCount()) {
        RETURN_IF_FAIL(DemoteGroupJoinToAggTable());
        return Status::kSuccess;
      }
      const TileColumnView& tcol = input.Col(cslot);
      ASSIGN_OR_RETURN(AggregateInputView, borrowed,
                       BorrowOrFlattenTileColumn(
                           tcol, v.agg_type != AT::kCount, flatten_arena,
                           &direct_all_null, v.agg_type == AT::kAnyValue));
      col = borrowed;
      if (v.agg_type == AT::kAnyValue && !direct_all_null &&
          !tcol.is_heterogeneous &&
          (tcol.logical_type == VT::kTimestamp ||
           tcol.logical_type == VT::kDatetime) &&
          tcol.phys_type.kind == PhysTypeKind::kTs128 && tcol.phys_rows > 0) {
        if (tcol.encoding == TileEncoding::kFlat) {
          agg_ts_ptrs[a] = tcol.As<TimestampValue>();
        } else {
          ASSIGN_OR_RETURN(
              TileColumnView, flat_ts,
              TileView::FlattenColumn(tcol, nullptr, tcol.phys_rows,
                                      flatten_arena, false));
          agg_ts_ptrs[a] = flat_ts.As<TimestampValue>();
          col.nulls = TileNullSpan(flat_ts);
        }
      }
      v.is_physical_col = true;
    } else {
      auto result =
          EvaluateChild(ctx, a, input, children, compact_eval_cols_[a]);
      if (!result.HasValue()) {
        const auto code = result.GetStatus().GetCode();
        if ((input_has_sel || ChildStage(a)) &&
            (code == SC::kIsInfinity || code == SC::kInvalidArgument ||
             code == SC::kRuntimeError)) {
          RETURN_IF_FAIL(DemoteGroupJoinToAggTable());
          return Status::kSuccess;
        }
        return result.GetStatus();
      }
      col = result.MoveValue();
      if (v.agg_type == AT::kAnyValue && !col.heterogeneous &&
          (col.col_type == VT::kTimestamp || col.col_type == VT::kDatetime) &&
          !(ChildStage(a) && children.ready) &&
          compact_eval_cols_[a].Type() == col.col_type &&
          compact_eval_cols_[a].TimestampData().size() >= n) {
        agg_ts_ptrs[a] = compact_eval_cols_[a].TimestampData().data();
      }
      v.is_physical_col = false;
      expected_col_size = n;
    }
    if (col.heterogeneous || col.size != expected_col_size) {
      RETURN_IF_FAIL(DemoteGroupJoinToAggTable());
      return Status::kSuccess;
    }
    const ValueType ctype = col.col_type;
    if (group_join_state_->layout.exact_input[a] && ctype != VT::kNull) {
      if (const auto slot = agg_direct_slots_[a].child_slot) {
        if (*slot >= input_schema_.ColumnCount() ||
            ctype != input_schema_.GetColumn(*slot).Type()) {
          RETURN_IF_FAIL(DemoteGroupJoinToAggTable());
          return Status::kSuccess;
        }
      } else if (const auto* stage = ChildStage(a);
                 stage != nullptr && !stage->stage.program.code.empty()) {
        if (ctype != stage->stage.program.code.back().type) {
          RETURN_IF_FAIL(DemoteGroupJoinToAggTable());
          return Status::kSuccess;
        }
      } else if (group_join_state_->agg_expected_types[a] != VT::kNull &&
                 ctype != group_join_state_->agg_expected_types[a]) {
        RETURN_IF_FAIL(DemoteGroupJoinToAggTable());
        return Status::kSuccess;
      }
    }
    v.all_null = (ctype == VT::kNull) || direct_all_null;
    v.has_nulls = v.all_null || HasNullBits(col.nulls, col.size);
    if (v.is_partial_bytes) {
      const AggFieldLayout& f = group_join_state_->state_layout
                                    .fields[group_join_state_->SlotIndex(a)];
      if (!v.is_physical_col || !f.has_tag || !f.has_count) {
        RETURN_IF_FAIL(DemoteGroupJoinToAggTable());
        return Status::kSuccess;
      }
      if (!v.all_null) {
        if (ctype != VT::kBytes || v.slices == nullptr) {
          RETURN_IF_FAIL(DemoteGroupJoinToAggTable());
          return Status::kSuccess;
        }
        const bool is_avg = (v.agg_type == AT::kAvg);
        for (size_t idx = 0; idx < phys_n; ++idx) {
          if (v.has_nulls && v.IsNull(idx)) continue;
          CompactState::PartialBlobKind bkind =
              CompactState::PartialBlobKind::kNone;
          if (!CompactState::ValidatePartialSumAvgBlob(v.slices[idx].View(),
                                                       is_avg, &bkind)) {
            RETURN_IF_FAIL(DemoteGroupJoinToAggTable());
            return Status::kSuccess;
          }
          if ((bkind == CompactState::PartialBlobKind::kNumeric128 ||
               bkind == CompactState::PartialBlobKind::kWideNumeric) &&
              !f.has_scale) {
            RETURN_IF_FAIL(DemoteGroupJoinToAggTable());
            return Status::kSuccess;
          }
        }
      }
      v.i64 = nullptr;
      v.f64 = nullptr;
      continue;
    }
    if (v.agg_type == AT::kCount || v.all_null) continue;
    const AggFieldLayout& f =
        group_join_state_->state_layout.fields[group_join_state_->SlotIndex(a)];
    if (ctype == VT::kInt64 && col.is_unsigned &&
        !(v.agg_type == AT::kAnyValue && f.has_tag) &&
        f.static_kind != CompactState::kKindUInt64) {
      RETURN_IF_FAIL(DemoteGroupJoinToAggTable());
      return Status::kSuccess;
    }
    const bool is_sum_avg = (v.agg_type == AT::kSum || v.agg_type == AT::kAvg);
    const bool is_min_max = (v.agg_type == AT::kMin || v.agg_type == AT::kMax);
    const bool is_any_val = (v.agg_type == AT::kAnyValue);
    if (is_sum_avg || is_min_max || is_any_val) {
      const bool int_ok =
          ctype == VT::kInt64 || ((is_min_max || is_any_val) &&
                                  (ctype == VT::kDate || ctype == VT::kTime));
      const bool num_ok = ctype == VT::kNumeric && f.has_scale &&
                          CompactState::HasReadableNumericStorage(v);
      const bool str_ok =
          is_any_val && ctype == VT::kVarChar && v.slices != nullptr;
      const bool ts_ok = is_any_val &&
                         (ctype == VT::kTimestamp || ctype == VT::kDatetime) &&
                         f.has_high && agg_ts_ptrs[a] != nullptr;
      if (!(int_ok && v.i64) && !(ctype == VT::kDouble && v.f64) && !num_ok &&
          !str_ok && !ts_ok) {
        RETURN_IF_FAIL(DemoteGroupJoinToAggTable());
        return Status::kSuccess;
      }
      if (str_ok) {
        const size_t ng = group_join_state_->ng;
        if (const auto slot = agg_direct_slots_[a].child_slot;
            slot.has_value() && *slot < input_schema_.ColumnCount() &&
            input_schema_.GetColumn(*slot).GetCollation() != 0) {
          RETURN_IF_FAIL(DemoteGroupJoinToAggTable());
          return Status::kSuccess;
        }
        if (ng + a < output_schema_.ColumnCount() &&
            output_schema_.GetColumn(ng + a).GetCollation() != 0) {
          RETURN_IF_FAIL(DemoteGroupJoinToAggTable());
          return Status::kSuccess;
        }
        for (size_t idx = 0; idx < expected_col_size; ++idx) {
          if (v.has_nulls && v.IsNull(idx)) continue;
          const size_t len = v.slices[idx].length;
          if (len > CompactState::kMaxArenaStrLen) {
            RETURN_IF_FAIL(DemoteGroupJoinToAggTable());
            return Status::kSuccess;
          }
          if (len > CompactState::kMaxInlineStrLen) {
            tile_any_str_bytes = SaturatingAddBytes(tile_any_str_bytes, len);
          }
        }
      }
      if (group_join_state_->agg_expected_types[a] != VT::kNull &&
          group_join_state_->agg_expected_types[a] != ctype) {
        RETURN_IF_FAIL(DemoteGroupJoinToAggTable());
        return Status::kSuccess;
      }
      if (!CompactState::MatchesStaticKind(f, v)) {
        RETURN_IF_FAIL(DemoteGroupJoinToAggTable());
        return Status::kSuccess;
      }
    }
  }
  if (tile_any_str_bytes > 0 && budget_bytes_ > 0 &&
      WillAddExceed(mem_bytes_, tile_any_str_bytes, budget_bytes_)) {
    RETURN_IF_FAIL(DemoteGroupJoinToAggTable());
    return Status::kSuccess;
  }
  for (size_t a = 0; a < na; ++a) {
    if (aggregates_[a] != nullptr && !compact_agg_views_[a].is_count_star &&
        !compact_agg_views_[a].all_null &&
        !compact_agg_views_[a].is_partial_bytes &&
        (compact_agg_views_[a].agg_type == AT::kSum ||
         compact_agg_views_[a].agg_type == AT::kAvg ||
         compact_agg_views_[a].agg_type == AT::kMin ||
         compact_agg_views_[a].agg_type == AT::kMax ||
         compact_agg_views_[a].agg_type == AT::kAnyValue) &&
        group_join_state_->agg_expected_types[a] == VT::kNull) {
      group_join_state_->agg_expected_types[a] = compact_agg_views_[a].col_type;
    }
  }
  RowMapping rows{0, input_has_sel ? input.Selection().data() : nullptr};
  const auto& updates = group_join_state_->layout.updates;
  const size_t width = updates.size();
  const AggStateLayout& sl = group_join_state_->state_layout;
  for (size_t idx = 0; idx < active_rows; ++idx) {
    if (idx > 0 && (idx & 4095U) == 0) {
      RETURN_IF_FAIL(CheckOocCancel(ctx));
    }
    const uint32_t slot = batch_ids[idx];
    uint8_t* rec = group_join_state_->GroupPtr(slot);
    auto active = [&](size_t a, const CompactAggInputView& av, size_t ar) {
      return aggregates_[updates[a]] && !av.all_null &&
             !(av.has_nulls && av.IsNull(ar));
    };
    for (size_t a = 0; a < width; ++a) {
      const auto& av = compact_agg_views_[updates[a]];
      const size_t ar = av.RowAt(rows, idx);
      if (!active(a, av, ar)) continue;
      const AggFieldLayout& f = sl.fields[a];
      if (av.is_partial_bytes) {
        int64_t pc = 0;
        std::memcpy(&pc, av.slices[ar].View().data(), sizeof(pc));
        if (AggStateLayout::LoadI64(rec, f.count_offset) > INT64_MAX - pc) {
          return StatusError(SC::kIsInfinity, "aggregate count overflow");
        }
      } else if (av.agg_type != AT::kAnyValue && f.has_count) {
        RETURN_IF_FAIL(CheckAggregateCount(
            AggStateLayout::LoadI64(rec, f.count_offset), 1));
      }
    }
    group_join_touched_[slot] = 1;
    try {
      for (size_t a = 0; a < width; ++a) {
        const auto& av = compact_agg_views_[updates[a]];
        const size_t ar = av.RowAt(rows, idx);
        if (!active(a, av, ar)) continue;
        const AggFieldLayout& f = sl.fields[a];
        switch (av.agg_type) {
          case AT::kCount:
            AggStateLayout::StoreI64(
                rec, f.count_offset,
                AggStateLayout::LoadI64(rec, f.count_offset) + 1);
            break;
          case AT::kSum:
          case AT::kAvg:
            if (av.is_partial_bytes) {
              RETURN_IF_FAIL(group_join_state_->ApplyPartialSumAvgBlob(
                  rec, f, av.agg_type, av.slices[ar].View()));
            } else if (av.col_type == VT::kNumeric) {
              const bool allow_wide_defer =
                  aggregates_[updates[a]]->GetPartialMode() !=
                  PartialAggMode::kNone;
              if (av.decimal_layout == DecimalLayout::kDec64 &&
                  av.i64 != nullptr) {
                RETURN_IF_FAIL(group_join_state_->AddDec64Value(
                    rec, f, av.i64[ar], av.decimal_scale, /*weight=*/1,
                    allow_wide_defer));
              } else {
                Numeric128 nv;
                RETURN_IF_FAIL(CompactState::ReadNumericAt(av, ar, &nv));
                RETURN_IF_FAIL(group_join_state_->AddNumericValue(
                    rec, f, nv, allow_wide_defer));
              }
              if (f.has_count) {
                AggStateLayout::StoreI64(
                    rec, f.count_offset,
                    AggStateLayout::LoadI64(rec, f.count_offset) + 1);
              }
            } else if (av.i64 != nullptr && av.is_unsigned) {
              const uint8_t cur_k = group_join_state_->GetKind(rec, f);
              const platform::UInt128 prior =
                  cur_k == CompactState::kKindEmpty
                      ? platform::UInt128{0}
                      : CompactState::LoadUInt128(rec, f);
              const platform::UInt128 next =
                  prior + static_cast<platform::UInt128>(
                              static_cast<uint64_t>(av.i64[ar]));
              const PartialAggMode pmode =
                  aggregates_[updates[a]]->GetPartialMode();
              if (av.agg_type == AT::kSum &&
                  pmode != PartialAggMode::kPartial &&
                  pmode != PartialAggMode::kCombine &&
                  next > platform::UInt128{UINT64_MAX}) {
                return StatusError(SC::kIsInfinity, "uint64 overflow in SUM");
              }
              CompactState::StoreUInt128(rec, f, next);
              group_join_state_->SetKind(rec, f, CompactState::kKindUInt64);
              if (f.has_count) {
                AggStateLayout::StoreI64(
                    rec, f.count_offset,
                    AggStateLayout::LoadI64(rec, f.count_offset) + 1);
              }
            } else if (av.i64 != nullptr) {
              const uint8_t cur_k = group_join_state_->GetKind(rec, f);
              const platform::Int128 prior =
                  cur_k == CompactState::kKindEmpty
                      ? platform::Int128{0}
                      : AggStateLayout::LoadInt128(rec, f);
              AggStateLayout::StoreInt128(
                  rec, f, prior + static_cast<platform::Int128>(av.i64[ar]));
              group_join_state_->SetKind(rec, f, CompactState::kKindInt64);
              if (f.has_count) {
                AggStateLayout::StoreI64(
                    rec, f.count_offset,
                    AggStateLayout::LoadI64(rec, f.count_offset) + 1);
              }
            } else {
              group_join_state_->AddDoubleExactLazy(rec, f, av.DoubleAt(ar));
            }
            break;
          case AT::kMin:
          case AT::kMax: {
            const bool is_min = (av.agg_type == AT::kMin);
            const uint8_t cur_k = group_join_state_->GetKind(rec, f);
            if (av.col_type == VT::kNumeric) {
              Numeric128 nv;
              RETURN_IF_FAIL(CompactState::ReadNumericAt(av, ar, &nv));
              if (cur_k == CompactState::kKindEmpty) {
                group_join_state_->SetKind(rec, f, CompactState::kKindDec128);
                CompactState::StoreNumericRaw(rec, f, nv);
              } else {
                const Numeric128 cur = Numeric128::FromRaw(
                    AggStateLayout::LoadI64(rec, f.high_offset),
                    static_cast<uint64_t>(
                        AggStateLayout::LoadI64(rec, f.value_offset)),
                    CompactState::LoadScale(rec, f));
                const int cmp = Numeric128::Compare(nv, cur);
                if (is_min ? (cmp < 0) : (cmp > 0)) {
                  CompactState::StoreNumericRaw(rec, f, nv);
                }
              }
              if (f.has_count) {
                AggStateLayout::StoreI64(
                    rec, f.count_offset,
                    AggStateLayout::LoadI64(rec, f.count_offset) + 1);
              }
            } else if (av.i64 != nullptr && av.is_unsigned) {
              const auto val = static_cast<uint64_t>(av.i64[ar]);
              if (cur_k == CompactState::kKindEmpty) {
                group_join_state_->SetKind(rec, f, CompactState::kKindUInt64);
                AggStateLayout::StoreI64(rec, f.value_offset,
                                         static_cast<int64_t>(val));
              } else {
                const auto cur = static_cast<uint64_t>(
                    AggStateLayout::LoadI64(rec, f.value_offset));
                if (is_min ? (val < cur) : (val > cur)) {
                  AggStateLayout::StoreI64(rec, f.value_offset,
                                           static_cast<int64_t>(val));
                }
              }
              if (f.has_count) {
                AggStateLayout::StoreI64(
                    rec, f.count_offset,
                    AggStateLayout::LoadI64(rec, f.count_offset) + 1);
              }
            } else if (av.i64 != nullptr) {
              const int64_t val = av.i64[ar];
              const uint8_t kind = CompactState::IntExtremeKind(av.col_type);
              if (cur_k == CompactState::kKindEmpty) {
                group_join_state_->SetKind(rec, f, kind);
                AggStateLayout::StoreI64(rec, f.value_offset, val);
                if (f.has_count) {
                  AggStateLayout::StoreI64(rec, f.count_offset, 1);
                }
              } else {
                const int64_t cur =
                    AggStateLayout::LoadI64(rec, f.value_offset);
                if (is_min ? (val < cur) : (val > cur)) {
                  AggStateLayout::StoreI64(rec, f.value_offset, val);
                }
                if (f.has_count) {
                  AggStateLayout::StoreI64(
                      rec, f.count_offset,
                      AggStateLayout::LoadI64(rec, f.count_offset) + 1);
                }
              }
            } else {
              const double val = av.DoubleAt(ar);
              if (std::isnan(val)) {
                group_join_state_->SetKind(rec, f, CompactState::kKindNan);
              } else if (cur_k == CompactState::kKindEmpty) {
                group_join_state_->SetKind(rec, f, CompactState::kKindDouble);
                CompactState::StoreDouble(rec, f, val);
              } else if (cur_k == CompactState::kKindDouble) {
                const double cur = CompactState::LoadDouble(rec, f);
                if (is_min ? (val < cur) : (val > cur)) {
                  CompactState::StoreDouble(rec, f, val);
                }
              }
              if (f.has_count) {
                AggStateLayout::StoreI64(
                    rec, f.count_offset,
                    AggStateLayout::LoadI64(rec, f.count_offset) + 1);
              }
            }
            break;
          }
          case AT::kAnyValue: {
            const uint8_t cur_k = group_join_state_->GetKind(rec, f);
            if (cur_k != CompactState::kKindEmpty) break;
            if (av.col_type == VT::kVarChar) {
              ASSIGN_OR_RETURN(int64_t, h,
                               group_join_state_->InternAggStringChecked(
                                   av.slices[ar].View()));
              AggStateLayout::StoreI64(rec, f.value_offset, h);
              group_join_state_->SetKind(rec, f, CompactState::kKindVarChar);
            } else if (av.col_type == VT::kTimestamp ||
                       av.col_type == VT::kDatetime) {
              CompactState::StoreTimestampRaw(rec, f,
                                              agg_ts_ptrs[updates[a]][ar]);
              group_join_state_->SetKind(rec, f,
                                         av.col_type == VT::kTimestamp
                                             ? CompactState::kKindTimestamp
                                             : CompactState::kKindDatetime);
            } else if (av.col_type == VT::kNumeric) {
              Numeric128 nv;
              RETURN_IF_FAIL(CompactState::ReadNumericAt(av, ar, &nv));
              CompactState::StoreNumericRaw(rec, f, nv);
              group_join_state_->SetKind(rec, f, CompactState::kKindDec128);
            } else if (av.i64 != nullptr && av.is_unsigned) {
              AggStateLayout::StoreI64(rec, f.value_offset, av.i64[ar]);
              group_join_state_->SetKind(rec, f, CompactState::kKindUInt64);
            } else if (av.i64 != nullptr) {
              AggStateLayout::StoreI64(rec, f.value_offset, av.i64[ar]);
              group_join_state_->SetKind(
                  rec, f, CompactState::IntExtremeKind(av.col_type));
            } else {
              CompactState::StoreDouble(rec, f, av.DoubleAt(ar));
              group_join_state_->SetKind(rec, f, CompactState::kKindDouble);
            }
            if (f.has_count) {
              AggStateLayout::StoreI64(rec, f.count_offset, 1);
            }
            break;
          }
          default:
            return StatusError(SC::kInvalidArgument,
                               "unsupported group-join aggregate op");
        }
      }
    } catch (const std::bad_alloc&) {
      return Status::kMemoryLimitExceeded;
    }
  }
  if (group_join_state_->agg_str_arena_bytes >
      group_join_state_->charged_agg_str_arena_bytes) {
    const size_t delta = group_join_state_->agg_str_arena_bytes -
                         group_join_state_->charged_agg_str_arena_bytes;
    if (!grant_cache_.has_value() || grant_cache_->Reserve(delta)) {
      ChargeMemBytes(delta);
      group_join_bytes_ = SaturatingAddBytes(group_join_bytes_, delta);
      group_join_state_->charged_agg_str_arena_bytes =
          group_join_state_->agg_str_arena_bytes;
      ObserveOocPeakMemory(mem_bytes_, &last_reported_peak_bytes_);
    } else {
      RETURN_IF_FAIL(DemoteGroupJoinToAggTable());
      total_input_rows_ += active_rows;
      group_join_fast_rows_ += active_rows;
      *handled = true;
      return Status::kSuccess;
    }
  }
  total_input_rows_ += active_rows;
  group_join_fast_rows_ += active_rows;
  *handled = true;
  return Status::kSuccess;
}

StatusOr<std::shared_ptr<PipelineSource>> OocGroupAggSink::FinalizeGroupJoin(
    PipelineContext* ctx) {
  const ScopeExit cleanup([&]() noexcept {
    for (auto& w : workers_) {
      if (w != nullptr) {
        w->ReleaseGroupJoinState();
        if (w->grant_cache_.has_value()) {
          w->grant_cache_->ReleaseAll();
        }
        w.reset();
      }
    }
    workers_.clear();
    ReleaseGroupJoinState();
    if (group_join_ctx_ != nullptr) {
      group_join_ctx_->ReleaseResidentMemory();
    }
  });
  OocGroupAggSink* dst = this;
  if (!workers_.empty()) {
    std::vector<OocGroupAggSink*> active;
    for (auto& w : workers_) {
      if (w == nullptr) continue;
      FlushOocPeakMemory(w->mem_bytes_, &w->last_reported_peak_bytes_);
      total_input_rows_ += w->total_input_rows_;
      if (w->group_join_active_ && w->group_join_state_ != nullptr) {
        active.push_back(w.get());
      }
    }
    if (active.empty()) {
      output_groups_ = std::make_shared<std::atomic<size_t>>(0);
      finalized_ = true;
      auto out_guard = std::move(consumer_guard_);
      consumer_guard_.reset();
      auto out_cache = std::move(grant_cache_);
      grant_cache_.reset();
      return std::make_shared<TileVectorSource>(
          std::vector<TileView>{}, label_ + "Output", std::move(out_guard),
          std::move(out_cache));
    }
    dst = active[0];
    const auto& updates = dst->group_join_state_->layout.updates;
    const size_t width = updates.size();
    for (size_t wi = 1; wi < active.size(); ++wi) {
      OocGroupAggSink* src = active[wi];
      for (size_t slot = 0; slot < src->group_join_touched_.size(); ++slot) {
        if (src->group_join_touched_[slot] == 0) continue;
        if ((slot & 4095U) == 0) {
          RETURN_IF_FAIL(CheckOocCancel(ctx));
        }
        dst->group_join_touched_[slot] = 1;
        uint8_t* dst_rec = dst->group_join_state_->GroupPtr(slot);
        const uint8_t* src_rec = src->group_join_state_->GroupPtr(slot);
        try {
          for (size_t i = 0; i < width; ++i) {
            const AggFieldLayout& df =
                dst->group_join_state_->state_layout.fields[i];
            const AggFieldLayout& sf =
                src->group_join_state_->state_layout.fields[i];
            RETURN_IF_FAIL(dst->group_join_state_->MergeSlot(
                aggregates_[updates[i]], dst_rec, df, *src->group_join_state_,
                src_rec, sf));
          }
        } catch (const std::bad_alloc&) {
          return Status::kMemoryLimitExceeded;
        }
      }
    }
  }
  std::vector<uint32_t> active_slots;
  if (dst->group_join_state_ != nullptr) {
    RETURN_IF_FAIL(RunAllocSafe(
        [&]() -> Status {
          active_slots.reserve(dst->group_join_touched_.size());
          for (size_t slot = 0; slot < dst->group_join_touched_.size();
               ++slot) {
            if (dst->group_join_touched_[slot] != 0) {
              active_slots.push_back(static_cast<uint32_t>(slot));
            }
          }
          return Status::kSuccess;
        },
        "OOC group-join active slots out of memory", SC::kMemoryLimitExceeded));
  }
  const size_t ng = group_keys_.size();
  const size_t na = aggregates_.size();
  const auto& jc = *group_join_ctx_;
  const size_t bn = dst->group_join_build_count_;
  auto build_row = [&](size_t idx) -> StatusOr<std::optional<Row>> {
    const uint32_t slot = active_slots[idx];
    Row row(std::vector<Value>(ng + na));
    if (slot < bn) {
      std::vector<Value> kvals;
      if (!jc.ExtractBuildRowValues(slot, group_join_build_cols_, &kvals)) {
        return StatusError(SC::kCorrupt,
                           "failed to read build key during group-join output");
      }
      for (size_t k = 0; k < ng; ++k) {
        row[k] = std::move(kvals[k]);
      }
    }
    const uint8_t* rec = dst->group_join_state_->GroupPtr(slot);
    for (size_t a = 0; a < na; ++a) {
      if (aggregates_[a] == nullptr) continue;
      const AggFieldLayout& f =
          dst->group_join_state_->state_layout
              .fields[dst->group_join_state_->SlotIndex(a)];
      ASSIGN_OR_RETURN(
          Value, v,
          dst->group_join_state_->FinishSlotValue(aggregates_[a], rec, f));
      row[ng + a] = std::move(v);
    }
    if (having_predicate_) {
      ASSIGN_OR_RETURN(bool, keep, KeepsGroupRow(row));
      if (!keep) return std::optional<Row>{std::nullopt};
    }
    return std::optional<Row>{std::move(row)};
  };
  ASSIGN_OR_RETURN(std::shared_ptr<PipelineSource>, src,
                   FinalizeBufferedOutput(ctx, dst->mem_bytes_,
                                          active_slots.size(), build_row));
  group_join_groups_emitted_ = output_groups_->load();
  return src;
}

void OocGroupAggSink::ResetInt64KeyIndex() noexcept {
  int64_group_index_.Clear();
  int64_null_group_id_.reset();
  int64_key_type_ = VT::kNull;
  int64_key_is_unsigned_ = false;
  if (int64_index_bytes_ > 0) {
    ReleaseMemBytes(int64_index_bytes_);
    if (grant_cache_.has_value()) {
      grant_cache_->Release(int64_index_bytes_);
    }
    int64_index_bytes_ = 0;
  }
}

void OocGroupAggSink::BindAggregateInputs() {
  if (agg_direct_slots_.size() == aggregates_.size()) return;
  agg_direct_slots_.resize(aggregates_.size());
  for (size_t ai = 0; ai < aggregates_.size(); ++ai) {
    const auto* agg = aggregates_[ai];
    if (!agg || (!LambAggregateTraits::SimpleRawInput(*agg) &&
                 !LambAggregateTraits::IsPartialSumAvgInput(*agg))) {
      continue;
    }
    if (LambAggregateTraits::CountStar(*agg)) {
      agg_direct_slots_[ai].is_count_star = true;
      continue;
    }
    // Explicit casts must round before AVG updates its numerator.
    agg_direct_slots_[ai].child_slot =
        ResolveColumnSlot(agg->Child(), input_schema_);
  }
}

void OocGroupAggSink::SetGroupEstimate(size_t domain, size_t rows) {
  if (!domain || !rows || group_keys_.empty() ||
      group_keys_.size() > CompactState::kMaxCompactKeys)
    return;
  BindAggregateInputs();
  for (size_t ai = 0; ai < aggregates_.size(); ++ai) {
    const auto* agg = aggregates_[ai];
    if (!agg ||
        (!LambAggregateTraits::SimpleRawInput(*agg) &&
         !LambAggregateTraits::IsPartialSumAvgInput(*agg)) ||
        !LambAggregateTraits::CompactKind(agg->GetType()))
      return;
    if (const auto* cs = ChildStage(ai)) {
      if (agg->GetType() != AT::kCount && !cs->stage.program.code.empty() &&
          !CompactState::CompactAdmissibleChildType(
              agg->GetType(), cs->stage.program.code.back().type)) {
        return;
      }
    }
  }
  if (!compact_layout_) BuildLayout();
  group_domain_ = domain;
  input_rows_estimate_ = rows;
}

bool OocGroupAggSink::CompactDenseActiveForTest(
    size_t worker_id) const noexcept {
  if (!workers_.empty()) {
    return worker_id < workers_.size() && workers_[worker_id] != nullptr &&
           workers_[worker_id]->compact_active_ &&
           workers_[worker_id]->compact_ != nullptr &&
           workers_[worker_id]->compact_->dense_active;
  }
  return worker_id == 0 && compact_active_ && compact_ != nullptr &&
         compact_->dense_active;
}

namespace {

constexpr size_t kMaxRadixParts = 64;
constexpr size_t kRadixMergeMinGroups = 4096;
constexpr size_t kParallelRadixRangeWords = 16;

// L24 (PartitionOwnedParallelBuild): choose P >= 4 * DOP (power of two,
// capped at kMaxRadixParts) when each partition retains >= 256 partial groups.
[[nodiscard]] size_t ComputeRadixPartCount(
    size_t num_active, size_t total_partial_groups) noexcept {
  const size_t target_parts =
      num_active > (kMaxRadixParts / 4) ? kMaxRadixParts : (num_active * 4);
  size_t num_parts = 4;
  while (num_parts * 2 <= target_parts &&
         total_partial_groups / (num_parts * 2) >= 256) {
    num_parts *= 2;
  }
  return num_parts;
}

struct RadixMergeChunkPolicy {
  bool emit_compact_chunks{false};
  bool use_topk_hint{false};
};

[[nodiscard]] RadixMergeChunkPolicy ComputeRadixMergeChunkPolicy(
    bool has_having, bool has_limit, size_t group_key_count, size_t agg_count,
    const Schema& output_schema,
    const std::optional<OocGroupAggSink::TopKHint>& topk_hint) noexcept {
  const bool emit_compact_chunks =
      group_key_count + agg_count == output_schema.ColumnCount();
  const bool use_topk_hint =
      !has_having && !has_limit && topk_hint.has_value() &&
      !topk_hint->keys.empty() && topk_hint->keep_count <= 16384 &&
      emit_compact_chunks &&
      std::ranges::all_of(topk_hint->keys, [&](const auto& key) {
        return key.agg_output_slot < output_schema.ColumnCount();
      });
  return {emit_compact_chunks, use_topk_hint};
}

}  // namespace

size_t OocGroupAggSink::PreferredGrantBytes(size_t workers) const {
  if (!group_domain_ || !workers || !compact_layout_) return 0;
  // Every worker may see every key, but never more groups than input rows.
  const size_t local =
      std::min(group_domain_, 1 + (input_rows_estimate_ - 1) / workers);
  const auto& updates = compact_layout_->updates;
  std::vector<ValueType> types(aggregates_.size(), VT::kNull);
  for (const auto a : updates) {
    if (auto slot = agg_direct_slots_[a].child_slot)
      types[a] = input_schema_.GetColumn(*slot).Type();
  }
  std::vector<ValueType> stage_types;
  if (child_stages_) {
    stage_types.reserve(child_stages_->unique.size());
    for (const auto& child : child_stages_->unique) {
      stage_types.push_back(child.stage.program.code.empty()
                                ? VT::kNull
                                : child.stage.program.code.back().type);
    }
  }
  const AggStateLayout sl = CompactState::BuildStateLayout(
      *compact_layout_, aggregates_, input_schema_, agg_direct_slots_,
      stage_types, child_stages_ ? &child_stages_->outputs : nullptr);
  const size_t bytes =
      CompactState::GroupBytes(group_keys_.size(), sl.record_bytes) +
      SumStorage(aggregates_, types, updates);
  constexpr auto max = std::numeric_limits<size_t>::max();
  if (local > max / bytes || local > max / 16) return max;
  const size_t resident = SaturatingAddBytes(
      local * bytes, CompactState::HashCapacityForGroups(local) *
                         CompactState::kBucketEntryBytes);
  const size_t total = SaturatingAddBytes(
      resident, QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes);
  if (workers > max / total) return max;
  size_t preferred = workers * total;
  // Reserve headroom for prepare_merge()'s permutation, output chunks, and at
  // least one radix merge wave so parallel kReduce does not fall back to
  // serial merge under its own preferred grant (#833).
  if (workers > 1 && local <= max / workers) {
    const size_t total_partial_groups = workers * local;
    if (total_partial_groups > kRadixMergeMinGroups) {
      using Wide = platform::UInt128;
      const size_t num_parts =
          ComputeRadixPartCount(workers, total_partial_groups);
      const auto [emit_compact_chunks, use_topk_hint] =
          ComputeRadixMergeChunkPolicy(static_cast<bool>(having_predicate_),
                                       output_limit_.has_value(),
                                       group_keys_.size(), aggregates_.size(),
                                       output_schema_, topk_hint_);
      Wide output = 0;
      if (emit_compact_chunks) {
        const size_t out_groups =
            use_topk_hint ? std::min(total_partial_groups,
                                     num_parts * topk_hint_->keep_count)
                          : total_partial_groups;
        output = CompactState::ChunkOutputBytes(
            output_schema_, out_groups,
            use_topk_hint ? num_parts : num_parts + workers);
      } else {
        const Wide columns = group_keys_.size() + aggregates_.size();
        output = (Wide{sizeof(Row)} + columns * sizeof(Value)) *
                 total_partial_groups;
      }
      constexpr size_t kWorkerMetaBytes =
          2 * kParallelRadixRangeWords * sizeof(uint64_t) +
          2 * sizeof(int64_t) + 2 * sizeof(uint8_t) +
          (kMaxRadixParts * 2 + 4) * sizeof(size_t);
      const Wide perm_and_meta = Wide{workers} * kWorkerMetaBytes +
                                 Wide{total_partial_groups} * sizeof(uint32_t);
      const Wide wave_parts = std::min(workers, num_parts);
      const Wide one_wave =
          (Wide{workers} * resident * wave_parts + (num_parts - 1)) / num_parts;
      const Wide headroom = output + perm_and_meta + one_wave;
      preferred = headroom > Wide{max} - preferred
                      ? max
                      : static_cast<size_t>(Wide{preferred} + headroom);
    }
  }
  return preferred;
}

Status OocGroupAggSink::InitSingleWorker(PipelineContext* ctx,
                                         size_t budget_bytes,
                                         bool register_consumer_guard) {
  child_batch_.reset();
  if (register_consumer_guard) {
    consumer_guard_.emplace(&ctx->grant);
  }
  budget_bytes_ = budget_bytes;
  partition_key_status_ = Status::kSuccess;
  const size_t max_refill =
      (partition_.Shared() && worker_count_ > 4)
          ? size_t{16384}
          : QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes;
  const size_t min_refill =
      (partition_.Shared() && worker_count_ > 4) ? size_t{4096} : size_t{65536};
  const size_t refill =
      budget_bytes_ > 0
          ? std::min<size_t>(max_refill,
                             std::max<size_t>(min_refill, budget_bytes_ / 4))
          : max_refill;
  grant_cache_.emplace(&ctx->grant, refill);

  group_key_slots_.assign(group_keys_.size(), std::nullopt);
  for (size_t i = 0; i < group_keys_.size(); ++i) {
    group_key_slots_[i] = ResolveColumnSlot(group_keys_[i], input_schema_);
  }

  all_combinable_ = true;
  has_collection_agg_ = false;
  bool any_distinct_state = false;
  shapes_.resize(aggregates_.size());
  for (size_t ai = 0; ai < aggregates_.size(); ++ai) {
    const AggregateExpression* agg = aggregates_[ai];
    if (agg == nullptr) {
      continue;
    }
    // AnalyzeShape performs string scans; compute it once per aggregate and
    // reuse it for every group and every spilled partial-state merge.
    shapes_[ai] = AggAcc::AnalyzeShape(agg, &input_schema_);
    if (shapes_[ai].distinct_mode) {
      any_distinct_state = true;
    }
    AggAcc probe(agg, shapes_[ai]);
    if (!probe.CanSerializePartial()) {
      all_combinable_ = false;
    }
    const AggregationType t = agg->GetType();
    if (t == AT::kArrayAgg || t == AT::kStringAgg || t == AT::kArrayConcatAgg ||
        t == AT::kPercentileCont || t == AT::kPercentileDisc ||
        t == AT::kMode || t == AT::kApproxCountDistinct ||
        t == AT::kApproxQuantiles || t == AT::kApproxTopCount ||
        t == AT::kApproxTopSum || !agg->InnerOrderBy().empty()) {
      has_collection_agg_ = true;
    }
  }
  // The operator chooses the representation once. Only a combinable
  // parent creates workers, and its merge reads partial states, never raw
  // rows. A smaller local budget may flush those states but cannot change
  // their representation.
  if (!partition_.Shared() && any_distinct_state &&
      (ProcessMemoryBudget::Global().AlwaysSpillEnabled() ||
       (budget_bytes_ > 0 && budget_bytes_ <= (size_t{256} << 10)))) {
    all_combinable_ = false;
  }
  if (group_keys_.empty() && all_combinable_ && !any_distinct_state &&
      !has_collection_agg_) {
    // A single O(1) scalar accumulator tuple never grows a hash table; avoid
    // hoarding a 64 KiB LocalBatchCache refill slab per worker.
    grant_cache_.emplace(&ctx->grant, 0);
  }

  // Detect one or more plain COUNT/SUM/AVG(DISTINCT expr) over the SAME child
  // expression for the O(1) sorted skew fallback: the sorter feeds each
  // distinct value once, so the skew table accumulates DISTINCT-stripped
  // clones whose states stay O(1).
  single_distinct_child_slot_.reset();
  shared_distinct_agg_indices_.clear();
  skew_strip_aggregates_.clear();
  shared_distinct_agg_indices_ =
      SharedStrippableDistinctAggregates(aggregates_, has_collection_agg_);
  if (!shared_distinct_agg_indices_.empty()) {
    skew_strip_aggregates_.reserve(shared_distinct_agg_indices_.size());
    for (const size_t strip_idx : shared_distinct_agg_indices_) {
      const AggregateExpression* strip_agg = aggregates_[strip_idx];
      auto stripped = std::make_shared<AggregateExpression>(
          strip_agg->GetType(), strip_agg->Child(), false);
      stripped->SetNullHandling(strip_agg->GetNullHandling());
      skew_strip_aggregates_.push_back(std::move(stripped));
    }
    const AggregateExpression* first_agg =
        aggregates_[shared_distinct_agg_indices_.front()];
    single_distinct_child_slot_ =
        ResolveColumnSlot(first_agg->Child(), input_schema_);
  }

  BindAggregateInputs();
  group_key_programs_.clear();
  key_jit_batches_ = child_jit_batches_ = 0;
  const bool stage_disabled = platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT");
  stage_jit_enabled_ = !stage_disabled;
  batch_threshold_ = stage_disabled ? SIZE_MAX : JitDefaultThresholdRows();
  batch_early_threshold_ = stage_disabled ? SIZE_MAX : JitEarlyPromotionRows();
  agg_child_programs_.clear();
  agg_child_programs_.resize(aggregates_.size());
  all_aggregates_direct_ = true;
  // Ungrouped (ng == 0) combinable aggregates may have kEvaluatedRuns
  // (SUM(expr)) or kOrdered (SUM(DOUBLE)/AVG); AcceptsMultiplicity() and
  // `repeatable` separately gate run-weighted folding on Use::kRuns /
  // != kOrdered, so allow compact mode here for all non-empty ng == 0 aggs.
  compact_capable_ = all_combinable_ &&
                     (!group_keys_.empty() || !aggregates_.empty()) &&
                     group_keys_.size() <= CompactState::kMaxCompactKeys;
  for (size_t ki = 0; compact_capable_ && ki < group_keys_.size(); ++ki) {
    if (group_key_slots_[ki]) continue;
    if (group_key_programs_.empty())
      group_key_programs_.resize(group_keys_.size());
    const auto& program =
        group_key_programs_[ki].emplace(group_keys_[ki], input_schema_, ki);
    if (program.Empty()) {
      compact_capable_ = false;
    } else if (stage_jit_enabled_ && !group_join_is_worker_) {
      // Populate shared guarded group-key entries once on the parent sink
      // before parallel workers initialize concurrently against
      // `child_stages_`.
      LambLiteralFrame lits;
      if (auto item = LambProjectionStage::Match(0, group_keys_[ki],
                                                 input_schema_, &lits);
          item && !HasNumericStageInput(item->program)) {
        if (!child_stages_) {
          auto st = std::make_shared<ChildStages>();
          st->keys.assign(aggregates_.size(), SIZE_MAX);
          st->outputs.assign(aggregates_.size(), SIZE_MAX);
          child_stages_ = std::move(st);
        }
        if (child_stages_->group_keys.size() < group_keys_.size()) {
          child_stages_->group_keys.resize(group_keys_.size());
        }
        auto entry = std::make_unique<ChildStages::GuardedGroupKeyEntry>();
        entry->bound.stage = std::move(*item);
        entry->bound.literals = std::move(lits);
        const LambScalar* p = &entry->bound.stage.program;
        entry->stage_program = StageProgram::Build(nullptr, {&p, 1});
        child_stages_->group_keys[ki] = std::move(entry);
      }
    }
  }
  for (size_t ai = 0; ai < aggregates_.size(); ++ai) {
    const AggregateExpression* agg = aggregates_[ai];
    if (agg == nullptr) {
      continue;
    }
    const bool is_partial_in = LambAggregateTraits::IsPartialSumAvgInput(*agg);
    if (!LambAggregateTraits::SimpleRawInput(*agg) && !is_partial_in) {
      all_aggregates_direct_ = false;
      compact_capable_ = false;
      continue;
    }
    if (!LambAggregateTraits::CompactKind(agg->GetType()))
      compact_capable_ = false;
    if (agg_direct_slots_[ai].is_count_star || agg_direct_slots_[ai].child_slot)
      continue;
    all_aggregates_direct_ = false;
    if (is_partial_in) {
      compact_capable_ = false;
      continue;
    }
    if (const auto* cs = ChildStage(ai)) {
      if (agg->GetType() != AT::kCount && !cs->stage.program.code.empty() &&
          !CompactState::CompactAdmissibleChildType(
              agg->GetType(), cs->stage.program.code.back().type)) {
        compact_capable_ = false;
      }
      continue;
    }
    if (child_stages_ && child_stages_->keys[ai] != SIZE_MAX) continue;
    if ((compact_capable_ || (group_keys_.empty() && all_combinable_)) &&
        agg->Child() != nullptr && StageEvalEnabled()) {
      agg_direct_slots_[ai].volatile_child = ContainsVolatileCall(agg->Child());
      auto& program = agg_child_programs_[ai];
      if (program.emplace(agg->Child(), input_schema_, ai).Empty()) {
        program.reset();
        compact_capable_ = false;
      }
    } else {
      compact_capable_ = false;
    }
  }

  agg_table_ =
      std::make_unique<PipelineGroupTable>(&input_schema_, &aggregates_);
  ResetInt64KeyIndex();
  compact_active_ = compact_capable_;
  if (compact_active_) {
    if (!compact_layout_) BuildLayout();
    std::vector<ValueType> stage_types;
    if (child_stages_) {
      stage_types.reserve(child_stages_->unique.size());
      for (const auto& child : child_stages_->unique) {
        stage_types.push_back(child.stage.program.code.empty()
                                  ? VT::kNull
                                  : child.stage.program.code.back().type);
      }
    }
    compact_ = std::make_unique<CompactState>(
        group_keys_.size(), *compact_layout_,
        CompactState::BuildStateLayout(
            *compact_layout_, aggregates_, input_schema_, agg_direct_slots_,
            stage_types, child_stages_ ? &child_stages_->outputs : nullptr));
  } else {
    compact_.reset();
  }
  int64_key_index_active_ = all_combinable_ && group_keys_.size() == 1 &&
                            group_key_slots_[0].has_value();
  int64_fast_key_rows_ = 0;
  skew_hot_key_rows_absorbed_ = 0;
  flushed_groups_ = 0;
  ResetAllMemBytes();
  last_reported_peak_bytes_ = 0;
  total_input_rows_ = 0;
  lamb_agg_batches_ = lamb_agg_jit_attempts_ = 0;
  group_agg_jit_batches_ = fused_child_batches_ = shared_key_reads_ = 0;
  fused_filter_batches_ = 0;
  fused_map_group_agg_batches_ = 0;
  fused_star_group_agg_batches_ = 0;
  fused_map_consecutive_bailouts_ = 0;
  fused_star_consecutive_bailouts_ = 0;
  in_fused_map_drain_ = false;
  if (!fused_map_rows_) {
    fused_map_rows_ = std::make_shared<std::atomic<size_t>>(0);
  }
  if (!fused_map_plan_) {
    fused_map_plan_ = std::make_shared<FusedMapPlan>();
  }
  if (!guarded_reduce_cache_) {
    guarded_reduce_cache_ = std::make_shared<GuardedReduceCache>();
  }
  group_agg_jit_.reset();
  group_agg_jit_specs_.clear();
  group_agg_jit_attempted_ = false;
  group_agg_jit_lookup_done_ = false;
  if (!group_agg_jit_rows_) {
    group_agg_jit_rows_ = std::make_shared<std::atomic<size_t>>(0);
  }
  for (auto& slot : reduce_slots_) slot = ReduceKernelSlot{};
  reduce_stage_pending_ = false;
  fused_filter_.reset();
  reduce_window_hints_.fill(K5bWindowHint{});
  if (!reduce_stage_rows_) {
    reduce_stage_rows_ = std::make_shared<std::atomic<size_t>>(0);
  }
  group_join_checked_ = false;
  group_join_active_ = false;
  group_join_fast_rows_ = 0;
  group_join_groups_emitted_ = 0;
  dict_groupby_rows_ = 0;
  used_codec_agg_summary_ = false;
  compact_merge_width_ = 0;
  compact_write_plan_ = CompactWritePlan::kThreadLocal;
  compact_partition_count_ = 0;
  folded_rows_ = represented_rows_ = representative_rows_ = 0;
  affine_sum_batches_ = 0;
  cond_agg_batches_ = 0;
  affine_guard_cache_.reset();
  pred_stage_selected_.clear();
  partition_.PublishResident();
  return Status::kSuccess;
}

Status OocGroupAggSink::Init(PipelineContext* ctx, size_t worker_count) {
  workers_.clear();
  combined_worker_leaves_.clear();
  combined_ = false;
  used_codec_agg_summary_ = false;
  partition_.Detach();
  worker_count_ = std::max<size_t>(1, worker_count);
  // Register consumer_guard_ BEFORE reading OperatorBudgetBytes() so the
  // per-operator budget reflects this consumer in ActiveConsumerCount.
  consumer_guard_.emplace(&ctx->grant);
  group_agg_jit_rows_ = std::make_shared<std::atomic<size_t>>(0);
  reduce_stage_rows_ = std::make_shared<std::atomic<size_t>>(0);
  fused_map_rows_ = std::make_shared<std::atomic<size_t>>(0);
  fused_map_plan_ = std::make_shared<FusedMapPlan>();
  guarded_reduce_cache_ = std::make_shared<GuardedReduceCache>();
  RETURN_IF_FAIL(InitSingleWorker(ctx, ctx->OperatorBudgetBytes(),
                                  /*register_consumer_guard=*/false));
  partition_budget_.SetLimit(budget_bytes_);
  shared_root_fanout_bits_ = 0;
  if (worker_count_ > 1) {
    if (!all_combinable_) {
      worker_count_ = 1;
      return Status::kSuccess;
    }
    // Share one top-level radix fan-out across workers so spilled leaves from
    // every worker map to the same key buckets without double-spilling (MA-7).
    size_t unused_wbuf = 0;
    shared_root_fanout_bits_ =
        RecursivePartitioner::ComputeFanoutBits(budget_bytes_, &unused_wbuf);
    // Lazy worker initialization (`OOC-10`): keep per-worker slots null until
    // a worker actually receives a non-empty chunk, so idle workers allocate
    // 0 bytes of hash tables or grant cache.
    per_worker_budget_ =
        PipelineContext::WorkerBudgetBytes(budget_bytes_, worker_count_);
    workers_.resize(worker_count_);
    if (grant_cache_.has_value()) {
      grant_cache_->FlushUnusedCache();
    }
  }
  return Status::kSuccess;
}

Status OocGroupAggSink::EnsureWorkerInitialized(PipelineContext* ctx,
                                                size_t worker_id) {
  if (worker_id >= workers_.size()) {
    return StatusError(SC::kInvalidArgument,
                       "group agg worker_id out of range");
  }
  if (workers_[worker_id] != nullptr) {
    return Status::kSuccess;
  }
  auto child = std::make_unique<OocGroupAggSink>(
      input_schema_, group_keys_, aggregates_, output_schema_, label_);
  child->compact_layout_ = compact_layout_;
  child->child_stages_ = child_stages_;
  child->group_agg_jit_rows_ = group_agg_jit_rows_;
  child->reduce_stage_rows_ = reduce_stage_rows_;
  child->fused_map_rows_ = fused_map_rows_;
  child->fused_map_plan_ = fused_map_plan_;
  child->guarded_reduce_cache_ = guarded_reduce_cache_;
  child->row_operand_ = row_operand_;
  child->weight_operand_ = weight_operand_;
  child->surrogate_join_ctx_ = surrogate_join_ctx_;
  child->surrogate_probe_src_ = surrogate_probe_src_;
  child->surrogate_worker_id_ = worker_id;
  child->group_join_ctx_ = group_join_ctx_;
  child->group_join_probe_src_ = group_join_probe_src_;
  child->group_join_build_cols_ = group_join_build_cols_;
  child->group_join_is_inner_ = group_join_is_inner_;
  child->group_join_allow_null_pad_ = group_join_allow_null_pad_;
  child->group_join_worker_id_ = worker_id;
  child->group_join_is_worker_ = true;
  child->partition_.Attach(partition_budget_);
  child->worker_count_ = worker_count_;
  child->shared_root_fanout_bits_ = shared_root_fanout_bits_;
  RETURN_IF_FAIL(child->InitSingleWorker(ctx, per_worker_budget_,
                                         /*register_consumer_guard=*/false));
  // Share R4b row counters with the parent's BatchExpression bindings.
  for (size_t ki = 0; ki < std::min(group_key_programs_.size(),
                                    child->group_key_programs_.size());
       ++ki) {
    if (group_key_programs_[ki] && child->group_key_programs_[ki]) {
      child->group_key_programs_[ki] =
          group_key_programs_[ki]->CloneForWorker();
    }
  }
  for (size_t ai = 0; ai < std::min(agg_child_programs_.size(),
                                    child->agg_child_programs_.size());
       ++ai) {
    if (agg_child_programs_[ai] && child->agg_child_programs_[ai]) {
      child->agg_child_programs_[ai] =
          agg_child_programs_[ai]->CloneForWorker();
    }
  }
  workers_[worker_id] = std::move(child);
  return Status::kSuccess;
}

Status OocGroupAggSink::EnsurePartitioner(PipelineContext* ctx) {
  if (partitioner_ != nullptr) {
    return Status::kSuccess;
  }
  if (ctx == nullptr) {
    return StatusError(SC::kInvalidArgument,
                       "group agg spill requires pipeline context");
  }
  RecursivePartitioner::Options opts;
  opts.spill_store = &ctx->spill_store;
  opts.memory_budget_bytes = budget_bytes_;
  opts.grant = &ctx->grant;
  opts.fixed_root_fanout_bits = shared_root_fanout_bits_;
  if (CanUseTileSpill(budget_bytes_)) {
    partitioner_ = std::make_unique<RecursivePartitioner>(
        opts, MakePackedTilePartitionHash(group_keys_.size()));
  } else {
    partitioner_ = std::make_unique<RecursivePartitioner>(
        opts, MakePackedPartitionHash(group_keys_.size()));
  }
  partition_.PublishSpill();
  return Status::kSuccess;
}

Status OocGroupAggSink::OnSpillRequested(PipelineContext* ctx) {
  if (!workers_.empty()) {
    for (const auto& worker : workers_) {
      if (worker != nullptr) {
        RETURN_IF_FAIL(worker->OnSpillRequested(ctx));
      }
    }
    if (grant_cache_.has_value()) {
      grant_cache_->FlushUnusedCache();
    }
    return Status::kSuccess;
  }
  if (all_combinable_) {
    if (child_batch_) child_batch_->Release();
    if (group_join_active_) {
      RETURN_IF_FAIL(DemoteGroupJoinToAggTable());
    }
    if (!group_keys_.empty() && HasPendingGroups()) {
      RETURN_IF_FAIL(EnsurePartitioner(ctx));
      RETURN_IF_FAIL(FlushPartialTableToPartitioner());
    }
  } else {
    std::lock_guard<std::mutex> lock(non_combinable_mu_);
    if (!partition_.Partitioned() && !raw_rows_.empty()) {
      RETURN_IF_FAIL(TransitionNonCombinableToSpill(ctx));
    }
    if (grant_cache_.has_value()) {
      grant_cache_->FlushUnusedCache();
    }
    return Status::kSuccess;
  }
  if (grant_cache_.has_value()) {
    grant_cache_->FlushUnusedCache();
  }
  return Status::kSuccess;
}

Status OocGroupAggSink::OnSpillRequested(PipelineContext* ctx,
                                         size_t worker_id) {
  if (!workers_.empty()) {
    if (worker_id < workers_.size() && workers_[worker_id] != nullptr) {
      return workers_[worker_id]->OnSpillRequested(ctx);
    }
    return Status::kSuccess;
  }
  return OnSpillRequested(ctx);
}

Status OocGroupAggSink::Combine(PipelineContext* ctx) {
  if (combined_) return Status::kSuccess;
  combined_ = true;
  if (child_batch_) child_batch_->Release();
  bool any_spilled = false;
  bool any_worker_grew = false;
  size_t total_worker_mem = 0;
  std::vector<size_t> spilled_workers;
  for (size_t wi = 0; wi < workers_.size(); ++wi) {
    if (workers_[wi] == nullptr) {
      continue;
    }
    if (workers_[wi]->budget_bytes_ > per_worker_budget_) {
      any_worker_grew = true;
    }
    total_worker_mem =
        SaturatingAddBytes(total_worker_mem, workers_[wi]->mem_bytes_);
    if (workers_[wi]->child_batch_) workers_[wi]->child_batch_->Release();
    key_jit_batches_ += workers_[wi]->key_jit_batches_;
    child_jit_batches_ += workers_[wi]->child_jit_batches_;
    group_agg_jit_batches_ += workers_[wi]->group_agg_jit_batches_;
    fused_child_batches_ += workers_[wi]->fused_child_batches_;
    fused_filter_batches_ += workers_[wi]->fused_filter_batches_;
    fused_map_group_agg_batches_ += workers_[wi]->fused_map_group_agg_batches_;
    fused_star_group_agg_batches_ +=
        workers_[wi]->fused_star_group_agg_batches_;
    shared_key_reads_ += workers_[wi]->shared_key_reads_;
    lamb_agg_batches_ += workers_[wi]->lamb_agg_batches_;
    lamb_agg_jit_attempts_ += workers_[wi]->lamb_agg_jit_attempts_;
    affine_sum_batches_ += workers_[wi]->affine_sum_batches_;
    cond_agg_batches_ += workers_[wi]->cond_agg_batches_;
    surrogate_fast_rows_ += workers_[wi]->surrogate_fast_rows_;
    surrogate_groups_created_ += workers_[wi]->surrogate_groups_created_;
    dict_groupby_rows_ += workers_[wi]->dict_groupby_rows_;
    group_join_fast_rows_ += workers_[wi]->group_join_fast_rows_;
    workers_[wi]->ReleaseSurrogateState();
    if (workers_[wi]->partition_.Partitioned()) {
      any_spilled = true;
      spilled_workers.push_back(wi);
    }
  }
  // Publish once after all local counters are stable. A compact execution
  // profile does not retain the sink for per-operator EXPLAIN.
  if (group_agg_jit_batches_)
    ctx->lamb_group_jit_batches.fetch_add(group_agg_jit_batches_,
                                          std::memory_order_relaxed);
  if (fused_filter_batches_)
    ctx->fused_filter_reduce_batches.fetch_add(fused_filter_batches_,
                                               std::memory_order_relaxed);
  if (fused_map_group_agg_batches_)
    ctx->fused_map_group_agg_batches.fetch_add(fused_map_group_agg_batches_,
                                               std::memory_order_relaxed);
  if (fused_star_group_agg_batches_)
    ctx->fused_star_group_agg_batches.fetch_add(fused_star_group_agg_batches_,
                                                std::memory_order_relaxed);
  if (lamb_agg_batches_) {
    ctx->lamb_agg_fused_batches.fetch_add(fused_child_batches_,
                                          std::memory_order_relaxed);
    ctx->lamb_agg_batches.fetch_add(lamb_agg_batches_,
                                    std::memory_order_relaxed);
    ctx->lamb_agg_jit_attempts.fetch_add(lamb_agg_jit_attempts_,
                                         std::memory_order_relaxed);
  }
  if (!any_spilled) {
    if (!workers_.empty() &&
        (any_worker_grew ||
         (budget_bytes_ > 0 && total_worker_mem > budget_bytes_)) &&
        CanAutoGrowOperatorBudget(ctx, budget_bytes_)) {
      const size_t grant_op = ctx->grant.OperatorBudgetBytes();
      if (grant_op > budget_bytes_) {
        budget_bytes_ = grant_op;
        partition_budget_.SetLimit(budget_bytes_);
        per_worker_budget_ =
            PipelineContext::WorkerBudgetBytes(budget_bytes_, worker_count_);
      }
    }
    return Status::kSuccess;
  }
  // Parallel flush + finalize of per-worker partitioners (`PIPE-03`).
  combined_worker_leaves_.resize(workers_.size());
  std::vector<size_t> active_workers;
  active_workers.reserve(workers_.size());
  for (size_t wi = 0; wi < workers_.size(); ++wi) {
    if (workers_[wi] != nullptr && (workers_[wi]->partition_.Partitioned() ||
                                    workers_[wi]->HasPendingGroups())) {
      active_workers.push_back(wi);
    }
  }
  if (active_workers.size() <= 1) {
    return Status::kSuccess;
  }
  return RunParallelScoped(
      ctx, active_workers.size(), [&](size_t idx) -> Status {
        const size_t wi = active_workers[idx];
        OocGroupAggSink* w = workers_[wi].get();
        if (!w->partition_.Partitioned()) {
          return Status::kSuccess;
        }
        Status st = w->FlushPartialTableToPartitioner();
        if (st.ok() && w->partitioner_ != nullptr) {
          PartitionLeafSet leaves;
          st = w->partitioner_->Finalize(&leaves);
          if (st.ok()) {
            w->partitioner_.reset();
            combined_worker_leaves_[wi].emplace(std::move(leaves));
          }
        }
        if (w->grant_cache_.has_value()) {
          w->grant_cache_->ReleaseAll();
        }
        return st;
      });
}

Status OocGroupAggSink::ExtractCanonicalGroupKeys(
    const Row& input_row, Row* canonical_out, Row* display_out,
    bool* has_display_diff_out) const {
  return ExtractCanonicalKeysImpl(input_row, input_schema_, group_keys_,
                                  group_key_slots_, canonical_out, display_out,
                                  has_display_diff_out);
}

Status OocGroupAggSink::DemoteCompactToAggTable() {
  if (!compact_active_) {
    return Status::kSuccess;
  }
  // Surrogate slots map into CompactState group IDs; drop them before
  // switching to agg_table_ (whose IDs and int64 index are separate).
  ReleaseSurrogateState();
  if (compact_ == nullptr || compact_->Empty()) {
    if (compact_ != nullptr && compact_->dense_active) {
      const size_t dense_bytes =
          compact_->dense_gids.size() * CompactState::kDenseSlotBytes;
      const size_t rel = std::min(mem_bytes_, dense_bytes);
      ReleaseMemBytes(rel);
      if (grant_cache_.has_value()) {
        grant_cache_->Release(std::min(rel, grant_cache_->HeldBytes()));
      }
      compact_->ResetDense();
    }
    if (dict2_charged_bytes_ > 0) {
      ReleaseMemBytes(dict2_charged_bytes_);
      if (grant_cache_.has_value()) {
        grant_cache_->Release(dict2_charged_bytes_);
      }
      dict2_charged_bytes_ = 0;
    }
    compact_active_ = false;
    compact_.reset();
    return Status::kSuccess;
  }
  agg_table_ =
      std::make_unique<PipelineGroupTable>(&input_schema_, &aggregates_);
  ResetInt64KeyIndex();
  const size_t ng = compact_->ng;
  const size_t na = compact_->na;
  const bool restore_int64_index =
      all_combinable_ && ng == 1 && group_key_slots_[0].has_value() &&
      !compact_->has_varchar_key && IsIntLikeType(compact_->key_types[0]);
  int64_key_index_active_ = restore_int64_index;
  if (restore_int64_index) {
    int64_key_type_ = compact_->key_types[0];
    int64_key_is_unsigned_ = false;
    int64_group_index_.Reserve(compact_->Size());
  }
  size_t new_mem = 0;
  std::vector<Value> key_vals(ng);
  for (size_t g = 0; g < compact_->Size(); ++g) {
    if ((g & 4095U) == 0) {
      RETURN_IF_FAIL(CheckOocCancel(nullptr));
    }
    for (size_t k = 0; k < ng; ++k) {
      key_vals[k] = compact_->KeyValueAt(g, k);
    }
    ASSIGN_OR_RETURN(size_t, gid, agg_table_->FindOrCreate(key_vals));
    if (restore_int64_index) {
      if ((compact_->key_nulls[g] & 1U) != 0U) {
        int64_null_group_id_ = gid;
      } else {
        int64_group_index_.Insert(compact_->keys[g],
                                  static_cast<uint32_t>(gid));
      }
    }
    for (size_t a = 0; a < na; ++a) {
      if (aggregates_[a] == nullptr) {
        continue;
      }
      ASSIGN_OR_RETURN(AggAcc*, dst, agg_table_->StateFor(gid, a));
      RETURN_IF_FAIL(compact_->CopyFieldToAggAcc(compact_->GroupPtr(g), a,
                                                 aggregates_[a], dst));
    }
    new_mem += EstimateAggGroupCost(
        EstimateRowMemoryBytes(agg_table_->Key(gid)), aggregates_, 80);
  }
  int64_index_bytes_ = int64_group_index_.TableMemoryBytes();
  new_mem = SaturatingAddBytes(new_mem, int64_index_bytes_);
  if (new_mem > mem_bytes_) {
    const size_t delta = new_mem - mem_bytes_;
    ChargeMemBytes(delta);
    if (grant_cache_.has_value()) {
      (void)grant_cache_->Reserve(delta);
    }
  } else if (mem_bytes_ > new_mem) {
    const size_t delta = mem_bytes_ - new_mem;
    ReleaseMemBytes(delta);
    if (grant_cache_.has_value()) {
      grant_cache_->Release(delta);
    }
  }
  if (!partition_.Partitioned()) {
    ObserveOocPeakMemory(mem_bytes_, &last_reported_peak_bytes_);
  }
  compact_.reset();
  dict2_charged_bytes_ = 0;
  charged_sum_slots_ = 0;
  compact_active_ = false;
  return Status::kSuccess;
}

Status OocGroupAggSink::FlushCompactInto(RecursivePartitioner* target) {
  auto release_mem = [&]() {
    // Release surrogate slot accounting before ResetAllMemBytes/ReleaseAll so
    // surrogate_slot_bytes_ is never double-released and stale gids are gone.
    ReleaseSurrogateState();
    ResetAllMemBytes();
    ReleaseCompactMissBuf();
    if (grant_cache_.has_value()) {
      grant_cache_->ReleaseAll();
    }
  };
  if (compact_ == nullptr || compact_->Empty()) {
    if (compact_ != nullptr) {
      compact_->Reset();
    }
    release_mem();
    return Status::kSuccess;
  }
  if (target->IsTileMode() ||
      (!target->IsRowMode() && CanUseTileSpill(budget_bytes_))) {
    CompactState::PartialTileBatch batch(*compact_, aggregates_);
    for (size_t g = 0; g < compact_->Size(); ++g) {
      if ((g & 4095U) == 0) {
        RETURN_IF_FAIL(CheckOocCancel(nullptr));
      }
      RETURN_IF_FAIL(batch.AppendGroupPartial(g));
      if (batch.count >= kDefaultVectorSize) {
        RETURN_IF_FAIL(batch.Flush(target));
      }
    }
    RETURN_IF_FAIL(batch.Flush(target));
  } else {
    std::string blob;
    for (size_t g = 0; g < compact_->Size(); ++g) {
      if ((g & 4095U) == 0) {
        RETURN_IF_FAIL(CheckOocCancel(nullptr));
      }
      ASSIGN_OR_RETURN(Row, packed,
                       compact_->PackGroupPartial(g, aggregates_, &blob));
      RETURN_IF_FAIL(target->AddRow(std::move(packed)));
    }
  }
  compact_->Reset();
  release_mem();
  return Status::kSuccess;
}

Status OocGroupAggSink::FlushPartialTableInto(RecursivePartitioner* target) {
  if (compact_active_ && compact_ != nullptr) {
    RETURN_IF_FAIL(FlushCompactInto(target));
  }
  if (agg_table_ == nullptr || agg_table_->empty()) {
    flushed_groups_ = 0;
    ResetAllMemBytes();
    return Status::kSuccess;
  }
  std::string blob;
  if (target->IsTileMode()) {
    const size_t gcnt = group_keys_.size();
    const size_t total = agg_table_->size();
    const auto hash_fn = MakePackedPartitionHash(gcnt);
    TileArena tile_arena = MakePipelineWireArena();
    std::vector<Row> batch_rows;
    std::vector<uint64_t> batch_hashes;
    auto flush_rows = [&]() -> Status {
      if (batch_rows.empty()) return Status::kSuccess;
      const size_t width = batch_rows[0].Count();
      std::vector<Column> cols;
      cols.reserve(width);
      for (size_t c = 0; c < width; ++c) {
        VT vt = c >= gcnt ? VT::kVarChar : VT::kNull;
        if (vt == VT::kNull) {
          for (const Row& r : batch_rows) {
            if (c < r.Count() && r[c].type != VT::kNull) {
              vt = r[c].type;
              break;
            }
          }
        }
        cols.emplace_back("c" + std::to_string(c), vt);
      }
      tile_arena.Reset();
      TileBuilder builder;
      builder.Reset(tile_arena, Schema("p", std::move(cols)),
                    static_cast<uint32_t>(batch_rows.size()), false, true);
      ScopeExit abort_b([&]() noexcept { builder.Abort(); });
      for (const Row& r : batch_rows) {
        RETURN_IF_FAIL(builder.AppendRow(r));
      }
      TileView tv;
      RETURN_IF_FAIL(builder.Finish(&tv));
      abort_b.Release();
      RETURN_IF_FAIL(target->AddTile(tv, batch_hashes));
      batch_rows.clear();
      batch_hashes.clear();
      return Status::kSuccess;
    };
    for (size_t g = flushed_groups_; g < total; ++g) {
      if (((g - flushed_groups_) & 4095U) == 0) {
        RETURN_IF_FAIL(CheckOocCancel(nullptr));
      }
      ASSIGN_OR_RETURN(
          Row, packed,
          PackAggTableGroup(agg_table_.get(), g, aggregates_, &blob));
      batch_hashes.push_back(hash_fn(packed));
      batch_rows.push_back(std::move(packed));
      flushed_groups_ = g + 1;
      if (batch_rows.size() >= kDefaultVectorSize) {
        RETURN_IF_FAIL(flush_rows());
      }
    }
    RETURN_IF_FAIL(flush_rows());
  } else {
    for (size_t g = flushed_groups_; g < agg_table_->size(); ++g) {
      if (((g - flushed_groups_) & 4095U) == 0) {
        RETURN_IF_FAIL(CheckOocCancel(nullptr));
      }
      ASSIGN_OR_RETURN(
          Row, packed,
          PackAggTableGroup(agg_table_.get(), g, aggregates_, &blob));
      RETURN_IF_FAIL(target->AddRow(std::move(packed)));
      flushed_groups_ = g + 1;
    }
  }
  agg_table_ =
      std::make_unique<PipelineGroupTable>(&input_schema_, &aggregates_);
  ResetInt64KeyIndex();
  int64_key_index_active_ = all_combinable_ && group_keys_.size() == 1 &&
                            group_key_slots_[0].has_value();
  flushed_groups_ = 0;
  ResetAllMemBytes();
  ReleaseCompactMissBuf();
  if (grant_cache_.has_value()) {
    grant_cache_->ReleaseAll();
  }
  return Status::kSuccess;
}

Status OocGroupAggSink::FlushPartialTableToPartitioner() {
  ReleaseSurrogateState();
  return FlushPartialTableInto(partitioner_.get());
}

Status OocGroupAggSink::TransitionNonCombinableToSpill(PipelineContext* ctx) {
  if (partition_.Partitioned()) {
    return Status::kSuccess;
  }
  RecursivePartitioner::Options opts;
  opts.spill_store = &ctx->spill_store;
  opts.memory_budget_bytes = budget_bytes_;
  opts.grant = &ctx->grant;
  const bool grant_allows_tile =
      ctx == nullptr || ctx->grant.Unlimited() ||
      ctx->grant.GrantedBytes() >= (size_t{64} << 10);
  const bool can_tile_spill =
      CanUseTileSpill(budget_bytes_) && grant_allows_tile &&
      (budget_bytes_ == 0 || budget_bytes_ >= (size_t{64} << 10)) &&
      input_schema_.ColumnCount() > 0 && !group_keys_.empty() &&
      group_key_slots_.size() == group_keys_.size() &&
      std::ranges::all_of(group_key_slots_,
                          [&](const std::optional<slot_t>& s) {
                            return s.has_value() &&
                                   *s < input_schema_.ColumnCount();
                          }) &&
      std::ranges::all_of(raw_rows_, [&](const Row& r) {
        return r.Count() == input_schema_.ColumnCount();
      });
  std::unique_ptr<RecursivePartitioner> candidate;
  if (can_tile_spill) {
    opts.force_spill = true;
    candidate = std::make_unique<RecursivePartitioner>(
        opts, [this](const TileView& tile, uint64_t* out_hashes) {
          const uint32_t n = tile.Size();
          const size_t ncols = tile.ColumnCount();
          for (const std::optional<slot_t>& s : group_key_slots_) {
            if (*s >= ncols) {
              if (partition_key_status_.ok()) {
                partition_key_status_ =
                    StatusError(StatusCode::kInvalidArgument,
                                "group key column slot out of range");
              }
              std::fill_n(out_hashes, n, uint64_t{0});
              return;
            }
          }
          for (uint32_t r = 0; r < n; ++r) {
            uint64_t ret = 0x9e3779b97f4a7c15ULL;
            for (const std::optional<slot_t>& s : group_key_slots_) {
              const Value cv = CanonicalGroupAggValue(tile.ValueAt(*s, r));
              ret = (std::rotl(ret, 7) ^ std::hash<Value>()(cv)) *
                    0x100000001b3ULL;
            }
            out_hashes[r] = ret;
          }
        });
    if (!raw_rows_.empty()) {
      TileArena pack_arena = MakePipelineWireArena();
      TileView tile;
      for (size_t off = 0; off < raw_rows_.size(); off += kDefaultVectorSize) {
        RETURN_IF_FAIL(CheckOocCancel(ctx));
        pack_arena.Reset();
        tile.Reset();
        const size_t take =
            std::min<size_t>(kDefaultVectorSize, raw_rows_.size() - off);
        RETURN_IF_FAIL(PackRowSpanToTile(
            input_schema_, std::span<const Row>(raw_rows_.data() + off, take),
            pack_arena, &tile));
        RETURN_IF_FAIL(candidate->AddTile(tile));
        RETURN_IF_FAIL(partition_key_status_);
      }
      tile.Reset();
      pack_arena.ReleaseAll();
    }
  } else {
    candidate = std::make_unique<RecursivePartitioner>(
        opts, [this](const Row& raw) -> uint64_t {
          Row key;
          Status st = ExtractCanonicalGroupKeys(raw, &key);
          if (st != Status::kSuccess) {
            // The hash functor cannot return Status. Remember the first failure
            // so Finalize surfaces it instead of producing a wrong grouping.
            if (partition_key_status_.ok()) {
              partition_key_status_ = st;
            }
            return 0;
          }
          return HashGroupKeyRow(key);
        });
    size_t spill_iter = 0;
    for (const Row& r : raw_rows_) {
      if ((spill_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(CheckOocCancel(ctx));
      }
      // The partitioner's hash functor cannot return Status; it records an
      // ExtractCanonicalGroupKeys failure in partition_key_status_ and routes
      // the row to bucket 0. Stop immediately so subsequent rows are not
      // needlessly spilled into the wrong bucket and the error surfaces here.
      RETURN_IF_FAIL(partition_key_status_);
      RETURN_IF_FAIL(candidate->AddRow(r));
    }
  }
  RETURN_IF_FAIL(partition_key_status_);
  partitioner_ = std::move(candidate);
  // T3462: shrink_to_fit can throw bad_alloc across the Status boundary;
  // swap-with-empty frees the capacity without allocating (T2060 idiom).
  std::vector<Row>().swap(raw_rows_);
  ResetAllMemBytes();
  if (grant_cache_.has_value()) {
    grant_cache_->ReleaseAll();
  }
  partition_.PublishSpill();
  return Status::kSuccess;
}

Status OocGroupAggSink::TryRunUngroupedReduceStage(
    PipelineContext* ctx, const TileView& input, bool* handled,
    size_t* matched_out, const Child* filter,
    const LambScalar::Input* filter_inputs, const TileView* filter_tile) {
  *handled = false;
  *matched_out = 0;
  reduce_stage_pending_ = false;
  // InitSingleWorker folds TINYLAMB_DISABLE_STAGE_JIT into batch_threshold_.
  if (!compact_active_ || compact_ == nullptr || compact_->ng != 0 ||
      !JitInt64Kernels::Available() || batch_threshold_ == SIZE_MAX) {
    return Status::kSuccess;
  }
  const size_t n = input.Size();
  if (n == 0 || n > static_cast<size_t>(INT64_MAX)) {
    return Status::kSuccess;
  }
  const auto& updates = compact_->layout.updates;
  const size_t width = updates.size();
  if (width == 0 || width > kMaxReduceStageAggs) {
    return Status::kSuccess;
  }
  const AggStateLayout& sl = compact_->state_layout;
  if (sl.fields.size() != width || sl.record_bytes > 1024U ||
      !TileHasLayout(input, input_schema_)) {
    return Status::kSuccess;
  }
  if (child_stages_ && child_stages_->has_numeric) {
    return Status::kSuccess;
  }
  for (const auto& f : sl.fields) {
    if (f.has_scale || f.static_kind == CompactState::kKindUInt64) {
      return Status::kSuccess;
    }
  }
  for (size_t a = 0; a < aggregates_.size(); ++a) {
    if (aggregates_[a] == nullptr) continue;
    const PartialAggMode pmode = aggregates_[a]->GetPartialMode();
    if (pmode == PartialAggMode::kNone) continue;
    const size_t st_idx =
        a < compact_->layout.states.size() ? compact_->layout.states[a] : width;
    if (pmode != PartialAggMode::kPartial || st_idx >= width ||
        !sl.fields[st_idx].has_count) {
      return Status::kSuccess;
    }
  }
  for (size_t s = 0; s < width; ++s) {
    const size_t u = updates[s];
    if (aggregates_[u] == nullptr ||
        aggregates_[u]->GetType() == AT::kAnyValue ||
        agg_direct_slots_[u].volatile_child || sl.fields[s].has_tag ||
        (child_stages_ && child_stages_->keys[u] != SIZE_MAX) ||
        (!agg_direct_slots_[u].is_count_star &&
         !agg_direct_slots_[u].child_slot.has_value() &&
         ChildStage(u) == nullptr)) {
      return Status::kSuccess;
    }
  }
  std::vector<const LambScalar*> expr_progs;
  std::vector<std::vector<LambScalar::Input>> expr_view_storage;
  std::vector<const LambScalar::Input*> expr_inputs;
  std::vector<const int64_t*> expr_literals;
  const bool use_dag = child_stages_ && child_stages_->dag.has_value();
  if (use_dag) {
    const Child& dag = *child_stages_->dag;
    if (!dag.stage.program.Valid() || dag.stage.program.NeedsArena()) {
      return Status::kSuccess;
    }
    expr_view_storage.resize(1);
    if (!BindStageInputs(input, dag.stage, expr_view_storage[0], nullptr)) {
      return Status::kSuccess;
    }
    expr_progs.push_back(&dag.stage.program);
    expr_inputs.push_back(expr_view_storage[0].data());
    expr_literals.push_back(dag.literals.data());
  } else if (child_stages_ && !child_stages_->unique.empty()) {
    const size_t nu = child_stages_->unique.size();
    expr_progs.reserve(nu);
    expr_view_storage.resize(nu);
    expr_inputs.reserve(nu);
    expr_literals.reserve(nu);
    for (size_t c = 0; c < nu; ++c) {
      const Child& ch = child_stages_->unique[c];
      if (!ch.stage.program.Valid() || ch.stage.program.NeedsArena() ||
          (!ch.stage.program.outputs.empty() && nu != 1U) ||
          !BindStageInputs(input, ch.stage, expr_view_storage[c], nullptr)) {
        return Status::kSuccess;
      }
      expr_progs.push_back(&ch.stage.program);
      expr_inputs.push_back(expr_view_storage[c].data());
      expr_literals.push_back(ch.literals.data());
    }
  }
  std::array<StageAggBinding, kMaxReduceStageAggs> bindings{};
  std::array<const int64_t*, kMaxReduceStageAggs> direct_vals{};
  std::array<const uint64_t*, kMaxReduceStageAggs> direct_nulls{};
  std::array<ValueType, kMaxReduceStageAggs> expected_types{};
  bool any_sum_double = false;
  using enum JitStageAggKind;
  for (size_t s = 0; s < width; ++s) {
    const size_t u = updates[s];
    const AggFieldLayout& f = sl.fields[s];
    JitGroupAggSpec spec{};
    spec.kind = f.kind;
    spec.meta_kind_byte = f.static_kind;
    spec.needs_count = f.has_count;
    spec.lazy_exact_f64 = f.has_exact_bit;
    spec.polymorphic = false;
    any_sum_double |= (f.kind == kSumDouble);
    if (agg_direct_slots_[u].is_count_star) {
      spec.kind = kCountStar;
      spec.needs_count = true;
      bindings[s] = {.spec = spec,
                     .expr_index = StageAggBinding::kDirectInput,
                     .root_index = 0};
      expected_types[s] = VT::kInt64;
      continue;
    }
    if (agg_direct_slots_[u].child_slot.has_value()) {
      const slot_t cslot = *agg_direct_slots_[u].child_slot;
      const TileColumnView& col = input.Col(cslot);
      if (col.is_heterogeneous || col.logical_type == VT::kNull ||
          col.phys_type.kind == PhysTypeKind::kNull || col.IsAllNull()) {
        return Status::kSuccess;
      }
      const bool has_nulls = col.HasNulls();
      if (f.kind == kCountExpr) {
        if (col.encoding == TileEncoding::kRle ||
            col.encoding == TileEncoding::kConst ||
            col.encoding == TileEncoding::kRowRef) {
          return Status::kSuccess;
        }
        spec.nullable = has_nulls;
        direct_vals[s] = nullptr;
        direct_nulls[s] = has_nulls ? col.null_bm : nullptr;
        expected_types[s] = VT::kInt64;
      } else if (f.kind == kSumInt64 || f.kind == kMinInt64 ||
                 f.kind == kMaxInt64) {
        if (col.encoding != TileEncoding::kFlat || col.IsUnsigned() ||
            col.phys_type.kind != PhysTypeKind::kI64 ||
            col.As<int64_t>() == nullptr ||
            (compact_->agg_expected_types[u] != VT::kNull &&
             compact_->agg_expected_types[u] != col.logical_type)) {
          return Status::kSuccess;
        }
        const bool kind_ok = (f.static_kind == CompactState::kKindInt64 &&
                              col.logical_type == VT::kInt64) ||
                             (f.static_kind == CompactState::kKindDate &&
                              col.logical_type == VT::kDate) ||
                             (f.static_kind == CompactState::kKindTime &&
                              col.logical_type == VT::kTime);
        if (!kind_ok) return Status::kSuccess;
        spec.nullable = has_nulls;
        direct_vals[s] = col.As<int64_t>();
        direct_nulls[s] = has_nulls ? col.null_bm : nullptr;
        expected_types[s] = col.logical_type;
      } else if (f.kind == kSumDouble || f.kind == kMinDouble ||
                 f.kind == kMaxDouble) {
        if (col.encoding != TileEncoding::kFlat ||
            col.logical_type != VT::kDouble ||
            col.phys_type.kind != PhysTypeKind::kF64 || col.data == nullptr ||
            (compact_->agg_expected_types[u] != VT::kNull &&
             compact_->agg_expected_types[u] != VT::kDouble)) {
          return Status::kSuccess;
        }
        spec.nullable = has_nulls;
        direct_vals[s] = static_cast<const int64_t*>(col.data);
        direct_nulls[s] = has_nulls ? col.null_bm : nullptr;
        expected_types[s] = VT::kDouble;
      } else {
        return Status::kSuccess;
      }
      bindings[s] = {.spec = spec,
                     .expr_index = StageAggBinding::kDirectInput,
                     .root_index = 0};
      continue;
    }
    const size_t out_idx = child_stages_->outputs[u];
    const uint32_t eidx = use_dag ? 0U : static_cast<uint32_t>(out_idx);
    const uint32_t ridx = use_dag ? static_cast<uint32_t>(out_idx) : 0U;
    if (eidx >= expr_progs.size()) return Status::kSuccess;
    const LambScalar& ep = *expr_progs[eidx];
    const size_t nroots = ep.outputs.empty() ? 1U : ep.outputs.size();
    if (ridx >= nroots || ep.code.empty()) return Status::kSuccess;
    const uint32_t rid = ep.outputs.empty()
                             ? static_cast<uint32_t>(ep.code.size() - 1U)
                             : ep.outputs[ridx];
    const ValueType vt = ep.code[rid].type;
    if (f.kind == kSumInt64 &&
        (vt != VT::kInt64 || f.static_kind != CompactState::kKindInt64)) {
      return Status::kSuccess;
    }
    if ((f.kind == kMinInt64 || f.kind == kMaxInt64) &&
        ((vt != VT::kInt64 && vt != VT::kDate && vt != VT::kTime) ||
         f.static_kind != CompactState::IntExtremeKind(vt))) {
      return Status::kSuccess;
    }
    if ((f.kind == kSumDouble || f.kind == kMinDouble ||
         f.kind == kMaxDouble) &&
        vt != VT::kDouble) {
      return Status::kSuccess;
    }
    if (f.kind != kCountExpr && compact_->agg_expected_types[u] != VT::kNull &&
        compact_->agg_expected_types[u] != vt) {
      return Status::kSuccess;
    }
    spec.nullable = true;
    expected_types[s] = (f.kind == kCountExpr) ? VT::kInt64 : vt;
    bindings[s] = {.spec = spec, .expr_index = eidx, .root_index = ridx};
  }
  const bool was_empty = compact_->Empty();
  if (!was_empty) {
    // RunReduceStage bails out on a prior MIN/MAX(DOUBLE) NaN bit; check
    // before CompileReduceStage so we never compile an unexecuted kernel.
    const uint8_t* prev = compact_->GroupPtr(0);
    for (size_t s = 0; s < width; ++s) {
      const AggFieldLayout& f = sl.fields[s];
      if (f.has_nan_bit &&
          AggStateLayout::TestBit(prev, sl.nan_offset, f.nan_bit)) {
        return Status::kSuccess;
      }
    }
  }
  const size_t gc = was_empty
                        ? (compact_->GroupCostBytes() +
                           SumStorage(aggregates_, compact_->agg_expected_types,
                                      compact_->layout.updates))
                        : 0;
  size_t reserved_gc = 0;
  ScopeExit release_gc([&]() noexcept {
    if (reserved_gc > 0 && grant_cache_) {
      grant_cache_->Release(reserved_gc);
    }
  });
  // Defer reserving group 0 until we are actually about to compile or run a
  // resident kernel so sub-threshold cache-miss batches do not demote early,
  // while still avoiding a dead compile on an exhausted grant.
  auto ensure_group_grant = [&]() -> bool {
    if (!was_empty || !grant_cache_ || reserved_gc > 0 || gc == 0) return true;
    if (!grant_cache_->Reserve(gc)) return false;
    reserved_gc = gc;
    return true;
  };
  const auto binding_span =
      std::span<const StageAggBinding>(bindings.data(), width);
  // Slot 1 holds the P1-2(a) kernel with the fused filter predicate; slot 0
  // the plain selection-driven kernel, so alternating batches never thrash.
  const LambScalar* filter_prog = filter ? &filter->stage.program : nullptr;
  ReduceKernelSlot& rslot = reduce_slots_[filter ? 1U : 0U];
  if (!std::ranges::equal(rslot.bindings, binding_span) ||
      rslot.filter != filter_prog) {
    rslot = ReduceKernelSlot{};
    rslot.bindings.assign(binding_span.begin(), binding_span.end());
    rslot.filter = filter_prog;
    reduce_stage_pending_ = false;
    std::array<JitGroupAggSpec, kMaxReduceStageAggs> specs{};
    for (size_t s = 0; s < width; ++s) specs[s] = bindings[s].spec;
    rslot.attempted = AggStateLayout::Build({specs.data(), width}) != sl;
  }
  if (!reduce_stage_rows_) {
    reduce_stage_rows_ = std::make_shared<std::atomic<size_t>>(0);
  }
  const bool reduce_reached =
      R4bGate::ObserveRows(*reduce_stage_rows_, n, batch_threshold_);
  std::shared_ptr<const GuardedReduceCache::Entry> pinned_reduce;
  const JitInt64Kernels* active_reduce_jit = nullptr;
  const bool has_filter_frame = filter != nullptr && filter_tile != nullptr;
  const bool can_guard_reduce =
      batch_threshold_ != SIZE_MAX &&
      (has_filter_frame || (child_stages_ && !expr_progs.empty())) &&
      ((has_filter_frame && TileHasZoneMaps(*filter_tile)) ||
       (!expr_progs.empty() && TileHasZoneMaps(input)));
  if (can_guard_reduce && (filter == nullptr || has_filter_frame)) {
    std::vector<const Child*> r_frames;
    if (has_filter_frame) r_frames.push_back(filter);
    if (child_stages_) {
      if (use_dag)
        r_frames.push_back(&*child_stages_->dag);
      else
        for (const auto& child : child_stages_->unique)
          r_frames.push_back(&child);
    }
    const size_t expected_nf = (has_filter_frame ? 1U : 0U) + expr_progs.size();
    if (r_frames.size() == expected_nf && !r_frames.empty()) {
      std::vector<std::span<const size_t>> f_ins;
      std::vector<std::span<const int64_t>> f_lits;
      f_ins.reserve(r_frames.size());
      f_lits.reserve(r_frames.size());
      for (const auto* f : r_frames) {
        f_ins.push_back(f->stage.inputs);
        f_lits.push_back(f->literals.words);
      }
      if (!guarded_reduce_cache_) {
        guarded_reduce_cache_ = std::make_shared<GuardedReduceCache>();
      }
      const size_t gslot = has_filter_frame ? 1U : 0U;
      auto entry_matches = [&](const GuardedReduceCache::Entry& e) -> bool {
        if (!std::ranges::equal(e.bindings, binding_span)) return false;
        if (!has_filter_frame) return !e.filter_stage.has_value();
        return e.filter_stage.has_value() &&
               e.filter_stage->SameDefinition(filter->stage) &&
               e.filter_literals == filter->literals.words;
      };
      std::unique_lock rlk(guarded_reduce_cache_->mu);
      auto& slot_entry = guarded_reduce_cache_->entries[gslot];
      bool& slot_attempted = guarded_reduce_cache_->attempted[gslot];
      if (slot_entry && !entry_matches(*slot_entry)) {
        slot_entry.reset();
        slot_attempted = false;
      }
      if (!slot_entry && !slot_attempted && reduce_reached) {
        slot_attempted = true;
        const size_t nf = r_frames.size();
        std::vector<std::vector<ZoneMap>> zms(nf);
        std::vector<std::vector<Guard<const ZoneMap*>>> g_zms(nf);
        std::vector<GuardedStageKernel::FrameGuardSpec> specs(nf);
        std::vector<StageInputGuards> fg(nf);
        bool any_unlocked = false;
        for (size_t fi = 0; fi < nf; ++fi) {
          const bool is_sel = has_filter_frame && fi == 0;
          const TileView& frame_tile = is_sel ? *filter_tile : input;
          bool unlocked = false;
          (void)CollectFrameInputGuards(frame_tile, *r_frames[fi], is_sel,
                                        &zms[fi], &g_zms[fi], &specs[fi],
                                        &fg[fi], &unlocked);
          any_unlocked |= unlocked;
        }
        if (any_unlocked && ensure_group_grant()) {
          auto gk = JitInt64Kernels::CompileReduceStage(
              binding_span, expr_progs, filter_prog, nullptr, fg);
          if (gk) {
            if (ctx) ctx->JitSink().RecordIfFresh(gk);
            GuardedReduceCache::Entry entry;
            entry.bindings.assign(binding_span.begin(), binding_span.end());
            if (has_filter_frame) {
              entry.filter_stage = filter->stage;
              entry.filter_literals = filter->literals.words;
            }
            entry.guarded.emplace(
                MultiFrameGuardedKernel{std::move(specs), std::move(*gk)});
            slot_entry =
                std::make_shared<GuardedReduceCache::Entry>(std::move(entry));
          }
        }
      }
      if (slot_entry && slot_entry->guarded) {
        const auto frames_span =
            std::span<const GuardedStageKernel::FrameGuardSpec>(
                slot_entry->guarded->frames);
        bool sat = false;
        if (!has_filter_frame) {
          sat = BatchSatisfiesFrameGuards(input, f_ins, f_lits, frames_span);
        } else if (frames_span.size() == r_frames.size()) {
          sat = BatchSatisfiesFrameGuards(
              *filter_tile, std::span(f_ins).first(1),
              std::span(f_lits).first(1), frames_span.first(1));
          if (sat && frames_span.size() > 1U) {
            sat = BatchSatisfiesFrameGuards(input, std::span(f_ins).subspan(1),
                                            std::span(f_lits).subspan(1),
                                            frames_span.subspan(1));
          }
        }
        if (sat) {
          pinned_reduce = slot_entry;
          active_reduce_jit = &pinned_reduce->guarded->kernel;
        }
      }
    }
  }
  if (!active_reduce_jit) {
    if (!rslot.jit && !rslot.attempted) {
      if (reduce_reached) {
        if (!ensure_group_grant()) {
          return DemoteCompactToAggTable();
        }
        rslot.attempted = true;
        rslot.jit = JitInt64Kernels::CompileReduceStage(
            binding_span, expr_progs, filter_prog);
        if (ctx) ctx->JitSink().RecordIfFresh(rslot.jit);
      } else if (!rslot.lookup_done) {
        rslot.lookup_done = true;
        if (auto cached = JitInt64Kernels::LookupReduceStage(
                binding_span, expr_progs, filter_prog)) {
          rslot.jit = std::move(cached);
          rslot.attempted = true;
        }
      }
    }
    if (rslot.jit) active_reduce_jit = &*rslot.jit;
  }
  if (!active_reduce_jit) {
    return Status::kSuccess;
  }
  if (!ensure_group_grant()) {
    return DemoteCompactToAggTable();
  }
  alignas(8) std::array<uint64_t, 128> local_state{};
  std::array<uint8_t, kMaxReduceStageAggs> prior_kinds{};
  if (!was_empty) {
    const uint8_t* prev = compact_->GroupPtr(0);
    std::memcpy(local_state.data(), prev, sl.record_bytes);
    for (size_t s = 0; s < width; ++s) {
      prior_kinds[s] = compact_->GetKind(prev, sl.fields[s]);
    }
  } else {
    prior_kinds.fill(CompactState::kKindEmpty);
  }
  std::array<std::optional<ExactF64Sum>, kMaxReduceStageAggs> local_sums{};
  std::array<ExactF64Sum*, kMaxReduceStageAggs> exact_ptrs{};
  if (any_sum_double) {
    for (size_t s = 0; s < width; ++s) {
      if (bindings[s].spec.kind == kSumDouble) {
        local_sums[s].emplace();
        exact_ptrs[s] = &*local_sums[s];
      }
    }
  }
  std::array<uint64_t, 1024> miss_bits;
  std::array<uint16_t, 1024> miss_agg;
  ExactF64MissBuf miss_buf{
      .bits = any_sum_double ? miss_bits.data() : nullptr,
      .agg_idx = any_sum_double ? miss_agg.data() : nullptr,
      .capacity = any_sum_double ? static_cast<uint32_t>(miss_bits.size()) : 0U,
      .count = 0U,
  };
  JitInt64Kernels::ReduceStageArgs args{};
  args.expr_inputs = expr_inputs.empty() ? nullptr : expr_inputs.data();
  args.expr_literals = expr_literals.empty() ? nullptr : expr_literals.data();
  args.direct_vals = direct_vals.data();
  args.direct_nulls = direct_nulls.data();
  args.filter_inputs = filter ? filter_inputs : nullptr;
  args.filter_literals = filter ? filter->literals.data() : nullptr;
  args.selection = input.HasSelection() ? input.SelectionData() : nullptr;
  args.state_buf = reinterpret_cast<uint8_t*>(local_state.data());
  args.exact_sums = any_sum_double ? exact_ptrs.data() : nullptr;
  args.window_hints = any_sum_double ? reduce_window_hints_.data() : nullptr;
  args.miss_buf = any_sum_double ? &miss_buf : nullptr;
  args.count = n;
  const uint64_t matched = active_reduce_jit->RunReduceStage(args);
  ++lamb_agg_jit_attempts_;
  if (matched > n) {
    if (matched == JitInt64Kernels::kReducePending) {
      reduce_stage_pending_ = true;
    }
    return Status::kSuccess;
  }
  if (matched > 0) {
    uint8_t* rec = was_empty ? nullptr : compact_->GroupPtr(0);
    size_t newly_created_sums = 0;
    auto rollback_sums = [&]() noexcept {
      while (newly_created_sums > 0) {
        compact_->sums.pop_back();
        --newly_created_sums;
      }
    };
    std::array<ExactF64Sum*, kMaxReduceStageAggs> committed_sums{};
    std::array<bool, kMaxReduceStageAggs> merge_into_wide{};
    // Phase 1 (fallible, zero mutation of existing live ExactF64Sum or `rec`):
    // stage newly created and non-wide existing sums inside `local_sums[s]`.
    // Already-wide destinations cannot allocate or fail in Merge (Phase 2),
    // avoiding a second Wide allocation under a tight grant.
    for (size_t s = 0; s < width; ++s) {
      if (!local_sums[s].has_value() || !local_sums[s]->Seen()) continue;
      const AggFieldLayout& f = sl.fields[s];
      const uint8_t kind = prior_kinds[s];
      if (kind != CompactState::kKindExact) {
        if (kind == CompactState::kKindDouble &&
            ExactF64Sum::TryAddBits(
                &*local_sums[s],
                static_cast<uint64_t>(
                    AggStateLayout::LoadI64(rec, f.value_offset)),
                1) == 0) {
          rollback_sums();
          return Status::kMemoryLimitExceeded;
        }
        try {
          committed_sums[s] = &compact_->sums.emplace_back();
          ++newly_created_sums;
        } catch (const std::bad_alloc&) {
          rollback_sums();
          return Status::kMemoryLimitExceeded;
        }
      } else {
        ExactF64Sum* dst = CompactState::LoadExact(rec, f);
        if (dst->IsWide()) {
          merge_into_wide[s] = true;
        } else if (!local_sums[s]->TryAddScaled(*dst, 1)) {
          rollback_sums();
          return Status::kMemoryLimitExceeded;
        }
        committed_sums[s] = dst;
      }
    }
    if (was_empty) {
      const Status resize_st = RunAllocSafe([&] { compact_->ResizeGroups(1); });
      if (!resize_st.ok()) {
        rollback_sums();
        return resize_st;
      }
      release_gc.Release();
      reserved_gc = 0;
      ChargeMemBytes(gc);
      if (gc > compact_->GroupCostBytes()) {
        charged_sum_slots_ +=
            (gc - compact_->GroupCostBytes()) / kSumStorageBytes;
      }
      compact_->num_groups = 1;
      rec = compact_->GroupPtr(0);
    }
    // Phase 2 (infallible): commit `local_state` and staged ExactF64Sum slots.
    std::memcpy(rec, local_state.data(), sl.record_bytes);
    for (size_t s = 0; s < width; ++s) {
      const size_t u = updates[s];
      const AggFieldLayout& f = sl.fields[s];
      if (compact_->agg_expected_types[u] == VT::kNull &&
          expected_types[s] != VT::kNull &&
          bindings[s].spec.kind != kCountStar &&
          bindings[s].spec.kind != kCountExpr) {
        compact_->agg_expected_types[u] = expected_types[s];
      }
      if (committed_sums[s] != nullptr) {
        if (merge_into_wide[s]) {
          committed_sums[s]->Merge(*local_sums[s]);
        } else {
          *committed_sums[s] = std::move(*local_sums[s]);
        }
        CompactState::StoreExact(rec, f, committed_sums[s]);
        compact_->SetKind(rec, f, CompactState::kKindExact);
      }
    }
  }
  ++lamb_agg_batches_;
  ++fused_child_batches_;
  *matched_out = static_cast<size_t>(matched);
  *handled = true;
  return Status::kSuccess;
}

StatusOr<std::optional<size_t>> OocGroupAggSink::TryConsumeFilteredTile(
    PipelineContext* ctx, size_t worker_id, const TileView& pre,
    const Expression& predicate, const Schema& pre_schema,
    std::span<const size_t> col_map) {
  const std::optional<size_t> not_fused;
  if (!workers_.empty()) {
    if (worker_id >= workers_.size()) return not_fused;
    if (workers_[worker_id] == nullptr) {
      RETURN_IF_FAIL(EnsureWorkerInitialized(ctx, worker_id));
    }
    return workers_[worker_id]->TryConsumeFilteredTile(ctx, 0, pre, predicate,
                                                       pre_schema, col_map);
  }
  // Only the combinable compact ungrouped reduce path is fused. Everything
  // ConsumeTile would route elsewhere (group join, surrogate keys, factored
  // affine/conditional aggregates, forced spill, NULL-extended rows) keeps
  // running through the unfused filter + ConsumeTile.
  if (!all_combinable_ || !compact_active_ || compact_ == nullptr ||
      compact_->ng != 0 || group_join_active_ || surrogate_active_ ||
      !predicate || pre.Empty() ||
      col_map.size() != input_schema_.ColumnCount() ||
      (child_stages_ &&
       (child_stages_->has_affine || child_stages_->has_cond)) ||
      ProcessMemoryBudget::Global().AlwaysSpillEnabled() ||
      HasUnresolvedRowRef(pre) || SelectionHasOutOfRangeRow(pre) ||
      SelectionHasNullRow(pre)) {
    return not_fused;
  }
  for (const size_t c : col_map) {
    if (c >= pre.ColumnCount()) return not_fused;
  }
  if (!fused_filter_ || fused_filter_->predicate.get() != predicate.get() ||
      !std::ranges::equal(fused_filter_->col_map, col_map)) {
    fused_filter_.emplace();
    fused_filter_->predicate = predicate;
    fused_filter_->col_map.assign(col_map.begin(), col_map.end());
    LambLiteralFrame literals;
    if (StageEvalEnabled()) {
      if (auto fs = LambFilterStage::Match(predicate, pre_schema, &literals);
          fs && fs->predicate && fs->predicate->program.Valid() &&
          !fs->predicate->program.NeedsArena() &&
          !HasNumericStageInput(fs->predicate->program)) {
        fused_filter_->bound.emplace(*fs->predicate, std::move(literals),
                                     std::nullopt);
      }
    }
  }
  if (!fused_filter_->bound) return not_fused;
  std::vector<LambScalar::Input> filter_views;
  if (!BindStageInputs(pre, fused_filter_->bound->stage, filter_views,
                       nullptr)) {
    return not_fused;
  }
  const TileView view = pre.Project(col_map);
  bool handled = false;
  size_t matched = 0;
  RETURN_IF_FAIL(TryRunUngroupedReduceStage(ctx, view, &handled, &matched,
                                            &*fused_filter_->bound,
                                            filter_views.data(), &pre));
  if (!handled) return not_fused;
  // Same cooperative-timeout cadence as ConsumeTile over the rows the
  // aggregate actually received.
  const size_t prev_input_bucket = total_input_rows_ >> 12;
  total_input_rows_ += matched;
  if ((total_input_rows_ >> 12) != prev_input_bucket) {
    RETURN_IF_FAIL(CheckOocCancel(ctx));
  }
  ++fused_filter_batches_;
  return std::optional<size_t>{matched};
}

Status OocGroupAggSink::TryRunUngroupedFactoredAggs(PipelineContext* ctx,
                                                    const TileView& input,
                                                    bool* handled) {
  *handled = false;
  if (!compact_active_ || compact_ == nullptr || compact_->ng != 0 ||
      !child_stages_ ||
      (!child_stages_->has_affine && !child_stages_->has_cond)) {
    return Status::kSuccess;
  }
  const size_t n = input.Size();
  const size_t phys_n = input.PhysicalSize();
  if (n == 0 || n > static_cast<size_t>(INT64_MAX)) {
    return Status::kSuccess;
  }
  const auto& updates = compact_->layout.updates;
  const size_t width = updates.size();
  constexpr size_t kMaxFastAggs = 32;
  if (width == 0 || width > kMaxFastAggs) {
    return Status::kSuccess;
  }
  const AggStateLayout& sl = compact_->state_layout;
  if (sl.fields.size() != width || !TileHasLayout(input, input_schema_)) {
    return Status::kSuccess;
  }
  for (size_t a = 0; a < aggregates_.size(); ++a) {
    if (aggregates_[a] == nullptr) continue;
    const PartialAggMode pmode = aggregates_[a]->GetPartialMode();
    if (pmode == PartialAggMode::kNone) continue;
    const size_t st_idx =
        a < compact_->layout.states.size() ? compact_->layout.states[a] : width;
    if (pmode != PartialAggMode::kPartial || st_idx >= width ||
        !sl.fields[st_idx].has_count) {
      return Status::kSuccess;
    }
  }
  // Quick eligibility scan before touching any column data.
  size_t candidate_fast = 0;
  for (size_t s = 0; s < width; ++s) {
    const size_t u = updates[s];
    if (aggregates_[u] == nullptr) return Status::kSuccess;
    const AggFieldLayout& f = sl.fields[s];
    if (agg_direct_slots_[u].is_count_star) {
      if (f.kind != JitStageAggKind::kCountStar || !f.has_count) {
        return Status::kSuccess;
      }
      continue;
    }
    if (agg_direct_slots_[u].volatile_child ||
        child_stages_->keys[u] != SIZE_MAX || f.has_tag) {
      return Status::kSuccess;
    }
    const bool has_affine_plan = u < child_stages_->affine_plans.size() &&
                                 child_stages_->affine_plans[u].has_value();
    const ChildStages::CondAggPlan* cplan =
        (u < child_stages_->cond_plans.size())
            ? child_stages_->cond_plans[u].get()
            : nullptr;
    if (has_affine_plan || (cplan != nullptr && !cplan->mask.empty_is_zero)) {
      if (f.kind != JitStageAggKind::kSumInt64 ||
          f.static_kind != CompactState::kKindInt64 ||
          (compact_->agg_expected_types[u] != VT::kNull &&
           compact_->agg_expected_types[u] != VT::kInt64)) {
        return Status::kSuccess;
      }
    } else if (cplan != nullptr && cplan->mask.empty_is_zero) {
      if (f.kind != JitStageAggKind::kCountExpr || !f.has_count) {
        return Status::kSuccess;
      }
    } else {
      return Status::kSuccess;
    }
    ++candidate_fast;
  }
  if (candidate_fast == 0) {
    return Status::kSuccess;
  }
  const bool was_empty = compact_->Empty();
  const uint8_t* prev_rec = was_empty ? nullptr : compact_->GroupPtr(0);
  const uint32_t* in_sel = input.SelectionData();
  struct Pending {
    bool is_count_only{false};
    bool has_value{false};
    uint64_t delta_count{0};
    platform::Int128 delta_sum{0};
    platform::Int128 next_sum{0};
    int64_t prev_count{0};
  };
  std::array<Pending, kMaxFastAggs> pending{};
  size_t used_affine = 0;
  size_t used_cond = 0;
  const ChildStages::CondAggPlan* last_cond = nullptr;
  for (size_t s = 0; s < width; ++s) {
    const size_t u = updates[s];
    const AggFieldLayout& f = sl.fields[s];
    Pending& p = pending[s];
    p.prev_count = (!was_empty && f.has_count)
                       ? AggStateLayout::LoadI64(prev_rec, f.count_offset)
                       : 0;
    if (agg_direct_slots_[u].is_count_star) {
      p.is_count_only = true;
      p.delta_count = static_cast<uint64_t>(n);
      continue;
    }
    const ChildStages::CondAggPlan* cplan =
        (u < child_stages_->cond_plans.size())
            ? child_stages_->cond_plans[u].get()
            : nullptr;
    if (cplan != nullptr) {
      if (!cplan->mask.empty_is_zero) {
        const uint8_t prev_kind = was_empty ? CompactState::kKindEmpty
                                            : compact_->GetKind(prev_rec, f);
        if (prev_kind != CompactState::kKindEmpty &&
            prev_kind != CompactState::kKindInt64) {
          return Status::kSuccess;
        }
      }
      const int64_t* val_ptrs = nullptr;
      const uint64_t* val_nulls = nullptr;
      bool val_all_null = false;
      if (cplan->mask.has_value_expr && !cplan->value_is_imm) {
        if (cplan->value_col >= input.ColumnCount() ||
            !TryBorrowFlatSignedI64(input.Col(cplan->value_col), phys_n,
                                    &val_ptrs, &val_nulls, &val_all_null)) {
          return Status::kSuccess;
        }
      }
      // Reuse pred_stage_selected_ and skip re-evaluating an identical
      // predicate across adjacent K9 slots.
      if (last_cond == nullptr ||
          !last_cond->pred_bound.stage.SameDefinition(
              cplan->pred_bound.stage) ||
          !(last_cond->pred_bound.literals == cplan->pred_bound.literals)) {
        auto sel_or = SelectStageRows(
            ctx, input, input_schema_, cplan->pred_bound, cplan->pred_kernel,
            batch_threshold_, pred_stage_selected_, &cplan->pred_stage_program);
        if (!sel_or.HasValue()) {
          const SC code = sel_or.GetStatus().GetCode();
          if (code == SC::kIsInfinity || code == SC::kInvalidArgument ||
              code == SC::kRuntimeError) {
            return Status::kSuccess;
          }
          return sel_or.GetStatus();
        }
        last_cond = cplan;
      }
      const uint64_t matched =
          static_cast<uint64_t>(pred_stage_selected_.size());
      const uint64_t group_rows = static_cast<uint64_t>(n);
      if (cplan->mask.is_count_one) {
        const std::optional<int64_t> agg_val =
            matched > 0 ? std::optional<int64_t>(static_cast<int64_t>(matched))
                        : std::nullopt;
        const std::optional<int64_t> combined = CombineConditionalAggResult(
            cplan->mask, group_rows, matched, agg_val);
        if (cplan->mask.empty_is_zero) {
          p.is_count_only = true;
          p.delta_count =
              combined.has_value() ? static_cast<uint64_t>(*combined) : 0ULL;
        } else if (combined.has_value()) {
          p.has_value = true;
          p.delta_sum = static_cast<platform::Int128>(*combined);
          p.delta_count =
              matched +
              (cplan->mask.zero_on_false ? (group_rows - matched) : 0ULL);
        }
      } else if (cplan->mask.has_value_expr) {
        platform::Int128 sum_v = 0;
        uint64_t non_null_matched = 0;
        if (cplan->value_is_imm) {
          sum_v = static_cast<platform::Int128>(cplan->value_imm) *
                  static_cast<platform::Int128>(matched);
          non_null_matched = matched;
        } else if (!val_all_null && matched > 0) {
          if (val_nulls == nullptr) {
            for (const uint32_t lr : pred_stage_selected_) {
              const uint32_t pr = in_sel != nullptr ? in_sel[lr] : lr;
              sum_v += val_ptrs[pr];
            }
            non_null_matched = matched;
          } else {
            for (const uint32_t lr : pred_stage_selected_) {
              const uint32_t pr = in_sel != nullptr ? in_sel[lr] : lr;
              if (((val_nulls[pr >> 6U] >> (pr & 63U)) & 1ULL) == 0ULL) {
                sum_v += val_ptrs[pr];
                ++non_null_matched;
              }
            }
          }
        }
        const uint64_t non_null_total =
            non_null_matched +
            (cplan->mask.zero_on_false ? (group_rows - matched) : 0ULL);
        constexpr platform::Int128 kI64Min =
            static_cast<platform::Int128>(std::numeric_limits<int64_t>::min());
        constexpr platform::Int128 kI64Max =
            static_cast<platform::Int128>(std::numeric_limits<int64_t>::max());
        if (non_null_matched > 0 && (sum_v < kI64Min || sum_v > kI64Max)) {
          // Keep Int128 for cross-tile INT64 cancellation and deferred
          // kIsInfinity at Finalize (non_null_matched > 0 implies non-NULL).
          p.has_value = true;
          p.delta_sum = sum_v;
          p.delta_count = non_null_total;
        } else {
          const std::optional<int64_t> agg_val =
              non_null_matched > 0
                  ? std::optional<int64_t>(static_cast<int64_t>(sum_v))
                  : std::nullopt;
          const std::optional<int64_t> combined = CombineConditionalAggResult(
              cplan->mask, group_rows, matched, agg_val);
          if (combined.has_value()) {
            p.has_value = true;
            p.delta_sum = static_cast<platform::Int128>(*combined);
            p.delta_count = non_null_total;
          }
        }
      } else {
        return Status::kSuccess;
      }
      ++used_cond;
      continue;
    }
    const uint8_t prev_kind =
        was_empty ? CompactState::kKindEmpty : compact_->GetKind(prev_rec, f);
    if (prev_kind != CompactState::kKindEmpty &&
        prev_kind != CompactState::kKindInt64) {
      return Status::kSuccess;
    }
    const auto& plan = *child_stages_->affine_plans[u];
    const Child* child = ChildStage(u);
    if (child == nullptr || plan.x_col >= input.ColumnCount()) {
      return Status::kSuccess;
    }
    const ZoneMap* zm = input.ZoneMapAt(plan.x_col);
    const bool zm_ok =
        zm != nullptr && zm->EnvelopeTrusted() && zm->ValueCount() > 0 &&
        zm->Minimum() && zm->Maximum() && zm->Minimum()->type == VT::kInt64 &&
        zm->Maximum()->type == VT::kInt64 && !zm->Minimum()->IsUnsigned() &&
        !zm->Maximum()->IsUnsigned() &&
        zm->Minimum()->value.int_value <= zm->Maximum()->value.int_value;
    const int64_t zm_lo = zm_ok ? zm->Minimum()->value.int_value : 0;
    const int64_t zm_hi = zm_ok ? zm->Maximum()->value.int_value : 0;
    AffineAggFactor factor{};
    if (plan.proven_factor.has_value()) {
      factor = *plan.proven_factor;
    } else if (zm_ok) {
      bool cache_hit = false;
      if (affine_guard_cache_ && u < affine_guard_cache_->entries.size()) {
        const auto& e = affine_guard_cache_->entries[u];
        if (e.valid && zm_lo >= e.lo && zm_hi <= e.hi) {
          factor = e.factor;
          cache_hit = true;
        }
      }
      if (!cache_hit) {
        const size_t nslots = child->stage.inputs.size();
        if (plan.x_input_slot >= nslots) return Status::kSuccess;
        std::array<Guard<const ZoneMap*>, 8> stack_zms{
            Guard<const ZoneMap*>(nullptr), Guard<const ZoneMap*>(nullptr),
            Guard<const ZoneMap*>(nullptr), Guard<const ZoneMap*>(nullptr),
            Guard<const ZoneMap*>(nullptr), Guard<const ZoneMap*>(nullptr),
            Guard<const ZoneMap*>(nullptr), Guard<const ZoneMap*>(nullptr)};
        std::vector<Guard<const ZoneMap*>> heap_zms;
        std::span<Guard<const ZoneMap*>> zms;
        if (nslots <= stack_zms.size()) {
          zms = std::span<Guard<const ZoneMap*>>(stack_zms.data(), nslots);
        } else {
          heap_zms.assign(nslots, Guard<const ZoneMap*>(nullptr));
          zms = heap_zms;
        }
        zms[plan.x_input_slot] = Guard<const ZoneMap*>(zm);
        const StageInputGuards guards{.zone_maps = zms};
        auto f_opt = TryFactorAffineSum(plan.spec_prog, guards);
        if (!f_opt.has_value() ||
            f_opt->proof_strength == FactStrength::kNone ||
            f_opt->x_input_slot != plan.x_input_slot) {
          return Status::kSuccess;
        }
        factor = *f_opt;
        if (!affine_guard_cache_) {
          RETURN_IF_FAIL(RunAllocSafe([&] {
            affine_guard_cache_ = std::make_unique<AffineGuardCache>();
            affine_guard_cache_->entries.resize(aggregates_.size());
          }));
        } else if (u >= affine_guard_cache_->entries.size()) {
          RETURN_IF_FAIL(RunAllocSafe([&] {
            affine_guard_cache_->entries.resize(aggregates_.size());
          }));
        }
        affine_guard_cache_->entries[u] = {
            .valid = true, .lo = zm_lo, .hi = zm_hi, .factor = factor};
      }
    } else {
      return Status::kSuccess;
    }
    if (factor.proof_strength == FactStrength::kNone ||
        factor.x_input_slot >= child->stage.inputs.size()) {
      return Status::kSuccess;
    }
    const size_t x_col = child->stage.inputs[factor.x_input_slot];
    if (x_col >= input.ColumnCount()) return Status::kSuccess;
    const int64_t* vals = nullptr;
    const uint64_t* nulls = nullptr;
    bool all_null = false;
    if (!TryBorrowFlatSignedI64(input.Col(x_col), phys_n, &vals, &nulls,
                                &all_null)) {
      return Status::kSuccess;
    }
    platform::Int128 sum_x = 0;
    uint64_t count_x = 0;
    if (!all_null) {
      const bool fits_i64_sum = zm_ok &&
                                zm_lo >= std::numeric_limits<int32_t>::min() &&
                                zm_hi <= std::numeric_limits<int32_t>::max() &&
                                n <= (size_t{1} << 30U);
      SumFlatSignedI64(vals, nulls, in_sel, n, fits_i64_sum, &sum_x, &count_x);
    }
    auto fin = FinalizeAffineSum(factor, sum_x, count_x);
    if (fin.HasValue()) {
      if (fin.Value().has_value()) {
        p.has_value = true;
        p.delta_sum = static_cast<platform::Int128>(*fin.Value());
        p.delta_count = count_x;
      }
    } else {
      // Per-row a*x+c is proven/guarded overflow-free; keep a single-tile
      // INT64 sum overflow in Int128 so cross-tile cancellation and
      // CompactState's deferred kIsInfinity at Finalize are preserved.
      platform::Int128 scaled = 0;
      platform::Int128 bias = 0;
      platform::Int128 total = 0;
      if (__builtin_mul_overflow(static_cast<platform::Int128>(factor.scale_a),
                                 sum_x, &scaled) ||
          __builtin_mul_overflow(static_cast<platform::Int128>(factor.offset_c),
                                 static_cast<platform::Int128>(count_x),
                                 &bias) ||
          __builtin_add_overflow(scaled, bias, &total)) {
        return Status::kSuccess;
      }
      p.has_value = true;
      p.delta_sum = total;
      p.delta_count = count_x;
    }
    ++used_affine;
  }
  if (used_affine == 0 && used_cond == 0) {
    return Status::kSuccess;
  }
  // Preflight every count and Int128 accumulation before mutating group 0.
  for (size_t s = 0; s < width; ++s) {
    const AggFieldLayout& f = sl.fields[s];
    Pending& p = pending[s];
    if (p.is_count_only) {
      if (p.prev_count > INT64_MAX - static_cast<int64_t>(p.delta_count)) {
        return Status::kSuccess;
      }
      continue;
    }
    if (!p.has_value) continue;
    if (f.has_count &&
        p.prev_count > INT64_MAX - static_cast<int64_t>(p.delta_count)) {
      return Status::kSuccess;
    }
    const uint8_t prev_kind =
        was_empty ? CompactState::kKindEmpty : compact_->GetKind(prev_rec, f);
    const platform::Int128 prev_sum =
        (prev_kind == CompactState::kKindInt64)
            ? AggStateLayout::LoadInt128(prev_rec, f)
            : platform::Int128{0};
    if (__builtin_add_overflow(prev_sum, p.delta_sum, &p.next_sum)) {
      return Status::kSuccess;
    }
  }
  if (was_empty) {
    const size_t gc = compact_->GroupCostBytes() +
                      SumStorage(aggregates_, compact_->agg_expected_types,
                                 compact_->layout.updates);
    if (grant_cache_ && !grant_cache_->Reserve(gc)) {
      return DemoteCompactToAggTable();
    }
    const Status resize_st = RunAllocSafe([&] { compact_->ResizeGroups(1); });
    if (!resize_st.ok()) {
      if (grant_cache_) grant_cache_->Release(gc);
      return resize_st;
    }
    ChargeMemBytes(gc);
    if (gc > compact_->GroupCostBytes()) {
      charged_sum_slots_ +=
          (gc - compact_->GroupCostBytes()) / kSumStorageBytes;
    }
    compact_->num_groups = 1;
  }
  uint8_t* rec = compact_->GroupPtr(0);
  for (size_t s = 0; s < width; ++s) {
    const size_t u = updates[s];
    const AggFieldLayout& f = sl.fields[s];
    const Pending& p = pending[s];
    if (p.is_count_only) {
      AggStateLayout::StoreI64(
          rec, f.count_offset,
          p.prev_count + static_cast<int64_t>(p.delta_count));
      continue;
    }
    if (!p.has_value) continue;
    AggStateLayout::StoreInt128(rec, f, p.next_sum);
    if (f.has_count) {
      AggStateLayout::StoreI64(
          rec, f.count_offset,
          p.prev_count + static_cast<int64_t>(p.delta_count));
    }
    compact_->SetKind(rec, f, CompactState::kKindInt64);
    if (compact_->agg_expected_types[u] == VT::kNull) {
      compact_->agg_expected_types[u] = VT::kInt64;
    }
  }
  if (used_affine > 0) ++affine_sum_batches_;
  if (used_cond > 0) ++cond_agg_batches_;
  *handled = true;
  return Status::kSuccess;
}

void OocGroupAggSink::EnsureFusedMapPlan(FusedMapPlan& plan, size_t ng,
                                         std::span<const size_t> updates,
                                         const AggStateLayout& sl) const {
  const size_t width = updates.size();
  std::call_once(plan.init_once, [&] {
    for (size_t a = 0; a < aggregates_.size(); ++a) {
      if (aggregates_[a] == nullptr) continue;
      const PartialAggMode pmode = aggregates_[a]->GetPartialMode();
      if (pmode == PartialAggMode::kNone) continue;
      const size_t st_idx = a < compact_->layout.states.size()
                                ? compact_->layout.states[a]
                                : width;
      if (pmode != PartialAggMode::kPartial || st_idx >= width ||
          !sl.fields[st_idx].has_count) {
        return;
      }
    }
    std::vector<Child> unique;
    auto intern = [&](const Expression& expr, size_t* out_root) -> bool {
      if (!expr || ContainsVolatileCall(expr)) return false;
      LambLiteralFrame lits;
      auto item = LambProjectionStage::Match(0, expr, input_schema_, &lits);
      if (!item || !item->program.Valid() || item->program.NeedsArena()) {
        return false;
      }
      Child bound{std::move(*item), std::move(lits), {}};
      const auto it = std::ranges::find_if(unique, [&](const Child& c) {
        return c.stage.SameDefinition(bound.stage) &&
               c.literals == bound.literals;
      });
      *out_root = static_cast<size_t>(it - unique.begin());
      if (it == unique.end()) unique.push_back(std::move(bound));
      return true;
    };
    plan.key_root.assign(ng, SIZE_MAX);
    for (size_t k = 0; k < ng; ++k) {
      if (group_key_slots_[k].has_value()) continue;
      if (!intern(group_keys_[k], &plan.key_root[k])) return;
    }
    plan.agg_root.assign(width, SIZE_MAX);
    for (size_t s = 0; s < width; ++s) {
      const size_t u = updates[s];
      if (aggregates_[u] == nullptr) return;
      if (agg_direct_slots_[u].is_count_star ||
          agg_direct_slots_[u].child_slot.has_value()) {
        continue;
      }
      if (agg_direct_slots_[u].volatile_child ||
          !LambAggregateTraits::SimpleRawInput(*aggregates_[u])) {
        return;
      }
      if (!intern(aggregates_[u]->Child(), &plan.agg_root[s])) return;
    }
    plan.has_exprs = !unique.empty();
    if (unique.size() > 1U) {
      std::vector<const Child*> ptrs;
      ptrs.reserve(unique.size());
      for (const auto& c : unique) ptrs.push_back(&c);
      if (auto dag = LambProjectionStage::Merge(ptrs);
          dag && dag->stage.program.Valid() &&
          !dag->stage.program.NeedsArena()) {
        plan.merged_dag = std::move(*dag);
      } else {
        plan.exprs = std::move(unique);
      }
    } else if (!unique.empty()) {
      plan.exprs = std::move(unique);
    }
    auto count_external_calls = [](const LambScalar& prog) noexcept -> size_t {
      size_t count = 0;
      const auto is_text = [&](uint32_t id) noexcept {
        if (id >= prog.code.size()) return false;
        const VT t = prog.code[id].type;
        return t == VT::kVarChar || t == VT::kBytes;
      };
      for (size_t id = 0; id < prog.code.size(); ++id) {
        const auto& inst = prog.code[id];
        if (inst.kind == LambScalar::Kind::kCallBuiltin) {
          if (!prog.IsInlineBuiltin(id)) ++count;
        } else if (inst.kind == LambScalar::Kind::kInSet) {
          if (is_text(inst.lhs)) ++count;
        } else if (inst.kind == LambScalar::Kind::kBinary) {
          if (is_text(inst.lhs) || is_text(inst.rhs)) ++count;
        }
      }
      return count;
    };
    size_t ext_calls = 0;
    if (plan.merged_dag) {
      ext_calls = count_external_calls(plan.merged_dag->stage.program);
    } else {
      for (const Child& c : plan.exprs) {
        ext_calls += count_external_calls(c.stage.program);
      }
    }
    if (ext_calls >= 2U) {
      plan.merged_dag.reset();
      plan.exprs.clear();
      return;
    }
    if (plan.merged_dag) {
      plan.has_numeric = HasNumericStageInput(plan.merged_dag->stage.program);
    } else {
      plan.has_numeric = std::ranges::any_of(plan.exprs, [](const Child& c) {
        return HasNumericStageInput(c.stage.program);
      });
    }
    plan.eligible = true;
  });
}

bool OocGroupAggSink::CanConsumeStarProbeLeaf() const noexcept {
  return all_combinable_ && !group_keys_.empty() &&
         group_keys_.size() <= JitInt64Kernels::kMaxFusedGroupKeys &&
         !aggregates_.empty() && StageEvalEnabled() &&
         JitInt64Kernels::Available() && batch_threshold_ != SIZE_MAX;
}

StatusOr<std::optional<size_t>> OocGroupAggSink::TryConsumeStarProbeLeaf(
    PipelineContext* ctx, size_t worker_id, const StarProbeLeafView& view,
    std::span<const size_t> col_map, std::span<uint64_t> out_step_hits,
    std::span<uint64_t> out_step_null_rej) {
  const std::optional<size_t> not_fused;
  if (!workers_.empty()) {
    if (worker_id >= workers_.size()) return not_fused;
    if (workers_[worker_id] == nullptr) {
      RETURN_IF_FAIL(EnsureWorkerInitialized(ctx, worker_id));
    }
    return workers_[worker_id]->TryConsumeStarProbeLeaf(
        ctx, 0, view, col_map, out_step_hits, out_step_null_rej);
  }
  const size_t K = view.steps.size();
  constexpr uint8_t kMaxConsecutiveFusedBailouts = 2;
  if (in_fused_map_drain_ ||
      fused_star_consecutive_bailouts_ >= kMaxConsecutiveFusedBailouts ||
      !compact_active_ || compact_ == nullptr || !all_combinable_ ||
      ProcessMemoryBudget::Global().AlwaysSpillEnabled() ||
      partition_.Partitioned() ||
      (ctx != nullptr && ctx->grant.SpillRequested()) || group_join_active_ ||
      !JitInt64Kernels::Available() || batch_threshold_ == SIZE_MAX ||
      !StageEvalEnabled() || compact_->has_varchar_key ||
      view.leaf == nullptr || view.slice_n == 0 ||
      view.slice_n > kDefaultVectorSize || K == 0 ||
      K > JitInt64Kernels::kMaxFusedStarSteps || out_step_hits.size() < K ||
      out_step_null_rej.size() < K) {
    return not_fused;
  }
  if (child_stages_ && (child_stages_->has_affine || child_stages_->has_cond)) {
    return not_fused;
  }
  const size_t in_w = input_schema_.ColumnCount();
  if (col_map.empty()) {
    if (in_w != view.out_cols.size()) return not_fused;
  } else {
    if (col_map.size() != in_w) return not_fused;
    for (const size_t c : col_map) {
      if (c >= view.out_cols.size()) return not_fused;
    }
  }
  auto origin_of =
      [&](size_t sink_col) noexcept -> const StarProbeLeafView::ColOrigin* {
    if (sink_col >= in_w) return nullptr;
    const size_t jc = col_map.empty() ? sink_col : col_map[sink_col];
    return jc < view.out_cols.size() ? &view.out_cols[jc] : nullptr;
  };
  const TileView& leaf = *view.leaf;
  const size_t leaf_phys_n = leaf.PhysicalSize();
  const size_t n = view.slice_n;
  if (view.leaf_row_map != nullptr) {
    for (size_t i = 0; i < n; ++i) {
      if (view.leaf_row_map[i] >= leaf_phys_n) return not_fused;
    }
  } else if (n > leaf_phys_n) {
    return not_fused;
  }
  const size_t ng = compact_->ng;
  const auto& updates = compact_->layout.updates;
  const size_t width = updates.size();
  const AggStateLayout& sl = compact_->state_layout;
  if (ng == 0 || ng > JitInt64Kernels::kMaxFusedGroupKeys || width == 0 ||
      width > kMaxReduceStageAggs || sl.fields.size() != width) {
    return not_fused;
  }
  if (!fused_map_plan_) fused_map_plan_ = std::make_shared<FusedMapPlan>();
  FusedMapPlan& plan = *fused_map_plan_;
  EnsureFusedMapPlan(plan, ng, updates, sl);
  if (!plan.eligible || plan.has_numeric) return not_fused;
  if (plan.has_exprs && !plan.merged_dag && plan.exprs.size() > 1U) {
    return not_fused;
  }

  TileArena flatten_arena = MakePipelineWireArena();
  std::vector<std::optional<TileColumnView>> leaf_flat(leaf.ColumnCount());
  std::vector<const int64_t*> leaf_wide(leaf.ColumnCount(), nullptr);
  auto get_flat_col = [&](bool from_leaf, size_t dim_idx, size_t col_idx,
                          const TileColumnView** out_col) -> StatusOr<bool> {
    if (from_leaf) {
      if (col_idx >= leaf.ColumnCount()) return false;
      const TileColumnView& raw = leaf.Col(col_idx);
      if (raw.is_heterogeneous || raw.is_json || raw.phys_rows != leaf_phys_n ||
          raw.IsAllNull() || raw.logical_type == VT::kNull) {
        return false;
      }
      if (raw.encoding == TileEncoding::kFlat) {
        *out_col = &raw;
        return true;
      }
      if (!leaf_flat[col_idx].has_value()) {
        ASSIGN_OR_RETURN(
            TileColumnView, flat,
            TileView::FlattenColumn(raw, nullptr, leaf_phys_n, flatten_arena,
                                    /*copy_strings=*/false));
        leaf_flat[col_idx] = flat;
      }
      *out_col = &*leaf_flat[col_idx];
      return true;
    }
    if (dim_idx >= K || view.steps[dim_idx].build_tile == nullptr ||
        view.steps[dim_idx].is_semi || view.steps[dim_idx].is_anti) {
      return false;
    }
    const TileView& bt = *view.steps[dim_idx].build_tile;
    if (col_idx >= bt.ColumnCount()) return false;
    const TileColumnView& raw = bt.Col(col_idx);
    if (raw.encoding != TileEncoding::kFlat || raw.is_heterogeneous ||
        raw.is_json || raw.IsAllNull() || raw.logical_type == VT::kNull ||
        raw.data == nullptr) {
      return false;
    }
    *out_col = &raw;
    return true;
  };
  auto get_i64_ptr = [&](bool from_leaf, size_t col_idx,
                         const TileColumnView& col,
                         const int64_t** out_ptr) -> StatusOr<bool> {
    if (!tile_detail::IsIntLikePhysKind(col.phys_type.kind) ||
        col.IsUnsigned()) {
      return false;
    }
    if (col.phys_type.kind == PhysTypeKind::kI64) {
      if (col.data == nullptr) return false;
      *out_ptr = col.As<int64_t>();
      return true;
    }
    if (!from_leaf) return false;
    if (leaf_wide[col_idx] == nullptr) {
      ASSIGN_OR_RETURN(const int64_t*, widened,
                       WidenIntTileColumn(col, flatten_arena));
      leaf_wide[col_idx] = widened;
    }
    *out_ptr = leaf_wide[col_idx];
    return *out_ptr != nullptr;
  };

  std::array<JitInt64Kernels::StarProbeStepSpec,
             JitInt64Kernels::kMaxFusedStarSteps>
      star_specs{};
  std::array<JitInt64Kernels::StarProbeStepRuntime,
             JitInt64Kernels::kMaxFusedStarSteps>
      star_rt{};
  for (size_t s = 0; s < K; ++s) {
    const auto& st = view.steps[s];
    if (st.layout == StageProgram::HtLayout::kSwiss16 ||
        (st.is_semi && st.is_anti)) {
      return not_fused;
    }
    const TileColumnView* kcol = nullptr;
    ASSIGN_OR_RETURN(
        bool, kok,
        get_flat_col(st.key_from_leaf, st.key_dim_idx, st.key_col_idx, &kcol));
    if (!kok) return not_fused;
    const int64_t* kptr = nullptr;
    ASSIGN_OR_RETURN(
        bool, iok, get_i64_ptr(st.key_from_leaf, st.key_col_idx, *kcol, &kptr));
    if (!iok) return not_fused;
    star_specs[s] = {
        .layout = st.layout,
        .key_source = st.key_from_leaf
                          ? uint8_t{0}
                          : static_cast<uint8_t>(st.key_dim_idx + 1U),
        .is_semi = st.is_semi,
        .is_anti = st.is_anti,
        .key_nullable = kcol->HasNulls(),
    };
    star_rt[s] = {
        .table_ptr = st.table_ptr,
        .param0 = st.param0,
        .param1 = st.param1,
        .entries = st.entries_ptr,
        .keys = kptr,
        .key_nulls = kcol->HasNulls() ? kcol->null_bm : nullptr,
    };
  }

  std::vector<const LambScalar*> expr_progs;
  std::vector<LambScalar::Input> expr_views;
  std::vector<uint8_t> expr_col_sources;
  const LambScalar::Input* expr_in_ptr = nullptr;
  const int64_t* expr_lit_ptr = nullptr;
  const LambScalar* ep0 = nullptr;
  if (plan.has_exprs) {
    const Child& ch = plan.merged_dag ? *plan.merged_dag : plan.exprs[0];
    if (ch.stage.inputs.size() != ch.stage.program.num_inputs ||
        ch.stage.guard.format != VectorFormat::kFlat) {
      return not_fused;
    }
    const size_t n_slots = ch.stage.program.num_inputs;
    expr_views.resize(n_slots);
    expr_col_sources.assign(n_slots, 0U);
    std::vector<uint8_t> seen(n_slots, 0U);
    for (const auto& inst : ch.stage.program.code) {
      if (inst.kind != LambScalar::Kind::kInput) continue;
      if (inst.lhs >= n_slots || inst.predicate_result) return not_fused;
      if (seen[inst.lhs]) continue;
      seen[inst.lhs] = 1U;
      const auto* orig = origin_of(ch.stage.inputs[inst.lhs]);
      if (orig == nullptr) return not_fused;
      const TileColumnView* col = nullptr;
      ASSIGN_OR_RETURN(
          bool, cok,
          get_flat_col(orig->from_leaf, orig->dim_idx, orig->col_idx, &col));
      if (!cok || col->logical_type != inst.type ||
          col->phys_type.is_unsigned != ch.stage.guard.is_unsigned ||
          (col->null_bm == nullptr) != (col->null_count == 0)) {
        return not_fused;
      }
      expr_col_sources[inst.lhs] =
          orig->from_leaf ? uint8_t{0}
                          : static_cast<uint8_t>(orig->dim_idx + 1U);
      if (inst.type == VT::kDouble) {
        if (col->phys_type.kind != PhysTypeKind::kF64 || col->data == nullptr) {
          return not_fused;
        }
        expr_views[inst.lhs] = {col->data, col->null_bm};
      } else if (inst.type == VT::kInt64 || inst.type == VT::kDate ||
                 inst.type == VT::kTime) {
        const int64_t* iptr = nullptr;
        ASSIGN_OR_RETURN(
            bool, iok,
            get_i64_ptr(orig->from_leaf, orig->col_idx, *col, &iptr));
        if (!iok) return not_fused;
        expr_views[inst.lhs] = {iptr, col->null_bm};
      } else {
        return not_fused;
      }
    }
    ep0 = &ch.stage.program;
    expr_progs.push_back(ep0);
    expr_in_ptr = expr_views.data();
    expr_lit_ptr = ch.literals.data();
  }
  auto root_info0 = [&](size_t r, uint32_t* rid) noexcept -> bool {
    if (ep0 == nullptr || ep0->code.empty()) return false;
    const size_t nroots = ep0->outputs.empty() ? 1U : ep0->outputs.size();
    if (r >= nroots) return false;
    *rid = ep0->outputs.empty() ? static_cast<uint32_t>(ep0->code.size() - 1U)
                                : ep0->outputs[r];
    return true;
  };

  std::array<JitInt64Kernels::StageGroupKeyBinding,
             JitInt64Kernels::kMaxFusedGroupKeys>
      key_bindings{};
  std::array<const int64_t*, JitInt64Kernels::kMaxFusedGroupKeys> dk_vals{};
  std::array<const uint64_t*, JitInt64Kernels::kMaxFusedGroupKeys> dk_nulls{};
  std::array<ValueType, JitInt64Kernels::kMaxFusedGroupKeys> exp_key_types{};
  for (size_t k = 0; k < ng; ++k) {
    if (plan.key_root[k] != SIZE_MAX) {
      uint32_t rid = 0;
      if (!root_info0(plan.key_root[k], &rid)) return not_fused;
      const ValueType vt = ep0->code[rid].type;
      const bool is_dbl = (vt == VT::kDouble);
      if (!is_dbl && !IsIntLikeType(vt)) return not_fused;
      key_bindings[k] = {.expr_index = 0U,
                         .root_index = static_cast<uint32_t>(plan.key_root[k]),
                         .nullable = true,
                         .is_double = is_dbl,
                         .row_source = 0U};
      exp_key_types[k] = vt;
      continue;
    }
    const auto* orig = origin_of(*group_key_slots_[k]);
    if (orig == nullptr) return not_fused;
    const TileColumnView* col = nullptr;
    ASSIGN_OR_RETURN(
        bool, cok,
        get_flat_col(orig->from_leaf, orig->dim_idx, orig->col_idx, &col));
    if (!cok) return not_fused;
    const uint8_t rsrc =
        orig->from_leaf ? uint8_t{0} : static_cast<uint8_t>(orig->dim_idx + 1U);
    const ValueType vt = col->logical_type;
    if (IsIntLikeType(vt)) {
      const int64_t* iptr = nullptr;
      ASSIGN_OR_RETURN(
          bool, iok, get_i64_ptr(orig->from_leaf, orig->col_idx, *col, &iptr));
      if (!iok) return not_fused;
      dk_vals[k] = iptr;
      dk_nulls[k] = col->HasNulls() ? col->null_bm : nullptr;
      key_bindings[k] = {
          .expr_index = JitInt64Kernels::StageGroupKeyBinding::kDirectInput,
          .root_index = 0U,
          .nullable = dk_nulls[k] != nullptr,
          .is_double = false,
          .row_source = rsrc};
      exp_key_types[k] = vt;
    } else if (vt == VT::kDouble && col->phys_type.kind == PhysTypeKind::kF64 &&
               col->data != nullptr) {
      dk_vals[k] = static_cast<const int64_t*>(col->data);
      dk_nulls[k] = col->HasNulls() ? col->null_bm : nullptr;
      key_bindings[k] = {
          .expr_index = JitInt64Kernels::StageGroupKeyBinding::kDirectInput,
          .root_index = 0U,
          .nullable = dk_nulls[k] != nullptr,
          .is_double = true,
          .row_source = rsrc};
      exp_key_types[k] = VT::kDouble;
    } else {
      return not_fused;
    }
  }

  std::array<StageAggBinding, kMaxReduceStageAggs> agg_bindings{};
  std::array<JitGroupAggSpec, kMaxReduceStageAggs> agg_specs{};
  std::array<uint8_t, kMaxReduceStageAggs> direct_agg_sources{};
  std::array<const int64_t*, kMaxReduceStageAggs> da_vals{};
  std::array<const uint64_t*, kMaxReduceStageAggs> da_nulls{};
  std::array<uint8_t, kMaxReduceStageAggs> agg_scales{};
  std::array<ValueType, kMaxReduceStageAggs> exp_agg_types{};
  using enum JitStageAggKind;
  for (size_t s = 0; s < width; ++s) {
    const size_t u = updates[s];
    const AggFieldLayout& f = sl.fields[s];
    const AT at = aggregates_[u]->GetType();
    JitGroupAggSpec spec{};
    spec.kind = f.kind;
    spec.meta_kind_byte = f.static_kind;
    spec.needs_count = f.has_count;
    spec.polymorphic = f.has_tag;
    if (agg_direct_slots_[u].is_count_star) {
      spec = {.kind = kCountStar, .needs_count = true};
      agg_bindings[s] = {.spec = spec,
                         .expr_index = StageAggBinding::kDirectInput,
                         .root_index = 0U};
      agg_specs[s] = spec;
      exp_agg_types[s] = VT::kInt64;
      continue;
    }
    if (plan.agg_root[s] == SIZE_MAX) {
      const auto* orig = origin_of(*agg_direct_slots_[u].child_slot);
      if (orig == nullptr) return not_fused;
      const TileColumnView* col = nullptr;
      ASSIGN_OR_RETURN(
          bool, cok,
          get_flat_col(orig->from_leaf, orig->dim_idx, orig->col_idx, &col));
      if (!cok || col->phys_type.kind == PhysTypeKind::kNull ||
          f.static_kind == CompactState::kKindUInt64) {
        return not_fused;
      }
      direct_agg_sources[s] = orig->from_leaf
                                  ? uint8_t{0}
                                  : static_cast<uint8_t>(orig->dim_idx + 1U);
      if (at == AT::kCount) {
        spec.kind = kCountExpr;
        spec.nullable = col->HasNulls();
        spec.needs_count = true;
        da_nulls[s] = col->HasNulls() ? col->null_bm : nullptr;
        exp_agg_types[s] = VT::kInt64;
      } else if (col->IsUnsigned()) {
        return not_fused;
      } else if (f.has_scale || col->logical_type == VT::kNumeric) {
        if (col->logical_type != VT::kNumeric ||
            col->phys_type.kind != PhysTypeKind::kDec64 ||
            col->As<int64_t>() == nullptr || !f.has_tag || !f.has_scale ||
            !f.has_count || (at != AT::kSum && at != AT::kAvg) ||
            col->phys_type.scale > Numeric128::kMaxScale) {
          return not_fused;
        }
        spec = {.kind = kSumInt64,
                .meta_kind_byte = CompactState::kKindDec64,
                .nullable = col->HasNulls(),
                .needs_count = true,
                .polymorphic = true,
                .needs_scale = true};
        da_vals[s] = col->As<int64_t>();
        da_nulls[s] = col->HasNulls() ? col->null_bm : nullptr;
        agg_scales[s] = col->phys_type.scale;
        exp_agg_types[s] = VT::kNumeric;
      } else if (at == AT::kSum || at == AT::kAvg) {
        if (IsIntLikeType(col->logical_type)) {
          const int64_t* iptr = nullptr;
          ASSIGN_OR_RETURN(
              bool, iok,
              get_i64_ptr(orig->from_leaf, orig->col_idx, *col, &iptr));
          if (!iok) return not_fused;
          spec.kind = kSumInt64;
          spec.meta_kind_byte = CompactState::kKindInt64;
          spec.nullable = col->HasNulls();
          da_vals[s] = iptr;
          da_nulls[s] = col->HasNulls() ? col->null_bm : nullptr;
          exp_agg_types[s] = col->logical_type;
        } else if (col->phys_type.kind == PhysTypeKind::kF64 &&
                   col->logical_type == VT::kDouble && col->data != nullptr) {
          spec.kind = kSumDouble;
          spec.meta_kind_byte = CompactState::kKindDouble;
          spec.nullable = col->HasNulls();
          spec.lazy_exact_f64 = true;
          da_vals[s] = static_cast<const int64_t*>(col->data);
          da_nulls[s] = col->HasNulls() ? col->null_bm : nullptr;
          exp_agg_types[s] = VT::kDouble;
        } else {
          return not_fused;
        }
      } else if (at == AT::kMin || at == AT::kMax) {
        const bool is_min = (at == AT::kMin);
        if (col->logical_type == VT::kInt64 || col->logical_type == VT::kDate ||
            col->logical_type == VT::kTime) {
          const int64_t* iptr = nullptr;
          ASSIGN_OR_RETURN(
              bool, iok,
              get_i64_ptr(orig->from_leaf, orig->col_idx, *col, &iptr));
          if (!iok) return not_fused;
          spec.kind = is_min ? kMinInt64 : kMaxInt64;
          spec.meta_kind_byte = CompactState::IntExtremeKind(col->logical_type);
          spec.nullable = col->HasNulls();
          da_vals[s] = iptr;
          da_nulls[s] = col->HasNulls() ? col->null_bm : nullptr;
          exp_agg_types[s] = col->logical_type;
        } else if (col->phys_type.kind == PhysTypeKind::kF64 &&
                   col->logical_type == VT::kDouble && col->data != nullptr) {
          spec.kind = is_min ? kMinDouble : kMaxDouble;
          spec.meta_kind_byte = CompactState::kKindDouble;
          spec.nullable = col->HasNulls();
          da_vals[s] = static_cast<const int64_t*>(col->data);
          da_nulls[s] = col->HasNulls() ? col->null_bm : nullptr;
          exp_agg_types[s] = VT::kDouble;
        } else {
          return not_fused;
        }
      } else {
        return not_fused;
      }
      agg_bindings[s] = {.spec = spec,
                         .expr_index = StageAggBinding::kDirectInput,
                         .root_index = 0U};
      agg_specs[s] = spec;
      continue;
    }
    uint32_t rid = 0;
    if (!root_info0(plan.agg_root[s], &rid)) return not_fused;
    const ValueType vt = ep0->code[rid].type;
    if (f.has_scale || vt == VT::kNumeric) return not_fused;
    if (at == AT::kCount) {
      spec.kind = kCountExpr;
      spec.nullable = true;
      spec.needs_count = true;
      exp_agg_types[s] = VT::kInt64;
    } else if (at == AT::kSum || at == AT::kAvg) {
      if (vt == VT::kInt64 || vt == VT::kDate) {
        spec.kind = kSumInt64;
        spec.meta_kind_byte = CompactState::kKindInt64;
        spec.nullable = true;
        exp_agg_types[s] = vt;
      } else if (vt == VT::kDouble) {
        spec.kind = kSumDouble;
        spec.meta_kind_byte = CompactState::kKindDouble;
        spec.nullable = true;
        spec.lazy_exact_f64 = true;
        exp_agg_types[s] = VT::kDouble;
      } else {
        return not_fused;
      }
    } else if (at == AT::kMin || at == AT::kMax) {
      const bool is_min = (at == AT::kMin);
      if (vt == VT::kInt64 || vt == VT::kDate || vt == VT::kTime) {
        spec.kind = is_min ? kMinInt64 : kMaxInt64;
        spec.meta_kind_byte = CompactState::IntExtremeKind(vt);
        spec.nullable = true;
        exp_agg_types[s] = vt;
      } else if (vt == VT::kDouble) {
        spec.kind = is_min ? kMinDouble : kMaxDouble;
        spec.meta_kind_byte = CompactState::kKindDouble;
        spec.nullable = true;
        exp_agg_types[s] = VT::kDouble;
      } else {
        return not_fused;
      }
    } else {
      return not_fused;
    }
    agg_bindings[s] = {.spec = spec,
                       .expr_index = 0U,
                       .root_index = static_cast<uint32_t>(plan.agg_root[s])};
    agg_specs[s] = spec;
  }
  if (AggStateLayout::Build({agg_specs.data(), width}) != sl) return not_fused;
  plan.star_seen.store(true, std::memory_order_release);

  if (!fused_map_rows_) {
    fused_map_rows_ = std::make_shared<std::atomic<size_t>>(0);
  }
  const bool reached =
      R4bGate::ObserveRows(*fused_map_rows_, n, batch_threshold_);
  const std::span<const JitInt64Kernels::StageGroupKeyBinding> kb_span(
      key_bindings.data(), ng);
  const std::span<const StageAggBinding> ab_span(agg_bindings.data(), width);
  const std::span<const JitInt64Kernels::StarProbeStepSpec> ss_span(
      star_specs.data(), K);
  const std::span<const uint8_t> ecs_span(expr_col_sources);
  const std::span<const uint8_t> das_span(direct_agg_sources.data(), width);
  std::shared_ptr<JitInt64Kernels> active_kernel;
  {
    std::scoped_lock lk(plan.mu);
    const bool same =
        std::ranges::equal(plan.cached_keys, kb_span) &&
        std::ranges::equal(plan.cached_aggs, ab_span) &&
        plan.cached_decimals.empty() &&
        std::ranges::equal(plan.cached_star_steps, ss_span) &&
        std::ranges::equal(plan.cached_expr_col_sources, ecs_span) &&
        std::ranges::equal(plan.cached_direct_agg_sources, das_span);
    if (!same) {
      plan.cached_keys.assign(kb_span.begin(), kb_span.end());
      plan.cached_aggs.assign(ab_span.begin(), ab_span.end());
      plan.cached_decimals.clear();
      plan.cached_star_steps.assign(ss_span.begin(), ss_span.end());
      plan.cached_expr_col_sources.assign(ecs_span.begin(), ecs_span.end());
      plan.cached_direct_agg_sources.assign(das_span.begin(), das_span.end());
      plan.kernel.reset();
      plan.attempted = false;
      plan.lookup_done = false;
    }
    if (!plan.kernel && !plan.attempted) {
      if (reached) {
        plan.attempted = true;
        auto compiled = JitInt64Kernels::CompileFusedGroupedAggStage(
            kb_span, ab_span, expr_progs, {}, {}, ss_span, ecs_span, das_span);
        if (ctx != nullptr) ctx->JitSink().RecordIfFresh(compiled);
        if (compiled) {
          plan.kernel = std::make_shared<JitInt64Kernels>(std::move(*compiled));
        }
      } else if (!plan.lookup_done) {
        plan.lookup_done = true;
        if (auto cached = JitInt64Kernels::LookupFusedGroupedAggStage(
                kb_span, ab_span, expr_progs, {}, {}, ss_span, ecs_span,
                das_span)) {
          plan.kernel = std::make_shared<JitInt64Kernels>(std::move(*cached));
          plan.attempted = true;
        }
      }
    }
    if (plan.kernel) active_kernel = plan.kernel;
  }
  if (!active_kernel) return not_fused;

  std::fill_n(out_step_hits.data(), K, uint64_t{0});
  std::fill_n(out_step_null_rej.data(), K, uint64_t{0});
  auto phys_at = [&](size_t idx) noexcept -> uint32_t {
    return view.leaf_row_map != nullptr ? view.leaf_row_map[idx]
                                        : static_cast<uint32_t>(idx);
  };
  auto materialize_and_consume = [&](const uint32_t* fact_logical, size_t cnt,
                                     bool suppress_jit, bool add_stats,
                                     size_t* out_matched) -> Status {
    *out_matched = 0;
    if (cnt == 0) return Status::kSuccess;
    std::array<uint32_t, kDefaultVectorSize> cur_phys{};
    for (size_t p = 0; p < cnt; ++p) cur_phys[p] = phys_at(fact_logical[p]);
    std::array<uint16_t, kDefaultVectorSize> active_fact{};
    std::array<uint16_t, kDefaultVectorSize> surv_pos{};
    std::vector<std::array<uint32_t, kDefaultVectorSize>> dim_rows(K);
    size_t active_n = cnt;
    for (size_t k = 0; k < K && active_n > 0; ++k) {
      const auto& st = view.steps[k];
      const uint32_t* rmap =
          st.key_from_leaf ? cur_phys.data() : dim_rows[st.key_dim_idx].data();
      const uint16_t* ain =
          (st.key_from_leaf && k > 0) ? active_fact.data() : nullptr;
      if (add_stats && star_rt[k].key_nulls != nullptr) {
        uint64_t nr = 0;
        for (size_t p = 0; p < active_n; ++p) {
          const size_t li = ain != nullptr ? ain[p] : p;
          const uint32_t pi = rmap[li];
          if (((star_rt[k].key_nulls[pi >> 6U] >> (pi & 63U)) & 1ULL) != 0ULL) {
            ++nr;
          }
        }
        out_step_null_rej[k] += nr;
      }
      uint16_t* osurv = (k == 0) ? active_fact.data() : surv_pos.data();
      uint32_t* obuild =
          (!st.is_semi && !st.is_anti) ? dim_rows[k].data() : nullptr;
      const size_t new_n = ProbeStarStepTierC0(
          st.layout, st.table_ptr, st.param0, st.param1, st.entries_ptr,
          star_rt[k].keys, star_rt[k].key_nulls, rmap, ain, active_n,
          st.is_anti, osurv, obuild);
      if (add_stats) out_step_hits[k] += static_cast<uint64_t>(new_n);
      if (new_n == 0) {
        active_n = 0;
        break;
      }
      if (k > 0 && new_n < active_n) {
        for (size_t j = 0; j < new_n; ++j) {
          active_fact[j] = active_fact[surv_pos[j]];
        }
        for (size_t d = 0; d < k; ++d) {
          if (view.steps[d].is_semi || view.steps[d].is_anti) continue;
          for (size_t j = 0; j < new_n; ++j) {
            dim_rows[d][j] = dim_rows[d][surv_pos[j]];
          }
        }
      }
      active_n = new_n;
    }
    if (active_n == 0) return Status::kSuccess;
    std::array<uint32_t, kDefaultVectorSize> leaf_phys{};
    for (size_t j = 0; j < active_n; ++j) {
      leaf_phys[j] = cur_phys[active_fact[j]];
    }
    TileArena sub_arena = MakePipelineWireArena();
    std::vector<TileColumnView> cols;
    cols.reserve(in_w);
    std::array<bool, JitInt64Kernels::kMaxFusedStarSteps> pinned_dim{};
    bool used_leaf = false;
    for (size_t c = 0; c < in_w; ++c) {
      const auto* orig = origin_of(c);
      if (orig->from_leaf) {
        used_leaf = true;
        const TileColumnView& sc = leaf.Col(orig->col_idx);
        ASSIGN_OR_RETURN(
            TileColumnView, flat,
            TileView::FlattenColumn(sc, leaf_phys.data(),
                                    static_cast<uint32_t>(active_n), sub_arena,
                                    /*copy_strings=*/false, sc.repr.alias_set));
        cols.push_back(flat);
      } else {
        const TileView& bt = *view.steps[orig->dim_idx].build_tile;
        const TileColumnView& sc = bt.Col(orig->col_idx);
        const bool copy_s = bt.Pins().empty();
        ASSIGN_OR_RETURN(
            TileColumnView, flat,
            TileView::FlattenColumn(sc, dim_rows[orig->dim_idx].data(),
                                    static_cast<uint32_t>(active_n), sub_arena,
                                    copy_s, sc.repr.alias_set));
        cols.push_back(flat);
        if (!copy_s) pinned_dim[orig->dim_idx] = true;
      }
    }
    TileView dense_sub;
    dense_sub.SetColumns(static_cast<uint32_t>(active_n), std::move(cols));
    if (used_leaf) {
      for (const BufferPin& pin : leaf.Pins()) dense_sub.AddPin(pin);
    }
    for (size_t d = 0; d < K; ++d) {
      if (!pinned_dim[d]) continue;
      for (const BufferPin& pin : view.steps[d].build_tile->Pins()) {
        dense_sub.AddPin(pin);
      }
    }
    const size_t saved_thresh = batch_threshold_;
    const bool saved_drain = in_fused_map_drain_;
    if (suppress_jit) batch_threshold_ = SIZE_MAX;
    in_fused_map_drain_ = true;
    const ScopeExit restore([&]() noexcept {
      batch_threshold_ = saved_thresh;
      in_fused_map_drain_ = saved_drain;
    });
    ChildBatch sub_children;
    sub_children.BeginChunk();
    const ScopeExit end_sub([&]() noexcept { sub_children.EndChunk(ctx); });
    bool sub_handled = false;
    RETURN_IF_FAIL(TryConsumeCompactChunk(ctx, dense_sub, active_n,
                                          /*always_spill=*/false, &sub_handled,
                                          sub_children));
    if (!sub_handled) {
      total_input_rows_ -= active_n;
      RETURN_IF_FAIL(ConsumeTile(ctx, 0, dense_sub));
    }
    *out_matched = active_n;
    return Status::kSuccess;
  };

  size_t start = 0;
  size_t total_matched = 0;
  if (compact_->Empty()) {
    const size_t seed_n = std::min<size_t>(n, 64U);
    std::array<uint32_t, 64> seed_log{};
    for (size_t i = 0; i < seed_n; ++i) seed_log[i] = static_cast<uint32_t>(i);
    size_t seed_matched = 0;
    RETURN_IF_FAIL(materialize_and_consume(seed_log.data(), seed_n,
                                           /*suppress_jit=*/true,
                                           /*add_stats=*/true, &seed_matched));
    start = seed_n;
    total_matched += seed_matched;
  }
  auto finish_consumed = [&]() -> StatusOr<std::optional<size_t>> {
    const size_t prev_b = total_input_rows_ >> 12;
    total_input_rows_ += total_matched;
    if ((total_input_rows_ >> 12) != prev_b) {
      RETURN_IF_FAIL(CheckOocCancel(ctx));
    }
    return std::optional<size_t>{total_matched};
  };
  if (start >= n) return finish_consumed();
  auto bail_or_drain = [&]() -> StatusOr<std::optional<size_t>> {
    if (start == 0) {
      std::fill_n(out_step_hits.data(), K, uint64_t{0});
      std::fill_n(out_step_null_rej.data(), K, uint64_t{0});
      return not_fused;
    }
    const size_t rem = n - start;
    std::array<uint32_t, kDefaultVectorSize> rem_log{};
    for (size_t i = 0; i < rem; ++i) {
      rem_log[i] = static_cast<uint32_t>(start + i);
    }
    size_t rem_matched = 0;
    RETURN_IF_FAIL(materialize_and_consume(rem_log.data(), rem,
                                           /*suppress_jit=*/rem <= 64U,
                                           /*add_stats=*/true, &rem_matched));
    total_matched += rem_matched;
    return finish_consumed();
  };

  if (compact_active_ && compact_ != nullptr && !compact_->Empty() &&
      compact_->dense_active && ng == 2U && compact_->num_groups <= 256U &&
      !compact_->has_varchar_key && !partition_.Partitioned()) {
    const size_t hash_bytes =
        CompactState::HashCapacityForGroups(compact_->num_groups) *
        CompactState::kBucketEntryBytes;
    const size_t dense_bytes =
        compact_->dense_gids.size() * CompactState::kDenseSlotBytes;
    const size_t net_add =
        hash_bytes > dense_bytes ? (hash_bytes - dense_bytes) : 0;
    const size_t excess =
        dense_bytes > hash_bytes ? (dense_bytes - hash_bytes) : 0;
    const bool budget_ok = net_add == 0 || budget_bytes_ == 0 ||
                           !WillAddExceed(mem_bytes_, net_add, budget_bytes_);
    const bool reserved =
        budget_ok && (!grant_cache_.has_value() || net_add == 0 ||
                      grant_cache_->Reserve(net_add));
    if (reserved) {
      RETURN_IF_FAIL(RunAllocSafeWithRollback(
          [&]() -> Status {
            compact_->DemoteDenseToHash(0);
            return Status::kSuccess;
          },
          [&]() noexcept {
            if (net_add > 0 && grant_cache_.has_value()) {
              grant_cache_->Release(net_add);
            }
          }));
      if (excess > 0) {
        ReleaseMemBytes(std::min(mem_bytes_, excess));
        if (grant_cache_.has_value()) {
          grant_cache_->Release(std::min(excess, grant_cache_->HeldBytes()));
        }
      } else if (net_add > 0) {
        ChargeMemBytes(net_add);
        ObserveOocPeakMemory(mem_bytes_, &last_reported_peak_bytes_);
      }
    }
  }
  if (!compact_active_ || compact_ == nullptr || compact_->Empty() ||
      compact_->num_groups > 256U || compact_->has_varchar_key ||
      partition_.Partitioned() ||
      (!compact_->dense_active && compact_->buckets.empty()) ||
      (compact_->dense_active && (ng != 1U || key_bindings[0].is_double))) {
    return bail_or_drain();
  }
  for (size_t k = 0; k < ng; ++k) {
    if (compact_->key_types[k] != VT::kNull &&
        compact_->key_types[k] != exp_key_types[k]) {
      return bail_or_drain();
    }
  }
  for (size_t s = 0; s < width; ++s) {
    const size_t u = updates[s];
    if (agg_specs[s].kind != kCountStar && agg_specs[s].kind != kCountExpr &&
        compact_->agg_expected_types[u] != VT::kNull &&
        compact_->agg_expected_types[u] != exp_agg_types[s]) {
      return bail_or_drain();
    }
  }
  std::array<uint32_t, kDefaultVectorSize> run_sel{};
  const uint32_t* eff_sel = view.leaf_row_map;
  const size_t run_n = n - start;
  if (start > 0) {
    for (size_t i = 0; i < run_n; ++i) run_sel[i] = phys_at(start + i);
    eff_sel = run_sel.data();
  }
  std::array<uint16_t, 64> miss_rows{};
  uint32_t miss_count = 0;
  std::array<uint64_t, JitInt64Kernels::kMaxFusedStarSteps> jit_hits{};
  std::array<uint64_t, JitInt64Kernels::kMaxFusedStarSteps> jit_nrej{};
  JitInt64Kernels::FusedGroupedAggArgs args{};
  args.expr_inputs = plan.has_exprs ? &expr_in_ptr : nullptr;
  args.expr_literals = plan.has_exprs ? &expr_lit_ptr : nullptr;
  args.direct_key_vals = dk_vals.data();
  args.direct_key_nulls = dk_nulls.data();
  args.direct_agg_vals = da_vals.data();
  args.direct_agg_nulls = da_nulls.data();
  args.agg_col_scales = agg_scales.data();
  args.selection = eff_sel;
  args.is_dense = compact_->dense_active;
  if (args.is_dense) {
    args.dense_gids = compact_->dense_gids.data();
    args.dense_base = compact_->dense_base;
    args.dense_span = compact_->dense_gids.size();
    args.dense_null_gid = compact_->dense_null_gid;
  } else {
    args.buckets = compact_->buckets.data();
    args.bucket_mask = compact_->buckets.size() - 1U;
    args.stored_keys = compact_->keys.data();
    args.stored_key_nulls = compact_->key_nulls.data();
  }
  args.miss_rows = miss_rows.data();
  args.miss_cap = static_cast<uint32_t>(miss_rows.size());
  args.miss_count = &miss_count;
  args.state_buf = compact_->GroupPtr(0);
  args.num_groups = compact_->num_groups;
  args.count = run_n;
  args.star_steps = star_rt.data();
  args.num_star_steps = K;
  args.out_step_hits = jit_hits.data();
  args.out_step_null_rej = jit_nrej.data();
  auto alloc_exact = [](void* raw, size_t need,
                        ExactF64Sum** out) noexcept -> bool {
    auto* self = static_cast<OocGroupAggSink*>(raw);
    auto& sums = self->compact_->sums;
    const size_t before = sums.size();
    const size_t actual = before + self->compact_->wide_numerics.size();
    if (need > std::numeric_limits<size_t>::max() - actual) return false;
    const size_t after = actual + need;
    size_t delta = 0;
    if (after > self->charged_sum_slots_) {
      const size_t extra = after - self->charged_sum_slots_;
      if (extra > std::numeric_limits<size_t>::max() / kSumStorageBytes) {
        return false;
      }
      delta = extra * kSumStorageBytes;
      if (WouldExceedGroupBudget(
              self->compact_->Size(), self->mem_bytes_, self->budget_bytes_,
              self->partition_.Partitioned(), self->partition_.Shared(),
              self->partition_.TotalWith(self->mem_bytes_),
              self->partition_.Limit(), delta)) {
        return false;
      }
      if (self->grant_cache_.has_value() &&
          !self->grant_cache_->Reserve(delta)) {
        return false;
      }
    }
    try {
      for (size_t i = 0; i < need; ++i) out[i] = &sums.emplace_back();
    } catch (const std::bad_alloc&) {
      while (sums.size() > before) sums.pop_back();
      if (delta > 0 && self->grant_cache_.has_value()) {
        self->grant_cache_->Release(delta);
      }
      return false;
    }
    if (delta > 0) {
      self->ChargeMemBytes(delta);
      self->charged_sum_slots_ = after;
      if (!self->partition_.Partitioned()) {
        ObserveOocPeakMemory(self->mem_bytes_,
                             &self->last_reported_peak_bytes_);
      }
    }
    return true;
  };
  args.alloc_exact_sums = alloc_exact;
  args.alloc_exact_sums_ctx = this;
  const size_t done = active_kernel->RunFusedGroupedAggStage(args);
  if (done == SIZE_MAX) return Status::kMemoryLimitExceeded;
  if (done == 0) {
    if (fused_star_consecutive_bailouts_ < kMaxConsecutiveFusedBailouts) {
      ++fused_star_consecutive_bailouts_;
    }
    return bail_or_drain();
  }
  fused_star_consecutive_bailouts_ = 0;
  if (surrogate_active_) ReleaseSurrogateState();
  for (size_t k = 0; k < ng; ++k) {
    if (compact_->key_types[k] == VT::kNull) {
      compact_->key_types[k] = exp_key_types[k];
    }
  }
  for (size_t s = 0; s < width; ++s) {
    const size_t u = updates[s];
    if (agg_specs[s].kind != kCountStar && agg_specs[s].kind != kCountExpr &&
        compact_->agg_expected_types[u] == VT::kNull) {
      compact_->agg_expected_types[u] = exp_agg_types[s];
    }
  }
  for (size_t k = 0; k < K; ++k) {
    out_step_hits[k] += jit_hits[k];
    out_step_null_rej[k] += jit_nrej[k];
  }
  total_matched += static_cast<size_t>(jit_hits[K - 1U]);
  ++group_agg_jit_batches_;
  ++fused_star_group_agg_batches_;
  if (miss_count > 0) {
    std::array<uint32_t, 64> miss_log{};
    for (uint32_t m = 0; m < miss_count; ++m) {
      miss_log[m] =
          static_cast<uint32_t>(start + static_cast<size_t>(miss_rows[m]));
    }
    size_t miss_matched = 0;
    RETURN_IF_FAIL(materialize_and_consume(miss_log.data(), miss_count,
                                           /*suppress_jit=*/true,
                                           /*add_stats=*/false, &miss_matched));
  }
  return finish_consumed();
}

Status OocGroupAggSink::TryRunFusedMapGroupAgg(PipelineContext* ctx,
                                               const TileView& input,
                                               bool always_spill,
                                               bool* handled) {
  *handled = false;
  constexpr uint8_t kMaxConsecutiveFusedBailouts = 2;
  if (in_fused_map_drain_ ||
      fused_map_consecutive_bailouts_ >= kMaxConsecutiveFusedBailouts ||
      !compact_active_ || compact_ == nullptr || !all_combinable_ ||
      always_spill || partition_.Partitioned() ||
      (ctx != nullptr && ctx->grant.SpillRequested()) || surrogate_active_ ||
      group_join_active_ || !JitInt64Kernels::Available() ||
      batch_threshold_ == SIZE_MAX || !StageEvalEnabled() ||
      compact_->has_varchar_key) {
    return Status::kSuccess;
  }
  const size_t ng = compact_->ng;
  const auto& updates = compact_->layout.updates;
  const size_t width = updates.size();
  const size_t n = input.Size();
  const AggStateLayout& sl = compact_->state_layout;
  if (ng == 0 || ng > JitInt64Kernels::kMaxFusedGroupKeys || width == 0 ||
      width > kMaxReduceStageAggs || sl.fields.size() != width || n == 0 ||
      n > kDefaultVectorSize || !TileHasLayout(input, input_schema_)) {
    return Status::kSuccess;
  }
  if (!fused_map_plan_) fused_map_plan_ = std::make_shared<FusedMapPlan>();
  FusedMapPlan& plan = *fused_map_plan_;
  if (plan.star_seen.load(std::memory_order_acquire)) return Status::kSuccess;
  EnsureFusedMapPlan(plan, ng, updates, sl);
  if (!plan.eligible || !plan.has_exprs) return Status::kSuccess;

  const bool use_dag = plan.merged_dag.has_value();
  const size_t num_frames = use_dag ? 1U : plan.exprs.size();
  auto frame_at = [&](size_t i) -> const Child& {
    return use_dag ? *plan.merged_dag : plan.exprs[i];
  };
  std::vector<const LambScalar*> expr_progs(num_frames, nullptr);
  std::vector<std::vector<LambScalar::Input>> expr_views(num_frames);
  std::vector<std::vector<LambScalar::DecimalInput>> expr_decs;
  std::vector<std::span<const LambScalar::DecimalInput>> expr_dec_spans;
  if (plan.has_numeric) {
    expr_decs.resize(num_frames);
    expr_dec_spans.resize(num_frames);
  }
  std::vector<const LambScalar::Input*> expr_in_ptrs(num_frames, nullptr);
  std::vector<const int64_t*> expr_lit_ptrs(num_frames, nullptr);
  for (size_t i = 0; i < num_frames; ++i) {
    const Child& ch = frame_at(i);
    if (!BindStageInputs(input, ch.stage, expr_views[i],
                         plan.has_numeric ? &expr_decs[i] : nullptr)) {
      return Status::kSuccess;
    }
    expr_progs[i] = &ch.stage.program;
    expr_in_ptrs[i] = expr_views[i].data();
    expr_lit_ptrs[i] = ch.literals.data();
    if (plan.has_numeric) expr_dec_spans[i] = expr_decs[i];
  }
  auto root_info = [&](size_t r, uint32_t* eidx, uint32_t* ridx,
                       const LambScalar** prog, uint32_t* rid) -> bool {
    *eidx = use_dag ? 0U : static_cast<uint32_t>(r);
    *ridx = use_dag ? static_cast<uint32_t>(r) : 0U;
    if (*eidx >= num_frames) return false;
    const LambScalar& ep = *expr_progs[*eidx];
    const size_t nroots = ep.outputs.empty() ? 1U : ep.outputs.size();
    if (*ridx >= nroots || ep.code.empty()) return false;
    *prog = &ep;
    *rid = ep.outputs.empty() ? static_cast<uint32_t>(ep.code.size() - 1U)
                              : ep.outputs[*ridx];
    return true;
  };

  TileArena flatten_arena = MakePipelineWireArena();
  const size_t phys_n = input.PhysicalSize();
  std::array<JitInt64Kernels::StageGroupKeyBinding,
             JitInt64Kernels::kMaxFusedGroupKeys>
      key_bindings{};
  std::array<const int64_t*, JitInt64Kernels::kMaxFusedGroupKeys> dk_vals{};
  std::array<const uint64_t*, JitInt64Kernels::kMaxFusedGroupKeys> dk_nulls{};
  std::array<ValueType, JitInt64Kernels::kMaxFusedGroupKeys> exp_key_types{};
  for (size_t k = 0; k < ng; ++k) {
    if (plan.key_root[k] != SIZE_MAX) {
      uint32_t ei = 0, ri = 0, rid = 0;
      const LambScalar* ep = nullptr;
      if (!root_info(plan.key_root[k], &ei, &ri, &ep, &rid)) {
        return Status::kSuccess;
      }
      const ValueType vt = ep->code[rid].type;
      const bool is_dbl = (vt == VT::kDouble);
      if (!is_dbl && !IsIntLikeType(vt)) return Status::kSuccess;
      key_bindings[k] = {.expr_index = ei,
                         .root_index = ri,
                         .nullable = true,
                         .is_double = is_dbl};
      exp_key_types[k] = vt;
      continue;
    }
    const slot_t slot = *group_key_slots_[k];
    if (slot >= input.ColumnCount()) return Status::kSuccess;
    const TileColumnView& col = input.Col(slot);
    if (col.is_heterogeneous || col.is_json || col.phys_rows != phys_n ||
        col.IsAllNull() || col.logical_type == VT::kNull) {
      return Status::kSuccess;
    }
    const ValueType vt = col.logical_type;
    if (IsIntLikeType(vt) && !col.IsUnsigned() &&
        tile_detail::IsIntLikePhysKind(col.phys_type.kind)) {
      if (col.encoding == TileEncoding::kFlat &&
          col.phys_type.kind == PhysTypeKind::kI64) {
        dk_vals[k] = col.As<int64_t>();
        dk_nulls[k] = col.HasNulls() ? col.null_bm : nullptr;
      } else {
        ASSIGN_OR_RETURN(
            TileColumnView, flat,
            TileView::FlattenColumn(col, nullptr, phys_n, flatten_arena,
                                    /*copy_strings=*/false));
        ASSIGN_OR_RETURN(const int64_t*, widened,
                         WidenIntTileColumn(flat, flatten_arena));
        dk_vals[k] = widened;
        dk_nulls[k] = flat.HasNulls() ? flat.null_bm : nullptr;
      }
      key_bindings[k] = {
          .expr_index = JitInt64Kernels::StageGroupKeyBinding::kDirectInput,
          .root_index = 0,
          .nullable = dk_nulls[k] != nullptr,
          .is_double = false};
      exp_key_types[k] = vt;
    } else if (vt == VT::kDouble && col.phys_type.kind == PhysTypeKind::kF64) {
      if (col.encoding == TileEncoding::kFlat) {
        dk_vals[k] = static_cast<const int64_t*>(col.data);
        dk_nulls[k] = col.HasNulls() ? col.null_bm : nullptr;
      } else {
        ASSIGN_OR_RETURN(
            TileColumnView, flat,
            TileView::FlattenColumn(col, nullptr, phys_n, flatten_arena,
                                    /*copy_strings=*/false));
        dk_vals[k] = static_cast<const int64_t*>(flat.data);
        dk_nulls[k] = flat.HasNulls() ? flat.null_bm : nullptr;
      }
      key_bindings[k] = {
          .expr_index = JitInt64Kernels::StageGroupKeyBinding::kDirectInput,
          .root_index = 0,
          .nullable = dk_nulls[k] != nullptr,
          .is_double = true};
      exp_key_types[k] = VT::kDouble;
    } else {
      return Status::kSuccess;
    }
    if (dk_vals[k] == nullptr) return Status::kSuccess;
  }

  std::array<StageAggBinding, kMaxReduceStageAggs> agg_bindings{};
  std::array<JitGroupAggSpec, kMaxReduceStageAggs> agg_specs{};
  std::array<const int64_t*, kMaxReduceStageAggs> da_vals{};
  std::array<const uint64_t*, kMaxReduceStageAggs> da_nulls{};
  std::array<uint8_t, kMaxReduceStageAggs> agg_scales{};
  std::array<ValueType, kMaxReduceStageAggs> exp_agg_types{};
  using enum JitStageAggKind;
  for (size_t s = 0; s < width; ++s) {
    const size_t u = updates[s];
    const AggFieldLayout& f = sl.fields[s];
    const AT at = aggregates_[u]->GetType();
    JitGroupAggSpec spec{};
    spec.kind = f.kind;
    spec.meta_kind_byte = f.static_kind;
    spec.needs_count = f.has_count;
    spec.polymorphic = f.has_tag;
    if (agg_direct_slots_[u].is_count_star) {
      spec = {.kind = kCountStar, .needs_count = true};
      agg_bindings[s] = {.spec = spec,
                         .expr_index = StageAggBinding::kDirectInput,
                         .root_index = 0};
      agg_specs[s] = spec;
      exp_agg_types[s] = VT::kInt64;
      continue;
    }
    if (plan.agg_root[s] == SIZE_MAX) {
      const slot_t cslot = *agg_direct_slots_[u].child_slot;
      if (cslot >= input.ColumnCount()) return Status::kSuccess;
      const TileColumnView& col = input.Col(cslot);
      if (col.is_heterogeneous || col.IsAllNull() ||
          col.logical_type == VT::kNull ||
          col.phys_type.kind == PhysTypeKind::kNull ||
          f.static_kind == CompactState::kKindUInt64) {
        return Status::kSuccess;
      }
      if (at == AT::kCount) {
        if (col.encoding == TileEncoding::kRle ||
            col.encoding == TileEncoding::kConst ||
            col.encoding == TileEncoding::kRowRef) {
          return Status::kSuccess;
        }
        spec.kind = kCountExpr;
        spec.nullable = col.HasNulls();
        spec.needs_count = true;
        da_nulls[s] = col.HasNulls() ? col.null_bm : nullptr;
        exp_agg_types[s] = VT::kInt64;
      } else if (col.IsUnsigned()) {
        return Status::kSuccess;
      } else if (f.has_scale || col.logical_type == VT::kNumeric) {
        if (col.logical_type != VT::kNumeric ||
            col.encoding != TileEncoding::kFlat ||
            col.phys_type.kind != PhysTypeKind::kDec64 ||
            col.As<int64_t>() == nullptr || !f.has_tag || !f.has_scale ||
            !f.has_count || (at != AT::kSum && at != AT::kAvg) ||
            col.phys_type.scale > Numeric128::kMaxScale) {
          return Status::kSuccess;
        }
        spec = {.kind = kSumInt64,
                .meta_kind_byte = CompactState::kKindDec64,
                .nullable = col.HasNulls(),
                .needs_count = true,
                .polymorphic = true,
                .needs_scale = true};
        da_vals[s] = col.As<int64_t>();
        da_nulls[s] = col.HasNulls() ? col.null_bm : nullptr;
        agg_scales[s] = col.phys_type.scale;
        exp_agg_types[s] = VT::kNumeric;
      } else if (at == AT::kSum || at == AT::kAvg) {
        if (col.encoding == TileEncoding::kFlat &&
            col.phys_type.kind == PhysTypeKind::kI64 &&
            col.As<int64_t>() != nullptr && IsIntLikeType(col.logical_type)) {
          spec.kind = kSumInt64;
          spec.meta_kind_byte = CompactState::kKindInt64;
          spec.nullable = col.HasNulls();
          da_vals[s] = col.As<int64_t>();
          da_nulls[s] = col.HasNulls() ? col.null_bm : nullptr;
          exp_agg_types[s] = col.logical_type;
        } else if (col.encoding == TileEncoding::kFlat &&
                   col.phys_type.kind == PhysTypeKind::kF64 &&
                   col.logical_type == VT::kDouble && col.data != nullptr) {
          spec.kind = kSumDouble;
          spec.meta_kind_byte = CompactState::kKindDouble;
          spec.nullable = col.HasNulls();
          spec.lazy_exact_f64 = true;
          da_vals[s] = static_cast<const int64_t*>(col.data);
          da_nulls[s] = col.HasNulls() ? col.null_bm : nullptr;
          exp_agg_types[s] = VT::kDouble;
        } else {
          return Status::kSuccess;
        }
      } else if (at == AT::kMin || at == AT::kMax) {
        const bool is_min = (at == AT::kMin);
        if (col.encoding == TileEncoding::kFlat &&
            col.phys_type.kind == PhysTypeKind::kI64 &&
            col.As<int64_t>() != nullptr &&
            (col.logical_type == VT::kInt64 || col.logical_type == VT::kDate ||
             col.logical_type == VT::kTime)) {
          spec.kind = is_min ? kMinInt64 : kMaxInt64;
          spec.meta_kind_byte = CompactState::IntExtremeKind(col.logical_type);
          spec.nullable = col.HasNulls();
          da_vals[s] = col.As<int64_t>();
          da_nulls[s] = col.HasNulls() ? col.null_bm : nullptr;
          exp_agg_types[s] = col.logical_type;
        } else if (col.encoding == TileEncoding::kFlat &&
                   col.phys_type.kind == PhysTypeKind::kF64 &&
                   col.logical_type == VT::kDouble && col.data != nullptr) {
          spec.kind = is_min ? kMinDouble : kMaxDouble;
          spec.meta_kind_byte = CompactState::kKindDouble;
          spec.nullable = col.HasNulls();
          da_vals[s] = static_cast<const int64_t*>(col.data);
          da_nulls[s] = col.HasNulls() ? col.null_bm : nullptr;
          exp_agg_types[s] = VT::kDouble;
        } else {
          return Status::kSuccess;
        }
      } else {
        return Status::kSuccess;
      }
      agg_bindings[s] = {.spec = spec,
                         .expr_index = StageAggBinding::kDirectInput,
                         .root_index = 0};
      agg_specs[s] = spec;
      continue;
    }
    uint32_t ei = 0, ri = 0, rid = 0;
    const LambScalar* ep = nullptr;
    if (!root_info(plan.agg_root[s], &ei, &ri, &ep, &rid)) {
      return Status::kSuccess;
    }
    const ValueType vt = ep->code[rid].type;
    if (f.has_scale || vt == VT::kNumeric) {
      if (vt != VT::kNumeric || !f.has_tag || !f.has_scale || !f.has_count ||
          (at != AT::kSum && at != AT::kAvg) || !plan.has_numeric) {
        return Status::kSuccess;
      }
      const auto sc = JitInt64Kernels::InferDec64OutputScale(
          *ep, rid, expr_dec_spans[ei], frame_at(ei).literals.words);
      if (!sc.has_value() || *sc > Numeric128::kMaxScale) {
        return Status::kSuccess;
      }
      spec = {.kind = kSumInt64,
              .meta_kind_byte = CompactState::kKindDec64,
              .nullable = true,
              .needs_count = true,
              .polymorphic = true,
              .needs_scale = true};
      agg_scales[s] = *sc;
      exp_agg_types[s] = VT::kNumeric;
    } else if (at == AT::kCount) {
      spec.kind = kCountExpr;
      spec.nullable = true;
      spec.needs_count = true;
      exp_agg_types[s] = VT::kInt64;
    } else if (at == AT::kSum || at == AT::kAvg) {
      if (vt == VT::kInt64 || vt == VT::kDate) {
        spec.kind = kSumInt64;
        spec.meta_kind_byte = CompactState::kKindInt64;
        spec.nullable = true;
        exp_agg_types[s] = vt;
      } else if (vt == VT::kDouble) {
        spec.kind = kSumDouble;
        spec.meta_kind_byte = CompactState::kKindDouble;
        spec.nullable = true;
        spec.lazy_exact_f64 = true;
        exp_agg_types[s] = VT::kDouble;
      } else {
        return Status::kSuccess;
      }
    } else if (at == AT::kMin || at == AT::kMax) {
      const bool is_min = (at == AT::kMin);
      if (vt == VT::kInt64 || vt == VT::kDate || vt == VT::kTime) {
        spec.kind = is_min ? kMinInt64 : kMaxInt64;
        spec.meta_kind_byte = CompactState::IntExtremeKind(vt);
        spec.nullable = true;
        exp_agg_types[s] = vt;
      } else if (vt == VT::kDouble) {
        spec.kind = is_min ? kMinDouble : kMaxDouble;
        spec.meta_kind_byte = CompactState::kKindDouble;
        spec.nullable = true;
        exp_agg_types[s] = VT::kDouble;
      } else {
        return Status::kSuccess;
      }
    } else {
      return Status::kSuccess;
    }
    agg_bindings[s] = {.spec = spec, .expr_index = ei, .root_index = ri};
    agg_specs[s] = spec;
  }
  const AggStateLayout built_sl =
      AggStateLayout::Build({agg_specs.data(), width});
  if (built_sl != sl) return Status::kSuccess;

  if (!fused_map_rows_) {
    fused_map_rows_ = std::make_shared<std::atomic<size_t>>(0);
  }
  const bool reached =
      R4bGate::ObserveRows(*fused_map_rows_, n, batch_threshold_);
  const std::span<const JitInt64Kernels::StageGroupKeyBinding> kb_span(
      key_bindings.data(), ng);
  const std::span<const StageAggBinding> ab_span(agg_bindings.data(), width);
  std::shared_ptr<JitInt64Kernels> active_kernel;
  std::shared_ptr<const MultiFrameGuardedKernel> pinned_guarded;
  const JitInt64Kernels* run_kernel = nullptr;
  {
    std::scoped_lock lk(plan.mu);
    const bool same = std::ranges::equal(plan.cached_keys, kb_span) &&
                      std::ranges::equal(plan.cached_aggs, ab_span) &&
                      plan.cached_decimals == expr_decs &&
                      plan.cached_star_steps.empty() &&
                      plan.cached_expr_col_sources.empty() &&
                      plan.cached_direct_agg_sources.empty();
    if (!same) {
      plan.cached_keys.assign(kb_span.begin(), kb_span.end());
      plan.cached_aggs.assign(ab_span.begin(), ab_span.end());
      plan.cached_decimals = expr_decs;
      plan.cached_star_steps.clear();
      plan.cached_expr_col_sources.clear();
      plan.cached_direct_agg_sources.clear();
      plan.kernel.reset();
      plan.attempted = false;
      plan.lookup_done = false;
      plan.guarded_kernel.reset();
      plan.guarded_attempted = false;
    }
    if (plan.has_exprs && !plan.has_numeric && !expr_progs.empty() &&
        TileHasZoneMaps(input) && batch_threshold_ != SIZE_MAX) {
      std::vector<std::span<const size_t>> f_ins;
      std::vector<std::span<const int64_t>> f_lits;
      f_ins.reserve(num_frames);
      f_lits.reserve(num_frames);
      for (size_t fi = 0; fi < num_frames; ++fi) {
        const Child& ch = frame_at(fi);
        f_ins.push_back(ch.stage.inputs);
        f_lits.push_back(ch.literals.words);
      }
      if (!plan.guarded_kernel && !plan.guarded_attempted && reached) {
        plan.guarded_attempted = true;
        std::vector<std::vector<ZoneMap>> zms(num_frames);
        std::vector<std::vector<Guard<const ZoneMap*>>> g_zms(num_frames);
        std::vector<GuardedStageKernel::FrameGuardSpec> specs(num_frames);
        std::vector<StageInputGuards> fg(num_frames);
        bool any_unlocked = false;
        for (size_t fi = 0; fi < num_frames; ++fi) {
          bool unlocked = false;
          (void)CollectFrameInputGuards(input, frame_at(fi),
                                        /*is_selection=*/false, &zms[fi],
                                        &g_zms[fi], &specs[fi], &fg[fi],
                                        &unlocked);
          any_unlocked |= unlocked;
        }
        if (any_unlocked) {
          auto gk = JitInt64Kernels::CompileFusedGroupedAggStage(
              kb_span, ab_span, expr_progs, expr_dec_spans, fg);
          if (gk) {
            if (ctx != nullptr) ctx->JitSink().RecordIfFresh(gk);
            plan.guarded_kernel = std::make_shared<MultiFrameGuardedKernel>(
                MultiFrameGuardedKernel{std::move(specs), std::move(*gk)});
          }
        }
      }
      if (plan.guarded_kernel &&
          BatchSatisfiesFrameGuards(input, f_ins, f_lits,
                                    plan.guarded_kernel->frames)) {
        pinned_guarded = plan.guarded_kernel;
        run_kernel = &pinned_guarded->kernel;
      }
    }
    if (run_kernel == nullptr) {
      if (!plan.kernel && !plan.attempted) {
        if (reached) {
          plan.attempted = true;
          auto compiled = JitInt64Kernels::CompileFusedGroupedAggStage(
              kb_span, ab_span, expr_progs, expr_dec_spans);
          if (ctx != nullptr) ctx->JitSink().RecordIfFresh(compiled);
          if (compiled) {
            plan.kernel =
                std::make_shared<JitInt64Kernels>(std::move(*compiled));
          }
        } else if (!plan.lookup_done) {
          plan.lookup_done = true;
          if (auto cached = JitInt64Kernels::LookupFusedGroupedAggStage(
                  kb_span, ab_span, expr_progs, expr_dec_spans)) {
            plan.kernel = std::make_shared<JitInt64Kernels>(std::move(*cached));
            plan.attempted = true;
          }
        }
      }
      if (plan.kernel) {
        active_kernel = plan.kernel;
        run_kernel = active_kernel.get();
      }
    }
  }
  if (run_kernel == nullptr) return Status::kSuccess;

  const uint32_t* in_sel =
      input.HasSelection() ? input.SelectionData() : nullptr;
  auto phys_at = [&](size_t idx) noexcept -> uint32_t {
    return in_sel != nullptr ? in_sel[idx] : static_cast<uint32_t>(idx);
  };
  auto drain_sub = [&](const uint32_t* phys, size_t cnt, bool suppress_jit,
                       bool* out_ok) -> Status {
    *out_ok = true;
    TileArena sub_arena = MakePipelineWireArena();
    TileView sub = input;
    sub.SetSelection(phys, static_cast<uint32_t>(cnt));
    TileView dense_sub;
    RETURN_IF_FAIL(sub.CompactInto(sub_arena, &dense_sub,
                                   /*copy_strings=*/false,
                                   /*preserve_dict=*/true));
    const size_t saved_thresh = batch_threshold_;
    const bool saved_drain = in_fused_map_drain_;
    if (suppress_jit) batch_threshold_ = SIZE_MAX;
    in_fused_map_drain_ = true;
    const ScopeExit restore([&]() noexcept {
      batch_threshold_ = saved_thresh;
      in_fused_map_drain_ = saved_drain;
    });
    ChildBatch sub_children;
    sub_children.BeginChunk();
    const ScopeExit end_sub([&]() noexcept { sub_children.EndChunk(ctx); });
    bool sub_handled = false;
    RETURN_IF_FAIL(TryConsumeCompactChunk(ctx, dense_sub, cnt, always_spill,
                                          &sub_handled, sub_children));
    *out_ok = sub_handled;
    return Status::kSuccess;
  };
  size_t start = 0;
  if (compact_->Empty()) {
    const size_t seed_n = std::min<size_t>(n, 32U);
    std::array<uint32_t, 32> seed_phys{};
    for (size_t i = 0; i < seed_n; ++i) seed_phys[i] = phys_at(i);
    bool seed_ok = false;
    RETURN_IF_FAIL(
        drain_sub(seed_phys.data(), seed_n, /*suppress_jit=*/true, &seed_ok));
    if (!seed_ok) return Status::kSuccess;
    start = seed_n;
    if (start >= n) {
      *handled = true;
      return Status::kSuccess;
    }
  }
  auto drain_rest = [&]() -> Status {
    const size_t rem = n - start;
    std::array<uint32_t, kDefaultVectorSize> rest_phys{};
    for (size_t i = 0; i < rem; ++i) rest_phys[i] = phys_at(start + i);
    bool ok = false;
    RETURN_IF_FAIL(
        drain_sub(rest_phys.data(), rem, /*suppress_jit=*/rem <= 64U, &ok));
    if (!ok) {
      TileView rest_sub = input;
      rest_sub.SetSelection(rest_phys.data(), static_cast<uint32_t>(rem));
      total_input_rows_ -= rem;
      const bool saved = in_fused_map_drain_;
      in_fused_map_drain_ = true;
      const ScopeExit restore([&]() noexcept { in_fused_map_drain_ = saved; });
      RETURN_IF_FAIL(ConsumeTile(ctx, 0, rest_sub));
    }
    *handled = true;
    return Status::kSuccess;
  };
  auto bail_or_drain = [&]() -> Status {
    return start > 0 ? drain_rest() : Status::kSuccess;
  };
  if (compact_active_ && compact_ != nullptr && !compact_->Empty() &&
      compact_->dense_active && ng == 2U && compact_->num_groups <= 256U &&
      !compact_->has_varchar_key && !partition_.Partitioned()) {
    const size_t hash_bytes =
        CompactState::HashCapacityForGroups(compact_->num_groups) *
        CompactState::kBucketEntryBytes;
    const size_t dense_bytes =
        compact_->dense_gids.size() * CompactState::kDenseSlotBytes;
    const size_t net_add =
        hash_bytes > dense_bytes ? (hash_bytes - dense_bytes) : 0;
    const size_t excess =
        dense_bytes > hash_bytes ? (dense_bytes - hash_bytes) : 0;
    const bool budget_ok = net_add == 0 || budget_bytes_ == 0 ||
                           !WillAddExceed(mem_bytes_, net_add, budget_bytes_);
    const bool reserved =
        budget_ok && (!grant_cache_.has_value() || net_add == 0 ||
                      grant_cache_->Reserve(net_add));
    if (reserved) {
      RETURN_IF_FAIL(RunAllocSafeWithRollback(
          [&]() -> Status {
            compact_->DemoteDenseToHash(0);
            return Status::kSuccess;
          },
          [&]() noexcept {
            if (net_add > 0 && grant_cache_.has_value()) {
              grant_cache_->Release(net_add);
            }
          }));
      if (excess > 0) {
        ReleaseMemBytes(std::min(mem_bytes_, excess));
        if (grant_cache_.has_value()) {
          grant_cache_->Release(std::min(excess, grant_cache_->HeldBytes()));
        }
      } else if (net_add > 0) {
        ChargeMemBytes(net_add);
        ObserveOocPeakMemory(mem_bytes_, &last_reported_peak_bytes_);
      }
    }
  }
  if (!compact_active_ || compact_ == nullptr || compact_->Empty() ||
      compact_->num_groups > 256U || compact_->has_varchar_key ||
      partition_.Partitioned() ||
      (!compact_->dense_active && compact_->buckets.empty()) ||
      (compact_->dense_active && (ng != 1U || key_bindings[0].is_double))) {
    return bail_or_drain();
  }
  for (size_t k = 0; k < ng; ++k) {
    if (compact_->key_types[k] != VT::kNull &&
        compact_->key_types[k] != exp_key_types[k]) {
      return bail_or_drain();
    }
  }
  for (size_t s = 0; s < width; ++s) {
    const size_t u = updates[s];
    if (agg_specs[s].kind != kCountStar && agg_specs[s].kind != kCountExpr &&
        compact_->agg_expected_types[u] != VT::kNull &&
        compact_->agg_expected_types[u] != exp_agg_types[s]) {
      return bail_or_drain();
    }
  }
  std::array<uint32_t, kDefaultVectorSize> run_sel{};
  const uint32_t* eff_sel = in_sel;
  const size_t run_n = n - start;
  if (start > 0) {
    for (size_t i = 0; i < run_n; ++i) run_sel[i] = phys_at(start + i);
    eff_sel = run_sel.data();
  }
  std::array<uint16_t, 64> miss_rows{};
  uint32_t miss_count = 0;
  JitInt64Kernels::FusedGroupedAggArgs args{};
  args.expr_inputs = expr_in_ptrs.data();
  args.expr_literals = expr_lit_ptrs.data();
  args.direct_key_vals = dk_vals.data();
  args.direct_key_nulls = dk_nulls.data();
  args.direct_agg_vals = da_vals.data();
  args.direct_agg_nulls = da_nulls.data();
  args.agg_col_scales = agg_scales.data();
  args.selection = eff_sel;
  args.is_dense = compact_->dense_active;
  if (args.is_dense) {
    args.dense_gids = compact_->dense_gids.data();
    args.dense_base = compact_->dense_base;
    args.dense_span = compact_->dense_gids.size();
    args.dense_null_gid = compact_->dense_null_gid;
  } else {
    args.buckets = compact_->buckets.data();
    args.bucket_mask = compact_->buckets.size() - 1U;
    args.stored_keys = compact_->keys.data();
    args.stored_key_nulls = compact_->key_nulls.data();
  }
  args.miss_rows = miss_rows.data();
  args.miss_cap = static_cast<uint32_t>(miss_rows.size());
  args.miss_count = &miss_count;
  args.state_buf = compact_->GroupPtr(0);
  args.num_groups = compact_->num_groups;
  args.count = run_n;
  auto alloc_exact = [](void* raw, size_t need,
                        ExactF64Sum** out) noexcept -> bool {
    auto* self = static_cast<OocGroupAggSink*>(raw);
    auto& sums = self->compact_->sums;
    const size_t before = sums.size();
    const size_t actual = before + self->compact_->wide_numerics.size();
    if (need > std::numeric_limits<size_t>::max() - actual) return false;
    const size_t after = actual + need;
    size_t delta = 0;
    if (after > self->charged_sum_slots_) {
      const size_t extra = after - self->charged_sum_slots_;
      if (extra > std::numeric_limits<size_t>::max() / kSumStorageBytes) {
        return false;
      }
      delta = extra * kSumStorageBytes;
      if (WouldExceedGroupBudget(
              self->compact_->Size(), self->mem_bytes_, self->budget_bytes_,
              self->partition_.Partitioned(), self->partition_.Shared(),
              self->partition_.TotalWith(self->mem_bytes_),
              self->partition_.Limit(), delta)) {
        return false;
      }
      if (self->grant_cache_.has_value() &&
          !self->grant_cache_->Reserve(delta)) {
        return false;
      }
    }
    try {
      for (size_t i = 0; i < need; ++i) out[i] = &sums.emplace_back();
    } catch (const std::bad_alloc&) {
      while (sums.size() > before) sums.pop_back();
      if (delta > 0 && self->grant_cache_.has_value()) {
        self->grant_cache_->Release(delta);
      }
      return false;
    }
    if (delta > 0) {
      self->ChargeMemBytes(delta);
      self->charged_sum_slots_ = after;
      if (!self->partition_.Partitioned()) {
        ObserveOocPeakMemory(self->mem_bytes_,
                             &self->last_reported_peak_bytes_);
      }
    }
    return true;
  };
  args.alloc_exact_sums = alloc_exact;
  args.alloc_exact_sums_ctx = this;
  const size_t done = run_kernel->RunFusedGroupedAggStage(args);
  if (done == SIZE_MAX) return Status::kMemoryLimitExceeded;
  if (done == 0) {
    if (fused_map_consecutive_bailouts_ < kMaxConsecutiveFusedBailouts) {
      ++fused_map_consecutive_bailouts_;
    }
    return bail_or_drain();
  }
  fused_map_consecutive_bailouts_ = 0;
  if (surrogate_active_) ReleaseSurrogateState();
  for (size_t k = 0; k < ng; ++k) {
    if (compact_->key_types[k] == VT::kNull) {
      compact_->key_types[k] = exp_key_types[k];
    }
  }
  for (size_t s = 0; s < width; ++s) {
    const size_t u = updates[s];
    if (agg_specs[s].kind != kCountStar && agg_specs[s].kind != kCountExpr &&
        compact_->agg_expected_types[u] == VT::kNull) {
      compact_->agg_expected_types[u] = exp_agg_types[s];
    }
  }
  ++group_agg_jit_batches_;
  ++fused_map_group_agg_batches_;
  if (miss_count > 0) {
    std::array<uint32_t, 64> miss_phys{};
    for (uint32_t m = 0; m < miss_count; ++m) {
      miss_phys[m] = phys_at(start + static_cast<size_t>(miss_rows[m]));
    }
    bool miss_ok = false;
    RETURN_IF_FAIL(drain_sub(miss_phys.data(), miss_count,
                             /*suppress_jit=*/true, &miss_ok));
    if (!miss_ok) {
      TileView miss_sub = input;
      miss_sub.SetSelection(miss_phys.data(), miss_count);
      total_input_rows_ -= miss_count;
      const bool saved = in_fused_map_drain_;
      in_fused_map_drain_ = true;
      const ScopeExit restore([&]() noexcept { in_fused_map_drain_ = saved; });
      RETURN_IF_FAIL(ConsumeTile(ctx, 0, miss_sub));
    }
  }
  *handled = true;
  return Status::kSuccess;
}

Status OocGroupAggSink::TryConsumeCompactChunk(
    PipelineContext* ctx, const TileView& input, size_t active_rows,
    bool always_spill, bool* handled, ChildBatch& children,
    std::span<const uint32_t> multiplicities) {
  *handled = false;
  if (!compact_active_ || compact_ == nullptr) {
    return Status::kSuccess;
  }
  const size_t ng = compact_->ng;
  const size_t na = compact_->na;
  auto demote = [&]() -> Status {
    RETURN_IF_FAIL(DemoteCompactToAggTable());
    return Status::kSuccess;
  };
  // Only repeatable child expressions can be retried in row order on failure.
  if (input.HasSelection()) {
    for (size_t a = 0; a < na; ++a) {
      const auto& slot = agg_direct_slots_[a];
      if (aggregates_[a] && !slot.is_count_star && !slot.child_slot &&
          (slot.volatile_child || !multiplicities.empty())) {
        return demote();
      }
    }
  }

  const size_t n = input.Size();
  const size_t phys_n = input.PhysicalSize();
  const bool input_has_sel = input.HasSelection();
  // Unified ungrouped (ng == 0) reduce stage: optional selection -> optional
  // shared child DAG/exprs -> 1..kMaxReduceStageAggs mixed SIMD aggregates with
  // adaptive 2/3-limb K5b + OOW miss_buf. Falls through on bailout/error so
  // compact/scalar replay preserves exact SQL error order and status.
  if (ng == 0 && multiplicities.empty() && n > 0) {
    RETURN_IF_FAIL(TryRunUngroupedFactoredAggs(ctx, input, handled));
    if (*handled || !compact_active_ || compact_ == nullptr) {
      return Status::kSuccess;
    }
    size_t matched = 0;
    RETURN_IF_FAIL(TryRunUngroupedReduceStage(ctx, input, handled, &matched));
    if (*handled || !compact_active_ || compact_ == nullptr) {
      return Status::kSuccess;
    }
  }
  if (ng >= 1 && ng <= JitInt64Kernels::kMaxFusedGroupKeys &&
      multiplicities.empty() && n > 0 && !in_fused_map_drain_) {
    RETURN_IF_FAIL(TryRunFusedMapGroupAgg(ctx, input, always_spill, handled));
    if (*handled || !compact_active_ || compact_ == nullptr) {
      return Status::kSuccess;
    }
  }

  TileArena flatten_arena = MakePipelineWireArena();
  std::array<const int64_t*, CompactState::kMaxCompactKeys> key_ptrs{};
  std::array<const double*, CompactState::kMaxCompactKeys> key_dbl_ptrs{};
  std::array<const StringSlice*, CompactState::kMaxCompactKeys> key_str_ptrs{};
  std::array<const uint8_t*, CompactState::kMaxCompactKeys> key_dict_codes{};
  std::array<const uint16_t*, CompactState::kMaxCompactKeys> key_dict_codes16{};
  std::array<const StringSlice*, CompactState::kMaxCompactKeys>
      key_dict_slices{};
  std::array<const std::vector<std::string>*, CompactState::kMaxCompactKeys>
      key_dict_entries{};
  std::array<uint32_t, CompactState::kMaxCompactKeys> key_dict_sizes{};
  std::array<uint64_t, CompactState::kMaxCompactKeys> key_dict_ids{};
  std::array<uint64_t, CompactState::kMaxCompactKeys> key_dict_gens{};
  // Populated lazily per dict-encoded VARCHAR key below to avoid a 32 KiB
  // per-batch zero-initialization on non-dictionary GROUP BY batches.
  std::array<std::array<int64_t, 256>, CompactState::kMaxCompactKeys>
      key_dict_packed;
  std::array<bool, CompactState::kMaxCompactKeys> key_dict_all_inline{};
  std::array<std::span<const uint64_t>, CompactState::kMaxCompactKeys>
      key_null_bms{};
  std::array<bool, CompactState::kMaxCompactKeys> key_all_null{};
  std::array<bool, CompactState::kMaxCompactKeys> key_has_nulls{};
  std::array<ValueType, CompactState::kMaxCompactKeys> chunk_key_types{};
  const auto key_is_null = [&](size_t k, size_t phys_r) noexcept -> bool {
    const auto bm = key_null_bms[k];
    const size_t w = phys_r >> 6U;
    return w < bm.size() && ((bm[w] >> (phys_r & 63U)) & 1ULL) != 0ULL;
  };
  if (compact_key_eval_cols_.size() != ng) {
    compact_key_eval_cols_.resize(ng);
  }
  bool chunk_has_varchar = false;
  for (size_t k = 0; k < ng; ++k) {
    if (group_key_slots_[k].has_value()) {
      const slot_t slot = *group_key_slots_[k];
      if (slot >= input.ColumnCount()) {
        return demote();
      }
      const TileColumnView& col = input.Col(slot);
      if (col.encoding == TileEncoding::kRowRef ||
          col.phys_type.kind == PhysTypeKind::kRowRef) {
        return StatusError(SC::kInvalidArgument,
                           "cannot group by unresolved kRowRef column");
      }
      if (col.is_heterogeneous || col.is_json || col.phys_rows != phys_n) {
        return demote();
      }
      const ValueType col_type = col.logical_type;
      const bool is_int_like = IsIntLikeType(col_type);
      const bool is_unsigned = (col_type == VT::kInt64 && col.IsUnsigned());
      const bool is_uncollated_varchar =
          col_type == VT::kVarChar && col.collation == Collation::kNone &&
          !col.has_mixed_collation &&
          (slot >= input_schema_.ColumnCount() ||
           input_schema_.GetColumn(slot).GetCollation() == 0);
      const bool is_all_null = col_type == VT::kNull ||
                               col.phys_type.kind == PhysTypeKind::kNull ||
                               col.IsAllNull();
      if (col_type != VT::kNull && compact_->key_types[k] != VT::kNull &&
          compact_->key_types[k] != col_type) {
        return demote();
      }
      if (is_all_null) {
        if (col_type != VT::kNull && !(is_int_like && !is_unsigned) &&
            col_type != VT::kDouble && !is_uncollated_varchar) {
          return demote();
        }
        key_all_null[k] = true;
        key_has_nulls[k] = true;
        key_null_bms[k] = TileNullSpan(col);
        chunk_key_types[k] = col_type;
        if (is_uncollated_varchar) chunk_has_varchar = true;
        continue;
      }
      key_null_bms[k] = TileNullSpan(col);
      key_has_nulls[k] = col.HasNulls();
      if (is_int_like && !is_unsigned &&
          tile_detail::IsIntLikePhysKind(col.phys_type.kind)) {
        if (col.encoding == TileEncoding::kFlat &&
            col.phys_type.kind == PhysTypeKind::kI64) {
          key_ptrs[k] = col.As<int64_t>();
        } else {
          ASSIGN_OR_RETURN(const int64_t*, widened,
                           WidenIntTileColumn(col, flatten_arena));
          key_ptrs[k] = widened;
        }
      } else if (col_type == VT::kDouble &&
                 col.phys_type.kind == PhysTypeKind::kF64) {
        if (col.encoding == TileEncoding::kFlat) {
          key_dbl_ptrs[k] = col.As<double>();
        } else {
          ASSIGN_OR_RETURN(
              TileColumnView, flat,
              TileView::FlattenColumn(col, nullptr, col.phys_rows,
                                      flatten_arena, /*copy_strings=*/false));
          key_dbl_ptrs[k] = flat.As<double>();
          key_null_bms[k] = TileNullSpan(flat);
          key_has_nulls[k] = flat.HasNulls();
        }
      } else if (is_uncollated_varchar &&
                 col.phys_type.kind == PhysTypeKind::kSlice16) {
        if (col.encoding == TileEncoding::kDict &&
            col.meta.dict.code_bytes == 1 && col.meta.dict.values != nullptr &&
            col.data != nullptr && col.meta.dict.dict_size > 0 &&
            col.meta.dict.dict_size <= 256U) {
          const auto* dvals =
              static_cast<const StringSlice*>(col.meta.dict.values);
          const uint32_t dsz = col.meta.dict.dict_size;
          key_dict_codes[k] = col.As<uint8_t>();
          key_dict_slices[k] = dvals;
          key_dict_sizes[k] = dsz;
          key_dict_ids[k] = col.meta.dict.dict_id;
          key_dict_gens[k] = col.meta.dict.gen;
          key_dict_packed[k].fill(0);
          bool all_in = true;
          for (uint32_t c = 0; c < dsz; ++c) {
            if (dvals[c].length > CompactState::kMaxArenaStrLen) {
              return demote();
            }
            if (dvals[c].length <= CompactState::kMaxInlineStrLen) {
              key_dict_packed[k][c] =
                  CompactState::PackInlineString(dvals[c].View());
            } else {
              all_in = false;
            }
          }
          key_dict_all_inline[k] = all_in;
        } else if (col.encoding == TileEncoding::kDict &&
                   col.meta.dict.code_bytes == 2 &&
                   col.meta.dict.values != nullptr && col.data != nullptr &&
                   col.meta.dict.dict_size > 0 &&
                   col.meta.dict.dict_size <= 65536U) {
          const auto* dvals =
              static_cast<const StringSlice*>(col.meta.dict.values);
          const uint32_t dsz = col.meta.dict.dict_size;
          for (uint32_t c = 0; c < dsz; ++c) {
            if (dvals[c].length > CompactState::kMaxArenaStrLen) {
              return demote();
            }
          }
          key_dict_codes16[k] = col.As<uint16_t>();
          key_dict_slices[k] = dvals;
          key_dict_sizes[k] = dsz;
          key_dict_ids[k] = col.meta.dict.dict_id;
          key_dict_gens[k] = col.meta.dict.gen;
          key_dict_all_inline[k] = false;
        } else {
          TileColumnView flat = col;
          if (col.encoding != TileEncoding::kFlat) {
            ASSIGN_OR_RETURN(
                TileColumnView, flattened,
                TileView::FlattenColumn(col, nullptr, col.phys_rows,
                                        flatten_arena, /*copy_strings=*/false));
            flat = flattened;
            key_null_bms[k] = TileNullSpan(flat);
            key_has_nulls[k] = flat.HasNulls();
          }
          const StringSlice* slices = flat.As<StringSlice>();
          const bool hn = flat.HasNulls();
          // Demotion replays the entire tile. Validate the representation
          // before a prefix can be committed to a spill partition.
          for (uint32_t r = 0; r < flat.phys_rows; ++r) {
            if ((!hn || !flat.IsNullPhysical(r)) &&
                slices[r].length > CompactState::kMaxArenaStrLen) {
              return demote();
            }
          }
          key_str_ptrs[k] = slices;
        }
        chunk_has_varchar = true;
      } else {
        return demote();
      }
      chunk_key_types[k] = col_type;
      continue;
    }
    // Computed columns are dense in logical order. The compact probe
    // still indexes physical lanes on selected inputs.
    if (input_has_sel || k >= group_key_programs_.size() ||
        !group_key_programs_[k])
      return demote();
    bool used_guarded_key = false;
    StatusOr<ColumnVector> result(Status::kSuccess);
    if (child_stages_ && k < child_stages_->group_keys.size() &&
        child_stages_->group_keys[k] && TileHasZoneMaps(input) &&
        JitInt64Kernels::Available() && batch_threshold_ != SIZE_MAX) {
      auto& gk = *child_stages_->group_keys[k];
      const JitCompileSink sink = ctx ? ctx->JitSink() : JitCompileSink{};
      const bool reached =
          R4bGate::ObserveRows(gk.rows_seen, phys_n, batch_early_threshold_);
      if (reached) {
        std::call_once(gk.init_guarded, [&] {
          TryBuildGuardedStage(input, gk.bound, &gk.stage_program,
                               /*is_selection=*/false,
                               /*compile_on_miss=*/true, sink, &gk.guarded);
          gk.guarded_ready.store(gk.guarded.has_value(),
                                 std::memory_order_release);
        });
      }
      if (gk.guarded_ready.load(std::memory_order_acquire) && gk.guarded &&
          BatchSatisfiesGuardedStage(input, gk.bound.stage.inputs,
                                     gk.bound.literals.words, *gk.guarded)) {
        bool attempted = false;
        result = gk.bound.Evaluate(input, input_schema_, &attempted,
                                   &gk.guarded->kernel, sink);
        used_guarded_key = true;
        if (result.HasValue() && attempted) ++key_jit_batches_;
      }
    }
    if (!used_guarded_key) {
      result = group_key_programs_[k]->Evaluate(
          input, input_schema_, batch_threshold_, batch_early_threshold_,
          key_jit_batches_, ctx ? ctx->JitSink() : JitCompileSink{});
    }
    if (!result.HasValue()) {
      if (BatchExpression::MustAbort(result.GetStatus()))
        return result.GetStatus();
      return demote();
    }
    compact_key_eval_cols_[k] = result.MoveValue();
    const ColumnVector& col = compact_key_eval_cols_[k];
    const ValueType col_type = col.Type();
    const bool is_int_like = IsIntLikeType(col_type);
    const bool is_double_key =
        (col_type == VT::kDouble && col.DoubleData().size() >= phys_n);
    const bool is_unsigned = (col_type == VT::kInt64 && col.IsUnsigned());
    const bool is_dict_varchar =
        (col_type == VT::kVarChar &&
         col.ColumnCollation() == Collation::kNone &&
         !col.HasMixedCollation() && col.HasDictCodes());
    const bool is_plain_varchar =
        is_dict_varchar ||
        (col_type == VT::kVarChar &&
         col.ColumnCollation() == Collation::kNone &&
         !col.HasMixedCollation() && col.StringSlices().size() >= phys_n);
    const bool type_ok =
        (col_type == VT::kNull) ||
        (((is_int_like && !is_unsigned && col.IntegerData().size() >= phys_n) ||
          is_double_key || is_plain_varchar) &&
         (compact_->key_types[k] == VT::kNull ||
          compact_->key_types[k] == col_type));
    if (col.IsHeterogeneous() || col.Size() != phys_n || !type_ok) {
      return demote();
    }
    key_null_bms[k] = col.NullBitmap();
    key_all_null[k] = (col_type == VT::kNull);
    key_has_nulls[k] = key_all_null[k] || HasAnyNullInColumn(col);
    key_ptrs[k] =
        (!key_all_null[k] && is_int_like) ? col.IntegerData().data() : nullptr;
    key_dbl_ptrs[k] =
        (!key_all_null[k] && is_double_key) ? col.DoubleData().data() : nullptr;
    if (is_dict_varchar) {
      key_dict_codes[k] = col.DictCodes();
      const auto& entries = col.DictEntries();
      key_dict_entries[k] = &entries;
      key_dict_sizes[k] =
          static_cast<uint32_t>(std::min<size_t>(entries.size(), 256));
      key_dict_packed[k].fill(0);
      bool all_in = true;
      for (size_t c = 0; c < entries.size() && c < 256; ++c) {
        if (entries[c].size() > CompactState::kMaxArenaStrLen) return demote();
        if (entries[c].size() <= CompactState::kMaxInlineStrLen) {
          key_dict_packed[k][c] = CompactState::PackInlineString(entries[c]);
        } else {
          all_in = false;
        }
      }
      key_dict_all_inline[k] = all_in;
    } else if (is_plain_varchar) {
      // Demotion replays the entire chunk. Validate the representation
      // before a prefix can be committed to a spill partition.
      if (std::ranges::any_of(col.StringSlices(), [](const StringSlice& s) {
            return s.length > CompactState::kMaxArenaStrLen;
          }))
        return demote();
      key_str_ptrs[k] = col.StringSlices().data();
    }
    chunk_key_types[k] = col_type;
    if (is_plain_varchar) {
      chunk_has_varchar = true;
    }
  }

  if (compact_eval_cols_.size() != na) {
    compact_eval_cols_.resize(na);
  }
  compact_agg_views_.assign(na, CompactAggInputView{});
  std::vector<const TimestampValue*> agg_ts_ptrs(na, nullptr);
  size_t tile_any_str_bytes = 0;
  std::vector<CompactState::PartialBlobKind> partial_blob_kinds(
      na, CompactState::PartialBlobKind::kNone);
  bool any_partial_bytes_col = false;
  for (size_t a = 0; a < na; ++a) {
    const AggregateExpression* agg = aggregates_[a];
    if (agg == nullptr) {
      continue;
    }
    CompactAggInputView& v = compact_agg_views_[a];
    v.agg_type = agg->GetType();
    v.is_partial_bytes = LambAggregateTraits::IsPartialSumAvgInput(*agg);
    if (agg_direct_slots_[a].is_count_star) {
      v.is_count_star = true;
      continue;
    }
    AggregateInputView& col = v;
    size_t expected_col_size = phys_n;
    bool direct_all_null = false;
    if (agg_direct_slots_[a].child_slot.has_value()) {
      const slot_t cslot = *agg_direct_slots_[a].child_slot;
      if (cslot >= input.ColumnCount()) {
        return demote();
      }
      const TileColumnView& tcol = input.Col(cslot);
      ASSIGN_OR_RETURN(AggregateInputView, borrowed,
                       BorrowOrFlattenTileColumn(
                           tcol, v.agg_type != AT::kCount, flatten_arena,
                           &direct_all_null, v.agg_type == AT::kAnyValue));
      col = borrowed;
      if (v.agg_type == AT::kAnyValue && !direct_all_null &&
          !tcol.is_heterogeneous &&
          (tcol.logical_type == VT::kTimestamp ||
           tcol.logical_type == VT::kDatetime) &&
          tcol.phys_type.kind == PhysTypeKind::kTs128 && tcol.phys_rows > 0) {
        if (tcol.encoding == TileEncoding::kFlat) {
          agg_ts_ptrs[a] = tcol.As<TimestampValue>();
        } else {
          ASSIGN_OR_RETURN(
              TileColumnView, flat_ts,
              TileView::FlattenColumn(tcol, nullptr, tcol.phys_rows,
                                      flatten_arena, false));
          agg_ts_ptrs[a] = flat_ts.As<TimestampValue>();
          col.nulls = TileNullSpan(flat_ts);
        }
      }
      v.is_physical_col = true;
    } else if (child_stages_ && child_stages_->keys[a] != SIZE_MAX) {
      // These are the original evaluated values, before key canonicalization.
      // Computed keys on selected input have already demoted above.
      const auto key = child_stages_->keys[a];
      if (key >= ng || group_key_slots_[key] || input_has_sel) return demote();
      col = AggregateInputView::Borrow(compact_key_eval_cols_[key]);
      v.is_physical_col = false;
      ++shared_key_reads_;
    } else {
      auto result =
          EvaluateChild(ctx, a, input, children, compact_eval_cols_[a]);
      if (!result.HasValue()) {
        // A later expression error may hide an earlier accumulator error.
        // No row in this batch has touched the table yet.
        const auto code = result.GetStatus().GetCode();
        if ((input_has_sel || ChildStage(a)) &&
            (code == SC::kIsInfinity || code == SC::kInvalidArgument ||
             code == SC::kRuntimeError))
          return demote();
        return result.GetStatus();
      }
      col = result.MoveValue();
      if (v.agg_type == AT::kAnyValue && !col.heterogeneous &&
          (col.col_type == VT::kTimestamp || col.col_type == VT::kDatetime) &&
          !(ChildStage(a) && children.ready) &&
          compact_eval_cols_[a].Type() == col.col_type &&
          compact_eval_cols_[a].TimestampData().size() >= n) {
        agg_ts_ptrs[a] = compact_eval_cols_[a].TimestampData().data();
      }
      v.is_physical_col = false;
      expected_col_size = n;
    }
    if (col.heterogeneous || col.size != expected_col_size) {
      return demote();
    }
    const ValueType ctype = col.col_type;
    if (compact_->layout.exact_input[a] && ctype != VT::kNull) {
      // The shared transition was proved for the declared input (direct column
      // or K3-shared expression stage). Never merge a different runtime
      // representation into that state.
      if (const auto slot = agg_direct_slots_[a].child_slot) {
        if (*slot >= input_schema_.ColumnCount() ||
            ctype != input_schema_.GetColumn(*slot).Type())
          return demote();
      } else if (const auto* stage = ChildStage(a);
                 stage != nullptr && !stage->stage.program.code.empty()) {
        if (ctype != stage->stage.program.code.back().type) return demote();
      } else if (compact_->agg_expected_types[a] != VT::kNull &&
                 ctype != compact_->agg_expected_types[a]) {
        return demote();
      }
    }
    v.all_null = (ctype == VT::kNull) || direct_all_null;
    v.has_nulls = v.all_null || HasNullBits(col.nulls, col.size);
    if (v.is_partial_bytes) {
      const AggFieldLayout& f =
          compact_->state_layout.fields[compact_->SlotIndex(a)];
      if (!multiplicities.empty() || !v.is_physical_col || !f.has_tag ||
          !f.has_count) {
        return demote();
      }
      any_partial_bytes_col = true;
      if (!v.all_null) {
        if (ctype != VT::kBytes || v.slices == nullptr) {
          return demote();
        }
        // Validate every blob in O(1) without constructing ExactF64Sum/AggAcc
        // so corrupt or unsupported payloads demote cleanly in exact row order.
        const bool is_avg = (v.agg_type == AT::kAvg);
        auto col_kind = CompactState::PartialBlobKind::kNone;
        for (size_t idx = 0; idx < phys_n; ++idx) {
          if (v.has_nulls && v.IsNull(idx)) continue;
          auto bkind = CompactState::PartialBlobKind::kNone;
          if (!CompactState::ValidatePartialSumAvgBlob(v.slices[idx].View(),
                                                       is_avg, &bkind)) {
            return demote();
          }
          if ((bkind == CompactState::PartialBlobKind::kNumeric128 ||
               bkind == CompactState::PartialBlobKind::kWideNumeric) &&
              !f.has_scale) {
            return demote();
          }
          if (col_kind == CompactState::PartialBlobKind::kNone) {
            col_kind = bkind;
          } else if (col_kind != bkind) {
            col_kind = CompactState::PartialBlobKind::kMixed;
          }
        }
        partial_blob_kinds[a] = col_kind;
      }
      v.i64 = nullptr;
      v.f64 = nullptr;
      continue;
    }
    if (v.agg_type == AT::kCount || v.all_null) {
      continue;
    }
    const AggFieldLayout& f =
        compact_->state_layout.fields[compact_->SlotIndex(a)];
    if (ctype == VT::kInt64 && col.is_unsigned &&
        !(v.agg_type == AT::kAnyValue && f.has_tag) &&
        f.static_kind != CompactState::kKindUInt64) {
      return demote();
    }
    if (!multiplicities.empty() && v.agg_type == AT::kSum &&
        (ctype != VT::kInt64 || col.is_unsigned))
      return demote();
    const bool is_sum_avg = (v.agg_type == AT::kSum || v.agg_type == AT::kAvg);
    const bool is_min_max = (v.agg_type == AT::kMin || v.agg_type == AT::kMax);
    const bool is_any_val = (v.agg_type == AT::kAnyValue);
    if (is_sum_avg || is_min_max || is_any_val) {
      const bool int_ok =
          ctype == VT::kInt64 || ((is_min_max || is_any_val) &&
                                  (ctype == VT::kDate || ctype == VT::kTime));
      const bool num_ok = ctype == VT::kNumeric && f.has_scale &&
                          CompactState::HasReadableNumericStorage(v);
      const bool str_ok =
          is_any_val && ctype == VT::kVarChar && v.slices != nullptr;
      const bool ts_ok = is_any_val &&
                         (ctype == VT::kTimestamp || ctype == VT::kDatetime) &&
                         f.has_high && agg_ts_ptrs[a] != nullptr;
      if (!(int_ok && v.i64) && !(ctype == VT::kDouble && v.f64) && !num_ok &&
          !str_ok && !ts_ok)
        return demote();
      if (str_ok) {
        if (const auto slot = agg_direct_slots_[a].child_slot;
            slot.has_value() && *slot < input_schema_.ColumnCount() &&
            input_schema_.GetColumn(*slot).GetCollation() != 0) {
          return demote();
        }
        if (ng + a < output_schema_.ColumnCount() &&
            output_schema_.GetColumn(ng + a).GetCollation() != 0) {
          return demote();
        }
        for (size_t idx = 0; idx < expected_col_size; ++idx) {
          if (v.has_nulls && v.IsNull(idx)) continue;
          const size_t len = v.slices[idx].length;
          if (len > CompactState::kMaxArenaStrLen) {
            return demote();
          }
          if (len > CompactState::kMaxInlineStrLen) {
            tile_any_str_bytes = SaturatingAddBytes(tile_any_str_bytes, len);
          }
        }
      }
      if (compact_->agg_expected_types[a] != VT::kNull &&
          compact_->agg_expected_types[a] != ctype) {
        return demote();
      }
      if (!CompactState::MatchesStaticKind(f, v)) {
        return demote();
      }
    }
  }

  auto restore_latched_types = [&]() {
    for (size_t k = 0; k < ng; ++k) {
      if (compact_->key_types[k] == VT::kNull &&
          chunk_key_types[k] != VT::kNull) {
        compact_->key_types[k] = chunk_key_types[k];
      }
    }
    if (chunk_has_varchar) {
      compact_->has_varchar_key = true;
    }
    for (size_t a = 0; a < na; ++a) {
      if (aggregates_[a] != nullptr && !compact_agg_views_[a].is_count_star &&
          !compact_agg_views_[a].all_null &&
          !compact_agg_views_[a].is_partial_bytes &&
          (compact_agg_views_[a].agg_type == AT::kSum ||
           compact_agg_views_[a].agg_type == AT::kAvg ||
           compact_agg_views_[a].agg_type == AT::kMin ||
           compact_agg_views_[a].agg_type == AT::kMax ||
           compact_agg_views_[a].agg_type == AT::kAnyValue) &&
          compact_->agg_expected_types[a] == VT::kNull) {
        compact_->agg_expected_types[a] = compact_agg_views_[a].col_type;
      }
    }
  };
  restore_latched_types();

  if (!partition_.Partitioned() && always_spill) {
    const bool had_part = partitioner_ != nullptr;
    RETURN_IF_FAIL(EnsurePartitioner(ctx));
    const Status fst = FlushCompactInto(partitioner_.get());
    if (!fst.ok()) {
      if (!had_part) {
        partitioner_.reset();
        partition_.PublishResident();
      }
      return fst;
    }
    partition_.PublishSpill();
    restore_latched_types();
  }

  if (row_operand_ &&
      (!weight_operand_ || row_operand_->producer != weight_operand_->producer))
    return StatusError(SC::kInvalidArgument, "incompatible reduction domains");
  RowMapping rows{0, input_has_sel ? input.Selection().data() : nullptr};
  std::array<int64_t, CompactState::kMaxCompactKeys> kvals{};
  std::array<std::string_view, CompactState::kMaxCompactKeys> kstrs{};
  const bool use_varchar_keys = compact_->has_varchar_key;
  auto load_key = [&](size_t phys_r, uint16_t* null_mask_out,
                      size_t* extra_str_bytes_out) {
    uint16_t null_mask = 0;
    size_t extra_str_bytes = 0;
    if (!use_varchar_keys) {
      if (ng == 1) {
        const bool is_null =
            key_all_null[0] || (key_has_nulls[0] && key_is_null(0, phys_r));
        if (is_null) {
          null_mask = 1U;
          kvals[0] = 0;
        } else if (key_dbl_ptrs[0] != nullptr) {
          kvals[0] =
              CompactState::CanonicalDoubleKeyBits(key_dbl_ptrs[0][phys_r]);
        } else {
          kvals[0] = key_ptrs[0][phys_r];
        }
      } else {
        for (size_t k = 0; k < ng; ++k) {
          const bool is_null =
              key_all_null[k] || (key_has_nulls[k] && key_is_null(k, phys_r));
          if (is_null) {
            null_mask |= static_cast<uint16_t>(1U << k);
            kvals[k] = 0;
          } else if (key_dbl_ptrs[k] != nullptr) {
            kvals[k] =
                CompactState::CanonicalDoubleKeyBits(key_dbl_ptrs[k][phys_r]);
          } else {
            kvals[k] = key_ptrs[k][phys_r];
          }
        }
      }
    } else {
      for (size_t k = 0; k < ng; ++k) {
        const bool is_null =
            key_all_null[k] || (key_has_nulls[k] && key_is_null(k, phys_r));
        if (is_null) {
          null_mask |= static_cast<uint16_t>(1U << k);
          kvals[k] = 0;
        } else if (key_dict_codes16[k] != nullptr) {
          const uint32_t code = key_dict_codes16[k][phys_r];
          const std::string_view sv = code >= key_dict_sizes[k]
                                          ? std::string_view{}
                                          : key_dict_slices[k][code].View();
          if (sv.size() <= CompactState::kMaxInlineStrLen) {
            kvals[k] = CompactState::PackInlineString(sv);
          } else {
            kvals[k] = 0;
            kstrs[k] = sv;
            extra_str_bytes += sv.size();
          }
        } else if (key_dict_codes[k] != nullptr) {
          const uint8_t code = key_dict_codes[k][phys_r];
          if (key_dict_all_inline[k]) {
            kvals[k] = key_dict_packed[k][code];
          } else {
            const std::string_view sv =
                code >= key_dict_sizes[k]
                    ? std::string_view{}
                    : (key_dict_slices[k] != nullptr
                           ? key_dict_slices[k][code].View()
                           : std::string_view((*key_dict_entries[k])[code]));
            if (sv.size() <= CompactState::kMaxInlineStrLen) {
              kvals[k] = key_dict_packed[k][code];
            } else {
              kvals[k] = 0;
              kstrs[k] = sv;
              extra_str_bytes += sv.size();
            }
          }
        } else if (key_str_ptrs[k] != nullptr) {
          const std::string_view sv = key_str_ptrs[k][phys_r].View();
          if (sv.size() <= CompactState::kMaxInlineStrLen) {
            kvals[k] = CompactState::PackInlineString(sv);
          } else {
            kvals[k] = 0;
            kstrs[k] = sv;
            extra_str_bytes += sv.size();
          }
        } else if (key_dbl_ptrs[k] != nullptr) {
          kvals[k] =
              CompactState::CanonicalDoubleKeyBits(key_dbl_ptrs[k][phys_r]);
        } else {
          kvals[k] = key_ptrs[k][phys_r];
        }
      }
    }
    *null_mask_out = null_mask;
    *extra_str_bytes_out = extra_str_bytes;
  };

  const bool can_bypass_preagg = partition_.Partitioned() &&
                                 partitioner_ != nullptr && ng > 0 &&
                                 multiplicities.empty();
  const bool bypass_preagg_now =
      can_bypass_preagg && compact_->preagg_bypass_tiles_left > 0;

  // R7d (GroupByLimitStop): for single-worker, non-partitioned GROUP BY ...
  // LIMIT K without ORDER BY or HAVING, stop admitting new keys once K groups
  // exist while continuing to update all existing K groups to completion. Fail
  // closed whenever discarded groups could raise observable errors (only
  // direct-column COUNT/MIN/MAX with empty multiplicities are admitted).
  bool group_limit_stop = output_limit_.has_value() && ng > 0 &&
                          !having_predicate_ && !topk_hint_.has_value() &&
                          !partition_.Partitioned() && workers_.empty() &&
                          worker_count_ == 1 && multiplicities.empty();
  if (group_limit_stop) {
    for (size_t a = 0; a < na; ++a) {
      const AggregateExpression* agg = aggregates_[a];
      if (agg == nullptr) continue;
      const AT t = agg->GetType();
      if (t != AT::kCount && t != AT::kMin && t != AT::kMax) {
        group_limit_stop = false;
        break;
      }
      if (!agg_direct_slots_[a].is_count_star &&
          !agg_direct_slots_[a].child_slot.has_value()) {
        group_limit_stop = false;
        break;
      }
    }
  }
  if (group_limit_stop && *output_limit_ == 0) {
    if (ng == 1) {
      int64_fast_key_rows_ += active_rows;
    }
    *handled = true;
    return Status::kSuccess;
  }

  if (ng == 1 && !compact_->dense_active && !compact_->has_varchar_key &&
      !bypass_preagg_now && chunk_key_types[0] != VT::kVarChar &&
      chunk_key_types[0] != VT::kDouble && compact_->Empty() &&
      compact_->buckets.empty() && !partition_.Partitioned() && !always_spill &&
      !key_all_null[0] && active_rows > 0) {
    std::optional<int64_t> first_valid_key;
    for (size_t idx = 0; idx < active_rows; ++idx) {
      const size_t phys_r = rows[idx];
      if (!(key_has_nulls[0] && key_is_null(0, phys_r))) {
        first_valid_key = key_ptrs[0][phys_r];
        break;
      }
    }
    if (first_valid_key.has_value()) {
      size_t span = CompactState::ChooseDenseSpan(
          budget_bytes_, mem_bytes_, partition_.Shared(),
          partition_.TotalWith(mem_bytes_), partition_.Limit());
      while (span >= CompactState::kMinDenseSpan) {
        const size_t dense_bytes = span * CompactState::kDenseSlotBytes;
        if (!grant_cache_.has_value() || grant_cache_->Reserve(dense_bytes)) {
          if (compact_->TryActivateDense(*first_valid_key, span)) {
            ChargeMemBytes(dense_bytes);
            ObserveOocPeakMemory(mem_bytes_, &last_reported_peak_bytes_);
          } else if (grant_cache_.has_value()) {
            grant_cache_->Release(dense_bytes);
          }
          break;
        }
        span >>= 1;
      }
    }
  } else if (ng == 2 && !in_fused_map_drain_ && !compact_->dense_active &&
             !compact_->has_varchar_key && !bypass_preagg_now &&
             chunk_key_types[0] != VT::kVarChar &&
             chunk_key_types[0] != VT::kDouble &&
             chunk_key_types[0] != VT::kNull &&
             chunk_key_types[1] != VT::kVarChar &&
             chunk_key_types[1] != VT::kDouble &&
             chunk_key_types[1] != VT::kNull && key_ptrs[0] != nullptr &&
             key_ptrs[1] != nullptr && key_dbl_ptrs[0] == nullptr &&
             key_dbl_ptrs[1] == nullptr && compact_->Empty() &&
             compact_->buckets.empty() && !partition_.Partitioned() &&
             !always_spill && !key_all_null[0] && !key_all_null[1] &&
             active_rows > 0) {
    bool found0 = false;
    bool found1 = false;
    int64_t lo0 = 0;
    int64_t hi0 = 0;
    int64_t lo1 = 0;
    int64_t hi1 = 0;
    const int64_t* kp0 = key_ptrs[0];
    const int64_t* kp1 = key_ptrs[1];
    const bool hn0 = key_has_nulls[0];
    const bool hn1 = key_has_nulls[1];
    for (size_t idx = 0; idx < active_rows; ++idx) {
      const size_t phys_r = rows[idx];
      if (!hn0 || !key_is_null(0, phys_r)) {
        const int64_t v = kp0[phys_r];
        if (!found0) {
          lo0 = hi0 = v;
          found0 = true;
        } else {
          if (v < lo0) lo0 = v;
          if (v > hi0) hi0 = v;
        }
      }
      if (!hn1 || !key_is_null(1, phys_r)) {
        const int64_t v = kp1[phys_r];
        if (!found1) {
          lo1 = hi1 = v;
          found1 = true;
        } else {
          if (v < lo1) lo1 = v;
          if (v > hi1) hi1 = v;
        }
      }
    }
    if (found0 && found1) {
      size_t max_slots = CompactState::kMaxDenseSpan2;
      auto fits_budget = [&](size_t slots) noexcept -> bool {
        const size_t bytes = slots * CompactState::kDenseSlotBytes;
        const bool local_ok = budget_bytes_ == 0 ||
                              !WillAddExceed(mem_bytes_, bytes, budget_bytes_);
        const bool shared_ok = !partition_.Shared() ||
                               partition_.Limit() == 0 ||
                               !WillAddExceed(partition_.TotalWith(mem_bytes_),
                                              bytes, partition_.Limit());
        return local_ok && shared_ok;
      };
      while (max_slots >= 4 && !fits_budget(max_slots)) {
        max_slots >>= 1;
      }
      int64_t zlo0 = lo0;
      int64_t zhi0 = hi0;
      int64_t zlo1 = lo1;
      int64_t zhi1 = hi1;
      auto widen_with_zm = [&](size_t k, int64_t* lo, int64_t* hi) noexcept {
        if (!group_key_slots_[k].has_value() ||
            chunk_key_types[k] != VT::kInt64) {
          return;
        }
        const ZoneMap* zm = input.ZoneMapAt(*group_key_slots_[k]);
        if (zm == nullptr || !zm->Minimum().has_value() ||
            !zm->Maximum().has_value() || zm->Minimum()->type != VT::kInt64 ||
            zm->Maximum()->type != VT::kInt64 || zm->Minimum()->IsUnsigned() ||
            zm->Maximum()->IsUnsigned()) {
          return;
        }
        *lo = std::min(*lo, zm->Minimum()->AsInt64());
        *hi = std::max(*hi, zm->Maximum()->AsInt64());
      };
      widen_with_zm(0, &zlo0, &zhi0);
      widen_with_zm(1, &zlo1, &zhi1);
      int64_t b0 = 0;
      int64_t b1 = 0;
      size_t s0 = 0;
      size_t s1 = 0;
      if (max_slots >= 4 &&
          (CompactState::PlanDense2(zlo0, zhi0, zlo1, zhi1, max_slots, &b0, &s0,
                                    &b1, &s1) ||
           CompactState::PlanDense2(lo0, hi0, lo1, hi1, max_slots, &b0, &s0,
                                    &b1, &s1))) {
        const size_t total_span = (s0 + 1) * (s1 + 1);
        const size_t dense_bytes = total_span * CompactState::kDenseSlotBytes;
        if (!grant_cache_.has_value() || grant_cache_->Reserve(dense_bytes)) {
          bool activated = false;
          const Status alloc_st = RunAllocSafeWithRollback(
              [&]() -> Status {
                activated = compact_->TryActivateDense2(b0, s0, b1, s1);
                return Status::kSuccess;
              },
              [&]() noexcept {
                if (grant_cache_.has_value()) {
                  grant_cache_->Release(dense_bytes);
                }
              });
          if (alloc_st.ok() && activated) {
            ChargeMemBytes(dense_bytes);
            ObserveOocPeakMemory(mem_bytes_, &last_reported_peak_bytes_);
          } else if (alloc_st.ok() && grant_cache_.has_value()) {
            grant_cache_->Release(dense_bytes);
          }
        }
      }
    }
  }

  size_t shared_parent_budget = partition_.Limit();
  auto would_exceed_with_delta = [&](size_t insert_delta) noexcept -> bool {
    return WouldExceedGroupBudget(compact_->Size(), mem_bytes_, budget_bytes_,
                                  partition_.Partitioned(), partition_.Shared(),
                                  partition_.TotalWith(mem_bytes_),
                                  shared_parent_budget, insert_delta);
  };
  auto exceeds_after_grow = [&](size_t insert_delta) noexcept -> bool {
    if (!would_exceed_with_delta(insert_delta)) {
      return false;
    }
    if (!TryGrowConsumeGroupBudget(ctx, partition_, worker_count_,
                                   &budget_bytes_, &shared_parent_budget,
                                   mem_bytes_, insert_delta)) {
      return true;
    }
    return would_exceed_with_delta(insert_delta);
  };

  const size_t sum_storage_per_group = SumStorage(
      aggregates_, compact_->agg_expected_types, compact_->layout.updates);
  const size_t sum_slots_per_group = sum_storage_per_group / kSumStorageBytes;
  const size_t group_cost = compact_->GroupCostBytes() + sum_storage_per_group;
  const size_t shared_trim_threshold =
      partition_.Shared() ? std::max<size_t>(size_t{4} << 10, budget_bytes_ / 2)
                          : SIZE_MAX;
  auto trim_if_needed = [&](size_t delta, bool* reserved) {
    if (sum_slots_per_group == 0 || compact_->Empty()) return;
    const bool over_shared =
        SaturatingAddBytes(mem_bytes_, delta) >= shared_trim_threshold;
    const bool over_budget =
        (reserved != nullptr && !*reserved) || would_exceed_with_delta(delta);
    if (!over_shared && !over_budget) return;
    if (TrimUnusedSumStorage() == 0) return;
    if (reserved != nullptr && !*reserved && grant_cache_.has_value() &&
        delta > 0) {
      *reserved = grant_cache_->Reserve(delta);
    }
  };
  compact_gids_.resize(active_rows);
  size_t agg_batch_start = 0;
  const auto& updates = compact_->layout.updates;
  const size_t width = updates.size();
  const bool jit_enabled = width <= 32 && stage_jit_enabled_;
  const AggStateLayout& compact_sl = compact_->state_layout;
  auto apply_scalar_one_row =
      [&](size_t idx, uint32_t weight,
          std::span<const uint8_t> skip_aggs = {}) -> Status {
    const bool has_skip = !skip_aggs.empty();
    uint8_t* rec = compact_->GroupPtr(compact_gids_[idx]);
    auto active = [&](size_t a, const CompactAggInputView& av, size_t r) {
      return !(has_skip && skip_aggs[a]) && aggregates_[updates[a]] &&
             !av.all_null && !(av.has_nulls && av.IsNull(r));
    };
    // Preflight every fallible transition before touching any mutable field.
    for (size_t a = 0; a < width; ++a) {
      const auto& av = compact_agg_views_[updates[a]];
      const size_t r = av.RowAt(rows, idx);
      if (!active(a, av, r)) continue;
      const AggFieldLayout& f = compact_sl.fields[a];
      if (av.is_partial_bytes) {
        int64_t pc = 0;
        std::memcpy(&pc, av.slices[r].View().data(), sizeof(pc));
        if (AggStateLayout::LoadI64(rec, f.count_offset) > INT64_MAX - pc) {
          return StatusError(SC::kIsInfinity, "aggregate count overflow");
        }
      } else if (av.agg_type != AT::kAnyValue && f.has_count) {
        RETURN_IF_FAIL(CheckAggregateCount(
            AggStateLayout::LoadI64(rec, f.count_offset), weight));
      }
    }
    for (size_t a = 0; a < width; ++a) {
      const auto& av = compact_agg_views_[updates[a]];
      const size_t r = av.RowAt(rows, idx);
      if (!active(a, av, r)) continue;
      const AggFieldLayout& f = compact_sl.fields[a];
      switch (av.agg_type) {
        case AT::kCount:
          AggStateLayout::StoreI64(
              rec, f.count_offset,
              AggStateLayout::LoadI64(rec, f.count_offset) + weight);
          break;
        case AT::kSum:
        case AT::kAvg:
          if (av.is_partial_bytes) {
            RETURN_IF_FAIL(compact_->ApplyPartialSumAvgBlob(
                rec, f, av.agg_type, av.slices[r].View()));
            break;
          }
          if (av.col_type == VT::kNumeric) {
            const bool allow_wide_defer =
                aggregates_[updates[a]]->GetPartialMode() !=
                PartialAggMode::kNone;
            if (av.decimal_layout == DecimalLayout::kDec64 &&
                av.i64 != nullptr) {
              RETURN_IF_FAIL(compact_->AddDec64Value(rec, f, av.i64[r],
                                                     av.decimal_scale, weight,
                                                     allow_wide_defer));
            } else {
              Numeric128 nv;
              RETURN_IF_FAIL(CompactState::ReadNumericAt(av, r, &nv));
              for (uint32_t k = 0; k < weight; ++k) {
                RETURN_IF_FAIL(
                    compact_->AddNumericValue(rec, f, nv, allow_wide_defer));
              }
            }
            if (f.has_count) {
              AggStateLayout::StoreI64(
                  rec, f.count_offset,
                  AggStateLayout::LoadI64(rec, f.count_offset) + weight);
            }
            break;
          }
          if (av.i64 != nullptr && av.is_unsigned) {
            const uint8_t cur_k = compact_->GetKind(rec, f);
            const platform::UInt128 prior =
                cur_k == CompactState::kKindEmpty
                    ? platform::UInt128{0}
                    : CompactState::LoadUInt128(rec, f);
            const platform::UInt128 next =
                prior + static_cast<platform::UInt128>(
                            static_cast<uint64_t>(av.i64[r])) *
                            weight;
            const PartialAggMode pmode =
                aggregates_[updates[a]]->GetPartialMode();
            if (av.agg_type == AT::kSum && pmode != PartialAggMode::kPartial &&
                pmode != PartialAggMode::kCombine &&
                next > platform::UInt128{UINT64_MAX}) {
              return StatusError(SC::kIsInfinity, "uint64 overflow in SUM");
            }
            CompactState::StoreUInt128(rec, f, next);
            compact_->SetKind(rec, f, CompactState::kKindUInt64);
            if (f.has_count) {
              AggStateLayout::StoreI64(
                  rec, f.count_offset,
                  AggStateLayout::LoadI64(rec, f.count_offset) + weight);
            }
            break;
          }
          if (av.i64 != nullptr) {
            const uint8_t cur_k = compact_->GetKind(rec, f);
            const platform::Int128 prior =
                cur_k == CompactState::kKindEmpty
                    ? platform::Int128{0}
                    : AggStateLayout::LoadInt128(rec, f);
            AggStateLayout::StoreInt128(
                rec, f,
                static_cast<platform::Int128>(av.i64[r]) * weight + prior);
            compact_->SetKind(rec, f, CompactState::kKindInt64);
            if (f.has_count) {
              AggStateLayout::StoreI64(
                  rec, f.count_offset,
                  AggStateLayout::LoadI64(rec, f.count_offset) + weight);
            }
            break;
          }
          for (uint32_t k = 0; k < weight; ++k)
            compact_->AddDoubleExactLazy(rec, f, av.DoubleAt(r));
          break;
        case AT::kMin:
        case AT::kMax: {
          const bool is_min = (av.agg_type == AT::kMin);
          const uint8_t cur_k = compact_->GetKind(rec, f);
          if (av.col_type == VT::kNumeric) {
            Numeric128 nv;
            RETURN_IF_FAIL(CompactState::ReadNumericAt(av, r, &nv));
            if (cur_k == CompactState::kKindEmpty) {
              compact_->SetKind(rec, f, CompactState::kKindDec128);
              CompactState::StoreNumericRaw(rec, f, nv);
            } else {
              const Numeric128 cur = Numeric128::FromRaw(
                  AggStateLayout::LoadI64(rec, f.high_offset),
                  static_cast<uint64_t>(
                      AggStateLayout::LoadI64(rec, f.value_offset)),
                  CompactState::LoadScale(rec, f));
              const int cmp = Numeric128::Compare(nv, cur);
              if (is_min ? (cmp < 0) : (cmp > 0)) {
                CompactState::StoreNumericRaw(rec, f, nv);
              }
            }
            if (f.has_count) {
              AggStateLayout::StoreI64(
                  rec, f.count_offset,
                  AggStateLayout::LoadI64(rec, f.count_offset) + weight);
            }
          } else if (av.i64 != nullptr && av.is_unsigned) {
            const auto val = static_cast<uint64_t>(av.i64[r]);
            if (cur_k == CompactState::kKindEmpty) {
              compact_->SetKind(rec, f, CompactState::kKindUInt64);
              AggStateLayout::StoreI64(rec, f.value_offset,
                                       static_cast<int64_t>(val));
            } else {
              const auto cur = static_cast<uint64_t>(
                  AggStateLayout::LoadI64(rec, f.value_offset));
              if (is_min ? (val < cur) : (val > cur)) {
                AggStateLayout::StoreI64(rec, f.value_offset,
                                         static_cast<int64_t>(val));
              }
            }
            if (f.has_count) {
              AggStateLayout::StoreI64(
                  rec, f.count_offset,
                  AggStateLayout::LoadI64(rec, f.count_offset) + weight);
            }
          } else if (av.i64 != nullptr) {
            const int64_t val = av.i64[r];
            const uint8_t kind = CompactState::IntExtremeKind(av.col_type);
            if (cur_k == CompactState::kKindEmpty) {
              compact_->SetKind(rec, f, kind);
              AggStateLayout::StoreI64(rec, f.value_offset, val);
              if (f.has_count) {
                AggStateLayout::StoreI64(rec, f.count_offset, weight);
              }
            } else {
              const int64_t cur = AggStateLayout::LoadI64(rec, f.value_offset);
              if (is_min ? (val < cur) : (val > cur)) {
                AggStateLayout::StoreI64(rec, f.value_offset, val);
              }
              if (f.has_count) {
                AggStateLayout::StoreI64(
                    rec, f.count_offset,
                    AggStateLayout::LoadI64(rec, f.count_offset) + weight);
              }
            }
          } else {
            const double val = av.DoubleAt(r);
            if (std::isnan(val)) {
              compact_->SetKind(rec, f, CompactState::kKindNan);
            } else if (cur_k == CompactState::kKindEmpty) {
              compact_->SetKind(rec, f, CompactState::kKindDouble);
              CompactState::StoreDouble(rec, f, val);
            } else if (cur_k == CompactState::kKindDouble) {
              const double cur = CompactState::LoadDouble(rec, f);
              if (is_min ? (val < cur) : (val > cur)) {
                CompactState::StoreDouble(rec, f, val);
              }
            }
            if (f.has_count) {
              AggStateLayout::StoreI64(
                  rec, f.count_offset,
                  AggStateLayout::LoadI64(rec, f.count_offset) + weight);
            }
          }
          break;
        }
        case AT::kAnyValue: {
          const uint8_t cur_k = compact_->GetKind(rec, f);
          if (cur_k != CompactState::kKindEmpty) break;
          if (av.col_type == VT::kVarChar) {
            ASSIGN_OR_RETURN(
                int64_t, h,
                compact_->InternAggStringChecked(av.slices[r].View()));
            AggStateLayout::StoreI64(rec, f.value_offset, h);
            compact_->SetKind(rec, f, CompactState::kKindVarChar);
          } else if (av.col_type == VT::kTimestamp ||
                     av.col_type == VT::kDatetime) {
            CompactState::StoreTimestampRaw(rec, f, agg_ts_ptrs[updates[a]][r]);
            compact_->SetKind(rec, f,
                              av.col_type == VT::kTimestamp
                                  ? CompactState::kKindTimestamp
                                  : CompactState::kKindDatetime);
          } else if (av.col_type == VT::kNumeric) {
            Numeric128 nv;
            RETURN_IF_FAIL(CompactState::ReadNumericAt(av, r, &nv));
            CompactState::StoreNumericRaw(rec, f, nv);
            compact_->SetKind(rec, f, CompactState::kKindDec128);
          } else if (av.i64 != nullptr && av.is_unsigned) {
            AggStateLayout::StoreI64(rec, f.value_offset, av.i64[r]);
            compact_->SetKind(rec, f, CompactState::kKindUInt64);
          } else if (av.i64 != nullptr) {
            AggStateLayout::StoreI64(rec, f.value_offset, av.i64[r]);
            compact_->SetKind(rec, f,
                              CompactState::IntExtremeKind(av.col_type));
          } else {
            CompactState::StoreDouble(rec, f, av.DoubleAt(r));
            compact_->SetKind(rec, f, CompactState::kKindDouble);
          }
          if (f.has_count) {
            AggStateLayout::StoreI64(rec, f.count_offset, 1);
          }
          break;
        }
        default:
          return StatusError(SC::kInvalidArgument,
                             "unsupported compact aggregate op");
      }
    }
    return Status::kSuccess;
  };
  struct PreparedGroupedJit {
    const JitInt64Kernels* kernel{nullptr};
    bool use_sub_rec{false};
    bool all_skipped{false};
    size_t sub_width{0};
    std::array<size_t, 32> sub_to_full{};
    std::array<const int64_t*, 32> col_vals{};
    std::array<const uint64_t*, 32> col_nulls{};
    std::array<uint8_t, 32> col_scales{};
  };
  size_t grouped_jit_observed_end = 0;
  auto prepare_grouped_jit =
      [&](size_t range_end, std::span<const uint8_t> skip_aggs,
          size_t max_sub_rec_bytes) -> PreparedGroupedJit {
    PreparedGroupedJit prep;
    const bool has_skip = !skip_aggs.empty();
    if (!jit_enabled || (has_skip && ng != 0) || width == 0) {
      return prep;
    }
    static_assert(CompactState::kKindDouble == 3U);
    static_assert(CompactState::kKindExact == 5U);
    static_assert(CompactState::kKindDec64 == 7U);
    static_assert(CompactState::kKindDec128 == 8U);
    static_assert(CompactState::kKindMask == 0x0FU);
    std::array<JitGroupAggSpec, 32> specs{};
    bool can_jit = true;
    for (size_t a = 0; a < width; ++a) {
      if (has_skip && skip_aggs[a]) {
        continue;
      }
      if (aggregates_[updates[a]] == nullptr) {
        if (has_skip) continue;
        can_jit = false;
        break;
      }
      const CompactAggInputView& av = compact_agg_views_[updates[a]];
      const AggFieldLayout& f = compact_sl.fields[a];
      if (has_skip &&
          (f.has_exact_bit ||
           (f.has_tag && compact_->GetKind(compact_->GroupPtr(0), f) ==
                             CompactState::kKindExact))) {
        can_jit = false;
        break;
      }
      const size_t si = prep.sub_width;
      if (av.is_count_star) {
        specs[si] = {.kind = JitStageAggKind::kCountStar, .needs_count = true};
        prep.sub_to_full[prep.sub_width++] = a;
        continue;
      }
      if (av.all_null) {
        if (has_skip) continue;
        can_jit = false;
        break;
      }
      if (av.has_nulls) {
        const auto& bits = av.nulls;
        if (bits.size() < (av.size + 63) / 64) {
          can_jit = false;
          break;
        }
        prep.col_nulls[si] = bits.data();
      }
      if (av.agg_type == AT::kCount) {
        specs[si] = {.kind = JitStageAggKind::kCountExpr,
                     .nullable = av.has_nulls,
                     .needs_count = true};
        prep.col_vals[si] = nullptr;
      } else if (av.is_unsigned || f.static_kind == CompactState::kKindUInt64) {
        can_jit = false;
        break;
      } else if (f.has_scale || av.col_type == VT::kNumeric) {
        if (av.col_type == VT::kNumeric && f.has_tag && f.has_scale &&
            f.has_count && !has_skip &&
            av.decimal_layout == DecimalLayout::kDec64 && av.i64 != nullptr &&
            av.decimal_scale <= Numeric128::kMaxScale &&
            (av.agg_type == AT::kSum || av.agg_type == AT::kAvg)) {
          specs[si] = {.kind = JitStageAggKind::kSumInt64,
                       .meta_kind_byte = CompactState::kKindDec64,
                       .nullable = av.has_nulls,
                       .needs_count = true,
                       .polymorphic = true,
                       .needs_scale = true};
          prep.col_vals[si] = av.i64;
          prep.col_scales[si] = av.decimal_scale;
        } else {
          can_jit = false;
          break;
        }
      } else if (av.agg_type == AT::kSum || av.agg_type == AT::kAvg) {
        if (av.i64 != nullptr) {
          specs[si] = {.kind = JitStageAggKind::kSumInt64,
                       .meta_kind_byte = CompactState::kKindInt64,
                       .nullable = av.has_nulls,
                       .needs_count = f.has_count,
                       .polymorphic = f.has_tag};
          prep.col_vals[si] = av.i64;
        } else if (av.f64 != nullptr && !has_skip) {
          specs[si] = {.kind = JitStageAggKind::kSumDouble,
                       .meta_kind_byte = CompactState::kKindDouble,
                       .nullable = av.has_nulls,
                       .lazy_exact_f64 = true,
                       .needs_count = f.has_count,
                       .polymorphic = f.has_tag};
          prep.col_vals[si] = reinterpret_cast<const int64_t*>(av.f64);
        } else {
          can_jit = false;
          break;
        }
      } else if (av.agg_type == AT::kMin || av.agg_type == AT::kMax) {
        const bool is_min = (av.agg_type == AT::kMin);
        if (av.i64 != nullptr) {
          specs[si] = {
              .kind = is_min ? JitStageAggKind::kMinInt64
                             : JitStageAggKind::kMaxInt64,
              .meta_kind_byte = CompactState::IntExtremeKind(av.col_type),
              .nullable = av.has_nulls,
              .needs_count = f.has_count,
              .polymorphic = f.has_tag};
          prep.col_vals[si] = av.i64;
        } else if (av.f64 != nullptr) {
          specs[si] = {.kind = is_min ? JitStageAggKind::kMinDouble
                                      : JitStageAggKind::kMaxDouble,
                       .meta_kind_byte = CompactState::kKindDouble,
                       .nullable = av.has_nulls,
                       .needs_count = f.has_count,
                       .polymorphic = f.has_tag};
          prep.col_vals[si] = reinterpret_cast<const int64_t*>(av.f64);
        } else {
          can_jit = false;
          break;
        }
      } else {
        can_jit = false;
        break;
      }
      specs[si].logical = !av.is_physical_col;
      prep.sub_to_full[prep.sub_width++] = a;
    }
    if (can_jit && has_skip && prep.sub_width == 0) {
      prep.all_skipped = true;
      return prep;
    }
    if (!can_jit || prep.sub_width == 0) {
      return prep;
    }
    const auto shape =
        std::span<const JitGroupAggSpec>(specs.data(), prep.sub_width);
    auto layout_compatible = [&](const AggStateLayout& ksl) {
      if (!has_skip) return ksl == compact_sl;
      if (ksl.record_bytes > max_sub_rec_bytes ||
          ksl.fields.size() != prep.sub_width) {
        return false;
      }
      for (size_t si = 0; si < prep.sub_width; ++si) {
        const AggFieldLayout& sf = compact_sl.fields[prep.sub_to_full[si]];
        const AggFieldLayout& df = ksl.fields[si];
        if (sf.has_count != df.has_count || sf.has_value != df.has_value ||
            sf.has_high != df.has_high || sf.has_tag != df.has_tag ||
            sf.has_scale != df.has_scale ||
            sf.needs_non_empty_bit != df.needs_non_empty_bit ||
            sf.has_nan_bit != df.has_nan_bit || df.has_exact_bit) {
          return false;
        }
      }
      return true;
    };
    if (!std::ranges::equal(group_agg_jit_specs_, shape)) {
      group_agg_jit_specs_.assign(shape.begin(), shape.end());
      group_agg_jit_.reset();
      group_agg_jit_lookup_done_ = false;
      // Check the planned layout before invoking LLVM so an incompatible
      // shape never yields a compiled-but-never-executed kernel.
      group_agg_jit_attempted_ =
          !layout_compatible(AggStateLayout::Build(shape));
    }
    const size_t observe_rows = range_end > grouped_jit_observed_end
                                    ? (range_end - grouped_jit_observed_end)
                                    : 0;
    if (batch_threshold_ != SIZE_MAX && range_end > 0) {
      if (!group_agg_jit_rows_) {
        group_agg_jit_rows_ = std::make_shared<std::atomic<size_t>>(0);
      }
      bool reached = false;
      if (observe_rows > 0) {
        grouped_jit_observed_end = range_end;
        reached = R4bGate::ObserveRows(*group_agg_jit_rows_, observe_rows,
                                       batch_threshold_);
      } else {
        reached = group_agg_jit_rows_->load(std::memory_order_relaxed) >=
                  batch_threshold_;
      }
      if (!group_agg_jit_attempted_) {
        if (reached && !reduce_stage_pending_) {
          group_agg_jit_attempted_ = true;
          group_agg_jit_ = JitInt64Kernels::CompileGroupedAggStage(shape);
          if (ctx) ctx->JitSink().RecordIfFresh(group_agg_jit_);
        } else if (!group_agg_jit_lookup_done_) {
          group_agg_jit_lookup_done_ = true;
          if (auto cached = JitInt64Kernels::LookupGroupedAggStage(shape)) {
            group_agg_jit_ = std::move(cached);
            group_agg_jit_attempted_ = true;
          }
        }
      }
    }
    if (group_agg_jit_ && layout_compatible(group_agg_jit_->AggLayout())) {
      prep.kernel = &*group_agg_jit_;
      prep.use_sub_rec = has_skip;
    }
    return prep;
  };
  auto alloc_exact_sums = [](void* raw, size_t need,
                             ExactF64Sum** out) noexcept -> bool {
    auto* self = static_cast<OocGroupAggSink*>(raw);
    auto& sums = self->compact_->sums;
    const size_t before = sums.size();
    const size_t actual = before + self->compact_->wide_numerics.size();
    if (need > std::numeric_limits<size_t>::max() - actual) return false;
    const size_t after = actual + need;
    size_t delta = 0;
    if (after > self->charged_sum_slots_) {
      const size_t extra = after - self->charged_sum_slots_;
      if (extra > std::numeric_limits<size_t>::max() / kSumStorageBytes) {
        return false;
      }
      delta = extra * kSumStorageBytes;
      if (WouldExceedGroupBudget(
              self->compact_->Size(), self->mem_bytes_, self->budget_bytes_,
              self->partition_.Partitioned(), self->partition_.Shared(),
              self->partition_.TotalWith(self->mem_bytes_),
              self->partition_.Limit(), delta)) {
        return false;
      }
      if (self->grant_cache_.has_value() &&
          !self->grant_cache_->Reserve(delta)) {
        return false;
      }
    }
    try {
      for (size_t i = 0; i < need; ++i) out[i] = &sums.emplace_back();
    } catch (const std::bad_alloc&) {
      while (sums.size() > before) sums.pop_back();
      if (delta > 0 && self->grant_cache_.has_value()) {
        self->grant_cache_->Release(delta);
      }
      return false;
    }
    if (delta > 0) {
      self->ChargeMemBytes(delta);
      self->charged_sum_slots_ = after;
      if (!self->partition_.Partitioned()) {
        ObserveOocPeakMemory(self->mem_bytes_,
                             &self->last_reported_peak_bytes_);
      }
    }
    return true;
  };
  auto apply_aggregates =
      [&](size_t range_begin, size_t range_end,
          std::span<const uint8_t> skip_aggs = {}) -> Status {
    if (range_begin >= range_end || width == 0) {
      return Status::kSuccess;
    }
    const bool has_skip = !skip_aggs.empty();
    const uint32_t* gids = compact_gids_.data();
    const AggStateLayout& sl = compact_sl;
    // Columnar batch fast path for `PartialAggMode` (`kCombine`/`kFinal`)
    // columns: processes every validated partial-state column in a tight
    // per-column loop without double-decoding `ExactF64Sum` or row-by-row
    // dispatch.
    if (any_partial_bytes_col && multiplicities.empty() && !has_skip) {
      bool all_partial_cols = true;
      for (size_t a = 0; a < width; ++a) {
        if (aggregates_[updates[a]] == nullptr) continue;
        if (!compact_agg_views_[updates[a]].is_partial_bytes) {
          all_partial_cols = false;
          break;
        }
      }
      if (all_partial_cols) {
        // Preflight count overflow across all partial columns before mutating.
        for (size_t a = 0; a < width; ++a) {
          const size_t u = updates[a];
          if (aggregates_[u] == nullptr) continue;
          const auto& av = compact_agg_views_[u];
          if (av.all_null) continue;
          const AggFieldLayout& f = sl.fields[a];
          const StringSlice* slices = av.slices;
          const bool has_nulls = av.has_nulls;
          for (size_t idx = range_begin; idx < range_end; ++idx) {
            const size_t r = av.RowAt(rows, idx);
            if (has_nulls && av.IsNull(r)) continue;
            int64_t pc = 0;
            std::memcpy(&pc, slices[r].View().data(), sizeof(pc));
            const uint8_t* rec = compact_->GroupPtr(gids[idx]);
            if (AggStateLayout::LoadI64(rec, f.count_offset) > INT64_MAX - pc) {
              return StatusError(SC::kIsInfinity, "aggregate count overflow");
            }
          }
        }
        for (size_t a = 0; a < width; ++a) {
          const size_t u = updates[a];
          if (aggregates_[u] == nullptr) continue;
          const auto& av = compact_agg_views_[u];
          if (av.all_null) continue;
          const AggFieldLayout& f = sl.fields[a];
          const StringSlice* slices = av.slices;
          const bool has_nulls = av.has_nulls;
          const auto bkind = partial_blob_kinds[u];
          if (bkind == CompactState::PartialBlobKind::kSignedInt64) {
            for (size_t idx = range_begin; idx < range_end; ++idx) {
              const size_t r = av.RowAt(rows, idx);
              if (has_nulls && av.IsNull(r)) continue;
              const char* p = slices[r].View().data();
              int64_t pc = 0;
              platform::Int128 ptot = 0;
              std::memcpy(&pc, p, sizeof(pc));
              if (pc == 0) continue;
              std::memcpy(&ptot, p + sizeof(pc), sizeof(ptot));
              uint8_t* rec = compact_->GroupPtr(gids[idx]);
              const uint8_t cur_k = compact_->GetKind(rec, f);
              if (cur_k == CompactState::kKindInt64) {
                AggStateLayout::StoreInt128(
                    rec, f, AggStateLayout::LoadInt128(rec, f) + ptot);
                AggStateLayout::StoreI64(
                    rec, f.count_offset,
                    AggStateLayout::LoadI64(rec, f.count_offset) + pc);
              } else if (cur_k == CompactState::kKindEmpty) {
                AggStateLayout::StoreInt128(rec, f, ptot);
                compact_->SetKind(rec, f, CompactState::kKindInt64);
                AggStateLayout::StoreI64(
                    rec, f.count_offset,
                    AggStateLayout::LoadI64(rec, f.count_offset) + pc);
              } else {
                RETURN_IF_FAIL(compact_->ApplyPartialSumAvgBlob(
                    rec, f, av.agg_type, slices[r].View()));
              }
            }
          } else if (bkind == CompactState::PartialBlobKind::kUint64) {
            for (size_t idx = range_begin; idx < range_end; ++idx) {
              const size_t r = av.RowAt(rows, idx);
              if (has_nulls && av.IsNull(r)) continue;
              const char* p = slices[r].View().data();
              int64_t pc = 0;
              platform::Int128 ptot = 0;
              std::memcpy(&pc, p, sizeof(pc));
              if (pc == 0) continue;
              std::memcpy(&ptot, p + sizeof(pc), sizeof(ptot));
              uint8_t* rec = compact_->GroupPtr(gids[idx]);
              const uint8_t cur_k = compact_->GetKind(rec, f);
              const auto rhs = static_cast<platform::UInt128>(ptot);
              if (cur_k == CompactState::kKindUInt64) {
                CompactState::StoreUInt128(
                    rec, f, CompactState::LoadUInt128(rec, f) + rhs);
                AggStateLayout::StoreI64(
                    rec, f.count_offset,
                    AggStateLayout::LoadI64(rec, f.count_offset) + pc);
              } else if (cur_k == CompactState::kKindEmpty) {
                CompactState::StoreUInt128(rec, f, rhs);
                compact_->SetKind(rec, f, CompactState::kKindUInt64);
                AggStateLayout::StoreI64(
                    rec, f.count_offset,
                    AggStateLayout::LoadI64(rec, f.count_offset) + pc);
              } else {
                RETURN_IF_FAIL(compact_->ApplyPartialSumAvgBlob(
                    rec, f, av.agg_type, slices[r].View()));
              }
            }
          } else {
            for (size_t idx = range_begin; idx < range_end; ++idx) {
              const size_t r = av.RowAt(rows, idx);
              if (has_nulls && av.IsNull(r)) continue;
              uint8_t* rec = compact_->GroupPtr(gids[idx]);
              RETURN_IF_FAIL(compact_->ApplyPartialSumAvgBlob(
                  rec, f, av.agg_type, slices[r].View()));
            }
          }
        }
        return Status::kSuccess;
      }
    }
    std::array<uint64_t, 128> sub_rec_words;
    auto copy_agg_field = [](const uint8_t* src, const AggStateLayout& src_sl,
                             const AggFieldLayout& sf, uint8_t* dst,
                             const AggStateLayout& dst_sl,
                             const AggFieldLayout& df) noexcept {
      if (sf.has_count) {
        AggStateLayout::StoreI64(dst, df.count_offset,
                                 AggStateLayout::LoadI64(src, sf.count_offset));
      }
      if (sf.has_value) {
        AggStateLayout::StoreI64(dst, df.value_offset,
                                 AggStateLayout::LoadI64(src, sf.value_offset));
      }
      if (sf.has_high) {
        AggStateLayout::StoreI64(dst, df.high_offset,
                                 AggStateLayout::LoadI64(src, sf.high_offset));
      }
      if (sf.has_tag) {
        dst[df.tag_offset] = src[sf.tag_offset];
      }
      if (sf.needs_non_empty_bit) {
        if (AggStateLayout::TestBit(src, src_sl.non_empty_offset,
                                    sf.non_empty_bit)) {
          AggStateLayout::SetBit(dst, dst_sl.non_empty_offset,
                                 df.non_empty_bit);
        } else {
          AggStateLayout::ClearBit(dst, dst_sl.non_empty_offset,
                                   df.non_empty_bit);
        }
      }
      if (sf.has_nan_bit) {
        if (AggStateLayout::TestBit(src, src_sl.nan_offset, sf.nan_bit)) {
          AggStateLayout::SetBit(dst, dst_sl.nan_offset, df.nan_bit);
        } else {
          AggStateLayout::ClearBit(dst, dst_sl.nan_offset, df.nan_bit);
        }
      }
    };
    const PreparedGroupedJit prep =
        prepare_grouped_jit(range_end, skip_aggs, sizeof(sub_rec_words));
    if (prep.all_skipped) {
      return Status::kSuccess;
    }
    const JitInt64Kernels* kernel = prep.kernel;
    const bool use_sub_rec = prep.use_sub_rec;
    // Group IDs and evaluated operands form the complete transition
    // input. Compare only adjacent rows, retaining all SQL error order.
    // Exact floating sums are never multiplied or reassociated.
    const bool repeatable =
        !has_skip && multiplicities.empty() &&
        (weight_operand_ ? weight_operand_->use : compact_->layout.use) !=
            HighMultiplicity::Use::kOrdered &&
        std::ranges::none_of(updates, [&](size_t a) {
          const auto& v = compact_agg_views_[a];
          return v.is_partial_bytes || v.agg_type == AT::kAvg ||
                 (v.agg_type == AT::kSum && v.f64);
        });
    auto equivalent = [&](size_t left, size_t right) {
      if (rows[left] == rows[right]) return true;
      for (const size_t a : updates) {
        const auto& v = compact_agg_views_[a];
        if (v.is_count_star || v.all_null) continue;
        const size_t l = v.RowAt(rows, left);
        const size_t r = v.RowAt(rows, right);
        if (v.has_nulls) {
          if (v.IsNull(l) != v.IsNull(r)) return false;
          if (v.IsNull(l)) continue;
        }
        if (v.agg_type == AT::kCount) continue;
        if (v.col_type == VT::kNumeric) {
          if (!CompactState::SameNumericCell(v, l, r)) return false;
          continue;
        }
        if (v.col_type == VT::kVarChar && v.slices != nullptr) {
          if (v.slices[l].View() != v.slices[r].View()) return false;
          continue;
        }
        if ((v.col_type == VT::kTimestamp || v.col_type == VT::kDatetime) &&
            agg_ts_ptrs[a] != nullptr) {
          if (agg_ts_ptrs[a][l] != agg_ts_ptrs[a][r]) return false;
          continue;
        }
        if (v.i64 && v.i64[l] != v.i64[r]) return false;
        if (v.f64 && std::bit_cast<uint64_t>(v.DoubleAt(l)) !=
                         std::bit_cast<uint64_t>(v.DoubleAt(r)))
          return false;
      }
      return true;
    };
    const bool fold_runs =
        repeatable && PipelineStateBatch::HasRepeatedSample(
                          gids, range_begin, range_end, equivalent);
    while (range_begin < range_end) {
      PipelineStateBatch batch;
      batch.groups = gids;
      batch.begin = range_begin;
      batch.end = fold_runs ? std::min(range_end, range_begin + batch.kCapacity)
                            : range_end;
      const size_t saved = fold_runs ? batch.BindMultiplicity(equivalent) : 0;
      folded_rows_ += saved;
      while (range_begin < batch.end) {
        const auto* weights =
            !multiplicities.empty() ? multiplicities.data() + range_begin
            : saved ? batch.weights + (range_begin - batch.begin)
                    : nullptr;
        if (kernel) {
          uint8_t* state_ptr = compact_->GroupPtr(0);
          if (use_sub_rec) {
            const AggStateLayout& ksl = kernel->AggLayout();
            const size_t nwords = (ksl.record_bytes + 7U) / 8U;
            std::fill_n(sub_rec_words.data(), nwords, uint64_t{0});
            auto* sub_ptr = reinterpret_cast<uint8_t*>(sub_rec_words.data());
            for (size_t si = 0; si < prep.sub_width; ++si) {
              copy_agg_field(state_ptr, sl, sl.fields[prep.sub_to_full[si]],
                             sub_ptr, ksl, ksl.fields[si]);
            }
            state_ptr = sub_ptr;
          }
          const size_t rec_bytes = kernel->AggLayout().record_bytes;
          const size_t state_bytes = (ng == 0 || use_sub_rec || rec_bytes == 0)
                                         ? size_t{0}
                                     : (compact_->Size() > SIZE_MAX / rec_bytes)
                                         ? SIZE_MAX
                                         : compact_->Size() * rec_bytes;
          const bool single_logical =
              ng == 0 && prep.sub_width == 1 &&
              !compact_agg_views_[prep.sub_to_full[0]].is_physical_col;
          JitInt64Kernels::GroupedAggStageArgs args{};
          args.gids = ng == 0 ? nullptr : gids + range_begin;
          args.col_vals = prep.col_vals.data();
          args.col_nulls = prep.col_nulls.data();
          args.col_scales = prep.col_scales.data();
          args.state_buf = state_ptr;
          args.mapping = single_logical ? nullptr : rows.indices;
          args.offset = range_begin;
          args.multiplicities = weights;
          args.encoding =
              multiplicities.empty()
                  ? JitInt64Kernels::GroupedAggEncoding::kExpanded
                  : JitInt64Kernels::GroupedAggEncoding::kRepresentatives;
          args.state_bytes = state_bytes;
          args.count = batch.end - range_begin;
          if (!use_sub_rec) {
            args.alloc_exact_sums = alloc_exact_sums;
            args.alloc_exact_sums_ctx = this;
          }
          const size_t done = kernel->RunGroupedAggStage(args);
          if (done == SIZE_MAX) return Status::kMemoryLimitExceeded;
          if (use_sub_rec && done > 0) {
            const AggStateLayout& ksl = kernel->AggLayout();
            uint8_t* rec0 = compact_->GroupPtr(0);
            for (size_t si = 0; si < prep.sub_width; ++si) {
              copy_agg_field(state_ptr, ksl, ksl.fields[si], rec0, sl,
                             sl.fields[prep.sub_to_full[si]]);
            }
          }
          ++group_agg_jit_batches_;
          range_begin += done;
          if (range_begin == batch.end) break;
        }
        const uint32_t weight =
            multiplicities.empty()
                ? (saved ? batch.weights[range_begin - batch.begin] : 1)
                : multiplicities[range_begin];
        RETURN_IF_FAIL(apply_scalar_one_row(range_begin, weight, skip_aggs));
        range_begin += multiplicities.empty() ? weight : 1;
      }
    }
    return Status::kSuccess;
  };
  if (ng == 0) {
    // The empty key has one state tuple and no hash table. The group ID
    // vector is value-initialized and never receives nonzero IDs.
    if (compact_->Empty()) {
      if (grant_cache_ && !grant_cache_->Reserve(group_cost)) return demote();
      ChargeMemBytes(group_cost);
      charged_sum_slots_ += sum_slots_per_group;
      compact_->ResizeGroups(1);
      compact_->num_groups = 1;
    }
    if (multiplicities.empty() && active_rows > 0 && width > 0 &&
        active_rows <= static_cast<size_t>(INT64_MAX)) {
      const int64_t active_i64 = static_cast<int64_t>(active_rows);
      uint8_t* rec0 = compact_->GroupPtr(0);
      bool all_counts_fit = true;
      for (size_t a = 0; a < width; ++a) {
        const AggFieldLayout& f = compact_->state_layout.fields[a];
        if (f.has_count && AggStateLayout::LoadI64(rec0, f.count_offset) >
                               INT64_MAX - active_i64) {
          all_counts_fit = false;
          break;
        }
      }
      if (all_counts_fit) {
        // For single-aggregate dense SUM/AVG(DOUBLE) with JIT available,
        // stage into a stack-local ExactF64Sum exposed as kKindExact on rec0
        // so GroupedAggStage enters its LLVM K5b SIMD loop directly while
        // keeping prior state untouched on mid-tile Wide OOM or all-NULL input.
        if (width == 1 && jit_enabled && JitInt64Kernels::Available() &&
            aggregates_[updates[0]] != nullptr) {
          const CompactAggInputView& av0 = compact_agg_views_[updates[0]];
          const bool dense0 = !av0.is_physical_col || rows.indices == nullptr;
          const bool nulls_ok =
              !av0.has_nulls || av0.nulls.size() >= (av0.size + 63) / 64;
          if (!av0.is_count_star && !av0.all_null && av0.f64 != nullptr &&
              (av0.agg_type == AT::kSum || av0.agg_type == AT::kAvg) &&
              dense0 && nulls_ok) {
            const AggFieldLayout& f0 = compact_->state_layout.fields[0];
            const uint8_t kind0 = compact_->GetKind(rec0, f0);
            const int64_t prev_count =
                f0.has_count ? AggStateLayout::LoadI64(rec0, f0.count_offset)
                             : 0;
            // Seed a nonzero count while staging so CompactState::GetKind sees
            // kKindExact (not kKindEmpty) for monomorphic AVG(DOUBLE) if
            // apply_aggregates falls back to AddDoubleExactLazy.
            const int64_t seed_count = prev_count > 0 ? prev_count : 1;
            const bool seed_fits =
                !f0.has_count ||
                active_rows <= static_cast<size_t>(INT64_MAX - seed_count);
            if ((f0.has_tag || f0.has_exact_bit) && seed_fits &&
                (kind0 == CompactState::kKindEmpty ||
                 kind0 == CompactState::kKindDouble ||
                 kind0 == CompactState::kKindExact)) {
              const int64_t prev_val =
                  AggStateLayout::LoadI64(rec0, f0.value_offset);
              ExactF64Sum local;
              Status st = Status::kSuccess;
              int64_t added_count = 0;
              {
                // Restore rec0 on every exit (including exceptions) so &local
                // can never dangle and a failed batch leaves the prior
                // accumulator intact.
                const ScopeExit restore_rec0([&]() noexcept {
                  AggStateLayout::StoreI64(rec0, f0.value_offset, prev_val);
                  compact_->SetKind(rec0, f0, kind0);
                  if (f0.has_count) {
                    AggStateLayout::StoreI64(rec0, f0.count_offset, prev_count);
                  }
                });
                CompactState::StoreExact(rec0, f0, &local);
                compact_->SetKind(rec0, f0, CompactState::kKindExact);
                if (f0.has_count) {
                  AggStateLayout::StoreI64(rec0, f0.count_offset, seed_count);
                }
                try {
                  st = apply_aggregates(0, active_rows);
                } catch (const std::bad_alloc&) {
                  st = Status::kMemoryLimitExceeded;
                }
                if (st.ok() && f0.has_count) {
                  added_count = AggStateLayout::LoadI64(rec0, f0.count_offset) -
                                seed_count;
                }
              }
              RETURN_IF_FAIL(st);
              bool seen = added_count > 0;
              if (!seen && !f0.has_count) {
                std::string hdr;
                local.Append(&hdr);
                seen = !hdr.empty() && (static_cast<uint8_t>(hdr[0]) &
                                        ExactF64Sum::kFlagSeen) != 0;
              }
              if (seen) {
                const bool created = kind0 != CompactState::kKindExact;
                ExactF64Sum* dst =
                    created ? nullptr : CompactState::LoadExact(rec0, f0);
                if (created) {
                  try {
                    dst = &compact_->sums.emplace_back();
                  } catch (const std::bad_alloc&) {
                    return Status::kMemoryLimitExceeded;
                  }
                  if (kind0 == CompactState::kKindDouble &&
                      ExactF64Sum::TryAddBits(
                          dst, static_cast<uint64_t>(prev_val), 1) == 0) {
                    compact_->sums.pop_back();
                    return Status::kMemoryLimitExceeded;
                  }
                }
                try {
                  if (kind0 == CompactState::kKindEmpty) {
                    *dst = std::move(local);
                  } else {
                    dst->Merge(local);
                  }
                } catch (const std::bad_alloc&) {
                  if (created) compact_->sums.pop_back();
                  return Status::kMemoryLimitExceeded;
                }
                CompactState::StoreExact(rec0, f0, dst);
                compact_->SetKind(rec0, f0, CompactState::kKindExact);
                if (f0.has_count) {
                  AggStateLayout::StoreI64(rec0, f0.count_offset,
                                           prev_count + added_count);
                }
              }
              *handled = true;
              return Status::kSuccess;
            }
          }
        }
        std::array<uint8_t, 32> stack_skip{};
        std::vector<uint8_t> heap_skip;
        uint8_t* skip = stack_skip.data();
        if (width > stack_skip.size()) {
          heap_skip.assign(width, 0);
          skip = heap_skip.data();
        }
        std::vector<std::optional<ExactF64Sum>> staged_sums;
        std::vector<int64_t> staged_added;
        std::vector<uint8_t> prior_kinds;
        std::vector<ExactF64Sum*> committed_sums;
        std::vector<uint8_t> merge_into_wide;
        std::array<std::optional<ExactF64Sum>, 32> stack_staged_sums{};
        std::array<int64_t, 32> stack_staged_added{};
        std::array<uint8_t, 32> stack_prior_kinds{};
        std::array<ExactF64Sum*, 32> stack_committed_sums{};
        std::array<uint8_t, 32> stack_merge_into_wide{};
        std::optional<ExactF64Sum>* s_sums = stack_staged_sums.data();
        int64_t* s_added = stack_staged_added.data();
        uint8_t* s_kinds = stack_prior_kinds.data();
        ExactF64Sum** s_committed = stack_committed_sums.data();
        uint8_t* s_wide = stack_merge_into_wide.data();
        if (width > stack_skip.size()) {
          RETURN_IF_FAIL(RunAllocSafe([&] {
            staged_sums.resize(width);
            staged_added.assign(width, 0);
            prior_kinds.assign(width, CompactState::kKindEmpty);
            committed_sums.assign(width, nullptr);
            merge_into_wide.assign(width, 0);
            return Status::kSuccess;
          }));
          s_sums = staged_sums.data();
          s_added = staged_added.data();
          s_kinds = prior_kinds.data();
          s_committed = committed_sums.data();
          s_wide = merge_into_wide.data();
        }
        size_t skipped_count = 0;
        for (size_t a = 0; a < width; ++a) {
          if (aggregates_[updates[a]] == nullptr) continue;
          const CompactAggInputView& av = compact_agg_views_[updates[a]];
          if (av.is_count_star || av.all_null || av.f64 == nullptr ||
              (av.agg_type != AT::kSum && av.agg_type != AT::kAvg)) {
            continue;
          }
          const std::span<const uint32_t> sel =
              (av.is_physical_col && rows.indices != nullptr)
                  ? std::span<const uint32_t>(rows.indices, active_rows)
                  : std::span<const uint32_t>{};
          const AggFieldLayout& f = compact_->state_layout.fields[a];
          s_kinds[a] = compact_->GetKind(rec0, f);
          s_sums[a].emplace();
          RETURN_IF_FAIL(compact_->StageDoubleWindowK5b(
              av, active_rows, av.has_nulls, sel, rec0, f, &*s_sums[a],
              &s_added[a]));
          skip[a] = 1;
          ++skipped_count;
        }
        if (skipped_count > 0) {
          // Phase 1 (fallible, zero mutation of live ExactF64Sum or rec0):
          // validate and stage all K5b slots before committing any slot (#869).
          size_t newly_created_sums = 0;
          auto rollback_sums = [&]() noexcept {
            while (newly_created_sums > 0) {
              compact_->sums.pop_back();
              --newly_created_sums;
            }
          };
          for (size_t a = 0; a < width; ++a) {
            if (!s_sums[a].has_value() || !s_sums[a]->Seen()) continue;
            const AggFieldLayout& f = compact_->state_layout.fields[a];
            const uint8_t kind = s_kinds[a];
            if (kind != CompactState::kKindExact) {
              if (kind == CompactState::kKindDouble &&
                  ExactF64Sum::TryAddBits(
                      &*s_sums[a],
                      static_cast<uint64_t>(
                          AggStateLayout::LoadI64(rec0, f.value_offset)),
                      1) == 0) {
                rollback_sums();
                return Status::kMemoryLimitExceeded;
              }
              try {
                s_committed[a] = &compact_->sums.emplace_back();
                ++newly_created_sums;
              } catch (const std::bad_alloc&) {
                rollback_sums();
                return Status::kMemoryLimitExceeded;
              }
            } else {
              ExactF64Sum* dst = CompactState::LoadExact(rec0, f);
              if (dst->IsWide()) {
                s_wide[a] = 1;
              } else if (!s_sums[a]->TryAddScaled(*dst, 1)) {
                rollback_sums();
                return Status::kMemoryLimitExceeded;
              }
              s_committed[a] = dst;
            }
          }
          if (skipped_count < width) {
            const Status rem_st = apply_aggregates(
                0, active_rows, std::span<const uint8_t>(skip, width));
            if (!rem_st.ok()) {
              rollback_sums();
              return rem_st;
            }
            (void)SyncCompactSumStorage();
          }
          // Phase 2 (infallible): commit all staged K5b slots.
          for (size_t a = 0; a < width; ++a) {
            if (s_committed[a] == nullptr) continue;
            const AggFieldLayout& f = compact_->state_layout.fields[a];
            if (s_wide[a] != 0) {
              s_committed[a]->Merge(*s_sums[a]);
            } else {
              *s_committed[a] = std::move(*s_sums[a]);
            }
            CompactState::StoreExact(rec0, f, s_committed[a]);
            compact_->SetKind(rec0, f, CompactState::kKindExact);
            if (f.has_count) {
              AggStateLayout::StoreI64(
                  rec0, f.count_offset,
                  AggStateLayout::LoadI64(rec0, f.count_offset) + s_added[a]);
            }
          }
          *handled = true;
          return Status::kSuccess;
        }
      }
    }
    RETURN_IF_FAIL(apply_aggregates(0, active_rows));
    (void)SyncCompactSumStorage();
    *handled = true;
    return Status::kSuccess;
  }
  // A group ID remains valid across hash growth. Drain the ordered input
  // prefix only when the table must be reset, or at the end of the chunk.
  bool has_last_i64_key = false;
  bool has_last_pair_key = false;
  auto spill_prefix = [&](size_t end) -> Status {
    RETURN_IF_FAIL(apply_aggregates(agg_batch_start, end));
    agg_batch_start = end;
    RETURN_IF_FAIL(EnsurePartitioner(ctx));
    RETURN_IF_FAIL(FlushCompactInto(partitioner_.get()));
    // An arena-backed pair that triggered a flush won't populate the cache.
    has_last_i64_key = false;
    has_last_pair_key = false;
    restore_latched_types();
    return Status::kSuccess;
  };
  size_t current_row_idx = 0;
  auto insert_with_budget = [&](size_t initial_delta, size_t excess_release,
                                size_t key_bytes, bool* grant_exhausted,
                                bool* flushed_out, auto&& insert_in_place,
                                auto&& insert_after_flush) -> Status {
    auto release_if = [&](bool reserved, size_t bytes) {
      if (reserved && bytes > 0 && grant_cache_.has_value()) {
        grant_cache_->Release(bytes);
      }
    };
    bool reserved = !grant_cache_.has_value() || initial_delta == 0 ||
                    grant_cache_->Reserve(initial_delta);
    size_t charged_delta = initial_delta;
    bool flushed = false;
    if (sum_slots_per_group != 0) trim_if_needed(initial_delta, &reserved);
    if ((!reserved || !PipelineGroupTable::FitsGroupIds(compact_->Size(), 1) ||
         exceeds_after_grow(initial_delta)) &&
        !compact_->Empty()) {
      release_if(reserved, initial_delta);
      RETURN_IF_FAIL(spill_prefix(current_row_idx));
      charged_delta =
          SaturatingAddBytes(SaturatingAddBytes(group_cost, key_bytes),
                             compact_->NextRehashDeltaBytes());
      reserved =
          !grant_cache_.has_value() || grant_cache_->Reserve(charged_delta);
      flushed = true;
    }
    if (flushed_out != nullptr) {
      *flushed_out = flushed;
    }
    *grant_exhausted = !reserved;
    RETURN_IF_FAIL(RunAllocSafeWithRollback(
        [&]() -> Status {
          if (flushed) {
            insert_after_flush();
          } else {
            insert_in_place();
          }
          return Status::kSuccess;
        },
        [&]() { release_if(reserved, charged_delta); }));
    if (!flushed && excess_release > 0) {
      ReleaseMemBytes(std::min(mem_bytes_, excess_release));
      if (grant_cache_.has_value()) {
        grant_cache_->Release(excess_release);
      }
    } else {
      ChargeMemBytes(charged_delta);
    }
    if (reserved) {
      charged_sum_slots_ += sum_slots_per_group;
    }
    if (!partition_.Partitioned()) {
      ObserveOocPeakMemory(mem_bytes_, &last_reported_peak_bytes_);
    }
    return Status::kSuccess;
  };
  // R12 (AdaptivePreAggBypass) + R18 (SkewHotKeySplit, dual of R12): in
  // 2-stage partitioned mode when prior tile(s) showed <12.5% HT hit rate,
  // bypass cold unique keys straight to partitioner_ while detecting hot keys
  // via a tiny 128-slot stack frequency sketch and keeping up to
  // kSkewHotKeyMaxGroups hot keys in L1-resident compact_. Hot runs are
  // flushed via apply_aggregates before each cold row to preserve exact SQL
  // error order and avoid duplicate/missing rows.
  if (bypass_preagg_now) {
    // Keep the retained hash table resident across bypass windows so hits on
    // already-cached keys avoid spilling and the next re-probe measures hit
    // rate against a populated table (MA-6). Only dense arrays flush here.
    if (compact_->dense_active) {
      RETURN_IF_FAIL(FlushCompactInto(partitioner_.get()));
      restore_latched_types();
    }
    --compact_->preagg_bypass_tiles_left;
    auto hash_current_key = [&](uint16_t null_mask) noexcept -> uint64_t {
      return compact_->has_varchar_key
                 ? CompactState::MixKeyWithStrings(kvals.data(), kstrs.data(),
                                                   null_mask, ng,
                                                   compact_->key_types.data())
                 : CompactState::MixKey(kvals.data(), null_mask, ng);
    };
    constexpr size_t kSketchSize = 128;
    constexpr size_t kSketchMaxSamples = 128;
    std::array<uint64_t, kSketchSize> sketch_hash{};
    std::array<uint16_t, kSketchSize> sketch_cnt{};
    bool any_hot_candidate = !compact_->Empty();
    const size_t sketch_stride =
        std::max<size_t>(1, active_rows / kSketchMaxSamples);
    for (size_t idx = 0; idx < active_rows; idx += sketch_stride) {
      uint16_t null_mask = 0;
      size_t extra_str_bytes = 0;
      load_key(rows[idx], &null_mask, &extra_str_bytes);
      const uint64_t khash = hash_current_key(null_mask);
      const size_t slot = khash & (kSketchSize - 1);
      if (sketch_cnt[slot] == 0) {
        sketch_hash[slot] = khash;
        sketch_cnt[slot] = 1;
      } else if (sketch_hash[slot] == khash) {
        if (sketch_cnt[slot] < UINT16_MAX) {
          ++sketch_cnt[slot];
        }
        if (sketch_cnt[slot] >= CompactState::kSkewHotKeyMinCount) {
          any_hot_candidate = true;
        }
      } else if (--sketch_cnt[slot] == 0) {
        sketch_hash[slot] = khash;
        sketch_cnt[slot] = 1;
      }
    }
    const bool use_tile_bypass =
        !partitioner_->IsRowMode() && CanUseTileSpill(budget_bytes_);
    std::optional<CompactState::PartialTileBatch> tile_batch;
    if (use_tile_bypass) {
      tile_batch.emplace(*compact_, aggregates_);
    }
    std::string blob;
    if (!any_hot_candidate) {
      for (size_t idx = 0; idx < active_rows; ++idx) {
        if ((idx & 4095U) == 0) {
          RETURN_IF_FAIL(CheckOocCancel(ctx));
        }
        uint16_t null_mask = 0;
        size_t extra_str_bytes = 0;
        load_key(rows[idx], &null_mask, &extra_str_bytes);
        if (use_tile_bypass) {
          RETURN_IF_FAIL(tile_batch->AppendSingleRowPartial(
              kvals.data(), kstrs.data(), null_mask, compact_agg_views_, rows,
              idx, agg_ts_ptrs.data()));
          if (tile_batch->count >= kDefaultVectorSize) {
            RETURN_IF_FAIL(tile_batch->Flush(partitioner_.get()));
          }
        } else {
          ASSIGN_OR_RETURN(
              Row, packed,
              compact_->PackSingleRowPartial(
                  kvals.data(), kstrs.data(), null_mask, aggregates_,
                  compact_agg_views_, rows, idx, &blob, agg_ts_ptrs.data()));
          RETURN_IF_FAIL(partitioner_->AddRow(std::move(packed)));
        }
      }
      if (use_tile_bypass) {
        RETURN_IF_FAIL(tile_batch->Flush(partitioner_.get()));
      }
    } else {
      const auto* strings_ptr =
          compact_->has_varchar_key ? kstrs.data() : nullptr;
      size_t hot_run_start = active_rows;
      for (size_t idx = 0; idx < active_rows; ++idx) {
        if ((idx & 4095U) == 0) {
          RETURN_IF_FAIL(CheckOocCancel(ctx));
        }
        uint16_t null_mask = 0;
        size_t extra_str_bytes = 0;
        load_key(rows[idx], &null_mask, &extra_str_bytes);
        const uint64_t khash = hash_current_key(null_mask);
        uint32_t gid = CompactState::kEmptyBucket;
        if (!compact_->Empty()) {
          gid =
              compact_->Locate(kvals.data(), null_mask, khash, strings_ptr).gid;
        }
        if (gid == CompactState::kEmptyBucket &&
            compact_->Size() < CompactState::kSkewHotKeyMaxGroups) {
          const size_t slot = khash & (kSketchSize - 1);
          if (sketch_hash[slot] == khash &&
              sketch_cnt[slot] >= CompactState::kSkewHotKeyMinCount) {
            const size_t delta = SaturatingAddBytes(
                SaturatingAddBytes(group_cost,
                                   compact_->NextRehashDeltaBytes()),
                extra_str_bytes);
            const bool grant_ok =
                !grant_cache_.has_value() || grant_cache_->Reserve(delta);
            if (grant_ok && !would_exceed_with_delta(delta) &&
                PipelineGroupTable::FitsGroupIds(compact_->Size(), 1)) {
              const Status ins_st = RunAllocSafeWithRollback(
                  [&]() -> Status {
                    const auto loc = compact_->Locate(kvals.data(), null_mask,
                                                      khash, strings_ptr);
                    gid =
                        compact_->InsertMissing(loc.bucket, kvals.data(),
                                                null_mask, khash, strings_ptr);
                    return Status::kSuccess;
                  },
                  [&]() {
                    if (grant_cache_.has_value()) grant_cache_->Release(delta);
                  });
              if (!ins_st.ok()) {
                return ins_st;
              }
              ChargeMemBytes(delta);
              charged_sum_slots_ += sum_slots_per_group;
            } else if (grant_ok && grant_cache_.has_value()) {
              grant_cache_->Release(delta);
            }
          }
        }
        if (gid != CompactState::kEmptyBucket) {
          compact_gids_[idx] = gid;
          if (hot_run_start == active_rows) {
            hot_run_start = idx;
          }
          ++skew_hot_key_rows_absorbed_;
          continue;
        }
        if (hot_run_start < idx) {
          RETURN_IF_FAIL(apply_aggregates(hot_run_start, idx));
          hot_run_start = active_rows;
        }
        if (use_tile_bypass) {
          RETURN_IF_FAIL(tile_batch->AppendSingleRowPartial(
              kvals.data(), kstrs.data(), null_mask, compact_agg_views_, rows,
              idx, agg_ts_ptrs.data()));
          if (tile_batch->count >= kDefaultVectorSize) {
            RETURN_IF_FAIL(tile_batch->Flush(partitioner_.get()));
          }
        } else {
          ASSIGN_OR_RETURN(
              Row, packed,
              compact_->PackSingleRowPartial(
                  kvals.data(), kstrs.data(), null_mask, aggregates_,
                  compact_agg_views_, rows, idx, &blob, agg_ts_ptrs.data()));
          RETURN_IF_FAIL(partitioner_->AddRow(std::move(packed)));
        }
      }
      if (hot_run_start < active_rows) {
        RETURN_IF_FAIL(apply_aggregates(hot_run_start, active_rows));
      }
      if (!compact_->Empty() &&
          (!SyncCompactSumStorage() || would_exceed_with_delta(0))) {
        RETURN_IF_FAIL(EnsurePartitioner(ctx));
        RETURN_IF_FAIL(FlushCompactInto(partitioner_.get()));
      }
      if (use_tile_bypass) {
        RETURN_IF_FAIL(tile_batch->Flush(partitioner_.get()));
      }
    }
    if (ng == 1) {
      int64_fast_key_rows_ += active_rows;
    }
    *handled = true;
    return Status::kSuccess;
  }

  int64_t last_i64_key = 0;
  uint8_t last_i64_null = 0;
  uint32_t last_i64_gid = CompactState::kEmptyBucket;
  int64_t last_pair_k0 = 0;
  int64_t last_pair_k1 = 0;
  uint8_t last_pair_null = 0;
  uint32_t last_pair_gid = CompactState::kEmptyBucket;
  const bool use_prefetch = !surrogate_active_ && !compact_->dense_active &&
                            compact_->buckets.size() >= 16384 && ng > 0;
  if (use_prefetch) {
    compact_hashes_.resize(active_rows);
    if (!use_varchar_keys && ng == 1 && !key_all_null[0] &&
        key_ptrs[0] != nullptr) {
      const int64_t* kp = key_ptrs[0];
      const bool hn = key_has_nulls[0];
      for (size_t i = 0; i < active_rows; ++i) {
        const size_t pr = rows[i];
        const bool isn = hn && key_is_null(0, pr);
        const int64_t kv = isn ? 0 : kp[pr];
        const uint16_t nm = isn ? uint16_t{1} : uint16_t{0};
        compact_hashes_[i] = CompactState::MixKey(&kv, nm, 1);
      }
    } else {
      for (size_t i = 0; i < active_rows; ++i) {
        uint16_t nm = 0;
        size_t es = 0;
        load_key(rows[i], &nm, &es);
        compact_hashes_[i] =
            es > 0 ? CompactState::MixKeyWithStrings(kvals.data(), kstrs.data(),
                                                     nm, ng,
                                                     compact_->key_types.data())
                   : CompactState::MixKey(kvals.data(), nm, ng);
      }
    }
  }
  auto prefetch_ahead = [&](size_t cur_i, size_t limit_i,
                            auto&& index_at) noexcept {
    if (!use_prefetch || compact_->buckets.empty()) return;
    const size_t bmask = compact_->buckets.size() - 1;
    if (cur_i + 8 < limit_i) {
      __builtin_prefetch(&compact_->buckets[HashSpec::Bucket(
                             compact_hashes_[index_at(cur_i + 8)], bmask)],
                         0, 1);
    }
    if (cur_i + 4 < limit_i) {
      const uint32_t pgid =
          compact_
              ->buckets[HashSpec::Bucket(compact_hashes_[index_at(cur_i + 4)],
                                         bmask)]
              .gid;
      if (pgid != CompactState::kEmptyBucket) {
        __builtin_prefetch(&compact_->keys[static_cast<size_t>(pgid) * ng], 0,
                           1);
        __builtin_prefetch(compact_->GroupPtr(pgid), 0, 1);
      }
    }
  };
  auto insert_missing_key = [&](size_t idx, uint16_t null_mask,
                                size_t extra_str_bytes, bool* flushed_out,
                                bool* inserted_out = nullptr) -> Status {
    current_row_idx = idx;
    uint32_t gid = CompactState::kEmptyBucket;
    bool grant_exhausted = false;
    bool inserted_new_group = false;
    bool flushed_this_row = false;
    if (compact_->dense_active) {
      bool in_domain = false;
      gid = compact_->DenseFind(kvals.data(), null_mask, &in_domain);
      if (gid == CompactState::kEmptyBucket) {
        inserted_new_group = true;
        auto insert_fresh = [&]() {
          bool inserted = false;
          gid = compact_->FindOrInsert(kvals.data(), null_mask, &inserted);
        };
        if (in_domain) {
          RETURN_IF_FAIL(insert_with_budget(
              group_cost, /*excess_release=*/0, /*key_bytes=*/0,
              &grant_exhausted, &flushed_this_row,
              [&]() {
                gid = compact_->DenseInsertInDomain(kvals.data(), null_mask);
              },
              insert_fresh));
        } else {
          const size_t hash_bytes =
              CompactState::HashCapacityForGroups(compact_->num_groups + 1) *
              CompactState::kBucketEntryBytes;
          const size_t dense_bytes =
              compact_->dense_gids.size() * CompactState::kDenseSlotBytes;
          const size_t gross_add = SaturatingAddBytes(group_cost, hash_bytes);
          const size_t net_add =
              gross_add > dense_bytes ? (gross_add - dense_bytes) : 0;
          const size_t excess =
              dense_bytes > gross_add ? (dense_bytes - gross_add) : 0;
          RETURN_IF_FAIL(insert_with_budget(
              net_add, excess, /*key_bytes=*/0, &grant_exhausted,
              &flushed_this_row,
              [&]() {
                compact_->DemoteDenseToHash(/*extra_reserve=*/1);
                insert_fresh();
              },
              insert_fresh));
        }
      }
    } else {
      const bool has_arena_str = extra_str_bytes > 0;
      const uint64_t khash =
          use_prefetch
              ? compact_hashes_[idx]
              : (has_arena_str
                     ? CompactState::MixKeyWithStrings(
                           kvals.data(), kstrs.data(), null_mask, ng,
                           compact_->key_types.data())
                     : CompactState::MixKey(kvals.data(), null_mask, ng));
      const auto* strings = has_arena_str ? kstrs.data() : nullptr;
      const auto hit =
          compact_->Locate(kvals.data(), null_mask, khash, strings);
      gid = hit.gid;
      if (gid == CompactState::kEmptyBucket) {
        inserted_new_group = true;
        const size_t insert_delta =
            SaturatingAddBytes(SaturatingAddBytes(group_cost, extra_str_bytes),
                               compact_->NextRehashDeltaBytes());
        auto insert_hashed = [&]() {
          gid = compact_->InsertMissing(hit.bucket, kvals.data(), null_mask,
                                        khash, strings);
        };
        RETURN_IF_FAIL(insert_with_budget(
            insert_delta, /*excess_release=*/0, extra_str_bytes,
            &grant_exhausted, &flushed_this_row, insert_hashed, insert_hashed));
      }
    }
    compact_gids_[idx] = gid;
    if (!use_varchar_keys && ng == 1) {
      has_last_i64_key = true;
      last_i64_key = kvals[0];
      last_i64_null = null_mask;
      last_i64_gid = gid;
    } else if (ng == 2 && extra_str_bytes == 0) {
      has_last_pair_key = true;
      last_pair_k0 = kvals[0];
      last_pair_k1 = kvals[1];
      last_pair_null = null_mask;
      last_pair_gid = gid;
    }
    if (inserted_new_group && (grant_exhausted || exceeds_after_grow(0))) {
      RETURN_IF_FAIL(spill_prefix(idx + 1));
      flushed_this_row = true;
    }
    if (flushed_out != nullptr) {
      *flushed_out = flushed_this_row;
    }
    if (inserted_out != nullptr) {
      *inserted_out = inserted_new_group;
    }
    return Status::kSuccess;
  };
  auto ensure_miss_buf = [&]() -> bool {
    if (active_rows > std::numeric_limits<uint16_t>::max()) {
      return false;
    }
    const size_t need_entries =
        std::max<size_t>(kDefaultVectorSize, active_rows);
    const size_t need_bytes = need_entries * sizeof(uint16_t);
    if (need_bytes <= compact_miss_buf_charged_bytes_) {
      return true;
    }
    const size_t delta = need_bytes - compact_miss_buf_charged_bytes_;
    if (grant_cache_.has_value() && !grant_cache_->Reserve(delta)) {
      return false;
    }
    const Status st = RunAllocSafeWithRollback(
        [&]() -> Status {
          compact_miss_buf_.reserve(need_entries);
          compact_miss_buf_charged_bytes_ = need_bytes;
          return Status::kSuccess;
        },
        [&]() {
          if (grant_cache_.has_value()) {
            grant_cache_->Release(delta);
          }
        });
    return st.ok();
  };

  // L11 (HitMissSplit): probe hits in a tight pass, stash misses in the
  // worker-resident grant-billed u16[] miss_buf, and flush misses in ascending
  // index order at tile end. On mid-tile spill_prefix (which resets compact_),
  // restart Phase 1 from miss_idx + 1 so no gid is stale, no row is
  // double-updated, and aggregate error order matches row order. When a tile
  // exhibits >25% misses, adaptively run single-pass with prefetch for
  // kMissSplitBackoffTiles tiles so high-NDV streams avoid double load/probe.
  size_t tile_start = 0;
  size_t tile_probed = 0;
  size_t tile_misses = 0;
  // K8 on CompactState: map join-emitted surrogate dimension IDs straight to
  // CompactState group IDs without loading, hashing, or probing group keys on
  // hits, then feed the normal columnar/JIT apply_aggregates path. On a first
  // sight of an ID, insert via insert_missing_key so CompactState's own index,
  // grant accounting, and spill_prefix remain consistent.
  const bool large_any_str_tile = ng > 0 && tile_any_str_bytes > 0 &&
                                  exceeds_after_grow(tile_any_str_bytes);
  if (surrogate_active_ && multiplicities.empty() && !group_limit_stop &&
      !large_any_str_tile) {
    const std::span<const uint32_t> batch_ids =
        surrogate_probe_src_->LastBatchSurrogateIds(surrogate_worker_id_);
    constexpr uint32_t kEmptySlot = std::numeric_limits<uint32_t>::max();
    if (batch_ids.size() != n) {
      ReleaseSurrogateState();
    } else {
      size_t idx = 0;
      for (; idx < active_rows; ++idx) {
        if ((idx & 4095U) == 0) {
          RETURN_IF_FAIL(CheckOocCancel(ctx));
        }
        const uint32_t id = batch_ids[idx];
        if (id >= surrogate_slot_to_gid_.size()) {
          ReleaseSurrogateState();
          break;
        }
        const uint32_t gid = surrogate_slot_to_gid_[id];
        if (gid != kEmptySlot) {
          compact_gids_[idx] = gid;
          ++surrogate_fast_rows_;
          continue;
        }
        uint16_t null_mask = 0;
        size_t extra_str_bytes = 0;
        load_key(rows[idx], &null_mask, &extra_str_bytes);
        bool flushed = false;
        bool inserted = false;
        RETURN_IF_FAIL(insert_missing_key(idx, null_mask, extra_str_bytes,
                                          &flushed, &inserted));
        ++surrogate_fast_rows_;
        if (inserted) {
          ++surrogate_groups_created_;
        }
        if (flushed) {
          // FlushCompactInto already cleared surrogate_slot_to_gid_; let the
          // normal L11 loop handle the remaining rows in this tile.
          ++idx;
          break;
        }
        surrogate_slot_to_gid_[id] = compact_gids_[idx];
      }
      tile_start = idx;
    }
  }
  // C11 (DictGroupBy): map 1-key (u8/u16) or small 2-key uncollated kDict
  // VARCHAR codes directly to CompactState group IDs via an O(1) per-dictionary
  // lookup table (grant-tracked for u16 and 2-key tables), avoiding per-row
  // string packing/hashing/probing while routing unseen codes through
  // insert_missing_key so duplicate entries, cross-block dicts, weighted runs,
  // and mid-tile spills preserve exact canonical group identity.
  if (tile_start == 0 && !group_limit_stop && !large_any_str_tile) {
    const size_t dict_grant_bytes = ctx != nullptr && !ctx->grant.Unlimited()
                                        ? ctx->grant.OperatorBudgetBytes(0)
                                        : (size_t{256} << 10);
    if (ng == 1 && key_dict_codes16[0] != nullptr && !key_all_null[0] &&
        key_dict_sizes[0] > 0 && key_dict_sizes[0] <= 65536U) {
      const uint64_t did = key_dict_ids[0];
      const uint64_t dgen = key_dict_gens[0];
      const uint32_t dsz = key_dict_sizes[0];
      const size_t table_size = static_cast<size_t>(dsz) + 1;
      const CodecDesc dict_desc = BindPaxCodecDesc(
          PaxChunk::Scheme::kDict, ValueType::kVarChar,
          BlockVisibility::kAllVisible, /*is_unsigned=*/false, key_has_nulls[0],
          /*width_bits=*/16, /*collation=*/0, did, dgen, dsz);
      const CodecAggPlan dict_plan = CanPushCodecAggregate(
          dict_desc, CodecAggKind::kCount, /*pred_holds_all=*/true,
          /*state_bytes=*/sizeof(uint32_t),
          /*l2_budget_bytes=*/size_t{256} << 10, dict_grant_bytes);
      const bool cross_tile_hit =
          dict_plan.dict_two_stage_local && compact_->dict2_valid && did != 0 &&
          dgen != 0 && compact_->dict2_id0 == did &&
          compact_->dict2_gen0 == dgen && compact_->dict2_size0 == dsz &&
          compact_->dict2_id1 == 0 && compact_->dict2_gen1 == 0 &&
          compact_->dict2_size1 == 0 &&
          compact_->dict2_pair_to_gid.size() == table_size;
      bool map_ready = cross_tile_hit;
      if (dict_plan.dict_two_stage_local && !cross_tile_hit) {
        const size_t need_bytes = table_size <= SIZE_MAX / sizeof(uint32_t)
                                      ? table_size * sizeof(uint32_t)
                                      : SIZE_MAX;
        const size_t delta = need_bytes > dict2_charged_bytes_
                                 ? need_bytes - dict2_charged_bytes_
                                 : 0;
        const bool grant_ok = need_bytes != SIZE_MAX &&
                              (delta == 0 || !grant_cache_.has_value() ||
                               grant_cache_->Reserve(delta));
        Status alloc_st =
            grant_ok ? Status::kSuccess : Status::kMemoryLimitExceeded;
        if (grant_ok) {
          alloc_st = RunAllocSafeWithRollback(
              [&]() -> Status {
                compact_->dict2_pair_to_gid.assign(table_size,
                                                   CompactState::kEmptyBucket);
                return Status::kSuccess;
              },
              [&]() noexcept {
                if (delta > 0 && grant_cache_.has_value()) {
                  grant_cache_->Release(delta);
                }
              });
        }
        if (alloc_st.ok()) {
          if (delta > 0) {
            dict2_charged_bytes_ = need_bytes;
            ChargeMemBytes(delta);
          }
          compact_->dict2_id0 = did;
          compact_->dict2_gen0 = dgen;
          compact_->dict2_size0 = dsz;
          compact_->dict2_id1 = 0;
          compact_->dict2_gen1 = 0;
          compact_->dict2_size1 = 0;
          compact_->dict2_valid = (did != 0 && dgen != 0);
          map_ready = true;
        } else {
          compact_->dict2_valid = false;
        }
      }
      if (map_ready) {
        const uint16_t* codes = key_dict_codes16[0];
        const bool has_nulls = key_has_nulls[0];
        uint32_t* code_map = compact_->dict2_pair_to_gid.data();
        size_t idx = 0;
        for (; idx < active_rows; ++idx) {
          if ((idx & 4095U) == 0) {
            RETURN_IF_FAIL(CheckOocCancel(ctx));
          }
          const size_t phys_r = rows[idx];
          uint32_t slot = dsz;
          if (!has_nulls || !key_is_null(0, phys_r)) {
            const uint32_t c = codes[phys_r];
            if (c >= dsz) {
              return Status::kCorrupt;
            }
            slot = c;
          }
          const uint32_t gid = code_map[slot];
          if (gid != CompactState::kEmptyBucket) {
            compact_gids_[idx] = gid;
            continue;
          }
          uint16_t null_mask = 0;
          size_t extra_str_bytes = 0;
          load_key(phys_r, &null_mask, &extra_str_bytes);
          bool flushed = false;
          bool inserted = false;
          RETURN_IF_FAIL(insert_missing_key(idx, null_mask, extra_str_bytes,
                                            &flushed, &inserted));
          if (flushed) {
            ++idx;
            break;
          }
          code_map[slot] = compact_gids_[idx];
        }
        dict_groupby_rows_ += idx;
        tile_start = idx;
      }
    } else if (ng == 1 && key_dict_codes[0] != nullptr && !key_all_null[0] &&
               key_dict_sizes[0] > 0 && key_dict_sizes[0] <= 256U) {
      const uint64_t did = key_dict_ids[0];
      const uint64_t dgen = key_dict_gens[0];
      const uint32_t dsz = key_dict_sizes[0];
      const CodecDesc dict_desc = BindPaxCodecDesc(
          PaxChunk::Scheme::kDict, ValueType::kVarChar,
          BlockVisibility::kAllVisible, /*is_unsigned=*/false, key_has_nulls[0],
          /*width_bits=*/8, /*collation=*/0, did, dgen, dsz);
      const CodecAggPlan dict_plan = CanPushCodecAggregate(
          dict_desc, CodecAggKind::kCount, /*pred_holds_all=*/true,
          /*state_bytes=*/sizeof(uint32_t) +
              std::max<size_t>(12, aggregates_.size() * 8),
          /*l2_budget_bytes=*/size_t{256} << 10, dict_grant_bytes);
      if (dict_plan.dict_two_stage_local) {
        const bool cross_tile_hit = compact_->dict1_valid && did != 0 &&
                                    dgen != 0 && compact_->dict1_id == did &&
                                    compact_->dict1_gen == dgen &&
                                    compact_->dict1_size == dsz;
        if (!cross_tile_hit) {
          compact_->dict1_code_to_gid.fill(CompactState::kEmptyBucket);
          compact_->dict1_id = did;
          compact_->dict1_gen = dgen;
          compact_->dict1_size = dsz;
          compact_->dict1_valid = (did != 0 && dgen != 0);
        }
        const uint8_t* codes = key_dict_codes[0];
        const bool has_nulls = key_has_nulls[0];
        uint32_t* code_map = compact_->dict1_code_to_gid.data();
        size_t idx = 0;
        for (; idx < active_rows; ++idx) {
          if ((idx & 4095U) == 0) {
            RETURN_IF_FAIL(CheckOocCancel(ctx));
          }
          const size_t phys_r = rows[idx];
          uint32_t slot = 256U;
          if (!has_nulls || !key_is_null(0, phys_r)) {
            const uint32_t c = codes[phys_r];
            if (c >= dsz) {
              return Status::kCorrupt;
            }
            slot = c;
          }
          const uint32_t gid = code_map[slot];
          if (gid != CompactState::kEmptyBucket) {
            compact_gids_[idx] = gid;
            continue;
          }
          uint16_t null_mask = 0;
          size_t extra_str_bytes = 0;
          load_key(phys_r, &null_mask, &extra_str_bytes);
          bool flushed = false;
          bool inserted = false;
          RETURN_IF_FAIL(insert_missing_key(idx, null_mask, extra_str_bytes,
                                            &flushed, &inserted));
          if (flushed) {
            ++idx;
            break;
          }
          code_map[slot] = compact_gids_[idx];
        }
        dict_groupby_rows_ += idx;
        tile_start = idx;
      }
    } else if (ng == 2 && key_dict_codes[0] != nullptr &&
               key_dict_codes[1] != nullptr && !key_all_null[0] &&
               !key_all_null[1] && key_dict_sizes[0] > 0 &&
               key_dict_sizes[1] > 0 &&
               (static_cast<size_t>(key_dict_sizes[0]) + 1) *
                       (static_cast<size_t>(key_dict_sizes[1]) + 1) <=
                   CompactState::kMaxDictPairSlots) {
      const uint64_t did0 = key_dict_ids[0];
      const uint64_t dgen0 = key_dict_gens[0];
      const uint32_t dsz0 = key_dict_sizes[0];
      const uint64_t did1 = key_dict_ids[1];
      const uint64_t dgen1 = key_dict_gens[1];
      const uint32_t dsz1 = key_dict_sizes[1];
      const uint32_t stride = dsz1 + 1;
      const size_t table_size = static_cast<size_t>(dsz0 + 1) * stride;
      const CodecDesc pair_desc = BindPaxCodecDesc(
          PaxChunk::Scheme::kDict, ValueType::kVarChar,
          BlockVisibility::kAllVisible, /*is_unsigned=*/false,
          key_has_nulls[0] || key_has_nulls[1], /*width_bits=*/16,
          /*collation=*/0, did0, dgen0, static_cast<uint32_t>(table_size));
      const CodecAggPlan pair_plan = CanPushCodecAggregate(
          pair_desc, CodecAggKind::kCount, /*pred_holds_all=*/true,
          /*state_bytes=*/sizeof(uint32_t),
          /*l2_budget_bytes=*/size_t{256} << 10, dict_grant_bytes);
      const bool cross_tile_hit =
          pair_plan.dict_two_stage_local && compact_->dict2_valid &&
          did0 != 0 && dgen0 != 0 && did1 != 0 && dgen1 != 0 &&
          compact_->dict2_id0 == did0 && compact_->dict2_gen0 == dgen0 &&
          compact_->dict2_size0 == dsz0 && compact_->dict2_id1 == did1 &&
          compact_->dict2_gen1 == dgen1 && compact_->dict2_size1 == dsz1 &&
          compact_->dict2_pair_to_gid.size() == table_size;
      bool pair_ready = cross_tile_hit;
      if (pair_plan.dict_two_stage_local && !cross_tile_hit) {
        const size_t need_bytes = table_size <= SIZE_MAX / sizeof(uint32_t)
                                      ? table_size * sizeof(uint32_t)
                                      : SIZE_MAX;
        const size_t delta = need_bytes > dict2_charged_bytes_
                                 ? need_bytes - dict2_charged_bytes_
                                 : 0;
        const bool grant_ok = need_bytes != SIZE_MAX &&
                              (delta == 0 || !grant_cache_.has_value() ||
                               grant_cache_->Reserve(delta));
        Status alloc_st =
            grant_ok ? Status::kSuccess : Status::kMemoryLimitExceeded;
        if (grant_ok) {
          alloc_st = RunAllocSafeWithRollback(
              [&]() -> Status {
                compact_->dict2_pair_to_gid.assign(table_size,
                                                   CompactState::kEmptyBucket);
                return Status::kSuccess;
              },
              [&]() noexcept {
                if (delta > 0 && grant_cache_.has_value()) {
                  grant_cache_->Release(delta);
                }
              });
        }
        if (alloc_st.ok()) {
          if (delta > 0) {
            dict2_charged_bytes_ = need_bytes;
            ChargeMemBytes(delta);
          }
          compact_->dict2_id0 = did0;
          compact_->dict2_gen0 = dgen0;
          compact_->dict2_size0 = dsz0;
          compact_->dict2_id1 = did1;
          compact_->dict2_gen1 = dgen1;
          compact_->dict2_size1 = dsz1;
          compact_->dict2_valid =
              (did0 != 0 && dgen0 != 0 && did1 != 0 && dgen1 != 0);
          pair_ready = true;
        } else {
          compact_->dict2_valid = false;
        }
      }
      if (pair_ready) {
        const uint8_t* codes0 = key_dict_codes[0];
        const uint8_t* codes1 = key_dict_codes[1];
        const bool has_nulls0 = key_has_nulls[0];
        const bool has_nulls1 = key_has_nulls[1];
        uint32_t* pair_map = compact_->dict2_pair_to_gid.data();
        size_t idx = 0;
        for (; idx < active_rows; ++idx) {
          if ((idx & 4095U) == 0) {
            RETURN_IF_FAIL(CheckOocCancel(ctx));
          }
          const size_t phys_r = rows[idx];
          uint32_t s0 = dsz0;
          if (!has_nulls0 || !key_is_null(0, phys_r)) {
            const uint32_t c0 = codes0[phys_r];
            if (c0 >= dsz0) {
              return Status::kCorrupt;
            }
            s0 = c0;
          }
          uint32_t s1 = dsz1;
          if (!has_nulls1 || !key_is_null(1, phys_r)) {
            const uint32_t c1 = codes1[phys_r];
            if (c1 >= dsz1) {
              return Status::kCorrupt;
            }
            s1 = c1;
          }
          const size_t slot = static_cast<size_t>(s0) * stride + s1;
          const uint32_t gid = pair_map[slot];
          if (gid != CompactState::kEmptyBucket) {
            compact_gids_[idx] = gid;
            continue;
          }
          uint16_t null_mask = 0;
          size_t extra_str_bytes = 0;
          load_key(phys_r, &null_mask, &extra_str_bytes);
          bool flushed = false;
          bool inserted = false;
          RETURN_IF_FAIL(insert_missing_key(idx, null_mask, extra_str_bytes,
                                            &flushed, &inserted));
          if (flushed) {
            ++idx;
            break;
          }
          pair_map[slot] = compact_gids_[idx];
        }
        dict_groupby_rows_ += idx;
        tile_start = idx;
      }
    }
  }
  while (tile_start < active_rows) {
    tile_probed = active_rows - tile_start;
    tile_misses = 0;
    // 1-pass K2 DenseArray + L11 miss_rows on unified GroupedAggStage:
    // probe `dense_gids` and update all hit aggregates in a single LLVM pass,
    // stashing only unseen/out-of-domain keys into a stack miss buffer.
    auto prefer_run_folding = [&]() -> bool {
      if (active_rows - tile_start <= 1 ||
          (weight_operand_ ? weight_operand_->use : compact_->layout.use) ==
              HighMultiplicity::Use::kOrdered) {
        return false;
      }
      const bool repeatable = std::ranges::none_of(updates, [&](size_t a) {
        const auto& v = compact_agg_views_[a];
        return v.is_partial_bytes || v.agg_type == AT::kAvg ||
               (v.agg_type == AT::kSum && v.f64);
      });
      if (!repeatable) return false;
      const size_t pairs = active_rows - tile_start - 1;
      const size_t probes = std::min(pairs, PipelineStateBatch::kSamplePairs);
      size_t step = pairs / probes;
      if (step > 1 && (step & 1U) == 0) --step;
      const size_t needed = (probes + 1) / 2;
      size_t hits = 0;
      for (size_t p = 0; p < probes; ++p) {
        const size_t i = tile_start + p * step;
        const size_t r0 = rows[i];
        const size_t r1 = rows[i + 1];
        bool eq = true;
        for (size_t k = 0; k < ng; ++k) {
          const bool n0 = key_has_nulls[k] && key_is_null(k, r0);
          const bool n1 = key_has_nulls[k] && key_is_null(k, r1);
          if (n0 != n1 || (!n0 && key_ptrs[k][r0] != key_ptrs[k][r1])) {
            eq = false;
            break;
          }
        }
        if (eq && r0 != r1) {
          for (const size_t a : updates) {
            const auto& v = compact_agg_views_[a];
            if (v.is_count_star || v.all_null) continue;
            const size_t l = v.RowAt(rows, i);
            const size_t r = v.RowAt(rows, i + 1);
            if (v.has_nulls) {
              if (v.IsNull(l) != v.IsNull(r)) {
                eq = false;
                break;
              }
              if (v.IsNull(l)) continue;
            }
            if (v.agg_type == AT::kCount) continue;
            if (v.col_type == VT::kNumeric) {
              if (!CompactState::SameNumericCell(v, l, r)) {
                eq = false;
                break;
              }
              continue;
            }
            if (v.i64 && v.i64[l] != v.i64[r]) {
              eq = false;
              break;
            }
            if (v.f64 && std::bit_cast<uint64_t>(v.DoubleAt(l)) !=
                             std::bit_cast<uint64_t>(v.DoubleAt(r))) {
              eq = false;
              break;
            }
          }
        }
        if (eq) {
          if (++hits >= needed) return true;
        } else if (hits + (probes - 1 - p) < needed) {
          return false;
        }
      }
      return hits >= needed;
    };
    const bool can_dense_one_pass =
        agg_batch_start == tile_start && (ng == 1 || ng == 2) &&
        compact_->dense_active && !use_varchar_keys && !group_limit_stop &&
        multiplicities.empty() && width > 0 && !key_all_null[0] &&
        key_ptrs[0] != nullptr && key_dbl_ptrs[0] == nullptr &&
        (!key_has_nulls[0] || key_null_bms[0].size() >= (phys_n + 63) / 64) &&
        (ng == 1 || (phys_n <= kDefaultVectorSize && !key_all_null[1] &&
                     key_ptrs[1] != nullptr && key_dbl_ptrs[1] == nullptr &&
                     (!key_has_nulls[1] ||
                      key_null_bms[1].size() >= (phys_n + 63) / 64))) &&
        !prefer_run_folding();
    if (can_dense_one_pass) {
      auto insert_and_apply_one_row = [&](size_t idx) -> Status {
        uint16_t null_mask = 0;
        size_t extra_str_bytes = 0;
        load_key(rows[idx], &null_mask, &extra_str_bytes);
        uint32_t gid = CompactState::kEmptyBucket;
        bool in_domain = false;
        uint64_t khash = 0;
        CompactState::Lookup loc{};
        if (compact_->dense_active) {
          gid = compact_->DenseFind(kvals.data(), null_mask, &in_domain);
        } else {
          khash = CompactState::MixKey(kvals.data(), null_mask, ng);
          loc = compact_->Locate(kvals.data(), null_mask, khash, nullptr);
          gid = loc.gid;
        }
        bool grant_exhausted = false;
        bool inserted_new_group = false;
        if (gid == CompactState::kEmptyBucket) {
          inserted_new_group = true;
          auto flush_only = [&]() -> Status {
            RETURN_IF_FAIL(EnsurePartitioner(ctx));
            RETURN_IF_FAIL(FlushCompactInto(partitioner_.get()));
            has_last_i64_key = false;
            has_last_pair_key = false;
            restore_latched_types();
            return Status::kSuccess;
          };
          size_t initial_delta = 0;
          size_t excess_release = 0;
          if (compact_->dense_active) {
            if (in_domain) {
              initial_delta = group_cost;
            } else {
              const size_t hash_bytes = CompactState::HashCapacityForGroups(
                                            compact_->num_groups + 1) *
                                        CompactState::kBucketEntryBytes;
              const size_t dense_bytes =
                  compact_->dense_gids.size() * CompactState::kDenseSlotBytes;
              const size_t gross_add =
                  SaturatingAddBytes(group_cost, hash_bytes);
              initial_delta =
                  gross_add > dense_bytes ? (gross_add - dense_bytes) : 0;
              excess_release =
                  dense_bytes > gross_add ? (dense_bytes - gross_add) : 0;
            }
          } else {
            initial_delta = SaturatingAddBytes(
                group_cost, compact_->NextRehashDeltaBytes());
          }
          auto release_if = [&](bool reserved, size_t bytes) {
            if (reserved && bytes > 0 && grant_cache_.has_value()) {
              grant_cache_->Release(bytes);
            }
          };
          bool reserved = !grant_cache_.has_value() || initial_delta == 0 ||
                          grant_cache_->Reserve(initial_delta);
          size_t charged_delta = initial_delta;
          bool flushed = false;
          if (sum_slots_per_group != 0)
            trim_if_needed(initial_delta, &reserved);
          if ((!reserved ||
               !PipelineGroupTable::FitsGroupIds(compact_->Size(), 1) ||
               exceeds_after_grow(initial_delta)) &&
              !compact_->Empty()) {
            release_if(reserved, initial_delta);
            RETURN_IF_FAIL(flush_only());
            charged_delta = SaturatingAddBytes(
                group_cost, compact_->NextRehashDeltaBytes());
            reserved = !grant_cache_.has_value() ||
                       grant_cache_->Reserve(charged_delta);
            flushed = true;
          }
          grant_exhausted = !reserved;
          RETURN_IF_FAIL(RunAllocSafeWithRollback(
              [&]() -> Status {
                if (flushed) {
                  bool dummy = false;
                  gid = compact_->FindOrInsert(kvals.data(), null_mask, &dummy);
                } else if (compact_->dense_active) {
                  if (in_domain) {
                    gid =
                        compact_->DenseInsertInDomain(kvals.data(), null_mask);
                  } else {
                    compact_->DemoteDenseToHash(/*extra_reserve=*/1);
                    bool dummy = false;
                    gid =
                        compact_->FindOrInsert(kvals.data(), null_mask, &dummy);
                  }
                } else {
                  gid = compact_->InsertMissing(loc.bucket, kvals.data(),
                                                null_mask, khash, nullptr);
                }
                return Status::kSuccess;
              },
              [&]() { release_if(reserved, charged_delta); }));
          if (!flushed && excess_release > 0) {
            ReleaseMemBytes(std::min(mem_bytes_, excess_release));
            if (grant_cache_.has_value()) {
              grant_cache_->Release(excess_release);
            }
          } else {
            ChargeMemBytes(charged_delta);
          }
          if (reserved) {
            charged_sum_slots_ += sum_slots_per_group;
          }
          if (!partition_.Partitioned()) {
            ObserveOocPeakMemory(mem_bytes_, &last_reported_peak_bytes_);
          }
        }
        compact_gids_[idx] = gid;
        RETURN_IF_FAIL(apply_scalar_one_row(idx, 1));
        const size_t before_mem = mem_bytes_;
        const size_t before_sum_slots = charged_sum_slots_;
        const bool sum_synced = SyncCompactSumStorage();
        if ((inserted_new_group || !sum_synced ||
             charged_sum_slots_ > before_sum_slots ||
             mem_bytes_ > before_mem) &&
            (grant_exhausted || !sum_synced || exceeds_after_grow(0))) {
          RETURN_IF_FAIL(EnsurePartitioner(ctx));
          RETURN_IF_FAIL(FlushCompactInto(partitioner_.get()));
          has_last_i64_key = false;
          has_last_pair_key = false;
          restore_latched_types();
        }
        return Status::kSuccess;
      };
      const PreparedGroupedJit prep = prepare_grouped_jit(active_rows, {}, 0);
      if (prep.kernel != nullptr) {
        size_t pos = tile_start;
        if (compact_->num_groups == 0) {
          uint16_t null_mask = 0;
          size_t extra_str_bytes = 0;
          load_key(rows[pos], &null_mask, &extra_str_bytes);
          bool flushed_seed = false;
          RETURN_IF_FAIL(insert_missing_key(pos, null_mask, extra_str_bytes,
                                            &flushed_seed));
          if (flushed_seed) {
            pos = pos + 1;
            tile_start = pos;
            if (tile_start >= active_rows) {
              break;
            }
          }
        }
        if (pos < active_rows && compact_->dense_active &&
            compact_->num_groups > 0) {
          // Use a stack-resident miss buffer so a mid-drain FlushCompactInto
          // (which calls ReleaseCompactMissBuf) can never invalidate pending
          // miss indices while draining `miss_rows[0..miss_count)`.
          std::array<uint16_t, kDefaultVectorSize> stack_miss_buf;
          constexpr uint32_t kMissCap =
              static_cast<uint32_t>(kDefaultVectorSize);
          std::array<int64_t, kDefaultVectorSize> packed_dense_keys;
          const int64_t* jit_dense_keys = key_ptrs[0];
          const uint64_t* jit_dense_nulls =
              key_has_nulls[0] ? key_null_bms[0].data() : nullptr;
          int64_t jit_dense_base = compact_->dense_base;
          if (ng == 2) {
            const int64_t* kp0 = key_ptrs[0];
            const int64_t* kp1 = key_ptrs[1];
            const int64_t b0 = compact_->dense_base;
            const int64_t b1 = compact_->dense_base1;
            const uint64_t b0_u = static_cast<uint64_t>(b0);
            const uint64_t b1_u = static_cast<uint64_t>(b1);
            const uint64_t s0 = compact_->dense_span0;
            const uint64_t s1 = compact_->dense_span1;
            const uint64_t stride1 = compact_->dense_stride1;
            const bool hn0 = key_has_nulls[0];
            const bool hn1 = key_has_nulls[1];
            if (!hn0 && !hn1) {
              if (rows.indices == nullptr) {
                for (size_t i = pos; i < active_rows; ++i) {
                  const int64_t k0 = kp0[i];
                  const int64_t k1 = kp1[i];
                  const uint64_t o0 = static_cast<uint64_t>(k0) - b0_u;
                  const uint64_t o1 = static_cast<uint64_t>(k1) - b1_u;
                  const bool ok =
                      (k0 >= b0) & (k1 >= b1) & (o0 < s0) & (o1 < s1);
                  packed_dense_keys[i] =
                      ok ? static_cast<int64_t>(o0 * stride1 + o1)
                         : int64_t{-1};
                }
              } else {
                for (size_t i = pos; i < active_rows; ++i) {
                  const size_t pr = rows.indices[i];
                  const int64_t k0 = kp0[pr];
                  const int64_t k1 = kp1[pr];
                  const uint64_t o0 = static_cast<uint64_t>(k0) - b0_u;
                  const uint64_t o1 = static_cast<uint64_t>(k1) - b1_u;
                  const bool ok =
                      (k0 >= b0) & (k1 >= b1) & (o0 < s0) & (o1 < s1);
                  packed_dense_keys[pr] =
                      ok ? static_cast<int64_t>(o0 * stride1 + o1)
                         : int64_t{-1};
                }
              }
            } else {
              for (size_t i = pos; i < active_rows; ++i) {
                const size_t pr = rows[i];
                const bool n0 = hn0 && key_is_null(0, pr);
                const bool n1 = hn1 && key_is_null(1, pr);
                uint64_t i0 = s0;
                bool ok = true;
                if (!n0) {
                  const int64_t k0 = kp0[pr];
                  const uint64_t o0 = static_cast<uint64_t>(k0) - b0_u;
                  ok = (k0 >= b0) && (o0 < s0);
                  i0 = o0;
                }
                uint64_t i1 = s1;
                if (ok && !n1) {
                  const int64_t k1 = kp1[pr];
                  const uint64_t o1 = static_cast<uint64_t>(k1) - b1_u;
                  ok = (k1 >= b1) && (o1 < s1);
                  i1 = o1;
                }
                packed_dense_keys[pr] =
                    ok ? static_cast<int64_t>(i0 * stride1 + i1) : int64_t{-1};
              }
            }
            jit_dense_keys = packed_dense_keys.data();
            jit_dense_nulls = nullptr;
            jit_dense_base = 0;
          }
          while (pos < active_rows && compact_->dense_active &&
                 compact_->num_groups > 0) {
            RETURN_IF_FAIL(CheckOocCancel(ctx));
            const size_t rec_bytes = prep.kernel->AggLayout().record_bytes;
            const size_t state_bytes =
                (rec_bytes == 0) ? size_t{0}
                : (compact_->Size() > SIZE_MAX / rec_bytes)
                    ? SIZE_MAX
                    : compact_->Size() * rec_bytes;
            uint32_t miss_count = 0;
            JitInt64Kernels::GroupedAggStageArgs args{};
            args.dense_keys = jit_dense_keys;
            args.dense_key_nulls = jit_dense_nulls;
            args.dense_gids = compact_->dense_gids.empty()
                                  ? nullptr
                                  : compact_->dense_gids.data();
            args.dense_base = jit_dense_base;
            args.dense_span = compact_->dense_gids.size();
            args.dense_null_gid =
                ng == 1 ? compact_->dense_null_gid : CompactState::kEmptyBucket;
            args.miss_rows = stack_miss_buf.data();
            args.miss_cap = kMissCap;
            args.miss_count = &miss_count;
            args.col_vals = prep.col_vals.data();
            args.col_nulls = prep.col_nulls.data();
            args.col_scales = prep.col_scales.data();
            args.state_buf = compact_->GroupPtr(0);
            args.mapping = rows.indices;
            args.offset = pos;
            args.state_bytes = state_bytes;
            args.count = active_rows - pos;
            args.alloc_exact_sums = alloc_exact_sums;
            args.alloc_exact_sums_ctx = this;
            const size_t done = prep.kernel->RunGroupedAggStage(args);
            if (done == SIZE_MAX) return Status::kMemoryLimitExceeded;
            ++group_agg_jit_batches_;
            tile_misses += miss_count;
            const size_t done_end = pos + done;
            for (uint32_t m = 0; m < miss_count; ++m) {
              if ((m & 4095U) == 0) {
                RETURN_IF_FAIL(CheckOocCancel(ctx));
              }
              const size_t idx = pos + static_cast<size_t>(stack_miss_buf[m]);
              RETURN_IF_FAIL(insert_and_apply_one_row(idx));
            }
            if (done_end < active_rows) {
              RETURN_IF_FAIL(insert_and_apply_one_row(done_end));
              pos = done_end + 1;
            } else {
              pos = done_end;
            }
          }
          tile_start = pos;
          agg_batch_start = pos;
          has_last_i64_key = false;
          has_last_pair_key = false;
          if (tile_start >= active_rows) {
            break;
          }
          continue;
        }
      }
    }
    bool use_two_phase = false;
    if (group_limit_stop || large_any_str_tile) {
      use_two_phase = false;
    } else if (compact_->miss_split_skip_tiles > 0) {
      --compact_->miss_split_skip_tiles;
    } else {
      use_two_phase = ensure_miss_buf();
    }
    if (use_two_phase) {
      compact_miss_buf_.clear();
      for (size_t idx = tile_start; idx < active_rows; ++idx) {
        if ((idx & 4095U) == 0) {
          RETURN_IF_FAIL(CheckOocCancel(ctx));
        }
        const size_t phys_r = rows[idx];
        if (rows.indices && idx > tile_start && phys_r == rows[idx - 1]) {
          const uint32_t prev_gid = compact_gids_[idx - 1];
          compact_gids_[idx] = prev_gid;
          if (prev_gid == CompactState::kEmptyBucket) {
            compact_miss_buf_.push_back(static_cast<uint16_t>(idx));
          }
          continue;
        }
        uint16_t null_mask = 0;
        size_t extra_str_bytes = 0;
        load_key(phys_r, &null_mask, &extra_str_bytes);
        if (!use_varchar_keys && ng == 1 && has_last_i64_key &&
            null_mask == last_i64_null && kvals[0] == last_i64_key) {
          compact_gids_[idx] = last_i64_gid;
          continue;
        }
        uint32_t gid = CompactState::kEmptyBucket;
        if (compact_->dense_active) {
          bool in_domain = false;
          gid = compact_->DenseFind(kvals.data(), null_mask, &in_domain);
        } else {
          const bool has_arena_str = extra_str_bytes > 0;
          if (ng == 2 && !has_arena_str && has_last_pair_key &&
              null_mask == last_pair_null && kvals[0] == last_pair_k0 &&
              kvals[1] == last_pair_k1) {
            compact_gids_[idx] = last_pair_gid;
            continue;
          }
          const uint64_t khash =
              use_prefetch
                  ? compact_hashes_[idx]
                  : (has_arena_str
                         ? CompactState::MixKeyWithStrings(
                               kvals.data(), kstrs.data(), null_mask, ng,
                               compact_->key_types.data())
                         : CompactState::MixKey(kvals.data(), null_mask, ng));
          prefetch_ahead(idx, active_rows, [](size_t i) { return i; });
          const auto* strings = has_arena_str ? kstrs.data() : nullptr;
          gid = compact_->Locate(kvals.data(), null_mask, khash, strings).gid;
        }
        compact_gids_[idx] = gid;
        if (gid == CompactState::kEmptyBucket) {
          compact_miss_buf_.push_back(static_cast<uint16_t>(idx));
        } else if (!use_varchar_keys && ng == 1) {
          has_last_i64_key = true;
          last_i64_key = kvals[0];
          last_i64_null = null_mask;
          last_i64_gid = gid;
        } else if (ng == 2 && extra_str_bytes == 0) {
          has_last_pair_key = true;
          last_pair_k0 = kvals[0];
          last_pair_k1 = kvals[1];
          last_pair_null = null_mask;
          last_pair_gid = gid;
        }
      }
      if (compact_miss_buf_.empty()) {
        break;
      }
      tile_misses = compact_miss_buf_.size();
      if (tile_probed >= CompactState::kMissSplitMinProbeRows &&
          tile_misses * 4 > tile_probed) {
        compact_->miss_split_skip_tiles = CompactState::kMissSplitBackoffTiles;
      }
      has_last_i64_key = false;
      has_last_pair_key = false;
      bool restarted = false;
      for (size_t mi = 0; mi < compact_miss_buf_.size(); ++mi) {
        if ((mi & 4095U) == 0) {
          RETURN_IF_FAIL(CheckOocCancel(ctx));
        }
        const size_t idx = compact_miss_buf_[mi];
        prefetch_ahead(mi, compact_miss_buf_.size(),
                       [&](size_t i) { return compact_miss_buf_[i]; });
        uint16_t null_mask = 0;
        size_t extra_str_bytes = 0;
        load_key(rows[idx], &null_mask, &extra_str_bytes);
        bool flushed_this_row = false;
        RETURN_IF_FAIL(insert_missing_key(idx, null_mask, extra_str_bytes,
                                          &flushed_this_row));
        if (flushed_this_row) {
          tile_start = idx + 1;
          restarted = true;
          break;
        }
      }
      if (!restarted) {
        break;
      }
    } else {
      for (size_t idx = tile_start; idx < active_rows; ++idx) {
        if ((idx & 4095U) == 0) {
          RETURN_IF_FAIL(CheckOocCancel(ctx));
        }
        const size_t phys_r = rows[idx];
        if (!large_any_str_tile && rows.indices && idx > agg_batch_start &&
            idx > tile_start && phys_r == rows[idx - 1]) {
          compact_gids_[idx] = compact_gids_[idx - 1];
          continue;
        }
        uint16_t null_mask = 0;
        size_t extra_str_bytes = 0;
        load_key(phys_r, &null_mask, &extra_str_bytes);
        if (!large_any_str_tile && !use_varchar_keys && ng == 1 &&
            has_last_i64_key && null_mask == last_i64_null &&
            kvals[0] == last_i64_key) {
          compact_gids_[idx] = last_i64_gid;
          continue;
        }
        if (!large_any_str_tile && ng == 2 && extra_str_bytes == 0 &&
            has_last_pair_key && null_mask == last_pair_null &&
            kvals[0] == last_pair_k0 && kvals[1] == last_pair_k1) {
          compact_gids_[idx] = last_pair_gid;
          continue;
        }
        prefetch_ahead(idx, active_rows, [](size_t i) { return i; });
        if (!large_any_str_tile && group_limit_stop &&
            !partition_.Partitioned() && compact_->Size() >= *output_limit_) {
          uint32_t gid = CompactState::kEmptyBucket;
          if (compact_->dense_active) {
            bool in_domain = false;
            gid = compact_->DenseFind(kvals.data(), null_mask, &in_domain);
          } else {
            const bool has_arena_str = extra_str_bytes > 0;
            const uint64_t khash =
                use_prefetch
                    ? compact_hashes_[idx]
                    : (has_arena_str
                           ? CompactState::MixKeyWithStrings(
                                 kvals.data(), kstrs.data(), null_mask, ng,
                                 compact_->key_types.data())
                           : CompactState::MixKey(kvals.data(), null_mask, ng));
            const auto* strings = has_arena_str ? kstrs.data() : nullptr;
            gid = compact_->Locate(kvals.data(), null_mask, khash, strings).gid;
          }
          if (gid == CompactState::kEmptyBucket) {
            if (agg_batch_start < idx) {
              RETURN_IF_FAIL(apply_aggregates(agg_batch_start, idx));
            }
            agg_batch_start = idx + 1;
            continue;
          }
          compact_gids_[idx] = gid;
          if (!use_varchar_keys && ng == 1) {
            has_last_i64_key = true;
            last_i64_key = kvals[0];
            last_i64_null = null_mask;
            last_i64_gid = gid;
          } else if (ng == 2 && extra_str_bytes == 0) {
            has_last_pair_key = true;
            last_pair_k0 = kvals[0];
            last_pair_k1 = kvals[1];
            last_pair_null = null_mask;
            last_pair_gid = gid;
          }
          continue;
        }
        bool inserted_new = false;
        RETURN_IF_FAIL(insert_missing_key(idx, null_mask, extra_str_bytes,
                                          nullptr, &inserted_new));
        if (inserted_new) {
          ++tile_misses;
        }
        if (large_any_str_tile) {
          RETURN_IF_FAIL(apply_aggregates(agg_batch_start, idx + 1));
          agg_batch_start = idx + 1;
          if (!SyncCompactSumStorage() || exceeds_after_grow(0)) {
            RETURN_IF_FAIL(spill_prefix(idx + 1));
          }
        }
      }
      break;
    }
  }
  if (agg_batch_start < active_rows) {
    RETURN_IF_FAIL(apply_aggregates(agg_batch_start, active_rows));
  }
  {
    const size_t before_mem = mem_bytes_;
    const size_t before_sum_slots = charged_sum_slots_;
    const bool sum_synced = SyncCompactSumStorage();
    if (ng > 0 && !compact_->Empty() &&
        (!sum_synced ||
         ((charged_sum_slots_ > before_sum_slots || mem_bytes_ > before_mem) &&
          exceeds_after_grow(0)))) {
      RETURN_IF_FAIL(EnsurePartitioner(ctx));
      RETURN_IF_FAIL(FlushCompactInto(partitioner_.get()));
    }
  }
  if (partition_.Partitioned() && partitioner_ != nullptr && ng > 0 &&
      multiplicities.empty() && !compact_->Empty() &&
      tile_probed >= CompactState::kPreAggBypassMinProbeRows &&
      tile_misses * 8 > tile_probed * 7) {
    size_t grant_cap = budget_bytes_;
    if (ctx != nullptr && !ctx->grant.Unlimited()) {
      if (ctx->grant.OperatorBudgetBytes() > 0) {
        grant_cap = grant_cap > 0
                        ? std::min(grant_cap, ctx->grant.OperatorBudgetBytes())
                        : ctx->grant.OperatorBudgetBytes();
      }
      if (ctx->grant.GrantedBytes() > 0) {
        grant_cap = grant_cap > 0
                        ? std::min(grant_cap, ctx->grant.GrantedBytes())
                        : ctx->grant.GrantedBytes();
      }
    }
    const size_t pre_agg_cap =
        CompactPreAggCapBytes(grant_cap, /*spilled=*/true, partition_.Shared());
    const bool retained_enough =
        pre_agg_cap > 0
            ? (mem_bytes_ >= pre_agg_cap / 2)
            : (compact_->Size() >= CompactState::kPreAggBypassMinProbeRows);
    if (retained_enough) {
      compact_->preagg_bypass_tiles_left =
          CompactState::kPreAggBypassSampleInterval;
    }
  }
  if (ng == 1) {
    int64_fast_key_rows_ += active_rows;
  }
  *handled = true;
  return Status::kSuccess;
}

bool OocGroupAggSink::AcceptsMultiplicity() const {
  return compact_active_ && weight_operand_ &&
         weight_operand_->use == HighMultiplicity::Use::kRuns;
}

StatusOr<bool> OocGroupAggSink::TryConsumeWeightedTile(
    PipelineContext* ctx, size_t worker_id, const TileView& raw_input,
    std::span<const uint32_t> weights) {
  if (raw_input.Size() != weights.size() || weights.size() > kDefaultVectorSize)
    return Status::kInvalidArgument;
  if (!workers_.empty()) {
    RETURN_IF_FAIL(EnsureWorkerInitialized(ctx, worker_id));
    return workers_[worker_id]->TryConsumeWeightedTile(ctx, 0, raw_input,
                                                       weights);
  }
  RETURN_IF_FAIL(CheckOocCancel(ctx));
  if (HasUnresolvedRowRef(raw_input)) {
    return StatusError(SC::kInvalidArgument,
                       "OocGroupAggSink cannot consume unresolved kRowRef");
  }
  if (SelectionHasOutOfRangeRow(raw_input)) {
    return StatusError(SC::kInvalidArgument,
                       "OocGroupAggSink selection index out of range");
  }
  if (!all_combinable_ || !AcceptsMultiplicity()) return false;
  reduce_stage_pending_ = false;
  TileArena null_sel_arena = MakePipelineWireArena();
  TileView compacted_input;
  const bool has_null_sel = SelectionHasNullRow(raw_input);
  if (has_null_sel) {
    RETURN_IF_FAIL(raw_input.CompactInto(null_sel_arena, &compacted_input,
                                         /*copy_strings=*/false,
                                         /*preserve_dict=*/true));
  }
  const TileView& input = has_null_sel ? compacted_input : raw_input;
  uint64_t logical = 0;
  for (auto weight : weights) {
    if (!weight) return Status::kInvalidArgument;
    logical += weight;
  }
  ChildBatch local_children;
  ChildBatch* active_children = &local_children;
  if (child_stages_ && (child_stages_->want_jit || child_stages_->dag)) {
    if (!child_batch_) {
      RETURN_IF_FAIL(RunAllocSafe([&] {
        child_batch_ = std::make_unique<ChildBatch>();
        return Status::kSuccess;
      }));
    }
    active_children = child_batch_.get();
  }
  active_children->BeginChunk();
  const ScopeExit end_children(
      [&]() noexcept { active_children->EndChunk(ctx); });
  ChildBatch& children = *active_children;
  bool handled = false;
  RETURN_IF_FAIL(
      TryConsumeCompactChunk(ctx, input, input.Size(),
                             ProcessMemoryBudget::Global().AlwaysSpillEnabled(),
                             &handled, children, weights));
  if (!handled) return false;
  total_input_rows_ += logical;
  represented_rows_ += logical;
  representative_rows_ += weights.size();
  folded_rows_ += logical - weights.size();
  return true;
}

Status OocGroupAggSink::ConsumeTile(PipelineContext* ctx, size_t worker_id,
                                    const TileView& raw_input) {
  std::optional<jit_detail::ScopedThreadJitCompileSink> compile_scope;
  if (ctx != nullptr &&
      !jit_detail::ScopedThreadJitCompileSink::HasActiveSink()) {
    compile_scope.emplace(&ctx->jit_compile_ns, &ctx->jit_compiles);
  }
  if (!workers_.empty()) {
    if (raw_input.Empty()) {
      return Status::kSuccess;
    }
    if (worker_id >= workers_.size()) {
      return StatusError(SC::kInvalidArgument,
                         "group agg worker_id out of range");
    }
    if (workers_[worker_id] == nullptr) {
      RETURN_IF_FAIL(EnsureWorkerInitialized(ctx, worker_id));
    }
    return workers_[worker_id]->ConsumeTile(ctx, 0, raw_input);
  }
  if (raw_input.Empty()) {
    return Status::kSuccess;
  }
  // Init collapses worker_count_ to 1 when !all_combinable_, while callers
  // may still dispatch concurrent ConsumeTile calls using
  // SupportsParallelConsume(). Serialize the entire non-combinable path
  // (including reduce_stage_pending_ and total_input_rows_) against concurrent
  // workers and OnSpillRequested.
  std::unique_lock<std::mutex> non_combinable_lock(non_combinable_mu_,
                                                   std::defer_lock);
  if (!all_combinable_) {
    non_combinable_lock.lock();
  }
  reduce_stage_pending_ = false;
  if (HasUnresolvedRowRef(raw_input)) {
    return StatusError(SC::kInvalidArgument,
                       "OocGroupAggSink cannot consume unresolved kRowRef");
  }
  if (SelectionHasOutOfRangeRow(raw_input)) {
    return StatusError(SC::kInvalidArgument,
                       "OocGroupAggSink selection index out of range");
  }
  TileArena null_sel_arena = MakePipelineWireArena();
  TileView compacted_input;
  const bool has_null_sel = SelectionHasNullRow(raw_input);
  if (has_null_sel) {
    RETURN_IF_FAIL(raw_input.CompactInto(null_sel_arena, &compacted_input,
                                         /*copy_strings=*/false,
                                         /*preserve_dict=*/true));
  }
  const TileView& input = has_null_sel ? compacted_input : raw_input;
  const size_t active_rows = input.Size();
  const size_t prev_input_bucket = total_input_rows_ >> 12;
  const bool check_input_timeout =
      total_input_rows_ == 0 ||
      ((total_input_rows_ + active_rows) >> 12) != prev_input_bucket;
  total_input_rows_ += active_rows;
  if (check_input_timeout) {
    RETURN_IF_FAIL(CheckOocCancel(ctx));
  }
  const bool always_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();

  ChildBatch local_children;
  ChildBatch* active_children = &local_children;
  if (all_combinable_ && child_stages_ &&
      (child_stages_->want_jit || child_stages_->dag)) {
    if (!child_batch_) {
      RETURN_IF_FAIL(RunAllocSafe([&] {
        child_batch_ = std::make_unique<ChildBatch>();
        return Status::kSuccess;
      }));
    }
    active_children = child_batch_.get();
  }
  active_children->BeginChunk();
  const ScopeExit end_children(
      [&]() noexcept { active_children->EndChunk(ctx); });
  ChildBatch& children = *active_children;
  if (!group_join_checked_ && group_join_ctx_ != nullptr &&
      group_join_probe_src_ != nullptr) {
    RETURN_IF_FAIL(TryActivateGroupJoin(ctx, always_spill));
  }
  if (group_join_active_) {
    bool handled = false;
    RETURN_IF_FAIL(
        ConsumeGroupJoinBatch(ctx, input, active_rows, children, &handled));
    if (handled) {
      return Status::kSuccess;
    }
  }
  if (all_combinable_ && !surrogate_checked_ &&
      surrogate_join_ctx_ != nullptr && surrogate_probe_src_ != nullptr) {
    surrogate_checked_ = true;
    const auto& sdim = surrogate_join_ctx_->surrogate_dim;
    const bool safe_side_channel =
        surrogate_probe_src_->HasParallelWorkers() || worker_count_ == 1;
    if (!group_keys_.empty() && !partition_.Partitioned() && !always_spill &&
        agg_table_->empty() && (!compact_ || compact_->Empty()) &&
        safe_side_channel && !surrogate_join_ctx_->spilled && sdim != nullptr &&
        sdim->DomainSize() > 0 &&
        (sdim->dict.empty() || sdim->dict[0].Count() == group_keys_.size())) {
      const size_t dom = sdim->DomainSize();
      const size_t slot_bytes = dom * sizeof(uint32_t);
      if (!WillAddExceed(mem_bytes_, slot_bytes, budget_bytes_) &&
          (!grant_cache_.has_value() || grant_cache_->Reserve(slot_bytes))) {
        const Status alloc_st = RunAllocSafe([&] {
          surrogate_slot_to_gid_.assign(dom,
                                        std::numeric_limits<uint32_t>::max());
        });
        if (!alloc_st.ok()) {
          if (grant_cache_.has_value()) {
            grant_cache_->Release(slot_bytes);
          }
        } else {
          surrogate_slot_bytes_ = slot_bytes;
          ChargeMemBytes(slot_bytes);
          ObserveOocPeakMemory(mem_bytes_, &last_reported_peak_bytes_);
          surrogate_dim_holder_ = sdim;
          surrogate_active_ = true;
          if (!compact_active_) {
            int64_key_index_active_ = false;
          }
        }
      }
    }
  }
  if (compact_active_) {
    bool handled = false;
    RETURN_IF_FAIL(TryConsumeCompactChunk(ctx, input, active_rows, always_spill,
                                          &handled, children));
    if (handled) {
      return Status::kSuccess;
    }
  }
  if (group_keys_.empty() && all_combinable_) {
    // Ungrouped combinable scalar aggregation (`SELECT SUM(x), COUNT(*) FROM
    // t`): holds 1 accumulator tuple cleanly in O(1) memory.
    if (agg_table_->empty()) {
      RETURN_IF_FAIL(agg_table_->FindOrCreate(Row{}).GetStatus());
    }
    if (aggregates_.empty()) {
      return Status::kSuccess;
    }
    std::array<uint8_t, 32> stack_handled{};
    std::vector<uint8_t> heap_handled;
    uint8_t* handled_mask = stack_handled.data();
    if (aggregates_.size() > stack_handled.size()) {
      heap_handled.assign(aggregates_.size(), 0);
      handled_mask = heap_handled.data();
    }
    size_t handled_count = 0;
    bool tile_used_cond = false;
    TileArena bulk_scratch = MakePipelineWireArena();
    RleRunLenCache rle_cache;
    for (size_t a = 0; a < aggregates_.size(); ++a) {
      if (aggregates_[a] == nullptr) {
        handled_mask[a] = 1;
        ++handled_count;
        continue;
      }
      ASSIGN_OR_RETURN(AggAcc*, state, agg_table_->StateFor(0, a));
      const size_t distinct_before =
          state->DistinctMode() ? state->DistinctRetainedBytes() : 0;
      ASSIGN_OR_RETURN(bool, handled,
                       TryBulkAccumulateUngroupedColumn(
                           aggregates_[a], state, input, input_schema_,
                           bulk_scratch, {}, &rle_cache));
      if (handled && state->DistinctMode()) {
        const size_t distinct_after = state->DistinctRetainedBytes();
        if (distinct_after > distinct_before) {
          const size_t delta = distinct_after - distinct_before;
          if (!grant_cache_.has_value() || grant_cache_->Reserve(delta)) {
            ChargeMemBytes(delta);
            ObserveOocPeakMemory(mem_bytes_, &last_reported_peak_bytes_);
          }
        }
      }
      if (!handled && !state->IsDone() &&
          !agg_direct_slots_[a].volatile_child &&
          LambAggregateTraits::Simple(*aggregates_[a]) && child_stages_ &&
          a < child_stages_->cond_plans.size() &&
          child_stages_->cond_plans[a] != nullptr &&
          child_stages_->cond_plans[a]->mask.empty_is_zero &&
          child_stages_->cond_plans[a]->mask.is_count_one &&
          (aggregates_[a]->GetType() == AT::kCountIf ||
           aggregates_[a]->GetType() == AT::kCount) &&
          input.ColumnCount() == input_schema_.ColumnCount()) {
        const auto& cplan = *child_stages_->cond_plans[a];
        auto sel_or = SelectStageRows(
            ctx, input, input_schema_, cplan.pred_bound, cplan.pred_kernel,
            batch_threshold_, pred_stage_selected_, &cplan.pred_stage_program);
        if (!sel_or.HasValue()) {
          const auto code = sel_or.GetStatus().GetCode();
          if (code != SC::kIsInfinity && code != SC::kInvalidArgument &&
              code != SC::kRuntimeError) {
            return sel_or.GetStatus();
          }
          // Evaluate this and the remaining transitions in row order.
          break;
        }
        const uint64_t matched =
            static_cast<uint64_t>(pred_stage_selected_.size());
        const std::optional<int64_t> agg_val =
            matched > 0 ? std::optional<int64_t>(static_cast<int64_t>(matched))
                        : std::nullopt;
        const std::optional<int64_t> combined = CombineConditionalAggResult(
            cplan.mask, static_cast<uint64_t>(input.Size()), matched, agg_val);
        if (combined.has_value() && *combined > 0) {
          if (state->count > INT64_MAX - *combined) {
            return StatusError(SC::kIsInfinity, "aggregate count overflow");
          }
          state->count += *combined;
        }
        tile_used_cond = true;
        handled = true;
      }
      if (!handled &&
          (ChildStage(a) ||
           (!input.HasSelection() && agg_child_programs_[a])) &&
          LambAggregateTraits::Simple(*aggregates_[a])) {
        ColumnVector scratch;
        auto eval_or = EvaluateChild(ctx, a, input, children, scratch);
        if (!eval_or.HasValue() && ChildStage(a)) {
          const auto code = eval_or.GetStatus().GetCode();
          if (code != SC::kIsInfinity && code != SC::kInvalidArgument &&
              code != SC::kRuntimeError)
            return eval_or.GetStatus();
          // Evaluate this and the remaining transitions in row order.
          break;
        }
        if (eval_or.HasValue() && eval_or.Value().size == input.Size() &&
            !eval_or.Value().heterogeneous) {
          ASSIGN_OR_RETURN(
              bool, bc_handled,
              TryBulkAccumulateColumn(aggregates_[a], state, eval_or.Value(),
                                      input.Size()));
          handled = bc_handled;
        }
      }
      if (handled) {
        handled_mask[a] = 1;
        ++handled_count;
      }
    }
    if (tile_used_cond) {
      ++cond_agg_batches_;
    }
    if (handled_count == aggregates_.size()) {
      return Status::kSuccess;
    }
    std::vector<uint8_t> fallback_mask(handled_mask,
                                       handled_mask + aggregates_.size());
    const size_t distinct_before_fallback =
        GroupDistinctRetainedBytes(agg_table_.get(), 0, aggregates_);
    for (uint32_t r = 0; r < input.Size(); ++r) {
      if (r > 0 && (r & 4095U) == 0) {
        RETURN_IF_FAIL(CheckOocCancel(ctx));
      }
      RETURN_IF_FAIL(agg_table_->AccumulateExcludingMask(0, input.RowAt(r),
                                                         fallback_mask));
    }
    const size_t distinct_after_fallback =
        GroupDistinctRetainedBytes(agg_table_.get(), 0, aggregates_);
    if (distinct_after_fallback > distinct_before_fallback) {
      const size_t delta = distinct_after_fallback - distinct_before_fallback;
      if (!grant_cache_.has_value() || grant_cache_->Reserve(delta)) {
        ChargeMemBytes(delta);
        ObserveOocPeakMemory(mem_bytes_, &last_reported_peak_bytes_);
      }
    }
    return Status::kSuccess;
  }

  if (all_combinable_) {
    if (flushed_groups_ > 0) {
      RETURN_IF_FAIL(FlushPartialTableToPartitioner());
    }
    if (!partition_.Partitioned() && always_spill) {
      const bool had_part = partitioner_ != nullptr;
      RETURN_IF_FAIL(EnsurePartitioner(ctx));
      const Status fst = FlushPartialTableToPartitioner();
      if (!fst.ok()) {
        if (!had_part) {
          partitioner_.reset();
          partition_.PublishResident();
          flushed_groups_ = 0;
        }
        return fst;
      }
    }

    size_t shared_parent_budget = partition_.Limit();
    auto would_exceed_for = [&](size_t extra_delta) -> bool {
      if (extra_delta &&
          !PipelineGroupTable::FitsGroupIds(agg_table_->size(), 1))
        return true;
      if (!WouldExceedGroupBudget(agg_table_->size(), mem_bytes_, budget_bytes_,
                                  partition_.Partitioned(), partition_.Shared(),
                                  partition_.TotalWith(mem_bytes_),
                                  shared_parent_budget, extra_delta)) {
        return false;
      }
      if (!TryGrowConsumeGroupBudget(ctx, partition_, worker_count_,
                                     &budget_bytes_, &shared_parent_budget,
                                     mem_bytes_, extra_delta)) {
        return true;
      }
      return WouldExceedGroupBudget(
          agg_table_->size(), mem_bytes_, budget_bytes_,
          partition_.Partitioned(), partition_.Shared(),
          partition_.TotalWith(mem_bytes_), shared_parent_budget, extra_delta);
    };

    auto flush_if_needed = [&](bool grant_exhausted) -> Status {
      const bool grant_flush = grant_exhausted && !agg_table_->empty();
      const bool cap_exceeded = !grant_flush && would_exceed_for(0);
      if (!cap_exceeded && !grant_flush) {
        return Status::kSuccess;
      }
      RETURN_IF_FAIL(EnsurePartitioner(ctx));
      return FlushPartialTableToPartitioner();
    };

    // MA-4: track per-value DistinctRetainedBytes() growth across combinable
    // COUNT(DISTINCT) accumulators so high-cardinality sets bill grant_cache_ /
    // mem_bytes_ and spill instead of growing unboundedly.
    bool has_distinct_agg = false;
    for (const AggregateExpression* a : aggregates_) {
      if (a != nullptr && a->Distinct()) {
        has_distinct_agg = true;
        break;
      }
    }
    auto group_distinct_bytes = [&](size_t gid) -> size_t {
      return has_distinct_agg ? GroupDistinctRetainedBytes(agg_table_.get(),
                                                           gid, aggregates_)
                              : 0;
    };
    auto charge_distinct_delta = [&](size_t gid, size_t before,
                                     bool* grant_exhausted_out,
                                     bool* grew_out) -> void {
      *grew_out = false;
      if (!has_distinct_agg) {
        return;
      }
      const size_t after = group_distinct_bytes(gid);
      if (after <= before) {
        return;
      }
      const size_t delta = after - before;
      *grew_out = true;
      const bool ok = !grant_cache_.has_value() || grant_cache_->Reserve(delta);
      if (ok) {
        ChargeMemBytes(delta);
        if (!partition_.Partitioned()) {
          ObserveOocPeakMemory(mem_bytes_, &last_reported_peak_bytes_);
        }
      } else {
        *grant_exhausted_out = true;
      }
    };

    Row key;
    Row display_key;
    size_t surrogate_fallback_idx = 0;
    if (surrogate_active_) {
      const std::span<const uint32_t> batch_ids =
          surrogate_probe_src_->LastBatchSurrogateIds(surrogate_worker_id_);
      constexpr uint32_t kEmptySlot = std::numeric_limits<uint32_t>::max();
      bool fell_back = false;
      if (batch_ids.size() != input.Size()) {
        ReleaseSurrogateState();
        surrogate_fallback_idx = 0;
        fell_back = true;
      } else {
        for (size_t idx = 0; idx < active_rows; ++idx) {
          if (idx > 0 && (idx & 4095U) == 0) {
            RETURN_IF_FAIL(CheckOocCancel(ctx));
          }
          const uint32_t id = batch_ids[idx];
          if (id >= surrogate_slot_to_gid_.size()) {
            ReleaseSurrogateState();
            surrogate_fallback_idx = idx;
            fell_back = true;
            break;
          }
          uint32_t gid = surrogate_slot_to_gid_[id];
          bool created_new_group = false;
          bool grant_exhausted = false;
          if (gid == kEmptySlot) {
            // The dictionary stores source bytes of the first build row,
            // which this join may never have matched. Take the key from the
            // joined row, exactly as the row path below does.
            bool has_display = false;
            RETURN_IF_FAIL(ExtractCanonicalGroupKeys(
                input.RowAt(static_cast<uint32_t>(idx)), &key, &display_key,
                &has_display));
            const size_t est_cost = EstimateAggGroupCost(
                GroupKeyMemoryBytes(key, has_display ? &display_key : nullptr),
                aggregates_, 64);
            const bool reserved =
                !grant_cache_.has_value() || grant_cache_->Reserve(est_cost);
            if ((!reserved || would_exceed_for(est_cost)) &&
                !agg_table_->empty()) {
              if (reserved && grant_cache_.has_value()) {
                grant_cache_->Release(est_cost);
              }
              RETURN_IF_FAIL(EnsurePartitioner(ctx));
              RETURN_IF_FAIL(FlushPartialTableToPartitioner());
              surrogate_fallback_idx = idx;
              fell_back = true;
              break;
            }
            grant_exhausted = !reserved;
            const size_t old_groups = agg_table_->size();
            size_t created_gid = 0;
            RETURN_IF_FAIL(RunAllocSafeWithRollback(
                [&]() -> Status {
                  ASSIGN_OR_RETURN(
                      size_t, cgid,
                      agg_table_->FindOrCreateWithDisplay(
                          key.values_,
                          has_display ? &display_key.values_ : nullptr));
                  created_gid = cgid;
                  return Status::kSuccess;
                },
                [&]() {
                  if (reserved && grant_cache_.has_value()) {
                    grant_cache_->Release(est_cost);
                  }
                }));
            gid = static_cast<uint32_t>(created_gid);
            surrogate_slot_to_gid_[id] = gid;
            created_new_group = agg_table_->size() > old_groups;
            if (created_new_group) {
              ChargeMemBytes(est_cost);
              ++surrogate_groups_created_;
              ObserveOocPeakMemory(mem_bytes_, &last_reported_peak_bytes_);
            } else if (reserved && grant_cache_.has_value()) {
              grant_cache_->Release(est_cost);
            }
          }
          const size_t distinct_before = group_distinct_bytes(gid);
          RETURN_IF_FAIL(agg_table_->Accumulate(
              gid, input.RowAt(static_cast<uint32_t>(idx))));
          bool distinct_grew = false;
          charge_distinct_delta(gid, distinct_before, &grant_exhausted,
                                &distinct_grew);
          ++surrogate_fast_rows_;
          if ((created_new_group || distinct_grew) &&
              (grant_exhausted || would_exceed_for(0))) {
            RETURN_IF_FAIL(flush_if_needed(grant_exhausted));
            surrogate_fallback_idx = idx + 1;
            fell_back = true;
            break;
          }
        }
      }
      if (!fell_back) {
        return Status::kSuccess;
      }
    }

    if (surrogate_fallback_idx == 0 && int64_key_index_active_ &&
        group_keys_.size() == 1 && group_key_slots_[0].has_value()) {
      const slot_t key_slot = *group_key_slots_[0];
      bool use_fast_int64 = false;
      if (key_slot < input.ColumnCount()) {
        const TileColumnView& key_col = input.Col(key_slot);
        const ValueType col_type = key_col.logical_type;
        const bool col_is_int_like =
            IsIntLikeType(col_type) &&
            key_col.encoding != TileEncoding::kRowRef &&
            (tile_detail::IsIntLikePhysKind(key_col.phys_type.kind) ||
             key_col.phys_type.kind == PhysTypeKind::kNull);
        const bool col_unsigned =
            (col_type == VT::kInt64 && key_col.IsUnsigned());
        const bool type_compatible =
            (col_type == VT::kNull) ||
            (col_is_int_like && (int64_key_type_ == VT::kNull ||
                                 (col_type == int64_key_type_ &&
                                  col_unsigned == int64_key_is_unsigned_)));
        use_fast_int64 = !key_col.is_heterogeneous &&
                         key_col.phys_rows == input.PhysicalSize() &&
                         type_compatible;
      }
      if (!use_fast_int64) {
        int64_key_index_active_ = false;
        ResetInt64KeyIndex();
      } else {
        const TileColumnView& key_col = input.Col(key_slot);
        const ValueType col_type = key_col.logical_type;
        const bool col_unsigned =
            (col_type == VT::kInt64 && key_col.IsUnsigned());
        if (int64_key_type_ == VT::kNull && col_type != VT::kNull) {
          int64_key_type_ = col_type;
          int64_key_is_unsigned_ = col_unsigned;
        }
        bool direct_aggs_ready = all_aggregates_direct_;
        if (direct_aggs_ready) {
          for (size_t a = 0; a < aggregates_.size(); ++a) {
            if (aggregates_[a] == nullptr ||
                agg_direct_slots_[a].is_count_star) {
              continue;
            }
            if (!agg_direct_slots_[a].child_slot.has_value() ||
                *agg_direct_slots_[a].child_slot >= input.ColumnCount() ||
                input.Col(*agg_direct_slots_[a].child_slot).phys_rows !=
                    input.PhysicalSize()) {
              direct_aggs_ready = false;
              break;
            }
          }
        }
        const bool all_null_keys =
            (col_type == VT::kNull) ||
            (key_col.phys_type.kind == PhysTypeKind::kNull) ||
            key_col.IsAllNull();
        const bool key_has_nulls = all_null_keys || key_col.HasNulls();
        const int64_t* flat_key_data =
            (!all_null_keys && key_col.encoding == TileEncoding::kFlat &&
             key_col.phys_type.kind == PhysTypeKind::kI64)
                ? key_col.As<int64_t>()
                : nullptr;
        std::vector<Value> key_scratch(1);
        for (size_t idx = 0; idx < active_rows; ++idx) {
          if (idx > 0 && (idx & 4095U) == 0) {
            RETURN_IF_FAIL(CheckOocCancel(ctx));
          }
          const uint32_t logical = static_cast<uint32_t>(idx);
          const uint32_t r = input.MapRow(logical);
          const bool is_null_key = r == kNullRowIndex || all_null_keys ||
                                   (key_has_nulls && key_col.IsNullPhysical(r));
          size_t gid = 0;
          bool grant_exhausted = false;
          bool inserted_new_group = false;
          auto insert_int64_group = [&](Value key_val, bool with_index,
                                        int64_t raw_key) -> Status {
            inserted_new_group = true;
            key_scratch[0] = std::move(key_val);
            const size_t base_cost = EstimateAggGroupCost(
                EstimateValueMemoryBytes(key_scratch[0]) + 32, aggregates_, 80);
            size_t rehash_delta =
                with_index ? int64_group_index_.NextRehashDeltaBytes() : 0;
            size_t insert_delta = SaturatingAddBytes(base_cost, rehash_delta);
            bool reserved = !grant_cache_.has_value() ||
                            grant_cache_->Reserve(insert_delta);
            if ((!reserved || would_exceed_for(insert_delta)) &&
                !agg_table_->empty()) {
              if (reserved && grant_cache_.has_value()) {
                grant_cache_->Release(insert_delta);
              }
              RETURN_IF_FAIL(EnsurePartitioner(ctx));
              RETURN_IF_FAIL(FlushPartialTableToPartitioner());
              if (col_type != VT::kNull) {
                int64_key_type_ = col_type;
                int64_key_is_unsigned_ = col_unsigned;
              }
              rehash_delta =
                  with_index ? int64_group_index_.NextRehashDeltaBytes() : 0;
              insert_delta = SaturatingAddBytes(base_cost, rehash_delta);
              reserved = !grant_cache_.has_value() ||
                         grant_cache_->Reserve(insert_delta);
            }
            grant_exhausted = !reserved;
            size_t created_gid = 0;
            RETURN_IF_FAIL(RunAllocSafeWithRollback(
                [&]() -> Status {
                  ASSIGN_OR_RETURN(size_t, g,
                                   agg_table_->FindOrCreate(key_scratch));
                  if (with_index) {
                    int64_group_index_.Insert(raw_key,
                                              static_cast<uint32_t>(g));
                  }
                  created_gid = g;
                  return Status::kSuccess;
                },
                [&]() {
                  if (reserved && grant_cache_.has_value()) {
                    grant_cache_->Release(insert_delta);
                  }
                }));
            gid = created_gid;
            if (with_index) {
              int64_index_bytes_ =
                  SaturatingAddBytes(int64_index_bytes_, rehash_delta);
            } else {
              int64_null_group_id_ = gid;
            }
            ChargeMemBytes(insert_delta);
            if (!partition_.Partitioned()) {
              ObserveOocPeakMemory(mem_bytes_, &last_reported_peak_bytes_);
            }
            return Status::kSuccess;
          };
          if (is_null_key) {
            if (int64_null_group_id_.has_value()) {
              gid = *int64_null_group_id_;
            } else {
              RETURN_IF_FAIL(insert_int64_group(Value(), false, 0));
            }
          } else {
            const int64_t raw_key =
                flat_key_data != nullptr
                    ? flat_key_data[r]
                    : tile_detail::ReadIntPhysical(key_col, r);
            const uint32_t existing_gid = int64_group_index_.Find(raw_key);
            if (existing_gid != FlatInt64GroupMap::kEmpty) {
              gid = existing_gid;
            } else {
              Value kv = col_unsigned ? Value(raw_key).WithUnsigned()
                                      : BoxIntLikeValue(col_type, raw_key);
              RETURN_IF_FAIL(insert_int64_group(std::move(kv), true, raw_key));
            }
          }
          const size_t distinct_before = group_distinct_bytes(gid);
          if (direct_aggs_ready) {
            for (size_t a = 0; a < aggregates_.size(); ++a) {
              if (aggregates_[a] == nullptr) {
                continue;
              }
              ASSIGN_OR_RETURN(AggAcc*, state, agg_table_->StateFor(gid, a));
              if (agg_direct_slots_[a].is_count_star) {
                state->count += 1;
              } else {
                RETURN_IF_FAIL(AccumulateDirectColumnCell(
                    aggregates_[a], state,
                    input.Col(*agg_direct_slots_[a].child_slot), r));
              }
            }
          } else {
            RETURN_IF_FAIL(agg_table_->Accumulate(gid, input.RowAt(logical)));
          }
          bool distinct_grew = false;
          charge_distinct_delta(gid, distinct_before, &grant_exhausted,
                                &distinct_grew);
          ++int64_fast_key_rows_;
          if (inserted_new_group || distinct_grew || grant_exhausted) {
            const size_t groups_before_flush = agg_table_->size();
            RETURN_IF_FAIL(flush_if_needed(grant_exhausted));
            if (agg_table_->empty() && groups_before_flush > 0 &&
                col_type != VT::kNull) {
              int64_key_type_ = col_type;
              int64_key_is_unsigned_ = col_unsigned;
            }
          }
        }
        return Status::kSuccess;
      }
    }

    for (size_t idx = surrogate_fallback_idx; idx < active_rows; ++idx) {
      if (idx > 0 && (idx & 4095U) == 0) {
        RETURN_IF_FAIL(CheckOocCancel(ctx));
      }
      const uint32_t r = static_cast<uint32_t>(idx);
      const Row row = input.RowAt(r);
      bool has_display = false;
      RETURN_IF_FAIL(
          ExtractCanonicalGroupKeys(row, &key, &display_key, &has_display));
      const size_t est_cost = EstimateAggGroupCost(
          GroupKeyMemoryBytes(key, has_display ? &display_key : nullptr),
          aggregates_, 64);
      bool reserved =
          !grant_cache_.has_value() || grant_cache_->Reserve(est_cost);
      if ((!reserved || would_exceed_for(est_cost)) && !agg_table_->empty()) {
        if (reserved && grant_cache_.has_value()) {
          grant_cache_->Release(est_cost);
        }
        RETURN_IF_FAIL(EnsurePartitioner(ctx));
        RETURN_IF_FAIL(FlushPartialTableToPartitioner());
        reserved = !grant_cache_.has_value() || grant_cache_->Reserve(est_cost);
      }
      const bool grant_exhausted = !reserved;
      const size_t old_groups = agg_table_->size();
      size_t gid = 0;
      RETURN_IF_FAIL(RunAllocSafeWithRollback(
          [&]() -> Status {
            ASSIGN_OR_RETURN(
                size_t, created_gid,
                agg_table_->FindOrCreateWithDisplay(
                    key.values_, has_display ? &display_key.values_ : nullptr));
            gid = created_gid;
            return Status::kSuccess;
          },
          [&]() {
            if (reserved && grant_cache_.has_value()) {
              grant_cache_->Release(est_cost);
            }
          }));
      const bool inserted = (agg_table_->size() > old_groups);
      if (inserted) {
        ChargeMemBytes(est_cost);
        if (!partition_.Partitioned()) {
          ObserveOocPeakMemory(mem_bytes_, &last_reported_peak_bytes_);
        }
      } else if (reserved && grant_cache_.has_value()) {
        grant_cache_->Release(est_cost);
      }
      const size_t distinct_before = group_distinct_bytes(gid);
      RETURN_IF_FAIL(agg_table_->Accumulate(gid, row));
      bool distinct_grew = false;
      bool eff_grant_exhausted = grant_exhausted;
      charge_distinct_delta(gid, distinct_before, &eff_grant_exhausted,
                            &distinct_grew);
      if (inserted || distinct_grew || eff_grant_exhausted) {
        RETURN_IF_FAIL(flush_if_needed(eff_grant_exhausted));
      }
    }
    return Status::kSuccess;
  }

  // Non-combinable grouped aggregates (e.g. COUNT(DISTINCT), STRING_AGG,
  // ARRAY_AGG, STDDEV): buffer raw rows up to budget, spilling into
  // RecursivePartitioner once budget is exceeded.
  if (!partition_.Partitioned() && always_spill) {
    RETURN_IF_FAIL(TransitionNonCombinableToSpill(ctx));
  }
  if (partition_.Partitioned() && partitioner_ != nullptr &&
      partitioner_->IsTileMode()) {
    RETURN_IF_FAIL(partition_key_status_);
    RETURN_IF_FAIL(partitioner_->AddTile(input));
    return partition_key_status_;
  }
  for (size_t idx = 0; idx < active_rows; ++idx) {
    if (idx > 0 && (idx & 4095U) == 0) {
      RETURN_IF_FAIL(CheckOocCancel(ctx));
    }
    const uint32_t r = static_cast<uint32_t>(idx);
    Row row = input.RowAt(r);
    if (partition_.Partitioned()) {
      RETURN_IF_FAIL(partition_key_status_);
      if (partitioner_->IsTileMode()) {
        TileView tail = input;
        if (r > 0) {
          TileArena slice_arena = MakePipelineWireArena();
          RETURN_IF_FAIL(tail.SliceInPlace(
              r, static_cast<uint32_t>(active_rows - idx), slice_arena));
          RETURN_IF_FAIL(partitioner_->AddTile(tail));
          return partition_key_status_;
        }
        RETURN_IF_FAIL(partitioner_->AddTile(tail));
        return partition_key_status_;
      }
      RETURN_IF_FAIL(partitioner_->AddRow(std::move(row)));
      continue;
    }
    const size_t rb = EstimateRowMemoryBytes(row);
    const bool fits_ids = PipelineGroupTable::FitsGroupIds(raw_rows_.size(), 1);
    bool over_budget =
        !fits_ids ||
        (!raw_rows_.empty() && WillAddExceed(mem_bytes_, rb, budget_bytes_));
    if (over_budget && fits_ids && !raw_rows_.empty() &&
        TryGrowOperatorBudget(ctx, &budget_bytes_,
                              SaturatingAddBytes(mem_bytes_, rb),
                              /*want_bytes=*/0, /*geometric=*/true)) {
      over_budget = WillAddExceed(mem_bytes_, rb, budget_bytes_);
    }
    const bool grant_ok = !over_budget && (!grant_cache_.has_value() ||
                                           grant_cache_->Reserve(rb));
    if (over_budget || !grant_ok) {
      RETURN_IF_FAIL(TransitionNonCombinableToSpill(ctx));
      RETURN_IF_FAIL(partition_key_status_);
      if (partitioner_->IsTileMode()) {
        TileView tail = input;
        if (r > 0) {
          TileArena slice_arena = MakePipelineWireArena();
          RETURN_IF_FAIL(tail.SliceInPlace(
              r, static_cast<uint32_t>(active_rows - idx), slice_arena));
          RETURN_IF_FAIL(partitioner_->AddTile(tail));
          return partition_key_status_;
        }
        RETURN_IF_FAIL(partitioner_->AddTile(tail));
        return partition_key_status_;
      }
      RETURN_IF_FAIL(partitioner_->AddRow(std::move(row)));
      continue;
    }
    RETURN_IF_FAIL(RunAllocSafeWithRollback(
        [&]() -> Status {
          raw_rows_.push_back(std::move(row));
          return Status::kSuccess;
        },
        [&]() {
          if (grant_cache_.has_value()) {
            grant_cache_->Release(rb);
          }
        }));
    ChargeMemBytes(rb);
    ObserveOocPeakMemory(mem_bytes_, &last_reported_peak_bytes_);
  }
  return Status::kSuccess;
}

StatusOr<std::shared_ptr<PipelineSource>>
OocGroupAggSink::FinalizeBufferedOutput(
    PipelineContext* ctx, size_t /*live_table_bytes*/, size_t total_groups,
    const std::function<StatusOr<std::optional<Row>>(size_t)>& build_row) {
  BufferedRowSpillSink sink(ctx, budget_bytes_, &grant_cache_);
  RETURN_IF_FAIL(sink.ReserveHint(output_limit_.has_value()
                                      ? std::min(total_groups, *output_limit_)
                                      : total_groups));
  for (size_t g = 0; g < total_groups; ++g) {
    if ((g & 4095U) == 0) {
      RETURN_IF_FAIL(CheckOocCancel(ctx));
    }
    if (output_limit_.has_value() && sink.out_count >= *output_limit_) {
      break;
    }
    ASSIGN_OR_RETURN(std::optional<Row>, maybe_row, build_row(g));
    if (maybe_row.has_value()) {
      RETURN_IF_FAIL(sink.Append(std::move(*maybe_row)));
    }
  }
  output_groups_ = std::make_shared<std::atomic<size_t>>(sink.out_count);
  finalized_ = true;
  compact_.reset();
  dict2_charged_bytes_ = 0;
  charged_sum_slots_ = 0;
  compact_active_ = false;
  agg_table_.reset();
  ResetInt64KeyIndex();
  const size_t live_bytes = mem_bytes_;
  ResetAllMemBytes();
  return sink.Finish(label_, live_bytes, &consumer_guard_);
}

StatusOr<std::shared_ptr<PipelineSource>>
OocGroupAggSink::FinalizeParallelOutRows(
    PipelineContext* ctx, std::vector<std::vector<Row>>* part_out_rows) {
  size_t total_out = 0;
  for (const auto& pv : *part_out_rows) {
    total_out += pv.size();
  }
  if (output_limit_.has_value()) {
    total_out = std::min(total_out, *output_limit_);
  }
  BufferedRowSpillSink sink(ctx, budget_bytes_, &grant_cache_);
  RETURN_IF_FAIL(sink.ReserveHint(total_out));
  size_t out_iter = 0;
  for (auto& pv : *part_out_rows) {
    for (Row& r : pv) {
      if ((out_iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(CheckOocCancel(ctx));
      }
      if (output_limit_.has_value() && sink.out_count >= *output_limit_) {
        break;
      }
      RETURN_IF_FAIL(sink.Append(std::move(r)));
    }
    std::vector<Row>().swap(pv);
    if (output_limit_.has_value() && sink.out_count >= *output_limit_) {
      break;
    }
  }
  part_out_rows->clear();
  output_groups_ = std::make_shared<std::atomic<size_t>>(sink.out_count);
  finalized_ = true;
  compact_.reset();
  dict2_charged_bytes_ = 0;
  charged_sum_slots_ = 0;
  compact_active_ = false;
  agg_table_.reset();
  ResetInt64KeyIndex();
  ResetAllMemBytes();
  return sink.Finish(label_, /*release_live_bytes=*/0, &consumer_guard_);
}

StatusOr<std::shared_ptr<PipelineSource>> OocGroupAggSink::Finalize(
    PipelineContext* ctx) {
  l16_fused_topn_groups_ = 0;
  r16_pruned_groups_ = 0;
  child_batch_.reset();
  for (auto& worker : workers_) {
    if (worker) worker->child_batch_.reset();
  }
  // Merge scalar workers through the accumulator contract. No group keys
  // exist for a hash merge. Empty input also needs the default result row.
  if (group_keys_.empty()) {
    if (compact_active_ && (compact_->Empty() || !workers_.empty()))
      RETURN_IF_FAIL(DemoteCompactToAggTable());
    for (auto& worker : workers_)
      if (worker && worker->compact_active_)
        RETURN_IF_FAIL(worker->DemoteCompactToAggTable());
  }
  FlushOocPeakMemory(mem_bytes_, &last_reported_peak_bytes_);
  // Free the surrogate slot table before output-chunk admission in Finalize.
  ReleaseSurrogateState();
  // Keeps an adopted worker alive (its `input_schema_` / `aggregates_` vectors
  // are referenced by `agg_table_`) until `agg_table_` is explicitly destroyed.
  std::unique_ptr<OocGroupAggSink> adopted_base_worker;
  const ScopeExit destroy_adopted_table([&]() noexcept {
    ReleaseSurrogateState();
    ReleaseGroupJoinState();
    if (!group_join_is_worker_ && group_join_ctx_ != nullptr) {
      group_join_ctx_->ReleaseResidentMemory();
    }
    if (adopted_base_worker != nullptr) {
      compact_.reset();
      agg_table_.reset();
      adopted_base_worker.reset();
    }
  });
  auto make_leaf_source =
      [&](PartitionLeafSet leaves,
          bool compact_only) -> std::shared_ptr<PipelineSource> {
    ResetInt64KeyIndex();
    if (grant_cache_.has_value()) {
      grant_cache_->ReleaseAll();
    }
    auto leaf_guard = std::move(consumer_guard_);
    consumer_guard_.reset();
    output_groups_ = std::make_shared<std::atomic<size_t>>(
        leaves.leaves.empty() ? size_t{0} : kDeferredGroupCount);
    finalized_ = true;
    return std::make_shared<GroupAggLeafSource>(
        &ctx->spill_store, std::move(leaves), input_schema_, output_schema_,
        group_keys_, group_key_slots_, aggregate_owners_, aggregates_,
        having_predicate_, having_conjuncts_, output_limit_, topk_hint_,
        all_combinable_, compact_layout_, compact_only, has_collection_agg_,
        single_distinct_child_slot_, shared_distinct_agg_indices_,
        skew_strip_aggregates_, budget_bytes_, &ctx->grant,
        std::move(leaf_guard), label_ + "Output", output_groups_);
  };
  auto finish_chunk_source =
      [&](size_t out_count, size_t release_live_bytes,
          std::vector<TileView>&& chunks) -> std::shared_ptr<PipelineSource> {
    output_groups_ = std::make_shared<std::atomic<size_t>>(out_count);
    finalized_ = true;
    compact_.reset();
    compact_active_ = false;
    agg_table_.reset();
    ResetInt64KeyIndex();
    if (grant_cache_.has_value() && release_live_bytes > 0) {
      grant_cache_->Release(release_live_bytes);
    }
    ResetAllMemBytes();
    auto out_guard = std::move(consumer_guard_);
    consumer_guard_.reset();
    auto out_cache = std::move(grant_cache_);
    grant_cache_.reset();
    size_t true_bytes = 0;
    for (const TileView& c : chunks) {
      true_bytes = SaturatingAddBytes(true_bytes, EstimateTileMemoryBytes(c));
    }
    return WrapWithObservedBytes(
        std::make_shared<TileVectorSource>(std::move(chunks), label_ + "Output",
                                           std::move(out_guard),
                                           std::move(out_cache)),
        true_bytes);
  };
  auto publish_direct_topn =
      [&](size_t fed_count, size_t out_count, uint64_t candidate_groups,
          size_t release_live_bytes,
          std::vector<TileView>&& chunks) -> std::shared_ptr<PipelineSource> {
    ApplyTopNProjection(direct_topn_consumer_->OutputProjection(), &chunks);
    l16_fused_topn_groups_ = candidate_groups;
    output_groups_ = std::make_shared<std::atomic<size_t>>(fed_count);
    finalized_ = true;
    compact_.reset();
    compact_active_ = false;
    agg_table_.reset();
    ResetInt64KeyIndex();
    if (grant_cache_.has_value() && release_live_bytes > 0) {
      grant_cache_->Release(release_live_bytes);
    }
    ResetAllMemBytes();
    auto out_guard = std::move(consumer_guard_);
    consumer_guard_.reset();
    auto out_cache = std::move(grant_cache_);
    grant_cache_.reset();
    auto topn_src = std::make_shared<TileVectorSource>(
        std::move(chunks), label_ + "Output", std::move(out_guard),
        std::move(out_cache));
    if (direct_topn_output_binding_ != nullptr) {
      if (auto* slot = direct_topn_output_binding_->MutableRuntimeFactCounter();
          slot != nullptr && *slot != nullptr) {
        (*slot)->MarkStarted();
        (*slot)->AddRows(fed_count);
      }
    }
    direct_topn_consumer_->AcceptDirectFinalizedTopN(
        std::move(topn_src), fed_count, out_count, candidate_groups);
    return std::make_shared<TileVectorSource>(std::vector<TileView>{},
                                              label_ + "Output");
  };
  if (!combined_) RETURN_IF_FAIL(Combine(ctx));
  if (workers_.empty() && group_join_active_) {
    if (!topk_hint_.has_value() && !partition_.Partitioned()) {
      return FinalizeGroupJoin(ctx);
    }
    RETURN_IF_FAIL(DemoteGroupJoinToAggTable());
  }
  if (!workers_.empty()) {
    bool any_gj = false;
    bool all_non_empty_gj = true;
    for (const auto& w : workers_) {
      if (w == nullptr) continue;
      if (w->group_join_active_) {
        any_gj = true;
      } else if (w->partition_.Partitioned() || w->HasPendingGroups()) {
        all_non_empty_gj = false;
      }
      if (w->partition_.Partitioned()) {
        all_non_empty_gj = false;
      }
    }
    if (any_gj) {
      if (all_non_empty_gj && !topk_hint_.has_value()) {
        return FinalizeGroupJoin(ctx);
      }
      for (auto& w : workers_) {
        if (w != nullptr && w->group_join_active_) {
          RETURN_IF_FAIL(w->DemoteGroupJoinToAggTable());
        }
      }
    }
  }
  if (!workers_.empty()) {
    bool partition_merge = false;
    std::vector<size_t> active_indices;
    active_indices.reserve(workers_.size());
    size_t total_partial_groups = 0;
    size_t total_partial_bytes = 0;
    size_t largest_pos = 0;
    size_t largest_groups = 0;
    for (size_t wi = 0; wi < workers_.size(); ++wi) {
      auto& w = workers_[wi];
      if (w == nullptr) {
        continue;
      }
      FlushOocPeakMemory(w->mem_bytes_, &w->last_reported_peak_bytes_);
      total_input_rows_ += w->total_input_rows_;
      folded_rows_ += w->folded_rows_;
      represented_rows_ += w->represented_rows_;
      representative_rows_ += w->representative_rows_;
      int64_fast_key_rows_ += w->int64_fast_key_rows_;
      skew_hot_key_rows_absorbed_ += w->skew_hot_key_rows_absorbed_;
      partition_merge |= w->partition_.Partitioned();
      const size_t w_groups =
          (w->compact_active_ && w->compact_ != nullptr)
              ? w->compact_->Size()
              : (w->agg_table_ != nullptr ? w->agg_table_->size() : 0);
      const bool has_leaves = wi < combined_worker_leaves_.size() &&
                              combined_worker_leaves_[wi].has_value();
      if (w->partition_.Partitioned() || w_groups > 0 || has_leaves) {
        if (w_groups > largest_groups) {
          largest_groups = w_groups;
          largest_pos = active_indices.size();
        }
        active_indices.push_back(wi);
        // Even the radix merge may route every group to one destination.
        // Bound the worst case before adopting or mutating any worker.
        if (!PipelineGroupTable::FitsGroupIds(total_partial_groups, w_groups)) {
          partition_merge = true;
        } else {
          total_partial_groups += w_groups;
        }
        total_partial_bytes =
            SaturatingAddBytes(total_partial_bytes, w->mem_bytes_);
      } else {
        if (w->grant_cache_.has_value()) {
          w->grant_cache_->ReleaseAll();
        }
        w.reset();
      }
    }

    auto adopt_worker = [&](size_t wi, bool is_compact) {
      auto& w = workers_[wi];
      if (is_compact) {
        compact_ = std::move(w->compact_);
        compact_active_ = true;
        w->compact_active_ = false;
      } else {
        w->ResetInt64KeyIndex();
        agg_table_ = std::move(w->agg_table_);
        compact_active_ = false;
        compact_.reset();
      }
      mem_bytes_ = w->mem_bytes_;
      charged_sum_slots_ = w->charged_sum_slots_;
      last_reported_peak_bytes_ =
          std::max(last_reported_peak_bytes_, w->last_reported_peak_bytes_);
      if (grant_cache_.has_value()) {
        grant_cache_->ReleaseAll();
      }
      grant_cache_ = std::move(w->grant_cache_);
      w->partition_.Detach();
      w->mem_bytes_ = 0;
      w->charged_sum_slots_ = 0;
      if (!is_compact) {
        adopted_base_worker = std::move(w);
      } else {
        w.reset();
      }
    };
    auto release_worker = [](std::unique_ptr<OocGroupAggSink>& w) {
      if (w == nullptr) {
        return;
      }
      if (w->grant_cache_.has_value()) {
        w->grant_cache_->ReleaseAll();
      }
      w->partition_.Detach();
      w->mem_bytes_ = 0;
      w->charged_sum_slots_ = 0;
      w.reset();
    };
    auto release_all_workers = [&]() {
      for (auto& w : workers_) {
        release_worker(w);
      }
      workers_.clear();
    };
    auto can_parallel_radix_merge = [&](bool check_budget = true) -> bool {
      return !group_keys_.empty() &&
             total_partial_groups > kRadixMergeMinGroups &&
             !ProcessMemoryBudget::Global().AlwaysSpillEnabled() &&
             (!check_budget || budget_bytes_ == 0 ||
              total_partial_bytes <= budget_bytes_) &&
             (!having_predicate_ ||
              !relational_detail::ContainsQuery(having_predicate_));
    };
    auto compute_radix_parts = [&]() -> size_t {
      return ComputeRadixPartCount(active_indices.size(), total_partial_groups);
    };
    auto ensure_parent_partitioner = [&]() -> Status {
      return EnsurePartitioner(ctx);
    };

    auto maybe_flush_after_insert = [&](size_t group_cost,
                                        size_t cur_groups) -> Status {
      ObserveOocPeakMemory(mem_bytes_, &last_reported_peak_bytes_);
      const bool grant_exhausted =
          grant_cache_.has_value() && !grant_cache_->Reserve(group_cost);
      if ((budget_bytes_ > 0 && mem_bytes_ > budget_bytes_ &&
           cur_groups >= 2) ||
          grant_exhausted) {
        RETURN_IF_FAIL(ensure_parent_partitioner());
        RETURN_IF_FAIL(FlushPartialTableToPartitioner());
      }
      return Status::kSuccess;
    };

    const bool all_compact =
        !active_indices.empty() &&
        std::ranges::all_of(active_indices, [&](size_t wi) {
          return workers_[wi]->compact_active_ && workers_[wi]->compact_;
        });
    if (!partition_merge) {
      if (!all_compact) {
        for (const size_t wi : active_indices) {
          if (workers_[wi]->compact_active_) {
            RETURN_IF_FAIL(workers_[wi]->DemoteCompactToAggTable());
          }
        }
      }

      if (active_indices.empty()) {
        workers_.clear();
      } else if (active_indices.size() == 1) {
        adopt_worker(active_indices[0], all_compact);
        workers_.clear();
      } else if (all_compact) {
        // Return unused promotion slots across all compact worker tables,
        // keeping every live exact sum / wide numeric charged until retired.
        // If prepare_merge() falls back to serial merge, SyncCompactSumStorage
        // charges any subsequent promotions on the adopted destination table.
        auto release_worker_hash_index = [](OocGroupAggSink& w) noexcept {
          if (!w.compact_) return size_t{0};
          const size_t idx_bytes =
              w.compact_->buckets.size() * CompactState::kBucketEntryBytes +
              w.compact_->dense_gids.size() * CompactState::kDenseSlotBytes;
          w.compact_->ResetDense();
          std::vector<CompactState::BucketEntry>().swap(w.compact_->buckets);
          if (idx_bytes == 0) return size_t{0};
          size_t rel = std::min(w.mem_bytes_, idx_bytes);
          if (w.grant_cache_.has_value()) {
            rel = std::min(rel, w.grant_cache_->HeldBytes());
          }
          if (rel > 0) {
            w.ReleaseMemBytes(rel);
            if (w.grant_cache_.has_value()) {
              w.grant_cache_->Release(rel);
              w.grant_cache_->FlushUnusedCache();
            }
          }
          return rel;
        };
        for (size_t ai = 0; ai < active_indices.size(); ++ai) {
          OocGroupAggSink& w = *workers_[active_indices[ai]];
          total_partial_bytes -= w.TrimUnusedSumStorage();
          // Non-adopted workers are never probed again in either parallel
          // radix merge or the serial merge fallback.
          if (ai != largest_pos) {
            total_partial_bytes -= release_worker_hash_index(w);
          }
        }
        // A worker owns one stable permutation. The final slice holds
        // groups proven disjoint, which never enter a merge partition.
        struct RadixGroups {
          std::unique_ptr<uint32_t[]> gids;
          std::array<size_t, kMaxRadixParts + 2> offsets{};
          std::array<size_t, kMaxRadixParts> arena_bytes{};
          std::array<size_t, kMaxRadixParts> wide_sums{};
          std::span<const uint32_t> Slice(size_t part) const {
            const auto n = offsets[part + 1] - offsets[part];
            if (!n) return {};
            return {gids.get() + offsets[part], n};
          }
        };
        const size_t num_parts = compute_radix_parts();
        size_t merge_width = num_parts;
        struct MergeWave {
          std::array<uint8_t, kMaxRadixParts> parts{};
          uint8_t size{0};
        };
        std::array<MergeWave, kMaxRadixParts> merge_waves{};
        size_t num_merge_waves = 0;
        const size_t num_active = active_indices.size();
        constexpr size_t kRangeWords = kParallelRadixRangeWords;
        QueryMemoryGrant::LocalBatchCache scratch;
        const auto [emit_compact_chunks, use_topk_hint] =
            ComputeRadixMergeChunkPolicy(static_cast<bool>(having_predicate_),
                                         output_limit_.has_value(),
                                         group_keys_.size(), aggregates_.size(),
                                         output_schema_, topk_hint_);

        size_t output_reservation = 0;
        bool stream_compact_output = false;
        size_t retained_merge_reservation = 0;

        std::vector<RadixGroups> buckets;
        bool used_disjoint = false;
        const bool can_stream_compact =
            emit_compact_chunks && !having_predicate_ && !use_topk_hint &&
            direct_topn_consumer_ == nullptr && !output_limit_.has_value();
        size_t merge_budget = budget_bytes_;
        auto can_grow_merge_budget = [&]() noexcept -> bool {
          return CanAutoGrowOperatorBudget(ctx, merge_budget);
        };
        auto prepare_merge = [&]() -> StatusOr<bool> {
          if (!ctx || ctx->grant.SpillRequested() ||
              !can_parallel_radix_merge(/*check_budget=*/false) ||
              (merge_budget > 0 && total_partial_bytes > merge_budget &&
               !can_grow_merge_budget()))
            return false;
          // Charge the permutation and the maximum output before classifying
          // keys. Worker tables remain immutable until admission succeeds.
          constexpr size_t kWorkerBytes =
              2 * kRangeWords * sizeof(uint64_t) + 2 * sizeof(int64_t) +
              2 * sizeof(uint8_t) + sizeof(RadixGroups);
          using Wide = platform::UInt128;
          const Wide columns = group_keys_.size() + aggregates_.size();
          Wide output = 0;
          if (emit_compact_chunks) {
            // Pruning happens only after all contributions for a key have
            // merged. A valid hint bounds the output of each partition.
            const size_t groups =
                use_topk_hint ? std::min(total_partial_groups,
                                         num_parts * topk_hint_->keep_count)
                              : total_partial_groups;
            output = CompactState::ChunkOutputBytes(
                output_schema_, groups,
                use_topk_hint ? num_parts : num_parts + num_active);
          } else {
            output =
                (sizeof(Row) + columns * sizeof(Value)) * total_partial_groups;
          }
          for (size_t wi : active_indices) {
            auto& worker = *workers_[wi];
            output += worker.compact_->str_arena.size();
            if (worker.grant_cache_) worker.grant_cache_->FlushUnusedCache();
          }
          auto reserve = [&](Wide bytes) {
            const Wide peak =
                Wide{total_partial_bytes} + scratch.HeldBytes() + bytes;
            if (peak > SIZE_MAX || ctx->grant.SpillRequested()) {
              return false;
            }
            const size_t want = static_cast<size_t>(bytes);
            const size_t needed_peak = static_cast<size_t>(peak);
            if ((merge_budget > 0 && needed_peak > merge_budget) ||
                (want > 0 && can_grow_merge_budget())) {
              if (!TryGrowOperatorBudget(ctx, &merge_budget, needed_peak, want,
                                         /*geometric=*/false)) {
                return false;
              }
            }
            return !ctx->grant.SpillRequested() && scratch.Reserve(want);
          };
          auto reserve_with_wide = [&](Wide scratch_bytes, Wide wide_bytes) {
            if (wide_bytes > SIZE_MAX) return false;
            if (!reserve(scratch_bytes + wide_bytes)) return false;
            if (wide_bytes > 0) {
              // ExactF64Sum::Wide reserves sizeof(Wide) directly from
              // ctx->grant via OocQueryScope when constructed in MergeSlot.
              // Release the verified headroom so it is not double-charged.
              scratch.Release(static_cast<size_t>(wide_bytes));
              scratch.FlushUnusedCache();
            }
            return true;
          };
          scratch = QueryMemoryGrant::LocalBatchCache(&ctx->grant, 0);
          const Wide perm_bytes = Wide{total_partial_groups} * sizeof(uint32_t);
          const Wide meta_and_perm =
              Wide{num_active} * kWorkerBytes + perm_bytes;
          if (!reserve(output + meta_and_perm)) {
            if (!can_stream_compact || !reserve(meta_and_perm)) {
              return false;
            }
            stream_compact_output = true;
            output_reservation = 0;
          } else {
            output_reservation = static_cast<size_t>(output);
          }
          buckets.resize(num_active);
          auto scatter = [&](size_t ai, const CompactState& src,
                             auto is_unique) -> Status {
            auto& dst = buckets[ai];
            const auto n = src.Size();
            const auto part_bits =
                static_cast<unsigned>(std::countr_zero(num_parts));
            auto part = [&](size_t g) -> size_t {
              if (is_unique(g)) return num_parts;
              return HashSpec::Radix(src.key_hashes[g], part_bits);
            };
            const bool has_wide_sums =
                !src.sums.empty() &&
                std::ranges::any_of(
                    src.sums,
                    [](const ExactF64Sum& s) noexcept { return s.IsWide(); });
            for (size_t g = 0; g < n; ++g) {
              if ((g & 4095U) == 0) RETURN_IF_FAIL(CheckOocCancel(ctx));
              const auto p = part(g);
              ++dst.offsets[p + 1];
              if (!src.str_arena.empty() && p < num_parts) {
                std::array<std::string_view, CompactState::kMaxCompactKeys>
                    strings{};
                src.ExtractOtherStrings(src, g, &strings);
                for (size_t k = 0; k < src.ng; ++k)
                  dst.arena_bytes[p] += strings[k].size();
                if (src.has_varchar_agg) {
                  dst.arena_bytes[p] += src.GroupAggArenaBytes(g, aggregates_);
                }
              }
              if (has_wide_sums && p < num_parts) {
                const uint8_t* rec = src.GroupPtr(g);
                for (size_t i = 0; i < src.layout.updates.size(); ++i) {
                  const AggregateExpression* agg =
                      aggregates_[src.layout.updates[i]];
                  if (agg == nullptr || (agg->GetType() != AT::kSum &&
                                         agg->GetType() != AT::kAvg)) {
                    continue;
                  }
                  const auto& f = src.state_layout.fields[i];
                  if (src.GetKind(rec, f) == CompactState::kKindExact) {
                    if (const ExactF64Sum* ex = CompactState::LoadExact(rec, f);
                        ex != nullptr && ex->IsWide()) {
                      ++dst.wide_sums[p];
                    }
                  }
                }
              }
            }
            for (size_t p = 0; p <= num_parts; ++p)
              dst.offsets[p + 1] += dst.offsets[p];
            dst.gids = std::make_unique_for_overwrite<uint32_t[]>(n);
            auto cursor = dst.offsets;
            bool scattered_with_swc = false;
            if (n >= 4096) {
              std::optional<QueryMemoryGrant::LocalBatchCache> swc_cache;
              if (ooc::SwcPolicy::TryReserve(1, kMaxRadixParts + 1, &ctx->grant,
                                             &swc_cache)) {
                const bool use_nt = n * sizeof(uint32_t) >= (size_t{4} << 20);
                ooc::SwcPartitionScatter<uint32_t, kMaxRadixParts + 1> swc(
                    dst.gids.get(), cursor.data(), use_nt);
                if (swc.Init()) {
                  for (size_t g = 0; g < n; ++g) {
                    if ((g & 4095U) == 0) RETURN_IF_FAIL(CheckOocCancel(ctx));
                    swc.Push(part(g), static_cast<uint32_t>(g));
                  }
                  swc.FlushRange(num_parts + 1);
                  for (size_t p = 0; p <= num_parts; ++p) {
                    assert(cursor[p] == dst.offsets[p + 1]);
                  }
                  scattered_with_swc = true;
                }
              }
            }
            if (!scattered_with_swc) {
              for (size_t g = 0; g < n; ++g) {
                if ((g & 4095U) == 0) RETURN_IF_FAIL(CheckOocCancel(ctx));
                const auto p = part(g);
                assert(cursor[p] < dst.offsets[p + 1]);
                dst.gids[cursor[p]++] = static_cast<uint32_t>(g);
              }
            }
            return Status::kSuccess;
          };

          const bool can_check_range_disjoint =
              emit_compact_chunks && !use_topk_hint &&
              group_keys_.size() == 1 && total_partial_groups >= 4096 &&
              !workers_[active_indices[0]]->compact_->has_varchar_key &&
              !workers_[active_indices[0]]->compact_->key_types.empty() &&
              IsIntLikeType(
                  workers_[active_indices[0]]->compact_->key_types[0]);
          if (can_check_range_disjoint) {
            constexpr size_t kRangeBits = kRangeWords * 64;
            std::vector<int64_t> w_min(num_active,
                                       std::numeric_limits<int64_t>::max());
            std::vector<int64_t> w_max(num_active,
                                       std::numeric_limits<int64_t>::min());
            std::vector<uint8_t> w_has_nonnull(num_active, 0);
            std::vector<uint8_t> w_has_null(num_active, 0);
            RETURN_IF_FAIL(
                RunParallelScoped(ctx, num_active, [&](size_t ai) -> Status {
                  const CompactState& wc =
                      *workers_[active_indices[ai]]->compact_;
                  const size_t ng = wc.Size();
                  int64_t lo = std::numeric_limits<int64_t>::max();
                  int64_t hi = std::numeric_limits<int64_t>::min();
                  bool has_nn = false;
                  bool has_null = false;
                  const int64_t* kptr = wc.keys.data();
                  const uint16_t* nptr = wc.key_nulls.data();
                  for (size_t g = 0; g < ng; ++g) {
                    if ((nptr[g] & 1U) != 0U) {
                      has_null = true;
                    } else {
                      const int64_t v = kptr[g];
                      if (v < lo) lo = v;
                      if (v > hi) hi = v;
                      has_nn = true;
                    }
                  }
                  w_min[ai] = lo;
                  w_max[ai] = hi;
                  w_has_nonnull[ai] = has_nn ? 1 : 0;
                  w_has_null[ai] = has_null ? 1 : 0;
                  return Status::kSuccess;
                }));

            int64_t global_min = std::numeric_limits<int64_t>::max();
            int64_t global_max = std::numeric_limits<int64_t>::min();
            bool any_nonnull = false;
            size_t null_worker_count = 0;
            for (size_t ai = 0; ai < num_active; ++ai) {
              null_worker_count += w_has_null[ai];
              if (w_has_nonnull[ai]) {
                if (w_min[ai] < global_min) global_min = w_min[ai];
                if (w_max[ai] > global_max) global_max = w_max[ai];
                any_nonnull = true;
              }
            }
            const bool nulls_overlap = null_worker_count > 1;
            const uint64_t global_min_u = static_cast<uint64_t>(global_min);
            const uint64_t span =
                any_nonnull ? (static_cast<uint64_t>(global_max) - global_min_u)
                            : 0;
            if (any_nonnull && span > 0) {
              unsigned bucket_shift = 0;
              while ((span >> bucket_shift) >= kRangeBits) {
                ++bucket_shift;
              }
              std::vector<std::array<uint64_t, kRangeWords>> w_masks(
                  num_active);
              for (auto& m : w_masks) m.fill(0);
              RETURN_IF_FAIL(
                  RunParallelScoped(ctx, num_active, [&](size_t ai) -> Status {
                    const CompactState& wc =
                        *workers_[active_indices[ai]]->compact_;
                    const size_t ng = wc.Size();
                    const int64_t* kptr = wc.keys.data();
                    const uint16_t* nptr = wc.key_nulls.data();
                    auto& mask = w_masks[ai];
                    for (size_t g = 0; g < ng; ++g) {
                      if ((nptr[g] & 1U) == 0U) {
                        const size_t b = static_cast<size_t>(
                            (static_cast<uint64_t>(kptr[g]) - global_min_u) >>
                            bucket_shift);
                        mask[b >> 6] |= (uint64_t{1} << (b & 63U));
                      }
                    }
                    return Status::kSuccess;
                  }));

              std::vector<std::array<uint64_t, kRangeWords>> other_masks(
                  num_active);
              size_t total_bits = 0;
              size_t disjoint_bits = 0;
              for (size_t ai = 0; ai < num_active; ++ai) {
                other_masks[ai].fill(0);
                for (size_t aj = 0; aj < num_active; ++aj) {
                  if (aj == ai) continue;
                  for (size_t w = 0; w < kRangeWords; ++w) {
                    other_masks[ai][w] |= w_masks[aj][w];
                  }
                }
                for (size_t w = 0; w < kRangeWords; ++w) {
                  total_bits +=
                      static_cast<size_t>(__builtin_popcountll(w_masks[ai][w]));
                  disjoint_bits += static_cast<size_t>(__builtin_popcountll(
                      w_masks[ai][w] & ~other_masks[ai][w]));
                }
              }

              // Use the range-disjoint path whenever at least 25% of occupied
              // worker buckets are globally unique.
              if (total_bits > 0 && disjoint_bits * 4 >= total_bits) {
                used_disjoint = true;
                RETURN_IF_FAIL(RunParallelScoped(
                    ctx, num_active, [&](size_t ai) -> Status {
                      const CompactState& wc =
                          *workers_[active_indices[ai]]->compact_;
                      const auto& omask = other_masks[ai];
                      bool any_ov = (nulls_overlap && w_has_null[ai]);
                      if (!any_ov) {
                        for (size_t w = 0; w < kRangeWords; ++w) {
                          if ((w_masks[ai][w] & omask[w]) != 0) {
                            any_ov = true;
                            break;
                          }
                        }
                      }
                      if (!any_ov) return Status::kSuccess;
                      RETURN_IF_FAIL(scatter(ai, wc, [&](size_t g) {
                        if (wc.key_nulls[g] & 1U) return !nulls_overlap;
                        const auto b = static_cast<size_t>(
                            (static_cast<uint64_t>(wc.keys[g]) -
                             global_min_u) >>
                            bucket_shift);
                        return ((omask[b >> 6] >> (b & 63U)) & 1ULL) == 0;
                      }));
                      return Status::kSuccess;
                    }));
              }
            }
          }

          // Ranges cannot establish ownership of interleaved or composite
          // keys. A hash bit seen in just one partial group proves that
          // group has no peer. Collisions only send extra groups through
          // the ordinary radix merge, which still compares full keys.
          if (!used_disjoint && emit_compact_chunks && !use_topk_hint) {
            const size_t words = std::bit_floor(total_partial_groups) / 8;
            const size_t mask = words * 64 - 1;
            const size_t bytes = words * 2 * sizeof(uint64_t);
            if (reserve(bytes)) {
              const ScopeExit release_masks(
                  [&]() noexcept { scratch.Release(bytes); });
              std::vector<uint64_t> seen(words), repeated(words);
              for (size_t wi : active_indices) {
                const auto& hashes = workers_[wi]->compact_->key_hashes;
                for (size_t g = 0; g < hashes.size(); ++g) {
                  if ((g & 4095U) == 0) RETURN_IF_FAIL(CheckOocCancel(ctx));
                  const size_t b = hashes[g] & mask;
                  const auto bit = uint64_t{1} << (b & 63U);
                  repeated[b >> 6] |= seen[b >> 6] & bit;
                  seen[b >> 6] |= bit;
                }
              }
              size_t singles = 0;
              for (size_t w = 0; w < words; ++w) {
                if ((w & 4095U) == 0) RETURN_IF_FAIL(CheckOocCancel(ctx));
                singles +=
                    static_cast<size_t>(std::popcount(seen[w] & ~repeated[w]));
              }
              // Avoid fragmenting output for mostly shared keys.
              if (singles >= total_partial_groups / 4) {
                used_disjoint = true;
                RETURN_IF_FAIL(RunParallelScoped(
                    ctx, num_active, [&](size_t ai) -> Status {
                      const auto& wc = *workers_[active_indices[ai]]->compact_;
                      return scatter(ai, wc, [&](size_t g) {
                        const size_t b = wc.key_hashes[g] & mask;
                        return (repeated[b >> 6] &
                                (uint64_t{1} << (b & 63U))) == 0;
                      });
                    }));
              }
            }
          }
          if (!used_disjoint) {
            RETURN_IF_FAIL(
                RunParallelScoped(ctx, num_active, [&](size_t ai) -> Status {
                  return scatter(ai, *workers_[active_indices[ai]]->compact_,
                                 [](size_t) { return false; });
                }));
          }

          // The permutation and every output live across waves. Only
          // destination tables (including long keys) and TopK heaps die
          // at the barrier. Admit the widest wave whose peak fits.
          std::array<Wide, kMaxRadixParts> costs{};
          std::array<Wide, kMaxRadixParts> hash_costs{};
          std::array<Wide, kMaxRadixParts> wide_costs{};
          std::array<size_t, kMaxRadixParts> groups{};
          std::array<uint32_t, kMaxRadixParts> contrib_workers{};
          const size_t wide_sum_bytes = ExactF64Sum::WideBufferBytes();
          for (size_t ai = 0; ai < num_active; ++ai) {
            const auto& src = *workers_[active_indices[ai]]->compact_;
            const auto bytes = src.GroupCostBytes() +
                               SumStorage(aggregates_, src.agg_expected_types,
                                          src.layout.updates);
            for (size_t p = 0; p < num_parts; ++p) {
              const auto n = buckets[ai].Slice(p).size();
              if (n == 0) continue;
              groups[p] += n;
              ++contrib_workers[p];
              costs[p] +=
                  Wide{n} * bytes + Wide{3} * buckets[ai].arena_bytes[p];
              wide_costs[p] += Wide{buckets[ai].wide_sums[p]} * wide_sum_bytes;
            }
          }
          for (size_t p = 0; p < num_parts; ++p) {
            if (!groups[p]) continue;
            if (groups[p] > SIZE_MAX / 16) return false;
            if (contrib_workers[p] == 1 && emit_compact_chunks &&
                !use_topk_hint) {
              wide_costs[p] = 0;
            }
            hash_costs[p] =
                Wide{CompactState::HashCapacityForGroups(groups[p])} *
                CompactState::kBucketEntryBytes;
            costs[p] += hash_costs[p];
            if (use_topk_hint && groups[p] > topk_hint_->keep_count)
              costs[p] += Wide{topk_hint_->keep_count} * sizeof(uint32_t);
          }
          if (stream_compact_output) {
            // In streaming mode, disjoint and single-worker partitions stay in
            // their worker `CompactState`s. Only multi-worker partitions build
            // a merged `CompactState`, whose hash buckets are dropped once the
            // partition finishes merging while its body stays resident.
            Wide total_body = 0;
            Wide total_wide = 0;
            std::array<size_t, kMaxRadixParts> active_parts{};
            size_t num_active_parts = 0;
            for (size_t p = 0; p < num_parts; ++p) {
              if (contrib_workers[p] < 2) continue;
              total_body += (costs[p] - hash_costs[p]);
              total_wide += wide_costs[p];
              active_parts[num_active_parts++] = p;
            }
            if (num_active_parts == 0) {
              num_merge_waves = 0;
              merge_width = 0;
              retained_merge_reservation =
                  static_cast<size_t>(std::min<Wide>(perm_bytes, SIZE_MAX));
              return true;
            }
            std::sort(active_parts.begin(),
                      active_parts.begin() + num_active_parts,
                      [&](size_t a, size_t b) {
                        if (hash_costs[a] != hash_costs[b]) {
                          return hash_costs[a] > hash_costs[b];
                        }
                        return a < b;
                      });
            for (; merge_width; merge_width /= 2) {
              const size_t max_w = std::min(merge_width, num_active_parts);
              const size_t num_waves = (num_active_parts + max_w - 1) / max_w;
              std::array<MergeWave, kMaxRadixParts> candidate{};
              std::array<Wide, kMaxRadixParts> wave_hash{};
              for (size_t ai = 0; ai < num_active_parts; ++ai) {
                const size_t p = active_parts[ai];
                size_t best_w = 0;
                for (size_t w = 1; w < num_waves; ++w) {
                  if (candidate[w].size >= max_w) continue;
                  if (candidate[best_w].size >= max_w ||
                      wave_hash[w] < wave_hash[best_w]) {
                    best_w = w;
                  }
                }
                candidate[best_w].parts[candidate[best_w].size++] =
                    static_cast<uint8_t>(p);
                wave_hash[best_w] += hash_costs[p];
              }
              Wide peak_hash = 0;
              for (size_t w = 0; w < num_waves; ++w) {
                peak_hash = std::max(peak_hash, wave_hash[w]);
              }
              if (reserve_with_wide(total_body + peak_hash, total_wide)) {
                merge_waves = candidate;
                num_merge_waves = num_waves;
                size_t actual_max_w = 0;
                for (size_t w = 0; w < num_merge_waves; ++w) {
                  actual_max_w =
                      std::max<size_t>(actual_max_w, merge_waves[w].size);
                }
                merge_width = actual_max_w;
                retained_merge_reservation = static_cast<size_t>(
                    std::min<Wide>(perm_bytes + total_body, SIZE_MAX));
                return true;
              }
            }
            return false;
          }
          // Pack non-empty partitions into waves of at most `merge_width` items
          // using longest-processing-time-first so skewed partitions are
          // isolated instead of pinned inside an arbitrary power-of-two slice
          // (MA-9, XC-09i).
          std::array<size_t, kMaxRadixParts> active_parts{};
          size_t num_active_parts = 0;
          for (size_t p = 0; p < num_parts; ++p) {
            if (groups[p] > 0) active_parts[num_active_parts++] = p;
          }
          std::sort(active_parts.begin(),
                    active_parts.begin() + num_active_parts,
                    [&](size_t a, size_t b) {
                      const Wide ca = costs[a] + wide_costs[a];
                      const Wide cb = costs[b] + wide_costs[b];
                      if (ca != cb) return ca > cb;
                      return a < b;
                    });
          for (; merge_width; merge_width /= 2) {
            const size_t max_w = std::min(merge_width, num_active_parts);
            if (max_w == 0) {
              num_merge_waves = 0;
              merge_width = 0;
              return true;
            }
            const size_t num_waves = (num_active_parts + max_w - 1) / max_w;
            std::array<MergeWave, kMaxRadixParts> candidate{};
            std::array<Wide, kMaxRadixParts> wave_costs{};
            std::array<Wide, kMaxRadixParts> wave_wide{};
            for (size_t ai = 0; ai < num_active_parts; ++ai) {
              const size_t p = active_parts[ai];
              size_t best_w = 0;
              bool found = false;
              for (size_t w = 0; w < num_waves; ++w) {
                if (candidate[w].size >= max_w) continue;
                const Wide cand_total = wave_costs[w] + wave_wide[w];
                const Wide best_total = wave_costs[best_w] + wave_wide[best_w];
                if (!found || cand_total < best_total) {
                  best_w = w;
                  found = true;
                }
              }
              candidate[best_w].parts[candidate[best_w].size++] =
                  static_cast<uint8_t>(p);
              wave_costs[best_w] += costs[p];
              wave_wide[best_w] += wide_costs[p];
            }
            Wide peak = 0;
            Wide peak_wide = 0;
            for (size_t w = 0; w < num_waves; ++w) {
              peak = std::max(peak, wave_costs[w]);
              peak_wide = std::max(peak_wide, wave_wide[w]);
            }
            if ((!peak && !peak_wide) || reserve_with_wide(peak, peak_wide)) {
              merge_waves = candidate;
              num_merge_waves = num_waves;
              size_t actual_max_w = 0;
              for (size_t w = 0; w < num_merge_waves; ++w) {
                actual_max_w =
                    std::max<size_t>(actual_max_w, merge_waves[w].size);
              }
              merge_width = actual_max_w;
              return true;
            }
          }
          return false;
        };
        ASSIGN_OR_RETURN(bool, admitted, prepare_merge());
        if (admitted) {
          compact_merge_width_ = static_cast<uint8_t>(merge_width);
          compact_partition_count_ = static_cast<uint8_t>(num_parts);
          compact_write_plan_ = used_disjoint
                                    ? CompactWritePlan::kReservedRange
                                    : CompactWritePlan::kPartitionOwned;
          if (stream_compact_output) {
            total_partial_bytes -= release_worker_hash_index(
                *workers_[active_indices[largest_pos]]);
            std::vector<std::unique_ptr<CompactState>> part_states(num_parts);
            std::vector<size_t> single_part_worker(num_parts, SIZE_MAX);
            for (size_t p = 0; p < num_parts; ++p) {
              size_t owner = SIZE_MAX;
              size_t owners = 0;
              for (size_t ai = 0; ai < num_active; ++ai) {
                if (!buckets[ai].Slice(p).empty()) {
                  owner = ai;
                  ++owners;
                }
              }
              if (owners == 1) {
                single_part_worker[p] = owner;
              }
            }
            for (size_t w = 0; w < num_merge_waves; ++w) {
              RETURN_IF_FAIL(CheckOocCancel(ctx));
              const MergeWave& wave = merge_waves[w];
              if (wave.size == 0) continue;
              RETURN_IF_FAIL(
                  RunParallelScoped(ctx, wave.size, [&](size_t i) -> Status {
                    const size_t p = wave.parts[i];
                    size_t max_ai = 0;
                    size_t max_len = 0;
                    size_t sum_len = 0;
                    for (size_t ai = 0; ai < num_active; ++ai) {
                      const size_t sz = buckets[ai].Slice(p).size();
                      sum_len += sz;
                      if (sz > max_len) {
                        max_len = sz;
                        max_ai = ai;
                      }
                    }
                    if (sum_len == 0 || sum_len == max_len) {
                      return Status::kSuccess;
                    }
                    auto local = std::make_unique<CompactState>(
                        group_keys_.size(), *compact_layout_,
                        workers_[active_indices[max_ai]]
                            ->compact_->state_layout);
                    local->ReserveGroups(
                        std::min<size_t>(sum_len, total_partial_groups));
                    size_t step_iter = 0;
                    auto merge_slice = [&](size_t ai) -> Status {
                      const CompactState& src =
                          *workers_[active_indices[ai]]->compact_;
                      for (uint32_t gid : buckets[ai].Slice(p)) {
                        if ((step_iter++ & 4095U) == 0) {
                          RETURN_IF_FAIL(CheckOocCancel(ctx));
                        }
                        ASSIGN_OR_RETURN(
                            bool, merged,
                            local->TryMergeGroup(
                                src, gid, aggregates_,
                                [](size_t, size_t) { return true; }));
                        if (!merged) return Status::kMemoryLimitExceeded;
                      }
                      return Status::kSuccess;
                    };
                    RETURN_IF_FAIL(merge_slice(max_ai));
                    for (size_t ai = 0; ai < num_active; ++ai) {
                      if (ai != max_ai && !buckets[ai].Slice(p).empty()) {
                        RETURN_IF_FAIL(merge_slice(ai));
                      }
                    }
                    local->ResetDense();
                    std::vector<CompactState::BucketEntry>().swap(
                        local->buckets);
                    RETURN_IF_FAIL(
                        local->CheckAllGroupSumOverflows(ctx, aggregates_));
                    part_states[p] = std::move(local);
                    return Status::kSuccess;
                  }));
            }
            // Verify SUM overflow on emitted worker slices (disjoint groups
            // and single-worker partitions) without touching merged partials.
            std::vector<uint8_t> retain_worker(num_active, 0);
            std::vector<uint8_t> retain_worker_gids(num_active, 0);
            for (size_t ai = 0; ai < num_active; ++ai) {
              if (used_disjoint) {
                if (!buckets[ai].gids) {
                  if (!workers_[active_indices[ai]]->compact_->Empty()) {
                    retain_worker[ai] = 1;
                  }
                } else if (!buckets[ai].Slice(num_parts).empty()) {
                  retain_worker[ai] = 1;
                  retain_worker_gids[ai] = 1;
                }
              }
            }
            for (size_t p = 0; p < num_parts; ++p) {
              const size_t owner = single_part_worker[p];
              if (owner != SIZE_MAX) {
                retain_worker[owner] = 1;
                retain_worker_gids[owner] = 1;
              }
            }
            RETURN_IF_FAIL(
                RunParallelScoped(ctx, num_active, [&](size_t ai) -> Status {
                  if (!retain_worker[ai]) return Status::kSuccess;
                  const CompactState& wc =
                      *workers_[active_indices[ai]]->compact_;
                  if (used_disjoint) {
                    if (!buckets[ai].gids) {
                      RETURN_IF_FAIL(
                          wc.CheckAllGroupSumOverflows(ctx, aggregates_));
                    } else if (const auto ug = buckets[ai].Slice(num_parts);
                               !ug.empty()) {
                      RETURN_IF_FAIL(
                          wc.CheckGidsSumOverflows(ctx, ug, aggregates_));
                    }
                  }
                  for (size_t p = 0; p < num_parts; ++p) {
                    if (single_part_worker[p] == ai) {
                      RETURN_IF_FAIL(wc.CheckGidsSumOverflows(
                          ctx, buckets[ai].Slice(p), aggregates_));
                    }
                  }
                  return Status::kSuccess;
                }));
            std::vector<std::unique_ptr<CompactState>> out_states;
            std::vector<std::unique_ptr<uint32_t[]>> out_gid_bufs;
            std::vector<CompactLeafAccess::StateSlice> out_slices;
            std::vector<QueryMemoryGrant::LocalBatchCache> out_caches;
            std::vector<uint32_t> worker_state_idx(
                num_active, CompactLeafAccess::StateSlice::kContiguous);
            std::vector<uint32_t> worker_gid_idx(
                num_active, CompactLeafAccess::StateSlice::kContiguous);
            size_t total_out_groups = 0;
            platform::UInt128 arena_bytes = 0;
            uint64_t retained_worker_bytes = 0;
            bool any_gid_buf = false;
            for (size_t ai = 0; ai < num_active; ++ai) {
              auto& w = workers_[active_indices[ai]];
              if (!retain_worker[ai]) {
                release_worker(w);
                continue;
              }
              worker_state_idx[ai] = static_cast<uint32_t>(out_states.size());
              arena_bytes += w->compact_->str_arena.size();
              retained_worker_bytes =
                  SaturatingAddBytes(retained_worker_bytes, w->mem_bytes_);
              out_states.push_back(std::move(w->compact_));
              w->compact_active_ = false;
              if (retain_worker_gids[ai] && buckets[ai].gids) {
                worker_gid_idx[ai] = static_cast<uint32_t>(out_gid_bufs.size());
                out_gid_bufs.push_back(std::move(buckets[ai].gids));
                any_gid_buf = true;
              }
              if (w->grant_cache_.has_value()) {
                w->grant_cache_->FlushUnusedCache();
                out_caches.push_back(std::move(*w->grant_cache_));
                w->grant_cache_.reset();
              }
              w->partition_.Detach();
              w->mem_bytes_ = 0;
              w->charged_sum_slots_ = 0;
              w.reset();
            }
            for (size_t ai = 0; ai < num_active; ++ai) {
              if (!used_disjoint || !retain_worker[ai]) continue;
              if (worker_gid_idx[ai] ==
                  CompactLeafAccess::StateSlice::kContiguous) {
                const size_t n = out_states[worker_state_idx[ai]]->Size();
                out_slices.push_back(CompactLeafAccess::StateSlice{
                    .state_idx = worker_state_idx[ai],
                    .base = 0,
                    .count = static_cast<uint32_t>(n),
                    .gid_buf_idx = CompactLeafAccess::StateSlice::kContiguous,
                });
                total_out_groups += n;
              } else {
                const size_t n = buckets[ai].offsets[num_parts + 1] -
                                 buckets[ai].offsets[num_parts];
                if (n > 0) {
                  out_slices.push_back(CompactLeafAccess::StateSlice{
                      .state_idx = worker_state_idx[ai],
                      .base =
                          static_cast<uint32_t>(buckets[ai].offsets[num_parts]),
                      .count = static_cast<uint32_t>(n),
                      .gid_buf_idx = worker_gid_idx[ai],
                  });
                  total_out_groups += n;
                }
              }
            }
            for (size_t p = 0; p < num_parts; ++p) {
              const size_t owner = single_part_worker[p];
              if (owner != SIZE_MAX) {
                const size_t n =
                    buckets[owner].offsets[p + 1] - buckets[owner].offsets[p];
                out_slices.push_back(CompactLeafAccess::StateSlice{
                    .state_idx = worker_state_idx[owner],
                    .base = static_cast<uint32_t>(buckets[owner].offsets[p]),
                    .count = static_cast<uint32_t>(n),
                    .gid_buf_idx = worker_gid_idx[owner],
                });
                total_out_groups += n;
              } else if (part_states[p] != nullptr &&
                         !part_states[p]->Empty()) {
                const size_t n = part_states[p]->Size();
                arena_bytes += part_states[p]->str_arena.size();
                const uint32_t sidx = static_cast<uint32_t>(out_states.size());
                out_states.push_back(std::move(part_states[p]));
                out_slices.push_back(CompactLeafAccess::StateSlice{
                    .state_idx = sidx,
                    .base = 0,
                    .count = static_cast<uint32_t>(n),
                    .gid_buf_idx = CompactLeafAccess::StateSlice::kContiguous,
                });
                total_out_groups += n;
              }
            }
            decltype(buckets){}.swap(buckets);
            const size_t perm_drop =
                any_gid_buf ? 0 : total_partial_groups * sizeof(uint32_t);
            const size_t keep = retained_merge_reservation > perm_drop
                                    ? (retained_merge_reservation - perm_drop)
                                    : 0;
            const size_t target_held = std::min(scratch.HeldBytes(), keep);
            if (scratch.HeldBytes() > target_held) {
              scratch.Release(scratch.HeldBytes() - target_held);
            }
            scratch.FlushUnusedCache();
            if (scratch.HeldBytes() > 0) {
              out_caches.push_back(std::move(scratch));
            }
            const auto out_est = CompactState::ChunkOutputBytes(
                                     output_schema_, total_out_groups, 1) +
                                 arena_bytes;
            const uint64_t observed = std::max<uint64_t>(
                SaturatingAddBytes(retained_worker_bytes, target_held),
                static_cast<uint64_t>(std::min<platform::UInt128>(
                    out_est, std::numeric_limits<uint64_t>::max())));
            workers_.clear();
            combined_worker_leaves_.clear();
            compact_.reset();
            compact_active_ = false;
            agg_table_.reset();
            ResetInt64KeyIndex();
            ResetAllMemBytes();
            if (grant_cache_.has_value()) {
              grant_cache_->ReleaseAll();
              grant_cache_.reset();
            }
            auto out_guard = std::move(consumer_guard_);
            consumer_guard_.reset();
            output_groups_ =
                std::make_shared<std::atomic<size_t>>(total_out_groups);
            finalized_ = true;
            return CompactLeafAccess::MakeStreamingMultiSource(
                compact_layout_, std::move(out_states), std::move(out_gid_bufs),
                std::move(out_slices), aggregate_owners_, aggregates_,
                output_schema_, total_out_groups, observed, label_ + "Output",
                std::move(out_caches), std::move(out_guard));
          }
          std::vector<std::vector<TileView>> disjoint_out_chunks;
          std::vector<size_t> disjoint_group_counts;
          if (used_disjoint) {
            disjoint_out_chunks.resize(num_active);
            disjoint_group_counts.resize(num_active);
            RETURN_IF_FAIL(
                RunParallelScoped(ctx, num_active, [&](size_t ai) -> Status {
                  const auto& wc = *workers_[active_indices[ai]]->compact_;
                  if (!buckets[ai].gids) {
                    RETURN_IF_FAIL(wc.FinishToChunks(
                        ctx, aggregates_, output_schema_, std::nullopt,
                        &disjoint_out_chunks[ai], &disjoint_group_counts[ai]));
                  } else {
                    const auto unique_gids = buckets[ai].Slice(num_parts);
                    if (unique_gids.empty()) return Status::kSuccess;
                    RETURN_IF_FAIL(wc.FinishGidsToChunks(
                        ctx, unique_gids, aggregates_, output_schema_,
                        &disjoint_out_chunks[ai], &disjoint_group_counts[ai]));
                  }
                  if (having_predicate_) {
                    return FilterChunksByHaving(
                        ctx, having_predicate_, having_conjuncts_,
                        output_schema_, std::nullopt, &disjoint_out_chunks[ai],
                        &disjoint_group_counts[ai]);
                  }
                  return Status::kSuccess;
                }));
          }
          auto run_compact_merge = [&](auto&& finish_part) -> Status {
            const ScopeExit release([&]() noexcept {
              decltype(buckets){}.swap(buckets);
              release_all_workers();
              scratch.Release(scratch.HeldBytes() - output_reservation);
            });
            if (std::none_of(buckets.begin(), buckets.end(),
                             [&](const auto& worker) {
                               return worker.offsets[num_parts] != 0;
                             }))
              return Status::kSuccess;
            auto merge_partition = [&](size_t p) -> Status {
              size_t max_ai = 0;
              size_t max_len = 0;
              size_t sum_len = 0;
              for (size_t ai = 0; ai < num_active; ++ai) {
                const size_t sz = buckets[ai].Slice(p).size();
                sum_len += sz;
                if (sz > max_len) {
                  max_len = sz;
                  max_ai = ai;
                }
              }
              if (sum_len == 0) {
                return Status::kSuccess;
              }
              // No cross-worker duplicates are possible in this slice.
              if (sum_len == max_len && emit_compact_chunks && !use_topk_hint)
                return finish_part(p,
                                   *workers_[active_indices[max_ai]]->compact_,
                                   buckets[max_ai].Slice(p));
              CompactState local_compact(
                  group_keys_.size(), *compact_layout_,
                  workers_[active_indices[max_ai]]->compact_->state_layout);
              local_compact.ReserveGroups(
                  std::min<size_t>(sum_len, total_partial_groups));
              size_t step_iter = 0;
              auto merge_worker_slice = [&](size_t ai) -> Status {
                const CompactState& src =
                    *workers_[active_indices[ai]]->compact_;
                for (uint32_t gid : buckets[ai].Slice(p)) {
                  if ((step_iter++ & 4095U) == 0) {
                    RETURN_IF_FAIL(CheckOocCancel(ctx));
                  }
                  ASSIGN_OR_RETURN(bool, merged,
                                   local_compact.TryMergeGroup(
                                       src, gid, aggregates_,
                                       [](size_t, size_t) { return true; }));
                  if (!merged) return Status::kMemoryLimitExceeded;
                }
                return Status::kSuccess;
              };
              if (max_len > 0) {
                RETURN_IF_FAIL(merge_worker_slice(max_ai));
              }
              for (size_t ai = 0; ai < num_active; ++ai) {
                if (ai != max_ai && !buckets[ai].Slice(p).empty()) {
                  RETURN_IF_FAIL(merge_worker_slice(ai));
                }
              }
              return finish_part(p, local_compact, {});
            };
            for (size_t w = 0; w < num_merge_waves; ++w) {
              RETURN_IF_FAIL(CheckOocCancel(ctx));
              const MergeWave& wave = merge_waves[w];
              if (wave.size == 0) continue;
              RETURN_IF_FAIL(RunParallelScoped(ctx, wave.size, [&](size_t i) {
                return merge_partition(wave.parts[i]);
              }));
            }
            return Status::kSuccess;
          };

          if (emit_compact_chunks) {
            std::vector<std::vector<TileView>> part_out_chunks(num_parts);
            std::vector<size_t> part_group_counts(num_parts, 0);
            std::atomic<uint64_t> l16_candidate_groups{0};
            std::atomic<uint64_t> r16_pruned{0};
            std::optional<CompactState::SharedLeadFence> lead_fence;
            if (use_topk_hint && !topk_hint_->keys.empty() &&
                CompactState::SupportsLeadKeyFence(
                    topk_hint_->keys.front(), group_keys_.size(), aggregates_,
                    output_schema_)) {
              lead_fence.emplace(topk_hint_->keys.front());
            }
            std::vector<CompactState::HavingBound> having_bounds;
            bool having_bounds_exact = false;
            if (having_predicate_) {
              CompactState::ExtractHavingBounds(
                  having_predicate_, having_conjuncts_, output_schema_,
                  group_keys_.size(), aggregates_, &having_bounds,
                  &having_bounds_exact);
            }
            RETURN_IF_FAIL(run_compact_merge([&](size_t p,
                                                 const CompactState& lc,
                                                 std::span<const uint32_t> gids)
                                                 -> Status {
              l16_candidate_groups.fetch_add(
                  gids.empty() ? lc.Size() : gids.size(),
                  std::memory_order_relaxed);
              bool skip_having_filter = false;
              if (!having_bounds.empty()) {
                RETURN_IF_FAIL(lc.CheckAllGroupSumOverflows(ctx, aggregates_));
                bool saw_unexpected = false;
                std::vector<uint32_t> kept;
                const size_t total_g = gids.empty() ? lc.Size() : gids.size();
                kept.reserve(std::min<size_t>(total_g, 256));
                if (gids.empty()) {
                  for (uint32_t g = 0; g < static_cast<uint32_t>(total_g);
                       ++g) {
                    if ((g & 4095U) == 0) RETURN_IF_FAIL(CheckOocCancel(ctx));
                    if (lc.MatchesHavingBounds(g, having_bounds, aggregates_,
                                               &saw_unexpected)) {
                      kept.push_back(g);
                    }
                  }
                } else {
                  for (size_t i = 0; i < gids.size(); ++i) {
                    if ((i & 4095U) == 0) RETURN_IF_FAIL(CheckOocCancel(ctx));
                    if (lc.MatchesHavingBounds(gids[i], having_bounds,
                                               aggregates_, &saw_unexpected)) {
                      kept.push_back(gids[i]);
                    }
                  }
                }
                if (total_g > kept.size()) {
                  r16_pruned.fetch_add(total_g - kept.size(),
                                       std::memory_order_relaxed);
                }
                RETURN_IF_FAIL(lc.FinishGidsToChunks(
                    ctx, kept, aggregates_, output_schema_, &part_out_chunks[p],
                    &part_group_counts[p]));
                skip_having_filter = having_bounds_exact && !saw_unexpected;
              } else if (!gids.empty()) {
                RETURN_IF_FAIL(lc.FinishGidsToChunks(
                    ctx, gids, aggregates_, output_schema_, &part_out_chunks[p],
                    &part_group_counts[p]));
              } else if (use_topk_hint) {
                uint64_t local_pruned = 0;
                RETURN_IF_FAIL(lc.FinishTopKToChunks(
                    ctx, aggregates_, output_schema_, *topk_hint_,
                    &part_out_chunks[p], &part_group_counts[p],
                    /*sort_all=*/false, /*offset=*/0,
                    lead_fence ? &*lead_fence : nullptr, &local_pruned));
                if (local_pruned > 0) {
                  r16_pruned.fetch_add(local_pruned, std::memory_order_relaxed);
                }
              } else {
                RETURN_IF_FAIL(lc.FinishToChunks(
                    ctx, aggregates_, output_schema_, std::nullopt,
                    &part_out_chunks[p], &part_group_counts[p]));
              }
              if (having_predicate_ && !skip_having_filter) {
                return FilterChunksByHaving(
                    ctx, having_predicate_, having_conjuncts_, output_schema_,
                    std::nullopt, &part_out_chunks[p], &part_group_counts[p]);
              }
              return Status::kSuccess;
            }));
            r16_pruned_groups_ = r16_pruned.load(std::memory_order_relaxed);
            size_t total_out_groups = 0;
            size_t total_out_chunks = 0;
            for (size_t ai = 0; ai < disjoint_out_chunks.size(); ++ai) {
              total_out_groups += disjoint_group_counts[ai];
              total_out_chunks += disjoint_out_chunks[ai].size();
            }
            for (size_t p = 0; p < num_parts; ++p) {
              total_out_groups += part_group_counts[p];
              total_out_chunks += part_out_chunks[p].size();
            }
            std::vector<TileView> all_chunks;
            all_chunks.reserve(total_out_chunks);
            for (auto& dc_vec : disjoint_out_chunks) {
              for (TileView& dc : dc_vec) {
                all_chunks.push_back(std::move(dc));
              }
              std::vector<TileView>().swap(dc_vec);
            }
            disjoint_out_chunks.clear();
            for (auto& pc : part_out_chunks) {
              for (TileView& dc : pc) {
                all_chunks.push_back(std::move(dc));
              }
              std::vector<TileView>().swap(pc);
            }
            part_out_chunks.clear();
            if (output_limit_.has_value()) {
              RETURN_IF_FAIL(FilterChunksByHaving(
                  ctx, Expression{}, {}, output_schema_, output_limit_,
                  &all_chunks, &total_out_groups));
            }
            // Keep the output continuously charged through publication.
            size_t actual = 0;
            for (const auto& chunk : all_chunks) {
              RETURN_IF_FAIL(CheckOocCancel(ctx));
              actual =
                  SaturatingAddBytes(actual, EstimateTileMemoryBytes(chunk));
            }
            if (!ctx->grant.SpillRequested() &&
                (merge_budget == 0 || actual <= merge_budget) &&
                (actual <= output_reservation ||
                 scratch.Reserve(actual - output_reservation))) {
              if (actual < output_reservation)
                scratch.Release(output_reservation - actual);
              HighTopKHint direct_hint;
              size_t direct_offset = 0;
              size_t direct_limit = 0;
              if (direct_topn_consumer_ != nullptr && !having_predicate_ &&
                  !output_limit_.has_value() &&
                  CanFeedDirectTopN(*direct_topn_consumer_, output_schema_,
                                    group_keys_.size(), aggregates_,
                                    &direct_hint, &direct_offset,
                                    &direct_limit)) {
                std::vector<TileView> merged_chunks;
                size_t merged_count = 0;
                bool merged_ok = false;
                RETURN_IF_FAIL(MergeTopKFromTiles(
                    ctx, all_chunks, output_schema_, direct_hint, direct_offset,
                    &merged_chunks, &merged_count, &merged_ok));
                if (merged_ok) {
                  size_t merged_actual = 0;
                  for (const TileView& mc : merged_chunks) {
                    merged_actual = SaturatingAddBytes(
                        merged_actual, EstimateTileMemoryBytes(mc));
                  }
                  if (merged_actual > actual &&
                      !scratch.Reserve(merged_actual - actual)) {
                    merged_ok = false;
                  }
                  if (merged_ok) {
                    std::vector<TileView>().swap(all_chunks);
                    if (merged_actual < actual) {
                      scratch.Release(actual - merged_actual);
                    }
                    uint64_t cand_groups =
                        l16_candidate_groups.load(std::memory_order_relaxed);
                    for (size_t dc : disjoint_group_counts) cand_groups += dc;
                    if (cand_groups == 0) cand_groups = total_out_groups;
                    grant_cache_ = std::move(scratch);
                    return publish_direct_topn(total_out_groups, merged_count,
                                               cand_groups, 0,
                                               std::move(merged_chunks));
                  }
                }
              }
              grant_cache_ = std::move(scratch);
              return finish_chunk_source(total_out_groups, 0,
                                         std::move(all_chunks));
            }
            output_groups_ =
                std::make_shared<std::atomic<size_t>>(total_out_groups);
            finalized_ = true;
            compact_.reset();
            compact_active_ = false;
            agg_table_.reset();
            ResetInt64KeyIndex();
            ResetAllMemBytes();
            SpillableStore::Options sopts;
            sopts.spill_store = &ctx->spill_store;
            sopts.memory_budget_bytes = budget_bytes_;
            sopts.grant = &ctx->grant;
            sopts.force_spill = true;
            auto ready_store = std::make_unique<SpillableStore>(sopts);
            size_t total_true_bytes = 0;
            for (const TileView& dc : all_chunks) {
              RETURN_IF_FAIL(CheckOocCancel(ctx));
              total_true_bytes = SaturatingAddBytes(
                  total_true_bytes, EstimateTileMemoryBytes(dc));
              RETURN_IF_FAIL(ready_store->AppendTile(dc));
            }
            std::vector<TileView>().swap(all_chunks);
            RETURN_IF_FAIL(ready_store->Seal());
            RETURN_IF_FAIL(ready_store->ResetCursor());
            if (grant_cache_.has_value()) {
              grant_cache_->ReleaseAll();
            }
            grant_cache_.reset();
            consumer_guard_.reset();
            return WrapWithObservedBytes(
                std::make_shared<SpillableStoreSource>(std::move(ready_store),
                                                       label_ + "Output"),
                total_true_bytes);
          }

          std::vector<std::vector<Row>> part_out_rows(num_parts);
          RETURN_IF_FAIL(
              run_compact_merge([&](size_t p, const CompactState& lc,
                                    std::span<const uint32_t>) -> Status {
                return lc.FinishToRows(ctx, aggregates_, having_predicate_,
                                       having_conjuncts_, output_schema_,
                                       std::nullopt, &part_out_rows[p]);
              }));
          return FinalizeParallelOutRows(ctx, &part_out_rows);
        }

        decltype(buckets){}.swap(buckets);
        scratch.ReleaseAll();
        adopt_worker(active_indices[largest_pos], /*is_compact=*/true);
        size_t pending_bytes = total_partial_bytes - mem_bytes_;
        for (size_t ai = 0; ai < active_indices.size(); ++ai) {
          if (ai == largest_pos) {
            continue;
          }
          auto& w = workers_[active_indices[ai]];
          const size_t donor_bytes = w->mem_bytes_;
          const ScopeExit retire([&]() noexcept {
            release_worker(w);
            pending_bytes -= donor_bytes;
          });
          // The donor remains readable until its last group has merged
          // or spilled. Only return unused credit before then.
          if (w->grant_cache_) w->grant_cache_->FlushUnusedCache();
          if (w->compact_ == nullptr || w->compact_->Empty()) {
            continue;
          }
          if (partition_.Partitioned()) {
            RETURN_IF_FAIL(w->FlushPartialTableInto(partitioner_.get()));
            continue;
          }
          const size_t merge_sum_storage =
              SumStorage(aggregates_, w->compact_->agg_expected_types,
                         w->compact_->layout.updates);
          const size_t merge_sum_slots = merge_sum_storage / kSumStorageBytes;
          const size_t group_cost =
              compact_->GroupCostBytes() + merge_sum_storage;
          auto reserve_group = [&](size_t growth, size_t freed) {
            const auto gross = SaturatingAddBytes(group_cost, growth);
            if (gross < freed) {
              ReleaseMemBytes(freed - gross);
              if (grant_cache_) grant_cache_->Release(freed - gross);
            } else {
              const auto delta = gross - freed;
              if (WillAddExceed(SaturatingAddBytes(mem_bytes_, pending_bytes),
                                delta, budget_bytes_) ||
                  (grant_cache_ && !grant_cache_->Reserve(delta))) {
                (void)TrimUnusedSumStorage();
                if (WillAddExceed(SaturatingAddBytes(mem_bytes_, pending_bytes),
                                  delta, budget_bytes_) ||
                    (grant_cache_ && !grant_cache_->Reserve(delta))) {
                  return false;
                }
              }
              ChargeMemBytes(delta);
              ObserveOocPeakMemory(mem_bytes_, &last_reported_peak_bytes_);
            }
            charged_sum_slots_ += merge_sum_slots;
            return true;
          };
          for (size_t g = 0; g < w->compact_->Size(); ++g) {
            if ((g & 4095U) == 0) RETURN_IF_FAIL(CheckOocCancel(ctx));
            ASSIGN_OR_RETURN(bool, merged,
                             compact_->TryMergeGroup(
                                 *w->compact_, g, aggregates_, reserve_group));
            if (merged) {
              const size_t before_mem = mem_bytes_;
              const size_t before_slots = charged_sum_slots_;
              const bool sum_synced = SyncCompactSumStorage();
              if (sum_synced &&
                  ((charged_sum_slots_ == before_slots &&
                    mem_bytes_ == before_mem) ||
                   !WillAddExceed(SaturatingAddBytes(mem_bytes_, pending_bytes),
                                  0, budget_bytes_))) {
                continue;
              }
              ++g;  // group g is already merged into compact_
            }
            RETURN_IF_FAIL(ensure_parent_partitioner());
            RETURN_IF_FAIL(FlushPartialTableToPartitioner());
            if (g < w->compact_->Size()) {
              if (!partitioner_->IsRowMode() &&
                  CanUseTileSpill(budget_bytes_)) {
                CompactState::PartialTileBatch batch(*w->compact_, aggregates_);
                for (size_t rg = g; rg < w->compact_->Size(); ++rg) {
                  if (((rg - g) & 4095U) == 0) {
                    RETURN_IF_FAIL(CheckOocCancel(ctx));
                  }
                  RETURN_IF_FAIL(batch.AppendGroupPartial(rg));
                  if (batch.count >= kDefaultVectorSize) {
                    RETURN_IF_FAIL(batch.Flush(partitioner_.get()));
                  }
                }
                RETURN_IF_FAIL(batch.Flush(partitioner_.get()));
              } else {
                std::string blob;
                for (size_t rg = g; rg < w->compact_->Size(); ++rg) {
                  if (((rg - g) & 4095U) == 0) {
                    RETURN_IF_FAIL(CheckOocCancel(ctx));
                  }
                  ASSIGN_OR_RETURN(
                      Row, packed,
                      w->compact_->PackGroupPartial(rg, aggregates_, &blob));
                  RETURN_IF_FAIL(partitioner_->AddRow(std::move(packed)));
                }
              }
            }
            break;
          }
        }
        workers_.clear();
      } else {
        if (can_parallel_radix_merge()) {
          const size_t num_parts = compute_radix_parts();
          const size_t num_active = active_indices.size();

          std::vector<std::vector<std::vector<uint32_t>>> buckets(
              num_active, std::vector<std::vector<uint32_t>>(num_parts));
          RETURN_IF_FAIL(
              RunParallelScoped(ctx, num_active, [&](size_t ai) -> Status {
                OocGroupAggSink* w = workers_[active_indices[ai]].get();
                const size_t ng = w->agg_table_->size();
                auto& wb = buckets[ai];
                const size_t est_per_part = (ng / num_parts) + 8;
                for (size_t p = 0; p < num_parts; ++p) {
                  wb[p].reserve(est_per_part);
                }
                const auto part_bits =
                    static_cast<unsigned>(std::countr_zero(num_parts));
                for (size_t g = 0; g < ng; ++g) {
                  if ((g & 4095U) == 0) {
                    RETURN_IF_FAIL(CheckOocCancel(ctx));
                  }
                  const auto p = static_cast<size_t>(HashSpec::Radix(
                      HashGroupKeyForPartition(w->agg_table_->Key(g)),
                      part_bits));
                  wb[p].push_back(static_cast<uint32_t>(g));
                }
                return Status::kSuccess;
              }));

          // Check whether all active workers share a homogeneous single-INT64
          // or single-DATE key layout for O(1) int64 merge lookup.
          bool single_int64_homog = (group_keys_.size() == 1);
          ValueType homog_type = VT::kNull;
          bool homog_unsigned = false;
          for (const size_t wi : active_indices) {
            const OocGroupAggSink* w = workers_[wi].get();
            if (!w->int64_key_index_active_ ||
                !IsIntLikeType(w->int64_key_type_)) {
              single_int64_homog = false;
              break;
            }
            if (homog_type == VT::kNull) {
              homog_type = w->int64_key_type_;
              homog_unsigned = w->int64_key_is_unsigned_;
            } else if (homog_type != w->int64_key_type_ ||
                       homog_unsigned != w->int64_key_is_unsigned_) {
              single_int64_homog = false;
              break;
            }
          }

          // Phase B: each partition merges its disjoint slice directly in C++
          // (no serialization!) and finishes output rows in parallel.
          std::vector<std::vector<Row>> part_out_rows(num_parts);
          const Status merge_st =
              RunParallelScoped(ctx, num_parts, [&](size_t p) -> Status {
                PipelineGroupTable local_table(&input_schema_, &aggregates_);
                FlatInt64GroupMap local_int_idx;
                std::optional<size_t> local_null_gid;
                if (single_int64_homog) {
                  size_t est_groups = 0;
                  for (size_t ai = 0; ai < num_active; ++ai) {
                    est_groups = std::max(est_groups, buckets[ai][p].size());
                  }
                  local_int_idx.Reserve(est_groups);
                }
                std::string fallback_blob;
                size_t step_iter = 0;
                for (size_t ai = 0; ai < num_active; ++ai) {
                  OocGroupAggSink* w = workers_[active_indices[ai]].get();
                  for (const uint32_t g : buckets[ai][p]) {
                    if ((step_iter++ & 4095U) == 0) {
                      RETURN_IF_FAIL(CheckOocCancel(ctx));
                    }
                    const Row& key = w->agg_table_->Key(g);
                    size_t dst_gid = 0;
                    if (single_int64_homog && key.Count() == 1 &&
                        key[0].IsNull() && local_null_gid.has_value()) {
                      dst_gid = *local_null_gid;
                    } else if (single_int64_homog && key.Count() == 1 &&
                               !key[0].IsNull() && key[0].type == homog_type &&
                               key[0].IsUnsigned() == homog_unsigned) {
                      const int64_t kv = key[0].value.int_value;
                      const uint32_t found = local_int_idx.Find(kv);
                      if (found != FlatInt64GroupMap::kEmpty) {
                        dst_gid = found;
                      } else {
                        const auto* disp =
                            w->agg_table_->HasDisplayKey(g)
                                ? &w->agg_table_->DisplayKey(g).values_
                                : nullptr;
                        ASSIGN_OR_RETURN(size_t, created_gid,
                                         local_table.FindOrCreateWithDisplay(
                                             key.values_, disp));
                        dst_gid = created_gid;
                        local_int_idx.Insert(kv,
                                             static_cast<uint32_t>(dst_gid));
                      }
                    } else {
                      const auto* disp =
                          w->agg_table_->HasDisplayKey(g)
                              ? &w->agg_table_->DisplayKey(g).values_
                              : nullptr;
                      ASSIGN_OR_RETURN(size_t, created_gid,
                                       local_table.FindOrCreateWithDisplay(
                                           key.values_, disp));
                      dst_gid = created_gid;
                      if (single_int64_homog && key.Count() == 1 &&
                          key[0].IsNull()) {
                        local_null_gid = dst_gid;
                      }
                    }
                    for (size_t a = 0; a < aggregates_.size(); ++a) {
                      if (aggregates_[a] == nullptr) {
                        continue;
                      }
                      ASSIGN_OR_RETURN(AggAcc*, src_st,
                                       w->agg_table_->StateFor(g, a));
                      ASSIGN_OR_RETURN(AggAcc*, dst_st,
                                       local_table.StateFor(dst_gid, a));
                      RETURN_IF_FAIL(MergeAccumulatorDirect(
                          dst_st, *src_st, shapes_[a], &fallback_blob));
                    }
                  }
                }
                const size_t lg = local_table.size();
                auto& out_vec = part_out_rows[p];
                out_vec.reserve(lg);
                for (size_t g = 0; g < lg; ++g) {
                  if ((g & 4095U) == 0) {
                    RETURN_IF_FAIL(CheckOocCancel(ctx));
                  }
                  ASSIGN_OR_RETURN(Row, finished, local_table.Finish(g));
                  if (having_predicate_) {
                    ASSIGN_OR_RETURN(bool, keep, KeepsGroupRow(finished));
                    if (!keep) {
                      continue;
                    }
                  }
                  out_vec.push_back(std::move(finished));
                }
                return Status::kSuccess;
              });
          release_all_workers();
          RETURN_IF_FAIL(merge_st);
          return FinalizeParallelOutRows(ctx, &part_out_rows);
        }

        adopt_worker(active_indices[largest_pos], /*is_compact=*/false);
        std::string blob;
        for (size_t ai = 0; ai < active_indices.size(); ++ai) {
          if (ai == largest_pos) {
            continue;
          }
          auto& w = workers_[active_indices[ai]];
          if (w->grant_cache_.has_value()) {
            w->grant_cache_->ReleaseAll();
          }
          if (w->agg_table_ == nullptr || w->agg_table_->empty()) {
            w.reset();
            continue;
          }
          if (partition_.Partitioned()) {
            RETURN_IF_FAIL(w->FlushPartialTableInto(partitioner_.get()));
            w.reset();
            continue;
          }
          for (size_t g = 0; g < w->agg_table_->size(); ++g) {
            if ((g & 4095U) == 0) {
              RETURN_IF_FAIL(CheckOocCancel(ctx));
            }
            if (partition_.Partitioned()) {
              w->flushed_groups_ = g;
              RETURN_IF_FAIL(w->FlushPartialTableInto(partitioner_.get()));
              break;
            }
            const Row& key = w->agg_table_->Key(g);
            const auto* disp = w->agg_table_->HasDisplayKey(g)
                                   ? &w->agg_table_->DisplayKey(g).values_
                                   : nullptr;
            const size_t old_groups = agg_table_->size();
            ASSIGN_OR_RETURN(
                size_t, dst_gid,
                agg_table_->FindOrCreateWithDisplay(key.values_, disp));
            const bool inserted = (agg_table_->size() > old_groups);
            for (size_t a = 0; a < aggregates_.size(); ++a) {
              if (aggregates_[a] == nullptr) {
                continue;
              }
              ASSIGN_OR_RETURN(AggAcc*, src_st, w->agg_table_->StateFor(g, a));
              ASSIGN_OR_RETURN(AggAcc*, dst_st,
                               agg_table_->StateFor(dst_gid, a));
              RETURN_IF_FAIL(
                  MergeAccumulatorDirect(dst_st, *src_st, shapes_[a], &blob));
            }
            if (inserted) {
              const size_t group_cost = EstimateAggGroupCost(
                  GroupKeyMemoryBytes(*w->agg_table_, g), aggregates_, 64);
              mem_bytes_ += group_cost;
              RETURN_IF_FAIL(
                  maybe_flush_after_insert(group_cost, agg_table_->size()));
            }
          }
          w.reset();
        }
        workers_.clear();
      }
    } else {
      // Spilled multi-worker merge (`PIPE-03`, `OOC-10`): zero-repartition fast
      // path when only one worker produced spilled/pending data, otherwise
      // parallel hash scatter across sharded RecursivePartitioners + parallel
      // leaf Finalize.
      PartitionLeafSet leaves(&ctx->spill_store);
      if (active_indices.size() == 1) {
        const size_t wi = active_indices[0];
        auto& w = workers_[wi];
        if (wi < combined_worker_leaves_.size() &&
            combined_worker_leaves_[wi].has_value() && !w->HasPendingGroups()) {
          leaves = std::move(*combined_worker_leaves_[wi]);
          combined_worker_leaves_[wi].reset();
        } else {
          if (w->partitioner_ == nullptr) {
            RETURN_IF_FAIL(w->EnsurePartitioner(ctx));
          }
          if (w->HasPendingGroups()) {
            RETURN_IF_FAIL(w->FlushPartialTableInto(w->partitioner_.get()));
          }
          RETURN_IF_FAIL(w->partitioner_->Finalize(&leaves));
          RETURN_IF_FAIL(w->partition_key_status_);
          w->partitioner_.reset();
        }
        if (w->grant_cache_.has_value()) {
          w->grant_cache_->ReleaseAll();
        }
        w.reset();
      } else if (active_indices.size() >= 2) {
        // MA-7: when all workers share a fixed top-level radix fan-out,
        // finalize any open worker partitioners and union spilled leaves
        // directly by root_bucket without re-encoding or double-spilling.
        bool all_spilled_have_root_bucket =
            (shared_root_fanout_bits_ > 0 && all_combinable_);
        const size_t shared_buckets =
            shared_root_fanout_bits_ > 0
                ? (size_t{1} << shared_root_fanout_bits_)
                : 0;
        size_t total_all_bytes = total_partial_bytes;
        if (all_spilled_have_root_bucket) {
          combined_worker_leaves_.resize(workers_.size());
          for (const size_t wi : active_indices) {
            auto& w = workers_[wi];
            if (!combined_worker_leaves_[wi].has_value() &&
                w->partitioner_ != nullptr) {
              if (w->HasPendingGroups()) {
                RETURN_IF_FAIL(w->FlushPartialTableInto(w->partitioner_.get()));
              }
              PartitionLeafSet w_leaves;
              RETURN_IF_FAIL(w->partitioner_->Finalize(&w_leaves));
              RETURN_IF_FAIL(w->partition_key_status_);
              w->partitioner_.reset();
              combined_worker_leaves_[wi].emplace(std::move(w_leaves));
            }
          }
          for (const size_t wi : active_indices) {
            if (!combined_worker_leaves_[wi].has_value()) continue;
            for (const PartitionLeaf& lf :
                 combined_worker_leaves_[wi]->leaves) {
              total_all_bytes =
                  SaturatingAddBytes(total_all_bytes, lf.estimated_bytes);
              if (!lf.in_memory &&
                  (!lf.has_root_bucket || lf.root_bucket >= shared_buckets)) {
                all_spilled_have_root_bucket = false;
              }
            }
          }
        }
        const bool all_fit_in_memory =
            !ProcessMemoryBudget::Global().AlwaysSpillEnabled() &&
            !ctx->grant.SpillRequested() &&
            (budget_bytes_ == 0 || total_all_bytes <= budget_bytes_);

        if (all_spilled_have_root_bucket && shared_buckets > 0) {
          const auto shard_hash_fn =
              MakePackedPartitionHash(group_keys_.size());
          std::vector<PartitionLeafSet> bucket_leaves;
          bucket_leaves.reserve(shared_buckets);
          for (size_t b = 0; b < shared_buckets; ++b) {
            bucket_leaves.emplace_back(&ctx->spill_store);
          }
          std::vector<std::vector<Row>> resident_buckets(shared_buckets);
          std::vector<size_t> resident_bytes(shared_buckets, 0);
          size_t total_resident_bytes = 0;
          QueryMemoryGrant::LocalBatchCache resident_cache(
              &ctx->grant, ComputeOocGrantRefillBytes(budget_bytes_));
          std::unique_ptr<RecursivePartitioner> resident_part;
          bool spill_resident = !all_fit_in_memory;
          auto ensure_resident_part = [&]() {
            if (!resident_part) {
              RecursivePartitioner::Options ropts;
              ropts.spill_store = &ctx->spill_store;
              ropts.memory_budget_bytes = budget_bytes_;
              ropts.grant = &ctx->grant;
              ropts.fixed_root_fanout_bits = shared_root_fanout_bits_;
              ropts.force_spill = true;
              resident_part =
                  std::make_unique<RecursivePartitioner>(ropts, shard_hash_fn);
            }
          };
          auto push_resident_row = [&](Row&& r,
                                       bool allow_spill_fallback) -> Status {
            const uint32_t b = RecursivePartitioner::RadixBucket(
                shard_hash_fn(r), 0, shared_root_fanout_bits_);
            const size_t rb = EstimateRowMemoryBytes(r);
            const bool over_budget =
                (budget_bytes_ > 0 &&
                 WillAddExceed(total_resident_bytes, rb, budget_bytes_));
            if (allow_spill_fallback &&
                (over_budget || !resident_cache.Reserve(rb))) {
              spill_resident = true;
              ensure_resident_part();
              for (size_t bi = 0; bi < shared_buckets; ++bi) {
                for (Row& prev : resident_buckets[bi]) {
                  RETURN_IF_FAIL(resident_part->AddRow(std::move(prev)));
                }
                std::vector<Row>().swap(resident_buckets[bi]);
                resident_bytes[bi] = 0;
              }
              total_resident_bytes = 0;
              resident_cache.ReleaseAll();
              return resident_part->AddRow(std::move(r));
            }
            if (!allow_spill_fallback && !resident_cache.Reserve(rb)) {
              return StatusError(
                  SC::kMemoryLimitExceeded,
                  "OOC group-agg resident bucket grant exhausted");
            }
            const Status ps = RunAllocSafeWithRollback(
                [&]() -> Status {
                  resident_buckets[b].push_back(std::move(r));
                  return Status::kSuccess;
                },
                [&]() noexcept { resident_cache.Release(rb); });
            RETURN_IF_FAIL(ps);
            resident_bytes[b] = SaturatingAddBytes(resident_bytes[b], rb);
            total_resident_bytes = SaturatingAddBytes(total_resident_bytes, rb);
            return Status::kSuccess;
          };
          auto route_resident = [&](Row&& packed) -> Status {
            if (spill_resident) {
              ensure_resident_part();
              return resident_part->AddRow(std::move(packed));
            }
            return push_resident_row(std::move(packed),
                                     /*allow_spill_fallback=*/true);
          };
          for (const size_t wi : active_indices) {
            auto& w = workers_[wi];
            if (w->compact_active_ && w->compact_ != nullptr &&
                !w->compact_->Empty()) {
              std::string blob;
              for (size_t g = 0; g < w->compact_->Size(); ++g) {
                if ((g & 4095U) == 0) {
                  RETURN_IF_FAIL(CheckOocCancel(ctx));
                }
                ASSIGN_OR_RETURN(
                    Row, packed,
                    w->compact_->PackGroupPartial(g, aggregates_, &blob));
                RETURN_IF_FAIL(route_resident(std::move(packed)));
              }
              w->compact_->Reset();
            } else if (w->agg_table_ != nullptr && !w->agg_table_->empty()) {
              std::string blob;
              for (size_t g = w->flushed_groups_; g < w->agg_table_->size();
                   ++g) {
                if (((g - w->flushed_groups_) & 4095U) == 0) {
                  RETURN_IF_FAIL(CheckOocCancel(ctx));
                }
                ASSIGN_OR_RETURN(Row, packed,
                                 PackAggTableGroup(w->agg_table_.get(), g,
                                                   aggregates_, &blob));
                RETURN_IF_FAIL(route_resident(std::move(packed)));
              }
              w->agg_table_.reset();
            }
            w->ResetInt64KeyIndex();
            w->ResetAllMemBytes();
            if (wi < combined_worker_leaves_.size() &&
                combined_worker_leaves_[wi].has_value()) {
              auto& w_leaves = combined_worker_leaves_[wi]->leaves;
              for (PartitionLeaf& lf : w_leaves) {
                if (lf.in_memory) {
                  RETURN_IF_FAIL(ForEachLeafRow(
                      &ctx->spill_store, lf, ctx, [&](Row&& r) -> Status {
                        return route_resident(std::move(r));
                      }));
                } else {
                  const uint32_t b = lf.root_bucket;
                  PartitionLeaf moved = std::move(lf);
                  moved.producer_id = static_cast<uint32_t>(wi + 1);
                  lf.segment_id = kInvalidSpillSegmentId;
                  lf.in_memory = false;
                  lf.row_count = 0;
                  lf.estimated_bytes = 0;
                  bucket_leaves[b].leaves.push_back(std::move(moved));
                }
              }
              combined_worker_leaves_[wi].reset();
            }
            if (w->grant_cache_.has_value()) {
              w->grant_cache_->ReleaseAll();
            }
            w.reset();
          }
          if (resident_part != nullptr) {
            PartitionLeafSet r_leaves(&ctx->spill_store);
            RETURN_IF_FAIL(resident_part->Finalize(&r_leaves));
            resident_part.reset();
            for (PartitionLeaf& lf : r_leaves.leaves) {
              if (lf.in_memory) {
                RETURN_IF_FAIL(ForEachLeafRow(
                    &ctx->spill_store, lf, ctx, [&](Row&& r) -> Status {
                      return push_resident_row(std::move(r),
                                               /*allow_spill_fallback=*/false);
                    }));
              } else {
                const uint32_t b = lf.root_bucket;
                PartitionLeaf moved = std::move(lf);
                moved.producer_id = static_cast<uint32_t>(workers_.size() + 1);
                lf.segment_id = kInvalidSpillSegmentId;
                bucket_leaves[b].leaves.push_back(std::move(moved));
              }
            }
          }
          int32_t res_cache_idx = -1;
          if (total_resident_bytes > 0) {
            ASSIGN_OR_RETURN(int32_t, adopted_idx,
                             leaves.AdoptGrantCache(std::move(resident_cache)));
            res_cache_idx = adopted_idx;
          }
          for (size_t b = 0; b < shared_buckets; ++b) {
            if (!resident_buckets[b].empty()) {
              PartitionLeaf lf;
              lf.in_memory = true;
              lf.row_count = resident_buckets[b].size();
              lf.estimated_bytes = resident_bytes[b];
              lf.memory_rows = std::move(resident_buckets[b]);
              lf.root_bucket = static_cast<uint32_t>(b);
              lf.has_root_bucket = true;
              lf.producer_id = static_cast<uint32_t>(workers_.size() + 1);
              lf.root_fanout_bits =
                  static_cast<uint8_t>(shared_root_fanout_bits_);
              lf.cache_index = res_cache_idx;
              bucket_leaves[b].leaves.push_back(std::move(lf));
            }
            for (PartitionLeaf& lf : bucket_leaves[b].leaves) {
              leaves.leaves.push_back(std::move(lf));
            }
            bucket_leaves[b].leaves.clear();
          }
          if (res_cache_idx < 0) {
            resident_cache.ReleaseAll();
          }
          workers_.clear();
          combined_worker_leaves_.clear();
        } else {
          constexpr size_t kMaxShards = 16;
          size_t max_shards = std::min(kMaxShards, active_indices.size());
          if (budget_bytes_ > 0) {
            const size_t min_shard_span =
                std::max<size_t>(size_t{32} << 10, SpillStore::kBlockSize);
            const size_t cap =
                std::max<size_t>(2, budget_bytes_ / min_shard_span);
            max_shards = std::min(max_shards, cap);
          }
          const size_t num_shards =
              std::bit_floor(std::max<size_t>(2, max_shards));
          // Reserve all scatter buffers before publishing anything. A fixed
          // array includes the Row headers, so only their payloads consume
          // the remaining space. Leave room for the partition writers.
          struct ShardBatch {
            std::array<Row, 64> rows;
            size_t count{};
            size_t bytes{};
          };
          size_t resident = total_partial_bytes;
          for (const auto& set : combined_worker_leaves_) {
            if (!set) continue;
            for (const auto& leaf : set->leaves)
              if (leaf.in_memory)
                resident = SaturatingAddBytes(resident, leaf.estimated_bytes);
          }
          const size_t available =
              budget_bytes_ ? budget_bytes_ - std::min(budget_bytes_, resident)
                            : SIZE_MAX;
          const size_t batch_bytes =
              std::min(SpillStore::kBlockSize,
                       available / 4 / active_indices.size() / num_shards);
          QueryMemoryGrant::LocalBatchCache scatter(&ctx->grant, 0);
          const bool buffered =
              batch_bytes > sizeof(ShardBatch) &&
              !ctx->grant.SpillRequested() &&
              scatter.Reserve(batch_bytes * num_shards * active_indices.size());
          if (buffered) {
            ProcessMemoryBudget::Global().RecordOperatorPeakBytes(
                SaturatingAddBytes(resident, scatter.HeldBytes()));
          }
          // Writers share the grant with the inputs. The partitioner's leaf
          // sizing also uses this budget, after all inputs have been released.
          const size_t shard_budget =
              budget_bytes_
                  ? std::max<size_t>(
                        1, (budget_bytes_ - scatter.HeldBytes()) / num_shards)
                  : 0;
          const auto shard_hash_fn =
              MakePackedPartitionHash(group_keys_.size());

          std::vector<std::unique_ptr<RecursivePartitioner>> shard_parts(
              num_shards);
          std::array<std::mutex, kMaxShards> shard_mu;
          for (size_t s = 0; s < num_shards; ++s) {
            RecursivePartitioner::Options sopts;
            sopts.spill_store = &ctx->spill_store;
            sopts.memory_budget_bytes = shard_budget;
            sopts.grant = &ctx->grant;
            sopts.force_spill = !all_fit_in_memory;
            shard_parts[s] =
                std::make_unique<RecursivePartitioner>(sopts, shard_hash_fn);
          }

          // Without a reservation, a single producer feeds the existing
          // grant-aware partition writers directly. No per-row lock is needed.
          const size_t tasks = buffered ? active_indices.size() : 1;
          const Status scatter_st =
              RunParallelScoped(ctx, tasks, [&](size_t task) -> Status {
                std::vector<ShardBatch> batches(buffered ? num_shards : 0);
                auto flush_shard = [&](size_t s,
                                       Row* oversized = nullptr) -> Status {
                  auto& batch = batches[s];
                  if (!batch.count && !oversized) return Status::kSuccess;
                  std::scoped_lock lock(shard_mu[s]);
                  for (size_t i = 0; i < batch.count; ++i) {
                    Row& row = batch.rows[i];
                    RETURN_IF_FAIL(shard_parts[s]->AddRow(std::move(row)));
                    // A synchronous spill may encode without moving the row.
                    row = Row{};
                  }
                  batch.count = batch.bytes = 0;
                  if (oversized)
                    return shard_parts[s]->AddRow(std::move(*oversized));
                  return Status::kSuccess;
                };
                auto route_row = [&](Row&& packed) -> Status {
                  const size_t s = static_cast<size_t>(shard_hash_fn(packed)) &
                                   (num_shards - 1);
                  if (!buffered)
                    return shard_parts[s]->AddRow(std::move(packed));
                  auto& batch = batches[s];
                  const size_t payload =
                      EstimateRowMemoryBytes(packed) - sizeof(Row);
                  const size_t capacity = batch_bytes - sizeof(ShardBatch);
                  if (payload > capacity) return flush_shard(s, &packed);
                  if (batch.count == batch.rows.size() ||
                      payload > capacity - batch.bytes)
                    RETURN_IF_FAIL(flush_shard(s));
                  batch.rows[batch.count++] = std::move(packed);
                  batch.bytes += payload;
                  return Status::kSuccess;
                };

                for (size_t idx = task; idx < active_indices.size();
                     idx += tasks) {
                  const size_t wi = active_indices[idx];
                  auto& w = workers_[wi];
                  if (w->compact_active_ && w->compact_ != nullptr &&
                      !w->compact_->Empty()) {
                    std::string blob;
                    for (size_t g = 0; g < w->compact_->Size(); ++g) {
                      if ((g & 4095U) == 0) {
                        RETURN_IF_FAIL(CheckOocCancel(ctx));
                      }
                      ASSIGN_OR_RETURN(
                          Row, packed,
                          w->compact_->PackGroupPartial(g, aggregates_, &blob));
                      RETURN_IF_FAIL(route_row(std::move(packed)));
                    }
                    w->compact_->Reset();
                  } else if (w->agg_table_ != nullptr &&
                             !w->agg_table_->empty()) {
                    std::string blob;
                    for (size_t g = w->flushed_groups_;
                         g < w->agg_table_->size(); ++g) {
                      if (((g - w->flushed_groups_) & 4095U) == 0) {
                        RETURN_IF_FAIL(CheckOocCancel(ctx));
                      }
                      ASSIGN_OR_RETURN(Row, packed,
                                       PackAggTableGroup(w->agg_table_.get(), g,
                                                         aggregates_, &blob));
                      RETURN_IF_FAIL(route_row(std::move(packed)));
                    }
                    w->agg_table_.reset();
                  }
                  w->ResetInt64KeyIndex();
                  w->ResetAllMemBytes();

                  auto drain_leaves =
                      [&](PartitionLeafSet* w_leaves) -> Status {
                    size_t leaf_iter = 0;
                    for (size_t li = 0; li < w_leaves->leaves.size(); ++li) {
                      RETURN_IF_FAIL(ForEachLeafRow(
                          &ctx->spill_store, w_leaves->leaves[li], ctx,
                          [&](Row&& r) -> Status {
                            if ((leaf_iter++ & 4095U) == 0) {
                              RETURN_IF_FAIL(CheckOocCancel(ctx));
                            }
                            return route_row(std::move(r));
                          }));
                      w_leaves->DropLeaf(li);
                    }
                    return Status::kSuccess;
                  };

                  if (wi < combined_worker_leaves_.size() &&
                      combined_worker_leaves_[wi].has_value()) {
                    RETURN_IF_FAIL(drain_leaves(&*combined_worker_leaves_[wi]));
                    combined_worker_leaves_[wi].reset();
                  } else if (w->partitioner_ != nullptr) {
                    PartitionLeafSet w_leaves;
                    RETURN_IF_FAIL(w->partitioner_->Finalize(&w_leaves));
                    RETURN_IF_FAIL(w->partition_key_status_);
                    w->partitioner_.reset();
                    RETURN_IF_FAIL(drain_leaves(&w_leaves));
                  }
                  if (w->grant_cache_.has_value()) {
                    w->grant_cache_->ReleaseAll();
                  }
                  w.reset();
                }
                for (size_t s = 0; s < batches.size(); ++s)
                  RETURN_IF_FAIL(flush_shard(s));
                return Status::kSuccess;
              });
          scatter.ReleaseAll();
          workers_.clear();
          combined_worker_leaves_.clear();
          RETURN_IF_FAIL(scatter_st);

          std::vector<PartitionLeafSet> shard_leaves;
          shard_leaves.reserve(num_shards);
          for (size_t s = 0; s < num_shards; ++s) {
            shard_leaves.emplace_back(&ctx->spill_store);
          }
          RETURN_IF_FAIL(
              RunParallelScoped(ctx, num_shards, [&](size_t s) -> Status {
                RETURN_IF_FAIL(shard_parts[s]->Finalize(&shard_leaves[s]));
                shard_parts[s].reset();
                return Status::kSuccess;
              }));
          for (size_t s = 0; s < num_shards; ++s) {
            RETURN_IF_FAIL(leaves.AdoptFrom(std::move(shard_leaves[s])));
          }
        }
      }

      workers_.clear();
      combined_worker_leaves_.clear();
      compact_.reset();
      compact_active_ = false;
      agg_table_.reset();
      ResetInt64KeyIndex();
      ResetAllMemBytes();
      return make_leaf_source(std::move(leaves), all_compact);
    }
  }
  if (!partition_.Partitioned()) {
    if (compact_active_ && compact_ != nullptr) {
      // Release unused pre-charged ExactF64Sum/WideNumericSum slots and the
      // now-dead probe hash/dense index before admitting or streaming output.
      (void)TrimUnusedSumStorage();
      {
        const size_t idx_bytes =
            compact_->buckets.size() * CompactState::kBucketEntryBytes +
            compact_->dense_gids.size() * CompactState::kDenseSlotBytes;
        compact_->ResetDense();
        std::vector<CompactState::BucketEntry>().swap(compact_->buckets);
        if (idx_bytes > 0) {
          size_t rel = std::min(mem_bytes_, idx_bytes);
          if (grant_cache_.has_value()) {
            rel = std::min(rel, grant_cache_->HeldBytes());
          }
          if (rel > 0) {
            ReleaseMemBytes(rel);
            if (grant_cache_.has_value()) {
              grant_cache_->Release(rel);
              grant_cache_->FlushUnusedCache();
            }
          }
        }
      }
      const bool always_spill =
          ProcessMemoryBudget::Global().AlwaysSpillEnabled();
      const bool schema_matches =
          compact_->ng + compact_->na == output_schema_.ColumnCount();
      if (!always_spill && schema_matches) {
        HighTopKHint direct_hint;
        size_t direct_offset = 0;
        size_t direct_limit = 0;
        const bool use_direct_topn =
            direct_topn_consumer_ != nullptr && !having_predicate_ &&
            !output_limit_.has_value() &&
            CanFeedDirectTopN(*direct_topn_consumer_, output_schema_,
                              compact_->ng, aggregates_, &direct_hint,
                              &direct_offset, &direct_limit);
        const bool use_topk_hint =
            !use_direct_topn && !having_predicate_ &&
            !output_limit_.has_value() && topk_hint_.has_value() &&
            !topk_hint_->keys.empty() && topk_hint_->keep_count <= 16384 &&
            std::all_of(topk_hint_->keys.begin(), topk_hint_->keys.end(),
                        [&](const auto& key) {
                          return key.agg_output_slot <
                                 output_schema_.ColumnCount();
                        });
        const size_t total_out =
            use_direct_topn
                ? std::min(compact_->Size(), direct_limit)
                : (output_limit_.has_value()
                       ? (having_predicate_
                              ? std::min(compact_->Size(),
                                         SaturatingAddBytes(*output_limit_,
                                                            kDefaultVectorSize))
                              : std::min(compact_->Size(), *output_limit_))
                       : (use_topk_hint ? std::min(compact_->Size(),
                                                   topk_hint_->keep_count)
                                        : compact_->Size()));
        const auto output =
            CompactState::ChunkOutputBytes(output_schema_, total_out, 1) +
            compact_->str_arena.size();
        const bool grant_ok =
            output <= SIZE_MAX &&
            !WillAddExceed(mem_bytes_, static_cast<size_t>(output),
                           budget_bytes_) &&
            (!grant_cache_ ||
             grant_cache_->Reserve(static_cast<size_t>(output)));
        if (grant_ok) {
          std::vector<TileView> out_chunks;
          size_t out_count = 0;
          if (use_direct_topn) {
            const size_t num_groups = compact_->Size();
            RETURN_IF_FAIL(compact_->FinishTopKToChunks(
                ctx, aggregates_, output_schema_, direct_hint, &out_chunks,
                &out_count, /*sort_all=*/true, direct_offset));
            const size_t fed = std::min(num_groups, direct_hint.keep_count);
            return publish_direct_topn(fed, out_count, num_groups, mem_bytes_,
                                       std::move(out_chunks));
          } else if (use_topk_hint) {
            RETURN_IF_FAIL(compact_->FinishTopKToChunks(
                ctx, aggregates_, output_schema_, *topk_hint_, &out_chunks,
                &out_count));
          } else if (having_predicate_ && output_limit_.has_value()) {
            // Preserve R16 overflow surfacing on groups pruned by HAVING+LIMIT,
            // then finish and filter one chunk at a time so peak memory stays
            // bounded by min(Size(), LIMIT + kDefaultVectorSize) (R-3).
            RETURN_IF_FAIL(
                compact_->CheckAllGroupSumOverflows(ctx, aggregates_));
            std::array<uint32_t, kDefaultVectorSize> gids_buf{};
            const size_t num_groups = compact_->Size();
            for (size_t base = 0;
                 base < num_groups && out_count < *output_limit_;
                 base += kDefaultVectorSize) {
              RETURN_IF_FAIL(CheckOocCancel(ctx));
              const size_t count =
                  std::min<size_t>(kDefaultVectorSize, num_groups - base);
              for (size_t i = 0; i < count; ++i) {
                gids_buf[i] = static_cast<uint32_t>(base + i);
              }
              std::vector<TileView> batch_chunks;
              size_t batch_count = 0;
              RETURN_IF_FAIL(compact_->FinishGidsToChunks(
                  ctx, std::span<const uint32_t>(gids_buf.data(), count),
                  aggregates_, output_schema_, &batch_chunks, &batch_count));
              RETURN_IF_FAIL(FilterChunksByHaving(
                  ctx, having_predicate_, having_conjuncts_, output_schema_,
                  *output_limit_ - out_count, &batch_chunks, &batch_count));
              for (TileView& c : batch_chunks) {
                if (c.Size() == 0) {
                  continue;
                }
                if (c.HasSelection()) {
                  // Compact sparse HAVING survivors into a dedicated dense
                  // arena so the 1024-row EmitChunkForGids arena and sel_arena
                  // drop immediately instead of pinning up to
                  // LIMIT * kDefaultVectorSize rows (R-3).
                  const size_t init_slab = std::clamp<size_t>(
                      static_cast<size_t>(c.Size()) *
                          std::max<size_t>(1, output_schema_.ColumnCount()) * 8,
                      kTileAlignBytes, TileArena::kMaxGrowthSlabBytes);
                  TileArena dense_arena(nullptr,
                                        TileArenaBilling::kExternallyAccounted,
                                        init_slab);
                  TileView dense;
                  RETURN_IF_FAIL(c.CompactInto(dense_arena, &dense,
                                               /*copy_strings=*/true,
                                               /*preserve_dict=*/true));
                  ASSIGN_OR_RETURN(BufferPin, pin, dense_arena.FreezeToPin());
                  if (pin) {
                    dense.AddPin(std::move(pin));
                  }
                  c = std::move(dense);
                }
                RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
                  out_chunks.push_back(std::move(c));
                  return Status::kSuccess;
                }));
              }
              out_count += batch_count;
            }
          } else {
            std::vector<CompactState::HavingBound> having_bounds;
            bool having_bounds_exact = false;
            if (having_predicate_) {
              CompactState::ExtractHavingBounds(
                  having_predicate_, having_conjuncts_, output_schema_,
                  compact_->ng, aggregates_, &having_bounds,
                  &having_bounds_exact);
            }
            if (!having_bounds.empty()) {
              RETURN_IF_FAIL(
                  compact_->CheckAllGroupSumOverflows(ctx, aggregates_));
              bool saw_unexpected = false;
              const size_t num_groups = compact_->Size();
              std::vector<uint32_t> kept;
              kept.reserve(std::min<size_t>(num_groups, 256));
              for (uint32_t g = 0; g < static_cast<uint32_t>(num_groups); ++g) {
                if ((g & 4095U) == 0) RETURN_IF_FAIL(CheckOocCancel(ctx));
                if (compact_->MatchesHavingBounds(g, having_bounds, aggregates_,
                                                  &saw_unexpected)) {
                  kept.push_back(g);
                } else {
                  ++r16_pruned_groups_;
                }
              }
              if (having_bounds_exact && !saw_unexpected &&
                  output_limit_.has_value() && kept.size() > *output_limit_) {
                kept.resize(*output_limit_);
              }
              RETURN_IF_FAIL(compact_->FinishGidsToChunks(
                  ctx, kept, aggregates_, output_schema_, &out_chunks,
                  &out_count));
              if (!having_bounds_exact || saw_unexpected) {
                RETURN_IF_FAIL(FilterChunksByHaving(
                    ctx, having_predicate_, having_conjuncts_, output_schema_,
                    output_limit_, &out_chunks, &out_count));
              }
            } else {
              RETURN_IF_FAIL(compact_->FinishToChunks(
                  ctx, aggregates_, output_schema_,
                  having_predicate_ ? std::nullopt : output_limit_, &out_chunks,
                  &out_count));
              if (having_predicate_) {
                RETURN_IF_FAIL(FilterChunksByHaving(
                    ctx, having_predicate_, having_conjuncts_, output_schema_,
                    output_limit_, &out_chunks, &out_count));
              }
            }
          }
          return finish_chunk_source(out_count, mem_bytes_,
                                     std::move(out_chunks));
        }
        // When `compact_` itself fits within `budget_bytes_` (just not
        // alongside a full upfront copy of its output tiles), stream finished
        // chunks directly from the immutable `CompactState` without doubling
        // memory or spilling.
        const bool spill_requested =
            ctx != nullptr && ctx->grant.SpillRequested();
        if (!spill_requested && !having_predicate_ &&
            (budget_bytes_ == 0 || mem_bytes_ <= budget_bytes_)) {
          const size_t total_stream =
              output_limit_.has_value()
                  ? std::min(compact_->Size(), *output_limit_)
                  : compact_->Size();
          RETURN_IF_FAIL(compact_->CheckAllGroupSumOverflows(ctx, aggregates_));
          const auto stream_out_bytes =
              CompactState::ChunkOutputBytes(output_schema_, total_stream, 1) +
              compact_->str_arena.size();
          const uint64_t observed = std::max<uint64_t>(
              mem_bytes_,
              static_cast<uint64_t>(std::min<platform::UInt128>(
                  stream_out_bytes, std::numeric_limits<uint64_t>::max())));
          if (grant_cache_.has_value()) {
            grant_cache_->FlushUnusedCache();
          }
          output_groups_ = std::make_shared<std::atomic<size_t>>(total_stream);
          finalized_ = true;
          auto owned_compact = std::move(compact_);
          compact_active_ = false;
          agg_table_.reset();
          ResetInt64KeyIndex();
          ResetAllMemBytes();
          auto out_guard = std::move(consumer_guard_);
          consumer_guard_.reset();
          auto out_cache = std::move(grant_cache_);
          grant_cache_.reset();
          return CompactLeafAccess::MakeStreamingSource(
              compact_layout_, std::move(owned_compact), aggregate_owners_,
              aggregates_, output_schema_, total_stream, observed,
              label_ + "Output", std::move(out_cache), std::move(out_guard));
        }
      }
      if (ctx != nullptr && schema_matches && !group_keys_.empty()) {
        const size_t num_groups = compact_->Size();
        if (output_limit_.has_value() && *output_limit_ < num_groups) {
          RETURN_IF_FAIL(compact_->CheckAllGroupSumOverflows(ctx, aggregates_));
        }
        SpillableStore::Options sopts;
        sopts.spill_store = &ctx->spill_store;
        sopts.memory_budget_bytes = budget_bytes_;
        sopts.grant = &ctx->grant;
        sopts.force_spill = true;
        auto ready_store = std::make_unique<SpillableStore>(sopts);
        TileArena batch_arena = MakePipelineWireArena();
        std::array<uint32_t, kDefaultVectorSize> gids_buf{};
        size_t out_count = 0;
        size_t total_true_bytes = 0;
        const size_t scan_limit =
            (!having_predicate_ && output_limit_.has_value())
                ? std::min(num_groups, *output_limit_)
                : num_groups;
        for (size_t base = 0; base < scan_limit; base += kDefaultVectorSize) {
          RETURN_IF_FAIL(CheckOocCancel(ctx));
          if (having_predicate_ && output_limit_.has_value() &&
              out_count >= *output_limit_) {
            break;
          }
          const size_t count =
              std::min<size_t>(kDefaultVectorSize, scan_limit - base);
          for (size_t i = 0; i < count; ++i) {
            gids_buf[i] = static_cast<uint32_t>(base + i);
          }
          batch_arena.Reset();
          std::vector<TileView> batch_chunks;
          batch_chunks.reserve(1);
          RETURN_IF_FAIL(compact_->EmitChunkForGids(
              ctx, aggregates_, output_schema_,
              std::span<const uint32_t>(gids_buf.data(), count), &batch_chunks,
              &batch_arena));
          size_t batch_count = count;
          if (having_predicate_) {
            const std::optional<size_t> rem =
                output_limit_.has_value()
                    ? std::optional<size_t>(*output_limit_ - out_count)
                    : std::nullopt;
            RETURN_IF_FAIL(FilterChunksByHaving(
                ctx, having_predicate_, having_conjuncts_, output_schema_, rem,
                &batch_chunks, &batch_count));
          }
          for (const TileView& tc : batch_chunks) {
            if (tc.Empty()) {
              continue;
            }
            total_true_bytes = SaturatingAddBytes(total_true_bytes,
                                                  EstimateTileMemoryBytes(tc));
            RETURN_IF_FAIL(ready_store->AppendTile(tc));
          }
          out_count += batch_count;
        }
        RETURN_IF_FAIL(ready_store->Seal());
        RETURN_IF_FAIL(ready_store->ResetCursor());
        output_groups_ = std::make_shared<std::atomic<size_t>>(out_count);
        finalized_ = true;
        compact_.reset();
        compact_active_ = false;
        agg_table_.reset();
        ResetInt64KeyIndex();
        ResetAllMemBytes();
        if (grant_cache_.has_value()) {
          grant_cache_->ReleaseAll();
          grant_cache_.reset();
        }
        consumer_guard_.reset();
        return WrapWithObservedBytes(
            std::make_shared<SpillableStoreSource>(std::move(ready_store),
                                                   label_ + "Output"),
            total_true_bytes);
      }
      return FinalizeBufferedOutput(
          ctx, mem_bytes_, compact_->Size(),
          [&](size_t g) -> StatusOr<std::optional<Row>> {
            ASSIGN_OR_RETURN(Row, finished,
                             compact_->BuildFinishedRow(g, aggregates_));
            if (having_predicate_) {
              ASSIGN_OR_RETURN(bool, keep, KeepsGroupRow(finished));
              if (!keep) {
                return std::optional<Row>{};
              }
            }
            return std::optional<Row>(std::move(finished));
          });
    }
    size_t non_combinable_agg_bytes = 0;
    if (!all_combinable_) {
      // A non-mergeable state still admits parallelism across groups. Route
      // rows stably so that each group sees exactly its original input order
      // (including the floating-point update order of online moments).
      const size_t rows = raw_rows_.size();
      const size_t parts = ctx ? std::min(ctx->permitted_dop, rows / 4096) : 0;
      const bool fixed =
          parts > 1 && PipelineGroupTable::FitsGroupIds(rows, 0) &&
          all_aggregates_direct_ && !group_keys_.empty() &&
          !having_predicate_ && !output_limit_ &&
          std::ranges::all_of(group_key_slots_,
                              [](auto slot) { return slot.has_value(); }) &&
          std::ranges::all_of(aggregates_, [](const AggregateExpression* agg) {
            if (!agg) return true;
            const AT type = agg->GetType();
            return LambAggregateTraits::Simple(*agg) && !agg->SecondaryArg() &&
                   agg->TrailingArgs().empty() && !agg->HavingCondition() &&
                   (type == AT::kCount || type == AT::kAvg ||
                    type == AT::kSum || type == AT::kVarPop ||
                    type == AT::kVarSamp || type == AT::kStddevPop ||
                    type == AT::kStddevSamp);
          });
      if (fixed && !ctx->grant.SpillRequested()) {
        // Admit the worst case before modifying any row. Each group owns
        // at most one key from its input row. Include the tail block of
        // each worker table and both the output values and the routing IDs.
        using Wide = platform::UInt128;
        // A case-insensitive key also retains its source-case display row,
        // which is another copy of the key and one map entry.
        const bool keeps_display =
            std::ranges::any_of(raw_rows_, [&](const Row& row) {
              return std::ranges::any_of(group_key_slots_, [&](auto slot) {
                return *slot < row.Count() &&
                       ValueNeedsCasePreservation(row[*slot]);
              });
            });
        const Wide display_bytes =
            keeps_display ? Wide{mem_bytes_} + Wide{rows} * 64 : Wide{0};
        const Wide bytes =
            2 * Wide{mem_bytes_} + display_bytes +
            Wide{rows} * (EstimateAggGroupCost(0, aggregates_, 128) +
                          aggregates_.size() *
                              (AggAcc::ColdStateBytes() + sizeof(Value))) +
            Wide{parts} * (512 * sizeof(AggAcc) + 4096);
        QueryMemoryGrant::LocalBatchCache scratch(&ctx->grant, 0);
        if (bytes + mem_bytes_ <= SIZE_MAX &&
            (!budget_bytes_ || bytes + mem_bytes_ <= budget_bytes_) &&
            scratch.Reserve(static_cast<size_t>(bytes))) {
          ObserveOocPeakMemory(mem_bytes_ + static_cast<size_t>(bytes),
                               &last_reported_peak_bytes_);
          // All inputs were allocated by the producer. Keep their ownership
          // there, avoiding concurrent frees into one allocator arena.
          std::vector<Row> winners(rows);
          std::vector<uint32_t> links(rows);
          RETURN_IF_FAIL(
              RunParallelScoped(ctx, parts, [&](size_t part) -> Status {
                Row key;
                for (size_t i = rows * part / parts;
                     i < rows * (part + 1) / parts; ++i) {
                  if ((i & 4095U) == 0) RETURN_IF_FAIL(CheckOocCancel(ctx));
                  RETURN_IF_FAIL(ExtractCanonicalGroupKeys(raw_rows_[i], &key));
                  links[i] = static_cast<uint32_t>(
                      HashGroupKeyForPartition(key) % parts);
                }
                return Status::kSuccess;
              }));
          std::vector<uint32_t> heads(parts, UINT32_MAX);
          for (size_t i = rows; i-- > 0;) {
            if ((i & 4095U) == 0) RETURN_IF_FAIL(CheckOocCancel(ctx));
            links[i] = std::exchange(heads[links[i]], static_cast<uint32_t>(i));
          }
          // Serial execution consumes all rows before finishing groups.
          // Keep the earliest SQL error in that order, irrespective of
          // scheduler completion order or partition number.
          struct FoldError {
            uint64_t position{UINT64_MAX};
            Status status{Status::kSuccess};
          };
          std::vector<FoldError> errors(parts);
          RETURN_IF_FAIL(
              RunParallelScoped(ctx, parts, [&](size_t part) -> Status {
                PipelineGroupTable table(&input_schema_, &aggregates_);
                std::vector<uint32_t> first;
                Row key;
                Row display_key;
                size_t step = 0;
                for (uint32_t i = heads[part]; i != UINT32_MAX; i = links[i]) {
                  if ((step++ & 4095U) == 0)
                    RETURN_IF_FAIL(CheckOocCancel(ctx));
                  bool has_display = false;
                  RETURN_IF_FAIL(ExtractCanonicalGroupKeys(
                      raw_rows_[i], &key, &display_key, &has_display));
                  ASSIGN_OR_RETURN(
                      size_t, gid,
                      table.FindOrCreateWithDisplay(
                          key.values_,
                          has_display ? &display_key.values_ : nullptr));
                  if (gid == first.size()) first.push_back(i);
                  Status st = table.Accumulate(gid, raw_rows_[i]);
                  if (!st.ok()) {
                    errors[part] = {i, std::move(st)};
                    return Status::kSuccess;
                  }
                }
                // Use the first row index for each group. This preserves
                // first appearance order even when partitions finish out of
                // order.
                for (size_t g = 0; g < first.size(); ++g) {
                  if ((g & 4095U) == 0) RETURN_IF_FAIL(CheckOocCancel(ctx));
                  auto result = table.Finish(g);
                  if (!result.HasValue()) {
                    errors[part] = {uint64_t{rows} + first[g],
                                    result.GetStatus()};
                    return Status::kSuccess;
                  }
                  winners[first[g]] = result.MoveValue();
                }
                return Status::kSuccess;
              }));
          RETURN_IF_FAIL(std::ranges::min_element(errors, std::less<>{},
                                                  &FoldError::position)
                             ->status);
          std::vector<Row>().swap(raw_rows_);
          size_t groups = 0;
          for (size_t i = 0; i < rows; ++i) {
            if ((i & 4095U) == 0) RETURN_IF_FAIL(CheckOocCancel(ctx));
            if (!winners[i].Count()) continue;
            if (groups != i) winners[groups] = std::move(winners[i]);
            ++groups;
          }
          return FinalizeBufferedOutput(
              ctx, mem_bytes_, groups,
              [&](size_t g) -> StatusOr<std::optional<Row>> {
                return std::optional<Row>(std::move(winners[g]));
              });
        }
      }
      // Keep agg_table_'s accumulated working set charged in grant_cache_
      // until agg_table_.reset() below instead of releasing the grant to 0 B
      // while DISTINCT sets / collection accumulators are still live (OOC-04).
      size_t fold_iter = 0;
      for (Row& row : raw_rows_) {
        if ((fold_iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(CheckOocCancel(ctx));
        }
        const size_t rb = EstimateRowMemoryBytes(row);
        Row key;
        Row display_key;
        bool has_display = false;
        RETURN_IF_FAIL(
            ExtractCanonicalGroupKeys(row, &key, &display_key, &has_display));
        const size_t prev_groups = agg_table_->size();
        ASSIGN_OR_RETURN(
            size_t, gid,
            agg_table_->FindOrCreateWithDisplay(
                key.values_, has_display ? &display_key.values_ : nullptr));
        const bool created_group = (agg_table_->size() > prev_groups);
        RETURN_IF_FAIL(agg_table_->Accumulate(gid, row));
        row = Row();
        const size_t group_overhead =
            created_group
                ? EstimateAggGroupCost(GroupKeyMemoryBytes(*agg_table_, gid),
                                       aggregates_, 64)
                : 0;
        const size_t agg_delta = group_overhead + rb;
        if (agg_delta <= rb) {
          const size_t delta_release = rb - agg_delta;
          if (grant_cache_.has_value() && delta_release > 0) {
            grant_cache_->Release(delta_release);
          }
          non_combinable_agg_bytes += agg_delta;
        } else {
          const size_t extra = agg_delta - rb;
          if (!grant_cache_.has_value() || grant_cache_->Reserve(extra)) {
            non_combinable_agg_bytes += agg_delta;
          } else {
            // Keep `rb` already reserved from Consume so agg_table_ remains
            // charged without over-releasing.
            non_combinable_agg_bytes += rb;
          }
        }
        mem_bytes_ = mem_bytes_ > rb ? mem_bytes_ - rb : 0;
      }
      raw_rows_.clear();
      std::vector<Row>().swap(raw_rows_);
      mem_bytes_ = non_combinable_agg_bytes;
      FlushOocPeakMemory(mem_bytes_, &last_reported_peak_bytes_);
    }
    if (group_keys_.empty() && agg_table_->empty()) {
      RETURN_IF_FAIL(agg_table_->FindOrCreate(Row{}).GetStatus());
    }
    return FinalizeBufferedOutput(
        ctx, mem_bytes_, agg_table_->size(),
        [&](size_t g) -> StatusOr<std::optional<Row>> {
          ASSIGN_OR_RETURN(Row, finished, agg_table_->Finish(g));
          if (having_predicate_) {
            ASSIGN_OR_RETURN(bool, keep, KeepsGroupRow(finished));
            if (!keep) {
              return std::optional<Row>{};
            }
          }
          return std::optional<Row>(std::move(finished));
        });
  }

  if (all_combinable_) {
    // Flush the last partial table. An empty table is a no-op; groups flushed
    // by earlier Consume calls are already in the partitioner, so an empty
    // LeafSet here only happens for genuinely empty grouped input (which
    // correctly yields zero groups).
    RETURN_IF_FAIL(FlushPartialTableToPartitioner());
  }
  PartitionLeafSet leaves;
  RETURN_IF_FAIL(partitioner_->Finalize(&leaves));
  RETURN_IF_FAIL(partition_key_status_);
  partitioner_.reset();
  return make_leaf_source(std::move(leaves), compact_active_);
}

StatusOr<std::shared_ptr<PipelineSource>>
OocGroupAggSink::FinalizeSingleRowShortcut(std::vector<Value> row_vals,
                                           uint64_t input_rows) {
  std::vector<Row> out_rows;
  if (!output_limit_.has_value() || *output_limit_ > 0) {
    Row candidate(std::move(row_vals));
    bool keep = true;
    if (having_predicate_) {
      ASSIGN_OR_RETURN(bool, verdict, KeepsGroupRow(candidate));
      keep = verdict;
    }
    if (keep) {
      out_rows.push_back(std::move(candidate));
    }
  }
  total_input_rows_ = input_rows;
  output_groups_ = std::make_shared<std::atomic<size_t>>(out_rows.size());
  finalized_ = true;
  agg_table_.reset();
  ResetInt64KeyIndex();
  raw_rows_.clear();
  std::vector<Row>().swap(raw_rows_);
  ResetAllMemBytes();
  if (grant_cache_.has_value()) {
    grant_cache_->ReleaseAll();
  }
  consumer_guard_.reset();
  if (!out_rows.empty() &&
      output_schema_.ColumnCount() == out_rows.front().Count()) {
    std::vector<TileView> tiles;
    tiles.reserve((out_rows.size() + kDefaultVectorSize - 1) /
                  kDefaultVectorSize);
    for (size_t base = 0; base < out_rows.size(); base += kDefaultVectorSize) {
      const size_t take = std::min(kDefaultVectorSize, out_rows.size() - base);
      const size_t est =
          std::max<size_t>(1, output_schema_.ColumnCount()) *
          (take * sizeof(int64_t) + kTileAlignBytes + kTileTailPadBytes);
      const size_t init_slab = std::clamp<size_t>(
          est, kTileAlignBytes, TileArena::kMaxGrowthSlabBytes);
      // Single-row metadata shortcut releases the sink grant above.
      TileArena owned(nullptr, TileArenaBilling::kExternallyAccounted,
                      init_slab);
      TileView tile;
      RETURN_IF_FAIL(PackRowSpanToTile(
          output_schema_, std::span<const Row>(out_rows.data() + base, take),
          owned, &tile));
      ASSIGN_OR_RETURN(BufferPin, pin, owned.FreezeToPin());
      if (pin) {
        tile.AddPin(std::move(pin));
      }
      tiles.push_back(std::move(tile));
    }
    return std::make_shared<TileVectorSource>(std::move(tiles),
                                              label_ + "Output");
  }
  return std::make_shared<RowVectorSource>(std::move(out_rows),
                                           label_ + "Output");
}

StatusOr<std::shared_ptr<PipelineSource>>
OocGroupAggSink::TryConsumeExactRowCount(PipelineContext* /*ctx*/,
                                         uint64_t row_count) {
  if (finalized_ || !group_keys_.empty() || aggregates_.empty() ||
      row_count > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
    return std::shared_ptr<PipelineSource>{};
  }
  for (const AggregateExpression* agg : aggregates_) {
    if (agg == nullptr || agg->GetType() != AT::kCount || agg->Distinct() ||
        agg->WhereFilter() || agg->HasWhereFilter() ||
        agg->NeedsGroupContext()) {
      return std::shared_ptr<PipelineSource>{};
    }
    if (agg->Child() != nullptr &&
        (agg->Child()->Type() != TypeTag::kColumnValue ||
         agg->Child()->AsColumnValue().GetColumnName().name != "*")) {
      return std::shared_ptr<PipelineSource>{};
    }
  }
  std::vector<Value> row_vals(aggregates_.size(),
                              Value(static_cast<int64_t>(row_count)));
  return FinalizeSingleRowShortcut(std::move(row_vals), row_count);
}

StatusOr<std::shared_ptr<PipelineSource>>
OocGroupAggSink::TryConsumeExactSourceSummary(PipelineContext* ctx,
                                              const PipelineSource& source,
                                              uint64_t* observed_rows_out) {
  if (finalized_ || !group_keys_.empty() || aggregates_.empty()) {
    return std::shared_ptr<PipelineSource>{};
  }
  RETURN_IF_FAIL(RunAllocSafe([&]() { BindAggregateInputs(); },
                              "codec summary bind inputs alloc failed"));
  if (agg_direct_slots_.size() != aggregates_.size()) {
    return std::shared_ptr<PipelineSource>{};
  }
  struct SummaryCacheEntry {
    slot_t slot;
    CodecAggKind kind;
    PipelineSource::ExactColumnAggSummary summary;
  };
  std::vector<SummaryCacheEntry> cache;
  std::vector<Value> row_vals;
  RETURN_IF_FAIL(RunAllocSafe(
      [&]() {
        cache.reserve(aggregates_.size());
        row_vals.reserve(aggregates_.size());
      },
      "codec summary scratch alloc failed"));
  std::optional<uint64_t> cached_row_count;
  std::optional<uint64_t> observed_rows;
  auto note_observed = [&](uint64_t rows) noexcept -> bool {
    if (!observed_rows.has_value()) {
      observed_rows = rows;
      return true;
    }
    return *observed_rows == rows;
  };

  for (size_t a = 0; a < aggregates_.size(); ++a) {
    const AggregateExpression* agg = aggregates_[a];
    if (agg == nullptr || agg->GetPartialMode() != PartialAggMode::kNone ||
        !LambAggregateTraits::SimpleRawInput(*agg) || agg->Distinct() ||
        agg->WhereFilter() || agg->HasWhereFilter() ||
        agg->NeedsGroupContext()) {
      return std::shared_ptr<PipelineSource>{};
    }
    const AT at = agg->GetType();
    if (at != AT::kCount && at != AT::kMin && at != AT::kMax &&
        at != AT::kSum) {
      return std::shared_ptr<PipelineSource>{};
    }
    if (at == AT::kCount && agg_direct_slots_[a].is_count_star) {
      if (!cached_row_count.has_value()) {
        cached_row_count = source.TryExactUnfilteredRowCount(ctx);
      }
      if (!cached_row_count.has_value() ||
          *cached_row_count >
              static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) ||
          !note_observed(*cached_row_count)) {
        return std::shared_ptr<PipelineSource>{};
      }
      row_vals.emplace_back(static_cast<int64_t>(*cached_row_count));
      continue;
    }
    if (!agg_direct_slots_[a].child_slot.has_value()) {
      return std::shared_ptr<PipelineSource>{};
    }
    const slot_t slot = *agg_direct_slots_[a].child_slot;
    if (slot >= input_schema_.ColumnCount()) {
      return std::shared_ptr<PipelineSource>{};
    }
    const Column& col = input_schema_.GetColumn(slot);
    if (col.IsBool() || col.IsVector()) {
      return std::shared_ptr<PipelineSource>{};
    }
    const CodecAggKind kind =
        at == AT::kCount
            ? CodecAggKind::kCount
            : (at == AT::kSum ? CodecAggKind::kSum : CodecAggKind::kMinMax);
    const PipelineSource::ExactColumnAggSummary* summary_ptr = nullptr;
    for (const SummaryCacheEntry& e : cache) {
      if (e.slot == slot && e.kind == kind) {
        summary_ptr = &e.summary;
        break;
      }
    }
    if (summary_ptr == nullptr) {
      auto got = source.TryExactUnfilteredColumnSummary(ctx, slot, kind);
      if (!got.has_value()) {
        return std::shared_ptr<PipelineSource>{};
      }
      cache.push_back(
          SummaryCacheEntry{.slot = slot, .kind = kind, .summary = *got});
      summary_ptr = &cache.back().summary;
    }
    const PipelineSource::ExactColumnAggSummary& s = *summary_ptr;
    if (!note_observed(s.row_count)) {
      return std::shared_ptr<PipelineSource>{};
    }
    if (at == AT::kCount) {
      if (!s.has_exact_non_null_count ||
          s.non_null_count >
              static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) ||
          (a < output_schema_.ColumnCount() &&
           output_schema_.GetColumn(a).Type() != ValueType::kInt64)) {
        return std::shared_ptr<PipelineSource>{};
      }
      row_vals.emplace_back(static_cast<int64_t>(s.non_null_count));
      continue;
    }
    if (at == AT::kSum) {
      if (col.Type() != ValueType::kInt64 || col.IsUnsigned() ||
          (a < output_schema_.ColumnCount() &&
           (output_schema_.GetColumn(a).Type() != ValueType::kInt64 ||
            output_schema_.GetColumn(a).IsUnsigned()))) {
        return std::shared_ptr<PipelineSource>{};
      }
      if (!s.has_exact_non_null_count) {
        return std::shared_ptr<PipelineSource>{};
      }
      if (s.non_null_count == 0) {
        row_vals.emplace_back();
        continue;
      }
      if (!s.has_exact_int_sum) {
        return std::shared_ptr<PipelineSource>{};
      }
      constexpr platform::Int128 kMinI64 = std::numeric_limits<int64_t>::min();
      constexpr platform::Int128 kMaxI64 = std::numeric_limits<int64_t>::max();
      if (s.int_sum < kMinI64 || s.int_sum > kMaxI64) {
        return std::shared_ptr<PipelineSource>{};
      }
      row_vals.emplace_back(static_cast<int64_t>(s.int_sum));
      continue;
    }
    if (a < output_schema_.ColumnCount() &&
        (output_schema_.GetColumn(a).Type() != col.Type() ||
         output_schema_.GetColumn(a).IsUnsigned() != col.IsUnsigned() ||
         output_schema_.GetColumn(a).IsBool())) {
      return std::shared_ptr<PipelineSource>{};
    }
    if (col.Type() == ValueType::kInt64 || col.Type() == ValueType::kDate ||
        col.Type() == ValueType::kTime) {
      if (!s.has_int_min_max) {
        row_vals.emplace_back();
        continue;
      }
      const int64_t v = (at == AT::kMin) ? s.int_min : s.int_max;
      if (col.Type() == ValueType::kDate) {
        row_vals.push_back(Value::DateFromDays(v));
      } else if (col.Type() == ValueType::kTime) {
        row_vals.push_back(Value::TimeFromNanos(v));
      } else {
        row_vals.push_back(col.IsUnsigned() ? Value(v).WithUnsigned()
                                            : Value(v));
      }
      continue;
    }
    if (col.Type() == ValueType::kDouble) {
      if (!s.has_dbl_min_max) {
        row_vals.emplace_back();
        continue;
      }
      row_vals.emplace_back((at == AT::kMin) ? s.dbl_min : s.dbl_max);
      continue;
    }
    return std::shared_ptr<PipelineSource>{};
  }
  const uint64_t final_rows = observed_rows.value_or(0);
  used_codec_agg_summary_ = true;
  if (observed_rows_out != nullptr) {
    *observed_rows_out = final_rows;
  }
  return FinalizeSingleRowShortcut(std::move(row_vals), final_rows);
}

void OocGroupAggSink::Explain(std::ostream& out, int indent) const {
  const std::string pad(static_cast<size_t>(std::max(0, indent)), ' ');
  // After a spill GroupAggLeafSource runs partitioned hash aggregation per
  // leaf (merging partial states when all_combinable_, re-folding raw rows
  // otherwise), falling back to ExternalSorter only on skew or oversized
  // leaves.
  const char* strategy = partition_.Partitioned()
                             ? (all_combinable_ ? "hash-combine" : "hash-spill")
                             : (group_keys_.empty() ? "scalar" : "hash");
  out << pad << (explain_header_.empty() ? label_ : explain_header_)
      << " Aggregate strategy=" << strategy;
  if (having_predicate_) {
    out << " having=" << having_predicate_->ToString();
  }
  if (output_limit_.has_value()) {
    out << " limit=" << *output_limit_;
  }
  out << "\n";
}

void OocGroupAggSink::DumpExplain(std::ostream& out, int indent) const {
  Explain(out, indent);
  if (finalized_) {
    const size_t groups = output_groups_ != nullptr
                              ? output_groups_->load(std::memory_order_relaxed)
                              : 0;
    out << std::string(static_cast<size_t>(std::max(0, indent)), ' ') << label_
        << " (groups=";
    if (groups == kDeferredGroupCount) {
      out << "deferred";
    } else {
      out << groups;
    }
    out << ", input_rows=" << total_input_rows_ << ")";
    if (compact_layout_ &&
        compact_layout_->updates.size() != aggregates_.size())
      out << " [states=" << compact_layout_->updates.size() << "/"
          << aggregates_.size() << "]";
    if (row_operand_ && weight_operand_)
      out << " [rows=%" << row_operand_->producer << " multiplicity=%"
          << weight_operand_->producer << " folded_rows=" << folded_rows_
          << "]";
    if (representative_rows_)
      out << " [representatives=" << representative_rows_
          << " represented_rows=" << represented_rows_ << "]";
    if (lamb_agg_batches_)
      out << " [lamb_agg_batches=" << lamb_agg_batches_
          << " lamb_agg_jit_attempts=" << lamb_agg_jit_attempts_ << "]";
    if (shared_key_reads_)
      out << " [lamb_agg_key_reads=" << shared_key_reads_ << "]";
    if (affine_sum_batches_ > 0)
      out << " [affine_sum_batches=" << affine_sum_batches_ << "]";
    if (cond_agg_batches_ > 0)
      out << " [cond_agg_batches=" << cond_agg_batches_ << "]";
    if (surrogate_fast_rows_ > 0)
      out << " [surrogate_dim_rows=" << surrogate_fast_rows_
          << " surrogate_dim_groups=" << surrogate_groups_created_ << "]";
    if (dict_groupby_rows_ > 0)
      out << " [dict_groupby_rows=" << dict_groupby_rows_ << "]";
    if (used_codec_agg_summary_) out << " [codec_agg_summary=true]";
    if (group_join_fast_rows_ > 0)
      out << " [group_join_rows=" << group_join_fast_rows_
          << " group_join_groups=" << group_join_groups_emitted_ << "]";
    if (child_stages_ && child_stages_->dag)
      out << " [lamb_agg_dag_defs="
          << child_stages_->dag->stage.program.code.size() << "]";
    if (fused_filter_batches_)
      out << " [fused_filter_batches=" << fused_filter_batches_ << "]";
    if (fused_map_group_agg_batches_)
      out << " [fused_map_group_agg_batches=" << fused_map_group_agg_batches_
          << "]";
    if (fused_star_group_agg_batches_)
      out << " [fused_star_group_agg_batches=" << fused_star_group_agg_batches_
          << "]";
    if (fused_child_batches_)
      out << " [lamb_agg_fused_batches=" << fused_child_batches_ << " outputs="
          << (child_stages_ ? child_stages_->unique.size() : aggregates_.size())
          << "]";
    if (child_jit_batches_)
      out << " [jit_agg_child_batches=" << child_jit_batches_ << "]";
    if (key_jit_batches_)
      out << " [jit_group_key_batches=" << key_jit_batches_ << "]";
    if (compact_merge_width_)
      out << " [compact_merge_width="
          << static_cast<unsigned>(compact_merge_width_) << "]";
    if (compact_write_plan_ == CompactWritePlan::kReservedRange) {
      out << " [write_plan=reserved_range]";
    } else if (compact_write_plan_ == CompactWritePlan::kPartitionOwned) {
      out << " [write_plan=partition_owned(P="
          << static_cast<unsigned>(compact_partition_count_) << ")]";
    }
    if (skew_hot_key_rows_absorbed_ > 0) {
      out << " [r18_hot_rows=" << skew_hot_key_rows_absorbed_ << "]";
    }
    if (l16_fused_topn_groups_ > 0) {
      out << " [l16_fused_topn_groups=" << l16_fused_topn_groups_ << "]";
    }
    if (r16_pruned_groups_ > 0) {
      out << " [r16_pruned_groups=" << r16_pruned_groups_ << "]";
    }
    if (group_agg_jit_batches_)
      out << " [jit_group_agg=" << group_agg_jit_batches_ << "]";
    out << "\n"
        << std::string(static_cast<size_t>(std::max(0, indent)), ' ')
        << "Aggregate input_rows=" << total_input_rows_ << " groups=";
    if (groups == kDeferredGroupCount)
      out << "deferred";
    else
      out << groups;
    out << '\n';
  }
}

// --- OocStreamGroupAggSource ---

OocStreamGroupAggSource::OocStreamGroupAggSource(
    std::shared_ptr<PipelineSource> upstream_source,
    std::vector<std::shared_ptr<PipelineOperator>> upstream_ops,
    Schema input_schema, std::vector<Expression> group_keys,
    std::vector<Expression> agg_expressions, Expression having_predicate,
    Schema output_schema, std::string label, std::string explain_header,
    bool require_ordered_input)
    : upstream_source_(std::move(upstream_source)),
      upstream_ops_(std::move(upstream_ops)),
      input_schema_(std::move(input_schema)),
      group_keys_(std::move(group_keys)),
      aggregate_owners_(std::move(agg_expressions)),
      having_predicate_(std::move(having_predicate)),
      output_schema_(std::move(output_schema)),
      label_(std::move(label)),
      explain_header_(std::move(explain_header)),
      require_ordered_input_(require_ordered_input) {
  aggregates_.reserve(aggregate_owners_.size());
  for (const Expression& expr : aggregate_owners_) {
    if (expr && expr->Type() == TypeTag::kAggregateExp) {
      aggregates_.push_back(&expr->AsAggregateExpression());
    } else {
      aggregates_.push_back(nullptr);
    }
  }
  having_conjuncts_ = having_predicate_ ? SplitConjuncts(having_predicate_)
                                        : std::vector<Expression>{};
  group_key_slots_.assign(group_keys_.size(), std::nullopt);
  for (size_t i = 0; i < group_keys_.size(); ++i) {
    group_key_slots_[i] = ResolveColumnSlot(group_keys_[i], input_schema_);
  }
}

Status OocStreamGroupAggSource::Open(PipelineContext* ctx) {
  RETURN_IF_FAIL(OpenStreamChain(ctx, upstream_source_, upstream_ops_));
  active_table_ =
      std::make_unique<PipelineGroupTable>(&input_schema_, &aggregates_);
  active_key_ = Row();
  have_active_group_ = false;
  in_tile_.Reset();
  in_arena_.ReleaseAll();
  pending_out_.Release();
  in_idx_ = 0;
  upstream_eof_ = (upstream_source_ == nullptr);
  finished_ = false;
  opened_ = true;
  input_rows_ = 0;
  output_groups_ = 0;
  return Status::kSuccess;
}

Status OocStreamGroupAggSource::ExtractCanonicalGroupKeys(
    const Row& input_row, Row* canonical_out, Row* display_out,
    bool* has_display_diff_out) const {
  return ExtractCanonicalKeysImpl(input_row, input_schema_, group_keys_,
                                  group_key_slots_, canonical_out, display_out,
                                  has_display_diff_out);
}

StatusOr<bool> OocStreamGroupAggSource::PullNextUpstreamChunk(
    PipelineContext* ctx) {
  in_tile_.Reset();
  in_idx_ = 0;
  if (upstream_eof_) {
    in_arena_.ReleaseAll();
    return false;
  }
  if (ctx != nullptr && ctx->grant.SpillRequested()) {
    in_arena_.ReleaseAll();
  } else {
    in_arena_.Reset();
  }
  StatusOr<bool> got_or =
      PullStreamTile(ctx, upstream_source_.get(), upstream_ops_, in_arena_,
                     &in_tile_, kDefaultVectorSize, &upstream_eof_);
  if (!got_or.HasValue()) {
    in_tile_.Reset();
    in_arena_.ReleaseAll();
    return got_or.GetStatus();
  }
  if (!got_or.Value() || in_tile_.Empty()) {
    in_tile_.Reset();
    in_arena_.ReleaseAll();
    return false;
  }
  if (HasUnresolvedRowRef(in_tile_)) {
    in_tile_.Reset();
    in_arena_.ReleaseAll();
    return StatusError(
        SC::kInvalidArgument,
        "OocStreamGroupAggSource cannot consume unresolved kRowRef");
  }
  return true;
}

StatusOr<bool> OocStreamGroupAggSource::NextTile(PipelineContext* ctx,
                                                 TileArena& arena,
                                                 TileView* out,
                                                 size_t max_rows) {
  out->Reset();
  if (max_rows == 0) {
    return false;
  }
  if (!opened_) {
    RETURN_IF_FAIL(Open(ctx));
  }
  auto flush_pending = [&]() -> StatusOr<bool> {
    ASSIGN_OR_RETURN(
        size_t, committed,
        pending_out_.Flush(arena, out, max_rows, &output_schema_,
                           /*keep_positions=*/false,
                           ctx != nullptr ? &ctx->grant : nullptr));
    output_groups_ += committed;
    return committed > 0;
  };
  if (!pending_out_.Empty()) {
    return flush_pending();
  }
  if (finished_) {
    return false;
  }
  const uint32_t cap = ClampAggTileRows(max_rows);
  RETURN_IF_FAIL(pending_out_.Reserve(cap));

  auto flush_active_group = [&]() -> Status {
    ASSIGN_OR_RETURN(Row, finished_row, active_table_->Finish(0));
    active_table_->Clear();
    have_active_group_ = false;
    ASSIGN_OR_RETURN(bool, keep,
                     EvaluateHavingOnRow(having_predicate_, having_conjuncts_,
                                         output_schema_, finished_row));
    if (keep) {
      RETURN_IF_FAIL(pending_out_.Push(std::move(finished_row)));
    }
    return Status::kSuccess;
  };
  Row cur_key;
  Row cur_display;
  size_t stream_iter = 0;
  while (pending_out_.Size() < cap) {
    if ((stream_iter++ & 4095U) == 0) {
      RETURN_IF_FAIL(CheckOocCancel(ctx));
    }
    if (in_idx_ >= in_tile_.Size()) {
      if (upstream_eof_) {
        if (have_active_group_) {
          RETURN_IF_FAIL(flush_active_group());
        }
        in_tile_.Reset();
        in_arena_.ReleaseAll();
        finished_ = true;
        break;
      }
      ASSIGN_OR_RETURN(bool, got, PullNextUpstreamChunk(ctx));
      if (!got) {
        continue;
      }
    }

    const Row row = in_tile_.RowAt(in_idx_);
    bool has_display = false;
    RETURN_IF_FAIL(
        ExtractCanonicalGroupKeys(row, &cur_key, &cur_display, &has_display));
    if (have_active_group_ &&
        !relational_detail::GroupKeyEqual{}(active_key_, cur_key)) {
      if (require_ordered_input_ &&
          CompareCanonicalGroupKeys(active_key_, cur_key) > 0) {
        return StatusError(
            SC::kInvalidArgument,
            "StreamAggregate input is not ordered by the group keys");
      }
      RETURN_IF_FAIL(flush_active_group());
      continue;
    }
    if (!have_active_group_) {
      active_key_ = std::move(cur_key);
      RETURN_IF_FAIL(active_table_
                         ->FindOrCreateWithDisplay(
                             active_key_.values_,
                             has_display ? &cur_display.values_ : nullptr)
                         .GetStatus());
      have_active_group_ = true;
    }
    RETURN_IF_FAIL(active_table_->Accumulate(0, row));
    ++input_rows_;
    ++in_idx_;
  }
  return flush_pending();
}

namespace {

void DumpStreamGroupAggExplain(
    std::ostream& out, int indent, const std::string& header,
    const Expression& having_predicate, const char* suffix_or_empty,
    const std::shared_ptr<PipelineSource>& src,
    const std::vector<std::shared_ptr<PipelineOperator>>& ops, bool is_dump) {
  const std::string pad(static_cast<size_t>(std::max(0, indent)), ' ');
  out << pad << header << " Aggregate strategy=stream";
  if (having_predicate) {
    out << " having=" << having_predicate->ToString();
  }
  out << suffix_or_empty << "\n";
  DumpStreamChain(out, indent + 2, is_dump, src, ops);
}

}  // namespace

void OocStreamGroupAggSource::Explain(std::ostream& out, int indent) const {
  DumpStreamGroupAggExplain(out, indent,
                            explain_header_.empty() ? label_ : explain_header_,
                            having_predicate_, "", upstream_source_,
                            upstream_ops_, /*is_dump=*/false);
}

void OocStreamGroupAggSource::DumpExplain(std::ostream& out, int indent) const {
  const std::string suffix = " (groups=" + std::to_string(output_groups_) +
                             ", input_rows=" + std::to_string(input_rows_) +
                             ")";
  DumpStreamGroupAggExplain(
      out, indent, explain_header_.empty() ? label_ : explain_header_,
      having_predicate_, suffix.c_str(), upstream_source_, upstream_ops_,
      /*is_dump=*/true);
}

}  // namespace tinylamb
