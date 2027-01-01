/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/pipeline/pipeline_ops.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <bitset>
#include <cstddef>
#include <limits>
#include <new>
#include <type_traits>
#include <utility>

#include "table/search_index.hpp"

#if defined(__AVX2__)
#include <immintrin.h>
#elif defined(__ARM_NEON)
#include <arm_neon.h>
#endif

#include "common/platform/process.hpp"
#include "common/scope_exit.hpp"
#include "common/string_util.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/ooc/alloc_safe.hpp"
#include "executor/detail/ooc/external_sorter.hpp"
#include "executor/detail/ooc/tile_builder.hpp"
#include "executor/detail/pipeline/ooc_common.hpp"
#include "executor/detail/pipeline/tile_view_adapter.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/constant_value.hpp"
#include "expression/evaluation_context.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/interval_expression.hpp"
#include "expression/lamb_numeric.hpp"
#include "expression/lamb_stage_arena.hpp"
#include "expression/scalar_utils.hpp"
#include "expression/stage_opt.hpp"
#include "expression/tier_c0.hpp"
#include "expression/tile_builtin.hpp"
#include "expression/unary_expression.hpp"
#include "table/fastlanes_bitpack.hpp"
#include "table/tlcs_file.hpp"
#include "transaction/transaction.hpp"
#include "type/collation.hpp"

namespace tinylamb {

namespace {

using VT = ValueType;
using BO = BinaryOperation;
using SC = StatusCode;

bool IsSameIntType(VT lt, bool lu, VT rt, bool ru) noexcept {
  return (lt == ValueType::kInt64 && rt == ValueType::kInt64 && lu == ru) ||
         (lt == ValueType::kDate && rt == ValueType::kDate) ||
         (lt == ValueType::kTime && rt == ValueType::kTime);
}

[[nodiscard]] uint32_t PointerAlignmentUpTo64(const void* ptr) noexcept {
  if (ptr == nullptr) {
    return static_cast<uint32_t>(kTileAlignBytes);
  }
  const auto addr = reinterpret_cast<uintptr_t>(ptr);
  const auto tz = static_cast<unsigned>(std::countr_zero(addr));
  return uint32_t{1} << std::min<unsigned>(tz, 6U);
}

bool AdjacentTileRowsEqual(const TileView& tile, uint32_t pr1, uint32_t pr2,
                           std::span<const slot_t> keys) {
  if (pr1 == pr2) {
    return true;
  }
  const auto width = keys.empty() ? tile.ColumnCount() : keys.size();
  for (size_t i = 0; i < width; ++i) {
    const size_t c = keys.empty() ? i : keys[i];
    const TileColumnView& col = tile.Col(c);
    const bool n1 = pr1 == kNullRowIndex || col.IsNullPhysical(pr1);
    const bool n2 = pr2 == kNullRowIndex || col.IsNullPhysical(pr2);
    if (n1 != n2) {
      return false;
    }
    if (n1) {
      continue;
    }
    if (!col.is_heterogeneous && !col.is_json) {
      if ((col.logical_type == ValueType::kInt64 ||
           col.logical_type == ValueType::kDate ||
           col.logical_type == ValueType::kTime) &&
          tile_detail::IsIntLikePhysKind(col.phys_type.kind)) {
        if (tile_detail::ReadIntPhysical(col, pr1) !=
            tile_detail::ReadIntPhysical(col, pr2)) {
          return false;
        }
        continue;
      }
      if ((col.logical_type == ValueType::kTimestamp ||
           col.logical_type == ValueType::kDatetime) &&
          col.phys_type.kind == PhysTypeKind::kTs128) {
        if (tile_detail::ReadTimestampPhysical(col, pr1) !=
            tile_detail::ReadTimestampPhysical(col, pr2)) {
          return false;
        }
        continue;
      }
      if (col.logical_type == ValueType::kVarChar && !col.has_mixed_collation &&
          col.collation == Collation::kNone &&
          col.phys_type.kind == PhysTypeKind::kSlice16) {
        if (tile_detail::ReadSlicePhysical(col, pr1).View() !=
            tile_detail::ReadSlicePhysical(col, pr2).View()) {
          return false;
        }
        continue;
      }
    }
    if (!EqualUnderCollation(col.ValueAtPhysical(pr1),
                             col.ValueAtPhysical(pr2))) {
      return false;
    }
  }
  return true;
}

bool RowEqualsTileRow(const Row& prev, const TileView& tile, uint32_t pr,
                      std::span<const slot_t> keys) {
  const auto width = keys.empty() ? tile.ColumnCount() : keys.size();
  if (prev.Count() != width) {
    return false;
  }
  for (size_t i = 0; i < width; ++i) {
    const size_t c = keys.empty() ? i : keys[i];
    const TileColumnView& col = tile.Col(c);
    const Value& pv = prev[i];
    const bool cn = pr == kNullRowIndex || col.IsNullPhysical(pr);
    if (pv.IsNull() != cn) {
      return false;
    }
    if (cn) {
      continue;
    }
    if (!col.is_heterogeneous && !col.is_json) {
      if (IsSameIntType(col.logical_type, col.IsUnsigned(), pv.type,
                        pv.IsUnsigned()) &&
          tile_detail::IsIntLikePhysKind(col.phys_type.kind)) {
        if (tile_detail::ReadIntPhysical(col, pr) != pv.value.int_value) {
          return false;
        }
        continue;
      }
      if ((col.logical_type == ValueType::kTimestamp ||
           col.logical_type == ValueType::kDatetime) &&
          col.logical_type == pv.type &&
          col.phys_type.kind == PhysTypeKind::kTs128) {
        if (tile_detail::ReadTimestampPhysical(col, pr) !=
            pv.value.timestamp_value) {
          return false;
        }
        continue;
      }
      if (col.logical_type == ValueType::kVarChar &&
          pv.type == ValueType::kVarChar && !pv.IsJson() &&
          !col.has_mixed_collation && col.collation == Collation::kNone &&
          pv.Collation() == 0 && col.phys_type.kind == PhysTypeKind::kSlice16) {
        if (tile_detail::ReadSlicePhysical(col, pr).View() !=
            pv.value.varchar_value) {
          return false;
        }
        continue;
      }
    }
    if (!EqualUnderCollation(pv, col.ValueAtPhysical(pr))) {
      return false;
    }
  }
  return true;
}

struct ScanBatchedRejectCounts {
  static constexpr size_t kInline = 8;
  std::array<uint64_t, kInline> inline_counts{};
  std::vector<uint64_t> extra_counts;

  void Add(size_t idx) {
    if (idx < kInline) {
      ++inline_counts[idx];
    } else {
      const size_t extra_idx = idx - kInline;
      if (extra_counts.size() <= extra_idx) {
        extra_counts.resize(extra_idx + 1, 0);
      }
      ++extra_counts[extra_idx];
    }
  }

  template <typename Entries>
  void Flush(const Entries& entries) {
    const size_t n = std::min(entries.size(), kInline);
    for (size_t i = 0; i < n; ++i) {
      if (inline_counts[i] != 0) {
        entries[i].group->RecordRejected(inline_counts[i]);
        inline_counts[i] = 0;
      }
    }
    for (size_t i = 0; i < extra_counts.size() && i + kInline < entries.size();
         ++i) {
      if (extra_counts[i] != 0) {
        entries[i + kInline].group->RecordRejected(extra_counts[i]);
        extra_counts[i] = 0;
      }
    }
  }
};

using relational_detail::ColumnarSnapshotGuard;

ColumnarSnapshotGuard SnapshotOf(const LSTableStore& store) noexcept {
  return {store.layout_generation.load(std::memory_order_acquire),
          store.first_pid};
}

bool CanDecodeTypedParallelScan(
    const Schema& schema,
    const std::optional<std::vector<slot_t>>& projection) {
  const auto supported = [](const Column& column) {
    const ValueType type = column.Type();
    return !column.IsVector() && column.GetCollation() == 0 &&
           (type == ValueType::kInt64 || type == ValueType::kDate ||
            type == ValueType::kDouble || type == ValueType::kVarChar ||
            type == ValueType::kBytes);
  };
  if (projection.has_value()) {
    if (projection->empty()) {
      return false;
    }
    std::optional<slot_t> previous;
    for (const slot_t slot : *projection) {
      if (slot >= schema.ColumnCount() ||
          (previous.has_value() && *previous >= slot) ||
          !supported(schema.GetColumn(slot))) {
        return false;
      }
      previous = slot;
    }
    return true;
  }
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    if (!supported(schema.GetColumn(i))) {
      return false;
    }
  }
  return schema.ColumnCount() != 0;
}

template <typename PredFn>
void FilterIndices(size_t n, bool first_pred, std::vector<uint32_t>* sel,
                   PredFn&& pred) {
  // The write cursor never passes the current input. Compact in place,
  // preserving row order, without a data-dependent branch per predicate.
  if (first_pred) sel->resize(n);
  const size_t size = sel->size();
  uint32_t* rows = sel->data();
  size_t write = 0;
  for (size_t i = 0; i < size; ++i) {
    const uint32_t row = first_pred ? static_cast<uint32_t>(i) : rows[i];
    const bool keep = pred(row);
    rows[write] = row;
    write += keep;
  }
  sel->resize(write);
}

template <typename T>
bool TrySimdFilterFirstNonNull(size_t n, const T* __restrict data,
                               BinaryOperation op, T rhs,
                               std::vector<uint32_t>* sel) {
  (void)n;
  (void)data;
  (void)op;
  (void)rhs;
  (void)sel;
#if defined(__AVX2__)
  if constexpr (std::is_same_v<T, int64_t>) {
    sel->resize(n);
    uint32_t* __restrict out = sel->data();
    size_t out_n = 0;
    const __m256i vrhs = _mm256_set1_epi64x(rhs);
    size_t i = 0;
    auto emit_mask = [&](uint32_t m, size_t base) {
      if (m == 0U) {
        return;
      }
      if (m == 0xFU) {
        const auto b = static_cast<uint32_t>(base);
        out[out_n++] = b;
        out[out_n++] = b + 1U;
        out[out_n++] = b + 2U;
        out[out_n++] = b + 3U;
        return;
      }
      while (m != 0U) {
        out[out_n++] = static_cast<uint32_t>(base + std::countr_zero(m));
        m &= (m - 1U);
      }
    };
    auto loop = [&](auto cmp_fn, auto scalar_fn) {
      for (; i + 4 <= n; i += 4) {
        const __m256i v =
            _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + i));
        const __m256i c = cmp_fn(v, vrhs);
        const auto m =
            static_cast<uint32_t>(_mm256_movemask_pd(_mm256_castsi256_pd(c)));
        emit_mask(m, i);
      }
      for (; i < n; ++i) {
        if (scalar_fn(data[i])) {
          out[out_n++] = static_cast<uint32_t>(i);
        }
      }
      sel->resize(out_n);
    };
    switch (op) {
      case BO::kEquals:
        loop([](__m256i a, __m256i b) { return _mm256_cmpeq_epi64(a, b); },
             [rhs](int64_t x) noexcept { return x == rhs; });
        return true;
      case BO::kNotEquals:
        loop(
            [](__m256i a, __m256i b) {
              return _mm256_xor_si256(_mm256_cmpeq_epi64(a, b),
                                      _mm256_set1_epi64x(-1));
            },
            [rhs](int64_t x) noexcept { return x != rhs; });
        return true;
      case BO::kGreaterThan:
        loop([](__m256i a, __m256i b) { return _mm256_cmpgt_epi64(a, b); },
             [rhs](int64_t x) noexcept { return x > rhs; });
        return true;
      case BO::kLessThan:
        loop([](__m256i a, __m256i b) { return _mm256_cmpgt_epi64(b, a); },
             [rhs](int64_t x) noexcept { return x < rhs; });
        return true;
      case BO::kGreaterThanEquals:
        loop(
            [](__m256i a, __m256i b) {
              return _mm256_xor_si256(_mm256_cmpgt_epi64(b, a),
                                      _mm256_set1_epi64x(-1));
            },
            [rhs](int64_t x) noexcept { return x >= rhs; });
        return true;
      case BO::kLessThanEquals:
        loop(
            [](__m256i a, __m256i b) {
              return _mm256_xor_si256(_mm256_cmpgt_epi64(a, b),
                                      _mm256_set1_epi64x(-1));
            },
            [rhs](int64_t x) noexcept { return x <= rhs; });
        return true;
      default:
        return false;
    }
  } else if constexpr (std::is_same_v<T, double>) {
    sel->resize(n);
    uint32_t* __restrict out = sel->data();
    size_t out_n = 0;
    const __m256d vrhs = _mm256_set1_pd(rhs);
    size_t i = 0;
    auto loop = [&]<int Imm>(auto scalar_fn) {
      for (; i + 4 <= n; i += 4) {
        const __m256d v = _mm256_loadu_pd(data + i);
        const __m256d c = _mm256_cmp_pd(v, vrhs, Imm);
        auto m = static_cast<uint32_t>(_mm256_movemask_pd(c));
        while (m != 0U) {
          out[out_n++] = static_cast<uint32_t>(i + std::countr_zero(m));
          m &= (m - 1U);
        }
      }
      for (; i < n; ++i) {
        if (scalar_fn(data[i])) {
          out[out_n++] = static_cast<uint32_t>(i);
        }
      }
      sel->resize(out_n);
    };
    switch (op) {
      case BO::kEquals:
        loop.template operator()<_CMP_EQ_OQ>(
            [rhs](double x) noexcept { return x == rhs; });
        return true;
      case BO::kNotEquals:
        loop.template operator()<_CMP_NEQ_UQ>(
            [rhs](double x) noexcept { return x != rhs; });
        return true;
      case BO::kLessThan:
        loop.template operator()<_CMP_LT_OQ>(
            [rhs](double x) noexcept { return x < rhs; });
        return true;
      case BO::kLessThanEquals:
        loop.template operator()<_CMP_LE_OQ>(
            [rhs](double x) noexcept { return x <= rhs; });
        return true;
      case BO::kGreaterThan:
        loop.template operator()<_CMP_GT_OQ>(
            [rhs](double x) noexcept { return x > rhs; });
        return true;
      case BO::kGreaterThanEquals:
        loop.template operator()<_CMP_GE_OQ>(
            [rhs](double x) noexcept { return x >= rhs; });
        return true;
      default:
        return false;
    }
  } else if constexpr (std::is_same_v<T, uint8_t>) {
    sel->resize(n);
    uint32_t* __restrict out = sel->data();
    size_t out_n = 0;
    const __m256i bias = _mm256_set1_epi8(static_cast<char>(0x80));
    const __m256i vrhs =
        _mm256_xor_si256(_mm256_set1_epi8(static_cast<char>(rhs)), bias);
    const __m256i all1 = _mm256_set1_epi8(-1);
    size_t i = 0;
    auto loop = [&](auto cmp_fn, auto scalar_fn) {
      for (; i + 32 <= n; i += 32) {
        const __m256i v = _mm256_xor_si256(
            _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + i)),
            bias);
        auto m = static_cast<uint32_t>(_mm256_movemask_epi8(cmp_fn(v, vrhs)));
        while (m != 0U) {
          out[out_n++] = static_cast<uint32_t>(i + std::countr_zero(m));
          m &= (m - 1U);
        }
      }
      for (; i < n; ++i) {
        if (scalar_fn(data[i])) {
          out[out_n++] = static_cast<uint32_t>(i);
        }
      }
      sel->resize(out_n);
    };
    switch (op) {
      case BO::kEquals:
        loop([](__m256i a, __m256i b) { return _mm256_cmpeq_epi8(a, b); },
             [rhs](uint8_t x) noexcept { return x == rhs; });
        return true;
      case BO::kNotEquals:
        loop(
            [all1](__m256i a, __m256i b) {
              return _mm256_xor_si256(_mm256_cmpeq_epi8(a, b), all1);
            },
            [rhs](uint8_t x) noexcept { return x != rhs; });
        return true;
      case BO::kGreaterThan:
        loop([](__m256i a, __m256i b) { return _mm256_cmpgt_epi8(a, b); },
             [rhs](uint8_t x) noexcept { return x > rhs; });
        return true;
      case BO::kLessThan:
        loop([](__m256i a, __m256i b) { return _mm256_cmpgt_epi8(b, a); },
             [rhs](uint8_t x) noexcept { return x < rhs; });
        return true;
      case BO::kGreaterThanEquals:
        loop(
            [all1](__m256i a, __m256i b) {
              return _mm256_xor_si256(_mm256_cmpgt_epi8(b, a), all1);
            },
            [rhs](uint8_t x) noexcept { return x >= rhs; });
        return true;
      case BO::kLessThanEquals:
        loop(
            [all1](__m256i a, __m256i b) {
              return _mm256_xor_si256(_mm256_cmpgt_epi8(a, b), all1);
            },
            [rhs](uint8_t x) noexcept { return x <= rhs; });
        return true;
      default:
        return false;
    }
  } else if constexpr (std::is_same_v<T, uint16_t>) {
    sel->resize(n);
    uint32_t* __restrict out = sel->data();
    size_t out_n = 0;
    const __m256i bias = _mm256_set1_epi16(static_cast<short>(0x8000));
    const __m256i vrhs =
        _mm256_xor_si256(_mm256_set1_epi16(static_cast<short>(rhs)), bias);
    const __m256i all1 = _mm256_set1_epi16(-1);
    size_t i = 0;
    auto loop = [&](auto cmp_fn, auto scalar_fn) {
      for (; i + 16 <= n; i += 16) {
        const __m256i v = _mm256_xor_si256(
            _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + i)),
            bias);
        auto m = static_cast<uint32_t>(_mm256_movemask_epi8(cmp_fn(v, vrhs))) &
                 0x55555555U;
        while (m != 0U) {
          out[out_n++] = static_cast<uint32_t>(i + (std::countr_zero(m) >> 1));
          m &= (m - 1U);
        }
      }
      for (; i < n; ++i) {
        if (scalar_fn(data[i])) {
          out[out_n++] = static_cast<uint32_t>(i);
        }
      }
      sel->resize(out_n);
    };
    switch (op) {
      case BO::kEquals:
        loop([](__m256i a, __m256i b) { return _mm256_cmpeq_epi16(a, b); },
             [rhs](uint16_t x) noexcept { return x == rhs; });
        return true;
      case BO::kNotEquals:
        loop(
            [all1](__m256i a, __m256i b) {
              return _mm256_xor_si256(_mm256_cmpeq_epi16(a, b), all1);
            },
            [rhs](uint16_t x) noexcept { return x != rhs; });
        return true;
      case BO::kGreaterThan:
        loop([](__m256i a, __m256i b) { return _mm256_cmpgt_epi16(a, b); },
             [rhs](uint16_t x) noexcept { return x > rhs; });
        return true;
      case BO::kLessThan:
        loop([](__m256i a, __m256i b) { return _mm256_cmpgt_epi16(b, a); },
             [rhs](uint16_t x) noexcept { return x < rhs; });
        return true;
      case BO::kGreaterThanEquals:
        loop(
            [all1](__m256i a, __m256i b) {
              return _mm256_xor_si256(_mm256_cmpgt_epi16(b, a), all1);
            },
            [rhs](uint16_t x) noexcept { return x >= rhs; });
        return true;
      case BO::kLessThanEquals:
        loop(
            [all1](__m256i a, __m256i b) {
              return _mm256_xor_si256(_mm256_cmpgt_epi16(a, b), all1);
            },
            [rhs](uint16_t x) noexcept { return x <= rhs; });
        return true;
      default:
        return false;
    }
  }
#elif defined(__ARM_NEON)
  if constexpr (std::is_same_v<T, int64_t>) {
    sel->clear();
    sel->reserve(n);
    const int64x2_t vrhs = vdupq_n_s64(rhs);
    size_t i = 0;
    auto loop = [&](auto cmp_fn, auto scalar_fn) {
      for (; i + 2 <= n; i += 2) {
        const uint64x2_t c = cmp_fn(vld1q_s64(data + i), vrhs);
        if (vgetq_lane_u64(c, 0) != 0ULL) {
          sel->push_back(static_cast<uint32_t>(i));
        }
        if (vgetq_lane_u64(c, 1) != 0ULL) {
          sel->push_back(static_cast<uint32_t>(i + 1));
        }
      }
      for (; i < n; ++i) {
        if (scalar_fn(data[i])) {
          sel->push_back(static_cast<uint32_t>(i));
        }
      }
    };
    switch (op) {
      case BO::kEquals:
        loop([](int64x2_t a, int64x2_t b) { return vceqq_s64(a, b); },
             [rhs](int64_t x) noexcept { return x == rhs; });
        return true;
      case BO::kNotEquals:
        loop(
            [](int64x2_t a, int64x2_t b) {
              return vreinterpretq_u64_u32(
                  vmvnq_u32(vreinterpretq_u32_u64(vceqq_s64(a, b))));
            },
            [rhs](int64_t x) noexcept { return x != rhs; });
        return true;
      case BO::kGreaterThan:
        loop([](int64x2_t a, int64x2_t b) { return vcgtq_s64(a, b); },
             [rhs](int64_t x) noexcept { return x > rhs; });
        return true;
      case BO::kLessThan:
        loop([](int64x2_t a, int64x2_t b) { return vcltq_s64(a, b); },
             [rhs](int64_t x) noexcept { return x < rhs; });
        return true;
      case BO::kGreaterThanEquals:
        loop([](int64x2_t a, int64x2_t b) { return vcgeq_s64(a, b); },
             [rhs](int64_t x) noexcept { return x >= rhs; });
        return true;
      case BO::kLessThanEquals:
        loop([](int64x2_t a, int64x2_t b) { return vcleq_s64(a, b); },
             [rhs](int64_t x) noexcept { return x <= rhs; });
        return true;
      default:
        return false;
    }
  } else if constexpr (std::is_same_v<T, double>) {
    sel->clear();
    sel->reserve(n);
    const float64x2_t vrhs = vdupq_n_f64(rhs);
    size_t i = 0;
    auto loop = [&](auto cmp_fn, auto scalar_fn) {
      for (; i + 2 <= n; i += 2) {
        const uint64x2_t c = cmp_fn(vld1q_f64(data + i), vrhs);
        if (vgetq_lane_u64(c, 0) != 0ULL) {
          sel->push_back(static_cast<uint32_t>(i));
        }
        if (vgetq_lane_u64(c, 1) != 0ULL) {
          sel->push_back(static_cast<uint32_t>(i + 1));
        }
      }
      for (; i < n; ++i) {
        if (scalar_fn(data[i])) {
          sel->push_back(static_cast<uint32_t>(i));
        }
      }
    };
    switch (op) {
      case BO::kEquals:
        loop([](float64x2_t a, float64x2_t b) { return vceqq_f64(a, b); },
             [rhs](double x) noexcept { return x == rhs; });
        return true;
      case BO::kNotEquals:
        loop(
            [](float64x2_t a, float64x2_t b) {
              return vreinterpretq_u64_u32(
                  vmvnq_u32(vreinterpretq_u32_u64(vceqq_f64(a, b))));
            },
            [rhs](double x) noexcept { return x != rhs; });
        return true;
      case BO::kGreaterThan:
        loop([](float64x2_t a, float64x2_t b) { return vcgtq_f64(a, b); },
             [rhs](double x) noexcept { return x > rhs; });
        return true;
      case BO::kLessThan:
        loop([](float64x2_t a, float64x2_t b) { return vcltq_f64(a, b); },
             [rhs](double x) noexcept { return x < rhs; });
        return true;
      case BO::kGreaterThanEquals:
        loop([](float64x2_t a, float64x2_t b) { return vcgeq_f64(a, b); },
             [rhs](double x) noexcept { return x >= rhs; });
        return true;
      case BO::kLessThanEquals:
        loop([](float64x2_t a, float64x2_t b) { return vcleq_f64(a, b); },
             [rhs](double x) noexcept { return x <= rhs; });
        return true;
      default:
        return false;
    }
  } else if constexpr (std::is_same_v<T, uint8_t>) {
    sel->clear();
    sel->reserve(n);
    const uint8x16_t vrhs = vdupq_n_u8(rhs);
    size_t i = 0;
    auto loop = [&](auto cmp_fn, auto scalar_fn) {
      alignas(16) uint8_t mask_bytes[16];
      for (; i + 16 <= n; i += 16) {
        const uint8x16_t c = cmp_fn(vld1q_u8(data + i), vrhs);
        vst1q_u8(mask_bytes, c);
        for (size_t k = 0; k < 16; ++k) {
          if (mask_bytes[k] != 0U) {
            sel->push_back(static_cast<uint32_t>(i + k));
          }
        }
      }
      for (; i < n; ++i) {
        if (scalar_fn(data[i])) {
          sel->push_back(static_cast<uint32_t>(i));
        }
      }
    };
    switch (op) {
      case BO::kEquals:
        loop([](uint8x16_t a, uint8x16_t b) { return vceqq_u8(a, b); },
             [rhs](uint8_t x) noexcept { return x == rhs; });
        return true;
      case BO::kNotEquals:
        loop(
            [](uint8x16_t a, uint8x16_t b) { return vmvnq_u8(vceqq_u8(a, b)); },
            [rhs](uint8_t x) noexcept { return x != rhs; });
        return true;
      case BO::kGreaterThan:
        loop([](uint8x16_t a, uint8x16_t b) { return vcgtq_u8(a, b); },
             [rhs](uint8_t x) noexcept { return x > rhs; });
        return true;
      case BO::kLessThan:
        loop([](uint8x16_t a, uint8x16_t b) { return vcltq_u8(a, b); },
             [rhs](uint8_t x) noexcept { return x < rhs; });
        return true;
      case BO::kGreaterThanEquals:
        loop([](uint8x16_t a, uint8x16_t b) { return vcgeq_u8(a, b); },
             [rhs](uint8_t x) noexcept { return x >= rhs; });
        return true;
      case BO::kLessThanEquals:
        loop([](uint8x16_t a, uint8x16_t b) { return vcleq_u8(a, b); },
             [rhs](uint8_t x) noexcept { return x <= rhs; });
        return true;
      default:
        return false;
    }
  } else if constexpr (std::is_same_v<T, uint16_t>) {
    sel->clear();
    sel->reserve(n);
    const uint16x8_t vrhs = vdupq_n_u16(rhs);
    size_t i = 0;
    auto loop = [&](auto cmp_fn, auto scalar_fn) {
      alignas(16) uint16_t mask_lanes[8];
      for (; i + 8 <= n; i += 8) {
        const uint16x8_t c = cmp_fn(vld1q_u16(data + i), vrhs);
        vst1q_u16(mask_lanes, c);
        for (size_t k = 0; k < 8; ++k) {
          if (mask_lanes[k] != 0U) {
            sel->push_back(static_cast<uint32_t>(i + k));
          }
        }
      }
      for (; i < n; ++i) {
        if (scalar_fn(data[i])) {
          sel->push_back(static_cast<uint32_t>(i));
        }
      }
    };
    switch (op) {
      case BO::kEquals:
        loop([](uint16x8_t a, uint16x8_t b) { return vceqq_u16(a, b); },
             [rhs](uint16_t x) noexcept { return x == rhs; });
        return true;
      case BO::kNotEquals:
        loop([](uint16x8_t a,
                uint16x8_t b) { return vmvnq_u16(vceqq_u16(a, b)); },
             [rhs](uint16_t x) noexcept { return x != rhs; });
        return true;
      case BO::kGreaterThan:
        loop([](uint16x8_t a, uint16x8_t b) { return vcgtq_u16(a, b); },
             [rhs](uint16_t x) noexcept { return x > rhs; });
        return true;
      case BO::kLessThan:
        loop([](uint16x8_t a, uint16x8_t b) { return vcltq_u16(a, b); },
             [rhs](uint16_t x) noexcept { return x < rhs; });
        return true;
      case BO::kGreaterThanEquals:
        loop([](uint16x8_t a, uint16x8_t b) { return vcgeq_u16(a, b); },
             [rhs](uint16_t x) noexcept { return x >= rhs; });
        return true;
      case BO::kLessThanEquals:
        loop([](uint16x8_t a, uint16x8_t b) { return vcleq_u16(a, b); },
             [rhs](uint16_t x) noexcept { return x <= rhs; });
        return true;
      default:
        return false;
    }
  }
#endif
  return false;
}

template <typename T, typename IsNullFn>
bool DispatchSimpleCmp(size_t n, bool has_nulls, IsNullFn&& is_null,
                       const T* data, BinaryOperation op, T rhs,
                       bool first_pred, std::vector<uint32_t>* sel) {
  if (first_pred && !has_nulls &&
      TrySimdFilterFirstNonNull<T>(n, data, op, rhs, sel)) {
    return true;
  }
  auto run = [&](auto cmp) {
    if (!has_nulls) {
      FilterIndices(n, first_pred, sel,
                    [&](size_t i) noexcept { return cmp(data[i]); });
    } else {
      FilterIndices(n, first_pred, sel, [&](size_t i) noexcept {
        return !is_null(i) && cmp(data[i]);
      });
    }
  };
  switch (op) {
    case BinaryOperation::kEquals:
      run([rhs](T v) noexcept { return v == rhs; });
      break;
    case BinaryOperation::kNotEquals:
      run([rhs](T v) noexcept { return v != rhs; });
      break;
    case BinaryOperation::kLessThan:
      run([rhs](T v) noexcept { return v < rhs; });
      break;
    case BinaryOperation::kLessThanEquals:
      run([rhs](T v) noexcept { return v <= rhs; });
      break;
    case BinaryOperation::kGreaterThan:
      run([rhs](T v) noexcept { return v > rhs; });
      break;
    case BinaryOperation::kGreaterThanEquals:
      run([rhs](T v) noexcept { return v >= rhs; });
      break;
    default:
      return false;
  }
  return true;
}

struct FastSimpleLike {
  bool exact{false};
  bool has_prefix{false};
  bool has_suffix{false};
  std::string_view prefix;
  std::string_view suffix;
  std::array<std::string_view, 8> middle{};
  size_t middle_count{0};

  static std::optional<FastSimpleLike> Compile(std::string_view pat) noexcept {
    if (pat.find('_') != std::string_view::npos ||
        pat.find('\\') != std::string_view::npos) {
      return std::nullopt;
    }
    FastSimpleLike out;
    const size_t first_pct = pat.find('%');
    if (first_pct == std::string_view::npos) {
      out.exact = true;
      out.prefix = pat;
      return out;
    }
    size_t pos = 0;
    if (first_pct > 0) {
      out.has_prefix = true;
      out.prefix = pat.substr(0, first_pct);
      pos = first_pct;
    }
    size_t end = pat.size();
    const size_t last_pct = pat.rfind('%');
    if (last_pct + 1 < end) {
      out.has_suffix = true;
      out.suffix = pat.substr(last_pct + 1);
      end = last_pct;
    }
    while (pos < end) {
      while (pos < end && pat[pos] == '%') {
        ++pos;
      }
      if (pos >= end) {
        break;
      }
      const size_t next_pct = pat.find('%', pos);
      const size_t seg_end =
          (next_pct == std::string_view::npos || next_pct > end) ? end
                                                                 : next_pct;
      if (out.middle_count >= out.middle.size()) {
        return std::nullopt;
      }
      out.middle[out.middle_count++] = pat.substr(pos, seg_end - pos);
      pos = seg_end;
    }
    return out;
  }

  [[nodiscard]] bool Matches(std::string_view s) const noexcept {
    if (exact) {
      return s == prefix;
    }
    if (has_prefix) {
      if (!s.starts_with(prefix)) {
        return false;
      }
      s.remove_prefix(prefix.size());
    }
    if (has_suffix) {
      if (!s.ends_with(suffix)) {
        return false;
      }
      s.remove_suffix(suffix.size());
    }
    for (size_t i = 0; i < middle_count; ++i) {
      const std::string_view seg = middle[i];
      const size_t found = s.find(seg);
      if (found == std::string_view::npos) {
        return false;
      }
      s.remove_prefix(found + seg.size());
    }
    return true;
  }
};

bool HasOnlySimpleDisjunctiveBranches(
    const relational_detail::CompiledScanFilter& f) noexcept {
  return std::ranges::all_of(f.disjunctive_branches, [](const auto& br) {
    return br.residual.empty() &&
           (!br.simple.empty() || !br.prebuilt_membership.empty() ||
            !br.not_null_columns.empty());
  });
}

bool HasOnlySimplePredicates(
    const relational_detail::CompiledScanFilter& f) noexcept {
  return f.residual.empty() && !f.compile_decided_reject &&
         HasOnlySimpleDisjunctiveBranches(f) &&
         (!f.simple.empty() || !f.prebuilt_membership.empty() ||
          !f.not_null_columns.empty() || !f.disjunctive_branches.empty());
}

bool HasNonThrowingResiduals(const relational_detail::CompiledScanFilter* f,
                             const Schema& schema) {
  if (f == nullptr) {
    return true;
  }
  const auto safe = [&](const Expression& e) {
    return relational_detail::IsNonThrowingScanFilter(e, schema);
  };
  if (!std::ranges::all_of(f->residual, safe)) {
    return false;
  }
  return std::ranges::all_of(f->disjunctive_branches, [&](const auto& br) {
    return std::ranges::all_of(br.residual, safe);
  });
}

// Evaluates a disjunction of error-free, residual-free conjunctive branches
// over the current candidate set (`first` => [0, n), else strictly ascending
// `*out_sel`). Under SQL 3VL WHERE semantics, a row passes iff at least one
// branch evaluates to TRUE (both FALSE and NULL reject). Already-matched rows
// are skipped on later branches; on `false` return, `first` and `*out_sel` are
// left unmodified.
template <typename Branches, typename EvalBranch>
bool ApplyDisjunctiveBranches(size_t n, const Branches& branches, bool& first,
                              std::vector<uint32_t>* out_sel,
                              EvalBranch&& eval_branch) {
  if (branches.empty()) {
    return true;
  }
  const size_t cand_count = first ? n : out_sel->size();
  if (cand_count == 0) {
    first = false;
    out_sel->clear();
    return true;
  }
  std::array<uint8_t, kDefaultVectorSize> stack_matched{};
  std::vector<uint8_t> heap_matched;
  uint8_t* matched = stack_matched.data();
  if (n > kDefaultVectorSize) {
    heap_matched.assign(n, 0U);
    matched = heap_matched.data();
  }
  std::vector<uint32_t> branch_sel;
  branch_sel.reserve(cand_count);
  size_t matched_count = 0;
  for (const auto& br : branches) {
    bool br_first = false;
    branch_sel.clear();
    if (matched_count == 0) {
      if (first) {
        br_first = true;
      } else {
        branch_sel.assign(out_sel->begin(), out_sel->end());
      }
    } else if (first) {
      for (uint32_t r = 0; r < static_cast<uint32_t>(n); ++r) {
        if (matched[r] == 0U) {
          branch_sel.push_back(r);
        }
      }
    } else {
      for (const uint32_t r : *out_sel) {
        if (matched[r] == 0U) {
          branch_sel.push_back(r);
        }
      }
    }
    if (!eval_branch(br, br_first, &branch_sel)) {
      return false;
    }
    if (br_first) {
      return true;
    }
    for (const uint32_t r : branch_sel) {
      matched[r] = 1U;
    }
    matched_count += branch_sel.size();
    if (matched_count == cand_count) {
      return true;
    }
  }
  if (matched_count == 0) {
    out_sel->clear();
  } else if (first) {
    out_sel->clear();
    out_sel->reserve(matched_count);
    for (uint32_t r = 0; r < static_cast<uint32_t>(n); ++r) {
      if (matched[r] != 0U) {
        out_sel->push_back(r);
      }
    }
  } else {
    size_t out_n = 0;
    for (const uint32_t r : *out_sel) {
      if (matched[r] != 0U) {
        (*out_sel)[out_n++] = r;
      }
    }
    out_sel->resize(out_n);
  }
  first = false;
  return true;
}

bool IsSupportedIntMembership(
    const relational_detail::PrebuiltMembershipPredicate& m, ValueType col_type,
    bool col_unsigned) noexcept {
  if (m.packed_pair_col2.has_value() || m.distinct_witness_minmax != nullptr ||
      m.string_values != nullptr) {
    return false;
  }
  if (m.runtime_filter == nullptr && m.values == nullptr) {
    return false;
  }
  if (m.domain_type != col_type) {
    return false;
  }
  return (col_type == ValueType::kInt64 && !col_unsigned) ||
         col_type == ValueType::kDate || col_type == ValueType::kTime;
}

template <typename IsNullFn>
void ApplyIntMembershipFilter(
    size_t n, bool has_nulls, IsNullFn is_null, const int64_t* data,
    const relational_detail::PrebuiltMembershipPredicate& m, bool first,
    std::vector<uint32_t>* out_sel) {
  if (m.runtime_filter != nullptr) {
    const RuntimeFilterGroup& rf = *m.runtime_filter;
    FilterIndices(n, first, out_sel, [&](size_t r) noexcept {
      return (!has_nulls || !is_null(r)) && !rf.Reject(data[r]);
    });
    return;
  }
  const relational_detail::FlatIntSet& values = *m.values;
  if (values.Empty() && !m.contains_null) {
    if (!m.negated) {
      out_sel->clear();
    } else if (first) {
      out_sel->resize(n);
      for (size_t i = 0; i < n; ++i) {
        (*out_sel)[i] = static_cast<uint32_t>(i);
      }
    }
    return;
  }
  if (m.negated && m.contains_null) {
    if (!m.existence || !has_nulls) {
      out_sel->clear();
    } else {
      FilterIndices(n, first, out_sel,
                    [&](size_t r) noexcept { return is_null(r); });
    }
    return;
  }
  if (!m.negated) {
    FilterIndices(n, first, out_sel, [&](size_t r) noexcept {
      return (!has_nulls || !is_null(r)) && values.Contains(data[r]);
    });
    return;
  }
  const bool null_matches = m.existence;
  FilterIndices(n, first, out_sel, [&](size_t r) noexcept {
    if (has_nulls && is_null(r)) {
      return null_matches;
    }
    return !values.Contains(data[r]);
  });
}

bool IsSimpleCmpOp(BinaryOperation op) noexcept {
  return op == BinaryOperation::kEquals || op == BinaryOperation::kNotEquals ||
         op == BinaryOperation::kLessThan ||
         op == BinaryOperation::kLessThanEquals ||
         op == BinaryOperation::kGreaterThan ||
         op == BinaryOperation::kGreaterThanEquals;
}

bool IsSupportedIntScalar(ValueType col_type, bool col_unsigned,
                          const Value& c) noexcept {
  return (col_type == ValueType::kInt64 && !col_unsigned &&
          c.type == ValueType::kInt64 && !c.IsUnsigned()) ||
         (col_type == ValueType::kDate && c.type == ValueType::kDate) ||
         (col_type == ValueType::kTime && c.type == ValueType::kTime);
}

bool IsFlatInt64TileCol(const TileColumnView& col, size_t n) noexcept {
  return col.encoding == TileEncoding::kFlat &&
         col.phys_type.kind == PhysTypeKind::kI64 &&
         (n == 0 || col.data != nullptr);
}

bool IsFlatDoubleTileCol(const TileColumnView& col, size_t n) noexcept {
  return col.encoding == TileEncoding::kFlat &&
         col.phys_type.kind == PhysTypeKind::kF64 &&
         (n == 0 || col.data != nullptr);
}

bool IsDict8SliceTileCol(const TileColumnView& col, size_t n) noexcept {
  return col.encoding == TileEncoding::kDict &&
         col.phys_type.kind == PhysTypeKind::kSlice16 &&
         col.meta.dict.code_bytes == 1 && col.meta.dict.dict_size <= 256 &&
         (col.meta.dict.dict_size == 0 || col.meta.dict.values != nullptr) &&
         (n == 0 || col.data != nullptr);
}

bool IsPlainVarcharTileCol(const TileColumnView& col, size_t n) noexcept {
  if (col.logical_type != ValueType::kVarChar || col.is_json ||
      col.collation != Collation::kNone || col.has_mixed_collation ||
      col.phys_type.kind != PhysTypeKind::kSlice16) {
    return false;
  }
  return (col.encoding == TileEncoding::kFlat &&
          (n == 0 || col.data != nullptr)) ||
         IsDict8SliceTileCol(col, n);
}

bool IsDict8CiAsciiSliceTileCol(const TileColumnView& col, size_t n) noexcept {
  return col.logical_type == ValueType::kVarChar && !col.is_json &&
         col.collation == Collation::kCaseInsensitive &&
         !col.has_mixed_collation && IsDict8SliceTileCol(col, n) &&
         col.meta.dict.ascii_only;
}

using DictCodeOkEntry = ParallelTableScanSource::DictCodeOkEntry;

template <typename FillFn>
const std::array<uint8_t, 256>& GetOrBuildDictCodeOk(
    const TileColumnView& col, uint32_t clause_idx, uint32_t pred_idx,
    uint8_t kind, std::vector<DictCodeOkEntry>* cache,
    std::array<uint8_t, 256>* local_buf, FillFn&& fill) noexcept {
  if (cache != nullptr && col.meta.dict.dict_id != 0 &&
      col.meta.dict.gen != 0) {
    for (const auto& e : *cache) {
      if (e.dict_id == col.meta.dict.dict_id && e.gen == col.meta.dict.gen &&
          e.clause_idx == clause_idx && e.pred_idx == pred_idx &&
          e.kind == kind) {
        return e.code_ok;
      }
    }
  }
  local_buf->fill(0U);
  fill(local_buf);
  if (cache != nullptr && col.meta.dict.dict_id != 0 &&
      col.meta.dict.gen != 0) {
    constexpr size_t kMaxCachedEntries = 8U;
    try {
      if (cache->size() < kMaxCachedEntries) {
        cache->push_back(DictCodeOkEntry{
            .dict_id = col.meta.dict.dict_id,
            .gen = col.meta.dict.gen,
            .clause_idx = clause_idx,
            .pred_idx = pred_idx,
            .kind = kind,
            .code_ok = *local_buf,
        });
        return cache->back().code_ok;
      }
    } catch (const std::bad_alloc&) {
    }
  }
  return *local_buf;
}

// Centralized wrappers for the per-kernel lazy
// `JitEncodedCodecStage::Acquire(Kernel)` providing
// `ScopedThreadJitCompileSink` accounting; a returned handle means exactly
// that kernel is compiled.
[[nodiscard]] std::optional<JitEncodedCodecStage> AcquireEncodedDictFilterCodec(
    uint8_t code_bytes, PipelineContext* ctx) noexcept {
  if (!StageEvalEnabled() || !JitInt64Kernels::Available() ||
      platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT")) {
    return std::nullopt;
  }
  std::optional<jit_detail::ScopedThreadJitCompileSink> compile_scope;
  if (ctx != nullptr &&
      !jit_detail::ScopedThreadJitCompileSink::HasActiveSink()) {
    compile_scope.emplace(&ctx->jit_compile_ns, &ctx->jit_compiles);
  }
  return JitEncodedCodecStage::Acquire(
      JitEncodedCodecStage::DictFilterKernel(code_bytes));
}

[[nodiscard]] std::optional<JitEncodedCodecStage>
AcquireEncodedRowRefGatherCodec(PipelineContext* ctx) noexcept {
  if (!StageEvalEnabled() || !JitInt64Kernels::Available() ||
      platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT")) {
    return std::nullopt;
  }
  std::optional<jit_detail::ScopedThreadJitCompileSink> compile_scope;
  if (ctx != nullptr &&
      !jit_detail::ScopedThreadJitCompileSink::HasActiveSink()) {
    compile_scope.emplace(&ctx->jit_compile_ns, &ctx->jit_compiles);
  }
  return JitEncodedCodecStage::Acquire(
      JitEncodedCodecStage::Kernel::kRowRefGather);
}

[[nodiscard]] std::optional<JitEncodedCodecStage>
AcquireEncodedForBpUnpackCodec(PipelineContext* ctx) noexcept {
  if (!StageEvalEnabled() || !JitInt64Kernels::Available() ||
      platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT")) {
    return std::nullopt;
  }
  std::optional<jit_detail::ScopedThreadJitCompileSink> compile_scope;
  if (ctx != nullptr &&
      !jit_detail::ScopedThreadJitCompileSink::HasActiveSink()) {
    compile_scope.emplace(&ctx->jit_compile_ns, &ctx->jit_compiles);
  }
  return JitEncodedCodecStage::Acquire(
      JitEncodedCodecStage::Kernel::kForBpUnpackFl);
}

void ApplyDictCodeOkFilterU8(const uint8_t* codes, const uint64_t* null_bm,
                             const uint8_t* null_bytes, uint32_t dict_size,
                             const std::array<uint8_t, 256>& code_ok, size_t n,
                             bool has_nulls, bool cur_first,
                             std::vector<uint32_t>* cur_sel,
                             PipelineContext* ctx) {
  const size_t active_n = cur_first ? n : cur_sel->size();
  if (active_n >= 64U && n <= kDefaultVectorSize && codes != nullptr &&
      dict_size > 0U && dict_size <= 256U &&
      JitDefaultThresholdRows() != SIZE_MAX) {
    if (const auto codec = AcquireEncodedDictFilterCodec(1U, ctx)) {
      std::array<uint64_t, (kDefaultVectorSize + 63U) / 64U> stack_bm{};
      const uint64_t* bm = null_bm;
      if (has_nulls && bm == nullptr && null_bytes != nullptr) {
        uint64_t any_null = 0ULL;
        const size_t words = (n + 63U) / 64U;
        for (size_t w = 0; w < words; ++w) {
          const size_t base = w * 64U;
          const size_t len = std::min<size_t>(64U, n - base);
          uint64_t word = 0ULL;
          for (size_t b = 0; b < len; ++b) {
            word |= static_cast<uint64_t>(null_bytes[base + b] != 0U) << b;
          }
          stack_bm[w] = word;
          any_null |= word;
        }
        if (any_null != 0ULL) {
          bm = stack_bm.data();
        }
      }
      // 32-byte (256-bit) table required for u8 narrow-lane SIMD LUT loads.
      std::array<uint8_t, 32> bs32{};
      for (uint32_t c = 0; c < dict_size; ++c) {
        if (code_ok[c] != 0U) {
          bs32[c >> 3U] |= static_cast<uint8_t>(1U << (c & 7U));
        }
      }
      try {
        if (cur_first) {
          cur_sel->resize(n);
          const size_t out_n =
              codec->FilterDictCodes(1U, codes, bm, nullptr, bs32.data(),
                                     dict_size, n, cur_sel->data());
          if (out_n <= n) {
            cur_sel->resize(out_n);
            if (ctx != nullptr) {
              ctx->lamb_dict_jit_batches.fetch_add(1,
                                                   std::memory_order_relaxed);
              ctx->lamb_encoded_jit_batches.fetch_add(
                  1, std::memory_order_relaxed);
            }
            return;
          }
          cur_sel->clear();
        } else if (active_n <= kDefaultVectorSize) {
          std::array<uint32_t, kDefaultVectorSize> tmp_idx{};
          const size_t out_n = codec->FilterDictCodes(
              1U, codes, bm, cur_sel->data(), bs32.data(), dict_size, active_n,
              tmp_idx.data());
          if (out_n <= active_n) {
            for (size_t k = 0; k < out_n; ++k) {
              (*cur_sel)[k] = (*cur_sel)[tmp_idx[k]];
            }
            cur_sel->resize(out_n);
            if (ctx != nullptr) {
              ctx->lamb_dict_jit_batches.fetch_add(1,
                                                   std::memory_order_relaxed);
              ctx->lamb_encoded_jit_batches.fetch_add(
                  1, std::memory_order_relaxed);
            }
            return;
          }
        }
      } catch (const std::bad_alloc&) {
        if (cur_first) {
          cur_sel->clear();
        }
      }
    } else if (cur_first && n >= 256U && StageEvalEnabled() &&
               JitInt64Kernels::Available() &&
               !platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT") &&
               (!has_nulls || null_bm != nullptr)) {
      // Fallback to legacy wrapper only when `JitEncodedCodecStage` is
      // unavailable (e.g. async warmup/budget); P1-1 delegates this wrapper to
      // `kDictFilterU8` so `integrator-2` may delete it alongside
      // jit.{hpp,cpp}.
      std::array<uint8_t, 32> bs32{};
      for (uint32_t c = 0; c < dict_size; ++c) {
        if (code_ok[c] != 0U) {
          bs32[c >> 3U] |= static_cast<uint8_t>(1U << (c & 7U));
        }
      }
      std::optional<jit_detail::ScopedThreadJitCompileSink> compile_scope;
      if (ctx != nullptr &&
          !jit_detail::ScopedThreadJitCompileSink::HasActiveSink()) {
        compile_scope.emplace(&ctx->jit_compile_ns, &ctx->jit_compiles);
      }
      try {
        cur_sel->resize(n);
        if (const std::optional<uint64_t> kept =
                JitInt64Kernels::FilterDictCodesU8(
                    codes, has_nulls ? null_bm : nullptr, bs32.data(), n,
                    cur_sel->data());
            kept.has_value() && *kept <= n) {
          cur_sel->resize(static_cast<size_t>(*kept));
          if (ctx != nullptr) {
            ctx->lamb_dict_jit_batches.fetch_add(1, std::memory_order_relaxed);
          }
          return;
        }
        cur_sel->clear();
      } catch (const std::bad_alloc&) {
        cur_sel->clear();
      }
    }
  }
  FilterIndices(n, cur_first, cur_sel, [&](size_t r) noexcept {
    if (has_nulls) {
      if (null_bm != nullptr) {
        if (((null_bm[r >> 6U] >> (r & 63U)) & 1ULL) != 0ULL) {
          return false;
        }
      } else if (null_bytes != nullptr && null_bytes[r] != 0U) {
        return false;
      }
    }
    return code_ok[codes[r]] != 0U;
  });
}

void ApplyDictCodeOkFilter(const TileColumnView& col,
                           const std::array<uint8_t, 256>& code_ok, size_t n,
                           bool lnulls, bool cur_first,
                           std::vector<uint32_t>* cur_sel,
                           PipelineContext* ctx = nullptr) {
  ApplyDictCodeOkFilterU8(col.As<uint8_t>(), col.null_bm, nullptr,
                          col.meta.dict.dict_size, code_ok, n, lnulls,
                          cur_first, cur_sel, ctx);
}

using AdaptiveClusterState = ParallelTableScanSource::AdaptiveClusterState;

[[nodiscard]] uint8_t AdaptiveSimplePredicateCost(
    const relational_detail::SimpleComparePredicate& p) noexcept {
  if (p.column_payload) return 16;
  if (p.op == BO::kLike || p.op == BO::kNotLike) return 8;
  if (p.plain_string_payload) return 4;
  if (p.double_payload) return 2;
  return 1;
}

void MaybeReorderAdaptiveClusters(AdaptiveClusterState::Entry* entries,
                                  size_t count, PipelineContext* ctx) noexcept {
  if (count < 2U) return;
  std::array<uint8_t, AdaptiveClusterState::kMaxSimple> before{};
  bool decay = false;
  for (size_t i = 0; i < count; ++i) {
    before[i] = entries[i].idx;
    if (entries[i].seen >= AdaptiveClusterState::kDecayThreshold) decay = true;
  }
  auto rank = [](const AdaptiveClusterState::Entry& e) noexcept -> double {
    if (e.seen == 0U) return static_cast<double>(e.cost) * 4.0;
    const double p_rej =
        std::max(static_cast<double>(e.rejected) / static_cast<double>(e.seen),
                 1.0 / 256.0);
    return static_cast<double>(e.cost) / p_rej;
  };
  std::stable_sort(entries, entries + count,
                   [&](const AdaptiveClusterState::Entry& a,
                       const AdaptiveClusterState::Entry& b) noexcept {
                     const double ra = rank(a);
                     const double rb = rank(b);
                     if (ra != rb) return ra < rb;
                     return a.idx < b.idx;
                   });
  bool changed = false;
  for (size_t i = 0; i < count; ++i) {
    if (entries[i].idx != before[i]) changed = true;
    if (decay) {
      entries[i].seen >>= 1U;
      entries[i].rejected >>= 1U;
    }
  }
  if (changed && ctx != nullptr) {
    ctx->s10_adaptive_reorders.fetch_add(1, std::memory_order_relaxed);
  }
}

struct RuntimeFilterOrderKey {
  uint8_t tier{4};
  uint32_t pass_rate_micros{0};
  uint8_t non_dense{1};
  uint8_t orig_idx{0};
  bool operator<(const RuntimeFilterOrderKey& o) const noexcept {
    if (tier != o.tier) return tier < o.tier;
    if (pass_rate_micros != o.pass_rate_micros) {
      return pass_rate_micros < o.pass_rate_micros;
    }
    if (non_dense != o.non_dense) return non_dense < o.non_dense;
    return orig_idx < o.orig_idx;
  }
};

// Strict weak ordering over immutable snapshot keys (safe under concurrent
// ObservedPassRate()/IsDynamicallyBypassed() updates from scan workers).
[[nodiscard]] RuntimeFilterOrderKey ComputeRuntimeFilterOrderKey(
    const RuntimeFilterGroup* grp, size_t orig_idx) noexcept {
  RuntimeFilterOrderKey key;
  key.orig_idx = static_cast<uint8_t>(orig_idx);
  if (grp == nullptr) {
    key.tier = 4;
    return key;
  }
  if (grp->RejectsAll()) {
    key.tier = 0;
    return key;
  }
  if (grp->IsDynamicallyBypassed()) {
    key.tier = 3;
    return key;
  }
  key.non_dense = grp->has_dense_bits() ? 0U : 1U;
  const double rate = grp->ObservedPassRate();
  if (rate >= 0.0) {
    key.tier = 1;
    const double clamped = std::clamp(rate, 0.0, 1.0);
    key.pass_rate_micros = static_cast<uint32_t>(std::llround(clamped * 1e6));
  } else {
    key.tier = 2;
  }
  return key;
}

template <size_t MaxN, typename FilterVec>
void ComputeRuntimeFilterOrder(const FilterVec& filters,
                               std::array<uint8_t, MaxN>* out_order) noexcept {
  const size_t n = std::min(filters.size(), MaxN);
  std::array<RuntimeFilterOrderKey, MaxN> keys{};
  for (size_t i = 0; i < n; ++i) {
    keys[i] = ComputeRuntimeFilterOrderKey(filters[i].group.get(), i);
    (*out_order)[i] = static_cast<uint8_t>(i);
  }
  for (size_t i = 1; i < n; ++i) {
    const uint8_t cur_idx = (*out_order)[i];
    const RuntimeFilterOrderKey cur_key = keys[cur_idx];
    size_t j = i;
    while (j > 0 && cur_key < keys[(*out_order)[j - 1]]) {
      (*out_order)[j] = (*out_order)[j - 1];
      --j;
    }
    (*out_order)[j] = cur_idx;
  }
}

template <size_t MaxN, typename FilterVec>
void SortRuntimeFiltersBySelectivity(FilterVec* filters) {
  const size_t n = filters->size();
  if (n < 2U || n > MaxN) {
    return;
  }
  std::array<uint8_t, MaxN> order{};
  ComputeRuntimeFilterOrder<MaxN>(*filters, &order);
  bool identity = true;
  for (size_t i = 0; i < n; ++i) {
    if (order[i] != i) {
      identity = false;
      break;
    }
  }
  if (identity) {
    return;
  }
  FilterVec reordered;
  reordered.reserve(n);
  for (size_t i = 0; i < n; ++i) {
    reordered.push_back(std::move((*filters)[order[i]]));
  }
  *filters = std::move(reordered);
}

template <size_t MaxN, typename FilterVec>
[[nodiscard]] std::span<const uint8_t> RefreshWorkerRfOrder(
    const FilterVec& filters, std::array<uint8_t, MaxN>* order,
    size_t* order_count, uint64_t* order_batches,
    PipelineContext* ctx) noexcept {
  const size_t n = filters.size();
  if (n < 2U || n > MaxN) {
    return {};
  }
  const bool init = (*order_count != n);
  const bool reeval =
      init ||
      ((++(*order_batches) % AdaptiveClusterState::kReevalStride) == 0U);
  if (reeval) {
    std::array<uint8_t, MaxN> before{};
    if (!init) {
      before = *order;
    }
    ComputeRuntimeFilterOrder<MaxN>(filters, order);
    *order_count = n;
    if (init) {
      *order_batches = 0;
    } else if (ctx != nullptr && !std::equal(before.begin(), before.begin() + n,
                                             order->begin())) {
      ctx->s10_adaptive_reorders.fetch_add(1, std::memory_order_relaxed);
    }
  }
  return std::span<const uint8_t>(order->data(), n);
}

template <typename RuntimeFilters>
void MaybeReorderAdaptiveRfEntries(const RuntimeFilters& runtime_filters,
                                   AdaptiveClusterState::Entry* entries,
                                   size_t count,
                                   PipelineContext* ctx) noexcept {
  if (count < 2U || count > AdaptiveClusterState::kMaxRf) {
    return;
  }
  std::array<uint8_t, AdaptiveClusterState::kMaxRf> before{};
  std::array<RuntimeFilterOrderKey, AdaptiveClusterState::kMaxRf> keys{};
  bool decay = false;
  for (size_t i = 0; i < count; ++i) {
    const uint8_t idx = entries[i].idx;
    before[i] = idx;
    if (entries[i].seen >= AdaptiveClusterState::kDecayThreshold) {
      decay = true;
    }
    const RuntimeFilterGroup* grp = idx < runtime_filters.size()
                                        ? runtime_filters[idx].group.get()
                                        : nullptr;
    RuntimeFilterOrderKey key = ComputeRuntimeFilterOrderKey(grp, idx);
    if (key.tier == 2U && entries[i].seen > 0U) {
      key.tier = 1U;
      const uint64_t kept = entries[i].seen > entries[i].rejected
                                ? (entries[i].seen - entries[i].rejected)
                                : 0U;
      const double local_pass =
          static_cast<double>(kept) / static_cast<double>(entries[i].seen);
      key.pass_rate_micros =
          static_cast<uint32_t>(std::llround(local_pass * 1e6));
    }
    keys[i] = key;
  }
  for (size_t i = 1; i < count; ++i) {
    const AdaptiveClusterState::Entry cur_e = entries[i];
    const RuntimeFilterOrderKey cur_k = keys[i];
    size_t j = i;
    while (j > 0 && cur_k < keys[j - 1]) {
      entries[j] = entries[j - 1];
      keys[j] = keys[j - 1];
      --j;
    }
    entries[j] = cur_e;
    keys[j] = cur_k;
  }
  bool changed = false;
  for (size_t i = 0; i < count; ++i) {
    if (entries[i].idx != before[i]) {
      changed = true;
    }
    if (decay) {
      entries[i].seen >>= 1U;
      entries[i].rejected >>= 1U;
    }
  }
  if (changed && ctx != nullptr) {
    ctx->s10_adaptive_reorders.fetch_add(1, std::memory_order_relaxed);
  }
}

void UpdateAdaptiveMaskRepr(AdaptiveClusterState* st, size_t batch_n,
                            size_t kept_n, PipelineContext* ctx) noexcept {
  if (st == nullptr || batch_n == 0U) return;
  st->sel_seen += batch_n;
  st->sel_kept += kept_n;
  ++st->sel_batches;
  if (!st->repr_initialized ||
      (st->sel_batches % AdaptiveClusterState::kReevalStride) == 0U) {
    const double sel =
        static_cast<double>(st->sel_kept) / static_cast<double>(st->sel_seen);
    const MaskRepr repr = ChooseMaskRepr(batch_n, sel, /*contiguous=*/false);
    const bool want_bm =
        (repr == MaskRepr::kBitmask || repr == MaskRepr::kAll) && sel >= 0.25;
    const bool want_rl =
        (repr == MaskRepr::kRowListU16 || repr == MaskRepr::kRowListU32 ||
         repr == MaskRepr::kEmpty) &&
        sel <= 0.15;
    if (!st->repr_initialized) {
      st->prefer_bitmask = want_bm;
      st->repr_initialized = true;
    } else if ((want_bm && !st->prefer_bitmask) ||
               (want_rl && st->prefer_bitmask)) {
      st->prefer_bitmask = !st->prefer_bitmask;
      if (ctx != nullptr) {
        ctx->s10_repr_switches.fetch_add(1, std::memory_order_relaxed);
      }
    }
    if (st->sel_seen >= AdaptiveClusterState::kDecayThreshold) {
      st->sel_seen >>= 1U;
      st->sel_kept >>= 1U;
    }
  }
}

bool TryApplyFlatInt64Bitmask(const int64_t* data, const uint8_t* nulls,
                              size_t take, BO op, int64_t rhs, bool init_all,
                              uint64_t* bm, size_t* count_out) noexcept {
  auto cmp = [&](int64_t v) noexcept -> bool {
    switch (op) {
      case BO::kEquals:
        return v == rhs;
      case BO::kNotEquals:
        return v != rhs;
      case BO::kLessThan:
        return v < rhs;
      case BO::kLessThanEquals:
        return v <= rhs;
      case BO::kGreaterThan:
        return v > rhs;
      case BO::kGreaterThanEquals:
        return v >= rhs;
      default:
        return false;
    }
  };
  if (!IsSimpleCmpOp(op)) return false;
  const size_t words = (take + 63U) / 64U;
  size_t total = 0;
  for (size_t w = 0; w < words; ++w) {
    uint64_t cur = init_all ? ~uint64_t{0} : bm[w];
    if (cur == 0ULL) {
      bm[w] = 0ULL;
      continue;
    }
    const size_t base = w * 64U;
    const size_t len = std::min<size_t>(64U, take - base);
    uint64_t match = 0ULL;
    for (size_t b = 0; b < len; ++b) {
      const size_t r = base + b;
      if ((nulls == nullptr || nulls[r] == 0U) && cmp(data[r])) {
        match |= (uint64_t{1} << b);
      }
    }
    const uint64_t out_w = cur & match;
    bm[w] = out_w;
    total += static_cast<size_t>(std::popcount(out_w));
  }
  *count_out = total;
  return true;
}

bool TryFilterTypedTileSimple(
    const TileView& tile, const relational_detail::CompiledScanFilter& filter,
    std::vector<uint32_t>* out_sel,
    std::vector<DictCodeOkEntry>* dict_cache = nullptr,
    PipelineContext* ctx = nullptr, AdaptiveClusterState* adaptive = nullptr) {
  if (tile.HasSelection() || !HasOnlySimplePredicates(filter)) {
    return false;
  }
  const size_t n = tile.Size();
  auto validate_clause = [&](const auto& clause) -> bool {
    for (const auto& p : clause.simple) {
      const bool is_like = (p.op == BO::kLike || p.op == BO::kNotLike);
      if (p.column >= tile.ColumnCount() ||
          (!p.column_payload && p.constant.IsNull()) ||
          (!IsSimpleCmpOp(p.op) && !is_like)) {
        return false;
      }
      const TileColumnView& col = tile.Col(p.column);
      if (col.is_heterogeneous || col.is_json || col.phys_rows != n) {
        return false;
      }
      if (is_like) {
        if (p.constant.type != ValueType::kVarChar ||
            p.constant.IsCaseInsensitive() || !IsPlainVarcharTileCol(col, n)) {
          return false;
        }
      } else if (p.column_payload) {
        if (p.right_column >= tile.ColumnCount()) {
          return false;
        }
        const TileColumnView& rcol = tile.Col(p.right_column);
        if (rcol.is_heterogeneous || rcol.is_json || rcol.phys_rows != n ||
            !IsSameIntType(col.logical_type, col.IsUnsigned(),
                           rcol.logical_type, rcol.IsUnsigned()) ||
            !IsFlatInt64TileCol(col, n) || !IsFlatInt64TileCol(rcol, n)) {
          return false;
        }
      } else if (p.date_string_payload) {
        if (col.logical_type != ValueType::kDate ||
            !IsFlatInt64TileCol(col, n)) {
          return false;
        }
      } else if (p.int_payload) {
        if (!IsSupportedIntScalar(col.logical_type, col.IsUnsigned(),
                                  p.constant) ||
            !IsFlatInt64TileCol(col, n)) {
          return false;
        }
      } else if (p.double_payload) {
        if (col.logical_type != ValueType::kDouble ||
            p.constant.type != ValueType::kDouble ||
            !IsFlatDoubleTileCol(col, n)) {
          return false;
        }
      } else if (p.plain_string_payload) {
        const bool ok_plain =
            !p.constant.IsCaseInsensitive() && IsPlainVarcharTileCol(col, n);
        const bool ok_ci_ascii =
            CollationOf(p.constant) != Collation::kBinary &&
            IsDict8CiAsciiSliceTileCol(col, n);
        if (p.constant.type != ValueType::kVarChar ||
            (!ok_plain && !ok_ci_ascii)) {
          return false;
        }
      } else {
        return false;
      }
    }

    for (size_t mi = 0; mi < clause.prebuilt_membership.size(); ++mi) {
      const auto& m = clause.prebuilt_membership[mi];
      if (m.column >= tile.ColumnCount()) {
        return false;
      }
      const TileColumnView& col = tile.Col(m.column);
      if (col.is_heterogeneous || col.is_json || col.phys_rows != n) {
        return false;
      }
      if (IsSupportedIntMembership(m, col.logical_type, col.IsUnsigned())) {
        if (!IsFlatInt64TileCol(col, n)) {
          return false;
        }
        continue;
      }
      const bool is_str_membership =
          !m.packed_pair_col2.has_value() &&
          m.distinct_witness_minmax == nullptr && !m.existence &&
          m.string_values != nullptr && m.domain_type == ValueType::kVarChar &&
          IsPlainVarcharTileCol(col, n);
      if (!is_str_membership) {
        return false;
      }
    }

    for (const slot_t nc : clause.not_null_columns) {
      if (nc >= tile.ColumnCount()) {
        return false;
      }
      const TileColumnView& col = tile.Col(nc);
      if (col.is_heterogeneous || col.phys_rows != n) {
        return false;
      }
    }
    return true;
  };
  if (!validate_clause(filter) ||
      !std::ranges::all_of(filter.disjunctive_branches, validate_clause)) {
    return false;
  }

  auto eval_clause = [&](const auto& clause, uint32_t clause_idx,
                         bool& cur_first,
                         std::vector<uint32_t>* cur_sel) -> bool {
    const size_t n_simple = clause.simple.size();
    const bool use_adaptive = clause_idx == 0U && adaptive != nullptr &&
                              n_simple >= 2U &&
                              n_simple <= AdaptiveClusterState::kMaxSimple;
    if (use_adaptive && adaptive->simple_count != n_simple) {
      adaptive->simple_count = n_simple;
      adaptive->simple_batches = 0;
      for (size_t i = 0; i < n_simple; ++i) {
        adaptive->simple[i] = {static_cast<uint8_t>(i),
                               AdaptiveSimplePredicateCost(clause.simple[i]), 0,
                               0};
      }
    }
    bool any_like = false;
    for (size_t ord = 0; ord < n_simple; ++ord) {
      const size_t pi = use_adaptive ? adaptive->simple[ord].idx : ord;
      const auto& p = clause.simple[pi];
      if (p.op == BO::kLike || p.op == BO::kNotLike) {
        any_like = true;
        continue;
      }
      const size_t before_n = cur_first ? n : cur_sel->size();
      const TileColumnView& col = tile.Col(p.column);
      const bool lnulls = col.HasNulls();
      if (p.column_payload) {
        const TileColumnView& rcol = tile.Col(p.right_column);
        const bool rnulls = rcol.HasNulls();
        const auto* ld = col.As<int64_t>();
        const auto* rd = rcol.As<int64_t>();
        FilterIndices(n, cur_first, cur_sel, [&](size_t r) noexcept {
          const auto ru = static_cast<uint32_t>(r);
          return (!lnulls || !col.IsNullPhysical(ru)) &&
                 (!rnulls || !rcol.IsNullPhysical(ru)) &&
                 relational_detail::ComparePositional(p.op, ld[r], rd[r]);
        });
      } else if (p.int_payload || p.date_string_payload) {
        if (!DispatchSimpleCmp<int64_t>(
                n, lnulls,
                [&](size_t i) noexcept {
                  return col.IsNullPhysical(static_cast<uint32_t>(i));
                },
                col.As<int64_t>(), p.op, p.int_constant, cur_first, cur_sel)) {
          return false;
        }
      } else if (p.double_payload) {
        if (!DispatchSimpleCmp<double>(
                n, lnulls,
                [&](size_t i) noexcept {
                  return col.IsNullPhysical(static_cast<uint32_t>(i));
                },
                col.As<double>(), p.op, p.double_constant, cur_first,
                cur_sel)) {
          return false;
        }
      } else {
        const std::string_view rhs = p.constant.value.varchar_value;
        const bool ci = col.collation == Collation::kCaseInsensitive ||
                        p.constant.IsCaseInsensitive();
        auto match_sv = [&](std::string_view lhs) noexcept -> bool {
          const int cmp = ci ? CompareVarCharForOrderBy(lhs, rhs, true)
                             : (lhs < rhs ? -1 : (lhs > rhs ? 1 : 0));
          switch (p.op) {
            case BinaryOperation::kEquals:
              return cmp == 0;
            case BinaryOperation::kNotEquals:
              return cmp != 0;
            case BinaryOperation::kLessThan:
              return cmp < 0;
            case BinaryOperation::kLessThanEquals:
              return cmp <= 0;
            case BinaryOperation::kGreaterThan:
              return cmp > 0;
            case BinaryOperation::kGreaterThanEquals:
              return cmp >= 0;
            default:
              return false;
          }
        };
        if (col.encoding == TileEncoding::kDict) {
          const auto* entries =
              static_cast<const StringSlice*>(col.meta.dict.values);
          const uint32_t dsz = col.meta.dict.dict_size;
          std::array<uint8_t, 256> local_ok{};
          const auto& code_ok = GetOrBuildDictCodeOk(
              col, clause_idx, static_cast<uint32_t>(pi), /*kind=*/0U,
              dict_cache, &local_ok, [&](std::array<uint8_t, 256>* dst) {
                if (!ci && !HasComplianceEnumRanks() && col.meta.dict.ordered &&
                    dsz > 0U) {
                  const auto lt = [](const StringSlice& s,
                                     std::string_view t) noexcept {
                    return s.View() < t;
                  };
                  const auto lt_val = [](std::string_view t,
                                         const StringSlice& s) noexcept {
                    return t < s.View();
                  };
                  const auto lo = static_cast<uint32_t>(
                      std::lower_bound(entries, entries + dsz, rhs, lt) -
                      entries);
                  const auto hi = static_cast<uint32_t>(
                      std::upper_bound(entries, entries + dsz, rhs, lt_val) -
                      entries);
                  auto mark = [&](uint32_t b, uint32_t e) noexcept {
                    for (uint32_t c = b; c < e; ++c) (*dst)[c] = 1U;
                  };
                  switch (p.op) {
                    case BinaryOperation::kEquals:
                      mark(lo, hi);
                      return;
                    case BinaryOperation::kNotEquals:
                      mark(0U, lo);
                      mark(hi, dsz);
                      return;
                    case BinaryOperation::kLessThan:
                      mark(0U, lo);
                      return;
                    case BinaryOperation::kLessThanEquals:
                      mark(0U, hi);
                      return;
                    case BinaryOperation::kGreaterThan:
                      mark(hi, dsz);
                      return;
                    case BinaryOperation::kGreaterThanEquals:
                      mark(lo, dsz);
                      return;
                    default:
                      return;
                  }
                }
                for (uint32_t c = 0; c < dsz; ++c) {
                  (*dst)[c] = match_sv(entries[c].View()) ? 1U : 0U;
                }
              });
          ApplyDictCodeOkFilter(col, code_ok, n, lnulls, cur_first, cur_sel,
                                ctx);
        } else {
          const auto* sd = col.As<StringSlice>();
          FilterIndices(n, cur_first, cur_sel, [&](size_t r) noexcept {
            return (!lnulls || !col.IsNullPhysical(static_cast<uint32_t>(r))) &&
                   match_sv(sd[r].View());
          });
        }
      }
      cur_first = false;
      if (use_adaptive) {
        adaptive->simple[ord].seen += before_n;
        adaptive->simple[ord].rejected +=
            before_n > cur_sel->size() ? (before_n - cur_sel->size()) : 0U;
      }
      if (cur_sel->empty()) {
        if (use_adaptive && (++adaptive->simple_batches %
                             AdaptiveClusterState::kReevalStride) == 0U) {
          MaybeReorderAdaptiveClusters(adaptive->simple.data(), n_simple, ctx);
        }
        if (use_adaptive) UpdateAdaptiveMaskRepr(adaptive, n, 0U, ctx);
        return true;
      }
    }
    if (use_adaptive) {
      if ((++adaptive->simple_batches % AdaptiveClusterState::kReevalStride) ==
          0U) {
        MaybeReorderAdaptiveClusters(adaptive->simple.data(), n_simple, ctx);
      }
      UpdateAdaptiveMaskRepr(adaptive, n, cur_first ? n : cur_sel->size(), ctx);
    }
    for (size_t mi = 0; mi < clause.prebuilt_membership.size(); ++mi) {
      const auto& m = clause.prebuilt_membership[mi];
      const TileColumnView& col = tile.Col(m.column);
      const bool lnulls = col.HasNulls();
      if (m.string_values != nullptr) {
        if ((m.negated && m.contains_null) ||
            (!m.negated && m.string_values->empty())) {
          cur_first = false;
          cur_sel->clear();
          return true;
        }
        if (col.encoding == TileEncoding::kDict) {
          const auto* entries =
              static_cast<const StringSlice*>(col.meta.dict.values);
          const uint32_t dsz = col.meta.dict.dict_size;
          std::array<uint8_t, 256> local_ok{};
          const auto& code_ok = GetOrBuildDictCodeOk(
              col, clause_idx, static_cast<uint32_t>(mi), /*kind=*/1U,
              dict_cache, &local_ok, [&](std::array<uint8_t, 256>* dst) {
                for (uint32_t c = 0; c < dsz; ++c) {
                  const bool in_set =
                      m.string_values->contains(entries[c].View());
                  (*dst)[c] = (m.negated ? !in_set : in_set) ? 1U : 0U;
                }
              });
          ApplyDictCodeOkFilter(col, code_ok, n, lnulls, cur_first, cur_sel,
                                ctx);
        } else {
          const auto* sd = col.As<StringSlice>();
          FilterIndices(n, cur_first, cur_sel, [&](size_t r) noexcept {
            if (lnulls && col.IsNullPhysical(static_cast<uint32_t>(r))) {
              return false;
            }
            const bool in_set = m.string_values->contains(sd[r].View());
            return m.negated ? !in_set : in_set;
          });
        }
        cur_first = false;
        if (cur_sel->empty()) {
          return true;
        }
        continue;
      }
      ApplyIntMembershipFilter(
          n, lnulls,
          [&](size_t i) noexcept {
            return col.IsNullPhysical(static_cast<uint32_t>(i));
          },
          col.As<int64_t>(), m, cur_first, cur_sel);
      cur_first = false;
      if (cur_sel->empty()) {
        return true;
      }
    }
    for (const slot_t nc : clause.not_null_columns) {
      const TileColumnView& col = tile.Col(nc);
      if (col.logical_type == ValueType::kNull || col.IsAllNull()) {
        cur_first = false;
        cur_sel->clear();
        return true;
      }
      if (col.HasNulls()) {
        FilterIndices(n, cur_first, cur_sel, [&](size_t r) noexcept {
          return !col.IsNullPhysical(static_cast<uint32_t>(r));
        });
        cur_first = false;
        if (cur_sel->empty()) {
          return true;
        }
      }
    }
    if (any_like) {
      for (size_t pi = 0; pi < clause.simple.size(); ++pi) {
        const auto& p = clause.simple[pi];
        if (p.op != BO::kLike && p.op != BO::kNotLike) {
          continue;
        }
        const TileColumnView& col = tile.Col(p.column);
        const bool lnulls = col.HasNulls();
        const std::string_view rhs = p.constant.value.varchar_value;
        const bool want_match = (p.op == BO::kLike);
        const auto fast_like = FastSimpleLike::Compile(rhs);
        auto like_ok = [&](std::string_view sv) noexcept -> bool {
          const bool m = fast_like.has_value()
                             ? fast_like->Matches(sv)
                             : relational_detail::FastLikeMatch(sv, rhs);
          return m == want_match;
        };
        if (col.encoding == TileEncoding::kDict) {
          const auto* entries =
              static_cast<const StringSlice*>(col.meta.dict.values);
          const uint32_t dsz = col.meta.dict.dict_size;
          std::array<uint8_t, 256> local_ok{};
          const auto& code_ok = GetOrBuildDictCodeOk(
              col, clause_idx, static_cast<uint32_t>(pi), /*kind=*/2U,
              dict_cache, &local_ok, [&](std::array<uint8_t, 256>* dst) {
                for (uint32_t c = 0; c < dsz; ++c) {
                  (*dst)[c] = like_ok(entries[c].View()) ? 1U : 0U;
                }
              });
          ApplyDictCodeOkFilter(col, code_ok, n, lnulls, cur_first, cur_sel,
                                ctx);
        } else {
          const auto* sd = col.As<StringSlice>();
          FilterIndices(n, cur_first, cur_sel, [&](size_t r) noexcept {
            return (!lnulls || !col.IsNullPhysical(static_cast<uint32_t>(r))) &&
                   like_ok(sd[r].View());
          });
        }
        cur_first = false;
        if (cur_sel->empty()) {
          return true;
        }
      }
    }
    return true;
  };

  out_sel->clear();
  bool first = true;
  if (!eval_clause(filter, /*clause_idx=*/0U, first, out_sel)) {
    return false;
  }
  if (!first && out_sel->empty()) {
    return true;
  }
  uint32_t branch_idx = 1U;
  auto eval_branch = [&](const auto& branch, bool& b_first,
                         std::vector<uint32_t>* b_sel) -> bool {
    return eval_clause(branch, branch_idx++, b_first, b_sel);
  };
  if (!ApplyDisjunctiveBranches(n, filter.disjunctive_branches, first, out_sel,
                                eval_branch)) {
    return false;
  }
  if (first) {
    out_sel->resize(n);
    for (size_t i = 0; i < n; ++i) {
      (*out_sel)[i] = static_cast<uint32_t>(i);
    }
  }
  return true;
}

bool FinishParallelWorker(bool* finished, std::atomic<size_t>* count,
                          size_t total) noexcept {
  if (*finished) {
    return false;
  }
  *finished = true;
  return count->fetch_add(1, std::memory_order_acq_rel) + 1 >= total;
}

template <typename Vec>
void ReleaseVectorSourceResources(
    Vec* items, std::optional<QueryMemoryGrant::LocalBatchCache>* grant_cache,
    std::optional<QueryMemoryGrant::ActiveConsumerGuard>* guard) {
  Vec().swap(*items);
  if (grant_cache->has_value()) {
    (*grant_cache)->ReleaseAll();
    grant_cache->reset();
  }
  guard->reset();
}

}  // namespace

TileVectorSource::TileVectorSource(
    std::vector<TileView> tiles, std::string label,
    std::optional<QueryMemoryGrant::ActiveConsumerGuard> guard,
    std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache)
    : tiles_(std::move(tiles)),
      label_(std::move(label)),
      guard_(std::move(guard)),
      grant_cache_(std::move(grant_cache)) {
  uint64_t rows = 0;
  for (const TileView& t : tiles_) {
    rows += t.Size();
  }
  total_rows_ = rows;
}

void TileVectorSource::ReleaseResources() {
  ReleaseVectorSourceResources(&tiles_, &grant_cache_, &guard_);
}

StatusOr<bool> TileVectorSource::NextTile(PipelineContext* /*ctx*/,
                                          TileArena& arena, TileView* out,
                                          size_t max_rows) {
  out->Reset();
  if (max_rows == 0) {
    return false;
  }
  while (idx_ < tiles_.size() &&
         (tiles_[idx_].Empty() || row_in_tile_ >= tiles_[idx_].Size())) {
    tiles_[idx_].Reset();
    ++idx_;
    row_in_tile_ = 0;
  }
  if (idx_ >= tiles_.size()) {
    ReleaseResources();
    return false;
  }
  TileView& cur = tiles_[idx_];
  if (row_in_tile_ == 0 && cur.Size() <= max_rows) {
    *out = std::move(cur);
    cur.Reset();
    ++idx_;
    if (idx_ >= tiles_.size()) {
      ReleaseResources();
    }
    return true;
  }
  const uint32_t rem = cur.Size() - row_in_tile_;
  const auto take = static_cast<uint32_t>(std::min<size_t>(rem, max_rows));
  TileView slice = cur;
  RETURN_IF_FAIL(slice.SliceInPlace(row_in_tile_, take, arena));
  *out = std::move(slice);
  row_in_tile_ += take;
  if (row_in_tile_ >= cur.Size()) {
    cur.Reset();
    ++idx_;
    row_in_tile_ = 0;
    if (idx_ >= tiles_.size()) {
      ReleaseResources();
    }
  }
  return true;
}

Status TileVectorSource::OpenParallel(PipelineContext* /*ctx*/,
                                      size_t worker_count) {
  const size_t wcount = std::max<size_t>(1, worker_count);
  parallel_worker_count_ = wcount;
  finished_workers_.store(0, std::memory_order_relaxed);
  worker_cursors_.assign(wcount, WorkerCursor{});
  for (size_t w = 0; w < wcount; ++w) {
    worker_cursors_[w].next_tile = idx_ + w;
  }
  return Status::kSuccess;
}

StatusOr<bool> TileVectorSource::NextTileParallel(PipelineContext* /*ctx*/,
                                                  size_t worker_id,
                                                  TileArena& arena,
                                                  TileView* out,
                                                  size_t max_rows) {
  out->Reset();
  if (max_rows == 0) {
    return false;
  }
  if (worker_id >= worker_cursors_.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "TileVectorSource worker_id out of range");
  }
  WorkerCursor& wc = worker_cursors_[worker_id];
  if (wc.finished) {
    return false;
  }
  while (true) {
    if (wc.tile_idx < tiles_.size()) {
      TileView& cur = tiles_[wc.tile_idx];
      if (wc.row_in_tile < cur.Size()) {
        const uint32_t rem = cur.Size() - wc.row_in_tile;
        const auto take =
            static_cast<uint32_t>(std::min<size_t>(rem, max_rows));
        TileView slice = cur;
        RETURN_IF_FAIL(slice.SliceInPlace(wc.row_in_tile, take, arena));
        *out = std::move(slice);
        wc.row_in_tile += take;
        if (wc.row_in_tile >= cur.Size()) {
          cur.Reset();
          wc.tile_idx = std::numeric_limits<size_t>::max();
          wc.row_in_tile = 0;
        }
        return true;
      }
      cur.Reset();
      wc.tile_idx = std::numeric_limits<size_t>::max();
      wc.row_in_tile = 0;
    }
    const size_t c = wc.next_tile;
    if (c >= tiles_.size()) {
      if (FinishParallelWorker(&wc.finished, &finished_workers_,
                               parallel_worker_count_)) {
        ReleaseResources();
      }
      return false;
    }
    wc.next_tile = (tiles_.size() - c <= parallel_worker_count_)
                       ? tiles_.size()
                       : (c + parallel_worker_count_);
    TileView& cur = tiles_[c];
    if (cur.Empty()) {
      continue;
    }
    if (cur.Size() <= max_rows) {
      *out = std::move(cur);
      cur.Reset();
      return true;
    }
    wc.tile_idx = c;
    wc.row_in_tile = 0;
  }
}

Status SpillableStoreSource::Open(PipelineContext* /*ctx*/) {
  eof_ = false;
  active_tile_.Reset();
  active_row_ = 0;
  if (store_ == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "SpillableStoreSource opened without a spill store");
  }
  return store_->ResetCursor();
}

StatusOr<bool> SpillableStoreSource::NextTile(PipelineContext* /*ctx*/,
                                              TileArena& arena, TileView* out,
                                              size_t max_rows) {
  out->Reset();
  if (eof_) {
    return false;
  }
  if (!store_) {
    return StatusError(StatusCode::kRuntimeError,
                       "SpillableStoreSource has null store");
  }
  if (max_rows == 0) {
    return false;
  }
  while (active_tile_.Empty() || active_row_ >= active_tile_.Size()) {
    active_tile_.Reset();
    active_row_ = 0;
    if (max_rows >= kDefaultVectorSize) {
      const TileArena::Watermark mark = arena.Mark();
      TileView direct;
      ASSIGN_OR_RETURN(bool, has, store_->NextTile(arena, &direct));
      if (!has) {
        arena.Rewind(mark);
        store_.reset();
        eof_ = true;
        return false;
      }
      if (direct.Empty()) {
        arena.Rewind(mark);
        continue;
      }
      if (direct.Size() <= max_rows) {
        *out = std::move(direct);
        return true;
      }
      const Status pin_st = CloneTileToPinned(direct, &active_tile_);
      direct.Reset();
      arena.Rewind(mark);
      RETURN_IF_FAIL(pin_st);
      break;
    }
    TileArena pull_arena(nullptr, TileArenaBilling::kExternallyAccounted, 1024);
    TileView pulled;
    ASSIGN_OR_RETURN(bool, has, store_->NextTile(pull_arena, &pulled));
    if (!has) {
      store_.reset();
      eof_ = true;
      return false;
    }
    if (pulled.Empty()) {
      continue;
    }
    ASSIGN_OR_RETURN(BufferPin, pin, pull_arena.FreezeToPin());
    if (pin) pulled.AddPin(std::move(pin));
    active_tile_ = std::move(pulled);
  }
  if (active_row_ == 0 && active_tile_.Size() <= max_rows) {
    *out = std::move(active_tile_);
    active_tile_.Reset();
    return true;
  }
  const auto take = static_cast<uint32_t>(
      std::min<size_t>(active_tile_.Size() - active_row_, max_rows));
  TileView slice = active_tile_;
  RETURN_IF_FAIL(slice.SliceInPlace(active_row_, take, arena));
  *out = std::move(slice);
  active_row_ += take;
  if (active_row_ >= active_tile_.Size()) {
    active_tile_.Reset();
    active_row_ = 0;
  }
  return true;
}

void RowVectorSource::ReleaseResources() {
  idx_ = 0;
  ReleaseVectorSourceResources(&rows_, &grant_cache_, &guard_);
}

namespace {

Status PackUntypedRowsToTile(std::span<const Row> slice, TileArena& arena,
                             TileView* out) {
  const auto count = static_cast<uint32_t>(slice.size());
  TileBuilder builder;
  builder.ResetUntyped(arena, slice.front().Count(), count,
                       /*keep_positions=*/false, /*exact_capacity=*/true);
  for (const Row& row : slice) {
    RETURN_IF_FAIL(builder.AppendRow(row));
  }
  return builder.Finish(out);
}

}  // namespace

StatusOr<bool> RowVectorSource::NextTile(PipelineContext* /*ctx*/,
                                         TileArena& arena, TileView* out,
                                         size_t max_rows) {
  out->Reset();
  if (max_rows == 0) {
    return false;
  }
  if (idx_ >= rows_.size()) {
    ReleaseResources();
    return false;
  }
  const size_t take =
      std::min<size_t>({rows_.size() - idx_, max_rows,
                        static_cast<size_t>(TileBuilder::kMaxRows)});
  const size_t end = idx_ + take;
  // Advance and release rows only after Finish succeeds so kFailedPull retries
  // never drop an uncommitted batch.
  RETURN_IF_FAIL(PackUntypedRowsToTile(
      std::span<const Row>(rows_.data() + idx_, take), arena, out));
  for (size_t i = idx_; i < end; ++i) {
    rows_[i] = Row{};
  }
  idx_ = end;
  if (idx_ >= rows_.size()) {
    ReleaseResources();
  }
  return true;
}

Status RowVectorSource::OpenParallel(PipelineContext* /*ctx*/,
                                     size_t worker_count) {
  const size_t wcount = std::max<size_t>(1, worker_count);
  parallel_worker_count_ = wcount;
  finished_workers_.store(0, std::memory_order_relaxed);
  const size_t start_idx = std::min(idx_, rows_.size());
  const size_t rem = rows_.size() - start_idx;
  worker_cursors_.assign(wcount, WorkerCursor{});
  for (size_t w = 0; w < wcount; ++w) {
    worker_cursors_[w] = WorkerCursor{
        .next_row = start_idx + ((rem * w) / wcount),
        .end_row = start_idx + ((rem * (w + 1)) / wcount),
    };
  }
  return Status::kSuccess;
}

StatusOr<bool> RowVectorSource::NextTileParallel(PipelineContext* /*ctx*/,
                                                 size_t worker_id,
                                                 TileArena& arena,
                                                 TileView* out,
                                                 size_t max_rows) {
  out->Reset();
  if (max_rows == 0) {
    return false;
  }
  if (worker_id >= worker_cursors_.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "RowVectorSource worker_id out of range");
  }
  WorkerCursor& wc = worker_cursors_[worker_id];
  if (wc.next_row >= wc.end_row) {
    if (FinishParallelWorker(&wc.finished, &finished_workers_,
                             parallel_worker_count_)) {
      ReleaseResources();
    }
    return false;
  }
  const size_t take =
      std::min<size_t>({wc.end_row - wc.next_row, max_rows,
                        static_cast<size_t>(TileBuilder::kMaxRows)});
  const size_t end = wc.next_row + take;
  RETURN_IF_FAIL(PackUntypedRowsToTile(
      std::span<const Row>(rows_.data() + wc.next_row, take), arena, out));
  for (size_t i = wc.next_row; i < end; ++i) {
    rows_[i] = Row{};
  }
  wc.next_row = end;
  return true;
}

TupleCollectionSource::TupleCollectionSource(
    std::shared_ptr<const ooc::TupleDataCollection> collection,
    std::string label,
    std::optional<QueryMemoryGrant::ActiveConsumerGuard> guard,
    std::optional<QueryMemoryGrant::LocalBatchCache> charge,
    std::optional<WindowColumns> window)
    : guard_(std::move(guard)),
      charge_(std::move(charge)),
      collection_(std::move(collection)),
      window_(std::move(window)),
      label_(std::move(label)) {
  serial_.block_end = collection_ ? collection_->BlockCount() : 0;
}

TupleCollectionSource::~TupleCollectionSource() = default;

bool TupleCollectionSource::TryAttachFusedQualifyFilter(
    std::shared_ptr<FilterOp> filter, PipelineSource* observed_source) {
  if (!collection_ || !filter || !filter->HasCompiledStage() || fused_filter_) {
    return false;
  }
  const size_t n_tuple = collection_->Layout().ColumnCount();
  const size_t n_win = window_ ? window_->columns.size() : 0;
  const size_t n_total = n_tuple + n_win;
  if (n_total == 0 || filter->InputSchema().ColumnCount() != n_total) {
    return false;
  }
  std::vector<size_t> tcols;
  std::vector<size_t> wcols;
  for (const size_t col : filter->CompiledStageInputs()) {
    if (col >= n_total) return false;
    if (col < n_tuple) {
      tcols.push_back(col);
    } else {
      wcols.push_back(col - n_tuple);
    }
  }
  std::ranges::sort(tcols);
  tcols.erase(std::unique(tcols.begin(), tcols.end()), tcols.end());
  std::ranges::sort(wcols);
  wcols.erase(std::unique(wcols.begin(), wcols.end()), wcols.end());
  // Only fuse when pre-filtering avoids gathering at least one column (or when
  // window columns exist so rejected slices skip wide tuple gathers).
  if (tcols.size() == n_tuple && wcols.size() == n_win) {
    return false;
  }
  fused_filter_ = std::move(filter);
  observed_source_ = observed_source;
  filter_tuple_cols_ = std::move(tcols);
  filter_win_cols_ = std::move(wcols);
  return true;
}

void TupleCollectionSource::SetLiveOutputColumns(
    std::vector<size_t> live_cols) {
  if (!collection_) return;
  const size_t n_tuple = collection_->Layout().ColumnCount();
  const size_t n_win = window_ ? window_->columns.size() : 0;
  const size_t n_total = n_tuple + n_win;
  std::vector<size_t> tcols;
  std::vector<size_t> wcols;
  for (const size_t col : live_cols) {
    if (col >= n_total) return;
    if (col < n_tuple) {
      tcols.push_back(col);
    } else {
      wcols.push_back(col - n_tuple);
    }
  }
  std::ranges::sort(tcols);
  tcols.erase(std::unique(tcols.begin(), tcols.end()), tcols.end());
  std::ranges::sort(wcols);
  wcols.erase(std::unique(wcols.begin(), wcols.end()), wcols.end());
  if (tcols.size() == n_tuple && wcols.size() == n_win) {
    return;
  }
  has_live_cols_ = true;
  live_tuple_cols_ = std::move(tcols);
  live_win_cols_ = std::move(wcols);
}

Status TupleCollectionSource::Open(PipelineContext* ctx) {
  serial_ = {.block_end = collection_ ? collection_->BlockCount() : 0};
  worker_cursors_.clear();
  worker_filters_.clear();
  serial_filter_.reset();
  if (fused_filter_) {
    auto cloned = fused_filter_->CloneForWorker();
    serial_filter_.reset(static_cast<FilterOp*>(cloned.release()));
    RETURN_IF_FAIL(serial_filter_->Open(ctx));
  }
  return Status::kSuccess;
}

namespace {
StatusOr<TileColumnView> BuildWindowTileColumn(
    const TupleCollectionSource::WindowColumns::Column& result,
    size_t expected_total_rows, size_t base, std::span<const uint32_t> rel_sel,
    bool all_rows, uint32_t out_rows, TileArena& arena) {
  const bool is_dbl = result.type == ValueType::kDouble;
  const bool is_num = result.type == ValueType::kNumeric;
  const bool is_dec64 =
      is_num && result.decimal_layout == DecimalLayout::kDec64;
  const bool is_dec128 =
      is_num && result.decimal_layout == DecimalLayout::kDec128;
  const bool is_boxed_num =
      is_num && result.decimal_layout == DecimalLayout::kNone;
  const size_t expected_words = (expected_total_rows + 63U) / 64U;
  if (result.nulls.size() != expected_words ||
      ((is_dec64 || is_dec128) &&
       result.decimal_scale > Numeric128::kMaxNumericScale)) {
    return Status::kInvalidArgument;
  }
  const size_t actual_rows = is_dbl         ? result.dbls.size()
                             : is_dec128    ? result.decs128.size()
                             : is_boxed_num ? result.nums.size()
                                            : result.ints.size();
  if (actual_rows != expected_total_rows) {
    return Status::kInvalidArgument;
  }
  const PhysType pt =
      is_dbl ? PhysType{.kind = PhysTypeKind::kF64}
             : (is_num ? PhysType::FromLogical(ValueType::kNumeric,
                                               /*is_unsigned=*/false,
                                               result.decimal_layout,
                                               result.decimal_scale)
                       : PhysType{.kind = PhysTypeKind::kI64});
  TileColumnWriter::Options opts;
  opts.zero_null_bitmap = true;
  ASSIGN_OR_RETURN(TileColumnWriter, writer,
                   TileColumnWriter::BeginFlat(arena, result.type, pt, out_rows,
                                               /*may_have_nulls=*/true, opts));
  uint64_t* bm = writer.NullBitmap();
  uint32_t null_cnt = 0;
  const uint64_t* src_nulls = result.nulls.data();
  auto is_null_at = [src_nulls](size_t idx) noexcept {
    return ((src_nulls[idx >> 6U] >> (idx & 63U)) & 1ULL) != 0ULL;
  };
  if (is_boxed_num) {
    auto* dst = writer.DataAs<Value>();
    const Numeric128* src = result.nums.data() + base;
    for (uint32_t i = 0; i < out_rows; ++i) {
      const uint32_t r = all_rows ? i : rel_sel[i];
      if (is_null_at(base + r)) {
        tile_detail::SetNullBit(bm, i);
        ++null_cnt;
      } else {
        dst[i] = Value::Numeric(src[r]);
      }
    }
    return writer.Commit(out_rows, null_cnt);
  }
  auto copy_pod = [&]<typename T>(const T* col_data) {
    if (out_rows == 0U) return;
    if (all_rows) {
      std::memcpy(writer.Data(), col_data + base,
                  static_cast<size_t>(out_rows) * sizeof(T));
      if ((base & 63U) == 0U) {
        const size_t w0 = base >> 6U;
        const size_t nwords = (static_cast<size_t>(out_rows) + 63U) / 64U;
        std::memcpy(bm, src_nulls + w0, nwords * sizeof(uint64_t));
        const unsigned tail = out_rows & 63U;
        if (tail != 0U) {
          bm[nwords - 1U] &= (uint64_t{1} << tail) - 1ULL;
        }
        for (size_t wi = 0; wi < nwords; ++wi) {
          null_cnt += static_cast<uint32_t>(std::popcount(bm[wi]));
        }
      } else {
        for (uint32_t i = 0; i < out_rows; ++i) {
          if (is_null_at(base + i)) {
            tile_detail::SetNullBit(bm, i);
            ++null_cnt;
          }
        }
      }
    } else {
      auto* dst = static_cast<T*>(writer.Data());
      const T* src = col_data + base;
      for (uint32_t i = 0; i < out_rows; ++i) {
        const uint32_t r = rel_sel[i];
        dst[i] = src[r];
        if (is_null_at(base + r)) {
          tile_detail::SetNullBit(bm, i);
          ++null_cnt;
        }
      }
    }
  };
  if (is_dbl) {
    copy_pod(result.dbls.data());
  } else if (is_dec128) {
    copy_pod(result.decs128.data());
  } else {
    copy_pod(result.ints.data());
  }
  return writer.Commit(out_rows, null_cnt);
}
}  // namespace

Status TupleCollectionSource::EmitLiveColumns(
    std::span<const uint8_t* const> emit_rows, size_t base,
    std::span<const uint32_t> rel_sel, bool all_rows, uint32_t out_rows,
    TileArena& arena, TileView* out) const {
  const size_t n_tuple = collection_->Layout().ColumnCount();
  const size_t n_win = window_ ? window_->columns.size() : 0;
  const size_t n_total = n_tuple + n_win;
  if (!has_live_cols_) {
    RETURN_IF_FAIL(collection_->GatherRowsToTile(
        emit_rows, arena, out, std::nullopt, /*copy_strings=*/false));
    if (window_) {
      std::vector<TileColumnView> cols;
      cols.reserve(n_total);
      cols.assign(out->Columns().begin(), out->Columns().end());
      for (const auto& result : window_->columns) {
        ASSIGN_OR_RETURN(
            TileColumnView, wcol,
            BuildWindowTileColumn(result, collection_->RowCount(), base,
                                  rel_sel, all_rows, out_rows, arena));
        cols.push_back(wcol);
      }
      out->SetColumns(out_rows, std::move(cols));
    }
    return Status::kSuccess;
  }
  ASSIGN_OR_RETURN(TileColumnView, dead_col,
                   TileColumnView::MakeConstNull(
                       ValueType::kNull, PhysType{.kind = PhysTypeKind::kNull},
                       out_rows, arena));
  std::vector<TileColumnView> cols(n_total, dead_col);
  if (!live_tuple_cols_.empty()) {
    TileView gathered;
    RETURN_IF_FAIL(collection_->GatherRowsToTile(
        emit_rows, arena, &gathered, std::span<const size_t>(live_tuple_cols_),
        /*copy_strings=*/false));
    for (size_t k = 0; k < live_tuple_cols_.size(); ++k) {
      cols[live_tuple_cols_[k]] = gathered.Col(k);
    }
    for (const auto& pin : gathered.Pins()) {
      out->AddPin(pin);
    }
  }
  if (window_) {
    for (const size_t wi : live_win_cols_) {
      ASSIGN_OR_RETURN(
          TileColumnView, wcol,
          BuildWindowTileColumn(window_->columns[wi], collection_->RowCount(),
                                base, rel_sel, all_rows, out_rows, arena));
      cols[n_tuple + wi] = wcol;
    }
  }
  out->SetColumns(out_rows, std::move(cols));
  return Status::kSuccess;
}

StatusOr<bool> TupleCollectionSource::Pull(PipelineContext* ctx,
                                           WorkerCursor& cursor,
                                           FilterOp* active_filter,
                                           TileArena& arena, TileView* out,
                                           size_t max_rows) const {
  out->Reset();
  if (max_rows == 0 || !collection_) return false;
  while (true) {
    out->Reset();
    if (ctx) RETURN_IF_FAIL(ctx->CheckCancelled());
    while (cursor.block_next < cursor.block_end &&
           cursor.row_in_block == collection_->RowsInBlock(cursor.block_next)) {
      ++cursor.block_next;
      cursor.row_in_block = 0;
    }
    if (cursor.block_next == cursor.block_end) return false;

    // Gather only the requested slice. Neither a partial pull nor a reset
    // needs an extra per-worker copy of a whole block.
    const size_t block = cursor.block_next;
    const size_t take =
        std::min({max_rows, kDefaultVectorSize,
                  collection_->RowsInBlock(block) - cursor.row_in_block});
    const auto take_u32 = static_cast<uint32_t>(take);
    const size_t base = cursor.ordinal;
    std::array<const uint8_t*, kDefaultVectorSize> rows;
    for (size_t i = 0; i < take; ++i)
      rows[i] = collection_->RowPtr(block, cursor.row_in_block + i);
    const TileArena::Watermark mark = arena.Mark();
    bool committed = false;
    const ScopeExit rollback([&]() noexcept {
      if (!committed) {
        out->Reset();
        arena.Rewind(mark);
      }
    });

    if (active_filter != nullptr) {
      const size_t n_tuple = collection_->Layout().ColumnCount();
      const size_t n_win = window_ ? window_->columns.size() : 0;
      const size_t n_total = n_tuple + n_win;
      ASSIGN_OR_RETURN(
          TileColumnView, dead_col,
          TileColumnView::MakeConstNull(ValueType::kNull,
                                        PhysType{.kind = PhysTypeKind::kNull},
                                        take_u32, arena));
      std::vector<TileColumnView> fcols(n_total, dead_col);
      TileView filter_tile;
      if (!filter_tuple_cols_.empty()) {
        TileView gathered;
        RETURN_IF_FAIL(collection_->GatherRowsToTile(
            std::span(rows).first(take), arena, &gathered,
            std::span<const size_t>(filter_tuple_cols_),
            /*copy_strings=*/false));
        for (size_t k = 0; k < filter_tuple_cols_.size(); ++k) {
          fcols[filter_tuple_cols_[k]] = gathered.Col(k);
        }
        for (const auto& pin : gathered.Pins()) {
          filter_tile.AddPin(pin);
        }
      }
      if (window_) {
        for (const size_t wi : filter_win_cols_) {
          ASSIGN_OR_RETURN(
              TileColumnView, wcol,
              BuildWindowTileColumn(window_->columns[wi],
                                    collection_->RowCount(), base, {},
                                    /*all_rows=*/true, take_u32, arena));
          fcols[n_tuple + wi] = wcol;
        }
      }
      filter_tile.SetColumns(take_u32, std::move(fcols));

      bool all_pass = false;
      ASSIGN_OR_RETURN(std::span<const uint32_t>, sel,
                       active_filter->SelectBatch(ctx, filter_tile, &all_pass));
      const size_t surv = all_pass ? take : sel.size();
      active_filter->RecordBatch(take, surv);
      if (fused_filter_) {
        fused_filter_->RecordObservedRows(surv);
      }
      if (take > surv) {
        fused_skipped_rows_.fetch_add(take - surv, std::memory_order_relaxed);
        if (observed_source_ != nullptr) {
          observed_source_->RecordObservedRows(take - surv);
        }
      }
      cursor.row_in_block += take;
      cursor.ordinal += take;
      if (surv == 0) {
        filter_tile.Reset();
        arena.Rewind(mark);
        continue;
      }
      std::array<uint32_t, kDefaultVectorSize> sel_copy{};
      std::array<const uint8_t*, kDefaultVectorSize> surv_rows;
      if (!all_pass) {
        for (size_t j = 0; j < surv; ++j) {
          sel_copy[j] = sel[j];
          surv_rows[j] = rows[sel[j]];
        }
      }
      filter_tile.Reset();
      arena.Rewind(mark);
      const std::span<const uint8_t* const> emit_rows =
          all_pass ? std::span<const uint8_t* const>(rows).first(take)
                   : std::span<const uint8_t* const>(surv_rows).first(surv);
      RETURN_IF_FAIL(EmitLiveColumns(
          emit_rows, base,
          all_pass ? std::span<const uint32_t>{}
                   : std::span<const uint32_t>(sel_copy).first(surv),
          all_pass, static_cast<uint32_t>(surv), arena, out));
      committed = true;
      return true;
    }

    RETURN_IF_FAIL(
        EmitLiveColumns(std::span<const uint8_t* const>(rows).first(take), base,
                        {}, /*all_rows=*/true, take_u32, arena, out));
    committed = true;
    cursor.row_in_block += take;
    cursor.ordinal += take;
    return true;
  }
}

StatusOr<bool> TupleCollectionSource::NextTile(PipelineContext* ctx,
                                               TileArena& arena, TileView* out,
                                               size_t max_rows) {
  return Pull(ctx, serial_, serial_filter_.get(), arena, out, max_rows);
}

Status TupleCollectionSource::OpenParallel(PipelineContext* ctx,
                                           size_t worker_count) {
  RETURN_IF_FAIL(Open(ctx));
  const size_t wcount = std::max<size_t>(1, worker_count);
  worker_cursors_.resize(wcount);
  size_t block = 0, ordinal = 0;
  for (size_t w = 0; w < wcount; ++w) {
    auto& cursor = worker_cursors_[w];
    cursor.block_next = block;
    cursor.block_end = (serial_.block_end * (w + 1)) / wcount;
    cursor.ordinal = ordinal;
    // AppendTile may leave partially filled blocks before the last one.
    while (block < cursor.block_end) {
      if (ctx && (block & 1023U) == 0) RETURN_IF_FAIL(ctx->CheckCancelled());
      ordinal += collection_->RowsInBlock(block++);
    }
  }
  if (fused_filter_) {
    worker_filters_.clear();
    worker_filters_.reserve(wcount);
    for (size_t w = 0; w < wcount; ++w) {
      auto cloned = fused_filter_->CloneForWorker();
      auto* fp = static_cast<FilterOp*>(cloned.release());
      RETURN_IF_FAIL(fp->Open(ctx));
      worker_filters_.emplace_back(fp);
    }
  }
  return Status::kSuccess;
}

StatusOr<bool> TupleCollectionSource::NextTileParallel(PipelineContext* ctx,
                                                       size_t worker_id,
                                                       TileArena& arena,
                                                       TileView* out,
                                                       size_t max_rows) {
  if (worker_id >= worker_cursors_.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "TupleCollectionSource worker_id out of range");
  }
  FilterOp* wf = worker_id < worker_filters_.size()
                     ? worker_filters_[worker_id].get()
                     : nullptr;
  return Pull(ctx, worker_cursors_[worker_id], wf, arena, out, max_rows);
}

// --- ParallelTableScanSource (`PIPE-02`) ---

ParallelTableScanSource::ParallelTableScanSource(
    const Table* table, Schema output_schema,
    std::optional<std::vector<slot_t>> projection,
    std::vector<IntegerPeekCompare> peek_compares, size_t pages_per_morsel,
    bool explain_as_parallel, std::optional<uint64_t> estimated_rows,
    std::string label)
    : table_(table),
      output_schema_(std::move(output_schema)),
      projection_(std::move(projection)),
      peek_compares_(std::move(peek_compares)),
      base_peek_compare_count_(peek_compares_.size()),
      pages_per_morsel_(std::max<size_t>(1, pages_per_morsel)),
      explain_as_parallel_(explain_as_parallel),
      typed_decode_ok_(
          table_ != nullptr &&
          CanDecodeTypedParallelScan(table_->GetSchema(), projection_)),
      estimated_rows_(estimated_rows),
      label_(std::move(label)) {}

bool ParallelTableScanSource::BindOutputColumns(
    const std::vector<size_t>& slots, size_t input_width) {
  if (opened_ || !table_ || HasRuntimeFilters() || top_k_fence_ != nullptr ||
      slots.empty() || slots.size() >= input_width ||
      output_schema_.ColumnCount() != OutputColumnCount()) {
    return false;
  }
  if (HasRowFilter() || !emit_slots_.empty()) {
    // Keep output_schema_/projection_ as the read/filter layout so installed
    // row filters keep their bound slot ordinals, and record emit_slots_ so
    // filter-only columns are never gathered into emitted output chunks.
    if (search_hint_ || input_width != EmitColumnCount()) return false;
    std::vector<size_t> next_emit;
    std::vector<Column> columns;
    next_emit.reserve(slots.size());
    columns.reserve(slots.size());
    for (const auto i : slots) {
      if (i >= input_width) return false;
      const size_t read_slot = EmitToReadSlot(i);
      const slot_t phys = TableColumnSlot(read_slot);
      if (!next_emit.empty() && TableColumnSlot(next_emit.back()) >= phys) {
        return false;
      }
      next_emit.push_back(read_slot);
      columns.push_back(output_schema_.GetColumn(read_slot));
    }
    emit_slots_ = std::move(next_emit);
    emit_schema_ = Schema(output_schema_.Name(), std::move(columns));
    return true;
  }
  if (input_width != output_schema_.ColumnCount()) return false;
  std::vector<slot_t> physical;
  std::vector<Column> columns;
  for (const auto i : slots) {
    if (i >= input_width) return false;
    const auto slot = TableColumnSlot(i);
    if (!physical.empty() && physical.back() >= slot) return false;
    physical.push_back(slot);
    columns.push_back(output_schema_.GetColumn(i));
  }
  projection_ = std::move(physical);
  output_schema_ = Schema(output_schema_.Name(), std::move(columns));
  typed_decode_ok_ =
      CanDecodeTypedParallelScan(table_->GetSchema(), projection_);
  return true;
}

bool ParallelTableScanSource::ResolveFilterSlot(slot_t out_col,
                                                slot_t* tcol) const noexcept {
  if (out_col >= EmitColumnCount()) {
    return false;
  }
  *tcol = TableColumnSlot(EmitToReadSlot(out_col));
  return *tcol < table_->GetSchema().ColumnCount();
}

bool IsMemcomparableByteRfType(ValueType t) noexcept {
  return t == ValueType::kTimestamp || t == ValueType::kDatetime ||
         t == ValueType::kInterval;
}

[[nodiscard]] std::optional<int64_t> CanonicalDoubleFilterKey(
    double value) noexcept {
  if (std::isnan(value)) {
    return std::nullopt;
  }
  const uint64_t bits =
      (value == 0.0) ? uint64_t{0} : std::bit_cast<uint64_t>(value);
  return static_cast<int64_t>(bits);
}

[[nodiscard]] bool RejectByteOrTemporalRuntimeFilter(
    const RuntimeFilterGroup& grp, ValueType col_type,
    const Value& v) noexcept {
  if (grp.RejectsAll()) {
    return true;
  }
  if (v.IsNull()) {
    return true;
  }
  if (grp.IsDynamicallyBypassed()) {
    return false;
  }
  if (col_type == ValueType::kVarChar || col_type == ValueType::kBytes) {
    return v.type == col_type && grp.RejectString(v.value.varchar_value);
  }
  if (IsMemcomparableByteRfType(col_type) && v.type == col_type) {
    if ((col_type == ValueType::kTimestamp ||
         col_type == ValueType::kDatetime) &&
        !v.value.timestamp_value.IsValid()) {
      return false;
    }
    std::array<char,
               1 + std::max(kTimestampSerializedSize, kIntervalSerializedSize)>
        buf{};
    const size_t n = v.EncodeMemcomparableFormatTo(buf.data());
    return grp.RejectString(std::string_view(buf.data(), n));
  }
  return false;
}

bool ParallelTableScanSource::AttachRuntimeFilter(
    const std::shared_ptr<const RuntimeFilterGroup>& group, slot_t column,
    ValueType type) {
  std::lock_guard<std::mutex> lock(runtime_filter_mu_);
  slot_t tcol = 0;
  if (opened_ || table_ == nullptr || group == nullptr || group->empty() ||
      !ResolveFilterSlot(column, &tcol)) {
    return false;
  }
  const auto read_col = static_cast<slot_t>(EmitToReadSlot(column));
  const Schema& schema = table_->GetSchema();
  const ValueType declared = schema.GetColumn(tcol).Type();
  if (declared == ValueType::kVarChar) {
    if ((!group->HasStringFilter() && !group->RejectsAll()) ||
        (type != ValueType::kNull && type != ValueType::kVarChar) ||
        varchar_runtime_filters_.size() >= 7) {
      return false;
    }
    varchar_runtime_filters_.push_back(
        {.group = group, .table_col = tcol, .output_col = read_col});
    SortRuntimeFiltersBySelectivity<AdaptiveClusterState::kMaxVarcharRf>(
        &varchar_runtime_filters_);
    NoteRuntimeFilterAttached();
    RecordRuntimeFilterPushdown(std::string(schema.Name()), {tcol}, true, false,
                                group);
    return true;
  }
  if (declared == ValueType::kBytes || IsMemcomparableByteRfType(declared)) {
    if ((!group->HasStringFilter() && !group->RejectsAll()) ||
        (group->HasStringFilter() && group->StringCaseInsensitive()) ||
        (type != ValueType::kNull && type != declared) ||
        varchar_runtime_filters_.size() >= 7) {
      return false;
    }
    varchar_runtime_filters_.push_back(
        {.group = group, .table_col = tcol, .output_col = read_col});
    SortRuntimeFiltersBySelectivity<AdaptiveClusterState::kMaxVarcharRf>(
        &varchar_runtime_filters_);
    NoteRuntimeFilterAttached();
    RecordRuntimeFilterPushdown(std::string(schema.Name()), {tcol}, true, false,
                                group);
    return true;
  }
  if (declared == ValueType::kDouble) {
    // Reject MinMax/bounded int filters on IEEE-754 bits (negative doubles
    // invert signed int64 order) and string filters (no shared encoding).
    if ((!group->RejectsAll() &&
         (group->HasStringFilter() || group->has_bounds() ||
          group->Has(RuntimeFilterKind::kMinMax))) ||
        (type != ValueType::kNull && type != ValueType::kDouble) ||
        runtime_filters_.size() >= 8) {
      return false;
    }
    runtime_filters_.push_back({.group = group,
                                .table_col = tcol,
                                .output_col = read_col,
                                .type = ValueType::kDouble});
    SortRuntimeFiltersBySelectivity<AdaptiveClusterState::kMaxRf>(
        &runtime_filters_);
    NoteRuntimeFilterAttached();
    RecordRuntimeFilterPushdown(std::string(schema.Name()), {tcol}, false,
                                false, group);
    return true;
  }
  if ((declared != ValueType::kInt64 && declared != ValueType::kDate &&
       declared != ValueType::kTime) ||
      (type != ValueType::kNull && declared != type) ||
      runtime_filters_.size() >= 8) {
    return false;
  }
  runtime_filters_.push_back({.group = group,
                              .table_col = tcol,
                              .output_col = read_col,
                              .type = type});
  SortRuntimeFiltersBySelectivity<AdaptiveClusterState::kMaxRf>(
      &runtime_filters_);
  NoteRuntimeFilterAttached();
  RecordRuntimeFilterPushdown(std::string(schema.Name()), {tcol}, false, false,
                              group);
  return true;
}

bool ParallelTableScanSource::AttachCompositeRuntimeFilter(
    const std::shared_ptr<const RuntimeFilterGroup>& group,
    const std::vector<slot_t>& columns, const std::vector<ValueType>& types,
    const std::vector<bool>& case_insensitive) {
  std::lock_guard<std::mutex> lock(runtime_filter_mu_);
  if (opened_ || table_ == nullptr || group == nullptr || group->empty() ||
      columns.size() < 2 || columns.size() != types.size() ||
      columns.size() != case_insensitive.size() ||
      (!group->HasStringFilter() && !group->RejectsAll()) ||
      composite_runtime_filters_.size() >= 7) {
    return false;
  }
  const Schema& schema = table_->GetSchema();
  std::vector<slot_t> tcols;
  std::vector<slot_t> read_cols;
  tcols.reserve(columns.size());
  read_cols.reserve(columns.size());
  for (size_t i = 0; i < columns.size(); ++i) {
    slot_t tcol = 0;
    if (!ResolveFilterSlot(columns[i], &tcol)) {
      return false;
    }
    const Column& cdef = schema.GetColumn(tcol);
    if (cdef.IsUnsigned() ||
        (cdef.Type() != ValueType::kInt64 && cdef.Type() != ValueType::kDate &&
         cdef.Type() != ValueType::kTime &&
         cdef.Type() != ValueType::kVarChar) ||
        (types[i] != ValueType::kNull && types[i] != cdef.Type())) {
      return false;
    }
    tcols.push_back(tcol);
    read_cols.push_back(static_cast<slot_t>(EmitToReadSlot(columns[i])));
  }
  composite_runtime_filters_.push_back(CompositeRuntimeFilterEntry{
      .group = group,
      .table_cols = tcols,
      .output_cols = std::move(read_cols),
      .types = types,
      .case_insensitive = case_insensitive,
  });
  SortRuntimeFiltersBySelectivity<AdaptiveClusterState::kMaxCompositeRf>(
      &composite_runtime_filters_);
  NoteRuntimeFilterAttached();
  RecordRuntimeFilterPushdown(std::string(schema.Name()), std::move(tcols),
                              true, true, group);
  return true;
}

size_t EstimateSchemaRowBytes(const Schema& schema) noexcept {
  size_t total = 0;
  const size_t n = schema.ColumnCount();
  for (size_t i = 0; i < n; ++i) {
    switch (schema.GetColumn(i).Type()) {
      case ValueType::kNull:
        total += 1;
        break;
      case ValueType::kNumeric:
      case ValueType::kInterval:
        total += 16;
        break;
      case ValueType::kVarChar:
      case ValueType::kBytes:
      case ValueType::kArray:
      case ValueType::kStruct:
        total += 32;
        break;
      case ValueType::kInt64:
      case ValueType::kDouble:
      case ValueType::kDate:
      case ValueType::kTimestamp:
      case ValueType::kDatetime:
      case ValueType::kTime:
        total += 8;
        break;
    }
  }
  return std::max<size_t>(16U, total);
}

ParallelTableScanSource::ScanPredicate::ScanPredicate(
    LambProjectionStage::Bound bound, const ParallelTableScanSource& scan)
    : cold(std::move(bound)),
      guard_cap(ComputeStageGuardCapability(cold.stage.program,
                                            /*is_selection=*/true)),
      stage_jit_enabled(!platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT")) {
  encoded.guard_cap = guard_cap;
  const auto& item = cold.stage;
  stage_program = StageProgram::Build(&item.program, {}, item.inputs);
  const LambScalar* frame = &item.program;
  StagePlanOptions plan_opts;
  plan_opts.bytes_per_row = EstimateSchemaRowBytes(scan.OutputSchema());
  PlanStageRegions(stage_program, std::span<const LambScalar* const>(&frame, 1),
                   plan_opts);
  if (!JitInt64Kernels::Available()) return;
  // The planner can already have installed these same peeks. Require an
  // exact match against those derived from the worker predicate, including
  // physical slot, comparison and literal, before replacing any row checks.
  const auto peeks = std::span(scan.peek_compares_);
  const auto implied = peeks.subspan(scan.base_peek_compare_count_);
  for (const auto& peek : peeks.first(scan.base_peek_compare_count_))
    if (std::ranges::find(implied, peek) == implied.end()) return;
  if (item.inputs.size() != item.program.num_inputs) return;
  input_columns.assign(item.inputs.size(), 0);
  size_t count = 0;
  for (const auto& inst : item.program.code) {
    if (inst.kind != LambScalar::Kind::kInput) continue;
    if (!JitPackedLayout::SupportsSelection(inst.type) ||
        inst.lhs >= item.inputs.size())
      return;
    const auto column = item.inputs[inst.lhs];
    if (column >= scan.OutputColumnCount()) return;
    const auto slot = scan.TableColumnSlot(column);
    const auto& schema = scan.table_->GetSchema();
    if (slot >= schema.ColumnCount() ||
        schema.GetColumn(slot).Type() != inst.type ||
        schema.GetColumn(slot).IsUnsigned())
      return;
    size_t index = 0;
    while (index < count && slots[index] != slot) ++index;
    if (index == count) {
      if (count == slots.size()) return;
      slots[count++] = slot;
    }
    input_columns[inst.lhs] = static_cast<uint8_t>(index);
  }
  if (!item.program.Valid()) return;
  for (size_t i = 0; i < count; ++i) {
    const Column& col = scan.table_->GetSchema().GetColumn(slots[i]);
    const PaxChunk::Scheme init_scheme = col.Type() == ValueType::kNull
                                             ? PaxChunk::Scheme::kConst
                                             : PaxChunk::Scheme::kPlain;
    const CodecDesc cd = BindPaxCodecDesc(
        init_scheme, col.Type(), BlockVisibility::kBitmask, col.IsUnsigned(),
        /*has_null=*/false, /*width_bits=*/64, col.GetCollation());
    if (!CodecBoundaryValid(cd)) return;
  }
  slot_count = count;
}

namespace {
[[nodiscard]] StageProgram BuildPlannedStage(
    const LambScalar* filter, std::span<const LambScalar* const> projections,
    std::span<const size_t> in_cols = {},
    std::span<const size_t> out_slots = {},
    std::span<const StageProgram::Passthrough> passthrough = {},
    std::optional<Estimate<double>> filter_selectivity = std::nullopt,
    size_t bytes_per_row = 16) {
  StageProgram sp =
      StageProgram::Build(filter, projections, in_cols, out_slots, passthrough);
  std::vector<const LambScalar*> frames;
  frames.reserve((filter ? 1U : 0U) + projections.size());
  if (filter) frames.push_back(filter);
  frames.insert(frames.end(), projections.begin(), projections.end());
  StagePlanOptions opts;
  opts.filter_selectivity = filter_selectivity;
  opts.bytes_per_row = std::max<size_t>(16U, bytes_per_row);
  PlanStageRegions(sp, frames, opts);
  return sp;
}

[[nodiscard]] StageProgram BuildSinglePlannedStage(
    const LambProjectionStage::Item& item, size_t bytes_per_row = 16) {
  std::vector<size_t> in_cols;
  in_cols.reserve(item.inputs.size());
  for (const size_t c : item.inputs) {
    if (std::ranges::find(in_cols, c) == in_cols.end()) in_cols.push_back(c);
  }
  const LambScalar* prog = &item.program;
  return BuildPlannedStage(nullptr,
                           std::span<const LambScalar* const>(&prog, 1),
                           in_cols, {}, {}, std::nullopt, bytes_per_row);
}

const JitInt64Kernels* ResolveBoundStageKernel(
    const LambProjectionStage::Bound& bound, const TileView& input,
    const Schema& schema, LambSelectionKernel& binding, bool reached,
    size_t threshold, JitCompileSink sink) {
  const size_t n = input.Size();
  if (!JitInt64Kernels::Available() || threshold == SIZE_MAX || n == 0 ||
      n > kDefaultVectorSize || !TileHasLayout(input, schema)) {
    return nullptr;
  }
  const bool has_numeric = HasNumericStageInput(bound.stage.program);
  std::vector<LambScalar::Input> views;
  std::vector<LambScalar::DecimalInput> decimals;
  if (!BindStageInputs(input, bound.stage, views,
                       has_numeric ? &decimals : nullptr)) {
    return nullptr;
  }
  if (!HasPackedDecimal(decimals)) {
    const size_t row_bytes = EstimateSchemaRowBytes(schema);
    return R4bGate::ResolveWithDecision(
        reached, binding, n, threshold,
        [&] {
          const StageProgram sp =
              BuildSinglePlannedStage(bound.stage, row_bytes);
          return JitInt64Kernels::LookupStage(bound.stage.program, nullptr, {},
                                              &sp);
        },
        [&] {
          const StageProgram sp =
              BuildSinglePlannedStage(bound.stage, row_bytes);
          return JitInt64Kernels::CompileStage(bound.stage.program, nullptr, {},
                                               &sp);
        },
        sink);
  }
  std::call_once(binding.init_decimal, [&] {
    binding.decimal_kernels = std::make_unique<LambDecimalKernelCache>();
  });
  auto* slot = binding.decimal_kernels->FindOrClaim(decimals);
  if (!slot) return nullptr;
  const std::span<const LambScalar::DecimalInput> frame(decimals);
  const LambScalar::DecimalInputs frames(&frame, 1);
  const size_t row_bytes = EstimateSchemaRowBytes(schema);
  return R4bGate::ResolveWithDecision(
      reached, *slot, n, threshold,
      [&] {
        const StageProgram sp = BuildSinglePlannedStage(bound.stage, row_bytes);
        return JitInt64Kernels::LookupStage(bound.stage.program, nullptr,
                                            frames, &sp);
      },
      [&] {
        const StageProgram sp = BuildSinglePlannedStage(bound.stage, row_bytes);
        return JitInt64Kernels::CompileStage(bound.stage.program, nullptr,
                                             frames, &sp);
      },
      sink);
}

bool ZoneMapSatisfiesSlotBound(const ZoneMap* zm,
                               const GuardedStageKernel::SlotBound& sb) {
  if (!zm || !zm->EnvelopeTrusted() || (sb.no_null && zm->NullCount() != 0)) {
    return false;
  }
  if (zm->ValueCount() == 0) return true;
  if (!zm->Minimum() || !zm->Maximum() || zm->Minimum()->type != sb.type ||
      zm->Maximum()->type != sb.type) {
    return false;
  }
  if (sb.type == ValueType::kDouble) {
    return !zm->HasNan() && zm->Minimum()->value.double_value >= sb.dlo &&
           zm->Maximum()->value.double_value <= sb.dhi;
  }
  return !zm->Minimum()->IsUnsigned() && !zm->Maximum()->IsUnsigned() &&
         zm->Minimum()->value.int_value >= sb.lo &&
         zm->Maximum()->value.int_value <= sb.hi;
}

}  // namespace

bool GuardsSatisfyFrameGuardSpec(
    const StageInputGuards& guards,
    const GuardedStageKernel::FrameGuardSpec& spec) {
  const size_t nslots = spec.bounds.size();
  if (!guards.bool_canonical.empty() ||
      (!guards.zone_maps.empty() && guards.zone_maps.size() != nslots) ||
      (!guards.not_null.empty() && guards.not_null.size() != nslots) ||
      (!spec.not_null.empty() && spec.not_null.size() != nslots)) {
    return false;
  }
  if (!spec.frame_literals.empty()) {
    if (guards.frame_literals.size() < spec.frame_literals.size() ||
        !std::equal(spec.frame_literals.begin(), spec.frame_literals.end(),
                    guards.frame_literals.begin())) {
      return false;
    }
  }
  for (size_t s = 0; s < nslots; ++s) {
    const ZoneMap* zm =
        s < guards.zone_maps.size() ? guards.zone_maps[s].value : nullptr;
    const bool proven_nn =
        s < guards.not_null.size() && guards.not_null[s].value;
    if (proven_nn && zm != nullptr && zm->EnvelopeTrusted() &&
        zm->NullCount() != 0) {
      return false;
    }
    if (s < spec.not_null.size() && spec.not_null[s] != 0) {
      const bool zm_nn =
          zm != nullptr && zm->EnvelopeTrusted() && zm->NullCount() == 0;
      if (!proven_nn && !zm_nn) {
        return false;
      }
    }
    if (spec.bounds[s].active &&
        !ZoneMapSatisfiesSlotBound(zm, spec.bounds[s])) {
      return false;
    }
  }
  return true;
}

bool BuildFrameGuardSpecFromGuards(const StageInputGuards& guards,
                                   GuardedStageKernel::FrameGuardSpec* out) {
  if (!out || !guards.bool_canonical.empty()) {
    return false;
  }
  if (!guards.zone_maps.empty() && !guards.not_null.empty() &&
      guards.zone_maps.size() != guards.not_null.size()) {
    return false;
  }
  const size_t nslots =
      std::max(guards.zone_maps.size(), guards.not_null.size());
  out->bounds.assign(nslots, {});
  out->not_null.assign(nslots, 0);
  out->frame_literals.assign(guards.frame_literals.begin(),
                             guards.frame_literals.end());
  bool any_active = false;
  for (size_t s = 0; s < guards.not_null.size(); ++s) {
    if (!guards.not_null[s].value) continue;
    if (s < guards.zone_maps.size()) {
      const ZoneMap* zm = guards.zone_maps[s].value;
      if (zm != nullptr && zm->EnvelopeTrusted() && zm->NullCount() != 0) {
        return false;
      }
    }
    out->not_null[s] = 1;
    any_active = true;
  }
  for (size_t s = 0; s < guards.zone_maps.size(); ++s) {
    const ZoneMap* zm = guards.zone_maps[s].value;
    if (!zm || !zm->EnvelopeTrusted() || zm->ValueCount() == 0 ||
        !zm->Minimum() || !zm->Maximum() ||
        zm->Minimum()->type != zm->Maximum()->type) {
      continue;
    }
    const ValueType vt = zm->Minimum()->type;
    const bool no_null = (zm->NullCount() == 0);
    if (vt == ValueType::kInt64 || vt == ValueType::kDate ||
        vt == ValueType::kTime) {
      if (!zm->Minimum()->IsUnsigned() && !zm->Maximum()->IsUnsigned()) {
        out->bounds[s] = {.type = vt,
                          .lo = zm->Minimum()->value.int_value,
                          .hi = zm->Maximum()->value.int_value,
                          .no_null = no_null,
                          .active = true};
        any_active = true;
      }
    } else if (vt == ValueType::kDouble && !zm->HasNan() &&
               std::isfinite(zm->Minimum()->value.double_value) &&
               std::isfinite(zm->Maximum()->value.double_value)) {
      out->bounds[s] = {.type = vt,
                        .dlo = zm->Minimum()->value.double_value,
                        .dhi = zm->Maximum()->value.double_value,
                        .no_null = no_null,
                        .active = true};
      any_active = true;
    }
  }
  return any_active;
}

namespace {

const ZoneMap* BuildWidenedZoneMapGuard(const ZoneMap* zm, ZoneMap* wz_out,
                                        GuardedStageKernel::SlotBound* sb_out,
                                        bool preserve_no_null = false) {
  constexpr int64_t kSafeInt30 = int64_t{1} << 30;
  constexpr int64_t kSafeIntQuarter = std::numeric_limits<int64_t>::max() / 4;
  constexpr double kSafeDbl = 1e100;
  if (!zm || !zm->EnvelopeTrusted() || zm->ValueCount() == 0 ||
      !zm->Minimum() || !zm->Maximum() ||
      zm->Minimum()->type != zm->Maximum()->type) {
    return nullptr;
  }
  const ValueType vt = zm->Minimum()->type;
  const bool no_null = preserve_no_null && zm->NullCount() == 0;
  if (vt == ValueType::kInt64 || vt == ValueType::kDate ||
      vt == ValueType::kTime) {
    if (zm->Minimum()->IsUnsigned() || zm->Maximum()->IsUnsigned()) {
      return nullptr;
    }
    int64_t lo = zm->Minimum()->value.int_value;
    int64_t hi = zm->Maximum()->value.int_value;
    if (vt == ValueType::kDate) {
      if (lo >= kDateMinDays && hi <= kDateMaxDays) {
        lo = kDateMinDays;
        hi = kDateMaxDays;
      }
    } else if (vt == ValueType::kInt64) {
      if (lo >= 0 && hi <= 1) {
        // Keep [0, 1] exact so bool_canonical can fire.
      } else if (lo >= 0 && hi <= kSafeInt30) {
        lo = 0;
        hi = kSafeInt30;
      } else if (lo >= -kSafeInt30 && hi <= kSafeInt30) {
        lo = -kSafeInt30;
        hi = kSafeInt30;
      } else if (lo >= 0 && hi <= kSafeIntQuarter) {
        lo = 0;
        hi = kSafeIntQuarter;
      }
    }
    // Include a dummy null unless the caller requests `preserve_no_null`
    // (when a ZoneMap already reports zero nulls and non-null actually unlocks
    // a guarded fact), so range-only guards never spuriously miss on later
    // nullable tiles.
    *wz_out = ZoneMap{};
    if (!no_null) {
      wz_out->AddNulls(1);
    }
    if (vt == ValueType::kDate) {
      wz_out->AddDateRange(lo, hi, 1);
    } else {
      wz_out->AddIntRange(lo, hi, 1);
    }
    *sb_out = {
        .type = vt, .lo = lo, .hi = hi, .no_null = no_null, .active = true};
    return wz_out;
  }
  if (vt == ValueType::kDouble && !zm->HasNan() &&
      std::isfinite(zm->Minimum()->value.double_value) &&
      std::isfinite(zm->Maximum()->value.double_value)) {
    double dlo = zm->Minimum()->value.double_value;
    double dhi = zm->Maximum()->value.double_value;
    if (dlo >= 0.0 && dhi <= kSafeDbl) {
      dlo = 0.0;
      dhi = kSafeDbl;
    } else if (dlo >= -kSafeDbl && dhi <= kSafeDbl) {
      dlo = -kSafeDbl;
      dhi = kSafeDbl;
    }
    *wz_out = ZoneMap{};
    if (!no_null) {
      wz_out->AddNulls(1);
    }
    wz_out->AddDoubleRange(dlo, dhi, /*has_bounds=*/true, /*saw_nan=*/false, 1);
    *sb_out = {
        .type = vt, .dlo = dlo, .dhi = dhi, .no_null = no_null, .active = true};
    return wz_out;
  }
  return nullptr;
}

bool StageGuardUnlocksFact(const LambScalar& program, bool is_selection,
                           const StageInputGuards& guards) {
  const auto analysis =
      AnalyzeLambScalar(program, {.root_true_only = is_selection}, guards);
  return analysis.used_zone_map_guard &&
         std::ranges::any_of(analysis.facts, [](const auto& f) {
           return f.unchecked == FactStrength::kGuarded ||
                  f.bool_canonical == FactStrength::kGuarded ||
                  f.date_range_check_free == FactStrength::kGuarded ||
                  f.date_clamp_redundant == FactStrength::kGuarded ||
                  (f.error_strength == FactStrength::kGuarded &&
                   f.error_state == ErrorState::kNever) ||
                  (f.range_strength == FactStrength::kGuarded &&
                   ((f.narrow_signed_bits > 0 && f.narrow_signed_bits <= 32) ||
                    f.pow2_shift != ScalarInstFacts::kNoPow2Shift));
         });
}

[[nodiscard]] bool TileHasGuardCandidate(
    const TileView& input, const LambProjectionStage::Bound& bound) noexcept {
  if (input.Empty() || input.PhysicalSize() == 0) return false;
  if (TileHasZoneMaps(input)) return true;
  if (bound.stage.program.num_frame_slots > 0 &&
      !bound.literals.words.empty()) {
    return true;
  }
  bool checked_sel = false;
  for (const size_t col_slot : bound.stage.inputs) {
    if (!checked_sel) {
      checked_sel = true;
      if (TileSelectionHasNullRowIndex(input)) return false;
    }
    if (TileColumnIsGuaranteedNonNull(input, col_slot,
                                      /*sel_has_null_row=*/false)) {
      return true;
    }
  }
  return false;
}

// Builds a range-unconstrained trusted ZoneMap with NullCount()==0 so
// `AnalyzeLambScalar` records `NullState::kNotNull` strictly at
// `FactStrength::kGuarded` (never promoting a per-batch observation into
// `FactStrength::kProven`) while leaving all value ranges full.
void InitUnconstrainedNonNullZoneMap(ZoneMap* out) noexcept {
  *out = ZoneMap{};
  out->AddIntRange(std::numeric_limits<int64_t>::min(),
                   std::numeric_limits<int64_t>::max(), 1);
}

bool TryCollectUnlockedEncodedGuards(const TileView& input,
                                     const LambProjectionStage::Bound& bound,
                                     bool is_selection,
                                     std::vector<ZoneMap>* zms,
                                     std::vector<Guard<const ZoneMap*>>* g_zms,
                                     GuardedStageKernel::FrameGuardSpec* spec,
                                     StageInputGuards* guards_out) {
  if (!TileHasGuardCandidate(input, bound)) return false;
  bool unlocks = false;
  return CollectFrameInputGuards(input, bound, is_selection, zms, g_zms, spec,
                                 guards_out, &unlocks) &&
         unlocks;
}

struct EncodedResolveResult {
  const JitEncodedStage* kernel{nullptr};
  bool below_threshold{false};
};

// Re-validates cached guarded kernels via `check_spec` (O(k), zero allocation)
// and only invokes `build_guards` (ZoneMap construction + AnalyzeLambScalar)
// once during warmup lookup and once when the compile threshold is reached.
template <typename CheckSpecFn, typename BuildGuardsFn>
EncodedResolveResult ResolveEncodedStage(
    const EncodedStageCache& cache, const LambScalar& prog,
    std::span<const StageProgram::EncodedReadSpec> specs, bool is_filter,
    bool allow_compile, bool observe_rows, std::atomic<size_t>* row_counter,
    size_t rows, size_t threshold, PipelineContext* ctx, bool has_guard_source,
    CheckSpecFn&& check_spec, BuildGuardsFn&& build_guards,
    std::span<const StageProgram::EncodedRfSpec> rf_specs = {},
    bool has_active_mask = false) {
  if (!JitInt64Kernels::Available() || specs.empty() ||
      specs.size() > EncodedStageCache::kMaxEncodedInputs ||
      rf_specs.size() > EncodedStageCache::kMaxEncodedRfs) {
    return {};
  }
  EncodedStageCache::Slot* binding_ptr =
      cache.FindOrClaim(specs, rf_specs, has_active_mask);
  if (binding_ptr == nullptr) {
    return {};
  }
  auto& binding = *binding_ptr;
  const auto bound_specs = std::span(binding.specs).first(specs.size());
  const auto bound_rf_specs =
      std::span(binding.rf_specs).first(rf_specs.size());

  bool guards_relevant =
      has_guard_source && rf_specs.empty() && !has_active_mask;
  if (guards_relevant) {
    if (cache.guard_cap == StageGuardCapability::kNone) {
      guards_relevant = false;
    } else if (cache.guard_cap == StageGuardCapability::kFlatNarrowOnly) {
      guards_relevant = std::ranges::any_of(specs, [](const auto& s) {
        return s.kind == StageProgram::EncodedReadKind::kFlat;
      });
    }
  }

  bool observed_this_call = false;
  bool reached = allow_compile;
  auto ensure_reached = [&]() noexcept -> bool {
    if (!observe_rows) {
      return allow_compile;
    }
    if (!observed_this_call) {
      observed_this_call = true;
      reached = threshold != SIZE_MAX &&
                R4bGate::ObserveRows(
                    row_counter != nullptr ? *row_counter : binding.rows, rows,
                    threshold);
    }
    return reached;
  };

  if (guards_relevant) {
    if (binding.guarded_promoted.load(std::memory_order_acquire)) {
      if (binding.guarded_kernel && check_spec(binding.guard_spec)) {
        return {&*binding.guarded_kernel, false};
      }
    } else if (observe_rows && rows == 0U) {
      return {nullptr, true};
    } else if (ensure_reached()) {
      std::call_once(binding.promote_guarded, [&] {
        StageInputGuards guards;
        GuardedStageKernel::FrameGuardSpec cand_spec;
        const GuardedStageKernel::FrameGuardSpec* active_spec = nullptr;
        const StageInputGuards* active_guards =
            build_guards(&guards, &cand_spec, &active_spec);
        if (active_guards != nullptr && active_spec != nullptr &&
            active_guards->bool_canonical.empty() &&
            (active_guards->zone_maps.empty() ||
             active_guards->zone_maps.size() == specs.size()) &&
            (active_guards->not_null.empty() ||
             active_guards->not_null.size() == specs.size()) &&
            active_spec->bounds.size() == specs.size() &&
            GuardsSatisfyFrameGuardSpec(*active_guards, *active_spec)) {
          std::optional<jit_detail::ScopedThreadJitCompileSink> compile_scope;
          if (ctx != nullptr &&
              !jit_detail::ScopedThreadJitCompileSink::HasActiveSink()) {
            compile_scope.emplace(&ctx->jit_compile_ns, &ctx->jit_compiles);
          }
          binding.guard_spec = *active_spec;
          auto cached = JitEncodedStage::Lookup(prog, bound_specs, is_filter,
                                                active_guards);
          binding.guarded_kernel =
              cached.has_value()
                  ? std::move(cached)
                  : JitEncodedStage::Compile(prog, bound_specs, is_filter,
                                             active_guards);
        }
      });
      binding.guarded_promoted.store(true, std::memory_order_release);
      if (binding.guarded_kernel && check_spec(binding.guard_spec)) {
        return {&*binding.guarded_kernel, false};
      }
    } else if (!binding.guarded_lookup_done.exchange(
                   true, std::memory_order_relaxed)) {
      StageInputGuards guards;
      GuardedStageKernel::FrameGuardSpec cand_spec;
      const GuardedStageKernel::FrameGuardSpec* active_spec = nullptr;
      const StageInputGuards* active_guards =
          build_guards(&guards, &cand_spec, &active_spec);
      if (active_guards != nullptr && active_spec != nullptr &&
          active_guards->bool_canonical.empty() &&
          (active_guards->zone_maps.empty() ||
           active_guards->zone_maps.size() == specs.size()) &&
          (active_guards->not_null.empty() ||
           active_guards->not_null.size() == specs.size()) &&
          active_spec->bounds.size() == specs.size() &&
          GuardsSatisfyFrameGuardSpec(*active_guards, *active_spec)) {
        if (auto cached = JitEncodedStage::Lookup(prog, bound_specs, is_filter,
                                                  active_guards);
            cached.has_value()) {
          std::call_once(binding.promote_guarded, [&] {
            binding.guard_spec = *active_spec;
            binding.guarded_kernel = std::move(cached);
          });
          binding.guarded_promoted.store(true, std::memory_order_release);
          if (binding.guarded_kernel && check_spec(binding.guard_spec)) {
            return {&*binding.guarded_kernel, false};
          }
        }
      }
    }
  }

  if (binding.promoted.load(std::memory_order_acquire)) {
    return {binding.kernel ? &*binding.kernel : nullptr, false};
  }
  if (observe_rows && rows == 0U) {
    return {nullptr, true};
  }
  if (!ensure_reached()) {
    if (!binding.lookup_done.exchange(true, std::memory_order_relaxed)) {
      if (auto cached =
              JitEncodedStage::Lookup(prog, bound_specs, is_filter, nullptr,
                                      bound_rf_specs, has_active_mask);
          cached.has_value()) {
        std::call_once(binding.promote,
                       [&] { binding.kernel = std::move(cached); });
        binding.promoted.store(true, std::memory_order_release);
        return {binding.kernel ? &*binding.kernel : nullptr, false};
      }
    }
    return {nullptr, true};
  }
  std::call_once(binding.promote, [&] {
    std::optional<jit_detail::ScopedThreadJitCompileSink> compile_scope;
    if (ctx != nullptr &&
        !jit_detail::ScopedThreadJitCompileSink::HasActiveSink()) {
      compile_scope.emplace(&ctx->jit_compile_ns, &ctx->jit_compiles);
    }
    auto cached = JitEncodedStage::Lookup(prog, bound_specs, is_filter, nullptr,
                                          bound_rf_specs, has_active_mask);
    binding.kernel =
        cached.has_value()
            ? std::move(cached)
            : JitEncodedStage::Compile(prog, bound_specs, is_filter, nullptr,
                                       bound_rf_specs, has_active_mask);
  });
  binding.promoted.store(true, std::memory_order_release);
  return {binding.kernel ? &*binding.kernel : nullptr, false};
}

}  // namespace

StageGuardCapability ComputeStageGuardCapability(const LambScalar& program,
                                                 bool is_selection) noexcept {
  StageGuardCapability cap = StageGuardCapability::kNone;
  const auto& code = program.code;
  auto is_int_like = [](ValueType vt) noexcept {
    return vt == ValueType::kInt64 || vt == ValueType::kDate ||
           vt == ValueType::kTime;
  };
  auto is_pred = [&](uint32_t idx) noexcept {
    if (idx >= code.size()) return false;
    const auto& child = code[idx];
    return LambScalar::Predicate(child) &&
           child.kind != LambScalar::Kind::kInput &&
           child.kind != LambScalar::Kind::kFrameSlot;
  };
  for (const auto& inst : code) {
    using K = LambScalar::Kind;
    switch (inst.kind) {
      case K::kInput:
      case K::kFrameSlot:
      case K::kImm:
      case K::kDerivedFrame:
      case K::kNull:
      case K::kEmptyIn:
      case K::kMask:
      case K::kNullIf:
      case K::kInSet:
      case K::kCaseLut:
        break;
      case K::kInRange:
        if (is_selection) {
          cap = StageGuardCapability::kFlatNarrowOnly;
        }
        break;
      case K::kBinary:
        if (LambScalar::IsComparisonPredicate(inst.op)) {
          if (is_selection && inst.lhs < code.size() &&
              is_int_like(code[inst.lhs].type)) {
            cap = StageGuardCapability::kFlatNarrowOnly;
          }
        } else if (inst.op == BinaryOperation::kAnd ||
                   inst.op == BinaryOperation::kOr) {
          if (!is_pred(inst.lhs) || !is_pred(inst.rhs)) {
            return StageGuardCapability::kGeneral;
          }
        } else {
          return StageGuardCapability::kGeneral;
        }
        break;
      case K::kUnary:
        if ((inst.unary == UnaryOperation::kNot && is_pred(inst.lhs)) ||
            inst.unary == UnaryOperation::kIsNull ||
            inst.unary == UnaryOperation::kIsNotNull) {
          break;
        }
        return StageGuardCapability::kGeneral;
      case K::kSelect:
        if (!is_pred(inst.lhs)) {
          return StageGuardCapability::kGeneral;
        }
        break;
      case K::kCallBuiltin:
      case K::kCast:
      case K::kSafeCast:
      case K::kPromoteNumeric:
      case K::kIfError:
      case K::kIsError:
      case K::kNullIfError:
      case K::kCoalesce:
      case K::kCheckBool:
        return StageGuardCapability::kGeneral;
    }
  }
  return cap;
}

EncodedStageCache::Slot* EncodedStageCache::FindOrClaim(
    std::span<const StageProgram::EncodedReadSpec> specs,
    std::span<const StageProgram::EncodedRfSpec> rf_specs,
    bool has_active_mask) const {
  if (specs.empty() || specs.size() > kMaxEncodedInputs ||
      rf_specs.size() > kMaxEncodedRfs) {
    return nullptr;
  }
  for (auto& binding : slots) {
    std::call_once(binding.claim, [&] {
      binding.spec_count = specs.size();
      std::ranges::copy(specs, binding.specs.begin());
      binding.rf_count = static_cast<uint8_t>(rf_specs.size());
      std::ranges::copy(rf_specs, binding.rf_specs.begin());
      binding.has_active_mask = has_active_mask;
    });
    if (binding.spec_count == specs.size() &&
        binding.rf_count == rf_specs.size() &&
        binding.has_active_mask == has_active_mask &&
        std::ranges::equal(specs,
                           std::span(binding.specs).first(specs.size())) &&
        std::ranges::equal(
            rf_specs, std::span(binding.rf_specs).first(rf_specs.size()))) {
      return &binding;
    }
  }
  return nullptr;
}

ParallelTableScanSource::ScanPredicate::EncodedLookupResult
ParallelTableScanSource::ScanPredicate::BindEncoded(
    std::span<const StageProgram::EncodedReadSpec> specs, size_t rows,
    PipelineContext* ctx, const StageInputGuards* guards,
    const GuardedStageKernel::FrameGuardSpec* guard_spec) const {
  if (threshold == SIZE_MAX) {
    return {};
  }
  const auto res = ResolveEncodedStage(
      encoded, cold.stage.program, specs, /*is_filter=*/true,
      /*allow_compile=*/false, /*observe_rows=*/true, /*row_counter=*/nullptr,
      rows, threshold, ctx, /*has_guard_source=*/guards != nullptr,
      [&](const GuardedStageKernel::FrameGuardSpec& spec) {
        return guards != nullptr && GuardsSatisfyFrameGuardSpec(*guards, spec);
      },
      [&](StageInputGuards* /*out_guards*/,
          GuardedStageKernel::FrameGuardSpec* cand_spec,
          const GuardedStageKernel::FrameGuardSpec** out_spec)
          -> const StageInputGuards* {
        if (guards == nullptr) return nullptr;
        if (guard_spec != nullptr) {
          *out_spec = guard_spec;
        } else if (BuildFrameGuardSpecFromGuards(*guards, cand_spec)) {
          *out_spec = cand_spec;
        } else {
          return nullptr;
        }
        return guards;
      });
  return {res.kernel, res.below_threshold};
}

const JitInt64Kernels* ParallelTableScanSource::ScanPredicate::BindPacked(
    std::span<const JitPackedLayout> layouts, size_t rows,
    JitCompileSink jit_sink) const {
  if (!JitInt64Kernels::Available()) return nullptr;
  // The physical column count and operand mapping are immutable for this
  // activation. Publish each observed layout tuple exactly once. Compare
  // every column before sharing a kernel, even at the same bit width.
  if (layouts.size() != slot_count) return nullptr;
  for (auto& binding : compressed) {
    std::call_once(binding.claim, [&] {
      std::ranges::copy(layouts, binding.layouts.begin());
    });
    if (!std::ranges::equal(layouts,
                            std::span(binding.layouts).first(slot_count)))
      continue;
    const auto bound_layouts = std::span(binding.layouts).first(slot_count);
    return R4bGate::Resolve(
        binding.selection.rows, binding.selection, rows, threshold,
        [&] {
          return JitInt64Kernels::LookupPackedSelection(
              cold.stage.program, bound_layouts, input_columns);
        },
        [&] {
          return JitInt64Kernels::CompilePackedSelection(
              cold.stage.program, bound_layouts, input_columns);
        },
        jit_sink);
  }
  return nullptr;
}

void ParallelTableScanSource::SetRowFilter(
    std::vector<Expression> conjuncts,
    relational_detail::CompiledScanFilter filter,
    relational_detail::WorkerScanFilterPrograms programs) {
  if (opened_ || table_ == nullptr || !emit_slots_.empty()) {
    return;
  }
  ClearRowFilter();
  const auto peeks = relational_detail::BuildIntegerPeeks(
      filter, projection_ ? &*projection_ : nullptr, table_->GetSchema());
  peek_compares_.insert(peek_compares_.end(), peeks.begin(), peeks.end());
  varchar_peek_compares_ = relational_detail::BuildVarcharPeeks(
      filter, projection_ ? &*projection_ : nullptr, table_->GetSchema());
  row_filter_conjuncts_ = std::move(conjuncts);
  if (!row_filter_conjuncts_.empty() && StageEvalEnabled()) {
    Expression combined = row_filter_conjuncts_[0];
    for (size_t i = 1; i < row_filter_conjuncts_.size(); ++i) {
      if (combined && row_filter_conjuncts_[i]) {
        combined =
            BinaryExpressionExp(std::move(combined), BinaryOperation::kAnd,
                                row_filter_conjuncts_[i]);
      } else {
        combined.reset();
        break;
      }
    }
    if (combined) {
      auto binding =
          BatchExpression::Bind(combined, output_schema_, std::nullopt);
      if (auto* stage = std::get_if<LambProjectionStage::Bound>(&binding)) {
        row_filter_batch_.emplace(std::move(*stage), *this);
      }
    }
  }
  row_filter_ = std::make_unique<relational_detail::CompiledScanFilter>(
      std::move(filter));
  // With no worker programs MatchScanFilterWorker still checks fixed
  // comparisons and returns "defer" for each unresolved residual. This
  // preserves tolerant row replay on layout mismatch or scalar failure.
  row_filter_programs_ =
      std::make_unique<relational_detail::WorkerScanFilterPrograms>(
          std::move(programs));
}

void ParallelTableScanSource::ClearRowFilter() noexcept {
  if (opened_) {
    return;
  }
  if (peek_compares_.size() > base_peek_compare_count_) {
    peek_compares_.resize(base_peek_compare_count_);
  }
  varchar_peek_compares_.clear();
  row_filter_conjuncts_.clear();
  row_filter_batch_.reset();
  row_filter_.reset();
  row_filter_programs_.reset();
  for (auto& w : workers_) {
    w.dict_code_ok_cache.clear();
  }
}

std::optional<uint64_t> ParallelTableScanSource::TryExactUnfilteredRowCount(
    PipelineContext* ctx) const {
  if (opened_ || row_filter_ != nullptr || HasRuntimeFilters() ||
      !peek_compares_.empty() || !varchar_peek_compares_.empty() ||
      !parachute_specs_.empty() || table_ == nullptr || ctx == nullptr ||
      ctx->txn == nullptr) {
    return std::nullopt;
  }
  return relational_detail::SnapshotRowCount(*table_, ctx->txn->txn_);
}

bool ParallelTableScanSource::RejectedByIntegerMembership(
    const Transaction& txn) const noexcept {
  return lstable_store_ != nullptr && !lstable_store_->is_block_lazy &&
         lstable_store_->uncommitted_owner_txn == 0 &&
         SnapshotOf(*lstable_store_).AllVisible(*table_, txn) &&
         std::ranges::any_of(peek_compares_, [&](const auto& compare) {
           return compare.op == BinaryOperation::kEquals &&
                  !lstable_store_->MayContainInteger(compare.column,
                                                     compare.constant);
         });
}

size_t ParallelTableScanSource::MorselCount() const noexcept {
  if (!morsel_store_ && !morsel_tlcs_) return morsels_.size();
  const size_t n = morsel_store_ ? morsel_store_->page_ids.size()
                                 : morsel_tlcs_->BlockCount();
  return n ? 1 + (n - 1) / effective_morsel_pages_ : 0;
}

// Resolve only the claimed ordinal interval. Page IDs may be sparse or out of
// order. BeginMorselScan still checks the individual pages for MVCC changes.
Status ParallelTableScanSource::ResolveMorsel(size_t index,
                                              Table::ScanMorsel* out) const {
  if (!morsel_store_ && !morsel_tlcs_) {
    *out = morsels_[index];
    return Status::kSuccess;
  }
  const size_t first = index * effective_morsel_pages_;
  if (morsel_store_) {
    const auto pages = std::span(morsel_store_->page_ids).subspan(first);
    out->assign(
        pages.begin(),
        pages.begin() + std::min(pages.size(), effective_morsel_pages_));
    return Status::kSuccess;
  }
  const size_t width = morsel_tlcs_->DirGroupSize();
  if (!width) return Status::kCorrupt;
  size_t remaining =
      std::min(effective_morsel_pages_, morsel_tlcs_->BlockCount() - first);
  out->reserve(remaining);
  for (size_t block = first; remaining;) {
    ASSIGN_OR_RETURN(
        std::shared_ptr<const TlcsFile::DirGroup>, group,
        morsel_tlcs_->GetDirGroup(static_cast<uint32_t>(block / width)));
    const size_t offset = block % width;
    const size_t n = std::min(remaining, width - offset);
    if (offset + n > group->pids.size()) return Status::kCorrupt;
    out->insert(out->end(), group->pids.begin() + offset,
                group->pids.begin() + offset + n);
    block += n;
    remaining -= n;
  }
  return Status::kSuccess;
}

Status ParallelTableScanSource::PrepareMorsels(PipelineContext* ctx) {
  if (morsels_built_) {
    return morsel_status_;
  }
  morsels_built_ = true;
  morsel_store_.reset();
  morsel_tlcs_.reset();
  if (table_ == nullptr || ctx == nullptr || ctx->txn == nullptr) {
    morsel_status_ = StatusError(StatusCode::kInvalidArgument,
                                 "ParallelTableScanSource missing table/txn");
    return morsel_status_;
  }
  Transaction& txn = ctx->txn->txn_;
  if (projection_.has_value()) {
    const size_t width = table_->GetSchema().ColumnCount();
    for (size_t i = 0; i < projection_->size(); ++i) {
      if ((*projection_)[i] >= width ||
          (i > 0 && (*projection_)[i - 1] >= (*projection_)[i])) {
        morsel_status_ =
            StatusError(StatusCode::kInvalidArgument,
                        "scan projection must be ascending and in range");
        return morsel_status_;
      }
    }
  }
  StatusOr<TableLease> lease = table_->AcquireLease(txn.ID());
  if (!lease.HasValue()) {
    morsel_status_ = lease.GetStatus();
    return morsel_status_;
  }
  table_lease_ = lease.MoveValue();
  lease_owner_ = txn.ID();

  if (lstable_store_ == nullptr) {
    PrepareLSTableStore(txn);
  }
  if (rejected_by_membership_) {
    morsels_.clear();
    morsel_status_ = Status::kSuccess;
    return Status::kSuccess;
  }
  const bool can_lstable_fast =
      lstable_store_ != nullptr && CanUseLSTableFastPath(txn);
  std::shared_ptr<const TlcsFile> tlcs_file;
  if (!can_lstable_fast && txn.IsReadOnly()) {
    auto file = table_->GetBackingTlcsStore();
    if (file && file->BlockCount() &&
        ColumnarSnapshotGuard{file->LayoutGeneration(), file->FirstPageId()}
            .AllVisible(*table_, txn)) {
      tlcs_file = std::move(file);
    }
  }
  if (!can_lstable_fast && tlcs_file != nullptr &&
      CanUseTlcsPinFastPath(*tlcs_file, txn)) {
    effective_morsel_pages_ = std::max<size_t>(1, pages_per_morsel_);
    morsel_tlcs_ = std::move(tlcs_file);
    morsel_status_ = Status::kSuccess;
  } else {
    std::shared_ptr<const LSTableStore> scheduling_store = lstable_store_;
    if (!scheduling_store && ColumnarSnapshotGuard::Clean(txn)) {
      scheduling_store = table_->GetProjectedLSTableStore();
      if (scheduling_store != nullptr &&
          (scheduling_store->uncommitted_owner_txn != 0 ||
           !SnapshotOf(*scheduling_store).MatchesLayout(*table_))) {
        scheduling_store.reset();
      }
    }
    if (scheduling_store != nullptr) {
      const size_t n_pages = scheduling_store->page_ids.size();
      const size_t base_step = std::max<size_t>(1, pages_per_morsel_);
      effective_morsel_pages_ = n_pages / 16 < base_step
                                    ? std::max<size_t>(1, n_pages / 16)
                                    : base_step;
      morsel_store_ = std::move(scheduling_store);
      morsel_status_ = Status::kSuccess;
    } else if (tlcs_file != nullptr) {
      effective_morsel_pages_ = std::max<size_t>(1, pages_per_morsel_);
      morsel_tlcs_ = std::move(tlcs_file);
      morsel_status_ = Status::kSuccess;
    } else {
      effective_morsel_pages_ = std::max<size_t>(1, pages_per_morsel_);
      morsels_ =
          table_->BuildScanMorsels(txn, pages_per_morsel_, &morsel_status_);
    }
  }
  lstable_slices_.clear();
  if (lstable_store_ != nullptr && !rejected_by_membership_ &&
      CanUseLSTableFastPath(txn)) {
    const size_t n_blocks = lstable_store_->blocks.size();
    size_t total_rows = 0;
    for (const auto& blk : lstable_store_->blocks) {
      total_rows += blk.row_count;
    }
    if (n_blocks < 64 && total_rows >= 32768) {
      const uint32_t slice_rows = std::max<uint32_t>(
          8192U, static_cast<uint32_t>(((total_rows / 64U) + 1023U) & ~1023U));
      for (size_t bi = 0; bi < n_blocks; ++bi) {
        const uint32_t rc = lstable_store_->blocks[bi].row_count;
        for (uint32_t r0 = 0; r0 < rc; r0 += slice_rows) {
          lstable_slices_.push_back({.block_idx = bi,
                                     .row_begin = r0,
                                     .row_end = std::min(rc, r0 + slice_rows)});
        }
      }
    }
  }
  return morsel_status_;
}

std::optional<size_t> ParallelTableScanSource::MaxParallelWorkers(
    PipelineContext* ctx) {
  if (ctx == nullptr || ctx->txn == nullptr) {
    return std::nullopt;
  }
  // Small TLCS tables with runtime filters run best single-threaded via
  // BeginFullScan, preserving late materialization without warming LSTable.
  if (table_ != nullptr && row_filter_ == nullptr && HasRuntimeFilters()) {
    if (auto rows =
            relational_detail::SnapshotRowCount(*table_, ctx->txn->txn_);
        rows && *rows < 65536) {
      return size_t{1};
    }
  }
  if (!PrepareMorsels(ctx).ok()) {
    return size_t{1};
  }
  return std::max<size_t>(
      1, !lstable_slices_.empty() ? lstable_slices_.size() : MorselCount());
}

Status ParallelTableScanSource::Open(PipelineContext* ctx) {
  return OpenParallel(ctx, 1);
}

void ParallelTableScanSource::PrepareLSTableStore(Transaction& txn) {
  lstable_store_.reset();
  next_tlcs_morsel_.store(0, std::memory_order_relaxed);
  tlcs_slices_per_block_ = 1;
  lstable_dict_ids_.clear();
  rejected_by_membership_ = false;
  if (table_ == nullptr || !ColumnarSnapshotGuard::Clean(txn)) {
    return;
  }
  std::vector<slot_t> needed;
  if (projection_.has_value()) {
    needed = *projection_;
    for (const auto& compare : peek_compares_) {
      needed.push_back(compare.column);
    }
    for (const auto& rf : runtime_filters_) {
      needed.push_back(rf.table_col);
    }
    for (const auto& vf : varchar_runtime_filters_) {
      needed.push_back(vf.table_col);
    }
    for (const auto& cf : composite_runtime_filters_) {
      needed.insert(needed.end(), cf.table_cols.begin(), cf.table_cols.end());
    }
    std::sort(needed.begin(), needed.end());
    needed.erase(std::unique(needed.begin(), needed.end()), needed.end());
  }
  // Simple comparisons can filter resident vectors before gathering payload
  // columns. Keep block-lazy decoding for storage pruning and residuals
  // that still require the worker expression evaluator.
  const bool allow_block_lazy =
      !peek_compares_.empty() || !varchar_peek_compares_.empty() ||
      !runtime_filters_.empty() ||
      (row_filter_ && !HasOnlySimplePredicates(*row_filter_));
  const auto backing_tlcs = table_->GetBackingTlcsStore();
  const bool prefer_tlcs_pin = txn.IsReadOnly() && backing_tlcs != nullptr &&
                               backing_tlcs->IsPaged() &&
                               backing_tlcs->ResidentStore() == nullptr &&
                               CanUseTlcsPinFastPath(*backing_tlcs, txn);
  lstable_store_ =
      GetOrBuildLSTableStore(txn, *table_, !prefer_tlcs_pin,
                             projection_ ? &needed : nullptr, allow_block_lazy);
  if (!lstable_store_) return;
  lstable_snapshot_ = SnapshotOf(*lstable_store_);
  if (lstable_store_->uncommitted_owner_txn != 0 ||
      !lstable_snapshot_.MatchesLayout(*table_)) {
    lstable_store_.reset();
    next_tlcs_morsel_.store(0, std::memory_order_relaxed);
    tlcs_slices_per_block_ = 1;
    lstable_dict_ids_.clear();
  } else {
    const size_t ncols = table_->GetSchema().ColumnCount();
    lstable_dict_ids_.resize(ncols);
    for (size_t c = 0; c < ncols; ++c) {
      const uint64_t stored_id = c < lstable_store_->dictionaries.size()
                                     ? lstable_store_->dictionaries[c].dict_id
                                     : 0;
      lstable_dict_ids_[c] = stored_id != 0 ? stored_id : NextTileDictId();
    }
  }
  rejected_by_membership_ = RejectedByIntegerMembership(txn);
}

namespace {

bool IsUncoveredBasePeek(std::span<const IntegerPeekCompare> all_peeks,
                         size_t base_count, bool has_row_filter,
                         const IntegerPeekCompare& peek) noexcept {
  if (!has_row_filter) {
    return true;
  }
  const auto implied = all_peeks.subspan(base_count);
  return std::ranges::find(implied, peek) == implied.end();
}

bool HasUncoveredBasePeeks(std::span<const IntegerPeekCompare> all_peeks,
                           size_t base_count, bool has_row_filter) noexcept {
  if (base_count == 0) {
    return false;
  }
  if (!has_row_filter) {
    return true;
  }
  const auto implied = all_peeks.subspan(base_count);
  return std::ranges::any_of(
      all_peeks.first(base_count), [&](const IntegerPeekCompare& peek) {
        return std::ranges::find(implied, peek) == implied.end();
      });
}

bool HasValidLSTablePaxBlock(const LSTableColumnBlock& cb,
                             uint32_t row_count) noexcept {
  if (cb.pax_native != nullptr) {
    return cb.pax_native->type == cb.type &&
           cb.pax_native->total_rows >= row_count;
  }
  const std::span<const uint8_t> raw = cb.pax_native_bytes;
  if (raw.size() < 8 || raw[0] != kPaxNativeWireVersion ||
      static_cast<ValueType>(raw[1]) != cb.type) {
    return false;
  }
  const uint32_t total_rows = static_cast<uint32_t>(raw[4]) |
                              (static_cast<uint32_t>(raw[5]) << 8) |
                              (static_cast<uint32_t>(raw[6]) << 16) |
                              (static_cast<uint32_t>(raw[7]) << 24);
  return total_rows >= row_count;
}

bool HasDirectLSTableIntStorage(const LSTableColumnBlock& cb,
                                size_t needed_rows) noexcept {
  if (cb.int_cells.size() >= needed_rows) {
    return true;
  }
  if (cb.dict != nullptr || cb.pax_native != nullptr ||
      !cb.pax_native_bytes.empty()) {
    return false;
  }
  return (cb.for_width == 0 && cb.has_min_max && cb.min_int == cb.max_int &&
          cb.min_int == cb.for_base) ||
         ((cb.for_width == 1 || cb.for_width == 2 || cb.for_width == 4) &&
          needed_rows <= SIZE_MAX / cb.for_width &&
          cb.for_bytes.size() >= needed_rows * cb.for_width);
}

bool HasDirectLSTableVarcharStorage(const LSTableColumnBlock& cb,
                                    size_t needed_rows) noexcept {
  const bool is_dict_block =
      cb.dict != nullptr &&
      (cb.dict->active || cb.dict->packed_code_bits != 0 ||
       cb.dict->wide_code_bytes != 0);
  if (!is_dict_block) {
    return cb.VarcharEnds().size() >= needed_rows;
  }
  if (cb.is_const_code || cb.dict_codes.size() >= needed_rows) {
    return true;
  }
  return !cb.dict->active && cb.wide_code_count >= needed_rows &&
         cb.wide_code_begin <= cb.dict->DictionaryCodeCount() &&
         cb.dict->DictionaryCodeCount() - cb.wide_code_begin >= needed_rows;
}

template <typename TableSlotFn>
bool ValidateCompositeRuntimeFilters(
    std::span<const CompositeRuntimeFilterEntry> filters,
    const Schema& output_schema, TableSlotFn&& table_slot,
    bool allow_time) noexcept {
  const size_t col_count = output_schema.ColumnCount();
  for (const auto& cf : filters) {
    if (cf.group == nullptr || cf.table_cols.empty() ||
        cf.table_cols.size() != cf.output_cols.size() ||
        cf.table_cols.size() != cf.types.size() ||
        cf.table_cols.size() != cf.case_insensitive.size()) {
      return false;
    }
    for (size_t i = 0; i < cf.table_cols.size(); ++i) {
      const slot_t oc = cf.output_cols[i];
      if (oc >= col_count || cf.table_cols[i] != table_slot(oc)) {
        return false;
      }
      const ValueType t = output_schema.GetColumn(oc).Type();
      const bool type_ok = t == ValueType::kInt64 || t == ValueType::kDate ||
                           t == ValueType::kVarChar ||
                           (allow_time && t == ValueType::kTime);
      if (!type_ok || (cf.types[i] != ValueType::kNull && cf.types[i] != t)) {
        return false;
      }
    }
  }
  return true;
}

void WriteTupleInt64Le(char* dst, int64_t v) noexcept {
  const uint64_t u = static_cast<uint64_t>(v);
  for (size_t i = 0; i < sizeof(uint64_t); ++i) {
    dst[i] = static_cast<char>((u >> (i * 8U)) & 0xFFU);
  }
}

bool HasValidLSTableIntStorage(const LSTableColumnBlock& cb,
                               uint32_t row_count) noexcept {
  if (cb.int_cells.size() >= row_count) {
    return true;
  }
  if (cb.dict == nullptr &&
      ((cb.for_width == 0 && cb.has_min_max && cb.min_int == cb.max_int &&
        cb.min_int == cb.for_base) ||
       ((cb.for_width == 1 || cb.for_width == 2 || cb.for_width == 4) &&
        cb.for_bytes.size() >=
            static_cast<size_t>(row_count) * cb.for_width))) {
    return true;
  }
  return HasValidLSTablePaxBlock(cb, row_count);
}

void FilterLSTableSliceByUncoveredPeeks(
    const LSTablePageBlock& block, uint32_t r0, size_t take,
    std::span<const IntegerPeekCompare> all_peeks, size_t base_count,
    bool has_row_filter, std::vector<uint32_t>* out_sel) {
  out_sel->clear();
  bool first = true;
  for (const IntegerPeekCompare& peek : all_peeks.first(base_count)) {
    if (!IsUncoveredBasePeek(all_peeks, base_count, has_row_filter, peek)) {
      continue;
    }
    const LSTableColumnBlock& cb = block.columns[peek.column];
    if (cb.type == ValueType::kNull) {
      out_sel->clear();
      return;
    }
    const uint8_t* nulls = (cb.has_null && cb.Nulls().size() >= r0 + take)
                               ? (cb.Nulls().data() + r0)
                               : nullptr;
    FilterIndices(take, first, out_sel, [&](size_t r) noexcept {
      return (nulls == nullptr || nulls[r] == 0U) &&
             MatchIntegerCompare(cb.IntAt(r0 + r), peek.op, peek.constant,
                                 cb.is_unsigned);
    });
    first = false;
    if (out_sel->empty()) {
      return;
    }
  }
  if (first) {
    out_sel->resize(take);
    for (size_t i = 0; i < take; ++i) {
      (*out_sel)[i] = static_cast<uint32_t>(i);
    }
  }
}

bool ValidateLSTableColumnStorage(const LSTableColumnBlock& cb,
                                  ValueType expected, uint32_t row_count,
                                  bool strict_dict_bounds) noexcept {
  if (cb.is_unsigned || (cb.has_null && cb.Nulls().size() < row_count)) {
    return false;
  }
  if (cb.type == ValueType::kNull) {
    return cb.has_null;
  }
  if (cb.type != expected) {
    return false;
  }
  if (expected == ValueType::kVarChar) {
    if (strict_dict_bounds) {
      return HasDirectLSTableVarcharStorage(cb, row_count) ||
             HasValidLSTablePaxBlock(cb, row_count);
    }
    const bool has_dict = cb.dict != nullptr &&
                          (cb.dict->active || cb.dict->packed_code_bits != 0 ||
                           cb.dict->wide_code_bytes != 0);
    return has_dict || cb.VarcharEnds().size() >= row_count ||
           HasValidLSTablePaxBlock(cb, row_count);
  }
  if (cb.int_cells.size() >= row_count) {
    return true;
  }
  return expected == ValueType::kDouble
             ? HasValidLSTablePaxBlock(cb, row_count)
             : HasValidLSTableIntStorage(cb, row_count);
}

bool ValidateLSTablePeekColumnStorage(const LSTableColumnBlock& cb,
                                      uint32_t row_count) noexcept {
  if (cb.is_unsigned || (cb.has_null && cb.Nulls().size() < row_count)) {
    return false;
  }
  if (cb.type == ValueType::kNull) {
    return cb.has_null;
  }
  return (cb.type == ValueType::kInt64 || cb.type == ValueType::kDate) &&
         HasValidLSTableIntStorage(cb, row_count);
}

void CopyLSTableColumnBlockShallow(const LSTableColumnBlock& src,
                                   LSTableColumnBlock* dst) noexcept {
  dst->type = src.type;
  dst->is_unsigned = src.is_unsigned;
  dst->decimal_kind = src.decimal_kind;
  dst->decimal_scale = src.decimal_scale;
  dst->has_null = src.has_null;
  dst->has_min_max = src.has_min_max;
  dst->has_double_min_max = src.has_double_min_max;
  dst->has_nan = src.has_nan;
  dst->all_single_byte_varchar = src.all_single_byte_varchar;
  dst->for_width = src.for_width;
  dst->for_base = src.for_base;
  dst->min_int = src.min_int;
  dst->max_int = src.max_int;
  dst->min_double = src.min_double;
  dst->max_double = src.max_double;
  dst->dict = src.dict;
  dst->wide_code_begin = src.wide_code_begin;
  dst->wide_code_count = src.wide_code_count;
  dst->dict_mask = src.dict_mask;
  dst->dict_codes = src.dict_codes;
  dst->int_cells = src.int_cells;
  dst->is_const_code = src.is_const_code;
  dst->has_code_min_max = src.has_code_min_max;
  dst->const_code = src.const_code;
  dst->min_code = src.min_code;
  dst->max_code = src.max_code;
  dst->min_nonzero_code = src.min_nonzero_code;
  dst->for_bytes = src.for_bytes;
  dst->nulls_view = src.Nulls();
  dst->timestamps_view = src.Timestamps();
  dst->decimals128_view = src.Decimals128();
  dst->varchar_bytes_view = src.VarcharBytes();
  dst->varchar_ends_view = src.VarcharEnds();
  dst->pax_native = src.pax_native;
  dst->pax_native_bytes = src.pax_native_bytes;
  dst->pax_scheme = src.pax_scheme;
}

}  // namespace

bool ParallelTableScanSource::CanUseLSTableFastPath(
    const Transaction& txn) const noexcept {
  if (table_ == nullptr || lstable_store_ == nullptr ||
      lstable_store_->blocks.empty() || lstable_store_->has_unsigned_column ||
      !typed_decode_ok_ || lstable_store_->uncommitted_owner_txn != 0 ||
      !lstable_snapshot_.AllVisible(*table_, txn) ||
      SnapshotOf(*lstable_store_) != lstable_snapshot_) {
    return false;
  }
  const size_t n_blocks = lstable_store_->blocks.size();
  auto lazy_column_owner_ok = [&](slot_t tc) noexcept -> bool {
    if (!lstable_store_->ColumnIsLazy(tc)) {
      return true;
    }
    if (tc >= lstable_store_->column_owners.size()) {
      return false;
    }
    const auto& entry = lstable_store_->column_owners[tc];
    if (!entry || entry->is_unsigned || !entry->lazy_state ||
        !entry->lazy_state->backing_tlcs || !entry->lazy_state->lazy_blocks ||
        entry->blocks.size() != n_blocks) {
      return false;
    }
    const TlcsFile& backing = *entry->lazy_state->backing_tlcs;
    return backing.LayoutGeneration() == lstable_snapshot_.generation &&
           backing.FirstPageId() == lstable_snapshot_.first_pid;
  };
  const size_t col_count = output_schema_.ColumnCount();
  if (col_count == 0) {
    return false;
  }
  for (size_t oc = 0; oc < col_count; ++oc) {
    const Column& col = output_schema_.GetColumn(oc);
    const ValueType t = col.Type();
    const slot_t tc = TableColumnSlot(oc);
    if (col.IsUnsigned() || col.IsVector() || col.GetCollation() != 0 ||
        (t != ValueType::kInt64 && t != ValueType::kDate &&
         t != ValueType::kDouble && t != ValueType::kVarChar) ||
        !lstable_store_->HasColumn(tc) || !lazy_column_owner_ok(tc)) {
      return false;
    }
  }
  for (const auto& compare : peek_compares_) {
    if (!lstable_store_->HasColumn(compare.column) ||
        !lazy_column_owner_ok(compare.column)) {
      return false;
    }
  }
  const bool has_uncovered_peeks = HasUncoveredBasePeeks(
      peek_compares_, base_peek_compare_count_, row_filter_ != nullptr);
  if (has_uncovered_peeks) {
    for (const auto& compare :
         std::span(peek_compares_).first(base_peek_compare_count_)) {
      if (IsUncoveredBasePeek(peek_compares_, base_peek_compare_count_,
                              row_filter_ != nullptr, compare) &&
          !IsSimpleCmpOp(compare.op)) {
        return false;
      }
    }
  }
  for (const auto& rf : runtime_filters_) {
    if (rf.group == nullptr || rf.output_col >= col_count ||
        !lstable_store_->HasColumn(rf.table_col) ||
        !lazy_column_owner_ok(rf.table_col) ||
        (rf.type != ValueType::kInt64 && rf.type != ValueType::kDate)) {
      return false;
    }
  }
  for (const auto& vf : varchar_runtime_filters_) {
    if (vf.group == nullptr || vf.output_col >= col_count ||
        !lstable_store_->HasColumn(vf.table_col) ||
        !lazy_column_owner_ok(vf.table_col) ||
        output_schema_.GetColumn(vf.output_col).Type() != ValueType::kVarChar) {
      return false;
    }
  }
  if (!ValidateCompositeRuntimeFilters(
          composite_runtime_filters_, output_schema_,
          [this](slot_t oc) noexcept { return TableColumnSlot(oc); },
          /*allow_time=*/false)) {
    return false;
  }
  for (const LSTablePageBlock& block : lstable_store_->blocks) {
    if (block.row_count == 0) {
      continue;
    }
    if (capture_positions_ && !block.identity_slots &&
        block.slots.size() < block.row_count) {
      return false;
    }
    for (size_t oc = 0; oc < col_count; ++oc) {
      const slot_t tc = TableColumnSlot(oc);
      if (!block.columns.Contains(tc)) {
        return false;
      }
      const LSTableColumnBlock& cb = block.columns[tc];
      const ValueType expected = output_schema_.GetColumn(oc).Type();
      if (lstable_store_->ColumnIsLazy(tc)) {
        if (cb.is_unsigned) {
          return false;
        }
        if (cb.type == ValueType::kNull) {
          if (!cb.has_null) {
            return false;
          }
          continue;
        }
        if (cb.type != expected) {
          return false;
        }
        continue;
      }
      if (!ValidateLSTableColumnStorage(cb, expected, block.row_count,
                                        /*strict_dict_bounds=*/false)) {
        return false;
      }
    }
    if (has_uncovered_peeks) {
      for (const auto& compare :
           std::span(peek_compares_).first(base_peek_compare_count_)) {
        if (!IsUncoveredBasePeek(peek_compares_, base_peek_compare_count_,
                                 row_filter_ != nullptr, compare)) {
          continue;
        }
        if (!block.columns.Contains(compare.column)) {
          return false;
        }
        const LSTableColumnBlock& cb = block.columns[compare.column];
        if (lstable_store_->ColumnIsLazy(compare.column)) {
          if (cb.is_unsigned) {
            return false;
          }
          if (cb.type == ValueType::kNull) {
            if (!cb.has_null) {
              return false;
            }
            continue;
          }
          if (cb.type != ValueType::kInt64 && cb.type != ValueType::kDate) {
            return false;
          }
          continue;
        }
        if (!ValidateLSTablePeekColumnStorage(cb, block.row_count)) {
          return false;
        }
      }
    }
  }
  return true;
}

bool ParallelTableScanSource::CanUseTlcsPinFastPath(
    const TlcsFile& file, const Transaction& txn) const noexcept {
  if (table_ == nullptr || file.BlockCount() == 0 || capture_positions_ ||
      HasUncoveredBasePeeks(peek_compares_, base_peek_compare_count_,
                            row_filter_ != nullptr) ||
      !relational_detail::ColumnarSnapshotGuard{file.LayoutGeneration(),
                                                file.FirstPageId()}
           .AllVisible(*table_, txn)) {
    return false;
  }
  const size_t col_count = output_schema_.ColumnCount();
  if (col_count == 0) {
    return false;
  }
  for (size_t oc = 0; oc < col_count; ++oc) {
    const Column& col = output_schema_.GetColumn(oc);
    const ValueType t = col.Type();
    if (TableColumnSlot(oc) >= file.ColumnCount() || col.IsVector()) {
      return false;
    }
    if (col.IsUnsigned() && t != ValueType::kInt64) {
      return false;
    }
    if (col.GetCollation() != 0 &&
        (t != ValueType::kVarChar ||
         col.GetCollation() >
             static_cast<uint8_t>(Collation::kCaseInsensitive))) {
      return false;
    }
    if (t == ValueType::kNumeric) {
      const LSTableDecimalSpec spec = ClassifyLSTableDecimal(col);
      if (spec.kind != LSTableDecimalKind::kDec64 &&
          spec.kind != LSTableDecimalKind::kDec128) {
        return false;
      }
      continue;
    }
    if (t != ValueType::kInt64 && t != ValueType::kDate &&
        t != ValueType::kTime && t != ValueType::kDouble &&
        t != ValueType::kVarChar && t != ValueType::kBytes &&
        t != ValueType::kTimestamp && t != ValueType::kDatetime) {
      return false;
    }
  }
  if (!ValidateCompositeRuntimeFilters(
          composite_runtime_filters_, output_schema_,
          [this](slot_t oc) noexcept { return TableColumnSlot(oc); },
          /*allow_time=*/true)) {
    return false;
  }
  return true;
}

void ParallelTableScanSource::AttachFiltersToIterator(Iterator* iter) const {
  size_t int_ri = 0;
  for (const auto& rf : runtime_filters_) {
    if (rf.type == ValueType::kDouble) {
      continue;
    }
    if (int_ri == 0) {
      iter->SetRuntimeFilter(rf.group.get(), rf.table_col, rf.type);
    } else {
      iter->AddExtraRuntimeFilter(rf.group.get(), rf.table_col, rf.type);
    }
    ++int_ri;
  }
  const Schema& schema = table_->GetSchema();
  for (const auto& vf : varchar_runtime_filters_) {
    if (vf.table_col < schema.ColumnCount() &&
        schema.GetColumn(vf.table_col).Type() == ValueType::kVarChar) {
      iter->AddVarcharRuntimeFilter(vf.group.get(), vf.table_col);
    }
  }
  for (const auto& cf : composite_runtime_filters_) {
    std::vector<uint8_t> ci_bytes(cf.case_insensitive.begin(),
                                  cf.case_insensitive.end());
    iter->AddCompositeRuntimeFilter(cf.group.get(), cf.table_cols, ci_bytes);
  }
  if (!varchar_peek_compares_.empty()) {
    iter->SetVarcharPeekCompares(&varchar_peek_compares_);
  }
}

namespace {

bool HasMatchingEnforcedFk(const Table& child_table, slot_t child_fk_col,
                           const Table& parent_table,
                           slot_t parent_pk_col) noexcept {
  const Schema& child_schema = child_table.GetSchema();
  const Schema& parent_schema = parent_table.GetSchema();
  if (child_fk_col >= child_schema.ColumnCount() ||
      parent_pk_col >= parent_schema.ColumnCount() ||
      child_table.FirstPageId() == parent_table.FirstPageId()) {
    return false;
  }
  const Column& fk_col = child_schema.GetColumn(child_fk_col);
  const Column& pk_col = parent_schema.GetColumn(parent_pk_col);
  if (!IsParachuteSupportedType(fk_col.Type()) ||
      fk_col.Type() != pk_col.Type() || fk_col.IsBool() != pk_col.IsBool() ||
      fk_col.IsUnsigned() != pk_col.IsUnsigned()) {
    return false;
  }
  const std::string_view parent_name = parent_schema.Name();
  for (const TableForeignKey& fk : child_table.EnforcedForeignKeys()) {
    if (!fk.enforced || fk.child_columns.size() != 1 ||
        fk.parent_columns.size() != 1) {
      continue;
    }
    if (!IdentifierEquals(fk.parent_table, parent_name)) {
      continue;
    }
    if (child_schema.Offset(ColumnName("", fk.child_columns[0])) ==
            static_cast<int>(child_fk_col) &&
        parent_schema.Offset(ColumnName("", fk.parent_columns[0])) ==
            static_cast<int>(parent_pk_col)) {
      return true;
    }
  }
  return false;
}

bool FilterMayPruneParachute(const ParachuteCompiledFilter& cf) noexcept {
  if (cf.impossible) {
    return true;
  }
  for (uint64_t word : cf.allow_codes) {
    if (word != UINT64_MAX) {
      return true;
    }
  }
  return false;
}

bool IntersectSortedSelection(std::vector<uint32_t>* a,
                              const std::vector<uint32_t>& b,
                              std::vector<uint32_t>* scratch) noexcept {
  const Status st = RunAllocSafe(
      [&]() {
        scratch->clear();
        scratch->reserve(std::min(a->size(), b.size()));
        size_t i = 0;
        size_t j = 0;
        while (i < a->size() && j < b.size()) {
          if ((*a)[i] < b[j]) {
            ++i;
          } else if (b[j] < (*a)[i]) {
            ++j;
          } else {
            scratch->push_back((*a)[i]);
            ++i;
            ++j;
          }
        }
        a->swap(*scratch);
      },
      "parachute selection intersect alloc failed");
  return st.ok();
}

}  // namespace

void ParallelTableScanSource::AddParachuteFilterSpec(ParachuteScanSpec spec) {
  if (spec.parent_table == nullptr || spec.parent_first_pid == 0 ||
      spec.predicates.empty()) {
    return;
  }
  auto append_unique = [](std::vector<ParachutePredicate>* dst,
                          const std::vector<ParachutePredicate>& src) {
    for (const ParachutePredicate& p : src) {
      const bool exists =
          std::ranges::any_of(*dst, [&](const ParachutePredicate& q) {
            return q.kind == p.kind && q.op == p.op && q.value == p.value &&
                   q.is_unsigned == p.is_unsigned;
          });
      if (!exists) {
        dst->push_back(p);
      }
    }
  };
  for (auto& existing : parachute_specs_) {
    if (existing.child_fk_col == spec.child_fk_col &&
        existing.parent_table == spec.parent_table &&
        existing.parent_first_pid == spec.parent_first_pid &&
        existing.parent_pk_col == spec.parent_pk_col &&
        existing.parent_attr_col == spec.parent_attr_col &&
        existing.fk_is_unsigned == spec.fk_is_unsigned &&
        existing.pk_is_unsigned == spec.pk_is_unsigned &&
        existing.attr_is_unsigned == spec.attr_is_unsigned) {
      append_unique(&existing.predicates, spec.predicates);
      return;
    }
  }
  std::vector<ParachutePredicate> dedup;
  append_unique(&dedup, spec.predicates);
  spec.predicates = std::move(dedup);
  parachute_specs_.push_back(std::move(spec));
}

void ParallelTableScanSource::ClearActiveParachuteState() noexcept {
  parachute_filter_ptrs_.clear();
  active_parachute_filters_.clear();
  parachute_block_row_offsets_.clear();
  parachute_index_.reset();
  parachute_charge_.ReleaseAll();
  parachute_tlcs_pid_ = 0;
  parachute_tlcs_gen_ = 0;
  parachute_total_rows_ = 0;
  parachute_has_row_codes_ = false;
  parachute_active_ = false;
  parachute_blocks_skipped_.store(0, std::memory_order_relaxed);
  parachute_rows_skipped_.store(0, std::memory_order_relaxed);
}

Status ParallelTableScanSource::PrepareParachute(Transaction& txn) {
  ClearActiveParachuteState();
  if (parachute_specs_.empty() || table_ == nullptr ||
      !relational_detail::ColumnarSnapshotGuard::Clean(txn)) {
    return Status::kSuccess;
  }
  if (row_filter_ != nullptr &&
      !HasNonThrowingResiduals(row_filter_.get(), output_schema_)) {
    return Status::kSuccess;
  }
  const std::shared_ptr<const TlcsFile> tlcs = table_->GetBackingTlcsStore();
  if (tlcs == nullptr || tlcs->BlockCount() == 0 ||
      !tlcs->HasAuxSection(TlcsFile::kAuxTagParachute)) {
    return Status::kSuccess;
  }
  const uint64_t tlcs_gen = tlcs->LayoutGeneration();
  const page_id_t tlcs_pid = tlcs->FirstPageId();
  if (tlcs_gen == 0 ||
      !relational_detail::ColumnarSnapshotGuard{tlcs_gen, tlcs_pid}.AllVisible(
          *table_, txn)) {
    return Status::kSuccess;
  }
  const auto idx_or = tlcs->GetOrDecodeParachute();
  if (!idx_or.HasValue()) {
    if (idx_or.GetStatus().GetCode() == StatusCode::kQueryCanceled) {
      return idx_or.GetStatus();
    }
    return Status::kSuccess;
  }
  std::shared_ptr<const ParachuteIndex> index_ptr = idx_or.Value();
  if (index_ptr == nullptr) {
    return Status::kSuccess;
  }
  const uint32_t block_count = tlcs->BlockCount();
  const uint64_t total_rows = tlcs->TotalRows();
  constexpr size_t kMaxOffsetCount =
      std::numeric_limits<size_t>::max() / sizeof(uint64_t);
  if (static_cast<size_t>(block_count) >= kMaxOffsetCount) {
    return Status::kSuccess;
  }
  const size_t offset_bytes =
      (static_cast<size_t>(block_count) + 1) * sizeof(uint64_t);
  ProcessMemoryCharge charge(MemoryPoolKind::kColumnar);
  if (!charge.TryAdd(offset_bytes)) {
    return Status::kSuccess;
  }
  std::vector<uint64_t> offsets;
  const Status off_st = RunAllocSafe(
      [&]() {
        offsets.reserve(static_cast<size_t>(block_count) + 1);
        offsets.push_back(0);
      },
      "parachute block offsets alloc failed");
  if (!off_st.ok()) {
    return Status::kSuccess;
  }
  uint64_t running = 0;
  for (uint32_t b = 0; b < block_count; ++b) {
    const StatusOr<uint32_t> rc_or = tlcs->BlockRowCount(b);
    if (!rc_or.HasValue() || running > UINT64_MAX - rc_or.Value()) {
      return Status::kSuccess;
    }
    running += rc_or.Value();
    offsets.push_back(running);
  }
  if (running != total_rows) {
    return Status::kSuccess;
  }
  const Schema& child_schema = table_->GetSchema();
  std::vector<ActiveParachuteFilter> active;
  for (const ParachuteScanSpec& spec : parachute_specs_) {
    if (spec.parent_table == nullptr || spec.parent_first_pid == 0 ||
        spec.predicates.empty()) {
      continue;
    }
    const Schema& parent_schema = spec.parent_table->GetSchema();
    if (spec.child_fk_col >= child_schema.ColumnCount() ||
        spec.parent_pk_col >= parent_schema.ColumnCount() ||
        spec.parent_attr_col >= parent_schema.ColumnCount()) {
      continue;
    }
    if (spec.parent_table->FirstPageId() != spec.parent_first_pid) {
      continue;
    }
    const Column& fk_col = child_schema.GetColumn(spec.child_fk_col);
    const Column& pk_col = parent_schema.GetColumn(spec.parent_pk_col);
    const Column& attr_col = parent_schema.GetColumn(spec.parent_attr_col);
    if (!IsParachuteSupportedType(attr_col.Type()) ||
        fk_col.IsUnsigned() != spec.fk_is_unsigned ||
        pk_col.IsUnsigned() != spec.pk_is_unsigned ||
        attr_col.IsUnsigned() != spec.attr_is_unsigned) {
      continue;
    }
    if (!HasMatchingEnforcedFk(*table_, spec.child_fk_col, *spec.parent_table,
                               spec.parent_pk_col)) {
      continue;
    }
    const ParachuteEntry* entry =
        index_ptr->FindEntry(spec.child_fk_col, spec.parent_first_pid,
                             spec.parent_pk_col, spec.parent_attr_col);
    if (entry == nullptr || entry->fk_is_unsigned != spec.fk_is_unsigned ||
        entry->is_unsigned != spec.attr_is_unsigned ||
        entry->parent_layout_generation == 0) {
      continue;
    }
    if (!relational_detail::ColumnarSnapshotGuard{
            entry->parent_layout_generation, entry->parent_first_pid}
             .AllVisible(*spec.parent_table, txn)) {
      continue;
    }
    ParachuteCompiledFilter cf =
        ParachuteCompiledFilter::Compile(*entry, spec.predicates);
    if (!FilterMayPruneParachute(cf)) {
      continue;
    }
    const auto entry_idx =
        static_cast<size_t>(entry - index_ptr->entries.data());
    const Status act_st = RunAllocSafe(
        [&]() {
          active.push_back(ActiveParachuteFilter{
              .entry_idx = entry_idx,
              .parent_table = spec.parent_table,
              .parent_first_pid = entry->parent_first_pid,
              .parent_layout_generation = entry->parent_layout_generation,
              .filter = std::move(cf),
          });
        },
        "parachute active filter alloc failed");
    if (!act_st.ok()) {
      return Status::kSuccess;
    }
  }
  if (active.empty()) {
    return Status::kSuccess;
  }
  std::vector<std::pair<const ParachuteEntry*, const ParachuteCompiledFilter*>>
      ptrs;
  const Status ptr_st = RunAllocSafe(
      [&]() {
        ptrs.reserve(active.size());
        for (const auto& af : active) {
          const ParachuteEntry& e = index_ptr->entries[af.entry_idx];
          if (e.has_row_codes) {
            ptrs.emplace_back(&e, &af.filter);
          }
        }
      },
      "parachute filter ptrs alloc failed");
  if (!ptr_st.ok()) {
    return Status::kSuccess;
  }
  parachute_index_ = std::move(index_ptr);
  parachute_charge_ = std::move(charge);
  parachute_block_row_offsets_ = std::move(offsets);
  active_parachute_filters_ = std::move(active);
  parachute_filter_ptrs_ = std::move(ptrs);
  parachute_tlcs_pid_ = tlcs_pid;
  parachute_tlcs_gen_ = tlcs_gen;
  parachute_total_rows_ = total_rows;
  parachute_has_row_codes_ = !parachute_filter_ptrs_.empty();
  parachute_active_ = true;
  return Status::kSuccess;
}

bool ParallelTableScanSource::ParachuteParentsStillVisible(
    const Transaction& txn) const noexcept {
  if (!parachute_active_) {
    return false;
  }
  for (const ActiveParachuteFilter& af : active_parachute_filters_) {
    if (af.parent_table == nullptr ||
        !relational_detail::ColumnarSnapshotGuard{af.parent_layout_generation,
                                                  af.parent_first_pid}
             .AllVisible(*af.parent_table, txn)) {
      return false;
    }
  }
  return true;
}

bool ParallelTableScanSource::ParachuteRejectsBlock(
    uint32_t block_idx) const noexcept {
  if (!parachute_active_ || parachute_index_ == nullptr ||
      block_idx >= parachute_index_->block_count) {
    return false;
  }
  for (const ActiveParachuteFilter& af : active_parachute_filters_) {
    const ParachuteEntry& entry = parachute_index_->entries[af.entry_idx];
    if (!af.filter.MayMatchBlock(entry, block_idx)) {
      return true;
    }
  }
  return false;
}

bool ParallelTableScanSource::ValidateParachuteForLSTable() const noexcept {
  if (!parachute_active_ || parachute_index_ == nullptr ||
      lstable_store_ == nullptr ||
      lstable_snapshot_.first_pid != parachute_tlcs_pid_ ||
      lstable_snapshot_.generation != parachute_tlcs_gen_ ||
      lstable_store_->blocks.size() != parachute_index_->block_count ||
      parachute_block_row_offsets_.size() !=
          lstable_store_->blocks.size() + 1) {
    return false;
  }
  for (size_t b = 0; b < lstable_store_->blocks.size(); ++b) {
    const uint64_t expected_rows =
        parachute_block_row_offsets_[b + 1] - parachute_block_row_offsets_[b];
    if (lstable_store_->blocks[b].row_count != expected_rows) {
      return false;
    }
  }
  return true;
}

bool ParallelTableScanSource::ValidateParachuteForTlcs(
    const TlcsFile& file) const noexcept {
  return parachute_active_ && parachute_index_ != nullptr &&
         file.FirstPageId() == parachute_tlcs_pid_ &&
         file.LayoutGeneration() == parachute_tlcs_gen_ &&
         file.BlockCount() == parachute_index_->block_count &&
         file.TotalRows() == parachute_total_rows_;
}

Status ParallelTableScanSource::OpenParallel(PipelineContext* ctx,
                                             size_t worker_count) {
  // A scheduling probe may have omitted all morsels on a negative lookup.
  // Rebuild if Open no longer has that visibility proof.
  if (rejected_by_membership_) morsels_built_ = false;
  lstable_store_.reset();
  next_tlcs_morsel_.store(0, std::memory_order_relaxed);
  tlcs_slices_per_block_ = 1;
  lstable_dict_ids_.clear();
  tlcs_dict_ids_.clear();
  rejected_by_membership_ = false;
  use_full_scan_tlcs_ = false;
  lstable_fast_path_ = false;
  tlcs_pin_fast_path_ = false;
  used_search_index_ = false;
  std::vector<RowPosition>().swap(search_positions_);
  search_positions_charge_.reset();
  next_lstable_block_.store(0, std::memory_order_relaxed);
  encoded_rf_fused_batches_.store(0, std::memory_order_relaxed);
  encoded_active_mask_batches_.store(0, std::memory_order_relaxed);
  stage_jit_enabled_ = row_filter_batch_
                           ? row_filter_batch_->stage_jit_enabled
                           : !platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT");
  lstable_snapshot_ = {};
  ClearActiveParachuteState();
  if (ctx != nullptr && ctx->txn != nullptr && !search_hint_.has_value()) {
    RETURN_IF_FAIL(PrepareParachute(ctx->txn->txn_));
  }
  if (search_hint_.has_value() && table_ != nullptr && ctx != nullptr &&
      ctx->txn != nullptr &&
      search_hint_->index_pos < table_->SearchIndexCount() &&
      !::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_SEARCH_INDEX")) {
    const Index& sidx = table_->GetSearchIndex(search_hint_->index_pos);
    auto idx_guard = ctx->txn->txn_.AcquireIndexReadGuard(sidx.Root());
    if (!ctx->txn->txn_.IndexKeysMayBeStale(sidx.Root())) {
      constexpr size_t kLikeCandidateShare = 4;
      const size_t approx_rows = estimated_rows_.value_or(0);
      const size_t budget =
          !search_hint_->exact && approx_rows != 0
              ? std::max<size_t>(approx_rows / kLikeCandidateShare * 4, 4096)
              : std::max<size_t>(size_t{1} << 16, approx_rows);
      ASSIGN_OR_RETURN(SearchCandidates, candidates,
                       CollectSearchCandidates(ctx->txn->txn_, sidx,
                                               search_hint_->query, budget));
      if (!search_hint_->exact && approx_rows != 0 &&
          candidates.positions.size() * kLikeCandidateShare > approx_rows) {
        candidates.over_budget = true;
      }
      if (!candidates.over_budget) {
        const size_t pos_bytes =
            candidates.positions.size() > SIZE_MAX / sizeof(RowPosition)
                ? SIZE_MAX
                : candidates.positions.size() * sizeof(RowPosition);
        if (pos_bytes > 0) {
          QueryMemoryGrant::LocalBatchCache charge(&ctx->grant, 0);
          if (!charge.Reserve(pos_bytes)) {
            candidates.over_budget = true;
          } else {
            search_positions_charge_.emplace(std::move(charge));
          }
        }
      }
      if (!candidates.over_budget) {
        search_positions_ = std::move(candidates.positions);
        used_search_index_ = true;
        active_workers_ = std::max<size_t>(1, worker_count);
        workers_.clear();
        workers_.resize(active_workers_);
        opened_ = true;
        return Status::kSuccess;
      }
    }
  }
  if (!parachute_active_ && worker_count <= 1 && table_ != nullptr &&
      ctx != nullptr && ctx->txn != nullptr &&
      table_->GetBackingTlcsStore() != nullptr &&
      (!runtime_filters_.empty() || !composite_runtime_filters_.empty()) &&
      row_filter_ == nullptr) {
    if (const auto rows =
            relational_detail::SnapshotRowCount(*table_, ctx->txn->txn_);
        rows && *rows < 65536) {
      TableScanOptions opts;
      opts.projection = projection_;
      opts.peek_compares = peek_compares_.empty() ? nullptr : &peek_compares_;
      opts.typed_batches_only = false;
      opts.grant = &ctx->grant;
      active_workers_ = 1;
      workers_.clear();
      workers_.resize(1);
      Iterator& it =
          workers_[0].iter.emplace(table_->BeginFullScan(ctx->txn->txn_, opts));
      AttachFiltersToIterator(&it);
      use_full_scan_tlcs_ = true;
      opened_ = true;
      return Status::kSuccess;
    }
  }
  if (ctx != nullptr && ctx->txn != nullptr) {
    PrepareLSTableStore(ctx->txn->txn_);
  }
  RETURN_IF_FAIL(PrepareMorsels(ctx));
  active_workers_ = std::max<size_t>(1, worker_count);
  workers_.clear();
  workers_.resize(active_workers_);
  for (size_t w = 0; w < active_workers_; ++w) {
    workers_[w].next_morsel = w;
  }
  if (!rejected_by_membership_ && CanUseLSTableFastPath(ctx->txn->txn_)) {
    lstable_snapshot_ts_ = ctx->txn->txn_.SnapshotTimestamp();
    lstable_fast_path_ = true;
    if (parachute_active_ && !ValidateParachuteForLSTable()) {
      ClearActiveParachuteState();
    }
  } else if (!rejected_by_membership_ && morsel_tlcs_ != nullptr &&
             CanUseTlcsPinFastPath(*morsel_tlcs_, ctx->txn->txn_)) {
    tlcs_pin_fast_path_ = true;
    next_tlcs_morsel_.store(0, std::memory_order_relaxed);
    const uint32_t total_blocks = morsel_tlcs_->BlockCount();
    if (active_workers_ > 1 && total_blocks > 0 &&
        total_blocks < active_workers_ * 8 &&
        morsel_tlcs_->TotalRows() > kDefaultVectorSize) {
      const size_t target = active_workers_ * 8;
      tlcs_slices_per_block_ = static_cast<uint32_t>(
          std::clamp<size_t>((target + total_blocks - 1) / total_blocks, 1, 8));
    } else {
      tlcs_slices_per_block_ = 1;
    }
    const size_t ncols = table_->GetSchema().ColumnCount();
    RETURN_IF_FAIL(RunAllocSafe([&]() { tlcs_dict_ids_.resize(ncols); },
                                "tlcs dict ids alloc failed"));
    for (size_t c = 0; c < ncols; ++c) {
      const uint64_t persisted =
          c < morsel_tlcs_->ColumnCount()
              ? morsel_tlcs_->Dictionary(static_cast<slot_t>(c)).dict_id
              : 0;
      tlcs_dict_ids_[c] = persisted != 0 ? persisted : NextTileDictId();
    }
    if (parachute_active_ && !ValidateParachuteForTlcs(*morsel_tlcs_)) {
      ClearActiveParachuteState();
    }
  } else if (parachute_active_) {
    ClearActiveParachuteState();
  }
  if (parachute_active_) {
    NoteRuntimeFilterAttached();
  }
  opened_ = true;
  return Status::kSuccess;
}

Status ParallelTableScanSource::Reset(PipelineContext* ctx) {
  (void)ctx;
  workers_.clear();
  morsels_.clear();
  morsel_store_.reset();
  morsel_tlcs_.reset();
  lstable_slices_.clear();
  lstable_dict_ids_.clear();
  tlcs_dict_ids_.clear();
  lstable_store_.reset();
  next_tlcs_morsel_.store(0, std::memory_order_relaxed);
  tlcs_slices_per_block_ = 1;
  table_lease_.reset();
  lease_owner_ = TableLease::kInvalidOwner;
  morsels_built_ = false;
  rejected_by_membership_ = false;
  use_full_scan_tlcs_ = false;
  lstable_fast_path_ = false;
  tlcs_pin_fast_path_ = false;
  used_search_index_ = false;
  std::vector<RowPosition>().swap(search_positions_);
  search_positions_charge_.reset();
  next_lstable_block_.store(0, std::memory_order_relaxed);
  encoded_rf_fused_batches_.store(0, std::memory_order_relaxed);
  encoded_active_mask_batches_.store(0, std::memory_order_relaxed);
  stage_jit_enabled_ = row_filter_batch_
                           ? row_filter_batch_->stage_jit_enabled
                           : !platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT");
  lstable_snapshot_ = {};
  ClearActiveParachuteState();
  morsel_status_ = Status::kSuccess;
  opened_ = false;
  active_workers_ = 1;
  NoteObservedReset();
  return Status::kSuccess;
}

namespace {

void UpdateIntZoneMap(ZoneMap* zone, ValueType type, bool is_unsigned,
                      const int64_t* values, const uint8_t* nulls,
                      size_t count) {
  if (zone == nullptr || count == 0) {
    return;
  }
  if (is_unsigned && type == ValueType::kInt64) {
    size_t null_cnt = 0;
    for (size_t i = 0; i < count; ++i) {
      if (nulls != nullptr && nulls[i] != 0U) {
        ++null_cnt;
      } else {
        zone->Add(Value(values[i]).WithUnsigned());
      }
    }
    if (null_cnt > 0) {
      zone->AddNulls(null_cnt);
    }
    return;
  }
  if (nulls == nullptr) {
    int64_t mn = values[0];
    int64_t mx = values[0];
    for (size_t i = 1; i < count; ++i) {
      mn = std::min(mn, values[i]);
      mx = std::max(mx, values[i]);
    }
    if (type == ValueType::kDate) {
      zone->AddDateRange(mn, mx, count);
    } else {
      zone->AddIntRange(mn, mx, count);
    }
    return;
  }
  int64_t mn = std::numeric_limits<int64_t>::max();
  int64_t mx = std::numeric_limits<int64_t>::min();
  size_t null_cnt = 0;
  size_t non_null = 0;
  for (size_t i = 0; i < count; ++i) {
    if (nulls[i] != 0U) {
      ++null_cnt;
    } else {
      mn = std::min(mn, values[i]);
      mx = std::max(mx, values[i]);
      ++non_null;
    }
  }
  if (null_cnt > 0) {
    zone->AddNulls(null_cnt);
  }
  if (non_null > 0) {
    if (type == ValueType::kDate) {
      zone->AddDateRange(mn, mx, non_null);
    } else {
      zone->AddIntRange(mn, mx, non_null);
    }
  }
}

void UpdateDoubleZoneMap(ZoneMap* zone, const double* values,
                         const uint8_t* nulls, size_t count) {
  if (zone == nullptr || count == 0) {
    return;
  }
  if (nulls == nullptr) {
    double mn = std::numeric_limits<double>::infinity();
    double mx = -std::numeric_limits<double>::infinity();
    uint32_t saw_nan = 0U;
    for (size_t i = 0; i < count; ++i) {
      const double v = values[i];
      saw_nan |= static_cast<uint32_t>(v != v);
      mn = (v < mn) ? v : mn;
      mx = (v > mx) ? v : mx;
    }
    zone->AddDoubleRange(mn, mx, mn <= mx, saw_nan != 0U, count);
    return;
  }
  double mn = std::numeric_limits<double>::infinity();
  double mx = -std::numeric_limits<double>::infinity();
  bool has_bounds = false;
  bool saw_nan = false;
  size_t null_cnt = 0;
  size_t non_null = 0;
  for (size_t i = 0; i < count; ++i) {
    if (nulls != nullptr && nulls[i] != 0U) {
      ++null_cnt;
    } else {
      const double v = values[i];
      if (std::isnan(v)) {
        saw_nan = true;
      } else {
        if (!has_bounds) {
          mn = mx = v;
          has_bounds = true;
        } else {
          if (v < mn) mn = v;
          if (v > mx) mx = v;
        }
      }
      ++non_null;
    }
  }
  if (null_cnt > 0) {
    zone->AddNulls(null_cnt);
  }
  if (non_null > 0) {
    zone->AddDoubleRange(mn, mx, has_bounds, saw_nan, non_null);
  }
}

Status PreserveMonotoneZoneMaps(const TileView& src,
                                std::span<const size_t> col_map,
                                TileArena& arena, TileView* dst) {
  if (!TileHasZoneMaps(src) || dst == nullptr || dst->Empty()) {
    return Status::kSuccess;
  }
  const size_t out_cols = dst->ColumnCount();
  std::vector<const ZoneMap*> out_zms(out_cols, nullptr);
  bool any_zm = false;
  for (size_t c = 0; c < out_cols; ++c) {
    const size_t sc = col_map.empty() ? c : col_map[c];
    if (sc >= src.ColumnCount()) continue;
    const ZoneMap* zm = src.ZoneMapAt(sc);
    if (!zm || !zm->EnvelopeTrusted() || zm->ValueCount() == 0 ||
        !zm->Minimum() || !zm->Maximum() ||
        zm->Minimum()->type != zm->Maximum()->type) {
      continue;
    }
    const ValueType vt = zm->Minimum()->type;
    if (vt == ValueType::kInt64 || vt == ValueType::kDate ||
        vt == ValueType::kTime) {
      if (zm->Minimum()->IsUnsigned() || zm->Maximum()->IsUnsigned()) continue;
    } else if (vt == ValueType::kDouble) {
      if (zm->HasNan() || !std::isfinite(zm->Minimum()->value.double_value) ||
          !std::isfinite(zm->Maximum()->value.double_value)) {
        continue;
      }
    } else {
      continue;
    }
    const TileColumnView& dcol = dst->Col(c);
    const size_t n = dst->PhysicalSize();
    const size_t out_nulls = (zm->NullCount() == 0 || !dcol.HasNulls())
                                 ? 0U
                                 : std::min<size_t>(dcol.null_count, n);
    const size_t out_vals = n - out_nulls;
    ASSIGN_OR_RETURN(ZoneMap*, oz, arena.AllocZoneMaps(1));
    if (out_nulls > 0) oz->AddNulls(out_nulls);
    if (out_vals > 0) {
      if (vt == ValueType::kDate) {
        oz->AddDateRange(zm->Minimum()->value.int_value,
                         zm->Maximum()->value.int_value, out_vals);
      } else if (vt == ValueType::kDouble) {
        oz->AddDoubleRange(zm->Minimum()->value.double_value,
                           zm->Maximum()->value.double_value,
                           /*has_bounds=*/true, /*saw_nan=*/false, out_vals);
      } else {
        oz->AddIntRange(zm->Minimum()->value.int_value,
                        zm->Maximum()->value.int_value, out_vals);
      }
    }
    out_zms[c] = oz;
    any_zm = true;
  }
  if (any_zm) {
    dst->SetZoneMaps(std::move(out_zms));
  }
  return Status::kSuccess;
}

Status AttachNumericZoneMaps(TileArena& arena, TileView* tile) {
  if (tile == nullptr || tile->PhysicalSize() == 0 || TileHasZoneMaps(*tile)) {
    return Status::kSuccess;
  }
  const uint32_t phys_n = tile->PhysicalSize();
  const size_t ncols = tile->ColumnCount();
  std::vector<const ZoneMap*> zms(ncols, nullptr);
  bool any_zm = false;
  for (size_t c = 0; c < ncols; ++c) {
    const TileColumnView& col = tile->Col(c);
    if (col.encoding != TileEncoding::kFlat || col.data == nullptr) continue;
    const ValueType vt = col.logical_type;
    const bool is_int = (vt == ValueType::kInt64 || vt == ValueType::kDate ||
                         vt == ValueType::kTime) &&
                        !col.IsUnsigned() &&
                        col.phys_type.kind == PhysTypeKind::kI64;
    const bool is_dbl =
        (vt == ValueType::kDouble && col.phys_type.kind == PhysTypeKind::kF64);
    if (!is_int && !is_dbl) continue;
    ASSIGN_OR_RETURN(ZoneMap*, oz, arena.AllocZoneMaps(1));
    const bool has_nulls = col.HasNulls();
    if (is_int) {
      const auto* vals = col.As<int64_t>();
      int64_t mn = std::numeric_limits<int64_t>::max();
      int64_t mx = std::numeric_limits<int64_t>::min();
      size_t null_cnt = 0;
      size_t non_null = 0;
      for (uint32_t r = 0; r < phys_n; ++r) {
        if (has_nulls && col.IsNullPhysical(r)) {
          ++null_cnt;
        } else {
          mn = std::min(mn, vals[r]);
          mx = std::max(mx, vals[r]);
          ++non_null;
        }
      }
      if (null_cnt > 0) oz->AddNulls(null_cnt);
      if (non_null > 0) {
        if (vt == ValueType::kDate) {
          oz->AddDateRange(mn, mx, non_null);
        } else {
          oz->AddIntRange(mn, mx, non_null);
        }
      }
    } else {
      const auto* vals = col.As<double>();
      double mn = std::numeric_limits<double>::infinity();
      double mx = -std::numeric_limits<double>::infinity();
      bool has_bounds = false;
      bool saw_nan = false;
      size_t null_cnt = 0;
      size_t non_null = 0;
      for (uint32_t r = 0; r < phys_n; ++r) {
        if (has_nulls && col.IsNullPhysical(r)) {
          ++null_cnt;
        } else {
          const double v = vals[r];
          if (std::isnan(v)) {
            saw_nan = true;
          } else if (!has_bounds) {
            mn = mx = v;
            has_bounds = true;
          } else {
            if (v < mn) mn = v;
            if (v > mx) mx = v;
          }
          ++non_null;
        }
      }
      if (null_cnt > 0) oz->AddNulls(null_cnt);
      if (non_null > 0) {
        oz->AddDoubleRange(mn, mx, has_bounds, saw_nan, non_null);
      }
    }
    zms[c] = oz;
    any_zm = true;
  }
  if (any_zm) {
    tile->SetZoneMaps(std::move(zms));
  }
  return Status::kSuccess;
}

[[nodiscard]] bool CopyValidatedDictCodesNoNulls(const uint8_t* src,
                                                 uint8_t* dst,
                                                 uint32_t dict_size,
                                                 uint8_t code_bytes,
                                                 size_t count) noexcept {
  if (code_bytes == 1U) {
    if (dict_size < 256U) {
      uint8_t max_code = 0;
      for (size_t i = 0; i < count; ++i) {
        max_code = std::max(max_code, src[i]);
      }
      if (max_code >= dict_size) {
        return false;
      }
    }
    std::memcpy(dst, src, count);
    return true;
  }
  if (code_bytes == 2U) {
    if (dict_size < 65536U) {
      uint16_t max_code = 0;
      for (size_t i = 0; i < count; ++i) {
        uint16_t v = 0;
        std::memcpy(&v, src + (i * 2), sizeof(v));
        max_code = std::max(max_code, v);
      }
      if (max_code >= dict_size) {
        return false;
      }
    }
    std::memcpy(dst, src, count * 2);
    return true;
  }
  uint32_t max_code = 0;
  for (size_t i = 0; i < count; ++i) {
    uint32_t v = 0;
    std::memcpy(&v, src + (i * 4), sizeof(v));
    max_code = std::max(max_code, v);
  }
  if (max_code >= dict_size) {
    return false;
  }
  std::memcpy(dst, src, count * 4);
  return true;
}

struct ScanIntEnvelope {
  bool valid{false};
  int64_t min_v{0};
  int64_t max_v{0};
};

struct ScanDoubleEnvelope {
  bool valid{false};
  bool has_bounds{false};
  bool has_nan{false};
  double min_v{0.0};
  double max_v{0.0};
};

}  // namespace

struct ParallelTableScanSource::ScanTileWriter {
  using IntEnvelope = ScanIntEnvelope;
  using DoubleEnvelope = ScanDoubleEnvelope;
  struct Col {
    ValueType type{ValueType::kNull};
    PhysType phys_type{};
    Collation collation{Collation::kNone};
    bool is_bool{false};
    bool is_unsigned{false};
    bool is_heterogeneous{false};
    bool has_mixed_collation{false};
    bool is_json{false};
    bool want_zone{false};
    uint32_t null_count{0};
    TileColumnWriter writer;
    uint64_t* extra_null_bm{nullptr};
    ZoneMap* zone{nullptr};
    const LSTableColumnDictionary* dict{nullptr};
    uint8_t* dict_codes{nullptr};
    uint64_t* dict_null_bm{nullptr};
    StringSlice* dict_slices{nullptr};
    uint32_t dict_size{0};
    uint8_t dict_code_bytes{1};
    uint64_t dict_id{0};
    uint64_t dict_gen{0};
    bool dict_ordered{false};
    bool dict_ascii_only{false};
    int64_t* rle_vals{nullptr};
    uint32_t* rle_ends{nullptr};
    uint32_t rle_count{0};
    uint64_t rle_run_id{0};
    bool has_for_bp{false};
    const uint8_t* for_bp_data{nullptr};
    uint64_t* for_bp_null_bm{nullptr};
    TileForBpMeta for_bp_meta{};
    uint32_t for_bp_align{1};
    uint32_t for_bp_tail_pad{0};
    bool has_borrowed_flat{false};
    const void* borrowed_flat_data{nullptr};
    uint32_t borrowed_flat_align{1};
    uint32_t borrowed_flat_tail_pad{0};
  };

  [[nodiscard]] static uint64_t* WriterNullBitmap(const Col& c) noexcept {
    return c.writer.NullBitmap() != nullptr ? c.writer.NullBitmap()
                                            : c.extra_null_bm;
  }

  void Init(TileArena& arena, const Schema& schema, uint32_t cap,
            bool keep_positions) {
    arena_ = &arena;
    mark_ = arena.Mark();
    cols_.clear();
    cols_.reserve(schema.ColumnCount());
    pins_.clear();
    for (size_t i = 0; i < schema.ColumnCount(); ++i) {
      const Column& sc = schema.GetColumn(i);
      const ValueType t = sc.Type();
      const bool is_u = (t == ValueType::kInt64) && sc.IsUnsigned();
      Col c;
      c.type = t;
      c.phys_type = PhysType::FromLogical(t, is_u);
      c.collation = static_cast<Collation>(sc.GetCollation());
      c.is_bool = (t == ValueType::kInt64) && sc.IsBool();
      c.is_unsigned = is_u;
      c.want_zone = (t == ValueType::kInt64 || t == ValueType::kDate ||
                     t == ValueType::kDouble);
      cols_.push_back(std::move(c));
    }
    positions_ = nullptr;
    rows_ = 0;
    cap_ = cap;
    keep_positions_ = keep_positions;
    active_ = true;
  }

  [[nodiscard]] bool Active() const noexcept { return active_; }
  [[nodiscard]] bool Empty() const noexcept { return rows_ == 0; }
  [[nodiscard]] uint32_t Size() const noexcept { return rows_; }

  [[nodiscard]] Status EnsureWriter(Col& c, bool need_null_bm = true) {
    if (c.writer.Active()) {
      if (need_null_bm && WriterNullBitmap(c) == nullptr) {
        ASSIGN_OR_RETURN(uint64_t*, bm,
                         arena_->AllocNullBitmap(cap_, /*zero_init=*/true));
        c.extra_null_bm = bm;
      }
      return Status::kSuccess;
    }
    const bool prior_needs_null =
        (rows_ > 0) &&
        ((c.dict != nullptr || c.dict_slices != nullptr)
             ? (c.dict_null_bm != nullptr)
             : (c.rle_count > 0 ? false
                                : (c.has_for_bp ? (c.null_count > 0)
                                                : !c.has_borrowed_flat)));
    const bool alloc_null = need_null_bm || prior_needs_null;
    TileColumnWriter::Options opts;
    opts.collation = c.collation;
    opts.is_bool = c.is_bool;
    opts.zero_null_bitmap = alloc_null;
    ASSIGN_OR_RETURN(TileColumnWriter, w,
                     TileColumnWriter::BeginFlat(*arena_, c.type, c.phys_type,
                                                 cap_, alloc_null, opts));
    if (c.dict != nullptr || c.dict_slices != nullptr) {
      StringSlice* dst = w.DataAs<StringSlice>();
      uint64_t* dst_bm = w.NullBitmap();
      for (uint32_t r = 0; r < rows_; ++r) {
        if (c.dict_null_bm != nullptr &&
            tile_detail::TestNullBit(c.dict_null_bm, r)) {
          tile_detail::SetNullBit(dst_bm, r);
          dst[r] = StringSlice{};
        } else {
          uint32_t code = 0;
          if (c.dict_code_bytes == 1) {
            code = c.dict_codes[r];
          } else if (c.dict_code_bytes == 2) {
            uint16_t c16 = 0;
            std::memcpy(&c16, c.dict_codes + (static_cast<size_t>(r) * 2),
                        sizeof(c16));
            code = c16;
          } else {
            std::memcpy(&code, c.dict_codes + (static_cast<size_t>(r) * 4),
                        sizeof(code));
          }
          if (code >= c.dict_size) {
            return Status::kCorrupt;
          }
          ASSIGN_OR_RETURN(StringSlice, copied,
                           arena_->StoreSlice(c.dict_slices[code].View()));
          dst[r] = copied;
        }
      }
      c.dict = nullptr;
      c.dict_codes = nullptr;
      c.dict_null_bm = nullptr;
      c.dict_slices = nullptr;
      c.dict_size = 0;
      c.dict_code_bytes = 1;
    } else if (c.rle_count > 0) {
      int64_t* dst = w.DataAs<int64_t>();
      uint32_t prev = 0;
      for (uint32_t i = 0; i < c.rle_count; ++i) {
        const uint32_t end = std::min(c.rle_ends[i], rows_);
        if (end > prev) {
          std::fill(dst + prev, dst + end, c.rle_vals[i]);
          prev = end;
        }
      }
      c.rle_vals = nullptr;
      c.rle_ends = nullptr;
      c.rle_count = 0;
      c.rle_run_id = 0;
    } else if (c.has_for_bp) {
      int64_t* dst = w.DataAs<int64_t>();
      uint64_t* dst_bm = w.NullBitmap();
      TileColumnView tmp;
      tmp.data = c.for_bp_data;
      tmp.null_bm = c.null_count > 0 ? c.for_bp_null_bm : nullptr;
      tmp.phys_rows = rows_;
      tmp.null_count = c.null_count;
      tmp.logical_type = c.type;
      tmp.phys_type = c.phys_type;
      tmp.encoding = TileEncoding::kForBp;
      tmp.meta.for_bp = c.for_bp_meta;
      for (uint32_t r = 0; r < rows_; ++r) {
        if (tmp.null_bm != nullptr &&
            tile_detail::TestNullBit(tmp.null_bm, r)) {
          tile_detail::SetNullBit(dst_bm, r);
          dst[r] = 0;
        } else {
          dst[r] = tmp.ForBpValueAt(r);
        }
      }
      c.has_for_bp = false;
      c.for_bp_data = nullptr;
      c.for_bp_null_bm = nullptr;
      c.for_bp_meta = {};
      c.for_bp_align = 1;
      c.for_bp_tail_pad = 0;
    } else if (c.has_borrowed_flat) {
      if (rows_ > 0 && c.borrowed_flat_data != nullptr) {
        std::memcpy(w.Data(), c.borrowed_flat_data,
                    static_cast<size_t>(rows_) * sizeof(int64_t));
      }
      c.has_borrowed_flat = false;
      c.borrowed_flat_data = nullptr;
      c.borrowed_flat_align = 1;
      c.borrowed_flat_tail_pad = 0;
    } else if (rows_ > 0) {
      tile_detail::SetNullBitRange(w.NullBitmap(), 0, rows_);
      if (c.phys_type.kind == PhysTypeKind::kI64 ||
          c.phys_type.kind == PhysTypeKind::kF64) {
        std::memset(w.Data(), 0, static_cast<size_t>(rows_) * sizeof(int64_t));
      }
    }
    c.writer = std::move(w);
    return Status::kSuccess;
  }

  [[nodiscard]] Status EnsureBoxedWriter(Col& c, const TileColumnView& scol) {
    c.is_heterogeneous |= scol.is_heterogeneous;
    c.has_mixed_collation |= scol.has_mixed_collation;
    c.is_json |= scol.is_json;
    c.want_zone = false;
    c.zone = nullptr;
    if (c.phys_type.kind == PhysTypeKind::kBoxedValue) {
      return EnsureWriter(c);
    }
    const PhysType boxed_pt{.kind = PhysTypeKind::kBoxedValue,
                            .is_unsigned = c.is_unsigned};
    const bool has_prior =
        rows_ > 0 &&
        (c.writer.Active() || c.dict != nullptr || c.dict_slices != nullptr ||
         c.rle_count > 0 || c.has_for_bp || c.has_borrowed_flat);
    if (!has_prior) {
      c.phys_type = boxed_pt;
      return EnsureWriter(c);
    }
    RETURN_IF_FAIL(EnsureWriter(c));
    TileColumnView prev = c.writer.Commit(
        rows_, c.extra_null_bm == nullptr ? c.null_count : uint32_t{0});
    if (c.extra_null_bm != nullptr && c.null_count > 0) {
      prev.null_bm = c.extra_null_bm;
      prev.null_count = c.null_count;
    }
    c.extra_null_bm = nullptr;
    TileColumnWriter::Options opts;
    opts.collation = c.collation;
    opts.is_bool = c.is_bool;
    opts.zero_null_bitmap = true;
    ASSIGN_OR_RETURN(
        TileColumnWriter, boxed,
        TileColumnWriter::BeginFlat(*arena_, c.type, boxed_pt, cap_,
                                    /*may_have_nulls=*/true, opts));
    Value* dst = boxed.DataAs<Value>();
    uint64_t* dst_bm = boxed.NullBitmap();
    const bool prev_has_nulls = prev.HasNulls();
    for (uint32_t r = 0; r < rows_; ++r) {
      if (prev_has_nulls && prev.IsNullPhysical(r)) {
        tile_detail::SetNullBit(dst_bm, r);
        dst[r] = Value{};
      } else {
        dst[r] = prev.ValueAtPhysical(r);
      }
    }
    c.phys_type = boxed_pt;
    c.writer = std::move(boxed);
    return Status::kSuccess;
  }

  [[nodiscard]] Status EnsureZone(Col& c) {
    if (!c.want_zone || c.zone != nullptr) {
      return Status::kSuccess;
    }
    ASSIGN_OR_RETURN(ZoneMap*, zm, arena_->AllocZoneMaps(1));
    c.zone = zm;
    return Status::kSuccess;
  }

  [[nodiscard]] Status AddPin(const BufferPin& pin) {
    if (!pin) {
      return Status::kSuccess;
    }
    for (const BufferPin& existing : pins_) {
      if (existing.Identity() == pin.Identity()) {
        return Status::kSuccess;
      }
    }
    return RunAllocSafe([&]() { pins_.push_back(pin); },
                        "scan tile pin alloc failed");
  }

  [[nodiscard]] Status EnsurePositions() {
    if (positions_ != nullptr) {
      return Status::kSuccess;
    }
    ASSIGN_OR_RETURN(RowPosition*, p,
                     arena_->AllocTypedPadded<RowPosition>(cap_, false));
    std::fill_n(p, cap_, RowPosition{});
    positions_ = p;
    return Status::kSuccess;
  }

  [[nodiscard]] Status AppendNulls(size_t dc, size_t count) {
    if (count == 0) {
      return Status::kSuccess;
    }
    Col& c = cols_[dc];
    const auto n = static_cast<uint32_t>(count);
    if (c.rle_count > 0 || c.has_for_bp || c.has_borrowed_flat) {
      RETURN_IF_FAIL(EnsureWriter(c));
    }
    if (c.dict != nullptr || c.dict_slices != nullptr) {
      if (c.dict_null_bm == nullptr) {
        ASSIGN_OR_RETURN(uint64_t*, bm,
                         arena_->AllocNullBitmap(cap_, /*zero_init=*/true));
        c.dict_null_bm = bm;
      }
      tile_detail::SetNullBitRange(c.dict_null_bm, rows_, rows_ + n);
      std::memset(
          c.dict_codes + (static_cast<size_t>(rows_) * c.dict_code_bytes), 0,
          count * c.dict_code_bytes);
    } else if (c.writer.Active()) {
      RETURN_IF_FAIL(EnsureWriter(c, /*need_null_bm=*/true));
      tile_detail::SetNullBitRange(WriterNullBitmap(c), rows_, rows_ + n);
      if (c.phys_type.kind == PhysTypeKind::kI64 ||
          c.phys_type.kind == PhysTypeKind::kF64) {
        std::memset(c.writer.DataAs<uint8_t>() +
                        static_cast<size_t>(rows_) * sizeof(int64_t),
                    0, count * sizeof(int64_t));
      }
    }
    c.null_count += n;
    if (c.want_zone) {
      RETURN_IF_FAIL(EnsureZone(c));
      c.zone->AddNulls(count);
    }
    return Status::kSuccess;
  }

  [[nodiscard]] Status ApplyIntZone(Col& c, bool is_unsigned,
                                    const int64_t* values, const uint8_t* nulls,
                                    size_t count, size_t batch_nulls,
                                    const IntEnvelope& env) {
    if (!c.want_zone) {
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(EnsureZone(c));
    if (env.valid && !is_unsigned && !c.is_unsigned) {
      if (batch_nulls > 0) {
        c.zone->AddNulls(batch_nulls);
      }
      const size_t non_null = count - batch_nulls;
      if (non_null > 0) {
        if (c.type == ValueType::kDate) {
          c.zone->AddDateRange(env.min_v, env.max_v, non_null);
        } else {
          c.zone->AddIntRange(env.min_v, env.max_v, non_null);
        }
      }
      return Status::kSuccess;
    }
    UpdateIntZoneMap(c.zone, c.type, is_unsigned || c.is_unsigned, values,
                     nulls, count);
    return Status::kSuccess;
  }

  [[nodiscard]] Status ApplyDoubleZone(Col& c, const double* values,
                                       const uint8_t* nulls, size_t count,
                                       size_t batch_nulls,
                                       const DoubleEnvelope& env) {
    if (!c.want_zone) {
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(EnsureZone(c));
    if (env.valid) {
      if (batch_nulls > 0) {
        c.zone->AddNulls(batch_nulls);
      }
      const size_t non_null = count - batch_nulls;
      if (non_null > 0) {
        c.zone->AddDoubleRange(env.min_v, env.max_v, env.has_bounds,
                               env.has_nan, non_null);
      }
      return Status::kSuccess;
    }
    UpdateDoubleZoneMap(c.zone, values, nulls, count);
    return Status::kSuccess;
  }

  [[nodiscard]] Status AppendInts(size_t dc, bool is_unsigned,
                                  const int64_t* values, const uint8_t* nulls,
                                  size_t count, const IntEnvelope& env = {}) {
    if (count == 0) {
      return Status::kSuccess;
    }
    Col& c = cols_[dc];
    RETURN_IF_FAIL(EnsureWriter(c, nulls != nullptr));
    int64_t* dst = c.writer.DataAs<int64_t>() + rows_;
    size_t batch_nulls = 0;
    if (nulls == nullptr) {
      std::memcpy(dst, values, count * sizeof(int64_t));
    } else {
      uint64_t* bm = WriterNullBitmap(c);
      for (size_t i = 0; i < count; ++i) {
        if (nulls[i] != 0U) {
          tile_detail::SetNullBit(bm, rows_ + static_cast<uint32_t>(i));
          dst[i] = 0;
          ++batch_nulls;
        } else {
          dst[i] = values[i];
        }
      }
      c.null_count += static_cast<uint32_t>(batch_nulls);
    }
    return ApplyIntZone(c, is_unsigned, dst, nulls, count, batch_nulls, env);
  }

  [[nodiscard]] Status AppendIntsGather(size_t dc, bool is_unsigned,
                                        const int64_t* raw,
                                        const uint32_t* rel_sel,
                                        const uint8_t* nulls, size_t count,
                                        const IntEnvelope& env = {}) {
    if (count == 0) {
      return Status::kSuccess;
    }
    Col& c = cols_[dc];
    RETURN_IF_FAIL(EnsureWriter(c, nulls != nullptr));
    int64_t* __restrict dst = c.writer.DataAs<int64_t>() + rows_;
    size_t batch_nulls = 0;
    if (nulls == nullptr) {
      for (size_t i = 0; i < count; ++i) {
        dst[i] = raw[rel_sel[i]];
      }
    } else {
      uint64_t* bm = WriterNullBitmap(c);
      for (size_t i = 0; i < count; ++i) {
        if (nulls[i] != 0U) {
          tile_detail::SetNullBit(bm, rows_ + static_cast<uint32_t>(i));
          dst[i] = 0;
          ++batch_nulls;
        } else {
          dst[i] = raw[rel_sel[i]];
        }
      }
      c.null_count += static_cast<uint32_t>(batch_nulls);
    }
    return ApplyIntZone(c, is_unsigned, dst, nulls, count, batch_nulls, env);
  }

  [[nodiscard]] bool CanAcceptBorrowedFlat(size_t dc) const noexcept {
    return CanAcceptForBp(dc);
  }

  [[nodiscard]] Status AppendBorrowedFlatInt(
      size_t dc, const int64_t* data, uint32_t align, const BufferPin& pin,
      const BufferPin& extra_pin, size_t count, const IntEnvelope& env = {}) {
    if (count == 0) {
      return Status::kSuccess;
    }
    if (!CanAcceptBorrowedFlat(dc)) {
      return Status::kInvalidArgument;
    }
    Col& c = cols_[dc];
    c.has_borrowed_flat = true;
    c.borrowed_flat_data = data;
    c.borrowed_flat_align = align;
    c.borrowed_flat_tail_pad = 0U;
    RETURN_IF_FAIL(AddPin(pin));
    RETURN_IF_FAIL(AddPin(extra_pin));
    return ApplyIntZone(c, c.is_unsigned, data, nullptr, count, 0, env);
  }

  [[nodiscard]] Status AppendBorrowedFlatDouble(
      size_t dc, const double* data, uint32_t align, const BufferPin& pin,
      const BufferPin& extra_pin, size_t count,
      const DoubleEnvelope& env = {}) {
    if (count == 0) {
      return Status::kSuccess;
    }
    if (!CanAcceptBorrowedFlat(dc)) {
      return Status::kInvalidArgument;
    }
    Col& c = cols_[dc];
    c.has_borrowed_flat = true;
    c.borrowed_flat_data = data;
    c.borrowed_flat_align = align;
    c.borrowed_flat_tail_pad = 0U;
    RETURN_IF_FAIL(AddPin(pin));
    RETURN_IF_FAIL(AddPin(extra_pin));
    return ApplyDoubleZone(c, data, nullptr, count, 0, env);
  }

  [[nodiscard]] Status AppendRleInts(size_t dc, const int64_t* run_vals,
                                     const uint32_t* run_lens, size_t run_count,
                                     size_t total_rows, uint64_t run_id) {
    if (total_rows == 0 || run_count == 0) {
      return Status::kSuccess;
    }
    Col& c = cols_[dc];
    if (!c.writer.Active() && !c.has_for_bp && !c.has_borrowed_flat &&
        (c.rle_count > 0 || rows_ == 0) && !c.is_unsigned && !c.is_bool &&
        static_cast<size_t>(c.rle_count) + run_count <= cap_) {
      if (c.rle_vals == nullptr) {
        ASSIGN_OR_RETURN(int64_t*, vals,
                         arena_->AllocTypedPadded<int64_t>(cap_, false));
        ASSIGN_OR_RETURN(uint32_t*, ends,
                         arena_->AllocTypedPadded<uint32_t>(cap_, false));
        c.rle_vals = vals;
        c.rle_ends = ends;
      }
      uint32_t acc = rows_;
      int64_t mn = run_vals[0];
      int64_t mx = run_vals[0];
      for (size_t i = 0; i < run_count; ++i) {
        acc += run_lens[i];
        mn = std::min(mn, run_vals[i]);
        mx = std::max(mx, run_vals[i]);
        if (c.rle_count > 0 && c.rle_vals[c.rle_count - 1] == run_vals[i]) {
          c.rle_ends[c.rle_count - 1] = acc;
        } else {
          c.rle_vals[c.rle_count] = run_vals[i];
          c.rle_ends[c.rle_count] = acc;
          ++c.rle_count;
        }
      }
      if (acc != rows_ + static_cast<uint32_t>(total_rows)) {
        return Status::kCorrupt;
      }
      c.rle_run_id = c.rle_run_id == 0 ? run_id : NextTileDictId();
      if (c.want_zone) {
        RETURN_IF_FAIL(EnsureZone(c));
        if (c.type == ValueType::kDate) {
          c.zone->AddDateRange(mn, mx, total_rows);
        } else {
          c.zone->AddIntRange(mn, mx, total_rows);
        }
      }
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(EnsureWriter(c));
    int64_t* dst = c.writer.DataAs<int64_t>() + rows_;
    size_t pos = 0;
    int64_t mn = run_vals[0];
    int64_t mx = run_vals[0];
    for (size_t i = 0; i < run_count; ++i) {
      std::fill(dst + pos, dst + pos + run_lens[i], run_vals[i]);
      pos += run_lens[i];
      mn = std::min(mn, run_vals[i]);
      mx = std::max(mx, run_vals[i]);
    }
    if (c.want_zone) {
      RETURN_IF_FAIL(EnsureZone(c));
      if (c.type == ValueType::kDate) {
        c.zone->AddDateRange(mn, mx, total_rows);
      } else {
        c.zone->AddIntRange(mn, mx, total_rows);
      }
    }
    return Status::kSuccess;
  }

  [[nodiscard]] bool CanAcceptForBp(size_t dc) const noexcept {
    const Col& c = cols_[dc];
    return !c.writer.Active() && !c.has_for_bp && !c.has_borrowed_flat &&
           c.rle_count == 0 && c.dict == nullptr && c.dict_slices == nullptr &&
           rows_ == 0;
  }

  [[nodiscard]] Status AppendForBp(size_t dc, const uint8_t* data,
                                   const TileForBpMeta& meta, uint32_t align,
                                   uint32_t tail_pad, const BufferPin& pin,
                                   const uint8_t* nulls, size_t count,
                                   bool has_bounds, int64_t min_v,
                                   int64_t max_v) {
    if (count == 0) {
      return Status::kSuccess;
    }
    Col& c = cols_[dc];
    if (!CanAcceptForBp(dc)) {
      return Status::kInvalidArgument;
    }
    uint64_t* bm = nullptr;
    uint32_t nc = 0;
    if (nulls != nullptr) {
      for (size_t i = 0; i < count; ++i) {
        if (nulls[i] != 0U) {
          if (bm == nullptr) {
            ASSIGN_OR_RETURN(
                uint64_t*, allocated_bm,
                arena_->AllocNullBitmap(static_cast<uint32_t>(count),
                                        /*zero_init=*/true));
            bm = allocated_bm;
          }
          tile_detail::SetNullBit(bm, static_cast<uint32_t>(i));
          ++nc;
        }
      }
    }
    c.has_for_bp = true;
    c.for_bp_data = data;
    c.for_bp_null_bm = bm;
    c.for_bp_meta = meta;
    c.for_bp_align = align;
    c.for_bp_tail_pad = tail_pad;
    c.null_count = nc;
    RETURN_IF_FAIL(AddPin(pin));
    if (c.want_zone) {
      RETURN_IF_FAIL(EnsureZone(c));
      if (nc > 0) {
        c.zone->AddNulls(nc);
      }
      const size_t non_null = count - nc;
      if (non_null > 0) {
        if (!c.is_unsigned && has_bounds && min_v <= max_v) {
          if (c.type == ValueType::kDate) {
            c.zone->AddDateRange(min_v, max_v, non_null);
          } else {
            c.zone->AddIntRange(min_v, max_v, non_null);
          }
        } else {
          TileColumnView tmp;
          tmp.data = data;
          tmp.null_bm = bm;
          tmp.phys_rows = static_cast<uint32_t>(count);
          tmp.null_count = nc;
          tmp.logical_type = c.type;
          tmp.phys_type = c.phys_type;
          tmp.encoding = TileEncoding::kForBp;
          tmp.meta.for_bp = meta;
          int64_t mn = std::numeric_limits<int64_t>::max();
          int64_t mx = std::numeric_limits<int64_t>::min();
          for (uint32_t i = 0; i < count; ++i) {
            if (bm != nullptr && tile_detail::TestNullBit(bm, i)) {
              continue;
            }
            const int64_t v = tmp.ForBpValueAt(i);
            if (c.is_unsigned) {
              c.zone->Add(Value(v).WithUnsigned());
            } else {
              mn = std::min(mn, v);
              mx = std::max(mx, v);
            }
          }
          if (!c.is_unsigned) {
            if (c.type == ValueType::kDate) {
              c.zone->AddDateRange(mn, mx, non_null);
            } else {
              c.zone->AddIntRange(mn, mx, non_null);
            }
          }
        }
      }
    }
    return Status::kSuccess;
  }

  [[nodiscard]] Status AppendDoubles(size_t dc, const double* values,
                                     const uint8_t* nulls, size_t count,
                                     const DoubleEnvelope& env = {}) {
    if (count == 0) {
      return Status::kSuccess;
    }
    Col& c = cols_[dc];
    RETURN_IF_FAIL(EnsureWriter(c, nulls != nullptr));
    double* dst = c.writer.DataAs<double>() + rows_;
    size_t batch_nulls = 0;
    if (nulls == nullptr) {
      std::memcpy(dst, values, count * sizeof(double));
    } else {
      uint64_t* bm = WriterNullBitmap(c);
      for (size_t i = 0; i < count; ++i) {
        if (nulls[i] != 0U) {
          tile_detail::SetNullBit(bm, rows_ + static_cast<uint32_t>(i));
          dst[i] = 0.0;
          ++batch_nulls;
        } else {
          dst[i] = values[i];
        }
      }
      c.null_count += static_cast<uint32_t>(batch_nulls);
    }
    return ApplyDoubleZone(c, dst, nulls, count, batch_nulls, env);
  }

  [[nodiscard]] Status AppendDoublesGather(size_t dc, const double* raw,
                                           const uint32_t* rel_sel,
                                           const uint8_t* nulls, size_t count,
                                           const DoubleEnvelope& env = {}) {
    if (count == 0) {
      return Status::kSuccess;
    }
    Col& c = cols_[dc];
    RETURN_IF_FAIL(EnsureWriter(c, nulls != nullptr));
    double* __restrict dst = c.writer.DataAs<double>() + rows_;
    size_t batch_nulls = 0;
    if (nulls == nullptr) {
      for (size_t i = 0; i < count; ++i) {
        dst[i] = raw[rel_sel[i]];
      }
    } else {
      uint64_t* bm = WriterNullBitmap(c);
      for (size_t i = 0; i < count; ++i) {
        if (nulls[i] != 0U) {
          tile_detail::SetNullBit(bm, rows_ + static_cast<uint32_t>(i));
          dst[i] = 0.0;
          ++batch_nulls;
        } else {
          dst[i] = raw[rel_sel[i]];
        }
      }
      c.null_count += static_cast<uint32_t>(batch_nulls);
    }
    return ApplyDoubleZone(c, dst, nulls, count, batch_nulls, env);
  }

  static constexpr size_t kMaxEmittedDictEntries = 65536;

  [[nodiscard]] static bool CanAppendDictColumn(
      const Col& c, const LSTableColumnDictionary* dict, size_t entry_count,
      uint8_t code_bytes) noexcept {
    const bool width_fits =
        entry_count > 0 && entry_count <= kMaxEmittedDictEntries &&
        (code_bytes == 4 || (code_bytes == 2 && entry_count <= 65536) ||
         (code_bytes == 1 && entry_count <= 256));
    return !c.writer.Active() && !c.has_for_bp && !c.has_borrowed_flat &&
           c.rle_count == 0 &&
           ((c.dict == nullptr && c.dict_slices == nullptr) ||
            (c.dict == dict && c.dict_code_bytes == code_bytes)) &&
           width_fits;
  }

  [[nodiscard]] Status EnsureDictColumn(Col& c,
                                        const LSTableColumnDictionary* dict,
                                        const BufferPin& dict_pin,
                                        uint64_t dict_id, uint64_t dict_gen,
                                        size_t entry_count, uint8_t code_bytes,
                                        bool has_nulls) {
    if (c.dict == nullptr) {
      ASSIGN_OR_RETURN(
          StringSlice*, dict_slices,
          arena_->AllocTypedPadded<StringSlice>(entry_count, false));
      for (size_t i = 0; i < entry_count; ++i) {
        const std::string_view sv = dict->StringEntryAt(i);
        if (sv.size() > UINT32_MAX) {
          return Status(StatusCode::kTooBigData);
        }
        dict_slices[i] = sv.size() <= StringSlice::kInlineLimit
                             ? StringSlice::MakeInline(sv)
                             : StringSlice::MakePointer(
                                   sv.data(), static_cast<uint32_t>(sv.size()));
      }
      ASSIGN_OR_RETURN(
          uint8_t*, dst_codes,
          arena_->AllocTypedPadded<uint8_t>(cap_ * code_bytes, false));
      uint64_t* bm = nullptr;
      if (rows_ > 0 || has_nulls) {
        ASSIGN_OR_RETURN(uint64_t*, allocated_bm,
                         arena_->AllocNullBitmap(cap_, /*zero_init=*/true));
        bm = allocated_bm;
        if (rows_ > 0) {
          tile_detail::SetNullBitRange(bm, 0, rows_);
          std::memset(dst_codes, 0, static_cast<size_t>(rows_) * code_bytes);
        }
      }
      c.dict = dict;
      c.dict_codes = dst_codes;
      c.dict_null_bm = bm;
      c.dict_slices = dict_slices;
      c.dict_size = static_cast<uint32_t>(entry_count);
      c.dict_code_bytes = code_bytes;
      c.dict_id = dict_id;
      c.dict_gen = dict_gen;
      c.dict_ordered = dict->codes_follow_string_order &&
                       c.collation != Collation::kCaseInsensitive;
      c.dict_ascii_only = dict->ascii_only;
      RETURN_IF_FAIL(AddPin(dict_pin));
    } else if (has_nulls && c.dict_null_bm == nullptr) {
      ASSIGN_OR_RETURN(uint64_t*, bm,
                       arena_->AllocNullBitmap(cap_, /*zero_init=*/true));
      c.dict_null_bm = bm;
    }
    return Status::kSuccess;
  }

  [[nodiscard]] Status AppendDictCodes(size_t dc,
                                       const LSTableColumnDictionary* dict,
                                       const BufferPin& dict_pin,
                                       uint64_t dict_id, uint64_t dict_gen,
                                       uint8_t code_bytes, const uint8_t* codes,
                                       const uint8_t* nulls, size_t count) {
    if (count == 0) {
      return Status::kSuccess;
    }
    if (code_bytes != 1 && code_bytes != 2 && code_bytes != 4) {
      return Status::kInvalidArgument;
    }
    auto read_code = [&](size_t idx) noexcept -> uint32_t {
      if (code_bytes == 1) {
        return codes[idx];
      }
      if (code_bytes == 2) {
        uint16_t c16 = 0;
        std::memcpy(&c16, codes + (idx * 2), sizeof(c16));
        return c16;
      }
      uint32_t c32 = 0;
      std::memcpy(&c32, codes + (idx * 4), sizeof(c32));
      return c32;
    };
    Col& c = cols_[dc];
    const size_t entry_count = dict->StringEntryCount();
    if (CanAppendDictColumn(c, dict, entry_count, code_bytes)) {
      RETURN_IF_FAIL(EnsureDictColumn(c, dict, dict_pin, dict_id, dict_gen,
                                      entry_count, code_bytes,
                                      nulls != nullptr));
      uint8_t* dst = c.dict_codes + (static_cast<size_t>(rows_) * code_bytes);
      if (nulls == nullptr) {
        return CopyValidatedDictCodesNoNulls(codes, dst, c.dict_size,
                                             code_bytes, count)
                   ? Status::kSuccess
                   : Status::kCorrupt;
      }
      uint64_t* bm = c.dict_null_bm;
      for (size_t i = 0; i < count; ++i) {
        if (nulls[i] != 0U) {
          tile_detail::SetNullBit(bm, rows_ + static_cast<uint32_t>(i));
          std::memset(dst + (i * code_bytes), 0, code_bytes);
          ++c.null_count;
        } else {
          const uint32_t code = read_code(i);
          if (code >= c.dict_size) {
            return Status::kCorrupt;
          }
          std::memcpy(dst + (i * code_bytes), codes + (i * code_bytes),
                      code_bytes);
        }
      }
      return Status::kSuccess;
    }
    std::array<std::string_view, kDefaultVectorSize> strings;
    size_t pos = 0;
    while (pos < count) {
      const size_t step = std::min(strings.size(), count - pos);
      for (size_t i = 0; i < step; ++i) {
        if (nulls != nullptr && nulls[pos + i] != 0U) {
          strings[i] = std::string_view{};
        } else {
          const uint32_t code = read_code(pos + i);
          if (code >= entry_count) {
            return Status::kCorrupt;
          }
          strings[i] = dict->StringEntryAt(code);
        }
      }
      RETURN_IF_FAIL(AppendStrings(dc, strings.data(),
                                   nulls != nullptr ? nulls + pos : nullptr,
                                   step, pos));
      pos += step;
    }
    return Status::kSuccess;
  }

  [[nodiscard]] Status AppendDictCodesU8Gather(
      size_t dc, const LSTableColumnDictionary* dict, const BufferPin& dict_pin,
      uint64_t dict_id, uint64_t dict_gen, const uint8_t* src_codes,
      const uint32_t* rel_sel, const uint8_t* nulls, size_t count) {
    if (count == 0) {
      return Status::kSuccess;
    }
    Col& c = cols_[dc];
    const size_t entry_count = dict->StringEntryCount();
    if (CanAppendDictColumn(c, dict, entry_count, /*code_bytes=*/1)) {
      RETURN_IF_FAIL(EnsureDictColumn(c, dict, dict_pin, dict_id, dict_gen,
                                      entry_count, /*code_bytes=*/1,
                                      nulls != nullptr));
      uint8_t* __restrict dst = c.dict_codes + rows_;
      const uint32_t dsz = c.dict_size;
      if (nulls == nullptr) {
        if (dsz < 256U) {
          uint8_t max_code = 0;
          for (size_t i = 0; i < count; ++i) {
            const uint8_t code = src_codes[rel_sel[i]];
            dst[i] = code;
            max_code = std::max(max_code, code);
          }
          if (max_code >= dsz) {
            return Status::kCorrupt;
          }
        } else {
          for (size_t i = 0; i < count; ++i) {
            dst[i] = src_codes[rel_sel[i]];
          }
        }
        return Status::kSuccess;
      }
      uint64_t* bm = c.dict_null_bm;
      for (size_t i = 0; i < count; ++i) {
        if (nulls[i] != 0U) {
          tile_detail::SetNullBit(bm, rows_ + static_cast<uint32_t>(i));
          dst[i] = 0;
          ++c.null_count;
        } else {
          const uint8_t code = src_codes[rel_sel[i]];
          if (code >= dsz) {
            return Status::kCorrupt;
          }
          dst[i] = code;
        }
      }
      return Status::kSuccess;
    }
    std::array<std::string_view, kDefaultVectorSize> strings;
    size_t pos = 0;
    while (pos < count) {
      const size_t step = std::min(strings.size(), count - pos);
      for (size_t i = 0; i < step; ++i) {
        if (nulls != nullptr && nulls[pos + i] != 0U) {
          strings[i] = std::string_view{};
        } else {
          const uint8_t code = src_codes[rel_sel[pos + i]];
          if (code >= entry_count) {
            return Status::kCorrupt;
          }
          strings[i] = dict->StringEntryAt(code);
        }
      }
      RETURN_IF_FAIL(AppendStrings(dc, strings.data(),
                                   nulls != nullptr ? nulls + pos : nullptr,
                                   step, pos));
      pos += step;
    }
    return Status::kSuccess;
  }

  [[nodiscard]] Status AppendStrings(size_t dc, const std::string_view* values,
                                     const uint8_t* nulls, size_t count,
                                     size_t row_offset = 0) {
    if (count == 0) {
      return Status::kSuccess;
    }
    Col& c = cols_[dc];
    RETURN_IF_FAIL(EnsureWriter(c, nulls != nullptr));
    const uint32_t base = rows_ + static_cast<uint32_t>(row_offset);
    StringSlice* dst = c.writer.DataAs<StringSlice>() + base;
    uint64_t* bm = WriterNullBitmap(c);
    for (size_t i = 0; i < count; ++i) {
      if (nulls != nullptr && nulls[i] != 0U) {
        tile_detail::SetNullBit(bm, base + static_cast<uint32_t>(i));
        dst[i] = StringSlice{};
        ++c.null_count;
      } else {
        ASSIGN_OR_RETURN(StringSlice, slice, arena_->StoreSlice(values[i]));
        dst[i] = slice;
      }
    }
    return Status::kSuccess;
  }

  [[nodiscard]] Status AppendGatherFromTile(const TileView& src,
                                            std::span<const uint32_t> sel,
                                            std::span<const size_t> slots) {
    if (sel.empty()) {
      return Status::kSuccess;
    }
    if (sel.size() > cap_ - rows_) {
      return Status::kInvalidArgument;
    }
    const auto n = static_cast<uint32_t>(sel.size());
    for (size_t dc = 0; dc < cols_.size(); ++dc) {
      const size_t sc = slots.empty() ? dc : slots[dc];
      const TileColumnView& scol = src.Col(sc);
      if ((scol.logical_type == ValueType::kNull && !scol.is_heterogeneous) ||
          scol.IsAllNull()) {
        RETURN_IF_FAIL(AppendNulls(dc, n));
        continue;
      }
      Col& c = cols_[dc];
      if (scol.is_heterogeneous ||
          scol.phys_type.kind == PhysTypeKind::kBoxedValue ||
          c.phys_type.kind == PhysTypeKind::kBoxedValue) {
        RETURN_IF_FAIL(EnsureBoxedWriter(c, scol));
        uint64_t* bm = WriterNullBitmap(c);
        Value* dst = c.writer.DataAs<Value>() + rows_;
        const bool has_nulls = scol.HasNulls();
        for (uint32_t i = 0; i < n; ++i) {
          const uint32_t pr = src.MapRow(sel[i]);
          if (pr == kNullRowIndex || (has_nulls && scol.IsNullPhysical(pr))) {
            tile_detail::SetNullBit(bm, rows_ + i);
            dst[i] = Value{};
            ++c.null_count;
          } else {
            dst[i] = scol.ValueAtPhysical(pr);
          }
        }
        continue;
      }
      if (c.phys_type.kind == PhysTypeKind::kSlice16 &&
          scol.encoding == TileEncoding::kDict &&
          scol.phys_type.kind == PhysTypeKind::kSlice16 &&
          scol.meta.dict.dict_size > 0U &&
          scol.meta.dict.dict_size <= std::max<uint32_t>(cap_, 256U) &&
          scol.meta.dict.values != nullptr && scol.data != nullptr &&
          (scol.meta.dict.code_bytes == 1U || scol.meta.dict.code_bytes == 2U ||
           scol.meta.dict.code_bytes == 4U) &&
          !c.writer.Active() && !c.has_for_bp && !c.has_borrowed_flat &&
          c.rle_count == 0 && c.dict == nullptr &&
          (rows_ == 0 || (c.dict_slices != nullptr && c.dict_id != 0U &&
                          c.dict_id == scol.meta.dict.dict_id &&
                          c.dict_gen == scol.meta.dict.gen &&
                          c.dict_size == scol.meta.dict.dict_size &&
                          c.dict_code_bytes == scol.meta.dict.code_bytes))) {
        const uint8_t cb = scol.meta.dict.code_bytes;
        const uint32_t dsz = scol.meta.dict.dict_size;
        if (c.dict_slices == nullptr) {
          const auto* src_slices =
              static_cast<const StringSlice*>(scol.meta.dict.values);
          ASSIGN_OR_RETURN(StringSlice*, copied_dict,
                           arena_->AllocTypedPadded<StringSlice>(dsz, false));
          for (uint32_t di = 0; di < dsz; ++di) {
            ASSIGN_OR_RETURN(StringSlice, stored,
                             arena_->StoreSlice(src_slices[di].View()));
            copied_dict[di] = stored;
          }
          ASSIGN_OR_RETURN(
              uint8_t*, dst_codes,
              arena_->AllocTypedPadded<uint8_t>(size_t{cap_} * cb, false));
          c.dict_slices = copied_dict;
          c.dict_codes = dst_codes;
          c.dict_size = dsz;
          c.dict_code_bytes = cb;
          c.dict_id = scol.meta.dict.dict_id;
          c.dict_gen = scol.meta.dict.gen;
          c.dict_ordered = scol.meta.dict.ordered;
          c.dict_ascii_only = scol.meta.dict.ascii_only;
        }
        const auto* in_codes = static_cast<const uint8_t*>(scol.data);
        uint8_t* dst_codes = c.dict_codes + (static_cast<size_t>(rows_) * cb);
        const bool has_nulls_d = scol.HasNulls();
        for (uint32_t i = 0; i < n; ++i) {
          const uint32_t pr = src.MapRow(sel[i]);
          if (pr == kNullRowIndex || (has_nulls_d && scol.IsNullPhysical(pr))) {
            if (c.dict_null_bm == nullptr) {
              ASSIGN_OR_RETURN(uint64_t*, bm,
                               arena_->AllocNullBitmap(cap_, true));
              c.dict_null_bm = bm;
            }
            tile_detail::SetNullBit(c.dict_null_bm, rows_ + i);
            std::memset(dst_codes + (static_cast<size_t>(i) * cb), 0, cb);
            ++c.null_count;
          } else {
            const uint32_t code = scol.DictCodeAt(pr);
            if (code >= dsz) {
              return Status::kCorrupt;
            }
            std::memcpy(dst_codes + (static_cast<size_t>(i) * cb),
                        in_codes + (static_cast<size_t>(pr) * cb), cb);
          }
        }
        continue;
      }
      RETURN_IF_FAIL(EnsureWriter(c));
      uint64_t* bm = WriterNullBitmap(c);
      const bool has_nulls = scol.HasNulls();
      if (c.phys_type.kind == PhysTypeKind::kI64) {
        int64_t* dst = c.writer.DataAs<int64_t>() + rows_;
        const bool flat = scol.encoding == TileEncoding::kFlat &&
                          scol.phys_type.kind == PhysTypeKind::kI64;
        const int64_t* raw = flat ? scol.As<int64_t>() : nullptr;
        int64_t mn = std::numeric_limits<int64_t>::max();
        int64_t mx = std::numeric_limits<int64_t>::min();
        size_t null_cnt = 0;
        size_t non_null = 0;
        if (c.want_zone) {
          RETURN_IF_FAIL(EnsureZone(c));
        }
        for (uint32_t i = 0; i < n; ++i) {
          const uint32_t pr = src.MapRow(sel[i]);
          if (pr == kNullRowIndex || (has_nulls && scol.IsNullPhysical(pr))) {
            tile_detail::SetNullBit(bm, rows_ + i);
            dst[i] = 0;
            ++c.null_count;
            ++null_cnt;
          } else {
            const int64_t v =
                flat ? raw[pr] : tile_detail::ReadIntPhysical(scol, pr);
            dst[i] = v;
            if (c.want_zone) {
              if (c.is_unsigned) {
                c.zone->Add(Value(v).WithUnsigned());
              } else {
                mn = std::min(mn, v);
                mx = std::max(mx, v);
                ++non_null;
              }
            }
          }
        }
        if (c.want_zone) {
          if (null_cnt > 0) {
            c.zone->AddNulls(null_cnt);
          }
          if (!c.is_unsigned && non_null > 0) {
            if (c.type == ValueType::kDate) {
              c.zone->AddDateRange(mn, mx, non_null);
            } else {
              c.zone->AddIntRange(mn, mx, non_null);
            }
          }
        }
      } else if (c.phys_type.kind == PhysTypeKind::kF64) {
        double* dst = c.writer.DataAs<double>() + rows_;
        const bool flat = scol.encoding == TileEncoding::kFlat;
        const double* raw = flat ? scol.As<double>() : nullptr;
        double mn = std::numeric_limits<double>::infinity();
        double mx = -std::numeric_limits<double>::infinity();
        bool has_bounds = false;
        bool saw_nan = false;
        size_t null_cnt = 0;
        size_t non_null = 0;
        if (c.want_zone) {
          RETURN_IF_FAIL(EnsureZone(c));
        }
        for (uint32_t i = 0; i < n; ++i) {
          const uint32_t pr = src.MapRow(sel[i]);
          if (pr == kNullRowIndex || (has_nulls && scol.IsNullPhysical(pr))) {
            tile_detail::SetNullBit(bm, rows_ + i);
            dst[i] = 0.0;
            ++c.null_count;
            ++null_cnt;
          } else {
            const double v =
                flat ? raw[pr] : tile_detail::ReadDoublePhysical(scol, pr);
            dst[i] = v;
            if (c.want_zone) {
              if (std::isnan(v)) {
                saw_nan = true;
              } else if (!has_bounds) {
                mn = mx = v;
                has_bounds = true;
              } else {
                if (v < mn) mn = v;
                if (v > mx) mx = v;
              }
              ++non_null;
            }
          }
        }
        if (c.want_zone) {
          if (null_cnt > 0) {
            c.zone->AddNulls(null_cnt);
          }
          if (non_null > 0) {
            c.zone->AddDoubleRange(mn, mx, has_bounds, saw_nan, non_null);
          }
        }
      } else {
        StringSlice* dst = c.writer.DataAs<StringSlice>() + rows_;
        for (uint32_t i = 0; i < n; ++i) {
          const uint32_t pr = src.MapRow(sel[i]);
          if (pr == kNullRowIndex || (has_nulls && scol.IsNullPhysical(pr))) {
            tile_detail::SetNullBit(bm, rows_ + i);
            dst[i] = StringSlice{};
            ++c.null_count;
          } else {
            const StringSlice& s = tile_detail::ReadSlicePhysical(scol, pr);
            ASSIGN_OR_RETURN(StringSlice, copied, arena_->StoreSlice(s.View()));
            dst[i] = copied;
          }
        }
      }
    }
    if (keep_positions_ && src.HasPositions()) {
      RETURN_IF_FAIL(EnsurePositions());
      for (uint32_t i = 0; i < n; ++i) {
        positions_[rows_ + i] = src.PositionAt(sel[i]);
      }
    }
    rows_ += n;
    return Status::kSuccess;
  }

  void CommitRows(size_t count) noexcept {
    rows_ += static_cast<uint32_t>(count);
    assert(rows_ <= cap_);
  }

  void SetPosition(size_t idx, RowPosition pos) noexcept {
    assert(positions_ != nullptr && idx < cap_);
    positions_[idx] = pos;
  }

  [[nodiscard]] Status Finish(TileView* out) {
    out->Reset();
    if (!active_ || rows_ == 0) {
      Abort();
      return Status::kSuccess;
    }
    std::vector<TileColumnView> out_cols;
    out_cols.reserve(cols_.size());
    std::vector<const ZoneMap*> zms;
    zms.reserve(cols_.size());
    bool any_zm = false;
    for (Col& c : cols_) {
      if (c.dict != nullptr || c.dict_slices != nullptr) {
        TileColumnView cv;
        cv.data = c.dict_codes;
        cv.null_bm = c.null_count > 0 ? c.dict_null_bm : nullptr;
        cv.phys_rows = rows_;
        cv.null_count = c.null_count;
        cv.logical_type = c.type;
        cv.phys_type = c.phys_type;
        cv.encoding = TileEncoding::kDict;
        cv.collation = c.collation;
        cv.repr = ReprFacts{
            .alias_set = ReprFacts::kUnknownAliasSet,
            .alignment = static_cast<uint32_t>(kTileAlignBytes),
            .tail_padding_bytes = static_cast<uint32_t>(kTileTailPadBytes),
            .slice_zero_padded = true,
        };
        cv.meta.dict = TileDictMeta{
            .values = c.dict_slices,
            .dict_size = c.dict_size,
            .code_bytes = c.dict_code_bytes,
            .ordered = c.dict_ordered,
            .ascii_only = c.dict_ascii_only,
            .dict_id = c.dict_id,
            .gen = c.dict_gen,
        };
        out_cols.push_back(cv);
      } else if (c.rle_count > 0) {
        TileColumnView cv;
        cv.data = c.rle_vals;
        cv.null_bm = nullptr;
        cv.phys_rows = rows_;
        cv.null_count = 0;
        cv.logical_type = c.type;
        cv.phys_type = c.phys_type;
        cv.encoding = TileEncoding::kRle;
        cv.collation = c.collation;
        cv.is_bool = c.is_bool;
        cv.repr = ReprFacts{
            .alias_set = ReprFacts::kUnknownAliasSet,
            .alignment = static_cast<uint32_t>(kTileAlignBytes),
            .tail_padding_bytes = static_cast<uint32_t>(kTileTailPadBytes),
            .slice_zero_padded = true,
        };
        cv.meta.rle = TileRleMeta{
            .run_ends = c.rle_ends,
            .run_null_bm = nullptr,
            .run_count = c.rle_count,
            .run_id = c.rle_run_id,
        };
        out_cols.push_back(cv);
      } else if (c.has_for_bp) {
        TileColumnView cv;
        cv.data = c.for_bp_data;
        cv.null_bm = c.null_count > 0 ? c.for_bp_null_bm : nullptr;
        cv.phys_rows = rows_;
        cv.null_count = c.null_count;
        cv.logical_type = c.type;
        cv.phys_type = c.phys_type;
        cv.encoding = TileEncoding::kForBp;
        cv.collation = c.collation;
        cv.is_bool = c.is_bool;
        cv.repr = ReprFacts{
            .alias_set = ReprFacts::kUnknownAliasSet,
            .alignment = c.for_bp_align,
            .tail_padding_bytes = c.for_bp_tail_pad,
            .slice_zero_padded = false,
        };
        cv.meta.for_bp = c.for_bp_meta;
        out_cols.push_back(cv);
      } else if (c.has_borrowed_flat) {
        TileColumnView cv;
        cv.data = c.borrowed_flat_data;
        cv.null_bm = nullptr;
        cv.phys_rows = rows_;
        cv.null_count = 0;
        cv.logical_type = c.type;
        cv.phys_type = c.phys_type;
        cv.encoding = TileEncoding::kFlat;
        cv.collation = c.collation;
        cv.is_bool = c.is_bool;
        cv.repr = ReprFacts{
            .alias_set = ReprFacts::kUnknownAliasSet,
            .alignment = c.borrowed_flat_align,
            .tail_padding_bytes = c.borrowed_flat_tail_pad,
            .slice_zero_padded = false,
        };
        out_cols.push_back(cv);
      } else if (!c.writer.Active()) {
        auto cv =
            TileColumnView::MakeConstNull(c.type, c.phys_type, rows_, *arena_);
        if (!cv.HasValue()) {
          Abort();
          return cv.GetStatus();
        }
        TileColumnView view = cv.Value();
        view.collation = c.collation;
        view.is_bool = c.is_bool;
        out_cols.push_back(view);
      } else {
        TileColumnView view = c.writer.Commit(
            rows_, c.extra_null_bm == nullptr ? c.null_count : uint32_t{0});
        if (c.extra_null_bm != nullptr && c.null_count > 0) {
          const size_t words = TileNullWords(rows_);
          if (const uint32_t rem = rows_ & 63U; rem != 0U) {
            c.extra_null_bm[words - 1U] &= ((uint64_t{1} << rem) - 1ULL);
          }
          view.null_bm = c.extra_null_bm;
          view.null_count = c.null_count;
        }
        view.is_heterogeneous = c.is_heterogeneous;
        view.has_mixed_collation = c.has_mixed_collation;
        view.is_json = c.is_json;
        out_cols.push_back(view);
      }
      any_zm |= (c.zone != nullptr);
      zms.push_back(c.zone);
    }
    out->SetColumns(rows_, std::move(out_cols));
    if (any_zm) {
      out->SetZoneMaps(std::move(zms));
    }
    if (positions_ != nullptr) {
      out->SetPositions(positions_);
    }
    for (BufferPin& pin : pins_) {
      out->AddPin(std::move(pin));
    }
    pins_.clear();
    active_ = false;
    rows_ = 0;
    positions_ = nullptr;
    return Status::kSuccess;
  }

  void Abort() noexcept {
    if (!active_) {
      return;
    }
    arena_->Rewind(mark_);
    pins_.clear();
    active_ = false;
    rows_ = 0;
    positions_ = nullptr;
  }

 private:
  TileArena* arena_{nullptr};
  TileArena::Watermark mark_{};
  std::vector<Col> cols_;
  std::vector<BufferPin> pins_;
  RowPosition* positions_{nullptr};
  uint32_t rows_{0};
  uint32_t cap_{0};
  bool keep_positions_{false};
  bool active_{false};
};

Status ParallelTableScanSource::PackTypedBatchToTile(TypedCellBatch* batch,
                                                     size_t count,
                                                     TileArena& arena,
                                                     TileView* out) const {
  out->Reset();
  if (count == 0) {
    return Status::kSuccess;
  }
  if (batch->stride != output_schema_.ColumnCount()) {
    return Status::kCorrupt;
  }
  const auto count_u32 = static_cast<uint32_t>(count);
  const TileArena::Watermark mark = arena.Mark();
  bool committed = false;
  const ScopeExit rollback([&]() noexcept {
    if (!committed) {
      out->Reset();
      arena.Rewind(mark);
    }
  });
  std::vector<TileColumnView> cols;
  cols.reserve(batch->stride);
  std::vector<const ZoneMap*> zone_maps(batch->stride, nullptr);
  std::vector<BufferPin> pins;
  bool any_zone = false;
  std::array<uint8_t, kDefaultVectorSize> nulls;
  size_t variable_slot = 0;
  for (size_t col = 0; col < batch->stride; ++col) {
    const Column& scol = output_schema_.GetColumn(col);
    const ValueType type = batch->slot_types[col];
    const auto collation = static_cast<Collation>(scol.GetCollation());
    bool any_null = false;
    if (batch->any_null) {
      for (size_t row = 0, cell = col; row < count;
           ++row, cell += batch->stride) {
        const uint8_t is_null = batch->nulls[cell];
        nulls[row] = is_null;
        any_null |= (is_null != 0U);
      }
    }
    const uint8_t* null_ptr = any_null ? nulls.data() : nullptr;
    if (type == ValueType::kVarChar || type == ValueType::kBytes) {
      const size_t vslot = variable_slot++;
      const uint8_t code_bytes = vslot < batch->varchar_dict_code_bytes.size()
                                     ? batch->varchar_dict_code_bytes[vslot]
                                     : uint8_t{1};
      if (type == ValueType::kVarChar && vslot < batch->varchar_dicts.size() &&
          batch->varchar_dicts[vslot] != nullptr &&
          (code_bytes == 1 || code_bytes == 2 || code_bytes == 4) &&
          batch->varchar_dict_codes[vslot].size() == count * code_bytes) {
        const auto& dict_pin = batch->varchar_dicts[vslot];
        const auto& entries = *dict_pin;
        if (entries.size() > UINT32_MAX) {
          return Status(StatusCode::kTooBigData);
        }
        uint64_t* null_bm = nullptr;
        uint32_t null_count = 0;
        if (null_ptr != nullptr) {
          ASSIGN_OR_RETURN(uint64_t*, bm,
                           arena.AllocNullBitmap(count_u32,
                                                 /*zero_init=*/true));
          for (uint32_t r = 0; r < count_u32; ++r) {
            if (null_ptr[r] != 0U) {
              tile_detail::SetNullBit(bm, r);
              ++null_count;
            }
          }
          if (null_count > 0) {
            null_bm = bm;
          }
        }
        if (entries.empty()) {
          if (null_count != count_u32) {
            return Status::kCorrupt;
          }
          ASSIGN_OR_RETURN(TileColumnView, cv,
                           TileColumnView::MakeConstNull(
                               type, PhysType{.kind = PhysTypeKind::kSlice16},
                               count_u32, arena));
          cv.collation = collation;
          cols.push_back(cv);
          continue;
        }
        ASSIGN_OR_RETURN(
            StringSlice*, dict_slices,
            arena.AllocTypedPadded<StringSlice>(entries.size(), false));
        for (size_t i = 0; i < entries.size(); ++i) {
          const std::string_view sv(entries[i]);
          if (sv.size() > UINT32_MAX) {
            return Status(StatusCode::kTooBigData);
          }
          dict_slices[i] =
              sv.size() <= StringSlice::kInlineLimit
                  ? StringSlice::MakeInline(sv)
                  : StringSlice::MakePointer(sv.data(),
                                             static_cast<uint32_t>(sv.size()));
        }
        ASSIGN_OR_RETURN(
            uint8_t*, codes,
            arena.AllocTypedPadded<uint8_t>(count_u32 * code_bytes, false));
        const uint8_t* src_codes = batch->varchar_dict_codes[vslot].data();
        if (null_ptr == nullptr) {
          if (!CopyValidatedDictCodesNoNulls(
                  src_codes, codes, static_cast<uint32_t>(entries.size()),
                  code_bytes, count_u32)) {
            return Status::kCorrupt;
          }
        } else {
          for (uint32_t r = 0; r < count_u32; ++r) {
            const bool is_null = null_ptr[r] != 0U;
            uint32_t code = 0;
            if (code_bytes == 1) {
              code = src_codes[r];
            } else if (code_bytes == 2) {
              uint16_t c16 = 0;
              std::memcpy(&c16, src_codes + (static_cast<size_t>(r) * 2),
                          sizeof(c16));
              code = c16;
            } else {
              std::memcpy(&code, src_codes + (static_cast<size_t>(r) * 4),
                          sizeof(code));
            }
            if (!is_null && code >= entries.size()) {
              return Status::kCorrupt;
            }
            if (is_null) {
              std::memset(codes + (static_cast<size_t>(r) * code_bytes), 0,
                          code_bytes);
            } else {
              std::memcpy(codes + (static_cast<size_t>(r) * code_bytes),
                          src_codes + (static_cast<size_t>(r) * code_bytes),
                          code_bytes);
            }
          }
        }
        pins.push_back(BufferPin::Wrap(dict_pin));
        TileColumnView cv;
        cv.data = codes;
        cv.null_bm = null_bm;
        cv.phys_rows = count_u32;
        cv.null_count = null_count;
        cv.logical_type = type;
        cv.phys_type = PhysType{.kind = PhysTypeKind::kSlice16};
        cv.encoding = TileEncoding::kDict;
        cv.collation = collation;
        cv.repr = ReprFacts{
            .alias_set = ReprFacts::kUnknownAliasSet,
            .alignment = static_cast<uint32_t>(kTileAlignBytes),
            .tail_padding_bytes = static_cast<uint32_t>(kTileTailPadBytes),
            .slice_zero_padded = true,
        };
        const uint64_t dict_id = vslot < batch->varchar_dict_ids.size() &&
                                         batch->varchar_dict_ids[vslot] != 0
                                     ? batch->varchar_dict_ids[vslot]
                                     : NextTileDictId();
        const uint64_t dict_gen = vslot < batch->varchar_dict_gens.size() &&
                                          batch->varchar_dict_gens[vslot] != 0
                                      ? batch->varchar_dict_gens[vslot]
                                      : uint64_t{1};
        const bool dict_ordered = vslot < batch->varchar_dict_ordered.size() &&
                                  batch->varchar_dict_ordered[vslot] != 0 &&
                                  collation != Collation::kCaseInsensitive;
        bool ascii_only = !entries.empty() && (type == ValueType::kVarChar ||
                                               type == ValueType::kBytes);
        for (size_t i = 0; ascii_only && i < entries.size(); ++i) {
          for (char ch : dict_slices[i].View()) {
            if ((static_cast<unsigned char>(ch) & 0x80U) != 0U) {
              ascii_only = false;
              break;
            }
          }
        }
        cv.meta.dict = TileDictMeta{
            .values = dict_slices,
            .dict_size = static_cast<uint32_t>(entries.size()),
            .code_bytes = code_bytes,
            .ordered = dict_ordered,
            .ascii_only = ascii_only,
            .dict_id = dict_id,
            .gen = dict_gen,
        };
        cols.push_back(cv);
      } else {
        TileColumnWriter::Options opts;
        opts.collation = collation;
        opts.zero_null_bitmap = any_null;
        ASSIGN_OR_RETURN(
            TileColumnWriter, writer,
            TileColumnWriter::BeginFlat(
                arena, type, PhysType{.kind = PhysTypeKind::kSlice16},
                count_u32, any_null, opts));
        StringSlice* dst = writer.DataAs<StringSlice>();
        uint64_t* bm = writer.NullBitmap();
        uint32_t null_count = 0;
        for (uint32_t row = 0; row < count_u32; ++row) {
          if (null_ptr != nullptr && null_ptr[row] != 0U) {
            tile_detail::SetNullBit(bm, row);
            dst[row] = StringSlice{};
            ++null_count;
          } else {
            ASSIGN_OR_RETURN(StringSlice, slice,
                             arena.StoreSlice(batch->Varchar(row, vslot)));
            dst[row] = slice;
          }
        }
        cols.push_back(writer.Commit(count_u32, null_count));
      }
    } else if (type == ValueType::kDouble) {
      TileColumnWriter::Options opts;
      opts.zero_null_bitmap = any_null;
      ASSIGN_OR_RETURN(TileColumnWriter, writer,
                       TileColumnWriter::BeginFlat(
                           arena, type, PhysType{.kind = PhysTypeKind::kF64},
                           count_u32, any_null, opts));
      double* dst = writer.DataAs<double>();
      uint32_t null_count = 0;
      if (batch->columnar_layout && !any_null) {
        std::memcpy(dst, batch->col_cells[col].data(), count * sizeof(double));
      } else {
        uint64_t* bm = writer.NullBitmap();
        for (size_t row = 0, cell = col; row < count;
             ++row, cell += batch->stride) {
          if (null_ptr != nullptr && null_ptr[row] != 0U) {
            tile_detail::SetNullBit(bm, static_cast<uint32_t>(row));
            dst[row] = 0.0;
            ++null_count;
          } else {
            dst[row] = std::bit_cast<double>(batch->cells[cell]);
          }
        }
      }
      ASSIGN_OR_RETURN(ZoneMap*, zm, arena.AllocZoneMaps(1));
      UpdateDoubleZoneMap(zm, dst, null_ptr, count);
      zone_maps[col] = zm;
      any_zone = true;
      cols.push_back(writer.Commit(count_u32, null_count));
    } else {
      const bool is_unsigned =
          (type == ValueType::kInt64) && batch->slot_unsigned[col];
      TileColumnWriter::Options opts;
      opts.collation = collation;
      opts.is_bool = (type == ValueType::kInt64) && scol.IsBool();
      opts.zero_null_bitmap = any_null;
      ASSIGN_OR_RETURN(
          TileColumnWriter, writer,
          TileColumnWriter::BeginFlat(arena, type,
                                      PhysType::FromLogical(type, is_unsigned),
                                      count_u32, any_null, opts));
      int64_t* dst = writer.DataAs<int64_t>();
      uint32_t null_count = 0;
      if (batch->columnar_layout && !any_null) {
        std::memcpy(dst, batch->col_cells[col].data(), count * sizeof(int64_t));
      } else if (batch->stride == 1 && !any_null) {
        std::memcpy(dst, batch->cells.data(), count * sizeof(int64_t));
      } else {
        uint64_t* bm = writer.NullBitmap();
        for (size_t row = 0, cell = col; row < count;
             ++row, cell += batch->stride) {
          if (null_ptr != nullptr && null_ptr[row] != 0U) {
            tile_detail::SetNullBit(bm, static_cast<uint32_t>(row));
            dst[row] = 0;
            ++null_count;
          } else {
            dst[row] = batch->cells[cell];
          }
        }
      }
      if (type == ValueType::kInt64 || type == ValueType::kDate) {
        ASSIGN_OR_RETURN(ZoneMap*, zm, arena.AllocZoneMaps(1));
        UpdateIntZoneMap(zm, type, is_unsigned, dst, null_ptr, count);
        zone_maps[col] = zm;
        any_zone = true;
      }
      cols.push_back(writer.Commit(count_u32, null_count));
    }
  }
  RowPosition* pos = nullptr;
  if (capture_positions_) {
    ASSIGN_OR_RETURN(RowPosition*, p,
                     arena.AllocTypedPadded<RowPosition>(count_u32, false));
    std::memcpy(p, batch->positions.data(), count * sizeof(RowPosition));
    pos = p;
  }
  out->SetColumns(count_u32, std::move(cols));
  if (any_zone) {
    out->SetZoneMaps(std::move(zone_maps));
  }
  if (pos != nullptr) {
    out->SetPositions(pos);
  }
  for (BufferPin& pin : pins) {
    out->AddPin(std::move(pin));
  }
  committed = true;
  return Status::kSuccess;
}

bool ParallelTableScanSource::CanReadRuns() const noexcept {
  if (!opened_ || !lstable_fast_path_ ||
      (lstable_store_ != nullptr && lstable_store_->is_block_lazy) ||
      capture_positions_ || row_filter_ || !emit_slots_.empty() ||
      !peek_compares_.empty() || !varchar_peek_compares_.empty() ||
      HasRuntimeFilters() || search_hint_ || !parachute_specs_.empty() ||
      parachute_active_ || !OutputColumnCount() ||
      output_schema_.ColumnCount() != OutputColumnCount())
    return false;
  for (size_t i = 0; i < OutputColumnCount(); ++i) {
    const auto& column = output_schema_.GetColumn(i);
    if (!JitPackedLayout::Supports(column.Type()) || column.IsUnsigned() ||
        column.IsBool())
      return false;
  }
  return true;
}

StatusOr<bool> ParallelTableScanSource::PrepareMultiplicity(PipelineContext*) {
  return CanReadRuns();
}

StatusOr<bool> ParallelTableScanSource::PullTile(PipelineContext* ctx,
                                                 std::optional<size_t> worker,
                                                 TileArena& arena,
                                                 TileView* out, size_t limit,
                                                 PipelineWeights* weights) {
  if (weights) weights->size = 0;
  if (!weights || !CanReadRuns())
    return PipelineSource::PullTile(ctx, worker, arena, out, limit, nullptr);
  return NextTileWorker(ctx, worker.value_or(0), arena, out, limit, weights);
}

StatusOr<bool> ParallelTableScanSource::NextTile(PipelineContext* ctx,
                                                 TileArena& arena,
                                                 TileView* out,
                                                 size_t max_rows) {
  if (!opened_) {
    RETURN_IF_FAIL(Open(ctx));
  }
  return NextTileWorker(ctx, 0, arena, out, max_rows);
}

StatusOr<bool> ParallelTableScanSource::NextTileParallel(PipelineContext* ctx,
                                                         size_t worker_id,
                                                         TileArena& arena,
                                                         TileView* out,
                                                         size_t max_rows) {
  return NextTileWorker(ctx, worker_id, arena, out, max_rows);
}

namespace {

void ApplyCompositeRuntimeFiltersToTile(
    const TileView& tile, std::span<const CompositeRuntimeFilterEntry> filters,
    std::vector<uint32_t>* sel, std::string* tuple_buf,
    std::span<const uint8_t> order = {}) noexcept {
  if (filters.empty() || sel->empty()) {
    return;
  }
  const bool has_sel = tile.HasSelection();
  const size_t n_cf = filters.size();
  const bool use_order = order.size() == n_cf;
  for (size_t cfi = 0; cfi < n_cf; ++cfi) {
    const auto& cf = filters[use_order ? order[cfi] : cfi];
    if (cf.group == nullptr) {
      continue;
    }
    const size_t before = sel->size();
    if (before == 0) {
      return;
    }
    if (cf.group->RejectsAll()) {
      cf.group->RecordRejected(before);
      sel->clear();
      return;
    }
    const size_t k = cf.output_cols.size();
    if (k == 0 || k != cf.case_insensitive.size() || k != cf.types.size()) {
      continue;
    }
    bool any_all_null = false;
    for (size_t j = 0; j < k; ++j) {
      if (cf.output_cols[j] >= tile.ColumnCount()) {
        continue;
      }
      const TileColumnView& col = tile.Col(cf.output_cols[j]);
      if ((col.logical_type == ValueType::kNull && !col.is_heterogeneous) ||
          col.IsAllNull()) {
        any_all_null = true;
        break;
      }
    }
    if (any_all_null) {
      cf.group->RecordRejected(before);
      sel->clear();
      return;
    }
    if (cf.group->IsDynamicallyBypassed()) {
      bool any_nullable = false;
      for (size_t j = 0; j < k; ++j) {
        if (cf.output_cols[j] < tile.ColumnCount() &&
            tile.Col(cf.output_cols[j]).HasNulls()) {
          any_nullable = true;
          break;
        }
      }
      if (!has_sel && !any_nullable) {
        continue;
      }
      size_t out_idx = 0;
      for (size_t i = 0; i < before; ++i) {
        const uint32_t r = (*sel)[i];
        const uint32_t pr = has_sel ? tile.MapRow(r) : r;
        if (pr == kNullRowIndex) {
          continue;
        }
        bool any_null = false;
        if (any_nullable) {
          for (size_t j = 0; j < k; ++j) {
            if (cf.output_cols[j] < tile.ColumnCount()) {
              const TileColumnView& col = tile.Col(cf.output_cols[j]);
              if (col.HasNulls() && col.IsNullPhysical(pr)) {
                any_null = true;
                break;
              }
            }
          }
        }
        if (!any_null) {
          (*sel)[out_idx++] = r;
        }
      }
      if (before > out_idx) {
        cf.group->RecordRejected(before - out_idx);
      }
      sel->resize(out_idx);
      if (out_idx == 0) {
        return;
      }
      continue;
    }
    bool supported = true;
    bool all_int = true;
    for (size_t j = 0; j < k; ++j) {
      if (cf.output_cols[j] >= tile.ColumnCount()) {
        supported = false;
        break;
      }
      const TileColumnView& col = tile.Col(cf.output_cols[j]);
      if (col.is_heterogeneous || col.encoding == TileEncoding::kRowRef ||
          (cf.types[j] != ValueType::kNull &&
           cf.types[j] != col.logical_type)) {
        supported = false;
        break;
      }
      if (col.logical_type == ValueType::kInt64 ||
          col.logical_type == ValueType::kDate ||
          col.logical_type == ValueType::kTime) {
        if (!tile_detail::IsIntLikePhysKind(col.phys_type.kind) ||
            col.phys_type.is_unsigned) {
          supported = false;
          break;
        }
      } else if (col.logical_type == ValueType::kVarChar) {
        all_int = false;
      } else {
        supported = false;
        break;
      }
    }
    if (!supported) {
      continue;
    }
    const RuntimeFilterGroup& grp = *cf.group;
    size_t out_idx = 0;
    if (all_int && k <= 8) {
      std::array<const TileColumnView*, 8> cols{};
      std::array<const int64_t*, 8> flat_vals{};
      std::array<bool, 8> has_nulls{};
      for (size_t j = 0; j < k; ++j) {
        const TileColumnView& col = tile.Col(cf.output_cols[j]);
        cols[j] = &col;
        flat_vals[j] = (col.encoding == TileEncoding::kFlat &&
                        col.phys_type.kind == PhysTypeKind::kI64)
                           ? col.As<int64_t>()
                           : nullptr;
        has_nulls[j] = col.HasNulls();
      }
      std::array<char, 64> stack_buf;
      const size_t key_bytes = k * sizeof(uint64_t);
      for (size_t i = 0; i < before; ++i) {
        const uint32_t r = (*sel)[i];
        const uint32_t pr = has_sel ? tile.MapRow(r) : r;
        if (pr == kNullRowIndex) {
          continue;
        }
        bool any_null = false;
        for (size_t j = 0; j < k; ++j) {
          if (has_nulls[j] && cols[j]->IsNullPhysical(pr)) {
            any_null = true;
            break;
          }
          const int64_t v = flat_vals[j] != nullptr
                                ? flat_vals[j][pr]
                                : tile_detail::ReadIntPhysical(*cols[j], pr);
          WriteTupleInt64Le(stack_buf.data() + (j * sizeof(uint64_t)), v);
        }
        if (!any_null &&
            !grp.RejectString(std::string_view(stack_buf.data(), key_bytes))) {
          (*sel)[out_idx++] = r;
        }
      }
    } else {
      std::string local_buf;
      std::string& buf = tuple_buf != nullptr ? *tuple_buf : local_buf;
      for (size_t i = 0; i < before; ++i) {
        const uint32_t r = (*sel)[i];
        const uint32_t pr = has_sel ? tile.MapRow(r) : r;
        if (pr == kNullRowIndex) {
          continue;
        }
        buf.clear();
        bool any_null = false;
        bool fail_open = false;
        for (size_t j = 0; j < k; ++j) {
          const TileColumnView& col = tile.Col(cf.output_cols[j]);
          if (col.HasNulls() && col.IsNullPhysical(pr)) {
            any_null = true;
            break;
          }
          try {
            if (col.logical_type == ValueType::kVarChar) {
              if (col.phys_type.kind == PhysTypeKind::kSlice16) {
                const std::string_view sv =
                    tile_detail::ReadSlicePhysical(col, pr).View();
                if (sv.size() > UINT32_MAX) {
                  fail_open = true;
                  break;
                }
                AppendTupleKeyString(&buf, sv, cf.case_insensitive[j]);
              } else {
                const Value v = col.ValueAtPhysical(pr);
                if (v.IsNull()) {
                  any_null = true;
                  break;
                }
                if (v.type != ValueType::kVarChar ||
                    v.value.varchar_value.size() > UINT32_MAX) {
                  fail_open = true;
                  break;
                }
                AppendTupleKeyString(&buf, v.value.varchar_value,
                                     cf.case_insensitive[j]);
              }
            } else {
              const int64_t v = (col.encoding == TileEncoding::kFlat &&
                                 col.phys_type.kind == PhysTypeKind::kI64)
                                    ? col.As<int64_t>()[pr]
                                    : tile_detail::ReadIntPhysical(col, pr);
              AppendTupleKeyInt64(&buf, v);
            }
          } catch (...) {
            fail_open = true;
            break;
          }
        }
        if (!any_null && (fail_open || !grp.RejectString(buf))) {
          (*sel)[out_idx++] = r;
        }
      }
    }
    if (before > out_idx) {
      grp.RecordRejected(before - out_idx);
    }
    sel->resize(out_idx);
    if (out_idx == 0) {
      return;
    }
  }
}

}  // namespace

Status ParallelTableScanSource::FilterTileRows(PipelineContext* ctx,
                                               const TileView& tile,
                                               WorkerState* w) const {
  const uint32_t n = tile.Size();
  const bool has_sel = tile.HasSelection();
  w->filter_sel.clear();
  auto apply_int_runtime_filters = [&]() {
    if (!HasRuntimeFilters() || w->filter_sel.empty()) {
      return;
    }
    const auto rf_order = RefreshWorkerRfOrder<AdaptiveClusterState::kMaxRf>(
        runtime_filters_, &w->pred_order.rf_order,
        &w->pred_order.rf_order_count, &w->pred_order.rf_order_batches, ctx);
    for (size_t rfi = 0; rfi < runtime_filters_.size(); ++rfi) {
      const auto& rf = runtime_filters_[rf_order.empty() ? rfi : rf_order[rfi]];
      if (rf.group == nullptr) {
        continue;
      }
      if (rf.group->RejectsAll()) {
        rf.group->RecordRejected(w->filter_sel.size());
        w->filter_sel.clear();
        return;
      }
      if (rf.output_col >= tile.ColumnCount()) {
        continue;
      }
      const TileColumnView& col = tile.Col(rf.output_col);
      if ((col.logical_type == ValueType::kNull && !col.is_heterogeneous) ||
          col.IsAllNull()) {
        rf.group->RecordRejected(w->filter_sel.size());
        w->filter_sel.clear();
        return;
      }
      if (col.is_heterogeneous || col.encoding == TileEncoding::kRowRef) {
        continue;
      }
      if (rf.group->IsDynamicallyBypassed()) {
        const bool has_nulls = col.HasNulls();
        if (!has_sel && !has_nulls) {
          continue;
        }
        const size_t before = w->filter_sel.size();
        size_t out_idx = 0;
        for (size_t i = 0; i < before; ++i) {
          const uint32_t r = w->filter_sel[i];
          const uint32_t pr = has_sel ? tile.MapRow(r) : r;
          if (pr != kNullRowIndex && (!has_nulls || !col.IsNullPhysical(pr))) {
            w->filter_sel[out_idx++] = r;
          }
        }
        if (before > out_idx) {
          rf.group->RecordRejected(before - out_idx);
        }
        w->filter_sel.resize(out_idx);
        if (out_idx == 0) {
          return;
        }
        continue;
      }
      if (col.logical_type == ValueType::kDouble) {
        if (col.phys_type.kind != PhysTypeKind::kF64) {
          continue;
        }
        const bool flat = col.encoding == TileEncoding::kFlat;
        const double* vals = flat ? col.As<double>() : nullptr;
        const bool has_nulls = col.HasNulls();
        const RuntimeFilterGroup& grp = *rf.group;
        const size_t before = w->filter_sel.size();
        size_t out_idx = 0;
        for (size_t i = 0; i < before; ++i) {
          const uint32_t r = w->filter_sel[i];
          const uint32_t pr = has_sel ? tile.MapRow(r) : r;
          if (pr == kNullRowIndex || (has_nulls && col.IsNullPhysical(pr))) {
            continue;
          }
          const double v =
              flat ? vals[pr] : tile_detail::ReadDoublePhysical(col, pr);
          const std::optional<int64_t> key = CanonicalDoubleFilterKey(v);
          if (!key.has_value() || !grp.Reject(*key)) {
            w->filter_sel[out_idx++] = r;
          }
        }
        if (before > out_idx) {
          grp.RecordRejected(before - out_idx);
        }
        w->filter_sel.resize(out_idx);
        if (out_idx == 0) {
          return;
        }
        continue;
      }
      if (!tile_detail::IsIntLikePhysKind(col.phys_type.kind)) {
        continue;
      }
      const bool flat = col.encoding == TileEncoding::kFlat &&
                        col.phys_type.kind == PhysTypeKind::kI64;
      const int64_t* vals = flat ? col.As<int64_t>() : nullptr;
      const bool has_nulls = col.HasNulls();
      const RuntimeFilterGroup& grp = *rf.group;
      const size_t before = w->filter_sel.size();
      size_t out_idx = 0;
      for (size_t i = 0; i < before; ++i) {
        const uint32_t r = w->filter_sel[i];
        const uint32_t pr = has_sel ? tile.MapRow(r) : r;
        if (pr == kNullRowIndex || (has_nulls && col.IsNullPhysical(pr))) {
          continue;
        }
        const int64_t v =
            flat ? vals[pr] : tile_detail::ReadIntPhysical(col, pr);
        if (!grp.Reject(v)) {
          w->filter_sel[out_idx++] = r;
        }
      }
      if (before > out_idx) {
        grp.RecordRejected(before - out_idx);
      }
      w->filter_sel.resize(out_idx);
      if (out_idx == 0) {
        return;
      }
    }
    const auto vf_order =
        RefreshWorkerRfOrder<AdaptiveClusterState::kMaxVarcharRf>(
            varchar_runtime_filters_, &w->pred_order.vf_order,
            &w->pred_order.vf_order_count, &w->pred_order.vf_order_batches,
            ctx);
    for (size_t vfi = 0; vfi < varchar_runtime_filters_.size(); ++vfi) {
      const auto& vf =
          varchar_runtime_filters_[vf_order.empty() ? vfi : vf_order[vfi]];
      if (vf.group == nullptr) {
        continue;
      }
      if (vf.group->RejectsAll()) {
        vf.group->RecordRejected(w->filter_sel.size());
        w->filter_sel.clear();
        return;
      }
      if (vf.output_col >= tile.ColumnCount()) {
        continue;
      }
      const TileColumnView& col = tile.Col(vf.output_col);
      if ((col.logical_type == ValueType::kNull && !col.is_heterogeneous) ||
          col.IsAllNull()) {
        vf.group->RecordRejected(w->filter_sel.size());
        w->filter_sel.clear();
        return;
      }
      if (col.is_heterogeneous || col.encoding == TileEncoding::kRowRef ||
          (col.logical_type != ValueType::kVarChar &&
           col.logical_type != ValueType::kBytes &&
           !IsMemcomparableByteRfType(col.logical_type))) {
        continue;
      }
      const bool has_nulls = col.HasNulls();
      const RuntimeFilterGroup& grp = *vf.group;
      if (grp.IsDynamicallyBypassed()) {
        if (!has_sel && !has_nulls) {
          continue;
        }
        const size_t before = w->filter_sel.size();
        size_t out_idx = 0;
        for (size_t i = 0; i < before; ++i) {
          const uint32_t r = w->filter_sel[i];
          const uint32_t pr = has_sel ? tile.MapRow(r) : r;
          if (pr != kNullRowIndex && (!has_nulls || !col.IsNullPhysical(pr))) {
            w->filter_sel[out_idx++] = r;
          }
        }
        if (before > out_idx) {
          grp.RecordRejected(before - out_idx);
        }
        w->filter_sel.resize(out_idx);
        if (out_idx == 0) {
          return;
        }
        continue;
      }
      const size_t before = w->filter_sel.size();
      size_t out_idx = 0;
      if ((col.logical_type == ValueType::kVarChar ||
           col.logical_type == ValueType::kBytes) &&
          col.phys_type.kind == PhysTypeKind::kSlice16) {
        for (size_t i = 0; i < before; ++i) {
          const uint32_t r = w->filter_sel[i];
          const uint32_t pr = has_sel ? tile.MapRow(r) : r;
          if (pr != kNullRowIndex && (!has_nulls || !col.IsNullPhysical(pr)) &&
              !grp.RejectString(
                  tile_detail::ReadSlicePhysical(col, pr).View())) {
            w->filter_sel[out_idx++] = r;
          }
        }
      } else if (col.logical_type == ValueType::kVarChar ||
                 col.logical_type == ValueType::kBytes) {
        for (size_t i = 0; i < before; ++i) {
          const uint32_t r = w->filter_sel[i];
          const uint32_t pr = has_sel ? tile.MapRow(r) : r;
          if (pr != kNullRowIndex && (!has_nulls || !col.IsNullPhysical(pr)) &&
              !grp.RejectString(col.ValueAtPhysical(pr).AsStringView())) {
            w->filter_sel[out_idx++] = r;
          }
        }
      } else {
        for (size_t i = 0; i < before; ++i) {
          const uint32_t r = w->filter_sel[i];
          const uint32_t pr = has_sel ? tile.MapRow(r) : r;
          if (pr != kNullRowIndex && (!has_nulls || !col.IsNullPhysical(pr)) &&
              !RejectByteOrTemporalRuntimeFilter(grp, col.logical_type,
                                                 col.ValueAtPhysical(pr))) {
            w->filter_sel[out_idx++] = r;
          }
        }
      }
      if (before > out_idx) {
        grp.RecordRejected(before - out_idx);
      }
      w->filter_sel.resize(out_idx);
      if (out_idx == 0) {
        return;
      }
    }
    const auto cf_order =
        RefreshWorkerRfOrder<AdaptiveClusterState::kMaxCompositeRf>(
            composite_runtime_filters_, &w->pred_order.cf_order,
            &w->pred_order.cf_order_count, &w->pred_order.cf_order_batches,
            ctx);
    ApplyCompositeRuntimeFiltersToTile(tile, composite_runtime_filters_,
                                       &w->filter_sel, &w->tuple_buf, cf_order);
  };
  if (row_filter_ == nullptr) {
    w->filter_sel.resize(n);
    for (uint32_t i = 0; i < n; ++i) {
      w->filter_sel[i] = i;
    }
    apply_int_runtime_filters();
    return Status::kSuccess;
  }
  if (HasRuntimeFilters() &&
      HasNonThrowingResiduals(row_filter_.get(), output_schema_)) {
    for (const auto& rf : runtime_filters_) {
      if (rf.group != nullptr && rf.group->RejectsAll()) {
        rf.group->RecordRejected(n);
        return Status::kSuccess;
      }
    }
    for (const auto& vf : varchar_runtime_filters_) {
      if (vf.group != nullptr && vf.group->RejectsAll()) {
        vf.group->RecordRejected(n);
        return Status::kSuccess;
      }
    }
    for (const auto& cf : composite_runtime_filters_) {
      if (cf.group != nullptr && cf.group->RejectsAll()) {
        cf.group->RecordRejected(n);
        return Status::kSuccess;
      }
    }
  }
  if (TryFilterTypedTileSimple(tile, *row_filter_, &w->filter_sel,
                               &w->dict_code_ok_cache, ctx, &w->pred_order)) {
    apply_int_runtime_filters();
    return Status::kSuccess;
  }
  if (row_filter_batch_.has_value()) {
    const ScanPredicate* predicate = &*row_filter_batch_;
    if (TileHasLayout(tile, output_schema_)) {
      const StageProgram* sp = predicate->stage_program.ops.empty()
                                   ? nullptr
                                   : &predicate->stage_program;
      const JitInt64Kernels* guarded_kernel = nullptr;
      std::optional<GuardedStageKernel> hit_guarded;
      if (predicate->threshold != SIZE_MAX && predicate->stage_jit_enabled &&
          predicate->guard_cap != StageGuardCapability::kNone &&
          JitInt64Kernels::Available() && !tile.Empty() &&
          TileHasGuardCandidate(tile, predicate->cold) &&
          !HasNumericStageInput(predicate->cold.stage.program)) {
        const bool allow_compile =
            predicate->flat.rows.load(std::memory_order_relaxed) +
                tile.Size() >=
            predicate->threshold;
        const JitCompileSink sink = ctx ? ctx->JitSink() : JitCompileSink{};
        if (allow_compile) {
          std::call_once(predicate->init_guarded, [&] {
            TryBuildGuardedStage(tile, predicate->cold, sp,
                                 /*is_selection=*/true,
                                 /*compile_on_miss=*/true, sink,
                                 &predicate->guarded_stage);
            predicate->guarded_ready.store(predicate->guarded_stage.has_value(),
                                           std::memory_order_release);
          });
          if (predicate->guarded_ready.load(std::memory_order_acquire) &&
              BatchSatisfiesGuardedStage(tile, predicate->cold.stage.inputs,
                                         predicate->cold.literals.words,
                                         *predicate->guarded_stage)) {
            guarded_kernel = &predicate->guarded_stage->kernel;
          }
        } else if (predicate->guarded_ready.load(std::memory_order_acquire) &&
                   BatchSatisfiesGuardedStage(tile,
                                              predicate->cold.stage.inputs,
                                              predicate->cold.literals.words,
                                              *predicate->guarded_stage)) {
          guarded_kernel = &predicate->guarded_stage->kernel;
        } else if (!predicate->guarded_lookup_done.exchange(
                       true, std::memory_order_relaxed)) {
          TryBuildGuardedStage(tile, predicate->cold, sp,
                               /*is_selection=*/true,
                               /*compile_on_miss=*/false, sink, &hit_guarded);
          if (hit_guarded) {
            std::call_once(predicate->init_guarded, [&] {
              predicate->guarded_stage = std::move(hit_guarded);
              predicate->guarded_ready.store(true, std::memory_order_release);
            });
            if (predicate->guarded_ready.load(std::memory_order_acquire) &&
                BatchSatisfiesGuardedStage(tile, predicate->cold.stage.inputs,
                                           predicate->cold.literals.words,
                                           *predicate->guarded_stage)) {
              guarded_kernel = &predicate->guarded_stage->kernel;
            }
          }
        }
      }
      const auto selected = SelectStageRows(
          ctx, tile, output_schema_, predicate->cold, predicate->flat,
          predicate->threshold, w->filter_sel, sp, guarded_kernel);
      RETURN_IF_FAIL(ctx->CheckCancelled());
      if (!selected.HasValue() &&
          BatchExpression::MustAbort(selected.GetStatus()))
        return selected.GetStatus();
      if (selected.HasValue()) {
        apply_int_runtime_filters();
        return Status::kSuccess;
      }
    }
  }
  // Re-evaluate the original conjuncts in scan order. A false or NULL
  // sibling can suppress an arithmetic error in a worker filter.
  w->filter_sel.clear();
  w->filter_sel.reserve(n);
  if (!w->filter_cursor) w->filter_cursor.emplace(*row_filter_programs_);
  for (uint32_t i = 0; i < n; ++i) {
    const Row row = tile.RowAt(i);
    const int verdict = relational_detail::MatchScanFilterWorker(
        row, output_schema_, *row_filter_, *w->filter_cursor);
    RETURN_IF_FAIL(w->filter_cursor->error);
    if (verdict == 1) {
      w->filter_sel.push_back(i);
    } else if (verdict == 2) {
      ASSIGN_OR_RETURN(bool, matched,
                       relational_detail::EvaluateConjunctsTolerant(
                           row_filter_conjuncts_,
                           [&](const Expression& e) -> StatusOr<Value> {
                             return e->TryEvaluate(row, output_schema_);
                           }));
      if (matched) {
        w->filter_sel.push_back(i);
      }
    }
  }
  apply_int_runtime_filters();
  return Status::kSuccess;
}

namespace {
std::optional<PaxPackedView> LookupPaxPackedView(
    std::span<const uint8_t> raw, uint32_t row,
    std::vector<ParallelTableScanSource::PaxPackedCacheEntry>* cache) noexcept {
  if (cache == nullptr) {
    return FindPaxPackedView(raw, row);
  }
  for (auto& entry : *cache) {
    if (entry.data == raw.data() && entry.size == raw.size()) {
      return entry.index.Find(row, &entry.cursor);
    }
  }
  PaxPackedIndex index;
  if (!BuildPaxPackedIndex(raw, &index)) {
    return std::nullopt;
  }
  size_t cursor = 0;
  const auto view = index.Find(row, &cursor);
  const bool all_for_bp =
      !index.views.empty() &&
      std::ranges::all_of(index.views, [](const PaxPackedView& v) noexcept {
        return v.runs.empty() && v.dictionary.empty() && v.bits != 0U &&
               !(v.bits == 64U && !v.fastlanes && v.base == 0 && !v.msb_first);
      });
  try {
    cache->push_back(ParallelTableScanSource::PaxPackedCacheEntry{
        .data = raw.data(),
        .size = raw.size(),
        .cursor = cursor,
        .all_for_bp = all_for_bp,
        .index = std::move(index),
    });
  } catch (const std::bad_alloc&) {
  }
  return view;
}
}  // namespace

const int64_t* ParallelTableScanSource::PaxNumericScratch::FindCached(
    const LSTablePageBlock& block, slot_t col_slot,
    const LSTableColumnBlock& cb) const noexcept {
  if (block.row_count == 0) {
    return nullptr;
  }
  const uint8_t* bdata = cb.pax_native_bytes.data();
  const size_t bsize = cb.pax_native_bytes.size();
  for (size_t i = 0; i < kMaxCachedCols; ++i) {
    const Entry& e = entries[i];
    if (e.valid && e.block_ptr == &block && e.col_slot == col_slot &&
        e.row_count == block.row_count && e.type == cb.type &&
        e.is_unsigned == cb.is_unsigned &&
        e.pax_native == cb.pax_native.get() && e.bytes_data == bdata &&
        e.bytes_size == bsize && e.data.size() >= block.row_count) {
      return e.data.data();
    }
  }
  return nullptr;
}

StatusOr<const int64_t*>
ParallelTableScanSource::PaxNumericScratch::GetOrDecode(
    const LSTablePageBlock& block, slot_t col_slot,
    const LSTableColumnBlock& cb) {
  if (block.row_count == 0) {
    return static_cast<const int64_t*>(nullptr);
  }
  const uint8_t* bdata = cb.pax_native_bytes.data();
  const size_t bsize = cb.pax_native_bytes.size();
  for (size_t i = 0; i < kMaxCachedCols; ++i) {
    Entry& e = entries[i];
    if (e.valid && e.block_ptr == &block && e.col_slot == col_slot &&
        e.row_count == block.row_count && e.type == cb.type &&
        e.is_unsigned == cb.is_unsigned &&
        e.pax_native == cb.pax_native.get() && e.bytes_data == bdata &&
        e.bytes_size == bsize && e.data.size() >= block.row_count) {
      e.last_use = ++clock;
      return e.data.data();
    }
  }

  const size_t need_rows = block.row_count;
  const size_t need_bytes = need_rows * sizeof(int64_t);

  size_t victim = kMaxCachedCols;
  for (size_t i = 0; i < kMaxCachedCols; ++i) {
    if (!entries[i].valid && entries[i].data.capacity() >= need_rows &&
        (victim == kMaxCachedCols ||
         entries[i].data.capacity() < entries[victim].data.capacity())) {
      victim = i;
    }
  }
  if (victim == kMaxCachedCols) {
    for (size_t i = 0; i < kMaxCachedCols; ++i) {
      if (!entries[i].valid) {
        victim = i;
        break;
      }
    }
  }
  if (victim == kMaxCachedCols) {
    victim = 0;
    for (size_t i = 1; i < kMaxCachedCols; ++i) {
      if (entries[i].last_use < entries[victim].last_use) {
        victim = i;
      }
    }
  }
  InvalidateEntry(victim);

  auto evict_one_other = [&]() noexcept -> bool {
    size_t evict = kMaxCachedCols;
    for (size_t i = 0; i < kMaxCachedCols; ++i) {
      if (i != victim && !entries[i].valid && SlotCapBytes(i) > 0) {
        evict = i;
        break;
      }
    }
    if (evict == kMaxCachedCols) {
      for (size_t i = 0; i < kMaxCachedCols; ++i) {
        if (i != victim && entries[i].valid &&
            (evict == kMaxCachedCols ||
             entries[i].last_use < entries[evict].last_use)) {
          evict = i;
        }
      }
    }
    if (evict == kMaxCachedCols) {
      return false;
    }
    ReleaseSlot(evict);
    return true;
  };
  auto evict_excess = [&](size_t target_other_cap) noexcept {
    while (TotalCapBytes() - SlotCapBytes(victim) + target_other_cap >
           kMaxTotalCachedBytes) {
      if (!evict_one_other()) {
        break;
      }
    }
  };
  auto reserve_with_evict = [&](size_t bytes) noexcept -> bool {
    if (!grant_cache.has_value()) {
      return true;
    }
    while (!grant_cache->Reserve(bytes)) {
      if (!evict_one_other()) {
        return false;
      }
    }
    return true;
  };

  Entry& e = entries[victim];
  const size_t projected_bytes = std::max(need_bytes, SlotCapBytes(victim));
  evict_excess(projected_bytes);

  if (need_bytes > e.charged_bytes) {
    const size_t delta = need_bytes - e.charged_bytes;
    if (!reserve_with_evict(delta)) {
      ReleaseSlot(victim);
      return StatusError(StatusCode::kMemoryLimitExceeded,
                         "pax numeric scratch memory budget exceeded");
    }
    e.charged_bytes = need_bytes;
  }

  const Status alloc_st = RunAllocSafe(
      [&]() {
        if (e.data.capacity() < need_rows) {
          e.data.reserve(need_rows);
        }
        e.data.resize(need_rows);
      },
      "pax numeric scratch alloc failed");
  if (!alloc_st.ok()) {
    ReleaseSlot(victim);
    return alloc_st;
  }

  const size_t actual_bytes = SlotCapBytes(victim);
  if (actual_bytes > e.charged_bytes) {
    const size_t extra = actual_bytes - e.charged_bytes;
    if (!reserve_with_evict(extra)) {
      ReleaseSlot(victim);
      return StatusError(StatusCode::kMemoryLimitExceeded,
                         "pax numeric scratch memory budget exceeded");
    }
    e.charged_bytes = actual_bytes;
  } else if (actual_bytes < e.charged_bytes) {
    if (grant_cache.has_value()) {
      grant_cache->Release(e.charged_bytes - actual_bytes);
    }
    e.charged_bytes = actual_bytes;
  }
  evict_excess(actual_bytes);

  int64_t* dst = e.data.data();
  const bool ok =
      cb.pax_native != nullptr
          ? DecodePaxNativeNumericBlock(*cb.pax_native, block.row_count, dst)
          : DecodePaxNativeNumericBytes(cb.pax_native_bytes, block.row_count,
                                        dst);
  if (!ok) {
    return Status::kCorrupt;
  }

  e.block_ptr = &block;
  e.pax_native = cb.pax_native.get();
  e.bytes_data = bdata;
  e.bytes_size = bsize;
  e.row_count = block.row_count;
  e.col_slot = col_slot;
  e.type = cb.type;
  e.is_unsigned = cb.is_unsigned;
  e.valid = true;
  e.last_use = ++clock;
  return static_cast<const int64_t*>(dst);
}

namespace {

template <bool IsGather, typename Dst, typename TableSlotFn>
Status AppendLSTableBlockRowsWithScratch(
    const LSTablePageBlock& block, uint32_t r0, size_t count,
    const uint32_t* rel_sel, Dst* dst, bool emit_only,
    const Schema& output_schema, const std::vector<size_t>& emit_slots,
    TableSlotFn&& table_slot, const std::shared_ptr<const LSTableStore>& store,
    const std::vector<uint64_t>& dict_ids, uint64_t snapshot_gen,
    bool capture_positions,
    std::vector<ParallelTableScanSource::PaxPackedCacheEntry>* pax_cache,
    std::span<const BufferPin> col_pins,
    ParallelTableScanSource::PaxNumericScratch* pax_num_scratch) {
  if (count == 0) {
    return Status::kSuccess;
  }
  auto pin_col = [&](slot_t tc) -> Status {
    return (tc < col_pins.size() && col_pins[tc]) ? dst->AddPin(col_pins[tc])
                                                  : Status::kSuccess;
  };
  const RowMapping rows{r0, IsGather ? rel_sel : nullptr};
  const size_t base_pos = dst->Size();
  const bool narrow = emit_only && !emit_slots.empty();
  const size_t col_count =
      narrow ? emit_slots.size() : output_schema.ColumnCount();
  std::array<int64_t, kDefaultVectorSize> ints;
  std::array<std::string_view, kDefaultVectorSize> strings;
  std::array<uint8_t, kDefaultVectorSize> gathered_nulls;
  ParallelTableScanSource::PaxNumericScratch local_pax_scratch;
  ParallelTableScanSource::PaxNumericScratch& num_scratch =
      pax_num_scratch != nullptr ? *pax_num_scratch : local_pax_scratch;
  for (size_t dc = 0; dc < col_count; ++dc) {
    const size_t oc = narrow ? emit_slots[dc] : dc;
    const slot_t tc = table_slot(oc);
    const ValueType col_type = output_schema.GetColumn(oc).Type();
    const LSTableColumnBlock& cb = block.columns[tc];
    if (cb.type == ValueType::kNull) {
      RETURN_IF_FAIL(dst->AppendNulls(dc, count));
      continue;
    }
    const uint8_t* null_ptr = nullptr;
    if constexpr (IsGather) {
      const uint8_t* src_nulls = (cb.has_null && cb.Nulls().size() >= r0 + 1)
                                     ? (cb.Nulls().data() + r0)
                                     : nullptr;
      if (src_nulls != nullptr) {
        bool any_null = false;
        for (size_t i = 0; i < count; ++i) {
          const uint8_t nbit = src_nulls[rel_sel[i]];
          gathered_nulls[i] = nbit;
          any_null |= (nbit != 0U);
        }
        if (any_null) {
          null_ptr = gathered_nulls.data();
        }
      }
    } else {
      null_ptr = (cb.has_null && cb.Nulls().size() >= r0 + count)
                     ? (cb.Nulls().data() + r0)
                     : nullptr;
    }
    if (col_type == ValueType::kVarChar) {
      const bool has_dict =
          cb.dict != nullptr &&
          (cb.dict->active || cb.dict->packed_code_bits != 0 ||
           cb.dict->wide_code_bytes != 0);
      if (!has_dict && cb.VarcharEnds().size() < block.row_count &&
          HasValidLSTablePaxBlock(cb, block.row_count)) {
        std::vector<uint8_t> pax_bytes;
        std::vector<uint32_t> pax_ends;
        const uint8_t* blk_nulls =
            (cb.has_null && cb.Nulls().size() >= block.row_count)
                ? cb.Nulls().data()
                : nullptr;
        const bool ok = cb.pax_native != nullptr
                            ? DecodePaxNativeVarcharBlock(
                                  *cb.pax_native, blk_nulls, block.row_count,
                                  &pax_bytes, &pax_ends)
                            : DecodePaxNativeVarcharBytes(
                                  cb.pax_native_bytes, blk_nulls,
                                  block.row_count, &pax_bytes, &pax_ends);
        if (!ok || pax_ends.size() < block.row_count) {
          return Status::kCorrupt;
        }
        const auto* bdata = reinterpret_cast<const char*>(pax_bytes.data());
        for (size_t i = 0; i < count; ++i) {
          if (null_ptr != nullptr && null_ptr[i] != 0U) {
            strings[i] = std::string_view{};
          } else {
            const size_t idx = rows[i];
            const uint32_t begin = idx == 0 ? 0U : pax_ends[idx - 1];
            const uint32_t end = pax_ends[idx];
            if (end < begin || end > pax_bytes.size()) {
              return Status::kCorrupt;
            }
            strings[i] = std::string_view(bdata + begin, end - begin);
          }
        }
        RETURN_IF_FAIL(dst->AppendStrings(dc, strings.data(), null_ptr, count));
        continue;
      }
      if (col_type == ValueType::kVarChar && cb.dict != nullptr &&
          cb.dict->active && cb.dict->bytewise_equality && !cb.is_const_code &&
          cb.dict_codes.size() >= block.row_count &&
          cb.dict->StringEntryCount() > 0 &&
          cb.dict->StringEntryCount() <= 254 && store != nullptr) {
        const uint64_t dict_id =
            cb.dict->dict_id != 0 ? cb.dict->dict_id
                                  : (tc < dict_ids.size() ? dict_ids[tc] : 0);
        const uint64_t dict_gen = std::max<uint64_t>(1, snapshot_gen);
        const BufferPin pin = BufferPin::Wrap(store);
        if constexpr (!IsGather) {
          RETURN_IF_FAIL(dst->AppendDictCodes(
              dc, cb.dict, pin, dict_id, dict_gen, /*code_bytes=*/1,
              cb.dict_codes.data() + r0, null_ptr, count));
        } else {
          RETURN_IF_FAIL(dst->AppendDictCodesU8Gather(
              dc, cb.dict, pin, dict_id, dict_gen, cb.dict_codes.data() + r0,
              rel_sel, null_ptr, count));
        }
        RETURN_IF_FAIL(pin_col(tc));
        continue;
      }
      if (col_type == ValueType::kVarChar && cb.dict != nullptr &&
          !cb.dict->active && cb.dict->value_type == ValueType::kVarChar &&
          cb.dict->bytewise_equality &&
          (cb.dict->wide_code_bytes == 2 || cb.dict->wide_code_bytes == 4 ||
           cb.dict->packed_code_bits != 0) &&
          cb.wide_code_count >= block.row_count &&
          cb.dict->StringEntryCount() > 0 &&
          cb.dict->StringEntryCount() <= Dst::kMaxEmittedDictEntries &&
          store != nullptr) {
        const size_t dsz = cb.dict->StringEntryCount();
        const uint8_t code_bytes =
            dsz <= 256
                ? uint8_t{1}
                : (cb.dict->wide_code_bytes == 4 ? uint8_t{4} : uint8_t{2});
        const uint64_t dict_id =
            cb.dict->dict_id != 0 ? cb.dict->dict_id
                                  : (tc < dict_ids.size() ? dict_ids[tc] : 0);
        const uint64_t dict_gen = std::max<uint64_t>(1, snapshot_gen);
        const BufferPin pin = BufferPin::Wrap(store);
        std::array<uint8_t, kDefaultVectorSize * 4> dict_code_buf;
        for (size_t i = 0; i < count; ++i) {
          uint32_t code = 0;
          if (null_ptr == nullptr || null_ptr[i] == 0U) {
            code = cb.dict->DictionaryCodeAt(cb.wide_code_begin + rows[i]);
            if (code >= dsz) {
              return Status::kCorrupt;
            }
          }
          if (code_bytes == 1) {
            dict_code_buf[i] = static_cast<uint8_t>(code);
          } else if (code_bytes == 2) {
            const auto c16 = static_cast<uint16_t>(code);
            std::memcpy(dict_code_buf.data() + (i * 2), &c16, sizeof(c16));
          } else {
            std::memcpy(dict_code_buf.data() + (i * 4), &code, sizeof(code));
          }
        }
        RETURN_IF_FAIL(dst->AppendDictCodes(dc, cb.dict, pin, dict_id, dict_gen,
                                            code_bytes, dict_code_buf.data(),
                                            null_ptr, count));
        RETURN_IF_FAIL(pin_col(tc));
        continue;
      }
      for (size_t i = 0; i < count; ++i) {
        strings[i] = (null_ptr != nullptr && null_ptr[i] != 0U)
                         ? std::string_view{}
                         : cb.VarcharAt(rows[i]);
      }
      RETURN_IF_FAIL(dst->AppendStrings(dc, strings.data(), null_ptr, count));
    } else if (col_type == ValueType::kDouble) {
      bool borrowed_flat = false;
      const double* raw = nullptr;
      if (cb.int_cells.size() >= block.row_count) {
        raw = reinterpret_cast<const double*>(cb.int_cells.data() + r0);
        borrowed_flat = true;
      } else if (HasValidLSTablePaxBlock(cb, block.row_count) &&
                 r0 <= block.row_count && count <= block.row_count - r0) {
        ASSIGN_OR_RETURN(const int64_t*, pax_data,
                         num_scratch.GetOrDecode(block, tc, cb));
        if (pax_data == nullptr) {
          return Status::kCorrupt;
        }
        raw = reinterpret_cast<const double*>(pax_data + r0);
      } else {
        return Status::kCorrupt;
      }
      typename Dst::DoubleEnvelope dbl_env;
      if (cb.has_double_min_max) {
        const bool has_bounds = !std::isnan(cb.min_double) &&
                                !std::isnan(cb.max_double) &&
                                cb.min_double <= cb.max_double;
        if (has_bounds || cb.has_nan) {
          dbl_env = typename Dst::DoubleEnvelope{.valid = true,
                                                 .has_bounds = has_bounds,
                                                 .has_nan = cb.has_nan,
                                                 .min_v = cb.min_double,
                                                 .max_v = cb.max_double};
        }
      }
      if constexpr (!IsGather) {
        if (null_ptr == nullptr && borrowed_flat && store != nullptr &&
            dst->CanAcceptBorrowedFlat(dc)) {
          const BufferPin extra_pin =
              (tc < col_pins.size()) ? col_pins[tc] : BufferPin{};
          RETURN_IF_FAIL(dst->AppendBorrowedFlatDouble(
              dc, raw, PointerAlignmentUpTo64(raw), BufferPin::Wrap(store),
              extra_pin, count, dbl_env));
          continue;
        }
        RETURN_IF_FAIL(dst->AppendDoubles(dc, raw, null_ptr, count, dbl_env));
      } else {
        RETURN_IF_FAIL(dst->AppendDoublesGather(dc, raw, rel_sel, null_ptr,
                                                count, dbl_env));
      }
    } else {
      if constexpr (!IsGather) {
        if (null_ptr == nullptr && !cb.is_unsigned &&
            !cb.pax_native_bytes.empty() &&
            cb.pax_scheme == PaxChunk::Scheme::kRle &&
            (col_type == ValueType::kInt64 || col_type == ValueType::kDate ||
             col_type == ValueType::kTime)) {
          if (auto pv = LookupPaxPackedView(cb.pax_native_bytes, r0, pax_cache);
              pv.has_value() && !pv->runs.empty() && r0 >= pv->start_row &&
              (pv->row_count - (r0 - pv->start_row)) >= count) {
            const uint32_t off = r0 - pv->start_row;
            const uint32_t end_off = off + static_cast<uint32_t>(count);
            std::array<int64_t, kDefaultVectorSize / 4> rvals{};
            std::array<uint32_t, kDefaultVectorSize / 4> rlens{};
            size_t rcnt = 0;
            uint32_t pos = 0;
            bool rle_ok = true;
            while (pos < end_off) {
              int64_t rv = 0;
              uint32_t rlen = 0;
              if (!pv->NextRun(&rv, &rlen) || rlen == 0 ||
                  rlen > pv->row_count - pos) {
                rle_ok = false;
                break;
              }
              const uint32_t r_end = pos + rlen;
              if (r_end > off) {
                const uint32_t ov_b = std::max(pos, off);
                const uint32_t ov_e = std::min(r_end, end_off);
                const uint32_t ov_len = ov_e - ov_b;
                if (rcnt > 0 && rvals[rcnt - 1] == rv) {
                  rlens[rcnt - 1] += ov_len;
                } else if (rcnt < rvals.size() && (rcnt + 1) * 4 <= count) {
                  rvals[rcnt] = rv;
                  rlens[rcnt] = ov_len;
                  ++rcnt;
                } else {
                  rle_ok = false;
                  break;
                }
              }
              pos = r_end;
            }
            if (rle_ok && rcnt > 0) {
              const uint64_t run_id = NextTileDictId();
              RETURN_IF_FAIL(dst->AppendRleInts(dc, rvals.data(), rlens.data(),
                                                rcnt, count, run_id));
              continue;
            }
          }
        }
        const Column& sc = output_schema.GetColumn(oc);
        if (store != nullptr && !sc.IsBool() &&
            (col_type == ValueType::kInt64 || col_type == ValueType::kDate) &&
            dst->CanAcceptForBp(dc)) {
          auto slice_tail_pad =
              [&](const uint8_t* ptr, size_t len,
                  std::span<const uint8_t> container) noexcept -> uint32_t {
            if (ptr == nullptr) {
              return static_cast<uint32_t>(kTileTailPadBytes);
            }
            const auto* cend = container.data() + container.size();
            if (ptr >= container.data() && ptr <= cend &&
                static_cast<size_t>(cend - ptr) >= len + kTileTailPadBytes) {
              return static_cast<uint32_t>(kTileTailPadBytes);
            }
            if (store->backing_mmap != nullptr &&
                store->backing_mmap->IsValid()) {
              const auto p = reinterpret_cast<uintptr_t>(ptr);
              const auto mb =
                  reinterpret_cast<uintptr_t>(store->backing_mmap->Data());
              const size_t msz = store->backing_mmap->Size();
              if (p >= mb && (p - mb) <= msz &&
                  (msz - (p - mb)) >= len + kTileTailPadBytes) {
                return static_cast<uint32_t>(kTileTailPadBytes);
              }
            }
            return 0U;
          };
          if (!cb.pax_native_bytes.empty() &&
              (cb.pax_scheme == PaxChunk::Scheme::kForBp ||
               cb.pax_scheme == PaxChunk::Scheme::kBitWeave)) {
            if (const auto pv =
                    LookupPaxPackedView(cb.pax_native_bytes, r0, pax_cache);
                pv.has_value() && pv->dictionary.empty() && pv->runs.empty() &&
                r0 >= pv->start_row &&
                (pv->row_count - (r0 - pv->start_row)) >= count &&
                pv->bits > 0U &&
                (pv->bits < 64U || pv->fastlanes || pv->base != 0) &&
                pv->deltas.size() <= UINT32_MAX &&
                (!pv->fastlanes ||
                 (r0 - pv->start_row) + count <= fastlanes::kTileSize)) {
              const TileForBpMeta meta{
                  .base = pv->base,
                  .first_row = r0 - pv->start_row,
                  .packed_bytes = static_cast<uint32_t>(pv->deltas.size()),
                  .bit_width = pv->bits,
                  .msb_first = pv->msb_first,
                  .fastlanes = pv->fastlanes,
                  .stride = 1,
              };
              const uint32_t align = PointerAlignmentUpTo64(pv->deltas.data());
              const uint32_t tail_pad = slice_tail_pad(
                  pv->deltas.data(), pv->deltas.size(), cb.pax_native_bytes);
              RETURN_IF_FAIL(dst->AppendForBp(
                  dc, pv->deltas.data(), meta, align, tail_pad,
                  BufferPin::Wrap(store), null_ptr, count,
                  cb.has_min_max && !cb.is_unsigned, cb.min_int, cb.max_int));
              RETURN_IF_FAIL(pin_col(tc));
              continue;
            }
          } else if (cb.dict == nullptr && !cb.is_unsigned &&
                     (std::endian::native == std::endian::little) &&
                     (cb.for_width == 1U || cb.for_width == 2U ||
                      cb.for_width == 4U) &&
                     cb.for_bytes.size() >=
                         static_cast<size_t>(block.row_count) * cb.for_width) {
            const uint8_t* ptr =
                cb.for_bytes.data() + (static_cast<size_t>(r0) * cb.for_width);
            const size_t len = count * cb.for_width;
            const TileForBpMeta meta{
                .base = cb.for_base,
                .first_row = 0,
                .packed_bytes = static_cast<uint32_t>(len),
                .bit_width = static_cast<uint8_t>(cb.for_width * 8U),
                .msb_first = false,
                .fastlanes = false,
                .stride = 1,
            };
            const uint32_t align = PointerAlignmentUpTo64(ptr);
            const uint32_t tail_pad = slice_tail_pad(ptr, len, cb.for_bytes);
            RETURN_IF_FAIL(dst->AppendForBp(
                dc, ptr, meta, align, tail_pad, BufferPin::Wrap(store),
                null_ptr, count, cb.has_min_max && !cb.is_unsigned, cb.min_int,
                cb.max_int));
            RETURN_IF_FAIL(pin_col(tc));
            continue;
          }
        }
      }
      const bool has_for_storage =
          cb.dict == nullptr &&
          ((cb.for_width == 0 && cb.has_min_max && cb.min_int == cb.max_int &&
            cb.min_int == cb.for_base) ||
           ((cb.for_width == 1 || cb.for_width == 2 || cb.for_width == 4) &&
            cb.for_bytes.size() >=
                static_cast<size_t>(block.row_count) * cb.for_width));
      if (cb.int_cells.empty() && !has_for_storage &&
          HasValidLSTablePaxBlock(cb, block.row_count)) {
        ASSIGN_OR_RETURN(const int64_t*, pax_data,
                         num_scratch.GetOrDecode(block, tc, cb));
        if (pax_data == nullptr) {
          return Status::kCorrupt;
        }
        if constexpr (!IsGather) {
          if (r0 > block.row_count || count > block.row_count - r0) {
            return Status::kCorrupt;
          }
          RETURN_IF_FAIL(dst->AppendInts(dc, /*is_unsigned=*/false,
                                         pax_data + r0, null_ptr, count));
        } else {
          for (size_t i = 0; i < count; ++i) {
            const size_t idx = rows[i];
            if (idx >= block.row_count) {
              return Status::kCorrupt;
            }
            ints[i] = pax_data[idx];
          }
          RETURN_IF_FAIL(dst->AppendInts(dc, /*is_unsigned=*/false, ints.data(),
                                         null_ptr, count));
        }
        continue;
      }
      const typename Dst::IntEnvelope int_env =
          (!cb.is_unsigned && cb.has_min_max && cb.min_int <= cb.max_int)
              ? typename Dst::IntEnvelope{.valid = true,
                                          .min_v = cb.min_int,
                                          .max_v = cb.max_int}
              : typename Dst::IntEnvelope{};
      if constexpr (!IsGather) {
        if (!cb.int_cells.empty()) {
          const int64_t* raw = cb.int_cells.data() + r0;
          if (null_ptr == nullptr && store != nullptr &&
              dst->CanAcceptBorrowedFlat(dc)) {
            const BufferPin extra_pin =
                (tc < col_pins.size()) ? col_pins[tc] : BufferPin{};
            RETURN_IF_FAIL(dst->AppendBorrowedFlatInt(
                dc, raw, PointerAlignmentUpTo64(raw), BufferPin::Wrap(store),
                extra_pin, count, int_env));
            continue;
          }
          RETURN_IF_FAIL(dst->AppendInts(dc, /*is_unsigned=*/false, raw,
                                         null_ptr, count, int_env));
          continue;
        }
        cb.MaterializeIntSlice(r0, count, ints.data());
        RETURN_IF_FAIL(dst->AppendInts(dc, /*is_unsigned=*/false, ints.data(),
                                       null_ptr, count, int_env));
      } else if (!cb.int_cells.empty()) {
        RETURN_IF_FAIL(dst->AppendIntsGather(dc, /*is_unsigned=*/false,
                                             cb.int_cells.data() + r0, rel_sel,
                                             null_ptr, count, int_env));
      } else {
        for (size_t i = 0; i < count; ++i) {
          ints[i] = cb.IntAt(rows[i]);
        }
        RETURN_IF_FAIL(dst->AppendInts(dc, /*is_unsigned=*/false, ints.data(),
                                       null_ptr, count, int_env));
      }
    }
  }
  dst->CommitRows(count);
  if (capture_positions) {
    RETURN_IF_FAIL(dst->EnsurePositions());
    for (size_t i = 0; i < count; ++i) {
      const auto off = static_cast<uint32_t>(rows[i]);
      dst->SetPosition(base_pos + i,
                       RowPosition{block.page_id, block.SlotAt(off)});
    }
  }
  return Status::kSuccess;
}
}  // namespace

template <bool IsGather>
Status ParallelTableScanSource::AppendLSTableBlockRows(
    const LSTablePageBlock& block, uint32_t r0, size_t count,
    const uint32_t* rel_sel, ScanTileWriter* dst, bool emit_only,
    std::vector<PaxPackedCacheEntry>* pax_cache,
    std::span<const BufferPin> col_pins) const {
  return AppendLSTableBlockRowsWithScratch<IsGather>(
      block, r0, count, rel_sel, dst, emit_only, output_schema_, emit_slots_,
      [this](size_t oc) noexcept { return TableColumnSlot(oc); },
      lstable_store_, lstable_dict_ids_, lstable_snapshot_.generation,
      capture_positions_, pax_cache, col_pins, /*pax_num_scratch=*/nullptr);
}

Status ParallelTableScanSource::AppendLSTableBlockSlice(
    const LSTablePageBlock& block, uint32_t r0, size_t take,
    ScanTileWriter* dst, bool emit_only,
    std::vector<PaxPackedCacheEntry>* pax_cache,
    std::span<const BufferPin> col_pins) const {
  return AppendLSTableBlockRows<false>(block, r0, take, nullptr, dst, emit_only,
                                       pax_cache, col_pins);
}

Status ParallelTableScanSource::AppendLSTableBlockGather(
    const LSTablePageBlock& block, uint32_t r0,
    const std::vector<uint32_t>& rel_sel, ScanTileWriter* dst, bool emit_only,
    std::vector<PaxPackedCacheEntry>* pax_cache,
    std::span<const BufferPin> col_pins) const {
  return AppendLSTableBlockRows<true>(block, r0, rel_sel.size(), rel_sel.data(),
                                      dst, emit_only, pax_cache, col_pins);
}

Status ParallelTableScanSource::ResolveWorkerLSTableColumn(
    PipelineContext* ctx, WorkerState* w, size_t bi, slot_t tc,
    std::optional<ValueType> expected_type) const {
  if (lstable_store_ == nullptr || table_ == nullptr ||
      bi >= lstable_store_->blocks.size() || !lstable_store_->HasColumn(tc)) {
    return Status::kCorrupt;
  }
  const size_t ncols = table_->GetSchema().ColumnCount();
  if (tc >= ncols) {
    return Status::kCorrupt;
  }
  const LSTablePageBlock& src_blk = lstable_store_->blocks[bi];
  if (!src_blk.columns.Contains(tc)) {
    return Status::kCorrupt;
  }
  if (w->lazy_block_idx != bi || w->lazy_store != lstable_store_.get()) {
    w->ResetLazyBlockCache();
    w->ResetPaxPackedCache();
    w->lazy_block.page_id = src_blk.page_id;
    w->lazy_block.page_lsn = src_blk.page_lsn;
    w->lazy_block.row_count = src_blk.row_count;
    w->lazy_block.has_any_null = src_blk.has_any_null;
    w->lazy_block.identity_slots = src_blk.identity_slots;
    RETURN_IF_FAIL(RunAllocSafe(
        [&]() {
          if (capture_positions_ && !src_blk.identity_slots) {
            w->lazy_block.slots = src_blk.slots;
          } else {
            w->lazy_block.slots.clear();
          }
          if (!lstable_store_->loaded_columns.empty()) {
            w->lazy_block.columns.Project(lstable_store_->column_offsets,
                                          src_blk.columns.Stored().size());
          } else {
            w->lazy_block.columns.resize(ncols);
          }
          w->lazy_col_resolved.assign(ncols, 0U);
        },
        "lazy columnar block scratch alloc failed"));
    w->lazy_block_idx = bi;
    w->lazy_store = lstable_store_.get();
  }
  if (w->lazy_col_resolved[tc] != 0U) {
    return Status::kSuccess;
  }
  if (!lstable_store_->ColumnIsLazy(tc)) {
    CopyLSTableColumnBlockShallow(src_blk.columns[tc],
                                  &w->lazy_block.columns[tc]);
    w->lazy_col_resolved[tc] = 1U;
    return Status::kSuccess;
  }
  std::vector<std::unique_ptr<LSTableLazyDecodedBlock>> transient;
  std::shared_ptr<const LSTableLazyDecodedBlock> cached;
  bool mem_limited = false;
  const LSTableColumnBlock* resolved = nullptr;
  RETURN_IF_FAIL(RunAllocSafe(
      [&]() {
        resolved = lstable_store_->ResolveBlockColumn(
            bi, tc, &transient, &mem_limited,
            ctx != nullptr ? &ctx->grant : nullptr, &cached);
      },
      "lazy columnar block decode alloc failed"));
  if (resolved == nullptr) {
    return mem_limited
               ? StatusError(StatusCode::kMemoryLimitExceeded,
                             "columnar block decode memory budget exceeded")
               : StatusError(StatusCode::kCorrupt,
                             "lazy columnar block decode failed");
  }
  const ValueType check_type =
      expected_type.value_or(table_->GetSchema().GetColumn(tc).Type());
  const bool valid =
      expected_type.has_value()
          ? ValidateLSTableColumnStorage(*resolved, check_type,
                                         src_blk.row_count,
                                         /*strict_dict_bounds=*/true)
          : (ValidateLSTableColumnStorage(*resolved, check_type,
                                          src_blk.row_count,
                                          /*strict_dict_bounds=*/true) ||
             ValidateLSTablePeekColumnStorage(*resolved, src_blk.row_count));
  if (!valid) {
    return StatusError(StatusCode::kCorrupt,
                       "lazy columnar block validation failed");
  }
  if (cached != nullptr) {
    // Hold the shared cached block while lazy_block borrows its buffers so
    // CLOCK eviction cannot free it under this worker.
    RETURN_IF_FAIL(RunAllocSafe(
        [&]() {
          if (w->lazy_transient_pins.size() < ncols) {
            w->lazy_transient_pins.resize(ncols);
          }
          w->lazy_transient_pins[tc] = BufferPin::Wrap(std::move(cached));
          w->has_lazy_transient_pins = true;
        },
        "lazy columnar block pin alloc failed"));
  } else if (!transient.empty()) {
    RETURN_IF_FAIL(RunAllocSafe(
        [&]() {
          if (w->lazy_transient_pins.size() < ncols) {
            w->lazy_transient_pins.resize(ncols);
          }
          if (transient.size() == 1U) {
            std::shared_ptr<const LSTableLazyDecodedBlock> owner(
                std::move(transient[0]));
            w->lazy_transient_pins[tc] = BufferPin::Wrap(std::move(owner));
          } else {
            auto owner = std::make_shared<
                std::vector<std::unique_ptr<LSTableLazyDecodedBlock>>>(
                std::move(transient));
            w->lazy_transient_pins[tc] = BufferPin::Wrap(std::move(owner));
          }
          w->has_lazy_transient_pins = true;
        },
        "lazy columnar block pin alloc failed"));
  }
  CopyLSTableColumnBlockShallow(*resolved, &w->lazy_block.columns[tc]);
  w->lazy_block.has_any_null = w->lazy_block.has_any_null || resolved->has_null;
  w->lazy_col_resolved[tc] = 1U;
  return Status::kSuccess;
}

std::span<const slot_t> ParallelTableScanSource::CompressedFilterColumns()
    const {
  if (!row_filter_batch_ || !row_filter_batch_->slot_count) return {};
  return std::span(row_filter_batch_->slots)
      .first(row_filter_batch_->slot_count);
}

namespace {
std::optional<PaxPackedView> ScanPackedView(
    const LSTableColumnBlock& cb, uint32_t r0, size_t take,
    std::vector<ParallelTableScanSource::PaxPackedCacheEntry>* pax_cache) {
  if (!JitPackedLayout::SupportsSelection(cb.type) || cb.is_unsigned ||
      (cb.has_null && cb.Nulls().size() < r0 + take))
    return std::nullopt;
  PaxPackedView view{};
  const bool floating = cb.type == ValueType::kDouble;
  if (!floating && !cb.pax_native_bytes.empty()) {
    const auto sub = LookupPaxPackedView(cb.pax_native_bytes, r0, pax_cache);
    if (!sub) return std::nullopt;
    view = *sub;
  } else if (!floating && cb.dict && cb.dict->active &&
             !cb.dict_codes.empty()) {
    const auto entries = cb.dict->IntEntries();
    if (entries.empty() || cb.dict_codes.size() < r0 + take)
      return std::nullopt;
    view = {cb.dict_codes,
            0,
            static_cast<uint32_t>(r0 + take),
            0,
            8,
            false,
            {reinterpret_cast<const uint8_t*>(entries.data()),
             entries.size_bytes()}};
  } else if (cb.HasRawIntCells()) {
    // Flat numeric words share the 64-bit decoder with a zero base. The
    // storage owner pins the cells for this call, including lazy blocks.
    if (cb.int_cells.size() < r0 + take) return std::nullopt;
    view = {{reinterpret_cast<const uint8_t*>(cb.int_cells.data()),
             cb.int_cells.size_bytes()},
            0,
            static_cast<uint32_t>(r0 + take),
            0,
            64,
            std::endian::native == std::endian::big};
  } else {
    if (floating || cb.dict ||
        (!cb.for_width && (!cb.has_min_max || cb.min_int != cb.max_int ||
                           cb.min_int != cb.for_base)) ||
        (cb.for_width != 0 && cb.for_width != 1 && cb.for_width != 2 &&
         cb.for_width != 4))
      return std::nullopt;
    view = {cb.for_bytes,
            0,
            static_cast<uint32_t>(r0 + take),
            cb.for_base,
            static_cast<uint8_t>(8 * cb.for_width),
            false};
  }
  return view;
}

// Only adjacent rows with identical payload AND validity in every projected
// column can share a representative. Each column can end its subregion at a
// different row. Discard marks beyond the shortest common prefix on export.
struct RunBoundaries {
  std::array<uint64_t, (kDefaultVectorSize + 63) / 64> words{};
  size_t length;

  void Mark(size_t row) { words[row / 64] |= uint64_t{1} << (row % 64); }

  bool Intersect(
      const LSTableColumnBlock& column, uint32_t r0,
      std::vector<ParallelTableScanSource::PaxPackedCacheEntry>* pax_cache) {
    auto view = ScanPackedView(column, r0, length, pax_cache);
    if (!view || view->bits || !view->dictionary.empty() || view->fastlanes)
      return false;
    const CodecDesc desc = BindPaxCodecDesc(
        view->runs.empty() ? PaxChunk::Scheme::kConst : PaxChunk::Scheme::kRle,
        column.type, BlockVisibility::kAllVisible, column.is_unsigned,
        column.has_null);
    const CodecAggPlan plan = CanPushCodecAggregate(desc, CodecAggKind::kCount,
                                                    /*pred_holds_all=*/true);
    if (!plan.weighted_const_or_rle) return false;
    const uint32_t offset = r0 - view->start_row;
    if (offset >= view->row_count) return false;
    length = std::min<size_t>(length, view->row_count - offset);
    if (length < 2) return false;
    if (!view->runs.empty()) {
      uint32_t pos = 0;
      while (pos < offset + length) {
        int64_t value;
        uint32_t count;
        if (!view->NextRun(&value, &count) || count > view->row_count - pos)
          return false;
        pos += count;
        if (pos > offset && pos < offset + length) Mark(pos - offset);
      }
    }
    if (column.has_null) {
      const auto* mask = column.Nulls().data() + r0;
      for (size_t i = 1; i < length; ++i)
        if (mask[i] != mask[i - 1]) Mark(i);
    }
    return true;
  }

  size_t Gather(std::span<uint32_t> starts, PipelineWeights& weights) const {
    size_t n = 1;
    starts[0] = 0;
    for (size_t base = 0; base < length; base += 64) {
      for (auto bits = words[base / 64]; bits; bits &= bits - 1) {
        const auto row = base + std::countr_zero(bits);
        if (row >= length) break;
        weights.values[n - 1] = row - starts[n - 1];
        starts[n++] = row;
      }
    }
    weights.values[n - 1] = length - starts[n - 1];
    return n < length ? n : 0;
  }
};

[[nodiscard]] size_t CountSameNullBits(const uint64_t* bm, uint32_t off,
                                       size_t max_len) noexcept {
  if (max_len == 0) return 0;
  const bool is_null = ((bm[off >> 6U] >> (off & 63U)) & 1ULL) != 0ULL;
  size_t run = 0;
  uint32_t pos = off;
  while (run < max_len) {
    const uint32_t bit = pos & 63U;
    const size_t avail = std::min<size_t>(max_len - run, 64U - bit);
    uint64_t w = bm[pos >> 6U] >> bit;
    if (is_null) w = ~w;
    if (avail < 64U) w |= (~uint64_t{0} << avail);
    const unsigned same = static_cast<unsigned>(std::countr_zero(w));
    run += same;
    if (same < avail) break;
    pos += static_cast<uint32_t>(avail);
  }
  return run;
}

struct EncodedRfCandidate {
  StageProgram::EncodedRfKind kind{StageProgram::EncodedRfKind::kNone};
  bool has_bounds{false};
  const uint64_t* words{nullptr};
  uint64_t word_mask{0ULL};
};

EncodedRfCandidate ClassifyEncodedRf(const RuntimeFilterGroup* group,
                                     ValueType type) noexcept {
  using RK = StageProgram::EncodedRfKind;
  if (group == nullptr ||
      (type != ValueType::kInt64 && type != ValueType::kDate &&
       type != ValueType::kTime)) {
    return {};
  }
  const RuntimeFilterGroup& grp = *group;
  if (grp.RejectsAll() || grp.IsDynamicallyBypassed()) return {};
  if (grp.has_dense_bits() && grp.has_bounds() && grp.Lo() <= grp.Hi() &&
      ((static_cast<uint64_t>(grp.Hi()) - static_cast<uint64_t>(grp.Lo())) >>
       6U) < grp.dense_bits_word_count()) {
    return {.kind = RK::kDenseBits,
            .has_bounds = true,
            .words = grp.dense_bits_data(),
            .word_mask = grp.dense_bits_word_count()};
  }
  if (grp.IsInlineBlockedBloom() && grp.BlockedBloomWords() != nullptr &&
      grp.BlockedBloomMask() <= UINT32_MAX &&
      ((grp.BlockedBloomMask() + 1ULL) & grp.BlockedBloomMask()) == 0ULL) {
    return {.kind = RK::kBloomWord,
            .has_bounds = grp.has_bounds(),
            .words = grp.BlockedBloomWords(),
            .word_mask = grp.BlockedBloomMask()};
  }
  if (!grp.IsInlineBlockedBloom() && !grp.has_dense_bits() &&
      grp.PartCount() == 1U && grp.Has(RuntimeFilterKind::kMinMax) &&
      grp.has_bounds()) {
    return {.kind = RK::kMinMax, .has_bounds = true};
  }
  return {};
}

constexpr size_t kInlineEncNullWords = (kDefaultVectorSize + 63U) / 64U;

struct EncodedColBuffers {
  std::vector<int64_t> rle_vals;
  std::vector<uint32_t> rle_ends;
  std::vector<uint64_t> rle_nulls;
  bool rle_has_null{false};
};

StatusOr<bool> PackEncodedColNulls(const LSTableColumnBlock& cb, uint32_t r0,
                                   size_t n, uint64_t* inline_buf,
                                   std::vector<uint64_t>* overflow_buf,
                                   const uint64_t** out_bm) {
  *out_bm = nullptr;
  if (!cb.has_null) return true;
  const size_t null_words = (n + 63U) / 64U;
  const std::span<const uint8_t> src = cb.Nulls();
  if (src.size() < r0 + n) return false;
  uint64_t* dst = nullptr;
  if (null_words <= kInlineEncNullWords) {
    dst = inline_buf;
  } else {
    RETURN_IF_FAIL(RunAllocSafe([&] { overflow_buf->resize(null_words); },
                                "packed filter null bitmap alloc failed"));
    dst = overflow_buf->data();
  }
  uint64_t any_null = 0ULL;
  for (size_t w = 0; w < null_words; ++w) {
    const size_t base = w * 64U;
    const size_t len = std::min<size_t>(64U, n - base);
    uint64_t word = 0ULL;
    for (size_t b = 0; b < len; ++b) {
      word |= static_cast<uint64_t>(src[r0 + base + b] != 0U) << b;
    }
    dst[w] = word;
    any_null |= word;
  }
  if (any_null != 0ULL) *out_bm = dst;
  return true;
}

StatusOr<bool> EncodePackedRleView(const PaxPackedView& view, uint32_t off,
                                   size_t n, const uint64_t* null_bm,
                                   EncodedColBuffers* rle_buf,
                                   StageProgram::EncodedReadSpec* out_spec,
                                   EncodedColRuntime* out_rt) {
  PaxPackedView cursor = view;
  const uint32_t end_off = off + static_cast<uint32_t>(n);
  uint32_t pos = 0;
  bool rok = true;
  RETURN_IF_FAIL(RunAllocSafe(
      [&] {
        rle_buf->rle_vals.clear();
        rle_buf->rle_ends.clear();
        rle_buf->rle_vals.reserve(std::min<size_t>(n, 64U));
        rle_buf->rle_ends.reserve(std::min<size_t>(n, 64U));
        if (null_bm != nullptr) {
          rle_buf->rle_nulls.assign((n + 63U) / 64U, 0ULL);
        }
      },
      "packed rle filter alloc failed"));
  rle_buf->rle_has_null = false;
  bool prev_null = false;
  while (pos < end_off) {
    int64_t rv = 0;
    uint32_t rlen = 0;
    if (!cursor.NextRun(&rv, &rlen) || rlen == 0U ||
        rlen > cursor.row_count - pos) {
      rok = false;
      break;
    }
    const uint32_t r_end = pos + rlen;
    if (r_end > off) {
      const uint32_t rel_b = std::max(pos, off) - off;
      const uint32_t rel_e = std::min(r_end, end_off) - off;
      uint32_t sub_p = rel_b;
      while (sub_p < rel_e) {
        uint32_t step = rel_e - sub_p;
        bool is_null = false;
        if (null_bm != nullptr) {
          is_null = ((null_bm[sub_p >> 6U] >> (sub_p & 63U)) & 1ULL) != 0ULL;
          step = static_cast<uint32_t>(CountSameNullBits(null_bm, sub_p, step));
        }
        const uint32_t sub_e = sub_p + step;
        if (!rle_buf->rle_vals.empty() && prev_null == is_null &&
            (is_null || rle_buf->rle_vals.back() == rv)) {
          rle_buf->rle_ends.back() = sub_e;
        } else {
          const size_t ri = rle_buf->rle_vals.size();
          rle_buf->rle_vals.push_back(is_null ? 0 : rv);
          rle_buf->rle_ends.push_back(sub_e);
          if (is_null) {
            rle_buf->rle_nulls[ri >> 6U] |= uint64_t{1} << (ri & 63U);
            rle_buf->rle_has_null = true;
          }
          prev_null = is_null;
        }
        sub_p = sub_e;
      }
    }
    pos = r_end;
  }
  if (!rok || rle_buf->rle_vals.empty()) return false;
  out_spec->kind = StageProgram::EncodedReadKind::kRle;
  out_spec->has_nulls = rle_buf->rle_has_null;
  out_rt->data = rle_buf->rle_vals.data();
  out_rt->aux_ptr = rle_buf->rle_ends.data();
  out_rt->null_bm = rle_buf->rle_has_null ? rle_buf->rle_nulls.data() : nullptr;
  out_rt->param1 = rle_buf->rle_vals.size();
  return true;
}

[[nodiscard]] bool EncodePackedNonRleView(
    const PaxPackedView& view, ValueType col_type, uint32_t off, size_t n,
    const uint64_t* null_bm, StageProgram::EncodedReadSpec* out_spec,
    EncodedColRuntime* out_rt) noexcept {
  using EK = StageProgram::EncodedReadKind;
  const bool floating = col_type == ValueType::kDouble;
  StageProgram::EncodedReadSpec rs;
  rs.is_f64 = floating;
  rs.has_nulls = null_bm != nullptr;
  EncodedColRuntime rt;
  rt.phys_rows = static_cast<uint32_t>(n);
  if (!view.dictionary.empty()) {
    if ((std::endian::native != std::endian::little) || view.msb_first ||
        (view.bits != 8U && view.bits != 16U && view.bits != 32U) ||
        (view.dictionary.size() % sizeof(int64_t)) != 0U ||
        view.dictionary.empty()) {
      return false;
    }
    const uint8_t cb_bytes = view.bits / 8U;
    const size_t byte_off = static_cast<size_t>(off) * cb_bytes;
    const size_t need = static_cast<size_t>(n) * cb_bytes;
    if (view.deltas.size() < byte_off + need) return false;
    const uint8_t* cptr = view.deltas.data() + byte_off;
    if ((reinterpret_cast<uintptr_t>(cptr) % cb_bytes) != 0U ||
        (reinterpret_cast<uintptr_t>(view.dictionary.data()) %
         alignof(uint64_t)) != 0U) {
      return false;
    }
    rs.kind = EK::kDict;
    rs.width_spec = cb_bytes;
    rt.data = cptr;
    rt.null_bm = null_bm;
    rt.aux_ptr = view.dictionary.data();
    rt.param1 = view.dictionary.size() / sizeof(int64_t);
  } else if (view.bits == 0U) {
    if (!rs.has_nulls) {
      rs.kind = EK::kConst;
      rs.const_is_null = false;
      rt.param0 = view.base;
    } else if (!floating) {
      rs.kind = EK::kForBp;
      rs.width_spec = 0U;
      rs.unit_stride = true;
      rs.zero_first_row = true;
      rt.null_bm = null_bm;
      rt.param0 = view.base;
      rt.param1 = 1ULL;
    } else {
      return false;
    }
  } else if (floating) {
    if (view.bits != 64U || view.msb_first ||
        (std::endian::native != std::endian::little) ||
        view.deltas.size() < (static_cast<size_t>(off) + n) * 8U) {
      return false;
    }
    const uint8_t* fptr = view.deltas.data() + (static_cast<size_t>(off) * 8U);
    if ((reinterpret_cast<uintptr_t>(fptr) % alignof(uint64_t)) != 0U) {
      return false;
    }
    rs.kind = EK::kFlat;
    rt.data = fptr;
    rt.null_bm = null_bm;
  } else if (view.bits == 64U && !view.fastlanes && view.base == 0 &&
             !view.msb_first && (std::endian::native == std::endian::little) &&
             view.deltas.size() >= (static_cast<size_t>(off) + n) * 8U &&
             (reinterpret_cast<uintptr_t>(view.deltas.data() +
                                          (static_cast<size_t>(off) * 8U)) %
              alignof(uint64_t)) == 0U) {
    rs.kind = EK::kFlat;
    rt.data = view.deltas.data() + (static_cast<size_t>(off) * 8U);
    rt.null_bm = null_bm;
  } else {
    if (view.fastlanes && off + n > fastlanes::kTileSize) return false;
    rs.kind = EK::kForBp;
    rs.width_spec = view.bits;
    rs.fastlanes = view.fastlanes;
    rs.msb_first = view.msb_first;
    rs.unit_stride = true;
    rs.zero_first_row = (off == 0U);
    rt.data = view.deltas.data();
    rt.null_bm = null_bm;
    rt.param0 = view.base;
    rt.param1 = 1ULL;
    rt.first_row = off;
  }
  *out_spec = rs;
  *out_rt = rt;
  return true;
}

const LambScalar& AlwaysTrueRfProgram() {
  static const LambScalar kProg = [] {
    LambScalar p;
    p.imm_words.push_back(1);
    p.code.push_back({LambScalar::Kind::kImm, 0, 0, BinaryOperation::kAdd,
                      ValueType::kInt64});
    p.SyncSlotCounts();
    return p;
  }();
  return kProg;
}
}  // namespace

StatusOr<bool> ParallelTableScanSource::TryApplyEncodedRuntimeFilters(
    PipelineContext* ctx, const LSTablePageBlock& rf_block, uint32_t r0,
    size_t take, std::span<uint32_t> in_sel, uint32_t* out_sel_buf,
    size_t* out_sel_n, std::vector<PaxPackedCacheEntry>* pax_cache,
    const PaxNumericScratch* pax_num_scratch, uint64_t* fused_rf_mask_out,
    uint64_t* skip_block_mask_io) const {
  if (fused_rf_mask_out != nullptr) *fused_rf_mask_out = 0ULL;
  if (out_sel_buf == nullptr || out_sel_n == nullptr) return false;
  if (in_sel.empty()) {
    *out_sel_n = 0;
    return true;
  }
  const size_t sel_n = in_sel.size();
  const size_t threshold = row_filter_batch_ ? row_filter_batch_->threshold
                                             : JitDefaultThresholdRows();
  if (sel_n > kDefaultVectorSize || take == 0U || take > UINT32_MAX - r0 ||
      r0 > rf_block.row_count || take > rf_block.row_count - r0 ||
      threshold == SIZE_MAX || !stage_jit_enabled_ || !StageEvalEnabled() ||
      !JitInt64Kernels::Available() || runtime_filters_.empty()) {
    return false;
  }
  using EK = StageProgram::EncodedReadKind;
  using RK = StageProgram::EncodedRfKind;
  constexpr size_t kMaxRfs = EncodedStageCache::kMaxEncodedRfs;
  std::array<StageProgram::EncodedReadSpec, kMaxRfs> col_specs{};
  std::array<EncodedColRuntime, kMaxRfs> col_rts{};
  std::array<slot_t, kMaxRfs> col_table_slots{};
  std::array<std::array<uint64_t, kInlineEncNullWords>, kMaxRfs>
      inline_null_words;
  std::optional<std::array<std::vector<uint64_t>, kMaxRfs>> overflow_null_words;
  std::optional<std::array<EncodedColBuffers, kMaxRfs>> rle_bufs;
  std::array<StageProgram::EncodedRfSpec, kMaxRfs> rf_specs{};
  std::array<EncodedRfRuntime, kMaxRfs> rf_rts{};
  std::array<uint64_t, kMaxRfs> rf_rejected{};
  std::array<size_t, kMaxRfs> rf_orig_idx{};
  size_t col_count = 0;
  size_t rf_count = 0;
  uint64_t fused_rf_mask = 0ULL;
  const size_t max_rfs = std::min<size_t>(runtime_filters_.size(), 64U);
  for (size_t rfi = 0; rfi < max_rfs && rf_count < kMaxRfs; ++rfi) {
    if (skip_block_mask_io != nullptr &&
        ((*skip_block_mask_io >> rfi) & 1ULL) != 0ULL) {
      continue;
    }
    const auto& rf = runtime_filters_[rfi];
    const EncodedRfCandidate cand = ClassifyEncodedRf(rf.group.get(), rf.type);
    if (cand.kind == RK::kNone) continue;
    if (!rf_block.columns.Contains(rf.table_col)) continue;
    const LSTableColumnBlock& rcb = rf_block.columns[rf.table_col];
    if (rcb.is_unsigned || rcb.type != rf.type) continue;
    size_t col_idx = col_count;
    for (size_t k = 0; k < col_count; ++k) {
      if (col_table_slots[k] == rf.table_col) {
        col_idx = k;
        break;
      }
    }
    if (col_idx == col_count) {
      if (col_count >= kMaxRfs) continue;
      const int64_t* cached_flat =
          pax_num_scratch != nullptr
              ? pax_num_scratch->FindCached(rf_block, rf.table_col, rcb)
              : nullptr;
      if (cached_flat != nullptr) {
        const uint64_t* rnull_bm = nullptr;
        if (rcb.has_null) {
          if (((take + 63U) / 64U) > kInlineEncNullWords &&
              !overflow_null_words.has_value()) {
            overflow_null_words.emplace();
          }
          std::vector<uint64_t>* ovf = overflow_null_words.has_value()
                                           ? &(*overflow_null_words)[col_idx]
                                           : nullptr;
          ASSIGN_OR_RETURN(bool, rnok,
                           PackEncodedColNulls(
                               rcb, r0, take, inline_null_words[col_idx].data(),
                               ovf, &rnull_bm));
          if (!rnok) continue;
        }
        col_specs[col_idx] = StageProgram::EncodedReadSpec{
            .kind = EK::kFlat,
            .is_f64 = false,
            .has_nulls = (rnull_bm != nullptr),
        };
        col_rts[col_idx] = EncodedColRuntime{
            .data = cached_flat + r0,
            .null_bm = rnull_bm,
            .phys_rows = static_cast<uint32_t>(take),
        };
      } else {
        auto sub = ScanPackedView(rcb, r0, take, pax_cache);
        if (!sub) continue;
        const uint32_t roff = r0 - sub->start_row;
        if (roff >= sub->row_count || sub->row_count - roff < take) continue;
        // Skip scalar random-access kForBp (especially FastLanes) unpacking
        // on PAX blocks before packing nulls or RLE buffers; C15a's one-time
        // SIMD block decode into `pax_num_scratch` + branchless `FilterBatch`
        // is faster.
        const bool is_for_bp = sub->runs.empty() && sub->dictionary.empty() &&
                               sub->bits != 0U &&
                               !(sub->bits == 64U && !sub->fastlanes &&
                                 sub->base == 0 && !sub->msb_first);
        if (is_for_bp && HasValidLSTablePaxBlock(rcb, rf_block.row_count)) {
          if (skip_block_mask_io != nullptr && pax_cache != nullptr &&
              !rcb.pax_native_bytes.empty()) {
            for (const auto& entry : *pax_cache) {
              if (entry.data == rcb.pax_native_bytes.data() &&
                  entry.size == rcb.pax_native_bytes.size() &&
                  entry.all_for_bp) {
                *skip_block_mask_io |= (uint64_t{1} << rfi);
                break;
              }
            }
          }
          continue;
        }
        const uint64_t* rnull_bm = nullptr;
        if (rcb.has_null) {
          if (((take + 63U) / 64U) > kInlineEncNullWords &&
              !overflow_null_words.has_value()) {
            overflow_null_words.emplace();
          }
          std::vector<uint64_t>* ovf = overflow_null_words.has_value()
                                           ? &(*overflow_null_words)[col_idx]
                                           : nullptr;
          ASSIGN_OR_RETURN(bool, rnok,
                           PackEncodedColNulls(
                               rcb, r0, take, inline_null_words[col_idx].data(),
                               ovf, &rnull_bm));
          if (!rnok) continue;
        }
        bool reok = false;
        if (!sub->runs.empty()) {
          if (!rle_bufs.has_value()) rle_bufs.emplace();
          col_specs[col_idx] = {};
          col_specs[col_idx].is_f64 = (rcb.type == ValueType::kDouble);
          col_specs[col_idx].has_nulls = (rnull_bm != nullptr);
          col_rts[col_idx] = {};
          col_rts[col_idx].phys_rows = static_cast<uint32_t>(take);
          ASSIGN_OR_RETURN(
              bool, rle_ok,
              EncodePackedRleView(*sub, roff, take, rnull_bm,
                                  &(*rle_bufs)[col_idx], &col_specs[col_idx],
                                  &col_rts[col_idx]));
          reok = rle_ok;
        } else {
          reok = EncodePackedNonRleView(*sub, rcb.type, roff, take, rnull_bm,
                                        &col_specs[col_idx], &col_rts[col_idx]);
        }
        if (!reok) continue;
      }
      col_table_slots[col_idx] = rf.table_col;
      ++col_count;
    }
    const RuntimeFilterGroup& grp = *rf.group;
    rf_specs[rf_count] = StageProgram::EncodedRfSpec{
        .col_idx = static_cast<uint8_t>(col_idx),
        .kind = cand.kind,
        .has_bounds = cand.has_bounds,
    };
    rf_rts[rf_count] = EncodedRfRuntime{
        .words = cand.words,
        .word_mask = cand.word_mask,
        .lo = grp.Lo(),
        .hi = grp.Hi(),
        .rejected_out = &rf_rejected[rf_count],
    };
    rf_orig_idx[rf_count] = rfi;
    fused_rf_mask |= (uint64_t{1} << rfi);
    ++rf_count;
  }
  if (rf_count == 0U) return false;
  auto no_check = [](const GuardedStageKernel::FrameGuardSpec&) noexcept {
    return false;
  };
  auto no_build = [](StageInputGuards*, GuardedStageKernel::FrameGuardSpec*,
                     const GuardedStageKernel::FrameGuardSpec**) noexcept
      -> const StageInputGuards* { return nullptr; };
  const auto [rf_jit, rf_below] = ResolveEncodedStage(
      encoded_rf_cache_, AlwaysTrueRfProgram(),
      std::span(col_specs).first(col_count), /*is_filter=*/true,
      /*allow_compile=*/false, /*observe_rows=*/true, /*row_counter=*/nullptr,
      sel_n, threshold, ctx, /*has_guard_source=*/false, no_check, no_build,
      std::span(rf_specs).first(rf_count), /*has_active_mask=*/false);
  (void)rf_below;
  if (rf_jit == nullptr) return false;
  RETURN_IF_FAIL(ctx->CheckCancelled());
  size_t out_n = 0;
  if (!rf_jit->Run(std::span(col_rts).first(col_count), nullptr, in_sel.data(),
                   sel_n, out_sel_buf, nullptr, nullptr, &out_n, nullptr,
                   std::span(rf_rts).first(rf_count)) ||
      out_n > sel_n) {
    return false;
  }
  RETURN_IF_FAIL(ctx->CheckCancelled());
  for (size_t j = 0; j < out_n; ++j) {
    out_sel_buf[j] = in_sel[out_sel_buf[j]];
  }
  for (size_t r = 0; r < rf_count; ++r) {
    if (rf_rejected[r] > 0ULL) {
      runtime_filters_[rf_orig_idx[r]].group->RecordRejected(rf_rejected[r]);
    }
  }
  if (fused_rf_mask_out != nullptr) *fused_rf_mask_out = fused_rf_mask;
  encoded_rf_fused_batches_.fetch_add(1, std::memory_order_relaxed);
  *out_sel_n = out_n;
  return true;
}

StatusOr<bool> ParallelTableScanSource::TryFilterPackedColumns(
    PipelineContext* ctx, std::span<const LSTableColumnBlock* const> columns,
    uint32_t r0, size_t& take, std::vector<uint32_t>* out_sel,
    std::vector<PaxPackedCacheEntry>* pax_cache,
    const LSTablePageBlock* rf_block, const uint64_t* active_mask,
    uint64_t* fused_rf_mask_out) const {
  if (fused_rf_mask_out != nullptr) *fused_rf_mask_out = 0ULL;
  if (!row_filter_batch_ || !take || take > UINT32_MAX - r0 ||
      columns.empty() || columns.size() != row_filter_batch_->slot_count)
    return false;
  const ScanPredicate* predicate = &*row_filter_batch_;
  std::array<PaxPackedView, kMaxJitCols> views{};
  std::array<JitPackedLayout, kMaxJitCols> layouts{};
  std::array<JitPackedInput, kMaxJitCols> inputs{};
  std::array<CodecDesc, kMaxJitCols> codec_descs{};
  std::array<uint32_t, kMaxJitCols> run_end{};
  bool has_runs = false, has_dict = false, has_for = false;
  size_t n = take;
  for (size_t i = 0; i < columns.size(); ++i) {
    const auto& cb = *columns[i];
    const Column& col_schema =
        table_->GetSchema().GetColumn(predicate->slots[i]);
    if (cb.type != col_schema.Type()) return false;
    auto sub = ScanPackedView(cb, r0, take, pax_cache);
    if (!sub) return false;
    auto& view = views[i];
    view = *sub;
    const auto offset = r0 - view.start_row;
    if (offset >= view.row_count) return false;
    n = std::min<size_t>(n, view.row_count - offset);
    const bool dict = !view.dictionary.empty();
    const bool floating = cb.type == ValueType::kDouble;
    layouts[i] = {view.bits, view.msb_first, dict, floating, view.fastlanes};
    inputs[i] = {view.deltas, offset, nullptr, view.base, view.dictionary, 0U};
    PaxChunk::Scheme scheme = PaxChunk::Scheme::kPlain;
    if (!view.runs.empty()) {
      has_runs = true;
      scheme = PaxChunk::Scheme::kRle;
    } else if (dict) {
      has_dict = true;
      scheme = PaxChunk::Scheme::kDict;
    } else if (!floating &&
               (!cb.HasRawIntCells() || !cb.pax_native_bytes.empty())) {
      has_for = true;
      scheme =
          view.bits == 0 ? PaxChunk::Scheme::kConst : PaxChunk::Scheme::kForBp;
    }
    const uint8_t width_bits = view.bits == 0 ? 64 : view.bits;
    codec_descs[i] = BindPaxCodecDesc(
        scheme, cb.type, BlockVisibility::kBitmask, col_schema.IsUnsigned(),
        cb.has_null, width_bits, col_schema.GetCollation(), /*dict_id=*/0,
        /*dict_gen=*/0,
        dict ? static_cast<uint32_t>(view.dictionary.size() / 8) : 0U,
        view.base);
  }
  if (active_mask != nullptr && n != take) return false;
  // Leave purely flat predicates to the flat stage and its promotion budget.
  if (!has_runs && !has_dict && !has_for) return false;
  // program.Valid() ran once in ScanPredicate's ctor;
  // only run allocation-free per-block codec boundary/collation checks here.
  std::array<bool, kMaxJitCols> run_level{};
  for (size_t i = 0; i < columns.size(); ++i) {
    if (!CodecBoundaryValid(codec_descs[i])) return false;
    const uint8_t req_coll =
        table_->GetSchema().GetColumn(predicate->slots[i]).GetCollation();
    const CodecPredPlan pred_plan =
        CanPushCodecPredicate(codec_descs[i], req_coll);
    if ((codec_descs[i].canonical_repr != CanonicalRepr::kFlat &&
         !pred_plan.can_push) ||
        pred_plan.empty_only || pred_plan.requires_exception_patches) {
      return false;
    }
    run_level[i] = pred_plan.run_level;
  }
  std::array<std::array<uint64_t, kInlineEncNullWords>, kMaxJitCols>
      inline_null_words;
  std::array<std::vector<uint64_t>, kMaxJitCols> overflow_null_words;
  bool nulls_packed = false;
  auto pack_nulls = [&]() -> StatusOr<bool> {
    if (nulls_packed) return true;
    nulls_packed = true;
    for (size_t i = 0; i < columns.size(); ++i) {
      if (!columns[i]->has_null) continue;
      const uint64_t* bm = nullptr;
      ASSIGN_OR_RETURN(
          bool, ok,
          PackEncodedColNulls(*columns[i], r0, n, inline_null_words[i].data(),
                              &overflow_null_words[i], &bm));
      if (!ok) return false;
      if (bm != nullptr) {
        inputs[i].nulls = bm;
        inputs[i].null_offset = 0U;
      }
    }
    return true;
  };
  const LambScalar& prog = predicate->cold.stage.program;
  bool can_try_enc =
      StageEvalEnabled() && JitInt64Kernels::Available() &&
      predicate->threshold != SIZE_MAX &&
      !platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT") &&
      !prog.NeedsArena() && !predicate->cold.stage.guard.is_unsigned &&
      prog.outputs.empty() && prog.num_inputs > 0U && prog.num_inputs <= 32U &&
      predicate->input_columns.size() == prog.num_inputs &&
      n <= kDefaultVectorSize;
  if (can_try_enc) {
    ASSIGN_OR_RETURN(bool, pok, pack_nulls());
    if (!pok) return false;
    std::array<EncodedColBuffers, kMaxJitCols> rle_bufs;
    std::array<StageProgram::EncodedReadSpec, kMaxJitCols> col_specs{};
    std::array<EncodedColRuntime, kMaxJitCols> col_rt{};
    using EK = StageProgram::EncodedReadKind;
    for (size_t i = 0; i < columns.size() && can_try_enc; ++i) {
      bool eok = false;
      if (!views[i].runs.empty()) {
        col_specs[i] = {};
        col_specs[i].is_f64 = (columns[i]->type == ValueType::kDouble);
        col_specs[i].has_nulls = (inputs[i].nulls != nullptr);
        col_rt[i] = {};
        col_rt[i].phys_rows = static_cast<uint32_t>(n);
        ASSIGN_OR_RETURN(bool, rle_ok,
                         EncodePackedRleView(views[i], inputs[i].first_row, n,
                                             inputs[i].nulls, &rle_bufs[i],
                                             &col_specs[i], &col_rt[i]));
        eok = rle_ok;
      } else {
        eok = EncodePackedNonRleView(views[i], columns[i]->type,
                                     inputs[i].first_row, n, inputs[i].nulls,
                                     &col_specs[i], &col_rt[i]);
      }
      if (!eok) {
        if (!views[i].runs.empty()) return false;
        can_try_enc = false;
      }
    }
    if (can_try_enc) {
      constexpr size_t kMaxEnc = ScanPredicate::kMaxEncodedInputs;
      std::array<StageProgram::EncodedReadSpec, kMaxEnc> enc_specs{};
      std::array<EncodedColRuntime, kMaxEnc> enc_cols{};
      for (size_t k = 0; k < prog.num_inputs; ++k) {
        const size_t ci = predicate->input_columns[k];
        if (ci >= columns.size()) {
          can_try_enc = false;
          break;
        }
        enc_specs[k] = col_specs[ci];
        enc_cols[k] = col_rt[ci];
      }
      if (can_try_enc) {
        std::vector<ZoneMap> enc_zm_storage;
        std::vector<Guard<const ZoneMap*>> enc_g_zms;
        auto check_packed_spec =
            [&](const GuardedStageKernel::FrameGuardSpec& spec) noexcept
            -> bool {
          if (spec.bounds.size() != prog.num_inputs) return false;
          if (!spec.frame_literals.empty()) {
            const auto& words = predicate->cold.literals.words;
            if (words.size() < spec.frame_literals.size() ||
                !std::equal(spec.frame_literals.begin(),
                            spec.frame_literals.end(), words.begin())) {
              return false;
            }
          }
          for (size_t k = 0; k < prog.num_inputs; ++k) {
            const auto& sb = spec.bounds[k];
            const auto& cb = *columns[predicate->input_columns[k]];
            const bool need_nn = sb.no_null || (k < spec.not_null.size() &&
                                                spec.not_null[k] != 0);
            if (need_nn && cb.has_null) {
              return false;
            }
            if (!sb.active) continue;
            if (cb.type != sb.type) {
              return false;
            }
            if (sb.type == ValueType::kDouble) {
              if (!cb.has_double_min_max || cb.has_nan ||
                  !std::isfinite(cb.min_double) ||
                  !std::isfinite(cb.max_double) ||
                  cb.min_double > cb.max_double || cb.min_double < sb.dlo ||
                  cb.max_double > sb.dhi) {
                return false;
              }
            } else {
              if (cb.is_unsigned || !cb.has_min_max ||
                  cb.min_int > cb.max_int || cb.min_int < sb.lo ||
                  cb.max_int > sb.hi) {
                return false;
              }
            }
          }
          return true;
        };
        auto build_packed_guards =
            [&](StageInputGuards* out_guards,
                GuardedStageKernel::FrameGuardSpec* out_spec_buf,
                const GuardedStageKernel::FrameGuardSpec** out_spec)
            -> const StageInputGuards* {
          const size_t nframe = std::min<size_t>(
              predicate->cold.literals.words.size(), prog.num_frame_slots);
          auto populate_packed = [&](bool preserve_no_null, bool* any_no_null) {
            enc_zm_storage.assign(prog.num_inputs, ZoneMap{});
            enc_g_zms.assign(prog.num_inputs, Guard<const ZoneMap*>(nullptr));
            out_spec_buf->bounds.assign(prog.num_inputs, {});
            out_spec_buf->not_null.clear();
            out_spec_buf->frame_literals.clear();
            bool any_guard = false;
            *any_no_null = false;
            for (size_t k = 0; k < prog.num_inputs; ++k) {
              const auto& cb = *columns[predicate->input_columns[k]];
              if (!cb.has_null) {
                *any_no_null = true;
              }
              ZoneMap raw_zm;
              bool has_raw_zm = false;
              if (!cb.is_unsigned && cb.has_min_max &&
                  (cb.type == ValueType::kInt64 ||
                   cb.type == ValueType::kDate ||
                   cb.type == ValueType::kTime) &&
                  cb.min_int <= cb.max_int) {
                if (cb.type == ValueType::kDate) {
                  raw_zm.AddDateRange(cb.min_int, cb.max_int, 1);
                } else {
                  raw_zm.AddIntRange(cb.min_int, cb.max_int, 1);
                }
                has_raw_zm = true;
              } else if (cb.type == ValueType::kDouble &&
                         cb.has_double_min_max && !cb.has_nan &&
                         std::isfinite(cb.min_double) &&
                         std::isfinite(cb.max_double) &&
                         cb.min_double <= cb.max_double) {
                raw_zm.AddDoubleRange(cb.min_double, cb.max_double,
                                      /*has_bounds=*/true, /*saw_nan=*/false,
                                      1);
                has_raw_zm = true;
              }
              const ZoneMap* wz = nullptr;
              if (has_raw_zm) {
                if (cb.has_null) {
                  raw_zm.AddNulls(1);
                }
                wz = BuildWidenedZoneMapGuard(&raw_zm, &enc_zm_storage[k],
                                              &out_spec_buf->bounds[k],
                                              preserve_no_null);
              }
              if (wz != nullptr) {
                enc_g_zms[k] = Guard<const ZoneMap*>(wz);
                any_guard = true;
              } else if (preserve_no_null && !cb.has_null) {
                InitUnconstrainedNonNullZoneMap(&enc_zm_storage[k]);
                enc_g_zms[k] = Guard<const ZoneMap*>(&enc_zm_storage[k]);
                if (out_spec_buf->not_null.empty()) {
                  out_spec_buf->not_null.assign(prog.num_inputs, 0);
                }
                out_spec_buf->not_null[k] = 1;
                any_guard = true;
              }
            }
            if (nframe > 0) {
              out_spec_buf->frame_literals.assign(
                  predicate->cold.literals.words.begin(),
                  predicate->cold.literals.words.begin() +
                      static_cast<std::ptrdiff_t>(nframe));
              any_guard = true;
            }
            if (!any_guard) return false;
            *out_guards = StageInputGuards{
                .zone_maps = std::span(enc_g_zms).first(prog.num_inputs),
                .frame_literals = out_spec_buf->frame_literals,
            };
            return true;
          };
          bool any_no_null = false;
          const bool pass1_ok =
              populate_packed(/*preserve_no_null=*/false, &any_no_null);
          if (!pass1_ok || !StageGuardUnlocksFact(prog, /*is_selection=*/true,
                                                  *out_guards)) {
            if (!any_no_null ||
                !populate_packed(/*preserve_no_null=*/true, &any_no_null) ||
                !StageGuardUnlocksFact(prog, /*is_selection=*/true,
                                       *out_guards)) {
              return nullptr;
            }
          }
          *out_spec = out_spec_buf;
          return out_guards;
        };
        // C15b: Keep the encoded predicate filter strictly decoupled from
        // runtime filters so SIMD, guards, C10 RLE refinement, and conjunct
        // splitting always run unmodified; apply fusible encoded RFs afterward
        // in a separate inlined pass over the surviving selection vector.
        const bool has_ext = active_mask != nullptr;
        const bool has_fusible_rf =
            rf_block != nullptr && fused_rf_mask_out != nullptr &&
            !runtime_filters_.empty() &&
            std::ranges::any_of(
                runtime_filters_, [](const IntRuntimeFilterEntry& rf) noexcept {
                  return ClassifyEncodedRf(rf.group.get(), rf.type).kind !=
                         StageProgram::EncodedRfKind::kNone;
                });
        // C10: when every predicate column is RLE or non-null const and the
        // common-refinement has < n / 4 intervals, evaluate the encoded JIT
        // stage over one representative row per interval and expand matches.
        bool all_rle_or_const = !has_ext && has_runs && n >= 4U;
        for (size_t i = 0; i < columns.size() && all_rle_or_const; ++i) {
          all_rle_or_const =
              col_specs[i].kind == EK::kRle || col_specs[i].kind == EK::kConst;
        }
        if (all_rle_or_const) {
          constexpr size_t kMaxRepRuns = kDefaultVectorSize / 4U;
          const size_t max_runs = std::min<size_t>(n / 4U, kMaxRepRuns);
          std::array<uint32_t, kMaxRepRuns> seg_starts;
          std::array<uint32_t, kMaxRepRuns> seg_ends;
          std::array<size_t, kMaxJitCols> cur_ri{};
          std::array<std::array<int64_t, kMaxRepRuns>, kMaxJitCols> rep_vals;
          std::array<std::array<uint64_t, (kMaxRepRuns + 63U) / 64U>,
                     kMaxJitCols>
              rep_nulls{};
          size_t common_runs = 0;
          uint32_t pos = 0;
          bool refine_ok = true;
          while (pos < n) {
            if (common_runs >= max_runs) {
              refine_ok = false;
              break;
            }
            uint32_t next_pos = static_cast<uint32_t>(n);
            for (size_t i = 0; i < columns.size(); ++i) {
              if (col_specs[i].kind != EK::kRle) continue;
              while (cur_ri[i] < rle_bufs[i].rle_ends.size() &&
                     rle_bufs[i].rle_ends[cur_ri[i]] <= pos) {
                ++cur_ri[i];
              }
              if (cur_ri[i] >= rle_bufs[i].rle_ends.size()) {
                refine_ok = false;
                break;
              }
              next_pos = std::min(next_pos, rle_bufs[i].rle_ends[cur_ri[i]]);
            }
            if (!refine_ok) break;
            seg_starts[common_runs] = pos;
            seg_ends[common_runs] = next_pos;
            for (size_t i = 0; i < columns.size(); ++i) {
              if (col_specs[i].kind != EK::kRle) continue;
              const size_t ri = cur_ri[i];
              rep_vals[i][common_runs] = rle_bufs[i].rle_vals[ri];
              if (rle_bufs[i].rle_has_null &&
                  ((rle_bufs[i].rle_nulls[ri >> 6U] >> (ri & 63U)) & 1ULL) !=
                      0ULL) {
                rep_nulls[i][common_runs >> 6U] |= uint64_t{1}
                                                   << (common_runs & 63U);
              }
            }
            ++common_runs;
            pos = next_pos;
          }
          if (refine_ok && pos == n && common_runs > 0U &&
              common_runs < max_runs) {
            std::array<StageProgram::EncodedReadSpec, kMaxEnc> rep_specs{};
            std::array<EncodedColRuntime, kMaxEnc> rep_cols{};
            for (size_t k = 0; k < prog.num_inputs; ++k) {
              const size_t ci = predicate->input_columns[k];
              if (col_specs[ci].kind == EK::kRle) {
                rep_specs[k].kind = EK::kFlat;
                rep_specs[k].is_f64 = col_specs[ci].is_f64;
                rep_specs[k].has_nulls = rle_bufs[ci].rle_has_null;
                rep_cols[k].data = rep_vals[ci].data();
                rep_cols[k].null_bm =
                    rle_bufs[ci].rle_has_null ? rep_nulls[ci].data() : nullptr;
                rep_cols[k].phys_rows = static_cast<uint32_t>(common_runs);
              } else {
                rep_specs[k] = col_specs[ci];
                rep_cols[k] = col_rt[ci];
                rep_cols[k].phys_rows = static_cast<uint32_t>(common_runs);
              }
            }
            const auto [rep_jit, rep_below] =
                predicate->threshold == SIZE_MAX
                    ? EncodedResolveResult{}
                    : ResolveEncodedStage(
                          predicate->encoded, prog,
                          std::span(rep_specs).first(prog.num_inputs),
                          /*is_filter=*/true, /*allow_compile=*/false,
                          /*observe_rows=*/true, /*row_counter=*/nullptr, n,
                          predicate->threshold, ctx,
                          /*has_guard_source=*/true, check_packed_spec,
                          build_packed_guards);
            if (rep_jit != nullptr) {
              RETURN_IF_FAIL(ctx->CheckCancelled());
              std::array<uint32_t, kMaxRepRuns> rep_sel{};
              size_t rep_out_n = 0;
              if (rep_jit->Run(std::span(rep_cols).first(prog.num_inputs),
                               predicate->cold.literals.data(), nullptr,
                               common_runs, rep_sel.data(), nullptr, nullptr,
                               &rep_out_n) &&
                  rep_out_n <= common_runs) {
                RETURN_IF_FAIL(ctx->CheckCancelled());
                out_sel->clear();
                out_sel->reserve(n);
                for (size_t j = 0; j < rep_out_n; ++j) {
                  const uint32_t si = rep_sel[j];
                  for (uint32_t r = seg_starts[si]; r < seg_ends[si]; ++r) {
                    out_sel->push_back(r);
                  }
                }
                take = n;
                ctx->lamb_encoded_jit_batches.fetch_add(
                    1, std::memory_order_relaxed);
                ctx->lamb_rle_jit_batches.fetch_add(1,
                                                    std::memory_order_relaxed);
                ctx->c10_run_aligned_batches.fetch_add(
                    1, std::memory_order_relaxed);
                ctx->c10_run_aligned_runs.fetch_add(common_runs,
                                                    std::memory_order_relaxed);
                return true;
              }
            } else if (rep_below) {
              return false;
            }
          }
        }
        const auto [enc_jit, below_threshold] =
            predicate->threshold == SIZE_MAX
                ? EncodedResolveResult{}
                : ResolveEncodedStage(
                      predicate->encoded, prog,
                      std::span(enc_specs).first(prog.num_inputs),
                      /*is_filter=*/true, /*allow_compile=*/false,
                      /*observe_rows=*/true, /*row_counter=*/nullptr, n,
                      predicate->threshold, ctx, /*has_guard_source=*/!has_ext,
                      check_packed_spec, build_packed_guards, {},
                      active_mask != nullptr);
        if (enc_jit != nullptr) {
          if (active_mask != nullptr && n > kDefaultVectorSize) {
            return false;
          }
          RETURN_IF_FAIL(ctx->CheckCancelled());
          // Stage active_mask output so a bailout never clobbers a caller's
          // live pre-filter selection vector.
          alignas(64) std::array<uint32_t, kDefaultVectorSize> staged_sel;
          const bool use_staged = active_mask != nullptr;
          uint32_t* jit_out = nullptr;
          if (use_staged) {
            jit_out = staged_sel.data();
          } else {
            out_sel->resize(n);
            jit_out = out_sel->data();
          }
          size_t out_n = 0;
          if (enc_jit->Run(std::span(enc_cols).first(prog.num_inputs),
                           predicate->cold.literals.data(), nullptr, n, jit_out,
                           nullptr, nullptr, &out_n, active_mask) &&
              out_n <= n) {
            RETURN_IF_FAIL(ctx->CheckCancelled());
            if (use_staged) {
              if (has_fusible_rf && out_n > 0U) {
                alignas(64) std::array<uint32_t, kDefaultVectorSize>
                    rf_staged_sel;
                size_t rf_out_n = 0;
                uint64_t fused_rf_mask = 0ULL;
                ASSIGN_OR_RETURN(
                    bool, rf_ok,
                    TryApplyEncodedRuntimeFilters(
                        ctx, *rf_block, r0, n,
                        std::span(staged_sel).first(out_n),
                        rf_staged_sel.data(), &rf_out_n, pax_cache,
                        /*pax_num_scratch=*/nullptr, &fused_rf_mask));
                if (!rf_ok) {
                  return false;
                }
                if (fused_rf_mask_out != nullptr) {
                  *fused_rf_mask_out = fused_rf_mask;
                }
                out_sel->assign(rf_staged_sel.data(),
                                rf_staged_sel.data() + rf_out_n);
              } else {
                out_sel->assign(staged_sel.data(), staged_sel.data() + out_n);
              }
            } else {
              out_sel->resize(out_n);
              if (has_fusible_rf && out_n > 0U) {
                alignas(64) std::array<uint32_t, kDefaultVectorSize>
                    rf_staged_sel;
                size_t rf_out_n = 0;
                uint64_t fused_rf_mask = 0ULL;
                ASSIGN_OR_RETURN(
                    bool, rf_ok,
                    TryApplyEncodedRuntimeFilters(
                        ctx, *rf_block, r0, n, *out_sel, rf_staged_sel.data(),
                        &rf_out_n, pax_cache, /*pax_num_scratch=*/nullptr,
                        &fused_rf_mask));
                if (rf_ok) {
                  if (rf_out_n == 0U) {
                    out_sel->clear();
                  } else if (rf_out_n < out_n) {
                    out_sel->assign(rf_staged_sel.data(),
                                    rf_staged_sel.data() + rf_out_n);
                  }
                  if (fused_rf_mask_out != nullptr) {
                    *fused_rf_mask_out = fused_rf_mask;
                  }
                }
              }
            }
            take = n;
            if (active_mask != nullptr) {
              encoded_active_mask_batches_.fetch_add(1,
                                                     std::memory_order_relaxed);
            }
            ctx->lamb_encoded_jit_batches.fetch_add(1,
                                                    std::memory_order_relaxed);
            if (has_runs)
              ctx->lamb_rle_jit_batches.fetch_add(1, std::memory_order_relaxed);
            if (has_dict)
              ctx->lamb_dict_jit_batches.fetch_add(1,
                                                   std::memory_order_relaxed);
            if (has_for)
              ctx->lamb_for_jit_batches.fetch_add(1, std::memory_order_relaxed);
            return true;
          }
          if (!use_staged) {
            out_sel->clear();
          }
        } else if (below_threshold && !has_ext) {
          return false;
        }
      }
    }
  }
  if (active_mask != nullptr) return false;
  const auto* kernel =
      predicate->BindPacked(std::span(layouts).first(columns.size()), n,
                            ctx ? ctx->JitSink() : JitCompileSink{});
  if (!kernel) return false;
  RETURN_IF_FAIL(ctx->CheckCancelled());
  {
    ASSIGN_OR_RETURN(bool, pok, pack_nulls());
    if (!pok) return false;
  }
  out_sel->resize(n);
  // A run is a constant (width zero). Each cursor advances independently
  // in its own subregion; split at the earliest run end across all keys.
  size_t count = 0;
  size_t rle_intervals = 0;
  bool used_row_level = false;
  for (size_t done = 0; done < n;) {
    size_t part = n - done;
    for (size_t i = 0; i < columns.size(); ++i) {
      auto& input = inputs[i];
      if (run_end[i] || !views[i].runs.empty()) {
        while (run_end[i] <= input.first_row) {
          uint32_t length;
          if (!views[i].NextRun(&input.base, &length) || !length ||
              length > views[i].row_count - run_end[i]) {
            out_sel->clear();
            return false;
          }
          run_end[i] += length;
        }
        part = std::min<size_t>(part, run_end[i] - input.first_row);
      }
    }
    bool all_const_cols = has_runs;
    for (size_t i = 0; i < columns.size() && all_const_cols; ++i) {
      all_const_cols = run_level[i] || views[i].bits == 0;
    }
    if (all_const_cols && part > 1) {
      size_t sub_done = 0;
      while (sub_done < part) {
        ++rle_intervals;
        size_t sub = part - sub_done;
        for (size_t i = 0; i < columns.size(); ++i) {
          const uint64_t* nulls = inputs[i].nulls;
          if (!nulls) continue;
          sub = CountSameNullBits(nulls, inputs[i].null_offset, sub);
        }
        uint32_t one_kept = 0;
        const auto kept = kernel->RunPackedSelection(
            std::span(inputs).first(columns.size()), 1,
            predicate->cold.literals.data(), &one_kept);
        if (kept > 1) {
          out_sel->clear();
          return false;
        }
        if (kept == 1) {
          for (size_t k = 0; k < sub; ++k) {
            (*out_sel)[count + k] = static_cast<uint32_t>(done + sub_done + k);
          }
          count += sub;
        }
        sub_done += sub;
        for (auto& input : std::span(inputs).first(columns.size())) {
          input.first_row += static_cast<uint32_t>(sub);
          if (input.nulls) input.null_offset += static_cast<uint32_t>(sub);
        }
      }
      done += part;
      continue;
    }
    if (has_runs && all_const_cols && part == 1) {
      ++rle_intervals;
    } else {
      used_row_level = true;
    }
    const auto kept = kernel->RunPackedSelection(
        std::span(inputs).first(columns.size()), part,
        predicate->cold.literals.data(), out_sel->data() + count);
    if (kept > part) {
      // Replay the entire slice. Neither the input cursor nor any prefix
      // of the logical selection has been published.
      out_sel->clear();
      return false;
    }
    if (done)
      for (size_t k = 0; k < kept; ++k)
        (*out_sel)[count + k] += static_cast<uint32_t>(done);
    count += kept;
    done += part;
    if (done != n)
      for (auto& input : std::span(inputs).first(columns.size())) {
        input.first_row += static_cast<uint32_t>(part);
        if (input.nulls) input.null_offset += static_cast<uint32_t>(part);
      }
  }
  RETURN_IF_FAIL(ctx->CheckCancelled());
  take = n;
  out_sel->resize(count);
  if (has_runs) {
    ctx->lamb_rle_jit_batches.fetch_add(1, std::memory_order_relaxed);
    if (!used_row_level && rle_intervals > 0 && rle_intervals * 4U <= n) {
      ctx->c10_run_aligned_batches.fetch_add(1, std::memory_order_relaxed);
      ctx->c10_run_aligned_runs.fetch_add(rle_intervals,
                                          std::memory_order_relaxed);
    }
  }
  if (has_dict)
    ctx->lamb_dict_jit_batches.fetch_add(1, std::memory_order_relaxed);
  if (has_for)
    ctx->lamb_for_jit_batches.fetch_add(1, std::memory_order_relaxed);
  return true;
}

namespace {

[[nodiscard]] uint16_t ReadPaxLe16(const uint8_t* p) noexcept {
  return static_cast<uint16_t>(p[0]) | (static_cast<uint16_t>(p[1]) << 8);
}

[[nodiscard]] uint32_t ReadPaxLe32(const uint8_t* p) noexcept {
  return static_cast<uint32_t>(p[0]) | (static_cast<uint32_t>(p[1]) << 8) |
         (static_cast<uint32_t>(p[2]) << 16) |
         (static_cast<uint32_t>(p[3]) << 24);
}

[[nodiscard]] uint64_t ReadPaxLe64(const char* p) noexcept {
  uint64_t v = 0;
  for (int i = 0; i < 8; ++i) {
    v |= static_cast<uint64_t>(static_cast<uint8_t>(p[i])) << (i * 8);
  }
  return v;
}

[[nodiscard]] std::optional<PaxPredOp> ToPaxPredOp(BO op) noexcept {
  switch (op) {
    case BO::kEquals:
      return PaxPredOp::kEq;
    case BO::kNotEquals:
      return PaxPredOp::kNe;
    case BO::kLessThan:
      return PaxPredOp::kLt;
    case BO::kLessThanEquals:
      return PaxPredOp::kLe;
    case BO::kGreaterThan:
      return PaxPredOp::kGt;
    case BO::kGreaterThanEquals:
      return PaxPredOp::kGe;
    default:
      return std::nullopt;
  }
}

struct PaxSubRegionSlice {
  PaxChunk::Scheme scheme{PaxChunk::Scheme::kPlain};
  uint32_t param{0};
  uint32_t start_row{0};
  uint32_t row_count{0};
  const char* data{nullptr};
  size_t len{0};
  uint32_t overlap_begin{0};
  uint32_t overlap_end{0};
};

// Visits every PAX sub-region intersecting [r0, r0 + take) from either the
// owned in-memory PaxNativeBlock or the zero-copy mmap pax_native_bytes slice.
// Returns true only when the full [r0, r0 + take) window is validly covered.
template <typename Fn>
[[nodiscard]] bool ForEachPaxSubRegion(const LSTableColumnBlock& cb,
                                       uint32_t r0, size_t take, Fn&& fn) {
  if (take == 0) return true;
  if (take > UINT32_MAX - r0) return false;
  const uint32_t range_end = r0 + static_cast<uint32_t>(take);
  size_t covered = 0;
  if (cb.pax_native != nullptr) {
    if (cb.pax_native->type != cb.type ||
        cb.pax_native->total_rows < range_end) {
      return false;
    }
    uint32_t pos = 0;
    for (const PaxNativeSubRegion& sub : cb.pax_native->subs) {
      if (sub.row_count == 0 ||
          sub.row_count > cb.pax_native->total_rows - pos) {
        return false;
      }
      const uint32_t sub_end = pos + sub.row_count;
      if (sub_end > r0 && pos < range_end) {
        const uint32_t ov_b = std::max(r0, pos) - pos;
        const uint32_t ov_e = std::min(range_end, sub_end) - pos;
        if (!fn(PaxSubRegionSlice{sub.scheme, sub.param, pos, sub.row_count,
                                  sub.bytes.data(), sub.bytes.size(), ov_b,
                                  ov_e})) {
          return false;
        }
        covered += (ov_e - ov_b);
      }
      pos = sub_end;
    }
    return pos == cb.pax_native->total_rows && covered == take;
  }
  const std::span<const uint8_t> raw = cb.pax_native_bytes;
  if (raw.size() < 8 || raw[0] != kPaxNativeWireVersion ||
      static_cast<ValueType>(raw[1]) != cb.type) {
    return false;
  }
  const uint16_t sub_count = ReadPaxLe16(raw.data() + 2);
  const uint32_t total_rows = ReadPaxLe32(raw.data() + 4);
  if (total_rows < range_end) return false;
  size_t off = 8;
  uint32_t pos = 0;
  for (uint16_t si = 0; si < sub_count; ++si) {
    if (raw.size() - off < 13) return false;
    const uint8_t sraw = raw[off];
    if (sraw >= kPaxSchemeCount) return false;
    const uint32_t param = ReadPaxLe32(raw.data() + off + 1);
    const uint32_t row_count = ReadPaxLe32(raw.data() + off + 5);
    const uint32_t byte_len = ReadPaxLe32(raw.data() + off + 9);
    off += 13;
    if (row_count == 0 || row_count > PaxChunk::kRowGroupSize ||
        row_count > total_rows - pos || byte_len > raw.size() - off) {
      return false;
    }
    const uint32_t sub_end = pos + row_count;
    if (sub_end > r0 && pos < range_end) {
      const uint32_t ov_b = std::max(r0, pos) - pos;
      const uint32_t ov_e = std::min(range_end, sub_end) - pos;
      if (!fn(PaxSubRegionSlice{static_cast<PaxChunk::Scheme>(sraw), param, pos,
                                row_count,
                                reinterpret_cast<const char*>(raw.data() + off),
                                byte_len, ov_b, ov_e})) {
        return false;
      }
      covered += (ov_e - ov_b);
    }
    off += byte_len;
    pos = sub_end;
  }
  return pos == total_rows && off == raw.size() && covered == take;
}

[[nodiscard]] bool HasPaxSchemeCovering(const LSTableColumnBlock& cb,
                                        uint32_t r0, size_t take,
                                        PaxChunk::Scheme scheme) {
  if (cb.pax_native == nullptr && cb.pax_native_bytes.empty()) return false;
  return ForEachPaxSubRegion(cb, r0, take, [&](const PaxSubRegionSlice& sub) {
    return sub.scheme == scheme;
  });
}

// C4: evaluate a <= 16-entry integer dictionary predicate using the symmetric
// AVX2 pshufb / NEON tbl1 LUT shuffle helper (`ApplyPaxDictFunctor16`).
[[nodiscard]] bool EvalPaxDict16IntSub(const PaxSubRegionSlice& sub,
                                       bool is_unsigned, PaxPredOp op,
                                       int64_t target, uint8_t* out_match) {
  if (sub.data == nullptr || sub.row_count == 0 ||
      sub.row_count > PaxChunk::kRowGroupSize || sub.len < 2) {
    return false;
  }
  const auto ncodes = static_cast<uint16_t>(
      (static_cast<uint16_t>(static_cast<uint8_t>(sub.data[0])) << 8) |
      static_cast<uint16_t>(static_cast<uint8_t>(sub.data[1])));
  if (ncodes == 0 || ncodes > 16) return false;
  const int cw = std::bit_width(static_cast<unsigned>(ncodes - 1U));
  const size_t code_bytes =
      ((static_cast<size_t>(sub.row_count) * static_cast<size_t>(cw)) + 7U) /
      8U;
  if (sub.len < 2U + code_bytes + (static_cast<size_t>(ncodes) * 8U)) {
    return false;
  }
  const char* dict = sub.data + 2U + code_bytes;
  std::array<uint8_t, 16> entry_values{};
  std::array<uint8_t, 16> entry_errors{};
  auto eval_cmp = [&](int64_t lhs) noexcept -> bool {
    if (is_unsigned) {
      const auto a = static_cast<uint64_t>(lhs);
      const auto b = static_cast<uint64_t>(target);
      switch (op) {
        case PaxPredOp::kEq:
          return a == b;
        case PaxPredOp::kNe:
          return a != b;
        case PaxPredOp::kLt:
          return a < b;
        case PaxPredOp::kLe:
          return a <= b;
        case PaxPredOp::kGt:
          return a > b;
        case PaxPredOp::kGe:
          return a >= b;
      }
      return false;
    }
    switch (op) {
      case PaxPredOp::kEq:
        return lhs == target;
      case PaxPredOp::kNe:
        return lhs != target;
      case PaxPredOp::kLt:
        return lhs < target;
      case PaxPredOp::kLe:
        return lhs <= target;
      case PaxPredOp::kGt:
        return lhs > target;
      case PaxPredOp::kGe:
        return lhs >= target;
    }
    return false;
  };
  for (uint16_t c = 0; c < ncodes; ++c) {
    const auto v =
        static_cast<int64_t>(ReadPaxLe64(dict + (static_cast<size_t>(c) * 8U)));
    entry_values[c] = eval_cmp(v) ? 1U : 0U;
  }
  std::array<uint8_t, PaxChunk::kRowGroupSize> errs{};
  if (!ApplyPaxDictFunctor16(
          sub.data, sub.len, sub.row_count,
          std::span<const uint8_t>(entry_values.data(), ncodes),
          std::span<const uint8_t>(entry_errors.data(), ncodes), out_match,
          errs.data())) {
    return false;
  }
  for (uint32_t i = 0; i < sub.row_count; ++i) {
    if (errs[i] != 0U) return false;
  }
  return true;
}

// C3/C4: integer predicate evaluation directly over compressed PAX sub-regions.
[[nodiscard]] bool EvalPaxIntSlice(const LSTableColumnBlock& cb, uint32_t r0,
                                   size_t take, BO op, int64_t rhs,
                                   uint8_t* out_mask) {
  if (take > kDefaultVectorSize ||
      (cb.pax_native == nullptr && cb.pax_native_bytes.empty())) {
    return false;
  }
  const auto pax_op = ToPaxPredOp(op);
  if (!pax_op.has_value()) return false;
  std::array<uint8_t, PaxChunk::kRowGroupSize> sub_dict_mask{};
  std::vector<uint8_t> sub_match;
  return ForEachPaxSubRegion(cb, r0, take, [&](const PaxSubRegionSlice& sub) {
    const uint32_t dst_off = sub.start_row + sub.overlap_begin - r0;
    const uint32_t ov_len = sub.overlap_end - sub.overlap_begin;
    if ((sub.scheme == PaxChunk::Scheme::kDict ||
         sub.scheme == PaxChunk::Scheme::kOpDict) &&
        EvalPaxDict16IntSub(sub, cb.is_unsigned, *pax_op, rhs,
                            sub_dict_mask.data())) {
      std::memcpy(out_mask + dst_off, sub_dict_mask.data() + sub.overlap_begin,
                  ov_len);
      return true;
    }
    if (sub.scheme != PaxChunk::Scheme::kConst &&
        sub.scheme != PaxChunk::Scheme::kRle &&
        sub.scheme != PaxChunk::Scheme::kForBp &&
        sub.scheme != PaxChunk::Scheme::kDict &&
        sub.scheme != PaxChunk::Scheme::kOpDict) {
      return false;
    }
    if (!EvalPaxSubRegionIntPred(sub.data, sub.len, sub.scheme, sub.param,
                                 sub.row_count, cb.is_unsigned, *pax_op, rhs,
                                 &sub_match) ||
        sub_match.size() != sub.row_count) {
      return false;
    }
    std::memcpy(out_mask + dst_off, sub_match.data() + sub.overlap_begin,
                ov_len);
    return true;
  });
}

enum class IntBoundKind : uint8_t { kNone, kLower, kUpper };

struct InclusiveIntBound {
  IntBoundKind kind{IntBoundKind::kNone};
  bool empty{false};
  int64_t value{0};
};

// Converts an integer comparison bound into an inclusive bound without signed
// or unsigned wrap-around. Sets `empty` when no value in the column domain can
// satisfy the strict bound (e.g. `x > INT64_MAX`, `x < INT64_MIN`, `x < 0u`).
[[nodiscard]] InclusiveIntBound ToInclusiveIntBound(BO op, int64_t rhs,
                                                    bool is_unsigned) noexcept {
  if (op == BO::kGreaterThanEquals) {
    return {IntBoundKind::kLower, false, rhs};
  }
  if (op == BO::kLessThanEquals) {
    return {IntBoundKind::kUpper, false, rhs};
  }
  if (is_unsigned) {
    const auto u = static_cast<uint64_t>(rhs);
    if (op == BO::kGreaterThan) {
      if (u == std::numeric_limits<uint64_t>::max()) {
        return {IntBoundKind::kLower, true, 0};
      }
      return {IntBoundKind::kLower, false, static_cast<int64_t>(u + 1U)};
    }
    if (op == BO::kLessThan) {
      if (u == 0U) {
        return {IntBoundKind::kUpper, true, 0};
      }
      return {IntBoundKind::kUpper, false, static_cast<int64_t>(u - 1U)};
    }
    return {};
  }
  if (op == BO::kGreaterThan) {
    if (rhs == std::numeric_limits<int64_t>::max()) {
      return {IntBoundKind::kLower, true, 0};
    }
    return {IntBoundKind::kLower, false, rhs + 1};
  }
  if (op == BO::kLessThan) {
    if (rhs == std::numeric_limits<int64_t>::min()) {
      return {IntBoundKind::kUpper, true, 0};
    }
    return {IntBoundKind::kUpper, false, rhs - 1};
  }
  return {};
}

// C3: inclusive integer BETWEEN evaluation directly over compressed PAX
// sub-regions (`lo <= x && x <= hi`). Sub-regions carry no NULL bitmap; callers
// apply 3VL NULL masking.
[[nodiscard]] bool EvalPaxIntBetweenSlice(const LSTableColumnBlock& cb,
                                          uint32_t r0, size_t take, int64_t lo,
                                          int64_t hi, uint8_t* out_mask) {
  if (take > kDefaultVectorSize ||
      (cb.pax_native == nullptr && cb.pax_native_bytes.empty())) {
    return false;
  }
  std::vector<uint8_t> sub_match;
  return ForEachPaxSubRegion(cb, r0, take, [&](const PaxSubRegionSlice& sub) {
    if (sub.scheme != PaxChunk::Scheme::kConst &&
        sub.scheme != PaxChunk::Scheme::kRle &&
        sub.scheme != PaxChunk::Scheme::kForBp &&
        sub.scheme != PaxChunk::Scheme::kDict &&
        sub.scheme != PaxChunk::Scheme::kOpDict) {
      return false;
    }
    if (!EvalPaxSubRegionIntBetween(sub.data, sub.len, sub.scheme, sub.param,
                                    sub.row_count, cb.is_unsigned, lo, hi,
                                    &sub_match) ||
        sub_match.size() != sub.row_count) {
      return false;
    }
    const uint32_t dst_off = sub.start_row + sub.overlap_begin - r0;
    std::memcpy(out_mask + dst_off, sub_match.data() + sub.overlap_begin,
                sub.overlap_end - sub.overlap_begin);
    return true;
  });
}

// C3 (LN-15): ALP binary64 predicate pushdown with per-patch exception eval.
[[nodiscard]] bool EvalPaxAlpDoubleSlice(const LSTableColumnBlock& cb,
                                         uint32_t r0, size_t take, BO op,
                                         double rhs, uint8_t* out_mask) {
  if (take > kDefaultVectorSize ||
      (cb.pax_native == nullptr && cb.pax_native_bytes.empty())) {
    return false;
  }
  const auto pax_op = ToPaxPredOp(op);
  if (!pax_op.has_value()) return false;
  const CodecDesc desc = BindPaxCodecDesc(PaxChunk::Scheme::kAlp, cb.type,
                                          BlockVisibility::kBitmask,
                                          /*is_unsigned=*/false, cb.has_null);
  const CodecPredPlan pred_plan = CanPushCodecPredicate(
      desc, /*required_collation=*/0, /*is_empty_check=*/false,
      /*has_exception_patch_path=*/true);
  if (!pred_plan.can_push || !pred_plan.requires_exception_patches) {
    return false;
  }
  std::vector<uint8_t> sub_match;
  return ForEachPaxSubRegion(cb, r0, take, [&](const PaxSubRegionSlice& sub) {
    if (sub.scheme != PaxChunk::Scheme::kAlp) return false;
    if (!EvalPaxSubRegionAlpDoublePred(sub.data, sub.len, sub.row_count,
                                       *pax_op, rhs, &sub_match) ||
        sub_match.size() != sub.row_count) {
      return false;
    }
    const uint32_t dst_off = sub.start_row + sub.overlap_begin - r0;
    std::memcpy(out_mask + dst_off, sub_match.data() + sub.overlap_begin,
                sub.overlap_end - sub.overlap_begin);
    return true;
  });
}

// C3: FSST empty-string-only predicate pushdown (compressed len == 0).
[[nodiscard]] bool EvalPaxEmptyVarcharSlice(const LSTableColumnBlock& cb,
                                            uint32_t r0, size_t take,
                                            bool want_empty,
                                            uint8_t* out_mask) {
  if (take > kDefaultVectorSize ||
      (cb.pax_native == nullptr && cb.pax_native_bytes.empty())) {
    return false;
  }
  const CodecDesc desc = BindPaxCodecDesc(
      PaxChunk::Scheme::kFsst, ValueType::kVarChar, BlockVisibility::kBitmask,
      /*is_unsigned=*/false, cb.has_null);
  const CodecPredPlan pred_plan = CanPushCodecPredicate(
      desc, /*required_collation=*/0, /*is_empty_check=*/true,
      /*has_exception_patch_path=*/false);
  if (!pred_plan.can_push || !pred_plan.empty_only) {
    return false;
  }
  std::vector<uint8_t> sub_empty;
  return ForEachPaxSubRegion(cb, r0, take, [&](const PaxSubRegionSlice& sub) {
    if (sub.scheme != PaxChunk::Scheme::kFsst) return false;
    if (!EvalPaxSubRegionEmptyVarchar(sub.data, sub.len, sub.scheme,
                                      sub.row_count, &sub_empty) ||
        sub_empty.size() != sub.row_count) {
      return false;
    }
    const uint32_t dst_off = sub.start_row + sub.overlap_begin - r0;
    const uint32_t ov_len = sub.overlap_end - sub.overlap_begin;
    for (uint32_t k = 0; k < ov_len; ++k) {
      const bool is_emp = sub_empty[sub.overlap_begin + k] != 0U;
      out_mask[dst_off + k] = (is_emp == want_empty) ? 1U : 0U;
    }
    return true;
  });
}

// Evaluates supported simple/membership/IS NOT NULL predicates, residual-free
// disjunctive branches, uncovered base peeks, and integer runtime filters
// directly over an LSTable block slice [r0, r0 + take) (take <=
// kDefaultVectorSize). When `exact_only` is true, validates every predicate
// upfront and returns false (without touching runtime filters) if anything
// requires fallback. When `exact_only` is false, acts as a sound pre-filter
// before decoding `typed_chunk`, skipping unsupported predicates and leaving
// `first` true if no predicate narrowed the slice.
template <typename TableSlotFn, typename RuntimeFilters>
bool EvalLSTableBlockFilter(
    const LSTablePageBlock& block, uint32_t r0, size_t take,
    const Schema& output_schema, TableSlotFn&& table_slot,
    std::span<const IntegerPeekCompare> peek_compares,
    size_t base_peek_compare_count,
    const relational_detail::CompiledScanFilter* row_filter,
    const RuntimeFilters& runtime_filters, bool exact_only,
    bool apply_runtime_filters, bool apply_uncovered_peeks, bool& first,
    std::vector<uint32_t>* out_sel, PipelineContext* ctx = nullptr,
    AdaptiveClusterState* adaptive = nullptr,
    ParallelTableScanSource::PaxNumericScratch* pax_num_scratch = nullptr,
    Status* fatal_err = nullptr, uint64_t skip_rf_mask = 0ULL) {
  ParallelTableScanSource::PaxNumericScratch local_pax_scratch;
  if (pax_num_scratch == nullptr && ctx != nullptr) {
    local_pax_scratch.BindGrant(&ctx->grant);
  }
  ParallelTableScanSource::PaxNumericScratch& num_scratch =
      pax_num_scratch != nullptr ? *pax_num_scratch : local_pax_scratch;
  const size_t col_count = output_schema.ColumnCount();
  auto is_supported_simple =
      [&](const relational_detail::SimpleComparePredicate& p) -> bool {
    const bool is_like = (p.op == BO::kLike || p.op == BO::kNotLike);
    if (p.column >= col_count || (!p.column_payload && p.constant.IsNull()) ||
        (!IsSimpleCmpOp(p.op) && !is_like)) {
      return false;
    }
    const Column& sc = output_schema.GetColumn(p.column);
    const LSTableColumnBlock& cb = block.columns[table_slot(p.column)];
    if (p.column_payload) {
      if (p.right_column >= col_count || is_like) {
        return false;
      }
      const Column& rsc = output_schema.GetColumn(p.right_column);
      return IsSameIntType(sc.Type(), sc.IsUnsigned(), rsc.Type(),
                           rsc.IsUnsigned());
    }
    if (cb.type == ValueType::kNull) {
      return true;
    }
    if (p.date_string_payload) {
      return sc.Type() == ValueType::kDate;
    }
    if (p.int_payload) {
      return IsSupportedIntScalar(sc.Type(), sc.IsUnsigned(), p.constant);
    }
    if (p.double_payload) {
      return sc.Type() == ValueType::kDouble &&
             p.constant.type == ValueType::kDouble &&
             (cb.int_cells.size() >= r0 + take ||
              HasPaxSchemeCovering(cb, r0, take, PaxChunk::Scheme::kAlp));
    }
    if (p.plain_string_payload || is_like) {
      const bool has_dict = cb.dict != nullptr && cb.dict->active &&
                            cb.dict_codes.size() >= r0 + take;
      const bool has_flat = cb.VarcharEnds().size() >= r0 + take;
      const bool has_fsst_empty =
          !is_like && (p.op == BO::kEquals || p.op == BO::kNotEquals) &&
          p.constant.value.varchar_value.empty() &&
          HasPaxSchemeCovering(cb, r0, take, PaxChunk::Scheme::kFsst);
      return sc.Type() == ValueType::kVarChar &&
             p.constant.type == ValueType::kVarChar && sc.GetCollation() == 0 &&
             !p.constant.IsCaseInsensitive() &&
             (has_dict || has_flat || has_fsst_empty);
    }
    return false;
  };
  auto is_supported_membership =
      [&](const relational_detail::PrebuiltMembershipPredicate& m) -> bool {
    if (m.column >= col_count) {
      return false;
    }
    const Column& sc = output_schema.GetColumn(m.column);
    const LSTableColumnBlock& cb = block.columns[table_slot(m.column)];
    if (cb.type == ValueType::kNull) {
      return !m.packed_pair_col2.has_value() &&
             m.distinct_witness_minmax == nullptr &&
             m.string_values == nullptr &&
             (m.runtime_filter != nullptr || m.values != nullptr);
    }
    if (IsSupportedIntMembership(m, sc.Type(), sc.IsUnsigned())) {
      return true;
    }
    const bool has_dict = cb.dict != nullptr && cb.dict->active &&
                          cb.dict_codes.size() >= r0 + take;
    const bool has_flat = cb.VarcharEnds().size() >= r0 + take;
    return !m.packed_pair_col2.has_value() &&
           m.distinct_witness_minmax == nullptr && !m.existence &&
           m.string_values != nullptr && m.domain_type == ValueType::kVarChar &&
           sc.Type() == ValueType::kVarChar && sc.GetCollation() == 0 &&
           (has_dict || has_flat);
  };
  auto validate_clause = [&](const auto& clause) -> bool {
    return std::ranges::all_of(clause.simple, is_supported_simple) &&
           std::ranges::all_of(clause.prebuilt_membership,
                               is_supported_membership) &&
           std::ranges::all_of(clause.not_null_columns,
                               [&](slot_t nc) { return nc < col_count; });
  };
  if (exact_only && row_filter != nullptr) {
    if (!validate_clause(*row_filter) ||
        !std::ranges::all_of(row_filter->disjunctive_branches,
                             validate_clause)) {
      return false;
    }
  }

  std::array<int64_t, kDefaultVectorSize> tmp_ints{};
  std::array<int64_t, kDefaultVectorSize> tmp_rints{};
  std::array<uint8_t, kDefaultVectorSize> pax_match{};
  auto apply_all_true = [&](const uint8_t* nulls, bool& cur_first,
                            std::vector<uint32_t>* cur_sel) {
    if (nulls != nullptr) {
      FilterIndices(take, cur_first, cur_sel,
                    [nulls](size_t r) noexcept { return nulls[r] == 0U; });
      cur_first = false;
    } else if (cur_first) {
      cur_sel->resize(take);
      for (size_t i = 0; i < take; ++i) {
        (*cur_sel)[i] = static_cast<uint32_t>(i);
      }
      cur_first = false;
    }
  };
  auto try_for_compressed_cmp =
      [&]<typename T>(const LSTableColumnBlock& cb, const uint8_t* nulls, BO op,
                      int64_t rhs, bool& cur_first,
                      std::vector<uint32_t>* cur_sel) -> int {
    const __int128 max_val =
        static_cast<__int128>(cb.for_base) +
        static_cast<__int128>(std::numeric_limits<T>::max());
    if (max_val > static_cast<__int128>(std::numeric_limits<int64_t>::max()) ||
        reinterpret_cast<uintptr_t>(cb.for_bytes.data()) % alignof(T) != 0 ||
        cb.for_bytes.size() < (static_cast<size_t>(r0) + take) * sizeof(T)) {
      return 0;  // fallback to materialize
    }
    const __int128 diff =
        static_cast<__int128>(rhs) - static_cast<__int128>(cb.for_base);
    if (diff < 0) {
      const bool all_true = (op == BO::kNotEquals || op == BO::kGreaterThan ||
                             op == BO::kGreaterThanEquals);
      if (!all_true) {
        cur_first = false;
        cur_sel->clear();
        return 1;
      }
      apply_all_true(nulls, cur_first, cur_sel);
      return 1;
    }
    if (diff > static_cast<__int128>(std::numeric_limits<T>::max())) {
      const bool all_true = (op == BO::kNotEquals || op == BO::kLessThan ||
                             op == BO::kLessThanEquals);
      if (!all_true) {
        cur_first = false;
        cur_sel->clear();
        return 1;
      }
      apply_all_true(nulls, cur_first, cur_sel);
      return 1;
    }
    const auto target = static_cast<T>(diff);
    const auto* data = reinterpret_cast<const T*>(cb.for_bytes.data()) + r0;
    auto is_null = [nulls](size_t i) noexcept { return nulls[i] != 0U; };
    if (!DispatchSimpleCmp<T>(take, nulls != nullptr, is_null, data, op, target,
                              cur_first, cur_sel)) {
      return -1;
    }
    cur_first = false;
    return 1;
  };
  auto apply_int_cmp = [&](const LSTableColumnBlock& cb, slot_t col_slot,
                           const uint8_t* nulls, BO op, int64_t rhs,
                           bool& cur_first,
                           std::vector<uint32_t>* cur_sel) -> bool {
    auto is_null = [nulls](size_t i) noexcept { return nulls[i] != 0U; };
    if (!cb.int_cells.empty()) {
      if (!DispatchSimpleCmp<int64_t>(take, nulls != nullptr, is_null,
                                      cb.int_cells.data() + r0, op, rhs,
                                      cur_first, cur_sel)) {
        return false;
      }
      cur_first = false;
      return true;
    }
    if ((cb.for_width == 0 || cb.for_bytes.empty()) &&
        (cb.pax_native != nullptr || !cb.pax_native_bytes.empty())) {
      if (EvalPaxIntSlice(cb, r0, take, op, rhs, pax_match.data())) {
        FilterIndices(take, cur_first, cur_sel, [&](size_t r) noexcept {
          return (nulls == nullptr || nulls[r] == 0U) && pax_match[r] != 0U;
        });
        cur_first = false;
        return true;
      }
      if (cb.is_unsigned || take > UINT32_MAX - r0 ||
          !HasValidLSTablePaxBlock(cb, block.row_count) ||
          r0 + static_cast<uint32_t>(take) > block.row_count) {
        return false;
      }
      StatusOr<const int64_t*> decoded =
          num_scratch.GetOrDecode(block, col_slot, cb);
      if (!decoded.HasValue()) {
        if (fatal_err != nullptr &&
            decoded.GetStatus() != StatusCode::kCorrupt) {
          *fatal_err = decoded.GetStatus();
        }
        return false;
      }
      if (decoded.Value() == nullptr ||
          !DispatchSimpleCmp<int64_t>(take, nulls != nullptr, is_null,
                                      decoded.Value() + r0, op, rhs, cur_first,
                                      cur_sel)) {
        return false;
      }
      cur_first = false;
      return true;
    }
    if (cb.for_width == 0) {
      if (!relational_detail::ComparePositional(op, cb.for_base, rhs)) {
        cur_first = false;
        cur_sel->clear();
        return true;
      }
      apply_all_true(nulls, cur_first, cur_sel);
      return true;
    }
    int rc = 0;
    if (cb.for_width == 1) {
      rc = try_for_compressed_cmp.template operator()<uint8_t>(
          cb, nulls, op, rhs, cur_first, cur_sel);
    } else if (cb.for_width == 2) {
      rc = try_for_compressed_cmp.template operator()<uint16_t>(
          cb, nulls, op, rhs, cur_first, cur_sel);
    } else if (cb.for_width == 4) {
      rc = try_for_compressed_cmp.template operator()<uint32_t>(
          cb, nulls, op, rhs, cur_first, cur_sel);
    }
    if (rc < 0) {
      return false;
    }
    if (rc == 0) {
      cb.MaterializeIntSlice(r0, take, tmp_ints.data());
      if (!DispatchSimpleCmp<int64_t>(take, nulls != nullptr, is_null,
                                      tmp_ints.data(), op, rhs, cur_first,
                                      cur_sel)) {
        return false;
      }
      cur_first = false;
    }
    return true;
  };
  auto eval_column_payloads = [&](const auto& clause, bool skip_unsupported,
                                  bool& cur_first,
                                  std::vector<uint32_t>* cur_sel) {
    for (const auto& p : clause.simple) {
      if (!p.column_payload || (skip_unsupported && !is_supported_simple(p))) {
        continue;
      }
      const LSTableColumnBlock& cb = block.columns[table_slot(p.column)];
      const LSTableColumnBlock& rcb = block.columns[table_slot(p.right_column)];
      if (cb.type == ValueType::kNull || rcb.type == ValueType::kNull) {
        cur_first = false;
        cur_sel->clear();
        return;
      }
      const uint8_t* nulls = (cb.has_null && cb.Nulls().size() >= r0 + take)
                                 ? (cb.Nulls().data() + r0)
                                 : nullptr;
      const uint8_t* rnulls = (rcb.has_null && rcb.Nulls().size() >= r0 + take)
                                  ? (rcb.Nulls().data() + r0)
                                  : nullptr;
      if (!cur_first && cur_sel->size() * 4 < take) {
        size_t out_n = 0;
        for (const uint32_t r : *cur_sel) {
          if ((nulls == nullptr || nulls[r] == 0U) &&
              (rnulls == nullptr || rnulls[r] == 0U) &&
              relational_detail::ComparePositional(p.op, cb.IntAt(r0 + r),
                                                   rcb.IntAt(r0 + r))) {
            (*cur_sel)[out_n++] = r;
          }
        }
        cur_sel->resize(out_n);
      } else {
        const int64_t* ld = nullptr;
        if (!cb.int_cells.empty()) {
          ld = cb.int_cells.data() + r0;
        } else {
          cb.MaterializeIntSlice(r0, take, tmp_ints.data());
          ld = tmp_ints.data();
        }
        const int64_t* rd = nullptr;
        if (!rcb.int_cells.empty()) {
          rd = rcb.int_cells.data() + r0;
        } else {
          rcb.MaterializeIntSlice(r0, take, tmp_rints.data());
          rd = tmp_rints.data();
        }
        FilterIndices(take, cur_first, cur_sel, [&](size_t r) noexcept {
          return (nulls == nullptr || nulls[r] == 0U) &&
                 (rnulls == nullptr || rnulls[r] == 0U) &&
                 relational_detail::ComparePositional(p.op, ld[r], rd[r]);
        });
        cur_first = false;
      }
      if (cur_sel->empty()) {
        return;
      }
    }
  };
  alignas(64) std::array<uint64_t, kDefaultVectorSize / 64U> active_bm{};
  auto eval_clause = [&](const auto& clause, bool skip_unsupported,
                         bool include_col_payload, bool* saw_col_payload,
                         bool& cur_first, std::vector<uint32_t>* cur_sel,
                         bool is_root_clause = false) -> bool {
    bool has_col = false;
    const size_t n_simple = clause.simple.size();
    const bool use_adaptive = is_root_clause && adaptive != nullptr &&
                              n_simple >= 2U &&
                              n_simple <= AdaptiveClusterState::kMaxSimple;
    if (use_adaptive && adaptive->simple_count != n_simple) {
      adaptive->simple_count = n_simple;
      adaptive->simple_batches = 0;
      for (size_t i = 0; i < n_simple; ++i) {
        adaptive->simple[i] = {static_cast<uint8_t>(i),
                               AdaptiveSimplePredicateCost(clause.simple[i]), 0,
                               0};
      }
    }
    bool bm_active = false;
    size_t bm_count = 0;
    const size_t n_words = (take + 63U) / 64U;
    auto flush_bm = [&]() {
      if (!bm_active) return;
      cur_sel->resize(bm_count);
      size_t out_i = 0;
      for (size_t w = 0; w < n_words; ++w) {
        uint64_t bits = active_bm[w];
        const uint32_t base = static_cast<uint32_t>(w * 64U);
        while (bits != 0ULL) {
          (*cur_sel)[out_i++] =
              base + static_cast<uint32_t>(std::countr_zero(bits));
          bits &= bits - 1ULL;
        }
      }
      cur_first = false;
      bm_active = false;
    };
    auto finish_adaptive = [&](size_t kept) {
      if (!use_adaptive) return;
      if ((++adaptive->simple_batches % AdaptiveClusterState::kReevalStride) ==
          0U) {
        MaybeReorderAdaptiveClusters(adaptive->simple.data(), n_simple, ctx);
      }
      UpdateAdaptiveMaskRepr(adaptive, take, kept, ctx);
    };
    uint64_t consumed_simple = 0;
    for (size_t ord = 0; ord < n_simple; ++ord) {
      if (ord < 64U && (consumed_simple & (uint64_t{1} << ord)) != 0ULL) {
        continue;
      }
      const size_t pi = use_adaptive ? adaptive->simple[ord].idx : ord;
      const auto& p = clause.simple[pi];
      if (p.column_payload) {
        has_col = true;
        continue;
      }
      if (skip_unsupported && !is_supported_simple(p)) {
        continue;
      }
      const size_t before_n =
          bm_active ? bm_count : (cur_first ? take : cur_sel->size());
      const LSTableColumnBlock& cb = block.columns[table_slot(p.column)];
      if (cb.type == ValueType::kNull) {
        bm_active = false;
        cur_first = false;
        cur_sel->clear();
        if (use_adaptive) {
          adaptive->simple[ord].seen += before_n;
          adaptive->simple[ord].rejected += before_n;
          finish_adaptive(0U);
        }
        return true;
      }
      const uint8_t* nulls = (cb.has_null && cb.Nulls().size() >= r0 + take)
                                 ? (cb.Nulls().data() + r0)
                                 : nullptr;
      auto is_null = [nulls](size_t i) noexcept { return nulls[i] != 0U; };
      if ((p.int_payload || p.date_string_payload) &&
          cb.int_cells.size() >= r0 + take &&
          !output_schema.GetColumn(p.column).IsUnsigned() &&
          (bm_active || (use_adaptive && adaptive->prefer_bitmask &&
                         (cur_first || cur_sel->size() * 4U >= take))) &&
          n_words <= active_bm.size()) {
        if (!bm_active && !cur_first) {
          std::fill_n(active_bm.data(), n_words, uint64_t{0});
          for (const uint32_t r : *cur_sel) {
            active_bm[r >> 6U] |= (uint64_t{1} << (r & 63U));
          }
          bm_count = cur_sel->size();
        }
        const bool init_all = !bm_active && cur_first;
        if (TryApplyFlatInt64Bitmask(cb.int_cells.data() + r0, nulls, take,
                                     p.op, p.int_constant, init_all,
                                     active_bm.data(), &bm_count)) {
          bm_active = true;
          cur_first = false;
          if (use_adaptive) {
            adaptive->simple[ord].seen += before_n;
            adaptive->simple[ord].rejected +=
                before_n > bm_count ? (before_n - bm_count) : 0U;
          }
          if (bm_count == 0U) {
            bm_active = false;
            cur_sel->clear();
            finish_adaptive(0U);
            return true;
          }
          continue;
        }
      }
      flush_bm();
      if (p.int_payload || p.date_string_payload) {
        bool fused_between = false;
        if (ord < 64U && cb.int_cells.empty() &&
            (cb.for_width == 0 || cb.for_bytes.empty()) &&
            (cb.pax_native != nullptr || !cb.pax_native_bytes.empty())) {
          const InclusiveIntBound b1 =
              ToInclusiveIntBound(p.op, p.int_constant, cb.is_unsigned);
          if (b1.kind != IntBoundKind::kNone) {
            const size_t max_ord = std::min<size_t>(n_simple, 64U);
            for (size_t ord2 = ord + 1U; ord2 < max_ord; ++ord2) {
              if ((consumed_simple & (uint64_t{1} << ord2)) != 0ULL) continue;
              const size_t pi2 =
                  use_adaptive ? adaptive->simple[ord2].idx : ord2;
              const auto& p2 = clause.simple[pi2];
              if (p2.column_payload || p2.column != p.column ||
                  !(p2.int_payload || p2.date_string_payload) ||
                  (skip_unsupported && !is_supported_simple(p2))) {
                continue;
              }
              const InclusiveIntBound b2 =
                  ToInclusiveIntBound(p2.op, p2.int_constant, cb.is_unsigned);
              if (b2.kind == IntBoundKind::kNone || b2.kind == b1.kind) {
                continue;
              }
              const bool empty_strict = b1.empty || b2.empty;
              const int64_t lo =
                  empty_strict
                      ? int64_t{1}
                      : (b1.kind == IntBoundKind::kLower ? b1.value : b2.value);
              const int64_t hi =
                  empty_strict
                      ? int64_t{0}
                      : (b1.kind == IntBoundKind::kUpper ? b1.value : b2.value);
              if (EvalPaxIntBetweenSlice(cb, r0, take, lo, hi,
                                         pax_match.data())) {
                consumed_simple |= (uint64_t{1} << ord2);
                if (empty_strict) {
                  cur_first = false;
                  cur_sel->clear();
                } else {
                  FilterIndices(take, cur_first, cur_sel,
                                [&](size_t r) noexcept {
                                  return (nulls == nullptr || nulls[r] == 0U) &&
                                         pax_match[r] != 0U;
                                });
                  cur_first = false;
                }
                fused_between = true;
              }
              break;
            }
          }
        }
        if (!fused_between &&
            !apply_int_cmp(cb, table_slot(p.column), nulls, p.op,
                           p.int_constant, cur_first, cur_sel)) {
          return false;
        }
      } else if (p.double_payload) {
        if (cb.int_cells.size() >= r0 + take) {
          const auto* data =
              reinterpret_cast<const double*>(cb.int_cells.data() + r0);
          if (!DispatchSimpleCmp<double>(take, nulls != nullptr, is_null, data,
                                         p.op, p.double_constant, cur_first,
                                         cur_sel)) {
            return false;
          }
          cur_first = false;
        } else if (EvalPaxAlpDoubleSlice(cb, r0, take, p.op, p.double_constant,
                                         pax_match.data())) {
          FilterIndices(take, cur_first, cur_sel, [&](size_t r) noexcept {
            return (nulls == nullptr || nulls[r] == 0U) && pax_match[r] != 0U;
          });
          cur_first = false;
        } else {
          return false;
        }
      } else {
        const std::string_view rhs = p.constant.value.varchar_value;
        const bool is_like_op = (p.op == BO::kLike || p.op == BO::kNotLike);
        const auto fast_like =
            is_like_op ? FastSimpleLike::Compile(rhs) : std::nullopt;
        auto match_str = [&](std::string_view lhs) noexcept -> bool {
          switch (p.op) {
            case BO::kEquals:
              return lhs == rhs;
            case BO::kNotEquals:
              return lhs != rhs;
            case BO::kLessThan:
              return lhs < rhs;
            case BO::kLessThanEquals:
              return lhs <= rhs;
            case BO::kGreaterThan:
              return lhs > rhs;
            case BO::kGreaterThanEquals:
              return lhs >= rhs;
            case BO::kLike:
              return fast_like.has_value()
                         ? fast_like->Matches(lhs)
                         : relational_detail::FastLikeMatch(lhs, rhs);
            case BO::kNotLike:
              return fast_like.has_value()
                         ? !fast_like->Matches(lhs)
                         : !relational_detail::FastLikeMatch(lhs, rhs);
            default:
              return false;
          }
        };
        const bool has_dict_str = cb.dict != nullptr && cb.dict->active &&
                                  cb.dict_codes.size() >= r0 + take;
        const bool has_flat_str = cb.VarcharEnds().size() >= r0 + take;
        if (rhs.empty() && (p.op == BO::kEquals || p.op == BO::kNotEquals) &&
            !has_dict_str && !has_flat_str &&
            EvalPaxEmptyVarcharSlice(cb, r0, take, p.op == BO::kEquals,
                                     pax_match.data())) {
          FilterIndices(take, cur_first, cur_sel, [&](size_t r) noexcept {
            return (nulls == nullptr || nulls[r] == 0U) && pax_match[r] != 0U;
          });
        } else if (has_dict_str) {
          const size_t entry_count = cb.dict->StringEntryCount();
          std::array<uint8_t, 256> code_ok{};
          for (size_t c = 0; c < entry_count && c < 255; ++c) {
            code_ok[c] = match_str(cb.dict->StringEntryAt(c)) ? 1U : 0U;
          }
          const uint8_t* codes = cb.dict_codes.data() + r0;
          const auto dsz =
              static_cast<uint32_t>(std::min<size_t>(entry_count, 255U));
          ApplyDictCodeOkFilterU8(codes, nullptr, nulls, dsz, code_ok, take,
                                  nulls != nullptr, cur_first, cur_sel, ctx);
        } else {
          const std::span<const uint8_t> bytes = cb.VarcharBytes();
          const std::span<const uint32_t> ends = cb.VarcharEnds();
          const auto* bdata = reinterpret_cast<const char*>(bytes.data());
          FilterIndices(take, cur_first, cur_sel, [&](size_t r) noexcept {
            if (nulls != nullptr && nulls[r] != 0U) {
              return false;
            }
            const size_t idx = r0 + r;
            const uint32_t start = idx == 0 ? 0U : ends[idx - 1];
            const uint32_t end = ends[idx];
            return match_str(std::string_view(bdata + start, end - start));
          });
        }
        cur_first = false;
      }
      if (use_adaptive) {
        const size_t after_n = cur_first ? take : cur_sel->size();
        adaptive->simple[ord].seen += before_n;
        adaptive->simple[ord].rejected +=
            before_n > after_n ? (before_n - after_n) : 0U;
      }
      if (!cur_first && cur_sel->empty()) {
        finish_adaptive(0U);
        return true;
      }
    }
    flush_bm();
    finish_adaptive(cur_first ? take : cur_sel->size());
    for (const auto& m : clause.prebuilt_membership) {
      if (skip_unsupported && !is_supported_membership(m)) {
        continue;
      }
      const LSTableColumnBlock& cb = block.columns[table_slot(m.column)];
      if (cb.type == ValueType::kNull) {
        const bool all_match = (m.runtime_filter == nullptr) &&
                               ((m.values->Empty() && !m.contains_null)
                                    ? m.negated
                                    : (m.existence && m.negated));
        if (!all_match) {
          cur_first = false;
          cur_sel->clear();
          return true;
        }
        if (cur_first) {
          cur_sel->resize(take);
          for (size_t i = 0; i < take; ++i) {
            (*cur_sel)[i] = static_cast<uint32_t>(i);
          }
        }
        cur_first = false;
        continue;
      }
      const uint8_t* nulls = (cb.has_null && cb.Nulls().size() >= r0 + take)
                                 ? (cb.Nulls().data() + r0)
                                 : nullptr;
      if (m.string_values != nullptr) {
        if ((m.negated && m.contains_null) ||
            (!m.negated && m.string_values->empty())) {
          cur_first = false;
          cur_sel->clear();
          return true;
        }
        const bool has_dict_str = cb.dict != nullptr && cb.dict->active &&
                                  cb.dict_codes.size() >= r0 + take;
        if (has_dict_str) {
          const size_t entry_count = cb.dict->StringEntryCount();
          std::array<uint8_t, 256> code_ok{};
          for (size_t c = 0; c < entry_count && c < 255; ++c) {
            const bool in_set =
                m.string_values->contains(cb.dict->StringEntryAt(c));
            code_ok[c] = (m.negated ? !in_set : in_set) ? 1U : 0U;
          }
          const uint8_t* codes = cb.dict_codes.data() + r0;
          const auto dsz =
              static_cast<uint32_t>(std::min<size_t>(entry_count, 255U));
          ApplyDictCodeOkFilterU8(codes, nullptr, nulls, dsz, code_ok, take,
                                  nulls != nullptr, cur_first, cur_sel, ctx);
        } else {
          const std::span<const uint8_t> bytes = cb.VarcharBytes();
          const std::span<const uint32_t> ends = cb.VarcharEnds();
          const auto* bdata = reinterpret_cast<const char*>(bytes.data());
          const auto& sv_set = *m.string_values;
          const bool neg = m.negated;
          FilterIndices(take, cur_first, cur_sel, [&](size_t r) noexcept {
            if (nulls != nullptr && nulls[r] != 0U) {
              return false;
            }
            const size_t idx = r0 + r;
            const uint32_t start = idx == 0 ? 0U : ends[idx - 1];
            const uint32_t end = ends[idx];
            const bool in_set =
                sv_set.contains(std::string_view(bdata + start, end - start));
            return neg ? !in_set : in_set;
          });
        }
        cur_first = false;
        if (cur_sel->empty()) {
          return true;
        }
        continue;
      }
      auto is_null = [nulls](size_t i) noexcept { return nulls[i] != 0U; };
      const int64_t* data = nullptr;
      if (!cb.int_cells.empty()) {
        data = cb.int_cells.data() + r0;
      } else {
        cb.MaterializeIntSlice(r0, take, tmp_ints.data());
        data = tmp_ints.data();
      }
      ApplyIntMembershipFilter(take, nulls != nullptr, is_null, data, m,
                               cur_first, cur_sel);
      cur_first = false;
      if (cur_sel->empty()) {
        return true;
      }
    }
    for (const slot_t nc : clause.not_null_columns) {
      if (skip_unsupported && nc >= col_count) {
        continue;
      }
      const LSTableColumnBlock& cb = block.columns[table_slot(nc)];
      if (cb.type == ValueType::kNull) {
        cur_first = false;
        cur_sel->clear();
        return true;
      }
      if (cb.has_null && cb.Nulls().size() >= r0 + take) {
        const uint8_t* nulls = cb.Nulls().data() + r0;
        FilterIndices(take, cur_first, cur_sel,
                      [nulls](size_t r) noexcept { return nulls[r] == 0U; });
        cur_first = false;
        if (cur_sel->empty()) {
          return true;
        }
      }
    }
    if (saw_col_payload != nullptr) {
      *saw_col_payload = has_col;
    }
    if (has_col && include_col_payload) {
      eval_column_payloads(clause, skip_unsupported, cur_first, cur_sel);
    }
    return true;
  };

  if (apply_uncovered_peeks) {
    for (const IntegerPeekCompare& peek :
         peek_compares.first(base_peek_compare_count)) {
      if (!IsUncoveredBasePeek(peek_compares, base_peek_compare_count,
                               row_filter != nullptr, peek)) {
        continue;
      }
      const LSTableColumnBlock& cb = block.columns[peek.column];
      if (cb.type == ValueType::kNull) {
        first = false;
        out_sel->clear();
        return true;
      }
      const uint8_t* nulls = (cb.has_null && cb.Nulls().size() >= r0 + take)
                                 ? (cb.Nulls().data() + r0)
                                 : nullptr;
      if (!apply_int_cmp(cb, peek.column, nulls, peek.op, peek.constant, first,
                         out_sel)) {
        return false;
      }
      if (!first && out_sel->empty()) {
        return true;
      }
    }
  }
  bool has_column_payload = false;
  if (row_filter != nullptr) {
    if (!eval_clause(*row_filter, /*skip_unsupported=*/!exact_only,
                     /*include_col_payload=*/false, &has_column_payload, first,
                     out_sel, /*is_root_clause=*/true)) {
      return false;
    }
    if (!first && out_sel->empty()) {
      return true;
    }
  }
  if (apply_runtime_filters) {
    const size_t n_rf = runtime_filters.size();
    const bool use_adaptive_rf = adaptive != nullptr && n_rf >= 2U &&
                                 n_rf <= AdaptiveClusterState::kMaxRf;
    if (use_adaptive_rf && adaptive->rf_count != n_rf) {
      adaptive->rf_count = n_rf;
      adaptive->rf_batches = 0;
      std::array<uint8_t, AdaptiveClusterState::kMaxRf> init_order{};
      ComputeRuntimeFilterOrder<AdaptiveClusterState::kMaxRf>(runtime_filters,
                                                              &init_order);
      for (size_t i = 0; i < n_rf; ++i) {
        const uint8_t idx = init_order[i];
        const bool dense = runtime_filters[idx].group != nullptr &&
                           runtime_filters[idx].group->has_dense_bits();
        adaptive->rf[i] = {idx, static_cast<uint8_t>(dense ? 2U : 3U), 0, 0};
      }
    }
    for (size_t rfi = 0; rfi < n_rf; ++rfi) {
      const size_t idx = use_adaptive_rf ? adaptive->rf[rfi].idx : rfi;
      if (idx < 64U && (skip_rf_mask & (uint64_t{1} << idx)) != 0ULL) {
        continue;
      }
      const auto& rf = runtime_filters[idx];
      if (rf.group == nullptr || rf.type == ValueType::kDouble) {
        continue;
      }
      const size_t before = first ? take : out_sel->size();
      if (rf.group->RejectsAll()) {
        rf.group->RecordRejected(before);
        first = false;
        out_sel->clear();
        return true;
      }
      const LSTableColumnBlock& cb = block.columns[rf.table_col];
      if (cb.type == ValueType::kNull) {
        rf.group->RecordRejected(before);
        first = false;
        out_sel->clear();
        return true;
      }
      const uint8_t* nulls = (cb.has_null && cb.Nulls().size() >= r0 + take)
                                 ? (cb.Nulls().data() + r0)
                                 : nullptr;
      const RuntimeFilterGroup& grp = *rf.group;
      if (grp.IsDynamicallyBypassed()) {
        if (nulls != nullptr) {
          apply_all_true(nulls, first, out_sel);
          const size_t after = first ? take : out_sel->size();
          if (before > after) {
            grp.RecordRejected(before - after);
          }
          if (!first && out_sel->empty()) {
            if (use_adaptive_rf &&
                (++adaptive->rf_batches %
                 AdaptiveClusterState::kReevalStride) == 0U) {
              MaybeReorderAdaptiveRfEntries(runtime_filters,
                                            adaptive->rf.data(), n_rf, ctx);
            }
            return true;
          }
        }
        continue;
      }
      if (cb.int_cells.empty() && cb.for_width == 0 &&
          !HasValidLSTablePaxBlock(cb, block.row_count)) {
        if (grp.Reject(cb.for_base)) {
          grp.RecordRejected(before);
          first = false;
          out_sel->clear();
          return true;
        }
        apply_all_true(nulls, first, out_sel);
        const size_t after = first ? take : out_sel->size();
        if (before > after) {
          grp.RecordRejected(before - after);
        }
      } else {
        const int64_t* data = nullptr;
        if (!cb.int_cells.empty()) {
          data = cb.int_cells.data() + r0;
        } else if (cb.for_width == 0 && cb.for_bytes.empty() &&
                   HasValidLSTablePaxBlock(cb, block.row_count)) {
          if (take > UINT32_MAX - r0 ||
              r0 + static_cast<uint32_t>(take) > block.row_count) {
            return false;
          }
          StatusOr<const int64_t*> decoded =
              num_scratch.GetOrDecode(block, rf.table_col, cb);
          if (!decoded.HasValue()) {
            if (fatal_err != nullptr &&
                decoded.GetStatus() != StatusCode::kCorrupt) {
              *fatal_err = decoded.GetStatus();
            }
            return false;
          }
          if (decoded.Value() == nullptr) {
            return false;
          }
          data = decoded.Value() + r0;
        } else {
          cb.MaterializeIntSlice(r0, take, tmp_ints.data());
          data = tmp_ints.data();
        }
        grp.FilterBatch(data, nulls, take, first, out_sel);
        first = false;
        if (before > out_sel->size()) {
          grp.RecordRejected(before - out_sel->size());
        }
      }
      if (use_adaptive_rf) {
        const size_t after_rf = first ? take : out_sel->size();
        adaptive->rf[rfi].seen += before;
        adaptive->rf[rfi].rejected +=
            before > after_rf ? (before - after_rf) : 0U;
      }
      if (!first && out_sel->empty()) {
        if (use_adaptive_rf && (++adaptive->rf_batches %
                                AdaptiveClusterState::kReevalStride) == 0U) {
          MaybeReorderAdaptiveRfEntries(runtime_filters, adaptive->rf.data(),
                                        n_rf, ctx);
        }
        return true;
      }
    }
    if (use_adaptive_rf &&
        (++adaptive->rf_batches % AdaptiveClusterState::kReevalStride) == 0U) {
      MaybeReorderAdaptiveRfEntries(runtime_filters, adaptive->rf.data(), n_rf,
                                    ctx);
    }
  }
  if (has_column_payload && row_filter != nullptr) {
    eval_column_payloads(*row_filter, /*skip_unsupported=*/!exact_only, first,
                         out_sel);
    if (!first && out_sel->empty()) {
      return true;
    }
  }
  if (row_filter != nullptr && !row_filter->disjunctive_branches.empty()) {
    const bool can_eval_disj =
        exact_only || (HasOnlySimpleDisjunctiveBranches(*row_filter) &&
                       std::ranges::all_of(row_filter->disjunctive_branches,
                                           validate_clause));
    if (can_eval_disj) {
      const bool ok = ApplyDisjunctiveBranches(
          take, row_filter->disjunctive_branches, first, out_sel,
          [&](const auto& br, bool& br_first,
              std::vector<uint32_t>* br_sel) -> bool {
            return eval_clause(br, /*skip_unsupported=*/false,
                               /*include_col_payload=*/true, nullptr, br_first,
                               br_sel);
          });
      if (!ok && exact_only) {
        return false;
      }
    }
  }
  return true;
}

bool CanEvalCompositeRuntimeFiltersOnLSTableBlock(
    const LSTablePageBlock& block, uint32_t r0, size_t take,
    std::span<const CompositeRuntimeFilterEntry> filters) noexcept {
  const size_t slice_end = static_cast<size_t>(r0) + take;
  for (const auto& cf : filters) {
    if (cf.group == nullptr || cf.group->RejectsAll()) {
      continue;
    }
    if (cf.table_cols.empty() ||
        cf.table_cols.size() != cf.case_insensitive.size() ||
        cf.table_cols.size() != cf.types.size()) {
      return false;
    }
    const bool any_all_null =
        std::ranges::any_of(cf.table_cols, [&](slot_t tc) noexcept {
          return block.columns.Contains(tc) &&
                 block.columns[tc].type == ValueType::kNull &&
                 block.columns[tc].has_null;
        });
    if (any_all_null) {
      continue;
    }
    for (size_t i = 0; i < cf.table_cols.size(); ++i) {
      const slot_t tc = cf.table_cols[i];
      if (!block.columns.Contains(tc)) {
        return false;
      }
      const LSTableColumnBlock& cb = block.columns[tc];
      if (cb.is_unsigned || (cb.has_null && cb.Nulls().size() < slice_end) ||
          (cf.types[i] != ValueType::kNull && cf.types[i] != cb.type)) {
        return false;
      }
      if (cb.type == ValueType::kInt64 || cb.type == ValueType::kDate ||
          cb.type == ValueType::kTime) {
        if (!HasDirectLSTableIntStorage(cb, slice_end)) {
          return false;
        }
      } else if (cb.type == ValueType::kVarChar) {
        if (!HasDirectLSTableVarcharStorage(cb, slice_end)) {
          return false;
        }
      } else {
        return false;
      }
    }
  }
  return true;
}

void ApplyCompositeRuntimeFiltersOnLSTableBlock(
    const LSTablePageBlock& block, uint32_t r0, size_t take,
    std::span<const CompositeRuntimeFilterEntry> filters, bool& first,
    std::vector<uint32_t>* out_sel, std::string* tuple_buf,
    std::span<const uint8_t> order = {}) noexcept {
  const size_t slice_end = static_cast<size_t>(r0) + take;
  const size_t n_cf = filters.size();
  const bool use_order = order.size() == n_cf;
  for (size_t cfi = 0; cfi < n_cf; ++cfi) {
    const auto& cf = filters[use_order ? order[cfi] : cfi];
    if (cf.group == nullptr) {
      continue;
    }
    const size_t before = first ? take : out_sel->size();
    if (before == 0) {
      return;
    }
    if (cf.group->RejectsAll()) {
      cf.group->RecordRejected(before);
      first = false;
      out_sel->clear();
      return;
    }
    const bool any_all_null =
        std::ranges::any_of(cf.table_cols, [&](slot_t tc) noexcept {
          return block.columns.Contains(tc) &&
                 block.columns[tc].type == ValueType::kNull &&
                 block.columns[tc].has_null;
        });
    if (any_all_null) {
      cf.group->RecordRejected(before);
      first = false;
      out_sel->clear();
      return;
    }
    const size_t k = cf.table_cols.size();
    const RuntimeFilterGroup& grp = *cf.group;
    if (grp.IsDynamicallyBypassed()) {
      const bool any_nullable =
          std::ranges::any_of(cf.table_cols, [&](slot_t tc) noexcept {
            const LSTableColumnBlock& cb = block.columns[tc];
            return cb.has_null && cb.Nulls().size() >= slice_end;
          });
      if (!any_nullable) {
        continue;
      }
      FilterIndices(take, first, out_sel, [&](size_t r) noexcept {
        const size_t row_idx = static_cast<size_t>(r0) + r;
        for (size_t j = 0; j < k; ++j) {
          const LSTableColumnBlock& cb = block.columns[cf.table_cols[j]];
          if (cb.has_null && cb.Nulls().size() >= slice_end &&
              cb.Nulls()[row_idx] != 0U) {
            return false;
          }
        }
        return true;
      });
      first = false;
      if (before > out_sel->size()) {
        grp.RecordRejected(before - out_sel->size());
      }
      if (out_sel->empty()) {
        return;
      }
      continue;
    }
    bool all_int = true;
    for (size_t j = 0; j < k; ++j) {
      if (block.columns[cf.table_cols[j]].type == ValueType::kVarChar) {
        all_int = false;
        break;
      }
    }
    if (all_int && k <= 8) {
      std::array<const LSTableColumnBlock*, 8> cols{};
      std::array<const int64_t*, 8> raw_ints{};
      std::array<const uint8_t*, 8> nulls{};
      for (size_t j = 0; j < k; ++j) {
        const LSTableColumnBlock& cb = block.columns[cf.table_cols[j]];
        cols[j] = &cb;
        raw_ints[j] =
            !cb.int_cells.empty() ? (cb.int_cells.data() + r0) : nullptr;
        nulls[j] = (cb.has_null && cb.Nulls().size() >= slice_end)
                       ? (cb.Nulls().data() + r0)
                       : nullptr;
      }
      std::array<char, 64> stack_buf;
      const size_t key_bytes = k * sizeof(uint64_t);
      FilterIndices(take, first, out_sel, [&](size_t r) noexcept {
        for (size_t j = 0; j < k; ++j) {
          if (nulls[j] != nullptr && nulls[j][r] != 0U) {
            return false;
          }
          const int64_t v = raw_ints[j] != nullptr
                                ? raw_ints[j][r]
                                : cols[j]->IntAt(static_cast<size_t>(r0) + r);
          WriteTupleInt64Le(stack_buf.data() + (j * sizeof(uint64_t)), v);
        }
        return !grp.RejectString(std::string_view(stack_buf.data(), key_bytes));
      });
    } else {
      std::string local_buf;
      std::string& buf = tuple_buf != nullptr ? *tuple_buf : local_buf;
      FilterIndices(take, first, out_sel, [&](size_t r) noexcept {
        const size_t row_idx = static_cast<size_t>(r0) + r;
        buf.clear();
        for (size_t j = 0; j < k; ++j) {
          const LSTableColumnBlock& cb = block.columns[cf.table_cols[j]];
          if (cb.has_null && cb.Nulls().size() >= slice_end &&
              cb.Nulls()[row_idx] != 0U) {
            return false;
          }
          try {
            if (cb.type == ValueType::kVarChar) {
              const std::string_view sv = cb.VarcharAt(row_idx);
              if (sv.size() > UINT32_MAX) {
                return true;
              }
              AppendTupleKeyString(&buf, sv, cf.case_insensitive[j]);
            } else {
              AppendTupleKeyInt64(&buf, cb.IntAt(row_idx));
            }
          } catch (...) {
            return true;
          }
        }
        return !grp.RejectString(buf);
      });
    }
    first = false;
    if (before > out_sel->size()) {
      grp.RecordRejected(before - out_sel->size());
    }
    if (out_sel->empty()) {
      return;
    }
  }
}

template <typename TableSlotFn, typename RuntimeFilters>
bool EvalLSTableBlockSimpleWithBuf(
    const LSTablePageBlock& block, uint32_t r0, size_t take,
    const Schema& output_schema, TableSlotFn&& table_slot,
    std::span<const IntegerPeekCompare> peek_compares,
    size_t base_peek_compare_count,
    const relational_detail::CompiledScanFilter* row_filter,
    const RuntimeFilters& runtime_filters,
    std::span<const VarcharRuntimeFilterEntry> varchar_runtime_filters,
    std::span<const CompositeRuntimeFilterEntry> composite_runtime_filters,
    std::vector<uint32_t>* out_sel, PipelineContext* ctx,
    AdaptiveClusterState* adaptive, std::string* tuple_buf,
    ParallelTableScanSource::PaxNumericScratch* pax_num_scratch = nullptr,
    Status* fatal_err = nullptr) {
  if (take > kDefaultVectorSize) {
    return false;
  }
  if (row_filter != nullptr && !HasOnlySimplePredicates(*row_filter)) {
    return false;
  }
  const bool has_uncovered_peeks = HasUncoveredBasePeeks(
      peek_compares, base_peek_compare_count, row_filter != nullptr);
  if (row_filter == nullptr && runtime_filters.empty() &&
      varchar_runtime_filters.empty() && composite_runtime_filters.empty() &&
      !has_uncovered_peeks) {
    return false;
  }
  const size_t slice_end = static_cast<size_t>(r0) + take;
  for (const auto& vf : varchar_runtime_filters) {
    if (vf.group == nullptr || vf.group->RejectsAll()) {
      continue;
    }
    if (!block.columns.Contains(vf.table_col)) {
      return false;
    }
    const LSTableColumnBlock& cb = block.columns[vf.table_col];
    if (cb.type == ValueType::kNull) {
      continue;
    }
    if (cb.type != ValueType::kVarChar ||
        (cb.has_null && cb.Nulls().size() < slice_end) ||
        !HasDirectLSTableVarcharStorage(cb, slice_end)) {
      return false;
    }
  }
  if (!composite_runtime_filters.empty() &&
      !CanEvalCompositeRuntimeFiltersOnLSTableBlock(
          block, r0, take, composite_runtime_filters)) {
    return false;
  }
  out_sel->clear();
  bool first = true;
  if (!EvalLSTableBlockFilter(
          block, r0, take, output_schema, std::forward<TableSlotFn>(table_slot),
          peek_compares, base_peek_compare_count, row_filter, runtime_filters,
          /*exact_only=*/true,
          /*apply_runtime_filters=*/true,
          /*apply_uncovered_peeks=*/has_uncovered_peeks, first, out_sel, ctx,
          adaptive, pax_num_scratch, fatal_err)) {
    return false;
  }
  const std::span<const uint8_t> vf_order =
      adaptive != nullptr
          ? RefreshWorkerRfOrder<AdaptiveClusterState::kMaxVarcharRf>(
                varchar_runtime_filters, &adaptive->vf_order,
                &adaptive->vf_order_count, &adaptive->vf_order_batches, ctx)
          : std::span<const uint8_t>{};
  for (size_t vfi = 0; vfi < varchar_runtime_filters.size(); ++vfi) {
    const auto& vf =
        varchar_runtime_filters[vf_order.empty() ? vfi : vf_order[vfi]];
    if (vf.group == nullptr) {
      continue;
    }
    const size_t before = first ? take : out_sel->size();
    if (before == 0) {
      return true;
    }
    if (vf.group->RejectsAll()) {
      vf.group->RecordRejected(before);
      out_sel->clear();
      return true;
    }
    const LSTableColumnBlock& cb = block.columns[vf.table_col];
    if (cb.type == ValueType::kNull) {
      vf.group->RecordRejected(before);
      out_sel->clear();
      return true;
    }
    const uint8_t* nulls = (cb.has_null && cb.Nulls().size() >= slice_end)
                               ? (cb.Nulls().data() + r0)
                               : nullptr;
    const RuntimeFilterGroup& grp = *vf.group;
    if (grp.IsDynamicallyBypassed()) {
      if (nulls != nullptr) {
        FilterIndices(take, first, out_sel,
                      [&](size_t r) noexcept { return nulls[r] == 0U; });
        first = false;
        if (before > out_sel->size()) {
          grp.RecordRejected(before - out_sel->size());
        }
        if (out_sel->empty()) {
          return true;
        }
      }
      continue;
    }
    const bool has_narrow_dict = cb.dict != nullptr && cb.dict->active &&
                                 !cb.is_const_code &&
                                 cb.dict_codes.size() >= slice_end;
    if (has_narrow_dict) {
      const size_t entry_count = cb.dict->StringEntryCount();
      std::array<uint8_t, 256> code_ok{};
      for (size_t c = 0; c < entry_count && c < 256; ++c) {
        code_ok[c] = grp.RejectString(cb.dict->StringEntryAt(c)) ? 0U : 1U;
      }
      const uint8_t* codes = cb.dict_codes.data() + r0;
      const auto dsz =
          static_cast<uint32_t>(std::min<size_t>(entry_count, 256U));
      ApplyDictCodeOkFilterU8(codes, nullptr, nulls, dsz, code_ok, take,
                              nulls != nullptr, first, out_sel, ctx);
    } else {
      FilterIndices(take, first, out_sel, [&](size_t r) noexcept {
        return (nulls == nullptr || nulls[r] == 0U) &&
               !grp.RejectString(cb.VarcharAt(r0 + r));
      });
    }
    first = false;
    if (before > out_sel->size()) {
      vf.group->RecordRejected(before - out_sel->size());
    }
    if (out_sel->empty()) {
      return true;
    }
  }
  if (!composite_runtime_filters.empty()) {
    const std::span<const uint8_t> cf_order =
        adaptive != nullptr
            ? RefreshWorkerRfOrder<AdaptiveClusterState::kMaxCompositeRf>(
                  composite_runtime_filters, &adaptive->cf_order,
                  &adaptive->cf_order_count, &adaptive->cf_order_batches, ctx)
            : std::span<const uint8_t>{};
    ApplyCompositeRuntimeFiltersOnLSTableBlock(block, r0, take,
                                               composite_runtime_filters, first,
                                               out_sel, tuple_buf, cf_order);
    if (!first && out_sel->empty()) {
      return true;
    }
  }
  if (first) {
    out_sel->resize(take);
    for (size_t i = 0; i < take; ++i) {
      (*out_sel)[i] = static_cast<uint32_t>(i);
    }
  }
  return true;
}

}  // namespace

bool ParallelTableScanSource::TryFilterLSTableBlockSimple(
    const LSTablePageBlock& block, uint32_t r0, size_t take,
    std::vector<uint32_t>* out_sel, PipelineContext* ctx,
    AdaptiveClusterState* adaptive) const {
  return EvalLSTableBlockSimpleWithBuf(
      block, r0, take, output_schema_,
      [this](slot_t c) noexcept { return TableColumnSlot(c); }, peek_compares_,
      base_peek_compare_count_, row_filter_.get(), runtime_filters_,
      varchar_runtime_filters_, composite_runtime_filters_, out_sel, ctx,
      adaptive, /*tuple_buf=*/nullptr);
}

std::optional<PipelineSource::ExactColumnAggSummary>
ParallelTableScanSource::TryExactUnfilteredColumnSummary(
    PipelineContext* ctx, slot_t output_col, CodecAggKind kind) const {
  if (opened_ || row_filter_ != nullptr || HasRuntimeFilters() ||
      !peek_compares_.empty() || !varchar_peek_compares_.empty() ||
      !emit_slots_.empty() || !parachute_specs_.empty() || table_ == nullptr ||
      ctx == nullptr || ctx->txn == nullptr ||
      output_col >= output_schema_.ColumnCount()) {
    return std::nullopt;
  }
  const Column& col = output_schema_.GetColumn(output_col);
  const slot_t tcol = TableColumnSlot(output_col);
  if (col.IsVector() || col.IsBool()) {
    return std::nullopt;
  }
  const ValueType col_type = col.Type();
  const bool is_unsigned = col.IsUnsigned();
  const bool is_int_like = col_type == ValueType::kInt64 ||
                           col_type == ValueType::kDate ||
                           col_type == ValueType::kTime;
  const bool is_dbl = col_type == ValueType::kDouble;
  if (kind == CodecAggKind::kSum &&
      (is_unsigned || col_type != ValueType::kInt64)) {
    return std::nullopt;
  }
  if (kind == CodecAggKind::kMinMax && !is_int_like && !is_dbl) {
    return std::nullopt;
  }

  Transaction& txn = ctx->txn->txn_;
  const size_t grant_bytes = ctx->grant.Unlimited()
                                 ? (size_t{256} << 10)
                                 : ctx->grant.OperatorBudgetBytes(0);

  // Path A: AllVisible backing TlcsFile block directory summaries (0 data
  // block reads; exact non-null int bounds via BlockIntBounds when nullable).
  const auto file = table_->GetBackingTlcsStore();
  if (file != nullptr && tcol < file->ColumnCount() &&
      relational_detail::ColumnarSnapshotGuard{file->LayoutGeneration(),
                                               file->FirstPageId()}
          .AllVisible(*table_, txn)) {
    ExactColumnAggSummary out;
    out.has_exact_non_null_count =
        (kind == CodecAggKind::kCount || kind == CodecAggKind::kSum);
    const uint32_t block_count = file->BlockCount();
    const uint64_t gen = std::max<uint64_t>(1, file->LayoutGeneration());
    const LSTableColumnDictionary& dict = file->Dictionary(tcol);
    const size_t raw_dict_sz =
        col_type == ValueType::kVarChar
            ? dict.StringEntryCount()
            : (is_dbl ? dict.DoubleEntryCount() : dict.IntEntryCount());
    const uint32_t dict_size =
        static_cast<uint32_t>(std::min<size_t>(raw_dict_sz, UINT32_MAX));
    TlcsFile::MmapReadContext read_ctx;
    bool tlcs_ok = true;
    for (uint32_t bi = 0; bi < block_count; ++bi) {
      if ((bi & 255U) == 0 && !ctx->CheckCancelled().ok()) {
        return std::nullopt;
      }
      const std::optional<TlcsFile::BlockColumnSummary> bsum =
          file->SummarizeBlockAllVisible(bi, tcol, /*all_visible=*/true,
                                         /*pred_holds_all=*/true, &read_ctx);
      if (!bsum.has_value()) {
        tlcs_ok = false;
        break;
      }
      if (bsum->row_count == 0) {
        continue;
      }
      const CodecDesc desc = BindTlcsCodecDesc(
          bsum->encoding, bsum->dict_kind, col_type,
          BlockVisibility::kAllVisible, is_unsigned, bsum->has_null,
          /*width_bits=*/64, col.GetCollation(), /*dict_id=*/0, gen, dict_size);
      const CodecAggPlan plan = CanPushCodecAggregate(
          desc, kind, /*pred_holds_all=*/true, /*state_bytes=*/16,
          /*l2_budget_bytes=*/size_t{256} << 10, grant_bytes);
      if (!plan.can_push_summary) {
        tlcs_ok = false;
        break;
      }
      out.row_count += bsum->row_count;
      if (kind == CodecAggKind::kCount) {
        if (bsum->all_null) {
          continue;
        }
        if (!bsum->has_null) {
          out.non_null_count += bsum->row_count;
          continue;
        }
        tlcs_ok = false;
        break;
      }
      if (kind == CodecAggKind::kSum) {
        if (bsum->all_null) {
          continue;
        }
        if (!plan.allow_int_sum || !bsum->allow_int_sum || bsum->has_null ||
            !bsum->has_int_min_max || bsum->int_min != bsum->int_max) {
          tlcs_ok = false;
          break;
        }
        out.int_sum += static_cast<platform::Int128>(bsum->int_min) *
                       static_cast<platform::Int128>(bsum->row_count);
        out.has_exact_int_sum = true;
        out.non_null_count += bsum->row_count;
        continue;
      }
      if (bsum->all_null) {
        continue;
      }
      if (is_int_like) {
        int64_t int_lo = bsum->int_min;
        int64_t int_hi = bsum->int_max;
        if (!bsum->has_int_min_max &&
            !(bsum->has_null &&
              file->BlockIntBounds(bi, tcol, &int_lo, &int_hi, &read_ctx))) {
          tlcs_ok = false;
          break;
        }
        if (!out.has_int_min_max) {
          out.int_min = int_lo;
          out.int_max = int_hi;
          out.has_int_min_max = true;
        } else if (is_unsigned) {
          if (static_cast<uint64_t>(int_lo) <
              static_cast<uint64_t>(out.int_min))
            out.int_min = int_lo;
          if (static_cast<uint64_t>(int_hi) >
              static_cast<uint64_t>(out.int_max))
            out.int_max = int_hi;
        } else {
          out.int_min = std::min(out.int_min, int_lo);
          out.int_max = std::max(out.int_max, int_hi);
        }
      } else if (is_dbl) {
        if (bsum->has_nan || !bsum->has_dbl_min_max) {
          tlcs_ok = false;
          break;
        }
        if (!out.has_dbl_min_max) {
          out.dbl_min = bsum->dbl_min;
          out.dbl_max = bsum->dbl_max;
          out.has_dbl_min_max = true;
        } else {
          out.dbl_min = std::min(out.dbl_min, bsum->dbl_min);
          out.dbl_max = std::max(out.dbl_max, bsum->dbl_max);
        }
      } else {
        tlcs_ok = false;
        break;
      }
    }
    if (tlcs_ok) {
      return out;
    }
  }

  // Path B: AllVisible resident LSTableStore with PAX-native sub-regions
  // (covers non-TLCS resident tables and PAX kRle/kDict exact integer SUM /
  // DOUBLE MIN/MAX summaries).
  std::shared_ptr<const LSTableStore> store = table_->GetLSTableStore();
  if (store == nullptr && file != nullptr) {
    store = file->ResidentStore();
  }
  if (store == nullptr || store->is_block_lazy ||
      store->uncommitted_owner_txn != 0 || !store->HasColumn(tcol) ||
      !SnapshotOf(*store).AllVisible(*table_, txn)) {
    return std::nullopt;
  }
  ExactColumnAggSummary out;
  out.has_exact_non_null_count =
      (kind == CodecAggKind::kCount || kind == CodecAggKind::kSum);
  const uint64_t gen = std::max<uint64_t>(
      1, store->layout_generation.load(std::memory_order_acquire));
  for (size_t bi = 0; bi < store->blocks.size(); ++bi) {
    if ((bi & 255U) == 0 && !ctx->CheckCancelled().ok()) {
      return std::nullopt;
    }
    const LSTablePageBlock& blk = store->blocks[bi];
    if (blk.row_count == 0) {
      continue;
    }
    if (!blk.columns.Contains(tcol)) {
      return std::nullopt;
    }
    const LSTableColumnBlock& cb = blk.columns[tcol];
    out.row_count += blk.row_count;
    if (cb.type == ValueType::kNull) {
      continue;
    }
    if (cb.type != col_type || cb.is_unsigned != is_unsigned || cb.has_null ||
        (cb.pax_native == nullptr && cb.pax_native_bytes.empty())) {
      return std::nullopt;
    }
    const bool ok = ForEachPaxSubRegion(
        cb, 0, blk.row_count, [&](const PaxSubRegionSlice& sub) -> bool {
          uint32_t sub_dict_sz = 0;
          if ((sub.scheme == PaxChunk::Scheme::kDict ||
               sub.scheme == PaxChunk::Scheme::kOpDict) &&
              sub.data != nullptr && sub.len >= 2) {
            sub_dict_sz =
                (static_cast<uint32_t>(static_cast<uint8_t>(sub.data[0]))
                 << 8U) |
                static_cast<uint32_t>(static_cast<uint8_t>(sub.data[1]));
          }
          const CodecDesc desc = BindPaxCodecDesc(
              sub.scheme, cb.type, BlockVisibility::kAllVisible, cb.is_unsigned,
              /*has_null=*/false, /*width_bits=*/64, col.GetCollation(),
              /*dict_id=*/0, gen, sub_dict_sz);
          const CodecAggPlan plan = CanPushCodecAggregate(
              desc, kind, /*pred_holds_all=*/true, /*state_bytes=*/16,
              /*l2_budget_bytes=*/size_t{256} << 10, grant_bytes);
          if (!plan.can_push_summary) {
            return false;
          }
          const std::optional<PaxSubRegionSummary> sum =
              SummarizePaxSubRegionAllVisible(
                  sub.data, sub.len, sub.scheme, sub.param, sub.row_count,
                  cb.type, cb.is_unsigned, /*all_visible=*/true,
                  /*pred_holds_all=*/true);
          if (!sum.has_value()) {
            return false;
          }
          if (kind == CodecAggKind::kCount) {
            out.non_null_count += sum->row_count;
            return true;
          }
          if (kind == CodecAggKind::kSum) {
            if (!plan.allow_int_sum || !sum->has_exact_int_sum) {
              return false;
            }
            out.int_sum += sum->int_sum;
            out.has_exact_int_sum = true;
            out.non_null_count += sum->row_count;
            return true;
          }
          if (is_int_like) {
            if (!sum->has_int_min_max) {
              return false;
            }
            if (!out.has_int_min_max) {
              out.int_min = sum->int_min;
              out.int_max = sum->int_max;
              out.has_int_min_max = true;
            } else if (is_unsigned) {
              if (static_cast<uint64_t>(sum->int_min) <
                  static_cast<uint64_t>(out.int_min))
                out.int_min = sum->int_min;
              if (static_cast<uint64_t>(sum->int_max) >
                  static_cast<uint64_t>(out.int_max))
                out.int_max = sum->int_max;
            } else {
              out.int_min = std::min(out.int_min, sum->int_min);
              out.int_max = std::max(out.int_max, sum->int_max);
            }
            return true;
          }
          if (is_dbl) {
            if (sum->has_nan || !sum->has_dbl_min_max) {
              return false;
            }
            if (!out.has_dbl_min_max) {
              out.dbl_min = sum->dbl_min;
              out.dbl_max = sum->dbl_max;
              out.has_dbl_min_max = true;
            } else {
              out.dbl_min = std::min(out.dbl_min, sum->dbl_min);
              out.dbl_max = std::max(out.dbl_max, sum->dbl_max);
            }
            return true;
          }
          return false;
        });
    if (!ok) {
      return std::nullopt;
    }
  }
  return out;
}

std::optional<size_t> ParallelTableScanSource::NextLSTableBlockForWorker(
    WorkerState* w, size_t total_blocks) const noexcept {
  while (true) {
    if (w->lstable_block_next < w->lstable_block_end) {
      w->lstable_started = true;
      return w->lstable_block_next++;
    }
    const size_t step = std::max<size_t>(1, effective_morsel_pages_);
    const size_t morsel_count = (total_blocks + step - 1) / step;
    const size_t morsel_idx = w->next_morsel;
    if (morsel_idx >= morsel_count) {
      return std::nullopt;
    }
    w->next_morsel = (morsel_count - morsel_idx <= active_workers_)
                         ? morsel_count
                         : (morsel_idx + active_workers_);
    w->lstable_block_next = morsel_idx * step;
    w->lstable_block_end = std::min(total_blocks, w->lstable_block_next + step);
  }
}

ParallelTableScanSource::BlockState ParallelTableScanSource::EnsureLSTableBlock(
    WorkerState* w, const Transaction* check_pages, bool use_parachute) const {
  // A chain on an unrelated table invalidates the global proof. Check each
  // claimed page before pruning or reading it, including a resumed slice.
  // Recheck both generations after the chain lookup. Once verified, the
  // immutable block remains pinned for the snapshot even if a writer starts.
  auto visible = [&](size_t bi) {
    if (!check_pages) return true;
    const auto pid = lstable_store_->blocks[bi].page_id;
    return pid != 0 && pid != RowPosition{}.page_id &&
           bi < lstable_store_->page_ids.size() &&
           lstable_store_->page_ids[bi] == pid &&
           !check_pages->HasPageVersionChains(pid) &&
           !table_->RowsRewrittenInPlace() &&
           SnapshotOf(*lstable_store_) == lstable_snapshot_ &&
           lstable_snapshot_.MatchesLayout(*table_);
  };
  if (w->has_lstable_block)
    return visible(w->lstable_block_idx) ? BlockState::kReady
                                         : BlockState::kUnsafe;
  if (!w->replay_lstable_slices.empty()) {
    const auto slice = w->replay_lstable_slices.back();
    if (!visible(slice.block_idx)) return BlockState::kUnsafe;
    w->replay_lstable_slices.pop_back();
    w->lstable_block_idx = slice.block_idx;
    w->lstable_row_cursor = slice.begin;
    w->lstable_row_end = slice.end;
    w->lstable_started = true;
    w->has_lstable_block = true;
    return BlockState::kReady;
  }
  // C5: derive exact integer min/max from AllVisible PAX sub-regions when
  // block-level synopses are absent (non-null only; never uses int-sum on
  // DOUBLE/ALP).
  auto resolve_int_min_max = [&](slot_t tc, const LSTableColumnBlock& cb,
                                 uint32_t blk_rows, bool all_visible,
                                 int64_t* min_out, int64_t* max_out) -> bool {
    if (cb.has_min_max) {
      *min_out = cb.min_int;
      *max_out = cb.max_int;
      return true;
    }
    if (lstable_store_->ColumnIsLazy(tc) || !all_visible || cb.has_null ||
        cb.is_unsigned ||
        (cb.type != ValueType::kInt64 && cb.type != ValueType::kDate &&
         cb.type != ValueType::kTime) ||
        (cb.pax_native == nullptr && cb.pax_native_bytes.empty())) {
      return false;
    }
    bool have = false;
    int64_t lo = 0;
    int64_t hi = 0;
    const bool ok =
        ForEachPaxSubRegion(cb, 0, blk_rows, [&](const PaxSubRegionSlice& sub) {
          const auto sum = SummarizePaxSubRegionAllVisible(
              sub.data, sub.len, sub.scheme, sub.param, sub.row_count, cb.type,
              cb.is_unsigned, /*all_visible=*/true, /*pred_holds_all=*/true);
          if (!sum || !sum->has_int_min_max) return false;
          if (!have) {
            lo = sum->int_min;
            hi = sum->int_max;
            have = true;
          } else {
            lo = std::min(lo, sum->int_min);
            hi = std::max(hi, sum->int_max);
          }
          return true;
        });
    if (!ok || !have) return false;
    *min_out = lo;
    *max_out = hi;
    return true;
  };
  const bool block_all_visible = (check_pages == nullptr);
  const bool cf_can_reject_early =
      !composite_runtime_filters_.empty() &&
      HasNonThrowingResiduals(row_filter_.get(), output_schema_);
  auto block_rejected_by_rf = [&](const LSTablePageBlock& blk,
                                  uint32_t slice_rows) -> bool {
    for (const auto& rf : runtime_filters_) {
      if (rf.group == nullptr || rf.type == ValueType::kDouble) {
        continue;
      }
      if (rf.group->RejectsAll()) {
        rf.group->RecordRejected(slice_rows);
        return true;
      }
      const LSTableColumnBlock& cb = blk.columns[rf.table_col];
      if (cb.type == ValueType::kNull) {
        rf.group->RecordRejected(slice_rows);
        rf.group->RecordSampleRejectedBatch(slice_rows);
        return true;
      }
      if (rf.group->IsDynamicallyBypassed()) {
        continue;
      }
      int64_t lo = 0;
      int64_t hi = 0;
      if (resolve_int_min_max(rf.table_col, cb, blk.row_count,
                              block_all_visible, &lo, &hi) &&
          rf.group->RejectRange(lo, hi)) {
        rf.group->RecordRejected(slice_rows);
        rf.group->RecordSampleRejectedBatch(slice_rows);
        return true;
      }
    }
    if (cf_can_reject_early) {
      for (const auto& cf : composite_runtime_filters_) {
        if (cf.group == nullptr) {
          continue;
        }
        if (cf.group->RejectsAll()) {
          cf.group->RecordRejected(slice_rows);
          return true;
        }
        const bool any_all_null =
            std::ranges::any_of(cf.table_cols, [&](slot_t tc) noexcept {
              return blk.columns.Contains(tc) &&
                     blk.columns[tc].type == ValueType::kNull &&
                     blk.columns[tc].has_null;
            });
        if (any_all_null) {
          cf.group->RecordRejected(slice_rows);
          return true;
        }
      }
    }
    return false;
  };
  auto block_rejected_by_top_k = [&](const LSTablePageBlock& blk) -> bool {
    if (top_k_fence_ == nullptr ||
        top_k_fence_output_col_ >= OutputColumnCount()) {
      return false;
    }
    const uint64_t v = top_k_fence_->Version();
    if (v != w->top_k_fence_version) {
      top_k_fence_->CopySnapshot(&w->top_k_fence_version, &w->top_k_fence_has,
                                 &w->top_k_fence_values);
    }
    if (!w->top_k_fence_has || w->top_k_fence_values.empty()) {
      return false;
    }
    const slot_t tcol = TableColumnSlot(top_k_fence_output_col_);
    if (tcol >= blk.columns.size()) {
      return false;
    }
    const LSTableColumnBlock& cb = blk.columns[tcol];
    if (cb.type != top_k_fence_type_ || cb.is_unsigned) {
      return false;
    }
    const Value& fv = w->top_k_fence_values[0];
    if (fv.IsNull()) {
      return top_k_fence_nulls_first_ && !cb.has_null;
    }
    int64_t lo = 0;
    int64_t hi = 0;
    if (fv.type != top_k_fence_type_ || fv.IsUnsigned() ||
        !resolve_int_min_max(tcol, cb, blk.row_count, block_all_visible, &lo,
                             &hi) ||
        (cb.has_null && top_k_fence_nulls_first_)) {
      return false;
    }
    const int64_t f = fv.value.int_value;
    // Strict inequality preserves WITH TIES and ties resolved by later keys.
    return top_k_fence_ascending_ ? (lo > f) : (hi < f);
  };
  while (true) {
    if (!lstable_slices_.empty()) {
      const size_t si =
          next_lstable_block_.fetch_add(1, std::memory_order_relaxed);
      if (si >= lstable_slices_.size()) return BlockState::kEnd;
      const LSTableSlice& sl = lstable_slices_[si];
      w->lstable_block_idx = sl.block_idx;
      w->lstable_row_cursor = sl.row_begin;
      w->lstable_row_end = sl.row_end;
    } else {
      const auto bi =
          NextLSTableBlockForWorker(w, lstable_store_->blocks.size());
      if (!bi) return BlockState::kEnd;
      w->lstable_block_idx = *bi;
      w->lstable_row_cursor = 0;
      w->lstable_row_end = lstable_store_->blocks[*bi].row_count;
    }
    if (!visible(w->lstable_block_idx)) {
      // Keep the claim for the existing whole-page MVCC handoff.
      w->has_lstable_block = true;
      return BlockState::kUnsafe;
    }
    const auto& blk = lstable_store_->blocks[w->lstable_block_idx];
    if (w->lstable_row_cursor >= w->lstable_row_end) {
      continue;
    }
    if (use_parachute &&
        ParachuteRejectsBlock(static_cast<uint32_t>(w->lstable_block_idx))) {
      if (w->lstable_row_cursor == 0 && w->lstable_row_end == blk.row_count) {
        parachute_blocks_skipped_.fetch_add(1, std::memory_order_relaxed);
      }
      parachute_rows_skipped_.fetch_add(
          static_cast<uint64_t>(w->lstable_row_end - w->lstable_row_cursor),
          std::memory_order_relaxed);
      continue;
    }
    if ((!peek_compares_.empty() &&
         !blk.MatchesZoneMaps(&peek_compares_, nullptr, std::nullopt)) ||
        block_rejected_by_rf(blk, w->lstable_row_end - w->lstable_row_cursor) ||
        block_rejected_by_top_k(blk)) {
      continue;
    }
    w->lstable_started = true;
    w->has_lstable_block = true;
    return BlockState::kReady;
  }
}

StatusOr<bool> ParallelTableScanSource::NextTileLSTableFast(
    PipelineContext* ctx, size_t worker_id, TileArena& arena, TileView* out,
    size_t max_rows, PipelineWeights* weights) {
  WorkerState& w = workers_[worker_id];
  if (row_filter_ != nullptr && row_filter_->compile_decided_reject) {
    w.eof = true;
    w.pax_num_scratch.ReleaseAll();
    w.typed_tile.Reset();
    w.typed_arena.ReleaseAll();
    return false;
  }
  w.pax_num_scratch.BindGrant(ctx != nullptr ? &ctx->grant : nullptr);
  if (ctx != nullptr && ctx->grant.SpillRequested()) {
    w.pax_num_scratch.ReleaseAll();
    w.pax_num_scratch.BindGrant(&ctx->grant);
  }
  bool clean_exit = false;
  const ScopeExit scratch_guard([&]() noexcept {
    if (!clean_exit || (ctx != nullptr && ctx->grant.SpillRequested())) {
      w.pax_num_scratch.ReleaseAll();
    }
  });
  Transaction& txn = ctx->txn->txn_;
  const size_t chunk_cap = std::min(max_rows, kDefaultVectorSize);
  const bool has_uncovered_peeks = HasUncoveredBasePeeks(
      peek_compares_, base_peek_compare_count_, row_filter_ != nullptr);
  const bool is_lazy = lstable_store_->is_block_lazy;
  const size_t out_col_count = output_schema_.ColumnCount();
  auto active_blk = [&](size_t bi) -> const LSTablePageBlock& {
    return is_lazy ? w.lazy_block : lstable_store_->blocks[bi];
  };
  auto active_col_pins = [&]() noexcept -> std::span<const BufferPin> {
    return (is_lazy && w.has_lazy_transient_pins)
               ? std::span<const BufferPin>(w.lazy_transient_pins)
               : std::span<const BufferPin>{};
  };
  auto append_block_rows = [&]<bool IsGather>(
                               const LSTablePageBlock& blk, uint32_t r0,
                               size_t count, const uint32_t* rel_sel,
                               ScanTileWriter* dst, bool emit_only) -> Status {
    return AppendLSTableBlockRowsWithScratch<IsGather>(
        blk, r0, count, rel_sel, dst, emit_only, output_schema_, emit_slots_,
        [this](size_t oc) noexcept { return TableColumnSlot(oc); },
        lstable_store_, lstable_dict_ids_, lstable_snapshot_.generation,
        capture_positions_, &w.pax_packed_cache, active_col_pins(),
        &w.pax_num_scratch);
  };
  auto resolve_out_col = [&](size_t bi, size_t oc) -> Status {
    if (!is_lazy || oc >= out_col_count) return Status::kSuccess;
    return ResolveWorkerLSTableColumn(ctx, &w, bi, TableColumnSlot(oc),
                                      output_schema_.GetColumn(oc).Type());
  };
  auto resolve_out_cols = [&](size_t bi, bool emit_only) -> Status {
    if (!is_lazy) return Status::kSuccess;
    if (emit_only && !emit_slots_.empty()) {
      for (const size_t oc : emit_slots_) {
        RETURN_IF_FAIL(resolve_out_col(bi, oc));
      }
      return Status::kSuccess;
    }
    for (size_t oc = 0; oc < out_col_count; ++oc) {
      RETURN_IF_FAIL(resolve_out_col(bi, oc));
    }
    return Status::kSuccess;
  };
  auto resolve_uncovered_peeks = [&](size_t bi) -> Status {
    if (!is_lazy || !has_uncovered_peeks) return Status::kSuccess;
    for (const IntegerPeekCompare& peek :
         std::span(peek_compares_).first(base_peek_compare_count_)) {
      if (IsUncoveredBasePeek(peek_compares_, base_peek_compare_count_,
                              row_filter_ != nullptr, peek)) {
        RETURN_IF_FAIL(ResolveWorkerLSTableColumn(ctx, &w, bi, peek.column));
      }
    }
    return Status::kSuccess;
  };
  auto resolve_rf_cols = [&](size_t bi) -> Status {
    if (!is_lazy) return Status::kSuccess;
    for (const auto& rf : runtime_filters_) {
      if (rf.group != nullptr) {
        RETURN_IF_FAIL(ResolveWorkerLSTableColumn(ctx, &w, bi, rf.table_col));
      }
    }
    return Status::kSuccess;
  };
  auto resolve_vf_cols = [&](size_t bi) -> Status {
    if (!is_lazy) return Status::kSuccess;
    for (const auto& vf : varchar_runtime_filters_) {
      if (vf.group != nullptr && !vf.group->RejectsAll()) {
        RETURN_IF_FAIL(ResolveWorkerLSTableColumn(ctx, &w, bi, vf.table_col,
                                                  ValueType::kVarChar));
      }
    }
    return Status::kSuccess;
  };
  auto resolve_cf_cols = [&](size_t bi) -> Status {
    if (!is_lazy) return Status::kSuccess;
    for (const auto& cf : composite_runtime_filters_) {
      if (cf.group != nullptr && !cf.group->RejectsAll()) {
        for (const slot_t tc : cf.table_cols) {
          RETURN_IF_FAIL(ResolveWorkerLSTableColumn(ctx, &w, bi, tc));
        }
      }
    }
    return Status::kSuccess;
  };
  auto resolve_row_filter_cols = [&](size_t bi) -> Status {
    if (!is_lazy || row_filter_ == nullptr) return Status::kSuccess;
    auto resolve_clause = [&](const auto& clause) -> Status {
      for (const auto& p : clause.simple) {
        RETURN_IF_FAIL(resolve_out_col(bi, p.column));
        if (p.column_payload) {
          RETURN_IF_FAIL(resolve_out_col(bi, p.right_column));
        }
      }
      for (const auto& m : clause.prebuilt_membership) {
        RETURN_IF_FAIL(resolve_out_col(bi, m.column));
        if (m.packed_pair_col2.has_value()) {
          RETURN_IF_FAIL(resolve_out_col(bi, *m.packed_pair_col2));
        }
        if (m.distinct_witness_minmax != nullptr) {
          RETURN_IF_FAIL(resolve_out_col(bi, m.witness_column));
        }
      }
      for (const slot_t nc : clause.not_null_columns) {
        RETURN_IF_FAIL(resolve_out_col(bi, nc));
      }
      return Status::kSuccess;
    };
    RETURN_IF_FAIL(resolve_clause(*row_filter_));
    if (HasOnlySimpleDisjunctiveBranches(*row_filter_)) {
      for (const auto& br : row_filter_->disjunctive_branches) {
        RETURN_IF_FAIL(resolve_clause(br));
      }
    }
    return Status::kSuccess;
  };
  std::vector<WorkerState::LSTableSlice> consumed_slices;
  consumed_slices.reserve(16);
  auto record_consumed = [&](size_t bi, uint32_t begin, uint32_t end) {
    if (begin >= end) return;
    if (!consumed_slices.empty() && consumed_slices.back().block_idx == bi &&
        consumed_slices.back().end == begin) {
      consumed_slices.back().end = end;
      return;
    }
    consumed_slices.push_back(
        WorkerState::LSTableSlice{.block_idx = bi, .begin = begin, .end = end});
  };
  ScopeExit rollback_slices([&]() noexcept {
    if (consumed_slices.empty()) return;
    try {
      if (w.has_lstable_block && w.lstable_row_cursor < w.lstable_row_end) {
        if (!consumed_slices.empty() &&
            consumed_slices.back().block_idx == w.lstable_block_idx &&
            consumed_slices.back().end == w.lstable_row_cursor) {
          consumed_slices.back().end = w.lstable_row_end;
        } else {
          consumed_slices.push_back(
              WorkerState::LSTableSlice{.block_idx = w.lstable_block_idx,
                                        .begin = w.lstable_row_cursor,
                                        .end = w.lstable_row_end});
        }
      }
      std::reverse(consumed_slices.begin(), consumed_slices.end());
      if (w.replay_lstable_slices.empty()) {
        w.replay_lstable_slices.swap(consumed_slices);
      } else {
        for (const auto& s : consumed_slices) {
          w.replay_lstable_slices.push_back(s);
        }
      }
      w.has_lstable_block = false;
      w.eof = false;
    } catch (...) {
      // Best-effort under OS OOM; consumed_slices pre-reserved 16 entries.
    }
    if (weights != nullptr) weights->size = 0;
  });
  ScanTileWriter out_writer;
  const ScopeExit out_guard([&]() noexcept { out_writer.Abort(); });
  auto finish_out = [&]() -> StatusOr<bool> {
    if (out_writer.Empty()) {
      out_writer.Abort();
      rollback_slices.Release();
      clean_exit = true;
      return false;
    }
    RETURN_IF_FAIL(out_writer.Finish(out));
    rollback_slices.Release();
    clean_exit = true;
    return true;
  };
  while (true) {
    RETURN_IF_FAIL(ctx->CheckCancelled());
    const bool global = lstable_snapshot_.AllVisible(*table_, txn) &&
                        SnapshotOf(*lstable_store_) == lstable_snapshot_;
    const bool use_parachute =
        global && parachute_active_ && ParachuteParentsStillVisible(txn);
    BlockState state = BlockState::kUnsafe;
    if (global) {
      state = EnsureLSTableBlock(&w, nullptr, use_parachute);
    } else if (txn.IsReadOnly() && !txn.IsFailed() && !txn.IsFinished() &&
               txn.IsManagerAttached() && txn.ID() == lease_owner_ &&
               txn.SnapshotTimestamp() == lstable_snapshot_ts_ &&
               table_lease_ && table_lease_->Valid() &&
               lstable_store_->uncommitted_owner_txn == 0 &&
               SnapshotOf(*lstable_store_) == lstable_snapshot_) {
      // OpenParallel certified AllVisible for this committed-only immutable
      // store (and for lazy columns, verified each column's backing_tlcs is an
      // immutable TlcsFile pinned to lstable_snapshot_) while txn pinned its
      // snapshot in active_snapshots_ and held table_lease_. Any concurrent
      // writer commits strictly after lstable_snapshot_ts_ and cannot mutate
      // this store, its backing_tlcs, or become visible to txn (matching
      // FullScanIterator::CheckLSTableResume). Keep use_parachute = false when
      // !global. Read-write transactions stay on the fallback/conflict path
      // below because TransactionWriteSet::empty() is non-atomic and own writes
      // remain immediately visible.
      state = EnsureLSTableBlock(&w, nullptr, /*use_parachute=*/false);
    }
    if (state == BlockState::kEnd) {
      w.eof = true;
      w.ResetPaxPackedCache();
      w.ResetLazyBlockCache();
      w.pax_num_scratch.ReleaseAll();
      w.typed_tile.Reset();
      w.typed_arena.ReleaseAll();
      return finish_out();
    }
    if (state == BlockState::kUnsafe) {
      if (active_workers_ == 1 && !w.lstable_started && !w.has_lstable_block &&
          out_writer.Empty()) {
        Status ms = Status::kSuccess;
        morsel_store_.reset();
        morsel_tlcs_.reset();
        morsels_ = table_->BuildScanMorsels(txn, pages_per_morsel_, &ms);
        RETURN_IF_FAIL(ms);
        lstable_fast_path_ = false;
        ClearActiveParachuteState();
        w.ResetLazyBlockCache();
        w.pax_num_scratch.ReleaseAll();
        w.next_morsel = 0;
        out_writer.Abort();
        rollback_slices.Release();
        return NextTileWorker(ctx, worker_id, arena, out, max_rows);
      }
      if (lstable_slices_.empty() &&
          (!w.has_lstable_block || w.lstable_row_cursor == 0)) {
        w.ResetPaxPackedCache();
        w.ResetLazyBlockCache();
        w.pax_num_scratch.ReleaseAll();
        w.lstable_mvcc_fallback = true;
        if (w.has_lstable_block) {
          w.has_lstable_block = false;
          w.iter.emplace(table_->BeginMorselScan(
              txn,
              Table::ScanMorsel{
                  lstable_store_->blocks[w.lstable_block_idx].page_id},
              projection_, nullptr, std::nullopt,
              peek_compares_.empty() ? nullptr : &peek_compares_, nullptr,
              ValueType::kNull, &ctx->grant));
          AttachFiltersToIterator(&w.iter.value());
          if (const Status st = w.iter->GetStatus(); !st.ok()) {
            w.iter.reset();
            return st;
          }
        }
        // NextTileWorker resets out. Return the completed prefix first.
        if (!out_writer.Empty()) return finish_out();
        out_writer.Abort();
        rollback_slices.Release();
        return NextTileWorker(ctx, worker_id, arena, out, max_rows);
      }
      return StatusError(StatusCode::kConflicts,
                         "table modified concurrently during columnar scan");
    }
    const size_t bi = w.lstable_block_idx;
    if (w.pax_packed_block_idx != bi ||
        w.pax_packed_store != lstable_store_.get()) {
      w.ResetPaxPackedCache();
      w.pax_packed_block_idx = bi;
      w.pax_packed_store = lstable_store_.get();
    }
    w.pax_num_scratch.ResetForBlock(lstable_store_.get(), bi);
    if (w.lstable_row_cursor >= w.lstable_row_end) {
      w.has_lstable_block = false;
      continue;
    }

    if (row_filter_ == nullptr && emit_slots_.empty() && !HasRuntimeFilters() &&
        !has_uncovered_peeks && !(use_parachute && parachute_has_row_codes_)) {
      RETURN_IF_FAIL(resolve_out_cols(bi, /*emit_only=*/false));
      const LSTablePageBlock& blk = active_blk(bi);
      if (!out_writer.Active()) {
        out_writer.Init(arena, output_schema_, static_cast<uint32_t>(chunk_cap),
                        capture_positions_);
      }
      const size_t space = chunk_cap - out_writer.Size();
      const auto avail =
          static_cast<size_t>(w.lstable_row_end - w.lstable_row_cursor);
      size_t take = std::min(space, avail);
      // Keep weighted and plain output in separate batches. A local page
      // check alone does not authorize a closed aggregate.
      size_t representatives = 0;
      if (!is_lazy && weights && global && out_writer.Empty()) {
        std::array<uint32_t, kDefaultVectorSize> starts;
        RunBoundaries runs{.length = take};
        size_t col = 0;
        for (; col < OutputColumnCount(); ++col) {
          const auto& block = blk.columns[TableColumnSlot(col)];
          if (block.type != output_schema_.GetColumn(col).Type() ||
              !runs.Intersect(block, w.lstable_row_cursor, &w.pax_packed_cache))
            break;
        }
        if (col == OutputColumnCount())
          representatives = runs.Gather(starts, *weights);
        if (representatives) {
          take = runs.length;
          RETURN_IF_FAIL(append_block_rows.template operator()<true>(
              blk, w.lstable_row_cursor, representatives, starts.data(),
              &out_writer, /*emit_only=*/false));
          weights->size = representatives;
          if (ctx != nullptr) {
            ctx->c10_run_aligned_batches.fetch_add(1,
                                                   std::memory_order_relaxed);
            ctx->c10_run_aligned_runs.fetch_add(representatives,
                                                std::memory_order_relaxed);
          }
        }
      }
      bool fence_filtered = false;
      if (!representatives && !is_lazy && top_k_fence_ != nullptr &&
          top_k_fence_output_col_ < OutputColumnCount() &&
          OutputColumnCount() >= 2 && take > 0 && take <= kDefaultVectorSize) {
        const uint64_t fv_ver = top_k_fence_->Version();
        if (fv_ver != w.top_k_fence_version) {
          top_k_fence_->CopySnapshot(&w.top_k_fence_version, &w.top_k_fence_has,
                                     &w.top_k_fence_values);
        }
        if (w.top_k_fence_has && !w.top_k_fence_values.empty()) {
          const Value& fv = w.top_k_fence_values[0];
          const slot_t tcol = TableColumnSlot(top_k_fence_output_col_);
          if (!fv.IsNull() && fv.type == top_k_fence_type_ &&
              !fv.IsUnsigned() && tcol < blk.columns.size()) {
            const LSTableColumnBlock& cb = blk.columns[tcol];
            if (cb.type == top_k_fence_type_ && !cb.is_unsigned) {
              const uint32_t r0 = w.lstable_row_cursor;
              const uint8_t* nulls =
                  (cb.has_null && cb.Nulls().size() >= r0 + take)
                      ? (cb.Nulls().data() + r0)
                      : nullptr;
              std::array<int64_t, kDefaultVectorSize> fvals;
              const int64_t* vptr = nullptr;
              const bool has_for_storage =
                  cb.dict == nullptr &&
                  ((cb.for_width == 0 && cb.has_min_max &&
                    cb.min_int == cb.max_int && cb.min_int == cb.for_base) ||
                   ((cb.for_width == 1 || cb.for_width == 2 ||
                     cb.for_width == 4) &&
                    cb.for_bytes.size() >=
                        static_cast<size_t>(blk.row_count) * cb.for_width));
              if (!cb.int_cells.empty()) {
                vptr = cb.int_cells.data() + r0;
              } else if (!has_for_storage &&
                         HasValidLSTablePaxBlock(cb, blk.row_count)) {
                ASSIGN_OR_RETURN(const int64_t*, pax_data,
                                 w.pax_num_scratch.GetOrDecode(blk, tcol, cb));
                if (pax_data != nullptr && r0 <= blk.row_count &&
                    take <= blk.row_count - r0) {
                  vptr = pax_data + r0;
                }
              } else {
                cb.MaterializeIntSlice(r0, take, fvals.data());
                vptr = fvals.data();
              }
              if (vptr != nullptr) {
                const int64_t f = fv.value.int_value;
                std::array<uint32_t, kDefaultVectorSize> keep_sel;
                size_t kept = 0;
                for (size_t i = 0; i < take; ++i) {
                  if (nulls != nullptr && nulls[i] != 0U) {
                    if (top_k_fence_nulls_first_) {
                      keep_sel[kept++] = static_cast<uint32_t>(i);
                    }
                    continue;
                  }
                  const bool pass =
                      top_k_fence_ascending_ ? (vptr[i] <= f) : (vptr[i] >= f);
                  if (pass) {
                    keep_sel[kept++] = static_cast<uint32_t>(i);
                  }
                }
                if (kept < take) {
                  if (kept > 0) {
                    RETURN_IF_FAIL(append_block_rows.template operator()<true>(
                        blk, r0, kept, keep_sel.data(), &out_writer,
                        /*emit_only=*/false));
                  }
                  fence_filtered = true;
                }
              }
            }
          }
        }
      }
      if (!representatives && !fence_filtered)
        RETURN_IF_FAIL(append_block_rows.template operator()<false>(
            blk, w.lstable_row_cursor, take, nullptr, &out_writer,
            /*emit_only=*/false));
      const uint32_t next_cur =
          w.lstable_row_cursor + static_cast<uint32_t>(take);
      record_consumed(w.lstable_block_idx, w.lstable_row_cursor, next_cur);
      w.lstable_row_cursor = next_cur;
      if (w.lstable_row_cursor >= w.lstable_row_end) {
        w.has_lstable_block = false;
      }
      if (representatives || out_writer.Size() >= chunk_cap) {
        return finish_out();
      }
      continue;
    }

    const size_t remaining = chunk_cap - out_writer.Size();
    if (remaining == 0) {
      return finish_out();
    }
    const auto avail =
        static_cast<size_t>(w.lstable_row_end - w.lstable_row_cursor);
    size_t direct_take = std::min(avail, chunk_cap);
    bool direct = false;
    const bool has_double_rf = std::ranges::any_of(
        runtime_filters_, [](const IntRuntimeFilterEntry& rf) {
          return rf.type == ValueType::kDouble;
        });
    const bool use_parachute_rows = use_parachute && parachute_has_row_codes_;
    if (const auto cols = CompressedFilterColumns();
        !use_parachute_rows && !cols.empty() &&
        varchar_runtime_filters_.empty() && !has_double_rf) {
      // Keep 1024-row FastLanes tiles aligned to first_row == 0 instead of
      // slicing mid-tile when a partial output batch would likely overflow.
      if (!out_writer.Empty() && remaining < direct_take &&
          w.last_packed_taken > 0U &&
          w.last_packed_kept * direct_take > remaining * w.last_packed_taken) {
        return finish_out();
      }
      std::array<const LSTableColumnBlock*, kMaxJitCols> keys;
      for (size_t i = 0; i < cols.size(); ++i) {
        if (is_lazy) {
          RETURN_IF_FAIL(ResolveWorkerLSTableColumn(ctx, &w, bi, cols[i]));
        }
        keys[i] = &active_blk(bi).columns[cols[i]];
      }
      if (w.pax_packed_block_idx != bi ||
          w.pax_packed_store != lstable_store_.get()) {
        w.ResetPaxPackedCache();
        w.pax_packed_block_idx = bi;
        w.pax_packed_store = lstable_store_.get();
      }
      uint64_t fused_rf_mask = 0ULL;
      ASSIGN_OR_RETURN(
          bool, compressed,
          TryFilterPackedColumns(ctx, std::span(keys).first(cols.size()),
                                 w.lstable_row_cursor, direct_take,
                                 &w.filter_sel, &w.pax_packed_cache,
                                 /*rf_block=*/nullptr, /*active_mask=*/nullptr,
                                 /*fused_rf_mask_out=*/nullptr));
      if (compressed) {
        w.last_packed_kept = w.filter_sel.size();
        w.last_packed_taken = direct_take;
      }
      if (compressed && !w.filter_sel.empty() && !runtime_filters_.empty()) {
        bool has_fusible_int_rf = false;
        const size_t max_rfs = std::min<size_t>(runtime_filters_.size(), 64U);
        for (size_t rfi = 0; rfi < max_rfs; ++rfi) {
          if (((w.pax_rf_skip_mask >> rfi) & 1ULL) != 0ULL) continue;
          const auto& rf = runtime_filters_[rfi];
          if (ClassifyEncodedRf(rf.group.get(), rf.type).kind !=
              StageProgram::EncodedRfKind::kNone) {
            has_fusible_int_rf = true;
            break;
          }
        }
        if (has_fusible_int_rf) {
          RETURN_IF_FAIL(resolve_rf_cols(bi));
          alignas(64) std::array<uint32_t, kDefaultVectorSize> rf_staged_sel;
          size_t rf_out_n = 0;
          ASSIGN_OR_RETURN(
              bool, rf_ok,
              TryApplyEncodedRuntimeFilters(
                  ctx, active_blk(bi), w.lstable_row_cursor, direct_take,
                  w.filter_sel, rf_staged_sel.data(), &rf_out_n,
                  &w.pax_packed_cache, &w.pax_num_scratch, &fused_rf_mask,
                  &w.pax_rf_skip_mask));
          if (rf_ok) {
            if (rf_out_n == 0U) {
              w.filter_sel.clear();
            } else if (rf_out_n < w.filter_sel.size()) {
              w.filter_sel.assign(rf_staged_sel.data(),
                                  rf_staged_sel.data() + rf_out_n);
            }
          }
        }
      }
      if (compressed && !w.filter_sel.empty() &&
          !composite_runtime_filters_.empty()) {
        RETURN_IF_FAIL(resolve_cf_cols(bi));
        if (!CanEvalCompositeRuntimeFiltersOnLSTableBlock(
                active_blk(bi), w.lstable_row_cursor, direct_take,
                composite_runtime_filters_)) {
          compressed = false;
        }
      }
      bool has_remaining_rf = false;
      for (size_t rfi = 0; rfi < runtime_filters_.size(); ++rfi) {
        const auto& rf = runtime_filters_[rfi];
        if (rf.group == nullptr || rf.type == ValueType::kDouble) continue;
        if (rfi < 64U && (fused_rf_mask & (uint64_t{1} << rfi)) != 0ULL) {
          continue;
        }
        has_remaining_rf = true;
        break;
      }
      if (compressed && has_remaining_rf && !w.filter_sel.empty()) {
        RETURN_IF_FAIL(resolve_rf_cols(bi));
        // Apply remaining un-fused INT64/DATE/TIME runtime filters to the
        // packed-JIT survivors after row_filter_ so scan-filter error order is
        // preserved.
        bool rf_first = false;
        Status filter_err = Status::kSuccess;
        direct = EvalLSTableBlockFilter(
            active_blk(bi), w.lstable_row_cursor, direct_take, output_schema_,
            [this](slot_t c) noexcept { return TableColumnSlot(c); },
            peek_compares_, base_peek_compare_count_, /*row_filter=*/nullptr,
            runtime_filters_, /*exact_only=*/true,
            /*apply_runtime_filters=*/true, /*apply_uncovered_peeks=*/false,
            rf_first, &w.filter_sel, ctx, &w.pred_order, &w.pax_num_scratch,
            &filter_err, fused_rf_mask);
        RETURN_IF_FAIL(filter_err);
      } else {
        direct = compressed;
      }
      if (direct && !composite_runtime_filters_.empty() &&
          !w.filter_sel.empty()) {
        bool cf_first = false;
        const auto cf_order =
            RefreshWorkerRfOrder<AdaptiveClusterState::kMaxCompositeRf>(
                composite_runtime_filters_, &w.pred_order.cf_order,
                &w.pred_order.cf_order_count, &w.pred_order.cf_order_batches,
                ctx);
        ApplyCompositeRuntimeFiltersOnLSTableBlock(
            active_blk(bi), w.lstable_row_cursor, direct_take,
            composite_runtime_filters_, cf_first, &w.filter_sel, &w.tuple_buf,
            cf_order);
      }
    }
    if (!use_parachute_rows && !direct &&
        (row_filter_ == nullptr || HasOnlySimplePredicates(*row_filter_)) &&
        (row_filter_ != nullptr || !runtime_filters_.empty() ||
         !varchar_runtime_filters_.empty() ||
         !composite_runtime_filters_.empty() || has_uncovered_peeks)) {
      direct_take = std::min(avail, chunk_cap);
      RETURN_IF_FAIL(resolve_uncovered_peeks(bi));
      RETURN_IF_FAIL(resolve_row_filter_cols(bi));
      RETURN_IF_FAIL(resolve_rf_cols(bi));
      RETURN_IF_FAIL(resolve_vf_cols(bi));
      RETURN_IF_FAIL(resolve_cf_cols(bi));
      Status filter_err = Status::kSuccess;
      direct = EvalLSTableBlockSimpleWithBuf(
          active_blk(bi), w.lstable_row_cursor, direct_take, output_schema_,
          [this](slot_t c) noexcept { return TableColumnSlot(c); },
          peek_compares_, base_peek_compare_count_, row_filter_.get(),
          runtime_filters_, varchar_runtime_filters_,
          composite_runtime_filters_, &w.filter_sel, ctx, &w.pred_order,
          &w.tuple_buf, &w.pax_num_scratch, &filter_err);
      RETURN_IF_FAIL(filter_err);
    }
    if (direct) {
      const size_t sel_n = w.filter_sel.size();
      if (sel_n <= chunk_cap - out_writer.Size()) {
        if (sel_n > 0) {
          RETURN_IF_FAIL(resolve_out_cols(bi, /*emit_only=*/true));
          if (!out_writer.Active()) {
            out_writer.Init(arena, EmitSchema(),
                            static_cast<uint32_t>(chunk_cap),
                            capture_positions_);
          }
          RETURN_IF_FAIL(sel_n == direct_take
                             ? append_block_rows.template operator()<false>(
                                   active_blk(bi), w.lstable_row_cursor,
                                   direct_take, nullptr, &out_writer,
                                   /*emit_only=*/true)
                             : append_block_rows.template operator()<true>(
                                   active_blk(bi), w.lstable_row_cursor, sel_n,
                                   w.filter_sel.data(), &out_writer,
                                   /*emit_only=*/true));
        }
        const uint32_t next_cur =
            w.lstable_row_cursor + static_cast<uint32_t>(direct_take);
        record_consumed(w.lstable_block_idx, w.lstable_row_cursor, next_cur);
        w.lstable_row_cursor = next_cur;
        if (w.lstable_row_cursor >= w.lstable_row_end) {
          w.has_lstable_block = false;
        }
        if (out_writer.Size() >= chunk_cap || out_writer.Size() >= 512) {
          return finish_out();
        }
        continue;
      }
      if (!out_writer.Empty()) {
        return finish_out();
      }
    }
    const size_t decode_cap = std::min(remaining, kDefaultVectorSize);
    // Pre-filter on compressed LSTable columns before decoding payload rows.
    // Compiled simple/membership/not_null/disjunctive clauses precede any
    // may-throw conjunct in CompileScanFilter; runtime filters are applied
    // only when all remaining residuals are proven non-throwing so they never
    // mask a scan-filter runtime error.
    const bool residuals_non_throwing =
        (!runtime_filters_.empty() || !composite_runtime_filters_.empty()) &&
        HasNonThrowingResiduals(row_filter_.get(), output_schema_);
    const bool can_prefilter_rf =
        !runtime_filters_.empty() && residuals_non_throwing;
    const bool can_prefilter_cf =
        !composite_runtime_filters_.empty() && residuals_non_throwing;
    const bool can_prefilter_row =
        row_filter_ != nullptr &&
        (!row_filter_->simple.empty() ||
         !row_filter_->prebuilt_membership.empty() ||
         !row_filter_->not_null_columns.empty() ||
         (!row_filter_->disjunctive_branches.empty() &&
          HasOnlySimpleDisjunctiveBranches(*row_filter_)));
    w.typed_tile.Reset();
    w.typed_arena.Reset();
    ScanTileWriter typed_writer;
    typed_writer.Init(w.typed_arena, output_schema_,
                      static_cast<uint32_t>(decode_cap), capture_positions_);
    const ScopeExit typed_guard([&]() noexcept {
      typed_writer.Abort();
      w.typed_tile.Reset();
      w.typed_arena.Reset();
    });
    bool reached_end = false;
    while (typed_writer.Size() < decode_cap) {
      // Without the global proof, re-enter the snapshot and lease guard before
      // crossing a block boundary.
      if (!w.has_lstable_block) {
        if (!global) {
          break;
        }
        RETURN_IF_FAIL(ctx->CheckCancelled());
        if (EnsureLSTableBlock(&w, nullptr, use_parachute) ==
            BlockState::kEnd) {
          reached_end = true;
          break;
        }
      }
      const size_t cur_bi = w.lstable_block_idx;
      if (w.pax_packed_block_idx != cur_bi ||
          w.pax_packed_store != lstable_store_.get()) {
        w.ResetPaxPackedCache();
        w.pax_packed_block_idx = cur_bi;
        w.pax_packed_store = lstable_store_.get();
      }
      w.pax_num_scratch.ResetForBlock(lstable_store_.get(), cur_bi);
      const auto cur_avail =
          static_cast<size_t>(w.lstable_row_end - w.lstable_row_cursor);
      const size_t take = std::min(decode_cap - typed_writer.Size(), cur_avail);
      if (has_uncovered_peeks || use_parachute_rows || can_prefilter_rf ||
          can_prefilter_cf || can_prefilter_row) {
        bool pre_first = true;
        w.filter_sel.clear();
        if (has_uncovered_peeks) {
          RETURN_IF_FAIL(resolve_uncovered_peeks(cur_bi));
          FilterLSTableSliceByUncoveredPeeks(
              active_blk(cur_bi), w.lstable_row_cursor, take, peek_compares_,
              base_peek_compare_count_, row_filter_ != nullptr, &w.filter_sel);
          pre_first = false;
        }
        if ((pre_first || !w.filter_sel.empty()) && use_parachute_rows &&
            cur_bi + 1 < parachute_block_row_offsets_.size()) {
          const uint64_t row_off =
              parachute_block_row_offsets_[cur_bi] + w.lstable_row_cursor;
          if (row_off + take <= parachute_block_row_offsets_[cur_bi + 1] &&
              FilterParachuteBlockRows(parachute_filter_ptrs_, row_off,
                                       static_cast<uint32_t>(take),
                                       &w.parachute_sel)) {
            const size_t before_n = pre_first ? take : w.filter_sel.size();
            bool applied = true;
            if (pre_first) {
              w.filter_sel.swap(w.parachute_sel);
              pre_first = false;
            } else {
              applied = IntersectSortedSelection(&w.filter_sel, w.parachute_sel,
                                                 &w.parachute_intersect);
            }
            if (applied && before_n > w.filter_sel.size()) {
              parachute_rows_skipped_.fetch_add(
                  static_cast<uint64_t>(before_n - w.filter_sel.size()),
                  std::memory_order_relaxed);
            }
          }
        }
        if ((pre_first || !w.filter_sel.empty()) &&
            (can_prefilter_rf || can_prefilter_row)) {
          if (can_prefilter_rf) RETURN_IF_FAIL(resolve_rf_cols(cur_bi));
          if (can_prefilter_row) {
            RETURN_IF_FAIL(resolve_row_filter_cols(cur_bi));
          }
          bool used_encoded_mask = false;
          uint64_t fused_pre_rf_mask = 0ULL;
          if (!pre_first && !w.filter_sel.empty() &&
              w.filter_sel.size() < take && take <= kDefaultVectorSize &&
              can_prefilter_row && !has_double_rf) {
            if (const auto pre_cols = CompressedFilterColumns();
                !pre_cols.empty()) {
              alignas(64) std::array<uint64_t, kDefaultVectorSize / 64U>
                  active_mask{};
              for (const uint32_t r : w.filter_sel) {
                if (r < take) {
                  active_mask[r >> 6U] |= uint64_t{1} << (r & 63U);
                }
              }
              std::array<const LSTableColumnBlock*, kMaxJitCols> pre_keys;
              for (size_t i = 0; i < pre_cols.size(); ++i) {
                if (is_lazy) {
                  RETURN_IF_FAIL(
                      ResolveWorkerLSTableColumn(ctx, &w, cur_bi, pre_cols[i]));
                }
                pre_keys[i] = &active_blk(cur_bi).columns[pre_cols[i]];
              }
              size_t pre_take = take;
              ASSIGN_OR_RETURN(
                  bool, ok_mask,
                  TryFilterPackedColumns(
                      ctx, std::span(pre_keys).first(pre_cols.size()),
                      w.lstable_row_cursor, pre_take, &w.filter_sel,
                      &w.pax_packed_cache, /*rf_block=*/nullptr,
                      active_mask.data(), /*fused_rf_mask_out=*/nullptr));
              used_encoded_mask = ok_mask && pre_take == take;
              if (used_encoded_mask && can_prefilter_rf &&
                  !w.filter_sel.empty()) {
                alignas(64) std::array<uint32_t, kDefaultVectorSize>
                    rf_staged_sel;
                size_t rf_out_n = 0;
                ASSIGN_OR_RETURN(
                    bool, rf_ok,
                    TryApplyEncodedRuntimeFilters(
                        ctx, active_blk(cur_bi), w.lstable_row_cursor, take,
                        w.filter_sel, rf_staged_sel.data(), &rf_out_n,
                        &w.pax_packed_cache, &w.pax_num_scratch,
                        &fused_pre_rf_mask, &w.pax_rf_skip_mask));
                if (rf_ok) {
                  if (rf_out_n == 0U) {
                    w.filter_sel.clear();
                  } else if (rf_out_n < w.filter_sel.size()) {
                    w.filter_sel.assign(rf_staged_sel.data(),
                                        rf_staged_sel.data() + rf_out_n);
                  }
                }
              }
            }
          }
          bool has_rem_pre_rf = false;
          if (can_prefilter_rf) {
            for (size_t rfi = 0; rfi < runtime_filters_.size(); ++rfi) {
              const auto& rf = runtime_filters_[rfi];
              if (rf.group == nullptr || rf.type == ValueType::kDouble) {
                continue;
              }
              if (used_encoded_mask && rfi < 64U &&
                  (fused_pre_rf_mask & (uint64_t{1} << rfi)) != 0ULL) {
                continue;
              }
              has_rem_pre_rf = true;
              break;
            }
          }
          if (!used_encoded_mask || (has_rem_pre_rf && !w.filter_sel.empty())) {
            Status filter_err = Status::kSuccess;
            (void)EvalLSTableBlockFilter(
                active_blk(cur_bi), w.lstable_row_cursor, take, output_schema_,
                [this](slot_t c) noexcept { return TableColumnSlot(c); },
                peek_compares_, base_peek_compare_count_,
                used_encoded_mask ? nullptr : row_filter_.get(),
                runtime_filters_, /*exact_only=*/false,
                /*apply_runtime_filters=*/has_rem_pre_rf,
                /*apply_uncovered_peeks=*/false, pre_first, &w.filter_sel, ctx,
                &w.pred_order, &w.pax_num_scratch, &filter_err,
                used_encoded_mask ? fused_pre_rf_mask : 0ULL);
            RETURN_IF_FAIL(filter_err);
          }
        }
        if ((pre_first || !w.filter_sel.empty()) && can_prefilter_cf) {
          RETURN_IF_FAIL(resolve_cf_cols(cur_bi));
          if (CanEvalCompositeRuntimeFiltersOnLSTableBlock(
                  active_blk(cur_bi), w.lstable_row_cursor, take,
                  composite_runtime_filters_)) {
            const auto cf_order =
                RefreshWorkerRfOrder<AdaptiveClusterState::kMaxCompositeRf>(
                    composite_runtime_filters_, &w.pred_order.cf_order,
                    &w.pred_order.cf_order_count,
                    &w.pred_order.cf_order_batches, ctx);
            ApplyCompositeRuntimeFiltersOnLSTableBlock(
                active_blk(cur_bi), w.lstable_row_cursor, take,
                composite_runtime_filters_, pre_first, &w.filter_sel,
                &w.tuple_buf, cf_order);
          }
        }
        if (pre_first || w.filter_sel.size() == take) {
          RETURN_IF_FAIL(resolve_out_cols(cur_bi, /*emit_only=*/false));
          RETURN_IF_FAIL(append_block_rows.template operator()<false>(
              active_blk(cur_bi), w.lstable_row_cursor, take, nullptr,
              &typed_writer, /*emit_only=*/false));
        } else if (!w.filter_sel.empty()) {
          RETURN_IF_FAIL(resolve_out_cols(cur_bi, /*emit_only=*/false));
          RETURN_IF_FAIL(append_block_rows.template operator()<true>(
              active_blk(cur_bi), w.lstable_row_cursor, w.filter_sel.size(),
              w.filter_sel.data(), &typed_writer, /*emit_only=*/false));
        }
      } else {
        RETURN_IF_FAIL(resolve_out_cols(cur_bi, /*emit_only=*/false));
        RETURN_IF_FAIL(append_block_rows.template operator()<false>(
            active_blk(cur_bi), w.lstable_row_cursor, take, nullptr,
            &typed_writer, /*emit_only=*/false));
      }
      const uint32_t next_cur =
          w.lstable_row_cursor + static_cast<uint32_t>(take);
      record_consumed(w.lstable_block_idx, w.lstable_row_cursor, next_cur);
      w.lstable_row_cursor = next_cur;
      if (w.lstable_row_cursor >= w.lstable_row_end) {
        w.has_lstable_block = false;
      }
    }
    if (typed_writer.Empty()) {
      if (!reached_end) {
        continue;
      }
      typed_writer.Abort();
      w.eof = true;
      w.ResetPaxPackedCache();
      w.ResetLazyBlockCache();
      w.pax_num_scratch.ReleaseAll();
      w.typed_arena.ReleaseAll();
      return finish_out();
    }
    RETURN_IF_FAIL(typed_writer.Finish(&w.typed_tile));
    const uint32_t n = w.typed_tile.Size();
    RETURN_IF_FAIL(FilterTileRows(ctx, w.typed_tile, &w));
    const size_t sel_n = w.filter_sel.size();
    if (sel_n == 0) {
      continue;
    }
    if (sel_n == n && out_writer.Empty()) {
      out_writer.Abort();
      ASSIGN_OR_RETURN(BufferPin, pin, w.typed_arena.FreezeToPin());
      w.typed_tile.AddPin(std::move(pin));
      if (!emit_slots_.empty()) {
        w.typed_tile.ProjectSlotsInPlace(emit_slots_);
      }
      *out = std::move(w.typed_tile);
      w.typed_tile.Reset();
      rollback_slices.Release();
      clean_exit = true;
      return true;
    }
    if (!out_writer.Active()) {
      const size_t init_cap =
          (sel_n >= chunk_cap || sel_n >= 512) ? sel_n : chunk_cap;
      out_writer.Init(arena, EmitSchema(), static_cast<uint32_t>(init_cap),
                      capture_positions_);
    }
    RETURN_IF_FAIL(out_writer.AppendGatherFromTile(w.typed_tile, w.filter_sel,
                                                   emit_slots_));
    if (out_writer.Size() >= chunk_cap || out_writer.Size() >= 512) {
      return finish_out();
    }
  }
}

namespace {

Status BuildValidatedPinnedVarcharSlices(
    const TlcsFile::DecodedColumnChunk& chunk,
    const LSTableColumnDictionary* fallback_dict, uint32_t r0, uint32_t take,
    const uint64_t* null_bm, TileArena& arena, StringSlice** slices_out) {
  if (slices_out == nullptr) {
    return Status::kInvalidArgument;
  }
  const size_t slice_end = static_cast<size_t>(r0) + take;
  if (chunk.dict_encoded) {
    const LSTableColumnDictionary* d =
        chunk.dict != nullptr ? chunk.dict : fallback_dict;
    if (d == nullptr || chunk.dict_codes.size() < slice_end) {
      return Status::kCorrupt;
    }
    const size_t entry_count = d->StringEntryCount();
    ASSIGN_OR_RETURN(StringSlice*, slices,
                     arena.AllocTypedPadded<StringSlice>(take, false));
    for (uint32_t i = 0; i < take; ++i) {
      if (null_bm != nullptr && tile_detail::TestNullBit(null_bm, i)) {
        slices[i] = StringSlice{};
        continue;
      }
      const uint8_t code = chunk.dict_codes[static_cast<size_t>(r0) + i];
      if (code >= entry_count) {
        return Status::kCorrupt;
      }
      const std::string_view sv = d->StringEntryAt(code);
      if (sv.size() > UINT32_MAX) {
        return Status(StatusCode::kTooBigData);
      }
      slices[i] = sv.size() <= StringSlice::kInlineLimit
                      ? StringSlice::MakeInline(sv)
                      : StringSlice::MakePointer(
                            sv.data(), static_cast<uint32_t>(sv.size()));
    }
    *slices_out = slices;
    return Status::kSuccess;
  }
  if (chunk.varchar_ends.size() < slice_end) {
    return Status::kCorrupt;
  }
  ASSIGN_OR_RETURN(StringSlice*, slices,
                   arena.AllocTypedPadded<StringSlice>(take, false));
  for (uint32_t i = 0; i < take; ++i) {
    if (null_bm != nullptr && tile_detail::TestNullBit(null_bm, i)) {
      slices[i] = StringSlice{};
      continue;
    }
    const size_t row_idx = static_cast<size_t>(r0) + i;
    const uint32_t begin = row_idx == 0 ? 0U : chunk.varchar_ends[row_idx - 1];
    const uint32_t end = chunk.varchar_ends[row_idx];
    if (end < begin || end > chunk.varchar_bytes.size()) {
      return Status::kCorrupt;
    }
    const std::string_view sv(
        reinterpret_cast<const char*>(chunk.varchar_bytes.data()) + begin,
        end - begin);
    if (sv.size() > UINT32_MAX) {
      return Status(StatusCode::kTooBigData);
    }
    slices[i] = sv.size() <= StringSlice::kInlineLimit
                    ? StringSlice::MakeInline(sv)
                    : StringSlice::MakePointer(
                          sv.data(), static_cast<uint32_t>(sv.size()));
  }
  *slices_out = slices;
  return Status::kSuccess;
}

Status BuildValidatedPinnedVarcharSlicesForSelection(
    const TlcsFile::DecodedColumnChunk& chunk,
    const LSTableColumnDictionary* fallback_dict, uint32_t r0, uint32_t take,
    const uint64_t* null_bm, std::span<const uint32_t> sel, bool copy_to_arena,
    TileArena& arena, StringSlice** slices_out) {
  if (slices_out == nullptr) {
    return Status::kInvalidArgument;
  }
  if (sel.empty() && !copy_to_arena) {
    return BuildValidatedPinnedVarcharSlices(chunk, fallback_dict, r0, take,
                                             null_bm, arena, slices_out);
  }
  const size_t slice_end = static_cast<size_t>(r0) + take;
  const LSTableColumnDictionary* d = nullptr;
  size_t entry_count = 0;
  if (chunk.dict_encoded) {
    d = chunk.dict != nullptr ? chunk.dict : fallback_dict;
    if (d == nullptr || chunk.dict_codes.size() < slice_end) {
      return Status::kCorrupt;
    }
    entry_count = d->StringEntryCount();
  } else if (chunk.varchar_ends.size() < slice_end) {
    return Status::kCorrupt;
  }
  ASSIGN_OR_RETURN(
      StringSlice*, slices,
      arena.AllocTypedPadded<StringSlice>(take, /*zero_payload=*/!sel.empty()));
  auto fill_row = [&](uint32_t i) -> Status {
    if (i >= take) {
      return Status::kCorrupt;
    }
    if (null_bm != nullptr && tile_detail::TestNullBit(null_bm, i)) {
      slices[i] = StringSlice{};
      return Status::kSuccess;
    }
    std::string_view sv;
    const size_t row_idx = static_cast<size_t>(r0) + i;
    if (chunk.dict_encoded) {
      const uint8_t code = chunk.dict_codes[row_idx];
      if (code >= entry_count) {
        return Status::kCorrupt;
      }
      sv = d->StringEntryAt(code);
    } else {
      const uint32_t begin =
          row_idx == 0 ? 0U : chunk.varchar_ends[row_idx - 1];
      const uint32_t end = chunk.varchar_ends[row_idx];
      if (end < begin || end > chunk.varchar_bytes.size()) {
        return Status::kCorrupt;
      }
      sv = std::string_view(
          reinterpret_cast<const char*>(chunk.varchar_bytes.data()) + begin,
          end - begin);
    }
    if (sv.size() > UINT32_MAX) {
      return Status(StatusCode::kTooBigData);
    }
    if (copy_to_arena) {
      ASSIGN_OR_RETURN(StringSlice, stored, arena.StoreSlice(sv));
      slices[i] = stored;
    } else {
      slices[i] = sv.size() <= StringSlice::kInlineLimit
                      ? StringSlice::MakeInline(sv)
                      : StringSlice::MakePointer(
                            sv.data(), static_cast<uint32_t>(sv.size()));
    }
    return Status::kSuccess;
  };
  if (sel.empty()) {
    for (uint32_t i = 0; i < take; ++i) {
      RETURN_IF_FAIL(fill_row(i));
    }
  } else {
    for (const uint32_t i : sel) {
      RETURN_IF_FAIL(fill_row(i));
    }
  }
  *slices_out = slices;
  return Status::kSuccess;
}

}  // namespace

Status ParallelTableScanSource::BuildPinnedVarcharSlicesForTest(
    const TlcsFile::DecodedColumnChunk& chunk,
    const LSTableColumnDictionary* fallback_dict, uint32_t r0, uint32_t take,
    const uint64_t* null_bm, TileArena& arena, StringSlice** slices_out) {
  return BuildValidatedPinnedVarcharSlices(chunk, fallback_dict, r0, take,
                                           null_bm, arena, slices_out);
}

Status ParallelTableScanSource::GatherTileThroughScanWriterForTest(
    const Schema& schema, const TileView& src, std::span<const uint32_t> sel,
    TileArena& arena, TileView* out) {
  ScanTileWriter writer;
  const auto cap = static_cast<uint32_t>(std::max<size_t>(sel.size(), 1));
  writer.Init(arena, schema, cap, /*keep_positions=*/false);
  RETURN_IF_FAIL(writer.AppendGatherFromTile(src, sel, {}));
  return writer.Finish(out);
}

Status ParallelTableScanSource::FilterTileRowsForTest(
    PipelineContext* ctx, const TileView& tile, std::vector<uint32_t>* out_sel,
    AdaptiveClusterState* adaptive) const {
  WorkerState w;
  if (adaptive != nullptr) {
    w.pred_order = *adaptive;
  }
  const Status st = FilterTileRows(ctx, tile, &w);
  if (adaptive != nullptr) {
    *adaptive = w.pred_order;
  }
  RETURN_IF_FAIL(st);
  if (out_sel != nullptr) {
    *out_sel = std::move(w.filter_sel);
  }
  return Status::kSuccess;
}

std::vector<slot_t> ParallelTableScanSource::RuntimeFilterColumnsForTest()
    const {
  std::vector<slot_t> cols;
  cols.reserve(runtime_filters_.size());
  for (const auto& rf : runtime_filters_) {
    cols.push_back(rf.table_col);
  }
  return cols;
}

std::vector<slot_t>
ParallelTableScanSource::VarcharRuntimeFilterColumnsForTest() const {
  std::vector<slot_t> cols;
  cols.reserve(varchar_runtime_filters_.size());
  for (const auto& vf : varchar_runtime_filters_) {
    cols.push_back(vf.table_col);
  }
  return cols;
}

std::vector<std::vector<slot_t>>
ParallelTableScanSource::CompositeRuntimeFilterColumnsForTest() const {
  std::vector<std::vector<slot_t>> cols;
  cols.reserve(composite_runtime_filters_.size());
  for (const auto& cf : composite_runtime_filters_) {
    cols.push_back(cf.table_cols);
  }
  return cols;
}

size_t ParallelTableScanSource::WorkerTlcsPinCountForTest(
    size_t worker_id) const noexcept {
  if (worker_id >= workers_.size()) {
    return 0;
  }
  const WorkerState& w = workers_[worker_id];
  size_t count = 0;
  for (const auto& p : w.tlcs_pins) {
    if (p != nullptr) {
      ++count;
    }
  }
  for (const auto& p : w.tlcs_forbp_pins) {
    if (p != nullptr) {
      ++count;
    }
  }
  if (w.tlcs_read_ctx.mmap_pin != nullptr) {
    ++count;
  }
  if (w.tlcs_read_ctx.cached_dg != nullptr) {
    ++count;
  }
  return count;
}

void ParallelTableScanSource::ReleaseParallelWorker(size_t worker_id) noexcept {
  if (worker_id >= workers_.size()) {
    return;
  }
  WorkerState& w = workers_[worker_id];
  w.ResetTlcsState(/*release_context=*/true);
  w.ResetLazyBlockCache();
  w.ResetPaxPackedCache();
  w.pax_num_scratch.ReleaseAll();
  w.iter.reset();
  w.typed_tile.Reset();
  w.typed_arena.ReleaseAll();
  w.pending_tile_builder.Abort();
  w.pending_tile.Reset();
  w.pending_tile_cursor = 0;
  w.pending_tile_arena.ReleaseAll();
  w.pending_rows.Release();
  w.pending_typed_count = 0;
  w.pending_typed_project = false;
  w.has_lstable_block = false;
  w.eof = true;
}

StatusOr<bool> ParallelTableScanSource::NextTileTlcsPinFast(
    PipelineContext* ctx, size_t worker_id, TileArena& arena, TileView* out,
    size_t max_rows) {
  WorkerState& w = workers_[worker_id];
  Transaction& txn = ctx->txn->txn_;
  const size_t col_count = output_schema_.ColumnCount();
  const uint32_t total_blocks = morsel_tlcs_->BlockCount();
  auto clear_tlcs_block = [&]() noexcept {
    w.ResetTlcsState(/*release_context=*/false);
  };
  bool keep_pins = false;
  const ScopeExit drop_pins_on_exit([&]() noexcept {
    if (!keep_pins) {
      clear_tlcs_block();
    }
  });
  const uint32_t slice_count = std::max<uint32_t>(1U, tlcs_slices_per_block_);
  const auto compute_slice_bounds =
      [](uint32_t blk_rows, uint32_t cnt,
         uint32_t slice_idx) noexcept -> std::pair<uint32_t, uint32_t> {
    if (cnt <= 1U) {
      return {0U, blk_rows};
    }
    const uint32_t vec_count =
        (blk_rows + static_cast<uint32_t>(kDefaultVectorSize) - 1U) /
        static_cast<uint32_t>(kDefaultVectorSize);
    const uint32_t vecs_per_slice = (vec_count + cnt - 1U) / cnt;
    const uint64_t s0 =
        static_cast<uint64_t>(slice_idx) * vecs_per_slice * kDefaultVectorSize;
    const uint64_t s1 = static_cast<uint64_t>(slice_idx + 1U) * vecs_per_slice *
                        kDefaultVectorSize;
    return {static_cast<uint32_t>(std::min<uint64_t>(blk_rows, s0)),
            static_cast<uint32_t>(std::min<uint64_t>(blk_rows, s1))};
  };
  const auto skip_rest_of_block = [&](uint32_t blk,
                                      size_t cur_morsel) noexcept {
    if (slice_count <= 1U) {
      return;
    }
    const size_t next_blk_morsel =
        (static_cast<size_t>(blk) + 1U) * slice_count;
    size_t expected = cur_morsel + 1U;
    while (expected < next_blk_morsel &&
           !next_tlcs_morsel_.compare_exchange_weak(
               expected, next_blk_morsel, std::memory_order_relaxed)) {
    }
  };
  const auto finish_slice_if_done = [&]() noexcept {
    if (w.tlcs_row_cursor >= w.tlcs_row_end) {
      if (slice_count > 1U && w.tlcs_row_end < w.tlcs_row_count) {
        w.has_tlcs_block = false;
      } else {
        clear_tlcs_block();
      }
    }
  };
  const bool need_filter = row_filter_ != nullptr || HasRuntimeFilters();
  constexpr size_t kInlineColFlags = 64;
  std::array<uint8_t, kInlineColFlags> emit_inline{};
  std::array<uint8_t, kInlineColFlags> filter_inline{};
  std::array<uint8_t, kInlineColFlags> deferred_inline{};
  std::vector<uint8_t> emit_heap;
  std::vector<uint8_t> filter_heap;
  std::vector<uint8_t> deferred_heap;
  if (col_count > kInlineColFlags) {
    RETURN_IF_FAIL(RunAllocSafe(
        [&]() {
          emit_heap.assign(col_count, 0U);
          filter_heap.assign(col_count, 0U);
          deferred_heap.assign(col_count, 0U);
        },
        "tlcs col masks alloc failed"));
  }
  uint8_t* const is_emit =
      col_count > kInlineColFlags ? emit_heap.data() : emit_inline.data();
  uint8_t* const is_filter =
      col_count > kInlineColFlags ? filter_heap.data() : filter_inline.data();
  uint8_t* const col_deferred = col_count > kInlineColFlags
                                    ? deferred_heap.data()
                                    : deferred_inline.data();
  if (emit_slots_.empty()) {
    std::fill_n(is_emit, col_count, uint8_t{1});
  } else {
    for (const size_t s : emit_slots_) {
      if (s < col_count) {
        is_emit[s] = 1U;
      }
    }
  }
  bool can_late_mat =
      need_filter || (parachute_active_ && parachute_has_row_codes_);
  if (can_late_mat && need_filter) {
    const auto mark_slot = [&](size_t s) noexcept {
      if (s >= col_count) {
        can_late_mat = false;
        return;
      }
      is_filter[s] = 1U;
    };
    for (const auto& rf : runtime_filters_) {
      if (rf.group != nullptr) {
        mark_slot(rf.output_col);
      }
    }
    for (const auto& vf : varchar_runtime_filters_) {
      if (vf.group != nullptr) {
        mark_slot(vf.output_col);
      }
    }
    for (const auto& cf : composite_runtime_filters_) {
      if (cf.group != nullptr) {
        for (const slot_t oc : cf.output_cols) {
          mark_slot(oc);
        }
      }
    }
    const auto mark_expr = [&](const Expression& expr) {
      if (!can_late_mat) {
        return;
      }
      if (!expr || relational_detail::ContainsQuery(expr)) {
        can_late_mat = false;
        return;
      }
      for (const ColumnName& cn : expr->TouchedColumns()) {
        const int idx = output_schema_.Offset(cn);
        if (idx < 0 || static_cast<size_t>(idx) >= col_count) {
          can_late_mat = false;
          return;
        }
        is_filter[static_cast<size_t>(idx)] = 1U;
      }
    };
    if (can_late_mat && row_filter_ != nullptr) {
      const auto mark_clause = [&](const auto& clause) {
        for (const auto& p : clause.simple) {
          mark_slot(p.column);
          if (p.column_payload) {
            mark_slot(p.right_column);
          }
        }
        for (const auto& m : clause.prebuilt_membership) {
          mark_slot(m.column);
          if (m.packed_pair_col2.has_value()) {
            mark_slot(*m.packed_pair_col2);
          }
          if (m.distinct_witness_minmax != nullptr) {
            mark_slot(m.witness_column);
          }
        }
        for (const slot_t nc : clause.not_null_columns) {
          mark_slot(nc);
        }
        for (const Expression& r : clause.residual) {
          mark_expr(r);
        }
      };
      mark_clause(*row_filter_);
      for (const auto& br : row_filter_->disjunctive_branches) {
        mark_clause(br);
      }
      for (const Expression& conj : row_filter_conjuncts_) {
        mark_expr(conj);
      }
    }
    if (can_late_mat && row_filter_batch_.has_value()) {
      for (const size_t s : row_filter_batch_->cold.stage.inputs) {
        mark_slot(s);
      }
    }
  }
  size_t emitted_payload_count = 0;
  size_t dead_col_count = 0;
  if (can_late_mat) {
    for (size_t oc = 0; oc < col_count; ++oc) {
      if (is_filter[oc] == 0U) {
        if (is_emit[oc] != 0U) {
          ++emitted_payload_count;
        } else {
          ++dead_col_count;
        }
      }
    }
    if (emitted_payload_count == 0U && dead_col_count == 0U) {
      can_late_mat = false;
    }
  }
  const auto is_high_selectivity = [&]() noexcept -> bool {
    return w.last_packed_taken >= 4096U &&
           w.last_packed_kept * 2U >= w.last_packed_taken;
  };
  const auto record_selectivity = [&](uint32_t seen_rows,
                                      uint32_t kept_rows) noexcept {
    w.last_packed_taken += seen_rows;
    w.last_packed_kept += kept_rows;
    if (w.last_packed_taken >= AdaptiveClusterState::kDecayThreshold) {
      w.last_packed_taken >>= 1U;
      w.last_packed_kept >>= 1U;
    }
  };
  // Columns without a FOR/BP pin are pinned together, so an unmapped block
  // reads their streams through coalesced windows.
  const auto pin_missing_cols =
      [&](uint32_t bi, auto&& want_col,
          std::vector<std::shared_ptr<TlcsFile::BufferPin>>& pins,
          std::vector<std::shared_ptr<TlcsFile::PinnedForBpBlock>>& forbp_pins,
          std::optional<uint32_t>* expected_rows) -> Status {
    constexpr size_t kPinBatch = 16;
    std::array<slot_t, kPinBatch> batch_cols{};
    std::array<size_t, kPinBatch> batch_ocs{};
    std::array<TlcsFile::BufferPin, kPinBatch> batch_pins{};
    size_t batch_n = 0;
    const auto flush_pins = [&]() -> Status {
      if (batch_n == 0) {
        return Status::kSuccess;
      }
      RETURN_IF_FAIL(morsel_tlcs_->PinBlockColumns(
          bi, std::span<const slot_t>(batch_cols.data(), batch_n),
          table_->GetSchema(),
          std::span<TlcsFile::BufferPin>(batch_pins.data(), batch_n),
          &w.tlcs_read_ctx));
      for (size_t j = 0; j < batch_n; ++j) {
        TlcsFile::BufferPin& pin = batch_pins[j];
        if (!pin.IsPinned() || pin.Chunk() == nullptr) {
          return Status::kCorrupt;
        }
        const uint32_t rc = pin.Chunk()->row_count;
        if (!expected_rows->has_value()) {
          *expected_rows = rc;
        } else if (rc != **expected_rows) {
          return Status::kCorrupt;
        }
        std::shared_ptr<TlcsFile::BufferPin> shared_pin;
        RETURN_IF_FAIL(RunAllocSafe(
            [&]() {
              shared_pin =
                  std::make_shared<TlcsFile::BufferPin>(std::move(pin));
            },
            "tlcs buffer pin alloc failed"));
        pins[batch_ocs[j]] = std::move(shared_pin);
      }
      batch_n = 0;
      return Status::kSuccess;
    };
    for (size_t oc = 0; oc < col_count; ++oc) {
      if (!want_col(oc) || pins[oc] != nullptr || forbp_pins[oc] != nullptr) {
        continue;
      }
      const slot_t tc = TableColumnSlot(oc);
      const Column& sc = output_schema_.GetColumn(oc);
      const ValueType ct = sc.Type();
      if ((ct == ValueType::kInt64 || ct == ValueType::kDate) &&
          !sc.IsUnsigned() && !sc.IsBool()) {
        ASSIGN_OR_RETURN(std::optional<TlcsFile::PinnedForBpBlock>, forbp_opt,
                         morsel_tlcs_->TryPinBlockForBp(
                             bi, tc, table_->GetSchema(), &w.tlcs_read_ctx));
        if (forbp_opt.has_value() && forbp_opt->IsPinned()) {
          const uint32_t rc = forbp_opt->RowCount();
          if (!expected_rows->has_value()) {
            *expected_rows = rc;
          } else if (rc != **expected_rows) {
            return Status::kCorrupt;
          }
          std::shared_ptr<TlcsFile::PinnedForBpBlock> shared_forbp;
          RETURN_IF_FAIL(RunAllocSafe(
              [&]() {
                shared_forbp = std::make_shared<TlcsFile::PinnedForBpBlock>(
                    std::move(*forbp_opt));
              },
              "tlcs forbp pin alloc failed"));
          forbp_pins[oc] = std::move(shared_forbp);
          continue;
        }
      }
      batch_cols[batch_n] = tc;
      batch_ocs[batch_n] = oc;
      if (++batch_n == kPinBatch) {
        RETURN_IF_FAIL(flush_pins());
      }
    }
    return flush_pins();
  };
  std::vector<std::optional<TlcsFile::ForBpSliceView>> forbp_slices;
  RETURN_IF_FAIL(
      RunAllocSafe([&]() { forbp_slices.assign(col_count, std::nullopt); },
                   "tlcs forbp slices alloc failed"));
  while (true) {
    RETURN_IF_FAIL(ctx->CheckCancelled());
    const bool all_vis =
        relational_detail::ColumnarSnapshotGuard{
            morsel_tlcs_->LayoutGeneration(), morsel_tlcs_->FirstPageId()}
            .AllVisible(*table_, txn);
    if (!all_vis) {
      clear_tlcs_block();
      if (active_workers_ == 1 && !w.tlcs_started) {
        Status ms = Status::kSuccess;
        morsel_tlcs_.reset();
        morsels_ = table_->BuildScanMorsels(txn, pages_per_morsel_, &ms);
        RETURN_IF_FAIL(ms);
        tlcs_pin_fast_path_ = false;
        ClearActiveParachuteState();
        w.next_morsel = 0;
        return NextTileWorker(ctx, worker_id, arena, out, max_rows);
      }
      return StatusError(StatusCode::kConflicts,
                         "table modified concurrently during pinned tlcs scan");
    }
    const bool use_parachute =
        parachute_active_ && ParachuteParentsStillVisible(txn);
    const bool defer_payload_pins =
        can_late_mat && emitted_payload_count > 0U &&
        (need_filter || (use_parachute && parachute_has_row_codes_)) &&
        !is_high_selectivity();
    if (!w.has_tlcs_block) {
      const size_t total_morsels =
          static_cast<size_t>(total_blocks) * slice_count;
      const size_t morsel_idx =
          next_tlcs_morsel_.fetch_add(1, std::memory_order_relaxed);
      if (morsel_idx >= total_morsels) {
        clear_tlcs_block();
        w.eof = true;
        return false;
      }
      const uint32_t bi = static_cast<uint32_t>(morsel_idx / slice_count);
      const uint32_t si = static_cast<uint32_t>(morsel_idx % slice_count);
      const bool reuse_block = w.tlcs_started && w.tlcs_block_idx == bi &&
                               w.tlcs_pins.size() == col_count &&
                               w.tlcs_forbp_pins.size() == col_count;
      const auto want_initial_col = [&](size_t oc) noexcept -> bool {
        if (!can_late_mat) {
          return true;
        }
        return is_filter[oc] != 0U ||
               (!defer_payload_pins && is_emit[oc] != 0U);
      };
      if (reuse_block) {
        const auto [slice_start, slice_end] =
            compute_slice_bounds(w.tlcs_row_count, slice_count, si);
        if (slice_start >= slice_end) {
          skip_rest_of_block(bi, morsel_idx);
          clear_tlcs_block();
          continue;
        }
        std::optional<uint32_t> expected_rows = w.tlcs_row_count;
        RETURN_IF_FAIL(pin_missing_cols(bi, want_initial_col, w.tlcs_pins,
                                        w.tlcs_forbp_pins, &expected_rows));
        w.tlcs_row_cursor = slice_start;
        w.tlcs_row_end = slice_end;
        w.has_tlcs_block = true;
      } else {
        clear_tlcs_block();
        if (use_parachute && ParachuteRejectsBlock(bi)) {
          if (si == 0) {
            if (bi + 1 < parachute_block_row_offsets_.size()) {
              parachute_rows_skipped_.fetch_add(
                  parachute_block_row_offsets_[bi + 1] -
                      parachute_block_row_offsets_[bi],
                  std::memory_order_relaxed);
            }
            parachute_blocks_skipped_.fetch_add(1, std::memory_order_relaxed);
          }
          skip_rest_of_block(bi, morsel_idx);
          continue;
        }
        if (!composite_runtime_filters_.empty() &&
            HasNonThrowingResiduals(row_filter_.get(), output_schema_)) {
          const auto rej_it = std::ranges::find_if(
              composite_runtime_filters_, [](const auto& cf) noexcept {
                return cf.group != nullptr && cf.group->RejectsAll();
              });
          if (rej_it != composite_runtime_filters_.end()) {
            if (si == 0) {
              ASSIGN_OR_RETURN(
                  uint32_t, blk_rows,
                  morsel_tlcs_->BlockRowCount(bi, &w.tlcs_read_ctx));
              rej_it->group->RecordRejected(blk_rows);
            }
            skip_rest_of_block(bi, morsel_idx);
            continue;
          }
        }
        if (!runtime_filters_.empty() || !varchar_runtime_filters_.empty() ||
            !peek_compares_.empty() || !varchar_peek_compares_.empty()) {
          const RuntimeFilterGroup* primary_rf = nullptr;
          std::optional<slot_t> primary_rf_col;
          std::array<std::pair<slot_t, const RuntimeFilterGroup*>, 16>
              extra_rfs{};
          size_t extra_n = 0;
          for (const auto& rf : runtime_filters_) {
            if (rf.group == nullptr || rf.type == ValueType::kDouble) {
              continue;
            }
            if (primary_rf == nullptr) {
              primary_rf = rf.group.get();
              primary_rf_col = rf.table_col;
            } else if (extra_n < extra_rfs.size()) {
              extra_rfs[extra_n++] = {rf.table_col, rf.group.get()};
            }
          }
          for (const auto& vf : varchar_runtime_filters_) {
            if (vf.group != nullptr && extra_n < extra_rfs.size()) {
              extra_rfs[extra_n++] = {vf.table_col, vf.group.get()};
            }
          }
          if (!morsel_tlcs_->BlockMatchesZoneMaps(
                  bi, peek_compares_.empty() ? nullptr : &peek_compares_,
                  primary_rf, primary_rf_col,
                  varchar_peek_compares_.empty() ? nullptr
                                                 : &varchar_peek_compares_,
                  &table_->GetSchema(),
                  std::span<const std::pair<slot_t, const RuntimeFilterGroup*>>(
                      extra_rfs.data(), extra_n))) {
            skip_rest_of_block(bi, morsel_idx);
            continue;
          }
        }
        std::optional<uint32_t> expected_rows;
        if (slice_count > 1 && si > 0) {
          ASSIGN_OR_RETURN(uint32_t, blk_rows,
                           morsel_tlcs_->BlockRowCount(bi, &w.tlcs_read_ctx));
          const auto [s_begin, s_end] =
              compute_slice_bounds(blk_rows, slice_count, si);
          if (s_begin >= s_end) {
            skip_rest_of_block(bi, morsel_idx);
            continue;
          }
          expected_rows = blk_rows;
        }
        std::vector<std::shared_ptr<TlcsFile::BufferPin>> block_pins;
        std::vector<std::shared_ptr<TlcsFile::PinnedForBpBlock>>
            block_forbp_pins;
        RETURN_IF_FAIL(RunAllocSafe(
            [&]() {
              block_pins.assign(col_count, nullptr);
              block_forbp_pins.assign(col_count, nullptr);
            },
            "tlcs block pins alloc failed"));
        RETURN_IF_FAIL(pin_missing_cols(bi, want_initial_col, block_pins,
                                        block_forbp_pins, &expected_rows));
        if (!expected_rows.has_value()) {
          ASSIGN_OR_RETURN(uint32_t, blk_rows,
                           morsel_tlcs_->BlockRowCount(bi, &w.tlcs_read_ctx));
          expected_rows = blk_rows;
        }
        const uint32_t block_rows = *expected_rows;
        const auto [slice_start, slice_end] =
            compute_slice_bounds(block_rows, slice_count, si);
        if (slice_start >= slice_end) {
          skip_rest_of_block(bi, morsel_idx);
          continue;
        }
        w.tlcs_pins = std::move(block_pins);
        w.tlcs_forbp_pins = std::move(block_forbp_pins);
        w.tlcs_block_idx = bi;
        w.tlcs_row_cursor = slice_start;
        w.tlcs_row_count = block_rows;
        w.tlcs_row_end = slice_end;
        w.has_tlcs_block = true;
        w.tlcs_started = true;
      }
    }

    const uint32_t r0 = w.tlcs_row_cursor;
    const size_t limit = max_rows == 0 ? kDefaultVectorSize : max_rows;
    uint32_t take = static_cast<uint32_t>(std::min<size_t>(
        {limit, kDefaultVectorSize, static_cast<size_t>(w.tlcs_row_end - r0)}));
    std::ranges::fill(forbp_slices, std::nullopt);
    for (size_t oc = 0; oc < col_count; ++oc) {
      if (oc >= w.tlcs_forbp_pins.size() || w.tlcs_forbp_pins[oc] == nullptr) {
        continue;
      }
      auto slice = w.tlcs_forbp_pins[oc]->SliceAt(r0);
      if (slice.has_value() && slice->available_rows > 0U) {
        take = std::min(take, slice->available_rows);
        forbp_slices[oc] = slice;
      } else if (w.tlcs_pins[oc] == nullptr) {
        // Mixed PAX block switched to a non-FORBP subregion mid-block; decode
        // this column lazily and fall back to flat for the remainder.
        const slot_t tc = TableColumnSlot(oc);
        ASSIGN_OR_RETURN(
            TlcsFile::BufferPin, pin,
            morsel_tlcs_->PinBlockColumn(
                w.tlcs_block_idx, tc, table_->GetSchema(), &w.tlcs_read_ctx));
        if (!pin.IsPinned() || pin.Chunk() == nullptr ||
            pin.Chunk()->row_count != w.tlcs_row_count) {
          return Status::kCorrupt;
        }
        RETURN_IF_FAIL(RunAllocSafe(
            [&]() {
              w.tlcs_pins[oc] =
                  std::make_shared<TlcsFile::BufferPin>(std::move(pin));
            },
            "tlcs fallback pin alloc failed"));
      }
    }
    bool has_parachute_sel = false;
    if (use_parachute && parachute_has_row_codes_ &&
        w.tlcs_block_idx + 1 < parachute_block_row_offsets_.size()) {
      const uint64_t row_off =
          parachute_block_row_offsets_[w.tlcs_block_idx] + r0;
      if (row_off + take <=
              parachute_block_row_offsets_[w.tlcs_block_idx + 1] &&
          FilterParachuteBlockRows(parachute_filter_ptrs_, row_off, take,
                                   &w.parachute_sel) &&
          w.parachute_sel.size() < take) {
        parachute_rows_skipped_.fetch_add(
            static_cast<uint64_t>(take - w.parachute_sel.size()),
            std::memory_order_relaxed);
        if (w.parachute_sel.empty()) {
          record_selectivity(take, 0U);
          w.tlcs_row_cursor = r0 + take;
          finish_slice_if_done();
          continue;
        }
        has_parachute_sel = true;
      }
    }
    const TileArena::Watermark mark = arena.Mark();
    ScopeExit rewind_arena([&]() noexcept { arena.Rewind(mark); });
    bool commit_out = false;
    const ScopeExit reset_out_on_err([&]() noexcept {
      if (!commit_out) {
        out->Reset();
      }
    });
    std::vector<TileColumnView> out_cols;
    ZoneMap* zm_ptr = nullptr;
    std::vector<const ZoneMap*> zms;
    bool any_zm = false;
    RETURN_IF_FAIL(RunAllocSafe(
        [&]() {
          out_cols.reserve(col_count);
          zms.assign(col_count, nullptr);
        },
        "tlcs tile cols alloc failed"));
    auto ensure_zm = [&](size_t oc) -> Status {
      if (zm_ptr == nullptr) {
        ASSIGN_OR_RETURN(ZoneMap*, allocated,
                         arena.AllocZoneMaps(static_cast<uint32_t>(col_count)));
        zm_ptr = allocated;
      }
      zms[oc] = &zm_ptr[oc];
      any_zm = true;
      return Status::kSuccess;
    };
    const auto resolve_col_phys =
        [](const Column& sc, PhysType* phys_out,
           LSTableDecimalSpec* dec_out) noexcept -> bool {
      const ValueType ct = sc.Type();
      const bool is_u = (ct == ValueType::kInt64) && sc.IsUnsigned();
      *dec_out = {};
      DecimalLayout dec_layout = DecimalLayout::kNone;
      if (ct == ValueType::kNumeric) {
        *dec_out = ClassifyLSTableDecimal(sc);
        if (dec_out->kind == LSTableDecimalKind::kDec64) {
          dec_layout = DecimalLayout::kDec64;
        } else if (dec_out->kind == LSTableDecimalKind::kDec128) {
          dec_layout = DecimalLayout::kDec128;
        } else {
          return false;
        }
      }
      *phys_out = PhysType::FromLogical(ct, is_u, dec_layout, dec_out->scale);
      return true;
    };
    const auto build_col_view =
        [&](size_t oc, const TlcsFile::DecodedColumnChunk* sparse_chunk,
            std::span<const uint32_t> sel, bool copy_strings,
            TileColumnView* cv_out) -> Status {
      const Column& sc = output_schema_.GetColumn(oc);
      const ValueType col_type = sc.Type();
      PhysType phys_type{};
      LSTableDecimalSpec dec_spec{};
      if (!resolve_col_phys(sc, &phys_type, &dec_spec)) {
        return Status::kCorrupt;
      }
      const bool is_unsigned = phys_type.is_unsigned;
      const Collation collation =
          col_type == ValueType::kVarChar
              ? static_cast<Collation>(sc.GetCollation())
              : Collation::kNone;
      const bool is_bool =
          (col_type == ValueType::kInt64) && !is_unsigned && sc.IsBool();
      const uint8_t precision =
          col_type == ValueType::kNumeric ? sc.NumericPrecision() : uint8_t{0};
      if (sparse_chunk == nullptr && forbp_slices[oc].has_value()) {
        const TlcsFile::PinnedForBpBlock& fb = *w.tlcs_forbp_pins[oc];
        if (fb.Type() != col_type || fb.RowCount() < r0 + take ||
            (fb.HasNulls() && fb.Nulls() == nullptr)) {
          return Status::kCorrupt;
        }
        const TlcsFile::ForBpSliceView& sl = *forbp_slices[oc];
        uint64_t* null_bm = nullptr;
        uint32_t null_count = 0;
        if (fb.HasNulls()) {
          const uint8_t* src_nulls = fb.Nulls() + r0;
          for (uint32_t i = 0; i < take; ++i) {
            if (src_nulls[i] != 0U) {
              if (null_bm == nullptr) {
                ASSIGN_OR_RETURN(
                    uint64_t*, bm,
                    arena.AllocNullBitmap(take, /*zero_init=*/true));
                null_bm = bm;
              }
              tile_detail::SetNullBit(null_bm, i);
              ++null_count;
            }
          }
        }
        TileColumnView cv;
        cv.data = sl.data;
        cv.null_bm = null_bm;
        cv.phys_rows = take;
        cv.null_count = null_count;
        cv.logical_type = col_type;
        cv.phys_type = phys_type;
        cv.encoding = TileEncoding::kForBp;
        cv.collation = static_cast<Collation>(sc.GetCollation());
        cv.is_bool = false;
        cv.repr = ReprFacts{
            .alias_set = ReprFacts::kUnknownAliasSet,
            .alignment = PointerAlignmentUpTo64(sl.data),
            .tail_padding_bytes = sl.tail_padded_64
                                      ? static_cast<uint32_t>(kTileTailPadBytes)
                                      : 0U,
            .slice_zero_padded = false,
        };
        cv.meta.for_bp = TileForBpMeta{
            .base = sl.base,
            .first_row = sl.first_row,
            .packed_bytes = sl.packed_bytes,
            .bit_width = sl.bit_width,
            .msb_first = sl.msb_first,
            .fastlanes = sl.fastlanes,
            .stride = sl.stride,
        };
        if (take > 0) {
          RETURN_IF_FAIL(ensure_zm(oc));
          const uint32_t non_null = take - null_count;
          if (null_count > 0) {
            zm_ptr[oc].AddNulls(null_count);
          }
          if (non_null > 0) {
            int64_t mn = fb.MinInt();
            int64_t mx = fb.MaxInt();
            if (!fb.HasMinMax() || mn > mx) {
              mn = std::numeric_limits<int64_t>::max();
              mx = std::numeric_limits<int64_t>::min();
              for (uint32_t i = 0; i < take; ++i) {
                if (null_bm != nullptr &&
                    tile_detail::TestNullBit(null_bm, i)) {
                  continue;
                }
                const int64_t v = cv.ForBpValueAt(i);
                mn = std::min(mn, v);
                mx = std::max(mx, v);
              }
            }
            if (col_type == ValueType::kDate) {
              zm_ptr[oc].AddDateRange(mn, mx, non_null);
            } else {
              zm_ptr[oc].AddIntRange(mn, mx, non_null);
            }
          }
        }
        *cv_out = cv;
        return Status::kSuccess;
      }
      const TlcsFile::DecodedColumnChunk& chunk =
          sparse_chunk != nullptr ? *sparse_chunk : *w.tlcs_pins[oc]->Chunk();
      if (chunk.type == ValueType::kNull) {
        ASSIGN_OR_RETURN(
            TileColumnView, null_cv,
            TileColumnView::MakeConstNull(col_type, phys_type, take, arena));
        null_cv.collation = collation;
        null_cv.precision = precision;
        null_cv.is_bool = is_bool;
        RETURN_IF_FAIL(ensure_zm(oc));
        zm_ptr[oc].AddNulls(take);
        *cv_out = null_cv;
        return Status::kSuccess;
      }
      if (chunk.type != col_type || chunk.is_unsigned != is_unsigned ||
          (chunk.has_null && chunk.nulls.size() < r0 + take)) {
        return Status::kCorrupt;
      }
      uint64_t* null_bm = nullptr;
      uint32_t null_count = 0;
      if (chunk.has_null) {
        const uint8_t* src_nulls = chunk.nulls.data() + r0;
        for (uint32_t i = 0; i < take; ++i) {
          if (src_nulls[i] != 0U) {
            if (null_bm == nullptr) {
              ASSIGN_OR_RETURN(uint64_t*, bm,
                               arena.AllocNullBitmap(take, /*zero_init=*/true));
              null_bm = bm;
            }
            tile_detail::SetNullBit(null_bm, i);
            ++null_count;
          }
        }
      }
      TileColumnView cv;
      cv.null_bm = null_bm;
      cv.phys_rows = take;
      cv.null_count = null_count;
      cv.logical_type = col_type;
      cv.phys_type = phys_type;
      cv.collation = collation;
      cv.precision = precision;
      cv.is_bool = is_bool;
      if (col_type == ValueType::kVarChar || col_type == ValueType::kBytes) {
        const slot_t tc = TableColumnSlot(oc);
        const LSTableColumnDictionary* dict =
            chunk.dict != nullptr ? chunk.dict : &morsel_tlcs_->Dictionary(tc);
        if (col_type == ValueType::kVarChar && !copy_strings &&
            chunk.dict_encoded && dict != nullptr && dict->active &&
            dict->bytewise_equality &&
            dict->value_type == ValueType::kVarChar &&
            chunk.dict_codes.size() >= r0 + take &&
            dict->StringEntryCount() > 0 && dict->StringEntryCount() <= 256) {
          const size_t dsz = dict->StringEntryCount();
          const uint8_t* codes = chunk.dict_codes.data() + r0;
          for (uint32_t i = 0; i < take; ++i) {
            if ((null_bm == nullptr || !tile_detail::TestNullBit(null_bm, i)) &&
                codes[i] >= dsz) {
              return Status::kCorrupt;
            }
          }
          ASSIGN_OR_RETURN(StringSlice*, dict_slices,
                           arena.AllocTypedPadded<StringSlice>(dsz, false));
          for (size_t i = 0; i < dsz; ++i) {
            const std::string_view sv = dict->StringEntryAt(i);
            if (sv.size() > UINT32_MAX) {
              return Status(StatusCode::kTooBigData);
            }
            dict_slices[i] =
                sv.size() <= StringSlice::kInlineLimit
                    ? StringSlice::MakeInline(sv)
                    : StringSlice::MakePointer(
                          sv.data(), static_cast<uint32_t>(sv.size()));
          }
          cv.data = codes;
          cv.encoding = TileEncoding::kDict;
          cv.repr = ReprFacts{
              .alias_set = ReprFacts::kUnknownAliasSet,
              .alignment = 1,
              .tail_padding_bytes = 0,
              .slice_zero_padded = true,
          };
          cv.meta.dict = TileDictMeta{
              .values = dict_slices,
              .dict_size = static_cast<uint32_t>(dsz),
              .code_bytes = 1,
              .ordered = dict->codes_follow_string_order &&
                         cv.collation != Collation::kCaseInsensitive,
              .ascii_only = dict->ascii_only,
              .dict_id =
                  dict->dict_id != 0
                      ? dict->dict_id
                      : (tc < tlcs_dict_ids_.size() ? tlcs_dict_ids_[tc] : 0),
              .gen = std::max<uint64_t>(1, morsel_tlcs_->LayoutGeneration()),
          };
        } else {
          StringSlice* slices = nullptr;
          RETURN_IF_FAIL(BuildValidatedPinnedVarcharSlicesForSelection(
              chunk, &morsel_tlcs_->Dictionary(tc), r0, take, null_bm, sel,
              copy_strings, arena, &slices));
          cv.data = slices;
          cv.encoding = TileEncoding::kFlat;
          cv.repr = ReprFacts{
              .alias_set = ReprFacts::kUnknownAliasSet,
              .alignment = static_cast<uint32_t>(kTileAlignBytes),
              .tail_padding_bytes = static_cast<uint32_t>(kTileTailPadBytes),
              .slice_zero_padded = true,
          };
        }
      } else if (col_type == ValueType::kDouble) {
        if (chunk.int_cells.size() < r0 + take) {
          return Status::kCorrupt;
        }
        ASSIGN_OR_RETURN(double*, dst,
                         arena.AllocTypedPadded<double>(take, false));
        if (take > 0) {
          std::memcpy(dst, chunk.int_cells.data() + r0,
                      static_cast<size_t>(take) * sizeof(double));
        }
        cv.data = dst;
        cv.encoding = TileEncoding::kFlat;
        cv.repr = ReprFacts{
            .alias_set = ReprFacts::kUnknownAliasSet,
            .alignment = static_cast<uint32_t>(kTileAlignBytes),
            .tail_padding_bytes = static_cast<uint32_t>(kTileTailPadBytes),
            .slice_zero_padded = false,
        };
      } else if (col_type == ValueType::kNumeric) {
        if (chunk.decimal_kind != dec_spec.kind ||
            chunk.decimal_scale != dec_spec.scale) {
          return Status::kCorrupt;
        }
        if (dec_spec.kind == LSTableDecimalKind::kDec64) {
          if (chunk.int_cells.size() < r0 + take) {
            return Status::kCorrupt;
          }
          cv.data = chunk.int_cells.data() + r0;
          cv.encoding = TileEncoding::kFlat;
          cv.repr = ReprFacts{
              .alias_set = ReprFacts::kUnknownAliasSet,
              .alignment = static_cast<uint32_t>(alignof(int64_t)),
              .tail_padding_bytes = 0,
              .slice_zero_padded = false,
          };
        } else {
          static_assert(sizeof(LSTableDecimal128) == sizeof(Decimal128Bits));
          static_assert(alignof(LSTableDecimal128) == alignof(Decimal128Bits));
          static_assert(std::is_trivially_copyable_v<LSTableDecimal128>);
          static_assert(std::is_trivially_copyable_v<Decimal128Bits>);
          static_assert(std::is_standard_layout_v<LSTableDecimal128>);
          static_assert(std::is_standard_layout_v<Decimal128Bits>);
          static_assert(offsetof(LSTableDecimal128, lo) ==
                        offsetof(Decimal128Bits, lo));
          static_assert(offsetof(LSTableDecimal128, hi) ==
                        offsetof(Decimal128Bits, hi));
          if (chunk.decimal128_cells.size() < r0 + take) {
            return Status::kCorrupt;
          }
          ASSIGN_OR_RETURN(Decimal128Bits*, dst,
                           arena.AllocTypedPadded<Decimal128Bits>(take, false));
          if (take > 0) {
            std::memcpy(dst, chunk.decimal128_cells.data() + r0,
                        static_cast<size_t>(take) * sizeof(Decimal128Bits));
          }
          cv.data = dst;
          cv.encoding = TileEncoding::kFlat;
          cv.repr = ReprFacts{
              .alias_set = ReprFacts::kUnknownAliasSet,
              .alignment = static_cast<uint32_t>(kTileAlignBytes),
              .tail_padding_bytes = static_cast<uint32_t>(kTileTailPadBytes),
              .slice_zero_padded = false,
          };
        }
      } else if (col_type == ValueType::kTimestamp ||
                 col_type == ValueType::kDatetime) {
        if (chunk.timestamp_cells.size() < r0 + take) {
          return Status::kCorrupt;
        }
        cv.data = chunk.timestamp_cells.data() + r0;
        cv.encoding = TileEncoding::kFlat;
        cv.repr = ReprFacts{
            .alias_set = ReprFacts::kUnknownAliasSet,
            .alignment = static_cast<uint32_t>(alignof(TimestampValue)),
            .tail_padding_bytes = 0,
            .slice_zero_padded = false,
        };
      } else {
        if (chunk.int_cells.size() < r0 + take) {
          return Status::kCorrupt;
        }
        cv.data = chunk.int_cells.data() + r0;
        cv.encoding = TileEncoding::kFlat;
        cv.repr = ReprFacts{
            .alias_set = ReprFacts::kUnknownAliasSet,
            .alignment = static_cast<uint32_t>(alignof(int64_t)),
            .tail_padding_bytes = 0,
            .slice_zero_padded = false,
        };
      }
      if (take > 0) {
        const uint32_t non_null = take - null_count;
        if (non_null == 0) {
          RETURN_IF_FAIL(ensure_zm(oc));
          zm_ptr[oc].AddNulls(null_count);
        } else if (col_type == ValueType::kInt64 ||
                   col_type == ValueType::kTime) {
          RETURN_IF_FAIL(ensure_zm(oc));
          if (is_unsigned) {
            UpdateIntZoneMap(
                &zm_ptr[oc], col_type, /*is_unsigned=*/true,
                chunk.int_cells.data() + r0,
                chunk.has_null ? (chunk.nulls.data() + r0) : nullptr, take);
          } else if (chunk.has_min_max && chunk.min_int <= chunk.max_int) {
            if (null_count > 0) {
              zm_ptr[oc].AddNulls(null_count);
            }
            zm_ptr[oc].AddIntRange(chunk.min_int, chunk.max_int, non_null);
          } else {
            UpdateIntZoneMap(
                &zm_ptr[oc], col_type, /*is_unsigned=*/false,
                chunk.int_cells.data() + r0,
                chunk.has_null ? (chunk.nulls.data() + r0) : nullptr, take);
          }
        } else if (col_type == ValueType::kDate) {
          RETURN_IF_FAIL(ensure_zm(oc));
          if (chunk.has_min_max && chunk.min_int <= chunk.max_int) {
            if (null_count > 0) {
              zm_ptr[oc].AddNulls(null_count);
            }
            zm_ptr[oc].AddDateRange(chunk.min_int, chunk.max_int, non_null);
          } else {
            UpdateIntZoneMap(
                &zm_ptr[oc], col_type, /*is_unsigned=*/false,
                chunk.int_cells.data() + r0,
                chunk.has_null ? (chunk.nulls.data() + r0) : nullptr, take);
          }
        } else if (col_type == ValueType::kDouble) {
          if (chunk.has_double_min_max) {
            const bool has_bounds = !std::isnan(chunk.min_double) &&
                                    !std::isnan(chunk.max_double) &&
                                    chunk.min_double <= chunk.max_double;
            if (has_bounds || chunk.has_nan) {
              RETURN_IF_FAIL(ensure_zm(oc));
              if (null_count > 0) {
                zm_ptr[oc].AddNulls(null_count);
              }
              zm_ptr[oc].AddDoubleRange(chunk.min_double, chunk.max_double,
                                        has_bounds, chunk.has_nan, non_null);
            }
          } else {
            RETURN_IF_FAIL(ensure_zm(oc));
            UpdateDoubleZoneMap(
                &zm_ptr[oc], static_cast<const double*>(cv.data),
                chunk.has_null ? (chunk.nulls.data() + r0) : nullptr, take);
          }
        }
      }
      *cv_out = cv;
      return Status::kSuccess;
    };
    const bool defer_payload_views =
        can_late_mat && !is_high_selectivity() &&
        (need_filter || has_parachute_sel ||
         (use_parachute && parachute_has_row_codes_));
    bool has_deferred_payload = false;
    std::fill_n(col_deferred, col_count, uint8_t{0});
    for (size_t oc = 0; oc < col_count; ++oc) {
      const bool unpinned =
          w.tlcs_pins[oc] == nullptr && w.tlcs_forbp_pins[oc] == nullptr;
      if (can_late_mat && is_filter[oc] == 0U &&
          (unpinned || defer_payload_views || is_emit[oc] == 0U)) {
        const Column& sc = output_schema_.GetColumn(oc);
        const ValueType col_type = sc.Type();
        PhysType phys_type{};
        LSTableDecimalSpec dec_spec{};
        if (!resolve_col_phys(sc, &phys_type, &dec_spec)) {
          return Status::kCorrupt;
        }
        ASSIGN_OR_RETURN(
            TileColumnView, placeholder,
            TileColumnView::MakeConstNull(col_type, phys_type, take, arena));
        placeholder.collation = col_type == ValueType::kVarChar
                                    ? static_cast<Collation>(sc.GetCollation())
                                    : Collation::kNone;
        placeholder.precision = col_type == ValueType::kNumeric
                                    ? sc.NumericPrecision()
                                    : uint8_t{0};
        placeholder.is_bool = (col_type == ValueType::kInt64) &&
                              !phys_type.is_unsigned && sc.IsBool();
        out_cols.push_back(placeholder);
        if (is_emit[oc] != 0U) {
          col_deferred[oc] = 1U;
          has_deferred_payload = true;
        }
        continue;
      }
      TileColumnView cv;
      RETURN_IF_FAIL(build_col_view(oc, /*sparse_chunk=*/nullptr, {},
                                    /*copy_strings=*/false, &cv));
      out_cols.push_back(cv);
    }
    uint32_t* para_sel_buf = nullptr;
    if (has_parachute_sel) {
      ASSIGN_OR_RETURN(
          uint32_t*, sel_ptr,
          arena.AllocTypedPadded<uint32_t>(w.parachute_sel.size(), false));
      std::memcpy(sel_ptr, w.parachute_sel.data(),
                  w.parachute_sel.size() * sizeof(uint32_t));
      para_sel_buf = sel_ptr;
    }
    RETURN_IF_FAIL(RunAllocSafe(
        [&]() {
          out->Reset();
          out->SetColumns(take, std::move(out_cols));
          if (any_zm) {
            if (has_deferred_payload) {
              out->SetZoneMaps(zms);
            } else {
              out->SetZoneMaps(std::move(zms));
            }
          }
          if (para_sel_buf != nullptr) {
            out->SetSelection(para_sel_buf,
                              static_cast<uint32_t>(w.parachute_sel.size()));
          }
        },
        "tlcs output tile alloc failed"));
    std::span<const uint32_t> surviving_sel;
    if (need_filter) {
      RETURN_IF_FAIL(FilterTileRows(ctx, *out, &w));
      if (w.filter_sel.empty()) {
        record_selectivity(take, 0U);
        out->Reset();
        w.tlcs_row_cursor = r0 + take;
        finish_slice_if_done();
        continue;
      }
      const uint32_t sel_n = static_cast<uint32_t>(w.filter_sel.size());
      record_selectivity(take, sel_n);
      uint32_t* final_sel = nullptr;
      if (has_parachute_sel || sel_n < take) {
        ASSIGN_OR_RETURN(uint32_t*, sel_ptr,
                         arena.AllocTypedPadded<uint32_t>(sel_n, false));
        if (has_parachute_sel) {
          for (uint32_t i = 0; i < sel_n; ++i) {
            sel_ptr[i] = w.parachute_sel[w.filter_sel[i]];
          }
        } else {
          std::memcpy(sel_ptr, w.filter_sel.data(),
                      static_cast<size_t>(sel_n) * sizeof(uint32_t));
        }
        final_sel = sel_ptr;
        surviving_sel = {final_sel, sel_n};
      }
      RETURN_IF_FAIL(RunAllocSafe(
          [&]() {
            if (final_sel != nullptr) {
              out->SetSelection(final_sel, sel_n);
            } else {
              out->ClearSelection();
            }
          },
          "tlcs filter selection alloc failed"));
    } else if (use_parachute && parachute_has_row_codes_) {
      const uint32_t kept = has_parachute_sel
                                ? static_cast<uint32_t>(w.parachute_sel.size())
                                : take;
      record_selectivity(take, kept);
      if (has_parachute_sel) {
        surviving_sel = {para_sel_buf, kept};
      }
    }
    if (has_deferred_payload) {
      std::array<uint32_t, kDefaultVectorSize / 16U> sparse_rows_buf{};
      size_t sparse_rows_n = 0;
      bool sparse_eligible = !surviving_sel.empty() &&
                             surviving_sel.size() * 16U <= take &&
                             r0 + take == w.tlcs_row_count &&
                             surviving_sel.size() <= sparse_rows_buf.size();
      if (sparse_eligible) {
        for (size_t i = 0; i < surviving_sel.size(); ++i) {
          const uint32_t pr = surviving_sel[i];
          if (pr >= take || (i > 0 && pr <= surviving_sel[i - 1])) {
            sparse_eligible = false;
            break;
          }
          sparse_rows_buf[sparse_rows_n++] = r0 + pr;
        }
      }
      std::vector<size_t> sparse_ocs;
      std::vector<slot_t> sparse_tcs;
      if (sparse_eligible) {
        for (size_t oc = 0; oc < col_count; ++oc) {
          if (col_deferred[oc] == 0U || w.tlcs_pins[oc] != nullptr ||
              w.tlcs_forbp_pins[oc] != nullptr) {
            continue;
          }
          const ValueType ct = output_schema_.GetColumn(oc).Type();
          const slot_t tc = TableColumnSlot(oc);
          if ((ct == ValueType::kVarChar || ct == ValueType::kBytes) &&
              morsel_tlcs_->DictionaryKind(tc) !=
                  TlcsDictKind::kCompleteNarrow) {
            RETURN_IF_FAIL(RunAllocSafe(
                [&]() {
                  sparse_ocs.push_back(oc);
                  sparse_tcs.push_back(tc);
                },
                "tlcs sparse cols alloc failed"));
          }
        }
      }
      const auto is_sparse_oc = [&](size_t oc) noexcept -> bool {
        return std::ranges::find(sparse_ocs, oc) != sparse_ocs.end();
      };
      std::optional<uint32_t> expected_rows = w.tlcs_row_count;
      RETURN_IF_FAIL(pin_missing_cols(
          w.tlcs_block_idx,
          [&](size_t oc) noexcept {
            return col_deferred[oc] != 0U && !is_sparse_oc(oc);
          },
          w.tlcs_pins, w.tlcs_forbp_pins, &expected_rows));
      for (size_t oc = 0; oc < col_count; ++oc) {
        if (col_deferred[oc] == 0U || is_sparse_oc(oc)) {
          continue;
        }
        if (w.tlcs_forbp_pins[oc] != nullptr && !forbp_slices[oc].has_value()) {
          auto sl_opt = w.tlcs_forbp_pins[oc]->SliceAt(r0);
          if (sl_opt.has_value() && sl_opt->available_rows >= take) {
            forbp_slices[oc] = sl_opt;
          } else if (w.tlcs_pins[oc] == nullptr) {
            const slot_t tc = TableColumnSlot(oc);
            ASSIGN_OR_RETURN(TlcsFile::BufferPin, pin,
                             morsel_tlcs_->PinBlockColumn(w.tlcs_block_idx, tc,
                                                          table_->GetSchema(),
                                                          &w.tlcs_read_ctx));
            if (!pin.IsPinned() || pin.Chunk() == nullptr ||
                pin.Chunk()->row_count != w.tlcs_row_count) {
              return Status::kCorrupt;
            }
            RETURN_IF_FAIL(RunAllocSafe(
                [&]() {
                  w.tlcs_pins[oc] =
                      std::make_shared<TlcsFile::BufferPin>(std::move(pin));
                },
                "tlcs deferred fallback pin alloc failed"));
          }
        }
        TileColumnView cv;
        RETURN_IF_FAIL(build_col_view(oc, /*sparse_chunk=*/nullptr,
                                      surviving_sel, /*copy_strings=*/false,
                                      &cv));
        out->SetColumn(oc, cv);
      }
      if (!sparse_ocs.empty()) {
        TlcsFile::DecodedBlock sparse_blk;
        Status decode_st = Status::kSuccess;
        RETURN_IF_FAIL(RunAllocSafe(
            [&]() {
              decode_st = morsel_tlcs_->DecodeBlockColumnsWithOptions(
                  w.tlcs_block_idx, sparse_tcs, table_->GetSchema(),
                  &sparse_blk, /*materialize_dict_ints=*/true,
                  /*io_scratch=*/nullptr, {},
                  /*read_projected_streams_directly=*/false,
                  std::span<const uint32_t>(sparse_rows_buf.data(),
                                            sparse_rows_n),
                  /*allow_zero_copy_cache=*/true, &w.tlcs_read_ctx);
            },
            "tlcs sparse decode alloc failed"));
        RETURN_IF_FAIL(decode_st);
        if (sparse_blk.row_count != w.tlcs_row_count ||
            sparse_blk.columns.size() != sparse_ocs.size() ||
            sparse_blk.cached_columns.size() != sparse_ocs.size()) {
          return Status::kCorrupt;
        }
        for (size_t k = 0; k < sparse_ocs.size(); ++k) {
          TileColumnView cv;
          RETURN_IF_FAIL(build_col_view(sparse_ocs[k], &sparse_blk.Column(k),
                                        surviving_sel, /*copy_strings=*/true,
                                        &cv));
          out->SetColumn(sparse_ocs[k], cv);
        }
      }
      if (any_zm) {
        RETURN_IF_FAIL(RunAllocSafe([&]() { out->SetZoneMaps(std::move(zms)); },
                                    "tlcs output zone maps alloc failed"));
      }
    }
    RETURN_IF_FAIL(RunAllocSafe(
        [&]() {
          if (!emit_slots_.empty()) {
            out->ProjectSlotsInPlace(emit_slots_);
          }
          for (size_t oc = 0; oc < col_count; ++oc) {
            if (is_emit[oc] == 0U) {
              continue;
            }
            if (w.tlcs_pins[oc] != nullptr) {
              out->AddPin(BufferPin::Wrap(w.tlcs_pins[oc]));
            }
            if (oc < w.tlcs_forbp_pins.size() &&
                w.tlcs_forbp_pins[oc] != nullptr) {
              out->AddPin(BufferPin::Wrap(w.tlcs_forbp_pins[oc]));
            }
          }
        },
        "tlcs output pins alloc failed"));
    commit_out = true;
    rewind_arena.Release();
    w.tlcs_row_cursor = r0 + take;
    finish_slice_if_done();
    keep_pins = true;
    return true;
  }
}

Status ParallelTableScanSource::OpenNextMorselIter(Transaction& txn,
                                                   QueryMemoryGrant* grant,
                                                   WorkerState* w) {
  w->ResetPaxPackedCache();
  Table::ScanMorsel morsel;
  if (w->lstable_mvcc_fallback && lstable_store_ != nullptr) {
    const std::optional<size_t> bi_opt =
        NextLSTableBlockForWorker(w, lstable_store_->blocks.size());
    if (!bi_opt.has_value()) {
      w->eof = true;
      return Status::kSuccess;
    }
    morsel.push_back(lstable_store_->blocks[*bi_opt].page_id);
  } else {
    const size_t morsel_idx = w->next_morsel;
    const size_t count = MorselCount();
    if (morsel_idx >= count) {
      w->eof = true;
      return Status::kSuccess;
    }
    w->next_morsel = (count - morsel_idx <= active_workers_)
                         ? count
                         : (morsel_idx + active_workers_);
    RETURN_IF_FAIL(ResolveMorsel(morsel_idx, &morsel));
  }
  Iterator& it = w->iter.emplace(table_->BeginMorselScan(
      txn, morsel, projection_, nullptr, std::nullopt,
      peek_compares_.empty() ? nullptr : &peek_compares_, nullptr,
      ValueType::kNull, grant));
  AttachFiltersToIterator(&it);
  if (const Status st = it.GetStatus(); !st.ok()) {
    w->iter.reset();
    return st;
  }
  if (!it.IsValid()) {
    w->iter.reset();
  }
  return Status::kSuccess;
}

StatusOr<bool> ParallelTableScanSource::NextTileWorker(
    PipelineContext* ctx, size_t worker_id, TileArena& arena, TileView* out,
    size_t max_rows, PipelineWeights* weights) {
  out->Reset();
  if (max_rows == 0) {
    return false;
  }
  if (ctx == nullptr || ctx->txn == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "ParallelTableScanSource missing pipeline context");
  }
  if (worker_id >= workers_.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "ParallelTableScanSource worker_id out of range");
  }
  if (rejected_by_membership_) {
    return false;
  }
  WorkerState& w = workers_[worker_id];
  auto drain_pending_tile = [&](size_t limit) -> StatusOr<bool> {
    const uint32_t total = w.pending_tile.Size();
    if (w.pending_tile_cursor >= total) {
      w.pending_tile_cursor = 0;
      ResetWireTile(ctx, w.pending_tile_arena, w.pending_tile,
                    /*release=*/w.eof);
      return false;
    }
    const uint32_t take = static_cast<uint32_t>(std::min<size_t>(
        {total - w.pending_tile_cursor, limit, kDefaultVectorSize}));
    std::array<uint32_t, kDefaultVectorSize> idx;
    for (uint32_t i = 0; i < take; ++i) {
      idx[i] = w.pending_tile_cursor + i;
    }
    RETURN_IF_FAIL(TileView::GatherInto(
        w.pending_tile, std::span<const uint32_t>(idx.data(), take), arena, out,
        {}, /*copy_strings=*/true, /*preserve_dict=*/true));
    RETURN_IF_FAIL(PreserveMonotoneZoneMaps(w.pending_tile, {}, arena, out));
    w.pending_tile_cursor += take;
    if (w.pending_tile_cursor >= total) {
      w.pending_tile_cursor = 0;
      ResetWireTile(ctx, w.pending_tile_arena, w.pending_tile,
                    /*release=*/w.eof);
    }
    return take > 0;
  };
  auto flush_pending_tile = [&](size_t limit) -> StatusOr<bool> {
    if (w.pending_tile_builder.Active()) {
      if (w.pending_tile_builder.Empty()) {
        w.pending_tile_builder.Abort();
      } else {
        w.pending_tile.Reset();
        w.pending_tile_cursor = 0;
        const Status fst = w.pending_tile_builder.Finish(&w.pending_tile);
        if (!fst.ok()) {
          w.pending_tile_builder.Abort();
          ResetWireTile(ctx, w.pending_tile_arena, w.pending_tile,
                        /*release=*/w.eof);
          return fst;
        }
        RETURN_IF_FAIL(
            AttachNumericZoneMaps(w.pending_tile_arena, &w.pending_tile));
      }
    }
    return drain_pending_tile(limit);
  };
  if (!w.pending_rows.Empty()) {
    const Schema& pending_schema =
        used_search_index_ ? output_schema_ : EmitSchema();
    ASSIGN_OR_RETURN(size_t, committed,
                     w.pending_rows.Flush(arena, out, max_rows, &pending_schema,
                                          capture_positions_, &ctx->grant));
    if (committed > 0) {
      RETURN_IF_FAIL(AttachNumericZoneMaps(arena, out));
    }
    return committed > 0;
  }
  if ((w.pending_tile_builder.Active() && !w.pending_tile_builder.Empty()) ||
      w.pending_tile_cursor < w.pending_tile.Size()) {
    return flush_pending_tile(max_rows);
  }
  if (w.pending_typed_count > 0) {
    const size_t n = w.pending_typed_count;
    RETURN_IF_FAIL(PackTypedBatchToTile(&w.typed_batch, n, arena, out));
    if (w.pending_typed_project && !emit_slots_.empty()) {
      out->ProjectSlotsInPlace(emit_slots_);
    }
    w.pending_typed_count = 0;
    w.pending_typed_project = false;
    return !out->Empty();
  }
  if (w.eof) {
    return false;
  }
  if (used_search_index_) {
    const size_t total = search_positions_.size();
    const size_t take = std::min<size_t>(max_rows, 256);
    RETURN_IF_FAIL(w.pending_rows.Reserve(take, capture_positions_));
    while (w.pending_rows.Empty()) {
      const size_t begin =
          next_lstable_block_.fetch_add(take, std::memory_order_relaxed);
      if (begin >= total) {
        w.eof = true;
        w.pending_rows.Release();
        return false;
      }
      const size_t end = std::min(begin + take, total);
      for (size_t i = begin; i < end; ++i) {
        if (i == begin || ((i - begin) & 63U) == 0) {
          RETURN_IF_FAIL(ctx->CheckCancelled());
        }
        const RowPosition& pos = search_positions_[i];
        StatusOr<Row> read =
            table_->Read(ctx->txn->txn_, pos, /*resolve_head=*/false);
        if (!read.HasValue()) {
          if (read.GetStatus() == Status::kNotExists) {
            continue;
          }
          return read.GetStatus();
        }
        Row full = read.MoveValue();
        const RowPosition keep_pos = capture_positions_ ? pos : RowPosition{};
        if (projection_.has_value()) {
          std::vector<Value> projected;
          projected.reserve(projection_->size());
          for (const slot_t col : *projection_) {
            if (col >= full.Count()) {
              return StatusError(StatusCode::kCorrupt,
                                 "search index projection out of bounds");
            }
            projected.push_back(std::move(full.values_[col]));
          }
          RETURN_IF_FAIL(
              w.pending_rows.Push(Row(std::move(projected)), keep_pos));
        } else {
          RETURN_IF_FAIL(w.pending_rows.Push(std::move(full), keep_pos));
        }
      }
      if (end >= total) {
        w.eof = true;
        if (w.pending_rows.Empty()) {
          w.pending_rows.Release();
          return false;
        }
        ASSIGN_OR_RETURN(size_t, committed,
                         w.pending_rows.Flush(arena, out, take, &output_schema_,
                                              capture_positions_));
        return committed > 0;
      }
    }
    ASSIGN_OR_RETURN(size_t, committed,
                     w.pending_rows.Flush(arena, out, take, &output_schema_,
                                          capture_positions_));
    return committed > 0;
  }
  if (lstable_fast_path_ && lstable_store_ != nullptr &&
      !w.lstable_mvcc_fallback) {
    return NextTileLSTableFast(ctx, worker_id, arena, out, max_rows, weights);
  }
  if (tlcs_pin_fast_path_ && morsel_tlcs_ != nullptr) {
    return NextTileTlcsPinFast(ctx, worker_id, arena, out, max_rows);
  }
  Transaction& txn = ctx->txn->txn_;
  const bool has_double_rf = std::ranges::any_of(
      runtime_filters_,
      [](const auto& rf) { return rf.type == ValueType::kDouble; });
  const bool use_typed_fast_path =
      typed_decode_ok_ && varchar_runtime_filters_.empty() && !has_double_rf;

  ScanBatchedRejectCounts varchar_rejected;
  ScanBatchedRejectCounts composite_rejected;
  std::array<uint64_t, 8> double_rejected{};
  struct RejectFlushGuard {
    RejectFlushGuard(ScanBatchedRejectCounts& vc_in,
                     ScanBatchedRejectCounts& cc_in,
                     std::array<uint64_t, 8>& dc_in,
                     const std::vector<VarcharRuntimeFilterEntry>& vf_in,
                     const std::vector<CompositeRuntimeFilterEntry>& cf_in,
                     const std::vector<IntRuntimeFilterEntry>& rf_in)
        : vc(vc_in), cc(cc_in), dc(dc_in), vf(vf_in), cf(cf_in), rf(rf_in) {}
    RejectFlushGuard(const RejectFlushGuard&) = delete;
    RejectFlushGuard& operator=(const RejectFlushGuard&) = delete;
    RejectFlushGuard(RejectFlushGuard&&) = delete;
    RejectFlushGuard& operator=(RejectFlushGuard&&) = delete;
    ~RejectFlushGuard() {
      if (!vf.empty()) {
        vc.Flush(vf);
      }
      if (!cf.empty()) {
        cc.Flush(cf);
      }
      for (size_t i = 0; i < rf.size() && i < dc.size(); ++i) {
        if (dc[i] > 0 && rf[i].group != nullptr) {
          rf[i].group->RecordRejected(dc[i]);
        }
      }
    }
    ScanBatchedRejectCounts& vc;
    ScanBatchedRejectCounts& cc;
    std::array<uint64_t, 8>& dc;
    const std::vector<VarcharRuntimeFilterEntry>& vf;
    const std::vector<CompositeRuntimeFilterEntry>& cf;
    const std::vector<IntRuntimeFilterEntry>& rf;
  } reject_flush_guard(varchar_rejected, composite_rejected, double_rejected,
                       varchar_runtime_filters_, composite_runtime_filters_,
                       runtime_filters_);

  auto retire_invalid_iter = [&]() -> Status {
    const Status st = w.iter->GetStatus();
    w.iter.reset();
    w.ResetPaxPackedCache();
    return st;
  };
  const size_t batch_cap = std::min(max_rows, kDefaultVectorSize);
  auto pending_size = [&]() noexcept -> size_t {
    return w.pending_rows.Size() + (w.pending_tile_builder.Active()
                                        ? w.pending_tile_builder.Size()
                                        : 0U);
  };
  auto ensure_pending = [&]() -> Status {
    return w.pending_rows.Reserve(batch_cap, capture_positions_);
  };
  auto finish_out = [&]() -> StatusOr<bool> {
    if (!w.pending_rows.Empty()) {
      ASSIGN_OR_RETURN(
          size_t, committed,
          w.pending_rows.Flush(arena, out, batch_cap, &EmitSchema(),
                               capture_positions_, &ctx->grant));
      if (committed > 0) {
        RETURN_IF_FAIL(AttachNumericZoneMaps(arena, out));
      }
      return committed > 0;
    }
    w.pending_rows.Release();
    if (w.pending_tile_builder.Active() ||
        w.pending_tile_cursor < w.pending_tile.Size()) {
      return flush_pending_tile(batch_cap);
    }
    ResetWireTile(ctx, w.pending_tile_arena, w.pending_tile, /*release=*/true);
    return false;
  };
  while (true) {
    RETURN_IF_FAIL(ctx->CheckCancelled());
    if (!w.iter.has_value() || !w.iter->IsValid()) {
      if (w.iter.has_value()) {
        RETURN_IF_FAIL(retire_invalid_iter());
      }
      if (use_full_scan_tlcs_) {
        w.eof = true;
        w.ResetPaxPackedCache();
        w.typed_tile.Reset();
        w.typed_arena.ReleaseAll();
        return finish_out();
      }
      RETURN_IF_FAIL(OpenNextMorselIter(txn, &ctx->grant, &w));
      if (w.eof) {
        w.ResetPaxPackedCache();
        w.typed_tile.Reset();
        w.typed_arena.ReleaseAll();
        return finish_out();
      }
      if (!w.iter.has_value()) {
        continue;
      }
    }

    const bool cf_enforced_before = composite_runtime_filters_.empty() ||
                                    w.iter->EnforcesCompositeRuntimeFilters();
    if (use_typed_fast_path && row_filter_ == nullptr && emit_slots_.empty() &&
        w.pending_rows.Empty() && cf_enforced_before) {
      w.typed_batch.capture_positions = capture_positions_;
      w.typed_batch.prefer_columnar = true;
      const size_t count =
          w.iter->DecodeNextTypedBatch(&w.typed_batch, batch_cap);
      w.iter->DropPageLatch();
      RETURN_IF_FAIL(w.iter->GetStatus());
      const bool cf_enforced_after = composite_runtime_filters_.empty() ||
                                     w.iter->EnforcesCompositeRuntimeFilters();
      if (count > 0) {
        w.pending_typed_count = count;
        RETURN_IF_FAIL(PackTypedBatchToTile(&w.typed_batch, count, arena, out));
        w.pending_typed_count = 0;
        if (!cf_enforced_after) {
          RETURN_IF_FAIL(FilterTileRows(ctx, *out, &w));
          if (w.filter_sel.empty()) {
            out->Reset();
            if (!w.iter->IsValid()) {
              RETURN_IF_FAIL(retire_invalid_iter());
            }
            continue;
          }
          if (w.filter_sel.size() < out->Size()) {
            const uint32_t sel_n = static_cast<uint32_t>(w.filter_sel.size());
            ASSIGN_OR_RETURN(uint32_t*, sel_ptr,
                             arena.AllocTypedPadded<uint32_t>(sel_n, false));
            if (out->HasSelection()) {
              for (uint32_t i = 0; i < sel_n; ++i) {
                sel_ptr[i] = out->MapRow(w.filter_sel[i]);
              }
            } else {
              std::memcpy(sel_ptr, w.filter_sel.data(),
                          sel_n * sizeof(uint32_t));
            }
            RETURN_IF_FAIL(
                RunAllocSafe([&]() { out->SetSelection(sel_ptr, sel_n); },
                             "typed scan selection alloc failed"));
          }
        }
        return !out->Empty();
      }
      if (!w.iter->IsValid()) {
        RETURN_IF_FAIL(retire_invalid_iter());
        continue;
      }
    } else if (use_typed_fast_path &&
               (row_filter_ != nullptr || !cf_enforced_before) &&
               pending_size() < batch_cap) {
      if (!w.pending_rows.Empty()) {
        return finish_out();
      }
      if (row_filter_ != nullptr && row_filter_->compile_decided_reject) {
        w.eof = true;
        w.ResetPaxPackedCache();
        w.typed_tile.Reset();
        w.typed_arena.ReleaseAll();
        return finish_out();
      }
      w.typed_tile.Reset();
      w.typed_arena.Reset();
      const ScopeExit typed_guard([&]() noexcept {
        w.typed_tile.Reset();
        w.typed_arena.Reset();
      });
      std::array<const LSTableColumnBlock*, kMaxJitCols> scratch;
      TypedColumnSelection selection;
      selection.columns = row_filter_ != nullptr ? CompressedFilterColumns()
                                                 : std::span<const slot_t>{};
      if (!selection.columns.empty()) {
        // A packed binding proves coverage of the complete peek list.
        selection.covered_peeks = &peek_compares_;
        selection.scratch = scratch;
        selection.rows = &w.filter_sel;
        selection.select = [this, ctx, &w](
                               std::span<const LSTableColumnBlock* const> keys,
                               uint32_t r0, size_t& n,
                               std::vector<uint32_t>* rows) {
          if (w.pax_packed_cache.size() >= 16U) {
            w.ResetPaxPackedCache();
          }
          return TryFilterPackedColumns(ctx, keys, r0, n, rows,
                                        &w.pax_packed_cache);
        };
        w.typed_batch.selection = &selection;
      }
      w.typed_batch.capture_positions = capture_positions_;
      w.typed_batch.prefer_columnar = true;
      const size_t decode_limit =
          std::min(batch_cap - pending_size(), kDefaultVectorSize);
      const size_t count =
          w.iter->DecodeNextTypedBatch(&w.typed_batch, decode_limit);
      w.iter->DropPageLatch();
      w.typed_batch.selection = nullptr;
      if (!w.iter->IsValid()) {
        w.ResetPaxPackedCache();
      }
      RETURN_IF_FAIL(w.iter->GetStatus());
      if (count > 0 && selection.applied &&
          composite_runtime_filters_.empty() && pending_size() == 0) {
        w.pending_typed_count = count;
        w.pending_typed_project = !emit_slots_.empty();
        RETURN_IF_FAIL(PackTypedBatchToTile(&w.typed_batch, count, arena, out));
        w.pending_typed_count = 0;
        w.pending_typed_project = false;
        if (!emit_slots_.empty()) {
          out->ProjectSlotsInPlace(emit_slots_);
        }
        if (!w.iter->IsValid()) {
          if (const Status rst = retire_invalid_iter(); !rst.ok()) {
            out->Reset();
            return rst;
          }
        }
        return true;
      }
      if (count > 0) {
        RETURN_IF_FAIL(PackTypedBatchToTile(&w.typed_batch, count,
                                            w.typed_arena, &w.typed_tile));
      }
      if (!w.typed_tile.Empty()) {
        const uint32_t n = w.typed_tile.Size();
        const bool applied =
            selection.applied && composite_runtime_filters_.empty();
        if (!applied) {
          RETURN_IF_FAIL(FilterTileRows(ctx, w.typed_tile, &w));
        }
        bool full_swap = false;
        if ((applied || w.filter_sel.size() == n) && pending_size() == 0) {
          ASSIGN_OR_RETURN(BufferPin, pin, w.typed_arena.FreezeToPin());
          w.typed_tile.AddPin(std::move(pin));
          if (!emit_slots_.empty()) {
            w.typed_tile.ProjectSlotsInPlace(emit_slots_);
          }
          *out = std::move(w.typed_tile);
          w.typed_tile.Reset();
          full_swap = true;
        } else {
          if (applied) {
            w.filter_sel.resize(n);
            for (uint32_t i = 0; i < n; ++i) {
              w.filter_sel[i] = i;
            }
          }
          if (!w.filter_sel.empty()) {
            auto stash_selected = [&](bool projected) -> Status {
              if (!w.pending_tile_builder.Active()) {
                w.pending_tile_arena.Reset();
                w.pending_tile_builder.Reset(
                    w.pending_tile_arena, EmitSchema(),
                    static_cast<uint32_t>(
                        std::max<size_t>(batch_cap, w.filter_sel.size())),
                    capture_positions_);
              }
              const std::optional<std::span<const size_t>> slots =
                  (projected || emit_slots_.empty())
                      ? std::nullopt
                      : std::optional<std::span<const size_t>>(emit_slots_);
              return w.pending_tile_builder.AppendGather(
                  w.typed_tile, w.filter_sel, slots, /*copy_strings=*/true);
            };
            if (pending_size() == 0 && (w.filter_sel.size() >= batch_cap ||
                                        w.filter_sel.size() >= 512)) {
              if (!emit_slots_.empty()) {
                w.typed_tile.ProjectSlotsInPlace(emit_slots_);
              }
              const Status gst = TileView::GatherInto(
                  w.typed_tile, w.filter_sel, arena, out, {},
                  /*copy_strings=*/true, /*preserve_dict=*/true);
              if (gst.ok()) {
                RETURN_IF_FAIL(
                    PreserveMonotoneZoneMaps(w.typed_tile, {}, arena, out));
                full_swap = true;
              } else {
                if (stash_selected(/*projected=*/true).ok() &&
                    w.pending_tile_builder.Active() &&
                    !w.pending_tile_builder.Empty()) {
                  w.pending_tile.Reset();
                  w.pending_tile_cursor = 0;
                  if (!w.pending_tile_builder.Finish(&w.pending_tile).ok()) {
                    w.pending_tile_builder.Abort();
                    ResetWireTile(ctx, w.pending_tile_arena, w.pending_tile,
                                  /*release=*/true);
                  }
                }
                return gst;
              }
            } else {
              RETURN_IF_FAIL(stash_selected(/*projected=*/false));
            }
          }
        }
        if (!w.iter->IsValid()) {
          if (const Status rst = retire_invalid_iter(); !rst.ok()) {
            out->Reset();
            return rst;
          }
        }
        if (full_swap) {
          return true;
        }
        if (pending_size() >= batch_cap || pending_size() >= 512) {
          return finish_out();
        }
        continue;
      }
      if (!w.iter->IsValid()) {
        RETURN_IF_FAIL(retire_invalid_iter());
        continue;
      }
    }

    if (w.pending_tile_builder.Active() && !w.pending_tile_builder.Empty()) {
      return flush_pending_tile(batch_cap);
    }
    RETURN_IF_FAIL(ensure_pending());
    const Schema& table_schema = table_->GetSchema();
    const bool has_non_varchar_vf = std::ranges::any_of(
        varchar_runtime_filters_, [&](const VarcharRuntimeFilterEntry& vf) {
          return vf.table_col < table_schema.ColumnCount() &&
                 table_schema.GetColumn(vf.table_col).Type() !=
                     ValueType::kVarChar;
        });
    const bool iter_enforces_varchar = w.iter->EnforcesVarcharRuntimeFilters();
    const bool check_vf = !varchar_runtime_filters_.empty() &&
                          (has_non_varchar_vf || !iter_enforces_varchar);
    const bool check_cf = !composite_runtime_filters_.empty() &&
                          !w.iter->EnforcesCompositeRuntimeFilters();
    const auto rf_order =
        has_double_rf ? RefreshWorkerRfOrder<AdaptiveClusterState::kMaxRf>(
                            runtime_filters_, &w.pred_order.rf_order,
                            &w.pred_order.rf_order_count,
                            &w.pred_order.rf_order_batches, ctx)
                      : std::span<const uint8_t>{};
    const auto vf_order =
        check_vf ? RefreshWorkerRfOrder<AdaptiveClusterState::kMaxVarcharRf>(
                       varchar_runtime_filters_, &w.pred_order.vf_order,
                       &w.pred_order.vf_order_count,
                       &w.pred_order.vf_order_batches, ctx)
                 : std::span<const uint8_t>{};
    const auto cf_order =
        check_cf ? RefreshWorkerRfOrder<AdaptiveClusterState::kMaxCompositeRf>(
                       composite_runtime_filters_, &w.pred_order.cf_order,
                       &w.pred_order.cf_order_count,
                       &w.pred_order.cf_order_batches, ctx)
                 : std::span<const uint8_t>{};
    while (w.iter->IsValid() && w.pending_rows.Size() < batch_cap) {
      const RowPosition position = w.iter->Position();
      Row row = *(*w.iter);
      if (const Status st = w.iter->GetStatus(); !st.ok()) {
        w.iter->DropPageLatch();
        out->Reset();
        return st;
      }
      ++(*w.iter);
      bool rejected = false;
      if (has_double_rf) {
        for (size_t rfi = 0; rfi < runtime_filters_.size(); ++rfi) {
          const size_t ri = rf_order.empty() ? rfi : rf_order[rfi];
          const IntRuntimeFilterEntry& rf = runtime_filters_[ri];
          if (rf.type != ValueType::kDouble || rf.group == nullptr) {
            continue;
          }
          if (rf.group->RejectsAll()) {
            ++double_rejected[ri];
            rejected = true;
            break;
          }
          if (rf.output_col >= row.Count() || row[rf.output_col].IsNull()) {
            ++double_rejected[ri];
            rejected = true;
            break;
          }
          if (!rf.group->IsDynamicallyBypassed() &&
              row[rf.output_col].type == ValueType::kDouble) {
            const std::optional<int64_t> key =
                CanonicalDoubleFilterKey(row[rf.output_col].value.double_value);
            if (key.has_value() && rf.group->Reject(*key)) {
              ++double_rejected[ri];
              rejected = true;
              break;
            }
          }
        }
      }
      if (!rejected && check_vf) {
        for (size_t vfi = 0; vfi < varchar_runtime_filters_.size(); ++vfi) {
          const size_t vi = vf_order.empty() ? vfi : vf_order[vfi];
          const VarcharRuntimeFilterEntry& vf = varchar_runtime_filters_[vi];
          const ValueType vtype =
              vf.table_col < table_schema.ColumnCount()
                  ? table_schema.GetColumn(vf.table_col).Type()
                  : ValueType::kVarChar;
          if (vtype == ValueType::kVarChar && iter_enforces_varchar) {
            continue;
          }
          if (vf.output_col >= row.Count() ||
              RejectByteOrTemporalRuntimeFilter(*vf.group, vtype,
                                                row[vf.output_col])) {
            varchar_rejected.Add(vi);
            rejected = true;
            break;
          }
        }
      }
      if (!rejected && check_cf) {
        for (size_t cfi = 0; cfi < composite_runtime_filters_.size(); ++cfi) {
          const size_t ci = cf_order.empty() ? cfi : cf_order[cfi];
          const CompositeRuntimeFilterEntry& cf =
              composite_runtime_filters_[ci];
          if (cf.group->RejectsAll()) {
            composite_rejected.Add(ci);
            rejected = true;
            break;
          }
          w.tuple_buf.clear();
          bool any_null = false;
          bool type_ok = true;
          const bool bypassed = cf.group->IsDynamicallyBypassed();
          for (size_t i = 0; i < cf.output_cols.size(); ++i) {
            const slot_t oc = cf.output_cols[i];
            if (oc >= row.Count() || row[oc].IsNull()) {
              any_null = true;
              break;
            }
            if (bypassed) {
              continue;
            }
            const Value& v = row[oc];
            if (v.type == ValueType::kInt64 || v.type == ValueType::kDate ||
                v.type == ValueType::kTime) {
              AppendTupleKeyInt64(&w.tuple_buf, v.value.int_value);
            } else if (v.type == ValueType::kVarChar) {
              AppendTupleKeyString(&w.tuple_buf, v.value.varchar_value,
                                   cf.case_insensitive[i]);
            } else {
              type_ok = false;
              break;
            }
          }
          if (any_null ||
              (!bypassed && type_ok && cf.group->RejectString(w.tuple_buf))) {
            composite_rejected.Add(ci);
            rejected = true;
            break;
          }
        }
      }
      if (rejected) {
        continue;
      }
      if (row_filter_ != nullptr) {
        if (!w.filter_cursor) w.filter_cursor.emplace(*row_filter_programs_);
        const int verdict = relational_detail::MatchScanFilterWorker(
            row, output_schema_, *row_filter_, *w.filter_cursor);
        if (verdict == 0) {
          continue;
        }
        if (verdict == 2) {
          w.iter->DropPageLatch();
          RETURN_IF_FAIL(w.filter_cursor->error);
          ASSIGN_OR_RETURN(bool, matched,
                           relational_detail::EvaluateConjunctsTolerant(
                               row_filter_conjuncts_,
                               [&](const Expression& e) -> StatusOr<Value> {
                                 return e->TryEvaluate(row, output_schema_);
                               }));
          if (!matched) {
            continue;
          }
        }
      }
      const RowPosition keep_pos =
          capture_positions_ ? position : RowPosition{};
      if (!emit_slots_.empty()) {
        std::vector<Value> emitted;
        emitted.reserve(emit_slots_.size());
        for (const size_t rs : emit_slots_) {
          emitted.push_back(std::move(row[rs]));
        }
        if (const Status st =
                w.pending_rows.Push(Row(std::move(emitted)), keep_pos);
            !st.ok()) {
          w.iter->DropPageLatch();
          return st;
        }
      } else {
        if (const Status st = w.pending_rows.Push(std::move(row), keep_pos);
            !st.ok()) {
          w.iter->DropPageLatch();
          return st;
        }
      }
    }
    w.iter->DropPageLatch();
    if (const Status st = w.iter->GetStatus(); !st.ok()) {
      w.iter.reset();
      w.ResetPaxPackedCache();
      out->Reset();
      return st;
    }
    if (w.pending_rows.Size() >= batch_cap) {
      return finish_out();
    }
    if (!w.iter->IsValid()) {
      w.iter.reset();
      w.ResetPaxPackedCache();
    }
  }
}

void ParallelTableScanSource::DumpExplain(std::ostream& out, int indent) const {
  const std::string pad(static_cast<size_t>(std::max(0, indent)), ' ');
  if (table_ == nullptr) {
    out << pad << label_ << "\n";
    return;
  }
  if (explain_as_parallel_ || active_workers_ > 1 || row_filter_ != nullptr) {
    out << pad << "ParallelScan: " << table_->GetSchema().Name() << " ("
        << active_workers_ << " workers, " << MorselCount() << " morsels)";
    if (morsel_tlcs_) out << " ranges=tlcs";
    if (morsel_store_) out << " ranges=lstable";
  } else {
    out << pad << "FullScan: " << table_->GetSchema().Name();
  }
  if (tlcs_pin_fast_path_) {
    out << " tlcs_pin=true";
  }
  if (projection_.has_value()) {
    out << " columns=" << projection_->size() << "/"
        << table_->GetSchema().ColumnCount();
  }
  if (!emit_slots_.empty()) {
    out << " emit_columns=" << emit_slots_.size();
  }
  if (row_filter_ != nullptr) {
    out << " worker-filter";
  }
  if (used_search_index_) {
    out << " search_index_scans=1";
  }
  if (parachute_active_) {
    out << " Parachute(blocks_skipped="
        << parachute_blocks_skipped_.load(std::memory_order_relaxed)
        << ", rows_skipped="
        << parachute_rows_skipped_.load(std::memory_order_relaxed) << ")";
  }
  if (!runtime_filters_.empty()) {
    out << " (runtime filter: " << runtime_filters_[0].group->Describe()
        << " on column " << runtime_filters_[0].table_col << ")";
  }
  const size_t base_peeks =
      std::min(base_peek_compare_count_, peek_compares_.size());
  if (base_peeks > 0) {
    const Schema& sc = table_->GetSchema();
    out << " peek: [";
    for (size_t i = 0; i < base_peeks; ++i) {
      const auto& p = peek_compares_[i];
      out << (i > 0 ? ", " : "")
          << (p.column < sc.ColumnCount() ? sc.GetColumn(p.column).Name().name
                                          : "#" + std::to_string(p.column))
          << " " << ::tinylamb::ToString(p.op) << " " << p.constant;
    }
    out << "]";
  }
  out << "\n";
}

void ParallelTableScanSource::Explain(std::ostream& out, int indent) const {
  DumpExplain(out, indent);
}

bool ExprContainsQuery(const Expression& expr) {  // NOLINT(misc-no-recursion)
  if (!expr) {
    return false;
  }
  if (expr->Type() == TypeTag::kQueryExp) {
    return true;
  }
  return std::ranges::any_of(ExpressionChildren(expr), ExprContainsQuery);
}

FilterOp::FilterOp(Expression predicate, Schema input_schema,
                   std::optional<LambFilterStage> stage,
                   std::optional<Estimate> estimate)
    : predicate_(std::move(predicate)), input_schema_(std::move(input_schema)) {
  auto compiled = std::make_shared<SharedCompiledFilter>();
  compiled->has_query = ExprContainsQuery(predicate_);
  if (predicate_ && predicate_->Type() == TypeTag::kConstantValue) {
    const Value& v = predicate_->AsConstantValue().GetValue();
    if (!v.IsNull() && v.Truthy()) {
      compiled->always_true = true;
    } else {
      compiled->always_false = true;
    }
  } else if (predicate_ && StageEvalEnabled()) {
    // Projection pruning can change slot ordinals. Require an exact match
    // against the actual physical input before attaching generated code.
    LambLiteralFrame literals;
    if (stage && stage->predicate &&
        LambFilterStage::Match(predicate_, input_schema_, &literals) == stage) {
      compiled->stage.emplace(*stage->predicate, std::move(literals),
                              std::nullopt);
      compiled->stage_program = stage->stage_program;
      compiled->guard_cap = ComputeStageGuardCapability(
          compiled->stage->stage.program, /*is_selection=*/true);
      compiled->stage_jit_enabled =
          !platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT");
      compiled->threshold = JitDefaultThresholdRows();
    } else if (predicate_->Type() == TypeTag::kBinaryExp) {
      const auto& bin = predicate_->AsBinaryExpression();
      if ((bin.Op() == BinaryOperation::kAnd ||
           bin.Op() == BinaryOperation::kOr) &&
          bin.Left() && bin.Right()) {
        LambLiteralFrame lhs_lits;
        if (auto lhs = LambProjectionStage::Match(0, bin.Left(), input_schema_,
                                                  &lhs_lits);
            lhs.has_value()) {
          compiled->s9_lhs_stage.emplace(*lhs, std::move(lhs_lits),
                                         std::nullopt);
          compiled->s9_op = bin.Op();
          compiled->s9_enabled = true;
          compiled->threshold = JitDefaultThresholdRows();
        }
      }
    }
  }
  // Pass-through operators may carry compressed multiplicities.
  if (!compiled->always_true) compiled->estimate = estimate;
  compiled_ = std::move(compiled);
  if (!compiled_->stage && !compiled_->always_true && !compiled_->always_false)
    selection_ =
        std::make_unique<Selection>(predicate_, input_schema_, nullptr);
}

FilterOp::FilterOp(Expression predicate, Schema input_schema,
                   std::shared_ptr<const SharedCompiledFilter> compiled)
    : worker_(true),
      predicate_(std::move(predicate)),
      input_schema_(std::move(input_schema)),
      compiled_(std::move(compiled)) {}

FilterOp::~FilterOp() = default;

void FilterOp::ReleaseScratch() noexcept {
  if (fallback_scratch_) fallback_scratch_->Reset();
}

std::unique_ptr<PipelineOperator> FilterOp::CloneForWorker() const {
  auto worker = std::unique_ptr<FilterOp>(
      new FilterOp(predicate_, input_schema_, compiled_));
  if (selection_)
    worker->selection_ = std::make_unique<Selection>(*selection_, nullptr);
  worker->SetRuntimeFactCounter(RuntimeFactCounterPtr());
  return worker;
}

bool BindStageInputs(const TileView& input,
                     const LambProjectionStage::Item& stage,
                     std::vector<LambScalar::Input>& views,
                     std::vector<LambScalar::DecimalInput>* decimals) {
  if (stage.inputs.size() != stage.program.num_inputs ||
      stage.guard.format != VectorFormat::kFlat) {
    return false;
  }
  const uint32_t rows = input.PhysicalSize();
  if (input.HasSelection()) {
    const uint32_t* sel = input.SelectionData();
    const uint32_t n = input.Size();
    for (uint32_t i = 0; i < n; ++i) {
      // Rejects both out-of-range indices and kNullRowIndex (UINT32_MAX).
      if (sel[i] >= rows) return false;
    }
  }
  const size_t n_slots = stage.program.num_inputs;
  const size_t views_base = views.size();
  const size_t decimals_base = decimals ? decimals->size() : 0;
  bool committed = false;
  const ScopeExit rollback([&]() noexcept {
    if (!committed) {
      views.resize(views_base);
      if (decimals) decimals->resize(decimals_base);
    }
  });
  views.resize(views_base + n_slots);
  if (decimals) decimals->resize(decimals_base + n_slots);
  std::array<uint8_t, 64> small_seen{};
  std::vector<uint8_t> big_seen;
  if (n_slots > small_seen.size()) big_seen.assign(n_slots, 0);
  uint8_t* seen =
      n_slots <= small_seen.size() ? small_seen.data() : big_seen.data();
  for (const auto& inst : stage.program.code) {
    if (inst.kind != LambScalar::Kind::kInput) continue;
    if (inst.lhs >= n_slots || stage.inputs[inst.lhs] >= input.ColumnCount())
      return false;
    if (seen[inst.lhs]) continue;
    seen[inst.lhs] = 1;
    const TileColumnView& col = input.Col(stage.inputs[inst.lhs]);
    if (col.logical_type != inst.type ||
        col.phys_type.is_unsigned != stage.guard.is_unsigned ||
        col.is_heterogeneous || col.is_json || col.phys_rows != rows) {
      return false;
    }
    if ((col.null_bm == nullptr) != (col.null_count == 0)) {
      return false;
    }
    const bool all_null_numeric =
        inst.type == ValueType::kNumeric &&
        col.encoding == TileEncoding::kConst && col.const_is_null &&
        (col.phys_type.kind == PhysTypeKind::kBoxedValue ||
         col.phys_type.kind == PhysTypeKind::kNull) &&
        (rows == 0 || (col.null_bm != nullptr && col.null_count == rows));
    if (col.encoding != TileEncoding::kFlat && !all_null_numeric) {
      return false;
    }
    LambScalar::Input bound_view{};
    LambScalar::DecimalInput decimal_spec{};
    if (LambScalar::SliceInput(inst.type)) {
      if (col.phys_type.kind != PhysTypeKind::kSlice16 ||
          !col.repr.slice_zero_padded || col.has_mixed_collation ||
          col.collation != Collation::kNone ||
          (rows > 0 && col.data == nullptr)) {
        return false;
      }
      bound_view = {col.data, col.null_bm};
    } else if (inst.type == ValueType::kNumeric) {
      if (all_null_numeric) {
        bound_view = {nullptr, col.null_bm};
      } else if (col.phys_type.kind == PhysTypeKind::kDec64) {
        if (decimals == nullptr ||
            col.phys_type.scale > Numeric128::kMaxNumericScale ||
            (rows > 0 && col.data == nullptr)) {
          return false;
        }
        bound_view = {col.data, col.null_bm};
        decimal_spec = {DecimalLayout::kDec64, col.phys_type.scale};
      } else if (col.phys_type.kind == PhysTypeKind::kDec128) {
        if (decimals == nullptr ||
            col.phys_type.scale > Numeric128::kMaxNumericScale ||
            (rows > 0 && col.data == nullptr)) {
          return false;
        }
        bound_view = {col.data, col.null_bm};
        decimal_spec = {DecimalLayout::kDec128, col.phys_type.scale};
      } else if (col.phys_type.kind == PhysTypeKind::kBoxedValue) {
        if (rows > 0 && col.data == nullptr &&
            (col.null_bm == nullptr || col.null_count != rows)) {
          return false;
        }
        bound_view = {col.data, col.null_bm};
      } else if (col.phys_type.kind == PhysTypeKind::kNull &&
                 (rows == 0 ||
                  (col.null_bm != nullptr && col.null_count == rows))) {
        bound_view = {nullptr, col.null_bm};
      } else {
        return false;
      }
    } else if (inst.type == ValueType::kDouble) {
      if (col.phys_type.kind != PhysTypeKind::kF64 ||
          (rows > 0 && col.data == nullptr)) {
        return false;
      }
      bound_view = {col.data, col.null_bm};
    } else {
      if ((inst.type != ValueType::kInt64 && inst.type != ValueType::kDate &&
           inst.type != ValueType::kTime) ||
          col.phys_type.kind != PhysTypeKind::kI64 ||
          (rows > 0 && col.data == nullptr)) {
        return false;
      }
      const auto* ints = static_cast<const int64_t*>(col.data);
      if (inst.predicate_result && rows > 0) {
        const ZoneMap* zone = input.ZoneMapAt(stage.inputs[inst.lhs]);
        const bool zone_proven =
            zone != nullptr && zone->Initialized() &&
            (zone->ValueCount() == 0 ||
             (!col.phys_type.is_unsigned && zone->Minimum() &&
              zone->Maximum() && zone->Minimum()->type == ValueType::kInt64 &&
              zone->Maximum()->type == ValueType::kInt64 &&
              !zone->Minimum()->IsUnsigned() &&
              !zone->Maximum()->IsUnsigned() &&
              zone->Minimum()->value.int_value >= 0 &&
              zone->Maximum()->value.int_value <= 1));
        if (!zone_proven) {
          uint64_t bits = 0;
          if (col.null_bm == nullptr) {
            for (uint32_t row = 0; row < rows; ++row)
              bits |= static_cast<uint64_t>(ints[row]);
          } else {
            for (uint32_t base = 0; base < rows; base += 64) {
              const uint64_t nulls = col.null_bm[base >> 6];
              if (nulls == ~uint64_t{0}) continue;
              const uint32_t len = std::min<uint32_t>(64, rows - base);
              if (nulls == 0) {
                for (uint32_t j = 0; j < len; ++j)
                  bits |= static_cast<uint64_t>(ints[base + j]);
              } else {
                for (uint32_t j = 0; j < len; ++j)
                  if (((nulls >> j) & 1U) == 0)
                    bits |= static_cast<uint64_t>(ints[base + j]);
              }
              if (bits > 1) return false;
            }
          }
          if (bits > 1) return false;
        }
      }
      bound_view = {ints, col.null_bm};
    }
    views[views_base + inst.lhs] = bound_view;
    if (decimals) (*decimals)[decimals_base + inst.lhs] = decimal_spec;
  }
  committed = true;
  return true;
}

namespace {

[[nodiscard]] bool SupportsDirectStageWrite(ValueType type) noexcept {
  return type == ValueType::kInt64 || type == ValueType::kDate ||
         type == ValueType::kTime || type == ValueType::kDouble;
}

// Masks trailing bits above `count` in the last word of `dst` and reports
// whether any bit in `[0, count)` is set.
[[nodiscard]] bool FinalizeNullBitmap(uint64_t* dst, size_t count) noexcept {
  if (count == 0 || dst == nullptr) return false;
  const size_t words = (count + 63U) / 64U;
  if (const size_t tail = count & 63U; tail != 0)
    dst[words - 1] &= (uint64_t{1} << tail) - 1U;
  uint64_t any = 0;
  for (size_t w = 0; w < words; ++w) any |= dst[w];
  return any != 0;
}

[[nodiscard]] inline bool NullBitAt(const uint64_t* nulls,
                                    size_t row) noexcept {
  return (nulls[row >> 6] & (uint64_t{1} << (row & 63U))) != 0;
}

[[nodiscard]] std::optional<Estimate<double>> FilterSelectivityEstimate(
    const std::optional<FilterOp::Estimate>& est) noexcept {
  if (!est || !est->input || !est->output || *est->input == 0) {
    return std::nullopt;
  }
  const double ratio =
      static_cast<double>(*est->output) / static_cast<double>(*est->input);
  return Estimate<double>(std::clamp(ratio, 0.0, 1.0));
}

}  // namespace

// The ABI stores one word per lane. Write directly into the destination
// ColumnVector without boxing STRING/BYTES or double-copying DOUBLE.
ColumnVector StageResult(ValueType type, const int64_t* bits,
                         const uint64_t* nulls, size_t count) {
  const size_t words = (count + 63U) / 64U;
  if (LambScalar::SliceInput(type)) {
    // The stage arena is invocation-local. Copy out-of-line slices directly
    // into the column's owned StringArena (inline <=12B stays zero-alloc).
    ColumnVector result;
    auto dw = result.BeginDirectWrite(type, count);
    const ScopeExit abort_dw([&]() noexcept { result.AbortDirectWrite(); });
    auto* dst = static_cast<StringSlice*>(dw.data);
    bool has_nulls = false;
    if (count > 0) {
      std::memcpy(dw.null_bitmap, nulls, words * sizeof(uint64_t));
      has_nulls = FinalizeNullBitmap(dw.null_bitmap, count);
    }
    for (size_t i = 0; i < count; ++i) {
      if (NullBitAt(dw.null_bitmap, i)) continue;
      dst[i] =
          dw.StoreSlice(std::bit_cast<const StringSlice*>(bits[i])->View());
    }
    result.CommitDirectWrite(count, has_nulls);
    return result;
  }
  if (type == ValueType::kNumeric) {
    // Numeric results borrow arena storage until the batch is published.
    // Read only live pointers and preserve the exact coefficient and scale.
    ColumnVector result(type, count);
    for (size_t i = 0; i < count; ++i)
      result.Append(
          NullBitAt(nulls, i)
              ? Value()
              : Value::Numeric(*std::bit_cast<const Numeric128*>(bits[i])));
    return result;
  }
  if (SupportsDirectStageWrite(type)) {
    static_assert(sizeof(double) == sizeof(int64_t));
    ColumnVector result;
    auto dw = result.BeginDirectWrite(type, count);
    const ScopeExit abort_dw([&]() noexcept { result.AbortDirectWrite(); });
    bool has_nulls = false;
    if (count > 0) {
      std::memcpy(dw.data, bits, count * sizeof(int64_t));
      std::memcpy(dw.null_bitmap, nulls, words * sizeof(uint64_t));
      has_nulls = FinalizeNullBitmap(dw.null_bitmap, count);
    }
    result.CommitDirectWrite(count, has_nulls);
    return result;
  }
  ColumnVector result(type, count);
  for (size_t i = 0; i < count; ++i)
    result.Append(NullBitAt(nulls, i) ? Value() : Value(bits[i]));
  return result;
}

namespace {

StatusOr<TileColumnView> StageResultTile(ValueType type, const int64_t* bits,
                                         const uint64_t* nulls, uint32_t count,
                                         TileArena& arena) {
  const size_t words = TileNullWords(count);
  const bool may_null = count > 0;
  if (LambScalar::SliceInput(type)) {
    ASSIGN_OR_RETURN(TileColumnWriter, writer,
                     TileColumnWriter::BeginFlat(
                         arena, type, PhysType{.kind = PhysTypeKind::kSlice16},
                         count, may_null));
    const ScopeExit abort_w([&]() noexcept { writer.Abort(); });
    StringSlice* dst = writer.DataAs<StringSlice>();
    uint64_t* bm = writer.NullBitmap();
    if (may_null) {
      std::memcpy(bm, nulls, words * sizeof(uint64_t));
    }
    for (uint32_t i = 0; i < count; ++i) {
      if (NullBitAt(bm, i)) continue;
      ASSIGN_OR_RETURN(
          StringSlice, slice,
          arena.StoreSlice(std::bit_cast<const StringSlice*>(bits[i])->View()));
      dst[i] = slice;
    }
    return writer.Commit(count);
  }
  if (type == ValueType::kNumeric) {
    ASSIGN_OR_RETURN(
        TileColumnWriter, writer,
        TileColumnWriter::BeginFlat(arena, type,
                                    PhysType{.kind = PhysTypeKind::kBoxedValue},
                                    count, may_null));
    Value* dst = writer.DataAs<Value>();
    uint64_t* bm = writer.NullBitmap();
    if (may_null) {
      std::memcpy(bm, nulls, words * sizeof(uint64_t));
    }
    for (uint32_t i = 0; i < count; ++i) {
      if (NullBitAt(bm, i)) continue;
      dst[i] = Value::Numeric(*std::bit_cast<const Numeric128*>(bits[i]));
    }
    return writer.Commit(count);
  }
  if (SupportsDirectStageWrite(type)) {
    static_assert(sizeof(double) == sizeof(int64_t));
    ASSIGN_OR_RETURN(
        TileColumnWriter, writer,
        TileColumnWriter::BeginFlat(arena, type, PhysType::FromLogical(type),
                                    count, may_null));
    if (may_null) {
      std::memcpy(writer.Data(), bits, count * sizeof(int64_t));
      std::memcpy(writer.NullBitmap(), nulls, words * sizeof(uint64_t));
    }
    return writer.Commit(count);
  }
  ASSIGN_OR_RETURN(TileColumnWriter, writer,
                   TileColumnWriter::BeginFlat(
                       arena, type, PhysType{.kind = PhysTypeKind::kBoxedValue},
                       count, may_null));
  Value* dst = writer.DataAs<Value>();
  uint64_t* bm = writer.NullBitmap();
  if (may_null) {
    std::memcpy(bm, nulls, words * sizeof(uint64_t));
  }
  for (uint32_t i = 0; i < count; ++i) {
    if (!NullBitAt(bm, i)) dst[i] = Value(bits[i]);
  }
  return writer.Commit(count);
}

// C12 (`EncodingPreservingTransfer`): gathers a passthrough column under
// `phys_sel`, preserving `kConst`, `kDict` (when `dict_size <= max(count,
// 256)`), `kRle` (when avg run length >= 4), and contiguous `kForBp` slices.
// Caller retains `input.Pins()` (and `input`'s arena when borrowing strings).
StatusOr<TileColumnView> GatherPassthroughColumnImpl(const TileColumnView& src,
                                                     const uint32_t* phys_sel,
                                                     uint32_t count,
                                                     TileArena& arena,
                                                     PipelineContext* ctx) {
  if (count == 0U) {
    return TileView::FlattenColumn(src, phys_sel, 0U, arena,
                                   /*copy_strings=*/false, src.repr.alias_set);
  }
  if (src.encoding == TileEncoding::kConst) {
    bool any_null = src.const_is_null;
    bool all_null = src.const_is_null;
    if (!src.const_is_null && phys_sel != nullptr) {
      all_null = true;
      for (uint32_t i = 0; i < count; ++i) {
        if (phys_sel[i] == kNullRowIndex) {
          any_null = true;
        } else {
          all_null = false;
        }
      }
    }
    if (all_null) {
      ASSIGN_OR_RETURN(
          TileColumnView, out,
          TileColumnView::MakeConstNull(src.logical_type, src.phys_type, count,
                                        arena, src.repr.alias_set));
      out.collation = src.collation;
      out.precision = src.precision;
      out.is_bool = src.is_bool;
      out.is_json = src.is_json;
      out.is_heterogeneous = src.is_heterogeneous;
      out.has_mixed_collation = src.has_mixed_collation;
      return out;
    }
    if (!any_null && src.data != nullptr) {
      TileColumnView out = src;
      out.phys_rows = count;
      out.null_count = 0U;
      out.null_bm = nullptr;
      if (src.phys_type.kind == PhysTypeKind::kI64 ||
          src.phys_type.kind == PhysTypeKind::kF64) {
        ASSIGN_OR_RETURN(void*, copy, arena.AllocPadded(sizeof(uint64_t)));
        std::memcpy(copy, src.data, sizeof(uint64_t));
        out.data = copy;
        out.repr.alignment = static_cast<uint32_t>(kTileAlignBytes);
        out.repr.tail_padding_bytes = static_cast<uint32_t>(kTileTailPadBytes);
      }
      return out;
    }
  }
  if (src.encoding == TileEncoding::kDict && src.meta.dict.dict_size > 0U &&
      src.meta.dict.values != nullptr && src.data != nullptr &&
      (src.meta.dict.code_bytes == 1U || src.meta.dict.code_bytes == 2U ||
       src.meta.dict.code_bytes == 4U)) {
    if (src.meta.dict.dict_size > std::max<uint32_t>(count, 256U)) {
      return TileView::FlattenColumn(src, phys_sel, count, arena,
                                     /*copy_strings=*/false,
                                     src.repr.alias_set);
    }
    if (src.phys_type.kind == PhysTypeKind::kSlice16) {
      return TileView::GatherColumnPreservingDict(src, phys_sel, count, arena,
                                                  /*copy_strings=*/false);
    }
    if (src.phys_type.IsTrivial() &&
        src.phys_type.kind != PhysTypeKind::kNull &&
        src.phys_type.kind != PhysTypeKind::kRowRef) {
      const uint8_t cb = src.meta.dict.code_bytes;
      const TileArena::Watermark mark = arena.Mark();
      ScopeExit rewind([&]() noexcept { arena.Rewind(mark); });
      ASSIGN_OR_RETURN(void*, raw_codes,
                       arena.AllocPadded(static_cast<size_t>(count) * cb));
      uint64_t* null_bm = nullptr;
      uint32_t null_count = 0U;
      const bool src_nulls = src.HasNulls();
      const auto* in_codes = static_cast<const uint8_t*>(src.data);
      auto* out_codes = static_cast<uint8_t*>(raw_codes);
      for (uint32_t i = 0; i < count; ++i) {
        const uint32_t pr = phys_sel != nullptr ? phys_sel[i] : i;
        if (pr == kNullRowIndex || (src_nulls && src.IsNullPhysical(pr))) {
          if (null_bm == nullptr) {
            ASSIGN_OR_RETURN(uint64_t*, bm,
                             arena.AllocNullBitmap(count, /*zero_init=*/true));
            null_bm = bm;
          }
          tile_detail::SetNullBit(null_bm, i);
          std::memset(out_codes + (static_cast<size_t>(i) * cb), 0, cb);
          ++null_count;
        } else {
          std::memcpy(out_codes + (static_cast<size_t>(i) * cb),
                      in_codes + (static_cast<size_t>(pr) * cb), cb);
        }
      }
      TileColumnView out = src;
      out.data = raw_codes;
      out.null_bm = null_count > 0U ? null_bm : nullptr;
      out.phys_rows = count;
      out.null_count = null_count;
      out.repr.alignment = static_cast<uint32_t>(kTileAlignBytes);
      out.repr.tail_padding_bytes = static_cast<uint32_t>(kTileTailPadBytes);
      rewind.Release();
      return out;
    }
  }
  if (src.encoding == TileEncoding::kRle && count >= 4U &&
      count <= kDefaultVectorSize && src.meta.rle.run_count > 0U &&
      src.meta.rle.run_ends != nullptr &&
      (src.phys_type.kind == PhysTypeKind::kI64 ||
       src.phys_type.kind == PhysTypeKind::kF64) &&
      (src.null_count == src.phys_rows || src.data != nullptr)) {
    const uint32_t max_runs = count / 4U;
    std::array<uint64_t, kDefaultVectorSize / 4U> rvals{};
    std::array<uint32_t, kDefaultVectorSize / 4U> rends{};
    std::array<uint64_t, ((kDefaultVectorSize / 4U) + 63U) / 64U> rnull_words{};
    const auto* src_vals = static_cast<const uint64_t*>(src.data);
    const uint64_t* src_rnull = src.meta.rle.run_null_bm;
    uint32_t out_runs = 0U;
    uint32_t null_count = 0U;
    uint32_t cur_ri = 0U;
    uint32_t prev_pr = 0U;
    bool have_prev_pr = false;
    bool prev_null = false;
    bool keep_rle = true;
    for (uint32_t i = 0; i < count; ++i) {
      const uint32_t pr = phys_sel != nullptr ? phys_sel[i] : i;
      bool is_null = false;
      uint64_t vbits = 0ULL;
      if (pr == kNullRowIndex) {
        is_null = true;
      } else {
        if (have_prev_pr && pr >= prev_pr) {
          while (cur_ri < src.meta.rle.run_count &&
                 src.meta.rle.run_ends[cur_ri] <= pr) {
            ++cur_ri;
          }
          if (cur_ri >= src.meta.rle.run_count) {
            keep_rle = false;
            break;
          }
        } else {
          cur_ri = src.RleRunIndex(pr);
        }
        prev_pr = pr;
        have_prev_pr = true;
        is_null = src_rnull != nullptr &&
                  ((src_rnull[cur_ri >> 6U] >> (cur_ri & 63U)) & 1ULL) != 0ULL;
        if (!is_null) {
          vbits = src_vals[cur_ri];
        }
      }
      if (is_null) {
        ++null_count;
      }
      if (out_runs > 0U && prev_null == is_null &&
          (is_null || rvals[out_runs - 1U] == vbits)) {
        rends[out_runs - 1U] = i + 1U;
      } else if (out_runs < max_runs) {
        rvals[out_runs] = vbits;
        rends[out_runs] = i + 1U;
        if (is_null) {
          rnull_words[out_runs >> 6U] |= uint64_t{1} << (out_runs & 63U);
        }
        prev_null = is_null;
        ++out_runs;
      } else {
        keep_rle = false;
        break;
      }
    }
    if (keep_rle && out_runs > 0U) {
      const TileArena::Watermark mark = arena.Mark();
      ScopeExit rewind([&]() noexcept { arena.Rewind(mark); });
      ASSIGN_OR_RETURN(uint64_t*, dst_vals,
                       arena.AllocTypedPadded<uint64_t>(out_runs, false));
      ASSIGN_OR_RETURN(uint32_t*, dst_ends,
                       arena.AllocTypedPadded<uint32_t>(out_runs, false));
      std::memcpy(dst_vals, rvals.data(), size_t{out_runs} * sizeof(uint64_t));
      std::memcpy(dst_ends, rends.data(), size_t{out_runs} * sizeof(uint32_t));
      uint64_t* dst_null_bm = nullptr;
      uint64_t* dst_rnull_bm = nullptr;
      if (null_count > 0U) {
        ASSIGN_OR_RETURN(uint64_t*, nbm,
                         arena.AllocNullBitmap(count, /*zero_init=*/true));
        ASSIGN_OR_RETURN(uint64_t*, rnbm,
                         arena.AllocNullBitmap(out_runs, /*zero_init=*/true));
        uint32_t rstart = 0U;
        for (uint32_t ri = 0; ri < out_runs; ++ri) {
          const uint32_t rend = rends[ri];
          if (((rnull_words[ri >> 6U] >> (ri & 63U)) & 1ULL) != 0ULL) {
            tile_detail::SetNullBit(rnbm, ri);
            tile_detail::SetNullBitRange(nbm, rstart, rend);
          }
          rstart = rend;
        }
        dst_null_bm = nbm;
        dst_rnull_bm = rnbm;
      }
      TileColumnView out = src;
      out.data = dst_vals;
      out.null_bm = dst_null_bm;
      out.phys_rows = count;
      out.null_count = null_count;
      out.repr.alignment = static_cast<uint32_t>(kTileAlignBytes);
      out.repr.tail_padding_bytes = static_cast<uint32_t>(kTileTailPadBytes);
      out.meta.rle = TileRleMeta{
          .run_ends = dst_ends,
          .run_null_bm = dst_rnull_bm,
          .run_count = out_runs,
          .run_id = NextTileDictId(),
      };
      rewind.Release();
      return out;
    }
  }
  if (src.encoding == TileEncoding::kForBp && src.meta.for_bp.stride != 0ULL) {
    bool contiguous = (phys_sel == nullptr);
    uint32_t start = 0U;
    if (phys_sel != nullptr && phys_sel[0] != kNullRowIndex) {
      start = phys_sel[0];
      contiguous = (start <= src.phys_rows && count <= src.phys_rows - start);
      for (uint32_t i = 1; contiguous && i < count; ++i) {
        if (phys_sel[i] != start + i) {
          contiguous = false;
        }
      }
    }
    if (contiguous &&
        (!src.meta.for_bp.fastlanes ||
         static_cast<uint64_t>(src.meta.for_bp.first_row) + start + count <=
             fastlanes::kTileSize)) {
      uint64_t* sliced_bm = nullptr;
      uint32_t nc = 0U;
      if (src.HasNulls()) {
        for (uint32_t i = 0; i < count; ++i) {
          if (src.IsNullPhysical(start + i)) {
            if (sliced_bm == nullptr) {
              ASSIGN_OR_RETURN(
                  uint64_t*, bm,
                  arena.AllocNullBitmap(count, /*zero_init=*/true));
              sliced_bm = bm;
            }
            tile_detail::SetNullBit(sliced_bm, i);
            ++nc;
          }
        }
      }
      TileColumnView out = src;
      out.phys_rows = count;
      out.null_bm = sliced_bm;
      out.null_count = nc;
      out.meta.for_bp.first_row += start;
      return out;
    }
  }
  if (phys_sel != nullptr && !src.is_heterogeneous && !src.is_json &&
      !src.has_mixed_collation && !src.is_bool &&
      src.collation == Collation::kNone &&
      (src.phys_type.kind == PhysTypeKind::kI64 ||
       src.phys_type.kind == PhysTypeKind::kF64) &&
      JitInt64Kernels::Available()) {
    if (src.encoding == TileEncoding::kFlat && src.data != nullptr) {
      if (const auto codec = AcquireEncodedRowRefGatherCodec(ctx)) {
        ASSIGN_OR_RETURN(
            TileColumnWriter, writer,
            TileColumnWriter::BeginFlat(
                arena, src.logical_type, src.phys_type, count,
                /*may_have_nulls=*/true,
                TileColumnWriter::Options{.zero_null_bitmap = true}));
        codec->GatherRowRefFixed8(
            4, phys_sel, nullptr, nullptr,
            static_cast<const uint64_t*>(src.data), src.null_bm, src.phys_rows,
            count, writer.DataAs<uint64_t>(), writer.NullBitmap());
        uint32_t null_cnt = 0;
        const uint64_t* bm = writer.NullBitmap();
        const size_t words = (static_cast<size_t>(count) + 63U) / 64U;
        for (size_t wi = 0; wi < words; ++wi) {
          null_cnt += static_cast<uint32_t>(std::popcount(bm[wi]));
        }
        TileColumnView out = writer.Commit(count, null_cnt);
        out.precision = src.precision;
        return out;
      }
    } else if (src.encoding == TileEncoding::kForBp &&
               src.meta.for_bp.fastlanes && src.meta.for_bp.bit_width >= 1U &&
               src.meta.for_bp.bit_width <= 64U && src.phys_rows <= 1024U &&
               src.data != nullptr &&
               src.phys_type.kind == PhysTypeKind::kI64) {
      const auto unpack_codec = AcquireEncodedForBpUnpackCodec(ctx);
      const auto gather_codec = AcquireEncodedRowRefGatherCodec(ctx);
      if (unpack_codec && gather_codec) {
        std::array<int64_t, 1024> unpacked{};
        unpack_codec->UnpackFastLanesForI64(
            static_cast<const uint8_t*>(src.data), src.meta.for_bp.bit_width,
            src.meta.for_bp.first_row,
            static_cast<uint64_t>(src.meta.for_bp.base), src.meta.for_bp.stride,
            src.phys_rows, unpacked.data());
        ASSIGN_OR_RETURN(
            TileColumnWriter, writer,
            TileColumnWriter::BeginFlat(
                arena, src.logical_type, src.phys_type, count,
                /*may_have_nulls=*/true,
                TileColumnWriter::Options{.zero_null_bitmap = true}));
        gather_codec->GatherRowRefFixed8(
            4, phys_sel, nullptr, nullptr,
            reinterpret_cast<const uint64_t*>(unpacked.data()), src.null_bm,
            src.phys_rows, count, writer.DataAs<uint64_t>(),
            writer.NullBitmap());
        uint32_t null_cnt = 0;
        const uint64_t* bm = writer.NullBitmap();
        const size_t words = (static_cast<size_t>(count) + 63U) / 64U;
        for (size_t wi = 0; wi < words; ++wi) {
          null_cnt += static_cast<uint32_t>(std::popcount(bm[wi]));
        }
        TileColumnView out = writer.Commit(count, null_cnt);
        out.precision = src.precision;
        return out;
      }
    }
  }
  return TileView::GatherColumnPreservingDict(src, phys_sel, count, arena,
                                              /*copy_strings=*/false);
}

StatusOr<TileColumnView> GatherPassthroughColumn(
    const TileColumnView& src, const uint32_t* phys_sel, uint32_t count,
    TileArena& arena, PipelineContext* ctx = nullptr,
    uint64_t* preserved_out = nullptr) {
  auto res = GatherPassthroughColumnImpl(src, phys_sel, count, arena, ctx);
  if (count > 0U && res.HasValue() && src.encoding != TileEncoding::kFlat &&
      res.Value().encoding != TileEncoding::kFlat) {
    if (preserved_out != nullptr) {
      ++(*preserved_out);
    } else if (ctx != nullptr) {
      ctx->c12_encoded_transfer_cols.fetch_add(1, std::memory_order_relaxed);
    }
  }
  return res;
}

// C12: dense gather over `rows` (logical by default, or physical when
// `rows_are_physical` is true; empty `slots` = all columns) preserving
// `kConst`/`kDict`/`kRle`/contiguous `kForBp` via `input.Pins()`.
Status GatherPreservingEncodingInto(const TileView& input,
                                    std::span<const uint32_t> rows,
                                    TileArena& arena, TileView* output,
                                    std::span<const size_t> slots = {},
                                    PipelineContext* ctx = nullptr,
                                    bool rows_are_physical = false) {
  output->Reset();
  const auto count = static_cast<uint32_t>(rows.size());
  if (count == 0U) {
    return Status::kSuccess;
  }
  const size_t out_n = slots.empty() ? input.ColumnCount() : slots.size();
  const TileArena::Watermark mark = arena.Mark();
  ScopeExit rewind([&]() noexcept {
    output->Reset();
    arena.Rewind(mark);
  });
  std::array<uint32_t, kDefaultVectorSize> stack_phys{};
  std::vector<uint32_t> heap_phys;
  const uint32_t* phys_sel = nullptr;
  if (rows_are_physical) {
    phys_sel = rows.data();
  } else {
    uint32_t* dst_phys = nullptr;
    if (count <= kDefaultVectorSize) {
      dst_phys = stack_phys.data();
    } else {
      RETURN_IF_FAIL(RunAllocSafe([&] { heap_phys.resize(count); },
                                  "gather phys sel alloc failed"));
      dst_phys = heap_phys.data();
    }
    for (uint32_t i = 0; i < count; ++i) {
      const uint32_t lr = rows[i];
      dst_phys[i] = lr == kNullRowIndex ? kNullRowIndex : input.MapRow(lr);
    }
    phys_sel = dst_phys;
  }
  std::vector<TileColumnView> out_cols;
  RETURN_IF_FAIL(RunAllocSafe([&] { out_cols.reserve(out_n); },
                              "gather cols alloc failed"));
  uint64_t c12_preserved = 0;
  for (size_t i = 0; i < out_n; ++i) {
    const size_t sc = slots.empty() ? i : slots[i];
    ASSIGN_OR_RETURN(TileColumnView, col,
                     GatherPassthroughColumn(input.Col(sc), phys_sel, count,
                                             arena, ctx, &c12_preserved));
    out_cols.push_back(col);
  }
  if (ctx != nullptr && c12_preserved > 0U) {
    ctx->c12_encoded_transfer_cols.fetch_add(c12_preserved,
                                             std::memory_order_relaxed);
  }
  RowPosition* out_pos = nullptr;
  if (input.HasPositions()) {
    ASSIGN_OR_RETURN(RowPosition*, p,
                     arena.AllocTypedPadded<RowPosition>(count, false));
    const RowPosition* src_pos = input.Positions();
    for (uint32_t i = 0; i < count; ++i) {
      const uint32_t pr = phys_sel[i];
      p[i] = pr == kNullRowIndex ? RowPosition{} : src_pos[pr];
    }
    out_pos = p;
  }
  RETURN_IF_FAIL(RunAllocSafe(
      [&] {
        output->SetColumns(count, std::move(out_cols));
        if (out_pos != nullptr) {
          output->SetPositions(out_pos);
        }
        for (const BufferPin& pin : input.Pins()) {
          output->AddPin(pin);
        }
      },
      "gather output tile alloc failed"));
  rewind.Release();
  return Status::kSuccess;
}

struct ScalarCell {
  size_t physical{};
  const Value* value{};
  const TileColumnView* tile_col{};

  bool HasColumn() const noexcept { return tile_col != nullptr; }
  // No column and no row value denotes a non-NULL bound text literal.
  bool Missing() const {
    if (value) return value->IsNull();
    return tile_col &&
           (physical == kNullRowIndex ||
            tile_col->IsNullPhysical(static_cast<uint32_t>(physical)));
  }
  bool PlainText(ValueType type) const {
    if (value)
      return value->type == type && !value->Collation() && !value->IsJson() &&
             !value->IsVector() && !value->IsInterval();
    return !tile_col || (tile_col->logical_type == type &&
                         tile_col->phys_type.kind == PhysTypeKind::kSlice16 &&
                         !tile_col->is_heterogeneous && !tile_col->is_json &&
                         !tile_col->has_mixed_collation &&
                         tile_col->collation == Collation::kNone);
  }
  std::string_view StringView() const {
    return tile_detail::ReadSlicePhysical(*tile_col,
                                          static_cast<uint32_t>(physical))
        .View();
  }
  Value Read() const {
    if (value) return *value;
    return physical == kNullRowIndex
               ? Value()
               : tile_col->ValueAtPhysical(static_cast<uint32_t>(physical));
  }
};

struct StageLaneWorkspace {
  std::span<uint8_t> mask_active;
  std::span<uint8_t> has_err;
  std::span<Status> errs;
};

struct OwnedStageLaneWorkspace {
  std::vector<uint8_t> mask_active;
  std::vector<uint8_t> has_err;
  std::vector<Status> errs;
  void Ensure(size_t n) {
    if (mask_active.size() < n) mask_active.resize(n);
    if (has_err.size() < n) has_err.resize(n);
    if (errs.size() < n) errs.resize(n);
  }
  StageLaneWorkspace View() noexcept { return {mask_active, has_err, errs}; }
};

// Ordinary execution, pair evaluation and checked-kernel replay share the
// same topological explicit-mask SSA semantics, nullable control flow, and
// left-to-right SQL error propagation. Fatal errors (MustAbort) return
// immediately and are never captured by IFERROR/ISERROR/NULLIFERROR.
Status EvaluateStageLane(
    const LambProjectionStage::Bound& bound, std::span<Value> values,
    std::span<const LambScalar::InstMeta> meta, StageLaneWorkspace ws,
    auto&& load, LambStageArena* arena = nullptr,
    std::span<const uint8_t> live_slice = {}, uint32_t target_root = UINT32_MAX,
    std::span<const Value> passing = {}, std::span<const uint32_t> sources = {},
    std::span<const uint8_t> ready = {}) {
  const auto& stage = bound.stage;
  const auto& program = stage.program;
  const auto& code = program.code;
  const auto& literals = bound.literals;
  using enum LambScalar::Kind;
  const bool has_sc = !meta.empty();
  // Pair evaluation has no batch arena. Keep any selected temporaries
  // charged until the lane has finished consuming them.
  std::optional<LambStageArena> local;
  auto storage = [&]() -> LambStageArena& {
    if (!arena) arena = &local.emplace();
    return *arena;
  };
  auto is_null_val = [&](uint32_t u) -> bool {
    const auto& src = code[u];
    if (LambScalar::SliceInput(src.type)) {
      if (src.kind == kInput) return load(stage.inputs[src.lhs]).Missing();
      if (LambScalar::IsLiteralLeaf(src.kind)) return false;
    }
    return values[u].IsNull();
  };
  auto finish_branch = [&](size_t parent, size_t child) {
    // Explicit-mask SSA allows DAG sharing across branches; never move out of
    // values[child].
    if (LambScalar::SliceInput(code[parent].type)) {
      values[parent] = code[child].kind == kInput
                           ? load(stage.inputs[code[child].lhs]).Read()
                           : values[child];
      return;
    }
    values[parent] = code[parent].kind != kNullIfError &&
                             code[parent].type == ValueType::kDouble
                         ? PromoteBranchToDouble(values[child])
                         : values[child];
  };
  // Returns a non-ok Status iff evaluation must exit immediately (fatal error,
  // pure eager DAG, or an uncaught output root in a full-lane multi-root pass
  // so a later root cannot shadow it with an arena OOM).
  auto record_err = [&](size_t id, Status st) -> Status {
    if (BatchExpression::MustAbort(st) || !has_sc) return st;
    ws.has_err[id] = 1;
    ws.errs[id] = std::move(st);
    if (live_slice.empty() && !program.outputs.empty() &&
        std::ranges::find(program.outputs, static_cast<uint32_t>(id)) !=
            program.outputs.end()) {
      return ws.errs[id];
    }
    return Status::kSuccess;
  };
  auto err_at = [&](uint32_t u) -> bool {
    return has_sc && ws.has_err[u] != 0;
  };
  for (size_t id = 0; id < code.size(); ++id) {
    if (!live_slice.empty() && !live_slice[id]) continue;
    if (id < ready.size() && ready[id]) continue;
    const auto& inst = code[id];
    if (has_sc) {
      ws.has_err[id] = 0;
      const uint32_t m = program.MaskOf(id);
      if (m != LambScalar::kRootMask && !ws.mask_active[m - 1]) {
        if (inst.kind == kMask) ws.mask_active[id] = 0;
        continue;
      }
    }
    const Value* reused =
        !sources.empty() && sources[id] ? &passing[sources[id] - 1] : nullptr;
    switch (inst.kind) {
      case kDerivedFrame:
        break;
      case kMask: {
        using MO = LambScalar::MaskOp;
        const uint32_t src = inst.lhs;
        const bool failed = err_at(src);
        bool active = false;
        switch (inst.GetMaskOp()) {
          case MO::kIsTrue:
            active = !failed && !is_null_val(src) && values[src].Truthy();
            break;
          case MO::kIsNotTrue:
            active = !failed && (is_null_val(src) || !values[src].Truthy());
            break;
          case MO::kIsNull:
            active = !failed && is_null_val(src);
            break;
          case MO::kAndRight:
            active = !failed && (is_null_val(src) || values[src].Truthy());
            break;
          case MO::kOrRight:
            active = !failed && (is_null_val(src) || !values[src].Truthy());
            break;
          case MO::kOnOk:
            active = !failed;
            break;
          case MO::kOnError:
            active = failed;
            break;
        }
        ws.mask_active[id] = active ? 1U : 0U;
        break;
      }
      case kNull:
        values[id] = Value();
        break;
      case kIsError:
        values[id] = Value(err_at(inst.lhs) ? 1 : 0);
        break;
      case kNullIfError:
        if (err_at(inst.lhs))
          values[id] = Value();
        else
          finish_branch(id, inst.lhs);
        break;
      case kIfError:
        if (!err_at(inst.lhs)) {
          finish_branch(id, inst.lhs);
        } else if (err_at(inst.rhs)) {
          RETURN_IF_FAIL(record_err(id, ws.errs[inst.rhs]));
        } else {
          finish_branch(id, inst.rhs);
        }
        break;
      case kSelect: {
        if (err_at(inst.lhs)) {
          RETURN_IF_FAIL(record_err(id, ws.errs[inst.lhs]));
          break;
        }
        const bool take =
            !values[inst.lhs].IsNull() && values[inst.lhs].Truthy();
        const uint32_t arm =
            take ? program.SelectThen(id) : program.SelectElse(id);
        if (err_at(arm))
          RETURN_IF_FAIL(record_err(id, ws.errs[arm]));
        else
          finish_branch(id, arm);
        break;
      }
      case kCoalesce: {
        if (err_at(inst.lhs)) {
          RETURN_IF_FAIL(record_err(id, ws.errs[inst.lhs]));
          break;
        }
        const uint32_t arm = is_null_val(inst.lhs) ? inst.rhs : inst.lhs;
        if (err_at(arm))
          RETURN_IF_FAIL(record_err(id, ws.errs[arm]));
        else
          finish_branch(id, arm);
        break;
      }
      case kInput:
        // Slice consumers borrow directly. A standalone root must publish
        // the selected value before the input batch is released.
        if (LambScalar::SliceInput(inst.type)) {
          if (id + 1 == code.size())
            values[id] = load(stage.inputs[inst.lhs]).Read();
          break;
        }
        values[id] = reused ? *reused : load(stage.inputs[inst.lhs]).Read();
        break;
      case kFrameSlot:
      case kImm: {
        const bool is_imm = inst.kind == kImm;
        if (inst.type == ValueType::kNumeric) {
          values[id] =
              LambNumericLiteral(is_imm ? program.imm_words.data() + inst.lhs
                                        : literals.data() + literals[inst.lhs]);
          break;
        }
        if (!LambScalar::SliceInput(inst.type)) {
          values[id] = inst.LiteralValue(is_imm ? program.imm_words[inst.lhs]
                                                : literals[inst.lhs]);
          break;
        }
        const bool need_desc = meta.empty() ? program.MaterializeLiteral(id)
                                            : meta[id].NeedsSliceDesc();
        if (!need_desc) break;
        const auto text =
            is_imm
                ? program.ImmText(inst)
                : LambScalar::LiteralText(literals.data() + literals[inst.lhs]);
        const auto* slice = storage().Borrow(text);
        if (!slice) return storage().GetStatus();
        values[id] = inst.type == ValueType::kBytes
                         ? Value::Bytes(slice->View())
                         : Value(std::string(slice->View()));
        break;
      }
      case kEmptyIn:
        if (err_at(inst.lhs))
          RETURN_IF_FAIL(record_err(id, ws.errs[inst.lhs]));
        else
          values[id] = Value(false);
        break;
      case kCheckBool:
      case kPromoteNumeric:
      case kCast:
      case kSafeCast:
      case kInSet:
      case kCallBuiltin:
      case kUnary:
      case kNullIf:
      case kBinary: {
        if (reused) {
          values[id] = *reused;
          break;
        }
        if (inst.kind == kBinary && LambScalar::IsLogical(inst.op)) {
          if (err_at(inst.lhs)) {
            RETURN_IF_FAIL(record_err(id, ws.errs[inst.lhs]));
            break;
          }
          const auto need = NeedsBooleanRight(inst.op, values[inst.lhs]);
          if (!need.HasValue()) {
            RETURN_IF_FAIL(record_err(id, need.GetStatus()));
            break;
          }
          if (!need.Value()) {
            values[id] = Value(inst.op == BinaryOperation::kOr);
            break;
          }
          if (err_at(inst.rhs)) {
            RETURN_IF_FAIL(record_err(id, ws.errs[inst.rhs]));
            break;
          }
          auto res =
              TryEvaluateBinary(inst.op, values[inst.lhs], values[inst.rhs]);
          if (!res.HasValue())
            RETURN_IF_FAIL(record_err(id, res.GetStatus()));
          else
            values[id] = res.MoveValue();
          break;
        }
        const bool has_arg1 = inst.kind == kBinary || inst.kind == kNullIf ||
                              (inst.kind == kCallBuiltin && inst.arity >= 2);
        const uint32_t arg1 = inst.kind == kCallBuiltin && inst.arity >= 2
                                  ? program.CallArg(id, 1)
                                  : inst.rhs;
        const uint32_t arg2 = inst.kind == kCallBuiltin && inst.arity == 3
                                  ? program.CallArg(id, 2)
                                  : UINT32_MAX;
        if (has_sc) {
          if (inst.kind == kCallBuiltin) {
            bool child_err = false;
            for (uint8_t k = 0; k < inst.arity; ++k) {
              const uint32_t ak = program.CallArg(id, k);
              if (ws.has_err[ak]) {
                RETURN_IF_FAIL(record_err(id, ws.errs[ak]));
                child_err = true;
                break;
              }
            }
            if (child_err) break;
          } else {
            if (ws.has_err[inst.lhs]) {
              RETURN_IF_FAIL(record_err(id, ws.errs[inst.lhs]));
              break;
            }
            if (has_arg1 && ws.has_err[arg1]) {
              RETURN_IF_FAIL(record_err(id, ws.errs[arg1]));
              break;
            }
          }
        }
        auto result = [&]() -> StatusOr<Value> {
          const auto& arg = values[inst.lhs];
          const auto source = code[inst.lhs].type;
          if (inst.kind == kCheckBool) {
            const auto check = NeedsBooleanRight(inst.op, arg);
            if (!check.HasValue()) return check.GetStatus();
            return arg;
          }
          if (inst.kind == kInSet) {
            const auto* in =
                std::bit_cast<const InExpression*>(literals[inst.rhs]);
            if (!in) return Status::kInvalidArgument;
            const auto& child = code[inst.lhs];
            if (source != ValueType::kVarChar || child.kind != kInput)
              return in->ProbeConstantList(arg);
            const auto cell = load(stage.inputs[child.lhs]);
            if (cell.value) return in->ProbeConstantList(*cell.value);
            if (cell.Missing()) return Value();
            const auto& set = in->CompiledSetPtr();
            if (cell.HasColumn() && cell.PlainText(source) && set &&
                set->kind == CompiledInConstantSet::Kind::kStringHash &&
                set->ValidForSize(in->List().size()) &&
                !InExpression::FastInDisabled()) {
              const auto hit = set->ProbeString(cell.StringView());
              return hit < 0 ? Value() : Value(hit != 0);
            }
            return in->ProbeConstantList(cell.Read());
          }
          if (inst.kind == kNullIf &&
              (source == ValueType::kNumeric ||
               code[inst.rhs].type == ValueType::kNumeric))
            return TryEvaluateBinary(inst.op, arg, values[inst.rhs]);
          const bool pair = inst.kind == kBinary ||
                            (inst.kind == kCallBuiltin && inst.arity == 2);
          if (source == ValueType::kNumeric ||
              (inst.type == ValueType::kNumeric &&
               source != ValueType::kVarChar) ||
              (pair && code[arg1].type == ValueType::kNumeric)) {
            if (pair) return EvaluateLambNumeric(inst, arg, values[arg1]);
            return EvaluateLambNumeric(inst, arg, Value());
          }
          auto cast = [&](const Value& input) {
            if (inst.type == ValueType::kNumeric)
              return EvaluateLambNumeric(inst, input, Value());
            return TryCastValue(input,
                                inst.predicate_result           ? "BOOL"
                                : inst.type == ValueType::kDate ? "DATE"
                                : inst.type == ValueType::kTime ? "TIME"
                                : inst.type == ValueType::kTimestamp
                                    ? "TIMESTAMP"
                                : inst.type == ValueType::kDatetime ? "DATETIME"
                                : inst.type == ValueType::kInterval ? "INTERVAL"
                                : inst.type == ValueType::kVarChar  ? "VARCHAR"
                                : inst.type == ValueType::kInt64    ? "INT64"
                                                                    : "FLOAT64",
                                inst.type, inst.kind == kSafeCast);
          };
          if (LambScalar::IsCast(inst.kind) && !LambScalar::SliceInput(source))
            return cast(arg);
          if (inst.kind == kCallBuiltin && !LambScalar::SliceInput(source)) {
            if (inst.arity == 1)
              return ExecuteFixedBuiltin(inst.builtin, {&arg, 1});
            auto argument = [&](uint32_t i) {
              const auto& src = code[i];
              if (LambScalar::SliceInput(src.type)) {
                if (src.kind == kInput)
                  return load(stage.inputs[src.lhs]).Read();
                if (LambScalar::IsLiteralLeaf(src.kind)) {
                  auto text = src.kind == kImm
                                  ? program.ImmText(src)
                                  : LambScalar::LiteralText(literals.data() +
                                                            literals[src.lhs]);
                  return src.type == ValueType::kBytes
                             ? Value::Bytes(text)
                             : Value(std::string(text));
                }
              }
              return values[i];
            };
            const Value args[] = {
                arg, argument(arg1),
                arg2 != UINT32_MAX ? argument(arg2) : Value()};
            return ExecuteFixedBuiltin(inst.builtin, {args, inst.arity});
          }
          if (LambScalar::SliceInput(source)) {
            auto text_cell = [&](uint32_t i) {
              const auto& src = code[i];
              if (src.kind == kInput) return load(stage.inputs[src.lhs]);
              if (LambScalar::IsLiteralLeaf(src.kind)) return ScalarCell{};
              return ScalarCell{.value = &values[i]};
            };
            auto view = [&](const ScalarCell& cell, uint32_t i) {
              if (cell.value)
                return std::string_view(cell.value->value.varchar_value);
              if (cell.HasColumn()) return cell.StringView();
              if (code[i].kind == kImm) return program.ImmText(code[i]);
              return LambScalar::LiteralText(literals.data() +
                                             literals[code[i].lhs]);
            };
            if (inst.kind == kCallBuiltin &&
                inst.builtin == ScalarFunctionId::kConcat && inst.arity >= 3) {
              std::array<ScalarCell, UINT8_MAX> cells{};
              bool any_missing = false;
              bool all_plain = true;
              for (uint8_t k = 0; k < inst.arity; ++k) {
                const uint32_t aid = program.CallArg(id, k);
                cells[k] = text_cell(aid);
                if (cells[k].Missing()) {
                  any_missing = true;
                } else if (!cells[k].PlainText(code[aid].type)) {
                  all_plain = false;
                }
              }
              if (all_plain) {
                if (any_missing) return Value();
                std::array<std::string_view, UINT8_MAX> parts{};
                for (uint8_t k = 0; k < inst.arity; ++k) {
                  parts[k] = view(cells[k], program.CallArg(id, k));
                }
                const StringSlice* slice =
                    storage().ConcatMany(std::span<const std::string_view>(
                        parts.data(), inst.arity));
                if (!slice) return storage().GetStatus();
                return inst.type == ValueType::kBytes
                           ? Value::Bytes(slice->View())
                           : Value(std::string(slice->View()));
              }
              std::vector<Value> args;
              args.reserve(inst.arity);
              for (uint8_t k = 0; k < inst.arity; ++k) {
                const uint32_t aid = program.CallArg(id, k);
                const ScalarCell& cell = cells[k];
                if (cell.HasColumn() || cell.value) {
                  args.push_back(cell.Read());
                } else {
                  args.push_back(code[aid].type == ValueType::kBytes
                                     ? Value::Bytes(view(cell, aid))
                                     : Value(std::string(view(cell, aid))));
                }
              }
              return ExecuteFunction(
                  std::string(ScalarFunctionName(inst.builtin)), args);
            }
            const auto left_id = inst.lhs;
            const auto left = text_cell(left_id);
            if (inst.kind == kUnary)
              return Value(left.Missing() ==
                           (inst.unary == UnaryOperation::kIsNull));
            const bool binary = has_arg1;
            const bool integer_arg = inst.kind == kCallBuiltin &&
                                     inst.arity >= 2 &&
                                     code[arg1].type == ValueType::kInt64;
            const auto right = integer_arg ? ScalarCell{.value = &values[arg1]}
                               : binary    ? text_cell(arg1)
                                           : ScalarCell{};
            const auto third = arg2;
            const bool text_third =
                third != UINT32_MAX && LambScalar::SliceInput(code[third].type);
            const auto replacement =
                text_third ? text_cell(third) : ScalarCell{};
            const auto* length =
                third != UINT32_MAX && !text_third ? &values[third] : nullptr;
            const bool distinct =
                inst.kind == kBinary && LambScalar::IsDistinct(inst.op);
            if (left.Missing() || right.Missing() ||
                (length && length->IsNull()) ||
                (text_third && replacement.Missing())) {
              if (distinct)
                return Value((left.Missing() && right.Missing()) ==
                             (inst.op == BinaryOperation::kIsNotDistinctFrom));
              return Value();
            }
            auto signed_integer = [](const Value& value) {
              return value.type == ValueType::kInt64 && !value.IsUnsigned();
            };
            if (left.PlainText(source) &&
                (!length || signed_integer(*length)) &&
                (!text_third || replacement.PlainText(code[third].type)) &&
                (!binary || (integer_arg ? signed_integer(*right.value)
                                         : right.PlainText(code[arg1].type)))) {
              const auto lhs = view(left, left_id);
              if (LambScalar::IsCast(inst.kind)) {
                auto parsed = TryCastScalarText(
                    lhs, inst.type, NumericCastSpec::Decode(inst.rhs),
                    inst.predicate_result);
                if (!parsed.HasValue() && inst.kind == kSafeCast &&
                    !MustAbortEvaluation(parsed.GetStatus()))
                  return Value();
                return parsed;
              }
              const auto rhs = binary && !integer_arg ? view(right, arg1)
                                                      : std::string_view{};
              if (inst.kind == kCallBuiltin &&
                  LambScalar::SliceInput(inst.type)) {
                if (inst.builtin == ScalarFunctionId::kConcat) {
                  if (rhs.empty() && (left.HasColumn() || left.value))
                    return left.Read();
                  if (lhs.empty() && (right.HasColumn() || right.value))
                    return right.Read();
                }
                ASSIGN_OR_RETURN(
                    const StringSlice*, slice,
                    storage().TextResult(
                        inst.builtin, source == ValueType::kBytes, lhs,
                        binary && !integer_arg ? std::optional{rhs}
                                               : std::nullopt,
                        integer_arg ? right.value->value.int_value : 0,
                        length ? std::optional<int64_t>(length->value.int_value)
                               : std::nullopt,
                        text_third ? std::optional{view(replacement, third)}
                                   : std::nullopt));
                if (!slice) return Value();
                return inst.type == ValueType::kBytes
                           ? Value::Bytes(slice->View())
                           : Value(std::string(slice->View()));
              }
              if (inst.kind == kCallBuiltin)
                return ExecuteSliceBuiltin(
                    inst.builtin, source == ValueType::kBytes, lhs, rhs,
                    length ? length->value.int_value : 1);
              // With both inputs present, text distinctness is inequality.
              auto op = inst.op;
              if (distinct)
                op = op == BinaryOperation::kIsNotDistinctFrom
                         ? BinaryOperation::kEquals
                         : BinaryOperation::kNotEquals;
              return CompareUncollatedSlice(op, source == ValueType::kBytes,
                                            lhs, rhs);
            }
            auto read = [&](const ScalarCell& cell, uint32_t i) {
              if (cell.HasColumn() || cell.value) return cell.Read();
              return code[i].type == ValueType::kBytes
                         ? Value::Bytes(view(cell, i))
                         : Value(std::string(view(cell, i)));
            };
            if (LambScalar::IsCast(inst.kind)) return cast(read(left, left_id));
            if (inst.kind == kCallBuiltin) {
              std::vector<Value> args{read(left, left_id)};
              if (binary) args.push_back(read(right, arg1));
              if (length) args.push_back(*length);
              if (text_third) args.push_back(read(replacement, third));
              return ExecuteFunction(
                  std::string(ScalarFunctionName(inst.builtin)), args);
            }
            return TryEvaluateBinary(inst.op, read(left, left_id),
                                     read(right, arg1));
          }
          if (inst.kind == kUnary) return TryEvaluateUnary(inst.unary, arg);
          return TryEvaluateBinary(inst.op, arg, values[arg1]);
        }();
        if (result.HasValue()) {
          if (inst.kind == kNullIf) {
            if (result.Value().IsNull() || !result.Value().Truthy())
              finish_branch(id, inst.lhs);
            else
              values[id] = Value();
          } else {
            values[id] = result.MoveValue();
          }
          break;
        }
        RETURN_IF_FAIL(record_err(id, result.GetStatus()));
        break;
      }
      case kInRange:
      case kCaseLut:
        return Status::kInvalidArgument;
    }
  }
  if (has_sc) {
    if (target_root != UINT32_MAX) {
      if (ws.has_err[target_root]) return ws.errs[target_root];
    } else if (program.outputs.empty()) {
      if (ws.has_err[code.size() - 1]) return ws.errs[code.size() - 1];
    } else {
      for (const uint32_t root : program.outputs)
        if (ws.has_err[root]) return ws.errs[root];
    }
  }
  return Status::kSuccess;
}

Status StoreStageRoots(const LambScalar& program, std::span<const Value> values,
                       std::span<const LambScalar::Output>& results,
                       size_t count, LambStageArena* arena) {
  auto store = [&](size_t root) -> Status {
    const auto& result = results.front();
    results = results.subspan(1);
    const auto& value = values[root];
    uint64_t& word = result.nulls[count >> 6];
    const uint64_t bit = uint64_t{1} << (count & 63U);
    if ((count & 63U) == 0)
      word = value.IsNull() ? bit : 0;
    else if (value.IsNull())
      word |= bit;
    else
      word &= ~bit;
    if (value.IsNull()) {
      result.values[count] = 0;
    } else if (LambScalar::SliceInput(value.type)) {
      // The scratch Value is overwritten by the next lane.
      if (!arena) return Status::kInvalidArgument;
      const auto* slice = arena->Concat(value.value.varchar_value, {});
      if (!slice) return arena->GetStatus();
      result.values[count] = std::bit_cast<int64_t>(slice);
    } else if (value.type == ValueType::kNumeric) {
      if (!arena) return Status::kInvalidArgument;
      const auto* number = arena->StoreNumeric(value.AsNumeric());
      if (!number) return arena->GetStatus();
      result.values[count] = std::bit_cast<int64_t>(number);
    } else {
      result.values[count] =
          value.type == ValueType::kDouble
              ? std::bit_cast<int64_t>(value.value.double_value)
              : value.value.int_value;
    }
    return Status::kSuccess;
  };
  if (program.outputs.empty()) return store(program.code.size() - 1);
  for (auto id : program.outputs) RETURN_IF_FAIL(store(id));
  return Status::kSuccess;
}

// Only a successful whole batch can be published. The caller replays SQL
// failures in operator and output order, without counting a speculative row.
StatusOr<size_t> InterpretPassingRows(
    const TileView& input, const LambProjectionStage::Bound& filter,
    std::span<const LambProjectionStage::Bound* const> maps,
    const LambScalar::Dominance& links,
    std::span<const LambScalar::Output> results, std::span<uint32_t> logical,
    QueryMemoryGrant& grant, LambStageArena* output) {
  // The filter and all maps share the lane lifetime. Output descriptors
  // belong to a distinct batch arena and survive subsequent lanes.
  LambStageArena scratch(&grant);
  std::vector<Value> predicate(filter.stage.program.code.size());
  std::vector<Value> values;
  std::vector<std::vector<LambScalar::InstMeta>> controls;
  OwnedStageLaneWorkspace ws;
  if (!links.filter_meta.empty()) ws.Ensure(predicate.size());
  controls.reserve(maps.size());
  for (const auto* map : maps) {
    const auto& program = map->stage.program;
    values.resize(std::max(values.size(), program.code.size()));
    controls.push_back(program.ControlMeta());
    if (!controls.back().empty()) ws.Ensure(program.code.size());
  }
  size_t count = 0;
  for (uint32_t lane = 0; lane < input.Size(); ++lane) {
    const uint32_t physical = input.MapRow(lane);
    auto load = [&](size_t slot) {
      return ScalarCell{.physical = physical, .tile_col = &input.Col(slot)};
    };
    scratch.FinishLane();
    RETURN_IF_FAIL(EvaluateStageLane(filter, predicate, links.filter_meta,
                                     ws.View(), load, &scratch));
    if (predicate.back().IsNull() || !predicate.back().Truthy()) continue;
    logical[count] = static_cast<uint32_t>(lane);
    auto remaining = results;
    for (size_t i = 0; i < maps.size(); ++i) {
      const auto& program = maps[i]->stage.program;
      RETURN_IF_FAIL(EvaluateStageLane(*maps[i], values, controls[i], ws.View(),
                                       load, &scratch, {}, UINT32_MAX,
                                       predicate, links.sources[i]));
      RETURN_IF_FAIL(
          StoreStageRoots(program, values, remaining, count, output));
    }
    ++count;
  }
  return count;
}

[[nodiscard]] bool TileSelectionInBounds(const TileView& input) noexcept {
  if (!input.HasSelection()) return true;
  const uint32_t* sel = input.SelectionData();
  const uint32_t phys = input.PhysicalSize();
  for (uint32_t i = 0; i < input.Size(); ++i) {
    if (sel[i] != kNullRowIndex && sel[i] >= phys) return false;
  }
  return true;
}

Status InterpretStageRows(const LambProjectionStage::Bound& bound,
                          const TileView& input, LambStageArena* arena,
                          auto&& emit) {
  const auto& program = bound.stage.program;
  std::vector<Value> values(program.code.size());
  const auto meta = program.ControlMeta();
  OwnedStageLaneWorkspace ws;
  if (!meta.empty()) ws.Ensure(program.code.size());
  const auto mask = program.InvariantMask();
  std::span<const uint8_t> ready;
  auto evaluate = [&](size_t lane, std::span<const uint8_t> live_slice = {},
                      uint32_t target_root = UINT32_MAX) {
    const uint32_t physical = input.MapRow(static_cast<uint32_t>(lane));
    return EvaluateStageLane(
        bound, values, meta, ws.View(),
        [&](size_t slot) {
          return ScalarCell{.physical = physical, .tile_col = &input.Col(slot)};
        },
        arena, live_slice, target_root, {}, {}, ready);
  };
  for (size_t lane = 0; lane < input.Size(); ++lane) {
    if (lane % kDefaultVectorSize == 0)
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    const auto status = evaluate(lane);
    if (!status.ok()) {
      if (BatchExpression::MustAbort(status)) return status;
      // A later output can fail on an earlier row. Replay only on error,
      // evaluating each output root's exact reachable SSA slice in declared
      // output order to recover column-major first-error semantics.
      if (!program.outputs.empty()) {
        std::vector<uint8_t> live_slice(program.code.size(), 0);
        for (const uint32_t root : program.outputs) {
          std::fill(live_slice.begin(), live_slice.end(), 0);
          live_slice[root] = 1;
          for (size_t i = static_cast<size_t>(root) + 1; i-- > 0;) {
            if (!live_slice[i]) continue;
            if (const uint32_t m = program.MaskOf(i);
                m != LambScalar::kRootMask)
              live_slice[m - 1] = 1;
            program.ForEachOperand(static_cast<uint32_t>(i),
                                   [&](uint32_t child, LambScalar::Mask) {
                                     live_slice[child] = 1;
                                   });
          }
          for (size_t r = lane; r < input.Size(); ++r) {
            if (r % kDefaultVectorSize == 0)
              RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
            if (arena) arena->FinishLane();
            RETURN_IF_FAIL(evaluate(r, live_slice, root));
          }
        }
      }
      return status;
    }
    // Only a successful first lane can seed subsequent lanes. Keep the
    // original evaluation order on empty batches and first-lane replay.
    ready = mask;
    RETURN_IF_FAIL(emit(lane, std::span<const Value>(values)));
    if (arena) arena->FinishLane();
  }
  return Status::kSuccess;
}

}  // namespace

Status InterpretNumericRoots(const TileView& input,
                             const LambProjectionStage::Bound& dag,
                             std::span<const LambScalar::Output> results,
                             LambStageArena* arena) {
  const auto& program = dag.stage.program;
  if (program.BorrowsOutput() && !arena) return Status::kInvalidArgument;
  if (results.empty() || program.outputs.size() != results.size())
    return Status::kCorrupt;
  return InterpretStageRows(
      dag, input, nullptr, [&](size_t lane, std::span<const Value> values) {
        auto remaining = results;
        return StoreStageRoots(program, values, remaining, lane, arena);
      });
}

namespace {
bool BatchSatisfiesSlotBounds(
    const TileView& input, std::span<const size_t> slot_inputs,
    std::span<const int64_t> literals,
    std::span<const GuardedStageKernel::SlotBound> bounds,
    std::span<const int64_t> expected_literals,
    std::span<const uint8_t> not_null) {
  if (bounds.size() != slot_inputs.size() ||
      (!not_null.empty() && not_null.size() != slot_inputs.size())) {
    return false;
  }
  if (!expected_literals.empty()) {
    if (literals.size() < expected_literals.size() ||
        !std::equal(expected_literals.begin(), expected_literals.end(),
                    literals.begin())) {
      return false;
    }
  }
  bool checked_sel = false;
  bool sel_has_null_row = false;
  for (size_t s = 0; s < not_null.size(); ++s) {
    if (not_null[s] == 0) continue;
    const size_t col_slot = slot_inputs[s];
    const ZoneMap* zm = input.ZoneMapAt(col_slot);
    if (zm != nullptr) {
      if (!zm->EnvelopeTrusted() || zm->NullCount() != 0) {
        return false;
      }
      continue;
    }
    if (!checked_sel) {
      checked_sel = true;
      sel_has_null_row = TileSelectionHasNullRowIndex(input);
    }
    if (!TileColumnIsGuaranteedNonNull(input, col_slot, sel_has_null_row)) {
      return false;
    }
  }
  for (size_t s = 0; s < bounds.size(); ++s) {
    const auto& sb = bounds[s];
    if (!sb.active) continue;
    if (!ZoneMapSatisfiesSlotBound(input.ZoneMapAt(slot_inputs[s]), sb)) {
      return false;
    }
  }
  return true;
}
}  // namespace

bool BatchSatisfiesGuardedStage(const TileView& input,
                                std::span<const size_t> slot_inputs,
                                std::span<const int64_t> literals,
                                const GuardedStageKernel& gs) {
  return BatchSatisfiesSlotBounds(input, slot_inputs, literals, gs.bounds,
                                  gs.frame_literals, gs.not_null);
}

bool BatchSatisfiesFrameGuards(
    const TileView& input,
    std::span<const std::span<const size_t>> frame_inputs,
    std::span<const std::span<const int64_t>> frame_literals,
    std::span<const GuardedStageKernel::FrameGuardSpec> specs) {
  if (frame_inputs.size() != specs.size() ||
      frame_literals.size() != specs.size()) {
    return false;
  }
  for (size_t fi = 0; fi < specs.size(); ++fi) {
    if (!BatchSatisfiesSlotBounds(input, frame_inputs[fi], frame_literals[fi],
                                  specs[fi].bounds, specs[fi].frame_literals,
                                  specs[fi].not_null)) {
      return false;
    }
  }
  return true;
}

bool CollectFrameInputGuards(const TileView& input,
                             const LambProjectionStage::Bound& bound,
                             bool is_selection,
                             std::vector<ZoneMap>* zm_storage,
                             std::vector<Guard<const ZoneMap*>>* g_zms,
                             GuardedStageKernel::FrameGuardSpec* spec,
                             StageInputGuards* guard_out,
                             bool* unlocks_fact_out) {
  *unlocks_fact_out = false;
  if (input.Empty() || input.PhysicalSize() == 0) return false;
  const size_t nslots = bound.stage.inputs.size();
  const size_t nframe = std::min<size_t>(bound.literals.words.size(),
                                         bound.stage.program.num_frame_slots);
  bool checked_sel = false;
  bool sel_has_null_row = false;
  auto has_null_row_sel = [&]() noexcept -> bool {
    if (!checked_sel) {
      checked_sel = true;
      sel_has_null_row = TileSelectionHasNullRowIndex(input);
    }
    return sel_has_null_row;
  };
  auto populate = [&](bool preserve_no_null, bool* any_zm_out,
                      bool* any_no_null_out, bool* any_lit_out) {
    zm_storage->clear();
    zm_storage->resize(nslots);
    g_zms->clear();
    g_zms->reserve(nslots);
    spec->bounds.assign(nslots, {});
    spec->not_null.clear();
    spec->frame_literals.clear();
    *any_zm_out = false;
    *any_no_null_out = false;
    *any_lit_out = false;
    for (size_t s = 0; s < nslots; ++s) {
      const size_t col_slot = bound.stage.inputs[s];
      const ZoneMap* raw_zm = input.ZoneMapAt(col_slot);
      const bool slot_nn =
          raw_zm != nullptr
              ? (raw_zm->EnvelopeTrusted() && raw_zm->NullCount() == 0)
              : TileColumnIsGuaranteedNonNull(input, col_slot,
                                              has_null_row_sel());
      if (slot_nn) {
        *any_no_null_out = true;
      }
      const ZoneMap* active_zm = BuildWidenedZoneMapGuard(
          raw_zm, &(*zm_storage)[s], &spec->bounds[s], preserve_no_null);
      if (active_zm != nullptr) {
        *any_zm_out = true;
      } else if (preserve_no_null && slot_nn) {
        InitUnconstrainedNonNullZoneMap(&(*zm_storage)[s]);
        active_zm = &(*zm_storage)[s];
        if (spec->not_null.empty()) spec->not_null.assign(nslots, 0);
        spec->not_null[s] = 1;
      }
      g_zms->emplace_back(active_zm);
    }
    if (nframe > 0) {
      spec->frame_literals.assign(
          bound.literals.words.begin(),
          bound.literals.words.begin() + static_cast<std::ptrdiff_t>(nframe));
      *any_lit_out = true;
    }
    *guard_out = StageInputGuards{
        .zone_maps = *g_zms,
        .frame_literals = spec->frame_literals,
    };
  };
  bool any_zm = false;
  bool any_no_null = false;
  bool any_lit = false;
  populate(/*preserve_no_null=*/false, &any_zm, &any_no_null, &any_lit);
  if (!any_zm && !any_no_null && !any_lit) return false;
  if (any_zm || any_lit) {
    *unlocks_fact_out =
        StageGuardUnlocksFact(bound.stage.program, is_selection, *guard_out);
  }
  if (!*unlocks_fact_out && any_no_null) {
    populate(/*preserve_no_null=*/true, &any_zm, &any_no_null, &any_lit);
    *unlocks_fact_out =
        StageGuardUnlocksFact(bound.stage.program, is_selection, *guard_out);
    if (!*unlocks_fact_out) {
      populate(/*preserve_no_null=*/false, &any_zm, &any_no_null, &any_lit);
    }
  }
  return true;
}

void TryBuildGuardedStage(const TileView& input,
                          const LambProjectionStage::Bound& stage,
                          const StageProgram* sp, bool is_selection,
                          bool compile_on_miss, const JitCompileSink& sink,
                          std::optional<GuardedStageKernel>* out) {
  if (platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT")) return;
  std::vector<ZoneMap> zms;
  std::vector<Guard<const ZoneMap*>> g_zms;
  GuardedStageKernel::FrameGuardSpec spec;
  StageInputGuards guards;
  bool guard_unlocks_fact = false;
  if (!CollectFrameInputGuards(input, stage, is_selection, &zms, &g_zms, &spec,
                               &guards, &guard_unlocks_fact) ||
      !guard_unlocks_fact) {
    return;
  }
  const LambScalar* prog_ptr = &stage.stage.program;
  auto gk = is_selection
                ? (compile_on_miss ? JitInt64Kernels::CompileSelection(
                                         stage.stage.program, {}, sp, &guards)
                                   : JitInt64Kernels::LookupSelection(
                                         stage.stage.program, {}, sp, &guards))
                : (compile_on_miss
                       ? JitInt64Kernels::CompileStage(stage.stage.program,
                                                       nullptr, {}, sp, &guards)
                       : JitInt64Kernels::LookupStage(
                             std::span<const LambScalar* const>(&prog_ptr, 1),
                             nullptr, {}, {}, sp, &guards));
  if (gk) {
    if (compile_on_miss) sink.RecordIfFresh(gk);
    out->emplace(GuardedStageKernel{std::move(spec.bounds),
                                    std::move(spec.frame_literals),
                                    std::move(spec.not_null), std::move(*gk)});
  }
}

namespace {

bool TryBindEncodedStageInputs(
    const TileView& input, const LambProjectionStage::Item& stage,
    std::vector<StageProgram::EncodedReadSpec>* specs,
    std::vector<EncodedColRuntime>* cols, bool* any_encoded_out) {
  specs->clear();
  cols->clear();
  *any_encoded_out = false;
  const LambScalar& prog = stage.program;
  if (stage.inputs.size() != prog.num_inputs || !prog.outputs.empty() ||
      prog.NeedsArena() || stage.guard.is_unsigned || prog.num_inputs == 0U ||
      prog.num_inputs > 32U || prog.code.size() > 128U ||
      prog.num_frame_slots > 64U) {
    return false;
  }
  const uint32_t phys_rows = input.PhysicalSize();
  specs->resize(prog.num_inputs);
  cols->resize(prog.num_inputs);
  std::array<uint8_t, 32> seen{};
  for (const auto& inst : prog.code) {
    if (inst.kind != LambScalar::Kind::kInput) continue;
    if (inst.lhs >= prog.num_inputs ||
        stage.inputs[inst.lhs] >= input.ColumnCount()) {
      return false;
    }
    if (seen[inst.lhs]) continue;
    seen[inst.lhs] = 1U;
    const TileColumnView& col = input.Col(stage.inputs[inst.lhs]);
    if (col.logical_type != inst.type || col.phys_type.is_unsigned ||
        col.is_heterogeneous || col.is_json || col.phys_rows != phys_rows) {
      return false;
    }
    if (inst.type != ValueType::kInt64 && inst.type != ValueType::kDate &&
        inst.type != ValueType::kTime && inst.type != ValueType::kDouble) {
      return false;
    }
    if ((col.null_bm == nullptr) != (col.null_count == 0)) return false;
    if (inst.predicate_result) return false;
    const bool is_f64 = (inst.type == ValueType::kDouble);
    if (is_f64 && col.phys_type.kind != PhysTypeKind::kF64 &&
        !(col.encoding == TileEncoding::kConst && col.const_is_null)) {
      return false;
    }
    if (!is_f64 && col.phys_type.kind != PhysTypeKind::kI64 &&
        !(col.encoding == TileEncoding::kConst && col.const_is_null)) {
      return false;
    }
    StageProgram::EncodedReadSpec rs;
    rs.is_f64 = is_f64;
    rs.has_nulls = col.HasNulls();
    EncodedColRuntime rt;
    rt.phys_rows = phys_rows;
    switch (col.encoding) {
      case TileEncoding::kFlat:
        if (phys_rows > 0 && col.data == nullptr) return false;
        rs.kind = StageProgram::EncodedReadKind::kFlat;
        rt.data = col.data;
        rt.null_bm = col.null_bm;
        break;
      case TileEncoding::kConst:
        *any_encoded_out = true;
        rs.kind = StageProgram::EncodedReadKind::kConst;
        rs.const_is_null = col.const_is_null;
        if (!col.const_is_null) {
          if (col.data == nullptr) return false;
          std::memcpy(&rt.param0, col.data, sizeof(int64_t));
        }
        break;
      case TileEncoding::kDict:
        *any_encoded_out = true;
        if ((col.meta.dict.code_bytes != 1U && col.meta.dict.code_bytes != 2U &&
             col.meta.dict.code_bytes != 4U) ||
            col.meta.dict.dict_size == 0U || col.meta.dict.values == nullptr ||
            (phys_rows > 0 && col.data == nullptr)) {
          return false;
        }
        rs.kind = StageProgram::EncodedReadKind::kDict;
        rs.width_spec = col.meta.dict.code_bytes;
        rt.data = col.data;
        rt.null_bm = col.null_bm;
        rt.aux_ptr = col.meta.dict.values;
        rt.param1 = col.meta.dict.dict_size;
        break;
      case TileEncoding::kRle:
        *any_encoded_out = true;
        if (col.meta.rle.run_count == 0U || col.meta.rle.run_ends == nullptr ||
            col.data == nullptr) {
          return false;
        }
        rs.kind = StageProgram::EncodedReadKind::kRle;
        rt.data = col.data;
        rt.null_bm = col.meta.rle.run_null_bm;
        rt.aux_ptr = col.meta.rle.run_ends;
        rt.param1 = col.meta.rle.run_count;
        break;
      case TileEncoding::kForBp:
        *any_encoded_out = true;
        if (is_f64 || col.meta.for_bp.bit_width > 64U ||
            (col.meta.for_bp.bit_width > 0U && phys_rows > 0 &&
             col.data == nullptr) ||
            (col.meta.for_bp.fastlanes &&
             col.meta.for_bp.first_row + phys_rows > 1024U)) {
          return false;
        }
        rs.kind = StageProgram::EncodedReadKind::kForBp;
        rs.width_spec = col.meta.for_bp.bit_width;
        rs.fastlanes = col.meta.for_bp.fastlanes;
        rs.msb_first = col.meta.for_bp.msb_first;
        rs.unit_stride = (col.meta.for_bp.stride == 1ULL);
        rs.zero_first_row = (col.meta.for_bp.first_row == 0U);
        rt.data = col.data;
        rt.null_bm = col.null_bm;
        rt.param0 = col.meta.for_bp.base;
        rt.param1 = col.meta.for_bp.stride;
        rt.first_row = col.meta.for_bp.first_row;
        break;
      case TileEncoding::kRowRef:
        return false;
    }
    (*specs)[inst.lhs] = rs;
    (*cols)[inst.lhs] = rt;
  }
  return *any_encoded_out;
}
// C10 (`RunAlignedIntersection`): sweep-line intersects aligned `kRle` /
// `kConst` inputs without expanding to flat rows, evaluating `filter` once per
// common-refinement interval (preserving 3VL NULL semantics via
// `run_null_bm`/`const_is_null`). Aborts and returns `false` (falling back to
// flat/per-row evaluation) when average common run length is `< 4`.
[[nodiscard]] bool TryFilterRunAligned(
    PipelineContext* ctx, const TileView& input, const Schema& schema,
    const LambProjectionStage::Bound& filter, LambSelectionKernel& binding,
    size_t threshold, bool has_numeric, std::vector<uint32_t>* rows,
    bool* ran_native_out) {
  const uint32_t n = input.Size();
  const LambScalar& prog = filter.stage.program;
  if (input.HasSelection() || n < 4U || n > kDefaultVectorSize ||
      prog.NeedsArena() || has_numeric || prog.num_inputs == 0U ||
      prog.num_inputs > 32U || !prog.outputs.empty() ||
      filter.stage.inputs.size() != prog.num_inputs ||
      !TileHasLayout(input, schema)) {
    return false;
  }
  std::array<uint8_t, 32> seen{};
  std::array<uint32_t, 32> rle_in_idx{};
  std::array<const TileColumnView*, 32> rle_cols{};
  size_t rle_count = 0U;
  bool all_jit_eligible = !filter.stage.guard.is_unsigned;
  for (const auto& inst : prog.code) {
    if (inst.kind != LambScalar::Kind::kInput) continue;
    if (inst.lhs >= prog.num_inputs ||
        filter.stage.inputs[inst.lhs] >= input.ColumnCount() ||
        inst.predicate_result) {
      return false;
    }
    if (seen[inst.lhs] != 0U) continue;
    seen[inst.lhs] = 1U;
    const TileColumnView& col = input.Col(filter.stage.inputs[inst.lhs]);
    if (col.phys_rows != n || col.is_heterogeneous || col.is_json ||
        (col.null_bm == nullptr) != (col.null_count == 0U)) {
      return false;
    }
    const bool jit_ty =
        (inst.type == ValueType::kInt64 || inst.type == ValueType::kDate ||
         inst.type == ValueType::kTime || inst.type == ValueType::kDouble) &&
        col.logical_type == inst.type && !col.phys_type.is_unsigned;
    if (col.encoding == TileEncoding::kRle) {
      if (col.meta.rle.run_count == 0U || col.meta.rle.run_ends == nullptr ||
          (col.null_count < n && col.data == nullptr) ||
          (col.null_count > 0U && col.meta.rle.run_null_bm == nullptr) ||
          (col.phys_type.kind != PhysTypeKind::kI64 &&
           col.phys_type.kind != PhysTypeKind::kF64 &&
           col.phys_type.kind != PhysTypeKind::kSlice16)) {
        return false;
      }
      if (!jit_ty || col.phys_type.kind == PhysTypeKind::kSlice16) {
        all_jit_eligible = false;
      }
      rle_in_idx[rle_count] = inst.lhs;
      rle_cols[rle_count] = &col;
      ++rle_count;
    } else if (col.encoding == TileEncoding::kConst) {
      if (!col.const_is_null && col.data == nullptr) {
        return false;
      }
      if (!jit_ty || (!col.const_is_null &&
                      col.phys_type.kind == PhysTypeKind::kSlice16)) {
        all_jit_eligible = false;
      }
    } else {
      return false;
    }
  }
  if (rle_count == 0U) {
    return false;
  }
  const uint32_t max_runs = n / 4U;
  std::array<uint32_t, kDefaultVectorSize / 4U> interval_starts{};
  std::array<uint32_t, kDefaultVectorSize / 4U> interval_ends{};
  std::array<uint32_t, 32> cursors{};
  std::vector<uint32_t> rep_runs;
  try {
    rep_runs.resize(rle_count * max_runs);
  } catch (const std::bad_alloc&) {
    return false;
  }
  uint32_t common_runs = 0U;
  uint32_t pos = 0U;
  while (pos < n) {
    if (common_runs >= max_runs) {
      return false;
    }
    uint32_t next_end = n;
    for (size_t j = 0; j < rle_count; ++j) {
      const TileColumnView* col = rle_cols[j];
      const uint32_t cur = cursors[j];
      if (cur >= col->meta.rle.run_count) {
        return false;
      }
      const uint32_t re = col->meta.rle.run_ends[cur];
      if (re <= pos || re > n) {
        return false;
      }
      if (re < next_end) {
        next_end = re;
      }
    }
    interval_starts[common_runs] = pos;
    interval_ends[common_runs] = next_end;
    for (size_t j = 0; j < rle_count; ++j) {
      rep_runs[(j * max_runs) + common_runs] = cursors[j];
    }
    ++common_runs;
    pos = next_end;
    for (size_t j = 0; j < rle_count; ++j) {
      if (rle_cols[j]->meta.rle.run_ends[cursors[j]] == pos) {
        ++cursors[j];
      }
    }
  }
  if (common_runs == 0U) {
    rows->clear();
    return true;
  }
  TileArena rep_arena(ctx ? &ctx->grant : nullptr,
                      TileArenaBilling::kGrantOrGlobal);
  std::vector<TileColumnView> rep_cols(prog.num_inputs);
  std::array<int32_t, 32> rle_slot_for_input{};
  rle_slot_for_input.fill(-1);
  for (size_t j = 0; j < rle_count; ++j) {
    rle_slot_for_input[rle_in_idx[j]] = static_cast<int32_t>(j);
  }
  for (size_t in_i = 0; in_i < prog.num_inputs; ++in_i) {
    if (seen[in_i] == 0U) {
      auto nc = TileColumnView::MakeConstNull(
          ValueType::kNull, PhysType::FromLogical(ValueType::kNull),
          common_runs, rep_arena);
      if (!nc.HasValue()) return false;
      rep_cols[in_i] = nc.Value();
      continue;
    }
    const TileColumnView& src = input.Col(filter.stage.inputs[in_i]);
    if (rle_slot_for_input[in_i] >= 0) {
      const auto j = static_cast<size_t>(rle_slot_for_input[in_i]);
      const uint32_t* runs = rep_runs.data() + (j * max_runs);
      const uint64_t* rnull = src.meta.rle.run_null_bm;
      TileColumnWriter::Options opts;
      opts.collation = src.collation;
      opts.precision = src.precision;
      opts.is_bool = src.is_bool;
      opts.zero_null_bitmap = true;
      auto w_or = TileColumnWriter::BeginFlat(
          rep_arena, src.logical_type, src.phys_type, common_runs,
          /*may_have_nulls=*/rnull != nullptr, opts);
      if (!w_or.HasValue()) return false;
      TileColumnWriter w = std::move(w_or.Value());
      uint64_t* dst_bm = w.NullBitmap();
      uint32_t nc = 0U;
      if (src.phys_type.kind == PhysTypeKind::kSlice16) {
        const auto* sv = static_cast<const StringSlice*>(src.data);
        auto* dv = w.DataAs<StringSlice>();
        for (uint32_t k = 0; k < common_runs; ++k) {
          const uint32_t ri = runs[k];
          if (rnull != nullptr &&
              ((rnull[ri >> 6U] >> (ri & 63U)) & 1ULL) != 0ULL) {
            tile_detail::SetNullBit(dst_bm, k);
            dv[k] = StringSlice{};
            ++nc;
          } else {
            dv[k] = sv[ri];
          }
        }
      } else {
        const auto* sv = static_cast<const uint64_t*>(src.data);
        auto* dv = w.DataAs<uint64_t>();
        for (uint32_t k = 0; k < common_runs; ++k) {
          const uint32_t ri = runs[k];
          if (rnull != nullptr &&
              ((rnull[ri >> 6U] >> (ri & 63U)) & 1ULL) != 0ULL) {
            tile_detail::SetNullBit(dst_bm, k);
            dv[k] = 0ULL;
            ++nc;
          } else {
            dv[k] = sv[ri];
          }
        }
      }
      rep_cols[in_i] = w.Commit(common_runs, nc);
    } else if (src.const_is_null) {
      auto nc = TileColumnView::MakeConstNull(src.logical_type, src.phys_type,
                                              common_runs, rep_arena,
                                              src.repr.alias_set);
      if (!nc.HasValue()) return false;
      TileColumnView cv = nc.Value();
      cv.collation = src.collation;
      cv.precision = src.precision;
      cv.is_bool = src.is_bool;
      rep_cols[in_i] = cv;
    } else {
      TileColumnView cv = src;
      cv.phys_rows = common_runs;
      cv.null_count = 0U;
      cv.null_bm = nullptr;
      rep_cols[in_i] = cv;
    }
  }
  std::array<uint32_t, kDefaultVectorSize / 4U> surv_buf{};
  const uint32_t* surv_ptr = nullptr;
  size_t surv_n = 0U;
  bool evaluated = false;
  if (all_jit_eligible && StageEvalEnabled() && threshold != SIZE_MAX &&
      !platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT") &&
      JitInt64Kernels::Available()) {
    using EK = StageProgram::EncodedReadKind;
    std::array<StageProgram::EncodedReadSpec, 32> enc_specs_buf{};
    std::array<EncodedColRuntime, 32> enc_cols_buf{};
    for (size_t in_i = 0; in_i < prog.num_inputs; ++in_i) {
      if (seen[in_i] == 0U) continue;
      const TileColumnView& rc = rep_cols[in_i];
      StageProgram::EncodedReadSpec rs;
      rs.is_f64 = (rc.logical_type == ValueType::kDouble);
      rs.has_nulls = rc.HasNulls();
      EncodedColRuntime rt;
      rt.phys_rows = common_runs;
      if (rc.encoding == TileEncoding::kConst) {
        rs.kind = EK::kConst;
        rs.const_is_null = rc.const_is_null;
        if (!rc.const_is_null) {
          std::memcpy(&rt.param0, rc.data, sizeof(int64_t));
        }
      } else {
        rs.kind = EK::kFlat;
        rt.data = rc.data;
        rt.null_bm = rc.null_bm;
      }
      enc_specs_buf[in_i] = rs;
      enc_cols_buf[in_i] = rt;
    }
    const auto enc_specs = std::span(enc_specs_buf).first(prog.num_inputs);
    const auto enc_cols = std::span(enc_cols_buf).first(prog.num_inputs);
    std::call_once(binding.init_encoded, [&] {
      binding.encoded_kernels = std::make_unique<EncodedStageCache>();
      binding.encoded_kernels->guard_cap =
          ComputeStageGuardCapability(prog, /*is_selection=*/true);
    });
    std::vector<ZoneMap> zms;
    std::vector<Guard<const ZoneMap*>> g_zms;
    const bool has_guard_src = TileHasGuardCandidate(input, filter);
    const auto [enc_jit, enc_below] = ResolveEncodedStage(
        *binding.encoded_kernels, prog, enc_specs, /*is_filter=*/true,
        /*allow_compile=*/false, /*observe_rows=*/true, &binding.rows, n,
        threshold, ctx, has_guard_src,
        [&](const GuardedStageKernel::FrameGuardSpec& spec) {
          return BatchSatisfiesSlotBounds(input, filter.stage.inputs,
                                          filter.literals.words, spec.bounds,
                                          spec.frame_literals, spec.not_null);
        },
        [&](StageInputGuards* out_guards,
            GuardedStageKernel::FrameGuardSpec* out_spec_buf,
            const GuardedStageKernel::FrameGuardSpec** out_spec)
            -> const StageInputGuards* {
          if (!TryCollectUnlockedEncodedGuards(input, filter,
                                               /*is_selection=*/true, &zms,
                                               &g_zms, out_spec_buf,
                                               out_guards)) {
            return nullptr;
          }
          *out_spec = out_spec_buf;
          return out_guards;
        });
    (void)enc_below;
    if (enc_jit &&
        enc_jit->Run(enc_cols, filter.literals.data(), nullptr, common_runs,
                     surv_buf.data(), nullptr, nullptr, &surv_n) &&
        surv_n <= common_runs) {
      surv_ptr = surv_buf.data();
      evaluated = true;
      if (ran_native_out != nullptr) *ran_native_out = true;
      if (ctx != nullptr) {
        ctx->lamb_select_jit_batches.fetch_add(1, std::memory_order_relaxed);
        ctx->lamb_encoded_jit_batches.fetch_add(1, std::memory_order_relaxed);
        ctx->lamb_rle_jit_batches.fetch_add(1, std::memory_order_relaxed);
      }
    }
  }
  TierC0Result c0_res;
  if (!evaluated) {
    TileView rep_tile;
    rep_tile.SetColumns(common_runs, std::move(rep_cols));
    std::array<size_t, 32> id_slots{};
    for (size_t i = 0; i < prog.num_inputs; ++i) id_slots[i] = i;
    const StageProgram sp = StageProgram::Build(&prog, {});
    const TierC0FrameBinding frame{
        .input_slots =
            std::span<const size_t>(id_slots.data(), prog.num_inputs),
        .literals = filter.literals.data(),
    };
    const Status st = ExecuteStageTierC0(
        sp, &prog, {}, rep_tile, std::span<const TierC0FrameBinding>(&frame, 1),
        rep_arena, &c0_res);
    if (!st.ok() || c0_res.selected_count > common_runs) {
      return false;
    }
    surv_ptr = c0_res.selected_rows;
    surv_n = c0_res.selected_count;
  }
  size_t total_out = 0U;
  for (size_t k = 0; k < surv_n; ++k) {
    const uint32_t ri = surv_ptr[k];
    total_out += interval_ends[ri] - interval_starts[ri];
  }
  rows->clear();
  try {
    rows->reserve(total_out);
  } catch (const std::bad_alloc&) {
    return false;
  }
  for (size_t k = 0; k < surv_n; ++k) {
    const uint32_t ri = surv_ptr[k];
    for (uint32_t r = interval_starts[ri]; r < interval_ends[ri]; ++r) {
      rows->push_back(r);
    }
  }
  if (ctx != nullptr) {
    ctx->c10_run_aligned_batches.fetch_add(1, std::memory_order_relaxed);
    ctx->c10_run_aligned_runs.fetch_add(common_runs, std::memory_order_relaxed);
  }
  return true;
}

}  // namespace

StatusOr<bool> SelectStageRows(PipelineContext* ctx, const TileView& input,
                               const Schema& schema,
                               const LambProjectionStage::Bound& filter,
                               LambSelectionKernel& binding, size_t threshold,
                               std::vector<uint32_t>& rows,
                               const StageProgram* stage_program,
                               const JitInt64Kernels* precompiled_kernel,
                               bool* ran_native_out) {
  rows.clear();
  if (ran_native_out != nullptr) *ran_native_out = false;
  const size_t n = input.Size();
  if (input.ColumnCount() != schema.ColumnCount() ||
      !TileSelectionInBounds(input)) {
    return Status::kInvalidArgument;
  }
  RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
  std::optional<LambStageArena> arena;
  if (filter.stage.program.NeedsArena()) {
    if (ctx)
      arena.emplace(&ctx->grant);
    else
      arena.emplace();
  }
  std::optional<jit_detail::ScopedThreadJitCompileSink> compile_scope;
  if (ctx != nullptr &&
      !jit_detail::ScopedThreadJitCompileSink::HasActiveSink()) {
    compile_scope.emplace(&ctx->jit_compile_ns, &ctx->jit_compiles);
  }
  const bool has_numeric = HasNumericStageInput(filter.stage.program);
  std::vector<LambScalar::Input> views;
  std::vector<LambScalar::DecimalInput> decimals;
  if (JitInt64Kernels::Available() && TileHasLayout(input, schema) &&
      BindStageInputs(input, filter.stage, views,
                      has_numeric ? &decimals : nullptr)) {
    const JitCompileSink sink = ctx ? ctx->JitSink() : JitCompileSink{};
    const JitInt64Kernels* kernel = precompiled_kernel;
    if (kernel != nullptr && threshold != SIZE_MAX) {
      // Keep row-volume accounting live when a precompiled guarded kernel
      // bypasses R4bGate::Resolve so fused filter-project sees warmup rows.
      (void)R4bGate::ObserveRows(binding.rows, n, threshold);
    }
    if (kernel == nullptr && !HasPackedDecimal(decimals)) {
      kernel = R4bGate::Resolve(
          binding.rows, binding, n, threshold,
          [&] {
            return JitInt64Kernels::LookupSelection(filter.stage.program, {},
                                                    stage_program);
          },
          [&] {
            return JitInt64Kernels::CompileSelection(filter.stage.program, {},
                                                     stage_program);
          },
          sink);
    } else if (kernel == nullptr && threshold != SIZE_MAX) {
      std::call_once(binding.init_decimal, [&] {
        binding.decimal_kernels = std::make_unique<LambDecimalKernelCache>();
      });
      if (auto* slot = binding.decimal_kernels->FindOrClaim(decimals)) {
        kernel = R4bGate::Resolve(
            binding.rows, *slot, n, threshold,
            [&] {
              return JitInt64Kernels::LookupSelection(filter.stage.program,
                                                      decimals, stage_program);
            },
            [&] {
              return JitInt64Kernels::CompileSelection(filter.stage.program,
                                                       decimals, stage_program);
            },
            sink);
      }
    }
    if (kernel) {
      rows.resize(n);
      bool ran_llvm = false;
      const auto count = kernel->RunSelection(
          views.data(), filter.literals.data(), input.SelectionData(), n,
          rows.data(), arena ? &*arena : nullptr, &ran_llvm);
      const auto status = arena ? arena->GetStatus() : Status::kSuccess;
      const auto checked = ctx ? ctx->CheckCancelled()
                               : Transaction::CheckThreadStatementTimeout();
      if (status.ok() && checked.ok() && count <= n) {
        rows.resize(count);
        if (ran_native_out != nullptr) *ran_native_out = ran_llvm;
        if (ctx && ran_llvm)
          ctx->lamb_select_jit_batches.fetch_add(1, std::memory_order_relaxed);
        return true;
      }
      rows.clear();
      RETURN_IF_FAIL(status);
      RETURN_IF_FAIL(checked);
      if (arena) arena->Reset();
    }
  }
  // C10: Run-aligned intersection over `kRle` / `kConst` columns (avg run >=
  // 4).
  {
    bool rle_ran_native = false;
    if (TryFilterRunAligned(ctx, input, schema, filter, binding, threshold,
                            has_numeric, &rows, &rle_ran_native)) {
      if (ran_native_out != nullptr) *ran_native_out = rle_ran_native;
      return rle_ran_native;
    }
    rows.clear();
  }
  // C3/C4: Encoded-domain LLVM execution for non-flat TileColumnViews
  // (`kConst`, `kDict`, `kRle`, `kForBp` incl. FastLanes 1024-value unpack).
  if (StageEvalEnabled() && threshold != SIZE_MAX &&
      !platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT") &&
      JitInt64Kernels::Available() && !filter.stage.program.NeedsArena() &&
      !has_numeric && n > 0 && TileHasLayout(input, schema)) {
    // 1. Schedule-early single-dictionary bitset filter (covers VARCHAR/BYTES
    //    and fixed-width kDict columns with narrow-lane SIMD u8 LUT).
    if (filter.stage.program.num_inputs == 1U &&
        filter.stage.inputs.size() == 1U &&
        filter.stage.inputs[0] < input.ColumnCount()) {
      const TileColumnView& dcol = input.Col(filter.stage.inputs[0]);
      if (dcol.encoding == TileEncoding::kDict && !dcol.has_mixed_collation &&
          dcol.phys_type.kind != PhysTypeKind::kBoxedValue &&
          dcol.meta.dict.dict_size > 0U && dcol.meta.dict.dict_size <= 4096U &&
          dcol.meta.dict.values != nullptr && dcol.data != nullptr &&
          (dcol.meta.dict.code_bytes == 1U || dcol.meta.dict.code_bytes == 2U ||
           dcol.meta.dict.code_bytes == 4U)) {
        const CodecDesc cd = BindTlcsCodecDesc(
            TlcsColumnEncoding::kNarrowDict, TlcsDictKind::kCompleteNarrow,
            dcol.logical_type, BlockVisibility::kAllVisible,
            dcol.phys_type.is_unsigned, dcol.HasNulls(),
            static_cast<uint8_t>(dcol.meta.dict.code_bytes * 8U),
            static_cast<uint8_t>(dcol.collation), dcol.meta.dict.dict_id,
            dcol.meta.dict.gen, dcol.meta.dict.dict_size);
        const CodecStagePlan cplan = PlanCodecStage(
            filter.stage.program, std::span<const CodecDesc>(&cd, 1),
            /*sink_spills=*/false);
        if (cplan.boundary_ok && !cplan.pred_plans.empty() &&
            cplan.pred_plans[0].can_push) {
          if (const auto codec_jit = AcquireEncodedDictFilterCodec(
                  dcol.meta.dict.code_bytes, ctx)) {
            const StageProgram dict_sp =
                StageProgram::Build(&filter.stage.program, {});
            const size_t slot0 = 0;
            const TierC0FrameBinding dframe{
                .input_slots = std::span<const size_t>(&slot0, 1),
                .literals = filter.literals.data(),
            };
            TileArena darena(ctx ? &ctx->grant : nullptr,
                             TileArenaBilling::kGrantOrGlobal);
            // Verify NULL rows are rejected (FilterDictCodes skips NULLs).
            bool null_rejected = true;
            if (dcol.HasNulls() || input.HasSelection()) {
              const uint64_t one_null_bit = 1ULL;
              TileColumnView null_col;
              null_col.null_bm = &one_null_bit;
              null_col.phys_rows = 1;
              null_col.logical_type = dcol.logical_type;
              null_col.phys_type = dcol.phys_type;
              null_col.encoding = TileEncoding::kConst;
              null_col.repr = ReprFacts{.alignment = 1};
              null_col.const_is_null = true;
              null_col.null_count = 1;
              null_col.collation = dcol.collation;
              null_col.precision = dcol.precision;
              null_col.is_bool = dcol.is_bool;
              null_col.is_json = dcol.is_json;
              null_col.is_heterogeneous = dcol.is_heterogeneous;
              TileView null_tile;
              null_tile.SetColumns(1, {null_col});
              TierC0Result nres;
              const Status nst = ExecuteStageTierC0(
                  dict_sp, &filter.stage.program, {}, null_tile,
                  std::span<const TierC0FrameBinding>(&dframe, 1), darena,
                  &nres);
              if (!nst.ok() || nres.selected_count > 0) {
                null_rejected = false;
              }
            }
            if (null_rejected) {
              const uint32_t dsz = dcol.meta.dict.dict_size;
              TileColumnView dict_flat;
              dict_flat.data = dcol.meta.dict.values;
              dict_flat.phys_rows = dsz;
              dict_flat.logical_type = dcol.logical_type;
              dict_flat.phys_type = dcol.phys_type;
              dict_flat.encoding = TileEncoding::kFlat;
              dict_flat.repr = ReprFacts{.alignment = 1};
              dict_flat.collation = dcol.collation;
              dict_flat.precision = dcol.precision;
              dict_flat.is_bool = dcol.is_bool;
              dict_flat.is_json = dcol.is_json;
              dict_flat.is_heterogeneous = dcol.is_heterogeneous;
              dict_flat.has_mixed_collation = dcol.has_mixed_collation;
              TileView dict_tile;
              dict_tile.SetColumns(dsz, {dict_flat});
              TierC0Result dres;
              const Status dst = ExecuteStageTierC0(
                  dict_sp, &filter.stage.program, {}, dict_tile,
                  std::span<const TierC0FrameBinding>(&dframe, 1), darena,
                  &dres);
              if (dst.ok()) {
                std::array<uint8_t, 512> bitset{};
                for (uint32_t j = 0; j < dres.selected_count; ++j) {
                  const uint32_t code = dres.selected_rows[j];
                  if (code < dsz) {
                    bitset[code >> 3U] |=
                        static_cast<uint8_t>(1U << (code & 7U));
                  }
                }
                rows.resize(n);
                const size_t out_n = codec_jit->FilterDictCodes(
                    dcol.meta.dict.code_bytes, dcol.data, dcol.null_bm,
                    input.SelectionData(), bitset.data(), dsz, n, rows.data());
                if (out_n <= n) {
                  rows.resize(out_n);
                  if (ran_native_out != nullptr) *ran_native_out = true;
                  if (ctx) {
                    ctx->lamb_select_jit_batches.fetch_add(
                        1, std::memory_order_relaxed);
                    ctx->lamb_dict_jit_batches.fetch_add(
                        1, std::memory_order_relaxed);
                    ctx->lamb_encoded_jit_batches.fetch_add(
                        1, std::memory_order_relaxed);
                  }
                  return true;
                }
                rows.clear();
              }
            }
          }
        }
      }
    }
    // 2. General encoded fixed-width `JitEncodedStage`
    // (Flat/Const/Dict/Rle/ForBp).
    std::vector<StageProgram::EncodedReadSpec> enc_specs;
    std::vector<EncodedColRuntime> enc_cols;
    bool any_encoded = false;
    if (TryBindEncodedStageInputs(input, filter.stage, &enc_specs, &enc_cols,
                                  &any_encoded)) {
      std::call_once(binding.init_encoded, [&] {
        binding.encoded_kernels = std::make_unique<EncodedStageCache>();
        binding.encoded_kernels->guard_cap = ComputeStageGuardCapability(
            filter.stage.program, /*is_selection=*/true);
      });
      std::vector<ZoneMap> zms;
      std::vector<Guard<const ZoneMap*>> g_zms;
      const bool has_guard_src = TileHasGuardCandidate(input, filter);
      const auto [enc_jit, enc_below] = ResolveEncodedStage(
          *binding.encoded_kernels, filter.stage.program, enc_specs,
          /*is_filter=*/true, /*allow_compile=*/false, /*observe_rows=*/true,
          &binding.rows, n, threshold, ctx, has_guard_src,
          [&](const GuardedStageKernel::FrameGuardSpec& spec) {
            return BatchSatisfiesSlotBounds(input, filter.stage.inputs,
                                            filter.literals.words, spec.bounds,
                                            spec.frame_literals, spec.not_null);
          },
          [&](StageInputGuards* out_guards,
              GuardedStageKernel::FrameGuardSpec* out_spec_buf,
              const GuardedStageKernel::FrameGuardSpec** out_spec)
              -> const StageInputGuards* {
            if (!TryCollectUnlockedEncodedGuards(input, filter,
                                                 /*is_selection=*/true, &zms,
                                                 &g_zms, out_spec_buf,
                                                 out_guards)) {
              return nullptr;
            }
            *out_spec = out_spec_buf;
            return out_guards;
          });
      (void)enc_below;
      if (enc_jit) {
        rows.resize(n);
        size_t out_n = 0;
        if (enc_jit->Run(enc_cols, filter.literals.data(),
                         input.SelectionData(), n, rows.data(), nullptr,
                         nullptr, &out_n) &&
            out_n <= n) {
          rows.resize(out_n);
          if (ran_native_out != nullptr) *ran_native_out = true;
          if (ctx) {
            ctx->lamb_select_jit_batches.fetch_add(1,
                                                   std::memory_order_relaxed);
            ctx->lamb_encoded_jit_batches.fetch_add(1,
                                                    std::memory_order_relaxed);
            bool saw_for = false;
            bool saw_rle = false;
            bool saw_dict = false;
            for (const auto& rs : enc_specs) {
              saw_for |= (rs.kind == StageProgram::EncodedReadKind::kForBp);
              saw_rle |= (rs.kind == StageProgram::EncodedReadKind::kRle);
              saw_dict |= (rs.kind == StageProgram::EncodedReadKind::kDict);
            }
            if (saw_for) {
              ctx->lamb_for_jit_batches.fetch_add(1, std::memory_order_relaxed);
            }
            if (saw_rle) {
              ctx->lamb_rle_jit_batches.fetch_add(1, std::memory_order_relaxed);
            }
            if (saw_dict) {
              ctx->lamb_dict_jit_batches.fetch_add(1,
                                                   std::memory_order_relaxed);
            }
          }
          return true;
        }
        rows.clear();
      }
    }
  }
  if (!JitInt64Kernels::Available() && !filter.stage.program.NeedsArena() &&
      !has_numeric && n > 0 && TileHasLayout(input, schema)) {
    std::vector<StageProgram::EncodedReadSpec> enc_specs;
    std::vector<EncodedColRuntime> enc_cols;
    bool any_encoded = false;
    if (TryBindEncodedStageInputs(input, filter.stage, &enc_specs, &enc_cols,
                                  &any_encoded)) {
      rows.resize(n);
      size_t out_n = 0;
      if (ExecuteEncodedStageTierC0(filter.stage.program, enc_specs, enc_cols,
                                    filter.literals.data(),
                                    input.SelectionData(), n, true, rows.data(),
                                    nullptr, nullptr, &out_n) &&
          out_n <= n) {
        rows.resize(out_n);
        return false;
      }
      rows.clear();
    }
  }
  if (!filter.stage.program.NeedsArena() && !has_numeric && n > 0) {
    StageProgram fallback_stage;
    const StageProgram& sp =
        stage_program != nullptr
            ? *stage_program
            : (fallback_stage = StageProgram::Build(&filter.stage.program, {}));
    const TierC0FrameBinding frame{
        .input_slots = filter.stage.inputs,
        .literals = filter.literals.data(),
    };
    const TierC0Options opts{
        .dop = ctx ? ctx->permitted_dop : 1U,
        .grant_bytes = ctx ? ctx->OperatorBudgetBytes() : 0U,
    };
    TileArena c0_arena(ctx ? &ctx->grant : nullptr,
                       TileArenaBilling::kGrantOrGlobal);
    TierC0Result c0_result;
    const Status c0_st =
        ExecuteStageTierC0(sp, &filter.stage.program, {}, input,
                           std::span<const TierC0FrameBinding>(&frame, 1),
                           c0_arena, &c0_result, opts);
    if (c0_st.ok()) {
      if (c0_result.selected_count > 0 && c0_result.selected_rows != nullptr) {
        rows.assign(c0_result.selected_rows,
                    c0_result.selected_rows + c0_result.selected_count);
      }
      return false;
    }
    if (c0_st.GetCode() == StatusCode::kQueryCanceled) {
      rows.clear();
      return c0_st;
    }
    if (c0_result.error_row < n) {
      // Tier C0 reports row-level failures with a generic StatusCode and empty
      // message; replay the first failing logical row through the interpreter
      // to preserve the exact StatusCode and diagnostic message.
      const uint32_t err_phys =
          input.MapRow(static_cast<uint32_t>(c0_result.error_row));
      TileView err_tile = input;
      err_tile.SetSelection(&err_phys, 1);
      const Status replay_st = InterpretStageRows(
          filter, err_tile, arena ? &*arena : nullptr,
          [](size_t, std::span<const Value>) { return Status::kSuccess; });
      if (!replay_st.ok()) {
        rows.clear();
        return replay_st;
      }
      if (arena) arena->Reset();
    } else if (c0_st.GetCode() != StatusCode::kInvalidArgument &&
               c0_st.GetCode() != StatusCode::kNotImplemented &&
               c0_st.GetCode() != StatusCode::kMemoryLimitExceeded) {
      rows.clear();
      return c0_st;
    }
  }
  rows.reserve(n);
  const auto status =
      InterpretStageRows(filter, input, arena ? &*arena : nullptr,
                         [&](size_t lane, std::span<const Value> values) {
                           const auto& value = values.back();
                           if (!value.IsNull() && value.Truthy())
                             rows.push_back(static_cast<uint32_t>(lane));
                           return Status::kSuccess;
                         });
  if (!status.ok()) {
    rows.clear();
    return status;
  }
  return false;
}

BatchExpression::RowEvaluator::RowEvaluator(const BatchExpression* predicate)
    : binding_(predicate ? &predicate->code_ : nullptr) {
  if (binding_) {
    if (predicate->UsesStage()) {
      const auto& stage = std::get<LambProjectionStage::Bound>(*binding_).stage;
      if (!stage.inputs.empty())
        required_width_ = std::ranges::max(stage.inputs) + 1;
      values_.resize(stage.program.code.size());
      meta_ = stage.program.ControlMeta();
      if (!meta_.empty()) {
        mask_active_.resize(stage.program.code.size());
        has_err_.resize(stage.program.code.size());
        errs_.resize(stage.program.code.size());
      }
    }
  }
}

StatusOr<std::optional<bool>> BatchExpression::RowEvaluator::Match(
    const Row& left, const Row* right) {
  if (!ReadsOnlyPrefix(left.Count() + (right ? right->Count() : 0)))
    return std::nullopt;
  if (auto* bound = std::get_if<LambProjectionStage::Bound>(binding_)) {
    RETURN_IF_FAIL(EvaluateStageLane(
        *bound, values_, meta_, {mask_active_, has_err_, errs_},
        [&](size_t slot) {
          const auto& value =
              slot < left.Count() ? left[slot] : (*right)[slot - left.Count()];
          return ScalarCell{.value = &value};
        }));
    return values_.back().Truthy();
  }
  return std::nullopt;
}

StatusOr<std::optional<bool>> BatchExpression::RowEvaluator::Match(
    const TileView& left, uint32_t lhs, const TileView& right, uint32_t rhs) {
  if (!binding_ || left.ColumnCount() + right.ColumnCount() < required_width_ ||
      lhs >= left.Size() || rhs >= right.Size())
    return std::nullopt;
  if (auto* bound = std::get_if<LambProjectionStage::Bound>(binding_)) {
    const uint32_t l = left.MapRow(lhs);
    const uint32_t r = right.MapRow(rhs);
    if ((l != kNullRowIndex && l >= left.PhysicalSize()) ||
        (r != kNullRowIndex && r >= right.PhysicalSize()))
      return Status::kInvalidArgument;
    RETURN_IF_FAIL(EvaluateStageLane(
        *bound, values_, meta_, {mask_active_, has_err_, errs_},
        [&](size_t slot) {
          if (slot < left.ColumnCount())
            return ScalarCell{.physical = l, .tile_col = &left.Col(slot)};
          return ScalarCell{.physical = r,
                            .tile_col = &right.Col(slot - left.ColumnCount())};
        }));
    return values_.back().Truthy();
  }
  return std::nullopt;
}

namespace {
StatusOr<ColumnVector> EvaluateBoundStage(
    const LambProjectionStage::Bound& bound, const TileView& input,
    const Schema& schema, bool* attempted, bool* ran_llvm_out,
    const JitInt64Kernels* override_kernel, JitCompileSink jit_sink) {
  *attempted = false;
  if (ran_llvm_out != nullptr) *ran_llvm_out = false;
  if (!bound.stage.program.outputs.empty()) return Status::kInvalidArgument;
  RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
  if (input.ColumnCount() != schema.ColumnCount() ||
      !TileSelectionInBounds(input)) {
    return Status::kInvalidArgument;
  }
  const uint32_t* rows = input.SelectionData();
  std::optional<LambStageArena> arena;
  if (bound.stage.program.NeedsArena()) arena.emplace();
  const JitInt64Kernels* base_kernel =
      override_kernel ? override_kernel
                      : (bound.kernel ? &*bound.kernel : nullptr);
  const bool has_numeric =
      base_kernel && HasNumericStageInput(bound.stage.program);
  std::vector<LambScalar::Input> views;
  std::vector<LambScalar::DecimalInput> decimals;
  if (base_kernel && !input.Empty() && input.Size() <= kDefaultVectorSize &&
      TileHasLayout(input, schema) &&
      BindStageInputs(input, bound.stage, views,
                      has_numeric ? &decimals : nullptr)) {
    if (!HasPackedDecimal(decimals)) decimals.clear();
    const JitInt64Kernels* active = nullptr;
    std::optional<JitInt64Kernels> local_kernel;
    if (override_kernel != nullptr) {
      active = override_kernel;
    } else if (decimals == bound.kernel_decimals) {
      active = &*bound.kernel;
    } else if (!platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT")) {
      auto compile = [&] {
        const std::span<const LambScalar::DecimalInput> frame(decimals);
        const LambScalar::DecimalInputs frames =
            decimals.empty() ? LambScalar::DecimalInputs{}
                             : LambScalar::DecimalInputs(&frame, 1);
        const StageProgram sp = BuildSinglePlannedStage(bound.stage);
        return JitInt64Kernels::CompileStage(bound.stage.program, nullptr,
                                             frames, &sp);
      };
      if (bound.decimal_kernels) {
        active =
            bound.decimal_kernels->GetOrCompile(decimals, compile, jit_sink);
      } else {
        local_kernel = compile();
        jit_sink.RecordIfFresh(local_kernel);
        if (local_kernel) active = &*local_kernel;
      }
    }
    if (active) {
      std::array<int64_t, kDefaultVectorSize> scratch;
      std::array<uint64_t, (kDefaultVectorSize + 63U) / 64U> nulls{};
      bool ran_llvm = false;
      auto count = active->RunStage(views.data(), bound.literals.data(), rows,
                                    input.Size(), scratch.data(), nulls.data(),
                                    nullptr, nullptr, nullptr,
                                    arena ? &*arena : nullptr, &ran_llvm);
      *attempted = true;
      if (ran_llvm_out != nullptr) *ran_llvm_out = ran_llvm;
      if (arena) RETURN_IF_FAIL(arena->GetStatus());
      if (count == input.Size()) {
        return StageResult(bound.stage.program.code.back().type, scratch.data(),
                           nulls.data(), count);
      }
      if (arena) arena->Reset();
    }
  }
  ColumnVector col(bound.stage.program.code.back().type, input.Size());
  RETURN_IF_FAIL(InterpretStageRows(bound, input, arena ? &*arena : nullptr,
                                    [&](size_t, std::span<const Value> values) {
                                      col.Append(values.back());
                                      return Status::kSuccess;
                                    }));
  return col;
}
}  // namespace

StatusOr<ColumnVector> LambProjectionStage::Bound::Evaluate(
    const TileView& input, const Schema& schema, bool* attempted,
    const JitInt64Kernels* override_kernel, JitCompileSink jit_sink) const {
  return EvaluateBoundStage(*this, input, schema, attempted, nullptr,
                            override_kernel, jit_sink);
}

namespace {
bool SchemasHaveCompatibleStageLayout(const Schema& a, const Schema& b) {
  if (a.ColumnCount() != b.ColumnCount()) return false;
  for (size_t i = 0; i < a.ColumnCount(); ++i) {
    const Column& ca = a.GetColumn(i);
    const Column& cb = b.GetColumn(i);
    if (ca.Type() != cb.Type() || ca.IsUnsigned() != cb.IsUnsigned() ||
        ca.IsBool() != cb.IsBool() || ca.IsVector() != cb.IsVector() ||
        ca.IntegerBits() != cb.IntegerBits() ||
        ca.GetCollation() != cb.GetCollation() ||
        ca.GetDeclaredNumericKind() != cb.GetDeclaredNumericKind() ||
        ca.NumericPrecision() != cb.NumericPrecision() ||
        ca.NumericScale() != cb.NumericScale() ||
        ca.HasNestedType() != cb.HasNestedType() ||
        (ca.HasNestedType() && ca.NestedColumns() != cb.NestedColumns())) {
      return false;
    }
  }
  return true;
}

struct TileCallConstSlot {
  int64_t i64{0};
  double f64{0.0};
  StringSlice slice{};
  TimestampValue ts{};
  IntervalValue iv{};
  Value val{};
};

[[nodiscard]] constexpr bool IsPlainInt64TileArg(
    const TileColView& col) noexcept {
  return col.encoding == TileColEncoding::kInt64 &&
         col.type == ValueType::kInt64 &&
         (col.flags & (kTileColFlagUnsigned | kTileColFlagBoolTag)) == 0U &&
         col.collation == 0U;
}

[[nodiscard]] constexpr bool IsUnsignedInt64TileArg(
    const TileColView& col) noexcept {
  return col.encoding == TileColEncoding::kInt64 &&
         col.type == ValueType::kInt64 &&
         ((col.flags & kTileColFlagUnsigned) != 0U || col.collation == 3U) &&
         (col.flags & kTileColFlagBoolTag) == 0U && col.collation != 4U;
}

[[nodiscard]] constexpr bool IsPlainDateTileArg(
    const TileColView& col) noexcept {
  return col.encoding == TileColEncoding::kInt64 &&
         col.type == ValueType::kDate;
}

[[nodiscard]] constexpr bool IsPlainDoubleTileArg(
    const TileColView& col) noexcept {
  return col.encoding == TileColEncoding::kDouble &&
         col.type == ValueType::kDouble;
}

[[nodiscard]] constexpr bool IsPlainTextTileArg(
    const TileColView& col) noexcept {
  return col.encoding == TileColEncoding::kStringSlice &&
         (col.type == ValueType::kBytes ||
          (col.type == ValueType::kVarChar && col.collation == 0U &&
           (col.flags & kTileColFlagJson) == 0U));
}

struct TypedTileOutSpec {
  ValueType logical_type{ValueType::kNull};
  TileColEncoding encoding{TileColEncoding::kValue};
  bool is_unsigned{false};
  uint8_t decimal_scale{kUnspecifiedDecimalScale};
};

// Matches the exact direct zero-boxing kernels in TryExecuteTypedBuiltinTile
// (expression/tile_builtin.cpp). Returns std::nullopt for any polymorphic,
// collated, JSON, NULL-constant, temporal-interval, or AST-fallback call.
[[nodiscard]] std::optional<TypedTileOutSpec> InferTypedBuiltinOutput(
    ScalarFunctionId id, std::span<const TileColView> args) noexcept {
  using enum ScalarFunctionId;
  if (DescribeTileBuiltin(id).kind != TileBuiltinKind::kDirect) {
    return std::nullopt;
  }
  const size_t arity = args.size();
  if (arity == 1U) {
    const TileColView& a0 = args[0];
    if (IsPlainInt64TileArg(a0)) {
      switch (id) {
        case kAbs:
        case kSign:
        case kBitCount:
        case kCeil:
        case kCeiling:
        case kFloor:
        case kRound:
        case kTrunc:
        case kTruncate:
        case kSafeNegate:
          return TypedTileOutSpec{ValueType::kInt64, TileColEncoding::kInt64};
        case kDateFromUnixDate:
          return TypedTileOutSpec{ValueType::kDate, TileColEncoding::kInt64};
        default:
          return std::nullopt;
      }
    }
    if (IsUnsignedInt64TileArg(a0)) {
      if (id == kAbs || id == kSafeNegate) {
        return TypedTileOutSpec{ValueType::kInt64, TileColEncoding::kInt64,
                                /*is_unsigned=*/true};
      }
      if (id == kSign || id == kBitCount) {
        return TypedTileOutSpec{ValueType::kInt64, TileColEncoding::kInt64};
      }
      return std::nullopt;
    }
    if (a0.encoding == TileColEncoding::kDecimal64 &&
        a0.type == ValueType::kNumeric &&
        a0.decimal_scale <= Numeric128::kMaxNumericScale &&
        (id == kAbs || id == kSafeNegate)) {
      return TypedTileOutSpec{ValueType::kNumeric, TileColEncoding::kDecimal64,
                              /*is_unsigned=*/false, a0.decimal_scale};
    }
    if (IsPlainDateTileArg(a0) && id == kUnixDate) {
      return TypedTileOutSpec{ValueType::kInt64, TileColEncoding::kInt64};
    }
    if (a0.encoding == TileColEncoding::kTimestamp &&
        a0.type == ValueType::kTimestamp &&
        (id == kUnixSeconds || id == kUnixMillis || id == kUnixMicros)) {
      return TypedTileOutSpec{ValueType::kInt64, TileColEncoding::kInt64};
    }
    if (a0.encoding == TileColEncoding::kTimestamp &&
        (a0.type == ValueType::kTimestamp || a0.type == ValueType::kDatetime)) {
      switch (id) {
        case kExtractYear:
        case kExtractMonth:
        case kExtractDay:
        case kExtractQuarter:
        case kExtractDayofyear:
        case kExtractDayofweek:
        case kExtractWeekday:
        case kExtractWeek:
        case kExtractIsoyear:
        case kExtractIsoweek:
        case kExtractHour:
        case kExtractMinute:
        case kExtractSecond:
        case kExtractMillisecond:
        case kExtractMicrosecond:
        case kExtractNanosecond:
          return TypedTileOutSpec{ValueType::kInt64, TileColEncoding::kInt64};
        case kExtractDate:
          return TypedTileOutSpec{ValueType::kDate, TileColEncoding::kInt64};
        case kExtractTime:
          return TypedTileOutSpec{ValueType::kTime, TileColEncoding::kInt64};
        default:
          return std::nullopt;
      }
    }
    if (a0.encoding == TileColEncoding::kInterval &&
        a0.type == ValueType::kInterval) {
      switch (id) {
        case kExtractYear:
        case kExtractMonth:
        case kExtractDay:
        case kExtractHour:
        case kExtractMinute:
        case kExtractSecond:
        case kExtractMillisecond:
        case kExtractMicrosecond:
        case kExtractNanosecond:
          return TypedTileOutSpec{ValueType::kInt64, TileColEncoding::kInt64};
        default:
          return std::nullopt;
      }
    }
    if (IsPlainDoubleTileArg(a0)) {
      if (id == kIsNan || id == kIsInf) {
        return TypedTileOutSpec{ValueType::kInt64, TileColEncoding::kInt64};
      }
      switch (id) {
        case kAbs:
        case kSign:
        case kCeil:
        case kCeiling:
        case kFloor:
        case kSafeNegate:
        case kCbrt:
        case kSin:
        case kCos:
        case kTan:
        case kAtan:
        case kTanh:
        case kRadians:
        case kDegrees:
        case kRound:
        case kTrunc:
        case kTruncate:
        case kSqrt:
        case kLn:
        case kLog:
        case kLog10:
        case kExp:
        case kCosh:
        case kSinh:
        case kAsin:
        case kAcos:
          return TypedTileOutSpec{ValueType::kDouble, TileColEncoding::kDouble};
        default:
          return std::nullopt;
      }
    }
    if (IsPlainTextTileArg(a0)) {
      switch (id) {
        case kByteLength:
        case kOctetLength:
        case kLength:
        case kCharLength:
        case kCharacterLength:
        case kAscii:
          return TypedTileOutSpec{ValueType::kInt64, TileColEncoding::kInt64};
        case kUpper:
        case kLower:
        case kTrim:
        case kLtrim:
        case kRtrim:
          return TypedTileOutSpec{a0.type, TileColEncoding::kStringSlice};
        default:
          return std::nullopt;
      }
    }
    return std::nullopt;
  }

  if (arity == 2U) {
    const TileColView& a0 = args[0];
    const TileColView& a1 = args[1];
    if (IsPlainInt64TileArg(a0) && IsPlainInt64TileArg(a1)) {
      switch (id) {
        case kDiv:
        case kMod:
        case kInternalBitAnd:
        case kInternalBitOr:
        case kInternalBitXor:
        case kInternalShiftLeft:
        case kInternalShiftRight:
        case kSafeAdd:
        case kSafeSubtract:
        case kSafeMultiply:
        case kRound:
        case kTrunc:
        case kTruncate:
          return TypedTileOutSpec{ValueType::kInt64, TileColEncoding::kInt64};
        default:
          return std::nullopt;
      }
    }
    if (IsUnsignedInt64TileArg(a0) && IsUnsignedInt64TileArg(a1)) {
      switch (id) {
        case kDiv:
        case kMod:
        case kSafeAdd:
        case kSafeSubtract:
        case kSafeMultiply:
        case kInternalBitAnd:
        case kInternalBitOr:
        case kInternalBitXor:
        case kInternalShiftLeft:
        case kInternalShiftRight:
          return TypedTileOutSpec{ValueType::kInt64, TileColEncoding::kInt64,
                                  /*is_unsigned=*/true};
        default:
          return std::nullopt;
      }
    }
    if (IsUnsignedInt64TileArg(a0) && IsPlainInt64TileArg(a1) &&
        (id == kInternalShiftLeft || id == kInternalShiftRight)) {
      return TypedTileOutSpec{ValueType::kInt64, TileColEncoding::kInt64,
                              /*is_unsigned=*/true};
    }
    if (IsPlainDoubleTileArg(a0) && IsPlainInt64TileArg(a1) &&
        (id == kRound || id == kTrunc || id == kTruncate)) {
      return TypedTileOutSpec{ValueType::kDouble, TileColEncoding::kDouble};
    }
    if (IsPlainDoubleTileArg(a0) && IsPlainDoubleTileArg(a1)) {
      switch (id) {
        case kIeeeDivide:
        case kSafeDivide:
        case kSafeAdd:
        case kSafeSubtract:
        case kSafeMultiply:
        case kPow:
        case kPower:
        case kAtan2:
          return TypedTileOutSpec{ValueType::kDouble, TileColEncoding::kDouble};
        default:
          return std::nullopt;
      }
    }
    if (IsPlainTextTileArg(a0) && IsPlainTextTileArg(a1) &&
        a0.type == a1.type) {
      const bool is_bytes = a0.type == ValueType::kBytes;
      if (id == kStartsWith || id == kEndsWith || id == kStrpos ||
          (id == kByteStrpos && is_bytes)) {
        return TypedTileOutSpec{ValueType::kInt64, TileColEncoding::kInt64};
      }
      if (id == kTrim || id == kLtrim || id == kRtrim) {
        return TypedTileOutSpec{a0.type, TileColEncoding::kStringSlice};
      }
    }
    if (IsPlainTextTileArg(a0) && IsPlainInt64TileArg(a1)) {
      const bool is_bytes = a0.type == ValueType::kBytes;
      if (id == kSubstr || id == kSubstring ||
          (id == kByteSubstr && is_bytes) || id == kLeft || id == kRight ||
          ((id == kByteLeft || id == kByteRight ||
            id == kInternalScalePartialSum) &&
           is_bytes) ||
          ((id == kUtf8Left || id == kUtf8Right) && !is_bytes)) {
        return TypedTileOutSpec{a0.type, TileColEncoding::kStringSlice};
      }
    }
    return std::nullopt;
  }

  if (arity == 3U && IsPlainTextTileArg(args[0]) &&
      IsPlainInt64TileArg(args[1]) && IsPlainInt64TileArg(args[2])) {
    const bool is_bytes = args[0].type == ValueType::kBytes;
    if (id == kSubstr || id == kSubstring || (id == kByteSubstr && is_bytes)) {
      return TypedTileOutSpec{args[0].type, TileColEncoding::kStringSlice};
    }
    return std::nullopt;
  }

  if ((id == kGreatest || id == kLeast) && arity >= 1U &&
      IsUnsignedInt64TileArg(args[0])) {
    bool all_u64 = true;
    for (size_t a = 1; a < arity; ++a) {
      if (!IsUnsignedInt64TileArg(args[a])) {
        all_u64 = false;
        break;
      }
    }
    if (all_u64) {
      return TypedTileOutSpec{ValueType::kInt64, TileColEncoding::kInt64,
                              /*is_unsigned=*/true};
    }
  }

  if (id == kConcat && arity >= 1U && IsPlainTextTileArg(args[0])) {
    const ValueType first_type = args[0].type;
    bool all_match = true;
    for (size_t a = 1; a < arity; ++a) {
      if (!IsPlainTextTileArg(args[a]) || args[a].type != first_type) {
        all_match = false;
        break;
      }
    }
    if (all_match) {
      return TypedTileOutSpec{first_type, TileColEncoding::kStringSlice};
    }
  }
  return std::nullopt;
}

[[nodiscard]] StatusOr<TileColView> BuildTypedConstTileColView(
    const Expression& arg, TileCallConstSlot* slot) {
  if (arg->Type() == TypeTag::kIntervalExp) {
    slot->iv = arg->AsIntervalExpression().GetIntervalValue();
    return TileColView{.data = &slot->iv,
                       .null_bitmap = nullptr,
                       .type = ValueType::kInterval,
                       .encoding = TileColEncoding::kInterval,
                       .flags = kTileColFlagConstant};
  }
  const Value& v = arg->AsConstantValue().GetValue();
  if (v.IsNull()) {
    return TileColView{.encoding = TileColEncoding::kNull,
                       .flags = kTileColFlagConstant};
  }
  switch (v.type) {
    case ValueType::kInt64: {
      slot->i64 = v.value.int_value;
      uint32_t flags = kTileColFlagConstant;
      uint8_t coll = 0U;
      if (v.Collation() == 4U) {
        flags |= kTileColFlagBoolTag;
        coll = 4U;
      } else if (v.IsUnsigned()) {
        flags |= kTileColFlagUnsigned;
        coll = 3U;
      }
      return TileColView{.data = &slot->i64,
                         .null_bitmap = nullptr,
                         .type = ValueType::kInt64,
                         .encoding = TileColEncoding::kInt64,
                         .collation = coll,
                         .flags = flags};
    }
    case ValueType::kDate:
      slot->i64 = v.AsDateDays();
      return TileColView{.data = &slot->i64,
                         .null_bitmap = nullptr,
                         .type = ValueType::kDate,
                         .encoding = TileColEncoding::kInt64,
                         .flags = kTileColFlagConstant};
    case ValueType::kTime:
      slot->i64 = v.AsTimeNanos();
      return TileColView{.data = &slot->i64,
                         .null_bitmap = nullptr,
                         .type = ValueType::kTime,
                         .encoding = TileColEncoding::kInt64,
                         .flags = kTileColFlagConstant};
    case ValueType::kDouble:
      slot->f64 = v.value.double_value;
      return TileColView{.data = &slot->f64,
                         .null_bitmap = nullptr,
                         .type = ValueType::kDouble,
                         .encoding = TileColEncoding::kDouble,
                         .flags = kTileColFlagConstant};
    case ValueType::kVarChar:
    case ValueType::kBytes: {
      const bool plain = !v.IsVector() && !v.IsJson() && v.Collation() == 0U;
      const std::string_view sv(v.value.varchar_value);
      if (plain && sv.size() <= UINT32_MAX) {
        slot->slice = sv.size() <= StringSlice::kInlineLimit
                          ? StringSlice::MakeInline(sv)
                          : StringSlice::MakePointer(
                                sv.data(), static_cast<uint32_t>(sv.size()));
        return TileColView{.data = &slot->slice,
                           .null_bitmap = nullptr,
                           .type = v.type,
                           .encoding = TileColEncoding::kStringSlice,
                           .flags = kTileColFlagConstant};
      }
      break;
    }
    case ValueType::kTimestamp:
    case ValueType::kDatetime:
      slot->ts =
          v.type == ValueType::kDatetime ? v.AsDatetime() : v.AsTimestamp();
      return TileColView{.data = &slot->ts,
                         .null_bitmap = nullptr,
                         .type = v.type,
                         .encoding = TileColEncoding::kTimestamp,
                         .flags = kTileColFlagConstant};
    case ValueType::kInterval:
      slot->iv = v.AsInterval();
      return TileColView{.data = &slot->iv,
                         .null_bitmap = nullptr,
                         .type = ValueType::kInterval,
                         .encoding = TileColEncoding::kInterval,
                         .flags = kTileColFlagConstant};
    default:
      break;
  }
  RETURN_IF_FAIL(
      RunAllocSafe([&]() { slot->val = v; }, "tile call const value alloc"));
  return TileColView{.data = &slot->val,
                     .null_bitmap = nullptr,
                     .type = slot->val.type,
                     .encoding = TileColEncoding::kValue,
                     .flags = kTileColFlagConstant};
}

[[nodiscard]] StatusOr<TileColView> BuildTypedColumnTileColView(
    const TileView& input, size_t col_slot, uint32_t n, QueryMemoryGrant* grant,
    std::optional<TileArena>& flat_arena,
    std::vector<std::vector<Value>>& boxed_cols) {
  const TileColumnView& src = input.Col(col_slot);
  if (src.IsAllNull() ||
      (src.encoding == TileEncoding::kConst && src.const_is_null)) {
    return TileColView{.encoding = TileColEncoding::kNull,
                       .flags = kTileColFlagConstant};
  }

  auto try_direct_encoding = [](const TileColumnView& col,
                                TileColEncoding* enc_out, uint8_t* scale_out,
                                uint8_t* coll_out,
                                uint32_t* flags_out) noexcept -> bool {
    if (col.is_heterogeneous || col.has_mixed_collation || col.is_json ||
        col.is_bool || col.encoding == TileEncoding::kRowRef ||
        col.phys_type.kind == PhysTypeKind::kBoxedValue) {
      return false;
    }
    if (col.logical_type == ValueType::kVarChar &&
        col.collation != Collation::kNone) {
      return false;
    }
    *scale_out = kUnspecifiedDecimalScale;
    *coll_out = 0U;
    *flags_out = kTileColFlagNone;
    switch (col.logical_type) {
      case ValueType::kInt64:
        if (col.phys_type.kind != PhysTypeKind::kI64 ||
            col.collation != Collation::kNone) {
          return false;
        }
        *enc_out = TileColEncoding::kInt64;
        if (col.IsUnsigned()) {
          *coll_out = 3U;
          *flags_out = kTileColFlagUnsigned;
        }
        return true;
      case ValueType::kDate:
      case ValueType::kTime:
        if (col.phys_type.kind != PhysTypeKind::kI64) return false;
        *enc_out = TileColEncoding::kInt64;
        return true;
      case ValueType::kDouble:
        if (col.phys_type.kind != PhysTypeKind::kF64) return false;
        *enc_out = TileColEncoding::kDouble;
        return true;
      case ValueType::kVarChar:
      case ValueType::kBytes:
        if (col.phys_type.kind != PhysTypeKind::kSlice16) return false;
        *enc_out = TileColEncoding::kStringSlice;
        return true;
      case ValueType::kTimestamp:
      case ValueType::kDatetime:
        if (col.phys_type.kind != PhysTypeKind::kTs128) return false;
        *enc_out = TileColEncoding::kTimestamp;
        return true;
      case ValueType::kInterval:
        if (col.phys_type.kind != PhysTypeKind::kInterval24) return false;
        *enc_out = TileColEncoding::kInterval;
        return true;
      case ValueType::kNumeric:
        if (col.phys_type.kind == PhysTypeKind::kDec64 &&
            col.Scale() <= Numeric128::kMaxNumericScale) {
          *enc_out = TileColEncoding::kDecimal64;
          *scale_out = col.Scale();
          return true;
        }
        if (col.phys_type.kind == PhysTypeKind::kDec128 &&
            col.Scale() <= Numeric128::kMaxNumericScale) {
          *enc_out = TileColEncoding::kDecimal128;
          *scale_out = col.Scale();
          return true;
        }
        if (col.phys_type.kind == PhysTypeKind::kI128) {
          const uint8_t s = col.Scale() == kUnspecifiedDecimalScale
                                ? uint8_t{0}
                                : col.Scale();
          if (s <= Numeric128::kMaxNumericScale) {
            *enc_out = TileColEncoding::kDecimal128;
            *scale_out = s;
            return true;
          }
          return false;
        }
        return false;
      default:
        return false;
    }
  };

  TileColEncoding enc = TileColEncoding::kValue;
  uint8_t dec_scale = kUnspecifiedDecimalScale;
  uint8_t coll = 0U;
  uint32_t flags = kTileColFlagNone;
  if (try_direct_encoding(src, &enc, &dec_scale, &coll, &flags)) {
    if (!input.HasSelection()) {
      if (src.encoding == TileEncoding::kConst) {
        return TileColView{.data = src.data,
                           .null_bitmap = nullptr,
                           .type = src.logical_type,
                           .encoding = enc,
                           .decimal_scale = dec_scale,
                           .collation = coll,
                           .flags = flags | kTileColFlagConstant};
      }
      if (src.encoding == TileEncoding::kFlat) {
        return TileColView{.data = src.data,
                           .null_bitmap = src.null_bm,
                           .type = src.logical_type,
                           .encoding = enc,
                           .decimal_scale = dec_scale,
                           .collation = coll,
                           .flags = flags};
      }
    }
    if (!flat_arena.has_value()) {
      flat_arena.emplace(grant, TileArenaBilling::kGrantOrGlobal);
    }
    ASSIGN_OR_RETURN(
        TileColumnView, flat,
        TileView::FlattenColumn(src, input.SelectionData(), n, *flat_arena,
                                /*copy_strings=*/false));
    if (flat.IsAllNull()) {
      return TileColView{.encoding = TileColEncoding::kNull,
                         .flags = kTileColFlagConstant};
    }
    return TileColView{.data = flat.data,
                       .null_bitmap = flat.null_bm,
                       .type = flat.logical_type,
                       .encoding = enc,
                       .decimal_scale = dec_scale,
                       .collation = coll,
                       .flags = flags};
  }

  std::vector<Value>* buf = nullptr;
  RETURN_IF_FAIL(RunAllocSafe(
      [&]() {
        buf = &boxed_cols.emplace_back();
        buf->reserve(n);
        for (uint32_t r = 0; r < n; ++r) {
          buf->push_back(input.ValueAt(col_slot, r));
        }
      },
      "tile call boxed column alloc failed"));
  return TileColView{.data = buf->data(),
                     .null_bitmap = nullptr,
                     .type = src.logical_type,
                     .encoding = TileColEncoding::kValue};
}
}  // namespace

bool ProjectOp::CanFuseFilter(const FilterOp& filter) const {
  return filter.compiled_->stage && filter.compiled_->estimate &&
         compiled_->fused_stage && compiled_->bound_count != 0 &&
         SchemasHaveCompatibleStageLayout(input_schema_, filter.input_schema_);
}

StatusOr<bool> ProjectOp::TryRunFusedStage(PipelineContext* ctx,
                                           const TileView& input,
                                           FilterOp& filter,
                                           TileArena& out_arena,
                                           TileView* output) {
  const size_t n = input.Size();
  if (!output || &input == output || !n || n > kDefaultVectorSize ||
      !CanFuseFilter(filter))
    return false;
  auto check = [&]() {
    return ctx ? ctx->CheckCancelled()
               : Transaction::CheckThreadStatementTimeout();
  };
  RETURN_IF_FAIL(check());

  // Only the path that publishes a batch may consume eligibility credit.
  const size_t before =
      filter.compiled_->flat.rows.load(std::memory_order_relaxed);
  const bool native =
      JitInt64Kernels::Available() &&
      R4bGate::WouldReach(before, n, filter.compiled_->threshold);
  bool ran_native = false;
  ASSIGN_OR_RETURN(
      bool, ran,
      TryRunStage(ctx, input, out_arena, output, &filter, native, &ran_native));
  if (!ran) return false;
  const size_t count = output->Size();
  if (filter.compiled_->threshold != SIZE_MAX &&
      before < filter.compiled_->threshold)
    filter.compiled_->flat.rows.fetch_add(n, std::memory_order_relaxed);
  filter.RecordBatch(n, count);
  if (!ran_native) return true;
  filter.compiled_->fused_batches.fetch_add(1, std::memory_order_relaxed);
  if (ctx) ctx->lamb_fused_jit_batches.fetch_add(1, std::memory_order_relaxed);
  return true;
}

// Worker-resident scratch owned by a single ProjectOp instance (never shared
// across CloneForWorker). Retained across batches only while opened in a stage
// and accounted under the active QueryMemoryGrant; released on stage end,
// spill/reclaim, grant switch, or destruction.
struct ProjectOp::StageScratch {
  struct Lane {
    std::array<int64_t, kDefaultVectorSize> values;
    std::array<uint64_t, (kDefaultVectorSize + 63U) / 64U> nulls;
  };
  QueryMemoryGrant::LocalBatchCache charge;
  std::weak_ptr<const QueryMemoryGrant::LifetimeAnchor> grant_token;
  std::unique_ptr<Lane[]> extra;
  size_t extra_cap{0};
  std::vector<LambScalar::Input> predicates;
  std::vector<LambScalar::Input> views;
  std::vector<LambScalar::Output> results;
  size_t charged_bytes{0};

  [[nodiscard]] bool SameGrant(const QueryMemoryGrant& grant) const noexcept {
    const auto token = grant.LifetimeToken();
    return !grant_token.owner_before(token) && !token.owner_before(grant_token);
  }

  void ClearBorrowed() noexcept {
    predicates.clear();
    views.clear();
    results.clear();
  }

  void Release() noexcept {
    extra.reset();
    extra_cap = 0;
    std::vector<LambScalar::Input>().swap(predicates);
    std::vector<LambScalar::Input>().swap(views);
    std::vector<LambScalar::Output>().swap(results);
    charged_bytes = 0;
    charge.ReleaseAll();
    grant_token.reset();
  }

  [[nodiscard]] bool Ensure(QueryMemoryGrant& grant, size_t maps,
                            size_t pred_slots, size_t view_slots,
                            size_t min_bytes) noexcept {
    if (!SameGrant(grant)) {
      Release();
      charge = QueryMemoryGrant::LocalBatchCache(&grant, 0);
      grant_token = grant.LifetimeToken();
    }
    const size_t need_extra = maps > 1 ? maps - 1 : 0;
    const size_t target_extra = std::max(extra_cap, need_extra);
    const size_t target_preds = std::max(predicates.capacity(), pred_slots);
    const size_t target_views = std::max(views.capacity(), view_slots);
    const size_t target_results = std::max(results.capacity(), maps);
    if (target_extra > SIZE_MAX / sizeof(Lane)) return false;
    size_t target_bytes = target_extra * sizeof(Lane);
    if (target_preds > (SIZE_MAX - target_bytes) / sizeof(LambScalar::Input))
      return false;
    target_bytes += target_preds * sizeof(LambScalar::Input);
    if (target_views > (SIZE_MAX - target_bytes) / sizeof(LambScalar::Input))
      return false;
    target_bytes += target_views * sizeof(LambScalar::Input);
    if (target_results > (SIZE_MAX - target_bytes) / sizeof(LambScalar::Output))
      return false;
    target_bytes += target_results * sizeof(LambScalar::Output);
    target_bytes = std::max(target_bytes, min_bytes);
    size_t reserved_delta = 0;
    if (target_bytes > charged_bytes) {
      reserved_delta = target_bytes - charged_bytes;
      if (!charge.Reserve(reserved_delta)) return false;
    }
    try {
      if (need_extra > extra_cap) {
        extra = std::make_unique_for_overwrite<Lane[]>(need_extra);
        extra_cap = need_extra;
      }
      predicates.reserve(pred_slots);
      views.reserve(view_slots);
      results.reserve(maps);
    } catch (const std::bad_alloc&) {
      Release();
      return false;
    }
    charged_bytes += reserved_delta;
    ClearBorrowed();
    return true;
  }
};

StatusOr<bool> ProjectOp::TryRunStageTierC0(PipelineContext* ctx,
                                            const TileView& input,
                                            TileArena& out_arena,
                                            TileView* output, FilterOp* filter,
                                            bool* stop_fallback) {
  if (stop_fallback != nullptr) *stop_fallback = false;
  if (!output || &input == output) return false;
  const size_t n = input.Size();
  if (!n || n > kDefaultVectorSize || !TileHasLayout(input, input_schema_)) {
    return false;
  }
  if (input.HasSelection() &&
      std::ranges::any_of(input.Selection(), [&](uint32_t i) {
        return i == kNullRowIndex || i >= input.PhysicalSize();
      })) {
    return false;
  }
  const auto* filter_stage = filter ? &*filter->compiled_->stage : nullptr;
  const auto& projection = *compiled_;
  const size_t maps = projection.bound_count;
  if (maps == 0) return false;

  std::vector<const LambScalar*> programs;
  std::vector<TierC0FrameBinding> frames;
  RETURN_IF_FAIL(RunAllocSafe(
      [&]() {
        const size_t prog_cap = projection.dag ? 1U : maps;
        programs.reserve(prog_cap);
        frames.reserve((filter_stage ? 1U : 0U) + prog_cap);
        if (filter_stage) {
          frames.push_back(TierC0FrameBinding{
              .input_slots = filter_stage->stage.inputs,
              .literals = filter_stage->literals.data(),
          });
        }
        if (projection.dag) {
          programs.push_back(&projection.dag->stage.program);
          frames.push_back(TierC0FrameBinding{
              .input_slots = projection.dag->stage.inputs,
              .literals = projection.dag->literals.data(),
          });
        } else {
          for (const auto& binding : projection.outputs) {
            if (const auto* item =
                    std::get_if<LambProjectionStage::Bound>(&binding)) {
              programs.push_back(&item->stage.program);
              frames.push_back(TierC0FrameBinding{
                  .input_slots = item->stage.inputs,
                  .literals = item->literals.data(),
              });
            }
          }
        }
      },
      "tier c0 stage frame alloc failed"));
  if (programs.empty()) return false;

  const LambScalar* filter_prog =
      filter_stage ? &filter_stage->stage.program : nullptr;
  std::optional<QueryMemoryGrant::LocalBatchCache> c0_charge;
  if (ctx != nullptr) {
    if (filter_stage != nullptr && ctx->grant.SpillRequested()) {
      if (stop_fallback != nullptr) *stop_fallback = true;
      return false;
    }
    size_t max_insts = filter_prog != nullptr ? filter_prog->code.size() : 0U;
    for (const LambScalar* p : programs) {
      max_insts = std::max(max_insts, p->code.size());
    }
    const size_t lane_cap = std::min<size_t>(n, 64U);
    const size_t bytes_per_inst = sizeof(int64_t) * 4U + lane_cap * 16U;
    if (max_insts > SIZE_MAX / bytes_per_inst) {
      if (stop_fallback != nullptr) *stop_fallback = true;
      return false;
    }
    const size_t est_bytes = std::max<size_t>(lane_cap * sizeof(int64_t),
                                              max_insts * bytes_per_inst);
    c0_charge.emplace(&ctx->grant, 0);
    if (!c0_charge->Reserve(est_bytes)) {
      if (stop_fallback != nullptr) *stop_fallback = true;
      return false;
    }
  }
  StageProgram fallback_sp;
  const StageProgram* sp_ptr = nullptr;
  if (filter_stage != nullptr) {
    RETURN_IF_FAIL(RunAllocSafe(
        [&]() {
          fallback_sp = BuildPlannedStage(
              filter_prog, programs, {}, {}, {},
              FilterSelectivityEstimate(filter->compiled_->estimate));
        },
        "tier c0 fused stage plan alloc failed"));
    sp_ptr = &fallback_sp;
  } else if (!projection.stage_program.ops.empty() &&
             projection.stage_program.ValidFor(nullptr, programs)) {
    sp_ptr = &projection.stage_program;
  } else {
    RETURN_IF_FAIL(RunAllocSafe(
        [&]() { fallback_sp = StageProgram::Build(nullptr, programs); },
        "tier c0 stage plan alloc failed"));
    sp_ptr = &fallback_sp;
  }

  const TileArena::Watermark out_mark = out_arena.Mark();
  bool out_committed = false;
  const ScopeExit rollback_out([&]() noexcept {
    if (!out_committed) out_arena.Rewind(out_mark);
  });

  const TierC0Options opts{
      .dop = ctx ? ctx->permitted_dop : 1U,
      .grant_bytes = ctx ? ctx->OperatorBudgetBytes() : 0U,
      .eval_ctx = ActiveThreadEvaluationContext(),
  };
  TierC0Result c0_result;
  const Status c0_st = ExecuteStageTierC0(*sp_ptr, filter_prog, programs, input,
                                          frames, out_arena, &c0_result, opts);
  if (!c0_st.ok()) {
    if (c0_st.GetCode() == StatusCode::kQueryCanceled) {
      return c0_st;
    }
    if (c0_result.error_row < n) {
      if (stop_fallback != nullptr) *stop_fallback = true;
      return false;
    }
    if (c0_st.GetCode() == StatusCode::kInvalidArgument ||
        c0_st.GetCode() == StatusCode::kNotImplemented ||
        c0_st.GetCode() == StatusCode::kMemoryLimitExceeded) {
      return false;
    }
    return c0_st;
  }
  if (c0_result.tile.ColumnCount() != maps) {
    return false;
  }
  const uint32_t count_u32 = filter_stage != nullptr ? c0_result.selected_count
                                                     : static_cast<uint32_t>(n);
  if (c0_result.tile.Size() != count_u32 || count_u32 > n) {
    return false;
  }
  if (filter_stage != nullptr && count_u32 > 0 &&
      c0_result.selected_rows == nullptr) {
    return false;
  }

  std::array<uint32_t, kDefaultVectorSize> physical;
  const bool need_physical =
      (filter_stage != nullptr || input.HasSelection()) && count_u32 > 0;
  if (need_physical) {
    for (uint32_t i = 0; i < count_u32; ++i) {
      const uint32_t lr =
          filter_stage != nullptr ? c0_result.selected_rows[i] : i;
      if (lr >= n) return Status::kInvalidArgument;
      physical[i] = input.MapRow(lr);
    }
  }

  std::vector<TileColumnView> cols;
  RETURN_IF_FAIL(
      RunAllocSafe([&]() { cols.reserve(projection.outputs.size()); },
                   "tier c0 output cols alloc failed"));
  bool keep_input_pins = false;
  size_t c0_idx = 0;
  for (const auto& binding : projection.outputs) {
    if (const auto* slot = std::get_if<size_t>(&binding)) {
      if (*slot >= input.ColumnCount() ||
          input.Col(*slot).phys_rows != input.PhysicalSize()) {
        return false;
      }
      const TileColumnView& src = input.Col(*slot);
      if (filter_stage == nullptr && !input.HasSelection()) {
        if (ctx != nullptr && count_u32 > 0U &&
            src.encoding != TileEncoding::kFlat) {
          ctx->c12_encoded_transfer_cols.fetch_add(1,
                                                   std::memory_order_relaxed);
        }
        cols.push_back(src);
        keep_input_pins = true;
        continue;
      }
      ASSIGN_OR_RETURN(TileColumnView, flat,
                       GatherPassthroughColumn(src, physical.data(), count_u32,
                                               out_arena, ctx));
      cols.push_back(flat);
      keep_input_pins = true;
    } else {
      cols.push_back(c0_result.tile.Col(c0_idx++));
    }
  }

  const RowPosition* out_pos = nullptr;
  if (input.HasPositions() && count_u32 > 0) {
    if (filter_stage == nullptr && !input.HasSelection()) {
      out_pos = input.Positions();
      keep_input_pins = true;
    } else {
      ASSIGN_OR_RETURN(
          RowPosition*, pos,
          out_arena.AllocTypedPadded<RowPosition>(count_u32, false));
      for (uint32_t i = 0; i < count_u32; ++i) {
        const uint32_t lr =
            filter_stage != nullptr ? c0_result.selected_rows[i] : i;
        pos[i] = input.PositionAt(lr);
      }
      out_pos = pos;
    }
  }

  const Status check_st =
      ctx ? ctx->CheckCancelled() : Transaction::CheckThreadStatementTimeout();
  RETURN_IF_FAIL(check_st);

  TileView batch;
  const Status build_st = RunAllocSafe(
      [&]() {
        batch.SetColumns(count_u32, std::move(cols));
        if (out_pos != nullptr) {
          batch.SetPositions(out_pos);
        }
        for (const BufferPin& pin : c0_result.tile.Pins()) {
          batch.AddPin(pin);
        }
        if (keep_input_pins) {
          for (const BufferPin& pin : input.Pins()) {
            batch.AddPin(pin);
          }
        }
      },
      "tier c0 output tile alloc failed");
  if (!build_st.ok()) {
    return build_st;
  }
  out_committed = true;
  *output = std::move(batch);
  return true;
}

StatusOr<bool> ProjectOp::TryRunStage(PipelineContext* ctx,
                                      const TileView& input,
                                      TileArena& out_arena, TileView* output,
                                      FilterOp* filter, bool native,
                                      bool* ran_native) {
  if (ran_native) *ran_native = false;
  const size_t n = input.Size();
  if (!n || n > kDefaultVectorSize || !TileHasLayout(input, input_schema_))
    return false;
  const auto check = [&]() {
    return ctx ? ctx->CheckCancelled()
               : Transaction::CheckThreadStatementTimeout();
  };
  const auto* stage = filter ? &*filter->compiled_->stage : nullptr;
  const auto& projection = *compiled_;
  const auto maps = projection.bound_count;
  using Scratch = StageScratch::Lane;
  bool needs_arena = stage && stage->stage.program.NeedsArena();
  bool has_numeric = stage && HasNumericStageInput(stage->stage.program);
  const size_t pred_slots = stage ? stage->stage.inputs.size() : 0;
  size_t slots = pred_slots;
  if (projection.dag) {
    if (projection.dag->stage.inputs.size() > SIZE_MAX - slots) return false;
    slots += projection.dag->stage.inputs.size();
    needs_arena |= projection.dag->stage.program.NeedsArena();
    has_numeric |= HasNumericStageInput(projection.dag->stage.program);
  }
  for (const auto& binding : projection.outputs) {
    if (auto item = std::get_if<LambProjectionStage::Bound>(&binding)) {
      if (item->stage.inputs.size() > SIZE_MAX - slots) return false;
      slots += item->stage.inputs.size();
      needs_arena |= item->stage.program.NeedsArena();
      has_numeric |= HasNumericStageInput(item->stage.program);
    } else if (const auto* slot = std::get_if<size_t>(&binding);
               slot && (*slot >= input.ColumnCount() ||
                        input.Col(*slot).phys_rows != input.PhysicalSize())) {
      return false;
    }
  }
  // Canonical flat DecimalInput tuple (empty when all kNone) and per-frame
  // spans (filter first when present, then each projection frame). Collected
  // before R4b lookup without allocating for non-NUMERIC stages.
  std::vector<LambScalar::DecimalInput> flat_decimals;
  std::vector<std::span<const LambScalar::DecimalInput>> decimal_frames;
  std::vector<LambScalar::DecimalInput> out_decimals;
  std::vector<LambScalar::DecimalInput> decimal_cache_key;
  if (has_numeric) {
    std::vector<std::pair<size_t, size_t>> ranges;
    flat_decimals.reserve(slots);
    ranges.reserve((stage ? 1 : 0) + (projection.dag ? 1 : maps));
    bool has_packed = false;
    auto collect = [&](const LambProjectionStage::Item& item) {
      const size_t begin = flat_decimals.size();
      if (!AppendTileStageDecimals(input, item, flat_decimals, &has_packed))
        return false;
      ranges.emplace_back(begin, flat_decimals.size() - begin);
      return true;
    };
    if (stage && !collect(stage->stage)) return false;
    if (projection.dag) {
      if (!collect(projection.dag->stage)) return false;
    } else {
      for (const auto& binding : projection.outputs)
        if (auto* item = std::get_if<LambProjectionStage::Bound>(&binding))
          if (!collect(item->stage)) return false;
    }
    if (has_packed) {
      decimal_frames.reserve(ranges.size());
      for (const auto& [begin, len] : ranges)
        decimal_frames.emplace_back(flat_decimals.data() + begin, len);
      const size_t p_off = stage ? 1U : 0U;
      out_decimals.assign(maps, LambScalar::DecimalInput{});
      bool has_dec64_out = false;
      size_t mi = 0;
      for (const auto& binding : projection.outputs) {
        if (std::holds_alternative<size_t>(binding)) continue;
        const auto& item = projection.dag
                               ? *projection.dag
                               : std::get<LambProjectionStage::Bound>(binding);
        const size_t rid =
            projection.dag ? std::get<SharedCompiledProject::Root>(binding).id
                           : item.stage.program.code.size() - 1U;
        const auto fdec = decimal_frames[p_off + (projection.dag ? 0U : mi)];
        if (const auto sc = JitInt64Kernels::InferDec64OutputScale(
                item.stage.program, rid, fdec, item.literals.words);
            sc && *sc <= Numeric128::kMaxNumericScale) {
          out_decimals[mi] = {DecimalLayout::kDec64, *sc};
          has_dec64_out = true;
        }
        ++mi;
      }
      if (!has_dec64_out) out_decimals.clear();
      decimal_cache_key.reserve(
          flat_decimals.size() +
          (out_decimals.empty() ? 0U : 1U + out_decimals.size()));
      decimal_cache_key.assign(flat_decimals.begin(), flat_decimals.end());
      if (!out_decimals.empty()) {
        decimal_cache_key.push_back(
            LambScalar::DecimalInput{DecimalLayout::kNone, 0xFEU});
        decimal_cache_key.insert(decimal_cache_key.end(), out_decimals.begin(),
                                 out_decimals.end());
      }
    } else {
      flat_decimals.clear();
    }
  }
  // Workers share the standalone kernel. An adjacent filter owns its
  // fused binding and may be paired with a different projection on replay.
  auto bind = [&](auto&& consume) {
    std::vector<const LambScalar*> programs;
    std::vector<std::span<const size_t>> columns;
    if (stage) columns.emplace_back(stage->stage.inputs);
    auto append = [&](const LambProjectionStage::Item& item) {
      programs.push_back(&item.program);
      if (stage) columns.emplace_back(item.inputs);
    };
    if (projection.dag)
      append(projection.dag->stage);
    else
      for (const auto& binding : projection.outputs)
        if (auto* item = std::get_if<LambProjectionStage::Bound>(&binding))
          append(item->stage);
    return consume(programs, columns);
  };
  const bool allow_compile = native;
  std::optional<jit_detail::ScopedThreadJitCompileSink> compile_scope;
  if (ctx != nullptr &&
      !jit_detail::ScopedThreadJitCompileSink::HasActiveSink()) {
    compile_scope.emplace(&ctx->jit_compile_ns, &ctx->jit_compiles);
  }
  const JitCompileSink sink = ctx ? ctx->JitSink() : JitCompileSink{};
  auto lookup_wide = [&] {
    return bind([&](const auto& programs, const auto& columns) {
      const StageProgram* sp = projection.stage_program.ops.empty()
                                   ? nullptr
                                   : &projection.stage_program;
      return JitInt64Kernels::LookupStage(programs, nullptr, columns,
                                          decimal_frames, sp, nullptr, {},
                                          out_decimals);
    });
  };
  // R4b: promote a fused filter-project pair or standalone wide projection
  // immediately when its compiled stage is already resident in the JIT cache,
  // without compiling or blocking.
  if (!native && filter && stage && JitInt64Kernels::Available() &&
      filter->compiled_->threshold != SIZE_MAX) {
    if (filter->fused_project_.lock() == compiled_ &&
        filter->fused_decimals_ == decimal_cache_key) {
      if (filter->fused_ || filter->fused_guarded_) native = true;
    } else if (filter->fused_lookup_project_.lock() != compiled_ ||
               filter->fused_lookup_decimals_ != decimal_cache_key) {
      filter->fused_lookup_project_ = compiled_;
      filter->fused_lookup_decimals_ = decimal_cache_key;
      if (!platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT")) {
        if (decimal_cache_key.empty() && !input.Empty()) {
          std::vector<const LambProjectionStage::Bound*> fused_frames;
          fused_frames.push_back(stage);
          if (projection.dag) {
            fused_frames.push_back(&*projection.dag);
          } else {
            for (const auto& b : projection.outputs) {
              if (auto* it = std::get_if<LambProjectionStage::Bound>(&b)) {
                fused_frames.push_back(it);
              }
            }
          }
          const size_t nf = fused_frames.size();
          std::vector<std::vector<ZoneMap>> zms(nf);
          std::vector<std::vector<Guard<const ZoneMap*>>> g_zms(nf);
          std::vector<GuardedStageKernel::FrameGuardSpec> specs(nf);
          std::vector<StageInputGuards> frame_guards(nf);
          bool any_unlocked = false;
          for (size_t fi = 0; fi < nf; ++fi) {
            bool unlocked = false;
            (void)CollectFrameInputGuards(
                input, *fused_frames[fi], /*is_selection=*/fi == 0, &zms[fi],
                &g_zms[fi], &specs[fi], &frame_guards[fi], &unlocked);
            any_unlocked |= unlocked;
          }
          if (any_unlocked) {
            auto gcached = bind([&](const auto& programs, const auto& columns) {
              const auto fused_sp = BuildPlannedStage(
                  &stage->stage.program, programs, {}, {}, {},
                  FilterSelectivityEstimate(filter->compiled_->estimate));
              return JitInt64Kernels::LookupStage(
                  programs, &stage->stage.program, columns, decimal_frames,
                  &fused_sp, nullptr, frame_guards);
            });
            if (gcached) {
              filter->fused_guarded_.emplace(MultiFrameGuardedKernel{
                  std::move(specs), std::move(*gcached)});
              filter->fused_project_ = compiled_;
              filter->fused_decimals_ = decimal_cache_key;
              native = true;
            }
          }
        }
        if (!native) {
          auto cached = bind([&](const auto& programs, const auto& columns) {
            const auto fused_sp = BuildPlannedStage(
                &stage->stage.program, programs, {}, {}, {},
                FilterSelectivityEstimate(filter->compiled_->estimate));
            return JitInt64Kernels::LookupStage(
                programs, &stage->stage.program, columns, decimal_frames,
                &fused_sp, nullptr, {}, out_decimals);
          });
          if (cached) {
            filter->fused_ = std::move(cached);
            filter->fused_project_ = compiled_;
            filter->fused_decimals_ = decimal_cache_key;
            native = true;
          }
        }
      }
    }
  } else if (!native && !filter && JitInt64Kernels::Available() &&
             projection.threshold != SIZE_MAX) {
    auto no_compile = []() -> std::optional<JitInt64Kernels> {
      return std::nullopt;
    };
    if (decimal_cache_key.empty()) {
      native = R4bGate::ResolveWithDecision(false, projection.wide_slot, n,
                                            projection.threshold, lookup_wide,
                                            no_compile) != nullptr;
    } else {
      std::call_once(projection.init_wide_decimal, [&] {
        projection.wide_decimal_kernels =
            std::make_unique<LambDecimalKernelCache>();
      });
      if (auto* slot =
              projection.wide_decimal_kernels->FindOrClaim(decimal_cache_key)) {
        native =
            R4bGate::ResolveWithDecision(false, *slot, n, projection.threshold,
                                         lookup_wide, no_compile) != nullptr;
      }
    }
  }
  // C3/C4: Try compiled encoded-domain `JitEncodedStage` for standalone
  // fixed-width projections over Const/Dict/Rle/ForBp BEFORE Tier C0 fallback
  // (flat `native` only promotes on flat batches).
  if (!filter && !projection.dag && !has_numeric && n > 0 &&
      n <= kDefaultVectorSize && projection.threshold != SIZE_MAX &&
      !platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT") &&
      StageEvalEnabled() && JitInt64Kernels::Available()) {
    bool any_col_encoded = false;
    for (size_t ci = 0; ci < input.ColumnCount(); ++ci) {
      if (input.Col(ci).encoding != TileEncoding::kFlat) {
        any_col_encoded = true;
        break;
      }
    }
    if (any_col_encoded) {
      std::vector<StageProgram::EncodedReadSpec> enc_specs;
      std::vector<EncodedColRuntime> enc_cols;
      bool any_item_encoded = false;
      bool enc_ok = true;
      for (const auto& ob : projection.outputs) {
        if (std::holds_alternative<size_t>(ob)) continue;
        const auto& bitem = std::get<LambProjectionStage::Bound>(ob);
        bool item_enc = false;
        if (!TryBindEncodedStageInputs(input, bitem.stage, &enc_specs,
                                       &enc_cols, &item_enc)) {
          enc_ok = false;
          break;
        }
        any_item_encoded = any_item_encoded || item_enc;
      }
      if (enc_ok && any_item_encoded) {
        const TileArena::Watermark emark = out_arena.Mark();
        std::vector<TileColumnView> out_cols;
        out_cols.reserve(projection.outputs.size());
        bool keep_pins = false;
        uint64_t enc_c12_preserved = 0;
        const bool has_zm = TileHasZoneMaps(input);
        for (size_t oi = 0; oi < projection.outputs.size(); ++oi) {
          const auto& ob = projection.outputs[oi];
          if (const auto* slot = std::get_if<size_t>(&ob)) {
            if (*slot >= input.ColumnCount() ||
                input.Col(*slot).phys_rows != input.PhysicalSize()) {
              enc_ok = false;
              break;
            }
            const TileColumnView& src = input.Col(*slot);
            if (!input.HasSelection()) {
              if (n > 0U && src.encoding != TileEncoding::kFlat) {
                ++enc_c12_preserved;
              }
              out_cols.push_back(src);
              keep_pins = true;
            } else {
              std::array<uint32_t, kDefaultVectorSize> phys;
              for (size_t r = 0; r < n; ++r) {
                phys[r] = input.MapRow(static_cast<uint32_t>(r));
              }
              auto flat_or = GatherPassthroughColumn(
                  src, phys.data(), static_cast<uint32_t>(n), out_arena, ctx,
                  &enc_c12_preserved);
              if (!flat_or.HasValue()) {
                enc_ok = false;
                break;
              }
              out_cols.push_back(flat_or.Value());
              keep_pins = true;
            }
            continue;
          }
          const auto& bitem = std::get<LambProjectionStage::Bound>(ob);
          bool item_enc = false;
          if (!TryBindEncodedStageInputs(input, bitem.stage, &enc_specs,
                                         &enc_cols, &item_enc)) {
            enc_ok = false;
            break;
          }
          std::vector<ZoneMap> zms;
          std::vector<Guard<const ZoneMap*>> g_zms;
          const bool has_guard_src =
              has_zm || TileHasGuardCandidate(input, bitem);
          const auto [ej, ej_below] = ResolveEncodedStage(
              projection.output_encoded_jit[oi], bitem.stage.program, enc_specs,
              /*is_filter=*/false, allow_compile, /*observe_rows=*/false,
              /*row_counter=*/nullptr, n, projection.threshold, ctx,
              has_guard_src,
              [&](const GuardedStageKernel::FrameGuardSpec& spec) {
                return BatchSatisfiesSlotBounds(
                    input, bitem.stage.inputs, bitem.literals.words,
                    spec.bounds, spec.frame_literals, spec.not_null);
              },
              [&](StageInputGuards* out_guards,
                  GuardedStageKernel::FrameGuardSpec* out_spec_buf,
                  const GuardedStageKernel::FrameGuardSpec** out_spec)
                  -> const StageInputGuards* {
                if (!TryCollectUnlockedEncodedGuards(input, bitem,
                                                     /*is_selection=*/false,
                                                     &zms, &g_zms, out_spec_buf,
                                                     out_guards)) {
                  return nullptr;
                }
                *out_spec = out_spec_buf;
                return out_guards;
              });
          (void)ej_below;
          if (!ej) {
            enc_ok = false;
            break;
          }
          const ValueType vt = bitem.stage.program.code.back().type;
          const PhysType pt = PhysType::FromLogical(vt);
          auto w_or = TileColumnWriter::BeginFlat(
              out_arena, vt, pt, static_cast<uint32_t>(n),
              /*may_have_nulls=*/true,
              TileColumnWriter::Options{.zero_null_bitmap = true});
          if (!w_or.HasValue()) {
            enc_ok = false;
            break;
          }
          TileColumnWriter writer = std::move(w_or.Value());
          size_t out_n = 0;
          if (!ej->Run(enc_cols, bitem.literals.data(), input.SelectionData(),
                       n, nullptr, writer.DataAs<uint64_t>(),
                       writer.NullBitmap(), &out_n) ||
              out_n != n) {
            enc_ok = false;
            break;
          }
          uint32_t nc = 0;
          const uint64_t* nbm = writer.NullBitmap();
          const size_t words = (n + 63U) / 64U;
          for (size_t wi = 0; wi < words; ++wi) {
            nc += static_cast<uint32_t>(std::popcount(nbm[wi]));
          }
          out_cols.push_back(writer.Commit(static_cast<uint32_t>(n), nc));
        }
        if (enc_ok) {
          if (ctx != nullptr && enc_c12_preserved > 0U) {
            ctx->c12_encoded_transfer_cols.fetch_add(enc_c12_preserved,
                                                     std::memory_order_relaxed);
          }
          TileView batch;
          batch.SetColumns(static_cast<uint32_t>(n), std::move(out_cols));
          if (input.HasPositions()) {
            if (!input.HasSelection()) {
              batch.SetPositions(input.Positions());
              keep_pins = true;
            } else {
              auto pos_or = out_arena.AllocTypedPadded<RowPosition>(n, false);
              if (pos_or.HasValue()) {
                RowPosition* dst_p = pos_or.Value();
                for (size_t r = 0; r < n; ++r) {
                  dst_p[r] = input.PositionAt(static_cast<uint32_t>(r));
                }
                batch.SetPositions(dst_p);
              } else {
                enc_ok = false;
              }
            }
          }
          if (enc_ok) {
            if (keep_pins) {
              for (const BufferPin& pin : input.Pins()) batch.AddPin(pin);
            }
            *output = std::move(batch);
            if (ctx) {
              ctx->lamb_project_jit_batches.fetch_add(
                  1, std::memory_order_relaxed);
              ctx->lamb_encoded_jit_batches.fetch_add(
                  1, std::memory_order_relaxed);
            }
            return true;
          }
        }
        out_arena.Rewind(emark);
      }
    }
  }
  if (!native) {
    bool stop_fallback = false;
    ASSIGN_OR_RETURN(bool, c0_ran,
                     TryRunStageTierC0(ctx, input, out_arena, output, filter,
                                       &stop_fallback));
    if (c0_ran) return true;
    if (stop_fallback || !ctx || !stage) return false;
  }
  if (ctx && ctx->grant.SpillRequested()) ReleaseScratch();
  const size_t view_slots = slots - pred_slots;
  // The fixed single-result scratch fits on the stack. For wider maps (or
  // interpreted fused pairs) reserve the full working set under the grant
  // before allocating or invoking LLVM, reusing it across batches while open.
  const bool needs_charge = !native || maps > 1;
  bool use_resident = false;
  auto ensure_resident = [&](size_t min_bytes) -> bool {
    if (!stage_scratch_) {
      try {
        stage_scratch_ = std::make_unique<StageScratch>();
      } catch (const std::bad_alloc&) {
        return false;
      }
    }
    return stage_scratch_->Ensure(ctx->grant, maps, pred_slots, view_slots,
                                  min_bytes);
  };
  if (needs_charge) {
    constexpr size_t per_map = sizeof(Scratch) + sizeof(LambScalar::Output) +
                               sizeof(const LambScalar*);
    if (!ctx || ctx->grant.SpillRequested() || maps > SIZE_MAX / per_map ||
        slots > (SIZE_MAX - maps * per_map) / sizeof(LambScalar::Input))
      return false;
    const size_t min_bytes = maps * per_map + slots * sizeof(LambScalar::Input);
    if (!ensure_resident(min_bytes)) return false;
    use_resident = true;
  } else if (opened_ && ctx && !ctx->grant.SpillRequested()) {
    use_resident = ensure_resident(0);
  }
  std::vector<LambScalar::DecimalInput> bound_decimals;
  if (has_numeric) bound_decimals.reserve(slots);
  auto* decimals_out = has_numeric ? &bound_decimals : nullptr;
  const ScopeExit release_scratch([&]() noexcept {
    if (!use_resident || !stage_scratch_) return;
    stage_scratch_->ClearBorrowed();
    if (!opened_ || !ctx || ctx->grant.SpillRequested()) {
      stage_scratch_->Release();
    }
  });
  std::vector<LambScalar::Input> local_predicates, local_views;
  std::vector<LambScalar::Output> local_results;
  auto& predicates =
      use_resident ? stage_scratch_->predicates : local_predicates;
  auto& views = use_resident ? stage_scratch_->views : local_views;
  auto& results = use_resident ? stage_scratch_->results : local_results;
  if (stage) {
    if (!BindStageInputs(input, stage->stage, predicates, decimals_out)) {
      if (native) {
        return TryRunStageTierC0(ctx, input, out_arena, output, filter);
      }
      return false;
    }
  }
  // Repeated physical indices are distinct logical rows, in selection order.
  if (input.HasSelection() &&
      std::ranges::any_of(input.Selection(), [&](uint32_t i) {
        return i == kNullRowIndex || i >= input.PhysicalSize();
      }))
    return false;
  Scratch first;
  Scratch* extra = use_resident ? stage_scratch_->extra.get() : nullptr;
  if (!use_resident) {
    results.reserve(maps);
    views.reserve(
        view_slots);  // Output descriptors borrow slices until RunStage ends.
  }
  for (const auto& binding : projection.outputs) {
    if (std::holds_alternative<size_t>(binding)) continue;
    const auto* item = projection.dag
                           ? (results.empty() ? &*projection.dag : nullptr)
                           : &std::get<LambProjectionStage::Bound>(binding);
    const auto base = views.size();
    if (item && !BindStageInputs(input, item->stage, views, decimals_out)) {
      if (native) {
        return TryRunStageTierC0(ctx, input, out_arena, output, filter);
      }
      return false;
    }
    auto& scratch = results.empty() ? first : extra[results.size() - 1];
    results.push_back(
        {item && views.size() != base ? views.data() + base : nullptr,
         item ? item->literals.data() : nullptr, scratch.values.data(),
         scratch.nulls.data()});
  }
  if (has_numeric) {
    if (!HasPackedDecimal(bound_decimals)) bound_decimals.clear();
    if (bound_decimals != flat_decimals) return false;
  }
  auto compile = [&] {
    return bind([&](const auto& programs, const auto& columns) {
      if (stage) {
        const auto fused_sp = BuildPlannedStage(
            &stage->stage.program, programs, {}, {}, {},
            FilterSelectivityEstimate(filter->compiled_->estimate));
        return JitInt64Kernels::CompileStage(programs, &stage->stage.program,
                                             columns, decimal_frames, &fused_sp,
                                             nullptr, {}, out_decimals);
      }
      const StageProgram* sp = projection.stage_program.ops.empty()
                                   ? nullptr
                                   : &projection.stage_program;
      return JitInt64Kernels::CompileStage(programs, nullptr, columns,
                                           decimal_frames, sp, nullptr, {},
                                           out_decimals);
    });
  };
  const auto binding_output_type =
      [&](const SharedCompiledProject::Output& binding) noexcept -> ValueType {
    return projection.dag
               ? projection.dag->stage.program
                     .code[std::get<SharedCompiledProject::Root>(binding).id]
                     .type
               : std::get<LambProjectionStage::Bound>(binding)
                     .stage.program.code.back()
                     .type;
  };
  std::array<uint32_t, kDefaultVectorSize> logical, physical;
  std::optional<LambStageArena> arena;
  const TileArena::Watermark out_mark = out_arena.Mark();
  bool out_committed = false;
  const ScopeExit rollback_out([&]() noexcept {
    if (!out_committed) out_arena.Rewind(out_mark);
  });
  std::vector<TileColumnWriter> direct_writers;
  std::vector<uint8_t> is_direct;
  uint64_t count = 0;
  bool ran_llvm = false;
  if (!native) {
    std::vector<const LambProjectionStage::Bound*> maps_to_run;
    if (projection.dag)
      maps_to_run.push_back(&*projection.dag);
    else
      for (const auto& binding : projection.outputs)
        if (auto* item = std::get_if<LambProjectionStage::Bound>(&binding))
          maps_to_run.push_back(item);
    // Charge the lane values, control tables, and definition links before
    // building them. Release them at the end of this interpreted call.
    QueryMemoryGrant::LocalBatchCache interp_charge(&ctx->grant, 0);
    auto reserve = [&](const LambScalar& program) {
      constexpr size_t per_definition =
          sizeof(Value) + sizeof(LambScalar::InstMeta) + 2 * sizeof(uint8_t) +
          sizeof(Status) + sizeof(uint32_t) +
          sizeof(LambScalar::Dominance::Alias);
      return program.code.size() <= SIZE_MAX / per_definition &&
             interp_charge.Reserve(program.code.size() * per_definition);
    };
    if (!reserve(stage->stage.program)) return false;
    for (auto* map : maps_to_run)
      if (!reserve(map->stage.program)) return false;
    auto links = bind([&](const auto& programs, const auto& columns) {
      return stage->stage.program.LinkPassingRows(programs, columns);
    });
    if (!links || links->aliases.empty()) return false;
    if (std::ranges::any_of(maps_to_run, [](const auto* map) {
          return map->stage.program.BorrowsOutput();
        }))
      arena.emplace(&ctx->grant);
    auto interpreted =
        InterpretPassingRows(input, *stage, maps_to_run, *links, results,
                             logical, ctx->grant, arena ? &*arena : nullptr);
    if (!interpreted.HasValue()) {
      if (BatchExpression::MustAbort(interpreted.GetStatus()))
        return interpreted.GetStatus();
      return false;
    }
    count = interpreted.Value();
  } else {
    const JitInt64Kernels* kernel = nullptr;
    if (filter) {
      std::vector<const LambProjectionStage::Bound*> fused_frames;
      std::vector<std::span<const size_t>> fused_inputs;
      std::vector<std::span<const int64_t>> fused_lits;
      if (decimal_cache_key.empty() && ((allow_compile && !input.Empty()) ||
                                        filter->fused_guarded_.has_value())) {
        fused_frames.push_back(stage);
        if (projection.dag) {
          fused_frames.push_back(&*projection.dag);
        } else {
          for (const auto& b : projection.outputs) {
            if (auto* it = std::get_if<LambProjectionStage::Bound>(&b)) {
              fused_frames.push_back(it);
            }
          }
        }
        fused_inputs.reserve(fused_frames.size());
        fused_lits.reserve(fused_frames.size());
        for (const auto* f : fused_frames) {
          fused_inputs.push_back(f->stage.inputs);
          fused_lits.push_back(f->literals.words);
        }
      }
      if (allow_compile && (filter->fused_project_.lock() != compiled_ ||
                            filter->fused_decimals_ != decimal_cache_key)) {
        filter->fused_.reset();
        filter->fused_guarded_.reset();
        if (!platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT")) {
          bool built_guarded = false;
          if (!fused_frames.empty()) {
            const size_t nf = fused_frames.size();
            std::vector<std::vector<ZoneMap>> zms(nf);
            std::vector<std::vector<Guard<const ZoneMap*>>> g_zms(nf);
            std::vector<GuardedStageKernel::FrameGuardSpec> specs(nf);
            std::vector<StageInputGuards> frame_guards(nf);
            bool any_unlocked = false;
            for (size_t fi = 0; fi < nf; ++fi) {
              bool unlocked = false;
              (void)CollectFrameInputGuards(
                  input, *fused_frames[fi], /*is_selection=*/fi == 0, &zms[fi],
                  &g_zms[fi], &specs[fi], &frame_guards[fi], &unlocked);
              any_unlocked |= unlocked;
            }
            if (any_unlocked) {
              auto gk = bind([&](const auto& programs, const auto& columns) {
                const auto fused_sp = BuildPlannedStage(
                    &stage->stage.program, programs, {}, {}, {},
                    FilterSelectivityEstimate(filter->compiled_->estimate));
                return JitInt64Kernels::CompileStage(
                    programs, &stage->stage.program, columns, decimal_frames,
                    &fused_sp, nullptr, frame_guards);
              });
              if (gk) {
                sink.RecordIfFresh(gk);
                filter->fused_guarded_.emplace(
                    MultiFrameGuardedKernel{std::move(specs), std::move(*gk)});
                built_guarded = true;
              }
            }
          }
          if (!built_guarded) {
            filter->fused_ = compile();
            sink.RecordIfFresh(filter->fused_);
          }
        }
        filter->fused_project_ = compiled_;
        filter->fused_decimals_ = decimal_cache_key;
      }
      if (filter->fused_guarded_ && !fused_frames.empty() &&
          BatchSatisfiesFrameGuards(input, fused_inputs, fused_lits,
                                    filter->fused_guarded_->frames)) {
        kernel = &filter->fused_guarded_->kernel;
      } else {
        if (!filter->fused_ && allow_compile &&
            !platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT")) {
          filter->fused_ = compile();
          sink.RecordIfFresh(filter->fused_);
        }
        kernel = filter->fused_ ? &*filter->fused_ : nullptr;
      }
    } else if (decimal_cache_key.empty()) {
      const LambProjectionStage::Bound* single =
          projection.dag ? &*projection.dag
                         : (maps == 1)
              ? [&]() -> const LambProjectionStage::Bound* {
        for (const auto& b : projection.outputs)
          if (auto* it = std::get_if<LambProjectionStage::Bound>(&b)) return it;
        return nullptr;
      }()
          : nullptr;
      if (single && allow_compile) {
        std::call_once(projection.init_guarded, [&] {
          const StageProgram* sp = projection.stage_program.ops.empty()
                                       ? nullptr
                                       : &projection.stage_program;
          TryBuildGuardedStage(input, *single, sp, /*is_selection=*/false,
                               /*compile_on_miss=*/true, sink,
                               &projection.guarded_stage);
        });
        if (projection.guarded_stage &&
            BatchSatisfiesGuardedStage(input, single->stage.inputs,
                                       single->literals.words,
                                       *projection.guarded_stage)) {
          kernel = &projection.guarded_stage->kernel;
        }
      }
      if (!kernel) {
        kernel = R4bGate::ResolveWithDecision(
            allow_compile, projection.wide_slot, n, projection.threshold,
            lookup_wide, compile, sink);
      }
    } else {
      std::call_once(projection.init_wide_decimal, [&] {
        projection.wide_decimal_kernels =
            std::make_unique<LambDecimalKernelCache>();
      });
      if (auto* slot =
              projection.wide_decimal_kernels->FindOrClaim(decimal_cache_key)) {
        kernel = R4bGate::ResolveWithDecision(allow_compile, *slot, n,
                                              projection.threshold, lookup_wide,
                                              compile, sink);
      }
    }
    if (!kernel) {
      ASSIGN_OR_RETURN(
          bool, c0_ran,
          TryRunStageTierC0(ctx, input, out_arena, output, filter));
      if (c0_ran) out_committed = true;
      return c0_ran;
    }
    RETURN_IF_FAIL(check());
    if (needs_arena) {
      if (ctx)
        arena.emplace(&ctx->grant);
      else
        arena.emplace();
    }
    direct_writers.resize(maps);
    is_direct.assign(maps, 0);
    size_t direct_idx = 0;
    const auto n_u32 = static_cast<uint32_t>(n);
    for (const auto& binding : projection.outputs) {
      if (std::holds_alternative<size_t>(binding)) continue;
      const ValueType type = binding_output_type(binding);
      const bool dec64_direct =
          type == ValueType::kNumeric && direct_idx < out_decimals.size() &&
          out_decimals[direct_idx].layout == DecimalLayout::kDec64;
      if (SupportsDirectStageWrite(type) || dec64_direct) {
        TileColumnWriter::Options opts;
        opts.zero_null_bitmap = true;
        const PhysType phys =
            dec64_direct ? PhysType{.kind = PhysTypeKind::kDec64,
                                    .scale = out_decimals[direct_idx].scale}
                         : PhysType::FromLogical(type);
        ASSIGN_OR_RETURN(
            TileColumnWriter, writer,
            TileColumnWriter::BeginFlat(out_arena, type, phys, n_u32,
                                        /*may_have_nulls=*/true, opts));
        results[direct_idx].values = writer.DataAs<int64_t>();
        results[direct_idx].nulls = writer.NullBitmap();
        direct_writers[direct_idx] = std::move(writer);
        is_direct[direct_idx] = 1;
      }
      ++direct_idx;
    }
    count = kernel->RunStage(
        results, input.SelectionData(), n, predicates.data(),
        stage ? stage->literals.data() : nullptr,
        stage ? logical.data() : nullptr, arena ? &*arena : nullptr, &ran_llvm);
    if (arena) RETURN_IF_FAIL(arena->GetStatus());
  }
  if (!filter && ctx && ran_llvm)
    ctx->lamb_project_jit_batches.fetch_add(1, std::memory_order_relaxed);
  RETURN_IF_FAIL(check());
  if (count > n) return false;  // Includes the checked overflow sentinel.
  if (ran_native) *ran_native = ran_llvm;
  const auto count_u32 = static_cast<uint32_t>(count);
  for (uint32_t i = 0; i < count_u32; ++i) {
    if (!filter) logical[i] = i;
    if (logical[i] >= n) return Status::kInvalidArgument;
    physical[i] = input.MapRow(logical[i]);
  }

  std::vector<TileColumnView> cols;
  cols.reserve(projection.outputs.size());
  bool keep_input_pins = false;
  size_t index = 0;
  for (const auto& binding : projection.outputs) {
    if (const auto* slot = std::get_if<size_t>(&binding)) {
      const TileColumnView& src = input.Col(*slot);
      if (!filter && !input.HasSelection()) {
        if (ctx != nullptr && count_u32 > 0U &&
            src.encoding != TileEncoding::kFlat) {
          ctx->c12_encoded_transfer_cols.fetch_add(1,
                                                   std::memory_order_relaxed);
        }
        cols.push_back(src);
        keep_input_pins = true;
        continue;
      }
      ASSIGN_OR_RETURN(TileColumnView, flat,
                       GatherPassthroughColumn(src, physical.data(), count_u32,
                                               out_arena, ctx));
      cols.push_back(flat);
      keep_input_pins = true;
    } else if (index < direct_writers.size() && is_direct[index]) {
      cols.push_back(direct_writers[index++].Commit(count_u32));
    } else {
      const auto& result = results[index++];
      const auto type = binding_output_type(binding);
      ASSIGN_OR_RETURN(TileColumnView, col,
                       StageResultTile(type, result.values, result.nulls,
                                       count_u32, out_arena));
      cols.push_back(col);
    }
  }
  const RowPosition* out_pos = nullptr;
  if (input.HasPositions() && count_u32 > 0) {
    if (!filter && !input.HasSelection()) {
      out_pos = input.Positions();
      keep_input_pins = true;
    } else {
      ASSIGN_OR_RETURN(
          RowPosition*, pos,
          out_arena.AllocTypedPadded<RowPosition>(count_u32, false));
      for (uint32_t i = 0; i < count_u32; ++i) {
        pos[i] = input.PositionAt(logical[i]);
      }
      out_pos = pos;
    }
  }
  RETURN_IF_FAIL(check());
  TileView batch;
  batch.SetColumns(count_u32, std::move(cols));
  if (TileHasZoneMaps(input) && count_u32 > 0) {
    std::vector<size_t> col_map(projection.outputs.size(), SIZE_MAX);
    bool any_pass = false;
    for (size_t i = 0; i < projection.outputs.size(); ++i) {
      if (const auto* slot = std::get_if<size_t>(&projection.outputs[i])) {
        col_map[i] = *slot;
        any_pass = true;
      }
    }
    if (any_pass) {
      RETURN_IF_FAIL(
          PreserveMonotoneZoneMaps(input, col_map, out_arena, &batch));
    }
  }
  if (out_pos != nullptr) {
    batch.SetPositions(out_pos);
  }
  if (keep_input_pins) {
    for (const BufferPin& pin : input.Pins()) {
      batch.AddPin(pin);
    }
  }
  *output = std::move(batch);
  out_committed = true;
  return true;
}

Status FilterOp::EvaluateSelection(PipelineContext* ctx,
                                   const TileView& input) {
  const auto& filter = *compiled_->stage;
  const StageProgram* sp = compiled_->stage_program.ops.empty()
                               ? nullptr
                               : &compiled_->stage_program;
  const JitInt64Kernels* guarded_kernel = nullptr;
  std::optional<GuardedStageKernel> hit_guarded;
  const bool guarded_enabled =
      compiled_->threshold != SIZE_MAX && compiled_->stage_jit_enabled &&
      compiled_->guard_cap != StageGuardCapability::kNone &&
      JitInt64Kernels::Available() && !input.Empty() &&
      input.ColumnCount() == input_schema_.ColumnCount() &&
      TileHasLayout(input, input_schema_) &&
      !HasNumericStageInput(filter.stage.program);
  if (guarded_enabled) {
    const bool allow_guarded_compile =
        compiled_->flat.rows.load(std::memory_order_relaxed) + input.Size() >=
        compiled_->threshold;
    const JitCompileSink sink = ctx ? ctx->JitSink() : JitCompileSink{};
    if (allow_guarded_compile) {
      std::call_once(compiled_->init_guarded, [&] {
        TryBuildGuardedStage(input, filter, sp, /*is_selection=*/true,
                             /*compile_on_miss=*/true, sink,
                             &compiled_->guarded_stage);
        compiled_->guarded_ready.store(compiled_->guarded_stage.has_value(),
                                       std::memory_order_release);
      });
      if (compiled_->guarded_ready.load(std::memory_order_acquire) &&
          BatchSatisfiesGuardedStage(input, filter.stage.inputs,
                                     filter.literals.words,
                                     *compiled_->guarded_stage)) {
        guarded_kernel = &compiled_->guarded_stage->kernel;
      }
    } else if (compiled_->guarded_ready.load(std::memory_order_acquire) &&
               BatchSatisfiesGuardedStage(input, filter.stage.inputs,
                                          filter.literals.words,
                                          *compiled_->guarded_stage)) {
      guarded_kernel = &compiled_->guarded_stage->kernel;
    } else if (!compiled_->guarded_lookup_done.exchange(
                   true, std::memory_order_relaxed)) {
      TryBuildGuardedStage(input, filter, sp, /*is_selection=*/true,
                           /*compile_on_miss=*/false, sink, &hit_guarded);
      if (hit_guarded) {
        std::call_once(compiled_->init_guarded, [&] {
          compiled_->guarded_stage = std::move(hit_guarded);
          compiled_->guarded_ready.store(true, std::memory_order_release);
        });
        if (compiled_->guarded_ready.load(std::memory_order_acquire) &&
            BatchSatisfiesGuardedStage(input, filter.stage.inputs,
                                       filter.literals.words,
                                       *compiled_->guarded_stage)) {
          guarded_kernel = &compiled_->guarded_stage->kernel;
        }
      }
    }
  }
  bool ran_native = false;
  const auto selected = SelectStageRows(
      ctx, input, input_schema_, filter, compiled_->flat, compiled_->threshold,
      selection_vector_, sp, guarded_kernel, &ran_native);
  if (selected.HasValue()) {
    if (selected.Value() && ran_native)
      compiled_->direct_batches.fetch_add(1, std::memory_order_relaxed);
    return Status::kSuccess;
  }
  // A rejecting WHERE sibling can suppress an earlier arithmetic error.
  if (BatchExpression::MustAbort(selected.GetStatus()) ||
      filter.stage.program.code.back().op != BinaryOperation::kAnd)
    return selected.GetStatus();
  if (!selection_)
    selection_ =
        std::make_unique<Selection>(predicate_, input_schema_, nullptr);
  if (!fallback_scratch_)
    fallback_scratch_ = std::make_unique<ExecutorChunkScratch>();
  ASSIGN_OR_RETURN(std::span<const uint32_t>, rows,
                   EvalSelectionOnTile(*selection_, input, input_schema_,
                                       fallback_scratch_.get()));
  selection_vector_.assign(rows.begin(), rows.end());
  return Status::kSuccess;
}

// Both consumers take logical positions. Only SetSelection needs to compose
// them with a previous selection, and only after all lanes have succeeded.
StatusOr<std::span<const uint32_t>> FilterOp::SelectBatch(PipelineContext* ctx,
                                                          const TileView& input,
                                                          bool* all_pass) {
  *all_pass = false;
  std::span<const uint32_t> rows;
  if (input.Empty() || compiled_->always_false) return rows;
  const bool matching = input.ColumnCount() == input_schema_.ColumnCount();
  if (matching && compiled_->always_true) {
    *all_pass = true;
    return rows;
  }
  if (matching && compiled_->stage) {
    RETURN_IF_FAIL(EvaluateSelection(ctx, input));
    rows = selection_vector_;
  } else if (matching && compiled_->s9_enabled && !input.Empty() &&
             input.Size() <= kDefaultVectorSize &&
             TileHasLayout(input, input_schema_) &&
             (!compiled_->has_query ||
              ActiveThreadEvaluationContext() != nullptr)) {
    // S9: two-level Word64 short-circuit (coarse skip when rhs_word == 0,
    // inner cttz lane iteration) preserving strict 3VL (AND: TRUE/NULL, OR:
    // FALSE/NULL) and exact first-error order.
    const auto& binary = predicate_->AsBinaryExpression();
    const uint32_t n = input.Size();
    const JitCompileSink sink = ctx ? ctx->JitSink() : JitCompileSink{};
    const bool reached = R4bGate::ObserveRows(compiled_->s9_lhs_jit.rows, n,
                                              compiled_->threshold);
    const JitInt64Kernels* lhs_kernel = ResolveBoundStageKernel(
        *compiled_->s9_lhs_stage, input, input_schema_, compiled_->s9_lhs_jit,
        reached, compiled_->threshold, sink);
    bool attempted = false;
    bool ran_llvm = false;
    auto left =
        EvaluateBoundStage(*compiled_->s9_lhs_stage, input, input_schema_,
                           &attempted, &ran_llvm, lhs_kernel, sink);
    if (ran_llvm && ctx != nullptr) {
      ctx->lamb_select_jit_batches.fetch_add(1, std::memory_order_relaxed);
    }
    const size_t n_words = (static_cast<size_t>(n) + 63U) / 64U;
    alignas(64) std::array<uint64_t, kDefaultVectorSize / 64U> rhs_words{};
    alignas(64) std::array<uint64_t, kDefaultVectorSize / 64U> lhs_true_words{};
    bool valid = left.HasValue() && left.Value().Size() == n;
    for (uint32_t i = 0; valid && i < n; ++i) {
      const Value lv = left.Value().ValueAt(i);
      const auto active = NeedsBooleanRight(compiled_->s9_op, lv);
      valid = active.HasValue();
      if (valid) {
        const uint64_t bit = uint64_t{1} << (i & 63U);
        if (active.Value()) rhs_words[i >> 6U] |= bit;
        if (!lv.IsNull() && lv.Truthy()) lhs_true_words[i >> 6U] |= bit;
      }
    }
    if (valid) {
      selection_vector_.clear();
      const bool is_or = compiled_->s9_op == BinaryOperation::kOr;
      uint64_t skipped_words = 0;
      for (size_t w = 0; w < n_words; ++w) {
        const uint32_t base = static_cast<uint32_t>(w * 64U);
        const uint64_t need = rhs_words[w];
        uint64_t keep = is_or ? (lhs_true_words[w] & ~need) : 0ULL;
        if (need == 0ULL) {
          ++skipped_words;
        } else {
          uint64_t m = need;
          while (m != 0ULL) {
            const uint32_t b = static_cast<uint32_t>(std::countr_zero(m));
            m &= m - 1ULL;
            const uint32_t i = base + b;
            RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
            ASSIGN_OR_RETURN(
                Value, right,
                binary.Right()->TryEvaluate(input.RowAt(i), input_schema_));
            ASSIGN_OR_RETURN(Value, value,
                             TryEvaluateBinary(compiled_->s9_op,
                                               left.Value().ValueAt(i), right));
            if (!value.IsNull() && value.Truthy()) {
              keep |= (uint64_t{1} << b);
            }
          }
        }
        while (keep != 0ULL) {
          const uint32_t b = static_cast<uint32_t>(std::countr_zero(keep));
          keep &= keep - 1ULL;
          selection_vector_.push_back(base + b);
        }
      }
      if (ctx != nullptr) {
        ctx->s9_short_circuit_batches.fetch_add(1, std::memory_order_relaxed);
        if (skipped_words > 0U) {
          ctx->s9_short_circuit_words_skipped.fetch_add(
              skipped_words, std::memory_order_relaxed);
        }
      }
      rows = selection_vector_;
    } else {
      if (!selection_)
        selection_ =
            std::make_unique<Selection>(predicate_, input_schema_, nullptr);
      if (!fallback_scratch_)
        fallback_scratch_ = std::make_unique<ExecutorChunkScratch>();
      ASSIGN_OR_RETURN(std::span<const uint32_t>, selected,
                       EvalSelectionOnTile(*selection_, input, input_schema_,
                                           fallback_scratch_.get()));
      rows = selected;
    }
  } else {
    if (!selection_)
      selection_ =
          std::make_unique<Selection>(predicate_, input_schema_, nullptr);
    if (!fallback_scratch_)
      fallback_scratch_ = std::make_unique<ExecutorChunkScratch>();
    const auto skipped = selection_->SkippedBatches();
    const auto jit = selection_->JitBatches();
    ASSIGN_OR_RETURN(std::span<const uint32_t>, selected,
                     EvalSelectionOnTile(*selection_, input, input_schema_,
                                         fallback_scratch_.get()));
    rows = selected;
    if (selection_->SkippedBatches() != skipped)
      compiled_->skipped_batches.fetch_add(1, std::memory_order_relaxed);
    if (selection_->JitBatches() != jit)
      compiled_->fallback_jit_batches.fetch_add(selection_->JitBatches() - jit,
                                                std::memory_order_relaxed);
  }
  *all_pass = matching && rows.size() == input.Size();
  return rows;
}

void FilterOp::RecordBatch(size_t input, size_t output) {
  if (!input) return;
  if (!output) ++empty_batches_;
  if (output == input) ++all_pass_batches_;
  compiled_->input_rows.fetch_add(input, std::memory_order_relaxed);
  compiled_->output_rows.fetch_add(output, std::memory_order_relaxed);
}

// Read after workers join. A missing filter or unvisited input is not zero.
std::optional<FilterOp::Observation> FilterOp::ObservedRows() const {
  if (!compiled_->estimate) return {};
  const bool complete =
      compiled_->input_drained.load(std::memory_order_acquire);
  const auto input = compiled_->input_rows.load(std::memory_order_relaxed);
  if (!input) return {};
  return Observation{*compiled_->estimate, input,
                     compiled_->output_rows.load(std::memory_order_relaxed),
                     complete};
}

Status FilterOp::ProcessTileInPlaceSelection(PipelineContext* ctx,
                                             TileArena& arena, TileView* tile,
                                             bool* /*exhausted*/,
                                             bool* handled) {
  *handled = false;
  if (!tile->Empty() && !compiled_->always_false &&
      tile->ColumnCount() != input_schema_.ColumnCount())
    return Status::kSuccess;
  const uint32_t n = tile->Size();
  bool all_pass = false;
  ASSIGN_OR_RETURN(std::span<const uint32_t>, rows,
                   SelectBatch(ctx, *tile, &all_pass));
  if (!all_pass && n) {
    if (rows.empty()) {
      tile->SetEmptySelection();
    } else {
      // Allocate the composed selection in `arena` so `*tile` never borrows
      // `selection_vector_` across operator destruction or reuse.
      ASSIGN_OR_RETURN(uint32_t*, sel,
                       arena.AllocTypedPadded<uint32_t>(rows.size(), false));
      if (tile->HasSelection()) {
        const uint32_t* previous = tile->SelectionData();
        for (size_t i = 0; i < rows.size(); ++i) sel[i] = previous[rows[i]];
      } else {
        std::memcpy(sel, rows.data(), rows.size() * sizeof(uint32_t));
      }
      tile->SetSelection(sel, static_cast<uint32_t>(rows.size()));
    }
  }
  *handled = true;
  RecordBatch(n, tile->Size());
  return Status::kSuccess;
}

Status FilterOp::ProcessTile(PipelineContext* ctx, const TileView& input,
                             TileArena& arena, TileView* output,
                             bool* exhausted) {
  bool passed_through = false;
  RETURN_IF_FAIL(ProcessTilePassThrough(ctx, input, arena, output, exhausted,
                                        &passed_through));
  if (passed_through) {
    *output = input;
  }
  return Status::kSuccess;
}

Status FilterOp::ProcessTilePassThrough(PipelineContext* ctx,
                                        const TileView& input, TileArena& arena,
                                        TileView* output, bool* /*exhausted*/,
                                        bool* passed_through) {
  output->Reset();
  ASSIGN_OR_RETURN(std::span<const uint32_t>, rows,
                   SelectBatch(ctx, input, passed_through));
  if (!*passed_through && !rows.empty()) {
    RETURN_IF_FAIL(
        GatherPreservingEncodingInto(input, rows, arena, output, {}, ctx));
    RETURN_IF_FAIL(PreserveMonotoneZoneMaps(input, {}, arena, output));
  }
  RecordBatch(input.Size(), *passed_through ? input.Size() : output->Size());
  return Status::kSuccess;
}

void FilterOp::DumpExplain(std::ostream& out, int indent) const {
  Selection::DumpHeader(
      out, indent, true, predicate_,
      compiled_->input_rows.load(std::memory_order_relaxed),
      compiled_->output_rows.load(std::memory_order_relaxed),
      compiled_->skipped_batches.load(std::memory_order_relaxed),
      DirectJitBatches() + FusedJitBatches() +
          compiled_->fallback_jit_batches.load(std::memory_order_relaxed));
  out << "\n";
  if (auto facts = ObservedRows()) {
    const auto& e = facts->estimate;
    out << std::string(static_cast<size_t>(std::max(0, indent)), ' ')
        << "  lamb_filter=" << e.origin.region << "." << e.origin.operation
        << " observation=" << (facts->complete ? "complete" : "partial")
        << " input_rows=" << facts->input << " output_rows=" << facts->output;
    if (e.input) out << " estimated_input_rows=" << *e.input;
    if (e.output) out << " estimated_output_rows=" << *e.output;
    // A prefix may be biased. Compare only drained input with a whole-input
    // estimate. Subtract unsigned magnitudes so zero and large counts work.
    if (facts->complete) {
      auto delta = [&](const char* label, uint64_t actual, uint64_t estimate) {
        out << label;
        if (actual < estimate)
          out << '-' << (estimate - actual);
        else
          out << (actual - estimate);
      };
      if (e.input) delta(" input_rows_delta=", facts->input, *e.input);
      if (e.output) delta(" output_rows_delta=", facts->output, *e.output);
    }
    out << "\n";
  }
  if (const auto batches = FusedJitBatches())
    out << std::string(static_cast<size_t>(std::max(0, indent)), ' ')
        << "  lamb_fused_jit_batches=" << batches << "\n";
  if (const auto batches = DirectJitBatches())
    out << std::string(static_cast<size_t>(std::max(0, indent)), ' ')
        << "  lamb_select_jit_batches=" << batches << "\n";
}

ProjectOp::ProjectOp(std::vector<NamedExpression> expressions,
                     Schema input_schema,
                     std::shared_ptr<const LambProjectionStage> stage)
    : expressions_(std::move(expressions)),
      input_schema_(std::move(input_schema)) {
  auto compiled = std::make_shared<SharedCompiledProject>();
  compiled->threshold = platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT")
                            ? SIZE_MAX
                            : JitDefaultThresholdRows();
  compiled->has_query =
      std::ranges::any_of(expressions_, [](const NamedExpression& named) {
        return ExprContainsQuery(named.expression);
      });
  if (stage && stage->masked_call && compiled->has_query &&
      expressions_.size() == 1 && StageEvalEnabled()) {
    const auto& expr = expressions_.front().expression;
    if (LambProjectionStage::MatchCall(expr, input_schema_) ==
        stage->masked_call) {
      compiled->call_guard = BatchExpression::Bind(
          expr->AsBinaryExpression().Left(), input_schema_, 0);
    }
  }
  for (const NamedExpression& named : expressions_) {
    if (!named.expression || named.expression->Type() != TypeTag::kColumnValue)
      continue;
    const int slot =
        input_schema_.Offset(named.expression->AsColumnValue().GetColumnName());
    if (slot >= 0) compiled->direct_cols.push_back(static_cast<size_t>(slot));
  }
  const size_t direct = compiled->direct_cols.size();
  if (direct && direct == expressions_.size()) {
    compiled->is_direct = true;
  } else {
    compiled->direct_cols.clear();
    if (StageEvalEnabled()) {
      auto& outputs = compiled->outputs;
      outputs.reserve(expressions_.size());
      bool matches =
          stage && stage->OutputCount() == expressions_.size() - direct;
      for (size_t i = 0; i < expressions_.size(); ++i) {
        const auto& expr = expressions_[i].expression;
        if (expr && expr->Type() == TypeTag::kColumnValue) {
          int slot =
              input_schema_.Offset(expr->AsColumnValue().GetColumnName());
          if (slot >= 0) {
            outputs.emplace_back(static_cast<size_t>(slot));
            continue;
          }
        }
        auto binding = BatchExpression::Bind(expr, input_schema_, i);
        if (auto* bound = std::get_if<LambProjectionStage::Bound>(&binding)) {
          matches = matches && stage->OutputSlot(compiled->bound_count) == i &&
                    (!stage->result_slots.empty() ||
                     stage->items[compiled->bound_count] == bound->stage);
          outputs.emplace_back(std::move(*bound));
          ++compiled->bound_count;
          continue;
        }
        if (stage && !stage->tile_calls.empty()) {
          size_t tc_idx = stage->tile_calls.size();
          for (size_t t = 0; t < stage->tile_calls.size(); ++t) {
            if (stage->tile_calls[t].output == i) {
              tc_idx = t;
              break;
            }
          }
          if (tc_idx < stage->tile_calls.size()) {
            const auto matched_tc =
                LambProjectionStage::MatchTileCall(i, expr, input_schema_);
            if (matched_tc && *matched_tc == stage->tile_calls[tc_idx]) {
              compiled->tile_stage = stage;
              outputs.emplace_back(
                  SharedCompiledProject::TileCall{tc_idx, /*owned=*/false});
              continue;
            }
          }
        } else if (!stage) {
          if (auto matched_tc =
                  LambProjectionStage::MatchTileCall(i, expr, input_schema_)) {
            const size_t owned_idx = compiled->owned_tile_calls.size();
            compiled->owned_tile_calls.push_back(std::move(*matched_tc));
            outputs.emplace_back(
                SharedCompiledProject::TileCall{owned_idx, /*owned=*/true});
            continue;
          }
        }
        if (expr && expr->Type() == TypeTag::kConstantValue) {
          outputs.emplace_back(SharedCompiledProject::ConstSlot{});
          continue;
        }
        outputs.clear();
        compiled->tile_stage.reset();
        compiled->owned_tile_calls.clear();
        break;
      }
      // Route complete single- and multi-output scalar maps through
      // TryRunStage so single-frame projections also reach E2b
      // StageInputGuards and avoid eager compilation on empty/fused inputs.
      // Checked failures replay in output order using the SSA evaluator.
      compiled->wide = compiled->bound_count >= 1 &&
                       compiled->bound_count + direct == outputs.size();
      if (compiled->wide) {
        if (compiled->bound_count > 1) {
          std::vector<const LambProjectionStage::Bound*> maps;
          maps.reserve(compiled->bound_count);
          for (const auto& output : outputs)
            if (const auto* map =
                    std::get_if<LambProjectionStage::Bound>(&output))
              maps.push_back(map);
          compiled->dag = LambProjectionStage::Merge(maps);
          // E8 rebind guard: if a rebound frame's literal eq_group partition
          // differs from the retained template stage, fall back to the single
          // unshared DAG (eq_group = slot) so each stage compiles at most two
          // versions (shared vs unshared).
          if (matches && !stage->result_slots.empty() &&
              stage->items.size() == 1 && compiled->dag &&
              compiled->dag->stage != stage->items.front()) {
            compiled->dag = LambProjectionStage::Merge(
                maps, /*share_equal_literals=*/false);
          }
          if (compiled->dag) {
            const auto& roots = compiled->dag->stage.program.outputs;
            size_t next = 0;
            for (auto& output : outputs)
              if (std::holds_alternative<LambProjectionStage::Bound>(output))
                output = SharedCompiledProject::Root{roots[next++]};
          }
        }
        std::vector<const LambScalar*> projs;
        std::vector<size_t> in_cols;
        std::vector<size_t> out_slots;
        std::vector<StageProgram::Passthrough> pass;
        auto add_cols = [&](std::span<const size_t> cols) {
          for (const size_t c : cols)
            if (std::ranges::find(in_cols, c) == in_cols.end())
              in_cols.push_back(c);
        };
        if (compiled->dag) {
          projs.push_back(&compiled->dag->stage.program);
          add_cols(compiled->dag->stage.inputs);
        }
        for (size_t i = 0; i < outputs.size(); ++i) {
          if (const auto* col = std::get_if<size_t>(&outputs[i])) {
            pass.push_back({*col, i});
          } else {
            out_slots.push_back(i);
            if (const auto* b =
                    std::get_if<LambProjectionStage::Bound>(&outputs[i])) {
              projs.push_back(&b->stage.program);
              add_cols(b->stage.inputs);
            }
          }
        }
        compiled->stage_program =
            StageProgram::Build(nullptr, projs, in_cols, out_slots, pass);
        if (stage && !stage->HasFusedFilter() &&
            stage->stage_program.rof_planned &&
            compiled->stage_program == stage->stage_program) {
          compiled->stage_program.regions = stage->stage_program.regions;
          compiled->stage_program.rof_planned = true;
        } else {
          StagePlanOptions popts;
          popts.bytes_per_row = EstimateSchemaRowBytes(input_schema_);
          PlanStageRegions(compiled->stage_program, projs, popts);
        }
      }
      const bool has_bound_output =
          std::ranges::any_of(outputs, [](const auto& output) {
            return std::holds_alternative<LambProjectionStage::Bound>(output);
          });
      if (has_bound_output) {
        if (!compiled->wide) {
          compiled->output_jit =
              std::make_unique<LambSelectionKernel[]>(outputs.size());
        }
        compiled->output_encoded_jit =
            std::make_unique<EncodedStageCache[]>(outputs.size());
        for (size_t oi = 0; oi < outputs.size(); ++oi) {
          if (const auto* b =
                  std::get_if<LambProjectionStage::Bound>(&outputs[oi])) {
            compiled->output_encoded_jit[oi].guard_cap =
                ComputeStageGuardCapability(b->stage.program,
                                            /*is_selection=*/false);
          }
        }
      }
      // A stale descriptor or any scalar fallback invalidates the pair.
      if (matches && !stage->result_slots.empty())
        matches = stage->items.size() == 1 && compiled->dag &&
                  compiled->dag->stage == stage->items.front();
      if (matches && stage->HasFusedFilter() &&
          compiled->bound_count == stage->OutputCount() &&
          compiled->bound_count + direct == outputs.size() &&
          outputs.size() == expressions_.size())
        compiled->fused_stage = true;
    }
    // Keep hidden projection slots for expressions outside the shared DAG.
    if (!compiled->dag &&
        Projection::HasCseCandidates(expressions_, input_schema_)) {
      compiled->explain_projection =
          std::make_shared<Projection>(expressions_, input_schema_, nullptr);
      if (!compiled->explain_projection->CseUseCounts().empty()) {
        compiled->outputs.clear();
        compiled->tile_stage.reset();
        compiled->owned_tile_calls.clear();
        compiled->bound_count = 0;
        compiled->wide = false;
        compiled->fused_stage = false;
      }
    }
  }
  compiled_ = std::move(compiled);
}

ProjectOp::ProjectOp(std::vector<NamedExpression> expressions,
                     Schema input_schema,
                     std::shared_ptr<const SharedCompiledProject> compiled)
    : expressions_(std::move(expressions)),
      input_schema_(std::move(input_schema)),
      compiled_(std::move(compiled)) {}

ProjectOp::~ProjectOp() = default;

Status ProjectOp::Open(PipelineContext* ctx) {
  if (stage_scratch_ && (!ctx || !stage_scratch_->SameGrant(ctx->grant))) {
    stage_scratch_->Release();
  }
  opened_ = true;
  return Status::kSuccess;
}

void ProjectOp::ReleaseScratch() noexcept {
  if (stage_scratch_) stage_scratch_->Release();
  if (fallback_scratch_) fallback_scratch_->Reset();
}

std::unique_ptr<PipelineOperator> ProjectOp::CloneForWorker() const {
  auto worker = std::unique_ptr<ProjectOp>(
      new ProjectOp(expressions_, input_schema_, compiled_));
  worker->SetRuntimeFactCounter(RuntimeFactCounterPtr());
  return worker;
}

namespace {
bool CollectExprInputColumns(  // NOLINT(misc-no-recursion)
    const Expression& expr, const Schema& schema, std::vector<size_t>* out) {
  if (!expr) return false;
  switch (expr->Type()) {
    case TypeTag::kColumnValue: {
      const int off = schema.Offset(expr->AsColumnValue().GetColumnName());
      if (off < 0 || static_cast<size_t>(off) >= schema.ColumnCount()) {
        return false;
      }
      out->push_back(static_cast<size_t>(off));
      return true;
    }
    case TypeTag::kConstantValue:
    case TypeTag::kIntervalExp:
      return true;
    case TypeTag::kBinaryExp:
    case TypeTag::kUnaryExp:
    case TypeTag::kCastExp:
    case TypeTag::kCaseExp:
    case TypeTag::kInExp:
    case TypeTag::kFunctionCallExp:
    case TypeTag::kArrayExp: {
      for (const Expression& child : ExpressionChildren(expr)) {
        if (!CollectExprInputColumns(child, schema, out)) return false;
      }
      return true;
    }
    default:
      return false;
  }
}
}  // namespace

bool ProjectOp::CollectReferencedInputColumns(std::vector<size_t>* out) const {
  if (out == nullptr || compiled_ == nullptr || compiled_->has_query) {
    return false;
  }
  out->clear();
  if (compiled_->is_direct) {
    out->assign(compiled_->direct_cols.begin(), compiled_->direct_cols.end());
  } else {
    for (const NamedExpression& ne : expressions_) {
      if (!CollectExprInputColumns(ne.expression, input_schema_, out)) {
        out->clear();
        return false;
      }
    }
  }
  std::ranges::sort(*out);
  out->erase(std::unique(out->begin(), out->end()), out->end());
  return true;
}

Projection* ProjectOp::EnsureProjection() {
  if (projection_ == nullptr) {
    projection_ =
        std::make_unique<Projection>(expressions_, input_schema_, nullptr);
  }
  return projection_.get();
}

Status ProjectOp::ProcessTile(PipelineContext* ctx, const TileView& input,
                              TileArena& arena, TileView* output,
                              bool* /*exhausted*/) {
  output->Reset();
  if (input.Empty()) {
    return Status::kSuccess;
  }
  if (compiled_->is_direct && TileHasLayout(input, input_schema_)) {
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    TileView projected = input.Project(compiled_->direct_cols);
    if (!projected.HasSelection()) {
      if (ctx != nullptr && !projected.Empty()) {
        uint64_t c12_preserved = 0;
        for (size_t ci = 0; ci < projected.ColumnCount(); ++ci) {
          if (projected.Col(ci).encoding != TileEncoding::kFlat) {
            ++c12_preserved;
          }
        }
        if (c12_preserved > 0U) {
          ctx->c12_encoded_transfer_cols.fetch_add(c12_preserved,
                                                   std::memory_order_relaxed);
        }
      }
      *output = std::move(projected);
      return Status::kSuccess;
    }
    if (compiled_->direct_cols.empty()) {
      RETURN_IF_FAIL(projected.CompactInto(arena, output,
                                           /*copy_strings=*/false,
                                           /*preserve_dict=*/true));
    } else {
      RETURN_IF_FAIL(GatherPreservingEncodingInto(
          input, input.Selection(), arena, output, compiled_->direct_cols, ctx,
          /*rows_are_physical=*/true));
    }
    return PreserveMonotoneZoneMaps(input, compiled_->direct_cols, arena,
                                    output);
  }
  if (!compiled_->outputs.empty() && TileHasLayout(input, input_schema_)) {
    return EvaluateColumns(ctx, input, arena, output);
  }
  if (compiled_->HasCallGuard() && input.Size() <= kDefaultVectorSize &&
      TileHasLayout(input, input_schema_) && ActiveThreadEvaluationContext()) {
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    const auto& binary = expressions_.front().expression->AsBinaryExpression();
    const auto& guard = compiled_->call_guard;
    bool attempted = false;
    bool ran_llvm = false;
    auto* stage = std::get_if<LambProjectionStage::Bound>(&guard);
    const JitCompileSink sink = ctx ? ctx->JitSink() : JitCompileSink{};
    const bool reached = R4bGate::ObserveRows(
        compiled_->rows_seen, input.Size(), compiled_->threshold);
    const JitInt64Kernels* guard_kernel = ResolveBoundStageKernel(
        *stage, input, input_schema_, compiled_->call_guard_jit, reached,
        compiled_->threshold, sink);
    auto left = EvaluateBoundStage(*stage, input, input_schema_, &attempted,
                                   &ran_llvm, guard_kernel, sink);
    if (ran_llvm && ctx)
      ctx->lamb_project_jit_batches.fetch_add(1, std::memory_order_relaxed);
    // S9: two-level Word64 short-circuit (coarse skip when rhs_word == 0,
    // inner cttz lane iteration) preserving strict 3VL and exact first-error
    // order. Guard failures fall through to row-order fallback before any call.
    const uint32_t n = input.Size();
    const size_t n_words = (static_cast<size_t>(n) + 63U) / 64U;
    alignas(64) std::array<uint64_t, kDefaultVectorSize / 64U> rhs_words{};
    bool valid = left.HasValue() && left.Value().Size() == n;
    for (uint32_t i = 0; valid && i < n; ++i) {
      auto active = NeedsBooleanRight(binary.Op(), left.Value().ValueAt(i));
      valid = active.HasValue();
      if (valid && active.Value()) {
        rhs_words[i >> 6U] |= (uint64_t{1} << (i & 63U));
      }
    }
    if (valid) {
      // Logical lanes, including repeated physical rows. Complete each SQL
      // operation before the next invocation so its error wins in row order.
      const TileArena::Watermark wmark = arena.Mark();
      ScopeExit rewind_out([&]() noexcept {
        output->Reset();
        arena.Rewind(wmark);
      });
      TileColumnWriter::Options wopts;
      wopts.zero_null_bitmap = false;
      ASSIGN_OR_RETURN(TileColumnWriter, writer,
                       TileColumnWriter::BeginFlat(
                           arena, ValueType::kInt64,
                           PhysType::FromLogical(ValueType::kInt64), n,
                           /*may_have_nulls=*/true, wopts));
      int64_t* out_vals = writer.DataAs<int64_t>();
      uint64_t* out_nulls = writer.NullBitmap();
      const int64_t short_val = binary.Op() == BinaryOperation::kOr ? 1 : 0;
      uint32_t null_count = 0;
      uint64_t skipped_words = 0;
      for (size_t w = 0; w < n_words; ++w) {
        const uint32_t base = static_cast<uint32_t>(w * 64U);
        const uint32_t len = std::min<uint32_t>(64U, n - base);
        std::fill_n(out_vals + base, len, short_val);
        uint64_t m = rhs_words[w];
        if (m == 0ULL) {
          out_nulls[w] = 0ULL;
          ++skipped_words;
          continue;
        }
        uint64_t null_word = 0ULL;
        while (m != 0ULL) {
          const uint32_t b = static_cast<uint32_t>(std::countr_zero(m));
          m &= m - 1ULL;
          const uint32_t i = base + b;
          RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
          ASSIGN_OR_RETURN(
              Value, right,
              binary.Right()->TryEvaluate(input.RowAt(i), input_schema_));
          ASSIGN_OR_RETURN(
              Value, value,
              TryEvaluateBinary(binary.Op(), left.Value().ValueAt(i), right));
          if (value.IsNull()) {
            null_word |= (uint64_t{1} << b);
            out_vals[i] = 0;
          } else {
            out_vals[i] = value.Truthy() ? 1 : 0;
          }
        }
        out_nulls[w] = null_word;
        null_count += static_cast<uint32_t>(std::popcount(null_word));
      }
      output->SetColumns(n, {writer.Commit(n, null_count)});
      if (input.HasPositions() && n > 0) {
        ASSIGN_OR_RETURN(RowPosition*, dst_pos,
                         arena.AllocTypedPadded<RowPosition>(n, false));
        if (input.HasSelection()) {
          for (uint32_t i = 0; i < n; ++i) dst_pos[i] = input.PositionAt(i);
        } else {
          std::memcpy(dst_pos, input.Positions(), n * sizeof(RowPosition));
        }
        output->SetPositions(dst_pos);
      }
      rewind_out.Release();
      compiled_->masked_batches.fetch_add(1, std::memory_order_relaxed);
      if (ctx != nullptr) {
        ctx->s9_short_circuit_batches.fetch_add(1, std::memory_order_relaxed);
        if (skipped_words > 0U) {
          ctx->s9_short_circuit_words_skipped.fetch_add(
              skipped_words, std::memory_order_relaxed);
        }
      }
      return Status::kSuccess;
    }
  }
  if (!fallback_scratch_)
    fallback_scratch_ = std::make_unique<ExecutorChunkScratch>();
  return EvalProjectionOnTile(*EnsureProjection(), input, input_schema_, arena,
                              output, fallback_scratch_.get());
}

Status ProjectOp::EvaluateColumns(PipelineContext* ctx, const TileView& input,
                                  TileArena& out_arena, TileView* output) {
  RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
  const JitCompileSink sink = ctx ? ctx->JitSink() : JitCompileSink{};
  const bool reached = (compiled_->wide || compiled_->output_jit != nullptr) &&
                       R4bGate::ObserveRows(compiled_->rows_seen, input.Size(),
                                            compiled_->threshold);
  if (compiled_->wide) {
    const bool native = JitInt64Kernels::Available() && reached;
    ASSIGN_OR_RETURN(
        bool, ran, TryRunStage(ctx, input, out_arena, output, nullptr, native));
    if (ran) return Status::kSuccess;
  }
  if (!TileSelectionInBounds(input)) return Status::kInvalidArgument;
  const uint32_t n = input.Size();
  const TileArena::Watermark out_mark = out_arena.Mark();
  bool committed = false;
  const ScopeExit rollback([&]() noexcept {
    if (!committed) {
      output->Reset();
      out_arena.Rewind(out_mark);
    }
  });
  std::vector<TileColumnView> cols(compiled_->outputs.size());
  std::vector<BufferPin> extra_pins;
  std::vector<size_t> root_out_indices;
  std::vector<uint32_t> root_ids;
  bool keep_input_pins = false;
  for (size_t i = 0; i < compiled_->outputs.size(); ++i) {
    const auto& binding = compiled_->outputs[i];
    if (const auto* slot = std::get_if<size_t>(&binding)) {
      const TileColumnView& src = input.Col(*slot);
      if (input.HasSelection()) {
        ASSIGN_OR_RETURN(TileColumnView, flat,
                         GatherPassthroughColumn(src, input.SelectionData(), n,
                                                 out_arena, ctx));
        cols[i] = flat;
      } else {
        if (ctx != nullptr && n > 0U && src.encoding != TileEncoding::kFlat) {
          ctx->c12_encoded_transfer_cols.fetch_add(1,
                                                   std::memory_order_relaxed);
        }
        cols[i] = src;
      }
      keep_input_pins = true;
      continue;
    }
    if (std::holds_alternative<SharedCompiledProject::ConstSlot>(binding)) {
      if (!expressions_[i].expression ||
          expressions_[i].expression->Type() != TypeTag::kConstantValue) {
        return StatusError(StatusCode::kCorrupt,
                           "invalid compiled constant projection slot");
      }
      // Read live ConstantValue::GetValue() so PlanCache ParameterSlot rebinds
      // are always reflected in O(1) const-encoded columns.
      ASSIGN_OR_RETURN(
          TileColumnView, cv,
          TileColumnView::MakeConstValue(
              expressions_[i].expression->AsConstantValue().GetValue(), n,
              out_arena));
      cols[i] = cv;
      continue;
    }
    if (const auto* root = std::get_if<SharedCompiledProject::Root>(&binding)) {
      root_out_indices.push_back(i);
      root_ids.push_back(root->id);
      continue;
    }
    if (const auto* map = std::get_if<LambProjectionStage::Bound>(&binding)) {
      bool attempted = false;
      bool ran_llvm = false;
      const JitInt64Kernels* map_kernel =
          compiled_->output_jit
              ? ResolveBoundStageKernel(*map, input, input_schema_,
                                        compiled_->output_jit[i], reached,
                                        compiled_->threshold, sink)
              : nullptr;
      auto result = EvaluateBoundStage(*map, input, input_schema_, &attempted,
                                       &ran_llvm, map_kernel, sink);
      if (ran_llvm && ctx)
        ctx->lamb_project_jit_batches.fetch_add(1, std::memory_order_relaxed);
      if (!result.HasValue()) return result.GetStatus();
      ASSIGN_OR_RETURN(TileColumnView, tv_col,
                       TileColumnFromColumnVector(result.MoveValue(), out_arena,
                                                  &extra_pins));
      cols[i] = tv_col;
      continue;
    }
    if (const auto* tc_ref =
            std::get_if<SharedCompiledProject::TileCall>(&binding)) {
      const LambTileCall* tc_ptr = nullptr;
      if (tc_ref->owned) {
        if (tc_ref->index < compiled_->owned_tile_calls.size()) {
          tc_ptr = &compiled_->owned_tile_calls[tc_ref->index];
        }
      } else if (compiled_->tile_stage &&
                 tc_ref->index < compiled_->tile_stage->tile_calls.size()) {
        tc_ptr = &compiled_->tile_stage->tile_calls[tc_ref->index];
      }
      if (tc_ptr == nullptr || !expressions_[i].expression ||
          expressions_[i].expression->Type() != TypeTag::kFunctionCallExp) {
        return StatusError(StatusCode::kCorrupt,
                           "invalid compiled tile call descriptor");
      }
      const LambTileCall& tc = *tc_ptr;
      const auto& expr_args =
          expressions_[i].expression->AsFunctionCallExpression().Args();
      TileBuiltinSpec spec{};
      if (!tc.function_name.empty()) {
        spec.function_name = tc.function_name.c_str();
      }
      if (!tc.interval_unit.empty()) {
        spec.interval_unit = tc.interval_unit.c_str();
        if (tc.has_interval_raw_amount) {
          spec.interval_raw_amount = tc.interval_raw_amount.c_str();
        } else if (tc.const_interval) {
          spec.interval_amount = tc.interval_amount;
          spec.flags = kTileSpecConstInterval;
        }
      }

      constexpr size_t kInlineArgCap = 8U;
      std::array<TileColView, kInlineArgCap> args_stack{};
      std::vector<TileColView> args_heap;
      std::array<TileCallConstSlot, kInlineArgCap> const_stack{};
      std::vector<TileCallConstSlot> const_heap;
      std::vector<std::vector<Value>> boxed_cols;
      std::optional<TileArena> flat_arena;
      RETURN_IF_FAIL(RunAllocSafe(
          [&]() {
            if (tc.arity > kInlineArgCap) {
              args_heap.resize(tc.arity);
            }
            if (expr_args.size() > kInlineArgCap) {
              const_heap.resize(expr_args.size());
            }
            boxed_cols.reserve(expr_args.size());
          },
          "tile call arg storage alloc failed"));
      TileColView* args_ptr =
          tc.arity <= kInlineArgCap ? args_stack.data() : args_heap.data();
      TileCallConstSlot* const_ptr = expr_args.size() <= kInlineArgCap
                                         ? const_stack.data()
                                         : const_heap.data();

      uint32_t arg_idx = 0;
      size_t const_idx = 0;
      QueryMemoryGrant* grant = ctx ? &ctx->grant : nullptr;
      for (size_t a = 0; a < expr_args.size(); ++a) {
        if (tc.const_interval && a == 1) {
          continue;
        }
        if (arg_idx >= tc.arity) {
          return StatusError(StatusCode::kCorrupt,
                             "tile call argument count mismatch");
        }
        const Expression& arg = expr_args[a];
        if (arg->Type() == TypeTag::kConstantValue ||
            arg->Type() == TypeTag::kIntervalExp) {
          ASSIGN_OR_RETURN(
              TileColView, cv,
              BuildTypedConstTileColView(arg, &const_ptr[const_idx++]));
          args_ptr[arg_idx++] = cv;
          continue;
        }
        if (arg->Type() != TypeTag::kColumnValue) {
          return StatusError(StatusCode::kCorrupt,
                             "unsupported tile call argument node");
        }
        const int slot =
            input_schema_.Offset(arg->AsColumnValue().GetColumnName());
        if (slot < 0 || static_cast<size_t>(slot) >= input.ColumnCount()) {
          return StatusError(StatusCode::kInvalidArgument,
                             "tile call input column not found");
        }
        ASSIGN_OR_RETURN(
            TileColView, cv,
            BuildTypedColumnTileColView(input, static_cast<size_t>(slot), n,
                                        grant, flat_arena, boxed_cols));
        args_ptr[arg_idx++] = cv;
      }
      if (arg_idx != tc.arity) {
        return StatusError(StatusCode::kCorrupt,
                           "tile call argument count mismatch");
      }

      const size_t words = TileNullWords(n);
      constexpr size_t kInlineWordCap = (kDefaultVectorSize + 63U) / 64U;
      std::array<uint64_t, kInlineWordCap> err_mask_stack{};
      std::vector<uint64_t> err_mask_heap;
      if (words > kInlineWordCap) {
        RETURN_IF_FAIL(
            RunAllocSafe([&]() { err_mask_heap.assign(words, 0ULL); },
                         "tile call err_mask alloc failed"));
      }
      uint64_t* err_mask_ptr = words <= kInlineWordCap ? err_mask_stack.data()
                                                       : err_mask_heap.data();
      std::optional<LambStageArena> stage_arena;
      if (ctx) {
        stage_arena.emplace(&ctx->grant);
      } else {
        stage_arena.emplace();
      }
      Status first_err = Status::kSuccess;

      const std::optional<TypedTileOutSpec> typed_out = InferTypedBuiltinOutput(
          tc.id, std::span<const TileColView>(args_ptr, tc.arity));
      if (typed_out.has_value()) {
        const PhysType out_pt =
            typed_out->encoding == TileColEncoding::kDecimal64
                ? PhysType::FromLogical(ValueType::kNumeric,
                                        /*is_unsigned=*/false,
                                        DecimalLayout::kDec64,
                                        typed_out->decimal_scale)
                : PhysType::FromLogical(typed_out->logical_type,
                                        typed_out->is_unsigned);
        TileColumnWriter::Options wopts;
        wopts.zero_null_bitmap = false;
        ASSIGN_OR_RETURN(TileColumnWriter, writer,
                         TileColumnWriter::BeginFlat(
                             out_arena, typed_out->logical_type, out_pt, n,
                             /*may_have_nulls=*/true, wopts));
        const ScopeExit abort_writer([&]() noexcept {
          if (writer.Active()) writer.Abort();
        });
        TileColOut out_desc{
            .data = writer.Data(),
            .null_bitmap = writer.NullBitmap(),
            .type = typed_out->logical_type,
            .encoding = typed_out->encoding,
            .decimal_scale = typed_out->decimal_scale,
            .collation = typed_out->is_unsigned ? uint8_t{3} : uint8_t{0},
            .flags = typed_out->is_unsigned ? kTileColFlagUnsigned
                                            : kTileColFlagNone,
        };
        const uint32_t rc = TinylambCallBuiltinTileWithSpec(
            tc.id, &spec, args_ptr, tc.arity, /*active_mask=*/nullptr, n,
            &out_desc, err_mask_ptr, &*stage_arena,
            ActiveThreadEvaluationContext(), &first_err);
        if (rc != kTileBuiltinOk) {
          return !first_err.ok() ? first_err
                                 : Status(TileResultToStatusCode(rc));
        }
        for (size_t w = 0; w < words; ++w) {
          if (err_mask_ptr[w] != 0ULL) {
            return first_err.ok() ? Status(StatusCode::kRuntimeError)
                                  : first_err;
          }
        }
        if (typed_out->encoding == TileColEncoding::kStringSlice) {
          auto* slices = writer.DataAs<StringSlice>();
          const uint64_t* nbm = writer.NullBitmap();
          for (uint32_t r = 0; r < n; ++r) {
            if (((nbm[r >> 6U] >> (r & 63U)) & 1ULL) != 0ULL) continue;
            if (slices[r].IsInlined()) continue;
            ASSIGN_OR_RETURN(StringSlice, owned,
                             out_arena.StoreSlice(slices[r].View()));
            slices[r] = owned;
          }
        }
        cols[i] = writer.Commit(n);
        continue;
      }

      std::vector<Value> out_vals;
      std::vector<uint64_t> out_null;
      RETURN_IF_FAIL(RunAllocSafe(
          [&]() {
            out_vals.resize(n);
            out_null.assign(words, 0ULL);
          },
          "tile call value output alloc failed"));
      TileColOut out_desc{.data = out_vals.data(),
                          .null_bitmap = out_null.data(),
                          .type = ValueType::kNull,
                          .encoding = TileColEncoding::kValue};
      const uint32_t rc = TinylambCallBuiltinTileWithSpec(
          tc.id, &spec, args_ptr, tc.arity, /*active_mask=*/nullptr, n,
          &out_desc, err_mask_ptr, &*stage_arena,
          ActiveThreadEvaluationContext(), &first_err);
      if (rc != kTileBuiltinOk) {
        return !first_err.ok() ? first_err : Status(TileResultToStatusCode(rc));
      }
      for (size_t w = 0; w < words; ++w) {
        if (err_mask_ptr[w] != 0ULL) {
          return first_err.ok() ? Status(StatusCode::kRuntimeError) : first_err;
        }
      }
      TileBuilder tb;
      tb.ResetUntyped(out_arena, 1, n, /*keep_positions=*/false,
                      /*exact_capacity=*/true);
      Row one;
      RETURN_IF_FAIL(RunAllocSafe([&]() { one.values_.resize(1); },
                                  "tile call row scratch alloc failed"));
      for (Value& v : out_vals) {
        one.values_[0] = std::move(v);
        RETURN_IF_FAIL(tb.AppendRow(one));
      }
      TileView tc_tile;
      RETURN_IF_FAIL(tb.Finish(&tc_tile));
      cols[i] = tc_tile.Col(0);
      for (const BufferPin& pin : tc_tile.Pins()) {
        extra_pins.push_back(pin);
      }
      continue;
    }
  }
  if (compiled_->dag) {
    if (root_ids.empty()) {
      RETURN_IF_FAIL(InterpretStageRows(
          *compiled_->dag, input, nullptr,
          [](size_t, std::span<const Value>) { return Status::kSuccess; }));
    } else {
      std::vector<Column> rcols;
      rcols.reserve(root_ids.size());
      for (const uint32_t id : root_ids) {
        rcols.emplace_back("", compiled_->dag->stage.program.code[id].type);
      }
      TileBuilder rb;
      rb.Reset(out_arena, Schema("", std::move(rcols)), n,
               /*keep_positions=*/false, /*exact_capacity=*/true);
      Row rrow;
      rrow.values_.resize(root_ids.size());
      RETURN_IF_FAIL(
          InterpretStageRows(*compiled_->dag, input, nullptr,
                             [&](size_t, std::span<const Value> values) {
                               for (size_t k = 0; k < root_ids.size(); ++k) {
                                 rrow.values_[k] = values[root_ids[k]];
                               }
                               return rb.AppendRow(rrow);
                             }));
      TileView rtile;
      RETURN_IF_FAIL(rb.Finish(&rtile));
      for (size_t k = 0; k < root_ids.size(); ++k) {
        cols[root_out_indices[k]] = rtile.Col(k);
      }
      for (const BufferPin& pin : rtile.Pins()) {
        extra_pins.push_back(pin);
      }
    }
  }
  const RowPosition* out_pos = nullptr;
  if (input.HasPositions() && n > 0) {
    if (!input.HasSelection()) {
      out_pos = input.Positions();
      keep_input_pins = true;
    } else {
      ASSIGN_OR_RETURN(RowPosition*, pos,
                       out_arena.AllocTypedPadded<RowPosition>(n, false));
      for (uint32_t r = 0; r < n; ++r) {
        pos[r] = input.PositionAt(r);
      }
      out_pos = pos;
    }
  }
  output->Reset();
  output->SetColumns(n, std::move(cols));
  if (out_pos != nullptr) {
    output->SetPositions(out_pos);
  }
  if (keep_input_pins) {
    for (const BufferPin& pin : input.Pins()) {
      output->AddPin(pin);
    }
  }
  for (BufferPin& pin : extra_pins) {
    output->AddPin(std::move(pin));
  }
  committed = true;
  return Status::kSuccess;
}

Status ProjectOp::ProcessTileInPlaceSelection(PipelineContext* ctx,
                                              TileArena& arena, TileView* tile,
                                              bool* /*exhausted*/,
                                              bool* handled) {
  if (tile && tile->HasSelection() && !compiled_->outputs.empty() &&
      TileHasLayout(*tile, input_schema_)) {
    if (tile->Empty()) {
      tile->Reset();
      *handled = true;
      return Status::kSuccess;
    }
    TileView result;
    RETURN_IF_FAIL(EvaluateColumns(ctx, *tile, arena, &result));
    *tile = std::move(result);
    *handled = true;
    return Status::kSuccess;
  }
  if (!compiled_->is_direct || tile == nullptr ||
      !TileHasLayout(*tile, input_schema_)) {
    *handled = false;
    return Status::kSuccess;
  }
  if (!tile->Empty()) {
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    tile->ProjectSlotsInPlace(compiled_->direct_cols);
    if (ctx != nullptr) {
      uint64_t c12_preserved = 0;
      for (size_t ci = 0; ci < tile->ColumnCount(); ++ci) {
        if (tile->Col(ci).encoding != TileEncoding::kFlat) {
          ++c12_preserved;
        }
      }
      if (c12_preserved > 0U) {
        ctx->c12_encoded_transfer_cols.fetch_add(c12_preserved,
                                                 std::memory_order_relaxed);
      }
    }
  }
  *handled = true;
  return Status::kSuccess;
}

void ProjectOp::DumpExplain(std::ostream& out, int indent) const {
  if (compiled_ && compiled_->dag) {
    const auto& program = compiled_->dag->stage.program;
    const auto pad = std::string(static_cast<size_t>(std::max(0, indent)), ' ');
    out << pad << "lamb_scalar_dag outputs=" << program.outputs.size()
        << " inputs=" << compiled_->dag->stage.inputs.size()
        << " instructions=" << program.code.size() << "\n";
    if (!compiled_->stage_program.ops.empty())
      out << pad << "  " << compiled_->stage_program.Explain() << "\n";
    std::vector<size_t> uses(program.code.size());
    for (const auto& inst : program.code)
      if (inst.kind == LambScalar::Kind::kBinary) {
        ++uses[inst.lhs];
        ++uses[inst.rhs];
      }
    for (auto id : program.outputs) ++uses[id];
    size_t shared = 0, readers = 0;
    for (size_t i = 0; i < uses.size(); ++i)
      if (uses[i] > 1 && program.code[i].kind == LambScalar::Kind::kBinary) {
        ++shared;
        readers += uses[i];
      }
    if (shared)
      out << pad << "ComputeScalar slots=" << shared << " uses=" << readers
          << "\n";
  }
  if (compiled_ && compiled_->HasCallGuard())
    out << std::string(static_cast<size_t>(std::max(0, indent)), ' ')
        << "lamb_masked_call_batches="
        << compiled_->masked_batches.load(std::memory_order_relaxed) << "\n";
  if (compiled_) {
    const size_t tc_count = compiled_->tile_stage
                                ? compiled_->tile_stage->tile_calls.size()
                                : compiled_->owned_tile_calls.size();
    if (tc_count > 0) {
      out << std::string(static_cast<size_t>(std::max(0, indent)), ' ')
          << "lamb_tile_calls=" << tc_count << "\n";
    }
  }
  if (compiled_ != nullptr && compiled_->explain_projection != nullptr) {
    compiled_->explain_projection->DumpHeader(out, indent,
                                              /*leading_indent=*/true);
    out << "\n";
  } else if (projection_ != nullptr) {
    projection_->DumpHeader(out, indent, /*leading_indent=*/true);
    out << "\n";
  } else {
    out << std::string(static_cast<size_t>(std::max(0, indent)), ' ')
        << "Projection: [";
    for (size_t i = 0; i < expressions_.size(); ++i) {
      if (i > 0) {
        out << ", ";
      }
      out << expressions_[i];
    }
    out << "]\n";
  }
}

void RenameOp::DumpExplain(std::ostream& out, int indent) const {
  out << std::string(static_cast<size_t>(std::max(0, indent)), ' ')
      << "Rename: ";
  if (!physical_.empty()) {
    out << physical_ << " AS ";
  }
  out << relation_ << "\n";
}

Status LimitOp::Open(PipelineContext* /*ctx*/) {
  skipped_ = 0;
  emitted_ = 0;
  consumed_rows_ = 0;
  early_stop_ = false;
  return Status::kSuccess;
}

Status LimitOp::ProcessTile(PipelineContext* ctx, const TileView& input,
                            TileArena& arena, TileView* output,
                            bool* exhausted) {
  bool passed_through = false;
  RETURN_IF_FAIL(ProcessTilePassThrough(ctx, input, arena, output, exhausted,
                                        &passed_through));
  if (passed_through) {
    *output = input;
  }
  return Status::kSuccess;
}

std::optional<size_t> LimitOp::MaxInputDemand() const noexcept {
  if (!has_limit_) {
    return std::nullopt;
  }
  const size_t rem_skip = offset_ > skipped_ ? offset_ - skipped_ : 0;
  const size_t rem_emit = limit_ > emitted_ ? limit_ - emitted_ : 0;
  if (rem_emit == 0) {
    return size_t{0};
  }
  if (rem_skip > std::numeric_limits<size_t>::max() - rem_emit) {
    return std::nullopt;
  }
  return rem_skip + rem_emit;
}

bool LimitOp::ComputeSliceWindow(size_t in_rows, size_t* start, size_t* take,
                                 bool* exhausted) {
  if (has_limit_ && emitted_ >= limit_) {
    early_stop_ = true;
    *exhausted = true;
    return false;
  }
  *start = 0;
  if (skipped_ < offset_) {
    const size_t need_skip = offset_ - skipped_;
    if (in_rows <= need_skip) {
      skipped_ += in_rows;
      consumed_rows_ += in_rows;
      return false;
    }
    *start = need_skip;
    consumed_rows_ += need_skip;
    skipped_ = offset_;
  }
  *take = in_rows - *start;
  if (has_limit_) {
    const size_t rem = limit_ - emitted_;
    if (*take >= rem) {
      *take = rem;
      early_stop_ = true;
      *exhausted = true;
    }
  }
  consumed_rows_ += *take;
  emitted_ += *take;
  return true;
}

Status LimitOp::ProcessTileInPlaceSelection(PipelineContext* /*ctx*/,
                                            TileArena& arena, TileView* tile,
                                            bool* exhausted, bool* handled) {
  *handled = true;
  const size_t in_rows = tile->Size();
  size_t start = 0;
  size_t take = 0;
  if (!ComputeSliceWindow(in_rows, &start, &take, exhausted)) {
    tile->SetEmptySelection();
    return Status::kSuccess;
  }
  if (start != 0 || take != in_rows) {
    RETURN_IF_FAIL(tile->SliceInPlace(static_cast<uint32_t>(start),
                                      static_cast<uint32_t>(take), arena));
  }
  return Status::kSuccess;
}

Status LimitOp::ProcessTilePassThrough(PipelineContext* /*ctx*/,
                                       const TileView& input, TileArena& arena,
                                       TileView* output, bool* exhausted,
                                       bool* passed_through) {
  *passed_through = false;
  output->Reset();
  const size_t in_rows = input.Size();
  size_t start = 0;
  size_t take = 0;
  if (!ComputeSliceWindow(in_rows, &start, &take, exhausted)) {
    return Status::kSuccess;
  }
  if (start == 0 && take == in_rows) {
    *passed_through = true;
  } else {
    TileView slice = input;
    RETURN_IF_FAIL(slice.SliceInPlace(static_cast<uint32_t>(start),
                                      static_cast<uint32_t>(take), arena));
    *output = std::move(slice);
  }
  return Status::kSuccess;
}

std::string LimitOp::Describe() const {
  if (!has_limit_) {
    return "Offset count=" + std::to_string(offset_);
  }
  return "Limit count=" + std::to_string(limit_) +
         (offset_ > 0 ? " offset=" + std::to_string(offset_) : "");
}

void LimitOp::Explain(std::ostream& out, int indent) const {
  const std::string pad(static_cast<size_t>(std::max(0, indent)), ' ');
  const size_t lim = has_limit_ ? limit_ : 0;
  out << pad << "Limit: " << lim << " offset " << offset_
      << " (Limit count=" << lim << " offset=" << offset_ << ")\n";
}

void LimitOp::DumpExplain(std::ostream& out, int indent) const {
  Explain(out, indent);
  if (early_stop_) {
    const std::string pad(static_cast<size_t>(std::max(0, indent)), ' ');
    out << pad << "Limit early_stop=true consumed_rows=" << consumed_rows_
        << "\n";
  }
}

Status AdjacentDistinctOp::Open(PipelineContext* /*ctx*/) {
  have_prev_ = false;
  prev_ = Row();
  return Status::kSuccess;
}

Status AdjacentDistinctOp::ProcessTile(PipelineContext* /*ctx*/,
                                       const TileView& input, TileArena& arena,
                                       TileView* output, bool* /*exhausted*/) {
  output->Reset();
  if (input.Empty()) {
    return Status::kSuccess;
  }
  for (const auto slot : keys_)
    if (slot >= input.ColumnCount()) return Status::kInvalidArgument;
  for (size_t c = 0; c < input.ColumnCount(); ++c) {
    if (input.Col(c).encoding == TileEncoding::kRowRef) {
      return Status::kInvalidArgument;
    }
  }
  RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
  const uint32_t n = input.Size();
  std::vector<uint32_t> keep;
  keep.reserve(n);
  std::optional<uint32_t> last_in_tile;
  for (uint32_t r = 0; r < n; ++r) {
    const uint32_t physical = input.MapRow(r);
    const bool duplicate =
        last_in_tile.has_value()
            ? AdjacentTileRowsEqual(input, *last_in_tile, physical, keys_)
            : (have_prev_ && RowEqualsTileRow(prev_, input, physical, keys_));
    if (!duplicate) {
      keep.push_back(r);
      last_in_tile = physical;
    }
  }
  if (last_in_tile.has_value()) {
    RETURN_IF_FAIL(TileView::GatherInto(input, keep, arena, output, {},
                                        /*copy_strings=*/false,
                                        /*preserve_dict=*/true));
    // Keep only one boundary key even when the payload is very wide.
    const auto width = keys_.empty() ? input.ColumnCount() : keys_.size();
    prev_.values_.clear();
    prev_.values_.reserve(width);
    for (size_t i = 0; i < width; ++i) {
      const size_t c = keys_.empty() ? i : keys_[i];
      prev_.values_.push_back(
          *last_in_tile == kNullRowIndex
              ? Value()
              : input.Col(c).ValueAtPhysical(*last_in_tile));
    }
    have_prev_ = true;
  }
  return Status::kSuccess;
}

namespace {

void CopyBitmapBits(uint64_t* dst, uint32_t dst_bit_off, const uint64_t* src,
                    uint32_t num_bits) noexcept {
  if (num_bits == 0 || dst == nullptr || src == nullptr) return;
  const uint32_t full_words = num_bits >> 6U;
  const uint32_t rem_bits = num_bits & 63U;
  const uint32_t shift = dst_bit_off & 63U;
  const size_t dw = dst_bit_off >> 6U;
  if (shift == 0) {
    if (full_words > 0) {
      std::memcpy(dst + dw, src,
                  static_cast<size_t>(full_words) * sizeof(uint64_t));
    }
    if (rem_bits > 0) {
      const uint64_t mask = (uint64_t{1} << rem_bits) - 1ULL;
      dst[dw + full_words] |= (src[full_words] & mask);
    }
    return;
  }
  const uint32_t rshift = 64U - shift;
  for (uint32_t w = 0; w < full_words; ++w) {
    const uint64_t v = src[w];
    dst[dw + w] |= (v << shift);
    dst[dw + w + 1] |= (v >> rshift);
  }
  if (rem_bits > 0) {
    const uint64_t mask = (uint64_t{1} << rem_bits) - 1ULL;
    const uint64_t v = src[full_words] & mask;
    dst[dw + full_words] |= (v << shift);
    if (shift + rem_bits > 64U) {
      dst[dw + full_words + 1] |= (v >> rshift);
    }
  }
}

}  // namespace

TileRefillBuffer::TileRefillBuffer() noexcept
    : staging_arena_(MakePipelineWireArena()) {}

void TileRefillBuffer::Reset() noexcept {
  staged_.clear();
  buffered_rows_ = 0;
  has_indirect_strings_ = false;
  staging_arena_.Reset();
}

void TileRefillBuffer::ReleaseAll() noexcept {
  staged_.clear();
  buffered_rows_ = 0;
  has_indirect_strings_ = false;
  staging_arena_.ReleaseAll();
}

bool TileRefillBuffer::CanBufferTile(const TileView& tile) noexcept {
  if (!tile.Valid() || tile.Empty() || tile.Size() > kMaxTileRows) {
    return false;
  }
  for (const TileColumnView& col : tile.Columns()) {
    if (col.is_heterogeneous || col.has_mixed_collation ||
        col.encoding == TileEncoding::kRowRef ||
        (!tile.HasSelection() && col.encoding == TileEncoding::kDict)) {
      return false;
    }
    const PhysTypeKind k = col.phys_type.kind;
    if (!col.phys_type.IsTrivial() || k == PhysTypeKind::kRowRef ||
        k == PhysTypeKind::kToken || k == PhysTypeKind::kDictCode) {
      return false;
    }
    if (k != PhysTypeKind::kNull && col.phys_type.ElementBytes() == 0) {
      return false;
    }
  }
  return true;
}

bool TileRefillBuffer::CompatibleWithStaged(
    const TileView& flat_tile) const noexcept {
  if (staged_.empty()) return true;
  const TileView& ref = staged_.front();
  if (ref.ColumnCount() != flat_tile.ColumnCount() ||
      ref.HasPositions() != flat_tile.HasPositions()) {
    return false;
  }
  for (size_t c = 0; c < ref.ColumnCount(); ++c) {
    const TileColumnView& a = ref.Col(c);
    const TileColumnView& b = flat_tile.Col(c);
    if (a.encoding != TileEncoding::kFlat ||
        b.encoding != TileEncoding::kFlat || a.logical_type != b.logical_type ||
        a.phys_type != b.phys_type || a.collation != b.collation ||
        a.precision != b.precision || a.is_bool != b.is_bool ||
        a.is_json != b.is_json || a.is_heterogeneous || b.is_heterogeneous ||
        a.has_mixed_collation || b.has_mixed_collation) {
      return false;
    }
  }
  return true;
}

StatusOr<bool> TileRefillBuffer::AppendOrNeedsFlush(const TileView& in) {
  if (in.Empty()) return true;
  if (!CanBufferTile(in)) return false;
  const uint32_t in_rows = in.Size();
  if (buffered_rows_ > kMaxTileRows ||
      in_rows > kMaxTileRows - buffered_rows_) {
    return false;
  }
  const TileArena::Watermark mark = staging_arena_.Mark();
  TileView flat;
  const Status st = in.CompactInto(staging_arena_, &flat,
                                   /*copy_strings=*/true,
                                   /*preserve_dict=*/false);
  if (!st.ok()) {
    staging_arena_.Rewind(mark);
    if (st.GetCode() == StatusCode::kMemoryLimitExceeded) {
      return false;
    }
    return st;
  }
  if (!CompatibleWithStaged(flat)) {
    staging_arena_.Rewind(mark);
    return false;
  }
  for (const TileColumnView& col : flat.Columns()) {
    if (col.phys_type.kind == PhysTypeKind::kSlice16) {
      has_indirect_strings_ = true;
      break;
    }
  }
  try {
    staged_.push_back(std::move(flat));
  } catch (const std::bad_alloc&) {
    staging_arena_.Rewind(mark);
    return false;
  }
  buffered_rows_ += in_rows;
  return true;
}

Status TileRefillBuffer::Flush(TileArena& out_arena, TileView* out,
                               uint64_t* coalesced_tiles_out) {
  if (out == nullptr) return Status::kInvalidArgument;
  out->Reset();
  if (staged_.empty() || buffered_rows_ == 0) {
    Reset();
    return Status::kSuccess;
  }
  if (staged_.size() == 1) {
    ASSIGN_OR_RETURN(BufferPin, pin, staging_arena_.FreezeToPin());
    *out = std::move(staged_[0]);
    if (pin) out->AddPin(std::move(pin));
    staged_.clear();
    buffered_rows_ = 0;
    has_indirect_strings_ = false;
    return Status::kSuccess;
  }

  const uint32_t total_rows = buffered_rows_;
  const size_t ncols = staged_.front().ColumnCount();
  const TileArena::Watermark out_mark = out_arena.Mark();
  std::vector<TileColumnView> out_cols;
  RETURN_IF_FAIL(RunAllocSafe([&]() { out_cols.reserve(ncols); },
                              "tile refill column vec alloc failed"));

  for (size_t c = 0; c < ncols; ++c) {
    const TileColumnView& col0 = staged_.front().Col(c);
    if (col0.phys_type.kind == PhysTypeKind::kNull) {
      auto null_col = TileColumnView::MakeConstNull(
          col0.logical_type, col0.phys_type, total_rows, out_arena,
          col0.repr.alias_set);
      if (!null_col.HasValue()) {
        out_arena.Rewind(out_mark);
        return null_col.GetStatus();
      }
      out_cols.push_back(null_col.Value());
      continue;
    }
    uint32_t total_nulls = 0;
    bool any_nulls = false;
    for (const TileView& piece : staged_) {
      const TileColumnView& pcol = piece.Col(c);
      if (pcol.HasNulls()) {
        any_nulls = true;
        total_nulls += pcol.null_count;
      }
    }
    const TileColumnWriter::Options wopts{
        .collation = col0.collation,
        .precision = col0.precision,
        .is_bool = col0.is_bool,
        .is_json = col0.is_json,
        .is_heterogeneous = false,
        .has_mixed_collation = false,
        .zero_null_bitmap = any_nulls,
        .alias_set = col0.repr.alias_set,
    };
    auto writer_or = TileColumnWriter::BeginFlat(out_arena, col0.logical_type,
                                                 col0.phys_type, total_rows,
                                                 any_nulls, wopts);
    if (!writer_or.HasValue()) {
      out_arena.Rewind(out_mark);
      return writer_or.GetStatus();
    }
    TileColumnWriter writer = std::move(writer_or.Value());
    const size_t elem_bytes = col0.phys_type.ElementBytes();
    auto* dst_bytes = static_cast<std::byte*>(writer.Data());
    uint64_t* dst_bm = writer.NullBitmap();
    uint32_t row_off = 0;
    for (const TileView& piece : staged_) {
      const uint32_t prows = piece.PhysicalSize();
      if (prows == 0) continue;
      const TileColumnView& pcol = piece.Col(c);
      std::memcpy(dst_bytes + static_cast<size_t>(row_off) * elem_bytes,
                  pcol.data, static_cast<size_t>(prows) * elem_bytes);
      if (pcol.HasNulls()) {
        CopyBitmapBits(dst_bm, row_off, pcol.null_bm, prows);
      }
      row_off += prows;
    }
    out_cols.push_back(writer.Commit(total_rows, total_nulls));
  }

  RowPosition* out_pos = nullptr;
  if (staged_.front().HasPositions()) {
    auto pos_or = out_arena.AllocTypedPadded<RowPosition>(total_rows, false);
    if (!pos_or.HasValue()) {
      out_arena.Rewind(out_mark);
      return pos_or.GetStatus();
    }
    out_pos = pos_or.Value();
    uint32_t row_off = 0;
    for (const TileView& piece : staged_) {
      const uint32_t prows = piece.PhysicalSize();
      if (prows == 0) continue;
      std::memcpy(out_pos + row_off, piece.Positions(),
                  static_cast<size_t>(prows) * sizeof(RowPosition));
      row_off += prows;
    }
  }

  out->SetColumns(total_rows, std::move(out_cols));
  if (out_pos != nullptr) {
    out->SetPositions(out_pos);
  }
  if (has_indirect_strings_) {
    auto pin_or = staging_arena_.FreezeToPin();
    if (!pin_or.HasValue()) {
      out->Reset();
      out_arena.Rewind(out_mark);
      return pin_or.GetStatus();
    }
    if (pin_or.Value()) out->AddPin(std::move(pin_or.Value()));
  } else {
    staging_arena_.Reset();
  }
  if (coalesced_tiles_out != nullptr) {
    *coalesced_tiles_out += staged_.size();
  }
  staged_.clear();
  buffered_rows_ = 0;
  has_indirect_strings_ = false;
  return Status::kSuccess;
}

}  // namespace tinylamb
