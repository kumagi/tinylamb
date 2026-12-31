/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "table/full_scan_iterator.hpp"

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <new>
#include <numeric>
#include <optional>
#include <ostream>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <type_traits>
#include <unordered_set>
#include <utility>
#include <vector>

#ifdef __x86_64__
#include <immintrin.h>
#endif

#include "common/constants.hpp"
#include "common/scope_exit.hpp"
#include "common/serdes.hpp"
#include "common/status_or.hpp"
#include "iterator_base.hpp"
#include "page/page_manager.hpp"
#include "page/page_ref.hpp"
#include "page/row_page.hpp"
#include "table/lstable_bridge.hpp"
#include "table/table.hpp"
#include "table/tlcs_file.hpp"
#include "transaction/transaction.hpp"

namespace tinylamb {

namespace {

#ifdef __x86_64__
__attribute__((target("avx2"))) inline void BswapCellsAvx2(const char* src,
                                                           int64_t* dst) {
  const __m256i shuffle =
      _mm256_setr_epi8(7, 6, 5, 4, 3, 2, 1, 0, 15, 14, 13, 12, 11, 10, 9, 8, 7,
                       6, 5, 4, 3, 2, 1, 0, 15, 14, 13, 12, 11, 10, 9, 8);
  const __m256i v = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(src));
  _mm256_storeu_si256(reinterpret_cast<__m256i*>(dst),
                      _mm256_shuffle_epi8(v, shuffle));
}
#endif

// Decode `count` consecutive big-endian 8-byte cells into int64_t.
inline void DecodePrefixCells(const char* src, int64_t* dst, size_t count) {
#ifdef __x86_64__
  static const bool kAvx2 = __builtin_cpu_supports("avx2");
  size_t k = 0;
  if (kAvx2) {
    for (; k + 4 <= count; k += 4) {
      BswapCellsAvx2(src + (k * 8), dst + k);
    }
  }
#else
  size_t k = 0;
#endif
  for (; k < count; ++k) {
    uint64_t bits = 0;
    std::memcpy(&bits, src + (k * 8), sizeof(bits));
    dst[k] = static_cast<int64_t>(TINYLAMB_BSWAP64(bits));
  }
}

inline void DecodeMappedPrefixCells(const char* payload, int64_t* dst,
                                    const slot_t* keep_slots, size_t count,
                                    bool identity) {
  if (identity) {
    DecodePrefixCells(payload, dst, count);
    return;
  }
  for (size_t k = 0; k < count; ++k) {
    uint64_t bits = 0;
    std::memcpy(&bits, payload + (sizeof(uint64_t) * keep_slots[k]),
                sizeof(bits));
    dst[k] = static_cast<int64_t>(TINYLAMB_BSWAP64(bits));
  }
}

// Absent page version chains imply physical image is authoritative under latch.
bool PhysicalReadEligible(const Transaction& txn, const Page& page) {
  return txn.IsReadOnly() && !txn.HasPageVersionChains(page.PageID());
}

bool CanStreamStub(const Transaction& txn, const Page& page) {
  return (txn.IsReadOnly() || txn.WriteSetEmpty()) &&
         !txn.HasPageVersionChains(page.PageID());
}

Status CheckBatchTimeout(const Transaction* txn) {
  Status ts = (txn != nullptr && txn->HasStatementTimeout())
                  ? txn->CheckStatementTimeout()
                  : Status::kSuccess;
  return ts == Status::kSuccess ? Transaction::CheckThreadStatementTimeout()
                                : ts;
}

bool CheckVarcharCapacity(const std::vector<uint8_t>& dst, size_t add,
                          Status* status_out) {
  if (add > std::numeric_limits<uint32_t>::max() ||
      dst.size() > std::numeric_limits<uint32_t>::max() - add) {
    *status_out = StatusError(StatusCode::kTooBigData,
                              "batch varchar bytes exceed uint32 offset");
    return false;
  }
  return true;
}

bool AppendBatchVarcharAt(std::string_view sv, size_t index,
                          std::vector<uint8_t>& dst_bytes,
                          std::vector<uint32_t>& dst_ends, Status* status_out) {
  if (!CheckVarcharCapacity(dst_bytes, sv.size(), status_out)) {
    return false;
  }
  if (!sv.empty()) {
    const auto* raw = reinterpret_cast<const unsigned char*>(sv.data());
    dst_bytes.insert(dst_bytes.end(), raw, raw + sv.size());
  }
  if (index == SIZE_MAX) {
    dst_ends.push_back(static_cast<uint32_t>(dst_bytes.size()));
  } else {
    dst_ends[index] = static_cast<uint32_t>(dst_bytes.size());
  }
  return true;
}

bool ConsumeVarcharSpan(const char*& cursor, const char* end,
                        std::string_view* sv_out, Status* err_out) {
  if (static_cast<size_t>(end - cursor) < sizeof(bin_size_t)) {
    *err_out =
        StatusError(StatusCode::kCorrupt, "truncated row varchar header");
    return false;
  }
  bin_size_t len = 0;
  DeserializeU16(cursor, &len);
  cursor += sizeof(len);
  if (std::cmp_less(end - cursor, len)) {
    *err_out =
        StatusError(StatusCode::kCorrupt, "truncated row varchar payload");
    return false;
  }
  if (sv_out != nullptr) {
    *sv_out = std::string_view(cursor, len);
  }
  cursor += len;
  return true;
}

struct FastIntFilter {
  const RuntimeFilterGroup* rf{nullptr};
  const std::unordered_set<int64_t>* kf{nullptr};
  bool is_dense{false}, is_blocked{false}, has_bounds{false};
  uint64_t lo_u{0}, span_u{0}, bb_mask{0};
  const uint64_t* bits{nullptr};
  int64_t bb_lo{0}, bb_hi{0};
  const uint64_t* bb_words{nullptr};

  explicit FastIntFilter(
      const RuntimeFilterGroup* g,
      const std::unordered_set<int64_t>* k = nullptr) noexcept
      : rf(g), kf(k) {
    if (g == nullptr) {
      return;
    }
    is_dense = g->has_dense_bits();
    if (is_dense) {
      lo_u = static_cast<uint64_t>(g->Lo());
      span_u = static_cast<uint64_t>(g->Hi()) - lo_u;
      bits = g->dense_bits_data();
    } else if (g->IsInlineBlockedBloom()) {
      is_blocked = true;
      has_bounds = g->has_bounds();
      bb_lo = g->Lo();
      bb_hi = g->Hi();
      bb_words = g->BlockedBloomWords();
      bb_mask = g->BlockedBloomMask();
    }
  }

  [[nodiscard]] __attribute__((always_inline)) bool Matches(
      int64_t v) const noexcept {
    if (is_dense) {
      const uint64_t off = static_cast<uint64_t>(v) - lo_u;
      return off <= span_u &&
             ((bits[off >> 6] >> (off & 63)) & uint64_t{1}) != 0;
    }
    if (is_blocked) {
      if (has_bounds && (v < bb_lo || v > bb_hi)) {
        return false;
      }
      const uint64_t h = BlockedBloomRuntimeFilter::MixKey(v);
      const uint64_t m = BlockedBloomRuntimeFilter::WordMask(h);
      return (bb_words[(h >> 32U) & bb_mask] & m) == m;
    }
    return rf != nullptr ? !rf->Reject(v) : kf->contains(v);
  }
};

constexpr uint64_t kRfOrderRefreshStride = 16;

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
    keys[i] = ComputeRuntimeFilterOrderKey(filters[i].group, i);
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

bool RangeAlwaysSatisfies(BinaryOperation op, int64_t lo, int64_t hi,
                          int64_t c) noexcept {
  switch (op) {
    case BinaryOperation::kEquals:
      return lo == c && hi == c;
    case BinaryOperation::kNotEquals:
      return hi < c || c < lo;
    case BinaryOperation::kLessThan:
      return hi < c;
    case BinaryOperation::kLessThanEquals:
      return hi <= c;
    case BinaryOperation::kGreaterThan:
      return lo > c;
    case BinaryOperation::kGreaterThanEquals:
      return lo >= c;
    default:
      return false;
  }
}

bool AppendColumnarVarcharSpan(std::span<const uint8_t> src_bytes,
                               std::span<const uint32_t> src_ends_all,
                               uint32_t r0, size_t take,
                               std::vector<uint8_t>& dst_bytes,
                               std::vector<uint32_t>& dst_ends,
                               Status* status_out) {
  if (src_ends_all.size() < r0 + take) {
    *status_out = StatusError(StatusCode::kCorrupt,
                              "columnar VARCHAR ends are incomplete");
    return false;
  }
  const uint32_t src_byte_begin = r0 == 0 ? 0U : src_ends_all[r0 - 1];
  const uint32_t src_byte_end = src_ends_all[r0 + take - 1];
  if (src_byte_end < src_byte_begin || src_byte_end > src_bytes.size()) {
    *status_out = StatusError(StatusCode::kCorrupt,
                              "columnar VARCHAR offsets are out of range");
    return false;
  }
  uint32_t prev_end = src_byte_begin;
  for (size_t r = 0; r < take; ++r) {
    const uint32_t end_r = src_ends_all[r0 + r];
    if (end_r < prev_end || end_r > src_byte_end) {
      *status_out = StatusError(StatusCode::kCorrupt,
                                "columnar VARCHAR offsets are non-monotonic");
      return false;
    }
    prev_end = end_r;
  }
  const uint32_t copy_len = src_byte_end - src_byte_begin;
  if (!CheckVarcharCapacity(dst_bytes, copy_len, status_out)) {
    return false;
  }
  const auto dst_base = static_cast<uint32_t>(dst_bytes.size());
  if (copy_len > 0) {
    dst_bytes.insert(dst_bytes.end(), src_bytes.data() + src_byte_begin,
                     src_bytes.data() + src_byte_end);
  }
  const uint32_t* __restrict src_ends = src_ends_all.data() + r0;
  const size_t old_ends = dst_ends.size();
  dst_ends.resize(old_ends + take);
  uint32_t* __restrict out_ends = dst_ends.data() + old_ends;
  for (size_t r = 0; r < take; ++r) {
    out_ends[r] = dst_base + (src_ends[r] - src_byte_begin);
  }
  return true;
}

}  // namespace

struct FullScanIterator::StubBlockCache {
  TlcsFile::DecodedBlock block;
  TlcsFile::DecodedBlock delta;
  std::vector<TlcsFile::DecodedColumnChunk> free_chunks;
  std::vector<slot_t> col_chunk_idx;
  std::vector<slot_t> output_columns;
  bool output_ready{false};
  std::vector<uint8_t> io_scratch;
  bool has_sparse_cols{false};
  const TlcsFile* read_ctx_owner{nullptr};
  TlcsFile::MmapReadContext read_ctx;

  [[nodiscard]] const TlcsFile::DecodedColumnChunk* ColumnPtr(
      slot_t col) const noexcept {
    if (col >= col_chunk_idx.size()) {
      return nullptr;
    }
    const slot_t idx = col_chunk_idx[col];
    return idx < block.columns.size() ? &block.Column(idx) : nullptr;
  }
};

struct LSTableLazyTransient {
  std::vector<std::unique_ptr<LSTableLazyDecodedBlock>> transient;
  // Shared cached blocks of the current block index, held so CLOCK eviction
  // cannot free them while `lstable_lazy_cols_` points into them.
  std::vector<std::shared_ptr<const LSTableLazyDecodedBlock>> cached;
};

struct FullScanInternal {
  template <size_t MaxN, typename FilterVec>
  [[nodiscard]] static std::span<const uint8_t> RefreshRfOrder(
      const FilterVec& filters,
      FullScanIterator::RuntimeFilterOrderState<MaxN>* state) noexcept {
    const size_t n = filters.size();
    if (n < 2U || n > MaxN) {
      return {};
    }
    const bool init = (state->count != n);
    const bool reeval =
        init || ((++state->batches & (kRfOrderRefreshStride - 1U)) == 0U);
    if (reeval) {
      ComputeRuntimeFilterOrder<MaxN>(filters, &state->order);
      state->count = n;
      if (init) {
        state->batches = 0;
      }
    }
    return std::span<const uint8_t>(state->order.data(), n);
  }

  template <size_t MaxN, typename FilterVec>
  static void ResetAndComputeRfOrder(
      const FilterVec& filters,
      FullScanIterator::RuntimeFilterOrderState<MaxN>* state) noexcept {
    const size_t n = filters.size();
    state->batches = 0;
    if (n < 2U || n > MaxN) {
      state->count = 0;
      return;
    }
    ComputeRuntimeFilterOrder<MaxN>(filters, &state->order);
    state->count = n;
  }

  static void InitScan(FullScanIterator& it, bool typed_batches_only) {
    StatusOr<TableLease> lease = it.table_->AcquireLease(it.txn_->ID());
    if (!lease.HasValue()) {
      it.status_ = lease.GetStatus();
      it.pos_.page_id = ~0ULL;
      return;
    }
    it.table_lease_ = lease.MoveValue();
    if (it.txn_ != nullptr) {
      if (OutOfLineStore* store = it.txn_->OutOfLineStorePtr();
          store != nullptr) {
        it.ool_pin_ = store->AcquirePin();
      }
    }
    if (!it.pos_.IsValid() || it.TryInitLSTableScan()) {
      return;
    }
    // Always take a shared latch even in writable txns; row-level unpinning
    // keeps same-thread mutations safe. Never leave a shared PageRef pinned
    // across InitScan return: PipelineExecutor may pull the first batch on a
    // different worker thread, and PageRef's TLS shared-latch table is
    // thread-affine.
    const ScopeExit release_latch([&it] { it.DropPageLatch(); });
    if (!it.PinPage(it.pos_.page_id)) {
      it.pos_.page_id = ~0ULL;
      return;
    }
    if (!typed_batches_only) {
      it.SeekVisibleRow();
    }
  }

  static void FinishStub(FullScanIterator& it) {
    it.pos_.page_id = ~0ULL;
    it.current_row_.Clear();
    it.stub_row_materialized_ = true;
  }

  static void FailRowScan(FullScanIterator& it, Status st) {
    it.status_ = std::move(st);
    it.txn_->MarkFailed();
    it.pos_.page_id = ~0ULL;
  }

  static void ReleaseScanAcquired(FullScanIterator& it) {
    for (const RowPosition& held : it.scan_acquired_) {
      it.txn_->ReleaseWriteIntent(held);
    }
    it.scan_acquired_.clear();
  }

  static std::optional<std::string_view> FailAndReleaseAcquired(
      FullScanIterator& it, std::optional<Status> st = std::nullopt) {
    ReleaseScanAcquired(it);
    if (st.has_value()) {
      it.status_ = std::move(*st);
    }
    it.pos_.page_id = ~0ULL;
    return std::nullopt;
  }

  static void InvalidateStub(FullScanIterator& it,
                             std::optional<Status> st = std::nullopt) {
    if (st.has_value()) {
      it.status_ = std::move(*st);
    }
    it.pos_.page_id = ~0ULL;
    it.ClearStubBlockState();
  }

  static StatusOr<std::optional<int64_t>> ResolvePeekedInt(
      const Schema& schema, const FullScanIterator::PlannedPeek& peek,
      slot_t col, std::string_view row) {
    if (peek.valid) {
      const auto outcome = FullScanIterator::PeekIntegerPlanned(peek, row);
      if (outcome.kind == FullScanIterator::PeekOutcome::Kind::kValue) {
        return std::optional<int64_t>{outcome.value};
      }
      if (outcome.kind == FullScanIterator::PeekOutcome::Kind::kNull) {
        return std::optional<int64_t>{};
      }
      if (outcome.kind == FullScanIterator::PeekOutcome::Kind::kError) {
        return outcome.status;
      }
    }
    return Row::TryPeekInteger(
        row.data(),  // NOLINT(bugprone-suspicious-stringview-data-usage)
        schema, col);
  }

  static bool AdvanceChain(FullScanIterator& it, page_id_t predecessor,
                           page_id_t next_page) {
    if (it.pages_) {
      ++it.page_index_;
      if (it.page_index_ < it.pages_->size()) {
        it.pos_ = RowPosition((*it.pages_)[it.page_index_], 0);
        return it.PinPage(it.pos_.page_id);
      }
      it.page_.reset();
      return false;
    }
    PageManager* const pm = it.txn_->GetPageManager();
    for (;;) {
      if (next_page == 0) {
        it.page_.reset();
        return false;
      }
      if (pm->CheckTableTailPage(it.txn_->ID(), it.table_->FirstPageId(),
                                 next_page) == Status::kSuccess) {
        it.pos_ = RowPosition(next_page, 0);
        return it.PinPage(next_page);
      }
      it.page_.reset();
      if (pm->TailPageInvisibleToSnapshot(*it.txn_, it.table_->FirstPageId(),
                                          next_page)) {
        return false;
      }
      const Status waited = pm->WaitForTableTailPage(
          *it.txn_, it.table_->FirstPageId(), next_page);
      if (waited != Status::kSuccess) {
        it.status_ = waited;
        return false;
      }
      if (!it.PinPage(predecessor)) {
        return false;
      }
      next_page = (*it.page_)->body.row_page.next_page_id_;
      it.DropPageLatch();
    }
  }

  template <typename Fn>
  static bool ForEachFilterColumn(const FullScanIterator& it, bool check_bounds,
                                  Fn&& fn) {
    const slot_t ncols = it.table_->GetSchema().ColumnCount();
    const auto visit = [&](slot_t col, bool enforce_bounds) {
      return (!enforce_bounds || col < ncols) ? fn(col) : true;
    };
    if ((it.runtime_filter_ != nullptr || it.key_filter_ != nullptr) &&
        it.key_column_.has_value() && !visit(*it.key_column_, check_bounds)) {
      return false;
    }
    for (const auto& f : it.extra_runtime_filters_) {
      if (!visit(f.column, false)) {
        return false;
      }
    }
    for (const auto& vf : it.varchar_runtime_filters_) {
      if (!visit(vf.column, check_bounds)) {
        return false;
      }
    }
    for (const auto& cf : it.composite_runtime_filters_) {
      for (const slot_t c : cf.columns) {
        if (!visit(c, check_bounds)) {
          return false;
        }
      }
    }
    if (it.peek_compares_ != nullptr) {
      for (const IntegerPeekCompare& pred : *it.peek_compares_) {
        if (!visit(pred.column, check_bounds)) {
          return false;
        }
      }
    }
    return true;
  }

  static bool HasNoRowFilters(const FullScanIterator& it) noexcept {
    return it.extra_runtime_filters_.empty() &&
           it.varchar_runtime_filters_.empty() &&
           it.composite_runtime_filters_.empty() &&
           (!it.key_column_.has_value() ||
            (it.runtime_filter_ == nullptr && it.key_filter_ == nullptr));
  }

  template <typename ColResolver>
  static bool EvalCompositeFilter(
      const FullScanIterator::CompositeRuntimeFilter& cf, uint32_t row,
      ColResolver&& resolve_col, std::string& scratch,
      bool* oom_fail_open) noexcept {
    scratch.clear();
    *oom_fail_open = false;
    for (size_t i = 0; i < cf.columns.size(); ++i) {
      const auto* col = resolve_col(cf.columns[i]);
      if (col == nullptr || col->IsNull(row) ||
          (col->type != ValueType::kInt64 && col->type != ValueType::kDate &&
           col->type != ValueType::kTime && col->type != ValueType::kVarChar)) {
        return false;
      }
      try {
        if (col->type == ValueType::kVarChar) {
          AppendTupleKeyString(&scratch, col->VarcharAt(row),
                               cf.case_insensitive[i] != 0);
        } else {
          AppendTupleKeyInt64(&scratch, col->IntAt(row));
        }
      } catch (...) {
        *oom_fail_open = true;
        return true;
      }
    }
    return !cf.group->RejectString(scratch);
  }

  static bool LSTableZoneMapsPass(const FullScanIterator& it,
                                  const LSTablePageBlock& blk) {
    if (blk.row_count == 0) {
      return false;
    }
    if (it.peek_compares_ != nullptr && !it.peek_compares_->empty() &&
        !blk.MatchesZoneMaps(it.peek_compares_, nullptr, std::nullopt, {})) {
      return false;
    }
    const uint64_t remaining = blk.row_count > it.lstable_row_cursor_
                                   ? (blk.row_count - it.lstable_row_cursor_)
                                   : 0U;
    const auto check_rf = [&](slot_t col_id,
                              const RuntimeFilterGroup* rf) -> bool {
      if (rf == nullptr) {
        return true;
      }
      if (rf->RejectsAll()) {
        return false;
      }
      if (!blk.columns.Contains(col_id)) {
        return true;
      }
      const LSTableColumnBlock& col = blk.columns[col_id];
      const bool is_signed_int =
          (col.type == ValueType::kInt64 || col.type == ValueType::kDate ||
           col.type == ValueType::kTime) &&
          !col.is_unsigned;
      if (col.type == ValueType::kNull || (is_signed_int && !col.has_min_max)) {
        rf->RecordSampleRejectedBatch(remaining);
        return false;
      }
      if (rf->IsDynamicallyBypassed()) {
        return true;
      }
      if (is_signed_int && rf->RejectRange(col.min_int, col.max_int)) {
        rf->RecordSampleRejectedBatch(remaining);
        return false;
      }
      return true;
    };
    if (it.key_column_.has_value() &&
        !check_rf(*it.key_column_, it.runtime_filter_)) {
      return false;
    }
    const auto extra_order =
        RefreshRfOrder(it.extra_runtime_filters_, &it.extra_rf_order_);
    for (size_t i = 0; i < it.extra_runtime_filters_.size(); ++i) {
      const auto& erf =
          it.extra_runtime_filters_[extra_order.empty() ? i : extra_order[i]];
      if (!check_rf(erf.column, erf.group)) {
        return false;
      }
    }
    return true;
  }

  static bool StubZoneMapsPass(const FullScanIterator& it,
                               const TlcsFile& tlcs) {
    std::array<std::pair<slot_t, const RuntimeFilterGroup*>, 8> extra_zm{};
    const size_t n = it.FillExtraZoneMaps(&extra_zm, /*skip_bypassed=*/true);
    const RuntimeFilterGroup* prim_rf = it.runtime_filter_;
    if (prim_rf != nullptr && !prim_rf->RejectsAll() &&
        prim_rf->IsDynamicallyBypassed()) {
      prim_rf = nullptr;
    }
    return tlcs.BlockMatchesZoneMaps(
        it.stub_block_idx_, it.peek_compares_, prim_rf, it.key_column_,
        it.varchar_peek_compares_,
        it.table_ != nullptr ? &it.table_->GetSchema() : nullptr,
        std::span{extra_zm.data(), n});
  }

  static bool EnsureStubMatches(FullScanIterator& it) {
    if (!it.stub_matches_computed_) {
      std::vector<slot_t> filter_cols;
      it.GatherStubFilterCols(/*include_keep_cols=*/false, &filter_cols);
      if (!it.EnsureStubBlockColumns(it.stub_block_idx_, it.pos_.page_id,
                                     filter_cols)) {
        return false;
      }
      it.ComputeStubBlockMatches(it.pos_.slot);
    }
    while (it.stub_match_cursor_ < it.stub_match_rows_.size() &&
           it.stub_match_rows_[it.stub_match_cursor_] < it.pos_.slot) {
      ++it.stub_match_cursor_;
    }
    return true;
  }
};

FullScanIterator::~FullScanIterator() {
  FlushMaterializeTelemetry();
  FlushRuntimeFilterRejections();
}

FullScanIterator::FullScanIterator(
    const Table* table, Transaction* txn,
    std::optional<std::vector<slot_t>> projection,
    const std::unordered_set<int64_t>* key_filter,
    std::optional<slot_t> key_column,
    const std::vector<IntegerPeekCompare>* peek_compares, bool lock_rows,
    bool wait_for_write_intent, const RuntimeFilterGroup* runtime_filter,
    ValueType runtime_filter_type, bool typed_batches_only,
    QueryMemoryGrant* grant)
    : table_(table),
      txn_(txn),
      pos_(table_->first_pid_, 0),
      projection_(std::move(projection)),
      key_filter_(key_filter),
      key_column_(key_column),
      peek_compares_(peek_compares),
      runtime_filter_(
          AcceptsColumn(runtime_filter, key_column, runtime_filter_type)),
      runtime_filter_column_(runtime_filter != nullptr ? key_column
                                                       : std::nullopt),
      runtime_filter_type_(runtime_filter_type),
      lock_rows_(lock_rows),
      wait_for_write_intent_(wait_for_write_intent) {
  scan_grant_ = grant;
  FullScanInternal::InitScan(*this, typed_batches_only);
}

FullScanIterator::FullScanIterator(
    const Table* table, Transaction* txn, std::vector<page_id_t> pages,
    std::optional<std::vector<slot_t>> projection,
    const std::unordered_set<int64_t>* key_filter,
    std::optional<slot_t> key_column,
    const std::vector<IntegerPeekCompare>* peek_compares,
    const RuntimeFilterGroup* runtime_filter, ValueType runtime_filter_type,
    QueryMemoryGrant* grant)
    : table_(table),
      txn_(txn),
      pos_(pages.empty() ? ~0ULL : pages.front(), 0),
      projection_(std::move(projection)),
      pages_(std::move(pages)),
      key_filter_(key_filter),
      key_column_(key_column),
      peek_compares_(peek_compares),
      runtime_filter_(
          AcceptsColumn(runtime_filter, key_column, runtime_filter_type)),
      runtime_filter_column_(runtime_filter != nullptr ? key_column
                                                       : std::nullopt),
      runtime_filter_type_(runtime_filter_type) {
  scan_grant_ = grant;
  FullScanInternal::InitScan(*this, /*typed_batches_only=*/false);
}

IteratorBase& FullScanIterator::operator++() {
  if (!pos_.IsValid()) {
    return *this;
  }
  if ((++advance_steps_ & 255U) == 0) {
    if (const Status ts = CheckBatchTimeout(txn_); ts != Status::kSuccess) {
      status_ = ts;
      pos_.page_id = ~0ULL;
      current_row_.Clear();
      return *this;
    }
  }
  if (lstable_store_ != nullptr) {
    if (!CheckLSTableResume()) return *this;
    if (lstable_match_block_idx_ != SIZE_MAX) {
      ++lstable_match_cursor_;
      if (lstable_match_cursor_ < lstable_match_rows_.size()) {
        lstable_row_cursor_ = lstable_match_rows_[lstable_match_cursor_];
        if (const LSTablePageBlock* blk = CurrentLSTableBlock();
            blk != nullptr &&
            LSTableBlockIndex(blk) == lstable_match_block_idx_ &&
            lstable_row_cursor_ < blk->row_count) {
          pos_ = RowPosition(blk->page_id, blk->SlotAt(lstable_row_cursor_));
          lstable_row_materialized_ = false;
          return *this;
        }
        ClearLSTableMatchCache();
        SeekLSTableRow();
        return *this;
      }
      lstable_row_cursor_ = lstable_match_scanned_end_;
      ClearLSTableMatchCache();
      SeekLSTableRow();
      return *this;
    }
    ++lstable_row_cursor_;
    SeekLSTableRow();
    return *this;
  }
  if (!lock_rows_ && stub_block_idx_ != LSTableStore::kInvalidBlockIndex) {
    ++pos_.slot;
    if (pos_.slot >= stub_block_row_count_ && !AdvanceFromStubPage()) {
      FullScanInternal::FinishStub(*this);
      return *this;
    }
    SeekVisibleRow();
    return *this;
  }
  ++pos_.slot;
  if (page_ == nullptr && !PinPage(pos_.page_id)) {
    pos_.page_id = ~0ULL;
    current_row_.Clear();
    return *this;
  }
  SeekVisibleRow();
  return *this;
}

FullScanIterator::PlannedPeek FullScanIterator::BuildPeek(slot_t column) const {
  PlannedPeek peek;
  peek.column = column;
  const Schema& schema = table_->GetSchema();
  if (column >= schema.ColumnCount()) {
    return peek;
  }
  const ValueType type = schema.GetColumn(column).Type();
  if (type != ValueType::kInt64 && type != ValueType::kDate &&
      type != ValueType::kTime) {
    return peek;
  }
  for (slot_t i = 0; i < column; ++i) {
    const ValueType previous = schema.GetColumn(i).Type();
    const auto fixed = static_cast<uint32_t>(FixedSerializedSize(previous));
    if (fixed == 0) {
      peek.variable_skips.push_back({previous, 0});
    } else if (peek.variable_skips.empty()) {
      peek.offset += fixed;
    } else {
      peek.variable_skips.back().fixed_after += fixed;
    }
  }
  peek.valid = true;
  peek.stored_count = schema.ColumnCount();
  return peek;
}

FullScanIterator::PeekOutcome FullScanIterator::PeekIntegerPlanned(
    const PlannedPeek& peek, std::string_view row) {
  constexpr slot_t kNullBitmapFlag = slot_t{1} << 15;
  auto err_outcome = [](Status st) {
    return PeekOutcome{
        .kind = PeekOutcome::Kind::kError, .value = 0, .status = std::move(st)};
  };
  auto trunc = [&] {
    return err_outcome(
        StatusError(StatusCode::kCorrupt, "truncated row image"));
  };
  if (row.size() < sizeof(slot_t)) {
    return trunc();
  }
  const char* const row_data = row.data();
  const char* const row_end = row_data + row.size();
  slot_t encoded_count = 0;
  DeserializeSlot(row_data, &encoded_count);
  if (encoded_count == kRowExtHeaderSentinel) [[unlikely]] {
    return {.kind = PeekOutcome::Kind::kFallback, .value = 0};
  }
  const auto count = static_cast<slot_t>(encoded_count & ~kNullBitmapFlag);
  if (count != peek.stored_count) {
    return err_outcome(
        StatusError(StatusCode::kCorrupt, "row image column count mismatch"));
  }
  if ((encoded_count & kNullBitmapFlag) != 0) {
    return {.kind = PeekOutcome::Kind::kFallback, .value = 0};
  }
  if (sizeof(slot_t) + peek.offset > row.size()) {
    return trunc();
  }
  const char* payload = row_data + sizeof(slot_t) + peek.offset;
  for (const auto& skip : peek.variable_skips) {
    size_t consumed = 0;
    if (skip.type == ValueType::kVarChar) {
      const char* cur = payload;
      Status err;
      if (!ConsumeVarcharSpan(cur, row_end, nullptr, &err)) {
        return err_outcome(std::move(err));
      }
      consumed = static_cast<size_t>(cur - payload);
    } else {
      Status status = Status::kSuccess;
      consumed = Value::SkipSerializedInto(payload, skip.type, &status);
      if (status != Status::kSuccess) [[unlikely]] {
        return err_outcome(std::move(status));
      }
      if (std::cmp_greater(consumed, row_end - payload)) {
        return trunc();
      }
    }
    payload += consumed;
    if (std::cmp_greater(skip.fixed_after, row_end - payload)) {
      return trunc();
    }
    payload += skip.fixed_after;
  }
  if (static_cast<size_t>(row_end - payload) < sizeof(int64_t)) {
    return trunc();
  }
  int64_t key = 0;
  DeserializeInteger(payload, &key);
  return {.kind = PeekOutcome::Kind::kValue, .value = key};
}

StatusOr<bool> FullScanIterator::PassesPeekFilters(std::string_view row) {
  if (peek_compares_ == nullptr || peek_compares_->empty()) {
    return true;
  }
  if (!peek_plan_built_) {
    peek_plan_.reserve(peek_compares_->size());
    for (const IntegerPeekCompare& pred : *peek_compares_) {
      peek_plan_.push_back(BuildPeek(pred.column));
    }
    peek_plan_built_ = true;
  }
  std::optional<slot_t> cached_column;
  bool has_cached_value = false;
  int64_t cached_value = 0;
  for (size_t k = 0; k < peek_compares_->size(); ++k) {
    const IntegerPeekCompare& pred = (*peek_compares_)[k];
    if (!cached_column || *cached_column != pred.column) {
      cached_column = pred.column;
      ASSIGN_OR_RETURN(
          std::optional<int64_t>, peeked,
          FullScanInternal::ResolvePeekedInt(table_->GetSchema(), peek_plan_[k],
                                             pred.column, row));
      has_cached_value = peeked.has_value();
      cached_value = peeked.value_or(0);
    }
    const bool is_unsigned =
        pred.column < table_->GetSchema().ColumnCount() &&
        table_->GetSchema().GetColumn(pred.column).IsUnsigned();
    if (!has_cached_value || !MatchIntegerCompare(cached_value, pred.op,
                                                  pred.constant, is_unsigned)) {
      return false;
    }
  }
  return true;
}

StatusOr<bool> FullScanIterator::PassesExtraRuntimeFilters(
    std::string_view row) {
  const auto order = FullScanInternal::RefreshRfOrder(extra_runtime_filters_,
                                                      &extra_rf_order_);
  for (size_t i = 0; i < extra_runtime_filters_.size(); ++i) {
    const ExtraRuntimeFilter& filter =
        extra_runtime_filters_[order.empty() ? i : order[i]];
    if (filter.group == nullptr) {
      continue;
    }
    if (filter.group->RejectsAll()) {
      ++filter.pending_rejected;
      return false;
    }
    ASSIGN_OR_RETURN(
        std::optional<int64_t>, value,
        Row::TryPeekInteger(
            row.data(),  // NOLINT(bugprone-suspicious-stringview-data-usage)
            table_->GetSchema(), filter.column));
    if (!value || (!filter.group->IsDynamicallyBypassed() &&
                   filter.group->Reject(*value))) {
      ++filter.pending_rejected;
      return false;
    }
  }
  return true;
}

std::optional<std::string_view> FullScanIterator::NextVisibleImage() {
  while (pos_.IsValid()) {
    bool is_stub = (*page_)->body.row_page.IsColumnarStub();
    if (is_stub && (lock_rows_ || !CanStreamStub(*txn_, **page_))) {
      const page_id_t pid = pos_.page_id;
      page_.reset();
      if (const Status h = table_->EnsurePageHydratedIfStub(*txn_, pid);
          h != Status::kSuccess) {
        FullScanInternal::FailRowScan(*this, h);
        return std::nullopt;
      }
      if (!PinPage(pid)) {
        pos_.page_id = ~0ULL;
        return std::nullopt;
      }
      is_stub = (*page_)->body.row_page.IsColumnarStub();
      physical_read_eligible_ = PhysicalReadEligible(*txn_, **page_);
    }
    if (is_stub && stub_decoded_pid_ != pos_.page_id) {
      std::shared_ptr<const TlcsFile> tlcs = table_->GetBackingTlcsStore();
      if (tlcs == nullptr) {
        status_ = StatusError(StatusCode::kNotExists,
                              "stub page missing backing tlcs store");
        pos_.page_id = ~0ULL;
        return std::nullopt;
      }
      // Drop PageRef latch before TlcsFile memory allocation (lock_order rule).
      const page_id_t pid = pos_.page_id;
      page_.reset();
      auto rows = tlcs->GetCachedEncodedBlockByPid(pid, table_->GetSchema());
      if (!rows.HasValue()) {
        status_ = rows.GetStatus();
        pos_.page_id = ~0ULL;
        return std::nullopt;
      }
      stub_decoded_rows_ = rows.MoveValue();
      stub_decoded_pid_ = pid;
      if (!PinPage(pid)) {
        pos_.page_id = ~0ULL;
        return std::nullopt;
      }
      continue;
    }
    if (!physical_read_eligible_.has_value()) {
      physical_read_eligible_ = PhysicalReadEligible(*txn_, **page_);
    }
    const bool physical_read = *physical_read_eligible_;
    while (pos_.slot < (*page_)->body.row_page.RowMax()) {
      std::optional<std::string_view> row;
      const bool already_reserved = lock_rows_ && txn_->HasWriteSet(pos_);
      if (is_stub) {
        if (pos_.slot < stub_decoded_rows_->size() &&
            !(*stub_decoded_rows_)[pos_.slot].empty()) {
          row = std::string_view((*stub_decoded_rows_)[pos_.slot]);
        }
      } else if (lock_rows_) {
        if (!(*page_)->body.row_page.IsSlotOccupied(pos_.slot)) {
          ++pos_.slot;
          continue;
        }
        if (wait_for_write_intent_ && !already_reserved) {
          page_.reset();
        }
        if (!(wait_for_write_intent_ ? txn_->AddWriteSet(pos_)
                                     : txn_->TryAddWriteSet(pos_))) {
          return FullScanInternal::FailAndReleaseAcquired(
              *this, txn_->LastWriteSetFailureStatus());
        }
        if (page_ == nullptr && !PinPage(pos_.page_id)) {
          if (!already_reserved) {
            txn_->ReleaseWriteIntent(pos_);
          }
          return FullScanInternal::FailAndReleaseAcquired(*this);
        }
        StatusOr<std::string_view> version = (*page_)->Read(*txn_, pos_.slot);
        if (!version.HasValue()) {
          if (!already_reserved) {
            txn_->ReleaseWriteIntent(pos_);
          }
          if (version.GetStatus() != Status::kNotExists) {
            return FullScanInternal::FailAndReleaseAcquired(
                *this, version.GetStatus());
          }
          ++pos_.slot;
          continue;
        }
        row = version.Value();
      } else if (physical_read) {
        const RowPage& body = (*page_)->body.row_page;
        if (body.IsSlotOccupied(pos_.slot)) [[likely]] {
          row = body.GetRow(pos_.slot);
        }
      } else {
        StatusOr<std::string_view> version =
            (*page_)->Read(*txn_, pos_.slot, /*resolve_head=*/false);
        if (version.HasValue()) {
          row = version.Value();
        } else if (version.GetStatus() != Status::kNotExists) {
          return FullScanInternal::FailAndReleaseAcquired(*this,
                                                          version.GetStatus());
        }
      }
      if (row.has_value()) {
        bool keep = true;
        if ((runtime_filter_ != nullptr || key_filter_ != nullptr) &&
            key_column_.has_value()) {
          if (runtime_filter_ != nullptr && runtime_filter_->RejectsAll()) {
            keep = false;
            ++pending_rf_rejected_;
          } else {
            if (!key_peek_built_) {
              key_peek_plan_ = BuildPeek(*key_column_);
              key_peek_built_ = true;
            }
            auto peeked = FullScanInternal::ResolvePeekedInt(
                table_->GetSchema(), key_peek_plan_, *key_column_, *row);
            if (!peeked.HasValue()) {
              FullScanInternal::FailRowScan(*this, peeked.GetStatus());
              return std::nullopt;
            }
            const std::optional<int64_t> key = peeked.Value();
            if (runtime_filter_ != nullptr) {
              keep = key.has_value() &&
                     (runtime_filter_->IsDynamicallyBypassed() ||
                      !runtime_filter_->Reject(*key));
              if (!keep) {
                ++pending_rf_rejected_;
              }
            } else {
              keep = key.has_value() && key_filter_->contains(*key);
            }
          }
        }
        if (keep) {
          auto passed = PassesPeekFilters(*row);
          if (passed.HasValue() && passed.Value() &&
              !extra_runtime_filters_.empty()) {
            passed = PassesExtraRuntimeFilters(*row);
          }
          if (!passed.HasValue()) {
            FullScanInternal::FailRowScan(*this, passed.GetStatus());
            return std::nullopt;
          }
          keep = passed.Value();
        }
        if (!keep) {
          if (lock_rows_ && !already_reserved) {
            txn_->ReleaseWriteIntent(pos_);
          }
          ++pos_.slot;
          continue;
        }
        if (lock_rows_ && !already_reserved) {
          scan_acquired_.push_back(pos_);
        }
        return row;
      }
      ++pos_.slot;
    }
    if (!AdvancePage()) {
      break;
    }
  }
  pos_.page_id = ~0ULL;
  return std::nullopt;
}

void FullScanIterator::SeekVisibleRow() {
  const ScopeExit release_latch([this] {
    DropPageLatch();
    FlushRuntimeFilterRejections();
  });
  while (pos_.IsValid()) {
    if (!lock_rows_ && stub_block_idx_ == LSTableStore::kInvalidBlockIndex &&
        page_ != nullptr && (*page_)->body.row_page.IsColumnarStub() &&
        !TryEnterStubPage()) {
      if (!pos_.IsValid()) {
        FullScanInternal::FinishStub(*this);
        return;
      }
      break;
    }
    if (lock_rows_ || stub_block_idx_ == LSTableStore::kInvalidBlockIndex) {
      break;
    }
    if (!stub_zone_maps_pass_ && pos_.slot < stub_block_row_count_) {
      stub_zone_maps_pass_ =
          FullScanInternal::StubZoneMapsPass(*this, *backing_tlcs_);
    }
    if (!stub_zone_maps_pass_ || pos_.slot >= stub_block_row_count_) {
      if (!AdvanceFromStubPage()) {
        FullScanInternal::FinishStub(*this);
        return;
      }
      continue;
    }
    if (stub_all_rows_match_ < 0) {
      stub_all_rows_match_ =
          StubBlockAllRowsMatch(*backing_tlcs_, stub_block_idx_) ? 1 : 0;
    }
    if (stub_all_rows_match_ == 1) {
      stub_row_materialized_ = false;
      return;
    }
    if (!FullScanInternal::EnsureStubMatches(*this)) {
      FullScanInternal::FinishStub(*this);
      return;
    }
    if (stub_match_cursor_ < stub_match_rows_.size()) {
      pos_.slot = static_cast<slot_t>(stub_match_rows_[stub_match_cursor_]);
      stub_row_materialized_ = false;
      return;
    }
    pos_.slot = static_cast<slot_t>(stub_block_row_count_);
    if (!AdvanceFromStubPage()) {
      FullScanInternal::FinishStub(*this);
      return;
    }
  }
  const std::optional<std::string_view> row =
      pos_.IsValid() ? NextVisibleImage() : std::nullopt;
  if (!row.has_value()) {
    current_row_.Clear();
    page_.reset();
    return;
  }
  DeserializeCurrent(*row);
}

bool FullScanIterator::AdvancePage() {
  if (page_ == nullptr || (*page_)->Type() != PageType::kRowPage) {
    status_ = Status::kCorrupt;
    return false;
  }
  const page_id_t predecessor = (*page_)->PageID();
  const page_id_t next_page = (*page_)->body.row_page.next_page_id_;
  return FullScanInternal::AdvanceChain(*this, predecessor, next_page);
}

bool FullScanIterator::PinPage(page_id_t page_id) {
  // Release any previously pinned page latch before acquiring blocks_mu_.
  page_.reset();
  physical_read_eligible_.reset();
  if (const Status visible = txn_->GetPageManager()->CheckTableTailPage(
          txn_->ID(), table_->first_pid_, page_id);
      visible != Status::kSuccess) {
    status_ = visible;
    return false;
  }
  StatusOr<PageRef> ref =
      txn_->GetPageManager()->GetPage(page_id, /*shared=*/true);
  if (!ref.HasValue()) {
    status_ = ref.GetStatus();
    return false;
  }
  if (ref.Value().IsNull() || ref.Value()->Type() != PageType::kRowPage) {
    status_ =
        StatusError(StatusCode::kCorrupt, "full scan reached a non-row page: " +
                                              std::to_string(page_id));
    return false;
  }
  page_ = std::make_unique<PageRef>(ref.MoveValue());
  return true;
}

const RowDecodePlan* FullScanIterator::RowPlan() {
  if (row_plan_failed_ || !projection_.has_value()) {
    return nullptr;
  }
  if (row_plan_.has_value()) {
    return &*row_plan_;
  }
  StatusOr<RowDecodePlan> built =
      RowDecodePlan::Build(table_->schema_, *projection_);
  if (!built.HasValue()) {
    row_plan_failed_ = true;
    return nullptr;
  }
  row_plan_.emplace(built.MoveValue());
  return &*row_plan_;
}

void FullScanIterator::DeserializeCurrent(std::string_view row) {
  const std::vector<slot_t>* const kept =
      projection_.has_value() ? &*projection_ : nullptr;
  const RowDecodePlan* plan = kept != nullptr ? RowPlan() : nullptr;
  StatusOr<size_t> decoded = Status::kCorrupt;
  if (Row::HasOutOfLineRefs(row)) [[unlikely]] {
    const std::string owned_row(row);
    DropPageLatch();
    const TxnOutOfLineResolver resolver = txn_->MakeOutOfLineResolver();
    if (kept != nullptr) {
      decoded = plan != nullptr
                    ? current_row_.TryDeserializePlannedWithResolver(
                          owned_row, *plan, &resolver)
                    : current_row_.TryDeserializeProjectedWithResolver(
                          owned_row, table_->schema_, *kept, &resolver);
    } else {
      decoded = current_row_.TryDeserializeWithResolver(
          owned_row, table_->schema_, &resolver);
    }
  } else if (kept != nullptr) {
    const char* raw =
        row.data();  // NOLINT(bugprone-suspicious-stringview-data-usage)
    decoded = plan != nullptr ? current_row_.TryDeserializePlanned(raw, *plan)
                              : current_row_.TryDeserializeProjected(
                                    raw, table_->schema_, *kept);
  } else {
    decoded = current_row_.TryDeserialize(
        row.data(),  // NOLINT(bugprone-suspicious-stringview-data-usage)
        table_->schema_);
  }
  if (!decoded.HasValue()) {
    status_ = decoded.GetStatus();
    pos_.page_id = ~0ULL;
    current_row_.Clear();
    page_.reset();
  }
}

void FullScanIterator::BuildTypedDecodePlan() {
  typed_slot_types_.clear();
  typed_slot_unsigned_.clear();
  typed_keep_slots_.clear();
  typed_varchar_slot_.clear();
  typed_const_prefix_ = 0;
  typed_const_prefix_end_ = 0;
  const Schema& schema = table_->schema_;
  const std::vector<slot_t>* kept =
      projection_.has_value() ? &*projection_ : nullptr;
  if (kept != nullptr) {
    for (size_t k = 0; k < kept->size(); ++k) {
      if ((*kept)[k] >= schema.ColumnCount() ||
          (k > 0 && (*kept)[k - 1] >= (*kept)[k])) {
        typed_keep_slots_.clear();
        return;
      }
    }
  }
  size_t kept_cursor = 0, varchar_ordinal = 0;
  bool variable_seen = false;
  for (slot_t i = 0; i < schema.ColumnCount(); ++i) {
    const bool keep = kept == nullptr ||
                      (kept_cursor < kept->size() && (*kept)[kept_cursor] == i);
    const Column& col_def = schema.GetColumn(i);
    const ValueType type = col_def.Type();
    if (keep && (col_def.GetCollation() != 0 ||
                 (type != ValueType::kInt64 && type != ValueType::kDate &&
                  type != ValueType::kTime && type != ValueType::kDouble &&
                  type != ValueType::kVarChar && type != ValueType::kBytes))) {
      typed_keep_slots_.clear();
      typed_slot_types_.clear();
      typed_slot_unsigned_.clear();
      typed_varchar_slot_.clear();
      return;
    }
    if (keep) {
      const bool is_vb =
          type == ValueType::kVarChar || type == ValueType::kBytes;
      typed_keep_slots_.push_back(i);
      typed_slot_types_.push_back(type);
      typed_slot_unsigned_.push_back(col_def.IsUnsigned() &&
                                     type == ValueType::kInt64);
      typed_varchar_slot_.push_back(is_vb ? varchar_ordinal++ : SIZE_MAX);
      ++kept_cursor;
    }
    if (type != ValueType::kInt64 && type != ValueType::kDate &&
        type != ValueType::kDouble && (type != ValueType::kTime || keep)) {
      variable_seen = true;
    } else if (!variable_seen) {
      typed_const_prefix_ = i + 1;
    }
  }
  if (typed_const_prefix_ != 0) {
    typed_const_prefix_end_ = sizeof(uint64_t) * typed_const_prefix_;
  }
  typed_prefix_kept_ = 0;
  while (typed_prefix_kept_ < typed_keep_slots_.size() &&
         typed_keep_slots_[typed_prefix_kept_] < typed_const_prefix_) {
    ++typed_prefix_kept_;
  }
  typed_prefix_all_kept_ = !typed_keep_slots_.empty() &&
                           typed_prefix_kept_ == typed_keep_slots_.size();
  typed_prefix_identity_ = true;
  for (size_t k = 0; k < typed_prefix_kept_; ++k) {
    if (typed_keep_slots_[k] != static_cast<slot_t>(k)) {
      typed_prefix_identity_ = false;
      break;
    }
  }
}

size_t FullScanIterator::DecodeNextTypedBatch(TypedCellBatch* batch,
                                              size_t max_rows) {
  batch->Reset();
  if (batch->selection) batch->selection->applied = false;
  if (!pos_.IsValid() || max_rows == 0) {
    return 0;
  }
  if (typed_keep_slots_.empty() && typed_slot_types_.empty()) {
    BuildTypedDecodePlan();
    if (typed_keep_slots_.empty()) {
      return 0;
    }
  }
  if (batch->slot_types.size() != typed_slot_types_.size() ||
      batch->slot_unsigned != typed_slot_unsigned_ ||
      !std::equal(batch->slot_types.begin(), batch->slot_types.end(),
                  typed_slot_types_.begin())) {
    batch->Configure(typed_slot_types_.size(), typed_slot_types_,
                     typed_slot_unsigned_);
  }
  const size_t max_cells =
      std::min(batch->cells.max_size(), batch->nulls.max_size());
  if ((batch->stride != 0 && max_rows > max_cells / batch->stride) ||
      (!batch->varchar_ends.empty() &&
       max_rows > batch->varchar_ends.front().max_size())) {
    status_ = StatusError(StatusCode::kTooBigData,
                          "typed scan batch dimensions exceed capacity");
    pos_.page_id = ~0ULL;
    current_row_.Clear();
    return 0;
  }
  {
    const size_t needed = max_rows * batch->stride;
    if (batch->cells.size() < needed) {
      batch->cells.resize(needed);
      batch->nulls.resize(needed);
    }
    for (auto& ends : batch->varchar_ends) {
      ends.reserve(max_rows);
    }
  }
  if (lstable_store_ != nullptr) {
    if (!CheckLSTableResume()) return 0;
    return DecodeNextTypedBatchFromLSTable(batch, max_rows);
  }
  const Schema& schema = table_->schema_;
  const ScopeExit release_latch([this] {
    DropPageLatch();
    FlushRuntimeFilterRejections();
  });
  size_t count = 0;
  auto fail_batch = [&](Status err) -> size_t {
    status_ = std::move(err);
    pos_.page_id = ~0ULL;
    batch->rows = count;
    return count;
  };
  auto fail_corrupt = [&](const char* msg) -> size_t {
    return fail_batch(StatusError(StatusCode::kCorrupt, msg));
  };
  while (count < max_rows && pos_.IsValid()) {
    if ((++advance_steps_ & 255U) == 0) {
      if (const Status ts = CheckBatchTimeout(txn_); ts != Status::kSuccess) {
        current_row_.Clear();
        return fail_batch(ts);
      }
    }
    if (!lock_rows_ && stub_block_idx_ != LSTableStore::kInvalidBlockIndex) {
      count += DecodeStubBlockBatch(batch, count, max_rows - count);
      continue;
    }
    if (page_ == nullptr && pos_.IsValid() && !PinPage(pos_.page_id)) {
      pos_.page_id = ~0ULL;
      break;
    }
    if (!lock_rows_ && page_ != nullptr &&
        (*page_)->body.row_page.IsColumnarStub() && TryEnterStubPage()) {
      count += DecodeStubBlockBatch(batch, count, max_rows - count);
      continue;
    }
    if (!pos_.IsValid()) {
      break;
    }
    if (batch->columnar_layout) {
      batch->MaterializeColumnarToRowMajor(count);
    }
    for (size_t vs = 0; vs < batch->varchar_dicts.size(); ++vs) {
      if (batch->varchar_dicts[vs] != nullptr) {
        batch->MaterializeDictSlotToBytes(vs);
      }
    }
    // Lean proof: lean/TinylambOpt/Execution/VectorizedJoinAndPruning.lean
    //   (fast_readonly_row_page_filter_eq)
    if (!lock_rows_ && page_ != nullptr &&
        !(*page_)->body.row_page.IsColumnarStub() &&
        typed_const_prefix_ == schema.ColumnCount() &&
        !batch->capture_positions &&
        (peek_compares_ == nullptr || peek_compares_->empty()) &&
        key_filter_ == nullptr) {
      if (!physical_read_eligible_.has_value()) {
        physical_read_eligible_ = PhysicalReadEligible(*txn_, **page_);
      }
      if (*physical_read_eligible_) {
        const RowPage& body = (*page_)->body.row_page;
        const slot_t row_max = body.RowMax(), ncols = schema.ColumnCount();
        const size_t stride = batch->stride, start_count = count;
        const bool has_rf = (runtime_filter_ != nullptr &&
                             key_column_.has_value() && *key_column_ < ncols);
        const bool main_rf_rejects_all =
            has_rf && runtime_filter_->RejectsAll();
        const bool main_rf_bypassed = has_rf && !main_rf_rejects_all &&
                                      runtime_filter_->IsDynamicallyBypassed();
        const bool main_rf_active =
            has_rf && !main_rf_rejects_all && !main_rf_bypassed;
        const FastIntFilter main_rf(main_rf_active ? runtime_filter_ : nullptr);
        const size_t rf_off =
            main_rf_active
                ? (sizeof(slot_t) + (sizeof(uint64_t) * (*key_column_)))
                : 0;
        struct ActiveExtraRf {
          size_t off{0};
          FastIntFilter filter{nullptr};
          const ExtraRuntimeFilter* entry{nullptr};
          bool rejects_all{false};
        };
        std::array<ActiveExtraRf, kMaxExtraRuntimeFilters> active_extras{};
        size_t n_active_extras = 0;
        const auto extra_order = FullScanInternal::RefreshRfOrder(
            extra_runtime_filters_, &extra_rf_order_);
        for (size_t i = 0; i < extra_runtime_filters_.size() &&
                           n_active_extras < active_extras.size();
             ++i) {
          const ExtraRuntimeFilter& erf =
              extra_runtime_filters_[extra_order.empty() ? i : extra_order[i]];
          if (erf.group == nullptr) {
            continue;
          }
          const bool rej_all = erf.group->RejectsAll();
          if (!rej_all && erf.group->IsDynamicallyBypassed()) {
            continue;
          }
          active_extras[n_active_extras++] = {
              .off = sizeof(slot_t) + (sizeof(uint64_t) * erf.column),
              .filter = FastIntFilter(rej_all ? nullptr : erf.group),
              .entry = &erf,
              .rejects_all = rej_all};
        }
        constexpr slot_t kNullFlag = slot_t{1} << 15;
        const size_t min_bytes = sizeof(slot_t) + (sizeof(uint64_t) * ncols);
        int64_t* const cells_data = batch->cells.data();
        uint64_t local_rf_rejected = 0;
        while (pos_.slot < row_max && count < max_rows) {
          if (!body.IsSlotOccupied(pos_.slot)) {
            ++pos_.slot;
            continue;
          }
          const std::string_view sv = body.GetRow(pos_.slot);
          if (sv.size() < min_bytes) [[unlikely]] {
            break;
          }
          const char* const row_base = sv.data();
          slot_t enc = 0;
          const size_t hdr_bytes = DeserializeSlot(row_base, &enc);
          if ((enc & kNullFlag) != 0 || enc != ncols) [[unlikely]] {
            break;
          }
          auto load_i64 = [row_base](size_t off) noexcept {
            uint64_t bits = 0;
            std::memcpy(&bits, row_base + off, sizeof(bits));
            return static_cast<int64_t>(TINYLAMB_BSWAP64(bits));
          };
          if (main_rf_rejects_all ||
              (main_rf_active && !main_rf.Matches(load_i64(rf_off)))) {
            ++local_rf_rejected;
            ++pos_.slot;
            continue;
          }
          bool extra_rej = false;
          for (size_t ei = 0; ei < n_active_extras; ++ei) {
            const ActiveExtraRf& ae = active_extras[ei];
            if (ae.rejects_all || !ae.filter.Matches(load_i64(ae.off))) {
              ++ae.entry->pending_rejected;
              extra_rej = true;
              break;
            }
          }
          if (extra_rej) {
            ++pos_.slot;
            continue;
          }
          DecodeMappedPrefixCells(row_base + hdr_bytes,
                                  cells_data + (count * stride),
                                  typed_keep_slots_.data(), typed_prefix_kept_,
                                  typed_prefix_identity_);
          ++count;
          ++pos_.slot;
        }
        pending_rf_rejected_ += local_rf_rejected;
        if (count > start_count) {
          std::memset(batch->nulls.data() + (start_count * stride), 0,
                      (count - start_count) * stride);
        }
        if (count >= max_rows) {
          break;
        }
      }
    }
    std::optional<std::string_view> row = NextVisibleImage();
    if (!row.has_value()) {
      page_.reset();
      break;
    }
    const size_t index = count, base = index * batch->stride;
    std::memset(batch->nulls.data() + base, 0, batch->stride);
    for (auto& ends : batch->varchar_ends) {
      ends.push_back(static_cast<uint32_t>(ends.empty() ? 0 : ends.back()));
    }
    const char* const row_base =
        row->data();  // NOLINT(bugprone-suspicious-stringview-data-usage)
    const char* const row_end = row_base + row->size();
    const char* cursor = row_base;
    constexpr slot_t kNullBitmapFlag = slot_t{1} << 15;
    if (static_cast<size_t>(row_end - cursor) < sizeof(slot_t)) {
      return fail_corrupt("truncated row image");
    }
    slot_t encoded_count = 0;
    cursor += DeserializeSlot(cursor, &encoded_count);
    auto set_null_slot = [&](size_t kept_slot) {
      batch->nulls[base + kept_slot] = 1;
      batch->any_null = true;
      if (const size_t vs = typed_varchar_slot_[kept_slot]; vs != SIZE_MAX) {
        batch->varchar_ends[vs][index] =
            static_cast<uint32_t>(batch->varchar_bytes[vs].size());
      } else {
        batch->cells[base + kept_slot] = 0;
      }
    };
    auto append_vc = [&](size_t k, std::string_view sv, Status* err) {
      const size_t vs = typed_varchar_slot_[k];
      return AppendBatchVarcharAt(sv, index, batch->varchar_bytes[vs],
                                  batch->varchar_ends[vs], err);
    };
    if (encoded_count == kRowExtHeaderSentinel) [[unlikely]] {
      const std::string owned_row(*row);
      DropPageLatch();
      const TxnOutOfLineResolver resolver = txn_->MakeOutOfLineResolver();
      Row decoded_row;
      const auto st = decoded_row.TryDeserializeProjectedWithResolver(
          owned_row, schema, typed_keep_slots_, &resolver);
      if (!st.HasValue()) {
        return fail_batch(st.GetStatus());
      }
      for (size_t k = 0; k < typed_keep_slots_.size(); ++k) {
        const Value& v = decoded_row[k];
        if (v.IsNull()) {
          set_null_slot(k);
          continue;
        }
        const ValueType vt = typed_slot_types_[k];
        if (vt == ValueType::kInt64 || vt == ValueType::kDate ||
            vt == ValueType::kTime) {
          batch->cells[base + k] = v.value.int_value;
        } else if (vt == ValueType::kDouble) {
          batch->cells[base + k] = std::bit_cast<int64_t>(v.value.double_value);
        } else if (vt == ValueType::kVarChar || vt == ValueType::kBytes) {
          Status err;
          if (!append_vc(k, v.value.varchar_value, &err)) {
            return fail_batch(std::move(err));
          }
        } else {
          return fail_corrupt("typed batch decode met an unplanned type");
        }
      }
    } else {
      const bool has_null = (encoded_count & kNullBitmapFlag) != 0;
      const auto stored_count =
          static_cast<slot_t>(encoded_count & ~kNullBitmapFlag);
      if (stored_count != schema.ColumnCount()) {
        return fail_corrupt("row image column count mismatch");
      }
      const char* bitmap = nullptr;
      if (has_null) {
        const size_t bitmap_bytes = (stored_count + 7) / 8;
        if (std::cmp_less(row_end - cursor, bitmap_bytes)) {
          return fail_corrupt("truncated row nullmap");
        }
        bitmap = cursor;
        cursor += bitmap_bytes;
      }
      size_t kept_cursor = 0;
      slot_t i = 0;
      if (typed_const_prefix_ != 0 && !has_null) {
        if (std::cmp_less(row_end - cursor, typed_const_prefix_end_)) {
          return fail_corrupt("truncated row prefix");
        }
        DecodeMappedPrefixCells(cursor, batch->cells.data() + base,
                                typed_keep_slots_.data(), typed_prefix_kept_,
                                typed_prefix_identity_);
        kept_cursor = typed_prefix_kept_;
        cursor += typed_const_prefix_end_;
        i = typed_const_prefix_;
      }
      for (; i < stored_count && kept_cursor < typed_keep_slots_.size(); ++i) {
        const bool is_null =
            has_null && (bitmap[i / 8] & static_cast<char>(1U << (i % 8))) != 0;
        const bool keep = typed_keep_slots_[kept_cursor] == i;
        if (is_null) {
          if (keep) {
            set_null_slot(kept_cursor++);
          }
          continue;
        }
        const ValueType type = schema.GetColumn(i).Type();
        if (!keep) {
          Status err = Status::kSuccess;
          if (type == ValueType::kVarChar) {
            if (!ConsumeVarcharSpan(cursor, row_end, nullptr, &err)) {
              return fail_batch(std::move(err));
            }
          } else {
            const size_t skipped =
                Value::SkipSerializedInto(cursor, type, &err);
            if (err != Status::kSuccess) [[unlikely]] {
              return fail_batch(std::move(err));
            }
            if (std::cmp_greater(skipped, row_end - cursor)) [[unlikely]] {
              return fail_corrupt("truncated row payload");
            }
            cursor += skipped;
          }
          continue;
        }
        if (type == ValueType::kInt64 || type == ValueType::kDate ||
            type == ValueType::kTime || type == ValueType::kDouble) {
          if (static_cast<size_t>(row_end - cursor) < sizeof(uint64_t)) {
            return fail_corrupt("truncated row fixed-width payload");
          }
          uint64_t bits = 0;
          std::memcpy(&bits, cursor, sizeof(bits));
          const auto decoded = static_cast<int64_t>(TINYLAMB_BSWAP64(bits));
          if (type == ValueType::kTime && !IsValidTimeNanos(decoded)) {
            return fail_corrupt("corrupt TIME value in row payload");
          }
          batch->cells[base + kept_cursor] = decoded;
          cursor += sizeof(bits);
        } else if (type == ValueType::kVarChar || type == ValueType::kBytes) {
          std::string_view sv;
          Status err;
          if (!ConsumeVarcharSpan(cursor, row_end, &sv, &err) ||
              !append_vc(kept_cursor, sv, &err)) {
            return fail_batch(std::move(err));
          }
        } else {
          return fail_corrupt("typed batch decode met an unplanned type");
        }
        ++kept_cursor;
      }
    }
    if (batch->capture_positions) {
      batch->positions.push_back(pos_);
    }
    ++count;
    ++pos_.slot;
    if (!txn_->IsReadOnly() && !pages_) {
      page_.reset();
    }
  }
  if (pos_.IsValid() && !lock_rows_ &&
      (stub_block_idx_ != LSTableStore::kInvalidBlockIndex ||
       (page_ != nullptr && (*page_)->body.row_page.IsColumnarStub()))) {
    SeekVisibleRow();
  }
  FlushRuntimeFilterRejections();
  batch->rows = count;
  return count;
}

IteratorBase& FullScanIterator::operator--() {
  status_ = StatusError(StatusCode::kInvalidArgument,
                        "FullScanIterator does not support operator--");
  FullScanInternal::FinishStub(*this);
  DropPageLatch();
  return *this;
}

void FullScanIterator::DropPageLatch() {
  page_.reset();
  physical_read_eligible_.reset();
}

const RuntimeFilterGroup* FullScanIterator::AcceptsColumn(
    const RuntimeFilterGroup* group, std::optional<slot_t> column,
    ValueType type) const {
  if (group == nullptr || !column.has_value()) {
    return nullptr;
  }
  const Schema& schema = table_->GetSchema();
  if (*column >= schema.ColumnCount()) {
    return nullptr;
  }
  const ValueType declared = schema.GetColumn(*column).Type();
  if ((declared != ValueType::kInt64 && declared != ValueType::kDate &&
       declared != ValueType::kTime) ||
      (declared != type && !group->RejectsAll())) {
    return nullptr;
  }
  return group;
}

void FullScanIterator::AddExtraRuntimeFilter(const RuntimeFilterGroup* group,
                                             slot_t column, ValueType type) {
  const RuntimeFilterGroup* accepted =
      AcceptsColumn(group, std::optional<slot_t>(column), type);
  if (accepted == nullptr ||
      extra_runtime_filters_.size() >= kMaxExtraRuntimeFilters) {
    return;
  }
  extra_runtime_filters_.push_back(
      ExtraRuntimeFilter{.group = accepted, .column = column});
  FullScanInternal::ResetAndComputeRfOrder(extra_runtime_filters_,
                                           &extra_rf_order_);
  RefreshLSTableStoreForFilterColumns();
  ReseekWithRuntimeFilters();
}

namespace {
alignas(64) std::atomic<uint64_t> g_materialized_rows{0};
alignas(64) std::atomic<uint64_t> g_materialized_varchar_bytes{0};
constexpr uint64_t kMaterializeFlushThreshold = 1024;
}  // namespace

void FullScanIterator::FlushMaterializeTelemetry() const noexcept {
  if (local_materialized_rows_ > 0) {
    g_materialized_rows.fetch_add(local_materialized_rows_,
                                  std::memory_order_relaxed);
    local_materialized_rows_ = 0;
  }
  if (local_materialized_varchar_bytes_ > 0) {
    g_materialized_varchar_bytes.fetch_add(local_materialized_varchar_bytes_,
                                           std::memory_order_relaxed);
    local_materialized_varchar_bytes_ = 0;
  }
}

void FullScanIterator::FlushRuntimeFilterRejections() const noexcept {
  if (pending_rf_rejected_ > 0) {
    if (runtime_filter_ != nullptr) {
      runtime_filter_->RecordRejected(pending_rf_rejected_);
    }
    pending_rf_rejected_ = 0;
  }
  const auto flush_vec = [](const auto& vec) {
    for (const auto& entry : vec) {
      if (entry.pending_rejected > 0) {
        entry.group->RecordRejected(entry.pending_rejected);
        entry.pending_rejected = 0;
      }
    }
  };
  flush_vec(extra_runtime_filters_);
  flush_vec(varchar_runtime_filters_);
  flush_vec(composite_runtime_filters_);
}

void FullScanIterator::ResetMaterializeTelemetry() noexcept {
  g_materialized_rows.store(0, std::memory_order_relaxed);
  g_materialized_varchar_bytes.store(0, std::memory_order_relaxed);
}

FullScanIterator::MaterializeTelemetry
FullScanIterator::GetMaterializeTelemetry() noexcept {
  return {
      .materialized_rows = g_materialized_rows.load(std::memory_order_relaxed),
      .materialized_varchar_bytes =
          g_materialized_varchar_bytes.load(std::memory_order_relaxed)};
}

void FullScanIterator::AddVarcharRuntimeFilter(const RuntimeFilterGroup* group,
                                               slot_t column) {
  if (group == nullptr || (!group->HasStringFilter() && !group->RejectsAll()) ||
      varchar_runtime_filters_.size() >= kMaxVarcharRuntimeFilters) {
    return;
  }
  const Schema& schema = table_->GetSchema();
  if (column >= schema.ColumnCount() ||
      schema.GetColumn(column).Type() != ValueType::kVarChar) {
    return;
  }
  varchar_runtime_filters_.push_back({.group = group, .column = column});
  FullScanInternal::ResetAndComputeRfOrder(varchar_runtime_filters_,
                                           &varchar_rf_order_);
  RefreshLSTableStoreForFilterColumns();
  ClearLSTableMatchCache();
  if (EnforcesVarcharRuntimeFilters()) {
    ReseekWithRuntimeFilters();
  }
}

bool FullScanIterator::EnforcesVarcharRuntimeFilters() const noexcept {
  return lstable_store_ != nullptr
             ? std::ranges::all_of(
                   varchar_runtime_filters_,
                   [&](const ExtraRuntimeFilter& vf) {
                     return lstable_store_->HasColumn(vf.column);
                   })
             : (stub_block_idx_ != LSTableStore::kInvalidBlockIndex);
}

void FullScanIterator::AddCompositeRuntimeFilter(
    const RuntimeFilterGroup* group, const std::vector<slot_t>& columns,
    const std::vector<uint8_t>& case_insensitive) {
  if (group == nullptr || (!group->HasStringFilter() && !group->RejectsAll()) ||
      columns.size() < 2 || columns.size() != case_insensitive.size() ||
      composite_runtime_filters_.size() >= kMaxCompositeRuntimeFilters) {
    return;
  }
  const Schema& schema = table_->GetSchema();
  for (const slot_t col : columns) {
    if (col >= schema.ColumnCount()) {
      return;
    }
    const Column& cdef = schema.GetColumn(col);
    if (cdef.IsUnsigned() ||
        (cdef.Type() != ValueType::kInt64 && cdef.Type() != ValueType::kDate &&
         cdef.Type() != ValueType::kTime &&
         cdef.Type() != ValueType::kVarChar)) {
      return;
    }
  }
  composite_runtime_filters_.push_back({group, columns, case_insensitive});
  FullScanInternal::ResetAndComputeRfOrder(composite_runtime_filters_,
                                           &composite_rf_order_);
  RefreshLSTableStoreForFilterColumns();
  ClearLSTableMatchCache();
  if (EnforcesCompositeRuntimeFilters()) {
    ReseekWithRuntimeFilters();
  }
}

bool FullScanIterator::EnforcesCompositeRuntimeFilters() const noexcept {
  return lstable_store_ != nullptr
             ? std::ranges::all_of(
                   composite_runtime_filters_,
                   [&](const CompositeRuntimeFilter& cf) {
                     return std::ranges::all_of(cf.columns, [&](slot_t col) {
                       return lstable_store_->HasColumn(col);
                     });
                   })
             : (stub_block_idx_ != LSTableStore::kInvalidBlockIndex);
}

void FullScanIterator::SetRuntimeFilter(const RuntimeFilterGroup* group,
                                        slot_t column, ValueType type) {
  FlushRuntimeFilterRejections();
  const RuntimeFilterGroup* prev_filter = runtime_filter_;
  runtime_filter_ = AcceptsColumn(group, std::optional<slot_t>(column), type);
  runtime_filter_type_ = type;
  runtime_filter_column_ =
      runtime_filter_ != nullptr ? std::optional<slot_t>(column) : std::nullopt;
  if (runtime_filter_ != nullptr) {
    key_column_ = runtime_filter_column_;
    key_filter_ = nullptr;
    key_peek_built_ = false;
    RefreshLSTableStoreForFilterColumns();
  }
  if (runtime_filter_ != nullptr || prev_filter != nullptr) {
    ReseekWithRuntimeFilters();
  }
}

void FullScanIterator::SetVarcharPeekCompares(
    const std::vector<VarcharPeekCompare>* peeks) {
  const bool had_peeks =
      varchar_peek_compares_ != nullptr && !varchar_peek_compares_->empty();
  varchar_peek_compares_ = peeks;
  if ((varchar_peek_compares_ != nullptr && !varchar_peek_compares_->empty()) ||
      had_peeks) {
    ReseekWithRuntimeFilters();
  }
}

void FullScanIterator::ReseekWithRuntimeFilters() {
  if (!pos_.IsValid()) {
    return;
  }
  if (lstable_store_ != nullptr) {
    SeekLSTableRow(/*force_zone_maps=*/true);
    return;
  }
  if (!lock_rows_ && stub_block_idx_ != LSTableStore::kInvalidBlockIndex) {
    if (stub_cache_ != nullptr && stub_cache_->has_sparse_cols) {
      stub_cache_->block.pid = 0;
      stub_cache_->block.block_index = LSTableStore::kInvalidBlockIndex;
      stub_cache_->has_sparse_cols = false;
    }
    stub_zone_maps_pass_ = false;
    stub_all_rows_match_ = -1;
    stub_matches_computed_ = false;
    stub_match_cursor_ = 0;
    stub_match_rows_.clear();
    stub_row_materialized_ = false;
    SeekVisibleRow();
    return;
  }
  if (page_ == nullptr && !PinPage(pos_.page_id)) {
    pos_.page_id = ~0ULL;
    current_row_.Clear();
    return;
  }
  SeekVisibleRow();
}

std::vector<slot_t> FullScanIterator::CollectNeededLSTableColumns() const {
  std::vector<slot_t> cols;
  if (projection_.has_value()) {
    cols.insert(cols.end(), projection_->begin(), projection_->end());
  }
  FullScanInternal::ForEachFilterColumn(*this, false, [&](slot_t c) {
    cols.push_back(c);
    return true;
  });
  return cols;
}

bool FullScanIterator::AllRequiredLSTableColumnsPresent(
    const LSTableStore& store) const {
  const slot_t col_count = table_->GetSchema().ColumnCount();
  if (!projection_.has_value()) {
    if (store.loaded_columns.empty()) {
      return true;
    }
    for (slot_t c = 0; c < col_count; ++c) {
      if (!store.HasColumn(c)) {
        return false;
      }
    }
    return true;
  }
  return std::ranges::all_of(CollectNeededLSTableColumns(), [&](slot_t c) {
    return c < col_count && store.HasColumn(c);
  });
}

void FullScanIterator::RefreshLSTableStoreForFilterColumns() {
  if (lstable_store_ == nullptr || table_ == nullptr || txn_ == nullptr ||
      AllRequiredLSTableColumnsPresent(*lstable_store_)) {
    return;
  }
  std::vector<slot_t> req_cols = CollectNeededLSTableColumns();
  auto store = GetOrBuildLSTableStore(
      *txn_, *table_, /*allow_lazy_build=*/false,
      projection_.has_value() ? &req_cols : nullptr, /*allow_block_lazy=*/true);
  if (store == nullptr ||
      store->layout_generation != lstable_store_->layout_generation ||
      store->first_pid != lstable_store_->first_pid ||
      store->blocks.size() != lstable_store_->blocks.size() ||
      !AllRequiredLSTableColumnsPresent(*store) ||
      (pages_.has_value() && std::ranges::any_of(*pages_, [&](page_id_t pid) {
         return store->FindBlock(pid) == nullptr;
       }))) {
    return;
  }
  lstable_store_ = std::move(store);
  ResetLSTableLazyCache(SIZE_MAX);
}

bool FullScanIterator::TryInitLSTableScan() {
  if (table_ == nullptr || txn_ == nullptr || lock_rows_ || txn_->IsFailed() ||
      table_->RowsRewrittenInPlace() ||
      (projection_.has_value() && RowPlan() == nullptr)) {
    return false;
  }
  std::vector<slot_t> req_cols;
  if (projection_.has_value()) {
    req_cols = CollectNeededLSTableColumns();
  }
  auto store = GetOrBuildLSTableStore(
      *txn_, *table_, /*allow_lazy_build=*/false,
      projection_.has_value() ? &req_cols : nullptr, /*allow_block_lazy=*/true);
  if (store == nullptr ||
      store->layout_generation != table_->LayoutGeneration() ||
      store->first_pid != table_->FirstPageId() ||
      !AllRequiredLSTableColumnsPresent(*store)) {
    return false;
  }
  if (store->uncommitted_owner_txn != 0
          ? (store->uncommitted_owner_txn != txn_->ID())
          : (!txn_->IsReadOnly() && !txn_->WriteSetEmpty())) {
    return false;
  }
  const bool check_chains =
      store->uncommitted_owner_txn == 0 && txn_->HasAnyPageVersionChains();
  const auto& check_pids = pages_.has_value() ? *pages_ : store->page_ids;
  for (const page_id_t pid : check_pids) {
    if ((check_chains && txn_->HasPageVersionChains(pid)) ||
        (pages_.has_value() && store->FindBlock(pid) == nullptr)) {
      return false;
    }
  }
  lstable_store_ = std::move(store);
  lstable_owner_ = txn_->ID();
  lstable_snapshot_ts_ = txn_->SnapshotTimestamp();
  lstable_page_cursor_ = 0;
  lstable_row_cursor_ = 0;
  lstable_row_materialized_ = true;
  lstable_lazy_cols_.assign(table_->GetSchema().ColumnCount(), nullptr);
  ResetLSTableLazyCache(SIZE_MAX);
  SeekLSTableRow();
  return true;
}

bool FullScanIterator::CheckLSTableResume() {
  // Opening the iterator checked every requested page and pinned immutable
  // data for this snapshot. Other writers cannot change that image, but our
  // own writes are immediately visible and can invalidate even a pruned row.
  // A continuation cannot safely restart the scan after returning a prefix.
  if (txn_->ID() == lstable_owner_ &&
      txn_->SnapshotTimestamp() == lstable_snapshot_ts_ &&
      txn_->IsManagerAttached() && !txn_->IsFinished() && !txn_->IsFailed() &&
      (txn_->IsReadOnly() || txn_->WriteSetEmpty() ||
       table_->LayoutGeneration() == lstable_store_->layout_generation))
    return true;
  status_ = StatusError(StatusCode::kConflicts,
                        "transaction changed during columnar scan");
  pos_.page_id = ~0ULL;
  current_row_.Clear();
  lstable_row_materialized_ = true;
  ResetLSTableLazyCache(SIZE_MAX);
  return false;
}

const LSTablePageBlock* FullScanIterator::CurrentLSTableBlock() const noexcept {
  if (lstable_store_ == nullptr) {
    return nullptr;
  }
  if (pages_.has_value()) {
    return lstable_page_cursor_ < pages_->size()
               ? lstable_store_->FindBlock((*pages_)[lstable_page_cursor_])
               : nullptr;
  }
  return lstable_page_cursor_ < lstable_store_->blocks.size()
             ? &lstable_store_->blocks[lstable_page_cursor_]
             : nullptr;
}

size_t FullScanIterator::FillExtraZoneMaps(
    std::array<std::pair<slot_t, const RuntimeFilterGroup*>, 8>* out,
    bool skip_bypassed) const noexcept {
  const auto extra_order = FullScanInternal::RefreshRfOrder(
      extra_runtime_filters_, &extra_rf_order_);
  size_t n_out = 0;
  for (size_t ei = 0; ei < extra_runtime_filters_.size() && n_out < out->size();
       ++ei) {
    const ExtraRuntimeFilter& erf =
        extra_runtime_filters_[extra_order.empty() ? ei : extra_order[ei]];
    if (skip_bypassed && erf.group != nullptr && !erf.group->RejectsAll() &&
        erf.group->IsDynamicallyBypassed()) {
      continue;
    }
    (*out)[n_out++] = {erf.column, erf.group};
  }
  return n_out;
}

template <typename ColResolver>
bool FullScanIterator::MatchColumnarRow(
    uint32_t row, ColResolver&& resolve_col) const noexcept {
  if ((runtime_filter_ != nullptr || key_filter_ != nullptr) &&
      key_column_.has_value()) {
    if (runtime_filter_ != nullptr && runtime_filter_->RejectsAll()) {
      ++pending_rf_rejected_;
      return false;
    }
    const auto* col = resolve_col(*key_column_);
    if (col == nullptr || col->IsNull(row) ||
        (col->type != ValueType::kInt64 && col->type != ValueType::kDate &&
         col->type != ValueType::kTime)) {
      return false;
    }
    if (runtime_filter_ != nullptr) {
      if (!runtime_filter_->IsDynamicallyBypassed() &&
          runtime_filter_->Reject(col->IntAt(row))) {
        ++pending_rf_rejected_;
        return false;
      }
    } else if (!key_filter_->contains(col->IntAt(row))) {
      return false;
    }
  }
  const auto extra_order = FullScanInternal::RefreshRfOrder(
      extra_runtime_filters_, &extra_rf_order_);
  for (size_t ei = 0; ei < extra_runtime_filters_.size(); ++ei) {
    const ExtraRuntimeFilter& filter =
        extra_runtime_filters_[extra_order.empty() ? ei : extra_order[ei]];
    if (filter.group == nullptr) {
      continue;
    }
    if (filter.group->RejectsAll()) {
      ++filter.pending_rejected;
      return false;
    }
    const auto* col = resolve_col(filter.column);
    if (col == nullptr || col->IsNull(row) ||
        (col->type != ValueType::kInt64 && col->type != ValueType::kDate &&
         col->type != ValueType::kTime) ||
        (!filter.group->IsDynamicallyBypassed() &&
         filter.group->Reject(col->IntAt(row)))) {
      ++filter.pending_rejected;
      return false;
    }
  }
  const auto vf_order = FullScanInternal::RefreshRfOrder(
      varchar_runtime_filters_, &varchar_rf_order_);
  for (size_t vfi = 0; vfi < varchar_runtime_filters_.size(); ++vfi) {
    const ExtraRuntimeFilter& vf =
        varchar_runtime_filters_[vf_order.empty() ? vfi : vf_order[vfi]];
    if (lstable_store_ != nullptr && !lstable_store_->HasColumn(vf.column)) {
      continue;
    }
    if (vf.group->RejectsAll()) {
      ++vf.pending_rejected;
      return false;
    }
    const auto* col = resolve_col(vf.column);
    if (col == nullptr || col->IsNull(row) ||
        col->type != ValueType::kVarChar ||
        (!vf.group->IsDynamicallyBypassed() &&
         vf.group->RejectString(col->VarcharAt(row)))) {
      ++vf.pending_rejected;
      return false;
    }
  }
  const auto cf_order = FullScanInternal::RefreshRfOrder(
      composite_runtime_filters_, &composite_rf_order_);
  for (size_t cfi = 0; cfi < composite_runtime_filters_.size(); ++cfi) {
    const CompositeRuntimeFilter& cf =
        composite_runtime_filters_[cf_order.empty() ? cfi : cf_order[cfi]];
    if (lstable_store_ != nullptr &&
        !std::ranges::all_of(cf.columns, [&](slot_t col) {
          return lstable_store_->HasColumn(col);
        })) {
      continue;
    }
    if (cf.group->RejectsAll()) {
      ++cf.pending_rejected;
      return false;
    }
    if (cf.group->IsDynamicallyBypassed()) {
      for (const slot_t c : cf.columns) {
        const auto* col = resolve_col(c);
        if (col == nullptr || col->IsNull(row) ||
            (col->type != ValueType::kInt64 && col->type != ValueType::kDate &&
             col->type != ValueType::kTime &&
             col->type != ValueType::kVarChar)) {
          ++cf.pending_rejected;
          return false;
        }
      }
      continue;
    }
    bool oom_fail_open = false;
    if (!FullScanInternal::EvalCompositeFilter(
            cf, row, resolve_col, composite_tuple_scratch_, &oom_fail_open) &&
        !oom_fail_open) {
      ++cf.pending_rejected;
      return false;
    }
  }
  if (peek_compares_ != nullptr) {
    for (const IntegerPeekCompare& pred : *peek_compares_) {
      const auto* col = resolve_col(pred.column);
      if (col == nullptr || col->IsNull(row) ||
          (col->type != ValueType::kInt64 && col->type != ValueType::kDate &&
           col->type != ValueType::kTime) ||
          !MatchIntegerCompare(col->IntAt(row), pred.op, pred.constant,
                               col->is_unsigned)) {
        return false;
      }
    }
  }
  return true;
}

template <typename ColResolver>
void FullScanIterator::MaterializeColumnarRow(std::span<const slot_t> cols,
                                              uint32_t row,
                                              ColResolver&& resolve_col) const {
  current_row_.values_.resize(cols.size());
  for (size_t k = 0; k < cols.size(); ++k) {
    const slot_t col_idx = cols[k];
    const auto& col = *resolve_col(col_idx);
    if (col.IsNull(row)) {
      current_row_.values_[k] = Value();
      continue;
    }
    switch (col.type) {
      case ValueType::kInt64:
        current_row_.values_[k] = Value(col.IntAt(row));
        if (col.is_unsigned) {
          current_row_.values_[k].SetUnsigned();
        }
        break;
      case ValueType::kDate:
        current_row_.values_[k] = Value::DateFromDays(col.IntAt(row));
        break;
      case ValueType::kTime:
        current_row_.values_[k] = Value::TimeFromNanos(col.IntAt(row));
        break;
      case ValueType::kTimestamp:
        current_row_.values_[k] = Value::Timestamp(col.TimestampAt(row));
        break;
      case ValueType::kDatetime:
        current_row_.values_[k] = Value::Datetime(col.TimestampAt(row));
        break;
      case ValueType::kNumeric:
        current_row_.values_[k] = Value::Numeric(col.NumericAt(row));
        break;
      case ValueType::kDouble: {
        double d = 0.0;
        const int64_t bits = col.IntAt(row);
        std::memcpy(&d, &bits, sizeof(d));
        current_row_.values_[k] = Value(d);
        break;
      }
      case ValueType::kVarChar: {
        const std::string_view sv = col.VarcharAt(row);
        local_materialized_varchar_bytes_ += sv.size();
        current_row_.values_[k] = Value(std::string(sv));
        if (col_idx < table_->schema_.ColumnCount()) {
          const Column& sc = table_->schema_.GetColumn(col_idx);
          if (sc.GetCollation() != 0) {
            current_row_.values_[k].SetCollation(sc.GetCollation());
          }
        }
        break;
      }
      case ValueType::kBytes: {
        const std::string_view sv = col.VarcharAt(row);
        local_materialized_varchar_bytes_ += sv.size();
        current_row_.values_[k] = Value::Bytes(sv);
        if (col_idx < table_->schema_.ColumnCount() &&
            table_->schema_.GetColumn(col_idx).IsVector()) {
          current_row_.values_[k].SetVector();
        }
        break;
      }
      default:
        current_row_.values_[k] = Value();
        break;
    }
  }
  if (++local_materialized_rows_ >= kMaterializeFlushThreshold) {
    FlushMaterializeTelemetry();
  }
}

namespace {

template <bool Dense, typename ColResolver>
bool EmitColumnarSlice(TypedCellBatch* batch, size_t count_offset, uint32_t r0,
                       const uint32_t* match_rows, size_t n,
                       const std::vector<slot_t>& keep_slots,
                       const std::vector<size_t>& varchar_slots,
                       ColResolver&& resolve_col, Status* status) {
  const size_t stride = batch->stride;
  const bool use_columnar =
      batch->prefer_columnar && (count_offset == 0 || batch->columnar_layout);
  if (use_columnar) {
    batch->columnar_layout = true;
    if (batch->col_cells.size() < stride) {
      batch->col_cells.resize(stride);
    }
  } else {
    std::memset(batch->nulls.data() + (count_offset * stride), 0, n * stride);
  }
  const auto row_of = [&](size_t i) noexcept -> size_t {
    if constexpr (Dense) {
      return r0 + i;
    } else {
      return r0 + match_rows[i];
    }
  };
  for (size_t k = 0; k < keep_slots.size(); ++k) {
    const auto col = resolve_col(keep_slots[k]);
    const size_t vslot = varchar_slots[k];
    if (vslot == SIZE_MAX) {
      if (use_columnar) {
        auto& col_dst = batch->col_cells[k];
        if (col_dst.size() < count_offset + n) {
          col_dst.resize(count_offset + n);
        }
        int64_t* __restrict dst = col_dst.data() + count_offset;
        if constexpr (Dense) {
          col.MaterializeIntSlice(r0, n, dst);
        } else {
          const bool raw = col.HasRawIntCells();
          if (raw) {
            const int64_t* __restrict src = col.int_cells;
            for (size_t i = 0; i < n; ++i) {
              dst[i] = src[row_of(i)];
            }
          } else {
            for (size_t i = 0; i < n; ++i) {
              dst[i] = col.IntAt(row_of(i));
            }
          }
        }
        continue;
      }
      if constexpr (Dense) {
        if (stride == 1) {
          col.MaterializeIntSlice(r0, n, batch->cells.data() + count_offset);
          continue;
        }
      }
      int64_t* __restrict dst =
          batch->cells.data() + (count_offset * stride) + k;
      const bool raw = col.HasRawIntCells();
      for (size_t i = 0; i < n; ++i) {
        const size_t r = row_of(i);
        dst[i * stride] = raw ? col.int_cells[r] : col.IntAt(r);
      }
      continue;
    }
    auto& dst_bytes = batch->varchar_bytes[vslot];
    auto& dst_ends = batch->varchar_ends[vslot];
    if (batch->slot_types[k] == ValueType::kVarChar &&
        col.template TryEmitDictCodes<Dense>(
            r0, match_rows, n, count_offset, &batch->varchar_dicts[vslot],
            &batch->varchar_dict_codes[vslot],
            &batch->varchar_dict_code_bytes[vslot],
            &batch->varchar_dict_ids[vslot], &batch->varchar_dict_gens[vslot],
            &batch->varchar_dict_ordered[vslot])) {
      continue;
    }
    if (batch->varchar_dicts[vslot] != nullptr) {
      batch->MaterializeDictSlotToBytes(vslot);
    }
    if (col.template TryEmitSingleByte<Dense>(r0, match_rows, n, dst_bytes,
                                              dst_ends, status)) {
      if (!status->ok()) {
        return false;
      }
      continue;
    }
    if constexpr (Dense) {
      if (col.UseRawVarCharBulk(r0 + n)) {
        if (!AppendColumnarVarcharSpan(col.RawVarCharBytes(),
                                       col.RawVarCharEnds(), r0, n, dst_bytes,
                                       dst_ends, status)) {
          return false;
        }
        continue;
      }
    }
    for (size_t i = 0; i < n; ++i) {
      if (!AppendBatchVarcharAt(col.VarcharAt(row_of(i)), SIZE_MAX, dst_bytes,
                                dst_ends, status)) {
        return false;
      }
    }
  }
  return true;
}

}  // namespace

template <typename ColResolver, typename PosFn>
bool FullScanIterator::EmitColumnarRowAt(TypedCellBatch* batch,
                                         size_t count_idx, uint32_t row,
                                         ColResolver&& resolve_col,
                                         PosFn&& pos_fn) {
  if (batch->columnar_layout) {
    batch->MaterializeColumnarToRowMajor(count_idx);
  }
  const size_t stride = batch->stride, base = count_idx * stride;
  std::memset(batch->nulls.data() + base, 0, stride);
  for (size_t k = 0; k < typed_keep_slots_.size(); ++k) {
    const auto& col = resolve_col(typed_keep_slots_[k]);
    const size_t vslot = typed_varchar_slot_[k];
    if (vslot != SIZE_MAX && batch->varchar_dicts[vslot] != nullptr) {
      batch->MaterializeDictSlotToBytes(vslot);
    }
    if (col.IsNull(row)) {
      batch->nulls[base + k] = 1;
      batch->any_null = true;
      if (vslot != SIZE_MAX) {
        batch->varchar_ends[vslot].push_back(
            static_cast<uint32_t>(batch->varchar_bytes[vslot].size()));
      } else {
        batch->cells[base + k] = 0;
      }
    } else if (vslot == SIZE_MAX) {
      batch->cells[base + k] = col.IntAt(row);
    } else if (!AppendBatchVarcharAt(col.VarcharAt(row), SIZE_MAX,
                                     batch->varchar_bytes[vslot],
                                     batch->varchar_ends[vslot], &status_)) {
      return false;
    }
  }
  if (batch->capture_positions) {
    pos_fn(batch->positions);
  }
  return true;
}

size_t FullScanIterator::LSTableBlockIndex(
    const LSTablePageBlock* blk) const noexcept {
  return (lstable_store_ == nullptr || blk == nullptr ||
          lstable_store_->blocks.empty())
             ? SIZE_MAX
             : static_cast<size_t>(blk - lstable_store_->blocks.data());
}

void FullScanIterator::ClearLSTableMatchCache() const noexcept {
  lstable_match_block_idx_ = SIZE_MAX;
  lstable_match_scanned_end_ = 0;
  lstable_match_cursor_ = 0;
  lstable_match_rows_.clear();
}

void FullScanIterator::ResetLSTableLazyCache(size_t bi) const noexcept {
  if (lstable_lazy_transient_ != nullptr) {
    lstable_lazy_transient_->transient.clear();
    lstable_lazy_transient_->cached.clear();
  }
  if (lstable_store_ != nullptr && lstable_lazy_cols_.empty()) {
    lstable_lazy_cols_.assign(table_->GetSchema().ColumnCount(), nullptr);
  } else {
    std::ranges::fill(lstable_lazy_cols_, nullptr);
  }
  lstable_lazy_block_idx_ = bi;
  if (bi == SIZE_MAX || lstable_match_block_idx_ != bi) {
    ClearLSTableMatchCache();
  }
}

const LSTableColumnBlock* FullScanIterator::ResolveLSTableColumn(
    size_t bi, slot_t col) const {
  if (lstable_store_ == nullptr || bi >= lstable_store_->blocks.size() ||
      !lstable_store_->HasColumn(col)) {
    return nullptr;
  }
  const LSTablePageBlock& blk = lstable_store_->blocks[bi];
  if (!blk.columns.Contains(col)) {
    return nullptr;
  }
  if (lstable_lazy_block_idx_ != bi) {
    ResetLSTableLazyCache(bi);
  }
  if (col < lstable_lazy_cols_.size() && lstable_lazy_cols_[col] != nullptr) {
    return lstable_lazy_cols_[col];
  }
  const LSTableColumnBlock* resolved = nullptr;
  if (!lstable_store_->ColumnIsLazy(col)) {
    resolved = &blk.columns[col];
  } else {
    if (lstable_lazy_transient_ == nullptr) {
      lstable_lazy_transient_ = std::make_unique<LSTableLazyTransient>();
    }
    bool mem_limited = false;
    std::shared_ptr<const LSTableLazyDecodedBlock> cached;
    resolved = lstable_store_->ResolveBlockColumn(
        bi, col, &lstable_lazy_transient_->transient, &mem_limited, scan_grant_,
        &cached);
    if (cached != nullptr) {
      lstable_lazy_transient_->cached.push_back(std::move(cached));
    }
    if (resolved == nullptr) {
      status_ =
          mem_limited
              ? StatusError(StatusCode::kMemoryLimitExceeded,
                            "columnar block decode memory budget exceeded")
              : StatusError(StatusCode::kCorrupt,
                            "lazy columnar block decode failed");
      return nullptr;
    }
  }
  if (col < lstable_lazy_cols_.size()) {
    lstable_lazy_cols_[col] = resolved;
  }
  return resolved;
}

bool FullScanIterator::ResolveLSTableColumns(
    size_t bi, std::span<const slot_t> cols) const {
  return std::ranges::all_of(cols, [&](slot_t col) {
    if (ResolveLSTableColumn(bi, col) != nullptr) {
      return true;
    }
    if (status_.ok()) {
      status_ = StatusError(StatusCode::kRuntimeError,
                            "missing projected columnar block column");
    }
    return false;
  });
}

bool FullScanIterator::ResolveLSTableFilterColumns(size_t bi) const {
  if (lstable_lazy_block_idx_ != bi) {
    ResetLSTableLazyCache(bi);
  }
  return FullScanInternal::ForEachFilterColumn(*this, false, [&](slot_t col) {
    return ResolveLSTableColumn(bi, col) != nullptr || status_.ok();
  });
}

namespace {

[[nodiscard]] inline bool IsLSTableIntFilterType(ValueType type) noexcept {
  return type == ValueType::kInt64 || type == ValueType::kDate ||
         type == ValueType::kTime;
}

template <typename KeepFn>
void FilterSelIndices(size_t n, bool& first, std::vector<uint32_t>* sel,
                      KeepFn&& keep) noexcept {
  size_t out_n = 0;
  if (first) {
    sel->resize(n);
    uint32_t* __restrict out = sel->data();
    for (size_t i = 0; i < n; ++i) {
      out[out_n] = static_cast<uint32_t>(i);
      out_n += static_cast<size_t>(keep(i));
    }
    sel->resize(out_n);
    first = false;
    return;
  }
  uint32_t* __restrict out = sel->data();
  const size_t in_n = sel->size();
  for (size_t i = 0; i < in_n; ++i) {
    const uint32_t r = out[i];
    out[out_n] = r;
    out_n += static_cast<size_t>(keep(r));
  }
  sel->resize(out_n);
}

[[nodiscard]] inline bool CanBatchIntColumn(const LSTableColumnBlock* col,
                                            size_t slice_end) noexcept {
  if (col == nullptr || !IsLSTableIntFilterType(col->type)) {
    return true;
  }
  if (col->has_null && col->Nulls().size() < slice_end) {
    return false;
  }
  if (!col->int_cells.empty()) {
    return col->int_cells.size() >= slice_end;
  }
  if (col->for_width == 1 || col->for_width == 2 || col->for_width == 4) {
    return col->for_bytes.size() / col->for_width >= slice_end;
  }
  return true;
}

[[nodiscard]] inline const int64_t* LoadLSTableIntSlice(
    const LSTableColumnBlock& col, uint32_t r0, size_t slice_len, bool first,
    const std::vector<uint32_t>& sel, int64_t* __restrict tmp_ints) noexcept {
  if (!col.int_cells.empty()) {
    return col.int_cells.data() + r0;
  }
  if (!first && (sel.size() * 4U) < slice_len) {
    const auto base_u = static_cast<uint64_t>(col.for_base);
    const auto gather_for = [&]<typename T>() noexcept {
      const uint8_t* __restrict src =
          col.for_bytes.data() + (static_cast<size_t>(r0) * sizeof(T));
      for (const uint32_t r : sel) {
        T offset = 0;
        std::memcpy(&offset, src + (static_cast<size_t>(r) * sizeof(T)),
                    sizeof(T));
        tmp_ints[r] = static_cast<int64_t>(base_u + offset);
      }
    };
    if (col.for_width == 0) {
      for (const uint32_t r : sel) {
        tmp_ints[r] = col.for_base;
      }
    } else if (col.for_width == 1) {
      gather_for.template operator()<uint8_t>();
    } else if (col.for_width == 2) {
      gather_for.template operator()<uint16_t>();
    } else if (col.for_width == 4) {
      gather_for.template operator()<uint32_t>();
    } else {
      for (const uint32_t r : sel) {
        tmp_ints[r] = 0;
      }
    }
    return tmp_ints;
  }
  col.MaterializeIntSlice(r0, slice_len, tmp_ints);
  return tmp_ints;
}

template <BinaryOperation Op, bool IsUnsigned>
void ApplyIntPeekOp(const int64_t* __restrict keys,
                    const uint8_t* __restrict nulls, size_t n, int64_t constant,
                    bool& first, std::vector<uint32_t>* sel) noexcept {
  if (nulls == nullptr) {
    FilterSelIndices(n, first, sel, [keys, constant](size_t r) noexcept {
      return MatchIntegerCompare(keys[r], Op, constant, IsUnsigned);
    });
  } else {
    FilterSelIndices(n, first, sel, [keys, nulls, constant](size_t r) noexcept {
      return nulls[r] == 0U &&
             MatchIntegerCompare(keys[r], Op, constant, IsUnsigned);
    });
  }
}

template <bool IsUnsigned>
void DispatchIntPeekOp(BinaryOperation op, const int64_t* __restrict keys,
                       const uint8_t* __restrict nulls, size_t n,
                       int64_t constant, bool& first,
                       std::vector<uint32_t>* sel) noexcept {
  switch (op) {
    case BinaryOperation::kEquals:
      ApplyIntPeekOp<BinaryOperation::kEquals, IsUnsigned>(
          keys, nulls, n, constant, first, sel);
      return;
    case BinaryOperation::kNotEquals:
      ApplyIntPeekOp<BinaryOperation::kNotEquals, IsUnsigned>(
          keys, nulls, n, constant, first, sel);
      return;
    case BinaryOperation::kLessThan:
      ApplyIntPeekOp<BinaryOperation::kLessThan, IsUnsigned>(
          keys, nulls, n, constant, first, sel);
      return;
    case BinaryOperation::kLessThanEquals:
      ApplyIntPeekOp<BinaryOperation::kLessThanEquals, IsUnsigned>(
          keys, nulls, n, constant, first, sel);
      return;
    case BinaryOperation::kGreaterThan:
      ApplyIntPeekOp<BinaryOperation::kGreaterThan, IsUnsigned>(
          keys, nulls, n, constant, first, sel);
      return;
    case BinaryOperation::kGreaterThanEquals:
      ApplyIntPeekOp<BinaryOperation::kGreaterThanEquals, IsUnsigned>(
          keys, nulls, n, constant, first, sel);
      return;
    default:
      sel->clear();
      first = false;
      return;
  }
}

}  // namespace

FullScanIterator::LSTableSliceFilterResult FullScanIterator::FilterLSTableSlice(
    uint32_t r0, size_t slice_len, std::vector<uint32_t>* out_sel) noexcept {
  out_sel->clear();
  if (slice_len == 0) {
    return LSTableSliceFilterResult::kSelection;
  }
  const size_t slice_end = static_cast<size_t>(r0) + slice_len;
  const LSTableColumnBlock* const* const lazy_cols = lstable_lazy_cols_.data();
  const size_t lazy_count = lstable_lazy_cols_.size();
  const auto resolve_any_col =
      [lazy_cols,
       lazy_count](slot_t col_idx) noexcept -> const LSTableColumnBlock* {
    return col_idx < lazy_count ? lazy_cols[col_idx] : nullptr;
  };
  const auto resolve_int_col =
      [&](slot_t col_idx) noexcept -> const LSTableColumnBlock* {
    const LSTableColumnBlock* col = resolve_any_col(col_idx);
    return (col != nullptr && IsLSTableIntFilterType(col->type)) ? col
                                                                 : nullptr;
  };

  // Validate column spans and reserve output capacity before mutating any
  // filter rejection/sampling counters so fallback never double-counts.
  if (slice_len > kLSTableFilterChunk) {
    return LSTableSliceFilterResult::kFallbackPerRow;
  }
  if ((runtime_filter_ != nullptr || key_filter_ != nullptr) &&
      key_column_.has_value() &&
      !CanBatchIntColumn(resolve_any_col(*key_column_), slice_end)) {
    return LSTableSliceFilterResult::kFallbackPerRow;
  }
  for (const ExtraRuntimeFilter& filter : extra_runtime_filters_) {
    if (!CanBatchIntColumn(resolve_any_col(filter.column), slice_end)) {
      return LSTableSliceFilterResult::kFallbackPerRow;
    }
  }
  for (const ExtraRuntimeFilter& vf : varchar_runtime_filters_) {
    if (lstable_store_ != nullptr && !lstable_store_->HasColumn(vf.column)) {
      continue;
    }
    const LSTableColumnBlock* col = resolve_any_col(vf.column);
    if (col != nullptr && col->type == ValueType::kVarChar && col->has_null &&
        col->Nulls().size() < slice_end) {
      return LSTableSliceFilterResult::kFallbackPerRow;
    }
  }
  if (peek_compares_ != nullptr) {
    for (const IntegerPeekCompare& pred : *peek_compares_) {
      if (!CanBatchIntColumn(resolve_any_col(pred.column), slice_end)) {
        return LSTableSliceFilterResult::kFallbackPerRow;
      }
    }
  }
  if (out_sel->capacity() < slice_len) {
    try {
      const size_t grown =
          std::min<size_t>(kLSTableFilterChunk, out_sel->capacity() * 2U);
      out_sel->reserve(std::max<size_t>(slice_len, grown));
    } catch (const std::bad_alloc&) {
      return LSTableSliceFilterResult::kFallbackPerRow;
    }
  }

  std::array<int64_t, kLSTableFilterChunk> tmp_ints;
  bool first = true;
  auto apply_int_rf = [&](slot_t col_idx, const RuntimeFilterGroup* grp,
                          const std::unordered_set<int64_t>* kf,
                          uint64_t* pending_rejected,
                          bool count_invalid_or_null) noexcept -> bool {
    const size_t before = first ? slice_len : out_sel->size();
    if (before == 0) {
      return false;
    }
    const LSTableColumnBlock* col = resolve_int_col(col_idx);
    if (col == nullptr) {
      if (grp != nullptr && before > 0) {
        grp->RecordSampleRejectedBatch(before);
      }
      if (count_invalid_or_null) {
        *pending_rejected += before;
      }
      out_sel->clear();
      first = false;
      return false;
    }
    const uint8_t* nulls = col->has_null ? (col->Nulls().data() + r0) : nullptr;
    if (grp != nullptr && grp->RejectsAll()) {
      if (count_invalid_or_null || nulls == nullptr) {
        *pending_rejected += before;
      } else {
        FilterSelIndices(slice_len, first, out_sel,
                         [nulls](size_t r) noexcept { return nulls[r] == 0U; });
        *pending_rejected += out_sel->size();
      }
      out_sel->clear();
      first = false;
      return false;
    }
    size_t non_null = before;
    if (nulls != nullptr) {
      FilterSelIndices(slice_len, first, out_sel,
                       [nulls](size_t r) noexcept { return nulls[r] == 0U; });
      non_null = out_sel->size();
      if (count_invalid_or_null) {
        *pending_rejected += before - non_null;
      }
      if (non_null == 0) {
        if (grp != nullptr && before > 0) {
          grp->RecordSampleRejectedBatch(before);
        }
        return false;
      }
    }
    if (grp != nullptr) {
      const int64_t* keys =
          grp->IsDynamicallyBypassed()
              ? (col->int_cells.empty() ? tmp_ints.data()
                                        : col->int_cells.data() + r0)
              : LoadLSTableIntSlice(*col, r0, slice_len, first, *out_sel,
                                    tmp_ints.data());
      grp->FilterBatch(keys, nullptr, slice_len, first, out_sel);
      first = false;
      *pending_rejected += non_null - out_sel->size();
    } else {
      const int64_t* keys = LoadLSTableIntSlice(*col, r0, slice_len, first,
                                                *out_sel, tmp_ints.data());
      FilterSelIndices(
          slice_len, first, out_sel,
          [keys, kf](size_t r) noexcept { return kf->contains(keys[r]); });
    }
    return !out_sel->empty();
  };

  if ((runtime_filter_ != nullptr || key_filter_ != nullptr) &&
      key_column_.has_value()) {
    if (!apply_int_rf(*key_column_, runtime_filter_, key_filter_,
                      &pending_rf_rejected_,
                      /*count_invalid_or_null=*/false)) {
      return LSTableSliceFilterResult::kSelection;
    }
  }
  const auto extra_order = FullScanInternal::RefreshRfOrder(
      extra_runtime_filters_, &extra_rf_order_);
  for (size_t efi = 0; efi < extra_runtime_filters_.size(); ++efi) {
    const ExtraRuntimeFilter& filter =
        extra_runtime_filters_[extra_order.empty() ? efi : extra_order[efi]];
    if (filter.group == nullptr) {
      continue;
    }
    if (!apply_int_rf(filter.column, filter.group, nullptr,
                      &filter.pending_rejected,
                      /*count_invalid_or_null=*/true)) {
      return LSTableSliceFilterResult::kSelection;
    }
  }
  const auto vf_order = FullScanInternal::RefreshRfOrder(
      varchar_runtime_filters_, &varchar_rf_order_);
  for (size_t vfi = 0; vfi < varchar_runtime_filters_.size(); ++vfi) {
    const ExtraRuntimeFilter& vf =
        varchar_runtime_filters_[vf_order.empty() ? vfi : vf_order[vfi]];
    if (lstable_store_ != nullptr && !lstable_store_->HasColumn(vf.column)) {
      continue;
    }
    const size_t before = first ? slice_len : out_sel->size();
    const LSTableColumnBlock* col = resolve_any_col(vf.column);
    if (vf.group->RejectsAll()) {
      vf.pending_rejected += before;
      out_sel->clear();
      first = false;
      return LSTableSliceFilterResult::kSelection;
    }
    if (col == nullptr || col->type != ValueType::kVarChar) {
      if (col != nullptr && col->type == ValueType::kNull && before > 0) {
        vf.group->RecordSampleRejectedBatch(before);
      }
      vf.pending_rejected += before;
      out_sel->clear();
      first = false;
      return LSTableSliceFilterResult::kSelection;
    }
    const uint8_t* nulls = col->has_null ? (col->Nulls().data() + r0) : nullptr;
    if (vf.group->IsDynamicallyBypassed()) {
      if (nulls != nullptr) {
        FilterSelIndices(slice_len, first, out_sel,
                         [nulls](size_t r) noexcept { return nulls[r] == 0U; });
        vf.pending_rejected += before - out_sel->size();
        if (out_sel->empty()) {
          if (before > 0) {
            vf.group->RecordSampleRejectedBatch(before);
          }
          return LSTableSliceFilterResult::kSelection;
        }
      }
      continue;
    }
    if (col->dict != nullptr && col->dict->active && col->is_const_code) {
      if (vf.group->RejectString(col->dict->StringEntryAt(col->const_code))) {
        vf.pending_rejected += before;
        out_sel->clear();
        return LSTableSliceFilterResult::kSelection;
      }
      if (nulls != nullptr) {
        FilterSelIndices(slice_len, first, out_sel,
                         [nulls](size_t r) noexcept { return nulls[r] == 0U; });
        vf.pending_rejected += before - out_sel->size();
        if (out_sel->empty()) {
          return LSTableSliceFilterResult::kSelection;
        }
      }
      continue;
    }
    if (col->dict != nullptr && col->dict->active &&
        col->dict_codes.size() >= slice_end &&
        col->dict->StringEntryCount() <= LSTableColumnDictionary::kMaxEntries &&
        before > (col->dict->StringEntryCount() * 2U) + 8U) {
      const size_t dsz = col->dict->StringEntryCount();
      std::array<uint64_t, 4> allow_mask{};
      for (size_t c = 0; c < dsz; ++c) {
        if (!vf.group->RejectString(col->dict->StringEntryAt(c))) {
          allow_mask[c >> 6U] |= (uint64_t{1} << (c & 63U));
        }
      }
      if (!vf.group->RejectString(std::string_view{})) {
        for (size_t c = dsz; c < 256U; ++c) {
          allow_mask[c >> 6U] |= (uint64_t{1} << (c & 63U));
        }
      }
      const uint8_t* __restrict codes = col->dict_codes.data() + r0;
      if (nulls == nullptr) {
        FilterSelIndices(
            slice_len, first, out_sel, [codes, allow_mask](size_t r) noexcept {
              const uint8_t c = codes[r];
              return (allow_mask[c >> 6U] & (uint64_t{1} << (c & 63U))) != 0U;
            });
      } else {
        FilterSelIndices(
            slice_len, first, out_sel,
            [codes, nulls, allow_mask](size_t r) noexcept {
              if (nulls[r] != 0U) {
                return false;
              }
              const uint8_t c = codes[r];
              return (allow_mask[c >> 6U] & (uint64_t{1} << (c & 63U))) != 0U;
            });
      }
    } else if (nulls == nullptr) {
      FilterSelIndices(slice_len, first, out_sel,
                       [col, grp = vf.group, r0](size_t r) noexcept {
                         return !grp->RejectString(col->VarcharAt(r0 + r));
                       });
    } else {
      FilterSelIndices(slice_len, first, out_sel,
                       [col, nulls, grp = vf.group, r0](size_t r) noexcept {
                         return nulls[r] == 0U &&
                                !grp->RejectString(col->VarcharAt(r0 + r));
                       });
    }
    vf.pending_rejected += before - out_sel->size();
    if (out_sel->empty()) {
      return LSTableSliceFilterResult::kSelection;
    }
  }
  const auto cf_order = FullScanInternal::RefreshRfOrder(
      composite_runtime_filters_, &composite_rf_order_);
  for (size_t cfi = 0; cfi < composite_runtime_filters_.size(); ++cfi) {
    const CompositeRuntimeFilter& cf =
        composite_runtime_filters_[cf_order.empty() ? cfi : cf_order[cfi]];
    if (lstable_store_ != nullptr &&
        !std::ranges::all_of(cf.columns, [&](slot_t c) {
          return lstable_store_->HasColumn(c);
        })) {
      continue;
    }
    const size_t before = first ? slice_len : out_sel->size();
    if (cf.group->RejectsAll()) {
      cf.pending_rejected += before;
      out_sel->clear();
      first = false;
      return LSTableSliceFilterResult::kSelection;
    }
    bool any_null_col = false;
    bool any_nullable = false;
    const bool all_types_ok = std::ranges::all_of(cf.columns, [&](slot_t c) {
      const LSTableColumnBlock* col = resolve_any_col(c);
      if (col != nullptr && col->type == ValueType::kNull) {
        any_null_col = true;
      }
      if (col != nullptr && col->has_null) {
        any_nullable = true;
      }
      return col != nullptr && (IsLSTableIntFilterType(col->type) ||
                                col->type == ValueType::kVarChar);
    });
    if (!all_types_ok) {
      if (any_null_col && before > 0) {
        cf.group->RecordSampleRejectedBatch(before);
      }
      cf.pending_rejected += before;
      out_sel->clear();
      first = false;
      return LSTableSliceFilterResult::kSelection;
    }
    if (cf.group->IsDynamicallyBypassed()) {
      if (any_nullable) {
        FilterSelIndices(slice_len, first, out_sel, [&](size_t r) noexcept {
          const uint32_t row = r0 + static_cast<uint32_t>(r);
          for (const slot_t c : cf.columns) {
            const LSTableColumnBlock* col = resolve_any_col(c);
            if (col == nullptr || col->IsNull(row)) {
              return false;
            }
          }
          return true;
        });
        cf.pending_rejected += before - out_sel->size();
        if (out_sel->empty()) {
          if (before > 0) {
            cf.group->RecordSampleRejectedBatch(before);
          }
          return LSTableSliceFilterResult::kSelection;
        }
      }
      continue;
    }
    uint64_t rejected = 0;
    FilterSelIndices(slice_len, first, out_sel, [&](size_t r) noexcept {
      bool oom_fail_open = false;
      if (!FullScanInternal::EvalCompositeFilter(
              cf, r0 + static_cast<uint32_t>(r), resolve_any_col,
              composite_tuple_scratch_, &oom_fail_open) &&
          !oom_fail_open) {
        ++rejected;
        return false;
      }
      return true;
    });
    cf.pending_rejected += rejected;
    if (out_sel->empty()) {
      return LSTableSliceFilterResult::kSelection;
    }
  }
  if (peek_compares_ != nullptr) {
    for (const IntegerPeekCompare& pred : *peek_compares_) {
      const LSTableColumnBlock* col = resolve_int_col(pred.column);
      if (col == nullptr) {
        out_sel->clear();
        return LSTableSliceFilterResult::kSelection;
      }
      if (!col->has_null && col->has_min_max && !col->is_unsigned &&
          RangeAlwaysSatisfies(pred.op, col->min_int, col->max_int,
                               pred.constant)) {
        continue;
      }
      const uint8_t* nulls =
          col->has_null ? (col->Nulls().data() + r0) : nullptr;
      if (col->int_cells.empty() && col->for_width == 0) {
        if (!MatchIntegerCompare(col->for_base, pred.op, pred.constant,
                                 col->is_unsigned)) {
          out_sel->clear();
          return LSTableSliceFilterResult::kSelection;
        }
        if (nulls != nullptr) {
          FilterSelIndices(
              slice_len, first, out_sel,
              [nulls](size_t r) noexcept { return nulls[r] == 0U; });
          if (out_sel->empty()) {
            return LSTableSliceFilterResult::kSelection;
          }
        }
        continue;
      }
      const int64_t* keys = LoadLSTableIntSlice(*col, r0, slice_len, first,
                                                *out_sel, tmp_ints.data());
      if (col->is_unsigned) {
        DispatchIntPeekOp<true>(pred.op, keys, nulls, slice_len, pred.constant,
                                first, out_sel);
      } else {
        DispatchIntPeekOp<false>(pred.op, keys, nulls, slice_len, pred.constant,
                                 first, out_sel);
      }
      if (out_sel->empty()) {
        return LSTableSliceFilterResult::kSelection;
      }
    }
  }
  return first ? LSTableSliceFilterResult::kAllMatched
               : LSTableSliceFilterResult::kSelection;
}

bool FullScanIterator::LSTableRowMatches(uint32_t row) const noexcept {
  return MatchColumnarRow(
      row, [&](slot_t col_idx) noexcept -> const LSTableColumnBlock* {
        return col_idx < lstable_lazy_cols_.size() ? lstable_lazy_cols_[col_idx]
                                                   : nullptr;
      });
}

bool FullScanIterator::LSTableBlockAllRowsMatch(
    const LSTablePageBlock& blk) const noexcept {
  if (!FullScanInternal::HasNoRowFilters(*this)) {
    return false;
  }
  if (peek_compares_ == nullptr || peek_compares_->empty()) {
    return true;
  }
  return std::ranges::all_of(
      *peek_compares_, [&](const IntegerPeekCompare& cmp) {
        if (!blk.columns.Contains(cmp.column)) {
          return false;
        }
        const LSTableColumnBlock& col = blk.columns[cmp.column];
        return !col.is_unsigned && !col.has_null && col.has_min_max &&
               (col.type == ValueType::kInt64 || col.type == ValueType::kDate ||
                col.type == ValueType::kTime) &&
               RangeAlwaysSatisfies(cmp.op, col.min_int, col.max_int,
                                    cmp.constant);
      });
}

void FullScanIterator::SeekLSTableRow(bool force_zone_maps) {
  const ScopeExit flush_rf([this] { FlushRuntimeFilterRejections(); });
  auto finish = [&] {
    pos_.page_id = ~0ULL;
    current_row_.Clear();
    lstable_row_materialized_ = true;
    ResetLSTableLazyCache(SIZE_MAX);
  };
  if (lstable_store_ == nullptr) {
    finish();
    return;
  }
  if (force_zone_maps) {
    ClearLSTableMatchCache();
  } else if (lstable_match_block_idx_ != SIZE_MAX) {
    const LSTablePageBlock* blk = CurrentLSTableBlock();
    if (blk != nullptr && LSTableBlockIndex(blk) == lstable_match_block_idx_ &&
        lstable_match_cursor_ < lstable_match_rows_.size() &&
        lstable_match_rows_[lstable_match_cursor_] == lstable_row_cursor_) {
      pos_ = RowPosition(blk->page_id, blk->SlotAt(lstable_row_cursor_));
      lstable_row_materialized_ = false;
      return;
    }
    ClearLSTableMatchCache();
  }
  const size_t total_pages =
      pages_.has_value() ? pages_->size() : lstable_store_->blocks.size();
  while (lstable_page_cursor_ < total_pages) {
    const LSTablePageBlock* blk = CurrentLSTableBlock();
    if (blk == nullptr || blk->row_count == 0) {
      ++lstable_page_cursor_;
      lstable_row_cursor_ = 0;
      continue;
    }
    if (lstable_row_cursor_ == 0 || force_zone_maps) {
      force_zone_maps = false;
      if (!FullScanInternal::LSTableZoneMapsPass(*this, *blk)) {
        ++lstable_page_cursor_;
        lstable_row_cursor_ = 0;
        continue;
      }
    }
    if (lstable_row_cursor_ < blk->row_count &&
        LSTableBlockAllRowsMatch(*blk)) {
      pos_ = RowPosition(blk->page_id, blk->SlotAt(lstable_row_cursor_));
      lstable_row_materialized_ = false;
      return;
    }
    if (lstable_row_cursor_ < blk->row_count) {
      const size_t bi = LSTableBlockIndex(blk);
      if (!ResolveLSTableFilterColumns(bi)) {
        finish();
        return;
      }
      constexpr uint32_t kSeekLinearProbe = 32;
      const uint32_t probe_end =
          lstable_row_cursor_ +
          std::min<uint32_t>(blk->row_count - lstable_row_cursor_,
                             kSeekLinearProbe);
      for (; lstable_row_cursor_ < probe_end; ++lstable_row_cursor_) {
        if (LSTableRowMatches(lstable_row_cursor_)) {
          pos_ = RowPosition(blk->page_id, blk->SlotAt(lstable_row_cursor_));
          lstable_row_materialized_ = false;
          return;
        }
      }
      while (lstable_row_cursor_ < blk->row_count) {
        const uint32_t chunk_r0 = lstable_row_cursor_;
        const size_t slice_len =
            std::min<size_t>(blk->row_count - chunk_r0, kLSTableFilterChunk);
        const LSTableSliceFilterResult res =
            FilterLSTableSlice(chunk_r0, slice_len, &lstable_match_rows_);
        if (res == LSTableSliceFilterResult::kFallbackPerRow) {
          const uint32_t end_r = chunk_r0 + static_cast<uint32_t>(slice_len);
          for (; lstable_row_cursor_ < end_r; ++lstable_row_cursor_) {
            if (LSTableRowMatches(lstable_row_cursor_)) {
              pos_ =
                  RowPosition(blk->page_id, blk->SlotAt(lstable_row_cursor_));
              lstable_row_materialized_ = false;
              return;
            }
          }
          continue;
        }
        if (res == LSTableSliceFilterResult::kAllMatched) {
          pos_ = RowPosition(blk->page_id, blk->SlotAt(chunk_r0));
          lstable_row_materialized_ = false;
          return;
        }
        if (!lstable_match_rows_.empty()) {
          if (chunk_r0 != 0) {
            for (uint32_t& off : lstable_match_rows_) {
              off += chunk_r0;
            }
          }
          lstable_match_block_idx_ = bi;
          lstable_match_scanned_end_ =
              chunk_r0 + static_cast<uint32_t>(slice_len);
          lstable_match_cursor_ = 0;
          lstable_row_cursor_ = lstable_match_rows_[0];
          pos_ = RowPosition(blk->page_id, blk->SlotAt(lstable_row_cursor_));
          lstable_row_materialized_ = false;
          return;
        }
        lstable_row_cursor_ = chunk_r0 + static_cast<uint32_t>(slice_len);
      }
    }
    ++lstable_page_cursor_;
    lstable_row_cursor_ = 0;
  }
  finish();
}

void FullScanIterator::EnsureLSTableRowMaterialized() const {
  if (lstable_row_materialized_ || lstable_store_ == nullptr) {
    return;
  }
  const LSTablePageBlock* blk =
      pos_.IsValid() ? CurrentLSTableBlock() : nullptr;
  if (blk == nullptr || lstable_row_cursor_ >= blk->row_count) {
    current_row_.Clear();
    lstable_row_materialized_ = true;
    return;
  }
  std::vector<slot_t> all_cols;
  if (!projection_.has_value()) {
    all_cols.resize(blk->columns.size());
    std::iota(all_cols.begin(), all_cols.end(), slot_t{0});
  }
  const std::span<const slot_t> cols =
      projection_.has_value() ? std::span<const slot_t>(*projection_)
                              : std::span<const slot_t>(all_cols);
  if (!ResolveLSTableColumns(LSTableBlockIndex(blk), cols)) {
    current_row_.Clear();
    lstable_row_materialized_ = true;
    return;
  }
  MaterializeColumnarRow(cols, lstable_row_cursor_, [&](slot_t col_idx) {
    return lstable_lazy_cols_[col_idx];
  });
  lstable_row_materialized_ = true;
}

namespace {

template <typename Col>
struct ColWrapper {
  static constexpr bool kIsLSTable = std::is_same_v<Col, LSTableColumnBlock>;
  const Col& col;
  const int64_t* int_cells{col.int_cells.data()};
  [[nodiscard]] bool IsNull(size_t r) const noexcept { return col.IsNull(r); }
  [[nodiscard]] bool HasRawIntCells() const noexcept {
    if constexpr (kIsLSTable) {
      return col.HasRawIntCells();
    }
    return true;
  }
  [[nodiscard]] int64_t IntAt(size_t r) const noexcept { return col.IntAt(r); }
  void MaterializeIntSlice(size_t r0, size_t cnt, int64_t* dst) const noexcept {
    col.MaterializeIntSlice(r0, cnt, dst);
  }
  [[nodiscard]] bool UseRawVarCharBulk(size_t min_ends) const noexcept {
    if constexpr (kIsLSTable) {
      return col.dict == nullptr ||
             (!col.dict->active && col.dict->packed_code_bits == 0 &&
              col.dict->wide_code_bytes == 0);
    } else {
      return !col.dict_encoded && col.varchar_ends.size() >= min_ends;
    }
  }
  [[nodiscard]] std::span<const uint8_t> RawVarCharBytes() const noexcept {
    if constexpr (kIsLSTable) {
      return col.VarcharBytes();
    } else {
      return col.varchar_bytes;
    }
  }
  [[nodiscard]] std::span<const uint32_t> RawVarCharEnds() const noexcept {
    if constexpr (kIsLSTable) {
      return col.VarcharEnds();
    } else {
      return col.varchar_ends;
    }
  }
  [[nodiscard]] std::string_view VarcharAt(size_t r) const noexcept {
    return col.VarcharAt(r);
  }
  template <bool Dense>
  bool TryEmitDictCodes(
      uint32_t r0, const uint32_t* match_rows, size_t n, size_t count_offset,
      std::shared_ptr<const std::vector<std::string>>* dst_dict,
      std::vector<uint8_t>* dst_codes, uint8_t* dst_code_bytes,
      uint64_t* dst_dict_id, uint64_t* dst_dict_gen,
      uint8_t* dst_dict_ordered) const {
    if constexpr (!kIsLSTable) {
      return false;
    } else {
      constexpr size_t kMaxWideDictEntries = 65536;
      if (col.dict == nullptr || col.dict->value_type != ValueType::kVarChar ||
          col.dict->shared_entries == nullptr) {
        return false;
      }
      if (col.dict->active) {
        if (!col.is_const_code &&
            (Dense ? col.dict_codes.size() < r0 + n : col.dict_codes.empty())) {
          return false;
        }
        if (count_offset > 0 &&
            (*dst_dict == nullptr ||
             dst_dict->get() != col.dict->shared_entries.get() ||
             *dst_code_bytes != 1)) {
          return false;
        }
        if (*dst_dict == nullptr) {
          *dst_dict = col.dict->shared_entries;
          *dst_code_bytes = 1;
          *dst_dict_id = col.dict->dict_id;
          *dst_dict_gen = 1;
          *dst_dict_ordered = col.dict->codes_follow_string_order ? 1 : 0;
        }
        const size_t old = dst_codes->size();
        dst_codes->resize(old + n);
        uint8_t* __restrict out = dst_codes->data() + old;
        if (col.is_const_code) {
          std::memset(out, col.const_code, n);
        } else if constexpr (Dense) {
          std::memcpy(out, col.dict_codes.data() + r0, n);
        } else {
          const uint8_t* __restrict src = col.dict_codes.data();
          for (size_t i = 0; i < n; ++i) {
            out[i] = src[r0 + match_rows[i]];
          }
        }
        return true;
      }
      const bool is_wide_or_packed = col.dict->wide_code_bytes == 2 ||
                                     col.dict->wide_code_bytes == 4 ||
                                     col.dict->packed_code_bits != 0;
      const size_t dsz = col.dict->StringEntryCount();
      if (!is_wide_or_packed || !col.dict->bytewise_equality || dsz == 0 ||
          dsz > kMaxWideDictEntries ||
          (Dense ? col.wide_code_count < r0 + n : col.wide_code_count == 0)) {
        return false;
      }
      const uint8_t cb =
          dsz <= 256
              ? uint8_t{1}
              : (col.dict->wide_code_bytes == 4 ? uint8_t{4} : uint8_t{2});
      if (count_offset > 0 &&
          (*dst_dict == nullptr ||
           dst_dict->get() != col.dict->shared_entries.get() ||
           *dst_code_bytes != cb)) {
        return false;
      }
      const size_t old = dst_codes->size();
      dst_codes->resize(old + (n * cb));
      uint8_t* __restrict out = dst_codes->data() + old;
      for (size_t i = 0; i < n; ++i) {
        const size_t row = Dense ? (r0 + i) : (r0 + match_rows[i]);
        if constexpr (!Dense) {
          if (row >= col.wide_code_count) {
            dst_codes->resize(old);
            return false;
          }
        }
        uint32_t code = 0;
        if (!col.IsNull(row)) {
          code = col.dict->DictionaryCodeAt(col.wide_code_begin + row);
          if (code >= dsz) {
            dst_codes->resize(old);
            return false;
          }
        }
        if (cb == 1) {
          out[i] = static_cast<uint8_t>(code);
        } else if (cb == 2) {
          const auto c16 = static_cast<uint16_t>(code);
          std::memcpy(out + (i * 2), &c16, sizeof(c16));
        } else {
          std::memcpy(out + (i * 4), &code, sizeof(code));
        }
      }
      if (*dst_dict == nullptr) {
        *dst_dict = col.dict->shared_entries;
        *dst_code_bytes = cb;
        *dst_dict_id = col.dict->dict_id;
        *dst_dict_gen = 1;
        *dst_dict_ordered = col.dict->codes_follow_string_order ? 1 : 0;
      }
      return true;
    }
  }
  template <bool Dense>
  bool TryEmitSingleByte(uint32_t r0, const uint32_t* match_rows, size_t n,
                         std::vector<uint8_t>& dst_bytes,
                         std::vector<uint32_t>& dst_ends,
                         Status* status) const {
    if constexpr (!kIsLSTable) {
      return false;
    } else {
      const auto src = col.VarcharBytes();
      if (!col.all_single_byte_varchar ||
          (Dense ? src.size() < r0 + n : src.empty())) {
        return false;
      }
      if (!CheckVarcharCapacity(dst_bytes, n, status)) {
        return true;
      }
      const auto dst_base = static_cast<uint32_t>(dst_bytes.size());
      const size_t old_ends = dst_ends.size();
      dst_ends.resize(old_ends + n);
      uint32_t* __restrict out_ends = dst_ends.data() + old_ends;
      if constexpr (Dense) {
        dst_bytes.insert(dst_bytes.end(), src.data() + r0, src.data() + r0 + n);
        std::iota(out_ends, out_ends + n, dst_base + 1U);
      } else {
        dst_bytes.resize(dst_base + n);
        uint8_t* __restrict out_bytes = dst_bytes.data() + dst_base;
        for (size_t i = 0; i < n; ++i) {
          out_bytes[i] = src[r0 + match_rows[i]];
          out_ends[i] = dst_base + static_cast<uint32_t>(i + 1);
        }
      }
      return true;
    }
  }
};

}  // namespace

size_t FullScanIterator::DecodeNextTypedBatchFromLSTable(TypedCellBatch* batch,
                                                         size_t max_rows) {
  const size_t total_pages =
      pages_.has_value() ? pages_->size() : lstable_store_->blocks.size();
  size_t count = 0;
  auto resolve = [this](slot_t c) noexcept {
    return ColWrapper<LSTableColumnBlock>{.col = *lstable_lazy_cols_[c]};
  };
  auto stop_decode = [&](size_t rows, bool flush_rf) -> size_t {
    lstable_page_cursor_ = total_pages;
    pos_.page_id = ~0ULL;
    current_row_.Clear();
    if (flush_rf) {
      lstable_row_materialized_ = true;
    }
    ResetLSTableLazyCache(SIZE_MAX);
    if (flush_rf) {
      FlushRuntimeFilterRejections();
    }
    batch->rows = rows;
    return rows;
  };
  auto advance_block_if_done = [&](uint32_t rc) {
    if (lstable_row_cursor_ >= rc) {
      ++lstable_page_cursor_;
      lstable_row_cursor_ = 0;
      ResetLSTableLazyCache(SIZE_MAX);
    }
  };
  while (count < max_rows && lstable_page_cursor_ < total_pages) {
    if (const Status ts = CheckBatchTimeout(txn_); ts != Status::kSuccess) {
      status_ = ts;
      return stop_decode(count, false);
    }
    const LSTablePageBlock* blk = CurrentLSTableBlock();
    if (blk == nullptr || blk->row_count == 0 ||
        (lstable_row_cursor_ == 0 &&
         !FullScanInternal::LSTableZoneMapsPass(*this, *blk))) {
      ++lstable_page_cursor_;
      lstable_row_cursor_ = 0;
      continue;
    }
    if (lstable_row_cursor_ >= blk->row_count) {
      advance_block_if_done(blk->row_count);
      continue;
    }
    const size_t bi = LSTableBlockIndex(blk);
    const uint32_t r0 = lstable_row_cursor_;
    const size_t take = std::min<size_t>(blk->row_count - r0, max_rows - count);
    const bool all = LSTableBlockAllRowsMatch(*blk);
    auto emit_row = [&](uint32_t r) {
      if (!EmitColumnarRowAt(batch, count, r, resolve, [&](auto& positions) {
            positions.emplace_back(blk->page_id, blk->SlotAt(r));
          }))
        return false;
      ++count;
      return true;
    };
    auto gather = [&](uint32_t start, std::span<const uint32_t> rows) {
      if (rows.empty()) return true;
      if (!ResolveLSTableColumns(bi, typed_keep_slots_)) return false;
      if (blk->has_any_null) {
        for (auto row : rows)
          if (!emit_row(start + row)) return false;
      } else {
        if (!EmitColumnarSlice<false>(batch, count, start, rows.data(),
                                      rows.size(), typed_keep_slots_,
                                      typed_varchar_slot_, resolve, &status_))
          return false;
        if (batch->capture_positions) {
          for (auto row : rows)
            batch->positions.emplace_back(blk->page_id,
                                          blk->SlotAt(start + row));
        }
        count += rows.size();
      }
      return true;
    };

    auto* selection = batch->selection;
    size_t resolved = 0;
    if (selection && (count == 0 || selection->applied) &&
        (all || (peek_compares_ && selection->covered_peeks == peek_compares_ &&
                 FullScanInternal::HasNoRowFilters(*this))) &&
        selection->rows && selection->select &&
        selection->columns.size() <= selection->scratch.size()) {
      for (auto slot : selection->columns) {
        auto* key = ResolveLSTableColumn(bi, slot);
        if (!key) break;
        selection->scratch[resolved++] = key;
      }
    }
    if (!status_.ok()) return stop_decode(0, true);
    if (resolved && resolved == selection->columns.size()) {
      auto& rows = *selection->rows;
      rows.clear();
      size_t consumed = take;
      auto selected = selection->select(selection->scratch.first(resolved), r0,
                                        consumed, &rows);
      if (!selected.HasValue()) {
        status_ = selected.GetStatus();
        return stop_decode(0, true);
      }
      if (selected.Value()) {
        if (!consumed || consumed > take || rows.size() > consumed ||
            (!rows.empty() && rows.back() >= consumed) ||
            std::adjacent_find(rows.begin(), rows.end(),
                               std::greater_equal<>()) != rows.end()) {
          status_ = StatusError(StatusCode::kInvalidArgument,
                                "invalid typed scan selection");
          return stop_decode(0, true);
        }
        if (!gather(r0, rows)) return stop_decode(0, true);
        selection->applied = count != 0;
        if (lstable_match_block_idx_ != SIZE_MAX) {
          ClearLSTableMatchCache();
        }
        lstable_row_cursor_ += static_cast<uint32_t>(consumed);
        advance_block_if_done(blk->row_count);
        continue;
      }
    }
    // Never append unfiltered rows to an already filtered batch.
    if (selection && selection->applied) break;
    auto emit_dense_slice = [&](uint32_t start, size_t n) {
      if (!ResolveLSTableColumns(bi, typed_keep_slots_)) return false;
      if (blk->has_any_null) {
        for (size_t i = 0; i < n; ++i) {
          if (!emit_row(start + static_cast<uint32_t>(i))) return false;
        }
        return true;
      }
      if (!EmitColumnarSlice<true>(batch, count, start, nullptr, n,
                                   typed_keep_slots_, typed_varchar_slot_,
                                   resolve, &status_)) {
        return false;
      }
      if (batch->capture_positions) {
        for (size_t i = 0; i < n; ++i) {
          batch->positions.emplace_back(
              blk->page_id, blk->SlotAt(start + static_cast<uint32_t>(i)));
        }
      }
      count += n;
      return true;
    };
    if (all) {
      if (lstable_match_block_idx_ != SIZE_MAX) {
        ClearLSTableMatchCache();
      }
      if (!emit_dense_slice(r0, take)) {
        return stop_decode(0, true);
      }
      lstable_row_cursor_ = static_cast<uint32_t>(r0 + take);
      advance_block_if_done(blk->row_count);
      continue;
    }
    if (lstable_match_block_idx_ == bi && lstable_lazy_block_idx_ == bi &&
        lstable_match_cursor_ < lstable_match_rows_.size() &&
        lstable_match_rows_[lstable_match_cursor_] == lstable_row_cursor_) {
      const size_t avail = lstable_match_rows_.size() - lstable_match_cursor_;
      const size_t emit_n = std::min(avail, max_rows - count);
      if (!gather(0, std::span(lstable_match_rows_)
                         .subspan(lstable_match_cursor_, emit_n))) {
        return stop_decode(0, true);
      }
      lstable_match_cursor_ += emit_n;
      if (lstable_match_cursor_ < lstable_match_rows_.size()) {
        lstable_row_cursor_ = lstable_match_rows_[lstable_match_cursor_];
      } else {
        lstable_row_cursor_ = lstable_match_scanned_end_;
        ClearLSTableMatchCache();
      }
      advance_block_if_done(blk->row_count);
      continue;
    }
    if (lstable_match_block_idx_ != SIZE_MAX) {
      ClearLSTableMatchCache();
    }
    if (!ResolveLSTableFilterColumns(bi)) {
      return stop_decode(0, true);
    }
    const size_t slice_len =
        std::min<size_t>(blk->row_count - r0, kLSTableFilterChunk);
    const LSTableSliceFilterResult filter_res =
        FilterLSTableSlice(r0, slice_len, &lstable_match_rows_);
    if (filter_res == LSTableSliceFilterResult::kAllMatched) {
      const size_t emit_n = std::min(slice_len, max_rows - count);
      if (!emit_dense_slice(r0, emit_n)) {
        return stop_decode(0, true);
      }
      lstable_row_cursor_ = r0 + static_cast<uint32_t>(emit_n);
      advance_block_if_done(blk->row_count);
      continue;
    }
    if (filter_res == LSTableSliceFilterResult::kSelection) {
      const size_t remaining = max_rows - count;
      if (lstable_match_rows_.size() <= remaining) {
        if (!gather(r0, lstable_match_rows_)) {
          return stop_decode(0, true);
        }
        lstable_row_cursor_ = r0 + static_cast<uint32_t>(slice_len);
      } else {
        if (!gather(r0, std::span(lstable_match_rows_).first(remaining))) {
          return stop_decode(0, true);
        }
        if (r0 != 0) {
          for (size_t i = remaining; i < lstable_match_rows_.size(); ++i) {
            lstable_match_rows_[i] += r0;
          }
        }
        lstable_match_block_idx_ = bi;
        lstable_match_scanned_end_ = r0 + static_cast<uint32_t>(slice_len);
        lstable_match_cursor_ = remaining;
        lstable_row_cursor_ = lstable_match_rows_[remaining];
      }
      advance_block_if_done(blk->row_count);
      continue;
    }
    if (!blk->has_any_null && !batch->capture_positions) {
      std::array<uint32_t, 2048> match_rows{};
      const size_t max_take = std::min<size_t>(max_rows - count, 2048);
      size_t n_match = 0;
      for (; lstable_row_cursor_ < blk->row_count && n_match < max_take;
           ++lstable_row_cursor_) {
        if (LSTableRowMatches(lstable_row_cursor_)) {
          match_rows[n_match++] = lstable_row_cursor_;
        }
      }
      if (!gather(0, std::span(match_rows).first(n_match)))
        return stop_decode(0, true);
      advance_block_if_done(blk->row_count);
      continue;
    }
    bool kept_resolved = false;
    for (; lstable_row_cursor_ < blk->row_count && count < max_rows;
         ++lstable_row_cursor_) {
      const uint32_t r = lstable_row_cursor_;
      if (!LSTableRowMatches(r)) {
        continue;
      }
      if (!kept_resolved) {
        if (!ResolveLSTableColumns(bi, typed_keep_slots_)) {
          return stop_decode(0, true);
        }
        kept_resolved = true;
      }
      if (!emit_row(r)) return stop_decode(0, true);
    }
    advance_block_if_done(blk->row_count);
  }
  SeekLSTableRow();
  FlushRuntimeFilterRejections();
  batch->rows = count;
  return count;
}

const std::shared_ptr<const TlcsFile>& FullScanIterator::EnsureBackingTlcs()
    const {
  if (!backing_tlcs_checked_) {
    backing_tlcs_ = table_->GetBackingTlcsStore();
    backing_tlcs_checked_ = true;
  }
  return backing_tlcs_;
}

void FullScanIterator::ClearStubBlockState() {
  stub_block_idx_ = LSTableStore::kInvalidBlockIndex;
  stub_zone_maps_pass_ = false;
  stub_all_rows_match_ = -1;
  stub_current_pid_ = 0;
  stub_next_page_id_ = 0;
  stub_block_row_count_ = 0;
  stub_matches_computed_ = false;
  stub_match_cursor_ = 0;
  stub_match_rows_.clear();
  stub_row_materialized_ = true;
}

bool FullScanIterator::TryEnterStubPage() {
  if (lock_rows_ || page_ == nullptr ||
      !(*page_)->body.row_page.IsColumnarStub() ||
      !CanStreamStub(*txn_, **page_) ||
      (projection_.has_value() && RowPlan() == nullptr)) {
    return false;
  }
  const Schema& schema = table_->GetSchema();
  for (slot_t i = 0; i < schema.ColumnCount(); ++i) {
    const ValueType type = schema.GetColumn(i).Type();
    if (schema.GetColumn(i).GetCollation() != 0 ||
        (type != ValueType::kInt64 && type != ValueType::kDate &&
         type != ValueType::kTime && type != ValueType::kDouble &&
         type != ValueType::kVarChar)) {
      return false;
    }
  }
  const auto& tlcs = EnsureBackingTlcs();
  if (tlcs == nullptr) {
    FullScanInternal::InvalidateStub(
        *this, StatusError(StatusCode::kNotExists,
                           "stub page missing backing tlcs store"));
    DropPageLatch();
    return false;
  }
  const page_id_t pid = pos_.page_id;
  const page_id_t next_pid = (*page_)->body.row_page.next_page_id_;
  DropPageLatch();
  const uint32_t bidx = tlcs->FindBlockIndex(pid);
  if (bidx == LSTableStore::kInvalidBlockIndex) {
    FullScanInternal::InvalidateStub(
        *this, StatusError(StatusCode::kCorrupt,
                           "stub page missing from backing tlcs directory"));
    return false;
  }
  if (stub_cache_ == nullptr) {
    stub_cache_ = std::make_unique<StubBlockCache>();
  }
  if (stub_cache_->read_ctx_owner != tlcs.get()) {
    stub_cache_->read_ctx = TlcsFile::MmapReadContext{};
    stub_cache_->read_ctx_owner = tlcs.get();
  }
  StatusOr<uint32_t> rc = tlcs->BlockRowCount(bidx, &stub_cache_->read_ctx);
  if (!rc.HasValue()) {
    FullScanInternal::InvalidateStub(*this, rc.GetStatus());
    return false;
  }
  stub_block_idx_ = bidx;
  stub_zone_maps_pass_ = false;
  stub_all_rows_match_ = -1;
  stub_current_pid_ = pid;
  stub_next_page_id_ = next_pid;
  stub_block_row_count_ = rc.Value();
  stub_row_materialized_ = false;
  return true;
}

bool FullScanIterator::AdvanceFromStubPage() {
  const page_id_t predecessor = stub_current_pid_;
  const page_id_t saved_next = stub_next_page_id_;
  ClearStubBlockState();
  return FullScanInternal::AdvanceChain(*this, predecessor, saved_next);
}

bool FullScanIterator::StubBlockAllRowsMatch(const TlcsFile& tlcs,
                                             uint32_t block_idx) const {
  if (!FullScanInternal::HasNoRowFilters(*this)) {
    return false;
  }
  return (peek_compares_ == nullptr || peek_compares_->empty())
             ? true
             : tlcs.BlockAllRowsMatchPeek(block_idx, *peek_compares_);
}

void FullScanIterator::GatherStubFilterCols(bool include_keep_cols,
                                            std::vector<slot_t>* out) const {
  out->clear();
  if (include_keep_cols) {
    out->insert(out->end(), typed_keep_slots_.begin(), typed_keep_slots_.end());
  }
  FullScanInternal::ForEachFilterColumn(*this, true, [&](slot_t c) {
    out->push_back(c);
    return true;
  });
  std::sort(out->begin(), out->end());
  out->erase(std::unique(out->begin(), out->end()), out->end());
}

bool FullScanIterator::EnsureStubBlockColumns(
    uint32_t block_idx, page_id_t pid, std::span<const slot_t> columns,
    std::span<const uint32_t> surviving_rows) const {
  const auto& tlcs = EnsureBackingTlcs();
  if (tlcs == nullptr) {
    status_ = StatusError(StatusCode::kNotExists,
                          "stub page missing backing tlcs store");
    return false;
  }
  const slot_t ncols = table_->GetSchema().ColumnCount();
  constexpr slot_t kNoChunk = std::numeric_limits<slot_t>::max();
  if (stub_cache_ == nullptr) {
    stub_cache_ = std::make_unique<StubBlockCache>();
  }
  if (stub_cache_->col_chunk_idx.size() != ncols) {
    stub_cache_->col_chunk_idx.assign(ncols, kNoChunk);
    stub_cache_->block.pid = 0;
    stub_cache_->block.block_index = LSTableStore::kInvalidBlockIndex;
  }
  if (stub_cache_->read_ctx_owner != tlcs.get()) {
    stub_cache_->read_ctx = TlcsFile::MmapReadContext{};
    stub_cache_->read_ctx_owner = tlcs.get();
  }
  if (stub_cache_->block.pid != pid ||
      stub_cache_->block.block_index != block_idx) {
    StatusOr<uint32_t> rc =
        tlcs->BlockRowCount(block_idx, &stub_cache_->read_ctx);
    if (!rc.HasValue()) {
      status_ = rc.GetStatus();
      return false;
    }
    stub_cache_->block.block_index = block_idx;
    stub_cache_->block.pid = pid;
    stub_cache_->output_ready = false;
    stub_cache_->block.row_count = rc.Value();
    stub_cache_->block.column_ids.clear();
    for (size_t i = 0; i < stub_cache_->block.columns.size(); ++i) {
      if (i >= stub_cache_->block.cached_columns.size() ||
          stub_cache_->block.cached_columns[i] == nullptr) {
        stub_cache_->free_chunks.push_back(
            std::move(stub_cache_->block.columns[i]));
      }
    }
    stub_cache_->block.columns.clear();
    stub_cache_->block.cached_columns.clear();
    std::ranges::fill(stub_cache_->col_chunk_idx, kNoChunk);
    stub_cache_->has_sparse_cols = false;
  }
  std::vector<slot_t> missing;
  missing.reserve(columns.size());
  for (const slot_t c : columns) {
    if (c < ncols && stub_cache_->col_chunk_idx[c] == kNoChunk) {
      missing.push_back(c);
    }
  }
  if (missing.empty()) {
    return true;
  }
  std::sort(missing.begin(), missing.end());
  missing.erase(std::unique(missing.begin(), missing.end()), missing.end());
  TlcsFile::DecodedBlock& delta = stub_cache_->delta;
  delta.column_ids.clear();
  delta.columns.clear();
  delta.columns.reserve(missing.size());
  for (size_t i = 0; i < missing.size() && !stub_cache_->free_chunks.empty();
       ++i) {
    delta.columns.push_back(std::move(stub_cache_->free_chunks.back()));
    stub_cache_->free_chunks.pop_back();
  }
  const Status ds = tlcs->DecodeBlockColumnsWithOptions(
      block_idx, missing, table_->GetSchema(), &delta,
      /*materialize_dict_ints=*/true, &stub_cache_->io_scratch, {},
      /*read_projected_streams_directly=*/false, surviving_rows,
      /*allow_zero_copy_cache=*/true, &stub_cache_->read_ctx);
  if (!ds.ok()) {
    status_ = ds;
    return false;
  }
  if (!surviving_rows.empty()) {
    stub_cache_->has_sparse_cols = true;
  }
  stub_cache_->block.row_count = delta.row_count;
  for (size_t i = 0; i < delta.column_ids.size(); ++i) {
    const slot_t cid = delta.column_ids[i];
    if (stub_cache_->block.columns.size() >=
        std::numeric_limits<slot_t>::max()) {
      status_ = StatusError(StatusCode::kCorrupt,
                            "columnar stub has too many columns");
      return false;
    }
    const auto idx = static_cast<slot_t>(stub_cache_->block.columns.size());
    stub_cache_->block.column_ids.push_back(cid);
    stub_cache_->block.columns.push_back(std::move(delta.columns[i]));
    stub_cache_->block.cached_columns.push_back(
        i < delta.cached_columns.size() ? std::move(delta.cached_columns[i])
                                        : nullptr);
    if (cid < stub_cache_->col_chunk_idx.size()) {
      stub_cache_->col_chunk_idx[cid] = idx;
    }
  }
  return true;
}

// Lean proof: lean/TinylambOpt/Execution/VectorizedJoinAndPruning.lean
//   (filterColumnAtATime_eq_row_at_a_time)
void FullScanIterator::ComputeStubBlockMatches(uint32_t start_row) {
  stub_match_rows_.clear();
  stub_match_cursor_ = 0;
  stub_matches_computed_ = true;
  if (stub_cache_ == nullptr || start_row >= stub_block_row_count_) {
    return;
  }
  const uint32_t rc = stub_block_row_count_, initial_count = rc - start_row;
  bool initialized = false;

  auto apply_pred = [&](auto&& fn) {
    if (!initialized) {
      stub_match_rows_.resize(initial_count);
      uint32_t* out = stub_match_rows_.data();
      size_t k = 0;
      for (uint32_t r = start_row; r < rc; ++r) {
        out[k] = r;
        k += static_cast<size_t>(fn(r));
      }
      stub_match_rows_.resize(k);
      initialized = true;
      return;
    }
    uint32_t* out = stub_match_rows_.data();
    size_t k = 0;
    for (size_t i = 0; i < stub_match_rows_.size(); ++i) {
      const uint32_t r = out[i];
      out[k] = r;
      k += static_cast<size_t>(fn(r));
    }
    stub_match_rows_.resize(k);
  };
  auto resolve_stub_col =
      [&](slot_t col_idx,
          bool want_varchar) -> const TlcsFile::DecodedColumnChunk* {
    const auto* col = stub_cache_->ColumnPtr(col_idx);
    if (col == nullptr) {
      return nullptr;
    }
    const bool ok = want_varchar ? (col->type == ValueType::kVarChar)
                                 : (col->type == ValueType::kInt64 ||
                                    col->type == ValueType::kDate ||
                                    col->type == ValueType::kTime);
    return ok ? col : nullptr;
  };
  auto run_col_pred = [&](const TlcsFile::DecodedColumnChunk& col, auto&& fn) {
    const int64_t* cells = col.int_cells.data();
    if (!col.has_null) {
      apply_pred([cells, fn](uint32_t r) noexcept { return fn(cells[r]); });
    } else {
      apply_pred([&col, cells, fn](uint32_t r) noexcept {
        return !col.IsNull(r) && fn(cells[r]);
      });
    }
  };
  auto run_runtime_filter = [&](slot_t col_idx, const RuntimeFilterGroup* rf,
                                const std::unordered_set<int64_t>* kf) {
    const size_t before = initialized ? stub_match_rows_.size() : initial_count;
    const bool rejects_all = (rf != nullptr && rf->RejectsAll());
    const bool bypassed =
        (rf != nullptr && !rejects_all && rf->IsDynamicallyBypassed());
    const auto* col_ptr =
        rejects_all ? nullptr : resolve_stub_col(col_idx, false);
    if (col_ptr == nullptr) {
      stub_match_rows_.clear();
      if (rf != nullptr && before > 0) {
        rf->RecordRejected(before);
      }
      return false;
    }
    if (bypassed) {
      if (col_ptr->has_null) {
        apply_pred(
            [col_ptr](uint32_t r) noexcept { return !col_ptr->IsNull(r); });
        if (before > stub_match_rows_.size()) {
          rf->RecordRejected(before - stub_match_rows_.size());
        }
        return !stub_match_rows_.empty();
      }
      return !initialized || !stub_match_rows_.empty();
    }
    const FastIntFilter filter(rf, kf);
    run_col_pred(*col_ptr,
                 [filter](int64_t v) noexcept { return filter.Matches(v); });
    if (rf != nullptr && before > stub_match_rows_.size()) {
      rf->RecordRejected(before - stub_match_rows_.size());
    }
    return !stub_match_rows_.empty();
  };

  struct IntFilterEntry {
    slot_t col{0};
    const RuntimeFilterGroup* rf{nullptr};
    const std::unordered_set<int64_t>* kf{nullptr};
    RuntimeFilterOrderKey key{};
    bool selective{false};
  };
  std::array<IntFilterEntry, 16> int_filters{};
  size_t n_int_filters = 0;
  auto push_int = [&](slot_t col, const RuntimeFilterGroup* rf,
                      const std::unordered_set<int64_t>* kf) {
    if (n_int_filters >= int_filters.size()) {
      return false;
    }
    RuntimeFilterOrderKey key = ComputeRuntimeFilterOrderKey(rf, n_int_filters);
    if (rf == nullptr && kf != nullptr) {
      key.tier = 2U;
      key.non_dense = 1U;
    }
    const bool selective =
        key.tier == 0U ||
        (rf != nullptr && key.tier < 3U &&
         (rf->has_dense_bits() || rf->IsInlineBlockedBloom()));
    int_filters[n_int_filters++] = {
        .col = col, .rf = rf, .kf = kf, .key = key, .selective = selective};
    return true;
  };
  if (key_column_.has_value() &&
      (runtime_filter_ != nullptr || key_filter_ != nullptr)) {
    push_int(*key_column_, runtime_filter_, key_filter_);
  }
  size_t extra_absorbed = 0;
  for (const ExtraRuntimeFilter& f : extra_runtime_filters_) {
    if (!push_int(f.column, f.group, nullptr)) {
      break;
    }
    ++extra_absorbed;
  }
  for (size_t i = 1; i < n_int_filters; ++i) {
    const IntFilterEntry cur = int_filters[i];
    size_t j = i;
    while (j > 0 && cur.key < int_filters[j - 1].key) {
      int_filters[j] = int_filters[j - 1];
      --j;
    }
    int_filters[j] = cur;
  }
  const auto run_int_pass = [&](bool want_selective) {
    return std::ranges::all_of(std::span{int_filters.data(), n_int_filters},
                               [&](const IntFilterEntry& f) {
                                 return f.selective != want_selective ||
                                        run_runtime_filter(f.col, f.rf, f.kf);
                               });
  };
  if (!run_int_pass(true)) {
    return;
  }
  if (peek_compares_ != nullptr) {
    for (const IntegerPeekCompare& pred : *peek_compares_) {
      const auto* col_ptr = resolve_stub_col(pred.column, false);
      if (col_ptr == nullptr) {
        stub_match_rows_.clear();
        return;
      }
      const auto& col = *col_ptr;
      // Lean proof: filter_skip_always_true.
      if (!col.has_null && col.has_min_max && !col.is_unsigned &&
          RangeAlwaysSatisfies(pred.op, col.min_int, col.max_int,
                               pred.constant)) {
        continue;
      }
      run_col_pred(col, [op = pred.op, c = pred.constant,
                         u = col.is_unsigned](int64_t v) noexcept {
        return MatchIntegerCompare(v, op, c, u);
      });
      if (stub_match_rows_.empty()) {
        return;
      }
    }
  }
  if (!run_int_pass(false)) {
    return;
  }
  for (size_t ei = extra_absorbed; ei < extra_runtime_filters_.size(); ++ei) {
    if (!run_runtime_filter(extra_runtime_filters_[ei].column,
                            extra_runtime_filters_[ei].group, nullptr)) {
      return;
    }
  }
  const auto apply_counted = [&](const RuntimeFilterGroup* g, auto&& keep_fn) {
    uint64_t rej = 0;
    apply_pred([&](uint32_t r) noexcept {
      const bool ok = keep_fn(r);
      rej += static_cast<uint64_t>(!ok);
      return ok;
    });
    if (rej > 0) {
      g->RecordRejected(rej);
    }
    return !stub_match_rows_.empty();
  };
  const auto vf_order = FullScanInternal::RefreshRfOrder(
      varchar_runtime_filters_, &varchar_rf_order_);
  for (size_t vfi = 0; vfi < varchar_runtime_filters_.size(); ++vfi) {
    const ExtraRuntimeFilter& vf =
        varchar_runtime_filters_[vf_order.empty() ? vfi : vf_order[vfi]];
    const size_t before = initialized ? stub_match_rows_.size() : initial_count;
    if (vf.group->RejectsAll()) {
      stub_match_rows_.clear();
      if (before > 0) {
        vf.group->RecordRejected(before);
      }
      return;
    }
    const auto* col_ptr = resolve_stub_col(vf.column, true);
    if (col_ptr == nullptr) {
      stub_match_rows_.clear();
      return;
    }
    if (vf.group->IsDynamicallyBypassed()) {
      if (col_ptr->has_null &&
          !apply_counted(vf.group, [&](uint32_t r) noexcept {
            return !col_ptr->IsNull(r);
          })) {
        return;
      }
      continue;
    }
    if (!apply_counted(vf.group, [&](uint32_t r) noexcept {
          return !col_ptr->IsNull(r) &&
                 !vf.group->RejectString(col_ptr->VarcharAt(r));
        })) {
      return;
    }
  }
  const auto cf_order = FullScanInternal::RefreshRfOrder(
      composite_runtime_filters_, &composite_rf_order_);
  for (size_t cfi = 0; cfi < composite_runtime_filters_.size(); ++cfi) {
    const CompositeRuntimeFilter& cf =
        composite_runtime_filters_[cf_order.empty() ? cfi : cf_order[cfi]];
    const size_t before = initialized ? stub_match_rows_.size() : initial_count;
    if (cf.group->RejectsAll()) {
      stub_match_rows_.clear();
      if (before > 0) {
        cf.group->RecordRejected(before);
      }
      return;
    }
    bool any_nullable = false;
    if (!std::ranges::all_of(cf.columns, [&](slot_t c) {
          const auto* col = stub_cache_->ColumnPtr(c);
          if (col != nullptr && col->has_null) {
            any_nullable = true;
          }
          return col != nullptr && (col->type == ValueType::kInt64 ||
                                    col->type == ValueType::kDate ||
                                    col->type == ValueType::kTime ||
                                    col->type == ValueType::kVarChar);
        })) {
      stub_match_rows_.clear();
      if (before > 0) {
        cf.group->RecordRejected(before);
      }
      return;
    }
    if (cf.group->IsDynamicallyBypassed()) {
      if (any_nullable && !apply_counted(cf.group, [&](uint32_t r) noexcept {
            for (const slot_t c : cf.columns) {
              const auto* col = stub_cache_->ColumnPtr(c);
              if (col == nullptr || col->IsNull(r)) {
                return false;
              }
            }
            return true;
          })) {
        return;
      }
      continue;
    }
    if (!apply_counted(cf.group, [&](uint32_t r) noexcept {
          bool oom_fail_open = false;
          return FullScanInternal::EvalCompositeFilter(
              cf, r, [&](slot_t c) { return stub_cache_->ColumnPtr(c); },
              composite_tuple_scratch_, &oom_fail_open);
        })) {
      return;
    }
  }
  if (!initialized) {
    stub_match_rows_.resize(initial_count);
    std::iota(stub_match_rows_.begin(), stub_match_rows_.end(), start_row);
  }
}

void FullScanIterator::EnsureStubRowMaterialized() const {
  if (stub_row_materialized_ ||
      stub_block_idx_ == LSTableStore::kInvalidBlockIndex) {
    return;
  }
  if (!pos_.IsValid() || pos_.slot >= stub_block_row_count_) {
    current_row_.Clear();
    stub_row_materialized_ = true;
    return;
  }
  if (stub_cache_ == nullptr) {
    stub_cache_ = std::make_unique<StubBlockCache>();
  }
  auto& cols = stub_cache_->output_columns;
  if (!stub_cache_->output_ready || stub_cache_->block.pid != pos_.page_id ||
      stub_cache_->block.block_index != stub_block_idx_) {
    if (projection_.has_value()) {
      cols = *projection_;
    } else {
      cols.resize(table_->GetSchema().ColumnCount());
      for (size_t c = 0; c < cols.size(); ++c) {
        cols[c] = static_cast<slot_t>(c);
      }
    }
    const std::span<const uint32_t> surviving_rows =
        (stub_matches_computed_ && !stub_match_rows_.empty() &&
         stub_match_rows_.size() < stub_block_row_count_)
            ? std::span<const uint32_t>(stub_match_rows_)
            : std::span<const uint32_t>{};
    if (!EnsureStubBlockColumns(stub_block_idx_, pos_.page_id, cols,
                                surviving_rows)) {
      pos_.page_id = ~0ULL;
      current_row_.Clear();
      stub_row_materialized_ = true;
      return;
    }
    stub_cache_->output_ready = true;
  }
  MaterializeColumnarRow(cols, pos_.slot,
                         [&](slot_t c) { return stub_cache_->ColumnPtr(c); });
  stub_row_materialized_ = true;
}

size_t FullScanIterator::DecodeStubBlockBatch(TypedCellBatch* batch,
                                              size_t count_offset,
                                              size_t max_rows) {
  if (stub_block_idx_ == LSTableStore::kInvalidBlockIndex || max_rows == 0) {
    return 0;
  }
  const auto& tlcs = EnsureBackingTlcs();
  if (tlcs == nullptr) {
    FullScanInternal::InvalidateStub(
        *this, StatusError(StatusCode::kNotExists,
                           "stub page missing backing tlcs store"));
    return 0;
  }
  const auto fail_stub = [&]() -> size_t {
    FullScanInternal::InvalidateStub(*this);
    return 0;
  };
  const auto skip_stub = [&]() -> size_t {
    if (!AdvanceFromStubPage()) {
      pos_.page_id = ~0ULL;
    }
    return 0;
  };
  if (!FullScanInternal::StubZoneMapsPass(*this, *tlcs) ||
      pos_.slot >= stub_block_row_count_) {
    return skip_stub();
  }
  const bool all_match = StubBlockAllRowsMatch(*tlcs, stub_block_idx_);
  if (!all_match) {
    if (!FullScanInternal::EnsureStubMatches(*this)) {
      return fail_stub();
    }
    if (stub_match_cursor_ >= stub_match_rows_.size()) {
      return skip_stub();
    }
  }
  if (!EnsureStubBlockColumns(stub_block_idx_, pos_.page_id, typed_keep_slots_,
                              stub_match_rows_)) {
    return fail_stub();
  }
  bool kept_has_null = false;
  for (const slot_t c : typed_keep_slots_) {
    const auto* col = stub_cache_->ColumnPtr(c);
    if (col == nullptr) {
      return fail_stub();
    }
    kept_has_null = kept_has_null || col->has_null;
  }
  static const TlcsFile::DecodedColumnChunk kEmptyChunk{};
  auto resolve = [&](slot_t c) {
    const auto* col = stub_cache_->ColumnPtr(c);
    return ColWrapper<TlcsFile::DecodedColumnChunk>{
        .col = col != nullptr ? *col : kEmptyChunk};
  };
  const auto next_match_slot = [&]() -> slot_t {
    return static_cast<slot_t>(stub_match_cursor_ < stub_match_rows_.size()
                                   ? stub_match_rows_[stub_match_cursor_]
                                   : stub_block_row_count_);
  };
  size_t emitted = 0;
  if (!kept_has_null && !batch->capture_positions && all_match) {
    const uint32_t r0 = pos_.slot;
    emitted = std::min<size_t>(stub_block_row_count_ - r0, max_rows);
    if (!EmitColumnarSlice<true>(batch, count_offset, r0, nullptr, emitted,
                                 typed_keep_slots_, typed_varchar_slot_,
                                 resolve, &status_)) {
      return fail_stub();
    }
    pos_.slot = static_cast<slot_t>(r0 + emitted);
  } else if (!kept_has_null && !batch->capture_positions) {
    emitted = std::min<size_t>(max_rows,
                               stub_match_rows_.size() - stub_match_cursor_);
    const uint32_t* match_rows = stub_match_rows_.data() + stub_match_cursor_;
    stub_match_cursor_ += emitted;
    pos_.slot = next_match_slot();
    if (emitted > 0 &&
        !EmitColumnarSlice<false>(batch, count_offset, 0, match_rows, emitted,
                                  typed_keep_slots_, typed_varchar_slot_,
                                  resolve, &status_)) {
      return fail_stub();
    }
  } else {
    uint32_t r = pos_.slot;
    while (emitted < max_rows &&
           (all_match ? r < stub_block_row_count_
                      : stub_match_cursor_ < stub_match_rows_.size())) {
      const uint32_t row_id =
          all_match ? r++ : stub_match_rows_[stub_match_cursor_++];
      if (!EmitColumnarRowAt(batch, count_offset + emitted, row_id, resolve,
                             [&](auto& positions) {
                               positions.emplace_back(
                                   pos_.page_id, static_cast<slot_t>(row_id));
                             })) {
        return fail_stub();
      }
      ++emitted;
    }
    pos_.slot = all_match ? static_cast<slot_t>(r) : next_match_slot();
  }
  if (pos_.slot >= stub_block_row_count_) {
    (void)skip_stub();
  }
  return emitted;
}

bool FullScanIterator::IsValid() const { return pos_.IsValid(); }

const Row& FullScanIterator::operator*() const {
  EnsureLSTableRowMaterialized();
  EnsureStubRowMaterialized();
  return current_row_;
}
Row& FullScanIterator::operator*() {
  EnsureLSTableRowMaterialized();
  EnsureStubRowMaterialized();
  return current_row_;
}

void FullScanIterator::Dump(std::ostream& o, int /*indent*/) const {
  o << "FullScan: " << table_->schema_.Name();
  if (runtime_filter_ != nullptr && runtime_filter_column_.has_value()) {
    o << " (runtime filter: " << runtime_filter_->Describe() << " on column "
      << *runtime_filter_column_ << ")";
  }
}

}  // namespace tinylamb
