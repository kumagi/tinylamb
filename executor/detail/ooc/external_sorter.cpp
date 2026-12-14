/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/ooc/external_sorter.hpp"

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <new>
#include <stdexcept>
#include <utility>

#include "common/container_util.hpp"
#include "common/log_message.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/process.hpp"
#include "common/scope_exit.hpp"
#include "executor/detail/ooc/alloc_safe.hpp"
#include "executor/detail/ooc/chunk_codec.hpp"
#include "transaction/transaction.hpp"
#include "type/collation.hpp"
#include "type/row_block_codec.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
namespace {

constexpr size_t kWriteBatchRows = 256;
constexpr size_t kWriteBatchMaxBytes = 16ULL
                                       << 10;  // 16 KiB baseline decode unit
constexpr size_t kPeakReportStepBytes = size_t{64} << 10;
constexpr size_t kMaxRetainedScratchBytes = size_t{256} << 10;
constexpr uint8_t kRunFormatDataChunk = 0x43;  // 'C'
constexpr uint8_t kRunFormatRowBlock = 0x52;   // 'R'

[[nodiscard]] size_t ComputeInitialWriterBufBytes(size_t budget) noexcept {
  return budget > 0 ? std::clamp<size_t>(budget / 8, 4096, size_t{256} << 10)
                    : (size_t{256} << 10);
}

[[nodiscard]] size_t ComputeWriteBatchMaxBytes(size_t writer_buf_bytes,
                                               size_t budget) noexcept {
  const size_t min_batch =
      budget > 0
          ? std::clamp<size_t>(budget / 8, size_t{4096}, kWriteBatchMaxBytes)
          : kWriteBatchMaxBytes;
  return std::clamp<size_t>(writer_buf_bytes / 4, min_batch,
                            SpillStore::kBlockSize);
}

enum class KeyPreviewKind : uint8_t {
  kNone = 0,
  kSignedInt = 1,
  kUnsignedInt = 2,
  kDate = 3,
  kDouble = 4,
  kVarCharBinary = 5,
  kVarCharCi = 6,
  kVarCharFolded = 7,
};

[[nodiscard]] constexpr bool PreviewKindIsExactScalar(
    KeyPreviewKind kind) noexcept {
  return kind == KeyPreviewKind::kSignedInt ||
         kind == KeyPreviewKind::kUnsignedInt ||
         kind == KeyPreviewKind::kDate || kind == KeyPreviewKind::kDouble;
}

// Writes a single tagged columnar DataChunk frame (`[tag='C'][u32
// len][payload]`) readable by `AdvanceMergeStream` via `ReadDataChunk`.
Status WriteTaggedDataChunkFrame(SpillSegmentWriter* writer,
                                 const DataChunk& chunk, std::string* scratch) {
  scratch->clear();
  scratch->push_back(static_cast<char>(kRunFormatDataChunk));
  const uint32_t placeholder = 0;
  scratch->append(reinterpret_cast<const char*>(&placeholder),
                  sizeof(placeholder));
  RETURN_IF_FAIL(EncodeDataChunk(chunk, scratch));
  const size_t payload_bytes = scratch->size() - 1 - sizeof(uint32_t);
  if (payload_bytes > std::numeric_limits<uint32_t>::max()) {
    return StatusError(StatusCode::kTooBigData,
                       "DataChunk sort frame exceeds uint32_t");
  }
  const auto len32 = static_cast<uint32_t>(payload_bytes);
  std::memcpy(scratch->data() + 1, &len32, sizeof(len32));
  return writer->Write(scratch->data(), scratch->size());
}

// Encodes `rows[order_slice[i]]` into either a tagged columnar DataChunk frame
// (when all rows share the same non-zero column width, enabling FOR+BP/RLE/Dict
// compression) or a tagged `ReadRowBlock`-compatible frame. Leaves `rows`
// untouched if encoding or writing fails so callers can safely retry.
Status WriteTaggedIndexedBatch(SpillSegmentWriter* writer,
                               const std::vector<Row>& rows,
                               std::span<const uint32_t> order_slice,
                               DataChunk* chunk_scratch, std::string* scratch) {
  if (order_slice.empty()) {
    return Status::kSuccess;
  }
  if (order_slice.size() > std::numeric_limits<uint32_t>::max()) {
    return StatusError(StatusCode::kTooBigData,
                       "row block count exceeds uint32_t");
  }
  const size_t width = rows[order_slice.front()].Count();
  bool uniform_width = (width > 0);
  for (size_t i = 1; uniform_width && i < order_slice.size(); ++i) {
    if (rows[order_slice[i]].Count() != width) {
      uniform_width = false;
    }
  }
  if (uniform_width) {
    chunk_scratch->Reset();
    chunk_scratch->Reserve(order_slice.size());
    for (const uint32_t row_idx : order_slice) {
      chunk_scratch->Append(rows[row_idx]);
    }
    return WriteTaggedDataChunkFrame(writer, *chunk_scratch, scratch);
  }
  scratch->clear();
  scratch->push_back(static_cast<char>(kRunFormatRowBlock));
  const auto count = static_cast<uint32_t>(order_slice.size());
  const uint32_t zero = 0;
  scratch->append(reinterpret_cast<const char*>(&count), sizeof(count));
  scratch->append(reinterpret_cast<const char*>(&zero), sizeof(zero));
  const size_t payload_start = scratch->size();
  for (const uint32_t row_idx : order_slice) {
    RETURN_IF_FAIL(EncodeSpillRow(rows[row_idx], scratch));
  }
  const size_t payload_bytes = scratch->size() - payload_start;
  if (payload_bytes > std::numeric_limits<uint32_t>::max()) {
    return StatusError(StatusCode::kTooBigData,
                       "row block payload exceeds uint32_t");
  }
  const auto pbytes = static_cast<uint32_t>(payload_bytes);
  std::memcpy(scratch->data() + 1 + sizeof(uint32_t), &pbytes,
              sizeof(uint32_t));
  return writer->Write(scratch->data(), scratch->size());
}

Status WriteTaggedRowSlice(SpillSegmentWriter* writer,
                           std::span<const Row> batch, DataChunk* chunk_scratch,
                           std::string* scratch) {
  if (batch.empty()) {
    return Status::kSuccess;
  }
  if (batch.size() > std::numeric_limits<uint32_t>::max()) {
    return StatusError(StatusCode::kTooBigData,
                       "row block count exceeds uint32_t");
  }
  const size_t width = batch.front().Count();
  bool uniform_width = (width > 0);
  for (size_t i = 1; uniform_width && i < batch.size(); ++i) {
    if (batch[i].Count() != width) {
      uniform_width = false;
    }
  }
  if (uniform_width) {
    chunk_scratch->Reset();
    chunk_scratch->Reserve(batch.size());
    for (const Row& row : batch) {
      chunk_scratch->Append(row);
    }
    return WriteTaggedDataChunkFrame(writer, *chunk_scratch, scratch);
  }
  scratch->clear();
  scratch->push_back(static_cast<char>(kRunFormatRowBlock));
  const auto count = static_cast<uint32_t>(batch.size());
  const uint32_t zero = 0;
  scratch->append(reinterpret_cast<const char*>(&count), sizeof(count));
  scratch->append(reinterpret_cast<const char*>(&zero), sizeof(zero));
  const size_t payload_start = scratch->size();
  for (const Row& row : batch) {
    RETURN_IF_FAIL(EncodeSpillRow(row, scratch));
  }
  const size_t payload_bytes = scratch->size() - payload_start;
  if (payload_bytes > std::numeric_limits<uint32_t>::max()) {
    return StatusError(StatusCode::kTooBigData,
                       "row block payload exceeds uint32_t");
  }
  const auto pbytes = static_cast<uint32_t>(payload_bytes);
  std::memcpy(scratch->data() + 1 + sizeof(uint32_t), &pbytes,
              sizeof(uint32_t));
  return writer->Write(scratch->data(), scratch->size());
}

[[nodiscard]] inline uint64_t EncodeDoublePreview(double d, bool asc) noexcept {
  uint64_t u = 0;
  if (std::isnan(d)) {
    u = 0;
  } else {
    if (d == 0.0) {
      d = 0.0;
    }
    uint64_t bits = 0;
    std::memcpy(&bits, &d, sizeof(bits));
    if ((bits >> 63) != 0) {
      u = ~bits;
    } else {
      u = bits | (uint64_t{1} << 63);
    }
  }
  return asc ? u : ~u;
}

[[nodiscard]] inline uint64_t EncodeVarCharPreview(std::string_view s, bool ci,
                                                   bool asc) noexcept {
  uint64_t u = 0;
  const size_t n = std::min<size_t>(s.size(), 8);
  for (size_t i = 0; i < n; ++i) {
    const char ch = ci ? AsciiToLower(s[i]) : s[i];
    u |= static_cast<uint64_t>(static_cast<unsigned char>(ch))
         << (56U - (i * 8U));
  }
  return asc ? u : ~u;
}

[[nodiscard]] inline int CompareFoldedVarChar(std::string_view lhs, bool lhs_ci,
                                              std::string_view rhs,
                                              bool rhs_ci) noexcept {
  if (!lhs_ci && !rhs_ci) {
    return lhs.compare(rhs);
  }
  const size_t n = std::min(lhs.size(), rhs.size());
  for (size_t i = 0; i < n; ++i) {
    const auto lc =
        static_cast<unsigned char>(lhs_ci ? AsciiToLower(lhs[i]) : lhs[i]);
    const auto rc =
        static_cast<unsigned char>(rhs_ci ? AsciiToLower(rhs[i]) : rhs[i]);
    if (lc != rc) {
      return lc < rc ? -1 : 1;
    }
  }
  if (lhs.size() != rhs.size()) {
    return lhs.size() < rhs.size() ? -1 : 1;
  }
  return 0;
}

[[nodiscard]] KeyPreviewKind EncodeKeyPreview(const Value& v, bool asc,
                                              bool ignore_coll, bool fold_ci,
                                              Collation key_coll,
                                              uint64_t* preview_out) noexcept {
  switch (v.type) {
    case ValueType::kInt64:
      if (v.IsUnsigned()) {
        const auto u = static_cast<uint64_t>(v.value.int_value);
        *preview_out = asc ? u : ~u;
        return KeyPreviewKind::kUnsignedInt;
      } else {
        const uint64_t u =
            static_cast<uint64_t>(v.value.int_value) ^ (uint64_t{1} << 63);
        *preview_out = asc ? u : ~u;
        return KeyPreviewKind::kSignedInt;
      }
    case ValueType::kDate: {
      const uint64_t u =
          static_cast<uint64_t>(v.value.int_value) ^ (uint64_t{1} << 63);
      *preview_out = asc ? u : ~u;
      return KeyPreviewKind::kDate;
    }
    case ValueType::kDouble:
      *preview_out = EncodeDoublePreview(v.value.double_value, asc);
      return KeyPreviewKind::kDouble;
    case ValueType::kVarChar: {
      if (v.IsInterval()) {
        return KeyPreviewKind::kNone;
      }
      const std::string_view sv = v.value.varchar_value;
      if (!ignore_coll && !fold_ci && EnumRank(sv) >= 0) {
        return KeyPreviewKind::kNone;
      }
      if (fold_ci) {
        *preview_out = EncodeVarCharPreview(
            sv, CollationOf(v) == Collation::kCaseInsensitive, asc);
        return KeyPreviewKind::kVarCharFolded;
      }
      const bool ci =
          !ignore_coll && ResolveCollation(key_coll, CollationOf(v)) ==
                              Collation::kCaseInsensitive;
      *preview_out = EncodeVarCharPreview(sv, ci, asc);
      return ci ? KeyPreviewKind::kVarCharCi : KeyPreviewKind::kVarCharBinary;
    }
    default:
      return KeyPreviewKind::kNone;
  }
}

}  // namespace

// P34/61: loser tree over the merge streams (memory.md §3.4 requirement,
// previously a std::binary_heap over full Rows).  Leaves are stream indices
// padded to a power of two; `losers[0]` holds the current winner and
// `losers[1..K-1]` the parked loser of each internal match.  A pop replays
// the consumed leaf against the losers parked on its path, costing exactly
// log2(K) comparisons (the heap needed ~2 log2).  Players are compared via
// a caller-supplied `key_beats(a, b)` over the streams' cached key cells
// (already strict-total: equal keys break by lower stream index); -1 slots
// and inactive (exhausted) streams always lose.
struct ExternalSorter::LoserMerge {
  size_t K{0};
  std::vector<int> losers;
  std::vector<uint8_t> active;

  void SetActive(size_t i, bool is_active) { active[i] = is_active ? 1 : 0; }
  // -1 (all players exhausted / never inserted) ends the merge: an
  // exhausted leaf stays in the tree but can never be the winner.
  [[nodiscard]] int Top() const {
    if (losers.empty() || losers[0] < 0 ||
        active[static_cast<size_t>(losers[0])] == 0) {
      return -1;
    }
    return losers[0];
  }

  template <typename KeyBeats>
  [[nodiscard]] bool Better(int a, int b, const KeyBeats& key_beats) const {
    const bool a_live = a >= 0 && active[static_cast<size_t>(a)] != 0;
    const bool b_live = b >= 0 && active[static_cast<size_t>(b)] != 0;
    if (a_live != b_live) {
      return a_live;
    }
    if (!a_live) {
      return false;
    }
    return key_beats(a, b);
  }

  template <typename KeyBeats>
  void Build(size_t num_streams, const std::vector<uint8_t>& initial_active,
             const KeyBeats& key_beats) {
    K = 2;
    while (K < num_streams) {
      K <<= 1;
    }
    losers.assign(K, -1);
    active = initial_active;
    std::vector<int> win(2 * K, -1);
    for (size_t i = 0; i < num_streams; ++i) {
      win[K + i] = static_cast<int>(i);
    }
    for (size_t node = K - 1; node >= 1; --node) {
      const int a = win[2 * node];
      const int b = win[(2 * node) + 1];
      if (Better(a, b, key_beats)) {
        win[node] = a;
        losers[node] = b;
      } else {
        win[node] = b;
        losers[node] = a;
      }
    }
    losers[0] = win[1];
  }

  // Replays the path of stream `t` (its key changed or it was deactivated
  // via SetActive) after it was the winner.
  template <typename KeyBeats>
  void Replay(int t, const KeyBeats& key_beats) {
    if (t < 0) {
      return;
    }
    int cur = t;
    for (size_t node = (K + static_cast<size_t>(t)) >> 1; node >= 1;
         node >>= 1) {
      if (Better(losers[node], cur, key_beats)) {
        std::swap(cur, losers[node]);
      }
    }
    losers[0] = cur;
  }
};

ExternalSorter::ExternalSorter(Options options)
    : options_(std::move(options)),
      spill_store_alive_(options_.spill_store != nullptr
                             ? options_.spill_store->LifetimeToken()
                             : SpillStore::LifetimeTokenHandle{}) {
  key_orders_.reserve(options_.keys.size());
  for (const OocSortKey& k : options_.keys) {
    key_orders_.push_back(MakeSortKeyOrder(k));
  }
  if (options_.register_consumer_guard) {
    consumer_guard_.emplace(options_.grant);
  }
  if (options_.grant != nullptr) {
    const size_t refill =
        options_.memory_budget_bytes > 0
            ? std::min<size_t>(
                  QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes,
                  std::max<size_t>(65536, options_.memory_budget_bytes / 4))
            : QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes;
    grant_cache_.emplace(options_.grant, refill);
  }
}

ExternalSorter::~ExternalSorter() { Reset(); }

size_t ExternalSorter::EffectiveBudgetBytes() const noexcept {
  size_t b = options_.memory_budget_bytes;
  if (options_.grant != nullptr) {
    const size_t grant_op = options_.grant->OperatorBudgetBytes();
    if (b == 0 || grant_op < b) {
      b = grant_op;
    }
  }
  return b;
}

int ExternalSorter::CompareRows(const Row& lhs, const Row& rhs) const noexcept {
  for (size_t i = 0; i < key_orders_.size(); ++i) {
    const size_t col_idx = options_.keys[i].column_index;
    const bool lhs_ok = col_idx < lhs.Count();
    const bool rhs_ok = col_idx < rhs.Count();
    const bool lhs_null = !lhs_ok || lhs[col_idx].IsNull();
    const bool rhs_null = !rhs_ok || rhs[col_idx].IsNull();
    if (lhs_null || rhs_null) {
      if (lhs_null == rhs_null) {
        continue;
      }
      // A missing column is the NULL peer of a present one, so place it by
      // the key's NULLS FIRST/LAST rule instead of unconditionally sorting
      // "has column" after "missing column" (which can invert against a
      // NULL-valued cell).  Upstream normally supplies one schema, but a
      // spilled and a resident run can disagree after a projection change.
      const bool nulls_first = key_orders_[i].NullsFirst();
      return nulls_first ? (lhs_null ? -1 : 1) : (lhs_null ? 1 : -1);
    }
    int cmp = 0;
    if ((options_.keys[i].ignore_collation_tags ||
         options_.keys[i].fold_ci_values) &&
        lhs[col_idx].type == ValueType::kVarChar &&
        rhs[col_idx].type == ValueType::kVarChar &&
        !lhs[col_idx].IsInterval() && !rhs[col_idx].IsInterval()) {
      const bool fold = options_.keys[i].fold_ci_values;
      const int raw = CompareFoldedVarChar(
          lhs[col_idx].value.varchar_value,
          fold && CollationOf(lhs[col_idx]) == Collation::kCaseInsensitive,
          rhs[col_idx].value.varchar_value,
          fold && CollationOf(rhs[col_idx]) == Collation::kCaseInsensitive);
      cmp = key_orders_[i].Ascending() ? raw : -raw;
    } else {
      cmp = key_orders_[i].Compare(lhs[col_idx], rhs[col_idx]);
    }
    if (cmp != 0) {
      return cmp;
    }
  }
  return 0;
}

// Lean proof: lean/TinylambOpt/ResearchProofs/PackedOrderKey.lean (sound)
// Lean proof: lean/TinylambOpt/ResearchProofs/StableRadix.lean (sound)
bool ExternalSorter::TrySortRowsPackedTwoKey(
    const std::vector<Row>& rows, std::vector<uint32_t>* order_out) const {
  if (::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_PACKED_ORDER_KEY")) {
    return false;
  }
  const size_t n = rows.size();
  if (n < 64 || n > std::numeric_limits<uint32_t>::max()) {
    return false;
  }
  if (options_.keys.size() < 2 || options_.keys.size() > 3 ||
      key_orders_.size() != options_.keys.size()) {
    return false;
  }
  const bool has_seq_col = (options_.keys.size() == 3);
  if (has_seq_col && !key_orders_[2].Ascending()) {
    return false;
  }

  const slot_t col0 = options_.keys[0].column_index;
  const slot_t col1 = options_.keys[1].column_index;
  const slot_t col2 = has_seq_col ? options_.keys[2].column_index : 0;
  const bool asc0 = key_orders_[0].Ascending();
  const bool nf0 = key_orders_[0].NullsFirst();
  const bool asc1 = key_orders_[1].Ascending();
  const bool nf1 = key_orders_[1].NullsFirst();

  struct PackedEntry {
    uint64_t key;
    uint32_t idx;
  };
  std::vector<PackedEntry> entries;
  std::vector<PackedEntry> scratch;
  if (!RunAllocSafe(
           [&]() -> Status {
             entries.resize(n);
             scratch.resize(n);
             return Status::kSuccess;
           },
           "packed order key scratch out of memory")
           .ok()) {
    return false;
  }

  static constexpr int64_t kRangeLimit = int64_t{1} << 30;
  std::array<std::optional<ValueType>, 2> seen_type{};
  int64_t prev_seq = 0;

  auto encode_half = [&](const Row& row, slot_t col, size_t k_idx, bool asc,
                         bool nf, uint32_t* out) -> bool {
    if (col >= row.Count() || row[col].IsNull()) {
      *out = nf ? 0x00000000U : 0xFFFFFFFFU;
      return true;
    }
    const Value& v = row[col];
    if (v.type != ValueType::kDate &&
        (v.type != ValueType::kInt64 || v.IsUnsigned())) {
      return false;
    }
    if (!seen_type[k_idx].has_value()) {
      seen_type[k_idx] = v.type;
    } else if (*seen_type[k_idx] != v.type) {
      return false;
    }
    const int64_t iv = v.value.int_value;
    if (iv < -kRangeLimit || iv > kRangeLimit - 1) {
      return false;
    }
    auto u = static_cast<uint32_t>(iv + kRangeLimit);
    if (!asc) {
      u = 0x7FFFFFFFU - u;
    }
    *out = nf ? (0x80000000U | u) : u;
    return true;
  };

  for (size_t i = 0; i < n; ++i) {
    const Row& row = rows[i];
    if (has_seq_col) {
      if (col2 >= row.Count() || row[col2].IsNull() ||
          row[col2].type != ValueType::kInt64 || row[col2].IsUnsigned()) {
        return false;
      }
      const int64_t seq = row[col2].value.int_value;
      if (i > 0 && seq <= prev_seq) {
        return false;
      }
      prev_seq = seq;
    }
    uint32_t h0 = 0;
    uint32_t h1 = 0;
    if (!encode_half(row, col0, 0, asc0, nf0, &h0) ||
        !encode_half(row, col1, 1, asc1, nf1, &h1)) {
      return false;
    }
    entries[i] = PackedEntry{
        .key = (static_cast<uint64_t>(h0) << 32) | static_cast<uint64_t>(h1),
        .idx = static_cast<uint32_t>(i)};
  }

  if (entries.empty()) {
    order_out->clear();
    return true;
  }
  for (unsigned shift = 0; shift < 64; shift += 8) {
    std::array<uint32_t, 256> counts{};
    const auto first_byte =
        static_cast<uint8_t>((entries[0].key >> shift) & 0xFFU);
    bool all_same = true;
    for (const PackedEntry& e : entries) {
      const auto b = static_cast<uint8_t>((e.key >> shift) & 0xFFU);
      ++counts[b];
      if (b != first_byte) {
        all_same = false;
      }
    }
    if (all_same) {
      continue;
    }
    uint32_t offset = 0;
    std::array<uint32_t, 256> pos{};
    for (size_t b = 0; b < 256; ++b) {
      pos[b] = offset;
      offset += counts[b];
    }
    for (const PackedEntry& e : entries) {
      const auto b = static_cast<uint8_t>((e.key >> shift) & 0xFFU);
      scratch[pos[b]++] = e;
    }
    entries.swap(scratch);
  }

  const size_t keep_n =
      options_.limit.has_value() ? std::min(n, *options_.limit) : n;
  order_out->resize(keep_n);
  for (size_t i = 0; i < keep_n; ++i) {
    (*order_out)[i] = entries[i].idx;
  }
  return true;
}

void ExternalSorter::BuildSortedOrder(const std::vector<Row>& rows,
                                      std::vector<uint32_t>* order_out) const {
  const size_t n = rows.size();
  const size_t keep_n =
      options_.limit.has_value() ? std::min(n, *options_.limit) : n;
  if (n == 0 || keep_n == 0) {
    order_out->clear();
    return;
  }
  if (options_.keys.empty()) {
    order_out->resize(keep_n);
    for (size_t i = 0; i < keep_n; ++i) {
      (*order_out)[i] = static_cast<uint32_t>(i);
    }
    return;
  }
  if (TrySortRowsPackedTwoKey(rows, order_out)) {
    return;
  }

  // Sort a compact 16-byte (key_preview, row_idx, null_rank) index vector so
  // multi-column Row payloads are never swapped or moved during sorting.
  struct SortIndexEntry {
    uint64_t key_preview;
    uint32_t row_idx;
    uint8_t null_rank;  // 0 = NULLS FIRST, 1 = non-NULL, 2 = NULLS LAST
  };
  std::vector<SortIndexEntry> entries(n);

  const slot_t col0 = options_.keys[0].column_index;
  const bool asc0 = key_orders_[0].Ascending();
  const bool nf0 = key_orders_[0].NullsFirst();
  const bool ignore_coll0 = options_.keys[0].ignore_collation_tags;
  const bool fold_ci0 = options_.keys[0].fold_ci_values;
  const Collation key_coll0 = key_orders_[0].KeyCollation();
  const uint8_t null_rank_val = nf0 ? 0 : 2;

  enum class PreviewKind : uint8_t {
    kNone,
    kSignedInt,
    kUnsignedInt,
    kDate,
    kDouble,
    kVarCharBinary,
    kVarCharCi,
    kVarCharFolded,
  };
  PreviewKind kind = PreviewKind::kNone;
  bool use_preview = true;

  for (size_t i = 0; i < n; ++i) {
    const Row& row = rows[i];
    if (col0 >= row.Count() || row[col0].IsNull()) {
      entries[i] = SortIndexEntry{
          .key_preview = 0,
          .row_idx = static_cast<uint32_t>(i),
          .null_rank = null_rank_val,
      };
      continue;
    }
    uint64_t preview = 0;
    if (use_preview) {
      const Value& v = row[col0];
      PreviewKind row_kind = PreviewKind::kNone;
      switch (v.type) {
        case ValueType::kInt64:
          row_kind = v.IsUnsigned() ? PreviewKind::kUnsignedInt
                                    : PreviewKind::kSignedInt;
          break;
        case ValueType::kDate:
          row_kind = PreviewKind::kDate;
          break;
        case ValueType::kDouble:
          row_kind = PreviewKind::kDouble;
          break;
        case ValueType::kVarChar: {
          if (v.IsInterval()) {
            use_preview = false;
            break;
          }
          const std::string_view sv = v.value.varchar_value;
          if (!ignore_coll0 && !fold_ci0 && EnumRank(sv) >= 0) {
            use_preview = false;
            break;
          }
          if (fold_ci0) {
            row_kind = PreviewKind::kVarCharFolded;
          } else {
            const bool ci =
                !ignore_coll0 && ResolveCollation(key_coll0, CollationOf(v)) ==
                                     Collation::kCaseInsensitive;
            row_kind =
                ci ? PreviewKind::kVarCharCi : PreviewKind::kVarCharBinary;
          }
          break;
        }
        default:
          use_preview = false;
          break;
      }
      if (use_preview) {
        if (kind == PreviewKind::kNone) {
          kind = row_kind;
        } else if (kind != row_kind) {
          use_preview = false;
        }
      }
      if (use_preview) {
        switch (kind) {
          case PreviewKind::kSignedInt:
          case PreviewKind::kDate: {
            const uint64_t u =
                static_cast<uint64_t>(v.value.int_value) ^ (uint64_t{1} << 63);
            preview = asc0 ? u : ~u;
            break;
          }
          case PreviewKind::kUnsignedInt: {
            const auto u = static_cast<uint64_t>(v.value.int_value);
            preview = asc0 ? u : ~u;
            break;
          }
          case PreviewKind::kDouble:
            preview = EncodeDoublePreview(v.value.double_value, asc0);
            break;
          case PreviewKind::kVarCharBinary:
            preview = EncodeVarCharPreview(v.value.varchar_value, false, asc0);
            break;
          case PreviewKind::kVarCharCi:
            preview = EncodeVarCharPreview(v.value.varchar_value, true, asc0);
            break;
          case PreviewKind::kVarCharFolded:
            preview = EncodeVarCharPreview(
                v.value.varchar_value,
                CollationOf(v) == Collation::kCaseInsensitive, asc0);
            break;
          case PreviewKind::kNone:
            break;
        }
      }
    }
    entries[i] = SortIndexEntry{
        .key_preview = preview,
        .row_idx = static_cast<uint32_t>(i),
        .null_rank = 1,
    };
  }

  const bool exact_single_key =
      use_preview && options_.keys.size() == 1 &&
      (kind == PreviewKind::kSignedInt || kind == PreviewKind::kUnsignedInt ||
       kind == PreviewKind::kDate || kind == PreviewKind::kDouble ||
       kind == PreviewKind::kNone);

  if (exact_single_key) {
    std::sort(entries.begin(), entries.end(),
              [](const SortIndexEntry& a, const SortIndexEntry& b) noexcept {
                if (a.null_rank != b.null_rank) {
                  return a.null_rank < b.null_rank;
                }
                if (a.key_preview != b.key_preview) {
                  return a.key_preview < b.key_preview;
                }
                return a.row_idx < b.row_idx;
              });
  } else if (use_preview) {
    std::sort(entries.begin(), entries.end(),
              [this, &rows](const SortIndexEntry& a,
                            const SortIndexEntry& b) noexcept {
                if (a.null_rank != b.null_rank) {
                  return a.null_rank < b.null_rank;
                }
                if (a.null_rank == 1 && a.key_preview != b.key_preview) {
                  return a.key_preview < b.key_preview;
                }
                const int cmp = CompareRows(rows[a.row_idx], rows[b.row_idx]);
                if (cmp != 0) {
                  return cmp < 0;
                }
                return a.row_idx < b.row_idx;
              });
  } else {
    std::sort(entries.begin(), entries.end(),
              [this, &rows](const SortIndexEntry& a,
                            const SortIndexEntry& b) noexcept {
                const int cmp = CompareRows(rows[a.row_idx], rows[b.row_idx]);
                if (cmp != 0) {
                  return cmp < 0;
                }
                return a.row_idx < b.row_idx;
              });
  }

  order_out->resize(keep_n);
  for (size_t i = 0; i < keep_n; ++i) {
    (*order_out)[i] = entries[i].row_idx;
  }
}

// P34/61 + OOC-06: fast normalized 8-byte key-0 preview followed by full
// cached key-cell comparison (identical semantics to CompareRows).
int ExternalSorter::CompareKeyCells(const MergeStream& lhs,
                                    const MergeStream& rhs) const noexcept {
  size_t start_key = 0;
  if (!key_orders_.empty()) {
    if (lhs.key0_null_rank != rhs.key0_null_rank) {
      return lhs.key0_null_rank < rhs.key0_null_rank ? -1 : 1;
    }
    if (lhs.key0_null_rank != 1) {
      // Both rows are NULL (or absent) on key 0.
      start_key = 1;
    } else if (lhs.key0_kind != 0 && lhs.key0_kind == rhs.key0_kind) {
      if (lhs.key0_preview != rhs.key0_preview) {
        return lhs.key0_preview < rhs.key0_preview ? -1 : 1;
      }
      if (PreviewKindIsExactScalar(
              static_cast<KeyPreviewKind>(lhs.key0_kind))) {
        // Exact bijective 64-bit order (INT64/UINT64/DATE/DOUBLE): equal
        // preview guarantees equal key 0.
        start_key = 1;
      }
    }
  }
  for (size_t i = start_key; i < key_orders_.size(); ++i) {
    const bool lhs_ok = lhs.key_present[i] != 0;
    const bool rhs_ok = rhs.key_present[i] != 0;
    const bool lhs_null = !lhs_ok || lhs.key_cells[i].IsNull();
    const bool rhs_null = !rhs_ok || rhs.key_cells[i].IsNull();
    if (lhs_null || rhs_null) {
      if (lhs_null == rhs_null) {
        continue;
      }
      // Mirror CompareRows and ShouldSkipTopKChunkRow: a missing cache cell is
      // the NULL peer of a present one and follows NULLS FIRST/LAST placement.
      const bool nulls_first = key_orders_[i].NullsFirst();
      return nulls_first ? (lhs_null ? -1 : 1) : (lhs_null ? 1 : -1);
    }
    int cmp = 0;
    if ((options_.keys[i].ignore_collation_tags ||
         options_.keys[i].fold_ci_values) &&
        lhs.key_cells[i].type == ValueType::kVarChar &&
        rhs.key_cells[i].type == ValueType::kVarChar &&
        !lhs.key_cells[i].IsInterval() && !rhs.key_cells[i].IsInterval()) {
      const bool fold = options_.keys[i].fold_ci_values;
      const int raw = CompareFoldedVarChar(
          lhs.key_cells[i].value.varchar_value,
          fold && CollationOf(lhs.key_cells[i]) == Collation::kCaseInsensitive,
          rhs.key_cells[i].value.varchar_value,
          fold && CollationOf(rhs.key_cells[i]) == Collation::kCaseInsensitive);
      cmp = key_orders_[i].Ascending() ? raw : -raw;
    } else {
      cmp = key_orders_[i].Compare(lhs.key_cells[i], rhs.key_cells[i]);
    }
    if (cmp != 0) {
      return cmp;
    }
  }
  return 0;
}

// P34/61: snapshot the stream's current row key columns into owned Values.
// resize/assign and the deep Value copy can allocate, so translate allocation
// failure into a Status instead of terminating inside this noexcept helper.
Status ExternalSorter::RefreshStreamKey(MergeStream* stream) noexcept {
  return RunAllocSafe(
      [&]() -> Status {
        const size_t nk = key_orders_.size();
        // Populate persistent scratch buffers and swap only on success: the
        // loser tree compares stream->key_cells directly, so a partially
        // written cache would corrupt ordering for every later comparison,
        // while swapping avoids two fresh std::vector heap allocations per
        // merged row.
        key_refresh_cells_.resize(nk);
        key_refresh_present_.assign(nk, 0);
        uint64_t next_preview = 0;
        uint8_t next_null_rank = 1;
        uint8_t next_kind = 0;
        if (!stream->eof && stream->has_row) {
          const Row& row = stream->current_row;
          for (size_t i = 0; i < nk; ++i) {
            const size_t col_idx = options_.keys[i].column_index;
            if (col_idx < row.Count()) {
              key_refresh_present_[i] = 1;
              key_refresh_cells_[i] = row[col_idx];
            } else {
              key_refresh_cells_[i] = Value{};
            }
          }
          if (nk > 0) {
            if (key_refresh_present_[0] == 0 ||
                key_refresh_cells_[0].IsNull()) {
              next_null_rank = key_orders_[0].NullsFirst() ? 0 : 2;
              next_kind = 0;
              next_preview = 0;
            } else {
              next_null_rank = 1;
              next_kind = static_cast<uint8_t>(EncodeKeyPreview(
                  key_refresh_cells_[0], key_orders_[0].Ascending(),
                  options_.keys[0].ignore_collation_tags,
                  options_.keys[0].fold_ci_values,
                  key_orders_[0].KeyCollation(), &next_preview));
            }
          }
        } else {
          for (size_t i = 0; i < nk; ++i) {
            key_refresh_cells_[i] = Value{};
          }
        }
        stream->key_cells.swap(key_refresh_cells_);
        stream->key_present.swap(key_refresh_present_);
        stream->key0_preview = next_preview;
        stream->key0_null_rank = next_null_rank;
        stream->key0_kind = next_kind;
        return Status::kSuccess;
      },
      "ExternalSorter key refresh out of memory",
      StatusCode::kMemoryLimitExceeded, "ExternalSorter key refresh too large");
}

// Fast pre-check for the TopK heap. This duplicates SortKeyOrder::Compare
// (collation resolution, NaN/-0 canonicalisation, NULL placement) on purpose;
// any change to the canonical comparator must be mirrored here or rows may
// be wrongly skipped before reaching the heap.
bool ExternalSorter::ShouldSkipTopKChunkRow(
    const DataChunk& chunk, size_t row_idx,
    size_t sql_key_count) const noexcept {
  if (!in_limit_heap_ || spilled_ || run_rows_.empty() ||
      options_.force_spill ||
      ProcessMemoryBudget::Global().AlwaysSpillEnabled() ||
      sql_key_count == 0 || sql_key_count >= key_orders_.size() ||
      sql_key_count >= options_.keys.size() || row_idx >= chunk.Size()) {
    return false;
  }
  if (!key_orders_[sql_key_count].Ascending()) {
    return false;
  }
  // Every text key must reach AddRow, including later sort terms on rows
  // discarded by the first term.
  for (size_t i = 0; i < sql_key_count; ++i) {
    const size_t col = options_.keys[i].column_index;
    if (col < chunk.ColumnCount() &&
        (chunk.ColumnAt(col).Type() == ValueType::kVarChar ||
         chunk.ColumnAt(col).IsHeterogeneous())) {
      return false;
    }
  }
  const Row& heap_root = run_rows_.front();
  for (size_t i = 0; i < sql_key_count; ++i) {
    const size_t col_idx = options_.keys[i].column_index;
    const bool lhs_ok = col_idx < chunk.ColumnCount();
    const bool rhs_ok = col_idx < heap_root.Count();
    if (!lhs_ok || !rhs_ok) {
      if (lhs_ok != rhs_ok) {
        // Mirror CompareRows/CompareKeyCells: a missing column is the NULL
        // peer of a present one and follows the key's NULLS FIRST/LAST
        // placement; a present-but-NULL value makes both sides NULL peers
        // -> tie. Unconditionally treating "has column" as sorting after
        // "missing column" can skip a row the real comparator would keep
        // under NULLS FIRST.
        const bool lhs_null =
            !lhs_ok || chunk.ColumnAt(col_idx).IsNull(row_idx);
        const bool rhs_null = !rhs_ok || heap_root[col_idx].IsNull();
        if (lhs_null == rhs_null) {
          continue;
        }
        const int cmp = key_orders_[i].NullsFirst() ? (lhs_null ? -1 : 1)
                                                    : (lhs_null ? 1 : -1);
        return cmp > 0;
      }
      continue;
    }
    const ColumnVector& col = chunk.ColumnAt(col_idx);
    const Value& rhs = heap_root[col_idx];
    const SortKeyOrder& order = key_orders_[i];
    const bool lhs_null = col.IsNull(row_idx);
    const bool rhs_null = rhs.IsNull();
    if (lhs_null || rhs_null) {
      if (lhs_null && rhs_null) {
        continue;
      }
      const int null_side = lhs_null ? -1 : 1;
      const int cmp = order.NullsFirst() ? null_side : -null_side;
      return cmp > 0;
    }
    int cmp = 0;
    if (col.IsHeterogeneous() || col.Type() != rhs.type) {
      return false;
    }
    switch (col.Type()) {
      case ValueType::kInt64: {
        if (col.IsUnsigned() || rhs.IsUnsigned()) {
          const bool mixed = col.IsUnsigned() != rhs.IsUnsigned();
          const int64_t lv = col.IntegerData()[row_idx];
          const int64_t rv = rhs.value.int_value;
          const auto ulv = static_cast<uint64_t>(lv);
          const auto urv = static_cast<uint64_t>(rv);
          int c = 0;
          if (mixed && !col.IsUnsigned() && lv < 0) {
            c = -1;
          } else if (mixed && !rhs.IsUnsigned() && rv < 0) {
            c = 1;
          } else {
            c = ulv < urv ? -1 : (urv < ulv ? 1 : 0);
          }
          cmp = order.Ascending() ? c : -c;
        } else {
          const int64_t lv = col.IntegerData()[row_idx];
          const int64_t rv = rhs.value.int_value;
          const int c = lv < rv ? -1 : (rv < lv ? 1 : 0);
          cmp = order.Ascending() ? c : -c;
        }
        break;
      }
      case ValueType::kDate: {
        const int64_t lv = col.IntegerData()[row_idx];
        const int64_t rv = rhs.value.int_value;
        const int c = lv < rv ? -1 : (rv < lv ? 1 : 0);
        cmp = order.Ascending() ? c : -c;
        break;
      }
      case ValueType::kDouble: {
        const double lv = col.DoubleData()[row_idx];
        const double rv = rhs.value.double_value;
        const bool nl = std::isnan(lv);
        const bool nr = std::isnan(rv);
        int c = 0;
        if (nl || nr) {
          c = (nl && nr) ? 0 : (nl ? -1 : 1);
        } else {
          c = lv < rv ? -1 : (rv < lv ? 1 : 0);
        }
        cmp = order.Ascending() ? c : -c;
        break;
      }
      default:
        return false;
    }

    if (cmp != 0) {
      return cmp > 0;
    }
  }
  return true;
}

void ExternalSorter::ObservePeakMemory(size_t bytes) noexcept {
  if (bytes > peak_mem_bytes_) {
    peak_mem_bytes_ = bytes;
    if (peak_mem_bytes_ >= last_reported_peak_bytes_ + kPeakReportStepBytes) {
      last_reported_peak_bytes_ = peak_mem_bytes_;
      ProcessMemoryBudget::Global().RecordOperatorPeakBytes(peak_mem_bytes_);
    }
  }
}

void ExternalSorter::FlushPeakMemoryMetric() noexcept {
  if (peak_mem_bytes_ > last_reported_peak_bytes_) {
    last_reported_peak_bytes_ = peak_mem_bytes_;
    ProcessMemoryBudget::Global().RecordOperatorPeakBytes(peak_mem_bytes_);
  }
}

void ExternalSorter::DropRunSegments() noexcept {
  for (const SpillSegmentId id : run_segments_) {
    SpillStore::DropSegmentIfAlive(options_.spill_store, spill_store_alive_,
                                   id);
  }
  run_segments_.clear();
}

void ExternalSorter::Reset() noexcept {
  FlushPeakMemoryMetric();
  for (size_t i = 0; i < key_orders_.size(); ++i) {
    key_orders_[i] = MakeSortKeyOrder(options_.keys[i]);
  }
  final_merge_.reset();
  final_streams_.clear();
  key_refresh_cells_.clear();
  std::vector<Value>().swap(key_refresh_cells_);
  key_refresh_present_.clear();
  std::vector<uint8_t>().swap(key_refresh_present_);
  next_chunk_pushback_.clear();
  std::vector<Row>().swap(next_chunk_pushback_);
  next_chunk_pushback_idx_ = 0;
  DropRunSegments();
  run_rows_.clear();
  // T3462: Reset is noexcept; shrink_to_fit's realloc could throw (and
  // terminate).  Swap with an empty vector instead.
  std::vector<Row>().swap(run_rows_);
  in_mem_order_.clear();
  std::vector<uint32_t>().swap(in_mem_order_);
  run_bytes_ = 0;
  last_reported_peak_bytes_ = 0;
  in_limit_heap_ = false;
  in_mem_cursor_ = 0;
  total_rows_ = 0;
  emitted_rows_ = 0;
  spilled_bytes_ = 0;
  run_count_ = 0;
  merge_passes_ = 0;
  spilled_ = false;
  finished_ = false;
  if (grant_cache_.has_value()) {
    // Safe inside noexcept: ReleaseAll only calls the noexcept
    // QueryMemoryGrant::ReleaseConsumed (plus weak_ptr::lock) and does no
    // logging/allocating, so it cannot throw out of this teardown path.
    grant_cache_->ReleaseAll();
  }
}

Status ExternalSorter::WriteSortedRun(std::vector<Row>* rows,
                                      SpillSegmentId* seg_out) {
  if (options_.spill_store != nullptr && spill_store_alive_.expired()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "spill store is no longer alive");
  }
  if (options_.spill_store == nullptr) {
    return StatusError(
        StatusCode::kMemoryLimitExceeded,
        "ExternalSorter exceeded memory budget with no SpillStore");
  }
  RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
  std::vector<uint32_t> order;
  const bool use_indexed = rows->size() <= std::numeric_limits<uint32_t>::max();
  RETURN_IF_FAIL(RunAllocSafe(
      [&]() -> Status {
        if (use_indexed) {
          BuildSortedOrder(*rows, &order);
        } else {
          std::stable_sort(
              rows->begin(), rows->end(),
              [this](const Row& a, const Row& b) { return RowPrecedes(a, b); });
          if (options_.limit.has_value() && rows->size() > *options_.limit) {
            rows->resize(*options_.limit);
          }
        }
        return Status::kSuccess;
      },
      "ExternalSorter run sort out of memory", StatusCode::kMemoryLimitExceeded,
      "ExternalSorter run resize too large"));

  const size_t budget = EffectiveBudgetBytes();
  const size_t writer_buf = ComputeInitialWriterBufBytes(budget);
  const size_t write_batch_max_bytes =
      ComputeWriteBatchMaxBytes(writer_buf, budget);
  SpillSegmentWriter writer(options_.spill_store, writer_buf);
  RETURN_IF_FAIL(writer.EnsureOpen());

  DataChunk chunk_scratch;
  std::string scratch;
  if (use_indexed) {
    size_t idx = 0;
    while (idx < order.size()) {
      size_t batch_end = idx;
      size_t batch_bytes = 0;
      while (batch_end < order.size() && (batch_end - idx) < kWriteBatchRows) {
        const size_t row_bytes =
            EstimateRowMemoryBytes((*rows)[order[batch_end]]);
        // A wide row must still form its own batch so the merge can progress.
        if (batch_end != idx &&
            row_bytes > write_batch_max_bytes -
                            std::min(batch_bytes, write_batch_max_bytes)) {
          break;
        }
        batch_bytes += row_bytes;
        ++batch_end;
      }
      RETURN_IF_FAIL(WriteTaggedIndexedBatch(
          &writer, *rows,
          std::span<const uint32_t>(order.data() + idx, batch_end - idx),
          &chunk_scratch, &scratch));
      if (scratch.capacity() > kMaxRetainedScratchBytes) {
        std::string().swap(scratch);
        chunk_scratch.Reset();
      }
      idx = batch_end;
      if ((idx & 4095U) < kWriteBatchRows) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
    }
  } else {
    size_t idx = 0;
    while (idx < rows->size()) {
      size_t batch_end = idx;
      // Reset per batch: leaving this outside the loop makes every row after
      // the first batch flush individually once the threshold is reached,
      // exhausting the temporary-space budget.
      size_t batch_bytes = 0;
      while (batch_end < rows->size() && (batch_end - idx) < kWriteBatchRows) {
        const size_t row_bytes = EstimateRowMemoryBytes((*rows)[batch_end]);
        // A wide row must still form its own batch so the merge can progress.
        if (batch_end != idx &&
            row_bytes > write_batch_max_bytes -
                            std::min(batch_bytes, write_batch_max_bytes)) {
          break;
        }
        batch_bytes += row_bytes;
        ++batch_end;
      }
      RETURN_IF_FAIL(WriteTaggedRowSlice(
          &writer, std::span<const Row>(rows->data() + idx, batch_end - idx),
          &chunk_scratch, &scratch));
      if (scratch.capacity() > kMaxRetainedScratchBytes) {
        std::string().swap(scratch);
        chunk_scratch.Reset();
      }
      idx = batch_end;
      if ((idx & 4095U) < kWriteBatchRows) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
    }
  }
  ASSIGN_OR_RETURN(SpillSegmentId, id, writer.Finish(true));
  spilled_bytes_ += writer.BytesWritten();
  *seg_out = id;
  return Status::kSuccess;
}

Status ExternalSorter::FlushCurrentRun() {
  if (run_rows_.empty()) {
    return Status::kSuccess;
  }
  FlushPeakMemoryMetric();
  if (in_limit_heap_) {
    in_limit_heap_ = false;
  }
  RETURN_IF_FAIL(RunAllocSafe(
      [&]() -> Status {
        ReserveGeometric(run_segments_, 1);
        return Status::kSuccess;
      },
      "ExternalSorter run directory out of memory"));
  SpillSegmentId seg = kInvalidSpillSegmentId;
  RETURN_IF_FAIL(WriteSortedRun(&run_rows_, &seg));
  run_segments_.push_back(seg);
  ++run_count_;
  std::vector<Row>().swap(run_rows_);
  run_bytes_ = 0;
  if (grant_cache_.has_value()) {
    grant_cache_->ReleaseAll();
  }
  spilled_ = true;
  return Status::kSuccess;
}

Status ExternalSorter::ForceSpillCurrentRun() {
  if (finished_ || options_.spill_store == nullptr) {
    if (grant_cache_.has_value()) {
      grant_cache_->FlushUnusedCache();
    }
    return Status::kSuccess;
  }
  if (!run_rows_.empty()) {
    RETURN_IF_FAIL(FlushCurrentRun());
  }
  if (grant_cache_.has_value()) {
    grant_cache_->FlushUnusedCache();
  }
  return Status::kSuccess;
}

Status ExternalSorter::AddRow(const Row& row) {
  return RunAllocSafe(
      [&]() -> Status {
        Row copy = row;
        return AddRow(std::move(copy));
      },
      "ExternalSorter row copy out of memory", StatusCode::kMemoryLimitExceeded,
      "ExternalSorter row copy too large");
}

Status ExternalSorter::AddRow(Row&& row) {
  if (finished_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "cannot AddRow to finished ExternalSorter");
  }
  if (options_.spill_store != nullptr && spill_store_alive_.expired()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "spill store is no longer alive");
  }
  if ((total_rows_ & 4095U) == 0) {
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
  }
  if (options_.limit.has_value() && *options_.limit == 0) {
    // Every submitted row is dropped, but still contributes to TotalRows().
    ++total_rows_;
    return Status::kSuccess;
  }
  for (size_t i = 0; i < key_orders_.size(); ++i) {
    if (options_.keys[i].ignore_collation_tags ||
        options_.keys[i].fold_ci_values) {
      continue;
    }
    const size_t col = options_.keys[i].column_index;
    if (col < row.Count()) {
      RETURN_IF_FAIL(key_orders_[i].Observe(row[col]));
    }
  }
  ++total_rows_;

  const size_t row_bytes = EstimateRowMemoryBytes(row);
  const size_t budget = EffectiveBudgetBytes();
  const bool always_spill = options_.force_spill ||
                            ProcessMemoryBudget::Global().AlwaysSpillEnabled();

  auto less_fn = [this](const Row& a, const Row& b) {
    return RowPrecedes(a, b);
  };

  // Bounded Top-N fast path: keep at most `*limit` rows in a max-heap when they
  // fit in budget and forced-spill is disabled.
  if (!spilled_ && !always_spill && options_.limit.has_value() &&
      *options_.limit > 0) {
    const size_t k = *options_.limit;
    if (!in_limit_heap_ && run_rows_.size() == k &&
        (budget == 0 || run_bytes_ <= budget)) {
      std::make_heap(run_rows_.begin(), run_rows_.end(), less_fn);
      in_limit_heap_ = true;
    }
    if (in_limit_heap_) {
      if (!RowPrecedes(row, run_rows_.front())) {
        return Status::kSuccess;  // Larger than current K-th smallest.
      }
      const size_t evicted_bytes = EstimateRowMemoryBytes(run_rows_.front());
      const size_t next_bytes = run_bytes_ > evicted_bytes
                                    ? run_bytes_ - evicted_bytes + row_bytes
                                    : row_bytes;
      bool can_replace_in_heap = (budget == 0 || next_bytes <= budget);
      if (can_replace_in_heap && grant_cache_.has_value() &&
          row_bytes > evicted_bytes) {
        if (!grant_cache_->Reserve(row_bytes - evicted_bytes)) {
          can_replace_in_heap = false;
        }
      } else if (can_replace_in_heap && grant_cache_.has_value() &&
                 evicted_bytes > row_bytes) {
        grant_cache_->Release(evicted_bytes - row_bytes);
      }
      if (can_replace_in_heap) {
        std::pop_heap(run_rows_.begin(), run_rows_.end(), less_fn);
        run_rows_.back() = std::move(row);
        std::push_heap(run_rows_.begin(), run_rows_.end(), less_fn);
        run_bytes_ = next_bytes;
        ObservePeakMemory(run_bytes_);
        return Status::kSuccess;
      }
      // Top-N payload outgrew memory budget; spill heap as run and fall
      // through.
      RETURN_IF_FAIL(FlushCurrentRun());
    }
  }

  bool row_grant_reserved = false;
  const bool need_flush =
      (always_spill && !run_rows_.empty() && run_bytes_ >= 16384) ||
      (budget > 0 && run_bytes_ + row_bytes > budget) ||
      (grant_cache_.has_value() &&
       !(row_grant_reserved = grant_cache_->Reserve(row_bytes)));

  if (need_flush) {
    RETURN_IF_FAIL(FlushCurrentRun());
    const bool row_exceeds_budget = budget > 0 && row_bytes > budget;
    if (!row_exceeds_budget && grant_cache_.has_value()) {
      row_grant_reserved = grant_cache_->Reserve(row_bytes);
    }
    if (row_exceeds_budget ||
        (grant_cache_.has_value() && !row_grant_reserved)) {
      if (options_.spill_store == nullptr) {
        return StatusError(
            StatusCode::kMemoryLimitExceeded,
            "ExternalSorter exceeded grant budget with no SpillStore "
            "configured");
      }
      ObservePeakMemory(row_bytes);
      std::vector<Row> single;
      RETURN_IF_FAIL(RunAllocSafe(
          [&]() -> Status {
            single.push_back(std::move(row));
            return Status::kSuccess;
          },
          "ExternalSorter single-row buffer out of memory",
          StatusCode::kMemoryLimitExceeded,
          "ExternalSorter single-row buffer too large"));
      SpillSegmentId seg = kInvalidSpillSegmentId;
      RETURN_IF_FAIL(WriteSortedRun(&single, &seg));
      RETURN_IF_FAIL(RunAllocSafeWithRollback(
          [&]() -> Status {
            run_segments_.push_back(seg);
            return Status::kSuccess;
          },
          [&]() noexcept { options_.spill_store->DropSegment(seg); },
          "ExternalSorter run list out of memory",
          StatusCode::kMemoryLimitExceeded,
          "ExternalSorter run list too large"));
      ++run_count_;
      spilled_ = true;
      return Status::kSuccess;
    }
  }

  RETURN_IF_FAIL(RunAllocSafeWithRollback(
      [&]() -> Status {
        run_rows_.push_back(std::move(row));
        return Status::kSuccess;
      },
      [&]() noexcept {
        if (row_grant_reserved) {
          grant_cache_->Release(row_bytes);
        }
      },
      "ExternalSorter row buffer out of memory",
      StatusCode::kMemoryLimitExceeded, "ExternalSorter row buffer too large"));
  run_bytes_ += row_bytes;
  ObservePeakMemory(run_bytes_);

  if (always_spill && run_bytes_ >= 16384) {
    RETURN_IF_FAIL(FlushCurrentRun());
  }
  return Status::kSuccess;
}

Status ExternalSorter::AddChunk(const DataChunk& chunk) {
  return RunAllocSafe(
      [&]() -> Status {
        for (size_t r = 0; r < chunk.Size(); ++r) {
          RETURN_IF_FAIL(AddRow(chunk.RowAt(r)));
        }
        return Status::kSuccess;
      },
      "ExternalSorter AddChunk out of memory", StatusCode::kTooBigData);
}

Status ExternalSorter::AdvanceMergeStream(MergeStream* stream) {
  return RunAllocSafe(
      [&]() -> Status {
        if (stream->eof || stream->has_row) {
          return Status::kSuccess;
        }
        if (stream->pushback_row.has_value()) {
          stream->current_row = std::move(*stream->pushback_row);
          stream->pushback_row.reset();
          stream->has_row = true;
          return Status::kSuccess;
        }
        while (true) {
          if (stream->chunk_row_idx < stream->chunk_buf.Size()) {
            stream->current_row =
                stream->chunk_buf.RowAt(stream->chunk_row_idx++);
            stream->has_row = true;
            return Status::kSuccess;
          }
          if (stream->row_buf_idx < stream->row_buf.size()) {
            stream->current_row =
                std::move(stream->row_buf[stream->row_buf_idx++]);
            stream->has_row = true;
            return Status::kSuccess;
          }
          RETURN_IF_FAIL(stream->reader->Open());
          if (stream->reader->Eof()) {
            stream->chunk_buf.Reset();
            stream->chunk_row_idx = 0;
            std::vector<Row>().swap(stream->row_buf);
            stream->row_buf_idx = 0;
            std::string().swap(stream->decode_scratch);
            stream->current_row = Row();
            stream->has_row = false;
            stream->eof = true;
            return Status::kSuccess;
          }
          const uint64_t saved_offset = stream->reader->Offset();
          bool committed = false;
          const ScopeExit rollback([&] {
            if (!committed) {
              stream->chunk_buf.Reset();
              stream->chunk_row_idx = 0;
              stream->row_buf.clear();
              stream->row_buf_idx = 0;
              if (const Status status = stream->reader->Seek(saved_offset);
                  !status.ok()) {
                LOG(WARN) << "Could not restore sort merge cursor: " << status;
              }
            }
          });
          uint8_t tag = 0;
          RETURN_IF_FAIL(stream->reader->ReadExact(&tag, sizeof(tag)));
          if (tag == kRunFormatDataChunk) {
            stream->chunk_buf.Reset();
            stream->chunk_row_idx = 0;
            ASSIGN_OR_RETURN(
                bool, got,
                ReadDataChunk(stream->reader.get(), &stream->chunk_buf,
                              &stream->decode_scratch));
            if (!got) {
              return StatusError(StatusCode::kCorrupt,
                                 "truncated DataChunk sort run frame");
            }
            if (stream->decode_scratch.capacity() > kMaxRetainedScratchBytes) {
              std::string().swap(stream->decode_scratch);
            }
            committed = true;
          } else if (tag == kRunFormatRowBlock) {
            stream->row_buf.clear();
            stream->row_buf_idx = 0;
            ASSIGN_OR_RETURN(
                bool, got,
                ReadRowBlock(stream->reader.get(), &stream->row_buf,
                             &stream->decode_scratch));
            if (!got) {
              return StatusError(StatusCode::kCorrupt,
                                 "truncated RowBlock sort run frame");
            }
            if (stream->decode_scratch.capacity() > kMaxRetainedScratchBytes) {
              std::string().swap(stream->decode_scratch);
            }
            committed = true;
          } else {
            return StatusError(StatusCode::kCorrupt,
                               "unknown ExternalSorter run frame tag");
          }
        }
      },
      "ExternalSorter merge stream read out of memory",
      StatusCode::kMemoryLimitExceeded,
      "ExternalSorter merge stream read too large");
}

void ExternalSorter::ComputeMergeGeometry(
    size_t* merge_fan_in_out, size_t* reader_buf_out,
    size_t* writer_buf_out) const noexcept {
  const size_t budget = EffectiveBudgetBytes();
  if (budget == 0) {
    *reader_buf_out = size_t{256} << 10;
    *writer_buf_out = size_t{256} << 10;
    *merge_fan_in_out = 64;
    return;
  }
  // Scale I/O buffers up to 256 KiB and fan-in up to 128 on large budgets
  // (`OOC-06`), while accounting for both writer staging and each stream's
  // reader buffer + encoded/decoded batch pair (`2 * batch_max`).
  const size_t rbuf = std::clamp<size_t>(budget / 32, 4096, size_t{256} << 10);
  const size_t wbuf = std::clamp<size_t>(budget / 16, 4096, size_t{256} << 10);
  const size_t initial_wbuf = ComputeInitialWriterBufBytes(budget);
  const size_t stream_batch = ComputeWriteBatchMaxBytes(initial_wbuf, budget);
  const size_t merge_batch = ComputeWriteBatchMaxBytes(wbuf, budget);
  const size_t writer_footprint = wbuf + (2 * merge_batch);
  const size_t usable_for_readers =
      budget > writer_footprint ? (budget - writer_footprint) : (budget / 2);
  const size_t per_stream = rbuf + (2 * stream_batch);
  const size_t fan_in = std::clamp<size_t>(
      usable_for_readers / std::max<size_t>(per_stream, 8192), 2, 128);
  *reader_buf_out = rbuf;
  *writer_buf_out = wbuf;
  *merge_fan_in_out = fan_in;
}

Status ExternalSorter::MergeRunGroup(std::span<const SpillSegmentId> inputs,
                                     size_t reader_buf_bytes,
                                     size_t writer_buf_bytes,
                                     SpillSegmentId* merged_out) {
  if (options_.spill_store != nullptr && spill_store_alive_.expired()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "spill store is no longer alive");
  }
  return RunAllocSafe(
      [&]() -> Status {
        std::vector<MergeStream> streams(inputs.size());

        for (size_t i = 0; i < inputs.size(); ++i) {
          streams[i].reader = std::make_unique<SpillSegmentReader>(
              options_.spill_store, inputs[i], reader_buf_bytes);
          RETURN_IF_FAIL(AdvanceMergeStream(&streams[i]));
          RETURN_IF_FAIL(RefreshStreamKey(&streams[i]));
        }
        // P34/61: loser tree on cached key cells; equal keys break by stream
        // index (run order), keeping the merge deterministic.
        const auto key_beats = [this, &streams](int a, int b) {
          const int cmp = CompareKeyCells(streams[a], streams[b]);
          return cmp < 0 || (cmp == 0 && a < b);
        };
        std::vector<uint8_t> initial_active(inputs.size(), 1);
        for (size_t i = 0; i < inputs.size(); ++i) {
          initial_active[i] = streams[i].eof ? 0 : 1;
        }
        LoserMerge tree;
        tree.Build(inputs.size(), initial_active, key_beats);

        SpillSegmentWriter writer(options_.spill_store, writer_buf_bytes);
        RETURN_IF_FAIL(writer.EnsureOpen());

        std::vector<Row> batch;
        batch.reserve(kWriteBatchRows);
        size_t batch_bytes = 0;
        const size_t write_batch_max_bytes =
            ComputeWriteBatchMaxBytes(writer_buf_bytes, EffectiveBudgetBytes());
        DataChunk chunk_scratch;
        std::string write_scratch;
        size_t written = 0;

        while (tree.Top() >= 0) {
          if ((written & 4095U) == 0) {
            RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
          }
          if (options_.limit.has_value() && written >= *options_.limit) {
            // Top-N pruning: only the first `limit` rows of a merge can hold
            // the global top-N, so leaving the rest unread is intentional. The
            // limit is fixed in Options at construction (Reset() cannot clear
            // it), so a limit-less sorter never enters this branch and cannot
            // lose runs.
            break;
          }
          const auto idx = static_cast<size_t>(tree.Top());

          const size_t row_bytes =
              EstimateRowMemoryBytes(streams[idx].current_row);
          if (!batch.empty() &&
              (batch.size() >= kWriteBatchRows ||
               row_bytes > write_batch_max_bytes -
                               std::min(batch_bytes, write_batch_max_bytes))) {
            RETURN_IF_FAIL(WriteTaggedRowSlice(&writer, batch, &chunk_scratch,
                                               &write_scratch));
            batch.clear();
            batch_bytes = 0;
            if (write_scratch.capacity() > kMaxRetainedScratchBytes) {
              std::string().swap(write_scratch);
              chunk_scratch.Reset();
            }
          }

          Row row = std::move(streams[idx].current_row);
          streams[idx].has_row = false;
          batch_bytes += row_bytes;
          batch.push_back(std::move(row));
          ++written;

          if (batch.size() >= kWriteBatchRows ||
              batch_bytes >= write_batch_max_bytes) {
            RETURN_IF_FAIL(WriteTaggedRowSlice(&writer, batch, &chunk_scratch,
                                               &write_scratch));
            batch.clear();
            batch_bytes = 0;
            if (write_scratch.capacity() > kMaxRetainedScratchBytes) {
              std::string().swap(write_scratch);
              chunk_scratch.Reset();
            }
          }

          RETURN_IF_FAIL(AdvanceMergeStream(&streams[idx]));
          RETURN_IF_FAIL(RefreshStreamKey(&streams[idx]));
          tree.SetActive(idx, !streams[idx].eof);
          tree.Replay(static_cast<int>(idx), key_beats);
        }

        if (!batch.empty()) {
          RETURN_IF_FAIL(WriteTaggedRowSlice(&writer, batch, &chunk_scratch,
                                             &write_scratch));
          batch.clear();
        }
        ASSIGN_OR_RETURN(SpillSegmentId, out_id, writer.Finish(true));
        spilled_bytes_ += writer.BytesWritten();
        *merged_out = out_id;
        return Status::kSuccess;
      },
      "ExternalSorter merge allocation out of memory",
      StatusCode::kMemoryLimitExceeded,
      "ExternalSorter merge allocation too large");
}

Status ExternalSorter::OpenFinalMergeStreams(size_t reader_buf_bytes) {
  return RunAllocSafe(
      [&]() -> Status {
        final_streams_.clear();
        final_merge_ = std::make_unique<LoserMerge>();
        final_streams_.resize(run_segments_.size());

        for (size_t i = 0; i < run_segments_.size(); ++i) {
          final_streams_[i].reader = std::make_unique<SpillSegmentReader>(
              options_.spill_store, run_segments_[i], reader_buf_bytes);
          RETURN_IF_FAIL(AdvanceMergeStream(&final_streams_[i]));
          RETURN_IF_FAIL(RefreshStreamKey(&final_streams_[i]));
        }
        const auto key_beats = [this](int a, int b) {
          const int cmp = CompareKeyCells(final_streams_[a], final_streams_[b]);
          return cmp < 0 || (cmp == 0 && a < b);
        };
        std::vector<uint8_t> initial_active(run_segments_.size(), 1);
        for (size_t i = 0; i < run_segments_.size(); ++i) {
          initial_active[i] = final_streams_[i].eof ? 0 : 1;
        }
        final_merge_->Build(run_segments_.size(), initial_active, key_beats);
        return Status::kSuccess;
      },
      "ExternalSorter final merge allocation out of memory",
      StatusCode::kMemoryLimitExceeded,
      "ExternalSorter final merge allocation too large");
}

Status ExternalSorter::Finish() {
  if (finished_) {
    return Status::kSuccess;
  }
  FlushPeakMemoryMetric();
  RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
  if (options_.spill_store != nullptr && spill_store_alive_.expired()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "spill store is no longer alive");
  }

  if (!spilled_) {
    RETURN_IF_FAIL(RunAllocSafe(
        [&]() -> Status {
          in_mem_order_.clear();
          if (in_limit_heap_) {
            auto less_fn = [this](const Row& a, const Row& b) {
              return RowPrecedes(a, b);
            };
            std::sort_heap(run_rows_.begin(), run_rows_.end(), less_fn);
            in_limit_heap_ = false;
            if (options_.limit.has_value() &&
                run_rows_.size() > *options_.limit) {
              run_rows_.resize(*options_.limit);
            }
          } else if (run_rows_.size() <= std::numeric_limits<uint32_t>::max()) {
            BuildSortedOrder(run_rows_, &in_mem_order_);
          } else {
            std::stable_sort(run_rows_.begin(), run_rows_.end(),
                             [this](const Row& a, const Row& b) {
                               return RowPrecedes(a, b);
                             });
            if (options_.limit.has_value() &&
                run_rows_.size() > *options_.limit) {
              run_rows_.resize(*options_.limit);
            }
          }
          return Status::kSuccess;
        },
        "ExternalSorter::Finish out of memory"));
    in_mem_cursor_ = 0;
    emitted_rows_ = 0;
    finished_ = true;
    return Status::kSuccess;
  }

  if (!run_rows_.empty()) {
    RETURN_IF_FAIL(FlushCurrentRun());
  }

  size_t merge_fan_in = 16;
  size_t reader_buf = 16384;
  size_t writer_buf = 16384;
  ComputeMergeGeometry(&merge_fan_in, &reader_buf, &writer_buf);

  while (run_segments_.size() > merge_fan_in) {
    // Compact completed groups into the front of the ownership list. On
    // failure the remaining suffix still owns the original, unmerged runs.
    size_t completed = 0;
    for (size_t i = 0; i < run_segments_.size();) {
      const auto group =
          std::span<const SpillSegmentId>(run_segments_)
              .subspan(i, std::min(merge_fan_in, run_segments_.size() - i));
      SpillSegmentId output = group.front();
      if (group.size() > 1) {
        Status merged = Transaction::CheckThreadStatementTimeout();
        if (merged == Status::kSuccess) {
          merged = MergeRunGroup(group, reader_buf, writer_buf, &output);
        }
        if (merged != Status::kSuccess) {
          run_segments_.erase(
              run_segments_.begin() + static_cast<ptrdiff_t>(completed),
              run_segments_.begin() + static_cast<ptrdiff_t>(i));
          return merged;
        }
        for (const auto input : group) {
          SpillStore::DropSegmentIfAlive(options_.spill_store,
                                         spill_store_alive_, input);
        }
      }
      i += group.size();
      run_segments_[completed++] = output;
    }
    run_segments_.resize(completed);
    ++merge_passes_;
  }

  if (!run_segments_.empty()) {
    // A lone remaining run is only wrapped in a cursor, not merged; counting
    // it here would inflate EXPLAIN's MergePasses by one. Count only after the
    // streams open successfully so a retried Finish() cannot double-count
    // (#12624).
    RETURN_IF_FAIL(OpenFinalMergeStreams(reader_buf));
    if (run_segments_.size() > 1) {
      ++merge_passes_;
    }
  }
  emitted_rows_ = 0;
  finished_ = true;
  return Status::kSuccess;
}

StatusOr<bool> ExternalSorter::NextRow(Row* row_out) {
  if (row_out == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "null row_out in ExternalSorter::NextRow");
  }
  if (!finished_) {
    RETURN_IF_FAIL(Finish());
  }
  if ((emitted_rows_ & 4095U) == 0) {
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
  }
  if (options_.limit.has_value() && emitted_rows_ >= *options_.limit) {
    final_streams_.clear();
    final_merge_.reset();
    DropRunSegments();  // no further rows will be read
    return false;
  }

  if (next_chunk_pushback_idx_ < next_chunk_pushback_.size()) {
    *row_out = std::move(next_chunk_pushback_[next_chunk_pushback_idx_++]);
    ++emitted_rows_;
    if (next_chunk_pushback_idx_ == next_chunk_pushback_.size()) {
      next_chunk_pushback_.clear();
      std::vector<Row>().swap(next_chunk_pushback_);
      next_chunk_pushback_idx_ = 0;
    }
    return true;
  }

  if (!spilled_) {
    if (!in_mem_order_.empty()) {
      if (in_mem_cursor_ >= in_mem_order_.size()) {
        return false;
      }
      *row_out = std::move(run_rows_[in_mem_order_[in_mem_cursor_++]]);
      ++emitted_rows_;
      if (in_mem_cursor_ == in_mem_order_.size()) {
        run_rows_.clear();
        std::vector<Row>().swap(run_rows_);
        in_mem_order_.clear();
        std::vector<uint32_t>().swap(in_mem_order_);
        run_bytes_ = 0;
        if (grant_cache_.has_value()) {
          grant_cache_->ReleaseAll();
        }
      }
      return true;
    }
    if (in_mem_cursor_ >= run_rows_.size()) {
      return false;
    }
    *row_out = std::move(run_rows_[in_mem_cursor_++]);
    ++emitted_rows_;
    if (in_mem_cursor_ == run_rows_.size()) {
      run_rows_.clear();
      // T3462: shrink_to_fit can throw bad_alloc across this Status path.
      std::vector<Row>().swap(run_rows_);
      run_bytes_ = 0;
      if (grant_cache_.has_value()) {
        grant_cache_->ReleaseAll();
      }
    }
    return true;
  }

  if (final_merge_ == nullptr || final_merge_->Top() < 0) {
    final_streams_.clear();
    final_merge_.reset();
    DropRunSegments();
    return false;
  }

  const auto key_beats = [this](int a, int b) {
    const int cmp = CompareKeyCells(final_streams_[a], final_streams_[b]);
    return cmp < 0 || (cmp == 0 && a < b);
  };
  const auto idx = static_cast<size_t>(final_merge_->Top());
  MergeStream& stream = final_streams_[idx];

  // Pull the winner into a local first. The source advance (and its block
  // refill) happens before the pop is published to `row_out`/the loser tree,
  // so a failed read leaves the tree and cached key describing the row a
  // retry must emit again (#12636).
  Row emitted = std::move(stream.current_row);
  stream.has_row = false;
  Status advance = AdvanceMergeStream(&stream);
  if (advance != Status::kSuccess) {
    stream.current_row = std::move(emitted);
    stream.has_row = true;
    stream.eof = false;
    return advance;
  }
  // Refresh the loser key before publishing the emitted row. On failure the
  // tree still describes `emitted` (the key cache was left untouched), so
  // roll the stream cursor back without allocating and preserve any newly
  // decoded row in `pushback_row` so a retry loses nothing (#12636).
  if (const Status key_status = RefreshStreamKey(&stream); !key_status.ok()) {
    if (stream.has_row) {
      stream.pushback_row.emplace(std::move(stream.current_row));
    }
    stream.current_row = std::move(emitted);
    stream.has_row = true;
    stream.eof = false;
    return key_status;
  }
  *row_out = std::move(emitted);
  ++emitted_rows_;

  final_merge_->SetActive(idx, !stream.eof);
  final_merge_->Replay(static_cast<int>(idx), key_beats);
  if (final_merge_->Top() < 0) {
    final_streams_.clear();
    final_merge_.reset();
    DropRunSegments();
  }
  return true;
}

StatusOr<bool> ExternalSorter::NextChunk(DataChunk* chunk_out,
                                         size_t max_rows) {
  if (chunk_out == nullptr || max_rows == 0) {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid arguments in ExternalSorter::NextChunk");
  }
  return RunAllocSafeWithRollback(
      [&]() -> StatusOr<bool> {
        chunk_out->Reset();
        const bool reusing_pushback =
            (next_chunk_pushback_idx_ == next_chunk_pushback_.size());
        std::vector<Row> staged;
        if (reusing_pushback) {
          // Reuse `next_chunk_pushback_` as cleared per-sorter scratch when no
          // retry rows are pending so `NextChunk` avoids per-batch vector
          // allocations while `Reset()` and `~ExternalSorter()` still release
          // the buffer.
          staged.swap(next_chunk_pushback_);
          staged.clear();
          next_chunk_pushback_idx_ = 0;
        }
        ScopeExit restore_scratch([&]() noexcept {
          if (reusing_pushback) {
            staged.clear();
            next_chunk_pushback_.swap(staged);
            next_chunk_pushback_idx_ = 0;
          }
        });
        const size_t reserve_rows =
            std::min<size_t>(max_rows, kDefaultVectorSize);
        if (staged.capacity() < reserve_rows) {
          staged.reserve(reserve_rows);
        }
        auto restore_to_pushback = [&]() {
          const size_t restored = staged.size();
          if (next_chunk_pushback_idx_ < next_chunk_pushback_.size()) {
            for (size_t j = next_chunk_pushback_idx_;
                 j < next_chunk_pushback_.size(); ++j) {
              staged.push_back(std::move(next_chunk_pushback_[j]));
            }
          }
          restore_scratch.Release();
          next_chunk_pushback_ = std::move(staged);
          next_chunk_pushback_idx_ = 0;
          emitted_rows_ -= restored;
          chunk_out->Reset();
        };
        Row row;
        while (staged.size() < max_rows) {
          StatusOr<bool> next = NextRow(&row);
          if (!next.HasValue()) {
            if (!staged.empty()) {
              // Restore already-pulled rows so a retry after a transient read
              // error does not drop them.
              restore_to_pushback();
            } else {
              chunk_out->Reset();
            }
            return next.GetStatus();
          }
          if (!next.Value()) {
            break;
          }
          staged.push_back(std::move(row));
        }
        const Status append_st = RunAllocSafeWithRollback(
            [&]() -> Status {
              for (size_t i = 0; i < staged.size(); ++i) {
                chunk_out->Append(staged[i]);
              }
              return Status::kSuccess;
            },
            [&]() { restore_to_pushback(); },
            "ExternalSorter NextChunk append out of memory",
            StatusCode::kTooBigData);
        if (!append_st.ok()) {
          return append_st;
        }
        return !chunk_out->Empty();
      },
      [&]() noexcept { chunk_out->Reset(); },
      "ExternalSorter NextChunk out of memory", StatusCode::kTooBigData);
}

}  // namespace tinylamb
