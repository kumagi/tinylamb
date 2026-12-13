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

#include "common/log_message.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/process.hpp"
#include "common/scope_exit.hpp"
#include "executor/detail/ooc/crocsort_merge.hpp"
#include "type/collation.hpp"
#include "type/row_block_codec.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
namespace {

constexpr size_t kWriteBatchRows = 256;
constexpr size_t kWriteBatchMaxBytes = 16ULL
                                       << 10;  // 16 KiB bounded decode unit

// Encodes `rows[order_slice[i]]` directly into a `ReadRowBlock`-compatible
// framed block without copying or permuting `Row` payloads. Leaves `rows`
// untouched if encoding or writing fails so callers can safely retry.
Status WriteIndexedRowBlock(SpillSegmentWriter* writer,
                            const std::vector<Row>& rows,
                            std::span<const uint32_t> order_slice,
                            std::string* scratch) {
  if (order_slice.size() > std::numeric_limits<uint32_t>::max()) {
    return StatusError(StatusCode::kTooBigData,
                       "row block count exceeds uint32_t");
  }
  scratch->clear();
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
  std::memcpy(scratch->data() + sizeof(uint32_t), &pbytes, sizeof(uint32_t));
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
  consumer_guard_.emplace(options_.grant);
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
    if (options_.keys[i].ignore_collation_tags &&
        lhs[col_idx].type == ValueType::kVarChar &&
        rhs[col_idx].type == ValueType::kVarChar &&
        !lhs[col_idx].IsInterval() && !rhs[col_idx].IsInterval()) {
      const int raw = lhs[col_idx].value.varchar_value.compare(
          rhs[col_idx].value.varchar_value);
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
  const char* disable_env =
      ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_PACKED_ORDER_KEY");
  if (disable_env != nullptr && disable_env[0] != '\0' &&
      disable_env[0] != '0') {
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
  try {
    entries.resize(n);
    scratch.resize(n);
  } catch (const std::bad_alloc&) {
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
          if (!ignore_coll0 && EnumRank(sv) >= 0) {
            use_preview = false;
            break;
          }
          const bool ci =
              !ignore_coll0 && ResolveCollation(key_coll0, CollationOf(v)) ==
                                   Collation::kCaseInsensitive;
          row_kind = ci ? PreviewKind::kVarCharCi : PreviewKind::kVarCharBinary;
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

// P34/61: identical to CompareRows but over the per-stream cached key cells
// (same Value objects were copied, same SortKeyOrder chain).
int ExternalSorter::CompareKeyCells(const MergeStream& lhs,
                                    const MergeStream& rhs) const noexcept {
  for (size_t i = 0; i < key_orders_.size(); ++i) {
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
    if (options_.keys[i].ignore_collation_tags &&
        lhs.key_cells[i].type == ValueType::kVarChar &&
        rhs.key_cells[i].type == ValueType::kVarChar &&
        !lhs.key_cells[i].IsInterval() && !rhs.key_cells[i].IsInterval()) {
      const int raw = lhs.key_cells[i].value.varchar_value.compare(
          rhs.key_cells[i].value.varchar_value);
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
  try {
    const size_t nk = key_orders_.size();
    // Build into locals and commit only on success: the loser tree compares
    // stream->key_cells directly, so a partially written cache would corrupt
    // ordering for every later comparison, not just this stream's.
    std::vector<Value> cells(nk);
    std::vector<uint8_t> present(nk, 0);
    if (!stream->eof && stream->has_row) {
      const Row& row = stream->current_row;
      for (size_t i = 0; i < nk; ++i) {
        const size_t col_idx = options_.keys[i].column_index;
        if (col_idx < row.Count()) {
          present[i] = 1;
          cells[i] = row[col_idx];
        }
      }
    }
    stream->key_cells = std::move(cells);
    stream->key_present = std::move(present);
    stream->prefix_valid = false;
    if (!stream->eof && stream->has_row && nk > 0 && stream->key_present[0]) {
      const Value& v0 = stream->key_cells[0];
      bool allow_vc = false;
      if (v0.type == ValueType::kVarChar && !v0.IsInterval()) {
        const bool ignore_c = options_.keys[0].ignore_collation_tags;
        if (ignore_c) {
          allow_vc = true;
        } else {
          const std::string_view sv = v0.value.varchar_value;
          allow_vc = EnumRank(sv) < 0 &&
                     ResolveCollation(options_.keys[0].collation,
                                      CollationOf(v0)) !=
                         Collation::kCaseInsensitive;
        }
      }
      const CrocSortKeyPrefix pfx = EncodeCrocSortKeyPrefix(
          v0, key_orders_[0].Ascending(), key_orders_[0].NullsFirst(),
          allow_vc);
      stream->prefix_key = pfx.key;
      stream->prefix_null_rank = pfx.null_rank;
      stream->prefix_type_tag = pfx.type_tag;
      stream->prefix_valid = pfx.valid;
    }
  } catch (const std::bad_alloc&) {
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "ExternalSorter key refresh out of memory");
  } catch (const std::length_error&) {
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "ExternalSorter key refresh too large");
  }
  return Status::kSuccess;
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
      case ValueType::kVarChar: {
        if (col.HasMixedCollation() || rhs.IsInterval()) {
          return false;
        }
        const Collation resolved = ResolveCollation(
            order.KeyCollation(),
            ResolveCollation(col.ColumnCollation(), CollationOf(rhs)));
        const std::string_view lv = col.StringData()[row_idx];
        const std::string_view rv = rhs.value.varchar_value;
        const int c = CompareVarCharForOrderBy(
            lv, rv, resolved == Collation::kCaseInsensitive);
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
    ProcessMemoryBudget::Global().RecordOperatorPeakBytes(bytes);
  }
}

void ExternalSorter::DropRunSegments() noexcept {
  for (const SpillSegmentId id : run_segments_) {
    SpillStore::DropSegmentIfAlive(options_.spill_store, spill_store_alive_,
                                   id);
  }
  run_segments_.clear();
  run_segment_bytes_.clear();
}

void ExternalSorter::Reset() noexcept {
  for (size_t i = 0; i < key_orders_.size(); ++i) {
    key_orders_[i] = MakeSortKeyOrder(options_.keys[i]);
  }
  final_merge_.reset();
  final_streams_.clear();
  next_chunk_pushback_.clear();
  std::vector<Row>().swap(next_chunk_pushback_);
  next_chunk_pushback_idx_ = 0;
  next_chunk_pushback_tail_.reset();
  DropRunSegments();
  run_rows_.clear();
  // T3462: Reset is noexcept; shrink_to_fit's realloc could throw (and
  // terminate).  Swap with an empty vector instead.
  std::vector<Row>().swap(run_rows_);
  in_mem_order_.clear();
  std::vector<uint32_t>().swap(in_mem_order_);
  run_bytes_ = 0;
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
                                      SpillSegmentId* seg_out,
                                      uint64_t* bytes_out) {
  if (options_.spill_store != nullptr && spill_store_alive_.expired()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "spill store is no longer alive");
  }
  if (options_.spill_store == nullptr) {
    return StatusError(
        StatusCode::kMemoryLimitExceeded,
        "ExternalSorter exceeded memory budget with no SpillStore");
  }
  std::vector<uint32_t> order;
  const bool use_indexed = rows->size() <= std::numeric_limits<uint32_t>::max();
  try {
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
  } catch (const std::bad_alloc&) {
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "ExternalSorter run sort out of memory");
  } catch (const std::length_error&) {
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "ExternalSorter run resize too large");
  }

  const size_t budget = EffectiveBudgetBytes();
  const size_t writer_buf =
      budget > 0 ? std::min<size_t>(SpillStore::kBlockSize,
                                    std::max<size_t>(4096, budget / 8))
                 : SpillStore::kBlockSize;
  SpillSegmentWriter writer(options_.spill_store, writer_buf);
  RETURN_IF_FAIL(writer.EnsureOpen());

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
            row_bytes > kWriteBatchMaxBytes -
                            std::min(batch_bytes, kWriteBatchMaxBytes)) {
          break;
        }
        batch_bytes += row_bytes;
        ++batch_end;
      }
      RETURN_IF_FAIL(WriteIndexedRowBlock(
          &writer, *rows,
          std::span<const uint32_t>(order.data() + idx, batch_end - idx),
          &scratch));
      idx = batch_end;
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
            row_bytes > kWriteBatchMaxBytes -
                            std::min(batch_bytes, kWriteBatchMaxBytes)) {
          break;
        }
        batch_bytes += row_bytes;
        ++batch_end;
      }
      RETURN_IF_FAIL(WriteRowBlock(
          &writer, std::span<const Row>(rows->data() + idx, batch_end - idx),
          &scratch));
      idx = batch_end;
    }
  }
  ASSIGN_OR_RETURN(SpillSegmentId, id, writer.Finish(true));
  const uint64_t written_bytes = writer.BytesWritten();
  spilled_bytes_ += written_bytes;
  *seg_out = id;
  if (bytes_out != nullptr) {
    *bytes_out = written_bytes;
  }
  return Status::kSuccess;
}

Status ExternalSorter::FlushCurrentRun() {
  if (run_rows_.empty()) {
    return Status::kSuccess;
  }
  if (in_limit_heap_) {
    in_limit_heap_ = false;
  }
  try {
    run_segments_.reserve(run_segments_.size() + 1);
    run_segment_bytes_.reserve(run_segment_bytes_.size() + 1);
  } catch (const std::bad_alloc&) {
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "ExternalSorter run directory out of memory");
  }
  SpillSegmentId seg = kInvalidSpillSegmentId;
  uint64_t seg_bytes = 0;
  RETURN_IF_FAIL(WriteSortedRun(&run_rows_, &seg, &seg_bytes));
  run_segments_.push_back(seg);
  run_segment_bytes_.push_back(seg_bytes);
  ++run_count_;
  run_rows_.clear();
  run_bytes_ = 0;
  if (grant_cache_.has_value()) {
    grant_cache_->ReleaseAll();
  }
  spilled_ = true;
  return Status::kSuccess;
}

Status ExternalSorter::AddRow(const Row& row) {
  try {
    Row copy = row;
    return AddRow(std::move(copy));
  } catch (const std::bad_alloc&) {
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "ExternalSorter row copy out of memory");
  } catch (const std::length_error&) {
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "ExternalSorter row copy too large");
  }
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
  if (options_.limit.has_value() && *options_.limit == 0) {
    // Every submitted row is dropped, but still contributes to TotalRows().
    ++total_rows_;
    return Status::kSuccess;
  }
  for (size_t i = 0; i < key_orders_.size(); ++i) {
    if (options_.keys[i].ignore_collation_tags) {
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
      try {
        single.push_back(std::move(row));
      } catch (const std::bad_alloc&) {
        return StatusError(StatusCode::kMemoryLimitExceeded,
                           "ExternalSorter single-row buffer out of memory");
      } catch (const std::length_error&) {
        return StatusError(StatusCode::kMemoryLimitExceeded,
                           "ExternalSorter single-row buffer too large");
      }
      SpillSegmentId seg = kInvalidSpillSegmentId;
      RETURN_IF_FAIL(WriteSortedRun(&single, &seg));
      try {
        run_segments_.push_back(seg);
      } catch (const std::bad_alloc&) {
        options_.spill_store->DropSegment(seg);
        return StatusError(StatusCode::kMemoryLimitExceeded,
                           "ExternalSorter run list out of memory");
      } catch (const std::length_error&) {
        options_.spill_store->DropSegment(seg);
        return StatusError(StatusCode::kMemoryLimitExceeded,
                           "ExternalSorter run list too large");
      }
      ++run_count_;
      spilled_ = true;
      return Status::kSuccess;
    }
  }

  try {
    run_rows_.push_back(std::move(row));
  } catch (const std::bad_alloc&) {
    if (row_grant_reserved) {
      grant_cache_->Release(row_bytes);
    }
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "ExternalSorter row buffer out of memory");
  } catch (const std::length_error&) {
    if (row_grant_reserved) {
      grant_cache_->Release(row_bytes);
    }
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "ExternalSorter row buffer too large");
  }
  run_bytes_ += row_bytes;
  ObservePeakMemory(run_bytes_);

  if (always_spill && run_bytes_ >= 16384) {
    RETURN_IF_FAIL(FlushCurrentRun());
  }
  return Status::kSuccess;
}

Status ExternalSorter::AddChunk(const DataChunk& chunk) try {
  for (size_t r = 0; r < chunk.Size(); ++r) {
    RETURN_IF_FAIL(AddRow(chunk.RowAt(r)));
  }
  return Status::kSuccess;
} catch (const std::length_error&) {
  return Status::kTooBigData;
} catch (const std::bad_alloc&) {
  return Status::kMemoryLimitExceeded;
}

Status ExternalSorter::AdvanceMergeStream(MergeStream* stream) try {
  if (stream->eof || stream->has_row) {
    return Status::kSuccess;
  }
  if (stream->pushback_row.has_value()) {
    stream->current_row = std::move(*stream->pushback_row);
    stream->pushback_row.reset();
    stream->has_row = true;
    return Status::kSuccess;
  }
  if (!stream->row_stream.has_value()) {
    stream->row_stream.emplace(stream->reader.get());
  }
  RETURN_IF_FAIL(stream->reader->Open());
  const uint64_t saved_offset = stream->reader->Offset();
  const RowBlockStreamReader saved_row_stream = *stream->row_stream;
  bool committed = false;
  const ScopeExit rollback([&] {
    if (!committed) {
      stream->row_stream = saved_row_stream;
      if (const Status status = stream->reader->Seek(saved_offset);
          !status.ok()) {
        LOG(WARN) << "Could not restore sort merge cursor: " << status;
      }
    }
  });
  Row next;
  ASSIGN_OR_RETURN(bool, has_more, stream->row_stream->NextRow(&next));
  committed = true;
  if (!has_more) {
    stream->current_row = Row();
    stream->has_row = false;
    stream->eof = true;
    return Status::kSuccess;
  }
  stream->current_row = std::move(next);
  stream->has_row = true;
  return Status::kSuccess;
} catch (const std::bad_alloc&) {
  return StatusError(StatusCode::kMemoryLimitExceeded,
                     "ExternalSorter merge stream read out of memory");
} catch (const std::length_error&) {
  return StatusError(StatusCode::kMemoryLimitExceeded,
                     "ExternalSorter merge stream read too large");
}

void ExternalSorter::ComputeMergeGeometry(
    size_t* merge_fan_in_out, size_t* reader_buf_out,
    size_t* writer_buf_out) const noexcept {
  const size_t budget = EffectiveBudgetBytes();
  if (budget == 0) {
    *reader_buf_out = SpillStore::kBlockSize;
    *writer_buf_out = SpillStore::kBlockSize;
    *merge_fan_in_out = 16;
    return;
  }
  const size_t rbuf =
      std::min<size_t>(16384, std::max<size_t>(4096, budget / 32));
  const size_t wbuf =
      std::min<size_t>(32768, std::max<size_t>(4096, budget / 16));
  const size_t usable_for_readers =
      budget > wbuf ? (budget - wbuf) : (budget / 2);
  // Each merge stream holds `rbuf` plus a decoded row block: a spill block is
  // up to SpillStore::kBlockSize (64 KiB), not the 16 KiB write-batch size.
  // Under-estimating this over-provisions fan-in and lets the merge exceed the
  // operator budget.
  const size_t per_stream = rbuf + SpillStore::kBlockSize;
  const size_t fan_in = std::clamp<size_t>(
      usable_for_readers / std::max<size_t>(per_stream, 8192), 2, 32);
  *reader_buf_out = rbuf;
  *writer_buf_out = wbuf;
  *merge_fan_in_out = fan_in;
}

Status ExternalSorter::MergeRunGroup(std::span<const SpillSegmentId> inputs,
                                     size_t reader_buf_bytes,
                                     size_t writer_buf_bytes,
                                     SpillSegmentId* merged_out,
                                     uint64_t* bytes_out) {
  if (options_.spill_store != nullptr && spill_store_alive_.expired()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "spill store is no longer alive");
  }
  try {
    std::vector<MergeStream> streams(inputs.size());

    for (size_t i = 0; i < inputs.size(); ++i) {
      streams[i].reader = std::make_unique<SpillSegmentReader>(
          options_.spill_store, inputs[i], reader_buf_bytes);
      RETURN_IF_FAIL(AdvanceMergeStream(&streams[i]));
      RETURN_IF_FAIL(RefreshStreamKey(&streams[i]));
    }
    const bool use_crocsort = CrocSortMergeEnabled();
    // PVLDB'26 CrocSort: 64-bit order-preserving prefix fast-path before full
    // key-cell comparison; equal keys break by stream index (run order).
    const auto key_beats = [this, &streams, use_crocsort](int a, int b) {
      const MergeStream& sa = streams[a];
      const MergeStream& sb = streams[b];
      if (use_crocsort && sa.prefix_valid && sb.prefix_valid) {
        if (sa.prefix_null_rank != sb.prefix_null_rank) {
          RecordCrocSortPrefixDecision();
          return sa.prefix_null_rank < sb.prefix_null_rank;
        }
        if (sa.prefix_type_tag == sb.prefix_type_tag &&
            sa.prefix_key != sb.prefix_key) {
          RecordCrocSortPrefixDecision();
          return sa.prefix_key < sb.prefix_key;
        }
      }
      const int cmp = CompareKeyCells(sa, sb);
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
    std::string write_scratch;
    size_t written = 0;

    while (tree.Top() >= 0) {
      if (options_.limit.has_value() && written >= *options_.limit) {
        // Top-N pruning: only the first `limit` rows of a merge can hold the
        // global top-N, so leaving the rest unread is intentional. The limit is
        // fixed in Options at construction (Reset() cannot clear it), so a
        // limit-less sorter never enters this branch and cannot lose runs.
        break;
      }
      const auto idx = static_cast<size_t>(tree.Top());

      Row row = std::move(streams[idx].current_row);
      streams[idx].has_row = false;
      batch_bytes += EstimateRowMemoryBytes(row);
      batch.push_back(std::move(row));
      ++written;

      if (batch.size() >= kWriteBatchRows ||
          batch_bytes >= kWriteBatchMaxBytes) {
        RETURN_IF_FAIL(WriteRowBlock(&writer, batch, &write_scratch));
        batch.clear();
        batch_bytes = 0;
      }

      RETURN_IF_FAIL(AdvanceMergeStream(&streams[idx]));
      RETURN_IF_FAIL(RefreshStreamKey(&streams[idx]));
      tree.SetActive(idx, !streams[idx].eof);
      tree.Replay(static_cast<int>(idx), key_beats);
    }

    if (!batch.empty()) {
      RETURN_IF_FAIL(WriteRowBlock(&writer, batch, &write_scratch));
      batch.clear();
    }
    ASSIGN_OR_RETURN(SpillSegmentId, out_id, writer.Finish(true));
    const uint64_t written_bytes = writer.BytesWritten();
    spilled_bytes_ += written_bytes;
    *merged_out = out_id;
    if (bytes_out != nullptr) {
      *bytes_out = written_bytes;
    }
    return Status::kSuccess;
  } catch (const std::bad_alloc&) {
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "ExternalSorter merge allocation out of memory");
  } catch (const std::length_error&) {
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "ExternalSorter merge allocation too large");
  }
}

Status ExternalSorter::OpenFinalMergeStreams(size_t reader_buf_bytes) {
  try {
    final_streams_.clear();
    final_merge_ = std::make_unique<LoserMerge>();
    final_streams_.resize(run_segments_.size());

    for (size_t i = 0; i < run_segments_.size(); ++i) {
      final_streams_[i].reader = std::make_unique<SpillSegmentReader>(
          options_.spill_store, run_segments_[i], reader_buf_bytes);
      RETURN_IF_FAIL(AdvanceMergeStream(&final_streams_[i]));
      RETURN_IF_FAIL(RefreshStreamKey(&final_streams_[i]));
    }
    const bool use_crocsort = CrocSortMergeEnabled();
    const auto key_beats = [this, use_crocsort](int a, int b) {
      const MergeStream& sa = final_streams_[a];
      const MergeStream& sb = final_streams_[b];
      if (use_crocsort && sa.prefix_valid && sb.prefix_valid) {
        if (sa.prefix_null_rank != sb.prefix_null_rank) {
          RecordCrocSortPrefixDecision();
          return sa.prefix_null_rank < sb.prefix_null_rank;
        }
        if (sa.prefix_type_tag == sb.prefix_type_tag &&
            sa.prefix_key != sb.prefix_key) {
          RecordCrocSortPrefixDecision();
          return sa.prefix_key < sb.prefix_key;
        }
      }
      const int cmp = CompareKeyCells(sa, sb);
      return cmp < 0 || (cmp == 0 && a < b);
    };
    std::vector<uint8_t> initial_active(run_segments_.size(), 1);
    for (size_t i = 0; i < run_segments_.size(); ++i) {
      initial_active[i] = final_streams_[i].eof ? 0 : 1;
    }
    final_merge_->Build(run_segments_.size(), initial_active, key_beats);
    return Status::kSuccess;
  } catch (const std::bad_alloc&) {
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "ExternalSorter final merge allocation out of memory");
  } catch (const std::length_error&) {
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "ExternalSorter final merge allocation too large");
  }
}

Status ExternalSorter::Finish() {
  if (finished_) {
    return Status::kSuccess;
  }
  if (options_.spill_store != nullptr && spill_store_alive_.expired()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "spill store is no longer alive");
  }

  if (!spilled_) {
    try {
      in_mem_order_.clear();
      if (in_limit_heap_) {
        auto less_fn = [this](const Row& a, const Row& b) {
          return RowPrecedes(a, b);
        };
        std::sort_heap(run_rows_.begin(), run_rows_.end(), less_fn);
        in_limit_heap_ = false;
        if (options_.limit.has_value() && run_rows_.size() > *options_.limit) {
          run_rows_.resize(*options_.limit);
        }
      } else if (run_rows_.size() <= std::numeric_limits<uint32_t>::max()) {
        BuildSortedOrder(run_rows_, &in_mem_order_);
      } else {
        std::stable_sort(
            run_rows_.begin(), run_rows_.end(),
            [this](const Row& a, const Row& b) { return RowPrecedes(a, b); });
        if (options_.limit.has_value() && run_rows_.size() > *options_.limit) {
          run_rows_.resize(*options_.limit);
        }
      }
    } catch (const std::bad_alloc&) {
      return StatusError(StatusCode::kMemoryLimitExceeded,
                         "ExternalSorter::Finish out of memory");
    }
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

  if (CrocSortMergeEnabled() &&
      run_segment_bytes_.size() == run_segments_.size()) {
    // PVLDB'26 CrocSort §4: optimal F-ary Huffman shortest-first greedy merge.
    // Repeatedly merges only the `k` shortest runs (with dummy-run alignment on
    // the first step) until `run_segments_.size() <= merge_fan_in`, minimizing
    // intermediate spill I/O.
    while (run_segments_.size() > merge_fan_in) {
      const std::vector<size_t> picked =
          SelectHuffmanMergeGroup(run_segment_bytes_, merge_fan_in);
      std::vector<SpillSegmentId> group;
      group.reserve(picked.size());
      for (const size_t idx : picked) {
        group.push_back(run_segments_[idx]);
      }
      SpillSegmentId output = group.front();
      uint64_t output_bytes = 0;
      RETURN_IF_FAIL(MergeRunGroup(group, reader_buf, writer_buf, &output,
                                   &output_bytes));
      for (const auto input : group) {
        SpillStore::DropSegmentIfAlive(options_.spill_store, spill_store_alive_,
                                       input);
      }
      // Replace the contiguous merged window in place so cross-run tie
      // ordering stays strictly stable.
      const size_t first_idx = picked.front();
      run_segments_[first_idx] = output;
      run_segment_bytes_[first_idx] = output_bytes;
      if (picked.size() > 1) {
        const auto erase_begin =
            static_cast<std::ptrdiff_t>(first_idx + 1);
        const auto erase_end =
            static_cast<std::ptrdiff_t>(first_idx + picked.size());
        run_segments_.erase(run_segments_.begin() + erase_begin,
                            run_segments_.begin() + erase_end);
        run_segment_bytes_.erase(run_segment_bytes_.begin() + erase_begin,
                                 run_segment_bytes_.begin() + erase_end);
      }
      RecordCrocSortHuffmanStep();
      ++merge_passes_;
    }
  } else {
    while (run_segments_.size() > merge_fan_in) {
      // Compact completed groups into the front of the ownership list. On
      // failure the remaining suffix still owns the original, unmerged runs.
      size_t completed = 0;
      for (size_t i = 0; i < run_segments_.size();) {
        const auto group =
            std::span<const SpillSegmentId>(run_segments_)
                .subspan(i, std::min(merge_fan_in, run_segments_.size() - i));
        SpillSegmentId output = group.front();
        uint64_t output_bytes =
            (i < run_segment_bytes_.size()) ? run_segment_bytes_[i] : 0;
        if (group.size() > 1) {
          const Status merged = MergeRunGroup(group, reader_buf, writer_buf,
                                              &output, &output_bytes);
          if (merged != Status::kSuccess) {
            run_segments_.erase(
                run_segments_.begin() + static_cast<ptrdiff_t>(completed),
                run_segments_.begin() + static_cast<ptrdiff_t>(i));
            if (run_segment_bytes_.size() >= i) {
              run_segment_bytes_.erase(
                  run_segment_bytes_.begin() +
                      static_cast<ptrdiff_t>(completed),
                  run_segment_bytes_.begin() + static_cast<ptrdiff_t>(i));
            }
            return merged;
          }
          for (const auto input : group) {
            SpillStore::DropSegmentIfAlive(options_.spill_store,
                                           spill_store_alive_, input);
          }
        }
        i += group.size();
        run_segments_[completed] = output;
        if (completed < run_segment_bytes_.size()) {
          run_segment_bytes_[completed] = output_bytes;
        }
        ++completed;
      }
      run_segments_.resize(completed);
      if (run_segment_bytes_.size() > completed) {
        run_segment_bytes_.resize(completed);
      }
      ++merge_passes_;
    }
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
  if (options_.limit.has_value() && emitted_rows_ >= *options_.limit) {
    final_streams_.clear();
    final_merge_.reset();
    DropRunSegments();  // no further rows will be read
    return false;
  }

  if (next_chunk_pushback_idx_ < next_chunk_pushback_.size()) {
    *row_out = std::move(next_chunk_pushback_[next_chunk_pushback_idx_++]);
    ++emitted_rows_;
    if (next_chunk_pushback_idx_ == next_chunk_pushback_.size() &&
        !next_chunk_pushback_tail_.has_value()) {
      next_chunk_pushback_.clear();
      std::vector<Row>().swap(next_chunk_pushback_);
      next_chunk_pushback_idx_ = 0;
    }
    return true;
  }
  if (next_chunk_pushback_tail_.has_value()) {
    *row_out = std::move(*next_chunk_pushback_tail_);
    next_chunk_pushback_tail_.reset();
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
                                         size_t max_rows) try {
  if (chunk_out == nullptr || max_rows == 0) {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid arguments in ExternalSorter::NextChunk");
  }
  chunk_out->Reset();
  const size_t initial_pushback_idx = next_chunk_pushback_idx_;
  auto restore_staged = [&](std::vector<Row>& staged_rows,
                            Row* extra_row) noexcept {
    const size_t extra_count = extra_row != nullptr ? 1 : 0;
    const size_t restored = staged_rows.size() + extra_count;
    if (restored == 0) {
      return;
    }
    if (!next_chunk_pushback_.empty()) {
      // Every row pulled in this call came from
      // next_chunk_pushback_[initial_pushback_idx .. next_chunk_pushback_idx_).
      // Move them back into their original slots without allocating.
      size_t pos = initial_pushback_idx;
      for (Row& r : staged_rows) {
        next_chunk_pushback_[pos++] = std::move(r);
      }
      if (extra_row != nullptr) {
        next_chunk_pushback_[pos++] = std::move(*extra_row);
      }
      next_chunk_pushback_idx_ = initial_pushback_idx;
    } else {
      // Both next_chunk_pushback_ and next_chunk_pushback_tail_ were drained.
      next_chunk_pushback_ = std::move(staged_rows);
      next_chunk_pushback_idx_ = 0;
      if (extra_row != nullptr) {
        next_chunk_pushback_tail_.emplace(std::move(*extra_row));
      }
    }
    emitted_rows_ -= restored;
  };
  std::vector<Row> staged;
  Row row;
  while (staged.size() < max_rows) {
    StatusOr<bool> next = NextRow(&row);
    if (!next.HasValue()) {
      // Restore already-pulled rows so a retry after a transient read error
      // does not drop them.
      restore_staged(staged, nullptr);
      chunk_out->Reset();
      return next.GetStatus();
    }
    if (!next.Value()) {
      break;
    }
    try {
      staged.push_back(std::move(row));
    } catch (const std::length_error&) {
      restore_staged(staged, &row);
      chunk_out->Reset();
      return Status::kTooBigData;
    } catch (const std::bad_alloc&) {
      restore_staged(staged, &row);
      chunk_out->Reset();
      return Status::kMemoryLimitExceeded;
    }
  }
  for (size_t i = 0; i < staged.size(); ++i) {
    try {
      chunk_out->Append(staged[i]);
    } catch (const std::length_error&) {
      // Preserve all un-returned rows for retry.
      restore_staged(staged, nullptr);
      chunk_out->Reset();
      return Status::kTooBigData;
    } catch (const std::bad_alloc&) {
      restore_staged(staged, nullptr);
      chunk_out->Reset();
      return Status::kMemoryLimitExceeded;
    }
  }
  return !chunk_out->Empty();
} catch (const std::length_error&) {
  chunk_out->Reset();
  return Status::kTooBigData;
} catch (const std::bad_alloc&) {
  chunk_out->Reset();
  return Status::kMemoryLimitExceeded;
}

}  // namespace tinylamb
