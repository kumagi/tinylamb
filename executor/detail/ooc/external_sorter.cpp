/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/ooc/external_sorter.hpp"

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <numeric>
#include <utility>

#include "common/container_util.hpp"
#include "common/log_message.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/process.hpp"
#include "common/scope_exit.hpp"
#include "common/value_type.hpp"
#include "executor/detail/ooc/alloc_safe.hpp"
#include "executor/detail/ooc/chunk_codec.hpp"
#include "executor/detail/ooc/tuple_row_layout.hpp"
#include "expression/jit.hpp"
#include "expression/tier_c0.hpp"
#include "transaction/transaction.hpp"
#include "type/collation.hpp"
#include "type/row_block_codec.hpp"

namespace tinylamb {
namespace {

constexpr size_t kWriteBatchRows = 256;
constexpr size_t kWriteBatchMaxBytes = 16ULL << 10;
constexpr size_t kPeakReportStepBytes = size_t{64} << 10;
constexpr size_t kMaxRetainedScratchBytes = size_t{256} << 10;
constexpr uint8_t kRunFormatDataChunk = 0x43;  // 'C'
constexpr uint8_t kRunFormatRowBlock = 0x52;   // 'R'

template <typename T>
void ClearAndRelease(std::vector<T>* v) noexcept {
  v->clear();
  std::vector<T>().swap(*v);
}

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
  kTime = 8,
  kTimestamp = 9,
  kDatetime = 10,
  kInterval = 11,
};

[[nodiscard]] constexpr bool PreviewKindIsExactScalar(
    KeyPreviewKind kind) noexcept {
  return kind == KeyPreviewKind::kSignedInt ||
         kind == KeyPreviewKind::kUnsignedInt ||
         kind == KeyPreviewKind::kDate || kind == KeyPreviewKind::kTime ||
         kind == KeyPreviewKind::kDouble;
}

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

template <typename GetRow>
Status WriteTaggedBatch(SpillSegmentWriter* writer, size_t count,
                        GetRow get_row, DataChunk* chunk_scratch,
                        std::string* scratch) {
  if (count == 0) {
    return Status::kSuccess;
  }
  if (count > std::numeric_limits<uint32_t>::max()) {
    return StatusError(StatusCode::kTooBigData,
                       "row block count exceeds uint32_t");
  }
  const size_t width = get_row(0).Count();
  bool uniform_width = (width > 0);
  for (size_t i = 1; uniform_width && i < count; ++i) {
    if (get_row(i).Count() != width) {
      uniform_width = false;
    }
  }
  if (uniform_width) {
    chunk_scratch->Reset();
    chunk_scratch->Reserve(count);
    for (size_t i = 0; i < count; ++i) {
      chunk_scratch->Append(get_row(i));
    }
    return WriteTaggedDataChunkFrame(writer, *chunk_scratch, scratch);
  }
  scratch->clear();
  scratch->push_back(static_cast<char>(kRunFormatRowBlock));
  const auto count32 = static_cast<uint32_t>(count);
  const uint32_t zero = 0;
  scratch->append(reinterpret_cast<const char*>(&count32), sizeof(count32));
  scratch->append(reinterpret_cast<const char*>(&zero), sizeof(zero));
  const size_t payload_start = scratch->size();
  for (size_t i = 0; i < count; ++i) {
    RETURN_IF_FAIL(EncodeSpillRow(get_row(i), scratch));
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

struct TaggedRunBatcher {
  SpillSegmentWriter writer;
  DataChunk chunk_scratch;
  std::string scratch;
  size_t max_bytes{0};

  TaggedRunBatcher(SpillStore* store, size_t writer_buf, size_t budget)
      : writer(store, writer_buf),
        max_bytes(ComputeWriteBatchMaxBytes(writer_buf, budget)) {}

  template <typename GetRow>
  Status Flush(size_t count, GetRow get_row) {
    RETURN_IF_FAIL(
        WriteTaggedBatch(&writer, count, get_row, &chunk_scratch, &scratch));
    if (scratch.capacity() > kMaxRetainedScratchBytes) {
      std::string().swap(scratch);
      chunk_scratch.Reset();
    }
    return Status::kSuccess;
  }

  Status Finish(uint64_t* spilled_bytes, SpillSegmentId* seg_out) {
    ASSIGN_OR_RETURN(SpillSegmentId, id, writer.Finish(true));
    *spilled_bytes += writer.BytesWritten();
    *seg_out = id;
    return Status::kSuccess;
  }
};

Status CheckStoreAlive(SpillStore* store,
                       const SpillStore::LifetimeTokenHandle& alive) {
  if (store != nullptr && alive.expired()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "spill store is no longer alive");
  }
  return Status::kSuccess;
}

[[nodiscard]] inline uint64_t EncodeDoublePreview(double d, bool asc) noexcept {
  uint64_t u = 0;
  if (!std::isnan(d)) {
    if (d == 0.0) {
      d = 0.0;
    }
    uint64_t bits = 0;
    std::memcpy(&bits, &d, sizeof(bits));
    u = ((bits >> 63) != 0) ? ~bits : (bits | (uint64_t{1} << 63));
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
      }
      [[fallthrough]];
    case ValueType::kDate:
    case ValueType::kTime: {
      const uint64_t u =
          static_cast<uint64_t>(v.value.int_value) ^ (uint64_t{1} << 63);
      *preview_out = asc ? u : ~u;
      if (v.type == ValueType::kDate) return KeyPreviewKind::kDate;
      if (v.type == ValueType::kTime) return KeyPreviewKind::kTime;
      return KeyPreviewKind::kSignedInt;
    }
    case ValueType::kTimestamp:
    case ValueType::kDatetime: {
      const uint64_t u =
          static_cast<uint64_t>(v.value.timestamp_value.seconds) ^
          (uint64_t{1} << 63);
      *preview_out = asc ? u : ~u;
      return v.type == ValueType::kTimestamp ? KeyPreviewKind::kTimestamp
                                             : KeyPreviewKind::kDatetime;
    }
    case ValueType::kInterval: {
      const uint64_t u =
          static_cast<uint64_t>(v.AsInterval().months) ^ (uint64_t{1} << 63);
      *preview_out = asc ? u : ~u;
      return KeyPreviewKind::kInterval;
    }
    case ValueType::kDouble:
      *preview_out = EncodeDoublePreview(v.value.double_value, asc);
      return KeyPreviewKind::kDouble;
    case ValueType::kVarChar: {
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

[[nodiscard]] int CompareOneKey(const OocSortKey& key,
                                const SortKeyOrder& order, bool lhs_ok,
                                const Value& lhs, bool rhs_ok,
                                const Value& rhs) noexcept {
  const bool lhs_null = !lhs_ok || lhs.IsNull();
  const bool rhs_null = !rhs_ok || rhs.IsNull();
  if (lhs_null || rhs_null) {
    if (lhs_null == rhs_null) {
      return 0;
    }
    return order.NullsFirst() ? (lhs_null ? -1 : 1) : (lhs_null ? 1 : -1);
  }
  if ((key.ignore_collation_tags || key.fold_ci_values) &&
      lhs.type == ValueType::kVarChar && rhs.type == ValueType::kVarChar) {
    const bool fold = key.fold_ci_values;
    const int raw = CompareFoldedVarChar(
        lhs.value.varchar_value,
        fold && CollationOf(lhs) == Collation::kCaseInsensitive,
        rhs.value.varchar_value,
        fold && CollationOf(rhs) == Collation::kCaseInsensitive);
    return order.Ascending() ? raw : -raw;
  }
  if (key.ignore_collation_tags && !key.fold_ci_values &&
      lhs.type == rhs.type &&
      (lhs.type == ValueType::kStruct || lhs.type == ValueType::kArray)) {
    // CompareForOrderBy orders nested text by raw bytes; `fold_ci_values`
    // folds each nested text by its own tag, which is what order.Compare does.
    const int raw = CompareForOrderBy(lhs, rhs);
    return order.Ascending() ? raw : -raw;
  }
  return order.Compare(lhs, rhs);
}

}  // namespace

SharedTopKFence::SharedTopKFence(std::vector<OocSortKey> keys,
                                 size_t sql_key_count, size_t fence_k,
                                 bool with_ties)
    : fence_k_(fence_k), with_ties_(with_ties) {
  const size_t keep =
      with_ties ? std::min(sql_key_count, keys.size()) : keys.size();
  keys.resize(keep);
  keys_ = std::move(keys);
  key_orders_.reserve(keys_.size());
  for (const OocSortKey& k : keys_) {
    key_orders_.push_back(MakeSortKeyOrder(k));
  }
}

void SharedTopKFence::CopySnapshot(
    uint64_t* version_out, bool* has_out,
    std::vector<Value>* values_out) const noexcept {
  std::scoped_lock lk(mu_);
  const uint64_t v = version_.load(std::memory_order_relaxed);
  if (!has_fence_) {
    *version_out = v;
    *has_out = false;
    values_out->clear();
    return;
  }
  try {
    *values_out = fence_values_;
    *has_out = true;
    *version_out = v;
  } catch (const std::bad_alloc&) {
    // Fail open: keep the previous snapshot if copying fails.
  }
}

void SharedTopKFence::MaybeTighten(const Row& candidate) noexcept {
  static const Value kNullVal;
  std::vector<Value> cand_values;
  try {
    cand_values.reserve(keys_.size());
    for (const OocSortKey& key : keys_) {
      const size_t col = key.column_index;
      cand_values.push_back(col < candidate.Count() ? candidate[col]
                                                    : kNullVal);
    }
  } catch (const std::bad_alloc&) {
    return;
  }
  std::scoped_lock lk(mu_);
  if (has_fence_) {
    for (size_t i = 0; i < key_orders_.size(); ++i) {
      const int cmp = CompareOneKey(keys_[i], key_orders_[i], true,
                                    cand_values[i], true, fence_values_[i]);
      if (cmp > 0) {
        return;
      }
      if (cmp < 0) {
        break;
      }
      if (i + 1 == key_orders_.size()) {
        return;
      }
    }
  }
  fence_values_ = std::move(cand_values);
  has_fence_ = true;
  version_.fetch_add(1, std::memory_order_release);
}

struct ExternalSorter::SortStageCache {
  std::vector<uint8_t> fence_buf;
  std::vector<uint32_t> tmp_rows;
  std::vector<uint32_t> tmp_sel;
};

struct ExternalSorter::LoserMerge {
  size_t K{0};
  std::vector<int> losers;
  std::vector<uint8_t> active;

  void SetActive(size_t i, bool is_active) { active[i] = is_active ? 1 : 0; }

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
    return a_live && key_beats(a, b);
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

  Status InitStreams(ExternalSorter* self,
                     std::span<const SpillSegmentId> inputs, size_t rbuf,
                     std::vector<MergeStream>* streams) {
    streams->clear();
    streams->resize(inputs.size());
    std::vector<uint8_t> init_active(inputs.size(), 1);
    for (size_t i = 0; i < inputs.size(); ++i) {
      (*streams)[i].reader = std::make_unique<SpillSegmentReader>(
          self->options_.spill_store, inputs[i], rbuf);
      RETURN_IF_FAIL(AdvanceMergeStream(&(*streams)[i]));
      RETURN_IF_FAIL(self->RefreshStreamKey(&(*streams)[i]));
      init_active[i] = (*streams)[i].eof ? 0 : 1;
    }
    Build(inputs.size(), init_active, [self, streams](int a, int b) {
      const int cmp = self->CompareKeyCells((*streams)[a], (*streams)[b]);
      return cmp < 0 || (cmp == 0 && a < b);
    });
    return Status::kSuccess;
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
  const size_t default_refill =
      options_.memory_budget_bytes > 0
          ? std::min<size_t>(
                QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes,
                std::max<size_t>(65536, options_.memory_budget_bytes / 4))
          : QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes;
  const size_t grant_refill = options_.grant_refill_bytes > 0
                                  ? options_.grant_refill_bytes
                                  : default_refill;
  if (options_.grant != nullptr) {
    grant_cache_.emplace(options_.grant, grant_refill);
  }
  op_budget_cache_.shared = options_.shared_op_bytes;
  op_budget_cache_.refill_bytes = options_.shared_op_refill_bytes > 0
                                      ? options_.shared_op_refill_bytes
                                      : grant_refill;
}

bool ExternalSorter::SharedOpBudgetCache::Reserve(size_t bytes,
                                                  size_t budget) noexcept {
  if (!Active(budget) || bytes == 0) {
    return true;
  }
  if (cached_bytes >= bytes) {
    cached_bytes -= bytes;
    held_bytes += bytes;
    return true;
  }
  const size_t deficit = bytes - cached_bytes;
  const size_t chunk = std::max(deficit, refill_bytes);
  auto try_add = [&](size_t add) noexcept {
    size_t cur = shared->load(std::memory_order_relaxed);
    while (true) {
      if (add > budget || cur > budget - add) {
        return false;
      }
      if (shared->compare_exchange_weak(cur, cur + add,
                                        std::memory_order_acq_rel,
                                        std::memory_order_relaxed)) {
        return true;
      }
    }
  };
  if (try_add(chunk)) {
    cached_bytes = chunk - deficit;
    held_bytes += bytes;
    return true;
  }
  if (chunk != deficit && try_add(deficit)) {
    cached_bytes = 0;
    held_bytes += bytes;
    return true;
  }
  return false;
}

void ExternalSorter::SharedOpBudgetCache::Release(size_t bytes) noexcept {
  if (shared == nullptr || bytes == 0) {
    return;
  }
  const size_t take = std::min(bytes, held_bytes);
  held_bytes -= take;
  if (take > 0) {
    shared->fetch_sub(take, std::memory_order_relaxed);
  }
}

void ExternalSorter::SharedOpBudgetCache::FlushUnusedCache() noexcept {
  if (shared == nullptr || cached_bytes == 0) {
    return;
  }
  shared->fetch_sub(cached_bytes, std::memory_order_relaxed);
  cached_bytes = 0;
}

void ExternalSorter::SharedOpBudgetCache::ReleaseAll() noexcept {
  if (shared == nullptr) {
    return;
  }
  const size_t total = held_bytes + cached_bytes;
  held_bytes = 0;
  cached_bytes = 0;
  if (total > 0) {
    shared->fetch_sub(total, std::memory_order_relaxed);
  }
}

ExternalSorter::~ExternalSorter() { Reset(); }

namespace {
size_t WaveAwareGrantBudget(const ExternalSorter::Options& options) noexcept {
  const size_t grant_op = options.grant->OperatorBudgetBytes();
  if (options.wave_stage_count == 0) {
    return grant_op;
  }
  const size_t granted = options.grant->GrantedBytes();
  const size_t cap = granted > options.wave_start_used
                         ? (granted - options.wave_start_used)
                         : 0;
  const size_t wave_share = std::max<size_t>(1, cap / options.wave_stage_count);
  return std::min(wave_share, grant_op);
}

bool TryGrowGrantForExternalSorter(const ExternalSorter::Options& options,
                                   size_t budget, size_t run_bytes,
                                   size_t row_bytes, bool op_denied,
                                   bool grant_denied) noexcept {
  if (options.force_spill ||
      ProcessMemoryBudget::Global().AlwaysSpillEnabled() ||
      options.grant == nullptr || options.grant->SpillRequested() ||
      !options.grant->AllowAutoGrow() || options.grant->Unlimited() ||
      ProcessMemoryBudget::Global().OpMemoryOverrideBytes() != 0) {
    return false;
  }
  const size_t grant_op = options.follow_grant_budget
                              ? WaveAwareGrantBudget(options)
                              : options.grant->OperatorBudgetBytes();
  const bool grant_is_binding = options.follow_grant_budget ||
                                options.memory_budget_bytes == 0 ||
                                grant_op < options.memory_budget_bytes;
  if (!grant_is_binding ||
      (!options.follow_grant_budget && budget != grant_op)) {
    return false;
  }
  size_t deficit = 0;
  if (budget > 0 && (row_bytes > budget || run_bytes > budget - row_bytes)) {
    const size_t total =
        row_bytes > std::numeric_limits<size_t>::max() - run_bytes
            ? std::numeric_limits<size_t>::max()
            : row_bytes + run_bytes;
    deficit = total > budget ? (total - budget) : 0;
  }
  if (deficit == 0 && (op_denied || grant_denied)) {
    deficit = std::max<size_t>(row_bytes, size_t{64} << 10);
  }
  if (deficit == 0) {
    return options.follow_grant_budget && grant_op > budget;
  }
  auto sat_add = [](size_t a, size_t b) noexcept {
    return a > std::numeric_limits<size_t>::max() - b
               ? std::numeric_limits<size_t>::max()
               : a + b;
  };
  if (options.follow_grant_budget && !op_denied && !grant_denied &&
      grant_op >= sat_add(budget, deficit)) {
    return true;
  }
  auto sat_mul = [](size_t a, size_t b) noexcept {
    return (b > 0 && a > std::numeric_limits<size_t>::max() / b)
               ? std::numeric_limits<size_t>::max()
               : a * b;
  };
  const bool use_wave =
      options.follow_grant_budget && options.wave_stage_count > 0;
  const size_t growing =
      std::max<size_t>(1, options.grant->GrowingConsumerCount());
  const size_t mult =
      use_wave ? std::max(growing, options.wave_stage_count) : growing;
  const size_t fixed = options.grant->FixedResidentBytes();
  const size_t base_used =
      use_wave ? std::max(fixed, options.wave_start_used) : fixed;
  const size_t needed_granted =
      sat_add(base_used, sat_mul(sat_add(budget, deficit), mult));
  const size_t cur_granted = options.grant->GrantedBytes();
  const size_t exact_delta = std::max(
      needed_granted > cur_granted ? (needed_granted - cur_granted) : size_t{0},
      deficit);
  const size_t chunk =
      std::max(exact_delta, std::min<size_t>(cur_granted, size_t{64} << 20));
  if (options.grant->TryGrow(chunk)) {
    return true;
  }
  return chunk > exact_delta && options.grant->TryGrow(exact_delta);
}
}  // namespace

size_t ExternalSorter::EffectiveBudgetBytes() const noexcept {
  if (options_.follow_grant_budget && options_.grant != nullptr &&
      !options_.grant->Unlimited() &&
      ProcessMemoryBudget::Global().OpMemoryOverrideBytes() == 0) {
    return WaveAwareGrantBudget(options_);
  }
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
  static const Value kNullVal;
  for (size_t i = 0; i < key_orders_.size(); ++i) {
    const size_t col = options_.keys[i].column_index;
    const bool l_ok = col < lhs.Count();
    const bool r_ok = col < rhs.Count();
    const int cmp = CompareOneKey(options_.keys[i], key_orders_[i], l_ok,
                                  l_ok ? lhs[col] : kNullVal, r_ok,
                                  r_ok ? rhs[col] : kNullVal);
    if (cmp != 0) {
      return cmp;
    }
  }
  return 0;
}

// Lean proof: lean/TinylambOpt/Execution/PackedOrderKey.lean (sound)
// Lean proof: lean/TinylambOpt/Execution/StableRadix.lean (sound)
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
    uint32_t h0 = 0, h1 = 0;
    if (!encode_half(row, col0, 0, asc0, nf0, &h0) ||
        !encode_half(row, col1, 1, asc1, nf1, &h1)) {
      return false;
    }
    entries[i] = PackedEntry{
        .key = (static_cast<uint64_t>(h0) << 32) | static_cast<uint64_t>(h1),
        .idx = static_cast<uint32_t>(i)};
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
      scratch[pos[(e.key >> shift) & 0xFFU]++] = e;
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
                                      std::vector<uint32_t>* order_out) {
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
  // K15 normalized-key LSD Radix Sort (with diff_mask) over arbitrary
  // composite runs via canonical EncodeSortKeysColumnsTierC0.
  if (n >= 256 && n <= std::numeric_limits<uint32_t>::max() &&
      (!options_.limit.has_value() || keep_n * 4 >= n) &&
      options_.keys.size() <= kMaxSortStageKeys &&
      key_orders_.size() == options_.keys.size()) {
    constexpr size_t kStrPrefix = 12;
    std::vector<ValueType> ktypes(options_.keys.size(), ValueType::kNull);
    std::vector<uint8_t> kuns(options_.keys.size(), 0);
    std::vector<bool> any_null(options_.keys.size(), false);
    bool radix_ok = true;
    bool has_varchar = false;
    bool need_str_tiebreak = false;
    size_t first_tiebreak_key = options_.keys.size();
    for (size_t k = 0; k < options_.keys.size() && radix_ok; ++k) {
      if (options_.keys[k].collation != Collation::kNone ||
          options_.keys[k].fold_ci_values) {
        radix_ok = false;
        break;
      }
      const size_t col = options_.keys[k].column_index;
      for (size_t i = 0; i < n; ++i) {
        if (col >= rows[i].Count() || rows[i][col].IsNull()) {
          any_null[k] = true;
          continue;
        }
        const Value& v = rows[i][col];
        if (v.IsVector() || v.IsJson() || v.Collation() != 0 ||
            !ooc::TupleRowLayout::IsSupportedType(v.type) || v.IsNumeric() ||
            v.type == ValueType::kBytes) {
          radix_ok = false;
          break;
        }
        if (ktypes[k] == ValueType::kNull) {
          ktypes[k] = v.type;
          kuns[k] = v.IsUnsigned() ? 1 : 0;
        } else if (ktypes[k] != v.type || kuns[k] != (v.IsUnsigned() ? 1 : 0)) {
          radix_ok = false;
          break;
        }
        if (v.type == ValueType::kVarChar) {
          has_varchar = true;
          const std::string_view s = v.value.varchar_value;
          if (s.size() > std::numeric_limits<uint32_t>::max()) {
            radix_ok = false;
            break;
          }
          if (!options_.keys[k].ignore_collation_tags &&
              UNLIKELY(HasComplianceEnumRanks()) && EnumRank(s) >= 0) {
            radix_ok = false;
            break;
          }
          if (s.size() > kStrPrefix || s.find('\0') != std::string_view::npos) {
            need_str_tiebreak = true;
            first_tiebreak_key = std::min(first_tiebreak_key, k);
          }
        }
      }
    }
    if (radix_ok) {
      const size_t rk =
          need_str_tiebreak ? (first_tiebreak_key + 1) : options_.keys.size();
      std::vector<JitSortKeySpec> jit_keys;
      jit_keys.reserve(rk);
      for (size_t k = 0; k < rk; ++k) {
        JitSortKeyKind kind = JitSortKeyKind::kNull;
        switch (ktypes[k]) {
          case ValueType::kNull:
            kind = JitSortKeyKind::kNull;
            break;
          case ValueType::kInt64:
            kind =
                kuns[k] != 0 ? JitSortKeyKind::kUint64 : JitSortKeyKind::kInt64;
            break;
          case ValueType::kDate:
            kind = JitSortKeyKind::kDate;
            break;
          case ValueType::kTime:
            kind = JitSortKeyKind::kTime;
            break;
          case ValueType::kDouble:
            kind = JitSortKeyKind::kDouble;
            break;
          case ValueType::kTimestamp:
            kind = JitSortKeyKind::kTimestamp;
            break;
          case ValueType::kDatetime:
            kind = JitSortKeyKind::kDatetime;
            break;
          case ValueType::kInterval:
            kind = JitSortKeyKind::kInterval;
            break;
          case ValueType::kVarChar:
            kind = JitSortKeyKind::kVarChar;
            break;
          default:
            radix_ok = false;
            break;
        }
        if (!radix_ok) {
          break;
        }
        jit_keys.push_back(JitSortKeySpec{
            .kind = kind,
            .ascending = key_orders_[k].Ascending(),
            .nulls_first = key_orders_[k].NullsFirst(),
            .nullable = any_null[k],
            .str_prefix_len = static_cast<uint8_t>(
                kind == JitSortKeyKind::kVarChar ? kStrPrefix : 0),
        });
      }
      const SortKeyLayout layout = SortKeyLayout::Build(jit_keys);
      if (radix_ok && layout.Valid() && layout.key_width > 0) {
        constexpr size_t kEncodeTile = 1024;
        const size_t tile_rows = std::min(n, kEncodeTile);
        const size_t tile_words = (tile_rows + 63U) / 64U;
        size_t scratch_bytes = 0;
        bool size_ok = true;
        auto add_bytes = [&](size_t count, size_t elem) noexcept {
          if (!size_ok || elem == 0) return;
          if (count > std::numeric_limits<size_t>::max() / elem) {
            size_ok = false;
            return;
          }
          const size_t b = count * elem;
          if (b > std::numeric_limits<size_t>::max() - scratch_bytes) {
            size_ok = false;
            return;
          }
          scratch_bytes += b;
        };
        for (size_t k = 0; k < rk && size_ok; ++k) {
          if (any_null[k]) add_bytes(tile_words, sizeof(uint64_t));
          const JitSortKeyKind kind = jit_keys[k].kind;
          if (kind == JitSortKeyKind::kInt64 ||
              kind == JitSortKeyKind::kUint64 ||
              kind == JitSortKeyKind::kDate || kind == JitSortKeyKind::kTime) {
            add_bytes(tile_rows, sizeof(int64_t));
          } else if (kind == JitSortKeyKind::kDouble) {
            add_bytes(tile_rows, sizeof(double));
          } else if (kind == JitSortKeyKind::kTimestamp ||
                     kind == JitSortKeyKind::kDatetime) {
            add_bytes(tile_rows, sizeof(TimestampValue));
          } else if (kind == JitSortKeyKind::kInterval) {
            add_bytes(tile_rows, sizeof(IntervalValue));
          } else if (kind == JitSortKeyKind::kVarChar) {
            add_bytes(tile_rows, sizeof(StringSlice));
          }
        }
        add_bytes(n, layout.key_width);
        add_bytes(layout.key_width, 2 * sizeof(uint8_t));
        add_bytes(n, 2 * sizeof(uint32_t));
        // When flushing a spilled run, run_bytes_ is already ~budget, so gate
        // scratch against budget itself and let QueryMemoryGrant enforce total
        // query/operator headroom instead of checking budget - run_bytes_.
        const size_t eff_budget = EffectiveBudgetBytes();
        const size_t budget =
            options_.merge_budget_bytes > 0
                ? std::min(eff_budget, options_.merge_budget_bytes)
                : eff_budget;
        const bool within_budget =
            size_ok && (budget == 0 || scratch_bytes <= budget);
        std::optional<QueryMemoryGrant::LocalBatchCache> scratch_charge;
        bool grant_ok = within_budget;
        if (grant_ok && options_.grant != nullptr && scratch_bytes > 0) {
          scratch_charge.emplace(options_.grant, 0);
          grant_ok = scratch_charge->Reserve(scratch_bytes);
        }
        if (grant_ok) {
          struct KeyColBuf {
            std::vector<int64_t> i64;
            std::vector<double> f64;
            std::vector<TimestampValue> ts;
            std::vector<IntervalValue> iv;
            std::vector<StringSlice> sl;
            std::vector<uint64_t> nulls;
          };
          std::vector<KeyColBuf> bufs;
          std::array<const void*, kMaxSortStageKeys> col_vals{};
          std::array<const uint64_t*, kMaxSortStageKeys> col_nulls{};
          std::vector<uint8_t> norm;
          std::vector<uint8_t> diff_mask;
          std::vector<uint8_t> tile_diff;
          const Status alloc_st = RunAllocSafe(
              [&]() -> Status {
                bufs.resize(rk);
                for (size_t k = 0; k < rk; ++k) {
                  KeyColBuf& b = bufs[k];
                  if (any_null[k]) {
                    b.nulls.assign(tile_words, 0);
                    col_nulls[k] = b.nulls.data();
                  }
                  const JitSortKeyKind kind = jit_keys[k].kind;
                  if (kind == JitSortKeyKind::kNull) {
                    col_vals[k] = nullptr;
                    continue;
                  }
                  if (kind == JitSortKeyKind::kInt64 ||
                      kind == JitSortKeyKind::kUint64 ||
                      kind == JitSortKeyKind::kDate ||
                      kind == JitSortKeyKind::kTime) {
                    b.i64.resize(tile_rows, 0);
                    col_vals[k] = b.i64.data();
                  } else if (kind == JitSortKeyKind::kDouble) {
                    b.f64.resize(tile_rows, 0.0);
                    col_vals[k] = b.f64.data();
                  } else if (kind == JitSortKeyKind::kTimestamp ||
                             kind == JitSortKeyKind::kDatetime) {
                    b.ts.resize(tile_rows);
                    col_vals[k] = b.ts.data();
                  } else if (kind == JitSortKeyKind::kInterval) {
                    b.iv.resize(tile_rows);
                    col_vals[k] = b.iv.data();
                  } else if (kind == JitSortKeyKind::kVarChar) {
                    b.sl.resize(tile_rows);
                    col_vals[k] = b.sl.data();
                  }
                }
                norm.assign(n * layout.key_width, 0);
                diff_mask.assign(layout.key_width, 0);
                tile_diff.assign(layout.key_width, 0);
                return Status::kSuccess;
              },
              "external sorter K15 scratch allocation failed",
              StatusCode::kMemoryLimitExceeded);
          if (alloc_st.ok()) {
            bool encoded_ok = true;
            for (size_t off = 0; off < n; off += kEncodeTile) {
              const size_t len = std::min(kEncodeTile, n - off);
              const size_t words = (len + 63U) / 64U;
              for (size_t k = 0; k < rk; ++k) {
                const size_t col = options_.keys[k].column_index;
                KeyColBuf& b = bufs[k];
                if (any_null[k]) {
                  std::fill_n(b.nulls.data(), words, uint64_t{0});
                }
                const JitSortKeyKind kind = jit_keys[k].kind;
                if (kind == JitSortKeyKind::kNull) {
                  continue;
                }
                if (kind == JitSortKeyKind::kInt64 ||
                    kind == JitSortKeyKind::kUint64 ||
                    kind == JitSortKeyKind::kDate ||
                    kind == JitSortKeyKind::kTime) {
                  for (size_t i = 0; i < len; ++i) {
                    const Row& row = rows[off + i];
                    if (col >= row.Count() || row[col].IsNull()) {
                      b.nulls[i >> 6U] |= (uint64_t{1} << (i & 63U));
                    } else {
                      b.i64[i] = row[col].value.int_value;
                    }
                  }
                } else if (kind == JitSortKeyKind::kDouble) {
                  for (size_t i = 0; i < len; ++i) {
                    const Row& row = rows[off + i];
                    if (col >= row.Count() || row[col].IsNull()) {
                      b.nulls[i >> 6U] |= (uint64_t{1} << (i & 63U));
                    } else {
                      b.f64[i] = row[col].value.double_value;
                    }
                  }
                } else if (kind == JitSortKeyKind::kTimestamp ||
                           kind == JitSortKeyKind::kDatetime) {
                  for (size_t i = 0; i < len; ++i) {
                    const Row& row = rows[off + i];
                    if (col >= row.Count() || row[col].IsNull()) {
                      b.nulls[i >> 6U] |= (uint64_t{1} << (i & 63U));
                    } else {
                      b.ts[i] = row[col].value.timestamp_value;
                    }
                  }
                } else if (kind == JitSortKeyKind::kInterval) {
                  for (size_t i = 0; i < len; ++i) {
                    const Row& row = rows[off + i];
                    if (col >= row.Count() || row[col].IsNull()) {
                      b.nulls[i >> 6U] |= (uint64_t{1} << (i & 63U));
                    } else {
                      b.iv[i] = row[col].AsInterval();
                    }
                  }
                } else if (kind == JitSortKeyKind::kVarChar) {
                  for (size_t i = 0; i < len; ++i) {
                    const Row& row = rows[off + i];
                    if (col >= row.Count() || row[col].IsNull()) {
                      b.nulls[i >> 6U] |= (uint64_t{1} << (i & 63U));
                    } else {
                      const std::string_view s = row[col].value.varchar_value;
                      b.sl[i] =
                          s.size() <= StringSlice::kInlineLimit
                              ? StringSlice::MakeInline(s)
                              : StringSlice::MakePointer(
                                    s.data(), static_cast<uint32_t>(s.size()));
                    }
                  }
                }
              }
              uint8_t* tile_out = norm.data() + off * layout.key_width;
              const SortColumnArgs args{
                  .col_vals = col_vals.data(),
                  .col_nulls = col_nulls.data(),
                  .count = len,
                  .out_keys = tile_out,
                  .out_diff_mask = tile_diff.data(),
              };
              if (!EncodeSortKeysColumnsTierC0(jit_keys, args)) {
                encoded_ok = false;
                break;
              }
              if (off == 0) {
                std::memcpy(diff_mask.data(), tile_diff.data(),
                            layout.key_width);
              } else {
                const uint8_t* first = norm.data();
                for (size_t b = 0; b < layout.key_width; ++b) {
                  diff_mask[b] |= static_cast<uint8_t>(
                      tile_diff[b] | (tile_out[b] ^ first[b]));
                }
              }
            }
            if (encoded_ok) {
              ooc::RadixSortRowIndices(norm.data(), n, layout.key_width,
                                       order_out, diff_mask.data());
              if (has_varchar && need_str_tiebreak) {
                size_t run_start = 0;
                while (run_start < n) {
                  size_t run_end = run_start + 1;
                  const uint8_t* base_k =
                      norm.data() +
                      static_cast<size_t>((*order_out)[run_start]) *
                          layout.key_width;
                  while (run_end < n &&
                         std::memcmp(base_k,
                                     norm.data() + static_cast<size_t>(
                                                       (*order_out)[run_end]) *
                                                       layout.key_width,
                                     layout.key_width) == 0) {
                    ++run_end;
                  }
                  if (run_end - run_start > 1) {
                    std::stable_sort(order_out->begin() +
                                         static_cast<std::ptrdiff_t>(run_start),
                                     order_out->begin() +
                                         static_cast<std::ptrdiff_t>(run_end),
                                     [&](uint32_t a, uint32_t b) {
                                       return CompareRows(rows[a], rows[b]) < 0;
                                     });
                  }
                  run_start = run_end;
                }
              }
              if (keep_n < n) {
                order_out->resize(keep_n);
              }
              return;
            }
          }
        }
      }
    }
  }

  struct SortIndexEntry {
    uint64_t key_preview;
    uint32_t row_idx;
    uint8_t null_rank;
  };
  std::vector<SortIndexEntry> entries(n);

  const slot_t col0 = options_.keys[0].column_index;
  const bool asc0 = key_orders_[0].Ascending();
  const bool nf0 = key_orders_[0].NullsFirst();
  const bool ignore_coll0 = options_.keys[0].ignore_collation_tags;
  const bool fold_ci0 = options_.keys[0].fold_ci_values;
  const Collation key_coll0 = key_orders_[0].KeyCollation();
  const uint8_t null_rank_val = nf0 ? 0 : 2;
  KeyPreviewKind kind = KeyPreviewKind::kNone;
  bool use_preview = true;

  for (size_t i = 0; i < n; ++i) {
    const Row& row = rows[i];
    if (col0 >= row.Count() || row[col0].IsNull()) {
      entries[i] = SortIndexEntry{.key_preview = 0,
                                  .row_idx = static_cast<uint32_t>(i),
                                  .null_rank = null_rank_val};
      continue;
    }
    uint64_t preview = 0;
    if (use_preview) {
      const KeyPreviewKind row_kind = EncodeKeyPreview(
          row[col0], asc0, ignore_coll0, fold_ci0, key_coll0, &preview);
      if (row_kind == KeyPreviewKind::kNone ||
          (kind != KeyPreviewKind::kNone && kind != row_kind)) {
        use_preview = false;
      } else if (kind == KeyPreviewKind::kNone) {
        kind = row_kind;
      }
    }
    entries[i] = SortIndexEntry{.key_preview = preview,
                                .row_idx = static_cast<uint32_t>(i),
                                .null_rank = 1};
  }

  const bool exact_single_key =
      use_preview && options_.keys.size() == 1 &&
      (PreviewKindIsExactScalar(kind) || kind == KeyPreviewKind::kNone);

  std::sort(entries.begin(), entries.end(),
            [&](const SortIndexEntry& a, const SortIndexEntry& b) noexcept {
              if (use_preview) {
                if (a.null_rank != b.null_rank) {
                  return a.null_rank < b.null_rank;
                }
                if (a.null_rank == 1 && a.key_preview != b.key_preview) {
                  return a.key_preview < b.key_preview;
                }
              }
              if (!exact_single_key) {
                const int cmp = CompareRows(rows[a.row_idx], rows[b.row_idx]);
                if (cmp != 0) {
                  return cmp < 0;
                }
              }
              return a.row_idx < b.row_idx;
            });

  order_out->resize(keep_n);
  for (size_t i = 0; i < keep_n; ++i) {
    (*order_out)[i] = entries[i].row_idx;
  }
}

int ExternalSorter::CompareKeyCells(const MergeStream& lhs,
                                    const MergeStream& rhs) const noexcept {
  size_t start_key = 0;
  if (!key_orders_.empty()) {
    if (lhs.key0_null_rank != rhs.key0_null_rank) {
      return lhs.key0_null_rank < rhs.key0_null_rank ? -1 : 1;
    }
    if (lhs.key0_null_rank != 1) {
      start_key = 1;
    } else if (lhs.key0_kind != 0 && lhs.key0_kind == rhs.key0_kind) {
      if (lhs.key0_preview != rhs.key0_preview) {
        return lhs.key0_preview < rhs.key0_preview ? -1 : 1;
      }
      if (PreviewKindIsExactScalar(
              static_cast<KeyPreviewKind>(lhs.key0_kind))) {
        start_key = 1;
      }
    }
  }
  for (size_t i = start_key; i < key_orders_.size(); ++i) {
    const int cmp = CompareOneKey(options_.keys[i], key_orders_[i],
                                  lhs.key_present[i] != 0, lhs.key_cells[i],
                                  rhs.key_present[i] != 0, rhs.key_cells[i]);
    if (cmp != 0) {
      return cmp;
    }
  }
  return 0;
}

Status ExternalSorter::RefreshStreamKey(MergeStream* stream) noexcept {
  return RunAllocSafe(
      [&]() -> Status {
        const size_t nk = key_orders_.size();
        // Reuse persistent scratch buffers and swap only on success.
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

void ExternalSorter::SetSharedTopKFence(
    std::shared_ptr<SharedTopKFence> fence) noexcept {
  shared_fence_ = std::move(fence);
  local_fence_version_ = 0;
  local_fence_has_ = false;
  shared_dict_fence_cache_.fill({});
  ClearAndRelease(&local_fence_values_);
  last_fence_publish_rows_ = 0;
  local_heap_dirty_for_fence_ = false;
}

bool ExternalSorter::StrictlyWorseThanLocalFence(
    const Row& row) const noexcept {
  if (!local_fence_has_ || !shared_fence_) {
    return false;
  }
  static const Value kNullVal;
  const size_t nkeys =
      std::min(local_fence_values_.size(), shared_fence_->KeyCount());
  for (size_t i = 0; i < nkeys && i < key_orders_.size(); ++i) {
    const size_t col = options_.keys[i].column_index;
    const bool l_ok = col < row.Count();
    const int cmp =
        CompareOneKey(options_.keys[i], key_orders_[i], l_ok,
                      l_ok ? row[col] : kNullVal, true, local_fence_values_[i]);
    if (cmp != 0) {
      return cmp > 0;
    }
  }
  return false;
}

void ExternalSorter::RefreshSharedTopKFence() noexcept {
  if (!shared_fence_) {
    return;
  }
  const uint64_t v = shared_fence_->Version();
  if (v != local_fence_version_) {
    shared_fence_->CopySnapshot(&local_fence_version_, &local_fence_has_,
                                &local_fence_values_);
  }
}

void ExternalSorter::PublishSharedTopKFence() noexcept {
  if (!shared_fence_ || shared_fence_->FenceK() == 0) {
    return;
  }
  if (!shared_fence_->WithTies()) {
    if (in_limit_heap_ && local_heap_dirty_for_fence_ && !run_rows_.empty()) {
      shared_fence_->MaybeTighten(run_rows_.front());
      local_heap_dirty_for_fence_ = false;
    }
    return;
  }
  const size_t k = shared_fence_->FenceK();
  if (run_rows_.size() < k) {
    return;
  }
  if (last_fence_publish_rows_ > 0 &&
      run_rows_.size() <
          std::max(last_fence_publish_rows_, size_t{1}) * size_t{2}) {
    return;
  }
  try {
    std::vector<size_t> idx(run_rows_.size());
    std::iota(idx.begin(), idx.end(), size_t{0});
    std::nth_element(idx.begin(), idx.begin() + static_cast<ptrdiff_t>(k - 1),
                     idx.end(), [this](size_t a, size_t b) {
                       return RowPrecedes(run_rows_[a], run_rows_[b]);
                     });
    shared_fence_->MaybeTighten(run_rows_[idx[k - 1]]);
    last_fence_publish_rows_ = run_rows_.size();
  } catch (const std::bad_alloc&) {
    // Fail open: skip fence publication under OOM.
  }
}

bool ExternalSorter::ShouldSkipTopKChunkRow(
    const DataChunk& chunk, size_t row_idx,
    size_t sql_key_count) const noexcept {
  const bool have_heap = in_limit_heap_ && !spilled_ && !run_rows_.empty() &&
                         !options_.force_spill &&
                         !ProcessMemoryBudget::Global().AlwaysSpillEnabled();
  const bool have_shared = local_fence_has_ && shared_fence_ != nullptr;
  if ((!have_heap && !have_shared) || sql_key_count == 0 ||
      sql_key_count > key_orders_.size() ||
      sql_key_count > options_.keys.size() || row_idx >= chunk.Size()) {
    return false;
  }
  for (size_t i = 0; i < sql_key_count; ++i) {
    const size_t col = options_.keys[i].column_index;
    if (col < chunk.ColumnCount() &&
        (chunk.ColumnAt(col).Type() == ValueType::kVarChar ||
         chunk.ColumnAt(col).IsHeterogeneous())) {
      return false;
    }
  }
  const size_t phys_idx = chunk.MapRowIndex(row_idx);
  auto strictly_worse = [&](const auto& get_rhs, bool allow_eq_skip) -> bool {
    for (size_t i = 0; i < sql_key_count; ++i) {
      const size_t col_idx = options_.keys[i].column_index;
      const SortKeyOrder& order = key_orders_[i];
      const bool lhs_null = col_idx >= chunk.ColumnCount() ||
                            chunk.ColumnAt(col_idx).IsNull(phys_idx);
      const Value* rhs_ptr = get_rhs(i, col_idx);
      const bool rhs_null = (rhs_ptr == nullptr || rhs_ptr->IsNull());
      if (lhs_null || rhs_null) {
        if (lhs_null == rhs_null) {
          continue;
        }
        return (order.NullsFirst() ? (lhs_null ? -1 : 1)
                                   : (lhs_null ? 1 : -1)) > 0;
      }
      const ColumnVector& col = chunk.ColumnAt(col_idx);
      if (col.IsHeterogeneous() || col.Type() != rhs_ptr->type ||
          (col.Type() != ValueType::kInt64 && col.Type() != ValueType::kDate &&
           col.Type() != ValueType::kTime &&
           col.Type() != ValueType::kTimestamp &&
           col.Type() != ValueType::kDatetime &&
           col.Type() != ValueType::kInterval &&
           col.Type() != ValueType::kDouble)) {
        return false;
      }
      if (const int cmp = order.Compare(col.ValueAt(phys_idx), *rhs_ptr);
          cmp != 0) {
        return cmp > 0;
      }
    }
    return allow_eq_skip;
  };
  if (have_shared && strictly_worse(
                         [&](size_t i, size_t) -> const Value* {
                           return i < local_fence_values_.size()
                                      ? &local_fence_values_[i]
                                      : nullptr;
                         },
                         /*allow_eq_skip=*/false)) {
    return true;
  }
  if (have_heap && sql_key_count < key_orders_.size() &&
      key_orders_[sql_key_count].Ascending()) {
    const Row& heap_root = run_rows_.front();
    return strictly_worse(
        [&](size_t, size_t col_idx) -> const Value* {
          return col_idx < heap_root.Count() ? &heap_root[col_idx] : nullptr;
        },
        /*allow_eq_skip=*/true);
  }
  return false;
}

bool ExternalSorter::ShouldSkipTopKTileRow(
    const TileView& tile, uint32_t row_idx,
    size_t sql_key_count) const noexcept {
  const bool have_heap = in_limit_heap_ && !spilled_ && !run_rows_.empty() &&
                         !options_.force_spill &&
                         !ProcessMemoryBudget::Global().AlwaysSpillEnabled();
  const bool have_shared = local_fence_has_ && shared_fence_ != nullptr;
  if ((!have_heap && !have_shared) || sql_key_count == 0 ||
      sql_key_count > key_orders_.size() ||
      sql_key_count > options_.keys.size() || row_idx >= tile.Size()) {
    return false;
  }
  auto is_ordered_dict_varchar = [&](size_t key_idx,
                                     const TileColumnView& col) noexcept {
    const OocSortKey& key = options_.keys[key_idx];
    return col.logical_type == ValueType::kVarChar &&
           col.encoding == TileEncoding::kDict &&
           col.phys_type.kind == PhysTypeKind::kSlice16 &&
           col.meta.dict.ordered && col.meta.dict.dict_id != 0 &&
           col.meta.dict.gen != 0 && col.meta.dict.dict_size > 0 &&
           col.meta.dict.values != nullptr && col.data != nullptr &&
           (col.meta.dict.code_bytes == 1 || col.meta.dict.code_bytes == 2 ||
            col.meta.dict.code_bytes == 4) &&
           col.collation == Collation::kNone && !col.has_mixed_collation &&
           !col.is_json && key.collation == Collation::kNone &&
           !key.fold_ci_values && !HasComplianceEnumRanks();
  };
  for (size_t i = 0; i < sql_key_count; ++i) {
    const size_t col_idx = options_.keys[i].column_index;
    if (col_idx >= tile.ColumnCount()) continue;
    const TileColumnView& col = tile.Col(col_idx);
    if ((col.logical_type == ValueType::kVarChar &&
         !is_ordered_dict_varchar(i, col)) ||
        col.is_heterogeneous || col.encoding == TileEncoding::kRowRef ||
        col.phys_type.kind == PhysTypeKind::kRowRef ||
        col.phys_type.kind == PhysTypeKind::kBoxedValue ||
        col.phys_type.kind == PhysTypeKind::kDictCode ||
        col.phys_type.kind == PhysTypeKind::kToken) {
      return false;
    }
  }
  const uint32_t phys_idx = tile.MapRow(row_idx);
  auto strictly_worse = [&](const auto& get_rhs, bool allow_eq_skip,
                            bool is_heap_fence,
                            uint64_t fence_version) -> bool {
    for (size_t i = 0; i < sql_key_count; ++i) {
      const size_t col_idx = options_.keys[i].column_index;
      const SortKeyOrder& order = key_orders_[i];
      const bool lhs_null = phys_idx == kNullRowIndex ||
                            col_idx >= tile.ColumnCount() ||
                            tile.Col(col_idx).IsNullPhysical(phys_idx);
      const Value* rhs_ptr = get_rhs(i, col_idx);
      const bool rhs_null = (rhs_ptr == nullptr || rhs_ptr->IsNull());
      if (lhs_null || rhs_null) {
        if (lhs_null == rhs_null) {
          continue;
        }
        return (order.NullsFirst() ? (lhs_null ? -1 : 1)
                                   : (lhs_null ? 1 : -1)) > 0;
      }
      const TileColumnView& col = tile.Col(col_idx);
      const ValueType vt = col.logical_type;
      if (vt == ValueType::kVarChar) {
        if (!is_ordered_dict_varchar(i, col) ||
            rhs_ptr->type != ValueType::kVarChar || rhs_ptr->IsJson() ||
            (!options_.keys[i].ignore_collation_tags &&
             CollationOf(*rhs_ptr) != Collation::kNone)) {
          return false;
        }
        const uint8_t cb = col.meta.dict.code_bytes;
        const auto* code_bytes = static_cast<const uint8_t*>(col.data);
        uint32_t lhs_code = 0;
        if (cb == 1) {
          lhs_code = code_bytes[phys_idx];
        } else if (cb == 2) {
          uint16_t c16 = 0;
          std::memcpy(&c16, code_bytes + (static_cast<size_t>(phys_idx) * 2),
                      sizeof(c16));
          lhs_code = c16;
        } else {
          std::memcpy(&lhs_code,
                      code_bytes + (static_cast<size_t>(phys_idx) * 4),
                      sizeof(lhs_code));
        }
        const uint32_t dsz = col.meta.dict.dict_size;
        if (lhs_code >= dsz) {
          return false;
        }
        uint32_t lb = 0;
        uint32_t ub = 0;
        DictFenceCacheEntry* cache_entry =
            i < kMaxDictFenceCacheKeys
                ? (is_heap_fence ? &heap_dict_fence_cache_[i]
                                 : &shared_dict_fence_cache_[i])
                : nullptr;
        if (cache_entry != nullptr && cache_entry->valid &&
            cache_entry->dict_id == col.meta.dict.dict_id &&
            cache_entry->dict_gen == col.meta.dict.gen &&
            cache_entry->fence_version == fence_version) {
          lb = cache_entry->lb;
          ub = cache_entry->ub;
        } else {
          const auto* dict_bytes =
              static_cast<const uint8_t*>(col.meta.dict.values);
          auto slice_view = [dict_bytes](uint32_t idx) noexcept {
            StringSlice sl;
            std::memcpy(&sl,
                        dict_bytes + (static_cast<size_t>(idx) * sizeof(sl)),
                        sizeof(sl));
            return sl.View();
          };
          const std::string_view rhs_sv = rhs_ptr->RawBytesView();
          if (cache_entry == nullptr || fence_version == 0) {
            const int raw_cmp = slice_view(lhs_code).compare(rhs_sv);
            int cmp = (raw_cmp < 0) ? -1 : (raw_cmp > 0 ? 1 : 0);
            if (!order.Ascending()) {
              cmp = -cmp;
            }
            if (cmp != 0) {
              return cmp > 0;
            }
            continue;
          }
          // Ordered dict guarantees dict[0] <= dict[1] <= ... <= dict[dsz - 1]
          // in bytewise order (no compliance enum ranks).
          uint32_t lo = 0;
          uint32_t hi = dsz;
          while (lo < hi) {
            const uint32_t mid = lo + ((hi - lo) / 2);
            if (slice_view(mid) < rhs_sv) {
              lo = mid + 1;
            } else {
              hi = mid;
            }
          }
          lb = lo;
          lo = lb;
          hi = dsz;
          while (lo < hi) {
            const uint32_t mid = lo + ((hi - lo) / 2);
            if (slice_view(mid) <= rhs_sv) {
              lo = mid + 1;
            } else {
              hi = mid;
            }
          }
          ub = lo;
          *cache_entry = DictFenceCacheEntry{
              .dict_id = col.meta.dict.dict_id,
              .dict_gen = col.meta.dict.gen,
              .fence_version = fence_version,
              .lb = lb,
              .ub = ub,
              .valid = true,
          };
        }
        int cmp = (lhs_code < lb) ? -1 : (lhs_code >= ub ? 1 : 0);
        if (!order.Ascending()) {
          cmp = -cmp;
        }
        if (cmp != 0) {
          return cmp > 0;
        }
        continue;
      }
      if (vt != rhs_ptr->type ||
          (vt != ValueType::kInt64 && vt != ValueType::kDate &&
           vt != ValueType::kTime && vt != ValueType::kTimestamp &&
           vt != ValueType::kDatetime && vt != ValueType::kInterval &&
           vt != ValueType::kDouble)) {
        return false;
      }
      int cmp = 0;
      if (vt == ValueType::kInterval) {
        // Value::Interval allocates an IntervalPayload; fail open on OOM.
        try {
          cmp = order.Compare(col.ValueAtPhysical(phys_idx), *rhs_ptr);
        } catch (...) {
          return false;
        }
      } else {
        cmp = order.Compare(col.ValueAtPhysical(phys_idx), *rhs_ptr);
      }
      if (cmp != 0) {
        return cmp > 0;
      }
    }
    return allow_eq_skip;
  };
  if (have_shared && strictly_worse(
                         [&](size_t i, size_t) -> const Value* {
                           return i < local_fence_values_.size()
                                      ? &local_fence_values_[i]
                                      : nullptr;
                         },
                         /*allow_eq_skip=*/false, /*is_heap_fence=*/false,
                         local_fence_version_)) {
    return true;
  }
  if (have_heap && sql_key_count < key_orders_.size() &&
      key_orders_[sql_key_count].Ascending()) {
    const Row& heap_root = run_rows_.front();
    return strictly_worse(
        [&](size_t, size_t col_idx) -> const Value* {
          return col_idx < heap_root.Count() ? &heap_root[col_idx] : nullptr;
        },
        /*allow_eq_skip=*/true, /*is_heap_fence=*/true, heap_fence_gen_);
  }
  return false;
}

bool ExternalSorter::HasActiveTopKFence(size_t sql_key_count) const noexcept {
  const bool have_shared = local_fence_has_ && shared_fence_ != nullptr;
  const bool have_heap = in_limit_heap_ && !spilled_ && !run_rows_.empty() &&
                         !options_.force_spill &&
                         !ProcessMemoryBudget::Global().AlwaysSpillEnabled() &&
                         sql_key_count < key_orders_.size() &&
                         key_orders_[sql_key_count].Ascending();
  return (have_heap || have_shared) && sql_key_count > 0 &&
         sql_key_count <= key_orders_.size() &&
         sql_key_count <= options_.keys.size() &&
         sql_key_count <= kMaxSortStageKeys;
}

namespace {

bool BuildTopKFenceColumnInputs(
    const TileView& tile, std::span<const OocSortKey> keys,
    std::span<const SortKeyOrder> key_orders, size_t sql_key_count,
    std::array<JitSortKeySpec, kMaxSortStageKeys>* specs_out,
    std::array<const void*, kMaxSortStageKeys>* col_vals_out,
    std::array<const uint64_t*, kMaxSortStageKeys>* col_nulls_out,
    uint32_t* const_mask_out, uint32_t* const_null_mask_out) noexcept {
  if (sql_key_count == 0 || sql_key_count > key_orders.size() ||
      sql_key_count > keys.size() || sql_key_count > kMaxSortStageKeys ||
      specs_out == nullptr) {
    return false;
  }
  uint32_t col_const_mask = 0;
  uint32_t col_const_null_mask = 0;
  for (size_t i = 0; i < sql_key_count; ++i) {
    const OocSortKey& key = keys[i];
    if (key.collation != Collation::kNone || key.fold_ci_values) {
      return false;
    }
    const size_t col_idx = key.column_index;
    if (col_idx >= tile.ColumnCount()) {
      return false;
    }
    const TileColumnView& col = tile.Col(col_idx);
    if ((col.encoding != TileEncoding::kFlat &&
         col.encoding != TileEncoding::kConst) ||
        col.is_heterogeneous || col.has_mixed_collation || col.is_json ||
        col.collation != Collation::kNone) {
      return false;
    }
    JitSortKeyKind kind = JitSortKeyKind::kNull;
    uint8_t prefix_len = 0;
    switch (col.logical_type) {
      case ValueType::kNull:
        if (col.phys_type.kind != PhysTypeKind::kNull) return false;
        kind = JitSortKeyKind::kNull;
        break;
      case ValueType::kInt64:
        if (col.phys_type.kind != PhysTypeKind::kI64) return false;
        kind =
            col.IsUnsigned() ? JitSortKeyKind::kUint64 : JitSortKeyKind::kInt64;
        break;
      case ValueType::kDate:
        if (col.phys_type.kind != PhysTypeKind::kI64) return false;
        kind = JitSortKeyKind::kDate;
        break;
      case ValueType::kTime:
        if (col.phys_type.kind != PhysTypeKind::kI64) return false;
        kind = JitSortKeyKind::kTime;
        break;
      case ValueType::kNumeric:
        if (col.phys_type.kind != PhysTypeKind::kDec64) return false;
        kind = JitSortKeyKind::kDec64;
        break;
      case ValueType::kDouble:
        if (col.phys_type.kind != PhysTypeKind::kF64) return false;
        kind = JitSortKeyKind::kDouble;
        break;
      case ValueType::kTimestamp:
        if (col.phys_type.kind != PhysTypeKind::kTs128) return false;
        kind = JitSortKeyKind::kTimestamp;
        break;
      case ValueType::kDatetime:
        if (col.phys_type.kind != PhysTypeKind::kTs128) return false;
        kind = JitSortKeyKind::kDatetime;
        break;
      case ValueType::kInterval:
        if (col.phys_type.kind != PhysTypeKind::kInterval24) return false;
        kind = JitSortKeyKind::kInterval;
        break;
      case ValueType::kVarChar:
        if (col.phys_type.kind != PhysTypeKind::kSlice16) return false;
        kind = JitSortKeyKind::kVarChar;
        prefix_len = static_cast<uint8_t>(kMaxSortStrPrefixLen);
        break;
      case ValueType::kBytes:
        if (col.phys_type.kind != PhysTypeKind::kSlice16) return false;
        kind = JitSortKeyKind::kBytes;
        prefix_len = static_cast<uint8_t>(kMaxSortStrPrefixLen);
        break;
      default:
        return false;
    }
    const SortKeyOrder& order = key_orders[i];
    (*specs_out)[i] = JitSortKeySpec{
        .kind = kind,
        .ascending = order.Ascending(),
        .nulls_first = order.NullsFirst(),
        .nullable = true,
        .str_prefix_len = prefix_len,
    };
    const uint32_t bit = uint32_t{1} << i;
    if (kind == JitSortKeyKind::kNull || col.IsAllNull() ||
        (col.encoding == TileEncoding::kConst && col.const_is_null)) {
      col_const_mask |= bit;
      col_const_null_mask |= bit;
      if (col_vals_out != nullptr) (*col_vals_out)[i] = nullptr;
      if (col_nulls_out != nullptr) (*col_nulls_out)[i] = nullptr;
    } else if (col.encoding == TileEncoding::kConst) {
      if (col.data == nullptr) return false;
      col_const_mask |= bit;
      if (col_vals_out != nullptr) (*col_vals_out)[i] = col.data;
      if (col_nulls_out != nullptr) (*col_nulls_out)[i] = nullptr;
    } else {
      if (col.data == nullptr) return false;
      if (col_vals_out != nullptr) (*col_vals_out)[i] = col.data;
      if (col_nulls_out != nullptr) (*col_nulls_out)[i] = col.null_bm;
    }
  }
  if (const_mask_out != nullptr) *const_mask_out = col_const_mask;
  if (const_null_mask_out != nullptr) {
    *const_null_mask_out = col_const_null_mask;
  }
  return SortKeyLayout::Build(
             std::span<const JitSortKeySpec>(specs_out->data(), sql_key_count))
      .Valid();
}

}  // namespace

bool ExternalSorter::ExtractTopKFenceSortSpecs(
    const TileView& tile, size_t sql_key_count,
    std::array<JitSortKeySpec, kMaxSortStageKeys>* specs_out) const noexcept {
  return BuildTopKFenceColumnInputs(tile, options_.keys, key_orders_,
                                    sql_key_count, specs_out, nullptr, nullptr,
                                    nullptr, nullptr);
}

StatusOr<bool> ExternalSorter::FilterTopKTile(
    const TileView& tile, size_t sql_key_count,
    std::vector<uint32_t>* surviving_rows_out, const JitInt64Kernels* sort_jit,
    std::span<const JitSortKeySpec> sort_jit_keys) {
  const bool have_shared = local_fence_has_ && shared_fence_ != nullptr;
  const bool have_heap = in_limit_heap_ && !spilled_ && !run_rows_.empty() &&
                         !options_.force_spill &&
                         !ProcessMemoryBudget::Global().AlwaysSpillEnabled() &&
                         sql_key_count < key_orders_.size() &&
                         key_orders_[sql_key_count].Ascending();
  if ((!have_heap && !have_shared) || sql_key_count == 0 ||
      sql_key_count > key_orders_.size() ||
      sql_key_count > options_.keys.size() ||
      sql_key_count > kMaxSortStageKeys || tile.Size() == 0 ||
      surviving_rows_out == nullptr) {
    return false;
  }

  std::array<JitSortKeySpec, kMaxSortStageKeys> specs_buf{};
  std::array<const void*, kMaxSortStageKeys> col_vals{};
  std::array<const uint64_t*, kMaxSortStageKeys> col_nulls{};
  uint32_t col_const_mask = 0;
  uint32_t col_const_null_mask = 0;
  if (!BuildTopKFenceColumnInputs(
          tile, options_.keys, key_orders_, sql_key_count, &specs_buf,
          &col_vals, &col_nulls, &col_const_mask, &col_const_null_mask)) {
    return false;
  }
  const std::span<const JitSortKeySpec> specs(specs_buf.data(), sql_key_count);
  const SortKeyLayout layout = SortKeyLayout::Build(specs);
  if (!layout.Valid()) {
    return false;
  }
  const bool use_jit =
      sort_jit != nullptr && sort_jit_keys.size() == sql_key_count &&
      std::equal(specs.begin(), specs.end(), sort_jit_keys.begin()) &&
      sort_jit->SortLayout() == layout;

  // Validate active fence values against tile column types before touching the
  // cache or filtering.
  auto encode_fence = [&](const auto& get_rhs,
                          SortStageCache& cache) noexcept -> bool {
    std::array<const void*, kMaxSortStageKeys> rhs_vals{};
    std::array<int64_t, kMaxSortStageKeys> rhs_i64{};
    std::array<uint64_t, kMaxSortStageKeys> rhs_u64{};
    std::array<double, kMaxSortStageKeys> rhs_f64{};
    std::array<TimestampValue, kMaxSortStageKeys> rhs_ts{};
    std::array<IntervalValue, kMaxSortStageKeys> rhs_iv{};
    std::array<StringSlice, kMaxSortStageKeys> rhs_slices{};
    uint32_t rhs_const_mask = 0;
    uint32_t rhs_const_null_mask = 0;
    for (size_t i = 0; i < sql_key_count; ++i) {
      const uint32_t bit = uint32_t{1} << i;
      rhs_const_mask |= bit;
      const OocSortKey& key = options_.keys[i];
      const TileColumnView& col = tile.Col(key.column_index);
      const Value* rhs_ptr = get_rhs(i, key.column_index);
      if (rhs_ptr == nullptr || rhs_ptr->IsNull()) {
        rhs_const_null_mask |= bit;
        rhs_vals[i] = nullptr;
        continue;
      }
      if (specs[i].kind == JitSortKeyKind::kNull ||
          rhs_ptr->type != col.logical_type) {
        return false;
      }
      switch (specs[i].kind) {
        case JitSortKeyKind::kNull:
          return false;
        case JitSortKeyKind::kInt64:
          if (rhs_ptr->IsUnsigned()) return false;
          rhs_i64[i] = rhs_ptr->value.int_value;
          rhs_vals[i] = &rhs_i64[i];
          break;
        case JitSortKeyKind::kUint64:
          if (!rhs_ptr->IsUnsigned()) return false;
          rhs_u64[i] = static_cast<uint64_t>(rhs_ptr->value.int_value);
          rhs_vals[i] = &rhs_u64[i];
          break;
        case JitSortKeyKind::kDate:
        case JitSortKeyKind::kTime:
          rhs_i64[i] = rhs_ptr->value.int_value;
          rhs_vals[i] = &rhs_i64[i];
          break;
        case JitSortKeyKind::kDec64: {
          const Numeric128 num = rhs_ptr->AsNumeric();
          const auto unscaled = static_cast<int64_t>(num.RawLo());
          if (num.Scale() != col.Scale() ||
              num.RawHi() != (unscaled < 0 ? int64_t{-1} : int64_t{0}) ||
              !IsValidDecimal64Unscaled(unscaled)) {
            return false;
          }
          rhs_i64[i] = unscaled;
          rhs_vals[i] = &rhs_i64[i];
          break;
        }
        case JitSortKeyKind::kDouble:
          rhs_f64[i] = rhs_ptr->value.double_value;
          rhs_vals[i] = &rhs_f64[i];
          break;
        case JitSortKeyKind::kTimestamp:
          rhs_ts[i] = rhs_ptr->AsTimestamp();
          rhs_vals[i] = &rhs_ts[i];
          break;
        case JitSortKeyKind::kDatetime:
          rhs_ts[i] = rhs_ptr->AsDatetime();
          rhs_vals[i] = &rhs_ts[i];
          break;
        case JitSortKeyKind::kInterval:
          rhs_iv[i] = rhs_ptr->AsInterval();
          rhs_vals[i] = &rhs_iv[i];
          break;
        case JitSortKeyKind::kVarChar: {
          if (!key.ignore_collation_tags &&
              CollationOf(*rhs_ptr) != Collation::kNone) {
            return false;
          }
          const std::string_view sv = rhs_ptr->RawBytesView();
          if (sv.size() > UINT32_MAX) return false;
          rhs_slices[i] =
              sv.size() <= StringSlice::kInlineLimit
                  ? StringSlice::MakeInline(sv)
                  : StringSlice::MakePointer(sv.data(),
                                             static_cast<uint32_t>(sv.size()));
          rhs_vals[i] = &rhs_slices[i];
          break;
        }
        case JitSortKeyKind::kBytes: {
          const std::string_view sv = rhs_ptr->RawBytesView();
          if (sv.size() > UINT32_MAX) return false;
          rhs_slices[i] =
              sv.size() <= StringSlice::kInlineLimit
                  ? StringSlice::MakeInline(sv)
                  : StringSlice::MakePointer(sv.data(),
                                             static_cast<uint32_t>(sv.size()));
          rhs_vals[i] = &rhs_slices[i];
          break;
        }
      }
    }
    const SortColumnArgs enc_args{
        .col_vals = rhs_vals.data(),
        .col_nulls = nullptr,
        .selection = nullptr,
        .const_mask = rhs_const_mask,
        .const_null_mask = rhs_const_null_mask,
        .count = 1,
        .out_keys = cache.fence_buf.data(),
    };
    return use_jit ? sort_jit->EncodeSortKeysColumns(enc_args)
                   : EncodeSortKeysColumnsTierC0(specs, enc_args);
  };

  auto get_shared_rhs = [&](size_t i, size_t) -> const Value* {
    return i < local_fence_values_.size() ? &local_fence_values_[i] : nullptr;
  };
  auto get_heap_rhs = [&](size_t, size_t col_idx) -> const Value* {
    const Row& heap_root = run_rows_.front();
    return col_idx < heap_root.Count() ? &heap_root[col_idx] : nullptr;
  };

  bool filtered = false;
  RETURN_IF_FAIL(RunAllocSafe(
      [&]() -> Status {
        if (!sort_stage_cache_) {
          sort_stage_cache_ = std::make_unique<SortStageCache>();
        }
        SortStageCache& cache = *sort_stage_cache_;
        cache.fence_buf.resize(layout.key_width);
        surviving_rows_out->resize(tile.Size());

        auto run_fence = [&](const auto& get_rhs, bool allow_eq_skip,
                             const uint32_t* in_sel, size_t in_count,
                             uint32_t* out_rows) -> size_t {
          if (!encode_fence(get_rhs, cache)) {
            return SIZE_MAX;
          }
          const SortFenceArgs fence_args{
              .col_vals = col_vals.data(),
              .col_nulls = col_nulls.data(),
              .selection = in_sel,
              .const_mask = col_const_mask,
              .const_null_mask = col_const_null_mask,
              .count = in_count,
              .fence_key = cache.fence_buf.data(),
              .allow_equal_skip = allow_eq_skip,
              .out_rows = out_rows,
          };
          return use_jit ? sort_jit->FilterTopNFenceColumns(fence_args)
                         : FilterTopNFenceColumnsTierC0(specs, fence_args);
        };

        if (have_shared) {
          const size_t n1 = run_fence(get_shared_rhs, /*allow_eq_skip=*/false,
                                      tile.SelectionData(), tile.Size(),
                                      surviving_rows_out->data());
          if (n1 == SIZE_MAX) {
            surviving_rows_out->clear();
            return Status::kSuccess;
          }
          surviving_rows_out->resize(n1);
          if (have_heap && n1 > 0) {
            const uint32_t* heap_sel = surviving_rows_out->data();
            if (tile.HasSelection()) {
              cache.tmp_sel.resize(n1);
              const uint32_t* tile_sel = tile.SelectionData();
              for (size_t i = 0; i < n1; ++i) {
                cache.tmp_sel[i] = tile_sel[(*surviving_rows_out)[i]];
              }
              heap_sel = cache.tmp_sel.data();
            }
            cache.tmp_rows.resize(n1);
            const size_t n2 = run_fence(get_heap_rhs, /*allow_eq_skip=*/true,
                                        heap_sel, n1, cache.tmp_rows.data());
            if (n2 != SIZE_MAX) {
              for (size_t i = 0; i < n2; ++i) {
                (*surviving_rows_out)[i] =
                    (*surviving_rows_out)[cache.tmp_rows[i]];
              }
              surviving_rows_out->resize(n2);
            }
          }
          filtered = true;
          return Status::kSuccess;
        }

        const size_t n = run_fence(get_heap_rhs, /*allow_eq_skip=*/true,
                                   tile.SelectionData(), tile.Size(),
                                   surviving_rows_out->data());
        if (n == SIZE_MAX) {
          surviving_rows_out->clear();
          return Status::kSuccess;
        }
        surviving_rows_out->resize(n);
        filtered = true;
        return Status::kSuccess;
      },
      "ExternalSorter K15 top-K fence filter out of memory",
      StatusCode::kMemoryLimitExceeded,
      "ExternalSorter K15 top-K fence filter too large"));
  return filtered;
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
  sort_stage_cache_.reset();
  ClearAndRelease(&key_refresh_cells_);
  ClearAndRelease(&key_refresh_present_);
  DropRunSegments();
  ClearAndRelease(&run_rows_);
  ClearAndRelease(&in_mem_order_);
  run_bytes_ = 0;
  last_reported_peak_bytes_ = 0;
  in_limit_heap_ = false;
  local_fence_version_ = 0;
  local_fence_has_ = false;
  ++heap_fence_gen_;
  shared_dict_fence_cache_.fill({});
  heap_dict_fence_cache_.fill({});
  ClearAndRelease(&local_fence_values_);
  last_fence_publish_rows_ = 0;
  local_heap_dirty_for_fence_ = false;
  in_mem_cursor_ = 0;
  total_rows_ = 0;
  emitted_rows_ = 0;
  spilled_bytes_ = 0;
  run_count_ = 0;
  merge_passes_ = 0;
  spilled_ = false;
  finished_ = false;
  if (grant_cache_.has_value()) {
    grant_cache_->ReleaseAll();
  }
  op_budget_cache_.ReleaseAll();
}

Status ExternalSorter::MergeKeyOrders(std::span<const SortKeyOrder> orders,
                                      size_t offset) {
  if (offset > key_orders_.size() ||
      orders.size() > key_orders_.size() - offset) {
    return StatusError(StatusCode::kInvalidArgument,
                       "sort key count mismatch when merging domains");
  }
  for (size_t i = 0; i < orders.size(); ++i) {
    if (options_.keys[offset + i].ignore_collation_tags ||
        options_.keys[offset + i].fold_ci_values) {
      continue;
    }
    RETURN_IF_FAIL(key_orders_[offset + i].Merge(orders[i]));
  }
  return Status::kSuccess;
}

Status ExternalSorter::WriteSortedRun(std::vector<Row>* rows,
                                      SpillSegmentId* seg_out) {
  RETURN_IF_FAIL(CheckStoreAlive(options_.spill_store, spill_store_alive_));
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
  TaggedRunBatcher batcher(options_.spill_store,
                           ComputeInitialWriterBufBytes(budget), budget);
  RETURN_IF_FAIL(batcher.writer.EnsureOpen());

  const size_t total = use_indexed ? order.size() : rows->size();
  auto row_at = [&](size_t i) -> const Row& {
    return use_indexed ? (*rows)[order[i]] : (*rows)[i];
  };
  for (size_t idx = 0; idx < total;) {
    size_t batch_end = idx, batch_bytes = 0;
    while (batch_end < total && (batch_end - idx) < kWriteBatchRows) {
      const size_t row_bytes = EstimateRowMemoryBytes(row_at(batch_end));
      if (batch_end != idx &&
          row_bytes >
              batcher.max_bytes - std::min(batch_bytes, batcher.max_bytes)) {
        break;
      }
      batch_bytes += row_bytes;
      ++batch_end;
    }
    RETURN_IF_FAIL(batcher.Flush(batch_end - idx, [&](size_t k) -> const Row& {
      return row_at(idx + k);
    }));
    idx = batch_end;
    if ((idx & 4095U) < kWriteBatchRows) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    }
  }
  return batcher.Finish(&spilled_bytes_, seg_out);
}

Status ExternalSorter::FlushCurrentRun() {
  if (run_rows_.empty()) {
    op_budget_cache_.FlushUnusedCache();
    return Status::kSuccess;
  }
  FlushPeakMemoryMetric();
  PublishSharedTopKFence();
  in_limit_heap_ = false;
  last_fence_publish_rows_ = 0;
  local_heap_dirty_for_fence_ = false;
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
  ClearAndRelease(&run_rows_);
  run_bytes_ = 0;
  if (grant_cache_.has_value()) {
    grant_cache_->ReleaseAll();
  }
  op_budget_cache_.ReleaseAll();
  spilled_ = true;
  return Status::kSuccess;
}

Status ExternalSorter::ForceSpillCurrentRun() {
  if (finished_ || options_.spill_store == nullptr) {
    if (grant_cache_.has_value()) {
      grant_cache_->FlushUnusedCache();
    }
    op_budget_cache_.FlushUnusedCache();
    return Status::kSuccess;
  }
  if (!run_rows_.empty()) {
    RETURN_IF_FAIL(FlushCurrentRun());
  }
  if (grant_cache_.has_value()) {
    grant_cache_->FlushUnusedCache();
  }
  op_budget_cache_.FlushUnusedCache();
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
  RETURN_IF_FAIL(CheckStoreAlive(options_.spill_store, spill_store_alive_));
  if ((total_rows_ & 4095U) == 0) {
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
  }
  if (options_.limit.has_value() && *options_.limit == 0) {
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
  if (local_fence_has_ && StrictlyWorseThanLocalFence(row)) {
    return Status::kSuccess;
  }

  const size_t row_bytes = EstimateRowMemoryBytes(row);
  size_t budget = EffectiveBudgetBytes();
  const bool always_spill = options_.force_spill ||
                            ProcessMemoryBudget::Global().AlwaysSpillEnabled();

  auto less_fn = [this](const Row& a, const Row& b) {
    return RowPrecedes(a, b);
  };

  if (!spilled_ && !always_spill && options_.limit.has_value() &&
      *options_.limit > 0) {
    const size_t k = *options_.limit;
    if (!in_limit_heap_ && run_rows_.size() == k &&
        (budget == 0 || run_bytes_ <= budget)) {
      std::make_heap(run_rows_.begin(), run_rows_.end(), less_fn);
      ++heap_fence_gen_;
      in_limit_heap_ = true;
      local_heap_dirty_for_fence_ = true;
    }
    if (in_limit_heap_) {
      if (!RowPrecedes(row, run_rows_.front())) {
        return Status::kSuccess;
      }
      const size_t evicted_bytes = EstimateRowMemoryBytes(run_rows_.front());
      const size_t next_bytes = run_bytes_ > evicted_bytes
                                    ? run_bytes_ - evicted_bytes + row_bytes
                                    : row_bytes;
      bool can_replace = (budget == 0 || next_bytes <= budget);
      bool op_delta_reserved = false;
      if (can_replace && row_bytes > evicted_bytes) {
        const size_t delta = row_bytes - evicted_bytes;
        if (!op_budget_cache_.Reserve(delta, budget)) {
          can_replace = false;
        } else {
          op_delta_reserved = op_budget_cache_.Active(budget);
          if (grant_cache_.has_value() && !grant_cache_->Reserve(delta)) {
            if (op_delta_reserved) {
              op_budget_cache_.Release(delta);
            }
            can_replace = false;
          }
        }
      } else if (can_replace && evicted_bytes > row_bytes) {
        const size_t refund = evicted_bytes - row_bytes;
        op_budget_cache_.Release(refund);
        if (grant_cache_.has_value()) {
          grant_cache_->Release(refund);
        }
      }
      if (can_replace) {
        std::pop_heap(run_rows_.begin(), run_rows_.end(), less_fn);
        run_rows_.back() = std::move(row);
        std::push_heap(run_rows_.begin(), run_rows_.end(), less_fn);
        ++heap_fence_gen_;
        run_bytes_ = next_bytes;
        local_heap_dirty_for_fence_ = true;
        ObservePeakMemory(run_bytes_);
        return Status::kSuccess;
      }
      RETURN_IF_FAIL(FlushCurrentRun());
    }
  }

  bool row_op_reserved = false;
  bool row_grant_reserved = false;
  const bool below_worker_floor =
      options_.min_worker_budget_bytes > 0 &&
      row_bytes <= options_.min_worker_budget_bytes &&
      run_bytes_ <= options_.min_worker_budget_bytes - row_bytes;
  bool op_denied =
      op_budget_cache_.Active(budget) &&
      !(row_op_reserved = op_budget_cache_.Reserve(row_bytes, budget)) &&
      !below_worker_floor;
  bool need_flush =
      (always_spill && !run_rows_.empty() && run_bytes_ >= 16384) ||
      (budget > 0 && (row_bytes > budget || run_bytes_ > budget - row_bytes)) ||
      op_denied ||
      (grant_cache_.has_value() &&
       !(row_grant_reserved = grant_cache_->Reserve(row_bytes)));

  if (need_flush && !always_spill && options_.spill_store != nullptr &&
      TryGrowGrantForExternalSorter(
          options_, budget, run_bytes_, row_bytes, op_denied,
          grant_cache_.has_value() && !row_grant_reserved)) {
    budget = EffectiveBudgetBytes();
    if (!row_op_reserved && op_budget_cache_.Active(budget)) {
      row_op_reserved = op_budget_cache_.Reserve(row_bytes, budget);
    }
    const bool post_below_floor =
        options_.min_worker_budget_bytes > 0 &&
        row_bytes <= options_.min_worker_budget_bytes &&
        run_bytes_ <= options_.min_worker_budget_bytes - row_bytes;
    op_denied = op_budget_cache_.Active(budget) && !row_op_reserved &&
                !post_below_floor;
    const bool fits_budget = budget == 0 || (row_bytes <= budget &&
                                             run_bytes_ <= budget - row_bytes);
    if (fits_budget && !op_denied && grant_cache_.has_value() &&
        !row_grant_reserved) {
      row_grant_reserved = grant_cache_->Reserve(row_bytes);
    }
    need_flush = !fits_budget || op_denied ||
                 (grant_cache_.has_value() && !row_grant_reserved);
    if (need_flush && row_grant_reserved && grant_cache_.has_value()) {
      grant_cache_->Release(row_bytes);
      row_grant_reserved = false;
    }
  }

  if (need_flush) {
    if (row_op_reserved) {
      op_budget_cache_.Release(row_bytes);
      row_op_reserved = false;
    }
    RETURN_IF_FAIL(FlushCurrentRun());
    const bool row_exceeds_budget = budget > 0 && row_bytes > budget;
    if (!row_exceeds_budget && op_budget_cache_.Active(budget)) {
      row_op_reserved = op_budget_cache_.Reserve(row_bytes, budget);
    }
    const bool post_flush_op_ok =
        !op_budget_cache_.Active(budget) || row_op_reserved ||
        (options_.min_worker_budget_bytes > 0 &&
         row_bytes <= options_.min_worker_budget_bytes);
    if (!row_exceeds_budget && post_flush_op_ok && grant_cache_.has_value()) {
      row_grant_reserved = grant_cache_->Reserve(row_bytes);
    }
    if (row_exceeds_budget || !post_flush_op_ok ||
        (grant_cache_.has_value() && !row_grant_reserved)) {
      if (row_op_reserved) {
        op_budget_cache_.Release(row_bytes);
        row_op_reserved = false;
      }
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
        if (row_op_reserved) {
          op_budget_cache_.Release(row_bytes);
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
  RefreshSharedTopKFence();
  const Status st = RunAllocSafe(
      [&]() -> Status {
        for (size_t r = 0; r < chunk.Size(); ++r) {
          RETURN_IF_FAIL(AddRow(chunk.RowAt(r)));
        }
        return Status::kSuccess;
      },
      "ExternalSorter AddChunk out of memory", StatusCode::kTooBigData);
  PublishSharedTopKFence();
  return st;
}

Status ExternalSorter::AddTile(const TileView& tile) {
  for (const TileColumnView& col : tile.Columns()) {
    if (col.encoding == TileEncoding::kRowRef ||
        col.phys_type.kind == PhysTypeKind::kRowRef ||
        col.phys_type.kind == PhysTypeKind::kDictCode ||
        col.phys_type.kind == PhysTypeKind::kToken) {
      return StatusError(StatusCode::kInvalidArgument,
                         "ExternalSorter::AddTile rejects unresolved kRowRef");
    }
  }
  RefreshSharedTopKFence();
  const Status st = RunAllocSafe(
      [&]() -> Status {
        for (uint32_t r = 0; r < tile.Size(); ++r) {
          RETURN_IF_FAIL(AddRow(tile.RowAt(r)));
        }
        return Status::kSuccess;
      },
      "ExternalSorter AddTile out of memory", StatusCode::kTooBigData);
  PublishSharedTopKFence();
  return st;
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
            ClearAndRelease(&stream->row_buf);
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
          } else {
            return StatusError(StatusCode::kCorrupt,
                               "unknown ExternalSorter run frame tag");
          }
          if (stream->decode_scratch.capacity() > kMaxRetainedScratchBytes) {
            std::string().swap(stream->decode_scratch);
          }
          committed = true;
        }
      },
      "ExternalSorter merge stream read out of memory",
      StatusCode::kMemoryLimitExceeded,
      "ExternalSorter merge stream read too large");
}

void ExternalSorter::ComputeMergeGeometry(
    size_t* merge_fan_in_out, size_t* reader_buf_out,
    size_t* writer_buf_out) const noexcept {
  const size_t eff_budget = EffectiveBudgetBytes();
  const size_t budget = options_.merge_budget_bytes > 0
                            ? std::min(eff_budget, options_.merge_budget_bytes)
                            : eff_budget;
  if (budget == 0) {
    *reader_buf_out = size_t{256} << 10;
    *writer_buf_out = size_t{256} << 10;
    *merge_fan_in_out = 64;
    return;
  }
  const size_t rbuf = std::clamp<size_t>(budget / 32, 4096, size_t{256} << 10);
  const size_t wbuf = std::clamp<size_t>(budget / 16, 4096, size_t{256} << 10);
  const size_t initial_wbuf = ComputeInitialWriterBufBytes(budget);
  const size_t stream_batch = ComputeWriteBatchMaxBytes(initial_wbuf, budget);
  const size_t merge_batch = ComputeWriteBatchMaxBytes(wbuf, budget);
  const size_t writer_footprint = wbuf + (2 * merge_batch);
  const size_t usable_for_readers =
      budget > writer_footprint ? (budget - writer_footprint) : (budget / 2);
  const size_t per_stream = rbuf + (2 * stream_batch);
  *reader_buf_out = rbuf;
  *writer_buf_out = wbuf;
  *merge_fan_in_out = std::clamp<size_t>(
      usable_for_readers / std::max<size_t>(per_stream, 8192), 2, 128);
}

Status ExternalSorter::MergeRunGroup(std::span<const SpillSegmentId> inputs,
                                     size_t reader_buf_bytes,
                                     size_t writer_buf_bytes,
                                     SpillSegmentId* merged_out) {
  RETURN_IF_FAIL(CheckStoreAlive(options_.spill_store, spill_store_alive_));
  return RunAllocSafe(
      [&]() -> Status {
        std::vector<MergeStream> streams;
        LoserMerge tree;
        RETURN_IF_FAIL(
            tree.InitStreams(this, inputs, reader_buf_bytes, &streams));
        const auto key_beats = [this, &streams](int a, int b) {
          const int cmp = CompareKeyCells(streams[a], streams[b]);
          return cmp < 0 || (cmp == 0 && a < b);
        };

        TaggedRunBatcher batcher(options_.spill_store, writer_buf_bytes,
                                 EffectiveBudgetBytes());
        RETURN_IF_FAIL(batcher.writer.EnsureOpen());

        std::vector<Row> batch;
        batch.reserve(kWriteBatchRows);
        size_t batch_bytes = 0, written = 0;
        auto flush_batch = [&]() -> Status {
          if (batch.empty()) {
            return Status::kSuccess;
          }
          RETURN_IF_FAIL(batcher.Flush(
              batch.size(),
              [&batch](size_t k) -> const Row& { return batch[k]; }));
          batch.clear();
          batch_bytes = 0;
          return Status::kSuccess;
        };

        while (tree.Top() >= 0) {
          if ((written & 4095U) == 0) {
            RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
          }
          if (options_.limit.has_value() && written >= *options_.limit) {
            break;
          }
          const auto idx = static_cast<size_t>(tree.Top());
          const size_t row_bytes =
              EstimateRowMemoryBytes(streams[idx].current_row);
          if (!batch.empty() &&
              (batch.size() >= kWriteBatchRows ||
               row_bytes > batcher.max_bytes -
                               std::min(batch_bytes, batcher.max_bytes))) {
            RETURN_IF_FAIL(flush_batch());
          }
          batch_bytes += row_bytes;
          batch.push_back(std::move(streams[idx].current_row));
          streams[idx].has_row = false;
          ++written;
          if (batch.size() >= kWriteBatchRows ||
              batch_bytes >= batcher.max_bytes) {
            RETURN_IF_FAIL(flush_batch());
          }
          RETURN_IF_FAIL(AdvanceMergeStream(&streams[idx]));
          RETURN_IF_FAIL(RefreshStreamKey(&streams[idx]));
          tree.SetActive(idx, !streams[idx].eof);
          tree.Replay(static_cast<int>(idx), key_beats);
        }
        RETURN_IF_FAIL(flush_batch());
        return batcher.Finish(&spilled_bytes_, merged_out);
      },
      "ExternalSorter merge allocation out of memory",
      StatusCode::kMemoryLimitExceeded,
      "ExternalSorter merge allocation too large");
}

Status ExternalSorter::OpenFinalMergeStreams(size_t reader_buf_bytes) {
  return RunAllocSafe(
      [&]() -> Status {
        final_merge_ = std::make_unique<LoserMerge>();
        return final_merge_->InitStreams(this, run_segments_, reader_buf_bytes,
                                         &final_streams_);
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
  RETURN_IF_FAIL(CheckStoreAlive(options_.spill_store, spill_store_alive_));

  if (!spilled_) {
    RETURN_IF_FAIL(RunAllocSafe(
        [&]() -> Status {
          in_mem_order_.clear();
          if (in_limit_heap_) {
            std::sort_heap(run_rows_.begin(), run_rows_.end(),
                           [this](const Row& a, const Row& b) {
                             return RowPrecedes(a, b);
                           });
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
  } else {
    op_budget_cache_.FlushUnusedCache();
  }

  size_t merge_fan_in = 16, reader_buf = 16384, writer_buf = 16384;
  ComputeMergeGeometry(&merge_fan_in, &reader_buf, &writer_buf);

  while (run_segments_.size() > merge_fan_in) {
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
  auto close_final = [&]() noexcept {
    final_streams_.clear();
    final_merge_.reset();
    DropRunSegments();
  };
  if (options_.limit.has_value() && emitted_rows_ >= *options_.limit) {
    close_final();
    return false;
  }

  if (!spilled_) {
    const size_t n =
        in_mem_order_.empty() ? run_rows_.size() : in_mem_order_.size();
    if (in_mem_cursor_ >= n) {
      return false;
    }
    const size_t row_idx = in_mem_order_.empty()
                               ? in_mem_cursor_++
                               : in_mem_order_[in_mem_cursor_++];
    *row_out = std::move(run_rows_[row_idx]);
    ++emitted_rows_;
    if (in_mem_cursor_ == n) {
      ClearAndRelease(&run_rows_);
      ClearAndRelease(&in_mem_order_);
      run_bytes_ = 0;
      if (grant_cache_.has_value()) {
        grant_cache_->ReleaseAll();
      }
      op_budget_cache_.ReleaseAll();
    }
    return true;
  }

  if (final_merge_ == nullptr || final_merge_->Top() < 0) {
    close_final();
    return false;
  }

  const auto key_beats = [this](int a, int b) {
    const int cmp = CompareKeyCells(final_streams_[a], final_streams_[b]);
    return cmp < 0 || (cmp == 0 && a < b);
  };
  const auto idx = static_cast<size_t>(final_merge_->Top());
  MergeStream& stream = final_streams_[idx];

  Row emitted = std::move(stream.current_row);
  stream.has_row = false;
  if (const Status advance = AdvanceMergeStream(&stream);
      advance != Status::kSuccess) {
    stream.current_row = std::move(emitted);
    stream.has_row = true;
    stream.eof = false;
    return advance;
  }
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
    close_final();
  }
  return true;
}

}  // namespace tinylamb
